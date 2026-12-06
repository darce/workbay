"""SQLite telemetry and decision reversal suggestions for Canon-aware callers.

Handoff and standalone lint telemetry can coexist in the same database.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import sqlite3
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal, overload

from workbay_protocol.canon_pin import (
    CANON_MANIFEST_FILENAME,
    CanonPin,
    CanonPinError,
    manifest_file_digests,
    parse_canon_manifest,
)

_log = logging.getLogger(__name__)
_MAX_SQLITE_INTEGER = 2**63 - 1
_RECENT_DECISIONS = 200
_RULE_ID = r"[A-Z][A-Z0-9]*-[0-9]{2,}"
_CANON_CITATION = re.compile(rf"\[({_RULE_ID})\]", re.IGNORECASE)

# These IDs had the most reversals in internal. The Canon v0.28.0
# manifest lists them in lexicons/engineering.md and lexicons/security.md.
_HIGH_REVERSAL_RULES = frozenset({"DATA-14", "DBG-10", "SECD-05", "TEST-15", "ARCH-13"})
_EXPLICIT_REVERSAL = re.compile(
    r"\b(?:supersed(?:e[sd]?|ing)|replac(?:es|ed|ing)|revert(?:s|ed|ing)?|revers(?:es|ed|ing)|"
    r"instead\s+of|roll(?:\s+|-)?back|was\s+wrong)\b",
    re.IGNORECASE,
)
_CORRECTIVE_VERB = re.compile(
    r"\b(?:amend(?:s|ed|ing)?|correct(?:s|ed|ing)?|delet(?:e[sd]?|ing)|discard(?:s|ed|ing)?|"
    r"drop(?:s|ped|ping)?|fix(?:es|ed|ing)?|reject(?:s|ed|ing)?|replace|remov(?:e[sd]?|ing)|"
    r"revis(?:e[sd]?|ing)|switch(?:es|ed|ing)?|undo(?:es|ing)?|withdraw(?:s|n|ing)?)\b",
    re.IGNORECASE,
)
_DECISION_WORDS = re.compile(r"[^\W_]+")
_STOP_WORDS = frozenset(
    "about after also and are before both but can could decision earlier existing for from had has have "
    "into its new not old only our previous prior replace should than that the their them then there these "
    "they this those use used using was were what when which while will with would you".split()
)

# Canon v0.28.0 path cues use stable IDs from the release's lexicon index.
_MAX_PATH_RULES = 8
_PATH_RULES = (
    (
        frozenset({"db", "database", "ledger", "migration", "migrations", "schema", "sql", "sqlite", "sqlite3"}),
        ("DATA-14",),
    ),
    (
        frozenset({"async", "asyncio", "concurrency", "lock", "locking", "locks", "process", "subprocess"}),
        ("CON-11", "CON-22"),
    ),
    (
        frozenset(
            {
                "auth",
                "authentication",
                "authorization",
                "git",
                "gitattributes",
                "github",
                "gitignore",
                "gitmodules",
                "sandbox",
                "security",
            }
        ),
        ("SEC-01", "SECD-05"),
    ),
    (frozenset({"benchmark", "benchmarks", "onnx", "onnxruntime", "perf", "performance", "runtime"}), ("PERF-06",)),
    (frozenset({"conftest", "pytest", "test", "testing", "tests", "unittest"}), ("TEST-07", "TEST-15")),
    (frozenset({"hook", "hooks"}), ("AGT-15",)),
    (frozenset({"css", "frontend", "jsx", "svelte", "tsx", "ui", "vue"}), ("A11Y-01", "UI-01")),
)
_CANON_ROW_ID = re.compile(rf'^\|[ \t]*({_RULE_ID})(?:<a name="[a-z0-9-]+"></a>)?[ \t]*\|')
_CANON_ROW_SEPARATOR = re.compile(r"(?<!\\)\|")
_CANON_RULE_TITLE = re.compile(r"^\*\*(.+?)\*\*")
_CANON_SOURCE_LINK = re.compile(r"\[([^\]]+)\]\(\.\./SOURCES\.md#[a-z0-9-]+\)")


@dataclass(frozen=True, slots=True)
class CanonPathRule:
    rule_id: str
    title: str
    row_locator: str
    source_locator: str


@contextmanager
def _write_scope(conn: sqlite3.Connection) -> Iterator[None]:
    """Serialize standalone writes and compose with a caller's transaction."""
    owns_transaction = not conn.in_transaction
    conn.execute("BEGIN IMMEDIATE" if owns_transaction else "SAVEPOINT canon_lint_telemetry")
    finish = "COMMIT" if owns_transaction else "RELEASE canon_lint_telemetry"
    try:
        yield
        conn.execute(finish)
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK" if owns_transaction else "ROLLBACK TO canon_lint_telemetry")
            if not owns_transaction:
                conn.execute(finish)
        raise


def _has_handoff_lint_runs_table(conn: sqlite3.Connection) -> bool:
    columns = {name for _, name, *_ in conn.execute("PRAGMA main.table_info(handoff_canon_lint_runs)")}
    if columns and "rule_ids_json" not in columns:
        raise sqlite3.OperationalError("handoff_canon_lint_runs has an incompatible schema for handoff telemetry")
    return bool(columns)


def _has_legacy_lint_runs_table(conn: sqlite3.Connection) -> bool:
    columns = {name for _, name, *_ in conn.execute("PRAGMA main.table_info(canon_lint_runs)")}
    return {"findings_count", "blocked_count", "rule_hits_json"} <= columns


def _create_lint_runs_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS main.handoff_canon_lint_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_at TEXT NOT NULL,
            task_ref TEXT,
            lane_id TEXT,
            surface TEXT NOT NULL,
            canon_version TEXT NOT NULL,
            manifest_sha256 TEXT,
            checks_run INTEGER NOT NULL,
            findings_count INTEGER NOT NULL,
            blocking_count INTEGER NOT NULL,
            degraded INTEGER NOT NULL DEFAULT 0,
            rule_ids_json TEXT NOT NULL,
            findings_json TEXT NOT NULL
        ) STRICT
        """
    )
    _has_handoff_lint_runs_table(conn)
    conn.execute(
        "CREATE INDEX IF NOT EXISTS main.idx_handoff_canon_lint_runs_task_created"
        " ON handoff_canon_lint_runs(task_ref, created_at)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS main.idx_handoff_canon_lint_runs_surface_created"
        " ON handoff_canon_lint_runs(surface, created_at)"
    )


def ensure_canon_lint_runs_table(conn: sqlite3.Connection) -> None:
    """Initialize the handoff telemetry table and indexes idempotently."""
    with _write_scope(conn):
        _create_lint_runs_schema(conn)


def _validate_counter(value: int, name: str) -> None:
    if type(value) is not int or not 0 <= value <= _MAX_SQLITE_INTEGER:
        raise ValueError(f"{name} must be a nonnegative SQLite integer")


def _read_legacy_counter(value: object) -> int | None:
    if isinstance(value, str) and len(value) <= 19 and value.isascii() and value.isdecimal():
        value = int(value)
    return value if type(value) is int and 0 <= value <= _MAX_SQLITE_INTEGER else None


def _validate_text(value: object, name: str) -> None:
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise ValueError(f"{name} must be nonblank text without NUL bytes")


def record_canon_lint_run(
    conn: sqlite3.Connection,
    *,
    surface: Literal["code", "decision", "plan"],
    canon_version: str,
    findings: Sequence[Mapping[str, Any]],
    checks_run: int,
    task_ref: str | None = None,
    lane_id: str | None = None,
    manifest_sha256: str | None = None,
    degraded: bool = False,
) -> int:
    """Store one run and return its ID, committing when the connection is idle.

    Within an open transaction the caller controls the final commit. The
    rule ID array holds one entry per finding so repeated catches count.
    """
    if surface not in ("code", "decision", "plan"):
        raise ValueError("surface must be code, decision, or plan")
    _validate_text(canon_version, "canon_version")
    _validate_counter(checks_run, "checks_run")
    for name, value in (("task_ref", task_ref), ("lane_id", lane_id)):
        if value is not None:
            _validate_text(value, name)
    if manifest_sha256 is not None and (
        not isinstance(manifest_sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", manifest_sha256)
    ):
        raise ValueError("manifest_sha256 must be a lowercase SHA-256 hex digest")
    if not isinstance(degraded, bool):
        raise ValueError("degraded must be a boolean")
    supplied_findings: object = findings
    if not isinstance(supplied_findings, Sequence) or isinstance(supplied_findings, (str, bytes, bytearray)):
        raise ValueError("findings must be a sequence of mappings")

    rule_ids: list[str] = []
    payload: list[dict[str, Any]] = []
    blocking_count = 0
    for index, finding in enumerate(findings):
        if not isinstance(finding, Mapping):
            raise ValueError(f"findings[{index}] must be a mapping")
        item = dict(finding)
        rule_id = item.get("rule_id")
        if not isinstance(rule_id, str) or not re.fullmatch(_RULE_ID, rule_id):
            raise ValueError(f"findings[{index}].rule_id must be a Canon rule ID")
        tier = item.get("tier")
        if tier not in ("B", "S", "J"):
            raise ValueError(f"findings[{index}].tier must be B, S, or J")
        rule_ids.append(rule_id)
        payload.append(item)
        blocking_count += tier == "B"

    try:
        findings_json = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValueError("findings must contain valid JSON data") from exc
    rule_ids_json = json.dumps(sorted(rule_ids), separators=(",", ":"))

    with _write_scope(conn):
        _create_lint_runs_schema(conn)
        cursor = conn.execute(
            """
            INSERT INTO main.handoff_canon_lint_runs (
                created_at, task_ref, lane_id, surface, canon_version, manifest_sha256,
                checks_run, findings_count, blocking_count, degraded, rule_ids_json, findings_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                datetime.now(UTC).isoformat(),
                task_ref,
                lane_id,
                surface,
                canon_version,
                manifest_sha256,
                checks_run,
                len(payload),
                blocking_count,
                int(degraded),
                rule_ids_json,
                findings_json,
            ),
        )
        assert cursor.lastrowid is not None
        return cursor.lastrowid


def summarize_canon_lint_telemetry(
    conn: sqlite3.Connection | None, *, task_ref: str | None = None, limit_rules: int = 10
) -> dict[str, Any]:
    """Summarize catches by rule, including standalone runs in workspace-wide reports."""
    _validate_counter(limit_rules, "limit_rules")
    total_runs = total_findings = blocking_catches = degraded_runs = 0
    catches: Counter[str] = Counter()
    if conn is not None and _has_handoff_lint_runs_table(conn):
        query = "SELECT findings_count, blocking_count, degraded, rule_ids_json FROM main.handoff_canon_lint_runs"
        params: tuple[str, ...] = ()
        if task_ref is not None:
            query += " WHERE task_ref = ?"
            params = (task_ref,)
        for findings, blocking, degraded, rule_ids_json in conn.execute(query, params):
            total_runs += 1
            total_findings += findings
            blocking_catches += blocking
            degraded_runs += bool(degraded)
            if limit_rules:
                catches.update(json.loads(rule_ids_json))

    if conn is not None and task_ref is None and _has_legacy_lint_runs_table(conn):
        malformed_hits = 0
        for findings, blocked, rule_hits_json in conn.execute(
            "SELECT findings_count, blocked_count, rule_hits_json FROM main.canon_lint_runs"
        ):
            total_runs += 1
            total_findings += _read_legacy_counter(findings) or 0
            blocking_catches += _read_legacy_counter(blocked) or 0
            if not limit_rules:
                continue
            try:
                rule_hits = json.loads(rule_hits_json)
            except (TypeError, ValueError, RecursionError):
                rule_hits = None
            if not isinstance(rule_hits, dict):
                malformed_hits += 1
                continue
            for rule_id, value in rule_hits.items():
                count = _read_legacy_counter(value)
                if count is None:
                    malformed_hits += 1
                else:
                    catches[rule_id] += count
        if malformed_hits:
            _log.warning("Ignored %d malformed entries in standalone Canon lint rule hits", malformed_hits)

    return {
        "total_runs": total_runs,
        "total_findings": total_findings,
        "blocking_catches": blocking_catches,
        "degraded_runs": degraded_runs,
        "top_rules": [
            {"rule_id": rule_id, "catch_count": count}
            for rule_id, count in sorted(catches.items(), key=lambda item: (-item[1], item[0]))[:limit_rules]
        ],
    }


def _reversal_signal(text: str, canon_rules_cited: Sequence[str]) -> str | None:
    if match := _EXPLICIT_REVERSAL.search(text):
        return f"Reversal phrase {match.group().casefold()!r}."
    if match := _CORRECTIVE_VERB.search(text):
        rule_ids = {rule_id.strip().strip("[]").upper() for rule_id in canon_rules_cited}
        rule_ids.update(rule_id.upper() for rule_id in _CANON_CITATION.findall(text))
        if fired := sorted(rule_ids & _HIGH_REVERSAL_RULES):
            return f"Corrective verb {match.group().casefold()!r} with {', '.join(fired)}."
    return None


def _decision_terms(text: str) -> set[str]:
    text = _CANON_CITATION.sub(" ", text)
    text = _EXPLICIT_REVERSAL.sub(" ", text)
    text = _CORRECTIVE_VERB.sub(" ", text)
    return {
        term
        for term in _DECISION_WORDS.findall(text.casefold())
        if len(term) >= 3 and not term.isdigit() and term not in _STOP_WORDS
    }


def detect_reversal_candidates(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    decision: str,
    rationale: str,
    canon_rules_cited: Sequence[str] = (),
    supersedes_decision_id: int | None = None,
    limit: int = 3,
) -> list[dict[str, Any]]:
    """Suggest prior decision IDs for a reversal, using insertion order for recency.

    Score by shared terms over distinct terms, with a two-point bonus for
    the same task. Scan up to 200 recent decisions per scope by default and
    skip exact repeats of the incoming decision within its task.
    """
    if supersedes_decision_id is not None:
        return []
    _validate_counter(limit, "limit")
    if not limit:
        return []
    text = f"{decision}\n{rationale or ''}"
    signal = _reversal_signal(text, canon_rules_cited)
    if signal is None:
        return []
    if conn.execute("SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = 'decisions'").fetchone() is None:
        return []

    terms = _decision_terms(text)
    rows = conn.execute(
        """
        WITH same_task AS (
            SELECT id, task_ref, decision, rationale
            FROM main.decisions
            WHERE task_ref = :task_ref AND decision <> :decision
            ORDER BY id DESC LIMIT :history_limit
        ), recent AS (
            SELECT id, task_ref, decision, rationale
            FROM main.decisions
            ORDER BY id DESC LIMIT :history_limit
        )
        SELECT id, task_ref, decision, rationale FROM same_task
        UNION ALL
        SELECT id, task_ref, decision, rationale FROM recent WHERE task_ref <> :task_ref
        """,
        {"task_ref": task_ref, "decision": decision, "history_limit": max(_RECENT_DECISIONS, limit)},
    )
    candidates: list[dict[str, Any]] = []
    for candidate_id, prior_task, prior_decision, prior_rationale in rows:
        same_task = prior_task == task_ref
        prior_terms = _decision_terms(f"{prior_decision}\n{prior_rationale or ''}")
        shared = terms & prior_terms
        if not same_task and not shared:
            continue
        overlap = len(shared) / len(terms | prior_terms) if shared else 0.0
        reason = signal
        if same_task:
            reason += " Same task."
        if shared:
            reason += f" Shared terms {', '.join(sorted(shared))}."
        candidates.append(
            {
                "candidate_decision_id": candidate_id,
                "task_ref": prior_task,
                "decision": prior_decision,
                "score": 2.0 * same_task + overlap,
                "reason": reason,
            }
        )
    return sorted(candidates, key=lambda candidate: (-candidate["score"], -candidate["candidate_decision_id"]))[:limit]


def _read_verified_canon_file(pin: CanonPin, relative: str, expected_sha256: str) -> bytes:
    try:
        path = (pin.root / relative).resolve(strict=True)
        if not path.is_relative_to(pin.root) or not path.is_file():
            raise CanonPinError("canon_file_unreadable", f"Expected a regular release file for {relative}")
        raw = path.read_bytes()
    except (OSError, RuntimeError) as exc:
        raise CanonPinError("canon_file_unreadable", f"Could not read {relative}") from exc
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise CanonPinError("canon_file_digest_mismatch", f"SHA-256 mismatch for {relative}")
    return raw


def _canon_rule_details(raw: bytes, relative: str, wanted: set[str]) -> dict[str, CanonPathRule]:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CanonPinError("canon_lexicon_invalid", f"Expected UTF-8 in {relative}") from exc

    rules = {}
    for line in text.splitlines():
        match = _CANON_ROW_ID.match(line)
        if match is None or (rule_id := match[1]) not in wanted:
            continue
        cells = _CANON_ROW_SEPARATOR.split(line)
        title = _CANON_RULE_TITLE.match(cells[3].strip()) if len(cells) == 8 else None
        if title is None or not cells[-2].strip() or rule_id in rules:
            raise CanonPinError("canon_lexicon_invalid", f"Invalid or repeated row {rule_id} in {relative}")
        source = _CANON_SOURCE_LINK.sub(r"\1", cells[-2].strip())
        rules[rule_id] = CanonPathRule(rule_id, title[1], f"{relative}#{rule_id.lower()}", source)
    if rules.keys() != wanted:
        raise CanonPinError("canon_lexicon_invalid", f"Indexed rule rows are missing from {relative}")
    return rules


def _load_canon_path_rules(pin: CanonPin, rule_ids: list[str]) -> list[CanonPathRule]:
    raw = _read_verified_canon_file(pin, CANON_MANIFEST_FILENAME, pin.manifest_sha256)
    manifest = parse_canon_manifest(raw)
    file_digests = manifest_file_digests(manifest)
    rules: dict[str, CanonPathRule] = {}
    selected = set(rule_ids)
    for relative, entry in manifest["lexicons"].items():
        indexed_ids = entry.get("rule_ids")
        if not isinstance(indexed_ids, list) or not all(isinstance(rule_id, str) for rule_id in indexed_ids):
            raise CanonPinError("canon_manifest_invalid", f"Invalid rule index for {relative}")
        wanted = selected.intersection(indexed_ids)
        if not wanted:
            continue
        if wanted & rules.keys():
            raise CanonPinError("canon_manifest_invalid", f"Duplicate indexed rules in {relative}")
        content = _read_verified_canon_file(pin, relative, file_digests[relative])
        rules.update(_canon_rule_details(content, relative, wanted))
    return [rules[rule_id] for rule_id in rule_ids if rule_id in rules]


@overload
def select_relevant_canon_rules_for_paths(
    changed_paths: Sequence[str],
    *,
    prior_catch_counts: Mapping[str, int] | None = None,
    canon_pin: None = None,
) -> list[str]: ...


@overload
def select_relevant_canon_rules_for_paths(
    changed_paths: Sequence[str],
    *,
    prior_catch_counts: Mapping[str, int] | None = None,
    canon_pin: CanonPin,
) -> list[CanonPathRule]: ...


def select_relevant_canon_rules_for_paths(
    changed_paths: Sequence[str],
    *,
    prior_catch_counts: Mapping[str, int] | None = None,
    canon_pin: CanonPin | None = None,
) -> list[str] | list[CanonPathRule]:
    """Rank a bounded set of path matches by descending past catches, then rule ID.

    A resolved pin adds titles and locators from its verified lexicons. Release
    read or verification failures raise CanonPinError for callers to degrade.
    """
    terms = {term for path in changed_paths for term in re.findall(r"[a-z0-9]+", path.lower())}
    rules = {rule_id for markers, rule_ids in _PATH_RULES if terms & markers for rule_id in rule_ids}
    counts = prior_catch_counts or {}
    ranked_ids = sorted(rules, key=lambda rule_id: (-counts.get(rule_id, 0), rule_id))[:_MAX_PATH_RULES]
    if canon_pin is None or not ranked_ids:
        return ranked_ids
    return _load_canon_path_rules(canon_pin, ranked_ids)
