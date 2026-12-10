"""SQLite telemetry and decision reversal suggestions for Canon-aware callers.

Handoff and standalone lint telemetry can coexist in the same database.
Canon usage telemetry stores only exposure events (queried/injected) in the
bounded ``canon_rule_events`` table. Outcomes are joined from the decision,
review finding, and lint tables at read time, never mirrored ([DATA-14]).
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
# Recorded citations use the published uppercase [FAM-NN] form only.
_STRICT_CANON_CITATION = re.compile(rf"\[({_RULE_ID})\]")
_SHA256_HEX = re.compile(r"[0-9a-f]{64}")

CANON_RULE_EVENT_STAGES = ("queried", "injected")
CANON_RULE_EVENTS_MAX_ROWS = 20_000
REVIEW_FINDING_CITATION_FIELDS = ("title", "description", "fix", "suggested_fix", "failure_scenario", "impact_reason")
ANTI_GOODHART_NOTE = (
    "citation_count and every other count in this funnel are diagnostic signals for tuning and pruning Canon "
    "injection. They are never an agent quality score and must not feed agent rewards or rankings [OBS-09]."
)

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


# --- Canon usage telemetry ----------------------------------------------------------------------


def extract_canon_citations(*texts: str | None) -> list[str]:
    """Return the bracketed uppercase [FAM-NN] rule IDs in the texts, sorted and deduplicated."""
    return sorted(
        {rule_id for text in texts if isinstance(text, str) for rule_id in _STRICT_CANON_CITATION.findall(text)}
    )


def review_finding_canon_citations(finding: Mapping[str, object] | sqlite3.Row) -> list[str]:
    """Extract rule citations from a review finding mapping or ``sqlite3.Row``.

    Citations are derived on read from the finding's own text columns, so the
    review_findings schema and its archive mirror stay unchanged ([API-09]).
    """
    keys = set(finding.keys())
    return extract_canon_citations(*(finding[name] for name in REVIEW_FINDING_CITATION_FIELDS if name in keys))


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {name for _, name, *_ in conn.execute(f"PRAGMA main.table_info({table})")}


def _has_rule_events_table(conn: sqlite3.Connection) -> bool:
    columns = _table_columns(conn, "canon_rule_events")
    if columns and not {"created_at", "task_ref", "stage", "rule_ids_json", "payload_bytes"} <= columns:
        raise sqlite3.OperationalError("canon_rule_events has an incompatible schema for usage telemetry")
    return bool(columns)


def _create_rule_events_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS main.canon_rule_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_at TEXT NOT NULL,
            task_ref TEXT,
            lane_id TEXT,
            session_id TEXT,
            canon_version TEXT NOT NULL,
            manifest_sha256 TEXT,
            stage TEXT NOT NULL CHECK (stage IN ('queried', 'injected')),
            surface TEXT NOT NULL,
            route_key TEXT,
            rule_ids_json TEXT NOT NULL,
            payload_bytes INTEGER NOT NULL DEFAULT 0,
            agent TEXT,
            model TEXT
        ) STRICT
        """
    )
    _has_rule_events_table(conn)
    conn.execute("CREATE INDEX IF NOT EXISTS main.idx_canon_rule_events_created ON canon_rule_events(created_at)")
    conn.execute(
        "CREATE INDEX IF NOT EXISTS main.idx_canon_rule_events_task_stage_created"
        " ON canon_rule_events(task_ref, stage, created_at)"
    )


def ensure_canon_rule_events_table(conn: sqlite3.Connection) -> None:
    """Initialize the exposure table and indexes idempotently."""
    with _write_scope(conn):
        _create_rule_events_schema(conn)


def _validate_manifest_sha256(value: object) -> None:
    if value is not None and (not isinstance(value, str) or not _SHA256_HEX.fullmatch(value)):
        raise ValueError("manifest_sha256 must be a lowercase SHA-256 hex digest")


def _validate_rule_ids(rule_ids: object, name: str = "rule_ids") -> list[str]:
    if not isinstance(rule_ids, Sequence) or isinstance(rule_ids, (str, bytes, bytearray)):
        raise ValueError(f"{name} must be a sequence of Canon rule IDs")
    for index, rule_id in enumerate(rule_ids):
        if not isinstance(rule_id, str) or not re.fullmatch(_RULE_ID, rule_id):
            raise ValueError(f"{name}[{index}] must be an uppercase Canon rule ID such as DATA-14")
    return sorted(set(rule_ids))


def record_canon_rule_event(
    conn: sqlite3.Connection,
    *,
    stage: Literal["queried", "injected"],
    surface: str,
    canon_version: str,
    rule_ids: Sequence[str],
    task_ref: str | None = None,
    lane_id: str | None = None,
    session_id: str | None = None,
    manifest_sha256: str | None = None,
    route_key: str | None = None,
    payload_bytes: int = 0,
    agent: str | None = None,
    model: str | None = None,
    max_rows: int = CANON_RULE_EVENTS_MAX_ROWS,
) -> int:
    """Store one exposure event, keep the newest ``max_rows`` rows, and return its ID.

    Retention runs in the same write scope as the insert, so the table stays
    bounded without a separate reclaimer ([RES-07]). Within an open
    transaction the caller controls the final commit.
    """
    if stage not in CANON_RULE_EVENT_STAGES:
        raise ValueError("stage must be queried or injected")
    _validate_text(surface, "surface")
    _validate_text(canon_version, "canon_version")
    for name, value in (
        ("task_ref", task_ref),
        ("lane_id", lane_id),
        ("session_id", session_id),
        ("route_key", route_key),
        ("agent", agent),
        ("model", model),
    ):
        if value is not None:
            _validate_text(value, name)
    _validate_manifest_sha256(manifest_sha256)
    _validate_counter(payload_bytes, "payload_bytes")
    _validate_counter(max_rows, "max_rows")
    if max_rows < 1:
        raise ValueError("max_rows must be at least 1")
    rule_ids_json = json.dumps(_validate_rule_ids(rule_ids), separators=(",", ":"))

    with _write_scope(conn):
        _create_rule_events_schema(conn)
        cursor = conn.execute(
            """
            INSERT INTO main.canon_rule_events (
                created_at, task_ref, lane_id, session_id, canon_version, manifest_sha256,
                stage, surface, route_key, rule_ids_json, payload_bytes, agent, model
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                datetime.now(UTC).isoformat(),
                task_ref,
                lane_id,
                session_id,
                canon_version,
                manifest_sha256,
                stage,
                surface,
                route_key,
                rule_ids_json,
                payload_bytes,
                agent,
                model,
            ),
        )
        conn.execute(
            """
            DELETE FROM main.canon_rule_events
            WHERE id <= (SELECT id FROM main.canon_rule_events ORDER BY id DESC LIMIT 1 OFFSET ?)
            """,
            (max_rows,),
        )
        assert cursor.lastrowid is not None
        return cursor.lastrowid


def load_canon_rule_ids(pin: CanonPin) -> frozenset[str]:
    """Return the active rule IDs listed by the pin's digest-verified release manifest."""
    manifest = parse_canon_manifest(_read_verified_canon_file(pin, CANON_MANIFEST_FILENAME, pin.manifest_sha256))
    rule_ids = manifest.get("rule_ids")
    if not isinstance(rule_ids, list) or not all(
        isinstance(rule_id, str) and re.fullmatch(_RULE_ID, rule_id) for rule_id in rule_ids
    ):
        raise CanonPinError("canon_manifest_invalid", "Invalid canon manifest rule_ids")
    return frozenset(rule_ids)


def normalize_usage_since(since: str | None) -> str | None:
    """Return ``since`` as a UTC ``YYYY-MM-DD HH:MM:SS`` bound for SQLite ``datetime()`` comparisons."""
    if since is None:
        return None
    if not isinstance(since, str) or not since.strip():
        raise ValueError("since must be an ISO 8601 date or datetime")
    try:
        moment = datetime.fromisoformat(since.strip())
    except ValueError as exc:
        raise ValueError("since must be an ISO 8601 date or datetime") from exc
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    try:
        moment = moment.astimezone(UTC)
    except OverflowError as exc:
        # Boundary inputs such as 0001-01-01T00:00:00+05:00 fall outside datetime's range in UTC.
        raise ValueError("since must be an ISO 8601 date or datetime within the supported range") from exc
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def _scope_sql(
    *, task_column: str | None, time_column: str, task_ref: str | None, since: str | None
) -> tuple[str, list[str]]:
    clauses: list[str] = []
    params: list[str] = []
    if task_ref is not None and task_column is not None:
        clauses.append(f"{task_column} = ?")
        params.append(task_ref)
    if since is not None:
        clauses.append(f"datetime({time_column}) >= ?")
        params.append(since)
    return (" WHERE " + " AND ".join(clauses) if clauses else ""), params


def _json_rule_ids(raw: object) -> list[str] | None:
    try:
        value = json.loads(raw) if isinstance(raw, str) else None
    except (ValueError, RecursionError):
        return None
    if not isinstance(value, list) or not all(isinstance(rule_id, str) for rule_id in value):
        return None
    return value


def decision_canon_outcomes(
    conn: sqlite3.Connection, *, task_ref: str | None = None, since: str | None = None
) -> tuple[Counter[str], Counter[str], int]:
    """Return per-rule cited and reversed decision counts, plus malformed cache rows.

    Uses the same sources as ``read_influence_metrics`` so both reports agree
    over one store ([DATA-14], [STOR-07]). ``canon_rules_cited_json`` is a
    derived cache: it is trusted only while the citation-invalidation trigger
    is installed, and a NULL or malformed cache falls back to the rationale.
    Canon influence rows are unioned in. Formal reversals come from the
    decision's own ``supersedes_decision_id`` and ``reversal_cause``, so links
    with ``origin = 'formal_cause'`` are skipped to avoid counting them twice.
    Each count is a number of distinct decisions. ``since`` is a normalized
    bound applied to the decision's ``created_at``.
    """
    from .decision_influences import (
        _citation_trigger_installed,
        _is_canon_rule_id,
        extract_canon_rule_ids,
        formal_canon_rule,
    )

    cited: Counter[str] = Counter()
    reversed_counts: Counter[str] = Counter()
    columns = _table_columns(conn, "decisions")
    if (
        "id" not in columns
        or (task_ref is not None and "task_ref" not in columns)
        or (since is not None and "created_at" not in columns)
    ):
        return cited, reversed_counts, 0
    where, params = _scope_sql(task_column="d.task_ref", time_column="d.created_at", task_ref=task_ref, since=since)
    use_cache = "canon_rules_cited_json" in columns and _citation_trigger_installed(conn)
    selected = ", ".join(
        f"d.{name}" if name in columns and (name != "canon_rules_cited_json" or use_cache) else "NULL"
        for name in ("canon_rules_cited_json", "rationale", "supersedes_decision_id", "reversal_cause")
    )
    citations: dict[int, set[str]] = {}
    reversals: dict[str, set[int]] = {}
    malformed = 0
    for decision_id, cached, rationale, supersedes, cause in conn.execute(
        f"SELECT d.id, {selected} FROM main.decisions AS d{where}", params
    ):
        rule_ids = _json_rule_ids(cached) if cached is not None else None
        if cached is not None and rule_ids is None:
            malformed += 1
        if rule_ids is None:
            rule_ids = extract_canon_rule_ids(rationale if isinstance(rationale, str) else "")
        decision_rules = set(rule_ids)
        if (rule := formal_canon_rule(decision_id, supersedes, cause)) is not None:
            decision_rules.add(rule)
            reversals.setdefault(rule, set()).add(decision_id)
        if decision_rules:
            citations.setdefault(decision_id, set()).update(decision_rules)

    if {"decision_id", "influence_kind", "source_ref", "reversed", "origin"} <= _table_columns(
        conn, "decision_influences"
    ):
        scope = where.replace(" WHERE", " AND", 1)
        for decision_id, source_ref, reversed_flag in conn.execute(
            f"""
            SELECT i.decision_id, i.source_ref, i.reversed
            FROM main.decision_influences AS i JOIN main.decisions AS d ON d.id = i.decision_id
            WHERE i.influence_kind = 'canon' AND i.origin != 'formal_cause'{scope}
            """,
            params,
        ):
            if not isinstance(source_ref, str) or not _is_canon_rule_id(source_ref):
                continue
            citations.setdefault(decision_id, set()).add(source_ref)
            if reversed_flag:
                reversals.setdefault(source_ref, set()).add(decision_id)

    cited.update(rule for rule_ids in citations.values() for rule in rule_ids)
    reversed_counts.update({rule: len(ids) for rule, ids in reversals.items()})
    return cited, reversed_counts, malformed


_USAGE_METRICS = (
    "queried_count",
    "injected_count",
    "injected_bytes_total",
    "decision_citations",
    "decision_reversals",
    "review_blocking_findings",
    "review_nonblocking_findings",
    "lint_catches",
)


def summarize_canon_usage_telemetry(
    conn: sqlite3.Connection | None,
    *,
    task_ref: str | None = None,
    since: str | None = None,
    valid_rule_ids: set[str] | frozenset[str] | None = None,
    limit_rules: int = 50,
) -> dict[str, Any]:
    """Summarize the four-stage Canon usage funnel per rule without writing.

    Stage 1-2 counts come from ``canon_rule_events``. Stage 3-4 counts are
    joined at read time from decisions (via ``decision_canon_outcomes``, the
    same semantics as ``read_influence_metrics``), ``review_findings``
    citations, and lint runs ([DATA-14]). ``action_rate`` divides reversals,
    blocking findings, and lint catches by ``injected_count`` and is ``None``
    when a rule was never injected ([CAL-02]). It can exceed 1 because lint
    catches count findings. ``malformed_rows`` counts ignored rows. Legacy
    standalone lint runs carry no task reference, so task-scoped summaries
    omit them. Review citations read only the hot ``review_findings`` table,
    so findings already moved to the archive are not counted.
    """
    _validate_counter(limit_rules, "limit_rules")
    if task_ref is not None:
        _validate_text(task_ref, "task_ref")
    since_bound = normalize_usage_since(since)
    valid = None
    if valid_rule_ids is not None:
        valid = frozenset(_validate_rule_ids(sorted(valid_rule_ids), "valid_rule_ids"))

    metrics: dict[str, Counter[str]] = {name: Counter() for name in _USAGE_METRICS}
    totals = {"queried_events": 0, "injected_events": 0, "injected_bytes_total": 0}
    malformed = 0

    if conn is not None and _has_rule_events_table(conn):
        where, params = _scope_sql(
            task_column="task_ref", time_column="created_at", task_ref=task_ref, since=since_bound
        )
        for stage, rule_ids_json, payload_bytes in conn.execute(
            f"SELECT stage, rule_ids_json, payload_bytes FROM main.canon_rule_events{where}", params
        ):
            rule_ids = _json_rule_ids(rule_ids_json)
            if rule_ids is None or stage not in CANON_RULE_EVENT_STAGES:
                malformed += 1
                continue
            payload_bytes = _read_legacy_counter(payload_bytes) or 0
            totals[f"{stage}_events"] += 1
            metrics[f"{stage}_count"].update(rule_ids)
            if stage == "injected":
                totals["injected_bytes_total"] += payload_bytes
                for rule_id in rule_ids:
                    metrics["injected_bytes_total"][rule_id] += payload_bytes

    if conn is not None:
        cited, reversed_counts, cache_malformed = decision_canon_outcomes(conn, task_ref=task_ref, since=since_bound)
        metrics["decision_citations"].update(cited)
        metrics["decision_reversals"].update(reversed_counts)
        malformed += cache_malformed

    finding_columns = _table_columns(conn, "review_findings") if conn is not None else set()
    if conn is not None and {"task_ref", "created_at", "description"} <= finding_columns:
        text_columns = [name for name in REVIEW_FINDING_CITATION_FIELDS if name in finding_columns]
        flags = [name for name in ("impact", "status", "human_label") if name in finding_columns]
        where, params = _scope_sql(
            task_column="task_ref", time_column="created_at", task_ref=task_ref, since=since_bound
        )
        previous_factory = conn.row_factory
        conn.row_factory = sqlite3.Row
        try:
            rows = conn.execute(f"SELECT {', '.join(text_columns + flags)} FROM main.review_findings{where}", params)
            for row in rows:
                if "status" in flags and row["status"] == "superseded":
                    continue
                blocking = (
                    "impact" in flags
                    and row["impact"] == "blocking"
                    and not ("human_label" in flags and row["human_label"] == "not_defect")
                )
                key = "review_blocking_findings" if blocking else "review_nonblocking_findings"
                metrics[key].update(review_finding_canon_citations(row))
        finally:
            conn.row_factory = previous_factory

    if conn is not None and _has_handoff_lint_runs_table(conn):
        where, params = _scope_sql(
            task_column="task_ref", time_column="created_at", task_ref=task_ref, since=since_bound
        )
        for (rule_ids_json,) in conn.execute(f"SELECT rule_ids_json FROM main.handoff_canon_lint_runs{where}", params):
            rule_ids = _json_rule_ids(rule_ids_json)
            if rule_ids is None:
                malformed += 1
            else:
                metrics["lint_catches"].update(rule_ids)

    if (
        conn is not None
        and task_ref is None
        and _has_legacy_lint_runs_table(conn)
        and (since_bound is None or "created_at" in _table_columns(conn, "canon_lint_runs"))
    ):
        where, params = _scope_sql(task_column=None, time_column="created_at", task_ref=None, since=since_bound)
        for (rule_hits_json,) in conn.execute(f"SELECT rule_hits_json FROM main.canon_lint_runs{where}", params):
            try:
                rule_hits = json.loads(rule_hits_json)
            except (TypeError, ValueError, RecursionError):
                rule_hits = None
            if not isinstance(rule_hits, dict):
                malformed += 1
                continue
            for rule_id, value in rule_hits.items():
                count = _read_legacy_counter(value)
                if count is None:
                    malformed += 1
                else:
                    metrics["lint_catches"][rule_id] += count
    if malformed:
        _log.warning("Ignored %d malformed rows in Canon usage telemetry", malformed)

    rule_ids = sorted(set().union(*metrics.values()))
    rules: list[dict[str, Any]] = []
    for rule_id in rule_ids:
        rule: dict[str, Any] = {"rule_id": rule_id, **{name: metrics[name][rule_id] for name in _USAGE_METRICS}}
        actions = rule["decision_reversals"] + rule["review_blocking_findings"] + rule["lint_catches"]
        rule["citation_count"] = (
            rule["decision_citations"] + rule["review_blocking_findings"] + rule["review_nonblocking_findings"]
        )
        # A rule with no injections has no denominator, so its rate is undefined ([CAL-02]).
        rule["action_rate"] = round(actions / rule["injected_count"], 6) if rule["injected_count"] else None
        rules.append(rule)
    ranked = sorted(rules, key=lambda rule: (-rule["injected_count"], -rule["queried_count"], rule["rule_id"]))

    return {
        "task_ref": task_ref,
        "since": since_bound,
        "totals": {
            **totals,
            **{name: sum(metrics[name].values()) for name in _USAGE_METRICS[3:]},
        },
        "malformed_rows": malformed,
        "rules": ranked[:limit_rules],
        "rules_total": len(ranked),
        "rules_truncated": len(ranked) > limit_rules,
        "zero_action_injected_rules": [
            rule["rule_id"]
            for rule in rules
            if rule["injected_count"]
            and not (rule["decision_reversals"] or rule["review_blocking_findings"] or rule["lint_catches"])
        ],
        "rule_ids_validated": valid is not None,
        "unrecognized_rule_ids": None if valid is None else [rule_id for rule_id in rule_ids if rule_id not in valid],
        "anti_goodhart_note": ANTI_GOODHART_NOTE,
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
