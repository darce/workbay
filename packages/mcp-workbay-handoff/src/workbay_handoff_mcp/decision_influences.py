"""Record decision citations and the sources that influenced a decision."""

from __future__ import annotations

import json
import re
import sqlite3
from collections import Counter, defaultdict
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from math import isfinite
from pathlib import Path
from textwrap import dedent
from typing import Any

from .coordination_declaration import immutable_fact_condition
from .shared_schema import HANDOFF_SQLITE_BUSY_TIMEOUT_MS, _assert_schema_version_compatible, connect_handoff_db

# Family prefixes from the verified Heuristics Canon v0.27.1 release manifest.
_CANON_FAMILIES = frozenset(
    """
    A11Y AGT AIPX ALG API ARCH ATTRIB AUDIT BIAS BOOT BOUND BRND CAL CLM COG COL CON COST
    DATA DBG DIAG DOM DRIFT EMB EVAL EXP FAIR FLOW FM FORE FORM GRPH GTM HAI HITL IDNT IDX INT
    LAY MEAS MLDATA MODEL NAME NAV NDM NEG OBS OPS PERC PERF PG PHP PROD PROV RAG REF RES RLSE
    RSCH SEC SECD SERVE STOR STRAT TEAM TEST TRACK TYPE UI UXR VIZ VSEG WEB WP WRIT
    """.split()
)
_RULE_ID = r"[A-Z][A-Z0-9]*-[0-9]{2}"
_RULE_CITATION = re.compile(rf"\[({_RULE_ID})\]")
_RULE_REF = re.compile(_RULE_ID)
_EMBEDDING_DECISION = re.compile(r"(?:decision[: ]+)?([1-9][0-9]*)", re.IGNORECASE)
_DECISION_SOURCE = re.compile(r"decision:([1-9][0-9]{0,18})")
_MINED_TASK_REF = re.compile(r"[A-Z][A-Z0-9]*(?:-[A-Z0-9]+)+")
_MINED_SCORE = re.compile(r"[+-]?[0-9]+\.[0-9]+")
_KINDS = frozenset({"canon", "semantic_embedding", "canon_lint", "review_gate", "operator", "bug_evidence"})
_CITATION_TRIGGER = "decisions_invalidate_canon_citations_v2"
_PRUNE_GUARD = "decisions_preserve_influence_evidence_v2"
OPAQUE_DECISION_SOURCE = "null"
ARCHIVED_DECISION_IDENTITIES = "archived_decision_identities"
_SNAPSHOT_IDENTITY_SECTIONS = ("decisions", "decision_source_identities", ARCHIVED_DECISION_IDENTITIES)
DecisionSourceKey = tuple[str, str, str]  # task_ref, decision, session


def _is_canon_rule_id(rule_id: str) -> bool:
    return _RULE_REF.fullmatch(rule_id) is not None and rule_id.partition("-")[0] in _CANON_FAMILIES


def normalize_canon_rule_id(rule_id: str) -> str | None:
    normalized = rule_id.upper()
    return normalized if _is_canon_rule_id(normalized) else None


def extract_canon_rule_ids(text: str) -> list[str]:
    """Return bracketed rule IDs in recognized Canon families, sorted and deduplicated."""
    return sorted({rule for rule in _RULE_CITATION.findall(text) if _is_canon_rule_id(rule)})


def ensure_decision_influences_schema(conn: sqlite3.Connection) -> None:
    """Install the additive schema while holding the write lock across inspection and DDL."""
    owns_transaction = not conn.in_transaction
    if owns_transaction:
        conn.execute("BEGIN IMMEDIATE")
    try:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(decisions)")}
        # Native schema bootstrap also adds the two reversal fields. Install
        # them before the guard so a subsequent older writer already has a
        # reversal-aware trigger on a pre-reversal database.
        for name, sql_type in (
            ("canon_rules_cited_json", "TEXT"),
            ("supersedes_decision_id", "INTEGER"),
            ("reversal_cause", "TEXT"),
        ):
            if name not in columns:
                conn.execute(f"ALTER TABLE decisions ADD COLUMN {name} {sql_type}")
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS decision_influences (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                decision_id INTEGER NOT NULL REFERENCES decisions(id) ON DELETE CASCADE,
                influence_kind TEXT NOT NULL,
                source_ref TEXT NOT NULL,
                reversed INTEGER NOT NULL DEFAULT 0,
                score REAL,
                origin TEXT NOT NULL DEFAULT 'recorded',
                created_at TEXT NOT NULL,
                source_decision_key_json TEXT,
                UNIQUE (decision_id, influence_kind, source_ref, reversed)
            )
            """
        )
        if "source_decision_key_json" not in {row[1] for row in conn.execute("PRAGMA table_info(decision_influences)")}:
            conn.execute("ALTER TABLE decision_influences ADD COLUMN source_decision_key_json TEXT")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_decision_influences_kind_reversed "
            "ON decision_influences(influence_kind, reversed)"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_decision_influences_decision ON decision_influences(decision_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_decision_influences_source ON decision_influences(source_ref)")
        _freeze_legacy_decision_sources(conn)
        conn.execute(
            """
            CREATE TRIGGER IF NOT EXISTS decisions_freeze_unbound_influence_sources
            AFTER INSERT ON decisions
            BEGIN
                UPDATE decision_influences SET source_decision_key_json = 'null'
                WHERE source_ref = 'decision:' || NEW.id AND source_decision_key_json IS NULL;
            END
            """
        )
        if not _citation_trigger_installed(conn):
            conn.execute("DROP TRIGGER IF EXISTS decisions_invalidate_canon_citations")
            mutable = f" AND NOT {immutable_fact_condition()}" if {"decision", "session"} <= columns else ""
            conn.execute(
                f"UPDATE decisions SET canon_rules_cited_json = NULL WHERE canon_rules_cited_json IS NOT NULL{mutable}"
            )
        _install_trigger(
            conn,
            _CITATION_TRIGGER,
            f"""
            CREATE TRIGGER {_CITATION_TRIGGER}
            AFTER UPDATE OF rationale, supersedes_decision_id, reversal_cause ON decisions
            WHEN NEW.rationale IS NOT OLD.rationale
                OR NEW.supersedes_decision_id IS NOT OLD.supersedes_decision_id
                OR NEW.reversal_cause IS NOT OLD.reversal_cause
            BEGIN
                UPDATE decisions SET canon_rules_cited_json = NULL WHERE id = NEW.id;
            END
            """,
        )
        # Older writers can change reversal fields without rebuilding the
        # derived link. Drop that link so the current fields govern reports.
        conn.execute(
            """
            CREATE TRIGGER IF NOT EXISTS decisions_invalidate_formal_influences
            AFTER UPDATE OF supersedes_decision_id, reversal_cause ON decisions
            WHEN NEW.supersedes_decision_id IS NOT OLD.supersedes_decision_id
                 OR NEW.reversal_cause IS NOT OLD.reversal_cause
            BEGIN
                DELETE FROM decision_influences WHERE decision_id = NEW.id AND origin = 'formal_cause';
            END
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_decisions_influence_parent ON decisions(supersedes_decision_id) "
            "WHERE supersedes_decision_id IS NOT NULL"
        )
        # Mixed-version writers share this database. Bulk deletion must use the
        # archive or replacement path that accounts for the affected evidence.
        has_archives = conn.execute("PRAGMA table_info(task_archives)").fetchone() is not None
        protected = decision_evidence_condition("OLD")
        if has_archives and {"task_ref", "decision", "session"} <= columns:
            protected += f" OR {_archived_source_condition()}"
        conn.execute("CREATE TABLE IF NOT EXISTS decision_evidence_prune_v2 (decision_id INTEGER PRIMARY KEY)")
        conn.execute("DROP TRIGGER IF EXISTS decisions_preserve_influence_evidence")
        _install_trigger(
            conn,
            _PRUNE_GUARD,
            f"""
            CREATE TRIGGER {_PRUNE_GUARD}
            BEFORE DELETE ON decisions
            WHEN NOT EXISTS (SELECT 1 FROM decision_evidence_prune_v2 WHERE decision_id = OLD.id)
                 AND ({protected})
            BEGIN
                SELECT RAISE(ABORT, 'decision_evidence_requires_preservation');
            END
            """,
        )
        if has_archives:
            _ensure_archive_evidence_guard(conn)
            if "task_ref" in columns:
                _ensure_archive_retention_guard(conn)
        # A connection in Python autocommit mode ignores commit()/rollback().
        if owns_transaction:
            conn.execute("COMMIT")
    except BaseException:
        if owns_transaction and conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def decision_evidence_condition(
    ref: str, *, has_reversals: bool = True, has_influences: bool = True, has_source_keys: bool = True
) -> str:
    conditions = []
    if has_influences:
        known_source = " AND source_decision_key_json IS NOT 'null'" if has_source_keys else ""
        conditions.extend(
            (
                f"EXISTS (SELECT 1 FROM decision_influences WHERE decision_id = {ref}.id)",
                f"EXISTS (SELECT 1 FROM decision_influences WHERE source_ref = 'decision:' || {ref}.id{known_source})",
            )
        )
    if has_reversals:
        conditions.extend(
            (
                f"{ref}.supersedes_decision_id IS NOT NULL",
                f"{ref}.reversal_cause IS NOT NULL",
                f"EXISTS (SELECT 1 FROM decisions WHERE supersedes_decision_id = {ref}.id)",
            )
        )
    return " OR ".join(conditions)


def _install_trigger(conn: sqlite3.Connection, name: str, definition: str) -> bool:
    definition = dedent(definition).strip()
    installed = conn.execute("SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND name = ?", (name,)).fetchone()
    if installed is not None and installed[0] == definition:
        return False
    conn.execute(f"DROP TRIGGER IF EXISTS {name}")
    conn.execute(definition)
    return True


def _archived_source_condition() -> str:
    sections = json.dumps(_SNAPSHOT_IDENTITY_SECTIONS)
    # A different archive can retain a historical source ID after the source
    # task was restored under a new ID. Compare its portable identity first.
    return dedent(f"""
        EXISTS (
            SELECT 1 FROM task_archives AS a
            WHERE a.task_ref != OLD.task_ref AND json_valid(a.snapshot_json)
              AND EXISTS (
                WITH packet_keys AS (
                    SELECT json_extract(entry.value, '$.id') AS id,
                           COALESCE(json_extract(entry.value, '$.task_ref'), a.task_ref) AS task_ref,
                           json_extract(entry.value, '$.decision') AS decision,
                           json_extract(entry.value, '$.session') AS session
                    FROM json_each('{sections}') AS section
                    CROSS JOIN json_each(
                        CASE WHEN json_valid(a.snapshot_json) THEN a.snapshot_json END, '$.' || section.value
                    ) AS entry
                    WHERE entry.type = 'object'
                ), edges(source_id, portable_key, formal) AS (
                    SELECT json_extract(entry.value, '$.supersedes_decision_id'), NULL, 1
                    FROM json_each(
                        CASE WHEN json_valid(a.snapshot_json) THEN a.snapshot_json END, '$.decisions'
                    ) AS entry
                    WHERE entry.type = 'object'
                      AND json_type(entry.value, '$.supersedes_decision_id') = 'integer'
                    UNION ALL
                    SELECT CAST(substr(json_extract(entry.value, '$.source_ref'), 10) AS INTEGER),
                           json_extract(entry.value, '$.source_decision_key_json'), 0
                    FROM json_each(
                        CASE WHEN json_valid(a.snapshot_json) THEN a.snapshot_json END, '$.decision_influences'
                    ) AS entry
                    WHERE entry.type = 'object'
                      AND json_extract(entry.value, '$.source_ref') GLOB 'decision:[1-9]*'
                      AND json_extract(entry.value, '$.source_decision_key_json') IS NOT 'null'
                )
                SELECT 1 FROM edges AS edge
                LEFT JOIN packet_keys AS key ON key.id = edge.source_id AND edge.portable_key IS NULL
                WHERE CASE
                    WHEN json_valid(edge.portable_key) THEN
                        json_extract(edge.portable_key, '$[0]') = OLD.task_ref
                        AND json_extract(edge.portable_key, '$[1]') = OLD.decision
                        AND json_extract(edge.portable_key, '$[2]') = OLD.session
                    WHEN key.id IS NOT NULL THEN
                        key.task_ref = OLD.task_ref AND key.decision = OLD.decision AND key.session = OLD.session
                    WHEN edge.formal THEN edge.source_id = OLD.id OR (
                        NOT EXISTS (SELECT 1 FROM decisions WHERE id = edge.source_id)
                        AND EXISTS (
                            SELECT 1 FROM task_archives AS history
                            CROSS JOIN json_each('{sections}') AS section
                            CROSS JOIN json_each(
                                CASE WHEN json_valid(history.snapshot_json) THEN history.snapshot_json END,
                                '$.' || section.value
                            ) AS entry
                            WHERE history.task_ref = OLD.task_ref AND json_valid(history.snapshot_json)
                              AND section.value != 'decision_source_identities' AND entry.type = 'object'
                              AND json_extract(entry.value, '$.id') = edge.source_id
                              AND json_extract(entry.value, '$.decision') = OLD.decision
                              AND json_extract(entry.value, '$.session') = OLD.session
                        )
                    )
                END
              )
        )
        """).strip()


def _ensure_archive_evidence_guard(conn: sqlite3.Connection) -> None:
    # Earlier archive writers could authorize an overwrite after checking
    # only for empty sections. Their authorization cannot bypass this guard.
    conn.execute("CREATE TABLE IF NOT EXISTS archive_evidence_write_v2 (task_ref TEXT PRIMARY KEY)")
    sections = json.dumps((*_SNAPSHOT_IDENTITY_SECTIONS, "decision_influences", "verified_tests"))
    installed = _install_trigger(
        conn,
        "task_archives_preserve_decision_evidence",
        f"""
        CREATE TRIGGER task_archives_preserve_decision_evidence
        BEFORE UPDATE OF snapshot_json ON task_archives
        WHEN NEW.snapshot_json IS NOT OLD.snapshot_json
             AND NOT EXISTS (SELECT 1 FROM archive_evidence_write_v2 WHERE task_ref = OLD.task_ref)
             AND EXISTS (
                SELECT 1 FROM json_each('{sections}') AS section
                CROSS JOIN json_each(
                    CASE WHEN json_valid(OLD.snapshot_json) THEN OLD.snapshot_json END, '$.' || section.value
                ) AS retained
                WHERE retained.type = 'object' AND NOT EXISTS (
                    SELECT 1 FROM json_each(
                        CASE WHEN json_valid(NEW.snapshot_json) THEN NEW.snapshot_json END, '$.' || section.value
                    ) AS incoming
                    WHERE incoming.type = 'object' AND NOT EXISTS (
                        SELECT 1 FROM json_each(retained.value) AS attr
                        WHERE (section.value != 'decisions' OR attr.key IN (
                            'id', 'task_ref', 'decision', 'session', 'supersedes_decision_id', 'reversal_cause'
                        ))
                          AND (section.value != 'verified_tests' OR attr.key != 'traces')
                          AND NOT (section.value = 'decision_influences' AND attr.type = 'null'
                                   AND attr.key IN ('source_decision_key_json', 'score'))
                          AND NOT EXISTS (
                              SELECT 1 FROM json_each(incoming.value) AS replacement
                              WHERE replacement.key = attr.key AND replacement.type = attr.type
                                AND replacement.value IS attr.value
                          )
                    ) AND (section.value != 'verified_tests' OR NOT EXISTS (
                        SELECT 1 FROM json_each(retained.value, '$.traces') AS trace
                        WHERE json_type(retained.value, '$.traces') = 'array' AND NOT EXISTS (
                            SELECT 1 FROM json_each(incoming.value, '$.traces') AS copy
                            WHERE copy.key = trace.key AND copy.type = trace.type AND copy.value IS trace.value
                        )
                    ))
                )
             )
        BEGIN
            SELECT RAISE(ABORT, 'archive_decision_evidence_requires_preservation');
        END
        """,
    )
    if installed:
        _freeze_archived_decision_sources(conn)


def _archive_dependencies_sql(*, has_reversals: bool, influence_columns: set[str]) -> str:
    """Resolve archive dependencies for both retention planning and the delete guard."""
    live_references = []
    if has_reversals:
        live_references.append(
            "SELECT NULL, supersedes_decision_id, NULL, 1 FROM decisions WHERE supersedes_decision_id IS NOT NULL"
        )
    if influence_columns:
        key = "i.source_decision_key_json" if "source_decision_key_json" in influence_columns else "NULL"
        live_references.append(f"""
            SELECT NULL, CAST(substr(i.source_ref, 10) AS INTEGER), {key}, 1
            FROM decision_influences AS i JOIN decisions AS d ON d.id = i.decision_id
            WHERE i.source_ref GLOB 'decision:[1-9]*'
              AND i.source_ref = 'decision:' || CAST(substr(i.source_ref, 10) AS INTEGER)
              AND {key} IS NOT 'null'
        """)
    live_sql = "".join(f"UNION ALL {query}\n" for query in live_references)
    sections = json.dumps(_SNAPSHOT_IDENTITY_SECTIONS)
    return f"""
        WITH packets AS (
            SELECT task_ref, CASE WHEN json_valid(snapshot_json) THEN snapshot_json END AS snapshot
            FROM task_archives
        ), packet_keys AS (
            SELECT p.task_ref AS archive_owner, json_extract(entry.value, '$.id') AS id,
                   COALESCE(json_extract(entry.value, '$.task_ref'), p.task_ref) AS source_task,
                   section.value != 'decision_source_identities' AS resident_id
            FROM packets AS p
            CROSS JOIN json_each('{sections}') AS section
            CROSS JOIN json_each(p.snapshot, '$.' || section.value) AS entry
            WHERE entry.type = 'object' AND json_type(entry.value, '$.id') = 'integer'
        ), archived_links AS (
            SELECT p.task_ref, json_extract(entry.value, '$.source_ref') AS ref,
                   json_extract(entry.value, '$.source_decision_key_json') AS portable_key
            FROM packets AS p CROSS JOIN json_each(p.snapshot, '$.decision_influences') AS entry
            WHERE entry.type = 'object'
        ), edges(archive_owner, source_id, portable_key, lookup_resident) AS (
            SELECT p.task_ref, json_extract(entry.value, '$.supersedes_decision_id'), NULL, 1
            FROM packets AS p CROSS JOIN json_each(p.snapshot, '$.decisions') AS entry
            WHERE entry.type = 'object' AND json_type(entry.value, '$.supersedes_decision_id') = 'integer'
            UNION ALL
            SELECT task_ref, CAST(substr(ref, 10) AS INTEGER), portable_key, portable_key IS NOT NULL
            FROM archived_links
            WHERE ref GLOB 'decision:[1-9]*' AND ref = 'decision:' || CAST(substr(ref, 10) AS INTEGER)
              AND portable_key IS NOT 'null'
            {live_sql}
        ), dependencies AS (
            SELECT e.archive_owner, COALESCE(
                json_extract(CASE WHEN json_valid(e.portable_key) THEN e.portable_key END, '$[0]'),
                captured.source_task, live.task_ref, archived.archive_owner
            ) AS source
            FROM edges AS e
            LEFT JOIN packet_keys AS captured ON captured.archive_owner = e.archive_owner AND captured.id = e.source_id
            LEFT JOIN decisions AS live ON e.lookup_resident AND live.id = e.source_id
            LEFT JOIN packet_keys AS archived ON e.lookup_resident AND live.id IS NULL
                                             AND archived.resident_id AND archived.id = e.source_id
        )
        SELECT archive_owner, source FROM dependencies WHERE source IS NOT NULL AND archive_owner IS NOT source
    """


def archive_decision_dependencies(conn: sqlite3.Connection) -> Iterator[tuple[str | None, str]]:
    """Yield source archives required by another archive or by a live decision."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(decisions)")}
    influence_columns = {row[1] for row in conn.execute("PRAGMA table_info(decision_influences)")}
    query = _archive_dependencies_sql(
        has_reversals="supersedes_decision_id" in columns, influence_columns=influence_columns
    )
    yield from conn.execute(query)


def _ensure_archive_retention_guard(conn: sqlite3.Connection) -> None:
    conn.execute("CREATE TABLE IF NOT EXISTS archive_retention_batch (task_ref TEXT PRIMARY KEY)")
    dependencies = _archive_dependencies_sql(has_reversals=True, influence_columns={"source_decision_key_json"})
    _install_trigger(
        conn,
        "task_archives_preserve_decision_sources",
        f"""
        CREATE TRIGGER task_archives_preserve_decision_sources
        BEFORE DELETE ON task_archives
        WHEN EXISTS (
            SELECT 1 FROM ({dependencies}) AS refs
            WHERE refs.source = OLD.task_ref AND NOT EXISTS (
                SELECT 1 FROM archive_retention_batch WHERE task_ref = refs.archive_owner
            )
        )
        BEGIN
            SELECT RAISE(ABORT, 'archive_decision_source_requires_preservation');
        END
        """,
    )


def delete_expired_archives(conn: sqlite3.Connection, task_refs: Sequence[str]) -> None:
    """Delete a checked batch atomically, including mutually dependent expired archives."""
    if not task_refs:
        return
    if not conn.in_transaction:
        raise ValueError("Archive retention requires a writer transaction")
    encoded = json.dumps(task_refs)
    guarded = conn.execute("PRAGMA table_info(archive_retention_batch)").fetchone() is not None
    if guarded:
        conn.execute("INSERT INTO archive_retention_batch SELECT value FROM json_each(?)", (encoded,))
    try:
        conn.execute("DELETE FROM task_archives WHERE task_ref IN (SELECT value FROM json_each(?))", (encoded,))
    finally:
        if guarded:
            conn.execute("DELETE FROM archive_retention_batch")


@contextmanager
def permit_archive_evidence_update(conn: sqlite3.Connection, task_ref: str) -> Iterator[None]:
    """Authorize a snapshot write whose caller has accounted for earlier evidence."""
    if not conn.in_transaction:
        raise ValueError("Archive evidence updates require a writer transaction")
    _ensure_archive_evidence_guard(conn)
    conn.execute("INSERT INTO archive_evidence_write_v2 (task_ref) VALUES (?)", (task_ref,))
    try:
        yield
    finally:
        conn.execute("DELETE FROM archive_evidence_write_v2 WHERE task_ref = ?", (task_ref,))


def delete_preserved_decisions(conn: sqlite3.Connection, ids: set[int]) -> None:
    """Delete rows after the caller has moved or explicitly replaced their evidence."""
    if not ids:
        return
    if not conn.in_transaction:
        raise ValueError("Decision pruning requires a writer transaction")
    encoded = json.dumps(sorted(ids))
    conn.execute("INSERT INTO decision_evidence_prune_v2 SELECT value FROM json_each(?)", (encoded,))
    try:
        conn.execute("DELETE FROM decisions WHERE id IN (SELECT value FROM json_each(?))", (encoded,))
    finally:
        conn.execute(
            "DELETE FROM decision_evidence_prune_v2 WHERE decision_id IN (SELECT value FROM json_each(?))", (encoded,)
        )


def _citation_trigger_installed(conn: sqlite3.Connection) -> bool:
    return (
        conn.execute("SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = ?", (_CITATION_TRIGGER,)).fetchone()
        is not None
    )


def formal_canon_rule(decision_id: int, supersedes_decision_id: int | None, reversal_cause: str | None) -> str | None:
    if (
        not isinstance(reversal_cause, str)
        or type(supersedes_decision_id) is not int
        or supersedes_decision_id <= 0
        or supersedes_decision_id == decision_id
    ):
        return None
    namespace, _, source = reversal_cause.strip().partition(":")
    if namespace.lower() == "canon":
        return normalize_canon_rule_id(source.strip())
    return None


def _validate_kind(kind: object) -> str:
    if not isinstance(kind, str) or kind not in _KINDS:
        raise ValueError(f"Unknown influence_kind {kind!r}")
    return kind


def _embedding_source_ref(source_ref: str) -> str:
    match = _EMBEDDING_DECISION.fullmatch(source_ref)
    return f"decision:{match[1]}" if match else source_ref


def influence_source_decision_id(kind: str, source_ref: str) -> int | None:
    ref = _embedding_source_ref(source_ref.strip()) if kind == "semantic_embedding" else source_ref.strip()
    match = _DECISION_SOURCE.fullmatch(ref)
    if match is not None and (decision_id := int(match[1])) <= 2**63 - 1:
        return decision_id
    return None


def encode_decision_source_key(key: DecisionSourceKey | None) -> str:
    return json.dumps(key, ensure_ascii=False, separators=(",", ":"))


def decode_decision_source_key(encoded: object) -> DecisionSourceKey:
    if isinstance(encoded, str):
        try:
            value = json.loads(encoded)
        except (ValueError, RecursionError) as exc:
            raise ValueError("Invalid portable decision source key") from exc
        if isinstance(value, list) and len(value) == 3 and all(isinstance(part, str) for part in value):
            return value[0], value[1], value[2]
    raise ValueError("Invalid portable decision source key")


def _snapshot_identity_keys(snapshot: Mapping[str, Any], task_ref: str) -> Iterator[tuple[int, DecisionSourceKey]]:
    for section in _SNAPSHOT_IDENTITY_SECTIONS:
        rows = snapshot.get(section)
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict) or type(row.get("id")) is not int:
                continue
            task, decision, session = row.get("task_ref", task_ref), row.get("decision"), row.get("session")
            if isinstance(task, str) and isinstance(decision, str) and isinstance(session, str):
                yield row["id"], (task, decision, session)


def _snapshot_source_keys(snapshot: Mapping[str, Any], task_ref: str) -> dict[int, DecisionSourceKey | None]:
    keys: dict[int, DecisionSourceKey | None] = {}
    for source_id, key in _snapshot_identity_keys(snapshot, task_ref):
        if keys.setdefault(source_id, key) != key:
            keys[source_id] = None
    return keys


def freeze_archived_influence_sources(snapshot: Mapping[str, Any], task_ref: str, links: Sequence[dict]) -> bool:
    """Annotate legacy links using only the identity captured in their own archive."""
    unbound = []
    for row in links:
        if not isinstance(row, dict) or row.get("source_decision_key_json") is not None:
            continue
        ref = row.get("source_ref")
        if isinstance(ref, str) and (source_id := influence_source_decision_id(row.get("influence_kind", ""), ref)):
            unbound.append((source_id, row))
    if not unbound:
        return False
    keys = _snapshot_source_keys(snapshot, task_ref)
    for source_id, row in unbound:
        row["source_decision_key_json"] = encode_decision_source_key(keys.get(source_id))
    return True


def _freeze_archived_decision_sources(conn: sqlite3.Connection) -> None:
    for task_ref, encoded in conn.execute(
        """
        SELECT task_ref, snapshot_json FROM task_archives
        WHERE EXISTS (
            SELECT 1 FROM json_each(
                CASE WHEN json_valid(snapshot_json) THEN snapshot_json END, '$.decision_influences'
            ) AS entry
            WHERE entry.type = 'object' AND json_extract(entry.value, '$.source_decision_key_json') IS NULL
              AND json_extract(entry.value, '$.source_ref') GLOB 'decision:[1-9]*'
        )
        """
    ).fetchall():
        snapshot = json.loads(encoded)
        links = snapshot["decision_influences"]
        if isinstance(links, list) and freeze_archived_influence_sources(snapshot, task_ref, links):
            conn.execute(
                "UPDATE task_archives SET snapshot_json = ? WHERE task_ref = ?", (json.dumps(snapshot), task_ref)
            )


def archived_decision_keys(
    conn: sqlite3.Connection, *, task_ref: str | None = None, ids: set[int] | None = None, include_aliases: bool = True
) -> Iterator[tuple[int, DecisionSourceKey]]:
    """Read keys in resident archives. Their IDs belong to the same database."""
    if conn.execute("PRAGMA table_info(task_archives)").fetchone() is None:
        return
    task_filter = "AND a.task_ref = :task" if task_ref is not None else ""
    id_filter = (
        "AND json_extract(entry.value, '$.id') IN (SELECT value FROM json_each(:ids))" if ids is not None else ""
    )
    sections = ["decisions", ARCHIVED_DECISION_IDENTITIES] if include_aliases else ["decisions"]
    for decision_id, task, decision, session in conn.execute(
        f"""
        SELECT json_extract(entry.value, '$.id'), a.task_ref,
               json_extract(entry.value, '$.decision'), json_extract(entry.value, '$.session')
        FROM task_archives AS a
        CROSS JOIN json_each(:sections) AS section
        CROSS JOIN json_each(
            CASE WHEN json_valid(a.snapshot_json) THEN a.snapshot_json END, '$.' || section.value
        ) AS entry
        WHERE entry.type = 'object' {task_filter} {id_filter}
        """,
        {
            "task": task_ref,
            "ids": json.dumps(sorted(ids)) if ids is not None else None,
            "sections": json.dumps(sections),
        },
    ):
        if (
            type(decision_id) is int
            and 0 < decision_id <= 2**63 - 1
            and isinstance(decision, str)
            and isinstance(session, str)
        ):
            yield decision_id, (task, decision, session)


def decision_source_keys(conn: sqlite3.Connection, ids: set[int]) -> dict[int, DecisionSourceKey]:
    if not ids:
        return {}
    keys = {
        decision_id: (task_ref, decision, session)
        for decision_id, task_ref, decision, session in conn.execute(
            "SELECT id, task_ref, decision, session FROM decisions WHERE id IN (SELECT value FROM json_each(?))",
            (json.dumps(sorted(ids)),),
        )
    }
    missing = ids - keys.keys()
    if missing:
        for decision_id, key in archived_decision_keys(conn, ids=missing):
            if keys.setdefault(decision_id, key) != key:
                raise ValueError(f"Ambiguous archived decision identity for source {decision_id}")
    return keys


def _archived_link_source_keys(
    conn: sqlite3.Connection, owners: set[DecisionSourceKey]
) -> dict[tuple[DecisionSourceKey, str, int, int], str]:
    """Look up portable evidence captured for the same link in its owner's archive."""
    if conn.execute("PRAGMA table_info(task_archives)").fetchone() is None:
        return {}
    captured: dict[tuple[DecisionSourceKey, str, int, int], str] = {}
    for task_ref, encoded in conn.execute(
        """
        SELECT task_ref, snapshot_json FROM task_archives
        WHERE task_ref IN (SELECT value FROM json_each(?)) AND json_valid(snapshot_json)
        """,
        (json.dumps(sorted({owner[0] for owner in owners})),),
    ):
        snapshot = json.loads(encoded)
        links = snapshot.get("decision_influences") if isinstance(snapshot, dict) else None
        if not isinstance(links, list):
            continue
        keys = _snapshot_source_keys(snapshot, task_ref)
        for link in links:
            if not isinstance(link, dict) or type(owner_id := link.get("decision_id")) is not int:
                continue
            owner = keys.get(owner_id)
            kind, ref, reversed_flag = link.get("influence_kind"), link.get("source_ref"), link.get("reversed", 0)
            if (
                owner is None
                or owner not in owners
                or not isinstance(kind, str)
                or not isinstance(ref, str)
                or reversed_flag not in (0, 1)
            ):
                continue
            source_id = influence_source_decision_id(kind, ref)
            if source_id is None:
                continue
            portable = link.get("source_decision_key_json")
            if portable is None:
                if (source_key := keys.get(source_id)) is None:
                    continue
                portable = encode_decision_source_key(source_key)
            elif portable != OPAQUE_DECISION_SOURCE:
                try:
                    portable = encode_decision_source_key(decode_decision_source_key(portable))
                except ValueError:
                    portable = OPAQUE_DECISION_SOURCE
            link_key = owner, kind, source_id, reversed_flag
            if captured.setdefault(link_key, portable) != portable:
                captured[link_key] = OPAQUE_DECISION_SOURCE
    return captured


def annotate_legacy_live_influence_sources(conn: sqlite3.Connection, links: Sequence[dict]) -> None:
    """Resolve legacy numeric sources using evidence available before schema installation."""
    candidates = []
    for link in links:
        if link.get("source_decision_key_json") is not None:
            continue
        source_id = influence_source_decision_id(link["influence_kind"], link["source_ref"])
        if source_id is None:
            continue
        candidates.append((link, source_id))
    if not candidates:
        return
    owners = decision_source_keys(conn, {link["decision_id"] for link, _ in candidates})
    captured = _archived_link_source_keys(conn, set(owners.values()))
    # An allocated decision ID no greater than the owner was already issued
    # when the owner was written. A later ID needs captured provenance, since
    # imports preserve timestamps and older refreshes copied the owner's time.
    keys = decision_source_keys(conn, {source for link, source in candidates if source <= link["decision_id"]})
    for link, source_id in candidates:
        owner_id = link["decision_id"]
        owner = owners.get(owner_id)
        portable = captured.get((owner, link["influence_kind"], source_id, link["reversed"])) if owner else None
        if portable is None:
            portable = encode_decision_source_key(keys.get(source_id) if source_id <= owner_id else None)
        link["source_decision_key_json"] = portable


def _freeze_legacy_decision_sources(conn: sqlite3.Connection) -> None:
    columns = ("id", "decision_id", "influence_kind", "source_ref", "reversed")
    links = [
        dict(zip(columns, row, strict=True))
        for row in conn.execute(
            """
            SELECT id, decision_id, influence_kind, source_ref, reversed FROM decision_influences
            WHERE source_decision_key_json IS NULL AND source_ref GLOB 'decision:[1-9]*'
            """
        )
    ]
    annotate_legacy_live_influence_sources(conn, links)
    conn.executemany(
        "UPDATE decision_influences SET source_decision_key_json = ? WHERE id = ?",
        ((link["source_decision_key_json"], link["id"]) for link in links if "source_decision_key_json" in link),
    )


def _snapshot_decision_source_references(
    snapshot: Mapping[str, Any], task_ref: str
) -> Iterator[tuple[int, DecisionSourceKey | None]]:
    decisions, links = (snapshot.get(section) for section in ("decisions", "decision_influences"))
    keys = dict(_snapshot_identity_keys(snapshot, task_ref))
    for row in decisions if isinstance(decisions, list) else ():
        if isinstance(row, dict) and type(parent := row.get("supersedes_decision_id")) is int:
            yield parent, keys.get(parent)
    for row in links if isinstance(links, list) else ():
        if not isinstance(row, dict) or not isinstance(ref := row.get("source_ref"), str):
            continue
        key_json = row.get("source_decision_key_json")
        source_id = influence_source_decision_id(row.get("influence_kind", ""), ref)
        if source_id is None or key_json == OPAQUE_DECISION_SOURCE:
            continue
        if key_json is None:
            if source_id in keys:
                yield source_id, keys[source_id]
        else:
            try:
                key = decode_decision_source_key(key_json)
            except ValueError:
                key = keys.get(source_id)  # Retain the numeric target of a damaged link.
            yield source_id, key


def archived_decision_source_references(conn: sqlite3.Connection) -> Iterator[tuple[str, DecisionSourceKey]]:
    """Yield each retained archive's references to portable decision source keys."""
    if conn.execute("PRAGMA table_info(task_archives)").fetchone() is None:
        return
    legacy: dict[int, set[str]] = defaultdict(set)
    sections = (*_SNAPSHOT_IDENTITY_SECTIONS, "decision_influences")
    for task_ref, encoded in conn.execute(
        "SELECT task_ref, json_extract(snapshot_json, ?, ?, ?, ?) FROM task_archives WHERE json_valid(snapshot_json)",
        tuple(f"$.{section}" for section in sections),
    ):
        snapshot = dict(zip(sections, json.loads(encoded), strict=True))
        for source_id, key in _snapshot_decision_source_references(snapshot, task_ref):
            if key is None:
                legacy[source_id].add(task_ref)
            else:
                yield task_ref, key
    # Legacy snapshots can carry numeric references without portable metadata.
    # Resolve them through the live table and retained identities as well.
    for source_id, key in decision_source_keys(conn, set(legacy)).items():
        for task_ref in sorted(legacy[source_id]):
            yield task_ref, key


def archived_decision_references(
    conn: sqlite3.Connection, candidates: Mapping[int, DecisionSourceKey]
) -> dict[int, str]:
    """Identify resident decisions still referenced by an archived snapshot."""
    if not candidates:
        return {}
    by_key = {key: decision_id for decision_id, key in candidates.items()}
    protected: dict[int, str] = {}
    for task_ref, key in archived_decision_source_references(conn):
        if (resident_id := by_key.get(key)) is not None:
            protected.setdefault(resident_id, task_ref)
    return protected


def _normalize_score(score: object) -> float | None:
    if score is None:
        return None
    if isinstance(score, bool) or not isinstance(score, (int, float)):
        raise ValueError("Influence score must be a finite number")
    try:
        normalized = float(score)
    except (ValueError, OverflowError) as exc:
        raise ValueError("Influence score must be a finite number") from exc
    if not isfinite(normalized):
        raise ValueError("Influence score must be a finite number")
    return normalized


def _normalize_influence(influence: Mapping[str, Any]) -> tuple[str, str, int, float | None]:
    kind = _validate_kind(influence.get("influence_kind"))
    source_ref = influence.get("source_ref")
    if not isinstance(source_ref, str) or not source_ref.strip():
        raise ValueError("Influence source_ref must be a nonempty string")
    source_ref = source_ref.strip()
    if kind == "canon":
        source_ref = normalize_canon_rule_id(source_ref) or source_ref
    elif kind == "semantic_embedding":
        source_ref = _embedding_source_ref(source_ref)
    reversed_flag = influence.get("reversed", False)
    if not isinstance(reversed_flag, int) or reversed_flag not in (0, 1):
        raise ValueError("Influence reversed must be a boolean or 0/1")
    return kind, source_ref, int(reversed_flag), _normalize_score(influence.get("score"))


def _store_influence(
    conn: sqlite3.Connection,
    key: tuple[int, str, str, int],
    score: float | None,
    origin: str,
    created_at: str | None,
    *,
    source_key_json: str | None = None,
) -> bool:
    # Writers hold the same transaction across the lookup and write. Avoid
    # attempted INSERTs on existing keys, which advance AUTOINCREMENT on replay.
    existing = conn.execute(
        """
        SELECT id, score, origin, source_decision_key_json FROM decision_influences
        WHERE decision_id = ? AND influence_kind = ? AND source_ref = ? AND reversed = ?
        """,
        key,
    ).fetchone()
    decision_id, kind, source_ref, _ = key
    if source_key_json is None and (ref_id := influence_source_decision_id(kind, source_ref)) is not None:
        # Once observed as opaque, a numeric label cannot bind to a later row.
        source_key_json = existing[3] if existing is not None else None
        if source_key_json is None:
            source_key_json = encode_decision_source_key(decision_source_keys(conn, {ref_id}).get(ref_id))
    if existing is None:
        conn.execute(
            """
            INSERT INTO decision_influences (
                decision_id, influence_kind, source_ref, reversed, score, origin, created_at, source_decision_key_json
            ) VALUES (?, ?, ?, ?, ?, ?, COALESCE(?, datetime('now')), ?)
            """,
            (*key, score, origin, created_at, source_key_json),
        )
        return True
    if origin == "formal_cause":
        return False
    link_id, existing_score, existing_origin, existing_source_key = existing
    if existing_origin == "formal_cause":
        conn.execute(
            """
            UPDATE decision_influences
            SET score = ?, origin = ?, created_at = COALESCE(?, datetime('now')), source_decision_key_json = ?
            WHERE id = ?
            """,
            (score, origin, created_at, source_key_json, link_id),
        )
        return True
    if existing_score != score and (existing_origin != origin or (existing_score is not None and score is not None)):
        raise ValueError(f"Conflicting influence score for decision {decision_id}, {kind} source {source_ref!r}")
    if existing_origin != origin and kind == "semantic_embedding":
        raise ValueError(f"Conflicting influence provenance for decision {decision_id}, {kind} source {source_ref!r}")
    if existing_source_key is not None and existing_source_key != source_key_json:
        raise ValueError(
            f"Conflicting influence source identity for decision {decision_id}, {kind} source {source_ref!r}"
        )
    # Unscored duplicates of the same evidence can fill in a missing score.
    retained_score = existing_score if score is None else score
    if (existing_score, existing_source_key) != (retained_score, source_key_json):
        conn.execute(
            "UPDATE decision_influences SET score = ?, source_decision_key_json = ? WHERE id = ?",
            (retained_score, source_key_json, link_id),
        )
    return existing_score != retained_score


def reconcile_formal_influence(
    conn: sqlite3.Connection,
    decision_id: int,
    supersedes_decision_id: int | None,
    reversal_cause: str | None,
    created_at: str | None,
) -> bool:
    """Rebuild the formal link from the decision, preserving independent evidence."""
    rule = formal_canon_rule(decision_id, supersedes_decision_id, reversal_cause)
    conn.execute(
        """
        DELETE FROM decision_influences WHERE decision_id = ? AND origin = 'formal_cause'
            AND (source_ref IS NOT ? OR influence_kind != 'canon' OR reversed != 1)
        """,
        (decision_id, rule),
    )
    return rule is not None and _store_influence(
        conn, (decision_id, "canon", rule, 1), None, "formal_cause", created_at
    )


def record_decision_influences(
    conn: sqlite3.Connection,
    decision_id: int,
    *,
    rationale: str = "",
    reversal_cause: str | None = None,
    supersedes_decision_id: int | None = None,
    influences: Sequence[Mapping[str, Any]] | None = None,
    created_at: str | None = None,
) -> str:
    """Write citations and influence links within the caller's decision transaction."""
    rows = [_normalize_influence(influence) for influence in influences or ()]
    for kind, source_ref, reversed_flag, score in rows:
        _store_influence(conn, (decision_id, kind, source_ref, reversed_flag), score, "recorded", created_at)
    reconcile_formal_influence(conn, decision_id, supersedes_decision_id, reversal_cause, created_at)

    # The persisted links include earlier recorded influences and the reconciled formal rule.
    rule_ids = set(extract_canon_rule_ids(rationale))
    rule_ids.update(
        source_ref
        for (source_ref,) in conn.execute(
            "SELECT source_ref FROM decision_influences WHERE decision_id = ? AND influence_kind = 'canon'",
            (decision_id,),
        )
        if _is_canon_rule_id(source_ref)
    )
    cited_json = json.dumps(sorted(rule_ids))
    conn.execute("UPDATE decisions SET canon_rules_cited_json = ? WHERE id = ?", (cited_json, decision_id))
    return cited_json


def restore_decision_influences(
    conn: sqlite3.Connection,
    rows: Sequence[Mapping[str, Any]],
    decision_ids: Mapping[int, int],
    source_ids: Mapping[int, int],
    source_keys: Mapping[int, DecisionSourceKey],
    snapshot_formal_rules: Mapping[int, str],
) -> int:
    """Restore independent links with their original provenance in the import transaction."""
    restored = 0
    seen: dict[tuple[int, str, str, int], int | None] = {}
    for row in rows:
        source_id = row.get("decision_id")
        if type(source_id) is not int or source_id not in decision_ids:
            raise ValueError(f"Influence decision_id {source_id!r} does not reference a decision in this import")
        kind, source_ref, reversed_flag, score = _normalize_influence(row)
        origin = row.get("origin", "recorded")
        if not isinstance(origin, str) or not origin.strip():
            raise ValueError("Influence origin must be a nonempty string")
        created_at = row.get("created_at")
        if created_at is not None and not isinstance(created_at, str):
            raise ValueError("Influence created_at must be a string")
        if origin == "formal_cause" and (
            kind != "canon" or not _is_canon_rule_id(source_ref) or reversed_flag != 1 or score is not None
        ):
            raise ValueError("Influence formal_cause must be an unscored reversed Canon rule")
        ref_id = influence_source_decision_id(kind, source_ref)
        source_key_json = row.get("source_decision_key_json")
        if ref_id is None and source_key_json is not None:
            raise ValueError(f"Influence source {source_ref!r} is not a decision reference")
        if ref_id is not None and source_key_json != OPAQUE_DECISION_SOURCE:
            if ref_id in source_ids:
                expected_key = source_keys[ref_id]
                if source_key_json is not None and decode_decision_source_key(source_key_json) != expected_key:
                    raise ValueError(f"Conflicting portable identity for influence source {source_ref!r}")
                source_key_json = encode_decision_source_key(expected_key)
                source_ref = f"decision:{source_ids[ref_id]}"
            elif source_key_json is not None or decision_source_keys(conn, {ref_id}):
                raise ValueError(f"Influence source {source_ref!r} has no portable identity in the snapshot")
            else:
                source_key_json = OPAQUE_DECISION_SOURCE
        key = (decision_ids[source_id], kind, source_ref, reversed_flag)
        if key in seen:
            if seen[key] != ref_id:
                raise ValueError(f"Multiple source decisions map to the same influence link {key!r}")
            raise ValueError(f"Multiple influence rows map to {key!r}")
        seen[key] = ref_id
        if origin == "formal_cause":
            if snapshot_formal_rules.get(key[0]) != source_ref:
                raise ValueError(f"Influence formal_cause {source_ref!r} does not match the snapshot decision reversal")
            # A valid older snapshot can disagree with the resident reversal
            # on merge. Preserve its original timestamp only if it still applies.
            parent, cause = conn.execute(
                "SELECT supersedes_decision_id, reversal_cause FROM decisions WHERE id = ?", (key[0],)
            ).fetchone()
            if formal_canon_rule(key[0], parent, cause) != source_ref:
                continue
        restored += _store_influence(conn, key, score, origin, created_at, source_key_json=source_key_json)
    return restored


def _mined_embedding_sources(refs: Sequence[str]) -> list[tuple[str, float | None]]:
    refs = [ref.strip() for ref in refs if ref.strip()]
    # The verified miner also emits a scored hit as [decision ref, task ref, score].
    if len(refs) == 3:
        decision_ref, task_ref, score = refs
        if (
            _EMBEDDING_DECISION.fullmatch(decision_ref)
            and _MINED_TASK_REF.fullmatch(task_ref)
            and _MINED_SCORE.fullmatch(score)
        ):
            return [(_embedding_source_ref(decision_ref), _normalize_score(float(score)))]
    return [(_embedding_source_ref(ref), None) for ref in refs]


def _mined_influences(row: Mapping[str, Any]) -> list[tuple[str, str, int, float | None]]:
    inferred = []
    for source in row["influence_sources"]:
        kind = _validate_kind(source)
        refs: list[tuple[str, float | None]] = []
        if kind == "canon":
            refs = [(rule, None) for rule in row["canon_rule_ids"] if _is_canon_rule_id(rule)]
        elif kind == "semantic_embedding":
            refs = _mined_embedding_sources(row["embedding_refs"])
        # Some mined sources have no independent ID. Their evidence lives on the decision.
        inferred.extend((kind, ref, 1, score) for ref, score in refs or [(f"decision:{row['id']}", None)])
    return inferred


def backfill_mined_reversals(db_path: Path, jsonl_path: Path) -> dict[str, int]:
    """Import verified links and count newly retained evidence, including promotions."""
    with jsonl_path.open(encoding="utf-8") as stream:
        rows = [json.loads(line) for line in stream if line.strip()]

    inserted = skipped = 0
    # Open without the handoff writer factory's persistent WAL-mode conversion.
    uri = f"{db_path.expanduser().resolve().as_uri()}?mode=rw"
    with closing(sqlite3.connect(uri, uri=True, timeout=HANDOFF_SQLITE_BUSY_TIMEOUT_MS / 1000)) as conn, conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("BEGIN IMMEDIATE")
        _assert_schema_version_compatible(conn)
        ensure_decision_influences_schema(conn)
        for row in rows:
            decision_id = row.get("id")
            if row.get("is_reversal") is not True or type(decision_id) is not int or not 0 < decision_id <= 2**63 - 1:
                skipped += 1
                continue
            decision = conn.execute("SELECT task_ref FROM decisions WHERE id = ?", (decision_id,)).fetchone()
            if decision is None or (row.get("task_ref") is not None and row["task_ref"] != decision[0]):
                skipped += 1
                continue
            for kind, source_ref, reversed_flag, score in _mined_influences(row):
                inserted += _store_influence(
                    conn, (decision_id, kind, source_ref, reversed_flag), score, "mined_backfill", row.get("created_at")
                )
    return {"processed": len(rows), "inserted": inserted, "skipped": skipped}


def query_influence_metrics(db_path: Path, *, task_ref: str | None = None) -> dict[str, Any]:
    """Count distinct influenced decisions, with read-time support for legacy decisions."""
    if not db_path.expanduser().exists():
        return read_influence_metrics(None, task_ref=task_ref)
    with closing(connect_handoff_db(db_path, read_only=True)) as conn:
        conn.execute("BEGIN DEFERRED")
        return read_influence_metrics(conn, task_ref=task_ref)


def read_influence_metrics(conn: sqlite3.Connection | None, *, task_ref: str | None = None) -> dict[str, Any]:
    """Read influence metrics using the caller's snapshot."""
    metrics: dict[str, Any] = {
        "total_decisions": 0,
        "canon_cited_decisions": 0,
        "reversals_by_kind": {},
        "influenced_by_kind": {},
        "by_canon_rule": {},
    }
    if conn is None:
        return metrics
    columns = {row[1] for row in conn.execute("PRAGMA table_info(decisions)")}
    if not columns:
        return metrics
    citations_by_decision: defaultdict[int, set[str]] = defaultdict(set)
    reversed_by_rule: defaultdict[str, set[int]] = defaultdict(set)
    influenced: defaultdict[str, set[int]] = defaultdict(set)
    reversed_decisions: defaultdict[str, set[int]] = defaultdict(set)
    task_filter = "WHERE d.task_ref = ?" if task_ref is not None else ""
    args = (task_ref,) if task_ref is not None else ()
    use_cache = "canon_rules_cited_json" in columns and _citation_trigger_installed(conn)
    citations_sql = "canon_rules_cited_json" if use_cache else "NULL"
    rationale_sql = f"CASE WHEN {citations_sql} IS NULL THEN rationale END" if "rationale" in columns else "NULL"
    supersedes_sql = "supersedes_decision_id" if "supersedes_decision_id" in columns else "NULL"
    cause_sql = "reversal_cause" if "reversal_cause" in columns else "NULL"
    for decision_id, citations, rationale, supersedes, cause in conn.execute(
        f"""
        SELECT id, {citations_sql}, {rationale_sql}, {supersedes_sql}, {cause_sql}
        FROM decisions AS d {task_filter}
        """,
        args,
    ):
        metrics["total_decisions"] += 1
        rule_ids = json.loads(citations) if citations is not None else extract_canon_rule_ids(rationale or "")
        if rule_ids:
            citations_by_decision[decision_id].update(rule_ids)
        # Formal credit comes from the current decision, including legacy rows.
        rule = formal_canon_rule(decision_id, supersedes, cause)
        if rule is not None:
            citations_by_decision[decision_id].add(rule)
            influenced["canon"].add(decision_id)
            reversed_decisions["canon"].add(decision_id)
            reversed_by_rule[rule].add(decision_id)

    if conn.execute("PRAGMA table_info(decision_influences)").fetchone() is not None:
        influence_filter = "AND d.task_ref = ?" if task_ref is not None else ""
        for decision_id, kind, source, reversed_flag in conn.execute(
            f"""
            SELECT i.decision_id, i.influence_kind, i.source_ref, i.reversed
            FROM decision_influences AS i JOIN decisions AS d ON d.id = i.decision_id
            WHERE i.origin != 'formal_cause' {influence_filter}
            """,
            args,
        ):
            influenced[kind].add(decision_id)
            cites_rule = kind == "canon" and _is_canon_rule_id(source)
            if cites_rule:
                citations_by_decision[decision_id].add(source)
            if reversed_flag:
                reversed_decisions[kind].add(decision_id)
                if cites_rule:
                    reversed_by_rule[source].add(decision_id)

    cited_by_rule = Counter(rule for rule_ids in citations_by_decision.values() for rule in rule_ids)
    metrics["canon_cited_decisions"] = len(citations_by_decision)
    metrics["influenced_by_kind"] = {kind: len(ids) for kind, ids in sorted(influenced.items())}
    metrics["reversals_by_kind"] = {kind: len(ids) for kind, ids in sorted(reversed_decisions.items())}
    metrics["by_canon_rule"] = {
        rule: {"cited": cited_by_rule[rule], "reversals": len(reversed_by_rule[rule])}
        for rule in sorted(cited_by_rule.keys() | reversed_by_rule.keys())
    }
    return metrics
