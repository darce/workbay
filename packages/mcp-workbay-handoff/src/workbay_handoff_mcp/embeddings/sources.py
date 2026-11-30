"""Authoritative concept fields shared by SQLite triggers and embedding readers."""

from __future__ import annotations

import sqlite3
from collections.abc import Sequence

CONCEPT_BACKFILL_SOURCES = (
    ("decision.title", "decisions", "id", "decision"),
    ("decision.rationale", "decisions", "id", "rationale"),
    ("finding.description", "review_findings", "id", "description"),
    ("finding.fix", "review_findings", "id", "fix"),
    ("finding.resolution_notes", "review_findings", "id", "resolution_notes"),
    ("blocker.description", "blockers", "id", "description"),
    ("handoff_state.objective", "handoff_state", "task_ref", "objective"),
    ("handoff_state.focus", "handoff_state", "task_ref", "focus"),
    ("compaction.prose_residual", "session_compactions", "compaction_id", "prose_residual"),
)
CONCEPT_ENTITY_KINDS = tuple(kind for kind, _, _, _ in CONCEPT_BACKFILL_SOURCES)
CONCEPT_SOURCES = {kind: (table, key, column) for kind, table, key, column in CONCEPT_BACKFILL_SOURCES}

# A task snapshot retains the archived task state. Its exported child rows are
# historical copies; durable findings move to their own keyed archive table.
SOURCE_ARCHIVES = {"review_findings": ("review_findings_archive", "id"), "handoff_state": ("task_archives", "task_ref")}


def source_row_eligibility_sql(conn: sqlite3.Connection, table: str, *, alias: str | None = None) -> str:
    """Exclude reclaim-candidate decisions consistently from index and source reads."""
    if table != "decisions":
        return "1"
    from ..lanes_recording import is_reclaim_candidate_decision_id

    conn.create_function(
        "workbay_is_reclaim_candidate",
        1,
        lambda decision: is_reclaim_candidate_decision_id(str(decision)),
        deterministic=True,
    )
    column = f"{alias}.decision" if alias else "decision"
    return f"NOT workbay_is_reclaim_candidate({column})"


def source_key(key: str, entity_id: str) -> int | str | None:
    if key != "id":
        return entity_id
    try:
        number = int(entity_id)
    except ValueError:
        return None
    return number if str(number) == entity_id and -(1 << 63) <= number < (1 << 63) else None


def read_source_row(
    conn: sqlite3.Connection, table: str, key: str, bound: int | str, columns: Sequence[str]
) -> tuple[str, tuple[object, ...]] | None:
    """Resolve a logical source by primary key, preferring the live copy."""
    selected = ", ".join(columns)
    if table == "decisions":
        from ..lanes_recording import is_reclaim_candidate_decision_id

        row = conn.execute(f"SELECT task_ref, {selected}, decision FROM decisions WHERE id = ?", (bound,)).fetchone()
        if row is None or is_reclaim_candidate_decision_id(str(row[-1])):
            return None
        return str(row[0]), tuple(row[1:-1])
    row = conn.execute(f"SELECT task_ref, {selected} FROM {table} WHERE {key} = ?", (bound,)).fetchone()
    if row is None and table in SOURCE_ARCHIVES:
        archive, archive_key = SOURCE_ARCHIVES[table]
        if table == "handoff_state":
            selected = ", ".join(archive_text_sql("snapshot_json", column) for column in columns)
        try:
            row = conn.execute(
                f"SELECT task_ref, {selected} FROM {archive} WHERE {archive_key} = ?", (bound,)
            ).fetchone()
        except sqlite3.OperationalError as exc:
            if str(exc) != f"no such table: {archive}":
                raise
    return (str(row[0]), tuple(row[1:])) if row is not None else None


TAXONOMY_TOMBSTONE_ASSIGNMENTS = "raw_phrase = NULL, norm_phrase = 'redacted:' || obs_id, status = 'deleted'"


def retire_taxonomy_observations(
    conn: sqlite3.Connection, table: str, source_id: str, scope: str, *, current_revision: str | None = None
) -> int:
    return conn.execute(
        f"""UPDATE taxonomy_observations
           SET {TAXONOMY_TOMBSTONE_ASSIGNMENTS}
           WHERE source_table = ? AND source_id = ? AND scope = ? AND source_rev IS NOT ? AND status <> 'deleted'""",
        (table, source_id, scope, current_revision),
    ).rowcount


def archive_text_sql(snapshot: str, field: str) -> str:
    """Read text from an archive snapshot, allowing malformed legacy snapshots."""
    path = f"'$.active.{field}'"
    return (
        f"CASE WHEN json_valid({snapshot}) THEN "
        f"CASE WHEN json_type({snapshot}, {path}) = 'text' THEN json_extract({snapshot}, {path}) END END"
    )
