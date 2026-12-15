"""Terminal lane archival partition and active-set lane reads (Opt 1C).

The hot ``worktree_lanes`` table accumulates every lane ever opened; almost
all rows are settled terminal history (``merged`` / ``closed`` /
``closed_stale``). This module keeps that history queryable while letting hot
readers touch only the active set:

* ``archive_settled_terminal_lanes`` MOVEs settled terminal rows into the
  additive ``worktree_lanes_archive`` partition. Dry-run by default
  ([SECD-05]); ``apply=True`` copies (``INSERT OR IGNORE``) and deletes inside
  one ``BEGIN IMMEDIATE`` transaction, so a row is never in neither table and
  there is a single writer of the move ([DATA-14]: no dual write).
  Rows that anchor custody stay hot: reclaim-fenced rows, and rows a
  ``coordination_terminal:`` / ``native_execution_reserved:`` decision or a
  ``lane_validation_state`` row keys on (the ``coordination_observe_*``
  triggers join the hot row). The moved rows are also written to
  ``retained_registration_snapshots`` in the same transaction, so
  ``import_export.registration_history`` keeps resolving them, and no
  archived lane identity can be re-inserted or re-keyed hot (``shared_schema``
  triggers). Terminal lanes of a task still live in ``handoff_state`` stay
  hot too, and ``import_export._task_lanes`` reads the archive as well, so
  archival can never drop a lane from a reap hold ([SECD-05]).
* ``restore_archived_lanes`` is the rollback: dry-run by default, it moves
  archived rows back with their original ``id`` and columns, failing closed
  on any hot-row conflict.
* ``list_active_lanes_fast`` reads the active set through the
  ``idx_worktree_lanes_active_status`` partial index.
* ``query_lanes_for_branches`` resolves branches against the hot table and,
  by default, the archive partition, so archived history stays authoritative
  for callers such as the VM sandbox reaper's reverse join.

Kept separate from ``lanes_recording`` on purpose: that module's writers are
unchanged, and nothing here runs from bootstrap or connection prepare.
"""

from __future__ import annotations

import json
import os
import sqlite3
from collections.abc import Iterable, Mapping, Sequence
from contextlib import ExitStack, closing
from typing import Any

from . import lanes_custody
from .enums import TERMINAL_LANE_STATUSES
from .shared_schema import (
    WORKTREE_LANES_ARCHIVE_OWN_COLUMNS,
    WORKTREE_LANES_ARCHIVE_TABLE,
    WORKTREE_LANES_TERMINAL_STATUS_SQL,
    _migrate_add_worktree_lanes_active_set_and_archive,
    _retained_registration_store,
    _sqlite_write_target,
    connect_handoff_db,
)

DEFAULT_ARCHIVE_MIN_AGE_DAYS = 14
DEFAULT_ARCHIVE_BATCH_LIMIT = 500
DEFAULT_ARCHIVE_REASON = "settled_terminal_retention"
# Bound for one IN (...) list; far below SQLite's 32766 host-parameter cap.
_IN_CHUNK = 500

# The literal SQL list and the enum must never drift: a new terminal status
# missing here would leave its rows in the "active" partial index (safe but
# slow), while a live status listed here would be archived (unsafe). An
# explicit raise, not ``assert``, so the pin still holds under ``python -O``.
_TERMINAL_SQL_STATUSES = frozenset(
    part.strip().strip("'") for part in WORKTREE_LANES_TERMINAL_STATUS_SQL.strip("()").split(",")
)
if _TERMINAL_SQL_STATUSES != TERMINAL_LANE_STATUSES:
    raise RuntimeError(
        "WORKTREE_LANES_TERMINAL_STATUS_SQL drifted from TERMINAL_LANE_STATUSES: "
        f"{sorted(_TERMINAL_SQL_STATUSES)} != {sorted(TERMINAL_LANE_STATUSES)}"
    )

_ACTIVE_PREDICATE = f"status NOT IN {WORKTREE_LANES_TERMINAL_STATUS_SQL}"
_TERMINAL_PREDICATE = f"status IN {WORKTREE_LANES_TERMINAL_STATUS_SQL}"


def _column_names(conn: sqlite3.Connection, table: str) -> list[str]:
    return [str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")]


def archive_table_exists(conn: sqlite3.Connection) -> bool:
    """True when the ``worktree_lanes_archive`` partition exists on *conn*."""
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
        (WORKTREE_LANES_ARCHIVE_TABLE,),
    ).fetchone()
    return row is not None


def _normalize_branches(branches: Iterable[str] | str | None) -> frozenset[str]:
    if branches is None:
        return frozenset()
    if isinstance(branches, str):
        branches = (branches,)
    normalized: set[str] = set()
    for branch in branches:
        if not isinstance(branch, str):
            raise TypeError("branches must be strings")
        value = branch.strip()
        if value:
            normalized.add(value)
    return frozenset(normalized)


def _chunks(values: Sequence[Any], size: int = _IN_CHUNK) -> Iterable[Sequence[Any]]:
    for start in range(0, len(values), size):
        yield values[start : start + size]


def _row_dict(row: sqlite3.Row | Mapping[str, Any] | Sequence[Any], names: Sequence[str]) -> dict[str, Any]:
    if isinstance(row, sqlite3.Row):
        return {name: row[name] for name in row.keys()}
    if isinstance(row, Mapping):
        return dict(row)
    return dict(zip(names, row, strict=True))


def list_active_lanes_fast(
    conn: sqlite3.Connection,
    *,
    task_ref: str | None = None,
    columns: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    """Every non-terminal ``worktree_lanes`` row, read via the active partial index.

    The predicate is spelled with literals so SQLite can prove it implies the
    ``idx_worktree_lanes_active_status`` WHERE clause; bound parameters would
    defeat the partial index. The archive partition is terminal-only by CHECK,
    so it never contributes to the active set.
    """
    available = _column_names(conn, "worktree_lanes")
    if columns is None:
        selected = available
    else:
        unknown = [name for name in columns if name not in available]
        if unknown:
            raise ValueError(f"unknown worktree_lanes columns: {unknown}")
        selected = list(columns)
    sql = f"SELECT {', '.join(selected)} FROM worktree_lanes WHERE {_ACTIVE_PREDICATE}"
    params: tuple[Any, ...] = ()
    if task_ref is not None:
        sql += " AND task_ref = ?"
        params = (task_ref,)
    sql += " ORDER BY status, task_ref, updated_at DESC" if "updated_at" in available else ""
    return [_row_dict(row, selected) for row in conn.execute(sql, params)]


def query_lanes_for_branches(
    conn: sqlite3.Connection,
    branches: Iterable[str] | str,
    *,
    include_archive: bool = True,
) -> list[dict[str, Any]]:
    """Lane rows whose trimmed ``branch`` is in *branches*, hot first then archive.

    Each row carries ``lane_partition`` (``"hot"`` / ``"archive"``) and
    ``lane_row_id`` (the hot ``worktree_lanes.id``; for archived rows the
    preserved ``source_lane_row_id``). Archive lookups use the
    ``trim(branch)`` expression index. A missing archive table (an older or
    read-only database) degrades to hot-only rather than raising.
    """
    wanted = sorted(_normalize_branches(branches))
    if not wanted:
        return []
    hot_names = _column_names(conn, "worktree_lanes")
    rows: list[dict[str, Any]] = []
    for chunk in _chunks(wanted):
        marks = ",".join("?" for _ in chunk)
        for row in conn.execute(
            f"SELECT {', '.join(hot_names)} FROM worktree_lanes WHERE trim(branch) IN ({marks}) ORDER BY id",
            tuple(chunk),
        ):
            item = _row_dict(row, hot_names)
            item["lane_partition"] = "hot"
            item["lane_row_id"] = item.get("id")
            rows.append(item)
    if not include_archive or not archive_table_exists(conn):
        return rows
    archive_names = _column_names(conn, WORKTREE_LANES_ARCHIVE_TABLE)
    for chunk in _chunks(wanted):
        marks = ",".join("?" for _ in chunk)
        for row in conn.execute(
            f"SELECT {', '.join(archive_names)} FROM {WORKTREE_LANES_ARCHIVE_TABLE} "
            f"WHERE trim(branch) IN ({marks}) ORDER BY archive_id",
            tuple(chunk),
        ):
            item = _row_dict(row, archive_names)
            item["lane_partition"] = "archive"
            item["lane_row_id"] = item.get("source_lane_row_id")
            rows.append(item)
    return rows


def _validate_archive_args(
    *, min_age_days: Any, limit: Any, archive_reason: Any, excluded_branches: Any
) -> frozenset[str]:
    if not isinstance(min_age_days, int) or isinstance(min_age_days, bool) or min_age_days < 0:
        raise ValueError("min_age_days must be a non-negative integer")
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError("limit must be a positive integer")
    if not isinstance(archive_reason, str) or not archive_reason.strip():
        raise ValueError("archive_reason must be a non-empty string")
    return _normalize_branches(excluded_branches)


# ``str.strip()``'s ASCII whitespace, so SQL and Python agree on a branch name.
_TRIM_CHARS_SQL = "char(32, 9, 10, 11, 12, 13)"


def _table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1", (name,)).fetchone()
    return row is not None


def _custody_anchor_sql(conn: sqlite3.Connection) -> str:
    """SQL truth value: hot row *l* anchors trigger- or native-validated custody.

    ``coordination_observe_*`` triggers join the hot row on
    ``'coordination_terminal:' || l.id || ':' || l.identity_seq``; native
    launch reserves ``'native_execution_reserved:' || lane_id``; native
    validation keys ``lane_validation_state`` by ``lane_row_id``. Moving such a
    row would strip the anchor those guards read, so it stays hot. The
    coordination key is matched on its ``<id>:`` prefix, a superset that also
    holds a row whose ``identity_seq`` was NULL or later changed.
    """
    parts: list[str] = []
    if _table_exists(conn, "decisions"):
        parts.append(
            "EXISTS (SELECT 1 FROM decisions AS d WHERE d.task_ref = l.task_ref AND ("
            "d.decision GLOB ('coordination_terminal:' || l.id || ':*') "
            "OR d.decision = ('native_execution_reserved:' || l.lane_id)))"
        )
    if _table_exists(conn, "lane_validation_state"):
        parts.append("EXISTS (SELECT 1 FROM lane_validation_state AS v WHERE v.lane_row_id = l.id)")
    return "(" + " OR ".join(parts) + ")" if parts else "0"


#: ``handoff_state`` statuses that end a task; every other status is live.
_SETTLED_TASK_STATUSES_SQL = "('done', 'archived')"


def _live_task_sql(conn: sqlite3.Connection) -> str:
    """SQL truth value: hot row *l* belongs to a task still live in ``handoff_state``.

    A live task's reap / custody readers (``import_export._final_source_hold``
    and the locked ``_QualifiedRefIdentities`` fence) read its lane rows; a
    terminal lane of a live task stays hot so they keep direct visibility of
    it, and an unlanded ``closed`` / ``closed_stale`` lane keeps holding the
    task as ``landing_unproven`` ([SECD-05]). ``import_export._task_lanes``
    also reads the archive, so this is the first of two independent guards.
    """
    if not _table_exists(conn, "handoff_state"):
        return "0"
    return (
        "EXISTS (SELECT 1 FROM handoff_state AS h WHERE h.task_ref = l.task_ref "
        f"AND h.status NOT IN {_SETTLED_TASK_STATUSES_SQL})"
    )


def _archived_identity_sql(conn: sqlite3.Connection) -> str:
    """SQL truth value: *l*'s ``(task_ref, lane_id)`` already has an archive row.

    The archived-lane guard triggers refuse re-creating such a hot row, so
    one can only predate them (or a dropped trigger); archiving it would put
    two rows of one identity in the archive, which an exact restore refuses.
    It stays hot instead.
    """
    if not _table_exists(conn, WORKTREE_LANES_ARCHIVE_TABLE):
        return "0"
    return (
        f"EXISTS (SELECT 1 FROM {WORKTREE_LANES_ARCHIVE_TABLE} AS a "
        "WHERE a.task_ref = l.task_ref AND a.lane_id = l.lane_id)"
    )


#: Skip buckets in precedence order; each skipped row is counted once.
_SKIP_BUCKETS = ("excluded", "fenced", "live_task", "custody_anchored", "archived_identity")


def _select_settled_terminal(
    conn: sqlite3.Connection, *, min_age_days: int, excluded: frozenset[str], limit: int
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """Return ``(candidates, skipped)`` oldest first; every predicate runs in SQL.

    ``julianday`` parses both ``datetime('now')`` and ISO-8601 ``T``/``Z``
    stamps; an unparseable ``updated_at`` yields NULL and is never selected.
    A row under a reclaim fence would abort the DELETE (v42 guard), a lane
    of a live task feeds that task's reap hold (see ``_live_task_sql``), a
    custody-anchored row (see ``_custody_anchor_sql``) must keep its hot row,
    and an identity already archived must not be archived twice, so all are
    left hot and counted instead. *skipped* holds one count per
    ``_SKIP_BUCKETS`` name, each row counted once in that precedence. The
    exclusion set binds as one JSON array, so the statement never grows
    with it.
    """
    hot = set(_column_names(conn, "worktree_lanes"))
    predicates = {
        "excluded": f"trim(l.branch, {_TRIM_CHARS_SQL}) IN (SELECT value FROM json_each(:excluded))",
        "fenced": "l.reclaim_fence IS NOT NULL" if "reclaim_fence" in hot else "0",
        "live_task": _live_task_sql(conn),
        "custody_anchored": _custody_anchor_sql(conn),
        "archived_identity": _archived_identity_sql(conn),
    }
    base_sql = (
        f"FROM worktree_lanes AS l WHERE l.{_TERMINAL_PREDICATE} "
        "AND julianday(l.updated_at) <= julianday('now', :age)"
    )
    params: dict[str, Any] = {
        "age": f"-{min_age_days} days",
        "excluded": json.dumps(sorted(excluded)),
        "limit": limit,
    }
    keep_hot_sql = " ".join(f"AND NOT ({predicates[name]})" for name in _SKIP_BUCKETS)
    rows = conn.execute(
        f"SELECT l.id, l.task_ref, l.lane_id, l.branch, l.status, l.updated_at {base_sql} "
        f"{keep_hot_sql} ORDER BY l.updated_at, l.id LIMIT :limit",
        params,
    ).fetchall()
    candidates = [
        {
            "id": int(row["id"]),
            "task_ref": row["task_ref"],
            "lane_id": row["lane_id"],
            "branch": row["branch"],
            "status": row["status"],
            "updated_at": row["updated_at"],
        }
        for row in rows
    ]
    skipped = dict.fromkeys(_SKIP_BUCKETS, 0)
    case_sql = " ".join(f"WHEN {predicates[name]} THEN '{name}'" for name in _SKIP_BUCKETS)
    for bucket, count in conn.execute(
        f"SELECT CASE {case_sql} ELSE 'eligible' END AS bucket, COUNT(*) {base_sql} GROUP BY bucket",
        params,
    ):
        if bucket in skipped:
            skipped[bucket] = int(count)
    return candidates, skipped


def _hot_terminal_count(conn: sqlite3.Connection) -> int:
    return int(conn.execute(f"SELECT COUNT(*) FROM worktree_lanes WHERE {_TERMINAL_PREDICATE}").fetchone()[0])


def _retain_registrations(conn: sqlite3.Connection, ids: Sequence[int]) -> int:
    """Write the rows about to leave the hot table to ``retained_registration_snapshots``.

    Same store and shape as ``import_export._retain_registration_snapshot``
    (one ``{"worktree_lanes": [row, ...]}`` snapshot per ``task_ref``, the
    full hot row including ``id``), on the move's own transaction. Registration
    readers -- ``import_export.registration_history`` and its callers -- thus
    resolve an archived lane by its local row identity even on code that
    predates the archive partition (a rollback). Returns snapshots written.
    """
    names = _column_names(conn, "worktree_lanes")
    by_task: dict[str, list[dict[str, Any]]] = {}
    for chunk in _chunks(list(ids)):
        marks = ",".join("?" for _ in chunk)
        for row in conn.execute(
            f"SELECT {', '.join(names)} FROM worktree_lanes WHERE id IN ({marks}) AND {_TERMINAL_PREDICATE} "
            "ORDER BY id",
            tuple(chunk),
        ):
            item = _row_dict(row, names)
            by_task.setdefault(str(item["task_ref"]), []).append(item)
    if not by_task:
        return 0
    _retained_registration_store(conn, create=True)
    conn.executemany(
        "INSERT INTO retained_registration_snapshots(task_ref, snapshot_json) VALUES (?, ?)",
        [
            (task_ref, json.dumps({"worktree_lanes": rows}, sort_keys=True))
            for task_ref, rows in sorted(by_task.items())
        ],
    )
    return len(by_task)


def _move_to_archive(conn: sqlite3.Connection, ids: Sequence[int], archive_reason: str) -> tuple[int, int, int]:
    """Copy, retain, then delete *ids* on *conn*'s open write transaction.

    Returns ``(inserted, deleted, retained_snapshots)``. Only rows whose copy
    is confirmed in the archive -- same ``(source_lane_row_id, task_ref,
    lane_id)`` identity -- are deleted, so a refused or mismatched copy can
    never become a lost row, and the delete count must equal the
    confirmed-copy count or the move raises. Registration snapshots are
    written before any delete (``_retain_registrations``).
    """
    hot_columns = [name for name in _column_names(conn, "worktree_lanes") if name != "id"]
    archive_columns = set(_column_names(conn, WORKTREE_LANES_ARCHIVE_TABLE))
    missing = [name for name in hot_columns if name not in archive_columns]
    if missing:
        raise sqlite3.OperationalError(f"worktree_lanes_archive missing mirrored columns: {missing}")
    collisions = WORKTREE_LANES_ARCHIVE_OWN_COLUMNS.intersection(hot_columns)
    if collisions:
        raise sqlite3.OperationalError(f"worktree_lanes columns collide with archive columns: {sorted(collisions)}")
    column_sql = ", ".join(hot_columns)
    inserted = 0
    deleted = 0
    retained = _retain_registrations(conn, ids)
    for chunk in _chunks(list(ids)):
        marks = ",".join("?" for _ in chunk)
        cursor = conn.execute(
            f"INSERT OR IGNORE INTO {WORKTREE_LANES_ARCHIVE_TABLE} "
            f"(source_lane_row_id, archive_reason, {column_sql}) "
            f"SELECT id, ?, {column_sql} FROM worktree_lanes "
            f"WHERE id IN ({marks}) AND {_TERMINAL_PREDICATE} ORDER BY id",
            (archive_reason, *chunk),
        )
        inserted += max(cursor.rowcount, 0)
        confirmed_sql = (
            f"EXISTS (SELECT 1 FROM {WORKTREE_LANES_ARCHIVE_TABLE} AS a "
            "WHERE a.source_lane_row_id = worktree_lanes.id "
            "AND a.task_ref = worktree_lanes.task_ref AND a.lane_id = worktree_lanes.lane_id)"
        )
        confirmed = int(
            conn.execute(
                f"SELECT COUNT(*) FROM worktree_lanes WHERE id IN ({marks}) AND {_TERMINAL_PREDICATE} "
                f"AND {confirmed_sql}",
                tuple(chunk),
            ).fetchone()[0]
        )
        cursor = conn.execute(
            f"DELETE FROM worktree_lanes WHERE id IN ({marks}) AND {_TERMINAL_PREDICATE} AND {confirmed_sql}",
            tuple(chunk),
        )
        chunk_deleted = max(cursor.rowcount, 0)
        if chunk_deleted != confirmed:
            raise sqlite3.IntegrityError(
                f"lane archive move unreconciled: deleted {chunk_deleted} hot rows, {confirmed} confirmed copies"
            )
        deleted += chunk_deleted
    return inserted, deleted, retained


def _rollback_move(conn: sqlite3.Connection, *, savepoint: bool) -> None:
    """Undo a failed move without masking the exception that caused it.

    SQLite may already have rolled back the whole outer transaction (e.g.
    SQLITE_FULL / interrupt), in which case the savepoint no longer exists
    and ``ROLLBACK TO`` raises ``OperationalError``; that cleanup error is
    swallowed so the caller re-raises the original failure.
    """
    if savepoint:
        try:
            conn.execute("ROLLBACK TO SAVEPOINT worktree_lanes_archive_move")
            conn.execute("RELEASE SAVEPOINT worktree_lanes_archive_move")
        except sqlite3.OperationalError:
            pass
        return
    try:
        if conn.in_transaction:
            # Roll back even when the tracked connection's statement deadline has expired.
            sqlite3.Connection.execute(conn, "ROLLBACK")
    except sqlite3.OperationalError:
        pass


def _archive_on_connection(
    conn: sqlite3.Connection,
    *,
    apply: bool,
    min_age_days: int,
    limit: int,
    excluded: frozenset[str],
    archive_reason: str,
) -> dict[str, Any]:
    receipt: dict[str, Any] = {
        "ok": True,
        "applied": False,
        "dry_run": not apply,
        "min_age_days": min_age_days,
        "limit": limit,
        "archive_reason": archive_reason,
        "excluded_branches": sorted(excluded),
    }
    if not apply:
        candidates, skipped = _select_settled_terminal(
            conn, min_age_days=min_age_days, excluded=excluded, limit=limit
        )
        remaining = _hot_terminal_count(conn)
        receipt.update(
            candidates=len(candidates),
            candidate_rows=candidates,
            archived_count=0,
            inserted_count=0,
            retained_registration_snapshots=0,
            **{f"skipped_{name}": count for name, count in skipped.items()},
            remaining_hot_terminal=remaining,
            archive_present=archive_table_exists(conn),
        )
        return receipt

    # One write transaction owns select, copy and delete: a lane reopened
    # between a dry-run and this apply is re-read under the write lock.
    savepoint = conn.in_transaction
    if savepoint:
        conn.execute("SAVEPOINT worktree_lanes_archive_move")
    else:
        conn.execute("BEGIN IMMEDIATE")
    try:
        _migrate_add_worktree_lanes_active_set_and_archive(conn)
        candidates, skipped = _select_settled_terminal(
            conn, min_age_days=min_age_days, excluded=excluded, limit=limit
        )
        inserted, deleted, retained = _move_to_archive(conn, [row["id"] for row in candidates], archive_reason)
        if deleted != len(candidates):
            raise sqlite3.IntegrityError(
                f"lane archive move incomplete: {deleted} of {len(candidates)} candidate rows moved"
            )
        remaining = _hot_terminal_count(conn)
    except BaseException:
        _rollback_move(conn, savepoint=savepoint)
        raise
    if savepoint:
        conn.execute("RELEASE SAVEPOINT worktree_lanes_archive_move")
    else:
        conn.commit()
    receipt.update(
        applied=True,
        candidates=len(candidates),
        candidate_rows=candidates,
        archived_count=deleted,
        inserted_count=inserted,
        retained_registration_snapshots=retained,
        **{f"skipped_{name}": count for name, count in skipped.items()},
        remaining_hot_terminal=remaining,
        archive_present=True,
    )
    return receipt


def archive_settled_terminal_lanes(
    db_path_or_conn: sqlite3.Connection | str | os.PathLike[str],
    *,
    apply: bool = False,
    min_age_days: int = DEFAULT_ARCHIVE_MIN_AGE_DAYS,
    limit: int = DEFAULT_ARCHIVE_BATCH_LIMIT,
    excluded_branches: Iterable[str] = frozenset(),
    archive_reason: str = DEFAULT_ARCHIVE_REASON,
) -> dict[str, Any]:
    """Move settled terminal lanes into ``worktree_lanes_archive`` (dry-run by default).

    Selects only ``status IN ('closed', 'closed_stale', 'merged')`` rows whose
    ``updated_at`` is at least *min_age_days* old, whose trimmed branch is not
    in *excluded_branches*, that carry no reclaim fence, whose task is not
    live in ``handoff_state`` (any status but ``done``), that anchor no
    coordination / native-validation custody and whose ``(task_ref,
    lane_id)`` is not already archived; oldest first, at most *limit*.
    Active / non-terminal rows are never selected.

    Receipt keys: ``ok``, ``applied``, ``dry_run``, ``candidates`` (count),
    ``candidate_rows``, ``archived_count``, ``inserted_count``,
    ``retained_registration_snapshots``, ``skipped_excluded``,
    ``skipped_fenced``, ``skipped_live_task``, ``skipped_custody_anchored``,
    ``skipped_archived_identity``, ``remaining_hot_terminal``.
    Invalid arguments and SQLite failures return ``ok: False`` with an
    ``error`` and leave both tables unchanged.
    """
    try:
        excluded = _validate_archive_args(
            min_age_days=min_age_days,
            limit=limit,
            archive_reason=archive_reason,
            excluded_branches=excluded_branches,
        )
    except (TypeError, ValueError) as exc:
        return {"ok": False, "applied": False, "dry_run": not apply, "error": f"invalid_argument: {exc}"}
    reason = archive_reason.strip()
    owns_connection = not isinstance(db_path_or_conn, sqlite3.Connection)
    try:
        if owns_connection:
            # A dry-run opens read-only: it cannot write even by accident.
            conn = connect_handoff_db(db_path_or_conn, read_only=not apply)
        else:
            conn = db_path_or_conn
        saved_row_factory = conn.row_factory
        conn.row_factory = sqlite3.Row
        try:
            return _archive_on_connection(
                conn,
                apply=bool(apply),
                min_age_days=min_age_days,
                limit=limit,
                excluded=excluded,
                archive_reason=reason,
            )
        finally:
            conn.row_factory = saved_row_factory
            if owns_connection:
                conn.close()
    except (sqlite3.Error, ValueError) as exc:
        # ValueError: the retained-registration store refused (unknown or
        # unversioned schema); the move rolled back with nothing written.
        return {
            "ok": False,
            "applied": False,
            "dry_run": not apply,
            "error": f"{type(exc).__name__}: {exc}",
        }



# ---------------------------------------------------------------------------
# Restore (un-archive) -- the rollback path for the archival move [RLSE-08].
# ---------------------------------------------------------------------------

#: Columns the hot table's AFTER INSERT triggers rewrite from database-owned
#: counters; restore writes the archived values back in the same transaction.
_TRIGGER_STAMPED_COLUMNS = ("identity_seq", "cycle_epoch")


class _RestoreConflict(Exception):
    def __init__(self, conflicts: list[dict[str, Any]]):
        super().__init__("restore_conflict")
        self.conflicts = conflicts


def _validate_restore_args(*, task_ref: Any, lane_ids: Any, limit: Any) -> frozenset[str] | None:
    if task_ref is not None and (not isinstance(task_ref, str) or not task_ref.strip()):
        raise ValueError("task_ref must be a non-empty string")
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError("limit must be a positive integer")
    if lane_ids is None:
        return None
    if isinstance(lane_ids, str):
        lane_ids = (lane_ids,)
    normalized: set[str] = set()
    for lane_id in lane_ids:
        if not isinstance(lane_id, str) or not lane_id.strip():
            raise ValueError("lane_ids must be non-empty strings")
        normalized.add(lane_id.strip())
    if not normalized:
        raise ValueError("lane_ids must name at least one lane when given")
    return frozenset(normalized)


def _select_archived(
    conn: sqlite3.Connection, *, task_ref: str | None, lane_ids: frozenset[str] | None, limit: int
) -> list[dict[str, Any]]:
    names = _column_names(conn, WORKTREE_LANES_ARCHIVE_TABLE)
    clauses: list[str] = []
    params: dict[str, Any] = {"limit": limit}
    if task_ref is not None:
        clauses.append("task_ref = :task_ref")
        params["task_ref"] = task_ref.strip()
    if lane_ids is not None:
        clauses.append("lane_id IN (SELECT value FROM json_each(:lane_ids))")
        params["lane_ids"] = json.dumps(sorted(lane_ids))
    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    return [
        _row_dict(row, names)
        for row in conn.execute(
            f"SELECT {', '.join(names)} FROM {WORKTREE_LANES_ARCHIVE_TABLE}{where} ORDER BY archive_id LIMIT :limit",
            params,
        )
    ]


def _restore_conflicts(conn: sqlite3.Connection, rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Every reason an exact restore of *rows* could not land; empty means safe."""
    conflicts: list[dict[str, Any]] = []
    seen_ids: set[int] = set()
    seen_identity: set[tuple[str, str]] = set()
    for row in rows:
        summary = {
            "archive_id": row["archive_id"],
            "source_lane_row_id": row["source_lane_row_id"],
            "task_ref": row["task_ref"],
            "lane_id": row["lane_id"],
        }
        source_id = row["source_lane_row_id"]
        identity = (str(row["task_ref"]), str(row["lane_id"]))
        if type(source_id) is not int or source_id <= 0:
            conflicts.append({**summary, "reason": "source_lane_row_id_missing"})
            continue
        if source_id in seen_ids or identity in seen_identity:
            conflicts.append({**summary, "reason": "duplicate_identity_in_selection"})
            continue
        seen_ids.add(source_id)
        seen_identity.add(identity)
        hot = conn.execute(
            "SELECT id, task_ref, lane_id, status FROM worktree_lanes WHERE id = ? OR (task_ref = ? AND lane_id = ?)",
            (source_id, *identity),
        ).fetchall()
        for live in hot:
            reason = "hot_row_id_taken" if int(live["id"]) == source_id else "hot_lane_identity_taken"
            conflicts.append({**summary, "reason": reason, "hot_row_id": int(live["id"]), "hot_status": live["status"]})
    return conflicts


def _restore_rows(conn: sqlite3.Connection, rows: Sequence[Mapping[str, Any]]) -> int:
    """Move *rows* back into ``worktree_lanes`` on *conn*'s open write transaction.

    Deletes each archive row before re-inserting its hot row, so the
    archived-lane reinsert guard sees no archive copy for exactly this
    restore while every other writer stays refused. The hot ``id`` is the
    preserved ``source_lane_row_id``; trigger-stamped columns are written back
    and every column is re-read and compared, so a restore is exact or raises.
    """
    hot_columns = [name for name in _column_names(conn, "worktree_lanes") if name != "id"]
    archive_columns = set(_column_names(conn, WORKTREE_LANES_ARCHIVE_TABLE))
    missing = [name for name in hot_columns if name not in archive_columns]
    if missing:
        raise sqlite3.OperationalError(f"worktree_lanes_archive missing mirrored columns: {missing}")
    stamped = [name for name in _TRIGGER_STAMPED_COLUMNS if name in hot_columns]
    insert_sql = (
        f"INSERT INTO worktree_lanes (id, {', '.join(hot_columns)}) "
        f"VALUES (?, {', '.join('?' for _ in hot_columns)})"
    )
    restored = 0
    for row in rows:
        cursor = conn.execute(f"DELETE FROM {WORKTREE_LANES_ARCHIVE_TABLE} WHERE archive_id = ?", (row["archive_id"],))
        if cursor.rowcount != 1:
            raise sqlite3.IntegrityError(f"lane restore lost archive row {row['archive_id']}")
        source_id = int(row["source_lane_row_id"])
        conn.execute(insert_sql, (source_id, *(row[name] for name in hot_columns)))
        if stamped:
            conn.execute(
                f"UPDATE worktree_lanes SET {', '.join(f'{name} = ?' for name in stamped)} WHERE id = ?",
                (*(row[name] for name in stamped), source_id),
            )
        landed = conn.execute(
            f"SELECT {', '.join(hot_columns)} FROM worktree_lanes WHERE id = ?", (source_id,)
        ).fetchone()
        drift = [name for name in hot_columns if landed is None or landed[name] != row[name]]
        if drift:
            raise sqlite3.IntegrityError(f"lane restore of row {source_id} not exact: {drift}")
        restored += 1
    return restored


def _restore_summary(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "archive_id": row["archive_id"],
        "id": row["source_lane_row_id"],
        "task_ref": row["task_ref"],
        "lane_id": row["lane_id"],
        "branch": row["branch"],
        "status": row["status"],
        "archived_at": row["archived_at"],
    }


def _restore_on_connection(
    conn: sqlite3.Connection,
    *,
    apply: bool,
    task_ref: str | None,
    lane_ids: frozenset[str] | None,
    limit: int,
) -> dict[str, Any]:
    receipt: dict[str, Any] = {
        "ok": True,
        "applied": False,
        "dry_run": not apply,
        "task_ref": task_ref,
        "lane_ids": sorted(lane_ids) if lane_ids is not None else None,
        "limit": limit,
        "restored_count": 0,
        "conflicts": [],
    }
    if not apply:
        rows = (
            _select_archived(conn, task_ref=task_ref, lane_ids=lane_ids, limit=limit)
            if archive_table_exists(conn)
            else []
        )
        conflicts = _restore_conflicts(conn, rows)
        receipt.update(candidates=len(rows), candidate_rows=[_restore_summary(row) for row in rows])
        if conflicts:
            # The dry-run predicts the apply: a conflicted selection is refused.
            receipt.update(ok=False, conflicts=conflicts, error="restore_conflict")
        return receipt

    savepoint = conn.in_transaction
    if savepoint:
        conn.execute("SAVEPOINT worktree_lanes_archive_move")
    else:
        conn.execute("BEGIN IMMEDIATE")
    try:
        rows = (
            _select_archived(conn, task_ref=task_ref, lane_ids=lane_ids, limit=limit)
            if archive_table_exists(conn)
            else []
        )
        conflicts = _restore_conflicts(conn, rows)
        if conflicts:
            raise _RestoreConflict(conflicts)
        restored = _restore_rows(conn, rows)
        if savepoint:
            conn.execute("RELEASE SAVEPOINT worktree_lanes_archive_move")
        else:
            # Pair explicit BEGIN IMMEDIATE with SQL COMMIT in autocommit mode too.
            conn.execute("COMMIT")
    except _RestoreConflict as exc:
        _rollback_move(conn, savepoint=savepoint)
        receipt.update(
            ok=False,
            candidates=len(rows),
            candidate_rows=[_restore_summary(row) for row in rows],
            conflicts=exc.conflicts,
            error="restore_conflict",
        )
        return receipt
    except BaseException:
        _rollback_move(conn, savepoint=savepoint)
        raise
    receipt.update(
        applied=True,
        candidates=len(rows),
        candidate_rows=[_restore_summary(row) for row in rows],
        restored_count=restored,
    )
    return receipt


def restore_archived_lanes(
    db_path_or_conn: sqlite3.Connection | str | os.PathLike[str],
    *,
    task_ref: str | None = None,
    lane_ids: Iterable[str] | str | None = None,
    limit: int = DEFAULT_ARCHIVE_BATCH_LIMIT,
    apply: bool = False,
) -> dict[str, Any]:
    """Un-archive lanes back into ``worktree_lanes`` (dry-run by default) [RLSE-08].

    Selects archive rows by *task_ref* and/or *lane_ids* (all rows when both
    are None), oldest archive first, at most *limit*. ``apply=True`` restores
    them in one write transaction with their original ``id``
    (``source_lane_row_id``) and every original column. Fails closed -- ``ok:
    False``, ``error: "restore_conflict"``, nothing written -- when any
    selected row lacks a source id, repeats an identity in the selection, or
    collides with a hot row by ``id`` or ``(task_ref, lane_id)``. Re-running
    after a restore selects nothing, so the operation is idempotent. The
    ``retained_registration_snapshots`` written at archive time are
    append-only history and stay: they carry the same row identity.
    File-backed apply holds lane custody through commit and requires a
    connection outside a caller-managed transaction.

    Receipt keys: ``ok``, ``applied``, ``dry_run``, ``candidates``,
    ``candidate_rows``, ``restored_count``, ``conflicts`` (and ``error``).
    """
    try:
        lane_filter = _validate_restore_args(task_ref=task_ref, lane_ids=lane_ids, limit=limit)
    except (TypeError, ValueError) as exc:
        return {"ok": False, "applied": False, "dry_run": not apply, "error": f"invalid_argument: {exc}"}
    try:
        with ExitStack() as custody:
            conn = db_path_or_conn if isinstance(db_path_or_conn, sqlite3.Connection) else None
            if conn is not None:
                custody.callback(setattr, conn, "row_factory", conn.row_factory)
                conn.row_factory = sqlite3.Row
            if apply:
                if conn is not None:
                    database = next((row[2] for row in conn.execute("PRAGMA database_list") if row[1] == "main"), None)
                    if database and conn.in_transaction:
                        return {"ok": False, "applied": False, "dry_run": False, "error": "restore_transaction_active"}
                else:
                    database = _sqlite_write_target(db_path_or_conn)
                if database:
                    try:
                        custody.enter_context(lanes_custody._branch_open_lock(db_path=database))
                    except lanes_custody._LockBusy:
                        return {"ok": False, "applied": False, "dry_run": False, "error": lanes_custody.LOCK_BUSY_KIND}
                    except OSError:
                        return {
                            "ok": False,
                            "applied": False,
                            "dry_run": False,
                            "error": "lane_custody_lock_unavailable",
                        }
            if conn is None:
                conn = custody.enter_context(closing(connect_handoff_db(db_path_or_conn, read_only=not apply)))
            return _restore_on_connection(
                conn,
                apply=bool(apply),
                task_ref=task_ref.strip() if isinstance(task_ref, str) else None,
                lane_ids=lane_filter,
                limit=limit,
            )
    except sqlite3.Error as exc:
        return {
            "ok": False,
            "applied": False,
            "dry_run": not apply,
            "error": f"{type(exc).__name__}: {exc}",
        }
