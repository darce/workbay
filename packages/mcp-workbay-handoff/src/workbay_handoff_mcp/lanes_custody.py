"""Branch-lane custody: one current registration per branch (Issue #62 / Blocker #120).

``worktree_lanes`` is upserted on ``(task_ref, lane_id)``, so one task can hold
several rows that name the same branch under different lane ids. Each such row
made :func:`resolve_lane_by_branch` report ``ambiguous`` forever: nothing in the
registry could say which row is current, and the only correction
(``rebind_lane``) supersedes exactly one row of a *different* task.

This module closes that class of absorbing deadlock without editing
``lanes_recording`` (held for internal):

* :func:`open_lane` and :func:`update_lane` are the preventive guard. Every
  public mutation that registers, moves or reactivates a lane serializes on
  one bounded cross-process lock, resolves ``task_ref`` inside it and hands
  that exact resolved task to the producer, so the uniqueness check and the
  producer's write are one critical section: a same-task, different-lane row
  that is still live and names the same branch refuses the write. Terminal
  same-task rows are superseded by a consolidation record written inside one
  ``BEGIN IMMEDIATE`` transaction that re-reads every row. An explicit
  ``event_id`` replay is authenticated first and answered with the producer's
  immutable receipt, never re-checked against the present registry.
* :func:`consolidate_branch_lanes` is the audited repair for rows that already
  exist: N >= 1 terminal rows (same task, or another task that does not own the
  branch) are superseded by one canonical row, fenced on each row's immutable
  id and ``identity_seq`` plus the canonical task's ``revision``. An operator
  disposition additionally fences the canonical row identity and the complete
  observed current-row set, and commits its immutable receipt facts in the same
  transaction as the supersession.
* :func:`resolve_lane_by_branch` honours the existing single-row registry
  correction *and* the consolidation records. Both are re-validated on every
  read against exact row identity, so a stale (identity moved) record selects
  nothing. Validated acyclic chains (A -> B -> C) resolve to their last row;
  conflicts and cycles make the branch ``ambiguous`` (fail-closed, [SECD-05]).
  Each superseded entry is bound to the row's incarnation (``cycle_epoch``,
  which storage bumps on every status change, so on every reopen): reopening
  a superseded row retires every earlier edge out of it, so a later reverse
  edge can never close a cycle ([GRPH-02]).

Consolidation records live in the append-only ``lane_branch_consolidations``
table, never in lane ``notes``: every public notes writer (open, update, close)
can rewrite notes, so a notes-borne marker could be manufactured or erased by
an ordinary update ([SECD-03]). Only the fenced paths here insert records;
SQLite triggers refuse UPDATE and DELETE ([DATA-14], [CON-11]). Lane rows
themselves are never deleted or rewritten.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import math
import os
import sqlite3
import time
from collections.abc import Iterator, Mapping, Sequence
from contextvars import ContextVar
from pathlib import Path
from threading import get_ident
from typing import Any

from .lane_resource_producer import LaneResourceConflict, replay_receipt
from .lanes_recording import (
    _CORRECTION_IDENTITY_KEYS,
    _correction_identity,
    _get_lane_row,
    _lanes_naming_branch,
    _normalize_branch_lookup_name,
    _task_branch,
    _validated_correction,
)
from .lanes_recording import open_lane as _recording_open_lane
from .lanes_recording import update_lane as _recording_update_lane
from .runtime import RuntimeNotConfiguredError, get_runtime_config
from .shared_primitives import (
    TERMINAL_LANE_STATUSES,
    _envelope,
    _normalize_optional_text,
    _resolve_task_ref,
    _row_to_dict,
)
from .shared_schema import _get_db_connection

LANE_CONSOLIDATION_SCHEMA = "workbay/lane-consolidation@3"
# @2 records predate incarnation binding; they stay readable with their
# original identity-only validation. New records are always @3.
_LEGACY_CONSOLIDATION_SCHEMA = "workbay/lane-consolidation@2"
_INCARNATION_KEY = "cycle_epoch"
_ITEM_KEYS = {
    _LEGACY_CONSOLIDATION_SCHEMA: frozenset(_CORRECTION_IDENTITY_KEYS),
    LANE_CONSOLIDATION_SCHEMA: frozenset((*_CORRECTION_IDENTITY_KEYS, _INCARNATION_KEY)),
}
#: R2-07 / GRPH-02: an append-only retirement of the legacy @2 edges that
#: source from a lane, written inside the reopen of that lane. A @2 edge binds
#: identity only, so without it closing the reopened lane would revive the old
#: edge and close a cycle with the reopen's own supersession edge.
LANE_EDGE_RETIREMENT_SCHEMA = "workbay/lane-consolidation-retirement@1"
_RETIREMENT_ITEM_KEYS = frozenset({"record_seq", "row_id"})
_REOPEN_RETIRE_REASON = "reopen retired legacy @2 supersession edges sourcing from this lane"
PROVENANCE_CONSOLIDATION = "lane_consolidation"
LANE_CONSOLIDATION_TABLE = "lane_branch_consolidations"
SOURCE_OPEN = "open_lane"
SOURCE_CONSOLIDATE = "consolidate_branch_lanes"
_OPEN_SUPERSEDE_REASON = "open_lane superseded terminal same-task rows naming this branch"
_BRANCH_ERROR = "branch must be a valid branch name, refs/heads/<branch>, or refs/remotes/<remote>/<branch>."
_OPEN_LOCK_SUFFIX = ".lane-branch-open.lock"
#: Default bound on waiting for the custody lock ([RES-02]); callers may pass
#: ``lock_timeout_s``. A holder alive past the deadline yields a typed,
#: retryable ``lane_custody_lock_busy`` refusal before any mutation.
LANE_CUSTODY_LOCK_TIMEOUT_S = 10.0
_LOCK_POLL_S = 0.01
LOCK_BUSY_KIND = "lane_custody_lock_busy"
LOCK_UNAVAILABLE_KIND = "lane_custody_lock_unavailable"
_HELD_CUSTODY_DATABASES: ContextVar[frozenset[tuple[int, Path]]] = ContextVar(
    "held_lane_custody_databases", default=frozenset()
)
_STATUS_WRITE_CUSTODY_TASK: ContextVar[str | None] = ContextVar("status_write_custody_task", default=None)

_DDL = (
    f"""
    CREATE TABLE IF NOT EXISTS {LANE_CONSOLIDATION_TABLE} (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        schema TEXT NOT NULL,
        branch TEXT NOT NULL,
        task_ref TEXT NOT NULL,
        lane_id TEXT NOT NULL,
        canonical_row_id INTEGER NOT NULL,
        canonical_identity TEXT NOT NULL,
        supersedes TEXT NOT NULL,
        task_revision INTEGER,
        reason TEXT NOT NULL,
        actor TEXT,
        source TEXT NOT NULL CHECK (source IN ('{SOURCE_OPEN}', '{SOURCE_CONSOLIDATE}')),
        disposition_id TEXT UNIQUE,
        disposition_facts TEXT,
        created_at TEXT NOT NULL DEFAULT (datetime('now'))
    )
    """,
    f"CREATE INDEX IF NOT EXISTS idx_{LANE_CONSOLIDATION_TABLE}_branch ON {LANE_CONSOLIDATION_TABLE}(branch)",
    f"""
    CREATE TRIGGER IF NOT EXISTS {LANE_CONSOLIDATION_TABLE}_append_only_update
    BEFORE UPDATE ON {LANE_CONSOLIDATION_TABLE}
    BEGIN SELECT RAISE(ABORT, '{LANE_CONSOLIDATION_TABLE} is append-only'); END
    """,
    f"""
    CREATE TRIGGER IF NOT EXISTS {LANE_CONSOLIDATION_TABLE}_append_only_delete
    BEFORE DELETE ON {LANE_CONSOLIDATION_TABLE}
    BEGIN SELECT RAISE(ABORT, '{LANE_CONSOLIDATION_TABLE} is append-only'); END
    """,
)


class _MalformedRecord(ValueError):
    """A stored record that cannot be decoded: tamper, never ordinary staleness."""


class _LockBusy(RuntimeError):
    """The custody lock stayed held past the caller's deadline."""


def _handoff_write_lock_refusal(task_ref: str | None, exc: _LockBusy | OSError | RuntimeNotConfiguredError) -> dict:
    if isinstance(exc, _LockBusy):
        error = "Another lane custody writer holds the branch lock. Retry the handoff write."
        kind = LOCK_BUSY_KIND
    else:
        error = "Unable to acquire the lane custody lock."
        kind = LOCK_UNAVAILABLE_KIND
    return _envelope(ok=False, tool="set_handoff_state", task_ref=task_ref, data={"error": error, "error_kind": kind})


def _incarnation(row: dict[str, Any]) -> dict[str, Any]:
    """A superseded row's exact identity bound to its current incarnation."""
    return {**_correction_identity(row), _INCARNATION_KEY: row.get(_INCARNATION_KEY)}


def _ensure_table(conn: sqlite3.Connection) -> None:
    for statement in _DDL:
        conn.execute(statement)


def _table_exists(conn: sqlite3.Connection) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (LANE_CONSOLIDATION_TABLE,)
        ).fetchone()
        is not None
    )


def _decode(raw: object) -> object:
    if not isinstance(raw, str):
        raise _MalformedRecord("record field is not JSON text")
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise _MalformedRecord("record field is not JSON") from exc


def _records(conn: sqlite3.Connection, short_name: str) -> list[dict[str, Any]]:
    """Every consolidation record for ``short_name``; raises on a malformed one."""
    if not _table_exists(conn):
        return []
    records = []
    for row in conn.execute(
        f"SELECT * FROM {LANE_CONSOLIDATION_TABLE} WHERE branch = ? ORDER BY seq", (short_name,)
    ).fetchall():
        record = _row_to_dict(row)
        canonical = _decode(record["canonical_identity"])
        supersedes = _decode(record["supersedes"])
        item_keys = (
            _RETIREMENT_ITEM_KEYS if record["schema"] == LANE_EDGE_RETIREMENT_SCHEMA else _ITEM_KEYS.get(record["schema"])
        )
        if (
            item_keys is None
            or not isinstance(canonical, dict)
            or set(canonical) != set(_CORRECTION_IDENTITY_KEYS)
            or not isinstance(supersedes, list)
            or not supersedes
            or not all(isinstance(item, dict) and set(item) == item_keys for item in supersedes)
        ):
            raise _MalformedRecord(f"record {record['seq']} is malformed")
        records.append({**record, "canonical_identity": canonical, "supersedes": supersedes})
    return records


def _retired_edges(records: list[dict[str, Any]]) -> set[tuple[int, int]]:
    """``(record_seq, row_id)`` legacy edges retired by a later reopen.

    A retirement may only name an earlier @2 record item whose old row is the
    reopened row itself; anything else is malformed (whole branch ambiguous).
    Retiring only ever removes an edge, so it can add current rows (ambiguity)
    but never select a different one ([SECD-05]).
    """
    by_seq = {record["seq"]: record for record in records}
    retired: set[tuple[int, int]] = set()
    for record in records:
        if record["schema"] != LANE_EDGE_RETIREMENT_SCHEMA:
            continue
        for item in record["supersedes"]:
            seq, row_id = item["record_seq"], item["row_id"]
            target = by_seq.get(seq) if type(seq) is int else None
            if (
                target is None
                or seq >= record["seq"]
                or target["schema"] != _LEGACY_CONSOLIDATION_SCHEMA
                or row_id != record["canonical_row_id"]
                or not any(entry.get("row_id") == row_id for entry in target["supersedes"])
            ):
                raise _MalformedRecord(f"retirement {record['seq']} is malformed")
            retired.add((seq, row_id))
    return retired


def _record_pairs(
    conn: sqlite3.Connection,
    record: dict[str, Any],
    rows_by_id: dict[int, dict[str, Any]],
    short_name: str,
    retired: set[tuple[int, int]] | frozenset[tuple[int, int]] = frozenset(),
) -> list[tuple[int, int]]:
    """``(old, canonical)`` pairs a record still validly supersedes, else ``[]``.

    All-or-nothing: one entry that no longer names its row's exact identity
    (and, for @3 records, its incarnation), a live row, the canonical row
    itself or a duplicate, a foreign row whose task still targets the branch,
    or a canonical row whose identity moved invalidates the whole record (it
    then selects nothing).
    """
    canonical = rows_by_id.get(record["canonical_row_id"])
    if (
        canonical is None
        or _correction_identity(canonical) != record["canonical_identity"]
        or (canonical["task_ref"], canonical["lane_id"]) != (record["task_ref"], record["lane_id"])
    ):
        return []
    pairs: list[tuple[int, int]] = []
    seen: set[int] = set()
    for item in record["supersedes"]:
        row_id = item["row_id"]
        if (record["seq"], row_id) in retired:
            continue  # its lane reopened after this legacy edge was written
        old = rows_by_id.get(row_id) if type(row_id) is int else None
        expected = _incarnation(old) if old is not None and _INCARNATION_KEY in item else None
        if (
            old is None
            or old["id"] == canonical["id"]
            or old["id"] in seen
            or (expected if expected is not None else _correction_identity(old)) != item
            or old.get("status") not in TERMINAL_LANE_STATUSES
        ):
            return []
        if old["task_ref"] != canonical["task_ref"] and (
            _task_branch(conn, canonical["task_ref"])[1] != short_name
            or _task_branch(conn, old["task_ref"])[1] == short_name
        ):
            return []
        seen.add(old["id"])
        pairs.append((old["id"], canonical["id"]))
    return pairs


def _supersession_graph(
    conn: sqlite3.Connection, rows: list[dict[str, Any]], short_name: str
) -> tuple[dict[int, int], dict[int, int], frozenset[int]]:
    """``(direct supersessor, canonical endpoint, rebind-only edges)``; empty when unsafe.

    Registry corrections and consolidation records are folded into one graph.
    A row named by two different supersessors (conflict), a cycle, or a
    malformed record fails closed to an empty graph so the branch reads
    ``ambiguous``. Acyclic chains are kept: each link was validated on its own
    exact rows. Endpoints are memoized, so a valid chain of N rows resolves in
    O(N) ([PERF-05]). The third element names the old rows whose edge is
    proven *only* by an authenticated registry correction (``rebind_lane``).
    """
    rows_by_id = {row["id"]: row for row in rows}
    try:
        records = _records(conn, short_name)
        retired = _retired_edges(records)
    except _MalformedRecord:
        return {}, {}, frozenset()
    superseded: dict[int, int] = {}
    rebind: set[int] = set()
    consolidated: set[int] = set()
    for row in rows:
        old_id = _validated_correction(conn, row, rows_by_id, short_name)
        if old_id is not None:
            if superseded.setdefault(old_id, row["id"]) != row["id"]:
                return {}, {}, frozenset()
            rebind.add(old_id)
    for record in records:
        if record["schema"] == LANE_EDGE_RETIREMENT_SCHEMA:
            continue
        for old_id, new_id in _record_pairs(conn, record, rows_by_id, short_name, retired):
            if superseded.setdefault(old_id, new_id) != new_id:
                return {}, {}, frozenset()
            consolidated.add(old_id)
    endpoints = _chain_endpoints(superseded)
    if endpoints is None:
        return {}, {}, frozenset()
    return superseded, endpoints, frozenset(rebind - consolidated)


def _chain_endpoints(superseded: Mapping[int, int]) -> dict[int, int] | None:
    """Canonical endpoint of every superseded row, or ``None`` on any cycle.

    Each row is walked once: a resolved endpoint is memoized for every row on
    the walked path, so a valid chain of N rows costs O(N), not O(N^2).
    """
    endpoints: dict[int, int] = {}
    for start in superseded:
        path: list[int] = []
        on_path: set[int] = set()
        node = start
        while node in superseded and node not in endpoints:
            if node in on_path:
                return None
            on_path.add(node)
            path.append(node)
            node = superseded[node]
        end = endpoints.get(node, node)
        for visited in path:
            endpoints[visited] = end
    return endpoints


def _superseded_map(conn: sqlite3.Connection, rows: list[dict[str, Any]], short_name: str) -> dict[int, int]:
    """Direct supersessor of every validly superseded row; ``{}`` when unsafe."""
    return _supersession_graph(conn, rows, short_name)[0]


def _supersession_link(old: int, new: int, endpoints: dict[int, int], rebind_only: frozenset[int]) -> dict[str, Any]:
    """One resolver link.

    An edge proven only by an authenticated registry correction keeps the
    exact legacy ``{row_id, superseded_by}`` contract that original-source
    recovery checks. Consolidation edges carry their canonical endpoint and an
    explicit provenance, so they can never be mistaken for a rebind ([DATA-03]).
    """
    if old in rebind_only:
        return {"row_id": old, "superseded_by": new}
    return {
        "row_id": old,
        "superseded_by": new,
        "canonical_row_id": endpoints.get(old, new),
        "provenance": PROVENANCE_CONSOLIDATION,
    }


def resolve_lane_by_branch(branch: str) -> dict[str, Any]:
    """Return the one current registration of a branch.

    History stays complete (``list_lanes_by_branch`` still returns every row).
    A row is set aside only when a still-valid registry correction or lane
    consolidation record names its exact identity. Status, recency, notes and
    unproven records never select a row, so an unconsolidated collision stays
    ambiguous.
    """
    short_name = _normalize_branch_lookup_name(branch)
    if short_name is None:
        return _envelope(ok=False, tool="resolve_lane_by_branch", data={"error": _BRANCH_ERROR}, entity="lane")
    with _get_db_connection() as conn:
        rows = _lanes_naming_branch(conn, short_name)
        superseded, endpoints, rebind_only = _supersession_graph(conn, rows, short_name)
    current = [row for row in rows if row["id"] not in superseded]
    return _envelope(
        ok=True,
        tool="resolve_lane_by_branch",
        data={
            "branch": short_name,
            "lane": current[0] if len(current) == 1 else None,
            "ambiguous": len(current) > 1,
            "current": current,
            "superseded": [
                _supersession_link(old, new, endpoints, rebind_only) for old, new in sorted(superseded.items())
            ],
        },
        entity="lane",
    )


def _refuse(tool: str, kind: str, error: str, **extra: object) -> dict[str, Any]:
    return _envelope(ok=False, tool=tool, entity="lane", data={"error": error, "error_kind": kind, **extra})


def _insert_record(
    conn: sqlite3.Connection,
    *,
    short_name: str,
    canonical: dict[str, Any],
    identities: list[dict[str, Any]],
    task_revision: int | None,
    reason: str,
    actor: str | None,
    source: str,
    disposition_id: str | None = None,
    disposition_facts: dict[str, Any] | None = None,
    schema: str = LANE_CONSOLIDATION_SCHEMA,
) -> int:
    cursor = conn.execute(
        f"""INSERT INTO {LANE_CONSOLIDATION_TABLE}
            (schema, branch, task_ref, lane_id, canonical_row_id, canonical_identity, supersedes,
             task_revision, reason, actor, source, disposition_id, disposition_facts)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            schema,
            short_name,
            canonical["task_ref"],
            canonical["lane_id"],
            canonical["id"],
            json.dumps(_correction_identity(canonical), sort_keys=True),
            json.dumps(sorted(identities, key=lambda item: (item["row_id"], item.get("record_seq", 0))), sort_keys=True),
            task_revision,
            reason,
            actor,
            source,
            disposition_id,
            None if disposition_facts is None else json.dumps(disposition_facts, sort_keys=True),
        ),
    )
    return int(cursor.lastrowid)


def _consolidation_view(
    canonical: dict[str, Any], superseded: dict[int, int], rows_by_id: dict[int, dict[str, Any]]
) -> dict[str, Any] | None:
    """The validated rows ``canonical`` directly supersedes, as one marker view."""
    direct = sorted(old for old, new in superseded.items() if new == canonical["id"])
    if not direct:
        return None
    return {
        "schema": LANE_CONSOLIDATION_SCHEMA,
        "task_ref": canonical["task_ref"],
        "lane_id": canonical["lane_id"],
        "canonical": _correction_identity(canonical),
        "supersedes": [_correction_identity(rows_by_id[old]) for old in direct],
    }


def _normalize_expected_seqs(
    superseded_row_ids: Sequence[int], expected_identity_seqs: Sequence[int | None] | Mapping[int, int | None]
) -> dict[int, int | None] | None:
    if isinstance(expected_identity_seqs, Mapping):
        seqs = dict(expected_identity_seqs)
    elif isinstance(expected_identity_seqs, Sequence) and not isinstance(expected_identity_seqs, (str, bytes)):
        if len(expected_identity_seqs) != len(superseded_row_ids):
            return None
        seqs = dict(zip(superseded_row_ids, expected_identity_seqs, strict=True))
    else:
        return None
    if set(seqs) != set(superseded_row_ids):
        return None
    if not all(value is None or type(value) is int for value in seqs.values()):
        return None
    return seqs


def _int_list(value: object) -> list[int] | None:
    if (
        isinstance(value, (str, bytes))
        or not isinstance(value, Sequence)
        or not all(type(item) is int for item in value)
        or len(set(value)) != len(value)
    ):
        return None
    return list(value)


def _active_db_path() -> Path:
    return Path(os.path.realpath(get_runtime_config().db_path))


def handoff_authority() -> str:
    """The resolved handoff DB the active runtime reads and writes."""
    return str(_active_db_path())


def _authority_refusal(tool: str, expected_db_path: str | os.PathLike[str] | None) -> dict[str, Any] | None:
    """Refuse before any registry access when the runtime is not the attested DB."""
    if expected_db_path is None:
        return None
    try:
        active = _active_db_path()
    except RuntimeNotConfiguredError:
        return _refuse(tool, "lane_consolidation_authority_mismatch", "Handoff runtime is not configured.")
    if active != Path(os.path.realpath(expected_db_path)):
        return _refuse(
            tool,
            "lane_consolidation_authority_mismatch",
            "The active handoff runtime is not the attested registry.",
            active_db_path=str(active),
        )
    return None


def _replayed_disposition(
    conn: sqlite3.Connection, disposition_id: str, *, task: str, lane: str, requested_ids: list[int]
) -> dict[str, Any] | None:
    """The committed facts of an earlier identical disposition, else ``None``.

    Raises ``LookupError`` when the id was committed for a different request.
    """
    if not _table_exists(conn):
        return None
    row = conn.execute(
        f"SELECT * FROM {LANE_CONSOLIDATION_TABLE} WHERE disposition_id = ?", (disposition_id,)
    ).fetchone()
    if row is None:
        return None
    record = _row_to_dict(row)
    try:
        facts = _decode(record["disposition_facts"])
        supersedes = _decode(record["supersedes"])
    except _MalformedRecord as exc:
        raise LookupError("disposition record is malformed") from exc
    if (
        not isinstance(facts, dict)
        or facts.get("disposition_id") != disposition_id
        or (record["task_ref"], record["lane_id"]) != (task, lane)
        or not isinstance(supersedes, list)
        or sorted(item.get("row_id") for item in supersedes if isinstance(item, dict)) != sorted(requested_ids)
    ):
        raise LookupError("disposition id was committed for a different request")
    return facts


def consolidate_branch_lanes(
    *,
    task_ref: str,
    canonical_lane_id: str,
    superseded_row_ids: Sequence[int],
    expected_identity_seqs: Sequence[int | None] | Mapping[int, int | None],
    expected_task_revision: int,
    reason: str,
    actor: str | None = None,
    expected_cycle_epochs: Sequence[int | None] | Mapping[int, int | None] | None = None,
    expected_branch: str | None = None,
    expected_canonical_row_id: int | None = None,
    expected_canonical_identity_seq: int | None = None,
    expected_current_row_ids: Sequence[int] | None = None,
    expected_db_path: str | os.PathLike[str] | None = None,
    disposition_id: str | None = None,
) -> dict[str, Any]:
    """Supersede N >= 1 terminal rows naming the canonical row's branch.

    One ``BEGIN IMMEDIATE`` transaction fences every superseded row's immutable
    id and ``identity_seq`` and the canonical task's ``revision``, then appends
    one consolidation record. Same-task rows need only be terminal; a
    foreign-task row additionally requires the canonical task to target the
    branch and its own task not to. Replaying a covered request is a no-op.

    An operator disposition (``disposition_id``) must also supply the exact
    branch, canonical row id and ``identity_seq`` and the complete observed
    current-row set; the write happens only when exactly the canonical row
    remains current afterwards. Its immutable receipt facts are committed with
    the record, and a replay of the same id answers from those facts even after
    unrelated task or lane changes.
    """
    tool = "consolidate_branch_lanes"
    refused = _authority_refusal(tool, expected_db_path)
    if refused is not None:
        return refused
    names = {
        "task_ref": _normalize_optional_text(task_ref),
        "canonical_lane_id": _normalize_optional_text(canonical_lane_id),
        "reason": _normalize_optional_text(reason),
    }
    missing = sorted(key for key, value in names.items() if value is None)
    if missing:
        return _refuse(tool, "lane_consolidation_invalid", f"{', '.join(missing)} required.")
    requested_ids = _int_list(superseded_row_ids)
    if not requested_ids:
        return _refuse(tool, "lane_consolidation_invalid", "superseded_row_ids must be N >= 1 distinct ints.")
    seqs = _normalize_expected_seqs(requested_ids, expected_identity_seqs)
    if seqs is None:
        return _refuse(
            tool, "lane_consolidation_invalid", "expected_identity_seqs must give one int|null per superseded row."
        )
    if type(expected_task_revision) is not int:
        return _refuse(tool, "lane_consolidation_invalid", "expected_task_revision must be an int.")
    # R2-08 (API-04): a reopen moves cycle_epoch while identity_seq stays put.
    epochs = None if expected_cycle_epochs is None else _normalize_expected_seqs(requested_ids, expected_cycle_epochs)
    if expected_cycle_epochs is not None and epochs is None:
        return _refuse(
            tool, "lane_consolidation_invalid", "expected_cycle_epochs must give one int|null per superseded row."
        )
    if disposition_id is not None and epochs is None:
        return _refuse(
            tool, "lane_consolidation_invalid", "A disposition must fence every superseded row's cycle_epoch."
        )
    expected_current = None if expected_current_row_ids is None else _int_list(expected_current_row_ids)
    if disposition_id is not None and (
        not isinstance(disposition_id, str)
        or not disposition_id
        or expected_branch is None
        or type(expected_canonical_row_id) is not int
        or not (expected_canonical_identity_seq is None or type(expected_canonical_identity_seq) is int)
        or not expected_current
    ):
        return _refuse(
            tool,
            "lane_consolidation_invalid",
            "A disposition must fence branch, canonical row identity and the observed current rows.",
        )
    if expected_current_row_ids is not None and not expected_current:
        return _refuse(tool, "lane_consolidation_invalid", "expected_current_row_ids must be N >= 1 distinct ints.")
    task, lane = names["task_ref"], names["canonical_lane_id"]
    actor_name = _normalize_optional_text(actor)
    with _get_db_connection(begin_immediate=True) as conn:
        _ensure_table(conn)
        if disposition_id is not None:
            try:
                facts = _replayed_disposition(conn, disposition_id, task=task, lane=lane, requested_ids=requested_ids)
            except LookupError as exc:
                return _refuse(tool, "lane_consolidation_conflict", str(exc))
            if facts is not None:
                return _envelope(
                    ok=True,
                    tool=tool,
                    entity="lane",
                    task_ref=task,
                    data={
                        "replayed": True,
                        "disposition": facts,
                        "current_row_ids": facts.get("current_row_ids"),
                    },
                )
        canonical_row = _get_lane_row(conn, task, lane)
        if canonical_row is None:
            return _refuse(tool, "lane_consolidation_canonical_missing", f"Lane '{lane}' not found for task '{task}'.")
        canonical = _row_to_dict(canonical_row)
        short_name = _normalize_branch_lookup_name(canonical["branch"])
        if short_name is None:
            return _refuse(tool, "lane_consolidation_invalid", "Canonical row names no valid branch.")
        if expected_branch is not None and _normalize_branch_lookup_name(expected_branch) != short_name:
            return _refuse(tool, "lane_consolidation_stale", "Canonical row no longer names the attested branch.")
        if expected_canonical_row_id is not None and (
            canonical["id"] != expected_canonical_row_id
            or canonical.get("identity_seq") != expected_canonical_identity_seq
        ):
            return _refuse(
                tool,
                "lane_consolidation_stale",
                "Canonical row identity changed.",
                observed=_correction_identity(canonical),
            )
        task_row, task_branch = _task_branch(conn, task)
        if task_row is None:
            return _refuse(tool, "lane_consolidation_task_missing", f"Task '{task}' has no canonical task record.")
        if task_row["revision"] != expected_task_revision:
            return _refuse(
                tool, "lane_consolidation_stale", "Canonical task revision changed.", observed_revision=task_row["revision"]
            )
        if task_row["status"] == "done":
            return _refuse(tool, "lane_consolidation_task_done", f"Task '{task}' is done.")
        rows = _lanes_naming_branch(conn, short_name)
        rows_by_id = {row["id"]: row for row in rows}
        try:
            _records(conn, short_name)
        except _MalformedRecord as exc:
            return _refuse(tool, "lane_consolidation_conflict", f"Branch carries a malformed record: {exc}.")
        superseded = _superseded_map(conn, rows, short_name)
        if canonical["id"] in superseded:
            return _refuse(tool, "lane_consolidation_canonical_superseded", "Canonical row is itself superseded.")
        current_before = {row["id"] for row in rows if row["id"] not in superseded}
        if expected_current is not None and current_before != set(expected_current):
            return _refuse(
                tool,
                "lane_consolidation_stale",
                "The branch's current rows changed since the preview.",
                observed_current_row_ids=sorted(current_before),
            )
        requested: list[dict[str, Any]] = []
        for row_id in requested_ids:
            old = rows_by_id.get(row_id)
            if old is None:
                return _refuse(
                    tool, "lane_consolidation_row_not_on_branch", f"Row {row_id} does not name '{short_name}'."
                )
            if old["id"] == canonical["id"]:
                return _refuse(tool, "lane_consolidation_invalid", "The canonical row cannot supersede itself.")
            if old.get("identity_seq") != seqs[row_id]:
                return _refuse(
                    tool, "lane_consolidation_stale", f"Row {row_id} identity changed.", observed=_correction_identity(old)
                )
            if epochs is not None and old.get(_INCARNATION_KEY) != epochs[row_id]:
                return _refuse(
                    tool,
                    "lane_consolidation_stale",
                    f"Row {row_id} was reopened (cycle_epoch changed); preview and attest again.",
                    observed=_incarnation(old),
                )
            if old.get("status") not in TERMINAL_LANE_STATUSES:
                return _refuse(
                    tool, "lane_consolidation_row_live", f"Row {row_id} is '{old.get('status')}', not terminal."
                )
            if old["task_ref"] != task and (
                task_branch != short_name or _task_branch(conn, old["task_ref"])[1] == short_name
            ):
                return _refuse(
                    tool,
                    "lane_consolidation_cross_task_ownership",
                    f"Task '{task}' must target '{short_name}' and task '{old['task_ref']}' must not.",
                )
            holder = superseded.get(old["id"])
            if holder is not None and holder != canonical["id"]:
                return _refuse(
                    tool, "lane_consolidation_conflict", f"Row {row_id} is already superseded by row {holder}."
                )
            requested.append(_incarnation(old))
        if disposition_id is not None and current_before - set(requested_ids) != {canonical["id"]}:
            return _refuse(
                tool,
                "lane_consolidation_not_exclusive",
                "The disposition must leave exactly the canonical row current.",
                observed_current_row_ids=sorted(current_before),
            )
        uncovered = [item for item in requested if superseded.get(item["row_id"]) != canonical["id"]]
        if not uncovered and disposition_id is None:
            return _envelope(
                ok=True,
                tool=tool,
                entity="lane",
                task_ref=task,
                data={
                    "lane": canonical,
                    "consolidation": _consolidation_view(canonical, superseded, rows_by_id),
                    "replayed": True,
                    "current_row_ids": sorted(current_before),
                },
            )
        disposition = None
        if disposition_id is not None:
            # Immutable receipt facts commit with the record ([DATA-14]); the
            # exclusive post-state was established above and is re-checked
            # after the insert before the transaction may commit.
            disposition = {
                "disposition_id": disposition_id,
                "branch": short_name,
                "task_ref": task,
                "canonical": _correction_identity(canonical),
                "superseded": sorted(requested, key=lambda item: item["row_id"]),
                "task_revision": expected_task_revision,
                "current_row_ids": [canonical["id"]],
                "reason": names["reason"],
                "actor": actor_name,
                "committed_at": conn.execute("SELECT datetime('now')").fetchone()[0],
            }
        _insert_record(
            conn,
            short_name=short_name,
            canonical=canonical,
            identities=requested if disposition_id is not None else uncovered,
            task_revision=expected_task_revision,
            reason=names["reason"],
            actor=actor_name,
            source=SOURCE_CONSOLIDATE,
            disposition_id=disposition_id,
            disposition_facts=disposition,
        )
        rows = _lanes_naming_branch(conn, short_name)
        rows_by_id = {row["id"]: row for row in rows}
        superseded = _superseded_map(conn, rows, short_name)
        current = sorted(row["id"] for row in rows if row["id"] not in superseded)
        if disposition is not None and current != disposition["current_row_ids"]:
            conn.rollback()
            return _refuse(
                tool,
                "lane_consolidation_not_exclusive",
                "The disposition must leave exactly the canonical row current.",
                observed_current_row_ids=current,
            )
        lane_row = _row_to_dict(_get_lane_row(conn, task, lane))
        view = _consolidation_view(lane_row, superseded, rows_by_id)
    return _envelope(
        ok=True,
        tool=tool,
        entity="lane",
        task_ref=task,
        data={
            "lane": lane_row,
            "consolidation": view,
            "replayed": False,
            "current_row_ids": current,
            **({"disposition": disposition} if disposition is not None else {}),
        },
    )


def branch_lane_consolidation_preview(
    *,
    branch: str,
    task_ref: str,
    canonical_lane_id: str,
    expected_db_path: str | os.PathLike[str] | None = None,
) -> dict[str, Any]:
    """Read-only fence for :func:`consolidate_branch_lanes` (CustodyDisposition (a)).

    Returns the canonical row identity, the complete current-row set and every
    *current* row naming the branch other than the canonical row, with the
    exact ``identity_seq`` and task ``revision`` an apply must CAS on. Writes
    nothing; eligibility (terminal status, cross-task ownership) is still
    decided by the fenced apply.
    """
    tool = "branch_lane_consolidation_preview"
    refused = _authority_refusal(tool, expected_db_path)
    if refused is not None:
        return refused
    short_name = _normalize_branch_lookup_name(branch)
    task, lane = _normalize_optional_text(task_ref), _normalize_optional_text(canonical_lane_id)
    if short_name is None or task is None or lane is None:
        return _refuse(tool, "lane_consolidation_invalid", "branch, task_ref and canonical_lane_id required.")
    with _get_db_connection() as conn:
        canonical_row = _get_lane_row(conn, task, lane)
        if canonical_row is None:
            return _refuse(tool, "lane_consolidation_canonical_missing", f"Lane '{lane}' not found for task '{task}'.")
        canonical = _row_to_dict(canonical_row)
        if _normalize_branch_lookup_name(canonical["branch"]) != short_name:
            return _refuse(tool, "lane_consolidation_row_not_on_branch", f"Lane '{lane}' does not name '{short_name}'.")
        task_row, _ = _task_branch(conn, task)
        if task_row is None:
            return _refuse(tool, "lane_consolidation_task_missing", f"Task '{task}' has no canonical task record.")
        rows = _lanes_naming_branch(conn, short_name)
        superseded = _superseded_map(conn, rows, short_name)
    if canonical["id"] in superseded:
        return _refuse(tool, "lane_consolidation_canonical_superseded", "Canonical row is itself superseded.")
    current = sorted(row["id"] for row in rows if row["id"] not in superseded)
    others = [row for row in rows if row["id"] not in superseded and row["id"] != canonical["id"]]
    return _envelope(
        ok=True,
        tool=tool,
        entity="lane",
        task_ref=task,
        data={
            "branch": short_name,
            "canonical": _correction_identity(canonical),
            "current_row_ids": current,
            "task_revision": task_row["revision"],
            "superseded": [
                {
                    "row_id": row["id"],
                    "identity_seq": row.get("identity_seq"),
                    _INCARNATION_KEY: row.get(_INCARNATION_KEY),
                    "status": row.get("status"),
                    "task_ref": row["task_ref"],
                    "lane_id": row["lane_id"],
                }
                for row in sorted(others, key=lambda item: item["id"])
            ],
        },
    )


@contextlib.contextmanager
def _branch_open_lock(
    timeout_s: float | None = None, *, db_path: str | os.PathLike[str] | None = None
) -> Iterator[None]:
    """Serialize participating lane writers across threads and processes.

    ``lanes_recording`` commits its own transaction, so the uniqueness check
    and that write cannot share one SQLite transaction without editing the
    held producer. One ``flock`` beside the handoff DB makes check-then-write a
    single critical section for every writer that goes through this port
    ([CON-05]). Acquisition is bounded by a monotonic deadline ([RES-02]):
    ``LOCK_NB`` is retried with a short sleep and :class:`_LockBusy` is raised
    before any mutation if the holder outlives the deadline.
    """
    if not _valid_lock_timeout(timeout_s):
        raise ValueError("lock_timeout_s must be finite and > 0")
    budget = LANE_CUSTODY_LOCK_TIMEOUT_S if timeout_s is None else float(timeout_s)
    deadline = time.monotonic() + budget
    database = _active_db_path() if db_path is None else Path(os.path.realpath(db_path))
    database.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(database.parent / f".{database.name}{_OPEN_LOCK_SUFFIX}", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise _LockBusy from None
                time.sleep(min(_LOCK_POLL_S, remaining))
        token = _HELD_CUSTODY_DATABASES.set(_HELD_CUSTODY_DATABASES.get() | {(get_ident(), database)})
        try:
            yield
        finally:
            _HELD_CUSTODY_DATABASES.reset(token)
    finally:
        os.close(fd)


def is_custody_lock_held() -> bool:
    """Whether this context holds the custody lock for the active handoff DB."""
    held = _HELD_CUSTODY_DATABASES.get()
    return bool(held) and (get_ident(), _active_db_path()) in held


def _status_write_holds_custody(task_ref: str | None) -> bool:
    """Reuse custody only within the status writer's own task scope."""
    return task_ref is not None and _STATUS_WRITE_CUSTODY_TASK.get() == task_ref and is_custody_lock_held()


LOCK_TIMEOUT_INVALID_KIND = "lane_custody_lock_timeout_invalid"


def _valid_lock_timeout(timeout_s: object) -> bool:
    """``None`` (the default) or a finite real number of seconds > 0 ([RES-02])."""
    if timeout_s is None:
        return True
    if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)):
        return False
    return math.isfinite(timeout_s) and timeout_s > 0


def _invalid_timeout(tool: str, timeout_s: object) -> dict[str, Any]:
    return _refuse(
        tool,
        LOCK_TIMEOUT_INVALID_KIND,
        "lock_timeout_s must be a finite number of seconds greater than 0; nothing was written.",
        lock_timeout_s=repr(timeout_s),
    )


def _lock_busy(tool: str, timeout_s: float | None) -> dict[str, Any]:
    return _refuse(
        tool,
        LOCK_BUSY_KIND,
        "Another lane custody writer holds the branch lock; nothing was written. Retry.",
        retryable=True,
        lock_timeout_s=LANE_CUSTODY_LOCK_TIMEOUT_S if timeout_s is None else timeout_s,
    )


def _live_duplicates(rows: list[dict[str, Any]], lane_id: str) -> list[dict[str, Any]]:
    return [row for row in rows if row["lane_id"] != lane_id and row.get("status") not in TERMINAL_LANE_STATUSES]


def _duplicate_refusal(tool: str, task: str, short_name: str, duplicates: list[dict[str, Any]]) -> dict[str, Any]:
    return _refuse(
        tool,
        "lane_branch_duplicate_live",
        f"Task '{task}' already holds branch '{short_name}' in live lane(s) "
        f"{', '.join(sorted(row['lane_id'] for row in duplicates))}; close or consolidate them first.",
        duplicate_row_ids=sorted(row["id"] for row in duplicates),
    )


TASK_UNRESOLVED_KIND = "lane_custody_task_unresolved"


class _TaskUnresolved(LookupError):
    """``task_ref`` could not be resolved; the guard refuses before any writer."""


def _resolve_task(task_ref: object) -> str:
    """The exact task the guard checks and the producer writes, or :class:`_TaskUnresolved`.

    R2-06 (CON-11): a lookup or SQLite error never falls through to an
    unguarded producer that would re-resolve the task and write without the
    uniqueness check; it is a typed refusal before any write.
    """
    try:
        with _get_db_connection() as conn:
            task = _resolve_task_ref(conn, task_ref)
    except (ValueError, LookupError, sqlite3.Error) as exc:
        raise _TaskUnresolved(str(exc) or type(exc).__name__) from exc
    if not isinstance(task, str) or not task:
        raise _TaskUnresolved("task_ref resolved to no task")
    return task


def _task_unresolved(tool: str, exc: _TaskUnresolved) -> dict[str, Any]:
    return _refuse(
        tool,
        TASK_UNRESOLVED_KIND,
        f"task_ref could not be resolved ({exc}); nothing was written.",
    )


def _is_replay(tool: str, *, task: str, lane_id: str | None, event_id: object) -> bool:
    """True when ``event_id`` already names a producer receipt (or a conflicting one).

    The producer answers such a request from its immutable receipt (or with
    its typed identity refusal) before any CAS or DML, so the guard hands it
    over unchanged instead of re-checking the present registry ([FLOW-05]).
    """
    if not isinstance(event_id, str) or not event_id or lane_id is None:
        return False
    try:
        with _get_db_connection() as conn:
            return replay_receipt(conn, task_ref=task, lane_id=lane_id, operation=tool, event_id=event_id) is not None
    except LaneResourceConflict:
        return True
    except sqlite3.Error:
        return False


def _replayed(result: dict[str, Any]) -> bool:
    return bool((result.get("data") or {}).get("idempotent"))


def _retire_legacy_edges_from(conn: sqlite3.Connection, row: dict[str, Any], short_name: str) -> None:
    """Inside a reopen: durably retire every legacy @2 edge sourcing from ``row`` (R2-07)."""
    if row.get("status") in TERMINAL_LANE_STATUSES:
        return
    records = _records(conn, short_name)
    retired = _retired_edges(records)
    pending = [
        {"record_seq": record["seq"], "row_id": row["id"]}
        for record in records
        if record["schema"] == _LEGACY_CONSOLIDATION_SCHEMA
        and (record["seq"], row["id"]) not in retired
        and any(item.get("row_id") == row["id"] for item in record["supersedes"])
    ]
    if not pending:
        return
    task_row, _ = _task_branch(conn, row["task_ref"])
    _insert_record(
        conn,
        short_name=short_name,
        canonical=row,
        identities=pending,
        task_revision=task_row["revision"] if task_row is not None else None,
        reason=_REOPEN_RETIRE_REASON,
        actor=SOURCE_OPEN,
        source=SOURCE_OPEN,
        schema=LANE_EDGE_RETIREMENT_SCHEMA,
    )


def _supersede_terminal_rows(
    tool: str,
    result: dict[str, Any],
    *,
    task: str,
    lane_id: str,
    short_name: str,
    expected_row_id: int | None = None,
) -> dict[str, Any]:
    """After a committed live registration, supersede terminal same-task rows.

    One ``BEGIN IMMEDIATE`` transaction re-reads every row: legacy @2 edges
    sourcing from a reopened row are retired, then terminal same-task rows
    that are still current are superseded by a consolidation record that names
    the written row and each superseded row's current incarnation. The step is
    idempotent and derivable from the registry, so an event replay completes
    it after an interrupted producer commit (R2-05). ``expected_row_id`` binds
    that completion to the row the event wrote.
    """
    with _get_db_connection(begin_immediate=True) as conn:
        raced = _live_duplicates(_lanes_naming_branch(conn, short_name, task), lane_id)
        if raced:
            # Only a writer that bypassed this port can get here.
            data = dict(result.get("data") or {})
            data.update(
                error=f"A live same-task lane for '{short_name}' was written outside the custody guard.",
                error_kind="lane_branch_duplicate_live_race",
                duplicate_row_ids=sorted(row["id"] for row in raced),
            )
            return _envelope(ok=False, tool=tool, entity="lane", task_ref=task, data=data)
        row = _get_lane_row(conn, task, lane_id)
        if row is None:
            return result
        canonical = _row_to_dict(row)
        if _normalize_branch_lookup_name(canonical["branch"]) != short_name:
            return result
        if expected_row_id is not None and canonical["id"] != expected_row_id:
            return result
        all_rows = _lanes_naming_branch(conn, short_name)
        rows_by_id = {item["id"]: item for item in all_rows}
        try:
            _records(conn, short_name)
            _retire_legacy_edges_from(conn, canonical, short_name)
        except _MalformedRecord:
            return result  # a malformed record is left for audited repair
        superseded = _superseded_map(conn, all_rows, short_name)
        if canonical["id"] in superseded:
            return result
        terminal = [
            item
            for item in all_rows
            if item["task_ref"] == task
            and item["lane_id"] != lane_id
            and item["id"] not in superseded
            and item.get("status") in TERMINAL_LANE_STATUSES
        ]
        if terminal:
            _ensure_table(conn)
            task_row, _ = _task_branch(conn, task)
            _insert_record(
                conn,
                short_name=short_name,
                canonical=canonical,
                identities=[_incarnation(item) for item in terminal],
                task_revision=task_row["revision"] if task_row is not None else None,
                reason=_OPEN_SUPERSEDE_REASON,
                actor=SOURCE_OPEN,
                source=SOURCE_OPEN,
            )
            superseded = _superseded_map(conn, all_rows, short_name)
        lane_row = _row_to_dict(_get_lane_row(conn, task, lane_id))
        view = _consolidation_view(lane_row, superseded, rows_by_id)
    data = dict(result.get("data") or {})
    data["lane"] = lane_row
    data["consolidation"] = view
    return {**result, "data": data}


def _committed(result: dict[str, Any]) -> bool:
    """The producer's row committed: the producer reports success."""
    return bool(result.get("ok"))


def _complete_replayed_supersession(tool: str, result: dict[str, Any], *, task: str, lane_id: str) -> None:
    """R2-05 (FLOW-05): finish an event's pending terminal supersession on replay.

    The producer commits the row and its event receipt before the guard's own
    supersession transaction; a crash between them leaves the branch
    ambiguous. The pending step is derived from the receipt's immutable lane
    snapshot (same row, still naming the snapshot's branch, live) and
    completed idempotently; the caller still returns the exact original
    replay response.
    """
    if not result.get("ok") or not _replayed(result):
        return
    lane = (result.get("data") or {}).get("lane")
    if not isinstance(lane, dict) or lane.get("status") in TERMINAL_LANE_STATUSES:
        return
    short_name = _normalize_branch_lookup_name(lane.get("branch"))
    row_id = lane.get("id")
    if short_name is None or type(row_id) is not int:
        return
    with _get_db_connection() as conn:
        current = _get_lane_row(conn, task, lane_id)
    if current is None or current["status"] in TERMINAL_LANE_STATUSES:
        return
    _supersede_terminal_rows(tool, result, task=task, lane_id=lane_id, short_name=short_name, expected_row_id=row_id)


def open_lane(*, lock_timeout_s: float | None = None, **kwargs: Any) -> dict[str, Any]:
    """``lanes_recording.open_lane`` behind the same-task branch uniqueness guard.

    Under the bounded custody lock, ``task_ref`` is resolved once (an
    unresolvable task refuses before any writer, R2-06) and that exact task is
    handed to the producer. An explicit ``event_id`` that already names a
    producer receipt is answered by the producer's immutable receipt and lane
    snapshot, unchanged, after any supersession that event left pending is
    completed (R2-05). Otherwise the open is refused when another lane id of
    the same task still holds the branch live. After the producer's own
    transaction commits, terminal same-task rows that are still current are superseded (see
    :func:`_supersede_terminal_rows`). Earlier validated records stay in force,
    so successive registrations form a chain that resolves to the newest row.
    """
    tool = "open_lane"
    if not _valid_lock_timeout(lock_timeout_s):
        return _invalid_timeout(tool, lock_timeout_s)
    lane_id = _normalize_optional_text(kwargs.get("lane_id"))
    short_name = _normalize_branch_lookup_name(kwargs.get("branch"))
    if lane_id is None:
        return _recording_open_lane(**kwargs)
    try:
        with _branch_open_lock(lock_timeout_s):
            if short_name is None:
                return _recording_open_lane(**kwargs)
            task = _resolve_task(kwargs.get("task_ref"))
            if _is_replay(tool, task=task, lane_id=lane_id, event_id=kwargs.get("event_id")):
                result = _recording_open_lane(**kwargs)
                _complete_replayed_supersession(tool, result, task=task, lane_id=lane_id)
                return result
            with _get_db_connection() as conn:
                duplicates = _live_duplicates(_lanes_naming_branch(conn, short_name, task), lane_id)
            if duplicates:
                return _duplicate_refusal(tool, task, short_name, duplicates)
            result = _recording_open_lane(**{**kwargs, "task_ref": task})
            if not _committed(result) or _replayed(result):
                return result
            return _supersede_terminal_rows(tool, result, task=task, lane_id=lane_id, short_name=short_name)
    except _TaskUnresolved as exc:
        return _task_unresolved(tool, exc)
    except _LockBusy:
        return _lock_busy(tool, lock_timeout_s)


def update_lane(*, lock_timeout_s: float | None = None, **kwargs: Any) -> dict[str, Any]:
    """``lanes_recording.update_lane`` behind the same uniqueness guard as open ([CON-11]).

    An update that moves a lane onto another branch, or reactivates a terminal
    lane, is checked and written inside the bounded custody lock against the
    exact resolved task: a different live same-task lane on the target branch
    refuses it before any write. Pure metadata/status updates of a lane that
    stays on its branch and does not leave a terminal status pass straight
    through (still serialized, so they cannot interleave a guarded check). An
    unresolvable task refuses before any writer (R2-06); an event replay
    completes any supersession its committed write left pending (R2-05).
    """
    tool = "update_lane"
    if not _valid_lock_timeout(lock_timeout_s):
        return _invalid_timeout(tool, lock_timeout_s)
    lane_id = _normalize_optional_text(kwargs.get("lane_id"))
    if lane_id is None:
        return _recording_update_lane(**kwargs)
    try:
        with _branch_open_lock(lock_timeout_s):
            task = _resolve_task(kwargs.get("task_ref"))
            if _is_replay(tool, task=task, lane_id=lane_id, event_id=kwargs.get("event_id")):
                result = _recording_update_lane(**kwargs)
                _complete_replayed_supersession(tool, result, task=task, lane_id=lane_id)
                return result
            with _get_db_connection() as conn:
                existing = _get_lane_row(conn, task, lane_id)
                existing = _row_to_dict(existing) if existing is not None else None
            call = {**kwargs, "task_ref": task}
            if existing is None:
                return _recording_update_lane(**call)
            current_branch = _normalize_branch_lookup_name(existing.get("branch"))
            requested_branch = kwargs.get("branch")
            target_branch = (
                _normalize_branch_lookup_name(requested_branch) if requested_branch is not None else current_branch
            )
            target_status = kwargs.get("status") or existing.get("status")
            moves = target_branch != current_branch
            reactivates = existing.get("status") in TERMINAL_LANE_STATUSES and target_status not in TERMINAL_LANE_STATUSES
            guarded = target_branch is not None and target_status not in TERMINAL_LANE_STATUSES and (moves or reactivates)
            if guarded:
                with _get_db_connection() as conn:
                    duplicates = _live_duplicates(_lanes_naming_branch(conn, target_branch, task), lane_id)
                if duplicates:
                    return _duplicate_refusal(tool, task, target_branch, duplicates)
            result = _recording_update_lane(**call)
            if not guarded or not _committed(result) or _replayed(result):
                return result
            return _supersede_terminal_rows(tool, result, task=task, lane_id=lane_id, short_name=target_branch)
    except _TaskUnresolved as exc:
        return _task_unresolved(tool, exc)
    except _LockBusy:
        return _lock_busy(tool, lock_timeout_s)
