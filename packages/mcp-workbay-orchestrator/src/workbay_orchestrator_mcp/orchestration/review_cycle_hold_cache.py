"""Derived accelerators for the review-cycle hold walk (implementation note S2, Issue #60).

Nothing here is a source of truth, and nothing writes to disk or the registry.
Every value is either recomputable from git objects or a read-only SQL selection:

* :class:`BoundedShaFactCache` is a process-memory LRU of git facts keyed only
  by immutable object names. Each fact is a pure function of the
  content-addressed SHAs in its key, so a fact never goes stale, and the bound
  is the only eviction policy needed. [STOR-07] precompute is not the source;
  [RES-08] cache bound plus invalidation (immutable keys need none);
  [DATA-14] derived, never dual-written; [SECD-05] mutable ref names are
  rejected, never cached.
* :func:`batch_receipt_commit_states` and :func:`resolve_batched_ancestry` fill
  the ``memo`` used by :mod:`.review_cycle_holds` with one
  ``cat-file --batch-check`` and one ``rev-list`` call, no matter how many
  receipts there are. [RES-12] no chatty per-item probes; [ALG-04] membership
  is a hash lookup. Every subprocess has an explicit timeout [RES-02], and an
  unreadable or timed-out answer is ``None``, never ``False`` [CAL-02].
* :func:`active_worktree_lanes_query` builds a parameterized, keyset-paged
  registry selection [RES-05]. It keeps every lane row that can affect custody
  and skips archived rows whose whole branch group is settled.
* :class:`HoldWalkPhaseTimer` records per-phase monotonic timings and tip/cache
  counters for :func:`.review_cycle_holder_diagnostics.format_holder_diagnostics`
  [PERF-01] [PERF-06] [PERF-17].

:func:`.review_cycle_holds.take_snapshot` wires all four in (implementation note opt1a).
The ``accelerate=False`` reference walk bypasses them, and this module reuses
that module's probe classification so both walks give identical answers.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from workbay_handoff_mcp.enums import TERMINAL_LANE_STATUSES

from . import review_cycle_holds as holds
from .review_cycle_holder_diagnostics import PHASE_TIMING_COUNTERS, PHASE_TIMING_FIELDS, PHASE_TIMING_PHASES

__all__ = [
    "ActiveLaneQuery",
    "BoundedShaFactCache",
    "HoldWalkPhaseTimer",
    "active_worktree_lanes_query",
    "batch_receipt_commit_states",
    "custody_branches",
    "fetch_active_lanes",
    "resolve_batched_ancestry",
]

#: Canonical full object names only: SHA-1 (40) or SHA-256 (64) lowercase hex.
_OBJECT_NAME = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
_TOMBSTONE_KIND = "tombstone"
_DIFF_KIND = "diff"


def _is_object_name(value: object) -> bool:
    return isinstance(value, str) and _OBJECT_NAME.fullmatch(value) is not None


# ---------------------------------------------------------------- bounded SHA fact cache


class BoundedShaFactCache:
    """Thread-safe bounded LRU of git facts keyed by immutable object names.

    Two independent partitions:

    * tombstone indexes, keyed ``(repo_identity, integration_sha)``. The value
      is the first-parent supersession index for that integration commit, in
      the shape returned by ``review_cycle_holds._batch_supersession_candidates``.
    * diff path tuples, keyed ``(repo_identity, integration_sha, tip_sha)``.
      The value is the sorted path tuple that ``review_cycle_holds._changed``
      returns for ``merge-base(I, tip)..tip``.

    Every SHA is validated as canonical 40- or 64-character lowercase hex on
    every get and put. A mutable name (``main``, ``HEAD``, ``refs/heads/x``,
    an abbreviated or uppercase SHA) raises ``ValueError``, because caching a
    fact under a name that can move would serve stale custody (SECD-05).

    ``repo_identity`` names the object store, preferably the resolved git common
    directory. Worktrees that share one store can share entries. Callers must
    only put facts that were computed from complete, unshallow storage. A
    ``None`` (unreadable) diff is never cached, because an unknown is not an
    immutable fact (CAL-02).

    Memory is bounded twice (PERF-04): by entry count per partition, and by
    ``max_diff_paths``, the total number of paths held across all diff
    entries. The least recently used diffs are evicted until both bounds hold;
    a single tuple larger than the path budget is never cached.
    """

    def __init__(
        self, *, max_tombstone_entries: int = 64, max_diff_entries: int = 4096, max_diff_paths: int = 262_144,
    ) -> None:
        for name, bound in (("max_tombstone_entries", max_tombstone_entries), ("max_diff_entries", max_diff_entries),
                            ("max_diff_paths", max_diff_paths)):
            if type(bound) is not int or bound < 1:
                raise ValueError(f"{name} must be a positive integer")
        self._bounds = {_TOMBSTONE_KIND: max_tombstone_entries, _DIFF_KIND: max_diff_entries}
        self._max_diff_paths = max_diff_paths
        self._diff_paths = 0
        self._lock = threading.Lock()
        self._entries: dict[str, OrderedDict[tuple[str, ...], Any]] = {
            _TOMBSTONE_KIND: OrderedDict(), _DIFF_KIND: OrderedDict(),
        }
        self._counters = dict.fromkeys(
            ("tombstone_hits", "tombstone_misses", "diff_hits", "diff_misses", "evictions", "rejections"), 0)

    # -- key validation

    def _key(self, repo_identity: object, *shas: object) -> tuple[str, ...]:
        if isinstance(repo_identity, os.PathLike):
            repo_identity = os.fspath(repo_identity)
        valid = (isinstance(repo_identity, str) and repo_identity.strip() != "" and "\0" not in repo_identity
                 and all(_is_object_name(sha) for sha in shas))
        if not valid:
            with self._lock:
                self._counters["rejections"] += 1
            raise ValueError("hold cache keys need a repository identity and full immutable hex object names")
        return (repo_identity, *shas)  # type: ignore[return-value]

    # -- generic LRU operations (caller holds no lock)

    def _get(self, kind: str, key: tuple[str, ...]) -> Any:
        with self._lock:
            entries = self._entries[kind]
            if key in entries:
                entries.move_to_end(key)
                self._counters[f"{kind}_hits"] += 1
                return entries[key]
            self._counters[f"{kind}_misses"] += 1
            return None

    def _put(self, kind: str, key: tuple[str, ...], value: Any) -> None:
        with self._lock:
            entries = self._entries[kind]
            if kind == _DIFF_KIND:
                self._diff_paths += len(value) - len(entries.get(key, ()))
            entries[key] = value
            entries.move_to_end(key)
            while len(entries) > self._bounds[kind] or (
                    kind == _DIFF_KIND and self._diff_paths > self._max_diff_paths):
                _, evicted = entries.popitem(last=False)
                if kind == _DIFF_KIND:
                    self._diff_paths -= len(evicted)
                self._counters["evictions"] += 1

    # -- tombstone indexes

    def get_tombstone_index(self, repo_identity: str, integration_sha: str) -> dict | None:
        """Return a fresh copy of the cached index, or ``None`` on a miss."""
        frozen = self._get(_TOMBSTONE_KIND, self._key(repo_identity, integration_sha))
        if frozen is None:
            return None
        return {key: list(candidates) for key, candidates in frozen.items()}

    def put_tombstone_index(self, repo_identity: str, integration_sha: str, index: Mapping) -> None:
        key = self._key(repo_identity, integration_sha)
        if not isinstance(index, Mapping):
            raise TypeError("tombstone index must be a mapping")
        # Freeze the candidate lists so that a caller who mutates its copy cannot change the cache.
        self._put(_TOMBSTONE_KIND, key, {entry: tuple(candidates) for entry, candidates in index.items()})

    # -- diff path tuples

    def get_diff_paths(self, repo_identity: str, integration_sha: str, tip_sha: str) -> tuple[str, ...] | None:
        """Return the cached changed-path tuple, or ``None`` on a miss."""
        return self._get(_DIFF_KIND, self._key(repo_identity, integration_sha, tip_sha))

    def put_diff_paths(
        self, repo_identity: str, integration_sha: str, tip_sha: str, paths: tuple[str, ...] | None,
    ) -> bool:
        """Cache a readable path tuple; return ``False`` (not cached) for an unreadable ``None``.

        A tuple larger than the whole ``max_diff_paths`` budget is also not cached.
        """
        key = self._key(repo_identity, integration_sha, tip_sha)
        if paths is None:
            return False
        if not isinstance(paths, tuple) or not all(isinstance(path, str) for path in paths):
            raise TypeError("diff paths must be a tuple of strings")
        if len(paths) > self._max_diff_paths:
            return False
        self._put(_DIFF_KIND, key, paths)
        return True

    # -- observability

    def stats(self) -> dict[str, int]:
        with self._lock:
            counters = dict(self._counters)
            return {
                **counters,
                "hits": counters["tombstone_hits"] + counters["diff_hits"],
                "misses": counters["tombstone_misses"] + counters["diff_misses"],
                "tombstone_entries": len(self._entries[_TOMBSTONE_KIND]),
                "diff_entries": len(self._entries[_DIFF_KIND]),
                "diff_paths": self._diff_paths,
                "max_tombstone_entries": self._bounds[_TOMBSTONE_KIND],
                "max_diff_entries": self._bounds[_DIFF_KIND],
                "max_diff_paths": self._max_diff_paths,
            }

    def clear(self) -> None:
        """Drop every entry and reset counters."""
        with self._lock:
            for entries in self._entries.values():
                entries.clear()
            self._diff_paths = 0
            for name in self._counters:
                self._counters[name] = 0


# ---------------------------------------------------------------- batched lineage probes (Issue #60)


def _receipt_heads(receipts: Iterable[object]) -> list[str]:
    """Return ``source_head`` values from ``(name, receipt)`` pairs or bare receipt dicts."""
    heads: dict[str, None] = {}
    for item in receipts:
        receipt = item[1] if isinstance(item, tuple) and len(item) == 2 else item
        head = receipt.get("source_head") if isinstance(receipt, Mapping) else None
        if _is_object_name(head):
            heads[head] = None
    return list(heads)


def batch_receipt_commit_states(
    repo: Path, receipts: Iterable[object], memo: dict,
) -> dict[str, str] | None:
    """Type every receipt ``source_head`` with one ``git cat-file --batch-check``.

    Fills ``memo["states"]`` in the format used by
    ``review_cycle_holds._commit_state``: ``ok``, ``absent``, ``replaced`` or
    ``unreadable``. Heads already in ``memo`` cost no subprocess. Missing objects
    are classified with the snapshot-memoized ``replace_refs`` and storage
    completeness probes, so the probe count is independent of the receipt count.

    Returns ``{head: state}`` for every full-hex receipt head. Mutable names
    such as ``main`` or ``HEAD`` are skipped and never typed. Returns ``None``
    if the batch probe times out outside a hold-walk budget. Inside
    ``review_cycle_holds.hold_walk_budget`` the typed ``HoldWalkTimedOut`` is
    raised again, so the walk still reports a retry and never a partial result.
    """
    heads = _receipt_heads(receipts)
    try:
        holds._batch_commit_states(repo, set(heads), memo)
    except holds.HoldWalkTimedOut:
        if holds._HOLD_DEADLINE.get() is not None:
            raise
        return None
    states = memo.get("states", {})
    return {head: states.get(head, holds._UNREADABLE) for head in heads}


def resolve_batched_ancestry(repo: Path, head: str, target: str, memo: dict) -> bool | None:
    """Return whether commit ``head`` is an ancestor of commit ``target``, or ``None`` if unknown.

    The first call for ``target`` stores its full ancestor set in
    ``memo[("ancestors", target)]`` with one ``git rev-list``. Every later
    call is a set lookup instead of a ``git merge-base --is-ancestor``
    subprocess. A head missing from that set is ``False`` only when
    ``memo["states"]`` proves it is a readable commit. If the memo has no state
    for the head, one ``cat-file --batch-check`` types it first. Call
    :func:`batch_receipt_commit_states` first to type all heads at once.

    Both arguments must be full hex object names. A mutable ref is rejected
    with ``None``, as is an unreadable or timed-out probe (CAL-02).
    """
    if not (_is_object_name(head) and _is_object_name(target)):
        return None
    if head == target:
        return _state(repo, head, memo) == "ok" or None
    ancestors = holds._batch_integration_ancestors(repo, target, memo)
    if ancestors is None:
        return None
    if head in ancestors:
        return True
    return False if _state(repo, head, memo) == "ok" else None


def _state(repo: Path, sha: str, memo: dict) -> str | None:
    states = memo.get("states")
    if not isinstance(states, dict) or sha not in states:
        if batch_receipt_commit_states(repo, ({"source_head": sha},), memo) is None:
            return None
    return memo.get("states", {}).get(sha)


# ---------------------------------------------------------------- active-set registry selection

#: Columns ``review_cycle_holds._registry`` reads from ``worktree_lanes``.
LANE_COLUMNS = ("id", "task_ref", "lane_id", "branch", "status", "lane_kind", "branch_tip_sha",
                "branch_tip_source", "worktree_path", "notes")
#: Every character ``str.strip()`` removes (``str.isspace``), so SQL ``trim`` normalizes like ``_short``.
_PY_WHITESPACE = ("\t\n\x0b\x0c\r\x1c\x1d\x1e\x1f \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005"
                  "\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000")
_SHORT_SQL = ("CASE WHEN substr(trim(coalesce({c}, ''), :ws), 1, 11) = 'refs/heads/' "
              "THEN substr(trim({c}, :ws), 12) ELSE trim(coalesce({c}, ''), :ws) END")
_DEFAULT_PAGE_SIZE = 1_000
_DEFAULT_MAX_ROWS = 100_000


def _short_branch(branch: object) -> str:
    """``review_cycle_holds._short`` with ``''`` in place of ``None``, matching the SQL expression."""
    return holds._short(branch) or ""


#: SQL twin of :func:`_canonical_ref_path` over ``short_branch``: no empty, ``.`` or ``..`` component.
_NON_CANONICAL_SQL = ("instr('/' || {c} || '/', '//') > 0 OR instr('/' || {c} || '/', '/./') > 0 "
                      "OR instr('/' || {c} || '/', '/../') > 0")


def _canonical_ref_path(short: str) -> bool:
    """Whether ``short`` has no empty, ``.`` or ``..`` path component.

    Git rejects every other spelling (``a//b``, ``./a``, ``a/``, ``arch/../x``),
    so ``_live_ref`` reads it as ``_UNREADABLE`` (``symbolic-ref`` exits 128),
    while ``os.path`` may still resolve it to another branch's loose ref file.
    """
    return all(part not in ("", ".", "..") for part in short.split("/"))


def _ref_walk_settles(branch: str, live_refs: tuple[Mapping[str, str], Path | None],
                      settled: frozenset[str]) -> bool:
    """Whether ``review_cycle_holds._lookup_live_ref`` proves ``branch`` absent or at a settled tip.

    This mirrors that lookup without running git. A live ref answers with its
    batched tip. Otherwise only the no-read shortcut (a canonical name with no
    loose ref file at its path) proves absence. Every name the lookup would hand
    to ``_live_ref`` returns ``False``, because that read can be ``_UNREADABLE``
    and the holder then holds ``unknown`` (CAL-02, SECD-05).
    """
    live_map, common_dir = live_refs
    ref = "refs/heads/" + branch
    if ref in live_map:
        return live_map[ref] in settled
    if common_dir is None or not _canonical_ref_path(branch):
        return False
    try:
        return not os.path.lexists(Path(common_dir) / "refs" / "heads" / branch)
    except (OSError, ValueError):
        return False


@dataclass(frozen=True)
class ActiveLaneQuery:
    """A parameterized active-set selection over ``worktree_lanes``.

    ``sql`` takes the named ``params`` plus ``:after_id`` and ``:limit`` for
    keyset paging (see :meth:`page_params` and :func:`fetch_active_lanes`).
    :meth:`partition` applies the same predicate to rows already in memory.
    ``candidates_sql`` lists the short branches ``sql`` would archive, so that
    :func:`fetch_active_lanes` can check each against ``live_refs`` first.
    """

    sql: str
    params: Mapping[str, Any]
    terminal_statuses: frozenset[str]
    settled_tips: frozenset[str]
    custody: frozenset[str] | None
    page_size: int
    max_rows: int
    candidates_sql: str = ""
    live_refs: tuple[Mapping[str, str], Path | None] | None = None

    def page_params(self, after_id: int) -> dict[str, Any]:
        return {**self.params, "after_id": after_id, "limit": self.page_size}

    def _pinned(self, row: Mapping[str, Any]) -> bool:
        status, tip = row.get("status"), row.get("branch_tip_sha")
        return (status is None or status not in self.terminal_statuses or tip is None
                or tip not in self.settled_tips or not _canonical_ref_path(_short_branch(row.get("branch"))))

    def _unproven(self, short: str) -> bool:
        """The reference walk cannot prove ``short`` absent or settled without reading it."""
        return self.live_refs is None or not _ref_walk_settles(short, self.live_refs, self.settled_tips)

    def with_custody(self, extra: Iterable[str]) -> ActiveLaneQuery:
        """The same selection with ``extra`` short branches added to custody."""
        if self.custody is None:
            return self
        custody = self.custody | frozenset(extra)
        return replace(self, custody=custody, params={**self.params, "custody": json.dumps(sorted(custody))})

    def partition(self, rows: Iterable[Mapping[str, Any]]) -> tuple[list[Mapping[str, Any]], list[Mapping[str, Any]]]:
        """Split ``rows`` into ``(active, archived)``, applying the same predicate as :func:`fetch_active_lanes`."""
        rows = list(rows)
        if self.custody is None:
            return rows, []
        pinned_branches = {_short_branch(row.get("branch")) for row in rows if self._pinned(row)}
        active, archived = [], []
        for row in rows:
            short = _short_branch(row.get("branch"))
            keep = (short == "" or short in pinned_branches or short in self.custody
                    or self._unproven(short))
            (active if keep else archived).append(row)
        return active, archived


def custody_branches(
    *,
    receipts: Iterable[object],
    incoming_branches: Iterable[str | None],
    live_refs: tuple[Mapping[str, str], Path | None] | None,
    settled_tips: Iterable[str],
) -> frozenset[str] | None:
    """Return the branches whose lane rows must stay in the hold walk whatever their status.

    * every receipt ``source_branch`` and charged ``identity.subject_branch``
      (receipt grouping, ``released_sources`` and subject matching read these);
    * the incoming ``branch`` and ``subject_branch`` (registration,
      declared-replacement and same-terminal-subject lookups);
    * every live ``refs/heads`` branch whose tip is not proven settled, and
      every loose ref that ``for-each-ref`` could not read (a dangling ref
      holds ``unknown``, never clear).

    ``live_refs`` is the ``(map, common_dir)`` pair from
    ``review_cycle_holds._batch_live_refs``. If it is ``None`` or has no
    common dir, the ref universe is unknown. Then the result is ``None`` and
    nothing may be archived (CAL-02).
    """
    if live_refs is None or live_refs[1] is None:
        return None
    live_map, common_dir = live_refs
    settled = frozenset(settled_tips)
    custody: set[str] = set()
    for item in receipts:
        receipt = item[1] if isinstance(item, tuple) and len(item) == 2 else item
        if not isinstance(receipt, Mapping):
            return None  # an undecodable receipt may be the only record of a holder
        identity = receipt.get("identity") if isinstance(receipt.get("identity"), Mapping) else {}
        for branch in (receipt.get("source_branch"), identity.get("subject_branch")):
            if holds._short(branch):
                custody.add(holds._short(branch))
    for branch in incoming_branches:
        if holds._short(branch):
            custody.add(holds._short(branch))
    for ref, sha in live_map.items():
        if ref.startswith("refs/heads/") and sha not in settled:
            custody.add(ref.removeprefix("refs/heads/"))
    heads = common_dir / "refs" / "heads"
    try:
        for path in heads.rglob("*") if heads.is_dir() else ():
            if not path.is_dir():
                name = path.relative_to(heads).as_posix()
                if "refs/heads/" + name not in live_map:
                    custody.add(name)
    except OSError:
        return None
    return frozenset(custody)


def active_worktree_lanes_query(
    *,
    custody: Iterable[str] | None,
    settled_tips: Iterable[str] = (),
    live_refs: tuple[Mapping[str, str], Path | None] | None = None,
    terminal_statuses: Iterable[str] = TERMINAL_LANE_STATUSES,
    columns: Iterable[str] = LANE_COLUMNS,
    page_size: int = _DEFAULT_PAGE_SIZE,
    max_rows: int = _DEFAULT_MAX_ROWS,
) -> ActiveLaneQuery:
    """Build the active-set selection over ``worktree_lanes``.

    A row is *pinned* when its status is live (or NULL), or it has no recorded
    tip, or its tip is not in ``settled_tips``, the integration's ancestor set
    from :func:`resolve_batched_ancestry`, or its normalized branch is not a
    canonical ref path (an empty, ``.`` or ``..`` component: ``a//b``,
    ``./a``, ``a/``, ``arch/../x``). A row is selected when:

    * any row on the same normalized branch is pinned. This is branch-granular:
      ``_holders`` derives a branch's roots, tips and ``terminal_tip`` from all
      of its rows, so a partially archived branch could change custody;
    * its branch is in ``custody`` (see :func:`custody_branches`);
    * its branch normalizes to ``''``, which is kept conservatively; or
    * the reference walk's ``_lookup_live_ref`` cannot prove the branch absent
      or at a settled tip without reading it (see :func:`_ref_walk_settles`).
      :func:`fetch_active_lanes` checks each archive candidate against
      ``live_refs`` inside its read transaction and adds the unproven ones to
      custody.

    A branch group is archived only when every row is terminal, every tip has
    landed, it has no receipt and no incoming match, and its name is canonical
    and resolves in the reference walk to an absent or settled ref. For those
    holders the reference walk returns only ``no_unlanded_commits``. A name it
    would read with ``_live_ref`` could come back ``_UNREADABLE`` and hold
    ``unknown``, so such a name stays in the walk. Every unsettled terminal row
    stays too, so custody is identical (RES-05, SECD-05, CAL-02).

    ``custody=None`` (the ref universe or receipts are unknown) or no
    ``live_refs`` common dir selects every row. All values are bound
    parameters, and the sets travel as single JSON arrays, so the statement
    never exceeds SQLite's host-parameter limit.
    """
    for name, bound in (("page_size", page_size), ("max_rows", max_rows)):
        if type(bound) is not int or bound < 1:
            raise ValueError(f"{name} must be a positive integer")
    columns = tuple(columns)
    if not columns or any(column not in LANE_COLUMNS for column in columns) or "id" not in columns:
        raise ValueError(f"columns must include 'id' and be drawn from {LANE_COLUMNS}")
    terminal = frozenset(terminal_statuses)
    settled = frozenset(tip for tip in settled_tips if _is_object_name(tip))
    if live_refs is None or live_refs[1] is None:
        custody = None  # no ref universe: no branch can be proven absent or settled (CAL-02)
    custody_set = None if custody is None else frozenset(holds._short(b) or "" for b in custody) - {""}
    selected = ", ".join(f"lane.{column}" for column in columns)
    candidates_sql = ""
    if custody_set is None:
        sql = (f"SELECT {selected} FROM worktree_lanes AS lane "
               "WHERE lane.id > :after_id ORDER BY lane.id LIMIT :limit")
        params: dict[str, Any] = {}
    else:
        short = _SHORT_SQL.format(c="branch")
        lane_set = (
            "WITH named AS ("
            f"SELECT *, {short} AS short_branch FROM worktree_lanes), "
            "lane_set AS ("
            "SELECT *, (status IS NULL OR status NOT IN (SELECT value FROM json_each(:terminal)) "
            " OR branch_tip_sha IS NULL OR branch_tip_sha NOT IN (SELECT value FROM json_each(:settled)) "
            f" OR {_NON_CANONICAL_SQL.format(c='short_branch')}) AS pinned "
            "FROM named) "
        )
        sql = (
            lane_set
            + f"SELECT {selected} FROM lane_set AS lane "
            "WHERE lane.id > :after_id AND (lane.short_branch = '' "
            " OR lane.short_branch IN (SELECT short_branch FROM lane_set WHERE pinned) "
            " OR lane.short_branch IN (SELECT value FROM json_each(:custody))) "
            "ORDER BY lane.id LIMIT :limit"
        )
        candidates_sql = (
            lane_set
            + "SELECT DISTINCT short_branch FROM lane_set "
            "WHERE short_branch <> '' "
            " AND short_branch NOT IN (SELECT short_branch FROM lane_set WHERE pinned) "
            " AND short_branch NOT IN (SELECT value FROM json_each(:custody)) "
            "ORDER BY short_branch LIMIT :limit"
        )
        params = {
            "ws": _PY_WHITESPACE,
            "terminal": json.dumps(sorted(terminal)),
            "settled": json.dumps(sorted(settled)),
            "custody": json.dumps(sorted(custody_set)),
        }
    return ActiveLaneQuery(sql=sql, params=params, terminal_statuses=terminal, settled_tips=settled,
                           custody=custody_set, page_size=page_size, max_rows=max_rows,
                           candidates_sql=candidates_sql, live_refs=None if custody_set is None else live_refs)


def _prove_archive_candidates(conn: sqlite3.Connection, query: ActiveLaneQuery) -> ActiveLaneQuery:
    """Add to custody every archive candidate the reference walk cannot prove absent or settled.

    Reads at most ``max_rows`` distinct candidate branches (raising
    ``ValueError`` beyond that, or for a non-text branch) and runs no git.
    """
    if query.custody is None or not query.candidates_sql:
        return query
    cursor = conn.execute(query.candidates_sql, {**query.params, "limit": query.max_rows + 1})
    candidates = [row[0] for row in cursor.fetchall()]
    if len(candidates) > query.max_rows:
        raise ValueError("archive candidate branches exceed max_rows")
    if any(not isinstance(branch, str) for branch in candidates):
        raise ValueError("archive candidate branch is not text")
    unproven = [branch for branch in candidates if query._unproven(branch)]
    return query.with_custody(unproven) if unproven else query


def fetch_active_lanes(conn: sqlite3.Connection, query: ActiveLaneQuery) -> list[dict]:
    """Read every selected row in bounded keyset pages within one read transaction.

    Archive candidates are first checked against ``query.live_refs`` in the
    same transaction (see :func:`_prove_archive_candidates`).
    Raises ``ValueError`` once the selection exceeds ``query.max_rows`` and does
    not return a truncated registry. The connection is never written.
    """
    owns_transaction = not conn.in_transaction
    if owns_transaction:
        conn.execute("BEGIN")
    try:
        query = _prove_archive_candidates(conn, query)
        rows: list[dict] = []
        after_id = -1
        while True:
            cursor = conn.execute(query.sql, query.page_params(after_id))
            names = [column[0] for column in cursor.description]
            page = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
            if not page:
                return rows
            rows.extend(page)
            if len(rows) > query.max_rows:
                raise ValueError("active lane selection exceeds max_rows")
            after_id = page[-1]["id"]
            if len(page) < query.page_size:
                return rows
    finally:
        if owns_transaction:
            conn.rollback()


# ---------------------------------------------------------------- phase timing telemetry


class HoldWalkPhaseTimer:
    """Monotonic per-phase timings and counters for one hold walk.

    Use it as a context manager. ``total_ms`` covers the ``with`` block, and
    each ``with timer.phase(name)`` adds to that phase's ``<name>_ms``, so a
    phase entered repeatedly (or from worker threads) accumulates. Phases are
    exclusive: a phase entered inside another (on the same thread) pauses the
    outer one, so the phase timings never count the same interval twice and
    their sum never exceeds ``total_ms``. Counters are
    ``unlanded_tips``, ``short_circuited_tips``, ``cache_hits`` and
    ``cache_misses``. :meth:`metrics` returns exactly the
    ``PHASE_TIMING_FIELDS`` accepted by ``format_holder_diagnostics(metrics=...)``.
    """

    PHASES = PHASE_TIMING_PHASES
    COUNTERS = PHASE_TIMING_COUNTERS

    def __init__(self, *, clock: Callable[[], float] = time.perf_counter) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        self._elapsed = dict.fromkeys(self.PHASES, 0.0)
        self._counters = dict.fromkeys(self.COUNTERS, 0)
        self._started: float | None = None
        self._total: float | None = None
        self._local = threading.local()  # per-thread stack of open phases' child time

    def __enter__(self) -> HoldWalkPhaseTimer:
        if self._started is not None:
            raise RuntimeError("HoldWalkPhaseTimer is single-use")
        self._started = self._clock()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._total = self._clock() - (self._started or 0.0)

    @contextmanager
    def phase(self, name: str) -> Iterator[None]:
        if name not in self._elapsed:
            raise ValueError(f"unknown hold-walk phase {name!r}")
        stack = self._local.__dict__.setdefault("stack", [])
        frame = [0.0]  # wall time spent in phases nested inside this one
        stack.append(frame)
        start = self._clock()
        try:
            yield
        finally:
            elapsed = self._clock() - start
            stack.pop()
            if stack:
                stack[-1][0] += elapsed
            with self._lock:
                self._elapsed[name] += max(0.0, elapsed - frame[0])

    def count(self, name: str, amount: int = 1) -> None:
        if name not in self._counters:
            raise ValueError(f"unknown hold-walk counter {name!r}")
        if type(amount) is not int or amount < 0:
            raise ValueError("hold-walk counter increments must be non-negative integers")
        with self._lock:
            self._counters[name] += amount

    def record_cache(self, before: Mapping[str, int], after: Mapping[str, int]) -> None:
        """Add the hit/miss delta between two :meth:`BoundedShaFactCache.stats` snapshots."""
        self.count("cache_hits", max(0, after["hits"] - before["hits"]))
        self.count("cache_misses", max(0, after["misses"] - before["misses"]))

    def metrics(self) -> dict[str, float | int]:
        with self._lock:
            if self._total is not None:
                total = self._total
            elif self._started is not None:
                total = self._clock() - self._started
            else:
                total = 0.0
            result: dict[str, float | int] = {
                f"{name}_ms": round(seconds * 1_000, 3) for name, seconds in self._elapsed.items()
            }
            result["total_ms"] = round(total * 1_000, 3)
            result.update(self._counters)
        return {field: result[field] for field in PHASE_TIMING_FIELDS}
