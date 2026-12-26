"""Review-cycle holds computed from git: one ``holder_blocks`` for every caller.

A holder blocks an incoming source exactly when it has commits that are not on
the integration SHA and the paths those commits touch overlap the paths the
incoming source touches or owns::

    blocks(holder) := unlanded(tip, I) AND paths(merge-base(I, tip)..tip) ∩ incoming != {}

Mutually proven generated review delivery is isolated from repository writes
once the holder has stopped writing.

Dispatch (``prepare``/``shell_reserve``), the hold preview
(``subject_hold_diagnostics``/``retained_subject_resolution``) and the holder
diagnostics formatter all loop over :func:`holder_blocks`. Stored release,
stranded and close-release records are audit only; nothing here reads them.
For the registered review of a proven integration parent's exact tip, a
closed implementation child still at its issued base contributes no child work.

The evaluation has two phases. :func:`take_snapshot` reads the lane registry
(read-only SQLite URI), the receipts and the ledger without taking any lock,
then runs every git probe -- before any ledger or handoff write lock is taken
(CON-21). :func:`holder_blocks` is then a pure function of that snapshot, and
:func:`evaluate_holds` returns its rows sorted by (task, lane, branch).

* ``unknown`` (a ref, object or the integration SHA cannot be read) holds with
  its reason named; it is never treated as clear (CAL-02).
* ``retry`` (registry/receipt/ledger contention while taking the snapshot)
  never holds; callers surface the typed retryable dispatch outcome.

Canon v0.26.2: GRPH-14 Record provenance as a walkable lineage graph; CON-21
no subprocess under a write lock; CAL-02 an unknown is never clear; SECD-05
complete mediation on every dispatch.
"""
from __future__ import annotations

import hashlib
import heapq
import json
import math
import os
import random
import re
import sqlite3
import subprocess
import threading
import time
import weakref
from collections import OrderedDict
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from workbay_handoff_mcp.enums import LIVE_LANE_STATUSES, TERMINAL_LANE_STATUSES
from workbay_handoff_mcp.host_resources import has_at_most_8_gib

from . import review_artifact_provenance
from .review_artifact_provenance import TipOwnershipPartition

if TYPE_CHECKING:
    from .review_cycle_hold_cache import ActiveLaneQuery, BoundedShaFactCache, HoldWalkPhaseTimer

BLOCKS = Literal[True, False, "unknown", "retry"]
REASONS = (
    "self", "no_unlanded_commits", "no_child_work", "holder_tip_absent", "discarded", "paths_disjoint", "paths_overlap",
    "holder_tip_unreadable", "integration_unreadable", "snapshot_contended", "incoming_scope_unknown",
    "generated_delivery_isolated", "unproven_review_artifact_provenance", "review_artifact_tampered",
    "live_writer_review_overlap", "review_scope_evidence_unavailable",
)
INCOMING_SCOPE_UNKNOWN = "incoming_scope_unknown"
#: Round-accounting outcomes of :func:`retained_subject_for` (decision 48657).
LINEAGE_STATUSES = ("incoming", "retained", "ambiguous", "unknown")
SNAPSHOT_CONTENDED = "snapshot_contended"
HOLD_WALK_TIMEOUT = "review_cycle_subject_hold_timeout"
DISCARD_DECISION_PREFIX = "lane_discarded_"
_HEX = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")
_GIT_TIMEOUT_S = 30
_HOLD_WALK_BUDGET_S = 30.0
#: Operator override of the hold-walk budget in seconds, clamped to
#: ``_HOLD_WALK_BUDGET_BOUNDS``. A blank, unparsable or non-finite value is
#: ignored (the default applies): an override can never disable the deadline (RES-01).
HOLD_WALK_BUDGET_ENV = "WORKBAY_HOLD_WALK_BUDGET_S"
_HOLD_WALK_BUDGET_BOUNDS = (5.0, 300.0)
_HOLD_DEADLINE: ContextVar[float | None] = ContextVar("review_cycle_hold_deadline", default=None)
_SNAPSHOT_ATTEMPTS = 3
_UNREADABLE = "unreadable"
_ABSENT = "absent"
_REPLACED = "replaced"
_EMPTY_TREE = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
_CHANGED_WORKERS = 8
_MISSING = object()


class SnapshotContended(RuntimeError):
    """A registry, receipt or ledger read was contended; retry, never hold."""


class HoldWalkTimedOut(ValueError):
    """An incomplete walk can certify neither holders nor independence."""

    def __init__(self) -> None:
        super().__init__(HOLD_WALK_TIMEOUT)


def _remaining(limit: float) -> float:
    deadline = _HOLD_DEADLINE.get()
    if deadline is None:
        return limit
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise HoldWalkTimedOut()
    return min(remaining, limit)


def hold_walk_budget_s() -> float:
    """The hold-walk budget: ``WORKBAY_HOLD_WALK_BUDGET_S`` clamped to [5, 300] s, else the default.

    A negative, zero or oversized override is clamped into the bounds; a blank,
    unparsable, NaN or infinite one is ignored. The walk is therefore always
    bounded by a finite, positive deadline (RES-01).
    """
    raw = os.environ.get(HOLD_WALK_BUDGET_ENV)
    if raw is None or not raw.strip():
        return _HOLD_WALK_BUDGET_S
    try:
        value = float(raw.strip())
    except ValueError:
        return _HOLD_WALK_BUDGET_S
    if not math.isfinite(value):
        return _HOLD_WALK_BUDGET_S
    low, high = _HOLD_WALK_BUDGET_BOUNDS
    return min(max(value, low), high)


@contextmanager
def hold_walk_budget() -> Iterator[None]:
    deadline = _HOLD_DEADLINE.get()
    budget = hold_walk_budget_s()
    token = _HOLD_DEADLINE.set(time.monotonic() + budget if deadline is None else deadline)
    try:
        _remaining(budget)
        yield
        _remaining(budget)
    finally:
        _HOLD_DEADLINE.reset(token)


def discard_decision_id(task_ref: str, lane_id: str, tip: str) -> str:
    """The gdnclose01 discard decision title for one exact tip."""
    return f"{DISCARD_DECISION_PREFIX}{task_ref}_{lane_id}_{tip}"


def _short(branch: object) -> str | None:
    if not isinstance(branch, str) or not branch.strip():
        return None
    return branch.strip().removeprefix("refs/heads/")


def _roots(entries: object) -> tuple[str, ...]:
    if not isinstance(entries, (list, tuple)):
        return ()
    roots = set()
    for item in entries:
        if isinstance(item, str):
            value = item.strip().strip("/")
            roots.add(value.removeprefix("./"))
    return tuple(sorted(roots))


# ---------------------------------------------------------------- snapshot rows


@dataclass(frozen=True)
class Incoming:
    branch: str
    task_ref: str | None = None
    lane_id: str | None = None
    subject_branch: str | None = None
    integration_branch: str = "main"
    tip_ref: str = "HEAD"
    owned_roots: tuple[str, ...] | None = None  # None: incoming scope unknown (holds incoming_scope_unknown)
    #: Authenticated incoming task-subject proof (accounting only, never a hold input):
    #: the base the task was cut from, its authorized roots, and its subject (``None``: unproven).
    proof_base: str | None = None
    proof_roots: tuple[str, ...] | None = None
    proof_subject: str | None = None
    row_id: int | None = None
    supersedes: frozenset[tuple[str, str]] = frozenset()


@dataclass(frozen=True)
class Holder:
    branch: str
    task_ref: str | None
    lane_id: str | None
    lane_status: str | None
    owned_roots: tuple[str, ...]
    lane_tips: tuple[str, ...]
    lane_identities: tuple[tuple[str, str], ...]
    dispatch_id: str | None
    receipt: str | None
    subject: str | None
    receipt_head: str | None
    in_flight: bool
    unreadable: bool = False  # a receipt naming this holder could not be decoded
    receipt_error: str | None = None
    other_receipt_tips: tuple[str, ...] = ()
    row_id: int | None = None
    terminal_tip: str | None = None  # typed final tip from the branch's terminal lane rows
    #: Every non-review registry row on this branch is terminal (``False`` with no rows).
    all_lanes_terminal: bool = False
    #: The task each non-review registry row on this branch was registered for
    #: (``""`` for a row without a task), sorted and de-duplicated.
    lane_tasks: tuple[str, ...] = ()

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.task_ref or "", self.lane_id or "", self.branch)

    @property
    def recorded_tips(self) -> tuple[str, ...]:
        head = () if self.receipt_head is None else (self.receipt_head,)
        return (*head, *self.lane_tips, *self.other_receipt_tips)


@dataclass(frozen=True)
class TipFacts:
    tip: str
    state: Literal["ok", "absent", "unreadable"]
    landed: bool | None = None
    paths: tuple[str, ...] = ()
    #: An authorized first-parent ``Workbay-Tombstone`` pins this observed tip.
    superseded: bool = False
    #: A landed tip that sits on the integration's first-parent mainline: the
    #: branch is zero commits ahead and never contributed work of its own
    #: (``None``: not probed; only asked for an in-flight holder).
    mainline: bool | None = None
    ownership_partition: TipOwnershipPartition | None = None


@dataclass(frozen=True)
class HolderFacts:
    live: str | None  # sha, None (ref absent) or _UNREADABLE
    tips: tuple[TipFacts, ...]
    subject_tips_ancestral: bool = False
    unchanged_child_tip: str | None = None


@dataclass(frozen=True)
class Snapshot:
    incoming: Incoming
    integration_sha: str | None
    incoming_paths: tuple[str, ...]
    incoming_unreadable: bool
    holders: tuple[Holder, ...]
    facts: dict = field(default_factory=dict)  # Holder.key -> HolderFacts
    discarded: frozenset[str] = frozenset()
    contended: bool = False
    #: Receipts from the incoming branch for round accounting, sorted by receipt name.
    own_receipts: tuple[dict, ...] = ()
    #: Round accounting by git lineage (decision 48657); never read by holder_blocks.
    lineage: Lineage | None = None
    #: Registry rows the accelerated walk left out because their whole branch
    #: group is terminal and landed (``0`` on the ``accelerate=False`` walk).
    archived_lanes: int = 0
    #: ``HoldWalkPhaseTimer.metrics()`` for this walk; telemetry, never a hold input.
    metrics: dict = field(default_factory=dict, compare=False)
    incoming_partition: TipOwnershipPartition | None = None


@dataclass(frozen=True)
class Lineage:
    """Which subject account the incoming source is charged to (accounting, never a hold).

    ``incoming``: no review-cycle receipt is in its lineage, charge the incoming subject.
    ``retained``: the nearest lineage receipts all name ``subject``; charge that account.
    ``ambiguous``: equally near receipts name several subjects (typed SubjectAmbiguous).
    ``unknown``: the incoming tip or an ancestry probe could not be read (typed refusal).
    """

    status: Literal["incoming", "retained", "ambiguous", "unknown"]
    subject: str | None = None
    distance: int | None = None
    receipts: tuple[dict, ...] = ()  # the nearest receipts, sorted by receipt name
    excluded: tuple[dict, ...] = ()  # lineage receipts an authenticated distinct task does not continue
    reason: str | None = None
    #: Task refs the registry binds to the incoming branch (accounting only):
    #: without a task proof a registered lane of a distinct task never charges a
    #: foreign subject (finding 31645).
    incoming_tasks: tuple[str, ...] = ()
    #: The task each nearest receipt was issued for (``None``: unattributable),
    #: aligned with ``receipts``.
    charged_tasks: tuple[str | None, ...] = ()
    #: ``(task_ref, source_branch)`` pairs whose holder, in the same snapshot, is
    #: readable, has no unsettled transport and whose registry rows are all
    #: terminal and registered for exactly ``task_ref`` (accounting only, never a
    #: hold input): a same-task pinned replacement lane may continue such a
    #: retained account instead of deadlocking on ``subject_lineage_mismatch``.
    terminal_settled_sources: frozenset[tuple[str, str]] = frozenset()
    #: ``(task_ref, lane_id, id, is_terminal)`` of every non-review registry row
    #: on the incoming branch, from the same lock-free registry read as
    #: ``incoming_tasks`` (accounting only): the only issuers that can
    #: authenticate the incoming branch's own continuation receipt.
    #: ``is_terminal`` lets a terminal predecessor row of a re-registered
    #: replacement branch authenticate its earlier receipt; a live sibling never.
    incoming_lane_identities: tuple[tuple[str, str, int | None, bool], ...] = ()
    #: Git subprocesses this accounting spawned, by kind (diagnostics, never a
    #: hold input and never compared): ``merge_base``, ``rev_list_count`` and
    #: ``commit_state`` are serial per-receipt fallbacks, so a count that grows
    #: with the receipt history exposes an O(N) regression (PERF-06);
    #: ``batched`` counts the one-shot batched ``rev-list``/``cat-file`` probes.
    git_fallbacks: dict = field(default_factory=dict, compare=False)


@dataclass(frozen=True)
class HolderBlock:
    blocks: BLOCKS
    reason: str
    overlap_paths: tuple[str, ...]
    holder_tip: str | None
    holder_lane: str | None
    holder_task: str | None
    holder_branch: str | None
    dispatch_id: str | None
    receipt: str | None
    subject: str | None
    integration_sha: str | None
    receipt_error: str | None = None
    next_action: str | None = None
    missing_proof: str | None = None
    unproven_review_overlap_paths: tuple[str, ...] = ()

    @property
    def holds(self) -> bool:
        """Only a proven overlap or a named unknown holds; retry never does."""
        return self.blocks is True or self.blocks == "unknown"

    def as_row(self) -> dict:
        row = dict(
            receipt=self.receipt, dispatch_id=self.dispatch_id, subject=self.subject or self.holder_branch,
            source_branch=self.holder_branch, source_head=self.holder_tip, holder_tip=self.holder_tip,
            holder_lane=self.holder_lane, holder_task=self.holder_task, overlap_paths=list(self.overlap_paths),
            blocks=self.blocks, reason=self.reason, integration_sha=self.integration_sha,
            predicates_tried=["holder_blocks"],
        )
        if self.receipt_error is not None:
            row["receipt_error"] = self.receipt_error
        if self.next_action is not None:
            row["next_action"] = self.next_action
        if self.missing_proof is not None:
            row["missing_proof"] = self.missing_proof
        if self.unproven_review_overlap_paths:
            row["unproven_review_overlap_paths"] = list(self.unproven_review_overlap_paths)
        return row


# ---------------------------------------------------------------- git probes (no lock held)


def _git(repo: Path, *args: str) -> tuple[int, bytes] | None:
    """One bounded git probe; ``None`` is an unreadable answer, never an empty one.

    Probes read the exact object graph: ``refs/replace`` and grafts cannot mask
    an unlanded holder tip (SECD-05), and a promisor remote is never contacted
    to lazily fetch a missing object (``GIT_NO_LAZY_FETCH``), so a missing
    object stays an observable fact.
    """
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_NO_REPLACE_OBJECTS": "1", "GIT_NO_LAZY_FETCH": "1",
           "GIT_GRAFT_FILE": os.devnull}
    env.pop("GIT_SHALLOW_FILE", None)
    try:
        proc = subprocess.run(["git", "--no-replace-objects", "-C", str(repo), *args], capture_output=True,  # noqa: S603, S607 - fixed git argv, no shell
                              timeout=_remaining(_GIT_TIMEOUT_S), env=env, check=False)
    except subprocess.TimeoutExpired as exc:
        if _HOLD_DEADLINE.get() is not None:
            raise HoldWalkTimedOut() from exc
        return None
    except (OSError, subprocess.SubprocessError):
        return None
    return proc.returncode, proc.stdout


def _git_stdin(repo: Path, payload: str, *args: str) -> tuple[int, bytes] | None:
    """:func:`_git` with ``payload`` on standard input (one batched probe, RES-12)."""
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_NO_REPLACE_OBJECTS": "1", "GIT_NO_LAZY_FETCH": "1",
           "GIT_GRAFT_FILE": os.devnull}
    env.pop("GIT_SHALLOW_FILE", None)
    try:
        proc = subprocess.run(["git", "--no-replace-objects", "-C", str(repo), *args], input=payload.encode(),  # noqa: S603, S607 - fixed git argv, no shell
                              capture_output=True, timeout=_remaining(_GIT_TIMEOUT_S), env=env, check=False)
    except subprocess.TimeoutExpired as exc:
        if _HOLD_DEADLINE.get() is not None:
            raise HoldWalkTimedOut() from exc
        return None
    except (OSError, subprocess.SubprocessError):
        return None
    return proc.returncode, proc.stdout


def _unlanded_graph(repo: Path, tips: set[str], integration: str) -> dict[str, tuple[str, ...]] | None:
    """Parent links of every commit reachable from ``tips`` but not from ``integration``.

    One ``git rev-list --parents --stdin`` call, however many tips. ``None`` is
    unreadable, never an empty graph (CAL-02).
    """
    roots = sorted(tip for tip in tips if _HEX.fullmatch(tip))
    if not roots or not _HEX.fullmatch(integration):
        return None
    answer = _git_stdin(repo, "".join(f"{tip}\n" for tip in roots) + f"^{integration}\n",
                        "rev-list", "--parents", "--stdin")
    graph = _parent_lines(answer)
    return graph if graph is not None and all(tip in graph for tip in roots) else None


def _parent_lines(answer: tuple[int, bytes] | None) -> dict[str, tuple[str, ...]] | None:
    """Parse ``git rev-list --parents`` output into ``commit -> parents``.

    Any failed probe, blank line or field that is not a full object name is
    unreadable (``None``), never a partial or empty graph (CAL-02).
    """
    if answer is None or answer[0] != 0:
        return None
    graph: dict[str, tuple[str, ...]] = {}
    for line in answer[1].decode(errors="replace").splitlines():
        fields = line.split()
        if not fields:
            return None  # a blank line is malformed output: unreadable, never an empty graph
        commit, *parents = fields
        if not _HEX.fullmatch(commit) or not all(_HEX.fullmatch(parent) for parent in parents):
            return None
        graph[commit] = tuple(parents)
    return graph


class _AncestryGraph:
    """Exact ``git merge-base --is-ancestor`` answers from one walk's batched parent links.

    ``landed`` is the whole history of the integration commit (one
    ``rev-list --parents``) and ``unlanded`` the commits reachable from chosen
    tips but not from the integration commit (:func:`_unlanded_graph`). Every
    ancestor of a covered commit is therefore covered too, so a readable commit
    outside both maps is never an ancestor of a covered one. Reachability is a
    generation-pruned search per query: memory stays linear in the graph, never
    one reach set per start (PERF-06). ``None`` means "not answerable here": the
    caller asks git instead, so an incomplete graph is never read as ``False``
    (CAL-02).
    """

    _BUDGET_CHECK = 4096

    def __init__(self, landed: dict[str, tuple[str, ...]], unlanded: dict[str, tuple[str, ...]] | None) -> None:
        self.landed = landed
        self.unlanded = dict(unlanded or {})
        self._generation: dict[str, int] = {}

    def covers(self, commit: str) -> bool:
        return commit in self.landed or commit in self.unlanded

    def _parents(self, commit: str) -> tuple[str, ...] | None:
        parents = self.landed.get(commit)
        return self.unlanded.get(commit) if parents is None else parents

    def generation(self, commit: str) -> int | None:
        """``1 + max(parent generations)``; ``None`` on a missing parent or a cycle (malformed graph)."""
        known = self._generation
        if commit in known:
            return known[commit]
        stack, visiting, steps = [commit], set(), 0
        while stack:
            steps += 1
            if steps % self._BUDGET_CHECK == 0:
                _remaining(_HOLD_WALK_BUDGET_S)
            top = stack[-1]
            if top in known:
                stack.pop()
                continue
            parents = self._parents(top)
            if parents is None:
                return None
            pending = [parent for parent in parents if parent not in known]
            if pending:
                if top in visiting or any(parent in visiting for parent in pending):
                    return None
                visiting.add(top)
                stack.extend(pending)
                continue
            known[top] = 1 + max((known[parent] for parent in parents), default=0)
            visiting.discard(top)
            stack.pop()
        return known[commit]

    def seed(self, unlanded: dict[str, tuple[str, ...]]) -> None:
        """Add another closed unlanded region (:func:`_unlanded_graph` against the same integration).

        Each region is closed under parents down to the landed history, so the
        union still covers every ancestor of every covered commit; generations
        already computed stay exact because a commit's ancestors never change.
        """
        self.unlanded.update(unlanded)

    def symmetric_distance(self, left: str, right: str) -> int | None:
        """``git rev-list --count left...right`` from the parent links; ``None`` is not answerable here.

        Commits are visited in decreasing generation order, so every child of a
        commit is visited before it and its side flags are final when it is
        counted. The walk stops once every queued commit is reachable from both
        sides: all their ancestors are common. ``None`` (either commit or one of
        its ancestors uncovered, or a malformed graph) sends the caller to git,
        never to a guessed distance (CAL-02).
        """
        if left == right:
            return 0
        if not (self.covers(left) and self.covers(right)):
            return None
        left_generation, right_generation = self.generation(left), self.generation(right)
        if left_generation is None or right_generation is None:
            return None
        both = 3
        known = self._generation
        flags = {left: 1, right: 2}
        heap = [(-left_generation, left), (-right_generation, right)]
        heapq.heapify(heap)
        one_sided, count, steps = 2, 0, 0
        while heap and one_sided:
            steps += 1
            if steps % self._BUDGET_CHECK == 0:
                _remaining(_HOLD_WALK_BUDGET_S)
            _, commit = heapq.heappop(heap)
            flag = flags[commit]
            if flag != both:
                one_sided -= 1
                count += 1
            for parent in self._parents(commit) or ():
                old = flags.get(parent)
                if old is None:
                    generation = known.get(parent)
                    if generation is None:
                        return None
                    flags[parent] = flag
                    heapq.heappush(heap, (-generation, parent))
                    if flag != both:
                        one_sided += 1
                elif old | flag != old:
                    flags[parent] = old | flag  # still queued: a parent is popped after all its children
                    if old | flag == both:
                        one_sided -= 1
        return count

    def is_ancestor(self, older: str, newer: str) -> bool | None:
        """Whether readable commit ``older`` is ``newer`` or one of its ancestors."""
        if older == newer:
            return True
        if not self.covers(newer):
            return None
        top = self.generation(newer)  # also proves every ancestor of ``newer`` is covered
        if top is None:
            return None
        if newer in self.landed and older in self.unlanded:
            return False  # an unlanded commit is never an ancestor of a landed one
        if not self.covers(older):
            return False  # not among the (covered) ancestors of ``newer``
        floor = self.generation(older)
        if floor is None:
            return None
        if floor >= top:
            return False  # generations strictly decrease along parent links
        known = self._generation
        stack, seen, steps = [newer], {newer}, 0
        while stack:
            steps += 1
            if steps % self._BUDGET_CHECK == 0:
                _remaining(_HOLD_WALK_BUDGET_S)
            for parent in self._parents(stack.pop()) or ():
                if parent == older:
                    return True
                if parent in seen:
                    continue
                generation = known.get(parent)
                if generation is None:
                    return None
                if generation > floor:
                    seen.add(parent)
                    stack.append(parent)
        return False


def _graph_reaches(graph: dict[str, tuple[str, ...]], start: str, target: str, reach: dict[str, set[str]]) -> bool:
    """Whether ``target`` is ``start`` or one of its ancestors inside the unlanded ``graph``."""
    seen = reach.get(start)
    if seen is None:
        seen, pending = set(), [start]
        while pending:
            commit = pending.pop()
            if commit in seen or commit not in graph:
                continue
            seen.add(commit)
            pending.extend(graph[commit])
        reach[start] = seen
    return target in seen


def _live_ref(repo: Path, branch: str) -> str | None:
    ref = "refs/heads/" + branch
    answer = _git(repo, "for-each-ref", "--format=%(objectname) %(refname)", ref)
    if answer is None or answer[0] != 0:
        return _UNREADABLE
    for line in answer[1].decode(errors="replace").splitlines():
        sha, _, name = line.partition(" ")
        if name == ref:
            return sha if _HEX.fullmatch(sha) else _UNREADABLE
    # for-each-ref omits a broken (dangling symbolic) ref: that ref exists but
    # cannot be read, which is unknown, never absent.
    symbolic = _git(repo, "symbolic-ref", "-q", ref)
    if symbolic is None or symbolic[0] not in (0, 1):
        return _UNREADABLE
    return _UNREADABLE if symbolic[0] == 0 else None


def _non_symbolic_ref_sha(repo: Path, branch: str, memo: dict | None = None, *, fresh: bool = False) -> str | None:
    """The full object name ``refs/heads/<branch>`` stores directly; ``None`` if symbolic or unreadable.

    Mirrors ``landing_log._exact_supersession_hold``: a symbolic integration ref
    is refused (``symbolic-ref -q`` must exit ``1``), never followed. The value
    comes from a ``for-each-ref`` that also reports ``%(symref)``, so a ref that
    turns symbolic between the two probes still reads ``None`` (CAL-02). Read
    once per walk through ``memo``; ``fresh`` re-reads and records the newer
    observation.
    """
    key = ("non_symbolic_ref", branch)
    if memo is not None and not fresh and key in memo:
        return memo[key]
    ref = "refs/heads/" + branch
    found: str | None = None
    symbolic = _git(repo, "symbolic-ref", "-q", ref)
    if symbolic is not None and symbolic[0] == 1:
        answer = _git(repo, "for-each-ref", "--format=%(objectname)%00%(symref)%00%(refname)", ref)
        if answer is not None and answer[0] == 0:
            rows = [line.split("\0") for line in answer[1].decode(errors="replace").splitlines()]
            matched = [row for row in rows if len(row) == 3 and row[2] == ref]
            if len(matched) == 1 and not matched[0][1] and _HEX.fullmatch(matched[0][0]):
                found = matched[0][0]
    if memo is not None:
        memo[key] = found
    return found


def _batch_live_refs(repo: Path) -> tuple[dict[str, str], Path | None] | None:
    """Resolve all live refs/heads/* in one git call (CAL-02, ALG-02).

    Preserves fail-closed dangling symbolic ref detection: any branch absent
    from for-each-ref whose loose ref file exists under ``<git-common-dir>/refs/heads``
    falls back to :func:`_live_ref`.
    """
    answer = _git(repo, "for-each-ref", "--format=%(objectname) %(refname)", "refs/heads")
    if answer is None or answer[0] != 0:
        return None
    live_map: dict[str, str] = {}
    for line in answer[1].decode(errors="replace").splitlines():
        sha, _, name = line.partition(" ")
        if name.startswith("refs/heads/"):
            live_map[name] = sha if _HEX.fullmatch(sha) else _UNREADABLE
    common_ans = _git(repo, "rev-parse", "--git-common-dir")
    common_dir: Path | None = None
    if common_ans is not None and common_ans[0] == 0:
        raw_dir = common_ans[1].decode(errors="replace").strip()
        if raw_dir:
            cand = Path(raw_dir)
            common_dir = cand if cand.is_absolute() else (repo / cand).resolve()
    return live_map, common_dir


def _lookup_live_ref(
    repo: Path, branch: str, batch: tuple[dict[str, str], Path | None] | None
) -> str | None:
    if batch is None:
        return _live_ref(repo, branch)
    live_map, common_dir = batch
    ref = "refs/heads/" + branch
    found = live_map.get(ref)
    if found is not None:
        # for-each-ref lists only canonical, readable names, so a listed ref is
        # answered from the batch. Misspelled (``a//b``, ``a/../b``), dangling
        # and unlisted names still fall through to the per-branch read.
        return found
    if common_dir is not None and ".." not in branch.split("/"):
        try:
            if not os.path.lexists(common_dir / "refs" / "heads" / branch):
                return None
        except OSError:
            pass
    return _live_ref(repo, branch)


_GIT_FALSE = frozenset({b"false", b"no", b"off", b"0"})


def _storage_complete(repo: Path) -> bool:
    """Only complete local storage can prove a commit absent (CAL-02).

    A shallow clone, ``extensions.partialClone`` or any promisor remote
    (``remote.<name>.promisor``) may be missing objects it never fetched.
    """
    shallow = _git(repo, "rev-parse", "--is-shallow-repository")
    if shallow is None or shallow[0] != 0 or shallow[1].strip() != b"false":
        return False
    partial = _git(repo, "config", "--get", "extensions.partialClone")
    if partial is None or partial[0] != 1:
        return False
    promisor = _git(repo, "config", "--null", "--get-regexp", r"^remote\..*\.promisor$")
    if promisor is None or promisor[0] not in (0, 1):
        return False
    for entry in promisor[1].split(b"\0") if promisor[0] == 0 else ():
        if not entry:
            continue
        _, _, value = entry.partition(b"\n")
        # A bare key is boolean true; only an explicit false is not a promisor.
        if value.strip().lower() not in _GIT_FALSE:
            return False
    return True


def _replace_refs(repo: Path, memo: dict | None = None) -> frozenset[str] | None:
    """Replace-ref object names present in ``refs/replace/``; probed at most once per snapshot."""
    if memo is not None and "replace_refs" in memo:
        return memo["replace_refs"]
    answer = _git(repo, "for-each-ref", "--format=%(refname)", "refs/replace")
    if answer is None or answer[0] != 0:
        result = None
    else:
        result = frozenset(
            line.strip().removeprefix("refs/replace/")
            for line in answer[1].decode(errors="replace").splitlines()
            if line.strip().startswith("refs/replace/")
        )
    if memo is not None:
        memo["replace_refs"] = result
    return result


def _missing_state(repo: Path, sha: str, memo: dict | None = None) -> str:
    """Classify an object missing from raw storage: ``replaced``, ``absent``, or ``unreadable``."""
    replaced = _replace_refs(repo, memo)
    if replaced is None:
        return _UNREADABLE
    if sha in replaced:
        return _REPLACED
    if memo is None:
        complete = _storage_complete(repo)
    else:
        if "complete" not in memo:
            memo["complete"] = _storage_complete(repo)
        complete = memo["complete"]
    return _ABSENT if complete else _UNREADABLE


def _batch_commit_states(repo: Path, shas: set[str], memo: dict) -> None:
    """Type all candidate commit SHAs in one ``cat-file --batch-check`` call (PERF-06)."""
    states = memo.setdefault("states", {})
    pending = sorted(sha for sha in shas if sha not in states and _HEX.fullmatch(sha))
    if not pending:
        return
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "GIT_NO_REPLACE_OBJECTS": "1", "GIT_NO_LAZY_FETCH": "1",
           "GIT_GRAFT_FILE": os.devnull}
    env.pop("GIT_SHALLOW_FILE", None)
    payload = "\n".join(pending) + "\n"
    try:
        proc = subprocess.run(  # noqa: S603 - fixed git argv, no shell
            ["git", "--no-replace-objects", "-C", str(repo), "cat-file", "--batch-check=%(objecttype)"],  # noqa: S607
            input=payload, capture_output=True, text=True, timeout=_remaining(_GIT_TIMEOUT_S), env=env, check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise HoldWalkTimedOut() from exc
    except (OSError, subprocess.SubprocessError):
        for sha in pending:
            states[sha] = _UNREADABLE
        return
    if proc.returncode != 0:
        for sha in pending:
            states[sha] = _UNREADABLE
        return
    lines = proc.stdout.splitlines()
    if len(lines) != len(pending):
        for sha in pending:
            states[sha] = _UNREADABLE
        return
    for sha, line in zip(pending, lines, strict=True):
        kind = line.strip()
        if kind == "commit":
            states[sha] = "ok"
        elif kind.endswith("missing"):
            states[sha] = _missing_state(repo, sha, memo)
        else:
            states[sha] = _UNREADABLE


def _commit_state(repo: Path, sha: str, memo: dict | None = None) -> str:
    """``ok``, ``absent`` (proven missing from complete storage), ``replaced``, or ``unreadable``.

    ``memo`` (one per snapshot) reuses batch-checked states and probes storage
    completeness once, not once per absent object.
    """
    if memo is not None:
        cached = memo.get("states", {}).get(sha)
        if cached is not None:
            return cached
    answer = _git(repo, "cat-file", "-t", sha)
    if answer is None:
        state = _UNREADABLE
    elif answer[0] == 0:
        state = "ok" if answer[1].strip() == b"commit" else _UNREADABLE
    else:
        state = _missing_state(repo, sha, memo)
    if memo is not None:
        memo.setdefault("states", {})[sha] = state
    return state


def _changed(repo: Path, integration: str, tip: str) -> tuple[str, ...] | None:
    """Paths changed on ``merge-base(integration, tip)..tip``; ``None`` is unreadable.

    One ``git diff --merge-base`` answers the common case. It exits non-zero
    when there is no single merge base (unrelated or criss-cross histories) or
    the git is too old; only then the two-probe ``merge-base`` + ``diff`` path
    runs, which also stays ``None`` on a real git error (CAL-02).
    """
    if integration == tip:
        return ()
    diff = _git(repo, "diff", "--merge-base", "--name-only", "--no-renames", "-z", integration, tip, "--")
    if diff is None:
        return None
    if diff[0] == 0:
        return tuple(sorted({os.fsdecode(item) for item in diff[1].split(b"\0") if item}))
    base = _git(repo, "merge-base", integration, tip)
    if base is None or base[0] not in (0, 1):
        return None
    start = base[1].strip().decode() if base[0] == 0 else _EMPTY_TREE
    diff = _git(repo, "diff", "--name-only", "--no-renames", "-z", start, tip, "--")
    if diff is None or diff[0] != 0:
        return None
    return tuple(sorted({os.fsdecode(item) for item in diff[1].split(b"\0") if item}))


def _batch_integration_ancestors(repo: Path, integration: str, memo: dict, *,
                                 store_parents: bool = False) -> frozenset[str] | None:
    """Every ancestor of ``integration`` from one ``rev-list --parents``; ``None`` is unreadable.

    Only the walk's own integration call keeps the parent links
    (``store_parents``): other targets would pin a full-history dict in
    ``memo`` that nothing reads.
    """
    key = ("ancestors", integration)
    if key in memo:
        cached = memo[key]
        if not isinstance(cached, frozenset):
            return None
        if not store_parents or ("parents", integration) in memo:
            return cached
    if not _HEX.fullmatch(integration):
        memo[key] = None
        return None
    # One probe yields both the ancestor set and its parent links (the
    # in-memory ancestry graph): no extra git spawn for either.
    parents = _parent_lines(_git(repo, "rev-list", "--parents", f"{integration}^{{commit}}", "--"))
    if not parents:
        memo[key] = None
        return None
    ancestors = frozenset(parents)
    memo[key] = ancestors
    if store_parents:
        memo[("parents", integration)] = parents
    return ancestors


def _batch_changed(repo: Path, integration: str, tips: list[str], memo: dict) -> None:
    """Compute ``_changed(repo, integration, tip)`` once per unique unlanded tip."""
    pending = [tip for tip in dict.fromkeys(tips) if ("changed", integration, tip) not in memo]
    if not pending:
        return
    _remaining(_HOLD_WALK_BUDGET_S)
    if len(pending) == 1:
        tip = pending[0]
        memo[("changed", integration, tip)] = _changed(repo, integration, tip)
        return
    # Each concurrent admission has its own pool of Git subprocesses.
    workers = min(2 if has_at_most_8_gib() else _CHANGED_WORKERS, len(pending))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(copy_context().run, _changed, repo, integration, tip): tip
            for tip in pending
        }
        try:
            for future in as_completed(futures, timeout=max(0.0, _remaining(_HOLD_WALK_BUDGET_S))):
                _remaining(_HOLD_WALK_BUDGET_S)
                tip = futures[future]
                memo[("changed", integration, tip)] = future.result()
        except TimeoutError as exc:
            for future in futures:
                future.cancel()
            raise HoldWalkTimedOut() from exc
        except BaseException:
            for future in futures:
                future.cancel()
            raise


def _tip_facts(repo: Path, integration: str, tip: str, memo: dict | None = None) -> TipFacts:
    cache_key = ("tip_facts", integration, tip)
    if memo is not None and cache_key in memo:
        cached = memo[cache_key]
        if isinstance(cached, TipFacts):
            return cached
    state = _commit_state(repo, tip, memo)
    if state == _REPLACED:
        # A replace ref resolves an oid that does not exist in raw storage:
        # never report absent; treat as unlanded so missing incoming scope holds unknown.
        fact = TipFacts(tip, "ok", landed=False, paths=())
        if memo is not None:
            memo[cache_key] = fact
        return fact
    if state != "ok":
        fact = TipFacts(tip, state)
        if memo is not None:
            memo[cache_key] = fact
        return fact
    ancestors = memo.get(("ancestors", integration)) if memo is not None else None
    if isinstance(ancestors, frozenset):
        if tip in ancestors:
            fact = TipFacts(tip, "ok", landed=True)
            if memo is not None:
                memo[cache_key] = fact
            return fact
    else:
        answer = _git(repo, "merge-base", "--is-ancestor", tip, integration)
        if answer is None or answer[0] not in (0, 1):
            fact = TipFacts(tip, _UNREADABLE)
            if memo is not None:
                memo[cache_key] = fact
            return fact
        if answer[0] == 0:
            fact = TipFacts(tip, "ok", landed=True)
            if memo is not None:
                memo[cache_key] = fact
            return fact
    cached_paths = memo.get(("changed", integration, tip), _MISSING) if memo is not None else _MISSING
    paths = _changed(repo, integration, tip) if cached_paths is _MISSING else cached_paths
    fact = TipFacts(tip, _UNREADABLE) if paths is None else TipFacts(tip, "ok", landed=False, paths=paths)
    if memo is not None:
        memo[cache_key] = fact
    return fact


def _is_ancestor(repo: Path, older: str, newer: str) -> bool:
    answer = _git(repo, "merge-base", "--is-ancestor", older, newer)
    return answer is not None and answer[0] == 0


def _batch_supersession_candidates(
    repo: Path, integration: str, memo: dict
) -> dict[tuple[str, str], list[tuple[str, str, object]]]:
    """Index first-parent supersession tombstones once per integration SHA."""
    from . import landing_log as log

    key = ("supersession_index", integration)
    if key in memo:
        return memo[key]
    index: dict[tuple[str, str], list[tuple[str, str, object]]] = {}
    answer = _git(
        repo, "log", "--first-parent", "--fixed-strings",
        "--grep=superseded superseded_by_integration:",
        "--format=%H%x00%B%x1e", integration, "--",
    )
    # An unreadable scan proves nothing superseded; it is an empty index for
    # this walk only and never a cacheable fact (CAL-02).
    memo[("supersession_index_readable", integration)] = answer is not None and answer[0] == 0
    if answer is not None and answer[0] == 0:
        for record in answer[1].decode(errors="replace").split("\x1e"):
            commit, separator, message = record.lstrip("\n").partition("\x00")
            commit = commit.strip()
            if not separator or not _HEX.fullmatch(commit):
                continue
            entries = log.parse_tombstones(message)
            if not entries or any(not isinstance(entry, log.Tombstone) for entry in entries):
                continue
            by_branch: dict[str, list[log.Tombstone]] = {}
            for entry in entries:
                short_branch = _short(entry.branch)
                if short_branch is not None:
                    by_branch.setdefault(short_branch, []).append(entry)
            for short_branch, branch_entries in by_branch.items():
                if len(branch_entries) != 1:
                    continue
                (entry,) = branch_entries
                if (entry.disposition, entry.kind) == ("superseded", "superseded_by_integration"):
                    index.setdefault((short_branch, entry.tip), []).append((commit, message, entry))
    memo[key] = index
    return index


def _verify_supersession_candidate(
    repo: Path, branch: str, tip: str, commit: str, message: str, entry: object,
    integration: str, integration_branch: str, orchestrator_root: Path | None,
) -> bool:
    from . import landing_log as log

    deadline = _HOLD_DEADLINE.get()
    if any(line.startswith(log.KEY_SUPERSEDE_PLAN + ":") for line in (log._final_paragraph(message) or ())):
        refusal = log.reviewed_supersession_hold(
            repo, branch=branch, tip=tip, receipt=commit,
            integration_ref="refs/heads/" + integration_branch,
            deadline=deadline,
        )
        return refusal is None
    # lane_land records declaration-backed supersessions without an operator plan.
    # Verify against the snapshot's integration SHA and the raw object graph.
    token = log._EXACT_OBJECT_GRAPH.set(True)
    try:
        with log.tombstone_verification_deadline(deadline):
            verdict = log.verify_tombstone(
                orchestrator_root or repo, entry, main_ref=integration, current_tip=tip
            )
    finally:
        log._EXACT_OBJECT_GRAPH.reset(token)
    return verdict.verified


def _pinned_supersession(repo: Path, branch: str, tip: str, integration: str, integration_branch: str,
                         orchestrator_root: Path | None = None,
                         supersession_index: dict | None = None, *,
                         view: _FactCacheView | None = None, memo: dict | None = None) -> bool:
    """Recheck first-parent supersession authority for this exact branch and tip.

    With ``view`` (accelerated walk, complete storage) a candidate verified
    before for the same immutable object names is answered from the fact
    cache's verdict store; only positive verdicts are ever stored (CAL-02).
    """
    from . import landing_log as log

    if not _HEX.fullmatch(tip) or len(tip) != 40:
        return False
    if supersession_index is not None:
        memo_key = ("supersession_verdict", integration, integration_branch, branch, tip)
        if memo is not None and memo.get(memo_key) is True:
            return True
        verify_root = orchestrator_root or repo
        for commit, message, entry in supersession_index.get((branch, tip), ()):
            candidate = (verify_root, integration, integration_branch, branch, tip, commit)
            if view is not None and view.verified_supersession(repo, *candidate, memo=memo):
                verified = True
            elif view is not None:
                verified = view.verify_supersession(
                    repo, *candidate, message, entry,
                    lambda commit=commit, message=message, entry=entry: _verify_supersession_candidate(
                        repo, branch, tip, commit, message, entry, integration, integration_branch, orchestrator_root),
                    memo=memo)
            else:
                verified = _verify_supersession_candidate(
                    repo, branch, tip, commit, message, entry, integration, integration_branch, orchestrator_root)
            if verified:
                if memo is not None:
                    memo[memo_key] = True
                return True
            _remaining(_GIT_TIMEOUT_S)
        return False
    answer = _git(repo, "log", "--first-parent", "--fixed-strings",
                  f"--grep=@{tip} superseded superseded_by_integration:", "--format=%H%x00%B%x1e", integration, "--")
    if answer is None or answer[0] != 0:
        return False
    for record in answer[1].decode(errors="replace").split("\x1e"):
        commit, separator, message = record.lstrip("\n").partition("\x00")
        if not separator or not _HEX.fullmatch(commit.strip()):
            continue
        entries = log.parse_tombstones(message)
        pinned = [entry for entry in entries if isinstance(entry, log.Tombstone) and _short(entry.branch) == branch]
        if len(pinned) != 1 or any(not isinstance(entry, log.Tombstone) for entry in entries):
            continue
        (entry,) = pinned
        if (entry.tip, entry.disposition, entry.kind) != (tip, "superseded", "superseded_by_integration"):
            continue
        if _verify_supersession_candidate(
            repo, branch, tip, commit.strip(), message, entry, integration, integration_branch, orchestrator_root
        ):
            return True
        _remaining(_GIT_TIMEOUT_S)
    return False


def _ledger_rows(ledger: dict | None) -> dict | None:
    """The ledger's rows; ``None`` (unreadable, cannot prove a pass settled) unless authenticated.

    The ledger file is the ``{"data": {..., "rows": ...}, "sha256": ...}``
    envelope; a digest mismatch or a malformed shape is unreadable (CAL-02).
    """
    from .review_cycle_ledger import _digest, _encoded

    if ledger is None:
        return {}
    if "data" in ledger or "sha256" in ledger:
        data = ledger.get("data")
        if not isinstance(data, dict) or ledger.get("sha256") != _digest(_encoded(data)):
            return None
        rows = data.get("rows")
    else:
        rows = ledger.get("rows")  # legacy unenveloped shape
    return rows if isinstance(rows, dict) else None


# ---------------------------------------------------------------- registry/receipt/ledger reads (no lock)


def _retrying(read):
    """Bounded retry with jitter; persistent contention is typed, never a hold."""
    for attempt in range(_SNAPSHOT_ATTEMPTS):
        _remaining(_HOLD_WALK_BUDGET_S)
        try:
            return read()
        except SnapshotContended:
            if attempt + 1 == _SNAPSHOT_ATTEMPTS:
                raise
            time.sleep(_remaining(random.uniform(0.02, 0.1) * (attempt + 1)))  # noqa: S311 - retry jitter, not a secret
    raise SnapshotContended(SNAPSHOT_CONTENDED)  # pragma: no cover


def _registry(db_path: Path, query: ActiveLaneQuery | None = None,
              counts: dict | None = None, *,
              integration_candidate: str | None = None) -> tuple[list[dict], frozenset[str]]:
    """Lane rows and discard decisions: every row, or only ``query``'s active set.

    ``counts["archived"]`` (when given) receives the rows the active set left out.
    The integration lookup needs only possible registrations, without discard
    decisions. Never use those candidates as the holder snapshot.
    """
    lanes, discarded, archived = _registry_read(db_path, query, integration_candidate=integration_candidate)
    if counts is not None:
        counts["archived"] = archived
    return lanes, discarded


def _registry_read(
    db_path: Path, query: ActiveLaneQuery | None, *, integration_candidate: str | None = None,
) -> tuple[list[dict], frozenset[str], int]:
    """``(lanes, discarded, archived)`` from one read-only registry snapshot.

    With ``query`` only the active set is read (``fetch_active_lanes``) and
    ``archived`` counts the rows it left out. A selection over its row bound
    falls back to the full read rather than a truncated registry (SECD-05).
    """
    if not db_path.exists():
        return [], frozenset(), 0

    def read():
        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=_remaining(1.0))
        except sqlite3.OperationalError as exc:
            raise SnapshotContended(SNAPSHOT_CONTENDED) from exc

        deadline = _HOLD_DEADLINE.get()
        interrupted_by_deadline = False

        def stop_at_deadline() -> bool:
            nonlocal interrupted_by_deadline
            interrupted_by_deadline = deadline is not None and time.monotonic() >= deadline
            return interrupted_by_deadline

        def rows(sql: str, parameters: tuple[str, ...] = ()) -> Iterator[sqlite3.Row]:
            # SQLite lock waits have their own timeout, refreshed for each statement.
            conn.execute(f"PRAGMA busy_timeout={int(_remaining(1.0) * 1_000)}")
            cursor = conn.execute(sql, parameters)
            while True:
                _remaining(_HOLD_WALK_BUDGET_S)
                batch = cursor.fetchmany(256)
                if not batch:
                    return
                yield from batch

        try:
            conn.row_factory = sqlite3.Row
            if deadline is not None:
                conn.set_progress_handler(stop_at_deadline, 1_000)
            if query is not None:
                conn.execute("BEGIN")  # one snapshot for the selection, its row count and the decisions
            tables = {row[0] for row in rows("SELECT name FROM sqlite_master WHERE type='table'")}
            if integration_candidate is not None and "worktree_lanes" in tables:
                # _short_branch strips whitespace and an optional refs/heads/
                # prefix. Every match contains the literal name. Keep the
                # exact Python comparison at the caller, including aliases.
                candidates = [dict(row) for row in rows(
                    "SELECT task_ref, lane_id, branch, status, lane_kind "
                    "FROM worktree_lanes WHERE instr(branch, ?) > 0", (integration_candidate,))]
                _remaining(_HOLD_WALK_BUDGET_S)
                return candidates, frozenset(), 0
            lanes: list[dict] | None = None
            archived = 0
            if query is not None and "worktree_lanes" in tables:
                from .review_cycle_hold_cache import fetch_active_lanes

                try:
                    lanes = fetch_active_lanes(conn, query)
                except ValueError:
                    lanes = None
                if lanes is not None:
                    (total,) = next(rows("SELECT count(*) FROM worktree_lanes"))
                    archived = max(0, total - len(lanes))
            if lanes is None:
                lanes = ([dict(row) for row in rows(
                    "SELECT id, task_ref, lane_id, branch, status, lane_kind, branch_tip_sha, branch_tip_source, "
                    "worktree_path, notes "
                    "FROM worktree_lanes ORDER BY id")] if "worktree_lanes" in tables else [])
            discarded = (frozenset(row[0] for row in rows(
                "SELECT decision FROM decisions WHERE decision LIKE ?", (DISCARD_DECISION_PREFIX + "%",)))
                if "decisions" in tables else frozenset())
            _remaining(_HOLD_WALK_BUDGET_S)
        except sqlite3.OperationalError as exc:
            if interrupted_by_deadline and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT:
                raise HoldWalkTimedOut() from exc
            if "locked" in str(exc) or "busy" in str(exc):
                raise SnapshotContended(SNAPSHOT_CONTENDED) from exc
            raise
        else:
            return lanes, discarded, archived
        finally:
            if deadline is not None:
                conn.set_progress_handler(None, 0)
            conn.close()

    return _retrying(read)


def _json_file(path: Path) -> dict | None:
    def read():
        try:
            value = json.loads(path.read_bytes())
        except FileNotFoundError:
            return None
        except ValueError as exc:
            raise SnapshotContended(SNAPSHOT_CONTENDED) from exc
        return value if isinstance(value, dict) else None

    return _retrying(read)


def _receipts(directory: Path) -> tuple[list[tuple[str, dict]], list[tuple[str, str]]]:
    receipts, unreadable = [], []
    for path in sorted(directory.glob("*.json")) if directory.is_dir() else ():
        try:
            receipt = _json_file(path)
        except (SnapshotContended, OSError) as exc:
            cause = exc.__cause__ or exc
            unreadable.append((path.name, f"{type(cause).__name__}: {cause}"))
            continue
        if receipt is not None:
            receipts.append((path.name, receipt))
    return receipts, unreadable


def _manifest_roots(
    root: Path, task_ref: object, lane_id: object, *, cache: dict[str, dict | None] | None = None
) -> tuple[str, ...]:
    if not isinstance(task_ref, str) or not isinstance(lane_id, str) or "/" in task_ref or task_ref.startswith("."):
        return ()
    if cache is not None and task_ref in cache:
        manifest = cache[task_ref]
    else:
        try:
            manifest = json.loads((root / "config/lane-orchestration" / f"{task_ref}.json").read_text())
        except (OSError, ValueError):
            manifest = None
        if cache is not None:
            cache[task_ref] = manifest
    lanes = manifest.get("lanes") if isinstance(manifest, dict) else None
    lane = lanes.get(lane_id) if isinstance(lanes, dict) else None
    return _roots(lane.get("owned_paths")) if isinstance(lane, dict) else ()


def _binding_roots(row: dict) -> tuple[str, ...]:
    from .review_ratchet import task_subject_binding

    binding = task_subject_binding(row)
    return _roots(binding.get("owned_paths")) if isinstance(binding, dict) else ()


def _receipt_issuer(receipt: dict, *, allow_subject: bool = True) -> tuple[str | None, str | None, int | None]:
    for key in ("source_issuer", "managed_identity"):
        value = receipt.get(key)
        if isinstance(value, dict) and isinstance(value.get("task_ref"), str) and isinstance(value.get("lane_id"), str):
            row_id = value.get("row_id") if key == "source_issuer" else None
            if row_id is not None and (type(row_id) is not int or row_id < 1):
                return None, None, None
            return value["task_ref"], value["lane_id"], row_id
    stamp = receipt.get("source_task_subject") if allow_subject else None
    if isinstance(stamp, dict) and isinstance(stamp.get("task_ref"), str) and isinstance(stamp.get("lane_id"), str):
        return stamp["task_ref"], stamp["lane_id"], None
    return None, None, None


def _receipt_source_issuer(receipt: dict) -> tuple[str | None, str | None, int | None]:
    """The registry row that issued ``receipt``; ``(None, None, None)`` unless stamped and consistent.

    Only the issuer stamps (``source_issuer``, ``managed_identity``) count; the
    ``source_task_subject`` proof names the charged subject, never the issuer.
    Both stamps present but naming different ``(task_ref, lane_id)`` is unproven.
    """
    stamps = [receipt.get(key) for key in ("source_issuer", "managed_identity") if receipt.get(key) is not None]
    if any(not isinstance(stamp, dict) for stamp in stamps):
        return None, None, None
    if len({(stamp.get("task_ref"), stamp.get("lane_id")) for stamp in stamps}) > 1:
        return None, None, None
    return _receipt_issuer(receipt, allow_subject=False)


def _receipt_identity(receipt: dict, *, allow_subject: bool = True) -> tuple[str | None, str | None]:
    task_ref, lane_id, _ = _receipt_issuer(receipt, allow_subject=allow_subject)
    return task_ref, lane_id


def _holders(root: Path, lanes: list[dict], receipts: list[tuple[str, dict]], unreadable: list[tuple[str, str]],
             ledger_rows: dict | None, *, manifest_cache: dict[str, dict | None] | None = None) -> list[Holder]:
    if manifest_cache is None:
        manifest_cache = {}
    by_branch: dict[str, dict] = {}

    def entry(branch: str) -> dict:
        return by_branch.setdefault(branch, dict(lanes=[], receipts=[]))

    for row in lanes:
        branch = _short(row.get("branch"))
        if branch is None or row.get("lane_kind") == "review":
            continue
        entry(branch)["lanes"].append(row)
    for name, receipt in receipts:
        identity = receipt.get("identity") if isinstance(receipt.get("identity"), dict) else {}
        branch, head = _short(receipt.get("source_branch")), receipt.get("source_head")
        if branch is None or not isinstance(head, str) or identity.get("kind") == "analysis":
            continue
        entry(branch)["receipts"].append((name, receipt, identity))
    holders = []
    for branch, group in sorted(by_branch.items()):
        _remaining(_HOLD_WALK_BUDGET_S)
        rows = group["lanes"]

        def ledger_row(item):
            name, receipt, identity = item
            dispatch_id = identity.get("dispatch_id")
            if not isinstance(dispatch_id, str) or not dispatch_id or name != receipt_name(dispatch_id):
                return None
            row = (ledger_rows or {}).get(dispatch_id)
            if (not isinstance(row, dict) or row.get("decision") != "reserved"
                    or row.get("kind") not in ("implement", "gate")
                    or not isinstance(row.get("subject_branch"), str) or not row["subject_branch"]
                    or identity != {key: row.get(key) for key in ("dispatch_id", "subject_branch", "kind")}):
                return None
            decision = receipt.get("decision")
            original = decision.get("row") if isinstance(decision, dict) else None
            if isinstance(original, dict) and "issued_sequence" in original and (
                    row.get("issued_sequence") != original["issued_sequence"]):
                return None
            return row

        def sequence(item):
            _, _, identity = item
            row = ledger_row(item)
            issued = row.get("issued_sequence") if row is not None else None
            return (type(issued) is int, issued if type(issued) is int else -1, str(identity.get("dispatch_id")))

        latest = max(group["receipts"], key=sequence, default=None)
        unsettled = []
        for item in group["receipts"]:
            if item[1].get("state") != "transport_started":
                continue
            row = ledger_row(item)
            if row is None or not isinstance(row.get("completion"), dict) or not row["completion"]:
                unsettled.append(item)
        # A lane close or a later receipt cannot settle a pending transport.
        # The charged subject stamp can name a different lane from the issuer.
        current = max(unsettled, key=sequence, default=latest)
        identity = current[2] if current else {}
        issuers = {_receipt_issuer(item[1], allow_subject=False) for item in unsettled}
        if not unsettled and current is not None:
            issuers.add(_receipt_issuer(current[1]))
        task_ref, lane_id, row_id = next(iter(issuers)) if len(issuers) == 1 else (None, None, None)
        lane = None
        if task_ref is not None:
            lane = next((row for row in reversed(rows) if (row.get("task_ref"), row.get("lane_id")) == (task_ref, lane_id)
                         and (row_id is None or row.get("id") == row_id)), None)
        elif not unsettled and rows:
            lane = rows[-1]
            task_ref, lane_id = lane.get("task_ref"), lane.get("lane_id")
        roots = set()
        for row in rows:
            roots.update(
                _manifest_roots(root, row.get("task_ref"), row.get("lane_id"), cache=manifest_cache)
                or _binding_roots(row)
            )
        receipt_head = current[1]["source_head"] if current else None
        receipt_tips = {receipt["source_head"] for _, receipt, _ in group["receipts"]}
        receipt_tips.discard(receipt_head)
        source_issuers = {_receipt_issuer(receipt, allow_subject=False) for _, receipt, _ in group["receipts"]}
        receipt_issuers = issuers | source_issuers
        terminal_tip = None
        all_terminal = bool(rows) and all(row.get("status") in TERMINAL_LANE_STATUSES for row in rows)
        lane_tasks = tuple(sorted({row["task_ref"] if isinstance(row.get("task_ref"), str) else ""
                                   for row in rows}))
        terminal = rows[0] if len(rows) == 1 and all_terminal else None
        if all_terminal and len(rows) > 1:
            terminal_tip = _multi_row_terminal_tip(rows, source_issuers)
        if terminal is not None:
            recorded_tip = terminal.get("branch_tip_sha")
            terminal_identity = (terminal.get("task_ref"), terminal.get("lane_id"))
            # Legacy receipts can lack an issuer stamp. The registry can still
            # prove the final tip as long as no stamped receipt names another incarnation.
            issuer_matches = all(
                task is None or ((task, issuer_lane) == terminal_identity and issuer_row in (None, terminal["id"]))
                for task, issuer_lane, issuer_row in source_issuers
            )
            if (issuer_matches and terminal.get("branch_tip_source") in ("branch", "backfill")
                    and isinstance(recorded_tip, str) and _HEX.fullmatch(recorded_tip)):
                terminal_tip = recorded_tip
        holders.append(Holder(
            branch=branch, task_ref=task_ref, lane_id=lane_id, lane_status=lane.get("status") if lane else None,
            owned_roots=tuple(sorted(roots)),
            lane_tips=tuple(sorted({row["branch_tip_sha"] for row in rows
                                    if isinstance(row.get("branch_tip_sha"), str)
                                    and _HEX.fullmatch(row["branch_tip_sha"])})),
            lane_identities=tuple(sorted({(row["task_ref"], row["lane_id"]) for row in rows
                                          if isinstance(row.get("task_ref"), str) and isinstance(row.get("lane_id"), str)}
                                         | {(task, issuer_lane) for task, issuer_lane, _ in receipt_issuers
                                            if task and issuer_lane})),
            dispatch_id=identity.get("dispatch_id"),
            receipt=current[0] if current else None,
            subject=identity.get("subject_branch"),
            receipt_head=receipt_head,
            in_flight=bool(unsettled),
            other_receipt_tips=tuple(sorted(receipt_tips)),
            row_id=row_id,
            terminal_tip=terminal_tip,
            all_lanes_terminal=all_terminal,
            lane_tasks=lane_tasks,
        ))
    for name, error in unreadable:
        # A receipt we cannot decode may be the only record of a holder's tip.
        holders.append(Holder(branch="", task_ref=None, lane_id=None, lane_status=None, owned_roots=(),
                              lane_tips=(), lane_identities=(), dispatch_id=None, receipt=name, subject=None,
                              receipt_head=None, in_flight=False, unreadable=True, receipt_error=error))
    return holders


def _multi_row_terminal_tip(rows: list[dict], source_issuers: set) -> str | None:
    """The final tip several terminal rows of one task agree on; ``None`` unless proven.

    Every row must be terminal, carry an integer registry ``id`` and be
    registered for the same task. Every row that recorded any
    ``branch_tip_sha`` must have recorded it typed (``branch``/``backfill``
    source) as a full object name, and all of them the same one; the newest
    row (highest ``id``) must carry that agreed tip itself. Every stamped
    receipt issuer must name one of those terminal ``(task_ref, lane_id, id)``
    rows. An untyped, malformed or disagreeing recorded tip on any row, a
    newest incarnation without the agreed tip, a live row, or an issuer from
    another incarnation leaves the tip unproven, exactly like the single-row
    rule refuses an untyped tip (CAL-02).
    """
    if len(rows) < 2 or not all(row.get("status") in TERMINAL_LANE_STATUSES for row in rows):
        return None
    if not all(type(row.get("id")) is int for row in rows):
        return None
    tasks = {row.get("task_ref") for row in rows}
    if len(tasks) != 1:
        return None
    (task,) = tasks
    if not isinstance(task, str) or not task:
        return None
    tips = set()
    for row in rows:
        recorded = row.get("branch_tip_sha")
        if recorded is None or recorded == "":
            continue
        if (row.get("branch_tip_source") not in ("branch", "backfill") or not isinstance(recorded, str)
                or not _HEX.fullmatch(recorded)):
            return None
        tips.add(recorded)
    if len(tips) != 1:
        return None
    (tip,) = tips
    if max(rows, key=lambda row: row["id"]).get("branch_tip_sha") != tip:
        return None
    identities = {(row.get("task_ref"), row.get("lane_id"), row.get("id")) for row in rows}
    for issuer_task, issuer_lane, issuer_row in source_issuers:
        if issuer_task is None:
            continue  # a legacy unstamped receipt names no other incarnation
        if not any((issuer_task, issuer_lane) == (row_task, row_lane) and issuer_row in (None, row_id)
                   for row_task, row_lane, row_id in identities):
            return None
    return tip


def _terminal_settled_sources(holders: list[Holder]) -> frozenset[tuple[str, str]]:
    """``(task_ref, branch)`` for every holder settled and terminal for exactly one task (accounting only)."""
    settled = set()
    for holder in holders:
        if (holder.unreadable or holder.in_flight or not holder.all_lanes_terminal or not holder.branch
                or len(holder.lane_tasks) != 1 or not holder.lane_tasks[0]):
            continue
        settled.add((holder.lane_tasks[0], holder.branch))
    return frozenset(settled)


def _same_terminal_subject(incoming: Incoming, holder: Holder) -> bool:
    subject = _short(incoming.subject_branch)
    return bool(subject and subject in (_short(holder.branch), _short(holder.subject))
                and holder.lane_status in TERMINAL_LANE_STATUSES and not holder.in_flight)


def _is_self(incoming: Incoming, holder: Holder, *, subject_tips_ancestral: bool = False) -> bool:
    branch = _short(holder.branch)
    same_branch = bool(branch and branch == _short(incoming.branch))
    same_lane = bool(incoming.task_ref and incoming.lane_id
                     and (holder.task_ref, holder.lane_id) == (incoming.task_ref, incoming.lane_id))
    # An in-flight pass requires the exact issuer identity. Its subject name
    # alone can be shared by distinct lanes with overlapping work.
    if holder.in_flight:
        return (same_branch and same_lane
                and (holder.row_id is None or incoming.row_id is None or holder.row_id == incoming.row_id))
    return same_branch or same_lane or (subject_tips_ancestral and _same_terminal_subject(incoming, holder))


def _subject_tips_ancestral(repo: Path, holder: Holder, live: str | None, incoming_tip: str) -> bool:
    recorded = set(holder.recorded_tips)
    if not recorded:
        return False
    # A branch moved since close can still hold. Include its live tip when present.
    if live is not None:
        recorded.add(live)
    return all(_HEX.fullmatch(tip) and _is_ancestor(repo, tip, incoming_tip) for tip in sorted(recorded))


def _rev_count(repo: Path, spec: str) -> int | None:
    answer = _git(repo, "rev-list", "--count", spec, "--")
    if answer is None or answer[0] != 0:
        return None
    try:
        return int(answer[1].strip())
    except ValueError:
        return None


def _ancestry(repo: Path, older: str, newer: str) -> bool | None:
    answer = _git(repo, "merge-base", "--is-ancestor", older, newer)
    if answer is None or answer[0] not in (0, 1):
        return None
    return answer[0] == 0


def _stamped_roots(receipt: dict) -> tuple[str, ...]:
    stamp = receipt.get("source_task_subject")
    if not isinstance(stamp, dict):
        return ()
    return tuple(sorted(set(_roots(stamp.get("owned_paths"))) | set(_roots(stamp.get("changed_files")))))


def retained_subject_for(repo: Path, incoming: Incoming, incoming_tip: str | None,
                         receipts: list[tuple[str, dict]], incoming_paths: tuple[str, ...] | None, *,
                         integration: str | None = None, incoming_tasks: tuple[str, ...] = (),
                         released_sources: dict[str, str] | None = None,
                         memo: dict | None = None) -> Lineage:
    """Round accounting follows git subject lineage (decision 48657). Pure git plus a receipt read.

    Candidates are the review-cycle receipts whose source head is an ancestor of
    the incoming tip, plus the incoming branch's own receipts (direct match,
    HG01-F2). The nearest by merge-base distance (``git rev-list --count
    head...tip``) charges its subject's round account; equally near receipts
    naming several subjects are ambiguous; none charges the incoming subject.
    A new registry row or a re-registered lane therefore never restarts at
    round one while its tip still descends from a charged source.

    An authenticated incoming task (``proof_base``) does not continue a
    foreign-subject receipt that is settled upstream history: one strictly
    below the base the task was cut from, or one at that base whose stamped
    scope is disjoint from the task's authorized scope and its diff. Without
    that proof, a foreign receipt from outside the incoming task is settled
    history if its head is strictly behind integration. At the integration tip,
    only an unbound branch can shed a stamped foreign receipt (#56). Unlanded
    reviewed heads keep their lineage (decision 48657).

    The incoming branch's own receipt whose ``source_head`` is not a SHA is
    unreadable lineage, never skipped (CAL-02). Ancestry and distance are
    probed once per distinct head (``memo``). Runs before any lock (CON-21);
    never a hold input (rule R5): ``holder_blocks`` uses its own tip proof.

    Probe cost stays O(1) in the receipt history (PERF-06): ancestry and
    distance come from the walk's batched parent links (``_AncestryGraph``),
    seeded once with the unlanded regions above the incoming tip, the released
    final tips and the readable own heads. A released-source receipt whose
    ancestry those links cannot answer meets the in-memory ``proof_base`` and
    integration exclusions before any serial ``merge-base``. Every remaining
    serial git probe is counted in ``Lineage.git_fallbacks``. The reference
    walk (``memo[_REFERENCE_PROBES]``) keeps one git probe per question.
    """
    calls = dict.fromkeys(_LINEAGE_GIT_KINDS, 0)
    lineage = _retained_subject_lineage(repo, incoming, incoming_tip, receipts, incoming_paths,
                                        integration=integration, incoming_tasks=incoming_tasks,
                                        released_sources=released_sources, memo=memo, calls=calls)
    return replace(lineage, git_fallbacks=calls)


#: ``Lineage.git_fallbacks`` keys (see there).
_LINEAGE_GIT_KINDS = ("merge_base", "rev_list_count", "commit_state", "batched")
#: Memo flag of the reference walk (``accelerate=False``): per-question git probes, no in-memory graph.
_REFERENCE_PROBES = "reference_probes"


def _retained_subject_lineage(repo: Path, incoming: Incoming, incoming_tip: str | None,
                              receipts: list[tuple[str, dict]], incoming_paths: tuple[str, ...] | None, *,
                              integration: str | None, incoming_tasks: tuple[str, ...],
                              released_sources: dict[str, str] | None, memo: dict | None,
                              calls: dict[str, int]) -> Lineage:
    """:func:`retained_subject_for`, counting every git subprocess it spawns into ``calls``."""
    tasks = tuple(sorted(set(incoming_tasks)))
    if incoming_tip is None:
        return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks)
    memo = {} if memo is None else memo
    probes: dict = memo.setdefault("lineage", {})
    reference = memo.get(_REFERENCE_PROBES) is True
    landed_target = integration if integration is not None and _HEX.fullmatch(integration) else None
    released_tips = sorted({tip for tip in (released_sources or {}).values()
                            if isinstance(tip, str) and _HEX.fullmatch(tip)})
    own_heads = sorted({receipt["source_head"] for _, receipt in receipts
                        if incoming.branch and _short(receipt.get("source_branch")) == incoming.branch
                        and isinstance(receipt.get("source_head"), str) and _HEX.fullmatch(receipt["source_head"])})

    def probe(key: tuple, run):
        if key not in probes:
            probes[key] = run()
        return probes[key]

    def commit_state(head: str) -> str:
        if head not in memo.get("states", {}):
            calls["commit_state"] += 1
        return _commit_state(repo, head, memo)

    def ancestors_of(target: str, *, store: bool = False) -> frozenset[str] | None:
        cached = memo.get(("ancestors", target), _MISSING)
        if cached is _MISSING or (store and isinstance(cached, frozenset) and ("parents", target) not in memo):
            calls["batched"] += 1
        return _batch_integration_ancestors(repo, target, memo, store_parents=store)

    def _is_ancestor_batched(head: str, target: str, head_state: str | None) -> bool | None:
        key = ("ancestry", head, target)
        if key in probes:
            return probes[key]
        if head_state == "ok":
            # The walk's integration keeps its parent links: the in-memory graph reuses them.
            target_anc = ancestors_of(target, store=target == landed_target)
            if isinstance(target_anc, frozenset):
                result = head in target_anc
                probes[key] = result
                return result
        calls["merge_base"] += 1
        result = _ancestry(repo, head, target)
        probes[key] = result
        return result

    graph_box: list[_AncestryGraph | None] = []

    def ancestry_graph() -> _AncestryGraph | None:
        """The walk's parent links, seeded once (one batched probe) with every root lineage asks about."""
        if graph_box:
            return graph_box[0]
        graph = None
        if not reference and landed_target is not None:
            graph = memo.get(("ancestry_graph", landed_target))
            if not isinstance(graph, _AncestryGraph):
                ancestors_of(landed_target, store=True)
                parents = memo.get(("parents", landed_target))
                graph = _AncestryGraph(parents, None) if isinstance(parents, dict) else None
                if graph is not None:
                    memo[("ancestry_graph", landed_target)] = graph
        if graph is not None:
            states = memo.get("states", {})
            untyped = {tip for tip in released_tips if tip not in states}
            if untyped:
                calls["batched"] += 1
                _batch_commit_states(repo, untyped, memo)
                states = memo.get("states", {})
            # Only readable commits: one absent root would make the whole batch unreadable.
            roots = {tip for tip in (*released_tips, *own_heads) if states.get(tip) == "ok"}
            if states.get(incoming_tip) in (None, "ok"):
                roots.add(incoming_tip)
            roots = {root for root in roots if not graph.covers(root)}
            region = None
            if roots:
                calls["batched"] += 1
                region = _unlanded_graph(repo, roots, landed_target)
                if region is None and incoming_tip in roots and len(roots) > 1:
                    # An unreadable incoming tip must not cost the released tips their in-memory answer.
                    calls["batched"] += 1
                    region = _unlanded_graph(repo, roots - {incoming_tip}, landed_target)
            if region is not None:
                graph.seed(region)
        graph_box.append(graph)
        return graph

    def released_in_memory(head: str, released_tip: str) -> bool | None:
        """``head`` is an ancestor of the released final tip, from parent links only; ``None``: ask git."""
        if head == released_tip:
            return True
        key = ("ancestry", head, released_tip)
        if key in probes:
            return probes[key]
        graph = ancestry_graph()  # also types every released tip, in one batch
        states = memo.get("states", {})
        # Only readable commits: an absent head is unknown to git, never "not an ancestor".
        if (graph is None or states.get(released_tip) != "ok"
                or not (states.get(head) == "ok" or graph.covers(head))):
            return None
        result = graph.is_ancestor(head, released_tip)
        if result is not None:
            probes[key] = result
        return result

    def released_by_git(head: str, released_tip: str) -> bool:
        key = ("ancestry", head, released_tip)
        if key not in probes:
            calls["merge_base"] += 1
            probes[key] = _ancestry(repo, head, released_tip)
        return probes[key] is True

    def distance_to_tip(head: str) -> int | None:
        """``git rev-list --count head...incoming_tip``: from parent links when covered, else one git probe."""
        key = ("distance", head, incoming_tip)
        if key in probes:
            return probes[key]
        result = 0 if head == incoming_tip else None
        if result is None and not reference:
            graph = ancestry_graph()
            result = graph.symmetric_distance(head, incoming_tip) if graph is not None else None
        if result is None:
            calls["rev_list_count"] += 1
            result = _rev_count(repo, f"{head}...{incoming_tip}")
        probes[key] = result
        return result

    proven = incoming.proof_base is not None and _HEX.fullmatch(incoming.proof_base) is not None
    bound_tasks = {*tasks, incoming.task_ref} - {None}
    unbound = not bound_tasks and incoming.subject_branch is None and incoming.proof_subject is None
    scope = None
    if proven and incoming.proof_roots is not None and incoming_paths is not None:
        scope = set(incoming.proof_roots) | set(incoming_paths)
    expected = _short(incoming.proof_subject) or _short(incoming.subject_branch) or incoming.branch
    nearest: list[tuple[int, str, dict]] = []
    excluded = []
    unreadable_own: list[dict] = []
    for name, receipt in receipts:
        _remaining(_HOLD_WALK_BUDGET_S)
        identity = receipt.get("identity") if isinstance(receipt.get("identity"), dict) else {}
        head, subject = receipt.get("source_head"), _short(identity.get("subject_branch"))
        own = bool(incoming.branch) and _short(receipt.get("source_branch")) == incoming.branch
        if identity.get("kind") == "analysis":
            continue
        if not isinstance(head, str) or not _HEX.fullmatch(head):
            if own and "source_head" in receipt:
                # The incoming branch's own record names no readable head: its
                # lineage is unknown unless a readable receipt already proves the
                # exact same authenticated subject (CAL-02).
                unreadable_own.append(dict(receipt=name, dispatch_id=identity.get("dispatch_id"), subject=subject,
                                           source_branch=receipt.get("source_branch"), source_head=head,
                                           has_source_task_subject=receipt.get("source_task_subject") is not None,
                                           predicates_tried=["direct_match"]))
            continue
        if not subject:
            continue
        pre_state = memo.get("states", {}).get(head)
        if pre_state is not None:
            if pre_state == _ABSENT:
                if not own:
                    continue  # a vanished foreign head cannot be an ancestor of a readable tip (PERF-06: skip merge-base)
                return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks,
                               receipts=(dict(receipt=name, subject=subject, source_head=head),))
            if pre_state != "ok":
                return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks,
                               receipts=(dict(receipt=name, subject=subject, source_head=head),))
        ancestor = _is_ancestor_batched(head, incoming_tip, pre_state)
        if ancestor is None:
            if pre_state is None:
                state = probe(("state", head), lambda head=head: commit_state(head))
                if state == _ABSENT and not own:
                    continue
            return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks,
                           receipts=(dict(receipt=name, subject=subject, source_head=head),))
        if not ancestor and not own:
            continue
        if not ancestor and own and pre_state is None:
            state = probe(("state", head), lambda head=head: commit_state(head))
            if state != "ok":
                return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks,
                               receipts=(dict(receipt=name, subject=subject, source_head=head),))
        issuer_task, issuer_lane, issuer_row = _receipt_source_issuer(receipt)
        row = dict(receipt=name, dispatch_id=identity.get("dispatch_id"), subject=subject,
                   source_branch=receipt.get("source_branch"), source_head=head,
                   has_source_task_subject=receipt.get("source_task_subject") is not None,
                   source_task_ref=issuer_task, source_lane_id=issuer_lane, source_lane_row_id=issuer_row,
                   predicates_tried=["retained_subject_for"])
        receipt_task = _receipt_identity(receipt)[0]
        released_tip = (released_sources or {}).get(_short(receipt.get("source_branch")) or "")
        released: bool | None = False
        if (released_tip is not None and subject != expected and not own
                and (proven or bound_tasks) and receipt_task not in bound_tasks):
            released = released_in_memory(head, released_tip)
            if released is None and reference:
                released = released_by_git(head, released_tip)
            if released is True:
                # A time-of-source scope stamp is unnecessary once the foreign
                # lane's final tip and this receipt's ancestry have been resolved.
                excluded.append(dict(row, excluded="released_source_tip"))
                continue
        # ``None``: only a serial git probe can still release this receipt. The
        # in-memory exclusions below run first; git is asked only when they keep
        # the receipt, or before they would refuse the whole lineage (PERF-06).
        deferred = released is None and released_tip is not None

        def released_late(head: str = head, released_tip: str | None = released_tip,
                          deferred: bool = deferred) -> bool:
            return deferred and released_tip is not None and released_by_git(head, released_tip)

        if proven and subject != expected and not own:
            upstream = head == incoming.proof_base or _is_ancestor_batched(head, incoming.proof_base, pre_state)
            if upstream is None:
                if released_late():
                    excluded.append(dict(row, excluded="released_source_tip"))
                    continue
                return Lineage("unknown", reason="subject_lineage_unreadable", receipts=(row,), incoming_tasks=tasks)
            if upstream and head != incoming.proof_base:
                excluded.append(dict(row, excluded="upstream_of_task_base"))
                continue
            if upstream and scope is not None and not _overlap(set(_stamped_roots(receipt)), scope):
                excluded.append(dict(row, excluded="scope_disjoint_at_task_base"))
                continue
            if (not upstream and integration is not None and _HEX.fullmatch(integration) is not None
                    and scope is not None and not _overlap(set(_stamped_roots(receipt)), scope)):
                landed = _is_ancestor_batched(head, integration, pre_state)
                if landed is None:
                    if released_late():
                        excluded.append(dict(row, excluded="released_source_tip"))
                        continue
                    return Lineage("unknown", reason="subject_lineage_unreadable", receipts=(row,),
                                   incoming_tasks=tasks)
                if landed:
                    excluded.append(dict(row, excluded="landed_on_integration"))
                    continue
        if (not proven and subject != expected and not own and receipt_task not in bound_tasks
                and integration is not None and _HEX.fullmatch(integration) is not None
                and (head != integration or (unbound and isinstance(receipt.get("source_task_subject"), dict)))):
            landed = _is_ancestor_batched(head, integration, pre_state)
            if landed is None:
                if released_late():
                    excluded.append(dict(row, excluded="released_source_tip"))
                    continue
                return Lineage("unknown", reason="subject_lineage_unreadable", receipts=(row,), incoming_tasks=tasks)
            if landed is True:
                excluded.append(dict(row, excluded="landed_on_integration"))
                continue
        if released_late():
            excluded.append(dict(row, excluded="released_source_tip"))
            continue
        distance = distance_to_tip(head)
        if distance is None:
            return Lineage("unknown", reason="subject_lineage_unreadable", receipts=(row,), incoming_tasks=tasks)
        nearest.append((distance, name, dict(row, distance=distance), receipt_task))
    if not nearest:
        if unreadable_own:
            return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks,
                           receipts=tuple(unreadable_own))
        return Lineage("incoming", expected, excluded=tuple(excluded), incoming_tasks=tasks)
    best = min(item[0] for item in nearest)
    chosen = [item for item in sorted(nearest, key=lambda item: item[1]) if item[0] == best]
    rows = tuple(item[2] for item in chosen)
    charged = tuple(item[3] for item in chosen)
    subjects = {row["subject"] for row in rows}
    if len(subjects) > 1:
        return Lineage("ambiguous", None, best, rows, tuple(excluded), "subject_lineage_ambiguous", tasks, charged)
    chosen_subject = subjects.pop()
    if unreadable_own and not (proven and chosen_subject == _short(incoming.proof_subject)
                               and all(row.get("subject") == chosen_subject for row in unreadable_own)):
        return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks,
                       receipts=tuple(unreadable_own))
    return Lineage("retained", chosen_subject, best, rows, tuple(excluded), incoming_tasks=tasks,
                   charged_tasks=charged)


def _declared_replacements(root: Path, branch: str, registered: list[dict]) -> frozenset[tuple[str, str]]:
    from .review_ratchet import _manifest_lane

    if len(registered) != 1:
        return frozenset()
    task, lane = registered[0]["task_ref"], registered[0]["lane_id"]
    located = _manifest_lane(root, task, lane)
    if located is None or _short(located[1].get("branch")) != branch:
        return frozenset()
    predecessors = located[1].get("supersedes")
    return (frozenset((task, predecessor) for predecessor in predecessors if isinstance(predecessor, str))
            if isinstance(predecessors, list) else frozenset())


_PROCESS_FACT_CACHE: BoundedShaFactCache | None = None
_PROCESS_FACT_CACHE_LOCK = threading.Lock()


def _process_fact_cache() -> BoundedShaFactCache:
    """The process-memory SHA fact cache shared by every accelerated walk (bounded, PERF-04)."""
    global _PROCESS_FACT_CACHE  # noqa: PLW0603 - one lazily built process-wide cache, guarded by its lock
    with _PROCESS_FACT_CACHE_LOCK:
        if _PROCESS_FACT_CACHE is None:
            from .review_cycle_hold_cache import BoundedShaFactCache

            _PROCESS_FACT_CACHE = BoundedShaFactCache()
        return _PROCESS_FACT_CACHE


class _SupersessionVerdicts:
    """Bounded LRU of positively verified supersession candidates for one fact cache (PERF-04).

    ``verdicts`` maps ``(store, verify_root, integration_sha, integration_branch,
    branch, tip_sha, candidate_sha)`` to its mutable dependency: ``None`` when
    the verdict is a pure function of those object names, ``_OPERATOR_PLAN``
    for an operator-reviewed plan whose integration ref must still be
    non-symbolic and name ``integration_sha`` on every hit, else ``(task_ref,
    manifest_digest)`` for a landing declaration that must still read the same
    on every hit. ``successors`` maps a carrier commit to its parsed landing
    identity (an immutable object read). A negative or unreadable verification
    is never stored (CAL-02).
    """

    def __init__(self, max_entries: int = 4096) -> None:
        self._max = max_entries
        self._lock = threading.Lock()
        self.verdicts: OrderedDict[tuple, tuple[str, ...] | None] = OrderedDict()
        self.successors: OrderedDict[tuple, object] = OrderedDict()
        self.hits = self.misses = 0

    def get(self, table: OrderedDict, key: tuple) -> object:
        with self._lock:
            if key not in table:
                return _MISSING
            table.move_to_end(key)
            return table[key]

    def put(self, table: OrderedDict, key: tuple, value: object) -> None:
        with self._lock:
            table[key] = value
            table.move_to_end(key)
            while len(table) > self._max:
                table.popitem(last=False)

    def discard(self, key: tuple) -> None:
        with self._lock:
            self.verdicts.pop(key, None)

    def counted(self, hit: bool) -> bool:
        with self._lock:
            if hit:
                self.hits += 1
            else:
                self.misses += 1
        return hit

    def stats(self) -> dict[str, int]:
        with self._lock:
            return dict(hits=self.hits, misses=self.misses, verdict_entries=len(self.verdicts),
                        successor_entries=len(self.successors))


#: Verdict dependency of an operator-reviewed plan: the live integration ref
#: (non-symbolic, naming the keyed integration SHA), re-read on every hit.
_OPERATOR_PLAN = ("operator_plan",)

_SUPERSESSION_VERDICTS: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()
_SUPERSESSION_VERDICTS_LOCK = threading.Lock()


def _supersession_verdicts(cache: BoundedShaFactCache) -> _SupersessionVerdicts:
    """The verdict store owned by ``cache``: it lives and dies with that fact cache."""
    with _SUPERSESSION_VERDICTS_LOCK:
        store = _SUPERSESSION_VERDICTS.get(cache)
        if store is None:
            store = _SUPERSESSION_VERDICTS[cache] = _SupersessionVerdicts()
        return store


def _manifest_digest(root: Path, task_ref: str) -> str | None:
    """Digest of the declaration manifest the landing-declaration check reads; ``None`` if unreadable."""
    from . import lane_supersede_auth as auth

    manifest = auth.read_declaration_manifest(root, task_ref, deadline=time.monotonic() + _remaining(_GIT_TIMEOUT_S))
    if not isinstance(manifest, dict):
        return None
    try:
        encoded = json.dumps(manifest, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError):
        return None
    return hashlib.sha256(encoded.encode()).hexdigest()


class _FactCacheView:
    """One walk's view of the SHA fact cache for one object store.

    Only built over complete, unshallow storage with a resolved common dir, so
    every stored value is a pure function of its full object names (SECD-05,
    DATA-14). Unreadable answers are never stored (CAL-02). Hits and misses are
    counted on this walk's timer, independent of concurrent walks.
    """

    def __init__(self, cache: BoundedShaFactCache, identity: str, timer: HoldWalkPhaseTimer) -> None:
        self.cache, self.identity, self.timer = cache, identity, timer
        self.verdicts = _supersession_verdicts(cache)

    def _verdict_key(self, verify_root: Path, integration: str, integration_branch: str, branch: str, tip: str,
                     commit: str) -> tuple | None:
        if not (_HEX.fullmatch(integration) and _HEX.fullmatch(tip) and _HEX.fullmatch(commit)
                and isinstance(branch, str) and branch and isinstance(integration_branch, str) and integration_branch):
            return None  # only full object names key a verdict, never a movable name
        return (self.identity, str(verify_root), integration, integration_branch, branch, tip, commit)

    def verified_supersession(self, repo: Path, verify_root: Path, integration: str, integration_branch: str,
                              branch: str, tip: str, commit: str, memo: dict | None = None) -> bool:
        """Whether this exact candidate was verified before and its mutable dependency still reads the same.

        An operator-plan hit re-reads the integration ref (once per walk via
        ``memo``): a moved, symbolic, or unreadable ref discards the verdict so
        the fresh verifier decides, fail-closed (CAL-02, SECD-05).
        """
        key = self._verdict_key(verify_root, integration, integration_branch, branch, tip, commit)
        if key is None:
            return False
        dependency = self.verdicts.get(self.verdicts.verdicts, key)
        if dependency == _OPERATOR_PLAN:
            if _non_symbolic_ref_sha(repo, integration_branch, memo) != integration:
                self.verdicts.discard(key)  # the reviewed integration ref changed: verify again
                dependency = _MISSING
        elif dependency is not _MISSING and dependency is not None and _manifest_digest(
                verify_root, dependency[0]) != dependency[1]:
            self.verdicts.discard(key)  # the declaration changed: verify again
            dependency = _MISSING
        hit = self.verdicts.counted(dependency is not _MISSING)
        self.timer.count("cache_hits" if hit else "cache_misses")
        return hit

    def _carrier_successor(self, verify_root: Path, entry: object) -> object:
        """The carrier's landing identity (``_MISSING``: unreadable, so nothing is stored)."""
        from . import landing_log as log

        carrier = getattr(entry, "ref", None)
        if not isinstance(carrier, str) or not _HEX.fullmatch(carrier):
            return _MISSING
        key = (self.identity, str(verify_root), carrier)
        found = self.verdicts.get(self.verdicts.successors, key)
        if found is not _MISSING:
            return found
        token = log._EXACT_OBJECT_GRAPH.set(True)
        try:
            message, error = log._read_commit_message(verify_root, carrier, _remaining(_GIT_TIMEOUT_S))
        finally:
            log._EXACT_OBJECT_GRAPH.reset(token)
        if error or message is None:
            return _MISSING
        successor = log._carrier_successor(message)
        self.verdicts.put(self.verdicts.successors, key, successor)
        return successor

    def verify_supersession(self, repo: Path, verify_root: Path, integration: str, integration_branch: str,
                            branch: str, tip: str, commit: str, message: str, entry: object, verify,
                            memo: dict | None = None) -> bool:
        """Run ``verify`` and store a positive verdict only with every input it read pinned.

        An operator-plan candidate reads the integration ref: it is stored only
        if that ref is still non-symbolic and names ``integration`` afterwards
        (a fresh read, recorded in ``memo`` for this walk's later hits). A landing-declaration
        carrier reads its task manifest: the manifest digest must match before
        and after the verification, and is re-read on every hit.
        """
        from . import landing_log as log

        key = self._verdict_key(verify_root, integration, integration_branch, branch, tip, commit)
        if key is None:
            return verify()
        final = log._final_paragraph(message) or ()
        if any(line.startswith(log.KEY_SUPERSEDE_PLAN + ":") for line in final):
            verified = verify()
            if verified and _non_symbolic_ref_sha(repo, integration_branch, memo, fresh=True) == integration:
                self.verdicts.put(self.verdicts.verdicts, key, _OPERATOR_PLAN)
            return verified
        successor = self._carrier_successor(verify_root, entry)
        if successor is _MISSING:
            return verify()
        if isinstance(successor, tuple):
            task_ref = successor[0]
            before = _manifest_digest(verify_root, task_ref)
            verified = verify()
            if verified and before is not None and _manifest_digest(verify_root, task_ref) == before:
                self.verdicts.put(self.verdicts.verdicts, key, (task_ref, before))
            return verified
        verified = verify()
        if verified:
            self.verdicts.put(self.verdicts.verdicts, key, None)
        return verified

    def _counted(self, value: object) -> object:
        self.timer.count("cache_misses" if value is None else "cache_hits")
        return value

    def diff(self, repo: Path, integration: str, tip: str) -> tuple[str, ...] | None:
        paths = self._counted(self.cache.get_diff_paths(self.identity, integration, tip))
        if paths is None:
            paths = _changed(repo, integration, tip)
            self.cache.put_diff_paths(self.identity, integration, tip, paths)
        return paths

    def load_diff(self, integration: str, tip: str, memo: dict) -> bool:
        paths = self._counted(self.cache.get_diff_paths(self.identity, integration, tip))
        if paths is None:
            return False
        memo[("changed", integration, tip)] = paths
        return True

    def store_diff(self, integration: str, tip: str, memo: dict) -> None:
        self.cache.put_diff_paths(self.identity, integration, tip, memo.get(("changed", integration, tip)))

    def tombstones(self, repo: Path, integration: str, memo: dict) -> dict:
        key = ("supersession_index", integration)
        if key in memo:
            return memo[key]
        index = self._counted(self.cache.get_tombstone_index(self.identity, integration))
        if index is not None:
            memo[key] = index
            return index
        index = _batch_supersession_candidates(repo, integration, memo)
        if memo.get(("supersession_index_readable", integration)) is True:
            self.cache.put_tombstone_index(self.identity, integration, index)
        return index


def _integration_sha(repo: Path, branch: str) -> str | None:
    answer = _git(repo, "rev-parse", "--verify", "--quiet", f"refs/heads/{branch}^{{commit}}")
    integration = answer[1].decode().strip() if answer is not None and answer[0] == 0 else None
    return integration if integration is not None and _HEX.fullmatch(integration) else None


def _review_lane(repo: Path, lanes: list[dict], incoming: Incoming, tip: str, integration: str) -> dict | None:
    rows = [row for row in lanes if _short(row.get("branch")) == incoming.branch]
    if len(rows) != 1:
        return None
    row = rows[0]
    if (row.get("lane_kind") != "review" or row.get("status") not in LIVE_LANE_STATUSES
            or not row.get("task_ref") or (incoming.task_ref is not None and incoming.task_ref != row["task_ref"])
            or (incoming.lane_id is not None and incoming.lane_id != row.get("lane_id"))
            or (incoming.row_id is not None and incoming.row_id != row.get("id"))):
        return None
    try:
        notes = json.loads(row.get("notes") or "")
    except (ValueError, TypeError):
        return None
    if not isinstance(notes, dict):
        return None
    # A payload pin can narrow a registration. Only the host record
    # authorizes the task, lane and worktree, including payload-free reviews.
    if "review_subject" in notes:
        subject = notes["review_subject"]
        if (not isinstance(subject, dict) or subject.get("tip_ref") != tip
                or subject.get("base_ref") != integration):
            return None

    from .review_ratchet import _same_worktree, _scope_record

    binding = notes.get("task_subject")
    if (not isinstance(binding, dict) or not row.get("lane_id")
            or binding.get("task_ref") != row["task_ref"] or binding.get("lane_id") != row["lane_id"]
            or binding.get("subject_branch") != incoming.branch or binding.get("tip_sha") != tip
            or binding.get("integration_branch") != incoming.integration_branch
            or binding.get("base_sha") != integration):
        return None
    scope = _scope_record(repo, binding)
    return row if scope and _same_worktree(scope.get("worktree_path"), row.get("worktree_path")) else None


def _settled_child_reservation(name: str, receipt: dict, ledger_rows: dict) -> bool:
    """Bind the source receipt to the immutable fields of its original reservation."""
    from .review_cycle_ledger import _encoded

    identity = receipt.get("identity")
    dispatch_id = identity.get("dispatch_id") if isinstance(identity, dict) else None
    if not isinstance(dispatch_id, str) or not dispatch_id or name != receipt_name(dispatch_id):
        return False
    row = ledger_rows.get(dispatch_id)
    decision = receipt.get("decision")
    original = decision.get("row") if isinstance(decision, dict) else None
    if (not isinstance(row, dict) or not isinstance(original, dict) or decision.get("status") != "reserved"
            or row.get("decision") != "reserved" or row.get("kind") != "implement"
            or identity != {key: row.get(key) for key in ("dispatch_id", "subject_branch", "kind")}
            or not isinstance(row.get("subject_branch"), str) or not row["subject_branch"]
            or type(row.get("issued_sequence")) is not int or row["issued_sequence"] < 1
            or type(row.get("settled_sequence")) is not int or row["settled_sequence"] < 1
            or row.get("settlement_status") != "settled" or row.get("outcome_class") not in ("verdict", "infra_stop")
            or not isinstance(row.get("completion"), dict) or not row["completion"].get("outcome")):
        return False
    # Settlement fields mirror review_cycle_reconciliation._receipt_reservation.
    mutable = {"completion", "outcome_class", "settled_sequence", "settlement_status",
               "provider_refusal", "round_charged"}
    return _encoded({k: v for k, v in row.items() if k not in mutable}) == _encoded(
        {k: v for k, v in original.items() if k not in mutable})


def _issued_child_binding(receipt: dict, lane: dict, branch: str, tip: str) -> dict | None:
    """Read the issuing lane's empty source binding, even for a retained account."""
    owner = dict(task_ref=lane["task_ref"], lane_id=lane["lane_id"], row_id=lane["id"])
    issuer = receipt.get("source_issuer")
    managed = receipt.get("managed_identity")
    managed_source = receipt.get("managed_source")
    tree = receipt.get("source_tree")
    if (receipt.get("state") != "transport_started" or _short(receipt.get("source_branch")) != branch
            or receipt.get("source_head") != tip or not isinstance(tree, str) or not _HEX.fullmatch(tree)
            or not isinstance(issuer, dict) or type(issuer.get("row_id")) is not int or issuer != owner
            or (managed is not None and (not isinstance(managed, dict) or any(
                managed.get(key) != owner[key] for key in ("task_ref", "lane_id"))))
            or (managed_source is not None and managed_source != dict(branch=branch, head_sha=tip, head_tree=tree))):
        return None
    subject = receipt["identity"]["subject_branch"]
    scope = receipt.get("source_issuer_scope")
    charged = receipt.get("source_task_subject")
    if not isinstance(charged, dict) or charged.get("subject_branch") != subject:
        return None
    if subject == branch and "source_issuer_scope" not in receipt:
        binding = charged
    elif subject != branch and isinstance(scope, dict) and (scope.get("head"), scope.get("tree")) == (tip, tree):
        binding = scope.get("binding")
    else:
        return None
    if (not isinstance(binding, dict) or any(binding.get(key) != owner[key] for key in ("task_ref", "lane_id"))
            or binding.get("subject_branch") != branch or binding.get("base_sha") != tip
            or binding.get("tip_sha") != tip or binding.get("changed_files") != []
            or receipt.get("source_integration_branch", binding.get("integration_branch"))
            != binding.get("integration_branch")):
        return None
    return binding


def _closed_children_without_work(
    repo: Path, private: Path, incoming: Incoming, candidate: str, integration: str,
    lanes: list[dict], holders: list[Holder], facts: dict, receipts: list[tuple[str, dict]], ledger_rows: dict,
    live_batch: tuple[dict[str, str], Path | None] | None, memo: dict, incoming_paths: set[str],
) -> dict[tuple[str, str, str], str]:
    """Prove an unchanged child only for the review of its recorded parent's exact candidate.

    All custody reads are outside write locks. The final ref read checks the
    same immutable SHAs used for ancestry, rather than resolving names in it.
    """
    review = _review_lane(repo, lanes, incoming, candidate, integration)
    if review is None or live_batch is None:
        return {}
    by_branch: dict[str | None, list[dict]] = {}
    for lane in lanes:
        by_branch.setdefault(_short(lane.get("branch")), []).append(lane)
    eligible = {}
    for holder in holders:
        observed = facts.get(holder.key)
        tip = holder.terminal_tip
        rows = by_branch.get(holder.branch, [])
        if (holder.in_flight or holder.lane_status != "closed" or tip is None or tip == candidate
                or set(holder.recorded_tips) != {tip} or observed is None or observed.live != tip
                or len(observed.tips) != 1 or observed.tips[0].state != "ok" or observed.tips[0].landed is not False
                or observed.tips[0].superseded or len(rows) != 1
                or not _overlap(set(observed.tips[0].paths), incoming_paths)):
            continue
        lane = rows[0]
        if (lane.get("lane_kind") == "implement" and lane.get("branch_tip_source") == "branch"
                and lane.get("task_ref") and lane.get("lane_id") and lane["task_ref"] != review["task_ref"]
                and type(lane.get("id")) is int and lane["id"] > 0):
            eligible[holder.branch] = holder, lane, tip
    if not eligible:
        return {}

    from .review_cycle_ledger import _Hold, _validate_issuance
    from .review_cycle_reconciliation import _read
    from .review_ratchet import _same_worktree, _scope_record, task_subject_binding

    if "complete" not in memo:
        memo["complete"] = _storage_complete(repo)
    if not memo["complete"]:
        return {}

    by_issuer = {(lane["task_ref"], lane["lane_id"]): branch for branch, (_, lane, _) in eligible.items()}
    by_source: dict[str, list[tuple[str, dict]]] = {}
    for name, receipt in receipts:
        identity = receipt.get("identity")
        if isinstance(identity, dict) and identity.get("kind") == "analysis":
            continue
        managed = receipt.get("managed_source")
        branches = {_short(receipt.get("source_branch"))}
        # A prepared direct dispatch may have only its charged identity.
        if isinstance(identity, dict):
            branches.add(_short(identity.get("subject_branch")))
        if isinstance(managed, dict):
            branches.add(_short(managed.get("branch")))
        for key in ("source_issuer", "managed_identity"):
            stamp = receipt.get(key)
            if isinstance(stamp, dict) and all(isinstance(stamp.get(k), str) for k in ("task_ref", "lane_id")):
                branches.add(by_issuer.get((stamp["task_ref"], stamp["lane_id"])))
        for branch in branches:
            if branch is not None and branch in eligible:
                by_source.setdefault(branch, []).append((name, receipt))

    proved = {}
    for branch, (holder, lane, tip) in eligible.items():
        _remaining(_HOLD_WALK_BUDGET_S)
        issued = by_source.get(branch, [])
        if not issued or not all(_settled_child_reservation(name, receipt, ledger_rows) for name, receipt in issued):
            continue
        bindings = [_issued_child_binding(receipt, lane, branch, tip) for _, receipt in issued]
        binding = bindings[0]
        if binding is None or any(item != binding for item in bindings):
            continue
        parent = _short(binding.get("integration_branch"))
        if (parent is None or parent in (branch, incoming.branch, incoming.integration_branch)
                or live_batch[0].get(f"refs/heads/{parent}") != candidate):
            continue
        tree = _child_source_tree(repo, tip, memo)
        if tree is None or any(receipt["source_tree"] != tree for _, receipt in issued):
            continue
        pinned = task_subject_binding(lane)
        scope = _scope_record(repo, binding)
        if ((pinned is not None and pinned != binding) or scope is None
                or not _same_worktree(scope.get("worktree_path"), lane.get("worktree_path"))):
            continue
        if any(receipt["source_issuer_scope"].get("owned_paths") not in scope["authorized_scopes"]
               for _, receipt in issued if "source_issuer_scope" in receipt):
            continue
        if not _child_receipts_unchanged(private, issued):
            continue
        ancestry_key = ("closed_child_ancestor", tip, candidate)
        if ancestry_key not in memo:
            memo[ancestry_key] = _is_ancestor(repo, tip, candidate)
        if memo[ancestry_key]:
            proved[branch] = holder.key, tip, parent

    if proved:
        try:
            envelope, _ = _read(private / "review_cycle_ledger.json", private)
            if "data" not in envelope or _ledger_rows(envelope) != ledger_rows:
                return {}
            _validate_issuance(envelope["data"])
        except (_Hold, OSError, ValueError, RuntimeError):
            return {}
    return _recheck_child_refs(repo, incoming, candidate, integration, proved)


def _child_source_tree(repo: Path, tip: str, memo: dict) -> str | None:
    key = ("closed_child_tree", tip)
    if key not in memo:
        answer = _git(repo, "rev-parse", "--verify", f"{tip}^{{tree}}")
        tree = answer[1].decode("ascii", errors="replace").strip() if answer is not None and answer[0] == 0 else ""
        memo[key] = tree if _HEX.fullmatch(tree) and _git(repo, "cat-file", "-t", tree) == (0, b"tree\n") else None
    return memo[key]


def _child_receipts_unchanged(private: Path, issued: list[tuple[str, dict]]) -> bool:
    from .review_cycle_reconciliation import EvidenceHold, _read

    try:
        return all(_read(private / "review_cycle_dispatch" / name, private)[0] == receipt for name, receipt in issued)
    except (EvidenceHold, OSError, ValueError, RuntimeError):
        return False


def _recheck_child_refs(
    repo: Path, incoming: Incoming, candidate: str, integration: str, proved: dict,
) -> dict[tuple[str, str, str], str]:
    if not proved:
        return {}
    names = {incoming.branch, incoming.integration_branch, *proved}
    names.update(parent for _, _, parent in proved.values())
    answer = _git(repo, "for-each-ref", "--format=%(objectname)%00%(symref)%00%(refname)",
                  *(f"refs/heads/{name}" for name in sorted(names)))
    if answer is None or answer[0] != 0:
        return {}
    refs = {}
    for line in answer[1].decode(errors="replace").splitlines():
        sha, _, rest = line.partition("\0")
        symbolic, _, ref = rest.partition("\0")
        if not symbolic and _HEX.fullmatch(sha) and ref.startswith("refs/heads/"):
            refs[ref.removeprefix("refs/heads/")] = sha
    if refs.get(incoming.branch) != candidate or refs.get(incoming.integration_branch) != integration:
        return {}
    return {key: tip for branch, (key, tip, parent) in proved.items()
            if refs.get(branch) == tip and refs.get(parent) == candidate}


def _has_review_delivery_path(paths: Iterable[str]) -> bool:
    return any(review_artifact_provenance.review_delivery_root_and_name(path) is not None
               or path in review_artifact_provenance.GENERATED_REVIEW_ROOTS for path in paths)


@hold_walk_budget()
def take_snapshot(repo: Path, incoming: Incoming, *, orchestrator_root: Path | None = None,
                  accelerate: bool = True, fact_cache: BoundedShaFactCache | None = None) -> Snapshot:
    """Read every input once, then run every git probe. Takes no lock.

    The default walk is accelerated (implementation note opt1a): receipt and holder tips
    are typed with one ``cat-file --batch-check``, landedness and containment
    come from batched ``rev-list`` sets instead of per-tip ``merge-base``
    probes, and diff paths plus the tombstone index come from a bounded
    SHA-keyed fact cache (``fact_cache``, else the process cache). The cache is
    bypassed on shallow or partial storage. An archived lane group is not
    read. That needs every row terminal and landed, no receipt or incoming
    match, and a canonical branch name that ``_lookup_live_ref`` resolves,
    without reading, to an absent or settled ref. A name the reference walk
    would read as unknown (``arch/../x``, ``a//b``) is never archived.
    ``accelerate=False`` is the reference walk: full registry read, per-tip
    probes, no fact cache. Both walks classify every holder they share
    identically. Each archived holder would classify as
    ``no_unlanded_commits`` on the reference walk (SECD-05, CAL-02).
    Each review-bearing tip's ownership proof is read once for this snapshot.
    ``Snapshot.metrics`` carries the walk's phase timings (PERF-06).
    """
    from .review_cycle_hold_cache import HoldWalkPhaseTimer

    timer = HoldWalkPhaseTimer()
    cache = (fact_cache if fact_cache is not None else _process_fact_cache()) if accelerate else None
    with timer:
        snapshot = _walk(repo, incoming, orchestrator_root, accelerate=accelerate, cache=cache, timer=timer)
    return replace(snapshot, metrics=timer.metrics())


def _walk(repo: Path, incoming: Incoming, orchestrator_root: Path | None, *, accelerate: bool,
          cache: BoundedShaFactCache | None, timer: HoldWalkPhaseTimer) -> Snapshot:
    from workbay_handoff_mcp.config import RuntimeConfig

    from .review_cycle_dispatch import authority

    private = authority(repo)
    root = orchestrator_root or private.parent.parent
    # The reference walk keeps one git probe per lineage question (no in-memory graph).
    memo: dict = {} if accelerate else {_REFERENCE_PROBES: True}
    integration: str | None = None
    live_batch: tuple[dict[str, str], Path | None] | None = None
    ancestors: frozenset[str] | None = None
    archived = 0

    def read_files():
        receipts, unreadable = _receipts(private / "review_cycle_dispatch")
        try:
            ledger_rows = _ledger_rows(_json_file(private / "review_cycle_ledger.json"))
        except HoldWalkTimedOut:
            raise
        except (SnapshotContended, OSError, ValueError, TypeError):
            ledger_rows = None
        return receipts, unreadable, ledger_rows

    try:
        if accelerate:
            with timer.phase("registry"):
                receipts, unreadable, ledger_rows = read_files()
            with timer.phase("lineage"):
                integration = _integration_sha(repo, incoming.integration_branch)
                if integration is not None:
                    found = _batch_integration_ancestors(repo, integration, memo, store_parents=True)
                    ancestors = found if isinstance(found, frozenset) else None
                live_batch = _batch_live_refs(repo)
            with timer.phase("registry"):
                query = None
                if ancestors is not None and not unreadable:
                    from .review_cycle_hold_cache import active_worktree_lanes_query, custody_branches

                    custody = custody_branches(
                        receipts=receipts, live_refs=live_batch, settled_tips=ancestors,
                        incoming_branches=(incoming.branch, incoming.subject_branch, incoming.proof_subject))
                    if custody is not None:
                        query = active_worktree_lanes_query(custody=custody, settled_tips=ancestors,
                                                            live_refs=live_batch)
                counts: dict = {}
                lanes, discarded = _registry(RuntimeConfig.for_repo(root).db_path, query, counts)
                archived = counts.get("archived", 0)
        else:
            with timer.phase("registry"):
                lanes, discarded = _registry(RuntimeConfig.for_repo(root).db_path)
                receipts, unreadable, ledger_rows = read_files()
    except SnapshotContended:
        return Snapshot(incoming=incoming, integration_sha=None, incoming_paths=(), incoming_unreadable=False,
                        holders=(), contended=True)
    with timer.phase("holders"):
        manifest_cache: dict[str, dict | None] = {}
        holders = _holders(root, lanes, receipts, unreadable, ledger_rows, manifest_cache=manifest_cache)
        if incoming.row_id is None and incoming.task_ref and incoming.lane_id:
            # Resolve the supplied identity against the same registry snapshot as the holders.
            registrations = [row for row in lanes
                             if (_short(row.get("branch")), row.get("task_ref"), row.get("lane_id"))
                             == (_short(incoming.branch), incoming.task_ref, incoming.lane_id)]
            if len(registrations) == 1:
                incoming = replace(incoming, row_id=registrations[0]["id"])
        registered = [row for row in lanes
                      if _short(row.get("branch")) == incoming.branch and row.get("lane_kind") != "review"]
        incoming = replace(incoming, supersedes=_declared_replacements(root, incoming.branch, registered))
        reviewing = any(_short(row.get("branch")) == incoming.branch and row.get("lane_kind") == "review"
                        for row in lanes)
        incoming_tasks = tuple(sorted({row["task_ref"] for row in registered if isinstance(row.get("task_ref"), str)}))
        incoming_lane_identities = tuple(sorted(
            {(row["task_ref"], row["lane_id"], row.get("id") if type(row.get("id")) is int else None,
              row.get("status") in TERMINAL_LANE_STATUSES)
             for row in registered
             if isinstance(row.get("task_ref"), str) and row["task_ref"]
             and isinstance(row.get("lane_id"), str) and row["lane_id"]},
            key=lambda item: (item[0], item[1], -1 if item[2] is None else item[2], item[3])))
        if incoming.owned_roots is None:
            # A registered incoming lane declares its scope in the registry/manifest.
            declared = set()
            for row in registered:
                declared.update(
                    _manifest_roots(root, row.get("task_ref"), row.get("lane_id"), cache=manifest_cache)
                    or _binding_roots(row)
                )
            if declared:
                incoming = replace(incoming, owned_roots=tuple(sorted(declared)))

    with timer.phase("lineage"):
        if not accelerate:
            integration = _integration_sha(repo, incoming.integration_branch)
        # The pinned review source wins; otherwise the incoming branch ref, then HEAD.
        refs = [incoming.tip_ref] if incoming.tip_ref != "HEAD" else (
            ([f"refs/heads/{incoming.branch}"] if incoming.branch else []) + ["HEAD"])
        incoming_tip = None
        for ref in refs:
            tip = _git(repo, "rev-parse", "--verify", "--quiet", ref + "^{commit}")
            if tip is not None and tip[0] == 0 and _HEX.fullmatch(tip[1].decode().strip()):
                incoming_tip = tip[1].decode().strip()
                break
    incoming_paths: tuple[str, ...] = ()
    incoming_unreadable = False
    incoming_partition = None
    facts = {}
    released_sources: dict[str, str] = {}
    if integration is not None:
        partitions: dict[str, TipOwnershipPartition] = {}

        def partition_for(tip_sha: str, paths: tuple[str, ...]) -> TipOwnershipPartition | None:
            if not _has_review_delivery_path(paths):
                return None
            if tip_sha not in partitions:
                partitions[tip_sha] = review_artifact_provenance.partition_tip_ownership(
                    repo, integration, tip_sha, changed_paths=paths, timeout_s=_remaining(_GIT_TIMEOUT_S),
                )
            return partitions[tip_sha]

        view = None
        if cache is not None:
            if "complete" not in memo:
                memo["complete"] = _storage_complete(repo)
            common_dir = live_batch[1] if live_batch is not None else None
            if memo["complete"] and common_dir is not None:
                try:
                    identity = str(Path(common_dir).resolve())
                except OSError:
                    identity = None
                if identity:
                    view = _FactCacheView(cache, identity, timer)
        with timer.phase("git_diff"):
            if not incoming_tip:
                changed = None
            elif view is not None:
                changed = view.diff(repo, integration, incoming_tip)
            else:
                changed = _changed(repo, integration, incoming_tip)
            if changed is None:
                incoming_unreadable = True
            else:
                incoming_paths = changed
                if incoming_tip is not None:
                    incoming_partition = partition_for(incoming_tip, incoming_paths)
        with timer.phase("holders"):
            candidate_shas: set[str] = set()
            for _, receipt in receipts:
                head = receipt.get("source_head")
                if isinstance(head, str) and _HEX.fullmatch(head):
                    candidate_shas.add(head)
            if not accelerate:
                live_batch = _batch_live_refs(repo)
            holder_live: dict[tuple[str, str, str], str | None] = {}
            for holder in holders:
                _remaining(_HOLD_WALK_BUDGET_S)
                if holder.unreadable or _is_self(incoming, holder):
                    continue
                live = _lookup_live_ref(repo, holder.branch, live_batch)
                holder_live[holder.key] = live
                if live is not None and live != _UNREADABLE:
                    candidate_shas.add(live)
                for tip_sha in holder.recorded_tips:
                    if _HEX.fullmatch(tip_sha):
                        candidate_shas.add(tip_sha)
        with timer.phase("lineage"):
            if accelerate:
                from .review_cycle_hold_cache import batch_receipt_commit_states

                batch_receipt_commit_states(repo, ({"source_head": sha} for sha in sorted(candidate_shas)), memo)
            else:
                _batch_commit_states(repo, candidate_shas, memo)
            found = _batch_integration_ancestors(repo, integration, memo, store_parents=True)
            ancestors = found if isinstance(found, frozenset) else None
            # Accelerated containment: one rev-list of the unlanded region above
            # every unlanded observed tip that has other readable recorded tips.
            # Landed recorded tips resolve through that region's boundary parents
            # in the integration's own parent links, already read with
            # ``ancestors`` (no per-tip ``merge-base --is-ancestor``).
            graph: dict[str, tuple[str, ...]] | None = None
            graph_roots: set[str] = set()
            ancestry: _AncestryGraph | None = None
            if accelerate and ancestors is not None:
                states = memo.get("states", {})
                for holder in holders:
                    if holder.key not in holder_live:
                        continue
                    live = holder_live[holder.key]
                    observed = holder.terminal_tip if live is None else live
                    if (observed is None or states.get(observed) != "ok" or observed in ancestors
                            or not any(tip != observed and states.get(tip) == "ok" for tip in holder.recorded_tips)):
                        continue
                    graph_roots.add(observed)
                # Lineage distance asks about the incoming tip: seed its unlanded
                # region in the same one probe (``retained_subject_for``, PERF-06).
                seed_roots = set(graph_roots)
                if (graph_roots and incoming_tip is not None and incoming_tip not in ancestors
                        and states.get(incoming_tip) in (None, "ok")):
                    seed_roots.add(incoming_tip)
                if graph_roots:
                    graph = _unlanded_graph(repo, seed_roots, integration)
                    if graph is None and seed_roots != graph_roots:
                        graph = _unlanded_graph(repo, graph_roots, integration)
                parents = memo.get(("parents", integration))
                if isinstance(parents, dict):
                    ancestry = _AncestryGraph(parents, graph)
                    memo[("ancestry_graph", integration)] = ancestry
        reach: dict[str, set[str]] = {}

        def contained(tip_sha: str, observed: str) -> bool:
            """``tip_sha`` (readable) is an ancestor of ``observed``: earlier work adds no custody."""
            if accelerate and ancestors is not None and tip_sha not in ancestors:
                if observed in ancestors:
                    return False  # an unlanded commit is never an ancestor of a landed one
                if graph is not None and observed in graph_roots:
                    return _graph_reaches(graph, observed, tip_sha, reach)
            elif (accelerate and ancestors is not None and ancestry is not None and observed not in ancestors
                    and observed in graph_roots):
                # A landed tip under an unlanded observed tip: observed -> boundary -> tip in memory.
                known = ancestry.is_ancestor(tip_sha, observed)
                if known is not None:
                    return known
            return _is_ancestor(repo, tip_sha, observed)

        supersession_index: dict | None = None

        def index() -> dict:
            nonlocal supersession_index
            if supersession_index is None:
                with timer.phase("tombstone_index"):
                    supersession_index = (view.tombstones(repo, integration, memo) if view is not None
                                          else _batch_supersession_candidates(repo, integration, memo))
            return supersession_index

        pending_holders: list[tuple[Holder, str | None, str | None, list[tuple[str, TipFacts | None]]]] = []
        tips_needing_diff: set[str] = set()
        short_circuited = 0
        with timer.phase("holders"):
            for holder in holders:
                _remaining(_HOLD_WALK_BUDGET_S)
                if holder.key not in holder_live:
                    continue
                live = holder_live[holder.key]
                if (incoming_tip is not None and _same_terminal_subject(incoming, holder)
                        and _subject_tips_ancestral(repo, holder, live, incoming_tip)):
                    facts[holder.key] = HolderFacts(live=live, tips=(), subject_tips_ancestral=True)
                    continue
                # After reaping, only an authenticated terminal row can supply the
                # final tip. A dangling ref or a receipt head alone cannot.
                observed = holder.terminal_tip if live is None else live
                known = [observed] if observed is not None and observed != _UNREADABLE else []
                for tip_sha in holder.recorded_tips:
                    if _HEX.fullmatch(tip_sha) and tip_sha not in known:
                        known.append(tip_sha)
                resolved_tips: list[tuple[str, TipFacts | None]] = []
                for tip_sha in known:
                    state = _commit_state(repo, tip_sha, memo)
                    # Earlier receipts contained in the observed final tip add no custody.
                    if (observed is not None and observed != _UNREADABLE and tip_sha != observed
                            and state == "ok"
                            and not (ancestors is not None and tip_sha in ancestors and observed in ancestors)
                            and contained(tip_sha, observed)):
                        short_circuited += 1
                        continue
                    if state == _REPLACED:
                        resolved_tips.append((tip_sha, TipFacts(tip_sha, "ok", landed=False, paths=())))
                        continue
                    if state != "ok":
                        resolved_tips.append((tip_sha, TipFacts(tip_sha, state)))
                        continue
                    if ancestors is not None:
                        if tip_sha in ancestors:
                            fact = TipFacts(tip_sha, "ok", landed=True)
                            if tip_sha == observed == holder.terminal_tip:
                                released_sources[holder.branch] = tip_sha
                            resolved_tips.append((tip_sha, fact))
                            short_circuited += 1
                            continue
                        superseded = False
                        if tip_sha == observed:
                            superseded = _pinned_supersession(
                                repo, holder.branch, tip_sha, integration,
                                incoming.integration_branch, root,
                                supersession_index=index(), view=view, memo=memo,
                            )
                        if superseded:
                            released_sources[holder.branch] = tip_sha
                            resolved_tips.append(
                                (tip_sha, TipFacts(tip_sha, "ok", landed=False, paths=(), superseded=True)))
                            short_circuited += 1
                            continue
                        # An operator discard resolves Git custody only. The
                        # independent child lineage proof still needs the
                        # actual diff, just as in the reference walk.
                        needs_child_diff = (reviewing and holder.lane_status == "closed"
                                            and tip_sha == observed == holder.terminal_tip)
                        if not needs_child_diff and any(discard_decision_id(task, lane, tip_sha) in discarded
                                                        for task, lane in holder.lane_identities):
                            resolved_tips.append((tip_sha, TipFacts(tip_sha, "ok", landed=False, paths=())))
                            short_circuited += 1
                            continue
                        tips_needing_diff.add(tip_sha)
                        resolved_tips.append((tip_sha, None))
                    else:
                        resolved_tips.append((tip_sha, None))
                pending_holders.append((holder, live, observed, resolved_tips))
        timer.count("short_circuited_tips", short_circuited)
        timer.count("unlanded_tips", len(tips_needing_diff))
        if tips_needing_diff:
            with timer.phase("git_diff"):
                pending = sorted(tips_needing_diff)
                if view is not None:
                    pending = [tip for tip in pending if not view.load_diff(integration, tip, memo)]
                if pending:
                    _batch_changed(repo, integration, pending, memo)
                    if view is not None:
                        for tip in pending:
                            view.store_diff(integration, tip, memo)
        with timer.phase("holders"):
            for holder, live, observed, resolved_tips in pending_holders:
                _remaining(_HOLD_WALK_BUDGET_S)
                tips = []
                for tip_sha, pre_fact in resolved_tips:
                    if pre_fact is not None:
                        tips.append(pre_fact)
                        continue
                    fact = _tip_facts(repo, integration, tip_sha, memo)
                    if (fact.state == "ok" and fact.landed is False and tip_sha == observed
                            and ancestors is None and _pinned_supersession(
                                repo, holder.branch, tip_sha, integration,
                                incoming.integration_branch, root,
                                supersession_index=index(), view=view, memo=memo,
                            )):
                        fact = replace(fact, superseded=True)
                    if fact.superseded or (fact.landed and tip_sha == observed == holder.terminal_tip):
                        released_sources[holder.branch] = tip_sha
                    if fact.state == "ok" and fact.landed is False and not fact.superseded:
                        partition = partition_for(fact.tip, fact.paths)
                        if partition is not None:
                            fact = replace(fact, ownership_partition=partition)
                    tips.append(fact)
                facts[holder.key] = HolderFacts(live=live, tips=tuple(tips))
            if (incoming_tip is not None and incoming_tip != integration and not incoming_unreadable
                    and incoming.owned_roots is not None and not unreadable and ledger_rows):
                child_tips = _closed_children_without_work(
                    repo, private, incoming, incoming_tip, integration, lanes, holders, facts, receipts,
                    ledger_rows, live_batch, memo, set(incoming_paths) | set(incoming.owned_roots),
                )
                for key, tip in child_tips.items():
                    facts[key] = replace(facts[key], unchanged_child_tip=tip)
                    # The same proven child receipt cannot make this exact parent
                    # review inherit the child's historical round account.
                    released_sources[key[2]] = tip
    own = []
    for name, receipt in receipts:
        identity = receipt.get("identity") if isinstance(receipt.get("identity"), dict) else {}
        if (_short(receipt.get("source_branch")) == incoming.branch and isinstance(receipt.get("source_head"), str)
                and identity.get("kind") != "analysis" and isinstance(identity.get("subject_branch"), str)):
            own.append(dict(receipt=name, dispatch_id=identity.get("dispatch_id"), subject=identity["subject_branch"],
                            source_branch=receipt["source_branch"], source_head=receipt["source_head"],
                            has_source_task_subject=receipt.get("source_task_subject") is not None,
                            predicates_tried=["direct_match"]))
    with timer.phase("lineage"):
        lineage = retained_subject_for(repo, incoming, incoming_tip, receipts,
                                       None if incoming_unreadable or integration is None else incoming_paths,
                                       integration=integration, incoming_tasks=incoming_tasks,
                                       released_sources=released_sources, memo=memo)
        # Only a receipt's source or charged subject branch is ever looked up
        # (``_terminal_same_task_continuation``); both walks keep exactly those
        # rows, while archived groups exist on the reference walk alone.
        lineage_branches = {_short(incoming.branch), _short(incoming.subject_branch), _short(incoming.proof_subject)}
        for _, receipt in receipts:
            identity = receipt.get("identity") if isinstance(receipt.get("identity"), dict) else {}
            lineage_branches.update((_short(receipt.get("source_branch")), _short(identity.get("subject_branch"))))
        lineage_branches.discard(None)
        settled = frozenset(item for item in _terminal_settled_sources(holders) if item[1] in lineage_branches)
        lineage = replace(lineage, terminal_settled_sources=settled,
                          incoming_lane_identities=incoming_lane_identities)
    return Snapshot(incoming=incoming, integration_sha=integration, incoming_paths=incoming_paths,
                    incoming_unreadable=incoming_unreadable, holders=tuple(sorted(holders, key=lambda h: h.key)),
                    facts=facts, discarded=frozenset(discarded), own_receipts=tuple(own), lineage=lineage,
                    archived_lanes=archived, incoming_partition=incoming_partition)


# ---------------------------------------------------------------- the decision (pure)


def _overlaps(left: str, right: str) -> bool:
    return left == right or left.startswith(right + "/") or right.startswith(left + "/")


def _overlap(holder_paths: set[str], incoming: set[str] | None) -> tuple[str, ...]:
    if incoming is None:
        return tuple(sorted(holder_paths))
    found = set()
    for path in holder_paths:
        for other in incoming:
            if _overlaps(path, other):
                found.add(path if len(path) >= len(other) else other)
    return tuple(sorted(found))


def holder_blocks(snapshot: Snapshot, incoming: Incoming, holder: Holder) -> HolderBlock:
    """Pure decision for one holder against one incoming source."""
    facts = snapshot.facts.get(holder.key)

    def result(blocks: BLOCKS, reason: str, *, tip: str | None = None, overlap: tuple[str, ...] = (),
               missing_proof: str | None = None, unproven_review_overlap_paths: tuple[str, ...] = (),
               next_action: str | None = None) -> HolderBlock:
        if (next_action is None and reason == "paths_overlap" and facts is not None and tip == facts.live
                and (holder.task_ref, holder.lane_id) in incoming.supersedes):
            allow_main = ", allow_main=True" if incoming.integration_branch == "main" else ""
            next_action = (f"Preview manage_worktree_lane(operation='supersede', branch={holder.branch!r}, "
                           f"superseded_by=<landed carrier>, integration_ref={incoming.integration_branch!r}"
                           f"{allow_main}). Verify tip {tip} and apply with the returned plan_digest.")
        return HolderBlock(blocks=blocks, reason=reason, overlap_paths=tuple(sorted(overlap)),
                           holder_tip=tip, holder_lane=holder.lane_id, holder_task=holder.task_ref,
                           holder_branch=holder.branch or None, dispatch_id=holder.dispatch_id,
                           receipt=holder.receipt, subject=holder.subject, integration_sha=snapshot.integration_sha,
                           receipt_error=holder.receipt_error, next_action=next_action, missing_proof=missing_proof,
                           unproven_review_overlap_paths=unproven_review_overlap_paths)

    if snapshot.contended:
        return result("retry", SNAPSHOT_CONTENDED)
    if holder.unreadable:
        return result("unknown", "holder_tip_unreadable")
    if _is_self(incoming, holder, subject_tips_ancestral=bool(facts and facts.subject_tips_ancestral)):
        return result(False, "self")
    integration = snapshot.integration_sha
    if integration is None:
        return result("unknown", "integration_unreadable")
    if facts is None:
        return result("unknown", "holder_tip_unreadable")
    incoming_set = (None if snapshot.incoming_unreadable or incoming.owned_roots is None
                    else set(snapshot.incoming_paths) | set(incoming.owned_roots))
    if facts.live == _UNREADABLE:
        return result("unknown", "holder_tip_unreadable")
    # Only transport settlement can end an in-flight writer hold.
    holder_live_writer = bool(holder.in_flight)
    live_owned_roots = holder.owned_roots if holder_live_writer and holder.lane_status not in TERMINAL_LANE_STATUSES else ()
    outcomes = []
    for tip in facts.tips:
        if tip.state == _UNREADABLE:
            return result("unknown", "holder_tip_unreadable", tip=tip.tip)
        if tip.state == _ABSENT:
            if tip.tip == facts.live:
                return result("unknown", "holder_tip_unreadable", tip=tip.tip)
            outcomes.append(("holder_tip_absent", tip.tip, ()))
            continue
        if tip.landed:
            outcomes.append(("no_unlanded_commits", tip.tip, ()))
            continue
        if tip.superseded or any(discard_decision_id(task, lane, tip.tip) in snapshot.discarded
                                 for task, lane in holder.lane_identities):
            outcomes.append(("discarded", tip.tip, ()))
            continue
        paths = set(tip.paths) | set(live_owned_roots)
        if incoming_set is None:
            # No proof, no declared roots (or an unreadable incoming diff): the
            # overlap cannot be decided, which holds and is never clear (HG01-F1).
            return result("unknown", INCOMING_SCOPE_UNKNOWN, tip=tip.tip, overlap=tuple(sorted(paths)))
        overlap = _overlap(paths, incoming_set)
        if (tip.ownership_partition is not None or snapshot.incoming_partition is not None
                or (overlap and _has_review_delivery_path(overlap))):
            holder_part = tip.ownership_partition or TipOwnershipPartition(tip.tip, integration, tip.paths, (), ())
            incoming_part = snapshot.incoming_partition or TipOwnershipPartition(
                incoming.tip_ref, integration, snapshot.incoming_paths, (), (),
            )
            classification = review_artifact_provenance.classify_ownership_overlap(
                holder_part, incoming_part, holder_live_writer=holder_live_writer,
                holder_owned_roots=live_owned_roots, incoming_owned_roots=incoming.owned_roots,
            )
            if classification.blocks is False:
                outcomes.append((classification.reason, tip.tip, ()))
                continue
            if classification.blocks == "unknown" or facts.unchanged_child_tip != tip.tip:
                return result(classification.blocks, classification.reason, tip=tip.tip,
                              overlap=classification.repository_overlap_paths,
                              missing_proof=classification.missing_proof,
                              unproven_review_overlap_paths=classification.unproven_review_overlap_paths,
                              next_action=classification.next_action)
        elif not overlap:
            outcomes.append(("paths_disjoint", tip.tip, ()))
            continue
        elif facts.unchanged_child_tip != tip.tip:
            return result(True, "paths_overlap", tip=tip.tip, overlap=overlap)
        outcomes.append(("no_child_work", tip.tip, ()))
    if not outcomes:
        return result(False, "holder_tip_absent", tip=None)
    # Name the live tip's outcome first, then the strongest last-known one.
    order = ("generated_delivery_isolated", "paths_disjoint", "discarded", "no_unlanded_commits", "no_child_work",
             "holder_tip_absent")
    live = next((item for item in outcomes if item[1] == facts.live), None)
    reason, tip, _ = live or min(outcomes, key=lambda item: order.index(item[0]))
    return result(False, reason, tip=tip)


def evaluate_holds(repo: Path, incoming: Incoming, *, orchestrator_root: Path | None = None,
                   own: list | None = None, lineage: list | None = None,
                   metrics: dict | None = None) -> list[HolderBlock]:
    """Every holder's decision, sorted by (task, lane, branch).

    ``own`` receives the own receipts, ``lineage`` the round-accounting
    :class:`Lineage` (both from the same lock-free snapshot) and ``metrics`` the
    walk's ``HoldWalkPhaseTimer`` phase timings and counters."""
    with hold_walk_budget():
        snapshot = take_snapshot(repo, incoming, orchestrator_root=orchestrator_root)
        if metrics is not None:
            metrics.update(snapshot.metrics)
        if snapshot.contended:
            return [holder_blocks(snapshot, snapshot.incoming, Holder(
                branch="", task_ref=None, lane_id=None, lane_status=None, owned_roots=(), lane_tips=(),
                lane_identities=(), dispatch_id=None, receipt=None, subject=None, receipt_head=None, in_flight=False))]
        decisions = [holder_blocks(snapshot, snapshot.incoming, holder) for holder in snapshot.holders]
    if own is not None:
        own.extend(snapshot.own_receipts)
    if lineage is not None and snapshot.lineage is not None:
        lineage.append(snapshot.lineage)
    return decisions


def receipt_name(dispatch_id: str) -> str:
    return hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json"
