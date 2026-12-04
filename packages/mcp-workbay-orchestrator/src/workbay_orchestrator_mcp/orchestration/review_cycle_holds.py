"""Review-cycle holds computed from git: one ``holder_blocks`` for every caller.

A holder blocks an incoming source exactly when it has commits that are not on
the integration SHA and the paths those commits touch overlap the paths the
incoming source touches or owns::

    blocks(holder) := unlanded(tip, I) AND paths(merge-base(I, tip)..tip) ∩ incoming != {}

Dispatch (``prepare``/``shell_reserve``), the hold preview
(``subject_hold_diagnostics``/``retained_subject_resolution``) and the holder
diagnostics formatter all loop over :func:`holder_blocks`. Stored release,
stranded and close-release records are audit only; nothing here reads them.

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
import json
import os
import random
import re
import sqlite3
import subprocess
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Literal

from workbay_handoff_mcp.enums import TERMINAL_LANE_STATUSES

BLOCKS = Literal[True, False, "unknown", "retry"]
REASONS = (
    "self", "no_unlanded_commits", "holder_tip_absent", "discarded", "paths_disjoint", "paths_overlap",
    "holder_tip_unreadable", "integration_unreadable", "snapshot_contended", "incoming_scope_unknown",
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
_HOLD_DEADLINE: ContextVar[float | None] = ContextVar("review_cycle_hold_deadline", default=None)
_SNAPSHOT_ATTEMPTS = 3
_UNREADABLE = "unreadable"
_ABSENT = "absent"
_REPLACED = "replaced"
_EMPTY_TREE = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
_LIVE_LANE_STATUSES = frozenset({"planned", "active", "blocked", "review", "validated", "gated"})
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


@contextmanager
def hold_walk_budget() -> Iterator[None]:
    deadline = _HOLD_DEADLINE.get()
    token = _HOLD_DEADLINE.set(time.monotonic() + _HOLD_WALK_BUDGET_S if deadline is None else deadline)
    try:
        _remaining(_HOLD_WALK_BUDGET_S)
        yield
        _remaining(_HOLD_WALK_BUDGET_S)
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
    terminal_tip: str | None = None  # typed final tip from the unique terminal lane row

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


@dataclass(frozen=True)
class HolderFacts:
    live: str | None  # sha, None (ref absent) or _UNREADABLE
    tips: tuple[TipFacts, ...]
    subject_tips_ancestral: bool = False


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
    lineage: "Lineage | None" = None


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
        proc = subprocess.run(["git", "--no-replace-objects", "-C", str(repo), *args], capture_output=True,
                              timeout=_remaining(_GIT_TIMEOUT_S), env=env)
    except subprocess.TimeoutExpired as exc:
        if _HOLD_DEADLINE.get() is not None:
            raise HoldWalkTimedOut() from exc
        return None
    except (OSError, subprocess.SubprocessError):
        return None
    return proc.returncode, proc.stdout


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
    if ref not in live_map and common_dir is not None and ".." not in branch.split("/"):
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
        proc = subprocess.run(
            ["git", "--no-replace-objects", "-C", str(repo), "cat-file", "--batch-check=%(objecttype)"],
            input=payload, capture_output=True, text=True, timeout=_remaining(_GIT_TIMEOUT_S), env=env,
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
    if integration == tip:
        return ()
    base = _git(repo, "merge-base", integration, tip)
    if base is None or base[0] not in (0, 1):
        return None
    start = base[1].strip().decode() if base[0] == 0 else _EMPTY_TREE
    diff = _git(repo, "diff", "--name-only", "--no-renames", "-z", start, tip, "--")
    if diff is None or diff[0] != 0:
        return None
    return tuple(sorted({os.fsdecode(item) for item in diff[1].split(b"\0") if item}))


def _batch_integration_ancestors(repo: Path, integration: str, memo: dict) -> frozenset[str] | None:
    key = ("ancestors", integration)
    if key in memo:
        cached = memo[key]
        return cached if isinstance(cached, frozenset) else None
    if not _HEX.fullmatch(integration):
        memo[key] = None
        return None
    answer = _git(repo, "rev-list", f"{integration}^{{commit}}", "--")
    if answer is None or answer[0] != 0:
        memo[key] = None
        return None
    ancestors = frozenset(line for line in answer[1].decode(errors="replace").splitlines() if _HEX.fullmatch(line))
    if not ancestors:
        memo[key] = None
        return None
    memo[key] = ancestors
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
    workers = min(_CHANGED_WORKERS, len(pending))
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
    if paths is None:
        fact = TipFacts(tip, _UNREADABLE)
    else:
        fact = TipFacts(tip, "ok", landed=False, paths=paths)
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
                         supersession_index: dict | None = None) -> bool:
    """Recheck first-parent supersession authority for this exact branch and tip."""
    from . import landing_log as log

    if not _HEX.fullmatch(tip) or len(tip) != 40:
        return False
    if supersession_index is not None:
        for commit, message, entry in supersession_index.get((branch, tip), ()):
            if _verify_supersession_candidate(
                repo, branch, tip, commit, message, entry, integration, integration_branch, orchestrator_root
            ):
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
            time.sleep(_remaining(random.uniform(0.02, 0.1) * (attempt + 1)))
    raise SnapshotContended(SNAPSHOT_CONTENDED)  # pragma: no cover


def _registry(db_path: Path) -> tuple[list[dict], frozenset[str]]:
    if not db_path.exists():
        return [], frozenset()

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
            tables = {row[0] for row in rows("SELECT name FROM sqlite_master WHERE type='table'")}
            lanes = ([dict(row) for row in rows(
                "SELECT id, task_ref, lane_id, branch, status, lane_kind, branch_tip_sha, branch_tip_source, "
                "worktree_path, notes "
                "FROM worktree_lanes ORDER BY id")] if "worktree_lanes" in tables else [])
            discarded = (frozenset(row[0] for row in rows(
                "SELECT decision FROM decisions WHERE decision LIKE ?", (DISCARD_DECISION_PREFIX + "%",)))
                if "decisions" in tables else frozenset())
            _remaining(_HOLD_WALK_BUDGET_S)
            return lanes, discarded
        except sqlite3.OperationalError as exc:
            if interrupted_by_deadline and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT:
                raise HoldWalkTimedOut() from exc
            if "locked" in str(exc) or "busy" in str(exc):
                raise SnapshotContended(SNAPSHOT_CONTENDED) from exc
            raise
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
        terminal = rows[0] if len(rows) == 1 and rows[0].get("status") in TERMINAL_LANE_STATUSES else None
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
        ))
    for name, error in unreadable:
        # A receipt we cannot decode may be the only record of a holder's tip.
        holders.append(Holder(branch="", task_ref=None, lane_id=None, lane_status=None, owned_roots=(),
                              lane_tips=(), lane_identities=(), dispatch_id=None, receipt=name, subject=None,
                              receipt_head=None, in_flight=False, unreadable=True, receipt_error=error))
    return holders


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
    """
    tasks = tuple(sorted(set(incoming_tasks)))
    if incoming_tip is None:
        return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks)
    memo = {} if memo is None else memo
    probes: dict = memo.setdefault("lineage", {})

    def probe(key: tuple, run):
        if key not in probes:
            probes[key] = run()
        return probes[key]

    def _is_ancestor_batched(head: str, target: str, head_state: str | None) -> bool | None:
        key = ("ancestry", head, target)
        if key in probes:
            return probes[key]
        if head_state == "ok":
            target_anc = _batch_integration_ancestors(repo, target, memo)
            if isinstance(target_anc, frozenset):
                result = head in target_anc
                probes[key] = result
                return result
        result = _ancestry(repo, head, target)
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
                state = probe(("state", head), lambda: _commit_state(repo, head, memo))
                if state == _ABSENT and not own:
                    continue
            return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks,
                           receipts=(dict(receipt=name, subject=subject, source_head=head),))
        if not ancestor and not own:
            continue
        if not ancestor and own and pre_state is None:
            state = probe(("state", head), lambda: _commit_state(repo, head, memo))
            if state != "ok":
                return Lineage("unknown", reason="subject_lineage_unreadable", incoming_tasks=tasks,
                               receipts=(dict(receipt=name, subject=subject, source_head=head),))
        row = dict(receipt=name, dispatch_id=identity.get("dispatch_id"), subject=subject,
                   source_branch=receipt.get("source_branch"), source_head=head,
                   has_source_task_subject=receipt.get("source_task_subject") is not None,
                   predicates_tried=["retained_subject_for"])
        receipt_task = _receipt_identity(receipt)[0]
        released_tip = (released_sources or {}).get(_short(receipt.get("source_branch")) or "")
        if (released_tip is not None and subject != expected and not own
                and (proven or bound_tasks) and receipt_task not in bound_tasks
                and (head == released_tip or probe(("ancestry", head, released_tip),
                                                   lambda: _ancestry(repo, head, released_tip)) is True)):
            # A time-of-source scope stamp is unnecessary once the foreign
            # lane's final tip and this receipt's ancestry have been resolved.
            excluded.append(dict(row, excluded="released_source_tip"))
            continue
        if proven and subject != expected and not own:
            upstream = head == incoming.proof_base or _is_ancestor_batched(head, incoming.proof_base, pre_state)
            if upstream is None:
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
                return Lineage("unknown", reason="subject_lineage_unreadable", receipts=(row,), incoming_tasks=tasks)
            if landed is True:
                excluded.append(dict(row, excluded="landed_on_integration"))
                continue
        distance = probe(("distance", head, incoming_tip), lambda: _rev_count(repo, f"{head}...{incoming_tip}"))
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


@hold_walk_budget()
def take_snapshot(repo: Path, incoming: Incoming, *, orchestrator_root: Path | None = None) -> Snapshot:
    """Read every input once, then run every git probe. Takes no lock."""
    from workbay_handoff_mcp.config import RuntimeConfig

    from .review_cycle_dispatch import authority

    private = authority(repo)
    root = orchestrator_root or private.parent.parent
    try:
        lanes, discarded = _registry(RuntimeConfig.for_repo(root).db_path)
        receipts, unreadable = _receipts(private / "review_cycle_dispatch")
        try:
            ledger_rows = _ledger_rows(_json_file(private / "review_cycle_ledger.json"))
        except HoldWalkTimedOut:
            raise
        except (SnapshotContended, OSError, ValueError, TypeError):
            ledger_rows = None
    except SnapshotContended:
        return Snapshot(incoming=incoming, integration_sha=None, incoming_paths=(), incoming_unreadable=False,
                        holders=(), contended=True)
    manifest_cache: dict[str, dict | None] = {}
    holders = _holders(root, lanes, receipts, unreadable, ledger_rows, manifest_cache=manifest_cache)
    if incoming.row_id is None and incoming.task_ref and incoming.lane_id:
        # Resolve the supplied identity against the same registry snapshot as the holders.
        registrations = [row for row in lanes if (_short(row.get("branch")), row.get("task_ref"), row.get("lane_id"))
                         == (_short(incoming.branch), incoming.task_ref, incoming.lane_id)]
        if len(registrations) == 1:
            incoming = replace(incoming, row_id=registrations[0]["id"])
    registered = [row for row in lanes
                  if _short(row.get("branch")) == incoming.branch and row.get("lane_kind") != "review"]
    incoming = replace(incoming, supersedes=_declared_replacements(root, incoming.branch, registered))
    incoming_tasks = tuple(sorted({row["task_ref"] for row in registered if isinstance(row.get("task_ref"), str)}))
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
    memo: dict = {}

    answer = _git(repo, "rev-parse", "--verify", "--quiet", f"refs/heads/{incoming.integration_branch}^{{commit}}")
    integration = answer[1].decode().strip() if answer is not None and answer[0] == 0 else None
    if integration is not None and not _HEX.fullmatch(integration):
        integration = None
    incoming_paths: tuple[str, ...] = ()
    incoming_unreadable = False
    facts = {}
    released_sources: dict[str, str] = {}
    # The pinned review source wins; otherwise the incoming branch ref, then HEAD.
    refs = [incoming.tip_ref] if incoming.tip_ref != "HEAD" else (
        ([f"refs/heads/{incoming.branch}"] if incoming.branch else []) + ["HEAD"])
    incoming_tip = None
    for ref in refs:
        tip = _git(repo, "rev-parse", "--verify", "--quiet", ref + "^{commit}")
        if tip is not None and tip[0] == 0 and _HEX.fullmatch(tip[1].decode().strip()):
            incoming_tip = tip[1].decode().strip()
            break
    if integration is not None:
        changed = _changed(repo, integration, incoming_tip) if incoming_tip else None
        if changed is None:
            incoming_unreadable = True
        else:
            incoming_paths = changed
        candidate_shas: set[str] = set()
        for _, receipt in receipts:
            head = receipt.get("source_head")
            if isinstance(head, str) and _HEX.fullmatch(head):
                candidate_shas.add(head)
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
        _batch_commit_states(repo, candidate_shas, memo)
        ancestors = _batch_integration_ancestors(repo, integration, memo)
        supersession_index: dict | None = None
        pending_holders: list[tuple[Holder, str | None, str | None, list[tuple[str, TipFacts | None]]]] = []
        tips_needing_diff: set[str] = set()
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
                        and not (isinstance(ancestors, frozenset) and tip_sha in ancestors and observed in ancestors)
                        and _is_ancestor(repo, tip_sha, observed)):
                    continue
                if state == _REPLACED:
                    resolved_tips.append((tip_sha, TipFacts(tip_sha, "ok", landed=False, paths=())))
                    continue
                if state != "ok":
                    resolved_tips.append((tip_sha, TipFacts(tip_sha, state)))
                    continue
                if isinstance(ancestors, frozenset):
                    if tip_sha in ancestors:
                        fact = TipFacts(tip_sha, "ok", landed=True)
                        if tip_sha == observed == holder.terminal_tip:
                            released_sources[holder.branch] = tip_sha
                        resolved_tips.append((tip_sha, fact))
                        continue
                    superseded = False
                    if tip_sha == observed:
                        if supersession_index is None:
                            supersession_index = _batch_supersession_candidates(repo, integration, memo)
                        superseded = _pinned_supersession(
                            repo, holder.branch, tip_sha, integration,
                            incoming.integration_branch, root,
                            supersession_index=supersession_index,
                        )
                    if superseded:
                        released_sources[holder.branch] = tip_sha
                        resolved_tips.append((tip_sha, TipFacts(tip_sha, "ok", landed=False, paths=(), superseded=True)))
                        continue
                    if any(discard_decision_id(task, lane, tip_sha) in discarded
                           for task, lane in holder.lane_identities):
                        resolved_tips.append((tip_sha, TipFacts(tip_sha, "ok", landed=False, paths=())))
                        continue
                    tips_needing_diff.add(tip_sha)
                    resolved_tips.append((tip_sha, None))
                else:
                    resolved_tips.append((tip_sha, None))
            pending_holders.append((holder, live, observed, resolved_tips))
        if tips_needing_diff:
            _batch_changed(repo, integration, sorted(tips_needing_diff), memo)
        for holder, live, observed, resolved_tips in pending_holders:
            _remaining(_HOLD_WALK_BUDGET_S)
            tips = []
            for tip_sha, pre_fact in resolved_tips:
                if pre_fact is not None:
                    tips.append(pre_fact)
                    continue
                fact = _tip_facts(repo, integration, tip_sha, memo)
                if (fact.state == "ok" and fact.landed is False and tip_sha == observed
                        and not isinstance(ancestors, frozenset)):
                    if supersession_index is None:
                        supersession_index = _batch_supersession_candidates(repo, integration, memo)
                    if _pinned_supersession(
                        repo, holder.branch, tip_sha, integration,
                        incoming.integration_branch, root,
                        supersession_index=supersession_index,
                    ):
                        fact = replace(fact, superseded=True)
                if fact.superseded or (fact.landed and tip_sha == observed == holder.terminal_tip):
                    released_sources[holder.branch] = tip_sha
                tips.append(fact)
            facts[holder.key] = HolderFacts(live=live, tips=tuple(tips))
    own = []
    for name, receipt in receipts:
        identity = receipt.get("identity") if isinstance(receipt.get("identity"), dict) else {}
        if (_short(receipt.get("source_branch")) == incoming.branch and isinstance(receipt.get("source_head"), str)
                and identity.get("kind") != "analysis" and isinstance(identity.get("subject_branch"), str)):
            own.append(dict(receipt=name, dispatch_id=identity.get("dispatch_id"), subject=identity["subject_branch"],
                            source_branch=receipt["source_branch"], source_head=receipt["source_head"],
                            has_source_task_subject=receipt.get("source_task_subject") is not None,
                            predicates_tried=["direct_match"]))
    lineage = retained_subject_for(repo, incoming, incoming_tip, receipts,
                                   None if incoming_unreadable or integration is None else incoming_paths,
                                   integration=integration, incoming_tasks=incoming_tasks,
                                   released_sources=released_sources, memo=memo)
    return Snapshot(incoming=incoming, integration_sha=integration, incoming_paths=incoming_paths,
                    incoming_unreadable=incoming_unreadable, holders=tuple(sorted(holders, key=lambda h: h.key)),
                    facts=facts, discarded=frozenset(discarded), own_receipts=tuple(own), lineage=lineage)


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

    def result(blocks: BLOCKS, reason: str, *, tip: str | None = None, overlap: tuple[str, ...] = ()) -> HolderBlock:
        next_action = None
        if (reason == "paths_overlap" and facts is not None and tip == facts.live
                and (holder.task_ref, holder.lane_id) in incoming.supersedes):
            allow_main = ", allow_main=True" if incoming.integration_branch == "main" else ""
            next_action = (f"Preview manage_worktree_lane(operation='supersede', branch={holder.branch!r}, "
                           f"superseded_by=<landed carrier>, integration_ref={incoming.integration_branch!r}"
                           f"{allow_main}). Verify tip {tip} and apply with the returned plan_digest.")
        return HolderBlock(blocks=blocks, reason=reason, overlap_paths=tuple(sorted(overlap)),
                           holder_tip=tip, holder_lane=holder.lane_id, holder_task=holder.task_ref,
                           holder_branch=holder.branch or None, dispatch_id=holder.dispatch_id,
                           receipt=holder.receipt, subject=holder.subject, integration_sha=snapshot.integration_sha,
                           receipt_error=holder.receipt_error, next_action=next_action)

    if snapshot.contended:
        return result("retry", SNAPSHOT_CONTENDED)
    if holder.unreadable:
        return result("unknown", "holder_tip_unreadable")
    if _is_self(incoming, holder, subject_tips_ancestral=bool(facts and facts.subject_tips_ancestral)):
        return result(False, "self")
    if snapshot.integration_sha is None:
        return result("unknown", "integration_unreadable")
    if facts is None:
        return result("unknown", "holder_tip_unreadable")
    incoming_set = (None if snapshot.incoming_unreadable or incoming.owned_roots is None
                    else set(snapshot.incoming_paths) | set(incoming.owned_roots))
    if facts.live == _UNREADABLE:
        return result("unknown", "holder_tip_unreadable")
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
        paths = set(tip.paths)
        # A live lane may still write within its declared scope. Transport
        # settlement and issuer identity remain independent of lane status.
        if holder.in_flight and holder.lane_status in _LIVE_LANE_STATUSES:
            paths |= set(holder.owned_roots)
        if incoming_set is None:
            # No proof, no declared roots (or an unreadable incoming diff): the
            # overlap cannot be decided, which holds and is never clear (HG01-F1).
            return result("unknown", INCOMING_SCOPE_UNKNOWN, tip=tip.tip, overlap=tuple(sorted(paths)))
        overlap = _overlap(paths, incoming_set)
        if overlap:
            return result(True, "paths_overlap", tip=tip.tip, overlap=overlap)
        outcomes.append(("paths_disjoint", tip.tip, ()))
    if not outcomes:
        return result(False, "holder_tip_absent", tip=None)
    # Name the live tip's outcome first, then the strongest last-known one.
    order = ("paths_disjoint", "discarded", "no_unlanded_commits", "holder_tip_absent")
    live = next((item for item in outcomes if item[1] == facts.live), None)
    reason, tip, _ = live or min(outcomes, key=lambda item: order.index(item[0]))
    return result(False, reason, tip=tip)


def evaluate_holds(repo: Path, incoming: Incoming, *, orchestrator_root: Path | None = None,
                   own: list | None = None, lineage: list | None = None) -> list[HolderBlock]:
    """Every holder's decision, sorted by (task, lane, branch).

    ``own`` receives the own receipts and ``lineage`` the round-accounting
    :class:`Lineage` (both from the same lock-free snapshot)."""
    with hold_walk_budget():
        snapshot = take_snapshot(repo, incoming, orchestrator_root=orchestrator_root)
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
