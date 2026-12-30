#!/usr/bin/env python3
"""Shared active-task resolver for branch-isolation and advisory hooks.

Lifted from `_worktree_drift.py` so multiple hooks (PreToolUse drift
guard, SessionStart / UserPromptSubmit advisory) can resolve the active
task identity from the same source of truth without duplicating the
`workbay_handoff_mcp` import dance and the canonicalization logic.

Fast path: a read-only stdlib ``sqlite3`` query against ``handoff.db``
(``_try_load_active_task_from_db``). It never imports the handoff package and
never creates, writes or schema-touches ``handoff.db`` itself (``?mode=ro`` URI
plus ``PRAGMA query_only=ON``). Opening a WAL-mode database read-only may still
create SQLite's ``-wal`` / ``-shm`` sidecar files next to it; that is SQLite's
shared-memory protocol, not a write to the database. When the query cannot
answer confidently, including on any unexpected non-lock error, it returns
``None`` and ``_load_active_task`` falls through to the authoritative
handoff-package probe.

Lock contention is the exception: a locked/busy database answers
``handoff_probe_locked`` at once, without importing ``workbay_handoff_mcp``,
rather than paying the multi-second import against the same lock [NDM-02].
This module only reports the token. Whether an edit may proceed under lock is
policy in ``_worktree_drift.py`` (``_PROBE_ERRORS_ALLOW``).

Python floor: these hooks run under bare ``python3`` with a 3.9 floor, so this
module must not use 3.10+ syntax or stdlib (``match``, ``zip(strict=)``,
runtime ``X | Y`` unions, ...). The handoff and protocol packages need newer
interpreters, so below their floors they are neither put on sys.path nor
imported, and the fallback answers ``handoff_unavailable`` instead of crashing
[API-09].
"""

from __future__ import annotations

import importlib
import json
import math
import os
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Sequence
from contextlib import redirect_stdout
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal


def _resolve_package_src() -> Path:
    base = Path(__file__).resolve()
    candidates = (
        base.parents[2] / "packages" / "mcp-workbay-handoff" / "src",
        base.parents[3] / "mcp-workbay-handoff" / "src",
    )
    for candidate in candidates:
        if candidate.is_dir():
            return candidate
    return candidates[0]


def _resolve_protocol_src() -> Path | None:
    """Locate workbay-protocol/src next to the handoff package in this monorepo.

    ``workbay_handoff_mcp.__init__`` imports ``workbay_protocol`` at module load.
    Bare-interpreter hooks that only put mcp-workbay-handoff/src on ``sys.path``
    collapse every probe into allowlisted ``handoff_unavailable`` when protocol
    is not installed as a site package [FIXB-FALLTHROUGH-LANDS-IN-ALLOWLISTED-FAILOPEN-01].
    """
    base = Path(__file__).resolve()
    # parents[2]/[3]: repo-root or shallow co-located layout (scripts/hooks).
    # parents[5]/[6]: payload nest at packages/.../payload/scripts/hooks — without
    # these, Path(__file__).resolve() (symlink-following) leaves protocol off
    # sys.path even after dogfood-link, and the import dies into allowlisted
    # handoff_unavailable [FIXB-FALLTHROUGH-LANDS-IN-ALLOWLISTED-FAILOPEN-01].
    # Skip parent indices that do not exist (Path.parents[n] raises IndexError
    # when n >= len(parents)). Eager tuple construction crashed shallow
    # checkouts at /repo or /srv/app [RELAND-R2-PROTOCOL-SRC-PARENTS-INDEXERROR-ON-SHALLOW-CHECKOUT-01].
    parent_count = len(base.parents)
    candidate_specs: tuple[tuple[int, tuple[str, ...]], ...] = (
        (2, ("packages", "workbay-protocol", "src")),
        (3, ("workbay-protocol", "src")),
        (5, ("workbay-protocol", "src")),
        (6, ("packages", "workbay-protocol", "src")),
    )
    candidates: list[Path] = []
    for index, parts in candidate_specs:
        if index >= parent_count:
            continue
        candidates.append(base.parents[index].joinpath(*parts))
    for candidate in candidates:
        if candidate.is_dir():
            return candidate
    return None


# Interpreter floors of the monorepo packages put on sys.path below, pinned to
# their pyproject ``requires-python``. Hooks start under a 3.9 floor. Below a
# package's floor its import fails with TypeError / SyntaxError (for example
# ``dataclass(slots=True)``), not ImportError, and crashes callers whose degrade
# paths only expect ImportError (``_load_handoff_exports``,
# ``_protocol.validate_event``). So a tree stays off sys.path for an interpreter
# its package does not support, and the import is never attempted [API-09].
_PROTOCOL_MIN_PYTHON = (3, 11)
_HANDOFF_MIN_PYTHON = (3, 12)


def _ensure_handoff_import_paths() -> None:
    """Insert monorepo src trees so bare python3 can import the handoff package.

    Each tree is inserted only when the running interpreter meets its package's
    floor (``_PROTOCOL_MIN_PYTHON`` / ``_HANDOFF_MIN_PYTHON``). Below it, the
    lazy imports raise ImportError and degrade the way an absent package does.
    """
    if sys.version_info >= _PROTOCOL_MIN_PYTHON:
        protocol_src = _resolve_protocol_src()
        if protocol_src is not None:
            protocol_str = str(protocol_src)
            if protocol_str not in sys.path:
                sys.path.insert(0, protocol_str)
    if sys.version_info >= _HANDOFF_MIN_PYTHON:
        package_str = str(_resolve_package_src())
        if package_str not in sys.path:
            sys.path.insert(0, package_str)


PACKAGE_SRC = _resolve_package_src()
PROTOCOL_SRC = _resolve_protocol_src()

_ensure_handoff_import_paths()

# Wall-clock budget for the handoff-package fallback when the read-only DB
# probe cannot answer. A Python import cannot be preempted in-process, so this
# is observability rather than a hard interrupt: the probe still returns its
# answer, but over-budget paths set probe_error so the cold path is not silent
# [OBS-08]. Overridable via WORKBAY_HANDOFF_FALLBACK_BUDGET_S (seconds). With an
# edit deadline the probe runs in a worker and the contract's deadline is the
# default instead; the variable can then only shorten it [RES-02].
_HANDOFF_FALLBACK_BUDGET_S = 1.0
_HANDOFF_FALLBACK_BUDGET_ENV = "WORKBAY_HANDOFF_FALLBACK_BUDGET_S"
# Live task statuses for DB fast-path selection. Mirrors
# workbay_handoff_mcp.shared_primitives.LIVE_ACTIVE_STATUSES — hooks cannot
# import the handoff package under the bare interpreter, so this is a local
# pin of the same three-element tuple.
_LIVE_ACTIVE_STATUSES: tuple[str, ...] = ("in_progress", "review", "blocked")

# handoff.db location. Mirrors workbay_protocol.state_layout (legacy layout:
# nonblank WORKBAY_HANDOFF_STATE_DIR, relative overrides anchored at the
# primary worktree, else ``<primary>/.task-state``) plus HANDOFF_DB_FILENAME;
# hooks cannot import workbay_protocol under the bare interpreter [DATA-14].
_HANDOFF_STATE_DIR_ENV = "WORKBAY_HANDOFF_STATE_DIR"
_DEFAULT_STATE_DIRNAME = ".task-state"
_HANDOFF_DB_FILENAME = "handoff.db"
# SQLite busy timeout for the read-only probe. Lock contention past this bound
# answers handoff_probe_locked instead of stalling the hook [NDM-02][PERF-08].
_DB_PROBE_TIMEOUT_S = 1.0
_LANE_ID_ENV = "WORKBAY_LANE_ID"
_ACTIVE_TASK_PIN_ENV = "WORKBAY_HANDOFF_ACTIVE_TASK"
# Live handoff rows. The predicates are SQL literals, never bound parameters:
# SQLite uses a partial index only when it can prove the query WHERE implies the
# index WHERE, and ``status != 'done'`` is the literal guard of
# idx_handoff_state_active_status. Without it the planner falls back to a full
# SCAN of handoff_state [PERF-08]. The IN list must equal _LIVE_ACTIVE_STATUSES.
_ACTIVE_ROWS_SQL = (
    "SELECT task_ref, status, target_branch, target_worktree_path, task_plan_path, updated_at "
    "FROM handoff_state "
    "WHERE status != 'done' AND status IN ('in_progress', 'review', 'blocked')"
)
# Non-terminal lanes carrying WORKBAY_LANE_ID, newest first. Mirrors
# workbay_handoff_mcp.shared_primitives._resolve_lane_bound_task_ref; the NOT IN
# literal equals enums.TERMINAL_LANE_STATUSES and is the guard of the partial
# idx_worktree_lanes_active_status. The live-task join is applied in Python
# against the rows read by _ACTIVE_ROWS_SQL on the same connection.
_LANE_TASK_REFS_SQL = (
    "SELECT task_ref FROM worktree_lanes "
    "WHERE lane_id = ? AND status NOT IN ('closed', 'closed_stale', 'merged') "
    "ORDER BY updated_at DESC, id DESC"
)


def _handoff_fallback_budget_s(default: float | None = None) -> float:
    """Resolve the handoff-fallback wall-clock budget in seconds.

    ``default`` answers for an unset or unusable variable; without one it is
    ``_HANDOFF_FALLBACK_BUDGET_S``, read at call time.
    """
    if default is None:
        default = _HANDOFF_FALLBACK_BUDGET_S
    raw = (os.environ.get(_HANDOFF_FALLBACK_BUDGET_ENV) or "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    if not math.isfinite(value) or value <= 0:
        return default
    return value


@dataclass(frozen=True)
class ActiveTaskContext:
    task_ref: str | None
    target_worktree: str | None
    target_branch: str | None
    primary_worktree: str
    # implementation note D3: carried so advisory surfaces can detect plan-bound drift
    # (task_plan_path is a docs/plans/<NNNN>-*.md but the branch/worktree lack
    # the matching -plan<NNNN> suffix). Present in the same identity envelope
    # already fetched, so reading it needs no extra MCP round-trip. Defaulted so
    # the partial/empty constructions below stay 4-positional.
    task_plan_path: str | None = None
    # When the active task row was selected from several live candidates rather
    # than resolved unambiguously, carries a short note so the drift guard can
    # fall back instead of adjudicating path drift against a guessed row.
    resolution_note: str | None = None
    # Distinguishes "probe could not answer" from a clean "no active task".
    # Defaulted so existing 4-positional constructions keep working [CON-17].
    # Values are short stable tokens (not prose) so callers can discriminate
    # without string-matching sentences [OBS-08].
    probe_error: str | None = None
    # Additive identity classification: only an explicit successful empty
    # identity response (package probe) or a verified zero-live-row handoff.db
    # read (DB fast path) establishes "none". All unproven cases stay unknown.
    # The reminder's presence-only read can establish "registered" without
    # resolving an individual task_ref.
    identity_state: Literal["registered", "none", "unknown"] = "unknown"


def _load_handoff_exports() -> tuple[Any, Any, Any, Any] | None:
    if sys.version_info < _HANDOFF_MIN_PYTHON:
        # Below the package floor the import cannot succeed, and a copy reached
        # some other way (PYTHONPATH, a .pth link) would raise TypeError rather
        # than ImportError. Unavailable, exactly like an absent package [API-09].
        # On supported interpreters a broken package still raises: fail closed.
        return None
    try:
        module = importlib.import_module("workbay_handoff_mcp")
    except ImportError:
        return None
    try:
        return (
            getattr(module, "RuntimeConfig"),
            getattr(module, "configure_runtime"),
            getattr(module, "get_handoff_state"),
            getattr(module, "UnresolvedTaskContextError", ValueError),
        )
    except AttributeError:
        return None


def _primary_workspace_root(workspace_root: Path) -> str | None:
    """Resolve the primary worktree path via on-disk git metadata.

    Thin delegate to ``_worktree_identity.primary_workspace_root`` so every
    caller shares one implementation [ARCH-13]. Resolution is pure filesystem
    work and cannot stall on process creation [RES-03].

    Propagates the identity helper's contract: returns ``None`` when the
    layout cannot be determined (e.g. outside any git repo). Never fabricates
    an answer by returning the caller's own directory [OBS-08]. Call sites
    that need a path anchor apply an explicit local fallback where that is
    intentional; guard paths must consume ``None`` fail-closed.

    An unimportable ``_worktree_identity`` (hooks dir not on ``sys.path``,
    overlay skew, nested import) degrades to ``None`` rather than raising:
    a guard that crashes is worse than one that cannot determine an answer.
    """
    try:
        from _worktree_identity import primary_workspace_root
    except ImportError:
        # ModuleNotFoundError is a subclass; bare-name import fails when the
        # hooks directory is not on sys.path [identity-import pin].
        return None

    return primary_workspace_root(Path(workspace_root))


def _ambiguity_fallback_disabled() -> bool:
    """True only when WORKBAY_GUARD_AMBIGUITY_FALLBACK is an explicit off token.

    Matching is case-insensitive after stripping surrounding whitespace. The
    empty string is not an off token, so the valve stays enabled by default.
    """
    return os.environ.get("WORKBAY_GUARD_AMBIGUITY_FALLBACK", "").strip().lower() in {
        "0",
        "false",
        "off",
        "no",
    }


def _empty_context(
    primary: str,
    *,
    probe_error: str | None = None,
    resolution_note: str | None = None,
    identity_state: Literal["registered", "none", "unknown"] = "unknown",
) -> ActiveTaskContext:
    return ActiveTaskContext(
        task_ref=None,
        target_worktree=None,
        target_branch=None,
        primary_worktree=primary,
        task_plan_path=None,
        resolution_note=resolution_note,
        probe_error=probe_error,
        identity_state=identity_state,
    )


def _is_sqlite_lock_contention(exc: BaseException) -> bool:
    """True for a transient SQLite locked/busy OperationalError [CARD-10]."""
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    detail = str(exc).lower()
    return "locked" in detail or "busy" in detail


def _context_from_task_entry(
    entry: dict[str, Any],
    primary: str,
    *,
    resolution_note: str | None = None,
) -> ActiveTaskContext | None:
    """Build a context from a ``handoff_state`` row mapping.

    Returns a populated context only for live statuses (see
    ``_LIVE_ACTIVE_STATUSES``). A non-live or unrecognised status is not a
    confident answer — returns None so the caller falls through to the
    authoritative handoff probe rather than emitting a clean negative.
    """
    status = entry.get("status")
    if status not in _LIVE_ACTIVE_STATUSES:
        # Unrecognised / non-live: fall through. Do not claim "known and not
        # active" — that clean negative drops branch isolation silently.
        return None

    task_ref = entry.get("task_ref")
    target_worktree_path = entry.get("target_worktree_path")
    target_branch = entry.get("target_branch")
    task_plan_path = entry.get("task_plan_path")
    return ActiveTaskContext(
        task_ref=str(task_ref) if isinstance(task_ref, str) and task_ref else None,
        target_worktree=(
            str(target_worktree_path) if isinstance(target_worktree_path, str) and target_worktree_path else None
        ),
        target_branch=(str(target_branch) if isinstance(target_branch, str) and target_branch else None),
        primary_worktree=primary,
        task_plan_path=(str(task_plan_path) if isinstance(task_plan_path, str) and task_plan_path else None),
        resolution_note=resolution_note,
        probe_error=None,
        identity_state="registered" if isinstance(task_ref, str) and task_ref else "unknown",
    )


def _handoff_db_path(primary: str) -> Path | None:
    """Locate handoff.db for ``primary`` the way ``RuntimeConfig.for_repo`` does.

    Honors a nonblank ``WORKBAY_HANDOFF_STATE_DIR`` (``~`` expanded, relative
    values anchored at the primary worktree), else ``<primary>/.task-state``.
    Lexical only: no file probes here. Returns None when the override cannot
    be expanded (unresolvable ``~user``) so the caller falls through.
    """
    raw = (os.environ.get(_HANDOFF_STATE_DIR_ENV) or "").strip()
    try:
        state_dir = Path(raw).expanduser() if raw else Path(_DEFAULT_STATE_DIRNAME)
    except RuntimeError:
        return None
    if not state_dir.is_absolute():
        state_dir = Path(primary) / state_dir
    return state_dir / _HANDOFF_DB_FILENAME


def _read_live_rows(db_path: Path, lane_id: str) -> tuple[list[dict[str, Any]], list[str]]:
    """Read live handoff rows (and lane bindings) over one read-only handle.

    Never creates, writes or schema-touches ``handoff.db`` itself: the caller
    checks ``is_file()`` first, the URI carries ``mode=ro``, and ``PRAGMA
    query_only`` rejects any write on the handle. On a WAL-mode database SQLite
    may still create the ``-wal`` / ``-shm`` sidecars to serve a read-only
    open; the database file's bytes and mtime are untouched.
    ``WORKBAY_LANE_ID`` lookups reuse the same handle inside one deferred read
    transaction, so the lane rows and the live rows they are joined against
    come from the same committed state (the authoritative resolver gets that
    from a single JOIN). Errors propagate to the caller, which classifies them;
    the read transaction is discarded by ``close()``.
    """
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=_DB_PROBE_TIMEOUT_S)
    try:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        cursor = conn.execute(_ACTIVE_ROWS_SQL)
        columns = [column[0] for column in cursor.description]
        # Plain zip: ``strict=`` is 3.10+ and the hook floor is 3.9 [API-09],
        # so B905 cannot be honoured here. sqlite3 rows always match
        # cursor.description in length.
        live_rows = [dict(zip(columns, row)) for row in cursor.fetchall()]  # noqa: B905
        lane_task_refs: list[str] = []
        if lane_id:
            lane_task_refs = [str(row[0]) for row in conn.execute(_LANE_TASK_REFS_SQL, (lane_id,)).fetchall() if row[0]]
    finally:
        conn.close()
    return live_rows, lane_task_refs


def _normalize_optional_text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _normalize_path_for_match(path: str) -> str | None:
    # Match shared_primitives._normalize_path_for_match and skip the same
    # unresolvable paths as its workspace resolver.
    try:
        return os.path.normcase(str(Path(path).expanduser().resolve()))
    except (OSError, RuntimeError):
        return None


def _workspace_candidates(
    live_rows: Sequence[dict[str, Any]], primary: str, *, workspace: str | None = None
) -> Sequence[dict[str, Any]] | None:
    """Use the first matched tier: workspace exact/prefix, then primary exact/prefix.

    ``workspace`` is the caller's workspace (the drift guard passes the shell's
    worktree). It is matched exactly first, then as a subdirectory of a row's
    worktree. The hook process's own directory never takes part [SECD-03]:
    a hook started in the primary checkout must not answer with the
    primary's task for a command issued from a feature worktree, and a
    workspace that matches no row must not borrow the row of whatever
    directory the process happens to be in. When ``workspace`` is the
    process directory, the tiers equal the package resolver's (cwd, then the
    primary worktree). An unresolvable workspace cannot be matched, so the
    caller falls through rather than guessing.
    """
    primary_path = _normalize_path_for_match(primary)
    if primary_path is None:
        # RuntimeConfig needs a canonical primary root to open the ledger.
        return None
    workspace_path = None
    if workspace is not None:
        workspace_path = _normalize_path_for_match(workspace)
        if workspace_path is None:
            return None
    targets: dict[str, str | None] = {}
    normalized_targets = []
    for row in live_rows:
        target = _normalize_optional_text(row["target_worktree_path"])
        if not target:
            continue
        if target not in targets:
            targets[target] = _normalize_path_for_match(target)
        normalized = targets[target]
        if normalized is not None:
            normalized_targets.append((row, normalized))

    for candidate in dict.fromkeys((workspace_path, primary_path)):
        if candidate is None:
            continue
        exact = []
        prefix = []
        for row, target in normalized_targets:
            if candidate == target:
                exact.append(row)
            elif candidate.startswith(target + os.sep):
                prefix.append(row)
        if exact or prefix:
            return exact or prefix
    return live_rows


def _resolve_contention(
    candidates: Sequence[dict[str, Any]], primary: str, *, accept_tiebreak: bool
) -> ActiveTaskContext | None:
    """Mirror the package's on-main MAINT demotion and hook tiebreak."""
    contenders = []
    needs_integration_ref = False
    for row in candidates:
        branch = _normalize_optional_text(row["target_branch"])
        if row["task_ref"].startswith("MAINT-") and branch:
            if branch not in {"main", "master"}:
                # The package also recognizes its configured integration
                # ref via Git. The ledger alone cannot classify this branch.
                needs_integration_ref = True
            continue
        contenders.append(row)

    # Two definite contenders already force ambiguity, regardless of Git.
    if len(contenders) < 2:
        if needs_integration_ref:
            return None
        if contenders:
            return _context_from_task_entry(contenders[0], primary)

    if not accept_tiebreak:
        return None
    if contenders:
        if _ambiguity_fallback_disabled():
            # Strict ambiguity needs the package's full diagnostic.
            return None
        chosen = max(candidates, key=lambda row: (_normalize_optional_text(row["updated_at"]), row["task_ref"]))
    else:
        # All candidates are on-main MAINT. The package resolves this even
        # in strict mode and orders the stored timestamps without stripping.
        chosen = max(candidates, key=lambda row: (str(row["updated_at"] or ""), row["task_ref"]))

    refs = ", ".join(sorted(row["task_ref"] for row in candidates))
    note = (
        f"ambiguous active task: chose {chosen['task_ref']} (most recent); "
        f"set WORKBAY_HANDOFF_ACTIVE_TASK to pin; candidates: {refs}"
    )
    return _context_from_task_entry(chosen, primary, resolution_note=note)


def _select_live_row(
    live_rows: Sequence[dict[str, Any]],
    lane_task_refs: Sequence[str],
    primary: str,
    *,
    accept_tiebreak: bool,
    workspace: str | None = None,
) -> ActiveTaskContext | None:
    """Mirror resolve_active_task_ref_ex for the hook's implicit task lookup.

    Order: lane binding, then the ``WORKBAY_HANDOFF_ACTIVE_TASK`` pin, then a
    single live row, then the rows matching ``workspace`` (see
    ``_workspace_candidates``). The package resolver anchors that last step on
    the process directory; here it is anchored on the caller's workspace.
    """
    by_ref = {row["task_ref"]: row for row in live_rows if isinstance(row.get("task_ref"), str) and row["task_ref"]}
    for task_ref in lane_task_refs:
        lane_row = by_ref.get(task_ref)
        if lane_row is not None:
            return _context_from_task_entry(lane_row, primary)

    pinned = os.environ.get(_ACTIVE_TASK_PIN_ENV, "").strip()
    if pinned:
        pinned_row = by_ref.get(pinned)
        if pinned_row is None:
            return None
        return _context_from_task_entry(pinned_row, primary)

    if not live_rows:
        return _empty_context(primary, probe_error=None, identity_state="none")
    if len(live_rows) == 1:
        return _context_from_task_entry(live_rows[0], primary)
    if len(by_ref) != len(live_rows):
        return None
    candidates = _workspace_candidates(live_rows, primary, workspace=workspace)
    if candidates is None:
        return None
    if len(candidates) == 1:
        return _context_from_task_entry(candidates[0], primary)
    return _resolve_contention(candidates, primary, accept_tiebreak=accept_tiebreak)


def _try_load_active_task_from_db(
    workspace_root: Path,
    *,
    presence_only: bool = False,
    accept_tiebreak: bool = False,
) -> ActiveTaskContext | None:
    """Answer from a read-only stdlib sqlite3 query, or None when it cannot.

    Hook fast path [PERF-08]: opens ``handoff.db`` with ``?mode=ro`` and
    ``PRAGMA query_only=ON`` and never imports the handoff package. Returns a
    context only for a confident answer (see ``_select_live_row``). The main
    guard only needs to know whether the ledger has any live rows, so a
    presence-only probe skips lane, pin and workspace resolution. The bounded
    drift probe accepts annotated tiebreaks, while the DB-only prompt advisory
    requires a confident task to recommend a worktree. Returns
    None — fall through to the authoritative handoff probe — when the primary
    worktree is unresolvable, the database file is absent (it is never created
    here [DATA-14]), the file is unreadable / not bootstrapped / corrupt, the
    rows do not identify one task, or the read or selection raises anything
    other than SQLite lock contention. The fast path is an optimisation, so it
    must never crash the fail-closed guard that calls it [API-09].

    Lock contention is the exception: a locked/busy database answers
    ``probe_error="handoff_probe_locked"`` at once, without falling through and
    without importing ``workbay_handoff_mcp``, because the fallback is a
    multi-second package import that would hit the same lock against the
    harness hook timeout [NDM-02][OBS-08]. The token reports contention; it
    does not decide the edit. ``_worktree_drift.py`` owns that policy and
    currently allowlists it.
    """
    primary = _primary_workspace_root(workspace_root)
    if primary is None:
        # Identity could not resolve a primary worktree (import degrade, layout
        # unknown). Do not fabricate an anchor: fall through so a
        # could-not-determine path carries probe_error rather than silence.
        return None
    db_path = _handoff_db_path(primary)
    if db_path is None:
        return None
    try:
        if not db_path.is_file():
            return None
    except OSError:
        return None
    lane_id = "" if presence_only else (os.environ.get(_LANE_ID_ENV) or "").strip()
    try:
        live_rows, lane_task_refs = _read_live_rows(db_path, lane_id)
        if presence_only:
            return _empty_context(primary, identity_state="registered" if live_rows else "none")
        return _select_live_row(
            live_rows,
            lane_task_refs,
            primary,
            accept_tiebreak=accept_tiebreak,
            workspace=os.fspath(workspace_root),
        )
    except sqlite3.Error as exc:
        if _is_sqlite_lock_contention(exc):
            # Fail fast: no fallback, no package import [NDM-02].
            return _empty_context(primary, probe_error="handoff_probe_locked")
        # Not bootstrapped, corrupt, schema skew: the authoritative probe owns
        # those answers.
        return None
    except Exception:
        # Anything else (OSError, interpreter skew such as a TypeError, a bug)
        # is could-not-determine. Fall through to the authoritative probe; a
        # TypeError escaping here would crash the fail-closed drift guard,
        # whose call site only classifies ValueError [API-09].
        return None


def _with_over_budget_probe_error(result: ActiveTaskContext) -> ActiveTaskContext:
    """Label a successful fallback answer that exceeded the wall-clock budget.

    A slow answer is still better than no answer: keep task identity fields and
    surface ``handoff_probe_over_budget`` so the cold path is not silent [OBS-08].
    Paths that already carry a more specific probe_error keep that token.
    """
    if result.probe_error is not None:
        return result
    return ActiveTaskContext(
        task_ref=result.task_ref,
        target_worktree=result.target_worktree,
        target_branch=result.target_branch,
        primary_worktree=result.primary_worktree,
        task_plan_path=result.task_plan_path,
        resolution_note=result.resolution_note,
        probe_error="handoff_probe_over_budget",
        identity_state=result.identity_state,
    )


def _load_active_task_via_handoff(workspace_root: Path) -> ActiveTaskContext:
    """Authoritative handoff-package probe (import + get_handoff_state)."""
    exports = _load_handoff_exports()
    if exports is None:
        primary = _primary_workspace_root(workspace_root)
        if primary is None:
            primary = str(Path(workspace_root).resolve(strict=False))
        return _empty_context(primary, probe_error="handoff_unavailable")
    (
        RuntimeConfig,
        configure_runtime,
        get_handoff_state,
        unresolved_task_context_error,
    ) = exports

    try:
        runtime = RuntimeConfig.for_repo(workspace_root)
        configure_runtime(runtime)
        task_ref_arg = None
        resolution_note = None
        try:
            from workbay_handoff_mcp.shared_primitives import (
                resolve_active_task_ref_for_hook,
            )
            from workbay_handoff_mcp.shared_schema import _get_db_connection

            strict = _ambiguity_fallback_disabled()
            with _get_db_connection() as conn:
                resolution = resolve_active_task_ref_for_hook(conn, strict=strict)
            task_ref_arg = resolution.task_ref
            resolution_note = resolution.tiebreak_note
        except Exception:
            # Resolver is an optimisation: it supplies a task_ref overload for
            # get_handoff_state. When it cannot supply one (import failure, no
            # active task, ambiguity, DB error), fall through to the
            # sections-only call so the existing response-message handler can
            # classify the outcome. Re-raise only when the operator kill switch
            # demands fail-closed (WORKBAY_GUARD_AMBIGUITY_FALLBACK off).
            if _ambiguity_fallback_disabled():
                raise
        # Prefer the task_ref overload when the resolver returned one. Older
        # get_handoff_state callables may not accept task_ref=; fall back to the
        # sections-only signature only for that overload mismatch. Do not wrap
        # the sections-only call: a genuine TypeError from identity must
        # propagate, not be swallowed and re-issued.
        if task_ref_arg:
            try:
                raw = get_handoff_state(task_ref=task_ref_arg, sections="identity")
            except TypeError:
                raw = get_handoff_state(sections="identity")
        else:
            raw = get_handoff_state(sections="identity")
    except Exception as exc:
        if isinstance(exc, unresolved_task_context_error):
            raise
        primary = _primary_workspace_root(workspace_root)
        if primary is None:
            primary = str(Path(workspace_root).resolve(strict=False))
        # Split transient DB lock/busy from generic probe failure so the drift
        # guard can allowlist only the environmental case. With the protocol
        # sys.path leg, bare python3 now reaches the real probe; a locked DB
        # must not hard-block every Edit/Write [CARD-10]. Unrecognised / other
        # exceptions stay handoff_probe_failed (still blocking) [AGT-10].
        probe_error = "handoff_probe_failed"
        if _is_sqlite_lock_contention(exc):
            probe_error = "handoff_probe_locked"
        return ActiveTaskContext(
            task_ref=None,
            target_worktree=None,
            target_branch=None,
            primary_worktree=primary,
            probe_error=probe_error,
        )

    try:
        parsed = json.loads(raw) if isinstance(raw, str) else raw
    except json.JSONDecodeError:
        return ActiveTaskContext(
            task_ref=None,
            target_worktree=None,
            target_branch=None,
            primary_worktree=str(Path(runtime.workspace_root).resolve(strict=False)),
            probe_error="handoff_json_invalid",
        )

    if isinstance(parsed, dict) and parsed.get("ok") is False:
        error = parsed.get("error")
        if not isinstance(error, str):
            data = parsed.get("data")
            if isinstance(data, dict) and isinstance(data.get("error"), str):
                error = data.get("error")
        if isinstance(error, str) and ("Ambiguous active task" in error or "No active task in handoff_state" in error):
            # Return a probe_error token rather than raise: evaluate_payload
            # would convert ValueError into an unconditional block, and
            # ambiguous active task is a recurring recoverable state (make
            # task-reap) that must not hard-block every Edit/Write [CARD-10].
            return ActiveTaskContext(
                task_ref=None,
                target_worktree=None,
                target_branch=None,
                primary_worktree=str(Path(runtime.workspace_root).resolve(strict=False)),
                probe_error="handoff_probe_ambiguous",
                resolution_note=error,
            )

    data = parsed.get("data") if isinstance(parsed, dict) else None
    active = data.get("active") if isinstance(data, dict) else None
    if not isinstance(active, dict):
        # Package answered but identity envelope lacked an active object —
        # could not determine from the probe payload [OBS-08].
        return ActiveTaskContext(
            task_ref=None,
            target_worktree=None,
            target_branch=None,
            primary_worktree=str(Path(runtime.workspace_root).resolve(strict=False)),
            probe_error="handoff_active_missing",
            identity_state=(
                "none"
                if isinstance(parsed, dict)
                and parsed.get("ok") is True
                and isinstance(data, dict)
                and "active" in data
                and data["active"] is None
                else "unknown"
            ),
        )

    task_ref = active.get("task_ref")
    target_worktree_path = active.get("target_worktree_path")
    target_branch = active.get("target_branch")
    task_plan_path = active.get("task_plan_path")
    return ActiveTaskContext(
        task_ref=str(task_ref) if isinstance(task_ref, str) and task_ref else None,
        target_worktree=(
            str(target_worktree_path) if isinstance(target_worktree_path, str) and target_worktree_path else None
        ),
        target_branch=(str(target_branch) if isinstance(target_branch, str) and target_branch else None),
        primary_worktree=str(runtime.workspace_root),
        task_plan_path=(str(task_plan_path) if isinstance(task_plan_path, str) and task_plan_path else None),
        resolution_note=resolution_note,
        probe_error=None,
        identity_state=(
            "registered"
            if isinstance(parsed, dict) and parsed.get("ok") is True and isinstance(task_ref, str) and task_ref
            else "unknown"
        ),
    )


def _load_bounded_handoff(workspace_root: Path, deadline: float) -> ActiveTaskContext:
    """Run the cold identity probe in a worker that can be interrupted."""

    def failed_context(probe_error: str) -> ActiveTaskContext:
        primary = _primary_workspace_root(workspace_root) or str(workspace_root)
        return _empty_context(primary, probe_error=probe_error)

    # The package resolver tiers on its process directory, so the worker runs
    # in the caller's workspace, not in this hook's directory [SECD-03]. A
    # workspace that is not a directory cannot host it: the launch fails and
    # the probe answers handoff_probe_failed rather than this hook's row.
    workspace = os.path.abspath(workspace_root)
    separate_group = os.name == "posix"
    try:
        with subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), workspace],
            cwd=workspace,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            start_new_session=separate_group,
        ) as worker:
            try:
                output, _ = worker.communicate(timeout=deadline)
            except subprocess.TimeoutExpired:
                if separate_group:
                    try:
                        os.killpg(worker.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                else:
                    worker.kill()
                return failed_context("handoff_probe_deadline_exceeded")
    except OSError:
        return failed_context("handoff_probe_failed")

    if worker.returncode == 0:
        try:
            response = json.loads(output)
            if isinstance(response, dict) and "context" in response:
                return ActiveTaskContext(**response["context"])
        except (ValueError, TypeError):
            pass
        else:
            if isinstance(response, dict) and isinstance(response.get("error"), str):
                raise ValueError(response["error"])
    return failed_context("handoff_probe_failed")


def _is_process_directory(workspace_root: Path) -> bool:
    """True when ``workspace_root`` names this process's working directory."""
    try:
        cwd = os.getcwd()
    except OSError:
        return False
    here = _normalize_path_for_match(cwd)
    return here is not None and here == _normalize_path_for_match(os.fspath(workspace_root))


def _anchored_on_workspace(result: ActiveTaskContext, workspace_root: Path) -> ActiveTaskContext:
    """Keep the in-process package's task choice from following this process's directory.

    The package resolver breaks a workspace tie by the process directory
    (``os.getcwd()``), not by the caller's workspace. When the two differ and
    the read-only ledger can name the workspace's task (the same annotated
    tiebreak the bounded form uses, whose worker runs in the workspace), that
    answer replaces the package's, which may name the process directory's row
    [SECD-03]. When they are the same directory, or the ledger cannot answer,
    the package's answer stands unchanged.
    """
    if result.probe_error is not None or not result.task_ref or _is_process_directory(workspace_root):
        return result
    anchored = _try_load_active_task_from_db(workspace_root, accept_tiebreak=True)
    if anchored is None or anchored.probe_error is not None or not anchored.task_ref:
        return result
    return anchored


def _load_active_task(
    workspace_root: Path, *, edit_deadline: float | None = None, presence_only: bool = False
) -> ActiveTaskContext:
    # Read-only handoff.db query first; never import the package when it
    # answered — including a verified clean negative and the fail-fast
    # handoff_probe_locked token. None (no DB, unbootstrapped, ambiguous,
    # unexpected non-lock error) falls through to the authoritative probe
    # [PERF-08][NDM-02].
    if presence_only:
        fast = _try_load_active_task_from_db(workspace_root, presence_only=True)
    elif edit_deadline is not None:
        fast = _try_load_active_task_from_db(workspace_root, accept_tiebreak=True)
    else:
        fast = _try_load_active_task_from_db(workspace_root)
    if fast is not None:
        return fast

    if edit_deadline is not None:
        return _load_bounded_handoff(workspace_root, min(edit_deadline, _handoff_fallback_budget_s(edit_deadline)))

    # DB probe could not answer: measure the whole handoff fallback (import +
    # get_handoff_state). Cannot preempt an in-process import, so over-budget
    # is observability rather than a hard interrupt [OBS-08].
    started = time.monotonic()
    budget = _handoff_fallback_budget_s()
    result = _load_active_task_via_handoff(workspace_root)
    if not presence_only:
        result = _anchored_on_workspace(result, workspace_root)
    if (time.monotonic() - started) > budget:
        return _with_over_budget_probe_error(result)
    return result


def _workspace_root() -> Path:
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except Exception:
        return Path.cwd()
    if proc.returncode == 0 and proc.stdout.strip():
        return Path(proc.stdout.strip())
    return Path.cwd()


def _canonical_target_worktree(target_worktree_path: str | None) -> str | None:
    if not target_worktree_path:
        return None
    # expanduser raises RuntimeError when ~user cannot be resolved; treat as
    # uncanonicalizable rather than crashing the hook [CON-11].
    try:
        return str(Path(target_worktree_path).expanduser().resolve(strict=False))
    except (RuntimeError, OSError, ValueError):
        return None


if __name__ == "__main__":
    # Keep import/probe diagnostics out of the worker's JSON response.
    try:
        with redirect_stdout(sys.stderr):
            context = _load_active_task_via_handoff(Path(sys.argv[1]))
    except ValueError as exc:
        print(json.dumps({"error": str(exc)}))
    else:
        print(json.dumps({"context": asdict(context)}))
