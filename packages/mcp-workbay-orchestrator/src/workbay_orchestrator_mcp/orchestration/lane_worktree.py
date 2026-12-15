"""Lane worktree presence + re-materialization (single shared helper).

LANE WORKTREE RE-MATERIALIZATION CONTRACT v1

1. A missing lane worktree is RECOVERABLE whenever the lane branch ref still
   resolves in the primary repository. Recover with
   ``git worktree add <path> <branch>`` and continue. An admitted planned lane
   can also create a missing branch from its resolved creation base. An existing
   *empty* non-worktree directory is the same recoverable shape (``git worktree add``
   accepts empty dirs; this is the leftover a worktree sweep leaves behind).
2. Recovery is IDEMPOTENT — already-present registered worktrees are a no-op
   success. A non-empty non-worktree occupier (including a dir with only
   dotfiles) remains a typed ``occupied_non_worktree`` refusal.
3. Recovery is NEVER silent — warning log + explicit result flag.
4. Impossible recovery returns a typed ``outcome`` (never bare ok:false).
5. Dispatch shares this implementation for checkout recovery. Planned previews
   use the same presence and ref checks without claiming the lane. [ARCH-13]
"""

from __future__ import annotations

import fcntl
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import time
import uuid
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from workbay_orchestrator_mcp.lanes_support import TERMINAL_LANE_STATUSES

from .worker_lock import release_worker_lock, try_acquire_worker_lock

_logger = logging.getLogger(__name__)

# Typed refusal when re-materialization is impossible (contract item 4).
# Distinct from generic ``error`` so callers can branch on this mode without
# parsing free-text messages. Registered in PASS_OUTCOMES +
# PASS_OUTCOME_TO_WORKER_REPORT (maps to failed). Structural lock failure
# (unavailable / unresolved path) stays here — retry will not clear EACCES
# or a missing lock path (Release It! ch. 5 unbounded retry).
OUTCOME_WORKTREE_UNRECOVERABLE = "worktree_unrecoverable"
# Peer holds the worker flock. Flock contention cannot deadlock: the owner
# makes progress and releases. Retryable / non-terminal — not a first-failure.
OUTCOME_WORKTREE_CLAIM_HELD = "worktree_claim_held"

# Explicit result flag naming that recovery ran (contract item 3). [OBS-08]
# Operator receipt on the emitted API payload — not a recovery control plane;
# no production reader gates on this key (see LANE-REPORT).
REMATERIALIZED_FLAG = "worktree_rematerialized"

# Structured refusal modes under the single typed outcome. Distinguishes
# recovery failure branches without free-text substring matching. [NAME-05]
FAILURE_EMPTY_BRANCH = "empty_branch"
FAILURE_PRIMARY_MISSING = "primary_missing"
FAILURE_BRANCH_UNRESOLVABLE = "branch_unresolvable"
FAILURE_BASE_REF_UNRESOLVABLE = "base_ref_unresolvable"
FAILURE_OCCUPIED_NON_WORKTREE = "occupied_non_worktree"
FAILURE_GIT_WORKTREE_ADD = "git_worktree_add_failed"
FAILURE_SURFACE_EXCLUDE = "surface_exclude_failed"
FAILURE_BRANCH_MISMATCH = "branch_mismatch"
# A different LIVE lane already owns this worktree_path (cross-task
# enumeration + resolved path compare). Branch-identity alone cannot catch
# same-path + same-branch dual occupancy
# (EXECMODE-REMAT-NO-SHARED-PATH-OWNERSHIP-01).
FAILURE_SHARED_PATH_OWNED = "shared_path_owned"
# Reaper holds worker-<lane>.lock as claim=reaping from the authorizing
# liveness sample through CAS close. Rematerialize must take the same flock
# and refuse while that claim is live; otherwise a missing worktree can be
# rebuilt in the recency-probe → close window.
FAILURE_REAPING_CLAIM_HELD = "reaping_claim_held"
# Distinct from claim-held: the worker flock could not be taken because the
# lock file/path was unusable (EMFILE, EACCES, …), not because a peer held it.
# Rematerialize must refuse here too; fail-open lets dispatch rebuild a lane
# the reaper is about to close.
FAILURE_WORKER_LOCK_UNAVAILABLE = "worker_lock_unavailable"
# Restore refused after the planned row was already claimed. The original
# materialization failure is not enough: the claim stays until absence of
# both the path and the git registration is positively known.
FAILURE_REMATERIALIZATION_RESTORE_REFUSED = "rematerialization_restore_refused"
# Porcelain `git worktree list` runs while the rematerialize flock is held.
# A few seconds bounds that wait; timeout is not evidence the checkout is gone.
GIT_WORKTREE_LIST_TIMEOUT_SECONDS = 5.0
GIT_WORKTREE_LIST_TIMEOUT_CAUSE = "git_worktree_list_timeout"
GIT_REF_TIMEOUT_SECONDS = 5.0
GIT_WORKTREE_ADD_TIMEOUT_SECONDS = 120.0
GIT_WORKTREE_REMOVE_TIMEOUT_SECONDS = 5.0
_REMAT_CLAIM_KIND = "rematerialize"
_REMAT_CLAIM_BARRIER_ENV = "WORKBAY_TEST_REMAT_CLAIM_BARRIER"
_REMAT_PRECLAIM_BARRIER_ENV = "WORKBAY_TEST_REMAT_PRECLAIM_BARRIER"

# Terminal statuses are NOT live for the ownership guard. Reclaim refuses on
# any row at a path (destructive); ensure must allow path reuse after the
# previous lane is closed/merged/closed_stale. Live = not in this set.
# Observed open vocabulary on lane rows: planned, active, blocked, review,
# merged, closed, closed_stale (LANE_STATUSES in handoff lanes_recording).
_TERMINAL_LANE_STATUSES = TERMINAL_LANE_STATUSES

# path_share_scope values — honest about the owner universe consulted.
# Success is global resolved-path equality over a fully-paged lane sweep,
# not exact-string SQL matching.
PATH_SHARE_SCOPE_RESOLVED = "global_resolved_path_equality"
PATH_SHARE_SCOPE_SHARED_REVIEW_SAME_BRANCH = "shared_review_same_branch"
PATH_SHARE_SCOPE_LOOKUP_UNAVAILABLE = "lookup_unavailable"
# Back-compat alias for any external reader that still names the round-1 token.
PATH_SHARE_SCOPE_EXACT = PATH_SHARE_SCOPE_RESOLVED

# Keyset page size for the ownership sweep. Handoff list_lanes defaults to
# 100; a single page silently truncates repos with more lane rows.
_LIST_LANES_PAGE_SIZE = 100
# Runaway guard so a broken has_more contract cannot loop forever.
_LIST_LANES_MAX_PAGES = 10_000


def _worker_lock_path_for_lane(lane_id: str) -> Path | None:
    """Return the worker flock path, or None when no path can be formed.

    An empty ``lane_id`` returns ``None`` before consulting the runtime; the
    caller must re-check ``_runtime_is_configured()`` rather than treating
    that ``None`` as genuine absence of a shared runtime. After a non-empty
    key, ``None`` means unconfigured or unimportable runtime, so there is
    no claim to coordinate against. A configured runtime whose path cannot
    be resolved must not be folded into that meaning: ``AttributeError``, a
    missing ``state_dir``, and similar bugs propagate so the caller can
    refuse the same way the reaper refuses ``worker_lock_path_unresolved``.
    """
    key = (lane_id or "").strip()
    if not key:
        return None
    try:
        from workbay_handoff_mcp import (  # noqa: PLC0415
            RuntimeNotConfiguredError,
            get_runtime_config,
        )
    except ImportError:
        return None
    try:
        cfg = get_runtime_config()
    except RuntimeNotConfiguredError:
        return None
    return Path(cfg.state_dir) / f"worker-{key}.lock"


def _runtime_is_configured() -> bool:
    """True when a handoff runtime is present, including a broken one.

    Used to tell "no runtime, skip coordination" from "runtime is configured
    but the lock path helper returned None" — the empty-detail hole.
    """
    try:
        from workbay_handoff_mcp import (  # noqa: PLC0415
            RuntimeNotConfiguredError,
            get_runtime_config,
        )
    except ImportError:
        return False
    try:
        get_runtime_config()
    except RuntimeNotConfiguredError:
        return False
    except Exception:  # noqa: BLE001 — configured-but-broken still needs a claim
        return True
    return True


def _write_rematerialize_claim_payload(handle: Any) -> None:
    payload = {
        "pid": os.getpid(),
        "claim": _REMAT_CLAIM_KIND,
        "heartbeat_ts": time.time(),
    }
    try:
        handle.seek(0)
        handle.truncate()
        handle.write(json.dumps(payload))
        handle.flush()
        os.fsync(handle.fileno())
    except OSError:
        pass


def _wait_rematerialize_test_barrier(env_var: str) -> None:
    """Park at a named test barrier so a race window can be driven on purpose.

    Inert unless ``env_var`` names a directory. Tests touch ``go`` inside it to
    release the waiter. Two windows need barriers on the recovery path — before
    the claim flock and after it — so each gets its own env var.
    """
    raw = os.environ.get(env_var)
    if not raw or not str(raw).strip():
        return
    barrier = Path(str(raw).strip())
    try:
        barrier.mkdir(parents=True, exist_ok=True)
        (barrier / f"ready.{os.getpid()}").touch()
        go = barrier / "go"
        deadline = time.monotonic() + 30.0
        while not go.exists():
            if time.monotonic() >= deadline:
                break
            time.sleep(0.005)
    except OSError:
        return


def _rematerialize_claim_barrier() -> None:
    _wait_rematerialize_test_barrier(_REMAT_CLAIM_BARRIER_ENV)


def _rematerialize_preclaim_barrier() -> None:
    _wait_rematerialize_test_barrier(_REMAT_PRECLAIM_BARRIER_ENV)


def _try_acquire_rematerialize_claim(lane_id: str) -> tuple[Any | None, str]:
    """Non-blocking exclusive flock of the lane worker lock.

    Empty detail means there is no shared runtime to coordinate (skip).
    ``worker_lock_held`` means a reaper or live worker owns the claim.
    ``worker_lock_path_unresolved`` matches the reaper: a runtime is
    configured but the lock path could not be resolved. Any other
    non-empty detail is lock-unavailable; the caller must refuse.
    """
    try:
        path = _worker_lock_path_for_lane(lane_id)
    except Exception:  # noqa: BLE001 — configured runtime, unresolvable path
        return (None, "worker_lock_path_unresolved")
    if path is None:
        if _runtime_is_configured():
            return (None, "worker_lock_path_unresolved")
        return (None, "")
    handle = None
    try:
        handle = try_acquire_worker_lock(path)
        if handle is None:
            return (None, "worker_lock_held")
        _write_rematerialize_claim_payload(handle)
        _rematerialize_claim_barrier()
        return (handle, "")
    except OSError as exc:
        if handle is not None:
            release_worker_lock(handle)
        return (None, f"worker_lock_unavailable:{exc}")
    except BaseException:
        if handle is not None:
            release_worker_lock(handle)
        raise


def _release_rematerialize_claim(handle: Any) -> None:
    release_worker_lock(handle)


@dataclass(frozen=True)
class EnsureLaneWorktreeResult:
    """Outcome of :func:`ensure_lane_worktree`.

    ``ok=True`` means the worktree path is present and usable (already was, or
    was re-materialized this call). ``ok=False`` means recovery is impossible;
    ``outcome`` then carries the typed refusal string and ``failure_kind``
    names which recovery branch failed.

    ``path_share_scope`` / ``shared_path_lookup_error`` make the shared-path
    ownership guard observable. A lookup error deliberately does **not**
    refuse (wedging every ensure on a skewed handoff install is worse than
    a defence-in-depth check not running); the branch-identity check still
    stands. Empty ``lane_id`` with a conflicting live owner *does* refuse —
    that asymmetry is intentional.
    """

    ok: bool
    worktree_path: Path
    rematerialized: bool = False
    outcome: str | None = None
    error: str | None = None
    failure_kind: str | None = None
    path_share_scope: str | None = None
    shared_path_lookup_error: str | None = None
    provisioned: list[str] = field(default_factory=list)
    provision_skipped: list[dict[str, str]] = field(default_factory=list)


def _git(
    cwd: Path,
    *args: str,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run git with default deadlines for ref and worktree mutations."""
    if timeout is None:
        if args[:2] == ("worktree", "add"):
            timeout = GIT_WORKTREE_ADD_TIMEOUT_SECONDS
        elif args[:2] == ("worktree", "remove"):
            timeout = GIT_WORKTREE_REMOVE_TIMEOUT_SECONDS
        elif args and args[0] in {"branch", "update-ref"}:
            timeout = GIT_REF_TIMEOUT_SECONDS
    run_kwargs: dict[str, Any] = {
        "capture_output": True,
        "text": True,
        "check": False,
    }
    if timeout is not None:
        run_kwargs["timeout"] = timeout
    return subprocess.run(["git", "-C", str(cwd), *args], **run_kwargs)


def _branch_resolves(primary: Path, branch: str) -> bool:
    """Check the exact local head, without Git's revision-name search."""
    return _git(primary, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}").returncode == 0


def _resolve_base_commit(primary: Path, ref: str) -> str | None:
    proc = _git(primary, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}")
    if proc.returncode != 0:
        return None
    return proc.stdout.strip() or None


def _provision_lane_surfaces(primary: Path, path: Path) -> tuple[list[str], list[dict[str, str]]]:
    """Ensure untracked protocol surfaces are symlinked into a lane worktree.

    Provisioning is receipt-driven and best-effort: a successfully created git
    worktree stays usable even when a primary surface is absent or a target is
    unexpectedly occupied. Every skip carries a stable typed reason so callers
    do not need to parse log text. Exclude registration failure is fatal to
    materialization; roll back only links created by this call. [ARCH-13] [RES-07]
    """
    provisioned: list[str] = []
    skipped: list[dict[str, str]] = []
    ignored: list[str] = []

    for surface in ("Makefile.d", ".venv"):
        if surface == ".venv" and os.environ.get("WORKBAY_LANE_VENV_MODE", "").strip().lower() == "none":
            skipped.append({"surface": surface, "reason": "disabled_by_env"})
            continue

        source = primary / surface
        destination = path / surface
        if not source.exists():
            skipped.append({"surface": surface, "reason": "primary_missing"})
            continue

        if destination.exists() or destination.is_symlink():
            if destination.is_symlink() and _paths_equivalent(destination, source):
                ignored.append(surface)
                continue
            else:
                skipped.append({"surface": surface, "reason": "target_occupied"})
            continue

        try:
            destination.symlink_to(source, target_is_directory=True)
        except OSError as exc:
            skipped.append({"surface": surface, "reason": "symlink_failed"})
            _logger.warning(
                "lane surface provisioning failed surface=%s path=%s source=%s error=%s",
                surface,
                destination,
                source,
                exc,
            )
            continue
        provisioned.append(surface)
        ignored.append(surface)

    if ignored:
        try:
            proc = _git(path, "rev-parse", "--git-path", "info/exclude")
            if proc.returncode != 0 or not proc.stdout.strip():
                raise OSError(proc.stderr.strip() or "cannot resolve info/exclude")
            # Git resolves this to the common git dir for linked worktrees;
            # their private git-dir/info/exclude is not consulted by Git.
            exclude = path / proc.stdout.strip()
            exclude.parent.mkdir(parents=True, exist_ok=True)
            with exclude.open("a+", encoding="utf-8") as handle:
                # Multiple lanes can provision against the same exclude file.
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                handle.seek(0)
                existing = handle.read()
                lines = set(existing.splitlines())
                missing = [f"/{surface}" for surface in ignored if f"/{surface}" not in lines]
                if missing:
                    if existing and not existing.endswith("\n"):
                        handle.write("\n")
                    handle.write("\n".join(missing) + "\n")
                    handle.flush()
        except (OSError, UnicodeError) as exc:
            for surface in provisioned[:]:
                destination = path / surface
                try:
                    if destination.is_symlink() and _paths_equivalent(destination, primary / surface):
                        destination.unlink()
                    provisioned.remove(surface)
                except OSError as cleanup_exc:
                    skipped.append({"surface": surface, "reason": "rollback_failed"})
                    _logger.warning("lane surface rollback failed path=%s error=%s", destination, cleanup_exc)
            skipped.extend({"surface": surface, "reason": "exclude_failed"} for surface in ignored)
            _logger.warning("lane surface exclude registration failed path=%s error=%s", path, exc)

    return provisioned, skipped


def _is_git_worktree(path: Path) -> bool:
    """True when *path* is a usable git working tree (regular repo or linked worktree).

    Linked worktrees store a ``.git`` *file*; regular checkouts use a ``.git``
    directory. Either must pass ``git rev-parse --is-inside-work-tree``.
    """
    if not path.is_dir():
        return False
    git_meta = path / ".git"
    if not git_meta.exists():
        return False
    proc = _git(path, "rev-parse", "--is-inside-work-tree")
    return proc.returncode == 0 and (proc.stdout or "").strip().lower() == "true"


def _is_empty_directory(path: Path) -> bool:
    """True when *path* is a directory with no entries at all (including dotfiles).

    Matches ``git worktree add`` semantics: an empty directory is accepted; a
    directory that contains only dotfiles is refused with ``path already exists``.
    """
    if not path.is_dir():
        return False
    return next(path.iterdir(), None) is None


def _worktree_root_from_gitdir_record(recorded: str, admin_entry: Path) -> Path | None:
    """Resolve the worktree root from a ``gitdir`` file value.

    The ``gitdir`` file under ``<common>/worktrees/<name>/`` holds the path of
    that worktree's ``.git`` file (usually ``<worktree>/.git``). Relative values
    are resolved against the admin entry. Returns ``None`` when unusable.
    Never raises. [RES-13]
    """
    raw = (recorded or "").strip()
    if not raw:
        return None
    try:
        gitdir_path = Path(raw)
        if not gitdir_path.is_absolute():
            gitdir_path = admin_entry / gitdir_path
        # Prefer resolve(); fall back to absolute() when the target is absent.
        try:
            gitdir_path = gitdir_path.resolve()
        except OSError:
            gitdir_path = gitdir_path.absolute()
        if gitdir_path.name == ".git":
            return gitdir_path.parent
        return gitdir_path
    except (OSError, ValueError, RuntimeError):
        return None


def _paths_equivalent(a: Path, b: Path) -> bool:
    """True when *a* and *b* name the same filesystem path (best-effort)."""
    try:
        return a.resolve() == b.resolve()
    except OSError:
        return str(a) == str(b)


def _prune_stale_worktree_registration(primary: Path, path: Path) -> None:
    """Drop only the admin registration for *path*, never sibling worktrees.

    Repo-wide ``git worktree prune`` is intentionally not used: it would drop
    every prunable registration in the primary, including a sibling lane whose
    directory is only temporarily unavailable (external volume asleep, NFS
    unmount, directory moved). That leaves the sibling's files on disk but
    makes ``_is_git_worktree`` false permanently — and an operator clearing the
    "broken" path destroys uncommitted work. [RES-13] [CON-22]

    Behaviourally required for the wiped-path incident shape: a stale admin
    entry for *path* blocks ``git worktree add``. Remove only the matching
    ``<common-dir>/worktrees/<name>/`` entry when *path* is absent or not a
    valid worktree. Missing ``worktrees/``, unreadable/truncated ``gitdir``
    files, and relative/symlinked paths must not raise — recovery paths never
    throw.
    """
    try:
        if path.exists() and _is_git_worktree(path):
            return

        proc = _git(primary, "rev-parse", "--git-common-dir")
        if proc.returncode != 0:
            return
        common_raw = (proc.stdout or "").strip()
        if not common_raw:
            return
        common = Path(common_raw)
        if not common.is_absolute():
            common = primary / common
        try:
            common = common.resolve()
        except OSError:
            common = common.absolute()

        worktrees_dir = common / "worktrees"
        if not worktrees_dir.is_dir():
            return

        target = path
        try:
            target = path.resolve()
        except OSError:
            target = path.absolute()

        try:
            entries = list(worktrees_dir.iterdir())
        except OSError:
            return

        for entry in entries:
            try:
                if not entry.is_dir():
                    continue
            except OSError:
                continue
            gitdir_file = entry / "gitdir"
            try:
                recorded = gitdir_file.read_text(encoding="utf-8")
            except OSError:
                continue
            worktree_root = _worktree_root_from_gitdir_record(recorded, entry)
            if worktree_root is None:
                continue
            if not _paths_equivalent(worktree_root, target):
                continue
            # Matched the target path's admin entry — remove only this one.
            if path.exists() and _is_git_worktree(path):
                return
            # Honour git's own lock marker (``git worktree lock``). Existence
            # only — do not read the reason, do not unlock, do not raise. A
            # locked registration must survive so ``git worktree add`` refuses
            # with the safe typed FAILURE_GIT_WORKTREE_ADD path instead of
            # orphaning uncommitted work on a temporarily-missing tree.
            try:
                if (entry / "locked").exists():
                    return
            except OSError:
                return
            shutil.rmtree(entry, ignore_errors=True)
            return
    except (OSError, ValueError, RuntimeError, TypeError):
        # Recovery path: never surface unexpected errors to the caller.
        return


def _read_checked_out_branch(path: Path) -> tuple[bool, str]:
    """Read the branch checked out at *path*.

    Returns ``(True, name)`` on success. Detached HEAD yields
    ``(True, "HEAD")`` (git ``--abbrev-ref``). Returns ``(False, detail)`` when
    the git read itself fails — callers must refuse, not fail open. [DATA-14]
    """
    proc = _git(path, "rev-parse", "--abbrev-ref", "HEAD")
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip() or f"exit {proc.returncode}"
        return False, detail
    return True, (proc.stdout or "").strip()


def _unrecoverable(path: Path, error: str, failure_kind: str) -> EnsureLaneWorktreeResult:
    return EnsureLaneWorktreeResult(
        ok=False, worktree_path=path, outcome=OUTCOME_WORKTREE_UNRECOVERABLE, error=error, failure_kind=failure_kind
    )


def _inspect_lane_checkout(path: Path, branch: str, lane_label: str) -> tuple[bool, EnsureLaneWorktreeResult | None]:
    if _is_git_worktree(path):
        if not branch:
            return True, None  # Historical behavior for a present checkout.
        ok_read, found = _read_checked_out_branch(path)
        if not ok_read:
            error = f"Lane worktree for lane '{lane_label}' has an unreadable checked-out branch at {path}: {found}"
        elif found != branch or found == "HEAD":
            error = f"Lane worktree for lane '{lane_label}' is checked out on '{found}', expected '{branch}' ({path})"
        else:
            return True, None
        return False, _unrecoverable(path, error, FAILURE_BRANCH_MISMATCH)
    if os.path.lexists(path) and not _is_empty_directory(path):
        error = f"Lane worktree path for lane '{lane_label}' is occupied by a non-worktree path: {path}"
        return False, _unrecoverable(path, error, FAILURE_OCCUPIED_NON_WORKTREE)
    return False, None


def _resolve_materialization_tip(
    primary: Path, path: Path, branch: str, base_ref: str, lane_label: str
) -> tuple[str | None, bool, EnsureLaneWorktreeResult | None]:
    if branch == "HEAD" or branch.startswith(("-", "refs/")) or re.fullmatch(r"[0-9a-fA-F]{40}", branch):
        return None, False, _unrecoverable(path, f"Invalid lane branch name: {branch!r}", FAILURE_BRANCH_UNRESOLVABLE)
    branch_check = _git(primary, "check-ref-format", "--branch", branch)
    if branch_check.returncode != 0 or branch_check.stdout.strip() != branch:
        return None, False, _unrecoverable(path, f"Invalid lane branch name: {branch!r}", FAILURE_BRANCH_UNRESOLVABLE)

    if _branch_resolves(primary, branch):
        tip = _resolve_base_commit(primary, f"refs/heads/{branch}")
        if tip is not None:
            return tip, False, None
    elif base_ref:
        tip = None if branch == base_ref.removeprefix("refs/heads/") else _resolve_base_commit(primary, base_ref)
        if tip is not None:
            return tip, True, None
        error = (
            f"Lane worktree for lane '{lane_label}' cannot be created at {path} (base ref does not resolve: {base_ref})"
        )
        return None, False, _unrecoverable(path, error, FAILURE_BASE_REF_UNRESOLVABLE)
    error = f"Lane worktree does not exist for lane '{lane_label}': {path} (branch ref does not resolve: {branch})"
    return None, False, _unrecoverable(path, error, FAILURE_BRANCH_UNRESOLVABLE)


def preview_lane_worktree(
    *, primary_repo: Path, worktree_path: Path, branch: str, base_ref: str | None, lane_id: str
) -> EnsureLaneWorktreeResult:
    """Check a planned checkout without claiming the row or changing Git or the path."""
    if not branch:
        return _unrecoverable(worktree_path, f"No branch ref for planned lane '{lane_id}'.", FAILURE_EMPTY_BRANCH)
    present, refusal = _inspect_lane_checkout(worktree_path, branch, lane_id)
    if not present and refusal is None:
        _, _, refusal = _resolve_materialization_tip(primary_repo, worktree_path, branch, base_ref or "", lane_id)
    return refusal if refusal is not None else EnsureLaneWorktreeResult(ok=True, worktree_path=worktree_path)


def _list_lanes(
    *,
    after_id: int | None = None,
    limit: int = _LIST_LANES_PAGE_SIZE,
    conn: sqlite3.Connection | None = None,
    exclude_terminal: bool = False,
) -> dict[str, Any]:
    """One keyset page of every ``worktree_lanes`` row (cross-task).

    Function-local import (PLAN0181-S2GATE2-MODULE-LEVEL-XPKG-IMPORT-01): a
    skewed handoff install must not fail the entire ``lane_worktree`` import
    surface at load time.

    Assignment directed ``list_lanes(task_ref=None)`` as the cross-task
    primitive. Verified false: ``list_lanes`` always binds
    ``WHERE task_ref = ?`` after resolving the active task
    (``lanes_recording.list_lanes``), so ``task_ref=None`` is active-task
    only. Residual (a) — same ``lane_id`` on two live tasks sharing one
    path — and blocker 2 (resolved vs stored path spellings) both require
    the full row universe. This wrapper therefore pages the whole table
    with the same keyset contract ``list_lanes`` exposes (``after_id=None``
    first page, ``has_more`` / ``next_after_id``), via the same DB helpers
    ``list_lanes_by_worktree_path`` already uses, without a path or task
    filter. Callers that need path-equality across spellings compare with
    ``_paths_equal`` after reading.

    ``has_more`` is computed from the **raw** SQLite fetch count (before the
    dict conversion filter) so a malformed conversion on a full page cannot
    silently clear the continuation bit. Rows that fail ``isinstance(..., dict)``
    are dropped here and counted in ``dropped_non_dict`` so the sweep can stamp
    rather than treat a narrowed universe as complete. Pass ``conn`` to reuse
    one connection across a multi-page sweep (cost); omit it for a one-shot page.

    ``exclude_terminal=True`` drops rows whose stored ``status`` is exactly one
    of ``TERMINAL_LANE_STATUSES`` (``closed`` / ``closed_stale`` / ``merged``)
    in SQL, so a sweep that only acts on live rows does not page the whole
    terminal history [PERF-05]. The same predicate binds both the ``COUNT``
    and the page fetch, so ``total_matching`` stays the completeness oracle
    for the filtered universe. ``NULL`` / unknown statuses are kept (fail
    toward the caller's own triage, never silently hidden). Default ``False``
    is the unfiltered table, byte-for-byte the prior query.
    """
    # Import list_lanes so a missing handoff symbol still surfaces as
    # ImportError at call time (proceed-and-stamp), even though the body
    # must not use its task-scoped filter for the ownership universe.
    from workbay_handoff_mcp.lanes_recording import list_lanes as _list_lanes_sym  # noqa: PLC0415, F401
    from workbay_handoff_mcp.shared_primitives import _row_to_dict  # noqa: PLC0415
    from workbay_handoff_mcp.shared_schema import _get_db_connection  # noqa: PLC0415

    page_limit = max(1, int(limit))
    # Terminal filter: identical predicate on COUNT and page so total_matching
    # remains a valid completeness oracle. ``status IS NULL`` is kept because
    # ``NULL NOT IN (...)`` is NULL (would silently drop the row).
    if exclude_terminal:
        terminal_params: tuple[str, ...] = tuple(sorted(_TERMINAL_LANE_STATUSES))
        placeholders = ", ".join("?" for _ in terminal_params)
        status_clause = f"(status IS NULL OR status NOT IN ({placeholders}))"
    else:
        terminal_params = ()
        status_clause = ""

    def _page(active_conn: sqlite3.Connection) -> dict[str, Any]:
        if status_clause:
            count_row = active_conn.execute(
                f"SELECT COUNT(*) AS count FROM worktree_lanes WHERE {status_clause}",
                terminal_params,
            ).fetchone()
        else:
            count_row = active_conn.execute("SELECT COUNT(*) AS count FROM worktree_lanes").fetchone()
        try:
            total = int(count_row["count"])
        except (TypeError, KeyError, IndexError):
            total = int(count_row[0])

        if after_id is None:
            if status_clause:
                fetched_rows = active_conn.execute(
                    f"SELECT * FROM worktree_lanes WHERE {status_clause} ORDER BY id DESC LIMIT ?",
                    (*terminal_params, page_limit + 1),
                ).fetchall()
            else:
                fetched_rows = active_conn.execute(
                    "SELECT * FROM worktree_lanes ORDER BY id DESC LIMIT ?",
                    (page_limit + 1,),
                ).fetchall()
        elif type(after_id) is int:
            if status_clause:
                fetched_rows = active_conn.execute(
                    f"SELECT * FROM worktree_lanes WHERE id < ? AND {status_clause} ORDER BY id DESC LIMIT ?",
                    (after_id, *terminal_params, page_limit + 1),
                ).fetchall()
            else:
                fetched_rows = active_conn.execute(
                    "SELECT * FROM worktree_lanes WHERE id < ? ORDER BY id DESC LIMIT ?",
                    (after_id, page_limit + 1),
                ).fetchall()
        else:
            return {
                "ok": False,
                "data": {"error": (f"after_id must be an int or None; got {type(after_id).__name__}.")},
            }

        # has_more from raw fetch size — pre isinstance filter [REV-WTOWN2-2].
        has_more = len(fetched_rows) > page_limit
        page_raw = fetched_rows[:page_limit]
        rows: list[dict[str, Any]] = []
        dropped_non_dict = 0
        for raw in page_raw:
            row = _row_to_dict(raw)
            if isinstance(row, dict):
                rows.append(row)
            else:
                # Drop is performed here; surface the count so the sweep can
                # stamp rather than silently narrow the owner universe.
                dropped_non_dict += 1

        next_after_id: int | None = None
        if has_more and page_raw:
            # Cursor from the last *raw* row of this page so a filtered
            # conversion cannot skip past a keyset boundary.
            last = page_raw[-1]
            try:
                next_after_id = int(last["id"])
            except (TypeError, KeyError, IndexError):
                try:
                    next_after_id = int(last[0])
                except (TypeError, KeyError, IndexError):
                    next_after_id = None

        return {
            "ok": True,
            "data": {
                "total_matching": total,
                "returned": len(rows),
                "has_more": has_more,
                "next_after_id": next_after_id,
                "lanes": rows,
                "dropped_non_dict": dropped_non_dict,
            },
        }

    if conn is not None:
        return _page(conn)
    with _get_db_connection() as owned:
        return _page(owned)


def _is_live_lane_status(status: Any) -> bool:
    """True when a lane row should block path reuse by a different caller.

    Terminal rows (``closed`` / ``merged`` / ``closed_stale``) do not block —
    path reuse after close is legitimate. Unknown/empty status is treated as
    live (fail closed on the conflict check, not on the status parse).
    """
    if not isinstance(status, str):
        return True
    token = status.strip()
    if not token:
        return True
    return token not in _TERMINAL_LANE_STATUSES


@dataclass(frozen=True)
class _SharedPathGuardOutcome:
    """Internal result of the shared-path ownership check."""

    refuse: EnsureLaneWorktreeResult | None = None
    path_share_scope: str | None = None
    shared_path_lookup_error: str | None = None
    shared_with_lane_id: str | None = None


def _collect_all_lanes_for_path_guard() -> tuple[list[Any] | None, str | None]:
    """Fully page the cross-task lane universe for the ownership guard.

    Seeds keyset with ``after_id=None``, follows ``next_after_id``, and
    continues until ``has_more`` is false. A truncated or unusable sweep
    returns ``(None, reason)`` so the caller stamps ``lookup_unavailable``
    rather than treating a partial universe as proven-empty.

    One ``_get_db_connection()`` spans the whole sweep when the handoff
    runtime is live (cost). Each page commits before the next so pages are
    independent observations under WAL rather than one long-lived DEFERRED
    snapshot; ``total_matching`` on the final page is the required completeness
    oracle for concurrent insert/delete drift and for rows the reader dropped
    as non-dict — missing / non-int fails closed like ``has_more``.
    ``sqlite3.Error`` degrades to the same stamp path as
    ImportError/RuntimeError/AttributeError.

    When no handoff runtime is configured (unit pins that mock ``_list_lanes``
    without ``configure_runtime``), the shared open is skipped and the mocked
    reader is invoked without a conn — production always has a configured
    runtime and keeps the single connection.
    """
    from workbay_handoff_mcp.shared_schema import _get_db_connection  # noqa: PLC0415

    all_lanes: list[Any] = []
    after_id: int | None = None
    conn: sqlite3.Connection | None = None
    conn_cm: Any | None = None
    try:
        try:
            conn_cm = _get_db_connection()
            conn = conn_cm.__enter__()
        except (ImportError, RuntimeError, AttributeError, sqlite3.Error):
            # No live handoff DB (mocked-reader unit pins). Real ensure paths
            # configure the runtime first; a later _list_lanes open stamps.
            conn = None
            conn_cm = None

        for _ in range(_LIST_LANES_MAX_PAGES):
            try:
                env = _list_lanes(
                    after_id=after_id,
                    limit=_LIST_LANES_PAGE_SIZE,
                    conn=conn,
                )
            except (ImportError, RuntimeError, AttributeError, sqlite3.Error) as exc:
                return None, f"{type(exc).__name__}: {exc}"

            if not isinstance(env, dict) or env.get("ok") is not True:
                detail = "envelope not ok"
                if isinstance(env, dict):
                    data = env.get("data")
                    if isinstance(data, dict) and data.get("error"):
                        detail = str(data.get("error"))
                return None, detail

            data = env.get("data") if isinstance(env, dict) else None
            if not isinstance(data, dict):
                return None, "lanes data missing or malformed"
            page = data.get("lanes")
            if not isinstance(page, list):
                return None, "lanes list missing or malformed"

            # Kill site for reader-side non-dict drops: _list_lanes filters
            # them and reports dropped_non_dict. Missing/non-int is absence-
            # as-success (REV-WTOWN3-3); require a typed int and stamp on
            # any drop count > 0. A silent filter without this stamp is the
            # production-vacuous mutant (REV-WTOWN2-4).
            dropped = data.get("dropped_non_dict")
            if type(dropped) is not int:
                return None, "dropped_non_dict missing or non-int"
            if dropped > 0:
                return None, f"malformed lane row count in page: {dropped}"
            # Non-dict entries that still appear in the page list (e.g. a
            # mocked envelope) are stamped in the ownership loop.
            all_lanes.extend(page)

            has_more = data.get("has_more")
            if not isinstance(has_more, bool):
                return None, "has_more missing or non-bool"
            if not has_more:
                # Completeness oracle: final-page total_matching is required
                # and must match collected length. Same discipline as
                # has_more — missing / None / non-int fails closed rather
                # than claiming a proven-complete resolved scope
                # (REV-WTOWN3-1).
                total = data.get("total_matching")
                if type(total) is not int:
                    return None, "total_matching missing or non-int"
                if total != len(all_lanes):
                    return None, (f"total_matching drift: collected={len(all_lanes)} total_matching={total}")
                return all_lanes, None
            if not page:
                return None, "empty page with has_more=true"
            next_cursor = data.get("next_after_id")
            # type() is int, not isinstance: bool subclasses int.
            if type(next_cursor) is not int:
                return None, "next_after_id missing or non-int while has_more"
            after_id = next_cursor
            # Release the deferred snapshot so the next page is a fresh
            # observation; total_matching (not a long BEGIN DEFERRED) is
            # the cross-page consistency signal under WAL.
            if conn is not None:
                conn.commit()

    except (ImportError, RuntimeError, AttributeError, sqlite3.Error) as exc:
        return None, f"{type(exc).__name__}: {exc}"
    finally:
        if conn_cm is not None:
            try:
                conn_cm.__exit__(None, None, None)
            except Exception:  # noqa: BLE001 — close best-effort
                pass

    return None, "lane sweep page cap exceeded with has_more remaining"


def _shared_path_ownership_guard(
    *,
    path: Path,
    worktree_path_raw: str,
    lane_id: str,
    task_ref: str,
    lane_label: str,
    primary: Path,
) -> _SharedPathGuardOutcome:
    """Refuse live co-owners except known same-branch review sharing.

    Enumerates every lane row (cross-task keyset sweep) and decides ownership
    with ``lane_reclaim._paths_equal`` so trailing-slash / relative /
    macOS ``/tmp`` vs ``/private/tmp`` spellings still match. Scope is
    recorded as ``global_resolved_path_equality`` only when the sweep
    completes; a partial or failed sweep stamps ``lookup_unavailable``.

    Self-ownership is compound ``(task_ref, lane_id)`` — schema
    ``UNIQUE(task_ref, lane_id)``. Same ``lane_id`` on two live tasks is
    not self.

    The compound caller row supplies kind and branch. Sharing requires two
    known implement/review kinds, at least one review, and equal nonempty
    branches after stripping. Missing or ambiguous metadata never grants an
    exception. Every co-owner must pass before a sharing receipt is returned.

    Lookup exceptions (ImportError / RuntimeError / AttributeError /
    sqlite3.Error) do **not** refuse: proceed with
    ``path_share_scope=lookup_unavailable`` and a stamped error. Empty
    ``lane_id`` or empty ``task_ref`` with a conflicting live owner *does*
    refuse.
    """
    del worktree_path_raw  # retained for call-site symmetry; equality is resolved

    lanes, sweep_error = _collect_all_lanes_for_path_guard()
    if sweep_error is not None or lanes is None:
        return _SharedPathGuardOutcome(
            path_share_scope=PATH_SHARE_SCOPE_LOOKUP_UNAVAILABLE,
            shared_path_lookup_error=sweep_error or "lane sweep failed",
        )

    # Function-local import of the path equality helper so this module does
    # not take a module-level dependency on the heavy reclaim surface.
    from workbay_orchestrator_mcp.orchestration.lane_reclaim import (  # noqa: PLC0415
        _paths_equal,
    )

    caller_id = (lane_id or "").strip()
    caller_task = (task_ref or "").strip()

    def _row_token(row: dict, key: str) -> str:
        value = row.get(key)
        return value.strip() if isinstance(value, str) else ""

    caller_rows = [
        row
        for row in lanes
        if isinstance(row, dict)
        and caller_id
        and caller_task
        and _row_token(row, "lane_id") == caller_id
        and _row_token(row, "task_ref") == caller_task
    ]
    caller = caller_rows[0] if len(caller_rows) == 1 else {}
    caller_kind = _row_token(caller, "lane_kind")
    caller_branch = _row_token(caller, "branch")
    shared_with_lane_id: str | None = None
    for owner in lanes:
        # Finding 3 / REV-WTOWN2-4: non-dict owners must not look like an
        # empty set. Production reader drops non-dicts and stamps via
        # dropped_non_dict in the sweep; this site still stamps mock-injected
        # non-dicts that reach the page list. Silent ``continue`` is the
        # unstamped fail-open mutant.
        if not isinstance(owner, dict):
            return _SharedPathGuardOutcome(
                path_share_scope=PATH_SHARE_SCOPE_LOOKUP_UNAVAILABLE,
                shared_path_lookup_error=(f"malformed lane row: {type(owner).__name__}"),
            )
        owner_path = owner.get("worktree_path")
        if owner_path is None or owner_path == "":
            # Empty/missing path is a census defect, not a non-owner. Silent
            # continue here re-opens an unstamped narrowing of the universe.
            return _SharedPathGuardOutcome(
                path_share_scope=PATH_SHARE_SCOPE_LOOKUP_UNAVAILABLE,
                shared_path_lookup_error=("empty or missing worktree_path on owner row"),
            )
        if not _paths_equal(path, owner_path, orchestrator_root=primary):
            continue
        if not _is_live_lane_status(owner.get("status")):
            continue
        owner_id_raw = owner.get("lane_id")
        owner_id = owner_id_raw.strip() if isinstance(owner_id_raw, str) else str(owner_id_raw or "").strip()
        owner_task_raw = owner.get("task_ref")
        owner_task = owner_task_raw.strip() if isinstance(owner_task_raw, str) else str(owner_task_raw or "").strip()
        # Compound self: both components must match. Empty caller identity
        # cannot prove it *is* the owner when a live row exists (fail closed
        # for both lane_id and task_ref — decision 3 symmetric).
        if (
            caller_id
            and caller_task
            and owner_id
            and owner_task
            and owner_id == caller_id
            and owner_task == caller_task
        ):
            continue
        owner_kind = _row_token(owner, "lane_kind")
        if (
            owner_id
            and owner_task
            and caller_kind in {"implement", "review"}
            and owner_kind in {"implement", "review"}
            and "review" in (caller_kind, owner_kind)
            and caller_branch
            and caller_branch == _row_token(owner, "branch")
        ):
            # Keep scanning: a legitimate review cannot hide another writer.
            if shared_with_lane_id is None:
                shared_with_lane_id = owner_id
            continue
        task_note = f"@task:{owner_task}" if owner_task else ""
        owner_label = owner_id or "<unknown>"
        error = (
            f"Lane worktree path for lane '{lane_label}' is already owned by "
            f"live lane '{owner_label}'{task_note} ({path})"
        )
        return _SharedPathGuardOutcome(
            refuse=EnsureLaneWorktreeResult(
                ok=False,
                worktree_path=path,
                rematerialized=False,
                outcome=OUTCOME_WORKTREE_UNRECOVERABLE,
                error=error,
                failure_kind=FAILURE_SHARED_PATH_OWNED,
                path_share_scope=PATH_SHARE_SCOPE_RESOLVED,
            ),
            path_share_scope=PATH_SHARE_SCOPE_RESOLVED,
        )

    return _SharedPathGuardOutcome(
        path_share_scope=(
            PATH_SHARE_SCOPE_SHARED_REVIEW_SAME_BRANCH if shared_with_lane_id is not None else PATH_SHARE_SCOPE_RESOLVED
        ),
        shared_with_lane_id=shared_with_lane_id,
    )


def _claim_planned_rematerialization(
    task_ref: str, lane_id: str, claim: dict | None = None, *, creation_target: tuple[str, Path] | None = None
) -> bool:
    """Move planned rows out of the releasable state before any filesystem write.

    Missing identity and an unconfigured handoff runtime both mean there is
    no planned row a reaper can release, same as a missing row. Callers that
    mock the lane census without ``configure_runtime`` (the shared-review
    co-occupancy pins) must proceed. A configured runtime that raises during
    the claim still propagates: that commit outcome is uncertain.
    """
    if not task_ref or not lane_id:
        return True
    if not _runtime_is_configured():
        return True
    from workbay_handoff_mcp.lanes_recording import update_lane
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    with _get_db_connection() as conn:
        row = conn.execute(
            "SELECT * FROM worktree_lanes WHERE task_ref=? AND lane_id=?",
            (task_ref, lane_id),
        ).fetchone()
    # Recheck a managed branch-creation target under the worker lock. The
    # dispatch snapshot may predate a status or identity change.
    if row is None or row["status"] in {"active", "blocked", "review"}:
        return creation_target is None
    if creation_target is not None:
        branch, path = creation_target
        if row["branch"] != branch or not _paths_equivalent(Path(row["worktree_path"]), path):
            return False
    result = update_lane(
        task_ref=task_ref,
        lane_id=lane_id,
        status="active",
        expected_status="planned",
        _expected_row=dict(row) if creation_target is not None else None,
    )
    committed = (result.get("data") or {}).get("lane")
    if claim is not None and row["status"] == "planned" and committed and committed.get("status") == "active":
        claim.update(committed)
    return result.get("ok") is True


@dataclass(frozen=True)
class _RestoreAttempt:
    """Compensation result for a claimed rematerialization that did not finish."""

    restored: bool
    refusal_cause: str | None = None


@dataclass(frozen=True)
class _CreatedCheckout:
    ref: str
    tip: str
    identity: os.stat_result


def _remove_created_checkout(primary: Path, path: Path, checkout: _CreatedCheckout, record: list[str]) -> bool:
    timeout = GIT_WORKTREE_LIST_TIMEOUT_SECONDS
    if (
        f"branch {checkout.ref}" not in record
        or f"HEAD {checkout.tip}" not in record
        or path.is_symlink()
        or not os.path.samestat(path.lstat(), checkout.identity)
    ):
        return False
    expected_tree = _git(primary, "rev-parse", "--verify", f"{checkout.tip}^{{tree}}", timeout=timeout)
    actual_tree = _git(path, "rev-parse", "--verify", "HEAD^{tree}", timeout=timeout)
    if expected_tree.returncode or actual_tree.returncode or not expected_tree.stdout:
        return False
    if expected_tree.stdout != actual_tree.stdout:
        return False
    status = _git(
        path,
        "--no-optional-locks",
        "-c",
        "core.fsmonitor=false",
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        "--ignored=matching",
        "--ignore-submodules=none",
        timeout=timeout,
    )
    if status.returncode or status.stdout or not os.path.samestat(path.lstat(), checkout.identity):
        return False
    return _git(primary, "worktree", "remove", "--", str(path)).returncode == 0


def _rollback_rematerialized_checkout(
    primary: Path,
    path: Path,
    *,
    created_branch: tuple[str, str] | None,
    created_checkout: _CreatedCheckout | None,
    preexisting_empty_dir: bool,
) -> str | None:
    """Remove a verified checkout and prove Git no longer registers the path."""

    def worktree_records() -> list[list[str]]:
        listing = _git(primary, "worktree", "list", "--porcelain", "-z", timeout=GIT_WORKTREE_LIST_TIMEOUT_SECONDS)
        if listing.returncode != 0 or not listing.stdout:
            raise RuntimeError("cannot verify worktree registrations")
        records = [record.split("\0") for record in listing.stdout.rstrip("\0").split("\0\0")]
        if any(not record[0].startswith("worktree ") for record in records):
            raise RuntimeError("invalid worktree registrations")
        return records

    def matches_path(record: list[str]) -> bool:
        return Path(record[0][9:]).resolve() == path

    try:
        records = worktree_records()
        matching = [record for record in records if matches_path(record)]
        if created_checkout is not None and len(matching) == 1:
            if not _remove_created_checkout(primary, path, created_checkout, matching[0]):
                return "created_checkout_cleanup_failed"
            if preexisting_empty_dir:
                path.mkdir()
            records = worktree_records()
        if any(matches_path(record) for record in records):
            return "checkout_still_registered"
        try:
            path.lstat()
        except FileNotFoundError:
            if preexisting_empty_dir:
                path.mkdir()
        else:
            if not preexisting_empty_dir or path.is_symlink() or not _is_empty_directory(path):
                return "checkout_still_present"
        if created_branch is not None and any(f"branch {created_branch[0]}" in record for record in records):
            return "created_branch_checked_out"
    except subprocess.TimeoutExpired as exc:
        return GIT_WORKTREE_LIST_TIMEOUT_CAUSE if "list" in exc.cmd else "created_checkout_cleanup_timeout"
    except Exception:  # noqa: BLE001 — uncertainty about Git or the filesystem leaves custody intact
        return "checkout_absence_unverified"
    return None


def _restore_failed_rematerialization(
    primary: Path,
    path: Path,
    claim: dict,
    *,
    created_branch: tuple[str, str] | None,
    created_checkout: _CreatedCheckout | None,
    preexisting_empty_dir: bool,
) -> _RestoreAttempt:
    """Undo this call's checkout and ref under the original lane claim."""
    from workbay_handoff_mcp.shared_schema import _get_db_connection, unproven_reclaim_fence_guards

    if not claim and created_branch is None and created_checkout is None and not preexisting_empty_dir:
        return _RestoreAttempt(restored=True)

    columns = tuple(claim)
    exact_row = " AND ".join(f'"{column}" IS ?' for column in columns)
    expected = tuple(claim[column] for column in columns)
    ref_to_guard = created_branch
    if ref_to_guard is None and created_checkout is not None:
        ref_to_guard = (created_checkout.ref, created_checkout.tip)
    fence = None
    try:
        if claim:
            with _get_db_connection(begin_immediate=True) as conn:
                if conn.execute("SELECT id FROM worktree_lanes WHERE " + exact_row, expected).fetchone() is None:
                    return _RestoreAttempt(restored=False, refusal_cause="claim_ownership_changed")
                if ref_to_guard is not None:
                    if claim.get("reclaim_fence") is not None or unproven_reclaim_fence_guards(conn):
                        return _RestoreAttempt(restored=False, refusal_cause="claim_fence_unavailable")
                    # Freeze the verified row through Git I/O without holding
                    # the SQLite write lock while Git runs.
                    fence = json.dumps(
                        {
                            "purpose": "rematerialization_rollback",
                            "token": uuid.uuid4().hex,
                            "branch_ref": ref_to_guard[0],
                            "expected_oid": ref_to_guard[1],
                        }
                    )
                    cursor = conn.execute("UPDATE worktree_lanes SET reclaim_fence=? WHERE id=?", (fence, claim["id"]))
                    if cursor.rowcount != 1:
                        return _RestoreAttempt(restored=False, refusal_cause="claim_fence_unavailable")
                    expected = tuple(fence if column == "reclaim_fence" else claim[column] for column in columns)

        refusal = _rollback_rematerialized_checkout(
            primary,
            path,
            created_branch=created_branch,
            created_checkout=created_checkout,
            preexisting_empty_dir=preexisting_empty_dir,
        )
        if refusal is not None:
            if fence is not None:
                with _get_db_connection(begin_immediate=True) as conn:
                    cursor = conn.execute("UPDATE worktree_lanes SET reclaim_fence=NULL WHERE " + exact_row, expected)
                    if cursor.rowcount != 1:
                        return _RestoreAttempt(restored=False, refusal_cause="claim_fence_release_failed")
            return _RestoreAttempt(restored=False, refusal_cause=refusal)

        if claim:
            with _get_db_connection(begin_immediate=True) as conn:
                cursor = conn.execute(
                    "UPDATE worktree_lanes SET status='planned', updated_at=datetime('now'), reclaim_fence=NULL WHERE "
                    + exact_row,
                    expected,
                )
                if cursor.rowcount != 1:
                    return _RestoreAttempt(restored=False, refusal_cause="claim_ownership_changed")
                if created_branch is not None:
                    # The status update advances cycle_epoch with the fence
                    # cleared. Reinstall it in this transaction for ref deletion.
                    cursor = conn.execute("UPDATE worktree_lanes SET reclaim_fence=? WHERE id=?", (fence, claim["id"]))
                    if cursor.rowcount != 1:
                        conn.rollback()
                        return _RestoreAttempt(restored=False, refusal_cause="claim_fence_unavailable")
        if created_branch is not None:
            ref, tip = created_branch
            deleted = _git(primary, "update-ref", "--no-deref", "-d", ref, tip)
            if fence is not None:
                status = "planned" if deleted.returncode == 0 else claim["status"]
                with _get_db_connection(begin_immediate=True) as conn:
                    cursor = conn.execute(
                        "UPDATE worktree_lanes SET reclaim_fence=NULL, status=?, updated_at=datetime('now') "
                        "WHERE id=? AND identity_seq IS ? AND status='planned' AND reclaim_fence=?",
                        (status, claim["id"], claim["identity_seq"], fence),
                    )
                    if cursor.rowcount != 1:
                        return _RestoreAttempt(restored=False, refusal_cause="claim_fence_release_failed")
            if deleted.returncode != 0:
                return _RestoreAttempt(restored=False, refusal_cause="created_branch_cleanup_failed")
    except Exception:  # noqa: BLE001 — claim or ref cleanup could not be proven
        return _RestoreAttempt(restored=False, refusal_cause="claim_or_ref_restore_failed")

    if claim:
        _logger.warning(
            "Restored planned lane after failed rematerialization task_ref=%s lane_id=%s path=%s",
            claim["task_ref"],
            claim["lane_id"],
            path,
        )
    return _RestoreAttempt(restored=True)


def ensure_lane_worktree(
    *,
    primary_repo: Path | str,
    worktree_path: Path | str,
    branch: str,
    base_ref: str | None = None,
    lane_id: str = "",
    task_ref: str = "",
) -> EnsureLaneWorktreeResult:
    """Ensure a lane worktree exists, re-materializing from *branch* when missing.

    Dispatch supplies ``base_ref`` for planned lanes after admission.

    Parameters
    ----------
    primary_repo:
        Primary repository root from which ``git worktree add`` is run.
    worktree_path:
        Expected lane worktree checkout path (from the lane row / manifest).
    branch:
        Lane branch ref still held by the primary object store.
    base_ref:
        Commit-ish from which to create ``branch`` when that branch does not
        exist. Ignored when ``branch`` already resolves, preserving existing-
        branch re-materialization semantics.
    lane_id:
        Lane id for log/error messages and shared-path ownership. Empty
        identity fails closed when a different live lane owns the path.
    task_ref:
        Task ref forming the compound lane identity with ``lane_id``
        (schema ``UNIQUE(task_ref, lane_id)``). Empty identity fails closed
        when a conflicting live owner claims the path — same as empty
        ``lane_id``.
    """
    primary = Path(primary_repo).expanduser().resolve()
    worktree_path_raw = str(worktree_path)
    path = Path(worktree_path).expanduser().resolve()
    branch_name = (branch or "").strip()
    base_ref_name = (base_ref or "").strip()
    lane_label = (lane_id or "").strip() or str(path)

    # Stamps from the shared-path guard, carried onto proceed results so a
    # lookup skip is never silent (decision 4).
    path_share_scope: str | None = None
    shared_path_lookup_error: str | None = None

    def _stamp(
        result: EnsureLaneWorktreeResult,
    ) -> EnsureLaneWorktreeResult:
        if path_share_scope is None and shared_path_lookup_error is None:
            return result
        if result.path_share_scope is not None or result.shared_path_lookup_error is not None:
            return result
        return EnsureLaneWorktreeResult(
            ok=result.ok,
            worktree_path=result.worktree_path,
            rematerialized=result.rematerialized,
            outcome=result.outcome,
            error=result.error,
            failure_kind=result.failure_kind,
            path_share_scope=path_share_scope,
            shared_path_lookup_error=shared_path_lookup_error,
            provisioned=result.provisioned,
            provision_skipped=result.provision_skipped,
        )

    def _run_shared_path_guard() -> EnsureLaneWorktreeResult | None:
        nonlocal path_share_scope, shared_path_lookup_error
        outcome = _shared_path_ownership_guard(
            path=path,
            worktree_path_raw=worktree_path_raw,
            lane_id=lane_id,
            task_ref=task_ref,
            lane_label=lane_label,
            primary=primary,
        )
        path_share_scope = outcome.path_share_scope
        shared_path_lookup_error = outcome.shared_path_lookup_error
        return outcome.refuse

    def _present_success(*, rematerialized: bool = False) -> EnsureLaneWorktreeResult:
        provisioned, provision_skipped = _provision_lane_surfaces(primary, path)
        exclude_failed = any(item["reason"] == "exclude_failed" for item in provision_skipped)
        return _stamp(
            EnsureLaneWorktreeResult(
                ok=not exclude_failed,
                worktree_path=path,
                rematerialized=rematerialized,
                outcome=OUTCOME_WORKTREE_UNRECOVERABLE if exclude_failed else None,
                failure_kind=FAILURE_SURFACE_EXCLUDE if exclude_failed else None,
                error=f"Lane surface exclude registration failed: {path}" if exclude_failed else None,
                provisioned=provisioned,
                provision_skipped=provision_skipped,
            )
        )

    present, refusal = _inspect_lane_checkout(path, branch_name, lane_label)
    if refusal is not None:
        return refusal
    if present:
        refused = _run_shared_path_guard()
        return refused if refused is not None else _present_success()

    if not branch_name:
        error = f"Lane worktree does not exist for lane '{lane_label}': {path} (no branch ref to recover from)"
        return EnsureLaneWorktreeResult(
            ok=False,
            worktree_path=path,
            rematerialized=False,
            outcome=OUTCOME_WORKTREE_UNRECOVERABLE,
            error=error,
            failure_kind=FAILURE_EMPTY_BRANCH,
        )

    if not primary.is_dir():
        error = f"Lane worktree does not exist for lane '{lane_label}': {path} (primary repo not found: {primary})"
        return EnsureLaneWorktreeResult(
            ok=False,
            worktree_path=path,
            rematerialized=False,
            outcome=OUTCOME_WORKTREE_UNRECOVERABLE,
            error=error,
            failure_kind=FAILURE_PRIMARY_MISSING,
        )

    # Missing-path recovery starts here. Take the rematerialize flock BEFORE
    # branch resolution and the shared-path sweep. A reaper CAS-close landing
    # in that pre-claim window is invisible to both checks, and ``git worktree
    # add`` then succeeds into a lane the reaper has already closed — the
    # checks would have been reading state that goes stale the instant they
    # return. Under the flock they cannot. [CON-04] [RES-02]
    _rematerialize_preclaim_barrier()
    remat_lock, remat_detail = _try_acquire_rematerialize_claim(lane_id)
    if remat_lock is None and remat_detail:
        # Any non-empty detail is a hard refuse. ``worker_lock_held`` means a
        # peer owns the flock; ``worker_lock_path_unresolved`` matches the
        # reaper's refuse-close; every other detail (unreadable path, EMFILE,
        # …) is lock-unavailable. Empty detail still means "no runtime to
        # coordinate" and proceeds.
        if remat_detail == "worker_lock_held":
            failure_kind = FAILURE_REAPING_CLAIM_HELD
            why = "reaping claim held; rematerialize refused"
            # Peer-held flock is retryable: the owner necessarily makes
            # progress (CON-11 / CON-21). Structural unavailability is not.
            outcome = OUTCOME_WORKTREE_CLAIM_HELD
        else:
            failure_kind = FAILURE_WORKER_LOCK_UNAVAILABLE
            why = f"worker lock unavailable ({remat_detail}); rematerialize refused"
            outcome = OUTCOME_WORKTREE_UNRECOVERABLE
        error = f"Lane worktree does not exist for lane '{lane_label}': {path} ({why})"
        _logger.warning(
            "refused rematerialize lane_id=%s path=%s detail=%s failure_kind=%s",
            lane_label,
            path,
            remat_detail,
            failure_kind,
        )
        return _stamp(
            EnsureLaneWorktreeResult(
                ok=False,
                worktree_path=path,
                rematerialized=False,
                outcome=outcome,
                error=error,
                failure_kind=failure_kind,
            )
        )

    try:
        # Branch resolution and the shared-path sweep run *under* the flock so
        # their verdicts still hold at ``git worktree add`` time. ``finally``
        # below releases the claim on every one of these early returns.
        tip, create_branch, refusal = _resolve_materialization_tip(
            primary, path, branch_name, base_ref_name, lane_label
        )
        if refusal is not None:
            return refusal
        assert tip is not None

        # Case (b): a live lane row still claims P while P is absent on disk.
        # Refuse before re-materializing so B's fresh checkout does not become
        # the tree that A's row points at.
        refused = _run_shared_path_guard()
        if refused is not None:
            return refused

        claim: dict = {}
        created_branch: tuple[str, str] | None = None
        created_checkout: _CreatedCheckout | None = None
        preexisting_empty_dir = False

        def repair_required(cause: str) -> EnsureLaneWorktreeResult:
            return _stamp(
                _unrecoverable(
                    path,
                    f"Failed to safely restore planned lane; repair required ({cause}).",
                    FAILURE_REMATERIALIZATION_RESTORE_REFUSED,
                )
            )

        def failed(result: EnsureLaneWorktreeResult) -> EnsureLaneWorktreeResult:
            attempt = _restore_failed_rematerialization(
                primary,
                path,
                claim,
                created_branch=created_branch,
                created_checkout=created_checkout,
                preexisting_empty_dir=preexisting_empty_dir,
            )
            if not attempt.restored:
                return repair_required(attempt.refusal_cause or "restore_unverified")
            return _stamp(replace(result, rematerialized=False))

        try:
            claimed = _claim_planned_rematerialization(
                task_ref, lane_id, claim, creation_target=(branch_name, path) if create_branch else None
            )
        except Exception:  # noqa: BLE001 -- commit outcome may be unknown
            return _stamp(
                EnsureLaneWorktreeResult(
                    ok=False,
                    worktree_path=path,
                    rematerialized=False,
                    outcome=OUTCOME_WORKTREE_UNRECOVERABLE,
                    failure_kind=FAILURE_REMATERIALIZATION_RESTORE_REFUSED,
                    error="Lane claim outcome is uncertain; repair required.",
                )
            )
        if not claimed:
            return failed(
                _unrecoverable(path, "Lane status or identity changed before materialization.", "lane_status_conflict")
            )

        # Drop only the stale admin registration for *this* path when the
        # directory was removed without ``git worktree remove`` (the live
        # incident shape). Behaviourally required: without it, rebuild after a
        # wipe fails. Must never be a repo-wide ``git worktree prune`` — that
        # collaterally drops sibling lanes whose paths are only temporarily
        # unavailable. [RES-13] [CON-22]
        try:
            _prune_stale_worktree_registration(primary, path)

            path.parent.mkdir(parents=True, exist_ok=True)
            ref = f"refs/heads/{branch_name}"
            if create_branch:
                # An atomic create establishes ownership even if checkout fails.
                # The empty old value requires the ref to be absent.
                create = _git(primary, "update-ref", "--no-deref", ref, tip, "")
                if create.returncode != 0:
                    detail = (create.stderr or create.stdout or "").strip() or f"exit {create.returncode}"
                    return failed(
                        _unrecoverable(
                            path, f"Could not create lane branch {branch_name!r}: {detail}", FAILURE_GIT_WORKTREE_ADD
                        )
                    )
                created_branch = (ref, tip)
            preexisting_empty_dir = path.exists() and _is_empty_directory(path)
            add = _git(primary, "worktree", "add", str(path), branch_name)
        except subprocess.TimeoutExpired as exc:
            cause = "git_worktree_add_timeout" if "worktree" in exc.cmd else "git_branch_creation_timeout"
            return repair_required(cause)
        except Exception:  # noqa: BLE001 -- compensate failed filesystem operations
            return failed(
                _unrecoverable(path, "Worktree materialization raised an exception.", FAILURE_GIT_WORKTREE_ADD)
            )
        if add.returncode != 0:
            detail = (add.stderr or add.stdout or "").strip() or f"exit {add.returncode}"
            error = f"Lane worktree does not exist for lane '{lane_label}': {path} (git worktree add failed: {detail})"
            return failed(_unrecoverable(path, error, FAILURE_GIT_WORKTREE_ADD))

        try:
            created_checkout = _CreatedCheckout(ref, tip, path.lstat())
        except OSError:
            return repair_required("created_checkout_identity_unverified")
        result = _present_success(rematerialized=True)
        if not result.ok:
            # Scopeless callers have historically retained their checkout for
            # surface repair. A scoped materialization owns checkout rollback.
            return failed(result) if task_ref and lane_id else result

        # Contract item 3: never silent. [OBS-08] [AGT-10]
        _logger.warning(
            "re-materialized missing lane worktree lane_id=%s path=%s branch=%s base_ref=%s",
            lane_label,
            path,
            branch_name,
            base_ref_name if create_branch else None,
        )
        return result
    finally:
        if remat_lock is not None:
            _release_rematerialize_claim(remat_lock)
