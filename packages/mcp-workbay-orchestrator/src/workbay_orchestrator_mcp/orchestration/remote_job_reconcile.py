"""Startup reconciliation for detached remote jobs.

``orchestrator_daemon.orchestrator_loop`` calls ``emit_daemon_startup_warning``
and exposes no startup hook this module can join without editing that file.
Call ``reconcile_remote_jobs_at_startup`` once at daemon startup.

The pass attempt is the fencing token (RES-10, lexicons/engineering.md:121): a
presented fence with no job_id or attempt (``missing_fence``), a non-int
attempt (``malformed_fence``; a bool is not an int), a different job_id
(``fence_mismatch``), or an older attempt (``stale_attempt``) is refused and
never applied. VM jobs the ledger does not contain are written as typed orphans
and collected under the quarantine directory; their results are not applied.
Legacy attached sandboxes
are left to the rescue_probe path. A ledger read error other than
``job_not_found`` sets ``ok`` false and refuses the row as ``ledger_read_error``
with the exception class. A record with no spec identity sets ``ok`` false and
is refused as ``spec_identity_missing``.

Exactly-once completion is a claim on the adoption record (RES-10). The claim
is written under the adoption lock before ``complete_pass`` and cleared only
after that call returns. Each claim carries a unique fence token (RES-10,
lexicons/engineering.md:121). While the owner is inside ``complete_pass`` it
renews that lease through the whole completion budget (status, artifact
collection, configured engine timeout, and margin). Production completion
enforces the same deadline before persistence and holds a per-job lock while
synchronous calls unwind, including after lease expiry. Renew, finalize, and release compare
the token, so a stale owner cannot finalize after a takeover and a takeover
cannot land while the owner is still renewing. A finalize whose token does not
match is refused as ``stale_fence`` and is not recorded as applied (RES-13,
lexicons/engineering.md:124). A crash leaves ``state=applying`` with the owner
pid, the fence token, a monotonic timestamp, and a lease. A live owner (pid
alive and lease unexpired) is refused as ``claim_held``. A dead owner, including
one whose lease has already expired, marks an already terminal ledger row
applied without calling ``complete_pass`` again, and otherwise retries that
idempotent completion. Adoption records with no claim field stay readable.

A failed renew is a suspicion and not proof that the fence is lost (RES-21).
The heartbeat retries every ``_RENEW_RETRY_SECONDS`` until it is stopped or the
completion deadline passes (RES-13), and stops early only when the record is
applied or another owner holds the fence token. A private enum distinguishes
renewed, applied, absent, other_owner, and invalid. Uncertain outcomes become
a typed ``RemoteJobReconcileError`` (``adoption_unreadable``,
``claim_lease_invalid``, ``claim_absent``) so callers can retry. Every retry and every give-up is logged with an ``event=`` name. A
renew error before ``complete_pass`` releases the claim, records a
``completion_errors`` entry and lets the sweep continue with the next job.

The VM sweep subprocess has a bounded timeout (RES-02). A failed sweep is
reported as failed and is not treated as an empty VM (OBS-08). Any unreadable
line fails the whole sweep with ``sweep_status`` ``failed`` and ``sweep_error``
``sweep_unreadable``: an object line that is not JSON, a row with a bad
``job_id``, a non-object JSON value such as ``[]`` or ``null``, and a fragment
of a row. ``invalid_lines`` counts them, so a partial inventory is never
applied (OBS-08, lexicons/engineering.md:478). Only a line that is neither JSON
nor an inventory fragment is agent log noise, counted in ``ingest_skips``.
A report that still reaches ingestion unreadable is refused as
``report_unreadable`` and sets ``ok`` false. Quarantine
records older than ``QUARANTINE_RETENTION_SECONDS`` are removed in the same
pass that records new orphans (RES-07, lexicons/engineering.md:118). A directory
counts as purged only once it is gone. A failed removal is a warning and a
``purge_failed`` entry, and a job rewritten earlier in the same pass is kept.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import logging
import os
import re
import secrets
import stat
import subprocess
import tempfile
import threading
import time
from contextlib import ExitStack, contextmanager, nullcontext, suppress
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from enum import Enum, StrEnum
from pathlib import Path, PurePosixPath
from typing import Any, Callable, Iterator, Mapping, NamedTuple, Sequence

from . import lane_lifecycle_contracts, remote_job_ledger
from .adapters.control_path_review_policy import git_environment
from .invocation_disposition import _directory, _identity, regular_bytes
from .lane_lifecycle_contracts import JOB_ID_RE
from .remote_agent_root import resolve_remote_agent_root
from .remote_job_ledger import (
    COLLECTION_LOCK_REFUSAL_REASON,
    REFUSED_SUBMIT_CONTRADICTED,
    RemoteCompletionDeferred,
    RemoteJobLedger,
    RemoteJobLedgerError,
    _fsync_directory,
    _mkdir_durable,
    plan_review_failure,
)

_is_adapter_custody_job = remote_job_ledger.is_adapter_custody_job
_is_non_native_a2a_job = remote_job_ledger.is_non_native_a2a_job
_is_synchronous_adapter_custody_job = remote_job_ledger.is_synchronous_adapter_custody_job

_logger = logging.getLogger(__name__)

SWEEP_TIMEOUT_SECONDS = 30.0
QUARANTINE_RETENTION_SECONDS = 7 * 24 * 3600
ORPHAN_KIND = "vm_job_missing_from_ledger"
SWEEP_UNREADABLE = "sweep_unreadable"
# Inventory rows can contain unhashable JSON values in the state field.
_TERMINAL_STATES = tuple(remote_job_ledger.REMOTE_JOB_TERMINAL_STATES)
_LOCK_WAIT_SECONDS = 5.0
_LOCK_POLL_SECONDS = 0.01
_CLAIM_LEASE_SECONDS = 120.0
# Pause after a failed renew. The retry never waits longer than a renew period
# (lease / 3), so a transient failure cannot let the lease lapse unnoticed.
_RENEW_RETRY_SECONDS = 2.0
# Keep persistent renew failures visible without flooding logs for long jobs.
_RENEW_RETRY_LOG_EVERY = 30
# Compatibility bound for injected completion callbacks. Production derives its
# budget from completion_timeout_seconds and enforces it in complete_remote_pass.
_COMPLETION_DEADLINE_SECONDS = 360.0
_LEDGER_TERMINAL_STAGES = frozenset({"completed", "dead_letter"})
_COLLECTION_LOCK_REASON = "unlock after native collection"
_COLLECTION_LOCK_DIR = "workbay-collection-locks"
_VM_CLEANUP_ROUTE_MISSING = "recovery_transport_route_missing"
_PASS_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_GIT_OID_RE = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_GATE_HOST_RE = re.compile(r"[A-Za-z0-9_@.\[\]:][A-Za-z0-9_@.\[\]:-]*")
_LOCK_REASON_MAX_BYTES = 4096
_thread_locks: dict[str, threading.Lock] = {}
_thread_locks_guard = threading.Lock()
# Held by tests while the adoption lock is already held, so a second caller
# can prove it cannot enter the claim write.
_claim_critical_hook: Callable[[], None] | None = None
# Held by tests between the lock-free failed-before-send reads and the ledger
# fence (a successor's reclaim or the owner's own cleanup), so a concurrent
# claim_submit can win that window.
_before_send_fence_hook: Callable[[CollectionLockOwner], None] | None = None


class RemoteJobReconcileError(Exception):
    """Typed refusal for a reconciler precondition or lock wait."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


class CollectionLockNotAcquired(RemoteJobReconcileError):
    """The worktree lock was unavailable and this job's own intent is durably closed."""


class DetachedCollectionDisposition(StrEnum):
    COLLECTED = "collected"
    FAILED_TERMINAL = "failed_terminal"
    EXPIRED_TERMINAL = "expired_terminal"
    HELD_RETRYABLE = "held_retryable"

    @property
    def terminal(self) -> bool:
        return self is not DetachedCollectionDisposition.HELD_RETRYABLE


class LockReleaseStatus(StrEnum):
    RELEASED = "released"
    ALREADY_UNLOCKED = "already_unlocked"
    NONTERMINAL = "nonterminal"
    FOREIGN_LOCK_OWNER = "foreign_lock_owner"
    UNVERIFIABLE_LOCK_OWNER = "unverifiable_lock_owner"
    LOCK_CHANGED = "lock_changed"
    LOCK_UNAVAILABLE = "lock_unavailable"


@dataclass(frozen=True, slots=True)
class LockReleaseReceipt:
    worktree_path: Path
    disposition: DetachedCollectionDisposition
    status: LockReleaseStatus
    lock_reason: str | None = None
    error_type: str | None = None


@dataclass(frozen=True, slots=True)
class CollectionLockOwner:
    pass_id: str
    job_id: str
    attempt: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.pass_id, str)
            or _PASS_ID_RE.fullmatch(self.pass_id) is None
            or not isinstance(self.job_id, str)
            or JOB_ID_RE.fullmatch(self.job_id) is None
            or type(self.attempt) is not int
            or self.attempt < 0
        ):
            raise ValueError("invalid collection lock owner")

    def payload(self) -> str:
        return json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))

    def filename(self) -> str:
        return hashlib.sha256(self.payload().encode()).hexdigest() + ".lock"

    def reason(self) -> str:
        return f"{_COLLECTION_LOCK_REASON}: {self.payload()}"


def _linked_worktree_admin(worktree: Path) -> Path | None:
    """Resolve the Git admin directory for the exact checkout root."""
    env = git_environment()
    for key in ("GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS", "GIT_IMPLICIT_WORK_TREE"):
        env.pop(key, None)
    probe = subprocess.run(
        [
            "git",
            "-C",
            str(worktree),
            "rev-parse",
            "--path-format=absolute",
            "--git-dir",
            "--git-common-dir",
            "--show-toplevel",
        ],
        capture_output=True,
        check=True,
        timeout=_LOCK_WAIT_SECONDS,
        env=env,
    )
    git_dir, common_dir, top_level = (Path(os.fsdecode(line)) for line in probe.stdout.splitlines())
    if not top_level.is_absolute() or top_level.resolve() != worktree:
        raise ValueError("expected the registered worktree root")
    if git_dir == common_dir:
        return None
    if not common_dir.is_absolute() or git_dir.parent != common_dir / "worktrees":
        raise ValueError("expected a linked-worktree admin directory")
    return git_dir


@contextmanager
def hold_collection_lock_guard(
    worktree: Path, *, recorded_admin: Path | None = None, timeout_seconds: float = _LOCK_WAIT_SECONDS
) -> Iterator[tuple[Path, int] | None]:
    """Hold the verified Git admin directory flock shared by collection and retirement."""
    try:
        worktree = worktree.resolve(strict=True)
    except FileNotFoundError:
        if recorded_admin is None or os.path.lexists(worktree):
            raise
        worktree = worktree.resolve()
        git_dir = recorded_admin
    else:
        git_dir = _linked_worktree_admin(worktree)
        if recorded_admin is not None and git_dir != recorded_admin:
            raise ValueError("worktree admin identity changed")
    if git_dir is None:
        yield None
        return
    # WorkBay's collection writers share this guard. Git's operator file is read-only here.
    with ExitStack() as stack:
        try:
            parent = stack.enter_context(_directory(git_dir))
        except FileNotFoundError:
            if recorded_admin is None or os.path.lexists(worktree):
                raise
            # A missing registration in the recorded repository is a retired checkout.
            with _directory(recorded_admin.parent.parent):
                yield None
            return
        _wait_for_flock(parent, time.monotonic() + timeout_seconds)
        backlink = regular_bytes(git_dir / "gitdir", limit=_LOCK_REASON_MAX_BYTES).removesuffix(b"\n")
        if not os.path.samestat(os.fstat(parent), git_dir.lstat()):
            raise ValueError("worktree admin directory changed")
        if (git_dir / os.fsdecode(backlink)).resolve() != worktree / ".git":
            raise ValueError("worktree admin backlink does not match")
        yield git_dir, parent


@contextmanager
def _collection_lock_directory(parent: int, *, create: bool = False) -> Iterator[int | None]:
    if create:
        with suppress(FileExistsError):
            os.mkdir(_COLLECTION_LOCK_DIR, 0o700, dir_fd=parent)
    try:
        directory = os.open(_COLLECTION_LOCK_DIR, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    except FileNotFoundError:
        if create:
            raise
        yield None
        return
    try:
        yield directory
    finally:
        os.close(directory)


def worktree_collection_lock_present(git_dir: Path | int) -> bool:
    """Read collection holds by admin path or by an already pinned descriptor."""
    try:
        admin = nullcontext(git_dir) if isinstance(git_dir, int) else _directory(git_dir)
        with admin as parent, _collection_lock_directory(parent) as directory:
            return directory is not None and any(name.endswith(".lock") for name in os.listdir(directory))
    except OSError:
        return True


def _operator_locked(parent: int) -> bool:
    try:
        os.stat("locked", dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return False
    return True


def _read_collection_owner(fd: int) -> tuple[os.stat_result, CollectionLockOwner | None]:
    before = os.fstat(fd)
    if (
        not stat.S_ISREG(before.st_mode)
        or before.st_uid != os.getuid()
        or before.st_size > _LOCK_REASON_MAX_BYTES
    ):
        return before, None
    raw = os.read(fd, _LOCK_REASON_MAX_BYTES + 1)
    if len(raw) > _LOCK_REASON_MAX_BYTES:
        return before, None
    try:
        owner = CollectionLockOwner(**json.loads(raw))
    except (TypeError, ValueError, RecursionError):
        return before, None
    return before, owner if raw.removesuffix(b"\n") == owner.payload().encode() else None


def _inspect_collection_lock(
    directory: int, expected: CollectionLockOwner, *, release: bool = False
) -> tuple[LockReleaseStatus | None, str | None]:
    """Observe the owner under the collection guard, optionally releasing it."""
    name = expected.filename()
    if any(entry.endswith(".lock") and entry != name for entry in os.listdir(directory)):
        return LockReleaseStatus.FOREIGN_LOCK_OWNER, None
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    except FileNotFoundError:
        return LockReleaseStatus.ALREADY_UNLOCKED, None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            return LockReleaseStatus.UNVERIFIABLE_LOCK_OWNER, None
        raise
    try:
        before, owner = _read_collection_owner(fd)
        try:
            current = os.stat(name, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            return LockReleaseStatus.ALREADY_UNLOCKED, None
        if _identity(before) != _identity(current):
            return LockReleaseStatus.LOCK_CHANGED, None
        if owner is None:
            return LockReleaseStatus.UNVERIFIABLE_LOCK_OWNER, None
        if owner != expected:
            return LockReleaseStatus.FOREIGN_LOCK_OWNER, None
        if release:
            os.unlink(name, dir_fd=directory)
            return LockReleaseStatus.RELEASED, owner.reason()
        return None, owner.reason()
    finally:
        os.close(fd)


def _publish_collection_lock(parent: int, owner: CollectionLockOwner) -> None:
    if _operator_locked(parent):
        raise RemoteJobReconcileError(LockReleaseStatus.UNVERIFIABLE_LOCK_OWNER)
    with _collection_lock_directory(parent, create=True) as directory:
        assert directory is not None
        status, _ = _inspect_collection_lock(directory, owner)
        if status not in (None, LockReleaseStatus.ALREADY_UNLOCKED):
            raise RemoteJobReconcileError(status)
        # The deterministic staging name lets this owner discard a pre-publication crash.
        name = owner.filename()
        temporary = name + ".tmp"
        with suppress(FileNotFoundError):
            os.unlink(temporary, dir_fd=directory)
        if status is LockReleaseStatus.ALREADY_UNLOCKED:
            fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as stream:
                    stream.write(owner.payload() + "\n")
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, name, src_dir_fd=directory, dst_dir_fd=directory)
            finally:
                with suppress(FileNotFoundError):
                    os.unlink(temporary, dir_fd=directory)
        os.fsync(directory)
        os.fsync(parent)


def acquire_collection_lock(worktree_path: Path, owner: CollectionLockOwner) -> None:
    """Publish one owner on a linked worktree, or preserve its existing hold."""
    with hold_collection_lock_guard(worktree_path) as worktree_admin:
        if worktree_admin is not None:
            _publish_collection_lock(worktree_admin[1], owner)


def _collection_lock_status(
    parent: int, owner: CollectionLockOwner, *, release: bool = False
) -> tuple[LockReleaseStatus | None, str | None]:
    if _operator_locked(parent):
        return LockReleaseStatus.UNVERIFIABLE_LOCK_OWNER, None
    with _collection_lock_directory(parent) as directory:
        if directory is None:
            return LockReleaseStatus.ALREADY_UNLOCKED, None
        status, reason = _inspect_collection_lock(directory, owner, release=release)
        if release and status in (LockReleaseStatus.RELEASED, LockReleaseStatus.ALREADY_UNLOCKED):
            os.fsync(directory)
        return status, reason


def release_collection_lock_on_terminal(
    worktree_path: Path,
    disposition: DetachedCollectionDisposition,
    *,
    owner: CollectionLockOwner,
    recorded_admin: Path | None = None,
) -> LockReleaseReceipt:
    """Release only the linked checkout's collection lock after terminal collection."""
    if not isinstance(disposition, DetachedCollectionDisposition):
        raise TypeError("expected a DetachedCollectionDisposition")
    worktree = Path(worktree_path)
    receipt = LockReleaseReceipt(worktree, disposition, LockReleaseStatus.NONTERMINAL)
    if not disposition.terminal:
        return receipt
    try:
        with hold_collection_lock_guard(worktree, recorded_admin=recorded_admin) as worktree_admin:
            if worktree_admin is None:
                return replace(receipt, status=LockReleaseStatus.ALREADY_UNLOCKED)
            status, reason = _collection_lock_status(worktree_admin[1], owner, release=True)
            assert status is not None
            return replace(receipt, status=status, lock_reason=reason)
    except (OSError, RemoteJobReconcileError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        return replace(receipt, status=LockReleaseStatus.LOCK_UNAVAILABLE, error_type=type(exc).__name__)


def _check_worktree_custody(worktree: Path, owner: CollectionLockOwner, recorded_admin: Path | None) -> None:
    """Respect a new administrative lock after the local step was checkpointed."""
    try:
        with hold_collection_lock_guard(worktree, recorded_admin=recorded_admin) as worktree_admin:
            if worktree_admin is not None:
                status, _ = _collection_lock_status(worktree_admin[1], owner)
                if status is not LockReleaseStatus.ALREADY_UNLOCKED:
                    raise RemoteJobReconcileError(status or "collection_lock_held")
    except FileNotFoundError:
        if recorded_admin is not None or os.path.lexists(worktree):
            raise


def _recorded_worktree_admin(record: Mapping[str, Any]) -> Path | None:
    if "git_common_dir" not in record and "worktree_admin_name" not in record:
        return None
    common, name = record.get("git_common_dir"), record.get("worktree_admin_name")
    if (
        not isinstance(common, str)
        or not Path(common).is_absolute()
        or ".." in Path(common).parts
        or "\0" in common
        or not isinstance(name, str)
        or Path(name).name != name
        or name in ("", ".", "..")
        or "\0" in name
    ):
        raise RemoteJobReconcileError("collection_admin_unverified")
    return Path(common) / "worktrees" / name


def _foreign_collection_owner(directory: int, name: str) -> CollectionLockOwner | None:
    """Return the owner published at ``name``, or None unless that file verifies as exactly that owner."""
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    except OSError:
        return None
    try:
        before, owner = _read_collection_owner(fd)
        try:
            current = os.stat(name, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            return None
        if owner is None or owner.filename() != name or _identity(before) != _identity(current):
            return None
        return owner
    finally:
        os.close(fd)


def _verified_failed_before_send(state_dir: Path, owner: CollectionLockOwner) -> bool:
    """True only when the owner's job never left its local intent and its pass has ended.

    Such a job has no remote unit to collect, so its lock guards nothing. Any
    doubt (unreadable state, a claim, custody, a pass still running) keeps the lock.
    These reads take no ledger lock, so they only select a candidate. The ledger
    fence in ``_reclaim_failed_before_send`` decides. An intent already fenced
    for this owner still verifies, so a reclaim interrupted after its fence can
    finish the release.
    """
    from .offload_pass import read_pass_state  # noqa: PLC0415

    try:
        job = RemoteJobLedger(state_dir / "remote-jobs").read_job(owner.job_id)
        pass_state = read_pass_state(state_dir, owner.pass_id, strict=True) or {}
        record = _read_adoption_strict(
            _adoption_path(state_dir, owner.job_id), owner.job_id, owner.pass_id, owner.attempt
        )
    except (
        OSError,
        RecursionError,
        RemoteCompletionDeferred,
        RemoteJobLedgerError,
        RemoteJobReconcileError,
        ValueError,
    ):
        return False
    return (
        _terminal_disposition(owner, pass_state, allow_unstamped=True)
        is not DetachedCollectionDisposition.HELD_RETRYABLE
        and (
            (job.get("stage") == "intent" and job.get("submit_state") == "before_send")
            or RemoteJobLedger.before_send_reclaimed(job)
            or RemoteJobLedger.refused_without_unit(job)
        )
        and _spec_identity(job) == (owner.job_id, owner.pass_id, owner.attempt)
        and not _legacy_attached(job)
        and not _custody_is_held(pass_state, job, record)
        and record.get("applied") is False
        and record.get("collection_bound") is True
        and "pending_cleanup" not in record
        and not _claim_is_live(record.get("claim"))
    )


def _fence_before_send_intent(owner: CollectionLockOwner, close: Callable[..., object], **closer: object) -> str | None:
    """Run one bounded ``.ledger.lock`` close of the owner's unclaimed intent.

    None means the intent is durably closed. Otherwise the refusal reason is
    returned and the caller keeps the collection lock. That covers a claim
    that won (``submit_claim_taken``) and every ledger or lock fault (OSError,
    LedgerLockTimeout, an unreadable record). Each refusal is logged at
    WARNING. A fault needs an operator, and a won claim means a delivery is
    sending for a pass that has already ended.
    """
    try:
        close(
            owner.job_id,
            pass_id=owner.pass_id,
            attempt=owner.attempt,
            deadline=time.monotonic() + _LOCK_WAIT_SECONDS,
            **closer,
        )
    except (OSError, RecursionError, RemoteJobLedgerError, ValueError) as exc:
        reason = str(getattr(exc, "reason", type(exc).__name__))
        _logger.warning(
            "kept collection lock job_id=%s reason=%s error_type=%s", owner.job_id, reason, type(exc).__name__
        )
        return reason
    return None


def _fence_failed_before_send(state_dir: Path, owner: CollectionLockOwner, successor: CollectionLockOwner) -> bool:
    """Durably close the owner's unclaimed intent for a successor under ``.ledger.lock``. False keeps its lock."""
    ledger = RemoteJobLedger(state_dir / "remote-jobs")
    return (
        _fence_before_send_intent(owner, ledger.reclaim_failed_before_send_intent, reclaimed_by=asdict(successor))
        is None
    )


def _close_own_failed_before_send(state_dir: Path, owner: CollectionLockOwner) -> str | None:
    """Durably close the owner's own unclaimed intent under ``.ledger.lock``. A reason keeps its lock."""
    if _before_send_fence_hook is not None:
        _before_send_fence_hook(owner)
    ledger = RemoteJobLedger(state_dir / "remote-jobs")
    return _fence_before_send_intent(owner, ledger.close_failed_before_send_intent)


def _unbind_reclaimed_adoption(state_dir: Path, owner: CollectionLockOwner) -> None:
    """Clear the reclaimed owner's collection binding, because its lock is gone.

    Startup replay then has no lock of this owner to look for, so it does not
    report the successor's lock as a foreign owner. Callers hold the adoption
    lock. The fenced ledger record already keeps cleanup away from this job, so
    a failed write here is only logged.
    """
    path = _adoption_path(state_dir, owner.job_id)
    try:
        record = _read_adoption_strict(path, owner.job_id, owner.pass_id, owner.attempt)
        if record.pop("collection_bound", None) is not None:
            _write_json(path, record)
    except (OSError, RemoteJobReconcileError) as exc:
        _logger.warning(
            "reclaimed collection binding kept job_id=%s error_type=%s", owner.job_id, type(exc).__name__
        )


def _reclaim_failed_before_send(state_dir: Path, parent: int, successor: CollectionLockOwner) -> bool:
    """Release the one published lock when its job verifiably failed before send. True means it is gone.

    Callers hold the admin guard and the adoption lock. The guard serializes
    every publication and release in this checkout, so the lock verified here
    is the lock released here. The owner's delivery does not take that guard.
    It takes ``.ledger.lock`` in claim_submit, so the ledger fence closes the
    intent before the unlink. Either the owner claimed first and keeps its lock,
    or its delivery can never send.
    """
    with _collection_lock_directory(parent) as directory:
        if directory is None:
            return False
        names = [entry for entry in os.listdir(directory) if entry.endswith(".lock")]
        if len(names) != 1:
            return False
        owner = _foreign_collection_owner(directory, names[0])
        if owner is None or not _verified_failed_before_send(state_dir, owner):
            return False
        if _before_send_fence_hook is not None:
            _before_send_fence_hook(owner)
        if not _fence_failed_before_send(state_dir, owner, successor):
            return False
        status, _ = _inspect_collection_lock(directory, owner, release=True)
        if status is not LockReleaseStatus.RELEASED:
            return False
        os.fsync(directory)
    _unbind_reclaimed_adoption(state_dir, owner)
    _logger.info("released collection lock job_id=%s after failure before send", owner.job_id)
    return True


def protect_detached_collection(state_dir: Path, worktree: Path, owner: CollectionLockOwner) -> None:
    """Register the native owner before a managed detached submission can send."""
    from .offload_pass import read_pass_state  # noqa: PLC0415

    with _locked(_completion_lock_path(state_dir, owner.job_id)):
        state = read_pass_state(state_dir, owner.pass_id, strict=True) or {}
        worktree_path = state.get("worktree_path")
        if (
            state.get("status") != "running"
            or not _fence_matches(state, owner.job_id, owner.attempt)
            or _dispatch_commit(state) is None
            or not isinstance(worktree_path, str)
            or not Path(worktree_path).is_absolute()
            or Path(worktree_path).resolve() != worktree.resolve()
        ):
            raise RemoteJobReconcileError("collection_owner_unverified")
        adoption = _adoption_path(state_dir, owner.job_id)
        with _locked(adoption.parent / ".lock"):
            current = _read_adoption_strict(adoption, owner.job_id, owner.pass_id, owner.attempt)
            if current.get("applied") is True:
                raise RemoteJobReconcileError("collection_already_terminal")
            with hold_collection_lock_guard(worktree) as worktree_admin:
                if worktree_admin is None:
                    raise RemoteJobReconcileError("collection_lock_unavailable")
                git_dir, parent = worktree_admin
                if _recorded_worktree_admin(current) not in (None, git_dir):
                    raise RemoteJobReconcileError("collection_admin_unverified")
                first_binding = current.get("collection_bound") is not True
                _write_adoption_unlocked(
                    state_dir, **asdict(owner), now=_clock_now(None), applied=False, collection_admin=git_dir
                )
                try:
                    _publish_collection_lock(parent, owner)
                except RemoteJobReconcileError as exc:
                    if exc.reason == LockReleaseStatus.FOREIGN_LOCK_OWNER:
                        if _reclaim_failed_before_send(state_dir, parent, owner):
                            _publish_collection_lock(parent, owner)
                            return
                        if (
                            first_binding
                            and _fence_before_send_intent(
                                owner,
                                RemoteJobLedger(state_dir / "remote-jobs").close_failed_before_send_intent,
                                refusal_reason=COLLECTION_LOCK_REFUSAL_REASON,
                            )
                            is None
                        ):
                            _unbind_reclaimed_adoption(state_dir, owner)
                            raise CollectionLockNotAcquired(exc.reason) from exc
                    raise


def reconcile_remote_jobs_at_startup(
    *,
    state_dir: str | os.PathLike[str],
    orchestrator_root: str | os.PathLike[str],
    vm_jobs: Sequence[Mapping[str, Any]] | None = None,
    sweep: Callable[[], object] | None = None,
    sweep_argv: Sequence[str] | None = None,
    sweep_cwd: str | None = None,
    sweep_timeout: float = SWEEP_TIMEOUT_SECONDS,
    complete_pass: Callable[..., object] | None = None,
    clock: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Re-adopt daemon-owned ledger jobs and quarantine VM jobs missing from the ledger.

    ``vm_jobs`` is an in-process sweep report. Otherwise ``sweep`` or
    ``sweep_argv`` supplies that report. With none of them set, ledger jobs are
    still re-adopted and ``orphans_known`` stays false: the VM was not observed.
    Pending cleanup is replayed from its durable receipt even if a job has
    disappeared from inventory or already left the open ledger.
    """

    resolved_state = Path(state_dir)
    resolved_root = Path(orchestrator_root)
    now = _clock_now(clock)
    result: dict[str, Any] = {
        "ok": True,
        "adopted": [],
        "completed": [],
        "refused": [],
        "orphans": [],
        "skipped_legacy_attached": [],
        "sweep_status": "not_run",
        "sweep_error": None,
        "orphans_known": False,
        "invalid_lines": 0,
        "ingest_skips": 0,
        "purged": [],
        "purge_failures": [],
        "completion_errors": [],
    }
    ledger = RemoteJobLedger(resolved_state / "remote-jobs")
    applied_ids: set[str] = set()
    rewritten_ids: set[str] = set()
    jobs = _load_sweep(
        result,
        vm_jobs=vm_jobs,
        sweep=sweep,
        sweep_argv=sweep_argv,
        sweep_cwd=sweep_cwd,
        sweep_timeout=sweep_timeout,
    )
    held_jobs: set[str] = set()
    records = _open_ledger_jobs(ledger, result, held_jobs)
    if records is None:
        return result
    observed: list[Mapping[str, Any]] = []
    for report in jobs or ():
        job_id = _ingest_job_id(report, result)
        if job_id is None or job_id in held_jobs:
            continue
        observed.append(report)
        state = report.get("state")
        if state in ("unknown", "unreachable") or (report.get("observer_error") and state not in _TERMINAL_STATES):
            held_jobs.add(job_id)
            result["ok"] = False
            result["refused"].append(
                {
                    "job_id": job_id,
                    "attempt": report.get("attempt"),
                    "reason": "remote_state_unknown",
                    "state": "unknown",
                    "remote_state": state,
                    "observer_error": report.get("observer_error"),
                }
            )
    _replay_pending_cleanups(resolved_state, result, held_jobs)
    _readopt_running_jobs(
        records,
        state_dir=resolved_state,
        now=now,
        result=result,
        held_jobs=held_jobs,
    )
    finisher = complete_pass or _default_complete
    # Durable done is terminal VM evidence, even when no new inventory is
    # available. Only a complete inventory can prompt a missing intent's
    # collector to seek proof. Its synthetic report cannot settle the pass.
    # Observed jobs go through report validation below, preserving
    # fences, uncertain observations and the legacy attached rescue path.
    observed_ids = {report["job_id"] for report in observed}
    for record in records:
        absent_candidate = result["orphans_known"] and ledger.never_sent_question_allowed(record)
        if (record.get("stage") != "done" and not absent_candidate) or result["sweep_status"] == "failed":
            continue
        identity = _spec_identity(record)
        if identity is None:
            continue  # readoption already reported the malformed identity
        job_id, _pass_id, attempt = identity
        if job_id in held_jobs or job_id in observed_ids or _legacy_attached(record):
            continue
        _ingest_known_report(
            {"job_id": job_id, "attempt": attempt, "state": record.get("remote_state", "done")},
            record,
            job_id=job_id,
            state_dir=resolved_state,
            orchestrator_root=resolved_root,
            now=now,
            result=result,
            complete_pass=finisher,
            applied_ids=applied_ids,
        )
    if jobs is None:
        return result
    try:
        known = ledger.job_ids()
    except OSError as exc:
        _refuse_ledger_inventory(result, exc)
        return result
    for report in observed:
        if report["job_id"] in held_jobs or (not result["orphans_known"] and report["job_id"] not in known):
            continue
        _ingest_report(
            report,
            ledger=ledger,
            known=known,
            state_dir=resolved_state,
            orchestrator_root=resolved_root,
            now=now,
            result=result,
            complete_pass=finisher,
            applied_ids=applied_ids,
            rewritten_ids=rewritten_ids,
        )
    purged, purge_failures = _purge_quarantine(
        resolved_state / "remote-jobs" / "quarantine",
        now,
        skip_ids=rewritten_ids | held_jobs,
    )
    result["purged"] = purged
    result["purge_failures"] = purge_failures
    if purge_failures:
        result["ok"] = False
    return result


def _open_ledger_jobs(ledger: RemoteJobLedger, result: dict[str, Any], held_jobs: set[str]) -> list[dict] | None:
    def refuse_record(job_id: str, exc: Exception) -> None:
        held_jobs.add(job_id)
        result["ok"] = result["orphans_known"] = False
        result["refused"].append(
            {
                "job_id": job_id,
                "state": "unknown",
                "store": "remote-jobs/ledger",
                "path": f"remote-jobs/ledger/{job_id}.json",
                "reason": "ledger_read_error",
                "error_type": type(exc).__name__,
            }
        )

    try:
        records = ledger.open_jobs(on_read_error=refuse_record)
    except (OSError, ValueError, RecursionError, RemoteJobLedgerError) as exc:
        _refuse_ledger_inventory(result, exc)
        return None

    daemon_records = []
    for record in records:
        identity = _spec_identity(record)
        if identity is not None and _is_adapter_custody_job(record):
            held_jobs.add(identity[0])
            continue
        # Readoption reports malformed identities. Orphan detection uses ledger.job_ids().
        daemon_records.append(record)
    return daemon_records


def _refuse_ledger_inventory(result: dict[str, Any], exc: Exception) -> None:
    result["ok"] = False
    result["orphans_known"] = False
    result["refused"].append(
        {
            "state": "unknown",
            "store": "remote-jobs/ledger",
            "reason": "ledger_read_error",
            "error_type": type(exc).__name__,
        }
    )


def _readopt_running_jobs(
    records: list[dict],
    *,
    state_dir: Path,
    now: datetime,
    result: dict[str, Any],
    held_jobs: set[str],
) -> None:
    seen: set[str] = set()
    for record in records:
        identity = _spec_identity(record)
        if identity is None:
            job_id, _pass_id, attempt = _spec_identity_parts(record)
            _refuse_missing_spec_identity(result, job_id=job_id, attempt=attempt)
            continue
        job_id, pass_id, attempt = identity
        if job_id in held_jobs:
            continue
        pass_state = _observed_pass_state(state_dir, result, job_id=job_id, pass_id=pass_id, attempt=attempt)
        if pass_state is None:
            held_jobs.add(job_id)
            continue
        if "plan_review_binding" in record["spec"]:
            continue
        pass_result = pass_state.get("result")
        # A done/pending receipt is still owned by the fenced remote job.
        if not (
            pass_state.get("status") == "running"
            or pass_state.get("status") == "done"
            and isinstance(pass_result, Mapping)
            and pass_result.get("outcome") == "remote_job_pending"
        ):
            continue
        fence_reason = _fence_reason(pass_state, job_id=job_id, attempt=attempt)
        if fence_reason is not None:
            _refuse_presented(
                result,
                pass_state,
                job_id=job_id,
                attempt=attempt,
                reason=fence_reason,
            )
            continue
        if not _record_adoption(state_dir, result, job_id=job_id, pass_id=pass_id, attempt=attempt, now=now):
            held_jobs.add(job_id)
            continue
        if job_id not in seen:
            seen.add(job_id)
            result["adopted"].append({"job_id": job_id, "attempt": attempt, "pass_id": pass_id})


def _ingest_report(
    report: object,
    *,
    ledger: RemoteJobLedger,
    known: set[str],
    state_dir: Path,
    orchestrator_root: Path,
    now: datetime,
    result: dict[str, Any],
    complete_pass: Callable[..., object],
    applied_ids: set[str],
    rewritten_ids: set[str],
) -> None:
    job_id = _ingest_job_id(report, result)
    if job_id is None or not isinstance(report, Mapping):
        return  # _ingest_job_id already refused it
    if _legacy_attached(report):
        if job_id not in result["skipped_legacy_attached"]:
            result["skipped_legacy_attached"].append(job_id)
        return
    if job_id not in known:
        _quarantine_orphan(state_dir, report, job_id=job_id, now=now, result=result, rewritten_ids=rewritten_ids)
        return
    record = _ingest_ledger_record(
        ledger, report, job_id=job_id, state_dir=state_dir, now=now, result=result, rewritten_ids=rewritten_ids
    )
    if record is None or _hold_contradicted_refusal(ledger, report, record, job_id=job_id, result=result):
        return
    _ingest_known_report(
        report,
        record,
        job_id=job_id,
        state_dir=state_dir,
        orchestrator_root=orchestrator_root,
        now=now,
        result=result,
        complete_pass=complete_pass,
        applied_ids=applied_ids,
    )


def _hold_contradicted_refusal(
    ledger: RemoteJobLedger,
    report: Mapping[str, Any],
    record: Mapping[str, Any],
    *,
    job_id: str,
    result: dict[str, Any],
) -> bool:
    if (
        report.get("state") == "done"
        and record.get("refusal_reason") == "remote_job_never_sent"
        and RemoteJobLedger.refused_without_unit(record)
    ):
        return record.get("stage") == "completed"
    if report.get("state") in ("unknown", "unreachable"):
        return False
    hold = record.get("custody_hold")
    already_held = (
        record.get("submit_state") == "refused"
        and isinstance(hold, Mapping)
        and hold.get("active") is True
        and hold.get("reason") == REFUSED_SUBMIT_CONTRADICTED
    )
    if not RemoteJobLedger.refused_without_unit(record) and not already_held:
        return False
    if RemoteJobLedger.refused_without_unit(record):
        try:
            ledger.hold_refused_submit(job_id, {"state": report.get("state"), "attempt": report.get("attempt")})
        except (OSError, RemoteJobLedgerError, ValueError) as exc:
            _refuse_ledger_read(result, report, job_id, exc)
            return True
    result["ok"] = False
    identity = _spec_identity(record)
    attempt = _presented_attempt(report, identity[2] if identity is not None else 0)
    _refuse(result, job_id=job_id, attempt=attempt, reason=REFUSED_SUBMIT_CONTRADICTED)
    return True


def _ingest_job_id(report: object, result: dict[str, Any]) -> str | None:
    """Return the report's job_id, or refuse the report as ``report_unreadable``.

    ``_validate_sweep_rows`` already fails the sweep for such a row, so this is
    the second line of defence: an unreadable report is never skipped silently.
    """

    job_id = report.get("job_id") if isinstance(report, Mapping) else None
    if isinstance(job_id, str) and JOB_ID_RE.fullmatch(job_id) is not None:
        return job_id
    result["ok"] = False
    result["orphans_known"] = False
    result["invalid_lines"] += 1
    result["refused"].append({"reason": "report_unreadable"})
    _logger.warning(
        "remote job reconcile refused event=remote_job_report_unreadable reason=report_unreadable report_type=%s",
        type(report).__name__,
    )
    return None


def _ingest_ledger_record(
    ledger: RemoteJobLedger,
    report: Mapping[str, Any],
    *,
    job_id: str,
    state_dir: Path,
    now: datetime,
    result: dict[str, Any],
    rewritten_ids: set[str],
) -> Mapping[str, Any] | None:
    try:
        return ledger.read_job(job_id)
    except RemoteJobLedgerError as exc:
        if exc.reason == "job_not_found":
            _quarantine_orphan(state_dir, report, job_id=job_id, now=now, result=result, rewritten_ids=rewritten_ids)
            return None
        _refuse_ledger_read(result, report, job_id, exc)
        return None
    except Exception as exc:  # noqa: BLE001 — a ledger read failure must stay visible
        _refuse_ledger_read(result, report, job_id, exc)
        return None


def _ingest_known_report(
    report: Mapping[str, Any],
    record: Mapping[str, Any],
    *,
    job_id: str,
    state_dir: Path,
    orchestrator_root: Path,
    now: datetime,
    result: dict[str, Any],
    complete_pass: Callable[..., object],
    applied_ids: set[str],
) -> None:
    candidate = _completion_candidate(report, record, job_id=job_id, state_dir=state_dir, now=now, result=result)
    if candidate is None:
        return
    pass_id, attempt, pass_state = candidate
    _apply_once(
        job_id,
        attempt=attempt,
        pass_id=pass_id,
        pass_state=pass_state,
        state_dir=state_dir,
        orchestrator_root=orchestrator_root,
        now=now,
        result=result,
        complete_pass=complete_pass,
        applied_ids=applied_ids,
    )


def _completion_candidate(
    report: Mapping[str, Any],
    record: Mapping[str, Any],
    *,
    job_id: str,
    state_dir: Path,
    now: datetime,
    result: dict[str, Any],
) -> tuple[str, int, dict[str, Any]] | None:
    identity = _spec_identity(record)
    if identity is None:
        _refuse_missing_spec_identity(result, job_id=job_id, attempt=_presented_attempt(report, 0))
        return None
    # A report can resolve to an adapter record outside the open-job snapshot.
    if _is_adapter_custody_job(record):
        return None
    # A legacy native row cannot invert its job digest on the VM. Verify its
    # preimage against the retained spec before presenting the recovered fence.
    if report.get("legacy_attempt") is True and report.get("attempt") is None:
        spec = record["spec"]
        task, lane = spec.get("task_ref"), spec.get("lane_id")
        if isinstance(task, str) and isinstance(lane, str):
            if lane_lifecycle_contracts.job_id_for(task, lane, spec["pass_id"], spec["attempt"]) == job_id:
                report = {**report, "attempt": spec["attempt"]}
    _job_id, pass_id, attempt = identity
    if "plan_review_binding" in record["spec"]:
        # This reservation has its own producer and no lane pass fence.
        if _observed_pass_state(state_dir, result, job_id=job_id, pass_id=pass_id, attempt=attempt) is None:
            return None
        if (failure := plan_review_failure(record)) is not None:
            result.setdefault("plan_review_failures", []).append(failure)
        elif record.get("stage") != "completed" and report.get("state") in _TERMINAL_STATES:
            _refuse(result, job_id=job_id, attempt=attempt, reason="plan_review_owner_pending")
        return None
    pass_state = _fenced_pass_state(report, record, state_dir, result, job_id=job_id, pass_id=pass_id, attempt=attempt)
    if pass_state is None:
        return None
    if not _record_adoption(state_dir, result, job_id=job_id, pass_id=pass_id, attempt=attempt, now=now):
        return None
    if report.get("state") not in _TERMINAL_STATES:
        return None
    if report.get("state") != "done" and report.get("observer_error") is not None:
        return None
    return pass_id, attempt, pass_state


def _fenced_pass_state(
    report: Mapping[str, Any],
    record: Mapping[str, Any],
    state_dir: Path,
    result: dict[str, Any],
    *,
    job_id: str,
    pass_id: str,
    attempt: int,
) -> dict[str, Any] | None:
    pass_state = _observed_pass_state(state_dir, result, job_id=job_id, pass_id=pass_id, attempt=attempt)
    if pass_state is None:
        return None
    # RES-10: the pass attempt is the only token allowed to apply, including
    # after this same startup has already finished the current attempt.
    fence_reason = _fence_reason(pass_state, job_id=job_id, attempt=attempt)
    if fence_reason is not None:
        _refuse_presented(result, pass_state, job_id=job_id, attempt=attempt, reason=fence_reason)
        return None
    report_reason = _fence_reason(report, job_id=job_id, attempt=attempt)
    if report_reason is not None:
        _refuse_presented(result, report, job_id=job_id, attempt=attempt, reason=report_reason)
        return None
    pass_result = pass_state.get("result")
    if pass_state.get("status") == "running" or (
        pass_state.get("status") == "done"
        and isinstance(pass_result, Mapping)
        and pass_result.get("outcome") == "remote_job_pending"
    ):
        return pass_state
    if record.get("stage") == "done" and isinstance(pass_result, Mapping):
        owner = CollectionLockOwner(pass_id, job_id, attempt)
        if (
            _terminal_disposition(owner, pass_state, allow_unstamped=True).terminal
            and _detached_terminal_spec(owner, pass_state, record) is not None
        ):
            # The engine may have published the result before the collector
            # stamped terminality and advanced the ledger.
            return pass_state
    return None


class _Renew(Enum):
    renewed = "renewed"
    applied = "applied"
    absent = "absent"
    other_owner = "other_owner"
    invalid = "invalid"


@dataclass(frozen=True)
class _HeldClaim:
    """A completion claim this process owns, with the fence token that proves it (RES-10)."""

    state_dir: Path
    job_id: str
    attempt: int
    pass_id: str
    now: datetime
    fence_token: str

    def _fence(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "attempt": self.attempt,
            "pass_id": self.pass_id,
            "now": self.now,
            "fence_token": self.fence_token,
        }

    def renew(self) -> tuple[_Renew, float | None]:
        return _renew_completion_claim(self.state_dir, **self._fence())

    def release(self) -> bool:
        return _release_own_claim(self.state_dir, **self._fence())

    def finish(self, pending_cleanup: dict[str, Any] | None) -> bool:
        return _finish_applied_claim(self.state_dir, **self._fence(), pending_cleanup=pending_cleanup)

    def start_heartbeat(
        self, stop: threading.Event, started: float, completion_deadline: float | None
    ) -> threading.Thread:
        beater = threading.Thread(
            target=_heartbeat_completion_claim,
            kwargs={
                **self._fence(),
                "state_dir": self.state_dir,
                "started": started,
                "stop": stop,
                "completion_deadline": completion_deadline,
            },
            name="remote-job-claim-heartbeat",
            daemon=True,
        )
        beater.start()
        return beater


class _Completion(NamedTuple):
    """What ran under the claim: a lost fence, a failure and its phase, or the outcome."""

    lost_fence: bool = False
    error: Exception | None = None
    phase: str = "complete_pass"
    outcome: object = None


class _Release(Enum):
    RELEASED = "released"
    NOT_OWNED = "not_owned"
    FAILED = "failed"


def _apply_once(
    job_id: str,
    *,
    attempt: int,
    pass_id: str,
    state_dir: Path,
    orchestrator_root: Path,
    now: datetime,
    result: dict[str, Any],
    complete_pass: Callable[..., object],
    applied_ids: set[str],
    pass_state: dict[str, Any] | None = None,
) -> None:
    if job_id in applied_ids:
        return
    try:
        budget = _completion_budget(complete_pass, pass_state)
    except ValueError as exc:
        result["ok"] = False
        result["completion_errors"].append({"job_id": job_id, "reason": str(exc)})
        return
    claim = _acquire_for_completion(
        job_id, attempt=attempt, pass_id=pass_id, state_dir=state_dir, now=now, result=result, applied_ids=applied_ids
    )
    if claim is not None:
        _complete_under_claim(
            claim,
            orchestrator_root=orchestrator_root,
            result=result,
            complete_pass=complete_pass,
            applied_ids=applied_ids,
            completion_budget=budget,
        )


def _completion_budget(complete_pass: Callable[..., object], pass_state: dict[str, Any] | None) -> float | None:
    """Production completion carries its configured budget; injected callbacks keep the compatibility bound."""

    if complete_pass is not _default_complete:
        return None
    from .offload_pass import completion_timeout_seconds  # noqa: PLC0415

    if pass_state is None:
        raise ValueError("pass_state_unobserved")
    return completion_timeout_seconds(pass_state)


def _acquire_for_completion(
    job_id: str,
    *,
    attempt: int,
    pass_id: str,
    state_dir: Path,
    now: datetime,
    result: dict[str, Any],
    applied_ids: set[str],
) -> _HeldClaim | None:
    """Return the claim only when this call acquired it; any other decision is settled here."""

    try:
        decision, fence_token = _acquire_completion_claim(
            state_dir, job_id=job_id, attempt=attempt, pass_id=pass_id, now=now
        )
    except (OSError, RemoteJobReconcileError) as exc:
        _refuse_adoption_io(state_dir, result, job_id=job_id, attempt=attempt, exc=exc)
        return None
    if decision == "skip":
        return None
    if decision == "held":
        _refuse(result, job_id=job_id, attempt=attempt, reason="claim_held")
        return None
    if decision == "recovered":
        applied_ids.add(job_id)
        result["completed"].append(job_id)
        _resume_pending_cleanup(state_dir, CollectionLockOwner(pass_id, job_id, attempt), result)
        return None
    if not isinstance(fence_token, str) or not fence_token:
        _refuse(result, job_id=job_id, attempt=attempt, reason="stale_fence")
        result["ok"] = False
        return None
    return _HeldClaim(state_dir, job_id, attempt, pass_id, now, fence_token)


def _complete_under_claim(
    claim: _HeldClaim,
    *,
    orchestrator_root: Path,
    result: dict[str, Any],
    complete_pass: Callable[..., object],
    applied_ids: set[str],
    completion_budget: float | None,
) -> None:
    """Run ``complete_pass`` while a heartbeat keeps the lease, then leave through the fence (RES-10)."""

    stop = threading.Event()
    started = time.monotonic()
    deadline = started + completion_budget if completion_budget is not None else None
    beater = claim.start_heartbeat(stop, started, deadline)
    try:
        done = _run_under_claim(
            claim,
            orchestrator_root=orchestrator_root,
            complete_pass=complete_pass,
            started=started,
            completion_deadline=deadline,
        )
    finally:
        _stop_claim_heartbeat(stop, beater)
    if done.lost_fence:
        _refuse_stale_fence(result, claim)
    elif done.error is not None:
        _fail_completion(result, claim, done)
    elif not isinstance(done.outcome, dict) or done.outcome.get("terminal") is not True:
        result.setdefault("collection_dispositions", {})[claim.job_id] = DetachedCollectionDisposition.HELD_RETRYABLE
        _settle_nonterminal_claim(result, claim)
        if isinstance(done.outcome, dict) and done.outcome.get("reason") == "pass_state_unreadable":
            result["ok"] = False
            _refuse(
                result,
                job_id=claim.job_id,
                attempt=claim.attempt,
                reason=done.outcome["reason"],
                store=done.outcome.get("store"),
                error_type=done.outcome.get("error_type"),
            )
    else:
        _finalize_completion(result, claim, applied_ids)


def _settle_nonterminal_claim(result: dict[str, Any], claim: _HeldClaim) -> None:
    released = _release_claim(claim)
    match released:
        case _Release.RELEASED:
            return
        case _Release.NOT_OWNED:
            _refuse_stale_fence(result, claim)
        case _Release.FAILED:
            result["ok"] = False
            result["completion_errors"].append({"job_id": claim.job_id, "reason": "claim_release_failed"})


def _finalize_completion(result: dict[str, Any], claim: _HeldClaim, applied_ids: set[str]) -> None:
    owner = CollectionLockOwner(claim.pass_id, claim.job_id, claim.attempt)
    try:
        pass_state = _observed_pass_state(claim.state_dir, result, **asdict(owner))
        if pass_state is None:
            return
        disposition = _terminal_disposition(owner, pass_state)
        pending = None
        if disposition.terminal:
            job = RemoteJobLedger(claim.state_dir / "remote-jobs").read_job(owner.job_id)
            pending = _cleanup_record(owner, pass_state, job, disposition)
        finished = claim.finish(pending)
    except Exception as exc:  # noqa: BLE001 — finalization failure must not stop the sweep
        result["ok"] = False
        result["completion_errors"].append(
            {"job_id": claim.job_id, "reason": f"finalize: {type(exc).__name__}: {exc}"[:500]}
        )
        _logger.warning(
            "remote job reconcile finalize failed event=remote_job_claim_finalize_failed job_id=%s reason=%s",
            claim.job_id,
            getattr(exc, "reason", type(exc).__name__),
        )
        return
    if finished:
        applied_ids.add(claim.job_id)
        result["completed"].append(claim.job_id)
        result.setdefault("collection_dispositions", {})[claim.job_id] = disposition
        if pending is not None:
            _resume_pending_cleanup(claim.state_dir, owner, result)
    else:
        _refuse_stale_fence(result, claim)


def _terminal_disposition(
    owner: CollectionLockOwner, pass_state: Mapping[str, Any], *, allow_unstamped: bool = False
) -> DetachedCollectionDisposition:
    from .offload_pass import PASS_OUTCOMES  # noqa: PLC0415
    from .pass_terminality import pass_outcome_is_terminal  # noqa: PLC0415

    terminal = pass_state.get("result")
    if (
        pass_state.get("status") != "done"
        or not _fence_matches(pass_state, owner.job_id, owner.attempt)
        or not isinstance(terminal, Mapping)
        or not pass_outcome_is_terminal(terminal.get("outcome"))
        or any(
            key in terminal and (type(terminal[key]) is not type(value) or terminal[key] != value)
            for key, value in asdict(owner).items()
        )
    ):
        return DetachedCollectionDisposition.HELD_RETRYABLE
    if terminal.get("terminal") is not True and (
        not allow_unstamped or "terminal" in terminal or terminal["outcome"] not in PASS_OUTCOMES
    ):
        return DetachedCollectionDisposition.HELD_RETRYABLE
    collection = pass_state.get("detached_collection")
    if terminal.get("reason") == "remote_collection_retry_exhausted":
        return DetachedCollectionDisposition.EXPIRED_TERMINAL
    if isinstance(collection, Mapping) and collection.get("job_id") == owner.job_id:
        return DetachedCollectionDisposition.COLLECTED
    return DetachedCollectionDisposition.FAILED_TERMINAL


def _custody_is_held(*sources: Mapping[str, Any]) -> bool:
    for source in sources:
        hold = source.get("custody_hold")
        if hold is not None and (not isinstance(hold, Mapping) or hold.get("active") is not False):
            return True
        if source.get("administration") or source.get("custody_holds") or source.get("source_holds"):
            return True
    return False


def _dispatch_commit(state: Mapping[str, Any]) -> str | None:
    configuration = state.get("completion_config")
    commit = configuration.get("start_head_ref") if isinstance(configuration, Mapping) else None
    return commit if isinstance(commit, str) and _GIT_OID_RE.fullmatch(commit) else None


def _detached_terminal_spec(
    owner: CollectionLockOwner, state: Mapping[str, Any], job: Mapping[str, Any]
) -> Mapping[str, Any] | None:
    """Verify the detached identity and custody of an observed terminal result."""
    if _custody_is_held(state, state["result"], job) or RemoteJobLedger.before_send_reclaimed(job):
        # A reclaimed intent never sent, so it has no remote result or cleanup target.
        # An intent its owner closed keeps its spec: that owner still releases its own lock.
        return None
    if _spec_identity(job) != (owner.job_id, owner.pass_id, owner.attempt) or _legacy_attached(job):
        return None
    spec = job["spec"]
    task, lane, branch = (spec.get(key) for key in ("task_ref", "lane_id", "branch"))
    if (
        "plan_review_binding" in spec
        or not all(isinstance(value, str) and value for value in (task, lane, branch))
        or lane_lifecycle_contracts.job_id_for(task, lane, owner.pass_id, owner.attempt) != owner.job_id
    ):
        return None
    return spec


def _cleanup_record(
    owner: CollectionLockOwner,
    state: Mapping[str, Any],
    job: Mapping[str, Any],
    disposition: DetachedCollectionDisposition,
) -> dict[str, Any] | None:
    spec = _detached_terminal_spec(owner, state, job)
    if spec is None or RemoteJobLedger.refused_without_lock(job):
        return None
    commit = _dispatch_commit(state)
    worktree = state.get("worktree_path")
    if commit is None or (worktree is not None and (not isinstance(worktree, str) or not Path(worktree).is_absolute())):
        return None
    cleanup = {
        **asdict(owner),
        "disposition": disposition.value,
        "worktree_path": worktree,
        "commit_sha": commit,
        "local_done": False,
        "vm_done": False,
    }
    if job.get("refusal_reason") == "remote_job_never_sent":
        return {**cleanup, "vm_cleanup_hold_reason": "remote_job_never_sent"}
    binding = spec.get("recovery_transport")
    route = binding.get("route") if isinstance(binding, Mapping) else None
    if route is None:
        # A legacy job may have used an unknown host or root. Only local cleanup is bound.
        return {**cleanup, "vm_cleanup_hold_reason": _VM_CLEANUP_ROUTE_MISSING}
    if not isinstance(route, dict):
        return None
    host, sandbox = route.get("WORKBAY_REMOTE_GATE_HOST"), route.get("WORKBAY_REMOTE_AGENT_ROOT")
    if (
        not isinstance(host, str)
        or _GATE_HOST_RE.fullmatch(host) is None
        or not isinstance(sandbox, str)
        or not PurePosixPath(sandbox).name
    ):
        return None
    try:
        if resolve_remote_agent_root(route) != sandbox:
            return None
    except ValueError:
        return None
    root = PurePosixPath(sandbox) / ".jobs"
    return {
        **cleanup,
        "remote_job_dir": (root / owner.job_id).as_posix(),
        "remote_gate_host": host,
        "sandbox_root": sandbox,
        "unit": f"workbay-lane-{lane_lifecycle_contracts.lane_key_for_branch(spec['branch'])}-job-{owner.job_id}.service",
    }


def _ledger_before_send(job: Mapping[str, Any]) -> bool:
    """An unclaimed intent. Its delivery can still claim it, so cleanup must close it before any release."""
    return job.get("stage") == "intent" and job.get("submit_state") == "before_send"


def _ledger_ready_for_cleanup(job: Mapping[str, Any]) -> bool:
    """True when no delivery can still send this job, so its own lock guards nothing live.

    An open ``before_send`` intent is never ready. Its delivery claims under
    ``.ledger.lock``, so only the closed record that
    close_failed_before_send_intent writes under that lock (completed,
    before_send_owner_closed) makes the owner's lock releasable.
    """
    if RemoteJobLedger.before_send_reclaimed(job):
        # This job never sent, and its successor already released its lock under the fence.
        return False
    return job.get("stage") == "completed" or (job.get("stage") == "intent" and job.get("submit_state") == "refused")


def _ledger_cleanup_candidate(job: Mapping[str, Any]) -> bool:
    """Replay visits jobs that are ready, and unclaimed intents that its cleanup closes first."""
    return _ledger_ready_for_cleanup(job) or _ledger_before_send(job)


def _replay_pending_cleanups(state_dir: Path, result: dict[str, Any], held_jobs: set[str]) -> None:
    try:
        paths = sorted(_adoption_path(state_dir, "").parent.iterdir())
    except FileNotFoundError:
        return
    except OSError as exc:
        result["ok"] = False
        result.setdefault("cleanup_errors", []).append(
            {"reason": "cleanup_inventory_unreadable", "error_type": type(exc).__name__}
        )
        return
    ledger = RemoteJobLedger(state_dir / "remote-jobs")
    for path in paths:
        job_id = path.stem
        if path.suffix != ".json" or not JOB_ID_RE.fullmatch(job_id) or job_id in held_jobs:
            continue
        try:
            hint = _read_json(path)
            if not hint or not ("pending_cleanup" in hint or hint.get("collection_bound") is True or "claim" in hint):
                continue
            # Completed checkpoints are immutable and need no VM or pass reads.
            pending = hint.get("pending_cleanup")
            if isinstance(pending, dict) and pending.get("local_done") is True and pending.get("vm_done") is True:
                continue
            owner = CollectionLockOwner(hint.get("pass_id"), job_id, hint.get("attempt"))
            if "pending_cleanup" not in hint and _claim_is_live(hint.get("claim")):
                continue
            job = ledger.read_job(job_id)
            if _is_adapter_custody_job(job) or (
                "pending_cleanup" not in hint and not _ledger_cleanup_candidate(job)
            ):
                continue
        except (ValueError, RecursionError) as exc:
            _cleanup_error(result, job_id, "cleanup_adoption_unreadable", exc)
            continue
        except (OSError, RemoteJobLedgerError) as exc:
            _cleanup_error(result, job_id, "cleanup_ledger_unreadable", exc)
            continue
        _resume_pending_cleanup(state_dir, owner, result)


def _cleanup_error(result: dict[str, Any], job_id: str, reason: str, exc: Exception) -> None:
    result["ok"] = False
    result.setdefault("cleanup_errors", []).append(
        {"job_id": job_id, "reason": reason, "error_type": type(exc).__name__}
    )
    _logger.warning("remote job cleanup pending job_id=%s reason=%s", job_id, reason)


def release_terminal_collection_lock_if_unclaimed(state_dir: Path, owner: CollectionLockOwner) -> dict[str, Any]:
    """Checkpoint the local release for a durable terminal job with no live claimant."""
    result: dict[str, Any] = {"ok": True}
    _resume_pending_cleanup(state_dir, owner, result, local_only=True)
    return result


def _resume_pending_cleanup(
    state_dir: Path, owner: CollectionLockOwner, result: dict[str, Any], *, local_only: bool = False
) -> None:
    # Completion/reharvest and competing sweeps share this per-job guard.
    try:
        with _locked(_completion_lock_path(state_dir, owner.job_id)):
            _reap_adopted_job(state_dir, owner, result, local_only=local_only)
    except (
        RemoteJobReconcileError,
        RemoteJobLedgerError,
        RemoteCompletionDeferred,
        OSError,
        ValueError,
        subprocess.SubprocessError,
    ) as exc:
        _cleanup_error(
            result, owner.job_id, str(getattr(exc, "reason", getattr(exc, "kind", "cleanup_unavailable"))), exc
        )
    except Exception as exc:  # noqa: BLE001 — a cleanup error cannot undo a published terminal result
        if not local_only:
            raise
        _cleanup_error(result, owner.job_id, "cleanup_unavailable", exc)


def _reap_adopted_job(
    state_dir: Path, owner: CollectionLockOwner, result: dict[str, Any], *, local_only: bool = False
) -> None:
    from .detached_auto_reap import (  # noqa: PLC0415
        DetachedReapReceipt,
        DetachedReapRefusedError,
        ReapRefusalKind,
        ReceiptKeyedReapPlan,
        VMJobCleanupStatus,
        cleanup_native_vm_job,
        execute_receipt_keyed_reap,
        plan_receipt_keyed_reap,
    )
    from .offload_pass import read_pass_state  # noqa: PLC0415

    def evidence() -> tuple[dict[str, Any], dict, DetachedCollectionDisposition, dict[str, Any] | None]:
        state = read_pass_state(state_dir, owner.pass_id, strict=True) or {}
        disposition = _terminal_disposition(owner, state)
        job = ledger.read_job(owner.job_id)
        expected = _cleanup_record(owner, state, job, disposition) if disposition.terminal else None
        return state, job, disposition, expected

    def check_custody() -> None:
        state, job, live_disposition, live = evidence()
        if live_disposition.terminal and _custody_is_held(state, state["result"], job):
            raise RemoteJobReconcileError("custody_hold_active")
        if live != expected or not _ledger_ready_for_cleanup(job):
            raise RemoteJobReconcileError("cleanup_identity_unverified")

    def checkpoint(step: str) -> None:
        with _locked(path.parent / ".lock"):
            record = _read_adoption_strict(path, owner.job_id, owner.pass_id, owner.attempt)
            if record.get("pending_cleanup") != pending or record["applied"] is not True:
                raise RemoteJobReconcileError("cleanup_checkpoint_changed")
            updated = {**pending, step: True}
            _write_json(path, {**record, "pending_cleanup": updated})
            pending.update(updated)

    ledger = RemoteJobLedger(state_dir / "remote-jobs")
    path = _adoption_path(state_dir, owner.job_id)
    with _locked(path.parent / ".lock"):
        record = _read_adoption_strict(path, owner.job_id, owner.pass_id, owner.attempt)
        if not record or ((local_only or "pending_cleanup" not in record) and _claim_is_live(record.get("claim"))):
            return
        pending = record.get("pending_cleanup")
        if "pending_cleanup" in record and not isinstance(pending, dict):
            raise RemoteJobReconcileError("cleanup_receipt_unverified")
        if (
            isinstance(pending, dict)
            and pending.get("local_done") is True
            and (local_only or pending.get("vm_done") is True)
        ):
            return
        state, job, disposition, expected = evidence()
        if disposition.terminal and _custody_is_held(state, state["result"], job):
            raise RemoteJobReconcileError("custody_hold_active")
        if expected is not None and _ledger_before_send(job):
            # [CON-11] Atomicity violation (check-then-act) (Operating Systems:
            # Three Easy Pieces, ch. 32). The pass ended before send, but its
            # delivery may be paused before claim_submit. That claim takes
            # .ledger.lock, never the Git admin flock the release holds, so
            # the lock-free reads above cannot keep it out. Close the intent
            # under .ledger.lock before any checkpoint or unlink. If a claim
            # won, or a successor reclaimed first, write nothing and leave the
            # lock alone. A sent job reaches cleanup through completion.
            refused = _close_own_failed_before_send(state_dir, owner)
            if refused == "submit_claim_taken":
                return
            if refused is not None:
                raise RemoteJobReconcileError("before_send_fence_unavailable")
            state, job, disposition, expected = evidence()
        recorded_admin = _recorded_worktree_admin(record)
        if pending is None:
            # Native wake completion (or a dead completion claimant) may have
            # published the terminal pass before marking its adoption applied.
            if expected is None or not _ledger_ready_for_cleanup(job):
                return
            _write_adoption_unlocked(
                state_dir,
                **asdict(owner),
                now=_clock_now(None),
                applied=True,
                keep_claim=False,
                pending_cleanup=expected,
            )
            pending = dict(expected)
        else:
            if (
                record["applied"] is not True
                or not _fence_matches(pending, owner.job_id, owner.attempt)
                or type(pending.get("local_done")) is not bool
                or pending.get("vm_done") is not False
            ):
                raise RemoteJobReconcileError("cleanup_receipt_unverified")
            if (
                disposition is DetachedCollectionDisposition.COLLECTED
                and expected is not None
                and _ledger_ready_for_cleanup(job)
                and pending == {**expected, "disposition": DetachedCollectionDisposition.EXPIRED_TERMINAL.value}
            ):
                # Explicit resume superseded an unstarted receipt from before
                # custody was checked at publication. All targets still match.
                _write_json(path, {**record, "pending_cleanup": expected})
                pending = dict(expected)
            if {**pending, "local_done": False} != expected:
                raise RemoteJobReconcileError("cleanup_receipt_unverified")

    check_custody()
    local = Path(pending["worktree_path"]) if pending["worktree_path"] and not pending["local_done"] else None

    def release_local() -> LockReleaseReceipt:
        check_custody()
        assert local is not None
        receipt = release_collection_lock_on_terminal(local, disposition, owner=owner, recorded_admin=recorded_admin)
        result.setdefault("collection_lock_releases", {})[owner.job_id] = {
            "status": receipt.status,
            "worktree_path": pending["worktree_path"],
            "lock_reason": receipt.lock_reason,
            "error_type": receipt.error_type,
        }
        if receipt.status in (LockReleaseStatus.FOREIGN_LOCK_OWNER, LockReleaseStatus.UNVERIFIABLE_LOCK_OWNER):
            raise DetachedReapRefusedError(ReapRefusalKind(receipt.status))
        if receipt.status not in (LockReleaseStatus.RELEASED, LockReleaseStatus.ALREADY_UNLOCKED):
            raise DetachedReapRefusedError(ReapRefusalKind.LOCK_RELEASE_UNCONFIRMED)
        checkpoint("local_done")
        return receipt

    hold_reason = pending.get("vm_cleanup_hold_reason")
    if hold_reason is not None:
        result.setdefault("vm_job_cleanup_holds", {})[owner.job_id] = hold_reason
    if local_only or hold_reason is not None:
        if local is not None:
            if not local.name or ".." in local.parts:
                raise DetachedReapRefusedError(ReapRefusalKind.INVALID_RECEIPT)
            release_local()
        elif pending["worktree_path"] is None and not pending["local_done"]:
            checkpoint("local_done")
        return

    receipt = DetachedReapReceipt(
        pass_id=owner.pass_id,
        job_id=owner.job_id,
        attempt=owner.attempt,
        commit_sha=pending["commit_sha"],
        remote_job_dir=pending["remote_job_dir"],
        custody_holds=(),
    )
    plan = plan_receipt_keyed_reap(
        disposition,
        receipt,
        remote_jobs_root=PurePosixPath(pending["sandbox_root"]) / ".jobs",
        worktree_path=local,
    )

    def cleanup_vm(action: ReceiptKeyedReapPlan, timeout: float) -> VMJobCleanupStatus:
        check_custody()
        if not pending["local_done"]:
            checkpoint("local_done")  # Receipt without a local worktree.
        if pending["worktree_path"] is not None:
            _check_worktree_custody(Path(pending["worktree_path"]), owner, recorded_admin)
        return cleanup_native_vm_job(action, timeout, gate_host=pending["remote_gate_host"], unit=pending["unit"])

    reaped = execute_receipt_keyed_reap(plan, release_local_lock=lambda _action: release_local(), cleanup_vm_job=cleanup_vm)
    checkpoint("vm_done")
    result.setdefault("vm_job_cleanups", {})[owner.job_id] = reaped.vm_cleanup


def _run_under_claim(
    claim: _HeldClaim,
    *,
    orchestrator_root: Path,
    complete_pass: Callable[..., object],
    started: float,
    completion_deadline: float | None,
) -> _Completion:
    """Pre-flight renew, then ``complete_pass``. A renew error is a failure, not a lost fence."""

    phase = "renew"
    try:
        if _within_completion_deadline(started):
            outcome, _lease = claim.renew()
            match outcome:
                case _Renew.applied | _Renew.other_owner:
                    return _Completion(lost_fence=True)
                case _Renew.invalid:
                    raise RemoteJobReconcileError("claim_lease_invalid")
                case _Renew.absent:
                    raise RemoteJobReconcileError("claim_absent")
                case _Renew.renewed:
                    pass
        phase = "complete_pass"
        kwargs: dict[str, Any] = {"state_dir": claim.state_dir, "orchestrator_root": orchestrator_root}
        if completion_deadline is not None:
            kwargs["completion_deadline"] = completion_deadline
        return _Completion(outcome=complete_pass(claim.job_id, **kwargs))
    except Exception as exc:  # noqa: BLE001 — a renew or completion failure must stay visible and retryable
        return _Completion(error=exc, phase=phase)


def _refuse_stale_fence(result: dict[str, Any], claim: _HeldClaim) -> None:
    _refuse(result, job_id=claim.job_id, attempt=claim.attempt, reason="stale_fence")
    result["ok"] = False


def _fail_completion(result: dict[str, Any], claim: _HeldClaim, done: _Completion) -> None:
    """Record a failed pre-flight renew or completion and give the claim back (RES-13)."""

    error_type = type(done.error).__name__
    _logger.warning(
        "remote job reconcile completion failed job_id=%s phase=%s error_type=%s", claim.job_id, done.phase, error_type
    )
    released = _release_claim(claim)
    reason = f"{error_type}: {done.error}"[:500]
    if released is _Release.FAILED:
        reason += "; claim_release_failed"
    result["ok"] = False
    result["completion_errors"].append({"job_id": claim.job_id, "reason": reason})
    if released is _Release.NOT_OWNED and getattr(done.error, "reason", None) != "claim_absent":
        _refuse_stale_fence(result, claim)


def _release_claim(claim: _HeldClaim) -> _Release:
    """Clear our claim. A release that raises is logged and reported, never raised."""

    try:
        owned = claim.release()
    except Exception as exc:  # noqa: BLE001 — a failed release must not stop the sweep
        _logger.warning(
            "remote job reconcile claim release failed event=remote_job_claim_release_failed job_id=%s error_type=%s",
            claim.job_id,
            type(exc).__name__,
        )
        return _Release.FAILED
    return _Release.RELEASED if owned else _Release.NOT_OWNED


def _quarantine_orphan(
    state_dir: Path,
    report: Mapping[str, Any],
    *,
    job_id: str,
    now: datetime,
    result: dict[str, Any],
    rewritten_ids: set[str],
) -> None:
    quarantine_root = state_dir / "remote-jobs" / "quarantine"
    destination = quarantine_root / job_id
    record_path = destination / "orphan.json"
    with _locked(quarantine_root / ".lock"):
        previous = _read_json(record_path) or {}
        recorded_at = previous.get("recorded_at")
        if not isinstance(recorded_at, str) or _parse_time(recorded_at) is None:
            recorded_at = now.isoformat()
        attempt = report.get("attempt")
        if isinstance(attempt, bool) or not isinstance(attempt, int):
            attempt = None
        rc = report.get("rc")
        if isinstance(rc, bool) or not isinstance(rc, int):
            rc = None
        payload = {
            "kind": ORPHAN_KIND,
            "job_id": job_id,
            "attempt": attempt,
            "state": report.get("state") if isinstance(report.get("state"), str) else None,
            "rc": rc,
            "applied": False,
            "recorded_at": recorded_at,
            "reason": "not_in_ledger",
        }
        _write_json(record_path, payload)
        artifact = report.get("artifact")
        if isinstance(artifact, str):
            artifact = artifact.encode("utf-8")
        if isinstance(artifact, bytes):
            _write_bytes(destination / "artifact.bin", artifact)
    rewritten_ids.add(job_id)
    result["orphans"].append({"job_id": job_id, "kind": ORPHAN_KIND, "path": str(destination)})


def _purge_quarantine(
    quarantine_root: Path,
    now: datetime,
    *,
    skip_ids: set[str],
) -> tuple[list[str], list[dict[str, Any]]]:
    if not quarantine_root.is_dir():
        return [], []
    removed: list[str] = []
    failures: list[dict[str, Any]] = []
    retention = timedelta(seconds=QUARANTINE_RETENTION_SECONDS)
    with _locked(quarantine_root / ".lock"):
        for child in sorted(path for path in quarantine_root.iterdir() if path.is_dir()):
            if JOB_ID_RE.fullmatch(child.name) is None:
                continue
            if child.name in skip_ids:
                continue
            record = _read_json(child / "orphan.json")
            recorded_at = _parse_time(record.get("recorded_at")) if isinstance(record, dict) else None
            if recorded_at is None or now - recorded_at < retention:
                continue
            error_type = _unlink_quarantine(child)
            if error_type is not None or child.exists():
                if error_type is None:
                    error_type = _warn_purge_failure(child, "OSError")
                failures.append({"job_id": child.name, "reason": "purge_failed", "error_type": error_type})
                continue
            removed.append(child.name)
    return removed, failures


def _load_sweep(
    result: dict[str, Any],
    *,
    vm_jobs: Sequence[Mapping[str, Any]] | None,
    sweep: Callable[[], object] | None,
    sweep_argv: Sequence[str] | None,
    sweep_cwd: str | None,
    sweep_timeout: float,
) -> list[Mapping[str, Any]] | None:
    if vm_jobs is not None:
        if isinstance(vm_jobs, (str, bytes)) or not isinstance(vm_jobs, Sequence):
            _fail_sweep(result, "invalid_sweep")
            return None
        jobs, invalid = _validate_sweep_rows(vm_jobs)
        result["invalid_lines"] = invalid
        if invalid:
            _fail_sweep(result, SWEEP_UNREADABLE)
            return None
        result["sweep_status"] = "provided"
        result["orphans_known"] = True
        return jobs
    if sweep is not None:
        try:
            loaded = sweep()
        except Exception as exc:  # noqa: BLE001 — sweep failure must not look like an empty VM
            _logger.warning("remote job reconcile sweep failed error_type=%s", type(exc).__name__)
            _fail_sweep(result, f"{type(exc).__name__}: {exc}")
            return None
        if isinstance(loaded, (str, bytes)) or not isinstance(loaded, Sequence):
            _fail_sweep(result, "invalid_sweep")
            return None
        jobs, invalid = _validate_sweep_rows(loaded)
        result["invalid_lines"] = invalid
        if invalid:
            _fail_sweep(result, SWEEP_UNREADABLE)
            return None
        result["sweep_status"] = "provided"
        result["orphans_known"] = True
        return jobs
    if sweep_argv is not None:
        return _run_sweep_command(
            result,
            sweep_argv=sweep_argv,
            sweep_cwd=sweep_cwd,
            sweep_timeout=sweep_timeout,
        )
    return None


def _validate_sweep_rows(rows: Sequence[object]) -> tuple[list[Mapping[str, Any]], int]:
    jobs: list[Mapping[str, Any]] = []
    invalid = 0
    for row in rows:
        if (
            not isinstance(row, Mapping)
            or not isinstance(row.get("job_id"), str)
            or JOB_ID_RE.fullmatch(row.get("job_id")) is None
        ):
            invalid += 1
            continue
        jobs.append(row)
    return jobs, invalid


def _run_sweep_command(
    result: dict[str, Any],
    *,
    sweep_argv: Sequence[str],
    sweep_cwd: str | None,
    sweep_timeout: float,
) -> list[Mapping[str, Any]] | None:
    if isinstance(sweep_timeout, bool) or not isinstance(sweep_timeout, (int, float)) or sweep_timeout <= 0:
        _fail_sweep(result, "invalid_timeout")
        return None
    if not sweep_argv or not isinstance(sweep_cwd, str) or not sweep_cwd:
        _fail_sweep(result, "invalid_sweep_command")
        return None
    command = [str(part) for part in sweep_argv]
    try:
        completed = subprocess.run(
            command,
            cwd=sweep_cwd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=float(sweep_timeout),
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        _logger.warning("remote job reconcile sweep failed error_type=%s", type(exc).__name__)
        _fail_sweep(result, "sweep_timeout")
        return None
    except OSError as exc:
        _logger.warning("remote job reconcile sweep failed error_type=%s", type(exc).__name__)
        _fail_sweep(result, f"{type(exc).__name__}: {exc}")
        return None
    if completed.returncode != 0:
        _fail_sweep(result, f"sweep_exit:{completed.returncode}")
        return None
    jobs, invalid, skipped = _jobs_from_sweep_stdout(completed.stdout or "")
    result["invalid_lines"] = invalid
    result["ingest_skips"] = skipped
    if invalid:
        _fail_sweep(result, SWEEP_UNREADABLE)
        return None
    result["sweep_status"] = "provided"
    result["orphans_known"] = True
    return jobs


def _jobs_from_sweep_stdout(stdout: str) -> tuple[list[Mapping[str, Any]], int, int]:
    rows: list[object] = []
    invalid = 0
    skipped = 0
    for line in stdout.splitlines():
        text = line.strip()
        if not text:
            continue
        if not text.startswith("{"):
            if _is_inventory_text(text):
                invalid += 1
                _logger.warning("remote job reconcile sweep line unreadable reason=non_object_row")
            else:
                skipped += 1
            continue
        try:
            payload = json.loads(text)
        except (ValueError, RecursionError) as exc:
            invalid += 1
            _logger.warning("remote job reconcile sweep line unreadable error_type=%s", type(exc).__name__)
            continue
        rows.append(payload)
    jobs, invalid_rows = _validate_sweep_rows(rows)
    return jobs, invalid + invalid_rows, skipped


def _is_inventory_text(text: str) -> bool:
    """True for JSON values or fragments starting with an array or job_id key.

    A bare ``[]`` or ``null`` is a non-object report and a ``"job_id"`` fragment is
    a row cut at its head. Dropping either would let a truncated sweep pass as a
    complete one (OBS-08), so only a line that is neither is log noise.
    """

    if text.startswith(("[", '"job_id"')):
        return True
    try:
        json.loads(text)
    except json.JSONDecodeError:
        return False
    except (ValueError, RecursionError):
        return True
    return True


def _fail_sweep(result: dict[str, Any], error: str) -> None:
    result["ok"] = False
    result["sweep_status"] = "failed"
    result["sweep_error"] = error
    result["orphans_known"] = False


def _default_complete(
    job_id: str, *, state_dir: Path, orchestrator_root: Path, completion_deadline: float | None = None
) -> dict[str, Any]:
    from .offload_pass import complete_remote_pass  # noqa: PLC0415

    outcome = complete_remote_pass(
        job_id, state_dir=state_dir, orchestrator_root=orchestrator_root, completion_deadline=completion_deadline
    )
    if not isinstance(outcome, dict):
        return {"ok": False, "terminal": False, "job_id": job_id}
    return outcome


def _observed_pass_state(
    state_dir: Path, result: dict[str, Any], *, job_id: str, pass_id: str, attempt: int
) -> dict[str, Any] | None:
    from .offload_pass import PassStateUnreadable, read_pass_state  # noqa: PLC0415

    try:
        return read_pass_state(state_dir, pass_id, strict=True) or {}
    except PassStateUnreadable as exc:
        _refuse_unknown_store(
            result,
            job_id=job_id,
            attempt=attempt,
            store=exc.store,
            reason="pass_state_unreadable",
            exc=exc.__cause__ or exc,
        )
        return None


def _spec_identity(record: Mapping[str, Any]) -> tuple[str, str, int] | None:
    job_id, pass_id, attempt = _spec_identity_parts(record)
    if job_id is None or pass_id is None or attempt is None:
        return None
    return job_id, pass_id, attempt


def _spec_identity_parts(record: Mapping[str, Any]) -> tuple[str | None, str | None, int | None]:
    spec = record.get("spec")
    if not isinstance(spec, Mapping):
        return None, None, None
    job_id = spec.get("job_id")
    pass_id = spec.get("pass_id")
    attempt = spec.get("attempt")
    valid_job_id = job_id if isinstance(job_id, str) and JOB_ID_RE.fullmatch(job_id) is not None else None
    valid_pass_id = pass_id if isinstance(pass_id, str) and pass_id else None
    valid_attempt = attempt if not isinstance(attempt, bool) and isinstance(attempt, int) and attempt >= 0 else None
    return valid_job_id, valid_pass_id, valid_attempt


def _refuse_missing_spec_identity(result: dict[str, Any], *, job_id: str | None, attempt: int | None) -> None:
    result["ok"] = False
    if job_id is not None and attempt is not None:
        _refuse(result, job_id=job_id, attempt=attempt, reason="spec_identity_missing")
        return
    row: dict[str, Any] = {"reason": "spec_identity_missing"}
    if job_id is not None:
        row["job_id"] = job_id
    if attempt is not None:
        row["attempt"] = attempt
    result["refused"].append(row)
    if job_id is None:
        _logger.warning("remote job reconcile refused reason=spec_identity_missing")
    else:
        _logger.warning("remote job reconcile refused job_id=%s reason=spec_identity_missing", job_id)


def _fence_matches(pass_state: Mapping[str, Any], job_id: str, attempt: int) -> bool:
    """Return True only when ``pass_state`` carries this job's current attempt.

    A missing job_id or attempt is not a match. A bool is not an int (RES-10).
    """

    fenced_job = pass_state.get("job_id")
    if "job_id" not in pass_state or not isinstance(fenced_job, str) or not fenced_job:
        return False
    if "attempt" not in pass_state or pass_state.get("attempt") is None:
        return False
    fenced_attempt = pass_state.get("attempt")
    if isinstance(fenced_attempt, bool) or not isinstance(fenced_attempt, int):
        return False
    if fenced_job != job_id:
        return False
    if fenced_attempt != attempt:
        return False
    return True


def _fence_reason(presented: Mapping[str, Any], *, job_id: str, attempt: int) -> str | None:
    """Return the typed fence refusal, or None when the fence is current.

    ``missing_fence`` — no job_id, or no attempt.
    ``malformed_fence`` — attempt is present but not an int (a bool is not an int).
    ``fence_mismatch`` — job_id differs from the row.
    ``stale_attempt`` — attempt is older than the row's current attempt.
    A newer attempt is not the current token and is refused the same way.
    """

    if _fence_matches(presented, job_id, attempt):
        return None
    presented_job = presented.get("job_id")
    if "job_id" not in presented or presented_job is None or presented_job == "":
        return "missing_fence"
    if not isinstance(presented_job, str):
        return "malformed_fence"
    if "attempt" not in presented or presented.get("attempt") is None:
        return "missing_fence"
    presented_attempt = presented.get("attempt")
    if isinstance(presented_attempt, bool) or not isinstance(presented_attempt, int):
        return "malformed_fence"
    if presented_job != job_id:
        return "fence_mismatch"
    if presented_attempt < attempt:
        return "stale_attempt"
    return "stale_attempt"


def _legacy_attached(report: Mapping[str, Any]) -> bool:
    # The ledger's reclaim fence applies the same predicate under its lock.
    return remote_job_ledger.legacy_attached_record(report)


def _presented_attempt(presented: Mapping[str, Any], fallback: int) -> int:
    value = presented.get("attempt")
    if isinstance(value, bool) or not isinstance(value, int):
        return fallback
    return value


def _refuse_presented(
    result: dict[str, Any],
    presented: Mapping[str, Any],
    *,
    job_id: str,
    attempt: int,
    reason: str,
) -> None:
    _refuse(result, job_id=job_id, attempt=_presented_attempt(presented, attempt), reason=reason)


def _refuse(
    result: dict[str, Any],
    *,
    job_id: str,
    attempt: int,
    reason: str,
    error_type: str | None = None,
    store: str | None = None,
) -> None:
    row: dict[str, Any] = {"job_id": job_id, "attempt": attempt, "reason": reason}
    if store is not None:
        row.update(state="unknown", store=store)
    if error_type is None:
        _logger.warning("remote job reconcile refused job_id=%s reason=%s", job_id, reason)
    else:
        row["error_type"] = error_type
        _logger.warning(
            "remote job reconcile refused job_id=%s reason=%s error_type=%s",
            job_id,
            reason,
            error_type,
        )
    result["refused"].append(row)


def _refuse_unknown_store(
    result: dict[str, Any], *, job_id: str, attempt: int, store: str, reason: str, exc: BaseException
) -> None:
    result["ok"] = False
    _refuse(result, job_id=job_id, attempt=attempt, reason=reason, error_type=type(exc).__name__, store=store)


def _refuse_ledger_read(
    result: dict[str, Any],
    report: Mapping[str, Any],
    job_id: str,
    exc: BaseException,
) -> None:
    result["ok"] = False
    _refuse(
        result,
        job_id=job_id,
        attempt=_presented_attempt(report, 0),
        reason="ledger_read_error",
        error_type=type(exc).__name__,
    )


def _adoption_path(state_dir: Path, job_id: str) -> Path:
    return state_dir / "remote-jobs" / "adoptions" / f"{job_id}.json"


def _completion_lock_path(state_dir: Path, job_id: str) -> Path:
    # offload_pass uses this lock for both completion and a reharvest reopen.
    return state_dir / "remote-jobs" / f".{job_id}.completion.lock"


def _claim_now_ns() -> int:
    """The monotonic clock every claim stamp and lease check reads (one seam for tests)."""

    return time.monotonic_ns()


def _new_claim(now: datetime) -> dict[str, Any]:
    return {
        "state": "applying",
        "owner_pid": os.getpid(),
        "fence_token": secrets.token_hex(16),
        "monotonic_ns": _claim_now_ns(),
        "lease_seconds": _CLAIM_LEASE_SECONDS,
        "claimed_at": now.isoformat(),
    }


def _claim_is_live(claim: object) -> bool:
    """True when the owner pid is alive and the monotonic lease has not expired."""

    if not isinstance(claim, Mapping) or claim.get("state") != "applying":
        return False
    pid = claim.get("owner_pid")
    stamp = claim.get("monotonic_ns")
    lease = claim.get("lease_seconds")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    if isinstance(stamp, bool) or not isinstance(stamp, int) or stamp < 0:
        return False
    if isinstance(lease, bool) or not isinstance(lease, (int, float)) or lease <= 0:
        return False
    now_ns = _claim_now_ns()
    if now_ns < stamp:
        return False
    if now_ns - stamp >= int(float(lease) * 1_000_000_000):
        return False
    return _pid_alive(pid)


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError as exc:
        _logger.warning("remote job reconcile pid probe failed pid=%s error_type=%s", pid, type(exc).__name__)
        return False
    return True


def _terminal_ledger_record(state_dir: Path, job_id: str) -> dict | None:
    ledger = RemoteJobLedger(state_dir / "remote-jobs")
    try:
        record = ledger.read_job(job_id)
    except RemoteJobLedgerError as exc:
        _logger.warning(
            "remote job reconcile ledger read failed job_id=%s error_type=%s",
            job_id,
            type(exc).__name__,
        )
        return None
    stage = record.get("stage")
    return record if isinstance(stage, str) and stage in _LEDGER_TERMINAL_STAGES else None


def _pause_claim_window() -> None:
    hook = _claim_critical_hook
    if hook is not None:
        hook()


def _acquire_completion_claim(
    state_dir: Path,
    *,
    job_id: str,
    attempt: int,
    pass_id: str,
    now: datetime,
) -> tuple[str, str | None]:
    """Claim the completion, or report that a live owner already holds it.

    The claim is durable before this returns ``"acquired"``. ``complete_pass``
    runs only after the adoption lock is released. The second item is the fence
    token of the claim this call installed.
    """

    path = _adoption_path(state_dir, job_id)
    with _locked(path.parent / ".lock"):
        current = _read_adoption_strict(path, job_id, pass_id, attempt)
        if current.get("applied") is True and current.get("applied_attempt") == attempt:
            return "skip", None
        claim = current.get("claim")
        if _claim_is_live(claim):
            return "held", None
        if (
            isinstance(claim, dict)
            and claim.get("state") == "applying"
            and (terminal_job := _terminal_ledger_record(state_dir, job_id)) is not None
        ):
            from .offload_pass import read_pass_state  # noqa: PLC0415

            owner = CollectionLockOwner(pass_id, job_id, attempt)
            try:
                state = read_pass_state(state_dir, pass_id, strict=True) or {}
            except RemoteCompletionDeferred as exc:
                raise RemoteJobReconcileError(exc.reason) from exc
            disposition = _terminal_disposition(owner, state)
            pending = _cleanup_record(owner, state, terminal_job, disposition) if disposition.terminal else None
            _write_adoption_unlocked(
                state_dir,
                job_id=job_id,
                attempt=attempt,
                pass_id=pass_id,
                now=now,
                applied=True,
                keep_claim=False,
                pending_cleanup=pending,
            )
            return "recovered", None
        _pause_claim_window()
        fresh = _new_claim(now)
        _write_adoption_unlocked(
            state_dir,
            job_id=job_id,
            attempt=attempt,
            pass_id=pass_id,
            now=now,
            applied=False,
            claim=fresh,
            keep_claim=False,
        )
        return "acquired", fresh["fence_token"]


def _claim_token_matches(claim: object, fence_token: str) -> bool:
    if not isinstance(fence_token, str) or not fence_token:
        return False
    if not isinstance(claim, Mapping) or claim.get("state") != "applying":
        return False
    token = claim.get("fence_token")
    return isinstance(token, str) and token == fence_token


def _stored_lease_seconds(claim: Mapping[str, Any]) -> float | None:
    lease = claim.get("lease_seconds")
    if isinstance(lease, bool) or not isinstance(lease, (int, float)) or lease <= 0:
        return None
    return float(lease)


def _read_adoption_strict(path: Path, job_id: str, pass_id: str, attempt: int) -> dict[str, Any]:
    """Read an adoption record. Absent is ``{}``; an unreadable one is a typed error.

    ``_read_json`` maps both to ``None``, which reads as "no claim" and would end
    fencing on a transient read failure.
    """

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        raise RemoteJobReconcileError("adoption_unreadable") from exc
    if not isinstance(payload, dict):
        raise RemoteJobReconcileError("adoption_unreadable")
    if payload.get("pass_id") != pass_id or not _fence_matches(payload, job_id, attempt):
        raise RemoteJobReconcileError("adoption_identity_mismatch")
    if type(payload.get("applied")) is not bool:
        raise RemoteJobReconcileError("adoption_invalid_applied_fence")
    if payload["applied"]:
        applied_attempt = payload.get("applied_attempt", attempt if "pending_cleanup" not in payload else None)
        if type(applied_attempt) is not int or applied_attempt != attempt:
            raise RemoteJobReconcileError("adoption_invalid_applied_fence")
        payload["applied_attempt"] = applied_attempt
    elif "applied_attempt" in payload:
        raise RemoteJobReconcileError("adoption_invalid_applied_fence")
    return payload


def _within_completion_deadline(started: float) -> bool:
    return time.monotonic() - started < _COMPLETION_DEADLINE_SECONDS


def _renew_completion_claim(
    state_dir: Path,
    *,
    job_id: str,
    attempt: int,
    pass_id: str,
    now: datetime,
    fence_token: str,
) -> tuple[_Renew, float | None]:
    """Renew an owned claim; distinguish confirmed loss from absent or invalid state.

    Read and write errors propagate for bounded retries (RES-21). A malformed
    present claim returns invalid, which callers report as claim_lease_invalid.
    """

    path = _adoption_path(state_dir, job_id)
    with _locked(path.parent / ".lock"):
        current = _read_adoption_strict(path, job_id, pass_id, attempt)
        if current.get("applied") is True:
            return _Renew.applied, None
        if "claim" not in current:
            return _Renew.absent, None
        claim = current["claim"]
        if not isinstance(claim, dict) or claim.get("state") != "applying":
            return _Renew.invalid, None
        token = claim.get("fence_token")
        owner = claim.get("owner_pid")
        lease = _stored_lease_seconds(claim)
        if not isinstance(token, str) or not token or type(owner) is not int or owner <= 0 or lease is None:
            return _Renew.invalid, None
        if token != fence_token or owner != os.getpid():
            return _Renew.other_owner, None
        updated = dict(claim)
        updated["monotonic_ns"] = _claim_now_ns()
        _write_adoption_unlocked(
            state_dir,
            job_id=job_id,
            attempt=attempt,
            pass_id=pass_id,
            now=now,
            applied=False,
            claim=updated,
            keep_claim=False,
        )
        return _Renew.renewed, lease


def _heartbeat_completion_claim(
    *,
    state_dir: Path,
    job_id: str,
    attempt: int,
    pass_id: str,
    now: datetime,
    fence_token: str,
    started: float,
    stop: threading.Event,
    completion_deadline: float | None = None,
) -> None:
    """Renew until stopped or the completion deadline, or until the fence is not ours.

    A renew that raises is a suspicion, not proof the fence is lost (RES-21): it is
    retried every ``_RENEW_RETRY_SECONDS`` until ``stop`` or the deadline (RES-13).
    Only an applied record or another owner's token ends fencing early (RES-10).
    Retry warnings are rate limited, while every give-up is logged with an ``event=`` name.
    """

    deadline = completion_deadline if completion_deadline is not None else started + _COMPLETION_DEADLINE_SECONDS
    cadence = _CLAIM_LEASE_SECONDS / 3.0
    retry_count = 0
    while not stop.is_set():
        # Production completion enforces this deadline at mutation boundaries;
        # its per-job lock contains any synchronous call still unwinding after it.
        if time.monotonic() >= deadline:
            _log_renew_gave_up(job_id, "completion_deadline")
            return
        try:
            outcome, lease = _renew_completion_claim(
                state_dir, job_id=job_id, attempt=attempt, pass_id=pass_id, now=now, fence_token=fence_token
            )
            match outcome:
                case _Renew.applied | _Renew.other_owner:
                    _log_renew_gave_up(job_id, "fence_not_owned")
                    return
                case _Renew.invalid:
                    raise RemoteJobReconcileError("claim_lease_invalid")
                case _Renew.absent:
                    raise RemoteJobReconcileError("claim_absent")
                case _Renew.renewed:
                    cadence = lease / 3.0 if lease else cadence
        except Exception as exc:  # noqa: BLE001 — a failed renew must not end fencing; it is retried
            pause = min(_RENEW_RETRY_SECONDS, cadence)
            retry_count += 1
            if retry_count == 1 or retry_count % _RENEW_RETRY_LOG_EVERY == 0:
                _logger.warning(
                    "remote job reconcile claim renew failed event=remote_job_claim_renew_retry "
                    "job_id=%s error_type=%s reason=%s retry_in=%.2f retry=%s",
                    job_id,
                    type(exc).__name__,
                    getattr(exc, "reason", "none"),
                    pause,
                    retry_count,
                )
        else:
            pause = cadence
        if stop.wait(min(pause, max(0.0, deadline - time.monotonic()))):
            return


def _log_renew_gave_up(job_id: str, reason: str) -> None:
    _logger.warning(
        "remote job reconcile claim heartbeat gave up event=remote_job_claim_renew_gave_up job_id=%s reason=%s",
        job_id,
        reason,
    )


def _stop_claim_heartbeat(stop: threading.Event, beater: threading.Thread) -> None:
    stop.set()
    beater.join(timeout=_LOCK_WAIT_SECONDS + 1.0)
    if beater.is_alive():
        _logger.warning("remote job reconcile claim heartbeat still running")


def _finish_applied_claim(
    state_dir: Path,
    *,
    job_id: str,
    attempt: int,
    pass_id: str,
    now: datetime,
    fence_token: str,
    pending_cleanup: dict[str, Any] | None = None,
) -> bool:
    """Mark the adoption applied only when ``fence_token`` still owns it."""

    path = _adoption_path(state_dir, job_id)
    with _locked(path.parent / ".lock"):
        current = _read_adoption_strict(path, job_id, pass_id, attempt)
        claim = current.get("claim")
        if not _claim_token_matches(claim, fence_token) or not isinstance(claim, dict):
            _logger.warning("remote job reconcile stale fence finalize job_id=%s", job_id)
            return False
        if claim.get("owner_pid") != os.getpid():
            _logger.warning("remote job reconcile stale fence finalize job_id=%s", job_id)
            return False
        _write_adoption_unlocked(
            state_dir,
            job_id=job_id,
            attempt=attempt,
            pass_id=pass_id,
            now=now,
            applied=True,
            keep_claim=False,
            pending_cleanup=pending_cleanup,
        )
        return True


def _release_own_claim(
    state_dir: Path,
    *,
    job_id: str,
    attempt: int,
    pass_id: str,
    now: datetime,
    fence_token: str,
) -> bool:
    path = _adoption_path(state_dir, job_id)
    with _locked(path.parent / ".lock"):
        current = _read_adoption_strict(path, job_id, pass_id, attempt)
        claim = current.get("claim")
        if not _claim_token_matches(claim, fence_token) or not isinstance(claim, dict):
            return False
        if claim.get("owner_pid") != os.getpid():
            return False
        if current.get("applied") is True:
            return False
        _write_adoption_unlocked(
            state_dir,
            job_id=job_id,
            attempt=attempt,
            pass_id=pass_id,
            now=now,
            applied=False,
            keep_claim=False,
        )
        return True


def _refuse_adoption_io(
    state_dir: Path, result: dict[str, Any], *, job_id: str, attempt: int, exc: OSError | RemoteJobReconcileError
) -> None:
    store = str(_adoption_path(state_dir, job_id).relative_to(state_dir))
    reason = exc.reason if isinstance(exc, RemoteJobReconcileError) else "adoption_io_error"
    _refuse_unknown_store(result, job_id=job_id, attempt=attempt, store=store, reason=reason, exc=exc)


def _record_adoption(
    state_dir: Path, result: dict[str, Any], *, job_id: str, pass_id: str, attempt: int, now: datetime
) -> bool:
    try:
        _write_adoption(state_dir, job_id=job_id, attempt=attempt, pass_id=pass_id, now=now, applied=False)
    except (OSError, RemoteJobReconcileError) as exc:
        _refuse_adoption_io(state_dir, result, job_id=job_id, attempt=attempt, exc=exc)
        return False
    return True


def _write_adoption(
    state_dir: Path,
    *,
    job_id: str,
    attempt: int,
    pass_id: str,
    now: datetime,
    applied: bool,
    claim: Mapping[str, Any] | None = None,
    keep_claim: bool = True,
) -> None:
    path = _adoption_path(state_dir, job_id)
    with _locked(path.parent / ".lock"):
        _write_adoption_unlocked(
            state_dir,
            job_id=job_id,
            attempt=attempt,
            pass_id=pass_id,
            now=now,
            applied=applied,
            claim=claim,
            keep_claim=keep_claim,
        )


def _write_adoption_unlocked(
    state_dir: Path,
    *,
    job_id: str,
    attempt: int,
    pass_id: str,
    now: datetime,
    applied: bool,
    claim: Mapping[str, Any] | None = None,
    keep_claim: bool = True,
    collection_admin: Path | None = None,
    pending_cleanup: dict[str, Any] | None = None,
) -> None:
    path = _adoption_path(state_dir, job_id)
    current = _read_adoption_strict(path, job_id, pass_id, attempt)
    adopted_at = current.get("adopted_at")
    if not isinstance(adopted_at, str):
        adopted_at = now.isoformat()
    already = current.get("applied") is True and current.get("applied_attempt") == attempt
    payload: dict[str, Any] = {
        "job_id": job_id,
        "attempt": attempt,
        "pass_id": pass_id,
        "adopted_at": adopted_at,
        "applied": True if applied or already else False,
    }
    if payload["applied"] is True:
        payload["applied_attempt"] = attempt
    elif claim is not None:
        payload["claim"] = dict(claim)
    elif keep_claim and isinstance(current.get("claim"), dict):
        payload["claim"] = current["claim"]
    if collection_admin is not None:
        payload["git_common_dir"] = str(collection_admin.parent.parent)
        payload["worktree_admin_name"] = collection_admin.name
    else:
        for key in ("git_common_dir", "worktree_admin_name"):
            if key in current:
                payload[key] = current[key]
    if collection_admin is not None or current.get("collection_bound") is True:
        payload["collection_bound"] = True
    if "pending_cleanup" in current:
        payload["pending_cleanup"] = current["pending_cleanup"]
    elif pending_cleanup is not None:
        payload["pending_cleanup"] = pending_cleanup
    if payload != current:
        _write_json(path, payload)


def _clock_now(clock: Callable[[], datetime] | None) -> datetime:
    current = clock() if clock is not None else datetime.now(timezone.utc)
    if not isinstance(current, datetime):
        raise RemoteJobReconcileError("invalid_clock")
    if current.tzinfo is None:
        return current.replace(tzinfo=timezone.utc)
    return current


def _parse_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        _logger.warning("remote job reconcile unreadable timestamp error_type=%s", type(exc).__name__)
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def _warn_purge_failure(directory: Path, error_type: str) -> str:
    _logger.warning(
        "remote job quarantine purge failed job_id=%s error_type=%s",
        directory.name,
        error_type,
    )
    return error_type


def _unlink_quarantine(directory: Path) -> str | None:
    """Remove one quarantine directory. Return the exception class if it remains."""

    allowed = {"orphan.json", "artifact.bin"}
    try:
        entries = list(directory.iterdir())
    except OSError as exc:
        return _warn_purge_failure(directory, type(exc).__name__)
    if any(entry.name not in allowed for entry in entries):
        return _warn_purge_failure(directory, "OSError")
    try:
        for entry in entries:
            try:
                entry.unlink()
            except FileNotFoundError:
                continue
        directory.rmdir()
    except OSError as exc:
        if not directory.exists():
            return None
        return _warn_purge_failure(directory, type(exc).__name__)
    if directory.exists():
        return _warn_purge_failure(directory, "OSError")
    return None


def _thread_lock_for(path: Path) -> threading.Lock:
    key = os.fspath(path)
    with _thread_locks_guard:
        lock = _thread_locks.get(key)
        if lock is None:
            lock = threading.Lock()
            _thread_locks[key] = lock
        return lock


def _wait_for_flock(descriptor: int, deadline: float) -> None:
    while True:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except OSError as exc:
            if exc.errno not in {errno.EACCES, errno.EAGAIN}:
                raise
            if time.monotonic() >= deadline:
                raise RemoteJobReconcileError("reconcile_lock_timeout") from exc
            time.sleep(_LOCK_POLL_SECONDS)


@contextmanager
def _locked(path: Path, *, timeout_seconds: float | None = None) -> Iterator[None]:
    """Bound the lock wait so a stuck holder cannot stall startup (RES-02).

    ``flock`` excludes other processes. A thread lock excludes other threads in
    this process, because ``flock`` is per-process and would not.
    """

    thread_lock = _thread_lock_for(path)
    wait = _LOCK_WAIT_SECONDS if timeout_seconds is None else min(_LOCK_WAIT_SECONDS, max(0.0, timeout_seconds))
    deadline = time.monotonic() + wait
    if not thread_lock.acquire(timeout=wait):
        raise RemoteJobReconcileError("reconcile_lock_timeout")
    descriptor = -1
    try:
        _mkdir_durable(path.parent)
        descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        _wait_for_flock(descriptor, deadline)
        yield
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        thread_lock.release()


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        _logger.warning(
            "remote job reconcile unreadable json path=%s error_type=%s",
            path,
            type(exc).__name__,
        )
        return None
    return payload if isinstance(payload, dict) else None


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    body = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    _write_bytes(path, body)


def _write_bytes(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("short atomic file write")
            view = view[written:]
        os.fsync(descriptor)
        os.close(descriptor)
        descriptor = -1
        os.replace(temp_name, path)
        _fsync_directory(path.parent)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        try:
            os.unlink(temp_name)
        except FileNotFoundError:
            pass
