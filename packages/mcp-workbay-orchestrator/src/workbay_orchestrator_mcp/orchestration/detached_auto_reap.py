"""Receipt-keyed detached cleanup and committed subjects for ref-only review."""

from __future__ import annotations

import os
import re
import shlex
import subprocess
from dataclasses import dataclass, replace
from enum import StrEnum
from pathlib import Path, PurePosixPath
from typing import Callable

from .adapters.control_path_review_policy import git_environment
from .lane_lifecycle_contracts import JOB_ID_RE
from .remote_job_reconcile import DetachedCollectionDisposition, LockReleaseReceipt, LockReleaseStatus
from .remote_sandbox_reap import _rescue_custody_source

_GIT_OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", re.IGNORECASE | re.ASCII)
_PASS_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_VM_CLEANUP_TIMEOUT_SECONDS = 10.0
_GIT_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True, slots=True)
class DetachedReapReceipt:
    pass_id: str
    job_id: str
    commit_sha: str
    remote_job_dir: str
    custody_holds: tuple[str, ...] | list[str]
    attempt: int


@dataclass(frozen=True, slots=True)
class ReceiptKeyedReapPlan:
    disposition: DetachedCollectionDisposition
    receipt: DetachedReapReceipt
    remote_jobs_root: PurePosixPath
    worktree_path: Path | None


class ReapRefusalKind(StrEnum):
    CUSTODY_HOLD_ACTIVE = "custody_hold_active"
    COLLECTION_NOT_TERMINAL = "collection_not_terminal"
    INVALID_RECEIPT = "invalid_receipt"
    FOREIGN_LOCK_OWNER = "foreign_lock_owner"
    UNVERIFIABLE_LOCK_OWNER = "unverifiable_lock_owner"
    LOCK_RELEASE_UNCONFIRMED = "lock_release_unconfirmed"
    VM_CLEANUP_UNCONFIRMED = "vm_cleanup_unconfirmed"
    RESCUE_CUSTODY_HELD = "rescue_custody_held"


class DetachedReapRefusedError(ValueError):
    def __init__(self, kind: ReapRefusalKind) -> None:
        self.kind = kind
        super().__init__(kind.value)


class VMJobCleanupStatus(StrEnum):
    REMOVED = "removed"
    ALREADY_ABSENT = "already_absent"


@dataclass(frozen=True, slots=True)
class ReceiptKeyedReapResult:
    plan: ReceiptKeyedReapPlan
    lock_release: LockReleaseReceipt | None
    vm_cleanup: VMJobCleanupStatus


def plan_receipt_keyed_reap(
    disposition: DetachedCollectionDisposition,
    receipt: DetachedReapReceipt,
    *,
    remote_jobs_root: PurePosixPath,
    worktree_path: Path | None = None,
) -> ReceiptKeyedReapPlan:
    """Bind cleanup to one durable receipt and the caller's VM root and lane path.

    The root comes from the trusted VM configuration. The optional worktree
    path comes from the same pass's durable lane binding.
    """
    if not isinstance(receipt, DetachedReapReceipt):
        raise DetachedReapRefusedError(ReapRefusalKind.INVALID_RECEIPT)
    if receipt.custody_holds:
        raise DetachedReapRefusedError(ReapRefusalKind.CUSTODY_HOLD_ACTIVE)
    if not isinstance(disposition, DetachedCollectionDisposition) or not disposition.terminal:
        raise DetachedReapRefusedError(ReapRefusalKind.COLLECTION_NOT_TERMINAL)
    root = PurePosixPath(remote_jobs_root)
    if (
        not isinstance(receipt.custody_holds, (tuple, list))
        or not all(isinstance(value, str) for value in (receipt.pass_id, receipt.job_id, receipt.commit_sha))
        or _PASS_ID.fullmatch(receipt.pass_id) is None
        or JOB_ID_RE.fullmatch(receipt.job_id) is None
        or _GIT_OID.fullmatch(receipt.commit_sha) is None
        or type(receipt.attempt) is not int
        or receipt.attempt < 0
        or root.anchor not in ("/", "")
        or not root.name
        or ".." in root.parts
        or "\0" in str(root)
        or receipt.remote_job_dir != (root / receipt.job_id).as_posix()
        or (
            worktree_path is not None
            and (not worktree_path.is_absolute() or not worktree_path.name or ".." in worktree_path.parts)
        )
    ):
        raise DetachedReapRefusedError(ReapRefusalKind.INVALID_RECEIPT)
    return ReceiptKeyedReapPlan(disposition, replace(receipt, custody_holds=()), root, worktree_path)


def execute_receipt_keyed_reap(
    plan: ReceiptKeyedReapPlan,
    *,
    cleanup_vm_job: Callable[[ReceiptKeyedReapPlan, float], VMJobCleanupStatus],
    release_local_lock: Callable[[ReceiptKeyedReapPlan], LockReleaseReceipt] | None = None,
) -> ReceiptKeyedReapResult:
    """Run receipt-scoped cleanup with the caller's lane and VM executors.

    Executors verify that the live targets still belong to this pass and job
    and honor current custody. The VM executor receives its timeout in seconds
    and removes only the named job directory. Both executors treat absence as
    success, so callers can replay the same receipt after a partial cleanup.
    """
    plan = plan_receipt_keyed_reap(
        plan.disposition, plan.receipt, remote_jobs_root=plan.remote_jobs_root, worktree_path=plan.worktree_path
    )
    lock_release = None
    if plan.worktree_path is not None:
        if release_local_lock is None:
            raise DetachedReapRefusedError(ReapRefusalKind.LOCK_RELEASE_UNCONFIRMED)
        lock_release = release_local_lock(plan)
        if lock_release.worktree_path != plan.worktree_path or lock_release.disposition is not plan.disposition:
            raise DetachedReapRefusedError(ReapRefusalKind.LOCK_RELEASE_UNCONFIRMED)
        if lock_release.status in (LockReleaseStatus.FOREIGN_LOCK_OWNER, LockReleaseStatus.UNVERIFIABLE_LOCK_OWNER):
            raise DetachedReapRefusedError(ReapRefusalKind(lock_release.status))
        if lock_release.status not in (LockReleaseStatus.RELEASED, LockReleaseStatus.ALREADY_UNLOCKED):
            raise DetachedReapRefusedError(ReapRefusalKind.LOCK_RELEASE_UNCONFIRMED)
    vm_cleanup = cleanup_vm_job(plan, _VM_CLEANUP_TIMEOUT_SECONDS)
    if not isinstance(vm_cleanup, VMJobCleanupStatus):
        raise DetachedReapRefusedError(ReapRefusalKind.VM_CLEANUP_UNCONFIRMED)
    return ReceiptKeyedReapResult(plan, lock_release, vm_cleanup)


# Run on the VM under the native sweep's publication -> job -> lane lock order.
# The inode receipt lives beside the retired directory, so a crash partway
# through rmtree can resume even after the native state and done files are gone.
_VM_REAP = r"""
import fcntl
import hashlib
import json
import os
import re
import shutil
import stat
import sys
from pathlib import Path

# NATIVE_RESCUE_CUSTODY_SOURCE

sandbox, job_id, attempt, unit = sys.argv[1:]
attempt = int(attempt)
root = Path(sandbox)
if not root.is_absolute():
    root = Path(os.environ["HOME"]) / root
if not root.is_absolute() or not shutil.rmtree.avoids_symlink_attacks:
    raise ValueError("unverified VM root")

def open_dir(name, parent=None):
    return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)

def entry(parent, name):
    try:
        value = os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if value.st_uid != os.getuid() or not stat.S_ISDIR(value.st_mode):
        raise ValueError("unverified VM directory")
    return [value.st_dev, value.st_ino]

def open_file(parent, name, flags):
    fd = os.open(name, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=parent)
    value = os.fstat(fd)
    if value.st_uid != os.getuid() or value.st_nlink != 1 or not stat.S_ISREG(value.st_mode):
        raise ValueError("unverified VM record")
    return fd

def read_record(parent, name):
    with os.fdopen(open_file(parent, name, os.O_RDONLY), "rb") as stream:
        return json.loads(stream.read(4096))

try:
    parent = open_dir("/")
    for part in root.parts[1:]:
        child = open_dir(part, parent)
        os.close(parent)
        parent = child
except FileNotFoundError:
    sys.exit(print("already_absent"))
if os.fstat(parent).st_uid != os.getuid():
    raise ValueError("foreign VM root")
publication = open_file(parent, ".queue-publication.lock", os.O_RDWR | os.O_CREAT)
fcntl.flock(publication, fcntl.LOCK_EX)
if entry(parent, ".jobs") is None:
    sys.exit(print("already_absent"))
jobs = open_dir(".jobs", parent)
retired = f".workbay-reap-{job_id}-{attempt}"
marker = retired + ".json"
live_inode = entry(jobs, job_id)
retired_inode = entry(jobs, retired)
try:
    recorded_inode = read_record(jobs, marker)
except FileNotFoundError:
    recorded_inode = None

if live_inode is not None:
    if retired_inode is not None or recorded_inode not in (None, live_inode):
        raise ValueError("conflicting VM directories")
    job = open_dir(job_id, jobs)
    lock = open_file(job, ".lock", os.O_RDWR)
    fcntl.flock(lock, fcntl.LOCK_EX)
    state = read_record(job, "state.json")
    done = read_record(job, "done.json")
    if (type(state["attempt"]) is not int or state["attempt"] != attempt or state["unit"] != unit
        or done["job_id"] != job_id or type(done["rc"]) is not int or not 0 <= done["rc"] <= 255
        or entry(jobs, job_id) != live_inode
        or [os.fstat(job).st_dev, os.fstat(job).st_ino] != live_inode):
        raise ValueError("unverified native job owner")
    lane = re.fullmatch(r"(?:workbay|grok)-lane-([A-Za-z0-9._-]+)-job-" + job_id + r"\.service", unit)
    if lane is None or lane[1] in (".", ".."):
        raise ValueError("unverified native lane key")
    key = lane[1]
    try:
        lane_guard = open_file(parent, ".lane-lock-" + key, os.O_RDWR | os.O_CREAT)
        # Native launch or rescue can already hold the lane guard.
        fcntl.flock(lane_guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if os.path.lexists(root / key):
            rescue_custody(root, key, retiring_job=job_id)
    except (NameError, OSError, ValueError, KeyError, TypeError):
        sys.exit(print("rescue_custody_held"))
    temporary = marker + ".tmp"
    with os.fdopen(open_file(jobs, temporary, os.O_WRONLY | os.O_CREAT), "w") as stream:
        stream.truncate(0)
        json.dump(live_inode, stream)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, marker, src_dir_fd=jobs, dst_dir_fd=jobs)
    os.fsync(jobs)
    os.rename(job_id, retired, src_dir_fd=jobs, dst_dir_fd=jobs)
    os.fsync(jobs)
    retired_inode = recorded_inode = live_inode

if retired_inode is not None:
    if retired_inode != recorded_inode:
        raise ValueError("unverified retired VM directory")
    shutil.rmtree(retired, dir_fd=jobs)
    os.fsync(jobs)
if recorded_inode is not None:
    os.unlink(marker, dir_fd=jobs)
    os.fsync(jobs)
print("removed" if retired_inode is not None else "already_absent")
"""


def cleanup_native_vm_job(
    plan: ReceiptKeyedReapPlan, timeout: float, *, gate_host: str, unit: str
) -> VMJobCleanupStatus:
    """Remove the exact published job through its pinned SSH destination."""
    plan_receipt_keyed_reap(
        plan.disposition, plan.receipt, remote_jobs_root=plan.remote_jobs_root, worktree_path=plan.worktree_path
    )
    if plan.remote_jobs_root.name != ".jobs" or not re.fullmatch(
        r"[A-Za-z0-9_@.\[\]:][A-Za-z0-9_@.\[\]:-]*", gate_host
    ):
        raise DetachedReapRefusedError(ReapRefusalKind.INVALID_RECEIPT)
    job_id = plan.receipt.job_id
    sandbox = str(plan.remote_jobs_root.parent)
    command = shlex.join(
        ["timeout", "-k", "1", str(timeout), "python3", "-I", "-", sandbox, job_id, str(plan.receipt.attempt), unit]
    )
    try:
        completed = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "--", gate_host, command],
            input=_VM_REAP.replace("# NATIVE_RESCUE_CUSTODY_SOURCE", _rescue_custody_source(), 1),
            capture_output=True,
            text=True,
            timeout=timeout,
            check=True,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise DetachedReapRefusedError(ReapRefusalKind.VM_CLEANUP_UNCONFIRMED) from exc
    output = completed.stdout.strip()
    if output == ReapRefusalKind.RESCUE_CUSTODY_HELD:
        raise DetachedReapRefusedError(ReapRefusalKind.RESCUE_CUSTODY_HELD)
    try:
        return VMJobCleanupStatus(output)
    except ValueError as exc:
        raise DetachedReapRefusedError(ReapRefusalKind.VM_CLEANUP_UNCONFIRMED) from exc


class RefOnlyReviewSubjectError(ValueError):
    """The primary repository could not establish the requested review subject."""


class RefOnlyWorkingTreeDiffRefusedError(RefOnlyReviewSubjectError):
    kind = "ref_only_working_tree_diff_refused"


@dataclass(frozen=True, slots=True)
class RefOnlyReviewSubject:
    base_sha: str
    tip_sha: str
    merge_base_sha: str
    tree_oid: str
    diff_stat: str


def resolve_ref_only_review_subject(
    repo_root: Path,
    base_sha: str,
    tip_sha: str,
    review_mode: str,
) -> RefOnlyReviewSubject:
    """Resolve pinned commits and their merge-base diff for a ref-only lane."""
    if review_mode == "working_tree_diff":
        raise RefOnlyWorkingTreeDiffRefusedError("ref-only lanes require a committed review subject")

    env = git_environment()
    for key in (
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_CONFIG_COUNT",
        "GIT_CONFIG_PARAMETERS",
        "GIT_OBJECT_DIRECTORY",
        "GIT_SHALLOW_FILE",
    ):
        env.pop(key, None)
    env.update(GIT_NO_LAZY_FETCH="1", GIT_ALLOW_PROTOCOL="", GIT_GRAFT_FILE=os.devnull, LC_ALL="C")

    def git(*args: str) -> str:
        try:
            return (
                subprocess.run(
                    ["git", "--no-replace-objects", "-C", str(repo_root), *args],
                    capture_output=True,
                    check=True,
                    env=env,
                    timeout=_GIT_TIMEOUT_SECONDS,
                )
                .stdout.decode("utf-8", errors="replace")
                .strip()
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise RefOnlyReviewSubjectError(f"could not resolve ref-only review subject with git {args[0]}") from exc

    def commit(sha: str, label: str) -> str:
        if not isinstance(sha, str) or _GIT_OID.fullmatch(sha) is None:
            raise RefOnlyReviewSubjectError(f"{label} must be a full Git commit SHA")
        resolved = git("rev-parse", "--verify", "--end-of-options", f"{sha.lower()}^{{commit}}")
        if resolved != sha.lower():
            raise RefOnlyReviewSubjectError(f"{label} must name a commit object")
        return resolved

    base = commit(base_sha, "base_sha")
    tip = commit(tip_sha, "tip_sha")
    merge_base = git("merge-base", base, tip)
    tree_oid = git("rev-parse", "--verify", "--end-of-options", f"{tip}^{{tree}}")
    env["GIT_ATTR_SOURCE"] = tip
    diff_stat = git("diff", "--stat", "--no-color", "--no-ext-diff", "--no-textconv", merge_base, tip, "--")
    return RefOnlyReviewSubject(base, tip, merge_base, tree_oid, diff_stat)
