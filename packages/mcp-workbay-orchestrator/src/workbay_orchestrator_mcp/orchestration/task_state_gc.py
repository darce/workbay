"""Bounded maintenance of disposable task-state files and archived findings."""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import re
import sqlite3
import stat
import subprocess
import sys
import time
import uuid
from collections.abc import Iterable, Iterator
from contextlib import ExitStack, closing, contextmanager
from functools import cache
from pathlib import Path
from typing import Literal, TypedDict

from workbay_handoff_mcp.config import RuntimeConfig
from workbay_handoff_mcp.shared_schema import connect_handoff_db
from workbay_protocol.state_layout import resolve_state_layout
from workbay_system.payload.scripts.host import workbay_host_reclaim as state_reclaim

from .invocation_disposition import _LIMIT as _PASS_BYTES_LIMIT
from .invocation_disposition import _json as _decode_pass_record

DEFAULT_MAX_ITEMS = 500
DEFAULT_TTL_SECONDS = state_reclaim.TASK_STATE_TTL
_PASS_NAME = re.compile(r"offload-pass-([A-Za-z0-9][A-Za-z0-9._-]*)\.json")
_PASS_LIFECYCLE_LOCK = re.compile(r"\.(offload-pass-.+\.json)\.(?:api-invocation|publication)\.lifecycle\.lock")
_SCRATCH_PREFIXES = ("probe-", "preflight-")
_OWNERSHIP_PREFIXES = ("probe-flight-", "probe-launch-")
_PREFLIGHT_ELECTION_LOCK = re.compile(r"preflight-[0-9a-f]{32}\.lock")
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
_COMMIT = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_INTEGRATED = "integrated_on_main"
_OPEN = "branch_still_open"
_UNVERIFIED = "commit_missing_or_unverified"
_AUDIT_CLASSES = (_INTEGRATED, _OPEN, _UNVERIFIED)
_SAMPLE_LIMIT = 10
_LOG = logging.getLogger(__name__)


class GcFamily(TypedDict):
    scanned: int
    eligible: int
    eligible_bytes: int
    admitted: int
    admitted_bytes: int
    deleted: int
    protected: int
    bytes_reclaimed: int
    skipped_held: dict[str, int]


class GcReceipt(TypedDict):
    scanned: int
    eligible: int
    deleted: int
    protected: int
    skipped_held_lock: int
    bytes_reclaimed: int
    dry_run: bool
    families: dict[str, GcFamily]
    skipped_held: dict[str, int]
    next_cursor: str | None


class ArchiveAudit(TypedDict):
    scanned: int
    main_tip: str | None
    counts: dict[str, int]
    sample_ids: dict[str, list[int]]
    error: str | None


class _HeldLock(Exception):
    """A candidate or its producer's sidecar is held."""


def _lstat(directory: int, name: str) -> os.stat_result:
    return os.stat(name, dir_fd=directory, follow_symlinks=False)


def _exists(directory: int, name: str) -> bool:
    try:
        _lstat(directory, name)
    except FileNotFoundError:
        return False
    return True


def _version(info: os.stat_result) -> tuple[int, ...]:
    return info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _take_flock(fd: int) -> None:
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        raise _HeldLock from exc


@contextmanager
def _sidecar(directory: int, name: str, active_locks: set[str]) -> Iterator[None]:
    if name in active_locks:
        raise _HeldLock
    try:
        fd = os.open(name, _FILE_FLAGS, dir_fd=directory)
    except FileNotFoundError:
        yield
        return
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise OSError("unsafe sidecar")
        _take_flock(fd)
        if _version(info) != _version(_lstat(directory, name)):
            raise OSError("sidecar identity changed")
        yield
    finally:
        os.close(fd)


def _pass_has_custody(directory: int, name: str, pass_id: str) -> bool:
    if _exists(directory, f".{name}.acceptance"):
        return True
    try:
        fd = os.open("invocation-dispositions", _DIRECTORY_FLAGS, dir_fd=directory)
    except FileNotFoundError:
        return False
    try:
        return _exists(fd, pass_id)
    finally:
        os.close(fd)


def _read_record(fd: int) -> dict[str, object]:
    with os.fdopen(os.dup(fd), "rb") as stream:
        raw = stream.read(_PASS_BYTES_LIMIT + 1)
    if len(raw) > _PASS_BYTES_LIMIT:
        raise ValueError("record exceeds read limit")
    return _decode_pass_record(raw)


def _lock_records(name: str) -> tuple[str, ...]:
    """Return the possible backing records of an allowlisted sidecar."""
    if (pass_lock := _PASS_LIFECYCLE_LOCK.fullmatch(name)) is not None and _PASS_NAME.fullmatch(pass_lock[1]):
        return (pass_lock[1],)
    if not name.endswith(".lock") or name.endswith((".lifecycle.lock", ".writers.json.lock")):
        return ()
    stem = name.removesuffix(".lock")
    record = f"{stem}.json"
    # The adapter's digest-named election locks use plain flock. Their inode
    # must remain stable even before an elected flight publishes its record.
    if _PASS_NAME.fullmatch(record) or (
        stem.startswith(_SCRATCH_PREFIXES)
        and stem not in _SCRATCH_PREFIXES
        and not _PREFLIGHT_ELECTION_LOCK.fullmatch(name)
    ):
        return (stem, record) if stem.endswith(".json") else (record,)
    return ()


def _orphaned_lock(directory: int, records: tuple[str, ...], held_passes: set[str]) -> bool:
    for record in records:
        if _exists(directory, record):
            return False
        if (pass_match := _PASS_NAME.fullmatch(record)) is not None and (
            record in held_passes or pass_match[1] in held_passes or _pass_has_custody(directory, record, pass_match[1])
        ):
            return False
    return True


def _unlink_in_quarantine(directory: int, name: str, inspected: os.stat_result) -> bool:
    quarantine = f".task-state-gc-quarantine-{os.getpid()}-{uuid.uuid4().hex}"
    os.rename(name, quarantine, src_dir_fd=directory, dst_dir_fd=directory)
    deleted = False
    try:
        moved = _lstat(directory, quarantine)
        # Rename can advance ctime. The remaining fields include device and
        # inode of the open descriptor, so a replacement cannot match.
        if _version(moved)[:-1] != _version(inspected)[:-1]:
            return False
        os.unlink(quarantine, dir_fd=directory)
        deleted = True
        return True
    finally:
        if not deleted:
            # Link back without overwriting a second publication at name.
            try:
                os.link(quarantine, name, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False)
                os.unlink(quarantine, dir_fd=directory)
            except OSError as exc:
                _LOG.warning("Task-state GC could not restore %r from %r after %s", name, quarantine, exc)


def _gc_entry(
    directory: int,
    name: str,
    *,
    cutoff: int,
    active_locks: set[str],
    held_passes: set[str],
    dry_run: bool,
) -> tuple[Literal["eligible", "protected"], int | None]:
    scratch = name.startswith(_SCRATCH_PREFIXES) and name.endswith(".json")
    lock_records = _lock_records(name)
    # Review history reads all offload-pass JSON records, including terminal
    # passes without dispatch IDs. Only scratch files and orphan locks expire.
    if not (scratch or lock_records) or name.startswith(_OWNERSHIP_PREFIXES):
        return "protected", None
    initial = _lstat(directory, name)
    if not stat.S_ISREG(initial.st_mode) or initial.st_nlink != 1 or initial.st_mtime_ns >= cutoff:
        return "protected", None
    if lock_records and name in active_locks:
        raise _HeldLock

    with ExitStack() as stack:
        fd = os.open(name, _FILE_FLAGS, dir_fd=directory)
        stack.callback(os.close, fd)
        if _version(os.fstat(fd)) != _version(initial):
            return "protected", None
        if lock_records:
            _take_flock(fd)
            if not _orphaned_lock(directory, lock_records, held_passes):
                return "protected", None
        else:
            for lock_name in (f"{name.removesuffix('.json')}.lock", f"{name}.lock"):
                stack.enter_context(_sidecar(directory, lock_name, active_locks))
            if name.startswith("preflight-"):
                record = _read_record(fd)
                # The modern single-flight pointer participates in remote
                # launch custody. Only independent preflight caches expire.
                if "nonce" in record or record.get("status") == "running":
                    return "protected", None
        if _version(_lstat(directory, name)) != _version(initial) or _version(os.fstat(fd)) != _version(initial):
            return "protected", None
        if dry_run:
            return "eligible", None
        if _unlink_in_quarantine(directory, name, initial):
            return "eligible", initial.st_size
        return "protected", None


def scan_task_state_gc(
    state_dir: str | Path,
    *,
    max_items: int = DEFAULT_MAX_ITEMS,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    active_locks: Iterable[str | Path] = (),
    open_custody_holds: Iterable[str | Path] = (),
    after: str | None = None,
) -> GcReceipt:
    """Classify a batch without creating files or removing any candidates."""
    return apply_task_state_gc(
        state_dir,
        max_items=max_items,
        ttl_seconds=ttl_seconds,
        active_locks=active_locks,
        open_custody_holds=open_custody_holds,
        after=after,
    )


def apply_task_state_gc(
    state_dir: str | Path,
    *,
    max_items: int = DEFAULT_MAX_ITEMS,
    ttl_seconds: int = DEFAULT_TTL_SECONDS,
    active_locks: Iterable[str | Path] = (),
    open_custody_holds: Iterable[str | Path] = (),
    dry_run: bool = True,
    after: str | None = None,
) -> GcReceipt:
    """Recheck disposable task-state entries and reclaim up to `max_items`.

    Protection lists accept basenames or paths, including a plan-review round
    directory. Pass custody may also be named by pass ID.
    """
    if type(max_items) is not int or max_items < 1:
        raise ValueError("max_items must be a positive integer")
    if type(ttl_seconds) is not int or ttl_seconds < 0:
        raise ValueError("ttl_seconds must be a nonnegative integer")
    if type(dry_run) is not bool:
        raise ValueError("dry_run must be a boolean")
    receipt = GcReceipt(
        scanned=0,
        eligible=0,
        deleted=0,
        protected=0,
        skipped_held_lock=0,
        bytes_reclaimed=0,
        dry_run=dry_run,
        families={},
        skipped_held={},
        next_cursor=None,
    )
    cutoff = time.time_ns() - ttl_seconds * 1_000_000_000
    active_locks = tuple(active_locks)
    open_custody_holds = tuple(open_custody_holds)
    active = {Path(path).name for path in active_locks}
    held_passes = {Path(path).name for path in open_custody_holds}
    root = Path(state_dir).expanduser()
    try:
        directory = os.open(root, _DIRECTORY_FLAGS)
    except FileNotFoundError:
        return receipt
    try:
        sweep = state_reclaim.sweep_task_state(
            root, max_items=max_items, ttl_seconds=ttl_seconds, dry_run=dry_run,
            active_locks=active_locks, open_custody_holds=open_custody_holds,
            after=after,
        )
        receipt["scanned"] = sweep["scanned"]
        receipt["eligible"] = sweep["eligible"]
        receipt["deleted"] = sweep["deleted"]
        receipt["bytes_reclaimed"] = sweep["bytes_reclaimed"]
        receipt["next_cursor"] = sweep["next_cursor"]
        receipt["families"] = sweep["families"]
        receipt["skipped_held"] = sweep["skipped_held"]
        receipt["skipped_held_lock"] = sweep["skipped_held"].get("lock", 0)
        receipt["protected"] = sweep["protected"] - receipt["skipped_held_lock"]
        legacy_limit = max_items - sweep["admitted"] + sweep["eligible"]
        for name in sorted(os.listdir(directory)):
            if receipt["eligible"] >= legacy_limit:
                break
            if state_reclaim.task_state_family(name) is not None:
                continue
            receipt["scanned"] += 1
            try:
                classification, size = _gc_entry(
                    directory,
                    name,
                    cutoff=cutoff,
                    active_locks=active,
                    held_passes=held_passes,
                    dry_run=dry_run,
                )
            except _HeldLock:
                receipt["skipped_held_lock"] += 1
                reasons = receipt["skipped_held"]
                reasons["lock"] = reasons.get("lock", 0) + 1
                continue
            except FileNotFoundError:
                receipt["protected"] += 1
                continue
            except (OSError, ValueError, RecursionError) as exc:
                _LOG.warning("Task-state GC protected %r after %s", name, exc)
                receipt["protected"] += 1
                continue
            receipt[classification] += 1
            if size is not None:
                receipt["deleted"] += 1
                receipt["bytes_reclaimed"] += size
    finally:
        os.close(directory)
    return receipt


def _audit_git(repo: Path, *args: str) -> subprocess.CompletedProcess[str] | None:
    env = dict(os.environ, GIT_NO_LAZY_FETCH="1", GIT_GRAFT_FILE=os.devnull)
    for name in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_SHALLOW_FILE"):
        env.pop(name, None)
    try:
        return subprocess.run(
            ["git", "--no-replace-objects", "-C", str(repo), "-c", "advice.graftFileDeprecated=false", *args],
            capture_output=True,
            text=True,
            errors="surrogateescape",
            check=False,
            timeout=5,
            env=env,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        _LOG.warning("Archive audit Git probe %s failed with %s", args[0], type(exc).__name__)
        return None


def audit_archived_resolved_on_branch(db_path: str | Path, repo_root: str | Path) -> ArchiveAudit:
    """Audit resolution anchors against one snapshot of local Git branches."""
    with closing(connect_handoff_db(db_path, read_only=True, deadline=time.monotonic() + 5)) as conn:
        rows = conn.execute(
            """
            SELECT id, resolved_on_branch_at_commit, resolved_on_branch_ref, branch
            FROM review_findings_archive
            WHERE status = 'resolved_on_branch'
            ORDER BY id
            """
        ).fetchall()
    repo = Path(repo_root).expanduser()
    refs = _audit_git(repo, "for-each-ref", "--format=%(refname)%00%(objectname)", "refs/heads/")
    branches: dict[str, str] = {}
    if refs is not None and refs.returncode == 0:
        for line in refs.stdout.split("\n"):
            ref, _, oid = line.partition("\0")
            if ref.startswith("refs/heads/") and _COMMIT.fullmatch(oid):
                branches[ref] = oid

    @cache
    def is_commit(oid: str) -> bool:
        probe = _audit_git(repo, "cat-file", "-t", oid)
        return probe is not None and probe.returncode == 0 and probe.stdout.strip() == "commit"

    main_tip = branches.get("refs/heads/main")
    if main_tip is not None and not is_commit(main_tip):
        main_tip = None
    shallow = _audit_git(repo, "rev-parse", "--is-shallow-repository") if main_tip else None
    full_history = shallow is not None and shallow.returncode == 0 and shallow.stdout.strip() == "false"

    @cache
    def ancestry(oid: str, tip: str) -> int | None:
        probe = _audit_git(repo, "merge-base", "--is-ancestor", oid, tip)
        return None if probe is None else probe.returncode

    def classify(oid: object, branch: object) -> str:
        if main_tip is None or not isinstance(oid, str) or not _COMMIT.fullmatch(oid) or not is_commit(oid):
            return _UNVERIFIED
        on_main = ancestry(oid, main_tip)
        if on_main == 0:
            return _INTEGRATED
        if on_main != 1 or not full_history or not isinstance(branch, str):
            return _UNVERIFIED
        local_ref = branch if branch.startswith("refs/") else f"refs/heads/{branch}"
        tip = branches.get(local_ref)
        if tip is not None and ancestry(oid, tip) == 0:
            return _OPEN
        return _UNVERIFIED

    counts = dict.fromkeys(_AUDIT_CLASSES, 0)
    sample_ids: dict[str, list[int]] = {name: [] for name in _AUDIT_CLASSES}
    for row_id, anchor, resolution_ref, original_branch in rows:
        classification = classify(anchor, resolution_ref or original_branch)
        counts[classification] += 1
        if len(sample_ids[classification]) < _SAMPLE_LIMIT:
            sample_ids[classification].append(row_id)
    return ArchiveAudit(
        scanned=len(rows),
        main_tip=main_tip,
        counts=counts,
        sample_ids=sample_ids,
        error="main_unverified" if main_tip is None else None,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Report eligible files (default).")
    mode.add_argument("--apply", action="store_true", help="Remove eligible files.")
    mode.add_argument("--audit-archived-findings", action="store_true", help="Audit archived resolution anchors.")
    parser.add_argument("--repo-root", default=".", help="Repository for main and branch ancestry.")
    parser.add_argument("--state-dir", help="Task-state directory. Defaults to the configured workspace state.")
    parser.add_argument("--db-path", help="Archive database. Defaults to handoff.db under the state directory.")
    parser.add_argument("--max-items", type=int, default=DEFAULT_MAX_ITEMS)
    parser.add_argument("--ttl-seconds", type=int, default=DEFAULT_TTL_SECONDS)
    parser.add_argument("--after", help="Resume inspection from the previous receipt's next_cursor.")
    parser.add_argument("--active-lock", action="append", default=[], help="Protect a named lock. Repeat as needed.")
    parser.add_argument(
        "--held-pass", action="append", default=[], help="Protect a pass ID or path in external custody."
    )
    parser.add_argument("--json", action="store_true", help="Emit a compact JSON receipt.")
    args = parser.parse_args(argv)

    try:
        if args.state_dir is not None:
            state_dir = Path(args.state_dir).expanduser()
        elif not (args.audit_archived_findings and args.db_path):
            workspace = RuntimeConfig.for_repo(args.repo_root).workspace_root
            state_dir = resolve_state_layout(workspace).state_dir
        else:
            state_dir = None
        if args.audit_archived_findings:
            db_path = args.db_path or (state_dir / "handoff.db" if state_dir is not None else None)
            assert db_path is not None
            report = audit_archived_resolved_on_branch(db_path, args.repo_root)
            receipt: dict[str, object] = dict(report)
            exit_code = 4 if report["error"] else 0
        else:
            assert state_dir is not None
            receipt = dict(
                apply_task_state_gc(
                    state_dir,
                    max_items=args.max_items,
                    ttl_seconds=args.ttl_seconds,
                    active_locks=args.active_lock,
                    open_custody_holds=args.held_pass,
                    dry_run=not args.apply,
                    after=args.after,
                )
            )
            exit_code = 0
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(f"Task-state maintenance failed with {type(exc).__name__} ({exc})", file=sys.stderr)
        receipt = {"error": type(exc).__name__}
        exit_code = 4

    print(json.dumps(receipt, sort_keys=True, indent=None if args.json else 2))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
