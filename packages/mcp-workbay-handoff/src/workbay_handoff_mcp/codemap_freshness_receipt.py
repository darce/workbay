"""Codemap receipt and bounded Git metadata reads."""

from __future__ import annotations

import json
import os
import re
import stat
from datetime import UTC, datetime
from itertools import islice
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, TypeGuard

# BEGIN portable codemap readers
RECEIPT_NAME = "codemap-freshness.json"
_SCHEMA_VERSION = 1
_MAX_RECEIPT_BYTES = 64 * 1024
_GIT_METADATA_BYTES = 4096
_PACKED_REFS_BYTES = 1024 * 1024
_MAX_SYMREF_HOPS = 4  # The edge from HEAD to its first ref counts.
_OBJECT_ID = re.compile(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})")
_FORBIDDEN_REF_CHAR = re.compile(r"[\x00-\x20\x7f~^:?*\[\\]")
_FileStamp = tuple[int, int, int, int, int]
_Stamps = list[_FileStamp | None]


def object_id(value: object) -> str | None:
    if isinstance(value, str) and _OBJECT_ID.fullmatch(value):
        return value.lower()
    return None


def _file_stamp(info: os.stat_result) -> _FileStamp:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _read_bounded(
    path: Path | str,
    limit: int,
    *,
    nofollow: bool = False,
    dir_fd: int | None = None,
    stamps: _Stamps | None = None,
) -> bytes:
    flags = os.O_RDONLY | os.O_NONBLOCK
    if nofollow:
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, dir_fd=dir_fd)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"expected a regular file: {path}")
        raw = bytearray()
        while len(raw) <= limit:
            chunk = os.read(fd, limit + 1 - len(raw))
            if not chunk:
                if stamps is not None:
                    stamp = _file_stamp(info)
                    if stamp != _file_stamp(os.fstat(fd)):
                        raise ValueError(f"file changed during read: {path}")
                    stamps.append(stamp)
                return bytes(raw)
            raw.extend(chunk)
        raise ValueError(f"file exceeds read limit: {path}")
    finally:
        os.close(fd)


def _valid_ref(ref: str) -> bool:
    return (
        ref.startswith("refs/")
        and not ref.endswith(".")
        and ".." not in ref
        and "@{" not in ref
        and _FORBIDDEN_REF_CHAR.search(ref) is None
        and all(part and not part.startswith(".") and not part.endswith(".lock") for part in ref.split("/"))
    )


def _read_loose_ref(git_dir: Path, ref: str, stamps: _Stamps | None) -> bytes:
    *directories, filename = ref.split("/")
    flags = os.O_RDONLY | os.O_NONBLOCK | os.O_DIRECTORY
    fd = os.open(git_dir, flags)
    try:
        # Walk from the gitdir so a symlink inside refs/ cannot redirect a read.
        try:
            for name in directories:
                child = os.open(name, flags | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = child
            return _read_bounded(filename, _GIT_METADATA_BYTES, nofollow=True, dir_fd=fd, stamps=stamps)
        except FileNotFoundError:
            if stamps is not None:
                # A loose ref can appear and disappear over a packed ref.
                stamps.append(_file_stamp(os.fstat(fd)))
            raise
    finally:
        os.close(fd)


def _git_directory(root: Path, stamps: _Stamps | None = None) -> Path:
    git_dir = root / ".git"
    info = git_dir.lstat()
    if stat.S_ISDIR(info.st_mode):
        if stamps is not None:
            # Unrelated files such as index.lock can change the directory's
            # timestamps without affecting HEAD.
            stamps.append((info.st_dev, info.st_ino, 0, 0, 0))
        return git_dir
    if stat.S_ISLNK(info.st_mode) and git_dir.is_dir():
        if stamps is not None:
            stamps.append(_file_stamp(info))
        return git_dir
    pointer = os.fsdecode(_read_bounded(git_dir, _GIT_METADATA_BYTES, stamps=stamps)).rstrip("\r\n")
    prefix, _, location = pointer.partition(": ")
    if prefix != "gitdir" or not location:
        raise ValueError("invalid gitdir pointer")
    return git_dir.parent / location


def _stamp_reflog(path: Path, stamps: _Stamps) -> None:
    try:
        info = path.stat(follow_symlinks=False)
    except FileNotFoundError:
        stamps.append(None)
    else:
        stamps.append(_file_stamp(info))


def resolve_head(root: Path, *, stamps: _Stamps | None = None) -> str | None:
    """Read HEAD through at most four symbolic ref hops and one packed-refs scan."""
    try:
        git_dir = _git_directory(root, stamps)
        if stamps is not None:
            _stamp_reflog(git_dir / "logs" / "HEAD", stamps)
        head = os.fsdecode(
            _read_bounded(git_dir / "HEAD", _GIT_METADATA_BYTES, nofollow=True, stamps=stamps)
        ).rstrip("\r\n")
        if not head.startswith("ref: "):
            return object_id(head)

        try:
            location = os.fsdecode(
                _read_bounded(git_dir / "commondir", _GIT_METADATA_BYTES, stamps=stamps)
            ).rstrip("\r\n")
        except FileNotFoundError:
            common_dir = git_dir
        else:
            if not location:
                return None
            common_dir = git_dir / location

        seen: set[str] = set()
        for _ in range(_MAX_SYMREF_HOPS):
            ref = head.removeprefix("ref: ")
            if ref in seen or not _valid_ref(ref):
                return None
            seen.add(ref)
            # These namespaces are private to each linked worktree.
            ref_dir = git_dir if ref.startswith(("refs/bisect/", "refs/worktree/", "refs/rewritten/")) else common_dir
            if stamps is not None:
                _stamp_reflog(ref_dir / "logs" / ref, stamps)
            try:
                head = os.fsdecode(_read_loose_ref(ref_dir, ref, stamps)).rstrip("\r\n")
            except FileNotFoundError:
                packed = os.fsdecode(
                    _read_bounded(ref_dir / "packed-refs", _PACKED_REFS_BYTES, nofollow=True, stamps=stamps)
                )
                for line in packed.split("\n"):
                    sha, _, ref_name = line.rstrip("\r").partition(" ")
                    if ref_name == ref and not sha.startswith(("#", "^")):
                        return object_id(sha)
                return None
            if not head.startswith("ref: "):
                return object_id(head)
    except (OSError, ValueError):
        return None
    return None


def read_receipt(path: Path, *, strict_io: bool = False) -> dict[str, Any]:
    """Return the previous receipt, if readable and on a supported schema."""
    try:
        receipt = json.loads(_read_bounded(path, _MAX_RECEIPT_BYTES, nofollow=True))
    except (FileNotFoundError, ValueError, RecursionError):
        return {}
    except OSError:
        if strict_io:
            raise
        return {}
    if not isinstance(receipt, dict) or type(receipt.get("schema_version")) is not int:
        return {}
    if receipt["schema_version"] != _SCHEMA_VERSION:
        return {}
    return receipt

# END portable codemap readers

_FAILURE_HISTORY_NAME = "codemap-retry-suppression.json"
_MAX_DETERMINISTIC_FAILURES = 64
_DETERMINISTIC_REASONS = frozenset({"over_memory_budget"})
FailureHistory = dict[tuple[str, str], str]


def head_fingerprint(root: Path) -> tuple[str | None, _Stamps]:
    """A SHA and metadata change tokens, including reflogs when available."""
    stamps: _Stamps = []
    return resolve_head(root, stamps=stamps), stamps


def is_deterministic_reason(reason: object) -> TypeGuard[str]:
    return isinstance(reason, str) and reason in _DETERMINISTIC_REASONS


def _legacy_failures(previous: dict[str, Any]) -> FailureHistory:
    failures: FailureHistory = {}
    stored = previous.get("deterministic_failures")
    if isinstance(stored, dict):
        for scope, entries in stored.items():
            if not scope or not isinstance(entries, dict):
                continue
            for target, reason in entries.items():
                sha = object_id(target.strip())
                if sha is not None and is_deterministic_reason(reason):
                    failures[scope, sha] = reason
    elif "deterministic_failures" not in previous and previous.get("status") == "failed":
        target = previous.get("target_sha")
        sha = object_id(target.strip()) if isinstance(target, str) else None
        reason = previous.get("reason")
        scope = previous.get("repo_instance_id")
        if isinstance(scope, str) and scope and sha is not None and is_deterministic_reason(reason):
            failures[scope, sha] = reason
    return failures


def read_retry_suppression(path: Path, previous: dict[str, Any]) -> FailureHistory:
    """Load active failures. Deleting the receipt while idle resets the ledger."""
    if not previous and not path.exists():
        return {}
    history_path = path.with_name(_FAILURE_HISTORY_NAME)
    try:
        fd = os.open(history_path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    except FileNotFoundError:
        if previous.get("retry_history") is True:
            raise
        return _legacy_failures(previous)
    with os.fdopen(fd, encoding="utf-8") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError(f"expected a regular failure history file: {history_path}")
        entries = json.load(stream)
    if not isinstance(entries, list):
        raise ValueError("invalid retry history")
    failures: FailureHistory = {}
    for entry in entries:
        if not isinstance(entry, list) or len(entry) != 3:
            raise ValueError("invalid retry history entry")
        scope, target, reason = entry
        sha = object_id(target)
        if not isinstance(scope, str) or not scope or sha is None or not is_deterministic_reason(reason):
            raise ValueError("invalid retry history entry")
        failures[scope, sha] = reason
    return failures


def _failure_summary(failures: FailureHistory) -> dict[str, dict[str, str]]:
    summary: dict[str, dict[str, str]] = {}
    # Bound the visible receipt's bytes as well as entry count. The authoritative
    # history retains long repository IDs and every active failure.
    budget = _MAX_RECEIPT_BYTES // 2
    for (scope, sha), reason in islice(reversed(failures.items()), _MAX_DETERMINISTIC_FAILURES):
        cost = len(json.dumps((scope, sha, reason))) + 8
        if cost <= budget:
            budget -= cost
            summary.setdefault(scope, {})[sha] = reason
    return summary


def write_receipt(
    path: Path,
    *,
    repo_instance_id: str,
    repo_root: Path,
    status: str,
    target_sha: str,
    indexed_sha: str | None,
    reason: str | None,
    generation: int,
    previous: dict[str, Any],
    failures: FailureHistory,
) -> None:
    """Replace the receipt while the caller holds its lock and generation reservation."""
    last_ok = previous.get("last_ok_indexed_sha") if previous.get("repo_root") == str(repo_root) else None
    history_changed = previous.get("retry_history") is not True
    target_sha = target_sha.strip().lower()
    if status == "ok":
        indexed_sha = object_id(indexed_sha)
        if indexed_sha is None or generation <= 0:
            raise ValueError("ok receipt requires a verified indexed SHA")
        last_ok = indexed_sha
        if failures.pop((repo_instance_id, indexed_sha), None) is not None:
            history_changed = True
    elif status == "failed" and object_id(target_sha) is not None and is_deterministic_reason(reason):
        key = (repo_instance_id, target_sha)
        failures.pop(key, None)
        failures[key] = reason
        history_changed = True
    receipt = {
        "schema_version": _SCHEMA_VERSION,
        "status": status,
        "target_sha": target_sha,
        "last_ok_indexed_sha": object_id(last_ok),
        "reason": reason,
        "recorded_at": datetime.now(UTC).isoformat(),
        "generation": generation,
        "repo_root": str(repo_root),
        "deterministic_failures": _failure_summary(failures),
        "retry_history": True,
    }
    if status == "ok":
        receipt["indexed_sha"] = indexed_sha
        receipt["verified_head"] = True

    # Update the authoritative history first. An interrupted failure
    # publication still suppresses retries after the in-progress receipt.
    if history_changed:
        _replace_json(
            path.with_name(_FAILURE_HISTORY_NAME),
            [(scope, sha, failure_reason) for (scope, sha), failure_reason in failures.items()],
        )
    _replace_json(path, receipt)


def _replace_json(path: Path, payload: object) -> None:
    staged: Path | None = None
    try:
        with NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.", delete=False
        ) as stream:
            staged = Path(stream.name)
            json.dump(payload, stream)
            stream.write("\n")
        os.replace(staged, path)
        staged = None
    finally:
        if staged is not None:
            staged.unlink(missing_ok=True)
