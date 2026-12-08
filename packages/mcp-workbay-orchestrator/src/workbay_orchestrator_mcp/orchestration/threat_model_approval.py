"""Operator-run, single-use threat-model approvals bound to an exact integration tip.

Approvals live under ``<git-common-dir>/workbay/threat_model_approvals/<approval_id>.json``.
Every read refuses symlinks, FIFOs, non-regular files, and files over ``_MAX_APPROVAL_BYTES``;
every write is a private (``0o600``) atomic replace. Consumption is recorded in ``consumed.json``
under ``fcntl.LOCK_EX`` on ``.lock``; every ``grant`` and ``consume`` reclaims stale entries.

Canon v0.31.1 [SECD-04] Dual control for high impact (Security Engineering): the CLI ``grant``
requires a host TTY and every grant records its own durable audit decision (no caller-supplied ID)
([RLSE-29] Classify changes and carry evidence, The DevOps Handbook, ch. 23).
"""

from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import json
import math
import os
import pwd
import re
import stat
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Final

from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError
from workbay_protocol.threat_model import (
    _FALLBACK_REGISTRY_PATH,
    _MAX_APPROVAL_BYTES,
    _MAX_REGISTRY_BYTES,
    DEFAULT_THREAT_MODEL_REGISTRY_PATH,
    MAX_APPROVAL_TTL_DAYS,
    THREAT_MODEL_APPROVAL_SCHEMA,
    ThreatModelApproval,
    _strict_json_object,
    compute_governance_diff_sha256,
    governance_ancestor_prefixes,
    parse_threat_model_approval_bytes,
    parse_threat_model_registry_bytes,
)
from workbay_protocol.validation_contract import CommitSha, _matches

# Canon v0.31.1 [RES-05] Unbounded result set (Release It!, ch. 4).
MAX_ACTIVE_APPROVALS: Final[int] = 256
DEFAULT_TTL_DAYS: Final[int] = 7
# Canon v0.31.1 [RES-07] Steady-state reclaimer (Release It!, ch. 5).
RETENTION_DAYS: Final[int] = 30
APPROVALS_SUBDIR: Final[str] = "threat_model_approvals"
CONSUMED_FILENAME: Final[str] = "consumed.json"
LOCK_FILENAME: Final[str] = ".lock"
CONSUMED_SCHEMA: Final[str] = "workbay/threat-model-consumed@1"
GOVERNANCE_SURFACE_ID: Final[str] = "threat_model_governance_v1"

_TEMP_PREFIX: Final[str] = ".tmp-"
_APPROVAL_ID_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{32}")
_FULL_SHA_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
# Sizes the pre-flight serialization so the real decision_id can never push a record past the cap.
_PLACEHOLDER_DECISION_ID: Final[int] = 2**63 - 1
_TREE_MODE: Final[str] = "040000"
# Ancestor directories bind kind only: a tree OID hashes every descendant, governed or not.
_TREE_OID_SENTINEL: Final[str] = "tree"
_GIT_TIMEOUT_SECONDS: Final[float] = 120.0
# Canon v0.31.1 [RES-02] Timeout on every blocking call: matches threat_model_audit._LOCK_TIMEOUT_SECONDS.
_LOCK_TIMEOUT_SECONDS: Final[float] = 120.0
_LOCK_POLL_SECONDS: Final[float] = 0.02
_REGISTRY_BLOB_MODES: Final[frozenset[str]] = frozenset({"100644", "100755"})
_COMMIT_SHA: Final[TypeAdapter[str]] = TypeAdapter(CommitSha)


# --- Git probes ---------------------------------------------------------------------


# Mirrors ``workbay.threat_model_audit._SCRUBBED_GIT_ENV``: an inherited repository, index,
# object-store or replace/graft redirection must not steer the approval binding away from what
# the enforcing audit computes (Canon v0.31.1 [REF-09], NB3).
_SCRUBBED_GIT_ENV: Final[frozenset[str]] = frozenset(
    {
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_COMMON_DIR",
        "GIT_NAMESPACE",
        "GIT_REPLACE_REF_BASE",
        "GIT_GRAFT_FILE",
        "GIT_SHALLOW_FILE",
        "GIT_QUARANTINE_PATH",
    }
)


def _git_env() -> dict[str, str]:
    # Canon v0.31.1 [SECD-05] Fail-safe defaults (Security Engineering): never lazily fetch
    # objects from a promisor remote or honour replace objects while computing a security binding.
    env = {key: value for key, value in os.environ.items() if key not in _SCRUBBED_GIT_ENV}
    env.update(
        GIT_NO_LAZY_FETCH="1",
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_LITERAL_PATHSPECS="1",
        GIT_TERMINAL_PROMPT="0",
        GIT_OPTIONAL_LOCKS="0",
        LC_ALL="C",
    )
    return env


def _git(repo: Path, *args: str) -> bytes:
    try:
        completed = subprocess.run(  # noqa: S603 -- fixed git argv, no shell
            ["git", "-C", str(repo), *args],  # noqa: S607 -- git is resolved from PATH like every lane tool
            capture_output=True,
            env=_git_env(),
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        msg = f"git {args[0]} failed: {exc}"
        raise ValueError(msg) from exc
    if completed.returncode != 0:
        detail = completed.stderr.decode("utf-8", "replace").strip() or f"exit {completed.returncode}"
        msg = f"git {args[0]} failed: {detail}"
        raise ValueError(msg)
    return completed.stdout


def _git_line(repo: Path, *args: str) -> str:
    return _git(repo, *args).decode("utf-8", "surrogateescape").strip()


def _git_common_dir(repo: Path) -> Path:
    raw = _git_line(repo, "rev-parse", "--path-format=absolute", "--git-common-dir")
    if not raw:
        msg = f"cannot resolve git common dir for {repo}"
        raise ValueError(msg)
    return Path(raw).resolve()


def approvals_dir_for_repo(repo: Path) -> Path:
    """``<git-common-dir>/workbay/threat_model_approvals``; shared by every linked worktree."""
    return _git_common_dir(Path(repo)) / "workbay" / APPROVALS_SUBDIR


def repo_common_dir_sha256(repo: Path) -> str:
    return hashlib.sha256(str(_git_common_dir(Path(repo))).encode("utf-8")).hexdigest()


def _checked_ref(value: str, label: str) -> str:
    if not isinstance(value, str) or not value.strip() or value.startswith("-") or "\0" in value:
        msg = f"{label} must be a non-blank git ref that does not start with '-'"
        raise ValueError(msg)
    return value


def _resolve_commit(repo: Path, ref: str, label: str) -> str:
    sha = _git_line(
        repo, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{_checked_ref(ref, label)}^{{commit}}"
    )
    return _COMMIT_SHA.validate_python(sha)


def _ref_exists(repo: Path, full_ref: str) -> bool:
    """``True`` iff the fully qualified ``full_ref`` names a commit; never guesses DWIM prefixes."""
    try:
        completed = subprocess.run(  # noqa: S603 -- fixed git argv, no shell
            ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet", "--end-of-options", f"{full_ref}^{{commit}}"],  # noqa: S607
            capture_output=True,
            env=_git_env(),
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        msg = f"git rev-parse failed: {exc}"
        raise ValueError(msg) from exc
    return completed.returncode == 0


def _resolve_integration_tip(repo: Path, ref: str) -> str:
    """Resolve ``integration_ref`` without letting a same-named tag shadow the branch.

    A full SHA or a ``refs/``-qualified name is used verbatim. A short name is tried as a local
    branch (``refs/heads/<ref>``) first and then as a remote-tracking branch
    (``refs/remotes/<ref>``), so both ``main`` and ``origin/main`` resolve and neither ever falls
    through to ``refs/tags/``.
    """
    ref = _checked_ref(ref, "integration_ref")
    if _FULL_SHA_RE.fullmatch(ref) or ref.startswith("refs/"):
        return _resolve_commit(repo, ref, "integration_ref")
    for qualified in (f"refs/heads/{ref}", f"refs/remotes/{ref}"):
        if _ref_exists(repo, qualified):
            return _resolve_commit(repo, qualified, "integration_ref")
    msg = f"integration_ref {ref!r} is neither refs/heads/{ref} nor refs/remotes/{ref}"
    raise ValueError(msg)


def _ls_tree(repo: Path, *args: str) -> dict[str, tuple[str, str, str]]:
    entries: dict[str, tuple[str, str, str]] = {}
    for record in _git(repo, "ls-tree", "-z", "--full-tree", *args).split(b"\0"):
        if not record:
            continue
        meta, sep, raw_path = record.partition(b"\t")
        fields = meta.decode("ascii").split(" ")
        if not sep or len(fields) != 3:
            msg = "unexpected git ls-tree output"
            raise ValueError(msg)
        mode, object_type, oid = fields
        # Same ``surrogateescape`` decoding as ``threat_model_audit._parse_ls_tree``, so two distinct
        # non-UTF-8 paths never silently collide and both sides read identical keys (NB3). A
        # non-UTF-8 *governed* path still fails closed: ``compute_governance_diff_sha256`` encodes
        # strict UTF-8 and raises ``UnicodeEncodeError`` (a ``ValueError``) rather than binding it.
        entries[os.fsdecode(raw_path)] = (mode, object_type, oid)
    return entries


def _registry_at(repo: Path, tree: str, label: str) -> tuple[str, str, Any]:
    """Return ``(registry_path, raw_sha256, registry)`` for the single registry tracked in ``tree``."""
    candidates = (DEFAULT_THREAT_MODEL_REGISTRY_PATH, _FALLBACK_REGISTRY_PATH)
    listing = _ls_tree(repo, tree, "--", *candidates)
    present = [path for path in candidates if path in listing]
    if len(present) != 1:
        msg = f"{label} must track exactly one threat-model registry; found {present or 'none'}"
        raise ValueError(msg)
    path = present[0]
    mode, object_type, oid = listing[path]
    # Canon v0.31.1 [SECD-03] Check every access at the reference monitor: no symlinked registry.
    if object_type != "blob" or mode not in _REGISTRY_BLOB_MODES:
        msg = f"{label} registry {path} must be a regular blob, not mode {mode} {object_type}"
        raise ValueError(msg)
    size = int(_git_line(repo, "cat-file", "-s", oid))
    if size > _MAX_REGISTRY_BYTES:
        msg = f"{label} registry {path} exceeds {_MAX_REGISTRY_BYTES} bytes"
        raise ValueError(msg)
    registry, digest = parse_threat_model_registry_bytes(_git(repo, "cat-file", "blob", oid))
    return path, digest, registry


def _governance_patterns(registry: Any) -> tuple[str, ...]:
    for surface in registry.surfaces:
        if surface.id == GOVERNANCE_SURFACE_ID:
            return tuple(surface.authority_paths)
    return ()


def _governance_entries(
    repo: Path, tree: str, patterns: tuple[str, ...], prefixes: tuple[str, ...]
) -> dict[str, tuple[str, str, str]]:
    entries = {
        path: entry
        for path, entry in _ls_tree(repo, "-r", tree).items()
        if any(_matches(tuple(path.split("/")), pattern) for pattern in patterns)
    }
    # One non-recursive listing per prefix reports the ancestor itself, so 040000 -> 120000 swaps
    # are bound. Overlapping pathspecs in one call would descend and hide the shallower ancestors.
    for prefix in prefixes:
        if (entry := _ls_tree(repo, tree, "--", prefix).get(prefix)) is None:
            continue
        mode, object_type, _oid = entry
        if mode == _TREE_MODE and object_type == "tree":
            # A directory OID changes with any ungoverned sibling edit; governed leaves are bound
            # separately, so only the ancestor's kind matters. Non-tree ancestors keep their raw OID.
            entry = (mode, object_type, _TREE_OID_SENTINEL)
        entries[prefix] = entry
    return entries


def compute_binding_from_git(
    repo: Path, *, integration_ref: str, candidate_ref: str, use_merge_tree: bool = True
) -> dict[str, Any]:
    """Compute the exact approval binding for merging ``candidate_ref`` into ``integration_ref``.

    The governed set comes solely from the integration tip's ``threat_model_governance_v1``
    authority paths (leaves via ``ls-tree -r``) plus every ancestor prefix (non-recursive
    ``ls-tree``), matching ``threat_model.compute_governance_diff_sha256``. An ancestor that is a
    ``040000 tree`` binds the sentinel OID ``"tree"`` so ungoverned sibling edits do not register;
    any other ancestor kind (symlink, blob, gitlink) and every governed leaf binds its raw entry.
    """
    repo = Path(repo)
    integration_tip_sha = _resolve_integration_tip(repo, integration_ref)
    candidate_sha = _resolve_commit(repo, candidate_ref, "candidate_ref")
    base_tree = _git_line(repo, "rev-parse", "--verify", f"{integration_tip_sha}^{{tree}}")
    if use_merge_tree:
        # A conflicted merge exits non-zero and therefore fails closed.
        merged_tree = _git_line(repo, "merge-tree", "--write-tree", integration_tip_sha, candidate_sha).splitlines()[0]
    else:
        merged_tree = _git_line(repo, "rev-parse", "--verify", f"{candidate_sha}^{{tree}}")
    base_path, base_digest, base_registry = _registry_at(repo, base_tree, "integration tip")
    candidate_path, candidate_digest, _ = _registry_at(repo, merged_tree, "merge result")
    patterns = _governance_patterns(base_registry)
    prefixes = governance_ancestor_prefixes(patterns)
    base_entries = _governance_entries(repo, base_tree, patterns, prefixes)
    merged_entries = _governance_entries(repo, merged_tree, patterns, prefixes)
    return {
        "integration_tip_sha": integration_tip_sha,
        "candidate_sha": candidate_sha,
        "merged_tree": merged_tree,
        "base_registry_path": base_path,
        "candidate_registry_path": candidate_path,
        "base_registry_sha256": base_digest,
        "candidate_registry_sha256": candidate_digest,
        "governance_diff_sha256": compute_governance_diff_sha256(base_entries, merged_entries),
    }


# --- Fail-closed filesystem primitives ------------------------------------------------


def _open_dir_nofollow(directory: Path) -> int:
    """Open ``directory`` walking every component with ``O_NOFOLLOW``; the caller closes the fd."""
    absolute = os.path.abspath(directory)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        for part in Path(absolute).parts[1:]:
            next_fd = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
    except BaseException:
        os.close(fd)
        raise
    return fd


def _unsafe(path: Path, exc: OSError) -> ValueError:
    return ValueError(f"refusing unsafe or unreadable path {path}: {exc}")


def _read_regular_bytes(path: Path, *, max_bytes: int) -> bytes:
    """Read at most ``max_bytes`` from a regular file; symlinks, FIFOs, and oversize fail closed.

    Canon v0.31.1 [SECD-03] Check every access at the reference monitor (Security Engineering).
    ``FileNotFoundError`` propagates so callers can treat absence explicitly.
    """
    path = Path(path)
    try:
        dir_fd = _open_dir_nofollow(path.parent)
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise _unsafe(path, exc) from exc
    try:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=dir_fd)
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise _unsafe(path, exc) from exc
    finally:
        os.close(dir_fd)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            msg = f"refusing non-regular file {path}"
            raise ValueError(msg)
        chunks: list[bytes] = []
        remaining = max_bytes + 1
        while remaining > 0:
            chunk = os.read(fd, remaining)
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
    finally:
        os.close(fd)
    raw = b"".join(chunks)
    if len(raw) > max_bytes:
        msg = f"refusing {path}: exceeds {max_bytes} bytes"
        raise ValueError(msg)
    return raw


def _fsync_dir(dir_fd: int) -> None:
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        # Some filesystems reject fsync on directories; the rename itself already happened.
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
            raise


def _write_atomic_private(directory: Path, filename: str, raw: bytes, *, max_bytes: int = _MAX_APPROVAL_BYTES) -> Path:
    """Write ``directory/filename`` as ``0o600`` via temp file + fsync + replace + dir fsync.

    Canon v0.31.1 [RES-07] Steady-state reclaimer: a record larger than every reader's cap would be
    a poison file that blocks ``list``/``prune``/``grant``, so it is refused before any byte is written.
    """
    if "/" in filename or filename in {"", ".", ".."} or filename.startswith(_TEMP_PREFIX):
        msg = f"invalid approval filename: {filename!r}"
        raise ValueError(msg)
    if len(raw) > max_bytes:
        msg = f"refusing to write {filename}: {len(raw)} bytes exceeds {max_bytes} bytes"
        raise ValueError(msg)
    dir_fd = _open_dir_nofollow(directory)
    temporary = f"{_TEMP_PREFIX}{uuid.uuid4().hex}"
    try:
        fd = os.open(
            temporary,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC,
            0o600,
            dir_fd=dir_fd,
        )
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb", closefd=False) as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
        finally:
            os.close(fd)
        os.replace(temporary, filename, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        _fsync_dir(dir_fd)
    finally:
        try:
            os.unlink(temporary, dir_fd=dir_fd)
        except FileNotFoundError:
            pass
        os.close(dir_fd)
    return Path(directory) / filename


def _mkdir_open_private(parent_fd: int, name: str, path: Path, *, forbidden_mode_bits: int) -> int:
    """``mkdir(name, 0o700, dir_fd=parent_fd)`` then open it ``O_NOFOLLOW`` and check owner and mode."""
    try:
        os.mkdir(name, 0o700, dir_fd=parent_fd)
    except FileExistsError:
        pass
    try:
        fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC, dir_fd=parent_fd)
    except OSError as exc:
        raise _unsafe(path, exc) from exc
    info = os.fstat(fd)
    if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & forbidden_mode_bits:
        os.close(fd)
        msg = f"refusing {path}: must be owned by uid {os.getuid()} without mode bits {forbidden_mode_bits:o}"
        raise ValueError(msg)
    return fd


def _open_approvals_dir(approvals_dir: Path) -> int:
    """Create (``0o700``) and open ``approvals_dir`` and its parent without following any symlink.

    Canon v0.31.1 [SECD-03] Check every access at the reference monitor: the parent may be shared
    but must not be group/other-writable; the approvals directory itself must be private.
    """
    approvals_dir = Path(os.path.abspath(approvals_dir))
    try:
        root_fd = _open_dir_nofollow(approvals_dir.parent.parent)
    except OSError as exc:
        raise _unsafe(approvals_dir, exc) from exc
    try:
        parent_fd = _mkdir_open_private(
            root_fd, approvals_dir.parent.name, approvals_dir.parent, forbidden_mode_bits=0o022
        )
    finally:
        os.close(root_fd)
    try:
        return _mkdir_open_private(parent_fd, approvals_dir.name, approvals_dir, forbidden_mode_bits=0o077)
    finally:
        os.close(parent_fd)


def _acquire_flock(fd: int, approvals_dir: Path, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES):
                raise
        else:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            msg = f"timed out acquiring {approvals_dir}/{LOCK_FILENAME}"
            raise ValueError(msg)
        time.sleep(min(_LOCK_POLL_SECONDS, remaining))


@contextmanager
def approval_lock(approvals_dir: Path, *, timeout_seconds: float = _LOCK_TIMEOUT_SECONDS) -> Iterator[None]:
    """Hold ``fcntl.LOCK_EX`` on ``approvals_dir/.lock`` (directory created ``0o700``).

    Acquisition polls ``LOCK_NB`` and raises ``ValueError`` once ``timeout_seconds`` elapse, so a
    wedged holder makes callers fail closed instead of blocking forever.
    """
    if (
        isinstance(timeout_seconds, bool)
        or not isinstance(timeout_seconds, int | float)
        or not math.isfinite(timeout_seconds)
        or timeout_seconds <= 0
    ):
        msg = f"timeout_seconds must be a finite positive number: {timeout_seconds!r}"
        raise ValueError(msg)
    approvals_dir = Path(approvals_dir)
    dir_fd = _open_approvals_dir(approvals_dir)
    try:
        fd = os.open(
            LOCK_FILENAME,
            os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC,
            0o600,
            dir_fd=dir_fd,
        )
    except OSError as exc:
        raise _unsafe(approvals_dir / LOCK_FILENAME, exc) from exc
    finally:
        os.close(dir_fd)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            msg = f"refusing non-regular lock file in {approvals_dir}"
            raise ValueError(msg)
        _acquire_flock(fd, approvals_dir, timeout_seconds)
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


# --- Approval and consumption records -------------------------------------------------


class _ConsumedEntry(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    approval_id: str
    landed_tip_sha: CommitSha
    merge_sha: CommitSha
    consumed_at: str


def _utc(now: datetime | None) -> datetime:
    moment = datetime.now(UTC) if now is None else now
    if moment.tzinfo is None or moment.utcoffset() is None:
        msg = "now must be timezone-aware"
        raise ValueError(msg)
    return moment.astimezone(UTC)


def _parse_timestamp(value: str) -> datetime:
    try:
        moment = datetime.fromisoformat(value)
    except ValueError as exc:
        msg = f"invalid timestamp: {value!r}"
        raise ValueError(msg) from exc
    return _utc(moment)


def _checked_approval_id(approval_id: str) -> str:
    if not isinstance(approval_id, str) or _APPROVAL_ID_RE.fullmatch(approval_id) is None:
        msg = f"approval_id must be 32 lowercase hex characters: {approval_id!r}"
        raise ValueError(msg)
    return approval_id


def _read_consumed(approvals_dir: Path) -> dict[str, _ConsumedEntry]:
    try:
        raw = _read_regular_bytes(Path(approvals_dir) / CONSUMED_FILENAME, max_bytes=_MAX_APPROVAL_BYTES)
    except FileNotFoundError:
        return {}
    payload = _strict_json_object(raw, _MAX_APPROVAL_BYTES, "consumed.json")
    if set(payload) != {"schema", "consumed"} or payload["schema"] != CONSUMED_SCHEMA:
        msg = f"consumed.json must be exactly {{schema: {CONSUMED_SCHEMA!r}, consumed}}"
        raise ValueError(msg)
    consumed = payload["consumed"]
    # Canon v0.31.1 [DATA-03] Schema evolution compat: the array container is shared with
    # workbay.threat_model_audit, which reads and writes the same ledger.
    if not isinstance(consumed, list):
        msg = "consumed.json 'consumed' must be an array"
        raise ValueError(msg)  # noqa: TRY004 -- untrusted document shape
    entries: dict[str, _ConsumedEntry] = {}
    for index, value in enumerate(consumed):
        try:
            entry = _ConsumedEntry.model_validate(value)
        except ValidationError as exc:
            msg = f"corrupt consumed.json entry at index {index}"
            raise ValueError(msg) from exc
        approval_id = _checked_approval_id(entry.approval_id)
        if approval_id in entries:
            msg = f"consumed.json has duplicate approval_id {approval_id!r}"
            raise ValueError(msg)
        _parse_timestamp(entry.consumed_at)
        entries[approval_id] = entry
    return entries


def _live_consumed(
    entries: Mapping[str, _ConsumedEntry],
    approvals_by_id: Mapping[str, ThreatModelApproval],
    moment: datetime,
    *,
    keep: frozenset[str] = frozenset(),
) -> dict[str, _ConsumedEntry]:
    """Entries whose approval could still verify; the rest cannot be replayed and are reclaimable.

    An approval whose file is gone or whose ``expires_at`` has passed fails verification on its own,
    so dropping its consumed entry never lapses replay protection. ``keep`` pins entries being written.
    """
    return {
        approval_id: entry
        for approval_id, entry in entries.items()
        if approval_id in keep
        or (approval_id in approvals_by_id and moment < _parse_timestamp(approvals_by_id[approval_id].expires_at))
    }


def _write_consumed(
    approvals_dir: Path,
    entries: Mapping[str, _ConsumedEntry],
    *,
    approvals_by_id: Mapping[str, ThreatModelApproval],
    moment: datetime,
    keep: frozenset[str] = frozenset(),
) -> int:
    """Drop reclaimable entries, then enforce the cap and write compactly; return the number dropped."""
    live = _live_consumed(entries, approvals_by_id, moment, keep=keep)
    document = {
        "schema": CONSUMED_SCHEMA,
        "consumed": [live[key].model_dump() for key in sorted(live)],
    }
    raw = json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n"
    if len(raw) > _MAX_APPROVAL_BYTES:
        msg = f"consumed.json would exceed {_MAX_APPROVAL_BYTES} bytes with {len(live)} live entries"
        raise ValueError(msg)
    _write_atomic_private(approvals_dir, CONSUMED_FILENAME, raw)
    return len(entries) - len(live)


def _approval_names(approvals_dir: Path) -> list[str]:
    try:
        dir_fd = _open_dir_nofollow(approvals_dir)
    except FileNotFoundError:
        return []
    except OSError as exc:
        raise _unsafe(Path(approvals_dir), exc) from exc
    try:
        names = os.listdir(dir_fd)
    finally:
        os.close(dir_fd)
    return sorted(name for name in names if name.endswith(".json") and name != CONSUMED_FILENAME)


def _read_approval_file(approvals_dir: Path, name: str) -> ThreatModelApproval:
    path = Path(approvals_dir) / name
    try:
        approval = parse_threat_model_approval_bytes(_read_regular_bytes(path, max_bytes=_MAX_APPROVAL_BYTES))
    except ValidationError as exc:
        msg = f"corrupt threat-model approval {path}"
        raise ValueError(msg) from exc
    if f"{_checked_approval_id(approval.approval_id)}.json" != name:
        msg = f"approval file {name} does not match approval_id {approval.approval_id}"
        raise ValueError(msg)
    return approval


def read_threat_model_approvals(
    approvals_dir: Path,
) -> tuple[tuple[ThreatModelApproval, ...], frozenset[str]]:
    """Return ``(approvals, consumed_ids)``; any unsafe or corrupt file raises ``ValueError``."""
    approvals = tuple(_read_approval_file(approvals_dir, name) for name in _approval_names(approvals_dir))
    return approvals, frozenset(_read_consumed(approvals_dir))


def _is_active(approval: ThreatModelApproval, consumed_ids: frozenset[str], moment: datetime) -> bool:
    return approval.approval_id not in consumed_ids and moment < _parse_timestamp(approval.expires_at)


def _prune_locked(
    approvals_dir: Path, *, now: datetime | None = None, retention_days: int = RETENTION_DAYS
) -> dict[str, int]:
    """Reclaim stale records; the caller must hold ``approval_lock(approvals_dir)``."""
    if isinstance(retention_days, bool) or not isinstance(retention_days, int) or retention_days < 1:
        msg = "retention_days must be a positive integer"
        raise ValueError(msg)
    moment = _utc(now)
    retention = timedelta(days=retention_days)
    approvals, _ = read_threat_model_approvals(approvals_dir)
    consumed = _read_consumed(approvals_dir)
    stale_consumed = {
        approval_id
        for approval_id, entry in consumed.items()
        if _parse_timestamp(entry.consumed_at) + retention <= moment
    }
    doomed = {
        approval.approval_id
        for approval in approvals
        if _parse_timestamp(approval.expires_at) + retention <= moment or approval.approval_id in stale_consumed
    }
    removed = 0
    dir_fd = _open_dir_nofollow(approvals_dir)
    try:
        for name in os.listdir(dir_fd):
            if name.startswith(_TEMP_PREFIX) or name.removesuffix(".json") in doomed:
                # Writers hold the lock, so any temp file here is a crash orphan.
                os.unlink(name, dir_fd=dir_fd)
                removed += 1
        if removed:
            _fsync_dir(dir_fd)
    finally:
        os.close(dir_fd)
    # A consumed entry is dropped only once its approval can no longer verify (file deleted above,
    # gone, or expired), so replay protection never lapses.
    survivors = {approval.approval_id: approval for approval in approvals if approval.approval_id not in doomed}
    pruned_consumed = 0
    if len(_live_consumed(consumed, survivors, moment)) != len(consumed):
        pruned_consumed = _write_consumed(approvals_dir, consumed, approvals_by_id=survivors, moment=moment)
    remaining = sum(1 for approval in survivors.values() if _is_active(approval, frozenset(consumed), moment))
    return {"removed_files": removed, "pruned_consumed": pruned_consumed, "remaining_active": remaining}


def prune_threat_model_approvals(
    approvals_dir: Path, *, now: datetime | None = None, retention_days: int = RETENTION_DAYS
) -> dict[str, int]:
    """Remove approvals expired or consumed more than ``retention_days`` ago, under the lock."""
    with approval_lock(approvals_dir):
        return _prune_locked(approvals_dir, now=now, retention_days=retention_days)


def _active_count(approvals_dir: Path, moment: datetime) -> int:
    approvals, consumed_ids = read_threat_model_approvals(approvals_dir)
    return sum(1 for approval in approvals if _is_active(approval, consumed_ids, moment))


def _require_capacity(approvals_dir: Path, moment: datetime) -> None:
    _prune_locked(approvals_dir, now=moment)
    if (active := _active_count(approvals_dir, moment)) >= MAX_ACTIVE_APPROVALS:
        msg = f"refusing grant: {active} active approvals reached the cap of {MAX_ACTIVE_APPROVALS}"
        raise ValueError(msg)


# --- Grant ------------------------------------------------------------------------------


def _positive_decision_id(value: object) -> int:
    if isinstance(value, Mapping):
        data = value.get("data") if value.get("ok") is True else None
        decision = data.get("decision") if isinstance(data, Mapping) else None
        value = decision.get("id") if isinstance(decision, Mapping) else None
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        msg = "refusing grant: no positive audit decision_id was obtained"
        raise ValueError(msg)
    return value


def _handoff_record_decision(*, decision: str, rationale: str) -> object:
    try:
        from workbay_handoff_mcp.decisions import record_decision
    except ImportError as exc:
        msg = "refusing grant: workbay_handoff_mcp is unavailable to record the audit decision"
        raise ValueError(msg) from exc
    return record_decision(session="threat-model-approval", decision=decision, rationale=rationale)


def _binding(
    repo: Path,
    *,
    integration_ref: str,
    candidate_ref: str,
    use_merge_tree: bool,
    supplied: Mapping[str, str | None],
) -> dict[str, str | None]:
    keys = ("integration_tip_sha", "base_registry_sha256", "candidate_registry_sha256")
    if all(supplied[key] is not None for key in keys):
        return dict(supplied)
    computed = compute_binding_from_git(
        repo, integration_ref=integration_ref, candidate_ref=candidate_ref, use_merge_tree=use_merge_tree
    )
    for key, value in supplied.items():
        if value is not None and value != computed[key]:
            msg = f"refusing grant: supplied {key} does not match the git binding"
            raise ValueError(msg)
    return {key: computed[key] for key in supplied}


def _serialized_approval(record: Mapping[str, object]) -> tuple[ThreatModelApproval, bytes]:
    """Validate ``record`` and serialize it, refusing anything a reader would reject as oversized."""
    try:
        approval = ThreatModelApproval.model_validate(record)
    except ValidationError as exc:
        msg = f"refusing grant: invalid approval record: {exc}"
        raise ValueError(msg) from exc
    raw = json.dumps(approval.model_dump(by_alias=True), sort_keys=True, indent=2).encode("utf-8") + b"\n"
    if len(raw) > _MAX_APPROVAL_BYTES:
        msg = f"refusing grant: approval record is {len(raw)} bytes, over the {_MAX_APPROVAL_BYTES}-byte cap"
        raise ValueError(msg)
    return approval, raw


def grant_threat_model_approval(
    repo: Path,
    *,
    subject_branch: str,
    integration_ref: str,
    candidate_ref: str | None = None,
    reason: str,
    approved_by: str | None = None,
    ttl_days: int = DEFAULT_TTL_DAYS,
    record_decision_fn: Callable[..., object] | None = None,
    base_registry_sha256: str | None = None,
    candidate_registry_sha256: str | None = None,
    governance_diff_sha256: str | None = None,
    integration_tip_sha: str | None = None,
    use_merge_tree: bool = True,
    now: datetime | None = None,
) -> ThreatModelApproval:
    """Write one single-use approval bound to the exact merge of ``candidate_ref`` into ``integration_ref``.

    When ``integration_tip_sha``, ``base_registry_sha256``, and ``candidate_registry_sha256`` are all
    supplied the binding is taken as given; otherwise it is computed from git and every supplied
    value must match it.

    Canon v0.31.1 [SECD-04] Dual control / [RLSE-29] Classify changes and carry evidence: every
    grant records its own audit decision (``record_decision_fn``, default: the handoff decision
    recorder) naming the minted ``approval_id``; a caller cannot supply an unverified ID.
    """
    repo = Path(repo)
    if isinstance(ttl_days, bool) or not isinstance(ttl_days, int) or not 1 <= ttl_days <= MAX_APPROVAL_TTL_DAYS:
        msg = f"ttl_days must be between 1 and {MAX_APPROVAL_TTL_DAYS}"
        raise ValueError(msg)
    if not isinstance(reason, str) or not reason.strip():
        msg = "reason must be non-blank"
        raise ValueError(msg)
    subject = _checked_ref(subject_branch, "subject_branch").strip()
    moment = _utc(now).replace(microsecond=0)
    binding = _binding(
        repo,
        integration_ref=integration_ref,
        candidate_ref=candidate_ref or subject,
        use_merge_tree=use_merge_tree,
        supplied={
            "integration_tip_sha": integration_tip_sha,
            "base_registry_sha256": base_registry_sha256,
            "candidate_registry_sha256": candidate_registry_sha256,
            "governance_diff_sha256": governance_diff_sha256,
        },
    )
    approvals_dir = approvals_dir_for_repo(repo)
    approval_id = uuid.uuid4().hex
    record = {
        "schema": THREAT_MODEL_APPROVAL_SCHEMA,
        "approval_id": approval_id,
        "repo_common_dir_sha256": repo_common_dir_sha256(repo),
        "subject_branch": subject,
        **binding,
        "reason": reason.strip(),
        "approved_by": (approved_by or pwd.getpwuid(os.getuid()).pw_name).strip(),
        "created_at": moment.isoformat(),
        "expires_at": (moment + timedelta(days=ttl_days)).isoformat(),
    }
    # Pre-flight size and cap so a refused grant never leaves an orphan audit decision; the
    # placeholder is the widest decision_id, so the real record can only be smaller.
    _serialized_approval({**record, "decision_id": _PLACEHOLDER_DECISION_ID})
    with approval_lock(approvals_dir):
        _require_capacity(approvals_dir, moment)
    recorder = record_decision_fn or _handoff_record_decision
    decision_id = recorder(
        decision=f"Threat-model approval {approval_id} for {subject} at {binding['integration_tip_sha']}",
        rationale=json.dumps({key: record[key] for key in sorted(record) if key != "schema"}, sort_keys=True),
    )
    approval, raw = _serialized_approval({**record, "decision_id": _positive_decision_id(decision_id)})
    with approval_lock(approvals_dir):
        _require_capacity(approvals_dir, moment)
        _write_atomic_private(approvals_dir, f"{approval_id}.json", raw, max_bytes=_MAX_APPROVAL_BYTES)
    return approval


# --- Consume ----------------------------------------------------------------------------


def consume_threat_model_approval_locked(
    approvals_dir: Path,
    approval_id: str,
    *,
    landed_tip_sha: str,
    merge_sha: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Mark ``approval_id`` consumed; the caller must already hold ``approval_lock(approvals_dir)``.

    Canon v0.31.1 [CON-11] Atomicity violation (check-then-act): the replay check and the write
    happen under the one lock. Reclamation runs *before* the write, so any error it raises means
    nothing was consumed; once ``consumed.json`` is written nothing else can fail the call.
    """
    approval_id = _checked_approval_id(approval_id)
    moment = _utc(now).replace(microsecond=0)
    entry = _ConsumedEntry(
        approval_id=approval_id,
        landed_tip_sha=_COMMIT_SHA.validate_python(landed_tip_sha),
        merge_sha=_COMMIT_SHA.validate_python(merge_sha),
        consumed_at=moment.isoformat(),
    )
    approval = _read_approval_file(approvals_dir, f"{approval_id}.json")
    # Check replay before reclaiming so the prune can never erase the evidence being checked.
    if approval.approval_id in _read_consumed(approvals_dir):
        msg = f"refusing replay: approval {approval_id} is already consumed"
        raise ValueError(msg)
    _prune_locked(approvals_dir, now=moment)
    approvals, _ = read_threat_model_approvals(approvals_dir)
    consumed = _read_consumed(approvals_dir)
    _write_consumed(
        approvals_dir,
        {**consumed, approval_id: entry},
        approvals_by_id={item.approval_id: item for item in approvals},
        moment=moment,
        keep=frozenset({approval_id}),
    )
    return entry.model_dump()


def consume_threat_model_approval(
    approvals_dir: Path,
    approval_id: str,
    *,
    landed_tip_sha: str,
    merge_sha: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Atomically record single-use consumption of ``approval_id`` under ``approval_lock``."""
    with approval_lock(approvals_dir):
        return consume_threat_model_approval_locked(
            approvals_dir, approval_id, landed_tip_sha=landed_tip_sha, merge_sha=merge_sha, now=now
        )


# --- CLI ----------------------------------------------------------------------------------


def _listing(approvals_dir: Path) -> dict[str, Any]:
    approvals, consumed_ids = read_threat_model_approvals(approvals_dir)
    moment = _utc(None)
    return {
        "approvals": [
            {
                **approval.model_dump(by_alias=True),
                "consumed": approval.approval_id in consumed_ids,
                "active": _is_active(approval, consumed_ids, moment),
            }
            for approval in approvals
        ],
        "consumed_ids": sorted(consumed_ids),
    }


def _emit(payload: object) -> None:
    sys.stdout.write(json.dumps(payload, sort_keys=True) + "\n")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    grant = commands.add_parser("grant", help="grant one approval (requires a TTY on stdin)")
    listing = commands.add_parser("list", help="list approvals and consumed IDs")
    consume = commands.add_parser("consume", help="record single-use consumption")
    prune = commands.add_parser("prune", help="reclaim stale approvals")
    for command in (grant, listing, consume, prune):
        command.add_argument("--repo", type=Path, default=Path.cwd())
    grant.add_argument("--subject", required=True)
    grant.add_argument("--integration-ref", required=True)
    grant.add_argument("--candidate-ref")
    grant.add_argument("--reason", required=True)
    grant.add_argument("--ttl-days", type=int, default=DEFAULT_TTL_DAYS)
    grant.add_argument("--no-merge-tree", action="store_true")
    consume.add_argument("--approval-id", required=True)
    consume.add_argument("--landed-tip-sha", required=True)
    consume.add_argument("--merge-sha", required=True)
    prune.add_argument("--retention-days", type=int, default=RETENTION_DAYS)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        if args.command == "grant":
            # Canon v0.31.1 [SECD-04] Dual control for high impact: an operator must be present.
            if not sys.stdin.isatty():
                _emit({"status": "refused", "error": "operator approval requires a TTY on stdin"})
                return 2
            approval = grant_threat_model_approval(
                args.repo,
                subject_branch=args.subject,
                integration_ref=args.integration_ref,
                candidate_ref=args.candidate_ref,
                reason=args.reason,
                ttl_days=args.ttl_days,
                use_merge_tree=not args.no_merge_tree,
            )
            _emit(approval.model_dump(by_alias=True))
            return 0
        approvals_dir = approvals_dir_for_repo(args.repo)
        if args.command == "list":
            _emit(_listing(approvals_dir))
        elif args.command == "consume":
            _emit(
                consume_threat_model_approval(
                    approvals_dir,
                    args.approval_id,
                    landed_tip_sha=args.landed_tip_sha,
                    merge_sha=args.merge_sha,
                )
            )
        else:
            _emit(prune_threat_model_approvals(approvals_dir, retention_days=args.retention_days))
    except (OSError, ValueError, ValidationError) as exc:
        _emit({"status": "refused", "error": str(exc)})
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
