"""Consistent WorkBay state snapshot, verification, and restore.

Captures a consistent copy of a WorkBay repository's state (SQLite handoff
database via SQLite's online backup API from a read-only connection, complete
Git bundle of all refs, and auxiliary state trees under ``.git/workbay``,
``config/lane-orchestration``, and ``<state-dir>/remote-jobs``), verifies a
snapshot without mutating it, and restores it cleanly into a target directory.

All large file copies and SHA-256 digests stream in fixed-size chunks so
multi-gigabyte state transfers keep memory usage bounded.

Scope boundary — NOT covered by this module:
- Uncommitted work in lane worktrees (only committed Git refs/objects and the
  explicitly listed state trees are transferred).
- Committed files outside the state folders, and the history, belong to the
  repository like in every clone; this tool does not filter commits.
- Stopping active writers before cutover.
- Moving or writing the state owner mark (restoring never creates an owner mark).
- Backup scheduling or transporting snapshots between machines.

Canon controls enforced:
- DATA-19: Table row counts come from the copied database and ref maps come
  from the created bundle, never from a separate scan of the live source.
- DATA-16: Written files and directories are fsynced before manifest commit
  and atomic rename.
- RES-19: Staging uses unique sibling temp directories removed on failure;
  leftover temp directories from killed runs neither look like snapshots nor
  block subsequent runs.
- RES-02: Every Git subprocess and SQLite connection uses a bounded timeout.
- SECD-05: Snapshots are owner-only (0700/0600 regardless of umask), exclude
  credential files and ``threat_model_approvals``, refuse symlinks/special
  files/unsafe paths, and refuse to restore unverified snapshots.
"""

from __future__ import annotations

import argparse
import contextvars
import errno
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import urllib.parse
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, NamedTuple, NoReturn

SCHEMA_VERSION: Final[str] = "workbay-state-snapshot/1"

ERROR_CODES: Final[frozenset[str]] = frozenset(
    {
        "target_exists",
        "target_in_snapshot",
        "target_not_empty",
        "db_missing",
        "db_invalid",
        "db_busy",
        "git_failed",
        "no_space",
        "file_unstable",
        "source_changing",
        "worktree_commit_unreferenced",
        "snapshot_invalid",
        "restore_differs",
        "io_failed",
        "manifest_missing",
        "manifest_invalid",
        "path_unsafe",
        "file_missing",
        "file_changed",
        "file_extra",
        "bundle_invalid",
    }
)

VERIFY_PROBLEM_CODES: Final[frozenset[str]] = frozenset(
    {
        "manifest_missing",
        "manifest_invalid",
        "path_unsafe",
        "file_missing",
        "file_changed",
        "file_extra",
        "db_invalid",
        "bundle_invalid",
    }
)

SKIP_REASONS: Final[frozenset[str]] = frozenset(
    {
        "symlink",
        "not_a_regular_file",
        "credential_file",
        "operator_only",
        "vanished",
    }
)

DEFAULT_GIT_TIMEOUT_SECONDS: Final[float] = 300.0
DEFAULT_SQLITE_TIMEOUT_SECONDS: Final[float] = 30.0
DEFAULT_DB_TIMEOUT_SECONDS: Final[float] = 300.0
MAX_CONSISTENCY_ATTEMPTS: Final[int] = 5
MAX_MANIFEST_DEPTH: Final[int] = 32
STREAM_CHUNK_BYTES: Final[int] = 1024 * 1024
MAX_FILE_COPY_RETRIES: Final[int] = 3
MAX_MANIFEST_BYTES: Final[int] = 64 * 1024 * 1024
FREE_SPACE_NUMERATOR: Final[int] = 6  # 1.2x == 6 / 5
FREE_SPACE_DENOMINATOR: Final[int] = 5
_SQLITE_DONE: Final[int] = getattr(sqlite3, "SQLITE_DONE", 101)

_MANIFEST_NAME: Final[str] = "manifest.json"
_DB_REL: Final[str] = "db/handoff.db"
_DB_RECOVERY_NAMES: Final = ("handoff.db-journal", "handoff.db-wal", "handoff.db-shm")
_BUNDLE_REL: Final[str] = "git/repo.bundle"
_FILES_GIT_WORKBAY: Final[str] = "files/git-workbay"
_FILES_LANE_ORCHESTRATION: Final[str] = "files/lane-orchestration"
_FILES_REMOTE_JOBS: Final[str] = "files/remote-jobs"
_OPERATOR_ONLY_REL: Final[str] = "files/git-workbay/threat_model_approvals"
_ALLOWED_FILE_TREE_PREFIXES: Final[tuple[str, ...]] = (
    _FILES_GIT_WORKBAY,
    _FILES_LANE_ORCHESTRATION,
    _FILES_REMOTE_JOBS,
)

_OID_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")
_SHA256_RE: Final[re.Pattern[str]] = re.compile(r"^[0-9a-f]{64}$")
_MODE_RE: Final[re.Pattern[str]] = re.compile(r"^0[0-7]{3}$")
_VIRTUAL_TABLE_SQL_RE: Final[re.Pattern[str]] = re.compile(
    r"^(?:\s|--[^\n]*\n|/\*.*?\*/)*CREATE\s+VIRTUAL\s+TABLE\b",
    re.IGNORECASE | re.DOTALL,
)
_O_NOFOLLOW: Final[int] = getattr(os, "O_NOFOLLOW", 0)
_O_DIRECTORY: Final[int] = getattr(os, "O_DIRECTORY", 0)
_O_NONBLOCK: Final[int] = getattr(os, "O_NONBLOCK", 0)
_VERIFY_MANIFEST_CAPTURE: contextvars.ContextVar[list[dict[str, Any] | None] | None] = contextvars.ContextVar(
    "_VERIFY_MANIFEST_CAPTURE",
    default=None,
)


class _PathStat(NamedTuple):
    kind: str
    size: int
    mtime_ns: int
    ctime_ns: int
    ino: int
    dev: int
    mode: int


class _SourceState(NamedTuple):
    head_ref: str | None
    refs: dict[str, str]
    symrefs: dict[str, str]
    ref_files: dict[str, _PathStat]
    paths: dict[str, _PathStat]


class StateTransferError(Exception):
    """Typed failure for snapshot creation and restoration."""

    code: str
    detail: str

    def __init__(self, code: str, detail: str) -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}")


# ---------------------------------------------------------------------------
# Low-level filesystem, streaming, and error-mapping helpers
# ---------------------------------------------------------------------------


def _map_os_error(exc: OSError, context: str) -> StateTransferError:
    if exc.errno == errno.ENOSPC:
        return StateTransferError("no_space", f"{context}: {exc}")
    return StateTransferError("io_failed", f"{context}: {exc}")


def _atomic_rename(src: Path, dst: Path) -> None:
    """Single rename seam used to publish a completed staging directory."""
    os.rename(src, dst)


def _read_chunk(fd: int, size: int) -> bytes:
    """Read a single chunk from a file descriptor."""
    return os.read(fd, size)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        n = os.write(fd, view[written:])
        if n <= 0:
            raise OSError(errno.EIO, "short write returned zero bytes")
        written += n


def _fsync_file(path: Path) -> None:
    fd = os.open(os.fspath(path), os.O_RDONLY | _O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _raise_walk_error(exc: OSError) -> NoReturn:
    raise exc


def _fsync_dir(path: Path, *, nofollow: bool = False) -> None:
    flags = os.O_RDONLY | _O_DIRECTORY
    if nofollow:
        flags |= _O_NOFOLLOW
    fd = os.open(os.fspath(path), flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_dirs(dirs: list[Path]) -> None:
    for d in dirs:
        _fsync_dir(d)


def _fsync_tree(root: Path) -> None:
    """Fsync every regular file inside ``root``, then every directory bottom-up."""
    dirs: list[Path] = []
    for dirpath, _dirnames, filenames in os.walk(root, followlinks=False, onerror=_raise_walk_error):
        cur_dir = Path(dirpath)
        dirs.append(cur_dir)
        for fname in filenames:
            fpath = cur_dir / fname
            st = os.lstat(fpath)
            if stat.S_ISREG(st.st_mode):
                _fsync_file(fpath)
    for d in reversed(dirs):
        _fsync_dir(d, nofollow=True)


def _mkdir_parents_tracking(parent_dir: Path) -> tuple[list[Path], list[Path]]:
    """Create missing directories up to ``parent_dir``.

    Returns ``(created_bottom_up, dirs_to_sync_bottom_up)`` where
    ``dirs_to_sync_bottom_up`` contains every newly created directory from
    ``parent_dir`` upward followed by the first directory that existed before.
    """
    missing: list[Path] = []
    cur = parent_dir
    while not os.path.lexists(cur):
        missing.append(cur)
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    first_existing = cur
    if not first_existing.is_dir():
        raise StateTransferError("io_failed", f"parent path is not a directory: {first_existing}")

    created: list[Path] = []
    try:
        for d in reversed(missing):
            try:
                os.mkdir(d)
                created.append(d)
            except FileExistsError:
                if not d.is_dir():
                    raise StateTransferError("io_failed", f"parent path is not a directory: {d}") from None
    except BaseException:
        for d in reversed(created):
            try:
                os.rmdir(d)
            except OSError:
                pass
        raise

    created_bottom_up = list(reversed(created))
    dirs_to_sync = [*created_bottom_up, first_existing]
    return created_bottom_up, dirs_to_sync


def _cleanup_empty_dirs(dirs_bottom_up: list[Path]) -> None:
    for d in dirs_bottom_up:
        try:
            os.rmdir(d)
        except OSError:
            break


def _ensure_private_dir(path: Path, *, stop_at: Path) -> None:
    """Create ``path`` and intermediate dirs up to ``stop_at`` with mode 0o700."""
    to_create: list[Path] = []
    cur = path
    while cur != stop_at and not cur.exists():
        to_create.append(cur)
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    for d in reversed(to_create):
        os.mkdir(d, 0o700)
        os.chmod(d, 0o700)
    if path.exists():
        os.chmod(path, 0o700)


def _rmtree_safe(path: Path) -> None:
    """Best-effort recursive removal that handles read-only files/dirs."""

    def _onexc(func: Callable[..., Any], target: str, _exc: BaseException) -> None:
        try:
            parent = os.path.dirname(target)
            if parent:
                os.chmod(parent, 0o700)
            if os.path.isdir(target) and not os.path.islink(target):
                os.chmod(target, 0o700)
            else:
                os.chmod(target, 0o600)
            func(target)
        except OSError:
            pass

    if os.path.lexists(path):
        shutil.rmtree(path, onexc=_onexc)


def _hash_and_size_fd(fd: int) -> tuple[int, str]:
    hasher = hashlib.sha256()
    total = 0
    while True:
        chunk = _read_chunk(fd, STREAM_CHUNK_BYTES)
        if not chunk:
            break
        hasher.update(chunk)
        total += len(chunk)
    return total, hasher.hexdigest()


def _hash_and_size_path(path: Path) -> tuple[int, str]:
    fd = os.open(os.fspath(path), os.O_RDONLY | _O_NOFOLLOW)
    try:
        return _hash_and_size_fd(fd)
    finally:
        os.close(fd)


def _stream_copy_and_hash(src: Path, dst: Path, *, final_mode: int) -> tuple[int, str]:
    """Stream-copy ``src`` to ``dst``, fsync, and set ``final_mode``."""
    src_fd = os.open(os.fspath(src), os.O_RDONLY | _O_NOFOLLOW)
    try:
        dst_fd = os.open(
            os.fspath(dst),
            os.O_WRONLY | os.O_CREAT | os.O_TRUNC | _O_NOFOLLOW,
            0o600,
        )
        try:
            hasher = hashlib.sha256()
            total = 0
            while True:
                chunk = _read_chunk(src_fd, STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                _write_all(dst_fd, chunk)
                hasher.update(chunk)
                total += len(chunk)
            os.fsync(dst_fd)
        finally:
            os.close(dst_fd)
    finally:
        os.close(src_fd)
    os.chmod(dst, final_mode)
    return total, hasher.hexdigest()


def _is_credential_name(name: str) -> bool:
    lower = name.lower()
    return lower in ("env", ".env") or lower.startswith(".env.") or lower.endswith(".env")


def _is_operator_approval_name(name: str) -> bool:
    return name.lower() == "threat_model_approvals"


def _nearest_existing_dir(path: Path) -> Path:
    cur = Path(os.path.abspath(os.fspath(path)))
    while not cur.exists():
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    return cur


# ---------------------------------------------------------------------------
# Path safety validation
# ---------------------------------------------------------------------------


def _has_unsafe_path_syntax(rel: str) -> str | None:
    if not isinstance(rel, str) or not rel:
        return "empty path"
    if "\0" in rel:
        return "path contains NUL byte"
    if "\n" in rel or "\r" in rel:
        return "path contains line break"
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in rel):
        return "path contains control character"
    if any(0xD800 <= ord(ch) <= 0xDFFF for ch in rel):
        return "path contains non-UTF-8 bytes"
    if "\\" in rel:
        return "path contains backslash"
    if rel.startswith("/") or os.path.isabs(rel):
        return "absolute path is not allowed"
    if rel.endswith("/"):
        return "trailing slash is not allowed"
    parts = rel.split("/")
    for part in parts:
        if part in ("", ".", ".."):
            return f"unsafe path segment {part!r}"
    return None


def _validate_manifest_file_path(rel: str) -> str | None:
    syntax_err = _has_unsafe_path_syntax(rel)
    if syntax_err is not None:
        return syntax_err
    if rel in (_DB_REL, _BUNDLE_REL):
        return None
    for part in rel.split("/"):
        if _is_credential_name(part):
            return f"credential path segment is forbidden in snapshots: {part!r}"
        if _is_operator_approval_name(part):
            return "operator-only approval path is forbidden in snapshots"
    for prefix in _ALLOWED_FILE_TREE_PREFIXES:
        if rel.startswith(prefix + "/"):
            return None
    return f"path outside allowed snapshot roots: {rel!r}"


def _open_rel_nofollow(root_fd: int, rel: str) -> int:
    """Open a validated relative path component-by-component with O_NOFOLLOW."""
    parts = rel.split("/")
    cur_fd = root_fd
    opened_dirs: list[int] = []
    try:
        for part in parts[:-1]:
            next_fd = os.open(
                part,
                os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW,
                dir_fd=cur_fd,
            )
            opened_dirs.append(next_fd)
            cur_fd = next_fd
        return os.open(
            parts[-1],
            os.O_RDONLY | _O_NOFOLLOW | _O_NONBLOCK,
            dir_fd=cur_fd,
        )
    finally:
        for fd in reversed(opened_dirs):
            os.close(fd)


# ---------------------------------------------------------------------------
# Git subprocess and bundle helpers
# ---------------------------------------------------------------------------


def _git_env(*, ceiling_dir: Path | None = None) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(
        {
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_OPTIONAL_LOCKS": "0",
            "GIT_NO_LAZY_FETCH": "1",
            "GIT_NO_REPLACE_OBJECTS": "1",
            "LC_ALL": "C",
        }
    )
    if ceiling_dir is not None:
        env["GIT_CEILING_DIRECTORIES"] = os.path.abspath(os.fspath(ceiling_dir))
    return env


def _run_git(
    args: list[str],
    *,
    cwd: Path | None = None,
    input_bytes: bytes | None = None,
    timeout_s: float = DEFAULT_GIT_TIMEOUT_SECONDS,
    ceiling_dir: Path | None = None,
) -> subprocess.CompletedProcess[bytes]:
    if timeout_s <= 0:
        raise StateTransferError("git_failed", f"git timeout must be positive, got {timeout_s}")
    cmd = [
        "git",
        "-c",
        f"core.hooksPath={os.devnull}",
        "-c",
        "core.fsmonitor=false",
        *args,
    ]
    try:
        return subprocess.run(
            cmd,
            cwd=os.fspath(cwd) if cwd is not None else None,
            input=input_bytes,
            stdin=subprocess.DEVNULL if input_bytes is None else None,
            capture_output=True,
            env=_git_env(ceiling_dir=ceiling_dir),
            timeout=timeout_s,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise StateTransferError(
            "git_failed",
            f"git {' '.join(args[:3])} timed out after {timeout_s}s",
        ) from exc
    except OSError as exc:
        raise StateTransferError("git_failed", f"failed to invoke git: {exc}") from exc


def _git_stderr(proc: subprocess.CompletedProcess[bytes]) -> str:
    return proc.stderr.decode("utf-8", errors="replace").strip()


def _resolve_repo_dirs(repo: Path, *, timeout_s: float) -> tuple[Path, Path, Path]:
    """Return ``(toplevel, git_common_dir, git_dir)`` for ``repo``, or raise ``git_failed``."""
    abs_repo = os.path.abspath(os.fspath(repo))
    if not os.path.isdir(abs_repo):
        raise StateTransferError("git_failed", f"repository directory does not exist: {repo}")
    proc_top = _run_git(
        ["-C", abs_repo, "rev-parse", "--path-format=absolute", "--show-toplevel"],
        timeout_s=timeout_s,
    )
    if proc_top.returncode != 0:
        raise StateTransferError("git_failed", f"not a git repository ({repo}): {_git_stderr(proc_top)}")
    toplevel = Path(proc_top.stdout.decode("utf-8", errors="replace").strip()).resolve()
    if toplevel != Path(abs_repo).resolve():
        raise StateTransferError(
            "git_failed",
            f"repo path {repo} is not a git repository root (toplevel is {toplevel})",
        )
    proc_dirs = _run_git(
        ["-C", abs_repo, "rev-parse", "--path-format=absolute", "--git-common-dir", "--git-dir"],
        timeout_s=timeout_s,
    )
    if proc_dirs.returncode != 0:
        raise StateTransferError("git_failed", f"cannot resolve git common dir: {_git_stderr(proc_dirs)}")
    dir_lines = [
        line.strip() for line in proc_dirs.stdout.decode("utf-8", errors="replace").splitlines() if line.strip()
    ]
    if len(dir_lines) != 2:
        raise StateTransferError("git_failed", f"unexpected git dir resolution output: {dir_lines!r}")
    common_dir = Path(dir_lines[0])
    git_dir = Path(dir_lines[1])
    return toplevel, common_dir, git_dir


def _git_symbolic_ref_head(repo: Path, *, timeout_s: float) -> str | None:
    proc = _run_git(
        ["-C", os.fspath(repo), "symbolic-ref", "-q", "HEAD"],
        timeout_s=timeout_s,
    )
    if proc.returncode == 0:
        ref = proc.stdout.decode("utf-8", errors="replace").strip()
        return ref or None
    if proc.returncode == 1:
        return None
    raise StateTransferError("git_failed", f"git symbolic-ref HEAD failed: {_git_stderr(proc)}")


def _git_rev_parse_head(repo: Path, *, timeout_s: float) -> str:
    proc = _run_git(
        ["-C", os.fspath(repo), "rev-parse", "--verify", "HEAD"],
        timeout_s=timeout_s,
    )
    if proc.returncode != 0:
        raise StateTransferError("git_failed", f"git rev-parse HEAD failed: {_git_stderr(proc)}")
    sha = proc.stdout.decode("utf-8", errors="replace").strip()
    if not _OID_RE.fullmatch(sha):
        raise StateTransferError("git_failed", f"unexpected HEAD object id: {sha!r}")
    return sha


# Match show-ref --head, excluding the extra worktree HEADs included by --all.
_BUNDLE_REVISIONS = ("HEAD", "--glob=refs/*")


def _check_detached_worktrees(repo: Path, *, timeout_s: float) -> None:
    git = ["-C", os.fspath(repo)]
    listing = _run_git([*git, "worktree", "list", "--porcelain", "-z"], timeout_s=timeout_s)
    if listing.returncode != 0:
        raise StateTransferError("git_failed", f"git worktree list failed: {_git_stderr(listing)}")

    # Read Git's records even for prunable worktrees whose directories are gone.
    for record in listing.stdout.split(b"\0\0"):
        fields = dict(field.partition(b" ")[::2] for field in record.split(b"\0"))
        if b"detached" not in fields:
            continue
        path = os.fsdecode(fields.get(b"worktree", b""))
        oid = fields.get(b"HEAD", b"").decode("ascii", errors="replace")
        if not path or not _OID_RE.fullmatch(oid):
            raise StateTransferError("git_failed", "invalid detached worktree record")
        unique = _run_git(
            [*git, "rev-list", "-1", oid, "--not", *_BUNDLE_REVISIONS],
            timeout_s=timeout_s,
        )
        if unique.returncode != 0:
            raise StateTransferError("git_failed", f"git rev-list failed: {_git_stderr(unique)}")
        if unique.stdout:
            raise StateTransferError(
                "worktree_commit_unreferenced",
                f"Detached worktree {path} has unreferenced commit {oid}. Create a branch at {oid} and retry.",
            )


def _parse_ref_lines(output: bytes) -> dict[str, str]:
    refs: dict[str, str] = {}
    for raw_line in output.splitlines():
        line = raw_line.decode("utf-8", errors="strict").strip()
        if not line:
            continue
        parts = line.split(" ", 1)
        if len(parts) != 2:
            raise ValueError(f"malformed ref line: {line!r}")
        oid, ref_name = parts[0], parts[1]
        if not _OID_RE.fullmatch(oid) or not ref_name:
            raise ValueError(f"invalid ref entry: {line!r}")
        if ref_name in refs:
            raise ValueError(f"duplicate ref in listing: {ref_name!r}")
        refs[ref_name] = oid
    return dict(sorted(refs.items()))


def _git_show_refs_with_head(repo: Path, *, timeout_s: float) -> dict[str, str]:
    proc = _run_git(
        ["-C", os.fspath(repo), "show-ref", "--head"],
        timeout_s=timeout_s,
    )
    if proc.returncode != 0:
        raise StateTransferError("git_failed", f"git show-ref --head failed: {_git_stderr(proc)}")
    try:
        return _parse_ref_lines(proc.stdout)
    except (UnicodeDecodeError, ValueError) as exc:
        raise StateTransferError("git_failed", f"failed to parse git show-ref output: {exc}") from exc


def _git_symrefs(repo: Path, *, timeout_s: float) -> dict[str, str]:
    """Return a sorted map of every symbolic ref under ``refs/`` (excluding ``HEAD``) to its target."""
    proc = _run_git(
        ["-C", os.fspath(repo), "for-each-ref", "--format=%(refname)%00%(symref)"],
        timeout_s=timeout_s,
    )
    if proc.returncode != 0:
        raise StateTransferError("git_failed", f"git for-each-ref failed: {_git_stderr(proc)}")
    symrefs: dict[str, str] = {}
    for raw_line in proc.stdout.splitlines():
        if not raw_line:
            continue
        try:
            line = raw_line.decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            raise StateTransferError("git_failed", f"failed to decode git for-each-ref output: {exc}") from exc
        parts = line.split("\0")
        if len(parts) != 2:
            raise StateTransferError("git_failed", f"malformed git for-each-ref line: {line!r}")
        ref_name, target = parts
        if not target or ref_name == "HEAD":
            continue
        if not ref_name.startswith("refs/") or not target.startswith("refs/"):
            raise StateTransferError(
                "git_failed",
                f"unexpected symbolic ref entry: {ref_name!r} -> {target!r}",
            )
        symrefs[ref_name] = target
    return dict(sorted(symrefs.items()))


def _bundle_list_heads(
    bundle_path: Path,
    *,
    timeout_s: float,
    ceiling_dir: Path | None = None,
) -> dict[str, str]:
    abs_bundle = os.path.abspath(os.fspath(bundle_path))
    proc = _run_git(
        ["bundle", "list-heads", abs_bundle],
        cwd=bundle_path.parent,
        timeout_s=timeout_s,
        ceiling_dir=ceiling_dir,
    )
    if proc.returncode != 0:
        raise StateTransferError("git_failed", f"git bundle list-heads failed: {_git_stderr(proc)}")
    try:
        return _parse_ref_lines(proc.stdout)
    except (UnicodeDecodeError, ValueError) as exc:
        raise StateTransferError("git_failed", f"failed to parse bundle refs: {exc}") from exc


def _inspect_bundle_pack(bundle_path: Path) -> tuple[str, str | None]:
    """Stream-verify a bundle's header and packfile trailer checksum.

    Returns ``(object_format, error_detail_or_none)``.
    """
    object_format = "sha1"
    fd = os.open(os.fspath(bundle_path), os.O_RDONLY | _O_NOFOLLOW)
    try:
        with os.fdopen(fd, "rb", closefd=False) as fp:
            header = fp.readline(1024)
            if header not in (b"# v2 git bundle\n", b"# v3 git bundle\n"):
                return object_format, f"unrecognized bundle header: {header!r}"
            while True:
                line = fp.readline(4096)
                if not line:
                    return object_format, "truncated bundle header before pack data"
                if line == b"\n":
                    break
                if not line.endswith(b"\n"):
                    return object_format, "overlong bundle header line"
                if line.startswith(b"@object-format="):
                    fmt = line[len(b"@object-format=") :].strip().decode("ascii", errors="replace")
                    if fmt in ("sha1", "sha256"):
                        object_format = fmt
                    else:
                        return object_format, f"unsupported bundle object format: {fmt!r}"
                elif line.startswith(b"-"):
                    return object_format, "bundle has prerequisites (not a complete bundle)"

            digest_len = 32 if object_format == "sha256" else 20
            hasher = hashlib.sha256() if object_format == "sha256" else hashlib.sha1()
            prefix = fp.read(4)
            if prefix != b"PACK":
                return object_format, "bundle pack payload missing PACK signature"

            tail = prefix
            while True:
                chunk = fp.read(STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                combined = tail + chunk
                if len(combined) > digest_len:
                    hasher.update(combined[:-digest_len])
                    tail = combined[-digest_len:]
                else:
                    tail = combined

            if len(tail) != digest_len:
                return object_format, "bundle pack payload shorter than checksum trailer"
            if hasher.digest() != tail:
                return object_format, "bundle packfile checksum mismatch"
            return object_format, None
    except OSError as exc:
        return object_format, f"unable to read bundle: {exc}"
    finally:
        os.close(fd)


# ---------------------------------------------------------------------------
# SQLite helpers (URI-safe, read-only online backup, immutable verification)
# ---------------------------------------------------------------------------


def _resolve_parent(path: Path | str) -> Path:
    """Resolve linked parents before '..', preserving the leaf for no-follow checks."""
    leaf = Path(path)
    if leaf.name == "..":
        return Path(os.path.realpath(leaf))
    return Path(os.path.realpath(leaf.parent)) / leaf.name


def _sqlite_uri(path: Path, *, immutable: bool = False) -> str:
    """Build a SQLite URI safely encoding spaces, ``%``, ``?``, and ``#``."""
    absolute = _resolve_parent(path) if ".." in path.parts else path.absolute()
    encoded = urllib.parse.quote(os.fspath(absolute), safe="/")
    query = "mode=ro&immutable=1" if immutable else "mode=ro"
    return f"file:{encoded}?{query}"


def _quote_sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _is_virtual_table_sql(sql: str | None) -> bool:
    return bool(sql and _VIRTUAL_TABLE_SQL_RE.match(sql))


def _backup_database(
    src_db: Path,
    dst_db: Path,
    *,
    timeout_s: float = DEFAULT_DB_TIMEOUT_SECONDS,
) -> None:
    """Copy ``src_db`` to ``dst_db`` using SQLite's online backup API from a RO connection."""
    if not math.isfinite(timeout_s) or timeout_s <= 0:
        raise StateTransferError("db_busy", f"db_timeout must be a positive finite number, got {timeout_s!r}")

    src_uri = _sqlite_uri(src_db, immutable=False)
    try:
        init_fd = os.open(
            os.fspath(dst_db),
            os.O_RDWR | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
            0o600,
        )
        os.close(init_fd)
    except OSError as exc:
        raise _map_os_error(exc, f"cannot create snapshot database {dst_db}") from exc

    deadline = time.monotonic() + timeout_s
    src_connect_timeout = min(timeout_s, 0.05)
    dst_connect_timeout = min(timeout_s, DEFAULT_SQLITE_TIMEOUT_SECONDS)
    sleep_s = min(0.05, max(0.005, timeout_s / 10.0))

    def _backup_progress(status: int, _remaining: int, _total: int) -> None:
        if status != _SQLITE_DONE and time.monotonic() >= deadline:
            raise StateTransferError(
                "db_busy",
                f"source database remained locked past db_timeout ({timeout_s}s)",
            )

    src_conn: sqlite3.Connection | None = None
    dst_conn: sqlite3.Connection | None = None
    try:
        src_conn = sqlite3.connect(src_uri, uri=True, timeout=src_connect_timeout)
        src_conn.execute("PRAGMA query_only = ON")
        dst_conn = sqlite3.connect(os.fspath(dst_db), timeout=dst_connect_timeout)
        src_conn.backup(dst_conn, pages=-1, progress=_backup_progress, sleep=sleep_s)
        src_conn.close()
        src_conn = None

        # Ensure the copy is a single self-contained file without WAL headers or sidecars.
        dst_conn.execute("PRAGMA journal_mode = DELETE")
        qc_rows = dst_conn.execute("PRAGMA quick_check").fetchall()
        if qc_rows != [("ok",)]:
            raise StateTransferError("db_invalid", f"copied database failed quick_check: {qc_rows!r}")
        dst_conn.close()
        dst_conn = None
    except StateTransferError:
        raise
    except sqlite3.DatabaseError as exc:
        msg = str(exc).lower()
        if "disk full" in msg or "database or disk is full" in msg:
            raise StateTransferError("no_space", f"sqlite backup out of space: {exc}") from exc
        if "locked" in msg or "busy" in msg:
            raise StateTransferError("db_busy", f"sqlite backup timed out while database locked: {exc}") from exc
        raise StateTransferError("db_invalid", f"sqlite backup failed: {exc}") from exc
    except OSError as exc:
        raise _map_os_error(exc, "sqlite backup I/O failure") from exc
    finally:
        if src_conn is not None:
            try:
                src_conn.close()
            except sqlite3.Error:
                pass
        if dst_conn is not None:
            try:
                dst_conn.close()
            except sqlite3.Error:
                pass

    # Confirm no -wal or -shm files sit beside the snapshot copy.
    for suffix in ("-wal", "-shm"):
        sidecar = Path(f"{dst_db}{suffix}")
        if os.path.lexists(sidecar):
            raise StateTransferError("db_invalid", f"unexpected SQLite sidecar created in snapshot: {sidecar.name}")

    try:
        os.chmod(dst_db, 0o600)
        _fsync_file(dst_db)
    except OSError as exc:
        raise _map_os_error(exc, f"cannot flush snapshot database {dst_db}") from exc


def _count_tables_in_db(
    db_path: Path,
    *,
    immutable: bool = True,
    timeout_s: float = DEFAULT_SQLITE_TIMEOUT_SECONDS,
) -> dict[str, int]:
    """Run ``PRAGMA quick_check`` and count rows of every non-virtual table."""
    st = os.lstat(db_path)
    if not stat.S_ISREG(st.st_mode) or st.st_size == 0:
        raise sqlite3.DatabaseError("database file is empty or not a regular file")

    uri = _sqlite_uri(db_path, immutable=immutable)
    conn = sqlite3.connect(uri, uri=True, timeout=timeout_s)
    try:
        qc_rows = conn.execute("PRAGMA quick_check").fetchall()
        if qc_rows != [("ok",)]:
            raise sqlite3.DatabaseError(f"PRAGMA quick_check returned {qc_rows!r}")

        virtual_tables: set[str] = set()
        for row in conn.execute("PRAGMA table_list").fetchall():
            if len(row) >= 3 and row[0] == "main" and row[2] == "virtual":
                virtual_tables.add(str(row[1]))

        tables: dict[str, int] = {}
        rows = conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        for name_obj, sql_obj in rows:
            name = str(name_obj)
            sql = str(sql_obj) if sql_obj is not None else None
            if name in virtual_tables or _is_virtual_table_sql(sql):
                continue
            quoted = _quote_sql_ident(name)
            count_row = conn.execute(f"SELECT COUNT(*) FROM {quoted}").fetchone()
            tables[name] = int(count_row[0]) if count_row is not None else 0
        return tables
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Space estimation & tree copying
# ---------------------------------------------------------------------------


def _sum_dir_bytes(
    root: Path,
    *,
    skip_approvals: bool = False,
    skip_credentials: bool = False,
) -> int:
    """Estimate regular-file bytes under ``root`` without following symlinks."""
    try:
        root_st = os.lstat(root)
    except FileNotFoundError:
        return 0
    except OSError as exc:
        raise _map_os_error(exc, f"cannot stat {root}") from exc
    if stat.S_ISLNK(root_st.st_mode) or not stat.S_ISDIR(root_st.st_mode):
        return 0

    total = 0

    def _walk(dir_path: Path, depth: int) -> None:
        nonlocal total
        try:
            with os.scandir(dir_path) as it:
                entries = list(it)
        except FileNotFoundError:
            return
        except OSError as exc:
            raise _map_os_error(exc, f"cannot scan {dir_path}") from exc
        for entry in entries:
            if skip_approvals and _is_operator_approval_name(entry.name):
                continue
            try:
                st = entry.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue
            if stat.S_ISLNK(st.st_mode):
                continue
            if skip_credentials and _is_credential_name(entry.name):
                continue
            if stat.S_ISDIR(st.st_mode):
                _walk(Path(entry.path), depth + 1)
            elif stat.S_ISREG(st.st_mode):
                total += st.st_size

    _walk(root, 0)
    return total


def _estimate_snapshot_bytes(
    db_path: Path,
    git_common_dir: Path,
    tree_sources: list[tuple[str, Path]],
) -> int:
    total = 0
    try:
        total += os.lstat(db_path).st_size
    except OSError as exc:
        raise _map_os_error(exc, f"cannot stat database {db_path}") from exc
    wal_path = Path(f"{db_path}-wal")
    try:
        wal_st = os.lstat(wal_path)
        if stat.S_ISREG(wal_st.st_mode):
            total += wal_st.st_size
    except FileNotFoundError:
        pass
    except OSError:
        pass

    total += _sum_dir_bytes(git_common_dir / "objects")
    for _snap_prefix, src_root in tree_sources:
        total += _sum_dir_bytes(
            src_root,
            skip_approvals=True,
            skip_credentials=True,
        )
    return total


def _copy_file_with_retries(
    parent_fd: int,
    name: str,
    dst_path: Path,
    snap_rel: str,
    *,
    stage_root: Path,
    max_retries: int = MAX_FILE_COPY_RETRIES,
) -> tuple[dict[str, Any] | None, dict[str, str] | None]:
    """Copy one regular file safely with change detection and up to ``max_retries`` retries.

    Returns ``(file_record, None)`` on success or ``(None, skipped_record)`` if
    the source vanished or changed file type during the attempt. Raises
    ``StateTransferError('file_unstable', ...)`` if the file keeps changing.
    """
    _ensure_private_dir(dst_path.parent, stop_at=stage_root)
    max_attempts = max_retries + 1

    for _attempt in range(max_attempts):
        try:
            src_fd = os.open(
                name,
                os.O_RDONLY | _O_NOFOLLOW | _O_NONBLOCK,
                dir_fd=parent_fd,
            )
        except FileNotFoundError:
            if os.path.lexists(dst_path):
                os.unlink(dst_path)
            return None, {"path": snap_rel, "reason": "vanished"}
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                if os.path.lexists(dst_path):
                    os.unlink(dst_path)
                return None, {"path": snap_rel, "reason": "symlink"}
            raise _map_os_error(exc, f"cannot open source file {snap_rel}") from exc

        try:
            st_before = os.fstat(src_fd)
            if not stat.S_ISREG(st_before.st_mode):
                if os.path.lexists(dst_path):
                    os.unlink(dst_path)
                return None, {"path": snap_rel, "reason": "not_a_regular_file"}

            dst_fd = os.open(
                os.fspath(dst_path),
                os.O_WRONLY | os.O_CREAT | os.O_TRUNC | _O_NOFOLLOW,
                0o600,
            )
            try:
                hasher = hashlib.sha256()
                bytes_copied = 0
                while True:
                    chunk = _read_chunk(src_fd, STREAM_CHUNK_BYTES)
                    if not chunk:
                        break
                    _write_all(dst_fd, chunk)
                    hasher.update(chunk)
                    bytes_copied += len(chunk)

                st_after_fd = os.fstat(src_fd)
                try:
                    st_after_path = os.lstat(name, dir_fd=parent_fd)
                except FileNotFoundError:
                    os.close(dst_fd)
                    dst_fd = -1
                    if os.path.lexists(dst_path):
                        os.unlink(dst_path)
                    return None, {"path": snap_rel, "reason": "vanished"}

                if stat.S_ISLNK(st_after_path.st_mode):
                    os.close(dst_fd)
                    dst_fd = -1
                    if os.path.lexists(dst_path):
                        os.unlink(dst_path)
                    return None, {"path": snap_rel, "reason": "symlink"}
                if not stat.S_ISREG(st_after_path.st_mode):
                    os.close(dst_fd)
                    dst_fd = -1
                    if os.path.lexists(dst_path):
                        os.unlink(dst_path)
                    return None, {"path": snap_rel, "reason": "not_a_regular_file"}

                changed = (
                    bytes_copied != st_before.st_size
                    or st_after_fd.st_size != st_before.st_size
                    or st_after_fd.st_mtime_ns != st_before.st_mtime_ns
                    or st_after_fd.st_ctime_ns != st_before.st_ctime_ns
                    or st_after_path.st_dev != st_before.st_dev
                    or st_after_path.st_ino != st_before.st_ino
                    or st_after_path.st_size != st_before.st_size
                    or st_after_path.st_mtime_ns != st_before.st_mtime_ns
                    or st_after_path.st_ctime_ns != st_before.st_ctime_ns
                )
                if not changed:
                    os.fsync(dst_fd)
                    os.close(dst_fd)
                    dst_fd = -1
                    os.chmod(dst_path, 0o600)
                    source_mode = stat.S_IMODE(st_before.st_mode) & 0o777
                    return (
                        {
                            "path": snap_rel,
                            "size": bytes_copied,
                            "sha256": hasher.hexdigest(),
                            "mode": f"{source_mode:04o}",
                        },
                        None,
                    )
            finally:
                if dst_fd >= 0:
                    os.close(dst_fd)
        except OSError as exc:
            raise _map_os_error(exc, f"error copying {snap_rel}") from exc
        finally:
            os.close(src_fd)

    if os.path.lexists(dst_path):
        try:
            os.unlink(dst_path)
        except OSError:
            pass
    raise StateTransferError(
        "file_unstable",
        f"source file changed during copy after {max_retries} retries: {snap_rel}",
    )


def _stat_to_path_stat(kind: str, st: os.stat_result) -> _PathStat:
    return _PathStat(
        kind=kind,
        size=st.st_size,
        mtime_ns=st.st_mtime_ns,
        ctime_ns=st.st_ctime_ns,
        ino=st.st_ino,
        dev=st.st_dev,
        mode=stat.S_IMODE(st.st_mode),
    )


def _open_tree_root_nofollow(
    base_dir: Path,
    rel_parts: tuple[str, ...],
) -> tuple[int | None, str | None, _PathStat | None]:
    """Open ``base_dir / rel_parts`` without following symlinks in ``rel_parts``.

    Returns ``(dir_fd_or_none, skip_reason_or_none, root_path_stat_or_none)``.
    When the tree root does not exist, returns ``(None, None, None)``.
    """
    try:
        cur_fd = os.open(os.fspath(base_dir), os.O_RDONLY | _O_DIRECTORY)
    except FileNotFoundError:
        return None, None, None
    except OSError as exc:
        if exc.errno == errno.ENOTDIR:
            return None, None, None
        raise _map_os_error(exc, f"cannot open base directory {base_dir}") from exc

    opened_fds: list[int] = [cur_fd]
    last_st: os.stat_result | None = None
    try:
        for idx, part in enumerate(rel_parts):
            try:
                st = os.lstat(part, dir_fd=cur_fd)
            except FileNotFoundError:
                return None, None, None
            except OSError as exc:
                raise _map_os_error(exc, f"cannot stat {base_dir / Path(*rel_parts[: idx + 1])}") from exc

            if stat.S_ISLNK(st.st_mode):
                return None, "symlink", _stat_to_path_stat("symlink", st)
            if not stat.S_ISDIR(st.st_mode):
                return None, "not_a_regular_file", _stat_to_path_stat("other", st)

            try:
                next_fd = os.open(part, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=cur_fd)
            except FileNotFoundError:
                return None, "vanished", None
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    return None, "symlink", _stat_to_path_stat("symlink", st)
                if exc.errno == errno.ENOTDIR:
                    return None, "not_a_regular_file", _stat_to_path_stat("other", st)
                raise _map_os_error(exc, f"cannot open directory {base_dir / Path(*rel_parts[: idx + 1])}") from exc

            opened_fds.append(next_fd)
            cur_fd = next_fd
            last_st = st

        leaf_fd = opened_fds.pop()
        if last_st is None:
            last_st = os.fstat(leaf_fd)
        return leaf_fd, None, _stat_to_path_stat("dir", last_st)
    finally:
        for fd in reversed(opened_fds):
            os.close(fd)


def _capture_git_ref_files(
    git_common_dir: Path,
    *,
    git_dir: Path | None = None,
) -> dict[str, _PathStat]:
    """Capture stat metadata for HEAD, packed-refs, refs/, and reftable/ without following symlinks."""
    ref_files: dict[str, _PathStat] = {}
    try:
        common_fd = os.open(os.fspath(git_common_dir), os.O_RDONLY | _O_DIRECTORY)
    except OSError as exc:
        raise _map_os_error(exc, f"cannot open git common dir {git_common_dir}") from exc

    def _kind_for_mode(st_mode: int) -> str:
        if stat.S_ISLNK(st_mode):
            return "symlink"
        if stat.S_ISREG(st_mode):
            return "reg"
        if stat.S_ISDIR(st_mode):
            return "dir"
        return "other"

    def _record_single(dir_fd: int, name: str, key: str) -> None:
        try:
            st = os.lstat(name, dir_fd=dir_fd)
        except FileNotFoundError:
            return
        except OSError as exc:
            raise _map_os_error(exc, f"cannot stat git ref file {key}") from exc
        ref_files[key] = _stat_to_path_stat(_kind_for_mode(st.st_mode), st)

    def _walk_ref_dir(parent_fd: int, dir_name: str, key_prefix: str) -> None:
        try:
            st = os.lstat(dir_name, dir_fd=parent_fd)
        except FileNotFoundError:
            return
        except OSError as exc:
            raise _map_os_error(exc, f"cannot stat git dir {key_prefix}") from exc
        kind = _kind_for_mode(st.st_mode)
        ref_files[key_prefix] = _stat_to_path_stat(kind, st)
        if kind != "dir":
            return
        try:
            dir_fd = os.open(dir_name, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=parent_fd)
        except FileNotFoundError:
            ref_files.pop(key_prefix, None)
            return
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                ref_files[key_prefix] = _stat_to_path_stat("symlink", st)
                return
            if exc.errno == errno.ENOTDIR:
                ref_files[key_prefix] = _stat_to_path_stat("other", st)
                return
            raise _map_os_error(exc, f"cannot open git dir {key_prefix}") from exc

        def _recurse(cur_fd: int, cur_prefix: str) -> None:
            try:
                names = sorted(os.listdir(cur_fd))
            except FileNotFoundError:
                return
            except OSError as exc:
                raise _map_os_error(exc, f"cannot list git dir {cur_prefix}") from exc
            for entry_name in names:
                entry_key = f"{cur_prefix}/{entry_name}"
                try:
                    est = os.lstat(entry_name, dir_fd=cur_fd)
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    raise _map_os_error(exc, f"cannot stat git ref entry {entry_key}") from exc
                entry_kind = _kind_for_mode(est.st_mode)
                ref_files[entry_key] = _stat_to_path_stat(entry_kind, est)
                if entry_kind != "dir":
                    continue
                try:
                    sub_fd = os.open(entry_name, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=cur_fd)
                except FileNotFoundError:
                    ref_files.pop(entry_key, None)
                    continue
                except OSError as exc:
                    if exc.errno == errno.ELOOP:
                        ref_files[entry_key] = _stat_to_path_stat("symlink", est)
                        continue
                    if exc.errno == errno.ENOTDIR:
                        ref_files[entry_key] = _stat_to_path_stat("other", est)
                        continue
                    raise _map_os_error(exc, f"cannot enter git ref dir {entry_key}") from exc
                try:
                    _recurse(sub_fd, entry_key)
                finally:
                    os.close(sub_fd)

        try:
            _recurse(dir_fd, key_prefix)
        finally:
            os.close(dir_fd)

    try:
        _record_single(common_fd, "HEAD", "HEAD")
        _record_single(common_fd, "packed-refs", "packed-refs")
        _walk_ref_dir(common_fd, "refs", "refs")
        _walk_ref_dir(common_fd, "reftable", "reftable")
    finally:
        os.close(common_fd)

    if git_dir is not None and git_dir.resolve() != git_common_dir.resolve():
        try:
            gd_fd = os.open(os.fspath(git_dir), os.O_RDONLY | _O_DIRECTORY)
        except OSError as exc:
            raise _map_os_error(exc, f"cannot open git dir {git_dir}") from exc
        try:
            _record_single(gd_fd, "HEAD", "worktree/HEAD")
        finally:
            os.close(gd_fd)

    return ref_files


def _capture_source_state(
    repo_root: Path,
    git_common_dir: Path,
    git_dir: Path,
    tree_specs: list[tuple[str, Path, tuple[str, ...]]],
    *,
    git_timeout: float,
) -> _SourceState:
    """Capture Git refs/symrefs/ref-file stats and lstat metadata for every path in the three trees."""
    head_ref = _git_symbolic_ref_head(repo_root, timeout_s=git_timeout)
    refs = _git_show_refs_with_head(repo_root, timeout_s=git_timeout)
    symrefs = _git_symrefs(repo_root, timeout_s=git_timeout)
    ref_files = _capture_git_ref_files(git_common_dir, git_dir=git_dir)
    paths: dict[str, _PathStat] = {}

    for snap_prefix, base_dir, root_parts in tree_specs:
        root_fd, _skip_reason, root_stat = _open_tree_root_nofollow(base_dir, root_parts)
        if root_stat is not None:
            paths[snap_prefix] = root_stat
        if root_fd is None:
            continue

        def _walk_state(dir_fd: int, rel_parts: tuple[str, ...]) -> None:
            try:
                names = sorted(os.listdir(dir_fd))
            except FileNotFoundError:
                return
            except OSError as exc:
                raise _map_os_error(exc, f"cannot list {snap_prefix}/{'/'.join(rel_parts)}") from exc

            for name in names:
                child_parts = (*rel_parts, name)
                snap_rel = f"{snap_prefix}/{'/'.join(child_parts)}"

                if _is_operator_approval_name(name):
                    try:
                        st = os.lstat(name, dir_fd=dir_fd)
                    except FileNotFoundError:
                        continue
                    except OSError as exc:
                        raise _map_os_error(exc, f"cannot stat {snap_rel}") from exc
                    paths[snap_rel] = _stat_to_path_stat("operator_only", st)
                    continue

                try:
                    st = os.lstat(name, dir_fd=dir_fd)
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    raise _map_os_error(exc, f"cannot stat {snap_rel}") from exc

                if stat.S_ISLNK(st.st_mode):
                    paths[snap_rel] = _stat_to_path_stat("symlink", st)
                    continue

                if _is_credential_name(name):
                    paths[snap_rel] = _stat_to_path_stat("credential_file", st)
                    continue

                if stat.S_ISDIR(st.st_mode):
                    paths[snap_rel] = _stat_to_path_stat("dir", st)
                    try:
                        sub_fd = os.open(name, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=dir_fd)
                    except FileNotFoundError:
                        paths.pop(snap_rel, None)
                        continue
                    except OSError as exc:
                        if exc.errno == errno.ELOOP:
                            paths[snap_rel] = _stat_to_path_stat("symlink", st)
                            continue
                        if exc.errno == errno.ENOTDIR:
                            paths[snap_rel] = _stat_to_path_stat("other", st)
                            continue
                        raise _map_os_error(exc, f"cannot enter directory {snap_rel}") from exc
                    try:
                        _walk_state(sub_fd, child_parts)
                    finally:
                        os.close(sub_fd)
                    continue

                if stat.S_ISREG(st.st_mode):
                    paths[snap_rel] = _stat_to_path_stat("reg", st)
                else:
                    paths[snap_rel] = _stat_to_path_stat("other", st)

        try:
            _walk_state(root_fd, ())
        finally:
            os.close(root_fd)

    return _SourceState(
        head_ref=head_ref,
        refs=refs,
        symrefs=symrefs,
        ref_files=ref_files,
        paths=paths,
    )


def _copy_state_tree_initial(
    base_dir: Path,
    root_parts: tuple[str, ...],
    snap_prefix: str,
    stage_root: Path,
    file_entries: dict[str, dict[str, Any]],
    copied_stats: dict[str, _PathStat | None],
    skipped_entries: dict[str, str],
) -> None:
    """Walk one source tree without following symlinks and copy eligible regular files."""
    root_fd, skip_reason, _root_stat = _open_tree_root_nofollow(base_dir, root_parts)
    if skip_reason is not None:
        skipped_entries[snap_prefix] = skip_reason
        return
    if root_fd is None:
        return

    def _walk_dir_fd(dir_fd: int, rel_parts: tuple[str, ...]) -> None:
        try:
            names = sorted(os.listdir(dir_fd))
        except FileNotFoundError:
            return
        except OSError as exc:
            raise _map_os_error(exc, f"cannot list {snap_prefix}/{'/'.join(rel_parts)}") from exc

        for name in names:
            child_parts = (*rel_parts, name)
            snap_rel = f"{snap_prefix}/{'/'.join(child_parts)}"

            if _is_operator_approval_name(name):
                skipped_entries[snap_rel] = "operator_only"
                continue

            try:
                st = os.lstat(name, dir_fd=dir_fd)
            except FileNotFoundError:
                skipped_entries[snap_rel] = "vanished"
                continue
            except OSError as exc:
                raise _map_os_error(exc, f"cannot stat {snap_rel}") from exc

            if stat.S_ISLNK(st.st_mode):
                skipped_entries[snap_rel] = "symlink"
                continue

            if _is_credential_name(name):
                skipped_entries[snap_rel] = "credential_file"
                continue

            if stat.S_ISDIR(st.st_mode):
                try:
                    sub_fd = os.open(name, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=dir_fd)
                except FileNotFoundError:
                    skipped_entries[snap_rel] = "vanished"
                    continue
                except OSError as exc:
                    if exc.errno == errno.ELOOP:
                        skipped_entries[snap_rel] = "symlink"
                        continue
                    if exc.errno == errno.ENOTDIR:
                        skipped_entries[snap_rel] = "not_a_regular_file"
                        continue
                    raise _map_os_error(exc, f"cannot enter directory {snap_rel}") from exc
                try:
                    _walk_dir_fd(sub_fd, child_parts)
                finally:
                    os.close(sub_fd)
                continue

            if not stat.S_ISREG(st.st_mode):
                skipped_entries[snap_rel] = "not_a_regular_file"
                continue

            st_before_copy = _stat_to_path_stat("reg", st)
            dst_path = stage_root.joinpath(*snap_rel.split("/"))
            file_rec, skip_rec = _copy_file_with_retries(
                dir_fd,
                name,
                dst_path,
                snap_rel,
                stage_root=stage_root,
            )
            if file_rec is not None:
                file_entries[snap_rel] = file_rec
                try:
                    st_after_raw = os.lstat(name, dir_fd=dir_fd)
                except OSError:
                    copied_stats[snap_rel] = None
                else:
                    if stat.S_ISREG(st_after_raw.st_mode):
                        st_after_copy = _stat_to_path_stat("reg", st_after_raw)
                        copied_stats[snap_rel] = st_after_copy if st_after_copy == st_before_copy else None
                    else:
                        copied_stats[snap_rel] = None
            elif skip_rec is not None:
                skipped_entries[snap_rel] = skip_rec["reason"]

    try:
        _walk_dir_fd(root_fd, ())
    finally:
        os.close(root_fd)


def _split_snap_tree_path(
    tree_spec_map: dict[str, tuple[Path, tuple[str, ...]]],
    snap_rel: str,
) -> tuple[Path, tuple[str, ...], list[str]] | None:
    for prefix, (base_dir, root_parts) in tree_spec_map.items():
        if snap_rel.startswith(prefix + "/"):
            sub = snap_rel[len(prefix) + 1 :]
            return base_dir, root_parts, sub.split("/")
    return None


def _drop_staged_file(stage_dir: Path, snap_rel: str) -> None:
    dst_path = stage_dir.joinpath(*snap_rel.split("/"))
    if os.path.lexists(dst_path):
        try:
            os.unlink(dst_path)
        except IsADirectoryError:
            _rmtree_safe(dst_path)
    cur = dst_path.parent
    files_root = stage_dir / "files"
    while cur != stage_dir:
        try:
            os.rmdir(cur)
        except OSError:
            break
        if cur == files_root:
            break
        cur = cur.parent


def _copy_single_source_path(
    tree_spec_map: dict[str, tuple[Path, tuple[str, ...]]],
    snap_rel: str,
    stage_dir: Path,
    file_entries: dict[str, dict[str, Any]],
    copied_stats: dict[str, _PathStat | None],
    skipped_entries: dict[str, str],
) -> None:
    """Copy or re-copy a single regular file into ``stage_dir`` without following symlinks."""
    resolved = _split_snap_tree_path(tree_spec_map, snap_rel)
    if resolved is None:
        return
    base_dir, root_parts, sub_parts = resolved
    root_fd, skip_reason, _root_stat = _open_tree_root_nofollow(base_dir, root_parts)
    if root_fd is None:
        _drop_staged_file(stage_dir, snap_rel)
        file_entries.pop(snap_rel, None)
        copied_stats.pop(snap_rel, None)
        if skip_reason is not None:
            skipped_entries[snap_rel] = skip_reason
        else:
            skipped_entries.pop(snap_rel, None)
        return

    opened_dirs: list[int] = [root_fd]
    cur_fd = root_fd
    try:
        for part in sub_parts[:-1]:
            if _is_operator_approval_name(part) or _is_credential_name(part):
                _drop_staged_file(stage_dir, snap_rel)
                file_entries.pop(snap_rel, None)
                copied_stats.pop(snap_rel, None)
                return
            try:
                next_fd = os.open(part, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=cur_fd)
            except FileNotFoundError:
                _drop_staged_file(stage_dir, snap_rel)
                file_entries.pop(snap_rel, None)
                copied_stats.pop(snap_rel, None)
                skipped_entries[snap_rel] = "vanished"
                return
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    _drop_staged_file(stage_dir, snap_rel)
                    file_entries.pop(snap_rel, None)
                    copied_stats.pop(snap_rel, None)
                    return
                raise _map_os_error(exc, f"cannot open source parent for {snap_rel}") from exc
            opened_dirs.append(next_fd)
            cur_fd = next_fd

        leaf = sub_parts[-1]
        try:
            st_before_raw = os.lstat(leaf, dir_fd=cur_fd)
        except FileNotFoundError:
            _drop_staged_file(stage_dir, snap_rel)
            file_entries.pop(snap_rel, None)
            copied_stats.pop(snap_rel, None)
            skipped_entries[snap_rel] = "vanished"
            return
        except OSError as exc:
            raise _map_os_error(exc, f"cannot stat {snap_rel}") from exc

        if _is_operator_approval_name(leaf):
            _drop_staged_file(stage_dir, snap_rel)
            file_entries.pop(snap_rel, None)
            copied_stats.pop(snap_rel, None)
            skipped_entries[snap_rel] = "operator_only"
            return
        if stat.S_ISLNK(st_before_raw.st_mode):
            _drop_staged_file(stage_dir, snap_rel)
            file_entries.pop(snap_rel, None)
            copied_stats.pop(snap_rel, None)
            skipped_entries[snap_rel] = "symlink"
            return
        if _is_credential_name(leaf):
            _drop_staged_file(stage_dir, snap_rel)
            file_entries.pop(snap_rel, None)
            copied_stats.pop(snap_rel, None)
            skipped_entries[snap_rel] = "credential_file"
            return
        if not stat.S_ISREG(st_before_raw.st_mode):
            _drop_staged_file(stage_dir, snap_rel)
            file_entries.pop(snap_rel, None)
            copied_stats.pop(snap_rel, None)
            if not stat.S_ISDIR(st_before_raw.st_mode):
                skipped_entries[snap_rel] = "not_a_regular_file"
            else:
                skipped_entries.pop(snap_rel, None)
            return

        st_before_copy = _stat_to_path_stat("reg", st_before_raw)
        dst_path = stage_dir.joinpath(*snap_rel.split("/"))
        file_rec, skip_rec = _copy_file_with_retries(
            cur_fd,
            leaf,
            dst_path,
            snap_rel,
            stage_root=stage_dir,
        )
        if file_rec is not None:
            file_entries[snap_rel] = file_rec
            skipped_entries.pop(snap_rel, None)
            try:
                st_after_raw = os.lstat(leaf, dir_fd=cur_fd)
            except OSError:
                copied_stats[snap_rel] = None
            else:
                if stat.S_ISREG(st_after_raw.st_mode):
                    st_after_copy = _stat_to_path_stat("reg", st_after_raw)
                    copied_stats[snap_rel] = st_after_copy if st_after_copy == st_before_copy else None
                else:
                    copied_stats[snap_rel] = None
        elif skip_rec is not None:
            _drop_staged_file(stage_dir, snap_rel)
            file_entries.pop(snap_rel, None)
            copied_stats.pop(snap_rel, None)
            skipped_entries[snap_rel] = skip_rec["reason"]
    finally:
        for fd in reversed(opened_dirs):
            os.close(fd)


def _diff_source_states(
    state_before: _SourceState,
    state_after: _SourceState,
    bundle_refs: dict[str, str],
    file_entries: dict[str, dict[str, Any]],
    copied_stats: dict[str, _PathStat | None],
    skipped_entries: dict[str, str],
) -> tuple[bool, list[str], list[str], dict[str, str]]:
    """Compare source states before/after DB backup & bundle and verify staging matches.

    Returns ``(changed, paths_to_drop, paths_to_copy, skipped_updates)``.
    Any difference in file stat fields (kind, mode, size, mtime_ns, ctime_ns,
    inode, device) or Git ref/symref/ref-file metadata counts as a change.
    """
    changed = (
        state_before.refs != state_after.refs
        or state_before.head_ref != state_after.head_ref
        or state_before.symrefs != state_after.symrefs
        or state_before.ref_files != state_after.ref_files
        or bundle_refs != state_after.refs
    )
    paths_to_drop: list[str] = []
    paths_to_copy: list[str] = []
    skipped_updates: dict[str, str] = {}

    non_vanished_skipped = {k for k, v in skipped_entries.items() if v != "vanished"}
    all_paths = sorted(set(state_before.paths) | set(state_after.paths) | set(file_entries) | non_vanished_skipped)

    for rel in all_paths:
        sb = state_before.paths.get(rel)
        sa = state_after.paths.get(rel)

        if sa is None:
            if sb is not None or rel in file_entries or rel in non_vanished_skipped:
                paths_to_drop.append(rel)
                changed = True
            continue

        if sa.kind == "dir":
            if rel in file_entries or rel in skipped_entries:
                paths_to_drop.append(rel)
                changed = True
            elif sb != sa:
                changed = True
            continue

        if sa.kind in ("symlink", "other", "operator_only", "credential_file"):
            expected_reason = "not_a_regular_file" if sa.kind == "other" else sa.kind
            if rel in file_entries:
                paths_to_drop.append(rel)
                skipped_updates[rel] = expected_reason
                changed = True
            elif skipped_entries.get(rel) != expected_reason or sb != sa:
                skipped_updates[rel] = expected_reason
                changed = True
            continue

        # sa.kind == "reg"
        entry = file_entries.get(rel)
        if entry is None:
            paths_to_copy.append(rel)
            changed = True
            continue

        if sb == sa and copied_stats.get(rel) == sa:
            continue

        paths_to_copy.append(rel)
        changed = True

    return changed, paths_to_drop, paths_to_copy, skipped_updates


# ---------------------------------------------------------------------------
# Public API: create_snapshot
# ---------------------------------------------------------------------------


def create_snapshot(
    *,
    repo: Path | str,
    state_dir: Path | str | None = None,
    out: Path | str,
    git_timeout: float = DEFAULT_GIT_TIMEOUT_SECONDS,
    db_timeout: float = DEFAULT_DB_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Create an atomic, owner-only, self-contained snapshot of WorkBay state."""
    repo_path = Path(os.path.realpath(repo))
    state_path = Path(os.path.realpath(state_dir if state_dir is not None else repo_path / ".task-state"))
    out_path = _resolve_parent(out)

    # 1. Fail immediately if target already exists, touching nothing.
    if os.path.lexists(out_path):
        raise StateTransferError("target_exists", f"snapshot destination already exists: {out_path}")

    if not math.isfinite(db_timeout) or db_timeout <= 0:
        raise StateTransferError("db_busy", f"db_timeout must be a positive finite number, got {db_timeout!r}")

    # 2. Validate source database exists and is a non-empty regular file.
    db_src = state_path / "handoff.db"
    if not os.path.lexists(db_src):
        raise StateTransferError("db_missing", f"handoff database not found: {db_src}")
    try:
        db_st = os.lstat(db_src)
    except OSError as exc:
        raise _map_os_error(exc, f"cannot stat database {db_src}") from exc
    if not stat.S_ISREG(db_st.st_mode) or db_st.st_size == 0:
        raise StateTransferError("db_invalid", f"handoff database is empty or not a regular file: {db_src}")

    # 3. Resolve git repository & common dir (read-only).
    repo_root, git_common_dir, repo_git_dir = _resolve_repo_dirs(repo_path, timeout_s=git_timeout)

    tree_sources: list[tuple[str, Path]] = [
        (_FILES_GIT_WORKBAY, git_common_dir / "workbay"),
        (_FILES_LANE_ORCHESTRATION, repo_root / "config" / "lane-orchestration"),
        (_FILES_REMOTE_JOBS, state_path / "remote-jobs"),
    ]
    tree_specs: list[tuple[str, Path, tuple[str, ...]]] = [
        (_FILES_GIT_WORKBAY, git_common_dir, ("workbay",)),
        (_FILES_LANE_ORCHESTRATION, repo_root, ("config", "lane-orchestration")),
        (_FILES_REMOTE_JOBS, state_path, ("remote-jobs",)),
    ]
    tree_spec_map: dict[str, tuple[Path, tuple[str, ...]]] = {
        prefix: (base, parts) for prefix, base, parts in tree_specs
    }

    # 4. Check free disk space (>= 1.2x database + git objects + files) BEFORE writing anything.
    estimated_bytes = _estimate_snapshot_bytes(db_src, git_common_dir, tree_sources)
    probe_dir = _nearest_existing_dir(out_path.parent)
    try:
        usage = shutil.disk_usage(probe_dir)
    except OSError as exc:
        raise _map_os_error(exc, f"cannot inspect free disk space at {probe_dir}") from exc
    if usage.free * FREE_SPACE_DENOMINATOR < estimated_bytes * FREE_SPACE_NUMERATOR:
        required_bytes = (estimated_bytes * FREE_SPACE_NUMERATOR + FREE_SPACE_DENOMINATOR - 1) // FREE_SPACE_DENOMINATOR
        raise StateTransferError(
            "no_space",
            f"insufficient free space at {probe_dir}: need {required_bytes} bytes (1.2x of {estimated_bytes}), "
            f"have {usage.free} bytes",
        )

    # 5. Prepare parent dirs (tracking newly created dirs for DATA-16) and sibling staging dir (0o700).
    out_parent = out_path.parent
    created_parent_dirs: list[Path] = []
    dirs_to_sync: list[Path] = []
    try:
        created_parent_dirs, dirs_to_sync = _mkdir_parents_tracking(out_parent)
        stage_dir = Path(tempfile.mkdtemp(prefix=f".{out_path.name}.tmp-", dir=os.fspath(out_parent)))
        os.chmod(stage_dir, 0o700)
    except StateTransferError:
        _cleanup_empty_dirs(created_parent_dirs)
        raise
    except OSError as exc:
        _cleanup_empty_dirs(created_parent_dirs)
        raise _map_os_error(exc, f"cannot create staging directory beside {out_path}") from exc

    published = False
    try:
        if created_parent_dirs:
            _fsync_dirs(dirs_to_sync)

        db_dir = stage_dir / "db"
        git_dir = stage_dir / "git"
        os.mkdir(db_dir, 0o700)
        os.chmod(db_dir, 0o700)
        os.mkdir(git_dir, 0o700)
        os.chmod(git_dir, 0o700)

        # 5a. Copy auxiliary state trees first (DATA-19 single-moment ordering).
        file_entries_by_path: dict[str, dict[str, Any]] = {}
        copied_stats: dict[str, _PathStat | None] = {}
        skipped_by_path: dict[str, str] = {}
        for snap_prefix, base_dir, root_parts in tree_specs:
            _copy_state_tree_initial(
                base_dir,
                root_parts,
                snap_prefix,
                stage_dir,
                file_entries_by_path,
                copied_stats,
                skipped_by_path,
            )

        # 5b. Bracket DB copy + Git bundle between two source state observations (DATA-19).
        db_dst = db_dir / "handoff.db"
        bundle_dst = git_dir / "repo.bundle"
        bundle_refs: dict[str, str] = {}
        final_head_ref: str | None = None
        final_symrefs: dict[str, str] = {}

        for attempt in range(MAX_CONSISTENCY_ATTEMPTS):
            state_before = _capture_source_state(
                repo_root,
                git_common_dir,
                repo_git_dir,
                tree_specs,
                git_timeout=git_timeout,
            )

            # Remove outputs from any earlier failed attempt before re-creating.
            for prev_path in (db_dst, Path(f"{db_dst}-wal"), Path(f"{db_dst}-shm"), bundle_dst):
                if os.path.lexists(prev_path):
                    os.unlink(prev_path)

            _backup_database(db_src, db_dst, timeout_s=db_timeout)

            proc_bundle = _run_git(
                [
                    "-C",
                    os.fspath(repo_root),
                    "bundle",
                    "create",
                    os.fspath(bundle_dst),
                    *_BUNDLE_REVISIONS,
                ],
                timeout_s=git_timeout,
            )
            if proc_bundle.returncode != 0:
                raise StateTransferError("git_failed", f"git bundle create failed: {_git_stderr(proc_bundle)}")
            os.chmod(bundle_dst, 0o600)
            _fsync_file(bundle_dst)

            bundle_refs = _bundle_list_heads(bundle_dst, timeout_s=git_timeout, ceiling_dir=stage_dir)
            if "HEAD" not in bundle_refs:
                raise StateTransferError("git_failed", "repository HEAD is unborn or missing from bundle")

            _check_detached_worktrees(repo_root, timeout_s=git_timeout)
            state_after = _capture_source_state(
                repo_root,
                git_common_dir,
                repo_git_dir,
                tree_specs,
                git_timeout=git_timeout,
            )

            changed, paths_to_drop, paths_to_copy, skipped_updates = _diff_source_states(
                state_before,
                state_after,
                bundle_refs,
                file_entries_by_path,
                copied_stats,
                skipped_by_path,
            )
            if not changed:
                final_head_ref = state_after.head_ref
                final_symrefs = state_after.symrefs
                break

            if attempt == MAX_CONSISTENCY_ATTEMPTS - 1:
                raise StateTransferError(
                    "source_changing",
                    f"source files or refs kept changing across {MAX_CONSISTENCY_ATTEMPTS} attempts",
                )

            # Drop gone/changed-kind entries first, update skipped records, then re-copy diffs/new files.
            for rel in paths_to_drop:
                _drop_staged_file(stage_dir, rel)
                file_entries_by_path.pop(rel, None)
                copied_stats.pop(rel, None)
                skipped_by_path.pop(rel, None)
            for rel, reason in skipped_updates.items():
                skipped_by_path[rel] = reason
            for rel in paths_to_copy:
                _copy_single_source_path(
                    tree_spec_map,
                    rel,
                    stage_dir,
                    file_entries_by_path,
                    copied_stats,
                    skipped_by_path,
                )

        # 5c. Count rows IN THE COPIED DB and finalize manifest metadata (DATA-19).
        try:
            tables = _count_tables_in_db(db_dst, immutable=True)
        except (sqlite3.Error, OSError) as exc:
            raise StateTransferError("db_invalid", f"failed to count tables in copied database: {exc}") from exc
        db_size, db_sha256 = _hash_and_size_path(db_dst)
        bundle_size, bundle_sha256 = _hash_and_size_path(bundle_dst)

        head_sha = bundle_refs.get("HEAD")
        if head_sha is None:
            raise StateTransferError("git_failed", "repository HEAD is unborn or missing from bundle")
        head_ref = final_head_ref
        if head_ref is not None and bundle_refs.get(head_ref) != head_sha:
            head_ref = None

        file_entries: list[dict[str, Any]] = [
            {"path": _DB_REL, "size": db_size, "sha256": db_sha256, "mode": "0600"},
            {"path": _BUNDLE_REL, "size": bundle_size, "sha256": bundle_sha256, "mode": "0600"},
            *file_entries_by_path.values(),
        ]
        file_entries.sort(key=lambda item: item["path"])
        skipped_entries: list[dict[str, str]] = [{"path": p, "reason": r} for p, r in sorted(skipped_by_path.items())]

        # Enforce owner-only permissions on every file and directory inside the snapshot.
        for dirpath, _dirnames, filenames in os.walk(stage_dir, followlinks=False, onerror=_raise_walk_error):
            os.chmod(dirpath, 0o700)
            for fname in filenames:
                os.chmod(os.path.join(dirpath, fname), 0o600)

        # Flush all payload files and directories before writing manifest last (DATA-16).
        _fsync_tree(stage_dir)

        manifest: dict[str, Any] = {
            "schema": SCHEMA_VERSION,
            "created_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "head": {"ref": head_ref, "sha": head_sha},
            "refs": bundle_refs,
            "symrefs": final_symrefs,
            "tables": tables,
            "files": file_entries,
            "skipped": skipped_entries,
        }

        manifest_path = stage_dir / _MANIFEST_NAME
        manifest_bytes = (json.dumps(manifest, indent=2, sort_keys=False) + "\n").encode("utf-8")
        m_fd = os.open(
            os.fspath(manifest_path),
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
            0o600,
        )
        try:
            _write_all(m_fd, manifest_bytes)
            os.fsync(m_fd)
        finally:
            os.close(m_fd)
        os.chmod(manifest_path, 0o600)
        _fsync_dir(stage_dir, nofollow=True)

        # 5d. Run full snapshot verification on the staging folder BEFORE publishing.
        self_problems, _checked_manifest = _verify_snapshot_with_manifest(stage_dir, git_timeout=git_timeout)
        if self_problems:
            first = self_problems[0]
            raise StateTransferError(
                first["code"],
                f"staged snapshot failed verification ({ascii(first['item'])}): {first['detail']}",
            )

        # Re-check target does not exist immediately before atomic publish.
        if os.path.lexists(out_path):
            raise StateTransferError("target_exists", f"snapshot destination already exists: {out_path}")

        try:
            _atomic_rename(stage_dir, out_path)
            published = True
        except OSError as exc:
            if exc.errno in (errno.EEXIST, errno.ENOTEMPTY):
                raise StateTransferError("target_exists", f"snapshot destination already exists: {out_path}") from exc
            raise _map_os_error(exc, f"failed to publish snapshot to {out_path}") from exc

        try:
            _fsync_dirs(dirs_to_sync)
        except OSError as exc:
            raise _map_os_error(
                exc,
                f"target exists at {out_path} but was not confirmed on the disk "
                f"(failed to fsync parent directory {out_parent})",
            ) from exc

        return manifest
    except StateTransferError:
        if not published:
            _rmtree_safe(stage_dir)
            _cleanup_empty_dirs(created_parent_dirs)
        raise
    except OSError as exc:
        if not published:
            _rmtree_safe(stage_dir)
            _cleanup_empty_dirs(created_parent_dirs)
        raise _map_os_error(exc, "snapshot creation failed") from exc
    except BaseException:
        if not published:
            _rmtree_safe(stage_dir)
            _cleanup_empty_dirs(created_parent_dirs)
        raise


# ---------------------------------------------------------------------------
# Public API: verify_snapshot
# ---------------------------------------------------------------------------


def _problem(code: str, item: str, detail: str) -> dict[str, str]:
    return {"code": code, "item": item, "detail": detail}


def _validate_manifest_structure(
    raw: Any,
    problems: list[dict[str, str]],
) -> tuple[dict[str, Any] | None, dict[str, dict[str, Any]]]:
    """Validate manifest schema & paths. Returns ``(manifest_or_none, safe_files_by_path)``."""
    if not isinstance(raw, dict):
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, "manifest root must be a JSON object"))
        return None, {}

    fatal_invalid = False

    if raw.get("schema") != SCHEMA_VERSION:
        problems.append(
            _problem(
                "manifest_invalid",
                _MANIFEST_NAME,
                f"expected schema {SCHEMA_VERSION!r}, got {raw.get('schema')!r}",
            )
        )
        fatal_invalid = True

    created_at = raw.get("created_at")
    if not isinstance(created_at, str) or not created_at.strip():
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, "created_at must be a non-empty string"))
        fatal_invalid = True

    head = raw.get("head")
    head_valid = False
    if not isinstance(head, dict) or set(head.keys()) != {"ref", "sha"}:
        problems.append(
            _problem("manifest_invalid", _MANIFEST_NAME, "head must be an object with keys 'ref' and 'sha'")
        )
        fatal_invalid = True
    else:
        head_ref = head.get("ref")
        head_sha = head.get("sha")
        if head_ref is not None and (
            not isinstance(head_ref, str) or not head_ref.startswith("refs/") or "\0" in head_ref or ".." in head_ref
        ):
            problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"invalid head.ref: {head_ref!r}"))
            fatal_invalid = True
        elif not isinstance(head_sha, str) or not _OID_RE.fullmatch(head_sha):
            problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"invalid head.sha: {head_sha!r}"))
            fatal_invalid = True
        else:
            head_valid = True

    refs = raw.get("refs")
    refs_valid = False
    if not isinstance(refs, dict):
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, "refs must be a JSON object"))
        fatal_invalid = True
    else:
        bad_ref = False
        for ref_name, oid in refs.items():
            if (
                not isinstance(ref_name, str)
                or not ref_name
                or (ref_name != "HEAD" and not ref_name.startswith("refs/"))
                or "\0" in ref_name
            ):
                problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"invalid ref name: {ref_name!r}"))
                bad_ref = True
                break
            if not isinstance(oid, str) or not _OID_RE.fullmatch(oid):
                problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"invalid ref oid for {ref_name!r}"))
                bad_ref = True
                break
        if not bad_ref:
            refs_valid = True
        else:
            fatal_invalid = True

    if head_valid and refs_valid and isinstance(head, dict) and isinstance(refs, dict):
        if "HEAD" in refs and refs["HEAD"] != head["sha"]:
            problems.append(_problem("manifest_invalid", _MANIFEST_NAME, "head.sha disagrees with refs['HEAD']"))
            fatal_invalid = True
        if head["ref"] is not None and refs.get(head["ref"]) != head["sha"]:
            problems.append(
                _problem(
                    "manifest_invalid",
                    _MANIFEST_NAME,
                    f"head.sha disagrees with refs[{head['ref']!r}]",
                )
            )
            fatal_invalid = True

    symrefs = raw.get("symrefs")
    if "symrefs" not in raw or not isinstance(symrefs, dict):
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, "symrefs must be a JSON object"))
        fatal_invalid = True
    else:
        bad_symref = False
        for sym_name, sym_target in symrefs.items():
            if not isinstance(sym_name, str) or not sym_name.startswith("refs/") or "\0" in sym_name:
                problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"invalid symref name: {sym_name!r}"))
                bad_symref = True
                break
            if not isinstance(sym_target, str) or not sym_target.startswith("refs/") or "\0" in sym_target:
                problems.append(
                    _problem(
                        "manifest_invalid",
                        _MANIFEST_NAME,
                        f"invalid symref target for {sym_name!r}: {sym_target!r}",
                    )
                )
                bad_symref = True
                break
            if sym_name == sym_target:
                problems.append(
                    _problem("manifest_invalid", _MANIFEST_NAME, f"symref {sym_name!r} cannot target itself")
                )
                bad_symref = True
                break
            if refs_valid and isinstance(refs, dict):
                if sym_name not in refs:
                    problems.append(
                        _problem(
                            "manifest_invalid",
                            _MANIFEST_NAME,
                            f"symref name {sym_name!r} is missing from refs",
                        )
                    )
                    bad_symref = True
                    break
                if sym_target not in refs:
                    problems.append(
                        _problem(
                            "manifest_invalid",
                            _MANIFEST_NAME,
                            f"symref target {sym_target!r} for {sym_name!r} is missing from refs",
                        )
                    )
                    bad_symref = True
                    break
                if refs[sym_name] != refs[sym_target]:
                    problems.append(
                        _problem(
                            "manifest_invalid",
                            _MANIFEST_NAME,
                            f"symref {sym_name!r} oid differs from target {sym_target!r}",
                        )
                    )
                    bad_symref = True
                    break
        if not bad_symref:
            for start in symrefs:
                seen: set[str] = set()
                cur: str | None = start
                while cur is not None and cur in symrefs:
                    if cur in seen:
                        problems.append(
                            _problem(
                                "manifest_invalid",
                                _MANIFEST_NAME,
                                f"symref cycle detected involving {start!r}",
                            )
                        )
                        bad_symref = True
                        break
                    seen.add(cur)
                    cur = symrefs[cur]
                if bad_symref:
                    break
        if bad_symref:
            fatal_invalid = True

    tables = raw.get("tables")
    if not isinstance(tables, dict):
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, "tables must be a JSON object"))
        fatal_invalid = True
    else:
        for tname, tcount in tables.items():
            if not isinstance(tname, str) or not tname:
                problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"invalid table name: {tname!r}"))
                fatal_invalid = True
                break
            if isinstance(tcount, bool) or not isinstance(tcount, int) or tcount < 0:
                problems.append(
                    _problem("manifest_invalid", _MANIFEST_NAME, f"invalid row count for table {tname!r}: {tcount!r}")
                )
                fatal_invalid = True
                break

    skipped = raw.get("skipped")
    if not isinstance(skipped, list):
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, "skipped must be a JSON list"))
        fatal_invalid = True
    else:
        for idx, item in enumerate(skipped):
            if not isinstance(item, dict):
                problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"skipped[{idx}] must be an object"))
                fatal_invalid = True
                continue
            spath = item.get("path")
            sreason = item.get("reason")
            if not isinstance(spath, str):
                problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"skipped[{idx}].path must be a string"))
                fatal_invalid = True
            else:
                unsafe = _has_unsafe_path_syntax(spath)
                if unsafe is not None:
                    problems.append(_problem("path_unsafe", spath, unsafe))
            if not isinstance(sreason, str) or sreason not in SKIP_REASONS:
                problems.append(
                    _problem("manifest_invalid", _MANIFEST_NAME, f"invalid skipped[{idx}].reason: {sreason!r}")
                )
                fatal_invalid = True

    files = raw.get("files")
    safe_files: dict[str, dict[str, Any]] = {}
    if not isinstance(files, list):
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, "files must be a JSON list"))
        fatal_invalid = True
    else:
        seen_paths: set[str] = set()
        for idx, entry in enumerate(files):
            if not isinstance(entry, dict):
                problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"files[{idx}] must be an object"))
                fatal_invalid = True
                continue
            fpath = entry.get("path")
            fsize = entry.get("size")
            fsha = entry.get("sha256")
            fmode = entry.get("mode")
            if not isinstance(fpath, str):
                problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"files[{idx}].path must be a string"))
                fatal_invalid = True
                continue
            if fpath == _MANIFEST_NAME:
                problems.append(
                    _problem("manifest_invalid", _MANIFEST_NAME, "manifest.json must not be listed in files")
                )
                fatal_invalid = True
                continue
            unsafe_reason = _validate_manifest_file_path(fpath)
            if unsafe_reason is not None:
                problems.append(_problem("path_unsafe", fpath, unsafe_reason))
                continue
            if fpath in seen_paths:
                problems.append(_problem("manifest_invalid", fpath, "duplicate file entry in manifest"))
                fatal_invalid = True
                continue
            seen_paths.add(fpath)

            entry_bad = False
            if isinstance(fsize, bool) or not isinstance(fsize, int) or fsize < 0:
                problems.append(_problem("manifest_invalid", fpath, f"invalid size: {fsize!r}"))
                entry_bad = True
            if not isinstance(fsha, str) or not _SHA256_RE.fullmatch(fsha):
                problems.append(_problem("manifest_invalid", fpath, f"invalid sha256: {fsha!r}"))
                entry_bad = True
            if not isinstance(fmode, str) or not _MODE_RE.fullmatch(fmode):
                problems.append(_problem("manifest_invalid", fpath, f"invalid mode: {fmode!r}"))
                entry_bad = True
            if entry_bad:
                fatal_invalid = True
                continue
            safe_files[fpath] = entry

        for required_rel in (_DB_REL, _BUNDLE_REL):
            if required_rel not in safe_files and required_rel not in seen_paths:
                problems.append(
                    _problem("manifest_invalid", required_rel, f"required entry {required_rel!r} missing from files")
                )
                fatal_invalid = True

    if fatal_invalid:
        return None, safe_files
    return raw, safe_files


def _scan_snapshot_tree(
    snap_path: Path,
) -> tuple[set[str], set[str], list[dict[str, str]]]:
    """Walk ``snap_path`` without following symlinks.

    Returns ``(regular_files, non_regular_or_link_paths, extra_problems)``.
    """
    regular_files: set[str] = set()
    flagged_paths: set[str] = set()
    problems: list[dict[str, str]] = []

    try:
        root_fd = os.open(os.fspath(snap_path), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
    except OSError as exc:
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"cannot open snapshot directory: {exc}"))
        return regular_files, flagged_paths, problems

    def _walk(dir_fd: int, rel_parts: tuple[str, ...]) -> None:
        try:
            names = sorted(os.listdir(dir_fd))
        except OSError as exc:
            item = "/".join(rel_parts) or "."
            problems.append(_problem("file_extra", item, f"cannot list directory: {exc}"))
            return

        for name in names:
            child_parts = (*rel_parts, name)
            rel = "/".join(child_parts)
            try:
                st = os.lstat(name, dir_fd=dir_fd)
            except OSError as exc:
                problems.append(_problem("file_extra", rel, f"cannot stat entry: {exc}"))
                flagged_paths.add(rel)
                continue

            if stat.S_ISLNK(st.st_mode):
                problems.append(_problem("file_extra", rel, "symlink in snapshot"))
                flagged_paths.add(rel)
                continue

            if stat.S_ISDIR(st.st_mode):
                try:
                    sub_fd = os.open(name, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=dir_fd)
                except OSError as exc:
                    problems.append(_problem("file_extra", rel, f"cannot enter directory: {exc}"))
                    flagged_paths.add(rel)
                    continue
                try:
                    _walk(sub_fd, child_parts)
                finally:
                    os.close(sub_fd)
                continue

            if not stat.S_ISREG(st.st_mode):
                problems.append(_problem("file_extra", rel, "non-regular file in snapshot"))
                flagged_paths.add(rel)
                continue

            if rel != _MANIFEST_NAME:
                regular_files.add(rel)

    try:
        _walk(root_fd, ())
    finally:
        os.close(root_fd)

    return regular_files, flagged_paths, problems


def _read_bounded_fd(fd: int, limit: int) -> bytes:
    """Read up to ``limit + 1`` bytes from ``fd`` in bounded chunks."""
    chunks: list[bytes] = []
    total = 0
    cap = limit + 1
    while total < cap:
        chunk = _read_chunk(fd, min(STREAM_CHUNK_BYTES, cap - total))
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
    return b"".join(chunks)


def _reject_json_constant(constant: str) -> NoReturn:
    raise ValueError(f"invalid JSON constant: {constant!r}")


def _exceeds_max_depth(obj: Any, max_depth: int) -> bool:
    """Iteratively check whether ``obj`` nests containers deeper than ``max_depth``."""
    stack: list[tuple[Any, int]] = [(obj, 0)]
    while stack:
        cur, depth = stack.pop()
        if depth > max_depth:
            return True
        if isinstance(cur, dict):
            next_depth = depth + 1
            for value in cur.values():
                if isinstance(value, (dict, list)):
                    stack.append((value, next_depth))
        elif isinstance(cur, list):
            next_depth = depth + 1
            for value in cur:
                if isinstance(value, (dict, list)):
                    stack.append((value, next_depth))
    return False


def _verify_snapshot_with_manifest(
    path: Path | str,
    *,
    git_timeout: float = DEFAULT_GIT_TIMEOUT_SECONDS,
) -> tuple[list[dict[str, str]], dict[str, Any] | None]:
    """Verify snapshot integrity, reading ``manifest.json`` once and returning ``(problems, manifest)``."""
    snap_path = Path(path)
    problems: list[dict[str, str]] = []

    try:
        root_st = os.lstat(snap_path)
    except FileNotFoundError:
        return [_problem("manifest_missing", _MANIFEST_NAME, f"snapshot directory does not exist: {snap_path}")], None
    except OSError as exc:
        return [_problem("manifest_missing", _MANIFEST_NAME, f"cannot access snapshot directory: {exc}")], None

    if stat.S_ISLNK(root_st.st_mode):
        return [_problem("file_extra", ".", "snapshot root is a symlink")], None
    if not stat.S_ISDIR(root_st.st_mode):
        return [_problem("manifest_missing", _MANIFEST_NAME, f"snapshot path is not a directory: {snap_path}")], None

    # 1. Read manifest.json once, strictly without following symlinks.
    manifest_path = snap_path / _MANIFEST_NAME
    try:
        m_st = os.lstat(manifest_path)
    except FileNotFoundError:
        return [_problem("manifest_missing", _MANIFEST_NAME, "manifest.json not found")], None
    except OSError as exc:
        return [_problem("manifest_invalid", _MANIFEST_NAME, f"cannot stat manifest.json: {exc}")], None

    if stat.S_ISLNK(m_st.st_mode):
        return [
            _problem("file_extra", _MANIFEST_NAME, "manifest.json is a symlink"),
            _problem("manifest_invalid", _MANIFEST_NAME, "manifest.json is not a regular file"),
        ], None
    if not stat.S_ISREG(m_st.st_mode):
        return [_problem("manifest_invalid", _MANIFEST_NAME, "manifest.json is not a regular file")], None
    if m_st.st_size > MAX_MANIFEST_BYTES:
        return [_problem("manifest_invalid", _MANIFEST_NAME, "manifest.json exceeds maximum size")], None

    try:
        m_fd = os.open(os.fspath(manifest_path), os.O_RDONLY | _O_NOFOLLOW)
        try:
            raw_bytes = _read_bounded_fd(m_fd, MAX_MANIFEST_BYTES)
        finally:
            os.close(m_fd)
        if len(raw_bytes) > MAX_MANIFEST_BYTES:
            return [_problem("manifest_invalid", _MANIFEST_NAME, "manifest.json exceeds maximum size")], None
        raw_manifest = json.loads(raw_bytes.decode("utf-8"), parse_constant=_reject_json_constant)
    except (OSError, UnicodeDecodeError, ValueError, RecursionError) as exc:
        return [_problem("manifest_invalid", _MANIFEST_NAME, f"cannot parse manifest.json: {exc}")], None

    if _exceeds_max_depth(raw_manifest, MAX_MANIFEST_DEPTH):
        return [
            _problem("manifest_invalid", _MANIFEST_NAME, f"manifest.json nesting exceeds limit ({MAX_MANIFEST_DEPTH})")
        ], None

    # 2. Validate manifest structure and path safety.
    manifest, safe_files = _validate_manifest_structure(raw_manifest, problems)

    # 3. Scan actual files, symlinks, and special files in the snapshot tree.
    actual_regular, flagged_paths, scan_problems = _scan_snapshot_tree(snap_path)
    problems.extend(scan_problems)

    # 4. Flag extra regular files not declared in manifest["files"].
    for rel in sorted(actual_regular - set(safe_files.keys())):
        problems.append(_problem("file_extra", rel, "unexpected file not listed in manifest"))

    # 5. Verify every safe manifest file's existence, size, and SHA-256 without following links.
    verified_regular: set[str] = set()
    try:
        snap_root_fd = os.open(os.fspath(snap_path), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
    except OSError as exc:
        problems.append(_problem("manifest_invalid", _MANIFEST_NAME, f"cannot reopen snapshot directory: {exc}"))
        return problems, None

    try:
        for rel, entry in sorted(safe_files.items()):
            # If this path or any ancestor was already flagged as a symlink/special file, never open it.
            parts = rel.split("/")
            ancestors = ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]
            if any(anc in flagged_paths for anc in ancestors):
                continue

            if rel not in actual_regular:
                problems.append(_problem("file_missing", rel, "declared file is missing from snapshot"))
                continue

            try:
                fd = _open_rel_nofollow(snap_root_fd, rel)
            except FileNotFoundError:
                problems.append(_problem("file_missing", rel, "declared file vanished during verification"))
                continue
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    problems.append(_problem("file_extra", rel, "symlink encountered while opening file"))
                else:
                    problems.append(_problem("file_changed", rel, f"cannot read file: {exc}"))
                continue

            try:
                fst = os.fstat(fd)
                if not stat.S_ISREG(fst.st_mode):
                    problems.append(_problem("file_extra", rel, "path is not a regular file"))
                    continue
                actual_size, actual_sha = _hash_and_size_fd(fd)
            except OSError as exc:
                problems.append(_problem("file_changed", rel, f"error reading file: {exc}"))
                continue
            finally:
                os.close(fd)

            if actual_size != entry["size"] or actual_sha != entry["sha256"]:
                problems.append(
                    _problem(
                        "file_changed",
                        rel,
                        f"expected size={entry['size']} sha256={entry['sha256']}, "
                        f"got size={actual_size} sha256={actual_sha}",
                    )
                )
            verified_regular.add(rel)
    finally:
        os.close(snap_root_fd)

    # 6. Verify SQLite database (immutable, so no -wal/-shm appears).
    if _DB_REL in verified_regular and isinstance(raw_manifest, dict) and isinstance(raw_manifest.get("tables"), dict):
        expected_tables = raw_manifest["tables"]
        db_file = snap_path / "db" / "handoff.db"
        try:
            actual_tables = _count_tables_in_db(db_file, immutable=True)
        except (sqlite3.Error, OSError) as exc:
            problems.append(_problem("db_invalid", _DB_REL, f"database check failed: {exc}"))
        else:
            if actual_tables != expected_tables:
                problems.append(
                    _problem(
                        "db_invalid",
                        _DB_REL,
                        f"table row counts differ from manifest: expected {expected_tables!r}, got {actual_tables!r}",
                    )
                )

    # 7. Verify Git bundle (header, packfile checksum, git bundle verify in empty repo, and exact refs).
    if (
        _BUNDLE_REL in verified_regular
        and isinstance(raw_manifest, dict)
        and isinstance(raw_manifest.get("refs"), dict)
    ):
        expected_refs = raw_manifest["refs"]
        bundle_file = snap_path / "git" / "repo.bundle"
        abs_bundle = os.path.abspath(os.fspath(bundle_file))
        bundle_problem_recorded = False

        object_format, pack_err = _inspect_bundle_pack(bundle_file)
        if pack_err is not None:
            problems.append(_problem("bundle_invalid", _BUNDLE_REL, pack_err))
            bundle_problem_recorded = True

        try:
            with tempfile.TemporaryDirectory(prefix="wb-bundle-verify-") as bare_raw:
                bare_dir = Path(bare_raw)
                init_args = ["init", "--bare", "-q"]
                if object_format == "sha256":
                    init_args.append("--object-format=sha256")
                init_args.append(os.fspath(bare_dir))
                proc_init = _run_git(init_args, timeout_s=git_timeout)
                if proc_init.returncode != 0:
                    if not bundle_problem_recorded:
                        problems.append(
                            _problem(
                                "bundle_invalid",
                                _BUNDLE_REL,
                                f"git init for bundle verify failed: {_git_stderr(proc_init)}",
                            )
                        )
                        bundle_problem_recorded = True
                else:
                    proc_verify = _run_git(
                        ["-C", os.fspath(bare_dir), "bundle", "verify", abs_bundle],
                        timeout_s=git_timeout,
                    )
                    if proc_verify.returncode != 0 and not bundle_problem_recorded:
                        problems.append(
                            _problem(
                                "bundle_invalid",
                                _BUNDLE_REL,
                                f"git bundle verify failed: {_git_stderr(proc_verify)}",
                            )
                        )
                        bundle_problem_recorded = True
        except (StateTransferError, OSError) as exc:
            if not bundle_problem_recorded:
                detail = exc.detail if isinstance(exc, StateTransferError) else str(exc)
                problems.append(_problem("bundle_invalid", _BUNDLE_REL, detail))
                bundle_problem_recorded = True

        try:
            actual_refs = _bundle_list_heads(
                bundle_file,
                timeout_s=git_timeout,
                ceiling_dir=snap_path.parent,
            )
        except StateTransferError as exc:
            if not bundle_problem_recorded:
                problems.append(_problem("bundle_invalid", _BUNDLE_REL, exc.detail))
        else:
            if actual_refs != expected_refs:
                problems.append(
                    _problem(
                        "bundle_invalid",
                        _BUNDLE_REL,
                        f"bundle refs differ from manifest: expected {len(expected_refs)} refs, got {len(actual_refs)}",
                    )
                )

    if problems or manifest is None:
        return problems, None
    return problems, manifest


def verify_snapshot(
    path: Path | str,
    *,
    git_timeout: float = DEFAULT_GIT_TIMEOUT_SECONDS,
) -> list[dict[str, str]]:
    """Verify snapshot integrity without raising or modifying the snapshot."""
    problems, manifest = _verify_snapshot_with_manifest(_resolve_parent(path), git_timeout=git_timeout)
    capture = _VERIFY_MANIFEST_CAPTURE.get()
    if capture is not None:
        capture.append(manifest if not problems else None)
    return problems


# ---------------------------------------------------------------------------
# Public API: restore_snapshot
# ---------------------------------------------------------------------------


def _ensure_target_missing_or_empty(target_path: Path) -> None:
    if not os.path.lexists(target_path):
        return
    try:
        st = os.lstat(target_path)
    except OSError as exc:
        raise _map_os_error(exc, f"cannot stat restore target {target_path}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise StateTransferError(
            "target_not_empty", f"restore target exists and is not an empty directory: {target_path}"
        )
    try:
        with os.scandir(target_path) as it:
            if next(it, None) is not None:
                raise StateTransferError("target_not_empty", f"restore target directory is not empty: {target_path}")
    except StateTransferError:
        raise
    except OSError as exc:
        raise _map_os_error(exc, f"cannot inspect restore target {target_path}") from exc


def _git_tracked_files(stage_dir: Path, *, timeout_s: float) -> frozenset[str]:
    proc = _run_git(
        ["-C", os.fspath(stage_dir), "ls-files", "-z"],
        timeout_s=timeout_s,
    )
    if proc.returncode != 0:
        raise StateTransferError("git_failed", f"git ls-files failed: {_git_stderr(proc)}")
    tracked: set[str] = set()
    for raw in proc.stdout.split(b"\0"):
        if raw:
            tracked.add(raw.decode("utf-8", errors="surrogateescape"))
    return frozenset(tracked)


def _ensure_dir_fd_nofollow(
    root_fd: int,
    parts: list[str],
    *,
    dir_modes: dict[int, int] | None = None,
) -> int:
    """Walk/create ``parts`` step by step from ``root_fd`` using ``O_DIRECTORY | O_NOFOLLOW``.

    Raises ``StateTransferError('restore_differs', ...)`` if any component is a
    symlink or non-directory. Caller owns and must close the returned descriptor.
    """
    cur_fd = os.dup(root_fd)
    try:
        for idx, part in enumerate(parts):
            req_mode = dir_modes.get(idx) if dir_modes else None
            try:
                next_fd = os.open(part, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=cur_fd)
            except FileNotFoundError:
                create_mode = req_mode if req_mode is not None else 0o755
                try:
                    os.mkdir(part, create_mode, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                except OSError as exc:
                    raise _map_os_error(exc, f"cannot create directory {'/'.join(parts[: idx + 1])}") from exc
                try:
                    next_fd = os.open(part, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=cur_fd)
                except OSError as exc:
                    if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                        raise StateTransferError(
                            "restore_differs",
                            f"path component {'/'.join(parts[: idx + 1])!r} is a symlink or non-directory",
                        ) from exc
                    raise _map_os_error(exc, f"cannot open created directory {'/'.join(parts[: idx + 1])}") from exc
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise StateTransferError(
                        "restore_differs",
                        f"path component {'/'.join(parts[: idx + 1])!r} is a symlink or non-directory",
                    ) from exc
                raise _map_os_error(exc, f"cannot open directory {'/'.join(parts[: idx + 1])}") from exc

            os.close(cur_fd)
            cur_fd = next_fd
            if req_mode is not None:
                os.fchmod(cur_fd, req_mode)
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _stream_copy_fd_and_hash(src_fd: int, dst_fd: int) -> tuple[int, str]:
    hasher = hashlib.sha256()
    total = 0
    while True:
        chunk = _read_chunk(src_fd, STREAM_CHUNK_BYTES)
        if not chunk:
            break
        _write_all(dst_fd, chunk)
        hasher.update(chunk)
        total += len(chunk)
    return total, hasher.hexdigest()


def _clear_state_dir_nofollow(
    stage_fd: int,
    rel_parts: list[str],
    protected_paths: frozenset[str],
) -> None:
    """Remove checkout-created contents of ``rel_parts`` via ``dir_fd``/``O_NOFOLLOW``.

    Refuses symlinks or non-directories at ``rel_parts`` or on the way to them
    (and any symlink inside ``rel_parts`` that collides with ``protected_paths``)
    with ``restore_differs`` without touching anything outside ``stage_fd``.
    """
    cur_fd = os.dup(stage_fd)
    try:
        for idx, part in enumerate(rel_parts[:-1]):
            try:
                st = os.lstat(part, dir_fd=cur_fd)
            except FileNotFoundError:
                return
            except OSError as exc:
                raise _map_os_error(exc, f"cannot stat {'/'.join(rel_parts[: idx + 1])}") from exc
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                raise StateTransferError(
                    "restore_differs",
                    f"path component {'/'.join(rel_parts[: idx + 1])!r} is a symlink or non-directory",
                )
            try:
                next_fd = os.open(part, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=cur_fd)
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise StateTransferError(
                        "restore_differs",
                        f"path component {'/'.join(rel_parts[: idx + 1])!r} is a symlink or non-directory",
                    ) from exc
                raise _map_os_error(exc, f"cannot open directory {'/'.join(rel_parts[: idx + 1])}") from exc
            os.close(cur_fd)
            cur_fd = next_fd

        leaf_dir = rel_parts[-1]
        full_rel = "/".join(rel_parts)
        try:
            leaf_st = os.lstat(leaf_dir, dir_fd=cur_fd)
        except FileNotFoundError:
            return
        except OSError as exc:
            raise _map_os_error(exc, f"cannot stat {full_rel}") from exc
        if stat.S_ISLNK(leaf_st.st_mode) or not stat.S_ISDIR(leaf_st.st_mode):
            raise StateTransferError(
                "restore_differs",
                f"path component {full_rel!r} is a symlink or non-directory",
            )
        try:
            target_fd = os.open(leaf_dir, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=cur_fd)
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                raise StateTransferError(
                    "restore_differs",
                    f"path component {full_rel!r} is a symlink or non-directory",
                ) from exc
            raise _map_os_error(exc, f"cannot open directory {full_rel}") from exc

        def _clear_contents(dir_fd: int, sub_prefix: str) -> None:
            for name in sorted(os.listdir(dir_fd)):
                entry_rel = f"{sub_prefix}/{name}" if sub_prefix else name
                st = os.lstat(name, dir_fd=dir_fd)
                if stat.S_ISLNK(st.st_mode):
                    if entry_rel in protected_paths:
                        raise StateTransferError(
                            "restore_differs",
                            f"restored target path already exists as symlink: {full_rel}/{entry_rel}",
                        )
                    os.unlink(name, dir_fd=dir_fd)
                    continue
                if stat.S_ISDIR(st.st_mode):
                    try:
                        sub_fd = os.open(name, os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW, dir_fd=dir_fd)
                    except OSError as exc:
                        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                            raise StateTransferError(
                                "restore_differs",
                                f"path component '{full_rel}/{entry_rel}' is a symlink or non-directory",
                            ) from exc
                        raise _map_os_error(exc, f"cannot open directory {full_rel}/{entry_rel}") from exc
                    try:
                        _clear_contents(sub_fd, entry_rel)
                    finally:
                        os.close(sub_fd)
                    os.rmdir(name, dir_fd=dir_fd)
                else:
                    os.unlink(name, dir_fd=dir_fd)

        try:
            _clear_contents(target_fd, "")
        finally:
            os.close(target_fd)
        os.rmdir(leaf_dir, dir_fd=cur_fd)
    finally:
        os.close(cur_fd)


def _restore_file_nofollow(
    stage_fd: int,
    stage_dir: Path,
    dst_parts: list[str],
    snap_root_fd: int,
    snap_rel: str,
    entry: dict[str, Any],
    *,
    dir_modes: dict[int, int] | None = None,
    allow_equal_tracked: bool = False,
    git_timeout: float = DEFAULT_GIT_TIMEOUT_SECONDS,
) -> None:
    """Restore one snapshot file into ``stage_fd`` using only ``dir_fd`` and ``O_NOFOLLOW``."""
    dst_rel = "/".join(dst_parts)
    leaf = dst_parts[-1]
    final_mode = int(entry["mode"], 8)

    parent_fd = _ensure_dir_fd_nofollow(stage_fd, dst_parts[:-1], dir_modes=dir_modes)
    try:
        try:
            src_fd = _open_rel_nofollow(snap_root_fd, snap_rel)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise StateTransferError("restore_differs", f"snapshot file became a symlink: {snap_rel}") from exc
            raise _map_os_error(exc, f"cannot open snapshot file {snap_rel}") from exc

        try:
            src_st = os.fstat(src_fd)
            if not stat.S_ISREG(src_st.st_mode):
                raise StateTransferError("restore_differs", f"snapshot entry is not a regular file: {snap_rel}")

            try:
                dst_fd = os.open(
                    leaf,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                    0o600,
                    dir_fd=parent_fd,
                )
            except FileExistsError:
                if not allow_equal_tracked:
                    raise StateTransferError(
                        "restore_differs",
                        f"restored target path already exists: {dst_rel}",
                    ) from None

                try:
                    existing_st = os.lstat(leaf, dir_fd=parent_fd)
                except OSError as exc:
                    raise _map_os_error(exc, f"cannot stat existing target {dst_rel}") from exc
                if stat.S_ISLNK(existing_st.st_mode) or not stat.S_ISREG(existing_st.st_mode):
                    raise StateTransferError(
                        "restore_differs",
                        f"restored target path already exists as symlink or non-regular file: {dst_rel}",
                    ) from None

                tracked = _git_tracked_files(stage_dir, timeout_s=git_timeout)
                if dst_rel not in tracked:
                    raise StateTransferError(
                        "restore_differs",
                        f"untracked file already exists at restore target: {dst_rel}",
                    ) from None

                try:
                    ex_fd = os.open(leaf, os.O_RDONLY | _O_NOFOLLOW | _O_NONBLOCK, dir_fd=parent_fd)
                except OSError as exc:
                    if exc.errno == errno.ELOOP:
                        raise StateTransferError("restore_differs", f"target path is a symlink: {dst_rel}") from exc
                    raise _map_os_error(exc, f"cannot read existing tracked file {dst_rel}") from exc
                try:
                    ex_fst = os.fstat(ex_fd)
                    if not stat.S_ISREG(ex_fst.st_mode):
                        raise StateTransferError("restore_differs", f"target path is not a regular file: {dst_rel}")
                    ex_size, ex_sha = _hash_and_size_fd(ex_fd)
                finally:
                    os.close(ex_fd)

                if ex_size != entry["size"] or ex_sha != entry["sha256"]:
                    raise StateTransferError(
                        "restore_differs",
                        f"branch-tracked file differs from snapshot copy: {dst_rel}",
                    ) from None

                # Branch tracks this exact content: replace it cleanly inside the staging folder.
                os.unlink(leaf, dir_fd=parent_fd)
                try:
                    dst_fd = os.open(
                        leaf,
                        os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                        0o600,
                        dir_fd=parent_fd,
                    )
                except OSError as exc:
                    if exc.errno in (errno.EEXIST, errno.ELOOP):
                        raise StateTransferError(
                            "restore_differs", f"conflict replacing tracked file {dst_rel}: {exc}"
                        ) from exc
                    raise _map_os_error(exc, f"cannot recreate tracked file {dst_rel}") from exc
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    raise StateTransferError("restore_differs", f"target path is a symlink: {dst_rel}") from exc
                raise _map_os_error(exc, f"cannot create restored file {dst_rel}") from exc

            try:
                size, digest = _stream_copy_fd_and_hash(src_fd, dst_fd)
                if size != entry["size"] or digest != entry["sha256"]:
                    raise StateTransferError(
                        "restore_differs", f"restored file digest differs from manifest: {snap_rel}"
                    )
                os.fchmod(dst_fd, final_mode)
                os.fsync(dst_fd)
            finally:
                os.close(dst_fd)
        finally:
            os.close(src_fd)
    finally:
        os.close(parent_fd)


def _restore_git_repo(
    stage_dir: Path,
    bundle_path: Path,
    manifest: dict[str, Any],
    *,
    git_timeout: float,
) -> None:
    bundle_entry = next((e for e in manifest["files"] if e["path"] == _BUNDLE_REL), None)
    if bundle_entry is None:
        raise StateTransferError("snapshot_invalid", f"manifest missing {_BUNDLE_REL}")

    snap_path = bundle_path.parent.parent
    private_bundle_name = ".workbay-restore-repo.bundle"
    private_bundle_path = stage_dir / private_bundle_name
    private_bundle_created = False

    stage_fd = os.open(os.fspath(stage_dir), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
    try:
        try:
            snap_root_fd = os.open(os.fspath(snap_path), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.ENOTDIR, errno.ENOENT):
                raise StateTransferError("restore_differs", f"snapshot root unavailable: {exc}") from exc
            raise _map_os_error(exc, f"cannot open snapshot root {snap_path}") from exc
        try:
            try:
                src_fd = _open_rel_nofollow(snap_root_fd, _BUNDLE_REL)
            except FileNotFoundError as exc:
                raise StateTransferError("restore_differs", f"snapshot bundle missing: {_BUNDLE_REL}") from exc
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise StateTransferError(
                        "restore_differs",
                        f"snapshot bundle path is a symlink or non-directory: {_BUNDLE_REL}",
                    ) from exc
                raise _map_os_error(exc, f"cannot open snapshot bundle {_BUNDLE_REL}") from exc
            try:
                src_st = os.fstat(src_fd)
                if not stat.S_ISREG(src_st.st_mode):
                    raise StateTransferError("restore_differs", f"snapshot bundle is not a regular file: {_BUNDLE_REL}")
                dst_fd = os.open(
                    private_bundle_name,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | _O_NOFOLLOW,
                    0o600,
                    dir_fd=stage_fd,
                )
                private_bundle_created = True
                try:
                    bundle_size, bundle_sha = _stream_copy_fd_and_hash(src_fd, dst_fd)
                    os.fchmod(dst_fd, 0o600)
                finally:
                    os.close(dst_fd)
            finally:
                os.close(src_fd)
        finally:
            os.close(snap_root_fd)

        if bundle_size != bundle_entry["size"] or bundle_sha != bundle_entry["sha256"]:
            raise StateTransferError("restore_differs", "bundle digest differs from checked manifest")

        object_format, pack_err = _inspect_bundle_pack(private_bundle_path)
        if pack_err is not None:
            raise StateTransferError("snapshot_invalid", f"bundle pack invalid: {pack_err}")

        init_args = ["init", "-q"]
        if object_format == "sha256":
            init_args.append("--object-format=sha256")
        init_args.append(os.fspath(stage_dir))
        proc_init = _run_git(init_args, timeout_s=git_timeout)
        if proc_init.returncode != 0:
            raise StateTransferError("git_failed", f"git init failed: {_git_stderr(proc_init)}")

        abs_private_bundle = os.path.abspath(os.fspath(private_bundle_path))
        proc_unbundle = _run_git(
            ["-C", os.fspath(stage_dir), "bundle", "unbundle", abs_private_bundle],
            timeout_s=git_timeout,
        )
        if proc_unbundle.returncode != 0:
            raise StateTransferError("git_failed", f"git bundle unbundle failed: {_git_stderr(proc_unbundle)}")

        os.unlink(private_bundle_name, dir_fd=stage_fd)
        private_bundle_created = False
    finally:
        if private_bundle_created:
            try:
                os.unlink(private_bundle_name, dir_fd=stage_fd)
            except OSError:
                pass
        os.close(stage_fd)

    refs: dict[str, str] = manifest["refs"]
    symrefs: dict[str, str] = manifest["symrefs"]
    update_chunks: list[bytes] = []
    for ref_name, oid in sorted(refs.items()):
        if ref_name == "HEAD" or ref_name in symrefs:
            continue
        update_chunks.append(f"create {ref_name}\0{oid}\0".encode("utf-8"))
    if update_chunks:
        proc_refs = _run_git(
            ["-C", os.fspath(stage_dir), "update-ref", "--stdin", "-z"],
            input_bytes=b"".join(update_chunks),
            timeout_s=git_timeout,
        )
        if proc_refs.returncode != 0:
            raise StateTransferError("git_failed", f"git update-ref failed: {_git_stderr(proc_refs)}")

    for sym_name, sym_target in sorted(symrefs.items()):
        proc_symref = _run_git(
            ["-C", os.fspath(stage_dir), "symbolic-ref", sym_name, sym_target],
            timeout_s=git_timeout,
        )
        if proc_symref.returncode != 0:
            raise StateTransferError(
                "git_failed",
                f"git symbolic-ref {sym_name} {sym_target} failed: {_git_stderr(proc_symref)}",
            )

    head: dict[str, Any] = manifest["head"]
    head_ref: str | None = head["ref"]
    head_sha: str = head["sha"]
    if head_ref is not None:
        proc_sym = _run_git(
            ["-C", os.fspath(stage_dir), "symbolic-ref", "HEAD", head_ref],
            timeout_s=git_timeout,
        )
        if proc_sym.returncode != 0:
            raise StateTransferError("git_failed", f"git symbolic-ref HEAD failed: {_git_stderr(proc_sym)}")
        proc_reset = _run_git(
            ["-C", os.fspath(stage_dir), "reset", "--hard", "-q", "HEAD"],
            timeout_s=git_timeout,
        )
        if proc_reset.returncode != 0:
            raise StateTransferError("git_failed", f"git reset --hard HEAD failed: {_git_stderr(proc_reset)}")
    else:
        proc_co = _run_git(
            ["-C", os.fspath(stage_dir), "checkout", "--detach", "--force", "-q", head_sha],
            timeout_s=git_timeout,
        )
        if proc_co.returncode != 0:
            raise StateTransferError("git_failed", f"git checkout --detach failed: {_git_stderr(proc_co)}")

    proc_status = _run_git(
        ["-C", os.fspath(stage_dir), "status", "--porcelain"],
        timeout_s=git_timeout,
    )
    if proc_status.returncode != 0:
        raise StateTransferError("git_failed", f"git status failed: {_git_stderr(proc_status)}")
    if proc_status.stdout.strip():
        raise StateTransferError(
            "restore_differs",
            f"restored working tree is not clean after checkout: {proc_status.stdout.decode('utf-8', errors='replace')!r}",
        )


def _remove_checkout_recovery_files(stage_fd: int) -> None:
    """Discard only SQLite sidecars from the checkout, never their link targets."""
    state_fd = _ensure_dir_fd_nofollow(stage_fd, [".task-state"], dir_modes={0: 0o700})
    try:
        for name in _DB_RECOVERY_NAMES:
            try:
                mode = os.stat(name, dir_fd=state_fd, follow_symlinks=False).st_mode
                if not (stat.S_ISREG(mode) or stat.S_ISLNK(mode)):
                    raise StateTransferError("restore_differs", f"unexpected recovery entry: {name}")
                os.unlink(name, dir_fd=state_fd)
            except FileNotFoundError:
                continue
    finally:
        os.close(state_fd)


def _restore_database_file(
    stage_dir: Path,
    snap_path: Path,
    db_entry: dict[str, Any],
) -> None:
    stage_fd = os.open(os.fspath(stage_dir), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
    try:
        _remove_checkout_recovery_files(stage_fd)
        snap_root_fd = os.open(os.fspath(snap_path), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
        try:
            _restore_file_nofollow(
                stage_fd,
                stage_dir,
                [".task-state", "handoff.db"],
                snap_root_fd,
                _DB_REL,
                db_entry,
                dir_modes={0: 0o700},
                allow_equal_tracked=True,
            )
        finally:
            os.close(snap_root_fd)
    finally:
        os.close(stage_fd)


def _protected_subpaths(file_entries: list[dict[str, Any]], snap_prefix: str) -> frozenset[str]:
    """Return every captured relative path and ancestor dir inside ``snap_prefix``."""
    prefix_slash = snap_prefix + "/"
    out: set[str] = set()
    for entry in file_entries:
        rel: str = entry["path"]
        if not rel.startswith(prefix_slash):
            continue
        sub_parts = rel[len(prefix_slash) :].split("/")
        for i in range(1, len(sub_parts) + 1):
            out.add("/".join(sub_parts[:i]))
    return frozenset(out)


def _restore_auxiliary_files(
    stage_dir: Path,
    snap_path: Path,
    file_entries: list[dict[str, Any]],
) -> None:
    prefix_targets: list[tuple[str, list[str], dict[int, int] | None]] = [
        (_FILES_GIT_WORKBAY + "/", [".git", "workbay"], None),
        (_FILES_LANE_ORCHESTRATION + "/", ["config", "lane-orchestration"], None),
        (_FILES_REMOTE_JOBS + "/", [".task-state", "remote-jobs"], {0: 0o700}),
    ]
    stage_fd = os.open(os.fspath(stage_dir), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
    try:
        _clear_state_dir_nofollow(
            stage_fd,
            ["config", "lane-orchestration"],
            _protected_subpaths(file_entries, _FILES_LANE_ORCHESTRATION),
        )
        _clear_state_dir_nofollow(
            stage_fd,
            [".task-state", "remote-jobs"],
            _protected_subpaths(file_entries, _FILES_REMOTE_JOBS),
        )

        snap_root_fd = os.open(os.fspath(snap_path), os.O_RDONLY | _O_DIRECTORY | _O_NOFOLLOW)
        try:
            for entry in file_entries:
                rel: str = entry["path"]
                if rel in (_DB_REL, _BUNDLE_REL):
                    continue
                base_parts: list[str] | None = None
                sub_rel = ""
                dir_modes: dict[int, int] | None = None
                for prefix, target_parts, modes in prefix_targets:
                    if rel.startswith(prefix):
                        base_parts = target_parts
                        sub_rel = rel[len(prefix) :]
                        dir_modes = modes
                        break
                if base_parts is None:
                    raise StateTransferError("snapshot_invalid", f"unexpected file path in manifest: {rel}")

                dst_parts = [*base_parts, *sub_rel.split("/")]
                _restore_file_nofollow(
                    stage_fd,
                    stage_dir,
                    dst_parts,
                    snap_root_fd,
                    rel,
                    entry,
                    dir_modes=dir_modes,
                )
        finally:
            os.close(snap_root_fd)
    finally:
        os.close(stage_fd)


def _check_restored_state(
    stage_dir: Path,
    manifest: dict[str, Any],
    *,
    git_timeout: float,
) -> tuple[dict[str, int], dict[str, str]]:
    """Compare restored table row counts, refs, symrefs, and HEAD with the manifest before rename."""
    restored_db = stage_dir / ".task-state" / "handoff.db"
    try:
        # Immutable SQLite reads ignore recovery files that a normal open would use.
        for name in _DB_RECOVERY_NAMES:
            try:
                os.lstat(restored_db.parent / name)
            except FileNotFoundError:
                continue
            raise StateTransferError("restore_differs", f"unexpected recovery file: {name}")
        restored_tables = _count_tables_in_db(restored_db, immutable=True)
    except (sqlite3.Error, OSError) as exc:
        raise StateTransferError("restore_differs", f"restored database verification failed: {exc}") from exc
    if restored_tables != manifest["tables"]:
        raise StateTransferError(
            "restore_differs",
            f"restored table counts differ from manifest: expected {manifest['tables']!r}, got {restored_tables!r}",
        )

    restored_refs = _git_show_refs_with_head(stage_dir, timeout_s=git_timeout)
    if restored_refs != manifest["refs"]:
        raise StateTransferError(
            "restore_differs",
            f"restored git refs differ from manifest: expected {len(manifest['refs'])}, got {len(restored_refs)}",
        )

    restored_symrefs = _git_symrefs(stage_dir, timeout_s=git_timeout)
    if restored_symrefs != manifest["symrefs"]:
        raise StateTransferError(
            "restore_differs",
            f"restored symbolic refs differ from manifest: expected {manifest['symrefs']!r}, got {restored_symrefs!r}",
        )

    actual_head_ref = _git_symbolic_ref_head(stage_dir, timeout_s=git_timeout)
    actual_head_sha = _git_rev_parse_head(stage_dir, timeout_s=git_timeout)
    expected_head = manifest["head"]
    if actual_head_ref != expected_head["ref"] or actual_head_sha != expected_head["sha"]:
        raise StateTransferError(
            "restore_differs",
            f"restored HEAD differs from manifest: expected {expected_head!r}, "
            f"got {{'ref': {actual_head_ref!r}, 'sha': {actual_head_sha!r}}}",
        )

    return restored_tables, restored_refs


def restore_snapshot(
    path: Path | str,
    *,
    target: Path | str,
    git_timeout: float = DEFAULT_GIT_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Verify ``path`` and atomically restore it into missing or empty ``target``."""
    snap_path = _resolve_parent(path)
    target_path = _resolve_parent(target)
    if target_path.is_relative_to(snap_path) or (
        target_path.is_symlink() and Path(os.path.realpath(target_path)).is_relative_to(snap_path)
    ):
        raise StateTransferError("target_in_snapshot", f"restore target {target} is inside snapshot {path}")

    # 1. Target must be missing or an empty directory, touching nothing on failure.
    _ensure_target_missing_or_empty(target_path)

    # 2. Verify snapshot before writing anything, reading manifest.json ONCE (SECD-05).
    capture: list[dict[str, Any] | None] = []
    token = _VERIFY_MANIFEST_CAPTURE.set(capture)
    try:
        problems = verify_snapshot(snap_path, git_timeout=git_timeout)
    finally:
        _VERIFY_MANIFEST_CAPTURE.reset(token)
    if problems:
        summary = "; ".join(f"{p['code']}({p['item']}): {p['detail']}" for p in problems[:5])
        raise StateTransferError("snapshot_invalid", f"snapshot verification failed ({len(problems)}): {summary}")
    if not capture or capture[-1] is None:
        raise StateTransferError("snapshot_invalid", "snapshot verification did not return a validated manifest")
    manifest = capture[-1]

    files_by_path = {entry["path"]: entry for entry in manifest["files"]}

    # 3. Build in a sibling staging directory beside target, tracking newly created parent dirs.
    target_parent = target_path.parent
    created_parent_dirs: list[Path] = []
    dirs_to_sync: list[Path] = []
    try:
        created_parent_dirs, dirs_to_sync = _mkdir_parents_tracking(target_parent)
        stage_dir = Path(tempfile.mkdtemp(prefix=f".{target_path.name}.restore-tmp-", dir=os.fspath(target_parent)))
    except StateTransferError:
        _cleanup_empty_dirs(created_parent_dirs)
        raise
    except OSError as exc:
        _cleanup_empty_dirs(created_parent_dirs)
        raise _map_os_error(exc, f"cannot create restore staging directory beside {target_path}") from exc

    published = False
    try:
        if created_parent_dirs:
            _fsync_dirs(dirs_to_sync)

        _restore_git_repo(stage_dir, snap_path / "git" / "repo.bundle", manifest, git_timeout=git_timeout)
        _restore_database_file(stage_dir, snap_path, files_by_path[_DB_REL])
        _restore_auxiliary_files(stage_dir, snap_path, manifest["files"])

        # 4. Compare restored row counts, refs, symrefs, and HEAD with manifest BEFORE syncing & rename.
        restored_tables, restored_refs = _check_restored_state(stage_dir, manifest, git_timeout=git_timeout)

        # 5. Fsync every regular file in the restored tree, then every folder bottom-up (DATA-16).
        _fsync_tree(stage_dir)

        # 6. Re-check target is still missing or empty, then publish with one rename.
        _ensure_target_missing_or_empty(target_path)
        try:
            _atomic_rename(stage_dir, target_path)
            published = True
        except OSError as exc:
            if exc.errno in (errno.EEXIST, errno.ENOTEMPTY, errno.ENOTDIR):
                raise StateTransferError("target_not_empty", f"restore target became non-empty: {target_path}") from exc
            raise _map_os_error(exc, f"failed to publish restored repository to {target_path}") from exc

        try:
            _fsync_dirs(dirs_to_sync)
        except OSError as exc:
            raise _map_os_error(
                exc,
                f"target exists at {target_path} but was not confirmed on the disk "
                f"(failed to fsync target parent {target_parent})",
            ) from exc

        return {
            "tables": restored_tables,
            "refs": restored_refs,
            "target": str(target_path),
        }
    except StateTransferError:
        if not published:
            _rmtree_safe(stage_dir)
            _cleanup_empty_dirs(created_parent_dirs)
        raise
    except OSError as exc:
        if not published:
            _rmtree_safe(stage_dir)
            _cleanup_empty_dirs(created_parent_dirs)
        raise _map_os_error(exc, "snapshot restore failed") from exc
    except BaseException:
        if not published:
            _rmtree_safe(stage_dir)
            _cleanup_empty_dirs(created_parent_dirs)
        raise


# ---------------------------------------------------------------------------
# Command line interface
# ---------------------------------------------------------------------------


def _emit_json_line(payload: dict[str, Any]) -> None:
    line = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    try:
        line.encode("utf-8")
    except UnicodeEncodeError:
        line = json.dumps(payload, separators=(",", ":"), ensure_ascii=True)
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


class _JsonArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise StateTransferError("io_failed", f"invalid arguments: {message}")


def _build_parser() -> argparse.ArgumentParser:
    parser = _JsonArgumentParser(
        prog="python -m workbay_orchestrator_mcp.orchestration.state_transfer",
        description="Create, verify, and restore consistent WorkBay state snapshots.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_snap = sub.add_parser("snapshot", help="Create a consistent state snapshot.")
    p_snap.add_argument("--repo", required=True, help="Path to the WorkBay Git repository root.")
    p_snap.add_argument(
        "--state-dir",
        default=None,
        help="Path to the WorkBay state directory (default: <repo>/.task-state).",
    )
    p_snap.add_argument("--out", required=True, help="Destination snapshot directory (must not exist).")
    p_snap.add_argument(
        "--db-timeout",
        type=float,
        default=DEFAULT_DB_TIMEOUT_SECONDS,
        help=f"Maximum seconds to wait for the SQLite database copy (default: {DEFAULT_DB_TIMEOUT_SECONDS:g}).",
    )

    p_ver = sub.add_parser("verify", help="Verify an existing state snapshot.")
    p_ver.add_argument("path", help="Path to the snapshot directory.")

    p_res = sub.add_parser("restore", help="Verify and restore a snapshot into a target directory.")
    p_res.add_argument("path", help="Path to the snapshot directory.")
    p_res.add_argument("--target", required=True, help="Destination directory (missing or empty).")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
        if args.command == "snapshot":
            out_path = _resolve_parent(args.out)
            state_dir = Path(args.state_dir) if args.state_dir is not None else Path(args.repo) / ".task-state"
            manifest = create_snapshot(
                repo=Path(args.repo),
                state_dir=state_dir,
                out=out_path,
                db_timeout=args.db_timeout,
            )
            _emit_json_line({"ok": True, "path": str(out_path), **manifest})
            return 0
        if args.command == "verify":
            problems = verify_snapshot(Path(args.path))
            if not problems:
                _emit_json_line({"ok": True, "problems": []})
                return 0
            _emit_json_line({"ok": False, "problems": problems})
            return 1
        if args.command == "restore":
            result = restore_snapshot(Path(args.path), target=Path(args.target))
            _emit_json_line({"ok": True, **result})
            return 0
        raise StateTransferError("io_failed", f"unknown command: {args.command!r}")
    except StateTransferError as exc:
        _emit_json_line({"ok": False, "code": exc.code, "detail": exc.detail})
        return 1
    except OSError as exc:
        err = _map_os_error(exc, "unexpected I/O error")
        _emit_json_line({"ok": False, "code": err.code, "detail": err.detail})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
