#!/usr/bin/env python3
"""Share disk blocks of large identical files with the main checkout on APFS.

Called from the ``post-checkout`` git hook right after ``git worktree add``
(when the previous HEAD consists of zeros only and ``is_branch_checkout`` is
``1``). On macOS APFS, clones eligible tracked files from the main checkout
into a private temporary directory inside the linked worktree's own git
directory, verifies identical bytes and metadata, atomically swaps each file
into place, and refreshes the git index.

One limit stays: a program that had a file open for writing before the exchange
and writes only after the last check writes into the old file, which is removed.

Always returns 0 and never raises to the caller.
"""

from __future__ import annotations

import contextlib
import ctypes
import errno
import math
import os
import signal
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Sequence
from enum import Enum

_MIN_FILE_SIZE = 16 * 1024
_COMPARE_CHUNK_SIZE = 64 * 1024
_DEFAULT_BUDGET_SECONDS = 15.0
_REFRESH_THRESHOLD_BYTES = 128 * 1024 * 1024
_REFRESH_TIMEOUT_SECONDS = 15.0
_REFRESH_KILL_GRACE_SECONDS = 3.0
_MAX_SWAP_BACK_ATTEMPTS = 16
_BUDGET_ENV_VAR = "WORKBAY_WORKTREE_SHARE_SECONDS"

_CLONE_NOFOLLOW = 1
_XATTR_NOFOLLOW = 1
_RENAME_SWAP = 2
_ALLOWED_XATTRS = frozenset({b"com.apple.provenance"})
_ALLOWED_GIT_MODES = frozenset({b"100644", b"100755"})
_STOP_ERRNOS = frozenset(
    {
        errno.ENOTSUP,
        errno.EOPNOTSUPP,
        errno.ENOSYS,
        errno.EXDEV,
        errno.ENOSPC,
    }
)

_DARWIN_LIBC_CACHE: list[ctypes.CDLL] = []


class _CompareResult(Enum):
    EQUAL = "equal"
    DIFFERENT = "different"
    TIMED_OUT = "timed_out"


class _ListTimedOutError(Exception):
    """The time budget ran out while the list of candidates was being made."""


class _FileOutcome(Enum):
    SHARED = "shared"
    SKIPPED = "skipped"
    TIMED_OUT = "timed_out"
    FATAL = "fatal"


def _load_darwin_libc() -> ctypes.CDLL:
    if _DARWIN_LIBC_CACHE:
        return _DARWIN_LIBC_CACHE[0]
    try:
        libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        libc.listxattr.argtypes = [
            ctypes.c_char_p,
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_int,
        ]
        libc.listxattr.restype = ctypes.c_ssize_t
        libc.clonefile.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_uint32,
        ]
        libc.clonefile.restype = ctypes.c_int
        libc.renamex_np.argtypes = [
            ctypes.c_char_p,
            ctypes.c_char_p,
            ctypes.c_uint,
        ]
        libc.renamex_np.restype = ctypes.c_int
    except (OSError, AttributeError) as exc:
        raise OSError(errno.ENOTSUP, os.strerror(errno.ENOTSUP)) from exc
    _DARWIN_LIBC_CACHE.append(libc)
    return libc


def _clone_file(
    source: str | bytes | os.PathLike[str],
    target: str | bytes | os.PathLike[str],
) -> None:
    """Clone ``source`` to non-existent ``target`` via macOS ``clonefile``.

    Refuses with ``EPERM`` when ``source`` carries any extended attribute other
    than ``com.apple.provenance``. Raises ``OSError`` with ``ENOTSUP`` on
    non-macOS platforms.
    """
    if sys.platform != "darwin":
        raise OSError(errno.ENOTSUP, os.strerror(errno.ENOTSUP))
    libc = _load_darwin_libc()
    src_bytes = os.fsencode(source)
    dst_bytes = os.fsencode(target)
    if b"\x00" in src_bytes or b"\x00" in dst_bytes:
        raise OSError(errno.EINVAL, os.strerror(errno.EINVAL))

    for _ in range(4):
        ctypes.set_errno(0)
        size = libc.listxattr(src_bytes, None, 0, _XATTR_NOFOLLOW)
        if size < 0:
            err = ctypes.get_errno() or errno.EIO
            raise OSError(err, os.strerror(err), source)
        if size == 0:
            break
        buf = ctypes.create_string_buffer(size)
        ctypes.set_errno(0)
        actual = libc.listxattr(src_bytes, buf, size, _XATTR_NOFOLLOW)
        if actual < 0:
            err = ctypes.get_errno() or errno.EIO
            if err == errno.ERANGE:
                continue
            raise OSError(err, os.strerror(err), source)
        names = [name for name in buf.raw[:actual].split(b"\x00") if name]
        if any(name not in _ALLOWED_XATTRS for name in names):
            raise OSError(errno.EPERM, os.strerror(errno.EPERM), source)
        break
    else:
        raise OSError(errno.EPERM, os.strerror(errno.EPERM), source)

    ctypes.set_errno(0)
    rc = libc.clonefile(src_bytes, dst_bytes, _CLONE_NOFOLLOW)
    if rc != 0:
        err = ctypes.get_errno() or errno.EIO
        raise OSError(err, os.strerror(err), source, None, target)


def _swap_files(
    first: str | bytes | os.PathLike[str],
    second: str | bytes | os.PathLike[str],
) -> None:
    """Atomically exchange ``first`` and ``second`` via macOS ``renamex_np``.

    Raises ``OSError`` with ``ENOTSUP`` on non-macOS platforms.
    """
    if sys.platform != "darwin":
        raise OSError(errno.ENOTSUP, os.strerror(errno.ENOTSUP))
    libc = _load_darwin_libc()
    first_bytes = os.fsencode(first)
    second_bytes = os.fsencode(second)
    if b"\x00" in first_bytes or b"\x00" in second_bytes:
        raise OSError(errno.EINVAL, os.strerror(errno.EINVAL))

    ctypes.set_errno(0)
    rc = libc.renamex_np(first_bytes, second_bytes, _RENAME_SWAP)
    if rc != 0:
        err = ctypes.get_errno() or errno.EIO
        raise OSError(err, os.strerror(err), first, None, second)


def _is_zero_oid(value: str) -> bool:
    return len(value) in (40, 64) and all(ch == "0" for ch in value)


def _parse_budget_seconds(raw: str | None) -> float:
    if raw is None:
        return _DEFAULT_BUDGET_SECONDS
    text = raw.strip()
    if not text:
        return _DEFAULT_BUDGET_SECONDS
    try:
        value = float(text)
    except ValueError:
        return _DEFAULT_BUDGET_SECONDS
    if not math.isfinite(value) or value < 0.0:
        return _DEFAULT_BUDGET_SECONDS
    return value


def _git_env() -> dict[str, str]:
    return {key: value for key, value in os.environ.items() if not key.startswith("GIT_") or key == "GIT_EXEC_PATH"}


def _signal_process_group(proc: subprocess.Popen[bytes], sig: int) -> None:
    try:
        os.killpg(proc.pid, sig)
    except OSError:
        with contextlib.suppress(OSError):
            proc.send_signal(sig)


def _run_git(args: Sequence[str], cwd: str, timeout: float) -> bytes | None:
    if timeout <= 0.0:
        return None
    try:
        proc = subprocess.Popen(  # noqa: S603
            ["git", *args],  # noqa: S607
            cwd=cwd,
            env=_git_env(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError:
        return None

    try:
        stdout, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        _signal_process_group(proc, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.communicate(timeout=1.0)
        return None
    except OSError:
        _signal_process_group(proc, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=1.0)
        return None
    finally:
        if proc.stdout is not None:
            with contextlib.suppress(OSError):
                proc.stdout.close()

    if proc.returncode != 0:
        return None
    return stdout


def _safe_unlink(path: str) -> None:
    with contextlib.suppress(OSError):
        os.unlink(path)


def _lstat_or_none(path: str) -> os.stat_result | None:
    try:
        return os.lstat(path)
    except OSError:
        return None


def _file_flags(st: os.stat_result) -> int:
    """Return the BSD file flags, or 0 where the platform has none."""
    return getattr(st, "st_flags", 0)


def _file_identity(st: os.stat_result) -> tuple[int, ...]:
    """Identify a file together with its rights, so that a late ``chmod`` counts as a change."""
    return (
        st.st_mode,  # file type and all twelve permission bits
        st.st_dev,
        st.st_ino,
        st.st_size,
        st.st_mtime_ns,
        st.st_uid,
        st.st_gid,
        _file_flags(st),
    )


def _matches_identity(st: os.stat_result, expected: tuple[int, ...]) -> bool:
    return _file_identity(st) == expected


def _open_regular_readonly(path: str) -> tuple[int, os.stat_result] | None:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
    except OSError:
        with contextlib.suppress(OSError):
            os.close(fd)
        return None
    if not stat.S_ISREG(st.st_mode):
        with contextlib.suppress(OSError):
            os.close(fd)
        return None
    return fd, st


def _read_chunk(fd: int, size: int) -> bytes:
    chunks: list[bytes] = []
    remaining = size
    while remaining > 0:
        data = os.read(fd, remaining)
        if not data:
            break
        chunks.append(data)
        remaining -= len(data)
    if not chunks:
        return b""
    if len(chunks) == 1:
        return chunks[0]
    return b"".join(chunks)


def _compare_fds(fd_a: int, fd_b: int, deadline: float) -> _CompareResult:
    while True:
        if time.monotonic() >= deadline:
            return _CompareResult.TIMED_OUT
        chunk_a = _read_chunk(fd_a, _COMPARE_CHUNK_SIZE)
        chunk_b = _read_chunk(fd_b, _COMPARE_CHUNK_SIZE)
        if chunk_a != chunk_b:
            return _CompareResult.DIFFERENT
        if not chunk_a:
            return _CompareResult.EQUAL


def _parse_main_worktree(porcelain_bytes: bytes) -> str | None:
    first_block = porcelain_bytes.split(b"\n\n", 1)[0]
    main_path_bytes: bytes | None = None
    for line in first_block.split(b"\n"):
        if line == b"bare":
            return None
        if line.startswith(b"worktree "):
            main_path_bytes = line[len(b"worktree ") :]
    if not main_path_bytes:
        return None
    return os.fsdecode(main_path_bytes)


def _discover_worktree(cwd: str, deadline: float) -> tuple[str, str, str] | None:
    """Return ``(worktree_root, git_dir, main_root)`` if eligible, else ``None``."""
    rem = deadline - time.monotonic()
    rev_out = _run_git(
        ["rev-parse", "--absolute-git-dir", "--git-common-dir", "--show-toplevel"],
        cwd=cwd,
        timeout=rem,
    )
    if rev_out is None:
        return None
    lines = rev_out.splitlines()
    if len(lines) != 3 or not all(lines):
        return None

    git_dir = os.fsdecode(lines[0])
    common_dir_raw = os.fsdecode(lines[1])
    worktree_root = os.fsdecode(lines[2])
    common_dir = common_dir_raw if os.path.isabs(common_dir_raw) else os.path.join(cwd, common_dir_raw)

    if os.path.realpath(git_dir) == os.path.realpath(common_dir):
        return None

    rem = deadline - time.monotonic()
    wt_out = _run_git(["worktree", "list", "--porcelain"], cwd=worktree_root, timeout=rem)
    if wt_out is None:
        return None
    main_root = _parse_main_worktree(wt_out)
    if main_root is None:
        return None
    if os.path.realpath(main_root) == os.path.realpath(worktree_root):
        return None

    try:
        wt_root_st = os.stat(worktree_root)
        main_root_st = os.stat(main_root)
    except OSError:
        return None
    if wt_root_st.st_dev != main_root_st.st_dev:
        return None

    return worktree_root, git_dir, main_root


def _collect_candidates(
    worktree_root: str,
    main_root: str,
    deadline: float,
) -> list[tuple[int, str, str, str]] | None:
    """List the files worth sharing, biggest first; ``None`` when git gives no list.

    Raises ``_ListTimedOutError`` when ``deadline`` passes before the last entry.
    """
    rem = deadline - time.monotonic()
    ls_out = _run_git(["ls-files", "-s", "-z"], cwd=worktree_root, timeout=rem)
    if ls_out is None:
        return None

    candidates: list[tuple[int, str, str, str]] = []
    for entry in ls_out.split(b"\x00"):
        if not entry:
            continue
        if time.monotonic() >= deadline:
            raise _ListTimedOutError
        meta, sep, rel_bytes = entry.partition(b"\t")
        if not sep or not rel_bytes:
            continue
        parts = meta.split(b" ")
        if len(parts) != 3:
            continue
        mode_b, _oid_b, stage_b = parts
        if mode_b not in _ALLOWED_GIT_MODES or stage_b != b"0":
            continue
        if rel_bytes.startswith(b"/") or b".." in rel_bytes.split(b"/"):
            continue

        rel_str = os.fsdecode(rel_bytes)
        wt_path = os.path.join(worktree_root, rel_str)
        main_path = os.path.join(main_root, rel_str)

        wt_st = _lstat_or_none(wt_path)
        main_st = _lstat_or_none(main_path)
        if wt_st is None or main_st is None:
            continue
        if not (stat.S_ISREG(wt_st.st_mode) and stat.S_ISREG(main_st.st_mode)):
            continue
        if wt_st.st_size != main_st.st_size or wt_st.st_size < _MIN_FILE_SIZE:
            continue
        if wt_st.st_uid != main_st.st_uid:
            continue
        if (wt_st.st_dev, wt_st.st_ino) == (main_st.st_dev, main_st.st_ino):
            continue
        if wt_st.st_nlink != 1:
            continue
        if _file_flags(wt_st) or _file_flags(main_st):
            continue

        candidates.append((wt_st.st_size, rel_str, wt_path, main_path))

    candidates.sort(key=lambda item: (-item[0], item[1]))
    return candidates


def _clone_matches_worktree_meta(clone_st: os.stat_result, wt_st: os.stat_result) -> bool:
    if clone_st.st_size != wt_st.st_size:
        return False
    if clone_st.st_uid != wt_st.st_uid or clone_st.st_gid != wt_st.st_gid:
        return False
    return getattr(clone_st, "st_flags", None) == getattr(wt_st, "st_flags", None)


def _restore_after_late_change(
    clone_path: str,
    wt_path: str,
    put_in_id: tuple[int, ...],
) -> tuple[_FileOutcome, int | None]:
    expected_out_id = put_in_id
    for _ in range(_MAX_SWAP_BACK_ATTEMPTS):
        curr_st = _lstat_or_none(clone_path)
        if curr_st is None:
            return _FileOutcome.SKIPPED, None
        putting_in_id = _file_identity(curr_st)
        try:
            _swap_files(clone_path, wt_path)
        except OSError as exc:
            fatal_errno = exc.errno if exc.errno in _STOP_ERRNOS else None
            with contextlib.suppress(OSError):
                os.replace(clone_path, wt_path)
            if fatal_errno is not None:
                return _FileOutcome.FATAL, fatal_errno
            return _FileOutcome.SKIPPED, None

        back_st = _lstat_or_none(clone_path)
        if back_st is not None and _matches_identity(back_st, expected_out_id):
            _safe_unlink(clone_path)
            return _FileOutcome.SKIPPED, None
        expected_out_id = putting_in_id

    with contextlib.suppress(OSError):
        os.replace(clone_path, wt_path)
    return _FileOutcome.SKIPPED, None


def _share_one_file(
    wt_path: str,
    main_path: str,
    clone_path: str,
    deadline: float,
) -> tuple[_FileOutcome, int, int | None]:
    if time.monotonic() >= deadline:
        return _FileOutcome.TIMED_OUT, 0, None

    opened_wt = _open_regular_readonly(wt_path)
    if opened_wt is None:
        return _FileOutcome.SKIPPED, 0, None
    wt_fd, wt_st = opened_wt
    clone_fd: int | None = None
    keep_clone_for_swap = False

    try:
        if wt_st.st_size < _MIN_FILE_SIZE or wt_st.st_nlink != 1:
            return _FileOutcome.SKIPPED, 0, None

        main_st = _lstat_or_none(main_path)
        if main_st is None or not stat.S_ISREG(main_st.st_mode):
            return _FileOutcome.SKIPPED, 0, None
        if main_st.st_size != wt_st.st_size or main_st.st_uid != wt_st.st_uid:
            return _FileOutcome.SKIPPED, 0, None
        if (wt_st.st_dev, wt_st.st_ino) == (main_st.st_dev, main_st.st_ino):
            return _FileOutcome.SKIPPED, 0, None
        # A clone inherits flags, and one like uchg would lock it in place. Look
        # again here: a flag can be set after the list was made.
        if _file_flags(wt_st) or _file_flags(main_st):
            return _FileOutcome.SKIPPED, 0, None

        try:
            _clone_file(main_path, clone_path)
        except OSError as exc:
            if exc.errno in _STOP_ERRNOS:
                return _FileOutcome.FATAL, 0, exc.errno
            return _FileOutcome.SKIPPED, 0, None

        opened_clone = _open_regular_readonly(clone_path)
        if opened_clone is None:
            return _FileOutcome.SKIPPED, 0, None
        clone_fd, clone_st = opened_clone

        if not _clone_matches_worktree_meta(clone_st, wt_st):
            return _FileOutcome.SKIPPED, 0, None

        try:
            cmp_result = _compare_fds(wt_fd, clone_fd, deadline)
        except OSError:
            return _FileOutcome.SKIPPED, 0, None
        if cmp_result is _CompareResult.TIMED_OUT:
            return _FileOutcome.TIMED_OUT, 0, None
        if cmp_result is not _CompareResult.EQUAL:
            return _FileOutcome.SKIPPED, 0, None

        try:
            wt_after = os.fstat(wt_fd)
        except OSError:
            return _FileOutcome.SKIPPED, 0, None
        expected_wt_id = _file_identity(wt_st)
        if _file_identity(wt_after) != expected_wt_id or wt_after.st_nlink != 1:
            return _FileOutcome.SKIPPED, 0, None

        keep_clone_for_swap = True
    finally:
        if clone_fd is not None:
            with contextlib.suppress(OSError):
                os.close(clone_fd)
        with contextlib.suppress(OSError):
            os.close(wt_fd)
        if not keep_clone_for_swap:
            _safe_unlink(clone_path)

    if time.monotonic() >= deadline:
        _safe_unlink(clone_path)
        return _FileOutcome.TIMED_OUT, 0, None

    try:
        os.chmod(clone_path, stat.S_IMODE(wt_st.st_mode))
        os.utime(clone_path, ns=(wt_st.st_atime_ns, wt_st.st_mtime_ns))
        clone_ready_st = os.lstat(clone_path)
    except OSError:
        _safe_unlink(clone_path)
        return _FileOutcome.SKIPPED, 0, None

    put_in_id = _file_identity(clone_ready_st)

    try:
        _swap_files(clone_path, wt_path)
    except OSError as exc:
        _safe_unlink(clone_path)
        if exc.errno in _STOP_ERRNOS:
            return _FileOutcome.FATAL, 0, exc.errno
        return _FileOutcome.SKIPPED, 0, None

    out_st = _lstat_or_none(clone_path)
    if out_st is not None and _matches_identity(out_st, expected_wt_id) and out_st.st_nlink == 1:
        _safe_unlink(clone_path)
        return _FileOutcome.SHARED, wt_st.st_size, None

    outcome, fatal_errno = _restore_after_late_change(clone_path, wt_path, put_in_id)
    return outcome, 0, fatal_errno


def _refresh_index(worktree_root: str, git_dir: str) -> None:
    lock_path = os.path.join(git_dir, "index.lock")
    lock_existed_before = os.path.lexists(lock_path)

    try:
        proc = subprocess.Popen(
            ["git", "update-index", "-q", "--refresh"],  # noqa: S607
            cwd=worktree_root,
            env=_git_env(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    except OSError:
        return

    try:
        proc.wait(timeout=_REFRESH_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        _signal_process_group(proc, signal.SIGTERM)
        try:
            proc.wait(timeout=_REFRESH_KILL_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            _signal_process_group(proc, signal.SIGKILL)
            with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                proc.wait(timeout=2.0)
            if not lock_existed_before:
                _safe_unlink(lock_path)
    except OSError:
        _signal_process_group(proc, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=1.0)


def _format_bytes(num_bytes: int) -> str:
    if num_bytes < 1024:
        return f"{num_bytes} B"
    value = float(num_bytes)
    for unit in ("KiB", "MiB", "GiB", "TiB"):
        value /= 1024.0
        if value < 1024.0 or unit == "TiB":
            return f"{value:.1f} {unit}"
    return f"{num_bytes} B"


def _write_stderr_line(line: str) -> None:
    try:
        sys.stderr.write(line + "\n")
        sys.stderr.flush()
    except Exception:  # noqa: BLE001
        # Python flushes stderr again at exit and would turn a second failure into exit code 120.
        sys.stderr = None


def _emit_summary(files_shared: int, bytes_shared: int, *, timed_out: bool, enospc: bool) -> None:
    if not timed_out and not enospc and files_shared == 0:
        return
    if enospc and files_shared == 0 and not timed_out:
        return
    noun = "file" if files_shared == 1 else "files"
    size_str = _format_bytes(bytes_shared)
    if timed_out:
        msg = f"worktree-share: shared {files_shared} {noun} ({size_str}); stopped early (time limit reached)"
    elif enospc:
        msg = f"worktree-share: shared {files_shared} {noun} ({size_str}); stopped early (no space left on device)"
    else:
        msg = f"worktree-share: shared {files_shared} {noun} ({size_str})"
    _write_stderr_line(msg)


def _run(argv: Sequence[str]) -> None:
    if len(argv) < 3:
        return
    if not _is_zero_oid(argv[0]) or argv[2] != "1":
        return

    budget = _parse_budget_seconds(os.environ.get(_BUDGET_ENV_VAR))
    if budget == 0.0:
        return

    deadline = time.monotonic() + budget
    cwd = os.getcwd()
    discovered = _discover_worktree(cwd, deadline)
    if discovered is None:
        return
    worktree_root, git_dir, main_root = discovered

    try:
        candidates = _collect_candidates(worktree_root, main_root, deadline)
    except _ListTimedOutError:
        _emit_summary(0, 0, timed_out=True, enospc=False)
        return
    if not candidates:
        return

    try:
        tmp_dir = tempfile.mkdtemp(prefix=".workbay-share-", dir=git_dir)
    except OSError:
        return

    files_shared = 0
    bytes_shared = 0
    unindexed_bytes = 0
    needs_refresh = False
    timed_out = False
    stopped_enospc = False
    counter = 0

    try:
        for file_size, _rel, wt_path, main_path in candidates:
            if time.monotonic() >= deadline:
                timed_out = True
                break

            if unindexed_bytes > 0 and unindexed_bytes + file_size > _REFRESH_THRESHOLD_BYTES:
                _refresh_index(worktree_root, git_dir)
                unindexed_bytes = 0
                needs_refresh = False
                if time.monotonic() >= deadline:
                    timed_out = True
                    break

            counter += 1
            clone_path = os.path.join(tmp_dir, f"c-{counter}")
            outcome, shared_size, fatal_errno = _share_one_file(
                wt_path=wt_path,
                main_path=main_path,
                clone_path=clone_path,
                deadline=deadline,
            )
            if outcome is _FileOutcome.SHARED:
                files_shared += 1
                bytes_shared += shared_size
                unindexed_bytes += shared_size
                needs_refresh = True
                if unindexed_bytes >= _REFRESH_THRESHOLD_BYTES:
                    _refresh_index(worktree_root, git_dir)
                    unindexed_bytes = 0
                    needs_refresh = False
            elif outcome is _FileOutcome.TIMED_OUT:
                timed_out = True
                break
            elif outcome is _FileOutcome.FATAL:
                stopped_enospc = fatal_errno == errno.ENOSPC
                break
    finally:
        with contextlib.suppress(OSError):
            os.rmdir(tmp_dir)
        if needs_refresh:
            _refresh_index(worktree_root, git_dir)

    _emit_summary(
        files_shared,
        bytes_shared,
        timed_out=timed_out,
        enospc=stopped_enospc,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for the post-checkout worktree file-sharing hook."""
    try:
        args = sys.argv[1:] if argv is None else argv
        _run(args)
    except Exception as exc:  # noqa: BLE001
        _write_stderr_line(f"worktree-share: stopped by an unexpected error ({type(exc).__name__})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
