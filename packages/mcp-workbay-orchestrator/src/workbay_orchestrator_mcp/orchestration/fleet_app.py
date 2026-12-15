"""Ensure the Fleet LaunchAgent and start the native macOS client."""

from __future__ import annotations

import ctypes
import ctypes.util
import errno
import fcntl
import hashlib
import http.client
import json
import logging
import os
import re
import secrets
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path

from . import fleet_cli, fleet_launchd
from .fleet_cli import (
    _FLEET_PROBE_SECONDS,
    _fleet_path_matches,
    _FleetEndpoint,
    _launch_agent_owns_fleet,
    _probe_running_fleet,
)

_APP_NAME = "WorkBayFleetApp"
_APP_BIN_NAME = "workbay-fleet-app"
_PACKAGE_PATH = Path("apps/WorkBayFleet")
_BUILD_TIMEOUT = 300
_APP_PROBE_TIMEOUT = 15.0  # A fresh Mach-O inode can trigger AMFI and XProtect verification.
_MAX_APP_BYTES = 128 * 1024**2
_APP_CAPABILITIES = ("scoped_workspace_header", "scoped_state_dir_header", "scoped_role_header")
_APP_CAPABILITY_SENTINEL = (
    b'WORKBAY_FLEET_APP_CAPABILITIES_V1:{"scoped_workspace_header":true,'
    b'"scoped_state_dir_header":true,"scoped_role_header":true}'
)
_SCOPED_DAEMON_TIMEOUT = 15

# LaunchAgent owns the lifecycle. These actions apply only to a matching job.
_DAEMON_ACTIONS = {
    "running": None,
    "stopped": "restart",
    "loaded": "restart",
    "not_loaded": "restart",
}


def _checked_path(value: str | Path, field: str, *, directory: bool) -> Path:
    return fleet_launchd._checked_path(Path(value).absolute(), field, directory=directory)


def ensure_daemon_running(
    *, workspace_root: Path, port: int, unscoped_listener: _FleetEndpoint | None = None,
) -> dict:
    """Reuse a compatible service or perform one LaunchAgent lifecycle action."""
    status = fleet_launchd.manage_daemon("status", workspace_root=workspace_root, port=port)
    if status.get("ok") is not True:
        return status

    # The legacy snapshot probe already verified listener ownership and ledger.
    if unscoped_listener is not None and not unscoped_listener.legacy:
        if not (
            fleet_launchd._loaded_state_dir_matches(status, workspace_root)
            and fleet_launchd._daemon_owns_listener(status, workspace_root, port, timeout=_FLEET_PROBE_SECONDS)
        ):
            raise RuntimeError(
                f"The Fleet server on port {port} needs an upgrade for workspace, ledger, and role headers. "
                "Upgrade WorkBay Studio and restart that server, or pass `--port <other>`."
            )

    matches = (
        fleet_launchd.matching_daemon_port(status, workspace_root, port) is not None
        and fleet_launchd._state_dir_matches(workspace_root, status.get("state_dir_override"))
        and status.get("managed_startup") is not False
    )
    if matches:
        try:
            matches = status["executable"] == str(fleet_launchd._workbay_executable())
        except (OSError, fleet_launchd._LaunchdError):
            matches = False  # Let install report any executable lookup failure.
    action = _DAEMON_ACTIONS.get(status.get("state"), "install") if matches else "install"
    if action is None:
        if unscoped_listener is None:
            return status
        action = "restart"

    return fleet_launchd.manage_daemon(action, workspace_root=workspace_root, port=port, require_scoped_briefs=True)


def _require_executable(value: str | Path, field: str) -> Path:
    path = _checked_path(value, field, directory=False)
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"{field} must name an existing regular executable file: {path}")
    return path


def _executable(value: str | Path) -> Path | None:
    try:
        return _require_executable(value, "executable")
    except (OSError, ValueError):
        return None


def _find_package(module_dir: Path) -> Path | None:
    source_dir = module_dir.parent.parent
    # The app ships beside packages/ in an editable checkout. A wheel's
    # site-packages ancestry does not identify a WorkBay source checkout.
    if source_dir.parts[-3:] != ("packages", "mcp-workbay-orchestrator", "src"):
        return None
    try:
        package = _checked_path(source_dir.parents[2] / _PACKAGE_PATH, "Swift package", directory=True)
    except (OSError, ValueError):
        return None
    return package if package.is_dir() else None


def _path_executables(name: str):
    for entry in os.get_exec_path():
        directory = Path(entry)
        if directory.is_absolute() and (binary := _executable(directory / name)) is not None:
            yield binary


def _inspect_candidate(value: Path) -> tuple[Path | None, str | None]:
    """Return a usable candidate, or why an existing or unreadable one was refused."""
    try:
        os.lstat(value)
    except (FileNotFoundError, NotADirectoryError):
        return None, None  # Nothing installed here.
    except OSError as exc:
        # PATH entries are unvalidated input; repr() keeps control characters out of the terminal.
        return None, f"inaccessible WorkBayFleetApp candidate {str(value)!r}: {exc.strerror or type(exc).__name__}"
    try:
        return _require_executable(value, "WorkBayFleetApp candidate"), None
    except (OSError, ValueError) as exc:
        return None, str(exc)


def _iter_discovered_candidates() -> Iterator[tuple[Path | None, str | None]]:
    seen: set[Path] = set()
    local = (Path.home() / ".local/bin" / _APP_BIN_NAME).absolute()
    seen.add(local)
    yield _inspect_candidate(local)
    for entry in os.get_exec_path():
        directory = Path(entry)
        if not directory.is_absolute():
            continue
        for name in (_APP_NAME, _APP_BIN_NAME):
            candidate = (directory / name).absolute()
            if candidate in seen:
                continue
            seen.add(candidate)
            yield _inspect_candidate(candidate)


_QUARANTINE_XATTR = b"com.apple.quarantine"
_ENOATTR = 93  # macOS <sys/errno.h>; Python's errno module omits it.
_ABSENT_XATTR_ERRNOS = frozenset({_ENOATTR, errno.ENODATA})


_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_STAGE_PREFIX = "workbay-fleet-bin-"
_STAGE_NAME_RE = re.compile(rf"^{re.escape(_STAGE_PREFIX)}[0-9a-f]{{32}}$")
_LEASE_NAME = ".lease"
_STAGING_RECLAIM_LIMIT = 64
_PRE_LEASE_GRACE_SECONDS = 60
_LOGGER = logging.getLogger(__name__)
_ACL_TYPE_EXTENDED = 0x00000100  # macOS <sys/acl.h>
# No extended ACL, or a filesystem without ACL support. Anything else fails closed.
_ABSENT_ACL_ERRNOS = frozenset({errno.ENOENT, errno.ENOTSUP})


def _identity(info: os.stat_result) -> tuple[int, int]:
    return info.st_dev, info.st_ino


class _UntrustedStaging(PermissionError):
    """The staging location or staged copy could let another principal change it."""


def _darwin_acl_libc():
    try:
        libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
        libc.acl_get_fd_np, libc.acl_get_link_np, libc.acl_free  # noqa: B018 - resolve every symbol now
    except (OSError, AttributeError) as exc:
        raise _UntrustedStaging(f"cannot verify extended ACLs for Fleet app staging: {exc}") from exc
    libc.acl_get_fd_np.argtypes = [ctypes.c_int, ctypes.c_int]
    libc.acl_get_fd_np.restype = ctypes.c_void_p
    libc.acl_get_link_np.argtypes = [ctypes.c_char_p, ctypes.c_int]
    libc.acl_get_link_np.restype = ctypes.c_void_p
    libc.acl_free.argtypes = [ctypes.c_void_p]
    libc.acl_free.restype = ctypes.c_int
    return libc


def _acl_libc():
    """macOS extended ACLs can grant another principal write access; Linux has none here."""
    return _darwin_acl_libc() if sys.platform == "darwin" else None


def _require_no_extended_acl(target: int | str | Path, *, libc=None) -> None:
    """Refuse any ``ACL_TYPE_EXTENDED`` entry on an open descriptor or an unfollowed path.

    ``ENOENT`` (no ACL) and ``ENOTSUP`` (no ACL support) are the only accepted
    failures; any present ACL or other error raises PermissionError.
    """
    libc = _darwin_acl_libc() if libc is None else libc
    ctypes.set_errno(0)
    if isinstance(target, int):
        acl = libc.acl_get_fd_np(target, _ACL_TYPE_EXTENDED)
    else:
        acl = libc.acl_get_link_np(os.fsencode(target), _ACL_TYPE_EXTENDED)
    code = ctypes.get_errno()
    name = f"descriptor {target}" if isinstance(target, int) else str(target)
    if acl:
        libc.acl_free(acl)
        raise _UntrustedStaging(f"Fleet app staging refuses an extended ACL that can grant other access: {name}")
    if code not in _ABSENT_ACL_ERRNOS:
        raise _UntrustedStaging(code, f"cannot verify extended ACLs for Fleet app staging: {name}")


def _require_trusted_ancestors(directory: Path, *, libc=None) -> None:
    """No other principal may rename or replace an entry below ``directory``.

    Every component of the canonical path must be a real directory owned by us
    or root, and either closed to group/other writes or sticky. On macOS, no
    component may carry an extended ACL, which could grant another principal
    write access that the mode bits do not show.
    """
    libc = _acl_libc() if libc is None else libc
    uid = os.geteuid()
    for component in (*reversed(directory.parents), directory):
        info = os.lstat(component)
        mode = info.st_mode
        if (
            not stat.S_ISDIR(mode)
            or info.st_uid not in (0, uid)
            or (mode & 0o022 and not mode & stat.S_ISVTX)
        ):
            raise _UntrustedStaging(
                f"Fleet app staging requires a private or sticky directory owned by you or root: {component}"
            )
        if libc is not None:
            _require_no_extended_acl(component, libc=libc)


def _staging_parent() -> Path:
    parent = Path(tempfile.gettempdir()).resolve(strict=True)
    _require_trusted_ancestors(parent)
    return parent


def _open_staging_parent() -> tuple[Path, int]:
    """The verified staging parent and a descriptor bound to that directory."""
    parent = _staging_parent()
    fd = os.open(parent, _DIRECTORY_FLAGS)
    try:
        if not os.path.samestat(os.fstat(fd), os.lstat(parent)):
            raise PermissionError(f"Fleet app staging directory changed: {parent}")
    except BaseException:
        os.close(fd)
        raise
    return parent, fd


def _sha256_fd(fd: int) -> bytes:
    digest = hashlib.sha256()
    offset = 0
    while chunk := os.pread(fd, 1024**2, offset):
        digest.update(chunk)
        offset += len(chunk)
    return digest.digest()


@dataclass
class _Staging:
    """The verified entries below a staging parent, by identity."""

    parent_fd: int
    name: str
    directory_identity: tuple[int, int] | None = None
    executable_identity: tuple[int, int] | None = None
    lease_identity: tuple[int, int] | None = None


def _remove_staging(staging: _Staging) -> bool:
    """Remove only the verified staging directory, binary and lease.

    A changed directory or binary inode, or an unrecorded or changed lease, leaves everything in place.
    """
    try:
        if staging.directory_identity is None:
            return False
        if _identity(os.lstat(staging.name, dir_fd=staging.parent_fd)) != staging.directory_identity:
            return False
        directory_fd = os.open(staging.name, _DIRECTORY_FLAGS, dir_fd=staging.parent_fd)
        try:
            if _identity(os.fstat(directory_fd)) != staging.directory_identity:
                return False
            if staging.executable_identity is not None:
                binary = os.lstat(_APP_NAME, dir_fd=directory_fd)
                if not stat.S_ISREG(binary.st_mode) or _identity(binary) != staging.executable_identity:
                    return False
            lease: os.stat_result | None
            try:
                lease = os.lstat(_LEASE_NAME, dir_fd=directory_fd)
            except FileNotFoundError:
                if staging.lease_identity is not None:
                    return False
                lease = None
            if lease is not None and (not stat.S_ISREG(lease.st_mode) or _identity(lease) != staging.lease_identity):
                return False
            if staging.executable_identity is not None:
                os.unlink(_APP_NAME, dir_fd=directory_fd)
            if lease is not None:
                os.unlink(_LEASE_NAME, dir_fd=directory_fd)
        finally:
            os.close(directory_fd)
        if _identity(os.lstat(staging.name, dir_fd=staging.parent_fd)) != staging.directory_identity:
            return False
        os.rmdir(staging.name, dir_fd=staging.parent_fd)  # Only ever removes an empty directory.
        return True
    except OSError:
        return False


def _reclaim_staging_entry(parent_fd: int, name: str, *, libc) -> None:
    with ExitStack() as descriptors:
        directory_fd = os.open(name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
        descriptors.callback(os.close, directory_fd)
        info = os.fstat(directory_fd)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            return
        old = time.time() - info.st_mtime > _PRE_LEASE_GRACE_SECONDS
        if not old:
            # Avoid contending with a launcher that just created this directory.
            try:
                os.lstat(_LEASE_NAME, dir_fd=directory_fd)
            except FileNotFoundError:
                return
        if libc is not None:
            _require_no_extended_acl(directory_fd, libc=libc)
        # The launcher keeps this lock until cleanup or the lease handoff. In
        # particular, the reclaimer cannot see a newly created, unlocked lease.
        fcntl.flock(directory_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with os.scandir(directory_fd) as entries:
            names = {entry.name for entry in islice(entries, 3)}
        if names - {_APP_NAME, _LEASE_NAME}:
            return

        staging = _Staging(parent_fd, name, _identity(info))
        if _LEASE_NAME in names:
            lease = os.lstat(_LEASE_NAME, dir_fd=directory_fd)
            if not stat.S_ISREG(lease.st_mode):
                return
            lease_fd = os.open(_LEASE_NAME, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
            descriptors.callback(os.close, lease_fd)
            if not os.path.samestat(lease, os.fstat(lease_fd)):
                return
            if libc is not None:
                _require_no_extended_acl(lease_fd, libc=libc)
            fcntl.flock(lease_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            staging.lease_identity = _identity(lease)
        elif time.time() - os.fstat(directory_fd).st_mtime <= _PRE_LEASE_GRACE_SECONDS:
            return

        if _APP_NAME in names:
            staging.executable_identity = _identity(os.lstat(_APP_NAME, dir_fd=directory_fd))
        if not _remove_staging(staging):
            _LOGGER.debug("Could not reclaim Fleet app staging entry %r", name)


def _reclaim_stale_staging(parent_fd: int) -> None:
    """Reap a bounded number of idle Fleet staging directories under the verified parent."""
    libc = _acl_libc()
    selected: list[str] = []
    seen = 0
    try:
        with os.scandir(parent_fd) as entries:
            # Reservoir sampling gives every matched name the same chance within the reclaim budget.
            for entry in entries:
                name = entry.name
                if not _STAGE_NAME_RE.fullmatch(name):
                    continue
                seen += 1
                if len(selected) < _STAGING_RECLAIM_LIMIT:
                    selected.append(name)
                else:
                    slot = secrets.randbelow(seen)
                    if slot < _STAGING_RECLAIM_LIMIT:
                        selected[slot] = name
    except OSError as exc:
        _LOGGER.debug("Could not scan Fleet app staging: %s", exc)
        return

    for name in selected:
        try:
            _reclaim_staging_entry(parent_fd, name, libc=libc)
        except (BlockingIOError, FileNotFoundError, NotADirectoryError):
            continue  # A live holder, a completed cleanup, or a non-directory entry.
        except OSError as exc:
            _LOGGER.debug("Skipping Fleet app staging entry %r: %s", name, exc)


def _darwin_libc():
    libc = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
    signature = [ctypes.c_int, ctypes.c_char_p, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_uint32, ctypes.c_int]
    libc.fgetxattr.argtypes = signature
    libc.fgetxattr.restype = ctypes.c_ssize_t
    libc.fsetxattr.argtypes = signature
    libc.fsetxattr.restype = ctypes.c_int
    return libc


def _propagate_quarantine_xattr(source_fd: int, output_fd: int, *, libc=None) -> None:
    """Copy macOS Gatekeeper quarantine from the open candidate to the staged copy.

    Descriptor-based calls avoid a second path lookup. A missing attribute is
    the only acceptable failure; any other error raises OSError.
    """
    libc = _darwin_libc() if libc is None else libc
    size = libc.fgetxattr(source_fd, _QUARANTINE_XATTR, None, 0, 0, 0)
    if size < 0:
        code = ctypes.get_errno()
        if code in _ABSENT_XATTR_ERRNOS:
            return
        raise OSError(code, f"cannot read {_QUARANTINE_XATTR.decode()} from the Fleet app candidate")
    value = ctypes.create_string_buffer(max(size, 1))
    read = libc.fgetxattr(source_fd, _QUARANTINE_XATTR, value, size, 0, 0)
    if read != size:
        code = ctypes.get_errno() if read < 0 else errno.EIO
        raise OSError(code, f"{_QUARANTINE_XATTR.decode()} changed while staging the Fleet app")
    if libc.fsetxattr(output_fd, _QUARANTINE_XATTR, value, size, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), f"cannot preserve {_QUARANTINE_XATTR.decode()} on the staged Fleet app")


@dataclass(frozen=True)
class _StagedApp:
    source: Path
    executable: Path
    parent: Path
    directory_identity: tuple[int, int]
    executable_identity: tuple[int, int]
    digest: bytes
    parent_fd: int = field(repr=False)
    directory_fd: int = field(repr=False)
    staging: _Staging = field(repr=False)
    removal: ExitStack = field(repr=False)

    def verify(self) -> _StagedApp:
        """Return the staged app if the directory and exact bytes are still ours.

        Run before the probe and before the GUI starts. The trusted ancestors,
        the staging directory and the binary carry no extended ACL (macOS), the
        executed paths name the staged inodes, and the binary's SHA-256 is the
        digest of the bytes staged from the verified candidate.
        """
        libc = _acl_libc()
        _require_trusted_ancestors(self.parent, libc=libc)
        changed = PermissionError("staged Fleet app changed before execution")
        if not os.path.samestat(os.fstat(self.parent_fd), os.lstat(self.parent)):
            raise changed
        with ExitStack() as descriptors:
            directory_fd = os.open(self.executable.parent.name, _DIRECTORY_FLAGS, dir_fd=self.parent_fd)
            descriptors.callback(os.close, directory_fd)
            binary_fd = os.open(_APP_NAME, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
            descriptors.callback(os.close, binary_fd)
            directory, executable = os.fstat(directory_fd), os.fstat(binary_fd)
            if (
                not stat.S_ISDIR(directory.st_mode) or _identity(directory) != self.directory_identity
                or _identity(os.lstat(self.executable.parent)) != self.directory_identity
                or not stat.S_ISREG(executable.st_mode) or _identity(executable) != self.executable_identity
                or _identity(os.lstat(self.executable)) != self.executable_identity
            ):
                raise changed
            if libc is not None:
                _require_no_extended_acl(directory_fd, libc=libc)
                _require_no_extended_acl(binary_fd, libc=libc)
            if _sha256_fd(binary_fd) != self.digest:
                raise changed
        return self

    def lock_lease(self, descriptors: ExitStack) -> int:
        """Open the lease for GUI launch and register the parent's descriptor cleanup."""
        lease_fd = os.open(
            _LEASE_NAME, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600, dir_fd=self.directory_fd,
        )
        descriptors.callback(os.close, lease_fd)
        self.staging.lease_identity = _identity(os.fstat(lease_fd))
        libc = _acl_libc()
        if libc is not None:
            _require_no_extended_acl(lease_fd, libc=libc)
        fcntl.flock(lease_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if lease_fd < 3:
            # DEVNULL replaces standard streams in the child. The duplicate shares the held flock.
            lease_fd = fcntl.fcntl(lease_fd, fcntl.F_DUPFD_CLOEXEC, 3)
            descriptors.callback(os.close, lease_fd)
        return lease_fd

    def retain(self) -> None:
        """Leave the staged files on disk after the GUI inherits the lease."""
        self.removal.pop_all()


def _executable_by_current_user(info: os.stat_result) -> bool:
    uid = os.geteuid()
    if uid == 0:
        return bool(info.st_mode & 0o111)
    if info.st_uid == uid:
        return bool(info.st_mode & stat.S_IXUSR)
    if info.st_gid == os.getegid() or info.st_gid in os.getgroups():
        return bool(info.st_mode & stat.S_IXGRP)
    return bool(info.st_mode & stat.S_IXOTH)


def _copy_scoped_app(source_fd: int, output_fd: int, expected_size: int) -> bytes | None:
    """Copy the candidate; return the SHA-256 of exactly the bytes written, or None."""
    copied, found, overlap, digest = 0, False, b"", hashlib.sha256()
    with os.fdopen(output_fd, "wb", closefd=False) as stream:
        while chunk := os.read(source_fd, 64 * 1024):
            copied += len(chunk)
            if copied > expected_size:
                return None
            stream.write(chunk)
            digest.update(chunk)
            if not found:
                window = overlap + chunk
                found = _APP_CAPABILITY_SENTINEL in window
                overlap = window[-(len(_APP_CAPABILITY_SENTINEL) - 1):]
    return digest.digest() if found and copied == expected_size else None


def _probe_scoped_app(executable: Path) -> bool:
    try:
        result = subprocess.run(
            [str(executable), "--print-capabilities"],
            env={},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=_APP_PROBE_TIMEOUT,
            check=False,
        )
        if result.returncode != 0:
            return False
        capabilities = json.loads(result.stdout)
    except (OSError, ValueError, RecursionError, subprocess.TimeoutExpired):
        return False
    return isinstance(capabilities, dict) and all(capabilities.get(name) is True for name in _APP_CAPABILITIES)


def _stage_scoped_app(binary: Path, cleanup: ExitStack, *, newest_source: int | None = None) -> _StagedApp | None:
    try:
        with ExitStack() as attempt:
            with ExitStack() as descriptors:
                source_fd = os.open(binary, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                descriptors.callback(os.close, source_fd)
                source = os.fstat(source_fd)
                if (
                    not stat.S_ISREG(source.st_mode) or not _executable_by_current_user(source)
                    or not 0 < source.st_size <= _MAX_APP_BYTES
                    or (newest_source is not None and source.st_mtime_ns < newest_source)
                ):
                    return None
                libc = _acl_libc()
                parent, parent_fd = _open_staging_parent()
                attempt.callback(os.close, parent_fd)  # Registered first: closed after cleanup.
                staging = _Staging(parent_fd, f"{_STAGE_PREFIX}{secrets.token_hex(16)}")
                os.mkdir(staging.name, 0o700, dir_fd=parent_fd)
                guard = attempt.enter_context(ExitStack())
                removal = attempt.enter_context(ExitStack())
                removal.callback(_remove_staging, staging)
                directory_fd = os.open(staging.name, _DIRECTORY_FLAGS, dir_fd=parent_fd)
                guard.callback(os.close, directory_fd)  # Hold the directory lock through removal or GUI handoff.
                stage = os.fstat(directory_fd)
                staging.directory_identity = _identity(stage)
                if (
                    stage.st_uid != os.geteuid() or stat.S_IMODE(stage.st_mode) != 0o700
                    or not os.path.samestat(stage, os.lstat(staging.name, dir_fd=parent_fd))
                ):
                    return None
                if libc is not None:
                    _require_no_extended_acl(directory_fd, libc=libc)
                fcntl.flock(directory_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                output_fd = os.open(
                    _APP_NAME, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o700, dir_fd=directory_fd,
                )
                descriptors.callback(os.close, output_fd)
                staging.executable_identity = _identity(os.fstat(output_fd))
                digest = _copy_scoped_app(source_fd, output_fd, source.st_size)
                if digest is None:
                    return None  # Legacy binaries ignore the probe flag and start the GUI.
                if os.fstat(source_fd).st_mtime_ns != source.st_mtime_ns:
                    return None
                if sys.platform == "darwin":
                    _propagate_quarantine_xattr(source_fd, output_fd)
                os.fchmod(output_fd, 0o500)
                if libc is not None:
                    _require_no_extended_acl(output_fd, libc=libc)  # Including any inherited entry.
                staged = os.fstat(output_fd)
            app = _StagedApp(
                source=binary, executable=parent / staging.name / _APP_NAME, parent=parent,
                directory_identity=_identity(stage), executable_identity=_identity(staged),
                digest=digest, parent_fd=parent_fd, directory_fd=directory_fd, staging=staging, removal=removal,
            )
            app.verify()
            if not _probe_scoped_app(app.executable):
                return None
            cleanup.enter_context(attempt.pop_all())
            return app
    except _UntrustedStaging:
        raise  # Report the unsafe location; never fall back to another candidate or a build.
    except OSError:
        return None


def _app_upgrade_error(binary: Path) -> RuntimeError:
    return RuntimeError(
        f"{binary} did not verify native Fleet workspace, ledger, and role support. "
        "Install or rebuild the current WorkBayFleetApp and set WORKBAY_FLEET_APP_BIN to that executable."
    )


def _require_scoped_app(binary: Path, cleanup: ExitStack) -> _StagedApp:
    app = _stage_scoped_app(binary, cleanup)
    if app is None:
        raise _app_upgrade_error(binary)
    return app


def _swift_product_directory(package: Path, configuration: str) -> Path:
    build_dir = _checked_path(package / ".build", "Swift build directory", directory=True)
    products = build_dir / configuration
    if products.is_symlink():
        # SwiftPM aliases .build/release and .build/debug to architecture-specific directories.
        # Read the single alias and validate the target path before using it.
        products = build_dir / products.readlink()
        if not products.is_relative_to(build_dir):
            raise ValueError("Swift build output link must stay within .build")
        relative = products.relative_to(build_dir)
        if len(relative.parts) != 2 or relative.name != configuration:
            raise ValueError("Swift build output link must name an architecture-specific output directory")
    return _checked_path(products, "Swift build output directory", directory=True)


def _build_app(package: Path, swift: Path) -> Path:
    _swift_product_directory(package, "release")
    print("Building WorkBayFleetApp...", file=sys.stderr, flush=True)
    try:
        result = subprocess.run(
            [str(swift), "build", "-c", "release", "--package-path", str(package)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            timeout=_BUILD_TIMEOUT,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"Swift build timed out after {_BUILD_TIMEOUT} seconds in {package}.") from exc
    if result.returncode:
        raise RuntimeError(f"Swift build exited with code {result.returncode} in {package}.")
    products = _swift_product_directory(package, "release")
    return _require_executable(products / _APP_NAME, "Swift build output")


@contextmanager
def resolve_or_build_app_binary(workspace_root: Path | None = None) -> Iterator[_StagedApp]:
    """Keep the verified client available through the caller's launch attempt.

    The workspace argument is accepted for compatibility with existing callers.
    """
    with ExitStack() as cleanup:
        yield _resolve_app(cleanup)


def _resolve_app(cleanup: ExitStack) -> _StagedApp:
    # Refuse an unsafe staging location before staging, probing or building any candidate.
    try:
        _, parent_fd = _open_staging_parent()
    except OSError as exc:
        raise RuntimeError(f"{exc}. Set TMPDIR to a private directory.") from exc
    try:
        _reclaim_stale_staging(parent_fd)
    finally:
        os.close(parent_fd)
    override = os.environ.get("WORKBAY_FLEET_APP_BIN")
    if override is not None:
        if not override.strip():
            raise ValueError("WORKBAY_FLEET_APP_BIN must name an existing regular executable file")
        return _require_scoped_app(_require_executable(override, "WORKBAY_FLEET_APP_BIN"), cleanup)

    module_dir = Path(__file__).resolve().parent
    package = _find_package(module_dir)
    if package is not None:
        manifest = _checked_path(package / "Package.swift", "Swift manifest", directory=False)
        sources = (package / "Sources").rglob("*.swift")
        newest_source = max(
            (source.stat().st_mtime_ns for source in (manifest, *sources) if source.is_file()),
            default=0,
        )
        needs_rebuild = False
        for configuration in ("release", "debug"):
            try:
                products = _swift_product_directory(package, configuration)
            except (OSError, ValueError):
                continue
            if binary := _executable(products / _APP_NAME):
                if app := _stage_scoped_app(binary, cleanup, newest_source=newest_source):
                    return app
                needs_rebuild = True
        if needs_rebuild:
            if compiler := next(_path_executables("swift"), None):
                return _require_scoped_app(_build_app(package, compiler), cleanup)
            raise RuntimeError(f"WorkBayFleetApp needs a rebuild. Install Swift 5.9 or newer to rebuild it in {package}.")

    incompatible = None
    refused: list[str] = []
    for binary, reason in _iter_discovered_candidates():
        if binary is None:
            if reason is not None:
                refused.append(reason)
            continue
        if app := _stage_scoped_app(binary, cleanup):
            return app
        if incompatible is None:
            incompatible = binary

    # Every refusal stays in the final error, whichever failure is reported first.
    also_refused = f" Also refused: {'; '.join(refused)}." if refused else ""
    if package is not None and manifest.is_file():
        if compiler := next(_path_executables("swift"), None):
            return _require_scoped_app(_build_app(package, compiler), cleanup)
        raise RuntimeError(f"Install Swift 5.9 or newer to build WorkBayFleetApp in {package}.{also_refused}")
    if incompatible is not None:
        raise RuntimeError(f"{_app_upgrade_error(incompatible)}{also_refused}")
    if refused:
        raise RuntimeError(
            f"Refused WorkBayFleetApp candidates: {'; '.join(refused)}. "
            "Install a regular executable without symlinks (from a WorkBay checkout run: "
            "`bash scripts/install-workbay-studio.sh <checkout>`), "
            "or set WORKBAY_FLEET_APP_BIN to a regular executable."
        )

    raise RuntimeError(
        f"Could not find WorkBayFleetApp or its Swift manifest. Searched {_PACKAGE_PATH} in the WorkBay "
        "checkout, ~/.local/bin/workbay-fleet-app and PATH. Set WORKBAY_FLEET_APP_BIN to an executable."
    )


def _supports_scoped_role(workspace_root: Path, port: int) -> bool:
    # The web identity probe accepts older Fleet peers. Native startup also
    # needs the live listener to advertise role validation.
    try:
        status, body = fleet_cli._read_fleet_probe(
            port, "identity", time.monotonic() + _FLEET_PROBE_SECONDS, fleet_cli._IDENTITY_PROBE_BYTES,
        )
        if status != 200:
            return False
        identity = json.loads(body)
    except ConnectionRefusedError:
        raise
    except (OSError, ValueError, http.client.HTTPException, RecursionError):
        return False
    return (
        isinstance(identity, dict)
        and type(identity.get("schema_version")) is int and identity["schema_version"] == 1
        and identity.get("kind") == "fleet"
        and identity.get("scoped_role_header") is True
        and identity.get("scoped_brief_header") is True
        and identity.get("scoped_ledger_header") is True
        and _fleet_path_matches(identity.get("root"), workspace_root)
        and (
            "state_dir" not in identity
            or _fleet_path_matches(identity["state_dir"], fleet_launchd._fleet_runtime(workspace_root).state_dir)
        )
    )


def _check_native_port(workspace_root: Path, port: int) -> tuple[_FleetEndpoint | None, bool]:
    try:
        existing = _probe_running_fleet(port, workspace_root)
    except ConnectionRefusedError:
        return None, False  # The app can wait for a newly bootstrapped daemon to bind.
    remedy = "Pass `--port <other>` or stop that server."
    if existing is None:
        raise RuntimeError(
            f"Port {port} is already in use by a server without verified Fleet identity. "
            f"The native app needs a current Fleet daemon with workspace, ledger, and role headers. {remedy}"
        )
    if not _fleet_path_matches(existing.root, workspace_root):
        raise RuntimeError(f"Port {port} is already serving {existing.root!r}. {remedy}")
    if existing.state_dir_matches is False:
        raise RuntimeError(f"The Fleet server on port {port} uses a different state directory. {remedy}")
    if existing.has_scoped_headers and existing.state_dir_matches is None and not _launch_agent_owns_fleet(
        port, workspace_root, time.monotonic() + _FLEET_PROBE_SECONDS,
    ):
        raise RuntimeError(f"Port {port} does not have a Fleet LaunchAgent listener with a verified ledger. {remedy}")
    try:
        return existing, existing.has_scoped_headers and _supports_scoped_role(workspace_root, port)
    except ConnectionRefusedError:
        return None, False


def _require_scoped_daemon(workspace_root: Path, port: int, *, replacement_preflighted: bool) -> None:
    deadline = time.monotonic() + _SCOPED_DAEMON_TIMEOUT
    while True:
        try:
            endpoint, scoped = _check_native_port(workspace_root, port)
        except RuntimeError as exc:
            detail = f" {exc}"
        else:
            if endpoint is None and replacement_preflighted:
                return  # The old listener is gone. The app can wait for the verified replacement to bind.
            if scoped:
                return
            detail = ""
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"The Fleet daemon on port {port} did not expose workspace, ledger, and role headers in time.{detail} "
                "Run `workbay fleet daemon install` from the current WorkBay and Studio installation."
            )
        time.sleep(0.1)


def _fleet_state_dir(workspace_root: Path) -> Path:
    return _checked_path(
        fleet_launchd._fleet_runtime(workspace_root).state_dir, "Fleet state directory", directory=True,
    )


def _launch_verified_app(app: _StagedApp, *, workspace_root: Path, port: int, state_dir: Path) -> int:
    existing, scoped = _check_native_port(workspace_root, port)
    unscoped_listener = existing if not scoped else None
    daemon = ensure_daemon_running(workspace_root=workspace_root, port=port, unscoped_listener=unscoped_listener)
    if daemon.get("ok") is not True:
        error = daemon.get("error", {})
        detail = error.get("message", "LaunchAgent setup failed.")
        if error.get("kind") == "studio_unavailable":
            print(detail, file=sys.stderr)
            return 2
        raise RuntimeError(f"{fleet_launchd.LABEL}: {detail} Run `workbay fleet daemon status` for details.")

    if unscoped_listener is not None:
        _require_scoped_daemon(
            workspace_root, port, replacement_preflighted=daemon.get("operation") in ("install", "restart"),
        )
    else:
        endpoint, scoped = _check_native_port(workspace_root, port)
        if endpoint is None and daemon.get("operation") == "status" and daemon.get("state") == "running":
            preflight = fleet_launchd.manage_daemon(
                "status", workspace_root=workspace_root, port=port, require_scoped_briefs=True,
            )
            if preflight.get("ok") is not True:
                raise RuntimeError(preflight["error"]["message"])
            endpoint, scoped = _check_native_port(workspace_root, port)
        if endpoint is not None and not scoped:
            raise RuntimeError(
                f"The Fleet daemon on port {port} needs an upgrade for workspace, ledger, and role headers. "
                "Run `workbay fleet daemon install` from the current WorkBay and Studio installation."
            )
    verified = app.verify()
    with ExitStack() as descriptors:
        lease_fd = verified.lock_lease(descriptors)
        subprocess.Popen(
            [str(app.executable)],
            env=dict(
                os.environ, WORKBAY_FLEET_PORT=str(port), WORKBAY_FLEET_ROOT=str(workspace_root),
                WORKBAY_FLEET_STATE_DIR=str(state_dir),
            ),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            pass_fds=(lease_fd,),
        )
        verified.retain()
    return 0


def launch_native_app(*, workspace_root: Path, port: int) -> int:
    """Start the GUI in a separate session and return the terminal prompt."""
    try:
        workspace_root = _checked_path(workspace_root, "workspace root", directory=True).resolve()
        if not workspace_root.is_dir():
            raise ValueError("Workspace root must be an existing directory.")
        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError("Port must be an integer from 1 to 65535.")
        # The ledger is validated before any app resolution, build or probe;
        # the app is verified before any listener or LaunchAgent operation.
        state_dir = _fleet_state_dir(workspace_root)
        with resolve_or_build_app_binary() as app:
            return _launch_verified_app(app, workspace_root=workspace_root, port=port, state_dir=state_dir)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"workbay fleet: {exc}\nRun `workbay fleet --web` to open Fleet in a browser.", file=sys.stderr)
        return 2
