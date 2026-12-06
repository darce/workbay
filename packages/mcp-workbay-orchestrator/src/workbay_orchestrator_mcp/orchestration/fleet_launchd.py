"""Manage the per-user Fleet LaunchAgent."""

from __future__ import annotations

import fcntl
import os
import platform
import plistlib
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from contextlib import contextmanager, nullcontext
from pathlib import Path

LABEL = "com.workbay.fleetd"
DEFAULT_PORT = 8765
_LAUNCHCTL = "/bin/launchctl"
_LAUNCHCTL_TIMEOUT = 8
_PLIST_MAX_BYTES = 64 * 1024


class _LaunchdError(Exception):
    def __init__(self, kind: str, message: str) -> None:
        self.kind = kind
        super().__init__(message)


def _checked_path(value: str | Path, field: str, *, directory: bool) -> Path:
    raw = os.fspath(value)
    if not isinstance(raw, str) or any(ord(char) < 32 or ord(char) == 127 for char in raw):
        raise ValueError(f"{field} must be a path without control characters")
    path = Path(raw)
    if path.anchor != "/" or ".." in path.parts:
        raise ValueError(f"{field} must be absolute and must not contain '..'")
    for component in (*reversed(path.parents), path):
        try:
            mode = component.lstat().st_mode
        except FileNotFoundError:
            break  # The caller may be preparing a path that has yet to be created.
        except OSError as exc:
            raise ValueError(f"cannot validate {field}: {component}") from exc
        if stat.S_ISLNK(mode):
            raise ValueError(f"{field} must not traverse a symlink: {component}")
        if component != path or directory:
            if not stat.S_ISDIR(mode):
                raise ValueError(f"{field} requires a directory: {component}")
        elif not stat.S_ISREG(mode):
            raise ValueError(f"{field} requires a regular file: {component}")
    return path


def render_launchd_plist(workspace_root: str | Path, port: int, workbay_bin: str | Path, log_dir: str | Path) -> str:
    """Return XML for one loopback Fleet server on a fixed port.

    Existing path components are checked at render time. The caller prepares
    the directories and executable before installing the agent.
    """
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("port must be an integer from 1 to 65535")
    workspace = _checked_path(workspace_root, "workspace_root", directory=True)
    executable = _checked_path(workbay_bin, "workbay_bin", directory=False)
    logs = _checked_path(log_dir, "log_dir", directory=True)
    stdout = _checked_path(logs / f"{LABEL}.stdout.log", "stdout log", directory=False)
    stderr = _checked_path(logs / f"{LABEL}.stderr.log", "stderr log", directory=False)
    return plistlib.dumps({
        "Label": LABEL,
        "ProgramArguments": [str(executable), "fleet", "--serve", "--no-open", "--port", str(port)],
        "WorkingDirectory": str(workspace),
        "RunAtLoad": True,
        "KeepAlive": True,
        "StandardOutPath": str(stdout),
        "StandardErrorPath": str(stderr),
    }).decode("utf-8")


def plist_path(home: str | Path | None = None) -> Path:
    """Return the GUI user's conventional LaunchAgent path."""
    directory = _checked_path(Path.home() if home is None else home, "home", directory=True)
    return _checked_path(directory / "Library" / "LaunchAgents" / f"{LABEL}.plist", "plist", directory=False)


def _gui_domain(uid: int | None) -> str:
    uid = os.getuid() if uid is None else uid
    if type(uid) is not int or uid < 0:
        raise ValueError("uid must be a nonnegative integer")
    return f"gui/{uid}"


def launchd_status_command(uid: int | None = None) -> list[str]:
    return [_LAUNCHCTL, "print", f"{_gui_domain(uid)}/{LABEL}"]


def launchd_bootstrap_command(path: str | Path | None = None, *, uid: int | None = None) -> list[str]:
    agent = plist_path() if path is None else _checked_path(path, "plist", directory=False)
    return [_LAUNCHCTL, "bootstrap", _gui_domain(uid), str(agent)]


def launchd_kickstart_command(uid: int | None = None, *, restart: bool = False) -> list[str]:
    flags = ["-k"] if restart else []
    return [_LAUNCHCTL, "kickstart", *flags, f"{_gui_domain(uid)}/{LABEL}"]


def launchd_bootout_command(uid: int | None = None) -> list[str]:
    return [_LAUNCHCTL, "bootout", f"{_gui_domain(uid)}/{LABEL}"]


@contextmanager
def _lifecycle_lock(home: Path):
    """Serialize CLI changes to this user's plist and launchctl service."""
    lock = _checked_path(home / f".{LABEL}.lock", "lifecycle lock", directory=False)
    fd = os.open(lock, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("lifecycle lock must be a regular file")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise _LaunchdError("operation_busy", "Another Fleet daemon operation is in progress.") from exc
        yield
    finally:
        os.close(fd)


def _launchctl(argv: list[str], *, allow_missing: bool = False) -> str | None:
    try:
        result = subprocess.run(
            argv, stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace",
            timeout=_LAUNCHCTL_TIMEOUT, check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise _LaunchdError("launchctl_timeout", f"launchctl {argv[1]} timed out.") from exc
    except OSError as exc:
        raise _LaunchdError("launchctl_unavailable", f"launchctl {argv[1]} could not start.") from exc
    if result.returncode == 0:
        return result.stdout or ""
    detail = (result.stderr or "").strip()
    if allow_missing and (detail.startswith("Could not find service") or (result.returncode == 113 and not detail)):
        return None
    raise _LaunchdError("launchctl_failed", f"launchctl {argv[1]} exited {result.returncode}. {detail[:512]}".rstrip())


def _read_plist(path: Path) -> bytes | None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("plist must be a regular file")
        return stream.read(_PLIST_MAX_BYTES + 1)


def _plist_port(data: bytes | None) -> int | None:
    if data is None or len(data) > _PLIST_MAX_BYTES:
        return None
    try:
        job = plistlib.loads(data)
        args = job.get("ProgramArguments") if isinstance(job, dict) and job.get("Label") == LABEL else None
        if not isinstance(args, list) or len(args) != 6 or args[1:5] != ["fleet", "--serve", "--no-open", "--port"]:
            return None
        port = int(args[-1])
    except (OverflowError, TypeError, ValueError, plistlib.InvalidFileException):
        return None
    return port if 1 <= port <= 65535 else None


def _workbay_executable() -> Path:
    invoked = Path(sys.argv[0])
    executable = str(invoked) if invoked.name == "workbay" and os.access(invoked, os.X_OK) else shutil.which("workbay")
    if executable is None:
        raise _LaunchdError("workbay_unavailable", "Could not find an executable workbay on PATH.")
    return Path(executable).resolve(strict=True)


def _install_plist(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{LABEL}.", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _apply_action(action: str, agent: Path, workspace_root: Path, port: int) -> dict:
    current = _read_plist(agent)
    live = _launchctl(launchd_status_command(), allow_missing=True)
    state = "not_loaded" if live is None else "loaded"
    if live is not None and re.search(r"^\s*state\s*=\s*running\s*$", live, re.MULTILINE):
        state = "running"

    if action == "install":
        workspace_root = workspace_root.absolute()
        if not workspace_root.is_dir():
            raise ValueError("workspace root must be an existing directory")
        log_dir = Path.home() / "Library" / "Logs" / "WorkBay"
        desired = render_launchd_plist(workspace_root, port, _workbay_executable(), log_dir).encode()
        log_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        if current != desired:
            if live is not None:
                _launchctl(launchd_bootout_command())
                live = None
            _install_plist(agent, desired)
            current = desired
        if live is None:
            _launchctl(launchd_bootstrap_command(agent))
            state = "loaded"
    elif action == "restart":
        if live is not None:
            _launchctl(launchd_kickstart_command(restart=True))
        elif _plist_port(current) is not None:
            _launchctl(launchd_bootstrap_command(agent))
        else:
            raise _LaunchdError("not_installed", "Run workbay fleet daemon install to install the LaunchAgent.")
        state = "loaded"
    elif action == "uninstall":
        if live is not None:
            _launchctl(launchd_bootout_command())
        agent.unlink(missing_ok=True)
        current, state = None, "not_loaded"
    return dict(installed=current is not None, loaded=state != "not_loaded", state=state, port=_plist_port(current))


def manage_daemon(action: str, *, workspace_root: Path, port: int = DEFAULT_PORT) -> dict:
    result = dict(source=f"workbay fleet daemon {action}", label=LABEL, operation=action)
    if platform.system() != "Darwin":
        return {**result, "ok": False, "error": {"kind": "unsupported_platform", "message": "Fleet daemon needs macOS."}}
    try:
        home = Path.home()
        agent = plist_path(home)
        result["plist_path"] = str(agent)
        with nullcontext() if action == "status" else _lifecycle_lock(home):
            state = _apply_action(action, agent, workspace_root, port)
    except _LaunchdError as exc:
        error = {"kind": exc.kind, "message": str(exc)}
    except (OSError, ValueError) as exc:
        error = {"kind": "agent_file_error", "message": str(exc)}
    else:
        return {**result, "ok": True, **state}
    return {**result, "ok": False, "error": error}
