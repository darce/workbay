"""Render the per-user Fleet LaunchAgent and argv for its lifecycle commands."""

from __future__ import annotations

import os
import plistlib
import stat
from pathlib import Path

LABEL = "com.workbay.fleetd"
_LAUNCHCTL = "/bin/launchctl"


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


def launchd_kickstart_command(uid: int | None = None) -> list[str]:
    return [_LAUNCHCTL, "kickstart", f"{_gui_domain(uid)}/{LABEL}"]


def launchd_bootout_command(uid: int | None = None) -> list[str]:
    return [_LAUNCHCTL, "bootout", f"{_gui_domain(uid)}/{LABEL}"]
