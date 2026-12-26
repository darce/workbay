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
from importlib import import_module
from importlib.resources import files
from pathlib import Path
from typing import TYPE_CHECKING
from xml.parsers.expat import ExpatError

if TYPE_CHECKING:
    from workbay_handoff_mcp.config import RuntimeConfig

LABEL = "com.workbay.fleetd"
DEFAULT_PORT = 8765
# Seconds launchd waits between respawns; triples its 10-second default to damp crash loops.
DEFAULT_THROTTLE_INTERVAL = 30
STUDIO_INSTALL_REMEDY = (
    "workbay fleet --serve needs Studio; from a checkout run: bash scripts/install-workbay-studio.sh <checkout>\n"
    "Or run: make dogfood DOGFOOD_SOURCE=worktree DOGFOOD_STUDIO=1"
)
_NATIVE_STUDIO_INSTALL_REMEDY = (
    "The native Fleet app needs current WorkBay Studio with workspace, ledger, and role headers.\n"
    f"{STUDIO_INSTALL_REMEDY}"
)
_LAUNCHCTL = "/bin/launchctl"
_LAUNCHCTL_TIMEOUT = 8
_STUDIO_PROBE_TIMEOUT = 30
_STUDIO_PROBE_FLAG = "--launchd-preflight"
_STUDIO_READY = "FLEET_STUDIO_READY"
_STUDIO_SCOPED_BRIEFS_READY = "FLEET_SCOPED_BRIEFS_READY"
_STUDIO_SCOPED_LEDGER_READY = "FLEET_SCOPED_LEDGER_READY"
_STUDIO_SCOPED_ROLE_READY = "FLEET_SCOPED_ROLE_READY"
_ENV = "/usr/bin/env"
_PLIST_MAX_BYTES = 64 * 1024
_FLEET_ARGUMENTS = ["fleet", "--serve", "--no-open", "--port"]
_STATE_DIR_ENV = "WORKBAY_HANDOFF_STATE_DIR"


class _LaunchdError(Exception):
    def __init__(self, kind: str, message: str) -> None:
        self.kind = kind
        super().__init__(message)


class _UnverifiedJobHome(ValueError):
    pass


def _startup_prefix(state_dir: str | None = None) -> list[str]:
    # LaunchAgent variables overlay the GUI environment. env -i gives the
    # console script the same complete environment at preflight and at launch.
    prefix = [_ENV, "-i", f"HOME={Path.home()}", "PATH=/usr/bin:/bin:/usr/sbin:/sbin", "PYTHONSAFEPATH=1"]
    if state_dir is not None:
        prefix.append(f"{_STATE_DIR_ENV}={state_dir}")
    return prefix


def _studio_startup_probe() -> int:
    try:
        from workbay_canvas_mcp.cli import serve_fleet

        import_module("uvicorn")
        index = files("workbay_canvas_mcp").joinpath("web_dist", "index.html")
        if not sys.flags.safe_path or not callable(serve_fleet) or not index.is_file():
            return 1
        # Verify the same server imports that serve_fleet loads at startup.
        import_module("workbay_canvas_mcp.local_web")
    except (ImportError, OSError, ValueError):
        return 1
    try:
        from workbay_canvas_mcp import fleet_http

        capabilities = getattr(fleet_http, "FLEET_IDENTITY_CAPABILITIES", {})
        scoped_briefs = (
            capabilities.get("scoped_brief_header") is True
            and getattr(fleet_http, "FLEET_ROOT_HEADER", None) == "X-WorkBay-Fleet-Root"
        )
        scoped_ledger = (
            capabilities.get("scoped_ledger_header") is True
            and getattr(fleet_http, "FLEET_STATE_DIR_HEADER", None) == "X-WorkBay-Fleet-State-Dir"
        )
        scoped_role = (
            capabilities.get("scoped_role_header") is True
            and getattr(fleet_http, "FLEET_ROLE_HEADER", None) == "X-WorkBay-Fleet-Role"
        )
    except (ImportError, OSError):
        scoped_briefs = False
        scoped_ledger = False
        scoped_role = False
    if scoped_briefs:
        if scoped_ledger:
            if scoped_role:
                print(_STUDIO_SCOPED_ROLE_READY)
            print(_STUDIO_SCOPED_LEDGER_READY)
        print(_STUDIO_SCOPED_BRIEFS_READY)
    print(_STUDIO_READY)
    return 0


def check_studio_server_available(job: dict, *, require_scoped_briefs: bool = False) -> bool:
    """Probe Studio in the LaunchAgent's Python runtime without starting a server."""
    target_executable = _plist_executable(job)
    workspace = _identity_path(job.get("WorkingDirectory"), "WorkingDirectory", directory=True)
    if not target_executable or not workspace or not _managed_startup(job):
        return False
    try:
        fd = os.open(target_executable, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return False
            shebang = stream.readline(4096)
        match = re.fullmatch(rb"#![ \t]*(/[^ \t\r\n\x00]+)[ \t]*\n", shebang)
        if match is None:
            return False
        interpreter = os.fsdecode(match[1])
        if not re.fullmatch(r"python(?:3(?:\.\d+)?t?)?", Path(interpreter).name):
            return False
        # Let the kernel honor the actual shebang, including a venv's Python symlink.
        result = subprocess.run(
            [*job["ProgramArguments"], _STUDIO_PROBE_FLAG],
            cwd=workspace,
            env={},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=_STUDIO_PROBE_TIMEOUT,
            check=False,
        )
    except (OSError, ValueError, subprocess.TimeoutExpired):
        return False
    receipt = f"{_STUDIO_READY}\n"
    if require_scoped_briefs:
        receipt = f"{_STUDIO_SCOPED_ROLE_READY}\n{_STUDIO_SCOPED_LEDGER_READY}\n{_STUDIO_SCOPED_BRIEFS_READY}\n{receipt}"
    return result.returncode == 0 and result.stdout.endswith(receipt.encode())


def _checked_path(value: str | Path, field: str, *, directory: bool) -> Path:
    raw = os.fspath(value)
    if not isinstance(raw, str) or any(ord(char) < 32 or 127 <= ord(char) <= 159 for char in raw):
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
    state_dir = _state_dir_override(workspace)
    job = {
        "Label": LABEL,
        "ProgramArguments": [*_startup_prefix(state_dir), str(executable), *_FLEET_ARGUMENTS, str(port)],
        "WorkingDirectory": str(workspace),
        "RunAtLoad": True,
        "KeepAlive": True,
        "ThrottleInterval": DEFAULT_THROTTLE_INTERVAL,
        "StandardOutPath": str(stdout),
        "StandardErrorPath": str(stderr),
    }
    if state_dir is not None:
        job["EnvironmentVariables"] = {_STATE_DIR_ENV: state_dir}
    return plistlib.dumps(job).decode("utf-8")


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


def _is_missing_service(argv: list[str], returncode: int, detail: str) -> bool:
    if argv[1] != "print":
        return False
    lines = [line.strip() for line in detail.splitlines() if line.strip()]
    if len(lines) == 1:
        return lines[0].startswith("Could not find service")
    # Sequoia adds a generic banner before the missing-service diagnostic.
    return returncode == 113 and (
        not lines
        or (len(lines) == 2 and lines[0] == "Bad request." and lines[1].startswith("Could not find service"))
    )


def _launchctl(argv: list[str], *, allow_missing: bool = False, timeout: float = _LAUNCHCTL_TIMEOUT) -> str | None:
    try:
        result = subprocess.run(
            argv, stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace",
            timeout=timeout, check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise _LaunchdError("launchctl_timeout", f"launchctl {argv[1]} timed out.") from exc
    except OSError as exc:
        raise _LaunchdError("launchctl_unavailable", f"launchctl {argv[1]} could not start.") from exc
    if result.returncode == 0:
        return result.stdout or ""
    detail = (result.stderr or "").strip()
    if allow_missing and _is_missing_service(argv, result.returncode, detail):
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


def _decode_plist(data: bytes | None) -> dict:
    if data is None or len(data) > _PLIST_MAX_BYTES:
        return {}
    try:
        job = plistlib.loads(data)
    except (
        AttributeError, ExpatError, LookupError, OverflowError, RecursionError, TypeError, ValueError,
        plistlib.InvalidFileException,
    ):
        return {}
    return job if isinstance(job, dict) and job.get("Label") == LABEL else {}


def _fleet_port(args: object) -> int | None:
    if (
        not isinstance(args, list)
        or len(args) < 6
        or args[-5:-1] != _FLEET_ARGUMENTS
        or not all(isinstance(arg, str) for arg in args)
        or (args[:-6] and _startup_overrides(args) is None)
    ):
        return None
    try:
        port = int(args[-1])
    except ValueError:
        return None
    return port if 1 <= port <= 65535 else None


def _identity_path(value: object, field: str, *, directory: bool) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        return str(_checked_path(value, field, directory=directory))
    except ValueError:
        return None


def _startup_overrides(args: list[str]) -> dict[str, str] | None:
    """Recognize only the managed env -i prefix and its optional state directory."""
    prefix = args[:-6]
    base = _startup_prefix()
    if prefix == base:
        return {}
    if prefix[:-1] == base and isinstance(prefix[-1], str):
        name, _, raw = prefix[-1].partition("=")
        if name == _STATE_DIR_ENV:
            path = _identity_path(raw, name, directory=True)
            if path is not None and raw in (path, _state_dir_env_value(path)):
                return {name: raw}
    return None


def _validate_state_dir(raw: str, resolved: Path) -> None:
    try:
        original = os.stat(raw)
    except FileNotFoundError:
        # Only the suffix below a real directory can be created on first install.
        path = Path(raw)
        for ancestor in path.parents:
            suffix = path.relative_to(ancestor)
            if ".." in suffix.parts:
                raise ValueError(f"{_STATE_DIR_ENV} traverses a missing directory: {raw}")
            try:
                identity = ancestor.stat()
            except FileNotFoundError:
                continue
            if not stat.S_ISDIR(identity.st_mode):
                raise ValueError(f"{_STATE_DIR_ENV} requires a directory: {ancestor}")
            canonical = ancestor.resolve(strict=True)
            if canonical / suffix != resolved or not os.path.samestat(identity, canonical.stat()):
                raise ValueError(f"{_STATE_DIR_ENV} changed during resolution: {raw}")
            return
        raise ValueError(f"{_STATE_DIR_ENV} has no existing ancestor: {raw}")

    if not stat.S_ISDIR(original.st_mode):
        raise ValueError(f"{_STATE_DIR_ENV} requires a directory: {raw}")
    if not os.path.samefile(raw, resolved) or not os.path.samestat(original, resolved.stat()):
        raise ValueError(f"{_STATE_DIR_ENV} changed during resolution: {raw}")


def _fleet_runtime(workspace_root: Path, *, state_dir: str | None = None) -> RuntimeConfig:
    from workbay_handoff_mcp.config import RuntimeConfig
    from workbay_protocol.env_aliases import resolve_env_alias

    override = resolve_env_alias(_STATE_DIR_ENV) if state_dir is None else state_dir
    try:
        runtime = RuntimeConfig.for_repo(workspace_root, state_dir=override)
        if override is not None:
            raw = os.path.join(runtime.workspace_root, os.path.expanduser(override))
            _validate_state_dir(raw, runtime.state_dir)
        return runtime
    except OSError as exc:
        raise ValueError(f"cannot validate {_STATE_DIR_ENV}: {exc}") from exc
    except RuntimeError as exc:
        raise ValueError(f"cannot resolve {_STATE_DIR_ENV}: {exc}") from exc


def _state_dir_env_value(path: str) -> str:
    # RuntimeConfig strips the environment value before interpreting it as a path.
    return path if path == path.rstrip() else f"{path}{os.sep}."


def _state_dir_override(workspace_root: Path) -> str | None:
    from workbay_protocol.env_aliases import resolve_env_alias

    if resolve_env_alias(_STATE_DIR_ENV) is None:
        return None
    state_dir = _checked_path(_fleet_runtime(workspace_root).state_dir, _STATE_DIR_ENV, directory=True)
    return _state_dir_env_value(str(state_dir))


def _plist_state_dir_override(
    job: dict, workspace_root: str | None, *, verified_home: str | None = None,
) -> str | None:
    if workspace_root is None:
        return None
    if _program(job) == _ENV:
        # env -i replaces the environment supplied by the plist.
        args = job.get("ProgramArguments")
        environment = (_startup_overrides(args) or {}) if isinstance(args, list) else {}
    else:
        environment = job.get("EnvironmentVariables", {})
    return _effective_state_dir_override(environment, workspace_root, verified_home=verified_home)


def _effective_state_dir_override(
    environment: dict, workspace_root: str, *, verified_home: str | None,
) -> str | None:
    from workbay_protocol.env_aliases import resolve_env_alias

    if not isinstance(environment, dict) or (
        _STATE_DIR_ENV in environment and not isinstance(environment[_STATE_DIR_ENV], str)
    ):
        raise _incompatible_startup()
    override = resolve_env_alias(_STATE_DIR_ENV, env=environment)
    if override is None:
        return None
    if override.startswith("~"):
        if not verified_home or not os.path.isabs(verified_home) or (override != "~" and not override.startswith("~/")):
            raise _UnverifiedJobHome("The loaded Fleet job's home-relative state directory could not be verified.")
        override = verified_home.rstrip("/") + override[1:] or "/"
    return str(_fleet_runtime(Path(workspace_root), state_dir=override).state_dir)


def _state_dir_matches(workspace_root: Path, override: str | None) -> bool:
    """Compare the caller's state directory with the job's effective directory."""
    from workbay_protocol.env_aliases import resolve_env_alias
    from workbay_protocol.state_layout import resolve_state_layout

    from .fleet_cli import _same_fleet_path

    if override is None and resolve_env_alias(_STATE_DIR_ENV) is None:
        return True
    runtime = _fleet_runtime(workspace_root)
    if override is None:
        # A job without an explicit override uses the primary worktree's default.
        override = str(resolve_state_layout(runtime.workspace_root, environ={}).state_dir)
    return _same_fleet_path(override, runtime.state_dir)


def _loaded_state_dir_matches(status: dict, workspace_root: Path) -> bool:
    # A present null means the loaded job was verified to use the default.
    return "loaded_state_dir_override" in status and _state_dir_matches(workspace_root, status["loaded_state_dir_override"])


def _plist_executable(job: dict) -> str | None:
    args = job.get("ProgramArguments")
    return _job_executable(_program(job), args)


def _program(job: dict) -> object:
    args = job.get("ProgramArguments")
    # launchd uses Program in preference to ProgramArguments[0] when present.
    return job.get("Program", args[0] if isinstance(args, list) and args else None)


def _job_executable(program: object, args: object) -> str | None:
    if program == _ENV:
        if not isinstance(args, list) or _startup_overrides(args) is None:
            return None
        program = args[-6]
    return _identity_path(program, "Program", directory=False)


def _managed_startup(job: dict) -> bool:
    args = job.get("ProgramArguments")
    return (
        _program(job) == _ENV and _fleet_port(args) is not None
        and (overrides := _startup_overrides(args)) is not None
        and job.get("EnvironmentVariables", {}) == overrides
    )


def _managed_lifecycle(job: dict) -> bool:
    # Plists installed before ThrottleInterval was rendered remain managed.
    throttle = job.get("ThrottleInterval")
    return (
        job.get("RunAtLoad") is True and job.get("KeepAlive") is True
        and ("ThrottleInterval" not in job or (type(throttle) is int and throttle > 0))
    )


def _read_plist_metadata(data: bytes | None) -> tuple[int | None, str | None, str | None]:
    job = _decode_plist(data)
    port = _fleet_port(job.get("ProgramArguments"))
    root = _identity_path(job.get("WorkingDirectory"), "WorkingDirectory", directory=True)
    return port, root, _plist_executable(job)


def _loaded_environment(live: str, indentation: str) -> dict[str, str] | None:
    indent = re.escape(indentation)
    headers = list(re.finditer(rf"^{indent}environment[ \t]*=[ \t]*", live, re.MULTILINE))
    if len(headers) != 1:
        return None
    header = headers[0]
    block = re.match(
        rf"\{{[ \t]*(?:\}}|\r?\n(.*?)^{indent}\}})[ \t]*\r?$",
        live[header.end():],
        re.MULTILINE | re.DOTALL,
    )
    if block is None:
        return None
    environment = {}
    for line in (block[1] or "").splitlines():
        variable = re.fullmatch(r"[ \t]*([^\s=]+)[ \t]*=>[ \t]*(.*)", line)
        if variable is None or variable[1] in environment:
            return None
        environment[variable[1]] = variable[2]
    if _STATE_DIR_ENV not in environment and re.search(
        rf"^[ \t]*{_STATE_DIR_ENV}[ \t]*=>", live, re.MULTILINE,
    ):
        # A value in another launchctl environment section may be inherited.
        return None
    return environment


def _single_launchctl_int(live: str, pattern: str) -> int | None:
    values = set(re.findall(pattern, live, re.MULTILINE))
    return int(values.pop()) if len(values) == 1 else None


def _loaded_exit_evidence(live: str) -> dict:
    """Report launchd's run count and last exit code so a respawn loop is visible in status."""
    run_count = _single_launchctl_int(live, r"^[ \t]*runs[ \t]*=[ \t]*([0-9]{1,10})[ \t]*\r?$")
    # Before the first exit launchctl prints "(never exited)", which yields None.
    last_exit_code = _single_launchctl_int(live, r"^[ \t]*last exit code[ \t]*=[ \t]*(-?[0-9]{1,10})[ \t]*\r?$")
    return {
        "loaded_runs": run_count,
        "loaded_last_exit_code": last_exit_code,
        "crash_loop_suspected": (
            last_exit_code is not None and last_exit_code != 0 and (run_count is None or run_count >= 1)
        ),
    }


def _loaded_identity(live: str, job: dict) -> dict:
    """Verify the loaded job against the plist using positive launchctl evidence."""
    arguments = re.search(
        r"^[ \t]*arguments[ \t]*=[ \t]*(?:\{[ \t]*\r?\n(.*?)^[ \t]*\}[ \t]*\r?$)?",
        live,
        re.MULTILINE | re.DOTALL,
    )
    block = arguments[1] if arguments is not None else None
    args = [line.lstrip(" \t") for line in block.splitlines()] if block else None
    port = _fleet_port(args)
    directory = re.search(r"^[ \t]*working directory[ \t]*=[ \t]*([^\r\n]*)", live, re.MULTILINE)
    root = _identity_path(directory[1] if directory else None, "working directory", directory=True)
    program = re.search(r"^([ \t]*)program[ \t]*=[ \t]*([^\r\n]*)", live, re.MULTILINE)
    program_path = program[2] if program else None
    executable = _job_executable(program_path, args)
    pids = re.findall(r"^[ \t]*pid[ \t]*=[ \t]*([1-9][0-9]{0,9})[ \t]*$", live, re.MULTILINE)
    complete = args is not None and root is not None and executable is not None
    matches = (
        complete and port is not None and args == job.get("ProgramArguments")
        and root == job.get("WorkingDirectory") and program_path == _program(job)
    )
    identity = {
        "loaded_pid": int(pids[0]) if len(pids) == 1 else None,
        "loaded_port": port,
        "loaded_workspace_root": root,
        "loaded_executable": executable,
        "config_matches_loaded": matches,
        "loaded_identity_state": ("match" if matches else "mismatch") if complete else "unknown",
        **_loaded_exit_evidence(live),
    }
    if args is None or root is None or executable is None or program is None:
        return identity
    environment = _startup_overrides(args) if program_path == _ENV else _loaded_environment(live, program[1])
    if environment is None:
        return identity
    plist_environment = job.get("EnvironmentVariables", {})
    home = environment.get("HOME")
    verified_home = (
        home if matches and isinstance(plist_environment, dict) and plist_environment.get("HOME") == home else None
    )
    try:
        if matches:
            identity["state_dir_override"] = _plist_state_dir_override(job, root, verified_home=verified_home)
        override = _effective_state_dir_override(environment, root, verified_home=verified_home)
    except (OSError, ValueError, _LaunchdError):
        # The executable and arguments may be known even when the ledger cannot be identified.
        return identity
    return {**identity, "loaded_state_dir_override": override}


def matching_daemon_port(status: dict, workspace_root: Path, port: int | None) -> int | None:
    """Return a verified port for this workspace, optionally constrained to one port."""
    from .fleet_cli import _fleet_path_matches

    configured_port = status.get("port")
    configured_root = status.get("workspace_root")
    executable = status.get("executable")
    if (
        status.get("ok") is not True
        or status.get("installed") is not True
        or type(configured_port) is not int
        or not 1 <= configured_port <= 65535
        or not isinstance(executable, str)
        or not Path(executable).is_absolute()
        or (port is not None and port != configured_port)
    ):
        return None
    if status.get("state") != "not_loaded" or status.get("loaded") is not False:
        loaded_port = status.get("loaded_port")
        if (
            status.get("loaded") is not True
            or status.get("config_matches_loaded") is not True
            or type(loaded_port) is not int or loaded_port != configured_port
            or status.get("loaded_workspace_root") != configured_root
            or status.get("loaded_executable") != executable
        ):
            return None
    return configured_port if _fleet_path_matches(configured_root, workspace_root) else None


def _daemon_owns_listener(status: dict, workspace_root: Path, port: int, *, timeout: float) -> bool:
    """Require the verified LaunchAgent PID to own this IPv4 loopback listener."""
    pid = status.get("loaded_pid")
    if (
        status.get("state") != "running"
        or type(pid) is not int or pid <= 0
        or matching_daemon_port(status, workspace_root, port) is None
    ):
        return False
    endpoint = f"127.0.0.1:{port}"
    try:
        result = subprocess.run(
            ["/usr/sbin/lsof", "-nP", "-a", "-p", str(pid), f"-i4TCP@{endpoint}", "-sTCP:LISTEN", "-Fpn"],
            capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=timeout, check=False,
        )
    except (OSError, subprocess.TimeoutExpired, UnicodeError):
        return False
    fields = result.stdout.splitlines()
    return result.returncode == 0 and [v for v in fields if v.startswith("p")] == [f"p{pid}"] and f"n{endpoint}" in fields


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


def _apply_action(
    action: str, agent: Path, workspace_root: Path, port: int, target_executable: Path | None, *, status_timeout: float,
    require_scoped_briefs: bool,
) -> dict:
    try:
        current = _read_plist(agent)
    except PermissionError:
        if action not in ("status", "install"):
            raise
        # An unreadable regular file supplies no configuration evidence.
        current = None
    job = _decode_plist(current)

    if action == "install":
        assert target_executable is not None
        workspace_root = workspace_root.absolute()
        if not workspace_root.is_dir():
            raise ValueError("workspace root must be an existing directory")
        log_dir = Path.home() / "Library" / "Logs" / "WorkBay"
        desired = render_launchd_plist(workspace_root, port, target_executable, log_dir).encode()
        _preflight_job(_decode_plist(desired), require_scoped_briefs=require_scoped_briefs)
    managed_startup = _managed_startup(job)
    if action in ("install", "restart") and not managed_startup and (
        job.get("EnvironmentVariables", {}) != {} or _program(job) == _ENV
    ):
        raise _incompatible_startup()
    if action == "restart":
        configured_port, configured_root, configured_executable = _read_plist_metadata(current)
        if configured_port is None or configured_root is None:
            raise _LaunchdError("not_installed", "Run workbay fleet daemon install to install the LaunchAgent.")
        if configured_executable != str(target_executable):
            raise _stale_executable()
        if not managed_startup:
            raise _incompatible_startup()
        if not _managed_lifecycle(job):
            raise _LaunchdError(
                "incompatible_startup",
                "Fleet LaunchAgent requires RunAtLoad and KeepAlive. Run `workbay fleet daemon install`.",
            )
        if not _state_dir_matches(Path(configured_root), _plist_state_dir_override(job, configured_root)):
            raise _LaunchdError(
                "incompatible_startup",
                f"Fleet LaunchAgent uses a different state directory. "
                f"Run `workbay fleet daemon install` with the intended {_STATE_DIR_ENV}.",
            )
        _preflight_job(job, require_scoped_briefs=require_scoped_briefs)

    live = _launchctl(launchd_status_command(), allow_missing=True, timeout=status_timeout)
    state = "not_loaded" if live is None else "loaded"
    if live is not None and re.search(r"^\s*state\s*=\s*running\s*$", live, re.MULTILINE):
        state = "running"

    if action == "install":
        log_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        if live is not None and (
            current != desired or not _loaded_identity(live, _decode_plist(desired))["config_matches_loaded"]
        ):
            _launchctl(launchd_bootout_command())
            live = None
        if current != desired:
            _install_plist(agent, desired)
            current = desired
        if live is None:
            _launchctl(launchd_bootstrap_command(agent))
            state = "loaded"
    elif action == "restart":
        if live is not None:
            loaded = _loaded_identity(live, job)
            if loaded.get("loaded_executable") not in (None, str(target_executable)):
                raise _stale_executable()
            if not loaded["config_matches_loaded"]:
                raise _LaunchdError(
                    "loaded_identity_unverified",
                    "Fleet LaunchAgent does not have a verified loaded configuration. "
                    "Run `workbay fleet daemon install` from the current installation.",
                )
            _launchctl(launchd_kickstart_command(restart=True))
        else:
            _launchctl(launchd_bootstrap_command(agent))
        state = "loaded"
    elif action == "uninstall":
        if live is not None:
            _launchctl(launchd_bootout_command())
        agent.unlink(missing_ok=True)
        current, state = None, "not_loaded"
    configured_port, configured_root, configured_executable = _read_plist_metadata(current)
    result = dict(installed=current is not None, loaded=state != "not_loaded", state=state, port=configured_port)
    if action == "status":
        result["workspace_root"] = configured_root
        result["executable"] = configured_executable
        result["managed_startup"] = managed_startup and _managed_lifecycle(job)
        if live is not None:
            result.update(_loaded_identity(live, job))
        if "state_dir_override" not in result:
            try:
                result["state_dir_override"] = _plist_state_dir_override(job, configured_root)
            except _UnverifiedJobHome:
                result["state_dir_override"] = None
        if require_scoped_briefs:
            if (
                state != "running"
                or not result["managed_startup"]
                or matching_daemon_port({**result, "ok": True}, workspace_root, port) is None
                or not _loaded_state_dir_matches(result, workspace_root)
            ):
                raise _LaunchdError(
                    "loaded_identity_unverified", "The running Fleet LaunchAgent configuration could not be verified.",
                )
            _preflight_job(job, require_scoped_briefs=True)
    return result


def _preflight_job(job: dict, *, require_scoped_briefs: bool) -> None:
    if not check_studio_server_available(job, require_scoped_briefs=require_scoped_briefs):
        remedy = _NATIVE_STUDIO_INSTALL_REMEDY if require_scoped_briefs else STUDIO_INSTALL_REMEDY
        raise _LaunchdError("studio_unavailable", remedy)


def _incompatible_startup() -> _LaunchdError:
    return _LaunchdError(
        "incompatible_startup",
        "Fleet LaunchAgent startup configuration could not be verified. "
        "Remove any custom EnvironmentVariables and run `workbay fleet daemon install`.",
    )


def _stale_executable() -> _LaunchdError:
    return _LaunchdError(
        "stale_executable",
        "Fleet LaunchAgent uses a different WorkBay executable. "
        "Run `workbay fleet daemon install` from the current installation.",
    )


def manage_daemon(
    action: str, *, workspace_root: Path, port: int = DEFAULT_PORT, status_timeout: float = _LAUNCHCTL_TIMEOUT,
    require_scoped_briefs: bool = False,
) -> dict:
    result = dict(source=f"workbay fleet daemon {action}", label=LABEL, operation=action)
    if action == "status":
        result["workspace_root"] = None
        result["executable"] = None
    if platform.system() != "Darwin":
        return {**result, "ok": False, "error": {"kind": "unsupported_platform", "message": "Fleet daemon needs macOS."}}
    try:
        target_executable = None
        if action in ("install", "restart"):
            target_executable = _workbay_executable()
        home = Path.home()
        agent = plist_path(home)
        result["plist_path"] = str(agent)
        with nullcontext() if action == "status" else _lifecycle_lock(home):
            state = _apply_action(
                action, agent, workspace_root, port, target_executable,
                status_timeout=status_timeout, require_scoped_briefs=require_scoped_briefs,
            )
    except _LaunchdError as exc:
        error = {"kind": exc.kind, "message": str(exc)}
    except (OSError, ValueError) as exc:
        error = {"kind": "agent_file_error", "message": str(exc)}
    else:
        return {**result, "ok": True, **state}
    return {**result, "ok": False, "error": error}
