"""Read-only Orca admission diagnostics for bootstrap doctor."""

from __future__ import annotations

import errno
import json
import math
import os
import re
import shutil
import socket
import stat
import subprocess
import sys
from collections.abc import Callable, Mapping
from concurrent.futures import Future, wait
from dataclasses import asdict
from functools import partial
from pathlib import Path
from threading import TIMEOUT_MAX, Thread
from time import monotonic
from typing import Any, TypeVar

from workbay_protocol.paths import assert_not_installer_owned, resolve_workspace_state_paths
from workbay_protocol.remote_probe import REMOTE_GATE_HOST_ENV

_GATE_CONFIG = ".workbay/remote-gate.env"
_MAX_GATE_CONFIG_BYTES = 64 * 1024
_REGULAR_GATE_CONFIG_REQUIRED = "The remote-gate configuration must be a regular, non-symlink file."
_DEFAULT_TOTAL_TIMEOUT_S = 20.0
_AUTHORITY_HOST_ENV = "WORKBAY_HANDOFF_AUTHORITY_HOST_ID"
_INVENTORY_KEYS = {"environment": "environments", "host": "hosts"}
_INVENTORY_KINDS = {
    "local": "local",
    "ssh": "ssh",
    "orca": "remote",
    "remote": "remote",
    "server": "remote",
    "orca_server": "remote",
    "environment": "remote",
}
_ENVIRONMENT_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")
_ENVIRONMENT_LINE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*[ \t]{2,}(\S+)[ \t]{2,}(?:wss?://\S+|no-endpoint)")
_HOST_LINE = re.compile(r"(orca server|ssh target|local)[ \t]+(\S+)(.*)")
_HOST_KINDS = {"orca server": "remote", "ssh target": "ssh", "local": "local"}
_SSH_HOST_METADATA = re.compile(r"[ \t]{2,}(?:\S+|platform unknown)[ \t]{2,}(?:connected|disconnected)[ \t]*")
_SELECTOR_FLAGS = {"remote": "--environment ", "local": "--host ", "ssh": "--host "}
_INVENTORY_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_ORCA_CLI_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]*")
_CONTROL_CHARACTERS = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_BUDGET_EXHAUSTED = "Orca diagnostic aggregate timeout budget exhausted."
_DIAGNOSTIC_OUTCOMES = {
    (True, True): ("warning", "refused"),
    (True, False): ("warning", "refused"),
    (False, True): ("info", "degraded"),
    (False, False): ("info", "ok"),
}
_Observation = TypeVar("_Observation")


class _RemoteGateConfigError(Exception):
    """The remote gate configuration failed a file safety check."""


class _ScratchRootError(Exception):
    """The Orca scratch root failed a directory safety check."""


def _observe_before_deadline(observe: Callable[[], _Observation], deadline: float) -> _Observation:  # noqa: UP047 - Python 3.11 support
    """Bound the wait for filesystem I/O and keep late results in a private future."""
    if monotonic() >= deadline:
        raise TimeoutError
    result: Future[_Observation] = Future()

    def run() -> None:
        try:
            observation = observe()
        except Exception as exc:  # noqa: BLE001 - relay errors to the caller
            result.set_exception(exc)
        else:
            result.set_result(observation)

    try:
        Thread(target=run, daemon=True).start()
    except RuntimeError as exc:
        message = "The observation worker could not be started."
        raise OSError(message) from exc
    wait_s = min(TIMEOUT_MAX, max(0.0, deadline - monotonic()))
    completed, _ = wait((result,), timeout=wait_s)
    if not completed or monotonic() >= deadline:
        raise TimeoutError
    return result.result()


def _read_remote_gate_config(config: Path, deadline: float) -> bytes | None:
    flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
    try:
        fd = os.open(config, flags)
    except FileNotFoundError:
        return None
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENXIO, errno.ENODEV, errno.EOPNOTSUPP):
            raise _RemoteGateConfigError(_REGULAR_GATE_CONFIG_REQUIRED) from exc
        raise

    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise _RemoteGateConfigError(_REGULAR_GATE_CONFIG_REQUIRED)
        size_issue = f"The remote-gate configuration exceeds the {_MAX_GATE_CONFIG_BYTES}-byte size limit."
        if info.st_size > _MAX_GATE_CONFIG_BYTES:
            raise _RemoteGateConfigError(size_issue)

        raw = bytearray()
        while len(raw) <= _MAX_GATE_CONFIG_BYTES:
            if monotonic() >= deadline:
                raise TimeoutError
            # One extra byte detects growth after fstat and distinguishes EOF at the cap.
            chunk = os.read(fd, _MAX_GATE_CONFIG_BYTES + 1 - len(raw))
            if not chunk:
                return bytes(raw)
            raw.extend(chunk)
        raise _RemoteGateConfigError(size_issue)
    finally:
        os.close(fd)


def _parse_remote_gate_config(raw: bytes) -> str | None:
    host = None
    # Preserve CRs: the shell removes only one trailing CR from each line.
    for raw_line in raw.decode("utf-8").split("\n"):
        line = raw_line.removesuffix("\r").lstrip(" \t")
        if line.startswith(("export ", "export\t")):
            line = line[len("export") :].lstrip(" \t")
        if not line.startswith("REMOTE_GATE_HOST="):
            continue
        value = line.split("=", 1)[1]
        if len(value) >= 2 and value.startswith("'") and value.endswith("'"):
            value = value[1:-1]
            if "'" in value:
                continue
        elif len(value) >= 2 and value.startswith('"') and value.endswith('"'):
            value = value[1:-1]
            if any(char in value for char in ("$", "`", "\\")):
                continue
        elif any(char not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789@._:/-" for char in value):
            continue
        # Like printf -v in the shell reader, the last valid assignment wins.
        host = value or None
    return host


def parse_remote_gate_host(
    target: Path, env: Mapping[str, str] | None = None, *, deadline: float | None = None
) -> str | None:
    """Mirror remote_probe.resolve_remote_gate_host with a bounded file read."""
    env_value = (os.environ if env is None else env).get(REMOTE_GATE_HOST_ENV, "").strip()
    if env_value:
        return env_value

    read_deadline = monotonic() + _DEFAULT_TOTAL_TIMEOUT_S if deadline is None else deadline

    def read_config() -> str | None:
        raw = _read_remote_gate_config(target / _GATE_CONFIG, read_deadline)
        return _parse_remote_gate_config(raw) if raw is not None else None

    # O_NONBLOCK does not bound regular-file I/O on a stalled filesystem.
    return _observe_before_deadline(read_config, read_deadline)


def _selector_target(value: object, kind: str, name: str, *, allow_bare: bool = False) -> str | None:
    flag = _SELECTOR_FLAGS[kind]
    if not isinstance(value, str) or (not allow_bare and not value.startswith(flag)):
        return None
    target = value.removeprefix(flag)
    if kind == "ssh":
        identifier = target.removeprefix("ssh:")
        return identifier if identifier != target and _INVENTORY_ID.fullmatch(identifier) else None
    expected = "local" if kind == "local" else name
    return expected if target == expected else None


def _id_target(value: object, kind: str, name: str) -> str | None:
    # Saved SSH targets and environments can use opaque IDs distinct from their names.
    if kind != "local" and isinstance(value, str) and _INVENTORY_ID.fullmatch(value) and value.casefold() != "local":
        return value
    return _selector_target(value, kind, name, allow_bare=True)


def _json_inventory_rows(output: str, command: str, issues: list[str]) -> list[tuple[str, str]]:
    operation = f"{command} list"
    prefix = f"orca {operation}"
    try:
        payload = json.loads(output)
    except (ValueError, RecursionError):
        issues.append(f"{prefix} returned malformed inventory JSON.")
        return []
    if isinstance(payload, dict):
        exit_code = payload.get("exit_code", 0)
        if type(exit_code) is not int or exit_code != 0:
            issues.append(f"{prefix} failed because its inventory envelope has an invalid exit_code. Expected integer 0.")
            return []
        if payload.get("operation", operation) != operation:
            issues.append(f"{prefix} failed because its inventory envelope has an unexpected operation.")
            return []
        if payload.get("ok", True) is True:
            result = payload.get("result", payload)
            payload = result.get(_INVENTORY_KEYS[command]) if isinstance(result, dict) else None
    if not isinstance(payload, list):
        issues.append(f"{prefix} inventory JSON must contain a list of {_INVENTORY_KEYS[command]}.")
        return []

    rows = []
    for number, row in enumerate(payload, start=1):
        name = row.get("name") if isinstance(row, dict) else None
        if not isinstance(name, str) or not name.strip():
            issues.append(f"{prefix} JSON row {number} must be an object with a nonempty string name.")
            continue
        name = name.strip()
        kind = row.get("kind")
        if "kind" not in row:
            # Infer a kind only from the known schemas for kindless records.
            if command == "environment" and "id" in row and isinstance(row.get("endpoints"), list):
                kind = "environment"
            elif command == "host" and row.get("id") == "local" and row.get("selector") == "--host local":
                kind = "local"
        normalized = _INVENTORY_KINDS.get(kind) if isinstance(kind, str) else None
        if normalized is None:
            issues.append(f"{prefix} JSON row {number} has an unrecognized inventory kind.")
            continue
        selected = None
        if "selector" in row:
            selected = _selector_target(row["selector"], normalized, name, allow_bare=True)
            if selected is None:
                issues.append(f"{prefix} JSON row {number} has an invalid or conflicting selector.")
                continue
        if "id" in row:
            identifier = _id_target(row["id"], normalized, name)
            if identifier is None or (normalized == "ssh" and selected is not None and identifier != selected):
                issues.append(f"{prefix} JSON row {number} has an invalid or conflicting id.")
                continue
        rows.append((normalized, name))
    return rows


def _text_inventory_row(line: str, command: str) -> tuple[str, str] | None:
    if line == "local":
        return "local", "local"
    if match := _HOST_LINE.fullmatch(line):
        marker, name, suffix = match.groups()
        kind = _HOST_KINDS[marker]
        if not suffix:
            return kind, name
        # Full host-list rows include platform/connection metadata followed by
        # the selector. Require the selector to agree with the row's kind.
        metadata, arrow, selector = suffix.rpartition(" -> ")
        # An SSH selector carries an opaque ID. Only discard recognized columns
        # so the rest of an ambiguous host name cannot become metadata.
        if kind == "ssh" and metadata.strip() and not _SSH_HOST_METADATA.fullmatch(metadata):
            return None
        if arrow and _selector_target(selector.strip(), kind, name) is not None:
            return kind, name
        return None
    if command == "environment" and (match := _ENVIRONMENT_LINE.fullmatch(line)):
        return "remote", match[1]
    return None


def _inventory_rows(output: str, command: str, issues: list[str]) -> list[tuple[str, str]]:
    output = output.strip()
    if command == "host" and not output:
        issues.append("orca host list returned blank stdout. An explicit host inventory is required.")
        return []
    if output.startswith(("[", "{")):
        return _json_inventory_rows(output, command, issues)
    if command == "environment" and output == "No saved environments.":
        return []
    rows = []
    for number, line in enumerate(output.splitlines(), start=1):
        if not line.strip():
            continue
        row = _text_inventory_row(line.strip(), command)
        if row is None:
            issues.append(f"orca {command} list returned an unrecognized text row at line {number}.")
        else:
            rows.append(row)
    return rows


def _resolve_orca_cli(env: Mapping[str, str]) -> tuple[str | None, str | None]:
    path = env.get("PATH", os.defpath)
    override = env.get("ORCA_CLI_COMMAND")
    if override is None:
        if sys.platform.startswith("linux"):
            executable = shutil.which("orca", path=path) if "ORCA_TERMINAL_HANDLE" in env else None
            executable = executable or shutil.which("orca-ide", path=path)
        else:
            executable = shutil.which("orca", path=path)
    else:
        if (
            not override
            or override != override.strip()
            or _CONTROL_CHARACTERS.search(override)
            or (not os.path.isabs(override) and not _ORCA_CLI_NAME.fullmatch(override))
        ):
            return None, "ORCA_CLI_COMMAND must name a single Orca executable or an absolute executable path."
        executable = shutil.which(override, path=path)
    if executable is None:
        return None, "Orca runtime CLI executable could not be found."
    if os.path.realpath(executable) in {"/bin/orca", "/usr/bin/orca"}:
        return None, "The Orca executable resolves to the GNOME screen reader. The Orca runtime CLI is required."
    return executable, None


def _has_git_metadata(directory: Path) -> bool:
    marker = directory / ".git"
    try:
        info = marker.lstat()
    except FileNotFoundError:
        info = None
    if info is not None:
        if not stat.S_ISDIR(info.st_mode):
            return True
        # An empty .git directory contains no repository metadata.
        with os.scandir(marker) as entries:
            if next(entries, None) is not None:
                return True
    # Bare repositories have Git metadata directly in the directory.
    return (directory / "HEAD").is_file() and (
        (directory / "objects").is_dir() or (directory / "commondir").is_file()
    )


def _handoff_workspace_root(target: Path, env: Mapping[str, str], deadline: float) -> Path:
    """Mirror RuntimeConfig.for_repo discovery and require a known root for Git checkouts."""
    start = target.expanduser().resolve(strict=True)
    # Confirm that there is no Git metadata before using the non-Git fallback.
    if not any(_has_git_metadata(directory) for directory in (start, *start.parents)):
        return start

    git_env = dict(env)
    for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE"):
        git_env.pop(key, None)
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError
    result = subprocess.run(  # noqa: S603 - read-only Git lookup rooted at the target
        ["git", "-C", str(start), "rev-parse", "--git-common-dir"],  # noqa: S607 - uses the caller's PATH
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=remaining,
        check=True,
        env=git_env,
    )
    common_dir = result.stdout.strip()
    if not common_dir:
        message = "Git did not identify a common directory."
        raise RuntimeError(message)
    common_path = (start / common_dir).resolve(strict=True)
    if not common_path.is_dir():
        raise NotADirectoryError(common_path)
    return common_path.parent if common_path.name == ".git" else common_path


def _writable_handoff_db(workspace: Path, env: Mapping[str, str]) -> bool:
    paths = resolve_workspace_state_paths(workspace, env=env).resolved()
    assert_not_installer_owned(paths)
    db_path = paths.handoff_db_path
    try:
        info = db_path.stat()
    except FileNotFoundError:
        return False
    return stat.S_ISREG(info.st_mode) and os.access(db_path, os.W_OK)


def _scratch_disk_snapshot(workspace: Path, scratch: Path, deadline: float) -> tuple[int, int]:
    """Measure allocated blocks through the owned scratch directory descriptor."""
    hardlinks: set[tuple[int, int]] = set()

    def check_deadline() -> None:
        if monotonic() >= deadline:
            raise TimeoutError

    def allocated_blocks(directory_fd: int, info: os.stat_result) -> int:
        check_deadline()
        blocks = info.st_blocks
        with os.scandir(directory_fd) as entries:
            for entry in entries:
                check_deadline()
                child = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(child.st_mode):
                    child_fd = os.open(entry.name, flags, dir_fd=directory_fd)
                    try:
                        blocks += allocated_blocks(child_fd, os.fstat(child_fd))
                    finally:
                        os.close(child_fd)
                else:
                    inode = (child.st_dev, child.st_ino)
                    if child.st_nlink <= 1 or inode not in hardlinks:
                        blocks += child.st_blocks
                        if child.st_nlink > 1:
                            hardlinks.add(inode)
        return blocks

    check_deadline()
    try:
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        root_fd = os.open(scratch, flags)
    except TimeoutError:
        raise
    except (AttributeError, OSError, ValueError) as exc:
        raise _ScratchRootError from exc

    try:
        check_deadline()
        root_info = os.fstat(root_fd)
        if not stat.S_ISDIR(root_info.st_mode) or root_info.st_uid != os.getuid():
            raise _ScratchRootError
        blocks = allocated_blocks(root_fd, root_info)
        check_deadline()
        free = shutil.disk_usage(workspace).free
        check_deadline()
        return free, blocks * 512  # st_blocks counts 512-byte sectors.
    finally:
        os.close(root_fd)


def _positive_timeout(value: float, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not 0 < value < math.inf:
        message = f"{name} must be a finite positive number"
        raise ValueError(message)
    return float(value)


def inspect_orca_remote_host(
    target: Path,
    *,
    env: Mapping[str, str] | None = None,
    timeout_s: float = 5.0,
    total_timeout_s: float | None = None,
    vm_free_bytes: int | None = None,
    tmp_scratch_bytes: int | None = None,
) -> dict[str, Any]:
    """Report remote-only readiness and apply guards to observed host facts.

    Disk measurements can be supplied by a caller. On the configured local
    authority, the coordinator's scratch setting also enables a local disk
    probe. Other hosts leave disk headroom unmeasured.
    """
    timeout_s = _positive_timeout(timeout_s, "timeout_s")
    if total_timeout_s is None:
        total_timeout_s = max(timeout_s * 4.0, _DEFAULT_TOTAL_TIMEOUT_S)
    deadline = monotonic() + _positive_timeout(total_timeout_s, "total_timeout_s")
    effective_env = dict(os.environ if env is None else env)
    finding = {"kind": "orca_remote_host", "path": _GATE_CONFIG}
    try:
        from workbay_orchestrator_mcp.orchestration import orca_remote_host
    except ImportError:
        message = "Orca admission guards are unavailable. Install mcp-workbay-orchestrator to run them."
        return {
            **finding,
            "severity": "info",
            "status": "unavailable",
            "detail": message,
            "inventory_complete": False,
            "probe_issues": [message],
        }

    probe_issues: list[str] = []
    refusals: list[str] = []

    def remaining_budget() -> float:
        remaining = deadline - monotonic()
        if remaining <= 0 and _BUDGET_EXHAUSTED not in probe_issues:
            probe_issues.append(_BUDGET_EXHAUSTED)
        return remaining

    def run_probe(argv: list[str], label: str, *, process_env: Mapping[str, str]) -> str | None:
        remaining = remaining_budget()
        if remaining <= 0:
            return None
        try:
            result = subprocess.run(  # noqa: S603 - fixed commands and validated SSH destinations
                argv,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                errors="replace",
                timeout=min(timeout_s, remaining),
                check=False,
                env=process_env,
            )
        except subprocess.TimeoutExpired:
            probe_issues.append(f"{label} timed out.")
            return None
        except (OSError, OverflowError) as exc:
            probe_issues.append(f"{label} failed ({type(exc).__name__}).")
            return None
        if remaining_budget() <= 0:
            return None
        if result.returncode:
            probe_issues.append(f"{label} failed with exit code {result.returncode}.")
            return None
        return result.stdout or ""

    environments: dict[str, str] = {}
    ssh_targets: set[str] = set()
    observed_kinds: dict[str, str] = {}
    orca_path = None
    if remaining_budget() > 0:
        discovery_deadline = min(deadline, monotonic() + timeout_s)
        try:
            orca_path, discovery_issue = _observe_before_deadline(
                partial(_resolve_orca_cli, effective_env), discovery_deadline
            )
        except TimeoutError:
            probe_issues.append("Orca runtime CLI executable discovery timed out.")
        except (OSError, RecursionError, ValueError):
            probe_issues.append("Orca runtime CLI executable discovery could not be completed.")
        else:
            if discovery_issue is not None:
                probe_issues.append(discovery_issue)
    if orca_path:
        # Inventory must come from the local profile even inside a shell
        # configured to route Orca commands to another runtime.
        local_orca_env = effective_env.copy()
        for key in ("ORCA_ENVIRONMENT", "ORCA_PAIRING_CODE", "ORCA_REMOTE_PAIRING"):
            local_orca_env.pop(key, None)
        for command in _INVENTORY_KEYS:
            output = run_probe([orca_path, command, "list"], f"orca {command} list", process_env=local_orca_env)
            if output is None:
                continue
            seen: set[str] = set()
            for kind, name in _inventory_rows(output, command, probe_issues):
                key = name.strip().casefold()
                previous_kind = observed_kinds.get(key)
                if kind == "remote" and (not _ENVIRONMENT_NAME.fullmatch(name) or key == "local"):
                    probe_issues.append(f"orca {command} list returned an invalid environment name.")
                    continue
                if previous_kind not in (None, kind) or (kind != "ssh" and key in seen):
                    probe_issues.append(f"orca {command} list returned a duplicate or conflicting environment name.")
                    continue
                observed_kinds[key] = kind
                seen.add(key)
                if kind == "ssh":
                    ssh_targets.add(name)
                elif previous_kind is None:
                    environments[name] = kind
    inventory_complete = not probe_issues
    paired = [name for name, kind in environments.items() if kind == "remote"]

    gate_host = None
    try:
        gate_host = parse_remote_gate_host(target, effective_env, deadline=deadline)
    except TimeoutError:
        probe_issues.append("The remote-gate configuration read timed out.")
    except _RemoteGateConfigError as exc:
        probe_issues.append(str(exc))
    except UnicodeError:
        probe_issues.append("The remote-gate configuration is not valid UTF-8.")
    except (AttributeError, OSError, ValueError):
        probe_issues.append("The remote-gate configuration could not be read.")
    else:
        if gate_host is None:
            probe_issues.append("No remote gate SSH target is configured.")

    def check_ssh_target(name: str) -> dict[str, Any] | None:
        validate = orca_remote_host.validate_paired_host_target
        decision = validate(ssh_target=name, resolved_user=None, paired_environments=paired)
        if decision.admitted or decision.reason == orca_remote_host.SSH_USER_UNRESOLVED:
            # POSIX subprocess lookup uses the same PATH as the child environment.
            output = run_probe(["ssh", "-G", "--", name], "ssh -G", process_env=effective_env)
            if output is None:
                return None
            users = [line.split() for line in output.splitlines() if line.startswith(("user ", "user\t"))]
            if len(users) != 1 or len(users[0]) != 2:
                probe_issues.append("ssh -G did not resolve a unique SSH user.")
                return None
            decision = validate(ssh_target=name, resolved_user=users[0][1], paired_environments=paired)
        if decision.reason:
            refusals.append(decision.reason)
        return asdict(decision)

    saved_targets = {name: check_ssh_target(name) for name in sorted(ssh_targets)}
    gate_target = None
    if gate_host is not None:
        gate_target = saved_targets[gate_host] if gate_host in saved_targets else check_ssh_target(gate_host)

    authority_id = effective_env.get(_AUTHORITY_HOST_ENV, "").strip() or None
    try:
        local_id = socket.gethostname().split(".", 1)[0]
    except OSError:
        local_id = ""
    is_local_authority = authority_id is not None and authority_id == local_id
    workspace_root = None
    writer = None
    if not local_id:
        probe_issues.append("The local handoff authority host could not be identified.")
    elif remaining_budget() > 0:
        handoff_deadline = min(deadline, monotonic() + timeout_s)
        try:
            workspace_root = _observe_before_deadline(
                partial(_handoff_workspace_root, target, effective_env, handoff_deadline), handoff_deadline
            )
            writable_db = _observe_before_deadline(
                partial(_writable_handoff_db, workspace_root, effective_env), handoff_deadline
            )
        except (TimeoutError, subprocess.TimeoutExpired):
            probe_issues.append("The local handoff database write access probe timed out.")
        except (OSError, RuntimeError, ValueError, OverflowError, subprocess.SubprocessError):
            probe_issues.append("Local handoff database write access could not be observed.")
        else:
            writer = orca_remote_host.validate_single_writer_handoff(
                host_role="handoff_authority" if authority_id is None or is_local_authority else "paired_runtime",
                writable_handoff_db=writable_db,
                host_id=local_id if is_local_authority else None,
                authority_host_id=authority_id if is_local_authority else None,
            )
            if writer.reason:
                refusals.append(writer.reason)

    scratch = effective_env.get("WORKBAY_ORCA_SCRATCH_DIR")
    if vm_free_bytes is None and tmp_scratch_bytes is None and is_local_authority and scratch:
        scratch_path = Path(scratch)
        if not scratch_path.is_absolute():
            probe_issues.append("WORKBAY_ORCA_SCRATCH_DIR must be an absolute path.")
        elif workspace_root is None:
            probe_issues.append("Orca disk headroom could not be measured because the primary workspace root is unavailable.")
        elif remaining_budget() > 0:
            scratch_deadline = min(deadline, monotonic() + timeout_s)
            try:
                vm_free_bytes, tmp_scratch_bytes = _observe_before_deadline(
                    partial(_scratch_disk_snapshot, workspace_root, scratch_path, scratch_deadline), scratch_deadline
                )
            except TimeoutError:
                probe_issues.append("Orca scratch disk usage timed out.")
            except _ScratchRootError:
                probe_issues.append(
                    "Orca scratch root must be a readable, non-symlink directory owned by the current user."
                )
            except (OSError, RecursionError, ValueError):
                probe_issues.append("Orca disk headroom could not be measured.")
    disk = None
    if vm_free_bytes is not None or tmp_scratch_bytes is not None:
        disk = orca_remote_host.evaluate_disk_headroom_preflight(
            vm_free_bytes=vm_free_bytes if vm_free_bytes is not None else -1,
            tmp_scratch_bytes=tmp_scratch_bytes if tmp_scratch_bytes is not None else -1,
        )
        if disk.reason:
            refusals.append(disk.reason)

    budget_available = remaining_budget() > 0
    inventory_complete = inventory_complete and budget_available
    if inventory_complete:
        # Local display labels are inventory evidence, while placement takes only selectable tokens.
        placement_environments = {
            name: kind for name, kind in environments.items() if _ENVIRONMENT_NAME.fullmatch(name)
        }
        placement = orca_remote_host.resolve_remote_first_placement(
            mode="remote_only",
            environments=placement_environments,
            requested_environment=effective_env.get("ORCA_ENVIRONMENT") or None,
        )
        if placement.reason:
            refusals.append(placement.reason)
    else:
        # An incomplete inventory leaves positive SSH decisions unverified.
        saved_targets = {
            name: None if decision is not None and decision["admitted"] else decision
            for name, decision in saved_targets.items()
        }
        if gate_target is not None and gate_target["admitted"]:
            gate_target = None
        placement = orca_remote_host.PlacementDecision(
            admitted=False, reason="orca_inventory_incomplete", detail="Complete Orca inventory is required."
        )

    severity, label = _DIAGNOSTIC_OUTCOMES[bool(refusals), bool(probe_issues)]
    messages = [*dict.fromkeys(refusals), *probe_issues]
    if not messages:
        messages.append(placement.detail)
    if disk is None:
        messages.append("VM disk headroom unmeasured.")
    return {
        **finding,
        "severity": severity,
        "status": label,
        "detail": " ".join(messages),
        "inventory_complete": inventory_complete,
        "environments": environments,
        "ssh_targets": saved_targets,
        "host_target": gate_target,
        "placement": asdict(placement),
        "handoff_writer": asdict(writer) if writer is not None else None,
        "disk_headroom": asdict(disk) if disk is not None else None,
        "refusals": list(dict.fromkeys(refusals)),
        "probe_issues": probe_issues,
    }
