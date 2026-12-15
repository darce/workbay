"""Read-only OS SSH and Orca service preflight probes for the OCI pilot."""

from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import shlex
import subprocess
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from ipaddress import IPv4Address
from typing import Any

try:
    import workbay_orchestrator_mcp.orchestration.orca_remote_host as orca_remote_host
except ModuleNotFoundError as exc:
    if exc.name not in {
        "workbay_orchestrator_mcp",
        "workbay_orchestrator_mcp.orchestration",
        "workbay_orchestrator_mcp.orchestration.orca_remote_host",
    }:
        raise
    orca_remote_host = None


DISK_FLOOR_BYTES = 24 * 1024**3
TMP_BUDGET_BYTES = 8 * 1024**3
SSH_OPTIONS = (
    "-o", "BatchMode=yes",
    "-o", "ConnectTimeout=10",
    "-o", "ConnectionAttempts=1",
    "-o", "StrictHostKeyChecking=yes",
)
_PRIVILEGED_USERS = {
    "admin", "azureuser", "centos", "cloud-user", "core", "debian", "ec2-user",
    "fedora", "opc", "root", "ubuntu",
}
_USER = re.compile(r"[a-z_][a-z0-9_-]{0,31}")
_SITE_GATE = re.compile(r"[a-z][a-z0-9-]{0,24}-gate")
_HOST_LABEL = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
_COMMAND = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]*")
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_GNOME_PATHS = {"/usr/bin/orca", "/bin/orca"}
_VERSION = re.compile(r"(?:orca(?:-ide)? )?v?(\d+\.\d+\.\d+(?:[-+][a-z0-9.+-]+)?)", re.IGNORECASE)
_PATH_MISS = "No Orca runtime executable on the probed PATH. Installation status remains unknown."

_SECRET_LINK = re.compile(
    r"""orca://pair[^\s<>"']*|wss?://(?=[^\s<>"']*(?:[?&](?:token|access_token|code)=|@))[^\s<>"']+""",
    re.IGNORECASE,
)
_QUOTED_OR_BARE = r"""(?:"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|[^\s"'&,;<>}\]]+)"""
_LABELED_SECRET = re.compile(
    r"""(?<![\w-])(?:--pairing-code(?:\s*=\s*|\s+)|"""
    r"""(?:pairing[_-]?code|code|(?:access[_-]?|refresh[_-]?|bearer[_-]?)token|"""
    r"""api[_-]?key|password|secret)["']?\s*[:=]\s*)""" + _QUOTED_OR_BARE,
    re.IGNORECASE,
)
_AUTH_SECRET = re.compile(
    r"""(?<![\w-])(?:authorization["']?\s*:\s*["']?)?(?:bearer|basic)\s+""" + _QUOTED_OR_BARE,
    re.IGNORECASE,
)
_BARE_SECRET = re.compile(
    r"""(?<![a-z0-9])sk-[a-z0-9_-]+|(?<![\w-])"""
    r"""(?:eyJ[a-z0-9_-]+\.[a-z0-9_-]+\.[a-z0-9_-]+|[a-f0-9]{24,}|[a-z0-9_-]{32,}={0,2})(?![\w-])""",
    re.IGNORECASE,
)

# Emit only the named observations. Empty lookup records are observed PATH
# misses. Suppressed failures of measurement commands leave the fact absent.
_BOOTSTRAP_PROBE = r"""
export LC_ALL=C
emit() { printf 'orca-probe:%s=%s\n' "$1" "$2"; }
lookup() {
    path=$(command -v "$1" 2>/dev/null) || return
    case "$path" in /*) ;; *) return ;; esac
    [ -f "$path" ] && [ -x "$path" ] || return
    if [ "$platform" = Linux ]; then
        canonical=$(readlink -f -- "$path" 2>/dev/null) || return
        case "$canonical" in /usr/bin/orca|/bin/orca) path="$canonical";; esac
    fi
    printf '%s\n' "$path"
}
platform=$(uname -s 2>/dev/null)
uid=$(id -u 2>/dev/null) || uid=
user=$(id -un 2>/dev/null) || user=
emit platform "$platform"
emit arch "$(uname -m 2>/dev/null)"
emit uid "$uid"
emit user "$user"
emit orca_ide "$(lookup orca-ide)"
emit orcad "$(lookup orcad)"
"""

_HOST_PROBE = _BOOTSTRAP_PROBE + r"""
[ "$platform" = Linux ] || exit 0
if [ -n "$1" ]; then emit override "$(lookup "$1")"; fi
if linger=$(loginctl show-user "$uid" --property=Linger --value 2>/dev/null); then
    emit linger "$linger"
fi
emit user_manager "$(systemctl --user is-system-running 2>/dev/null)"
if cgroup=$(stat -f -c %T /sys/fs/cgroup 2>/dev/null); then
    emit cgroup "$cgroup"
fi
if [ "$cgroup" = cgroup2fs ]; then
    user_slice="/sys/fs/cgroup/user.slice/user-$uid.slice"
    emit memory_slice "$(cat /sys/fs/cgroup/user.slice/memory.max 2>/dev/null)"
    emit memory_user "$(cat "$user_slice/memory.max" 2>/dev/null)"
    emit memory_manager "$(cat "$user_slice/user@$uid.service/memory.max" 2>/dev/null)"
fi
if [ -n "$HOME" ] && disk=$(df -B1 --output=avail -- "$HOME" 2>/dev/null); then
    emit disk_available_bytes "$(printf '%s\n' "$disk" | awk 'NR == 2 {print $1}')"
fi
if scratch=$(timeout -k 1s 4s du -sx -B1 -- /tmp 2>/dev/null); then
    emit tmp_scratch_bytes "$(printf '%s\n' "$scratch" | awk 'NR == 1 {print $1}')"
fi
"""

_CLI_PROBE = r"""
export LC_ALL=C
emit() { printf 'orca-probe:%s=%s\n' "$1" "$2"; }
cli="$1"
canonical=$(readlink -f -- "$cli" 2>/dev/null) || exit 0
case "$canonical" in
    /usr/bin/orca|/bin/orca) emit cli_guard gnome_orca_forbidden; exit 0 ;;
esac
[ -f "$cli" ] && [ -x "$cli" ] || exit 0
inspect_help() {
    key="$1"
    subcommand="$2"
    shift 2
    case "$subcommand" in
        serve) output=$(timeout -k 1s 2s "$cli" serve --help 2>&1); status=$? ;;
        install) output=$(timeout -k 1s 2s "$cli" serve service install --help 2>&1); status=$? ;;
    esac
    if [ "$status" -ne 0 ]; then
        case "$output" in *"Unknown command"*) emit "$key" no ;; esac
        return
    fi
    # Only option declarations in the Options section are capability evidence.
    options=$(printf '%s\n' "$output" | awk '
        !in_options {
            if ($0 ~ /^[[:blank:]]*Options:[[:space:]]*$/) in_options = 1
            next
        }
        /^[[:blank:]]*[[:alpha:]][[:alnum:] _-]*:/ { exit }
        /^[[:space:]]*$/ { after_blank = 1; next }
        after_blank && /^[^[:space:]-]/ { exit }
        {
            after_blank = 0
            if (!match($0, /^[[:blank:]]+/)) next
            indent = substr($0, 1, RLENGTH)
            row = substr($0, RLENGTH + 1)
            if (row !~ /^--?[[:alnum:]]/) next

            # Only the shallowest option column can contain declarations.
            column = 0
            for (i = 1; i <= length(indent); i++)
                column += substr(indent, i, 1) == "\t" ? 8 - column % 8 : 1
            if (!option_column || column < option_column) {
                option_column = column
                declarations = ""
            }
            if (column != option_column) next

            sub(/[[:space:]]+$/, "", row)
            row_options = ""
            while (match(row, /^--?[[:alnum:]][[:alnum:]_-]*/)) {
                option = substr(row, 1, RLENGTH)
                row = substr(row, RLENGTH + 1)
                if (option ~ /^--/) row_options = row_options option "\n"
                if (sub(/^,[[:blank:]]*/, "", row)) continue
                # A metavar may precede a description separated by padding.
                sub(/^(=| )(<[^<>]+>|\[[^][]+\]|[A-Z][A-Z0-9_-]*)/, "", row)
                if (row ~ /^($|[[:blank:]][[:blank:]]|\t)/) declarations = declarations row_options
                break
            }
        }
        END { printf "%s", declarations }
    ') || { emit "$key" no; return; }
    for flag do
        if ! printf '%s\n' "$options" | grep -Fxq -- "$flag"; then
            emit "$key" no
            return
        fi
    done
    emit "$key" yes
}
if version=$(timeout -k 1s 2s "$cli" --version 2>/dev/null); then
    emit orca_version "$version"
fi
inspect_help serve_supported serve --port --bind --pairing-address --refuse-public --no-pairing --supervise
inspect_help service_supported install --port --bind --pairing-address --refuse-public --command --dry-run
"""


def redact_secrets(text: str) -> str:
    """Scrub credential labels, pairing URLs and bare token-shaped values."""
    for pattern in (_SECRET_LINK, _AUTH_SECRET, _LABELED_SECRET, _BARE_SECRET):
        text = pattern.sub("[REDACTED]", text)
    return text


def _command_refusal(command: str, *, linux: bool) -> str | None:
    if (
        not isinstance(command, str) or not command or command != command.strip() or _CONTROL.search(command)
        or (not command.startswith("/") and not _COMMAND.fullmatch(command))
    ):
        return "orca_cli_command_invalid"
    normalized = "/" + posixpath.normpath(command).lstrip("/") if command.startswith("/") else command
    if normalized == "/":
        return "orca_cli_command_invalid"
    if linux and normalized in _GNOME_PATHS:
        return "gnome_orca_forbidden"
    return None


def resolve_orca_executable(
    platform_name: str, env: Mapping[str, str], which: Callable[[str], str | None]
) -> tuple[str | None, str | None]:
    """Resolve one CLI, giving the Linux screen reader no default search path."""
    linux = platform_name.startswith("linux")
    if "ORCA_CLI_COMMAND" in env:
        command = env["ORCA_CLI_COMMAND"]
        if refusal := _command_refusal(command, linux=linux):
            return None, refusal
        # A bare override may itself resolve to the screen reader.
        candidate = command if command.startswith("/") else which(command)
        if candidate is None and linux and command == "orca":
            return None, "orca_executable_not_found"
        candidate = candidate or command
    elif linux:
        candidate = which("orca") if "ORCA_TERMINAL_HANDLE" in env else None
        candidate = candidate or which("orca-ide")
    elif platform_name == "darwin":
        candidate = which("orca")
    else:
        return None, "unsupported_platform"
    if not candidate:
        return None, "orca_executable_not_found"
    if refusal := _command_refusal(candidate, linux=linux):
        return None, refusal
    return candidate, None


def _is_ip_literal(host: str) -> bool:
    if ":" in host:
        return True
    try:
        IPv4Address(host)
    except ValueError:
        return False
    return True


def _standalone_target_refusal(user: str, host: str, environments: tuple[str, ...]) -> str | None:
    """Mirror the shared gate account and host-collision rules for stdlib use."""
    if user in _PRIVILEGED_USERS:
        return "privileged_ssh_user_forbidden"
    if user != "gate" and not _SITE_GATE.fullmatch(user):
        return "gate_user_required"
    host = host.lower()
    ip_literal = _is_ip_literal(host)
    for environment in environments:
        name = environment.lower()
        if host == name:
            return "ambiguous_host_name_collision"
        if not ip_literal and not _is_ip_literal(name) and host.split(".", 1)[0] == name.split(".", 1)[0]:
            return "ambiguous_host_name_collision"
    return None


def _target(target: str, environments: tuple[str, ...]) -> tuple[str | None, str | None]:
    # Use an explicit login. Host-only targets would need a separate ssh -G
    # call and could otherwise inherit a privileged user from SSH config.
    if not isinstance(target, str):
        return None, "ssh_host_malformed"
    user, separator, host = target.rpartition("@")
    if len(host) > 253 or not all(_HOST_LABEL.fullmatch(label) for label in host.split(".")) or "@" in user:
        return None, "ssh_host_malformed"
    if not separator:
        return host, "ssh_user_unresolved"
    if not _USER.fullmatch(user):
        return host, "ssh_user_malformed"
    if orca_remote_host is not None:
        decision = orca_remote_host.validate_paired_host_target(
            ssh_target=target, resolved_user=None, paired_environments=environments
        )
        return host, decision.reason
    return host, _standalone_target_refusal(user, host, environments)


def _environment_names(values: Iterable[str]) -> tuple[str, ...] | None:
    if not isinstance(values, Iterable) or isinstance(values, (str, bytes, bytearray, Mapping)):
        return None
    names = tuple(values)
    if any(not isinstance(name, str) or not name.strip() or _CONTROL.search(name) for name in names):
        return None
    return names


def _receipt(target: str, host: str | None, refusal: str | None) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "observed_at": datetime.now(UTC).isoformat(),
        "host": host,
        "ssh_target": None if refusal in {"ssh_host_malformed", "ssh_user_malformed"} else target,
    }


def _redacted(receipt: dict[str, Any]) -> dict[str, Any]:
    return {key: redact_secrets(value) if isinstance(value, str) else value for key, value in receipt.items()}


def _run_subprocess(argv: list[str], *, timeout: float) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - _run_ssh constructs argv after target validation.
        argv, stdin=subprocess.DEVNULL, capture_output=True, text=True, errors="replace", timeout=timeout, check=False
    )


def _run_ssh(
    target: str, script: str, runner: Callable | None, timeout_s: float, *arguments: str
) -> tuple[dict[str, str | None], str | None]:
    if not isinstance(timeout_s, (int, float)) or isinstance(timeout_s, bool) or not 0 < timeout_s < float("inf"):
        return {}, "probe_timeout_invalid"
    command = shlex.join(["sh", "-c", script, "orca-probe", *arguments])
    argv = ["ssh", *SSH_OPTIONS, "--", target, command]
    run = _run_subprocess if runner is None else runner
    try:
        result = run(argv, timeout=timeout_s)
    except (TimeoutError, subprocess.TimeoutExpired):
        return {}, "ssh_transport_timeout"
    except OSError:
        return {}, "ssh_transport_denied"
    if result.returncode == 255:
        diagnostic = (result.stderr or "").lower()
        if any(word in diagnostic for word in ("timed out", "timeout, server", "connection timeout")):
            return {}, "ssh_transport_timeout"
        if any(word in diagnostic for word in (
            "permission denied (", "authentication failed", "authentication failures",
            "host key verification failed", "host identification has changed", "no matching host key", "strict checking",
        )):
            return {}, "ssh_auth_or_hostkey_failed"
        return {}, "ssh_transport_denied"
    if result.returncode != 0:
        return {}, "ssh_remote_probe_failed"
    facts: dict[str, str | None] = {}
    for line in (result.stdout or "").split("\n"):
        prefix, marker, datum = line.partition(":")
        if prefix != "orca-probe" or not marker:
            continue
        raw_key, equals, value = datum.partition("=")
        key = raw_key.strip()
        facts[key] = None if not equals or raw_key != key or key in facts or _CONTROL.search(value) else value
    return facts, None


def _uint(value: str | None) -> int | None:
    return int(value) if value is not None and re.fullmatch(r"[0-9]{1,20}", value) else None


def _identity(facts: Mapping[str, str | None]) -> dict[str, Any]:
    user = facts.get("user")
    return {
        "platform": facts.get("platform") or None,
        "arch": facts.get("arch") or None,
        "uid": _uint(facts.get("uid")),
        "user": user if user and _USER.fullmatch(user) else None,
    }


def _identity_refusal(target: str, identity: Mapping[str, Any]) -> str | None:
    uid = identity["uid"]
    user = identity["user"]
    if uid is None or user is None:
        return "ssh_identity_unreadable"
    if uid == 0 or user in _PRIVILEGED_USERS:
        return "privileged_ssh_user_forbidden"
    if user != target.partition("@")[0]:
        return "ssh_user_conflict"
    return None


def _runtime_path_ready(facts: Mapping[str, str | None]) -> bool | None:
    paths = [facts.get("orca_ide"), facts.get("orcad")]
    if any(path and path.startswith("/") and not _command_refusal(path, linux=True) for path in paths):
        return True
    if all(path is not None for path in paths):
        return False
    return None


def probe_bootstrap_transport(
    ssh_target: str,
    *,
    runner=None,
    paired_environments: Iterable[str] = (),
    saved_ssh_target_connected: bool | None = None,
    gui_control_ready: bool | None = None,
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    """Observe OS SSH and accept caller-verified pairing, saved target and GUI facts.

    An injected runner accepts argv and a timeout keyword and returns a text subprocess result.
    """
    names = _environment_names(paired_environments)
    host, refusal = _target(ssh_target, names or ())
    receipt = _receipt(ssh_target, host, refusal)
    if names is None:
        refusal = refusal or "paired_environments_invalid"
    facts: dict[str, str | None] = {}
    if refusal is None:
        facts, refusal = _run_ssh(ssh_target, _BOOTSTRAP_PROBE, runner, timeout_s)
    identity = _identity(facts)
    refusal = refusal or _identity_refusal(ssh_target, identity)
    path_ready = _runtime_path_ready(facts)
    receipt.update(
        **identity,
        bootstrap_ready=refusal is None,
        saved_ssh_target_ready=saved_ssh_target_connected if isinstance(saved_ssh_target_connected, bool) else None,
        runtime_executable_ready=path_ready,
        runtime_executable_note=_PATH_MISS if path_ready is False else None,
        paired_runtime_ready=bool(names),
        mobile_ready=None,
        gui_control_ready=gui_control_ready if isinstance(gui_control_ready, bool) else None,
        transport_error=refusal,
    )
    return _redacted(receipt)


def _disk_refusal(available: int | None, scratch: int | None, floor: int, budget: int) -> str | None:
    if any(type(limit) is not int or limit < 0 for limit in (floor, budget)):
        return "disk_observation_invalid"
    if available is None or scratch is None:
        return "limits_unreadable"
    if orca_remote_host is not None:
        return orca_remote_host.evaluate_disk_headroom_preflight(
            vm_free_bytes=available, tmp_scratch_bytes=scratch, floor_bytes=floor, tmp_budget_bytes=budget
        ).reason
    if available < floor:
        return "vm_disk_below_floor"
    if scratch > budget:
        return "tmp_scratch_bloat"
    return None


def _memory_ceiling(facts: Mapping[str, str | None]) -> int | None:
    ceilings = []
    for key in ("memory_slice", "memory_user", "memory_manager"):
        value = facts.get(key)
        if value != "max":
            count = _uint(value)
            if count is None:
                return None
            ceilings.append(count)
    return min(ceilings, default=None)


def _boolean(value: str | None) -> bool | None:
    return {"yes": True, "no": False}.get(value)


def _systemd_active(value: str | None) -> bool | None:
    if value in {"running", "degraded"}:
        return True
    if value in {"initializing", "starting", "maintenance", "stopping", "offline"}:
        return False
    return None


def _host_refusal(receipt: Mapping[str, Any], floor: int, budget: int) -> str | None:
    if receipt["platform"] != "Linux":
        return "unsupported_platform"
    if receipt["arch"] != "aarch64":
        return "unsupported_architecture"
    if refusal := _disk_refusal(receipt["disk_available_bytes"], receipt["tmp_scratch_bytes"], floor, budget):
        return refusal
    if receipt["cgroup_v2"] is False:
        return "cgroup_v2_required"
    if receipt["cgroup_v2"] is None or not receipt["memory_max_bytes"]:
        return "limits_unreadable"
    if receipt["linger"] is not True:
        return "linger_not_ready"
    if receipt["systemd_user_active"] is not True:
        return "systemd_user_not_ready"
    return None


def probe_runtime(
    ssh_target: str,
    *,
    runner=None,
    env: Mapping[str, str] | None = None,
    paired_environment: str | None = None,
    timeout_s: float = 10.0,
    disk_floor_bytes: int = DISK_FLOOR_BYTES,
    tmp_budget_bytes: int = TMP_BUDGET_BYTES,
) -> dict[str, Any]:
    """Check the target's gate account, resources and native Orca CLI capabilities."""
    names = () if paired_environment is None else _environment_names((paired_environment,))
    host, refusal = _target(ssh_target, names or ())
    receipt = _receipt(ssh_target, host, refusal)
    settings = os.environ if env is None else env
    override = settings.get("ORCA_CLI_COMMAND")
    if names is None:
        refusal = refusal or "paired_environments_invalid"
    if "ORCA_CLI_COMMAND" in settings:
        refusal = refusal or _command_refusal(override, linux=True)
    facts: dict[str, str | None] = {}
    transport_error = None
    if refusal is None:
        facts, transport_error = _run_ssh(ssh_target, _HOST_PROBE, runner, timeout_s, override or "")
    identity = _identity(facts)
    cgroup = facts.get("cgroup")
    receipt.update(
        **identity,
        paired_environment=names[0] if names else None,
        orca_executable=None,
        orca_version=None,
        serve_supported=None,
        service_supported=None,
        linger=_boolean(facts.get("linger")),
        systemd_user_active=_systemd_active(facts.get("user_manager")),
        cgroup_v2=cgroup == "cgroup2fs" if cgroup else None,
        memory_max_bytes=_memory_ceiling(facts),
        disk_available_bytes=_uint(facts.get("disk_available_bytes")),
        tmp_scratch_bytes=_uint(facts.get("tmp_scratch_bytes")),
    )
    refusal = (
        refusal or transport_error or _identity_refusal(ssh_target, identity)
        or _host_refusal(receipt, disk_floor_bytes, tmp_budget_bytes)
    )
    executable = None
    if receipt["platform"] == "Linux":
        # SSH reaches a fresh, noninteractive shell. A local managed-terminal
        # handle is no evidence of a remote Orca shim.
        path = facts.get("override" if override is not None else "orca_ide")
        if path and not path.startswith("/"):
            path = None
        executable, path_refusal = resolve_orca_executable("linux", {}, lambda _: path)
        receipt["orca_executable"] = executable
        refusal = refusal or path_refusal
    if refusal is None and executable is not None:
        cli, transport_error = _run_ssh(ssh_target, _CLI_PROBE, runner, timeout_s, executable)
        version = _VERSION.fullmatch(cli.get("orca_version") or "")
        receipt.update(
            orca_version=version[1] if version else None,
            serve_supported=_boolean(cli.get("serve_supported")),
            service_supported=_boolean(cli.get("service_supported")),
        )
        refusal = transport_error
        if cli.get("cli_guard") == "gnome_orca_forbidden":
            refusal = "gnome_orca_forbidden"
            receipt["orca_executable"] = None
        if refusal is None:
            if receipt["serve_supported"] is False:
                refusal = "orca_serve_unsupported"
            elif receipt["service_supported"] is False:
                refusal = "orca_service_unsupported"
            elif not version or receipt["serve_supported"] is None or receipt["service_supported"] is None:
                refusal = "orca_capabilities_unreadable"
    return _redacted({
        **receipt,
        "ready_to_start": refusal is None,
        "refusal_reason": refusal,
        "transport_error": transport_error,
    })


class _ArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # argparse normally echoes arbitrary values and unrecognized argv.
        super().error("invalid probe arguments")


def main(argv: list[str] | None = None) -> int:
    parser = _ArgumentParser(prog="runtime_probe.py", description=__doc__, allow_abbrev=False)
    subcommands = parser.add_subparsers(dest="command", required=True)
    bootstrap = subcommands.add_parser("bootstrap-probe", allow_abbrev=False)
    bootstrap.add_argument("--paired-env", action="extend", nargs="+", default=[])
    runtime = subcommands.add_parser("runtime-probe", allow_abbrev=False)
    runtime.add_argument("--paired-env")
    all_probes = subcommands.add_parser("all", allow_abbrev=False)
    for command in (bootstrap, runtime, all_probes):
        command.add_argument("--target", required=True)
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code)

    if args.command == "bootstrap-probe":
        receipt = probe_bootstrap_transport(args.target, paired_environments=args.paired_env)
        ready = receipt["bootstrap_ready"]
    elif args.command == "runtime-probe":
        receipt = probe_runtime(args.target, paired_environment=args.paired_env)
        ready = receipt["ready_to_start"]
    else:
        bootstrap_receipt = probe_bootstrap_transport(args.target)
        runtime_receipt = probe_runtime(args.target)
        receipt = {"bootstrap": bootstrap_receipt, "runtime": runtime_receipt}
        ready = bootstrap_receipt["bootstrap_ready"] and runtime_receipt["ready_to_start"]
    print(json.dumps(receipt, separators=(",", ":")))
    return 0 if ready else 1


if __name__ == "__main__":
    raise SystemExit(main())
