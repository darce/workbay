#!/usr/bin/env bash
set -euo pipefail
umask 077

unit=workbay-orca-coordinator.service
marker='# Managed by scripts/orca/install_vm_coordinator_unit.sh'
unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
unit_path="$unit_dir/$unit"
state_dir="${WORKBAY_ORCA_STATE_DIR:-${XDG_STATE_HOME:-$HOME/.local/state}/workbay-orca-coordinator}"
repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
python="${WORKBAY_ORCA_VENV:-$repo/.venv}/bin/python"
orca_bin="${ORCA_CLI_COMMAND:-$HOME/.local/bin/orca}"
orca_environment="${ORCA_ENVIRONMENT:-local}"
run_id=${WORKBAY_ORCA_RUN_ID:-}
coordinator_handle=${ORCA_TERMINAL_HANDLE:-}
authority=${WORKBAY_HANDOFF_AUTHORITY_HOST_ID:-}
scratch_dir="${WORKBAY_ORCA_SCRATCH_DIR:-$state_dir/scratch}"
poll_seconds=${WORKBAY_ORCA_POLL_SECONDS:-10}
systemctl_timeout_s=${WORKBAY_ORCA_SYSTEMCTL_TIMEOUT_S-15}
unit_lock_fd=''

fail() {
    printf '%s\n' "$1" >&2
    exit 1
}

usage() {
    printf '%s\n' "Usage: $0 --check|--install|--uninstall|--status" \
        'Set WORKBAY_ORCA_RUN_ID, ORCA_TERMINAL_HANDLE, and WORKBAY_HANDOFF_AUTHORITY_HOST_ID for the VM-owned Run.' \
        'Overrides: WORKBAY_ORCA_STATE_DIR, WORKBAY_ORCA_VENV, ORCA_CLI_COMMAND, ORCA_ENVIRONMENT,' \
        'WORKBAY_ORCA_SCRATCH_DIR, WORKBAY_ORCA_POLL_SECONDS,' \
        'WORKBAY_ORCA_SYSTEMCTL_TIMEOUT_S (1-300 seconds, default 15).'
}

require_owned_unit() {
    if [[ -e "$unit_path" || -L "$unit_path" ]]; then
        [[ -f "$unit_path" && ! -L "$unit_path" && -O "$unit_path" ]] || fail 'Unit is outside installer custody.'
        local first_line
        IFS= read -r first_line < "$unit_path"
        [[ "$first_line" == "$marker" ]] || fail 'Existing unit belongs to a different installer.'
    fi
}

require_absolute() {
    [[ "$1" == /* && ! "$1" =~ [[:cntrl:]] ]] || fail 'Service paths must be absolute and contain no control characters.'
}

prepare_state_dir() {
    mkdir -p -m 0700 -- "$state_dir"
    [[ -d "$state_dir" && ! -L "$state_dir" && -O "$state_dir" && "$(stat -c %a -- "$state_dir")" == 700 ]] || fail 'State directory is outside installer custody.'
}

lock_unit_dir() {
    exec {unit_lock_fd}<"$unit_dir"
    flock -n "$unit_lock_fd" || fail 'Another unit installation or removal is running.'
}

systemctl_user() (
    # Keep the lock in the installer so systemctl and its children cannot retain it on exit.
    if [[ -n "$unit_lock_fd" ]]; then
        exec {unit_lock_fd}<&-
    fi
    local rc=0
    timeout -k 2 "$systemctl_timeout_s" systemctl --user "$@" || rc=$?
    if (( rc != 0 )) && [[ "$1" != is-active ]]; then
        printf 'systemctl --user %s failed (exit %s).\n' "$1" "$rc" >&2
    fi
    return "$rc"
)

unit_is_active() {
    local status query_rc
    if systemctl_user is-active --quiet "$unit"; then
        return 0
    else
        query_rc=$?
    fi
    if [[ "$query_rc" == 3 ]]; then
        if status=$(systemctl_user is-active "$unit"); then
            return 0
        else
            query_rc=$?
        fi
        case "$query_rc:$status" in
            3:inactive|3:activating|3:deactivating|3:failed) return 1 ;;
        esac
    fi
    printf 'Could not determine whether %s is active (systemctl exit %s).\n' "$unit" "$query_rc" >&2
    exit "$query_rc"
}

check_inbox() (
    cd -- "$repo"
    "$python" - "$orca_bin" "$orca_environment" "$coordinator_handle" "$run_id" <<'PY'
import sys

from scripts.orca.runtime_client import OrcaRuntimeClient, OrcaRuntimeError

orca_bin, environment, handle, run_id = sys.argv[1:]
try:
    OrcaRuntimeClient(orca_bin, environment, coordinator_handle=handle).check_deliveries(run_id)
except OrcaRuntimeError as exc:
    raise SystemExit(f"Orca inbox preflight failed ({exc.code}). {exc.detail}") from None
PY
)

check_disk() (
    cd -- "$repo"
    "$python" - "$repo" "$scratch_dir" <<'PY'
import sys
from pathlib import Path

from scripts.orca.coordinator import _disk_snapshot, evaluate_disk_headroom_preflight

try:
    free, scratch = _disk_snapshot(*map(Path, sys.argv[1:]))
    decision = evaluate_disk_headroom_preflight(vm_free_bytes=free, tmp_scratch_bytes=scratch)
except (OSError, ValueError, RecursionError) as exc:
    raise SystemExit(f"Scratch disk observation failed ({type(exc).__name__}).") from None
if not decision.admitted:
    raise SystemExit(f"Scratch disk preflight refused admission ({decision.reason}). {decision.detail}")
PY
)

verify_unit() (
    local verification_dir
    verification_dir=$(mktemp -d)
    trap 'rm -f -- "$verification_dir/$unit"; rmdir -- "$verification_dir"' EXIT
    render_unit > "$verification_dir/$unit"
    systemd-analyze --user verify "$verification_dir/$unit" >&2
)

check_prerequisites() {
    [[ -n "$authority" && ! "$authority" =~ [[:cntrl:][:space:]] && "$(hostname -s)" == "$authority" ]] || fail 'Set WORKBAY_HANDOFF_AUTHORITY_HOST_ID and run this installer on the configured handoff authority host.'
    [[ "$orca_environment" =~ ^[A-Za-z0-9_][A-Za-z0-9_.:+-]*$ ]] || fail 'Set ORCA_ENVIRONMENT to a valid Orca runtime environment.'
    [[ "$run_id" =~ ^[A-Za-z0-9_][A-Za-z0-9_.:+-]*$ ]] || fail 'Set WORKBAY_ORCA_RUN_ID to the runtime-issued Run ID.'
    [[ "$coordinator_handle" =~ ^[A-Za-z0-9_@][A-Za-z0-9_.:@+-]*$ ]] || fail 'Set ORCA_TERMINAL_HANDLE to the VM-owned coordinator handle.'
    [[ "$poll_seconds" =~ ^[1-9][0-9]*$ ]] || fail 'Poll seconds must be a positive integer.'
    local path
    for path in "$repo" "$python" "$orca_bin" "$state_dir" "$scratch_dir" "$unit_dir"; do
        require_absolute "$path"
    done
    [[ ! "$repo" =~ [[:space:]] && "$repo" != *\"* && "$repo" != *\\* ]] || fail 'WorkingDirectory requires a plain absolute path without whitespace, quotes or backslashes.'
    [[ -x "$python" && -f "$repo/scripts/orca/coordinator.py" ]] || fail 'The coordinator checkout or its virtualenv is unavailable.'
    [[ -x "$orca_bin" && "$(readlink -f -- "$orca_bin")" != /usr/bin/orca ]] || fail 'Set ORCA_CLI_COMMAND to the Orca runtime CLI.'
    require_owned_unit
    if [[ -z "${WORKBAY_ORCA_SCRATCH_DIR:-}" ]]; then
        prepare_state_dir
        mkdir -p -m 0700 -- "$scratch_dir"
    fi
    [[ -d "$scratch_dir" && ! -L "$scratch_dir" && -O "$scratch_dir" && -r "$scratch_dir" && -x "$scratch_dir" ]] || fail 'Scratch directory must be readable and owned by gate.'
    check_disk
    verify_unit
    systemctl_user show-environment > /dev/null
    check_inbox
}

escape_unit_path() {
    printf '%s' "${1//%/%%}"
}

# systemd expands specifiers in unit paths and expands dollars in ExecStart.
escape_unit_arg() {
    local value=${1//\\/\\\\}
    value=${value//\"/\\\"}
    value=${value//%/%%}
    value=${value//\$/\$\$}
    printf '"%s"' "$value"
}

render_unit() {
    printf '%s\n' "$marker" "# Binding state $state_dir" '[Unit]' \
        'Description=WorkBay Orca managed coordinator' '' '[Service]' 'Type=simple' \
        'KillMode=control-group' 'Restart=on-failure' 'RestartSec=10' \
        'MemoryMax=512M' 'UMask=0077' "Environment=ORCA_ENVIRONMENT=$orca_environment" \
        "Environment=ORCA_TERMINAL_HANDLE=$coordinator_handle"
    printf 'WorkingDirectory=%s\n' "$(escape_unit_path "$repo")"
    printf 'ExecStart=%s %s daemon --run-id %s --state-dir %s --workspace-root %s --orca-bin %s --environment %s --authority-host-id %s --scratch-dir %s --poll-seconds %s\n' \
        "$(escape_unit_arg "$python")" "$(escape_unit_arg "$repo/scripts/orca/coordinator.py")" \
        "$(escape_unit_arg "$run_id")" "$(escape_unit_arg "$state_dir")" "$(escape_unit_arg "$repo")" \
        "$(escape_unit_arg "$orca_bin")" "$(escape_unit_arg "$orca_environment")" "$(escape_unit_arg "$authority")" \
        "$(escape_unit_arg "$scratch_dir")" "$poll_seconds"
    printf '\n%s\n' '[Install]' 'WantedBy=default.target'
}

if [[ $# -ne 1 ]]; then
    usage >&2
    exit 2
fi
case "$1" in
    --help) usage; exit 0 ;;
    --check|--install|--uninstall|--status) ;;
    *) usage >&2; exit 2 ;;
esac
[[ "$systemctl_timeout_s" =~ ^[1-9][0-9]{0,2}$ && "$systemctl_timeout_s" -le 300 ]] \
    || fail 'WORKBAY_ORCA_SYSTEMCTL_TIMEOUT_S must be an integer from 1 to 300.'
[[ "$(id -un)" == gate && "$(uname -s)" == Linux ]] || fail 'Run as the gate user on the Linux VM.'
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"

case "$1" in
    --check)
        check_prerequisites
        render_unit
        ;;
    --install)
        check_prerequisites
        mkdir -p -- "$unit_dir"
        lock_unit_dir
        require_owned_unit
        prepare_state_dir
        temp_unit=$(mktemp -- "$unit_dir/.${unit}.XXXXXXXX")
        temp_pending=''
        trap 'rm -f -- "$temp_unit"; if [[ -n "$temp_pending" ]]; then rm -f -- "$temp_pending"; fi' EXIT
        render_unit > "$temp_unit"
        changed=false
        if ! cmp -s -- "$unit_path" "$temp_unit"; then
            changed=true
        fi
        pending="$state_dir/.unit-activation-pending"
        activation_pending=false
        if [[ "$changed" == true || -e "$pending" || -L "$pending" ]]; then
            activation_pending=true
            unit_sha=$(sha256sum < "$temp_unit")
            temp_pending=$(mktemp -- "$state_dir/.unit-activation-pending.XXXXXXXX")
            printf '%s\n' "${unit_sha%% *}" > "$temp_pending"
            mv -T -- "$temp_pending" "$pending"
            # Persist the marker and any newly created state directory before replacing the unit.
            sync -f -- "$state_dir"
        fi
        if [[ "$changed" == true ]]; then
            sync -- "$temp_unit"
            mv -T -- "$temp_unit" "$unit_path"
            sync -- "$unit_dir"
        fi
        systemctl_user daemon-reload
        restart=false
        if [[ "$activation_pending" == true ]] && unit_is_active; then
            restart=true
        fi
        systemctl_user enable --now "$unit"
        if [[ "$restart" == true ]]; then
            printf 'Restarting %s to apply the updated unit.\n' "$unit" >&2
            systemctl_user restart "$unit"
        fi
        if [[ "$activation_pending" == true ]]; then
            rm -- "$pending"
            sync -- "$state_dir"
        fi
        ;;
    --uninstall)
        if [[ -d "$unit_dir" ]]; then
            lock_unit_dir
            require_owned_unit
            if [[ -f "$unit_path" ]]; then
                installed_state=$(sed -n '2s/^# Binding state //p' "$unit_path")
                require_absolute "$installed_state"
                state_dir=$installed_state
                systemctl_user stop "$unit"
                systemctl_user disable "$unit"
                rm -- "$unit_path"
                systemctl_user daemon-reload
            fi
        fi
        printf '\n%s\n' 'Surviving processes for gate (PID, PPID, executable, user unit)'
        ps -u "$(id -u)" -o pid,ppid,comm,uunit
        printf '\nPersisted native bindings under %s\n' "$state_dir/bindings"
        if [[ -d "$state_dir/bindings" ]]; then
            find "$state_dir/bindings" -maxdepth 1 -type f -name '*.json' -print
        fi
        ;;
    --status)
        systemctl_user status --no-pager "$unit"
        ;;
esac
