#!/bin/sh
# Run once per VM by the operator or VM bootstrap. This installer is not wired
# into remote_agent.sh because it manages per-VM user systemd services.
#
# Rollback: before installing an OLDER reclaimer, finish every pending intent.
# Recovery runs at the start of each `workbay_vm_reclaim.py apply`; repeat apply
# until ~/.local/state/workbay/vm-reclaim holds no pending-*.json. Older versions
# cannot read a pending intent with "bytes_freed": null and fail every pass. An
# intent kept by a recover_failed tombstone needs its permissions fixed first.
set -eu

script_dir="$(CDPATH='' cd "$(dirname "$0")" && pwd)"
reclaim_source="$script_dir/workbay_vm_reclaim.py"
headroom_unit=workbay-vm-reclaim-headroom.service
config_home="${XDG_CONFIG_HOME:-$HOME/.config}"
reclaim_destination="$HOME/.local/lib/workbay/workbay_vm_reclaim.py"
unit_directory="$config_home/systemd/user"
dry_run=0
changed=0
temporary_file=''
headroom_source=''

usage() {
    printf 'Usage: %s [--dry-run]\n' "${0##*/}" >&2
}

if [ "$#" -gt 1 ]; then
    usage
    exit 2
fi
if [ "$#" -eq 1 ]; then
    if [ "$1" != '--dry-run' ]; then
        usage
        exit 2
    fi
    dry_run=1
fi

cleanup() {
    if [ -n "$temporary_file" ]; then
        rm -f "$temporary_file"
    fi
    if [ -n "$headroom_source" ]; then
        rm -f "$headroom_source"
    fi
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

file_mode_matches() {
    if actual="$(stat -c '%a' "$1" 2>/dev/null)"; then
        :
    elif actual="$(stat -f '%Lp' "$1" 2>/dev/null)"; then
        :
    else
        return 1
    fi
    [ "$actual" = "$2" ]
}

install_file() {
    source="$1"
    destination="$2"
    mode="$3"

    if [ ! -f "$source" ]; then
        printf 'Missing installer source: %s\n' "$source" >&2
        return 1
    fi

    if [ -f "$destination" ] && [ ! -L "$destination" ] \
        && cmp -s "$source" "$destination" \
        && file_mode_matches "$destination" "$mode"; then
        return 0
    fi

    if [ "$dry_run" -eq 1 ]; then
        printf 'would install %s to %s (mode %s)\n' "$source" "$destination" "$mode"
        changed=1
        return 0
    fi

    destination_directory="${destination%/*}"
    mkdir -p "$destination_directory"
    temporary_file="$(mktemp "$destination_directory/.vm-reclaim-install.XXXXXX")"
    cp "$source" "$temporary_file"
    chmod "$mode" "$temporary_file"
    mv -f "$temporary_file" "$destination"
    temporary_file=''
    changed=1
    printf 'installed %s\n' "$destination"
}

systemd_units_ready() {
    ready=1

    for unit in workbay-vm-reclaim.timer workbay-vm-reclaim-headroom.timer; do
        enabled_state=''
        active_state=''
        if ! enabled_state="$(timeout 30 systemctl --user is-enabled "$unit" 2>/dev/null)"; then
            enabled_state=''
        fi
        if ! active_state="$(timeout 30 systemctl --user is-active "$unit" 2>/dev/null)"; then
            active_state=''
        fi
        if [ "$enabled_state" != 'enabled' ] || [ "$active_state" != 'active' ]; then
            ready=0
        fi
    done

    [ "$ready" -eq 1 ]
}

# This user installer never acquires root privileges. The operator installs the
# independent root helper once; it must never execute a gate-writable payload.
if [ ! -f /etc/systemd/system/workbay-vm-reclaim-owner-repair.service ]; then
    printf "Owner repair unit absent. Operator: ssh -t ubuntu@<host> 'sudo bash /path/to/workbay/scripts/vm/install_vm_reclaim_owner_repair.sh'\n" >&2
fi

# Use the reclaimer's shared 24 GiB and 15 percent headroom defaults when
# installing the headroom service from the byte-only unit template.
headroom_source="$(mktemp)"
sed '/^ExecStart=/s/ --if-free-below [0-9][0-9]*$/ --trigger headroom/' \
    "$script_dir/$headroom_unit" > "$headroom_source"

install_file "$reclaim_source" "$reclaim_destination" 755
for unit_name in workbay-vm-reclaim.service workbay-vm-reclaim.timer workbay-vm-reclaim-headroom.timer; do
    install_file "$script_dir/$unit_name" "$unit_directory/$unit_name" 644
done
install_file "$headroom_source" "$unit_directory/$headroom_unit" 644

if [ "$dry_run" -eq 1 ]; then
    if [ "$changed" -eq 1 ] || ! systemd_units_ready; then
        printf 'would run: timeout 30 systemctl --user daemon-reload\n'
        printf 'would run: timeout 30 systemctl --user enable --now workbay-vm-reclaim.timer\n'
        printf 'would run: timeout 30 systemctl --user enable --now workbay-vm-reclaim-headroom.timer\n'
    else
        printf 'unchanged\n'
    fi
    exit 0
fi

if [ "$changed" -eq 0 ] && systemd_units_ready; then
    printf 'unchanged\n'
    exit 0
fi

timeout 30 systemctl --user daemon-reload
timeout 30 systemctl --user enable --now workbay-vm-reclaim.timer
timeout 30 systemctl --user enable --now workbay-vm-reclaim-headroom.timer
