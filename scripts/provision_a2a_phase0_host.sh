#!/usr/bin/env bash
# Provision the Phase 0 principals and outer resource fence on the remote execution host.
set -euo pipefail

readonly slice=workbay.slice
readonly unit_path="/etc/systemd/system/${slice}"
readonly cgroup="/sys/fs/cgroup/${slice}"
readonly memory_max_bytes=8589934592
readonly tasks_max=512
readonly account_prefix=workbay-a2a-
readonly -a reserved_ids=(62000 62001 {62100..62195})
groups_to_create=()
users_to_create=()

fail() {
    printf 'Phase 0 provisioning refused: %s\n' "$*" >&2
    exit 1
}

usage() {
    printf 'Usage: %s [--check]\n' "${0##*/}"
    printf 'Run with sudo to provision. Use --check for a read-only preflight.\n'
}

case "$#:${1-}" in
    0:) check_only=false ;;
    1:--check) check_only=true ;;
    1:--help|1:-h) usage; exit 0 ;;
    *) usage >&2; exit 2 ;;
esac

is_reserved() {
    case "$1" in
        62000|62001|621[0-8][0-9]|6219[0-5]) return 0 ;;
        *) return 1 ;;
    esac
}

lookup() {
    local record status
    if record=$(getent "$1" "$2"); then
        [[ -n $record ]] || fail "empty $1 lookup for $2"
        printf '%s\n' "$record"
    else
        status=$?
        [[ $status == 2 ]] || fail "cannot inspect $1 for $2 (getent exit $status)"
    fi
}

check_accounts() {
    local passwd_inventory group_inventory name uid gid members member
    local by_uid by_name by_gid group_by_name pw home shell
    local -a member_list
    local -A seen_uids=() seen_gids=()
    passwd_inventory=$(getent passwd) || fail 'cannot enumerate passwd entries'
    group_inventory=$(getent group) || fail 'cannot enumerate group entries'
    while IFS=: read -r name pw uid gid _; do
        if is_reserved "$gid" && [[ $name != "$account_prefix$gid" || $uid != "$gid" ]]; then
            fail "GID collision at $gid (primary group of $name)"
        fi
        if is_reserved "$uid"; then
            [[ ! ${seen_uids[$uid]+present} ]] || fail "duplicate UID $uid"
            seen_uids[$uid]=1
        fi
    done <<< "$passwd_inventory"
    while IFS=: read -r name pw gid members; do
        if is_reserved "$gid"; then
            [[ ! ${seen_gids[$gid]+present} ]] || fail "duplicate GID $gid"
            seen_gids[$gid]=1
        fi
        IFS=, read -r -a member_list <<< "$members"
        for member in "${member_list[@]}"; do
            if [[ $member == "$account_prefix"* ]] && is_reserved "${member#"$account_prefix"}"; then
                fail "reserved account $member has a supplementary group ($name)"
            fi
        done
    done <<< "$group_inventory"

    users_to_create=()
    groups_to_create=()
    for uid in "${reserved_ids[@]}"; do
        name="$account_prefix$uid"
        by_uid=$(lookup passwd "$uid") || exit 1
        by_name=$(lookup passwd "$name") || exit 1
        by_gid=$(lookup group "$uid") || exit 1
        group_by_name=$(lookup group "$name") || exit 1
        [[ $by_uid == "$by_name" ]] || fail "UID/name collision at $uid ($name)"
        [[ $by_gid == "$group_by_name" ]] || fail "GID/name collision at $uid ($name)"
        if [[ -n $by_gid ]]; then
            [[ $by_gid == "$name:x:$uid:" ]] || fail "GID collision or incompatible group at $uid"
        else
            groups_to_create+=("$uid")
        fi
        if [[ -n $by_uid ]]; then
            local resolved_name resolved_uid
            IFS=: read -r resolved_name pw resolved_uid gid _ home shell <<< "$by_uid"
            if [[ $resolved_name != "$name" || $resolved_uid != "$uid" || $gid != "$uid" ||
                $pw != x || $home != /nonexistent || $shell != /usr/sbin/nologin || -z $by_gid ]]; then
                fail "UID collision or incompatible account at $uid"
            fi
            [[ $(id -G "$name") == "$uid" ]] || fail "reserved account $name has unexpected groups"
        else
            users_to_create+=("$uid")
        fi
    done
}

unit_contents() {
    cat <<'EOF'
[Unit]
Description=WorkBay Phase 0 execution plane

[Slice]
# Systemd owns slice cgroups. Delegation is available on services and scopes.
MemoryAccounting=yes
CPUAccounting=yes
TasksAccounting=yes
# Match the documented remote gate bulkhead (docs/runbooks/remote-gate-provisioning.md).
MemoryMax=8G
EOF
    if [[ ${1-current} == current ]]; then
        printf 'MemorySwapMax=0\nTasksMax=%s\n' "$tasks_max"
    fi
    cat <<'EOF'

[Install]
WantedBy=multi-user.target
EOF
}

check_slice() {
    local loaded
    [[ $(uname -m) == aarch64 ]] || fail 'expected the aarch64 OCI host'
    [[ $(stat -fc %T /sys/fs/cgroup) == cgroup2fs ]] || fail 'cgroup v2 is required'
    [[ -x /usr/sbin/nologin ]] || fail '/usr/sbin/nologin is unavailable'
    loaded=$(systemctl show "$slice" -p FragmentPath -p DropInPaths -p Delegate) ||
        fail 'cannot inspect the systemd slice'
    if [[ -e $unit_path || -L $unit_path ]]; then
        [[ -f $unit_path && ! -L $unit_path && $(stat -c '%u:%g %a' "$unit_path") == '0:0 644' ]] ||
            fail "$unit_path is not a root-owned regular unit with mode 0644"
        cmp -s "$unit_path" <(unit_contents) || cmp -s "$unit_path" <(unit_contents previous) ||
            fail "existing $unit_path differs from the Phase 0 unit"
    fi
    case $'\n'$loaded$'\n' in
        *$'\n'FragmentPath=$'\n'*|*$'\n'FragmentPath="$unit_path"$'\n'*) ;;
        *) fail 'another systemd fragment owns workbay.slice' ;;
    esac
    [[ $'\n'$loaded$'\n' == *$'\nDropInPaths=\n'* && $'\n'$loaded$'\n' == *$'\nDelegate=no\n'* ]] ||
        fail 'workbay.slice has drop-ins or delegation'
}

# Canon v0.27.1 [SEC-04] Least-privilege agency (The Developer's Playbook for
# LLM Security, ch. 7). Check every reserved UID, GID and name before writes.
check_accounts
check_slice

if "$check_only"; then
    printf 'Phase 0 preflight passed. Accounts to create: %s. Groups to create: %s.\n' \
        "${#users_to_create[@]}" "${#groups_to_create[@]}"
    printf 'Slice: %s, cgroup: %s, MemoryMax: 8G, MemorySwapMax: 0, TasksMax: %s.\n' \
        "$unit_path" "$cgroup" "$tasks_max"
    exit 0
fi

(( EUID == 0 )) || fail 'run the provisioning command with sudo'
umask 077
exec {provision_lock}>/run/workbay-a2a-phase0-provision.lock
flock -x -w 10 "$provision_lock" || fail 'another provisioning run holds the lock'
check_accounts
check_slice

for uid in "${groups_to_create[@]}"; do
    groupadd --system --gid "$uid" "$account_prefix$uid"
done
for uid in "${users_to_create[@]}"; do
    useradd --system --uid "$uid" --gid "$uid" --no-user-group \
        --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$account_prefix$uid"
done
check_accounts
[[ ${#users_to_create[@]} == 0 && ${#groups_to_create[@]} == 0 ]] || fail 'account provision verification failed'

if ! cmp -s "$unit_path" <(unit_contents); then
    temp_unit=$(mktemp "${unit_path}.XXXXXX")
    trap 'rm -f -- "$temp_unit"' EXIT
    unit_contents > "$temp_unit"
    chmod 0644 "$temp_unit"
    if [[ -e $unit_path ]]; then
        cmp -s "$unit_path" <(unit_contents previous) || fail 'slice unit changed before upgrade'
        mv -T -- "$temp_unit" "$unit_path"
    else
        # A create-only link refuses a unit that appeared after preflight.
        ln -T -- "$temp_unit" "$unit_path"
    fi
fi
systemctl daemon-reload
systemctl enable --now "$slice"
check_slice

properties=$(systemctl show "$slice" -p ActiveState -p ControlGroup -p MemoryMax -p MemorySwapMax -p TasksMax \
    -p MemoryAccounting -p CPUAccounting -p TasksAccounting)
for expected in ActiveState=active "ControlGroup=/$slice" "MemoryMax=$memory_max_bytes" MemorySwapMax=0 "TasksMax=$tasks_max" \
    MemoryAccounting=yes CPUAccounting=yes TasksAccounting=yes; do
    [[ $'\n'$properties$'\n' == *$'\n'"$expected"$'\n'* ]] ||
        fail "workbay.slice effective state is missing $expected"
done
[[ -r $cgroup/memory.max && $(< "$cgroup/memory.max") == "$memory_max_bytes" ]] ||
    fail "kernel memory cap is missing at $cgroup"
[[ -r $cgroup/memory.swap.max && $(< "$cgroup/memory.swap.max") == 0 ]] ||
    fail "kernel swap limit is missing at $cgroup"
[[ -r $cgroup/pids.max && $(< "$cgroup/pids.max") == "$tasks_max" ]] ||
    fail "kernel task cap is missing at $cgroup"
printf 'Phase 0 identities and %s verified.\n' "$cgroup"
