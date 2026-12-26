#!/usr/bin/env bash
# Install or inspect WorkBay Variant B services on a provisioned host.
set -euo pipefail
export LC_ALL=C PATH=/usr/sbin:/usr/bin:/sbin:/bin
umask 077

readonly launcher_unit=workbay-a2a-launcher.service
readonly gateway_unit=workbay-a2a-gateway.service
readonly unit_dir=/etc/systemd/system
readonly marker='# Managed by install_a2a_systemd_units.sh'
readonly launcher_runtime=/run/workbay-a2a
readonly launcher_state=/var/lib/workbay-a2a
readonly gateway_runtime=/run/workbay-a2a-gateway
readonly gateway_state=/var/lib/workbay-a2a-gateway
readonly gateway_socket=$gateway_runtime/admin.sock

mode=
execution_mode=gateway
declare -A supplied=()
target_dir=
python=/opt/workbay/.venv/bin/python
service_script=/opt/workbay/scripts/a2a/variant_b_service.py
config=/etc/workbay/a2a-service.json
launcher_config=
manifest=/etc/workbay/a2a-version-tuple.json
signing_key=/etc/workbay/a2a-signing-key.pem
verify_public_keys_file=
api_key=/etc/workbay/a2a-provider-key
key_id=workbay-a2a-launcher
trusted_sha=
commit=
version=

usage() {
    cat <<'EOF'
Usage: install_a2a_systemd_units.sh (--check | --install | --uninstall | --render-only | --health-check) [options]

  --execution-mode MODE               gateway (default) or official-binary
  --python PATH                       WorkBay virtualenv interpreter
  --service-script PATH               Installed variant_b_service.py
  --config PATH                       Gateway-owned JSON provider config
  --launcher-config PATH              Launcher-owned JSON, required in official-binary mode
  --version-tuple-manifest PATH       Frozen Variant B version tuple
  --signing-key-file PATH              Ed25519 key owned by the signing service
  --verify-public-keys-file PATH       Mode 0600 JSON map of key IDs to base64 raw Ed25519 public keys
  --api-key-file PATH                  Gateway-owned provider API key
  --key-id ID                          Ed25519 key identifier (up to 128 ASCII characters)
  --trusted-version-tuple-sha256 SHA   Independent tuple digest
  --expected-workbay-commit SHA        Full WorkBay commit for check and install
  --expected-workbay-version VERSION   WorkBay version for check and install
  --target-dir PATH                    Write the selected units here (render-only)

Official-binary installs, checks, and uninstalls manage the launcher unit.
Collect pending attempts with their admitting mode before switching modes.
Gateway install drains the launcher before applying changes, then restarts the
gateway and launcher in that order. This also reloads changes to the contents
of config and key files. Before draining, install checks that the proposed key
configuration verifies every retained gateway seal. Use a new --key-id when
rotating a key and retain the previous public key in --verify-public-keys-file.
Install waits for the same bounded execution readiness probe
available via --health-check. Uninstall retains durable state for reconciliation.
When upgrading the combined daemon, install copies its stopped gateway journal
into gateway-owned storage. It checks a live read-only journal snapshot before
draining and checks the migrated journal again before restarting. The launcher
can register read-only recovery by replaying the original plan of a consumed
task against its held lease.
EOF
}

fail() {
    printf 'A2A unit operation refused: %s\n' "$*" >&2
    exit 1
}

while (( $# )); do
    option=$1
    shift
    case $option in
        --check|--install|--uninstall|--render-only|--health-check)
            [[ -z $mode ]] || fail 'choose exactly one action'
            mode=$option
            ;;
        --help|-h) usage; exit 0 ;;
        --execution-mode|--python|--service-script|--config|--launcher-config|--version-tuple-manifest|--signing-key-file|\
        --verify-public-keys-file|--api-key-file|\
        --key-id|--trusted-version-tuple-sha256|--expected-workbay-commit|--expected-workbay-version|--target-dir)
            [[ $# -gt 0 && -n $1 && $1 != --* ]] || fail "missing value for $option"
            supplied[$option]=1
            case $option in
                --execution-mode) execution_mode=$1 ;;
                --python) python=$1 ;;
                --service-script) service_script=$1 ;;
                --config) config=$1 ;;
                --launcher-config) launcher_config=$1 ;;
                --version-tuple-manifest) manifest=$1 ;;
                --signing-key-file) signing_key=$1 ;;
                --verify-public-keys-file) verify_public_keys_file=$1 ;;
                --api-key-file) api_key=$1 ;;
                --key-id) key_id=$1 ;;
                --trusted-version-tuple-sha256)
                    [[ $1 =~ ^[0-9a-f]{64}$ ]] || fail 'invalid trusted version tuple SHA-256'
                    trusted_sha=$1
                    ;;
                --expected-workbay-commit)
                    [[ $1 =~ ^([0-9a-f]{40}|[0-9a-f]{64})$ ]] || fail 'invalid WorkBay commit'
                    commit=$1
                    ;;
                --expected-workbay-version) version=$1 ;;
                --target-dir) target_dir=$1 ;;
            esac
            shift
            ;;
        *) fail 'unknown option' ;;
    esac
done

[[ -n $mode ]] || fail 'choose an action (see --help)'
[[ -z $target_dir || $mode == --render-only ]] || fail '--target-dir requires --render-only'

case $execution_mode in
    gateway)
        units=("$gateway_unit" "$launcher_unit")
        stop_order=("$launcher_unit" "$gateway_unit")
        service_uids=(62000 62001)
        ;;
    official-binary)
        [[ -z ${supplied[--config]:-} && -z ${supplied[--api-key-file]:-} ]] ||
            fail 'gateway options are forbidden in official-binary mode'
        for option in --launcher-config --signing-key-file --version-tuple-manifest --key-id \
            --trusted-version-tuple-sha256 --expected-workbay-commit --expected-workbay-version; do
            [[ -n ${supplied[$option]:-} ]] || fail "$option is required in official-binary mode"
        done
        units=("$launcher_unit")
        stop_order=("$launcher_unit")
        service_uids=(62000)
        if [[ $mode == --install ]]; then
            printf '%s\n' \
                'When switching from gateway mode, first run systemctl disable --now workbay-a2a-gateway.service.' \
                'Phase 0 requires reserved host principal IDs 62000 (launcher) and 62001 (gateway).' >&2
        fi
        ;;
    *) fail 'invalid execution mode' ;;
esac

# Interpolated values are literal systemd tokens.
paths=("$python" "$service_script" "$manifest" "$signing_key")
gateway_only=()
launcher_private=()
if [[ $execution_mode == gateway ]]; then
    gateway_only=("$config" "$api_key" "$signing_key")
    paths+=("$config" "$api_key")
else
    launcher_private+=("$signing_key")
fi
if [[ -n $verify_public_keys_file ]]; then
    paths+=("$verify_public_keys_file")
    if [[ $execution_mode == gateway ]]; then
        gateway_only+=("$verify_public_keys_file")
    else
        launcher_private+=("$verify_public_keys_file")
    fi
fi
if [[ -n $launcher_config ]]; then
    paths+=("$launcher_config")
    launcher_private+=("$launcher_config")
fi
for path in "${paths[@]}"; do
    [[ $path =~ ^(/[a-zA-Z0-9_.+-]+)+$ && $path != */../* && $path != */.. && $path != */./* && $path != */. ]] ||
        fail 'unit paths must be absolute canonical paths without spaces or expansion characters'
done
# Match the service's key ID bound used to reserve room for rotation.
[[ $key_id =~ ^[a-zA-Z0-9_.:-]{1,128}$ && ( -z $version || $version =~ ^[a-zA-Z0-9_.+-]+$ ) ]] ||
    fail 'invalid key ID or WorkBay version'

if [[ $execution_mode == gateway ]]; then
    pins=(--gateway-socket "$gateway_socket" --egress-dir "$gateway_runtime" --trusted-version-tuple-sha256 "$trusted_sha")
else
    pins=(--execution-mode official_binary --trusted-version-tuple-sha256 "$trusted_sha")
fi
launcher_args=(
    --role launcher
    --socket "$launcher_runtime/a2a.sock"
    --status-file "$launcher_runtime/private/status.json"
    --state-dir "$launcher_state/private"
    --version-tuple-manifest "$manifest"
    --expected-workbay-commit "$commit"
    --expected-workbay-version "$version"
    --a2a-protocol-version 0.3.0
    --drain-timeout-seconds 30
    "${pins[@]}"
)
if [[ -n $launcher_config ]]; then
    launcher_args+=(--launcher-config "$launcher_config")
fi
if [[ $execution_mode == gateway ]]; then
    gateway_args=(
        --role gateway
        --state-dir "$gateway_state/private"
        --config "$config"
        --signing-key-file "$signing_key"
        --api-key-file "$api_key"
        --key-id "$key_id"
        "${pins[@]}"
    )
    if [[ -n $verify_public_keys_file ]]; then
        gateway_args+=(--verify-public-keys-file "$verify_public_keys_file")
    fi
else
    launcher_args+=(--signing-key-file "$signing_key" --key-id "$key_id")
    if [[ -n $verify_public_keys_file ]]; then
        launcher_args+=(--verify-public-keys-file "$verify_public_keys_file")
    fi
fi

render() {
    local unit=$1 principal
    printf '%s\n[Unit]\n' "$marker"
    if [[ $unit == "$launcher_unit" ]]; then
        principal=workbay-a2a-62000
        if [[ $execution_mode == official-binary ]]; then
            cat <<'EOF'
Description=WorkBay Variant B A2A launcher
Requires=workbay.slice
After=workbay.slice network-online.target
Wants=network-online.target
EOF
        else
            cat <<'EOF'
Description=WorkBay Variant B A2A launcher
Requires=workbay-a2a-gateway.service
Requires=workbay.slice
After=workbay-a2a-gateway.service
After=workbay.slice
PartOf=workbay-a2a-gateway.service
EOF
        fi
    else
        principal=workbay-a2a-62001
        cat <<'EOF'
Description=WorkBay Variant B egress gateway
Requires=workbay.slice
After=workbay.slice network-online.target
Wants=network-online.target
EOF
    fi
    cat <<EOF

[Service]
Type=notify
NotifyAccess=main
User=$principal
Group=$principal
Slice=workbay.slice
MemoryAccounting=yes
CPUAccounting=yes
TasksAccounting=yes
KillMode=control-group
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=read-only
ProtectKernelModules=yes
PrivateDevices=yes
PrivateTmp=yes
RestrictSUIDSGID=yes
SecureBits=noroot noroot-locked
Restart=on-failure
RestartSec=5s
TimeoutStartSec=30s
TimeoutStopSec=45s
UMask=0077
WorkingDirectory=/
RuntimeDirectoryMode=0711
StateDirectoryMode=0711
Environment="LC_ALL=C.UTF-8" "PATH=/usr/bin:/bin"
EOF
    if [[ $unit == "$launcher_unit" ]]; then
        cat <<EOF
RuntimeDirectory=workbay-a2a
StateDirectory=workbay-a2a
Delegate=yes
# The launcher seals mounts and clears inherited capabilities from slot execs.
CapabilityBoundingSet=CAP_SETUID CAP_SETGID CAP_SETPCAP CAP_SYS_ADMIN
AmbientCapabilities=CAP_SETUID CAP_SETGID CAP_SETPCAP CAP_SYS_ADMIN
EOF
        if [[ $execution_mode == gateway ]]; then
            printf 'InaccessiblePaths=%s %s\n' "${gateway_only[*]}" "$gateway_state"
        fi
        printf 'ExecStart=%s -IB "%s"' "$python" "$service_script"
        printf ' "%s"' "${launcher_args[@]}"
        cat <<'EOF'

# Let the launcher finish the custody drain before systemd clears the group.
ExecStop=/usr/bin/setpriv --no-new-privs --bounding-set=-all --inh-caps=-all --ambient-caps=-all -- /bin/sh -c 'if test -n "$$MAINPID"; then kill -TERM "$$MAINPID" 2>/dev/null || exit 0; while kill -0 "$$MAINPID" 2>/dev/null; do sleep 0.1; done; fi'

[Install]
WantedBy=multi-user.target
EOF
    else
        cat <<'EOF'
RuntimeDirectory=workbay-a2a-gateway
StateDirectory=workbay-a2a-gateway
CapabilityBoundingSet=
AmbientCapabilities=
EOF
        printf 'ExecStart=%s -IB "%s"' "$python" "$service_script"
        printf ' "%s"' "${gateway_args[@]}"
        printf '\n\n[Install]\nWantedBy=multi-user.target\n'
    fi
}

temporary=
verification_dir=
snapshot_dir=
cleanup() {
    local unit
    if [[ -n $temporary ]]; then
        rm -f -- "$temporary"
    fi
    if [[ -n $snapshot_dir ]]; then
        rm -f -- "$snapshot_dir/gateway.db"
        rmdir -- "$snapshot_dir"
    fi
    if [[ -n $verification_dir ]]; then
        for unit in "${units[@]}"; do
            rm -f -- "$verification_dir/$unit"
        done
        rmdir -- "$verification_dir"
    fi
}
trap cleanup EXIT

place_unit() {
    local unit=$1 destination=$2
    temporary=$(mktemp -- "${destination}.XXXXXX")
    render "$unit" > "$temporary"
    chmod 0644 -- "$temporary"
    mv -fT -- "$temporary" "$destination"
    temporary=
}

if [[ $mode == --render-only ]]; then
    if [[ -z $target_dir ]]; then
        if [[ $execution_mode == gateway ]]; then
            render "$gateway_unit"
            printf '\n'
        fi
        render "$launcher_unit"
    else
        mkdir -p -- "$target_dir"
        for unit in "${units[@]}"; do
            place_unit "$unit" "$target_dir/$unit"
        done
    fi
    exit 0
fi

as_principal() {
    local uid=$1
    shift
    /usr/bin/setpriv --reuid "$uid" --regid "$uid" --clear-groups --no-new-privs -- "$@"
}

health_check() {
    [[ -n $trusted_sha ]] || fail 'trusted SHA-256 is required for readiness'
    local -a principal=()
    if (( EUID == 0 )); then
        principal=(/usr/bin/setpriv --reuid 62000 --regid 62000 --clear-groups --no-new-privs --)
    elif (( EUID != 62000 )); then
        fail 'readiness requires root or the launcher account'
    fi
    local end=$((SECONDS + 15))
    while (( SECONDS < end )); do
        if { [[ $execution_mode == official-binary ]] || /usr/bin/timeout 1s systemctl is-active --quiet "$gateway_unit"; } &&
            /usr/bin/timeout 1s systemctl is-active --quiet "$launcher_unit" &&
            /usr/bin/timeout 2s "${principal[@]}" \
                "$python" -IB "$service_script" --role launcher --health-check --require-execution --timeout 1 \
                --status-file "$launcher_runtime/private/status.json" "${pins[@]}" >/dev/null; then
            if [[ $execution_mode == official-binary ]]; then
                printf 'WorkBay A2A launcher is ready.\n'
            else
                printf 'WorkBay A2A gateway and launcher are ready.\n'
            fi
            return
        fi
        sleep 0.25
    done
    if [[ $execution_mode == official-binary ]]; then
        fail 'launcher readiness did not validate before the deadline'
    fi
    fail 'gateway and launcher readiness did not validate before the deadline'
}

if [[ $mode == --health-check ]]; then
    health_check
    exit 0
fi

check_unit_owner() {
    local path=$unit_dir/$1 first_line
    if [[ -e $path || -L $path ]]; then
        [[ -f $path && ! -L $path && $(stat -c '%u:%g %a %h' -- "$path") == '0:0 644 1' ]] ||
            fail 'unexpected installed unit ownership or mode'
        IFS= read -r first_line < "$path"
        [[ $first_line == "$marker" ]] || fail 'another installer owns this unit'
    fi
}

check_effective_unit() {
    local unit=$1 fragment drop_ins
    fragment=$(systemctl show --property=FragmentPath --value "$unit")
    drop_ins=$(systemctl show --property=DropInPaths --value "$unit")
    [[ $fragment == "$unit_dir/$unit" || ( $mode == --install && -z $fragment ) ]] ||
        fail "another unit fragment owns $unit"
    [[ -z $drop_ins ]] || fail "$unit has drop-ins that require review"
}

check_private_file() {
    local path=$1 uid=$2
    [[ -f $path && ! -L $path && $(realpath -e -- "$path") == "$path" &&
        $(stat -c '%u:%g %a %h' -- "$path") == "$uid:$uid 600 1" ]] ||
        fail "config and key files for UID $uid must be canonical and have mode 0600"
}

check_trusted_program() {
    local original=$1 dir owner permissions
    [[ -f $original ]] || fail 'service program is unavailable'
    local resolved
    resolved=$(realpath -e -- "$original")
    for dir in "$original" "$resolved"; do
        while [[ $dir != / ]]; do
            read -r owner permissions < <(stat -Lc '%u %a' -- "$dir") || fail 'unable to inspect service program'
            [[ $owner == 0 ]] && (( (8#$permissions & 022) == 0 )) ||
                fail 'service program and its parents must be root-owned and protected from group and other writes'
            dir=${dir%/*}
            dir=${dir:-/}
        done
    done
}

check_prerequisites() {
    local uid name entry resolved_user resolved_uid resolved_gid file
    [[ -n $trusted_sha && -n $commit && -n $version ]] || fail 'trusted SHA-256, WorkBay commit and version are required'
    [[ $(systemctl show --property=LoadState --value workbay.slice) == loaded ]] || fail 'workbay.slice is unavailable'
    for uid in "${service_uids[@]}"; do
        name=workbay-a2a-$uid
        entry=$(getent passwd "$uid") || fail "reserved UID $uid is unavailable"
        IFS=: read -r resolved_user _ resolved_uid resolved_gid _ <<< "$entry"
        [[ $resolved_user == "$name" && $resolved_uid == "$uid" && $resolved_gid == "$uid" &&
            $(getent group "$uid") == "$name:x:$uid:" && $(id -G "$name") == "$uid" ]] ||
            fail "reserved account $uid has unexpected identity or groups"
    done
    for file in "${gateway_only[@]}"; do
        check_private_file "$file" 62001
    done
    for file in "${launcher_private[@]}"; do
        check_private_file "$file" 62000
    done
    [[ -f $manifest && ! -L $manifest && $(sha256sum -- "$manifest" | cut -d ' ' -f 1) == "$trusted_sha" ]] ||
        fail 'version tuple does not match the trusted SHA-256'
    if [[ $execution_mode == gateway ]]; then
        [[ -x $python && -x /usr/bin/curl && -x /usr/bin/setfacl ]] ||
            fail 'service interpreter, curl, or setfacl is unavailable'
    else
        [[ -x $python ]] || fail 'service interpreter is unavailable'
    fi
    check_trusted_program "$python"
    check_trusted_program "$service_script"
}

check_key_rotation() {
    as_principal 62001 /usr/bin/timeout --kill-after=1s 7s \
        "$python" -IB "$service_script" --check-key-rotation "${gateway_args[@]}" "$@" ||
        fail 'proposed gateway keys could not verify the retained journal'
}

preflight_key_rotation() {
    local source=$launcher_state/private/gateway.db destination=$gateway_state/private/gateway.db
    if [[ -e $destination || -L $destination || ( ! -e $source && ! -L $source ) ]]; then
        check_key_rotation
        return
    fi
    check_private_file "$source" 62000
    snapshot_dir=$verification_dir/legacy-gateway
    mkdir -m 0700 -- "$snapshot_dir"
    # Read under the legacy principal and stream a consistent SQLite backup
    # into root's private staging directory. Backup includes committed WAL frames.
    if ! as_principal 62000 /usr/bin/timeout --kill-after=1s 7s \
        "$python" -IB - "$source" > "$snapshot_dir/gateway.db" <<'PY'
import shutil
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

journal = Path(sys.argv[1]).as_uri() + "?mode=ro"
with tempfile.TemporaryDirectory(prefix="workbay-a2a-preflight-") as directory:
    snapshot = Path(directory) / "gateway.db"
    with closing(sqlite3.connect(journal, uri=True, timeout=5)) as source, closing(sqlite3.connect(snapshot)) as target:
        source.backup(target)
        target.execute("PRAGMA journal_mode=DELETE")
    with snapshot.open("rb") as stream:
        shutil.copyfileobj(stream, sys.stdout.buffer)
PY
    then
        fail 'unable to snapshot the retained legacy gateway journal'
    fi
    chown 62001:62001 -- "$snapshot_dir/gateway.db" "$snapshot_dir"
    chmod 0711 -- "$verification_dir"
    check_key_rotation --state-dir "$snapshot_dir"
}

migrate_legacy_gateway_state() {
    local source=$launcher_state/private/gateway.db destination=$gateway_state/private/gateway.db
    [[ -e $source && ! -e $destination ]] || return 0
    check_private_file "$source" 62000
    [[ ! -e $source-wal && ! -e $source-journal ]] || fail 'the previous gateway journal requires reconciliation'
    if [[ ! -e $gateway_state && ! -L $gateway_state ]]; then
        install -d -m 0711 -o 62001 -g 62001 -- "$gateway_state"
    fi
    [[ -d $gateway_state && $(realpath -e -- "$gateway_state") == "$gateway_state" ]] ||
        fail 'gateway state directory is unavailable'
    # Read and write under the respective principals. Stage the completed copy
    # so a failed read or interrupted install cannot publish a partial SQLite file.
    temporary=$(mktemp)
    as_principal 62000 /usr/bin/timeout 10s /usr/bin/cat -- "$source" > "$temporary"
    as_principal 62001 /usr/bin/timeout 10s /bin/bash -euc '
        umask 077
        directory=${1%/*}
        mkdir -p -m 0700 -- "$directory"
        staged=$(mktemp -- "$directory/.gateway-import.XXXXXX")
        trap '\''rm -f -- "$staged"'\'' EXIT
        cat > "$staged"
        ln -T -- "$staged" "$1"
    ' bash "$destination" < "$temporary"
    rm -- "$temporary"
    temporary=
}

if [[ $mode == --check ]]; then
    check_prerequisites
    unit_files=()
    for unit in "${units[@]}"; do
        check_unit_owner "$unit"
        check_effective_unit "$unit"
        cmp -s -- "$unit_dir/$unit" <(render "$unit") || fail "$unit differs from the expected configuration"
        unit_files+=("$unit_dir/$unit")
    done
    systemd-analyze verify "${unit_files[@]}"
    if [[ $execution_mode == gateway ]]; then
        check_key_rotation
    else
        as_principal 62000 "$python" -IB "$service_script" --check-config "${launcher_args[@]}"
    fi
    printf 'WorkBay A2A unit preflight passed.\n'
    exit 0
fi

(( EUID == 0 )) || fail 'install and uninstall require root'
[[ ! -L /run/workbay-a2a-unit.lock ]] || fail 'installer lock must not be a symlink'
exec {lock}>/run/workbay-a2a-unit.lock
flock -x -w 10 "$lock" || fail 'another A2A unit operation holds the lock'
for unit in "${stop_order[@]}"; do
    check_unit_owner "$unit"
done

if [[ $mode == --uninstall ]]; then
    for unit in "${stop_order[@]}"; do
        if [[ -e $unit_dir/$unit ]]; then
            systemctl disable --now "$unit"
            [[ $(systemctl show --property=Result --value "$unit") == success ]] ||
                fail "$unit did not confirm shutdown"
            rm -- "$unit_dir/$unit"
        fi
    done
    systemctl daemon-reload
    exit 0
fi

check_prerequisites
for unit in "${stop_order[@]}"; do
    check_effective_unit "$unit"
done
if [[ $execution_mode == gateway ]]; then
    for file in "${gateway_only[@]}"; do
        if as_principal 62000 /usr/bin/test -r "$file"; then
            fail 'launcher account can read a gateway-only file'
        fi
    done
    as_principal 62001 "$python" -IB "$service_script" --check-config "${gateway_args[@]}"
fi
as_principal 62000 "$python" -IB "$service_script" --check-config "${launcher_args[@]}"

verification_dir=$(mktemp -d)
unit_files=()
for unit in "${units[@]}"; do
    place_unit "$unit" "$verification_dir/$unit"
    unit_files+=("$verification_dir/$unit")
done
systemd-analyze verify "${unit_files[@]}"
if [[ $execution_mode == gateway ]]; then
    preflight_key_rotation
fi

# Reverse ordering keeps the gateway running until the launcher has fenced.
if systemctl is-active --quiet "$launcher_unit"; then
    systemctl stop "$launcher_unit"
    [[ $(systemctl show --property=Result --value "$launcher_unit") == success ]] ||
        fail 'launcher shutdown did not confirm custody'
fi
if [[ $execution_mode == gateway ]]; then
    migrate_legacy_gateway_state
    # The launcher could have sealed another result while draining.
    check_key_rotation
fi
for unit in "${units[@]}"; do
    if ! cmp -s -- "$unit_dir/$unit" "$verification_dir/$unit"; then
        place_unit "$unit" "$unit_dir/$unit"
    fi
done
systemctl daemon-reload
systemctl enable "${units[@]}"
for unit in "${units[@]}"; do
    systemctl restart "$unit"
done
health_check
