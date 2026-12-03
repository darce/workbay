#!/usr/bin/env bash
# Provision a pinned Lean 4 toolchain for this Linux VM user.
set -euo pipefail
export LC_ALL=C

fail() {
    printf '{"status":"%s","message":"%s"}\n' "$1" "$2" >&2
    exit 1
}

usage='Usage: provision_vm_lean4.sh [--dry-run | --check | --help]'
if (( $# > 1 )); then
    fail invalid_arguments "$usage"
fi
mode=${1:-install}
case "$mode" in
    --help|-h) printf '%s\n' "$usage"; exit 0 ;;
    --dry-run|--check|install) ;;
    *) fail invalid_arguments "$usage" ;;
esac

toolchain=${WORKBAY_LEAN_TOOLCHAIN:-leanprover/lean4:v4.14.0}
if [[ ! "$toolchain" =~ ^leanprover/lean4:v(4\.[0-9]+\.[0-9]+)$ ]]; then
    fail invalid_toolchain 'Set WORKBAY_LEAN_TOOLCHAIN to a pinned release such as leanprover/lean4:v4.14.0.'
fi
lean_version=${BASH_REMATCH[1]}

if [[ "$(uname -s)" != Linux ]]; then
    fail unsupported_host 'Run this provisioner on Linux aarch64 or x86_64.'
fi
arch=$(uname -m) || fail unsupported_host 'Could not identify the Linux architecture.'
elan_version=4.4.0
# Published SHA-256 values for the exact release assets.
case "$arch" in
    aarch64) release_sha256=45cde3006f82f98804c94cf2ca4949d117060a5f3cc8afa62f523759947ee21f ;;
    x86_64) release_sha256=0e8250aa2be86c7af929ade68db617af9edc8b9ccf6eaf5ece228250d0d032e2 ;;
    *) fail unsupported_host 'Run this provisioner on Linux aarch64 or x86_64.' ;;
esac
installer_url="https://github.com/leanprover/elan/releases/download/v$elan_version/elan-$arch-unknown-linux-gnu.tar.gz"
checksum=${WORKBAY_ELAN_SHA256:-$release_sha256}
if [[ ! "$checksum" =~ ^[[:xdigit:]]{64}$ ]]; then
    fail invalid_checksum 'Set WORKBAY_ELAN_SHA256 to the trusted 64-digit SHA-256 of the Elan installer archive.'
fi

if [[ -z ${ELAN_HOME:-} && ( ${HOME:-} != /* || ! -d "$HOME" ) ]]; then
    fail invalid_home 'Run as the VM build user with an existing absolute home directory.'
fi
elan_home=${ELAN_HOME:-"$HOME/.elan"}
if [[ "$elan_home" != /* ]] || ! elan_home=$(realpath -m -- "$elan_home") || [[ "$elan_home" == / ]]; then
    fail invalid_install_path 'Use an absolute Elan install directory scoped to the VM user.'
fi
export ELAN_HOME="$elan_home"
elan="$elan_home/bin/elan"
command -v timeout >/dev/null || fail missing_dependency 'Install timeout before retrying.'

verify_toolchain() {
    local lean_report lake_report
    [[ -f "$elan" && -x "$elan" && -x "$elan_home/bin/lean" && -x "$elan_home/bin/lake" ]] || return 1
    # Elan run without --install checks the named, already-installed toolchain.
    lean_report=$(timeout -k 5s 15s "$elan" run "$toolchain" lean --version) || return 1
    [[ "$lean_report" == "Lean (version $lean_version,"* ]] || return 1
    lake_report=$(timeout -k 5s 15s "$elan" run "$toolchain" lake --version) || return 1
    printf '%s\n%s\n' "$lean_report" "$lake_report"
}

if [[ "$mode" == --check ]]; then
    verify_toolchain || fail toolchain_unavailable 'Run provision_vm_lean4.sh to install the requested Lean version.'
    exit 0
fi

min_free_gb=${WORKBAY_LEAN_MIN_FREE_GB:-15}
if [[ ! "$min_free_gb" =~ ^[1-9][0-9]{0,8}$ ]]; then
    fail invalid_disk_floor 'Set WORKBAY_LEAN_MIN_FREE_GB to a positive integer in GiB.'
fi
min_free_bytes=$((min_free_gb * 1024 * 1024 * 1024))

check_headroom() {
    local disk_path="$elan_home" available
    while [[ ! -e "$disk_path" && ! -L "$disk_path" ]]; do
        disk_path=$(dirname -- "$disk_path")
    done
    if [[ ! -d "$disk_path" ]]; then
        fail invalid_install_path 'The Elan install path must resolve to a directory.'
    fi
    if ! available=$(timeout -k 2s 10s df -B1 --output=avail -- "$disk_path" | tail -n 1) \
        || [[ ! "$available" =~ ^[[:blank:]]*([0-9]{1,18})[[:blank:]]*$ ]]; then
        fail disk_probe_failed 'Verify free space on the Elan install filesystem before retrying.'
    fi
    free_bytes=$((10#${BASH_REMATCH[1]}))
    if (( free_bytes < min_free_bytes )); then
        printf '{"status":"insufficient_disk","free_disk_bytes":%s,"minimum_free_disk_bytes":%s,"message":"Reclaim space on the Elan install filesystem and retry --dry-run."}\n' \
            "$free_bytes" "$min_free_bytes" >&2
        exit 1
    fi
    if [[ ! -w "$disk_path" ]]; then
        fail install_path_unwritable 'Use a VM build user with a writable Elan install directory.'
    fi
}

check_headroom
if [[ "$mode" == --dry-run ]]; then
    printf '{"status":"ready","os":"linux","arch":"%s","toolchain":"%s","elan_version":"%s","installer_url":"%s","verification":"sha256","free_disk_bytes":%s,"minimum_free_disk_bytes":%s}\n' \
        "$arch" "$toolchain" "$elan_version" "$installer_url" "$free_bytes" "$min_free_bytes"
    exit 0
fi

command -v flock >/dev/null || fail missing_dependency 'Install flock before retrying.'
mkdir -p -- "$elan_home" || fail install_path_unwritable 'Could not create the Elan install directory.'
# Canon v0.27.1 [RES-27], Bound destructive automation (Site Reliability Engineering: How Google Runs Production Systems, ch. 7).
# Lock the install directory and measure headroom again before downloads.
exec {lock_fd}<"$elan_home" || fail lock_unavailable 'Could not open the Elan install lock.'
flock -n "$lock_fd" || fail install_busy 'Another Lean install is running. Retry once it finishes.'
check_headroom

if [[ ! -f "$elan" || ! -x "$elan" ]]; then
    command -v curl >/dev/null && command -v sha256sum >/dev/null && command -v tar >/dev/null \
        || fail missing_dependency 'Install curl, sha256sum, and tar before retrying.'
    stage=$(mktemp -d -- "$elan_home/.lean-install.XXXXXXXX") \
        || fail install_path_unwritable 'Could not create the installer staging directory.'
    trap 'rm -rf -- "$stage"' EXIT
    trap 'fail interrupted "The Lean install was interrupted."' HUP INT TERM
    archive="$stage/elan.tar.gz"
    # Canon v0.27.1 [RES-02], Timeout on every blocking call (Release It!, ch. 5).
    curl --disable --compressed --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
        --connect-timeout 15 --max-time 1800 --output "$archive" "$installer_url" \
        || fail download_failed 'Could not download the pinned Elan installer archive.'
    printf '%s  elan.tar.gz\n' "${checksum,,}" | (cd "$stage" && sha256sum --check --status) \
        || fail verification_failed 'The Elan installer archive does not match the expected SHA-256.'
    tar --extract --gzip --file "$archive" --directory "$stage" --no-same-owner --no-same-permissions -- elan-init \
        || fail extraction_failed 'Could not extract the Elan installer.'
    timeout -k 5s 120s "$stage/elan-init" -y --default-toolchain none --no-modify-path \
        || fail install_failed 'Elan installation failed.'
    check_headroom
fi

timeout -k 5s 1800s "$elan" toolchain install "$toolchain" || fail install_failed 'Lean toolchain installation failed.'
verify_toolchain || fail toolchain_unavailable 'The installed Lean toolchain failed its version check.'
timeout -k 5s 15s "$elan" default "$toolchain" || fail selection_failed 'Could not select the installed toolchain.'
