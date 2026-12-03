#!/usr/bin/env bash
# Provision the official Ubuntu 24.04 aarch64 Swift toolchain for this VM user.
set -euo pipefail
export LC_ALL=C

fail() {
    printf '{"status":"%s","message":"%s"}\n' "$1" "$2" >&2
    exit 1
}

usage='Usage: provision_vm_swift_linux.sh [--dry-run | --check]'
if (( $# > 1 )); then
    fail invalid_arguments "$usage"
fi
mode=${1:-install}
case "$mode" in
    --help|-h) printf '%s\n' "$usage"; exit 0 ;;
    --dry-run|--check|install) ;;
    *) fail invalid_arguments "$usage" ;;
esac

version=${WORKBAY_SWIFT_VERSION:-6.4.2}
if [[ ! "$version" =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ ]]; then
    fail invalid_version 'Set WORKBAY_SWIFT_VERSION to a published numeric Swift release.'
fi

if [[ "$(uname -s)" != Linux || "$(uname -m)" != aarch64 ]]; then
    fail unsupported_host 'Run this provisioner on Linux aarch64.'
fi
if ! distro=$(awk -F= '
    $1 == "ID" { gsub(/"/, "", $2); id = $2 }
    $1 == "VERSION_ID" { gsub(/"/, "", $2); version = $2 }
    END { print id ":" version }
' /etc/os-release) || [[ "$distro" != ubuntu:24.04 ]]; then
    fail unsupported_host 'Run this provisioner on Ubuntu 24.04 aarch64.'
fi
if [[ ${HOME:-} != /* || ! -d "$HOME" ]]; then
    fail invalid_home 'Run as the VM build user with an existing absolute home directory.'
fi

install_dir="$HOME/.local/share/swiftly/workbay"
destination="$install_dir/$version"
current="$install_dir/current"

verify_toolchain() {
    local bin="$1/usr/bin" swift_report swiftc_report
    local expected="Swift version $version"
    swift_report=$(timeout 15s "$bin/swift" --version) || return 1
    swiftc_report=$(timeout 15s "$bin/swiftc" --version) || return 1
    [[ ${swift_report%%$'\n'*} == "$expected" || ${swift_report%%$'\n'*} == "$expected "* ]] || return 1
    [[ ${swiftc_report%%$'\n'*} == "$expected" || ${swiftc_report%%$'\n'*} == "$expected "* ]] || return 1
    printf '%s\n%s\n' "$swift_report" "$swiftc_report"
}

if [[ "$mode" == --check ]]; then
    verify_toolchain "$current" || fail toolchain_unavailable 'Run provision_vm_swift_linux.sh to install or select the requested Swift version.'
    exit 0
fi

min_free_gb=${WORKBAY_SWIFT_MIN_FREE_GB:-15}
if [[ ! "$min_free_gb" =~ ^[1-9][0-9]{0,8}$ ]]; then
    fail invalid_disk_floor 'Set WORKBAY_SWIFT_MIN_FREE_GB to a positive integer in GiB.'
fi
min_free_bytes=$((min_free_gb * 1024 * 1024 * 1024))

check_headroom() {
    disk_path="$install_dir"
    while [[ ! -e "$disk_path" && ! -L "$disk_path" ]]; do
        disk_path=$(dirname -- "$disk_path")
    done
    if [[ ! -d "$disk_path" ]]; then
        fail invalid_install_path 'The Swift install path must resolve to a directory.'
    fi
    if ! available=$(df -B1 --output=avail -- "$disk_path" | tail -n 1) \
        || [[ ! "$available" =~ ^[[:blank:]]*([0-9]{1,18})[[:blank:]]*$ ]]; then
        fail disk_probe_failed 'Verify free space on the Swift install filesystem before retrying.'
    fi
    free_bytes=$((10#${BASH_REMATCH[1]}))
    if (( free_bytes < min_free_bytes )); then
        printf '{"status":"insufficient_disk","free_disk_bytes":%s,"minimum_free_disk_bytes":%s,"message":"Reclaim space on the Swift install filesystem and retry --dry-run."}\n' \
            "$free_bytes" "$min_free_bytes" >&2
        exit 1
    fi
}

if [[ "$mode" == --dry-run || ( ! -e "$destination" && ! -L "$destination" ) ]]; then
    check_headroom
    if [[ ! -w "$disk_path" ]]; then
        fail install_path_unwritable 'Use a VM build user with write access to the Swift install directory.'
    fi
fi

release="swift-$version-RELEASE"
archive_name="$release-ubuntu24.04-aarch64.tar.gz"
archive_url="https://download.swift.org/swift-$version-release/ubuntu2404-aarch64/$release/$archive_name"
checksum=${WORKBAY_SWIFT_SHA256:-}
verification=gpg
if [[ -n "$checksum" ]]; then
    if [[ ! "$checksum" =~ ^[[:xdigit:]]{64}$ ]]; then
        fail invalid_checksum 'Set WORKBAY_SWIFT_SHA256 to the trusted 64-digit SHA-256 of this release archive.'
    fi
    verification=sha256
elif [[ "$version" == 6.* ]]; then
    signing_key_url=https://swift.org/keys/release-key-swift-6.x.asc
    signing_fingerprint=52BB7E3DE28A71BE22EC05FFEF80A866B47A981F
elif [[ "$version" == 5.* ]]; then
    signing_key_url=https://swift.org/keys/release-key-swift-5.x.asc
    signing_fingerprint=A62AE125BBBFBB96A6E042EC925CC1CCED3D1561
else
    fail unpinned_signing_key 'Supply a trusted WORKBAY_SWIFT_SHA256 for this Swift release.'
fi

if [[ "$mode" == --dry-run ]]; then
    action=install
    if [[ -e "$destination" || -L "$destination" ]]; then
        action=verify_existing
        printf 'Verify swift and swiftc in %q and select it at %q.\n' "$destination" "$current" >&2
    else
        printf 'Download %s, verify with %s, extract to %q, and select it at %q.\n' \
            "$archive_url" "$verification" "$destination" "$current" >&2
    fi
    printf '{"status":"ready","os":"ubuntu","os_version":"24.04","arch":"aarch64","swift_version":"%s","free_disk_bytes":%s,"minimum_free_disk_bytes":%s,"action":"%s","archive_url":"%s","verification":"%s"}\n' \
        "$version" "$free_bytes" "$min_free_bytes" "$action" "$archive_url" "$verification"
    exit 0
fi

# Serialize installers so they cannot both consume the space measured in preflight.
command -v flock >/dev/null || fail missing_dependency 'Install the Ubuntu util-linux package and retry.'
mkdir -p -- "$install_dir"
exec {lock_fd}<"$install_dir"
flock -n "$lock_fd" || fail install_busy 'Another Swift install is running. Retry once it finishes.'
if [[ -e "$current" && ! -L "$current" ]]; then
    fail install_conflict 'The Swift current path is occupied. Move it aside after inspecting it.'
fi
if [[ -e "$destination" || -L "$destination" ]]; then
    verify_toolchain "$destination" || fail install_conflict 'The versioned Swift directory is invalid. Inspect it before retrying.'
    if [[ -L "$current" && "$(readlink -- "$current")" == "$version" ]]; then
        exit 0
    fi
fi

stage=$(mktemp -d -- "$install_dir/.swift-install.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
trap 'exit 1' HUP INT TERM

download() {
    # The CDN can apply HTTP compression to the armored signing key.
    curl --disable --fail --silent --show-error --location --compressed --proto '=https' --proto-redir '=https' \
        --connect-timeout 15 --max-time 1800 --output "$2" "$1"
}

if [[ ! -e "$destination" ]]; then
    check_headroom
    verifier=gpg
    if [[ "$verification" == sha256 ]]; then
        verifier=sha256sum
    fi
    if ! command -v "$verifier" >/dev/null || ! command -v curl >/dev/null; then
        fail missing_dependency 'Install curl and the selected GPG or SHA-256 verifier before retrying.'
    fi
    archive="$stage/$archive_name"
    download "$archive_url" "$archive" || fail download_failed 'Check VM HTTPS access and the requested Swift release.'
    if [[ "$verification" == sha256 ]]; then
        printf '%s  %s\n' "${checksum,,}" "$archive_name" | (cd "$stage" && sha256sum --check --status) \
            || fail verification_failed 'The Swift archive does not match WORKBAY_SWIFT_SHA256.'
    else
        download "$archive_url.sig" "$archive.sig" || fail download_failed 'Could not download the Swift release signature.'
        download "$signing_key_url" "$stage/release-key.asc" || fail download_failed 'Could not download the Swift release signing key.'
        mkdir -m 700 -- "$stage/gnupg"
        gpg=(gpg --no-options --batch --no-tty --no-autostart --homedir "$stage/gnupg")
        "${gpg[@]}" --import "$stage/release-key.asc" >&2 \
            || fail verification_failed 'Could not import the official Swift release signing key.'
        if ! "${gpg[@]}" --status-fd 1 --verify "$archive.sig" "$archive" | awk -v fingerprint="$signing_fingerprint" '
            $1 == "[GNUPG:]" && $2 == "VALIDSIG" && ($3 == fingerprint || $NF == fingerprint) { valid = 1 }
            $1 == "[GNUPG:]" && $2 ~ /^(EXPSIG|EXPKEYSIG|REVKEYSIG)$/ { invalid = 1 }
            END { exit !valid || invalid }
        '; then
            fail verification_failed 'The Swift release signature did not validate against the pinned signer.'
        fi
    fi
    mkdir -- "$stage/toolchain"
    tar --extract --gzip --file "$archive" --directory "$stage/toolchain" --strip-components=1 \
        --no-same-owner --no-same-permissions \
        || fail extraction_failed 'Swift extraction failed. Verify disk space and retry.'
    verify_toolchain "$stage/toolchain" \
        || fail toolchain_unavailable 'The staged toolchain failed its version check. Verify the Ubuntu Swift dependencies.'
    mv -T -- "$stage/toolchain" "$destination"
fi

ln -s -- "$version" "$stage/current"
mv -Tf -- "$stage/current" "$current"
