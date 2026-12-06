"""Publish a verified host canon snapshot through the VM's canon link."""

from __future__ import annotations

import hashlib
import io
import os
import re
import shlex
import stat
import subprocess
import tarfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from workbay_protocol.canon_pin import (
    CANON_MANIFEST_FILENAME,
    PUBLISHED_CANON_LINK,
    CanonPin,
    CanonPinError,
    manifest_file_digests,
    parse_canon_manifest,
    release_folder_name,
    resolve_canon_pin,
)

_SSH_TIMEOUT_SECONDS = 180
_VM_STDERR_LIMIT = 240
_SAFE_SSH_HOST_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._@:-]{0,254}$")
_VM_REFUSALS = {
    41: ("vm_canon_link_conflict", "VM canon link path holds a non-symlink"),
    42: ("vm_canon_release_invalid", "Stored VM canon release failed verification"),
    43: ("vm_canon_digest_mismatch", "Staged VM canon release failed verification"),
}
_SYNC = r"""
set -euo pipefail
development=${link%/*}
mkdir -p -- "$development"
# All publishers hold this lock while verifying, installing and swapping.
exec 9>>"$development/.canon-sync.lock"
flock -x -w 120 9
[[ ! -e "$link" || -L "$link" ]] || exit 41

destination="$development/$folder"
verify_release() (
    [[ -d "$1" && ! -L "$1" ]] || exit 1
    cd -- "$1" || exit 1
    unsafe=$(find . \( -perm -200 -o -perm -020 -o -perm -002 -o \( ! -type d ! -type f \) \) -print -quit) || exit 1
    [[ -z "$unsafe" ]] || exit 1
    for ((index = 0; index < ${#checks[@]}; index += 2)); do
        file=${checks[index]}
        [[ -f "$file" ]] || exit 1
        actual=$(sha256sum < "$file") || exit 1
        [[ "${actual%% *}" == "${checks[index + 1]}" ]] || exit 1
    done
)

stored=false
if [[ -e "$destination" || -L "$destination" ]]; then
    verify_release "$destination" || exit 42
    stored=true
    if [[ -L "$link" && "$link" -ef "$destination" ]]; then
        printf 'in_sync %s\n' "$expected"
        exit 0
    fi
elif [[ "$mode" == probe ]]; then
    printf '%s\n' needs_archive
    exit 0
fi

staging=''
cleanup() {
    if [[ -n "$staging" ]]; then
        chmod -R u+rwX "$staging"
        rm -rf -- "$staging"
    fi
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
if [[ "$stored" == false ]]; then
    staging=$(mktemp -d -- "$development/.canon-release.XXXXXXXX")
    tar -xf - -C "$staging"
    chmod -R a-w "$staging"
    verify_release "$staging" || exit 43
    [[ ! -e "$destination" && ! -L "$destination" ]] || exit 42
    chmod u+w "$staging"
    mv -- "$staging" "$destination"
    chmod a-w "$destination"
    [[ ! -e "$staging" ]] || exit 42
    staging=''
fi

# A regular file created during extraction must survive the swap.
if [[ -L "$link" ]]; then
    staging=$(mktemp -d -- "$development/.canon-release.XXXXXXXX")
    ln -s -- "$folder" "$staging/link"
    [[ -L "$link" ]] || exit 41
    python3 -c 'import os, sys; os.replace(sys.argv[1], sys.argv[2])' "$staging/link" "$link"
elif [[ ! -e "$link" ]]; then
    ln -s -- "$folder" "$link" || exit 41
else
    exit 41
fi
printf 'synced %s\n' "$expected"
"""


@dataclass(frozen=True)
class CanonSyncReceipt:
    action: Literal["in_sync", "synced"]
    vm_manifest_sha256: str


class CanonSyncError(ValueError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def _run_vm(
    run: Callable[[str, bytes | None], subprocess.CompletedProcess],
    script: str,
    payload: bytes | None,
) -> str:
    try:
        result = run(script, payload)
    except (OSError, subprocess.SubprocessError) as exc:
        raise CanonSyncError("vm_canon_sync_failed", "Canon VM command could not run") from exc
    if result.returncode:
        refusal = _VM_REFUSALS.get(result.returncode)
        if refusal is not None:
            raise CanonSyncError(*refusal)
        stderr = result.stderr or ""
        if isinstance(stderr, bytes):
            stderr = stderr.decode("ascii", errors="replace")
        snippet = re.sub(r"[^ -~]+", " ", stderr).strip()[-_VM_STDERR_LIMIT:].lstrip()
        message = f"Canon VM command exited {result.returncode}"
        if snippet:
            message = f"{message}: {snippet}"
        raise CanonSyncError("vm_canon_sync_failed", message)
    stdout = result.stdout or ""
    if isinstance(stdout, bytes):
        stdout = stdout.decode("ascii", errors="replace")
    return stdout.strip()


def _vm_checks(pin: CanonPin) -> str:
    try:
        raw = (pin.root / CANON_MANIFEST_FILENAME).read_bytes()
        manifest = parse_canon_manifest(raw)
        files = manifest_file_digests(manifest)
    except (OSError, CanonPinError) as exc:
        raise CanonSyncError("vm_canon_host_manifest_invalid", f"Cannot read host canon file index: {exc}") from exc
    if hashlib.sha256(raw).hexdigest() != pin.manifest_sha256 or manifest["version"] != pin.version:
        raise CanonSyncError("vm_canon_host_manifest_changed", "Host canon manifest differs from the selected pin")
    files[CANON_MANIFEST_FILENAME] = pin.manifest_sha256
    return shlex.join([part for record in files.items() for part in record])


def _archive_release(root: Path) -> bytes:
    """Give VM extraction writable directories and platform-independent headers."""
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        for path in sorted([root, *root.rglob("*")]):
            relative = path.relative_to(root)
            if any(part.startswith("._") or part == "__MACOSX" for part in relative.parts):
                continue
            status = path.lstat()
            member = tarfile.TarInfo(relative.as_posix())
            if stat.S_ISDIR(status.st_mode):
                member.type = tarfile.DIRTYPE
                member.mode = 0o755
                archive.addfile(member)
            elif stat.S_ISREG(status.st_mode):
                member.mode = 0o644
                member.size = status.st_size
                with path.open("rb") as source:
                    archive.addfile(member, source)
    return output.getvalue()


def ensure_vm_canon(
    pin: CanonPin, *, run: Callable[[str, bytes | None], subprocess.CompletedProcess],
) -> CanonSyncReceipt:
    """Compare the VM link with the selected host release and publish if needed."""
    expected = pin.manifest_sha256
    folder = release_folder_name(pin.version)
    script = (
        f'link="$HOME"/{shlex.quote(PUBLISHED_CANON_LINK.as_posix())}\n'
        f"folder={shlex.quote(folder)}\nexpected={shlex.quote(expected)}\n"
        f"checks=({_vm_checks(pin)})\n" + _SYNC
    )

    result = _run_vm(run, "mode=probe\n" + script, None)
    if result == "needs_archive":
        try:
            archive = _archive_release(pin.root)
        except (OSError, tarfile.TarError) as exc:
            raise CanonSyncError("vm_canon_sync_failed", "Could not archive the host canon release") from exc
        result = _run_vm(run, "mode=publish\n" + script, archive)

    if result == f"in_sync {expected}":
        return CanonSyncReceipt("in_sync", expected)
    if result == f"synced {expected}":
        return CanonSyncReceipt("synced", expected)
    raise CanonSyncError("vm_canon_digest_mismatch", "VM canon receipt differs from the host pin")


def _ssh_canon_runner(
    host: str,
    *,
    timeout_seconds: int = _SSH_TIMEOUT_SECONDS,
) -> Callable[[str, bytes | None], subprocess.CompletedProcess]:
    def _run(script: str, payload: bytes | None) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "--", host, f"bash -c {shlex.quote(script)}"],
            input=payload,
            capture_output=True,
            timeout=timeout_seconds,
            check=False,
        )

    return _run


def sync_vm_canon_over_ssh(
    host: str | None = None,
    *,
    canon_root: Path | None = None,
    run: Callable[[str, bytes | None], subprocess.CompletedProcess] | None = None,
    timeout_seconds: int = _SSH_TIMEOUT_SECONDS,
) -> tuple[CanonPin, CanonSyncReceipt]:
    """Resolve the verified host canon pin and sync it to the configured VM host."""
    target_host = (host if host is not None else os.environ.get("WORKBAY_REMOTE_GATE_HOST", "")).strip()
    if not target_host or not _SAFE_SSH_HOST_RE.match(target_host):
        raise CanonSyncError(
            "vm_canon_host_invalid",
            "Set --host or WORKBAY_REMOTE_GATE_HOST to a valid SSH destination",
        )
    pin = resolve_canon_pin(canon_root)
    runner = run if run is not None else _ssh_canon_runner(target_host, timeout_seconds=timeout_seconds)
    receipt = ensure_vm_canon(pin, run=runner)
    return pin, receipt
