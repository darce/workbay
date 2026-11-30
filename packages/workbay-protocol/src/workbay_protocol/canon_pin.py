"""Resolve the deployment's active heuristics canon release."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from dataclasses import dataclass
from pathlib import Path

CANON_ROOT_ENV = "WORKBAY_HEURISTICS_CANON_ROOT"
PUBLISHED_CANON_LINK = Path("Development/heuristics-canon-current")
CANON_MANIFEST_FILENAME = "meta/release-manifest.json"
CANON_MANIFEST_SCHEMA = "heuristics-canon/release@5"
CANON_MANIFEST_GROUPS = ("lexicons", "docs", "reasoning", "sources")

_RELEASE_FOLDER_PREFIX = "heuristics-canon-v"
_SEMVER_NUMBER = r"(?:0|[1-9][0-9]*)"
_SEMVER_PRERELEASE_ID = rf"(?:{_SEMVER_NUMBER}|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)"
_SEMVER = re.compile(
    rf"{_SEMVER_NUMBER}(?:\.{_SEMVER_NUMBER}){{2}}"
    rf"(?:-{_SEMVER_PRERELEASE_ID}(?:\.{_SEMVER_PRERELEASE_ID})*)?"
    r"(?:\+[0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*)?"
)
_RELEASE_FOLDER = re.compile(_RELEASE_FOLDER_PREFIX + _SEMVER.pattern)
_SHA256 = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class CanonPin:
    root: Path
    version: str
    manifest_sha256: str


class CanonPinError(ValueError):
    def __init__(self, code: str, message: str, *, reason: str | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.reason = reason


def release_folder_name(version: str) -> str:
    return _RELEASE_FOLDER_PREFIX + version


def parse_canon_manifest(raw: bytes) -> dict:
    try:
        manifest = json.loads(raw)
    except (ValueError, RecursionError) as exc:
        raise CanonPinError("canon_manifest_invalid", "Invalid canon manifest JSON", reason="json") from exc
    if not isinstance(manifest, dict):
        raise CanonPinError("canon_manifest_invalid", "Expected a canon manifest object")
    version = manifest.get("version")
    if (
        manifest.get("schema") != CANON_MANIFEST_SCHEMA
        or not isinstance(version, str)
        or not _SEMVER.fullmatch(version)
    ):
        raise CanonPinError("canon_manifest_invalid", "Invalid canon manifest schema or version", reason="version")
    return manifest


def manifest_file_digests(manifest: dict, *, require_all: bool = True) -> dict[str, str]:
    """Return the indexed relative paths and their declared SHA-256 digests."""
    digests: dict[str, str] = {}
    for group in CANON_MANIFEST_GROUPS:
        entries = manifest.get(group, None if require_all else {})
        if not isinstance(entries, dict):
            raise CanonPinError("canon_manifest_invalid", f"Invalid canon manifest file index {group}")
        for relative, record in entries.items():
            if (
                any(part in ("", ".", "..") for part in relative.split("/"))
                or "\\" in relative or "\x00" in relative
                or relative == CANON_MANIFEST_FILENAME or relative in digests
            ):
                raise CanonPinError("canon_manifest_invalid", f"Invalid or repeated canon file path {relative!r}")
            digest = record.get("sha256") if isinstance(record, dict) else None
            if not isinstance(digest, str) or not _SHA256.fullmatch(digest):
                raise CanonPinError("canon_manifest_invalid", f"Invalid canon file digest for {relative!r}")
            digests[relative] = digest
    return digests


def _read_only_file(root: Path, relative: str) -> Path:
    """Check each directory that could be used to replace this published file."""
    path = root
    parts = relative.split("/")
    for index, part in enumerate(parts, start=1):
        path /= part
        mode = path.lstat().st_mode
        expected_type = stat.S_ISREG if index == len(parts) else stat.S_ISDIR
        if not expected_type(mode):
            raise CanonPinError("canon_manifest_invalid", f"Unexpected published canon member {path.relative_to(root)}")
        if mode & 0o222:
            raise CanonPinError(
                "canon_published_link_writable", f"Published canon member {path.relative_to(root)} must be read-only"
            )
    return path


def read_canon_pin(path: Path, *, published: bool = False) -> CanonPin:
    """Snapshot a specific root. Published pins must be read-only symlinks."""
    try:
        path = path.expanduser()
        if published:
            try:
                link_mode = path.lstat().st_mode
            except FileNotFoundError as exc:
                raise CanonPinError(
                    "canon_root_unavailable", "Published canon link is absent", reason="link_missing"
                ) from exc
            if not stat.S_ISLNK(link_mode):
                raise CanonPinError("canon_root_unavailable", "Published canon link must be a symlink")
        root = path.resolve(strict=True)
        root_mode = root.stat().st_mode
        if not stat.S_ISDIR(root_mode):
            raise CanonPinError("canon_root_unavailable", "Canon root must be a directory")
    except PermissionError as exc:
        raise CanonPinError("canon_root_permission_denied", "Permission denied resolving the canon root") from exc
    except (OSError, RuntimeError) as exc:
        raise CanonPinError("canon_root_unavailable", "Canon root could not be resolved") from exc

    if published and root_mode & 0o222:
        raise CanonPinError("canon_published_link_writable", "Published canon root must be read-only")
    try:
        if published:
            manifest_path = _read_only_file(root, CANON_MANIFEST_FILENAME)
        else:
            manifest_path = (root / CANON_MANIFEST_FILENAME).resolve(strict=True)
            if not manifest_path.is_relative_to(root):
                raise CanonPinError("canon_manifest_invalid", "Canon manifest resolves outside its release")
            if not manifest_path.is_file():
                raise CanonPinError("canon_manifest_invalid", "Canon manifest must be a regular file")
        raw = manifest_path.read_bytes()
    except (OSError, RuntimeError) as exc:
        raise CanonPinError("canon_manifest_invalid", "Canon manifest could not be read", reason="unreadable") from exc

    manifest = parse_canon_manifest(raw)
    version = manifest["version"]
    if published:
        if _RELEASE_FOLDER.fullmatch(root.name) and root.name != release_folder_name(version):
            raise CanonPinError(
                "canon_published_version_mismatch", f"Published canon folder {root.name!r} disagrees with version {version}"
            )
        try:
            for relative in manifest_file_digests(manifest, require_all=False):
                _read_only_file(root, relative)
        except (OSError, RuntimeError) as exc:
            raise CanonPinError("canon_manifest_invalid", "An indexed canon file is unavailable", reason="unreadable") from exc
    return CanonPin(root, version, hashlib.sha256(raw).hexdigest())


def resolve_canon_pin(
    explicit_root: Path | None = None, *, expected_manifest_sha256: str | None = None,
) -> CanonPin:
    if explicit_root is not None:
        pin = read_canon_pin(explicit_root)
    elif (configured := os.environ.get(CANON_ROOT_ENV)) is not None:
        if not configured:
            raise CanonPinError("canon_root_unavailable", f"{CANON_ROOT_ENV} is empty")
        pin = read_canon_pin(Path(configured))
    else:
        try:
            link = Path.home() / PUBLISHED_CANON_LINK
        except RuntimeError as exc:
            raise CanonPinError("canon_root_unavailable", "Home directory is unavailable") from exc
        pin = read_canon_pin(link, published=True)
    if expected_manifest_sha256 is not None and pin.manifest_sha256 != expected_manifest_sha256:
        raise CanonPinError("canon_manifest_changed", "The active canon changed before the gate could run")
    return pin
