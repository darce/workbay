"""Read and authenticate the published heuristics-canon/release@5 layout."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import Literal, cast

from workbay_protocol.canon_pin import CANON_MANIFEST_FILENAME, CANON_MANIFEST_GROUPS, CANON_MANIFEST_SCHEMA, CanonPin

_SHA256 = re.compile(r"[0-9a-f]{64}")
_RULE_ID = re.compile(r"[A-Z][A-Z0-9]*-[0-9]+")
_RULE_ROW = re.compile(rb'^\|[ \t]*([A-Z][A-Z0-9]*-[0-9]+)(?:<a name="[a-z0-9-]+"></a>)?[ \t]*\|')
_TIER_CELL = re.compile(rb"([BSJ])\xc2\xb7([a-z]+)")
TRIGGER_INDEX_PATH = "meta/trigger-index.jsonl"
Tier = Literal["B", "S", "J"]


class CanonLoadError(ValueError):
    def __init__(self, code: str, message: str, *, path: str | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.path = path


@dataclass(frozen=True, slots=True)
class CanonRule:
    rule_id: str
    row_sha256: str
    tier: Tier


@dataclass(frozen=True, slots=True)
class CanonRelease:
    version: str
    manifest_sha256: str
    rules: Mapping[str, CanonRule]
    withdrawn: Mapping[str, str | None] = field(default_factory=lambda: MappingProxyType({}))


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _read_release_file(root: Path, relative: str, unreadable_code: str) -> bytes:
    path = PurePosixPath(relative)
    if (
        not relative
        or path.is_absolute()
        or any(part in ("", ".", "..") for part in relative.split("/"))
        or "\\" in relative
        or "\x00" in relative
    ):
        raise CanonLoadError("manifest_path_unsafe", "Expected a release-relative file path", path=relative)
    try:
        resolved = (root / relative).resolve(strict=True)
        if not resolved.is_relative_to(root):
            raise CanonLoadError("manifest_path_unsafe", "File resolves outside the release", path=relative)
        if not resolved.is_file():
            raise CanonLoadError(unreadable_code, "Expected a regular release file", path=relative)
        return resolved.read_bytes()
    except PermissionError as exc:
        raise CanonLoadError(
            "canon_root_permission_denied", "Permission denied reading the pinned Canon release", path=relative
        ) from exc
    except (OSError, RuntimeError) as exc:
        raise CanonLoadError(
            unreadable_code, f"Release file is unavailable: {type(exc).__name__}", path=relative
        ) from exc


def _rule_index(ids: object, count: object, relative: str) -> set[str]:
    if not isinstance(ids, list) or any(not isinstance(name, str) or not _RULE_ID.fullmatch(name) for name in ids):
        raise CanonLoadError("manifest_rule_index_invalid", "Expected an index of Canon rule IDs", path=relative)
    result = set(ids)
    if type(count) is not int or count != len(ids) or len(result) != len(ids):
        raise CanonLoadError("manifest_rule_index_invalid", "Rule count is wrong or an ID is duplicated", path=relative)
    return result


def _withdrawn_rules(entries: object, active_ids: set[str]) -> dict[str, str | None]:
    # Older test and consumer manifests may represent an empty index as a list.
    if entries == []:
        return {}
    if not isinstance(entries, dict):
        raise CanonLoadError("manifest_rule_index_invalid", "Expected a map of withdrawn Canon rule IDs")
    withdrawn = {}
    for rule_id, entry in entries.items():
        if not _RULE_ID.fullmatch(rule_id) or rule_id in active_ids or not isinstance(entry, dict):
            raise CanonLoadError("manifest_rule_index_invalid", f"Invalid withdrawal record for {rule_id}")
        successor = entry.get("superseded_by")
        if successor is not None and (not isinstance(successor, str) or not _RULE_ID.fullmatch(successor)):
            raise CanonLoadError("manifest_rule_index_invalid", f"Invalid successor ID for {rule_id}")
        withdrawn[rule_id] = successor
    return withdrawn


def _lexicon_rows(raw: bytes, relative: str) -> dict[str, tuple[bytes, Tier, str]]:
    try:
        raw.decode("utf-8")
    except UnicodeError as exc:
        raise CanonLoadError("lexicon_invalid", "Lexicon is not UTF-8", path=relative) from exc
    rows = {}
    for line in raw.splitlines():
        match = _RULE_ROW.match(line)
        if not match:
            continue
        rule_id = match.group(1).decode("ascii")
        cells = line.rsplit(b"|", 3)
        tier = _TIER_CELL.fullmatch(cells[1].strip()) if len(cells) == 4 else None
        if tier is None or cells[3].strip():
            raise CanonLoadError("lexicon_invalid", f"Invalid tier cell for {rule_id}", path=relative)
        if rule_id in rows:
            raise CanonLoadError("manifest_rule_index_invalid", f"Duplicate rule {rule_id}", path=relative)
        rows[rule_id] = line, cast(Tier, tier.group(1).decode("ascii")), tier.group(2).decode("ascii")
    return rows


def _lexicon_rules(raw: bytes, relative: str) -> dict[str, CanonRule]:
    return {
        rule_id: CanonRule(rule_id, _sha256(line), tier)
        for rule_id, (line, tier, _) in _lexicon_rows(raw, relative).items()
    }


def _read_manifest(root: Path, expected_version: str, expected_sha256: str) -> tuple[dict, str]:
    raw = _read_release_file(root, CANON_MANIFEST_FILENAME, "manifest_missing")
    digest = _sha256(raw)
    if _SHA256.fullmatch(expected_sha256) is None or digest != expected_sha256:
        raise CanonLoadError("manifest_digest_mismatch", "Release manifest SHA-256 differs from the configured pin")
    try:
        data = json.loads(raw)
    except (ValueError, UnicodeError) as exc:
        raise CanonLoadError("manifest_invalid", "Release manifest is not valid JSON") from exc
    if not isinstance(data, dict) or data.get("schema") != CANON_MANIFEST_SCHEMA:
        raise CanonLoadError("manifest_invalid", f"Expected a {CANON_MANIFEST_SCHEMA} manifest")
    if data.get("version") != expected_version:
        raise CanonLoadError("manifest_version_mismatch", f"Expected Canon version {expected_version}")
    return data, digest


def _verified_file(
    root: Path, relative: str, record: object, *, unreadable_code: str = "manifest_file_unreadable"
) -> bytes:
    expected = record.get("sha256") if isinstance(record, dict) else None
    if not isinstance(expected, str) or _SHA256.fullmatch(expected) is None:
        raise CanonLoadError("manifest_invalid", "Expected a SHA-256 file digest", path=relative)
    data = _read_release_file(root, relative, unreadable_code)
    if _sha256(data) != expected:
        raise CanonLoadError("manifest_file_digest_mismatch", "Canon file SHA-256 differs from manifest", path=relative)
    return data


def _verified_files(root: Path, manifest: dict) -> dict[str, bytes]:
    lexicons = {}
    seen = set()
    for group in CANON_MANIFEST_GROUPS:
        entries = manifest.get(group)
        if not isinstance(entries, dict):
            raise CanonLoadError("manifest_invalid", f"Invalid manifest file index {group}")
        for relative, record in entries.items():
            if relative in seen or not isinstance(record, dict):
                raise CanonLoadError("manifest_invalid", "Invalid or repeated file record", path=relative)
            seen.add(relative)
            data = _verified_file(root, relative, record)
            if group == "lexicons":
                lexicons[relative] = data
    return lexicons


def load_canon(root: Path, *, expected_version: str, expected_manifest_sha256: str) -> CanonRelease:
    """Verify every file before returning the rules indexed in the release."""
    try:
        root = root.resolve(strict=True)
    except PermissionError as exc:
        raise CanonLoadError(
            "canon_root_permission_denied", "Permission denied resolving the pinned Canon root", path=str(root)
        ) from exc
    except (OSError, RuntimeError) as exc:
        raise CanonLoadError("canon_root_unavailable", "The configured pinned Canon release is unavailable") from exc
    manifest, manifest_sha256 = _read_manifest(root, expected_version, expected_manifest_sha256)
    lexicons = _verified_files(root, manifest)
    expected_rules = _rule_index(manifest.get("rule_ids"), manifest.get("rules"), CANON_MANIFEST_FILENAME)
    rules: dict[str, CanonRule] = {}
    if not lexicons or not expected_rules:
        raise CanonLoadError("manifest_rule_index_invalid", "The verified release must index rules and lexicons")
    for relative, content in lexicons.items():
        entry = manifest["lexicons"][relative]
        expected_ids = _rule_index(entry.get("rule_ids"), entry.get("rules"), relative)
        parsed = _lexicon_rules(content, relative)
        if parsed.keys() != expected_ids or rules.keys() & parsed.keys():
            raise CanonLoadError(
                "manifest_rule_index_invalid", "Lexicon rows differ from the rule index", path=relative
            )
        rules.update(parsed)
    if rules.keys() != expected_rules:
        raise CanonLoadError("manifest_rule_index_invalid", "Parsed rows differ from the release rule index")
    withdrawn = _withdrawn_rules(manifest.get("withdrawn", {}), expected_rules)
    return CanonRelease(expected_version, manifest_sha256, MappingProxyType(rules), MappingProxyType(withdrawn))


def load_pinned_canon(pin: CanonPin) -> CanonRelease:
    return load_canon(pin.root, expected_version=pin.version, expected_manifest_sha256=pin.manifest_sha256)


@dataclass(frozen=True, slots=True)
class CanonQuerySources:
    """Read specific members of an authenticated release for indexed queries."""

    pin: CanonPin
    _manifest: dict

    def _file_record(self, group: str, relative: str, missing_code: str) -> dict:
        entries = self._manifest.get(group, {})
        if not isinstance(entries, dict):
            raise CanonLoadError("manifest_invalid", f"Invalid manifest file index {group}", path=relative)
        if relative not in entries:
            raise CanonLoadError(missing_code, "File is absent from the release manifest", path=relative)
        record = entries[relative]
        if not isinstance(record, dict):
            raise CanonLoadError("manifest_invalid", "Invalid manifest file record", path=relative)
        return record

    def trigger_index(self) -> bytes:
        record = self._file_record("docs", TRIGGER_INDEX_PATH, "trigger_index_missing")
        return _verified_file(self.pin.root, TRIGGER_INDEX_PATH, record, unreadable_code="trigger_index_missing")

    def rule_ids(self) -> set[str]:
        return _rule_index(self._manifest.get("rule_ids"), self._manifest.get("rules"), CANON_MANIFEST_FILENAME)

    def withdrawn_rules(self, active_ids: set[str]) -> dict[str, str | None]:
        return _withdrawn_rules(self._manifest.get("withdrawn", {}), active_ids)

    def lexicon_rows(self, slug: str) -> dict[str, tuple[bytes, Tier, str]]:
        relative = f"lexicons/{slug}.md"
        record = self._file_record("lexicons", relative, "manifest_file_unreadable")
        raw = _verified_file(self.pin.root, relative, record)
        expected_ids = _rule_index(record.get("rule_ids"), record.get("rules"), relative)
        rows = _lexicon_rows(raw, relative)
        if rows.keys() != expected_ids:
            raise CanonLoadError(
                "manifest_rule_index_invalid", "Lexicon rows differ from the rule index", path=relative
            )
        return rows

    def reasoning_card(self, slug: str) -> bytes:
        relative = f"reasoning/{slug}.md"
        record = self._file_record("reasoning", relative, "manifest_file_unreadable")
        return _verified_file(self.pin.root, relative, record)


def load_query_sources(pin: CanonPin) -> CanonQuerySources:
    manifest, _ = _read_manifest(pin.root, pin.version, pin.manifest_sha256)
    return CanonQuerySources(pin, manifest)
