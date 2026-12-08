"""Total, fail-closed versioned reader for durable WorkBay JSON records.

Durable records (offload-pass state, ledgers, receipts) outlive the code that
wrote them. ``read_record`` classifies one raw record against a
``SchemaFamily`` and never raises: every input -- oversized, undecodable,
non-JSON, duplicate-keyed, non-finite, tampered, unknown, or one that trips an
unexpected internal error -- maps to a ``SchemaReadResult`` [DATA-03].

Classifications:

* ``CURRENT`` -- written at the reader's ``current_version``.
* ``LEGACY_COMPATIBLE`` -- an older version inside the backward window
  (``min_readable_version``), or a newer version inside the forward window
  (``forward_readable``) whose shape satisfies the current spec; unknown
  fields are preserved [DATA-04].
* ``LEGACY_ABANDONABLE`` -- authentic but outside the readable window; the
  record is returned for audit, ``body`` is ``None``.
* ``CORRUPT_TAMPERED`` -- anything the reader cannot vouch for.

``SchemaReadResult.newer_than_reader`` is derived only from the parsed
``schema_version`` and the reader's version, so a caller can tell "written by
a newer release" apart from plain corruption even when validation failed
[RLSE-08].

Definition-time mistakes in ``VersionSpec`` / ``SchemaFamily`` raise
``SchemaDefinitionError`` at import of the caller; ``read_record`` never does.

``record`` and ``body`` are read-only ``MappingProxyType`` views over a
snapshot taken once per read; the views are shallow (nested JSON containers are
fresh objects owned by the result, not by the caller's input).

``Mapping`` input is held to the same contract as JSON text: it is deep-copied
and every nested value must be a JSON value (exact ``str``/``int``/``float``/
``bool``/``None`` scalars with finite floats, ``str``-keyed mappings, and
lists/tuples, acyclic and at most ``_MAX_DEPTH`` deep). Anything else is
``CORRUPT_TAMPERED`` with reason ``non_json_value`` (or ``non_string_key``), so
later mutation of the caller's containers can never reach ``record``/``body``.

Reasons separate malformed input from integrity tamper: ``invalid_json``,
``duplicate_key``, ``undecodable``, ``non_json_value``, ``non_string_key`` and
``integrity_malformed`` (a digest that is not 64 lowercase hex characters) mean
the input cannot be read as a record; ``integrity_mismatch`` means a well-formed
digest disagrees with the content and ``integrity_missing`` means no digest was
written where one is required.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import types
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any

__all__ = [
    "DEFAULT_MAX_BYTES",
    "SCHEMA_VERSION_KEY",
    "SchemaClassification",
    "SchemaDefinitionError",
    "SchemaFamily",
    "SchemaReadResult",
    "VersionSpec",
    "canonical_digest",
    "read_record",
]

SCHEMA_VERSION_KEY = "schema_version"
DEFAULT_MAX_BYTES = 16 * 1024 * 1024
_MAX_DEPTH = 512
_DIGEST_SHAPE = re.compile(r"[0-9a-f]{64}")
_JSON_SCALARS = (str, int, float, bool, type(None))


class SchemaClassification(StrEnum):
    CURRENT = "current"
    LEGACY_COMPATIBLE = "legacy_compatible"
    LEGACY_ABANDONABLE = "legacy_abandonable"
    CORRUPT_TAMPERED = "corrupt_tampered"


class SchemaDefinitionError(ValueError):
    """A ``VersionSpec`` / ``SchemaFamily`` violates a definition-time invariant."""

    def __init__(self, field: str, rule: str) -> None:
        self.field = field
        self.rule = rule
        super().__init__(f"invalid schema definition: {field}: {rule}")


def _is_version(value: object) -> bool:
    return type(value) is int and value >= 0


def _is_key(value: object) -> bool:
    return type(value) is str and bool(value) and value != SCHEMA_VERSION_KEY


def _is_type(value: object) -> bool:
    if not isinstance(value, type) or isinstance(value, types.GenericAlias):
        return False
    # ``typing.Any`` and non-runtime-checkable ``Protocol`` classes are types
    # but refuse ``isinstance``; probe now so they fail at definition time
    # instead of inside ``read_record``.
    try:
        isinstance(None, value)
    except TypeError:
        return False
    return True


@dataclass(frozen=True, slots=True)
class VersionSpec:
    """Shape of one schema version.

    ``required`` maps field name to the accepted type(s). ``bool`` never
    satisfies ``int`` (or ``float``) unless ``bool`` is listed explicitly.
    ``envelope_key`` names the object holding the body; ``None`` means the
    record is flat and the body is the record itself.
    """

    required: Mapping[str, type | tuple[type, ...]] = field(default_factory=dict)
    envelope_key: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.required, Mapping):
            raise SchemaDefinitionError("required", "must be a mapping")
        frozen: dict[str, type | tuple[type, ...]] = {}
        for name, expected in dict(self.required).items():
            if type(name) is not str or not name:
                raise SchemaDefinitionError("required", "field names must be non-empty strings")
            if self.envelope_key is None and name == SCHEMA_VERSION_KEY:
                raise SchemaDefinitionError("required", "schema_version is reserved in flat records")
            if isinstance(expected, tuple):
                if not expected or not all(_is_type(item) for item in expected):
                    raise SchemaDefinitionError(f"required.{name}", "must be a type or non-empty tuple of types")
            elif not _is_type(expected):
                raise SchemaDefinitionError(f"required.{name}", "must be a type or non-empty tuple of types")
            frozen[name] = expected
        object.__setattr__(self, "required", MappingProxyType(frozen))
        if self.envelope_key is not None and not _is_key(self.envelope_key):
            raise SchemaDefinitionError("envelope_key", "must be None or a non-empty string other than schema_version")


@dataclass(frozen=True, slots=True)
class SchemaFamily:
    """Every version a reader knows for one durable record kind."""

    name: str
    current_version: int
    versions: Mapping[int, VersionSpec]
    min_readable_version: int | None = None
    forward_readable: int = 0
    kind_key: str | None = None
    kind: str | None = None
    integrity_key: str | None = None
    legacy_checksum_exempt_versions: frozenset[int] = frozenset()

    def __post_init__(self) -> None:
        if type(self.name) is not str or not self.name.strip():
            raise SchemaDefinitionError("name", "must be a non-empty string")
        current = self.current_version
        if not _is_version(current):
            raise SchemaDefinitionError("current_version", "must be a non-negative int")
        self._check_versions(current)
        minimum = current if self.min_readable_version is None else self.min_readable_version
        if not _is_version(minimum) or minimum > current:
            raise SchemaDefinitionError("min_readable_version", "must be a non-negative int <= current_version")
        object.__setattr__(self, "min_readable_version", minimum)
        if not _is_version(self.forward_readable):
            raise SchemaDefinitionError("forward_readable", "must be a non-negative int")
        self._check_keys()
        self._check_exemptions(current)

    def _check_versions(self, current: int) -> None:
        if not isinstance(self.versions, Mapping) or not self.versions:
            raise SchemaDefinitionError("versions", "must be a non-empty mapping")
        frozen = dict(self.versions)
        for version, spec in frozen.items():
            if not _is_version(version) or version > current:
                raise SchemaDefinitionError("versions", "keys must be non-negative ints <= current_version")
            if not isinstance(spec, VersionSpec):
                raise SchemaDefinitionError(f"versions.{version}", "must be a VersionSpec")
        if current not in frozen:
            raise SchemaDefinitionError("versions", "must define current_version")
        object.__setattr__(self, "versions", MappingProxyType(frozen))

    def _check_keys(self) -> None:
        if (self.kind_key is None) != (self.kind is None):
            raise SchemaDefinitionError("kind_key", "kind_key and kind must be given together")
        if self.kind_key is not None:
            if not _is_key(self.kind_key):
                raise SchemaDefinitionError("kind_key", "must be a non-empty string other than schema_version")
            if type(self.kind) is not str or not self.kind:
                raise SchemaDefinitionError("kind", "must be a non-empty string")
        if self.integrity_key is not None:
            if not _is_key(self.integrity_key):
                raise SchemaDefinitionError("integrity_key", "must be a non-empty string other than schema_version")
            if self.integrity_key == self.kind_key:
                raise SchemaDefinitionError("integrity_key", "must differ from kind_key")
        reserved = {self.kind_key, self.integrity_key} - {None}
        for version, spec in self.versions.items():
            if spec.envelope_key in reserved:
                raise SchemaDefinitionError(
                    f"versions.{version}.envelope_key", "must differ from kind_key and integrity_key"
                )

    def _check_exemptions(self, current: int) -> None:
        exempt = self.legacy_checksum_exempt_versions
        if isinstance(exempt, (str, bytes, bytearray, Mapping)) or not isinstance(exempt, Iterable):
            raise SchemaDefinitionError("legacy_checksum_exempt_versions", "must be an iterable of versions")
        frozen = frozenset(exempt)
        if not all(_is_version(version) and version < current for version in frozen):
            raise SchemaDefinitionError(
                "legacy_checksum_exempt_versions", "must hold non-negative ints strictly below current_version"
            )
        if frozen and self.integrity_key is None:
            raise SchemaDefinitionError("legacy_checksum_exempt_versions", "requires integrity_key")
        object.__setattr__(self, "legacy_checksum_exempt_versions", frozen)


@dataclass(frozen=True, slots=True)
class SchemaReadResult:
    classification: SchemaClassification
    family: str
    reason: str
    schema_version: int | None = None
    record: Mapping[str, Any] | None = None
    body: Mapping[str, Any] | None = None
    reader_version: int | None = None

    @property
    def readable(self) -> bool:
        return self.classification in (SchemaClassification.CURRENT, SchemaClassification.LEGACY_COMPATIBLE)

    @property
    def newer_than_reader(self) -> bool:
        return (
            _is_version(self.schema_version)
            and _is_version(self.reader_version)
            and self.schema_version > self.reader_version  # type: ignore[operator]
        )


def canonical_digest(record: Mapping[str, Any], *, exclude: str | None = None) -> str:
    """SHA-256 hex of the sorted, compact, UTF-8 JSON of *record* minus *exclude*."""
    payload = {key: value for key, value in record.items() if key != exclude}
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class _DuplicateKeyError(Exception):
    pass


class _NonFiniteError(Exception):
    pass


class _NonJsonError(Exception):
    """A ``Mapping`` input holds something JSON text could not have produced."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _json_copy(value: object, depth: int, active: set[int]) -> Any:
    """Owned deep copy of *value*, or ``_NonJsonError`` if it is not JSON."""
    kind = type(value)
    if kind in _JSON_SCALARS:
        if kind is float and not math.isfinite(value):  # type: ignore[arg-type]
            raise _NonJsonError("non_json_value")
        return value
    if not isinstance(value, (Mapping, list, tuple)):
        raise _NonJsonError("non_json_value")
    if depth >= _MAX_DEPTH or id(value) in active:
        raise _NonJsonError("non_json_value")
    active.add(id(value))
    try:
        if isinstance(value, Mapping):
            copied: dict[str, Any] = {}
            for key, item in value.items():
                if type(key) is not str:
                    raise _NonJsonError("non_string_key")
                copied[key] = _json_copy(item, depth + 1, active)
            return copied
        return [_json_copy(item, depth + 1, active) for item in value]
    finally:
        active.discard(id(value))


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise _DuplicateKeyError(key)
        obj[key] = value
    return obj


def _reject_constant(name: str) -> Any:
    raise _NonFiniteError(name)


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise _NonFiniteError(text)
    return value


def _matches(value: object, expected: type | tuple[type, ...]) -> bool:
    accepted = expected if isinstance(expected, tuple) else (expected,)
    if isinstance(value, bool) and bool not in accepted:
        accepted = tuple(item for item in accepted if item is not int)
    return bool(accepted) and isinstance(value, accepted)


class _Reader:
    """One read; remembers the parsed version so failures can still report it."""

    def __init__(self, family: SchemaFamily) -> None:
        self.family = family
        self.version: int | None = None

    def result(
        self,
        classification: SchemaClassification,
        reason: str,
        *,
        record: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
    ) -> SchemaReadResult:
        return SchemaReadResult(
            classification=classification,
            family=self.family.name,
            reason=reason,
            schema_version=self.version,
            record=record,
            body=body,
            reader_version=self.family.current_version,
        )

    def corrupt(self, reason: str) -> SchemaReadResult:
        return self.result(SchemaClassification.CORRUPT_TAMPERED, reason)

    def read(self, raw: object, max_bytes: object) -> SchemaReadResult:
        if not _is_version(max_bytes):
            return self.corrupt("invalid_max_bytes")
        if isinstance(raw, Mapping):
            # Shallow snapshot only to read the version; ``_classify`` deep
            # copies and validates before anything else looks at the values.
            return self._classify(dict(raw), owned=False)
        text = self._decode(raw, max_bytes)  # type: ignore[arg-type]
        if isinstance(text, SchemaReadResult):
            return text
        try:
            parsed = json.loads(
                text,
                object_pairs_hook=_unique_object,
                parse_constant=_reject_constant,
                parse_float=_finite_float,
            )
        except _DuplicateKeyError:
            return self.corrupt("duplicate_key")
        except (_NonFiniteError, ValueError, RecursionError):
            return self.corrupt("invalid_json")
        if not isinstance(parsed, dict):
            return self.corrupt("not_an_object")
        return self._classify(parsed, owned=True)

    def _decode(self, raw: object, max_bytes: int) -> str | SchemaReadResult:
        if isinstance(raw, (bytes, bytearray)):
            if len(raw) > max_bytes:
                return self.corrupt("too_large")
            try:
                return bytes(raw).decode("utf-8")
            except UnicodeDecodeError:
                return self.corrupt("undecodable")
        if isinstance(raw, str):
            # Every code point encodes to >= 1 UTF-8 byte: skip encoding a str
            # whose length alone already exceeds the cap.
            if len(raw) > max_bytes:
                return self.corrupt("too_large")
            try:
                size = len(raw.encode("utf-8"))
            except UnicodeEncodeError:
                return self.corrupt("undecodable")
            if size > max_bytes:
                return self.corrupt("too_large")
            return raw
        return self.corrupt("unsupported_input")

    def _classify(self, snapshot: dict[Any, Any], *, owned: bool) -> SchemaReadResult:
        """Classify *snapshot*; ``owned`` means it came fresh from ``json.loads``."""
        family = self.family
        version = snapshot.get(SCHEMA_VERSION_KEY, 0)
        if not _is_version(version):
            return self.corrupt("invalid_schema_version")
        self.version = version
        if any(type(key) is not str for key in snapshot):
            return self.corrupt("non_string_key")
        if not owned:
            try:
                snapshot = _json_copy(snapshot, 0, set())
            except _NonJsonError as exc:
                return self.corrupt(exc.reason)
        if family.kind_key is not None:
            kind = snapshot.get(family.kind_key)
            if type(kind) is not str or kind != family.kind:
                return self.corrupt("kind_mismatch")
        if family.integrity_key is not None:
            if family.integrity_key in snapshot:
                claimed = snapshot[family.integrity_key]
                if type(claimed) is not str or not _DIGEST_SHAPE.fullmatch(claimed):
                    return self.corrupt("integrity_malformed")
                if claimed != canonical_digest(snapshot, exclude=family.integrity_key):
                    return self.corrupt("integrity_mismatch")
            elif version not in family.legacy_checksum_exempt_versions:
                return self.corrupt("integrity_missing")
        record = MappingProxyType(snapshot)
        current = family.current_version
        minimum: int = family.min_readable_version  # type: ignore[assignment]
        abandon = SchemaClassification.LEGACY_ABANDONABLE
        if version > current:
            if version - current > family.forward_readable:
                return self.result(abandon, "newer_than_reader", record=record)
            body = self._validate(snapshot, family.versions[current])
            if isinstance(body, str):
                return self.corrupt(body)
            return self.result(SchemaClassification.LEGACY_COMPATIBLE, "forward_compatible", record=record, body=body)
        if version not in family.versions:
            if version < minimum:
                return self.result(abandon, "older_than_supported", record=record)
            return self.corrupt("unknown_version")
        body = self._validate(snapshot, family.versions[version])
        if isinstance(body, str):
            return self.corrupt(body)
        if version == current:
            return self.result(SchemaClassification.CURRENT, "current", record=record, body=body)
        if version >= minimum:
            return self.result(SchemaClassification.LEGACY_COMPATIBLE, "backward_compatible", record=record, body=body)
        return self.result(abandon, "older_than_supported", record=record)

    @staticmethod
    def _validate(snapshot: dict[str, Any], spec: VersionSpec) -> Mapping[str, Any] | str:
        """Read-only body view, or the failure reason."""
        if spec.envelope_key is None:
            source = snapshot
        else:
            if spec.envelope_key not in snapshot:
                return f"envelope_missing:{spec.envelope_key}"
            envelope = snapshot[spec.envelope_key]
            if not isinstance(envelope, Mapping):
                return f"envelope_mistyped:{spec.envelope_key}"
            source = dict(envelope)
            if any(type(key) is not str for key in source):
                return "non_string_key"
        for name, expected in spec.required.items():
            if name not in source:
                return f"missing_field:{name}"
            if not _matches(source[name], expected):
                return f"mistyped_field:{name}"
        return MappingProxyType(source)


def read_record(
    raw: bytes | bytearray | str | Mapping[str, Any],
    family: SchemaFamily,
    *,
    max_bytes: int = DEFAULT_MAX_BYTES,
) -> SchemaReadResult:
    """Classify one durable record. Total: never raises for any input.

    ``max_bytes`` caps the UTF-8 size of ``bytes``/``bytearray`` and ``str``
    input identically. Mapping input is deep-copied and must hold only JSON
    values; the result never aliases the caller's containers.
    """
    if not isinstance(family, SchemaFamily):
        return SchemaReadResult(SchemaClassification.CORRUPT_TAMPERED, family="", reason="invalid_family")
    reader = _Reader(family)
    try:
        return reader.read(raw, max_bytes)
    except Exception as exc:  # noqa: BLE001 - totality: every failure is a classification
        return reader.corrupt(f"reader_error:{type(exc).__name__}")
