"""Consumer validation manifest, oracle freeze, and offline receipt verification."""

from __future__ import annotations

import hashlib
import json
import os
import stat
import tomllib
from collections.abc import Iterable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path, PureWindowsPath
from typing import Annotated, BinaryIO, Final, Literal, Self, TypeVar

from pydantic import (
    AfterValidator,
    AliasChoices,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    StringConstraints,
    ValidationError,
    model_serializer,
    model_validator,
)

VALIDATION_SCHEMA = "workbay/validation@1"
VALIDATION_RECEIPT_SCHEMA: Final = "workbay/validation-receipt@1"
# Canon v0.27.1 [DATA-14], No dual writes (Designing Data-Intensive Applications, ch. 11).
DEFAULT_VALIDATION_MANIFEST_RELPATH: Final = ".workbay/validation.toml"

ValidationTierKind = Literal["canon_lint", "blackbox_eval", "property", "tla_trace_replay", "lean4_differential"]
ValidationStatus = Literal["pass", "fail", "verifier_blocked", "oracle_tampered"]
OracleIntegrityStatus = Literal["ok", "missing", "tampered"]
WorktreeIssue = Literal["commit_mismatch", "worktree_changed", "worktree_check_failed"]
TierIssue = Literal["invalid_command", "launch_failed", "timeout", "oracle_missing", "oracle_tampered", WorktreeIssue]

CommitSha = Annotated[str, StringConstraints(pattern=r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")]
_Sha256 = Annotated[str, StringConstraints(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")]


def _tuple_from_array(value: object) -> object:
    # TOML and JSON arrays arrive as lists. Preserve strict checking of the items.
    return tuple(value) if isinstance(value, list) else value


_T = TypeVar("_T")
_Array = Annotated[tuple[_T, ...], BeforeValidator(_tuple_from_array)]


def _nonblank(value: str) -> str:
    if not value.strip() or "\x00" in value:
        msg = "expected nonblank text without NUL bytes"
        raise ValueError(msg)
    return value


def _repo_relative_posix(value: str) -> str:
    if (
        "\\" in value
        or "\x00" in value
        or PureWindowsPath(value).drive
        or any(part in ("", ".", "..") for part in value.split("/"))
    ):
        msg = "expected a normalized repo-relative POSIX path"
        raise ValueError(msg)
    return value


_Nonblank = Annotated[str, AfterValidator(_nonblank)]
_RepoRelative = Annotated[str, AfterValidator(_repo_relative_posix)]


class _StrictContract(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class ValidationPolicy(_StrictContract):
    max_review_gates: int = Field(default=1, ge=0)
    require_counterexample_to_hold: bool = True
    freeze_oracles: bool = True


class ValidationTier(_StrictContract):
    name: _Nonblank
    kind: ValidationTierKind
    paths: _Array[_RepoRelative] = Field(min_length=1)
    cmd: _Nonblank
    oracle_files: _Array[_RepoRelative] = ()
    budget_seconds: int = Field(default=120, gt=0)
    sync_commit: CommitSha | None = None


def _unique_tier_names(tiers: tuple[ValidationTier, ...]) -> tuple[ValidationTier, ...]:
    if len({tier.name for tier in tiers}) != len(tiers):
        msg = "validation tier names must be unique"
        raise ValueError(msg)
    return tiers


_Tiers = Annotated[_Array[ValidationTier], AfterValidator(_unique_tier_names)]


class ValidationManifest(_StrictContract):
    schema_version: Literal["workbay/validation@1"] = Field(alias="schema")
    policy: ValidationPolicy = Field(default_factory=ValidationPolicy)
    tiers: _Tiers = Field(validation_alias=AliasChoices("tier", "tiers"), serialization_alias="tier")


def discover_validation_manifest(repo_root: Path) -> Path | None:
    """Find the checkout's regular manifest, refusing symlinks and unsafe paths."""
    root = repo_root.resolve()
    try:
        with _open_repo_file(root, DEFAULT_VALIDATION_MANIFEST_RELPATH):
            return root / DEFAULT_VALIDATION_MANIFEST_RELPATH
    except FileNotFoundError:
        return None


def load_validation_manifest(toml_path: Path, *, repo_root: Path | None = None) -> ValidationManifest:
    """Load the versioned TOML contract, including its RFC-defined ``[[tier]]`` tables."""
    # Reapply the no-follow constraint when reading a discovered path.
    stream = (
        toml_path.open("rb")
        if repo_root is None
        else _open_repo_file(repo_root, toml_path.relative_to(repo_root).as_posix())
    )
    with stream as source:
        return ValidationManifest.model_validate(tomllib.load(source))


def _matches(path: tuple[str, ...], pattern: str) -> bool:
    # Each offset is a prefix length the pattern has matched so far.
    offsets = {0}
    for part in pattern.split("/"):
        if not offsets:
            return False
        if part == "**":
            offsets = set(range(min(offsets), len(path) + 1))
        else:
            offsets = {i + 1 for i in offsets if i < len(path) and fnmatchcase(path[i], part)}
    return len(path) in offsets


def select_triggered_tiers(manifest: ValidationManifest, changed_paths: Iterable[str]) -> tuple[ValidationTier, ...]:
    """Match full POSIX paths in declaration order, with case-sensitive ``**`` recursion."""
    paths = tuple(tuple(_repo_relative_posix(path).split("/")) for path in changed_paths)
    return tuple(tier for tier in manifest.tiers if any(_matches(path, glob) for glob in tier.paths for path in paths))


def _canonical_sha256(payload: object) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")
    return hashlib.sha256(encoded).hexdigest()


class FrozenOracle(_StrictContract):
    path: _RepoRelative
    sha256: _Sha256


class OracleFreezeManifest(_StrictContract):
    """A dispatch-time pin for the selected tier definitions and their oracle bytes."""

    schema_version: Literal["workbay/oracle-freeze@1"] = Field(default="workbay/oracle-freeze@1", alias="schema")
    tiers: _Tiers
    files: _Array[FrozenOracle]

    @model_validator(mode="after")
    def _covers_declared_files(self) -> Self:
        if [oracle.path for oracle in self.files] != _oracle_paths(self.tiers):
            msg = "freeze must list every declared oracle path once, in sorted order"
            raise ValueError(msg)
        return self

    @property
    def sha256(self) -> str:
        return _canonical_sha256(self.model_dump(mode="json", by_alias=True))


def _oracle_paths(tiers: Iterable[ValidationTier]) -> list[str]:
    return sorted({path for tier in tiers for path in tier.oracle_files})


@contextmanager
def _open_repo_file(repo_root: Path, path: str) -> Iterator[BinaryIO]:
    # Resolve each component relative to an open directory. O_NOFOLLOW closes
    # the symlink swap window and O_NONBLOCK keeps a substituted FIFO from hanging.
    parts = _repo_relative_posix(path).split("/")
    with ExitStack() as stack:
        directory_flags = os.O_RDONLY | os.O_DIRECTORY
        directory = os.open(repo_root, directory_flags)
        stack.callback(os.close, directory)
        for part in parts[:-1]:
            directory = os.open(part, directory_flags | os.O_NOFOLLOW, dir_fd=directory)
            stack.callback(os.close, directory)
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        descriptor = os.open(parts[-1], flags, dir_fd=directory)
        stack.callback(os.close, descriptor)
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            msg = f"expected a regular repo file: {path}"
            raise OSError(msg)
        with os.fdopen(descriptor, "rb", closefd=False) as source:
            yield source


def _oracle_digest(repo_root: Path, path: str) -> str:
    with _open_repo_file(repo_root, path) as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def compute_oracle_freeze(repo_root: Path, tiers: Iterable[ValidationTier]) -> OracleFreezeManifest:
    """Pin regular repo files. Any absent, unsafe, or unreadable oracle aborts the freeze."""
    selected = _unique_tier_names(tuple(tiers))
    files = tuple(FrozenOracle(path=path, sha256=_oracle_digest(repo_root, path)) for path in _oracle_paths(selected))
    return OracleFreezeManifest(tiers=selected, files=files)


@dataclass(frozen=True)
class OracleIntegrityResult:
    tampered_paths: tuple[str, ...] = ()
    missing_paths: tuple[str, ...] = ()

    @property
    def status(self) -> OracleIntegrityStatus:
        if self.tampered_paths:
            return "tampered"
        return "missing" if self.missing_paths else "ok"


def verify_oracle_integrity(repo_root: Path, freeze: OracleFreezeManifest) -> OracleIntegrityResult:
    tampered = []
    missing = []
    for oracle in freeze.files:
        try:
            if _oracle_digest(repo_root, oracle.path) != oracle.sha256:
                tampered.append(oracle.path)
        except FileNotFoundError:
            missing.append(oracle.path)
        except OSError:
            # A replaced file or one that cannot be verified is unsafe to use.
            tampered.append(oracle.path)
    return OracleIntegrityResult(tuple(tampered), tuple(missing))


class ValidationTierResult(_StrictContract):
    name: _Nonblank
    exit_code: int | None = None
    issue: TierIssue | None = None

    @model_validator(mode="after")
    def _one_outcome(self) -> Self:
        if (self.exit_code is None) == (self.issue is None):
            msg = "a tier result needs exactly one exit code or issue"
            raise ValueError(msg)
        return self

    @property
    def status(self) -> ValidationStatus:
        if self.issue in ("oracle_missing", "oracle_tampered"):
            return "oracle_tampered"
        if self.exit_code == 0:
            return "pass"
        if self.exit_code == 1:
            return "fail"
        return "verifier_blocked"


def _overall_status(
    results: tuple[ValidationTierResult, ...], worktree_issue: WorktreeIssue | None
) -> ValidationStatus:
    if worktree_issue is not None:
        return "verifier_blocked"
    statuses = {result.status for result in results}
    if "oracle_tampered" in statuses:
        return "oracle_tampered"
    if "verifier_blocked" in statuses:
        return "verifier_blocked"
    return "fail" if "fail" in statuses else "pass"


def _covers_frozen_tiers(freeze: OracleFreezeManifest, results: tuple[ValidationTierResult, ...]) -> bool:
    return tuple(result.name for result in results) == tuple(tier.name for tier in freeze.tiers)


class ValidationReceipt(_StrictContract):
    schema_version: Literal["workbay/validation-receipt@1"] = Field(default=VALIDATION_RECEIPT_SCHEMA, alias="schema")
    commit_sha: CommitSha
    oracle_freeze_sha256: _Sha256
    oracle_freeze: OracleFreezeManifest
    tier_results: _Array[ValidationTierResult]
    overall_status: ValidationStatus
    receipt_sha256: _Sha256
    worktree_issue: WorktreeIssue | None = None

    @model_validator(mode="after")
    def _worktree_issue_requires_empty_freeze(self) -> Self:
        if self.worktree_issue is not None and self.oracle_freeze.tiers:
            raise ValueError("worktree_issue_requires_empty_freeze")
        return self

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler):
        payload: dict[str, object] = handler(self)
        # Keep existing receipts byte-compatible when the new field is unused.
        if self.worktree_issue is None:
            payload.pop("worktree_issue", None)
        return payload

    @classmethod
    def from_results(
        cls,
        *,
        commit_sha: str,
        freeze: OracleFreezeManifest,
        tier_results: tuple[ValidationTierResult, ...],
        worktree_issue: WorktreeIssue | None = None,
    ) -> Self:
        if not _covers_frozen_tiers(freeze, tier_results):
            msg = "receipt needs one outcome for each frozen tier, in execution order"
            raise ValueError(msg)
        payload: dict[str, object] = {
            "schema": VALIDATION_RECEIPT_SCHEMA,
            "commit_sha": commit_sha,
            "oracle_freeze_sha256": freeze.sha256,
            "oracle_freeze": freeze.model_dump(mode="json", by_alias=True),
            "tier_results": [result.model_dump(mode="json") for result in tier_results],
            "overall_status": _overall_status(tier_results, worktree_issue),
        }
        if worktree_issue is not None:
            payload["worktree_issue"] = worktree_issue
        return cls.model_validate({**payload, "receipt_sha256": _canonical_sha256(payload)})


ReceiptRefusal = Literal[
    "invalid_receipt",
    "unsupported_schema",
    "commit_mismatch",
    "freeze_mismatch",
    "receipt_digest_mismatch",
    "tier_coverage_mismatch",
    "overall_status_mismatch",
]


@dataclass(frozen=True)
class ReceiptVerificationResult:
    overall_status: ValidationStatus | None = None
    refusal_reason: ReceiptRefusal | None = None

    @property
    def ok(self) -> bool:
        """A valid receipt may report failure or a blocked verifier."""
        return self.refusal_reason is None


def verify_validation_receipt(
    receipt_dict: object, expected_commit_sha: str, expected_freeze_sha256: str
) -> ReceiptVerificationResult:
    """Check a wire receipt using trusted dispatch pins and no database or checkout.

    The hash protects the payload against changes. The freeze preimage binds
    the complete tier set to an external digest. Command execution itself
    relies on receipt custody from the runner.
    """
    if not isinstance(receipt_dict, dict) or "schema" not in receipt_dict:
        return ReceiptVerificationResult(refusal_reason="invalid_receipt")
    if receipt_dict["schema"] != VALIDATION_RECEIPT_SCHEMA:
        return ReceiptVerificationResult(refusal_reason="unsupported_schema")
    try:
        receipt = ValidationReceipt.model_validate(receipt_dict)
        digest = _canonical_sha256({key: value for key, value in receipt_dict.items() if key != "receipt_sha256"})
        freeze_digest = receipt.oracle_freeze.sha256
    except (ValidationError, TypeError, ValueError):
        return ReceiptVerificationResult(refusal_reason="invalid_receipt")
    if receipt.commit_sha != expected_commit_sha:
        return ReceiptVerificationResult(refusal_reason="commit_mismatch")
    if receipt.oracle_freeze_sha256 != expected_freeze_sha256 or freeze_digest != expected_freeze_sha256:
        return ReceiptVerificationResult(refusal_reason="freeze_mismatch")
    if digest != receipt.receipt_sha256:
        return ReceiptVerificationResult(refusal_reason="receipt_digest_mismatch")
    if not _covers_frozen_tiers(receipt.oracle_freeze, receipt.tier_results):
        return ReceiptVerificationResult(refusal_reason="tier_coverage_mismatch")
    status = _overall_status(receipt.tier_results, receipt.worktree_issue)
    if receipt.overall_status != status:
        return ReceiptVerificationResult(refusal_reason="overall_status_mismatch")
    return ReceiptVerificationResult(overall_status=status)
