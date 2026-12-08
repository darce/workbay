"""Repo-owned threat-model registry, semantic weakening diff, and approval binding.

Pure and deterministic: no database, network, or subprocess access. Callers
supply registry bytes (or a working tree), tracked paths, and git tree entries.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import unicodedata
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import MappingProxyType
from typing import Annotated, Final, Literal, Self

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, TypeAdapter, model_validator

from .validation_contract import (
    CommitSha,
    _Array,
    _matches,
    _Nonblank,
    _open_repo_file,
    _repo_relative_posix,
    _RepoRelative,
    _Sha256,
)

THREAT_MODEL_SCHEMA: Final[str] = "workbay/threat-model-registry@1"
THREAT_MODEL_APPROVAL_SCHEMA: Final[str] = "workbay/threat-model-approval@1"
# Canon v0.31.1 [DATA-14] No dual writes (Designing Data-Intensive Applications, ch. 11):
# one registry location; the fallback is honoured only when the primary is truly absent.
DEFAULT_THREAT_MODEL_REGISTRY_PATH: Final[str] = "config/threat-models/threat_model_registry.yaml"
_FALLBACK_REGISTRY_PATH: Final[str] = ".workbay/threat_model_registry.yaml"
# Both registry locations may be listed as authority paths although at most one is tracked.
_RESERVED_REGISTRY_PATHS: Final[frozenset[str]] = frozenset(
    {DEFAULT_THREAT_MODEL_REGISTRY_PATH, _FALLBACK_REGISTRY_PATH}
)
# Canon v0.31.1 [RES-05] Unbounded result set (Release It!, ch. 4).
_MAX_REGISTRY_BYTES: Final[int] = 1_048_576
_MAX_APPROVAL_BYTES: Final[int] = 65_536
_MAX_PACKET_BYTES: Final[int] = 2_048
MAX_APPROVAL_TTL_DAYS: Final[int] = 30

DeploymentPreset = Literal["single_user_local_workstation", "shared_single_tenant_vm"]
ThreatClass = Literal[
    "same_uid_compromise",
    "kernel_or_root_compromise",
    "in_process_gil_micro_bounds",
    "cross_workspace_data_leak",
    "loopback_csrf_or_dns_rebinding",
    "symlink_or_toctou_outside_tcb",
    "untrusted_code_execution",
    "credential_leak_or_secret_exposure",
    "unbounded_blocking_io",
    "unbounded_resource_consumption",
    "audit_log_or_receipt_forgery",
]
# Named so it is not mistaken for a hand-rolled state machine by audit-state-machines.
AuditOutcome = Literal["pass", "fail", "bootstrap"]
# Canon v0.31.1 [FM-04] Structured output is a contract (AI Engineering): closed approval reasons.
ApprovalDecisionReason = Literal[
    "approved",
    "approval_already_consumed",
    "approval_not_yet_valid",
    "approval_expired",
    "approval_repo_mismatch",
    "approval_branch_mismatch",
    "approval_integration_tip_mismatch",
    "approval_base_registry_mismatch",
    "approval_candidate_registry_mismatch",
    "approval_governance_diff_mismatch",
    "approval_decision_missing",
    "approval_context_missing",
]
LoadedRegistry = tuple[str, "ThreatModelRegistry", str]

_ABSENT: Final[str] = "-"


def _git_token(value: str) -> str:
    # Keeps the NUL/newline-framed governance digest injective.
    if not value or value == _ABSENT or any(char.isspace() or not char.isprintable() for char in value):
        msg = "expected a git tree token without whitespace or control characters"
        raise ValueError(msg)
    return value


_GitToken = Annotated[str, AfterValidator(_git_token)]


class _StrictModel(BaseModel):
    # Canon v0.31.1 [SECD-05] Fail-safe defaults (Security Engineering).
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class PresetProfile(_StrictModel):
    preset: DeploymentPreset
    assurance_rank: int = Field(ge=1)
    default_in_scope_threats: frozenset[ThreatClass]
    default_out_of_scope_threats: frozenset[ThreatClass]
    non_waivable_threats: frozenset[ThreatClass]


# Canon v0.31.1 [REF-12] YAGNI (Refactoring, ch. 3): exactly the two normative v1 presets.
PRESET_PROFILES: Final[Mapping[DeploymentPreset, PresetProfile]] = MappingProxyType(
    {
        "single_user_local_workstation": PresetProfile(
            preset="single_user_local_workstation",
            assurance_rank=1,
            default_in_scope_threats=frozenset(
                {
                    "cross_workspace_data_leak",
                    "loopback_csrf_or_dns_rebinding",
                    "symlink_or_toctou_outside_tcb",
                    "untrusted_code_execution",
                    "credential_leak_or_secret_exposure",
                    "unbounded_blocking_io",
                }
            ),
            default_out_of_scope_threats=frozenset({"same_uid_compromise", "kernel_or_root_compromise"}),
            non_waivable_threats=frozenset({"credential_leak_or_secret_exposure", "untrusted_code_execution"}),
        ),
        "shared_single_tenant_vm": PresetProfile(
            preset="shared_single_tenant_vm",
            assurance_rank=2,
            default_in_scope_threats=frozenset(
                {
                    "symlink_or_toctou_outside_tcb",
                    "untrusted_code_execution",
                    "credential_leak_or_secret_exposure",
                    "unbounded_resource_consumption",
                    "audit_log_or_receipt_forgery",
                    "unbounded_blocking_io",
                }
            ),
            default_out_of_scope_threats=frozenset({"kernel_or_root_compromise"}),
            non_waivable_threats=frozenset({"credential_leak_or_secret_exposure", "untrusted_code_execution"}),
        ),
    }
)


class TrustBoundary(_StrictModel):
    id: _Nonblank
    untrusted_side: _Nonblank
    trusted_side: _Nonblank
    enforcement_mechanism: _Nonblank


class OutOfScopeThreat(_StrictModel):
    threat_class: ThreatClass
    rationale: _Nonblank


class SurfaceThreatModel(_StrictModel):
    """One declared protection model. Canon v0.31.1 [SECD-01] State the protection model first."""

    id: _Nonblank
    preset: DeploymentPreset
    authority_paths: _Array[_RepoRelative] = Field(min_length=1)
    protection_policy: _Nonblank
    trusted_computing_base: _Array[_Nonblank] = Field(min_length=1)
    assets: _Array[_Nonblank] = Field(min_length=1)
    trust_boundaries: _Array[TrustBoundary] = ()
    in_scope_threats: _Array[ThreatClass] = ()
    out_of_scope_threats: _Array[OutOfScopeThreat] = ()

    @model_validator(mode="after")
    def _check_threat_sets(self) -> Self:
        if len({boundary.id for boundary in self.trust_boundaries}) != len(self.trust_boundaries):
            msg = "trust boundary IDs must be unique within a surface"
            raise ValueError(msg)
        if len(set(self.in_scope_threats)) != len(self.in_scope_threats):
            msg = "in_scope_threats must not repeat a threat class"
            raise ValueError(msg)
        surface_out = _surface_out(self)
        if len(surface_out) != len(self.out_of_scope_threats):
            msg = "out_of_scope_threats must not repeat a threat class"
            raise ValueError(msg)
        if overlap := frozenset(self.in_scope_threats) & surface_out:
            msg = f"threat classes cannot be both in and out of scope: {sorted(overlap)}"
            raise ValueError(msg)
        if waived := surface_out & PRESET_PROFILES[self.preset].non_waivable_threats:
            msg = f"preset {self.preset} cannot waive non-waivable threats: {sorted(waived)}"
            raise ValueError(msg)
        return self

    @property
    def effective_in_scope(self) -> frozenset[ThreatClass]:
        profile = PRESET_PROFILES[self.preset]
        return (profile.default_in_scope_threats | frozenset(self.in_scope_threats)) - _surface_out(self)

    @property
    def effective_out_of_scope(self) -> frozenset[ThreatClass]:
        profile = PRESET_PROFILES[self.preset]
        return (profile.default_out_of_scope_threats - frozenset(self.in_scope_threats)) | _surface_out(self)


def _surface_out(surface: SurfaceThreatModel) -> frozenset[ThreatClass]:
    return frozenset(item.threat_class for item in surface.out_of_scope_threats)


class ThreatModelRegistry(_StrictModel):
    schema_id: Literal["workbay/threat-model-registry@1"] = Field(alias="schema")
    surfaces: _Array[SurfaceThreatModel] = Field(min_length=1)
    exempt_paths: _Array[_RepoRelative] = ()

    @model_validator(mode="after")
    def _check_unique_ids(self) -> Self:
        if len({surface.id for surface in self.surfaces}) != len(self.surfaces):
            msg = "threat-model surface IDs must be unique"
            raise ValueError(msg)
        return self


# --- Strict JSON-subset YAML loaders ------------------------------------------------


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            msg = f"duplicate JSON key: {key!r}"
            raise ValueError(msg)
        result[key] = value
    return result


def _reject_json_constant(token: str) -> object:
    msg = f"non-finite JSON number is not allowed: {token}"
    raise ValueError(msg)


def _strict_json_object(raw: object, limit: int, label: str) -> dict[str, object]:
    """Canon v0.31.1 [SEC-01] Validate at every trust boundary (LLM Security Playbook, ch. 3)."""
    if not isinstance(raw, bytes):
        msg = f"{label} must be bytes"
        raise ValueError(msg)  # noqa: TRY004 -- the contract reports every refusal as ValueError
    if len(raw) > limit:
        msg = f"{label} exceeds {limit} bytes"
        raise ValueError(msg)
    try:
        payload = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_json_constant,
        )
    except RecursionError as exc:
        msg = f"{label} nests too deeply"
        raise ValueError(msg) from exc
    if not isinstance(payload, dict):
        msg = f"{label} root must be a JSON object"
        raise ValueError(msg)  # noqa: TRY004 -- untrusted document shape, not a caller type error
    return payload


def parse_threat_model_registry_bytes(raw: bytes) -> tuple[ThreatModelRegistry, str]:
    """Validate registry bytes and return the registry with the SHA-256 of the raw bytes."""
    payload = _strict_json_object(raw, _MAX_REGISTRY_BYTES, "threat-model registry")
    digest = hashlib.sha256(raw).hexdigest()
    return ThreatModelRegistry.model_validate(payload), digest


def _entry_present(root: Path, rel_path: str) -> bool:
    """Report whether anything occupies ``rel_path`` without following symlinks.

    A symlink at any component counts as present so it is refused rather than
    treated as an absent primary that falls back.
    """
    parts = rel_path.split("/")
    current = root
    for index, part in enumerate(parts):
        current = current / part
        try:
            mode = os.lstat(current).st_mode
        except FileNotFoundError:
            return False
        except OSError as exc:
            msg = f"cannot inspect threat-model registry path {rel_path}: {exc}"
            raise ValueError(msg) from exc
        if index == len(parts) - 1 or stat.S_ISLNK(mode):
            return True
        if not stat.S_ISDIR(mode):
            return False
    return True


def _read_registry(root: Path, rel_path: str) -> LoadedRegistry:
    # Canon v0.31.1 [SECD-03] Check every access at the reference monitor (Security Engineering).
    try:
        with _open_repo_file(root, rel_path) as stream:
            raw = stream.read(_MAX_REGISTRY_BYTES + 1)
    except OSError as exc:
        msg = f"refusing unsafe or unreadable threat-model registry {rel_path}: {exc}"
        raise ValueError(msg) from exc
    if len(raw) > _MAX_REGISTRY_BYTES:
        msg = f"threat-model registry {rel_path} exceeds {_MAX_REGISTRY_BYTES} bytes"
        raise ValueError(msg)
    registry, digest = parse_threat_model_registry_bytes(raw)
    return rel_path, registry, digest


def load_threat_model_registry(repo_root: str | Path, registry_path: str | Path | None = None) -> LoadedRegistry | None:
    """Load the working-tree registry as ``(relative_path, registry, raw_sha256)``.

    Returns ``None`` only when neither default location exists. Both existing,
    symlinks, FIFOs, oversize files, and invalid content raise ``ValueError``.
    """
    root = Path(repo_root).resolve()
    if registry_path is not None:
        candidate = Path(registry_path)
        if candidate.is_absolute():
            try:
                candidate = candidate.relative_to(root)
            except ValueError as exc:
                msg = f"threat-model registry path is outside the repository: {registry_path}"
                raise ValueError(msg) from exc
        return _read_registry(root, _repo_relative_posix(candidate.as_posix()))
    present = [
        path for path in (DEFAULT_THREAT_MODEL_REGISTRY_PATH, _FALLBACK_REGISTRY_PATH) if _entry_present(root, path)
    ]
    if len(present) > 1:
        msg = f"both {DEFAULT_THREAT_MODEL_REGISTRY_PATH} and {_FALLBACK_REGISTRY_PATH} exist; keep exactly one"
        raise ValueError(msg)
    return _read_registry(root, present[0]) if present else None


# --- Effective per-path policy ------------------------------------------------------


class EffectivePathPolicy(_StrictModel):
    path: _RepoRelative
    covered: bool
    exempt: bool
    surface_ids: tuple[str, ...]
    max_assurance_rank: int = Field(ge=0)
    effective_in_scope: frozenset[ThreatClass]
    effective_out_of_scope: frozenset[ThreatClass]
    tcb_entries: tuple[str, ...]
    boundary_ids: tuple[str, ...]


def _surface_matches(surface: SurfaceThreatModel, parts: tuple[str, ...]) -> bool:
    return any(_matches(parts, pattern) for pattern in surface.authority_paths)


def _merge_scopes(surfaces: Iterable[SurfaceThreatModel]) -> tuple[frozenset[ThreatClass], frozenset[ThreatClass]]:
    """Strictest wins: in scope anywhere beats out of scope; out of scope needs unanimity."""
    matched = tuple(surfaces)
    if not matched:
        return frozenset(), frozenset()
    in_scope = frozenset().union(*(surface.effective_in_scope for surface in matched))
    out_of_scope = frozenset.intersection(*(surface.effective_out_of_scope for surface in matched))
    return in_scope, out_of_scope - in_scope


def effective_policy_for_path(registry: ThreatModelRegistry, path: str) -> EffectivePathPolicy:
    rel = _repo_relative_posix(path)
    parts = tuple(rel.split("/"))
    matched = tuple(sorted((s for s in registry.surfaces if _surface_matches(s, parts)), key=lambda s: s.id))
    in_scope, out_of_scope = _merge_scopes(matched)
    return EffectivePathPolicy(
        path=rel,
        covered=bool(matched),
        exempt=any(_matches(parts, pattern) for pattern in registry.exempt_paths),
        surface_ids=tuple(surface.id for surface in matched),
        max_assurance_rank=max((PRESET_PROFILES[s.preset].assurance_rank for s in matched), default=0),
        effective_in_scope=in_scope,
        effective_out_of_scope=out_of_scope,
        tcb_entries=tuple(sorted({entry for s in matched for entry in s.trusted_computing_base})),
        boundary_ids=tuple(sorted({boundary.id for s in matched for boundary in s.trust_boundaries})),
    )


class ResolvedSurfaceScope(_StrictModel):
    registry_path: _RepoRelative
    registry_sha256: _Sha256 | None = None
    matched_paths: tuple[_RepoRelative, ...]
    surfaces: tuple[SurfaceThreatModel, ...]
    surface_ids: tuple[str, ...]
    effective_in_scope: frozenset[ThreatClass]
    effective_out_of_scope: frozenset[ThreatClass]


def resolve_surfaces_for_paths(
    registry: ThreatModelRegistry,
    paths: Iterable[str],
    *,
    registry_path: str = DEFAULT_THREAT_MODEL_REGISTRY_PATH,
    registry_sha256: str | None = None,
) -> ResolvedSurfaceScope:
    normalized = sorted({_repo_relative_posix(path) for path in paths})
    surfaces = tuple(sorted(registry.surfaces, key=lambda surface: surface.id))
    matched_paths: list[str] = []
    matched_ids: set[str] = set()
    for path in normalized:
        parts = tuple(path.split("/"))
        hits = {surface.id for surface in surfaces if _surface_matches(surface, parts)}
        if hits:
            matched_paths.append(path)
            matched_ids |= hits
    matched = tuple(surface for surface in surfaces if surface.id in matched_ids)
    in_scope, out_of_scope = _merge_scopes(matched)
    return ResolvedSurfaceScope(
        registry_path=registry_path,
        registry_sha256=registry_sha256,
        matched_paths=tuple(matched_paths),
        surfaces=matched,
        surface_ids=tuple(surface.id for surface in matched),
        effective_in_scope=in_scope,
        effective_out_of_scope=out_of_scope,
    )


# --- Governance tree digest ---------------------------------------------------------


class GovernanceTreeEntry(_StrictModel):
    """One ``git ls-tree`` row: mode (e.g. ``100755``), object type, and object id."""

    mode: _GitToken
    object_type: _GitToken
    oid: _GitToken


GovernanceEntries = Mapping[str, GovernanceTreeEntry | tuple[str, str, str]]


def governance_ancestor_prefixes(authority_paths: Iterable[str]) -> tuple[str, ...]:
    """Every concrete parent directory of each pattern, stopping at the first glob component."""
    prefixes: set[str] = set()
    for pattern in authority_paths:
        parts = _repo_relative_posix(pattern).split("/")
        for depth in range(1, len(parts)):
            if any(char in parts[depth - 1] for char in "*?["):
                break
            prefixes.add("/".join(parts[:depth]))
    return tuple(sorted(prefixes))


def _governance_entry(value: GovernanceTreeEntry | tuple[str, str, str]) -> GovernanceTreeEntry:
    if isinstance(value, GovernanceTreeEntry):
        return value
    if not isinstance(value, tuple):
        msg = "governance entries must be GovernanceTreeEntry or (mode, object_type, oid)"
        raise TypeError(msg)
    if len(value) != 3:
        msg = "governance entries must be GovernanceTreeEntry or (mode, object_type, oid)"
        raise ValueError(msg)
    mode, object_type, oid = value
    return GovernanceTreeEntry(mode=mode, object_type=object_type, oid=oid)


def _normalized_entries(entries: GovernanceEntries) -> dict[str, tuple[str, str, str]]:
    normalized = {}
    for path, value in entries.items():
        entry = _governance_entry(value)
        normalized[_repo_relative_posix(path)] = (entry.mode, entry.object_type, entry.oid)
    return normalized


def _governance_changes(base_entries: GovernanceEntries, merged_entries: GovernanceEntries) -> list[bytes]:
    base = _normalized_entries(base_entries)
    merged = _normalized_entries(merged_entries)
    absent = (_ABSENT, _ABSENT, _ABSENT)
    lines = []
    for path in sorted(base.keys() | merged.keys()):
        before, after = base.get(path, absent), merged.get(path, absent)
        if before != after:
            lines.append("\0".join((path, *before, *after)).encode("utf-8") + b"\n")
    return lines


def compute_governance_diff_sha256(base_entries: GovernanceEntries, merged_entries: GovernanceEntries) -> str | None:
    """SHA-256 over sorted ``path\\0mode\\0type\\0oid\\0mode\\0type\\0oid\\n`` lines that differ.

    Returns ``None`` when no governed or ancestor entry changed mode, type, or object id.
    """
    lines = _governance_changes(base_entries, merged_entries)
    return hashlib.sha256(b"".join(lines)).hexdigest() if lines else None


# --- Semantic weakening findings ----------------------------------------------------


class _PathFinding(_StrictModel):
    path: _RepoRelative


class RegistryPathChanged(_StrictModel):
    kind: Literal["registry_path_changed"] = "registry_path_changed"
    base_registry_path: str | None
    candidate_registry_path: str | None


class PathCoverageDropped(_PathFinding):
    kind: Literal["path_coverage_dropped"] = "path_coverage_dropped"
    base_surface_ids: tuple[str, ...]


class ExemptPathsWidened(_PathFinding):
    kind: Literal["exempt_paths_widened"] = "exempt_paths_widened"


class PresetDowngraded(_PathFinding):
    kind: Literal["preset_downgraded"] = "preset_downgraded"
    base_assurance_rank: int
    candidate_assurance_rank: int


class InScopeThreatRemoved(_PathFinding):
    kind: Literal["in_scope_threat_removed"] = "in_scope_threat_removed"
    threat_classes: tuple[ThreatClass, ...]


class OutOfScopeThreatAdded(_PathFinding):
    kind: Literal["out_of_scope_threat_added"] = "out_of_scope_threat_added"
    threat_classes: tuple[ThreatClass, ...]


class TrustBoundaryRemoved(_PathFinding):
    kind: Literal["trust_boundary_removed"] = "trust_boundary_removed"
    boundary_ids: tuple[str, ...]


class TcbExpanded(_PathFinding):
    kind: Literal["tcb_expanded"] = "tcb_expanded"
    tcb_entries: tuple[str, ...]


class UnmatchedAuthorityPattern(_StrictModel):
    kind: Literal["unmatched_authority_pattern"] = "unmatched_authority_pattern"
    surface_id: str
    pattern: str


class GovernanceTcbModified(_StrictModel):
    kind: Literal["governance_tcb_modified"] = "governance_tcb_modified"
    governance_diff_sha256: _Sha256
    changed_paths: tuple[str, ...]


# Canon v0.31.1 [FM-04] Structured output is a contract (AI Engineering).
ThreatModelAuditFinding = Annotated[
    RegistryPathChanged
    | PathCoverageDropped
    | ExemptPathsWidened
    | PresetDowngraded
    | InScopeThreatRemoved
    | OutOfScopeThreatAdded
    | TrustBoundaryRemoved
    | TcbExpanded
    | UnmatchedAuthorityPattern
    | GovernanceTcbModified,
    Field(discriminator="kind"),
]


def _normalized_paths(paths: Iterable[str]) -> tuple[str, ...]:
    return tuple(sorted({_repo_relative_posix(path) for path in paths}))


def _require_tracked_paths(paths: tuple[str, ...], label: str) -> None:
    # Canon v0.31.1 [SECD-05] Fail-safe defaults: a repo carrying a registry cannot track zero files,
    # so an empty path set is a probe fault, never a vacuous pass.
    if not paths:
        msg = f"{label} must not be empty when a threat-model registry is present"
        raise ValueError(msg)


def _pattern_hits(pattern: str, paths: tuple[str, ...]) -> bool:
    return any(_matches(tuple(path.split("/")), pattern) for path in paths)


def _unmatched_patterns(registry: ThreatModelRegistry, paths: tuple[str, ...]) -> list[UnmatchedAuthorityPattern]:
    """Authority patterns (other than the reserved registry paths) matching no tracked path."""
    return [
        UnmatchedAuthorityPattern(surface_id=surface.id, pattern=pattern)
        for surface in sorted(registry.surfaces, key=lambda item: item.id)
        for pattern in surface.authority_paths
        if pattern not in _RESERVED_REGISTRY_PATHS and not _pattern_hits(pattern, paths)
    ]


def _newly_unmatched_patterns(
    base_registry: ThreatModelRegistry,
    candidate_registry: ThreatModelRegistry,
    base_paths: tuple[str, ...],
    merged_paths: tuple[str, ...],
) -> list[UnmatchedAuthorityPattern]:
    """Candidate patterns matching nothing in the merge result that this change made unmatched.

    Canon v0.31.1 [SECD-01] State the protection model first (Security Engineering): a pattern is
    attributed to the change when it is new, or when it matched a base path that the change removed
    or moved. A defect already present at base is left to the release audit.
    """
    base_patterns = frozenset(pattern for surface in base_registry.surfaces for pattern in surface.authority_paths)
    return [
        finding
        for finding in _unmatched_patterns(candidate_registry, merged_paths)
        if finding.pattern not in base_patterns or _pattern_hits(finding.pattern, base_paths)
    ]


def _path_findings(base: EffectivePathPolicy, cand: EffectivePathPolicy) -> list[ThreatModelAuditFinding]:
    path = base.path
    findings: list[ThreatModelAuditFinding] = []
    if base.covered and not cand.covered:
        findings.append(PathCoverageDropped(path=path, base_surface_ids=base.surface_ids))
    if not base.exempt and cand.exempt:
        findings.append(ExemptPathsWidened(path=path))
    if not (base.covered and cand.covered):
        return findings
    if cand.max_assurance_rank < base.max_assurance_rank:
        findings.append(
            PresetDowngraded(
                path=path,
                base_assurance_rank=base.max_assurance_rank,
                candidate_assurance_rank=cand.max_assurance_rank,
            )
        )
    if removed := base.effective_in_scope - cand.effective_in_scope:
        findings.append(InScopeThreatRemoved(path=path, threat_classes=tuple(sorted(removed))))
    if added := cand.effective_out_of_scope - base.effective_out_of_scope:
        findings.append(OutOfScopeThreatAdded(path=path, threat_classes=tuple(sorted(added))))
    if boundaries := set(base.boundary_ids) - set(cand.boundary_ids):
        findings.append(TrustBoundaryRemoved(path=path, boundary_ids=tuple(sorted(boundaries))))
    if tcb := set(cand.tcb_entries) - set(base.tcb_entries):
        findings.append(TcbExpanded(path=path, tcb_entries=tuple(sorted(tcb))))
    return findings


def _governance_finding(
    base_entries: GovernanceEntries | None, merged_entries: GovernanceEntries | None
) -> GovernanceTcbModified | None:
    if base_entries is None and merged_entries is None:
        return None
    base_entries = base_entries or {}
    merged_entries = merged_entries or {}
    digest = compute_governance_diff_sha256(base_entries, merged_entries)
    if digest is None:
        return None
    base, merged = _normalized_entries(base_entries), _normalized_entries(merged_entries)
    changed = tuple(sorted(path for path in base.keys() | merged.keys() if base.get(path) != merged.get(path)))
    return GovernanceTcbModified(governance_diff_sha256=digest, changed_paths=changed)


def diff_threat_model_registries(
    base_registry: ThreatModelRegistry,
    candidate_registry: ThreatModelRegistry,
    base_tracked_paths: Iterable[str],
    merged_tracked_paths: Iterable[str],
    *,
    base_registry_path: str = DEFAULT_THREAT_MODEL_REGISTRY_PATH,
    candidate_registry_path: str = DEFAULT_THREAT_MODEL_REGISTRY_PATH,
    base_governance_entries: GovernanceEntries | None = None,
    merged_governance_entries: GovernanceEntries | None = None,
) -> tuple[ThreatModelAuditFinding, ...]:
    """Return every per-path weakening from base to candidate; tightening yields ``()``.

    Per-path policy is compared over ``base_tracked_paths | merged_tracked_paths``; authority
    patterns are checked differentially (see ``_newly_unmatched_patterns``). Either path set
    being empty raises ``ValueError``.
    """
    base_paths = _normalized_paths(base_tracked_paths)
    merged_paths = _normalized_paths(merged_tracked_paths)
    _require_tracked_paths(base_paths, "base_tracked_paths")
    _require_tracked_paths(merged_paths, "merged_tracked_paths")
    findings: list[ThreatModelAuditFinding] = []
    if base_registry_path != candidate_registry_path:
        findings.append(
            RegistryPathChanged(base_registry_path=base_registry_path, candidate_registry_path=candidate_registry_path)
        )
    for path in sorted(frozenset(base_paths) | frozenset(merged_paths)):
        findings.extend(
            _path_findings(
                effective_policy_for_path(base_registry, path),
                effective_policy_for_path(candidate_registry, path),
            )
        )
    findings.extend(_newly_unmatched_patterns(base_registry, candidate_registry, base_paths, merged_paths))
    if (governance := _governance_finding(base_governance_entries, merged_governance_entries)) is not None:
        findings.append(governance)
    return tuple(findings)


# --- Approval binding ---------------------------------------------------------------


def _parse_utc(value: str) -> datetime:
    try:
        moment = datetime.fromisoformat(value)
    except ValueError as exc:
        msg = f"expected an ISO-8601 timestamp: {value!r}"
        raise ValueError(msg) from exc
    if moment.tzinfo is None or moment.utcoffset() != timedelta(0):
        msg = f"expected a UTC ISO-8601 timestamp: {value!r}"
        raise ValueError(msg)
    return moment


class ThreatModelApproval(_StrictModel):
    schema_id: Literal["workbay/threat-model-approval@1"] = Field(alias="schema")
    approval_id: _Nonblank
    repo_common_dir_sha256: _Sha256
    subject_branch: _Nonblank
    integration_tip_sha: CommitSha
    base_registry_sha256: _Sha256
    candidate_registry_sha256: _Sha256
    governance_diff_sha256: _Sha256 | None = None
    reason: _Nonblank
    approved_by: _Nonblank
    decision_id: int = Field(ge=1)
    created_at: _Nonblank
    expires_at: _Nonblank

    @model_validator(mode="after")
    def _check_window(self) -> Self:
        created, expires = _parse_utc(self.created_at), _parse_utc(self.expires_at)
        if not created < expires <= created + timedelta(days=MAX_APPROVAL_TTL_DAYS):
            msg = f"approval must expire after creation and within {MAX_APPROVAL_TTL_DAYS} days"
            raise ValueError(msg)
        return self


def parse_threat_model_approval_bytes(raw: bytes) -> ThreatModelApproval:
    return ThreatModelApproval.model_validate(_strict_json_object(raw, _MAX_APPROVAL_BYTES, "threat-model approval"))


def _consumed_set(consumed_ids: Iterable[str]) -> frozenset[str]:
    # Canon v0.31.1 [SECD-05] Fail-safe defaults: a bare string would iterate as characters.
    if isinstance(consumed_ids, (str, bytes)):
        msg = "consumed_ids must be a collection of IDs, not a bare string"
        raise TypeError(msg)
    return frozenset(consumed_ids)


def verify_threat_model_approval(
    approval: ThreatModelApproval,
    *,
    repo_common_dir_sha256: str,
    subject_branch: str,
    integration_tip_sha: str,
    base_registry_sha256: str,
    candidate_registry_sha256: str,
    governance_diff_sha256: str | None,
    consumed_ids: Iterable[str] = (),
    now: datetime | None = None,
    decision_exists: Callable[[int], bool] | None = None,
) -> tuple[bool, ApprovalDecisionReason]:
    """Fail-closed exact binding check; returns ``(True, "approved")`` or ``(False, reason)``."""
    moment = datetime.now(UTC) if now is None else now
    if moment.tzinfo is None or moment.utcoffset() is None:
        msg = "now must be timezone-aware"
        raise ValueError(msg)
    if approval.approval_id in _consumed_set(consumed_ids):
        return False, "approval_already_consumed"
    if moment < _parse_utc(approval.created_at):
        return False, "approval_not_yet_valid"
    if moment >= _parse_utc(approval.expires_at):
        return False, "approval_expired"
    bindings: tuple[tuple[str | None, str | None, ApprovalDecisionReason], ...] = (
        (approval.repo_common_dir_sha256, repo_common_dir_sha256, "approval_repo_mismatch"),
        (approval.subject_branch, subject_branch, "approval_branch_mismatch"),
        (approval.integration_tip_sha, integration_tip_sha, "approval_integration_tip_mismatch"),
        (approval.base_registry_sha256, base_registry_sha256, "approval_base_registry_mismatch"),
        (approval.candidate_registry_sha256, candidate_registry_sha256, "approval_candidate_registry_mismatch"),
        (approval.governance_diff_sha256, governance_diff_sha256, "approval_governance_diff_mismatch"),
    )
    for approved, observed, reason in bindings:
        if approved != observed:
            return False, reason
    if decision_exists is not None and decision_exists(approval.decision_id) is not True:
        return False, "approval_decision_missing"
    return True, "approved"


# --- Audit reports ------------------------------------------------------------------


class ThreatModelAuditReport(_StrictModel):
    status: AuditOutcome
    registry_path: str | None = None
    base_registry_sha256: _Sha256 | None = None
    candidate_registry_sha256: _Sha256 | None = None
    governance_diff_sha256: _Sha256 | None = None
    approval_id: str | None = None
    approval_status: ApprovalDecisionReason | None = None
    findings: tuple[ThreatModelAuditFinding, ...] = ()
    covered_surface_ids: tuple[str, ...] = ()
    scanned_paths: tuple[str, ...] = ()


def _coverage(registry: ThreatModelRegistry, paths: tuple[str, ...]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    surface_ids: set[str] = set()
    covered: list[str] = []
    for path in paths:
        parts = tuple(path.split("/"))
        hits = {surface.id for surface in registry.surfaces if _surface_matches(surface, parts)}
        if hits:
            covered.append(path)
            surface_ids |= hits
    return tuple(sorted(surface_ids)), tuple(covered)


def audit_threat_model_changed_paths(
    base: LoadedRegistry | None,
    candidate: LoadedRegistry | None,
    base_tracked_paths: Iterable[str],
    merged_tracked_paths: Iterable[str],
    *,
    repo_common_dir_sha256: str | None = None,
    subject_branch: str | None = None,
    integration_tip_sha: str | None = None,
    base_governance_entries: GovernanceEntries | None = None,
    merged_governance_entries: GovernanceEntries | None = None,
    approvals: Iterable[ThreatModelApproval] = (),
    consumed_ids: Iterable[str] = (),
    now: datetime | None = None,
    decision_exists: Callable[[int], bool] | None = None,
) -> ThreatModelAuditReport:
    """Compare the integration-tip registry (``base``) with the merge-result registry (``candidate``).

    ``base`` and ``candidate`` are ``(registry_path, registry, raw_sha256)`` as returned by the loaders;
    ``base_tracked_paths`` and ``merged_tracked_paths`` are the tracked files of the integration tip and
    of the merge result. ``UnmatchedAuthorityPattern`` is a validity defect no approval can forgive.
    """
    base_paths = _normalized_paths(base_tracked_paths)
    merged_paths = _normalized_paths(merged_tracked_paths)
    consumed = _consumed_set(consumed_ids)
    if base is None and candidate is None:
        return ThreatModelAuditReport(status="pass")
    if candidate is None:
        base_path, base_registry, base_digest = base
        _, covered = _coverage(base_registry, tuple(sorted(frozenset(base_paths) | frozenset(merged_paths))))
        # Deleting the registry always fails, even when no tracked path was covered.
        deletion: list[ThreatModelAuditFinding] = [
            RegistryPathChanged(base_registry_path=base_path, candidate_registry_path=None)
        ]
        deletion.extend(
            PathCoverageDropped(path=path, base_surface_ids=effective_policy_for_path(base_registry, path).surface_ids)
            for path in covered
        )
        return ThreatModelAuditReport(
            status="fail", registry_path=base_path, base_registry_sha256=base_digest, findings=tuple(deletion)
        )
    cand_path, cand_registry, cand_digest = candidate
    _require_tracked_paths(merged_paths, "merged_tracked_paths")
    surface_ids, covered = _coverage(cand_registry, merged_paths)
    if base is None:
        unmatched = tuple(_unmatched_patterns(cand_registry, merged_paths))
        return ThreatModelAuditReport(
            status="fail" if unmatched else "bootstrap",
            registry_path=cand_path,
            candidate_registry_sha256=cand_digest,
            findings=unmatched,
            covered_surface_ids=surface_ids,
            scanned_paths=covered,
        )
    base_path, base_registry, base_digest = base
    findings = diff_threat_model_registries(
        base_registry,
        cand_registry,
        base_paths,
        merged_paths,
        base_registry_path=base_path,
        candidate_registry_path=cand_path,
        base_governance_entries=base_governance_entries,
        merged_governance_entries=merged_governance_entries,
    )
    governance_digest = next((f.governance_diff_sha256 for f in findings if isinstance(f, GovernanceTcbModified)), None)
    report = {
        "registry_path": cand_path,
        "base_registry_sha256": base_digest,
        "candidate_registry_sha256": cand_digest,
        "governance_diff_sha256": governance_digest,
        "findings": findings,
        "covered_surface_ids": surface_ids,
        "scanned_paths": covered,
    }
    if not findings:
        return ThreatModelAuditReport(status="pass", **report)
    if any(isinstance(finding, UnmatchedAuthorityPattern) for finding in findings):
        # Only semantic weakening, registry moves, and governance changes are approvable.
        return ThreatModelAuditReport(status="fail", **report)
    context = (repo_common_dir_sha256, subject_branch, integration_tip_sha)
    ordered = sorted(approvals, key=lambda approval: approval.approval_id)
    if not ordered:
        return ThreatModelAuditReport(status="fail", **report)
    if any(value is None for value in context):
        return ThreatModelAuditReport(status="fail", approval_status="approval_context_missing", **report)
    refusal: tuple[str, ApprovalDecisionReason] | None = None
    for approval in ordered:
        ok, reason = verify_threat_model_approval(
            approval,
            repo_common_dir_sha256=repo_common_dir_sha256,
            subject_branch=subject_branch,
            integration_tip_sha=integration_tip_sha,
            base_registry_sha256=base_digest,
            candidate_registry_sha256=cand_digest,
            governance_diff_sha256=governance_digest,
            consumed_ids=consumed,
            now=now,
            decision_exists=decision_exists,
        )
        if ok:
            return ThreatModelAuditReport(
                status="pass", approval_id=approval.approval_id, approval_status=reason, **report
            )
        refusal = refusal or (approval.approval_id, reason)
    return ThreatModelAuditReport(status="fail", approval_id=refusal[0], approval_status=refusal[1], **report)


def _tracked_relative(root: Path, path: str | Path) -> str:
    candidate = Path(path)
    relative = candidate.relative_to(root) if candidate.is_absolute() else candidate
    return _repo_relative_posix(relative.as_posix())


def audit_threat_model_release_paths(
    repo_root: str | Path,
    tracked_paths: Iterable[str | Path],
    *,
    registry_path: str | Path | None = None,
) -> ThreatModelAuditReport:
    """Validate the working-tree registry and that every authority pattern covers a tracked path."""
    root = Path(repo_root).resolve()
    loaded = load_threat_model_registry(root, registry_path)
    if loaded is None:
        return ThreatModelAuditReport(status="pass")
    rel_path, registry, digest = loaded
    paths = tuple(sorted({_tracked_relative(root, path) for path in tracked_paths}))
    _require_tracked_paths(paths, "tracked_paths")
    unmatched = tuple(_unmatched_patterns(registry, paths))
    surface_ids, covered = _coverage(registry, paths)
    return ThreatModelAuditReport(
        status="fail" if unmatched else "pass",
        registry_path=rel_path,
        candidate_registry_sha256=digest,
        findings=unmatched,
        covered_surface_ids=surface_ids,
        scanned_paths=covered,
    )


# --- Bounded prompt packet ----------------------------------------------------------

_PACKET_HEADER: Final[str] = f"--- threat-model packet ({THREAT_MODEL_SCHEMA}) ---"
_PACKET_FOOTER: Final[str] = "--- end threat-model packet ---"
_TRUNCATED: Final[str] = "[truncated]"
_COMMIT_SHA = TypeAdapter(CommitSha)


def _one_line(value: str) -> str:
    """Canon v0.31.1 [SEC-03] Delimit untrusted prompt segments (LLM Security Playbook, ch. 4).

    Control, format, separator, and surrogate characters become spaces, so untrusted
    prose can never begin a new line that mimics a packet delimiter.
    """
    cleaned = "".join(" " if unicodedata.category(char)[0] in "CZ" and char != " " else char for char in value)
    return " ".join(cleaned.split())


def _threats(values: Iterable[str]) -> str:
    return ", ".join(sorted(values)) or "(none)"


def _packet_lines(scope: ResolvedSurfaceScope, integration_tip_sha: str | None) -> list[str]:
    lines = [_PACKET_HEADER, f"registry: {_one_line(scope.registry_path)}"]
    if scope.registry_sha256 is not None:
        lines.append(f"registry_sha256: {scope.registry_sha256}")
    if integration_tip_sha is not None:
        lines.append(f"integration_tip_sha: {integration_tip_sha}")
    lines.append(f"effective_in_scope: {_threats(scope.effective_in_scope)}")
    lines.append(f"effective_out_of_scope: {_threats(scope.effective_out_of_scope)}")
    for surface in scope.surfaces:
        rank = PRESET_PROFILES[surface.preset].assurance_rank
        lines.append(f"surface: {_one_line(surface.id)} preset={surface.preset} assurance_rank={rank}")
        lines.append(f"  protection_policy: {_one_line(surface.protection_policy)}")
        lines.append(
            f"  trusted_computing_base: {'; '.join(_one_line(item) for item in surface.trusted_computing_base)}"
        )
        for boundary in surface.trust_boundaries:
            lines.append(
                f"  trust_boundary: {_one_line(boundary.id)}: {_one_line(boundary.untrusted_side)} -> "
                f"{_one_line(boundary.trusted_side)} via {_one_line(boundary.enforcement_mechanism)}"
            )
        for item in surface.out_of_scope_threats:
            lines.append(f"  out_of_scope: {item.threat_class}: {_one_line(item.rationale)}")
    lines.append(_PACKET_FOOTER)
    return lines


def render_threat_model_packet(
    scope: ResolvedSurfaceScope,
    *,
    integration_tip_sha: str | None = None,
    max_bytes: int = _MAX_PACKET_BYTES,
) -> str:
    """Render a delimited packet of at most ``min(max_bytes, 2048)`` UTF-8 bytes.

    Returns ``""`` for no surfaces or when the budget cannot hold the complete header line plus the
    truncation footer, so a packet is never emitted with an unterminated delimiter envelope.
    """
    if max_bytes <= 0:
        msg = "max_bytes must be positive"
        raise ValueError(msg)
    if not scope.surfaces:
        return ""
    if integration_tip_sha is not None:
        integration_tip_sha = _COMMIT_SHA.validate_python(integration_tip_sha, strict=True)
    limit = min(max_bytes, _MAX_PACKET_BYTES)
    text = "\n".join(_packet_lines(scope, integration_tip_sha)) + "\n"
    data = text.encode("utf-8")
    if len(data) <= limit:
        return text
    tail = f"\n{_TRUNCATED}\n{_PACKET_FOOTER}\n".encode()
    room = limit - len(tail)
    # Canon v0.31.1 [SEC-03] Delimit untrusted prompt segments: whole envelope or nothing.
    if room < len(f"{_PACKET_HEADER}\n".encode()):
        return ""
    # Decoding with "ignore" drops a codepoint cut at the byte boundary.
    return data[:room].decode("utf-8", "ignore") + tail.decode("utf-8")
