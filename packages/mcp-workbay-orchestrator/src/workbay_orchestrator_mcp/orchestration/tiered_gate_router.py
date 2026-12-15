"""Fail-closed blast-radius router that picks the gate tier for a branch diff.

``classify_gate_tier`` maps a changed-file set to one of three gate tiers:

* Tier 0 ``deterministic_only``: prose-only changes confined to an explicit
  allowlist of non-control documentation (``TIER0_PROSE_ALLOWLIST``), with a
  clean state-machine audit. Only deterministic checks run; no model is
  routed. Tier 0 is an allowlist, not a denylist: a prose file nobody has
  classified as inert documentation is never Tier 0 [SECD-05]. Path strings
  are not enough: Tier 0 also needs typed ``git diff --raw -z`` evidence that
  every entry is a regular ``100644`` text blob (``typed_doc_only=True``);
  symlinks, gitlinks, typechanges and mode flips are Tier 2.
* Tier 1 ``scoped_medium``: a small, single-package change that matches no
  high-risk blast-radius rule, with a clean state-machine audit.
* Tier 2 ``full_adversarial``: everything else. This is the fail-closed
  default [SECD-05]: an empty or unknown input, an audit that is not exactly
  ``True``, a missing or invalid state-machine registry, an unsafe path, or an
  unreadable line count all land here.

Registered state-machine authority paths are read from the repository's
``state_machine_registry.yaml`` rather than copied into this module, so the
registry stays the single writer for "which files own a state machine"
[DATA-14]; a change that reaches one of those files reaches the machine
[GRPH-03]. Threat-model surfaces are read the same way from
``config/threat-models/threat_model_registry.yaml`` (or the
``.workbay/threat_model_registry.yaml`` fallback): a change to any surface's
``authority_paths`` reaches that surface's protection model and is Tier 2, and
a registry that exists but does not validate fails closed. Likewise the
instruction and managed-overlay surfaces declared in
``docs/workbay/contracts/harness-protocol.yaml`` (``permitted_main_surfaces``,
``tracked_overlay_source_paths``) are read from the contract and routed to
Tier 2 as agent control surfaces.

High-risk rules are a declarative table, not a branch ladder [REF-02]. A
caller may escalate the tier freely; a downgrade needs an explicit audit
reason [SECD-03].

``build_scoped_gate_brief`` renders the reviewer packet: the decision and its
reasons, the state-machine audit output, Canon rules, prior art, earlier
attempted fix paths, codemap context and the diff. Lockfile and generated-asset
hunks are replaced by a file, line-delta and SHA-256 summary; authored hunks
stay byte-identical.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from pathlib import Path, PurePosixPath
from typing import Any, cast

from workbay_protocol.reasoning_effort import ModelId

TIER_DETERMINISTIC_ONLY = 0
TIER_SCOPED_MEDIUM = 1
TIER_FULL_ADVERSARIAL = 2

TIER_NAMES: Mapping[int, str] = {
    TIER_DETERMINISTIC_ONLY: "deterministic_only",
    TIER_SCOPED_MEDIUM: "scoped_medium",
    TIER_FULL_ADVERSARIAL: "full_adversarial",
}

#: Tier 1 ceilings; anything above them is a Tier 2 "large diff".
MAX_SCOPED_LINE_DELTA = 300
MAX_SCOPED_NON_TEST_FILES = 4
MAX_SCOPED_PACKAGES = 1

REGISTRY_RELATIVE_PATH = PurePosixPath("config/state-machines/state_machine_registry.yaml")
HARNESS_PROTOCOL_RELATIVE_PATH = PurePosixPath("docs/workbay/contracts/harness-protocol.yaml")
THREAT_MODEL_REGISTRY_PATHS: tuple[str, ...] = (
    "config/threat-models/threat_model_registry.yaml",
    ".workbay/threat_model_registry.yaml",
)
CONTROL_SURFACE_RULE = "agent_and_ci_control_surface"
CANNOT_DOWNGRADE = "cannot_downgrade_gate_tier"
INVALID_FORCE_TIER = "invalid_force_tier"


@dataclass(frozen=True)
class GateRoute:
    """One routed reviewer: off-box backend, model slug and effort."""

    backend: str
    model: str
    effort: str

    def to_dict(self) -> dict[str, str]:
        return {"backend": self.backend, "model": self.model, "effort": self.effort}


def _model(name: str, literal: str) -> str:
    # Read through ModelId so a renamed slug moves with the protocol SSOT.
    value = getattr(ModelId, name, None)
    return value if isinstance(value, str) and value else literal


_CLAUDE_GATE_MODEL = _model("CLAUDE_OPUS", "claude-opus-5-5")
_CODEX_GATE_MODEL = _model("CODEX_GATE", "gpt-6.2-astra")

#: (primary, fallback) per tier. Tier 0 routes no model at all.
TIER_ROUTES: Mapping[int, tuple[GateRoute | None, GateRoute | None]] = {
    TIER_DETERMINISTIC_ONLY: (None, None),
    TIER_SCOPED_MEDIUM: (
        GateRoute("claude-remote", _CLAUDE_GATE_MODEL, "high"),
        GateRoute("codex-remote", _CODEX_GATE_MODEL, "high"),
    ),
    TIER_FULL_ADVERSARIAL: (
        GateRoute("claude-remote", _CLAUDE_GATE_MODEL, "xhigh"),
        GateRoute("codex-remote", _CODEX_GATE_MODEL, "xhigh"),
    ),
}


# ---------------------------------------------------------------------------
# Path rules
# ---------------------------------------------------------------------------


def _glob_match(parts: tuple[str, ...], pattern: str) -> bool:
    """Segment-wise ``fnmatchcase`` with ``**`` spanning zero or more segments."""
    offsets = {0}
    for piece in pattern.split("/"):
        if not offsets:
            return False
        if piece == "**":
            offsets = set(range(min(offsets), len(parts) + 1))
        else:
            offsets = {i + 1 for i in offsets if i < len(parts) and fnmatchcase(parts[i], piece)}
    return len(parts) in offsets


@dataclass(frozen=True)
class _RiskRule:
    """A named blast-radius rule.

    ``paths`` are full-path globs; ``basenames`` match the file name and the
    file name with a ``test_`` prefix removed, so tests of a custody module are
    held to the same tier as the module; ``substrings`` match anywhere in the
    lower-cased path.
    """

    rule_id: str
    paths: tuple[str, ...] = ()
    basenames: tuple[str, ...] = ()
    substrings: tuple[str, ...] = ()

    def matches(self, path: str) -> bool:
        parts = tuple(path.split("/"))
        name = parts[-1]
        names = {name, name.removeprefix("test_")}
        lowered = path.lower()
        return (
            any(_glob_match(parts, pattern) for pattern in self.paths)
            or any(fnmatchcase(candidate, glob) for glob in self.basenames for candidate in names)
            or any(token in lowered for token in self.substrings)
        )


HIGH_RISK_RULES: tuple[_RiskRule, ...] = (
    _RiskRule(
        "custody_holds_reap_landing_transport",
        basenames=(
            "review_cycle_*",
            "remote_sandbox_reap*",
            "remote_agent.sh",
            "lane_land*",
            "nonexecution_*",
            "landing_log*",
            "lane_reaping*",
            "detached_*",
            "wave_*",
            "custody_disposition*",
            # Defence in depth beside the threat-model registry: any custody,
            # reap, landing or transport module is Tier 2 even if unregistered.
            "*custody*",
            "*reap*",
            "*reaper*",
            "*transport*",
            "land_*",
            "landing_*",
            "secure_sandbox*",
            "threat_model_approval*",
            "Makefile",
            "*.mk",
        ),
    ),
    _RiskRule(
        "security_hooks_guards_auth_bootstrap",
        paths=("scripts/hooks/**", "**/hooks/**", "docs/workbay/contracts/**", "docs/workbay/rules/**"),
        basenames=("guard-*", "guard_*", "bootstrap.py", "mcp_sync.py"),
        substrings=("auth", "permission"),
    ),
    _RiskRule(
        CONTROL_SURFACE_RULE,
        paths=(
            ".github/**",
            ".claude/**",
            ".codex/**",
            ".cursor/**",
            "scripts/ci/**",
            # Delegated agent-instruction surfaces, at the root or vendored in a package.
            "**/docs/workbay/instructions.md",
            "**/docs/workbay/BOOTSTRAP.md",
            "**/docs/workbay/generated/**",
            "**/docs/workbay/maps/**",
        ),
        basenames=("AGENTS.md", "CLAUDE.md"),
    ),
    _RiskRule(
        "tla_and_state_machine_registry",
        paths=(
            "docs/specs/tla/**",
            "formal/**",
            "config/state-machines/**",
            ".workbay/state_machine_registry.yaml",
            "config/threat-models/**",
            ".workbay/threat_model_registry.yaml",
        ),
        basenames=("*.tla",),
    ),
    _RiskRule(
        "db_schema_or_migration",
        paths=("**/migrations/**",),
        basenames=("shared_schema.py", "*schema*", "*migration*"),
    ),
    _RiskRule(
        "dependency_manifest",
        basenames=(
            "uv.lock",
            "package-lock.json",
            "pnpm-lock.yaml",
            "yarn.lock",
            "pyproject.toml",
            "package.json",
            "requirements*.txt",
        ),
    ),
    _RiskRule("shipped_payload", paths=("packages/**/payload/**",)),
)

#: The only places a change may be Tier 0: inert, non-control documentation.
#: Anything not listed here is at least Tier 1, however prose-like it looks.
TIER0_PROSE_ALLOWLIST: tuple[str, ...] = (
    "README.md",
    "CHANGELOG.md",
    "docs/plans/**",
    "docs/assessments/**",
    "docs/guides/**",
    "docs/notes/**",
    "packages/*/README.md",
    "packages/*/CHANGELOG.md",
)

#: Directory components that disqualify a path from Tier 0 even inside the
#: allowlist: runtime trees and control, contract, rule, spec or generated surfaces.
_NON_PROSE_COMPONENTS = frozenset(
    {"src", "scripts", "config", "hooks", "payload", "templates", "prompts", "formal", "generated",
     "contracts", "rules", "maps", "specs", "tla", "workbay",
     ".github", ".claude", ".codex", ".cursor", ".workbay"}
)
_PROSE_SUFFIXES = frozenset({".md", ".txt", ".rst"})

#: Noisy hunks the scoped brief summarises instead of quoting.
REDACTED_DIFF_PATTERNS: tuple[str, ...] = (
    "uv.lock",
    "**/uv.lock",
    "package-lock.json",
    "**/package-lock.json",
    "pnpm-lock.yaml",
    "**/pnpm-lock.yaml",
    "yarn.lock",
    "**/yarn.lock",
    "web_dist/**",
    "**/web_dist/**",
)


def _normalize_path(raw: object) -> str | None:
    """Repo-relative POSIX path, or ``None`` for anything not provably inside the repo."""
    if not isinstance(raw, str):
        return None
    text = raw.strip().replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    if not text or text.startswith("/") or re.match(r"^[A-Za-z]:", text):
        return None
    parts = text.split("/")
    if any(part in ("", ".", "..") for part in parts):
        return None
    return "/".join(parts)


def is_test_path(path: str) -> bool:
    parts = path.split("/")
    name = parts[-1]
    return (
        any(part in ("tests", "test") for part in parts[:-1])
        or name == "conftest.py"
        or fnmatchcase(name, "test_*.py")
        or fnmatchcase(name, "*_test.py")
    )


def is_prose_path(path: str) -> bool:
    """A doc/prose/changelog file on the explicit Tier-0 allowlist.

    Fail-safe: the path must match ``TIER0_PROSE_ALLOWLIST``, carry a prose
    suffix and sit under no runtime or control-surface directory. High-risk
    rule matches are applied separately and always win.
    """
    parts = tuple(path.split("/"))
    return (
        PurePosixPath(path).suffix.lower() in _PROSE_SUFFIXES
        and not _NON_PROSE_COMPONENTS.intersection(parts[:-1])
        and any(_glob_match(parts, pattern) for pattern in TIER0_PROSE_ALLOWLIST)
    )


def package_key(path: str) -> str:
    """The production unit a path belongs to (``packages/<name>``, ``apps/<name>``, or top-level dir)."""
    parts = path.split("/")
    if parts[0] in ("packages", "apps") and len(parts) > 2:
        return f"{parts[0]}/{parts[1]}"
    return parts[0] if len(parts) > 1 else "<repo-root>"


# ---------------------------------------------------------------------------
# Typed diff evidence (``git diff --raw -z``)
# ---------------------------------------------------------------------------

#: The ``git diff`` argv whose output ``parse_git_raw_diff_z`` expects (before the revisions).
GIT_RAW_DIFF_ARGS: tuple[str, ...] = (
    "diff", "--raw", "-z", "--abbrev=64", "--no-renames", "--no-ext-diff", "--no-textconv",
    "--ignore-submodules=none",
)
NON_REGULAR_ENTRY_RULE = "non_regular_entry"
_REGULAR_BLOB_MODE = "100644"
_EXECUTABLE_BLOB_MODE = "100755"
_ABSENT_MODE = "000000"
_RAW_METADATA = re.compile(rb":([0-7]{6}) ([0-7]{6}) ([0-9a-f]{40}|[0-9a-f]{64}) ([0-9a-f]{40}|[0-9a-f]{64}) ([A-Z])")
_EXPECTED_PRESENCE: Mapping[str, tuple[bool, bool]] = {"A": (False, True), "D": (True, False), "M": (True, True)}


@dataclass(frozen=True)
class RawDiffEntry:
    """One ``git diff --raw`` record: modes, objects, status and path."""

    old_mode: str
    new_mode: str
    old_object: str
    new_object: str
    status: str
    path: str


@dataclass(frozen=True)
class RawDiffEvidence:
    """Typed mode/type evidence for a diff, or the reason it could not be read.

    ``typed_doc_only`` is ``True`` only when the evidence parsed and every entry
    is a regular, non-executable, non-binary ``100644`` blob added, modified or
    deleted without a mode change. It says nothing about paths: the Tier-0
    path allowlist is applied separately by ``classify_gate_tier``.
    """

    entries: tuple[RawDiffEntry, ...]
    non_regular_paths: tuple[str, ...]
    error: str | None = None

    @property
    def typed_doc_only(self) -> bool:
        return self.error is None and bool(self.entries) and not self.non_regular_paths

    @property
    def paths(self) -> tuple[str, ...]:
        return tuple(entry.path for entry in self.entries)


def _non_regular_reason(entry: RawDiffEntry, *, binary: bool) -> str | None:
    """Why ``entry`` is not a plain text-blob change (``None`` when it is)."""
    if entry.status not in _EXPECTED_PRESENCE:
        return f"status_{entry.status}"
    expected = _EXPECTED_PRESENCE[entry.status]
    mode_presence = (entry.old_mode != _ABSENT_MODE, entry.new_mode != _ABSENT_MODE)
    object_presence = (bool(set(entry.old_object) - {"0"}), bool(set(entry.new_object) - {"0"}))
    if mode_presence != expected or object_presence != expected:
        return "status_mode_object_disagree"
    if _ABSENT_MODE not in (entry.old_mode, entry.new_mode) and entry.old_mode != entry.new_mode:
        return f"mode_change_{entry.old_mode}_{entry.new_mode}"
    modes = {entry.old_mode, entry.new_mode} - {_ABSENT_MODE}
    if modes - {_REGULAR_BLOB_MODE, _EXECUTABLE_BLOB_MODE}:
        return f"mode_{'_'.join(sorted(modes))}"  # 120000 symlink, 160000 gitlink, anything else
    if _EXECUTABLE_BLOB_MODE in modes and PurePosixPath(entry.path).suffix.lower() in _PROSE_SUFFIXES:
        return "executable_prose"
    if binary:
        return "binary"
    return None


def parse_git_raw_diff_z(raw: bytes, *, binary_paths: Iterable[str] = ()) -> RawDiffEvidence:
    """Parse ``git diff --raw -z --abbrev=64 --no-renames`` output into typed evidence.

    Fail closed: malformed, unterminated, duplicate or non-UTF-8 records, and
    paths with control characters, return ``error`` set (never Tier-0 evidence).
    Symlinks (``120000``), gitlinks (``160000``), typechanges, mode flips,
    executable prose, binary content and any status outside ``A``/``M``/``D``
    land in ``non_regular_paths``. ``binary_paths`` comes from the matching
    ``--numstat`` read (``-``/``-`` counts).
    """
    if not isinstance(raw, bytes | bytearray):
        return RawDiffEvidence((), (), "diff_raw_not_bytes")
    if not raw:
        return RawDiffEvidence((), ())
    if not raw.endswith(b"\0"):
        return RawDiffEvidence((), (), "diff_raw_unterminated")
    fields = bytes(raw[:-1]).split(b"\0")
    if len(fields) % 2:
        return RawDiffEvidence((), (), "diff_raw_incomplete_record")
    binary = set(binary_paths)
    entries: list[RawDiffEntry] = []
    non_regular: list[str] = []
    for metadata, raw_path in zip(fields[0::2], fields[1::2], strict=True):
        match = _RAW_METADATA.fullmatch(metadata)
        if match is None:
            return RawDiffEvidence((), (), "diff_raw_malformed_metadata")
        try:
            text = raw_path.decode("utf-8")
        except UnicodeDecodeError:
            return RawDiffEvidence((), (), "diff_raw_path_not_utf8")
        path = _normalize_path(text)
        if path is None or path != text or any(ord(ch) < 32 or ord(ch) == 127 for ch in path):
            return RawDiffEvidence((), (), f"diff_raw_ambiguous_path:{text!r}")
        if any(entry.path == path for entry in entries):
            return RawDiffEvidence((), (), f"diff_raw_duplicate_path:{path}")
        old_mode, new_mode, old_object, new_object, status = (group.decode("ascii") for group in match.groups())
        entry = RawDiffEntry(old_mode, new_mode, old_object, new_object, status, path)
        entries.append(entry)
        if _non_regular_reason(entry, binary=path in binary) is not None:
            non_regular.append(path)
    return RawDiffEvidence(tuple(entries), tuple(non_regular))


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RegistryAuthority:
    """Authority globs and TLA+ specs read from the state-machine registry."""

    status: str  # "loaded" | "not_provided" | "missing" | "invalid"
    authority_paths: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    detail: str = ""

    @property
    def loaded(self) -> bool:
        return self.status == "loaded"

    def machines_for(self, path: str) -> tuple[str, ...]:
        parts = tuple(path.split("/"))
        return tuple(
            machine_id
            for machine_id, patterns in self.authority_paths.items()
            if any(_glob_match(parts, pattern) for pattern in patterns)
        )


def load_registry_authority(repo_root: str | Path | None) -> RegistryAuthority:
    """Read ``authority_paths`` and ``tla_spec`` from the repo's registry; never raises."""
    if repo_root is None:
        return RegistryAuthority("not_provided", detail="repo_root not supplied")
    registry_file = Path(repo_root) / REGISTRY_RELATIVE_PATH
    try:
        raw = registry_file.read_bytes()
    except FileNotFoundError:
        return RegistryAuthority("missing", detail=str(REGISTRY_RELATIVE_PATH))
    except OSError as exc:
        return RegistryAuthority("invalid", detail=f"{type(exc).__name__}: {exc}")
    try:
        # The registry is JSON (a YAML subset); validate it with the protocol's model.
        from workbay_protocol.state_machine_audit import StateMachineRegistry  # noqa: PLC0415

        registry = StateMachineRegistry.model_validate_json(raw)
    except Exception as exc:  # noqa: BLE001 - any parse/validation failure fails closed
        return RegistryAuthority("invalid", detail=f"{type(exc).__name__}: {str(exc)[:200]}")
    authority: dict[str, tuple[str, ...]] = {}
    for machine in registry.machines:
        patterns = list(machine.authority_paths)
        if machine.tla_spec:
            patterns.append(machine.tla_spec)
        authority[machine.id] = tuple(patterns)
    return RegistryAuthority("loaded", authority_paths=authority)


# ---------------------------------------------------------------------------
# Threat-model registry
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ThreatModelAuthority:
    """Surface ``authority_paths`` read from the threat-model registry."""

    status: str  # "loaded" | "not_provided" | "missing" | "invalid"
    surfaces: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    registry_path: str = ""
    detail: str = ""

    def surfaces_for(self, path: str) -> tuple[str, ...]:
        parts = tuple(path.split("/"))
        return tuple(
            surface_id
            for surface_id, patterns in self.surfaces.items()
            if any(_glob_match(parts, pattern) for pattern in patterns)
        )


def load_threat_model_authority(repo_root: str | Path | None) -> ThreatModelAuthority:
    """Read every surface's ``authority_paths`` through the protocol loader; never raises.

    ``missing`` means neither registry location exists. Anything the protocol
    loader refuses (unreadable, invalid, symlinked, oversize, or both locations
    present) is ``invalid`` and the classifier fails closed on it.
    """
    if repo_root is None:
        return ThreatModelAuthority("not_provided", detail="repo_root not supplied")
    try:
        from workbay_protocol.threat_model import load_threat_model_registry  # noqa: PLC0415

        loaded = load_threat_model_registry(repo_root)
    except Exception as exc:  # noqa: BLE001 - any load/validation failure fails closed
        return ThreatModelAuthority("invalid", detail=f"{type(exc).__name__}: {str(exc)[:200]}")
    if loaded is None:
        return ThreatModelAuthority("missing", detail=" | ".join(THREAT_MODEL_REGISTRY_PATHS))
    rel_path, registry, _digest = loaded
    surfaces = {surface.id: tuple(surface.authority_paths) for surface in registry.surfaces}
    return ThreatModelAuthority("loaded", surfaces=surfaces, registry_path=rel_path)


# ---------------------------------------------------------------------------
# Harness-protocol control surfaces
# ---------------------------------------------------------------------------

_HARNESS_SURFACE_KEYS = ("permitted_main_surfaces", "tracked_overlay_source_paths")


@dataclass(frozen=True)
class HarnessControlSurfaces:
    """Instruction/managed-overlay surfaces declared in ``harness-protocol.yaml``."""

    status: str  # "loaded" | "not_provided" | "missing" | "invalid"
    patterns: tuple[str, ...] = ()
    detail: str = ""

    def matches(self, path: str) -> bool:
        parts = tuple(path.split("/"))
        # An entry is a glob or a directory/file prefix (``scripts/hooks``).
        return any(_glob_match(parts, pattern) or _glob_match(parts, f"{pattern}/**") for pattern in self.patterns)


def _yaml_scalar(text: str) -> str:
    value = text.split(" #", 1)[0].strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
        value = value[1:-1]
    return value.strip()


def _harness_surface_entries(text: str) -> list[str]:
    """Every item under every ``permitted_main_surfaces``/``tracked_overlay_source_paths`` key.

    A deliberately small reader (the contract has no YAML dependency here):
    sequence items are either plain scalars or ``- pattern: <glob>`` mappings.
    """
    entries: list[str] = []
    key_indent: int | None = None
    for raw in text.splitlines():
        stripped = raw.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        if key_indent is not None and indent <= key_indent:
            key_indent = None
        if key_indent is None:
            if stripped.rstrip() in {f"{key}:" for key in _HARNESS_SURFACE_KEYS}:
                key_indent = indent
            continue
        if not stripped.startswith("- "):
            continue  # e.g. the ``reason:`` of a ``- pattern:`` item
        item = stripped[2:].strip()
        if item.startswith("pattern:"):
            item = item[len("pattern:"):]
        value = _yaml_scalar(item).rstrip("/")
        if value:
            entries.append(value)
    return entries


def load_harness_control_surfaces(repo_root: str | Path | None) -> HarnessControlSurfaces:
    """Read the contract's declared control surfaces; never raises.

    A missing contract is ``missing`` (nothing extra to route); a contract that
    exists but cannot be read, or declares no surfaces, is ``invalid`` and the
    classifier fails closed on it.
    """
    if repo_root is None:
        return HarnessControlSurfaces("not_provided", detail="repo_root not supplied")
    contract = Path(repo_root) / HARNESS_PROTOCOL_RELATIVE_PATH
    try:
        text = contract.read_text(encoding="utf-8")
    except FileNotFoundError:
        return HarnessControlSurfaces("missing", detail=str(HARNESS_PROTOCOL_RELATIVE_PATH))
    except (OSError, UnicodeDecodeError) as exc:
        return HarnessControlSurfaces("invalid", detail=f"{type(exc).__name__}: {exc}")
    patterns: list[str] = []
    for entry in _harness_surface_entries(text):
        normalized = _normalize_path(entry)
        if normalized is None:
            return HarnessControlSurfaces("invalid", detail=f"unsafe surface entry: {entry!r}")
        if normalized not in patterns:
            patterns.append(normalized)
    if not patterns:
        return HarnessControlSurfaces("invalid", detail="no permitted_main_surfaces/tracked_overlay_source_paths")
    return HarnessControlSurfaces("loaded", patterns=tuple(patterns))


# ---------------------------------------------------------------------------
# Classification
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GateTierDecision:
    """The routed gate tier plus every reason that contributed to it."""

    tier: int
    tier_name: str
    primary: GateRoute | None
    fallback: GateRoute | None
    reasons: tuple[str, ...]
    changed_files: tuple[str, ...]
    high_risk_matches: tuple[tuple[str, str], ...]
    packages: tuple[str, ...]
    non_test_files: int
    line_delta: int | None
    state_machine_audit_clean: bool | None
    registry_status: str
    computed_tier: int
    forced: bool = False
    downgrade_reason: str | None = None
    harness_protocol_status: str = "not_provided"
    threat_model_status: str = "not_provided"

    @property
    def backend(self) -> str | None:
        return self.primary.backend if self.primary else None

    @property
    def model(self) -> str | None:
        return self.primary.model if self.primary else None

    @property
    def effort(self) -> str | None:
        return self.primary.effort if self.primary else None

    @property
    def deterministic_only(self) -> bool:
        return self.tier == TIER_DETERMINISTIC_ONLY

    def to_dict(self) -> dict[str, Any]:
        return {
            "tier": self.tier,
            "tier_name": self.tier_name,
            "backend": self.backend,
            "model": self.model,
            "effort": self.effort,
            "primary": self.primary.to_dict() if self.primary else None,
            "fallback": self.fallback.to_dict() if self.fallback else None,
            "reasons": list(self.reasons),
            "changed_files": list(self.changed_files),
            "high_risk_matches": [{"path": path, "rule": rule} for path, rule in self.high_risk_matches],
            "packages": list(self.packages),
            "non_test_files": self.non_test_files,
            "line_delta": self.line_delta,
            "state_machine_audit_clean": self.state_machine_audit_clean,
            "registry_status": self.registry_status,
            "harness_protocol_status": self.harness_protocol_status,
            "threat_model_status": self.threat_model_status,
            "computed_tier": self.computed_tier,
            "forced": self.forced,
            "downgrade_reason": self.downgrade_reason,
        }


def _nonnegative_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _resolve_force_tier(force_tier: object) -> int:
    if isinstance(force_tier, bool):
        raise ValueError(INVALID_FORCE_TIER)
    if isinstance(force_tier, str):
        text = force_tier.strip()
        by_name = {name: tier for tier, name in TIER_NAMES.items()}
        if text in by_name:
            return by_name[text]
        if text.isdigit():
            force_tier = int(text)
    if isinstance(force_tier, int) and force_tier in TIER_NAMES:
        return force_tier
    raise ValueError(INVALID_FORCE_TIER)


def classify_gate_tier(
    changed_files: Iterable[str] | None,
    *,
    added_lines: int | None = 0,
    deleted_lines: int | None = 0,
    repo_root: str | Path | None = None,
    state_machine_audit_clean: bool | None = None,
    force_tier: int | str | None = None,
    allow_downgrade_reason: str | None = None,
    typed_doc_only: bool | None = None,
    non_regular_paths: Iterable[str] = (),
    diff_evidence_error: str | None = None,
) -> GateTierDecision:
    """Route a changed-file set to a gate tier, failing closed to Tier 2.

    ``added_lines``/``deleted_lines`` of ``None`` (or a negative or non-integer
    value) mean "unknown" and force Tier 2. ``repo_root`` must point at a
    checkout whose state-machine registry loads; without it no change can be
    shown to miss every registered authority path, so the tier is 2.
    ``force_tier`` may raise the tier; lowering it raises
    ``ValueError('cannot_downgrade_gate_tier')`` unless
    ``allow_downgrade_reason`` is a non-empty audit string.

    Path strings alone never earn Tier 0 [SECD-05]: it also needs
    ``typed_doc_only is True`` from typed ``git diff --raw -z`` evidence (see
    ``parse_git_raw_diff_z``). Without it an otherwise Tier-0 change is Tier 1.
    Every ``non_regular_paths`` entry (symlink, gitlink, typechange, mode flip,
    binary, unexpected status) is a Tier-2 ``non_regular_entry`` match, and a
    ``diff_evidence_error`` (typed evidence unreadable) is a Tier-2 reason.
    """
    reasons: list[str] = []
    raw_files = list(changed_files) if changed_files is not None and not isinstance(changed_files, str) else []
    if changed_files is None or isinstance(changed_files, str):
        reasons.append("changed_files_unknown")

    paths: list[str] = []
    for raw in raw_files:
        normalized = _normalize_path(raw)
        if normalized is None:
            reasons.append(f"unsafe_or_unknown_path:{raw!r}")
        elif normalized not in paths:
            paths.append(normalized)
    if not raw_files:
        reasons.append("changed_files_empty")

    if diff_evidence_error is not None:
        reasons.append(str(diff_evidence_error).strip() or "diff_evidence_error")
    non_regular: list[str] = []
    raw_non_regular = [non_regular_paths] if isinstance(non_regular_paths, str) else list(non_regular_paths or ())
    for raw in raw_non_regular:
        normalized = _normalize_path(raw)
        if normalized is None:
            reasons.append(f"unsafe_or_unknown_path:{raw!r}")
        elif normalized not in non_regular:
            non_regular.append(normalized)

    added, deleted = _nonnegative_int(added_lines), _nonnegative_int(deleted_lines)
    line_delta = None if added is None or deleted is None else added + deleted
    if line_delta is None:
        reasons.append("line_delta_unknown")
    elif line_delta > MAX_SCOPED_LINE_DELTA:
        reasons.append(f"large_diff:lines={line_delta}>{MAX_SCOPED_LINE_DELTA}")

    if state_machine_audit_clean is not True:
        state = "missing" if state_machine_audit_clean is None else "not_clean"
        reasons.append(f"state_machine_audit_{state}")

    registry = load_registry_authority(repo_root)
    if not registry.loaded:
        reasons.append(f"state_machine_registry_{registry.status}")

    threat_models = load_threat_model_authority(repo_root)
    if threat_models.status == "invalid":
        reasons.append("threat_model_registry_invalid")

    harness = load_harness_control_surfaces(repo_root)
    if harness.status == "invalid":
        reasons.append("harness_protocol_invalid")

    matches: list[tuple[str, str]] = []
    for path in paths:
        rules = [rule.rule_id for rule in HIGH_RISK_RULES if rule.matches(path)]
        if CONTROL_SURFACE_RULE not in rules and harness.matches(path):
            rules.append(CONTROL_SURFACE_RULE)
        matches.extend((path, rule_id) for rule_id in rules)
        matches.extend((path, f"state_machine_authority:{machine}") for machine in registry.machines_for(path))
        matches.extend((path, f"threat_model_surface:{surface}") for surface in threat_models.surfaces_for(path))
    matches.extend((path, NON_REGULAR_ENTRY_RULE) for path in non_regular)
    reasons.extend(f"high_risk:{rule}:{path}" for path, rule in matches)

    non_test = [path for path in paths if not is_test_path(path)]
    packages = sorted({package_key(path) for path in paths if not is_prose_path(path)})
    if len(non_test) > MAX_SCOPED_NON_TEST_FILES:
        reasons.append(f"large_diff:non_test_files={len(non_test)}>{MAX_SCOPED_NON_TEST_FILES}")
    if len(packages) > MAX_SCOPED_PACKAGES:
        reasons.append(f"cross_package:{','.join(packages)}")

    if reasons:
        computed = TIER_FULL_ADVERSARIAL
    elif all(is_prose_path(path) for path in paths) and typed_doc_only is True:
        computed = TIER_DETERMINISTIC_ONLY
        reasons.append("prose_only_on_tier0_allowlist")
    elif all(is_prose_path(path) for path in paths):
        computed = TIER_SCOPED_MEDIUM
        reasons.append("typed_doc_only_evidence_missing")
    else:
        computed = TIER_SCOPED_MEDIUM
        reasons.append("scoped_single_package_small_diff")

    tier, forced, downgrade = computed, False, None
    if force_tier is not None:
        requested = _resolve_force_tier(force_tier)
        if requested < computed:
            audit = allow_downgrade_reason.strip() if isinstance(allow_downgrade_reason, str) else ""
            if not audit:
                raise ValueError(CANNOT_DOWNGRADE)
            downgrade = audit
            reasons.append(f"forced_downgrade:{computed}->{requested}:{audit}")
        elif requested > computed:
            reasons.append(f"forced_escalation:{computed}->{requested}")
        tier, forced = requested, requested != computed

    primary, fallback = TIER_ROUTES[tier]
    return GateTierDecision(
        tier=tier,
        tier_name=TIER_NAMES[tier],
        primary=primary,
        fallback=fallback,
        reasons=tuple(reasons),
        changed_files=tuple(paths),
        high_risk_matches=tuple(matches),
        packages=tuple(packages),
        non_test_files=len(non_test),
        line_delta=line_delta,
        state_machine_audit_clean=state_machine_audit_clean if isinstance(state_machine_audit_clean, bool) else None,
        registry_status=registry.status,
        harness_protocol_status=harness.status,
        threat_model_status=threat_models.status,
        computed_tier=computed,
        forced=forced,
        downgrade_reason=downgrade,
    )


def state_machine_audit_is_clean(report: object, *, changed_paths: Sequence[str] | None = None) -> bool | None:
    """Read a legacy or coverage-aware ``workbay audit-state-machines --json`` verdict.

    Coverage-aware passes must account for every supplied changed path.
    Malformed reports return ``None``.
    """
    try:
        from workbay_protocol import state_machine_audit
    except ImportError:
        pass
    else:
        validate_report = getattr(state_machine_audit, "state_machine_audit_is_clean_report", None)
        if validate_report is not None:
            return cast(bool | None, validate_report(report, changed_paths=changed_paths))

    # Compatibility with protocol versions predating the shared validator.
    if not isinstance(report, Mapping):
        return None
    versioned = "report_schema" in report
    if versioned and report["report_schema"] != "workbay/state-machine-audit-report@2":
        return None
    status = report.get("status")
    if not isinstance(status, str):
        return None
    verdict = {"pass": True, "fail": False, "incomplete_coverage": False}.get(status)
    if verdict is not True:
        return verdict
    findings = report.get("findings")
    if not isinstance(findings, list):
        return None
    if findings:
        return False

    coverage_fields = {
        "coverage_complete",
        "eligible_paths",
        "analyzed_paths",
        "unsupported_paths",
        "failed_paths",
        "exempt_paths",
        "declaration_only_paths",
        "deleted_paths",
        "adapter_coverage",
    }
    scanned = report.get("scanned_files", [])
    if not isinstance(scanned, list) or any(not isinstance(path, str) for path in scanned):
        return None
    if versioned:
        if not (coverage_fields | {"scanned_files"}).issubset(report):
            return None
    elif coverage_fields.isdisjoint(report):
        return True

    coverage_complete = report.get("coverage_complete")
    if not isinstance(coverage_complete, bool):
        return None

    analyzed = report.get("analyzed_paths", scanned)
    eligible = report.get("eligible_paths", analyzed)
    deleted = report.get("deleted_paths", [])
    for paths in (eligible, analyzed, deleted):
        if not isinstance(paths, list) or any(not isinstance(path, str) for path in paths):
            return None

    unsupported = report.get("unsupported_paths", [])
    failed = report.get("failed_paths", [])
    exempt = report.get("exempt_paths", [])
    declaration_only = report.get("declaration_only_paths", [])
    adapters = report.get("adapter_coverage", [])
    if any(not isinstance(items, list) for items in (unsupported, failed, exempt, declaration_only, adapters)):
        return None
    dispositions = [*exempt, *declaration_only]
    if any(not isinstance(item, Mapping) for item in dispositions):
        return None
    if not coverage_complete or unsupported or failed:
        return False

    analyzed_set = set(analyzed)
    if any(len(paths) != len(analyzed_set) or set(paths) != analyzed_set for paths in (eligible, analyzed, scanned)):
        return False

    failed_total = analyzed_total = 0
    for adapter in adapters:
        if not isinstance(adapter, Mapping):
            return None
        failed_count = _nonnegative_int(adapter.get("failed_count"))
        analyzed_count = _nonnegative_int(adapter.get("analyzed_count"))
        if failed_count is None or analyzed_count is None:
            return None
        failed_total += failed_count
        analyzed_total += analyzed_count
    if failed_total or (adapters and analyzed_total != len(analyzed_set)):
        return False
    if analyzed_total and not {"eligible_paths", "analyzed_paths", "scanned_files"}.issubset(report):
        return False

    if changed_paths is None:
        return True
    covered_paths = analyzed_set.union(deleted)
    for disposition in dispositions:
        path = disposition.get("path")
        if not isinstance(path, str):
            return None
        covered_paths.add(path)
    return all(PurePosixPath(path).as_posix() in covered_paths for path in changed_paths)


# ---------------------------------------------------------------------------
# Scoped brief
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RedactedDiffFile:
    """Summary that replaces one noisy diff section in the brief."""

    path: str
    added_lines: int
    deleted_lines: int
    sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "added_lines": self.added_lines,
            "deleted_lines": self.deleted_lines,
            "sha256": self.sha256,
        }


@dataclass(frozen=True)
class ScopedGateBrief:
    markdown: str
    redacted: tuple[RedactedDiffFile, ...]
    rejected_canon_rules: tuple[str, ...] = ()


_DIFF_HEADER = re.compile(r"^diff --git ", re.MULTILINE)
_CANON_ID = re.compile(r"^[A-Z][A-Z0-9]*-\d{2,}$")


def _section_path(section: str) -> str:
    header = section.split("\n", 1)[0]
    for marker in ("+++ b/", "--- a/"):
        for line in section.split("\n"):
            if line.startswith(marker):
                return line[len(marker):].strip()
            if line.startswith("@@"):
                break
    match = re.match(r"^diff --git a/(.+?) b/(.+)$", header)
    return match.group(2).strip() if match else header


def _should_redact(path: str) -> bool:
    parts = tuple(path.split("/"))
    return any(_glob_match(parts, pattern) for pattern in REDACTED_DIFF_PATTERNS)


def _line_delta(section: str) -> tuple[int, int]:
    added = deleted = 0
    in_hunk = False
    for line in section.split("\n"):
        if line.startswith("@@"):
            in_hunk = True
        elif in_hunk and line.startswith("+"):
            added += 1
        elif in_hunk and line.startswith("-"):
            deleted += 1
    return added, deleted


def redact_noisy_diff(diff_text: str) -> tuple[str, tuple[RedactedDiffFile, ...]]:
    """Replace lockfile/generated-asset sections with a digest summary; keep the rest verbatim."""
    starts = [m.start() for m in _DIFF_HEADER.finditer(diff_text)]
    if not starts:
        return diff_text, ()
    pieces = [diff_text[: starts[0]]]
    redacted: list[RedactedDiffFile] = []
    for index, start in enumerate(starts):
        end = starts[index + 1] if index + 1 < len(starts) else len(diff_text)
        section = diff_text[start:end]
        path = _section_path(section)
        if not _should_redact(path):
            pieces.append(section)
            continue
        added, deleted = _line_delta(section)
        digest = hashlib.sha256(section.encode("utf-8", "surrogateescape")).hexdigest()
        summary = RedactedDiffFile(path, added, deleted, digest)
        redacted.append(summary)
        pieces.append(
            f"[redacted generated/lockfile diff] path={path} +{added} -{deleted} sha256={digest}\n"
        )
    return "".join(pieces), tuple(redacted)


def _fence(body: str, info: str = "") -> str:
    longest = max((len(run) for run in re.findall(r"`+", body)), default=0)
    ticks = "`" * max(3, longest + 1)
    newline = "" if body.endswith("\n") else "\n"
    return f"{ticks}{info}\n{body}{newline}{ticks}"


def _render_item(item: object) -> str:
    if isinstance(item, str):
        return item.strip()
    return json.dumps(item, sort_keys=True, default=str)


def _render_block(value: object) -> str:
    if isinstance(value, str):
        return _fence(value)
    return _fence(json.dumps(value, indent=2, sort_keys=True, default=str), "json")


def _canon_entries(canon_rules: Iterable[object]) -> tuple[list[str], list[str]]:
    kept: list[str] = []
    rejected: list[str] = []
    for rule in canon_rules:
        if isinstance(rule, Mapping):
            rule_id = str(rule.get("id", "")).strip().strip("[]")
            text = str(rule.get("text") or rule.get("summary") or "").strip()
            source = str(rule.get("source") or "").strip()
        else:
            raw = str(rule).strip()
            head, _, text = raw.partition(" ")
            rule_id, source = head.strip("[]"), ""
        if not _CANON_ID.match(rule_id):
            rejected.append(rule_id or _render_item(rule))
            continue
        line = f"- [{rule_id}] {text}".rstrip()
        kept.append(f"{line} ({source})" if source else line)
    return kept, rejected


def build_scoped_gate_brief(
    decision: GateTierDecision,
    diff_text: str,
    *,
    state_machine_audit: object = None,
    canon_rules: Iterable[object] = (),
    canon_manifest: str | None = None,
    prior_art: Sequence[object] = (),
    previous_fix_paths: Sequence[object] = (),
    codemap_context: object = None,
    branch: str | None = None,
    base_ref: str | None = None,
) -> ScopedGateBrief:
    """Render the reviewer packet for ``decision`` over ``diff_text``.

    Canon rules are kept only when their ID has canon shape (``FAM-NN``); the
    rest are listed as rejected rather than silently dropped.
    """
    scoped_diff, redacted = redact_noisy_diff(diff_text)
    canon_kept, canon_rejected = _canon_entries(canon_rules)

    lines = ["# Scoped gate brief", ""]
    if branch or base_ref:
        lines += [f"branch: {branch or '(unknown)'}", f"base_ref: {base_ref or '(unknown)'}", ""]

    lines += ["## Gate tier decision", ""]
    lines.append(f"- tier: {decision.tier} ({decision.tier_name})")
    lines.append(f"- computed_tier: {decision.computed_tier}")
    lines.append(f"- primary: {_render_item(decision.primary.to_dict()) if decision.primary else 'none'}")
    lines.append(f"- fallback: {_render_item(decision.fallback.to_dict()) if decision.fallback else 'none'}")
    lines.append(f"- registry_status: {decision.registry_status}")
    lines.append(f"- threat_model_status: {decision.threat_model_status}")
    lines.append(f"- state_machine_audit_clean: {decision.state_machine_audit_clean}")
    lines.append(f"- packages: {', '.join(decision.packages) or '(none)'}")
    lines.append(f"- non_test_files: {decision.non_test_files}; line_delta: {decision.line_delta}")
    if decision.downgrade_reason:
        lines.append(f"- downgrade_reason: {decision.downgrade_reason}")
    lines += ["", "### Reasons", ""]
    lines += [f"- {reason}" for reason in decision.reasons] or ["- (none)"]

    lines += ["", "## State-machine audit (`workbay audit-state-machines`)", ""]
    lines.append(_render_block(state_machine_audit) if state_machine_audit is not None else "(not supplied)")

    lines += ["", "## Heuristics Canon rules (verified)", ""]
    if canon_manifest:
        lines.append(f"manifest: {canon_manifest}")
    lines += canon_kept or ["(none supplied)"]
    if canon_rejected:
        lines.append(f"rejected (not canon-shaped): {', '.join(canon_rejected)}")

    lines += ["", "## Semantic prior art", ""]
    lines += [f"- {_render_item(item)}" for item in prior_art] or ["(none supplied)"]

    lines += ["", "## Previously attempted fix paths", ""]
    lines += [f"- {_render_item(item)}" for item in previous_fix_paths] or ["(none supplied)"]

    lines += ["", "## Codemap neighbourhood", ""]
    lines.append(_render_block(codemap_context) if codemap_context is not None else "(not supplied)")

    lines += ["", "## Redacted generated/lockfile diffs", ""]
    lines += [
        f"- {item.path}: +{item.added_lines} -{item.deleted_lines} sha256={item.sha256}" for item in redacted
    ] or ["(none)"]

    lines += ["", "## Diff", "", _fence(scoped_diff, "diff"), ""]
    return ScopedGateBrief("\n".join(lines), redacted, tuple(canon_rejected))
