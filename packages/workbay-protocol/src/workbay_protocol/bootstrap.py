"""Bootstrap install manifest schema (Schema #5 from founding implementation note).

The wire shape ``workbay-bootstrap`` writes to
``<target>/.workbay-overlay.json``. Captures the contract between
bootstrap and target repos so target-side guardrails (lint hoisted
paths, harness sync check, drift detectors) can validate against a
single typed shape rather than per-key heuristics.
"""

from __future__ import annotations

import json
from pathlib import Path, PurePosixPath
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    WithJsonSchema,
    field_validator,
    model_validator,
)
from pydantic.json_schema import SkipJsonSchema

from workbay_protocol import paths


Sha40 = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{40}$")]
Sha256Digest = Annotated[str, StringConstraints(pattern=r"^sha256:[0-9a-f]{64}$")]
PluginComponentName = Annotated[
    str,
    StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*$"),
]
PluginOverrideRelativePath = Annotated[
    str,
    StringConstraints(min_length=1),
    WithJsonSchema(
        {
            "type": "string",
            "minLength": 1,
            "not": {
                "anyOf": [
                    {"pattern": "^/"},
                    {"pattern": "(^|/)\\.\\.(/|$)"},
                    {"pattern": "^\\.?$"},
                    {"pattern": "\\\\"},
                ]
            },
        }
    ),
]


def _normalize_plugin_override_path(value: str) -> str:
    if "\\" in value:
        raise ValueError("override paths must use POSIX '/' separators")
    path = PurePosixPath(value)
    if path.is_absolute() or value == "." or ".." in path.parts:
        raise ValueError(
            "override paths must be relative and stay under the override root"
        )
    return path.as_posix()


class OverlaySurface(BaseModel):
    """A single overlay surface entry (e.g. skills, commands, hooks)."""

    model_config = ConfigDict(extra="allow")

    path: str = Field(
        description="Repo-relative surface path (e.g. '.claude/skills/handoff-lifecycle')."
    )
    source: Literal["shared", "local", "overlapping", "generated", "lifecycle"] = Field(
        description=(
            "Origin tier: 'shared' (symlinked from workbay-system), "
            "'local' (target-owned), 'overlapping' (target overrides shared), "
            "'generated' (per-agent surface produced by generate_agent_workflows.py "
            "during install — implementation note step 1), "
            "'lifecycle' (implementation note hoisted Make fragment + runner package "
            "— copied, not symlinked, so the consumer can run `make context` "
            "without the workbay-system packaging tree)."
        ),
    )


class StackSource(BaseModel):
    """Install-ledger source provenance for the package stack.

    ``resolved_from`` is required. ``ref`` / ``sha`` are recorded only when
    known: an unattested git claim (``{"resolved_from": "git"}``) is a legal
    derive-path output and must round-trip.
    """

    model_config = ConfigDict(extra="forbid")

    resolved_from: Literal["git", "local", "unknown"] = Field(
        description=(
            "How the stack packages were resolved: a git checkout, a local "
            "file:// install, or an unresolvable/index source."
        )
    )
    ref: str | None = Field(
        default=None,
        min_length=1,
        description="Requested revision (git) or source URL (local) when known.",
    )
    sha: Sha40 | None = Field(
        default=None,
        description="Resolved 40-char git commit id when known.",
    )


class OverlayConfigEntry(BaseModel):
    """A consumer-tool config that bootstrap wrote (e.g. .vscode/mcp.json).

    ``action`` is the string the install flow emits today
    (``created``, ``updated``, ``set``, ``unchanged``). Modeled as a
    free string rather than a Literal so the contract does not block
    bootstrap from introducing new actions before the protocol bumps.
    """

    model_config = ConfigDict(extra="allow")

    path: str
    action: str = Field(
        min_length=1,
        description="What bootstrap did to the config (e.g. 'created', 'updated', 'set', 'unchanged').",
    )


class PluginSkillOverride(BaseModel):
    """Override contract for one plugin skill body."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["replace", "patch", "disable", "add"]
    path: PluginOverrideRelativePath | None = None
    base_path: PluginOverrideRelativePath | None = None
    upstream_digest: Sha256Digest | None = None
    on_upstream_change: Literal["warn", "error", "ignore"] | None = None

    @field_validator("path", "base_path")
    @classmethod
    def validate_override_paths(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _normalize_plugin_override_path(value)

    @model_validator(mode="after")
    def validate_mode_fields(self) -> PluginSkillOverride:
        if self.mode in {"replace", "patch", "add"} and not self.path:
            raise ValueError("path is required when mode is replace, patch, or add")
        if self.mode in {"replace", "patch"} and self.upstream_digest is None:
            raise ValueError(
                "upstream_digest is required when mode is replace or patch"
            )
        if self.mode == "patch" and not self.base_path:
            raise ValueError("base_path is required when mode is patch")
        if self.mode != "patch" and self.base_path is not None:
            raise ValueError("base_path is only valid when mode is patch")
        return self


class PluginPortableCommandOverride(BaseModel):
    """Override contract for one portable command manifest entry."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["add"]
    path: PluginOverrideRelativePath

    @field_validator("path")
    @classmethod
    def validate_override_path(cls, value: str) -> str:
        return _normalize_plugin_override_path(value)




class PluginDocOverride(BaseModel):
    """Override contract for one rules or guides doc under the override root."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["add", "replace"]
    path: PluginOverrideRelativePath

    @field_validator("path")
    @classmethod
    def validate_override_path(cls, value: str) -> str:
        return _normalize_plugin_override_path(value)


class PluginClaudeSettingsHooksOverride(BaseModel):
    """Override contract for compositional Claude settings hooks."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["add", "override"]
    path: PluginOverrideRelativePath

    @field_validator("path")
    @classmethod
    def validate_override_path(cls, value: str) -> str:
        return _normalize_plugin_override_path(value)


class PluginMcpServerOverride(BaseModel):
    """Override contract for one MCP server entry in the plugin manifest."""

    model_config = ConfigDict(extra="forbid")

    mode: Literal["patch", "disable", "add"]
    patch_path: PluginOverrideRelativePath | None = None
    requires_trust_ack: bool = False

    @field_validator("patch_path")
    @classmethod
    def validate_patch_path(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _normalize_plugin_override_path(value)

    @model_validator(mode="after")
    def validate_mode_fields(self) -> PluginMcpServerOverride:
        if self.mode in {"patch", "add"} and not self.patch_path:
            raise ValueError("patch_path is required when mode is patch or add")
        return self


class PluginOverrideComponents(BaseModel):
    """Declared override components grouped by plugin surface kind."""

    model_config = ConfigDict(extra="forbid")

    skills: dict[PluginComponentName, PluginSkillOverride] = Field(default_factory=dict)
    mcp_servers: dict[PluginComponentName, PluginMcpServerOverride] = Field(
        default_factory=dict
    )
    portable_commands: dict[PluginComponentName, PluginPortableCommandOverride] = Field(
        default_factory=dict
    )
    claude_settings_hooks: dict[
        PluginComponentName, PluginClaudeSettingsHooksOverride
    ] = Field(default_factory=dict)
    rules: dict[PluginComponentName, PluginDocOverride] = Field(default_factory=dict)
    guides: dict[PluginComponentName, PluginDocOverride] = Field(default_factory=dict)


class PluginOverrideManifest(BaseModel):
    """Tracked, repo-owned plugin override manifest."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    plugin: PluginComponentName
    components: PluginOverrideComponents = Field(
        default_factory=PluginOverrideComponents
    )


class ReplaceCommandOp(BaseModel):
    model_config = ConfigDict(extra="forbid")

    op: Literal["replace_command"]
    value: str = Field(min_length=1)


class ReplaceArgsOp(BaseModel):
    model_config = ConfigDict(extra="forbid")

    op: Literal["replace_args"]
    value: list[str] = Field(min_length=1)


class AppendArgsOp(BaseModel):
    model_config = ConfigDict(extra="forbid")

    op: Literal["append_args"]
    value: list[str] = Field(min_length=1)


class UpsertEnvOp(BaseModel):
    model_config = ConfigDict(extra="forbid")

    op: Literal["upsert_env"]
    name: PluginComponentName
    value: str


class RemoveEnvOp(BaseModel):
    model_config = ConfigDict(extra="forbid")

    op: Literal["remove_env"]
    name: PluginComponentName


class DisableServerOp(BaseModel):
    model_config = ConfigDict(extra="forbid")

    op: Literal["disable_server"]


PluginMcpPatchOperation = Annotated[
    ReplaceCommandOp
    | ReplaceArgsOp
    | AppendArgsOp
    | UpsertEnvOp
    | RemoveEnvOp
    | DisableServerOp,
    Field(discriminator="op"),
]


class PluginMcpServerPatch(BaseModel):
    """Typed patch grammar for MCP server mutations in consumer overrides."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    target_server: PluginComponentName
    ops: list[PluginMcpPatchOperation] = Field(min_length=1)


class PluginAcceptUpstreamProvenance(BaseModel):
    """Recorded ``overrides accept-upstream`` event for one component."""

    model_config = ConfigDict(extra="forbid")

    previous_upstream_digest: Sha256Digest
    new_upstream_digest: Sha256Digest
    accepted_at: str = Field(min_length=1)


class PluginOverrideLockEntry(BaseModel):
    """Tracked provenance for one consumer-owned plugin override."""

    model_config = ConfigDict(extra="forbid")

    component_kind: Literal[
        "skill",
        "command",
        "portable_command",
        "mcp_server",
        "claude_settings_hooks",
        "rules",
        "guides",
    ]
    name: PluginComponentName
    mode: Literal["replace", "disable", "add", "patch", "override"]
    local_path: str | None = None
    base_path: str | None = None
    patch_path: str | None = None
    upstream_digest: Sha256Digest | None = None
    last_accept_upstream: PluginAcceptUpstreamProvenance | None = None


class PluginOverrideLock(BaseModel):
    """Source-controlled lockfile for plugin overrides."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    plugin: PluginComponentName
    base_remote_sha: Sha40
    components: list[PluginOverrideLockEntry] = Field(default_factory=list)


class PluginEffectiveLockEntry(BaseModel):
    """Generated receipt entry for one component in the effective plugin tree."""

    model_config = ConfigDict(extra="forbid")

    component_kind: Literal[
        "skill",
        "command",
        "portable_command",
        "mcp_server",
        "claude_settings_hooks",
        "rules",
        "guides",
    ]
    name: PluginComponentName
    mode: Literal["replace", "disable", "add", "patch", "override", "passthrough"]
    effective_digest: Sha256Digest
    status: Literal["stale", "merge_conflict"] | None = None
    override_path: str | None = None
    recorded_upstream_digest: Sha256Digest | None = None
    current_base_digest: Sha256Digest | None = None
    # ``effective_digest`` and ``current_base_digest`` hash the composer's
    # unprojected bytes. These hash the same text with the emitted tree's
    # link projection applied, the space ``overrides relock`` /
    # ``accept-upstream`` record ``upstream_digest`` in. Set only on an
    # override entry; a writer omits them when unset.
    current_base_projected_digest: Sha256Digest | None = None
    effective_projected_digest: Sha256Digest | None = None


class PluginEffectiveLock(BaseModel):
    """Generated receipt describing the composed effective plugin tree."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    plugin: PluginComponentName
    base_remote_sha: Sha40
    effective_root: str = Field(min_length=1)
    components: list[PluginEffectiveLockEntry] = Field(default_factory=list)


class EmbeddingsOperatorPolicy(BaseModel):
    """Persisted operator embeddings policy (implementation note E1).

    Distinct from ``embeddings_mode``, which remains the install receipt.
    ``policy_revision`` is monotonic. ``origin`` records how the policy
    was chosen; omitted history cannot be recovered as explicit intent.
    """

    model_config = ConfigDict(extra="allow")

    embeddings_policy: Literal["off", "preferred", "required"]
    reinjection_policy: Literal["off", "on"]
    policy_revision: int = Field(ge=1)
    origin: Literal["explicit", "migrated", "default"]
    intent: Literal["known", "unknown"]


class EmbeddingsInferenceReceipt(BaseModel):
    """Additive inference evidence; never a substitute for operator policy."""

    model_config = ConfigDict(extra="allow")

    model_id: str | None = None
    revision: str | None = None
    artifact_digests: dict[str, str] | None = None
    runtime_version: str | None = None
    probe_version: str | None = None
    verified_at: str | None = None
    probe_result: str | None = None


def _is_unset(value: object) -> bool:
    return value is None


def _drop_schema_default(schema: dict[str, object]) -> None:
    # The Python-side None marks "absent"; it is not a wire value, so the
    # schema advertises no null default.
    schema.pop("default", None)


# An absent policy field is unset. An explicit null is refused by the model,
# the generated schema and load_remote_exec_mode alike, and a dump omits unset
# fields instead of writing null.
class RemoteExecModePolicy(BaseModel):
    """Strict repository defaults for remote execution; absence keeps attached."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    default: Literal["attached", "detached"] | SkipJsonSchema[None] = Field(
        default=None, exclude_if=_is_unset, json_schema_extra=_drop_schema_default
    )
    per_backend: dict[str, Literal["attached", "detached"]] = Field(default_factory=dict)

    @field_validator("default", mode="before")
    @classmethod
    def validate_present_default(cls, value: object) -> object:
        if value not in ("attached", "detached"):
            raise ValueError("remote_exec_mode.default must be exactly attached or detached")
        return value


# Backends whose remote turns run detached by default on the detached control
# plane: the local host keeps no attached remote_exec process per turn (VRE-06
# host-flip receipt: 0.0 MB detached vs 5.87 MB attached).
DETACHED_CONTROL_PLANE_BACKENDS: frozenset[str] = frozenset(
    {"agy-remote", "claude-api-remote", "claude-remote", "codex-remote", "cursor-remote"}
)

# Host-level budget of WorkBay-managed MCP stdio servers for the lean profile,
# and the only managed servers that profile keeps. ``control_plane_profile`` is
# a staged declaration: install/update do not enforce it yet, so these values
# drive the doctor preview and the host census, not live config writes.
MCP_FOOTPRINT_BUDGET_DEFAULT = 2
LEAN_CONTROL_PLANE_MCP_SERVERS: tuple[str, ...] = ("workbay-handoff-mcp", "workbay-orchestrator-mcp")

ControlPlaneProfile = Literal["standard", "detached_lean"]


def default_detached_remote_exec_mode() -> RemoteExecModePolicy:
    """Return the detached control-plane policy: every known remote backend detached.

    The policy is a value only; nothing here writes it to a live manifest.
    """
    return RemoteExecModePolicy(
        default="detached",
        per_backend={backend: "detached" for backend in sorted(DETACHED_CONTROL_PLANE_BACKENDS)},
    )


class BootstrapManifest(BaseModel):
    """Top-level shape of ``.workbay-overlay.json``.

    Validated on write by ``workbay-bootstrap.install`` so the file
    cannot drift silently. Consumers (drift detectors, doctor commands)
    parse the same model on read.
    """

    model_config = ConfigDict(extra="allow")

    schema_version: int = Field(ge=1, description="Manifest schema version.")
    source_kind: Literal["git_overlay", "package", "worktree"] = Field(
        default="git_overlay",
        description=(
            "Overlay delivery source: 'git_overlay' (a clone checked out at "
            "remote_ref), 'package' (an installed workbay-system "
            "distribution), or 'worktree' (the repo's own working tree / "
            "HEAD). Defaults to 'git_overlay' so manifests written "
            "before internal validate unchanged."
        ),
    )
    remote_url: str | None = Field(default=None, min_length=1)
    remote_ref: str | None = Field(default=None, min_length=1)
    remote_sha: Sha40 | None = Field(
        default=None,
        description="Resolved 40-char git SHA at install time (git_overlay source).",
    )
    package_version: str | None = Field(
        default=None,
        description="Installed workbay-system distribution version (package source).",
    )
    stack_distribution: str | None = Field(
        default=None,
        description=(
            "Meta-package anchor distribution recorded by package-source "
            "install/update when it is installed (implementation note: "
            "'workbay'). None for legacy/pre-stack installs."
        ),
    )
    stack_version: str | None = Field(
        default=None,
        description=(
            "Installed version of the stack anchor distribution at "
            "install/update time (package source only)."
        ),
    )
    stack_members: dict[str, str] | None = Field(
        default=None,
        description=(
            "Mapping of stack member distribution name -> exact version "
            "pinned by the installed anchor's metadata. Doctor compares the "
            "live environment against this expectation (stack_drift)."
        ),
    )
    stack_source: StackSource | None = Field(
        default=None,
        description=(
            "Source provenance for the package stack (requested ref, resolved "
            "SHA, and how it was obtained) so 'is this really vX.Y.Z?' is "
            "answerable from the ledger. None for git_overlay/worktree "
            "installs and for older package manifests that predate the field."
        ),
    )
    remote_exec_mode: RemoteExecModePolicy | SkipJsonSchema[None] = Field(
        default=None,
        exclude_if=_is_unset,
        json_schema_extra=_drop_schema_default,
        description=(
            "Repository remote execution policy. Absent means no policy "
            "(built-in attached); an explicit null is refused."
        ),
    )
    control_plane_profile: ControlPlaneProfile | SkipJsonSchema[None] = Field(
        default=None,
        exclude_if=_is_unset,
        json_schema_extra=_drop_schema_default,
        description=(
            "Reserved, staged control-plane footprint profile. The schema "
            "accepts it now, but install and update do NOT enforce it yet: "
            "setting 'detached_lean' alone does not trim managed MCP servers "
            "or change remote_exec_mode until a later integration wires the "
            "profile into install. 'detached_lean' is meant to keep at most "
            "two managed MCP servers (workbay-handoff-mcp, "
            "workbay-orchestrator-mcp); 'standard' keeps the full managed set. "
            "doctor reports an explicit 'detached_lean' as not yet enforced. "
            "Absent means standard; an explicit null is refused."
        ),
    )
    surfaces: list[OverlaySurface] = Field(default_factory=list)
    configs: list[OverlayConfigEntry] = Field(default_factory=list)
    mcp_servers: list[str] = Field(
        default_factory=list,
        description=(
            "Sorted list of managed MCP server names bootstrap last wrote "
            "into ``.mcp.json`` / ``.vscode/mcp.json`` / ``.codex/config.toml``. "
            "Read by ``sync_mcp_configs(prune_removed_managed=True)`` as the "
            "authoritative previously-managed provenance so third-party "
            "launchers in those files are preserved across syncs."
        ),
    )
    plugin_overrides_path: str | None = Field(
        default=None,
        description=(
            "Optional explicit plugin override root recorded by bootstrap so "
            "later doctor/update/repair runs can reuse a non-default internal "
            "override location."
        ),
    )
    execution_mode: Literal["local_ok", "remote_only"] = Field(
        default="local_ok",
        description=(
            "Offload execution policy recorded at install time. 'remote_only' "
            "(install --with-remote) declares that subagent implementation "
            "work must dispatch to the remote gate backend; 'local_ok' — the "
            "default, and the value assumed when the field is absent from an "
            "older manifest — keeps local offload allowed."
        ),
    )
    embeddings_mode: Literal["unspecified", "verified", "disabled"] = Field(
        default="unspecified",
        description=(
            "Semantic-embeddings capability recorded at install time. "
            "'verified' (install --with-embeddings) means the [embeddings] "
            "extra and digest pin were hard-verified at install, so semantic "
            "features may rely on them; 'disabled' (install --no-embeddings) "
            "means the operator opted out; 'unspecified' — the default, and "
            "the value assumed when the field is absent from an older "
            "manifest — preserves best-effort provisioning behavior. "
            "Historical 'verified' is a provisioning receipt, not a promise "
            "of current inference."
        ),
    )
    embeddings_operator_policy: EmbeddingsOperatorPolicy | None = Field(
        default=None,
        description=(
            "Operator embeddings/reinjection policy (implementation note E1). None when "
            "an older ledger has not been migrated. Distinct from "
            "embeddings_mode, which remains the install receipt enum."
        ),
    )
    embeddings_inference_receipt: EmbeddingsInferenceReceipt | None = Field(
        default=None,
        description=(
            "Additive current-inference receipt (model identity, digests, "
            "probe). Absent until real verification evidence exists; enable "
            "must not manufacture this field."
        ),
    )
    codemap_mode: Literal["enforced", "available", "off"] | None = Field(
        default=None,
        description=(
            "Codemap-first source-discovery policy recorded at install time. "
            "'enforced' refuses source discovery in favor of codemap; "
            "'available' allows with an advisory; 'off' allows. None when "
            "omitted from an older ledger — omission is not explicit "
            "available or off. Typed reads live in capability_mode."
        ),
    )

    @field_validator("remote_exec_mode", mode="before")
    @classmethod
    def _refuse_null_remote_exec_mode(cls, value: object) -> object:
        if value is None:
            raise ValueError("remote_exec_mode must be a policy object; omit the key for no policy")
        return value

    @field_validator("control_plane_profile", mode="before")
    @classmethod
    def _refuse_null_control_plane_profile(cls, value: object) -> object:
        if value is None:
            raise ValueError("control_plane_profile must be a profile name; omit the key for standard")
        return value

    @model_validator(mode="after")
    def _check_source_provenance(self) -> "BootstrapManifest":
        """Each delivery source requires its own provenance fields.

        ``git_overlay`` (the default, so pre-internal manifests keep
        validating) requires the git ``remote_*`` triple; ``package`` requires
        the installed distribution ``package_version``. A worktree's HEAD
        can be recorded in its local receipt after install.
        """
        if self.source_kind == "git_overlay":
            missing = [
                name
                for name in ("remote_url", "remote_ref", "remote_sha")
                if not getattr(self, name)
            ]
            if missing:
                raise ValueError("git_overlay manifest requires " + ", ".join(missing))
        elif self.source_kind == "package" and not self.package_version:
            raise ValueError("package manifest requires package_version")
        return self


def _read_manifest_capability(repo_root: Path | str, field: str) -> str | None:
    """Best-effort read of one capability field from the bootstrap manifest.

    Capability readers must be rollback-safe in both directions: a missing
    manifest, unreadable JSON, or an unknown/missing field value never raises —
    consumers fall back to the field's pre-flag default so an old build reading
    a new ledger (and vice versa) degrades to prior behavior.
    """
    root = Path(repo_root)
    for name in paths.MANIFEST_NAME_PRECEDENCE:
        candidate = root / name
        try:
            raw = candidate.read_text(encoding="utf-8")
        except OSError:
            continue
        try:
            data = json.loads(raw)
        except ValueError:
            return None
        if isinstance(data, dict):
            value = data.get(field)
            return value if isinstance(value, str) else None
        return None
    return None


def load_remote_exec_mode(repo_root: Path | str) -> RemoteExecModePolicy | None:
    """Read and validate the entire selected remote policy, failing closed.

    Only a missing manifest or absent key is unconfigured. Malformed JSON,
    unreadable files and invalid entries on any backend refuse, even when an
    environment override would otherwise win. Manifest precedence matches
    ``load_execution_mode``.
    """
    for name in paths.MANIFEST_NAME_PRECEDENCE:
        candidate = Path(repo_root) / name
        try:
            raw = candidate.read_text(encoding="utf-8")
        except FileNotFoundError:
            continue
        except (OSError, UnicodeError) as exc:
            raise ValueError(f"remote_exec_mode: cannot read {candidate}: {exc}") from exc
        try:
            data = json.loads(raw)
        except ValueError as exc:
            raise ValueError(f"remote_exec_mode: invalid JSON in {candidate}") from exc
        if not isinstance(data, dict):
            raise ValueError(f"remote_exec_mode: manifest must be an object: {candidate}")
        if "remote_exec_mode" not in data:
            return None
        try:
            return RemoteExecModePolicy.model_validate(data["remote_exec_mode"])
        except ValueError as exc:
            raise ValueError(f"remote_exec_mode: invalid policy in {candidate}: {exc}") from exc
    return None


def load_execution_mode(repo_root: Path | str) -> Literal["local_ok", "remote_only"]:
    """Read the install-time offload execution policy for ``repo_root``.

    The single sanctioned reader for ``execution_mode`` — dispatch-side
    consumers (orchestrator offload defaults/refusal) call this instead of
    parsing the ledger ad hoc. Any value other than a literal ``remote_only``
    (including a missing manifest or field) reads as ``local_ok``.

    This adapter keeps its fail-open mapping and is not the 64 KiB typed
    reader; ``load_codemap_mode`` in ``capability_mode`` consumes ModeRead.
    """
    value = _read_manifest_capability(repo_root, "execution_mode")
    return "remote_only" if value == "remote_only" else "local_ok"


def load_embeddings_mode(
    repo_root: Path | str,
) -> Literal["unspecified", "verified", "disabled"]:
    """Read the install-time semantic-embeddings capability for ``repo_root``.

    The single sanctioned reader for ``embeddings_mode`` — semantic features
    gate hard reliance on embeddings on ``verified``. Any value other than the
    known literals (including a missing manifest or field) reads as
    ``unspecified``.
    """
    value = _read_manifest_capability(repo_root, "embeddings_mode")
    return value if value in ("verified", "disabled") else "unspecified"


def load_stack_source(repo_root: Path | str) -> dict[str, str] | None:
    """Read install-ledger stack provenance for ``repo_root``.

    The single sanctioned reader for ``stack_source``. Missing manifest,
    unreadable JSON, absent field, or a value that fails the wire shape
    never raises: consumers treat ``None`` as "provenance unrecorded" so
    an old build reading a new ledger (and vice versa) degrades rather
    than crashing.
    """
    # Import lazily: the view uses the package's manifest-name export, which
    # is initialized after this schema module.
    from workbay_protocol.bootstrap_ledger_view import load_ledger_view

    root = Path(repo_root)
    for name in paths.MANIFEST_NAME_PRECEDENCE:
        try:
            data = load_ledger_view(root, manifest_name=name)
        except OSError:
            continue
        except ValueError:
            return None
        if not isinstance(data, dict) or "stack_source" not in data:
            return None
        try:
            parsed = StackSource.model_validate(data["stack_source"])
        except Exception:  # noqa: BLE001 - capability readers never raise
            return None
        dumped = parsed.model_dump(exclude_none=True)
        resolved = dumped.get("resolved_from")
        if not isinstance(resolved, str):
            return None
        out: dict[str, str] = {"resolved_from": resolved}
        ref = dumped.get("ref")
        sha = dumped.get("sha")
        if isinstance(ref, str) and ref:
            out["ref"] = ref
        if isinstance(sha, str) and sha:
            out["sha"] = sha
        return out
    return None
