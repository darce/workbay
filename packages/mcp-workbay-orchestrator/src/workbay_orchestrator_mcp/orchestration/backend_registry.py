import importlib
import io
import logging
import math
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import Any, Callable, Literal

from workbay_protocol import reasoning_effort as model_routing
from workbay_protocol.remote_probe import probe_remote_gate as probe_gate_readiness
from workbay_protocol.remote_probe import resolve_remote_gate_host

from workbay_orchestrator_mcp.orchestration.agy_lane_config import (
    AGY_LIST_MODELS_ARGV,
    AGY_REMOTE_ALLOWED_MODELS,
    AGY_REMOTE_BIN,
    AGY_USAGE_PROBE_TIMEOUT_S,
    DEFAULT_AGY_MODEL,
    TRACKED_AGY_MODEL,
    WORKBAY_AGY_MODEL_ENV,
    probe_remote_agy_usage,
)
from workbay_orchestrator_mcp.orchestration.backend_adapter import BackendAdapter
from workbay_orchestrator_mcp.orchestration.codex_lane_config import (
    CODEX_ALLOWED_MODELS,
    CODEX_LIST_MODELS_ARGV,
    CODEX_MODEL_TIERS,
    CODEX_PROBE_MODEL_ARGV,
    CODEX_REMOTE_BIN,
    DEFAULT_CODEX_MODEL,
    TRACKED_CODEX_MODEL,
    WORKBAY_CODEX_MODEL_ENV,
    codex_cli_meets_minimum,
    parse_codex_cli_version,
)
from workbay_orchestrator_mcp.orchestration.codex_lane_config import (
    codex_cli_version_pin as _codex_cli_version_pin,
)
from workbay_orchestrator_mcp.orchestration.cursor_lane_config import (
    CURSOR_LIST_MODELS_ARGV,
    CURSOR_REMOTE_ALLOWED_MODELS,
    CURSOR_REMOTE_BIN,
    DEFAULT_CURSOR_MODEL,
    TRACKED_CURSOR_MODEL,
    WORKBAY_CURSOR_MODEL_ENV,
)
from workbay_orchestrator_mcp.orchestration.env_file_path import _validate_env_file
from workbay_orchestrator_mcp.orchestration.grok_lane_config import (
    DEFAULT_GROK_MODEL,
    GROK_LIST_MODELS_ARGV,
    GROK_REMOTE_BIN,
    TRACKED_GROK_MODEL,
    WORKBAY_GROK_MODEL_ENV,
)
from workbay_orchestrator_mcp.orchestration.host_resources import COST_HEAVY, COST_REMOTE, COST_REMOTE_API
from workbay_orchestrator_mcp.orchestration.openrouter_lane_config import (
    DEFAULT_OPENROUTER_MODEL,
    OPENROUTER_ALLOWED_MODELS,
    OPENROUTER_CREDITS_URL,
    OPENROUTER_ENV_FILE,
    OPENROUTER_KEY_INFO_URL,
    OPENROUTER_MIN_REMAINING_USD,
    TRACKED_OPENROUTER_MODEL,
    WORKBAY_OPENROUTER_API_KEY_ENV,
    WORKBAY_OPENROUTER_MODEL_ENV,
)
from workbay_orchestrator_mcp.orchestration.probe_deadline import (
    DEFAULT_PROBE_TIMEOUT_S,
    PROBE_TIMEOUT_ENV,
    probe_deadline_from_env,
)

_LOGGER = logging.getLogger(__name__)


class ProbeRootUnresolvedError(RuntimeError):
    """Remote probe configuration could not be anchored to a consumer workspace."""

    code = "probe_root_unresolved"

    def __init__(self, searched: Sequence[Path | str] = ()) -> None:
        self.searched = tuple(str(path) for path in searched)
        super().__init__(f"{self.code}{{searched={list(self.searched)!r}}}")


@dataclass(frozen=True)
class TokenTelemetryPresentation:
    """Presentation for a backend's non-token alternate meter, if any.

    The all-``None`` form explicitly requests the neutral unavailable label.
    Alternate meters must declare all three display fields so a new meter is
    never silently hidden or mislabeled as observed tokens.
    """

    usage_source: str | None = None
    total_key: str | None = None
    pending_reason: str | None = None

    def __post_init__(self) -> None:
        values = (self.usage_source, self.total_key, self.pending_reason)
        if any(value is None for value in values) and any(value is not None for value in values):
            raise ValueError(
                "alternate token telemetry presentation requires usage_source, total_key, and pending_reason"
            )
        if any(value is not None and not value.strip() for value in values):
            raise ValueError("token telemetry presentation fields must be non-empty when provided")


# Exact allow-list for the read-only pre-redispatch snapshot. In particular,
# the debug log remains the one existing log artifact; rescue must never widen
# what is retained because it may contain credentials.
REMOTE_RETAINED_ARTIFACT_ALIASES = (
    (".grok-result.json", "result.json"),
    (".agent-stream.jsonl", "agent-stream.jsonl"),
    (".grok-phases.json", "phases.json"),
    (".workbay-source-provenance.json", "source-provenance.json"),
    ("untracked.txt", "untracked.txt"),
    (".grok-debug.log", "debug.log"),
    (".grok-selfverify.json", "selfverify.json"),
    ("uncommitted-remainder.patch", "uncommitted-remainder.patch"),
)

_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION = TokenTelemetryPresentation()


@dataclass(frozen=True)
class BackendCapabilities:
    is_available: bool = False
    supports_structured_output: bool = False
    supports_sandbox: bool = False
    supports_sync_turn: bool = False
    supports_reasoning_effort: bool = False
    preflight_tokenizer_family: str | None = None
    # Whether this backend reliably emits per-turn token usage that reaches
    # WorkerRunContext.cumulative_tokens. Only telemetry-capable backends are
    # subject to the offload token-budget hard-error on a zero-token turn; a
    # backend that cannot self-meter is governed by the turn-count + deadline
    # bounds instead (internal). Defaults True to
    # preserve strict governance; a backend known not to emit usage (grok-cli)
    # declares False so a working turn is not mislabeled a contract violation.
    supports_token_telemetry: bool = True
    # grok-family CLI worker: no per-turn API token telemetry, governed by
    # token_budget-derived cycle bounds (max_turns/timeout) + a per-turn kill
    # switch. Routes M6 cycle-governance without a hardcoded backend literal.
    supports_token_budget_cycle_bounds: bool = False
    # Backend whose adapter takes a bare ``timeout`` ctor kwarg and NO grok
    # kwargs — the wall-clock-only family (cursor-cli). Declared separately
    # because ``supports_token_budget_cycle_bounds`` is overloaded: it means
    # both "derive cycle bounds" AND "construct with grok kwargs
    # (grok_bin/grok_args/max_turns)". A wall-clock-only backend needs the first
    # without the second, and conflating them meant its derived timeout was
    # computed, advertised in preflight governance, and then never passed to the
    # adapter — a bound that reads as enforced while the ctor default silently
    # applied instead. This is the adapter-family routing the call sites' own
    # coupling notes said was missing.
    supports_adapter_timeout_bounds: bool = False
    # Whether this backend runs the lane's TEST_CMD (self-verify) OFF-BOX on the
    # same remote host as the agent and captures the outcome into
    # BackendResult.off_box_self_verify. When True the worker CONSUMES that
    # captured result rather than re-running the suite locally in a venv-less
    # linked worktree (which exits 127) — REF-20 / OBS-08. grok-remote today,
    # codex-remote next; a declared capability, never a backend-name check (REF-24).
    runs_self_verify_off_box: bool = False
    # Whether the SSH offload dispatcher may select this backend. COST_REMOTE
    # also covers adapters admitted through their own coordinator transport.
    dispatchable_off_box: bool = False
    # Whether the execution environment provisions ``<lane-root>/.venv`` before
    # the worker reads its prompt. This is an environment guarantee, not a
    # routing permission; keep it separate from ``dispatchable_off_box``.
    provisions_lane_venv: bool = False
    # Presentation for a non-token alternate meter. A telemetry-free backend
    # must explicitly declare either an alternate meter or neutral unavailable
    # presentation; the dispatcher does not keep backend-specific display data.
    token_telemetry_presentation: TokenTelemetryPresentation | None = None
    # Remote adapter artifacts accepted by the nonce-scoped rescue probe and
    # their safe local snapshot aliases. ``None`` means this adapter has no
    # retained-artifact contract.
    retained_artifact_aliases: tuple[tuple[str, str], ...] | None = None


# Whole-token grammars for AuthPort fields that are substituted into the remote
# bash probes (implementation note S2). Every token is emitted unquoted or inside a
# double-quoted "$HOME/..." expansion, so none may carry shell metacharacters.
_AUTH_ENV_VAR_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")
_AUTH_STATUS_ARGV_TOKEN_RE = re.compile(r"^[A-Za-z0-9._=+:@/-]+$")
# VM-relative (``.local/bin/x``), ``~/``-relative or absolute; same charset as
# env_file. A trailing ``/`` is refused (S2-L-03): it names a directory, not a
# binary, and would leave the device_login marker prefix empty.
_AUTH_BINARY_RE = re.compile(r"^(?:~/|/)?[A-Za-z0-9._+][A-Za-z0-9._+/-]*(?<!/)$")
# Key-info URL for an env_file port's authenticated step (implementation note S4). It is
# emitted inside double quotes in the probe, so: https only (a bearer never
# travels in clear), and no ``$``, backtick, quote, backslash or whitespace.
_AUTH_KEY_INFO_URL_RE = re.compile(r"^https://[A-Za-z0-9][A-Za-z0-9._/:?=&%+-]*$")


@dataclass(frozen=True)
class AuthPort:
    """Declared credential port for an off-box backend (implementation note S1).

    ``env_file`` kind: the VM sources ``env_file`` to export ``env_var``.
    ``device_login`` kind: a login ``artifact`` (file/dir under the VM $HOME)
    must exist. ``binary`` is VM-relative (e.g. ``.local/bin/codex``);
    ``status_argv`` is a headless auth check — empty means the port can only
    report ``unverified`` unless the port declares a ``key_info_url``.

    ``key_info_url`` (env_file only, implementation note S4): the authenticated step is
    a bearer-on-stdin ``curl`` to this URL run on the VM; the JSON reply's
    ``data.limit`` / ``data.limit_remaining`` / ``data.usage`` decide 0 / 15
    (``min_remaining_usd`` is the policy floor, passed into the rendered
    script from the port so there is one source).

    ``credits_url`` (env_file only, requires ``key_info_url``): a second
    bearer-on-stdin ``curl`` after a successful key-info parse, to the
    account credit pool. ``data.total_credits - data.total_usage`` is the
    spendable balance the 402 names; ``is_free_tier: true`` on the already-
    fetched key-info body is also budget-exhausted. Same https / no-shell-
    metacharacter grammar as ``key_info_url`` (reuse ``_AUTH_KEY_INFO_URL_RE``).
    """

    kind: Literal["env_file", "device_login"]
    binary: str
    env_file: str | None = None
    env_var: str | None = None
    artifact: str | None = None  # device_login only
    status_argv: tuple[str, ...] = ()
    key_info_url: str | None = None  # env_file only
    min_remaining_usd: float | None = None  # requires key_info_url
    credits_url: str | None = None  # env_file only; requires key_info_url
    # Variables the agent env contract must clear before invoking this port.
    # The generic status renderer applies the same list before its auth check.
    env_unset_vars: tuple[str, ...] = ()
    # Optional scratch config directory for status commands that persist state.
    status_temp_dir_env: str | None = None
    # Optional JSON status contract. Expectations are checked after a successful
    # status command; the designated method field is included in refusal markers.
    status_json_requirements: tuple[tuple[str, str | bool], ...] = ()
    status_json_method_field: str | None = None

    def __post_init__(self) -> None:
        if self.kind not in ("env_file", "device_login"):
            raise ValueError(f"AuthPort.kind must be 'env_file' or 'device_login', got {self.kind!r}")
        if not isinstance(self.binary, str) or not self.binary:
            raise ValueError("AuthPort.binary must be a non-empty VM-relative path")
        if "\0" in self.binary or not _AUTH_BINARY_RE.fullmatch(self.binary):
            raise ValueError(f"AuthPort.binary not whole-token safe: {self.binary!r}")
        if not isinstance(self.status_argv, tuple):
            raise ValueError("AuthPort.status_argv must be a tuple of str tokens")
        for token in self.status_argv:
            if not isinstance(token, str) or not _AUTH_STATUS_ARGV_TOKEN_RE.fullmatch(token):
                raise ValueError(f"AuthPort.status_argv token not whole-token safe: {token!r}")
        if not isinstance(self.env_unset_vars, tuple):
            raise ValueError("AuthPort.env_unset_vars must be a tuple of environment variable names")
        for name in self.env_unset_vars:
            if not isinstance(name, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", name):
                raise ValueError(f"AuthPort.env_unset_vars contains an invalid name: {name!r}")
        if self.status_temp_dir_env is not None and not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", self.status_temp_dir_env):
            raise ValueError(f"AuthPort.status_temp_dir_env is invalid: {self.status_temp_dir_env!r}")
        if not isinstance(self.status_json_requirements, tuple):
            raise ValueError("AuthPort.status_json_requirements must be a tuple of field/value pairs")
        json_fields: set[str] = set()
        for requirement in self.status_json_requirements:
            if (
                not isinstance(requirement, tuple)
                or len(requirement) != 2
                or not isinstance(requirement[0], str)
                or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", requirement[0])
                or not isinstance(requirement[1], (str, bool))
            ):
                raise ValueError(f"AuthPort.status_json_requirements has an invalid entry: {requirement!r}")
            if requirement[0] in json_fields:
                raise ValueError(f"AuthPort.status_json_requirements repeats field {requirement[0]!r}")
            json_fields.add(requirement[0])
        if self.status_json_method_field is not None:
            if self.status_json_method_field not in json_fields:
                raise ValueError("AuthPort.status_json_method_field must name a required JSON field")
        elif self.status_json_requirements:
            raise ValueError("AuthPort JSON status requirements need a status_json_method_field")
        if self.kind == "env_file":
            if not self.env_file or not self.env_var:
                raise ValueError("env_file AuthPort requires both env_file and env_var")
            if not _AUTH_ENV_VAR_RE.fullmatch(self.env_var):
                raise ValueError(f"env_file AuthPort env_var must match ^[A-Z_][A-Z0-9_]*$: {self.env_var!r}")
            if self.artifact is not None:
                raise ValueError("env_file AuthPort must not set artifact (device_login only)")
            # Same regex as backend_spec.AgentSpec.env_file (DATA-14): one validator.
            _validate_env_file(self.env_file)
            if self.key_info_url is not None:
                if not isinstance(self.key_info_url, str) or not _AUTH_KEY_INFO_URL_RE.fullmatch(self.key_info_url):
                    raise ValueError(
                        f"AuthPort.key_info_url must be an https URL with no shell metacharacters: {self.key_info_url!r}"
                    )
                if self.status_argv:
                    raise ValueError(
                        "AuthPort.key_info_url and status_argv are alternative authenticated steps; declare one"
                    )
                if (
                    isinstance(self.min_remaining_usd, bool)
                    or not isinstance(self.min_remaining_usd, (int, float))
                    or not math.isfinite(self.min_remaining_usd)
                    or self.min_remaining_usd < 0
                ):
                    raise ValueError(
                        f"AuthPort.key_info_url requires a finite non-negative min_remaining_usd, got {self.min_remaining_usd!r}"
                    )
            elif self.min_remaining_usd is not None:
                raise ValueError("AuthPort.min_remaining_usd requires key_info_url")
            if self.credits_url is not None:
                if self.key_info_url is None:
                    raise ValueError("AuthPort.credits_url requires key_info_url")
                if not isinstance(self.credits_url, str) or not _AUTH_KEY_INFO_URL_RE.fullmatch(self.credits_url):
                    raise ValueError(
                        f"AuthPort.credits_url must be an https URL with no shell metacharacters: {self.credits_url!r}"
                    )
                if self.status_argv:
                    raise ValueError(
                        "AuthPort.credits_url and status_argv are alternative authenticated steps; declare one"
                    )
        else:
            if self.key_info_url is not None or self.min_remaining_usd is not None or self.credits_url is not None:
                raise ValueError("device_login AuthPort must not set key_info_url/min_remaining_usd/credits_url")
            if self.env_file is not None or self.env_var is not None:
                raise ValueError("device_login AuthPort must not set env_file/env_var")
            if not self.artifact:
                raise ValueError("device_login AuthPort requires artifact")
            # Same path grammar as env_file: whole-token safe, no shell metacharacters.
            _validate_env_file(self.artifact)
        # S2-L-03: the probe's stdout markers are ``<PREFIX>_AUTH_OK`` etc.; an
        # empty prefix would render bare ``_AUTH_OK`` markers. Refuse at
        # declaration time rather than at render time.
        if not self.marker_prefix():
            raise ValueError(
                f"AuthPort marker prefix would be empty (env_var={self.env_var!r}, binary={self.binary!r})"
            )

    def marker_prefix(self) -> str:
        """Uppercase token for the probe's stdout markers (``<PREFIX>_AUTH_OK`` ...).

        env_file ports derive it from the key variable with a trailing ``_API_KEY``
        stripped (``CURSOR_API_KEY`` -> ``CURSOR``, preserving the pre-0208 cursor
        markers byte-for-byte); device_login ports use the binary basename.
        """
        if self.kind == "env_file" and self.env_var:
            return self.env_var.removesuffix("_API_KEY")
        basename = self.binary.rsplit("/", 1)[-1]
        return re.sub(r"[^A-Z0-9]", "_", basename.upper())

    def require_env_file(self) -> str:
        """Return ``env_file`` for an env_file-kind port; raise otherwise (narrows str | None)."""
        if self.kind != "env_file" or self.env_file is None:
            raise ValueError(f"AuthPort kind={self.kind!r} has no env_file")
        return self.env_file


@dataclass(frozen=True)
class BackendSpec:
    kind: str
    adapter_path: str
    description: str
    module: str | None = None
    capabilities: BackendCapabilities = field(default_factory=BackendCapabilities)
    # Host-memory admission cost class (internal D1). A
    # remote-API CLI driver (inference off-box, small local RSS) declares
    # COST_REMOTE_API so it is sized on a small footprint yet still thrash-gated;
    # genuinely in-process workers stay COST_HEAVY.
    cost_class: str = COST_HEAVY
    # Declared model-family identity for reviewer complementarity (internal).
    # Never derived by string-splitting the backend name — that mis-families
    # copilot-host / structured-turn / local-model-openai and reintroduces
    # name-keyed routing (REF-24). Group siblings that share a model vendor
    # (grok-remote+grok-cli, codex-cli+codex-subagent); keep grok/codex/claude
    # mutually distinct.
    model_family: str | None = None
    # Declared review preference (internal WIDTH-21). Lower ranks first
    # among equally-off-box candidates; never fall back to alphabetical name
    # order. implementation note S2 names the local codex gate as the cross-model fallback
    # for a grok implementer, so codex-cli outranks other local CLIs.
    # Default 100 is intentional for non-reviewer backends; reviewer-eligible
    # entries (cli + COST_REMOTE_API) must set an explicit rank (WIDTH-47).
    review_rank: int = 100
    # implementation note S3: local shaping/effort delegate for remote transports
    # (RemoteExecAdapter). A field on the row — never a backend-name check.
    shaping_adapter_path: str | None = None
    # Declared availability-probe strategy (implementation note repair S6-H05). A dotted
    # callable path on this module (or another), same shape as adapter_path /
    # shaping_adapter_path — never a backend-name branch in the dispatcher.
    # When set, probe_availability / probe_capabilities route through it and
    # replace only live is_available (via _availability_caps).
    availability_probe_path: str | None = None
    # Whether this backend may be selected as a verify-twin / reviewer.
    # Default True preserves existing row behaviour; set False on implement-only
    # transports that must not capture a model-family reviewer slot.
    review_eligible: bool = True
    # Allowed model pin for remote transports (implementation note repair S4-H02). The
    # transport refuses any other slug when this is set. None means no pin —
    # local / unpinned backends leave it unset so the registry stays the single
    # source of pin truth rather than a second name-keyed table in remote_exec.
    allowed_model: str | None = None
    # CURATED authorization set of caller-selectable model slugs for remote
    # transports (implementation note finding P0199-S4-adapter-backend-id-name-branch).
    # Hand-authored under SECD-05 deny-by-default — never derived from a vendor
    # catalogue, a probe, or ``--list-models``. None means the single configured
    # ``allowed_model`` pin is the only allowed model.
    allowed_models: frozenset[str] | None = None
    # Optional env var name that configures ``allowed_model`` (surfaced in the
    # mismatch message so operators know what to set). None when the pin is a
    # compile-time constant rather than an env override.
    allowed_model_env: str | None = None
    # Seconds reserved on the local wall-clock for post-turn artifact fetch
    # (result.json + debug.log scp) after the remote agent self-terminates.
    # RemoteExecAdapter subtracts this from the local bound when the budget is
    # large enough; measure per backend — the default matches the grok
    # measurement so grok behaviour stays byte-identical (HARM-H05).
    post_turn_fetch_headroom_s: int = 15
    # Catalogue listing argv + compile-time tracked pin (implementation note M2/M3).
    # Discovery reads these fields instead of a backend-name triple (REF-24).
    # A dispatchable_off_box row that omits them fails closed (pin_home_undeclared).
    list_models_argv: tuple[str, ...] | None = None
    # Headless per-candidate model entitlement command prefix. Consumers append
    # the model slug and probe prompt; None is the typed unsupported contract.
    probe_model_argv: tuple[str, ...] | None = None
    # Native metadata producer (ACP / newline JSON-RPC). Distinct from
    # prompt-based probe_model_argv: this port observes advertised models and
    # an exact session/set_model selection. None means the backend has no
    # native metadata handshake.
    native_metadata_producer_path: str | None = None
    tracked_model: str | None = None
    # Optional per-model tier registry for routing-capable backends. It is the
    # same mapping object exported by the backend config, not a copied table.
    model_tiers: Mapping[str, Any] | None = None
    # Declared credential port (implementation note S1). Every dispatchable_off_box row
    # must declare one — _require_auth_port fails closed at import otherwise.
    auth: AuthPort | None = None
    # Importable argv recipe, independent of credential and availability ports.
    # Resolve lazily because backend_spec imports this registry. The callable
    # retains its existing backend-specific keyword arguments; model validation
    # and AgentSpec envelope construction remain owned by backend_spec.
    launch_recipe_path: str | None = None
    # Optional dispatch default consumed by backend_spec's flock defaults
    # resolver. None preserves every existing row's historical default.
    default_effort: str | None = None
    # Explicit branch review access is distinct from automatic reviewer
    # selection. Unknown transports receive no branch context. A stripped
    # checkout needs the same bounded, redacted payload on every harness.
    review_context: Literal["local_git", "remote_git", "remote_payload"] | None = None

    @property
    def launch_recipe_hook(self) -> Callable[..., list[str]] | None:
        if self.launch_recipe_path is None:
            return None
        module_name, hook_name = self.launch_recipe_path.rsplit(".", 1)
        hook = getattr(importlib.import_module(module_name), hook_name)
        if not callable(hook):
            raise TypeError(f"Launch recipe hook is not callable: {self.launch_recipe_path}")
        return hook

    @property
    def adapter_class(self) -> type[BackendAdapter]:
        module_name, class_name = self.adapter_path.rsplit(".", 1)
        return getattr(importlib.import_module(module_name), class_name)


_CLAUDE_REMOTE_ALLOWED_MODELS = frozenset(
    {
        model_routing.ModelId.CLAUDE_OPUS,
        model_routing.ModelId.CLAUDE_SONNET,
        model_routing.ModelId.CLAUDE_FABLE,
        "claude-fable-5-2",
        model_routing.ModelId.CLAUDE_LEGACY_HAIKU,
        model_routing.ModelId.CLAUDE_HAIKU,
    }
)


def _claude_remote_allowed_models(env_var: str) -> frozenset[str]:
    """Extend the built-in allowlist from the backend's startup environment."""
    configured = (value.strip() for value in os.environ.get(env_var, "").split(","))
    return _CLAUDE_REMOTE_ALLOWED_MODELS.union(
        slug for slug in configured if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:+/-]*", slug)
    )


BACKENDS: dict[str, BackendSpec] = {
    "codex-cli": BackendSpec(
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.codex_cli.CodexCliAdapter",
        # Same shape as grok-cli/cursor-cli: inference runs off-box so local RSS
        # is small, but the lane's TEST_CMD still runs LOCALLY — hence
        # COST_REMOTE_API (thrash-gated on a small footprint), not COST_REMOTE.
        cost_class=COST_REMOTE_API,
        model_family="codex",
        # implementation note S2: preferred local cross-model gate for a grok implementer.
        review_rank=10,
        review_context="local_git",
        description="Shell out to codex exec.",
        list_models_argv=CODEX_LIST_MODELS_ARGV,
        probe_model_argv=CODEX_PROBE_MODEL_ARGV,
        tracked_model=TRACKED_CODEX_MODEL,
        allowed_model_env=WORKBAY_CODEX_MODEL_ENV,
        capabilities=BackendCapabilities(
            supports_structured_output=True,
            supports_sandbox=True,
            supports_sync_turn=False,
            preflight_tokenizer_family="tiktoken",
        ),
    ),
    "codex-subagent": BackendSpec(
        kind="bridge",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.codex_subagent.CodexSubagentAdapter",
        module="workbay_codex_bridge",
        model_family="codex",
        # Bridge / COST_HEAVY: not eligible as a local reviewer; rank after CLIs.
        review_rank=50,
        review_context="local_git",
        description="Codex app-server via bridge module.",
        list_models_argv=CODEX_LIST_MODELS_ARGV,
        probe_model_argv=CODEX_PROBE_MODEL_ARGV,
        tracked_model=TRACKED_CODEX_MODEL,
        allowed_model_env=WORKBAY_CODEX_MODEL_ENV,
        capabilities=BackendCapabilities(
            supports_structured_output=True,
            supports_sandbox=True,
            supports_sync_turn=True,
            # Codex app-server bridge forwards `effort` to start_turn (internal
            # implementation note); declare it so offload effort selection is truthful.
            supports_reasoning_effort=True,
            preflight_tokenizer_family="tiktoken",
        ),
    ),
    "copilot-host": BackendSpec(
        kind="bridge",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.codex_subagent.CodexSubagentAdapter",
        module="vscode_copilot_bridge",
        model_family="copilot",
        review_rank=60,
        review_context="local_git",
        description="VS Code Copilot runSubagent bridge (no worktree isolation).",
        capabilities=BackendCapabilities(
            supports_structured_output=False,
            supports_sandbox=False,
            supports_sync_turn=True,
        ),
    ),
    "claude-code": BackendSpec(
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.claude_code.ClaudeCodeAdapter",
        # Same shape as codex-cli/grok-cli/cursor-cli: inference runs off-box so
        # local RSS is small, but the lane's TEST_CMD still runs LOCALLY — hence
        # COST_REMOTE_API (thrash-gated on a small footprint), not COST_REMOTE.
        cost_class=COST_REMOTE_API,
        model_family="claude",
        review_rank=20,
        review_context="local_git",
        description="Anthropic Claude Code CLI.",
        capabilities=BackendCapabilities(
            supports_structured_output=True,
            supports_sandbox=True,
            supports_sync_turn=False,
            supports_reasoning_effort=True,
        ),
    ),
    "grok-cli": BackendSpec(
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.grok_cli.GrokCliAdapter",
        # Remote-API driver: grok inference runs off-box, so the lane worker's
        # local RSS is small — admit it under normal memory on a small host
        # instead of force-sizing it as a heavy worker (D1/PF-1).
        cost_class=COST_REMOTE_API,
        model_family="grok",
        review_rank=40,
        # implementation note S3 [REF-19]/DATA-14]: pin slug single-sourced from DEFAULT_GROK_MODEL.
        description=(
            f"Shell out to the grok CLI (xAI {DEFAULT_GROK_MODEL} junior worker; pin via WORKBAY_GROK_MODEL)."
        ),
        capabilities=BackendCapabilities(
            supports_structured_output=True,
            supports_sandbox=True,
            supports_sync_turn=False,
            # grok declares reasoning-effort directly (unlike codex-cli, which
            # probes `exec --help`); see implementation note D6 / REQUEST A1.
            supports_reasoning_effort=True,
            # grok-cli's envelope emits no per-turn API token usage; the
            # adapter self-meters only approximately via session context-fill
            # deltas (surfaced as usage_source="grok_context_delta" /
            # context_delta_total — a different unit, never an API token
            # count). Declare no telemetry: the offload token-budget governor
            # must fall back to turn/time bounds rather than hard-erroring a
            # working turn (internal / TB-001).
            supports_token_telemetry=False,
            token_telemetry_presentation=TokenTelemetryPresentation(
                usage_source="grok_context_delta",
                total_key="context_delta_total",
                pending_reason="unavailable (pending flush)",
            ),
            supports_token_budget_cycle_bounds=True,
        ),
        list_models_argv=GROK_LIST_MODELS_ARGV,
        tracked_model=TRACKED_GROK_MODEL,
        allowed_model_env=WORKBAY_GROK_MODEL_ENV,
        native_metadata_producer_path=(
            "workbay_orchestrator_mcp.orchestration.adapters.grok_cli.produce_native_metadata"
        ),
    ),
    "grok-remote": BackendSpec(
        launch_recipe_path="workbay_orchestrator_mcp.orchestration.backend_spec._grok_remote_argv",
        kind="cli",  # remoteness is carried by cost_class + the adapter, not a novel kind
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter",
        # FULLY off-box: agent execution + tests run on the VM (which enforces its
        # OWN admission), so the local host-memory guard must not gate it. Distinct
        # from grok-cli's COST_REMOTE_API, whose tests run LOCALLY (internal-
        # OFFBOX-EXEMPT-01).
        cost_class=COST_REMOTE,
        model_family="grok",
        # Off-box reviewers still win via the outer off-box sort key; rank is the
        # tie-break among off-box peers when more exist.
        review_rank=5,
        description=(
            f"Ship each grok turn to the remote OCI VM (WORKBAY_REMOTE_GATE_HOST); agent "
            f"execution + tests run off-box, the commit lands locally (xAI {DEFAULT_GROK_MODEL} worker)."
        ),
        shaping_adapter_path=("workbay_orchestrator_mcp.orchestration.adapters.grok_cli.GrokCliAdapter"),
        availability_probe_path=("workbay_orchestrator_mcp.orchestration.backend_registry._probe_grok_remote"),
        allowed_model=DEFAULT_GROK_MODEL,
        allowed_model_env=WORKBAY_GROK_MODEL_ENV,
        list_models_argv=GROK_LIST_MODELS_ARGV,
        tracked_model=TRACKED_GROK_MODEL,
        native_metadata_producer_path=(
            "workbay_orchestrator_mcp.orchestration.adapters.grok_cli.produce_native_metadata"
        ),
        # Grok-measured post-turn fetch cost; keep 15 so remote_timeout arithmetic
        # stays byte-identical with the pre-HARM-H05 literal (threshold = 3×).
        post_turn_fetch_headroom_s=15,
        auth=AuthPort(
            kind="device_login",
            artifact="~/.grok/auth.json",
            binary=GROK_REMOTE_BIN,
        ),
        capabilities=BackendCapabilities(
            supports_structured_output=True,
            supports_reasoning_effort=True,
            supports_token_telemetry=False,  # grok emits no per-turn API token usage
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_sandbox=False,  # sandboxing is the VM's job, not a local shallow clone
            supports_token_budget_cycle_bounds=True,
            # Agent + tests run on the VM; the worker consumes the VM-captured
            # self-verify instead of a broken/redundant local re-run (item 26).
            runs_self_verify_off_box=True,
            # Declared off-box dispatch capability (internal); never
            # inferred from the backend name.
            dispatchable_off_box=True,
            provisions_lane_venv=True,
            retained_artifact_aliases=REMOTE_RETAINED_ARTIFACT_ALIASES,
        ),
    ),
    # implementation note S3: complete codex-remote row + RemoteExecAdapter(backend_id=...).
    "codex-remote": BackendSpec(
        launch_recipe_path="workbay_orchestrator_mcp.orchestration.backend_spec._codex_remote_argv",
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter",
        cost_class=COST_REMOTE,
        model_family="codex",
        # Off-box peer rank among remotes: after grok-remote (5), before
        # cursor-remote (7). Within the codex family, off-box sort key already
        # beats local codex-cli (rank 10); 6 is the inter-remote tie-break only.
        review_rank=6,
        # ADMISSION (FXGATE-FX08 / deliberate reviewer-admission review):
        # review_eligible=True. Evidence: (1) select_review_backends admits any
        # row with review_eligible + a model_family different from the
        # implementer, one rep per family, preferring off-box then review_rank
        # — codex-remote is the natural codex-family rep for non-codex
        # implementers, same shape as grok-remote for the grok family.
        # (2) Transport and probe blockers that originally justified False are
        # cleared: RemoteExecAdapter is backend_id-generalized; availability_
        # probe_path routes to _probe_codex_remote; supports_structured_output
        # is True (unlike cursor-remote, which stays False for that reason).
        # (3) Cold / unreachable VM: select_review_backends and
        # _emit_verify_twins never consult is_available — same as grok-remote —
        # so a cold probe does not shrink the compile-time reviewer set and
        # does not fail allocation; the twin is still minted and runtime
        # dispatch fails closed via the probe. That is graceful at selection
        # (no hard fail) and consistent with existing off-box behaviour.
        # Consequence: codex-cli no longer wins the codex family slot while
        # this row is eligible; off-box codex twins scale unboundedly per
        # implement lane. Rank left at 6 (see above).
        review_eligible=True,
        review_context="remote_payload",
        description=("Ship a codex exec turn to the remote OCI VM via remote_agent.sh --agent-spec (implementation note)."),
        shaping_adapter_path=("workbay_orchestrator_mcp.orchestration.adapters.codex_cli.CodexCliAdapter"),
        availability_probe_path=("workbay_orchestrator_mcp.orchestration.backend_registry._probe_codex_remote"),
        allowed_model=DEFAULT_CODEX_MODEL,
        allowed_models=CODEX_ALLOWED_MODELS,
        allowed_model_env=WORKBAY_CODEX_MODEL_ENV,
        list_models_argv=CODEX_LIST_MODELS_ARGV,
        probe_model_argv=CODEX_PROBE_MODEL_ARGV,
        tracked_model=TRACKED_CODEX_MODEL,
        model_tiers=CODEX_MODEL_TIERS,
        post_turn_fetch_headroom_s=15,
        # S2-H-01 / S2-L-01: ``codex login status`` prints "Logged in using
        # ChatGPT" and exits 0 when logged in (VM-verified, codex-cli 0.145.0);
        # the login artifact is ``~/.codex/auth.json`` (implementation note measured
        # layout) — ``~/.codex`` alone is created by any codex invocation.
        auth=AuthPort(
            kind="device_login",
            artifact="~/.codex/auth.json",
            binary=CODEX_REMOTE_BIN,
            status_argv=("login", "status"),
        ),
        capabilities=BackendCapabilities(
            supports_structured_output=True,  # --output-schema, verified 0.145.0
            supports_reasoning_effort=True,  # -c model_reasoning_effort
            # R2-M11: do not flip True until all turn kinds carry usage.
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_sandbox=True,
            # No --max-turns in the codex recipe — refuse max_turns at spec build.
            supports_token_budget_cycle_bounds=False,
            supports_adapter_timeout_bounds=True,
            runs_self_verify_off_box=True,
            dispatchable_off_box=True,
            provisions_lane_venv=True,
            retained_artifact_aliases=REMOTE_RETAINED_ARTIFACT_ALIASES,
        ),
    ),
    # implementation note S4: OpenRouter = codex CLI on the OCI VM against OpenRouter's
    # OpenAI-compatible transport. xiaomi/mimo-v2.6-pro is a Xiaomi model; the
    # codex binary/sandbox pins are reused, the provider + credential port are
    # its own (openrouter_lane_config). No list_models_argv: OpenRouter's
    # catalogue must never feed the allow-list (SECD-05). tracked_model is the
    # pin home for discovery (env > tracked; never a catalogue probe).
    "openrouter-remote": BackendSpec(
        launch_recipe_path="workbay_orchestrator_mcp.orchestration.backend_spec._openrouter_remote_argv",
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter",
        cost_class=COST_REMOTE,
        model_family="openrouter",
        # After codex-remote (6) and cursor-remote (7) among off-box peers.
        review_rank=8,
        # --output-schema via codex -> supports_structured_output=True, so the
        # transport can return a parseable findings block.
        review_eligible=True,
        description="OpenRouter: codex CLI on the OCI VM against OpenRouter (OpenAI-compatible)",
        shaping_adapter_path=("workbay_orchestrator_mcp.orchestration.adapters.codex_cli.CodexCliAdapter"),
        availability_probe_path=("workbay_orchestrator_mcp.orchestration.backend_registry._probe_openrouter_remote"),
        allowed_model=DEFAULT_OPENROUTER_MODEL,
        allowed_models=OPENROUTER_ALLOWED_MODELS,
        allowed_model_env=WORKBAY_OPENROUTER_MODEL_ENV,
        tracked_model=TRACKED_OPENROUTER_MODEL,
        post_turn_fetch_headroom_s=15,
        # Empty status_argv is honest: codex has no headless "am I authed to
        # provider X" command. The authenticated step is the key-info stage
        # (bearer on stdin to OPENROUTER_KEY_INFO_URL, run on the VM); the first
        # turn's auth_match is the real check.
        auth=AuthPort(
            kind="env_file",
            env_file=OPENROUTER_ENV_FILE,
            env_var=WORKBAY_OPENROUTER_API_KEY_ENV,
            binary=CODEX_REMOTE_BIN,
            status_argv=(),
            key_info_url=OPENROUTER_KEY_INFO_URL,
            min_remaining_usd=OPENROUTER_MIN_REMAINING_USD,
            credits_url=OPENROUTER_CREDITS_URL,
        ),
        # Capabilities as codex-remote.
        capabilities=BackendCapabilities(
            is_available=False,
            supports_structured_output=True,
            supports_reasoning_effort=True,
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_sandbox=True,
            supports_token_budget_cycle_bounds=False,  # -> requires_timeout
            supports_adapter_timeout_bounds=True,
            runs_self_verify_off_box=True,
            dispatchable_off_box=True,
            provisions_lane_venv=True,
            retained_artifact_aliases=REMOTE_RETAINED_ARTIFACT_ALIASES,
        ),
    ),
    # implementation note S7: cursor-remote on OCI VM (distinct from local cursor-cli).
    "cursor-remote": BackendSpec(
        launch_recipe_path="workbay_orchestrator_mcp.orchestration.backend_spec._cursor_remote_argv",
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter",
        cost_class=COST_REMOTE,
        model_family="cursor",
        review_rank=7,
        # supports_structured_output=False — a reviewer must return a parseable
        # findings block; this transport cannot be an authoritative reviewer.
        review_eligible=False,
        review_context="remote_payload",
        description=("Ship a cursor-agent turn to the remote OCI VM via remote_agent.sh --agent-spec (implementation note S7)."),
        shaping_adapter_path=("workbay_orchestrator_mcp.orchestration.adapters.cursor_cli.CursorCliAdapter"),
        availability_probe_path=("workbay_orchestrator_mcp.orchestration.backend_registry._probe_cursor_remote"),
        allowed_model=DEFAULT_CURSOR_MODEL,
        # Curated authorization set (implementation note finding 18210): the registry row
        # owns both the pin and the allow-list. Hand-curated (SECD-05) - never
        # catalogue- or probe-derived. list_models_argv/tracked_model below feed
        # the EFFORT vocabulary only and must never widen this set.
        allowed_models=CURSOR_REMOTE_ALLOWED_MODELS,
        allowed_model_env=WORKBAY_CURSOR_MODEL_ENV,
        list_models_argv=CURSOR_LIST_MODELS_ARGV,
        tracked_model=TRACKED_CURSOR_MODEL,
        post_turn_fetch_headroom_s=15,
        # Single literal for the cursor credential path; backend_spec.CURSOR_ENV_FILE
        # re-exports this value (implementation note S1).
        auth=AuthPort(
            kind="env_file",
            env_file="~/.config/cursor-agent/env",
            env_var="CURSOR_API_KEY",
            status_argv=("status",),
            binary=CURSOR_REMOTE_BIN,
        ),
        capabilities=BackendCapabilities(
            # Declared False like other COST_REMOTE rows; live flip via
            # _probe_cursor_remote (host + VM cursor-agent + authenticated env).
            # Operator smoke evidence lives in cursor_lane_config pins/comments.
            is_available=False,
            supports_structured_output=False,  # no schema flag — D9 harvest
            supports_reasoning_effort=True,  # encoded in model slug
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_sandbox=True,
            supports_token_budget_cycle_bounds=False,  # no turn cap → requires_timeout
            supports_adapter_timeout_bounds=True,
            runs_self_verify_off_box=True,
            dispatchable_off_box=True,
            provisions_lane_venv=True,
            retained_artifact_aliases=REMOTE_RETAINED_ARTIFACT_ALIASES,
        ),
    ),
    "claude-remote": BackendSpec(
        launch_recipe_path="workbay_orchestrator_mcp.orchestration.backend_spec._claude_remote_argv",
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter",
        cost_class=COST_REMOTE,
        model_family="claude",
        review_rank=9,
        review_eligible=False,
        review_context="remote_git",
        description=("Ship a Claude Code turn to the remote OCI VM via remote_agent.sh --agent-spec."),
        shaping_adapter_path="workbay_orchestrator_mcp.orchestration.adapters.claude_code.ClaudeCodeAdapter",
        availability_probe_path="workbay_orchestrator_mcp.orchestration.backend_registry._probe_claude_remote",
        allowed_model=model_routing.MODEL_ROUTING_DEFAULTS["claude"],
        allowed_models=_claude_remote_allowed_models("WORKBAY_CLAUDE_REMOTE_ALLOWED_MODELS"),
        tracked_model=model_routing.MODEL_ROUTING_DEFAULTS["claude"],
        default_effort="xhigh",
        auth=AuthPort(
            kind="env_file",
            env_file="~/.config/claude-code/env",
            env_var="CLAUDE_CODE_OAUTH_TOKEN",
            status_argv=("auth", "status"),
            binary=".local/bin/claude",
            env_unset_vars=(
                "ANTHROPIC_API_KEY",
                "ANTHROPIC_AUTH_TOKEN",
                "ANTHROPIC_BASE_URL",
                "CLAUDE_CODE_USE_BEDROCK",
                "CLAUDE_CODE_USE_VERTEX",
                "CLAUDE_CODE_USE_FOUNDRY",
            ),
            status_temp_dir_env="CLAUDE_CONFIG_DIR",
            status_json_requirements=(("loggedIn", True), ("authMethod", "oauth_token")),
            status_json_method_field="authMethod",
        ),
        capabilities=BackendCapabilities(
            is_available=False,
            supports_structured_output=True,
            supports_reasoning_effort=True,
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_sandbox=True,
            supports_token_budget_cycle_bounds=False,
            supports_adapter_timeout_bounds=True,
            runs_self_verify_off_box=True,
            dispatchable_off_box=True,
            provisions_lane_venv=True,
            retained_artifact_aliases=REMOTE_RETAINED_ARTIFACT_ALIASES,
        ),
    ),
    "claude-api-remote": BackendSpec(
        launch_recipe_path="workbay_orchestrator_mcp.orchestration.backend_spec._claude_api_remote_argv",
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter",
        cost_class=COST_REMOTE,
        model_family="claude",
        review_rank=9,
        review_eligible=False,
        description=(
            "Ship an API-key-authenticated Claude Code turn to the remote OCI VM via remote_agent.sh --agent-spec."
        ),
        shaping_adapter_path="workbay_orchestrator_mcp.orchestration.adapters.claude_code.ClaudeCodeAdapter",
        availability_probe_path="workbay_orchestrator_mcp.orchestration.backend_registry._probe_claude_api_remote",
        allowed_model=model_routing.MODEL_ROUTING_DEFAULTS["claude"],
        allowed_models=_claude_remote_allowed_models("WORKBAY_CLAUDE_API_REMOTE_ALLOWED_MODELS"),
        tracked_model=model_routing.MODEL_ROUTING_DEFAULTS["claude"],
        default_effort="xhigh",
        auth=AuthPort(
            kind="env_file",
            env_file="~/.config/claude-code/api.env",
            env_var="ANTHROPIC_API_KEY",
            status_argv=("--bare", "auth", "status"),
            binary=".local/bin/claude",
            env_unset_vars=(
                "CLAUDE_CODE_OAUTH_TOKEN",
                "ANTHROPIC_AUTH_TOKEN",
                "ANTHROPIC_BASE_URL",
                "CLAUDE_CODE_USE_BEDROCK",
                "CLAUDE_CODE_USE_VERTEX",
                "CLAUDE_CODE_USE_FOUNDRY",
            ),
            status_temp_dir_env="CLAUDE_CONFIG_DIR",
            status_json_requirements=(("loggedIn", True), ("authMethod", "api_key")),
            status_json_method_field="authMethod",
        ),
        capabilities=BackendCapabilities(
            is_available=False,
            supports_structured_output=True,
            supports_reasoning_effort=True,
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_sandbox=True,
            supports_token_budget_cycle_bounds=False,
            supports_adapter_timeout_bounds=True,
            runs_self_verify_off_box=True,
            dispatchable_off_box=True,
            provisions_lane_venv=True,
            retained_artifact_aliases=REMOTE_RETAINED_ARTIFACT_ALIASES,
        ),
    ),
    # Muse Code on the remote OCI VM via remote_agent.sh --agent-spec.
    # Gate verified 2026-10-13: muse 1.4.7 at ~/.local/bin/muse on the VM,
    # device-login credential at ~/.config/muse/auth.json, live exec smoke
    # passed; AuthPort + probe declared below, dispatch enabled (implementation note S1).
    "muse-remote": BackendSpec(
        launch_recipe_path="workbay_orchestrator_mcp.orchestration.backend_spec._muse_remote_argv",
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter",
        cost_class=COST_REMOTE,
        model_family="muse",
        review_eligible=False,
        description=("Ship a Muse Code turn to the remote OCI VM via remote_agent.sh --agent-spec."),
        shaping_adapter_path="workbay_orchestrator_mcp.orchestration.adapters.muse_code.MuseCodeAdapter",
        availability_probe_path="workbay_orchestrator_mcp.orchestration.backend_registry._probe_muse_remote",
        allowed_model=model_routing.MODEL_ROUTING_DEFAULTS["muse"],
        allowed_models=frozenset({model_routing.ModelId.MUSE}),
        tracked_model=model_routing.MODEL_ROUTING_DEFAULTS["muse"],
        auth=AuthPort(
            kind="device_login",
            artifact="~/.config/muse/auth.json",
            binary=".local/bin/muse",
            status_argv=("--version",),
        ),
        capabilities=BackendCapabilities(
            is_available=False,
            supports_structured_output=True,  # muse exec --output-schema
            supports_reasoning_effort=True,  # muse exec --reasoning-effort
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_token_budget_cycle_bounds=False,  # no --max-turns in muse exec
            supports_adapter_timeout_bounds=True,
            dispatchable_off_box=True,
        ),
    ),
    # Antigravity CLI (agy) on the remote OCI VM via remote_agent.sh --agent-spec.
    # Binary verified 2026-11-25: agy 1.5.16 at ~/.local/bin/agy on the VM;
    # headless auth check via `agy models` (exits 0 when signed in, 1 otherwise).
    "agy-remote": BackendSpec(
        launch_recipe_path="workbay_orchestrator_mcp.orchestration.backend_spec._agy_remote_argv",
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter",
        cost_class=COST_REMOTE,
        model_family="agy",
        review_eligible=False,
        review_context="remote_payload",
        description=("Ship an Antigravity CLI (agy) turn to the remote OCI VM via remote_agent.sh --agent-spec."),
        shaping_adapter_path="workbay_orchestrator_mcp.orchestration.adapters.agy_cli.AgyCliAdapter",
        availability_probe_path="workbay_orchestrator_mcp.orchestration.backend_registry._probe_agy_remote",
        allowed_model=DEFAULT_AGY_MODEL,
        allowed_models=AGY_REMOTE_ALLOWED_MODELS,
        allowed_model_env=WORKBAY_AGY_MODEL_ENV,
        list_models_argv=AGY_LIST_MODELS_ARGV,
        tracked_model=TRACKED_AGY_MODEL,
        post_turn_fetch_headroom_s=15,
        auth=AuthPort(
            kind="device_login",
            artifact="~/.gemini/antigravity-cli/antigravity-oauth-token",
            binary=AGY_REMOTE_BIN,
            status_argv=("models",),
        ),
        capabilities=BackendCapabilities(
            is_available=False,
            supports_structured_output=True,  # agy -p --output-format json --json-schema
            supports_reasoning_effort=True,  # agy --effort low|medium|high|xhigh|max
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_sandbox=True,
            supports_token_budget_cycle_bounds=False,  # no --max-turns in agy CLI
            supports_adapter_timeout_bounds=True,
            runs_self_verify_off_box=True,
            dispatchable_off_box=True,
            provisions_lane_venv=True,
            retained_artifact_aliases=REMOTE_RETAINED_ARTIFACT_ALIASES,
        ),
    ),
    "cursor-cli": BackendSpec(
        kind="cli",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.cursor_cli.CursorCliAdapter",
        # Same shape as grok-cli: inference runs off-box so local RSS is small,
        # but the lane's TEST_CMD still runs LOCALLY — hence COST_REMOTE_API
        # (thrash-gated on a small footprint), not COST_REMOTE.
        cost_class=COST_REMOTE_API,
        model_family="cursor",
        review_rank=30,
        review_context="local_git",
        description=(
            f"Shell out to the Cursor CLI (cursor-agent) running {DEFAULT_CURSOR_MODEL}; "
            f"pin via WORKBAY_CURSOR_MODEL. Harness and model are separate axes here — "
            f"cursor takes the model as a parameter."
        ),
        list_models_argv=CURSOR_LIST_MODELS_ARGV,
        tracked_model=TRACKED_CURSOR_MODEL,
        allowed_model_env=WORKBAY_CURSOR_MODEL_ENV,
        capabilities=BackendCapabilities(
            # cursor-agent has NO --json-schema/--output-schema equivalent; the
            # adapter recovers the result from prose via extract_result_payload
            # . Declared false so nothing downstream assumes
            # a vendor-enforced shape.
            supports_structured_output=False,
            supports_sandbox=True,  # --sandbox enabled|disabled
            supports_sync_turn=False,
            # Effort is carried by SELECTING A PUBLISHED SLUG
            # (cursor-grok-4.5-low|medium|high) — not by a flag, and NOT by the
            # bracket parameterization the CLI's own --help advertises, which a
            # live turn rejects ("Cannot use this model"). True because the
            # adapter really does switch slug, including for a pinned model.
            # When a family publishes no variant for the requested effort the
            # adapter keeps the pin, logs it, and reports the effort actually
            # encoded rather than the one requested.
            supports_reasoning_effort=True,
            # Unverified while the CLI is logged out: declaring telemetry we have
            # not observed would let the budget governor hard-error a working
            # turn as a contract violation. False routes governance to the
            # wall-clock bound instead (internal).
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            # NOT grok's turn+time pair: cursor-agent has no --max-turns, so a
            # derived max_turns would be a bound nothing enforces. This backend
            # is bounded by wall-clock only; the offload profile says so via
            # BOUND_ADAPTER_TIMEOUT. False here also keeps cursor clear of the
            # grok ctor kwargs at the four get_adapter sites...
            supports_token_budget_cycle_bounds=False,
            # ...and this is how the derived wall-clock bound still REACHES the
            # adapter. Without it the timeout was computed and advertised but
            # never applied, so every cycle silently ran to the 900s ctor
            # default no matter how small the lane's budget.
            supports_adapter_timeout_bounds=True,
        ),
    ),
    "structured-turn": BackendSpec(
        kind="in-process",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.structured_turn.StructuredTurnAdapter",
        model_family="structured-turn",
        review_rank=70,
        description="Always-available in-repo adapter that composes run_structured_turn; anchors cross-vendor equivalence coverage.",
        capabilities=BackendCapabilities(
            is_available=True,
            supports_structured_output=True,
            supports_sandbox=False,
            supports_sync_turn=True,
        ),
    ),
    "local-model-openai": BackendSpec(
        kind="api",
        adapter_path="workbay_orchestrator_mcp.orchestration.adapters.local_model.LocalModelAdapter",
        model_family="local-model",
        review_rank=80,
        description="Generic OpenAI-compatible local model API.",
        capabilities=BackendCapabilities(
            supports_structured_output=True,
            supports_sandbox=True,
            supports_sync_turn=False,
            preflight_tokenizer_family="tiktoken",
        ),
    ),
    "a2a-remote": BackendSpec(
        kind="remote",
        adapter_path="workbay_orchestrator_mcp.orchestration.a2a_backend_adapter.A2ARemoteBackendAdapter",
        description="Phase 0 A2A execution through a launcher-admitted Variant B attempt",
        cost_class=COST_REMOTE,
        availability_probe_path="workbay_orchestrator_mcp.orchestration.backend_registry._probe_a2a_remote",
        review_eligible=False,
        capabilities=BackendCapabilities(
            supports_structured_output=True,
            supports_sandbox=True,
            supports_sync_turn=True,
            supports_reasoning_effort=True,
            supports_token_telemetry=False,
            token_telemetry_presentation=_NEUTRAL_TOKEN_TELEMETRY_PRESENTATION,
            supports_adapter_timeout_bounds=True,
        ),
    ),
}


# Sentinel default for BackendSpec.review_rank — reviewer-eligible backends
# must not inherit it (WIDTH-47). Keep in sync with the dataclass field default.
_DEFAULT_REVIEW_RANK = 100


def _is_reviewer_eligible_local(spec: BackendSpec) -> bool:
    """Same predicate as the compiler's local-reviewer eligibility (REF-24)."""
    return spec.kind == "cli" and spec.cost_class == COST_REMOTE_API


def _require_explicit_review_rank(name: str, spec: BackendSpec) -> None:
    """Refuse silent default rank for backends that participate in selection."""
    if _is_reviewer_eligible_local(spec) and int(spec.review_rank) == _DEFAULT_REVIEW_RANK:
        raise ValueError(
            f"backend {name!r} is reviewer-eligible (cli + COST_REMOTE_API) but "
            f"inherits review_rank={_DEFAULT_REVIEW_RANK}; declare an explicit rank"
        )


def _require_auth_port(name: str, spec: BackendSpec) -> None:
    """Refuse an off-box row with no declared credential port (implementation note S1)."""
    if spec.capabilities.dispatchable_off_box and spec.auth is None:
        raise ValueError(
            f"backend {name!r} is dispatchable_off_box but declares no AuthPort; "
            f"set BackendSpec.auth (env_file or device_login)"
        )


def auth_port(name: str) -> AuthPort:
    """Return the declared AuthPort for ``name``; raise if the row has none."""
    spec = get_backend_spec(name)
    if spec.auth is None:
        raise ValueError(f"backend {name!r} declares no AuthPort")
    return spec.auth


def get_backend_choices() -> tuple[str, ...]:
    return tuple(BACKENDS.keys())


def register_backend(name: str, spec: BackendSpec) -> None:
    _require_explicit_review_rank(name, spec)
    _require_auth_port(name, spec)
    BACKENDS[name] = spec


# Static registry: same guards as register_backend so a future table edit cannot
# silently land a default-ranked local reviewer (WIDTH-47) or an off-box row
# with no credential port (implementation note S1).
for _name, _spec in BACKENDS.items():
    _require_explicit_review_rank(_name, _spec)
    _require_auth_port(_name, _spec)


# Retired backend ids are fail-closed discovery metadata, never resolvable
# (CLAUDE.md retired-id pattern). Historical worktree_lanes rows keep the old
# string; looking the id up must name the successor and must never alias.
RETIRED_BACKENDS: dict[str, str] = {
    "0xalpha-remote": "openrouter-remote",
}


class RetiredBackendError(RuntimeError):
    """Raised when a retired backend id is resolved. Fail-closed; never aliases."""


def raise_if_retired_backend(name: str) -> None:
    successor = RETIRED_BACKENDS.get(name.strip())
    if successor is not None:
        raise RetiredBackendError(f"Backend {name!r} is retired; use {successor!r}.")


def validate_backend(name: str) -> str:
    normalized = name.strip()
    raise_if_retired_backend(normalized)
    if normalized not in BACKENDS:
        raise RuntimeError(f"Unsupported execution backend '{name}'. Valid values: {', '.join(get_backend_choices())}")
    return normalized


def get_backend_spec(name: str) -> BackendSpec:
    return BACKENDS[validate_backend(name)]


def retained_artifact_aliases_for_backend(name: str | None = None) -> tuple[tuple[str, str], ...]:
    """Return the rescue allow-list declared by a backend's capabilities.

    ``None`` is retained for helper callers that predate backend attribution;
    it resolves only while all rows declaring a retained-artifact contract
    agree. Runtime adapter rescue always passes its active backend id.
    """
    if name is not None:
        aliases = get_backend_spec(name).capabilities.retained_artifact_aliases
        if aliases is None:
            raise ValueError(f"Backend {name!r} does not declare retained artifact aliases")
        return aliases

    declared_aliases = {
        spec.capabilities.retained_artifact_aliases
        for spec in BACKENDS.values()
        if spec.capabilities.retained_artifact_aliases is not None
    }
    if len(declared_aliases) != 1:
        raise ValueError("backend id is required when retained artifact alias declarations differ")
    return next(iter(declared_aliases))


def cost_class_for_backend(name: str | None) -> str:
    """Host-memory admission cost class for an offload backend (internal-
    COSTCLASS-01 D1). Single source: the backend profile. An unknown/None backend
    falls back to COST_HEAVY — the conservative (most-gated, largest-RSS) class, so
    a misconfiguration never *under*-reserves host memory."""
    normalized = (name or "").strip()
    spec = BACKENDS.get(normalized)
    return spec.cost_class if spec is not None else COST_HEAVY


def resolve_bridge(name: str) -> Callable[..., dict[str, Any] | str]:
    spec = get_backend_spec(name)
    if spec.kind != "bridge" or not spec.module:
        raise RuntimeError(f"Backend '{name}' does not expose a bridge runner.")
    try:
        bridge = importlib.import_module(spec.module)
    except ImportError as exc:
        raise RuntimeError(
            f"{name} backend is unavailable in this runtime. Provide a host bridge module named '{spec.module}'."
        ) from exc

    runner = getattr(bridge, "run_subagent", None)
    if not callable(runner):
        raise RuntimeError(f"{spec.module}.run_subagent is required for the {name} backend.")
    return runner


def backend_supports_token_telemetry(name: str | None) -> bool:
    """Whether ``name`` reliably emits per-turn token usage.

    Resolved from the declarative :class:`BackendSpec` (no adapter
    instantiation, no side effects). Unknown/None names default to ``True`` so
    the offload token-budget contract stays strict for anything not explicitly
    declared telemetry-free (internal).
    """
    spec = BACKENDS.get(name) if name else None
    if spec is None:
        return True
    return spec.capabilities.supports_token_telemetry


def token_telemetry_presentation_for_backend(name: str) -> TokenTelemetryPresentation | None:
    """Return an alternate/neutral meter presentation, refusing omissions."""
    spec = BACKENDS.get(name)
    if spec is None:
        raise ValueError(f"Backend {name!r} does not declare token telemetry capabilities")
    capabilities = spec.capabilities
    if capabilities.supports_token_telemetry:
        return None
    presentation = capabilities.token_telemetry_presentation
    if presentation is None:
        raise ValueError(f"Backend {name!r} must declare a token telemetry presentation")
    return presentation


def token_telemetry_total_key_for_backend(name: str | None) -> str | None:
    """Return an alternate meter's total key, including legacy un-attributed rows."""
    if name:
        if name not in BACKENDS:
            return None
        presentation = token_telemetry_presentation_for_backend(name)
        return presentation.total_key if presentation is not None else None

    declared_keys = {
        presentation.total_key
        for spec in BACKENDS.values()
        if (presentation := spec.capabilities.token_telemetry_presentation) is not None
        and presentation.total_key is not None
    }
    if len(declared_keys) > 1:
        raise ValueError("backend id is required when alternate telemetry total keys differ")
    return next(iter(declared_keys), None)


def backend_supports_token_budget_cycle_bounds(name: str | None) -> bool:
    """True if this backend derives per-cycle bounds (max_turns/timeout) from
    token_budget and enforces a per-turn timeout (grok-family CLI workers).
    Unknown / None → False."""
    if not name:
        return False
    spec = BACKENDS.get(name)
    return bool(spec and spec.capabilities.supports_token_budget_cycle_bounds)


def backend_supports_adapter_timeout_bounds(name: str | None) -> bool:
    """True if this backend's adapter takes a bare ``timeout`` ctor kwarg.

    The wall-clock-only family: derived single-cycle bounds must be threaded as
    ``timeout=`` WITHOUT the grok ctor kwargs. Unknown / None → False.
    """
    if not name:
        return False
    spec = BACKENDS.get(name)
    return bool(spec and spec.capabilities.supports_adapter_timeout_bounds)


def backend_derives_cycle_bounds(name: str | None) -> bool:
    """True if a token_budget-derived single-cycle bound applies at all.

    Union of the grok family (turns + time) and the wall-clock-only family.
    Call sites deciding *whether to derive* should use this; call sites deciding
    *which ctor kwargs to pass* must use the specific predicate.
    """
    return backend_supports_token_budget_cycle_bounds(name) or backend_supports_adapter_timeout_bounds(name)


def backend_runs_self_verify_off_box(name: str | None) -> bool:
    """True if this backend runs the lane self-verify (TEST_CMD) OFF-BOX and
    reports it via ``BackendResult.off_box_self_verify`` (grok-remote today,
    codex-remote next). Resolved from the declarative :class:`BackendSpec` — no
    adapter instantiation, no backend-name check. Unknown / None → False."""
    if not name:
        return False
    spec = BACKENDS.get(name)
    return bool(spec and spec.capabilities.runs_self_verify_off_box)


def get_adapter(name: str, **kwargs: Any) -> BackendAdapter:
    """Get an initialized adapter instance for the named backend."""
    spec = get_backend_spec(name)
    module_name, class_name = spec.adapter_path.rsplit(".", 1)
    cls = getattr(importlib.import_module(module_name), class_name)

    if spec.kind == "bridge":
        runner = resolve_bridge(name)
        return cls(runner, name=name)  # type: ignore[call-arg]

    if spec.kind == "in-process":
        # Thread the registry name so probe/dispatch identify the adapter by
        # construction, not by single-backend coincidence (internal review).
        return cls(name=name, **kwargs)  # type: ignore[call-arg]

    # For CLI, we might pass codex_bin/args. RemoteExecAdapter (implementation note S3)
    # takes backend_id so get_adapter("codex-remote") constructs the right row.
    import inspect  # noqa: PLC0415

    try:
        params = inspect.signature(cls.__init__).parameters
    except (TypeError, ValueError):
        params = {}
    if "backend_id" in params and "backend_id" not in kwargs:
        return cls(backend_id=name, **kwargs)  # type: ignore[call-arg]
    return cls(**kwargs)  # type: ignore[call-arg]


def detect_runtime() -> str | None:
    # ... (existing detect_runtime)
    if os.environ.get("VSCODE_PID") or os.environ.get("VSCODE_IPC_HOOK_CLI"):
        if "copilot" in os.environ.get("VSCODE_AGENT_FOLDER", "").lower():
            return "copilot-host"
    return None


def _probe_subprocess_run(*args: Any, **kwargs: Any) -> Any:
    """Run an availability-probe subprocess without inheriting MCP JSON-RPC stdin.

    The orchestrator MCP server's fd0 is the JSON-RPC stdio pipe — a non-tty,
    never-EOF fd. Probe children (``codex --help``, ``ssh``, ``git rev-parse``)
    that inherit it consume the next request and hang the server
    (internal). Force ``stdin=DEVNULL`` at this chokepoint so
    a new sibling cannot omit the kwarg. SSH probes also pass ``-n``.
    """
    kwargs.pop("stdin", None)
    return subprocess.run(*args, stdin=subprocess.DEVNULL, **kwargs)  # noqa: S603


def _ssh_probe_argv(host: str, remote_cmd: str, *, connect_timeout: int) -> list[str]:
    """SSH argv for availability probes: ``-n`` plus caller-supplied ``stdin=DEVNULL``."""
    return [
        "ssh",
        "-n",
        "-o",
        "BatchMode=yes",
        "-o",
        f"ConnectTimeout={connect_timeout}",
        "--",
        host,
        remote_cmd,
    ]


def _resolve_remote_probe_repo_root(workspace_root: Path | str | None = None) -> Path:
    """Resolve the consumer-repo root used for ``.workbay/remote-gate.env`` (bra3).

    Prefer a caller-supplied workspace root, then the configured MCP workspace.
    Git's common-dir parent canonicalizes linked worktrees; if git cannot
    identify a repository, use the explicit/configured workspace itself. Never
    use the daemon's cwd as a substitute for a missing workspace.
    """
    start = _resolve_probe_start_dir(workspace_root)
    try:
        completed = _probe_subprocess_run(
            ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
            cwd=str(start),
        )
        common_dir = (completed.stdout or "").strip()
        if common_dir:
            try:
                common_path = Path(common_dir)
                if not common_path.is_absolute():
                    common_path = start / common_path
                common_path = common_path.resolve(strict=True)
                repo_root = common_path.parent
                if repo_root.is_dir():
                    return repo_root
            except (TypeError, ValueError, OSError):
                pass
    except (subprocess.SubprocessError, OSError, ValueError, TypeError):
        pass
    return start


def _resolve_probe_start_dir(workspace_root: Path | str | None = None) -> Path:
    """The caller-supplied (else configured) workspace dir, NOT collapsed to the primary checkout.

    Raises :class:`ProbeRootUnresolvedError` when neither resolves to a directory.
    """
    candidate = workspace_root
    if candidate is None:
        try:
            from workbay_handoff_mcp.runtime import (  # noqa: PLC0415
                RuntimeNotConfiguredError,
                get_runtime_config,
            )
        except ImportError as exc:
            raise ProbeRootUnresolvedError() from exc
        try:
            candidate = get_runtime_config().workspace_root
        except RuntimeNotConfiguredError:
            candidate = None
    if candidate is None:
        raise ProbeRootUnresolvedError()
    try:
        start = Path(candidate).expanduser().resolve(strict=True)
    except (TypeError, ValueError, OSError) as exc:
        raise ProbeRootUnresolvedError((str(candidate),)) from exc
    if not start.is_dir():
        raise ProbeRootUnresolvedError((start,))
    return start


def _resolve_remote_sandbox_preflight_setting(workspace_root: Path | str | None = None) -> str | None:
    """Read the literal FM-08 flag from the consumer's remote-gate.env file.

    Use the same consumer-root resolver as remote-gate host lookup. Only the
    two literal values used by this boolean switch are accepted; duplicate,
    quoted-shell, and computed assignments fail closed. The file is parsed as
    data and is never sourced.
    """
    key = "WORKBAY_REMOTE_SANDBOX_PREFLIGHT_OK"
    repo_root = _resolve_remote_probe_repo_root(workspace_root)
    try:
        lines = (
            (repo_root / ".workbay" / "remote-gate.env")
            .read_text(encoding="utf-8", errors="surrogateescape")
            .splitlines()
        )
    except OSError:
        return None

    found = False
    selected: str | None = None
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("export") and len(stripped) > 6 and stripped[6] in " \t":
            stripped = stripped[6:].lstrip(" \t")
        if "=" not in stripped:
            continue
        name, raw = stripped.split("=", 1)
        if name.strip() != key:
            continue
        if found:
            return None
        found = True
        value = raw.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            quote = value[0]
            value = value[1:-1]
            if quote in value:
                return None
        if value not in {"0", "1"}:
            return None
        selected = value
    return selected


def _resolve_availability_probe(path: str) -> Callable[..., dict[str, Any]]:
    """Load a declared availability probe from a dotted callable path.

    Same shape as :attr:`BackendSpec.adapter_path` / ``shaping_adapter_path``.
    Prefer this module's globals when the path targets the registry module so
    file-loaded tests and package imports share one declaration without forking
    on a backend-name branch.
    """
    module_name, attr = path.rsplit(".", 1)
    if module_name in (
        __name__,
        "workbay_orchestrator_mcp.orchestration.backend_registry",
    ):
        fn = globals().get(attr)
        if callable(fn):
            return fn  # type: ignore[return-value]
    return getattr(importlib.import_module(module_name), attr)


def _run_declared_availability_probe(
    spec: BackendSpec, *, workspace_root: Path | str | None = None
) -> dict[str, Any] | None:
    """Invoke :attr:`BackendSpec.availability_probe_path` when declared."""
    path = spec.availability_probe_path
    if not path:
        return None
    probe_fn = _resolve_availability_probe(path)
    return probe_fn(workspace_root=workspace_root)


def probe_capabilities(
    name: str,
    *,
    workspace_root: Path | str | None = None,
    transport_script: Path | str | None = None,
    lane_root: Path | str | None = None,
) -> BackendCapabilities:
    """Probe the environment to see if a backend is available and what it supports.

    Declared (remote) probes pass through the same boundary-runtime gate as
    :func:`probe_availability`, so the two can never disagree on ``is_available``.
    """
    spec = get_backend_spec(name)
    base = spec.capabilities

    # Declared probe strategy (S6-H05) — never a backend-name branch.
    started = time.monotonic()
    declared = _run_declared_availability_probe(spec, workspace_root=workspace_root)
    if declared is not None:
        gated = _apply_remote_boundary_gate(
            spec,
            declared,
            workspace_root=workspace_root,
            started=started,
            transport_script=transport_script,
            lane_root=lane_root,
        )
        return gated["capabilities"]

    if name == "codex-cli":
        from workbay_orchestrator_mcp.orchestration.adapters.codex_cli import find_codex  # noqa: PLC0415

        try:
            bin_path = find_codex()
            # Probe for reasoning-effort
            help_res = _probe_subprocess_run(
                [bin_path, "exec", "--help"],
                capture_output=True,
                text=True,
                check=False,
                timeout=10,
            )
            has_reasoning = "reasoning-effort" in help_res.stdout

            # replace preserves declared capability flags (telemetry, cycle-bounds, …).
            return replace(
                base,
                is_available=True,
                supports_reasoning_effort=has_reasoning,
            )
        except (RuntimeError, subprocess.TimeoutExpired):
            return BackendCapabilities(is_available=False)

    if name == "codex-subagent" or name == "copilot-host":
        try:
            resolve_bridge(name)
            # Carry the declared reasoning-effort flag so a direct
            # probe_capabilities("codex-subagent") is truthful; the bridge
            # path already supports effort (BACKENDS declares it True).
            return replace(base, is_available=True)
        except RuntimeError:
            return BackendCapabilities(is_available=False)

    if name == "claude-code":
        try:
            result = _probe_subprocess_run(
                ["claude", "--version"],
                capture_output=True,
                text=True,
                check=False,
                timeout=10,
            )
            if result.returncode == 0:
                return replace(base, is_available=True)
        except (OSError, subprocess.TimeoutExpired):
            # Broadened from FileNotFoundError so *any* OSError subclass from
            # subprocess.run (PermissionError on a non-executable `grok`/`claude`
            # shim, NotADirectoryError on a broken PATH entry) reports the single
            # backend unavailable instead of propagating out of probe_capabilities
            # and turning list_available_backends' one broad except into a total
            # listing failure that hides every other backend. FileNotFoundError is
            # an OSError subclass, so the not-installed case stays covered.
            pass
        return BackendCapabilities(is_available=False)

    if name == "grok-cli":
        try:
            result = _probe_subprocess_run(
                ["grok", "--version"],
                capture_output=True,
                text=True,
                check=False,
                timeout=10,
            )
            if result.returncode == 0:
                # grok declares reasoning-effort in its spec (no --help probe).
                return replace(base, is_available=True, supports_reasoning_effort=True)
        except (OSError, subprocess.TimeoutExpired):
            # Broadened from FileNotFoundError so *any* OSError subclass from
            # subprocess.run (PermissionError on a non-executable `grok`/`claude`
            # shim, NotADirectoryError on a broken PATH entry) reports the single
            # backend unavailable instead of propagating out of probe_capabilities
            # and turning list_available_backends' one broad except into a total
            # listing failure that hides every other backend. FileNotFoundError is
            # an OSError subclass, so the not-installed case stays covered.
            pass
        return BackendCapabilities(is_available=False)

    if name == "cursor-cli":
        return _probe_cursor_cli(base)[0]

    return base


# Cursor auth states, reported separately from install state because they need
# different operator actions (install the CLI vs. log it in).
CURSOR_OK = "ok"
CURSOR_NOT_INSTALLED = "not_installed"
CURSOR_NOT_AUTHENTICATED = "not_authenticated"


def _probe_cursor_cli(base: BackendCapabilities) -> tuple[BackendCapabilities, str]:
    """Probe cursor-agent install AND auth, returning (capabilities, state).

    Unlike grok/claude, presence of the binary is NOT sufficient: ``cursor-agent``
    ships logged-out and every headless turn then fails with "Authentication
    required". Reporting an unauthenticated CLI as available would be a false
    green that only surfaces as a failed lane cycle, so auth is part of
    availability here. The two failure modes stay distinguishable so
    :func:`probe_availability` can emit the right remedy.

    Resolved via ``cursor-agent`` explicitly, never the bare name ``agent``,
    which the grok CLI also installs.
    """
    from workbay_orchestrator_mcp.orchestration.adapters.cursor_cli import (  # noqa: PLC0415
        find_cursor_agent,
    )

    try:
        cursor_bin = find_cursor_agent()
    except RuntimeError:
        return BackendCapabilities(is_available=False), CURSOR_NOT_INSTALLED

    try:
        version = _probe_subprocess_run(
            [cursor_bin, "--version"],
            capture_output=True,
            text=True,
            check=False,
            timeout=10,
        )
        if version.returncode != 0:
            return BackendCapabilities(is_available=False), CURSOR_NOT_INSTALLED

        status = _probe_subprocess_run(
            [cursor_bin, "status"],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
        combined = f"{status.stdout or ''}{status.stderr or ''}"
        if status.returncode != 0 or "Not logged in" in combined or "Authentication required" in combined:
            return BackendCapabilities(is_available=False), CURSOR_NOT_AUTHENTICATED
    except (OSError, subprocess.TimeoutExpired):
        # Broad OSError for the same reason as the grok/claude branches: one
        # backend's probe failure must not sink the whole listing.
        return BackendCapabilities(is_available=False), CURSOR_NOT_INSTALLED

    return replace(base, is_available=True), CURSOR_OK


# Availability states surfaced by :func:`probe_availability` and, in turn, by the
# ``probe=True`` view of ``list_available_backends``. These deliberately separate
# the two failure modes the static declaration table conflates:
#   * AVAIL_NOT_INSTALLED — the backend is *declared* in :data:`BACKENDS` but its
#     optional host module is not importable in *this* runtime (e.g. the
#     orchestrator launched from a venv that lacks ``workbay-codex-bridge``).
#   * AVAIL_REACHABLE     — the bridge module imports and exposes a runner, so a
#     dispatch *can* reach it; liveness is NOT verified (a real
#     ``run_structured_turn`` may still time out or error at dispatch).
AVAIL_AVAILABLE = "available"
AVAIL_REACHABLE = "reachable"
AVAIL_NOT_INSTALLED = "declared_not_installed"
AVAIL_UNAVAILABLE = "unavailable"
AVAIL_UNKNOWN = "unknown"


def _availability_caps(base: BackendCapabilities, *, is_available: bool) -> BackendCapabilities:
    # Prefer replace so newly added capability fields (telemetry, cycle-bounds,
    # …) are never dropped when flipping only is_available.
    return replace(base, is_available=is_available)


_REMOTE_GATE_HOST_ENV = "WORKBAY_REMOTE_GATE_HOST"
_GROK_REMOTE_REMEDY = (
    "grok-remote requires WORKBAY_REMOTE_GATE_HOST to point at a provisioned OCI VM "
    "(grok CLI + auth present on the host). See docs/runbooks/remote-gate-provisioning.md."
)
_CURSOR_REMOTE_REMEDY = (
    "cursor-remote requires WORKBAY_REMOTE_GATE_HOST and a provisioned OCI VM with "
    "cursor-agent plus a readable ~/.config/cursor-agent/env carrying a non-empty "
    "CURSOR_API_KEY (authenticated readiness, not mere file presence). "
    "See docs/runbooks/remote-gate-provisioning.md (Cursor section) and "
    "scripts/provision_cursor_remote_auth.sh."
)
_CODEX_REMOTE_REMEDY = (
    "codex-remote requires WORKBAY_REMOTE_GATE_HOST and a provisioned OCI VM with "
    "the pinned codex binary (see codex_lane_config.CODEX_REMOTE_BIN / "
    "CODEX_CLI_VERSION). See docs/runbooks/remote-gate-provisioning.md."
)
_MUSE_REMOTE_REMEDY = (
    "muse-remote requires WORKBAY_REMOTE_GATE_HOST and a provisioned OCI VM with "
    "the muse binary at ~/.local/bin/muse plus a device-login credential at "
    "~/.config/muse/auth.json (run `muse login` on the VM). "
    "See docs/runbooks/remote-gate-provisioning.md."
)
_AGY_REMOTE_REMEDY = (
    "agy-remote requires WORKBAY_REMOTE_GATE_HOST and a provisioned OCI VM with "
    "the agy binary at ~/.local/bin/agy plus a signed-in session under "
    "~/.gemini/antigravity-cli (run `/home/gate/.local/bin/agy` on the VM and verify `agy models` exits 0). "
    "See docs/runbooks/remote-gate-provisioning.md."
)
# S4-L-06: env file / env var come from the row's AuthPort (single literal).
_OPENROUTER_REMOTE_REMEDY = (
    "openrouter-remote requires WORKBAY_REMOTE_GATE_HOST and a provisioned OCI VM with "
    f"the pinned codex binary plus a readable {BACKENDS['openrouter-remote'].auth.env_file} carrying a "
    f"non-empty {BACKENDS['openrouter-remote'].auth.env_var} whose OpenRouter key-info reports remaining "
    "budget (authenticated readiness, not mere file presence). "
    "See docs/runbooks/remote-gate-provisioning.md and scripts/provision_remote_auth.sh "
    "--backend openrouter-remote."
)
# Remote credential-probe exit-code contract (S6-M01; generalised in implementation note S2).
# Shared by every AuthPort renderer below, whatever the port kind:
#   0  — binary present + credential present + headless status ok
#   10 — binary missing / not executable
#   11 — credential artifact (env file / login artifact) missing or unreadable
#   12 — env present but no valid non-empty assignment of the declared env var
#   13 — credential present but headless status reports unauthenticated
#   14 — installed but auth could not be verified (status ambiguous / no status cmd)
#   15 — budget exhausted: key valid, but the provider reports no remaining spend
#        (distinct from 13; emitted by key_info_url ports — openrouter-remote since
#        implementation note S4 — when data.limit is null, limit_remaining < threshold,
#        is_free_tier is true, or the credits-pool available balance is below
#        threshold)
# Never treat mere env-file presence as available.
# Machine-readable auth states for remote probe payloads (values are a wire
# contract — the doctor and tests compare the strings).
REMOTE_AUTH_AUTHENTICATED = "authenticated"
REMOTE_AUTH_MISSING = "missing"
REMOTE_AUTH_INVALID = "invalid"
REMOTE_AUTH_FAILED = "unauthenticated"
REMOTE_AUTH_UNVERIFIED = "unverified"
REMOTE_AUTH_NA = "not_applicable"
REMOTE_AUTH_BUDGET_EXHAUSTED = "budget_exhausted"
_REMOTE_AUTH_EXIT_CODES: dict[int, str] = {
    0: REMOTE_AUTH_AUTHENTICATED,
    10: REMOTE_AUTH_MISSING,
    11: REMOTE_AUTH_MISSING,
    12: REMOTE_AUTH_INVALID,
    13: REMOTE_AUTH_FAILED,
    14: REMOTE_AUTH_UNVERIFIED,
    15: REMOTE_AUTH_BUDGET_EXHAUSTED,
}
# Machine-readable install states for cursor-remote probe payloads.
CURSOR_REMOTE_INSTALL_INSTALLED = "installed"
CURSOR_REMOTE_INSTALL_MISSING = "not_installed"
# Deprecated aliases (implementation note S2): same objects as REMOTE_AUTH_*; prefer the generic names.
CURSOR_REMOTE_AUTH_AUTHENTICATED = REMOTE_AUTH_AUTHENTICATED
CURSOR_REMOTE_AUTH_MISSING = REMOTE_AUTH_MISSING
CURSOR_REMOTE_AUTH_INVALID = REMOTE_AUTH_INVALID
CURSOR_REMOTE_AUTH_FAILED = REMOTE_AUTH_FAILED
CURSOR_REMOTE_AUTH_UNVERIFIED = REMOTE_AUTH_UNVERIFIED
CURSOR_REMOTE_AUTH_NA = REMOTE_AUTH_NA


from workbay_orchestrator_mcp.orchestration.auth_probe_render import (
    _CREDITS_LINE_RE,
    _KEY_INFO_LINE_RE,
    render_auth_probe,
    render_env_file_auth_probe,
)

_lazy_render_exports = {
    "CREDITS_PARSER_PY": "auth_probe_render",
    "FREE_TIER_CHECK_PY": "auth_probe_render",
    "KEY_INFO_PARSER_PY": "auth_probe_render",
    "_auth_marker_prefix": "auth_probe_render",
    "_render_binary_health_check": "auth_probe_render",
    "_render_key_info_stage": "auth_probe_render",
    "_render_status_command": "auth_probe_render",
    "_vm_home_path": "auth_probe_render",
    "render_device_login_auth_probe": "auth_probe_render",
    "OPENROUTER_MODELS_LIST_URL": "doctor_render",
    "_doctor_auth_artifact": "doctor_render",
    "_render_doctor_key_info_block": "doctor_render",
    "doctor_auth_ports": "doctor_render",
    "render_doctor_auth_line": "doctor_render",
    "render_doctor_auth_script": "doctor_render",
}


def __getattr__(name: str):
    module_name = _lazy_render_exports.get(name)
    if module_name is None:
        raise AttributeError(name)
    module = importlib.import_module(f"workbay_orchestrator_mcp.orchestration.{module_name}")
    return getattr(module, name)


_render_doctor_key_info_block: Callable[..., str]
doctor_auth_ports: Callable[[], list[tuple[str, Any]]]
render_doctor_auth_line: Callable[[str, Any], str]
render_doctor_auth_script: Callable[[], str]

_REMOTE_CURSOR_AUTH_PROBE = render_env_file_auth_probe(auth_port("cursor-remote"))


def grok_remote_dispatch_block_reason(backend_name: str) -> str | None:
    """Dispatch gate for grok-remote (implementation note H4; [RES-13]/[RES-15]).

    S3 (cross-host admission fail-closed) and S5 (per-lane concurrency caps) have
    landed, so dispatch is permitted for grok-remote too. Bounds come from:

    - availability probe (unset ``WORKBAY_REMOTE_GATE_HOST`` → unavailable, typed skip)
    - VM admission floor + lane cap (``remote_agent.sh`` exit 75 → ``admission_deferred``)
    - per-scope ``MemoryMax`` / ``CPUQuota`` on each named ``grok-lane-*`` systemd scope

    Returns ``None`` when dispatch is permitted (always, for every backend today —
    including grok-remote). The function stays as a chokepoint at the pass-engine
    and daemon spawn edges so a future refusal can re-engage without rewiring
    callers. The direct ``RemoteExecAdapter.execute`` path is intentionally not
    gated here.
    """
    if backend_name != "grok-remote":
        return None
    return None


# [RES-08] Short TTL cache for the live SSH probe only. Keyed by host; expires via
# time.monotonic(). Early returns (unset host / malformed host) are never cached.
_PROBE_GROK_REMOTE_TTL_S = 30.0
_probe_grok_remote_cache: dict[str, tuple[float, dict[str, Any]]] = {}
probe_remote_gate = partial(probe_gate_readiness, required_cli="grok")


def _probe_grok_remote(*, workspace_root: Path | str | None = None) -> dict[str, Any]:
    """Availability probe for grok-remote (implementation note S1). Never raises (fail-closed).

    Uses the shared gate probe with Grok as the required launcher. This
    wrapper adds capability mapping and a TTL cache.

    Opt-in: no ``WORKBAY_REMOTE_GATE_HOST`` => ``declared_not_installed`` (a clean typed
    skip, mirroring copilot-host). With a host set, verify SSH reachability + that the VM
    grok CLI is present; any failure => ``unavailable``.

    SSH result branches (available / unavailable) are cached ~30s per host [RES-08] so
    repeated ``list_available_backends(probe=True)`` calls do not pay a network RTT each
    time. Unset-host and malformed-host early returns are never cached.

    ``workspace_root`` (bra3): explicit consumer-repo root for the
    ``.workbay/remote-gate.env`` fallback. MCP servers/daemons rarely run from
    that root; deriving it via git common-dir (doctor semantics) keeps the
    file-based config path working. Fail-closed when neither env nor file names
    a host.
    """
    base = BACKENDS["grok-remote"].capabilities
    # Env first (no git / no workspace root needed), then the repo config-file
    # fallback (.workbay/remote-gate.env under the consumer workspace / git
    # common-dir parent) — non-login-shell harnesses do not inherit the
    # operator's env, which false-reported a provisioned gate as absent.
    # Never rely on Path.cwd() alone (bra3). Resolving env before the git
    # common-dir lookup also keeps the CWE-88 pre-ssh host refusal free of
    # any subprocess when WORKBAY_REMOTE_GATE_HOST is set.
    host = (resolve_remote_gate_host(None) or "").strip()
    if not host:
        repo_root = _resolve_remote_probe_repo_root(workspace_root)
        host = (resolve_remote_gate_host(repo_root) or "").strip()
    if not host:
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_NOT_INSTALLED,
            "detail": _GROK_REMOTE_REMEDY,
        }
    # Fail-closed on a malformed host before any ssh (or other) subprocess
    # (SEC / RES-13 / CWE-88): leading '-' is parsed by ssh as an option
    # (e.g. -oProxyCommand=…), and whitespace can smuggle extra tokens.
    # probe_remote_gate repeats this guard; keep it here so the orchestrator
    # path refuses independently of shared-probe ordering and never shells out.
    if host.startswith("-") or any(ch.isspace() for ch in host):
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate host is malformed and was refused before probing (leading '-' or whitespace): {host!r}."
            ),
        }
    now = time.monotonic()
    cached = _probe_grok_remote_cache.get(host)
    if cached is not None:
        expires_at, payload = cached
        if now < expires_at:
            return payload
        # Expired entry — drop so the dict cannot grow unbounded [RES-08].
        _probe_grok_remote_cache.pop(host, None)
    probe = probe_remote_gate(host)
    payload = {
        "capabilities": _availability_caps(base, is_available=probe.ok),
        "is_available": probe.ok,
        "state": AVAIL_AVAILABLE if probe.ok else AVAIL_UNAVAILABLE,
        "detail": probe.detail,
    }
    if probe.cacheable:
        _probe_grok_remote_cache[host] = (now + _PROBE_GROK_REMOTE_TTL_S, payload)
    return payload


_PROBE_CURSOR_REMOTE_TTL_S = 30.0
_probe_cursor_remote_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_PROBE_MUSE_REMOTE_TTL_S = 30.0
_probe_muse_remote_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_PROBE_AGY_REMOTE_TTL_S = 30.0
_probe_agy_remote_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_PROBE_CLAUDE_REMOTE_TTL_S = 30.0
_probe_claude_remote_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_probe_claude_api_remote_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_PROBE_CODEX_REMOTE_TTL_S = 30.0
_probe_codex_remote_cache: dict[str, tuple[float, dict[str, Any], str, Literal["disk", "import"], str]] = {}


def _cache_codex_remote_payload(
    host: str,
    now: float,
    payload: dict[str, Any],
    *,
    pin: str,
    pin_source: Literal["disk", "import"],
    imported_pin: str,
) -> None:
    """Cache a codex probe only for the pin snapshot that produced it."""
    _probe_codex_remote_cache[host] = (
        now + _PROBE_CODEX_REMOTE_TTL_S,
        payload,
        pin,
        pin_source,
        imported_pin,
    )


def _resolve_remote_gate_host_for_probe(*, workspace_root: Path | str | None = None) -> str:
    """Shared host resolution for remote availability probes (env then repo file)."""
    host = (resolve_remote_gate_host(None) or "").strip()
    if not host:
        repo_root = _resolve_remote_probe_repo_root(workspace_root)
        host = (resolve_remote_gate_host(repo_root) or "").strip()
    return host


def _remote_host_is_malformed(host: str) -> bool:
    """Fail-closed host guard shared by the remote probes (SEC / RES-13 / CWE-88).

    A leading '-' is parsed by ssh as an option (e.g. -oProxyCommand=…) and
    whitespace can smuggle extra tokens; refuse before any subprocess.
    """
    return host.startswith("-") or any(ch.isspace() for ch in host)


# ---------------------------------------------------------------------------
# Boundary runtime parity preflight (GitHub issue #66).
#
# A RemoteExecAdapter row dispatches through a ``scripts/remote_agent.sh``
# transport that pins ``_BOUNDARY_RUNTIME_VERSION`` / ``_BOUNDARY_PROTOCOL_MAJOR``
# and resolves a WorkBay boundary runtime against that pin with TWO ladders:
#
# * host ladder (``_host_workbay_resolve_python``): for every RemoteExecAdapter
#   backend the review-cycle bridge resolves a host interpreter; when it reaches
#   the declared rung (consumer repos: no ``WORKBAY_PYTHON``, no checkout rung)
#   it runs the boundary resolver on the HOST and a refusal exits 76 at the
#   review-cycle reserve and 78 at prepare-submit.
# * VM ladder (``_boundary_runtime_resolve``): on the VM, ``codex-remote`` and
#   ``analysis`` turns refuse with exit 7; the remote playbook requires VM
#   parity for every remote offload, so preflight enforces it for all rows.
#
# Both are execute-time refusals the CLI/auth probes never saw, so a skewed host
# or VM reported ``available`` and preflight admitted a doomed dispatch. The
# helpers below read the pin from the transport dispatch will actually run (as
# data, never executed), check the host side locally (zero SSH), and run one
# bounded, cached, single-flight SSH probe mirroring the VM ladder. A lane that
# carries the orchestrator source selects the VM ``lane_source`` rung (ADR-006),
# which ignores the overlay pin, so it is exempt and only annotated.
# ---------------------------------------------------------------------------

#: Adapter that dispatches through ``scripts/remote_agent.sh``; a row field, not a name.
_REMOTE_EXEC_ADAPTER_PATH = "workbay_orchestrator_mcp.orchestration.adapters.remote_exec.RemoteExecAdapter"

BOUNDARY_OK = "ok"
BOUNDARY_VERSION_MISMATCH = "version_mismatch"
BOUNDARY_PROTOCOL_INCOMPATIBLE = "protocol_incompatible"
BOUNDARY_MISSING = "missing"
BOUNDARY_UNVERIFIED = "unverified"
#: Workspace carries the orchestrator source: the VM selects ``lane_source`` and the pin is advisory.
BOUNDARY_LANE_SOURCE_EXEMPT = "lane_source_exempt"
#: Explicit host/VM refusals; availability fails closed on these only ([SECD-05]).
BOUNDARY_REFUSAL_STATUSES = frozenset({BOUNDARY_VERSION_MISMATCH, BOUNDARY_PROTOCOL_INCOMPATIBLE, BOUNDARY_MISSING})
#: ``boundary_runtime["scope"]``: which side drifted from the transport's pin.
BOUNDARY_SCOPE_HOST = "host"
BOUNDARY_SCOPE_VM = "vm"
#: Typed refusal codes, identical to the refusal tokens ``remote_agent.sh`` prints
#: before exiting (host ladder: exit 76 reserve / 78 prepare-submit for every
#: RemoteExecAdapter backend; VM ladder: exit 7 for codex/analysis turns).
BOUNDARY_REFUSAL_CODES: Mapping[str, str] = {
    BOUNDARY_VERSION_MISMATCH: "boundary_runtime_version_mismatch",
    BOUNDARY_PROTOCOL_INCOMPATIBLE: "boundary_protocol_incompatible",
    BOUNDARY_MISSING: "boundary_runtime_missing",
}

_BOUNDARY_SCRIPT_RELPATH = ("scripts", "remote_agent.sh")
#: remote_agent.sh's lane_source predicate: the sandbox carries this regular file.
_LANE_SOURCE_MARKER_RELPATH = ("packages", "mcp-workbay-orchestrator", "src", "workbay_orchestrator_mcp", "__init__.py")
_LANE_SOURCE_EXEMPT_DETAIL = (
    "Workspace carries orchestrator source (lane_source rung per ADR-006); overlay pin is advisory."
)
#: Total bytes scanned for the pin; remote_agent.sh is ~1 MiB with the pin near the top.
_BOUNDARY_SPEC_MAX_BYTES = 4 * 1024 * 1024
#: A pin assignment line longer than this is malformed.
_BOUNDARY_SPEC_MAX_LINE = 4096
#: Any physical line longer than this stops the scan (lexer state would be unknowable).
_BOUNDARY_SCAN_MAX_LINE = 1024 * 1024
_BOUNDARY_VERSION_LINE_RE = re.compile(rb"_BOUNDARY_RUNTIME_VERSION=(.*)")
_BOUNDARY_MAJOR_LINE_RE = re.compile(rb"_BOUNDARY_PROTOCOL_MAJOR=(.*)")
_BOUNDARY_VERSION_VALUE_RE = re.compile(r"[0-9][0-9A-Za-z.+_-]{0,63}")
_BOUNDARY_MAJOR_VALUE_RE = re.compile(r"[0-9]{1,4}")
#: VM path settings are single-quoted into the remote shell; same charset as
#: remote_agent.sh's ``_boundary_invalid_setting``.
_BOUNDARY_VM_PATH_RE = re.compile(r"/[A-Za-z0-9._/+-]{1,511}")
#: remote_agent.sh's AGENT_ROOT charset (no ``+``); ``..`` segments are refused separately.
_BOUNDARY_AGENT_ROOT_RE = re.compile(r"[A-Za-z0-9._/-]{1,512}")
_BOUNDARY_DEFAULT_AGENT_ROOT = "workbay-sandbox"

#: Pin-resolution outcomes when a transport script was selected but yields no usable pin.
BOUNDARY_PIN_UNPARSEABLE = "unparseable_boundary_pin"
BOUNDARY_PIN_ABSENT = "no_boundary_pin"
BOUNDARY_PIN_UNREADABLE = "transport_script_unreadable"
#: A symlinked transport that dispatch would NOT authenticate as the canonical installed payload.
BOUNDARY_PIN_SYMLINK = "transport_script_symlink"

_PROBE_REMOTE_BOUNDARY_TTL_S = 60.0
#: Transport-unverified results are coalesced briefly, never held for the full TTL.
_PROBE_REMOTE_BOUNDARY_UNVERIFIED_TTL_S = 10.0
#: Default SSH bound for the boundary hop, before the outer-budget cap.
_BOUNDARY_PROBE_TIMEOUT_S = 15.0
#: Below this the boundary hop is skipped as ``budget_exhausted`` ([RES-02]).
_BOUNDARY_PROBE_MIN_TIMEOUT_S = 2.0
#: Headroom inside ``bounded_probe``'s per-probe deadline for payload assembly.
_BOUNDARY_PROBE_BUDGET_MARGIN_S = 1.5
#: Per-candidate interpreter bound on the VM (system ``timeout``, else a POSIX watchdog).
_BOUNDARY_REMOTE_CANDIDATE_TIMEOUT_S = 12

_BoundaryCacheKey = tuple[str, str, int, str, str, str]
_probe_remote_boundary_cache: dict[_BoundaryCacheKey, tuple[float, dict[str, Any]]] = {}
_probe_remote_boundary_inflight: dict[_BoundaryCacheKey, threading.Event] = {}
_probe_remote_boundary_lock = threading.Lock()


def clear_remote_boundary_probe_cache() -> None:
    """Drop cached boundary verdicts (tests / operator refresh). In-flight probes are untouched."""
    with _probe_remote_boundary_lock:
        _probe_remote_boundary_cache.clear()


def _parse_boundary_assignment(raw: bytes, value_re: re.Pattern[str]) -> str | None:
    """Literal shell assignment value (optionally quoted, optional trailing ``# comment``), or None.

    Mirrors how bash reads ``NAME=value # note``: the word ends at unquoted
    whitespace and a ``#`` only starts a comment after whitespace, so
    ``0.3.67#x`` stays one (malformed) word. Anything else after the word
    (``;``, a second word, an unbalanced quote) is malformed.
    """
    try:
        text = raw.decode("ascii")
    except UnicodeDecodeError:
        return None
    if text[:1] in ("'", '"'):
        close = text.find(text[0], 1)
        if close < 0:
            return None
        value, rest = text[1:close], text[close + 1 :]
    else:
        word = re.match(r"[^ \t]*", text)
        value = word.group(0) if word else ""
        rest = text[len(value) :]
    if rest and not (rest[0] in " \t" and (rest.strip(" \t") == "" or rest.lstrip(" \t").startswith("#"))):
        return None
    if value_re.fullmatch(value) is None:
        return None
    return value


_SHELL_HEREDOC_RE = re.compile(
    rb"<<(-?)[ \t]*(?:'([A-Za-z_][A-Za-z0-9_]*)'|\"([A-Za-z_][A-Za-z0-9_]*)\"|\\?([A-Za-z_][A-Za-z0-9_]*))"
)
_SHELL_UNQUOTED_SPECIAL_RE = re.compile(rb"[\\'\"#$<]")
_SHELL_DQ_SPECIAL_RE = re.compile(rb'[\\"]')
_SHELL_ANSI_SPECIAL_RE = re.compile(rb"[\\']")
_SHELL_COMMENT_PRECEDERS = frozenset(b" \t;&|()")


class _ShellTopLevelTracker:
    """Line-granular shell lexer state: is the NEXT line a top-level command line?

    Tracks just enough of bash's lexing to tell a top-level ``NAME=value``
    assignment from the same text inside a heredoc body (``<<WORD`` /
    ``<<-WORD``, quoted or not), a multi-line ``'...'`` / ``"..."`` / ``$'...'``
    string (remote_agent.sh's ``bash -c '...'`` host resolver sets
    ``_BOUNDARY_PROTOCOL_MAJOR=$6`` at column 0 inside one) or after a comment.
    Pure data scan; nothing is evaluated.
    """

    def __init__(self) -> None:
        self.quote: bytes | None = None
        self.heredoc: tuple[bytes, bool] | None = None
        self.pending: list[tuple[bytes, bool]] = []

    def at_top_level(self) -> bool:
        return self.quote is None and self.heredoc is None

    def advance(self, line: bytes) -> None:
        body = line.rstrip(b"\r\n")
        if self.heredoc is not None:
            delimiter, strip_tabs = self.heredoc
            if (body.lstrip(b"\t") if strip_tabs else body) == delimiter:
                self.heredoc = self.pending.pop(0) if self.pending else None
            return
        index, length = 0, len(body)
        while index < length:
            if self.quote == b"'":
                close = body.find(b"'", index)
                if close < 0:
                    return
                self.quote, index = None, close + 1
                continue
            if self.quote is not None:
                special = (_SHELL_DQ_SPECIAL_RE if self.quote == b'"' else _SHELL_ANSI_SPECIAL_RE).search(body, index)
                if special is None:
                    return
                if special.group() == b"\\":
                    index = special.start() + 2
                    continue
                self.quote, index = None, special.end()
                continue
            special = _SHELL_UNQUOTED_SPECIAL_RE.search(body, index)
            if special is None:
                break
            index, char = special.start(), special.group()
            if char == b"\\":
                index += 2
            elif char == b"#":
                if index == 0 or body[index - 1] in _SHELL_COMMENT_PRECEDERS:
                    break
                index += 1
            elif char in (b"'", b'"'):
                self.quote, index = char, index + 1
            elif char == b"$":
                if body[index + 1 : index + 2] == b"'":
                    self.quote, index = b"$'", index + 2
                else:
                    index += 1
            elif body.startswith(b"<<<", index):
                index += 3
            elif body.startswith(b"<<", index):
                heredoc = _SHELL_HEREDOC_RE.match(body, index)
                if heredoc is None:
                    index += 2
                    continue
                word = heredoc.group(2) or heredoc.group(3) or heredoc.group(4)
                self.pending.append((word, heredoc.group(1) == b"-"))
                index = heredoc.end()
            else:
                index += 1
        if self.pending and self.quote is None:
            # A heredoc body starts on the line after its command line.
            self.heredoc = self.pending.pop(0)


def _scan_boundary_pin(stream: Any) -> tuple[tuple[str, int] | None, str | None]:
    """``((version, major), None)`` or ``(None, reason)`` from a transport byte stream.

    Only top-level column-0 literal assignments count; the first of each wins.
    The protocol major defaults to 1 when no top-level assignment exists, like
    the script's ``${_BOUNDARY_PROTOCOL_MAJOR:-1}``.
    """
    tracker = _ShellTopLevelTracker()
    version: str | None = None
    major: int | None = None
    scanned = 0
    while scanned < _BOUNDARY_SPEC_MAX_BYTES:
        line = stream.readline(_BOUNDARY_SCAN_MAX_LINE + 1)
        if not line:
            break
        scanned += len(line)
        if len(line) > _BOUNDARY_SCAN_MAX_LINE:
            return None, BOUNDARY_PIN_UNPARSEABLE
        if line.startswith(b"_BOUNDARY_") and tracker.at_top_level():
            body = line.rstrip(b"\r\n")
            if version is None and (match := _BOUNDARY_VERSION_LINE_RE.fullmatch(body)):
                if len(line) > _BOUNDARY_SPEC_MAX_LINE:
                    return None, BOUNDARY_PIN_UNPARSEABLE
                version = _parse_boundary_assignment(match.group(1), _BOUNDARY_VERSION_VALUE_RE)
                if version is None:
                    return None, BOUNDARY_PIN_UNPARSEABLE
            elif major is None and (match := _BOUNDARY_MAJOR_LINE_RE.fullmatch(body)):
                if len(line) > _BOUNDARY_SPEC_MAX_LINE:
                    return None, BOUNDARY_PIN_UNPARSEABLE
                parsed = _parse_boundary_assignment(match.group(1), _BOUNDARY_MAJOR_VALUE_RE)
                if parsed is None:
                    return None, BOUNDARY_PIN_UNPARSEABLE
                major = int(parsed)
            if version is not None and major is not None:
                break
        tracker.advance(line)
    if version is None:
        return None, BOUNDARY_PIN_ABSENT
    return (version, 1 if major is None else major), None


def _read_canonical_transport_link_pin(path: Path) -> tuple[tuple[str, int] | None, str | None]:
    """Pin of a symlinked transport, read only through dispatch's own authentication. Never raises.

    Managed dispatch (``remote_exec._read_transport_source``) admits a
    symlinked ``scripts/remote_agent.sh`` only when it names the canonical
    installed ``workbay_system/payload/scripts/remote_agent.sh`` exactly, every
    parent is pinned symlink-free (no ``..`` escape) and the bytes match the
    wheel's RECORD proof. The pin is scanned from that authenticated buffer,
    so the gate reads exactly what dispatch would run. Any other link is
    ``transport_script_symlink`` — distinct from an unreadable file.
    """
    try:
        from workbay_orchestrator_mcp.orchestration.adapters import remote_exec  # noqa: PLC0415

        source, _opened = remote_exec._read_transport_source(path)
        data = source.data
        if not isinstance(data, bytes):
            return None, BOUNDARY_PIN_SYMLINK
    except Exception:  # noqa: BLE001 - an unauthenticated link is a typed reason, never a raise
        return None, BOUNDARY_PIN_SYMLINK
    return _scan_boundary_pin(io.BytesIO(data))


def _read_boundary_pin_file(path: Path) -> tuple[tuple[str, int] | None, str | None]:
    """Read one transport script's pin without following an unauthenticated symlink. Never raises.

    A symlink is only read through dispatch's canonical-installed-payload
    authentication (:func:`_read_canonical_transport_link_pin`); any other
    link yields ``transport_script_symlink``.
    """
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        mode = os.lstat(path).st_mode
        if stat.S_ISLNK(mode):
            return _read_canonical_transport_link_pin(Path(path))
        if not stat.S_ISREG(mode):
            return None, BOUNDARY_PIN_UNREADABLE
        fd = os.open(path, flags)
    except OSError:
        return None, BOUNDARY_PIN_UNREADABLE
    try:
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return None, BOUNDARY_PIN_UNREADABLE
            return _scan_boundary_pin(stream)
    except OSError:
        return None, BOUNDARY_PIN_UNREADABLE


@dataclass(frozen=True)
class _BoundaryPin:
    """The transport script the boundary gate reads and what its pin parsed to."""

    path: Path | None
    spec: tuple[str, int] | None = None
    reason: str | None = None


def _dispatchable_transport(path: Path) -> bool:
    """``resolve_transport``'s admittance (regular file, executable), via lstat so a link is not followed."""
    try:
        return stat.S_ISREG(os.lstat(path).st_mode) and os.access(path, os.X_OK)
    except OSError:
        return False


def _boundary_transport_candidates(workspace_root: Path | str | None, *, allow_packaged_fallback: bool) -> list[Path]:
    """Transport scripts in managed-dispatch order (worktree, primary, packaged)."""
    candidates: list[Path] = []
    try:
        target = _resolve_probe_start_dir(workspace_root)
    except ProbeRootUnresolvedError:
        return candidates
    candidates.append(target.joinpath(*_BOUNDARY_SCRIPT_RELPATH))
    primary = _resolve_remote_probe_repo_root(target)
    if os.path.realpath(primary) != os.path.realpath(target):
        candidates.append(primary.joinpath(*_BOUNDARY_SCRIPT_RELPATH))
    if allow_packaged_fallback:
        from workbay_orchestrator_mcp.orchestration.adapters.remote_exec import (  # noqa: PLC0415
            _packaged_transport_script,
        )

        packaged, _outcome = _packaged_transport_script()
        if packaged is not None:
            candidates.append(Path(packaged))
    return candidates


def _executable_symlink(candidate: Path) -> bool:
    """True only for a symlink whose target is an executable regular file.

    Mirrors dispatch's ``_inspect_transport_candidate`` (``is_file()`` and
    ``os.X_OK`` through the link); any ``OSError`` (dangling link, loop,
    permission) is treated as not selectable so discovery falls through.
    """
    try:
        return os.path.islink(candidate) and candidate.is_file() and os.access(candidate, os.X_OK)
    except OSError:
        return False


def _resolve_boundary_pin(
    workspace_root: Path | str | None = None,
    *,
    transport_script: Path | str | None = None,
    allow_packaged_fallback: bool = False,
) -> _BoundaryPin:
    """Select the transport dispatch runs and read its pin. Never raises.

    Order mirrors managed dispatch (``resolve_transport(prefer_primary=False)``):
    an explicit ``transport_script`` (offload preflight's resolution) wins;
    else the target directory's own ``scripts/remote_agent.sh`` (a linked
    worktree is NOT collapsed first), then the primary checkout's, then the
    packaged payload copy only when ``allow_packaged_fallback``. A discovered
    candidate must be an executable regular file, as dispatch requires; a
    symlink is selected only when its target is an executable regular file
    (dispatch would follow it; a dangling, looping or non-executable link
    falls through to the next candidate, as dispatch does) and is then only
    read through dispatch's canonical-installed-payload authentication.
    ``path is None`` means no transport was found and the gate stays silent.
    """
    try:
        if transport_script is not None:
            path = Path(transport_script).expanduser()
        else:
            path = None
            for candidate in _boundary_transport_candidates(
                workspace_root, allow_packaged_fallback=allow_packaged_fallback
            ):
                if _dispatchable_transport(candidate) or _executable_symlink(candidate):
                    path = candidate
                    break
            if path is None:
                return _BoundaryPin(None)
        spec, reason = _read_boundary_pin_file(path)
    except Exception:  # noqa: BLE001 - a spec read must never break availability
        return _BoundaryPin(None)
    return _BoundaryPin(path, spec, reason)


def read_workspace_boundary_spec(
    workspace_root: Path | str | None = None,
    *,
    transport_script: Path | str | None = None,
    allow_packaged_fallback: bool = False,
) -> tuple[str, int] | None:
    """Return the transport's ``(boundary version, protocol major)`` pin, or None.

    Pure local data read of the ``scripts/remote_agent.sh`` dispatch would run
    (see :func:`_resolve_boundary_pin` for the selection order) — the script is
    never executed or sourced. Only top-level column-0 literal
    ``_BOUNDARY_RUNTIME_VERSION=`` / ``_BOUNDARY_PROTOCOL_MAJOR=`` assignments
    count: lines inside heredocs, multi-line quoted strings or comments are
    skipped, and a trailing ``# comment`` is ignored. The protocol major
    defaults to 1 when absent, like the script. Returns None when no transport
    resolves, it is a symlink dispatch would not authenticate as the canonical
    installed payload or not a regular file, the read exceeds its
    bound, or a pin line is malformed, oversized or carries control
    characters. Never raises.
    """
    return _resolve_boundary_pin(
        workspace_root,
        transport_script=transport_script,
        allow_packaged_fallback=allow_packaged_fallback,
    ).spec


def workspace_carries_orchestrator_source(root: Path | str | None) -> bool:
    """True when ``root`` holds the orchestrator source tree (remote_agent.sh's ``lane_source`` predicate).

    No-follow walk: every component under ``root`` must be a real directory and
    the marker a regular file, so a symlink cannot claim the exemption. Never raises.
    """
    if root is None:
        return False
    try:
        current = Path(root).expanduser().resolve(strict=True)
        *dirs, leaf = _LANE_SOURCE_MARKER_RELPATH
        for part in dirs:
            current = current / part
            if not stat.S_ISDIR(os.lstat(current).st_mode):
                return False
        return stat.S_ISREG(os.lstat(current / leaf).st_mode)
    except (OSError, TypeError, ValueError, RuntimeError):
        return False


def _remote_boundary_settings() -> tuple[str, str, str] | None:
    """Validated ``(override python, venv root, agent root)`` VM settings, or None when invalid.

    The agent root follows remote_agent.sh's ``AGENT_ROOT=${WORKBAY_REMOTE_AGENT_ROOT-workbay-sandbox}``
    validation: a set-but-empty value, characters outside ``[A-Za-z0-9/_.-]``
    and ``..`` path segments are refused.
    """
    override = os.environ.get("WORKBAY_REMOTE_BOUNDARY_PYTHON", "")
    venv_root = os.environ.get("WORKBAY_REMOTE_BOUNDARY_VENV_ROOT", "")
    agent_root = os.environ.get("WORKBAY_REMOTE_AGENT_ROOT", _BOUNDARY_DEFAULT_AGENT_ROOT)
    for value in (override, venv_root):
        if value and _BOUNDARY_VM_PATH_RE.fullmatch(value) is None:
            return None
    if (
        _BOUNDARY_AGENT_ROOT_RE.fullmatch(agent_root) is None
        or agent_root.startswith("-")
        or "/../" in f"/{agent_root}/"
    ):
        return None
    return override, venv_root, agent_root


# ---------------------------------------------------------------------------
# Host-side parity (zero SSH)
# ---------------------------------------------------------------------------


def _host_boundary_runtime_identity() -> tuple[str | None, Any]:
    """``(mcp-workbay-orchestrator version, BOUNDARY_PROTOCOL_MAJOR)`` of this process.

    Same semantics as the remote checker: a missing ``workbay_protocol`` module
    means major 1; an unknown version is None. Never raises.
    """
    try:
        import importlib.metadata as importlib_metadata  # noqa: PLC0415

        version: str | None = importlib_metadata.version("mcp-workbay-orchestrator")
    except Exception:  # noqa: BLE001 - an unknown host version is unverified, not a refusal
        version = None
    try:
        major: Any = getattr(importlib.import_module("workbay_protocol"), "BOUNDARY_PROTOCOL_MAJOR", 1)
    except ModuleNotFoundError as exc:
        major = 1 if exc.name == "workbay_protocol" else None
    except Exception:  # noqa: BLE001
        major = None
    return version, major


def _host_data_dir() -> str:
    return os.environ.get("XDG_DATA_HOME") or f"{os.environ.get('HOME', '')}/.local/share"


def _host_env_dist_version(env_dir: Path | str, dist: str) -> str | None:
    """Version of ``dist`` (normalized dist-info prefix) installed in a host venv, from directory names only."""
    prefix = f"{dist}-"
    try:
        for entry in sorted(Path(env_dir, "lib").glob(f"python*/site-packages/{prefix}*.dist-info")):
            return entry.name[len(prefix) : -len(".dist-info")]
    except OSError:
        return None
    return None


def _host_uv_tool_versions() -> list[tuple[str, str | None]]:
    """``(interpreter, version)`` for the host uv-tool rungs, read from dist-info directory names.

    Mirrors the uv-tool rungs of the resolver the host ladder runs locally.
    Reads directory names only — no interpreter is started.
    """
    tools = os.environ.get("UV_TOOL_DIR") or f"{_host_data_dir()}/uv/tools"
    rungs: list[tuple[str, str | None]] = []
    for tool in ("workbay", "mcp-workbay-orchestrator"):
        interpreter = f"{tools}/{tool}/bin/python"
        if not os.access(interpreter, os.X_OK):
            continue
        rungs.append((interpreter, _host_env_dist_version(f"{tools}/{tool}", "mcp_workbay_orchestrator")))
    return rungs


def _host_protocol_dist_version() -> str | None:
    """This process's ``workbay-protocol`` distribution version, or None when unknown."""
    try:
        import importlib.metadata as importlib_metadata  # noqa: PLC0415

        return importlib_metadata.version("workbay-protocol")
    except Exception:  # noqa: BLE001 - unknown is "cannot cross-check", never a raise
        return None


def _host_ladder_rung_carrying(expected_version: str) -> tuple[str, str] | None:
    """``(source, interpreter)`` of the first host ladder rung carrying ``expected_version``, else None.

    remote_agent.sh's host ``declared`` rung runs ``_boundary_runtime_resolve``
    with ``WORKBAY_REMOTE_BOUNDARY_VENV_ROOT`` unset, so it only consults the
    version-keyed venv (``${XDG_DATA_HOME:-$HOME/.local/share}/workbay-boundary-<expected>``)
    and the ``workbay`` / ``mcp-workbay-orchestrator`` uv tools — never an
    arbitrary uvx / pipx / project venv the MCP server happens to run from.
    A rung counts only when its interpreter is executable and its
    ``mcp-workbay-orchestrator`` dist-info carries ``expected_version``. The
    protocol major is attested by the caller (the active process reports it
    at the same release); a rung whose ``workbay-protocol`` dist-info differs
    from this process's does not count. Directory names only — no
    interpreter is started. Never raises.
    """
    try:
        data = _host_data_dir()
        tools = os.environ.get("UV_TOOL_DIR") or f"{data}/uv/tools"
        protocol = _host_protocol_dist_version()
        rungs = (
            ("version_keyed", f"{data}/workbay-boundary-{expected_version}"),
            ("uv_tool", f"{tools}/workbay"),
            ("uv_tool", f"{tools}/mcp-workbay-orchestrator"),
        )
        for source, env_dir in rungs:
            interpreter = f"{env_dir}/bin/python"
            if not os.access(interpreter, os.X_OK):
                continue
            if _host_env_dist_version(env_dir, "mcp_workbay_orchestrator") != expected_version:
                continue
            rung_protocol = _host_env_dist_version(env_dir, "workbay_protocol")
            if protocol is not None and rung_protocol is not None and rung_protocol != protocol:
                continue
            return source, interpreter
    except (OSError, ValueError):
        return None
    return None


def check_host_boundary_runtime(
    expected_version: str,
    expected_protocol_major: int = 1,
    *,
    transport_script: Path | str | None = None,
) -> dict[str, Any]:
    """Zero-SSH host-side parity check against the transport pin (``scope="host"``).

    remote_agent.sh's host ladder (``_host_workbay_resolve_python``) runs for
    every RemoteExecAdapter backend and, on a consumer repo, reaches its
    declared rung: the boundary resolver run on the HOST, refusing with exit 76
    (review-cycle reserve) / 78 (prepare-submit) when the host WorkBay runtime
    differs from the transport's pin. This compares the active process's
    ``mcp-workbay-orchestrator`` version and ``BOUNDARY_PROTOCOL_MAJOR`` with
    the pin in well under a millisecond.

    Fails closed (``version_mismatch`` / ``protocol_incompatible``) only when
    the ladder deterministically reaches the declared rung and no other host
    declared-rung candidate could satisfy the pin; otherwise ``unverified``
    with a fixed ``reason``: ``host_workbay_python_rung`` (``WORKBAY_PYTHON``
    wins first), ``host_boundary_override`` (``WORKBAY_BOUNDARY_PYTHON`` names
    another interpreter), ``host_checkout_rung`` (the transport's root is a
    WorkBay checkout), ``host_alternate_rung`` (a keyed venv / uv tool on the
    host carries the pinned version) or ``host_version_unknown``.

    ``ok`` is reported only when a real host ladder rung — the version-keyed
    venv or a ``workbay`` / ``mcp-workbay-orchestrator`` uv tool, the only
    rungs the declared resolver consults — carries the pin; ``source`` /
    ``interpreter`` name that rung ([DIAG-02]). When only the active process
    matches (e.g. the MCP server runs from uvx, pipx or a project venv) the
    verdict is ``unverified`` / ``host_rung_unverified``. Never raises.
    """
    base: dict[str, Any] = {
        "scope": BOUNDARY_SCOPE_HOST,
        "expected_version": expected_version,
        "expected_protocol_major": expected_protocol_major,
        "source": "active_process",
        "interpreter": sys.executable or "-",
    }

    def _unverified(reason: str) -> dict[str, Any]:
        return {**base, "status": BOUNDARY_UNVERIFIED, "reason": reason}

    if (
        not isinstance(expected_version, str)
        or _BOUNDARY_VERSION_VALUE_RE.fullmatch(expected_version) is None
        or type(expected_protocol_major) is not int
        or expected_protocol_major < 0
    ):
        return _unverified("invalid_expected_spec")
    if os.environ.get("WORKBAY_PYTHON"):
        return _unverified("host_workbay_python_rung")
    if os.environ.get("WORKBAY_BOUNDARY_PYTHON"):
        return _unverified("host_boundary_override")
    if transport_script is not None:
        try:
            root = Path(transport_script).expanduser().absolute().parent.parent
            if ((root / "packages").is_dir() and os.access(root / ".venv" / "bin" / "python", os.X_OK)) or (
                (root / "packages" / "mcp-workbay-orchestrator").is_dir() and shutil.which("uv")
            ):
                return _unverified("host_checkout_rung")
        except (OSError, ValueError, RuntimeError):
            return _unverified("host_checkout_rung")
    version, major = _host_boundary_runtime_identity()
    if version is None:
        return _unverified("host_version_unknown")
    verdict: dict[str, Any] | None = None
    if version != expected_version:
        verdict = {**base, "status": BOUNDARY_VERSION_MISMATCH, "found_version": version}
    elif type(major) is not int:
        verdict = {
            **base,
            "status": BOUNDARY_PROTOCOL_INCOMPATIBLE,
            "found_version": version,
            "found_protocol_major": type(major).__name__,
        }
    elif major != expected_protocol_major:
        verdict = {
            **base,
            "status": BOUNDARY_PROTOCOL_INCOMPATIBLE,
            "found_version": version,
            "found_protocol_major": str(major),
        }
    if verdict is None:
        found = {"found_version": version, "found_protocol_major": str(major)}
        rung = _host_ladder_rung_carrying(expected_version)
        if rung is None:
            return {**_unverified("host_rung_unverified"), **found}
        source, interpreter = rung
        return {**base, "status": BOUNDARY_OK, **found, "source": source, "interpreter": interpreter}
    try:
        data = _host_data_dir()
        if os.access(f"{data}/workbay-boundary-{expected_version}/bin/python", os.X_OK) or any(
            found == expected_version for _interpreter, found in _host_uv_tool_versions()
        ):
            return {**_unverified("host_alternate_rung"), "found_version": version}
    except (OSError, ValueError):
        pass
    return verdict


# ---------------------------------------------------------------------------
# VM-side parity (one bounded SSH hop)
# ---------------------------------------------------------------------------

# Per-candidate check run with ``python -I`` on the VM. Mirrors the inline
# checker in remote_agent.sh's _boundary_runtime_resolve (``import tomllib`` so
# a Python < 3.11 candidate fails the same way, exact-int major, same
# control-plane imports) but prints a fixed WORKBAY_BOUNDARY_* marker whose
# values are restricted to printable non-space ASCII.
_BOUNDARY_REMOTE_CHECKER = """\
import importlib
import importlib.metadata
import re
import sys
import tomllib

expected, major = sys.argv[1:3]


def clean(value):
    return re.sub(r"[^\\x21-\\x7e]", "_", str(value))[:256] or "-"


def refuse(kind, **fields):
    print("WORKBAY_BOUNDARY_" + kind, *(key + "=" + clean(value) for key, value in fields.items()))
    sys.exit(3)


try:
    found = importlib.metadata.version("mcp-workbay-orchestrator")
except importlib.metadata.PackageNotFoundError as exc:
    refuse("MISSING", error_type=type(exc).__name__, module="mcp-workbay-orchestrator")
if found != expected:
    refuse("VERSION_MISMATCH", expected=expected, found=found)
try:
    found_major = getattr(importlib.import_module("workbay_protocol"), "BOUNDARY_PROTOCOL_MAJOR", 1)
except ModuleNotFoundError as exc:
    if exc.name != "workbay_protocol":
        refuse("MISSING", error_type=type(exc).__name__, module=exc.name)
    found_major = 1
except Exception as exc:
    refuse("MISSING", error_type=type(exc).__name__, module="workbay_protocol")
if type(found_major) is not int:
    refuse("PROTOCOL_INCOMPATIBLE", expected_major=major, found_major=type(found_major).__name__)
if str(found_major) != major:
    refuse("PROTOCOL_INCOMPATIBLE", expected_major=major, found_major=found_major)
for name in (
    "workbay_orchestrator_mcp.orchestration.execution_preflight",
    "workbay_orchestrator_mcp.orchestration.preflight_attestation",
    "workbay_orchestrator_mcp.orchestration.plan_review_driver",
    "workbay_orchestrator_mcp.orchestration.adapters.remote_exec",
):
    try:
        importlib.import_module(name)
    except Exception as exc:
        refuse("MISSING", error_type=type(exc).__name__, module=getattr(exc, "name", None) or name)
print("WORKBAY_BOUNDARY_OK version=" + clean(found) + " major=" + str(found_major))
"""

# POSIX sh ladder mirroring _boundary_runtime_resolve with no lane source: an
# explicit override is authoritative; otherwise version-keyed venv, uv tools,
# then the agent-root venv (only when executable). First OK wins; otherwise the
# first existing candidate's refusal is reported (else the last rung's). Rungs
# are fixed words and each path is computed in a ``case`` arm, so a path with
# spaces (XDG_DATA_HOME, UV_TOOL_DIR, HOME) is never word-split. Every
# candidate runs under the system ``timeout`` or, on a host without one, the
# same pure-shell watchdog remote_agent.sh's _boundary_runtime_probe uses
# ([RES-02]): exit 124 on expiry, TERM then KILL after a 2s grace.
_BOUNDARY_REMOTE_LADDER = """\
expected=$1 major=$2 override=$3 venv_root=$4 agent_root=$5 checker=$6 tsecs=$7
nl='
'
data=${XDG_DATA_HOME:-$HOME/.local/share}
tools=${UV_TOOL_DIR:-$data/uv/tools}
keyed=${venv_root:-$data}/workbay-boundary-$expected
case $agent_root in /*) ;; *) agent_root=$HOME/$agent_root ;; esac
tmo=
for d in /usr/bin /bin /usr/sbin /sbin; do
    if [ -x "$d/timeout" ]; then tmo=$d/timeout; break; fi
done
bounded() {
    if [ -n "$tmo" ]; then
        "$tmo" -k 2 "$tsecs" "$@"
        return $?
    fi
    "$@" &
    probe_pid=$!
    PATH=/usr/bin:/bin:/usr/sbin:/sbin /bin/sh -c '
        expired=0
        trap '"'"'kill "$s" 2>/dev/null; wait "$s" 2>/dev/null; exit "$expired"'"'"' TERM
        sleep "$2" & s=$!
        wait "$s"
        expired=124
        kill -TERM "$1" 2>/dev/null
        sleep 2 & s=$!
        wait "$s"
        kill -KILL "$1" 2>/dev/null
        exit 124
    ' workbay-boundary-watchdog "$probe_pid" "$tsecs" >/dev/null 2>&1 &
    watchdog_pid=$!
    probe_rc=0 watchdog_rc=0
    wait "$probe_pid" || probe_rc=$?
    kill -TERM "$watchdog_pid" 2>/dev/null
    wait "$watchdog_pid" || watchdog_rc=$?
    if [ "$watchdog_rc" -eq 124 ]; then return 124; fi
    return "$probe_rc"
}
if [ -n "$override" ]; then
    rungs=operator_override
else
    rungs='version_keyed uv_tool:workbay uv_tool:mcp-workbay-orchestrator repo_venv'
fi
primary= last= timed_out=
for rung in $rungs; do
    case $rung in
        operator_override) cand=$override ;;
        version_keyed) cand=$keyed/bin/python ;;
        uv_tool:*) cand=$tools/${rung#uv_tool:}/bin/python ;;
        repo_venv) cand=$agent_root/.venv/bin/python ;;
    esac
    src=${rung%%:*}
    if [ "$src" = repo_venv ] && [ ! -x "$cand" ]; then continue; fi
    case $cand in
        /*)
            if [ ! -x "$cand" ]; then
                out="WORKBAY_BOUNDARY_MISSING error_type=FileNotFoundError module=python"
            else
                rc=0
                out=$(bounded "$cand" -I -c "$checker" "$expected" "$major" </dev/null 2>/dev/null) || rc=$?
                out=${out##*"$nl"}
                case "$rc:$out" in
                    "0:WORKBAY_BOUNDARY_OK "*)
                        printf '%s source=%s interpreter=%s\\n' "$out" "$src" "$cand"
                        exit 0 ;;
                    "3:WORKBAY_BOUNDARY_MISSING "*|"3:WORKBAY_BOUNDARY_VERSION_MISMATCH "*) ;;
                    "3:WORKBAY_BOUNDARY_PROTOCOL_INCOMPATIBLE "*) ;;
                    *) out="WORKBAY_BOUNDARY_MISSING error_type=probe_exit_$rc module=-" ;;
                esac
            fi ;;
        *) cand=- out="WORKBAY_BOUNDARY_MISSING error_type=ValueError module=python" ;;
    esac
    last="$out source=$src interpreter=$cand"
    case $out in
        *" error_type=probe_exit_124 "*|*" error_type=probe_exit_137 "*|*" error_type=probe_exit_143 "*)
            if [ -z "$timed_out" ]; then timed_out=$last; fi ;;
    esac
    if [ -z "$primary" ]; then
        case $out in *"FileNotFoundError module=python") ;; *) primary=$last ;; esac
    fi
done
printf '%s\\n' "${timed_out:-${primary:-$last}}"
exit 3
"""

#: Candidate exits meaning "killed by the bound", not "runtime absent": 124 (``timeout`` /
#: the POSIX watchdog), 137 (SIGKILL after the grace) and 143 (SIGTERM). Dispatch gives a
#: candidate 60s + 5s grace, so a 12s preflight expiry is unverified, never a refusal.
_BOUNDARY_CANDIDATE_TIMEOUT_ERRORS = frozenset({"probe_exit_124", "probe_exit_137", "probe_exit_143"})
BOUNDARY_CANDIDATE_TIMEOUT = "candidate_timeout"

_BOUNDARY_MARKER_RE = re.compile(
    r"WORKBAY_BOUNDARY_(OK|VERSION_MISMATCH|PROTOCOL_INCOMPATIBLE|MISSING)((?: [a-z_]{1,32}=[\x21-\x7e]{1,1024}){1,8})"
)
_BOUNDARY_MARKER_MAX_INTERPRETER = 1024
_BOUNDARY_MARKER_INTERPRETER_RE = re.compile(r"[\x20-\x7e]+")
_BOUNDARY_MARKER_FIELDS: Mapping[str, tuple[str, frozenset[str]]] = {
    "OK": (BOUNDARY_OK, frozenset({"version", "major", "source", "interpreter"})),
    "VERSION_MISMATCH": (BOUNDARY_VERSION_MISMATCH, frozenset({"expected", "found", "source", "interpreter"})),
    "PROTOCOL_INCOMPATIBLE": (
        BOUNDARY_PROTOCOL_INCOMPATIBLE,
        frozenset({"expected_major", "found_major", "source", "interpreter"}),
    ),
    "MISSING": (BOUNDARY_MISSING, frozenset({"error_type", "module", "source", "interpreter"})),
}


def _render_remote_boundary_command(
    *, expected_version: str, expected_protocol_major: int, override: str, venv_root: str, agent_root: str
) -> str:
    """One compact ``sh -c`` command; every operand is shlex-quoted data."""
    operands = (
        _BOUNDARY_REMOTE_LADDER,
        "workbay-boundary-probe",
        expected_version,
        str(expected_protocol_major),
        override,
        venv_root,
        agent_root,
        _BOUNDARY_REMOTE_CHECKER,
        str(_BOUNDARY_REMOTE_CANDIDATE_TIMEOUT_S),
    )
    return "sh -c " + " ".join(shlex.quote(operand) for operand in operands)


def _parse_remote_boundary_output(
    stdout: str, *, rc: int, expected_version: str, expected_protocol_major: int
) -> dict[str, Any] | None:
    """Validated verdict fields from the single marker line, or None when garbled.

    The ladder appends `` source=<rung> interpreter=<path>`` last; checker
    values never contain spaces, so the first `` interpreter=`` starts the
    VM path, which may itself contain spaces (``XDG_DATA_HOME`` / ``HOME``)
    but must be printable ASCII.
    """
    lines = [line.strip() for line in stdout.splitlines() if line.strip().startswith("WORKBAY_BOUNDARY_")]
    if len(lines) != 1:
        return None
    head, separator, interpreter = lines[0].partition(" interpreter=")
    if (
        not separator
        or not interpreter
        or len(interpreter) > _BOUNDARY_MARKER_MAX_INTERPRETER
        or _BOUNDARY_MARKER_INTERPRETER_RE.fullmatch(interpreter) is None
        or separator in interpreter
    ):
        return None
    match = _BOUNDARY_MARKER_RE.fullmatch(head)
    if match is None:
        return None
    status, required = _BOUNDARY_MARKER_FIELDS[match.group(1)]
    fields: dict[str, str] = {}
    for token in match.group(2).split():
        key, _, value = token.partition("=")
        if key in fields:
            return None
        fields[key] = value
    if "interpreter" in fields:
        return None
    fields["interpreter"] = interpreter
    if set(fields) != required:
        return None
    if rc != (0 if status == BOUNDARY_OK else 3):
        return None
    verdict: dict[str, Any] = {
        "status": status,
        "source": fields["source"],
        "interpreter": fields["interpreter"],
        "marker": lines[0],
    }
    if status == BOUNDARY_OK:
        if fields["version"] != expected_version or fields["major"] != str(expected_protocol_major):
            return None
        verdict["found_version"] = fields["version"]
        verdict["found_protocol_major"] = fields["major"]
    elif status == BOUNDARY_VERSION_MISMATCH:
        if fields["expected"] != expected_version or fields["found"] == expected_version:
            return None
        verdict["found_version"] = fields["found"]
    elif status == BOUNDARY_PROTOCOL_INCOMPATIBLE:
        if fields["expected_major"] != str(expected_protocol_major):
            return None
        verdict["found_protocol_major"] = fields["found_major"]
    else:
        verdict["error_type"] = fields["error_type"]
        verdict["module"] = fields["module"]
        if fields["error_type"] in _BOUNDARY_CANDIDATE_TIMEOUT_ERRORS:
            # The candidate was killed by the preflight bound: unverified (short
            # TTL), never a fail-closed "provision the runtime" refusal.
            verdict["status"] = BOUNDARY_UNVERIFIED
            verdict["reason"] = BOUNDARY_CANDIDATE_TIMEOUT
    return verdict


def _run_remote_boundary_probe(
    host: str,
    *,
    expected_version: str,
    expected_protocol_major: int,
    settings: tuple[str, str, str],
    timeout: float,
    runner: Callable[..., Any],
) -> dict[str, Any]:
    """One SSH round-trip; returns verdict fields (``status`` + details). Never raises."""
    override, venv_root, agent_root = settings
    command = _render_remote_boundary_command(
        expected_version=expected_version,
        expected_protocol_major=expected_protocol_major,
        override=override,
        venv_root=venv_root,
        agent_root=agent_root,
    )
    connect_timeout = max(1, min(5, int(timeout)))
    try:
        result = runner(
            _ssh_probe_argv(host, command, connect_timeout=connect_timeout),
            capture_output=True,
            text=True,
            errors="replace",
            check=False,
            timeout=timeout,
            stdin=subprocess.DEVNULL,
        )
    except subprocess.TimeoutExpired:
        return {"status": BOUNDARY_UNVERIFIED, "reason": "timeout"}
    except Exception as exc:  # noqa: BLE001 - transport faults degrade to unverified, never raise
        return {"status": BOUNDARY_UNVERIFIED, "reason": f"ssh_error:{type(exc).__name__}"}
    try:
        rc = int(result.returncode)
    except (TypeError, ValueError):
        return {"status": BOUNDARY_UNVERIFIED, "reason": "bad_returncode"}
    if rc == 255:
        # Fixed reason: SSH/proxy diagnostics are never echoed.
        return {"status": BOUNDARY_UNVERIFIED, "reason": "ssh_exit_255"}
    stdout = result.stdout if isinstance(result.stdout, str) else ""
    verdict = _parse_remote_boundary_output(
        stdout,
        rc=rc,
        expected_version=expected_version,
        expected_protocol_major=expected_protocol_major,
    )
    if verdict is None:
        return {"status": BOUNDARY_UNVERIFIED, "reason": "garbled_output", "exit_code": rc}
    return verdict


def probe_remote_boundary_runtime(
    host: str,
    *,
    expected_version: str,
    expected_protocol_major: int = 1,
    timeout: float = _BOUNDARY_PROBE_TIMEOUT_S,
    runner: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Verify the VM boundary runtime matches the overlay pin over one bounded SSH hop.

    Returns a fresh dict with ``status`` in ``ok`` / ``version_mismatch`` /
    ``protocol_incompatible`` / ``missing`` / ``unverified`` plus
    ``scope="vm"``, ``host``, ``expected_version``, ``expected_protocol_major`` and the parsed marker
    fields (``found_version``, ``found_protocol_major``, ``source``,
    ``interpreter``, ``error_type``, ``module``) or an ``unverified`` ``reason``.

    Shares the registry's SSH seam (:func:`_ssh_probe_argv`,
    :func:`_probe_subprocess_run` with ``stdin=DEVNULL``) and refuses a
    malformed host before any subprocess ([SECD-05]). ``timeout`` bounds the
    SSH call ([RES-02]); under :data:`_BOUNDARY_PROBE_MIN_TIMEOUT_S` the hop is
    skipped as ``unverified``/``budget_exhausted``. SSH-backed verdicts are
    cached per ``(host, pin, VM settings)`` with the TTL anchored after the hop
    completes, and concurrent callers for the same key join one in-flight probe,
    so a parallel ``list_available_backends(probe=True)`` sweep pays one SSH
    round-trip. Never raises ([RES-13]).
    """
    host = (host or "").strip()
    major = expected_protocol_major
    base: dict[str, Any] = {
        "scope": BOUNDARY_SCOPE_VM,
        "host": host,
        "expected_version": expected_version,
        "expected_protocol_major": major,
    }

    def _unverified(reason: str) -> dict[str, Any]:
        return {**base, "status": BOUNDARY_UNVERIFIED, "reason": reason}

    if not host or _remote_host_is_malformed(host):
        return _unverified("host_refused")
    if (
        not isinstance(expected_version, str)
        or _BOUNDARY_VERSION_VALUE_RE.fullmatch(expected_version) is None
        or type(major) is not int
        or major < 0
    ):
        return _unverified("invalid_expected_spec")
    settings = _remote_boundary_settings()
    if settings is None:
        return _unverified("invalid_remote_boundary_setting")
    try:
        bound = float(timeout)
    except (TypeError, ValueError):
        bound = float("nan")
    key: _BoundaryCacheKey = (host, expected_version, major, *settings)
    waited = False
    while True:
        with _probe_remote_boundary_lock:
            cached = _probe_remote_boundary_cache.get(key)
            if cached is not None:
                expires_at, payload = cached
                if time.monotonic() < expires_at:
                    return dict(payload)
                del _probe_remote_boundary_cache[key]
            if not math.isfinite(bound) or bound < _BOUNDARY_PROBE_MIN_TIMEOUT_S:
                return _unverified("budget_exhausted")
            event = _probe_remote_boundary_inflight.get(key)
            if event is None:
                event = threading.Event()
                _probe_remote_boundary_inflight[key] = event
                break
        if waited:
            # The owner finished without a cacheable verdict; do not chain waits.
            return _unverified("inflight_probe_uncached")
        # Wait outside the lock ([CON-18]) and never past this caller's bound.
        if not event.wait(bound):
            return _unverified("inflight_probe_timeout")
        waited = True
    try:
        verdict = _run_remote_boundary_probe(
            host,
            expected_version=expected_version,
            expected_protocol_major=major,
            settings=settings,
            timeout=bound,
            runner=runner if runner is not None else _probe_subprocess_run,
        )
        payload = {**base, **verdict}
        ttl = (
            _PROBE_REMOTE_BOUNDARY_UNVERIFIED_TTL_S
            if payload["status"] == BOUNDARY_UNVERIFIED
            else _PROBE_REMOTE_BOUNDARY_TTL_S
        )
        with _probe_remote_boundary_lock:
            # TTL anchored at completion, not start, so a slow hop never shortens it.
            _probe_remote_boundary_cache[key] = (time.monotonic() + ttl, payload)
        return dict(payload)
    finally:
        with _probe_remote_boundary_lock:
            _probe_remote_boundary_inflight.pop(key, None)
        event.set()


def _boundary_version_key(value: str) -> Any:
    """Comparable version key: PEP 440 when ``packaging`` imports, else a numeric tuple."""
    try:
        from packaging.version import InvalidVersion, Version  # noqa: PLC0415
    except ImportError:
        Version = None  # type: ignore[assignment]  # noqa: N806
        InvalidVersion = ValueError  # type: ignore[assignment]  # noqa: N806
    if Version is not None:
        try:
            return Version(value)
        except InvalidVersion:
            return None
    parts = value.split(".")
    if not parts or not all(part.isdigit() for part in parts):
        return None
    return tuple(int(part) for part in parts)


def _host_boundary_refusal_detail(boundary: Mapping[str, Any], code: str) -> str:
    """Detail for a ``scope="host"`` refusal (remote_agent.sh host ladder: exit 76 reserve / 78 prepare-submit)."""
    status = boundary.get("status")
    expected = boundary.get("expected_version") or "?"
    found = boundary.get("found_version") or "?"
    where = f"source={boundary.get('source') or '-'} interpreter={boundary.get('interpreter') or '-'}"
    ladder = (
        "remote_agent.sh's host ladder would refuse every remote backend (exit 76 at the review-cycle "
        "reserve, 78 at prepare-submit)"
    )
    if status == BOUNDARY_PROTOCOL_INCOMPATIBLE:
        return (
            f"{code} scope=host expected={expected} expected_major={boundary.get('expected_protocol_major')} "
            f"found_major={boundary.get('found_protocol_major') or '?'} ({where}). {ladder}. Install a host "
            f"WorkBay runtime speaking this protocol major (mcp-workbay-orchestrator=={expected}) or refresh "
            "the repo overlay (`workbay update --target .`)."
        )
    head = f"{code} scope=host expected={expected} found={found} ({where}). {ladder}."
    expected_key = _boundary_version_key(str(expected))
    found_key = _boundary_version_key(str(found))
    try:
        host_ahead = None if expected_key is None or found_key is None else found_key > expected_key
    except TypeError:
        host_ahead = None
    if host_ahead is True:
        return (
            f"{head} The repo's scripts/remote_agent.sh overlay is behind the host WorkBay CLI: run "
            "`workbay update --target .` to refresh the repo overlay (do not run `make workbay-update`, "
            "which can downgrade the workbay CLI)."
        )
    return (
        f"{head} Align the host WorkBay runtime (uv tool mcp-workbay-orchestrator=={expected}, or "
        "WORKBAY_BOUNDARY_PYTHON naming a host interpreter that carries it) with the repo overlay."
    )


def boundary_refusal_detail(boundary: Mapping[str, Any]) -> str:
    """Actionable one-paragraph detail for a boundary refusal verdict (host or VM scope)."""
    status = boundary.get("status")
    code = BOUNDARY_REFUSAL_CODES.get(str(status), "boundary_runtime_unverified")
    if boundary.get("scope") == BOUNDARY_SCOPE_HOST and status in BOUNDARY_REFUSAL_STATUSES:
        return _host_boundary_refusal_detail(boundary, code)
    host = boundary.get("host") or "?"
    expected = boundary.get("expected_version") or "?"
    where = f"source={boundary.get('source') or '-'} interpreter={boundary.get('interpreter') or '-'}"
    if status == BOUNDARY_VERSION_MISMATCH:
        found = boundary.get("found_version") or "?"
        head = f"{code} expected={expected} found={found} host={host} ({where})."
        expected_key = _boundary_version_key(str(expected))
        found_key = _boundary_version_key(str(found))
        try:
            vm_ahead = None if expected_key is None or found_key is None else found_key > expected_key
        except TypeError:
            vm_ahead = None
        if vm_ahead is True:
            return (
                f"{head} The repo's scripts/remote_agent.sh overlay is behind the VM boundary runtime: "
                "run `workbay update --target .` to refresh the repo overlay (do not run "
                "`make workbay-update`, which can downgrade the workbay CLI)."
            )
        if vm_ahead is False:
            return (
                f"{head} The VM boundary runtime is behind the repo overlay: upgrade the remote VM "
                f"boundary runtime to mcp-workbay-orchestrator=={expected} (see "
                "docs/runbooks/remote-gate-provisioning.md)."
            )
        return (
            f"{head} Align the repo overlay (`workbay update --target .`) and the VM boundary "
            f"runtime (mcp-workbay-orchestrator=={expected})."
        )
    if status == BOUNDARY_PROTOCOL_INCOMPATIBLE:
        return (
            f"{code} expected={expected} expected_major={boundary.get('expected_protocol_major')} "
            f"found_major={boundary.get('found_protocol_major') or '?'} host={host} ({where}). "
            f"Provision a boundary runtime speaking this protocol major "
            f"(mcp-workbay-orchestrator=={expected}) on the VM or refresh the repo overlay."
        )
    if status == BOUNDARY_MISSING:
        return (
            f"{code} expected={expected} found=none error_type={boundary.get('error_type') or '-'} "
            f"module={boundary.get('module') or '-'} host={host} ({where}). Provision "
            f"mcp-workbay-orchestrator=={expected} on the VM (version-keyed boundary venv or uv tool) "
            "or set WORKBAY_REMOTE_BOUNDARY_PYTHON to an absolute VM interpreter that carries it."
        )
    return f"{code} host={host} reason={boundary.get('reason') or '-'}."


def _remote_boundary_budget_s(started: float) -> float:
    """Seconds left for the boundary hop under ``bounded_probe``'s per-probe deadline."""
    try:
        probe_budget_s = probe_deadline_from_env(PROBE_TIMEOUT_ENV, DEFAULT_PROBE_TIMEOUT_S)
    except Exception:  # noqa: BLE001 - invalid env config must not make the probe raise
        probe_budget_s = DEFAULT_PROBE_TIMEOUT_S
    remaining = started + probe_budget_s - _BOUNDARY_PROBE_BUDGET_MARGIN_S - time.monotonic()
    return min(_BOUNDARY_PROBE_TIMEOUT_S, remaining)


def _boundary_lane_root(lane_root: Path | str | None, workspace_root: Path | str | None) -> Path | str | None:
    """The checkout whose sandbox the VM builds: ``lane_root``, else the (configured) workspace, uncollapsed."""
    if lane_root is not None:
        return lane_root
    try:
        return _resolve_probe_start_dir(workspace_root)
    except ProbeRootUnresolvedError:
        return None


def _refuse_on_boundary(declared: dict[str, Any], probed: dict[str, Any], detail: str) -> dict[str, Any]:
    capabilities = declared.get("capabilities")
    if isinstance(capabilities, BackendCapabilities):
        probed["capabilities"] = _availability_caps(capabilities, is_available=False)
    probed["is_available"] = False
    probed["state"] = AVAIL_UNAVAILABLE
    probed["detail"] = detail
    return probed


def _apply_remote_boundary_gate(
    spec: BackendSpec,
    declared: dict[str, Any],
    *,
    workspace_root: Path | str | None,
    started: float,
    transport_script: Path | str | None = None,
    lane_root: Path | str | None = None,
) -> dict[str, Any]:
    """Attach the boundary verdict to an available RemoteExecAdapter probe; fail closed on refusal.

    Policy (consumer repos, [SECD-05]): availability fails closed on an explicit
    ``version_mismatch`` / ``protocol_incompatible`` / ``missing`` from either
    side — ``scope="host"`` first (zero SSH; remote_agent.sh's host ladder
    exits 76/78 for every RemoteExecAdapter backend), then ``scope="vm"`` (one
    cached SSH hop; the VM ladder exits 7 for codex/analysis turns and the
    remote playbook requires VM parity for every remote offload). ``unverified``
    never refuses.

    The pin comes from ``transport_script`` when given (offload preflight's
    resolution of the lane's transport), else the workspace's own transport
    (see :func:`_resolve_boundary_pin`). When the lane (``lane_root``, else
    ``workspace_root``) carries the orchestrator source, the VM selects the
    ``lane_source`` rung (ADR-006) and ignores the pin: the row stays available
    with a ``lane_source_exempt`` annotation and no SSH. A selected transport
    whose pin is unreadable or unparseable is annotated ``unverified``.

    Returns ``declared`` unchanged when the row does not dispatch through
    ``remote_agent.sh``, the declared probe is not available, or no transport
    resolves. Otherwise returns a shallow copy so the declared probe's own cache
    entry is never mutated.
    """
    if spec.adapter_path != _REMOTE_EXEC_ADAPTER_PATH or declared.get("is_available") is not True:
        return declared
    try:
        pin = _resolve_boundary_pin(workspace_root, transport_script=transport_script)
        if pin.path is None:
            return declared
        transport = str(pin.path)
        if pin.spec is None:
            probed = dict(declared)
            probed["boundary_runtime"] = {
                "status": BOUNDARY_UNVERIFIED,
                "reason": pin.reason or BOUNDARY_PIN_UNPARSEABLE,
                "transport_script": transport,
            }
            return probed
        expected_version, expected_major = pin.spec
        if workspace_carries_orchestrator_source(_boundary_lane_root(lane_root, workspace_root)):
            probed = dict(declared)
            probed["boundary_runtime"] = {
                "status": BOUNDARY_LANE_SOURCE_EXEMPT,
                "expected_version": expected_version,
                "expected_protocol_major": expected_major,
                "detail": _LANE_SOURCE_EXEMPT_DETAIL,
                "transport_script": transport,
            }
            return probed
        host_verdict = check_host_boundary_runtime(expected_version, expected_major, transport_script=pin.path)
        if host_verdict.get("status") in BOUNDARY_REFUSAL_STATUSES:
            probed = dict(declared)
            probed["boundary_runtime"] = {**host_verdict, "transport_script": transport}
            return _refuse_on_boundary(
                declared, probed, f"Host boundary runtime refused: {boundary_refusal_detail(host_verdict)}"
            )
        host = _resolve_remote_gate_host_for_probe(workspace_root=workspace_root)
    except Exception:  # noqa: BLE001 - the boundary gate must not make the probe raise
        return declared
    if not host:
        return declared
    boundary = probe_remote_boundary_runtime(
        host,
        expected_version=expected_version,
        expected_protocol_major=expected_major,
        timeout=_remote_boundary_budget_s(started),
    )
    probed = dict(declared)
    probed["boundary_runtime"] = {**boundary, "transport_script": transport}
    probed["boundary_runtime_host"] = host_verdict
    if boundary.get("status") in BOUNDARY_REFUSAL_STATUSES:
        return _refuse_on_boundary(
            declared,
            probed,
            f"Remote gate '{host}' boundary runtime refused: {boundary_refusal_detail(boundary)}",
        )
    return probed


_REMOTE_AUTH_TRANSPORT_EXIT = -1


def probe_remote_auth(
    backend_id: str,
    *,
    host: str,
    timeout: float,
    runner: Callable[..., Any] | None = None,
    readiness: Literal["status", "catalogue"] = "status",
) -> dict[str, Any]:
    """Run ``backend_id``'s declared AuthPort probe on ``host`` over ssh (implementation note S2).

    Returns ``{"auth_state": REMOTE_AUTH_*, "exit_code": int, "marker": str}``.
    Status codes 0/10/11/12/13/14/15 carry the renderer's auth verdict.
    SSH exit 255, SSH exceptions, and invalid return codes yield
    ``REMOTE_AUTH_UNVERIFIED`` with ``exit_code == -1`` and a diagnostic marker.
    Other unlisted statuses retain their code with ``REMOTE_AUTH_UNVERIFIED``.
    A refused host or a row without an AuthPort yields ``REMOTE_AUTH_NA`` with
    ``exit_code == -1`` and a diagnostic marker.
    ``runner`` defaults to :func:`_probe_subprocess_run` (stdin isolated) and is
    injectable so tests can fake ssh. Never raises.

    ``readiness="catalogue"`` explicitly checks the env key through the row's
    zero-model catalogue command in isolated auth scratch. It returns a fixed
    ``readiness_reason`` and ``execution_qualified=False``; the default status
    contract is preserved, and neither mode qualifies model execution.
    """
    try:
        port = auth_port(backend_id)
    except (KeyError, ValueError, RuntimeError):
        # validate_backend raises RuntimeError for an unknown row; auth_port
        # raises ValueError for a row that declares no port.
        return {"auth_state": REMOTE_AUTH_NA, "exit_code": _REMOTE_AUTH_TRANSPORT_EXIT, "marker": "no_auth_port"}
    # Status remains the default for all existing callers. Catalogue readiness
    # is explicit and uses the row's declared CLI arguments and credential port.
    catalogue_argv: tuple[str, ...] = ()
    metadata: dict[str, Any] = {}
    if readiness == "catalogue":
        declared = BACKENDS[backend_id].list_models_argv
        if port.kind != "env_file" or not declared or len(declared) < 2:
            return {"auth_state": REMOTE_AUTH_NA, "exit_code": -1, "marker": "no_catalogue_probe"}
        catalogue_argv = declared[1:]
        metadata = {"readiness_basis": "api_key_catalogue", "execution_qualified": False}
    elif readiness != "status":
        return {"auth_state": REMOTE_AUTH_NA, "exit_code": -1, "marker": "unknown_readiness"}
    script = render_auth_probe(port, catalogue_argv=catalogue_argv)
    host = (host or "").strip()
    if not host or _remote_host_is_malformed(host):
        return {"auth_state": REMOTE_AUTH_NA, "exit_code": _REMOTE_AUTH_TRANSPORT_EXIT, "marker": "host_refused"}
    run = runner if runner is not None else _probe_subprocess_run
    try:
        result = run(
            _ssh_probe_argv(host, script, connect_timeout=5),
            capture_output=True,
            text=True,
            errors="replace",
            check=False,
            timeout=timeout,
            stdin=subprocess.DEVNULL,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        # Transport never shares a state with a credential failure.
        return {
            **metadata,
            "auth_state": REMOTE_AUTH_UNVERIFIED,
            "exit_code": _REMOTE_AUTH_TRANSPORT_EXIT,
            "marker": f"ssh_error:{type(exc).__name__}",
            **(
                {"readiness_reason": "timeout" if isinstance(exc, subprocess.TimeoutExpired) else "transport"}
                if catalogue_argv
                else {}
            ),
        }
    try:
        rc = int(result.returncode)
    except (TypeError, ValueError):
        return {
            "auth_state": REMOTE_AUTH_UNVERIFIED,
            "exit_code": _REMOTE_AUTH_TRANSPORT_EXIT,
            "marker": "bad_returncode",
        }
    if rc == 255:
        # Use a fixed marker because SSH and proxy diagnostics can contain secrets.
        return {
            **metadata,
            "auth_state": REMOTE_AUTH_UNVERIFIED,
            "exit_code": _REMOTE_AUTH_TRANSPORT_EXIT,
            "marker": "ssh_exit_255",
            **({"readiness_reason": "transport"} if catalogue_argv else {}),
        }
    stdout = result.stdout if isinstance(result.stdout, str) else ""
    lines = [line.strip() for line in stdout.splitlines() if line.strip()]
    # The marker is the ``<PREFIX>_…`` line; a key_info port prints its data
    # line first (implementation note S4), so prefer the prefixed line over "first line".
    prefix = port.marker_prefix() + "_"
    marker = next((line for line in lines if line.startswith(prefix)), lines[0] if lines else "")
    payload: dict[str, Any] = {
        **metadata,
        "auth_state": _REMOTE_AUTH_EXIT_CODES.get(rc, REMOTE_AUTH_UNVERIFIED),
        "exit_code": rc,
        "marker": marker,
    }
    if catalogue_argv:
        # Only renderer-owned, exact marker/exit pairs form catalogue evidence.
        # Never return arbitrary remote stdout (it may include credential text).
        reasons = {
            "catalogue_ok": 0,
            "invalid_key": 12,
            "invalid_credentials": 13,
            "quota": 15,
            "timeout": 14,
            "network": 14,
            "unknown": 14,
            "empty_catalogue": 14,
            "malformed_catalogue": 14,
        }
        reason = next(
            (name for name, code in reasons.items() if rc == code and lines == [prefix + "READINESS_" + name.upper()]),
            None,
        )
        if reason is None:
            # Missing/install/env guards precede the Python catalogue check.
            guards = {10: "INSTALL_MISSING", 11: "AUTH_MISSING", 12: "AUTH_INVALID"}
            if rc in guards and lines == [prefix + guards[rc]]:
                reason = {10: "install_missing", 11: "key_missing", 12: "invalid_key"}[rc]
            else:
                reason = "unknown"
                payload["auth_state"] = REMOTE_AUTH_UNVERIFIED
                payload["marker"] = prefix + "READINESS_" + reason.upper()
        payload["readiness_reason"] = reason
    key_info = _parse_key_info_line(lines)
    if key_info is not None:
        payload["key_info"] = key_info
    elif rc == 0 and port.key_info_url:
        # S4-M-03: a key_info port's AUTH_OK is only credible with a finite,
        # well-formed data line. rc 0 + garbled/missing line -> unverified.
        payload["auth_state"] = REMOTE_AUTH_UNVERIFIED
        payload["key_info_error"] = "missing_or_garbled_data_line"
    credits = _parse_credits_line(lines)
    if credits is not None:
        payload["credits"] = credits
    elif rc == 0 and port.credits_url and payload["auth_state"] == REMOTE_AUTH_AUTHENTICATED:
        # A credits_url port's AUTH_OK is only credible with both readings.
        # Reporting remaining=24.874 without the wallet is the 402-dead lie.
        payload["auth_state"] = REMOTE_AUTH_UNVERIFIED
        payload["credits_error"] = "missing_or_garbled_data_line"
    return payload


def _parse_probe_data_line(lines: list[str], pattern: re.Pattern[str]) -> dict[str, float] | None:
    """First full-match of ``pattern`` -> finite floats, or None when absent/garbled."""
    for line in lines:
        match = pattern.fullmatch(line)
        if match is None:
            continue
        try:
            parsed = {key: float(value) for key, value in match.groupdict().items()}
        except ValueError:
            return None
        if all(math.isfinite(value) for value in parsed.values()):
            return parsed
        return None
    return None


def _parse_key_info_line(lines: list[str]) -> dict[str, float] | None:
    """``limit=<n> usage=<n> remaining=<n>`` -> floats, or None when absent/garbled."""
    return _parse_probe_data_line(lines, _KEY_INFO_LINE_RE)


def _parse_credits_line(lines: list[str]) -> dict[str, float] | None:
    """``credits=<n> credit_usage=<n> credits_available=<n>`` -> floats, or None."""
    return _parse_probe_data_line(lines, _CREDITS_LINE_RE)


def _probe_cursor_remote(*, workspace_root: Path | str | None = None) -> dict[str, Any]:
    """Availability probe for cursor-remote (implementation note S7 / S6-M01). Never raises.

    Opt-in host like grok-remote. Installation and authenticated readiness are
    distinct machine-readable states; advertised availability depends only on
    API-key catalogue readiness via the execution credential port. CLI status
    can describe a separate browser login; catalogue readiness never qualifies
    selected-model execution. Credentials are checked fresh, not host-TTL-cached.
    Declared BACKENDS.is_available stays False.
    """
    base = BACKENDS["cursor-remote"].capabilities
    host = _resolve_remote_gate_host_for_probe(workspace_root=workspace_root)
    if not host:
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_NOT_INSTALLED,
            "detail": _CURSOR_REMOTE_REMEDY,
            "install_state": CURSOR_REMOTE_INSTALL_MISSING,
            "auth_state": REMOTE_AUTH_NA,
        }
    if _remote_host_is_malformed(host):
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate host is malformed and was refused before probing (leading '-' or whitespace): {host!r}."
            ),
            "install_state": CURSOR_REMOTE_INSTALL_MISSING,
            "auth_state": REMOTE_AUTH_NA,
        }
    # A host-only cache cannot detect an env-file replacement or revocation.
    # Do not reuse either legacy status verdicts or previous catalogue results.
    _probe_cursor_remote_cache.pop(host, None)
    auth = probe_remote_auth("cursor-remote", host=host, timeout=20, readiness="catalogue")
    readiness_fields = {
        "readiness_basis": "api_key_catalogue",
        "readiness_reason": auth.get("readiness_reason", "unknown"),
        "execution_qualified": False,
    }
    rc = auth["exit_code"]
    auth_state = auth["auth_state"]
    if rc == _REMOTE_AUTH_TRANSPORT_EXIT:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' unreachable for cursor-remote: {auth['marker']}.",
            "install_state": "unverified",
            "auth_state": auth_state,
        }
        payload.update(readiness_fields)
        return payload

    # The auth state comes from the shared probe. Within MISSING, exit 10
    # identifies a missing launcher and exit 11 identifies missing credentials.
    if auth_state == REMOTE_AUTH_AUTHENTICATED:
        payload = {
            "capabilities": _availability_caps(base, is_available=True),
            "is_available": True,
            "state": AVAIL_AVAILABLE,
            "detail": (
                f"Remote gate '{host}' reachable; VM cursor-agent installed and "
                "API-key catalogue ready; selected-model execution unverified."
            ),
            "install_state": CURSOR_REMOTE_INSTALL_INSTALLED,
            "auth_state": REMOTE_AUTH_AUTHENTICATED,
        }
    elif auth_state == REMOTE_AUTH_MISSING and rc == 10:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (f"Remote gate '{host}' reachable but cursor-agent binary missing at ~/.local/bin/cursor-agent."),
            "install_state": CURSOR_REMOTE_INSTALL_MISSING,
            "auth_state": REMOTE_AUTH_NA,
        }
    elif auth_state == REMOTE_AUTH_MISSING:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has cursor-agent installed but "
                "~/.config/cursor-agent/env is missing or unreadable. "
                "See scripts/provision_cursor_remote_auth.sh."
            ),
            "install_state": CURSOR_REMOTE_INSTALL_INSTALLED,
            "auth_state": REMOTE_AUTH_MISSING,
        }
    elif auth_state == REMOTE_AUTH_INVALID:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has cursor-agent installed but "
                "~/.config/cursor-agent/env has no valid non-empty CURSOR_API_KEY "
                "assignment (partial write or empty key)."
            ),
            "install_state": CURSOR_REMOTE_INSTALL_INSTALLED,
            "auth_state": REMOTE_AUTH_INVALID,
        }
    elif auth_state == REMOTE_AUTH_FAILED:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has cursor-agent + env key present but "
                "API-key catalogue authentication failed (invalid or revoked key)."
            ),
            "install_state": CURSOR_REMOTE_INSTALL_INSTALLED,
            "auth_state": REMOTE_AUTH_FAILED,
        }
    elif auth_state == REMOTE_AUTH_BUDGET_EXHAUSTED:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' API-key catalogue request was limited by "
                "provider quota or budget; selected-model execution unverified."
            ),
            "install_state": CURSOR_REMOTE_INSTALL_INSTALLED,
            "auth_state": REMOTE_AUTH_BUDGET_EXHAUSTED,
        }
    else:
        # REMOTE_AUTH_UNVERIFIED (rc 14 or any unlisted rc): installed but auth
        # not verified — refuse to advertise availability (never convert file
        # presence into available).
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has cursor-agent installed but authenticated "
                "readiness could not be verified (installed-but-unverified; "
                "selection refuses availability)."
            ),
            "install_state": CURSOR_REMOTE_INSTALL_INSTALLED,
            "auth_state": REMOTE_AUTH_UNVERIFIED,
        }
    payload.update(readiness_fields)
    return payload


def _probe_muse_remote(*, workspace_root: Path | str | None = None) -> dict[str, Any]:
    """Availability probe for muse-remote. Never raises.

    One ssh round-trip via the declared device_login AuthPort: the VM muse
    binary must run and the device-login artifact (~/.config/muse/auth.json)
    must exist. Availability flips only on REMOTE_AUTH_AUTHENTICATED.
    """
    base = BACKENDS["muse-remote"].capabilities
    host = _resolve_remote_gate_host_for_probe(workspace_root=workspace_root)
    if not host:
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_NOT_INSTALLED,
            "detail": _MUSE_REMOTE_REMEDY,
            "install_state": "not_installed",
            "auth_state": REMOTE_AUTH_NA,
        }
    if _remote_host_is_malformed(host):
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate host is malformed and was refused before probing (leading '-' or whitespace): {host!r}."
            ),
            "install_state": "not_installed",
            "auth_state": REMOTE_AUTH_NA,
        }
    now = time.monotonic()
    cached = _probe_muse_remote_cache.get(host)
    if cached is not None:
        expires_at, payload = cached
        if now < expires_at:
            return payload
        _probe_muse_remote_cache.pop(host, None)
    auth = probe_remote_auth("muse-remote", host=host, timeout=20)
    rc = auth["exit_code"]
    auth_state = auth["auth_state"]
    if rc == _REMOTE_AUTH_TRANSPORT_EXIT:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' unreachable for muse-remote: {auth['marker']}.",
            "install_state": "unverified",
            "auth_state": auth_state,
        }
    elif auth_state == REMOTE_AUTH_AUTHENTICATED:
        payload = {
            "capabilities": _availability_caps(base, is_available=True),
            "is_available": True,
            "state": AVAIL_AVAILABLE,
            "detail": (
                f"Remote gate '{host}' reachable; VM muse installed and "
                "authenticated (device-login artifact present; status ok)."
            ),
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_AUTHENTICATED,
        }
    elif auth_state == REMOTE_AUTH_MISSING:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has muse installed but its device-login "
                "artifact ~/.config/muse/auth.json is missing (run `muse login`)."
            ),
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_MISSING,
        }
    elif auth_state == REMOTE_AUTH_FAILED:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' refused muse auth readiness ({auth['marker']}).",
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_FAILED,
        }
    else:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has muse installed but authenticated "
                "readiness could not be verified (installed-but-unverified)."
            ),
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_UNVERIFIED,
        }
    _probe_muse_remote_cache[host] = (now + _PROBE_MUSE_REMOTE_TTL_S, payload)
    return payload


#: Headroom kept inside ``bounded_probe``'s per-probe deadline for payload
#: assembly, caching and the probe thread's hand-back ([RES-02]).
_AGY_PROBE_BUDGET_MARGIN_S = 1.5
#: Below this much remaining budget the advisory usage hop is skipped outright.
_AGY_USAGE_MIN_BUDGET_S = 1.0


def _probe_agy_usage(host: str, *, timeout_s: float = AGY_USAGE_PROBE_TIMEOUT_S) -> dict[str, Any]:
    """Bounded ``agy usage --json`` quota probe for ``host``. Never raises.

    Delegates to :func:`agy_lane_config.probe_remote_agy_usage` (strict
    subprocess timeout, host refusal) with the registry's shared
    :func:`_ssh_probe_argv` and :func:`_probe_subprocess_run` ([REF-45]); a
    seam so tests can stub the ssh hop.
    """
    return probe_remote_agy_usage(
        host,
        timeout_s=timeout_s,
        runner=_probe_subprocess_run,
        argv_builder=_ssh_probe_argv,
    )


def _probe_agy_remote(*, workspace_root: Path | str | None = None) -> dict[str, Any]:
    """Availability probe for agy-remote. Never raises.

    One ssh round-trip via the declared device_login AuthPort: the VM agy
    binary must be installed, the session artifact (~/.gemini/antigravity-cli)
    must exist, and `agy models` must exit 0. Availability flips only on
    REMOTE_AUTH_AUTHENTICATED ([SECD-05], [CAL-02]).

    The advisory ``agy usage`` hop shares ``bounded_probe``'s per-probe
    deadline with the auth hop ([RES-02], [RES-13]): it gets at most the
    remaining budget (less a safety margin) and is skipped outright with
    ``quota_pools_status="usage_skipped_budget_exhausted"`` when under
    :data:`_AGY_USAGE_MIN_BUDGET_S` remains, so a slow quota probe can never
    expire the composite probe and flip an authenticated backend unavailable.
    """
    base = BACKENDS["agy-remote"].capabilities
    host = _resolve_remote_gate_host_for_probe(workspace_root=workspace_root)
    if not host:
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_NOT_INSTALLED,
            "detail": _AGY_REMOTE_REMEDY,
            "install_state": "not_installed",
            "auth_state": REMOTE_AUTH_NA,
        }
    if _remote_host_is_malformed(host):
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate host is malformed and was refused before probing (leading '-' or whitespace): {host!r}."
            ),
            "install_state": "not_installed",
            "auth_state": REMOTE_AUTH_NA,
        }
    now = time.monotonic()
    cached = _probe_agy_remote_cache.get(host)
    if cached is not None:
        expires_at, payload = cached
        if now < expires_at:
            return payload
        _probe_agy_remote_cache.pop(host, None)
    # Same deadline bounded_probe enforces on this whole function ([RES-02]).
    try:
        probe_budget_s = probe_deadline_from_env(PROBE_TIMEOUT_ENV, DEFAULT_PROBE_TIMEOUT_S)
    except Exception:  # noqa: BLE001 - invalid env config must not make the probe raise
        probe_budget_s = DEFAULT_PROBE_TIMEOUT_S
    deadline = now + probe_budget_s - _AGY_PROBE_BUDGET_MARGIN_S
    auth = probe_remote_auth("agy-remote", host=host, timeout=20)
    rc = auth["exit_code"]
    auth_state = auth["auth_state"]
    if rc == _REMOTE_AUTH_TRANSPORT_EXIT:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' unreachable for agy-remote: {auth['marker']}.",
            "install_state": "unverified",
            "auth_state": auth_state,
        }
    elif auth_state == REMOTE_AUTH_AUTHENTICATED:
        payload = {
            "capabilities": _availability_caps(base, is_available=True),
            "is_available": True,
            "state": AVAIL_AVAILABLE,
            "detail": (
                f"Remote gate '{host}' reachable; VM agy installed and "
                "authenticated (session artifact present; `agy models` ok)."
            ),
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_AUTHENTICATED,
        }
        # Quota pools are advisory: a failed/timed-out/skipped usage probe
        # degrades loudly via quota_pools_status and never flips availability
        # ([RES-13]); its ssh hop is capped to the remaining probe budget.
        remaining = deadline - time.monotonic()
        if not math.isfinite(remaining) or remaining < _AGY_USAGE_MIN_BUDGET_S:
            usage = {"ok": False, "reason": "usage_skipped_budget_exhausted"}
        else:
            try:
                usage = _probe_agy_usage(host, timeout_s=min(AGY_USAGE_PROBE_TIMEOUT_S, remaining))
            except Exception as exc:  # noqa: BLE001 - availability must survive the quota probe
                usage = {"ok": False, "reason": f"usage_probe_error:{type(exc).__name__}"}
        if isinstance(usage, dict) and usage.get("ok") is True and isinstance(usage.get("pools"), dict):
            payload["quota_pools"] = usage["pools"]
        else:
            reason = usage.get("reason") if isinstance(usage, dict) else None
            payload["quota_pools_status"] = reason if isinstance(reason, str) and reason else "usage_unavailable"
    elif auth_state == REMOTE_AUTH_MISSING:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has agy installed but its session "
                "artifact ~/.gemini/antigravity-cli/antigravity-oauth-token is missing (sign in on the VM via `/home/gate/.local/bin/agy`)."
            ),
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_MISSING,
        }
    elif auth_state == REMOTE_AUTH_FAILED:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' refused agy auth readiness ({auth['marker']}).",
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_FAILED,
        }
    else:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' has agy installed but auth readiness is unverified ({auth['marker']}).",
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_UNVERIFIED,
        }
    # TTL anchored at completion, not start, so slow hops never shorten it.
    _probe_agy_remote_cache[host] = (time.monotonic() + _PROBE_AGY_REMOTE_TTL_S, payload)
    return payload


def _claude_auth_method_label(port: AuthPort) -> str:
    """Describe the auth method from its declared JSON status contract."""
    method = next(
        (value for field, value in port.status_json_requirements if field == port.status_json_method_field),
        None,
    )
    if method == "oauth_token":
        return "subscription OAuth"
    if method == "api_key":
        return "API key"
    return f"{method} authentication" if isinstance(method, str) else "declared authentication"


def _probe_claude_backend(
    backend_id: str,
    cache: dict[str, tuple[float, dict[str, Any]]],
    *,
    workspace_root: Path | str | None = None,
) -> dict[str, Any]:
    """Report Claude readiness from the selected row's declared auth port."""
    backend = BACKENDS[backend_id]
    port = auth_port(backend_id)
    base = backend.capabilities
    auth_method = _claude_auth_method_label(port)
    env_file = port.require_env_file()
    host = _resolve_remote_gate_host_for_probe(workspace_root=workspace_root)
    if not host:
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_NOT_INSTALLED,
            "detail": (
                f"{backend_id} requires WORKBAY_REMOTE_GATE_HOST and a provisioned OCI VM with "
                f"Claude Code plus {auth_method} authentication in {env_file}."
            ),
            "install_state": "not_installed",
            "auth_state": REMOTE_AUTH_NA,
        }
    if _remote_host_is_malformed(host):
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate host is malformed and was refused before probing (leading '-' or whitespace): {host!r}."
            ),
            "install_state": "not_installed",
            "auth_state": REMOTE_AUTH_NA,
        }
    now = time.monotonic()
    cached = cache.get(host)
    if cached is not None:
        expires_at, payload = cached
        if now < expires_at:
            return payload
        cache.pop(host, None)

    auth = probe_remote_auth(backend_id, host=host, timeout=20)
    rc = auth["exit_code"]
    auth_state = auth["auth_state"]
    marker = str(auth["marker"])
    if rc == _REMOTE_AUTH_TRANSPORT_EXIT:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' unreachable for {backend_id}: {marker}.",
            "install_state": "unverified",
            "auth_state": auth_state,
        }
    elif rc == 10:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' does not have the declared Claude Code binary installed for {backend_id}.",
            "install_state": "not_installed",
            "auth_state": REMOTE_AUTH_NA,
        }
    elif auth_state == REMOTE_AUTH_AUTHENTICATED and rc == 0:
        payload = {
            "capabilities": _availability_caps(base, is_available=True),
            "is_available": True,
            "state": AVAIL_AVAILABLE,
            "detail": f"Remote gate '{host}' has Claude Code authenticated with {auth_method}.",
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_AUTHENTICATED,
        }
    elif auth_state == REMOTE_AUTH_MISSING:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has Claude Code installed but its declared auth env file "
                f"is missing or unreadable ({env_file})."
            ),
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_MISSING,
        }
    elif auth_state == REMOTE_AUTH_INVALID:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' has no valid non-empty {port.env_var} assignment in {env_file} ({marker})."
            ),
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_INVALID,
        }
    elif auth_state == REMOTE_AUTH_FAILED:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate '{host}' refused Claude Code auth readiness for {backend_id} ({marker}); "
                f"only logged-in {auth_method} is accepted."
            ),
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_FAILED,
        }
    else:
        payload = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"Remote gate '{host}' has Claude Code installed but {backend_id} auth readiness is unverified ({marker}).",
            "install_state": "installed",
            "auth_state": REMOTE_AUTH_UNVERIFIED,
        }
    cache[host] = (now + _PROBE_CLAUDE_REMOTE_TTL_S, payload)
    return payload


def _probe_claude_remote(*, workspace_root: Path | str | None = None) -> dict[str, Any]:
    """Report only subscription-authenticated Claude Code as available."""
    return _probe_claude_backend("claude-remote", _probe_claude_remote_cache, workspace_root=workspace_root)


def _probe_claude_api_remote(*, workspace_root: Path | str | None = None) -> dict[str, Any]:
    """Report only API-key-authenticated Claude Code as available."""
    return _probe_claude_backend(
        "claude-api-remote",
        _probe_claude_api_remote_cache,
        workspace_root=workspace_root,
    )


def _codex_pin_detail(
    *,
    pin: str,
    imported_pin: str,
    pin_source: Literal["disk", "import"],
    pin_loaded_at: str,
    probed_version: str | None = None,
) -> str:
    """Render minimum-version provenance and the remote version, when known."""
    metadata = (
        f"minimum={pin}; probed_version={probed_version or 'not_probed'}; "
        f"pin_source={pin_source}; pin_loaded_at={pin_loaded_at}"
    )
    if pin_source == "disk" and pin != imported_pin:
        return f"stale server pin: imported pin is {imported_pin}, disk pin is {pin}; {metadata}"
    return metadata


def _codex_remote_required_capabilities() -> frozenset[str]:
    # Resolve lazily: backend_spec imports the registry. Probe the dispatch
    # recipe itself so additional adapter options cannot silently escape checks.
    from workbay_orchestrator_mcp.orchestration.backend_spec import _codex_cli_argv  # noqa: PLC0415

    recipe = _codex_cli_argv(model="probe-placeholder", effort="low", service_tier="default")
    return frozenset({recipe[0], *(arg for arg in recipe if arg.startswith("-") and arg != "-")})


def _codex_capabilities_from_probe_output(output: str) -> frozenset[str]:
    prefix = "CODEX_CAPABILITY:"
    return frozenset(
        line[len(prefix) :].strip()
        for line in output.splitlines()
        if line.startswith(prefix) and line[len(prefix) :].strip()
    )


def _codex_missing_capability_from_probe_output(output: str) -> str | None:
    prefix = "CODEX_CAPABILITY_MISSING:"
    for line in output.splitlines():
        if line.startswith(prefix):
            capability = line[len(prefix) :].strip()
            return capability or "unknown"
    return None


def _probe_codex_remote(
    *,
    workspace_root: Path | str | None = None,
    probe_runner: Callable[..., Any] | None = None,
    probe_timeout_s: float = 20.0,
) -> dict[str, Any]:
    """Report SSH availability with opt-in A2A readiness."""
    try:
        requested_timeout = float(probe_timeout_s)
    except (TypeError, ValueError):
        requested_timeout = 20.0
    if not 0.0 < requested_timeout <= 20.0:
        requested_timeout = min(20.0, max(0.1, requested_timeout)) if requested_timeout > 20.0 else 20.0

    payload = _probe_codex_remote_ssh(
        workspace_root=workspace_root, probe_runner=probe_runner, probe_timeout_s=requested_timeout
    )
    if not os.environ.get("WORKBAY_A2A_CANARY_LEDGER_DIR"):
        return payload
    try:
        from .a2a_readiness_probe import probe_a2a_from_env

        # Discovery and the ledger read share this one readiness budget.
        readiness_timeout = min(3.0, requested_timeout)
        snapshot = probe_a2a_from_env(os.environ, timeout_seconds=readiness_timeout).to_dict()
    except Exception as exc:
        snapshot = {
            "status": "degraded",
            "a2a_available": False,
            "reasons": [f"a2a_probe_failed:{type(exc).__name__}"],
        }
    # Keep this live, read-only snapshot out of the SSH probe cache.
    return {**payload, "a2a_canary": snapshot}


def _probe_codex_remote_ssh(
    *,
    workspace_root: Path | str | None,
    probe_runner: Callable[..., Any] | None,
    probe_timeout_s: float,
) -> dict[str, Any]:
    """Boundedly check the minimum Codex version, adapter flags, and auth status."""
    # Import inside the probe so codex_lane_config stays the single owner of the
    # minimum version literal (lane 07) — never duplicate the pin into this module.
    from workbay_orchestrator_mcp.orchestration import codex_lane_config  # noqa: PLC0415

    imported_pin = codex_lane_config.CODEX_CLI_VERSION
    pin, pin_source, pin_loaded_at = _codex_cli_version_pin()
    base = BACKENDS["codex-remote"].capabilities
    host = _resolve_remote_gate_host_for_probe(workspace_root=workspace_root)

    def pin_detail(probed_version: str | None = None) -> str:
        return _codex_pin_detail(
            pin=pin,
            imported_pin=imported_pin,
            pin_source=pin_source,
            pin_loaded_at=pin_loaded_at,
            probed_version=probed_version,
        )

    if not host:
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_NOT_INSTALLED,
            "detail": f"{_CODEX_REMOTE_REMEDY}; {pin_detail()}",
            "reason": "remote_gate_unconfigured",
            "minimum_version": pin,
            "probed_version": None,
            "auth_state": REMOTE_AUTH_NA,
        }
    if _remote_host_is_malformed(host):
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate host is malformed and was refused before probing (leading '-' or whitespace): {host!r}; "
                f"{pin_detail()}"
            ),
            "reason": "remote_gate_host_malformed",
            "minimum_version": pin,
            "probed_version": None,
            "auth_state": REMOTE_AUTH_NA,
        }

    now = time.monotonic()
    cached = _probe_codex_remote_cache.get(host)
    if cached is not None:
        expires_at, payload, cached_pin, cached_source, cached_imported_pin = cached
        if now < expires_at and (cached_pin, cached_source, cached_imported_pin) == (
            pin,
            pin_source,
            imported_pin,
        ):
            return payload
        _probe_codex_remote_cache.pop(host, None)

    runner = probe_runner if probe_runner is not None else _probe_subprocess_run

    def refuse(
        reason: str,
        detail: str,
        *,
        probed_version: str | None = None,
        auth_state: str = REMOTE_AUTH_NA,
        exit_code: int | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": f"{detail}; {pin_detail(probed_version)}",
            "reason": reason,
            "minimum_version": pin,
            "probed_version": probed_version,
            "auth_state": auth_state,
        }
        if exit_code is not None:
            payload["exit_code"] = exit_code
        if exit_code == _REMOTE_AUTH_TRANSPORT_EXIT:
            payload["install_state"] = "unverified"
        _cache_codex_remote_payload(
            host,
            now,
            payload,
            pin=pin,
            pin_source=pin_source,
            imported_pin=imported_pin,
        )
        return payload

    required_capabilities = _codex_remote_required_capabilities()
    # Help proves option spelling only, not config-key validation. There is no
    # documented non-inference validation mode; settings rely on the imported
    # minimum version, with dispatch's typed unsupported-setting refusal as the
    # fail-closed backstop. Never emit setting capability markers from help.
    option_checks = []
    for option in sorted(required_capabilities - {"exec"}):
        pattern = shlex.quote(r"(^|[^[:alnum:]_-])" + re.escape(option) + r"($|[^[:alnum:]_-])")
        option_checks.append(
            f'if printf "%s\\n" "$help" | grep -Eq -- {pattern}; '
            f"then echo {shlex.quote('CODEX_CAPABILITY:' + option)}; "
            f"else echo {shlex.quote('CODEX_CAPABILITY_MISSING:' + option)}; fi; "
        )
    remote_cmd = (
        f"bin={shlex.quote(CODEX_REMOTE_BIN)}; "
        'if ! test -x "$bin"; then echo CODEX_MISSING; exit 10; fi; '
        'ver=$("$bin" --version 2>&1) || { echo CODEX_VERSION_FAILED; exit 12; }; '
        'printf "CODEX_VERSION:%s\\n" "$ver"; '
        'help=$("$bin" exec --help 2>&1) || { echo CODEX_CAPABILITY_MISSING:exec; exit 0; }; '
        "echo CODEX_CAPABILITY:exec; " + "".join(option_checks) + "echo CODEX_CAPABILITY_PROBE; exit 0"
    )
    try:
        result = runner(
            _ssh_probe_argv(host, remote_cmd, connect_timeout=5),
            capture_output=True,
            text=True,
            check=False,
            timeout=probe_timeout_s,
            stdin=subprocess.DEVNULL,
        )
    except subprocess.TimeoutExpired as exc:
        return refuse("codex_probe_timeout", f"codex-remote capability probe exceeded {probe_timeout_s:g}s ({exc})")
    except OSError as exc:
        return refuse("codex_probe_failed", f"Remote gate '{host}' unreachable for codex-remote: {exc}")

    if result.returncode == 255:
        return refuse(
            "codex_probe_failed",
            f"Remote gate '{host}' unreachable for codex-remote: ssh_exit_255.",
            auth_state=REMOTE_AUTH_UNVERIFIED,
            exit_code=_REMOTE_AUTH_TRANSPORT_EXIT,
        )
    combined = f"{result.stdout or ''}{result.stderr or ''}"
    if result.returncode == 10 or "CODEX_MISSING" in combined:
        return refuse("codex_binary_missing", f"Remote gate '{host}' has no executable codex at {CODEX_REMOTE_BIN}")
    if result.returncode != 0:
        return refuse(
            "codex_probe_failed",
            f"Remote gate '{host}' codex capability probe failed (exit {result.returncode})",
            exit_code=result.returncode,
        )

    version_line = next(
        (line.partition(":")[2].strip() for line in combined.splitlines() if line.startswith("CODEX_VERSION:")),
        None,
    )
    remote_version = parse_codex_cli_version(version_line or "")
    if remote_version is None:
        return refuse(
            "codex_probe_output_unparseable",
            f"Remote gate '{host}' returned an incomplete or unparseable codex capability result",
            probed_version=remote_version,
        )
    missing = _codex_missing_capability_from_probe_output(combined)
    has_probe_marker = "CODEX_CAPABILITY_PROBE" in combined
    if not has_probe_marker and missing is None:
        return refuse(
            "codex_probe_output_unparseable",
            f"Remote gate '{host}' returned an incomplete or unparseable codex capability result",
            probed_version=remote_version,
        )
    if not codex_cli_meets_minimum(remote_version, pin):
        return refuse(
            "codex_version_below_minimum",
            f"codex-remote reports version {remote_version}, below minimum {pin}",
            probed_version=remote_version,
        )
    if missing is not None:
        return refuse(
            f"codex_capability_missing:{missing}",
            f"codex-remote is missing adapter capability {missing}",
            probed_version=remote_version,
        )
    if not has_probe_marker:
        return refuse(
            "codex_probe_output_unparseable",
            f"Remote gate '{host}' returned an incomplete or unparseable codex capability result",
            probed_version=remote_version,
        )

    probed_capabilities = _codex_capabilities_from_probe_output(combined)
    missing = next(
        (capability for capability in sorted(required_capabilities) if capability not in probed_capabilities),
        None,
    )
    if missing is not None:
        return refuse(
            f"codex_capability_missing:{missing}",
            f"codex-remote is missing adapter capability {missing}",
            probed_version=remote_version,
        )

    auth = probe_remote_auth(
        "codex-remote",
        host=host,
        timeout=probe_timeout_s,
        runner=runner,
    )
    authenticated = auth["auth_state"] == REMOTE_AUTH_AUTHENTICATED
    if not authenticated:
        if auth["exit_code"] == _REMOTE_AUTH_TRANSPORT_EXIT:
            reason = "codex_probe_timeout" if "TimeoutExpired" in str(auth["marker"]) else "codex_probe_failed"
            detail = f"Remote gate '{host}' unreachable during codex-remote auth probe: {auth['marker']}."
        else:
            reason = "codex_auth_not_authenticated"
            detail = (
                f"Remote gate '{host}' codex at {CODEX_REMOTE_BIN} reports {remote_version} but auth status is "
                f"{auth['auth_state']} (exit {auth['exit_code']}, marker {auth['marker']!r})"
            )
        return refuse(
            reason,
            detail,
            probed_version=remote_version,
            auth_state=auth["auth_state"],
            exit_code=auth["exit_code"],
        )

    details = pin_detail(remote_version)
    payload = {
        "capabilities": _availability_caps(base, is_available=True),
        "is_available": True,
        "state": AVAIL_AVAILABLE,
        "detail": f"Remote gate '{host}' codex at {CODEX_REMOTE_BIN} meets the minimum and exposes adapter capabilities; {details}; authenticated.",
        "reason": None,
        "minimum_version": pin,
        "probed_version": remote_version,
        "auth_state": auth["auth_state"],
        "exit_code": auth["exit_code"],
        "probed_capabilities": sorted(probed_capabilities & required_capabilities),
        "settings_basis": "version_pin",
    }
    _cache_codex_remote_payload(
        host,
        now,
        payload,
        pin=pin,
        pin_source=pin_source,
        imported_pin=imported_pin,
    )
    return payload


_PROBE_OPENROUTER_REMOTE_TTL_S = 30.0
_probe_openrouter_remote_cache: dict[str, tuple[float, dict[str, Any]]] = {}


def _probe_openrouter_remote(*, workspace_root: Path | str | None = None) -> dict[str, Any]:
    """Availability probe for openrouter-remote (implementation note S4). Never raises.

    One ssh round-trip: the declared env_file AuthPort's rendered probe checks
    the pinned codex binary (``--version``), the env file, and then runs the
    key-info stage on the VM (bearer on stdin; the key never leaves the VM).
    ``is_available`` flips only on ``REMOTE_AUTH_AUTHENTICATED``; the payload
    carries ``spend_bound`` = ``data.limit`` as read at probe time (FM-08: the
    bound a lane declares, recorded on dispatch) and the parsed ``key_info``.
    TTL-cached per host like the sibling remote probes.
    """
    base = BACKENDS["openrouter-remote"].capabilities
    host = _resolve_remote_gate_host_for_probe(workspace_root=workspace_root)
    if not host:
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_NOT_INSTALLED,
            "detail": _OPENROUTER_REMOTE_REMEDY,
            "auth_state": REMOTE_AUTH_NA,
        }
    if _remote_host_is_malformed(host):
        return {
            "capabilities": _availability_caps(base, is_available=False),
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (
                f"Remote gate host is malformed and was refused before probing (leading '-' or whitespace): {host!r}."
            ),
            "auth_state": REMOTE_AUTH_NA,
        }
    now = time.monotonic()
    cached = _probe_openrouter_remote_cache.get(host)
    if cached is not None:
        expires_at, payload = cached
        if now < expires_at:
            return payload
        _probe_openrouter_remote_cache.pop(host, None)

    auth = probe_remote_auth("openrouter-remote", host=host, timeout=30)
    auth_state = auth["auth_state"]
    rc = auth["exit_code"]
    key_info = auth.get("key_info")
    credits = auth.get("credits")
    # Belt and braces with probe_remote_auth: never available without key_info.
    # A credits_url port is also never available without the wallet reading —
    # remaining=24.874 on a 402-dead account is the lie this check exists to stop.
    authenticated = rc == 0 and auth_state == REMOTE_AUTH_AUTHENTICATED and key_info is not None and credits is not None
    credits_bit = (
        f" credits={credits['credits']} credit_usage={credits['credit_usage']} "
        f"credits_available={credits['credits_available']}"
        if isinstance(credits, dict)
        else ""
    )
    if rc == _REMOTE_AUTH_TRANSPORT_EXIT:
        detail = f"Remote gate '{host}' unreachable for openrouter-remote: {auth['marker']}."
    elif authenticated:
        detail = (
            f"Remote gate '{host}' reachable; VM codex at {CODEX_REMOTE_BIN} runs and "
            f"{WORKBAY_OPENROUTER_API_KEY_ENV} is authenticated against {OPENROUTER_KEY_INFO_URL} "
            f"(limit={key_info['limit'] if key_info else '?'} "
            f"remaining={key_info['remaining'] if key_info else '?'}{credits_bit})."
        )
    elif auth_state == REMOTE_AUTH_BUDGET_EXHAUSTED:
        remaining_bit = (
            f"remaining={key_info['remaining']}"
            if isinstance(key_info, dict) and "remaining" in key_info
            else "remaining=?"
        )
        detail = (
            f"Remote gate '{host}' reachable; {WORKBAY_OPENROUTER_API_KEY_ENV} is valid but OpenRouter "
            f"reports no usable budget ({remaining_bit}{credits_bit} below {OPENROUTER_MIN_REMAINING_USD} USD, "
            f"is_free_tier, or an uncapped key refused by policy); exit {rc}, marker {auth['marker']!r}."
        )
    else:
        detail = (
            f"Remote gate '{host}' reachable but openrouter-remote auth is {auth_state} "
            f"(exit {rc}, marker {auth['marker']!r}). {_OPENROUTER_REMOTE_REMEDY}"
        )
    payload = {
        "capabilities": _availability_caps(base, is_available=authenticated),
        "is_available": authenticated,
        "state": AVAIL_AVAILABLE if authenticated else AVAIL_UNAVAILABLE,
        "detail": detail,
        "auth_state": auth_state,
        "exit_code": rc,
        "spend_bound": key_info["limit"] if (authenticated and key_info) else None,
    }
    if rc == _REMOTE_AUTH_TRANSPORT_EXIT:
        payload["install_state"] = "unverified"
    if key_info is not None:
        payload["key_info"] = key_info
    if credits is not None:
        payload["credits"] = credits
    _probe_openrouter_remote_cache[host] = (now + _PROBE_OPENROUTER_REMOTE_TTL_S, payload)
    return payload


def _probe_a2a_remote(*, workspace_root: Path | str | None = None) -> dict[str, Any]:
    return {
        "capabilities": BACKENDS["a2a-remote"].capabilities,
        "is_available": False,
        "state": AVAIL_UNKNOWN,
        "detail": "A2A discovery requires the admitted attempt's launcher endpoint and peer pin.",
    }


def probe_availability(
    name: str,
    *,
    workspace_root: Path | str | None = None,
    transport_script: Path | str | None = None,
    lane_root: Path | str | None = None,
) -> dict[str, Any]:
    """Probe a backend and classify its availability for callers that surface it.

    Returns a dict with the probed :class:`BackendCapabilities` under
    ``capabilities``, the boolean ``is_available``, a coarse ``state`` (one of the
    ``AVAIL_*`` constants), and a human ``detail``. This is the single seam where
    the "declared but not installed" vs. "installed but not live" distinction is
    decided, so both the MCP tool and the CLI stay consistent.

    Contract: ``is_available``/``state`` reflect *reachability* — a CLI binary on
    PATH, a bridge module that imports and exposes ``run_subagent``, or an
    in-process adapter. They do NOT guarantee a successful turn: a ``reachable``
    bridge can still time out at dispatch. This is a cheap probe and may shell out
    to ``codex``/``claude`` or import an optional bridge module, so it is gated off
    the hot path by callers.

    ``workspace_root`` is threaded to declared remote probes (bra3) so the
    config-file host fallback resolves against the consumer repo. Remote probe
    selection is driven by :attr:`BackendSpec.availability_probe_path` (S6-H05),
    never by a backend-name branch.

    Issue #66: ``transport_script`` (the transport dispatch will run, e.g. offload
    preflight's lane resolution) and ``lane_root`` (the lane checkout that
    decides the ``lane_source`` exemption) feed the boundary-runtime gate; both
    default to the workspace's own transport / ``workspace_root``.
    """
    spec = get_backend_spec(name)
    started = time.monotonic()

    # Declared probe strategy (S6-H05) — never a backend-name branch.
    declared = _run_declared_availability_probe(spec, workspace_root=workspace_root)
    if declared is not None:
        # Issue #66: a remote_agent.sh row is only available when the host and
        # VM boundary runtimes match the transport's pin (zero-SSH host check,
        # then one shared, cached SSH hop); lane_source workspaces are exempt.
        return _apply_remote_boundary_gate(
            spec,
            declared,
            workspace_root=workspace_root,
            started=started,
            transport_script=transport_script,
            lane_root=lane_root,
        )

    if spec.kind == "in-process":
        caps = _availability_caps(spec.capabilities, is_available=True)
        probed: dict[str, Any] = {
            "capabilities": caps,
            "is_available": caps.is_available,
            "state": AVAIL_AVAILABLE,
            "detail": "In-process adapter; always available without a host prerequisite.",
        }
        # internal: in-process adapters compose a downstream backend; a real turn
        # needs that downstream to be reachable even though the adapter itself
        # is always importable. Annotate the probe (additive `downstream` key +
        # enriched detail) so probe-first routers see the true prerequisite.
        # Reachability contract for `is_available`/`state` is unchanged.
        downstream_name: str | None = None
        try:
            adapter = get_adapter(name)
            downstream_name = getattr(adapter, "downstream_backend", None)
        except Exception:  # pragma: no cover - probe must stay fail-open
            downstream_name = None
        if downstream_name:
            downstream_spec = get_backend_spec(downstream_name)
            if downstream_spec.kind == "in-process":
                # structural recursion guard mirror: never recurse the probe
                downstream_info = {
                    "backend": downstream_name,
                    "state": AVAIL_UNAVAILABLE,
                    "is_available": False,
                    "detail": f"Downstream backend '{downstream_name}' is in-process; recursive composition is refused at dispatch.",
                }
            else:
                downstream_probe = probe_availability(downstream_name)
                downstream_info = {
                    "backend": downstream_name,
                    "state": downstream_probe["state"],
                    "is_available": downstream_probe["is_available"],
                    "detail": downstream_probe["detail"],
                }
            probed["downstream"] = downstream_info
            probed["detail"] += (
                f" Composes downstream backend '{downstream_name}' ({downstream_info['state']});"
                " a successful turn requires that downstream to be reachable."
            )
        return probed

    if spec.kind == "bridge":
        if not spec.module:
            caps = _availability_caps(spec.capabilities, is_available=False)
            return {
                "capabilities": caps,
                "is_available": False,
                "state": AVAIL_UNAVAILABLE,
                "detail": f"Bridge backend '{name}' does not declare a host module.",
            }
        try:
            bridge = importlib.import_module(spec.module)
        except ImportError:
            caps = _availability_caps(spec.capabilities, is_available=False)
            return {
                "capabilities": caps,
                "is_available": False,
                "state": AVAIL_NOT_INSTALLED,
                "detail": (
                    f"Bridge module '{spec.module}' is not importable in this runtime. "
                    "Install the git-sourced bridge closure, for example: "
                    "REF=workbay-v0.3.8; R=git+https://github.com/darce/workbay.git@$REF; "
                    "uv tool install --no-sources "
                    '--with "$R#subdirectory=packages/workbay-protocol" '
                    '--with "$R#subdirectory=packages/mcp-workbay-handoff" '
                    '--with "$R#subdirectory=packages/workbay-codex-bridge" '
                    '--from "$R#subdirectory=packages/mcp-workbay-orchestrator" '
                    "mcp-workbay-orchestrator. Then reconnect/restart the MCP server."
                ),
            }

        runner = getattr(bridge, "run_subagent", None)
        if callable(runner):
            caps = _availability_caps(spec.capabilities, is_available=True)
            return {
                "capabilities": caps,
                "is_available": True,
                "state": AVAIL_REACHABLE,
                "detail": (
                    f"Bridge module '{spec.module}' is importable and exposes a runner; "
                    "liveness is not verified (a real turn may still time out at dispatch)."
                ),
            }

        caps = _availability_caps(spec.capabilities, is_available=False)
        return {
            "capabilities": caps,
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": (f"Bridge module '{spec.module}' is importable but does not expose callable run_subagent."),
        }

    if name == "cursor-cli":
        # Distinct remedies: installing the CLI and logging it in are different
        # operator actions, and the generic "binary not found on PATH" detail
        # would send an operator hunting for a binary that is already there.
        caps, cursor_state = _probe_cursor_cli(spec.capabilities)
        if cursor_state == CURSOR_OK:
            return {
                "capabilities": caps,
                "is_available": True,
                "state": AVAIL_AVAILABLE,
                "detail": "cursor-agent found and authenticated.",
            }
        if cursor_state == CURSOR_NOT_AUTHENTICATED:
            return {
                "capabilities": caps,
                "is_available": False,
                "state": AVAIL_UNAVAILABLE,
                "detail": (
                    "cursor-agent is installed but not authenticated; every headless turn would "
                    "fail. Run 'cursor-agent login' (or set CURSOR_API_KEY) on this host."
                ),
            }
        return {
            "capabilities": caps,
            "is_available": False,
            "state": AVAIL_NOT_INSTALLED,
            "detail": (
                "cursor-agent CLI not found. Install the Cursor CLI, or set WORKBAY_CURSOR_BIN to "
                "its absolute path (never the bare name 'agent', which the grok CLI also provides)."
            ),
        }

    if spec.kind == "cli":
        caps = probe_capabilities(name)
        if caps.is_available:
            return {
                "capabilities": caps,
                "is_available": True,
                "state": AVAIL_AVAILABLE,
                "detail": "CLI binary found on PATH.",
            }
        return {
            "capabilities": caps,
            "is_available": False,
            "state": AVAIL_UNAVAILABLE,
            "detail": "CLI binary not found on PATH.",
        }

    # Kinds with no probe implementation (e.g. ``api``): report declared caps only.
    caps = spec.capabilities
    return {
        "capabilities": caps,
        "is_available": caps.is_available,
        "state": AVAIL_UNKNOWN,
        "detail": "No probe implemented for this backend kind; declared capabilities only.",
    }
