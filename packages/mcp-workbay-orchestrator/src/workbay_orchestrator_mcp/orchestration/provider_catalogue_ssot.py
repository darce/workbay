"""Single authoritative off-box provider spec and catalogue-driven model admission.

One table names, for every off-box provider, its canonical default model, the
models WorkBay routes to by name (the static SSOT), the concrete effort grammar
its argv accepts, the effort modes its profile resolves at execution, its
wall-clock ceiling and its single-cycle bound kind. ``offload_profiles``,
``grok_lane_config``, ``adapters/grok_cli`` and the review-cycle ledger read
these rows instead of keeping their own copies (DATA-14 single writer; REF-15).

Model admission is catalogue-driven. The static SSOT never refuses a model by
string: when an authenticated catalogue is supplied it is the admission truth,
and a catalogue-advertised model outside the static SSOT is admitted with a
loud audit log (AGT-20 loud decisions). Without a catalogue, an unknown model
is admitted as ``pending_catalogue`` with the same loud log, because the
provider's own catalogue check downstream remains the fail-closed authority
(SECD-03). Static string allowlists are what caused gpt-6.2-astra drift.

Muse and Grok keep their adapters and profiles; their rows here carry the same
shape and grammar as Claude and Codex so they work unchanged when re-enabled.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from workbay_protocol.reasoning_effort import (
    AUTO_EFFORT_LADDER,
    CODEX_REASONING_EFFORTS,
    EFFORT_MODES,
    MODEL_ROUTING_DEFAULTS,
    ModelId,
)

from workbay_orchestrator_mcp.orchestration.offload_timeout_ssot import (
    BACKEND_TIMEOUT_BOUNDS,
    CODEX_TIMEOUT_CAP,
    CURSOR_TIMEOUT_CAP,
    GROK_TIMEOUT_CAP,
    OPENROUTER_TIMEOUT_CAP,
)

logger = logging.getLogger(__name__)

#: Bound-kind literals; equal to ``offload_profiles.BOUND_*`` (imported there,
#: not here, so this module stays below offload_profiles in the import graph).
BOUND_GROK_DERIVED = "grok_derived"
BOUND_ADAPTER_TIMEOUT = "adapter_timeout"

#: Full concrete grammar (low..max) shared by Claude, Codex, Muse, Agy and Grok.
FULL_EFFORT_GRAMMAR: tuple[str, ...] = tuple(CODEX_REASONING_EFFORTS)

CATALOGUE_ADMITTED_OUTSIDE_SSOT = "catalogue_admitted_outside_ssot"
PENDING_CATALOGUE_OUTSIDE_SSOT = "pending_catalogue_outside_ssot"


@dataclass(frozen=True)
class ProviderSpec:
    """One off-box provider's routing facts. ``effort_modes`` precede the grammar."""

    backend: str
    family: str
    default_model: str
    ssot_models: frozenset[str]
    effort_grammar: tuple[str, ...]
    effort_modes: tuple[str, ...]
    timeout_cap: int
    single_cycle_bound: str

    @property
    def profile_efforts(self) -> tuple[str, ...]:
        """The ``OffloadAgentProfile.allowed_efforts`` tuple this row implies."""
        return (*self.effort_modes, *self.effort_grammar)


def _model_ids(prefix: str) -> frozenset[str]:
    return frozenset(value for name, value in vars(ModelId).items()
                     if name.startswith(prefix) and isinstance(value, str))


def _codex_models() -> frozenset[str]:
    # Read-only view of the codex tier table; it is routing preference, not
    # admission. The protocol's CODEX_* ids add the gate and 6.2 slugs.
    from workbay_orchestrator_mcp.orchestration.codex_lane_config import CODEX_MODEL_TIERS  # noqa: PLC0415

    return frozenset(CODEX_MODEL_TIERS) | _model_ids("CODEX_")


def _agy_models(agy_default: str) -> frozenset[str]:
    # Derived from agy_lane_config (the single authored AGY slug source, REF-45):
    # both quota pools, so explicit Claude/GPT 3P requests admit as "ssot"
    # rather than raising the outside-SSOT audit. Imported lazily (no cycle).
    from workbay_orchestrator_mcp.orchestration.agy_lane_config import AGY_REMOTE_ALLOWED_MODELS  # noqa: PLC0415

    return AGY_REMOTE_ALLOWED_MODELS | {_model_id("AGY_DEFAULT", _LITERAL_DEFAULTS["agy"]), agy_default}


def _openrouter_spec_parts() -> tuple[str, tuple[str, ...]]:
    from workbay_orchestrator_mcp.orchestration.openrouter_lane_config import (  # noqa: PLC0415
        DEFAULT_OPENROUTER_MODEL,
        OPENROUTER_ALLOWED_EFFORTS,
    )

    return DEFAULT_OPENROUTER_MODEL, tuple(sorted(OPENROUTER_ALLOWED_EFFORTS))


def _cursor_default() -> str:
    from workbay_orchestrator_mcp.orchestration.cursor_lane_config import DEFAULT_CURSOR_MODEL  # noqa: PLC0415

    return DEFAULT_CURSOR_MODEL


#: Baseline-safe literal defaults. ``workbay-protocol`` 0.3.40 predates the
#: ``muse_remote``/``grok_remote`` keys (and some ``ModelId`` members), so the
#: SSOT reads every default through ``_default`` instead of indexing (DATA-03).
_LITERAL_DEFAULTS: dict[str, str] = {
    "claude": "claude-sonnet-5-5",
    "codex": "gpt-6-luna",
    "agy": "gemini-4-neon-high",
    "muse": "muse-wonder-1.0",
    "grok": "grok-4.6",
}

#: Default-key fallback chains, newest key first.
_DEFAULT_KEYS: dict[str, tuple[str, ...]] = {
    "claude": ("claude",),
    "codex": ("codex",),
    "agy": ("agy",),
    "muse": ("muse_remote", "muse_code", "muse"),
    "grok": ("grok_remote", "grok_cli", "grok"),
}

#: The quarantined grok-build family (same pattern the Grok adapter refuses).
GROK_BUILD_FAMILY = re.compile(r"grok[\w.\-]*build", re.IGNORECASE)


def _default(family: str, defaults: Mapping[str, object] | None = None) -> str:
    """The family default from ``MODEL_ROUTING_DEFAULTS`` by key chain, else the literal."""
    for key in _DEFAULT_KEYS[family]:
        value = MODEL_ROUTING_DEFAULTS.get(key) if defaults is None else defaults.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return _LITERAL_DEFAULTS[family]


def _model_id(name: str, literal: str) -> str:
    value = getattr(ModelId, name, None)
    return value if isinstance(value, str) else literal


def _build_specs(defaults: Mapping[str, object] | None = None) -> dict[str, ProviderSpec]:
    claude_default, codex_default, agy_default = (_default(f, defaults) for f in ("claude", "codex", "agy"))
    muse_default, grok_default = _default("muse", defaults), _default("grok", defaults)
    claude_models = _model_ids("CLAUDE_")
    openrouter_default, openrouter_efforts = _openrouter_spec_parts()
    cursor_default = _cursor_default()
    rows = (
        ProviderSpec("claude-remote", "claude", claude_default, claude_models,
                     FULL_EFFORT_GRAMMAR, (), BACKEND_TIMEOUT_BOUNDS["claude-remote"][1], BOUND_ADAPTER_TIMEOUT),
        ProviderSpec("claude-api-remote", "claude", claude_default, claude_models,
                     FULL_EFFORT_GRAMMAR, (), BACKEND_TIMEOUT_BOUNDS["claude-api-remote"][1], BOUND_ADAPTER_TIMEOUT),
        ProviderSpec("codex-remote", "codex", codex_default, _codex_models(),
                     FULL_EFFORT_GRAMMAR, tuple(EFFORT_MODES), CODEX_TIMEOUT_CAP, BOUND_ADAPTER_TIMEOUT),
        ProviderSpec("cursor-remote", "cursor", cursor_default, _model_ids("CURSOR_") | {cursor_default},
                     tuple(AUTO_EFFORT_LADDER), tuple(EFFORT_MODES), CURSOR_TIMEOUT_CAP, BOUND_ADAPTER_TIMEOUT),
        ProviderSpec("agy-remote", "agy", agy_default, _agy_models(agy_default),
                     FULL_EFFORT_GRAMMAR, (), BACKEND_TIMEOUT_BOUNDS["agy-remote"][1], BOUND_ADAPTER_TIMEOUT),
        ProviderSpec("openrouter-remote", "openrouter", openrouter_default,
                     _model_ids("OPENROUTER_") | {openrouter_default},
                     openrouter_efforts, ("inherit",), OPENROUTER_TIMEOUT_CAP, BOUND_ADAPTER_TIMEOUT),
        # Muse: same grammar, wall-clock bound and admission as Claude.
        ProviderSpec("muse-remote", "muse", muse_default,
                     frozenset({_model_id("MUSE", _LITERAL_DEFAULTS["muse"]), muse_default}),
                     FULL_EFFORT_GRAMMAR, (), BACKEND_TIMEOUT_BOUNDS["muse-remote"][1], BOUND_ADAPTER_TIMEOUT),
        # Grok: same grammar and effort modes as Codex. The VM transport still
        # enforces MAX_TURNS, so the turn-derived bound kind is retained; the
        # wall-clock ceiling is now explicit rather than the cursor fallback.
        # The quarantined grok-build family is never an SSOT model.
        ProviderSpec("grok-remote", "grok", grok_default,
                     frozenset({_model_id("GROK_CURRENT", _LITERAL_DEFAULTS["grok"]), grok_default}),
                     FULL_EFFORT_GRAMMAR, tuple(EFFORT_MODES), GROK_TIMEOUT_CAP, BOUND_GROK_DERIVED),
    )
    return {row.backend: row for row in rows}


PROVIDER_SPECS: dict[str, ProviderSpec] = _build_specs()
OFF_BOX_PROVIDERS: tuple[str, ...] = tuple(PROVIDER_SPECS)


def provider_spec(backend: str) -> ProviderSpec:
    """Return the SSOT row; an unknown backend raises ``KeyError`` (no fallback)."""
    return PROVIDER_SPECS[backend]


def effort_grammar(backend: str) -> tuple[str, ...]:
    return provider_spec(backend).effort_grammar


def admits_effort(backend: str, effort: str, *, allow_modes: bool = False) -> bool:
    """Whether ``effort`` is in the provider's grammar (and modes, if allowed)."""
    spec = PROVIDER_SPECS.get(backend)
    if spec is None or not isinstance(effort, str):
        return False
    return effort in (spec.profile_efforts if allow_modes else spec.effort_grammar)


def off_box_backends() -> frozenset[str]:
    """Registry-derived ``dispatchable_off_box`` set, the remote_only admission truth."""
    from workbay_orchestrator_mcp.orchestration.offload_profiles import (  # noqa: PLC0415
        derive_remote_offload_backends,
    )

    return derive_remote_offload_backends()


@dataclass(frozen=True)
class ModelAdmission:
    """Typed admission decision. ``audit`` is set whenever the decision was loud."""

    backend: str
    model: str | None
    admitted: bool
    source: str
    reason: str = ""
    audit: str | None = None


def admit_model(backend: str, model: str | None, *, catalogue: Iterable[str] | None = None) -> ModelAdmission:
    """Catalogue-driven admission; the static SSOT never refuses by string.

    ``catalogue`` is the authenticated provider listing when one was observed.
    It is the truth: a listed model is admitted (loudly when outside the
    SSOT), an unlisted one is refused. Without a listing, SSOT models are
    admitted and any other model is admitted as ``pending_catalogue`` with a
    loud audit, deferring to the provider catalogue check downstream. An
    omitted model is the SSOT default and is screened like any other slug.
    The quarantined grok-build family is refused on every provider.
    """
    spec = PROVIDER_SPECS.get(backend)
    if spec is None:
        return ModelAdmission(backend, model, False, "refused", "provider_unknown")
    # Resolve the implicit default first, so a supplied catalogue screens it too
    # (an empty observed catalogue refuses even the default; SECD-05).
    requested = (model or "").strip() or None
    slug = requested or spec.default_model
    if GROK_BUILD_FAMILY.search(slug):
        # Runtime execution refuses this family on every row; admission agrees.
        return ModelAdmission(backend, slug, False, "refused", "model_family_quarantined")
    if catalogue is not None:
        listed = frozenset(item for item in catalogue if isinstance(item, str))
        if slug not in listed:
            return ModelAdmission(backend, slug, False, "refused", "model_not_in_catalogue")
        if requested is None or slug in spec.ssot_models:
            return ModelAdmission(backend, slug, True, "catalogue")
        audit = (f"{CATALOGUE_ADMITTED_OUTSIDE_SSOT}: {backend} model {slug!r} is advertised by the "
                 "provider catalogue but absent from provider_catalogue_ssot; admitted on catalogue truth")
        logger.warning("%s", audit)
        return ModelAdmission(backend, slug, True, "catalogue", audit=audit)
    if requested is None:
        return ModelAdmission(backend, slug, True, "ssot_default")
    if slug in spec.ssot_models:
        return ModelAdmission(backend, slug, True, "ssot")
    audit = (f"{PENDING_CATALOGUE_OUTSIDE_SSOT}: {backend} model {slug!r} is absent from "
             "provider_catalogue_ssot; no static refusal, the provider catalogue check decides")
    logger.warning("%s", audit)
    return ModelAdmission(backend, slug, True, "pending_catalogue", audit=audit)


def audit_requested_route(backend: str | None, model: str | None, effort: str | None) -> ModelAdmission | None:
    """Non-refusing pre-dispatch audit used by ``run_offload_pass`` and preflight.

    Returns ``None`` for a backend the SSOT does not cover (local CLIs).
    An effort outside the grammar is logged loudly; refusal stays with the
    profile/catalogue checks that own it, so this seam can never narrow them.
    """
    if not backend or backend not in PROVIDER_SPECS:
        return None
    decision = admit_model(backend, model)
    if effort and not admits_effort(backend, effort, allow_modes=True):
        logger.warning("provider_effort_outside_ssot_grammar: %s effort %r not in %s",
                       backend, effort, PROVIDER_SPECS[backend].profile_efforts)
    return decision
