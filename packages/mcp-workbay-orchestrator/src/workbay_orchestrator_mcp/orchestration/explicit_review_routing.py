"""Explicit branch review admission and its operator-facing projection."""

from collections.abc import Mapping
from dataclasses import asdict, dataclass
from types import MappingProxyType
from typing import Any, Literal

from workbay_protocol.reasoning_effort import CODEX_REASONING_EFFORTS

from workbay_orchestrator_mcp.orchestration.backend_registry import BACKENDS, BackendSpec
from workbay_orchestrator_mcp.orchestration.provider_catalogue_ssot import GROK_BUILD_FAMILY

ReviewContextMode = Literal["local_git", "remote_git", "remote_payload", "none"]
ReviewTrustTier = Literal["trusted_local", "trusted_remote"]

EXPLICIT_REVIEW_ROUTING_SCHEMA = "workbay/explicit-review-routing@1"
EFFORT_ORDER = CODEX_REASONING_EFFORTS
EXPLICIT_GATE_ROUTE_FLOOR: dict[str, tuple[str, frozenset[str]]] = {
    "claude-fable-5-2": ("high", frozenset({"claude-remote"})),
    "gpt-6.2-astra": ("xhigh", frozenset({"codex-remote"})),
    "gpt-6.3-astra": ("high", frozenset({"codex-remote"})),
    "claude-opus-5-5-high": ("high", frozenset({"agy-remote"})),
    "gemini-4-neon-xhigh": ("xhigh", frozenset({"agy-remote"})),
}

_ROUTE_FIELDS = ("backend", "effort", "model")


def _trust_tier(mode: ReviewContextMode | None) -> ReviewTrustTier | None:
    if mode == "local_git":
        return "trusted_local"
    if mode in ("remote_git", "remote_payload"):
        return "trusted_remote"
    return None


def project_review_context_trust_map(backends: Mapping[str, BackendSpec] | None = None) -> dict[str, str]:
    """Project the trust tiers of backends with a declared delivery mode."""
    registry = MappingProxyType(BACKENDS) if backends is None else backends
    return {
        name: tier for name, spec in sorted(registry.items()) if (tier := _trust_tier(spec.review_context)) is not None
    }


def project_review_context_payload_backends(backends: Mapping[str, BackendSpec] | None = None) -> frozenset[str]:
    """Identify the remotes that require a bounded, redacted review payload."""
    registry = MappingProxyType(BACKENDS) if backends is None else backends
    return frozenset(name for name, spec in registry.items() if spec.review_context == "remote_payload")


def meets_explicit_gate_floor(route: Mapping[str, Any]) -> bool:
    """Check the exact backend and model pairing against its minimum effort."""
    backend, model, effort = route.get("backend"), route.get("model"), route.get("effort")
    if not isinstance(backend, str) or not isinstance(model, str) or not isinstance(effort, str):
        return False
    floor = EXPLICIT_GATE_ROUTE_FLOOR.get(model)
    if floor is None or backend not in floor[1] or effort not in EFFORT_ORDER:
        return False
    return EFFORT_ORDER.index(effort) >= EFFORT_ORDER.index(floor[0])


def _concrete_route(candidate: object) -> dict[str, str] | None:
    if not isinstance(candidate, Mapping) or set(candidate) != set(_ROUTE_FIELDS):
        return None
    route: dict[str, str] = {}
    for field in _ROUTE_FIELDS:
        value = candidate[field]
        if not isinstance(value, str) or not value.strip():
            return None
        route[field] = value
    return route


def _floor_policy_routes(gate_policy: Mapping[str, Any] | None) -> list[object]:
    if gate_policy is None or gate_policy.get("mode") != "floor":
        return []
    routes = gate_policy.get("allowed_routes")
    return routes if isinstance(routes, list) else []


def _default_gate_route(gate_policy: Mapping[str, Any] | None) -> dict[str, str] | None:
    if gate_policy is None or gate_policy.get("mode") != "floor":
        return _concrete_route(gate_policy)
    routes = _floor_policy_routes(gate_policy)
    return _concrete_route(gate_policy.get("default") or (routes[0] if routes else None))


@dataclass(frozen=True)
class ExplicitReviewDecision:
    backend: str
    model: str | None
    effort: str | None
    eligible: bool
    rejection_reason: str | None
    delivery_mode: ReviewContextMode = "none"
    trust_tier: ReviewTrustTier | None = None
    automatic_review_eligible: bool = False
    policy_opted_in: bool | None = None
    meets_floor: bool | None = None
    default_gate_route: dict[str, str] | None = None

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def evaluate_explicit_review_route(
    *,
    backend: str,
    model: str | None = None,
    effort: str | None = None,
    gate_policy: Mapping[str, Any] | None = None,
    remote_only: bool = False,
    backends: Mapping[str, BackendSpec] | None = None,
) -> ExplicitReviewDecision:
    """Evaluate branch context access and, when requested, concrete gate admission.

    A concrete gate request needs an exact route in the deployment's floor list
    or legacy singleton policy. Backend-only queries report transport eligibility.
    """
    registry = MappingProxyType(BACKENDS) if backends is None else backends
    backend = backend.strip() if isinstance(backend, str) else ""
    spec = registry.get(backend) if backend else None
    delivery_mode = spec.review_context if spec is not None else None
    trust_tier = _trust_tier(delivery_mode)
    if spec is None or delivery_mode is None or trust_tier is None:
        return ExplicitReviewDecision(
            backend=backend,
            model=model,
            effort=effort,
            eligible=False,
            rejection_reason="backend_not_allowlisted",
            automatic_review_eligible=bool(spec.review_eligible) if spec is not None else False,
        )

    default_gate_route = _default_gate_route(gate_policy)
    rejection_reason = None
    policy_opted_in = None
    meets_floor = None
    if remote_only and not spec.capabilities.dispatchable_off_box:
        rejection_reason = "review_cycle_route_remote_required"
    elif model is not None or effort is not None:
        route = {"backend": backend, "model": model, "effort": effort}
        if isinstance(model, str) and GROK_BUILD_FAMILY.search(model):
            rejection_reason = "review_cycle_route_model_quarantined"
        elif not isinstance(effort, str) or effort not in EFFORT_ORDER:
            rejection_reason = "review_cycle_route_effort_invalid"
        elif not (meets_floor := meets_explicit_gate_floor(route)):
            rejection_reason = "review_cycle_route_below_floor"
        else:
            if gate_policy is not None and gate_policy.get("mode") == "floor":
                policy_opted_in = route in _floor_policy_routes(gate_policy)
            else:
                policy_opted_in = route == default_gate_route
            if not policy_opted_in:
                rejection_reason = "review_cycle_route_policy_not_opted_in"

    return ExplicitReviewDecision(
        backend=backend,
        model=model,
        effort=effort,
        eligible=rejection_reason is None,
        rejection_reason=rejection_reason,
        delivery_mode=delivery_mode,
        trust_tier=trust_tier,
        automatic_review_eligible=bool(spec.review_eligible),
        policy_opted_in=policy_opted_in,
        meets_floor=meets_floor,
        default_gate_route=default_gate_route,
    )


def compile_explicit_review_routing_snapshot(
    *,
    gate_policy: Mapping[str, Any] | None = None,
    remote_only: bool = False,
    backends: Mapping[str, BackendSpec] | None = None,
) -> dict[str, Any]:
    """Project transport decisions and admitted floor routes for consumers."""
    registry = dict(BACKENDS if backends is None else backends)
    admitted_routes: dict[str, list[dict[str, str]]] = {}
    for candidate in _floor_policy_routes(gate_policy):
        route = _concrete_route(candidate)
        if route is None:
            continue
        decision = evaluate_explicit_review_route(
            backend=route["backend"],
            model=route["model"],
            effort=route["effort"],
            gate_policy=gate_policy,
            remote_only=remote_only,
            backends=registry,
        )
        if decision.eligible:
            admitted_routes.setdefault(route["backend"], []).append(route)

    projections: dict[str, Any] = {}
    for name, spec in sorted(registry.items()):
        decision = evaluate_explicit_review_route(
            backend=name,
            gate_policy=gate_policy,
            remote_only=remote_only,
            backends=registry,
        )
        projections[name] = {
            "automatic_review_eligible": decision.automatic_review_eligible,
            "delivery_mode": decision.delivery_mode,
            "dispatchable_off_box": spec.capabilities.dispatchable_off_box,
            "explicit_review_eligible": decision.eligible,
            "opt_in_floor_routes": sorted(
                admitted_routes.get(name, ()),
                key=lambda route: (route["model"], EFFORT_ORDER.index(route["effort"])),
            ),
            "rejection_reason": decision.rejection_reason,
            "trust_tier": decision.trust_tier,
        }

    return {
        "backends": projections,
        "default_gate_route": _default_gate_route(gate_policy),
        "gate_route_floor": {
            model: {"allowed_backends": sorted(allowed), "min_effort": effort}
            for model, (effort, allowed) in sorted(EXPLICIT_GATE_ROUTE_FLOOR.items())
        },
        "remote_only": remote_only,
        "review_context_payload_backends": sorted(project_review_context_payload_backends(registry)),
        "review_context_trust": project_review_context_trust_map(registry),
        "schema": EXPLICIT_REVIEW_ROUTING_SCHEMA,
    }
