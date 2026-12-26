"""Coordinator-side wave dispatch primitives (implementation note S3).

Holds ``LaneSpec``, ``build_ready_facts``, wave-width resolution, and the
slot-coordinator (lock + semaphore + owned-handoff claim). The public MCP tool
``dispatch_wave`` lives in ``api.py`` and wires these helpers to
``_run_offload_pass_impl`` + ``await_offload_passes``.

This module must NOT import ``api`` at module scope (avoids a circular import).
"""

from __future__ import annotations

import contextlib
import contextvars
import json
import logging
import math
import os
import statistics
import subprocess
import threading
import time
import uuid
import weakref
from concurrent.futures import ThreadPoolExecutor, as_completed
from concurrent.futures import TimeoutError as FuturesTimeoutError
from concurrent.futures import thread as futures_thread
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any, Callable, Collection, Mapping, Sequence, cast

from workbay_handoff_mcp.lane_completion_recording import ContractRecord, ContractRefusal, RefusalCode
from workbay_protocol.reasoning_effort import validate_reasoning_effort

from workbay_orchestrator_mcp.lanes_support import TERMINAL_LANE_STATUSES
from workbay_orchestrator_mcp.orchestration import learned_wave_cap
from workbay_orchestrator_mcp.orchestration.backend_registry import BACKENDS, cost_class_for_backend, validate_backend
from workbay_orchestrator_mcp.orchestration.backend_spec import default_effort_for_model
from workbay_orchestrator_mcp.orchestration.codex_lane_config import (
    WORKSPACE_WRITE_REQUIRES_LIVE_PREFLIGHT,
    WRITABLE_ROOTS_REQUIRES_LIVE_PREFLIGHT,
)
from workbay_orchestrator_mcp.orchestration.effort_policy import resolve_dispatch_effort
from workbay_orchestrator_mcp.orchestration.host_resources import (
    _GATED_COST_CLASSES,
    COST_REMOTE,
    AdmissionDecision,
    _release_heavy_slot,
    acquire_heavy_slot,
    derive_stock_lane_kind,
    format_admission_gate_error,
    locks_root,
    resolve_live_admission,
)
from workbay_orchestrator_mcp.orchestration.lane_ready_set import compute_ready_set, dispatch_order
from workbay_orchestrator_mcp.orchestration.offload_profiles import (
    BOUND_GROK_DERIVED,
    OFFLOAD_AGENT_PROFILES,
)
from workbay_orchestrator_mcp.orchestration.offload_timeout_ssot import GROK_TIMEOUT_CAP

# Terminal worktree_lanes statuses treated as "completed" for ready-set
# exclusion. Deliberately broader than CLOSEABLE_LANE_STATUSES (which omits
# closed_stale — implementation note rev5-b-02).
_COMPLETED_LANE_STATUSES = TERMINAL_LANE_STATUSES

# Default env cap when WORKBAY_REMOTE_AGENT_MAX_LANES is unset (matches
# scripts/remote_agent.sh MAX_LANES default; the two MUST move together, or the
# coordinator admits a width the VM then defers with exit 75).
_DEFAULT_ENV_CAP = 20

# Conservative fixed admission width, below the width at which the remote VM
# was observed to crash. The observed width is evidence, not a cap term.
SEED_WAVE_WIDTH = 12

logger = logging.getLogger(__name__)

# Seconds between pool.submit calls when admitting a multi-lane wave. Spreads
# sandbox materialization (clone + uv sync) so width-20 is not a thundering
# herd. Pacing is ON by default; operators may set the env to 0 to opt out.
_DEFAULT_DISPATCH_STAGGER_SECONDS = 0.5
# Per-submit ceiling: the paced submit loop runs before any deadline clock
# starts, so an unbounded value (unit slip, inf) would hang the coordinator
# with the wave audit row already open. Clamp rather than refuse so pacing
# survives a typo instead of being deleted by it.
_MAX_DISPATCH_STAGGER_SECONDS = 30.0
# Whole-wave submission-phase budget. The per-gap ceiling alone still allows
# ceiling x (n-1) coordinator stall before any deadline clock starts; at
# width 20 that is 9.5 minutes with no lane running. Cap the sum of sleeps
# across the wave, and derive the effective gap from wave size at submit.
_TOTAL_DISPATCH_STAGGER_BUDGET_SECONDS = 30.0
# Positive floor for a nonzero stagger. Subnormals (1e-300) pass `stagger > 0`
# and report pacing ON while pacing nothing — raise them to a real interval.
# Explicit 0 remains the only opt-out and is not raised.
_MIN_DISPATCH_STAGGER_SECONDS = 0.05

# Turn-budget profiles filled by LaneSpec.for_kind before positivity validation.
# In-slice defaults; measured verify-twin budgets land as overrides.
_KIND_PROFILES: dict[str, dict[str, Any]] = {
    "implement": {
        "token_budget": 200_000,
        "timeout_seconds": 900.0,
        "model": "",
        "brief": "",
        "backend": "grok-remote",
    },
    "review": {
        "token_budget": 100_000,
        "timeout_seconds": 600.0,
        "model": "",
        "brief": "",
        "backend": "grok-remote",
    },
}

# Typed deferral / refusal reasons (stable for tests + decision rows).
REASON_WAVE_WIDTH_ZERO = "wave_max_width_zero"
REASON_NOT_REMOTE_WAVE = "not_remote_wave_member"
REASON_NOT_READY = "not_ready"
REASON_MANIFEST_INVALID = "manifest_invalid"
REASON_DUPLICATE_LANE_ID_ACROSS_PLANS = "duplicate_lane_id_across_plans"
REASON_ADMISSION_DEFERRED = "admission_deferred"
REASON_ADMISSION_REFUSED = "admission_refused"
REASON_SLOT_UNAVAILABLE = "heavy_slot_unavailable"
REASON_EMPTY_RESULT = "empty_result"
REASON_LANE_SPEC_INVALID = "lane_spec_invalid"
REASON_WORKER_TIMEOUT = "worker_timeout"
REASON_CONFLICT_ACTIVE = "conflict_active"
REASON_WORKTREE_MISSING = "worktree_missing"
REASON_WORKTREE_NOT_GIT = "worktree_not_git"
REASON_COMPLETION_CONTRACT_MISSING = "completion_contract_missing"
REASON_COMPLETION_CONTRACT_MISMATCH = "completion_contract_mismatch"
REASON_COMPLETION_CONTRACT_AMBIGUOUS = "completion_contract_ambiguous"
REASON_COMPLETION_CONTRACT_UNREADABLE = "completion_contract_unreadable"

LANE_SPEC_REQUIRED: tuple[str, ...] = (
    "lane_id",
    "backend",
    "token_budget",
    "timeout_seconds",
)

# Slack added on top of batch-aware (ceil(n/width) * max timeout) join budget so
# scheduler/setup jitter does not false-timeout a still-finishing tail batch.
WAVE_JOIN_SLACK_SECONDS = 30.0


class _DaemonThreadPoolExecutor(ThreadPoolExecutor):
    """Thread pool whose abandoned workers cannot hold interpreter shutdown."""

    def _adjust_thread_count(self) -> None:
        # Keep the stdlib executor's Future/queue semantics, but do not use its
        # `_threads_queues` registry: concurrent.futures registers an atexit
        # hook that joins every registered worker, including daemon threads.
        if self._idle_semaphore.acquire(timeout=0):
            return

        def weakref_cb(_, q=self._work_queue) -> None:
            q.put(None)

        num_threads = len(self._threads)
        if num_threads < self._max_workers:
            thread_name = f"{self._thread_name_prefix or self}_{num_threads}"
            worker = threading.Thread(
                name=thread_name,
                target=futures_thread._worker,
                args=(weakref.ref(self, weakref_cb), self._work_queue, self._initializer, self._initargs),
                daemon=True,
            )
            worker.start()
            cast(set[threading.Thread], self._threads).add(worker)


# Daemon process-owned workers let zero-wait waves return without making
# interpreter shutdown wait for an in-flight pass. Persisted pass rows make a
# server restart's orphaned work observable.
_BACKGROUND_WAVE_EXECUTOR = _DaemonThreadPoolExecutor(
    max_workers=_DEFAULT_ENV_CAP,
    thread_name_prefix="workbay-wave",
)
_LIVE_PREFLIGHT_BACKENDS = frozenset({"codex-remote", "openrouter-remote"})


def pass_invocation_lease(state_dir: Path, pass_id: str, *, timeout: float = 1.0) -> Any:
    """Bounded per-pass invocation EX shared with API admission.

    The holder owns the pass until its callback returns, even after the engine
    has published ``done``; same-thread nested callers borrow it.
    """
    from workbay_protocol.lifecycle_coordination import LifecycleLease  # noqa: PLC0415

    return LifecycleLease(Path(state_dir) / f".offload-pass-{pass_id}.json.api-invocation", exclusive=True, timeout=timeout)


def _requires_live_sandbox_preflight(spec: LaneSpec) -> bool:
    """Mirror the AgentSpec builders' live-preflight flag for wave admission.

    codex-remote and openrouter-remote set AgentSpec.requires_live_sandbox_preflight
    from these config flags; the other registered adapters set it false.
    """
    return spec.backend in _LIVE_PREFLIGHT_BACKENDS and (
        WORKSPACE_WRITE_REQUIRES_LIVE_PREFLIGHT or WRITABLE_ROOTS_REQUIRES_LIVE_PREFLIGHT
    )


def _wait_for_probe_capacity_before_submit(spec: LaneSpec, root: Path) -> None:
    """Bound the pre-submit wait without holding a lane or probe permit."""
    if not _requires_live_sandbox_preflight(spec):
        return
    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec  # noqa: PLC0415

    env = os.environ
    host_key = remote_exec._probe_host_key(env)
    # The adapter's flock lease is the real serializer. A timeout is advisory;
    # it must never prevent submission or turn capacity into a refusal.
    remote_exec.wait_for_probe_capacity(root, env, host_key)


class LaneSpecError(ValueError):
    """Fail-closed LaneSpec construction / factory refusal."""

    def __init__(self, message: str, *, reason: str | None = None) -> None:
        super().__init__(message)
        self.reason = reason


# Timeout-cap provenance for one backend. ``declared`` is the ONLY state that
# yields a refusal threshold.
CAP_DECLARED = "declared"
CAP_UNDECLARED = "undeclared"
CAP_UNSUPPORTED = "unsupported"
CAP_BACKEND_MISSING = "backend_missing"


def resolve_declared_timeout_cap(backend: str) -> tuple[str, int | None]:
    """Classify the ceiling this gate may enforce for *backend*: ``(state, cap)``.

    ``offload_profiles.resolve_adapter_timeout_cap`` deliberately SIZES a bound
    and says so in its own docstring — for an unknown, profile-less or
    ``timeout_cap=None`` backend it returns ``CURSOR_TIMEOUT_CAP`` as a *sizing
    fallback*, not as that backend's declared ceiling. Reading a refusal
    threshold off that fallback would hand six unrelated backends a
    cursor-derived number that appears nowhere in their config and would let a
    cursor-specific env var move their threshold ([CLM-03]; a claim the config
    does not support). This function therefore reads the DECLARED ceiling only:

    * ``profile.timeout_cap`` — the profile states its own ceiling;
    * ``BOUND_GROK_DERIVED`` — ``derive_grok_single_cycle_bounds`` clamps to the
      literal ``GROK_TIMEOUT_CAP`` SSOT constant (not env-movable), so that IS a
      declared ceiling even though the profile field is ``None``;
    * ``BOUND_BRIDGE_TIMEOUT`` / no profile — ``undeclared``: bounded somewhere
      else. "Not governed HERE", never "ungoverned" — the cost-class and profile
      gates keep ownership of authorization ([API-05]).

    An absent backend (``backend_missing``) and a present-but-unknown one
    (``unsupported``) are DISTINCT causes, never collapsed into one message
    ([OBS-04]). Both fail OPEN on the cap and closed on membership:
    ``cost_class_for_backend`` maps an unknown backend to ``COST_HEAVY``, which
    ``_is_remote_wave_member`` refuses, so nothing escapes unbounded.
    """
    stripped = str(backend or "").strip()
    if not stripped:
        return (CAP_BACKEND_MISSING, None)
    try:
        normalized = validate_backend(stripped)
    except RuntimeError:
        return (CAP_UNSUPPORTED, None)
    profile = OFFLOAD_AGENT_PROFILES.get(normalized)
    if profile is None:
        return (CAP_UNDECLARED, None)
    if profile.timeout_cap is not None:
        return (CAP_DECLARED, int(profile.timeout_cap))
    if profile.single_cycle_bound == BOUND_GROK_DERIVED:
        return (CAP_DECLARED, int(GROK_TIMEOUT_CAP))
    return (CAP_UNDECLARED, None)


def lane_spec_timeout_cap(backend: str) -> int | None:
    """The declared wall-clock ceiling this gate enforces, or ``None``."""
    return resolve_declared_timeout_cap(backend)[1]


def _timeout_bound_clause(backend: str) -> str:
    """State the timeout bound this gate actually APPLIES — never one it does not.

    Deliberately advertises no lower bound. ``LANE_TIMEOUT_MIN_S`` is the clamp
    floor ``codex_lane_config`` uses to *derive* a lane timeout from a measured
    p95; it is not a validation floor, and no arm of this code refuses a value
    below it. Advertising ``[300, cap]`` while accepting 60 is precisely the
    untrue-constraint defect this helper exists to remove ([OBS-04]/[CLM-03]).
    """
    state, cap = resolve_declared_timeout_cap(backend)
    stripped = str(backend or "").strip()
    if state == CAP_BACKEND_MISSING:
        return "timeout_seconds must be > 0; cap unknown (backend missing)"
    if state == CAP_UNSUPPORTED:
        return f"timeout_seconds must be > 0; cap not applied ({stripped!r} is not a supported backend)"
    if state == CAP_UNDECLARED:
        return f"timeout_seconds must be > 0; no cap declared for {stripped} (bounded elsewhere)"
    return f"timeout_seconds must be > 0 and <= {cap} (cap for {stripped})"


def _lane_spec_fields_clause() -> str:
    """Enumerate every LaneSpec field, binding each label to its own field set."""
    required = ", ".join(LANE_SPEC_REQUIRED)
    optional = ", ".join(field for field in LANE_SPEC_FIELDS if field not in LANE_SPEC_REQUIRED)
    return f"fields: {required} (required), {optional} (optional)"


def _shown_number(value: object) -> str:
    """Render a scalar for an operator: integral floats lose the trailing ``.0``."""
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _lane_spec_invalid_clauses(raw: Mapping[str, object], *, enforce_cap: bool = False) -> list[str]:
    """Per-field clauses for values that are present but unusable.

    Cap enforcement is OPT-IN (*enforce_cap*) and off for construction: the
    per-backend ceiling is an admission decision that ``coordinate_wave`` takes
    AFTER the cost-class gate, so LaneSpec construction accepts exactly the set
    it accepted before this gate existed and an architecturally impossible
    backend keeps its architectural refusal reason.
    """
    invalid: list[str] = []
    try:
        validate_reasoning_effort(raw.get("effort"))
    except (TypeError, ValueError) as exc:
        invalid.append(f"effort: {exc}")
    if "lane_id" in raw:
        lane_id = raw["lane_id"]
        if not isinstance(lane_id, str) or not lane_id.strip():
            invalid.append(f"lane_id: must be a non-empty string, got {lane_id!r}")
    if "backend" in raw:
        backend_value = raw["backend"]
        if not isinstance(backend_value, str) or not backend_value.strip():
            invalid.append(f"backend: must be a non-empty string, got {backend_value!r}")
    if "token_budget" in raw:
        budget = raw["token_budget"]
        if isinstance(budget, bool) or not isinstance(budget, int) or budget <= 0:
            invalid.append(f"token_budget: must be a positive int, got {_shown_number(budget)}")
    backend = str(raw.get("backend") or "").strip()
    if "timeout_seconds" in raw:
        timeout_raw = raw["timeout_seconds"]
        try:
            if isinstance(timeout_raw, bool):
                raise TypeError
            timeout_value = float(timeout_raw)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            invalid.append(f"timeout_seconds: must be a positive number, got {_shown_number(timeout_raw)}")
        else:
            cap = lane_spec_timeout_cap(backend) if enforce_cap else None
            if timeout_value <= 0:
                invalid.append(f"timeout_seconds: must be a positive number, got {_shown_number(timeout_raw)}")
            elif cap is not None and timeout_value > cap:
                invalid.append(f"timeout_seconds: {_shown_number(timeout_raw)} exceeds cap {cap} for {backend}")
    if raw.get("speed") is not None:
        profile = OFFLOAD_AGENT_PROFILES.get(backend)
        if profile is None or not profile.allowed_speeds:
            invalid.append(f"speed: {backend or '?'} does not advertise an orchestration speed")
        elif raw["speed"] not in profile.allowed_speeds:
            advertised = ", ".join(profile.allowed_speeds)
            invalid.append(f"speed: {raw['speed']!r} is not advertised by {backend}; advertised speeds: {advertised}")
    tier = raw.get("tier")
    if tier not in (None, ""):
        if not isinstance(tier, str) or tier.strip() not in {"junior", "senior"}:
            invalid.append(f"tier: must be 'junior' or 'senior', got {tier!r}")
    if "lane_kind" in raw and raw.get("lane_kind") not in (None, ""):
        kind = str(raw.get("lane_kind") or "").strip()
        if kind not in ("implement", "review"):
            invalid.append(f"lane_kind: must be 'implement' or 'review', got {raw.get('lane_kind')!r}")
    return invalid


def lane_spec_refusal_clauses(raw: Mapping[str, object], *, enforce_cap: bool = False) -> list[str]:
    """Structured (machine-readable) refusal clauses: missing fields, then invalid ones."""
    missing = [field for field in LANE_SPEC_REQUIRED if field not in raw]
    invalid = _lane_spec_invalid_clauses(raw, enforce_cap=enforce_cap)
    clauses: list[str] = []
    if missing:
        clauses.append(f"missing [{', '.join(missing)}]")
    if invalid:
        clauses.append(f"invalid [{', '.join(invalid)}]")
    return clauses


def describe_lane_spec_error(raw: Mapping[str, object], *, enforce_cap: bool = False) -> str:
    """Name missing/invalid fields, the applied timeout bound, and the field list."""
    lane_id = str(raw.get("lane_id") or "").strip() or "?"
    backend = str(raw.get("backend") or "").strip()
    backend_label = backend or "?"
    clauses = lane_spec_refusal_clauses(raw, enforce_cap=enforce_cap)
    clauses.append(_timeout_bound_clause(backend))
    clauses.append(_lane_spec_fields_clause())
    return f"LaneSpec invalid for lane_id={lane_id} backend={backend_label}: {'; '.join(clauses)}"


def _lane_spec_mapping_is_invalid(raw: Mapping[str, object]) -> bool:
    if any(field not in raw for field in LANE_SPEC_REQUIRED):
        return True
    return bool(_lane_spec_invalid_clauses(raw))


@dataclass(frozen=True, slots=True)
class LaneSpec:
    """One wave-member lane: backend-derived cost class, fail-closed budgets.

    ``cost_class`` is always derived via ``cost_class_for_backend(backend)``.
    An explicit disagreeing override is refused at the factory.
    """

    lane_id: str
    backend: str
    token_budget: int
    timeout_seconds: float
    model: str = ""
    effort: str | None = None
    speed: str | None = None
    brief: str = ""
    lane_kind: str = "implement"
    tier: str | None = None

    def __post_init__(self) -> None:
        # Every required field routes through the same clause builder, so all
        # four get the named-field treatment (no generic fallback message), and
        # the accepted SET is unchanged from before this diagnostic existed —
        # the cap is not applied here (see ``_lane_spec_invalid_clauses``).
        raw: dict[str, object] = {
            "lane_id": self.lane_id,
            "backend": self.backend,
            "token_budget": self.token_budget,
            "timeout_seconds": self.timeout_seconds,
            "model": self.model,
            "effort": self.effort,
            "speed": self.speed,
            "brief": self.brief,
            "lane_kind": self.lane_kind,
            "tier": self.tier,
        }
        if _lane_spec_invalid_clauses(raw):
            raise LaneSpecError(describe_lane_spec_error(raw))
        if self.tier:
            normalized_tier = self.tier.strip()
            object.__setattr__(self, "tier", normalized_tier)
            from workbay_orchestrator_mcp.orchestration.lane_routing import (
                RoutingDisagreement,
                resolve_routing_quad,
            )

            backend_spec = BACKENDS.get(self.backend)
            model_tiers = getattr(backend_spec, "model_tiers", None)
            tier_table = model_tiers if isinstance(model_tiers, Mapping) else {}
            try:
                resolved = resolve_routing_quad(
                    caller={"tier": normalized_tier, "model": self.model.strip() or None},
                    tier_table=tier_table,
                    role=self.lane_kind,
                )
            except RoutingDisagreement as exc:
                raise LaneSpecError(str(exc), reason=exc.reason) from exc
            if resolved.model is None:
                raise LaneSpecError(f"tier {normalized_tier!r} has no model for role {self.lane_kind!r}")
            object.__setattr__(self, "model", resolved.model)
        if self.effort is None:
            object.__setattr__(self, "effort", default_effort_for_model(self.backend, self.model))

    @property
    def cost_class(self) -> str:
        return cost_class_for_backend(self.backend)

    @classmethod
    def for_kind(cls, lane_kind: str, **overrides: Any) -> LaneSpec:
        """Fill the turn-budget profile for *lane_kind*, then validate positivity.

        Explicit ``cost_class`` that disagrees with the backend-derived class is
        refused. Missing / ``<=0`` ``token_budget`` or ``timeout_seconds`` after
        merge is refused (row 20).
        """
        kind = str(lane_kind or "").strip()
        if kind not in _KIND_PROFILES:
            raise LaneSpecError(f"LaneSpec.for_kind: unknown lane_kind {lane_kind!r}; valid: {sorted(_KIND_PROFILES)}")
        profile = dict(_KIND_PROFILES[kind])
        # Pull optional cost_class check before merge (not a LaneSpec field).
        explicit_cost = overrides.pop("cost_class", None)
        if "lane_id" not in overrides and "lane_id" not in profile:
            raise LaneSpecError("LaneSpec.for_kind requires lane_id in overrides")
        merged = {**profile, **overrides}
        backend = str(merged.get("backend") or "").strip()
        derived = cost_class_for_backend(backend)
        if explicit_cost is not None and str(explicit_cost).strip() != derived:
            raise LaneSpecError(
                f"LaneSpec cost_class override {explicit_cost!r} disagrees with "
                f"backend-derived {derived!r} for backend {backend!r}"
            )
        return cls(
            lane_id=str(merged["lane_id"]),
            backend=backend,
            token_budget=merged["token_budget"],  # type: ignore[arg-type]
            timeout_seconds=float(merged["timeout_seconds"]),
            model=str(merged.get("model") or ""),
            effort=resolve_dispatch_effort(backend, str(merged.get("model") or ""), merged.get("effort")),
            speed=str(merged["speed"]) if merged.get("speed") else None,
            brief=str(merged.get("brief") or ""),
            lane_kind=kind,
            tier=str(merged["tier"]) if merged.get("tier") else None,
        )


# Derive the operator-visible field inventory from the contract itself. Keep
# this after the dataclass definition so a future field cannot be omitted.
LANE_SPEC_FIELDS: tuple[str, ...] = tuple(field.name for field in fields(LaneSpec))


def _extract_listed_lanes(listed: object) -> list[dict[str, Any]]:
    if not isinstance(listed, dict):
        return []
    data = listed.get("data") if isinstance(listed.get("data"), dict) else listed
    if not isinstance(data, dict):
        return []
    lanes = data.get("lanes")
    if not isinstance(lanes, list):
        return []
    return [row for row in lanes if isinstance(row, dict)]


class _EdgeAwareSatisfied(set[str]):
    """Legacy aggregate satisfaction plus proofs for individual dependent edges."""

    def __init__(self, values: Collection[str], dependency_facts: Mapping[str, Collection[str]]) -> None:
        super().__init__(values)
        self.dependency_facts = {dependent: frozenset(prereqs) for dependent, prereqs in dependency_facts.items()}


def build_ready_facts(task_ref: str, root: Path) -> tuple[set[str], set[str]]:
    """Return ``(satisfied, completed)`` for :func:`compute_ready_set`.

    * ``completed`` — worktree_lanes whose status is in
      ``{merged, closed, closed_stale}`` (via ``manage_worktree_lane`` list;
      deliberately not ``CLOSEABLE_LANE_STATUSES``).
    * ``satisfied`` — the legacy aggregate discharged-prereq set: ``U ∈
      satisfied`` iff every dependent edge for U passes. The returned set also
      carries per-dependent proofs so ready-set construction can gate each
      downstream by its own edges. No second oracle — both views reuse
      ``lane_dependency_satisfied`` only.
    """
    from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
        load_manifest,
    )
    from workbay_orchestrator_mcp.orchestration.orchestrator_lanes import (  # noqa: PLC0415
        _depends_on_map,
        lane_dependency_satisfied,
    )

    root_path = Path(root)
    listed = manage_worktree_lane(
        operation="list",
        task_ref=task_ref,
        status="all",
        limit=10_000,
    )
    completed: set[str] = set()
    for row in _extract_listed_lanes(listed):
        lid = str(row.get("lane_id") or "").strip()
        status = str(row.get("status") or "").strip()
        if lid and status in _COMPLETED_LANE_STATUSES:
            completed.add(lid)

    try:
        manifest = load_manifest(task_ref, orchestrator_root=str(root_path))
    except (FileNotFoundError, OSError, RuntimeError, ValueError, TypeError):
        return set(), completed

    depends = _depends_on_map(manifest if isinstance(manifest, dict) else {})
    # dependents_of[U] = every D that lists U as a direct prereq
    dependents_of: dict[str, list[str]] = {}
    dependency_facts: dict[str, set[str]] = {}
    for dependent, prereqs in depends.items():
        if not isinstance(prereqs, list):
            continue
        for u in prereqs:
            if isinstance(u, str) and u.strip():
                upstream = u.strip()
                dependents_of.setdefault(upstream, []).append(dependent)
                dependency_facts.setdefault(dependent, set())

    satisfied: set[str] = set()
    for upstream, dependents in dependents_of.items():
        if not dependents:
            # Vacuous: no dependents → treated as discharged (rare; U was a prereq).
            satisfied.add(upstream)
            continue
        ok_for_all = True
        for dependent in dependents:
            try:
                ok, _reason = lane_dependency_satisfied(root_path, task_ref, upstream, dependent)
            except Exception:  # noqa: BLE001 — predicate fault → not satisfied
                ok = False
            if ok:
                dependency_facts.setdefault(dependent, set()).add(upstream)
            if not ok:
                ok_for_all = False
                # Evaluate every edge independently. A failed sibling edge is
                # retained as its own false fact but cannot veto this or a
                # different downstream's proof.
        if ok_for_all:
            satisfied.add(upstream)

    return _EdgeAwareSatisfied(satisfied, dependency_facts), completed


def env_wave_cap(environ: Mapping[str, str] = os.environ) -> int:
    """``WORKBAY_REMOTE_AGENT_MAX_LANES`` integer (default 20). Garbage → 0 (fail closed)."""
    raw = environ.get("WORKBAY_REMOTE_AGENT_MAX_LANES")
    if raw is None or str(raw).strip() == "":
        return _DEFAULT_ENV_CAP
    try:
        return int(str(raw).strip())
    except ValueError:
        return 0


def effective_wave_cap(
    *,
    path: Path | str | None = None,
    environ: Mapping[str, str] = os.environ,
) -> int:
    """Return the lower of the operator contract and host-learned cap."""
    learned_wave_cap.consume_reset_env(environ, path=path)
    learned = learned_wave_cap.read_learned_cap(path=learned_wave_cap.resolve_learned_cap_path(path, environ=environ))
    if learned is None:
        learned = SEED_WAVE_WIDTH
        logger.info("learned wave cap missing; using seed %s", learned)
    return min(env_wave_cap(environ), learned)


def dispatch_stagger_seconds() -> float:
    """``WORKBAY_WAVE_DISPATCH_STAGGER_SECONDS`` float (default positive).

    Explicit ``0`` (including ``-0.0``) opts out of pacing and is normalised to
    positive zero. Any value that is not a finite number ``>= 0`` (garbage
    strings, negatives, NaN, inf) falls back to
    ``_DEFAULT_DISPATCH_STAGGER_SECONDS`` (fail safe — a typo must not silently
    remove the protection). Nonzero values below
    ``_MIN_DISPATCH_STAGGER_SECONDS`` are raised to that floor so pacing is
    never "on but effectively zero". Values above
    ``_MAX_DISPATCH_STAGGER_SECONDS`` are clamped to that ceiling so a unit
    slip still paces rather than hangs the coordinator. The submit site further
    bounds the whole phase by ``_TOTAL_DISPATCH_STAGGER_BUDGET_SECONDS``.
    Contrast ``env_wave_cap``, which fails closed to 0.
    """
    raw = os.environ.get("WORKBAY_WAVE_DISPATCH_STAGGER_SECONDS")
    if raw is None or str(raw).strip() == "":
        return _DEFAULT_DISPATCH_STAGGER_SECONDS
    try:
        value = float(str(raw).strip())
    except ValueError:
        return _DEFAULT_DISPATCH_STAGGER_SECONDS
    if not math.isfinite(value) or value < 0:
        return _DEFAULT_DISPATCH_STAGGER_SECONDS
    # Explicit opt-out (and -0.0 / -0, which parse as negative zero and would
    # otherwise leak a signed zero into time.sleep).
    if value == 0:
        return 0.0
    if value < _MIN_DISPATCH_STAGGER_SECONDS:
        return _MIN_DISPATCH_STAGGER_SECONDS
    if value > _MAX_DISPATCH_STAGGER_SECONDS:
        return _MAX_DISPATCH_STAGGER_SECONDS
    return value


def _normalize_task_refs(
    task_ref: str | None,
    task_refs: Sequence[str] | None,
) -> list[str]:
    """Resolve the wave's task-ref set (order preserved, first occurrence wins).

    * ``task_refs`` — multi-plan wave; each entry is included once in call order.
    * ``task_ref`` — single-plan shape, or an extra ref appended when not already
      listed in ``task_refs``.
    """
    out: list[str] = []
    seen: set[str] = set()
    if task_refs is not None:
        for raw in task_refs:
            ref = str(raw).strip()
            if ref and ref not in seen:
                seen.add(ref)
                out.append(ref)
    if task_ref is not None:
        ref = str(task_ref).strip()
        if ref and ref not in seen:
            seen.add(ref)
            out.append(ref)
    return out


def _wave_refs_key(task_refs: Sequence[str]) -> str:
    """Stable, order-independent key for a ref set (wave_id / claim namespace)."""
    return "+".join(sorted({str(r).strip() for r in task_refs if str(r).strip()}))


def _peek_unvalidated_lane_ids(ref: str, root: Path) -> tuple[str, ...]:
    """Return ``lanes`` keys from a manifest JSON without running validation.

    ``load_manifest`` rejects colliding ``owned_paths`` before returning, so a
    quarantined plan never populates ``lane_owner``. Peeking the raw object is
    enough to attribute wave members to the failed ref.
    """
    from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
        manifest_dir,
    )

    path = manifest_dir(orchestrator_root=str(root)) / f"{ref}.json"
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError, UnicodeError):
        return ()
    if not isinstance(raw, Mapping):
        return ()
    lanes = raw.get("lanes")
    if not isinstance(lanes, Mapping):
        return ()
    return tuple(str(lid) for lid in lanes if str(lid))


def compute_wave_ready_ids(
    *,
    task_ref: str | None = None,
    task_refs: Sequence[str] | None = None,
    root: Path,
    satisfied: Collection[str] | None = None,
    completed: Collection[str] | None = None,
    errors: dict[str, str] | None = None,
) -> set[str]:
    """Lane ids in the current ready frontier (same oracle as wave-width sizing).

    Used by both ``resolve_wave_max_width`` (sizing) and ``coordinate_wave``
    (submit filter) so non-ready wave members are never submitted (GRPH-05).
    Fail-closed: any fact/manifest fault yields an empty set (no submits).
    When *errors* is provided, each ref whose load raised is recorded as
    ``errors[ref] = "{exc type}: {exc}"`` so callers can emit a typed
    ``manifest_invalid`` deferral instead of impersonating ``not_ready``.

    When *task_refs* spans multiple plans, this returns the **union** of each
    plan's ready ids (sizing upper bound). Callers that must gate a lane against
    its own plan should resolve readiness per ref (see ``coordinate_wave``).
    """
    from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
        load_manifest,
    )

    refs = _normalize_task_refs(task_ref, task_refs)
    if not refs:
        return set()

    ready: set[str] = set()
    for ref in refs:
        try:
            dependency_facts: Mapping[str, Collection[str]] | None = None
            # Per-ref facts: shared satisfied/completed only apply to single-ref
            # calls (multi-ref recomputes per plan so facts never leak).
            if len(refs) == 1 and (satisfied is not None and completed is not None):
                sat, comp = satisfied, completed
            elif len(refs) == 1 and (satisfied is not None or completed is not None):
                built_sat, built_comp = build_ready_facts(ref, root)
                sat = satisfied if satisfied is not None else built_sat
                comp = completed if completed is not None else built_comp
            else:
                sat, comp = build_ready_facts(ref, root)
            dependency_facts = getattr(sat, "dependency_facts", None)
            manifest = load_manifest(ref, orchestrator_root=str(root))
        except (FileNotFoundError, OSError, RuntimeError, ValueError, TypeError) as exc:
            if errors is not None:
                errors[ref] = f"{type(exc).__name__}: {exc}"
            continue
        result = compute_ready_set(manifest, satisfied=sat, completed=comp, dependency_facts=dependency_facts)
        ready.update(
            str(e.get("lane_id")) for e in (result.get("ready") or []) if isinstance(e, dict) and e.get("lane_id")
        )
    return ready


def resolve_wave_max_width(
    *,
    task_ref: str | None = None,
    task_refs: Sequence[str] | None = None,
    root: Path,
    wave_lane_ids: Collection[str],
    wave_max_width: int | None = None,
    satisfied: Collection[str] | None = None,
    completed: Collection[str] | None = None,
    ready_ids: Collection[str] | None = None,
    effective_cap: int | None = None,
) -> int:
    """``min(|ready ∩ wave_lane_ids|, env_cap)``; optional explicit override clamps further.

    *ready_ids* — optional precomputed frontier (ownership-aware filter from
    ``coordinate_wave``). When omitted, readiness is resolved from *task_ref* /
    *task_refs* via :func:`compute_wave_ready_ids`.
    """
    if ready_ids is None:
        ready_ids = compute_wave_ready_ids(
            task_ref=task_ref,
            task_refs=task_refs,
            root=root,
            satisfied=satisfied,
            completed=completed,
        )
    ready_set = {str(x) for x in ready_ids if x}
    wave_ids = {str(x) for x in wave_lane_ids if x}
    frontier = len(ready_set & wave_ids)
    cap = effective_wave_cap() if effective_cap is None else effective_cap
    width = min(frontier, cap) if cap >= 0 else 0
    if wave_max_width is not None:
        try:
            explicit = int(wave_max_width)
        except (TypeError, ValueError):
            explicit = 0
        width = min(width, max(0, explicit))
    return max(0, width)


def _union_conflict_graph(
    manifests_by_ref: Mapping[str, Mapping[str, Any]],
    lane_owner: Mapping[str, str],
) -> dict[str, set[str]]:
    """Union per-manifest conflict edges and cross-plan owned-path overlaps.

    Intra-plan edges come from ``load_conflict_graph``. Cross-plan (and any
    missing exact-path) edges are derived from ``owned_paths`` so two lanes in
    different plans that own the same file are not invisible to each other.
    """
    from workbay_orchestrator_mcp.orchestration.conflict_gate import (  # noqa: PLC0415
        load_conflict_graph,
    )
    from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
        _normalize_owned_path,
        _owned_path_roots_overlap,
    )

    adj: dict[str, set[str]] = {}

    def _link(a: str, b: str) -> None:
        if not a or not b or a == b:
            return
        adj.setdefault(a, set()).add(b)
        adj.setdefault(b, set()).add(a)

    for ref, manifest in manifests_by_ref.items():
        if not isinstance(manifest, Mapping):
            continue
        graph = load_conflict_graph(dict(manifest))
        for lid, neighbours in graph.items():
            # Prefer edges whose endpoints are owned by this ref when known;
            # still record the edge so single-plan graphs stay intact.
            for n in neighbours:
                _link(str(lid), str(n))

    # Owned-path roots for every lane we can attribute to a plan.
    owned_roots: dict[str, list[str]] = {}
    for lid, ref in lane_owner.items():
        manifest = manifests_by_ref.get(ref)
        if not isinstance(manifest, Mapping):
            continue
        lanes = manifest.get("lanes")
        if not isinstance(lanes, Mapping):
            continue
        entry = lanes.get(lid)
        if not isinstance(entry, Mapping):
            continue
        raw_paths = entry.get("owned_paths") or []
        if not isinstance(raw_paths, list):
            continue
        roots: list[str] = []
        for raw in raw_paths:
            if not isinstance(raw, str):
                continue
            try:
                roots.append(_normalize_owned_path(raw))
            except ValueError:
                roots.append(raw.strip())
        owned_roots[str(lid)] = roots

    lids = sorted(owned_roots)
    for i, left in enumerate(lids):
        left_roots = owned_roots[left]
        if not left_roots:
            continue
        for right in lids[i + 1 :]:
            right_roots = owned_roots[right]
            if not right_roots:
                continue
            overlap = False
            for lr in left_roots:
                for rr in right_roots:
                    if _owned_path_roots_overlap(lr, rr):
                        overlap = True
                        break
                if overlap:
                    break
            if overlap:
                _link(left, right)

    return adj


def _is_remote_wave_member(spec: LaneSpec) -> bool:
    """Wave membership: only COST_REMOTE (grok-remote) is wave-routable (row 26)."""
    return spec.cost_class == COST_REMOTE


def _constructive_clique_lower_bound(adj: Mapping[str, set[str]]) -> int:
    """Greedy clique from the max-degree vertex (makespan floor; [PERF-04])."""
    if not adj:
        return 0
    start = min(adj, key=lambda v: (-len(adj[v]), v))
    clique: list[str] = [start]
    for candidate in sorted(adj[start]):
        if all(candidate in adj[member] for member in clique):
            clique.append(candidate)
    return len(clique)


def _clique_lower_bound_for_lanes(
    conflict_graph: Mapping[str, set[str]],
    lane_ids: Collection[str],
) -> int:
    """Constructive clique lower bound restricted to *lane_ids*."""
    id_set = {str(x) for x in lane_ids if x}
    if not id_set:
        return 0
    adj: dict[str, set[str]] = {lid: {n for n in conflict_graph.get(lid, set()) if n in id_set} for lid in id_set}
    return _constructive_clique_lower_bound(adj)


def _entry_outcome(entry: Mapping[str, Any]) -> str:
    """Best-effort outcome string for metrics (terminal vs still_running)."""
    raw = entry.get("outcome")
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    result = entry.get("result")
    if isinstance(result, dict):
        ro = result.get("outcome")
        if isinstance(ro, str) and ro.strip():
            return ro.strip()
    reason = entry.get("reason")
    if isinstance(reason, str) and reason.strip():
        return reason.strip()
    status = entry.get("status")
    if isinstance(status, str) and status.strip():
        return status.strip()
    return ""


def compute_wave_metrics(results: Mapping[str, Any]) -> dict[str, Any]:
    """Build the structured completion-row metrics payload ([PERF-02]/[PERF-04]).

    *results* is the ``coordinate_wave`` return dict (dispatched/deferred/refused
    + width meta). Lanes with ``outcome="still_running"`` are listed in
    ``per_lane`` but **excluded** from makespan/straggler populations;
    ``metrics_partial`` is True whenever any such lane is present.
    ``straggler_ratio = max/median`` over n≥2 finite terminal walls, else null
    (must use median — mean-for-median is the named row-24 mutation).
    """
    all_entries: list[Mapping[str, Any]] = []
    for key in ("dispatched", "deferred", "refused"):
        bucket = results.get(key) or []
        if isinstance(bucket, list):
            for entry in bucket:
                if isinstance(entry, dict):
                    all_entries.append(entry)

    per_lane: list[dict[str, Any]] = []
    terminal_walls: list[float] = []
    still_running_count = 0

    for entry in all_entries:
        outcome = _entry_outcome(entry)
        wall_raw = entry.get("wall_seconds")
        wall: float | None
        try:
            wall = float(wall_raw) if wall_raw is not None else None
        except (TypeError, ValueError):
            wall = None
        if wall is not None and not math.isfinite(wall):
            wall = None

        per_lane.append(
            {
                "lane_id": entry.get("lane_id"),
                "pass_id": entry.get("pass_id"),
                "wall_seconds": wall,
                "outcome": outcome,
            }
        )
        if outcome == "still_running":
            still_running_count += 1
            continue
        # Terminal-only population for makespan/straggler ([RES-14]).
        if wall is not None:
            terminal_walls.append(wall)

    makespan_seconds: float | None = max(terminal_walls) if terminal_walls else None
    wall_sum = sum(terminal_walls) if terminal_walls else 0.0
    if makespan_seconds is not None and wall_sum > 0:
        makespan_vs_sum: float | None = makespan_seconds / wall_sum
    else:
        makespan_vs_sum = None

    if len(terminal_walls) >= 2:
        med = statistics.median(terminal_walls)
        straggler_ratio: float | None = (max(terminal_walls) / med) if med > 0 else None
    else:
        straggler_ratio = None

    deferred = results.get("deferred") or []
    refused = results.get("refused") or []
    return {
        "wave_id": results.get("wave_id"),
        "requested_width": results.get("requested_width", results.get("wave_max_width")),
        "admitted_width": results.get("admitted_width"),
        "env_cap": results.get("env_cap"),
        "effective_cap": results.get("effective_cap"),
        "learned_cap": results.get("learned_cap"),
        "ready_frontier_width": results.get("ready_frontier_width"),
        "clique_lower_bound": results.get("clique_lower_bound"),
        "deferred_count": len(deferred) if isinstance(deferred, list) else 0,
        "refused_count": len(refused) if isinstance(refused, list) else 0,
        "still_running_count": still_running_count,
        "metrics_partial": still_running_count > 0,
        "per_lane": per_lane,
        "makespan_seconds": makespan_seconds,
        "makespan_vs_sum": makespan_vs_sum,
        "straggler_ratio": straggler_ratio,
    }


def build_wave_dag_render(
    manifests_by_ref: Mapping[str, Mapping[str, Any]],
    lane_specs: Sequence[LaneSpec],
    *,
    admitted_width: int,
) -> dict[str, Any]:
    """Combine loaded manifests for the read-only dispatch-time DAG report."""
    from workbay_orchestrator_mcp.orchestration.lane_dag_render import (  # noqa: PLC0415
        render_lane_dag,
    )

    lanes: dict[str, dict[str, Any]] = {}
    depends_on: dict[str, list[str]] = {}
    conflicts: set[tuple[str, str]] = set()
    for ref in sorted(manifests_by_ref):
        manifest = manifests_by_ref[ref]
        raw_lanes = manifest.get("lanes")
        if isinstance(raw_lanes, Mapping):
            for lane_id in sorted(raw_lanes):
                lane = raw_lanes[lane_id]
                if isinstance(lane_id, str) and isinstance(lane, Mapping) and lane_id not in lanes:
                    lanes[lane_id] = dict(lane)
        raw_depends = manifest.get("depends_on")
        if isinstance(raw_depends, Mapping):
            for lane_id, prereqs in raw_depends.items():
                if not isinstance(lane_id, str) or not isinstance(prereqs, list):
                    continue
                depends_on.setdefault(lane_id, [])
                depends_on[lane_id].extend(prereq for prereq in prereqs if isinstance(prereq, str) and prereq)
        raw_conflicts = manifest.get("conflict_edges")
        if isinstance(raw_conflicts, list):
            for edge in raw_conflicts:
                if isinstance(edge, (list, tuple)) and len(edge) == 2:
                    left, right = str(edge[0]), str(edge[1])
                    if left and right and left != right:
                        conflicts.add(tuple(sorted((left, right))))
    for spec in lane_specs:
        lane = lanes.get(spec.lane_id)
        if lane is not None and spec.tier:
            lane["tier"] = spec.tier
    combined = {
        "task_ref": ",".join(sorted(manifests_by_ref)),
        "lanes": {lane_id: lanes[lane_id] for lane_id in sorted(lanes)},
        "depends_on": {lane_id: sorted(set(prereqs)) for lane_id, prereqs in sorted(depends_on.items()) if prereqs},
        "conflict_edges": [list(edge) for edge in sorted(conflicts)],
    }
    return render_lane_dag(combined, admitted_width=admitted_width)


def _with_dag_render(
    result: dict[str, Any],
    manifests_by_ref: Mapping[str, Mapping[str, Any]],
    lane_specs: Sequence[LaneSpec],
    *,
    admitted_width: int,
) -> dict[str, Any]:
    """Attach the non-gating graph report, surfacing render failure in-band."""
    try:
        result["dag_render"] = build_wave_dag_render(
            manifests_by_ref,
            lane_specs,
            admitted_width=admitted_width,
        )
    except (TypeError, ValueError, RuntimeError) as exc:
        # The render is an inspectable report, never a second dispatch gate.
        # Keep the wave result and make dead/invalid instrumentation explicit.
        result["dag_render"] = {
            "ascii": f"DAG render unavailable: {type(exc).__name__}: {exc}",
            "json": None,
            "error": f"{type(exc).__name__}: {exc}",
        }
    return result


def _manifest_worktree_refusal(
    manifest: Mapping[str, Any],
    lane_id: str,
    *,
    timeout_seconds: float = 5.0,
) -> tuple[str, str] | None:
    """Validate a manifest lane's checkout before any worker can be admitted."""
    lanes = manifest.get("lanes")
    lane = lanes.get(lane_id) if isinstance(lanes, Mapping) else None
    raw_path = lane.get("worktree_path") if isinstance(lane, Mapping) else None
    path = Path(str(raw_path or "")).expanduser()
    if not str(raw_path or "").strip() or not path.is_dir():
        return (
            REASON_WORKTREE_MISSING,
            f"manifest worktree_path is not a directory for lane {lane_id!r}: {path}",
        )
    try:
        probe = subprocess.run(
            ["git", "-C", str(path), "rev-parse", "--git-dir"],
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout_seconds,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return (REASON_WORKTREE_NOT_GIT, f"manifest worktree git probe failed for lane {lane_id!r}: {exc}")
    if probe.returncode != 0:
        detail = probe.stderr.strip() or "git rev-parse --git-dir failed"
        return (
            REASON_WORKTREE_NOT_GIT,
            f"manifest worktree_path is not a git worktree for lane {lane_id!r}: {path} ({detail})",
        )
    return None


def _contract_transfer_covers(source: ContractRecord, carrier: ContractRecord, finding_id: str) -> bool:
    """Match the recorded transfer to these exact declarations and obligation."""
    obligation = {"kind": "finding", "id": finding_id}
    return any(
        edge["source"] == source.contract["identity"]
        and edge["source_contract_hash"] == source.contract_hash
        and edge["carrier"] == carrier.contract["identity"]
        and edge["authenticated"] is True
        and bool(edge["authority_id"])
        and bool(edge["evidence_ids"])
        and any(
            mapping["predecessor"] == obligation and mapping["carrier"] == obligation for mapping in edge["mappings"]
        )
        for edge in carrier.transfers
    )


def _completion_contract_refusals(
    specs: Sequence[LaneSpec],
    manifests: Mapping[str, dict[str, Any]],
    lane_owner: Mapping[str, str],
    primary_ref: str,
    reader: Callable[[str, str], ContractRecord],
) -> dict[str, tuple[str, str, dict[str, Any]]]:
    """Read latest declarations and check the entire wave before any submission."""
    refusals: dict[str, tuple[str, str, dict[str, Any]]] = {}
    records: dict[str, ContractRecord] = {}
    remedy = (
        "Record the contract with workbay_handoff_mcp.lane_completion_recording.record_contract, "
        "then project its ref with lane_manifest.project_completion_contract_ref."
    )
    for spec in specs:
        lane_id = spec.lane_id
        owner = lane_owner.get(lane_id, primary_ref)
        lane = manifests.get(owner, {}).get("lanes", {}).get(lane_id, {})
        ref = lane.get("completion_contract_ref")
        detail: dict[str, Any] = {"task_ref": owner, "manifest_ref": ref}
        if ref is None:
            refusals[lane_id] = (REASON_COMPLETION_CONTRACT_MISSING, f"Missing manifest contract ref. {remedy}", detail)
            continue
        try:
            record = reader(owner, lane_id)
        except ContractRefusal as exc:
            detail["refusal_code"] = exc.code.value
            reason = (
                REASON_COMPLETION_CONTRACT_MISSING
                if exc.code == RefusalCode.CONTRACT_ABSENT
                else REASON_COMPLETION_CONTRACT_MISMATCH
            )
            refusals[lane_id] = (reason, f"{exc}. {remedy}", detail)
            continue
        except Exception as exc:  # noqa: BLE001 — unavailable evidence must hold admission
            detail["exception_type"] = type(exc).__name__
            refusals[lane_id] = (REASON_COMPLETION_CONTRACT_UNREADABLE, f"{exc}. {remedy}", detail)
            continue
        latest_ref = {"revision": record.revision, "contract_hash": record.contract_hash}
        if ref != latest_ref:
            detail["latest_ref"] = latest_ref
            refusals[lane_id] = (
                REASON_COMPLETION_CONTRACT_MISMATCH,
                f"Manifest contract ref {ref!r} differs from latest DB ref {latest_ref!r}. {remedy}",
                detail,
            )
            continue
        records[lane_id] = record

    # DB writers prevent new overlaps within a task. Check DB IDs across the
    # full wave too, including historical declarations and multi-plan waves.
    assignments: dict[int, list[tuple[str, str]]] = {}
    for lane_id, record in records.items():
        for finding in record.assigned_findings:
            assignments.setdefault(finding["db_id"], []).append((lane_id, finding["finding_id"]))
    ambiguous: dict[str, dict[str, Any]] = {}
    for db_id, owners in assignments.items():
        for idx, (left, left_finding) in enumerate(owners):
            for right, right_finding in owners[idx + 1 :]:
                if left_finding == right_finding and (
                    _contract_transfer_covers(records[left], records[right], left_finding)
                    or _contract_transfer_covers(records[right], records[left], left_finding)
                ):
                    continue
                for lane_id, other in ((left, right), (right, left)):
                    info = ambiguous.setdefault(lane_id, {"finding_db_ids": set(), "conflicting_lane_ids": set()})
                    info["finding_db_ids"].add(db_id)
                    info["conflicting_lane_ids"].add(other)
    for lane_id, info in ambiguous.items():
        detail = {key: sorted(values) for key, values in info.items()}
        refusals[lane_id] = (
            REASON_COMPLETION_CONTRACT_AMBIGUOUS,
            f"Findings assigned to multiple wave lanes without a recorded transfer: {detail!r}. {remedy}",
            detail,
        )
    return refusals


def _production_admission_checks(
    specs: Sequence[LaneSpec],
    manifests: Mapping[str, dict[str, Any]],
    lane_owner: Mapping[str, str],
    primary_ref: str,
) -> tuple[dict[str, tuple[str, str, dict[str, Any]]], dict[str, dict[str, Any]]]:
    """DB outcome decides legacy status; a projection never grants authority.

    Canon v0.26.2: DATA-04, Expand→migrate→contract (Release It!, ch. 18;
    Continuous Delivery, ch. 12); AGT-21, Exit status is the outcome contract
    (The UNIX Programming Environment, ch. 5).
    """
    from workbay_handoff_mcp import lane_completion_production as production

    refusals: dict[str, tuple[str, str, dict[str, Any]]] = {}
    annotations: dict[str, dict[str, Any]] = {}
    for spec in specs:
        owner = lane_owner.get(spec.lane_id, primary_ref)
        lane = manifests.get(owner, {}).get("lanes", {}).get(spec.lane_id, {})
        ref = lane.get("production_admission_ref")
        detail: dict[str, Any] = {"task_ref": owner, "manifest_ref": ref}
        try:
            admission = production.get_lane_production_admission(task_ref=owner, lane_id=spec.lane_id)["data"]
        except production.ProductionRefusal as exc:
            code = exc.code.value
            detail["refusal_code"] = code
            if code == "admission_absent" and ref is None:
                annotations[spec.lane_id] = {"reason": "production_admission_absent", "detail": detail}
                continue
            if code in {"identity_mismatch", "contract_mismatch", "invalid_record"} and ref is None:
                annotations[spec.lane_id] = {"reason": "production_admission_unverifiable", "detail": detail}
                continue
            reason = "production_admission_missing" if code == "admission_absent" else "production_admission_mismatch"
            refusals[spec.lane_id] = (reason, str(exc), detail)
            continue
        except Exception as exc:  # noqa: BLE001 — unreadable evidence holds before claim
            detail["exception_type"] = type(exc).__name__
            refusals[spec.lane_id] = ("production_admission_unreadable", str(exc), detail)
            continue
        latest_ref = {"admission_id": admission["admission_id"], "binding": admission["binding"]}
        if "root_binding" in admission:
            latest_ref["root_binding"] = admission["root_binding"]
        if ref != latest_ref:
            detail["latest_ref"] = latest_ref
            refusals[spec.lane_id] = (
                "production_admission_mismatch",
                "Manifest admission differs from the DB root",
                detail,
            )
        else:
            annotations[spec.lane_id] = {
                "reason": "production_admission_verified",
                "admission_id": admission["admission_id"],
            }
    return refusals, annotations


def coordinate_wave(
    lane_specs: Sequence[LaneSpec | Mapping[str, Any]],
    *,
    task_ref: str | None = None,
    task_refs: Sequence[str] | None = None,
    workspace_root: Path,
    run_pass: Callable[..., Any],
    await_passes: Callable[..., Any] | None = None,
    wave_max_width: int | None = None,
    wait_seconds: float | None = None,
    state_dir: Path | None = None,
    active_probe: Callable[[str], bool] | None = None,
    before_submit: Callable[[Mapping[str, Any]], None] | None = None,
    require_lane_binding: bool = False,
    sleep: Callable[[float], None] | None = None,
    contract_reader: Callable[[str, str], ContractRecord] | None = None,
) -> dict[str, Any]:
    """Admit and submit a wave, joining only when ``wait_seconds`` is positive.

    Parameters
    ----------
    task_ref
        Single-plan wave (backward-compatible). Treated as a one-element ref set
        when *task_refs* is omitted.
    task_refs
        Multi-plan wave: ready frontiers and conflict graphs are resolved per
        plan then unioned. Lane readiness is gated against the plan that owns
        the lane. The wave is refused if a lane_id appears in more than one
        plan because LaneSpec does not carry a task_ref to disambiguate its owner.
    run_pass
        Callable matching ``_run_offload_pass_impl`` kwargs (must accept
        ``reserved_slot_idx`` for gated lanes).
    await_passes
        Optional join over pass_ids (``await_offload_passes``). An explicit
        ``wait_seconds<=0`` returns as soon as process-owned workers are
        submitted; ``None`` retains the internal blocking result mode used by
        legacy direct callers and tests.
    state_dir
        When set with *active_probe*, enables the conflict-gate filter (S2).
    active_probe
        ``Callable[[lane_id], bool]`` — True when a neighbour worker is live.
    before_submit
        Optional hook invoked with open-row meta *after* start-order is fixed
        and *before* pool submission (api writes ``dispatch_wave_open``).
    sleep
        ``Callable[[float], None]`` used to pace *between* pool submissions
        (default ``time.sleep``). Inject a no-op or recorder in tests; never
        sleeps before the first submit. Interval from
        ``dispatch_stagger_seconds()``; membership and pool concurrency are
        unchanged.
    contract_reader
        Latest handoff contract reader. The public API always supplies
        ``lane_completion_recording.load_contract``. ``None`` retains the
        internal legacy direct-call contract; it is not exposed by the API.
    """
    root = Path(workspace_root)
    # Read the operating cap exactly once for this wave. Keep the configured
    # env contract and persisted learned value separate in every payload.
    env_cap = env_wave_cap()
    operating_cap = effective_wave_cap()
    persisted_cap = learned_wave_cap.read_learned_cap() or SEED_WAVE_WIDTH
    refs = _normalize_task_refs(task_ref, task_refs)
    # Primary ref for single-plan call sites / join fallback; multi-ref waves
    # route run_pass and conflict claims via lane_owner.
    primary_ref = refs[0] if refs else (str(task_ref).strip() if task_ref else "")

    specs: list[LaneSpec] = []
    refused: list[dict[str, Any]] = []
    deferred: list[dict[str, Any]] = []
    dispatched: list[dict[str, Any]] = []

    for raw in lane_specs:
        try:
            if isinstance(raw, LaneSpec):
                spec = raw
            elif isinstance(raw, Mapping):
                normalized_raw = dict(raw)
                # Mapping path: require budgets explicitly (fail-closed, no silent defaults).
                if _lane_spec_mapping_is_invalid(normalized_raw):
                    raise LaneSpecError(describe_lane_spec_error(normalized_raw))
                # Refuse an explicit free-form cost_class that disagrees with the
                # backend-derived class (parity with LaneSpec.for_kind; row 18).
                _explicit_cc = raw.get("cost_class")
                if _explicit_cc is not None and str(_explicit_cc).strip() != cost_class_for_backend(
                    str(raw["backend"])
                ):
                    raise LaneSpecError(
                        f"cost_class {str(_explicit_cc)!r} disagrees with backend-derived "
                        f"{cost_class_for_backend(str(raw['backend']))!r} "
                        f"for backend {str(raw['backend'])!r}"
                    )
                spec = LaneSpec(
                    lane_id=str(normalized_raw["lane_id"]),
                    backend=str(normalized_raw["backend"]),
                    token_budget=normalized_raw["token_budget"],  # type: ignore[arg-type]
                    timeout_seconds=float(normalized_raw["timeout_seconds"]),  # type: ignore[arg-type]
                    model=str(normalized_raw.get("model") or ""),
                    effort=resolve_dispatch_effort(
                        str(normalized_raw["backend"]),
                        str(normalized_raw.get("model") or ""),
                        normalized_raw.get("effort"),
                    ),
                    speed=str(normalized_raw["speed"]) if normalized_raw.get("speed") else None,
                    brief=str(normalized_raw.get("brief") or ""),
                    lane_kind=derive_stock_lane_kind(lane_row=raw),
                    tier=str(normalized_raw["tier"]) if normalized_raw.get("tier") else None,
                )
            else:
                raise LaneSpecError(f"unsupported lane_spec type: {type(raw)!r}")
        except (LaneSpecError, TypeError, ValueError, KeyError) as exc:
            entry: dict[str, Any] = {
                "lane_id": str(
                    getattr(raw, "lane_id", None) or (raw.get("lane_id") if isinstance(raw, Mapping) else "") or ""
                ),
                "reason": getattr(exc, "reason", None) or REASON_LANE_SPEC_INVALID,
                "error": str(exc),
            }
            # ``detail`` carries the STRUCTURED clause list — information the
            # prose ``error`` does not expose to a machine consumer. It is
            # omitted (never duplicated) when there are no field-level clauses,
            # e.g. a cost_class disagreement ([OBS-04]/[API-05]).
            structured = lane_spec_refusal_clauses(raw) if isinstance(raw, Mapping) else []
            if structured:
                entry["detail"] = structured
            refused.append(entry)
            continue
        if not _is_remote_wave_member(spec):
            refused.append(
                {
                    "lane_id": spec.lane_id,
                    "backend": spec.backend,
                    "cost_class": spec.cost_class,
                    "reason": REASON_NOT_REMOTE_WAVE,
                    "error": (
                        f"dispatch_wave routes only COST_REMOTE/grok-remote; "
                        f"lane {spec.lane_id!r} cost_class={spec.cost_class!r} "
                        f"(daemon owns non-remote twins)"
                    ),
                }
            )
            continue
        # Cap gate LAST, on a wave member whose backend is architecturally
        # admissible. Ordering it ahead of the cost-class gate would mask a
        # structural refusal ("this backend can never join a wave") with a
        # numeric one ("1200 exceeds cap 900") derived from a cap the backend
        # never declared.
        spec_raw: dict[str, object] = {
            "lane_id": spec.lane_id,
            "backend": spec.backend,
            "token_budget": spec.token_budget,
            "timeout_seconds": spec.timeout_seconds,
        }
        cap_clauses = lane_spec_refusal_clauses(spec_raw, enforce_cap=True)
        if cap_clauses:
            refused.append(
                {
                    "lane_id": spec.lane_id,
                    "backend": spec.backend,
                    "cost_class": spec.cost_class,
                    "reason": REASON_LANE_SPEC_INVALID,
                    "timeout_cap": lane_spec_timeout_cap(spec.backend),
                    "error": describe_lane_spec_error(spec_raw, enforce_cap=True),
                    "detail": cap_clauses,
                }
            )
            continue
        specs.append(spec)

    # The pass id key is completed after manifest ownership is known.
    pass_ids: dict[tuple[str, str], str] = {}
    refs_key = _wave_refs_key(refs) if refs else (primary_ref or "empty")
    wave_id = f"wave-{refs_key}-empty"

    if not specs:
        return _with_dag_render(
            {
                "ok": True,
                "wave_id": wave_id,
                "dispatched": dispatched,
                "deferred": deferred,
                "refused": refused,
                "wave_max_width": 0,
                "env_cap": env_cap,
                "effective_cap": operating_cap,
                "learned_cap": persisted_cap,
            },
            {},
            (),
            admitted_width=0,
        )

    # Load every manifest in the ref set: lane ownership, depends_on, conflicts.
    depends_on: dict[str, list[str]] = {}
    conflict_graph: dict[str, set[str]] = {}
    lane_owner: dict[str, str] = {}
    owners_by_lane: dict[str, set[str]] = {}
    manifests_by_ref: dict[str, dict[str, Any]] = {}
    manifest_errors: dict[str, str] = {}
    try_claim: Any = None
    release_claim: Any = None
    try:
        from workbay_orchestrator_mcp.orchestration.conflict_gate import (  # noqa: PLC0415
            release_claim as _release_claim,
        )
        from workbay_orchestrator_mcp.orchestration.conflict_gate import (
            try_claim as _try_claim,
        )
        from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
            load_manifest,
        )

        try_claim = _try_claim
        release_claim = _release_claim
        for ref in refs:
            try:
                manifest = load_manifest(ref, orchestrator_root=str(root))
            except (FileNotFoundError, OSError, RuntimeError, ValueError, TypeError):
                # load_manifest already failed (collision, missing file, …).
                # Peek unvalidated `lanes` keys so quarantined plans still own
                # their ids; compute_wave_ready_ids records the typed error.
                for key in _peek_unvalidated_lane_ids(ref, root):
                    owners_by_lane.setdefault(key, set()).add(ref)
                    if key not in lane_owner:
                        lane_owner[key] = ref
                continue
            if not isinstance(manifest, dict):
                continue
            manifests_by_ref[ref] = manifest
            lanes = manifest.get("lanes")
            if isinstance(lanes, Mapping):
                for lid in lanes:
                    key = str(lid)
                    if key:
                        owners_by_lane.setdefault(key, set()).add(ref)
                    # Keep a provisional owner for legacy graph helpers. Any
                    # spec with multiple owners is refused before it can run.
                    if key and key not in lane_owner:
                        lane_owner[key] = ref
            raw_deps = manifest.get("depends_on")
            if isinstance(raw_deps, dict):
                for dep_key, prereqs in raw_deps.items():
                    dk = str(dep_key)
                    # First-wins on depends_on entries for duplicate lane ids.
                    if dk and dk not in depends_on and isinstance(prereqs, list):
                        depends_on[dk] = list(prereqs)
        if manifests_by_ref:
            conflict_graph = _union_conflict_graph(manifests_by_ref, lane_owner)
        elif len(refs) == 1:
            # Single-ref load failed above; leave empty graph (fail open on order).
            pass
    except (ImportError, OSError, RuntimeError, ValueError, TypeError):
        # Fail open on order/graph load: membership unchanged; with empty
        # depends_on, dispatch_order falls to its lane_id-lexical order.
        try:
            from workbay_orchestrator_mcp.orchestration.conflict_gate import (  # noqa: PLC0415
                release_claim as _release_claim,
            )
            from workbay_orchestrator_mcp.orchestration.conflict_gate import (
                try_claim as _try_claim,
            )

            try_claim = _try_claim
            release_claim = _release_claim
        except ImportError:  # pragma: no cover
            release_claim = None
            try_claim = None

    # LaneSpec has no task_ref field, so a repeated lane_id cannot be bound to
    # one plan by the caller. Refuse the wave before readiness, ordering, or
    # pass-state creation can collapse the identity to its first owner.
    duplicate_plan_refs = {
        lane_id: [ref for ref in refs if ref in owner_refs]
        for lane_id, owner_refs in owners_by_lane.items()
        if len(owner_refs) > 1
    }
    duplicate_specs = {spec.lane_id for spec in specs if spec.lane_id in duplicate_plan_refs}
    duplicate_errors: list[str] = []
    for lane_id in sorted(duplicate_specs):
        task_refs_for_lane = duplicate_plan_refs[lane_id]
        duplicate_error = (
            f"lane {lane_id!r} appears in multiple task refs ({', '.join(task_refs_for_lane)}); "
            "lane specs do not identify an owning task_ref"
        )
        duplicate_errors.append(duplicate_error)
        refused.append(
            {
                "lane_id": lane_id,
                "task_refs": task_refs_for_lane,
                "status": "refused",
                "reason": REASON_DUPLICATE_LANE_ID_ACROSS_PLANS,
                "error": duplicate_error,
            }
        )
    if duplicate_specs:
        wave_refusal_error = "wave refused before dispatch: " + "; ".join(duplicate_errors)
        refused.extend(
            {
                "lane_id": spec.lane_id,
                "status": "refused",
                "reason": REASON_DUPLICATE_LANE_ID_ACROSS_PLANS,
                "error": wave_refusal_error,
            }
            for spec in specs
            if spec.lane_id not in duplicate_specs
        )
        return _with_dag_render(
            {
                "ok": True,
                "wave_id": wave_id,
                "dispatched": dispatched,
                "deferred": deferred,
                "refused": refused,
                "wave_max_width": 0,
                "env_cap": env_cap,
                "effective_cap": operating_cap,
                "learned_cap": persisted_cap,
            },
            manifests_by_ref,
            (),
            admitted_width=0,
        )

    # Mint pass state by the composite identity. Duplicate owners have already
    # been refused because the external LaneSpec contract cannot disambiguate.
    for spec in specs:
        task_ref_for_spec = lane_owner.get(spec.lane_id, primary_ref)
        pass_ids[(task_ref_for_spec, spec.lane_id)] = str(uuid.uuid4())

    invocation_tokens = {pid: uuid.uuid4().hex for pid in pass_ids.values()}

    def _pass_id_for(spec: LaneSpec) -> str:
        task_ref_for_spec = lane_owner.get(spec.lane_id, primary_ref)
        return pass_ids[(task_ref_for_spec, spec.lane_id)]

    first_pass_prefix = ""
    if pass_ids:
        first = next(iter(pass_ids.values()))
        first_pass_prefix = first.split("-")[0] if first else first[:8]
    wave_id = f"wave-{refs_key}-{first_pass_prefix or 'empty'}"

    if not specs:
        return _with_dag_render(
            {
                "ok": True,
                "wave_id": wave_id,
                "dispatched": dispatched,
                "deferred": deferred,
                "refused": refused,
                "wave_max_width": 0,
                "env_cap": env_cap,
                "effective_cap": operating_cap,
                "learned_cap": persisted_cap,
            },
            manifests_by_ref,
            (),
            admitted_width=0,
        )

    # GRPH-05: only submit ready ∩ wave. Readiness is per owning plan so a lane
    # never dispatches merely because another plan's frontier shares its id.
    # A quarantined manifest is a load fault, not an unready frontier: record
    # the exception so the deferral loop can emit REASON_MANIFEST_INVALID.
    ready_by_ref: dict[str, set[str]] = {
        ref: compute_wave_ready_ids(task_ref=ref, root=root, errors=manifest_errors) for ref in refs
    }
    ready_specs: list[LaneSpec] = []
    ownership_ready_ids: set[str] = set()
    for s in specs:
        owner = lane_owner.get(s.lane_id)
        # Fallback: single-ref waves historically admitted lanes even when the
        # manifest load path was partial; multi-ref requires an owning plan.
        if owner is None and len(refs) == 1:
            owner = refs[0]
        plan_ready = ready_by_ref.get(owner or "", set())
        load_error = manifest_errors.get(owner or "")
        manifest = manifests_by_ref.get(owner or "")
        manifest_lanes = manifest.get("lanes") if isinstance(manifest, Mapping) else None
        if owner is not None and load_error:
            deferred.append(
                {
                    "lane_id": s.lane_id,
                    "pass_id": _pass_id_for(s),
                    "status": "deferred",
                    "reason": REASON_MANIFEST_INVALID,
                    "error": f"manifest for {owner} failed to load: {load_error}",
                }
            )
        elif owner is None and manifest_errors:
            failed_refs = [ref for ref in refs if ref in manifest_errors]
            cited = ", ".join(failed_refs) if failed_refs else ", ".join(manifest_errors)
            sample_ref = failed_refs[0] if failed_refs else next(iter(manifest_errors))
            deferred.append(
                {
                    "lane_id": s.lane_id,
                    "pass_id": _pass_id_for(s),
                    "status": "deferred",
                    "reason": REASON_MANIFEST_INVALID,
                    "error": f"manifest for {cited} failed to load: {manifest_errors[sample_ref]}",
                }
            )
        elif (
            state_dir is not None
            and manifest is not None
            and isinstance(manifest_lanes, Mapping)
            and s.lane_id in manifest_lanes
            and (worktree_refusal := _manifest_worktree_refusal(manifest, s.lane_id)) is not None
        ):
            refusal_reason, refusal_error = worktree_refusal
            refused.append(
                {
                    "lane_id": s.lane_id,
                    "pass_id": _pass_id_for(s),
                    "status": "refused",
                    "reason": refusal_reason,
                    "error": refusal_error,
                }
            )
        elif owner is not None and s.lane_id in plan_ready:
            ready_specs.append(s)
            ownership_ready_ids.add(s.lane_id)
        elif owner is not None and manifest is None:
            deferred.append(
                {
                    "lane_id": s.lane_id,
                    "pass_id": _pass_id_for(s),
                    "status": "deferred",
                    "reason": REASON_NOT_READY,
                    "error": "lane_manifest_missing: run materialize_offload_manifest",
                }
            )
        else:
            deferred.append(
                {
                    "lane_id": s.lane_id,
                    "pass_id": _pass_id_for(s),
                    "status": "deferred",
                    "reason": REASON_NOT_READY,
                    "error": (
                        f"lane {s.lane_id!r} is not in the ready frontier (unsatisfied depends_on or already completed)"
                    ),
                }
            )
    production_annotations: dict[str, dict[str, Any]] = {}
    if contract_reader is not None:
        production_refusals, production_annotations = _production_admission_checks(
            ready_specs, manifests_by_ref, lane_owner, primary_ref
        )
        contract_refusals = _completion_contract_refusals(
            ready_specs, manifests_by_ref, lane_owner, primary_ref, contract_reader
        )
        # Existing contract checks retain their refusal precedence.
        contract_refusals = {**production_refusals, **contract_refusals}
        admitted_specs: list[LaneSpec] = []
        for spec in ready_specs:
            if spec.lane_id in contract_refusals:
                reason, error, detail = contract_refusals[spec.lane_id]
                refused.append(
                    {
                        "lane_id": spec.lane_id,
                        "pass_id": _pass_id_for(spec),
                        "status": "refused",
                        "reason": reason,
                        "error": error,
                        "detail": detail,
                    }
                )
                ownership_ready_ids.discard(spec.lane_id)
            else:
                admitted_specs.append(spec)
        ready_specs = admitted_specs
    specs = ready_specs
    ready_frontier_width = len(specs)
    # Rank against the complete union graph before projecting to this ready
    # frontier. Blocked descendants still contribute to critical-path scores
    # ([GRPH-31]); readiness remains the independent membership authority.
    if specs:
        graph_ids = list(lane_owner)
        graph_id_set = set(graph_ids)
        graph_ids.extend(s.lane_id for s in specs if s.lane_id not in graph_id_set)
        ordered_ids = dispatch_order(graph_ids, depends_on)
        by_id = {s.lane_id: s for s in specs}
        specs = [by_id[lid] for lid in ordered_ids if lid in by_id]

    wave_lane_ids = [s.lane_id for s in specs]
    clique_lower_bound = _clique_lower_bound_for_lanes(conflict_graph, wave_lane_ids)

    if not specs:
        return _with_dag_render(
            {
                "ok": True,
                "wave_id": wave_id,
                "dispatched": dispatched,
                "deferred": deferred,
                "refused": refused,
                "wave_max_width": 0,
                "requested_width": 0,
                "admitted_width": 0,
                "env_cap": env_cap,
                "effective_cap": operating_cap,
                "learned_cap": persisted_cap,
                "ready_frontier_width": ready_frontier_width,
                "manifest_errors": dict(manifest_errors),
                "clique_lower_bound": clique_lower_bound,
            },
            manifests_by_ref,
            (),
            admitted_width=0,
        )

    width = resolve_wave_max_width(
        task_ref=task_ref,
        task_refs=refs if refs else task_refs,
        root=root,
        wave_lane_ids=wave_lane_ids,
        wave_max_width=wave_max_width,
        ready_ids=ownership_ready_ids,
        effective_cap=operating_cap,
    )
    # Semaphore concurrency = filtered (ready) set size, clamped by env/explicit.
    width = min(width, len(specs))
    requested_width = width
    if width == 0:
        # Fail closed — never construct threading.Semaphore(0) (row 19).
        for s in specs:
            deferred.append(
                {
                    "lane_id": s.lane_id,
                    "pass_id": _pass_id_for(s),
                    "reason": REASON_WAVE_WIDTH_ZERO,
                    "error": "wave_max_width is 0 (empty ready frontier or env_cap=0)",
                }
            )
        return _with_dag_render(
            {
                "ok": True,
                "wave_id": wave_id,
                "dispatched": dispatched,
                "deferred": deferred,
                "refused": refused,
                "wave_max_width": 0,
                "requested_width": 0,
                "admitted_width": 0,
                "env_cap": env_cap,
                "effective_cap": operating_cap,
                "learned_cap": persisted_cap,
                "ready_frontier_width": ready_frontier_width,
                "manifest_errors": dict(manifest_errors),
                "clique_lower_bound": clique_lower_bound,
            },
            manifests_by_ref,
            specs,
            admitted_width=0,
        )

    # Multi-plan union can surface a ready supply far above the VM lane cap.
    # Cap *membership* (not only concurrency) so a single unioned wave does not
    # drain the whole frontier under a tiny env cap. Single-ref waves keep the
    # established serial-batch behaviour (M1: excess ready still run under the
    # semaphore).
    if len(refs) > 1 and len(specs) > width:
        overflow = specs[width:]
        specs = specs[:width]
        wave_lane_ids = [s.lane_id for s in specs]
        for s in overflow:
            deferred.append(
                {
                    "lane_id": s.lane_id,
                    "pass_id": _pass_id_for(s),
                    "status": "deferred",
                    "reason": "wave_membership_capped",
                    "error": (
                        f"lane {s.lane_id!r} deferred: multi-plan wave membership capped at wave_max_width={width}"
                    ),
                }
            )

    admit_lock = threading.Lock()
    # Serialise try_claim so two concurrent workers cannot both believe they
    # won a conflict race before either holds the flock. Claims remain held for
    # the full run_pass lifetime, including beyond a caller-side timeout.
    claim_lock = threading.Lock()
    pool_sem = threading.Semaphore(width)
    gate_enabled = (
        state_dir is not None and active_probe is not None and try_claim is not None and release_claim is not None
    )
    resolved_state_dir = Path(state_dir) if state_dir is not None else None
    # Default probe is never-active when only state_dir is set (defensive).
    probe_fn: Callable[[str], bool] = active_probe if active_probe is not None else (lambda _lid: False)

    _batches = math.ceil(len(specs) / max(1, width))
    deadline_seconds = _batches * max((float(s.timeout_seconds) for s in specs), default=0.0) + WAVE_JOIN_SLACK_SECONDS
    terminalized_pass_ids: set[str] = set()
    terminalize_lock = threading.Lock()

    def _entry_for_result(spec: LaneSpec, pass_id: str, result: Any, wall_seconds: float) -> dict[str, Any]:
        if not isinstance(result, dict) or not result:
            return {
                "lane_id": spec.lane_id,
                "pass_id": pass_id,
                "status": "refused",
                "reason": REASON_EMPTY_RESULT,
                "error": "empty_result from run_offload_pass",
                "result": result,
                "wall_seconds": wall_seconds,
                "outcome": REASON_EMPTY_RESULT,
            }
        outcome = str(result.get("outcome") or "")
        ok = bool(result.get("ok", True))
        error_kind = str(result.get("error_kind") or outcome or "")
        if error_kind in ("admission_deferred", "admission_refused") or outcome in (
            "admission_deferred",
            "admission_refused",
        ):
            return {
                "lane_id": spec.lane_id,
                "pass_id": pass_id,
                "status": "deferred",
                "reason": error_kind or outcome,
                "result": result,
                "wall_seconds": wall_seconds,
                "outcome": error_kind or outcome,
            }
        if not ok and outcome != "still_running":
            # Any ok:False that is not an in-progress marker is a refusal.
            return {
                "lane_id": spec.lane_id,
                "pass_id": pass_id,
                "status": "refused",
                "reason": outcome or error_kind or "error",
                "result": result,
                "wall_seconds": wall_seconds,
                "outcome": outcome or error_kind or "error",
            }
        return {
            "lane_id": spec.lane_id,
            "pass_id": pass_id,
            "status": "dispatched",
            "result": result,
            "wall_seconds": wall_seconds,
            "outcome": outcome or "dispatched",
        }

    def _run_one(spec: LaneSpec) -> dict[str, Any]:
        pass_id = _pass_id_for(spec)
        cost = spec.cost_class
        reserved_idx: int | None = None
        slot_fd: int | None = None
        claim_fd: int | None = None
        stock_decision: AdmissionDecision | None = None
        resources_transferred = False
        acquired = pool_sem.acquire(timeout=deadline_seconds)
        if not acquired:
            return {
                "lane_id": spec.lane_id,
                "pass_id": pass_id,
                "status": "refused",
                "reason": REASON_WORKER_TIMEOUT,
                "error": "semaphore acquire timed out",
            }

        release_lock = threading.Lock()
        resources_released = False

        def _release_resources() -> None:
            nonlocal claim_fd, slot_fd, reserved_idx, stock_decision, acquired, resources_released
            with release_lock:
                if resources_released:
                    return
                resources_released = True
                held_claim_fd = claim_fd
                held_slot_fd = slot_fd
                held_slot_idx = reserved_idx
                held_stock_decision = stock_decision
                release_pool = acquired
                claim_fd = None
                slot_fd = None
                reserved_idx = None
                stock_decision = None
                acquired = False
            # Release order: claim -> heavy -> stock -> pool semaphore ([RES-20]).
            try:
                if held_claim_fd is not None and release_claim is not None:
                    try:
                        release_claim(spec.lane_id, held_claim_fd)
                    except OSError:
                        pass
            finally:
                try:
                    if held_slot_fd is not None and held_slot_idx is not None:
                        _release_heavy_slot(held_slot_idx, held_slot_fd)
                finally:
                    try:
                        if held_stock_decision is not None:
                            held_stock_decision.release_stock_claim()
                    finally:
                        if release_pool:
                            pool_sem.release()

        lane_task_ref = lane_owner.get(spec.lane_id, primary_ref)
        try:
            # Pinned acquire order: pool_sem -> try_claim -> heavy slot -> run_pass.
            # Conflict refuse must NOT burn an admission decision or heavy slot.
            if gate_enabled and resolved_state_dir is not None:
                neighbours = conflict_graph.get(spec.lane_id, set())
                # The shared flock remains held for the actual runner lifetime.
                with claim_lock:
                    claim_fd = try_claim(  # type: ignore[misc]
                        lane_task_ref,
                        spec.lane_id,
                        neighbours,
                        probe_fn,
                        resolved_state_dir,
                        neighbour_owner=lane_owner,
                    )
                    if claim_fd is None:
                        return {
                            "lane_id": spec.lane_id,
                            "pass_id": pass_id,
                            "status": "deferred",
                            "reason": REASON_CONFLICT_ACTIVE,
                            "outcome": REASON_CONFLICT_ACTIVE,
                            "error": f"lane {spec.lane_id!r} deferred: conflict neighbour active",
                        }

            if cost == COST_REMOTE:
                # Off-box workers still consume worktree stock.
                with admit_lock:
                    stock_decision = resolve_live_admission(root, cost, lane_kind=spec.lane_kind)
                    if stock_decision.decision != "allow":
                        reason = (
                            REASON_ADMISSION_REFUSED
                            if stock_decision.decision == "refuse"
                            else REASON_ADMISSION_DEFERRED
                        )
                        return {
                            "lane_id": spec.lane_id,
                            "pass_id": pass_id,
                            "status": "deferred",
                            "reason": reason,
                            "error": format_admission_gate_error(stock_decision),
                            "admission": stock_decision.to_dict(),
                        }
            elif cost in _GATED_COST_CLASSES:
                with admit_lock:
                    stock_decision = resolve_live_admission(root, cost, lane_kind=spec.lane_kind)
                    if stock_decision.decision != "allow":
                        reason = (
                            REASON_ADMISSION_REFUSED
                            if stock_decision.decision == "refuse"
                            else REASON_ADMISSION_DEFERRED
                        )
                        return {
                            "lane_id": spec.lane_id,
                            "pass_id": pass_id,
                            "status": "deferred",
                            "reason": reason,
                            "error": format_admission_gate_error(stock_decision),
                            "admission": stock_decision.to_dict(),
                        }
                    claimed = acquire_heavy_slot(locks_root(root), stock_decision.derived_width)
                    if claimed is None:
                        return {
                            "lane_id": spec.lane_id,
                            "pass_id": pass_id,
                            "status": "deferred",
                            "reason": REASON_SLOT_UNAVAILABLE,
                            "error": "heavy slot unavailable after admission allow",
                        }
                    reserved_idx, slot_fd = claimed
            else:
                return {
                    "lane_id": spec.lane_id,
                    "pass_id": pass_id,
                    "status": "refused",
                    "reason": REASON_NOT_REMOTE_WAVE,
                    "error": f"unsupported cost_class for wave: {cost}",
                }

            t0 = time.monotonic()

            def _invoke_run_pass() -> Any:
                return run_pass(
                    lane_id=spec.lane_id,
                    task_ref=lane_task_ref,
                    backend=spec.backend,
                    model=spec.model or None,
                    reasoning_effort=spec.effort,
                    speed=spec.speed,
                    token_budget=spec.token_budget,
                    timeout_seconds=spec.timeout_seconds,
                    pass_id=pass_id,
                    reserved_slot_idx=reserved_idx,
                    reserved_admission=stock_decision,
                )

            # The executor worker can return at the deadline, but this daemon
            # owns all claims until run_pass itself returns or raises.
            run_context = contextvars.copy_context()
            runner_done = threading.Event()
            runner_lock = threading.Lock()
            runner_result: list[Any] = []
            runner_error: list[BaseException] = []
            runner_owns_resources = False

            def _run_pass_runner() -> None:
                nonlocal runner_owns_resources
                try:
                    if state_dir is None:
                        runner_result.append(run_context.run(_invoke_run_pass))
                    else:
                        # Own the invocation until run_pass returns, not merely until engine done.
                        with pass_invocation_lease(Path(state_dir), pass_id):
                            from .offload_pass import read_pass_state

                            current = read_pass_state(Path(state_dir), pass_id)
                            if (
                                not current
                                or current.get("invocation_token") != invocation_tokens[pass_id]
                                or current.get("status") != "submitted"
                            ):
                                raise RuntimeError("wave_invocation_lost")
                            runner_result.append(run_context.run(_invoke_run_pass))
                except BaseException as exc:  # noqa: BLE001 — mirror bounded_call semantics
                    runner_error.append(exc)
                finally:
                    runner_done.set()
                    with runner_lock:
                        finalize_late = runner_owns_resources
                    if finalize_late:
                        try:
                            late_wall_seconds = time.monotonic() - t0
                            if runner_error:
                                late_entry = {
                                    "lane_id": spec.lane_id,
                                    "pass_id": pass_id,
                                    "status": "refused",
                                    "reason": "run_pass_error",
                                    "error": str(runner_error[0]),
                                    "wall_seconds": late_wall_seconds,
                                    "outcome": "run_pass_error",
                                }
                            else:
                                late_entry = _entry_for_result(spec, pass_id, runner_result[0], late_wall_seconds)
                            _terminalize_once(late_entry)
                        except Exception:  # noqa: BLE001 — cleanup still follows runner completion
                            pass
                        finally:
                            _release_resources()

            runner = threading.Thread(target=_run_pass_runner, name=f"wave-run-pass-{spec.lane_id}", daemon=True)
            runner.start()
            if not runner_done.wait(timeout=spec.timeout_seconds):
                with runner_lock:
                    if runner_done.is_set():
                        completed = True
                    else:
                        runner_owns_resources = True
                        resources_transferred = True
                        completed = False
                if not completed:
                    wall_seconds = time.monotonic() - t0
                    return {
                        "lane_id": spec.lane_id,
                        "pass_id": pass_id,
                        "status": "submitted",
                        "reason": REASON_WORKER_TIMEOUT,
                        "error": f"run_pass exceeded its {spec.timeout_seconds}s caller deadline; execution continues",
                        "result": {
                            "ok": False,
                            "outcome": "still_running",
                            "pass_id": pass_id,
                            "lane_id": spec.lane_id,
                            "deadline_exceeded": True,
                        },
                        "wall_seconds": wall_seconds,
                        "outcome": "still_running",
                        "pending": True,
                    }

            wall_seconds = time.monotonic() - t0
            if runner_error:
                return {
                    "lane_id": spec.lane_id,
                    "pass_id": pass_id,
                    "status": "refused",
                    "reason": "run_pass_error",
                    "error": str(runner_error[0]),
                    "wall_seconds": wall_seconds,
                    "outcome": "run_pass_error",
                }
            return _entry_for_result(spec, pass_id, runner_result[0], wall_seconds)
        finally:
            if not resources_transferred:
                _release_resources()

    # Open-row audit hook BEFORE submission (api owns the write; not swallowed).
    if before_submit is not None:
        from datetime import datetime, timezone  # noqa: PLC0415

        before_submit(
            {
                "wave_id": wave_id,
                "members": [s.lane_id for s in specs],
                "requested_width": requested_width,
                "started_at": datetime.now(tz=timezone.utc).isoformat(),
            }
        )

    def _write_background_state(pass_id: str, payload: dict[str, Any]) -> bool:
        if state_dir is None:
            return not require_lane_binding
        from workbay_orchestrator_mcp.orchestration.offload_pass import (  # noqa: PLC0415
            write_pass_state,
        )

        token = invocation_tokens[pass_id]
        if payload["status"] == "submitted":
            if not write_pass_state(
                Path(state_dir),
                pass_id,
                payload,
                invocation_token=token,
                wave_submission=True,
                require_lane_binding=require_lane_binding,
            ):
                refused.append(
                    {
                        **payload,
                        "pass_id": pass_id,
                        "status": "refused",
                        "reason": "wave_acceptance_unavailable",
                        "error": "No fresh pass identity or authoritative lane binding. Retry with a new wave.",
                    }
                )
                return False
        else:
            write_pass_state(Path(state_dir), pass_id, payload, expected_invocation_token=token)
        return True

    def _terminalize_background_entry(entry: dict[str, Any]) -> None:
        """Persist a pass result once its actual run_pass invocation has ended."""
        if state_dir is None:
            return
        from workbay_protocol.lifecycle_coordination import (  # noqa: PLC0415
            LifecycleLeaseTimeout,
            LifecycleOwnershipError,
        )

        from workbay_orchestrator_mcp.orchestration.offload_pass import (  # noqa: PLC0415
            read_pass_state,
        )

        pass_id = str(entry.get("pass_id") or "")
        if not pass_id:
            return
        with contextlib.ExitStack() as ownership:
            try:
                ownership.enter_context(pass_invocation_lease(Path(state_dir), pass_id))
            except (LifecycleLeaseTimeout, LifecycleOwnershipError):
                logger.warning("wave terminalization of %s proceeds without the invocation lease", pass_id)
            current = read_pass_state(Path(state_dir), pass_id)
            if (
                not current
                or current.get("status") == "done"
                or current.get("invocation_token") != invocation_tokens[pass_id]
            ):
                return
            _publish_background_terminal(entry, pass_id)

    def _publish_background_terminal(entry: dict[str, Any], pass_id: str) -> None:
        nested = entry.get("result")
        if isinstance(nested, dict) and nested:
            terminal = dict(nested)
        else:
            lane_id = str(entry.get("lane_id") or "")
            terminal = {
                "outcome": str(entry.get("outcome") or entry.get("reason") or "error"),
                "pass_id": pass_id,
                "task_ref": lane_owner.get(lane_id, primary_ref),
                "lane_id": lane_id,
                "commit_landed": False,
                "failed_stage": None,
                "findings": [],
            }
            if entry.get("error"):
                terminal["error"] = entry["error"]
        _write_background_state(
            pass_id,
            {
                "status": "done",
                "task_ref": lane_owner.get(str(entry.get("lane_id") or ""), primary_ref),
                "lane_id": entry.get("lane_id"),
                "result": terminal,
            },
        )

    def _terminalize_once(entry: dict[str, Any]) -> None:
        pass_id = str(entry.get("pass_id") or "")
        if not pass_id:
            return
        with terminalize_lock:
            if pass_id in terminalized_pass_ids:
                return
            _terminalize_background_entry(entry)
            terminalized_pass_ids.add(pass_id)

    def _run_background(spec: LaneSpec) -> dict[str, Any]:
        """Run one submitted member and terminalize any pre-engine refusal."""
        try:
            entry = _run_one(spec)
        except Exception as exc:  # noqa: BLE001 — never strand submitted state
            entry = {
                "lane_id": spec.lane_id,
                "pass_id": _pass_id_for(spec),
                "status": "refused",
                "reason": "worker_exception",
                "outcome": "worker_exception",
                "error": str(exc),
            }
        if entry.get("pending"):
            return entry
        _terminalize_once(entry)
        return entry

    def _terminalize_capacity_wait_error(spec: LaneSpec, exc: Exception) -> None:
        entry = {
            "lane_id": spec.lane_id,
            "pass_id": _pass_id_for(spec),
            "status": "refused",
            "reason": "worker_exception",
            "outcome": "worker_exception",
            "error": str(exc),
        }
        try:
            _terminalize_once(entry)
        except Exception:  # noqa: BLE001 — background waiter cannot report to the caller
            logger.warning("failed to terminalize probe-capacity wait failure", exc_info=True)

    def _wait_for_capacity_then_submit(spec: LaneSpec, dispatch_context: contextvars.Context) -> None:
        """Wait away from shared workers, then queue the actual lane pass."""
        try:
            _wait_for_probe_capacity_before_submit(spec, root)
        except Exception as exc:  # noqa: BLE001 — never strand submitted state
            _terminalize_capacity_wait_error(spec, exc)
            return

        try:
            _BACKGROUND_WAVE_EXECUTOR.submit(dispatch_context.run, _run_background, spec)
        except RuntimeError as exc:
            pass_id = _pass_id_for(spec)
            terminal = {
                "outcome": "run_pass_error",
                "pass_id": pass_id,
                "task_ref": lane_owner.get(spec.lane_id, primary_ref),
                "lane_id": spec.lane_id,
                "commit_landed": False,
                "failed_stage": None,
                "findings": [],
                "error": str(exc),
            }
            _terminalize_once(
                {
                    "lane_id": spec.lane_id,
                    "pass_id": pass_id,
                    "status": "refused",
                    "outcome": "run_pass_error",
                    "result": terminal,
                }
            )

    def _collect_future(fut: Any, spec: LaneSpec) -> dict[str, Any]:
        try:
            entry = fut.result()
        except Exception as exc:  # noqa: BLE001
            entry = {
                "lane_id": spec.lane_id,
                "pass_id": _pass_id_for(spec),
                "status": "refused",
                "reason": "worker_exception",
                "outcome": "worker_exception",
                "error": str(exc),
            }
        if not entry.get("pending"):
            _terminalize_once(entry)
        return entry

    def _future_completed(fut: Any, spec: LaneSpec) -> None:
        """Terminalize futures that finish after the coordinator has returned."""
        try:
            entry = _collect_future(fut, spec)
        except BaseException as exc:  # noqa: BLE001 — a callback must not escape
            entry = {
                "lane_id": spec.lane_id,
                "pass_id": _pass_id_for(spec),
                "status": "refused",
                "reason": "worker_exception",
                "outcome": "worker_exception",
                "error": str(exc),
            }
        if not entry.get("pending"):
            try:
                _terminalize_once(entry)
            except Exception:  # noqa: BLE001 — futures callbacks cannot report to the caller
                logger.warning("failed to terminalize completed wave future", exc_info=True)

    # Submit all remote members under the wave semaphore bound, in priority
    # start order (membership unchanged — all ready specs still join).
    # Manual pool (not `with`) so context-manager __exit__ shutdown(wait=True)
    # cannot re-hang the coordinator past the batch-aware join deadline.
    # Pace *between* submits (never before the first) so sandbox materialization
    # does not thundering-herd; pool still runs lanes concurrently.
    results: list[dict[str, Any]] = []
    zero_wait = wait_seconds is not None and wait_seconds <= 0
    # A bounded live-preflight wait must not hold up unrelated lanes later in
    # priority order. Preserve order within each group, submitting lanes whose
    # AgentSpec does not need live preflight before capacity-gated lanes.
    submit_specs = [s for s in specs if not _requires_live_sandbox_preflight(s)]
    submit_specs.extend(s for s in specs if _requires_live_sandbox_preflight(s))
    if zero_wait:
        for s in submit_specs:
            pass_id = _pass_id_for(s)
            lane_task_ref = lane_owner.get(s.lane_id, primary_ref)
            # Admission receipt must exist before returning so a same-tick
            # await_offload_passes call never sees unknown_pass.
            if not _write_background_state(
                pass_id,
                {
                    "status": "submitted",
                    "task_ref": lane_task_ref,
                    "lane_id": s.lane_id,
                },
            ):
                continue
            try:
                dispatch_context = contextvars.copy_context()
                if _requires_live_sandbox_preflight(s):
                    waiter_thread = threading.Thread(
                        target=_wait_for_capacity_then_submit,
                        args=(s, dispatch_context),
                        daemon=True,
                        name=f"workbay-probe-capacity-{s.lane_id}",
                    )
                    waiter_thread.start()
                else:
                    _BACKGROUND_WAVE_EXECUTOR.submit(
                        dispatch_context.run,
                        _run_background,
                        s,
                    )
            except RuntimeError as exc:
                terminal = {
                    "outcome": "run_pass_error",
                    "pass_id": pass_id,
                    "task_ref": lane_task_ref,
                    "lane_id": s.lane_id,
                    "commit_landed": False,
                    "failed_stage": None,
                    "findings": [],
                    "error": str(exc),
                }
                _write_background_state(
                    pass_id,
                    {
                        "status": "done",
                        "task_ref": lane_task_ref,
                        "lane_id": s.lane_id,
                        "result": terminal,
                    },
                )
                refused.append(
                    {
                        "lane_id": s.lane_id,
                        "pass_id": pass_id,
                        "status": "refused",
                        "reason": "run_pass_error",
                        "error": str(exc),
                    }
                )
                continue
            results.append(
                {
                    "lane_id": s.lane_id,
                    "pass_id": pass_id,
                    "status": "submitted",
                    "outcome": "still_running",
                }
            )

    sleep_fn: Callable[[float], None] = time.sleep if sleep is None else sleep
    stagger = dispatch_stagger_seconds()
    # Per-gap clamp is independent of the phase budget: derive an effective
    # interval so sum of sleeps across the wave stays within
    # _TOTAL_DISPATCH_STAGGER_BUDGET_SECONDS even when stagger is at the
    # per-gap ceiling (ceiling x (n-1) would otherwise grow with width).
    gaps = max(1, len(specs) - 1)
    effective = min(stagger, _TOTAL_DISPATCH_STAGGER_BUDGET_SECONDS / gaps)
    pool = _DaemonThreadPoolExecutor(max_workers=max(1, width)) if not zero_wait else None
    try:
        futures: dict[Any, LaneSpec] = {}
        for idx, s in enumerate(submit_specs if not zero_wait else ()):
            if idx > 0 and effective > 0:
                sleep_fn(effective)
            _wait_for_probe_capacity_before_submit(s, root)
            # Fresh Context per submit: workers inherit the dispatcher's
            # ContextVars (e.g. handoff runtime config). Do not reuse one
            # Context across submits — a Context cannot be entered concurrently.
            assert pool is not None
            pass_id = _pass_id_for(s)
            if not _write_background_state(
                pass_id,
                {
                    "status": "submitted",
                    "task_ref": lane_owner.get(s.lane_id, primary_ref),
                    "lane_id": s.lane_id,
                },
            ):
                continue
            future = pool.submit(contextvars.copy_context().run, _run_one, s)
            future.add_done_callback(lambda completed, spec=s: _future_completed(completed, spec))
            futures[future] = s
        try:
            # Track futures the as_completed loop actually yielded. A future may
            # complete in the window between the last yield and the deadline
            # re-check (done() but never yielded) — harvest those in the timeout
            # handler so dispatched passes are not dropped/orphaned.
            harvested: set = set()
            for fut in as_completed(futures, timeout=deadline_seconds):
                harvested.add(fut)
                results.append(_collect_future(fut, futures[fut]))
        except FuturesTimeoutError:
            for fut, spec in futures.items():
                if fut in harvested:
                    continue
                if fut.done():
                    results.append(_collect_future(fut, spec))
                else:
                    results.append(
                        {
                            "lane_id": spec.lane_id,
                            "pass_id": _pass_id_for(spec),
                            "status": "submitted",
                            "reason": REASON_WORKER_TIMEOUT,
                            "error": "wave join deadline exceeded; worker outcome is not yet known",
                            "outcome": "still_running",
                            "pending": True,
                        }
                    )
    finally:
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)

    # Secondary join over ONLY the dispatched passes (when requested). A lane
    # that was ready-filtered out (not_ready) or admission-deferred/refused was
    # never handed to run_pass and has no persisted pass state; joining its
    # pre-minted pass_id would mis-report it as unknown_pass=failed. Deferred
    # lanes keep their pass_id in their own deferred[] entry for correlation.
    # (GRPH-05 join follow-through — hardening two-agent merge gate.)
    dispatched_pass_ids = [
        e["pass_id"] for e in results if e.get("status") in {"dispatched", "submitted"} and e.get("pass_id")
    ]
    join_payload: dict[str, Any] | None = None
    if await_passes is not None and wait_seconds is not None and wait_seconds > 0 and dispatched_pass_ids:
        try:
            join_payload = await_passes(
                dispatched_pass_ids,
                wait_seconds=wait_seconds,
                mode="all_complete",
                task_ref=primary_ref,
            )
        except Exception as exc:  # noqa: BLE001
            join_payload = {"ok": False, "error": str(exc)}

    for entry in results:
        if entry.get("lane_id") in production_annotations:
            entry["production_admission"] = production_annotations[entry["lane_id"]]
        status = entry.get("status")
        if status in {"dispatched", "submitted"}:
            dispatched.append(entry)
        elif status == "deferred":
            deferred.append(entry)
        else:
            refused.append(entry)

    # Many members can report the same VM capacity event. Fold them into one
    # host-wide ratchet update per wave.
    capacity_deferred = False
    for entry in deferred:
        result = entry.get("result") if isinstance(entry, dict) else None
        defer_reason = result.get("defer_reason") if isinstance(result, dict) else None
        if defer_reason in learned_wave_cap.CAPACITY_DEFER_REASONS:
            capacity_deferred = True
            try:
                learned_wave_cap.record_capacity_deferral(str(defer_reason))
            except learned_wave_cap.LockDeadlineExceeded as exc:
                logger.warning(
                    "lock_deadline_exceeded",
                    extra={
                        "event": "lock_deadline_exceeded",
                        "lock_path": str(exc.lock_path),
                        "boundary": "learned_wave_cap.record_capacity_deferral",
                    },
                )
            break

    # admitted_width = lanes that actually entered run_pass (not conflict/ready
    # deferred before the call). Count by presence of wall_seconds on entries.
    admitted_width = sum(
        1 for e in (*dispatched, *deferred, *refused) if isinstance(e, dict) and e.get("wall_seconds") is not None
    )
    # A zero-wait response has no pass outcomes yet, so it cannot truthfully
    # ratchet host capacity as a clean wave. Terminal joins own that evidence.
    if not capacity_deferred and not zero_wait:
        try:
            learned_wave_cap.record_clean_wave(
                admitted_width=admitted_width,
                effective_cap=operating_cap,
                maximum_cap=min(SEED_WAVE_WIDTH, env_cap),
            )
        except learned_wave_cap.LockDeadlineExceeded as exc:
            logger.warning(
                "lock_deadline_exceeded",
                extra={
                    "event": "lock_deadline_exceeded",
                    "lock_path": str(exc.lock_path),
                    "boundary": "learned_wave_cap.record_clean_wave",
                },
            )

    wave_result = {
        "ok": True,
        "wave_id": wave_id,
        "dispatched": dispatched,
        "deferred": deferred,
        "refused": refused,
        "wave_max_width": width,
        "requested_width": requested_width,
        "admitted_width": admitted_width,
        "env_cap": env_cap,
        "effective_cap": operating_cap,
        "learned_cap": persisted_cap,
        "ready_frontier_width": ready_frontier_width,
        "manifest_errors": dict(manifest_errors),
        "clique_lower_bound": clique_lower_bound,
        "pass_ids": dispatched_pass_ids,
        "join": join_payload,
    }
    return _with_dag_render(
        wave_result,
        manifests_by_ref,
        specs,
        admitted_width=requested_width,
    )


def claim_gated_slot(
    workspace_root: Path,
    cost_class: str,
    *,
    lane_kind: str | None = None,
) -> tuple[int, int] | None:
    """Serialise-friendly helper: resolve admission then claim a heavy slot.

    Returns ``(idx, fd)`` on success, ``None`` when deferred/refused/full.
    Caller owns the fd and must ``_release_heavy_slot`` (or hand off).
    """
    if cost_class not in _GATED_COST_CLASSES:
        return None
    root = Path(workspace_root)
    with resolve_live_admission(root, cost_class, lane_kind=lane_kind) as decision:
        if decision.decision != "allow":
            return None
        return acquire_heavy_slot(locks_root(root), decision.derived_width)
