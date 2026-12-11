"""Collect and evaluate the Phase 0 §6 architecture comparison.

VM drivers own the fixtures, durable intent timestamps, and observation
sources. Both variants receive the same frozen plan. The JSON evaluator can
also replay the collected evidence without contacting either execution plane.

Canon v0.27.1 [ARCH-07] Why beats how (write the ADR), Software Architecture:
The Hard Parts, ch. 1. [PERF-06] Measure, don't guess (perf), A Philosophy
of Software Design, ch. 20.

ADR-010 Decision D3 (2026-12-08) lets a frozen plan waive Variant A and
qualify Variant B alone against every frozen gate. Canon v0.31.1 [ARCH-08]
Keep the existing stack until scale forces change (Observability Engineering,
ch. 3). [API-09] Don't change it, add it (RESTful Web API Patterns and
Practices Cookbook, ch. 2): the waiver fields are optional and default to the
original A-versus-B comparison. [SECD-05] Fail-safe defaults (Security
Engineering): a waived run that misses any gate retains the existing transport.
A waived report records the frozen tuple digest and a pass or failure for each
gate. The gates are the 13/13 matrix, peak memory within the 8 GiB
workbay.slice bulkhead, p95 cold start, and the practiced rollback drain to
detached SSH. [RLSE-08] Rollback written before ship (Continuous Delivery,
chs. 10 and 12).
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Protocol, TypeGuard, TypeVar

_WIDTHS = (1, 2)
_SCENARIOS = frozenset(range(1, 14))
_GATE_ROLES = frozenset({"astra-reviewer", "lint"})
_PRESERVATION = frozenset({"holds", "review_proofs", "staged", "unstaged", "refs"})
_SHA256 = re.compile(r"[0-9a-f]{64}")
_VARIANTS = {"A": "docker-agent", "B": "direct CLI + A2A"}
# Only ADR-010 (Decision D3) authorizes waiving the Variant A comparison.
_WAIVER_REF = re.compile(r"ADR-010(?:#[a-z0-9]+(?:-[a-z0-9]+)*)?")
# The provisioned workbay.slice bulkhead (MemoryMax=8G) bounds a waived Variant B run.
WORKBAY_SLICE_MEMORY_MAX_BYTES = 8 * 1024**3
# The rollback rehearsal closes admission with two jobs in flight.
REHEARSAL_IN_FLIGHT_JOBS = 2
_Subject = TypeVar("_Subject")


def _count(value: int) -> bool:
    return type(value) is int and value >= 0


def _digest(value: object) -> TypeGuard[str]:
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None


def _text_items(values: object) -> bool:
    return isinstance(values, (tuple, list)) and all(isinstance(item, str) and item.strip() for item in values)


@dataclass(frozen=True, slots=True)
class BenchmarkBudgets:
    local_headroom_bytes: int
    vm_headroom_bytes: int
    vm_cgroup_limit_bytes: int
    p95_launch_ms: int
    run_timeout_ms: int
    drain_fence_ms: int
    safe_admission_ms: int
    memory_tolerance_bytes: int
    timing_tolerance_ms: int

    def __post_init__(self) -> None:
        values = asdict(self)
        tolerances = (values.pop("memory_tolerance_bytes"), values.pop("timing_tolerance_ms"))
        if (
            not all(_count(value) and value > 0 for value in values.values())
            or not all(_count(value) for value in tolerances)
            or self.p95_launch_ms > self.run_timeout_ms
            or self.drain_fence_ms > self.safe_admission_ms
        ):
            raise ValueError("invalid frozen benchmark budgets")


@dataclass(frozen=True, slots=True)
class BenchmarkPlan:
    """The workload digest covers the repo, profiles, prompts, hosts and responder.

    A plan waives Variant A only with an ADR-010 reference and no Variant A
    tuple. Otherwise both distinct tuples are frozen as before.
    """

    release_owner: str
    workload_sha256: str
    a2a_protocol_version: str
    budgets: BenchmarkBudgets
    variant_a_sha256: str | None
    variant_b_sha256: str
    runs: int = 30
    variant_a_waived: bool = False
    variant_a_waiver_ref: str | None = None

    def __post_init__(self) -> None:
        if (
            not self.release_owner.strip()
            or not _digest(self.workload_sha256)
            or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", self.a2a_protocol_version)
            or not _count(self.runs)
            or self.runs < 30
        ):
            raise ValueError("benchmark needs a frozen workload, release owner, protocol pin and at least 30 runs")
        if type(self.variant_a_waived) is not bool:
            raise ValueError("benchmark variant A waiver must be a boolean")
        if self.variant_a_waived:
            if not isinstance(self.variant_a_waiver_ref, str) or not _WAIVER_REF.fullmatch(self.variant_a_waiver_ref):
                raise ValueError("a variant A waiver needs an ADR-010 waiver reference")
            if self.variant_a_sha256 is not None or not _digest(self.variant_b_sha256):
                raise ValueError("a variant A waiver freezes only the variant B version tuple")
            if self.budgets.vm_cgroup_limit_bytes > WORKBAY_SLICE_MEMORY_MAX_BYTES:
                raise ValueError(
                    "a variant A waiver keeps the VM cgroup budget within the 8 GiB workbay.slice bulkhead"
                )
            return
        if self.variant_a_waiver_ref is not None:
            raise ValueError("a variant A waiver reference needs variant_a_waived")
        if (
            not _digest(self.variant_a_sha256)
            or not _digest(self.variant_b_sha256)
            or self.variant_a_sha256 == self.variant_b_sha256
        ):
            raise ValueError("benchmark needs distinct frozen version tuples for A and B")


@dataclass(frozen=True, slots=True)
class RamEvidence:
    """Headroom includes the baseline and VM peak reads the aggregate cgroup's memory.peak."""

    local_baseline_available_bytes: int
    local_peak_workbay_bytes: int
    local_min_available_bytes: int
    vm_baseline_available_bytes: int
    vm_peak_cgroup_bytes: int
    vm_min_available_bytes: int
    local_swap_growth_bytes: int
    vm_swap_growth_bytes: int
    local_oom_delta: int
    vm_oom_delta: int

    def __post_init__(self) -> None:
        if (
            not all(_count(value) for value in asdict(self).values())
            or self.local_min_available_bytes > self.local_baseline_available_bytes
            or self.vm_min_available_bytes > self.vm_baseline_available_bytes
            or min(self.local_peak_workbay_bytes, self.vm_peak_cgroup_bytes) == 0
        ):
            raise ValueError("invalid benchmark memory observation")


@dataclass(frozen=True, slots=True)
class ColdStartSample:
    """Elapsed milliseconds from durable intent, with null for a timed-out milestone."""

    sandbox_ready_ms: int | None
    first_response_ms: int | None

    def __post_init__(self) -> None:
        if self.sandbox_ready_ms is not None and not _count(self.sandbox_ready_ms):
            raise ValueError("invalid sandbox ready time")
        if self.first_response_ms is not None and (
            not _count(self.first_response_ms)
            or self.sandbox_ready_ms is None
            or self.first_response_ms < self.sandbox_ready_ms
        ):
            raise ValueError("invalid first validated response time")


@dataclass(frozen=True, slots=True)
class WidthEvidence:
    ram: RamEvidence
    cold_starts: tuple[ColdStartSample, ...]


@dataclass(frozen=True, slots=True)
class PinChange:
    engineer_minutes: int
    manual_steps: tuple[str, ...]
    observed_tuple_sha256: str | None

    def __post_init__(self) -> None:
        if (
            not _count(self.engineer_minutes)
            or not _text_items(self.manual_steps)
            or (self.observed_tuple_sha256 is not None and not _digest(self.observed_tuple_sha256))
        ):
            raise ValueError("invalid pin change observation")


@dataclass(frozen=True, slots=True)
class MaintenanceEvidence:
    service_units: tuple[str, ...]
    adapters: tuple[str, ...]
    config_surfaces: tuple[str, ...]
    third_party_pins: tuple[str, ...]
    pin_upgrade: PinChange
    pin_revert: PinChange
    retire_after_migration: tuple[str, ...]

    def __post_init__(self) -> None:
        for inventory in (self.service_units, self.adapters, self.config_surfaces, self.third_party_pins):
            if not _text_items(inventory) or len(inventory) != len(set(inventory)):
                raise ValueError("invalid maintenance inventory")
        if not _text_items(self.retire_after_migration):
            raise ValueError("invalid migration inventory")

    @property
    def workbay_surfaces(self) -> int:
        return len(self.service_units) + len(self.adapters) + len(self.config_surfaces)


@dataclass(frozen=True, slots=True)
class RollbackEvidence:
    """Milestones measured from closing admission with the required two jobs present.

    The practiced drain receipt records whether admission returned to detached
    SSH and how many in-flight jobs drained first. Legacy evidence omits both,
    and a waived plan scores that omission as a failed rollback gate.
    """

    drained_or_fenced_ms: int | None
    reconciled_ms: int | None
    safe_admission_ms: int | None
    lost_results: int
    double_admissions: int
    policy_bypasses: int
    preserved: tuple[str, ...]
    retained_obligations: tuple[str, ...]
    receipt_sha256: str | None
    rollback_to_detached_ssh_ok: bool | None = None
    drained_in_flight_jobs: int | None = None

    def __post_init__(self) -> None:
        previous: int | None = 0
        for milestone in (self.drained_or_fenced_ms, self.reconciled_ms, self.safe_admission_ms):
            if milestone is not None and (not _count(milestone) or previous is None or milestone < previous):
                raise ValueError("invalid rollback milestone order")
            previous = milestone
        if not all(_count(value) for value in (self.lost_results, self.double_admissions, self.policy_bypasses)):
            raise ValueError("invalid rollback counters")
        if not _text_items(self.preserved) or not _text_items(self.retained_obligations):
            raise ValueError("invalid rollback obligations or preservation claims")
        if (self.rollback_to_detached_ssh_ok is not None and type(self.rollback_to_detached_ssh_ok) is not bool) or (
            self.drained_in_flight_jobs is not None and not _count(self.drained_in_flight_jobs)
        ):
            raise ValueError("invalid rollback drain receipt")


@dataclass(frozen=True, slots=True)
class ScenarioReceipt:
    """A matrix row receipt. Legacy JSON can omit bindings and is scored ineligible."""

    passed: bool
    evidence_sha256: str
    version_tuple_sha256: str | None = None
    variant: str | None = None
    row_id: int | None = None
    positive_control_passed: bool | None = None
    disconfirmer_triggered: bool | None = None


@dataclass(frozen=True, slots=True)
class LiveGateReceipt:
    """A receipt from a verified gate run of comparison variant A or B."""

    receipt_sha256: str
    version_tuple_sha256: str
    variant: str
    role: str


@dataclass(frozen=True, slots=True)
class VariantEvidence:
    workload_sha256: str
    version_tuple_sha256: str
    a2a_protocol_version: str
    client_id: str
    server_id: str
    widths: Mapping[int, WidthEvidence]
    maintenance: MaintenanceEvidence
    rollback: RollbackEvidence
    scenario_receipts: Mapping[int, ScenarioReceipt | str]
    live_gate_receipts: Mapping[str, LiveGateReceipt | str]


class BenchmarkDriver(Protocol):
    """Trusted probes for one variant on the fixed responder and live routes.

    Prepare stopped services and a fresh checkout for each cold start. Measure
    RAM across each width, including child CLIs in the VM service cgroup.
    Evidence returned by the gate and scenario probes comes from verified
    receipts. The driver must apply the plan's run timeout to live calls.
    """

    def measure_ram(self, plan: BenchmarkPlan, width: int) -> RamEvidence: ...

    def cold_start(self, plan: BenchmarkPlan, width: int, run: int) -> ColdStartSample: ...

    def maintenance(self, plan: BenchmarkPlan) -> MaintenanceEvidence: ...

    def rollback(self, plan: BenchmarkPlan) -> RollbackEvidence: ...

    def scenario_receipts(self, plan: BenchmarkPlan) -> Mapping[int, ScenarioReceipt]: ...

    def live_gate_receipts(self, plan: BenchmarkPlan) -> Mapping[str, LiveGateReceipt]: ...


@dataclass(frozen=True, slots=True)
class VariantDriver:
    version_tuple_sha256: str
    a2a_protocol_version: str
    client_id: str
    server_id: str
    probe: BenchmarkDriver


def _cold_start_probe(driver: BenchmarkDriver, plan: BenchmarkPlan, width: int, run: int) -> ColdStartSample:
    try:
        return driver.cold_start(plan, width, run)
    except TimeoutError:
        return ColdStartSample(None, None)


def _scored_variants(
    plan: BenchmarkPlan, variant_a: _Subject | None, variant_b: _Subject
) -> tuple[tuple[str, _Subject, str], ...]:
    """Pair each variant the plan scores with its frozen tuple, refusing contradictory input."""
    if plan.variant_a_waived:
        if variant_a is not None:
            raise ValueError("the plan waives variant A; refusing variant A input")
        return (("B", variant_b, plan.variant_b_sha256),)
    if variant_a is None or plan.variant_a_sha256 is None:
        raise ValueError("variant A input is required unless the plan waives variant A")
    return (("A", variant_a, plan.variant_a_sha256), ("B", variant_b, plan.variant_b_sha256))


def run_benchmark(
    plan: BenchmarkPlan, *, variant_a: VariantDriver | None = None, variant_b: VariantDriver
) -> dict[str, Any]:
    """Run each scored variant at both widths and retain every fixed-responder observation."""
    drivers = _scored_variants(plan, variant_a, variant_b)
    for name, driver, expected in drivers:
        if (driver.version_tuple_sha256, driver.a2a_protocol_version) != (expected, plan.a2a_protocol_version):
            raise ValueError(f"variant {name} driver differs from the frozen version tuple")
    variants = {}
    for name, driver, _ in drivers:
        probe = driver.probe
        variants[name] = VariantEvidence(
            workload_sha256=plan.workload_sha256,
            version_tuple_sha256=driver.version_tuple_sha256,
            a2a_protocol_version=driver.a2a_protocol_version,
            client_id=driver.client_id,
            server_id=driver.server_id,
            widths={
                width: WidthEvidence(
                    probe.measure_ram(plan, width),
                    tuple(_cold_start_probe(probe, plan, width, run) for run in range(1, plan.runs + 1)),
                )
                for width in _WIDTHS
            },
            maintenance=probe.maintenance(plan),
            rollback=probe.rollback(plan),
            scenario_receipts=probe.scenario_receipts(plan),
            live_gate_receipts=probe.live_gate_receipts(plan),
        )
    return evaluate_benchmark(plan, variants.get("A"), variants["B"])


def _percentiles(values: Sequence[int | None]) -> dict[str, int | None]:
    # Nearest rank retains timeouts in the denominator and censors the tail.
    observed = sorted(value for value in values if value is not None)

    def rank(percent: int) -> int | None:
        index = (percent * len(values) + 99) // 100 - 1
        return observed[index] if 0 <= index < len(observed) else None

    return {"p50_ms": rank(50), "p95_ms": rank(95), "timeouts": len(values) - len(observed)}


def _width_report(plan: BenchmarkPlan, evidence: WidthEvidence) -> tuple[dict[str, Any], list[str], list[str]]:
    budgets = plan.budgets
    ram = evidence.ram
    ram_failures = []
    if ram.local_min_available_bytes < budgets.local_headroom_bytes:
        ram_failures.append("local_headroom")
    if ram.vm_min_available_bytes < budgets.vm_headroom_bytes:
        ram_failures.append("vm_headroom")
    if ram.vm_peak_cgroup_bytes > budgets.vm_cgroup_limit_bytes:
        ram_failures.append("vm_cgroup_peak")
    if plan.variant_a_waived and ram.vm_peak_cgroup_bytes > WORKBAY_SLICE_MEMORY_MAX_BYTES:
        ram_failures.append("workbay_slice_bulkhead")
    if ram.local_swap_growth_bytes or ram.vm_swap_growth_bytes:
        ram_failures.append("swap_growth")
    if ram.local_oom_delta or ram.vm_oom_delta:
        ram_failures.append("oom")
    ready = _percentiles([sample.sandbox_ready_ms for sample in evidence.cold_starts])
    response = _percentiles([sample.first_response_ms for sample in evidence.cold_starts])
    cold_failures = []
    if len(evidence.cold_starts) != plan.runs:
        cold_failures.append("run_count")
    if response["timeouts"] or any(
        sample.first_response_ms is not None and sample.first_response_ms > budgets.run_timeout_ms
        for sample in evidence.cold_starts
    ):
        cold_failures.append("run_timeout")
    for milestone, summary in (("sandbox_ready", ready), ("first_response", response)):
        p95 = summary["p95_ms"]
        if p95 is None or p95 > budgets.p95_launch_ms:
            cold_failures.append(f"{milestone}_p95")
    return {"sandbox_ready": ready, "first_response": response}, ram_failures, cold_failures


def _receipt_failures(variants: Sequence[tuple[str, VariantEvidence, str]]) -> dict[str, list[str]]:
    """Require evidence for the exact tuple, role and scenario being scored.

    Canon v0.27.1 [TEST-22] Test the assembled version tuple
    (Continuous Delivery, ch. 13).
    """
    failures: dict[str, list[str]] = {name: [] for name, _, _ in variants}
    uses: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for name, variant, expected_tuple in variants:
        gates = variant.live_gate_receipts
        if set(gates) != _GATE_ROLES:
            failures[name].append("live_gate_receipts")
        for role in sorted(_GATE_ROLES & gates.keys()):
            gate = gates[role]
            label = f"live_gate_{role}"
            gate_digest = gate.receipt_sha256 if isinstance(gate, LiveGateReceipt) else gate
            if _digest(gate_digest):
                uses[gate_digest].append((name, label))
            if not isinstance(gate, LiveGateReceipt) or (
                (gate.version_tuple_sha256, gate.variant, gate.role) != (expected_tuple, name, role)
                or not _digest(gate.receipt_sha256)
            ):
                failures[name].append(label)

        scenarios = variant.scenario_receipts
        if any(type(row) is not int or row not in _SCENARIOS for row in scenarios):
            failures[name].append("scenario_receipts")
        for number in sorted(_SCENARIOS):
            scenario = scenarios.get(number)
            label = f"scenario_{number}"
            scenario_digest = scenario.evidence_sha256 if isinstance(scenario, ScenarioReceipt) else scenario
            if _digest(scenario_digest):
                uses[scenario_digest].append((name, label))
            if not isinstance(scenario, ScenarioReceipt) or (
                (scenario.version_tuple_sha256, scenario.variant, scenario.row_id) != (expected_tuple, name, number)
                or type(scenario.row_id) is not int
                or scenario.passed is not True
                or scenario.positive_control_passed is not True
                or scenario.disconfirmer_triggered is not False
                or not _digest(scenario.evidence_sha256)
            ):
                failures[name].append(label)

    for locations in uses.values():
        if len(locations) > 1:
            detail = "receipt_reuse:" + ",".join(f"{name}.{label}" for name, label in locations)
            for name in {name for name, _ in locations}:
                failures[name].append(detail)
    return failures


def _variant_report(
    plan: BenchmarkPlan, variant: VariantEvidence, expected_tuple: str, receipt_failures: Sequence[str]
) -> dict[str, Any]:
    rollback = variant.rollback
    maintenance = variant.maintenance
    axes: dict[str, dict[str, Any]] = {
        "ram": {"failures": []},
        "cold_start": {"failures": [], "widths": {}},
        "maintenance": {
            "failures": [],
            "workbay_surfaces": maintenance.workbay_surfaces,
            "service_units": len(maintenance.service_units),
            "adapters": len(maintenance.adapters),
            "config_surfaces": len(maintenance.config_surfaces),
            "third_party_pins": len(maintenance.third_party_pins),
            "pin_upgrade_steps": len(maintenance.pin_upgrade.manual_steps),
            "pin_revert_steps": len(maintenance.pin_revert.manual_steps),
        },
        "rollback": {"failures": []},
    }
    for width in _WIDTHS:
        evidence = variant.widths.get(width)
        if evidence is None:
            axes["ram"]["failures"].append(f"width_{width}:missing")
            axes["cold_start"]["failures"].append(f"width_{width}:missing")
            continue
        cold, ram_failures, cold_failures = _width_report(plan, evidence)
        axes["ram"]["failures"].extend(f"width_{width}:{failure}" for failure in ram_failures)
        axes["cold_start"]["failures"].extend(f"width_{width}:{failure}" for failure in cold_failures)
        axes["cold_start"]["widths"][width] = cold
    if not maintenance.workbay_surfaces or not maintenance.third_party_pins:
        axes["maintenance"]["failures"].append("missing_inventory")
    if maintenance.pin_upgrade.observed_tuple_sha256 in (None, variant.version_tuple_sha256):
        axes["maintenance"]["failures"].append("upgrade_unproven")
    if maintenance.pin_revert.observed_tuple_sha256 != variant.version_tuple_sha256:
        axes["maintenance"]["failures"].append("revert_unproven")
    if rollback.drained_or_fenced_ms is None or rollback.drained_or_fenced_ms > plan.budgets.drain_fence_ms:
        axes["rollback"]["failures"].append("drain_fence_deadline")
    if rollback.safe_admission_ms is None or rollback.safe_admission_ms > plan.budgets.safe_admission_ms:
        axes["rollback"]["failures"].append("safe_admission_deadline")
    if rollback.lost_results or rollback.double_admissions or rollback.policy_bypasses:
        axes["rollback"]["failures"].append("zero_loss_reconciliation")
    if set(rollback.preserved) != _PRESERVATION or not _digest(rollback.receipt_sha256):
        axes["rollback"]["failures"].append("preservation_proof")
    if plan.variant_a_waived:
        # [RLSE-08] Rollback written before ship (Continuous Delivery, chs. 10 and 12).
        if rollback.rollback_to_detached_ssh_ok is not True:
            axes["rollback"]["failures"].append("rollback_to_detached_ssh")
        if rollback.drained_in_flight_jobs is None or rollback.drained_in_flight_jobs < REHEARSAL_IN_FLIGHT_JOBS:
            axes["rollback"]["failures"].append("drained_in_flight_jobs")
    for axis in axes.values():
        axis["passed"] = not axis["failures"]

    invariants = []
    if (
        variant.workload_sha256 != plan.workload_sha256
        or variant.a2a_protocol_version != plan.a2a_protocol_version
        or variant.version_tuple_sha256 != expected_tuple
        or not variant.client_id.strip()
        or not variant.server_id.strip()
        or set(variant.widths) != set(_WIDTHS)
    ):
        invariants.append("frozen_configuration")
    invariants.extend(receipt_failures)
    return {
        "eligible": not invariants and all(axis["passed"] for axis in axes.values()),
        "invariant_failures": invariants,
        "axes": axes,
    }


def _a_regressions(plan: BenchmarkPlan, a: VariantEvidence, b: VariantEvidence, scores: Mapping[str, Any]) -> list[str]:
    budgets = plan.budgets
    regressions = []
    for width in _WIDTHS:
        a_ram, b_ram = a.widths[width].ram, b.widths[width].ram
        for field in ("local_peak_workbay_bytes", "vm_peak_cgroup_bytes"):
            if getattr(a_ram, field) > getattr(b_ram, field) + budgets.memory_tolerance_bytes:
                regressions.append(f"width_{width}:{field}")
        a_cold = scores["A"]["axes"]["cold_start"]["widths"][width]
        b_cold = scores["B"]["axes"]["cold_start"]["widths"][width]
        for milestone in ("sandbox_ready", "first_response"):
            if a_cold[milestone]["p95_ms"] > b_cold[milestone]["p95_ms"] + budgets.timing_tolerance_ms:
                regressions.append(f"width_{width}:{milestone}_p95")
    for field in ("drained_or_fenced_ms", "reconciled_ms", "safe_admission_ms"):
        if getattr(a.rollback, field) > getattr(b.rollback, field) + budgets.timing_tolerance_ms:
            regressions.append(field)
    return regressions


def evaluate_benchmark(
    plan: BenchmarkPlan, variant_a: VariantEvidence | None, variant_b: VariantEvidence
) -> dict[str, Any]:
    """Apply §6 to each scored tuple and emit the evidence and decision rationale."""
    variants = _scored_variants(plan, variant_a, variant_b)
    if variant_a is None:
        return _evaluate_waived(plan, variant_b, variants)
    receipt_failures = _receipt_failures(variants)
    scores = {
        name: _variant_report(plan, variant, expected_tuple, receipt_failures[name])
        for name, variant, expected_tuple in variants
    }
    eligible = {name: score["eligible"] for name, score in scores.items()}
    comparison = None
    if eligible["A"] and eligible["B"]:
        fewer = variant_a.maintenance.workbay_surfaces < variant_b.maintenance.workbay_surfaces
        regressions = _a_regressions(plan, variant_a, variant_b, scores)
        comparison = {"a_reduces_workbay_surfaces": fewer, "a_regressions_beyond_tolerance": regressions}
        recommendation = "A" if fewer and not regressions else "B"
        reason = "a_reduces_surface_within_tolerance" if recommendation == "A" else "b_preferred_when_both_eligible"
    elif eligible["A"] or eligible["B"]:
        recommendation = "A" if eligible["A"] else "B"
        reason = "only_eligible_variant"
    else:
        recommendation = "retain_existing"
        reason = "no_eligible_variant"
    return {
        "schema_version": 1,
        "plan": asdict(plan),
        "variant_names": _VARIANTS.copy(),
        "eligibility": eligible,
        "recommendation": recommendation,
        "reason": reason,
        "comparison": comparison,
        "scores": scores,
        "evidence": {"A": asdict(variant_a), "B": asdict(variant_b)},
    }


def _waived_gates(plan: BenchmarkPlan, variant: VariantEvidence, score: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Group the scored failures under each mandatory Variant B gate of ADR-010 Decision D3.

    Peak RSS is read from the aggregate cgroup's memory.peak, which bounds
    the RSS of every process in the cgroup.
    """
    invariants = score["invariant_failures"]
    axes = score["axes"]
    matrix = [
        failure
        for failure in invariants
        if failure.startswith("scenario") or (failure.startswith("receipt_reuse:") and ".scenario_" in failure)
    ]
    rollback = variant.rollback
    peaks = [evidence.ram.vm_peak_cgroup_bytes for evidence in variant.widths.values()]
    gates: dict[str, dict[str, Any]] = {
        "matrix": {
            "rows_passed": sum(f"scenario_{number}" not in invariants for number in sorted(_SCENARIOS)),
            "rows_required": len(_SCENARIOS),
            "failures": matrix,
        },
        "frozen_version_tuple": {
            "frozen_sha256": plan.variant_b_sha256,
            "observed_sha256": variant.version_tuple_sha256,
            "failures": [failure for failure in invariants if failure not in matrix],
        },
        "peak_rss": {
            "peak_bytes": max(peaks) if peaks else None,
            "cgroup_budget_bytes": plan.budgets.vm_cgroup_limit_bytes,
            "bulkhead_bytes": WORKBAY_SLICE_MEMORY_MAX_BYTES,
            "failures": axes["ram"]["failures"],
        },
        "cold_start_p95": {
            "budget_ms": plan.budgets.p95_launch_ms,
            "widths": axes["cold_start"]["widths"],
            "failures": axes["cold_start"]["failures"],
        },
        "rollback": {
            "rollback_to_detached_ssh_ok": rollback.rollback_to_detached_ssh_ok,
            "drained_in_flight_jobs": rollback.drained_in_flight_jobs,
            "required_in_flight_jobs": REHEARSAL_IN_FLIGHT_JOBS,
            "drained_or_fenced_ms": rollback.drained_or_fenced_ms,
            "safe_admission_ms": rollback.safe_admission_ms,
            "receipt_sha256": rollback.receipt_sha256,
            "failures": axes["rollback"]["failures"],
        },
        "maintenance": {"failures": axes["maintenance"]["failures"]},
    }
    for gate in gates.values():
        gate["passed"] = not gate["failures"]
    return gates


def _evaluate_waived(
    plan: BenchmarkPlan, variant_b: VariantEvidence, variants: Sequence[tuple[str, VariantEvidence, str]]
) -> dict[str, Any]:
    """Qualify B alone under ADR-010 Decision D3; any failed gate retains the existing transport."""
    score = _variant_report(plan, variant_b, plan.variant_b_sha256, _receipt_failures(variants)["B"])
    gates = _waived_gates(plan, variant_b, score)
    failed = sorted(name for name, gate in gates.items() if not gate["passed"])
    qualified = score["eligible"] is True and not failed
    return {
        "schema_version": 1,
        "plan": asdict(plan),
        "variant_names": {"B": _VARIANTS["B"]},
        "variant_a_waived": True,
        "variant_a_waiver_ref": plan.variant_a_waiver_ref,
        # [TEST-22] Test the assembled version tuple (Continuous Delivery, ch. 13).
        "version_tuple_sha256": plan.variant_b_sha256,
        "gates": gates,
        "failed_gates": failed,
        "eligibility": {"B": qualified},
        "recommendation": "B" if qualified else "retain_existing",
        "reason": "b_qualified_variant_a_waived" if qualified else "no_eligible_variant",
        "comparison": None,
        "scores": {"B": score},
        "evidence": {"B": asdict(variant_b)},
    }


def _read_variant(payload: Mapping[str, Any]) -> VariantEvidence:
    values = dict(payload)
    values["widths"] = {
        int(width): WidthEvidence(
            RamEvidence(**record["ram"]), tuple(ColdStartSample(**sample) for sample in record["cold_starts"])
        )
        for width, record in values["widths"].items()
    }
    maintenance = dict(values["maintenance"])
    for key in ("pin_upgrade", "pin_revert"):
        maintenance[key] = PinChange(**maintenance[key])
    values["maintenance"] = MaintenanceEvidence(**maintenance)
    values["rollback"] = RollbackEvidence(**values["rollback"])
    values["scenario_receipts"] = {
        int(number): ScenarioReceipt(**receipt) if isinstance(receipt, dict) else receipt
        for number, receipt in values["scenario_receipts"].items()
    }
    values["live_gate_receipts"] = {
        role: LiveGateReceipt(**receipt) if isinstance(receipt, dict) else receipt
        for role, receipt in values["live_gate_receipts"].items()
    }
    return VariantEvidence(**values)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "input",
        type=Path,
        help="JSON containing the frozen plan and evidence for A and B, or B alone under an ADR-010 waiver",
    )
    args = parser.parse_args(argv)
    try:
        payload = json.loads(args.input.read_bytes())
        raw_plan = dict(payload["plan"])
        raw_plan["budgets"] = BenchmarkBudgets(**raw_plan["budgets"])
        plan = BenchmarkPlan(**raw_plan)
        evidence = payload["evidence"]
        # Missing A fails closed in evaluate_benchmark unless the plan waives it.
        variant_a = _read_variant(evidence["A"]) if "A" in evidence else None
        report = evaluate_benchmark(plan, variant_a, _read_variant(evidence["B"]))
    except (OSError, AttributeError, KeyError, TypeError, ValueError) as exc:
        parser.error(f"invalid Phase 0 benchmark input ({type(exc).__name__})")
    json.dump(report, sys.stdout, sort_keys=True, allow_nan=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
