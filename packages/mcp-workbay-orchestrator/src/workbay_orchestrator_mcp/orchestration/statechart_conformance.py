#!/usr/bin/env python3
"""Static conformance validator for the lifecycle statechart.

Structural checks, edge membership, and Mermaid rendering for the declarative
chart. The lane upsert boundary uses edge membership, not a runtime interpreter
or evaluation of the documented guard predicates. Conformance properties
are scoped to what the algorithms encode (see check docstrings) — they do not
claim full design-note §2 semantic enforcement or gate totality beyond gates[].
"""

from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any, Mapping, Sequence

# Grounded evidence classes only (design note §3 + machine_observation extension).
# model_prose is deliberately absent.
ALLOWED_EVIDENCE_CLASSES: frozenset[str] = frozenset(
    {
        "commit_ancestry",
        "test_exit_code",
        "findings_count",
        "machine_terminal_outcome",
        "machine_observation",
    }
)

# Schema'd keys on outer/child transition objects and guards. Cross-level child
# refs are allowed only via child_evidence_sources / child_state_refs on guards.
_TRANSITION_SCHEMA_KEYS: frozenset[str] = frozenset({"id", "from", "event", "to", "guard", "guards"})
_GUARD_SCHEMA_KEYS: frozenset[str] = frozenset(
    {
        "predicate_id",
        "evidence_class",
        "description",
        "child_evidence_sources",
        "child_state_refs",
    }
)

CHART_FILENAME = "lifecycle_statechart.json"

# A failed runtime load is returned as-is for this long before the chart is re-read.
_FAILURE_RETRY_SECONDS = 5.0
# Every name a chart declares or references: predicate ids, state names, machine, transition, gate and region ids.
_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")


class ConformanceError(Exception):
    """Raised when a chart fails one or more conformance properties."""

    def __init__(self, errors: Sequence[str]) -> None:
        self.errors = list(errors)
        message = "; ".join(self.errors) if self.errors else "conformance failure"
        super().__init__(message)


@dataclass
class ConformanceReport:
    ok: bool
    errors: list[str] = field(default_factory=list)

    def raise_if_failed(self) -> None:
        if not self.ok:
            raise ConformanceError(self.errors)


def chart_path() -> Path:
    return Path(__file__).resolve().parent / CHART_FILENAME


def load_chart(path: Path | None = None) -> dict[str, Any]:
    target = path if path is not None else chart_path()
    with target.open(encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ConformanceError(["chart root must be a JSON object"])
    return data


class ChartUnavailable(Exception):
    """The process could not load a well-formed lifecycle chart."""


class IllegalTransition(ConformanceError):
    """An edge is absent from the selected chart machine."""


@lru_cache(maxsize=1)
def _load_valid_runtime_chart() -> dict[str, Any]:
    """Load and validate the shipped chart; raise on failure so lru_cache keeps only successes.

    validate_chart requires a nonempty string chart ``id`` and ``version``, which the receipts carry.
    """
    chart = load_chart()
    validate_chart_or_raise(chart)
    return chart


_failure_memo: tuple[float, ChartUnavailable] | None = None


def load_runtime_chart() -> dict[str, Any] | ChartUnavailable:
    """Return the process-cached chart; a failure is memoized for _FAILURE_RETRY_SECONDS, then retried."""
    global _failure_memo
    memo = _failure_memo
    if memo is not None and time.monotonic() - memo[0] < _FAILURE_RETRY_SECONDS:
        # Callers raise it; drop the previous raise's frames and chained handler exception so they do not pile
        # up on the shared object. Setting __cause__ also sets __suppress_context__, so restore its default.
        failure = memo[1]
        failure.__context__ = failure.__cause__ = None
        failure.__suppress_context__ = False
        return failure.with_traceback(None)
    # Expired (or none): drop the old failure before retrying so a recovery does not keep it alive.
    _failure_memo = None
    try:
        return _load_valid_runtime_chart()
    except Exception as exc:  # A broken chart must not crash the write boundary.
        failure = ChartUnavailable(str(exc))
        _failure_memo = (time.monotonic(), failure)
        return failure


def _clear_runtime_chart() -> None:
    global _failure_memo
    _failure_memo = None
    _load_valid_runtime_chart.cache_clear()


load_runtime_chart.cache_clear = _clear_runtime_chart  # type: ignore[attr-defined]


def assert_transition(machine: Mapping[str, Any], source: str, event: str, target: str) -> None:
    """Check a declared event and edge; guard predicates remain with their owners.

    Same-state events may be declared as ordinary transitions or as machine-level
    ``self_transitions`` entries containing a state and an event. The latter
    describe state-preserving requests separately from the transition graph.
    Validate every transition before matching, so a malformed machine cannot
    authorize a write simply because an earlier transition happened to match.
    """
    if not isinstance(machine, Mapping) or not isinstance(machine.get("transitions"), list):
        raise ConformanceError(["machine transitions must be a list"])
    states = machine.get("states")
    if not isinstance(states, list) or not states or not all(isinstance(state, str) and state for state in states):
        raise ConformanceError(["machine states must be a nonempty list of nonempty strings"])
    edges: list[tuple[str, str, str]] = []
    for index, transition in enumerate(machine["transitions"]):
        projected = _transition_edges(index, transition)
        if any(src not in states or dest not in states for _, src, dest in projected):
            raise ConformanceError([f"transitions[{index}]: endpoints must be declared states"])
        edges.extend((src, transition["event"], dest) for _, src, dest in projected)
    edges.extend(_self_transition_edges(machine))
    if (source, event, target) in edges:
        return
    raise IllegalTransition(
        [f"{machine.get('id', '<unknown>')}: illegal transition {source!r} --{event!r}--> {target!r}"]
    )


def _self_transition_edges(machine: Mapping[str, Any]) -> list[tuple[str, str, str]]:
    """Expand a machine's explicit same-state event declarations."""
    entries = machine.get("self_transitions", [])
    if not isinstance(entries, list):
        raise ConformanceError(["self_transitions must be a list"])
    states = machine.get("states")
    edges = []
    for index, entry in enumerate(entries):
        if not isinstance(entry, Mapping):
            raise ConformanceError([f"self_transitions[{index}] must be an object"])
        state, event = entry.get("state"), entry.get("event")
        if not isinstance(state, str) or not isinstance(states, list) or state not in states:
            raise ConformanceError([f"self_transitions[{index}]: state must be declared"])
        if not isinstance(event, str) or not event:
            raise ConformanceError([f"self_transitions[{index}]: event must be a nonempty string"])
        edges.append((state, event, state))
    return edges


def lane_status_requested_event(target: str) -> str:
    """Name the explicit request to set a lane status, independent of its current state."""
    if not isinstance(target, str) or not target:
        raise IllegalTransition(["lane status request requires a target"])
    return f"request_lane_{target}"


def assert_validation_transition(
    chart: Mapping[str, Any],
    source: str,
    event: str,
    target: str,
    *,
    active_policy: bool,
    fresh_qualified: bool,
    strict_review: bool = False,
) -> None:
    """Native milestone policy, in addition to the existing edge-membership API.

    Phase1 observation for unrelated legacy edges is unchanged. The native
    consumer calls this before its guarded persisted write; the handoff port
    independently checks permit custody and current row order transactionally.
    """
    assert_transition(chart["child"], source, event, target)
    if target not in {"validated", "gated"}:
        return
    if not active_policy or not fresh_qualified:
        raise IllegalTransition(["native milestones require active policy and fresh full40377 qualification"])
    if target == "gated" and (source != "validated" or not strict_review):
        raise IllegalTransition(["native gated requires validated then applicable strict review and holds"])


MACHINE_KEYS: tuple[str, ...] = ("outer", "child")


def render_mermaid(chart: Mapping[str, Any], machines: Sequence[str] = MACHINE_KEYS) -> str:
    """Pure, deterministic diagrams of the selected machines with unique state aliases."""
    selected = (machines,) if isinstance(machines, str) else tuple(machines)
    for key in selected:
        if key not in MACHINE_KEYS:
            raise ConformanceError([f"unknown statechart machine {key!r}; expected one of {list(MACHINE_KEYS)}"])
    lines = ["stateDiagram-v2"]
    for key in selected:
        machine = chart[key]
        prefix = machine["id"]
        lines.append(f"    state {prefix} {{")
        for state in sorted(machine["states"]):
            lines.append(f'        state "{state}" as {prefix}_{state}')
        lines.append(f"        [*] --> {prefix}_{machine['initial']}")
        for tid, src, dest in sorted(
            _machine_edges(machine["transitions"]), key=lambda edge: (edge[1], edge[2], edge[0])
        ):
            lines.append(f"        {prefix}_{src} --> {prefix}_{dest}: {tid}")
        for terminal in sorted(machine["terminals"]):
            lines.append(f"        {prefix}_{terminal} --> [*]")
        lines.append("    }")
    return "\n".join(lines) + "\n"


def _as_str_list(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str)]


def _targets(transition: Mapping[str, Any]) -> list[str]:
    raw = transition.get("to")
    if isinstance(raw, str):
        return [raw]
    if isinstance(raw, list):
        return [item for item in raw if isinstance(item, str)]
    return []


def _iter_guards(transition: Mapping[str, Any]) -> list[dict[str, Any]]:
    guards: list[dict[str, Any]] = []
    single = transition.get("guard")
    if isinstance(single, dict):
        guards.append(single)
    multi = transition.get("guards")
    if isinstance(multi, list):
        for item in multi:
            if isinstance(item, dict):
                guards.append(item)
    return guards


def _machine_edges(transitions: Sequence[Mapping[str, Any]]) -> list[tuple[str, str, str]]:
    """Return (transition_id, from_state, to_state) edges; raise ConformanceError for a transition with no edge.

    A transition needs a nonempty string ``event``, a string ``id`` and ``from``, and one or more string targets.
    validate_chart reports every transition that lacks one (check_machine_hygiene for a non-object, an absent key or
    an empty ``to``; check_chart_ids for a wrong type), so a chart that passed it never raises here.
    """
    return [edge for index, transition in enumerate(transitions) for edge in _transition_edges(index, transition)]


def _transition_edges(index: int, transition: object) -> list[tuple[str, str, str]]:
    if not isinstance(transition, Mapping):
        raise ConformanceError([f"transitions[{index}] must be an object, got {type(transition).__name__}"])
    tid, src, raw = transition.get("id"), transition.get("from"), transition.get("to")
    targets = [raw] if isinstance(raw, str) else raw if isinstance(raw, list) else []
    valid = {
        "id": isinstance(tid, str),
        "event": isinstance(transition.get("event"), str) and bool(transition["event"]),
        "from": isinstance(src, str),
        "to": bool(targets) and all(isinstance(dest, str) for dest in targets),
    }
    for key, ok in valid.items():
        if not ok:
            raise ConformanceError([f"transitions[{index}]: {key} is missing or malformed, so it has no edge"])
    return [(tid, src, dest) for dest in targets]


def _well_formed_edges(transitions: Sequence[object]) -> list[tuple[str, str, str]]:
    """The edges of every transition that has one, for the graph walks; the rest are hygiene's and check_chart_ids'.

    Dropping a malformed transition removes only its own edges, so the walks still report the machine's other
    unreachable and cannot-reach-terminal states without naming the malformed transition a second time.
    """
    edges: list[tuple[str, str, str]] = []
    for index, transition in enumerate(transitions):
        try:
            edges.extend(_transition_edges(index, transition))
        except ConformanceError:
            continue
    return edges


def _reachable(initial: str, edges: Sequence[tuple[str, str, str]]) -> set[str]:
    adjacency: dict[str, list[str]] = {}
    for _, src, dest in edges:
        adjacency.setdefault(src, []).append(dest)
    seen: set[str] = set()
    stack = [initial]
    while stack:
        node = stack.pop()
        if node in seen:
            continue
        seen.add(node)
        stack.extend(adjacency.get(node, []))
    return seen


def _can_reach_terminal(
    states: Sequence[str],
    terminals: Sequence[str],
    edges: Sequence[tuple[str, str, str]],
) -> dict[str, bool]:
    reverse: dict[str, list[str]] = {}
    for _, src, dest in edges:
        reverse.setdefault(dest, []).append(src)
    can: set[str] = set(terminals)
    stack = list(terminals)
    while stack:
        node = stack.pop()
        for pred in reverse.get(node, []):
            if pred not in can:
                can.add(pred)
                stack.append(pred)
    return {state: state in can for state in states}


def _collect_transition_index(chart: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    index: dict[str, dict[str, Any]] = {}
    for key in ("outer", "child"):
        machine = chart.get(key)
        if not isinstance(machine, Mapping):
            continue
        transitions = machine.get("transitions", [])
        if not isinstance(transitions, list):
            continue
        for transition in transitions:
            if isinstance(transition, dict) and isinstance(transition.get("id"), str):
                index[transition["id"]] = transition
    return index


def check_machine_hygiene(chart: Mapping[str, Any], *, machines: Sequence[str] = MACHINE_KEYS) -> list[str]:
    """Graph hygiene: initial ∈ states, terminals ⊆ states, every transition has id/from/event/to, endpoints ∈ states.

    Also the chart's own ``id`` and ``version``: both are required, and ``version`` is a nonempty string. A present
    ``id`` is check_chart_ids' to judge, so a malformed one is reported once.
    """
    errors: list[str] = []
    errors.extend(f"chart: missing required key {key!r}" for key in ("id", "version") if key not in chart)
    if "version" in chart and not (isinstance(chart["version"], str) and chart["version"]):
        errors.append(f"chart: version must be a nonempty string, got {chart['version']!r}")
    for key in machines:
        machine = chart.get(key)
        if not isinstance(machine, Mapping):
            errors.append(f"{key}: missing machine definition")
            continue
        machine_id = machine.get("id", key)
        states = _as_str_list(machine.get("states"))
        state_set = set(states)
        if not states:
            errors.append(f"{machine_id}: states list is empty")
            continue

        try:
            _self_transition_edges(machine)
        except ConformanceError as exc:
            errors.extend(f"{machine_id}: {error}" for error in exc.errors)

        initial = machine.get("initial")
        if not isinstance(initial, str):
            errors.append(f"{machine_id}: missing initial state")
        elif initial not in state_set:
            errors.append(f"{machine_id}: initial {initial!r} is not in states[]")

        if len(states) != len(state_set):
            errors.append(f"{machine_id}: duplicate state declaration")
        if key == "outer" and "projection" in machine:
            from workbay_handoff_mcp.enums import HandoffStatus

            projection = machine["projection"]
            if not isinstance(projection, Mapping) or set(projection) != state_set:
                errors.append(f"{machine_id}: projection must cover exactly states[]")
            elif any(value not in tuple(HandoffStatus) for value in projection.values()):
                errors.append(f"{machine_id}: projection contains an unknown handoff status")

        terminals = _as_str_list(machine.get("terminals"))
        if len(terminals) != len(set(terminals)):
            errors.append(f"{machine_id}: duplicate terminal declaration")
        for terminal in terminals:
            if terminal not in state_set:
                errors.append(f"{machine_id}: terminal {terminal!r} not in states[]")

        transitions = machine.get("transitions", [])
        if not isinstance(transitions, list):
            errors.append(f"{machine_id}: transitions must be a list")
            continue
        for index, transition in enumerate(transitions):
            where = f"{machine_id} transitions[{index}]"
            if not isinstance(transition, Mapping):
                errors.append(f"{where}: must be an object, got {type(transition).__name__}")
                continue
            errors.extend(
                f"{where}: missing required key {key!r}"
                for key in ("id", "from", "event", "to")
                if key not in transition
            )
            if "event" in transition and not (isinstance(transition["event"], str) and transition["event"]):
                errors.append(f"{where}: event must be a nonempty string")
            if transition.get("to") == []:
                errors.append(f"{where}: to must name at least one state")
            tid = transition.get("id", "<unknown>")
            src = transition.get("from")
            if isinstance(src, str) and src not in state_set:
                errors.append(f"{machine_id} transition {tid!r}: from {src!r} not in states[]")
            for dest in _targets(transition):
                if dest not in state_set:
                    errors.append(f"{machine_id} transition {tid!r}: to {dest!r} not in states[]")
    return errors


def check_reachability(chart: Mapping[str, Any], *, machines: Sequence[str] = MACHINE_KEYS) -> list[str]:
    """Property (b): no unreachable states from each machine's initial state."""
    errors: list[str] = []
    for key in machines:
        machine = chart.get(key)
        if not isinstance(machine, Mapping):
            errors.append(f"{key}: missing machine definition")
            continue
        machine_id = machine.get("id", key)
        initial = machine.get("initial")
        states = _as_str_list(machine.get("states"))
        transitions = machine.get("transitions", [])
        if not isinstance(initial, str):
            errors.append(f"{machine_id}: missing initial state")
            continue
        if initial not in set(states):
            # Hygiene owns this; skip BFS over undeclared initial.
            continue
        if not isinstance(transitions, list):
            errors.append(f"{machine_id}: transitions must be a list")
            continue
        reached = _reachable(initial, _well_formed_edges(transitions))
        for state in states:
            if state not in reached:
                errors.append(f"{machine_id}: unreachable state {state!r} from initial {initial!r}")
    return errors


def check_terminal_reachability(chart: Mapping[str, Any], *, machines: Sequence[str] = MACHINE_KEYS) -> list[str]:
    """Property (a): every state reaches a terminal (per machine)."""
    errors: list[str] = []
    for key in machines:
        machine = chart.get(key)
        if not isinstance(machine, Mapping):
            errors.append(f"{key}: missing machine definition")
            continue
        machine_id = machine.get("id", key)
        states = _as_str_list(machine.get("states"))
        terminals = _as_str_list(machine.get("terminals"))
        transitions = machine.get("transitions", [])
        if not terminals:
            errors.append(f"{machine_id}: terminals list is empty")
            continue
        if not isinstance(transitions, list):
            errors.append(f"{machine_id}: transitions must be a list")
            continue
        # Terminal membership is enforced by check_machine_hygiene; still require
        # terminals that are declared states before reverse-BFS.
        state_set = set(states)
        valid_terminals = [t for t in terminals if t in state_set]
        if not valid_terminals:
            errors.append(f"{machine_id}: no terminals that are members of states[]")
            continue
        reach_map = _can_reach_terminal(states, valid_terminals, _well_formed_edges(transitions))
        for state, ok in reach_map.items():
            if not ok:
                errors.append(f"{machine_id}: state {state!r} cannot reach any terminal in {terminals!r}")
    return errors


def check_gate_injectivity(chart: Mapping[str, Any]) -> list[str]:
    """Property (c): gate injectivity + unique gate ids + no ungated closed inbound.

    Enforces: each gate maps to an existing guarded transition; at most one gate
    per transition; gate ids are unique; outer terminal inbounds are gated.
    Does not require every guarded transition to have a gate (non-close edges may
    be ungated by design).
    """
    errors: list[str] = []
    transition_index = _collect_transition_index(chart)
    gates = chart.get("gates", [])
    if not isinstance(gates, list):
        return ["gates must be a list"]

    seen_transitions: dict[str, str] = {}
    seen_gate_ids: set[str] = set()
    gated_transition_ids: set[str] = set()

    for gate in gates:
        if not isinstance(gate, Mapping):
            errors.append("gate entry must be an object")
            continue
        gate_id = gate.get("id")
        transition_id = gate.get("transition_id")
        if not isinstance(gate_id, str) or not gate_id:
            errors.append("gate missing id")
            continue
        if gate_id in seen_gate_ids:
            errors.append(f"duplicate gate id {gate_id!r}")
            continue
        seen_gate_ids.add(gate_id)
        if not isinstance(transition_id, str) or not transition_id:
            errors.append(f"gate {gate_id!r}: missing transition_id")
            continue
        if transition_id not in transition_index:
            errors.append(f"gate {gate_id!r}: orphan reference to unknown transition {transition_id!r}")
            continue
        if transition_id in seen_transitions:
            errors.append(
                f"gate {gate_id!r}: duplicate gate on transition {transition_id!r} "
                f"(already gated by {seen_transitions[transition_id]!r})"
            )
            continue
        seen_transitions[transition_id] = gate_id
        gated_transition_ids.add(transition_id)
        transition = transition_index[transition_id]
        if not _iter_guards(transition):
            errors.append(f"gate {gate_id!r}: referenced transition {transition_id!r} has no guard")

    outer = chart.get("outer")
    if isinstance(outer, Mapping):
        terminals = set(_as_str_list(outer.get("terminals")))
        transitions = outer.get("transitions", [])
        if isinstance(transitions, list):
            for transition in transitions:
                if not isinstance(transition, Mapping):
                    continue
                tid = transition.get("id")
                if not isinstance(tid, str):
                    continue
                for dest in _targets(transition):
                    if dest in terminals and tid not in gated_transition_ids:
                        errors.append(f"ungated inbound transition {tid!r} to closed-terminal {dest!r}")
    return errors


# Backward-compatible alias for callers still using the old property (c) name.
check_gate_bijection = check_gate_injectivity


def _child_state_refs_from_guard(guard: Mapping[str, Any]) -> list[str]:
    refs: list[str] = []
    for key in ("child_evidence_sources", "child_state_refs"):
        raw = guard.get(key)
        if isinstance(raw, list):
            refs.extend(item for item in raw if isinstance(item, str))
    return refs


def check_parent_guard_contract(chart: Mapping[str, Any]) -> list[str]:
    """Property (d): terminal set cover + terminals-only refs (encoding fields only).

    Scope (honest): only the documented encoding fields child_evidence_sources and
    child_state_refs are treated as cross-level refs. Checks: (i) refs ⊆ child
    terminals; (ii) every child terminal appears ≥1 time across outer guards;
    (iii) unknown keys on outer transitions/guards are rejected (blocks alternate
    child-state channels outside the two-field encoding). Does not claim full
    design-note §2 "no parent may read child-internal state" semantic enforcement,
    nor a 1:1 terminal↔predicate bijection.
    """
    errors: list[str] = []
    child = chart.get("child")
    outer = chart.get("outer")
    if not isinstance(child, Mapping) or not isinstance(outer, Mapping):
        return ["outer and child machines are required for parent-guard contract"]

    child_terminals = set(_as_str_list(child.get("terminals")))
    child_states = set(_as_str_list(child.get("states")))
    if not child_terminals:
        errors.append("child machine has no terminals")

    referenced: set[str] = set()
    transitions = outer.get("transitions", [])
    if not isinstance(transitions, list):
        return errors + ["outer transitions must be a list"]

    for transition in transitions:
        if not isinstance(transition, Mapping):
            continue
        tid = transition.get("id", "<unknown>")
        # Unknown-key scan: only schema keys allowed. Child state names are never
        # schema keys, so a key equal to a child state is rejected here as well.
        for key in transition:
            if key not in _TRANSITION_SCHEMA_KEYS:
                detail = " matches child state name" if key in child_states else ""
                errors.append(
                    f"outer transition {tid!r}: unknown key {key!r}{detail} "
                    f"(only schema keys {sorted(_TRANSITION_SCHEMA_KEYS)} allowed)"
                )
        for guard in _iter_guards(transition):
            for key in guard:
                if key not in _GUARD_SCHEMA_KEYS:
                    detail = " matches child state name" if key in child_states else ""
                    errors.append(
                        f"outer transition {tid!r}: unknown guard key {key!r}{detail} "
                        f"(cross-level refs only via child_evidence_sources / "
                        f"child_state_refs; schema keys {sorted(_GUARD_SCHEMA_KEYS)})"
                    )
            for ref in _child_state_refs_from_guard(guard):
                if ref not in child_states:
                    errors.append(f"outer transition {tid!r}: child ref {ref!r} is not a child state")
                    continue
                if ref not in child_terminals:
                    errors.append(
                        f"outer transition {tid!r}: parent guard references non-terminal "
                        f"child state {ref!r} (only terminals {sorted(child_terminals)} allowed)"
                    )
                    continue
                referenced.add(ref)

    for terminal in sorted(child_terminals):
        if terminal not in referenced:
            errors.append(f"child terminal {terminal!r} never appears in any outer guard evidence source")
    return errors


def check_nested_region(chart: Mapping[str, Any]) -> list[str]:
    """Nested-region consistency: child_machine id, parent_states membership, exit evidence."""
    errors: list[str] = []
    outer = chart.get("outer")
    child = chart.get("child")
    if not isinstance(outer, Mapping):
        return ["outer machine required for nested_region check"]
    if not isinstance(child, Mapping):
        return ["child machine required for nested_region check"]

    region = outer.get("nested_region")
    if region is None:
        return []
    if not isinstance(region, Mapping):
        return ["outer.nested_region must be an object"]

    child_id = child.get("id")
    declared_child = region.get("child_machine")
    if not isinstance(declared_child, str):
        errors.append("nested_region.child_machine must be a string")
    elif not isinstance(child_id, str) or declared_child != child_id:
        errors.append(f"nested_region.child_machine {declared_child!r} does not match child.id {child_id!r}")

    outer_states = set(_as_str_list(outer.get("states")))
    parent_states = _as_str_list(region.get("parent_states"))
    parent_set = set(parent_states)
    for state in parent_states:
        if state not in outer_states:
            errors.append(f"nested_region.parent_states member {state!r} is not in outer.states[]")

    child_terminals = set(_as_str_list(child.get("terminals")))
    transitions = outer.get("transitions", [])
    if not isinstance(transitions, list) or not parent_set:
        return errors

    for transition in transitions:
        if not isinstance(transition, Mapping):
            continue
        tid = transition.get("id", "<unknown>")
        src = transition.get("from")
        if not isinstance(src, str) or src not in parent_set:
            continue
        dests = _targets(transition)
        leaves = [d for d in dests if d not in parent_set]
        if not leaves:
            continue
        # Leaving the in-flight region requires child-terminal evidence on the guard.
        evidence: set[str] = set()
        for guard in _iter_guards(transition):
            evidence.update(_child_state_refs_from_guard(guard))
        if not evidence:
            errors.append(
                f"outer transition {tid!r}: leaves nested_region parent_states "
                f"toward {leaves!r} without child_evidence_sources / child_state_refs"
            )
            continue
        non_terminal = sorted(evidence - child_terminals)
        if non_terminal:
            errors.append(
                f"outer transition {tid!r}: nested-region exit evidence includes non-terminals {non_terminal}"
            )
    return errors


def check_evidence_classes(chart: Mapping[str, Any]) -> list[str]:
    """Property (e): every guard evidence_class is in the grounded set.

    If the chart declares allowed_evidence_classes, guards are checked against
    intersection(declared, global floor). Declared entries outside the global
    floor are reported as errors.
    """
    errors: list[str] = []
    declared = chart.get("allowed_evidence_classes")
    allowed = set(ALLOWED_EVIDENCE_CLASSES)
    if isinstance(declared, list):
        declared_set = {item for item in declared if isinstance(item, str)}
        for item in declared_set:
            if item not in ALLOWED_EVIDENCE_CLASSES:
                errors.append(f"chart allowed_evidence_classes includes non-grounded class {item!r}")
        # Enforce declared ∩ global for guard checks (subset is intentional).
        if declared_set:
            allowed = declared_set & set(ALLOWED_EVIDENCE_CLASSES)

    for key in ("outer", "child"):
        machine = chart.get(key)
        if not isinstance(machine, Mapping):
            continue
        machine_id = machine.get("id", key)
        transitions = machine.get("transitions", [])
        if not isinstance(transitions, list):
            continue
        for transition in transitions:
            if not isinstance(transition, Mapping):
                continue
            tid = transition.get("id", "<unknown>")
            for guard in _iter_guards(transition):
                evidence_class = guard.get("evidence_class")
                if not isinstance(evidence_class, str):
                    errors.append(f"{machine_id} transition {tid!r}: guard missing evidence_class")
                    continue
                if evidence_class not in allowed:
                    errors.append(
                        f"{machine_id} transition {tid!r}: evidence_class "
                        f"{evidence_class!r} not in grounded set "
                        f"{sorted(ALLOWED_EVIDENCE_CLASSES)}"
                    )
    return errors


def check_guard_shapes(chart: Mapping[str, Any]) -> list[str]:
    """``guard`` is an object or null and ``guards`` a list of objects; ``_iter_guards`` drops any other shape.

    An absent or null ``guard``, an absent ``guards`` and ``"guards": []`` mean unguarded. Anything else that is
    not an object would be dropped and the transition would render and gate as unguarded, so it is an error here.
    """
    errors: list[str] = []
    for key in ("outer", "child"):
        machine = chart.get(key)
        if not isinstance(machine, Mapping):
            continue
        machine_id = machine.get("id", key)
        transitions = machine.get("transitions", [])
        if not isinstance(transitions, list):
            continue
        for transition in transitions:
            if not isinstance(transition, Mapping):
                continue
            where = f"{machine_id} transition {transition.get('id', '<unknown>')!r}"
            single = transition.get("guard")
            if single is not None and not isinstance(single, dict):
                errors.append(f"{where}: guard must be an object or null, got {type(single).__name__}")
            if "guards" not in transition:
                continue
            multi = transition["guards"]
            if not isinstance(multi, list):
                errors.append(f"{where}: guards must be a list, got {type(multi).__name__}")
                continue
            for index, item in enumerate(multi):
                if not isinstance(item, dict):
                    errors.append(f"{where}: guards[{index}] must be an object, got {type(item).__name__}")
    return errors


def check_guard_predicate_ids(chart: Mapping[str, Any]) -> list[str]:
    """Every guard names its predicate: ``predicate_id`` is an identifier, so no invisible or blank id renders."""
    errors: list[str] = []
    for key in ("outer", "child"):
        machine = chart.get(key)
        if not isinstance(machine, Mapping):
            continue
        machine_id = machine.get("id", key)
        transitions = machine.get("transitions", [])
        if not isinstance(transitions, list):
            continue
        for transition in transitions:
            if not isinstance(transition, Mapping):
                continue
            tid = transition.get("id", "<unknown>")
            for guard in _iter_guards(transition):
                predicate_id = guard.get("predicate_id")
                if not (isinstance(predicate_id, str) and _IDENTIFIER.fullmatch(predicate_id)):
                    errors.append(
                        f"{machine_id} transition {tid!r}: guard predicate_id must be an identifier matching "
                        f"{_IDENTIFIER.pattern}, got {predicate_id!r}"
                    )
    return errors


def check_chart_ids(chart: Mapping[str, Any], *, machines: Sequence[str] = MACHINE_KEYS) -> list[str]:
    """Every chart name is an identifier like ``predicate_id``, so no invisible or odd-shaped name renders or matches.

    Covers the chart's own ``id``, machine ``id``, ``states``, ``initial``, ``terminals``, ``projection`` keys,
    transition ``id``/``from``/``event``/``to``, self-transition ``state``/``event``, ``nested_region``
    ``id``/``parent_states``/``child_machine`` and gate ``id``/``transition_id``. Absence and membership stay with the hygiene,
    nested-region and gate checks (a missing chart ``id`` or ``version`` with check_machine_hygiene).
    """
    errors: list[str] = []

    def check(where: str, name: str, value: object) -> None:
        if not (isinstance(value, str) and _IDENTIFIER.fullmatch(value)):
            errors.append(f"{where}: {name} must be an identifier matching {_IDENTIFIER.pattern}, got {value!r}")

    def check_fields(where: str, owner: Mapping[str, Any], scalars: Sequence[str], lists: Sequence[str]) -> None:
        for name in scalars:
            if name in owner:
                check(where, name, owner[name])
        for name in lists:
            if isinstance(owner.get(name), list):
                for index, item in enumerate(owner[name]):
                    check(where, f"{name}[{index}]", item)

    check_fields("chart", chart, ("id",), ())
    for key in machines:
        machine = chart.get(key)
        if not isinstance(machine, Mapping):
            continue
        check_fields(key, machine, ("id",), ())
        machine_id = machine.get("id")
        where = machine_id if isinstance(machine_id, str) and _IDENTIFIER.fullmatch(machine_id) else key
        check_fields(where, machine, ("initial",), ("states", "terminals"))
        projection = machine.get("projection")
        if isinstance(projection, Mapping):
            for state in projection:
                check(where, "projection key", state)
        region = machine.get("nested_region")
        if isinstance(region, Mapping):
            check_fields(f"{where} nested_region", region, ("id", "child_machine"), ("parent_states",))
        self_transitions = machine.get("self_transitions")
        if isinstance(self_transitions, list):
            for index, entry in enumerate(self_transitions):
                if isinstance(entry, Mapping):
                    check_fields(f"{where} self_transitions[{index}]", entry, ("state", "event"), ())
        transitions = machine.get("transitions")
        if not isinstance(transitions, list):
            continue
        for transition in transitions:
            if not isinstance(transition, Mapping):
                continue
            to_list = isinstance(transition.get("to"), list)
            check_fields(
                f"{where} transition {transition.get('id', '<unknown>')!r}",
                transition,
                ("id", "from", "event") if to_list else ("id", "from", "event", "to"),
                ("to",) if to_list else (),
            )
    gates = chart.get("gates")
    if isinstance(gates, list):
        for index, gate in enumerate(gates):
            if isinstance(gate, Mapping):
                check_fields(f"gates[{index}]", gate, ("id", "transition_id"), ())
    return errors


def validate_machine(chart: Mapping[str, Any], machine: str) -> ConformanceReport:
    """Check one named machine's graph and identifiers, without parent/child contracts.

    Initial-state and terminal reachability use only the supplied transitions;
    admission and guard evaluation remain the caller's responsibility.
    """
    errors: list[str] = []
    for check in (check_machine_hygiene, check_terminal_reachability, check_reachability, check_chart_ids):
        errors.extend(check(chart, machines=(machine,)))
    return ConformanceReport(ok=not errors, errors=errors)


def validate_chart(chart: Mapping[str, Any]) -> ConformanceReport:
    """Run conformance properties; return a structured report."""
    errors: list[str] = []
    errors.extend(check_machine_hygiene(chart))
    errors.extend(check_terminal_reachability(chart))
    errors.extend(check_reachability(chart))
    errors.extend(check_gate_injectivity(chart))
    errors.extend(check_parent_guard_contract(chart))
    errors.extend(check_nested_region(chart))
    errors.extend(check_evidence_classes(chart))
    errors.extend(check_guard_shapes(chart))
    errors.extend(check_guard_predicate_ids(chart))
    errors.extend(check_chart_ids(chart))
    return ConformanceReport(ok=not errors, errors=errors)


def validate_chart_or_raise(chart: Mapping[str, Any]) -> ConformanceReport:
    report = validate_chart(chart)
    report.raise_if_failed()
    return report


def validate_shipped_chart() -> ConformanceReport:
    return validate_chart(load_chart())


__all__ = [
    "ALLOWED_EVIDENCE_CLASSES",
    "ChartUnavailable",
    "ConformanceError",
    "ConformanceReport",
    "IllegalTransition",
    "MACHINE_KEYS",
    "assert_transition",
    "assert_validation_transition",
    "lane_status_requested_event",
    "chart_path",
    "check_chart_ids",
    "check_evidence_classes",
    "check_gate_bijection",
    "check_gate_injectivity",
    "check_guard_predicate_ids",
    "check_guard_shapes",
    "check_machine_hygiene",
    "check_nested_region",
    "check_parent_guard_contract",
    "check_reachability",
    "check_terminal_reachability",
    "load_chart",
    "load_runtime_chart",
    "render_mermaid",
    "validate_chart",
    "validate_chart_or_raise",
    "validate_machine",
    "validate_shipped_chart",
]
