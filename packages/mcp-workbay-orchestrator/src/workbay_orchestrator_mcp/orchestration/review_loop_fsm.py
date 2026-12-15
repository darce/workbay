"""Pure review loop transitions for a caller that persists state and applies effects."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Literal, get_args

from workbay_protocol.validation_contract import ValidationPolicy, ValidationStatus

ReviewLoopPhase = Literal[
    "idle", "executing", "validating", "reviewing", "paused_by_operator", "converged", "escalated", "verifier_blocked"
]
ReviewLoopEventKind = Literal[
    "start",
    "execution_completed",
    "validation_completed",
    "review_completed",
    "retry",
    "timeout",
    "compaction",
    "operator_pause",
    "operator_resume",
    "operator_override",
    "operator_abort",
]
EscalationReason = Literal["review_gate_limit", "retry_limit", "repeated_findings", "oracle_tampered", "operator_abort"]
ReviewLoopDispatchKind = Literal["execute", "validate", "review"]


@dataclass(frozen=True)
class ReviewLoopDispatch:
    kind: ReviewLoopDispatchKind
    operation_id: str


ReviewLoopEffect = (
    ReviewLoopDispatch
    | Literal[
        "pause", "resume", "converged", "escalated", "verifier_blocked", "advisory_unreproduced", "ignored_stale_event"
    ]
)
_DISPATCH_PHASES: dict[ReviewLoopDispatchKind, ReviewLoopPhase] = {
    "execute": "executing",
    "validate": "validating",
    "review": "reviewing",
}
_OPERATION_EVENTS = ("execution_completed", "validation_completed", "review_completed", "timeout")
_PAUSABLE_PHASES = ("executing", "reviewing", "verifier_blocked")


@dataclass(frozen=True)
class ExecutableCounterexample:
    """A replay command and exit status supplied by the evidence producer."""

    argv: tuple[str, ...]
    exit_code: int

    @property
    def reproduced(self) -> bool:
        return (
            type(self.exit_code) is int
            and self.exit_code == 1
            and isinstance(self.argv, tuple)
            and bool(self.argv)
            and all(isinstance(arg, str) and "\x00" not in arg for arg in self.argv)
            and bool(self.argv[0].strip())
        )


@dataclass(frozen=True)
class ReviewLoopState:
    phase: ReviewLoopPhase = "idle"
    policy: ValidationPolicy = field(default_factory=ValidationPolicy)
    max_retries: int = 2
    retries: int = 0
    review_gates: int = 0
    last_blocking_fingerprints: frozenset[str] = frozenset()
    escalation_reason: EscalationReason | None = None
    paused_from: ReviewLoopPhase | None = None
    active_operation_id: str | None = None
    operation_sequence: int = 0

    def __post_init__(self) -> None:
        if type(self.max_retries) is not int or self.max_retries < 0:
            raise ValueError("max_retries must be a nonnegative integer")
        if type(self.retries) is not int or not 0 <= self.retries <= self.max_retries:
            raise ValueError("retries must be within the retry budget")
        if type(self.review_gates) is not int or not 0 <= self.review_gates <= self.policy.max_review_gates:
            raise ValueError("review_gates must be within the review gate budget")
        if type(self.operation_sequence) is not int or self.operation_sequence < 0:
            raise ValueError("operation_sequence must be a nonnegative integer")
        if (self.phase == "paused_by_operator") != (self.paused_from is not None):
            raise ValueError("a paused loop needs its prior phase")
        if self.phase == "paused_by_operator" and self.paused_from not in _PAUSABLE_PHASES:
            raise ValueError("invalid prior phase for a paused loop")
        effective = self.paused_from if self.phase == "paused_by_operator" else self.phase
        if effective not in get_args(ReviewLoopPhase):
            raise ValueError("invalid review phase")
        if effective in _DISPATCH_PHASES.values():
            if self.operation_sequence == 0 or self.active_operation_id != str(self.operation_sequence):
                raise ValueError("an active phase requires its latest operation ID")
        elif self.active_operation_id is not None:
            raise ValueError("an inactive phase cannot own an operation")
        if effective == "reviewing" and not self.review_gates:
            raise ValueError("a review must consume a gate")
        # Legacy operator aborts were stored as escalated with no reason.
        if self.escalation_reason is not None and (
            effective != "escalated" or self.escalation_reason not in get_args(EscalationReason)
        ):
            raise ValueError("invalid escalation reason for review phase")


@dataclass(frozen=True)
class ReviewLoopEvent:
    kind: ReviewLoopEventKind
    validation_status: ValidationStatus | None = None
    verdict: Literal["pass", "hold"] | None = None
    counterexample: ExecutableCounterexample | None = None
    finding_fingerprints: frozenset[str] = frozenset()
    operation_id: str | None = None


@dataclass(frozen=True)
class ReviewLoopTransition:
    state: ReviewLoopState
    effects: tuple[ReviewLoopEffect, ...] = ()


def _dispatch(state: ReviewLoopState, kind: ReviewLoopDispatchKind) -> ReviewLoopTransition:
    sequence = state.operation_sequence + 1
    operation_id = str(sequence)
    dispatched = replace(
        state, phase=_DISPATCH_PHASES[kind], active_operation_id=operation_id, operation_sequence=sequence
    )
    return ReviewLoopTransition(dispatched, (ReviewLoopDispatch(kind, operation_id),))


def _escalate(state: ReviewLoopState, reason: EscalationReason) -> ReviewLoopTransition:
    return ReviewLoopTransition(
        replace(state, phase="escalated", paused_from=None, escalation_reason=reason, active_operation_id=None),
        ("escalated",),
    )


def _block_verifier(state: ReviewLoopState) -> ReviewLoopTransition:
    return ReviewLoopTransition(
        replace(state, phase="verifier_blocked", active_operation_id=None), ("verifier_blocked",)
    )


def _retry(state: ReviewLoopState) -> ReviewLoopTransition:
    if state.retries >= state.max_retries:
        return _escalate(state, "retry_limit")
    return _dispatch(replace(state, retries=state.retries + 1, escalation_reason=None), "execute")


def _after_validation(state: ReviewLoopState, status: ValidationStatus | None) -> ReviewLoopTransition:
    if status == "fail":
        return _retry(state)
    if status == "oracle_tampered":
        return _escalate(state, "oracle_tampered")
    if status != "pass":
        return _block_verifier(state)
    if state.review_gates >= state.policy.max_review_gates:
        return _escalate(state, "review_gate_limit")
    return _dispatch(replace(state, review_gates=state.review_gates + 1), "review")


def _after_review(state: ReviewLoopState, event: ReviewLoopEvent) -> ReviewLoopTransition:
    if event.verdict == "pass":
        return ReviewLoopTransition(replace(state, phase="converged", active_operation_id=None), ("converged",))
    if event.verdict != "hold":
        return _block_verifier(state)
    if state.policy.require_counterexample_to_hold and not (event.counterexample and event.counterexample.reproduced):
        return ReviewLoopTransition(
            replace(state, phase="converged", active_operation_id=None), ("advisory_unreproduced", "converged")
        )

    previous = state.last_blocking_fingerprints
    current = frozenset(event.finding_fingerprints)
    updated = replace(state, last_blocking_fingerprints=current)
    union = previous | current
    # Compare the Jaccard overlap at the inclusive 50% boundary with exact integers.
    if union and 2 * len(previous & current) >= len(union):
        return _escalate(updated, "repeated_findings")
    return _retry(updated)


def transition_review_loop(state: ReviewLoopState, event: ReviewLoopEvent) -> ReviewLoopTransition:
    """Apply one event to the latest persisted state and describe its effects.

    Dispatch IDs increase within a loop. The caller echoes the ID on the
    completion or timeout event. Resume keeps the same outstanding operation.
    """
    if (
        event.kind in _OPERATION_EVENTS
        and state.active_operation_id is not None
        and event.operation_id != state.active_operation_id
    ):
        return ReviewLoopTransition(state, ("ignored_stale_event",))
    if event.kind == "operator_abort" and state.phase in ("paused_by_operator", "verifier_blocked"):
        return _escalate(replace(state, phase=state.paused_from or state.phase, paused_from=None), "operator_abort")
    if state.phase == "paused_by_operator":
        if event.kind == "operator_resume" and state.paused_from is not None:
            return ReviewLoopTransition(replace(state, phase=state.paused_from, paused_from=None), ("resume",))
        return ReviewLoopTransition(state)
    if event.kind == "operator_pause" and state.phase in _PAUSABLE_PHASES:
        return ReviewLoopTransition(replace(state, phase="paused_by_operator", paused_from=state.phase), ("pause",))
    if event.kind == "timeout" and state.phase in ("executing", "validating", "reviewing"):
        return _block_verifier(state)

    match (state.phase, event.kind):
        case ("idle", "start"):
            return _dispatch(state, "execute")
        case ("executing", "execution_completed"):
            return _dispatch(state, "validate")
        case ("validating", "validation_completed"):
            return _after_validation(state, event.validation_status)
        case ("reviewing", "review_completed"):
            return _after_review(state, event)
        case ("verifier_blocked", "retry"):
            return _retry(state)
        case ("escalated", "operator_override") if state.escalation_reason == "repeated_findings":
            return _retry(state)
        case _:
            return ReviewLoopTransition(state)
