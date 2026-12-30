"""Classify every offload pass outcome for design D2.

Unknown outcomes fail closed as verdicts and consume review budget.
"""

from collections.abc import Mapping
from enum import Enum
from types import MappingProxyType

from workbay_orchestrator_mcp.orchestration.offload_pass import OffloadOutcome
from workbay_orchestrator_mcp.orchestration.preflight_attestation import STALE_WORKER_CONFIGURATION_REASON


class PassOutcomeClass(str, Enum):
    """Whether a pass stopped on infrastructure, was judged, or is unfinished."""

    INFRA_STOP = "infra_stop"
    VERDICT = "verdict"
    PENDING = "pending"


OUTCOME_CLASS: Mapping[str, PassOutcomeClass] = MappingProxyType({
    OffloadOutcome.HANDOFF_READY.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.REVIEW_COMPLETE.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.ESCALATED.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.NEEDS_GUIDANCE.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.RATE_LIMITED.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.TRANSPORT_FAILURE.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.COMPLETED_UNREVIEWED.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.NO_ACTIONABLE_WORK.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.UNCOMMITTED_WORK.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.TOKEN_BUDGET_EXCEEDED.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.TIMEOUT.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.ERROR.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.STILL_RUNNING.value: PassOutcomeClass.PENDING,
    OffloadOutcome.LANE_NOT_FOUND.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.SELF_VERIFY_FAILED.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.SELF_VERIFY_INCONCLUSIVE.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.COMPOSER_VIOLATION_QUARANTINED.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.CHECKPOINT.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.SERVER_STALE_RESTART_REQUIRED.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.REMOTE_JOB_PENDING.value: PassOutcomeClass.PENDING,
    OffloadOutcome.ADMISSION_DEFERRED.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.ADMISSION_REFUSED.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.DISPATCH_REFUSED.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.REMOTE_REQUIRED.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.WORKTREE_UNRECOVERABLE.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.WORKTREE_CLAIM_HELD.value: PassOutcomeClass.INFRA_STOP,
    OffloadOutcome.CEREMONY_FAILED.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.REVIEW_INCOMPLETE.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.VERIFICATION_FAILED.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.VERIFICATION_SKIPPED.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.VERIFICATION_HARNESS_ERROR.value: PassOutcomeClass.VERDICT,
    OffloadOutcome.GUIDANCE_CONTRACT_INVALID.value: PassOutcomeClass.VERDICT,
})

# The single authoritative allow-list of typed remote_agent.sh pre-model
# refusals (issue #65): every exit-78 producer cause plus the exit-7
# (_RC_POLICY_REFUSED) boundary-runtime verdicts of _boundary_runtime_resolve.
# The remote adapter reads this set lazily (never a local shadow) and stamps an
# unlisted reason as the generic one, so a reason it emits can never fall
# through to a charged VERDICT here [SECD-05].
REMOTE_PRE_MODEL_REFUSAL_REASONS: frozenset[str] = frozenset({
    # exit 78
    "remote_companion_config_missing",
    "remote_flock_unavailable",
    "remote_snapshot_refusal",
    "remote_host_unconfigured",
    "remote_production_history_unavailable",
    "remote_production_context_runtime_missing",
    "remote_reservation_reader_unavailable",
    "remote_vm_linger_disabled",
    "remote_pre_model_refusal",
    # exit 78: the local source push failed before any job publication
    "remote_source_push_failed",
    # detached submit: the job intent was never recorded, so nothing was sent
    "remote_job_intent_not_recorded",
    "submit_input_unreadable",
    # detached submit: collection lock unavailable after closing own before_send intent
    "remote_collection_lock_unavailable",
    "remote_job_never_sent",
    # exit 7: boundary runtime verdicts
    "remote_boundary_runtime_version_mismatch",
    "remote_boundary_protocol_incompatible",
    "remote_boundary_runtime_missing",
    "remote_boundary_pin_conflicts_lane_source",
})

INFRA_REFUSAL_REASONS: frozenset[str] = REMOTE_PRE_MODEL_REFUSAL_REASONS | frozenset({
    STALE_WORKER_CONFIGURATION_REASON,
    "catalogue_unavailable",
    "provider_model_refused",
})


def remote_pre_model_refusal_reason(raw_payload: object) -> str | None:
    """Read the adapter's typed transport refusal for review-cycle settlement.

    Fail-closed on shape: only an adapter-stamped pre-model transport stop
    whose refusal and failure reasons agree on an allow-listed reason counts.
    """
    if (
        not isinstance(raw_payload, dict)
        or raw_payload.get("pre_model_stop") is not True
        or raw_payload.get("transport_failure") is not True
    ):
        return None
    reason = raw_payload.get("refusal_reason")
    if (
        isinstance(reason, str)
        and reason in REMOTE_PRE_MODEL_REFUSAL_REASONS
        and reason == raw_payload.get("failure_reason")
    ):
        return reason
    return None


def classify_pass_outcome(outcome: str, *, refusal_reason: str | None = None) -> PassOutcomeClass:
    """Apply pre-spawn infrastructure refusals before the fail-closed lookup."""
    if refusal_reason in INFRA_REFUSAL_REASONS:
        return PassOutcomeClass.INFRA_STOP
    return OUTCOME_CLASS.get(outcome, PassOutcomeClass.VERDICT)
