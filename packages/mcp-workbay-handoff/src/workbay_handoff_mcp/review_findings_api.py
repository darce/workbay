from __future__ import annotations

from typing import Annotated, Any, Literal, cast

from pydantic import BaseModel, Field, TypeAdapter

from . import read_budget as read_budget_module
from .api_contract_shared import ActorParam, TaskRefParam, dump_actor
from .core import ReviewFindingDetails
from .read_budget import (
    VALID_POLICIES,
    InvalidWriteProjectionError,
    UnknownBudgetPolicyError,
    WriteBudgetTooSmallError,
    validate_write_shape_inputs,
)
from .review_findings import (
    BatchFindingItem,
    batch_record_review_findings,
    list_review_findings,
    merge_review_findings,
    record_review_finding,
)
from .review_findings import (
    integrate_review_findings as _integrate_review_findings,
)
from .review_findings import (
    reanchor_review_finding as _reanchor_review_finding,
)
from .review_findings import (
    repair_review_finding_provenance as _repair_review_finding_provenance,
)
from .review_findings import (
    resolve_review_findings as _resolve_review_findings,
)
from .review_findings import (
    update_review_finding as _update_review_finding,
)
from .review_findings_queries import (
    apply_reviewer_scratch_findings_gc,
    collect_stale_nonscratch_open_findings,
    reconcile_reviewer_scratch_findings_gc,
)
from .review_findings_recording import load_stored_batch_receipt
from .shared_primitives import (
    MAX_RESOLUTION_NOTES_LENGTH,
    MAX_VERIFICATION_EVIDENCE_LENGTH,
    _envelope,
    _normalize_optional_text,
)
from .structured_rejections import (
    rejection_resolution_notes_max_length,
    rejection_verification_evidence_max_length,
)


class ReviewFindingDetailsInput(BaseModel):
    line_start: Annotated[int | None, Field(description="Optional 1-based start line for the finding.")] = None
    line_end: Annotated[int | None, Field(description="Optional 1-based end line for the finding.")] = None
    fix: Annotated[str | None, Field(description="Optional suggested fix text.")] = None


class ReviewFindingBatchItemInput(BaseModel):
    failure_scenario: str | None = None
    impact_reason: str | None = None
    finding_id: Annotated[str, Field(description="Stable finding identifier to persist or reopen.")]
    severity: Annotated[Literal["high", "medium", "low"], Field(description="Finding severity.")]
    file_path: Annotated[str, Field(description="Workspace-relative file path for the finding.")]
    description: Annotated[str, Field(description="Human-readable finding description.")]
    review_mode: Annotated[
        Literal["branch", "release_audit", "planning"] | None,
        Field(description="Optional review mode label for the finding."),
    ] = None
    details: Annotated[
        ReviewFindingDetailsInput | None,
        Field(description="Optional structured line/fix metadata for the finding."),
    ] = None
    impact: Annotated[
        Literal["blocking", "follow_up"] | None,
        Field(
            description=(
                "Optional review scope v2 impact. blocking holds a success verdict on a realistic "
                "path; follow_up is recorded as a tracked follow-up and never holds it."
            )
        ),
    ] = None
    origin: Annotated[
        Literal["introduced", "listed_open", "pre_existing"] | None,
        Field(description="Optional review scope v2 origin: introduced, listed_open, or pre_existing."),
    ] = None


class ReviewFindingsRecordOp(BaseModel):
    failure_scenario: str | None = None
    impact_reason: str | None = None
    operation: Literal["record"]
    session: Annotated[str, Field(description="Session identifier for the review-finding write.")]
    finding_id: Annotated[str, Field(description="Stable finding identifier to persist or reopen.")]
    severity: Annotated[Literal["high", "medium", "low"], Field(description="Finding severity.")]
    file_path: Annotated[str, Field(description="Workspace-relative file path for the finding.")]
    description: Annotated[str, Field(description="Human-readable finding description.")]
    details: Annotated[
        ReviewFindingDetailsInput | None,
        Field(description="Optional structured line/fix metadata for the finding."),
    ] = None
    actor: ActorParam = None
    task_ref: TaskRefParam = None
    review_mode: Annotated[
        Literal["branch", "release_audit", "planning"] | None,
        Field(description="Optional review mode label for the finding."),
    ] = None
    impact: Annotated[
        Literal["blocking", "follow_up"] | None,
        Field(
            description=(
                "Optional review scope v2 impact. blocking holds a success verdict on a realistic "
                "path; follow_up is recorded as a tracked follow-up and never holds it."
            )
        ),
    ] = None
    origin: Annotated[
        Literal["introduced", "listed_open", "pre_existing"] | None,
        Field(description="Optional review scope v2 origin: introduced, listed_open, or pre_existing."),
    ] = None


class ReviewFindingsBatchRecordOp(BaseModel):
    operation: Literal["batch_record"]
    session: Annotated[str, Field(description="Session identifier for the batch review-finding write.")]
    findings: Annotated[
        list[ReviewFindingBatchItemInput],
        Field(description="One or more review findings to write atomically."),
    ]
    actor: ActorParam = None
    task_ref: TaskRefParam = None
    event_id: Annotated[
        str | None,
        Field(description="Optional projection event id. Duplicate event ids are accepted as idempotent no-ops."),
    ] = None
    detail: Annotated[
        str | None,
        Field(description="Optional write-receipt detail. identity keeps committed ids only."),
    ] = None
    fields: Annotated[
        str | None,
        Field(description="Optional comma-separated write-receipt projection."),
    ] = None
    response_budget_bytes: Annotated[
        int | None,
        Field(description="Optional UTF-8 budget for the write receipt envelope."),
    ] = None
    budget_policy: Annotated[
        str | None,
        Field(description="Optional budget policy: warn, auto_summary, or fail."),
    ] = None


class ReviewFindingsUpdateOp(BaseModel):
    failure_scenario: str | None = None
    impact_reason: str | None = None
    operation: Literal["update"]
    status: Annotated[
        Literal[
            "open",
            "fixed",
            "deferred",
            "wontfix",
            "resolved_on_branch",
            "integrated",
            "superseded",
        ],
        Field(
            description=(
                "New finding status to apply. Note: 'integrated' is integrate-managed and "
                "rejected on direct write (use operation='integrate'), and 'superseded' is "
                "merge-managed and rejected on direct write (use operation='merge' with "
                "retire_sources). 'resolved_on_branch' is write-derived from 'fixed' when "
                "the lifecycle feature flag is on."
            ),
        ),
    ]
    finding_id: Annotated[str | None, Field(description="Stable finding identifier to update.")] = None
    finding_db_id: Annotated[int | None, Field(description="Numeric finding id to update.")] = None
    resolution_notes: Annotated[
        str | None,
        Field(
            description=(
                f"Optional notes describing how the finding was resolved or dispositioned. "
                f"Max {MAX_RESOLUTION_NOTES_LENGTH} characters (pre-server named rejection)."
            ),
            max_length=MAX_RESOLUTION_NOTES_LENGTH,
        ),
    ] = None
    reopen_reason: Annotated[
        str | None,
        Field(description="Required when moving a non-open finding back to open."),
    ] = None
    impact: Annotated[
        Literal["blocking", "follow_up"] | None,
        Field(
            description=(
                "Optional review scope v2 impact. blocking holds a success verdict on a realistic "
                "path; follow_up is recorded as a tracked follow-up and never holds it. Omit to keep."
            )
        ),
    ] = None
    origin: Annotated[
        Literal["introduced", "listed_open", "pre_existing"] | None,
        Field(description="Optional review scope v2 origin. Omit to keep the stored origin."),
    ] = None
    task_ref: TaskRefParam = None
    session: Annotated[str | None, Field(description="Optional session identifier for the update.")] = None
    actor: ActorParam = None
    verified_commit_sha: Annotated[
        str | None,
        Field(description="Optional commit SHA that verified a fixed finding."),
    ] = None
    verification_evidence: Annotated[
        str | None,
        Field(
            description=(
                f"Optional verification evidence used when closing a finding as fixed. "
                f"Max {MAX_VERIFICATION_EVIDENCE_LENGTH} characters after trim "
                f"(authoritative pre-server named rejection; pydantic Field maxLength is a "
                f"coarse raw-payload outer bound and may reject trailing whitespace that "
                f"would normalize under the stored cap)."
            ),
            # Coarse raw-payload bound only. Authoritative length is measured on the
            # normalized (stripped) form in _pre_server_verification_evidence_rejection
            # and on the server write path — see CAP-RAW-VS-STRIP-LENGTH-DISAGREE.
            max_length=MAX_VERIFICATION_EVIDENCE_LENGTH,
        ),
    ] = None


class ReviewFindingsResolveOp(BaseModel):
    operation: Literal["resolve"]
    task_ref: TaskRefParam = None
    session: Annotated[str | None, Field(description="Optional session identifier for resolve-driven updates.")] = None
    finding_ids: Annotated[
        list[str] | None,
        Field(description="Optional explicit finding ids to reconcile. Mutually exclusive with all_open."),
    ] = None
    all_open: Annotated[
        bool,
        Field(description="When true, reconcile all open findings for the resolved task."),
    ] = False
    status: Annotated[
        Literal["fixed", "deferred", "wontfix"] | None,
        Field(
            description=(
                "Optional terminal status for the resolve batch. Default/omitted is the fix-claim path "
                "(classifier + commit ancestry → fixed / resolved_on_branch). "
                "deferred and wontfix are status decisions: ancestry-exempt, rationale-required, "
                "stored verbatim (implementation note S2)."
            ),
        ),
    ] = None
    finding_statuses: Annotated[
        dict[str, Literal["fixed", "deferred", "wontfix"]] | None,
        Field(
            description=(
                "Optional per-finding status overrides (finding_id → fixed|deferred|wontfix). "
                "Use when a single resolve batch mixes fix-claims and status decisions."
            ),
        ),
    ] = None
    resolution_notes: Annotated[
        str | None,
        Field(
            description=(
                f"Optional human-authored resolution notes to apply when descendant fixes are closed, "
                f"or required rationale for deferred/wontfix status decisions. "
                f"Max {MAX_RESOLUTION_NOTES_LENGTH} characters (pre-server named rejection)."
            ),
            max_length=MAX_RESOLUTION_NOTES_LENGTH,
        ),
    ] = None
    notes: Annotated[
        str | None,
        Field(
            description=(
                f"Alias for resolution_notes (status-decision rationale). Max {MAX_RESOLUTION_NOTES_LENGTH} characters."
            ),
            max_length=MAX_RESOLUTION_NOTES_LENGTH,
        ),
    ] = None
    verification_evidence: Annotated[
        str | None,
        Field(
            description=(
                f"Optional verification evidence applied to each fixed finding in the resolve batch. "
                f"Also accepted as rationale for deferred/wontfix status decisions. "
                f"Max {MAX_VERIFICATION_EVIDENCE_LENGTH} characters after trim "
                f"(authoritative pre-server named rejection; pydantic Field maxLength is a "
                f"coarse raw-payload outer bound and may reject trailing whitespace that "
                f"would normalize under the stored cap)."
            ),
            # Coarse raw-payload bound only. Authoritative length is measured on the
            # normalized (stripped) form in _pre_server_verification_evidence_rejection
            # and on the server write path — see CAP-RAW-VS-STRIP-LENGTH-DISAGREE.
            max_length=MAX_VERIFICATION_EVIDENCE_LENGTH,
        ),
    ] = None
    actor: ActorParam = None


class ReviewFindingsRepairProvenanceOp(BaseModel):
    operation: Literal["repair_provenance"]
    session: Annotated[
        str,
        Field(description="Session identifier for the repair audit-trail decision row."),
    ]
    finding_id: Annotated[
        str,
        Field(description="Stable finding identifier of the row whose source branch/commit_sha must be repaired."),
    ]
    expected_branch: Annotated[
        str,
        Field(
            description="The branch currently stored on the row. The repair refuses to apply unless this matches exactly — concurrency / mistake guard."
        ),
    ]
    expected_commit_sha: Annotated[
        str,
        Field(
            description="The commit_sha currently stored on the row (full or abbreviated; auto-expanded). Must match exactly after expansion."
        ),
    ]
    new_branch: Annotated[
        str,
        Field(description="The corrected branch the row should reference."),
    ]
    new_commit_sha: Annotated[
        str,
        Field(
            description="The corrected commit_sha. Validated against the active git repo and auto-expanded to its 40-char form."
        ),
    ]
    reason: Annotated[
        str,
        Field(
            description="At least 20 characters explaining why the original attribution was wrong. Recorded in the audit decision row.",
            min_length=20,
        ),
    ]
    task_ref: TaskRefParam = None
    actor: ActorParam = None


class ReviewFindingsMergeOp(BaseModel):
    operation: Literal["merge"]
    source_task_refs: Annotated[
        list[str],
        Field(
            description=(
                "Non-empty list of source task_refs whose review findings should be merged "
                "into the coordinator target_task_ref. Duplicate entries are deduplicated."
            )
        ),
    ]
    target_task_ref: Annotated[
        str,
        Field(description="Coordinator task_ref under which the merged rows should live."),
    ]
    session: Annotated[
        str | None,
        Field(
            description=(
                "Optional session prefix for merged rows. When omitted, auto-generated "
                "as merge-<target_task_ref>-<utc-ts>."
            )
        ),
    ] = None
    retire_sources: Annotated[
        bool,
        Field(
            description=(
                "When true (default), retire merged source rows to status='superseded' in the "
                "same transaction. Set false for legacy additive-only merge behavior."
            )
        ),
    ] = True
    actor: ActorParam = None


class ReviewFindingsIntegrateOp(BaseModel):
    """internal: lifecycle promotion entry point.

    Distinct from ``operation='reconcile'`` (internal orchestrator
    integrity/dedup). The integrate op promotes ``resolved_on_branch``
    findings whose anchor commit is reachable from ``integration_ref`` HEAD
    to ``status='integrated'``.
    """

    operation: Literal["integrate"]
    task_ref: TaskRefParam = None
    integration_ref: Annotated[
        str,
        Field(description="Git ref representing the integration branch HEAD (default: 'main')."),
    ] = "main"
    actor: ActorParam = None


class ReviewFindingsDispositionOp(BaseModel):
    """Admin disposition for findings on done/archived/orphan task_refs (no live worktree required)."""

    operation: Literal["disposition"]
    task_ref: Annotated[str, Field(description="Task ref owning the finding row.")]
    finding_id: Annotated[str, Field(description="Stable finding identifier to disposition.")]
    status: Annotated[
        Literal["deferred", "wontfix", "fixed"],
        Field(description="Terminal disposition status to apply."),
    ]
    resolution_notes: Annotated[
        str | None,
        Field(
            description=(
                f"Required notes explaining the disposition decision. "
                f"Max {MAX_RESOLUTION_NOTES_LENGTH} characters (pre-server named rejection)."
            ),
            max_length=MAX_RESOLUTION_NOTES_LENGTH,
        ),
    ] = None
    disposition_evidence: Annotated[
        str | None,
        Field(
            description=(
                "Machine-readable provenance (e.g. rename-map entry old→new) recorded into "
                "resolution_notes. implementation note bulk-disposition trail."
            ),
        ),
    ] = None
    verified_commit_sha: Annotated[
        str | None,
        Field(
            description=(
                "Optional commit SHA that verified a fixed disposition. Stored like "
                "resolve/update verified_commit_sha (required for descendant fixed closes)."
            ),
        ),
    ] = None
    actor: ActorParam = None


class ReviewFindingsReanchorOp(BaseModel):
    """Open-preserving file_path rewrite (implementation note re-anchor).

    Status stays ``open``; only the anchor path is corrected. Not a terminal
    disposition — use ``disposition`` for deferred/wontfix/fixed.
    """

    operation: Literal["reanchor"]
    task_ref: Annotated[str, Field(description="Task ref owning the finding row.")]
    finding_id: Annotated[str, Field(description="Stable finding identifier to re-anchor.")]
    file_path: Annotated[
        str,
        Field(description="Corrected workspace-relative file path (open-preserving rewrite)."),
    ]
    expected_file_path: Annotated[
        str | None,
        Field(
            description=(
                "Optional concurrency guard: refuse if live file_path differs from this "
                "expected value (classify-time path)."
            ),
        ),
    ] = None
    resolution_notes: Annotated[
        str | None,
        Field(
            description=(
                f"Optional provenance note (e.g. rename-map evidence). "
                f"Max {MAX_RESOLUTION_NOTES_LENGTH} characters (pre-server named rejection)."
            ),
            max_length=MAX_RESOLUTION_NOTES_LENGTH,
        ),
    ] = None
    actor: ActorParam = None


class ReviewFindingsListOp(BaseModel):
    operation: Literal["list"]
    task_ref: TaskRefParam = None
    status: Annotated[str, Field(description="Finding status filter.")] = "all"
    severity: Annotated[str, Field(description="Finding severity filter.")] = "all"
    limit: Annotated[int, Field(description="Maximum number of findings to return.")] = 100
    offset: Annotated[int, Field(description="Pagination offset.")] = 0
    review_mode: Annotated[
        Literal["branch", "release_audit", "planning"] | None,
        Field(description="Optional review-mode filter."),
    ] = None
    finding_id: Annotated[str | None, Field(description="Optional stable finding identifier lookup.")] = None
    finding_ids: Annotated[
        list[str] | None,
        Field(description="Optional exact finding identifiers to recover as a committed batch."),
    ] = None
    event_id: Annotated[
        str | None,
        Field(description="Optional durable committed-batch receipt token from batch_record."),
    ] = None
    finding_db_id: Annotated[int | None, Field(description="Optional numeric finding id lookup.")] = None
    detail: Annotated[
        Literal["full", "summary"],
        Field(description="Detail level for returned finding rows."),
    ] = "full"


class _ReviewFindingsGcOp(BaseModel):
    apply: Annotated[
        bool,
        Field(strict=True, description="Apply the cleanup. Defaults to previewing the eligible findings."),
    ] = False
    dry_run: Annotated[
        bool,
        Field(strict=True, description="Preview the cleanup even when apply is true."),
    ] = False


class ReviewFindingsScratchGcOp(_ReviewFindingsGcOp):
    """Preview or retire eligible open reviewer-scratch findings."""

    operation: Literal["gc_scratch"]


class ReviewFindingsStaleGcOp(_ReviewFindingsGcOp):
    """Preview or supersede stale non-scratch findings and skip stale next actions."""

    operation: Literal["gc_stale"]
    batch_size: Annotated[
        int,
        Field(description="Maximum number of stale findings to collect or apply in one call.", ge=1),
    ] = 200


ReviewFindingsParam = Annotated[
    ReviewFindingsRecordOp
    | ReviewFindingsBatchRecordOp
    | ReviewFindingsUpdateOp
    | ReviewFindingsResolveOp
    | ReviewFindingsRepairProvenanceOp
    | ReviewFindingsMergeOp
    | ReviewFindingsIntegrateOp
    | ReviewFindingsDispositionOp
    | ReviewFindingsReanchorOp
    | ReviewFindingsListOp
    | ReviewFindingsScratchGcOp
    | ReviewFindingsStaleGcOp,
    Field(discriminator="operation"),
]

_ValidatedReviewFindingOp = (
    ReviewFindingsRecordOp
    | ReviewFindingsBatchRecordOp
    | ReviewFindingsUpdateOp
    | ReviewFindingsResolveOp
    | ReviewFindingsRepairProvenanceOp
    | ReviewFindingsMergeOp
    | ReviewFindingsIntegrateOp
    | ReviewFindingsDispositionOp
    | ReviewFindingsReanchorOp
    | ReviewFindingsListOp
    | ReviewFindingsScratchGcOp
    | ReviewFindingsStaleGcOp
)

_REVIEW_FINDINGS_ADAPTER: TypeAdapter[_ValidatedReviewFindingOp] = TypeAdapter(ReviewFindingsParam)


def _dump_review_finding_details(details: ReviewFindingDetailsInput | None) -> dict[str, Any] | None:
    if details is None:
        return None
    payload = details.model_dump(exclude_none=True)
    return payload or None


def _dump_batch_review_finding_item(item: ReviewFindingBatchItemInput) -> dict[str, Any]:
    payload = item.model_dump(exclude_none=True)
    if item.details is not None:
        payload["details"] = _dump_review_finding_details(item.details)
    return payload


def _compose_disposition_resolution_notes(
    resolution_notes: str | None,
    disposition_evidence: str | None,
) -> str | None:
    """Fold disposition_evidence provenance into resolution_notes (implementation note)."""
    notes = (resolution_notes or "").strip() or None
    evidence = (disposition_evidence or "").strip() or None
    if evidence is None:
        return notes
    evidence_clause = f"plan:0097 disposition_evidence={evidence}"
    if notes is None:
        return evidence_clause
    if evidence_clause in notes or f"disposition_evidence={evidence}" in notes:
        return notes
    return f"{notes}; {evidence_clause}"


def _pre_server_resolution_notes_rejection(
    notes: str | None,
    *,
    finding_id: str | None = None,
    tool: str = "review_findings",
) -> dict | None:
    """Named pre-server notes-length gate (T9) — structured rejection, not opaque server fail."""
    if notes is None:
        return None
    if len(notes) <= MAX_RESOLUTION_NOTES_LENGTH:
        return None
    return _envelope(
        ok=False,
        tool=tool,
        data=rejection_resolution_notes_max_length(
            actual_length=len(notes),
            finding_id=finding_id,
        ),
        entity="finding",
    )


def _pre_server_verification_evidence_rejection(
    evidence: str | None,
    *,
    finding_id: str | None = None,
    tool: str = "review_findings",
) -> dict | None:
    """Named pre-server evidence-length gate — reject before server round-trip.

    Length is measured on the *normalized* (stripped) form — the same value
    the server stores — not the raw payload. Pydantic ``Field(max_length=N)``
    still measures raw strings and cannot strip; that outer bound is coarse
    advertising only. Callers that hit Field validation see pydantic's
    ``String should have at most N characters`` message, not this envelope.
    """
    if evidence is None:
        return None
    normalized = _normalize_optional_text(evidence)
    if normalized is None:
        return None
    if len(normalized) <= MAX_VERIFICATION_EVIDENCE_LENGTH:
        return None
    return _envelope(
        ok=False,
        tool=tool,
        data=rejection_verification_evidence_max_length(
            actual_length=len(normalized),
            finding_id=finding_id,
        ),
        entity="finding",
    )


def _validate_review_findings(review: ReviewFindingsParam) -> _ValidatedReviewFindingOp:
    return _REVIEW_FINDINGS_ADAPTER.validate_python(review)


def review_findings(
    review: Annotated[
        ReviewFindingsParam,
        Field(
            description=(
                "Typed review-findings payload. operation selects one of the record, batch_record, "
                "update, resolve, repair_provenance, merge, integrate, disposition, reanchor, list, "
                "gc_scratch, or gc_stale variants."
            )
        ),
    ],
) -> dict:
    review_payload = _validate_review_findings(review)
    if isinstance(review_payload, (ReviewFindingsScratchGcOp, ReviewFindingsStaleGcOp)):
        apply = review_payload.apply and not review_payload.dry_run
        if isinstance(review_payload, ReviewFindingsScratchGcOp):
            report = apply_reviewer_scratch_findings_gc() if apply else reconcile_reviewer_scratch_findings_gc()
        else:
            report = collect_stale_nonscratch_open_findings(apply=apply, batch_size=review_payload.batch_size)
        ok = report.pop("ok")
        warnings = report.pop("warnings", None)
        return _envelope(
            ok=ok,
            tool="review_findings",
            data={"operation": review_payload.operation, **report},
            entity="finding",
            warnings=warnings,
        )
    if isinstance(review_payload, ReviewFindingsRecordOp):
        return record_review_finding(
            session=review_payload.session,
            finding_id=review_payload.finding_id,
            severity=review_payload.severity,
            file_path=review_payload.file_path,
            description=review_payload.description,
            details=cast(ReviewFindingDetails | None, _dump_review_finding_details(review_payload.details)),
            actor=dump_actor(review_payload.actor),
            task_ref=review_payload.task_ref,
            review_mode=review_payload.review_mode,
            impact=review_payload.impact,
            origin=review_payload.origin,
            failure_scenario=review_payload.failure_scenario,
            impact_reason=review_payload.impact_reason,
        )
    if isinstance(review_payload, ReviewFindingsBatchRecordOp):
        try:
            validate_write_shape_inputs(
                detail=review_payload.detail,
                fields=review_payload.fields,
                budget_policy=review_payload.budget_policy,
                response_budget_bytes=review_payload.response_budget_bytes,
            )
        except UnknownBudgetPolicyError as exc:
            return _envelope(
                ok=False,
                tool="review_findings",
                task_ref=review_payload.task_ref,
                data={
                    "error": (f"Unknown budget_policy {exc.policy!r}. Valid policies: {list(VALID_POLICIES)}."),
                    "valid_policies": list(VALID_POLICIES),
                },
                entity="finding",
            )
        except InvalidWriteProjectionError as exc:
            return _envelope(
                ok=False,
                tool="review_findings",
                task_ref=review_payload.task_ref,
                data={"error": str(exc), "selector": exc.selector, "allowed": exc.allowed},
                entity="finding",
            )
        except WriteBudgetTooSmallError as exc:
            return _envelope(
                ok=False,
                tool="review_findings",
                task_ref=review_payload.task_ref,
                data={
                    "error": str(exc),
                    "requested_bytes": exc.requested,
                    "minimum_bytes": exc.minimum,
                },
                entity="finding",
            )
        result = batch_record_review_findings(
            session=review_payload.session,
            findings=cast(
                list[BatchFindingItem], [_dump_batch_review_finding_item(item) for item in review_payload.findings]
            ),
            actor=dump_actor(review_payload.actor),
            task_ref=review_payload.task_ref,
            event_id=review_payload.event_id,
        )
        if not isinstance(result, dict) or not result.get("ok"):
            return result
        try:
            return read_budget_module.shape_committed_write_envelope(
                result,
                detail=review_payload.detail,
                fields=review_payload.fields,
                response_budget_bytes=review_payload.response_budget_bytes,
                event_id=review_payload.event_id,
            )
        except Exception as exc:
            return read_budget_module.shaping_failure_envelope(result, exc, event_id=review_payload.event_id)
    if isinstance(review_payload, ReviewFindingsUpdateOp):
        notes_reject = _pre_server_resolution_notes_rejection(
            review_payload.resolution_notes,
            finding_id=review_payload.finding_id,
            tool="update_review_finding",
        )
        if notes_reject is not None:
            return notes_reject
        evidence_reject = _pre_server_verification_evidence_rejection(
            review_payload.verification_evidence,
            finding_id=review_payload.finding_id,
            tool="update_review_finding",
        )
        if evidence_reject is not None:
            return evidence_reject
        return _update_review_finding(
            status=review_payload.status,
            finding_id=review_payload.finding_id,
            finding_db_id=review_payload.finding_db_id,
            resolution_notes=review_payload.resolution_notes,
            reopen_reason=review_payload.reopen_reason,
            task_ref=review_payload.task_ref,
            session=review_payload.session,
            actor=dump_actor(review_payload.actor),
            verified_commit_sha=review_payload.verified_commit_sha,
            verification_evidence=review_payload.verification_evidence,
            impact=review_payload.impact,
            origin=review_payload.origin,
            failure_scenario=review_payload.failure_scenario,
            impact_reason=review_payload.impact_reason,
        )
    if isinstance(review_payload, ReviewFindingsResolveOp):
        notes_reject = _pre_server_resolution_notes_rejection(
            review_payload.resolution_notes,
            tool="resolve_review_findings",
        )
        if notes_reject is not None:
            return notes_reject
        notes_alias_reject = _pre_server_resolution_notes_rejection(
            review_payload.notes,
            tool="resolve_review_findings",
        )
        if notes_alias_reject is not None:
            return notes_alias_reject
        evidence_reject = _pre_server_verification_evidence_rejection(
            review_payload.verification_evidence,
            tool="resolve_review_findings",
        )
        if evidence_reject is not None:
            return evidence_reject
        return _resolve_review_findings(
            task_ref=review_payload.task_ref,
            session=review_payload.session,
            finding_ids=review_payload.finding_ids,
            all_open=review_payload.all_open,
            resolution_notes=review_payload.resolution_notes,
            notes=review_payload.notes,
            verification_evidence=review_payload.verification_evidence,
            actor=dump_actor(review_payload.actor),
            status=review_payload.status,
            finding_statuses=review_payload.finding_statuses,
        )
    if isinstance(review_payload, ReviewFindingsRepairProvenanceOp):
        return _repair_review_finding_provenance(
            session=review_payload.session,
            finding_id=review_payload.finding_id,
            expected_branch=review_payload.expected_branch,
            expected_commit_sha=review_payload.expected_commit_sha,
            new_branch=review_payload.new_branch,
            new_commit_sha=review_payload.new_commit_sha,
            reason=review_payload.reason,
            task_ref=review_payload.task_ref,
            actor=dump_actor(review_payload.actor),
        )
    if isinstance(review_payload, ReviewFindingsMergeOp):
        return merge_review_findings(
            session=review_payload.session,
            source_task_refs=review_payload.source_task_refs,
            target_task_ref=review_payload.target_task_ref,
            actor=dump_actor(review_payload.actor),
            retire_sources=review_payload.retire_sources,
        )
    if isinstance(review_payload, ReviewFindingsIntegrateOp):
        return _integrate_review_findings(
            task_ref=review_payload.task_ref,
            integration_ref=review_payload.integration_ref,
            actor=dump_actor(review_payload.actor),
        )
    if isinstance(review_payload, ReviewFindingsDispositionOp):
        composed_notes = _compose_disposition_resolution_notes(
            review_payload.resolution_notes,
            review_payload.disposition_evidence,
        )
        notes_reject = _pre_server_resolution_notes_rejection(
            composed_notes,
            finding_id=review_payload.finding_id,
            tool="disposition_review_finding",
        )
        if notes_reject is not None:
            return notes_reject
        return _update_review_finding(
            status=review_payload.status,
            finding_id=review_payload.finding_id,
            task_ref=review_payload.task_ref,
            resolution_notes=composed_notes,
            actor=dump_actor(review_payload.actor),
            verified_commit_sha=review_payload.verified_commit_sha,
            allow_missing_worktree_fallback=True,
        )
    if isinstance(review_payload, ReviewFindingsReanchorOp):
        notes_reject = _pre_server_resolution_notes_rejection(
            review_payload.resolution_notes,
            finding_id=review_payload.finding_id,
            tool="reanchor_review_finding",
        )
        if notes_reject is not None:
            return notes_reject
        return _reanchor_review_finding(
            finding_id=review_payload.finding_id,
            file_path=review_payload.file_path,
            task_ref=review_payload.task_ref,
            expected_file_path=review_payload.expected_file_path,
            resolution_notes=review_payload.resolution_notes,
            actor=dump_actor(review_payload.actor),
        )
    if isinstance(review_payload, ReviewFindingsListOp) and review_payload.event_id:
        if (
            review_payload.finding_ids is not None
            or review_payload.finding_id is not None
            or review_payload.finding_db_id is not None
        ):
            return _envelope(
                ok=False,
                tool="review_findings",
                task_ref=review_payload.task_ref,
                data={"error": "Pass event_id or finding_id/finding_ids/finding_db_id, not both."},
                entity="finding",
            )
        return _list_review_findings_for_event(
            task_ref=review_payload.task_ref,
            event_id=review_payload.event_id,
            detail=review_payload.detail,
            limit=review_payload.limit,
            offset=review_payload.offset,
        )
    if isinstance(review_payload, ReviewFindingsListOp) and review_payload.finding_ids:
        if review_payload.finding_id is not None or review_payload.finding_db_id is not None:
            return _envelope(
                ok=False,
                tool="review_findings",
                task_ref=review_payload.task_ref,
                data={"error": "Pass finding_ids or finding_id/finding_db_id, not both."},
                entity="finding",
            )
        return _list_review_findings_by_ids(
            task_ref=review_payload.task_ref,
            finding_ids=review_payload.finding_ids,
            detail=review_payload.detail,
            limit=review_payload.limit,
            offset=review_payload.offset,
        )
    return list_review_findings(
        task_ref=review_payload.task_ref,
        status=review_payload.status,
        severity=review_payload.severity,
        limit=review_payload.limit,
        offset=review_payload.offset,
        review_mode=review_payload.review_mode,
        finding_id=review_payload.finding_id,
        finding_db_id=review_payload.finding_db_id,
        detail=review_payload.detail,
    )


def _list_review_findings_for_event(
    *,
    task_ref: str | None,
    event_id: str,
    detail: str,
    limit: int,
    offset: int,
) -> dict:
    """Recover a committed batch from its durable receipt token without inlining IDs."""
    token = event_id.strip() if isinstance(event_id, str) else ""
    if not token:
        return _envelope(
            ok=False,
            tool="review_findings",
            task_ref=task_ref,
            data={"error": "event_id must not be empty."},
            entity="finding",
        )
    stored_ids, stored_task_ref = load_stored_batch_receipt(token)
    if stored_ids is None:
        return _envelope(
            ok=False,
            tool="review_findings",
            task_ref=task_ref or stored_task_ref,
            data={"error": "Unknown or incomplete committed-batch receipt.", "event_id": token},
            entity="finding",
        )
    resolved_task_ref = stored_task_ref or task_ref
    if task_ref and stored_task_ref and task_ref != stored_task_ref:
        return _envelope(
            ok=False,
            tool="review_findings",
            task_ref=task_ref,
            data={
                "error": "event_id does not match task_ref.",
                "event_id": token,
                "task_ref": stored_task_ref,
            },
            entity="finding",
        )
    start = max(0, offset)
    page_size = max(1, min(limit, 500))
    end = start + page_size
    page_ids = stored_ids[start:end]
    findings: list[dict[str, Any]] = []
    missing: list[str] = []
    for fid in page_ids:
        page = list_review_findings(task_ref=resolved_task_ref, finding_id=fid, detail=detail)
        if not page.get("ok"):
            missing.append(fid)
            continue
        data = page.get("data") if isinstance(page.get("data"), dict) else {}
        rows = data.get("findings") if isinstance(data, dict) else None
        if isinstance(rows, list):
            findings.extend(row for row in rows if isinstance(row, dict))
        if resolved_task_ref is None and isinstance(data, dict) and data.get("task_ref"):
            resolved_task_ref = str(data.get("task_ref"))
    has_more = end < len(stored_ids)
    payload: dict[str, Any] = {
        "task_ref": resolved_task_ref,
        "filters": {"event_id": token, "offset": start, "limit": page_size},
        "total_matching": len(stored_ids),
        "returned": len(findings),
        "has_more": has_more,
        "event_id": token,
        "findings": findings,
    }
    if missing:
        payload["missing_ids"] = missing
    envelope = _envelope(
        ok=True,
        tool="review_findings",
        data=payload,
        task_ref=resolved_task_ref,
        entity="finding",
    )
    if has_more:
        data = dict(envelope["data"]) if isinstance(envelope.get("data"), dict) else payload
        data["truncation"] = {
            "truncated": True,
            "reason": "page_exhaustion",
            "scoped_fetch": {
                "tool": "review_findings",
                "arguments": {
                    "response_budget_bytes": 1048576,
                    "review": {
                        "operation": "list",
                        "task_ref": resolved_task_ref,
                        "detail": detail,
                        "event_id": token,
                        "offset": end,
                        "limit": page_size,
                    },
                },
            },
        }
        envelope["data"] = data
    return envelope


def _list_review_findings_by_ids(
    *,
    task_ref: str | None,
    finding_ids: list[str],
    detail: str,
    limit: int,
    offset: int,
) -> dict:
    """Recover an exact committed batch via bounded per-ID public list reads."""
    cleaned: list[str] = []
    seen: set[str] = set()
    for raw in finding_ids:
        fid = raw.strip() if isinstance(raw, str) else ""
        if not fid or fid in seen:
            continue
        seen.add(fid)
        cleaned.append(fid)
    if not cleaned:
        return _envelope(
            ok=False,
            tool="review_findings",
            task_ref=task_ref,
            data={"error": "finding_ids must not be empty."},
            entity="finding",
        )
    start = max(0, offset)
    page_size = max(1, min(limit, 500))
    end = start + page_size
    page_ids = cleaned[start:end]
    findings: list[dict[str, Any]] = []
    missing: list[str] = []
    resolved_task_ref = task_ref
    for fid in page_ids:
        page = list_review_findings(task_ref=task_ref, finding_id=fid, detail=detail)
        if not page.get("ok"):
            missing.append(fid)
            continue
        data = page.get("data") if isinstance(page.get("data"), dict) else {}
        rows = data.get("findings") if isinstance(data, dict) else None
        if isinstance(rows, list):
            findings.extend(row for row in rows if isinstance(row, dict))
        if resolved_task_ref is None and isinstance(data, dict) and data.get("task_ref"):
            resolved_task_ref = str(data.get("task_ref"))
    remaining = cleaned[end:]
    has_more = bool(remaining)
    payload: dict[str, Any] = {
        "task_ref": resolved_task_ref,
        "filters": {"finding_ids": cleaned},
        "total_matching": len(cleaned),
        "returned": len(findings),
        "has_more": has_more,
        "findings": findings,
    }
    if missing:
        payload["missing_ids"] = missing
    envelope = _envelope(
        ok=True,
        tool="review_findings",
        data=payload,
        task_ref=resolved_task_ref,
        entity="finding",
    )
    if has_more:
        data = dict(envelope["data"]) if isinstance(envelope.get("data"), dict) else payload
        data["truncation"] = {
            "truncated": True,
            "reason": "page_exhaustion",
            "scoped_fetch": {
                "tool": "review_findings",
                "arguments": {
                    "response_budget_bytes": 1048576,
                    "review": {
                        "operation": "list",
                        "task_ref": resolved_task_ref,
                        "detail": detail,
                        "finding_ids": remaining,
                    },
                },
            },
        }
        envelope["data"] = data
    return envelope
