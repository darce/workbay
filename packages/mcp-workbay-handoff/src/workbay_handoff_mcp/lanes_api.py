"""Public worktree lane port surface."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, StrictInt

from workbay_handoff_mcp.coordination_declaration import ExecutionDomain

from .api_contract_shared import ActorParam, TaskRefParam, dump_actor
from .lane_archival import DEFAULT_ARCHIVE_BATCH_LIMIT as _DEFAULT_ARCHIVE_BATCH_LIMIT
from .lane_archival import DEFAULT_ARCHIVE_MIN_AGE_DAYS as _DEFAULT_ARCHIVE_MIN_AGE_DAYS
from .lane_archival import DEFAULT_ARCHIVE_REASON as _DEFAULT_ARCHIVE_REASON
from .lane_archival import archive_settled_terminal_lanes as _archive_settled_terminal_lanes
from .lane_archival import list_active_lanes_fast as _list_active_lanes_fast
from .lane_archival import query_lanes_for_branches as _query_lanes_for_branches
from .lane_archival import restore_archived_lanes as _restore_archived_lanes
from .lanes_custody import branch_lane_consolidation_preview as _branch_lane_consolidation_preview
from .lanes_custody import consolidate_branch_lanes as _consolidate_branch_lanes
from .lanes_custody import open_lane as _open_lane
from .lanes_custody import resolve_lane_by_branch as _resolve_lane_by_branch
from .lanes_custody import update_lane as _update_lane
from .lanes_recording import branch_reclaim_candidate_decision_id as _branch_reclaim_candidate_decision_id
from .lanes_recording import close_lane as _close_lane
from .lanes_recording import get_lane as _get_lane
from .lanes_recording import latest_branch_reclaim_candidate as _latest_branch_reclaim_candidate
from .lanes_recording import latest_lane_landing as _latest_lane_landing
from .lanes_recording import latest_reclaim_candidate as _latest_reclaim_candidate
from .lanes_recording import list_lanes as _list_lanes
from .lanes_recording import list_lanes_by_branch as _list_lanes_by_branch
from .lanes_recording import read_checkout_ownership as _read_checkout_ownership
from .lanes_recording import rebind_lane as _rebind_lane
from .lanes_recording import reclaim_candidate_decision_id as _reclaim_candidate_decision_id
from .shared_schema import _get_db_connection

# closed_stale is the reaper terminal status the schema stores; include it so
# the typed port can round-trip every CHECK-legal value. CloseLaneStatus stays
# closed|merged: close_lane is an operator action, not the reaper CAS path.
LaneStatus = Literal["planned", "active", "blocked", "review", "validated", "gated", "merged", "closed", "closed_stale"]
# Open/update must not accept closed|merged: those terminals reclaim
# lane_messages only on close_lane. closed_stale stays for reaper CAS
# round-trip via update/open [cs0166-r12-16].
OpenUpdateLaneStatus = Literal["planned", "active", "blocked", "review", "validated", "gated", "closed_stale"]
CloseLaneStatus = Literal["closed", "merged"]


class LanesOpenOp(BaseModel):
    operation: Literal["open"]
    execution_domain: ExecutionDomain | None = None
    coordination_owner_proof: dict | None = None
    event_id: str | None = None
    lane_id: Annotated[str, Field(description="Stable lane identifier within the task.")]
    worktree_path: Annotated[str, Field(description="Absolute path to the lane worktree.")]
    branch: Annotated[str, Field(description="Git branch checked out in the lane worktree.")]
    title: Annotated[str | None, Field(description="Optional lane title.")] = None
    objective: Annotated[str | None, Field(description="Optional lane objective.")] = None
    owner_agent: Annotated[str | None, Field(description="Optional owning agent label.")] = None
    model: Annotated[str | None, Field(description="Optional model slug.")] = None
    backend: Annotated[str | None, Field(description="Optional backend label.")] = None
    reasoning_effort: Annotated[str | None, Field(description="Optional reasoning effort.")] = None
    speed: Annotated[str | None, Field(description="Optional routing speed.")] = None
    tier: Annotated[str | None, Field(description="Optional routing tier.")] = None
    status: OpenUpdateLaneStatus = "planned"
    notes: Annotated[str | None, Field(description="Optional free-form notes.")] = None
    task_ref: TaskRefParam = None
    actor: ActorParam = None


class LanesUpdateOp(BaseModel):
    operation: Literal["update"]
    lane_id: Annotated[str, Field(description="Lane identifier to update.")]
    title: Annotated[str | None, Field(description="Optional lane title.")] = None
    objective: Annotated[str | None, Field(description="Optional lane objective.")] = None
    worktree_path: Annotated[str | None, Field(description="Optional worktree path.")] = None
    branch: Annotated[str | None, Field(description="Optional branch name.")] = None
    owner_agent: Annotated[str | None, Field(description="Optional owning agent label.")] = None
    model: Annotated[str | None, Field(description="Optional model slug.")] = None
    backend: Annotated[str | None, Field(description="Optional backend label.")] = None
    reasoning_effort: Annotated[str | None, Field(description="Optional reasoning effort.")] = None
    speed: Annotated[str | None, Field(description="Optional routing speed.")] = None
    tier: Annotated[str | None, Field(description="Optional routing tier.")] = None
    expected_status: str | None = None
    status: OpenUpdateLaneStatus | None = None
    notes: Annotated[str | None, Field(description="Optional free-form notes.")] = None
    task_ref: TaskRefParam = None
    actor: ActorParam = None


class LanesCloseOp(BaseModel):
    operation: Literal["close"]
    lane_id: Annotated[str, Field(description="Lane identifier to close.")]
    status: CloseLaneStatus = "closed"
    landing_commit_sha: Annotated[
        str | None,
        Field(description="Optional full SHA of the commit where the lane landed."),
    ] = None
    branch_tip_sha: Annotated[
        str | None,
        Field(description="Optional full SHA observed at the lane branch tip."),
    ] = None
    branch_tip_source: Annotated[
        str | None,
        Field(description="Optional provenance for the supplied branch tip SHA."),
    ] = None
    notes: Annotated[str | None, Field(description="Optional close notes.")] = None
    task_ref: TaskRefParam = None
    actor: ActorParam = None


class LanesGetOp(BaseModel):
    operation: Literal["get"]
    lane_id: Annotated[str, Field(description="Lane identifier to fetch.")]
    task_ref: TaskRefParam = None


class LanesListOp(BaseModel):
    operation: Literal["list"]
    task_ref: TaskRefParam = None
    status: Annotated[str, Field(description="Lane status filter or 'all'.")] = "all"
    limit: int = 100
    offset: int = 0
    # Omitted -> legacy OFFSET; None -> keyset first page; int -> keyset continue.
    # Mode is selected via model_fields_set in dispatch so default None does not
    # force keyset for existing limit/offset callers (PLAN0181-S2KEYSETSEED-01).
    # StrictInt: bool subclasses int under non-strict pydantic, so True/False
    # would coerce to 1/0 before the recorder's type() is int guard runs
    # (PLAN0181-S2GATE3-TYPEDPORT-BOOL-CURSOR-COERCED-01). Refuse, do not
    # normalise.
    after_id: Annotated[
        StrictInt | None,
        Field(
            description=(
                "Keyset cursor: omit for OFFSET paging; pass null for the first "
                "keyset page; pass an id for continuation under ORDER BY id DESC."
            )
        ),
    ] = None


LanesOp = LanesOpenOp | LanesUpdateOp | LanesCloseOp | LanesGetOp | LanesListOp


def dispatch_lanes(payload: LanesOp) -> dict:
    actor = dump_actor(payload.actor) if hasattr(payload, "actor") else None
    if isinstance(payload, LanesOpenOp):
        return _open_lane(
            **(
                {
                    "execution_domain": payload.execution_domain,
                    "coordination_owner_proof": payload.coordination_owner_proof,
                }
                if payload.execution_domain is not None
                else {}
            ),
            **({"event_id": payload.event_id} if payload.event_id is not None else {}),
            lane_id=payload.lane_id,
            worktree_path=payload.worktree_path,
            branch=payload.branch,
            title=payload.title,
            objective=payload.objective,
            owner_agent=payload.owner_agent,
            model=payload.model,
            backend=payload.backend,
            reasoning_effort=payload.reasoning_effort,
            speed=payload.speed,
            tier=payload.tier,
            status=payload.status,
            notes=payload.notes,
            task_ref=payload.task_ref,
            actor=actor,
        )
    if isinstance(payload, LanesUpdateOp):
        return _update_lane(
            lane_id=payload.lane_id,
            title=payload.title,
            objective=payload.objective,
            worktree_path=payload.worktree_path,
            branch=payload.branch,
            owner_agent=payload.owner_agent,
            model=payload.model,
            backend=payload.backend,
            reasoning_effort=payload.reasoning_effort,
            speed=payload.speed,
            tier=payload.tier,
            status=payload.status,
            expected_status=payload.expected_status,
            notes=payload.notes,
            task_ref=payload.task_ref,
            actor=actor,
        )
    if isinstance(payload, LanesCloseOp):
        return _close_lane(
            lane_id=payload.lane_id,
            status=payload.status,
            landing_commit_sha=payload.landing_commit_sha,
            branch_tip_sha=payload.branch_tip_sha,
            branch_tip_source=payload.branch_tip_source,
            notes=payload.notes,
            task_ref=payload.task_ref,
            actor=actor,
        )
    if isinstance(payload, LanesGetOp):
        return _get_lane(lane_id=payload.lane_id, task_ref=payload.task_ref)
    list_kwargs: dict = {
        "task_ref": payload.task_ref,
        "status": payload.status,
        "limit": payload.limit,
        "offset": payload.offset,
    }
    # Only thread after_id when the caller set it; omitted keeps list_lanes on
    # its _UNSET default (OFFSET). Explicit None seeds keyset.
    if "after_id" in payload.model_fields_set:
        list_kwargs["after_id"] = payload.after_id
    return _list_lanes(**list_kwargs)


# Direct public callables for cross-package contract tests. open_lane,
# update_lane and resolve_lane_by_branch are the lanes_custody wrappers
# (Issue #62): every public mutation that registers, moves or reactivates a
# lane passes the same serialized same-task branch uniqueness guard [CON-11],
# and resolution honours multi-row consolidation markers.
open_lane = _open_lane
update_lane = _update_lane
close_lane = _close_lane
get_lane = _get_lane
list_lanes = _list_lanes
list_lanes_by_branch = _list_lanes_by_branch
read_checkout_ownership = _read_checkout_ownership
resolve_lane_by_branch = _resolve_lane_by_branch
rebind_lane = _rebind_lane
consolidate_branch_lanes = _consolidate_branch_lanes
branch_lane_consolidation_preview = _branch_lane_consolidation_preview
latest_lane_landing = _latest_lane_landing
latest_reclaim_candidate = _latest_reclaim_candidate
latest_branch_reclaim_candidate = _latest_branch_reclaim_candidate
reclaim_candidate_decision_id = _reclaim_candidate_decision_id
branch_reclaim_candidate_decision_id = _branch_reclaim_candidate_decision_id


# Opt 1C lane archival partition (lane_archival). Runtime-bound entry points
# over the configured handoff.db; the module-level functions stay available
# for explicit-path / explicit-connection callers.
archive_settled_terminal_lanes_at = _archive_settled_terminal_lanes
restore_archived_lanes_at = _restore_archived_lanes
query_lanes_for_branches_on = _query_lanes_for_branches
list_active_lanes_fast_on = _list_active_lanes_fast


def archive_settled_terminal_lanes(
    *,
    apply: bool = False,
    min_age_days: int = _DEFAULT_ARCHIVE_MIN_AGE_DAYS,
    limit: int = _DEFAULT_ARCHIVE_BATCH_LIMIT,
    excluded_branches: Iterable[str] = frozenset(),
    archive_reason: str = _DEFAULT_ARCHIVE_REASON,
) -> dict[str, Any]:
    """Dry-run (default) or apply the settled terminal lane archival move."""
    with _get_db_connection() as conn:
        return _archive_settled_terminal_lanes(
            conn,
            apply=apply,
            min_age_days=min_age_days,
            limit=limit,
            excluded_branches=excluded_branches,
            archive_reason=archive_reason,
        )


def restore_archived_lanes(
    *,
    task_ref: str | None = None,
    lane_ids: Iterable[str] | str | None = None,
    limit: int = _DEFAULT_ARCHIVE_BATCH_LIMIT,
    apply: bool = False,
) -> dict[str, Any]:
    """Dry-run (default) or apply the un-archive of archived lanes back into ``worktree_lanes``."""
    with _get_db_connection() as conn:
        return _restore_archived_lanes(conn, task_ref=task_ref, lane_ids=lane_ids, limit=limit, apply=apply)


def query_lanes_for_branches(branches: Iterable[str] | str, *, include_archive: bool = True) -> list[dict[str, Any]]:
    """Hot (and by default archived) lane rows for *branches* on the runtime DB."""
    with _get_db_connection() as conn:
        return _query_lanes_for_branches(conn, branches, include_archive=include_archive)


def list_active_lanes_fast(*, task_ref: str | None = None) -> list[dict[str, Any]]:
    """Non-terminal lane rows on the runtime DB via the active partial index."""
    with _get_db_connection() as conn:
        return _list_active_lanes_fast(conn, task_ref=task_ref)
