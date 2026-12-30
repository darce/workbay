"""Handoff state domain module.

Contains set_handoff_state and get_handoff_state.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import ExitStack
from contextvars import ContextVar
from dataclasses import dataclass

from .concept_embed_hook import embed_concept_on_write
from .lane_landing_proof import LandingProbe
from .lifecycle_resource_producer import ProducerBinding, prepare_binding, replay_receipt, stage_change
from .orientation_reads import orientation_read_boundary_active, record_orientation_read
from .projection_event_dedupe import (
    claim_projection_event,
    clear_projection_event_claim,
    complete_projection_event,
)
from .read_budget import (
    VALID_POLICIES,
    InvalidWriteProjectionError,
    UnknownBudgetPolicyError,
    WriteBudgetTooSmallError,
    apply_bare_call_budget_defaults,
    budget_payload,
    plan_state_read,
    resolve_policy,
    validate_write_shape_inputs,
)
from .read_profiles import (
    VALID_PROFILE_NAMES,
    UnknownProfileError,
    resolve_state_shape,
    state_shape_payload,
)
from .runtime import RuntimeNotConfiguredError
from .shared_db_utils import _fetch_handoff_rows
from .shared_primitives import (
    HANDOFF_ACTIVE_STATUSES,
    RATIONALE_HARD_LIMIT_CHARS,
    RATIONALE_SOFT_LIMIT_CHARS,
    SLICE_COMPLETE_HARD_LIMIT_CHARS,
    SLICE_COMPLETE_REQUIRED_SECTIONS,
    _ambiguity_message,
    _enrich_handoff_active,
    _envelope,
    _get_handoff_row_for_task,
    _normalize_optional_text,
    _resolve_current_lane_row,
    _resolve_workspace_handoff_row,
    _row_to_dict,
    _side_effect_error_class,
    _surface_side_effect_failure,
)
from .shared_schema import _get_db_connection
from .shared_write_context import (
    ResolvedWriteContext,
    WriteActor,
    _resolve_write_actor,
    collect_target_context_warnings,
)
from .slice_decision import PREFIXED_SLICE_COMPLETE_RE, extract_slice_label, is_slice_complete_decision
from .write_contracts import registry_export as _write_contracts_registry_export

# Merge-safe fields that may update an existing row without expected_revision.
# When the provided (non-None) field set is a non-empty subset of this allowlist
# and expected_revision is omitted, the write auto-adopts the row's current
# revision inside the open transaction. All other updates keep the fence.
REVISION_OPTIONAL_FIELDS = frozenset({"focus", "task_plan_path"})
_REQUIRE_LIVE_CUSTODY_LOCK = ContextVar("require_live_custody_lock", default=False)


class _LiveCustodyLockRequired(Exception):
    """Roll back an archive-path attempt that encountered a live row."""


def _ensure_task_active_generations(conn: sqlite3.Connection) -> None:
    """Install generation tracking inside the caller's write transaction."""
    conn.execute(
        """CREATE TABLE IF NOT EXISTS task_active_generations (
            task_ref TEXT PRIMARY KEY NOT NULL,
            generation INTEGER NOT NULL CHECK (typeof(generation) = 'integer' AND generation > 0)
        )"""
    )
    # Keep the counter after deletion. The triggers cover every SQL writer,
    # including archive/restore and direct replacement of a live row.
    for event, row in (("INSERT", "NEW"), ("DELETE", "OLD")):
        conn.execute(
            f"""CREATE TRIGGER IF NOT EXISTS handoff_state_generation_{event.lower()}
                AFTER {event} ON handoff_state WHEN {row}.task_ref IS NOT NULL
                BEGIN
                    INSERT INTO task_active_generations (task_ref, generation) VALUES ({row}.task_ref, 1)
                    ON CONFLICT(task_ref) DO UPDATE SET generation = generation + 1;
                END"""
        )


def set_handoff_state(
    task_ref: str,
    objective: str | None = None,
    focus: str | None = None,
    status: str | None = None,
    expected_revision: int | None = None,
    actor: WriteActor | None = None,
    target_branch: str | None = None,
    target_worktree_path: str | None = None,
    task_plan_path: str | None = None,
    event_id: str | None = None,
    detail: str | None = None,
    fields: str | None = None,
    response_budget_bytes: int | None = None,
    budget_policy: str | None = None,
) -> dict:
    try:
        validate_write_shape_inputs(
            detail=detail,
            fields=fields,
            budget_policy=budget_policy,
            response_budget_bytes=response_budget_bytes,
        )
    except UnknownBudgetPolicyError as exc:
        return _envelope(
            ok=False,
            tool="set_handoff_state",
            task_ref=task_ref,
            data={
                "error": (f"Unknown budget_policy {exc.policy!r}. Valid policies: {list(VALID_POLICIES)}."),
                "valid_policies": list(VALID_POLICIES),
            },
        )
    except InvalidWriteProjectionError as exc:
        return _envelope(
            ok=False,
            tool="set_handoff_state",
            task_ref=task_ref,
            data={"error": str(exc), "selector": exc.selector, "allowed": exc.allowed},
        )
    except WriteBudgetTooSmallError as exc:
        return _envelope(
            ok=False,
            tool="set_handoff_state",
            task_ref=task_ref,
            data={
                "error": str(exc),
                "requested_bytes": exc.requested,
                "minimum_bytes": exc.minimum,
            },
        )
    # Resolve actor/git context outside the write lock, then re-read the task and
    # archive rows under BEGIN IMMEDIATE. This keeps external resolution out of
    # SQLite's RESERVED window while making the create fence atomic with INSERT.
    from . import lanes_custody  # noqa: PLC0415
    from .core import MAX_OPTIMISTIC_REVISION_ATTEMPTS  # noqa: PLC0415
    from .lane_landing_proof import LANDING_PROBE_STALE, probe_task_landing  # noqa: PLC0415

    with _get_db_connection() as conn:
        task_row = _get_handoff_row_for_task(conn, task_ref)
        resolved_ctx = _resolve_write_actor(
            conn,
            actor,
            task_ref=task_ref,
            derive_worktree_for_branch=(target_branch if task_row is not None and target_branch is not None else None),
        )
    source_worktree = target_worktree_path or (task_row["target_worktree_path"] if task_row is not None else None)
    producer_binding = prepare_binding(resolved_ctx, source_worktree)
    prepared_target = (
        target_branch if target_branch is not None else (task_row["target_branch"] if task_row is not None else None),
        source_worktree,
    )
    # A done is fenced on the lane roster the landing probe observed (Git, so
    # before the lock). When the roster moves before BEGIN IMMEDIATE the locked
    # write refuses landing_probe_stale without writing; re-probe here and
    # retry, bounded like the optimistic revision loop [CON-21][GRPH-27].
    for attempt in range(MAX_OPTIMISTIC_REVISION_ATTEMPTS):
        landing_probe = None
        if status == "done" and task_row is not None and str(task_row["status"]) != "done":
            with _get_db_connection() as conn:
                landing_probe = probe_task_landing(conn, str(task_row["task_ref"]))
        with ExitStack() as custody:
            try:
                if not lanes_custody._status_write_holds_custody(task_ref):
                    custody.enter_context(lanes_custody._branch_open_lock(lanes_custody.LANE_CUSTODY_LOCK_TIMEOUT_S))
            except (lanes_custody._LockBusy, OSError, RuntimeNotConfiguredError) as exc:
                return lanes_custody._handoff_write_lock_refusal(task_ref, exc)
            with _get_db_connection(begin_immediate=True) as conn:
                fenced_binding = _fence_producer_binding(
                    conn,
                    task_ref=task_ref,
                    target_branch=target_branch,
                    target_worktree_path=target_worktree_path,
                    prepared_target=prepared_target,
                    binding=producer_binding,
                )
                result = _set_handoff_state_with_conn(
                    conn,
                    task_ref=task_ref,
                    objective=objective,
                    focus=focus,
                    status=status,
                    expected_revision=expected_revision,
                    actor=actor,
                    target_branch=target_branch,
                    target_worktree_path=target_worktree_path,
                    task_plan_path=task_plan_path,
                    event_id=event_id,
                    resolved_ctx=resolved_ctx,
                    producer_binding=fenced_binding,
                    landing_probe=landing_probe,
                )
        data = result.get("data") if isinstance(result, dict) else None
        if not (
            result.get("ok") is False
            and isinstance(data, dict)
            and data.get("error_kind") == LANDING_PROBE_STALE
            and attempt < MAX_OPTIMISTIC_REVISION_ATTEMPTS - 1
        ):
            break
    if result.get("ok"):
        # Embed objective/focus after the row committed (best-effort).
        # None params (e.g. a status-only update) are a no-op, so unchanged text
        # never re-embeds. task_plan_path is deliberately not embedded: it is
        # unresolvable in reinjection and not task-memory prose (implementation note S2).
        # Capture outcomes into side_effect_failures + warnings (same shape as
        # close_slice). Primary write stays ok; embed is non-fatal
        # ([DATA-13], [OBS-08], [RES-02]). Production failures return ``failed``
        # rather than raising ([RES-02]).
        for field_name, text in (
            ("handoff_state.objective", objective),
            ("handoff_state.focus", focus),
        ):
            try:
                outcome = embed_concept_on_write(field_name, task_ref, task_ref, text)
                if outcome == "failed":
                    msg = (
                        "embed_concept_on_write failed during set_handoff_state: "
                        f"provider/store returned failed for {field_name}"
                    )
                    _surface_side_effect_failure(
                        result,
                        effect="embed_concept_on_write",
                        detail=msg,
                        error_class="system",
                    )
            except Exception as exc:
                msg = f"embed_concept_on_write failed during set_handoff_state for {field_name}: {exc}"
                _surface_side_effect_failure(
                    result,
                    effect="embed_concept_on_write",
                    detail=msg,
                    error_class=_side_effect_error_class(exc),
                )
    return result


def _fence_producer_binding(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    target_branch: str | None,
    target_worktree_path: str | None,
    prepared_target: tuple[str | None, str | None],
    binding: ProducerBinding,
) -> ProducerBinding:
    """Do not attach a pre-lock source packet to a target rebound before the writer.

    The binding was prepared from ``prepared_target`` outside the writer lock.
    Under it, re-derive the target this write will actually persist (explicit
    argument, else the authoritative row) with SQL only. A concurrent rebind
    degrades lifecycle evidence to explicit unknown; it never runs Git here and
    never rejects the permitted write. Canon v0.26.2 GRPH-14 (Record provenance
    as a walkable lineage graph, Building Knowledge Graphs ch. 8,
    graph-theory:117), DATA-14 (No dual writes, DDIA ch. 11, engineering:232).
    """
    row = _get_handoff_row_for_task(conn, task_ref)
    current_branch = target_branch if target_branch is not None else (row["target_branch"] if row is not None else None)
    current_worktree = (
        target_worktree_path
        if target_worktree_path is not None
        else (row["target_worktree_path"] if row is not None else None)
    )
    prepared_branch, prepared_worktree = prepared_target
    if (_normalize_optional_text(prepared_branch), _normalize_optional_text(prepared_worktree)) != (
        _normalize_optional_text(current_branch),
        _normalize_optional_text(current_worktree),
    ):
        return ProducerBinding(reason="task_source_changed")
    return binding


def _set_handoff_state_with_conn(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    objective: str | None = None,
    focus: str | None = None,
    status: str | None = None,
    expected_revision: int | None = None,
    actor: WriteActor | None = None,
    target_branch: str | None = None,
    target_worktree_path: str | None = None,
    task_plan_path: str | None = None,
    event_id: str | None = None,
    resolved_ctx: ResolvedWriteContext | None = None,
    target_context_warnings: list[str] | None = None,
    precomputed_target_worktree_path: str | None = None,
    producer_binding: ProducerBinding | None = None,
    landing_probe: LandingProbe | None = None,
) -> dict:
    if _REQUIRE_LIVE_CUSTODY_LOCK.get():
        from . import lanes_custody  # noqa: PLC0415

        if not lanes_custody.is_custody_lock_held():
            raise _LiveCustodyLockRequired

    if resolved_ctx is None:
        task_row = _get_handoff_row_for_task(conn, task_ref)
        resolved_ctx = _resolve_write_actor(
            conn,
            actor,
            task_ref=task_ref,
            derive_worktree_for_branch=(target_branch if task_row is not None else None),
        )
    if producer_binding is None and not conn.in_transaction:
        producer_binding = prepare_binding(resolved_ctx, target_worktree_path)
    # A failed event/producer unit also rolls back its projection dedupe claim.
    # Starting a deferred transaction preserves legacy caller-owned connections;
    # releasing the nested savepoint never commits that outer transaction.
    if not conn.in_transaction:
        conn.execute("BEGIN")
    conn.execute("SAVEPOINT native_handoff_mutation")
    try:
        result = _mutate_handoff_state_with_conn(
            conn,
            task_ref=task_ref,
            objective=objective,
            focus=focus,
            status=status,
            expected_revision=expected_revision,
            actor=actor,
            target_branch=target_branch,
            target_worktree_path=target_worktree_path,
            task_plan_path=task_plan_path,
            event_id=event_id,
            resolved_ctx=resolved_ctx,
            target_context_warnings=target_context_warnings,
            precomputed_target_worktree_path=precomputed_target_worktree_path,
            producer_binding=producer_binding,
            landing_probe=landing_probe,
        )
    except BaseException:
        conn.execute("ROLLBACK TO native_handoff_mutation")
        conn.execute("RELEASE native_handoff_mutation")
        raise
    conn.execute("RELEASE native_handoff_mutation")
    return result


def _mutate_handoff_state_with_conn(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    objective: str | None = None,
    focus: str | None = None,
    status: str | None = None,
    expected_revision: int | None = None,
    actor: WriteActor | None = None,
    target_branch: str | None = None,
    target_worktree_path: str | None = None,
    task_plan_path: str | None = None,
    event_id: str | None = None,
    resolved_ctx: ResolvedWriteContext | None = None,
    target_context_warnings: list[str] | None = None,
    precomputed_target_worktree_path: str | None = None,
    producer_binding: ProducerBinding | None = None,
    landing_probe: LandingProbe | None = None,
) -> dict:
    _tool = "set_handoff_state"
    if status is not None and status not in HANDOFF_ACTIVE_STATUSES:
        return _envelope(
            ok=False,
            tool=_tool,
            task_ref=task_ref,
            data={"error": f"Invalid status. Valid: {', '.join(sorted(HANDOFF_ACTIVE_STATUSES))}"},
        )
    task_row = _get_handoff_row_for_task(conn, task_ref)
    # Callers that already resolved outside a write lock (close_slice) pass
    # resolved_ctx so this path stays DB-only under BEGIN IMMEDIATE ([internal]).
    if resolved_ctx is not None:
        ctx = resolved_ctx
    else:
        ctx = _resolve_write_actor(
            conn,
            actor,
            task_ref=task_ref,
            derive_worktree_for_branch=(target_branch if task_row is not None and target_branch is not None else None),
        )
    if task_row is not None:
        task_ref = str(task_row["task_ref"])
    if task_row is None:
        if objective is None:
            return _envelope(
                ok=False,
                tool=_tool,
                task_ref=task_ref,
                data={"error": "objective is required when creating a new handoff state."},
            )
        archived = conn.execute(
            "SELECT 1 FROM task_archives WHERE lower(task_ref) = lower(?) LIMIT 1",
            (task_ref,),
        ).fetchone()
        if archived is not None:
            return _envelope(
                ok=False,
                tool=_tool,
                task_ref=task_ref,
                data={
                    "error": (
                        "Task is archived and cannot be recreated by set_handoff_state. "
                        "Use switch_task to intentionally restore it."
                    ),
                    "error_code": "task_archived",
                },
            )
        # Create path: omitted status defaults to in_progress (legacy behavior).
        create_status = "in_progress" if status is None else status
        existing_event = claim_projection_event(
            conn,
            event_id=event_id,
            tool_name=_tool,
            target_table="handoff_state",
            task_ref=task_ref,
        )
        if existing_event is not None:
            event_task_ref = str(existing_event["task_ref"]) if existing_event["task_ref"] else task_ref
            active = _enrich_handoff_active(_row_to_dict(_get_handoff_row_for_task(conn, event_task_ref)))
            task_revision = active.get("revision") if active is not None else None
            return _envelope(
                ok=True,
                tool=_tool,
                task_ref=event_task_ref,
                data={
                    "inserted": False,
                    "updated": False,
                    "idempotent": True,
                    "active": active,
                    "lifecycle_resource": replay_receipt(conn, event_task_ref, event_id),
                },
                mutation={
                    "entity": "handoff_state",
                    "operation": "noop",
                    "task_revision": task_revision,
                },
            )
        effective_target_worktree_path = target_worktree_path

        def insert_state(connection):
            _ensure_task_active_generations(connection)
            connection.execute(
                """
                INSERT INTO handoff_state (
                    id, task_ref, objective, focus, status, target_branch, target_worktree_path,
                    task_plan_path,
                    revision, updated_at, updated_by, updated_branch, updated_commit_sha
                ) VALUES (NULL, ?, ?, ?, ?, ?, ?, ?, 0, datetime('now'), ?, ?, ?)
                """,
                (
                    task_ref,
                    objective,
                    focus,
                    create_status,
                    target_branch,
                    effective_target_worktree_path,
                    _normalize_optional_text(task_plan_path) if task_plan_path else None,
                    ctx.agent,
                    ctx.branch,
                    ctx.commit_sha,
                ),
            )

        lifecycle = stage_change(
            conn,
            binding=producer_binding,
            task_ref=task_ref,
            ctx=ctx,
            event_id=event_id,
            snapshot={
                "task_ref": task_ref,
                "objective": objective,
                "focus": focus,
                "status": create_status,
                "target_branch": target_branch,
                "target_worktree_path": effective_target_worktree_path,
                "task_plan_path": _normalize_optional_text(task_plan_path) if task_plan_path else None,
                "revision": 0,
                "updated_by": ctx.agent,
                "updated_branch": ctx.branch,
                "updated_commit_sha": ctx.commit_sha,
            },
            state_change=insert_state,
        )
        active = _enrich_handoff_active(_row_to_dict(_get_handoff_row_for_task(conn, task_ref)))
        complete_projection_event(
            conn,
            event_id=event_id,
            target_table="handoff_state",
            target_id=None,
            task_ref=task_ref,
        )
        return _envelope(
            ok=True,
            tool=_tool,
            task_ref=task_ref,
            data={"inserted": True, "active": active, "idempotent": False, "lifecycle_resource": lifecycle},
            mutation={"entity": "handoff_state", "operation": "insert", "task_revision": 0},
            warnings=(
                ["lifecycle_resource_unknown: " + lifecycle["reason"]] if lifecycle["knowledge"] == "unknown" else None
            ),
        )
    # Partial-update provided-set: non-None columns among the contract fields.
    provided = {
        name
        for name, value in (
            ("focus", focus),
            ("task_plan_path", task_plan_path),
            ("status", status),
            ("objective", objective),
            ("target_branch", target_branch),
            ("target_worktree_path", target_worktree_path),
        )
        if value is not None
    }
    if expected_revision is None:
        # REVISION_OPTIONAL_FIELDS allowlist: focus / task_plan_path only may
        # omit expected_revision; adopt the live row revision in-transaction.
        if provided and provided.issubset(REVISION_OPTIONAL_FIELDS):
            expected_revision = int(task_row["revision"])
        else:
            return _envelope(
                ok=False,
                tool=_tool,
                task_ref=task_ref,
                data={
                    "error": (
                        "expected_revision is required for updates. "
                        "Fetch the active row first via get_handoff_state(sections='identity') "
                        "and pass its revision field as expected_revision."
                    ),
                    "current_revision": int(task_row["revision"]),
                },
            )
    existing_event = claim_projection_event(
        conn,
        event_id=event_id,
        tool_name=_tool,
        target_table="handoff_state",
        task_ref=task_ref,
    )
    if existing_event is not None:
        event_task_ref = str(existing_event["task_ref"]) if existing_event["task_ref"] else task_ref
        active = _enrich_handoff_active(_row_to_dict(_get_handoff_row_for_task(conn, event_task_ref)))
        task_revision = active.get("revision") if active is not None else None
        return _envelope(
            ok=True,
            tool=_tool,
            task_ref=event_task_ref,
            data={
                "inserted": False,
                "updated": False,
                "idempotent": True,
                "active": active,
                "lifecycle_resource": replay_receipt(conn, event_task_ref, event_id),
            },
            mutation={
                "entity": "handoff_state",
                "operation": "noop",
                "task_revision": task_revision,
            },
        )
    # None on UPDATE means preserve the stored column (partial-update contract).
    resolved_objective = objective if objective is not None else str(task_row["objective"])
    resolved_focus = (
        focus if focus is not None else (_normalize_optional_text(task_row["focus"]) if task_row["focus"] else None)
    )
    resolved_status = status if status is not None else str(task_row["status"])
    resolved_target_branch = (
        target_branch
        if target_branch is not None
        else (_normalize_optional_text(task_row["target_branch"]) if task_row["target_branch"] else None)
    )
    resolved_target_worktree_path = (
        target_worktree_path
        if target_worktree_path is not None
        else (_normalize_optional_text(task_row["target_worktree_path"]) if task_row["target_worktree_path"] else None)
    )
    existing_task_plan_path = (
        _normalize_optional_text(task_row["task_plan_path"])
        if "task_plan_path" in task_row.keys() and task_row["task_plan_path"]
        else None
    )
    resolved_task_plan_path = (
        (_normalize_optional_text(task_plan_path) if task_plan_path else None)
        if task_plan_path is not None
        else existing_task_plan_path
    )
    # Build UPDATE that SETs only provided (non-None) contract columns plus
    # revision/audit fields. Unprovided columns keep their stored values.
    set_parts: list[str] = []
    set_params: list[object] = []
    if "objective" in provided:
        set_parts.append("objective = ?")
        set_params.append(resolved_objective)
    if "focus" in provided:
        set_parts.append("focus = ?")
        set_params.append(resolved_focus)
    if "status" in provided:
        set_parts.append("status = ?")
        set_params.append(resolved_status)
    if "target_branch" in provided:
        set_parts.append("target_branch = ?")
        set_params.append(resolved_target_branch)
    if "target_worktree_path" in provided:
        set_parts.append("target_worktree_path = ?")
        set_params.append(resolved_target_worktree_path)
    if "task_plan_path" in provided:
        set_parts.append("task_plan_path = ?")
        set_params.append(resolved_task_plan_path)
    # Always bump revision and audit metadata on a successful CAS update.
    set_parts.extend(
        [
            "revision = revision + 1",
            "updated_at = datetime('now')",
            "updated_by = ?",
            "updated_branch = ?",
            "updated_commit_sha = ?",
        ]
    )
    set_params.extend([ctx.agent, ctx.branch, ctx.commit_sha])
    # Prefer precomputed warnings only when the caller intentionally supplies
    # them. close_slice omits them so collect re-runs pure-SQL branch/cwd checks
    # under BEGIN IMMEDIATE against committed state ([internal], [ARCH-13],
    # [CON-11], [RES-02], [CON-22]). Thread any pre-derived worktree path so
    # git porcelain is not re-run under the write lock.
    if target_context_warnings is not None:
        warnings = list(target_context_warnings)
    else:
        warnings = collect_target_context_warnings(
            conn,
            ctx,
            target_branch=resolved_target_branch,
            target_worktree_path=(
                precomputed_target_worktree_path
                if precomputed_target_worktree_path is not None
                else resolved_target_worktree_path
            ),
            task_ref=task_ref,
        )
    if int(task_row["revision"]) != expected_revision:
        clear_projection_event_claim(conn, event_id)
        return _envelope(
            ok=False,
            tool=_tool,
            task_ref=task_ref,
            data={
                "error": "Revision conflict.",
                "expected_revision": expected_revision,
                "current_revision": int(task_row["revision"]),
            },
        )
    if resolved_status == "done" and str(task_row["status"]) != "done":
        # A task is not done while a lane holds an unlanded tip [GRPH-14].
        # SQL only under the lock: a missing or stale pre-lock probe is a typed,
        # retryable refusal, never a Git re-probe under RESERVED [CON-21][GRPH-27].
        from .lane_landing_proof import (  # noqa: PLC0415
            StaleLandingProbe,
            fenced_unlanded,
            landing_probe_stale_refusal,
            unlanded_lanes_refusal,
        )

        unlanded = fenced_unlanded(conn, task_ref, landing_probe)
        if isinstance(unlanded, StaleLandingProbe):
            clear_projection_event_claim(conn, event_id)
            return _envelope(
                ok=False,
                tool=_tool,
                task_ref=task_ref,
                data=landing_probe_stale_refusal(_tool, task_ref),
            )
        if unlanded:
            clear_projection_event_claim(conn, event_id)
            return _envelope(
                ok=False,
                tool=_tool,
                task_ref=task_ref,
                data=unlanded_lanes_refusal(_tool, task_ref, unlanded),
            )

    def update_state(connection):
        updated = connection.execute(
            f"UPDATE handoff_state SET {', '.join(set_parts)} WHERE task_ref = ? AND revision = ?",
            (*set_params, task_ref, expected_revision),
        )
        if updated.rowcount != 1:
            raise RuntimeError("handoff mutation lost its transaction fence")

    lifecycle = stage_change(
        conn,
        binding=producer_binding,
        task_ref=task_ref,
        ctx=ctx,
        event_id=event_id,
        snapshot={
            "task_ref": task_ref,
            "objective": resolved_objective,
            "focus": resolved_focus,
            "status": resolved_status,
            "target_branch": resolved_target_branch,
            "target_worktree_path": resolved_target_worktree_path,
            "task_plan_path": resolved_task_plan_path,
            "revision": expected_revision + 1,
            "updated_by": ctx.agent,
            "updated_branch": ctx.branch,
            "updated_commit_sha": ctx.commit_sha,
        },
        state_change=update_state,
    )
    active = _enrich_handoff_active(_row_to_dict(_get_handoff_row_for_task(conn, task_ref)))
    if active is None:
        return _envelope(
            ok=False,
            tool=_tool,
            task_ref=task_ref,
            data={"error": "Active handoff state missing after update."},
        )
    complete_projection_event(
        conn,
        event_id=event_id,
        target_table="handoff_state",
        target_id=None,
        task_ref=task_ref,
    )
    return _envelope(
        ok=True,
        tool=_tool,
        task_ref=task_ref,
        data={"updated": True, "active": active, "idempotent": False, "lifecycle_resource": lifecycle},
        mutation={"entity": "handoff_state", "operation": "update", "task_revision": active.get("revision")},
        warnings=(
            warnings
            + (["lifecycle_resource_unknown: " + lifecycle["reason"]] if lifecycle["knowledge"] == "unknown" else [])
        )
        or None,
    )


_VALID_SECTIONS = frozenset(
    {
        # 'active' and 'limits' are always included as cheap identity data
        # and are not selectable/excludable via the sections parameter.
        "current_lane",
        "blockers_open",
        "actions_pending",
        "decisions_recent",
        "slices_completed",
        "tests_recent",
        "findings_open",
        "worktree_lanes",
        "worker_reports_recent",
        "lane_messages_open",
    }
)

_VALID_DETAIL_LEVELS = frozenset({"full", "summary"})

_SUMMARY_TRUNCATE_LENGTH = 200


def _truncate_for_summary(row: dict, fields: tuple[str, ...]) -> dict:
    """Return a shallow copy with long text fields truncated."""
    out = dict(row)
    for field in fields:
        value = out.get(field)
        if isinstance(value, str) and len(value) > _SUMMARY_TRUNCATE_LENGTH:
            out[field] = value[:_SUMMARY_TRUNCATE_LENGTH] + "..."
    return out


def _escape_sql_like_fragment(value: str) -> str:
    """Escape literal LIKE wildcard characters for SQLite prefix matching."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


_IDENTITY_TOKEN = "identity"
_VERBOSE_HANDOFF_LIMIT = 10_000


@dataclass(frozen=True)
class HandoffReadLimits:
    """Normalized row limits for the bounded get_handoff_state read surface."""

    blockers: int
    actions: int
    decisions: int
    slices: int
    tests: int
    findings: int

    @classmethod
    def from_requested(
        cls,
        *,
        blockers: int,
        actions: int,
        decisions: int,
        slices: int,
        tests: int,
        findings: int,
    ) -> "HandoffReadLimits":
        return cls(
            blockers=max(1, blockers),
            actions=max(1, actions),
            decisions=max(1, decisions),
            slices=max(1, slices),
            tests=max(1, tests),
            findings=max(1, findings),
        )

    def query_limit(self, size: int, *, verbose: bool) -> int:
        return _VERBOSE_HANDOFF_LIMIT if verbose else size

    def as_payload(self) -> dict[str, int]:
        return {
            "blockers": self.blockers,
            "actions": self.actions,
            "decisions": self.decisions,
            "slices": self.slices,
            "tests": self.tests,
            "findings": self.findings,
        }


def _parse_sections(sections: str | None) -> frozenset[str] | None:
    """Parse a comma-separated sections string. Returns None for 'all'.

    The reserved token ``identity`` explicitly requests an identity-only
    response (active + limits only, no data sections). When ``identity``
    is present, all other tokens are ignored.

    Invalid section names are silently dropped. If no valid names remain
    after filtering, returns an empty frozenset (same identity-only shape).
    Callers that want all sections should pass sections=None (the default).
    """
    if sections is None:
        return None
    parts = frozenset(s.strip().lower() for s in sections.split(",") if s.strip())
    if _IDENTITY_TOKEN in parts:
        return frozenset()
    return parts & _VALID_SECTIONS


# Leave room for load_session's completion attention and timing fields.
_MAX_AMBIGUITY_RESPONSE_BYTES = 7300


def _bounded_ambiguity_response(error_payload: dict) -> dict:
    """Fit both JSON encodings while retaining the refs doctor needs for ambiguity."""
    candidates = [dict(c) for c in error_payload["candidates"]]
    error_payload = {**error_payload, "candidates": candidates}
    total = error_payload["total_candidates"]
    prefix = error_payload["error"].partition(".")[0]

    def measure() -> int:
        response = _envelope(ok=False, tool="get_handoff_state", data=error_payload)
        return max(
            len(json.dumps(response, ensure_ascii=a).encode("utf-8", errors="backslashreplace")) for a in (True, False)
        )

    def refresh_error() -> None:
        error_payload["candidates_omitted"] = total - len(candidates)
        error_payload["error"] = _ambiguity_message(prefix, candidates, total)

    size = measure()
    for cap in (100, 60, 32, 16, 0):
        if size <= _MAX_AMBIGUITY_RESPONSE_BYTES:
            break
        for row in candidates:
            for key in ("objective", "reaper_reason", "target_worktree_path", "target_branch"):
                value = row.get(key)
                if isinstance(value, str) and len(value) > cap:
                    row[key] = value[: cap - 3] + "..." if cap else ""
        size = measure()

    # Keep the original hint and validated plan-done commands until membership changes.
    min_rows = min(2, len(candidates))
    while size > _MAX_AMBIGUITY_RESPONSE_BYTES and len(candidates) > min_rows:
        candidates.pop()
        refresh_error()
        size = measure()

    for _ in range(32):
        if size <= _MAX_AMBIGUITY_RESPONSE_BYTES:
            break
        previous = size
        if len(error_payload.get("resolution", "")) > 500:
            error_payload["resolution"] = "Pass task_ref or run `make task-reap`."
        else:
            for row in candidates:
                for key, value in row.items():
                    if key != "task_ref" and isinstance(value, str):
                        row[key] = value[: len(value) // 2]
            refs = ", ".join(sorted(row["task_ref"] for row in candidates))
            omitted = total - len(candidates)
            suffix = f" (+{omitted} more omitted)" if omitted else ""
            error_payload["error"] = f"{prefix}. Known task_refs: {refs} Run `make task-reap`.{suffix}"
        size = measure()
        if size >= previous:
            break
    return _envelope(ok=False, tool="get_handoff_state", data=error_payload)


def get_handoff_state(
    task_ref: str | None = None,
    branch: str | None = None,
    top_n_blockers: int | None = None,
    top_n_actions: int | None = None,
    top_n_decisions: int | None = None,
    top_n_slices: int | None = None,
    top_n_tests: int | None = None,
    top_n_findings: int | None = None,
    verbose: bool = False,
    include_archived: bool = True,
    sections: str | None = None,
    detail: str | None = None,
    decision_fields: list[str] | None = None,
    decision_branch: str | None = None,
    decision_commit_sha: str | None = None,
    decision_lane_id: str | None = None,
    decision_id_prefix: str | None = None,
    read_profile: str | None = None,
    source: str | None = None,
    session: str | None = None,
    response_budget_bytes: int | None = None,
    budget_policy: str | None = None,
    include_write_schemas: bool = False,
) -> dict:
    # internal: ``None`` is the sentinel for "argument not supplied".
    # The profile (or full_debug baseline) provides the default; explicit
    # caller overrides win. This keeps existing default-call behavior
    # unchanged because the full_debug baseline matches DEFAULT_HANDOFF_LIMITS.
    #
    # [DATA-14] bare-call default budget: no read_profile, no
    # response_budget_bytes, and no explicit sections= → apply
    # DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES with auto_summary so chatty
    # unshaped reads stay bounded. S10-A-02: an explicit sections= selection
    # is already shaped and stays exempt.
    response_budget_bytes, budget_policy, _bare_budget_applied = apply_bare_call_budget_defaults(
        read_profile=read_profile,
        response_budget_bytes=response_budget_bytes,
        budget_policy=budget_policy,
        sections=sections,
        detail=detail,
    )
    try:
        shape = resolve_state_shape(
            read_profile=read_profile,
            sections=sections,
            detail=detail,
            top_n_blockers=top_n_blockers,
            top_n_actions=top_n_actions,
            top_n_decisions=top_n_decisions,
            top_n_slices=top_n_slices,
            top_n_tests=top_n_tests,
            top_n_findings=top_n_findings,
        )
    except UnknownProfileError as exc:
        return _envelope(
            ok=False,
            tool="get_handoff_state",
            task_ref=task_ref,
            data={
                "error": (f"Unknown read_profile {exc.name!r}. Valid profiles: {list(VALID_PROFILE_NAMES)}."),
                "valid_profiles": list(VALID_PROFILE_NAMES),
            },
        )

    # internal: budget planner runs before heavy section fetches.
    try:
        effective_policy = resolve_policy(response_budget_bytes=response_budget_bytes, budget_policy=budget_policy)
    except UnknownBudgetPolicyError as exc:
        return _envelope(
            ok=False,
            tool="get_handoff_state",
            task_ref=task_ref,
            data={
                "error": (f"Unknown budget_policy {exc.policy!r}. Valid policies: {list(VALID_POLICIES)}."),
                "valid_policies": list(VALID_POLICIES),
            },
        )
    planned_shape, budget_plan = plan_state_read(
        shape=shape,
        response_budget_bytes=response_budget_bytes,
        budget_policy=effective_policy,
    )
    if budget_plan.fail_now:
        return _envelope(
            ok=False,
            tool="get_handoff_state",
            task_ref=task_ref,
            data={
                "error": (
                    f"response_budget_bytes={response_budget_bytes} cannot fit requested shape "
                    f"(estimated {budget_plan.estimated_initial_bytes} bytes). "
                    "Retry with the suggested narrower profile or budget_policy='auto_summary'."
                ),
                "read_budget": budget_payload(budget_plan),
                "read_shape": state_shape_payload(shape),
            },
        )
    shape = planned_shape
    budget_omitted = set(budget_plan.omitted_sections)

    detail_resolved = shape.detail if shape.detail in _VALID_DETAIL_LEVELS else "full"
    requested_sections = _parse_sections(shape.sections)
    limits = HandoffReadLimits.from_requested(
        blockers=shape.top_n_blockers,
        actions=shape.top_n_actions,
        decisions=shape.top_n_decisions,
        slices=shape.top_n_slices,
        tests=shape.top_n_tests,
        findings=shape.top_n_findings,
    )
    # Preserve the old internal name so the rest of the body reads naturally.
    detail = detail_resolved

    def _want(section: str) -> bool:
        if section in budget_omitted:
            return False
        return requested_sections is None or section in requested_sections

    decision_param_present = any(
        p is not None
        for p in (decision_fields, decision_branch, decision_commit_sha, decision_lane_id, decision_id_prefix)
    )
    if decision_param_present and not _want("decisions_recent"):
        return _envelope(
            ok=False,
            tool="get_handoff_state",
            data={
                "error": (
                    "decision_fields/decision_branch/decision_commit_sha/decision_lane_id/decision_id_prefix "
                    "are scoped to the decisions_recent section. Include 'decisions_recent' in sections "
                    "(or omit sections) to use them."
                )
            },
        )

    decision_projection_fields: list[str] | None = None
    if decision_fields is not None:
        from .core import _VALID_DECISION_PROJECTION_FIELDS  # noqa: PLC0415

        invalid = sorted({f for f in decision_fields if f not in _VALID_DECISION_PROJECTION_FIELDS})
        if invalid:
            return _envelope(
                ok=False,
                tool="get_handoff_state",
                data={
                    "error": (
                        f"Invalid decision_fields: {invalid}. Valid: {sorted(_VALID_DECISION_PROJECTION_FIELDS)}."
                    )
                },
            )
        seen: set[str] = set()
        decision_projection_fields = []
        for f in decision_fields:
            if f not in seen:
                seen.add(f)
                decision_projection_fields.append(f)

    with _get_db_connection() as conn:
        resolution_outcome = "explicit" if task_ref is not None else "resolved"
        if task_ref is None:
            any_row = conn.execute("SELECT 1 FROM handoff_state LIMIT 1").fetchone()
            if any_row is None:
                return _envelope(
                    ok=True, tool="get_handoff_state", data={"active": None, "message": "No active handoff state."}
                )
            try:
                resolved_row = _resolve_workspace_handoff_row(conn, branch=branch, honor_active_task_pin=True)
            except ValueError as exc:
                from .shared_write_context import AmbiguousWorkspaceContextError  # noqa: PLC0415

                if orientation_read_boundary_active():
                    record_orientation_read(
                        conn,
                        tool="get_handoff_state",
                        task_ref=task_ref or "__unresolved__",
                        resolution_outcome="ambiguous",
                        source=source,
                        session=session,
                        read_profile=read_profile,
                    )
                    conn.commit()
                error_payload: dict = {"error": str(exc)}
                if isinstance(exc, AmbiguousWorkspaceContextError):
                    error_payload["candidates"] = list(exc.candidates)
                    error_payload["total_candidates"] = exc.total_candidates
                    error_payload["candidates_omitted"] = exc.candidates_omitted
                    error_payload["resolution"] = (
                        "Pass task_ref=<one of the listed task_refs>, set WORKBAY_LANE_ID or "
                        "WORKBAY_HANDOFF_ACTIVE_TASK, or pass branch=<target_branch> to "
                        "disambiguate; or run `make task-reap` (dry-run) then "
                        "`make task-reap REAP_ARGS=--apply` to close closeable rows only."
                    )
                    return _bounded_ambiguity_response(error_payload)
                return _envelope(ok=False, tool="get_handoff_state", data=error_payload)
            if resolved_row is None:
                return _envelope(
                    ok=True, tool="get_handoff_state", data={"active": None, "message": "No active handoff state."}
                )
            resolved_task_ref = str(resolved_row["task_ref"])
            active_row: sqlite3.Row | None = resolved_row
            resolution_outcome = "branch" if branch is not None else "resolved"
        else:
            active_row = _get_handoff_row_for_task(conn, task_ref)
            resolved_task_ref = str(active_row["task_ref"]) if active_row is not None else task_ref
        active = _enrich_handoff_active(_row_to_dict(active_row)) if active_row is not None else None
        if orientation_read_boundary_active():
            record_orientation_read(
                conn,
                tool="get_handoff_state",
                task_ref=resolved_task_ref,
                resolution_outcome=resolution_outcome,
                source=source,
                session=session,
                read_profile=read_profile,
            )
            conn.commit()

        def _apply_detail(rows: list[dict], fields: tuple[str, ...]) -> list[dict]:
            if detail == "summary":
                return [_truncate_for_summary(r, fields) for r in rows]
            return rows

        result: dict = {
            "ok": True,
            "task_ref": resolved_task_ref,
        }

        # Always include active and limits (cheap identity data)
        result["active"] = active
        write_limits: dict = {
            "rationale_soft_chars": RATIONALE_SOFT_LIMIT_CHARS,
            "rationale_hard_chars": RATIONALE_HARD_LIMIT_CHARS,
            "slice_complete_hard_chars": SLICE_COMPLETE_HARD_LIMIT_CHARS,
            "slice_complete_required_sections": list(SLICE_COMPLETE_REQUIRED_SECTIONS),
            "slice_complete_decision_id": {
                "canonical_form": "<author_tag>_slice_complete_<work_ref>_<slug>",
                "regex": PREFIXED_SLICE_COMPLETE_RE.pattern,
                "segment_rules": {
                    "author_tag": "[a-z]{2,12} lowercase letters only.",
                    "work_ref": "[A-Za-z0-9_-]+; task or work reference with letters, digits, underscores, or hyphens.",
                    "slug": r"\w+; letters, digits, and underscores only in the final segment (hyphens rejected).",
                },
                "valid_examples": [
                    "codex_slice_complete_plan0005_render_budget_benchmark",
                    "copilot_slice_complete_internal_hook_removed_followup",
                ],
                "legacy_write_note": (
                    "Legacy slice_complete_<short_label> ids remain readable for historical rows, "
                    "but new slice-complete writes must use the prefixed canonical form."
                ),
            },
        }
        # [T23 / DATA-14] write-contract registry is ~13KB and is opt-in.
        # Routine identity/hot_summary reads keep scalar write limits only;
        # pass include_write_schemas=True to restore the full tools block
        # (byte-identical shape to the pre-0108 default).
        if include_write_schemas:
            # internal / BR-04: publish the write-contract registry through
            # limits.write so callers can discover required fields and field
            # grammars without importing internals.
            write_limits["tools"] = _write_contracts_registry_export()
        result["limits"] = {
            **limits.as_payload(),
            "write": write_limits,
        }

        if _want("current_lane"):
            current_lane_row = _resolve_current_lane_row(conn, resolved_task_ref)
            result["current_lane"] = _row_to_dict(current_lane_row)
        else:
            current_lane_row = None

        if _want("blockers_open"):
            result["blockers_open"] = _fetch_handoff_rows(
                conn,
                table="blockers",
                where_sql="task_ref = ? AND status = 'open'",
                order_sql="created_at DESC",
                limit=limits.query_limit(limits.blockers, verbose=verbose),
                params=(resolved_task_ref,),
            )

        if _want("actions_pending"):
            result["actions_pending"] = _fetch_handoff_rows(
                conn,
                table="next_actions",
                where_sql="task_ref = ? AND status = 'pending'",
                order_sql="priority ASC, created_at ASC",
                limit=limits.query_limit(limits.actions, verbose=verbose),
                params=(resolved_task_ref,),
            )

        if _want("decisions_recent"):
            decisions_where_sql = "task_ref = ?"
            decisions_params: list[object] = [resolved_task_ref]
            if decision_branch is not None:
                decisions_where_sql += " AND branch = ?"
                decisions_params.append(decision_branch)
            if decision_commit_sha is not None:
                decisions_where_sql += " AND commit_sha = ?"
                decisions_params.append(decision_commit_sha)
            if decision_lane_id is not None:
                decisions_where_sql += " AND lane_id = ?"
                decisions_params.append(decision_lane_id)
            if decision_id_prefix is not None:
                decisions_where_sql += " AND decision LIKE ? ESCAPE '\\'"
                decisions_params.append(_escape_sql_like_fragment(decision_id_prefix) + "%")
            rows = _fetch_handoff_rows(
                conn,
                table="decisions",
                where_sql=decisions_where_sql,
                order_sql="created_at DESC",
                limit=limits.query_limit(limits.decisions, verbose=verbose),
                params=tuple(decisions_params),
            )
            if decision_projection_fields is not None:
                rows = [{f: row.get(f) for f in decision_projection_fields} for row in rows]
                result["decisions_recent"] = _apply_detail(rows, ("rationale",))
            else:
                result["decisions_recent"] = _apply_detail(rows, ("rationale",))

        if _want("slices_completed"):
            # Escape the literal underscores in the slice-complete tokens: '_' is a
            # single-char SQL LIKE wildcard, so an unescaped pattern false-matches
            # unrelated decisions and consumes the LIMIT window before the
            # is_slice_complete_decision post-filter below.
            escaped_slice_prefix = _escape_sql_like_fragment("slice_complete_")
            rows = _fetch_handoff_rows(
                conn,
                table="decisions",
                where_sql="task_ref = ? AND (decision LIKE ? ESCAPE '\\' OR decision LIKE ? ESCAPE '\\')",
                order_sql="created_at DESC",
                limit=limits.query_limit(limits.slices, verbose=verbose),
                params=(
                    resolved_task_ref,
                    f"{escaped_slice_prefix}%",
                    f"%\\_{escaped_slice_prefix}%",
                ),
            )
            slice_rows = []
            for row in rows:
                decision_id = str(row.get("decision") or "")
                if not is_slice_complete_decision(decision_id):
                    continue
                shaped = dict(row)
                shaped["slice_label"] = extract_slice_label(decision_id)
                slice_rows.append(shaped)
            result["slices_completed"] = _apply_detail(slice_rows, ("rationale",))

        if _want("tests_recent"):
            rows = _fetch_handoff_rows(
                conn,
                table="verified_tests",
                where_sql="task_ref = ?",
                order_sql="verified_at DESC",
                limit=limits.query_limit(limits.tests, verbose=verbose),
                params=(resolved_task_ref,),
            )
            result["tests_recent"] = _apply_detail(rows, ("command", "result"))

        if _want("findings_open"):
            rows = _fetch_handoff_rows(
                conn,
                table="review_findings",
                where_sql="task_ref = ? AND status = 'open'",
                order_sql="CASE severity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 WHEN 'low' THEN 2 END, created_at DESC",
                limit=limits.query_limit(limits.findings, verbose=verbose),
                params=(resolved_task_ref,),
            )
            result["findings_open"] = _apply_detail(
                rows, ("description", "fix", "resolution_notes", "verification_evidence")
            )

        if _want("worktree_lanes"):
            result["worktree_lanes"] = _fetch_handoff_rows(
                conn,
                table="worktree_lanes",
                where_sql="task_ref = ?",
                order_sql="updated_at DESC, id DESC",
                limit=50,
                params=(resolved_task_ref,),
            )

        if _want("worker_reports_recent"):
            result["worker_reports_recent"] = _fetch_handoff_rows(
                conn,
                table="worker_reports",
                where_sql="task_ref = ?",
                order_sql="created_at DESC, id DESC",
                limit=limits.query_limit(limits.tests, verbose=verbose),
                params=(resolved_task_ref,),
            )

        if _want("lane_messages_open"):
            # Always resolve lane for message scoping, even if current_lane
            # section was not requested.
            if current_lane_row is None:
                current_lane_row = _resolve_current_lane_row(conn, resolved_task_ref)
            lane_messages_where_sql = "task_ref = ? AND status = 'open'"
            lane_messages_params: tuple[object, ...] = (resolved_task_ref,)
            if current_lane_row is not None:
                lane_messages_where_sql += " AND lane_id = ?"
                lane_messages_params = (resolved_task_ref, str(current_lane_row["lane_id"]))
            result["lane_messages_open"] = _fetch_handoff_rows(
                conn,
                table="lane_messages",
                where_sql=lane_messages_where_sql,
                order_sql="updated_at DESC, id DESC",
                limit=50,
                params=lane_messages_params,
            )

        from .compaction import compute_compaction_advisory  # noqa: PLC0415
        from .runtime import get_runtime_config  # noqa: PLC0415

        try:
            runtime = get_runtime_config()
            workspace_root = runtime.compaction_config_root
        except Exception:  # noqa: BLE001
            workspace_root = None
        if workspace_root is not None:
            advisory = compute_compaction_advisory(
                workspace_root=workspace_root,
                task_ref=resolved_task_ref,
            )
            advisory_field_name = "compaction_recommended"
            try:
                from .compaction_contract import load_compaction_contract  # noqa: PLC0415

                advisory_field_name = load_compaction_contract(workspace_root).advisory_field
            except Exception:  # noqa: BLE001
                pass
            result[advisory_field_name] = bool(advisory["recommended"])
            result["latest_compaction_id"] = advisory.get("latest_compaction_id")
            result["compaction_advisory"] = advisory

        if shape.requested_profile is not None:
            result["read_shape"] = state_shape_payload(shape, omitted_sections=list(budget_plan.omitted_sections))
        # internal: attach read_budget whenever a budget was supplied
        # or the planner applied any reductions.
        if response_budget_bytes is not None or budget_plan.applied_reductions:
            result["read_budget"] = budget_payload(budget_plan)

        warnings = result.pop("warnings", []) or []
        task_ref_val = result.pop("task_ref", resolved_task_ref)
        result.pop("ok", None)
        return _envelope(
            ok=True,
            tool="get_handoff_state",
            data=result,
            task_ref=task_ref_val,
            warnings=warnings,
        )
