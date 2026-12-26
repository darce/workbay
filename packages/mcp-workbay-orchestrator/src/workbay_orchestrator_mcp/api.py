"""Orchestrator MCP API — lane management, worker daemons, turn metrics, and dispatch."""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import importlib
import json
import logging
import math
import os
import re
import shlex
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Callable, Literal, Mapping, cast

from fastmcp import FastMCP
from pydantic import Field, StrictBool
from workbay_handoff_mcp.bounded_call import BoundedCallDeadlineError, validate_timeout_seconds
from workbay_handoff_mcp.coordination_declaration import ExecutionDomain
from workbay_handoff_mcp.shared_primitives import LIVE_ACTIVE_STATUSES
from workbay_protocol import BRAND_NAME, HARNESS_CONTRACT_RELPATH, INSTRUCTIONS_RELPATH

from workbay_orchestrator_mcp import lanes as _lanes
from workbay_orchestrator_mcp.lanes_support import TERMINAL_LANE_STATUSES
from workbay_orchestrator_mcp.orchestration import host_reservation_client as _host_reservation_client
from workbay_orchestrator_mcp.orchestration import lane_status as _lane_status
from workbay_orchestrator_mcp.orchestration import wave_scheduler, worktree_root
from workbay_orchestrator_mcp.orchestration._env import resolve_lane_python
from workbay_orchestrator_mcp.orchestration.lane_test_cmd import classify_test_cmd, requires_ui_test_browser
from workbay_orchestrator_mcp.orchestration.offload_timeout_ssot import (
    CODEX_TIMEOUT_CAP,
    CURSOR_TIMEOUT_CAP,
    GROK_TIMEOUT_CAP,
)
from workbay_orchestrator_mcp.orchestration.probe_deadline import (
    DEFAULT_PROBE_AGGREGATE_TIMEOUT_S as _BACKEND_PROBE_AGGREGATE_TIMEOUT_DEFAULT_S,
)
from workbay_orchestrator_mcp.orchestration.probe_deadline import (
    DEFAULT_PROBE_TIMEOUT_S as _BACKEND_PROBE_TIMEOUT_DEFAULT_S,
)
from workbay_orchestrator_mcp.orchestration.probe_deadline import (
    bounded_probe_many,
)
from workbay_orchestrator_mcp.orchestration.probe_deadline import (
    probe_deadline_from_env as _probe_deadline_from_env,
)
from workbay_orchestrator_mcp.orchestration.token_estimate import (
    estimate_token_count as _estimate_token_count,
)

if TYPE_CHECKING:
    from workbay_handoff_mcp.config import RuntimeConfig

    from workbay_orchestrator_mcp.orchestration.offload_preflight import IntegrationBranchWrite

_logger = logging.getLogger(__name__)

# These values mirror the discriminators enforced by lanes.py. Keep this MCP
# boundary check alongside the Literal annotations so direct callers receive
# the same machine-readable refusal shape as schema-aware clients.
_LANE_COMMUNICATION_KINDS = frozenset({"message", "brief"})
_LANE_COMMUNICATION_OPERATIONS = frozenset({"record", "update", "list"})
# Chromium exited rc 133 inside codex-remote's workspace-write sandbox in the
# 2026-10-06 Ubuntu 24.04 aarch64 measurement. Both remote Claude pools share a
# transport and lack an equivalent in-turn browser measurement, so fail closed.
_IN_TURN_BROWSER_UNAVAILABLE_BACKENDS = frozenset({"codex-remote", "claude-remote", "claude-api-remote"})
UI_TEST_IN_TURN_NOTE = (
    "Browser tests cannot start inside your turn's sandbox (Chromium exits rc 133). "
    "Do not run them in your turn, and do not change code or tests to make an in-turn "
    "browser run pass. Run the non-browser tests yourself. The off-box self-verify "
    "runs the full gate command outside the sandbox after your turn."
)
UI_TEST_IN_TURN_WARNING = (
    "ui_test_in_sandboxed_turn: browser tests cannot start inside this turn's sandbox; "
    "the off-box self-verify runs the full gate command after your turn"
)

# implementation note S8 / T6: named warn when a grok-cli brief requests subagent steps.
GROK_BRIEF_SUBAGENT_STEPS_WARNING = "grok_brief_subagent_steps"
_GROK_BRIEF_SUBAGENT_STEP_PATTERNS = re.compile(
    r"(?i)(/review-parallel|subagent\s+fan[- ]?out|fan[- ]?out\s+reviews?)",
)
BRIEF_CITES_UNREACHABLE_HISTORY_WARNING = "brief_cites_unreachable_history"
# A hex run joined to a word by ``-`` or ``_`` is part of a task ref or slug
# (``internal``), not a standalone commit identifier.
_BRIEF_COMMIT_SHA_OR_RANGE_PATTERN = re.compile(
    r"(?<![A-Za-z0-9_])(?<![A-Za-z0-9_]-)[0-9a-f]{7,64}(?:\.{2,3}[0-9a-f]{7,64})?(?![A-Za-z0-9_])(?!-[A-Za-z0-9_])",
    re.IGNORECASE,
)
_BRIEF_COMMIT_RANGE_SEPARATOR = re.compile(r"\.{2,3}")
BRIEF_CITES_UNREACHABLE_HISTORY_REMEDY = "embed the diff or file excerpt inline; the worker cannot `git show` this"
_BRIEF_COMMIT_RESOLVE_TIMEOUT_S = 5.0
_BRIEF_COMMIT_RESOLVE_MAX_ATTEMPTS = 32

# ---------------------------------------------------------------------------
# Whole-call write-lock retry policy ([RES-01], [RES-02]).
#
# Reuses workbay_handoff_mcp.write_retry.wrap_mcp_write_with_lock_retry — do
# not invent a second retry loop. Do not reuse handoff LOCK_RETRY_WRITE_TOOLS
# (those names are handoff tools only). Membership requires verified whole-call
# idempotency on identical re-invocation. Fail closed: if replay safety cannot
# be stated in one line, the tool stays off the allowlist.
#
# manage_worktree_lane: open_lane is INSERT…ON CONFLICT(task_ref, lane_id)
# DO UPDATE (identical args converge); close_lane is a terminal status UPDATE
# plus non-open message reclaim (identical re-invoke is a no-op); list is a
# pure read; retire is fail-closed and a second identical call after success
# returns already_retired without touching disk. Every operation is safe to
# re-run as a unit.
# ---------------------------------------------------------------------------
LOCK_RETRY_WRITE_TOOLS: frozenset[str] = frozenset(
    {
        "activate_tool_domain",
        "manage_worktree_lane",
    }
)

# Explicit exclusions: every registered tool that is NOT on the allowlist must
# appear here with a one-line reason so omission is not mistaken for oversight.
# Production membership is allowlist-only; this map is the audit trail and is
# enforced by tests (partition + registration negative control).
LOCK_RETRY_EXCLUDED_TOOLS: dict[str, str] = {
    "rebind_worktree_lane": "fenced registry correction; retry explicitly with the same validated pins",
    "resource_retention": "external authority and provider boundary; whole-call effect retry is forbidden",
    "list_tool_domains": "read path; whole-call write-lock retry is unnecessary",
    "get_lane_activity": "read path; whole-call write-lock retry is unnecessary",
    "turn_metrics": ("record always INSERTs a new metrics row; identical re-invocation appends"),
    "lane_communication": ("record appends lane_messages / briefs; identical re-invocation is not a no-op"),
    "worker_reports": ("record claims a supplied delivery_id once; records without one remain append-only"),
    "plan_cursor": ("upsert increments dispatch_count when state=dispatched; not whole-call idempotent"),
    "switch_task": ("re-invoke on an active row bumps revision; identical replay is not a no-op"),
    "get_latest_slice_review_packet": "read path; whole-call write-lock retry is unnecessary",
    "reconcile_review_findings": ("apply=True mutates finding state; dry-run is mixed with a write path"),
    "get_review_findings_summary": "read path; whole-call write-lock retry is unnecessary",
    "manage_orchestrator": ("daemon start/stop/pause/single_cycle has process side effects outside SQLite"),
    "manage_worker": "worker process lifecycle is not safe to whole-call re-run",
    "run_structured_turn": ("executes a turn with external side effects; re-run is not a no-op"),
    "dispatch_lane_work": ("dispatches work / may spawn a worker; re-run is a double dispatch"),
    "run_offload_pass": "starts a worker pass; re-running can spawn a second pass",
    "await_offload_pass": "blocking wait; replaying changes wait semantics, not a lock no-op",
    "await_offload_passes": "blocking multi-wait; replaying changes wait semantics",
    "dispatch_wave": ("multi-lane wave dispatch; re-run can double-dispatch lanes"),
    "lane_dag": "read path; whole-call write-lock retry is unnecessary",
    "host_reservation": "VM-side store lock; reserve/renew/release mutate remote state",
    "lane_status": "read path; persistent census window is not advanced",
    "fleet_tree": "read path; bounded host observations without write-lock retry",
    "offload_preflight": "preflight probe; not a verified write-lock retry candidate",
    "materialize_offload_manifest": "materializes files outside SQLite; identical replay is not verified idempotent",
    "list_available_backends": "read path; whole-call write-lock retry is unnecessary",
    "get_metrics_summary": "read path; whole-call write-lock retry is unnecessary",
}

# Operation-scoped refinement of LOCK_RETRY_WRITE_TOOLS for multiplexed tools.
# Key must already be on LOCK_RETRY_WRITE_TOOLS. Value: the ONLY operations of
# that tool that may be whole-call retried. Missing/malformed operation fails
# closed (no retry) when a tool is listed here.
#
# The orchestrator registration path consults this map for top-level
# ``operation=`` tools — unlike the handoff wrapper, which only understands
# nested payload ops (review_findings). A multiplexed allowlist tool that is
# not refined here must appear in LOCK_RETRY_ALL_OPERATIONS_SAFE instead
# (enforced by tests). Do not leave an entry here that production does not
# enforce.
LOCK_RETRY_WRITE_OPERATIONS: dict[str, frozenset[str]] = {}

# Multiplexed allowlist tools whose EVERY operation is verified whole-call
# idempotent, so no LOCK_RETRY_WRITE_OPERATIONS refinement is needed. ``land``
# is whole-call idempotent through its (lane, tip) natural key, and the replay
# test in test_lane_land.py proves it. ``reopen`` commits at the lane-row CAS
# and a retry after that point resumes the task flip and the idempotent
# (task, decision, session) record instead of refusing.
# Value: the exact operation set that verification covers. A tool that
# grows a new operation falls out of this pin and must be re-verified or
# refined. A multiplexed allowlist tool must appear in exactly one of the
# two maps — enforced by tests, not by comment.
LOCK_RETRY_ALL_OPERATIONS_SAFE: dict[str, frozenset[str]] = {
    "manage_worktree_lane": frozenset(
        {"close", "list", "update_routing", "upsert", "retire", "land", "supersede", "reopen"}
    ),
}


def _handoff_core():
    from workbay_handoff_mcp import core

    return core


class _CoreProxy:
    def __getattr__(self, name: str) -> Any:
        return getattr(_handoff_core(), name)


core = _CoreProxy()

_HANDOFF_API_EXPORTS = frozenset(
    {
        "archive",
        "archive_task_state",
        "artifacts",
        "batch_record_review_findings",
        "build_write_actor",
        "close_slice",
        "export_handoff_state",
        "get_handoff_state",
        "handoff_close_check",
        "import_handoff_state",
        "list_next_actions",
        "list_review_findings",
        "next_actions",
        "record_artifact",
        "record_decision",
        "record_event",
        "record_review_finding",
        "record_review_run",
        "record_test_result",
        "render_handoff",
        "report_blocker",
        "review_findings",
        "review_runs",
        "set_handoff_state",
        "update_next_actions",
        "update_review_finding",
    }
)


def __getattr__(name: str) -> Any:
    if name == "RuntimeConfig":
        from workbay_handoff_mcp.config import RuntimeConfig as _RuntimeConfig  # noqa: PLC0415

        return _RuntimeConfig
    if name in _HANDOFF_API_EXPORTS:
        import workbay_handoff_mcp as _handoff  # noqa: PLC0415

        return getattr(_handoff, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _json_response(payload: dict[str, object]) -> dict:
    return _handoff_core()._json_response(payload)


def _get_db_connection(**kwargs: object):
    return _handoff_core()._get_db_connection(**kwargs)


def _resolve_task_ref(conn: Any, task_ref: str | None) -> str:
    return _handoff_core()._resolve_task_ref(conn, task_ref)


def configure_runtime(config: "RuntimeConfig"):
    from workbay_handoff_mcp.api import configure_runtime as _configure_runtime

    return _configure_runtime(config)


def get_runtime_config():
    from workbay_handoff_mcp.api import get_runtime_config as _get_runtime_config

    return _get_runtime_config()


def reset_runtime_config():
    from workbay_handoff_mcp.api import reset_runtime_config as _reset_runtime_config

    return _reset_runtime_config()


def switch_task(
    task_ref: str,
    objective: str | None = None,
    focus: str | None = None,
    status: str = "in_progress",
    actor: dict[str, Any] | None = None,
    target_branch: str | None = None,
):
    from workbay_handoff_mcp import switch_task as _switch_task
    from workbay_handoff_mcp.api import WriteActor

    return _switch_task(
        task_ref=task_ref,
        objective=objective,
        focus=focus,
        status=status,
        actor=cast(WriteActor | None, actor),
        target_branch=target_branch,
    )


def reconcile_review_findings(task_ref: str | None = None, apply: bool = False):
    from workbay_handoff_mcp.review_findings import reconcile_review_findings as _reconcile_review_findings

    return _reconcile_review_findings(task_ref=task_ref, apply=apply)


def get_review_findings_summary(
    task_ref: str | None = None,
    top_n_open: int = 5,
    top_n_recent_updates: int = 3,
    review_mode: str | None = None,
):
    from workbay_handoff_mcp.review_findings import get_review_findings_summary as _get_review_findings_summary

    return _get_review_findings_summary(
        task_ref=task_ref,
        top_n_open=top_n_open,
        top_n_recent_updates=top_n_recent_updates,
        review_mode=review_mode,
    )


def rebind_worktree_lane(
    *,
    from_task_ref: str,
    lane_id: str,
    to_task_ref: str,
    expected_row_id: int,
    expected_identity_seq: int | None,
    expected_task_revision: int,
    reason: str,
    to_lane_id: str | None = None,
    actor: str | None = None,
) -> dict:
    """Audit a proven task-registration correction while retaining the old lane and history."""
    return _lanes.rebind_worktree_lane(
        from_task_ref=from_task_ref, lane_id=lane_id, to_task_ref=to_task_ref,
        expected_row_id=expected_row_id, expected_identity_seq=expected_identity_seq,
        expected_task_revision=expected_task_revision, reason=reason, to_lane_id=to_lane_id, actor=actor,
    )


def manage_worktree_lane(
    operation: Literal["close", "list", "update_routing", "upsert", "retire", "land", "supersede", "reopen"],
    lane_id: str | None = None,
    worktree_path: str | None = None,
    branch: str | None = None,
    superseded_by: str | None = None,
    title: str | None = None,
    objective: str | None = None,
    owner_agent: str | None = None,
    model: str | None = None,
    backend: str | None = None,
    reasoning_effort: str | None = None,
    speed: str | None = None,
    tier: str | None = None,
    test_cmd: str | None = None,
    lane_kind: str | None = None,
    execution_domain: ExecutionDomain | None = None,
    event_id: str | None = None,
    coordination_owner_proof: dict | None = None,
    status: Literal[*tuple(sorted(_lanes.LANE_STATUSES | {"all"}))] | None = None,
    notes: str | None = None,
    task_ref: str | None = None,
    limit: int = 100,
    offset: int = 0,
    landing_commit_sha: str | None = None,
    branch_tip_sha: str | None = None,
    branch_tip_source: str | None = None,
    review_base_ref: str | None = None,
    review_tip_ref: str | None = None,
    update_review_subject: bool = False,
    apply: bool = False,
    delete_merged_branch: bool = False,
    expected_tip: str | None = None,
    run_id: str | None = None,
    integration_ref: str | None = None,
    plan_digest: str | None = None,
    allow_main: bool = False,
) -> dict:
    """Discriminated wrapper for worktree lane upsert, close, list, retire, land, supersede and reopen operations."""
    valid_operations = {"close", "list", "update_routing", "upsert", "retire", "land", "supersede", "reopen"}
    if not isinstance(operation, str) or operation not in valid_operations:
        return _typed_enum_refusal("operation", "invalid_operation", valid_operations)
    if status is not None:
        declared_statuses = _lanes.LANE_STATUSES | {"all"}
        if not isinstance(status, str) or status not in declared_statuses:
            return _typed_enum_refusal("status", "invalid_status", declared_statuses)
        allowed_statuses: set[str] | frozenset[str]
        if operation == "close":
            allowed_statuses = _lanes.CLOSEABLE_LANE_STATUSES
        elif operation in {"list", "upsert"}:
            allowed_statuses = _lanes.LANE_STATUSES | ({"all"} if operation == "list" else set())
        else:
            allowed_statuses = frozenset()
        if allowed_statuses and (not isinstance(status, str) or status not in allowed_statuses):
            refusal = _typed_enum_refusal("status", "invalid_status", allowed_statuses)
            if operation == "close":
                refusal["error"] = f"Invalid status. Valid: {', '.join(sorted(allowed_statuses))}"
            return refusal
    if operation == "upsert":
        normalized_tier = str(tier).strip() if tier is not None else ""
        normalized_backend = str(backend).strip() if backend is not None else ""
        if normalized_tier in {"junior", "senior"} and normalized_backend not in {"", "codex-remote"}:
            return _json_response(
                {
                    "ok": False,
                    "error": (
                        f"tier {normalized_tier!r} is a codex-remote selector and cannot "
                        f"be persisted with backend {normalized_backend!r}"
                    ),
                    "outcome": "routing_refused",
                    "failure_class": "routing",
                    "reason": "tier_backend_disagreement",
                }
            )
    return _lanes.manage_worktree_lane(
        operation=operation,
        **({"event_id": event_id} if event_id is not None else {}),
        lane_id=lane_id,
        worktree_path=worktree_path,
        branch=branch,
        superseded_by=superseded_by,
        title=title,
        objective=objective,
        owner_agent=owner_agent,
        model=model,
        backend=backend,
        reasoning_effort=reasoning_effort,
        speed=speed,
        tier=tier,
        test_cmd=test_cmd,
        lane_kind=lane_kind,
        **(
            {"execution_domain": execution_domain, "coordination_owner_proof": coordination_owner_proof}
            if execution_domain is not None
            else {}
        ),
        status=status,
        notes=notes,
        task_ref=task_ref,
        limit=limit,
        offset=offset,
        landing_commit_sha=landing_commit_sha,
        branch_tip_sha=branch_tip_sha,
        branch_tip_source=branch_tip_source,
        review_base_ref=review_base_ref,
        review_tip_ref=review_tip_ref,
        update_review_subject=update_review_subject,
        apply=apply,
        delete_merged_branch=delete_merged_branch,
        expected_tip=expected_tip,
        run_id=run_id,
        integration_ref=integration_ref,
        plan_digest=plan_digest,
        allow_main=allow_main,
    )


get_lane_activity = _lanes.get_lane_activity
turn_metrics = _lanes.turn_metrics


def lane_communication(
    kind: Literal["message", "brief"],
    operation: Literal["record", "update", "list"],
    lane_id: str | None = None,
    session: str | None = None,
    direction: str | None = None,
    message: str | None = None,
    subject: str | None = None,
    status: Literal[*tuple(sorted(_lanes.MESSAGE_STATUSES | {"all"}))] = "open",
    payload: dict[str, object] | None = None,
    task_ref: str | None = None,
    actor: _lanes.WriteActor | None = None,
    source_lane: str | None = None,
    reason: str | None = None,
    summary: str | None = None,
    required_actions: list[str] | None = None,
    artifacts: list[str] | None = None,
    message_id: int | None = None,
    limit: int = 20,
    offset: int = 0,
    subject_prefix: str | None = None,
    sections: str | None = None,
    detail: str | None = None,
    fields: str | None = None,
    top_n_messages: int | None = None,
) -> dict:
    """Record, update, or list lane messages and briefs with closed enum inputs."""
    if not isinstance(kind, str) or kind not in _LANE_COMMUNICATION_KINDS:
        return _typed_enum_refusal("kind", "invalid_kind", _LANE_COMMUNICATION_KINDS)
    if not isinstance(operation, str) or operation not in _LANE_COMMUNICATION_OPERATIONS:
        return _typed_enum_refusal("operation", "invalid_operation", _LANE_COMMUNICATION_OPERATIONS)
    allowed_statuses = _lanes.MESSAGE_STATUSES | ({"all"} if operation == "list" else set())
    if not isinstance(status, str) or status not in allowed_statuses:
        return _typed_enum_refusal("status", "invalid_status", allowed_statuses)
    return _lanes.lane_communication(
        kind=kind,
        operation=operation,
        lane_id=lane_id,
        session=session,
        direction=direction,
        message=message,
        subject=subject,
        status=status,
        payload=payload,
        task_ref=task_ref,
        actor=actor,
        source_lane=source_lane,
        reason=reason,
        summary=summary,
        required_actions=required_actions,
        artifacts=artifacts,
        message_id=message_id,
        limit=limit,
        offset=offset,
        subject_prefix=subject_prefix,
        sections=sections,
        detail=detail,
        fields=fields,
        top_n_messages=top_n_messages,
    )


def _typed_enum_refusal(field: str, error_code: str, allowed: set[str] | frozenset[str]) -> dict[str, object]:
    return {"ok": False, "error_code": error_code, "field": field, "allowed": sorted(allowed)}


def host_reservation(
    operation: str,
    owner: str | None = None,
    purpose: str | None = None,
    reservation_id: str | None = None,
    cpu: float | None = None,
    memory_bytes: int | None = None,
    ttl_s: float | None = None,
    max_drain_s: float | None = None,
    exclusive: bool = False,
    objective: str | None = None,
    start_at: str | None = None,
) -> dict:
    """Call the VM reservation authority without local state or admission logic."""
    args = dict(
        owner=owner,
        purpose=purpose,
        reservation_id=reservation_id,
        cpu=cpu,
        memory_bytes=memory_bytes,
        ttl_s=ttl_s,
        max_drain_s=max_drain_s,
        exclusive=exclusive,
        objective=objective,
        start_at=start_at,
    )
    return _host_reservation_client.run(operation, args=args, workspace_root=_orchestrator_paths()["workspace_root"])


def lane_status(task_ref: str | None = None, limit: int = 20, byte_cap: int = 24_576) -> dict[str, Any]:
    """Return a read-only, byte-bounded census snapshot for active lanes."""
    return _lane_status.lane_status(
        task_ref=task_ref,
        root=_orchestrator_paths()["workspace_root"],
        limit=limit,
        byte_cap=byte_cap,
    )


def plan_dag(
    spec_path: Path | str,
    states_path: Path | str | None = None,
    active_lanes: Sequence[str] = (),
    *,
    width: int | None = None,
) -> dict[str, Any]:
    """Validate and plan a wave DAG using the stateless scheduler."""
    return wave_scheduler.plan_dag(spec_path, states_path, active_lanes, width=width)


def fleet_tree(
    root_id: str | None = None,
    limit: int = 200,
    byte_cap: int = 65_536,
    active_only: StrictBool = False,
    task_ref: str | None = None,
) -> dict[str, Any]:
    """Return bounded lineage from live read-only host observations.

    ``active_only`` and ``task_ref`` are pushed into the SQLite lane read, so
    terminal history never consumes ``limit``; the envelope reports ``filters``.
    """
    from workbay_orchestrator_mcp.orchestration import fleet_lineage

    # Fail closed before any host read; a coerced filter would widen the view.
    filters = fleet_lineage.validate_lineage_filters(active_only, task_ref)
    runtime = get_runtime_config()
    snapshot = fleet_lineage.read_lineage_snapshot(runtime.workspace_root, runtime=runtime, **filters)
    return fleet_lineage.bound_tree_bytes(
        fleet_lineage.build_lineage_tree(snapshot, root_id=root_id, limit=limit, **filters), byte_cap
    )


worker_reports = _lanes.worker_reports
plan_cursor = _lanes.plan_cursor

# Additional tools that belong to the orchestration surface
get_latest_slice_review_packet = _lanes.get_latest_slice_review_packet


# One sentence for the MCP tool description and run_offload_pass.__doc__.
# The contract test reads both; a second copy would drift.
_RUN_OFFLOAD_PASS_GUIDANCE_CONTRACT = (
    "When that needs_guidance result carries at least one substantive blocker, whether or not a commit landed, "
    "next_lane_action is {action: review|requeue|escalate|provide_guidance, task_ref, lane_id, blockers, "
    "resolution: {kind, reason, evidence}}. The resolution reports the classifier's kind, a non-empty reason, "
    "and a JSON evidence object; review puts landed work in review with blocker notes, environment blockers "
    "requeue once through a durable claim then escalate, and residual provide_guidance leaves the lane active. "
    "guidance_consumption reports the pass snapshot consumed only after an ok durable next-action record. Advisory floor notes "
    "are not substantive blockers and do not produce provide_guidance. Optional handoff_stderr_head is "
    "present on a terminal payload only when the handoff submit wrote stderr; it is that stderr head "
    "bounded to 500 characters. "
)
# Main already states this resume contract. Reuse that sentence as the single
# source shared by the tool description and the docstring.
_REMOTE_JOB_PENDING_DOC = (
    "remote_job_pending means the detached job was submitted and its id persisted. A durable queued pass joins "
    "its recorded progress or result with the same pass_id and request. For synchronous passes, repeating "
    "run_offload_pass checks the job and collects its terminal outcome when available. "
)
_OFFLOAD_PREVIEW_DOC = (
    "dry_run=True selects a separate synchronous preview contract, regardless of wait_seconds: "
    "preview_complete or preview_refused, mode=preview, model_dispatched=false and execution_admitted=false. "
    "Preview receipts never create an execution-state constructor or consume a launch grant. "
)


def _bind_run_offload_pass_contract(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Insert the shared contract sentences into the docstring the contract test reads."""
    doc = fn.__doc__ or ""
    guidance_anchor = "the work is NOT merge-ready."
    if _RUN_OFFLOAD_PASS_GUIDANCE_CONTRACT not in doc:
        if guidance_anchor not in doc:
            raise RuntimeError("run_offload_pass docstring lost the needs_guidance anchor")
        doc = doc.replace(guidance_anchor, guidance_anchor + " " + _RUN_OFFLOAD_PASS_GUIDANCE_CONTRACT, 1)
    pending_anchor = "and checkpoint refs."
    if _REMOTE_JOB_PENDING_DOC not in doc:
        if pending_anchor not in doc:
            raise RuntimeError("run_offload_pass docstring lost the outcome-list anchor")
        doc = doc.replace(pending_anchor, pending_anchor + " " + _REMOTE_JOB_PENDING_DOC, 1)
    if _OFFLOAD_PREVIEW_DOC not in doc:
        doc += "\n\n" + _OFFLOAD_PREVIEW_DOC
    fn.__doc__ = doc
    return fn


_MATERIALIZE_OFFLOAD_MANIFEST_DESCRIPTION = (
    "Write/patch lane-manifest backend/model/effort/speed pins. "
    "Effort pins must be concrete; auto/inherit resolve at execution. "
    "preferred_speed=standard|fast is codex-remote only; an empty string clears it; null or omission preserves it. "
    "integration_branch pins the task's integration branch. Omission lets it inherit a live task's registered target."
)


TOOL_DESCRIPTIONS: dict[str, str] = {
    "rebind_worktree_lane": (
        "Correct a lane's task registration using canonical task/manifest/source proof and exact row identity "
        "and task revision fences. Retains the original row, history and custody; records an audited correction."
    ),
    "list_tool_domains": (
        "List the orchestrator and worker tool domains, optionally including the subtractive ops overlay."
    ),
    "activate_tool_domain": (
        "Persist a tool domain (domain='orchestrator'|'worker'|'ops'), plus optional skill_slugs, on the live "
        "task for the next server boot; this does not change the in-session roster."
    ),
    "manage_worktree_lane": "Compound tool: create, close, list, update routing, retire, land, supersede, or reopen worktree lanes. Use operation='upsert'|'close'|'list'|'update_routing'|'retire'|'land'|'supersede'|'reopen'. For reopen, pass task_ref, lane_id, expected_tip and worktree_path to restore a closed lane with an unlanded retained branch. For land, pass task_ref, lane_id, and expected_tip (the current full branch tip SHA); optional run_id makes retries idempotent. retire is dry-run by default (apply=false). supersede is a preview by default; pass branch, superseded_by, and integration_ref. A main integration_ref requires allow_main=true. Apply only with the plan_digest returned by the preview.",
    "get_lane_activity": "Read the current activity summary for a lane, including blockers, actions, findings, messages, and tests.",
    "turn_metrics": "Compound tool: record, list, or summarize turn metrics in one call. Use operation='record'|'list'|'summary'.",
    "lane_communication": "Compound tool: record, update, or list lane messages and briefs in one call. Use kind='message'|'brief' and operation='record'|'update'|'list'.",
    "worker_reports": "Compound tool: record or list worker reports in one call. Use operation='record'|'list'.",
    "plan_cursor": "Compound tool: create/update, fetch, or list plan cursors in one call. Use operation='upsert'|'get'|'list'.",
    "switch_task": "Create or reactivate the handoff row for task_ref without archiving or evicting other tasks; an archived task's objective is restored unless objective is passed.",
    "get_latest_slice_review_packet": "Resolve a completed slice review packet for a task. Omit slice selectors for the latest packet; pass slice_decision_id or slice_label to fetch a historical slice.",
    "reconcile_review_findings": "Compare open findings against current files and return a reconciliation summary for review workflows.",
    "get_review_findings_summary": "Return aggregate counts of review findings by status and severity for the active or requested task.",
    "manage_orchestrator": "Compound tool: start, query, pause, resume, stop, or run a single orchestrator cycle in one call. Use operation='start'|'status'|'pause'|'resume'|'stop'|'single_cycle'.",
    "manage_worker": "Compound tool: start, stop, resume, retry a saved handoff, query status, inspect event history, or start all worker daemons in one call. Use action='start'|'stop'|'resume'|'retry_handoff'|'status'|'event_history'|'start_all'.",
    "run_structured_turn": "Execute one synchronous structured bridge turn through a registered non-CLI backend.",
    "dispatch_lane_work": "Update lane dispatch parameters (model, backend, effort, test_cmd) for the next execution cycle. Optional test_cmd is a tri-state write: omit the argument to preserve the stored command; pass an empty string to clear the stored command. Review lanes are trust-gated here: trusted history-stripped remote backends automatically receive the bounded, redacted, secret-scanned subject declared in lane notes as review_subject.base_ref + review_subject.tip_ref; non-allowlisted backends return review_context_refused before dispatch. Brief text and context_targets can never select review-payload files. Optional include_context_packet + context_targets append a deterministic codemap lane-context packet to the brief (implementation note S12); auto when CLI present and targets provided. Surfaces packet_bytes/sections on the result; codemap absence degrades typed without failing dispatch. Optional actor is an explicit write-actor identity dict; when omitted, identity defaults to ambient resolution.",
    "run_offload_pass": (
        _OFFLOAD_PREVIEW_DOC +
        "Run one offload pass over an actionable lane: bounded execute→review→fix with a commit gate; positive "
        "token_budget and timeout_seconds are mandatory. Omit wait_seconds for the existing synchronous behavior; "
        "wait_seconds=0 durably queues a pass and returns pass_id with status=running. "
        "Typed outcomes (handoff_ready|review_complete|escalated|needs_guidance|rate_limited|transport_failure|"
        "completed_unreviewed|no_actionable_work|uncommitted_work|token_budget_exceeded|timeout|error|still_running|"
        "lane_not_found|self_verify_failed|self_verify_inconclusive|composer_violation_quarantined|checkpoint|"
        "server_stale_restart_required|admission_deferred|admission_refused|dispatch_refused|remote_required|"
        "worktree_unrecoverable|worktree_claim_held|remote_job_pending|ceremony_failed|review_incomplete|verification_failed|"
        "verification_skipped|verification_harness_error|"
        "guidance_contract_invalid). Execution terminal outcomes carry "
        "commit_landed, work_status (landed|not_landed|uncommitted_salvaged), ceremony_status "
        "(clean|failed|not_attempted), failed_stage, and findings. A still_running poll is ok=true, terminal=false. "
        "needs_guidance means the worker submitted a blocked/unverified handoff and is never merge-ready. "
        + _RUN_OFFLOAD_PASS_GUIDANCE_CONTRACT
        + "rate_limited means the remote provider refused with HTTP 429; wait for rate_limit_reset before re-dispatching. "
        "ceremony_failed means work landed but its handoff/reporting ceremony failed; recover the committed product. "
        "Post-review verification failure after convergence is verification_failed when a worker process ran and "
        "the lane-check reported failed tests. "
        + _REMOTE_JOB_PENDING_DOC
        + "A lane-check system_error is verification_harness_error and retains its specific reason. "
        "A verification_skipped outcome is emitted when review converged, but a known pre-rail error prevented the "
        "lane verification command from running. "
        "An omitted backend is resolved by offload_profiles.resolve_offload_backend_for_execution_mode "
        "from the bootstrap execution_mode; under remote_only an explicit local backend returns typed "
        "remote_required and is never silently substituted. The admitted off-box backends are those "
        "derive_remote_offload_backends() declares dispatchable_off_box. Optional speed=standard|fast is "
        "codex-remote only. Never auto-retries; recovery is a new explicit dispatch."
    ),
    "await_offload_pass": (
        "Bounded continuation for one offload pass, implemented as a single-id join through await_offload_passes. "
        "Long-poll (pass_id, wait_seconds) for the persisted pass outcome and progress snapshot. If the wait window "
        "expires while the pass is active, returns ok=true, terminal=false, outcome=still_running. "
        "It can collect a finished detached remote job when at least one second of the wait remains; with 0 it only reads."
    ),
    "await_offload_passes": "Multi-pass join over N offload pass ids: wait for terminal outcomes without coordinator O(N) hand-tracking. mode='all_complete' waits until every pass is terminal (or wait_seconds elapses); mode='first_failure' returns as soon as any pass terminally fails. Always returns a per-pass entry for every requested id (success, failure, empty_result, still_running, unknown). Partial failure does not sink siblings. wait_exhausted is always present so a deadline never silently looks like full completion. The join can collect a finished detached remote job whose pass record and job ledger bind the same delivery when at least one second of the wait remains; with 0 it only reads.",
    "dispatch_wave": (
        "Coordinator-side batch submission of COST_REMOTE (off-box) lanes through run_offload_pass: "
        "ready-frontier wave width, cost-class-branched admission (remote skips heavy-slot claim; gated "
        "classes serialise check+claim with reserved_slot_idx ownership), blocking join via await_offload_passes. "
        "Returns wave_id + dispatched/deferred/refused. Non-remote members (e.g. claude verify twins) are refused — "
        "the daemon owns them. "
        "lane_specs is a compatibility envelope: lane_id selects each member; routing, lane kind, budget, and timeout "
        "are derived from the lane manifest + worktree_lanes row and any supplied authority field must match. "
        f"Recognized compatibility authority fields include backend, token_budget (int>0), timeout_seconds (seconds, "
        f"must be > 0 — "
        f"no lower bound is applied). A wave member is refused above its backend's DECLARED cap: "
        f"codex-remote {CODEX_TIMEOUT_CAP}, grok-remote {GROK_TIMEOUT_CAP}, cursor-remote {CURSOR_TIMEOUT_CAP}. "
        f"A backend that declares no cap here (codex-subagent — bounded by its bridge timeout) is uncapped by "
        f"THIS gate, not unbounded. Optional: model, effort, speed (standard|fast; codex-remote only), brief"
    ),
    "lane_dag": (
        "Render the requested task's validated lane manifest as deterministic ASCII and JSON, including "
        "layers, critical path, tier, resource constraints, and the currently admitted ready-frontier width. "
        "This inspection surface never prompts or mutates task state."
    ),
    "host_reservation": "Manage leased host reservations through the VM authority; reserve/renew/release mutate the VM-side store and are not read-only. Returns typed success, refusal, configuration, transport, lock-timeout, or invalid-response outcomes.",
    "lane_status": "Read a bounded snapshot of non-terminal lane status using read-only census helpers. Optional task_ref limits the snapshot to one task; limit defaults to 20 and is clamped to 50; byte_cap defaults to 24576 and is clamped to 1024–65536. The call does not advance the persistent census window and returns truncation metadata.",
    "fleet_tree": "Read live host lineage as a deterministic graph of sessions, tasks, lanes, passes and jobs. Optional root_id follows containment and lineage edges; limit defaults to 200 (1–2000), byte_cap to 65536 (1024–65536). active_only=true keeps only lanes the ledger reports non-terminal (manifest lanes/passes need a live ledger row); task_ref keeps one task. Both filter inside the SQLite read, so terminal history never consumes limit; the envelope reports filters. Missing or ambiguous evidence remains unknown. No SSH, provisioning, cache writes or reaping.",
    "list_available_backends": "List supported execution backends and their capabilities. By default includes probed is_available plus availability_state/detail per backend so skills can route safely. Probing is NOT cheap: remote backends each make an SSH round-trip to the gate VM and openrouter-remote additionally calls an external HTTPS key-info endpoint, so a cold call can take tens of seconds. Probes are bounded — per-probe deadline 20s (WORKBAY_BACKEND_PROBE_TIMEOUT_S) and aggregate deadline 45s (WORKBAY_BACKEND_PROBE_AGGREGATE_TIMEOUT_S); backends that miss a deadline report availability_state=unknown with is_available=false. Pass probe=false for the cheap static declaration-only view (no SSH, no network, no subprocesses).",
    "get_metrics_summary": (
        "Return an ACE metrics snapshot for the active task covering token burn, context pressure, FTS5 "
        "retrieval, lane health, phase timing, and documentation fitness. Optional tier='junior'|'senior' "
        "adds only matching rows from the existing persisted dispatch-receipt ledger."
    ),
    "offload_preflight": (
        "Fail-Fast cross-harness offload pre-checks before dispatch: resolve agent to its offload profile "
        "(grok-cli|grok-remote|cursor-cli|cursor-remote|codex-subagent|codex-remote|openrouter-remote), "
        "validate reasoning_effort and any model pin, and require "
        "a clean worktree and positive token_budget. A token_budget below the lane-kind floor is refused before "
        "any remote availability probe runs. lane_kind=implement|review selects the floor (default implement "
        "unless the lane row supplies its kind): implement=120,000 tokens and review=80,000 tokens. "
        "WORKBAY_MIN_REMOTE_TOKEN_BUDGET may raise either floor when set to a positive integer; the effective "
        "floor is the maximum of the lane-kind floor and the override, non-positive overrides are ignored, and "
        "malformed values are errors. The check returns the selected backend/model/effort and derived single-cycle "
        "bounds (grok: max_turns+timeout; cursor-cli: timeout only, since cursor-agent has no --max-turns). "
        "Optional speed=standard|fast is codex-remote only. Also compares lane payload-rules content hashes vs "
        "primary main (docs/workbay/rules/**, packages/workbay-system/**/payload/docs/**) and warns (or fails "
        "when strict=true) when stale. Codemap index-freshness gate (implementation note S12): when codebase-memory-mcp CLI "
        "is available, may note codemap_stale (reindex via index_repository), codemap_divergence (different "
        "checkout — not cleared by reindex), codemap_incomparable (shas too short to compare — not cleared by "
        "reindex), or codemap_sha_unreadable (status carried no recognizable commit sha); CLI absent → "
        "codemap_unavailable skip note — never blocks. No implicit fallback: a failed check is refused, "
        "never rerouted to another backend; any capacity fallback must be an operator-authorised policy rule "
        "(default deny). The result carries execution_mode and execution_location (remote_vm | local_host)."
    ),
    "materialize_offload_manifest": _MATERIALIZE_OFFLOAD_MANIFEST_DESCRIPTION,
    "materialize_offload_lane_manifest": (
        f"{_MATERIALIZE_OFFLOAD_MANIFEST_DESCRIPTION} Use materialize_offload_manifest instead."
    ),
}

_CONTRACT_RELATIVE_PATH = HARNESS_CONTRACT_RELPATH
# The enable-path in this message MUST name the file the runtime actually reads
# (_daemons_enabled_for_workspace parses only the tracked contract; the legacy
# local/ overlay was removed in implementation note and is never consulted).
_DAEMONS_DISABLED_MESSAGE = (
    "Daemons are opt-in. Enable via `orchestrator.daemons.enabled: true` in "
    f"`{_CONTRACT_RELATIVE_PATH}` (read live per-call; no server restart needed). "
    "See `docs/workbay/consumer-setup.md § Daemons` for token-cost implications."
)


class DaemonsDisabledError(RuntimeError):
    """Raised when a daemon start surface is invoked while daemons are disabled."""


def _strip_yaml_comment(raw_line: str) -> str:
    in_single = False
    in_double = False
    escaped = False
    result: list[str] = []
    for char in raw_line:
        if escaped:
            result.append(char)
            escaped = False
            continue
        if char == "\\" and in_double:
            result.append(char)
            escaped = True
            continue
        if char == "'" and not in_double:
            in_single = not in_single
            result.append(char)
            continue
        if char == '"' and not in_single:
            in_double = not in_double
            result.append(char)
            continue
        if char == "#" and not in_single and not in_double:
            break
        result.append(char)
    return "".join(result).rstrip()


def _parse_daemons_enabled(contract_path: Path) -> bool | None:
    try:
        lines = contract_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return None

    in_orchestrator = False
    in_daemons = False
    for raw_line in lines:
        stripped = _strip_yaml_comment(raw_line)
        text = stripped.strip()
        if not text:
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        if indent == 0:
            in_orchestrator = text == "orchestrator:"
            in_daemons = False
            continue
        if not in_orchestrator:
            continue
        if indent <= 0:
            in_orchestrator = False
            in_daemons = False
            continue
        if indent == 2:
            in_daemons = text == "daemons:"
            continue
        if not in_daemons:
            continue
        if indent <= 2:
            in_daemons = False
            continue
        if indent == 4 and text.startswith("enabled:"):
            value = text.split(":", 1)[1].strip().lower()
            if value == "true":
                return True
            if value == "false":
                return False
            return None
    return None


def _daemons_enabled_for_workspace(workspace_root: Path) -> bool:
    # Contract resolution uses the default path only — the legacy
    # `surfaces.contracts` overlay override was removed (implementation note): it was dead
    # (no production writer; it read a manifest name the installer renames away).
    enabled = _parse_daemons_enabled(workspace_root / _CONTRACT_RELATIVE_PATH)
    return True if enabled is None else enabled


def _ensure_daemons_enabled() -> None:
    runtime = get_runtime_config()
    workspace_root = Path(runtime.workspace_root).expanduser().resolve()
    if _daemons_enabled_for_workspace(workspace_root):
        return
    raise DaemonsDisabledError(_DAEMONS_DISABLED_MESSAGE)


def _apply_tool_descriptions() -> None:
    for name, description in TOOL_DESCRIPTIONS.items():
        tool = globals().get(name)
        if tool is None:
            continue
        existing = getattr(tool, "__doc__", None)
        if existing and existing.strip():
            continue
        tool.__doc__ = description


@dataclass
class ToolEntry:
    """Registry entry for a single MCP tool."""

    name: str
    handler: Callable[..., Any]
    description: str
    deprecated_since: str | None = None  # Version string; non-None appends [DEPRECATED] to description


_ORCHESTRATOR_OPS_TOOL_NAMES = frozenset({"dispatch_wave", "lane_dag", "get_metrics_summary", "await_offload_passes"})
MAX_SKILL_SLUG_LENGTH = 1024
# Keep identical to workbay_handoff_mcp.api.MAX_SKILL_SLUG_LENGTH.


def _invalid_skill_slug_entries(skill_slugs: object) -> list[dict[str, object]]:
    if not isinstance(skill_slugs, list):
        return [{"index": None, "value": skill_slugs, "reason": "not_list"}]
    invalid: list[dict[str, object]] = []
    for index, slug in enumerate(skill_slugs):
        if not isinstance(slug, str):
            invalid.append({"index": index, "value": slug, "reason": "not_string"})
        elif not slug.strip():
            invalid.append({"index": index, "value": slug, "reason": "blank"})
        elif len(slug) > MAX_SKILL_SLUG_LENGTH:
            invalid.append({"index": index, "value": slug, "reason": "too_long"})
    return invalid


def _parse_roster_cell(value: object) -> list[str] | None:
    if value is None:
        return []
    if not isinstance(value, str):
        return None
    try:
        parsed = json.loads(value)
    except (TypeError, json.JSONDecodeError):
        return None
    if not isinstance(parsed, list) or not all(isinstance(item, str) for item in parsed):
        return None
    return parsed


def _ordered_union(existing: list[str], additions: list[str]) -> list[str]:
    result = list(dict.fromkeys(existing))
    seen = set(result)
    for item in additions:
        if item not in seen:
            result.append(item)
            seen.add(item)
    return result


def list_tool_domains(*, include_ops: bool = False) -> dict:
    domain_map = {
        "orchestrator": [
            entry.name
            for entry in _orchestrator_domain_tool_entries()
            if entry.name not in _ORCHESTRATOR_OPS_TOOL_NAMES
        ],
        "worker": [
            entry.name for entry in _worker_domain_tool_entries() if entry.name not in _ORCHESTRATOR_OPS_TOOL_NAMES
        ],
    }
    if include_ops:
        domain_map["ops"] = ["dispatch_wave", "lane_dag", "get_metrics_summary", "await_offload_passes"]
    return _json_response(
        {
            "ok": True,
            "domains": [{"name": name, "tools": tools} for name, tools in domain_map.items()],
            "effective_policy": "all",
            "resolved_task_ref": None,
            "floor_taken": False,
        }
    )


def activate_tool_domain(
    *, domain: str | None = None, skill_slugs: list[str] | None = None, task_ref: str | None = None
) -> dict:
    valid_domains = ("orchestrator", "worker", "ops")
    if task_ref is not None and (not isinstance(task_ref, str) or not task_ref.strip()):
        return _json_response({"ok": False, "error": "invalid_task_ref", "task_ref": task_ref})
    if skill_slugs is not None:
        invalid_skill_slugs = _invalid_skill_slug_entries(skill_slugs)
        if invalid_skill_slugs:
            return _json_response(
                {
                    "ok": False,
                    "error": "invalid_skill_slugs",
                    "invalid_skill_slugs": invalid_skill_slugs,
                    "max_length": MAX_SKILL_SLUG_LENGTH,
                }
            )
    if domain not in valid_domains:
        return _json_response({"ok": False, "error": "unknown_domain", "domain": domain, "valid": list(valid_domains)})

    with _get_db_connection(begin_immediate=True) as conn:
        try:
            resolved_task_ref = _resolve_task_ref(conn, task_ref)
        except (ValueError, sqlite3.Error):
            return _json_response({"ok": False, "error": "no_live_task"})

        live = conn.execute(
            "SELECT 1 FROM handoff_state WHERE task_ref = ? AND status IN ('in_progress', 'review', 'blocked')",
            (resolved_task_ref,),
        ).fetchone()
        if live is None:
            return _json_response({"ok": False, "error": "no_live_task"})

        row = conn.execute(
            "SELECT skill_slugs, activated_domains FROM task_tool_roster WHERE task_ref = ?",
            (resolved_task_ref,),
        ).fetchone()
        stored_slugs = _parse_roster_cell(row["skill_slugs"]) if row is not None else []
        if stored_slugs is None:
            return _json_response({"ok": False, "error": "invalid_roster_json", "column": "skill_slugs"})
        stored_domains = _parse_roster_cell(row["activated_domains"]) if row is not None else []
        if stored_domains is None:
            return _json_response({"ok": False, "error": "invalid_roster_json", "column": "activated_domains"})
        merged_slugs = _ordered_union(stored_slugs, skill_slugs or [])
        merged_domains = _ordered_union(stored_domains, [domain])
        slug_value = json.dumps(merged_slugs) if skill_slugs is not None or stored_slugs else None
        conn.execute(
            """
            INSERT INTO task_tool_roster (task_ref, skill_slugs, activated_domains, updated_at)
            VALUES (?, ?, ?, datetime('now'))
            ON CONFLICT(task_ref) DO UPDATE SET
                skill_slugs=excluded.skill_slugs,
                activated_domains=excluded.activated_domains,
                updated_at=excluded.updated_at
            """,
            (resolved_task_ref, slug_value, json.dumps(merged_domains)),
        )
        return _json_response(
            {
                "ok": True,
                "task_ref": resolved_task_ref,
                "activated_domains": merged_domains,
                "skill_slugs": merged_slugs if slug_value is not None else None,
            }
        )


def resource_retention(
    *,
    command: Literal["plan", "probe", "status", "history", "apply", "verification"],
    payload: dict[str, Any] | None = None,
) -> dict:
    """Inspect registered resources; dry-run apply, external durable history.

    Host provisions WORKBAY_RESOURCE_RUNTIME_ROOT/runtime.json. Payload contains
    registered resource/plan IDs, never authority, proofs, paths or commands.
    """
    from workbay_orchestrator_mcp.orchestration.resource_runtime import run_public

    return run_public(command, payload)


def _orchestrator_domain_tool_entries() -> list[ToolEntry]:
    return [
        ToolEntry(
            "resource_retention",
            resource_retention,
            "Plan/probe registered resources, query durable status/history, verify native evidence, or apply (dry-run by default).",
        ),
        ToolEntry("rebind_worktree_lane", rebind_worktree_lane, TOOL_DESCRIPTIONS["rebind_worktree_lane"]),
        ToolEntry("manage_worktree_lane", manage_worktree_lane, TOOL_DESCRIPTIONS["manage_worktree_lane"]),
        ToolEntry("get_lane_activity", get_lane_activity, TOOL_DESCRIPTIONS["get_lane_activity"]),
        ToolEntry("lane_communication", lane_communication, TOOL_DESCRIPTIONS["lane_communication"]),
        ToolEntry("plan_cursor", plan_cursor, TOOL_DESCRIPTIONS["plan_cursor"]),
        ToolEntry("switch_task", switch_task, TOOL_DESCRIPTIONS["switch_task"]),
        ToolEntry(
            "get_latest_slice_review_packet",
            get_latest_slice_review_packet,
            TOOL_DESCRIPTIONS["get_latest_slice_review_packet"],
        ),
        ToolEntry(
            "reconcile_review_findings", reconcile_review_findings, TOOL_DESCRIPTIONS["reconcile_review_findings"]
        ),
        ToolEntry(
            "get_review_findings_summary", get_review_findings_summary, TOOL_DESCRIPTIONS["get_review_findings_summary"]
        ),
        ToolEntry("manage_orchestrator", manage_orchestrator, TOOL_DESCRIPTIONS["manage_orchestrator"]),
        ToolEntry("dispatch_wave", dispatch_wave, TOOL_DESCRIPTIONS["dispatch_wave"]),
        ToolEntry("lane_dag", lane_dag, TOOL_DESCRIPTIONS["lane_dag"]),
        ToolEntry("host_reservation", host_reservation, TOOL_DESCRIPTIONS["host_reservation"]),
        ToolEntry("lane_status", lane_status, TOOL_DESCRIPTIONS["lane_status"]),
        ToolEntry("fleet_tree", fleet_tree, TOOL_DESCRIPTIONS["fleet_tree"]),
        ToolEntry("offload_preflight", offload_preflight, TOOL_DESCRIPTIONS["offload_preflight"]),
        ToolEntry(
            "materialize_offload_manifest",
            materialize_offload_manifest,
            TOOL_DESCRIPTIONS["materialize_offload_manifest"],
        ),
        ToolEntry("list_available_backends", list_available_backends, TOOL_DESCRIPTIONS["list_available_backends"]),
        ToolEntry("get_metrics_summary", get_metrics_summary, TOOL_DESCRIPTIONS["get_metrics_summary"]),
    ]


def _worker_domain_tool_entries() -> list[ToolEntry]:
    return [
        ToolEntry("manage_worker", manage_worker, TOOL_DESCRIPTIONS["manage_worker"]),
        ToolEntry("worker_reports", worker_reports, TOOL_DESCRIPTIONS["worker_reports"]),
        ToolEntry("run_structured_turn", run_structured_turn, TOOL_DESCRIPTIONS["run_structured_turn"]),
        ToolEntry("dispatch_lane_work", dispatch_lane_work, TOOL_DESCRIPTIONS["dispatch_lane_work"]),
        ToolEntry("run_offload_pass", run_offload_pass, TOOL_DESCRIPTIONS["run_offload_pass"]),
        ToolEntry("await_offload_pass", await_offload_pass, TOOL_DESCRIPTIONS["await_offload_pass"]),
        ToolEntry("await_offload_passes", await_offload_passes, TOOL_DESCRIPTIONS["await_offload_passes"]),
        ToolEntry("turn_metrics", turn_metrics, TOOL_DESCRIPTIONS["turn_metrics"]),
    ]


def _catalog_tool_entries() -> list[ToolEntry]:
    return [
        ToolEntry("list_tool_domains", list_tool_domains, TOOL_DESCRIPTIONS["list_tool_domains"]),
        ToolEntry("activate_tool_domain", activate_tool_domain, TOOL_DESCRIPTIONS["activate_tool_domain"]),
    ]


def _current_tool_entries() -> list[ToolEntry]:
    return _orchestrator_domain_tool_entries() + _worker_domain_tool_entries() + _catalog_tool_entries()


def _snapshot_registry(phase: str = "current") -> list[ToolEntry]:
    if phase != "current":
        raise ValueError("Unknown snapshot phase. The orchestrator tools snapshot only supports 'current'.")
    return _current_tool_entries()


def _build_tool_registry() -> list[ToolEntry]:
    """Build the orchestrator MCP tool registry (called lazily after all handlers defined)."""
    return _current_tool_entries()


def _orchestration_dir() -> Path:
    """Return the path to the workbay_orchestrator_mcp/orchestration/ package directory."""
    return Path(__file__).resolve().parent / "orchestration"


def _import_orchestration_module(name: str) -> Any:
    """Import a module from workbay_orchestrator_mcp.orchestration by bare name.

    Keeps the orchestration/ directory on sys.path so the orchestration
    scripts that rely on bare sibling imports (e.g. ``backend_adapter``)
    continue to work after being imported as a proper subpackage.
    """
    orchestration_dir = _orchestration_dir()
    if str(orchestration_dir) not in sys.path:
        sys.path.insert(0, str(orchestration_dir))
    bare_module = sys.modules.get(name)
    if bare_module is not None:
        return bare_module
    return importlib.import_module(f"workbay_orchestrator_mcp.orchestration.{name}")


def _runtime_pythonpath() -> str:
    package_root = Path(__file__).resolve().parents[4]
    disallowed_parts = {
        str(package_root / "packages" / "mcp-workbay-handoff" / "src"),
        str(package_root / "packages" / "mcp-workbay-orchestrator" / "src"),
    }
    pythonpath_parts = [
        str(package_root / "packages" / "workbay-codex-bridge" / "src"),
    ]
    existing = os.environ.get("PYTHONPATH")
    if existing:
        pythonpath_parts.extend(part for part in existing.split(":") if part and part not in disallowed_parts)
    return ":".join(part for part in pythonpath_parts if part)


def _daemon_runtime_env() -> dict[str, str]:
    env = dict(os.environ)
    runtime_pythonpath = _runtime_pythonpath()
    if runtime_pythonpath:
        env["PYTHONPATH"] = runtime_pythonpath
    return env


def _orchestrator_paths() -> dict[str, Path]:
    config = get_runtime_config()
    state_dir = config.state_dir
    return {
        "workspace_root": config.workspace_root,
        "state_dir": state_dir,
        "lock_path": state_dir / "orchestrator.lock",
        "pause_path": state_dir / "daemon-paused",
        "log_dir": config.workspace_root / "logs" / "daemon",
        "log_path": config.workspace_root / "logs" / "daemon" / "orchestrator.jsonl",
        "script_path": _orchestration_dir() / "orchestrator_daemon.py",
    }


def _worker_paths() -> dict[str, Path]:
    config = get_runtime_config()
    state_dir = config.state_dir
    log_dir = config.workspace_root / "logs" / "worker-daemon"
    return {
        "workspace_root": config.workspace_root,
        "state_dir": state_dir,
        "handoff_db_path": config.db_path,
        "log_dir": log_dir,
        "script_path": _orchestration_dir() / "worker_daemon.py",
    }


class _LaneOmittedFromManifest(FileNotFoundError):
    """The task manifest was read successfully and has no entry for this lane."""


def _worker_lane_config(task_ref: str, lane_id: str) -> dict[str, Any]:
    lane_manifest = _import_orchestration_module("lane_manifest")
    lane = lane_manifest.get_lane_config(task_ref, lane_id, orchestrator_root=str(get_runtime_config().workspace_root))
    if not isinstance(lane, dict):
        raise _LaneOmittedFromManifest(f"Lane '{lane_id}' is not defined in the manifest for task '{task_ref}'.")
    return lane


def _resolve_lane_base_ref(
    *,
    primary_repo: Path,
    task_ref: str,
    lane_id: str,
    lane_row: Mapping[str, Any] | None,
    allow_legacy_main: bool = True,
) -> str | None:
    """Resolve the creation base only for a planned lane."""
    if lane_row is None or lane_row.get("status") != "planned":
        return None
    row_branch = lane_row.get("branch")
    if not isinstance(row_branch, str) or not row_branch.strip():
        return None
    row_branch = row_branch.strip()
    lane_branch = row_branch.removeprefix("refs/heads/")
    from workbay_orchestrator_mcp.orchestration import lane_postmerge  # noqa: PLC0415

    try:
        lane_manifest = _import_orchestration_module("lane_manifest")
        manifest = lane_manifest.load_manifest(task_ref, orchestrator_root=str(primary_repo))
    except FileNotFoundError:
        manifest_path = lane_manifest.manifest_dir(orchestrator_root=str(primary_repo)) / f"{task_ref}.json"
        if os.path.lexists(manifest_path):
            return None
    except (OSError, RuntimeError, ValueError) as exc:
        _logger.warning("cannot resolve creation base task_ref=%s lane_id=%s: %s", task_ref, lane_id, exc)
        return None
    else:
        lanes = manifest.get("lanes") if isinstance(manifest, Mapping) else None
        lane = lanes.get(lane_id) if isinstance(lanes, Mapping) else None
        if not isinstance(lane, Mapping):
            return None
        manifest_branch = lane.get("branch")
        manifest_path = lane.get("worktree_path")
        row_path = lane_row.get("worktree_path")
        if not isinstance(manifest_branch, str) or manifest_branch.strip() != row_branch:
            return None
        if not isinstance(manifest_path, str) or not manifest_path.strip():
            return None
        if not isinstance(row_path, str) or not row_path.strip():
            return None
        try:
            expanded = worktree_root.expand_lane_path(manifest_path, orchestrator_root=primary_repo)
            if Path(expanded).expanduser().resolve() != Path(row_path).expanduser().resolve():
                return None
        except (OSError, RuntimeError, ValueError):
            return None
        if "base_sha" in lane or "base_sha" in manifest:
            pin = lane.get("base_sha", manifest.get("base_sha"))
            sha = pin.strip() if isinstance(pin, str) else ""
            return sha if re.fullmatch(r"[0-9a-fA-F]{40}", sha) and sha != lane_branch else None
        try:
            task_manifest_path = lane_manifest.manifest_dir(orchestrator_root=str(primary_repo)) / f"{task_ref}.json"
            branches = lane_postmerge._declared_integration_branches(manifest, path=task_manifest_path)
        except (OSError, RuntimeError, ValueError, lane_postmerge.ManifestResolutionError) as exc:
            _logger.warning("cannot resolve creation base task_ref=%s lane_id=%s: %s", task_ref, lane_id, exc)
            return None
        if len(branches) != 1:
            return None
        base = branches[0].removeprefix("refs/heads/")
        return f"refs/heads/{base}" if base != lane_branch else None

    try:
        with core._get_db_connection() as conn:
            parent = conn.execute(
                "SELECT target_branch, status FROM handoff_state WHERE task_ref = ?", (task_ref,)
            ).fetchone()
    except (OSError, RuntimeError, sqlite3.Error) as exc:
        _logger.warning("cannot read creation base task_ref=%s lane_id=%s: %s", task_ref, lane_id, exc)
        return None
    if parent is not None and parent["status"] not in LIVE_ACTIVE_STATUSES:
        return None
    target_branch = str(parent["target_branch"] or "").strip().removeprefix("refs/heads/") if parent is not None else ""
    if target_branch and target_branch != lane_branch:
        return f"refs/heads/{target_branch}" if lane_postmerge._is_valid_integration_branch_name(target_branch) else None
    return "refs/heads/main" if allow_legacy_main and lane_branch != "main" else None


def _planned_offload_base_ref(prepared: dict, lane_id: str) -> str | None:
    primary = prepared["paths"]["workspace_root"]
    base_ref = _resolve_lane_base_ref(
        primary_repo=primary, task_ref=prepared["task_ref"], lane_id=lane_id, lane_row=prepared["lane_row"],
        allow_legacy_main=False,
    )
    if base_ref is None:
        return None
    lane_worktree = _import_orchestration_module("lane_worktree")
    try:
        return base_ref if lane_worktree._resolve_base_commit(primary, base_ref) else None
    except (OSError, subprocess.SubprocessError) as exc:
        _logger.warning("cannot verify creation base task_ref=%s lane_id=%s: %s", prepared["task_ref"], lane_id, exc)
        return None


def _planned_offload_preview_fields(prepared: dict, lane_id: str) -> dict[str, str]:
    base_ref = _planned_offload_base_ref(prepared, lane_id)
    if base_ref is None:
        return {}
    lane_worktree = _import_orchestration_module("lane_worktree")
    branch = prepared["lane_row"]["branch"].strip()
    primary = prepared["paths"]["workspace_root"]
    checkout = prepared["worktree_path"]
    probe = lane_worktree.preview_lane_worktree(
        primary_repo=primary, worktree_path=checkout, branch=branch, base_ref=base_ref, lane_id=lane_id
    )
    if not probe.ok:
        return {}
    return {
        "planned_branch": branch,
        "planned_worktree_path": str(checkout),
        "planned_base_ref": f"refs/heads/{branch}" if lane_worktree._branch_resolves(primary, branch) else base_ref,
    }


def _execution_mode_policy_root(worktree_path: Path, primary_root: Path) -> Path:
    lane_worktree = _import_orchestration_module("lane_worktree")
    try:
        if (worktree_path / ".workbay-bootstrap.json").is_file() and lane_worktree._is_git_worktree(worktree_path):
            args = ("rev-parse", "--path-format=absolute", "--git-common-dir")
            checkout = lane_worktree._git(worktree_path, *args, timeout=5)
            primary = lane_worktree._git(primary_root, *args, timeout=5)
            if checkout.returncode == primary.returncode == 0:
                checkout_dir = Path(checkout.stdout.removesuffix("\n"))
                primary_dir = Path(primary.stdout.removesuffix("\n"))
                if (
                    checkout_dir.is_absolute()
                    and primary_dir.is_absolute()
                    and checkout_dir.resolve(strict=True) == primary_dir.resolve(strict=True)
                ):
                    return worktree_path
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        _logger.warning("cannot verify lane execution policy root %s: %s", worktree_path, exc)
    return primary_root


def _stamp_rematerialized_payload(
    body: dict,
    *,
    rematerialized: bool,
    flag_key: str | None,
) -> dict:
    """Stamp the re-materialization operator receipt on an emitted API payload.

    Shared by ``worker_start`` and ``_run_offload_pass_impl`` so the knowledge
    lives once ([REF-26]). The flag is an operator receipt, not a recovery
    control-plane key — no production reader gates on it.
    """
    if rematerialized and flag_key:
        return {**body, flag_key: True}
    return body


def _preferred_backend_from_lane_config(lane_cfg: Any) -> str | None:
    """Extract a non-empty preferred_backend pin from a lane config dict/object."""
    if isinstance(lane_cfg, dict):
        raw_pin = lane_cfg.get("preferred_backend")
    elif lane_cfg is not None:
        raw_pin = getattr(lane_cfg, "preferred_backend", None)
    else:
        return None
    pin = str(raw_pin).strip() if raw_pin else None
    return pin or None


def _resolve_admission_backend_candidate(
    backend: str | None,
    *,
    task_ref: str,
    lane_id: str,
    lane_row: dict[str, Any] | None = None,
    lane_config: Any = None,
    workspace_root: Path | str | None = None,
) -> tuple[str | None, dict[str, Any]]:
    """Resolve admission/execution backend candidate before mode defaulting.

    Precedence (pinned by tests; do not invert the top two tiers):
      explicit arg > manifest preferred_backend pin > lane row backend

    Returns ``(candidate, meta)`` where ``candidate`` is None when every tier
    is empty (caller then applies execution-mode default), and ``meta`` may
    carry ``pin_lookup_error`` when the manifest pin lookup raised.
    """
    meta: dict[str, Any] = {}
    explicit = str(backend).strip() if backend is not None and str(backend).strip() else None

    pin_backend: str | None = None
    pin_lookup_error: str | None = None
    if lane_config is not None:
        pin_backend = _preferred_backend_from_lane_config(lane_config)
    else:
        try:
            lane_manifest = _import_orchestration_module("lane_manifest")
            root = str(workspace_root) if workspace_root is not None else str(get_runtime_config().workspace_root)
            lane_cfg = lane_manifest.get_lane_config(
                task_ref,
                lane_id,
                orchestrator_root=root,
            )
            pin_backend = _preferred_backend_from_lane_config(lane_cfg)
        except Exception as exc:  # noqa: BLE001 — pin lookup must never crash admission [AGT-10]
            pin_lookup_error = f"{type(exc).__name__}: {exc}"
            pin_backend = None
            _logger.warning(
                "manifest preferred_backend pin lookup failed task_ref=%s lane_id=%s: %s",
                task_ref,
                lane_id,
                pin_lookup_error,
            )
            meta["pin_lookup_error"] = pin_lookup_error

    row_backend: str | None = None
    if isinstance(lane_row, dict):
        raw_row = lane_row.get("backend")
        row_backend = str(raw_row).strip() if raw_row else None
        row_backend = row_backend or None

    # Explicit wins over pin; pin wins over lane row. Never invert explicit/pin.
    candidate = explicit or pin_backend or row_backend
    if pin_backend is not None:
        meta["pin_backend"] = pin_backend
    if row_backend is not None:
        meta["row_backend"] = row_backend
    if explicit is not None:
        meta["explicit_backend"] = explicit
    return candidate, meta


def _lane_kind_from_row(lane_row: Mapping[str, Any] | None) -> str:
    """Read stock identity from the lane row; never a call-site literal."""
    from workbay_orchestrator_mcp.orchestration.host_resources import (
        derive_stock_lane_kind,
    )

    return derive_stock_lane_kind(lane_row=lane_row if isinstance(lane_row, Mapping) else None)


def _evaluate_host_admission(
    workspace_root: Path,
    *,
    cost_class: str = "heavy",
    exclude_slots: frozenset[int] = frozenset(),
    lane_kind: str | None = None,
    lane_row: Mapping[str, Any] | None = None,
) -> Any:
    """internal: live host-memory admission verdict for a spawn edge.

    Never raises — a probe/registry failure degrades inside the probe (pressure
    ``warn``) rather than crashing the dispatch surface.

    ``WORKBAY_HOSTGOV_DISABLE=1`` bypasses the probe entirely and returns an
    unenforced allow. This keeps the hermetic test suite independent of the
    runner's live memory state (the orchestrator conftest sets it) and gives
    operators an env-level kill switch equivalent to ``enforcement: off``.

    ``exclude_slots`` is forwarded only on the live (non-disabled) path so a
    coordinator that already holds a heavy slot does not self-count it
    (implementation note S3). Ownership is verified inside ``count_held_heavy_slots``.
    """
    from workbay_orchestrator_mcp.orchestration.host_resources import (
        AdmissionDecision,
        HostResources,
        derive_stock_lane_kind,
        resolve_live_admission,
    )

    if os.environ.get("WORKBAY_HOSTGOV_DISABLE") == "1":
        return AdmissionDecision(
            "allow",
            "admission disabled (WORKBAY_HOSTGOV_DISABLE=1)",
            cost_class,
            0,
            0,
            False,
            HostResources(platform="disabled"),
        )
    # The returned decision owns its stock reservation.  The caller must keep
    # it through the protected materialisation/dispatch transition and release
    # it on every exit path.  Releasing here lets two callers both pass through
    # the final stock slot before either one materialises its lane.
    kind = derive_stock_lane_kind(lane_kind, lane_row=lane_row)
    return resolve_live_admission(workspace_root, cost_class, exclude_slots=exclude_slots, lane_kind=kind)


def _admission_gate_error(
    admission: Any,
    *,
    override: bool,
    task_ref: str | None,
    workspace_root: Path | None = None,
    surface: str = "dispatch",
    lane_id: str | None = None,
) -> dict[str, Any] | None:
    """Structured recoverable error for a hard-gated spawn, or None to proceed.

    ``allow`` (or an unenforced ``warn_only``/``off`` downgrade, which the
    decision already reports as ``allow``) proceeds. An enforced ``refuse``/
    ``defer`` blocks unless ``override`` is set. Blocks are recorded as
    best-effort handoff decision telemetry (internal D6) when a
    ``workspace_root`` is supplied.
    """
    if override:
        # D5 reset: an explicit operator override also clears the post-crash
        # breaker marker so the next non-overridden spawn is back at full width.
        if workspace_root is not None and task_ref:
            from workbay_orchestrator_mcp.orchestration.host_resources import (
                clear_crash_breaker,
            )

            if clear_crash_breaker(workspace_root, task_ref):
                _logger.info("admission_override cleared the crash-breaker marker for %s", task_ref)
        return None
    if admission.decision == "allow":
        return None
    from workbay_orchestrator_mcp.orchestration.host_resources import (
        format_admission_gate_error,
        record_admission_telemetry,
    )

    if workspace_root is not None:
        record_admission_telemetry(workspace_root, admission, surface=surface, task_ref=task_ref, lane_id=lane_id)
    error_kind = "admission_refused" if admission.decision == "refuse" else "admission_deferred"
    payload: dict[str, Any] = {
        "ok": False,
        # Carry `outcome` as well as `error_kind`: worker_start's sibling
        # fail-fasts (no_actionable_work, missing worktree) all set `outcome`,
        # and dispatch_lane_work reads worker_start_result.get("outcome") to
        # avoid masking a refusal behind its own ok:True — without this key an
        # admission refusal would surface as a *successful* dispatch outcome.
        "outcome": error_kind,
        "error": format_admission_gate_error(admission),
        "error_kind": error_kind,
        "admission": admission.to_dict(),
    }
    if admission.reason_code is not None:
        payload["refusal_reason"] = admission.reason_code
    if task_ref:
        payload["task_ref"] = task_ref
    return payload


def _read_lock_pid(lock_path: Path) -> int | None:
    if not lock_path.exists():
        return None
    try:
        payload = json.loads(lock_path.read_text())
    except (OSError, json.JSONDecodeError):
        return None
    pid = payload.get("pid")
    return int(pid) if isinstance(pid, int) or isinstance(pid, str) and str(pid).isdigit() else None


def _pid_is_running(pid: int | None) -> bool:
    if pid is None:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _last_log_event(log_path: Path) -> dict[str, Any] | None:
    if not log_path.exists():
        return None
    try:
        for line in reversed(log_path.read_text().splitlines()):
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict):
                return payload
    except OSError:
        return None
    return None


def _count_log_events(log_path: Path, event_name: str) -> int:
    if not log_path.exists():
        return 0
    try:
        count = 0
        for line in log_path.read_text().splitlines():
            if not line.strip():
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict) and payload.get("event") == event_name:
                count += 1
        return count
    except OSError:
        return 0


def _load_response_payload(payload: dict[str, Any] | str | bytes | bytearray) -> dict[str, Any]:
    if isinstance(payload, dict):
        return payload
    loaded = json.loads(payload)
    if not isinstance(loaded, dict):
        raise TypeError(f"Expected object payload, got {type(loaded).__name__}")
    return loaded


# ---------------------------------------------------------------------------
# Orchestration wrapper tools
# ---------------------------------------------------------------------------


def orchestrator_start(
    task_ref: str,
    backend: str = "codex-cli",
    poll_interval: int = 60,
    single_pass: bool = False,
    worker_start_mode: str = "mcp",
    worker_reasoning_effort: str = "auto",
    model: str | None = None,
) -> dict:
    paths = _orchestrator_paths()
    try:
        backend_registry = _import_orchestration_module("backend_registry")
        backend_name = backend_registry.validate_backend(backend)
    except RuntimeError as exc:
        return core._json_response({"ok": False, "error": str(exc)})

    existing_pid = _read_lock_pid(paths["lock_path"])
    if _pid_is_running(existing_pid):
        return core._json_response(
            {
                "ok": False,
                "error": "Orchestrator daemon is already running.",
                "pid": existing_pid,
                "lock_path": str(paths["lock_path"]),
            }
        )

    env = _daemon_runtime_env()
    cmd = [
        resolve_lane_python(paths["workspace_root"]),
        str(paths["script_path"]),
        "run",
        "--orchestrator-root",
        str(paths["workspace_root"]),
        "--state-dir",
        str(paths["state_dir"]),
        "--task-ref",
        task_ref,
        "--backend",
        backend_name,
        "--poll-interval",
        str(poll_interval),
        "--worker-start-mode",
        worker_start_mode,
        "--worker-reasoning-effort",
        worker_reasoning_effort,
    ]
    if model:
        cmd.extend(["--model", model])
    if single_pass:
        cmd.append("--single-pass")
    log_dir = paths["log_dir"]
    log_dir.mkdir(parents=True, exist_ok=True)
    stderr_fh = (log_dir / "orchestrator.stderr").open("a")
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=str(paths["workspace_root"]),
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=stderr_fh,
            start_new_session=True,
        )
    finally:
        stderr_fh.close()
    return core._json_response(
        {
            "ok": True,
            "pid": proc.pid,
            "lock_path": str(paths["lock_path"]),
            "backend": backend_name,
            "single_pass": single_pass,
            "worker_start_mode": worker_start_mode,
            "worker_reasoning_effort": worker_reasoning_effort,
        }
    )


def orchestrator_status() -> dict:
    paths = _orchestrator_paths()
    orchestrator_daemon = _import_orchestration_module("orchestrator_daemon")
    status = orchestrator_daemon.daemon_status(paths["state_dir"], paths["log_dir"])
    pid = None
    lock_info = status.get("lock")
    if isinstance(lock_info, dict):
        raw_pid = lock_info.get("pid")
        if isinstance(raw_pid, int) or isinstance(raw_pid, str) and str(raw_pid).isdigit():
            pid = int(raw_pid)
    running = _pid_is_running(pid)
    last_event = _last_log_event(paths["log_path"])
    task_ref = None
    if isinstance(last_event, dict):
        raw_task_ref = last_event.get("task_ref")
        if isinstance(raw_task_ref, str) and raw_task_ref.strip():
            task_ref = raw_task_ref
    return core._json_response(
        {
            "ok": True,
            "running": running,
            "pid": pid,
            "task_ref": task_ref,
            "cycle_count": _count_log_events(paths["log_path"], "cycle_end"),
            "last_event": last_event,
            "paused": bool(status.get("paused")),
            "lock_path": str(paths["lock_path"]),
            "status": status,
        }
    )


def orchestrator_pause() -> dict:
    paths = _orchestrator_paths()
    orchestrator_daemon = _import_orchestration_module("orchestrator_daemon")
    orchestrator_daemon.daemon_pause(paths["state_dir"])
    return core._json_response(
        {
            "ok": True,
            "paused": True,
            "pause_path": str(paths["pause_path"]),
        }
    )


def orchestrator_resume() -> dict:
    paths = _orchestrator_paths()
    orchestrator_daemon = _import_orchestration_module("orchestrator_daemon")
    orchestrator_daemon.daemon_resume(paths["state_dir"])
    return core._json_response(
        {
            "ok": True,
            "paused": False,
            "pause_path": str(paths["pause_path"]),
        }
    )


def orchestrator_stop(force: bool = False, wait_seconds: float = 5.0) -> dict:
    paths = _orchestrator_paths()
    pid = _read_lock_pid(paths["lock_path"])
    if not _pid_is_running(pid):
        return core._json_response(
            {
                "ok": True,
                "running": False,
                "pid": pid,
                "exit_code": None,
            }
        )

    sig = signal.SIGKILL if force else signal.SIGTERM
    if pid is None:
        return core._json_response({"ok": False, "error": "Orchestrator lock exists but no pid could be read."})
    os.kill(pid, sig)
    deadline = time.monotonic() + max(wait_seconds, 0.0)
    while time.monotonic() < deadline:
        if not _pid_is_running(pid):
            return core._json_response(
                {
                    "ok": True,
                    "running": False,
                    "pid": pid,
                    "exit_code": -int(sig),
                }
            )
        time.sleep(0.05)
    return core._json_response(
        {
            "ok": False,
            "error": f"Orchestrator daemon did not exit after {signal.Signals(sig).name}.",
            "running": True,
            "pid": pid,
        }
    )


def orchestrator_single_cycle(
    task_ref: str,
    backend: str = "codex-cli",
    dry_run: bool = False,
    timeout_seconds: float = 300.0,
    worker_start_mode: str = "mcp",
    worker_reasoning_effort: str = "auto",
    model: str | None = None,
) -> dict:
    """Run one orchestrator cycle synchronously (dispatch, poll, intake, verify)."""
    paths = _orchestrator_paths()
    try:
        backend_registry = _import_orchestration_module("backend_registry")
        backend_name = backend_registry.validate_backend(backend)
    except RuntimeError as exc:
        return core._json_response({"ok": False, "error": str(exc)})

    env = _daemon_runtime_env()
    cmd = [
        resolve_lane_python(paths["workspace_root"]),
        str(paths["script_path"]),
        "run",
        "--orchestrator-root",
        str(paths["workspace_root"]),
        "--task-ref",
        task_ref,
        "--backend",
        backend_name,
        "--worker-start-mode",
        worker_start_mode,
        "--worker-reasoning-effort",
        worker_reasoning_effort,
        "--single-pass",
    ]
    if model:
        cmd.extend(["--model", model])
    if dry_run:
        cmd.append("--dry-run")
    try:
        result = subprocess.run(
            cmd,
            cwd=str(paths["workspace_root"]),
            env=env,
            capture_output=True,
            text=True,
            timeout=max(timeout_seconds, 1.0),
        )
    except subprocess.TimeoutExpired:
        return core._json_response(
            {
                "ok": False,
                "error": f"Orchestrator single cycle timed out after {timeout_seconds} seconds.",
            }
        )
    return core._json_response(
        {
            "ok": result.returncode == 0,
            "exit_code": result.returncode,
            "backend": backend_name,
            "dry_run": dry_run,
            "worker_start_mode": worker_start_mode,
            "worker_reasoning_effort": worker_reasoning_effort,
            "stderr": result.stderr[-2000:] if result.stderr else "",
        }
    )


def manage_orchestrator(
    operation: Annotated[
        Literal["pause", "resume", "single_cycle", "start", "status", "stop"],
        Field(
            description=(
                "Orchestrator-daemon operation to perform. start/stop/pause/resume/status "
                "manage daemon lifecycle; single_cycle runs one orchestration pass then exits."
            )
        ),
    ],
    task_ref: str | None = None,
    backend: str = "codex-cli",
    poll_interval: int = 60,
    single_pass: bool = False,
    worker_start_mode: str = "mcp",
    worker_reasoning_effort: str = "auto",
    model: str | None = None,
    force: bool = False,
    wait_seconds: float = 5.0,
    dry_run: bool = False,
    timeout_seconds: float = 300.0,
) -> dict:
    """Compound tool for orchestrator-daemon lifecycle and single-cycle operations."""
    valid_operations = {"pause", "resume", "single_cycle", "start", "status", "stop"}
    if operation not in valid_operations:
        return core._json_response(
            {"ok": False, "error": f"Invalid operation. Valid: {', '.join(sorted(valid_operations))}"}
        )
    if operation in {"start", "single_cycle"} and (task_ref is None or not str(task_ref).strip()):
        return core._json_response({"ok": False, "error": f"Operation '{operation}' requires task_ref."})
    if operation in {"start", "single_cycle"}:
        try:
            _ensure_daemons_enabled()
        except DaemonsDisabledError as exc:
            return core._json_response({"ok": False, "error": str(exc)})
    if operation == "start":
        return orchestrator_start(
            task_ref=str(task_ref),
            backend=backend,
            poll_interval=poll_interval,
            single_pass=single_pass,
            worker_start_mode=worker_start_mode,
            worker_reasoning_effort=worker_reasoning_effort,
            model=model,
        )
    if operation == "status":
        return orchestrator_status()
    if operation == "pause":
        return orchestrator_pause()
    if operation == "resume":
        return orchestrator_resume()
    if operation == "stop":
        return orchestrator_stop(force=force, wait_seconds=wait_seconds)
    return orchestrator_single_cycle(
        task_ref=str(task_ref),
        backend=backend,
        dry_run=dry_run,
        timeout_seconds=timeout_seconds,
        worker_start_mode=worker_start_mode,
        worker_reasoning_effort=worker_reasoning_effort,
        model=model,
    )


def _non_actionable_lane_message(lane_id: str, lane_state: str) -> str:
    """Refusal text for a non-actionable lane, branched on lane_state (S1-A-004).

    'waiting' means the worker already handed a result back and is awaiting the
    orchestrator — advising a fresh brief there is wrong; the caller must resolve
    the pending handoff instead.
    """
    if lane_state == "waiting":
        return (
            f"Lane '{lane_id}' has no actionable work (lane state: waiting): the worker already "
            "handed a result back and is awaiting the orchestrator. Resolve the pending handoff "
            "(review worker_reports / lane_communication and resume), do not record a new brief."
        )
    return (
        f"Lane '{lane_id}' has no actionable work (lane state: {lane_state}). "
        "Record a brief first via dispatch_lane_work(brief=...), then start the worker."
    )


_WORKER_START_TIMEOUT_SECONDS_DESCRIPTION = (
    "Optional wall-clock bound in seconds for the spawned worker cycle. "
    "Must be a positive integer and must not exceed the backend timeout ceiling. "
    "When omitted, the clock is derived from token_budget."
)


def _optional_positive_int_error(value: object, name: str) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return f"{name} must be a positive integer"
    return None


def _derive_worker_start_cycle_bounds(
    *,
    backend_name: str,
    token_budget: int | None,
    backend_registry: Any,
    offload_preflight: Any,
    requested_timeout: int | None = None,
) -> tuple[int | None, int | None, int | None, dict[str, Any]]:
    """Return grok turns, grok clock, adapter clock, and typed bound metadata."""
    grok_max_turns: int | None = None
    # Grok-family single-cycle clock; unlike adapter_timeout, this may also be
    # used as an explicitly supplied self-verify bound.
    grok_timeout: int | None = None
    adapter_timeout: int | None = None
    bound_meta: dict[str, Any] = {
        "timeout": None,
        "timeout_ceiling": None,
        "timeout_source": None,
        "timeout_saturated": False,
    }
    if token_budget is None or token_budget <= 0:
        return grok_max_turns, grok_timeout, adapter_timeout, bound_meta
    if backend_registry.backend_supports_token_budget_cycle_bounds(backend_name):
        bounds = offload_preflight.derive_grok_single_cycle_bounds(token_budget)
        grok_max_turns = bounds["max_turns"]
        grok_timeout = bounds["timeout"]
        cap = GROK_TIMEOUT_CAP
        if requested_timeout is not None:
            if requested_timeout > cap:
                raise ValueError(f"requested_timeout {requested_timeout} exceeds {backend_name} ceiling {cap}")
            grok_timeout = requested_timeout
            bound_meta["timeout_source"] = "requested"
        else:
            bound_meta["timeout_source"] = "derived"
        bound_meta["timeout"] = grok_timeout
        bound_meta["timeout_ceiling"] = cap
        bound_meta["timeout_saturated"] = bounds["timeout"] < cap
    elif backend_registry.backend_supports_adapter_timeout_bounds(backend_name):
        derived = offload_preflight.derive_adapter_timeout_bounds(
            token_budget,
            timeout_cap=offload_preflight.resolve_adapter_timeout_cap(backend_name),
            requested_timeout=requested_timeout,
        )
        adapter_timeout = int(derived["timeout"])
        bound_meta["timeout"] = derived["timeout"]
        bound_meta["timeout_ceiling"] = derived.get("timeout_ceiling")
        bound_meta["timeout_source"] = derived.get("timeout_source")
        bound_meta["timeout_saturated"] = derived.get("timeout_saturated", False)
    return grok_max_turns, grok_timeout, adapter_timeout, bound_meta


def worker_start(
    task_ref: str,
    lane_id: str,
    backend: str | None = None,
    poll_interval: int = 30,
    # Consecutive non-actionable polls, not seconds.
    dormant_poll_deadline: int = 120,
    # Absolute dormancy ceiling in seconds; non-positive disables only this ceiling.
    dormant_max_wall_clock_seconds: int = 300,
    single_pass: bool = False,
    session: str | None = None,
    session_mode: str = "fresh_turn",
    reasoning_effort: str = "inherit",
    model: str | None = None,
    token_budget: int | None = None,
    timeout_seconds: Annotated[
        int | None,
        Field(description=_WORKER_START_TIMEOUT_SECONDS_DESCRIPTION),
    ] = None,
    admission_override: bool = False,
    test_cmd: str | None = None,
) -> dict:
    timeout_error = _optional_positive_int_error(timeout_seconds, "timeout_seconds")
    if timeout_error is not None:
        return core._json_response({"ok": False, "error": timeout_error})
    from workbay_handoff_mcp.coordination_declaration import PROOF_ERRORS, pending_error, reserve_native_execution

    try:
        reserve_native_execution(task_ref, lane_id)
    except PROOF_ERRORS as exc:
        return core._json_response({**pending_error(exc), "error": str(exc), "outcome": "coordination_execution_held"})
    paths = _worker_paths()
    try:
        backend_registry = _import_orchestration_module("backend_registry")
        lane_worktree = _import_orchestration_module("lane_worktree")
        offload_profiles = _import_orchestration_module("offload_profiles")
        worker_daemon_ctl = _import_orchestration_module("worker_daemon_ctl")
    except RuntimeError as exc:
        return core._json_response({"ok": False, "error": str(exc)})

    lane_row_for_pin: dict[str, Any] | None = None
    try:
        with core._get_db_connection() as conn:
            lane_row_for_pin = _lanes._get_lane_row(conn, task_ref, lane_id)
    except Exception:  # noqa: BLE001 — a manifest-backed worker can still start without a row for routing
        pass
    planned = lane_row_for_pin is not None and lane_row_for_pin.get("status") == "planned"
    try:
        lane = _worker_lane_config(task_ref, lane_id)
    except FileNotFoundError as exc:
        if planned and isinstance(exc, _LaneOmittedFromManifest):
            return core._json_response(
                {
                    "ok": False,
                    "outcome": lane_worktree.OUTCOME_WORKTREE_UNRECOVERABLE,
                    "failure_kind": lane_worktree.FAILURE_BASE_REF_UNRESOLVABLE,
                    "error": str(exc),
                }
            )
        if lane_row_for_pin is None or lane_row_for_pin.get("status") not in {"planned", "active", "blocked", "review"}:
            return core._json_response({"ok": False, "error": str(exc)})
        lane = lane_row_for_pin
    except (OSError, RuntimeError, ValueError) as exc:  # Includes malformed manifest JSON.
        return core._json_response(
            {
                "ok": False,
                "outcome": lane_worktree.OUTCOME_WORKTREE_UNRECOVERABLE,
                "failure_kind": lane_worktree.FAILURE_BASE_REF_UNRESOLVABLE,
                "error": str(exc),
            }
        )

    worktree_path = Path(str(lane.get("worktree_path") or "")).expanduser().resolve()
    # Rematerialization stamp; set only after ensure_lane_worktree runs below
    # (after actionability + admission). Non-actionable refusals are never
    # pre-empted by worktree_unrecoverable (C-D1). [RES-19]
    _worktree_rematerialized = False
    _rematerialized_flag_key: str | None = None
    # Shared-path guard observability on the success arm (REV-WTOWN2-1).
    # Failure arm already returns a typed refusal; success previously dropped
    # path_share_scope / shared_path_lookup_error so lookup_unavailable looked
    # identical to a proven-empty owner set.
    _path_share_scope: str | None = None
    _shared_path_lookup_error: str | None = None
    _pin_lookup_error: str | None = None

    def _worker_start_payload(body: dict) -> dict:
        stamped = _stamp_rematerialized_payload(
            body,
            rematerialized=_worktree_rematerialized,
            flag_key=_rematerialized_flag_key,
        )
        if _path_share_scope is not None:
            stamped = {**stamped, "path_share_scope": _path_share_scope}
        if _shared_path_lookup_error is not None:
            stamped = {
                **stamped,
                "shared_path_lookup_error": _shared_path_lookup_error,
            }
        if _pin_lookup_error is not None:
            stamped = {**stamped, "pin_lookup_error": _pin_lookup_error}
        return stamped

    # implementation note bra1 / REAPCONV admission pin order: shared spawn edge resolves
    # candidate as explicit arg > manifest pin > lane row > execution-mode
    # default (same helper as run_offload_pass / manage_worker start). Explicit
    # local backends under remote_only refuse with typed remote_required.
    candidate_backend, pin_meta = _resolve_admission_backend_candidate(
        backend,
        task_ref=task_ref,
        lane_id=lane_id,
        lane_row=lane_row_for_pin if isinstance(lane_row_for_pin, dict) else None,
        lane_config=lane,
        workspace_root=paths["workspace_root"],
    )
    _pin_lookup_error = pin_meta.get("pin_lookup_error")
    resolved_backend, remote_required_error = offload_profiles.resolve_offload_backend_for_execution_mode(
        candidate_backend,
        repo_root=_execution_mode_policy_root(worktree_path, paths["workspace_root"]),
    )
    if remote_required_error is not None:
        return core._json_response(
            _worker_start_payload(
                {
                    "ok": False,
                    "error": remote_required_error,
                    "outcome": "remote_required",
                    "backend": resolved_backend,
                    "lane_id": lane_id,
                }
            )
        )
    try:
        backend_name = backend_registry.validate_backend(resolved_backend)
    except RuntimeError as exc:
        return core._json_response(_worker_start_payload({"ok": False, "error": str(exc)}))

    # Fail-closed grok-remote dispatch gate (implementation note H4/M5): the shared daemon
    # spawn edge (dispatch_lane_work(start_worker=True) / manage_worker start /
    # worker_start_all all route here) refuses grok-remote until S3/S5 land.
    _remote_block = backend_registry.grok_remote_dispatch_block_reason(backend_name)
    if _remote_block is not None:
        return core._json_response(_worker_start_payload({"ok": False, "error": _remote_block}))

    # internal S1 fail-fast empty inbox: never spawn a worker over a
    # lane with no actionable brief — the process would exit dormant and the
    # caller would read the ok/pid response as success.
    # C-D1: actionability MUST precede the lane-worktree guard so a non-actionable
    # lane (even with a missing/unrecoverable worktree) still refuses with
    # no_actionable_work rather than worktree_unrecoverable.
    worker_daemon = _import_orchestration_module("worker_daemon")
    try:
        lane_state = worker_daemon.poll_lane_state(
            orchestrator_root=paths["workspace_root"],
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
        )
    except RuntimeError as exc:
        return core._json_response(_worker_start_payload({"ok": False, "error": str(exc)}))
    if lane_state != "actionable":
        return core._json_response(
            _worker_start_payload(
                {
                    "ok": False,
                    "outcome": "no_actionable_work",
                    "lane_state": lane_state,
                    "error": _non_actionable_lane_message(lane_id, lane_state),
                }
            )
        )

    # internal D2: host-memory admission at the shared spawn edge. This one
    # gate covers dispatch_lane_work(start_worker=True), manage_worker start,
    # and worker_start_all — all route here. Evaluate-only: the detached worker
    # acquires+holds the slot for its lifetime, so acquiring here (in the
    # returning MCP process) would drop the flock the moment the call returns.
    # Cost class from the backend profile (internal D1): a
    # grok-cli lane is remote-API (small local RSS), not heavy.
    _admission_row = lane_row_for_pin if isinstance(lane_row_for_pin, dict) else None
    admission = _evaluate_host_admission(
        paths["workspace_root"],
        cost_class=backend_registry.cost_class_for_backend(backend_name),
        lane_kind=_lane_kind_from_row(_admission_row),
        lane_row=_admission_row,
    )
    bound_meta: dict[str, Any] = {
        "timeout": None,
        "timeout_ceiling": None,
        "timeout_source": None,
        "timeout_saturated": False,
    }
    try:
        gate = _admission_gate_error(
            admission,
            override=admission_override,
            task_ref=task_ref,
            workspace_root=paths["workspace_root"],
            surface="worker_start",
            lane_id=lane_id,
        )
        if gate is not None:
            gate["lane_id"] = lane_id
            return core._json_response(_worker_start_payload(gate))
        # implementation note S5 (review S5-M-01): key-info budget admission at the same
        # spawn edge. No-op (no probe) for backends without a key_info AuthPort;
        # openrouter consults the TTL-cached probe and refuses with the budget
        # wording + blocker event when `remaining` is below threshold.
        from workbay_orchestrator_mcp.orchestration.offload_preflight import (  # noqa: PLC0415
            key_info_admission_gate,
        )

        budget_gate = key_info_admission_gate(
            backend=backend_name,
            orchestrator_root=paths["workspace_root"],
            task_ref=task_ref,
            lane_id=lane_id,
            surface="worker_start",
        )
        if budget_gate is not None:
            return core._json_response(_worker_start_payload(budget_gate))

        # LANE WORKTREE RE-MATERIALIZATION CONTRACT v1: after actionability + admission,
        # ensure_lane_worktree owns present-vs-missing (strict non-worktree refusal is
        # live for production callers — not short-circuited on exists()). [ARCH-13] [RES-19]
        base_ref = _resolve_lane_base_ref(
            primary_repo=paths["workspace_root"], task_ref=task_ref, lane_id=lane_id, lane_row=_admission_row
        )
        if planned and base_ref is None and not lane_worktree._is_git_worktree(worktree_path):
            return core._json_response(
                _worker_start_payload(
                    {
                        "ok": False,
                        "error": f"No authoritative creation base for planned lane '{lane_id}'.",
                        "outcome": lane_worktree.OUTCOME_WORKTREE_UNRECOVERABLE,
                        "failure_kind": lane_worktree.FAILURE_BASE_REF_UNRESOLVABLE,
                    }
                )
            )
        _wt_ensure = lane_worktree.ensure_lane_worktree(
            primary_repo=paths["workspace_root"],
            worktree_path=worktree_path,
            branch=str(lane.get("branch") or "").strip(),
            base_ref=base_ref,
            lane_id=lane_id,
            task_ref=str(task_ref or lane.get("task_ref") or "").strip(),
        )
        # Assign stamps before the failure return so both arms surface
        # path_share_scope / shared_path_lookup_error when set (REV-WTOWN3-2).
        _path_share_scope = _wt_ensure.path_share_scope
        _shared_path_lookup_error = _wt_ensure.shared_path_lookup_error
        if not _wt_ensure.ok:
            body: dict[str, Any] = {
                "ok": False,
                "error": _wt_ensure.error or f"Lane worktree does not exist for lane '{lane_id}': {worktree_path}",
                "outcome": _wt_ensure.outcome or lane_worktree.OUTCOME_WORKTREE_UNRECOVERABLE,
            }
            if _wt_ensure.failure_kind:
                body["failure_kind"] = _wt_ensure.failure_kind
            return core._json_response(_worker_start_payload(body))
        worktree_path = _wt_ensure.worktree_path
        _worktree_rematerialized = bool(_wt_ensure.rematerialized)
        if _worktree_rematerialized:
            _rematerialized_flag_key = lane_worktree.REMATERIALIZED_FLAG

        offload_preflight = _import_orchestration_module("offload_preflight")
        # Wall-clock-only backends deliberately receive their timeout in the
        # adapter field: grok_timeout also bounds local TEST_CMD self-verify.
        # Bounds are derived here before mint and forwarded unchanged to
        # daemon_start. worker_start has no grok_max_turns/timeout kwargs, so
        # it does not share the engine's raw-vs-resolved digest gap
        # (_derive_worker_start_cycle_bounds at api.py:1453; mint at :1716;
        # daemon_start at :1747).
        try:
            grok_max_turns, grok_timeout, adapter_timeout, bound_meta = _derive_worker_start_cycle_bounds(
                backend_name=backend_name,
                token_budget=token_budget,
                backend_registry=backend_registry,
                offload_preflight=offload_preflight,
                requested_timeout=timeout_seconds,
            )
        except ValueError as exc:
            return core._json_response(_worker_start_payload({"ok": False, "error": str(exc)}))
        # Dispatch (dispatch_lane_work / manage_worker start / worker_start_all)
        # does not run offload_preflight. Mint the transport receipt here — the
        # shared helper also used by run_offload_pass_engine — so a *-remote
        # worker carries identity-bound evidence instead of hitting receipt_missing.
        capability_receipt_id = None
        capability_config_digest = None
        capability_pass_id = None
        capability_dispatch_id = None
        persist_receipt = getattr(offload_preflight, "persist_transport_capability_receipt", None)
        from workbay_orchestrator_mcp.orchestration.worker_daemon_ctl import (  # noqa: PLC0415
            WorktreeCapabilityReceiptRefusal,
            canonical_capability_speed,
            is_remote_worker_backend,
            mint_worktree_capability_receipt,
        )

        raw_speed = lane.get("preferred_speed") if backend_name == "codex-remote" else None
        canonical_speed = canonical_capability_speed(backend_name, raw_speed)
        if is_remote_worker_backend(backend_name) and callable(persist_receipt):
            capability_pass_id = f"worker:{task_ref}:{lane_id}"
            capability_dispatch_id = f"worker-start:{task_ref}:{lane_id}"
            minted = mint_worktree_capability_receipt(
                orchestrator_root=paths["workspace_root"],
                backend=backend_name,
                model=model,
                speed=canonical_speed,
                reasoning_effort=reasoning_effort,
                worktree_path=worktree_path,
                grok_max_turns=grok_max_turns,
                grok_timeout=grok_timeout,
                adapter_timeout=adapter_timeout,
                token_budget=token_budget,
                lane_id=lane_id,
                task_ref=task_ref,
                pass_id=capability_pass_id,
                dispatch_id=capability_dispatch_id,
                persist_receipt=persist_receipt,
                preflight_error_type=getattr(offload_preflight, "OffloadPreflightError", None),
            )
            if isinstance(minted, WorktreeCapabilityReceiptRefusal):
                return core._json_response(
                    _worker_start_payload(
                        {
                            "ok": False,
                            "reason": minted.reason,
                            "failed_stage": minted.failed_stage,
                            "error": minted.error,
                            "lane_id": lane_id,
                        }
                    )
                )
            capability_receipt_id = minted.capability_receipt_id
            capability_config_digest = minted.capability_config_digest
        payload = worker_daemon_ctl.daemon_start(
            orchestrator_root=paths["workspace_root"],
            state_dir=paths["state_dir"],
            log_dir=paths["log_dir"],
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
            session=session or f"{task_ref}-{lane_id}",
            python_executable=resolve_lane_python(paths["workspace_root"]),
            pythonpath=_runtime_pythonpath(),
            backend=backend_name,
            session_mode=session_mode,
            reasoning_effort=reasoning_effort,
            model=model,
            speed=canonical_speed,
            poll_interval=poll_interval,
            dormant_poll_deadline=dormant_poll_deadline,
            dormant_max_wall_clock_seconds=dormant_max_wall_clock_seconds,
            single_pass=single_pass,
            token_budget=token_budget,
            grok_max_turns=grok_max_turns,
            grok_timeout=grok_timeout,
            adapter_timeout=adapter_timeout,
            test_cmd=classify_test_cmd(test_cmd)[1],
            capability_receipt_id=capability_receipt_id,
            capability_config_digest=capability_config_digest,
            pass_id=capability_pass_id,
            dispatch_id=capability_dispatch_id,
        )
    finally:
        admission.release_stock_claim()
    # Preserve a non-mapping daemon_start return as an explicit boundary error
    # rather than silently coercing None → {} (which looked like success).
    if not isinstance(payload, dict):
        return core._json_response(
            _worker_start_payload(
                {
                    "ok": False,
                    "error": "worker daemon_start returned a non-mapping payload",
                }
            )
        )
    payload = {**payload, "bounds": bound_meta}
    return core._json_response(_worker_start_payload(payload))


def worker_status(task_ref: str, lane_id: str) -> dict:
    paths = _worker_paths()
    worker_daemon_ctl = _import_orchestration_module("worker_daemon_ctl")
    payload = worker_daemon_ctl.daemon_status(
        state_dir=paths["state_dir"],
        log_dir=paths["log_dir"],
        lane_id=lane_id,
        task_ref=task_ref,
    )
    process = payload.get("process")
    running = isinstance(process, dict) and isinstance(process.get("pid"), int)
    payload["running"] = running
    payload["ok"] = True
    return core._json_response(payload)


def worker_event_history(
    task_ref: str,
    lane_id: str,
    limit: int = 50,
    event_name: str | None = None,
) -> dict:
    paths = _worker_paths()
    worker_daemon_ctl = _import_orchestration_module("worker_daemon_ctl")
    payload = worker_daemon_ctl.daemon_event_history(
        state_dir=paths["state_dir"],
        log_dir=paths["log_dir"],
        lane_id=lane_id,
        task_ref=task_ref,
        limit=limit,
        event_name=event_name,
    )
    process = payload.get("process")
    payload["running"] = isinstance(process, dict) and isinstance(process.get("pid"), int)
    payload["ok"] = True
    return core._json_response(payload)


def worker_stop(task_ref: str, lane_id: str, force: bool = False) -> dict:
    paths = _worker_paths()
    worker_daemon_ctl = _import_orchestration_module("worker_daemon_ctl")
    payload = worker_daemon_ctl.daemon_stop(
        state_dir=paths["state_dir"],
        log_dir=paths["log_dir"],
        lane_id=lane_id,
        task_ref=task_ref,
        force=force,
    )
    return core._json_response(payload)


def worker_resume(task_ref: str, lane_id: str) -> dict:
    paths = _worker_paths()
    worker_daemon_ctl = _import_orchestration_module("worker_daemon_ctl")
    # S1-A-002: mirror worker_start's fail-fast preflight — reviving a worker over
    # an idle lane (empty inbox, no actionable brief) would just exit dormant and
    # the caller would read the resume as success.
    try:
        lane = _worker_lane_config(task_ref, lane_id)
    except (FileNotFoundError, RuntimeError) as exc:
        return core._json_response({"ok": False, "error": str(exc)})
    worktree_path = Path(str(lane.get("worktree_path") or "")).expanduser().resolve()
    worker_daemon = _import_orchestration_module("worker_daemon")
    try:
        lane_state = worker_daemon.poll_lane_state(
            orchestrator_root=paths["workspace_root"],
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
        )
    except RuntimeError as exc:
        return core._json_response({"ok": False, "error": str(exc)})
    if lane_state == "idle":
        return core._json_response(
            {
                "ok": False,
                "outcome": "no_actionable_work",
                "lane_state": lane_state,
                "error": _non_actionable_lane_message(lane_id, lane_state),
            }
        )
    payload = worker_daemon_ctl.daemon_resume(
        state_dir=paths["state_dir"],
        log_dir=paths["log_dir"],
        lane_id=lane_id,
        task_ref=task_ref,
    )
    return core._json_response(payload)


def worker_retry_handoff(task_ref: str, lane_id: str) -> dict:
    paths = _worker_paths()
    worker_daemon_ctl = _import_orchestration_module("worker_daemon_ctl")
    payload = worker_daemon_ctl.daemon_retry_handoff(
        orchestrator_root=paths["workspace_root"],
        state_dir=paths["state_dir"],
        log_dir=paths["log_dir"],
        lane_id=lane_id,
        task_ref=task_ref,
    )
    return core._json_response(payload)


def worker_start_all(
    task_ref: str,
    backend: str = "codex-subagent",
    poll_interval: int = 30,
    single_pass: bool = False,
    session_mode: str = "fresh_turn",
    reasoning_effort: str = "inherit",
    model: str | None = None,
    token_budget: int | None = None,
    admission_override: bool = False,
) -> dict:
    try:
        lane_manifest = _import_orchestration_module("lane_manifest")
        orchestrator_lanes = _import_orchestration_module("orchestrator_lanes")
        merge_order_fn = getattr(lane_manifest, "merge_order", None)
        manifest_order = merge_order_fn(task_ref) if callable(merge_order_fn) else []
        lane_ids = manifest_order or lane_manifest.list_lanes(task_ref)
    except RuntimeError as exc:
        return core._json_response({"ok": False, "error": str(exc)})

    # Edge source (implementation note Objective 5 / implementation note): depends_on when the total
    # declared edge set is non-empty (or WORKBAY_ALLOW_EMPTY_DEPENDENCY_GRAPH=1 →
    # unconstrained depends_on mode). Otherwise legacy merge-order prefix +
    # _lane_has_capacity idleness proxy. Manifest unreadable → total_edges=0.
    orchestrator_root: Path | None = None
    try:
        orchestrator_root = Path(get_runtime_config().workspace_root).expanduser().resolve()
    except Exception:  # noqa: BLE001 — degrade to legacy without a root
        orchestrator_root = None

    depends_on: dict[str, list[str]] = {}
    scheduling_active = False
    load_sched = getattr(orchestrator_lanes, "load_manifest_scheduling_state", None)
    if callable(load_sched) and orchestrator_root is not None:
        try:
            sched = load_sched(
                task_ref,
                orchestrator_root=orchestrator_root,
                lane_manifest_module=lane_manifest,
            )
            if isinstance(sched, tuple) and len(sched) == 3 and isinstance(sched[2], bool):
                depends_on = sched[0] if isinstance(sched[0], dict) else {}
                scheduling_active = bool(sched[2])
        except Exception:  # noqa: BLE001 — Mock/unreadable → legacy
            depends_on, scheduling_active = {}, False

    collect_unsatisfied = getattr(orchestrator_lanes, "collect_unsatisfied_dependencies", None)
    reason_check_failed = getattr(
        orchestrator_lanes,
        "REASON_DEPENDENCY_CHECK_FAILED",
        "dependency_check_failed",
    )
    count_refusal = getattr(orchestrator_lanes, "_count_dependency_refusal", None)
    log_refusal_summary = getattr(orchestrator_lanes, "log_dependency_refusal_summary", None)
    # Prefer the shared shape validator when present (real module); tests may
    # hand a Mock without it — fall back to the same (list, str|None) contract.
    parse_collect = getattr(orchestrator_lanes, "parse_collect_unsatisfied_result", None)

    def _dep_log(level: str, event: str, **fields: Any) -> None:
        # Match daemon log(level, event, **fields) so collect_unsatisfied
        # refusals are recorded on the operator surface too.
        try:
            log_level = getattr(logging, str(level).upper(), logging.INFO)
            detail = " ".join(f"{k}={v!r}" for k, v in fields.items())
            _logger.log(log_level, "%s %s", event, detail)
        except Exception:  # noqa: BLE001 — observability must not abort start_all
            pass

    def _mark_dependency_check_failed(
        *,
        lane_id: str,
        detail: str,
    ) -> tuple[bool, str, list[str]]:
        reason = reason_check_failed if isinstance(reason_check_failed, str) else "dependency_check_failed"
        _logger.warning(
            "dependency_check_failed lane_id=%s task_ref=%s: %s",
            lane_id,
            task_ref,
            detail,
        )
        if callable(count_refusal):
            try:
                count_refusal(reason)
            except Exception:  # noqa: BLE001 — observability must not abort start_all
                pass
        return True, reason, []

    results: list[dict[str, Any]] = []
    for lane_id in lane_ids:
        blocked_by: list[str] = []
        refusal_reason = "unresolved_upstream_dependencies"
        dependency_check_failed = False
        if scheduling_active:
            # depends_on scheduling: transitive ancestors via the completion
            # predicate. Empty ancestor set (roots / unconstrained empty graph)
            # starts freely. _lane_has_capacity is backpressure-only and is not
            # consulted for dependency readiness here.
            # Helpers missing, root missing, raise, or non-conforming return
            # all refuse (fail closed) — never fall open under an active graph.
            if not callable(collect_unsatisfied) or orchestrator_root is None:
                dependency_check_failed, refusal_reason, blocked_by = _mark_dependency_check_failed(
                    lane_id=lane_id,
                    detail=(
                        "collect_unsatisfied_dependencies unavailable"
                        if not callable(collect_unsatisfied)
                        else "orchestrator_root unavailable"
                    ),
                )
            else:
                try:
                    collected = collect_unsatisfied(
                        orchestrator_root,
                        task_ref,
                        lane_id,
                        depends_on if isinstance(depends_on, dict) else {},
                        log=_dep_log,
                    )
                    parsed = None
                    if callable(parse_collect):
                        try:
                            candidate = parse_collect(collected)
                        except Exception:  # noqa: BLE001 — stub/mock helpers
                            candidate = None
                        # Accept only a real (list, str|None) 2-tuple; Mock
                        # getattr stubs return non-tuples and must not pass.
                        if (
                            isinstance(candidate, tuple)
                            and len(candidate) == 2
                            and isinstance(candidate[0], list)
                            and (candidate[1] is None or isinstance(candidate[1], str))
                        ):
                            parsed = (
                                [b for b in candidate[0] if isinstance(b, str)],
                                candidate[1] if isinstance(candidate[1], str) and candidate[1] else None,
                            )
                    if parsed is None and (
                        isinstance(collected, tuple)
                        and len(collected) == 2
                        and isinstance(collected[0], list)
                        and (collected[1] is None or isinstance(collected[1], str))
                    ):
                        raw_blocked, raw_reason = collected
                        parsed = (
                            [b for b in raw_blocked if isinstance(b, str)],
                            raw_reason if isinstance(raw_reason, str) and raw_reason else None,
                        )
                    if parsed is None:
                        dependency_check_failed, refusal_reason, blocked_by = _mark_dependency_check_failed(
                            lane_id=lane_id,
                            detail="collect_unsatisfied_dependencies returned invalid shape",
                        )
                    else:
                        blocked_by, reason = parsed
                        if isinstance(reason, str) and reason:
                            refusal_reason = reason
                except Exception as exc:  # noqa: BLE001 — fail closed (never fall open)
                    dependency_check_failed, refusal_reason, blocked_by = _mark_dependency_check_failed(
                        lane_id=lane_id, detail=str(exc)
                    )
        elif lane_id in manifest_order:
            # Legacy merge-order prefix gating (total depends_on edges == 0).
            lane_index = manifest_order.index(lane_id)
            dependency_error: dict[str, Any] | None = None
            for upstream_lane in manifest_order[:lane_index]:
                try:
                    has_capacity = bool(orchestrator_lanes._lane_has_capacity(task_ref, upstream_lane))
                except RuntimeError as exc:
                    dependency_error = {
                        "ok": False,
                        "lane_id": lane_id,
                        "error": f"dependency check failed for upstream lane '{upstream_lane}': {exc}",
                    }
                    break
                if not has_capacity:
                    blocked_by.append(upstream_lane)
            if dependency_error is not None:
                results.append(dependency_error)
                continue
        if blocked_by or dependency_check_failed:
            results.append(
                {
                    "ok": True,
                    "lane_id": lane_id,
                    "started": False,
                    "skipped": True,
                    "reason": refusal_reason,
                    "blocked_by": blocked_by,
                }
            )
            continue
        try:
            result = _load_response_payload(
                worker_start(
                    task_ref=task_ref,
                    lane_id=lane_id,
                    backend=backend,
                    poll_interval=poll_interval,
                    single_pass=single_pass,
                    session_mode=session_mode,
                    reasoning_effort=reasoning_effort,
                    model=model,
                    token_budget=token_budget,
                    admission_override=admission_override,
                )
            )
        except Exception as exc:
            result = {
                "ok": False,
                "lane_id": lane_id,
                "error": f"worker_start raised {type(exc).__name__}: {exc}",
            }
        results.append(result)
    if callable(log_refusal_summary):
        try:
            log_refusal_summary(_dep_log, reset=False, task_ref=task_ref, surface="worker_start_all")
        except Exception:  # noqa: BLE001 — observability must not abort start_all
            pass
    return core._json_response(
        {
            "ok": all(bool(item.get("ok")) for item in results),
            "task_ref": task_ref,
            "backend": backend,
            "session_mode": session_mode,
            "reasoning_effort": reasoning_effort,
            "results": results,
        }
    )


def manage_worker(
    task_ref: str,
    action: Annotated[
        Literal["start", "stop", "resume", "retry_handoff", "status", "event_history", "start_all"],
        Field(
            description=(
                "Worker action to perform. start/stop/resume/retry_handoff/status/event_history are "
                "lane-scoped and require lane_id; start_all is task-wide and starts "
                "workers for every lane in the task."
            )
        ),
    ],
    lane_id: str | None = None,
    backend: str | None = None,
    poll_interval: int = 30,
    single_pass: bool = False,
    session: str | None = None,
    session_mode: str = "fresh_turn",
    reasoning_effort: str = "inherit",
    model: str | None = None,
    token_budget: int | None = None,
    force: bool = False,
    limit: int = 50,
    event_name: str | None = None,
    admission_override: bool = False,
) -> dict:
    """Compound tool for worker-daemon lifecycle, inspection, and bulk starts.

    action values:
    - "start"   — start a lane worker with the given parameters.
    - "stop"    — stop a lane worker (force=True for SIGKILL).
    - "resume"  — resume a stopped lane worker.
    - "retry_handoff" — replay a persisted lane result without rerunning execution.
    - "status"  — inspect lane-worker runtime status.
    - "event_history" — read recent worker-daemon events for a lane.
    - "start_all" — start workers for every lane declared in the task.
    """
    lane_actions = {"start", "stop", "resume", "retry_handoff", "status", "event_history"}
    if action in lane_actions and (lane_id is None or not str(lane_id).strip()):
        return core._json_response(
            {
                "ok": False,
                "error": f"Action '{action}' requires lane_id.",
            }
        )
    if action in {"start", "start_all"}:
        try:
            _ensure_daemons_enabled()
        except DaemonsDisabledError as exc:
            return core._json_response({"ok": False, "error": str(exc)})

    if action == "start":
        return worker_start(
            task_ref=task_ref,
            lane_id=str(lane_id),
            backend=backend,
            poll_interval=poll_interval,
            single_pass=single_pass,
            session=session,
            session_mode=session_mode,
            reasoning_effort=reasoning_effort,
            model=model,
            token_budget=token_budget,
            admission_override=admission_override,
        )
    if action == "stop":
        return worker_stop(task_ref=task_ref, lane_id=str(lane_id), force=force)
    if action == "resume":
        return worker_resume(task_ref=task_ref, lane_id=str(lane_id))
    if action == "retry_handoff":
        return worker_retry_handoff(task_ref=task_ref, lane_id=str(lane_id))
    if action == "status":
        return worker_status(task_ref=task_ref, lane_id=str(lane_id))
    if action == "event_history":
        return worker_event_history(
            task_ref=task_ref,
            lane_id=str(lane_id),
            limit=limit,
            event_name=event_name,
        )
    if action == "start_all":
        return worker_start_all(
            task_ref=task_ref,
            backend=backend,
            poll_interval=poll_interval,
            single_pass=single_pass,
            session_mode=session_mode,
            reasoning_effort=reasoning_effort,
            model=model,
            token_budget=token_budget,
            admission_override=admission_override,
        )
    return core._json_response(
        {
            "ok": False,
            "error": (
                f"Unknown action '{action}'. Valid values: start, stop, resume, retry_handoff, status, event_history, start_all."
            ),
        }
    )


def _run_in_process_structured_turn(
    backend_registry: Any,
    backend_name: str,
    *,
    prompt: str,
    schema: dict[str, Any],
    cwd: str,
    env: dict[str, str] | None,
    timeout_seconds: float,
) -> dict:
    """Dispatch an in-process backend through its adapter runner seam (internal).

    In-process adapters compose a downstream backend; calling their runner seam
    (not ``execute()``) preserves arbitrary caller schemas verbatim —
    ``BackendResult`` coercion is a worker-lane concern. The downstream
    composition owns the timeout (threaded via the adapter constructor), so no
    second executor layer wraps this call: exactly one timeout layer governs,
    and timeout errors are reported by the downstream invocation that owns
    them.

    Envelope handling is provenance-based, not shape-sniffed: the downstream
    ``{"ok", "backend", "result"|"error"}`` envelope is unwrapped only when the
    adapter reports ``runner_emits_envelope`` (its composed default runner).
    Injected runners pass through verbatim, so caller schemas that happen to
    contain ``ok``/``result`` keys are never corrupted.
    """
    try:
        adapter = backend_registry.get_adapter(backend_name, timeout_seconds=timeout_seconds)
        runner = adapter.resolve_runner()
    except (RuntimeError, ImportError, AttributeError) as exc:
        # get_adapter imports the adapter module and getattrs the class, so a
        # broken adapter_path raises ImportError/AttributeError — map those to
        # the same clean envelope the bridge path produces via resolve_bridge.
        return core._json_response({"ok": False, "error": str(exc), "backend": backend_name})

    # Provenance-based envelope contract: only the adapter's composed default
    # runner is guaranteed to return the downstream run_structured_turn
    # envelope. Injected runners pass through verbatim — a caller schema that
    # merely looks like the envelope must never be unwrapped.
    emits_envelope = bool(getattr(adapter, "runner_emits_envelope", False))

    runner_kwargs: dict[str, Any] = {
        "prompt": prompt,
        "schema": schema,
        "cwd": cwd,
    }
    if env is not None:
        runner_kwargs["env"] = env

    def _invoke_runner() -> Any:
        try:
            return runner(**runner_kwargs)
        except TypeError as exc:
            # Mirror the bridge path's runner-signature tolerance: retry once
            # without env when the runner does not accept it.
            if env is None or "env" not in str(exc):
                raise
            retry_kwargs = dict(runner_kwargs)
            retry_kwargs.pop("env", None)
            return runner(**retry_kwargs)

    try:
        payload = _invoke_runner()
    except (RuntimeError, TypeError) as exc:
        return core._json_response({"ok": False, "error": str(exc), "backend": backend_name})

    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as exc:
            return core._json_response(
                {
                    "ok": False,
                    "error": f"{backend_name} backend returned invalid JSON: {exc}",
                    "backend": backend_name,
                }
            )
    if not isinstance(payload, dict):
        return core._json_response(
            {
                "ok": False,
                "error": f"{backend_name} backend returned non-object payload: {type(payload).__name__}",
                "backend": backend_name,
            }
        )
    if emits_envelope:
        # Default-runner payload is the downstream run_structured_turn
        # envelope by construction; interpret it strictly.
        if payload.get("ok") is False:
            # Downstream error envelope: surface it verbatim, attributed to
            # this backend with the downstream named separately.
            return core._json_response(
                {
                    "ok": False,
                    "error": payload.get("error") or "unknown downstream backend error",
                    "backend": backend_name,
                    "downstream_backend": payload.get("backend"),
                }
            )
        if payload.get("ok") is True and isinstance(payload.get("result"), dict):
            # Downstream success envelope: unwrap to the result.
            payload = payload["result"]
        else:
            return core._json_response(
                {
                    "ok": False,
                    "error": f"{backend_name} downstream composition returned an unexpected envelope shape.",
                    "backend": backend_name,
                }
            )
    return core._json_response({"ok": True, "backend": backend_name, "result": payload})


def _run_structured_turn_with_timeout(
    fn: Callable[[], Any],
    *,
    timeout_seconds: float,
    timeout_message: str | None = None,
) -> Any:
    """Run a structured-turn runner on an abandonable daemon thread.

    A timed-out bridge runner may be blocked in external code, so it cannot be
    joined without defeating the caller's bound.  This helper owns the worker
    directly instead of using ``ThreadPoolExecutor``: executor workers are
    non-daemon and its interpreter-exit hook joins them before Python exits.
    Completed calls still propagate the runner's result or exception exactly
    once, while a timed-out call abandons only the daemon worker.
    """
    timeout = validate_timeout_seconds(timeout_seconds)

    result: list[Any] = []
    error: list[BaseException] = []
    done = threading.Event()

    def _run() -> None:
        try:
            result.append(fn())
        except BaseException as exc:
            error.append(exc)
        finally:
            done.set()

    worker = threading.Thread(target=_run, name="workbay-structured-turn", daemon=True)
    worker.start()
    if not done.wait(timeout=timeout):
        message = timeout_message or f"call timed out after {timeout_seconds}s"
        raise TimeoutError(message)
    if error:
        raise error[0]
    return result[0]


def run_structured_turn(
    prompt: str,
    schema: dict[str, Any],
    cwd: str,
    backend: str = "codex-subagent",
    env: dict[str, str] | None = None,
    timeout_seconds: float = 120.0,
) -> dict:
    try:
        timeout = validate_timeout_seconds(timeout_seconds)
    except BoundedCallDeadlineError as exc:
        return core._json_response({"ok": False, "error": str(exc), "backend": backend})
    deadline = time.monotonic() + timeout
    try:
        backend_registry = _import_orchestration_module("backend_registry")
        backend_name = backend_registry.validate_backend(backend)
        spec = backend_registry.get_backend_spec(backend_name)
        if spec.kind == "cli":
            return core._json_response(
                {
                    "ok": False,
                    "error": "CLI backends are not supported for synchronous MCP turns. Use manage_orchestrator(operation='start') or a worker daemon instead.",
                }
            )
        if spec.kind == "in-process":
            return _run_in_process_structured_turn(
                backend_registry,
                backend_name,
                prompt=prompt,
                schema=schema,
                cwd=cwd,
                env=env,
                timeout_seconds=timeout_seconds,
            )
        runner = backend_registry.resolve_bridge(backend_name)
    except RuntimeError as exc:
        return core._json_response({"ok": False, "error": str(exc)})

    runner_kwargs: dict[str, Any] = {
        "prompt": prompt,
        "schema": schema,
        "cwd": cwd,
    }
    if env is not None:
        runner_kwargs["env"] = env

    def _invoke_runner() -> Any:
        try:
            return runner(**runner_kwargs)
        except TypeError as exc:
            if env is None or "env" not in str(exc):
                raise
            retry_kwargs = dict(runner_kwargs)
            retry_kwargs.pop("env", None)
            return runner(**retry_kwargs)

    timeout_error = f"Structured turn timed out after {timeout_seconds} seconds."
    try:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(timeout_error)
        if getattr(runner, "__workbay_deadline_contract__", None) == 1:
            # An opted-in bridge takes the remaining budget as its whole-call
            # deadline and empties the child's process group before reporting
            # a timeout.
            runner_kwargs["timeout_seconds"] = remaining
            payload = runner(**runner_kwargs)
        else:
            payload = _run_structured_turn_with_timeout(
                _invoke_runner,
                timeout_seconds=remaining,
                timeout_message=timeout_error,
            )
    except concurrent.futures.TimeoutError:
        # Python 3.12 aliases concurrent.futures.TimeoutError to builtin TimeoutError,
        # which is the exception raised by _run_structured_turn_with_timeout on deadline expiry.
        return core._json_response(
            {
                "ok": False,
                "error": timeout_error,
                "backend": backend,
            }
        )
    except RuntimeError as exc:
        return core._json_response({"ok": False, "error": str(exc), "backend": backend})
    except TypeError as exc:
        return core._json_response({"ok": False, "error": str(exc), "backend": backend})

    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError as exc:
            return core._json_response(
                {
                    "ok": False,
                    "error": f"{backend_name} backend returned invalid JSON: {exc}",
                    "backend": backend_name,
                }
            )
    if not isinstance(payload, dict):
        return core._json_response(
            {
                "ok": False,
                "error": f"{backend_name} backend returned non-object payload: {type(payload).__name__}",
                "backend": backend_name,
            }
        )
    return core._json_response({"ok": True, "backend": backend_name, "result": payload})


def _grok_brief_subagent_steps_warning(backend: str | None, brief: str | None) -> str | None:
    """Return a named warning when a grok-cli brief requests subagent steps (T6).

    Warn-only: never blocks dispatch. Grok adapters hardcode ``--no-subagents``,
    so briefs that ask for ``/review-parallel`` or subagent fan-out waste tokens.
    """
    resolved = (backend or "").strip().lower()
    if resolved != "grok-cli":
        return None
    text = brief if isinstance(brief, str) else ""
    if not text or not _GROK_BRIEF_SUBAGENT_STEP_PATTERNS.search(text):
        return None
    return (
        f"{GROK_BRIEF_SUBAGENT_STEPS_WARNING}: grok-cli brief mentions "
        "/review-parallel or subagent fan-out; use in-lane /branch-review only "
        "(orchestrator owns the merge-gate /review-parallel)"
    )


def _resolve_brief_commit(repo: str, rev: str, *, timeout: float = _BRIEF_COMMIT_RESOLVE_TIMEOUT_S) -> str | None:
    """Return the full commit SHA ``rev`` names in ``repo``, or None when it is not a commit.

    Raises ``OSError`` / ``subprocess.SubprocessError`` when git itself cannot answer.
    """
    from workbay_handoff_mcp.shared_write_context import run_subprocess  # noqa: PLC0415

    proc = run_subprocess(
        ["git", "-C", repo, "rev-parse", "-q", "--verify", f"{rev}^{{commit}}"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    sha = proc.stdout.strip() if proc.returncode == 0 else ""
    return sha or None


def _brief_cites_unreachable_history_warning(
    backend: str | None, brief: str | None, *, repo: str | None = None
) -> str | None:
    """Warn when an off-box brief cites commit IDs absent from its shallow sandbox.

    ``repo`` is the dispatch worktree; its HEAD is the dispatch base the pass
    ships as ``source_commit``. The sandbox root is a fresh commit holding only
    the base tree, so every other commit (ancestors included) is absent there.
    A token warns only when it resolves to such a commit in ``repo``; when git
    cannot be consulted the shape-only verdict stands (warn-only either way).
    Runs git, so call it before the dispatch takes its write lock.
    """
    resolved = (backend or "").strip().lower()
    if not resolved:
        return None
    backend_registry = _import_orchestration_module("backend_registry")
    backend_spec = backend_registry.BACKENDS.get(resolved)
    capabilities = getattr(backend_spec, "capabilities", None)
    if not getattr(capabilities, "dispatchable_off_box", False):
        return None

    text = brief if isinstance(brief, str) else ""
    # Ignore wholly decimal tokens (dates, ordinals and counts), but resolve
    # every endpoint of a mixed range: abbreviated commits can be all digits.
    tokens = [
        token
        for token in dict.fromkeys(_BRIEF_COMMIT_SHA_OR_RANGE_PATTERN.findall(text))
        if not all(endpoint.isdigit() for endpoint in _BRIEF_COMMIT_RANGE_SEPARATOR.split(token))
    ]
    truncated = False
    if tokens and repo:
        deadline = time.monotonic() + _BRIEF_COMMIT_RESOLVE_TIMEOUT_S
        attempts = 1  # HEAD counts against the same budget as cited endpoints.
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired("brief commit resolution", _BRIEF_COMMIT_RESOLVE_TIMEOUT_S)
            base = _resolve_brief_commit(repo, "HEAD", timeout=remaining)
            if base is not None:
                cited = []
                for index, token in enumerate(tokens):
                    for endpoint in _BRIEF_COMMIT_RANGE_SEPARATOR.split(token):
                        remaining = deadline - time.monotonic()
                        if attempts >= _BRIEF_COMMIT_RESOLVE_MAX_ATTEMPTS or remaining <= 0:
                            truncated = True
                            cited.extend(tokens[index:])
                            break
                        attempts += 1
                        if _resolve_brief_commit(repo, endpoint, timeout=remaining) not in (None, base):
                            cited.append(token)
                            break
                    if truncated:
                        break
                tokens = cited
        except (OSError, subprocess.SubprocessError) as exc:
            # Preserve the shape-only advisory when git cannot finish resolving.
            truncated = isinstance(exc, subprocess.TimeoutExpired)
            _logger.debug("brief commit resolution unavailable in %s: %s", repo, exc)
    if not tokens:
        return None
    return (
        f"{BRIEF_CITES_UNREACHABLE_HISTORY_WARNING}: history-stripped remote backend {resolved} "
        f"may not contain cited commit SHA/range token(s): {', '.join(tokens)}; "
        f"{'commit resolution was truncated; ' if truncated else ''}"
        f"{BRIEF_CITES_UNREACHABLE_HISTORY_REMEDY}"
    )


# implementation note S2: brief-hygiene warnings. A grok-cli offload pass runs under a hard
# turn/time deadline (~900s); a TEST_CMD that re-runs the whole package suite, or
# a brief that instructs a full re-baseline, is the exact shape that timed out a
# pass in the 0113 grind. Warn-only (mirrors grok_brief_subagent_steps): reshape
# is the operator's call, but the risk is named up-front rather than left to lore.
BRIEF_TEST_CMD_FULL_SUITE_WARNING = "brief_test_cmd_full_suite"
BRIEF_TEST_CMD_SWALLOWS_FAILURE_WARNING = "brief_test_cmd_swallows_failure"
BRIEF_REQUESTS_FULL_REBASELINE_WARNING = "brief_requests_full_rebaseline"
# A scoped pytest run carries a ``-k`` expr, a ``::`` node id, or a specific
# ``.py`` file. Absent all three the invocation targets a whole directory /
# package (or the bare suite) — the timeout-prone shape.
_PYTEST_SELECTOR_PATTERNS = re.compile(r"(?:\s-k(?:\s|=)|::|\S+\.py(?:\b|::))")
# Vitest without ``--changed <merge-base>`` (including ``npx vitest run <dir>``)
# and bare ``npm test`` / ``npm run test`` are the JS whole-suite forms.
_NPM_TEST_PATTERNS = re.compile(r"(?:^|[\s;|&])npm(?:\s+run)?\s+test(?:\s|;|&|$)")
# ``|| true`` / ``; true`` wrappers make a red suite exit 0 (OBS-08).
_SWALLOWS_FAILURE_PATTERNS = re.compile(r"(?:\|\||;)\s*true\b", re.IGNORECASE)
_BRIEF_FULL_REBASELINE_PATTERNS = re.compile(
    r"(?i)(re-?baseline|full (?:test )?suite|whole (?:test )?suite|entire (?:test )?suite"
    r"|run all (?:the )?tests|re-?run the (?:full|whole|entire) suite|recapture all .*golden)"
)


def _lane_packet_query_text(
    lane_row: dict[str, Any] | None,
    normalized_brief: str | None,
    targets: Any = None,
) -> str | None:
    """Build a bounded related-prior query from dispatch context."""
    parts: list[str] = []
    objective = ""
    if isinstance(lane_row, dict):
        raw_objective = lane_row.get("objective")
        if isinstance(raw_objective, str):
            objective = raw_objective.strip()
    if objective:
        parts.append(objective)

    evidence: list[str] = []
    if isinstance(normalized_brief, str) and normalized_brief.strip():
        in_context_injection = False
        context_heading_level: int | None = None
        for raw_line in normalized_brief.splitlines():
            line = raw_line.strip()
            heading = re.match(r"^(#{1,6})\s+(.+?)\s*$", line)
            if heading:
                level = len(heading.group(1))
                title = heading.group(2).strip().lower()
                if re.search(r"\bcontext injection\b|\bwhat went wrong\b", title):
                    if not in_context_injection or context_heading_level is None or level <= context_heading_level:
                        in_context_injection = True
                        context_heading_level = level
                    continue
                if in_context_injection and context_heading_level is not None and level <= context_heading_level:
                    break
            if in_context_injection and re.match(r"^[-*+]\s+\S", line):
                evidence.append(re.sub(r"^[-*+]\s+", "", line, count=1).strip())
                if len(evidence) >= 3:
                    break
    if evidence:
        parts.extend(evidence)

    target_parts: list[str] = []
    raw_targets = targets if isinstance(targets, (list, tuple)) else (() if targets is None else (targets,))
    for raw_target in raw_targets:
        path = ""
        symbol = ""
        if isinstance(raw_target, Mapping):
            raw_path = raw_target.get("path")
            raw_symbol = raw_target.get("symbol")
            path = str(raw_path or "").strip()
            symbol = str(raw_symbol or "").strip()
        else:
            target_text = str(raw_target or "").strip()
            if ":" in target_text:
                maybe_path, maybe_symbol = target_text.rsplit(":", 1)
                if maybe_path.strip() and maybe_symbol.strip():
                    path, symbol = maybe_path.strip(), maybe_symbol.strip()
                else:
                    path = target_text
            else:
                path = target_text
                if (
                    "/" not in path
                    and "\\" not in path
                    and not path.lower().endswith((".py", ".ts", ".js", ".go", ".rs", ".md"))
                ):
                    symbol = path
                    path = ""
        basename = re.split(r"[/\\]", path.rstrip("/\\"))[-1] if path else ""
        piece = f"{basename}:{symbol}" if basename and symbol else (basename or symbol)
        if piece and piece not in target_parts:
            target_parts.append(piece)
    if target_parts:
        parts.extend(target_parts)

    # Preserve the historical brief-first-line fallback when no objective or
    # evidence exists; targets still enrich that fallback below.
    if not parts and isinstance(normalized_brief, str) and normalized_brief.strip():
        first = normalized_brief.splitlines()[0].strip()
        if first:
            parts.append(first)
    if not parts:
        return None
    return " | ".join(parts)[:600]


def _hygiene_applies_to_backend(backend: str | None) -> bool:
    """True for grok-family backends governed by token-budget cycle bounds."""
    resolved = (backend or "").strip().lower()
    if not resolved:
        return False
    backend_registry = _import_orchestration_module("backend_registry")
    return bool(backend_registry.backend_supports_token_budget_cycle_bounds(resolved))


def _brief_test_cmd_hygiene_warnings(
    backend: str | None,
    test_cmd: str | None,
    brief: str | None,
) -> list[str]:
    """Return named brief-hygiene warnings for a grok-family dispatch (T-0127-S2).

    Warn-only. Degrades cleanly for non-grok backends (returns []): the turn/time
    deadline these guard against is the grok-family single-cycle bound.
    """
    if not _hygiene_applies_to_backend(backend):
        return []
    warnings: list[str] = []
    cmd = test_cmd if isinstance(test_cmd, str) else ""
    if "pytest" in cmd and not _PYTEST_SELECTOR_PATTERNS.search(cmd):
        warnings.append(
            f"{BRIEF_TEST_CMD_FULL_SUITE_WARNING}: TEST_CMD runs a whole-package "
            "pytest with no -k/::/file selector; scope it (e.g. `-k <expr>`) so the "
            "grok pass self-verifies inside its turn/time bound instead of timing out"
        )
    elif _looks_like_whole_suite_js_test_cmd(cmd):
        warnings.append(
            f"{BRIEF_TEST_CMD_FULL_SUITE_WARNING}: TEST_CMD runs a whole-suite "
            "vitest/npm test with no --changed merge-base selector; use "
            "`npx vitest run --changed <merge-base>` (or pytest spec paths) so "
            "the grok pass self-verifies inside its turn/time bound"
        )
    if _SWALLOWS_FAILURE_PATTERNS.search(cmd):
        warnings.append(
            f"{BRIEF_TEST_CMD_SWALLOWS_FAILURE_WARNING}: TEST_CMD wraps the "
            "runner in `|| true` or `; true`, so a failing suite still exits 0; "
            "drop the wrapper so a red run cannot read as green"
        )
    text = brief if isinstance(brief, str) else ""
    if text and _BRIEF_FULL_REBASELINE_PATTERNS.search(text):
        warnings.append(
            f"{BRIEF_REQUESTS_FULL_REBASELINE_WARNING}: brief instructs a full "
            "suite re-baseline/re-run; a whole-suite pass exceeds the grok "
            "turn/time deadline — scope the brief to the slice under change"
        )
    return warnings


def _vitest_changed_ref(tokens: list[str]) -> str | None:
    """Return the non-empty ``--changed`` ref, if the command carries one."""
    for index, token in enumerate(tokens):
        if token == "--changed":
            if index + 1 >= len(tokens):
                return None
            value = tokens[index + 1]
            if not value or value.startswith("-"):
                return None
            return value
        if token.startswith("--changed="):
            value = token.split("=", 1)[1]
            return value or None
    return None


def _looks_like_whole_suite_js_test_cmd(cmd: str) -> bool:
    """True when the command is a whole-suite vitest or npm test form.

    A vitest command is a delta only when ``--changed`` has a non-empty ref
    (``--changed <ref>`` or ``--changed=<ref>``). Bare ``--changed`` and
    ``--changed=`` still test working-tree edits, not the integration delta.
    """
    try:
        tokens = shlex.split(cmd)
    except ValueError:
        tokens = cmd.split()
    has_vitest = any(token == "vitest" or token.endswith("/vitest") for token in tokens)
    if not has_vitest:
        has_vitest = bool(re.search(r"\bvitest\b", cmd))
    if has_vitest and _vitest_changed_ref(tokens) is None:
        return True
    return bool(_NPM_TEST_PATTERNS.search(cmd))


# internal: ruff/mypy findings are post-launch cleanup, not merge
# blockers. The lane gate enforces that at landing (see
# ``orchestration.lane_gate_style``), but the worker's own TEST_CMD runs *before*
# the commit, so a brief that self-verifies with ``make check-<pkg>`` (lint +
# mypy + suite in one process) still converts a whitespace nit into
# ``self_verify_failed`` — no commit, and a re-dispatch that deterministically
# re-hits it. Warn where the shape is chosen. Unlike the 0127 turn-bound
# warnings this is operator policy, so it is backend-agnostic.
BRIEF_TEST_CMD_STYLE_BLOCKING_WARNING = "brief_test_cmd_style_blocking"
# ``make check-orchestrator``/``check-all``: a composite whose single exit code
# cannot be attributed to lint vs. tests, which is exactly why the lane gate
# keeps blocking on it rather than guessing.
_COMPOSITE_CHECK_TARGET_RE = re.compile(r"\bcheck-[a-z0-9][a-z0-9._-]*\b")


def _brief_style_gate_warnings(backend: str | None, test_cmd: str | None) -> list[str]:
    """Warn when a brief's TEST_CMD makes style a precondition for committing."""
    del backend  # policy applies to every backend
    cmd = test_cmd if isinstance(test_cmd, str) else ""
    if not cmd.strip():
        return []
    lane_gate_style = _import_orchestration_module("lane_gate_style")
    if lane_gate_style.is_style_only_command(cmd):
        return [
            f"{BRIEF_TEST_CMD_STYLE_BLOCKING_WARNING}: TEST_CMD runs only a "
            "formatter/type checker, so the worker's self-verify proves nothing "
            "about behaviour and a style nit blocks the commit; point TEST_CMD "
            "at the tests for the slice (style is advisory at the lane gate)"
        ]
    if "make" in cmd and _COMPOSITE_CHECK_TARGET_RE.search(cmd):
        return [
            f"{BRIEF_TEST_CMD_STYLE_BLOCKING_WARNING}: TEST_CMD is a composite "
            "`make check-*` (lint + mypy + tests in one process), so a ruff or "
            "mypy finding fails self-verify before any commit lands; use the "
            "package's `test-*` target instead — style is advisory at the lane "
            "gate and is fixed post-launch"
        ]
    return []


def _notes_with_review_subject_pin(notes: object, *, tip_sha: str, payload_commit_sha: str) -> str:
    """Add immutable subject tip keys to a lane-row notes envelope without dropping existing keys."""

    envelope: dict[str, Any] = {}
    if isinstance(notes, str) and notes.strip().startswith("{"):
        try:
            decoded = json.loads(notes)
        except (TypeError, ValueError):
            decoded = None
        if isinstance(decoded, dict):
            envelope = dict(decoded)
    elif isinstance(notes, dict):
        envelope = dict(notes)
    subject = envelope.get("review_subject")
    merged_subject = dict(subject) if isinstance(subject, dict) else {}
    merged_subject["tip_sha"] = tip_sha
    merged_subject["payload_commit_sha"] = payload_commit_sha
    envelope["review_subject"] = merged_subject
    return json.dumps(envelope, sort_keys=True)


def _resolve_dispatch_backend(backend: str | None, *, worktree_path: str) -> tuple[str, str | None]:
    """Ledger-aware backend resolution for spawn paths (implementation note S2 / S2R-2 / bra2).

    Returns ``(resolved_backend, remote_required_error)``. When the error is set
    the caller must refuse with typed ``remote_required`` — never return a
    forbidden local backend under ``remote_only`` (bra2).
    """
    offload_profiles = _import_orchestration_module("offload_profiles")
    return offload_profiles.resolve_offload_backend_for_execution_mode(
        backend,
        repo_root=_execution_mode_policy_root(Path(worktree_path), get_runtime_config().workspace_root),
    )


def _reopen_dispatch(dispatch_id: str, task_ref: str, lane_id: str) -> bool:
    # F5: supersession and reopen must share one write transaction.
    # A separate lane_communication call would reopen a stale message
    # if another dispatcher publishes between the check and update.
    # Resolve attribution before RESERVED; it may invoke git (CON-18).
    with core._get_db_connection() as conn:
        actor = _lanes._resolve_write_actor(conn, None)
    with core._get_db_connection(begin_immediate=True) as conn:
        cursor = conn.execute(
            "UPDATE lane_messages SET status = 'open', updated_at = datetime('now'), "
            "agent = COALESCE(agent, ?), branch = COALESCE(branch, ?), commit_sha = COALESCE(commit_sha, ?) "
            "WHERE task_ref = ? AND lane_id = ? AND dispatch_id = ? AND subject = 'brief:dispatch' "
            "AND id = (SELECT id FROM lane_messages WHERE task_ref = ? AND lane_id = ? "
            "AND subject = 'brief:dispatch' ORDER BY id DESC LIMIT 1)",
            (actor.agent, actor.branch, actor.commit_sha, task_ref, lane_id, dispatch_id, task_ref, lane_id),
        )
        return cursor.rowcount == 1


def dispatch_lane_work(
    lane_id: str,
    model: str | None = None,
    backend: str | None = None,
    reasoning_effort: str | None = None,
    task_ref: str | None = None,
    start_worker: bool = False,
    token_budget: int | None = None,
    timeout_seconds: Annotated[
        int | None,
        Field(description=_WORKER_START_TIMEOUT_SECONDS_DESCRIPTION),
    ] = None,
    brief: str | None = None,
    dispatch_id: str | None = None,
    test_cmd: Annotated[
        str | None,
        Field(
            description=(
                "Omit to preserve the stored command. Pass an empty string to "
                "clear the stored command. Schema types are string|null and "
                "cannot express this tri-state."
            )
        ),
    ] = None,
    include_context_packet: bool | None = None,
    context_targets: list[str] | None = None,
    admission_override: bool = False,
    actor: dict[str, Any] | None = None,
) -> dict:
    from workbay_protocol.reasoning_effort import validate_reasoning_effort

    try:
        validate_reasoning_effort(reasoning_effort)
    except (TypeError, ValueError) as exc:
        return core._json_response({"ok": False, "error": str(exc)})
    timeout_error = _optional_positive_int_error(timeout_seconds, "timeout_seconds")
    if timeout_error is not None:
        return core._json_response({"ok": False, "error": timeout_error})
    from workbay_handoff_mcp.coordination_declaration import PROOF_ERRORS, pending_error, reserve_native_execution

    try:
        with core._get_db_connection() as conn:
            declared_task = core._resolve_task_ref(conn, task_ref)
        reserve_native_execution(declared_task, lane_id)
    except PROOF_ERRORS as exc:
        return core._json_response({**pending_error(exc), "error": str(exc), "outcome": "coordination_execution_held"})
    if start_worker:
        try:
            _ensure_daemons_enabled()
        except DaemonsDisabledError as exc:
            return core._json_response({"ok": False, "error": str(exc)})
    # This check may inspect interpreters through a subprocess. Its result
    # depends only on caller input, so compute it before opening the write
    # connection and retain it for the dispatch response.
    _, normalized_test_cmd = classify_test_cmd(test_cmd)
    style_gate_warnings = _brief_style_gate_warnings(backend, normalized_test_cmd)
    with core._get_db_connection() as conn:
        resolved_task_ref = core._resolve_task_ref(conn, task_ref)
        lane_row = _lanes._get_lane_row(conn, resolved_task_ref, lane_id)
        if lane_row is None:
            return core._json_response(
                {"ok": False, "error": f"Lane '{lane_id}' not found.", "outcome": "lane_not_found"}
            )

        # implementation note S3 [OBS-08]/T3]: validate/auto-materialize lane manifest
        # before dispatch so bootstrap never fails as bare exit-code-1.
        paths = _worker_paths()
        offload_preflight_mod = _import_orchestration_module("offload_preflight")
        # S3-A-01 [OBS-08]: mirror offload_pass — preflight glue must degrade to a
        # typed error payload, never an uncaught raise out of the MCP tool.
        try:
            ensure = offload_preflight_mod.ensure_lane_manifest_for_offload(
                orchestrator_root=paths["workspace_root"],
                task_ref=resolved_task_ref,
                lane_id=lane_id,
                worktree_path=str(lane_row.get("worktree_path") or paths["workspace_root"]),
                branch=str(lane_row.get("branch") or "").strip() or None,
                preferred_backend=backend or lane_row.get("backend"),
                preferred_model=model or lane_row.get("model"),
                preferred_reasoning_effort=reasoning_effort or lane_row.get("reasoning_effort"),
                auto_materialize=True,
            )
        except Exception as exc:  # noqa: BLE001 — never crash dispatch on preflight glue
            return core._json_response(
                {
                    "ok": False,
                    "outcome": "error",
                    "error": f"no manifest for {lane_id}; run materialize_offload_manifest ({exc})",
                    "failed_stage": "execute",
                }
            )
        if not ensure.get("ok"):
            # S2R-4: preserve a typed policy outcome (remote_required) from the
            # ensure path instead of collapsing it into a generic error — the
            # discriminator is what callers branch on ([API-05]).
            return core._json_response(
                {
                    "ok": False,
                    "outcome": str(ensure.get("outcome") or "error"),
                    "error": str(ensure.get("error") or f"no manifest for {lane_id}; run materialize_offload_manifest"),
                    "failed_stage": "execute" if not ensure.get("outcome") else None,
                }
            )

        # bra2: prefer ensure/materialize pin over raw lane_row.backend, then
        # re-check execution_mode so a stale DB backend (e.g. codex-subagent)
        # cannot slip through under remote_only when start_worker=True.
        worktree_for_dispatch = str(lane_row.get("worktree_path") or paths["workspace_root"])
        lane_cfg = ensure.get("lane_config")
        pin_backend: str | None = None
        if isinstance(lane_cfg, dict):
            raw_pin = lane_cfg.get("preferred_backend")
            pin_backend = str(raw_pin).strip() if raw_pin else None
        elif lane_cfg is not None:
            raw_pin = getattr(lane_cfg, "preferred_backend", None)
            pin_backend = str(raw_pin).strip() if raw_pin else None
        candidate_backend = backend or pin_backend or lane_row.get("backend")
        resolved_dispatch_backend, remote_required_error = _resolve_dispatch_backend(
            candidate_backend,
            worktree_path=worktree_for_dispatch,
        )
        if remote_required_error is not None:
            return core._json_response(
                {
                    "ok": False,
                    "outcome": "remote_required",
                    "error": remote_required_error,
                    "backend": resolved_dispatch_backend,
                    "failed_stage": None,
                }
            )
        ui_test_in_turn_unavailable = (
            resolved_dispatch_backend in _IN_TURN_BROWSER_UNAVAILABLE_BACKENDS
            and requires_ui_test_browser(normalized_test_cmd)
        )

        # internal: review-context procurement is a dispatch
        # precondition, not a worker convention.  Trust is checked for every
        # review lane.  Only history-stripped remote transports build the
        # payload; trusted local reviewers retain their ordinary git view.
        review_context_phase: dict[str, Any] | None = None
        pinned_review_notes: str | None = None
        review_subject_identity = None
        if str(lane_row.get("lane_kind") or "implement") == "review":
            secure_sandbox = _import_orchestration_module("secure_sandbox")
            try:
                review_subject_identity = secure_sandbox.review_subject_from_lane_row(lane_row)
                trust_tier = secure_sandbox.review_context_trust_tier(resolved_dispatch_backend)
                if resolved_dispatch_backend in secure_sandbox.REVIEW_CONTEXT_PAYLOAD_BACKENDS:
                    subject = review_subject_identity
                    if subject is None:
                        raise secure_sandbox.ReviewContextPayloadRefusal(
                            "review_subject_missing",
                            "remote review dispatch requires lane-row notes declaring "
                            "review_subject.base_ref and review_subject.tip_ref; this row was "
                            "provisioned without a subject — pass review_base_ref (and optionally "
                            "review_tip_ref) to manage_worktree_lane upsert",
                        )
                    built_payload = secure_sandbox.build_review_context_payload(
                        worktree_for_dispatch,
                        base_ref=subject[0],
                        tip_ref=subject[1],
                        backend=resolved_dispatch_backend,
                        tip_sha_pin=secure_sandbox.review_subject_tip_pin(lane_row),
                    )
                    review_context_phase = built_payload.phase_record()
                    pinned_review_notes = _notes_with_review_subject_pin(
                        lane_row.get("notes"),
                        tip_sha=built_payload.tip_sha,
                        payload_commit_sha=built_payload.payload_commit_sha,
                    )
                else:
                    review_context_phase = {
                        "phase": "review_context_payload",
                        "payload_bytes": 0,
                        "redaction_policy": secure_sandbox.REVIEW_CONTEXT_REDACTION_POLICY,
                        "backend": resolved_dispatch_backend,
                        "trust_tier": trust_tier,
                        "delivery": "local_git_view",
                    }
            except secure_sandbox.ReviewContextPayloadRefusal as exc:
                refusal = exc.as_dict()
                refusal.update(
                    {
                        "backend": resolved_dispatch_backend,
                        "failed_stage": None,
                        "phase_record": {
                            "phase": "review_context_payload",
                            "payload_bytes": 0,
                            "redaction_policy": secure_sandbox.REVIEW_CONTEXT_REDACTION_POLICY,
                            "backend": resolved_dispatch_backend,
                            "trust_tier": "untrusted_or_undeclared",
                            "outcome": "refused",
                            "refusal_code": exc.code,
                        },
                    }
                )
                return core._json_response(refusal)
            except Exception as exc:  # noqa: BLE001 -- procurement must remain a typed refusal
                return core._json_response(
                    {
                        "ok": False,
                        "outcome": "review_context_refused",
                        "refusal_code": "payload_procurement_failed",
                        "error": f"review context procurement failed closed: {type(exc).__name__}: {exc}",
                        "backend": resolved_dispatch_backend,
                        "failed_stage": None,
                        "phase_record": {
                            "phase": "review_context_payload",
                            "payload_bytes": 0,
                            "redaction_policy": secure_sandbox.REVIEW_CONTEXT_REDACTION_POLICY,
                            "backend": resolved_dispatch_backend,
                            "trust_tier": "unresolved",
                            "outcome": "refused",
                            "refusal_code": "payload_procurement_failed",
                        },
                    }
                )

        # Classify at this boundary so an empty string stays a deliberate
        # clear. COALESCE writes "" when cleared and preserves when omitted.
        # DURREV-HARM-02 / CON-18: resolve the write actor before any DML takes
        # RESERVED. ``_resolve_write_actor`` shells out to git; doing that while
        # the deferred connection holds a write lock is the database-is-locked
        # shape and trips ExternalResolutionInTransactionError under the
        # holds_write_lock guard. Reorder only — no mid-function commit.
        # Resolve unconditionally so a later context-packet-only brief path can
        # still use ``ctx`` without re-entering resolution under the lock.
        # allow_missing_worktree_fallback=True: worktree sweeps leave
        # target_branch with no live worktree; without the fallback this
        # raise escapes the with-block uncaught on params_only / no-brief
        # paths (REV-HARM-02 / [OBS-08]). Matches handoff close sites.
        ctx = _lanes._resolve_write_actor(conn, actor, allow_missing_worktree_fallback=True)
        # internal / CON-18: build the context packet (subprocess codemap
        # CLI) *before* any DML takes RESERVED. Same reorder shape as the
        # write-actor resolve above — no mid-function commit. Precomputed
        # brief + packet meta are then written under the short lock window.
        normalized_brief = brief.strip() if isinstance(brief, str) and brief.strip() else None
        # implementation note S12 / T25: optional deterministic codemap context packet.
        context_packet_meta: dict[str, Any] | None = None
        targets_list: list[str] | None = None
        if isinstance(context_targets, list):
            targets_list = [str(t).strip() for t in context_targets if str(t).strip()]
            if not targets_list:
                targets_list = None
        normalized_dispatch_id = dispatch_id.strip() if isinstance(dispatch_id, str) and dispatch_id.strip() else None
        dispatch_request = {
            "version": 1,
            "brief": normalized_brief,
            "include_context_packet": include_context_packet,
            "context_targets": targets_list,
            "review_subject": list(review_subject_identity) if review_subject_identity else None,
        }
        # An explicit no-brief/no-context call remains a checkpoint continuation.
        # Otherwise freeze caller intent independently of optional generated text.
        existing_request_row = None
        if normalized_dispatch_id is not None and (
            normalized_brief is not None or include_context_packet is not None or targets_list
        ):
            existing_request_row = conn.execute(
                "SELECT * FROM lane_messages WHERE task_ref = ? AND lane_id = ? AND dispatch_id = ?",
                (resolved_task_ref, lane_id, normalized_dispatch_id),
            ).fetchone()
        reuse_packet = False
        if existing_request_row is not None:
            stored_payload = json.loads(existing_request_row["payload_json"] or "{}")
            if "dispatch_request" in stored_payload:
                # Compare below using the normal shared content contract. Reuse
                # the accepted body even on conflict; never rebuild retry context.
                normalized_brief = existing_request_row["message"]
                reuse_packet = True
            else:
                # Legacy rows have no caller snapshot: exact stored-content
                # comparison only, without guessing by stripping packet markers.
                dispatch_request = None
        try:
            lcp = _import_orchestration_module("lane_context_packet")
            if not reuse_packet and lcp.should_include_context_packet(
                include_context_packet=include_context_packet,
                targets=targets_list,
            ):
                worktree_for_packet = str(lane_row.get("worktree_path") or paths["workspace_root"])
                built = lcp.build_lane_context_packet(
                    task_ref=resolved_task_ref,
                    lane_id=lane_id,
                    worktree_path=worktree_for_packet,
                    targets=targets_list,
                    query_text=_lane_packet_query_text(lane_row, normalized_brief, targets_list),
                )
                context_packet_meta = {
                    "packet_bytes": int(built.get("packet_bytes") or 0),
                    "sections": built.get("sections") or {},
                    "notes": list(built.get("notes") or []),
                    "available": bool(built.get("available")),
                    "truncated": bool(built.get("truncated")),
                }
                normalized_brief = lcp.append_packet_to_brief(normalized_brief, built.get("packet"))
        except Exception as exc:  # noqa: BLE001 — never fail dispatch on packet build
            _logger.warning("lane context packet build failed: %s", exc)
            context_packet_meta = {
                "packet_bytes": 0,
                "sections": {},
                "notes": [f"codemap_unavailable:packet_error:{exc}"],
                "available": False,
                "truncated": False,
            }
        if (
            ui_test_in_turn_unavailable
            and normalized_brief is not None
            and UI_TEST_IN_TURN_NOTE not in normalized_brief
        ):
            normalized_brief = f"{normalized_brief.rstrip()}\n\n{UI_TEST_IN_TURN_NOTE}"
        packet_warnings: list[str] = []
        if context_packet_meta is not None:
            degraded = [
                {
                    "section": name,
                    "cause": str(section.get("cause") or "lookup_error"),
                    "detail": str(section.get("detail") or "Section degraded")[:300],
                }
                for name, section in context_packet_meta["sections"].items()
                if isinstance(section, dict) and (section.get("lookup_status") or section.get("status")) == "degraded"
            ]
            context_packet_meta["degraded"] = degraded
            packet_warnings.extend(f"context_packet_degraded:{item['section']}:{item['cause']}" for item in degraded)
            if os.environ.get("WORKBAY_CONTEXT_PACKET_STRICT") == "1" and any(
                item["section"] == "related_prior" for item in degraded
            ):
                return core._json_response(
                    {
                        "ok": False,
                        "error_code": "context_packet_degraded",
                        "degraded": degraded,
                        "warnings": packet_warnings,
                        "context_packet": context_packet_meta,
                    }
                )
        # The history check resolves cited tokens with git, so it runs here,
        # before the first DML takes RESERVED; the warning is attached below.
        history_warning = _brief_cites_unreachable_history_warning(
            resolved_dispatch_backend, normalized_brief, repo=worktree_for_dispatch
        )
        # Align the DB lane backend with the ledger-resolved value (bra2), not
        # the raw caller/lane_row local pin that may have been refused above.
        # First DML: deferred connection escalates to RESERVED here.
        conn.execute(
            """
            UPDATE worktree_lanes
            SET model = COALESCE(?, model),
                backend = COALESCE(?, backend),
                reasoning_effort = COALESCE(?, reasoning_effort),
                test_cmd = COALESCE(?, test_cmd),
                notes = COALESCE(?, notes),
                updated_at = datetime('now')
            WHERE task_ref = ? AND lane_id = ?
            """,
            (
                model,
                resolved_dispatch_backend,
                reasoning_effort,
                normalized_test_cmd,
                pinned_review_notes,
                resolved_task_ref,
                lane_id,
            ),
        )
        # Read our write on this connection: the public lane reader opens a
        # separate connection and cannot see these uncommitted parameter pins.
        updated_lane = (
            _lanes._row_to_dict(
                conn.execute(
                    "SELECT * FROM worktree_lanes WHERE task_ref = ? AND lane_id = ?",
                    (resolved_task_ref, lane_id),
                ).fetchone()
            )
            or lane_row
        )
        normalized_dispatch_id = dispatch_id.strip() if isinstance(dispatch_id, str) and dispatch_id.strip() else None
        message_row = None
        outcome = "params_only"
        actionable = False
        if normalized_brief is not None:
            payload: dict[str, Any] | None = None
            if normalized_dispatch_id is not None or review_context_phase is not None:
                payload = {}
                if dispatch_request is not None:
                    payload["dispatch_request"] = dispatch_request
                if normalized_dispatch_id is not None:
                    payload["dispatch_id"] = normalized_dispatch_id
                if review_context_phase is not None:
                    payload["review_context_payload"] = review_context_phase
            payload_json = json.dumps(payload, sort_keys=True) if payload is not None else None
            # ``ctx`` resolved above, before UPDATE worktree_lanes (CON-18).
            # implementation note R1 [single-active-brief invariant]: a genuinely new
            # dispatch supersedes prior OPEN brief:dispatch rows on the lane. The
            # worker prompt is assembled from OPEN orchestrator→worker messages
            # (lane_prompt._actionable_state), so leaving earlier briefs open let
            # the worker pick from an N-brief set by its own judgment — that
            # hijacked two passes in the 0108 run (executed a superseded brief).
            # The lane_messages CHECK constraint allows only open/acknowledged/
            # closed (no 'superseded'), so a prior brief is marked 'closed' —
            # it leaves the active/open set the prompt reads yet stays in-table
            # for audit. A duplicate re-dispatch (same dispatch_id already
            # recorded) is a pure no-op replay: skip supersession so it never
            # churns lane state.
            is_duplicate_dispatch = False
            if normalized_dispatch_id is not None:
                is_duplicate_dispatch = (
                    conn.execute(
                        "SELECT 1 FROM lane_messages WHERE task_ref = ? AND lane_id = ? "
                        "AND dispatch_id = ? AND subject = 'brief:dispatch'",
                        (resolved_task_ref, lane_id, normalized_dispatch_id),
                    ).fetchone()
                    is not None
                )
            if not is_duplicate_dispatch:
                conn.execute(
                    "UPDATE lane_messages SET status = 'closed', updated_at = datetime('now') "
                    "WHERE task_ref = ? AND lane_id = ? AND subject = 'brief:dispatch' "
                    "AND status = 'open'",
                    (resolved_task_ref, lane_id),
                )
            try:
                cur = conn.execute(
                    """
                    INSERT INTO lane_messages (
                        task_ref, lane_id, session, direction, subject, message, status,
                        dispatch_id, payload_json, agent, branch, commit_sha, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'), datetime('now'))
                    """,
                    (
                        resolved_task_ref,
                        lane_id,
                        "dispatch_lane_work",
                        "orchestrator_to_worker",
                        # HARM-A-007: use the 'brief:' subject convention so lane_prompt
                        # (_brief_messages) treats the dispatched brief as a high-signal
                        # brief, not a generic message.
                        "brief:dispatch",
                        normalized_brief,
                        "open",
                        normalized_dispatch_id,
                        payload_json,
                        ctx.agent,
                        ctx.branch,
                        ctx.commit_sha,
                    ),
                )
                message_row = _lanes._row_to_dict(
                    conn.execute("SELECT * FROM lane_messages WHERE id = ?", (cur.lastrowid,)).fetchone()
                )
                outcome = "dispatched"
            except sqlite3.IntegrityError as exc:
                # DATA-14: only SQLite's exact dispatch identity constraint
                # establishes a replay; other failures must abort the transaction.
                if (
                    normalized_dispatch_id is None
                    or exc.sqlite_errorcode != sqlite3.SQLITE_CONSTRAINT_UNIQUE
                    or str(exc)
                    != (
                        "UNIQUE constraint failed: lane_messages.task_ref, "
                        "lane_messages.lane_id, lane_messages.dispatch_id"
                    )
                ):
                    raise
                existing = conn.execute(
                    "SELECT * FROM lane_messages WHERE task_ref = ? AND lane_id = ? AND dispatch_id = ?",
                    (resolved_task_ref, lane_id, normalized_dispatch_id),
                ).fetchone()
                if existing is None:
                    raise
                matches = _lanes._lane_message_content_matches(
                    existing,
                    direction="orchestrator_to_worker",
                    subject="brief:dispatch",
                    message=(
                        existing["message"]
                        if payload
                        and "dispatch_request" in payload
                        and "dispatch_request" in json.loads(existing["payload_json"] or "{}")
                        else normalized_brief
                    ),
                    payload=payload,
                )
                message_row = _lanes._decode_lane_message_row_dict(dict(existing))
                # Undo parameter pins and any supersession before returning on
                # the clean-exit path. Neither conflicts nor replays enqueue
                # or start a worker.
                conn.rollback()
                if not matches:
                    return core._json_response(
                        {
                            "ok": False,
                            "outcome": "idempotency_conflict",
                            "error_code": "idempotency_conflict",
                            "error": "dispatch_id is already claimed by a message with different content.",
                            "message": message_row,
                        }
                    )
                duplicate_response = {
                    "ok": True,
                    "outcome": "duplicate_dispatch",
                    "actionable": message_row.get("status") == "open",
                    "lane": lane_row,
                    "message": message_row,
                    "worker_start": None,
                }
                if ui_test_in_turn_unavailable:
                    duplicate_response["capabilities"] = {
                        "ui_test_in_turn": "unavailable",
                        "ui_test_verified_by": "off_box_self_verify",
                    }
                    duplicate_response["warnings"] = [UI_TEST_IN_TURN_WARNING]
                    duplicate_response["warning"] = UI_TEST_IN_TURN_WARNING.split(":", 1)[0].strip()
                return core._json_response(duplicate_response)
            if message_row is not None:
                message_row = _lanes._decode_lane_message_row_dict(message_row)
            actionable = message_row is not None and message_row.get("status") == "open"
        elif normalized_dispatch_id is not None:
            # implementation note R2 [continuation contract]: a no-brief re-dispatch that
            # names an existing OPEN brief:dispatch on the lane is a checkpoint
            # continuation signal — after outcome=checkpoint the pass returns that
            # brief's dispatch_id as continuation_dispatch_id, and the brief stays
            # open. Return continuation_armed (idempotent, no re-enqueue) so the
            # recovery is a documented call, not a bare params_only that reads as
            # "nothing to do" (the 0108 run recovered by calling run_offload_pass
            # directly, undocumented). The operator then runs run_offload_pass.
            existing_open = conn.execute(
                "SELECT * FROM lane_messages WHERE task_ref = ? AND lane_id = ? "
                "AND dispatch_id = ? AND subject = 'brief:dispatch' AND status = 'open'",
                (resolved_task_ref, lane_id, normalized_dispatch_id),
            ).fetchone()
            if existing_open is not None:
                message_row = _lanes._decode_lane_message_row_dict(_lanes._row_to_dict(existing_open))
                outcome = "continuation_armed"
                actionable = True
        # implementation note S8 / T6: warn-only when grok brief requests subagent steps.
        # Compute before worker_start so the named warn attaches on both the
        # success path and the worker_start ok=False early-return (BR-0108-S8-03):
        # a bad brief can already be recorded when start refuses.
        resolved_backend = resolved_dispatch_backend
        brief_warning = _grok_brief_subagent_steps_warning(resolved_backend, normalized_brief)
        warnings: list[str] = list(packet_warnings)
        if brief_warning:
            warnings.append(brief_warning)
            _logger.warning("%s", brief_warning)
        if history_warning:
            warnings.append(history_warning)
            _logger.warning("%s", history_warning)
        # implementation note S2: brief-hygiene warnings (full-suite TEST_CMD / full
        # re-baseline). Warn-only; grok-only (degrades to [] otherwise).
        for hygiene_warning in _brief_test_cmd_hygiene_warnings(
            resolved_backend, normalized_test_cmd, normalized_brief
        ):
            warnings.append(hygiene_warning)
            _logger.warning("%s", hygiene_warning)
        # internal: warn when TEST_CMD makes style a commit
        # precondition. Warn-only, backend-agnostic.
        for style_warning in style_gate_warnings:
            warnings.append(style_warning)
            _logger.warning("%s", style_warning)
        if ui_test_in_turn_unavailable:
            warnings.append(UI_TEST_IN_TURN_WARNING)
            _logger.warning("%s", UI_TEST_IN_TURN_WARNING)
        # internal / CON-18: assemble the DB-side response under the short
        # write window, then exit the with-block so RESERVED is released *before*
        # worker_start (network/subprocess). Reorder only — no mid-function
        # commit; the connection factory commits on clean with-block exit.
        response: dict[str, Any] = {
            "ok": True,
            "outcome": outcome,
            "actionable": actionable,
            "lane": updated_lane,
            "message": message_row,
            "worker_start": None,
        }
        if ui_test_in_turn_unavailable:
            response["capabilities"] = {
                "ui_test_in_turn": "unavailable",
                "ui_test_verified_by": "off_box_self_verify",
            }
        if warnings:
            response["warnings"] = warnings
            response["warning"] = warnings[0].split(":", 1)[0].strip()
        if context_packet_meta is not None:
            response["context_packet"] = context_packet_meta
            response["packet_bytes"] = context_packet_meta.get("packet_bytes", 0)
            response["sections"] = context_packet_meta.get("sections") or {}
        if review_context_phase is not None:
            response["review_context_payload"] = review_context_phase
            response["phase_record"] = review_context_phase
        # Stash spawn args resolved under the read/write window; used after commit.
        _spawn_task_ref = resolved_task_ref
        _spawn_backend = resolved_dispatch_backend
        _spawn_model = model or lane_row["model"]
        _spawn_effort = reasoning_effort or lane_row["reasoning_effort"] or "inherit"

    # Outside the DB with-block: RESERVED is released.
    # Barrier must still be armed (assert_safe_for_lane_dispatch raises if a
    # sibling conn holds lock).
    if start_worker:
        # CON-18 / hold-and-wait: never spawn a worker (network/subprocess)
        # while this process holds RESERVED on handoff.db. Fail closed.
        from workbay_handoff_mcp.shared_write_context import (  # noqa: PLC0415
            assert_safe_for_lane_dispatch,
        )

        assert_safe_for_lane_dispatch()
        worker_start_result = worker_start(
            task_ref=_spawn_task_ref,
            lane_id=lane_id,
            # bra2/S2R-2: spawn uses the ledger-resolved backend (pin or
            # remote_only default), never a raw local lane_row.backend that
            # slipped past ensure when a remote pin already existed.
            backend=_spawn_backend,
            model=_spawn_model,
            reasoning_effort=_spawn_effort,
            token_budget=token_budget,
            timeout_seconds=timeout_seconds,
            admission_override=admission_override,
        )
        response["worker_start"] = worker_start_result
        if isinstance(worker_start_result, dict) and "bounds" in worker_start_result:
            response["bounds"] = worker_start_result["bounds"]
        # S1-A-001 / HARM-A-004: a fail-fast worker_start refusal (e.g.
        # no_actionable_work) must not be masked by the dispatch's own ok:True.
        # Surface its ok/outcome so the coordinator sees the worker never started.
        if isinstance(worker_start_result, dict) and worker_start_result.get("ok") is False:
            response["ok"] = False
            response["outcome"] = worker_start_result.get("outcome", response["outcome"])
    return core._json_response(response)


def _prepare_offload_pass_request(run_args: dict) -> tuple[dict | None, dict | None]:
    """Resolve and validate routing without checkout access, publication or execution."""
    lane_id = run_args["lane_id"]
    task_ref = run_args["task_ref"]
    backend = run_args["backend"]
    model = run_args["model"]
    reasoning_effort = run_args["reasoning_effort"]
    speed = run_args["speed"]
    tier = run_args["tier"]
    token_budget = run_args["token_budget"]
    timeout_seconds = run_args["timeout_seconds"]
    max_review_cycles = run_args["max_review_cycles"]
    turn_timeout_seconds = run_args["turn_timeout_seconds"]
    # bool is an int subclass; token_budget=True must not slip through as budget 1.
    if isinstance(token_budget, bool) or not isinstance(token_budget, int) or token_budget <= 0:
        return None, core._json_response(
            {"ok": False, "error": "run_offload_pass requires a positive token_budget (mandatory, fail-closed)."}
        )
    if timeout_seconds is None or timeout_seconds <= 0:
        return None, core._json_response(
            {"ok": False, "error": "run_offload_pass requires a positive timeout_seconds (bounded caller wait)."}
        )
    if isinstance(max_review_cycles, bool) or not isinstance(max_review_cycles, int) or max_review_cycles < 1:
        return None, core._json_response(
            {"ok": False, "error": "run_offload_pass requires max_review_cycles to be a positive integer (>=1)."}
        )
    if turn_timeout_seconds is not None and turn_timeout_seconds > timeout_seconds:
        return None, core._json_response(
            {
                "ok": False,
                "error": (
                    "turn_timeout_seconds must not exceed timeout_seconds — the pass-level "
                    "timeout bounds all cycles and is the outer kill switch."
                ),
            }
        )
    if tier is not None:
        if tier not in ("junior", "senior"):
            return None, core._json_response({"ok": False, "error": "tier must be 'junior' or 'senior'."})
        if backend is not None or model is not None or speed is not None:
            return None, core._json_response(
                {
                    "ok": False,
                    "error": "tier is an atomic routing selector and cannot be combined with backend, model, or speed.",
                }
            )
        from workbay_orchestrator_mcp.orchestration.codex_lane_config import (  # noqa: PLC0415
            CODEX_MODEL_TIERS,
        )
        from workbay_orchestrator_mcp.orchestration.lane_routing import (  # noqa: PLC0415
            resolve_routing_quad,
        )

        tier_routing = resolve_routing_quad(caller={"tier": tier}, tier_table=CODEX_MODEL_TIERS)
        backend = tier_routing.backend
        model = tier_routing.model
        reasoning_effort = tier_routing.effort
        speed = tier_routing.speed
    # Explicit-backend validation stays ahead of the lane lookup: input-shape
    # refusals (unknown backend, unenforceable turn_timeout_seconds) are
    # pre-spend contracts that must not be masked by lane_not_found. Only
    # backend=None defers validation until the lane worktree's ledger resolves
    # the default (implementation note S2).
    _explicit_backend = backend is not None and str(backend).strip() != ""
    if _explicit_backend:
        try:
            backend_registry = _import_orchestration_module("backend_registry")
            _explicit_name = backend_registry.validate_backend(str(backend).strip())
        except RuntimeError as exc:
            return None, core._json_response({"ok": False, "error": str(exc)})
        if turn_timeout_seconds is not None and not (
            backend_registry.backend_supports_token_budget_cycle_bounds(_explicit_name)
            or backend_registry.backend_supports_adapter_timeout_bounds(_explicit_name)
        ):
            return None, core._json_response(
                {
                    "ok": False,
                    "error": (
                        "turn_timeout_seconds requires a per-cycle bound enforced by the backend "
                        "(token-budget cycle bounds or adapter timeout); "
                        f"backend '{_explicit_name}' enforces timeout_seconds cooperatively between "
                        "phases. Omit turn_timeout_seconds for this backend."
                    ),
                }
            )
    # Lane lookup: implementation note S2 reads execution_mode from the lane worktree
    # repo root (consumer ledger lives there) to resolve/police the backend.
    with core._get_db_connection() as conn:
        resolved_task_ref = core._resolve_task_ref(conn, task_ref)
        lane_row = _lanes._get_lane_row(conn, resolved_task_ref, lane_id)
    if lane_row is None:
        return None, core._json_response(
            {"ok": False, "error": f"Lane '{lane_id}' not found.", "outcome": "lane_not_found"}
        )
    worktree_path = Path(str(lane_row.get("worktree_path") or "")).expanduser().resolve()
    paths = _worker_paths()
    _pin_lookup_error: str | None = None
    if all(value is None for value in (backend, model, reasoning_effort, speed, tier)):
        from workbay_orchestrator_mcp.orchestration.codex_lane_config import (  # noqa: PLC0415
            CODEX_MODEL_TIERS,
        )
        from workbay_orchestrator_mcp.orchestration.lane_routing import (  # noqa: PLC0415
            resolve_routing_quad,
        )

        lane_manifest = _import_orchestration_module("lane_manifest")
        persisted_routing = None
        try:
            try:
                manifest_entry = lane_manifest.get_lane_config(
                    str(resolved_task_ref),
                    lane_id,
                    orchestrator_root=str(paths["workspace_root"]),
                )
            except FileNotFoundError:
                # A lane without a materialized manifest still gets the
                # pre-existing row/default routing path below.
                manifest_entry = None
            persisted_routing = resolve_routing_quad(
                row=lane_row,
                manifest_entry=manifest_entry,
                tier_table=CODEX_MODEL_TIERS,
            )
        except Exception as exc:  # noqa: BLE001 — persisted routing must fall back without aborting the pass
            _pin_lookup_error = f"{type(exc).__name__}: {exc}"
            _logger.warning(
                "manifest preferred_backend pin lookup failed task_ref=%s lane_id=%s: %s",
                resolved_task_ref,
                lane_id,
                _pin_lookup_error,
            )
            manifest_entry = None
        if persisted_routing is not None:
            backend = persisted_routing.backend
            model = persisted_routing.model
            reasoning_effort = persisted_routing.effort
            speed = persisted_routing.speed
            tier = persisted_routing.tier
    # REAPCONV-OFFLOAD-ADMISSION-DEFAULT-BACKEND-MISCLASS-01: resolve the
    # admission/execution backend as
    #   explicit arg > lane manifest pin > lane row backend > execution-mode default
    # so a grok-remote-pinned lane is not admitted under COST_REMOTE_API (gated)
    # merely because the backend argument was omitted (execution-mode default
    # under local_ok is grok-cli). Shared helper with worker_start / manage_worker.
    if backend is not None and str(backend).strip():
        candidate_backend, pin_meta = str(backend).strip(), {}
    else:
        candidate_backend, pin_meta = _resolve_admission_backend_candidate(
            None,
            task_ref=str(resolved_task_ref),
            lane_id=lane_id,
            lane_row=lane_row if isinstance(lane_row, dict) else None,
            workspace_root=paths["workspace_root"],
        )
    _pin_lookup_error = pin_meta.get("pin_lookup_error") or _pin_lookup_error
    offload_profiles = _import_orchestration_module("offload_profiles")
    resolved_backend, remote_required_error = offload_profiles.resolve_offload_backend_for_execution_mode(
        candidate_backend,
        repo_root=_execution_mode_policy_root(worktree_path, paths["workspace_root"]),
    )
    return {
        "task_ref": resolved_task_ref,
        "lane_row": lane_row,
        "worktree_path": worktree_path,
        "paths": paths,
        "resolved_backend": resolved_backend,
        "mode_error": remote_required_error,
        "pin_lookup_error": _pin_lookup_error,
        "routing": {
            "backend": backend,
            "model": model,
            "reasoning_effort": reasoning_effort,
            "speed": speed,
            "tier": tier,
        },
    }, None


def _offload_policy_refusal(prepared: dict, lane_id: str, pass_id: str | None, *, dry_run: bool = False) -> dict | None:
    """Publish only remote_required; callers must already own publication authority.

    This function cannot enter the engine, even when policy allows execution.
    """
    if prepared["mode_error"] is None:
        return None
    import uuid  # noqa: PLC0415

    resolved_pass_id = (str(pass_id).strip() or None) if pass_id is not None else None
    resolved_pass_id = resolved_pass_id or str(uuid.uuid4())
    routing = prepared["routing"]
    result = {
        "outcome": "remote_required",
        "pass_id": resolved_pass_id,
        "task_ref": prepared["task_ref"],
        "lane_id": lane_id,
        "backend": prepared["resolved_backend"],
        "model": routing["model"] or prepared["lane_row"].get("model"),
        "reasoning_effort": routing["reasoning_effort"],
        "tier": routing["tier"],
        "commit_landed": False,
        "failed_stage": None,
        "findings": [],
        "error": prepared["mode_error"],
    }
    if dry_run:
        result.update(mode="preview", model_dispatched=False, worktree_rematerialized=False)
    else:
        offload_pass = _import_orchestration_module("offload_pass")
        offload_pass.write_pass_state(
            prepared["paths"]["state_dir"],
            resolved_pass_id,
            {"status": "done", "task_ref": prepared["task_ref"], "lane_id": lane_id, "result": result},
        )
    if prepared["pin_lookup_error"] is not None:
        result["pin_lookup_error"] = prepared["pin_lookup_error"]
    return core._json_response({"ok": True, **result})


def _check_planned_jit_actionability(*, orchestrator_root: Path, task_ref: str, lane_id: str) -> dict[str, str] | None:
    """Check the lane inbox from the primary checkout before materializing."""
    worker_daemon = _import_orchestration_module("worker_daemon")
    try:
        lane_state = worker_daemon.poll_lane_state(
            orchestrator_root=orchestrator_root,
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=orchestrator_root,
        )
    except (OSError, RuntimeError) as exc:
        return {"outcome": "error", "error": str(exc)}
    if lane_state == "actionable":
        return None
    return {
        "outcome": "no_actionable_work",
        "error": _non_actionable_lane_message(lane_id, lane_state),
        "lane_state": lane_state,
    }


def _run_offload_pass_impl(
    lane_id: str,
    task_ref: str | None = None,
    backend: str | None = None,
    model: str | None = None,
    reasoning_effort: str = "high",
    speed: str | None = None,
    tier: Literal["junior", "senior"] | None = None,
    token_budget: int | None = None,
    timeout_seconds: float | None = None,
    max_review_cycles: int = 2,
    turn_timeout_seconds: float | None = None,
    session: str | None = None,
    session_mode: str = "fresh_turn",
    dry_run: bool = False,
    pass_id: str | None = None,
    grok_max_turns: int | None = None,
    admission_override: bool = False,
    *,
    canon_proposal_path: str | None = None,
    reserved_slot_idx: int | None = None,
    reserved_admission: Any | None = None,
    prepared_request: dict | None = None,
) -> dict:
    """Internal offload-pass implementation (implementation note S3).

    ``reserved_slot_idx`` and ``reserved_admission`` are coordinator-only.
    The latter transfers the wave's already-owned admission decision across
    the synchronous call boundary, so the pass does not acquire a second stock
    slot and self-defer.  The coordinator remains the claim owner and releases
    it after this call returns.  Neither argument is exposed on the MCP tool
    schema (see the public :func:`run_offload_pass` wrapper).
    """
    prepared, refusal = (
        (prepared_request, None)
        if prepared_request is not None
        else _prepare_offload_pass_request(
            {
                "lane_id": lane_id,
                "task_ref": task_ref,
                "backend": backend,
                "model": model,
                "reasoning_effort": reasoning_effort,
                "speed": speed,
                "tier": tier,
                "token_budget": token_budget,
                "timeout_seconds": timeout_seconds,
                "max_review_cycles": max_review_cycles,
                "turn_timeout_seconds": turn_timeout_seconds,
            }
        )
    )
    if refusal is not None:
        return refusal
    assert prepared is not None
    refusal = _offload_policy_refusal(prepared, lane_id, pass_id, dry_run=dry_run)
    if refusal is not None:
        return refusal
    resolved_task_ref = prepared["task_ref"]
    lane_row, paths = prepared["lane_row"], prepared["paths"]
    worktree_path = prepared["worktree_path"]
    planned = lane_row.get("status") == "planned"
    planned_preview = dry_run and planned
    resolved_backend = prepared["resolved_backend"]
    _pin_lookup_error = prepared["pin_lookup_error"]
    model = prepared["routing"]["model"]
    reasoning_effort = prepared["routing"]["reasoning_effort"]
    speed = prepared["routing"]["speed"]
    tier = prepared["routing"]["tier"]
    # Rematerialization stamp; set only after ensure_lane_worktree runs below
    # (after more-specific refusals). remote_required / grok-remote blocks are
    # never pre-empted by worktree_unrecoverable (D-1). [AGT-10]
    _worktree_rematerialized = False
    _rematerialized_flag_key: str | None = None
    first_materialization = False
    report_unmaterialized = planned_preview
    # Shared-path guard observability on the success arm (REV-WTOWN2-1).
    _path_share_scope: str | None = None
    _shared_path_lookup_error: str | None = None

    def _offload_payload(body: dict) -> dict:
        stamped = _stamp_rematerialized_payload(
            body,
            rematerialized=_worktree_rematerialized,
            flag_key=_rematerialized_flag_key,
        )
        if report_unmaterialized and not _worktree_rematerialized:
            stamped = {**stamped, "worktree_rematerialized": False}
        if _path_share_scope is not None:
            stamped = {**stamped, "path_share_scope": _path_share_scope}
        if _shared_path_lookup_error is not None:
            stamped = {
                **stamped,
                "shared_path_lookup_error": _shared_path_lookup_error,
            }
        if _pin_lookup_error is not None:
            stamped = {**stamped, "pin_lookup_error": _pin_lookup_error}
        # The outer MCP envelope has historically used ``ok`` to report that
        # this call returned.  A pass engine result carries its own lane-level
        # ``ok`` decision, which must win when present; API-only typed outcomes
        # are stamped by their callers below.  Keep this helper additive so it
        # cannot invent a second transport discriminator.
        return stamped

    offload_pass = _import_orchestration_module("offload_pass")
    try:
        backend_registry = _import_orchestration_module("backend_registry")
        backend_name = backend_registry.validate_backend(resolved_backend)
    except RuntimeError as exc:
        return core._json_response(_offload_payload({"ok": False, "error": str(exc)}))
    # Fail-closed grok-remote dispatch gate (implementation note H4/M5): refuse the pass
    # engine for grok-remote until its S3 admission + S5 concurrency caps land,
    # unless the operator opts in. Pre-spend refusal (no enum outcome).
    _remote_block = backend_registry.grok_remote_dispatch_block_reason(backend_name)
    if _remote_block is not None:
        return core._json_response(_offload_payload({"ok": False, "error": _remote_block}))

    def refuse_before_pass(outcome: str, error: str, **fields: object) -> dict:
        import uuid  # noqa: PLC0415

        resolved_pass_id = (str(pass_id).strip() or None) if pass_id is not None else None
        resolved_pass_id = resolved_pass_id or str(uuid.uuid4())
        result = _offload_payload(
            {
                "ok": False,
                "outcome": outcome,
                "pass_id": resolved_pass_id,
                "task_ref": resolved_task_ref,
                "lane_id": lane_id,
                "backend": backend_name,
                "model": model or lane_row.get("model"),
                "reasoning_effort": reasoning_effort,
                "tier": tier,
                "commit_landed": False,
                "failed_stage": None,
                "findings": [],
                "error": error,
                **fields,
            }
        )
        if not dry_run:
            offload_pass.write_pass_state(
                paths["state_dir"],
                resolved_pass_id,
                {"status": "done", "task_ref": resolved_task_ref, "lane_id": lane_id, "result": result},
            )
        return core._json_response(result)

    # internal D2: gate at pass start (a real pass spawns a heavy worker).
    # dry_run never spawns, so it is not gated. Evaluate-only — the worker holds
    # the slot. A refuse/defer returns the typed admission outcome.
    # reserved_slot_idx: exclude only this process's already-claimed slot from
    # the held count (implementation note S3). admission_override is UNCHANGED — it still
    # clears the crash-breaker; reserved_slot_idx is correct accounting, not a bypass.
    if not dry_run:
        # Cost class from the RESOLVED backend profile (internal
        # D1): use the validated backend_name, not the raw arg.
        _cost_class_for_backend = getattr(backend_registry, "cost_class_for_backend", None)
        _cost_class = _cost_class_for_backend(backend_name) if callable(_cost_class_for_backend) else "heavy"
        _exclude = frozenset({reserved_slot_idx}) if reserved_slot_idx is not None else frozenset()
        _admission_row = lane_row if isinstance(lane_row, dict) else None
        admission = reserved_admission or _evaluate_host_admission(
            paths["workspace_root"],
            cost_class=_cost_class,
            exclude_slots=_exclude,
            lane_kind=_lane_kind_from_row(_admission_row),
            lane_row=_admission_row,
        )
        owns_admission = reserved_admission is None
    else:
        admission = None
        owns_admission = False
    try:
        if not dry_run:
            gate = _admission_gate_error(
                admission,
                override=admission_override,
                task_ref=resolved_task_ref,
                workspace_root=paths["workspace_root"],
                surface="run_offload_pass",
                lane_id=lane_id,
            )
            if gate is not None:
                gate["lane_id"] = lane_id
                gate["outcome"] = "admission_refused" if admission.decision == "refuse" else "admission_deferred"
                return core._json_response(_offload_payload(gate))
            # implementation note S5 (review S5-M-01): key-info budget admission on the pass
            # edge too (a real pass spawns the worker). No-op for non-key-info backends.
            from workbay_orchestrator_mcp.orchestration.offload_preflight import (  # noqa: PLC0415
                key_info_admission_gate,
            )

            budget_gate = key_info_admission_gate(
                backend=backend_name,
                orchestrator_root=paths["workspace_root"],
                task_ref=resolved_task_ref,
                lane_id=lane_id,
                surface="run_offload_pass",
            )
            if budget_gate is not None:
                return core._json_response(_offload_payload(budget_gate))
        # A checkout is needed only after the pass is admitted. Keep the pass
        # and worker-start edges consistent: both gate before materializing.
        # Admission uses only workspace_root and the lane row, so no checkout
        # input is required before this point. [ARCH-13] [RES-19]
        lane_worktree = _import_orchestration_module("lane_worktree")
        first_materialization = planned and not lane_worktree._is_git_worktree(worktree_path)
        report_unmaterialized = report_unmaterialized or first_materialization
        base_ref = None
        if prepared_request is not None and not dry_run and not _offload_checkout_exists(worktree_path):
            # The checkout or creation authority may have changed since admission released its lease.
            base_ref = _planned_offload_base_ref(prepared, lane_id)
            if base_ref is None:
                return refuse_before_pass(
                    "dispatch_refused", "refused_worktree_missing", reason="refused_worktree_missing"
                )
        elif first_materialization:
            base_ref = _resolve_lane_base_ref(
                primary_repo=paths["workspace_root"], task_ref=resolved_task_ref, lane_id=lane_id, lane_row=lane_row
            )
        if first_materialization and not dry_run:
            if base_ref is None:
                return refuse_before_pass(
                    lane_worktree.OUTCOME_WORKTREE_UNRECOVERABLE,
                    f"No authoritative creation base for planned lane '{lane_id}'.",
                    failure_kind=lane_worktree.FAILURE_BASE_REF_UNRESOLVABLE,
                )
            actionability_refusal = _check_planned_jit_actionability(
                orchestrator_root=paths["workspace_root"], task_ref=resolved_task_ref, lane_id=lane_id
            )
            if actionability_refusal is not None:
                return refuse_before_pass(**actionability_refusal)

        worktree_kwargs = dict(
            primary_repo=paths["workspace_root"],
            worktree_path=worktree_path,
            branch=str(lane_row.get("branch") or "").strip(),
            base_ref=base_ref,
            lane_id=lane_id,
        )
        if planned_preview:
            _wt_ensure = lane_worktree.preview_lane_worktree(**worktree_kwargs)
        else:
            _wt_ensure = lane_worktree.ensure_lane_worktree(
                **worktree_kwargs, task_ref=str(resolved_task_ref or lane_row.get("task_ref") or "").strip()
            )
        # Assign stamps before the failure return so both arms surface
        # path_share_scope / shared_path_lookup_error when set (REV-WTOWN3-2).
        # A complete sweep always sets path_share_scope (including clean
        # global_resolved_path_equality); null keys stay omitted, but clean
        # successes are not "quiet" about a proven-complete owner universe.
        _path_share_scope = _wt_ensure.path_share_scope
        _shared_path_lookup_error = _wt_ensure.shared_path_lookup_error
        if not _wt_ensure.ok:
            return refuse_before_pass(
                _wt_ensure.outcome or lane_worktree.OUTCOME_WORKTREE_UNRECOVERABLE,
                _wt_ensure.error or f"Lane worktree does not exist for lane '{lane_id}': {worktree_path}",
                **({"failure_kind": _wt_ensure.failure_kind} if _wt_ensure.failure_kind else {}),
            )
        worktree_path = _wt_ensure.worktree_path
        _worktree_rematerialized = bool(_wt_ensure.rematerialized)
        if _worktree_rematerialized:
            _rematerialized_flag_key = lane_worktree.REMATERIALIZED_FLAG
        # turn_timeout_seconds requires a per-cycle bound enforced by the backend
        # (token-budget cycle bounds or an adapter timeout); timeout_seconds is
        # checked cooperatively between phases.
        if turn_timeout_seconds is not None and not (
            backend_registry.backend_supports_token_budget_cycle_bounds(backend_name)
            or backend_registry.backend_supports_adapter_timeout_bounds(backend_name)
        ):
            return core._json_response(
                _offload_payload(
                    {
                        "ok": False,
                        "error": (
                            "turn_timeout_seconds requires a per-cycle bound enforced by the backend "
                            "(token-budget cycle bounds or adapter timeout); "
                            f"backend '{backend_name}' enforces timeout_seconds cooperatively between "
                            "phases. Omit turn_timeout_seconds for this backend."
                        ),
                    }
                )
            )
        result = offload_pass.run_offload_pass_engine(
            orchestrator_root=paths["workspace_root"],
            task_ref=resolved_task_ref,
            lane_id=lane_id,
            session=session or f"{resolved_task_ref}-{lane_id}",
            worktree_path=worktree_path,
            backend=backend_name,
            model=model or lane_row.get("model"),
            reasoning_effort=reasoning_effort,
            speed=speed,
            tier=tier,
            token_budget=token_budget,
            timeout_seconds=timeout_seconds,
            max_review_cycles=max_review_cycles,
            turn_timeout_seconds=turn_timeout_seconds,
            session_mode=session_mode,
            dry_run=dry_run,
            pass_id=(str(pass_id).strip() or None) if pass_id is not None else None,
            state_dir=paths["state_dir"],
            grok_max_turns=grok_max_turns,
            # Pass the raw stored value. classify_test_cmd raises for the
            # exact shell no-op 'true'; the engine maps that ValueError to
            # typed dispatch_refused (TEST_CMD_UNUSABLE_PREFIX). Pre-classifying
            # here would trip the generic except ValueError and drop outcome.
            test_cmd=lane_row.get("test_cmd"),
            # The engine's review-cycle reservation is the only consumer; the
            # ledger validates the proposal against the trusted Canon.
            canon_proposal_path=canon_proposal_path,
            **prepared.get("native_validation", {}),
        )
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        if planned_preview:
            # The engine binds its receipt to the actual checkout's HEAD and tree.
            reason = error = str(exc)
            if first_materialization and isinstance(exc, subprocess.CalledProcessError):
                reason = "refused_worktree_missing"
                error = f"Preview requires the lane checkout at {worktree_path}."
            return refuse_before_pass("preview_refused", error, reason=reason, mode="preview", model_dispatched=False)
        if isinstance(exc, ValueError):
            return core._json_response(_offload_payload({"ok": False, "error": str(exc)}))
        raise
    finally:
        if owns_admission:
            admission.release_stock_claim()
    return core._json_response(_offload_payload({"ok": True, **result}))


@_bind_run_offload_pass_contract
def run_offload_pass(
    lane_id: str,
    task_ref: str | None = None,
    backend: str | None = None,
    model: str | None = None,
    reasoning_effort: str | None = None,
    speed: Annotated[
        str | None,
        Field(description="Codex-remote only: standard uses the default service tier; fast uses the fast tier."),
    ] = None,
    tier: Literal["junior", "senior"] | None = None,
    token_budget: int | None = None,
    timeout_seconds: float | None = None,
    max_review_cycles: int = 2,
    turn_timeout_seconds: float | None = None,
    session: str | None = None,
    session_mode: str = "fresh_turn",
    dry_run: bool = False,
    pass_id: str | None = None,
    grok_max_turns: int | None = None,
    admission_override: bool = False,
    wait_seconds: float | None = None,
    canon_proposal_path: Annotated[
        str | None,
        Field(
            description=(
                "Absolute path to a JSON Canon correction proposal (rule_ids, change_from_previous). "
                "A third or later remote implementation source needs a fresh one; the review-cycle ledger "
                "validates it against the trusted published Canon before any remote contact."
            )
        ),
    ] = None,
) -> dict:
    """Run an offload pass over an actionable lane (internal S2).

    ``tier`` atomically selects the entitled codex-remote model, default effort,
    and default speed. ``speed`` accepts ``standard`` or ``fast`` for ``codex-remote`` only;
    other backends refuse it before execution.

    Synchronous and terminal results use ``OffloadOutcome`` (``handoff_ready | review_complete |
    escalated | needs_guidance | rate_limited | transport_failure | completed_unreviewed |
    no_actionable_work | uncommitted_work | token_budget_exceeded | timeout | error |
    still_running | lane_not_found | self_verify_failed | self_verify_inconclusive |
    composer_violation_quarantined | checkpoint | server_stale_restart_required |
    admission_deferred | admission_refused | dispatch_refused | remote_required |
    worktree_unrecoverable | worktree_claim_held | remote_job_pending | ceremony_failed | review_incomplete |
    verification_failed | verification_skipped | verification_harness_error | guidance_contract_invalid``) with token telemetry
    and checkpoint refs. Terminal outcomes carry:
    ``commit_landed: bool``, ``work_status`` in
    ``landed|not_landed|uncommitted_salvaged``,
    ``ceremony_status`` in ``clean|failed|not_attempted``, ``failed_stage`` in
    ``execute|self_verify|review|handoff|attestation|history|null``, and ``findings``
    (worker-recorded BR-* rows for this pass; empty list when none).
    ``wait_seconds=0`` returns an acceptance response with ``pass_id`` and
    ``status=running``; a bounded poll that expires returns ``still_running``
    with ``ok=true`` and ``terminal=false``.

    Grok smoke-review may set ``review: skipped_unparseable`` with optional
    ``raw_tail`` when the non-authoritative review output cannot be parsed —
    that degrades the smoke review only and does not by itself turn a green
    self-verify into ``error`` (implementation note S1 / [OBS-08]). Post-review lane
    verification failure after convergence is ``verification_failed`` when a
    worker process ran and the lane-check reported failed tests; without a
    worker process it remains ``needs_guidance``. A lane-check ``system_error``
    is ``verification_harness_error`` and retains its specific reason.
    A ``verification_skipped`` outcome is emitted when review converged, but a
    known pre-rail error prevented the lane verification command from running.
    `composer_violation_quarantined` preserves a self-verified
    checkpoint when grok-build contamination is detected (Composer pin
    attestation retired — implementation note S2). `needs_guidance` means the worker
    submitted a blocked handoff, or post-review verification failed without a
    worker process; the work is NOT merge-ready. `completed_unreviewed` means green
    self-verified committed work whose handoff carried no genuine question
    (distinct from needs_guidance and handoff_ready). `ceremony_failed` means
    work landed but the handoff/reporting ceremony failed — never a success
    enum, and never bare ``error`` that implies the lane produced nothing.
    `self_verify_inconclusive`
    means zero tests executed (usage error / no tests collected) — not red.
    Un-budgeted or un-timeboxed calls are refused before any spend. The engine
    never auto-retries after timeout or error; recovery is a new explicit
    dispatch (idempotent on dispatch_id). ``worktree_claim_held`` means a peer
    holds the worker flock so rematerialize refused — retryable, not a
    terminal first-failure. ``worktree_unrecoverable`` remains the terminal
    refuse (branch gone, structural lock failure, occupied path).

    Backend resolution (implementation note S2): an omitted backend is resolved by
    ``offload_profiles.resolve_offload_backend_for_execution_mode`` from the
    bootstrap ``execution_mode``. The admitted off-box backends are those
    ``derive_remote_offload_backends()`` declares ``dispatchable_off_box``.
    Under ``remote_only`` an explicit local backend returns typed
    ``remote_required`` and is never silently substituted.

    ``timeout_seconds`` bounds the pass engine. Omit ``wait_seconds`` to retain
    the existing synchronous behavior. Set ``wait_seconds=0`` to durably queue
    the pass and return its ``pass_id`` with ``status=running``;
    positive values submit and wait for that many seconds. A still-running poll
    returns ``ok: true`` and ``terminal: false``. During lease contention, a
    matching retry of a durably queued pass only observes the existing pass.
    Zero and omitted waits take one snapshot, and positive waits observe up
    to the requested duration. ``turn_timeout_seconds``
    requires a per-cycle bound enforced by the backend (token-budget cycle bounds
    or an adapter timeout); ``timeout_seconds`` is checked cooperatively between
    phases.

    Pass a caller-supplied ``pass_id`` to make disconnect recovery usable: if the
    client times out or disconnects mid-pass, it can reconnect with
    ``await_offload_pass(pass_id)`` to recover the persisted outcome. When omitted,
    the engine generates one and returns it on the result.

    ``canon_proposal_path`` is forwarded unchanged through synchronous and
    background dispatch to the engine's review-cycle reservation. The ledger
    alone decides whether it is required and valid; a missing, reused or
    invalid proposal for a third or later source returns ``dispatch_refused``
    with ``reason=cycle_budget_stop`` before any catalogue, SSH or model call.

    Internal ``reserved_slot_idx`` is deliberately absent from this public
    signature so FastMCP tool-schema introspection never surfaces it (implementation note
    S3 row 17).
    """
    # Validate caller-controlled path components and bounds before any runtime
    # access, including the async submission's write-ahead state record.
    if pass_id is not None and (
        not isinstance(pass_id, str) or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", pass_id) is None
    ):
        return core._json_response({"ok": False, "error": "pass_id must be a safe identifier of 1 to 128 characters."})
    # A relative path would resolve against the server's cwd, not the caller's.
    if canon_proposal_path is not None and (
        not isinstance(canon_proposal_path, str) or not Path(canon_proposal_path).is_absolute()
    ):
        return core._json_response({"ok": False, "error": "canon_proposal_path must be an absolute file path."})
    for name, value in (("timeout_seconds", timeout_seconds), ("turn_timeout_seconds", turn_timeout_seconds)):
        if name == "turn_timeout_seconds" and value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < math.inf:
            return core._json_response({"ok": False, "error": f"{name} must be a positive finite number."})

    # Catalogue-driven admission (provider_catalogue_ssot): an explicit model
    # such as gpt-6.2-astra is never refused by a static string here. Models
    # outside the SSOT are audited loudly; the authenticated provider
    # catalogue downstream remains the only model/effort admission authority.
    _import_orchestration_module("provider_catalogue_ssot").audit_requested_route(
        backend.strip() if isinstance(backend, str) else None,
        model.strip() if isinstance(model, str) else None,
        reasoning_effort if isinstance(reasoning_effort, str) else None,
    )

    run_args = dict(
        lane_id=lane_id,
        task_ref=task_ref,
        backend=backend,
        model=model,
        reasoning_effort=reasoning_effort,
        speed=speed,
        tier=tier,
        token_budget=token_budget,
        timeout_seconds=timeout_seconds,
        max_review_cycles=max_review_cycles,
        turn_timeout_seconds=turn_timeout_seconds,
        session=session,
        session_mode=session_mode,
        dry_run=dry_run,
        pass_id=pass_id,
        grok_max_turns=grok_max_turns,
        admission_override=admission_override,
        canon_proposal_path=canon_proposal_path,
    )
    if dry_run:
        return _run_offload_preview(run_args)
    valid_bounds = (
        not isinstance(token_budget, bool)
        and isinstance(token_budget, int)
        and token_budget > 0
        and not isinstance(max_review_cycles, bool)
        and isinstance(max_review_cycles, int)
        and max_review_cycles >= 1
        and timeout_seconds is not None
        and (turn_timeout_seconds is None or turn_timeout_seconds <= timeout_seconds)
    )
    wait_window = None
    if wait_seconds is not None:
        # Invalid passes retain the engine's mandatory-bound refusal.
        if not valid_bounds:
            return _run_offload_pass_impl(**run_args)
        if isinstance(wait_seconds, bool):
            return core._json_response({"ok": False, "error": "wait_seconds must be a finite number."})
        try:
            wait_window = float(wait_seconds)
        except (TypeError, ValueError):
            return core._json_response({"ok": False, "error": "wait_seconds must be a finite number."})
        if not math.isfinite(wait_window):
            return core._json_response({"ok": False, "error": "wait_seconds must be a finite number."})
        wait_window = max(0.0, wait_window)

    if wait_window is None:
        return _run_offload_pass_synchronous(run_args)
    return _submit_offload_pass(run_args, wait_window)


def _run_offload_preview(run_args: dict) -> dict:
    """Preview has no submitted/admitted execution-state constructor."""
    import uuid  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration.nonexecution_history import NonexecutionHold  # noqa: PLC0415

    prepared, response = _prepare_offload_pass_request(run_args)
    if response is not None:
        return response
    assert prepared is not None
    pass_id = str(run_args.get("pass_id") or uuid.uuid4()).strip()
    paths = prepared["paths"]
    lane_id = run_args["lane_id"]
    planned = prepared["lane_row"].get("status") == "planned"
    planned_checkout = {}
    try:
        with _offload_invocation_lease(paths["state_dir"], pass_id):
            with _offload_lane_admission(
                paths["state_dir"], prepared["task_ref"], lane_id, require_checkout=not planned
            ):
                refusal = _offload_policy_refusal(prepared, lane_id, pass_id, dry_run=True)
                if refusal is not None:
                    return refusal
                if planned:
                    if not _offload_checkout_exists(prepared["worktree_path"]):
                        planned_checkout = _planned_offload_preview_fields(prepared, lane_id)
                        # A complete preview receipt binds to an existing checkout's HEAD and tree.
                        raise _OffloadAdmissionRefused("refused_worktree_missing")
                    return _run_offload_pass_impl(**{**run_args, "pass_id": pass_id}, prepared_request=prepared)
                routing = prepared["routing"]
                result = _import_orchestration_module("offload_pass").run_offload_pass_engine(
                    orchestrator_root=paths["workspace_root"],
                    task_ref=prepared["task_ref"],
                    lane_id=run_args["lane_id"],
                    worktree_path=prepared["worktree_path"],
                    backend=prepared["resolved_backend"],
                    model=routing["model"] or prepared["lane_row"].get("model"),
                    reasoning_effort=routing["reasoning_effort"],
                    speed=routing["speed"],
                    tier=routing["tier"],
                    token_budget=run_args["token_budget"],
                    timeout_seconds=run_args["timeout_seconds"],
                    max_review_cycles=run_args["max_review_cycles"],
                    turn_timeout_seconds=run_args["turn_timeout_seconds"],
                    session=run_args["session"] or f"{prepared['task_ref']}-{run_args['lane_id']}",
                    session_mode=run_args["session_mode"],
                    dry_run=True,
                    pass_id=pass_id,
                    state_dir=paths["state_dir"],
                    test_cmd=prepared["lane_row"].get("test_cmd"),
                    grok_max_turns=run_args["grok_max_turns"],
                    canon_proposal_path=run_args["canon_proposal_path"],
                )
        return core._json_response(result)
    except (OSError, ValueError, RuntimeError, NonexecutionHold) as exc:
        return core._json_response(
            {
                "ok": False,
                "outcome": "preview_refused",
                "mode": "preview",
                "reason": str(exc),
                "pass_id": pass_id,
                "model_dispatched": False,
                **({"worktree_rematerialized": False} if planned else {}),
                **planned_checkout,
            }
        )


def reconcile_offload_nonexecution(
    pass_id: str,
    operation: str = "inspect",
    expected_record_sha256: str | None = None,
    expected_attestation_sha256: str | None = None,
) -> dict:
    """Classify/reconcile exact historical constructors using existing operator authority.

    Inspect is read-only. Apply appends custody after a separate operator TTY
    attestation; it cannot authorize a preview label or alter a ledger/grant.
    """
    from workbay_orchestrator_mcp.orchestration.nonexecution_history import reconcile  # noqa: PLC0415

    config = get_runtime_config()
    return core._json_response(
        reconcile(
            config.workspace_root,
            config.state_dir,
            pass_id,
            operation=operation,
            expected_record_sha256=expected_record_sha256,
            expected_attestation_sha256=expected_attestation_sha256,
        )
    )


class _OffloadInvocationBusy(RuntimeError):
    reason = "refused_pass_invocation_busy"


class _OffloadAdmissionRefused(RuntimeError):
    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


def _offload_invocation_lease(state_dir: Path, pass_id: str, *, timeout: float = 1.0):
    """Bounded per-pass EX; same-thread nested retries may borrow it."""
    from workbay_handoff_mcp.shared_write_context import assert_no_write_lock_held  # noqa: PLC0415
    from workbay_protocol.lifecycle_coordination import (  # noqa: PLC0415
        LifecycleLeaseTimeout,
        LifecycleOwnershipError,
    )

    from workbay_orchestrator_mcp.orchestration.wave_dispatch import pass_invocation_lease  # noqa: PLC0415

    assert_no_write_lock_held("offload invocation lease")
    try:
        return pass_invocation_lease(state_dir, pass_id, timeout=timeout)
    except (LifecycleLeaseTimeout, LifecycleOwnershipError) as exc:
        raise _OffloadInvocationBusy(str(exc)) from exc


def _offload_submission_lease(offload_pass: Any, state_dir: Path, pass_id: str, *, deadline: float | None = None):
    # A visible acceptance can be observed immediately after a failed attempt.
    # Concurrent first submissions still get the normal bounded admission
    # window. The hint conveys no authority in either path.
    hint = offload_pass.read_pass_state(state_dir, pass_id)
    if hint is not None and "queue_intent_committed" in hint:
        timeout = 0.0
    else:
        timeout = 1.0 if deadline is None else max(0.0, min(1.0, deadline - time.monotonic()))
    return _offload_invocation_lease(state_dir, pass_id, timeout=timeout)


def _refuse_foreign_invocation(offload_pass: Any, state_dir: Path, pass_id: str, lease: Any, *, queued: bool) -> None:
    """Only a queued API retry may supersede an API acceptance; other owners keep the pass until return."""
    state = offload_pass.read_pass_state(state_dir, pass_id)
    if not isinstance(state, dict):
        return
    if "queue_intent" in state or state.get("wave_submission"):
        raise _OffloadAdmissionRefused("refused_pass_foreign_invocation")
    api_acceptance = bool(state.get("invocation_token"))
    if lease.borrowed:
        # This thread's owner is still inside its callback, possibly after engine done.
        if queued and api_acceptance and state.get("status") == "submitted":
            return
    elif api_acceptance:
        # A live API owner elsewhere already made the lease busy; a queued one still has to run.
        if queued or state.get("status") != "submitted":
            return
    elif state.get("status") == "done":
        return
    raise _OffloadAdmissionRefused("refused_pass_foreign_invocation")


def _offload_checkout_exists(checkout: Path) -> bool:
    return checkout.is_dir() and (checkout / ".git").exists()


def _require_offload_checkout_or_creation_base(prepared: dict, lane_id: str) -> None:
    # The implementation still resolves the base and validates custody at materialization.
    if not _offload_checkout_exists(prepared["worktree_path"]) and _planned_offload_base_ref(prepared, lane_id) is None:
        raise _OffloadAdmissionRefused("refused_worktree_missing")


@contextlib.contextmanager
def _offload_lane_admission(state_dir: Path, task_ref: str | None, lane_id: str, *, require_checkout: bool = True):
    """Lane SH covers the fresh RO row, checkout check and initial publication."""
    from workbay_handoff_mcp import shared_schema  # noqa: PLC0415
    from workbay_protocol.lifecycle_coordination import LifecycleLeaseTimeout  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration.lane_publication_fence import (  # noqa: PLC0415
        lane_publication_lease,
    )

    resolved_task_ref = task_ref
    try:
        if not resolved_task_ref:
            with contextlib.closing(
                shared_schema.connect_handoff_db(
                    get_runtime_config().db_path, read_only=True, deadline=time.monotonic() + 0.5
                )
            ) as conn:
                resolved_task_ref = core._resolve_task_ref(conn, task_ref)
        lease = lane_publication_lease(state_dir, resolved_task_ref, lane_id, deadline=time.monotonic() + 1.0)
    except LifecycleLeaseTimeout as exc:
        raise _OffloadAdmissionRefused("refused_lane_publication_busy") from exc
    except (sqlite3.Error, ValueError) as exc:
        raise _OffloadAdmissionRefused("refused_lane_unknown") from exc
    with lease:
        if lease.borrowed:
            raise _OffloadAdmissionRefused("lane_pass_publication_destructive_owner")
        try:
            with contextlib.closing(
                shared_schema.connect_handoff_db(
                    get_runtime_config().db_path, read_only=True, deadline=time.monotonic() + 0.5
                )
            ) as conn:
                rows = conn.execute(
                    "SELECT worktree_path, branch FROM worktree_lanes WHERE task_ref=? AND lane_id=?",
                    (resolved_task_ref, lane_id),
                ).fetchall()
        except sqlite3.Error as exc:
            raise _OffloadAdmissionRefused("refused_lane_unknown") from exc
        if len(rows) != 1 or not rows[0]["worktree_path"] or not rows[0]["branch"]:
            raise _OffloadAdmissionRefused("refused_lane_unknown")
        checkout = Path(rows[0]["worktree_path"]).expanduser()
        if require_checkout and not _offload_checkout_exists(checkout):
            raise _OffloadAdmissionRefused("refused_worktree_missing")
        yield resolved_task_ref


@contextlib.contextmanager
def _offload_request_admission(state_dir: Path, run_args: dict, invocation_lease: Any):
    """CON-11: caller holds pass EX; lane SH covers policy/check/publication.

    The foreign-invocation check happens before entry. A borrowed destructive
    owner is rejected by lane admission before preparation or any state write.
    """
    with _offload_lane_admission(
        state_dir, run_args["task_ref"], run_args["lane_id"], require_checkout=False
    ) as task_ref:
        run_args["task_ref"] = task_ref
        prepared, response = _prepare_offload_pass_request(run_args)
        if response is None:
            assert prepared is not None
            if prepared["mode_error"] is not None:
                # Queued execution may supersede a queued API invocation, but a
                # policy-only refusal cannot take its accepted receipt/token.
                _refuse_foreign_invocation(
                    _import_orchestration_module("offload_pass"),
                    state_dir,
                    run_args["pass_id"],
                    invocation_lease,
                    queued=False,
                )
            response = _offload_policy_refusal(prepared, run_args["lane_id"], run_args["pass_id"])
            if response is None:
                _require_offload_checkout_or_creation_base(prepared, run_args["lane_id"])
        yield prepared, response


def _offload_admission_failure(exc: RuntimeError) -> dict:
    reason = exc.reason
    if reason == "lane_pass_publication_busy":
        reason = "refused_lane_publication_busy"
    return core._json_response({"ok": False, "reason": reason, "error": str(exc)})


def _legacy_offload_job_id(state: dict | None, run_args: dict) -> str | None:
    if (
        state
        and isinstance(state.get("job_id"), str)
        and state["job_id"]
        and state.get("lane_id") == run_args["lane_id"]
        and (run_args["task_ref"] is None or state.get("task_ref") == run_args["task_ref"])
    ):
        return state["job_id"]
    return None


def _complete_legacy_offload_job(offload_pass: Any, job_id: str, paths: dict) -> dict:
    completion = offload_pass.complete_remote_pass(
        job_id, state_dir=paths["state_dir"], orchestrator_root=paths["workspace_root"]
    )
    return core._json_response({"ok": completion.get("ok") is not False, **completion})


def _run_offload_pass_synchronous(run_args: dict) -> dict:
    """Use the same admission as queued work, without a submitted receipt."""
    import uuid  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration.lane_publication_fence import (  # noqa: PLC0415
        LanePassPublicationRefused,
    )
    from workbay_orchestrator_mcp.orchestration.offload_pass import _offload_acceptance_identity  # noqa: PLC0415

    # Mandatory input refusals stay ahead of any acceptance or runtime access.
    budget, cycles = run_args["token_budget"], run_args["max_review_cycles"]
    if (
        isinstance(budget, bool)
        or not isinstance(budget, int)
        or budget <= 0
        or isinstance(cycles, bool)
        or not isinstance(cycles, int)
        or cycles < 1
        or (
            run_args["turn_timeout_seconds"] is not None
            and run_args["turn_timeout_seconds"] > run_args["timeout_seconds"]
        )
    ):
        return _run_offload_pass_impl(**run_args, reserved_slot_idx=None, reserved_admission=None)
    run_args["pass_id"] = run_args["pass_id"] or str(uuid.uuid4())
    offload_pass = _import_orchestration_module("offload_pass")
    legacy_job_id = None
    try:
        paths = _worker_paths()
        accepted_token = uuid.uuid4().hex
        with _offload_submission_lease(offload_pass, paths["state_dir"], run_args["pass_id"]) as lease:
            state = offload_pass.read_pass_state(paths["state_dir"], run_args["pass_id"], strict=True)
            if state is not None and "queue_intent" in state:
                try:
                    _validate_queued_offload_join(state, run_args, get_runtime_config())
                except (OSError, ValueError) as exc:
                    return core._json_response({"ok": False, "error": f"Could not submit offload pass: {exc}"})
            elif (legacy_job_id := _legacy_offload_job_id(state, run_args)) is None:
                _refuse_foreign_invocation(offload_pass, paths["state_dir"], run_args["pass_id"], lease, queued=False)
                with _offload_request_admission(paths["state_dir"], run_args, lease) as (prepared, response):
                    if response is not None:
                        return response
                    task_ref = run_args["task_ref"]
                    offload_pass.write_pass_state(
                        paths["state_dir"],
                        run_args["pass_id"],
                        {
                            "status": "admitted",
                            "task_ref": task_ref,
                            "lane_id": run_args["lane_id"],
                            "acceptance_owner": _offload_acceptance_identity(),
                        },
                        invocation_token=accepted_token,
                    )
                    run_args["task_ref"] = task_ref
                try:
                    response = _run_offload_pass_impl(
                        **run_args, reserved_slot_idx=None, reserved_admission=None, prepared_request=prepared
                    )
                except Exception as exc:  # noqa: BLE001 — terminalize only this accepted invocation
                    response = core._json_response({"ok": False, "outcome": "error", "error": str(exc)})
                _write_offload_invocation_fallback(
                    offload_pass,
                    paths["state_dir"],
                    run_args["pass_id"],
                    task_ref,
                    run_args["lane_id"],
                    accepted_token,
                    dict(response) if isinstance(response, dict) else {},
                )
                return response
    except offload_pass.PassStateUnreadable as exc:
        return core._json_response(exc.hold())
    except _OffloadInvocationBusy as exc:
        return _observe_busy_queued_offload_pass(run_args, exc)
    except (_OffloadAdmissionRefused, LanePassPublicationRefused) as exc:
        return _offload_admission_failure(exc)

    if legacy_job_id is not None:
        return _complete_legacy_offload_job(offload_pass, legacy_job_id, paths)
    assert state is not None
    return _join_queued_offload_pass(run_args, 0, state)


def _run_offload_pass_background(
    run_args: dict,
    offload_pass: Any,
    state_dir: Path,
    resolved_task_ref: str | None,
    accepted_token: str,
    *,
    queue_state: dict | None = None,
) -> None:
    """Run the worker and persist a terminal fallback unless the engine did so."""
    import uuid  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration import offload_queue_intent  # noqa: PLC0415

    normalized_pass_id = run_args["pass_id"]
    lane_id = run_args["lane_id"]
    claim = None
    try:
        with _offload_invocation_lease(state_dir, normalized_pass_id):
            state = offload_pass.read_pass_state(state_dir, normalized_pass_id)
            if not isinstance(state, dict) or state.get("invocation_token") != accepted_token:
                return
            if queue_state is None and "queue_intent" in state:
                return
            if queue_state is not None and state != queue_state:
                return
            try:
                with _offload_lane_admission(
                    state_dir, run_args["task_ref"], lane_id, require_checkout=False
                ) as task_ref:
                    binding = state.get("lane_cycle_binding")
                    current = offload_pass._first_pass_lane_cycle_binding(task_ref, lane_id)
                    # The token owns this invocation; it cannot renew the immutable
                    # native authority captured at acceptance. Unknown stays valid
                    # only while it still matches, and captured_at is not authority.
                    authority_fields = (
                        "v",
                        "task_ref",
                        "lane_id",
                        "row_id",
                        "cycle_epoch",
                        "worktree_path",
                        "branch",
                        "source_base_sha",
                    )
                    if not isinstance(binding, dict) or any(
                        binding.get(key) != current.get(key) for key in authority_fields
                    ):
                        raise _OffloadAdmissionRefused("refused_lane_cycle_authority_changed")
                    # CON-11: fresh policy and its terminal publication share
                    # lane SH. Only allowed execution needs a checkout; its
                    # prepared routing is consumed without a second policy read.
                    prepared, response = _prepare_offload_pass_request(run_args)
                    latest = offload_pass.read_pass_state(state_dir, normalized_pass_id)
                    if not isinstance(latest, dict) or latest.get("invocation_token") != accepted_token:
                        return
                    if response is None:
                        assert prepared is not None
                        if prepared["mode_error"] is not None:
                            # Use the accepted invocation's compare-and-publish,
                            # never the initial-admission publisher or a new token.
                            routing = prepared["routing"]
                            response = {
                                "ok": True,
                                "outcome": "remote_required",
                                "backend": prepared["resolved_backend"],
                                "model": routing["model"] or prepared["lane_row"].get("model"),
                                "reasoning_effort": routing["reasoning_effort"],
                                "tier": routing["tier"],
                                "error": prepared["mode_error"],
                            }
                            if prepared["pin_lookup_error"] is not None:
                                response["pin_lookup_error"] = prepared["pin_lookup_error"]
                        else:
                            _require_offload_checkout_or_creation_base(prepared, lane_id)
                            if queue_state is not None:
                                inputs = queue_state["queue_intent"]["completion_inputs"]
                                if offload_queue_intent.completion_inputs(prepared) != inputs:
                                    raise _OffloadAdmissionRefused("offload_queue_completion_inputs_changed")
                                prepared["native_validation"] = {
                                    key: inputs[key] for key in ("native_validation_config", "native_validation_digest")
                                }
                    if response is not None:
                        _write_offload_invocation_fallback(
                            offload_pass,
                            state_dir,
                            normalized_pass_id,
                            resolved_task_ref,
                            lane_id,
                            accepted_token,
                            dict(response),
                        )
                        return
                    if queue_state is not None:
                        # Only a committed claim can enter the engine. An interrupted
                        # or doubtful write leaves either a queueable row or a hold.
                        claim = uuid.uuid4().hex
                        if not offload_pass.write_pass_state(
                            state_dir,
                            normalized_pass_id,
                            {"status": "running", "task_ref": resolved_task_ref, "lane_id": lane_id},
                            expected_invocation_token=accepted_token,
                            expected_record=queue_state,
                            queue_claim=claim,
                        ):
                            return
                owner = (
                    offload_queue_intent.owning_claim(state_dir, normalized_pass_id, claim)
                    if claim is not None else contextlib.nullcontext()
                )
                with owner:
                    response = _run_offload_pass_impl(**run_args, prepared_request=prepared)
                terminal_result = dict(response) if isinstance(response, dict) else {}
            except Exception as exc:  # noqa: BLE001 — terminalize only this accepted invocation
                if claim is not None:
                    _logger.exception("offload queue execution held for %s", normalized_pass_id)
                    return
                if isinstance(exc, _OffloadAdmissionRefused) and exc.reason in (
                    "lane_pass_publication_destructive_owner",
                    "refused_lane_publication_busy",
                ):
                    return
                terminal_result = {"ok": False, "outcome": "error", "error": str(exc)}
            _write_offload_invocation_fallback(
                offload_pass, state_dir, normalized_pass_id, resolved_task_ref, lane_id, accepted_token, terminal_result
            )
    except _OffloadInvocationBusy:
        # A callback without pass EX cannot terminalize the live owner's receipt.
        return


def _write_offload_invocation_fallback(
    offload_pass: Any,
    state_dir: Path,
    normalized_pass_id: str,
    resolved_task_ref: str | None,
    lane_id: str,
    accepted_token: str,
    terminal_result: dict,
) -> None:
    """The predecessor's locked compare-and-publish rejects a nested retry."""

    state = offload_pass.read_pass_state(state_dir, normalized_pass_id)
    if isinstance(state, dict) and state.get("status") == "done":
        return
    terminal_result.setdefault("outcome", "error")
    terminal_result.setdefault("pass_id", normalized_pass_id)
    terminal_result.setdefault("task_ref", resolved_task_ref)
    terminal_result.setdefault("lane_id", lane_id)
    terminal_result.setdefault("commit_landed", False)
    terminal_result.setdefault("failed_stage", None)
    terminal_result.setdefault("findings", [])
    offload_pass.write_pass_state(
        state_dir,
        normalized_pass_id,
        {
            "status": "done",
            "task_ref": resolved_task_ref,
            "lane_id": lane_id,
            "result": terminal_result,
        },
        expected_invocation_token=accepted_token,
        expected_record=state if isinstance(state, dict) and "queue_intent" in state else None,
    )


def _submit_offload_pass(run_args: dict, wait_window: float) -> dict:
    """Persist acceptance before submitting work with the caller's context."""
    pass_id = run_args["pass_id"]
    lane_id = run_args["lane_id"]
    import contextvars  # noqa: PLC0415
    import uuid  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration.lane_publication_fence import (  # noqa: PLC0415
        LanePassPublicationRefused,
    )
    from workbay_orchestrator_mcp.orchestration.offload_pass import _offload_acceptance_identity  # noqa: PLC0415

    normalized_pass_id = str(pass_id or "").strip() or str(uuid.uuid4())
    run_args["pass_id"] = normalized_pass_id
    if wait_window <= 0:
        return _submit_durable_offload_pass(run_args, wait_window)
    offload_pass = _import_orchestration_module("offload_pass")
    deadline = time.monotonic() + wait_window
    legacy_job_id = None
    try:
        paths = _worker_paths()
        wave_dispatch = _import_orchestration_module("wave_dispatch")
        accepted_token = uuid.uuid4().hex
        with _offload_submission_lease(offload_pass, paths["state_dir"], normalized_pass_id, deadline=deadline) as lease:
            state = offload_pass.read_pass_state(paths["state_dir"], normalized_pass_id, strict=True)
            if state is not None and "queue_intent" in state:
                _validate_queued_offload_join(state, run_args, get_runtime_config())
            elif (legacy_job_id := _legacy_offload_job_id(state, run_args)) is None:
                _refuse_foreign_invocation(offload_pass, paths["state_dir"], normalized_pass_id, lease, queued=True)
                with _offload_request_admission(paths["state_dir"], run_args, lease) as (_, response):
                    if response is not None:
                        return response
                    resolved_task_ref = run_args["task_ref"]
                    if not offload_pass.write_pass_state(
                        paths["state_dir"],
                        normalized_pass_id,
                        {
                            "status": "submitted",
                            "task_ref": resolved_task_ref,
                            "lane_id": lane_id,
                            "acceptance_owner": _offload_acceptance_identity(),
                        },
                        invocation_token=accepted_token,
                    ):
                        raise _OffloadAdmissionRefused("refused_pass_foreign_invocation")
                    run_args["task_ref"] = resolved_task_ref
                try:
                    wave_dispatch._BACKGROUND_WAVE_EXECUTOR.submit(
                        contextvars.copy_context().run,
                        _run_offload_pass_background,
                        run_args,
                        offload_pass,
                        paths["state_dir"],
                        resolved_task_ref,
                        accepted_token,
                    )
                except RuntimeError as exc:
                    failure = {
                        "ok": False,
                        "outcome": "error",
                        "pass_id": normalized_pass_id,
                        "task_ref": resolved_task_ref,
                        "lane_id": lane_id,
                        "commit_landed": False,
                        "failed_stage": None,
                        "findings": [],
                        "error": str(exc),
                    }
                    _write_offload_invocation_fallback(
                        offload_pass,
                        paths["state_dir"],
                        normalized_pass_id,
                        resolved_task_ref,
                        lane_id,
                        accepted_token,
                        failure,
                    )
                    return core._json_response(failure)
    except offload_pass.PassStateUnreadable as exc:
        return core._json_response(exc.hold())
    except _OffloadInvocationBusy as exc:
        return _observe_busy_queued_offload_pass(run_args, exc, deadline=deadline)
    except (_OffloadAdmissionRefused, LanePassPublicationRefused) as exc:
        return _offload_admission_failure(exc)
    except Exception as exc:  # noqa: BLE001 — cannot acknowledge an unpersisted submission
        return core._json_response({"ok": False, "error": f"Could not submit offload pass: {exc}"})

    if legacy_job_id is not None:
        return _complete_legacy_offload_job(offload_pass, legacy_job_id, paths)
    if state is not None and "queue_intent" in state:
        return _join_queued_offload_pass(run_args, wait_window, state)
    return _poll_submitted_offload_pass(normalized_pass_id, resolved_task_ref, lane_id, wait_window)


def _validate_queued_offload_join(
    state: dict, run_args: dict, config: RuntimeConfig, *, observe_only: bool = False
) -> None:
    """Authenticate the stored request, requiring durable proof for lock-free observers."""
    from workbay_orchestrator_mcp.orchestration import offload_queue_intent  # noqa: PLC0415

    if "queue_intent" not in state:
        raise _OffloadAdmissionRefused("refused_pass_foreign_invocation")
    intent = offload_queue_intent.read_intent(state, run_args["pass_id"])
    if observe_only and (
        state.get("queue_intent_committed") != intent["sha256"]
        or not isinstance(state.get("invocation_token"), str)
        or re.fullmatch(r"[0-9a-f]{32}", state["invocation_token"]) is None
    ):
        raise ValueError("unproven offload queue acceptance")
    if intent.get("runtime") != offload_queue_intent.runtime_scope(config):
        raise _OffloadAdmissionRefused("offload_queue_runtime_mismatch")
    if not offload_queue_intent.matches_request(intent, run_args):
        raise _OffloadAdmissionRefused("offload_queue_intent_conflict")
    if not observe_only:
        from workbay_orchestrator_mcp.orchestration.remote_job_ledger import _fsync_directory  # noqa: PLC0415

        # Recover older records, or a writer that stopped after the first rename.
        _fsync_directory(config.state_dir)


def _observe_busy_queued_offload_pass(
    run_args: dict, busy: _OffloadInvocationBusy, *, deadline: float | None = None
) -> dict:
    """A contended retry can only observe authenticated native queue snapshots."""
    offload_pass = _import_orchestration_module("offload_pass")
    config = get_runtime_config()
    pass_id = run_args["pass_id"]
    accepted_identity = None
    while True:
        try:
            state = offload_pass.read_pass_state(config.state_dir, pass_id, strict=True)
            if state is None or "queue_intent" not in state:
                return _offload_admission_failure(busy)
            _validate_queued_offload_join(state, run_args, config, observe_only=True)
        except (offload_pass.PassStateUnreadable, OSError, ValueError, TypeError, AttributeError, OverflowError):
            return _offload_admission_failure(busy)
        except _OffloadAdmissionRefused as exc:
            return _offload_admission_failure(exc)
        identity = (state["invocation_token"], state["queue_intent_committed"])
        if accepted_identity is not None and identity != accepted_identity:
            return _offload_admission_failure(busy)
        accepted_identity = identity
        result = _multipass_pass_entry(offload_pass, config.state_dir, pass_id, state)
        if result.get("terminal") or deadline is None or (remaining := deadline - time.monotonic()) <= 0:
            break
        time.sleep(min(0.1, remaining))
    if deadline is None and result.get("outcome") == "still_running":
        result["status"] = "running"
    return _offload_poll_response(result)


def _join_queued_offload_pass(run_args: dict, wait_window: float, state: dict) -> dict:
    """Observe a matched queue record after leaving invocation admission."""
    from workbay_orchestrator_mcp.orchestration import offload_queue_intent, offload_queue_worker  # noqa: PLC0415

    pass_id = run_args["pass_id"]
    config = get_runtime_config()
    if offload_queue_intent.claimable(state):
        offload_queue_worker.wake(config, pass_id)
        if wait_window <= 0:
            return _poll_submitted_offload_pass(pass_id, state["task_ref"], run_args["lane_id"], wait_window)
    offload_pass = _import_orchestration_module("offload_pass")
    return _poll_queued_offload_retry(offload_pass, config, pass_id, state, wait_window)


def _submit_durable_offload_pass(run_args: dict, wait_window: float) -> dict:
    """Join an immutable intent, or commit the first claimable pass publication."""
    import uuid  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration import offload_queue_intent, offload_queue_worker  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_publication_fence import (  # noqa: PLC0415
        LanePassPublicationRefused,
    )

    pass_id = run_args["pass_id"]
    lane_id = run_args["lane_id"]
    config = get_runtime_config()
    state_dir = config.state_dir
    offload_pass = _import_orchestration_module("offload_pass")

    try:
        with _offload_submission_lease(offload_pass, state_dir, pass_id) as lease:
            state = offload_pass.read_pass_state(state_dir, pass_id, strict=True)
            if state is not None:
                _validate_queued_offload_join(state, run_args, config)
            else:
                if lease.borrowed:
                    raise _OffloadAdmissionRefused("refused_pass_foreign_invocation")
                with _offload_request_admission(state_dir, run_args, lease) as (prepared, response):
                    if response is not None:
                        return response
                    assert prepared is not None
                    task_ref = run_args["task_ref"]
                    request = offload_queue_intent.normalize_request(run_args, task_ref=task_ref)
                    if not offload_pass.write_pass_state(
                        state_dir,
                        pass_id,
                        {"status": "submitted", "task_ref": task_ref, "lane_id": lane_id},
                        invocation_token=uuid.uuid4().hex,
                        enqueue_intent=offload_queue_intent.make_intent(request, prepared, config),
                    ):
                        raise _OffloadAdmissionRefused("refused_pass_foreign_invocation")
        if state is not None:
            return _join_queued_offload_pass(run_args, wait_window, state)
        offload_queue_worker.wake(config, pass_id)
        return _poll_submitted_offload_pass(pass_id, task_ref, lane_id, wait_window)
    except offload_pass.PassStateUnreadable as exc:
        return core._json_response(exc.hold())
    except _OffloadInvocationBusy as exc:
        return _observe_busy_queued_offload_pass(run_args, exc)
    except (_OffloadAdmissionRefused, LanePassPublicationRefused) as exc:
        return _offload_admission_failure(exc)
    except Exception as exc:  # noqa: BLE001 — cannot acknowledge an unpersisted submission
        return core._json_response({"ok": False, "error": f"Could not submit offload pass: {exc}"})


def _queued_remote_job_id(
    offload_pass: Any, state_dir: Path, pass_id: str, accepted: dict, *, runtime_scope: dict | None = None
) -> str | None:
    """Read the transport binding under the caller's pass invocation lease.

    With ``runtime_scope`` an ordinary (non-queued) detached submission also
    binds, and a queued pass binds only when its authenticated queue intent
    names that runtime: an unknown scope is not permission to collect (SECD-05).
    """
    from workbay_orchestrator_mcp.orchestration import offload_queue_intent  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_lifecycle_contracts import RemoteJobIdentity  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.remote_job_ledger import (  # noqa: PLC0415
        BEFORE_SEND_OWNER_CLOSED,
        BEFORE_SEND_RECLAIMED,
        RemoteJobLedger,
        RemoteJobLedgerError,
        is_adapter_custody_job,
        legacy_attached_record,
    )

    try:
        state = offload_pass.read_pass_state(state_dir, pass_id, strict=True) or {}
        job_id, token = state.get("job_id"), state.get("invocation_token")
        task_ref, lane_id, attempt = state.get("task_ref"), state.get("lane_id"), state.get("attempt")
        if (
            not isinstance(token, str)
            or re.fullmatch(r"[0-9a-f]{32}", token) is None
            or any(state.get(key) != accepted.get(key) for key in ("invocation_token", "task_ref", "lane_id"))
            or not all(isinstance(value, str) and value for value in (job_id, task_ref, lane_id))
            or type(attempt) is not int
            or attempt < 0
            or state.get("pass_id", pass_id) != pass_id
            or state.get("administration")
            or state.get("status") == "abandoned"
            or RemoteJobIdentity(task_ref, lane_id, pass_id, attempt).job_id != job_id
        ):
            return None
        if runtime_scope is None or "queue_intent" in state:
            claim = state.get("queue_claim")
            if not isinstance(claim, str) or re.fullmatch(r"[0-9a-f]{32}", claim) is None:
                return None
        if runtime_scope is not None and "queue_intent" in state:
            intent = offload_queue_intent.read_intent(state, pass_id)
            if state.get("queue_intent_committed") != intent["sha256"] or intent.get("runtime") != runtime_scope:
                return None
        elif runtime_scope is not None and state.get("orchestrator_root") != runtime_scope["workspace_root"]:
            return None
        identity = {"job_id": job_id, "pass_id": pass_id, "task_ref": task_ref, "lane_id": lane_id, "attempt": attempt}
        recorded = state.get("result")
        if state.get("status") == "done" and (
            not isinstance(recorded, dict) or recorded.get("outcome") != "remote_job_pending"
        ):
            return None
        if isinstance(recorded, dict) and any(
            key in recorded and (type(recorded[key]) is not type(value) or recorded[key] != value)
            for key, value in {**identity, "invocation_token": token}.items()
        ):
            return None
        # The pass token fences the invocation, and its allocated identity
        # must agree with the ledger. Native job specs omit the token. An
        # explicitly contradicting stamp still invalidates the binding.
        job = RemoteJobLedger(state_dir / "remote-jobs").read_job(job_id)
        spec = job.get("spec")
        mode = spec.get("remote_exec_mode") if isinstance(spec, dict) else None
        if isinstance(mode, dict):
            mode = mode.get("mode")
        if (
            not isinstance(spec, dict)
            or any(type(spec.get(key)) is not type(value) or spec.get(key) != value for key, value in identity.items())
            or spec.get("invocation_token", token) != token
            or job.get("invocation_token", token) != token
            or job.get("stage") not in ("intent", "submitted", "done", "completed")
            or job.get("submit_state") in ("before_send", BEFORE_SEND_RECLAIMED, BEFORE_SEND_OWNER_CLOSED)
            or is_adapter_custody_job(job)
            or legacy_attached_record(job)
            or mode == "attached"
            or "plan_review_binding" in spec
        ):
            return None
        return job_id
    except (OSError, ValueError, TypeError, RecursionError, RemoteJobLedgerError):
        return None


def _has_remote_work(entry: dict) -> bool:
    progress = entry.get("progress")
    return entry.get("outcome") == "remote_job_pending" or bool(isinstance(progress, dict) and progress.get("job_id"))


def _complete_bound_remote_pass(
    offload_pass: Any,
    state_dir: Path,
    orchestrator_root: Path,
    pass_id: str,
    accepted: dict,
    deadline: float | None,
    *,
    runtime_scope: dict | None = None,
    join_deadline: float | None = None,
) -> dict | None:
    """Drive native completion while the verified invocation cannot be superseded."""
    from contextvars import copy_context  # noqa: PLC0415

    if runtime_scope is not None:
        # A foreign ordinary pass must not even create an invocation sidecar.
        # Repeat the scope check under the lease before using the job binding.
        hint = offload_pass.read_pass_state(state_dir, pass_id, strict=True)
        if hint is None or (
            "queue_intent" not in hint and hint.get("orchestrator_root") != runtime_scope["workspace_root"]
        ):
            return None
    try:
        lease = _offload_invocation_lease(state_dir, pass_id, timeout=0)
    except (_OffloadInvocationBusy, OSError):
        return None
    # CON-11: keep the pass invocation fence from binding proof through collection.
    # The native job lock then serializes collectors, in pass-before-job order.
    with lease:
        if lease.borrowed:
            return None
        job_id = _queued_remote_job_id(offload_pass, state_dir, pass_id, accepted, runtime_scope=runtime_scope)
        now = time.monotonic()
        if (
            job_id is None
            or (deadline is not None and now >= deadline)
            or (join_deadline is not None and join_deadline - now < _MULTIPASS_COLLECT_MIN_REMAINING_SECONDS)
        ):
            return None
        # Terminal reporting can configure its own runtime. Keep that context
        # local to the collector so sibling snapshots retain their scope.
        completion = copy_context().run(
            offload_pass.complete_remote_pass,
            job_id,
            state_dir=state_dir,
            orchestrator_root=orchestrator_root,
            completion_deadline=deadline,
        )
    completion.setdefault("pass_id", pass_id)
    completion.setdefault("failed", completion.get("outcome") in _MULTIPASS_TERMINAL_FAILURE_OUTCOMES)
    return completion


def _poll_queued_offload_retry(
    offload_pass: Any, config: RuntimeConfig, pass_id: str, accepted: dict, wait_window: float
) -> dict:
    """Wait for the original binding and give native completion one attempt per retry."""
    from workbay_orchestrator_mcp.orchestration.remote_job_reconcile import RemoteJobReconcileError  # noqa: PLC0415

    state_dir = config.state_dir
    deadline = time.monotonic() + wait_window if wait_window > 0 else None
    while True:
        result = _multipass_snapshot_one(offload_pass, state_dir, pass_id, accepted["task_ref"])
        if result.get("terminal"):
            break
        if _has_remote_work(result) and (deadline is None or time.monotonic() < deadline):
            try:
                completion = _complete_bound_remote_pass(
                    offload_pass, state_dir, config.workspace_root, pass_id, accepted, deadline
                )
            except (offload_pass.CompletionDeadlineExceeded, RemoteJobReconcileError) as exc:
                if isinstance(exc, RemoteJobReconcileError) and exc.reason != "reconcile_lock_timeout":
                    raise
                result = _multipass_snapshot_one(offload_pass, state_dir, pass_id, accepted["task_ref"])
                break
            else:
                if completion is not None:
                    return _offload_poll_response(completion)
        if deadline is None or (remaining := deadline - time.monotonic()) <= 0:
            break
        time.sleep(min(0.1, remaining))
    if wait_window <= 0 and result.get("outcome") == "still_running":
        result["status"] = "running"
    return _offload_poll_response(result)


def _poll_submitted_offload_pass(
    normalized_pass_id: str, resolved_task_ref: str | None, lane_id: str, wait_window: float
) -> dict:
    """Return immediate acceptance or delegate a bounded wait to the poll API."""
    if wait_window <= 0:
        return core._json_response(
            {
                "ok": True,
                "pass_id": normalized_pass_id,
                "task_ref": resolved_task_ref,
                "lane_id": lane_id,
                "status": "running",
            }
        )
    return await_offload_pass(
        pass_id=normalized_pass_id,
        wait_seconds=wait_window,
        task_ref=str(resolved_task_ref or "") or None,
    )


def await_offload_pass(
    pass_id: str,
    wait_seconds: float = 30,
    task_ref: str | None = None,
) -> dict:
    """Join one pass through :func:`await_offload_passes`.

    A still-running pass is a successful nonterminal poll result with
    ``ok=true`` and ``terminal=false``; terminal outcomes retain the single
    pass result shape.
    Collection of a finished detached job requires at least one second of
    remaining wait budget; zero only reads.
    """
    normalized_pass_id = str(pass_id or "").strip()
    if not normalized_pass_id:
        return core._json_response({"ok": False, "error": "pass_id is required."})
    joined = await_offload_passes(
        pass_ids=normalized_pass_id,
        wait_seconds=wait_seconds,
        mode="all_complete",
        task_ref=task_ref,
    )
    if not isinstance(joined, dict):
        return core._json_response({"ok": False, "error": "Could not join offload pass."})
    entries = joined.get("passes")
    if not isinstance(entries, list) or not entries or not isinstance(entries[0], dict):
        return core._json_response({"ok": False, "error": "Could not read offload pass result."})
    return _offload_poll_response(dict(entries[0]))


def _offload_poll_response(result: dict) -> dict:
    result.setdefault("ok", result.get("outcome") not in {"unknown_pass", "task_mismatch", "empty_result"})
    return core._json_response(result)


def rescue_offload_pass(pass_id: str, apply: bool = False) -> dict:
    """Deterministically inspect and optionally recover one terminal pass."""
    import shlex  # noqa: PLC0415

    pass_rescue = _import_orchestration_module("pass_rescue")
    lane_worktree = _import_orchestration_module("lane_worktree")
    worker_daemon_ctl = _import_orchestration_module("worker_daemon_ctl")
    paths = _worker_paths()

    class _RuntimeRows:
        # [PERF-05] Probing every historical row made one rescue O(N_historical)
        # daemon probes (>20 minutes on ~2,000 rows). Historical terminal rows
        # are never live, so only these rows are listed and probed: every
        # non-terminal row, the rescued pass's own (task_ref, lane_id) target
        # row(s) (any task_ref when the pass names none, so lane-row ambiguity
        # still refuses), and every row sharing the target's worktree path (so
        # shared-path owner ambiguity still refuses). Consumers see exactly the
        # rows that can change their verdict.
        _target: tuple[str | None, str | None, tuple[str, ...]] | None = None

        def _target_identity(self) -> tuple[str | None, str | None, tuple[str, ...]]:
            if self._target is None:
                self._target = _rescue_target_identity(paths["state_dir"], pass_id)
            return self._target

        def __call__(self) -> list[dict[str, Any]]:
            task, lane, worktree_paths = self._target_identity()
            terminal = sorted(TERMINAL_LANE_STATUSES)
            placeholders = ", ".join("?" for _ in terminal)
            path_placeholders = ", ".join("?" for _ in worktree_paths) or "NULL"
            target_match = "(? IS NOT NULL AND TRIM(lane_id) = ? AND (? IS NULL OR TRIM(task_ref) = ?))"
            sql = (
                "SELECT * FROM worktree_lanes WHERE "
                f"LOWER(TRIM(COALESCE(status, ''))) NOT IN ({placeholders}) "
                f"OR {target_match} "
                f"OR worktree_path IN ({path_placeholders}) "
                "OR (worktree_path IS NOT NULL AND worktree_path <> '' AND worktree_path IN ("
                f"SELECT worktree_path FROM worktree_lanes WHERE {target_match})) "
                "ORDER BY id DESC"
            )
            target_params = (lane, lane, task, task)
            params = (*terminal, *target_params, *worktree_paths, *target_params)
            with core._get_db_connection() as conn:
                raw_rows = conn.execute(sql, params).fetchall()
                rows = [row for raw in raw_rows if isinstance((row := _lanes._row_to_dict(raw)), dict)]
            for row in rows:
                lane = str(row.get("lane_id") or "").strip()
                task = str(row.get("task_ref") or "").strip()
                if not lane:
                    continue
                status = worker_daemon_ctl.daemon_status(
                    state_dir=paths["state_dir"],
                    log_dir=paths["log_dir"],
                    lane_id=lane,
                    task_ref=task or None,
                )
                lock = status.get("lock") if isinstance(status, dict) else None
                row["lease_live"] = bool(isinstance(lock, dict) and lock.get("held") and not lock.get("expired"))
                row["lock_held"] = bool(isinstance(lock, dict) and lock.get("held"))
                row["worker_live"] = bool(isinstance(status, dict) and status.get("process"))
            return rows

        def close_lane(self, row: dict[str, Any], note: str) -> bool | dict[str, Any]:
            old_status = str(row.get("status") or "")
            if old_status in TERMINAL_LANE_STATUSES:
                return {"ok": True, "reason": "already_terminal", "already_terminal": True, "status": old_status}
            from workbay_orchestrator_mcp.orchestration.lane_postmerge import _default_close_row  # noqa: PLC0415

            task_ref = str(row.get("task_ref") or "")
            lane_id = str(row.get("lane_id") or "")
            expected_tip_sha = str(row.get("branch_tip_sha") or row.get("commit_sha") or "").strip() or None
            closed = _default_close_row(task_ref)(
                lane_id=lane_id,
                expected_status=old_status,
                notes=note,
                expected_row=row,
                **({"expected_tip_sha": expected_tip_sha} if expected_tip_sha is not None else {}),
            )
            if closed.get("already_terminal") is True:
                return {**closed, "ok": False, "outcome": "owner_changed"}
            if closed.get("ok") is not True:
                detail = closed.get("error")
                if detail == "cas_failed":
                    return {"ok": False, "outcome": "owner_changed", "error": detail}
                return closed

            return _finish_rescue_owner_close(task_ref, lane_id)

        def ensure_lane_worktree(self, row: dict[str, Any]) -> bool:
            result = lane_worktree.ensure_lane_worktree(
                primary_repo=paths["workspace_root"],
                worktree_path=str(row.get("worktree_path") or ""),
                branch=str(row.get("branch") or ""),
                lane_id=str(row.get("lane_id") or ""),
                task_ref=str(row.get("task_ref") or ""),
            )
            return bool(result.ok)

        def reopen_dispatch(self, dispatch_id: str, task_ref: str, lane_id: str) -> bool:
            return _reopen_dispatch(dispatch_id, task_ref, lane_id)

        def record_decision(self, decision: str, rationale: str, record: Mapping[str, Any]) -> Any:
            from workbay_handoff_mcp.api import record_decision  # noqa: PLC0415

            return record_decision(
                session=f"pass-rescue:{record.get('pass_id') or pass_id}",
                decision=decision,
                rationale=rationale,
                task_ref=str(record.get("task_ref") or "") or None,
                decision_origin="system",
            )

    def _ssh(script: str, *, timeout: float) -> subprocess.CompletedProcess[bytes]:
        host = str(os.environ.get("WORKBAY_REMOTE_GATE_HOST") or "").strip()
        try:
            host_parts = shlex.split(host)
        except ValueError as exc:
            raise OSError("WORKBAY_REMOTE_GATE_HOST is unsafe") from exc
        if not host or host.startswith("-") or len(host_parts) != 1 or any(char.isspace() for char in host):
            raise OSError("WORKBAY_REMOTE_GATE_HOST is unset or unsafe")
        return subprocess.run(
            [
                "ssh",
                "-o",
                "BatchMode=yes",
                "-o",
                "ConnectTimeout=10",
                "-o",
                "ServerAliveInterval=10",
                "-o",
                "ServerAliveCountMax=2",
                host,
                "bash",
                "-s",
            ],
            input=script.encode("utf-8"),
            capture_output=True,
            check=False,
            timeout=timeout,
        )

    def _git(_root: Path, *args: str, timeout: float = 10.0) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["git", "-C", str(paths["workspace_root"]), *args],
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
            stdin=subprocess.DEVNULL,
        )

    report = pass_rescue.rescue_pass(
        pass_id,
        root=paths["state_dir"],
        ssh_runner=_ssh,
        git=_git,
        list_rows=_RuntimeRows(),
        now=time.time,
        apply=apply,
    )
    return core._json_response({"ok": report.refused_reason is None, **report.to_dict()})


def _rescue_target_identity(state_dir: Path, pass_id: str) -> tuple[str | None, str | None, tuple[str, ...]]:
    """Return the rescued pass's ``(task_ref, lane_id, worktree paths)``.

    Fields are read with ``pass_rescue._load_pass_record`` precedence (result
    first, then the raw record) and ``_text`` normalization. Unknown identity
    yields ``(None, None, ())``, so the row listing keeps every non-terminal
    row; the rescue engine refuses an absent pass before it reads rows.
    """
    normalized = str(pass_id or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", normalized):
        return None, None, ()
    try:
        from workbay_orchestrator_mcp.orchestration.offload_pass import read_pass_state  # noqa: PLC0415

        raw = read_pass_state(Path(state_dir), normalized)
    except Exception:  # noqa: BLE001 - unknown identity only narrows nothing
        return None, None, ()
    if not isinstance(raw, dict):
        return None, None, ()
    result = raw.get("result")
    record = result if isinstance(result, dict) else raw

    def text(key: str) -> str | None:
        value = record.get(key) or raw.get(key)
        return (value.strip() or None) if isinstance(value, str) else None

    worktree = text("worktree_path")
    paths: tuple[str, ...] = ()
    if worktree is not None:
        try:
            resolved = str(Path(worktree).expanduser().resolve(strict=False))
        except (OSError, RuntimeError, ValueError):
            resolved = worktree
        paths = tuple(dict.fromkeys((worktree, resolved)))
    return text("task_ref"), text("lane_id"), paths


def _finish_rescue_owner_close(task_ref: str, lane_id: str) -> bool:
    """Run close_lane's non-status side effects after its status CAS commits."""
    try:
        with core._get_db_connection() as conn:
            conn.execute(
                "DELETE FROM lane_messages WHERE task_ref = ? AND lane_id = ? AND status != 'open'",
                (task_ref, lane_id),
            )
    except Exception:  # noqa: BLE001 - a failed reclaim must refuse path handover
        _logger.exception("pass rescue owner close inbox reclaim failed for %s/%s", task_ref, lane_id)
        return False
    return True


# Multipass join partitions over PASS_OUTCOMES + join-only sentinel outcomes.
# Terminal success does not trip first_failure; pending outcomes are non-terminal;
# everything else in PASS_OUTCOMES is terminal failure. Join-only sentinels
# (empty_result / unknown_pass / task_mismatch) are also terminal failure.
# Deriving the failure set from the partitions keeps new PASS_OUTCOMES members
# from silently classing as success — assert_multipass_outcome_partition_total
# fails the suite when a member is left out. [ARCH-13] [RES-10] [RES-11]
_MULTIPASS_TERMINAL_SUCCESS_OUTCOMES = frozenset(
    {
        "handoff_ready",
        "review_complete",
        "no_actionable_work",
        "checkpoint",
    }
)
_MULTIPASS_NONTERMINAL_OUTCOMES = frozenset(
    {
        "still_running",
        # Detached dispatch finished submitting, but its job has not completed.
        "remote_job_pending",
        # Peer-held worker flock: retryable, not a first-failure.
        "worktree_claim_held",
    }
)
_MULTIPASS_JOIN_ONLY_FAILURE_OUTCOMES = frozenset(
    {
        "abandoned",
        "empty_result",
        "unknown_pass",
        "task_mismatch",
    }
)


def _multipass_terminal_failure_outcomes() -> frozenset[str]:
    """Terminal-failure outcomes for multipass first_failure join."""
    from workbay_orchestrator_mcp.orchestration.offload_pass import PASS_OUTCOMES

    derived = PASS_OUTCOMES - _MULTIPASS_TERMINAL_SUCCESS_OUTCOMES - _MULTIPASS_NONTERMINAL_OUTCOMES
    return frozenset(derived) | _MULTIPASS_JOIN_ONLY_FAILURE_OUTCOMES


# Eager snapshot used by the hot path; tests re-derive via the helper above.
_MULTIPASS_TERMINAL_FAILURE_OUTCOMES = _multipass_terminal_failure_outcomes()
# RES-02: a join drives the native collector at most once per pass at the start,
# then at a doubling interval up to the cap, never once per 0.1 s poll.
_MULTIPASS_COLLECT_INTERVAL_SECONDS = 1.0
_MULTIPASS_COLLECT_MAX_INTERVAL_SECONDS = 30.0
# RES-01: no remote call starts when less of the join deadline is left.
_MULTIPASS_COLLECT_MIN_REMAINING_SECONDS = 1.0


def assert_multipass_outcome_partition_total() -> None:
    """Raise AssertionError if multipass partitions are not total over PASS_OUTCOMES.

    A new PASS_OUTCOMES member that is neither success, non-terminal, nor
    (implicitly) failure fails here rather than being silently treated as
    success by a hand-maintained failure frozenset.
    """
    from workbay_orchestrator_mcp.orchestration.offload_pass import PASS_OUTCOMES

    covered = (
        _MULTIPASS_TERMINAL_SUCCESS_OUTCOMES
        | _MULTIPASS_NONTERMINAL_OUTCOMES
        | (_multipass_terminal_failure_outcomes() - _MULTIPASS_JOIN_ONLY_FAILURE_OUTCOMES)
    )
    missing = sorted(PASS_OUTCOMES - covered)
    extra_success = sorted(_MULTIPASS_TERMINAL_SUCCESS_OUTCOMES - PASS_OUTCOMES)
    extra_nonterm = sorted(_MULTIPASS_NONTERMINAL_OUTCOMES - PASS_OUTCOMES)
    if missing or extra_success or extra_nonterm:
        raise AssertionError(
            "multipass outcome partition is not total over PASS_OUTCOMES: "
            f"missing={missing!r} extra_success={extra_success!r} "
            f"extra_nonterminal={extra_nonterm!r}"
        )
    overlap_success_nonterm = sorted(_MULTIPASS_TERMINAL_SUCCESS_OUTCOMES & _MULTIPASS_NONTERMINAL_OUTCOMES)
    if overlap_success_nonterm:
        raise AssertionError(f"multipass partitions overlap: {overlap_success_nonterm!r}")
    # worktree_unrecoverable must trip first_failure (hard pre-pass refusal).
    # worktree_claim_held must NOT: collapsing the three-way into a two-way
    # at the join layer re-terminates a one-tick retry.
    failures = _multipass_terminal_failure_outcomes()
    if "worktree_unrecoverable" not in failures:
        raise AssertionError("worktree_unrecoverable must be a multipass terminal failure outcome")
    if "worktree_claim_held" not in _MULTIPASS_NONTERMINAL_OUTCOMES:
        raise AssertionError("worktree_claim_held must be a multipass non-terminal outcome")
    if "worktree_claim_held" in failures:
        raise AssertionError("worktree_claim_held must not be a multipass terminal failure outcome")


def _multipass_snapshot_one(
    offload_pass: Any,
    state_dir: Path,
    pass_id: str,
    task_ref: str | None,
    *,
    wake_queued: bool = False,
    accepted: dict[str, dict] | None = None,
) -> dict[str, Any]:
    """Resolve one pass id to a join entry without waiting.

    Empty done-state results (status=done with missing/non-dict/empty result or
    missing outcome) are reported as ``empty_result`` failures — the remote
    wrapper can print a failure line with an empty reason and still exit 0; an
    empty result file is the reliable signal.
    """
    normalized = str(pass_id or "").strip()
    if not normalized:
        return {
            "pass_id": "",
            "outcome": "error",
            "error": "pass_id is required.",
            "commit_landed": False,
            "failed_stage": None,
            "findings": [],
            "terminal": True,
            "failed": True,
        }
    try:
        state = offload_pass.read_pass_state(state_dir, normalized, strict=True)
    except offload_pass.PassStateUnreadable as exc:
        return {**exc.hold(), "failed": False}
    if state is None:
        return {
            "pass_id": normalized,
            "outcome": "unknown_pass",
            "error": f"Unknown offload pass '{normalized}' (no persisted pass state).",
            "commit_landed": False,
            "failed_stage": None,
            "findings": [],
            "terminal": True,
            "failed": True,
        }
    if task_ref and str(state.get("task_ref") or "") != str(task_ref):
        return {
            "pass_id": normalized,
            "outcome": "task_mismatch",
            "error": (f"offload pass '{normalized}' belongs to task '{state.get('task_ref')}', not '{task_ref}'."),
            "commit_landed": False,
            "failed_stage": None,
            "findings": [],
            "terminal": True,
            "failed": True,
        }
    if accepted is not None:
        # Pin the invocation from the same read that produced the join entry.
        # A later replacement between snapshot and collection is not authority.
        identity = {key: state.get(key) for key in ("invocation_token", "task_ref", "lane_id")}
        if accepted.setdefault(normalized, identity) != identity:
            accepted[normalized] = {}
    return _multipass_pass_entry(offload_pass, state_dir, normalized, state, wake_queued=wake_queued)


def _multipass_pass_entry(
    offload_pass: Any,
    state_dir: Path,
    normalized: str,
    state: dict,
    *,
    wake_queued: bool = False,
) -> dict:
    if state.get("status") in ("done", "abandoned"):
        result = state.get("result")
        # Empty / non-dict / outcome-less result: wrapper-lie failure, not success and not absent.
        if not isinstance(result, dict) or not result or not str(result.get("outcome") or "").strip():
            return {
                "pass_id": normalized,
                "outcome": "empty_result",
                "error": f"pass status is {state['status']} but result is empty or missing outcome",
                "commit_landed": False,
                "failed_stage": None,
                "findings": [],
                "empty_result": True,
                "terminal": True,
                "failed": True,
            }
        entry = dict(result)
        entry.setdefault("pass_id", normalized)
        outcome = str(entry.get("outcome") or "")
        entry["terminal"] = outcome not in _MULTIPASS_NONTERMINAL_OUTCOMES
        entry["failed"] = outcome in _MULTIPASS_TERMINAL_FAILURE_OUTCOMES
        return entry
    progress = {
        k: v for k, v in state.items() if k not in {"result", "queue_intent", "queue_intent_committed", "queue_claim"}
    }
    if "queue_intent" in state:
        from workbay_orchestrator_mcp.orchestration import offload_queue_intent, offload_queue_worker  # noqa: PLC0415

        if offload_queue_intent.claimable(state):
            progress["queue_status"] = "queued"
            if wake_queued:
                offload_queue_worker.wake(get_runtime_config(), normalized)
        elif state.get("job_id"):
            progress["queue_status"] = "remote_job_pending"
        else:
            progress["queue_status"] = "claimed"
            from workbay_orchestrator_mcp.orchestration.invocation_disposition import (  # noqa: PLC0415
                DispositionHold,
                _probe_lock,
            )

            # Observe the existing sidecar without creating a lease file. An
            # OS-released invocation leaves its durable claim intact.
            lock_path = state_dir / f".offload-pass-{normalized}.json.api-invocation.lifecycle.lock"
            try:
                with _probe_lock(lock_path) as (owner_state, _):
                    released = owner_state in ("stopped", "absent") and (
                        offload_pass.read_pass_state(state_dir, normalized, strict=True) == state
                    )
            except (OSError, DispositionHold):
                pass
            except offload_pass.PassStateUnreadable as exc:
                return {**exc.hold(), "failed": False}
            else:
                if released:
                    progress["queue_status"] = "held"
                    progress["queue_hold_reason"] = "offload_queue_execution_uncertain"
    return {
        "pass_id": normalized,
        "outcome": "still_running",
        "progress": progress,
        "terminal": False,
        "failed": False,
    }


def _multipass_collect_detached(
    offload_pass: Any,
    state_dir: Path,
    orchestrator_root: Path,
    runtime_scope: dict,
    pass_id: str,
    accepted: dict,
    deadline: float,
    join_deadline: float,
) -> dict[str, str]:
    """Give a proven detached binding one native completion attempt (GitHub #95).

    The pass record and the job ledger own the result (DATA-14): the join only
    drives the existing collector and the caller answers from a fresh snapshot
    of the record. An unknown or contradicting binding is not permission to
    collect (SECD-05); the entry stays as read. No collector error escapes the
    join: it is returned as the reason the entry stays nonterminal.
    """
    from workbay_orchestrator_mcp.orchestration.remote_job_ledger import (  # noqa: PLC0415
        RemoteCompletionDeferred,
        RemoteJobLedgerError,
    )
    from workbay_orchestrator_mcp.orchestration.remote_job_reconcile import RemoteJobReconcileError  # noqa: PLC0415

    if not accepted.get("invocation_token"):
        return {}
    try:
        completion = _complete_bound_remote_pass(
            offload_pass, state_dir, orchestrator_root, pass_id, accepted, deadline,
            runtime_scope=runtime_scope, join_deadline=join_deadline,
        )
    except offload_pass.CompletionDeadlineExceeded:
        return {}
    except (RemoteJobReconcileError, RemoteJobLedgerError, RemoteCompletionDeferred) as exc:
        return {} if exc.reason == "reconcile_lock_timeout" else {"collection_error": exc.reason}
    except Exception as exc:  # noqa: BLE001 — one unreachable remote must not sink the join or its siblings
        return {"collection_error": type(exc).__name__}
    if completion is None:
        return {}
    if not isinstance(completion, dict):
        return {"collection_error": "collector_result_invalid"}
    if completion.get("terminal") is True:
        # Only the record is authoritative; a terminal answer without its receipt is a discrepancy.
        return {"collection_error": f"terminal_receipt_unpublished:{completion.get('outcome')}"}
    if completion.get("status_error") is not None:
        return {"collection_error": "status_error"}
    reason = completion.get("reason")
    if isinstance(reason, str) and reason:
        return {"collection_error": reason}
    # Native status timeouts and ambiguous replies can be nonterminal results
    # with only a summary. Preserve that observation without classing a known
    # running job as an error or treating this view as a persisted outcome.
    summary = completion.get("summary")
    return {"collection_status": summary} if isinstance(summary, str) and summary else {}


def _multipass_note_collection_progress(entry: dict, observation: dict[str, str] | None) -> dict:
    if observation and not entry.get("terminal"):
        progress = entry.get("progress")
        entry["progress"] = {**(progress if isinstance(progress, dict) else {}), **observation}
    return entry


def await_offload_passes(
    pass_ids: list[str] | tuple[str, ...] | str,
    wait_seconds: float = 30,
    mode: str = "all_complete",
    task_ref: str | None = None,
) -> dict:
    """Join N offload pass ids into one bounded wait with per-pass outcomes.

    Parameters
    ----------
    pass_ids:
        One or more pass identifiers the caller already holds (join only — no
        batch dispatch). Order is preserved in the returned ``passes`` list.
    wait_seconds:
        Outer bound on the join wait. When the deadline elapses before the mode
        condition is met, ``wait_exhausted`` is True and unfinished passes are
        reported as ``still_running`` (never silently dropped).
        Collection of bound, finished detached jobs requires at least one
        second of remaining wait budget; zero only reads.
    mode:
        ``all_complete`` — return when every pass is terminal (or wait exhausts).
        ``first_failure`` — return as soon as any pass terminally fails; siblings
        that are still running are reported as such.
    task_ref:
        Optional scope check; a cross-task pass_id is a terminal failure for that
        entry only and does not sink the rest of the join.

    Returns a dict with ``ok``, ``mode``, ``wait_exhausted``, ``join_status``,
    and ``passes``: a list of per-pass outcome dicts (one entry per requested id).
    Partial failure never prevents sibling outcomes from being reported.
    """
    if isinstance(pass_ids, str):
        requested = [pass_ids]
    elif pass_ids is None:
        requested = []
    else:
        requested = list(pass_ids)
    if not requested:
        return core._json_response({"ok": False, "error": "pass_ids is required (one or more pass identifiers)."})
    requested = [str(pid or "").strip() for pid in requested]
    normalized_mode = str(mode or "all_complete").strip().lower().replace("-", "_")
    if normalized_mode not in ("all_complete", "first_failure"):
        return core._json_response(
            {
                "ok": False,
                "error": "mode must be 'all_complete' or 'first_failure'.",
            }
        )
    try:
        wait_seconds = float(wait_seconds)
    except (TypeError, ValueError, OverflowError):
        return core._json_response({"ok": False, "error": "wait_seconds must be a finite number."})
    if not math.isfinite(wait_seconds):
        return core._json_response({"ok": False, "error": "wait_seconds must be a finite number."})
    wait_seconds = max(0.0, wait_seconds)
    paths = _worker_paths()
    offload_pass = _import_orchestration_module("offload_pass")
    state_dir = paths["state_dir"]
    deadline = time.monotonic() + wait_seconds
    # wait_seconds=0 stays a local snapshot: no remote call and no write.
    collect = wait_seconds > 0
    runtime_scope: dict | None = None
    accepted: dict[str, dict] = {}
    schedule: dict[str, tuple[float, float]] = {}
    collection_progress: dict[str, dict[str, str]] = {}

    wake_queued = collect
    while True:
        # Every judgement and every answer, exhausted included, reads all records afresh.
        entries = [
            _multipass_note_collection_progress(
                _multipass_snapshot_one(
                    offload_pass, state_dir, pid, task_ref, wake_queued=wake_queued,
                    accepted=accepted if collect else None,
                ),
                collection_progress.get(pid) if accepted.get(pid) else None,
            )
            for pid in requested
        ]
        wake_queued = False
        any_failed = any(bool(e.get("failed")) for e in entries)
        all_terminal = all(bool(e.get("terminal")) for e in entries)
        if normalized_mode == "first_failure" and any_failed:
            return core._json_response(
                {
                    "ok": True,
                    "mode": normalized_mode,
                    "join_status": "first_failure",
                    "wait_exhausted": False,
                    "pass_count": len(entries),
                    "passes": entries,
                }
            )
        if all_terminal:
            return core._json_response(
                {
                    "ok": True,
                    "mode": normalized_mode,
                    "join_status": "all_complete",
                    "wait_exhausted": False,
                    "pass_count": len(entries),
                    "passes": entries,
                }
            )
        now = time.monotonic()
        remaining = deadline - now
        open_count = sum(1 for e in entries if not e.get("terminal"))
        # Keep the first due time for every newly eligible pass across scans.
        # A zero retry interval marks a pass with no collection attempt yet.
        due = [
            (schedule.setdefault(pid, (now, 0.0))[0], index, pid)
            for index, (pid, entry) in enumerate(zip(requested, entries))
            if not entry.get("terminal") and _has_remote_work(entry) and accepted.get(pid, {}).get("invocation_token")
        ]
        due = sorted(
            (item for item in due if item[0] <= now),
            key=lambda item: (schedule[item[2]][1] > 0.0, item[0], item[1]),
        )
        # RES-01: no remote call starts when less of the join deadline is left.
        if collect and due and remaining >= _MULTIPASS_COLLECT_MIN_REMAINING_SECONDS:
            if runtime_scope is None:
                from workbay_orchestrator_mcp.orchestration import offload_queue_intent  # noqa: PLC0415

                runtime_scope = offload_queue_intent.runtime_scope(get_runtime_config())
            # PERF-11 objective: minimize the longest wait before an eligible pass
            # gets its first collection attempt (max lateness). Untried passes
            # precede retries; due time, then request order, break ties. Each call
            # gets a share of the window, so one slow remote cannot starve its
            # siblings (RES-03).
            _, _, pid = due[0]
            share = max(remaining / max(open_count, 1), _MULTIPASS_COLLECT_MIN_REMAINING_SECONDS)
            collection_progress[pid] = _multipass_collect_detached(
                offload_pass,
                state_dir,
                paths["workspace_root"],
                runtime_scope,
                pid,
                accepted.get(pid, {}),
                min(deadline, now + share),
                deadline,
            )
            interval = min(
                max(2 * schedule[pid][1], _MULTIPASS_COLLECT_INTERVAL_SECONDS),
                _MULTIPASS_COLLECT_MAX_INTERVAL_SECONDS,
            )
            schedule[pid] = (time.monotonic() + interval, interval)
            continue
        if now >= deadline:
            return core._json_response(
                {
                    "ok": True,
                    "mode": normalized_mode,
                    "join_status": "wait_exhausted",
                    "wait_exhausted": True,
                    "pass_count": len(entries),
                    "passes": entries,
                }
            )
        # Sub-second poll so first_failure can return promptly; single-pass await
        # keeps its coarser 1s cadence unchanged (P4).
        time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))


def _list_stale_waves(task_ref: str, state_dir: Path) -> list[dict[str, Any]]:
    """Return open-without-completion wave audit rows for crash forensics ([GRPH-29]).

    An open row ``dispatch_wave_open:{wave_id}`` is stale when no matching
    completion row ``dispatch_wave:{wave_id}`` exists for the same task.
    """
    handoff_db = Path(state_dir) / "handoff.db"
    if not handoff_db.exists():
        return []
    try:
        with sqlite3.connect(str(handoff_db)) as conn:
            open_rows = conn.execute(
                """
                SELECT decision, rationale, created_at
                FROM decisions
                WHERE task_ref = ? AND decision LIKE 'dispatch_wave_open:%'
                ORDER BY id DESC
                """,
                (str(task_ref).strip(),),
            ).fetchall()
            completed = {
                str(row[0])
                for row in conn.execute(
                    """
                    SELECT decision FROM decisions
                    WHERE task_ref = ? AND decision LIKE 'dispatch_wave:%'
                    """,
                    (str(task_ref).strip(),),
                ).fetchall()
            }
    except sqlite3.Error:
        return []

    stale: list[dict[str, Any]] = []
    for decision, rationale, created_at in open_rows:
        decision_s = str(decision or "")
        # open prefix: dispatch_wave_open:{wave_id}
        wave_id = decision_s.split(":", 1)[1] if ":" in decision_s else decision_s
        completion_key = f"dispatch_wave:{wave_id}"
        if completion_key in completed:
            continue
        entry: dict[str, Any] = {
            "wave_id": wave_id,
            "decision": decision_s,
            "created_at": created_at,
        }
        if isinstance(rationale, str) and rationale.strip():
            try:
                parsed = json.loads(rationale)
                if isinstance(parsed, dict):
                    entry["open"] = parsed
                else:
                    entry["rationale"] = rationale
            except json.JSONDecodeError:
                entry["rationale"] = rationale
        stale.append(entry)
    return stale


_WAVE_SPEC_AUTHORITY_FIELDS = frozenset(
    {
        "lane_id",
        "backend",
        "model",
        "effort",
        "speed",
        "tier",
        "token_budget",
        "timeout_seconds",
        "lane_kind",
        "cost_class",
    }
)


def _wave_authority_value_matches(field: str, supplied: object, authoritative: object) -> bool:
    if field in {"model", "effort", "speed", "tier", "lane_kind"}:
        return str(supplied or "").strip() == str(authoritative or "").strip()
    if field in {"lane_id", "backend", "cost_class"}:
        return isinstance(supplied, str) and supplied.strip() == str(authoritative).strip()
    if isinstance(supplied, bool):
        return False
    return supplied == authoritative


def _derive_dispatch_wave_specs(
    lane_specs: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    *,
    task_ref: str,
    workspace_root: Path,
) -> tuple[list[dict[str, Any]] | None, dict[str, Any] | None]:
    """Replace compatibility specs with system-of-record authority or refuse."""
    from workbay_orchestrator_mcp.orchestration import wave_spec  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
        cost_class_for_backend,
    )

    compatibility: list[dict[str, Any]] = []
    lane_ids: list[str] = []
    for index, raw in enumerate(lane_specs):
        if not isinstance(raw, Mapping):
            return None, {
                "ok": False,
                "error": f"dispatch_wave lane_specs[{index}] must be an object",
                "reason": "wave_spec_invalid",
            }
        item = dict(raw)
        lane_id = item.get("lane_id")
        if not isinstance(lane_id, str) or not lane_id.strip():
            return None, {
                "ok": False,
                "error": f"dispatch_wave lane_specs[{index}].lane_id must be a non-empty string",
                "reason": "wave_spec_invalid",
            }
        normalized_lane_id = lane_id.strip()
        if normalized_lane_id in lane_ids:
            return None, {
                "ok": False,
                "error": f"dispatch_wave lane_id {normalized_lane_id!r} is duplicated",
                "reason": "wave_spec_invalid",
            }
        lane_ids.append(normalized_lane_id)
        compatibility.append(item)

    try:
        result = wave_spec.build_wave_specs(task_ref, lane_ids, root=workspace_root)
    except Exception as exc:  # noqa: BLE001 — system-of-record read faults fail closed
        return None, {
            "ok": False,
            "error": f"dispatch_wave authoritative spec derivation failed: {exc}",
            "reason": "wave_spec_derivation_failed",
        }

    if result.refusals:
        refusals = [
            {"lane_id": refusal.lane_id, "reason": refusal.kind, "error": refusal.detail} for refusal in result.refusals
        ]
        return None, {
            "ok": False,
            "error": "dispatch_wave authoritative spec derivation refused one or more lanes",
            "reason": "wave_spec_derivation_refused",
            "refused": refusals,
        }

    authoritative_specs = result.to_lane_specs()
    authoritative_by_lane = {str(item.get("lane_id") or ""): item for item in authoritative_specs}
    authoritative_records = {spec.lane_id: spec for spec in result.specs}
    if len(authoritative_specs) != len(lane_ids) or set(authoritative_by_lane) != set(lane_ids):
        missing = [lane_id for lane_id in lane_ids if lane_id not in authoritative_by_lane]
        return None, {
            "ok": False,
            "error": f"dispatch_wave authoritative spec derivation omitted lanes: {missing}",
            "reason": "wave_spec_derivation_incomplete",
        }

    merged_specs: list[dict[str, Any]] = []
    mismatches: list[dict[str, Any]] = []
    for compatibility_item in compatibility:
        lane_id = str(compatibility_item["lane_id"]).strip()
        authoritative = authoritative_by_lane[lane_id]
        record = authoritative_records[lane_id]
        authority_values = {
            "lane_id": record.lane_id,
            "backend": record.backend,
            "model": record.model,
            "effort": record.effort,
            "speed": record.speed,
            "tier": record.tier,
            "token_budget": record.token_budget,
            "timeout_seconds": record.timeout_seconds,
            "lane_kind": record.lane_kind,
        }
        authority_values["cost_class"] = cost_class_for_backend(str(authoritative["backend"]))
        for field in _WAVE_SPEC_AUTHORITY_FIELDS:
            if field not in compatibility_item:
                continue
            supplied = compatibility_item[field]
            if field in {"model", "effort", "speed", "tier"} and supplied in (None, ""):
                continue
            expected = authority_values.get(field)
            if not _wave_authority_value_matches(field, supplied, expected):
                mismatches.append(
                    {
                        "lane_id": lane_id,
                        "field": field,
                        "supplied": supplied,
                        "authoritative": expected,
                    }
                )
        extensions = {key: value for key, value in compatibility_item.items() if key not in _WAVE_SPEC_AUTHORITY_FIELDS}
        merged_specs.append({**extensions, **authoritative})

    if mismatches:
        fields = ", ".join(sorted({str(item["field"]) for item in mismatches}))
        return None, {
            "ok": False,
            "error": f"dispatch_wave compatibility spec disagrees with authoritative fields: {fields}",
            "reason": "wave_spec_authority_mismatch",
            "mismatches": mismatches,
        }
    return merged_specs, None


def dispatch_wave(
    lane_specs: list[dict[str, Any]] | tuple[dict[str, Any], ...],
    *,
    task_ref: str,
    wave_max_width: int | None = None,
    wait_seconds: float = 0.0,
) -> dict:
    """Coordinator-side batch wave over COST_REMOTE (off-box) lanes (implementation note S3).

    ``lane_specs`` remains a compatibility envelope, but only ``lane_id``
    selects authority. Routing, lane kind, budget, and timeout are re-derived
    from the manifest + live lane row. Supplied authority fields must match;
    unrelated extensions such as ``brief`` are preserved.

    Each lane's ``pass_id`` is generated and persisted before dispatch via
    :func:`_run_offload_pass_impl`. ``wait_seconds<=0`` submits to process-owned
    workers and returns immediately; use :func:`await_offload_passes` to join.
    Positive waits retain the bounded blocking join. A server restart can orphan
    an in-flight submitted pass; its persisted state makes that visible.

    Returns ``{wave_id, dispatched[], deferred[], refused[], wave_max_width,
    stale_waves[]}``. Non-remote members (e.g. ``{L}__verify__claude`` /
    COST_HEAVY) are refused — the daemon owns them. ``wave_max_width==0`` fails
    closed into ``deferred[]`` without constructing ``Semaphore(0)``.

    implementation note S4: open-row audit is written *before* submission and is **not**
    swallowed (open-write failure fails the wave fast). Completion rationale is
    structured JSON from ``compute_wave_metrics`` (metrics authority).
    """
    from workbay_handoff_mcp.lane_completion_recording import load_contract  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration import dispatch_breaker  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.wave_dispatch import (  # noqa: PLC0415
        compute_wave_metrics,
        coordinate_wave,
    )

    if not task_ref or not str(task_ref).strip():
        return core._json_response({"ok": False, "error": "dispatch_wave requires task_ref."})
    if lane_specs is None:
        return core._json_response({"ok": False, "error": "dispatch_wave requires lane_specs."})
    paths = _worker_paths()
    workspace_root = Path(paths["workspace_root"])
    state_dir = Path(paths["state_dir"])
    task = str(task_ref).strip()
    authoritative_specs, authority_error = _derive_dispatch_wave_specs(
        lane_specs,
        task_ref=task,
        workspace_root=workspace_root,
    )
    if authority_error is not None:
        return core._json_response(authority_error)
    assert authoritative_specs is not None
    token_budget_sources = {
        str(spec["lane_id"]): spec["token_budget_source"]
        for spec in authoritative_specs
        if "token_budget_source" in spec
    }
    dispatch_specs = [
        {key: value for key, value in spec.items() if key != "token_budget_source"} for spec in authoritative_specs
    ]

    def _active_probe(lane_id: str) -> bool:
        """Lazy manage_worker status wrapper — wave_dispatch must not import it."""
        try:
            status = manage_worker(task_ref=task, lane_id=str(lane_id), action="status")
        except Exception:  # noqa: BLE001 — probe faults fail open (flock is authority)
            return False
        if isinstance(status, str):
            try:
                status = json.loads(status)
            except json.JSONDecodeError:
                return False
        if not isinstance(status, dict):
            return False
        data = status.get("data") if isinstance(status.get("data"), dict) else status
        if not isinstance(data, dict):
            return False
        return data.get("running") is True

    def _write_wave_open(meta: Any) -> None:
        """Audit open row — failure must fail the wave (row 25; not swallowed)."""
        import workbay_handoff_mcp as handoff  # noqa: PLC0415

        wave_id = str((meta or {}).get("wave_id") or "")
        open_payload = {
            "members": list((meta or {}).get("members") or []),
            "requested_width": (meta or {}).get("requested_width"),
            "started_at": (meta or {}).get("started_at"),
        }
        handoff.record_event(
            event={  # type: ignore[arg-type]
                "event_kind": "decision",
                "session": f"wave-dispatch-{task}",
                "decision": f"dispatch_wave_open:{wave_id}",
                "rationale": json.dumps(open_payload, sort_keys=True),
                "task_ref": task,
            }
        )

    reset_target = str(os.environ.get("WORKBAY_DISPATCH_BREAKER_RESET") or "").strip()
    try:
        dispatch_breaker.consume_reset_env(workspace_root, os.environ)
    except Exception as exc:  # noqa: BLE001 — operator reset failure must prevent all dispatch
        return core._json_response(
            {
                "ok": False,
                "refusal_kind": "breaker_reset_failed",
                "breaker_key": reset_target,
                "error": f"dispatch_wave breaker reset failed: {exc}",
            }
        )
    try:
        payload = coordinate_wave(
            dispatch_specs,
            task_ref=task,
            workspace_root=workspace_root,
            run_pass=_run_offload_pass_impl,
            await_passes=await_offload_passes if wait_seconds and float(wait_seconds) > 0 else None,
            wave_max_width=wave_max_width,
            wait_seconds=float(wait_seconds or 0.0),
            state_dir=state_dir,
            active_probe=_active_probe,
            before_submit=_write_wave_open,
            require_lane_binding=True,
            contract_reader=load_contract,
        )
    except Exception as exc:  # noqa: BLE001 — surface as structured error (incl. open-write)
        return core._json_response({"ok": False, "error": f"dispatch_wave failed: {exc}"})

    if isinstance(payload, dict):
        for result_key in ("dispatched", "deferred", "refused"):
            entries = payload.get(result_key)
            if not isinstance(entries, list):
                continue
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                lane_id = str(entry.get("lane_id") or "")
                if lane_id in token_budget_sources:
                    entry["token_budget_source"] = token_budget_sources[lane_id]

    # Completion row is the metrics authority (structured JSON rationale).
    # Best-effort: a failed completion write must not mask a successful wave.
    try:
        import workbay_handoff_mcp as handoff  # noqa: PLC0415

        metrics = compute_wave_metrics(payload if isinstance(payload, dict) else {})
        handoff.record_event(
            event={  # type: ignore[arg-type]
                "event_kind": "decision",
                "session": f"wave-dispatch-{task}",
                "decision": f"dispatch_wave:{payload.get('wave_id')}",
                "rationale": json.dumps(metrics, sort_keys=True, default=str),
                "task_ref": task,
            }
        )
    except Exception:  # noqa: BLE001, S110 — telemetry best-effort
        pass

    if isinstance(payload, dict):
        payload["stale_waves"] = _list_stale_waves(task, state_dir)

    return core._json_response(payload)


def offload_preflight(
    *,
    worktree_path: str | Path,
    agent: str,
    token_budget: int | None,
    model: str | None = None,
    reasoning_effort: str | None = None,
    speed: Annotated[
        str | None,
        Field(description="Codex-remote only: standard uses the default service tier; fast uses the fast tier."),
    ] = None,
    task_ref: str | None = None,
    lane_id: str | None = None,
    lane_kind: str | None = None,
    strict: bool = False,
    admission_override: bool = False,
) -> dict:
    """Fail-Fast cross-harness offload pre-checks before any dispatch spend.

    ``speed`` accepts ``standard`` or ``fast`` for ``codex-remote`` only.
    ``lane_kind`` selects the applicable token-budget floor when supplied.
    """
    paths = _worker_paths()
    offload_preflight = _import_orchestration_module("offload_preflight")
    backend_registry = _import_orchestration_module("backend_registry")
    try:
        payload = offload_preflight.offload_preflight(
            orchestrator_root=paths["workspace_root"],
            worktree_path=Path(worktree_path),
            agent=agent,
            model=model,
            reasoning_effort=reasoning_effort,
            speed=speed,
            token_budget=token_budget,
            probe_availability=backend_registry.probe_availability,
            task_ref=task_ref,
            lane_id=lane_id,
            lane_kind=lane_kind,
            strict=strict,
        )
    except offload_preflight.OffloadPreflightError as exc:
        # implementation note residual R0152-1: probe-failure (and other post-echo raises)
        # may already carry execution_mode + remote_probe_state — surface them on
        # ok:false without a second probe. Do not change the error string.
        failure: dict[str, object] = {"ok": False, "error": str(exc)}
        execution_mode = getattr(exc, "execution_mode", None)
        remote_probe_state = getattr(exc, "remote_probe_state", None)
        outcome = getattr(exc, "outcome", None)
        if outcome is not None:
            failure["outcome"] = outcome
        if execution_mode is not None:
            failure["execution_mode"] = execution_mode
        if remote_probe_state is not None:
            failure["remote_probe_state"] = remote_probe_state
        kind = getattr(exc, "kind", None)
        if kind is not None:
            failure["kind"] = kind
        return core._json_response(failure)
    # implementation note S1 residual: remote_required already carries execution_mode +
    # remote_probe_state; return before host-admission so policy refusal is not
    # overwritten by admission pressure.
    if isinstance(payload, dict) and payload.get("outcome") == "remote_required":
        if task_ref:
            payload["task_ref"] = task_ref
        return core._json_response(payload)
    if task_ref:
        payload["task_ref"] = task_ref
    # internal D2/PR-010: host-memory admission facet (evaluate-only — the
    # worker holds the slot, preflight only reports + hard-gates). Additive
    # `admission` key; a refuse/defer becomes the structured recoverable error
    # unless the operator passes admission_override. Cost class from the resolved
    # backend profile (internal D1): grok-cli is remote-API.
    preflight_row: dict[str, Any] | None = None
    if task_ref and lane_id:
        try:
            with core._get_db_connection() as conn:
                looked_up = _lanes._get_lane_row(conn, task_ref, lane_id)
            preflight_row = looked_up if isinstance(looked_up, dict) else None
        except Exception:  # noqa: BLE001 -- missing row keeps the implement default
            preflight_row = None
    admission = _evaluate_host_admission(
        paths["workspace_root"],
        cost_class=backend_registry.cost_class_for_backend(agent),
        lane_kind=lane_kind,
        lane_row=preflight_row,
    )
    try:
        payload["admission"] = admission.to_dict()
        # internal D2b: echo the effective host_memory policy
        # (values + relative source path + warnings) so an operator can confirm a
        # contract edit took effect — and, critically, SEE a misplaced top-level
        # `host_memory:` warning on the same surface that returned admission_refused.
        # Included on BOTH the refuse/defer gate error and the success payload.
        from workbay_orchestrator_mcp.orchestration.host_resources import (
            host_memory_policy_echo,
        )

        host_memory_policy = host_memory_policy_echo(paths["workspace_root"])
        payload["host_memory_policy"] = host_memory_policy
        gate = _admission_gate_error(
            admission,
            override=admission_override,
            task_ref=task_ref,
            workspace_root=paths["workspace_root"],
            surface="offload_preflight",
            lane_id=lane_id,
        )
    finally:
        admission.release_stock_claim()
    if gate is not None:
        gate["host_memory_policy"] = host_memory_policy
        return core._json_response(gate)
    return core._json_response(payload)


def materialize_offload_lane_manifest(
    *,
    task_ref: str,
    lane_id: str,
    worktree_path: str,
    branch: str,
    preferred_backend: str | None = None,
    preferred_model: str | None = None,
    preferred_reasoning_effort: str | None = None,
    preferred_speed: Annotated[
        str | None,
        Field(
            description=(
                "Codex-remote only lane pin: standard uses the default tier; fast uses the fast tier; "
                "an empty string clears it; null or omission preserves it."
            )
        ),
    ] = None,
    preferred_tier: Annotated[
        str | None,
        Field(
            description=(
                "Codex-remote only model tier pin: senior or junior; an empty string clears it; "
                "null or omission preserves it."
            )
        ),
    ] = None,
    integration_branch: str | None = None,
) -> dict:
    """Patch lane manifest reviewer backend/model/effort/speed/tier pins for offload lanes.

    Every ``preferred_*`` pin has the same three-state update contract: omission
    or ``None`` preserves an existing pin, ``""`` clears it, and a concrete value
    replaces it.

    For a new lane (implementation note S2), an omitted backend is resolved by
    ``offload_profiles.resolve_offload_backend_for_execution_mode`` from the
    bootstrap ``execution_mode``. The admitted off-box backends are those
    ``derive_remote_offload_backends()`` declares ``dispatchable_off_box``.
    Existing lanes preserve their backend on omission/null. An *explicit* local
    pin under ``remote_only`` is a validation error naming ``remote_required``
    (never a silent substitution).
    """
    from workbay_handoff_mcp.shared_schema import connect_handoff_db  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration import review_ratchet  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_manifest import ManifestBudgetExhausted  # noqa: PLC0415

    paths = _worker_paths()
    offload_preflight = _import_orchestration_module("offload_preflight")
    offload_profiles = _import_orchestration_module("offload_profiles")
    lane_manifest = _import_orchestration_module("lane_manifest")
    explicit_integration = integration_branch is not None
    lane_branch = review_ratchet._short_branch(branch)
    db_path = paths.get("handoff_db_path")
    if not explicit_integration and db_path is not None and os.path.lexists(db_path):
        try:
            with contextlib.closing(
                connect_handoff_db(db_path, read_only=True, deadline=time.monotonic() + 0.5)
            ) as conn:
                parent = conn.execute(
                    "SELECT target_branch, status FROM handoff_state WHERE task_ref = ?", (task_ref,)
                ).fetchone()
        except (OSError, RuntimeError, sqlite3.Error) as exc:
            return core._json_response({"ok": False, "outcome": "integration_branch_lookup_failed", "error": str(exc)})
        if parent is not None and parent["status"] in LIVE_ACTIVE_STATUSES:
            target = review_ratchet._short_branch(parent["target_branch"])
            if target and target != lane_branch:
                integration_branch = parent["target_branch"]
    selected_integration = review_ratchet._declared_integration({"integration_branch": integration_branch})
    if integration_branch is not None and (
        not selected_integration
        or selected_integration.startswith("refs/")
        or selected_integration == lane_branch
    ):
        return core._json_response(
            {
                "ok": False,
                "outcome": "invalid_integration_branch",
                "error": f"Expected an integration branch distinct from the lane branch: {integration_branch!r}",
            }
        )

    repo_root = Path(worktree_path).expanduser().resolve()
    try:
        existing_cfg = lane_manifest.get_lane_config(
            task_ref,
            lane_id,
            orchestrator_root=str(paths["workspace_root"]),
        )
    except FileNotFoundError:
        # First materialization has no task manifest to preserve yet.
        existing_cfg = None
    if preferred_backend == "":
        resolved_backend, remote_required_error = "", None
    elif preferred_backend is None and existing_cfg:
        resolved_backend, remote_required_error = None, None
    else:
        resolved_backend, remote_required_error = offload_profiles.resolve_offload_backend_for_execution_mode(
            preferred_backend,
            repo_root=repo_root,
        )
    if remote_required_error is not None:
        # Standard validation error path (ok:false), naming remote_required semantics.
        return core._json_response(
            {
                "ok": False,
                "error": remote_required_error,
                "outcome": "remote_required",
            }
        )
    call_kwargs: dict[str, Any] = {
        "orchestrator_root": paths["workspace_root"],
        "task_ref": task_ref,
        "lane_id": lane_id,
        "worktree_path": worktree_path,
        "branch": branch,
        "preferred_backend": resolved_backend,
    }
    if preferred_model is not None:
        call_kwargs["preferred_model"] = preferred_model
    if preferred_reasoning_effort is not None:
        call_kwargs["preferred_reasoning_effort"] = preferred_reasoning_effort
    if preferred_speed is not None:
        call_kwargs["preferred_speed"] = preferred_speed
    if preferred_tier is not None:
        call_kwargs["preferred_tier"] = preferred_tier
    integration_write: IntegrationBranchWrite = {}
    if selected_integration is not None:
        call_kwargs.update(
            integration_branch=selected_integration,
            overwrite_integration_branch=explicit_integration,
            integration_write=integration_write,
        )
    try:
        manifest_path = offload_preflight.materialize_offload_lane_manifest(**call_kwargs)
    except ManifestBudgetExhausted as exc:
        return core._json_response({"ok": False, "error": str(exc), "outcome": exc.reason, **exc.as_dict()})
    except offload_preflight.OffloadPreflightError as exc:
        payload = {"ok": False, "error": str(exc)}
        if getattr(exc, "outcome", None):
            payload["outcome"] = exc.outcome
        return core._json_response(payload)
    except (OSError, ValueError) as exc:
        return core._json_response({"ok": False, "error": str(exc)})
    cfg = lane_manifest.get_lane_config(task_ref, lane_id, orchestrator_root=str(paths["workspace_root"])) or {}
    payload = {
        "ok": True,
        "task_ref": task_ref,
        "lane_id": lane_id,
        "manifest_path": str(manifest_path),
        "preferred_backend": cfg.get("preferred_backend"),
        "preferred_model": cfg.get("preferred_model"),
        "preferred_reasoning_effort": cfg.get("preferred_reasoning_effort"),
        "preferred_speed": cfg.get("preferred_speed"),
        "preferred_tier": cfg.get("preferred_tier"),
    }
    if selected_integration is not None:
        payload["integration_branch"] = integration_write["branch"]
        previous_integration = integration_write["previous_branch"]
        if (
            not explicit_integration
            and integration_write["manifest_existed"]
            and review_ratchet._short_branch(previous_integration) != selected_integration
        ):
            if previous_integration is None:
                message = (
                    f"Inherited integration_branch {selected_integration!r} for task {task_ref!r}. "
                    "Its manifest had no declaration."
                )
            else:
                message = (
                    f"Task {task_ref!r} targets {selected_integration!r} and its manifest declares "
                    f"{previous_integration!r}. Pass integration_branch explicitly to correct the manifest before dispatch."
                )
            warning = {
                "kind": "integration_branch_mismatch",
                "target_branch": selected_integration,
                "manifest_integration_branch": previous_integration,
                "message": message,
            }
            _logger.warning("%s: %s", warning["kind"], message)
            payload["warnings"] = [warning]
    return core._json_response(payload)


def materialize_offload_manifest(
    *,
    task_ref: str,
    lane_id: str,
    worktree_path: str,
    branch: str,
    preferred_backend: str | None = None,
    preferred_model: str | None = None,
    preferred_reasoning_effort: str | None = None,
    preferred_speed: Annotated[
        str | None,
        Field(
            description=(
                "Codex-remote only lane pin: standard uses the default tier; fast uses the fast tier; "
                "an empty string clears it; null or omission preserves it."
            )
        ),
    ] = None,
    preferred_tier: Annotated[
        str | None,
        Field(
            description=(
                "Codex-remote only model tier pin: senior or junior; an empty string clears it; "
                "null or omission preserves it."
            )
        ),
    ] = None,
    integration_branch: str | None = None,
) -> dict:
    """Write or patch routing pins in an offload lane manifest."""
    return materialize_offload_lane_manifest(
        task_ref=task_ref,
        lane_id=lane_id,
        worktree_path=worktree_path,
        branch=branch,
        preferred_backend=preferred_backend,
        preferred_model=preferred_model,
        preferred_reasoning_effort=preferred_reasoning_effort,
        preferred_speed=preferred_speed,
        preferred_tier=preferred_tier,
        **({"integration_branch": integration_branch} if integration_branch is not None else {}),
    )


# REQUEST 2026-08-23: bounded availability probing. A cold probe=True call was
# observed blocking >12 minutes (remote probes SSH to the gate VM; the
# openrouter-remote probe additionally makes an HTTPS key-info call). Defaults
# below; both env-overridable with a positive float number of seconds.
def list_available_backends(probe: bool = True) -> dict:
    """List supported execution backends and their capabilities.

    By default this includes probed availability so MCP callers can distinguish
    "declared" from "actually reachable" without first attempting a failing
    dispatch. This is intentionally safer for skill routing than the old static
    declaration-only default.

    Pass ``probe=False`` to copy the static declaration table only (cheap: no
    subprocess calls and no optional bridge imports). When probing is enabled,
    each entry gains:

    * ``is_available`` — probed reachability (CLI binary on PATH, bridge module
      importable, or in-process). This is reachability, NOT a liveness guarantee:
      a ``reachable`` bridge can still time out at dispatch.
    * ``availability_state`` — one of ``available`` / ``reachable`` /
      ``declared_not_installed`` / ``unavailable`` / ``unknown``. The
      ``declared_not_installed`` state is what flags an optional bridge (e.g.
      ``codex-subagent``) that is declared but whose host module is not importable
      in this runtime.
    * ``availability_detail`` — human-readable explanation.

    Probing is NOT merely "less cheap" than ``probe=False``: it may shell out to
    ``codex``/``claude``, import optional bridge modules, make one SSH
    round-trip to the gate VM per remote backend, and (for ``openrouter-remote``)
    call an external HTTPS key-info endpoint. A cold call therefore pays
    first-connection cost on all of those. Probes are bounded so the caller can
    never block indefinitely:

    * per-probe deadline — default 20s, override via
      ``WORKBAY_BACKEND_PROBE_TIMEOUT_S``;
    * aggregate deadline — default 45s, override via
      ``WORKBAY_BACKEND_PROBE_AGGREGATE_TIMEOUT_S``. On expiry whatever probes
      have resolved are returned and the unresolved rest report
      ``availability_state="unknown"`` / ``is_available=False`` with a timeout
      ``availability_detail``.

    Both budgets are independently real: probes run concurrently and results
    are joined in declaration order, each waiting at most
    ``min(per-probe deadline, remaining aggregate budget)`` where the
    aggregate budget is measured from probe start. So several staggered slow
    probes can exhaust the aggregate budget even when each is under the
    per-probe deadline, and a single probe is cut at the aggregate deadline
    when that is the smaller bound. The timeout ``availability_detail`` names
    whichever bound actually cut the probe. Deadline env overrides must be
    finite positive seconds; anything else (including ``0`` and ``inf``)
    falls back to the default. Probe threads are daemonized, so an abandoned
    wedged probe can never block process exit.

    Callers that need a declaration-only read should pass ``probe=False``
    explicitly (no SSH, no network, no subprocess calls, no optional bridge
    imports).
    """
    try:
        backend_registry = _import_orchestration_module("backend_registry")
        # bra3: when the MCP server has a configured workspace, thread it so
        # grok-remote's .workbay/remote-gate.env fallback resolves against the
        # consumer repo root rather than Path.cwd() of the server process.
        # Unconfigured runtimes (and unit tests that never call
        # configure_runtime) keep the pre-bra3 probe call shape so the public
        # return contract stays intact.
        workspace_root = None
        try:
            raw_root = get_runtime_config().workspace_root
            if raw_root is not None:
                workspace_root = Path(raw_root).expanduser().resolve()
        except Exception:
            workspace_root = None
        backends = {}
        probe_results: dict[str, dict[str, Any]] = {}
        if probe:
            probe_results = bounded_probe_many(
                backend_registry.BACKENDS,
                probe=backend_registry.probe_availability,
                workspace_root=workspace_root,
            )
        for name, spec in backend_registry.BACKENDS.items():
            entry = {
                "kind": spec.kind,
                "description": spec.description,
                "supports_reasoning_effort": spec.capabilities.supports_reasoning_effort,
                "supports_sync_turn": spec.capabilities.supports_sync_turn,
            }
            if probe:
                probed = probe_results[name]
                if probed["probe_expired"]:
                    entry["is_available"] = False
                    entry["availability_state"] = backend_registry.AVAIL_UNKNOWN
                    entry["availability_detail"] = probed["detail"]
                    backends[name] = entry
                    continue
                if probed.get("availability_state") == "error":
                    entry["is_available"] = False
                    entry["availability_state"] = backend_registry.AVAIL_UNKNOWN
                    entry["availability_detail"] = probed["detail"]
                    backends[name] = entry
                    continue
                caps = probed["capabilities"]
                entry["is_available"] = probed["is_available"]
                entry["availability_state"] = probed["state"]
                entry["availability_detail"] = probed["detail"]
                # Prefer probed capability flags when probing — e.g. codex-cli
                # reasoning-effort support is only known after inspecting --help.
                entry["supports_reasoning_effort"] = caps.supports_reasoning_effort
                entry["supports_sync_turn"] = caps.supports_sync_turn
                if "downstream" in probed:
                    # internal: in-process adapters annotate their downstream
                    # prerequisite; forward it untouched for probe-first routers.
                    entry["downstream"] = probed["downstream"]
            backends[name] = entry
        return core._json_response({"ok": True, "backends": backends, "probed": probe})
    except Exception as exc:
        return core._json_response({"ok": False, "error": str(exc)})


def lane_dag(task_ref: str) -> dict[str, Any]:
    """Render one validated task manifest without prompting or writing state."""
    normalized_task_ref = str(task_ref or "").strip()
    if not normalized_task_ref:
        return core._json_response(
            {
                "ok": False,
                "error_type": "invalid_task_ref",
                "error": "lane_dag requires a non-empty task_ref.",
                "task_ref": normalized_task_ref,
            }
        )

    from workbay_orchestrator_mcp.orchestration.lane_dag_render import (  # noqa: PLC0415
        render_lane_dag,
        with_plan_source_status,
    )
    from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
        ADVISORY_GRAPH_SCHEMA,
        load_manifest,
        manifest_schema,
    )
    from workbay_orchestrator_mcp.orchestration.plan_graph import read_plan_source_status
    from workbay_orchestrator_mcp.orchestration.wave_dispatch import (  # noqa: PLC0415
        resolve_wave_max_width,
    )

    workspace_root = _orchestrator_paths()["workspace_root"]
    try:
        manifest = load_manifest(normalized_task_ref, orchestrator_root=str(workspace_root), allow_advisory=True)
        schema = manifest_schema(manifest, Path(f"<task {normalized_task_ref}>"))
    except FileNotFoundError as exc:
        return core._json_response(
            {
                "ok": False,
                "error_type": "manifest_not_found",
                "error": str(exc),
                "task_ref": normalized_task_ref,
            }
        )
    except (OSError, RuntimeError, TypeError, ValueError, json.JSONDecodeError) as exc:
        return core._json_response(
            {
                "ok": False,
                "error_type": "manifest_invalid",
                "error": f"{type(exc).__name__}: {exc}",
                "task_ref": normalized_task_ref,
            }
        )

    source_status = read_plan_source_status(workspace_root, manifest)
    raw_lanes = manifest.get("lanes")
    lane_ids = {str(lane_id) for lane_id in raw_lanes} if isinstance(raw_lanes, Mapping) else set()
    try:
        admitted_width = resolve_wave_max_width(
            task_ref=normalized_task_ref,
            root=workspace_root,
            wave_lane_ids=lane_ids,
        )
        rendered = render_lane_dag(manifest, admitted_width=admitted_width)
        with_plan_source_status(rendered, source_status)
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        return core._json_response(
            {
                "ok": False,
                "error_type": "dag_render_failed",
                "error": f"{type(exc).__name__}: {exc}",
                "task_ref": normalized_task_ref,
            }
        )
    response = {
        "ok": True,
        "task_ref": normalized_task_ref,
        "manifest_kind": "advisory" if schema == ADVISORY_GRAPH_SCHEMA else "execution",
        "manifest_schema": schema,
        "ascii": rendered["ascii"],
        "json": rendered["json"],
    }
    if schema == ADVISORY_GRAPH_SCHEMA:
        response["executable"] = False
        response["admission"] = "not_applicable"
    return core._json_response(response)


def _tier_dispatch_receipts(state_dir: Path, task_ref: str, tier: str) -> list[dict[str, Any]]:
    """Return a lane-deduplicated cohort, matched to the junior wall-clock window."""
    candidates: list[dict[str, Any]] = []
    for path in sorted(state_dir.glob("offload-pass-*.json"), key=lambda item: item.name):
        try:
            persisted = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"unreadable dispatch receipt ledger row {path.name}: {exc}") from exc
        if not isinstance(persisted, dict) or persisted.get("status") != "done":
            continue
        if str(persisted.get("task_ref") or "") != task_ref:
            continue
        result = persisted.get("result")
        if not isinstance(result, dict):
            continue
        receipt = result.get("dispatch_receipt")
        if not isinstance(receipt, dict):
            continue
        escalated_from = receipt.get("escalated_from")
        cohort_tier = receipt.get("originating_tier")
        if cohort_tier is None and isinstance(escalated_from, dict):
            cohort_tier = escalated_from.get("tier")
        if cohort_tier is None:
            cohort_tier = receipt.get("tier")
        pass_id = path.name.removeprefix("offload-pass-").removesuffix(".json")
        # Only calibration/inspection fields cross this boundary. Findings,
        # prompts, raw tails, and transport payloads stay private in pass state.
        row = {
            "pass_id": pass_id,
            "lane_id": persisted.get("lane_id"),
            "outcome": result.get("outcome"),
            "wall_seconds": result.get("wall_seconds"),
            "tier": receipt.get("tier"),
            "originating_tier": cohort_tier,
            "terminal_at": persisted.get("terminal_at"),
            "merge_status": result.get("merge_status"),
            "high_finding_count": receipt.get("high_finding_count", 0),
            "turns": receipt.get("turns"),
            "rounds": receipt.get("rounds"),
            "cost_per_accepted_output": receipt.get("cost_per_accepted_output"),
            "_cohort_tier": cohort_tier,
        }
        if escalated_from is not None:
            row["escalated_from"] = escalated_from
        candidates.append(row)

    def _latest_per_lane(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows.sort(key=lambda row: str(row.get("terminal_at") or ""), reverse=True)
        selected: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in rows:
            identity = str(row.get("lane_id") or row.get("pass_id") or "")
            if identity in seen:
                continue
            seen.add(identity)
            selected.append(row)
        return selected[:20]

    junior_window = _latest_per_lane([row for row in candidates if row["_cohort_tier"] == "junior"])
    rows = [row for row in candidates if row["_cohort_tier"] == tier]
    if tier == "senior" and junior_window:
        terminals = [str(row.get("terminal_at") or "") for row in junior_window]
        window_start, window_end = min(terminals), max(terminals)
        rows = [row for row in rows if window_start <= str(row.get("terminal_at") or "") <= window_end]
    selected = _latest_per_lane(rows)
    for row in selected:
        row.pop("_cohort_tier", None)
    return selected


def _render_dispatch_receipts_markdown(markdown: str, *, tier: str, rows: list[dict[str, Any]]) -> str:
    lines = [markdown.rstrip(), "", f"## Dispatch Receipts (`{tier}`)", ""]
    if not rows:
        lines.append("_No persisted dispatch receipts matched this tier._")
        return "\n".join(lines) + "\n"
    lines.extend(
        [
            "| Lane | Outcome | Turns | Rounds | Cost per accepted output |",
            "| --- | --- | ---: | ---: | ---: |",
        ]
    )
    for row in rows:
        lines.append(
            "| {lane} | {outcome} | {turns} | {rounds} | {cost} |".format(
                lane=row.get("lane_id") or "n/a",
                outcome=row.get("outcome") or "n/a",
                turns=row.get("turns") if row.get("turns") is not None else "n/a",
                rounds=row.get("rounds") if row.get("rounds") is not None else "n/a",
                cost=(
                    row.get("cost_per_accepted_output") if row.get("cost_per_accepted_output") is not None else "n/a"
                ),
            )
        )
    return "\n".join(lines) + "\n"


def get_metrics_summary(
    task_ref: str | None = None,
    output_format: str = "markdown",
    tier: Literal["junior", "senior"] | None = None,
) -> dict[str, Any] | str:
    """Return an ACE snapshot, optionally scoped to persisted receipts by tier."""
    if tier is not None and tier not in ("junior", "senior"):
        return core._json_response(
            {
                "ok": False,
                "error_type": "invalid_tier",
                "error": "tier must be 'junior' or 'senior'.",
                "tier": tier,
            }
        )
    try:
        from workbay_orchestrator_mcp.orchestration.ace_metrics import (  # noqa: PLC0415
            build_snapshot,
            render_markdown,
        )
    except ImportError as exc:
        return core._json_response({"ok": False, "error": f"ace_metrics module unavailable: {exc}"})

    paths = _orchestrator_paths()
    workspace_root = paths["workspace_root"]
    state_dir = paths["state_dir"]
    logs_dir = workspace_root / "logs"

    resolved_task_ref = task_ref
    if not resolved_task_ref:
        try:
            with core._get_db_connection() as conn:
                resolved_task_ref = core._resolve_task_ref(conn, None)
        except Exception:
            resolved_task_ref = "unknown"

    instruction_files = [workspace_root / INSTRUCTIONS_RELPATH]

    try:
        snapshot = build_snapshot(
            task_ref=resolved_task_ref,
            state_dir=state_dir,
            logs_dir=logs_dir,
            instruction_files=instruction_files,
        )
        tier_rows: list[dict[str, Any]] | None = None
        if tier is not None:
            tier_rows = _tier_dispatch_receipts(state_dir, str(resolved_task_ref), tier)
            snapshot["dispatch_receipts"] = tier_rows
            snapshot["dispatch_receipt_filter"] = {"tier": tier, "count": len(tier_rows)}
        if output_format == "json":
            return core._json_response({"ok": True, "snapshot": snapshot})
        markdown = render_markdown(snapshot)
        if tier_rows is not None:
            return _render_dispatch_receipts_markdown(markdown, tier=tier, rows=tier_rows)
        return markdown
    except Exception as exc:
        error_payload: dict[str, object] = {"ok": False, "error": str(exc)}
        if tier is not None:
            error_payload["error_type"] = "metrics_summary_failed"
        return core._json_response(error_payload)


def build_orchestrator_mcp(config: RuntimeConfig) -> FastMCP:
    configure_runtime(config)
    from workbay_orchestrator_mcp.orchestration.host_resources import (  # noqa: PLC0415
        log_host_memory_policy_warnings,
    )

    log_host_memory_policy_warnings(config.workspace_root)
    return _build_mcp_from_registry(_build_tool_registry())


def _wrap_orchestrator_write_lock_retry(
    handler: Callable[..., Any],
    tool_name: str,
) -> Callable[..., Any]:
    """Apply handoff whole-call lock retry under the orchestrator allowlist.

    Reuses ``wrap_mcp_write_with_lock_retry`` (no second retry implementation).
    Threads ``db_path_resolver`` from the runtime config that opened the DB
    (never ambient env guessing). When ``tool_name`` is listed in
    :data:`LOCK_RETRY_WRITE_OPERATIONS`, only the named top-level ``operation``
    values are retried; every other operation executes once (fail closed on
    missing/malformed operation). Tools absent from that map are fully
    retryable under tool-name membership alone.
    """
    # Lazy import: match other handoff symbols in this module and keep module
    # load independent of write_retry availability for non-MCP call paths.
    from workbay_handoff_mcp.write_retry import (  # noqa: PLC0415
        wrap_mcp_write_with_lock_retry,
    )

    retry_wrapped = wrap_mcp_write_with_lock_retry(
        handler,
        tool=tool_name,
        db_path_resolver=lambda: get_runtime_config().db_path,
    )
    allowed_ops = LOCK_RETRY_WRITE_OPERATIONS.get(tool_name)
    if allowed_ops is None:
        return retry_wrapped

    import inspect  # noqa: PLC0415

    signature = inspect.signature(handler)

    @wraps(handler)
    def _operation_gated(*args: Any, **kwargs: Any) -> Any:
        op: Any = kwargs.get("operation", _LOCK_RETRY_OP_MISSING)
        if op is _LOCK_RETRY_OP_MISSING:
            try:
                bound = signature.bind_partial(*args, **kwargs)
                op = bound.arguments.get("operation", _LOCK_RETRY_OP_MISSING)
            except TypeError:
                op = _LOCK_RETRY_OP_MISSING
        if not (isinstance(op, str) and op in allowed_ops):
            # Fail closed: missing / non-string / non-allowlisted operation runs once.
            return handler(*args, **kwargs)
        return retry_wrapped(*args, **kwargs)

    _operation_gated.__signature__ = signature  # type: ignore[attr-defined]
    return _operation_gated


_LOCK_RETRY_OP_MISSING = object()


def _build_mcp_from_registry(entries: list[ToolEntry]) -> FastMCP:
    mcp = FastMCP(
        f"{BRAND_NAME} Orchestrator MCP",
        instructions=(
            f"You are connected to the {BRAND_NAME} Orchestrator MCP server. "
            "Use these tools for daemon lifecycle, lane management, worker control, "
            "turn metrics, plan cursors, and backend dispatch."
        ),
    )
    _apply_tool_descriptions()
    for entry in entries:
        base_doc = entry.description
        if entry.deprecated_since is not None:
            entry.handler.__doc__ = f"[DEPRECATED since {entry.deprecated_since}] {base_doc}"
        else:
            entry.handler.__doc__ = base_doc
        # Whole-call write-lock retry ([RES-01], [RES-02]): only allowlisted
        # tools with verified whole-call idempotency. A busy_timeout miss from
        # a live peer is retried with jittered backoff; exhaustion returns
        # typed db_busy naming the registry holder (write_retry.py).
        tool: Callable[..., Any] = entry.handler
        if entry.name in LOCK_RETRY_WRITE_TOOLS:
            tool = _wrap_orchestrator_write_lock_retry(entry.handler, entry.name)
        mcp.add_tool(tool)
    return mcp


_ORCHESTRATOR_PROJECT_NAME = "mcp-workbay-orchestrator"


def _own_declared_fastmcp_requirement() -> str | None:
    """Read this package's own declared ``fastmcp`` pin from installed metadata.

    CL0816-MCPSPEC-R3REV-claude-03: the shared ``mcp_protocol`` facet only
    ever reads handoff's declared pin (``declared_fastmcp``); orchestrator's
    (and canvas's) own pin was never read, so a per-package pin drift went
    undetected. Best-effort: any failure yields ``None`` and the caller skips
    the disagreement check rather than raising.
    """
    import importlib.metadata  # noqa: PLC0415

    from workbay_handoff_mcp._declared_fastmcp import (  # noqa: PLC0415
        fastmcp_requirement_from_deps,
    )

    try:
        reqs = importlib.metadata.requires(_ORCHESTRATOR_PROJECT_NAME)
    except Exception:  # noqa: BLE001 — best-effort, never raises
        return None
    return fastmcp_requirement_from_deps(reqs)


def _fastmcp_specifiers_agree(declared: str, own: str) -> bool:
    """Compare two PEP 508 fastmcp requirement strings by specifier set.

    ``importlib.metadata.requires`` normalizes clause order (e.g.
    ``fastmcp>=3.4,<4`` reads back as ``fastmcp<4,>=3.4``); a literal string
    compare would false-positive on that normalization alone.
    """
    try:
        from packaging.requirements import Requirement  # noqa: PLC0415

        return Requirement(declared).specifier == Requirement(own).specifier
    except Exception:  # noqa: BLE001 — fall back to literal comparison
        return declared == own


def run_doctor(config: RuntimeConfig) -> dict[str, Any]:
    configure_runtime(config)
    mcp = build_orchestrator_mcp(config)
    if hasattr(mcp, "_tool_manager") and hasattr(mcp._tool_manager, "_tools"):
        tool_names = sorted(mcp._tool_manager._tools.keys())
    else:
        tool_names = sorted(t.name for t in asyncio.run(mcp.list_tools()))
    from workbay_handoff_mcp.shared_primitives import check_mcp_protocol  # noqa: PLC0415

    mcp_protocol = check_mcp_protocol()
    declared_fastmcp = mcp_protocol.get("declared_fastmcp") if isinstance(mcp_protocol, dict) else None
    if declared_fastmcp:
        own_declared = _own_declared_fastmcp_requirement()
        if own_declared is not None and not _fastmcp_specifiers_agree(declared_fastmcp, own_declared):
            mcp_protocol = dict(mcp_protocol)
            mcp_protocol["ok"] = False
            disagreement = (
                f"{_ORCHESTRATOR_PROJECT_NAME}'s own declared fastmcp pin "
                f"({own_declared!r}) disagrees with {declared_fastmcp!r}"
            )
            existing_note = mcp_protocol.get("note")
            mcp_protocol["note"] = f"{existing_note}; {disagreement}" if existing_note else disagreement

    return {
        "ok": True,
        "server": "mcp-workbay-orchestrator",
        "tool_count": len(tool_names),
        "tools": tool_names,
        "mcp_protocol": mcp_protocol,
    }


def _json_safe(value: Any) -> Any:
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    if hasattr(value, "model_dump"):
        return _json_safe(value.model_dump(mode="json", exclude_none=True))
    return str(value)


def _serialize_tool_snapshot(tool: Any, *, deprecated_since: str | None = None) -> dict[str, Any]:
    raw_tool = tool.to_mcp_tool() if hasattr(tool, "to_mcp_tool") else tool
    if hasattr(raw_tool, "model_dump"):
        snapshot = _json_safe(raw_tool.model_dump(mode="json", exclude_none=True))
    else:
        snapshot = {
            "name": getattr(tool, "name"),
            "description": getattr(tool, "description", None),
            "inputSchema": _json_safe(getattr(tool, "parameters", None)),
        }
    if deprecated_since is not None:
        snapshot["deprecated_since"] = deprecated_since
    return snapshot


def run_tools_snapshot(
    config: RuntimeConfig,
    *,
    phase: str = "current",
    output_path: Path | None = None,
) -> dict[str, Any]:
    """Capture the served tool registry, including metadata for deprecated entries."""
    configure_runtime(config)
    registry = _snapshot_registry(phase)
    mcp = _build_mcp_from_registry(registry)
    tools = asyncio.run(mcp.list_tools())
    deprecated_map = {entry.name: entry.deprecated_since for entry in registry if entry.deprecated_since is not None}
    tool_snapshots = [
        _serialize_tool_snapshot(tool, deprecated_since=deprecated_map.get(tool.name))
        for tool in sorted(tools, key=lambda item: item.name)
    ]
    tools_list_payload = {"tools": tool_snapshots}
    tools_list_json = json.dumps(tools_list_payload, sort_keys=True, separators=(",", ":"))
    estimated_tokens, estimation_method = _estimate_token_count(tools_list_json)
    snapshot = {
        "ok": True,
        "server": "mcp-workbay-orchestrator",
        "phase": phase,
        "tool_count": len(tool_snapshots),
        "tools": tool_snapshots,
        "tool_names": [tool["name"] for tool in tool_snapshots],
        "tools_list_bytes": len(tools_list_json),
        "estimated_tools_list_tokens": estimated_tokens,
        "token_estimation_method": estimation_method,
    }
    if output_path is not None:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(snapshot, sort_keys=True, indent=2) + "\n")
        snapshot["output_path"] = str(output_path)
    return snapshot
