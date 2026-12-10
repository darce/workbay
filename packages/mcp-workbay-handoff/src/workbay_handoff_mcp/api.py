from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import inspect
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FuturesTimeoutError
from contextlib import closing
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path
from subprocess import TimeoutExpired as SubprocessTimeoutExpired
from typing import Annotated, Any, Callable, Literal, cast

import anyio
import anyio.to_thread
from fastmcp import FastMCP
from fastmcp.client import Client, PythonStdioTransport
from fastmcp.tools import FunctionTool, ToolResult
from mcp.types import TextContent
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PrivateAttr,
    StrictStr,
    TypeAdapter,
    model_validator,
)
from workbay_protocol import BRAND_NAME, StructuredSummary, resolve_env_alias
from workbay_protocol.reasoning_effort import WORKER_REASONING_EFFORT_CHOICES as WORKER_REASONING_EFFORT_CHOICES
from workbay_protocol.tool_serving_index import HANDOFF_TOOL_NAMES

from . import compaction as _compaction_module
from . import continuation as _continuation_module
from . import core
from . import read_budget as read_budget_module
from .agent_errors import capture_write_rejection, record_agent_error
from .api_contract_shared import (
    ActorParam,
    DecisionChangedFilesParam,
    TaskRefParam,
    WriteActorInput,
)
from .api_contract_shared import (
    dump_actor as _dump_actor,
)
from .compaction import (
    COMPACTION_HARNESS_CHOICES,
    COMPACTION_HARNESS_INPUT_CHOICES,
    CompactionHarness,
    CompactionHarnessInput,
    render_cold_start_compaction,
)
from .config import RuntimeConfig, _resolve_primary_worktree_root
from .core import PromptMetrics, ResolvedWriteContext, TokenUsage
from .decision_influences import ensure_decision_influences_schema
from .embeddings import retrieval as _retrieval_module
from .enums import WorkerEventName
from .lanes_recording import is_reclaim_candidate_decision_id
from .orientation_reads import orientation_read_boundary, record_orientation_read_once
from .read_budget import (
    DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES,
    STRUCTURED_CARRIER_TEXT_STUB,
    VALID_POLICIES,
    InvalidWriteProjectionError,
    UnknownBudgetPolicyError,
    WriteBudgetTooSmallError,
    WriteReceiptExceedsBudgetError,
    default_write_budget_bytes,
    requested_write_receipt_bytes,
    validate_write_shape_inputs,
)
from .review_findings import (
    batch_record_review_findings,
    list_review_findings,
    merge_review_findings,
    record_review_finding,
    repair_review_finding_provenance,
    resolve_review_findings,
)
from .review_findings import (
    integrate_review_findings as _core_integrate_review_findings,
)
from .review_findings_api import (
    ReviewFindingBatchItemInput,
    ReviewFindingDetailsInput,
    ReviewFindingsBatchRecordOp,
    ReviewFindingsListOp,
    ReviewFindingsMergeOp,
    ReviewFindingsParam,
    ReviewFindingsRecordOp,
    ReviewFindingsRepairProvenanceOp,
    ReviewFindingsResolveOp,
    ReviewFindingsUpdateOp,
)
from .review_findings_api import (
    review_findings as _review_findings_api,
)
from .review_findings_queries import cap_review_findings_response
from .review_findings_queries import complete_review_run as _core_complete_review_run
from .review_findings_support import _canonical_task_ref_from_handoff
from .review_findings_updates import _attach_opportunistic_integrate_signal
from .runtime import configure_runtime as _configure_runtime
from .runtime import get_runtime_config, reset_runtime_config
from .shared_primitives import (
    DEFAULT_HANDOFF_LIMITS,
    HANDOFF_ACTIVE_STATUSES,
    LIVE_ACTIVE_STATUSES,
    WORKBAY_HANDOFF_ACTIVE_TASK_ENV,
    _envelope,
    _resolve_task_ref,
    _resolve_workspace_handoff_row,
    _summarize_test_result,
    check_mcp_protocol,
)
from .shared_schema import (
    _REVIEW_FINDINGS_FINDING_ID_INDEX,
    DispatchAttemptReason,
    SchemaVersionMismatchError,
    _get_db_connection,
    _review_findings_finding_id_index_in_stat1,
    _review_findings_finding_id_index_present,
    assert_boot_schema_compatible,
    bounded_resolve_active_task_ref,
    connect_handoff_db,
    review_history_unavailable,
)
from .shared_tool_adapters import _unknown_argument_envelope
from .shared_write_context import (
    BranchMismatchError,
    WriteActor,
    _resolve_write_actor,
    collect_target_context_warnings,
)
from .slice_decision import (
    compose_slice_complete_decision_id,
    is_prefixed_slice_complete_decision,
)
from .slice_decision import (
    validate_decision_id as _validate_decision_id_helper,
)
from .state_init import init_state as _init_state
from .terminal_telemetry import list_terminal_guard_events, record_terminal_guard_event, replay_terminal_guard_spool
from .tool_roster import (
    BootRoster,
    record_boot_roster,
    resolve_handoff_boot_roster,
)
from .write_retry import LOCK_RETRY_WRITE_TOOLS, wrap_mcp_write_with_lock_retry

_log = logging.getLogger(__name__)

_core_record_agent_error = record_agent_error
_core_record_decision = core.record_decision
build_write_actor = core.build_write_actor
_core_update_next_actions = core.update_next_actions
_core_record_test_result = core.record_test_result
_core_report_blocker = core.report_blocker
_core_update_review_finding = core.update_review_finding
_core_repair_review_finding_provenance = repair_review_finding_provenance
_core_record_review_run = core.record_review_run
list_review_runs = core.list_review_runs
get_review_coverage = core.get_review_coverage
handoff_close_check = core.handoff_close_check
working_tree_integrity_check = core.working_tree_integrity_check
post_merge_integrity_check = core.post_merge_integrity_check
export_handoff_state = core.export_handoff_state
import_handoff_state = core.import_handoff_state
archive_task_state = core.archive_task_state
tasks_gc = core.tasks_gc
reap_tasks = core.reap_tasks
reap_stale_plan_cursors = core.reap_stale_plan_cursors
archives_retention_gc = core.archives_retention_gc
classify_live_tasks = core.classify_live_tasks
get_archived_task = core.get_archived_task
switch_task = core.switch_task
_core_update_task_status = core.update_task_status
_core_set_handoff_state = core.set_handoff_state


def _implicit_active_task_pin_error(
    *,
    task_ref: str | None,
    tool: str,
) -> dict | None:
    """Return a typed error envelope when an implicit active-task pin is invalid."""
    pinned = os.environ.get(WORKBAY_HANDOFF_ACTIVE_TASK_ENV, "").strip()
    if task_ref is not None or not pinned:
        return None
    try:
        with _get_db_connection() as conn:
            _resolve_workspace_handoff_row(conn, honor_active_task_pin=True)
    except ValueError as exc:
        return core._envelope(
            ok=False,
            tool=tool,
            data={"error": str(exc)},
        )
    return None


@functools.wraps(core.get_handoff_state)
def get_handoff_state(*args: Any, **kwargs: Any) -> dict:
    """Read handoff state after validating an implicit active-task pin."""
    bound = inspect.signature(core.get_handoff_state).bind_partial(*args, **kwargs)
    pin_error = _implicit_active_task_pin_error(
        task_ref=bound.arguments.get("task_ref"),
        tool="get_handoff_state",
    )
    if pin_error is not None:
        return pin_error
    return core.get_handoff_state(*args, **kwargs)


list_next_actions = core.list_next_actions
record_file_touch = core.record_file_touch
get_touched_files = core.get_touched_files

record_artifact = core.record_artifact
search_artifacts = core.search_artifacts
get_artifact = core.get_artifact
purge_artifacts = core.purge_artifacts
search_handoff = core.search_handoff


@functools.wraps(core.load_session)
def load_session(*args: Any, **kwargs: Any) -> dict:
    """Load compound state; direct calls conservatively measure and cap both carriers."""
    bound = inspect.signature(core.load_session).bind_partial(*args, **kwargs)
    pin_error = _implicit_active_task_pin_error(
        task_ref=bound.arguments.get("task_ref"),
        tool="load_session",
    )
    if pin_error is not None:
        return pin_error
    return core.load_session(*args, **kwargs)


# The carrier is internal transport plumbing, never a client input. Keep the
# published signature (and the core docstring copied by wraps) byte-identical.
load_session.__signature__ = inspect.signature(core.load_session).replace(  # type: ignore[attr-defined]
    parameters=[p for p in inspect.signature(core.load_session).parameters.values() if p.name != "_content_carrier"]
)
load_session.__doc__ = (
    f"{core.load_session.__doc__}\n\n"
    "Direct non-MCP calls conservatively measure the dual (text plus structured) carrier; "
    "the response cap also applies to that larger carrier."
)


_core_close_slice = core.close_slice
audit_decision_ids = core.audit_decision_ids


def configure_runtime(config: RuntimeConfig) -> RuntimeConfig:
    """Configure the API runtime without materializing state on disk."""
    return _configure_runtime(config)


def init_state(
    config: RuntimeConfig,
    *,
    check: bool = False,
    force_reuse_state: bool = False,
    expected_remote_url: str | None = None,
) -> dict[str, Any]:
    """Initialize handoff state and upgrade archive guards when reusing a database."""
    result = _init_state(
        config, check=check, force_reuse_state=force_reuse_state, expected_remote_url=expected_remote_url
    )
    if not check and not result["db_created"]:
        with _get_db_connection(begin_immediate=True, existing_only=True) as conn:
            ensure_decision_influences_schema(conn)
    return result


TOOL_DESCRIPTIONS: dict[str, str] = {
    "set_handoff_state": "Update the active task state (objective, focus, status). Optimistic revision guard.",
    "get_handoff_state": "Read task handoff summary (blockers, actions, findings). Pass sections='decisions_recent,findings_open' to select specific sections; active and limits are always included. Pass sections='identity' for an identity-only response (active + limits, no data sections). The identity payload also carries the canonical compaction advisory at data.compaction_advisory (with a mirrored data.compaction_recommended boolean flag); read advisory state from this surface, because token/char totals recomputed locally drift from the server thresholds. data.compaction_advisory.contract_source publishes the resolved contract path and thresholds, the package-reference contract metadata when available, and a drift flag; data.compaction_advisory.recommended_action names the explicit record action (e.g. 'compaction(operation=record)') when recommended=true. Pass detail='summary' to truncate long rationale and verification fields. For exact-read on the decision ledger, sections must include decisions_recent and pass any of decision_fields (allowlist projection), decision_branch, decision_commit_sha, decision_lane_id, or decision_id_prefix (literal-prefix; LIKE wildcards are escaped) to filter decisions_recent without raw SQL. Pass read_profile='identity'|'hot_summary'|'review_packet'|'open_items'|'full_debug' for a named intent shape that expands to the existing sections/detail/top_n_* knobs; explicit lower-level args still override the profile, and the response reports the applied shape under data.read_shape. Pass response_budget_bytes plus budget_policy='warn'|'auto_summary'|'fail' to opt into server-side budget planning: 'auto_summary' (default when a budget is supplied) lowers limits/detail and omits optional sections before heavy fetches; 'fail' rejects with a structured retry_with hint when the requested shape would exceed the budget; 'warn' preserves the requested shape and only attaches budget metadata. Budget metadata is returned at data.read_budget. Pass include_write_schemas=True to opt into the limits.write.tools write-contract registry (~13KB); default False keeps scalar write limits but omits the tools map so identity/hot_summary reads stay small ([T23]). Bare calls with neither read_profile nor response_budget_bytes nor an explicit sections= selection apply the server default budget (DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES, currently 16000, aligned with the client hook hard-truncate via CANONICAL_RESPONSE_BUDGET_BYTES) with budget_policy=auto_summary ([DATA-14]); explicit caller args (including sections=) always win.",
    "record_event": "Record a decision, verification result, blocker, or error through one typed event surface. Set event.event_kind to 'decision', 'test_result', 'blocker', or 'error' (error_class + summary) to select the required fields.",
    "next_actions": "List or mutate next-action items through one typed domain surface. Set action.operation to 'list', 'add', 'update', 'complete', or 'skip'.",
    "review_findings": "Record, batch record, update, resolve, repair provenance, merge, integrate, disposition, reanchor, or list review findings through one typed domain surface. Set review.operation to 'record', 'batch_record', 'update', 'resolve', 'repair_provenance', 'merge', 'integrate', 'disposition', 'reanchor', or 'list'. The 'resolve' operation is the commit-backed reconciliation path that classifies open findings against the current workspace commit, marks eligible findings fixed, and reports pending-uncommitted outcomes without dummy writes. The 'repair_provenance' operation is the bounded admin path for fixing a finding row whose source branch/commit_sha was attributed to the wrong commit (e.g. the reviewer's workspace HEAD instead of the actual buggy code's commit) — see ReviewFindingsRepairProvenanceOp. The 'merge' operation (coordinator-centric) re-records findings from one or more source task_refs under a target coordinator task_ref with merged_from provenance. By default retire_sources=true retires merged source rows to status='superseded' in the same transaction while preserving audit content; retire_sources=false keeps legacy additive source rows — see ReviewFindingsMergeOp. The 'disposition' operation is the admin path for terminal status on findings whose task_ref has no live handoff row or is already status=done (orphan/stale refs); optional disposition_evidence is folded into resolution_notes (implementation note) — see ReviewFindingsDispositionOp. The 'reanchor' operation is the open-preserving file_path rewrite (status stays open) for remappable rename-map findings — see ReviewFindingsReanchorOp.",
    "review_runs": "Record, list, or summarize review-run coverage through one typed domain surface. Set review.operation to 'record', 'complete', 'list', or 'coverage'.",
    "terminal_guard_telemetry": "Record, list, or replay durable terminal-guard telemetry through one typed domain surface. Set telemetry.operation to 'record', 'list', or 'replay'. Record writes a bounded redacted command preview plus repo-instance identity; list returns persisted rows with optional task/decision/harness filters; replay ingests fallback JSONL rows into the durable ledger with event-key dedupe.",
    "integrity_check": "Run a working-tree, post-merge, or close-readiness integrity check through one typed surface. Set kind to 'working_tree' (compares dirty paths to .task-state/dirty-allowlist), 'post_merge' (diffs working tree against merged_sha), or 'close' (full close-readiness gate: blockers, pending actions, findings, optional fresh-test gate).",
    "audit_decision_ids": "Audit the task's decision IDs (newest first, limit up to 500) for grammar conformance. Each row is classified canonical (<author_tag>_<decision_kind>_<work_ref>_<slug>), legacy_slice (grandfathered slice_complete_*), malformed_slice, or freeform. include_categories selects which categories appear in the per-row violations list (default malformed_slice and freeform).",
    "validate": "Side-effect-free preflight router for the handoff write surfaces. Set payload.kind='decision_id' to preflight a decision identifier (returns category plus error/suggested fields using the same slice-complete validator as mutation writes); set payload.kind='write' to preflight an MCP write payload against the registry's required fields and field grammars (returns ok, errors[], variant_selected). No DB writes occur.",
    "render_handoff": (
        "Render the handoff surface files through one compound tool. "
        "Set kind='current_task' to produce the machine-readable CURRENT_TASK.json "
        "snapshot for the active task; set kind='dashboard' to produce DASHBOARD.txt — "
        "the human-scoped observatory view with Needs Attention summary, All Tasks table, "
        "cross-task open findings, and optional extension sections (e.g. Lane Health from "
        "workbay-orchestrator-mcp). Set kind='resource_history', 'resource_status', "
        "'task_history', or 'task_status' with owner_repository for bounded lifecycle reads. "
        "History uses after_id/limit; resource queries accept resource_kind/identity. "
        "Task queries require task_ref and optionally lane_id. Lifecycle query kinds do not write view files."
    ),
    "export_handoff_state": "Export the task handoff state to a portable JSON snapshot.",
    "import_handoff_state": "Import a previously exported handoff state snapshot into the local database.",
    "archive": (
        "Archive lifecycle surface. Set operation='archive' to snapshot a completed task into "
        "archive storage; operation='gc' to bulk-archive status=done internal-* "
        "rows whose parent task is already archived (dry-run by default; pass apply=True to "
        "mutate); operation='reap' to classify live rows into closeable/active/ambiguous and "
        "optionally close+archive closeable rows (dry-run by default); operation='reap_scratch' to "
        "close+archive reviewer-scratch handoff rows with no open findings (includes status=done); "
        "operation='reap_done' to archive status=done non-scratch rows with no open findings and a "
        "merged (or integration-target) branch (dry-run by default); "
        "operation='retention' to "
        "dry-run/prune stale task_archives rows older than older_than_days (default 90); "
        "operation='get' to read an archived row by task_ref (set include_snapshot=False to omit "
        "the parsed snapshot)."
    ),
    "get_verified_tests": "List verified test rows from the handoff ledger with optional task, lane, branch, commit, pass/fail, trace, and changed-file correlation filters.",
    "touched_files": "Record or list task-scoped file-touch rows through one typed surface. Set operation to 'record' (returns the new touch row envelope) or 'list' (returns task-scoped touches with deterministic newest-first ordering and a bounded limit). For 'record', change_kind is one of edit (modified content / git M), add (new file / git A), or delete (removed / git D) — use 'edit' for any in-place modification.",
    "compaction": "Persist, dereference, or fetch the newest session compaction row through one typed surface. Set operation to 'record' (returns the new compaction_id), 'get' (returns a CompactionRecord: the parsed StructuredSummary plus tokens_saved_estimate), 'get_latest' (returns the newest CompactionRecord or None), 'disable' / 'enable' (toggle the compaction advisory and Stop-hook prompt at runtime, for the task when task_ref is given and the workspace otherwise; returns a status receipt), or 'status' (reports the current toggle).",
    "retrieve_memory": (
        "Retrieve advisory cosine-ranked handoff concepts using one text, finding_id, or task_ref compaction anchor. "
        "Scope prior searches across tasks, excluding the anchor task when supplied. Scope task searches the "
        "selected or active task. Scope related tries that task first, then a linked task if it has no scorable "
        "candidates. Read status before interpreting results. Mode packet also selects diverse snippets within "
        "budget_chars and returns relevant_lines."
    ),
    "semantic_reinjection_packet": (
        "Use retrieve_memory(mode='packet', scope='related', task_ref=...) for persisted compaction anchors. "
        "This legacy tool also accepts anchor_texts and semantic_content_budget_chars and returns relevant_lines "
        "with status, skip_reason, and the full semantic_reinjection payload."
    ),
    "find_related_prior_work": (
        "Use retrieve_memory(mode='hits', scope='prior') for new calls. "
        "Find advisory cosine neighbors of one raw phrase or one finding_id. "
        "Exactly one of text or finding_id is required. "
        "task_ref excludes the current task so results are prior work, not siblings. "
        "Do not use this for IDs or tokens — use search_handoff. "
        "Do not invent FTS synonyms first. finding_id mode uses the stored embedding; "
        "text mode needs a configured provider and returns status='provider_unavailable' "
        "without one, so read status: an empty results list alone does not mean nothing similar. "
        "Results are advisory only: they never gate, filter, auto-close, or auto-link."
    ),
    "reconcile_reviewer_scratch_findings_gc": (
        "Bulk-retire open reviewer-scratch findings by deriving coordinators from %-REV-% "
        "task_refs and looping reconcile_review_findings per coordinator. Dry-run by default; "
        "pass apply=True to retire eligible rows. "
        'Use review_findings(review={"operation": "gc_scratch"}).'
    ),
    "collect_stale_nonscratch_open_findings": (
        "Report open findings on non-scratch task_refs with no live handoff row or with "
        "status=done. Use before admin disposition or reap_done sweeps to surface orphan/stale "
        "refs that need triage. "
        'Use review_findings(review={"operation": "gc_stale"}).'
    ),
    "load_session": "Load session context: get_handoff_state + review_findings(list open) + touched_files in one call. Pass sections to shape the nested state payload, detail to shape both state and findings, and top_n_touched_files (default 20, max 200) to bound the additive touched_files list. The compaction advisory mirrored from get_handoff_state is exposed at data.compaction_advisory and data.compaction_recommended for cold-start consumers. Pass include_context_refresh=True to attach an opt-in same-session refresh packet for the latest compaction; pass last_injected_compaction_id to dedupe a packet the caller already injected. Auto-attaches the newest continuation packet at data.continuation when present (compact: packet_id, saved_at, lane_id, sections); pass last_injected_continuation_id to dedupe (matching id -> {packet_id, deduped:true} only). Continuation is a session add-on: budget/zero-omit records it under data.read_shape.session.omitted_sections. Pass read_profile to apply a named shape across the compound payload (open_findings, touched_files, state); pass open_findings_limit=0 or top_n_touched_files=0 to omit the additive section entirely (the response records the omission under data.read_shape.session.omitted_sections). Pass response_budget_bytes plus budget_policy='warn'|'auto_summary'|'fail' to opt into compound-payload budget planning: 'auto_summary' (default when a budget is supplied) reduces the nested state shape first and then trims add-ons; 'fail' rejects with a structured retry_with hint before fetching; 'warn' preserves the shape and only attaches budget metadata. Compound budget metadata is returned at data.read_budget. Pass include_write_schemas=True to opt into the nested state's limits.write.tools registry (~13KB); default False omits the tools map on the compound payload ([T23]). Bare calls with neither read_profile nor response_budget_bytes nor an explicit sections= selection apply the server default budget (DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES, currently 16000, aligned with the client hook hard-truncate via CANONICAL_RESPONSE_BUDGET_BYTES) with budget_policy=auto_summary ([DATA-14]); explicit caller args (including sections=) always win.",
    "close_slice": "Record a slice-complete decision and always regenerate DASHBOARD.txt; CURRENT_TASK.json is regenerated only when current_task_auto_regen is enabled (otherwise refresh it on demand with render_handoff(kind='current_task')). Non-done tasks stay in_progress; an existing done status is preserved (status_preserved: done). Idempotent revision conflicts auto-retry up to 3 times (revision_retries). Requires expected_revision when the target task is currently active. Pass changed_files to persist structured review scope on the nested decision write. Pass slice_number to bind the completion to a plan checklist slice structurally (independent of the decision slug).",
    "artifacts": "Record, search, get, or purge artifact sources through one typed domain surface. Set artifact.operation to 'record', 'search', 'get', or 'purge'.",
    "continuation": (
        "Save or load a typed cross-session continuation packet for a task (and optional lane). "
        "Set operation to 'save' to upsert schema'd sections (done_do_not_redo, next_actions, "
        "verified_anchors, gotchas; at least one required) with supersedes-lineage, or 'load' to "
        "fetch the newest packet for the task/lane key or a specific packet by id. Absent load "
        "returns ok with packet=null. Packets reuse the artifacts sidecar (source_kind=continuation). "
        "Saves accept optional typed pointers (compaction_id, doc_refs, finding_refs, remote_handles, "
        "canon_release) and report data.budget_check: transport_bytes is the dual-carrier MCP size the "
        "packet adds to a bare load_session, compared with the bare-call budget minus its envelope reserve, "
        "with a loud warnings entry when load_session may or will omit it. "
        "Set operation to 'prepare' for a deterministic local-only draft derived from the task's handoff rows "
        "(pending next actions, agent decisions, newest test runs, open blockers and findings, latest compaction; "
        "no embeddings, no network), stored as a bounded continuation_prepared artifact (newest 10 per "
        "task/lane) and returned with a content-digest prepared_id. Pass that prepared_id to 'save' to merge "
        "the draft: caller-supplied sections and pointer keys win key by key. Successful saves add "
        "data.console_receipt: continuation_id, compaction_id, active_remote_handles, budget_bytes_used, prepared_id and a one-line summary."
    ),
    "search_handoff": "Search decisions, findings, blockers, actions, and verified tests by keyword with BM25 ranking. The default scope='task' filters to an explicit task_ref or the implicitly resolved active task; pass scope='all' to opt out and search across all task refs. If implicit active-task resolution is ambiguous, search degrades to scope='all' and reports scope_degraded_reason. Every successful payload reports scope_applied and scoped_task_ref so an empty result reveals where the tool searched. Pass detail='summary' to truncate snippets and fields='record_type,snippet' to project per-result fields. Pass decision_fields=['decision','branch','commit_sha','lane_id',...] to merge decision-table columns onto decision rows for discovery use cases (allowlist; non-decision rows unchanged). Pass include_system=True to include decision rows with decision_origin='system' (default False filters them out in FTS before LIMIT; NULL origins remain searchable). Pass use_taxonomy_expansion=True to query approved synonyms and return taxonomy_rev_id for the resolved task. On zero hits, pass the original phrase to find_related_prior_work.",
    "list_tool_domains": "List this server's declarative tool domains without parameter schemas.",
    "activate_tool_domain": (
        "Persist domain activation onto the live task for the next server boot. "
        "This does not change the in-session tool roster."
    ),
    "list_handoff_rows": (
        "Enumerate live handoff_state rows. Returns task_ref, status, target_branch, "
        "target_worktree_path, task_plan_path, updated_at, and revision per row. "
        "Pass status_filter=['in_progress','review','blocked'] (LIVE_ACTIVE_STATUSES) to "
        "exclude status=done rows. Replaces the previous 'sqlite3 .task-state/handoff.db' "
        "fallback for tooling that needs to enumerate rows. Archived rows live in "
        "task_archives and are excluded; use archive(payload={'operation': 'get', 'task_ref': ...}) for those."
    ),
}

DECISION_ID_DESCRIPTION = (
    "Stable decision identifier to persist in the ledger. For slice-complete writes use the canonical form "
    "<author_tag>_slice_complete_<work_ref>_<slug>, for example "
    "codex_slice_complete_plan0005_render_budget_benchmark."
)

SLICE_COMPLETE_DECISION_ID_DESCRIPTION = (
    "Stable slice-complete decision identifier. Must use the canonical form "
    "<author_tag>_slice_complete_<work_ref>_<slug>, for example "
    "codex_slice_complete_plan0005_render_budget_benchmark."
)


def _resolve_close_slice_decision(
    *,
    decision: str | None,
    author_tag: str | None,
    work_ref: str | None,
    slug: str | None,
) -> tuple[str | None, str | None]:
    semantic_parts = {
        "author_tag": author_tag,
        "work_ref": work_ref,
        "slug": slug,
    }
    provided_parts = {name: value for name, value in semantic_parts.items() if value is not None}
    if decision is None:
        if not provided_parts:
            return None, "decision is required unless author_tag, work_ref, and slug are all supplied."
        missing = [name for name, value in semantic_parts.items() if value is None]
        if missing:
            return None, f"Missing semantic slice id parts: {', '.join(missing)}."
        composed = compose_slice_complete_decision_id(
            author_tag=str(author_tag),
            work_ref=str(work_ref),
            slug=str(slug),
        )
        if not is_prefixed_slice_complete_decision(composed):
            return None, (
                "Semantic slice id parts compose an invalid decision id. "
                "Expected <author_tag>_slice_complete_<work_ref>_<slug>."
            )
        return composed, None

    if provided_parts:
        missing = [name for name, value in semantic_parts.items() if value is None]
        if missing:
            return None, (
                "When supplying semantic slice id parts with decision, all of author_tag, work_ref, and slug "
                "must be provided."
            )
        composed = compose_slice_complete_decision_id(
            author_tag=str(author_tag),
            work_ref=str(work_ref),
            slug=str(slug),
        )
        if decision != composed:
            return None, (
                f"decision conflicts with semantic slice id parts. Pass only decision, or make it match {composed}."
            )
    return decision, None


def _build_doctor_cli_env(module_file: str | Path, env: dict[str, str] | None = None) -> dict[str, str]:
    cli_env = dict(os.environ if env is None else env)
    pythonpath_parts: list[str] = []

    resolved_module_file = Path(module_file).resolve()
    for ancestor in resolved_module_file.parents:
        packages_dir = ancestor / "packages"
        handoff_src = packages_dir / "mcp-workbay-handoff" / "src"
        if not handoff_src.is_dir():
            continue
        pythonpath_parts.append(str(handoff_src))
        bridge_src = packages_dir / "workbay-codex-bridge" / "src"
        if bridge_src.is_dir():
            pythonpath_parts.append(str(bridge_src))
        break

    existing_pythonpath = cli_env.get("PYTHONPATH")
    if existing_pythonpath:
        pythonpath_parts.append(existing_pythonpath)

    if pythonpath_parts:
        cli_env["PYTHONPATH"] = os.pathsep.join(pythonpath_parts)
    else:
        cli_env.pop("PYTHONPATH", None)

    return cli_env


DecisionInfluencesParam = Annotated[
    Sequence[Mapping[str, Any]] | None,
    Field(
        description=(
            "Optional influence links with influence_kind, source_ref, and optional reversed and score. "
            "Kinds are canon, semantic_embedding, canon_lint, review_gate, operator, and bug_evidence."
        ),
    ),
]


def _reject_boolean_parent(value: object) -> object:
    if isinstance(value, bool):
        raise ValueError("supersedes_decision_id must be an integer")
    return value


SupersedesDecisionParam = Annotated[
    int | None,
    BeforeValidator(_reject_boolean_parent),
    Field(description="ID of the prior decision this reverses."),
]


class RecordDecisionEvent(BaseModel):
    event_kind: Literal["decision"]
    event_id: Annotated[
        str | None,
        Field(description="Optional projection event id. Duplicate event ids are accepted as idempotent no-ops."),
    ] = None
    session: Annotated[str, Field(description="Session identifier for the decision write.")]
    decision: Annotated[str, Field(description=DECISION_ID_DESCRIPTION)]
    rationale: Annotated[
        str | None,
        Field(
            description=(
                "Optional markdown rationale. Soft limit: 1,500 chars; hard limit: 3,000 chars "
                "(enforced by hook before call reaches server). For slice_complete_* decisions "
                "use close_slice, which enforces required sections."
            )
        ),
    ] = None
    actor: ActorParam = None
    task_ref: TaskRefParam = None
    input_tokens: Annotated[int | None, Field(description="Optional prompt token count for this slice.")] = None
    output_tokens: Annotated[int | None, Field(description="Optional completion token count for this slice.")] = None
    total_tokens: Annotated[int | None, Field(description="Optional total token count for this slice.")] = None
    changed_files: DecisionChangedFilesParam = None
    supersedes_decision_id: SupersedesDecisionParam = None
    reversal_cause: Annotated[str | None, Field(description="Cause of the reversal, such as 'canon:DATA-14'.")] = None
    influences: DecisionInfluencesParam = None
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
    detail: Annotated[
        str | None,
        Field(description="Optional write-receipt detail. identity keeps committed ids only."),
    ] = None
    echo_detail: Annotated[
        str | None,
        Field(description="Deprecated alias for detail. identity keeps committed ids only."),
    ] = None


class RecordTestResultEvent(BaseModel):
    event_kind: Literal["test_result"]
    event_id: Annotated[
        str | None,
        Field(description="Optional projection event id. Duplicate event ids are accepted as idempotent no-ops."),
    ] = None
    session: Annotated[str, Field(description="Session identifier for the verification run.")]
    command: Annotated[str, Field(description="Verification command that was executed.")]
    passed: Annotated[bool, Field(description="Whether the verification command passed.")]
    result: Annotated[
        str | None,
        Field(description="Optional stdout or summarized verification evidence for the command."),
    ] = None
    traces: Annotated[
        list[str] | None,
        Field(description="Optional raw verification trace payloads to archive alongside the summarized result."),
    ] = None
    exit_code: Annotated[int | None, Field(description="Optional process exit code for the command.")] = None
    actor: ActorParam = None
    task_ref: TaskRefParam = None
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
    detail: Annotated[
        str | None,
        Field(description="Optional write-receipt detail. identity keeps committed ids only."),
    ] = None
    echo_detail: Annotated[
        str | None,
        Field(description="Deprecated alias for detail. identity keeps committed ids only."),
    ] = None


class RecordErrorEvent(BaseModel):
    event_kind: Literal["error"]
    error_class: Annotated[
        str,
        Field(
            description=(
                "Error class for downstream harvest clustering, e.g. install_drift, "
                "mcp_write_rejected, mcp_unreachable, cli_failure, env_misconfig, other. "
                "Lowercase snake_case; append-only taxonomy."
            )
        ),
    ]
    summary: Annotated[
        str,
        Field(description="One-line redacted error summary (truncated to 256 chars)."),
    ]
    detail: Annotated[
        str | None,
        Field(description="Optional redacted traceback/output detail (truncated to 4 KiB)."),
    ] = None
    tool_name: Annotated[
        str | None,
        Field(description="Optional harness tool that surfaced the error, e.g. Bash."),
    ] = None
    command_preview: Annotated[
        str | None,
        Field(description="Optional redacted single-line command preview (256 chars)."),
    ] = None
    package_name: Annotated[
        str | None,
        Field(description="Optional workbay package implicated in the error."),
    ] = None
    package_version: Annotated[
        str | None,
        Field(description="Optional installed version of the implicated package."),
    ] = None
    # Accepted for record_event envelope uniformity (every variant takes
    # actor) but not persisted: agent_errors has no actor columns
    # (internal review finding REV-A-003).
    actor: ActorParam = None
    task_ref: TaskRefParam = None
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


class ReportBlockerEvent(BaseModel):
    event_kind: Literal["blocker"]
    operation: Annotated[
        Literal["add", "resolve", "reopen"],
        Field(description="Blocker mutation to perform."),
    ]
    description: Annotated[
        str | None,
        Field(description="Blocker description. Required when adding a new blocker."),
    ] = None
    blocker_id: Annotated[
        int | None,
        Field(description="Existing blocker id. Required for resolve and reopen."),
    ] = None
    actor: ActorParam = None
    task_ref: TaskRefParam = None
    lane_id: Annotated[
        str | None,
        Field(description="Lane attributed to a newly added blocker."),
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


RecordEventParam = Annotated[
    RecordDecisionEvent | RecordTestResultEvent | RecordErrorEvent | ReportBlockerEvent,
    Field(discriminator="event_kind"),
]

_RECORD_EVENT_ADAPTER: TypeAdapter[
    RecordDecisionEvent | RecordTestResultEvent | RecordErrorEvent | ReportBlockerEvent
] = TypeAdapter(RecordEventParam)


class DecisionIdValidate(BaseModel):
    kind: Literal["decision_id"]
    decision: Annotated[
        str,
        Field(description="Decision identifier to preflight without writing any ledger rows."),
    ]
    decision_kind: Annotated[
        str | None,
        Field(description="Optional decision kind to require, for example 'slice_complete'."),
    ] = None


class WriteValidate(BaseModel):
    kind: Literal["write"]
    tool_name: Annotated[
        str,
        Field(description="Name of the MCP write tool whose registry row should validate the payload."),
    ]
    payload: Annotated[
        dict,
        Field(description="Payload to preflight against the write-contract registry. No DB writes occur."),
    ]


ValidateParam = Annotated[
    DecisionIdValidate | WriteValidate,
    Field(discriminator="kind"),
]

_VALIDATE_ADAPTER: TypeAdapter[DecisionIdValidate | WriteValidate] = TypeAdapter(ValidateParam)


class ReviewRunsRecordOp(BaseModel):
    operation: Literal["record"]
    review_run_id: Annotated[str, Field(description="Globally unique review run identifier.")]
    session: Annotated[str, Field(description="Session identifier for the review run.")]
    subject_path: Annotated[str, Field(description="Workspace-relative path reviewed in this run.")]
    subject_kind: Annotated[
        Literal["task_plan", "epic", "branch", "adr", "roadmap", "other"],
        Field(description="Kind of artifact reviewed in this run."),
    ] = "task_plan"
    review_mode: Annotated[
        Literal["branch", "release_audit", "planning"],
        Field(description="Review mode label, for example planning or branch."),
    ] = "planning"
    verdict: Annotated[
        Literal["pass", "pass_with_findings", "fail", "conditional_pass"] | None,
        Field(description="Optional review verdict to store with the run."),
    ] = None
    verdict_decision: Annotated[
        str | None,
        Field(description="Optional decision id or summary that explains the verdict."),
    ] = None
    task_ref: TaskRefParam = None
    actor: ActorParam = None
    cycle_n: Annotated[int | None, Field(ge=1, description="One-based review round.")] = None
    parent_run_id: str | None = None
    judge_pin_json: str | None = None
    subject_sha: Annotated[
        str | None,
        Field(
            description="File SHA256 or existing branch commit identity; a caller hash alone is not review provenance."
        ),
    ] = None
    source_ref: Annotated[
        str | None, Field(description="Pin code source and require an authoritative pending planning-file freeze.")
    ] = None
    max_review_rounds: Annotated[
        int,
        Field(
            description=(
                "Optional tighter bound on verdict-bearing rows per task, "
                "subject, and review mode. Values above the module default "
                "are clamped; a caller can only tighten the bound."
            ),
        ),
    ] = 5


class ReviewRunsCompleteOp(BaseModel):
    operation: Literal["complete"]
    review_run_id: str
    session: str
    expected_subject_sha256: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
    verdict: Literal["pass", "pass_with_findings", "fail", "conditional_pass"]
    verdict_decision: str | None = None
    actor: ActorParam = None
    max_review_rounds: int = 5


class ReviewRunsListOp(BaseModel):
    operation: Literal["list"]
    task_ref: TaskRefParam = None
    subject_path: Annotated[str | None, Field(description="Optional reviewed artifact path filter.")] = None
    limit: Annotated[int, Field(description="Maximum number of review runs to return.")] = 20
    offset: Annotated[int, Field(description="Pagination offset.")] = 0
    review_mode: Annotated[
        Literal["branch", "release_audit", "planning"] | None,
        Field(description="Optional review-mode filter."),
    ] = None
    verdict: Annotated[
        Literal["pass", "pass_with_findings", "fail", "conditional_pass"] | None,
        Field(description="Optional verdict filter."),
    ] = None


class ReviewRunsCoverageOp(BaseModel):
    operation: Literal["coverage"]
    task_ref: TaskRefParam = None
    subject_path: Annotated[str | None, Field(description="Optional reviewed artifact path scope.")] = None


ReviewRunsParam = Annotated[
    ReviewRunsRecordOp | ReviewRunsCompleteOp | ReviewRunsListOp | ReviewRunsCoverageOp,
    Field(discriminator="operation"),
]

_REVIEW_RUNS_ADAPTER: TypeAdapter[
    ReviewRunsRecordOp | ReviewRunsCompleteOp | ReviewRunsListOp | ReviewRunsCoverageOp
] = TypeAdapter(ReviewRunsParam)


class TerminalGuardTelemetryRecordOp(BaseModel):
    operation: Literal["record"]
    task_ref: TaskRefParam = None
    worktree_path: Annotated[
        str | None,
        Field(description="Optional worktree path associated with the telemetry event."),
    ] = None
    harness: Annotated[str, Field(description="Harness that emitted the terminal-guard decision.")]
    tool_name: Annotated[str, Field(description="Tool name that triggered the terminal-guard decision.")]
    decision: Annotated[
        Literal["ask", "block"],
        Field(description="Non-pass terminal-guard decision that was emitted."),
    ]
    trigger: Annotated[
        str | None,
        Field(description="Optional policy trigger category for the decision."),
    ] = None
    native_tool_hint: Annotated[
        str | None,
        Field(description="Optional native-tool replacement hint shown by the guard."),
    ] = None
    command_preview: Annotated[
        str,
        Field(description="Bounded preview of the blocked or ask-worthy terminal command."),
    ]
    policy_version: Annotated[str, Field(description="Policy version identifier that produced this decision.")]
    policy_source: Annotated[str, Field(description="Policy source path or identifier.")]
    fallback_source: Annotated[
        str | None,
        Field(description="Optional fallback spool source when a replayed row originated outside the DB."),
    ] = None
    created_at: Annotated[
        str | None,
        Field(description="Optional UTC timestamp for the telemetry row. Defaults to the DB clock when omitted."),
    ] = None


class TerminalGuardTelemetryListOp(BaseModel):
    operation: Literal["list"]
    task_ref: TaskRefParam = None
    decision: Annotated[
        Literal["ask", "block"] | None,
        Field(description="Optional decision filter."),
    ] = None
    harness: Annotated[
        str | None,
        Field(description="Optional harness filter."),
    ] = None
    tool_name: Annotated[
        str | None,
        Field(description="Optional tool-name filter."),
    ] = None
    limit: Annotated[int, Field(description="Maximum number of telemetry rows to return.")] = 20
    offset: Annotated[int, Field(description="Pagination offset.")] = 0


class TerminalGuardTelemetryReplayOp(BaseModel):
    operation: Literal["replay"]
    spool_path: Annotated[
        str | None,
        Field(description="Optional fallback JSONL spool path. Defaults to .task-state/terminal_guard.jsonl."),
    ] = None


TerminalGuardTelemetryParam = Annotated[
    TerminalGuardTelemetryRecordOp | TerminalGuardTelemetryListOp | TerminalGuardTelemetryReplayOp,
    Field(discriminator="operation"),
]

_TERMINAL_GUARD_TELEMETRY_ADAPTER: TypeAdapter[
    TerminalGuardTelemetryRecordOp | TerminalGuardTelemetryListOp | TerminalGuardTelemetryReplayOp
] = TypeAdapter(TerminalGuardTelemetryParam)


class NextActionsAddOp(BaseModel):
    operation: Literal["add"]
    action: Annotated[str, Field(description="Action text to add.")]
    priority: Annotated[
        int | None,
        Field(description="Optional priority value. Lower numbers sort first; defaults to 100 on add."),
    ] = None
    actor: ActorParam = None
    task_ref: TaskRefParam = None


class NextActionsUpdateOp(BaseModel):
    operation: Literal["update"]
    action_id: Annotated[int, Field(description="Existing action id to update.")]
    action: Annotated[str | None, Field(description="Optional replacement action text.")] = None
    priority: Annotated[int | None, Field(description="Optional replacement priority value.")] = None
    status: Annotated[
        Literal["pending", "done", "skipped"] | None,
        Field(description="Optional explicit status override. Only used for update operations."),
    ] = None
    actor: ActorParam = None
    task_ref: TaskRefParam = None


class NextActionsCompleteOp(BaseModel):
    operation: Literal["complete"]
    action_id: Annotated[int, Field(description="Existing action id to mark complete.")]
    actor: ActorParam = None
    task_ref: TaskRefParam = None


class NextActionsSkipOp(BaseModel):
    operation: Literal["skip"]
    action_id: Annotated[int, Field(description="Existing action id to skip.")]
    actor: ActorParam = None
    task_ref: TaskRefParam = None


class NextActionsListOp(BaseModel):
    operation: Literal["list"]
    task_ref: TaskRefParam = None
    lane_id: Annotated[str | None, Field(description="Optional lane filter.")] = None
    status: Annotated[
        Literal["all", "pending", "done", "skipped"],
        Field(description="Action status filter."),
    ] = "all"
    limit: Annotated[int, Field(description="Maximum number of actions to return.")] = 100
    offset: Annotated[int, Field(description="Pagination offset.")] = 0


NextActionsParam = Annotated[
    NextActionsAddOp | NextActionsUpdateOp | NextActionsCompleteOp | NextActionsSkipOp | NextActionsListOp,
    Field(discriminator="operation"),
]

_NEXT_ACTIONS_ADAPTER: TypeAdapter[
    NextActionsAddOp | NextActionsUpdateOp | NextActionsCompleteOp | NextActionsSkipOp | NextActionsListOp
] = TypeAdapter(NextActionsParam)


class ArtifactsRecordOp(BaseModel):
    operation: Literal["record"]
    source_kind: Annotated[str, Field(description="Artifact source kind.")]
    source_label: Annotated[str, Field(description="Artifact source label.")]
    content: Annotated[str, Field(description="Artifact content to index.")]
    task_ref: TaskRefParam = None
    lane_id: Annotated[str | None, Field(description="Optional lane scope.")] = None
    app_root: Annotated[str | None, Field(description="Optional application root scope.")] = None
    content_type: Annotated[str, Field(description="Artifact content type.")] = "text/plain"
    summary: Annotated[str | None, Field(description="Optional artifact summary.")] = None
    metadata: Annotated[dict[str, Any] | None, Field(description="Optional structured metadata.")] = None


class ArtifactsSearchOp(BaseModel):
    operation: Literal["search"]
    queries: Annotated[
        list[str] | None,
        Field(
            description=(
                "Optional search queries. Omit or pass empty to list sources. Words within one query are ANDed; "
                "misses are typed via empty_reason: no_match, no_query, corpus_empty, scope_excluded_all, "
                "or query_over_constrained."
            )
        ),
    ] = None
    task_ref: TaskRefParam = None
    lane_id: Annotated[str | None, Field(description="Optional lane scope.")] = None
    app_root: Annotated[str | None, Field(description="Optional application root scope.")] = None
    source_kind: Annotated[str | None, Field(description="Optional source-kind filter.")] = None
    content_type: Annotated[str | None, Field(description="Optional content-type filter.")] = None
    limit: Annotated[int, Field(description="Maximum number of hits or sources to return.")] = 10
    offset: Annotated[int, Field(description="Pagination offset.")] = 0
    detail: Annotated[Literal["full", "summary"], Field(description="Detail level for returned rows.")] = "full"
    fields: Annotated[str | None, Field(description="Optional comma-separated field projection.")] = None


class ArtifactsGetOp(BaseModel):
    operation: Literal["get"]
    source_id: Annotated[int | None, Field(description="Optional numeric source id lookup.")] = None
    task_ref: TaskRefParam = None
    source_label: Annotated[str | None, Field(description="Optional source label lookup within a task.")] = None
    include_terms: Annotated[bool, Field(description="Whether to include distinctive terms.")] = False
    top_n_terms: Annotated[int, Field(description="Maximum number of distinctive terms to return.")] = 10
    detail: Annotated[Literal["full", "summary"], Field(description="Detail level for the returned source.")] = "full"
    fields: Annotated[str | None, Field(description="Optional comma-separated field projection.")] = None


class ArtifactsPurgeOp(BaseModel):
    operation: Literal["purge"]
    task_ref: TaskRefParam = None
    lane_id: Annotated[str | None, Field(description="Optional lane scope.")] = None
    app_root: Annotated[str | None, Field(description="Optional application root scope.")] = None
    older_than_days: Annotated[int | None, Field(description="Optional age cutoff in days.")] = None


ArtifactsParam = Annotated[
    ArtifactsRecordOp | ArtifactsSearchOp | ArtifactsGetOp | ArtifactsPurgeOp,
    Field(discriminator="operation"),
]

_ARTIFACTS_ADAPTER: TypeAdapter[ArtifactsRecordOp | ArtifactsSearchOp | ArtifactsGetOp | ArtifactsPurgeOp] = (
    TypeAdapter(ArtifactsParam)
)


class CompactionRecordOp(BaseModel):
    operation: Literal["record"]
    transcript_path: Annotated[str, Field(description="Path to the transcript file to compact.")]
    task_ref: Annotated[str, Field(description="Task reference whose session is being compacted.")]
    harness: Annotated[
        CompactionHarnessInput,
        Field(
            description=(
                "Harness label that produced the session. Accepts the canonical labels in "
                "COMPACTION_HARNESS_CHOICES plus the 'cursor' alias, which is normalized to "
                "'vscode' by compaction.compact_session before storage."
            )
        ),
    ]
    session_id: Annotated[str, Field(description="Harness session identifier for the compacted transcript.")]
    use_taxonomy_expansion: Annotated[
        bool, Field(description="Use approved task synonyms to include related decisions and record the taxonomy revision.")
    ] = False


class CompactionGetOp(BaseModel):
    operation: Literal["get"]
    compaction_id: Annotated[str, Field(description="Stable compaction identifier to dereference.")]


class CompactionGetLatestOp(BaseModel):
    operation: Literal["get_latest"]
    task_ref: TaskRefParam = None


class CompactionDisableOp(BaseModel):
    """Persist a disable row in ``compaction_settings``.

    When ``task_ref`` is supplied, the disable is task-scoped and only
    silences the compaction advisory and Stop-hook prompt for that task.
    When omitted, the workspace-default row is upserted and silences every
    task that has no explicit task-scoped row.
    """

    operation: Literal["disable"]
    task_ref: TaskRefParam = None
    actor: ActorParam = None


class CompactionEnableOp(BaseModel):
    """Re-enable the compaction advisory and Stop-hook prompt for a scope."""

    operation: Literal["enable"]
    task_ref: TaskRefParam = None
    actor: ActorParam = None


class CompactionStatusOp(BaseModel):
    """Report the resolved disable state plus row provenance."""

    operation: Literal["status"]
    task_ref: TaskRefParam = None


CompactionParam = Annotated[
    CompactionRecordOp
    | CompactionGetOp
    | CompactionGetLatestOp
    | CompactionDisableOp
    | CompactionEnableOp
    | CompactionStatusOp,
    Field(discriminator="operation"),
]

_COMPACTION_ADAPTER: TypeAdapter[
    CompactionRecordOp
    | CompactionGetOp
    | CompactionGetLatestOp
    | CompactionDisableOp
    | CompactionEnableOp
    | CompactionStatusOp
] = TypeAdapter(CompactionParam)


_NonBlankStrictStr = Annotated[StrictStr, Field(min_length=1, pattern=r"\S")]


class ContinuationPointers(BaseModel):
    """Optional typed references carried by a continuation packet ([DATA-14]).

    Every key is optional; unknown keys and wrong types are rejected ([API-04]).
    The field types document the schema; validation and normalization have one
    authority, ``continuation._normalize_pointers``, run before field checks so
    the MCP model, both CLIs and direct callers accept and reject the same
    inputs ([ARCH-13]).
    """

    model_config = ConfigDict(extra="forbid")

    @model_validator(mode="before")
    @classmethod
    def _normalize(cls, value: object) -> object:
        normalized = _continuation_module._normalize_pointers(value)
        if normalized is None:
            return {}
        if "error" in normalized:
            raise ValueError(str(normalized["error"]))  # noqa: TRY004 - surfaced as ValidationError
        return normalized

    compaction_id: Annotated[
        _NonBlankStrictStr | None,
        Field(description="Compaction id the packet continues from (compaction(operation=record))."),
    ] = None
    doc_refs: Annotated[
        list[_NonBlankStrictStr] | None,
        Field(description="Repo-relative doc paths or doc#anchor references."),
    ] = None
    finding_refs: Annotated[
        list[_NonBlankStrictStr] | None,
        Field(description="Review finding ids the next agent should consult."),
    ] = None
    remote_handles: Annotated[
        list[_NonBlankStrictStr] | None,
        Field(description="Remote handles (issues, PRs, remote sessions) relevant to the resume."),
    ] = None
    canon_release: Annotated[
        _NonBlankStrictStr | dict[str, Any] | None,
        Field(description="Heuristics canon release tag, or an object describing the pinned release."),
    ] = None


class ContinuationSaveOp(BaseModel):
    operation: Literal["save"]
    task_ref: TaskRefParam = None
    lane_id: Annotated[
        str | None,
        Field(description="Optional lane scope. Packets are upserted per (task_ref, lane_id)."),
    ] = None
    done_do_not_redo: Annotated[
        str | None,
        Field(description="Markdown: completed work the next agent must not re-do."),
    ] = None
    next_actions: Annotated[
        str | None,
        Field(description="Markdown: ordered next actions for the cold-start agent."),
    ] = None
    verified_anchors: Annotated[
        str | None,
        Field(description="Markdown: verified paths, commands, or evidence anchors."),
    ] = None
    gotchas: Annotated[
        str | None,
        Field(description="Markdown: traps, non-obvious constraints, and coordination notes."),
    ] = None
    pointers: Annotated[
        ContinuationPointers | None,
        Field(
            description=(
                "Optional typed pointers (compaction_id, doc_refs, finding_refs, remote_handles, "
                "canon_release) persisted in the packet body and returned on load and load_session."
            )
        ),
    ] = None
    prepared_id: Annotated[
        str | None,
        Field(
            description=(
                "Optional id returned by operation='prepare' for the same task_ref/lane_id. The stored draft is "
                "merged key by key before validation: caller-supplied sections and pointer keys win, all other "
                "keys come from the draft. Unknown or pruned ids refuse with code prepared_not_found."
            )
        ),
    ] = None


class ContinuationPrepareOp(BaseModel):
    operation: Literal["prepare"]
    task_ref: TaskRefParam = None
    lane_id: Annotated[
        str | None,
        Field(description="Optional lane scope; the draft reads the lane's rows plus task-wide rows."),
    ] = None


class ContinuationLoadOp(BaseModel):
    operation: Literal["load"]
    task_ref: TaskRefParam = None
    lane_id: Annotated[
        str | None,
        Field(description="Optional lane scope for newest-packet lookup."),
    ] = None
    packet_id: Annotated[
        str | None,
        Field(description="Optional exact packet id. When set, loads that packet or reports a not_found outcome."),
    ] = None


ContinuationParam = Annotated[
    ContinuationSaveOp | ContinuationLoadOp | ContinuationPrepareOp,
    Field(discriminator="operation"),
]

_CONTINUATION_ADAPTER: TypeAdapter[ContinuationSaveOp | ContinuationLoadOp | ContinuationPrepareOp] = TypeAdapter(
    ContinuationParam
)


class TouchedFilesRecordOp(BaseModel):
    operation: Literal["record"]
    file_path: Annotated[str, Field(description="Monorepo-relative file path that was touched.")]
    change_kind: Annotated[
        Literal["edit", "add", "delete"],
        Field(
            description=(
                "Kind of change recorded for this file. One of: 'edit' = modified content "
                "(git 'M' / what you may call 'modified'); 'add' = new file (git 'A'); "
                "'delete' = removed file (git 'D'). Use 'edit' for any in-place modification — "
                "there is no separate 'modified' value."
            )
        ),
    ]
    session: Annotated[str | None, Field(description="Optional session id for the touch row.")] = None
    commit_sha: Annotated[str | None, Field(description="Optional override commit SHA for provenance.")] = None
    actor: ActorParam = None
    task_ref: TaskRefParam = None


class TouchedFilesListOp(BaseModel):
    operation: Literal["list"]
    task_ref: TaskRefParam = None
    limit: Annotated[int, Field(description="Maximum number of touched-file rows to return.")] = 20
    offset: Annotated[int, Field(description="Pagination offset for the touched-file list.")] = 0


TouchedFilesParam = Annotated[
    TouchedFilesRecordOp | TouchedFilesListOp,
    Field(discriminator="operation"),
]

_TOUCHED_FILES_ADAPTER: TypeAdapter[TouchedFilesRecordOp | TouchedFilesListOp] = TypeAdapter(TouchedFilesParam)


class IntegrityCheckWorkingTreeKind(BaseModel):
    kind: Literal["working_tree"]
    workspace_root: Annotated[
        str | None,
        Field(description="Optional workspace root override; defaults to runtime workspace."),
    ] = None
    expected_dirty: Annotated[
        list[str] | None,
        Field(description="Optional explicit allowlist of dirty paths; supplements .task-state/dirty-allowlist."),
    ] = None


class IntegrityCheckPostMergeKind(BaseModel):
    kind: Literal["post_merge"]
    merged_sha: Annotated[str, Field(description="Merge commit SHA to diff the working tree against.")]
    expected_changed_files: Annotated[
        list[str],
        Field(description="Paths permitted to differ from merged_sha after the fast-forward merge."),
    ] = []
    workspace_root: Annotated[
        str | None,
        Field(description="Optional workspace root override; defaults to runtime workspace."),
    ] = None


class IntegrityCheckCloseKind(BaseModel):
    kind: Literal["close"]
    lane_id: str | None = None
    lane_paths: list[str] | None = None
    task_ref: TaskRefParam = None
    allow_no_active_task: Annotated[
        bool,
        Field(description="Treat missing active task as a clean skip (ok=True, skipped=True)."),
    ] = False
    enforce: Annotated[
        bool,
        Field(description="Fail (ok=False) when any close-readiness sub-check fails."),
    ] = False
    require_fresh_tests: Annotated[
        bool,
        Field(description="Require a verified-test row at current_commit_sha for each touched file."),
    ] = False
    current_commit_sha: Annotated[
        str | None,
        Field(description="HEAD SHA used to gate fresh-test requirement and current-commit summary checks."),
    ] = None


IntegrityCheckParam = Annotated[
    IntegrityCheckWorkingTreeKind | IntegrityCheckPostMergeKind | IntegrityCheckCloseKind,
    Field(discriminator="kind"),
]

_INTEGRITY_CHECK_ADAPTER: TypeAdapter[
    IntegrityCheckWorkingTreeKind | IntegrityCheckPostMergeKind | IntegrityCheckCloseKind
] = TypeAdapter(IntegrityCheckParam)


class ArchiveOpArchive(BaseModel):
    operation: Literal["archive"]
    task_ref: TaskRefParam = None
    notes: Annotated[
        str | None,
        Field(description="Optional human-readable notes persisted on the archive row."),
    ] = None
    clear_active_if_matches: Annotated[
        bool,
        Field(description="Clear the active CURRENT_TASK pointer when it matches the archived task."),
    ] = True
    prune_working_rows: Annotated[
        bool,
        Field(
            description="Delete remaining working-row data for the archived task; requires allow_destructive_clear when non-empty."
        ),
    ] = False
    allow_destructive_clear: Annotated[
        bool,
        Field(
            description=(
                "With prune_working_rows, permit pruning non-empty working rows. "
                "On its own, replace the archive's previous decision history."
            )
        ),
    ] = False
    cascade_maint_review: Annotated[
        bool,
        Field(description="Also archive linked internal-* children of this task."),
    ] = False
    tombstone_findings: Annotated[
        bool,
        Field(
            description="Supersede open review findings for the archived task with resolution_notes='task_archived'."
        ),
    ] = True


class ArchiveOpGc(BaseModel):
    operation: Literal["gc"]
    apply: Annotated[
        bool,
        Field(description="Apply the cascade-archive (mutating). Default is dry-run."),
    ] = False


class ArchiveOpReap(BaseModel):
    operation: Literal["reap"]
    apply: Annotated[
        bool,
        Field(description="Close and archive closeable rows (mutating). Default is dry-run."),
    ] = False
    task_ref: Annotated[
        str | None,
        Field(description="Optional task_ref scope; when set only that row is classified/reaped."),
    ] = None


class ArchiveOpReapScratch(BaseModel):
    operation: Literal["reap_scratch"]
    apply: Annotated[
        bool,
        Field(description="Close and archive reviewer-scratch rows with no open findings. Default is dry-run."),
    ] = False


class ArchiveOpReapDone(BaseModel):
    operation: Literal["reap_done"]
    apply: Annotated[
        bool,
        Field(description="Archive done non-scratch rows with no open findings. Default is dry-run."),
    ] = False
    task_ref: Annotated[
        str | None,
        Field(
            description=(
                "Optional task_ref scope; when set classification skips other rows "
                "before bucketing so every reported bucket (closeable/active/ambiguous) "
                "and the reap set include only that row."
            ),
        ),
    ] = None


class ArchiveOpRetention(BaseModel):
    operation: Literal["retention"]
    apply: Annotated[
        bool,
        Field(description="Delete stale archive rows (mutating). Default is dry-run."),
    ] = False
    older_than_days: Annotated[
        int,
        Field(description="Age cutoff in days for task_archives rows.", ge=1),
    ] = 90


class ArchiveOpGet(BaseModel):
    operation: Literal["get"]
    task_ref: Annotated[str, Field(description="Archived task_ref to fetch.")]
    include_snapshot: Annotated[
        bool,
        Field(description="Include the parsed snapshot payload in the response."),
    ] = True


ArchiveParam = Annotated[
    ArchiveOpArchive
    | ArchiveOpGc
    | ArchiveOpReap
    | ArchiveOpReapScratch
    | ArchiveOpReapDone
    | ArchiveOpRetention
    | ArchiveOpGet,
    Field(discriminator="operation"),
]

_ARCHIVE_ADAPTER: TypeAdapter[
    ArchiveOpArchive
    | ArchiveOpGc
    | ArchiveOpReap
    | ArchiveOpReapScratch
    | ArchiveOpReapDone
    | ArchiveOpRetention
    | ArchiveOpGet
] = TypeAdapter(ArchiveParam)


def _validate_record_event(
    event: RecordEventParam,
) -> RecordDecisionEvent | RecordTestResultEvent | RecordErrorEvent | ReportBlockerEvent:
    return _RECORD_EVENT_ADAPTER.validate_python(event)


def _write_shape_refusal(tool: str, task_ref: str | None, exc: BaseException) -> dict:
    if isinstance(exc, UnknownBudgetPolicyError):
        return _envelope(
            ok=False,
            tool=tool,
            task_ref=task_ref,
            data={
                "error": (f"Unknown budget_policy {exc.policy!r}. Valid policies: {list(VALID_POLICIES)}."),
                "valid_policies": list(VALID_POLICIES),
            },
        )
    if isinstance(exc, InvalidWriteProjectionError):
        return _envelope(
            ok=False,
            tool=tool,
            task_ref=task_ref,
            data={"error": str(exc), "selector": exc.selector, "allowed": exc.allowed},
        )
    if isinstance(exc, WriteBudgetTooSmallError):
        return _envelope(
            ok=False,
            tool=tool,
            task_ref=task_ref,
            data={
                "error": str(exc),
                "requested_bytes": exc.requested,
                "minimum_bytes": exc.minimum,
            },
        )
    if isinstance(exc, WriteReceiptExceedsBudgetError):
        return _envelope(
            ok=False,
            tool=tool,
            task_ref=task_ref,
            data={
                "error": "write_receipt_exceeds_budget",
                "budget_policy": "fail",
                "requested_bytes": exc.budget,
                "projected_bytes": exc.projected,
                "retry_with": {"budget_policy": "auto_summary", "response_budget_bytes": exc.budget},
            },
        )
    return _envelope(ok=False, tool=tool, task_ref=task_ref, data={"error": str(exc)})


def _preflight_write_shape(
    *,
    tool: str,
    task_ref: str | None,
    detail: str | None,
    fields: str | None,
    response_budget_bytes: int | None,
    budget_policy: str | None,
) -> dict | None:
    try:
        validate_write_shape_inputs(
            detail=detail,
            fields=fields,
            budget_policy=budget_policy,
            response_budget_bytes=response_budget_bytes,
        )
    except (InvalidWriteProjectionError, UnknownBudgetPolicyError, WriteBudgetTooSmallError) as exc:
        return _write_shape_refusal(tool, task_ref, exc)
    return None


def _finish_write_echo(
    result: dict,
    *,
    detail: str | None,
    fields: str | None,
    response_budget_bytes: int | None,
    event_id: str | None,
) -> dict:
    if not isinstance(result, dict) or not result.get("ok"):
        return result
    try:
        return read_budget_module.shape_committed_write_envelope(
            result,
            detail=detail,
            fields=fields,
            response_budget_bytes=response_budget_bytes,
            event_id=event_id,
        )
    except Exception as exc:
        return read_budget_module.shaping_failure_envelope(result, exc, event_id=event_id)


_COMPACT_EMBEDDING_FAILURE = {
    "effect": "embed_concept_on_write",
    "error_class": "application",  # Longest possible error class for the budget floor.
    "detail": "embed_concept_on_write failed during record_decision",
}


def _with_decision_side_effect_failures(receipt: dict, failures: list[dict]) -> dict:
    warnings = list(dict.fromkeys([*(receipt.get("warnings") or []), *(failure["detail"] for failure in failures)]))
    return dict(receipt, warnings=warnings, data=dict(receipt["data"], side_effect_failures=failures, partial=True))


def _decision_diagnostics_receipt(receipt: dict, event_id: str | None) -> dict:
    identity = {key: receipt[key] for key in ("ok", "schema_version", "tool", "scope", "mutation", "task_ref")}
    data = {
        "idempotent": receipt["data"]["idempotent"],
        "detail": "identity",
        "truncation": {
            "truncated": True,
            "reason": "post_commit_diagnostics",
            "scoped_fetch": read_budget_module._default_scoped_fetch(receipt),
        },
    }
    if event_id is not None:
        data["event_id"] = event_id
    return dict(identity, data=data)


def _record_event_receipt_preview(
    event_payload: RecordTestResultEvent | RecordErrorEvent | ReportBlockerEvent,
    *,
    actor: WriteActor | None,
) -> dict:
    """Build a receipt-shaped projection from caller inputs without writing."""
    task_ref = event_payload.task_ref
    actor_values = actor or {}
    if isinstance(event_payload, RecordTestResultEvent):
        traces = event_payload.traces
        trace_count = len(traces) if traces is not None else (1 if event_payload.result else 0)
        test_row = {
            "id": 1,
            "task_ref": task_ref,
            "lane_id": actor_values.get("lane_id"),
            "command": event_payload.command,
            "passed": int(event_payload.passed),
            "exit_code": event_payload.exit_code,
            "result": _summarize_test_result(event_payload.result),
            "session": event_payload.session,
            "agent": actor_values.get("agent"),
            "branch": actor_values.get("branch"),
            "commit_sha": actor_values.get("commit_sha"),
            "verified_at": "2000-01-01 00:00:00",
            "trace_count": trace_count,
        }
        return _envelope(
            ok=True,
            tool="record_test_result",
            task_ref=task_ref,
            data={"test": test_row, "idempotent": False},
            mutation={"entity": "verified_test", "operation": "insert", "affected_ids": [1], "task_revision": 0},
        )

    if isinstance(event_payload, ReportBlockerEvent):
        blocker_row = {
            "id": 1,
            "task_ref": task_ref,
            "lane_id": event_payload.lane_id or actor_values.get("lane_id"),
            "description": event_payload.description,
            "status": "open",
            "agent": actor_values.get("agent"),
            "branch": actor_values.get("branch"),
            "commit_sha": actor_values.get("commit_sha"),
            "resolved_at": None,
            "created_at": "2000-01-01 00:00:00",
        }
        return _envelope(
            ok=True,
            tool="report_blocker",
            task_ref=task_ref,
            data={"operation": event_payload.operation, "blocker": blocker_row},
            mutation={
                "entity": "blocker",
                "operation": event_payload.operation,
                "affected_ids": [1],
                "task_revision": 0,
            },
        )

    error_row = {
        "id": 1,
        "repo_instance_id": "x" * 36,
        "task_ref": task_ref,
        "harness": "mcp",
        "error_class": event_payload.error_class,
        "summary": event_payload.summary[:256],
        "detail": event_payload.detail[:4096] if event_payload.detail is not None else None,
        "tool_name": event_payload.tool_name,
        "command_preview": event_payload.command_preview[:256] if event_payload.command_preview is not None else None,
        "package_name": event_payload.package_name,
        "package_version": event_payload.package_version,
        "workbay_release": None,
        "occurrence_count": 1,
        "created_at": "2000-01-01 00:00:00",
        "last_seen_at": "2000-01-01 00:00:00",
    }
    return _envelope(
        ok=True,
        tool="record_event",
        task_ref=task_ref,
        entity="agent_error",
        data={"agent_error": error_row},
    )


def _record_existing_blocker_receipt_preview(
    event_payload: ReportBlockerEvent,
    *,
    actor: WriteActor | None,
) -> dict | None:
    """Project the receipt returned by resolving or reopening an existing blocker."""
    if event_payload.operation not in {"resolve", "reopen"} or event_payload.blocker_id is None:
        return None

    with _get_db_connection() as conn:
        task_ref = _resolve_task_ref(conn, event_payload.task_ref)
        context = _resolve_write_actor(conn, actor, task_ref=task_ref)
        warnings = collect_target_context_warnings(conn, context, task_ref=task_ref)
        blocker = conn.execute(
            "SELECT * FROM blockers WHERE id = ? AND task_ref = ?",
            (event_payload.blocker_id, task_ref),
        ).fetchone()
        if blocker is None:
            return None

        blocker_row = dict(blocker)
        blocker_row.update(
            {
                "status": "resolved" if event_payload.operation == "resolve" else "open",
                "resolved_at": "2000-01-01 00:00:00" if event_payload.operation == "resolve" else None,
                "agent": context.agent,
                "branch": context.branch,
                "commit_sha": context.commit_sha,
                "lane_id": blocker_row["lane_id"] or context.lane_id,
            }
        )
        revision = conn.execute(
            "SELECT revision FROM handoff_state WHERE task_ref = ?",
            (task_ref,),
        ).fetchone()
        task_revision = int(revision["revision"]) if revision is not None else None

    return _envelope(
        ok=True,
        tool="report_blocker",
        task_ref=task_ref,
        data={"operation": event_payload.operation, "blocker": blocker_row},
        mutation={
            "entity": "blocker",
            "operation": event_payload.operation,
            "affected_ids": [event_payload.blocker_id],
            "task_revision": task_revision,
        },
        warnings=warnings or None,
    )


def _validate_validate(payload: ValidateParam) -> DecisionIdValidate | WriteValidate:
    return _VALIDATE_ADAPTER.validate_python(payload)


def _validate_review_runs(
    review: ReviewRunsParam,
) -> ReviewRunsRecordOp | ReviewRunsCompleteOp | ReviewRunsListOp | ReviewRunsCoverageOp:
    return _REVIEW_RUNS_ADAPTER.validate_python(review)


def _validate_terminal_guard_telemetry(
    telemetry: TerminalGuardTelemetryParam,
) -> TerminalGuardTelemetryRecordOp | TerminalGuardTelemetryListOp | TerminalGuardTelemetryReplayOp:
    return _TERMINAL_GUARD_TELEMETRY_ADAPTER.validate_python(telemetry)


def _validate_next_actions(
    action: NextActionsParam,
) -> NextActionsAddOp | NextActionsUpdateOp | NextActionsCompleteOp | NextActionsSkipOp | NextActionsListOp:
    return _NEXT_ACTIONS_ADAPTER.validate_python(action)


def _validate_artifacts(
    artifact: ArtifactsParam,
) -> ArtifactsRecordOp | ArtifactsSearchOp | ArtifactsGetOp | ArtifactsPurgeOp:
    return _ARTIFACTS_ADAPTER.validate_python(artifact)


def _validate_compaction(
    payload: CompactionParam,
) -> (
    CompactionRecordOp
    | CompactionGetOp
    | CompactionGetLatestOp
    | CompactionDisableOp
    | CompactionEnableOp
    | CompactionStatusOp
):
    return _COMPACTION_ADAPTER.validate_python(payload)


def _validate_continuation(
    payload: ContinuationParam,
) -> ContinuationSaveOp | ContinuationLoadOp | ContinuationPrepareOp:
    return _CONTINUATION_ADAPTER.validate_python(payload)


def _validate_touched_files(
    payload: TouchedFilesParam,
) -> TouchedFilesRecordOp | TouchedFilesListOp:
    return _TOUCHED_FILES_ADAPTER.validate_python(payload)


def _validate_integrity_check(
    payload: IntegrityCheckParam,
) -> IntegrityCheckWorkingTreeKind | IntegrityCheckPostMergeKind | IntegrityCheckCloseKind:
    return _INTEGRITY_CHECK_ADAPTER.validate_python(payload)


def _validate_archive(
    payload: ArchiveParam,
) -> (
    ArchiveOpArchive
    | ArchiveOpGc
    | ArchiveOpReap
    | ArchiveOpReapScratch
    | ArchiveOpReapDone
    | ArchiveOpRetention
    | ArchiveOpGet
):
    return _ARCHIVE_ADAPTER.validate_python(payload)


def set_handoff_state(
    task_ref: Annotated[
        str, Field(description="Task reference whose active handoff state should be created or updated.")
    ],
    objective: Annotated[
        str | None,
        Field(description="Task objective. Required only when creating a brand-new handoff state row."),
    ] = None,
    focus: Annotated[
        str | None,
        Field(description="Current working focus for the task. Omit to keep the existing focus."),
    ] = None,
    status: Annotated[
        str | None,
        Field(
            description=(
                "Active handoff status, typically in_progress, blocked, review, or done. "
                "On create, omit to default to in_progress. On update, omit to preserve the stored status."
            )
        ),
    ] = None,
    expected_revision: Annotated[
        int | None,
        Field(description="Optimistic concurrency guard. Required when updating an existing handoff row."),
    ] = None,
    actor: ActorParam = None,
    target_branch: Annotated[
        str | None,
        Field(description="Target git branch for this task. Preserved on update when omitted."),
    ] = None,
    target_worktree_path: Annotated[
        str | None,
        Field(
            description=(
                "Absolute filesystem path of the linked worktree where this task should be implemented. "
                "Used by `make context` and write-side guards to fail-fast when an agent runs from the wrong "
                "directory. Preserved on update when omitted."
            )
        ),
    ] = None,
    task_plan_path: Annotated[
        str | None,
        Field(
            description=(
                "Workspace-relative or absolute task-plan path for this task. "
                "Preserved on update when omitted; pass an empty string to clear it."
            )
        ),
    ] = None,
    event_id: Annotated[
        str | None,
        Field(description="Optional projection event id. Duplicate event ids are accepted as idempotent no-ops."),
    ] = None,
    status_only: Annotated[
        bool,
        Field(
            description=(
                "When True, only update the task status (active row or archived snapshot) without "
                "touching objective/focus or recording a slice decision. Routes through the "
                "three-path concurrency contract: active done elides expected_revision, "
                "active mid-lifecycle requires expected_revision, archived snapshot is revisionless."
            )
        ),
    ] = False,
    detail: Annotated[
        Literal["identity", "summary", "full"] | None,
        Field(description="Optional write-receipt detail. identity keeps committed ids only."),
    ] = None,
    fields: Annotated[
        str | None,
        Field(description="Optional comma-separated write-receipt projection."),
    ] = None,
    response_budget_bytes: Annotated[
        int | None,
        Field(description="Optional UTF-8 budget for the write receipt envelope."),
    ] = None,
    budget_policy: Annotated[
        str | None,
        Field(description="Optional budget policy: warn, auto_summary, or fail."),
    ] = None,
) -> dict:
    refusal = _preflight_write_shape(
        tool="set_handoff_state",
        task_ref=task_ref,
        detail=detail,
        fields=fields,
        response_budget_bytes=response_budget_bytes,
        budget_policy=budget_policy,
    )
    if refusal is not None:
        return refusal
    if status_only:
        result = _core_update_task_status(
            task_ref=task_ref,
            status=status,
            expected_revision=expected_revision,
            actor=_dump_actor(actor),
        )
    else:
        result = _core_set_handoff_state(
            task_ref=task_ref,
            objective=objective,
            focus=focus,
            status=status,
            expected_revision=expected_revision,
            actor=_dump_actor(actor),
            target_branch=target_branch,
            target_worktree_path=target_worktree_path,
            task_plan_path=task_plan_path,
            event_id=event_id,
            detail=detail,
            fields=fields,
            response_budget_bytes=response_budget_bytes,
            budget_policy=budget_policy,
        )
    if isinstance(result, dict) and result.get("ok"):
        _attach_opportunistic_integrate_signal(result, task_ref)
    return _finish_write_echo(
        result,
        detail=detail,
        fields=fields,
        response_budget_bytes=response_budget_bytes,
        event_id=event_id,
    )


def reconcile_reviewer_scratch_findings_gc(
    apply: Annotated[
        bool,
        Field(description="Retire eligible reviewer-scratch findings (mutating). Default is dry-run."),
    ] = False,
) -> dict:
    """Bulk-retire open reviewer-scratch findings by looping per-coordinator reconcile."""
    return core.reconcile_reviewer_scratch_findings_gc(apply=apply)


def collect_stale_nonscratch_open_findings(
    apply: Annotated[
        bool,
        Field(
            description="Supersede collected stale findings and skip stale pending next_actions. Default is dry-run."
        ),
    ] = False,
    batch_size: Annotated[
        int,
        Field(description="Maximum number of stale findings to collect/apply in one call.", ge=1),
    ] = 200,
) -> dict:
    """Report or supersede open findings on non-scratch refs with no live row or status=done."""
    return core.collect_stale_nonscratch_open_findings(apply=apply, batch_size=batch_size)


def integrate_review_findings(
    task_ref: Annotated[
        str | None,
        Field(description="Task reference whose resolved_on_branch findings should be promoted to integrated."),
    ] = None,
    integration_ref: Annotated[
        str,
        Field(description="Git ref representing the integration branch HEAD (default: 'main')."),
    ] = "main",
    actor: ActorParam = None,
) -> dict:
    """internal: lifecycle promotion entry point. Promotes every
    ``resolved_on_branch`` finding for the task whose anchor commit is reachable
    from ``integration_ref`` HEAD to ``status='integrated'``. Distinct from
    internal's ``reconcile_review_findings``."""
    return _core_integrate_review_findings(
        task_ref=task_ref,
        integration_ref=integration_ref,
        actor=_dump_actor(actor),
    )


def update_task_status(
    task_ref: Annotated[
        str,
        Field(description="Task reference whose status should be updated, whether active or archived."),
    ],
    status: Annotated[
        Literal["in_progress", "blocked", "review", "done"],
        Field(description="New task status to persist on the active row or archived snapshot."),
    ],
    expected_revision: Annotated[
        int | None,
        Field(description="Optimistic concurrency guard for active-task updates. Not used for archived-task updates."),
    ] = None,
    actor: ActorParam = None,
) -> dict:
    """Library-only alias. Not a served MCP tool.

    Delegates to the same producer as ``set_handoff_state(..., status_only=True)``.
    The envelope ``tool`` field is the served identity ``set_handoff_state``.
    """
    return _core_update_task_status(
        task_ref=task_ref,
        status=status,
        expected_revision=expected_revision,
        actor=_dump_actor(actor),
    )


def record_decision(
    session: Annotated[str, Field(description="Session identifier for the decision write.")],
    decision: Annotated[str, Field(description=DECISION_ID_DESCRIPTION)],
    rationale: Annotated[
        str | None,
        Field(description="Optional markdown rationale explaining the decision, verification, and open threads."),
    ] = None,
    actor: ActorParam = None,
    task_ref: TaskRefParam = None,
    event_id: Annotated[
        str | None,
        Field(description="Optional projection event id. Duplicate event ids are accepted as idempotent no-ops."),
    ] = None,
    input_tokens: Annotated[int | None, Field(description="Optional prompt token count for this slice.")] = None,
    output_tokens: Annotated[int | None, Field(description="Optional completion token count for this slice.")] = None,
    total_tokens: Annotated[int | None, Field(description="Optional total token count for this slice.")] = None,
    changed_files: DecisionChangedFilesParam = None,
    slice_number: Annotated[
        int | None,
        Field(
            description=(
                "Optional integer slice number from the plan heading "
                "### Checklist for Slice N. Stored on the decision row for plan-checklist sync."
            )
        ),
    ] = None,
    decision_origin: Annotated[
        Literal["agent", "system"] | None,
        Field(
            description=(
                "Optional origin stamp: 'agent' (default via trigger when omitted) or "
                "'system' for machine-written rows reaped by gc_system_decisions."
            )
        ),
    ] = None,
    refresh_rationale_on_conflict: Annotated[
        bool,
        Field(
            description=(
                "When True, a conflict on (task_ref, decision, session) refreshes the "
                "existing row's rationale and any supplied descriptive provenance "
                "(decision_origin); created_at stays frozen. Default False keeps "
                "append-only DO NOTHING idempotency."
            )
        ),
    ] = False,
    deadline: Annotated[float | None, Field(description="Optional absolute monotonic deadline for this write.")] = None,
    supersedes_decision_id: SupersedesDecisionParam = None,
    reversal_cause: Annotated[str | None, Field(description="Cause of the reversal, such as 'canon:DATA-14'.")] = None,
    influences: DecisionInfluencesParam = None,
) -> dict:
    return _core_record_decision(
        session=session,
        decision=decision,
        rationale=rationale,
        actor=_dump_actor(actor),
        task_ref=task_ref,
        event_id=event_id,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=total_tokens,
        changed_files=changed_files,
        slice_number=slice_number,
        decision_origin=decision_origin,
        refresh_rationale_on_conflict=refresh_rationale_on_conflict,
        supersedes_decision_id=supersedes_decision_id,
        reversal_cause=reversal_cause,
        influences=influences,
        **({"deadline": deadline} if deadline is not None else {}),
    )


def validate(
    payload: Annotated[
        ValidateParam,
        Field(description="Validation request. payload.kind selects the decision_id or write variant."),
    ],
) -> dict:
    """Side-effect-free preflight router.

    ``kind="decision_id"`` runs the decision-id grammar/category check
    used by the slice-complete write path. ``kind="write"`` runs the
    write-contract registry preflight (required fields, field grammars,
    variant selection). Both return the v2 envelope with the underlying
    helper's result exposed under ``data``.
    """

    op = _validate_validate(payload)
    if isinstance(op, DecisionIdValidate):
        result = _validate_decision_id_helper(decision=op.decision, decision_kind=op.decision_kind)
    else:
        from .write_contracts import validate_write as _validate_write_helper

        result = _validate_write_helper(op.tool_name, op.payload)
    return core._envelope(
        ok=bool(result.get("ok")),
        tool="validate",
        data=result,
    )


def validate_decision_id(
    decision: str,
    decision_kind: str | None = None,
) -> dict:
    """Backward-compatible alias dispatching through the consolidated ``validate`` tool."""

    return validate(cast(ValidateParam, {"kind": "decision_id", "decision": decision, "decision_kind": decision_kind}))


def validate_write(tool_name: str, payload: dict) -> dict:
    """Backward-compatible alias dispatching through the consolidated ``validate`` tool."""

    return validate(cast(ValidateParam, {"kind": "write", "tool_name": tool_name, "payload": payload}))


def record_event(
    event: Annotated[
        RecordEventParam,
        Field(
            description="Typed event payload. event_kind selects one of the decision, test_result, blocker, or error variants."
        ),
    ],
) -> dict:
    """Record a typed decision, test_result, blocker, or error event.

    The decision path does not accept ``slice_number``, ``decision_origin``, or
    ``refresh_rationale_on_conflict``; those parameters are ``record_decision``-only
    (PLAN0181-S2EVENTKW-01).
    """
    event_payload = _validate_record_event(event)
    if isinstance(event_payload, RecordErrorEvent):
        # Error-event ``detail`` is persisted error text, not a write-receipt
        # selector. Forward the accepted projection/budget fields separately.
        projection_detail = None
        projection_fields = event_payload.fields
        projection_budget = event_payload.response_budget_bytes
        projection_policy = event_payload.budget_policy
    else:
        projection_detail = getattr(event_payload, "detail", None)
        if projection_detail is None:
            projection_detail = getattr(event_payload, "echo_detail", None)
        projection_fields = getattr(event_payload, "fields", None)
        projection_budget = getattr(event_payload, "response_budget_bytes", None)
        projection_policy = getattr(event_payload, "budget_policy", None)
    refusal = _preflight_write_shape(
        tool="record_event",
        task_ref=event_payload.task_ref,
        detail=projection_detail,
        fields=projection_fields,
        response_budget_bytes=projection_budget,
        budget_policy=projection_policy,
    )
    if refusal is not None:
        return refusal
    resolved_actor = _dump_actor(event_payload.actor)
    event_id = getattr(event_payload, "event_id", None)
    budget = default_write_budget_bytes(projection_budget)
    checked_projection: dict[str, object] | None = None
    diagnostics_receipt: dict | None = None

    def project_decision_receipt(receipt: dict) -> dict[str, object]:
        # Include projection metadata and warnings in the exact transport size.
        return read_budget_module.shape_committed_write_envelope(
            receipt,
            detail=projection_detail,
            fields=projection_fields,
            response_budget_bytes=sys.maxsize,
            event_id=event_id,
        )

    def check_decision_receipt(receipt: dict) -> None:
        nonlocal checked_projection, diagnostics_receipt
        projection = project_decision_receipt(receipt)
        size = read_budget_module.mcp_transport_envelope_bytes(projection)
        if receipt["mutation"]["operation"] == "insert" and not is_reclaim_candidate_decision_id(
            receipt["data"]["decision"]["decision"]
        ):
            diagnostics_receipt = _decision_diagnostics_receipt(receipt, event_id)
            # Even a narrow requested projection must leave room for a receipt
            # that identifies the committed write and reports an embedding failure.
            with_failure = _with_decision_side_effect_failures(diagnostics_receipt, [_COMPACT_EMBEDDING_FAILURE])
            size = max(size, read_budget_module.mcp_transport_envelope_bytes(with_failure))
        if size > budget:
            raise WriteReceiptExceedsBudgetError(budget, size)
        checked_projection = deepcopy(projection)

    if projection_policy == "fail" and not isinstance(event_payload, RecordDecisionEvent):
        preview = None
        if isinstance(event_payload, ReportBlockerEvent):
            preview = _record_existing_blocker_receipt_preview(event_payload, actor=resolved_actor)
        if preview is None:
            preview = _record_event_receipt_preview(event_payload, actor=resolved_actor)
        if not preview.get("ok"):
            return preview
        projected_bytes = requested_write_receipt_bytes(
            preview,
            detail=projection_detail,
            fields=projection_fields,
            event_id=event_id,
        )
        if projected_bytes > budget:
            return _write_shape_refusal(
                "record_event",
                event_payload.task_ref,
                WriteReceiptExceedsBudgetError(budget, projected_bytes),
            )
    if isinstance(event_payload, RecordDecisionEvent):
        try:
            result = _core_record_decision(
                session=event_payload.session,
                decision=event_payload.decision,
                rationale=event_payload.rationale,
                actor=resolved_actor,
                task_ref=event_payload.task_ref,
                event_id=event_id,
                input_tokens=event_payload.input_tokens,
                output_tokens=event_payload.output_tokens,
                total_tokens=event_payload.total_tokens,
                changed_files=event_payload.changed_files,
                supersedes_decision_id=event_payload.supersedes_decision_id,
                reversal_cause=event_payload.reversal_cause,
                influences=event_payload.influences,
                **({"validate_receipt": check_decision_receipt} if projection_policy == "fail" else {}),
            )
        except WriteReceiptExceedsBudgetError as exc:
            return _write_shape_refusal("record_event", event_payload.task_ref, exc)
    elif isinstance(event_payload, RecordTestResultEvent):
        result = _core_record_test_result(
            session=event_payload.session,
            command=event_payload.command,
            passed=event_payload.passed,
            result=event_payload.result,
            traces=event_payload.traces,
            exit_code=event_payload.exit_code,
            actor=resolved_actor,
            task_ref=event_payload.task_ref,
            event_id=event_payload.event_id,
        )
    elif isinstance(event_payload, RecordErrorEvent):
        result = _core_record_agent_error(
            error_class=event_payload.error_class,
            summary=event_payload.summary,
            detail=event_payload.detail,
            tool_name=event_payload.tool_name,
            command_preview=event_payload.command_preview,
            package_name=event_payload.package_name,
            package_version=event_payload.package_version,
            task_ref=event_payload.task_ref,
        )
    else:
        result = _core_report_blocker(
            operation=event_payload.operation,
            description=event_payload.description,
            blocker_id=event_payload.blocker_id,
            actor=resolved_actor,
            task_ref=event_payload.task_ref,
            lane_id=event_payload.lane_id,
        )
    if isinstance(result, dict) and result.get("ok"):
        try:
            _attach_opportunistic_integrate_signal(result, event_payload.task_ref)
        except Exception:
            _log.warning("Failed to attach post-commit integration signal", exc_info=True)
    if checked_projection is not None:
        failures = result["data"].get("side_effect_failures") or []
        try:
            projected = project_decision_receipt(result)
            if failures:
                projected = _with_decision_side_effect_failures(projected, failures)
            if read_budget_module.mcp_transport_envelope_bytes(projected) <= budget:
                return projected
            if failures and diagnostics_receipt is not None:
                compact = _with_decision_side_effect_failures(diagnostics_receipt, failures)
                if read_budget_module.mcp_transport_envelope_bytes(compact) <= budget:
                    return compact
        except Exception:
            _log.warning("Failed to finalize committed decision receipt", exc_info=True)
        if failures and diagnostics_receipt is not None:
            short = [dict(failure, detail=_COMPACT_EMBEDDING_FAILURE["detail"]) for failure in failures]
            return _with_decision_side_effect_failures(diagnostics_receipt, short)
        return checked_projection
    return _finish_write_echo(
        result,
        detail=projection_detail,
        fields=projection_fields,
        response_budget_bytes=projection_budget,
        event_id=event_id,
    )


def update_next_actions(
    operation: Annotated[
        Literal["add", "update", "complete", "skip"],
        Field(description="Mutation to apply to the next-actions table."),
    ],
    action_id: Annotated[
        int | None,
        Field(description="Existing action id. Required for update, complete, and skip operations."),
    ] = None,
    action: Annotated[
        str | None,
        Field(description="Action text. Required for add; optional replacement text for update."),
    ] = None,
    priority: Annotated[
        int | None,
        Field(description="Optional priority value. Lower numbers sort first; defaults to 100 on add."),
    ] = None,
    status: Annotated[
        Literal["pending", "done", "skipped"] | None,
        Field(description="Optional explicit status override. Only used for update operations."),
    ] = None,
    actor: ActorParam = None,
    task_ref: TaskRefParam = None,
) -> dict:
    return _core_update_next_actions(
        operation=operation,
        action_id=action_id,
        action=action,
        priority=priority,
        status=status,
        actor=_dump_actor(actor),
        task_ref=task_ref,
    )


def next_actions(
    action: Annotated[
        NextActionsParam,
        Field(
            description="Typed next-actions payload. operation selects one of the list, add, update, complete, or skip variants."
        ),
    ],
) -> dict:
    action_payload = _validate_next_actions(action)
    if isinstance(action_payload, NextActionsListOp):
        return list_next_actions(
            task_ref=action_payload.task_ref,
            lane_id=action_payload.lane_id,
            status=action_payload.status,
            limit=action_payload.limit,
            offset=action_payload.offset,
        )
    return _core_update_next_actions(
        operation=action_payload.operation,
        action_id=getattr(action_payload, "action_id", None),
        action=getattr(action_payload, "action", None),
        priority=getattr(action_payload, "priority", None),
        status=getattr(action_payload, "status", None),
        actor=_dump_actor(getattr(action_payload, "actor", None)),
        task_ref=getattr(action_payload, "task_ref", None),
    )


def record_test_result(
    session: Annotated[str, Field(description="Session identifier for the verification run.")],
    command: Annotated[str, Field(description="Verification command that was executed.")],
    passed: Annotated[bool, Field(description="Whether the verification command passed.")],
    result: Annotated[
        str | None,
        Field(description="Optional stdout or summarized verification evidence for the command."),
    ] = None,
    traces: Annotated[
        list[str] | None,
        Field(description="Optional raw verification trace payloads to archive alongside the summarized result."),
    ] = None,
    exit_code: Annotated[int | None, Field(description="Optional process exit code for the command.")] = None,
    actor: ActorParam = None,
    task_ref: TaskRefParam = None,
    event_id: Annotated[
        str | None,
        Field(description="Optional projection event id. Duplicate event ids are accepted as idempotent no-ops."),
    ] = None,
) -> dict:
    return _core_record_test_result(
        session=session,
        command=command,
        passed=passed,
        result=result,
        traces=traces,
        exit_code=exit_code,
        actor=_dump_actor(actor),
        task_ref=task_ref,
        event_id=event_id,
    )


def get_verified_tests(
    task_ref: TaskRefParam = None,
    lane_id: Annotated[str | None, Field(description="Optional lane filter.")] = None,
    branch: Annotated[str | None, Field(description="Optional branch filter.")] = None,
    commit_sha: Annotated[str | None, Field(description="Optional commit SHA filter.")] = None,
    passed: Annotated[bool | None, Field(description="Optional pass/fail filter.")] = None,
    include_traces: Annotated[bool, Field(description="When true, include raw archived traces in each row.")] = False,
    correlated_file: Annotated[
        str | None,
        Field(description="Optional monorepo-relative file path used to correlate tests to changed_files decisions."),
    ] = None,
    correlation_window_minutes: Annotated[
        int,
        Field(
            description="Absolute decision/test time window used for changed-file correlation when commit SHAs are missing."
        ),
    ] = 120,
    exclude_never_passed: Annotated[
        bool,
        Field(description="When true, omit commands that never recorded a passing row in the filtered result set."),
    ] = False,
    limit: Annotated[int, Field(description="Maximum number of tests to return.")] = 100,
    offset: Annotated[int, Field(description="Pagination offset.")] = 0,
) -> dict:
    return core.get_verified_tests(
        task_ref=task_ref,
        lane_id=lane_id,
        branch=branch,
        commit_sha=commit_sha,
        passed=passed,
        include_traces=include_traces,
        correlated_file=correlated_file,
        correlation_window_minutes=correlation_window_minutes,
        exclude_never_passed=exclude_never_passed,
        limit=limit,
        offset=offset,
    )


def latest_lane_landing(
    *,
    lane_id: str,
    task_ref: str,
) -> dict:
    """Return the newest lane-landing decision row (commit SHA) recorded for a lane.

    Keyword-only so parameter order cannot silently swap the two opaque strings.
    ``task_ref`` is required: the only intended caller always knows both values.
    An absent landing is ``ok=True`` with ``landing=None``.
    """

    return core.latest_lane_landing(lane_id=lane_id, task_ref=task_ref)


def latest_reclaim_candidate(
    *,
    lane_id: str,
    task_ref: str,
) -> dict:
    """Return the newest reclaim-candidate decision row recorded for a lane.

    Keyword-only so parameter order cannot silently swap the two opaque strings.
    ``task_ref`` is required: the only intended caller always knows both values.
    An absent candidate is ``ok=True`` with ``candidate=None``.
    """

    return core.latest_reclaim_candidate(lane_id=lane_id, task_ref=task_ref)


def latest_branch_reclaim_candidate(
    *,
    lane_id: str,
    task_ref: str,
) -> dict:
    """Return the newest branch-reclaim-candidate decision for a lane.

    An absent candidate is ``ok=True`` with ``candidate=None``.
    """

    return core.latest_branch_reclaim_candidate(lane_id=lane_id, task_ref=task_ref)


@contextlib.contextmanager
def _related_prior_work_scope(cancel: threading.Event | None) -> Iterator[None]:
    """Apply request cancellation and an independent budget for coverage.

    Both settings cross ``core.find_related_prior_work`` as context variables.
    """
    try:
        from .embeddings.related_prior_work import cancellation_scope
        from .embeddings.store import bounded_lookup_coverage
    except ImportError:
        yield
    else:
        cancellation = cancellation_scope(cancel) if cancel is not None else contextlib.nullcontext()
        with cancellation, bounded_lookup_coverage():
            yield


def _related_prior_semantic_degrade_reason(
    *,
    embeddings_mode: str,
    status: object,
    note: object,
) -> str | None:
    if status == "busy":
        # Bounded single-flight wait exhausted: nothing ranked, typed note.
        return note if isinstance(note, str) and note else "busy"
    if embeddings_mode != "verified" or status != "provider_unavailable":
        return None
    if isinstance(note, str) and note:
        return note
    return "provider_unavailable"


def retrieve_memory(
    *,
    mode: _retrieval_module.RetrievalMode = "hits",
    scope: _retrieval_module.RetrievalScope = "prior",
    text: Annotated[str | None, Field(description="Free text to embed as the query.")] = None,
    finding_id: Annotated[str | None, Field(description="Review finding whose stored embedding supplies the query.")] = None,
    task_ref: Annotated[str | None, Field(description="Task whose latest persisted compaction anchor supplies the query.")] = None,
    include_task_refs: Annotated[list[str] | None, Field(description="Restrict candidates to these task refs.")] = None,
    include_plan_paths: Annotated[list[str] | None, Field(description="Restrict candidates to these plan paths.")] = None,
    include_statuses: Annotated[list[str] | None, Field(description="Restrict candidates to these task statuses.")] = None,
    limit: Annotated[int, Field(ge=1, description="Maximum cosine-ranked results in either mode.")] = (
        _retrieval_module.DEFAULT_RELATED_PRIOR_WORK_LIMIT
    ),
    min_score: Annotated[float, Field(description="Inclusive cosine similarity floor.")] = (
        _retrieval_module.DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE
    ),
    budget_chars: Annotated[int | None, Field(description="Character budget for packet mode only.")] = None,
    _cancel: threading.Event | None = None,
) -> dict[str, object]:
    """Return ranked handoff memory and, in packet mode, a budgeted selection."""
    try:
        data = _retrieval_module.retrieve_memory(
            mode=mode,
            scope=scope,
            text=text,
            finding_id=finding_id,
            task_ref=task_ref,
            include_task_refs=include_task_refs,
            include_plan_paths=include_plan_paths,
            include_statuses=include_statuses,
            limit=limit,
            min_score=min_score,
            budget_chars=budget_chars,
            cancel=_cancel,
        )
    except _retrieval_module.RetrievalValidationError as exc:
        return _envelope(
            ok=False,
            tool="retrieve_memory",
            data={"error": {"kind": "validation_error", "field": exc.field, "message": str(exc)}},
        )
    except _retrieval_module.RetrievalBusyError as exc:
        return _envelope(ok=False, tool="retrieve_memory", data={"error": {"kind": "busy", "message": str(exc)}})
    return _envelope(ok=True, tool="retrieve_memory", task_ref=data.pop("task_ref"), data=data)


retrieve_memory.__signature__ = inspect.signature(retrieve_memory).replace(  # type: ignore[attr-defined]
    parameters=[p for p in inspect.signature(retrieve_memory).parameters.values() if p.name != "_cancel"],
)


def find_related_prior_work(
    *,
    text: Annotated[
        str | None,
        Field(description="Free-text like-this query. Exactly one of text or finding_id is required."),
    ] = None,
    finding_id: Annotated[
        str | None,
        Field(description="Use the stored embedding for this review finding. No model load at query time."),
    ] = None,
    task_ref: TaskRefParam = None,
    include_task_refs: Annotated[
        list[str] | None,
        Field(
            description="Optional candidate membership filter by task_ref (repeatable). Does not invert task_ref exclude."
        ),
    ] = None,
    include_plan_paths: Annotated[
        list[str] | None,
        Field(description="Optional candidate membership filter by task_plan_path (repeatable)."),
    ] = None,
    include_statuses: Annotated[
        list[str] | None,
        Field(description="Optional candidate membership filter by handoff status (repeatable)."),
    ] = None,
    limit: Annotated[int, Field(description="Maximum advisory hits when status is ok_with_results.")] = 5,
    min_score: Annotated[
        float | None,
        Field(description="Minimum cosine similarity floor (inclusive). None uses the library default."),
    ] = None,
    source: Annotated[str | None, Field(description="Optional caller source for orientation-read telemetry.")] = None,
    session: Annotated[
        str | None, Field(description="Optional caller session id for orientation-read telemetry.")
    ] = None,
    _cancel: threading.Event | None = None,
    semantic_mode: Literal["warm_only", "allow_cold"] = "allow_cold",
) -> dict[str, object]:
    """Return prior findings/decisions that resemble the query (advisory context only).

    Keyword-only. Exactly one of ``text`` or ``finding_id`` is required.
    ``finding_id`` mode uses the already-stored embedding (no model load).
    Free-text mode requires a configured provider and degrades to the typed
    empty state ``provider_unavailable`` when absent.

    Results are advisory and never gate, filter, auto-close, or auto-link records.
    Inspect ``status`` and ``coverage``: successful ranking can have pending
    source concepts. The typed status distinguishes an empty index from an
    unavailable provider and from a search with no similar results ([OBS-08]).
    """
    embeddings_mode = _compaction_module._embeddings_mode_from_ledger()
    try:
        with _related_prior_work_scope(_cancel):
            if semantic_mode == "allow_cold":
                result = core.find_related_prior_work(
                    text=text,
                    finding_id=finding_id,
                    task_ref=task_ref,
                    include_task_refs=include_task_refs,
                    include_plan_paths=include_plan_paths,
                    include_statuses=include_statuses,
                    limit=limit,
                    min_score=min_score,
                )
            else:
                try:
                    from .embeddings.related_prior_work import (
                        find_related_prior_work_public,
                    )
                except ImportError as exc:
                    result = core._related_prior_work_without_embeddings(
                        exc, text=text, finding_id=finding_id, min_score=min_score,
                    )
                else:
                    result = find_related_prior_work_public(
                        text=text,
                        finding_id=finding_id,
                        task_ref=task_ref,
                        include_task_refs=include_task_refs,
                        include_plan_paths=include_plan_paths,
                        include_statuses=include_statuses,
                        limit=limit,
                        min_score=core.DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE if min_score is None else min_score,
                        semantic_mode=semantic_mode,
                    )
    except ValueError as exc:
        if "exactly one of" not in str(exc):
            raise
        result = {
            "status": "no_results_above_threshold",
            "results": [],
            "min_score": core.DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE if min_score is None else min_score,
            "query_mode": None,
            "query_model_id": None,
            "note": "exactly_one_of_text_or_finding_id",
        }
    result["ok"] = True
    result["task_ref"] = task_ref
    result["embeddings_mode"] = embeddings_mode
    result["semantic_degrade_reason"] = _related_prior_semantic_degrade_reason(
        embeddings_mode=embeddings_mode,
        status=result.get("status"),
        note=result.get("note"),
    )
    # Coverage qualifies a ranking only. Without one (provider unavailable,
    # empty store) the typed status and the coverage object already say so.
    coverage = result.get("coverage")
    ranked = result.get("status") in ("ok_with_results", "no_results_above_threshold")
    if ranked and result["semantic_degrade_reason"] is None and isinstance(coverage, dict):
        if coverage.get("status") in ("pending", "unknown", "partial_reconcile"):
            result["semantic_degrade_reason"] = f"embedding_coverage_{coverage['status']}"
    scoped = isinstance(task_ref, str) and task_ref.strip() != ""
    record_orientation_read_once(
        tool="find_related_prior_work",
        task_ref=task_ref.strip() if scoped else "-",
        resolution_outcome="explicit" if scoped else "omitted",
        source=source,
        session=session,
        read_profile="find_related_prior_work",
    )
    return result


# The cancel token and CLI-only semantic_mode are internal/CLI plumbing, never
# MCP client inputs: keep the published signature, and therefore the tool's
# input schema, byte-identical.
find_related_prior_work.__signature__ = inspect.signature(find_related_prior_work).replace(  # type: ignore[attr-defined]
    parameters=[
        p
        for p in inspect.signature(find_related_prior_work).parameters.values()
        if p.name not in ("_cancel", "semantic_mode")
    ]
)


def compaction(
    payload: Annotated[
        CompactionParam,
        Field(
            description=(
                "Typed compaction payload. operation selects one of the record, get, get_latest, "
                "disable, enable, or status variants."
            )
        ),
    ],
) -> StructuredSummary | _compaction_module.CompactionRecord | dict | None:
    op = _validate_compaction(payload)
    if isinstance(op, CompactionRecordOp):
        receipt = _compaction_module.compact_session(
            transcript_path=op.transcript_path,
            task_ref=op.task_ref,
            harness=op.harness,
            session_id=op.session_id,
            use_taxonomy_expansion=op.use_taxonomy_expansion,
        )
        return receipt.model_dump(mode="json")
    if isinstance(op, CompactionGetOp):
        return _compaction_module.get_compaction(op.compaction_id)
    if isinstance(op, CompactionGetLatestOp):
        return _compaction_module.get_latest_compaction(task_ref=op.task_ref)
    if isinstance(op, CompactionDisableOp):
        actor = _dump_actor(op.actor)
        actor_label = actor.get("agent") if isinstance(actor, dict) else None
        disable_receipt = _compaction_module.set_compaction_enabled(
            enabled=False, task_ref=op.task_ref, actor=actor_label
        )
        return disable_receipt.model_dump(mode="json")
    if isinstance(op, CompactionEnableOp):
        actor = _dump_actor(op.actor)
        actor_label = actor.get("agent") if isinstance(actor, dict) else None
        enable_receipt = _compaction_module.set_compaction_enabled(
            enabled=True, task_ref=op.task_ref, actor=actor_label
        )
        return enable_receipt.model_dump(mode="json")
    # status
    status_receipt = _compaction_module.get_compaction_status(task_ref=op.task_ref)
    return status_receipt.model_dump(mode="json")


def continuation(
    payload: Annotated[
        ContinuationParam,
        Field(
            description=(
                "Typed continuation payload. operation selects 'save' (upsert schema'd sections "
                "with supersedes-lineage, optionally merged with a prepared draft via prepared_id), 'load' "
                "(newest packet for task/lane, or by exact packet_id) or 'prepare' (deterministic local-only "
                "draft from handoff rows, returned with its prepared_id). Results include phase_timings_ns; "
                "saves report a saved or refused outcome and a structured console_receipt."
            )
        ),
    ],
) -> dict:
    op = _validate_continuation(payload)
    if isinstance(op, ContinuationSaveOp):
        return _continuation_module.save_continuation(
            task_ref=op.task_ref,
            lane_id=op.lane_id,
            done_do_not_redo=op.done_do_not_redo,
            next_actions=op.next_actions,
            verified_anchors=op.verified_anchors,
            gotchas=op.gotchas,
            # Plain dump (not exclude_none) keeps None values inside a canon_release
            # object; save_continuation re-normalizes through the same authority.
            pointers=op.pointers.model_dump() if op.pointers is not None else None,
            prepared_id=op.prepared_id,
        )
    if isinstance(op, ContinuationPrepareOp):
        return _continuation_module.prepare_continuation(task_ref=op.task_ref, lane_id=op.lane_id)
    return _continuation_module.load_continuation(
        task_ref=op.task_ref,
        lane_id=op.lane_id,
        packet_id=op.packet_id,
    )


def semantic_reinjection_packet(
    task_ref: TaskRefParam = None,
    source: Annotated[str | None, Field(description="Optional caller source for orientation-read telemetry.")] = None,
    session: Annotated[
        str | None, Field(description="Optional caller session id for orientation-read telemetry.")
    ] = None,
    anchor_texts: Annotated[
        list[str] | None,
        Field(description="Slice anchor texts (changed_files paths or rationale excerpts); repeatable."),
    ] = None,
    semantic_content_budget_chars: Annotated[
        int | None,
        Field(description="Optional character budget override for semantic content selection."),
    ] = None,
) -> dict[str, object]:
    result = _compaction_module.semantic_reinjection_packet(
        task_ref=task_ref,
        anchor_texts=anchor_texts,
        semantic_content_budget_chars=semantic_content_budget_chars,
    )
    record_orientation_read_once(
        tool="semantic_reinjection_packet",
        task_ref=str(result.get("task_ref") or task_ref or ""),
        resolution_outcome="explicit" if task_ref is not None else "resolved",
        source=source,
        session=session,
        read_profile="semantic_reinjection_packet",
    )
    return result


def get_compaction(
    compaction_id: Annotated[str, Field(description="Stable compaction identifier to dereference.")],
) -> _compaction_module.CompactionRecord:
    result = compaction(cast(CompactionParam, {"operation": "get", "compaction_id": compaction_id}))
    assert isinstance(result, _compaction_module.CompactionRecord)
    return result


# internal: the bare-string ``api.compact_session`` wrapper was
# deleted after the internal caller audit (decision id 662) confirmed no
# external caller depended on it. Internal callers now use the typed
# implementation ``workbay_handoff_mcp.compaction.compact_session`` directly
# (re-exported on the package). It returns ``CompactionRecordReceipt``;
# the bare ``compaction_id`` string lives at ``receipt.compaction_id``.
# To call this through the MCP layer, use the typed op
# ``compaction(operation="record", ...)`` which now returns the receipt
# as ``receipt.model_dump(mode="json")``.
compact_session = _compaction_module.compact_session


def get_latest_compaction(
    task_ref: TaskRefParam = None,
) -> _compaction_module.CompactionRecord | None:
    result = compaction(cast(CompactionParam, {"operation": "get_latest", "task_ref": task_ref}))
    assert result is None or isinstance(result, _compaction_module.CompactionRecord)
    return result


def touched_files(
    payload: Annotated[
        TouchedFilesParam,
        Field(description="Typed touched-files payload. operation selects record or list."),
    ],
) -> dict:
    op = _validate_touched_files(payload)
    if isinstance(op, TouchedFilesRecordOp):
        envelope = core.record_file_touch(
            file_path=op.file_path,
            change_kind=op.change_kind,
            session=op.session,
            commit_sha=op.commit_sha,
            actor=_dump_actor(op.actor),
            task_ref=op.task_ref,
        )
    else:
        envelope = core.get_touched_files(
            task_ref=op.task_ref,
            limit=op.limit,
            offset=op.offset,
        )
    envelope["tool"] = "touched_files"
    return envelope


def integrity_check(
    payload: Annotated[
        IntegrityCheckParam,
        Field(description="Typed integrity-check payload. kind selects working_tree, post_merge, or close."),
    ],
) -> dict:
    op = _validate_integrity_check(payload)
    if isinstance(op, IntegrityCheckWorkingTreeKind):
        envelope = core.working_tree_integrity_check(
            workspace_root=op.workspace_root,
            expected_dirty=op.expected_dirty,
        )
    elif isinstance(op, IntegrityCheckPostMergeKind):
        envelope = core.post_merge_integrity_check(
            merged_sha=op.merged_sha,
            expected_changed_files=op.expected_changed_files,
            workspace_root=op.workspace_root,
        )
    else:
        envelope = core.handoff_close_check(
            task_ref=op.task_ref,
            allow_no_active_task=op.allow_no_active_task,
            enforce=op.enforce,
            require_fresh_tests=op.require_fresh_tests,
            current_commit_sha=op.current_commit_sha,
            lane_id=op.lane_id,
            lane_paths=op.lane_paths,
        )
        # internal: close-side requirements-on-read. The 19×
        # close_slice XML-tag class has no preceding finding read, so
        # surface rationale ## sections + the XML prohibition here — the
        # gate agents read before closing.
        data = envelope.get("data")
        if isinstance(data, dict):
            from .write_contracts import close_slice_requirements  # noqa: PLC0415

            data["close_slice_requirements"] = close_slice_requirements()
    envelope["tool"] = "integrity_check"
    return envelope


def archive(
    payload: Annotated[
        ArchiveParam,
        Field(
            description=(
                "Typed archive payload. operation selects archive, gc, reap, reap_scratch, reap_done, "
                "retention, or get."
            )
        ),
    ],
) -> dict:
    op = _validate_archive(payload)
    if isinstance(op, ArchiveOpArchive):
        envelope = core.archive_task_state(
            task_ref=op.task_ref,
            notes=op.notes,
            clear_active_if_matches=op.clear_active_if_matches,
            prune_working_rows=op.prune_working_rows,
            allow_destructive_clear=op.allow_destructive_clear,
            cascade_maint_review=op.cascade_maint_review,
            tombstone_findings=op.tombstone_findings,
        )
    elif isinstance(op, ArchiveOpGc):
        envelope = core.tasks_gc(apply=op.apply)
    elif isinstance(op, ArchiveOpReap):
        envelope = core.reap_tasks(apply=op.apply, task_ref=op.task_ref)
    elif isinstance(op, ArchiveOpReapScratch):
        envelope = core.reap_scratch_handoff_rows(apply=op.apply)
    elif isinstance(op, ArchiveOpReapDone):
        envelope = core.reap_done_nonscratch_handoff_rows(apply=op.apply, task_ref=op.task_ref)
    elif isinstance(op, ArchiveOpRetention):
        envelope = core.archives_retention_gc(apply=op.apply, older_than_days=op.older_than_days)
    else:
        envelope = core.get_archived_task(
            task_ref=op.task_ref,
            include_snapshot=op.include_snapshot,
        )
    envelope["tool"] = "archive"
    return envelope


def report_blocker(
    operation: Annotated[
        Literal["add", "resolve", "reopen"],
        Field(description="Blocker mutation to perform."),
    ],
    description: Annotated[
        str | None,
        Field(description="Blocker description. Required when adding a new blocker."),
    ] = None,
    blocker_id: Annotated[
        int | None,
        Field(description="Existing blocker id. Required for resolve and reopen."),
    ] = None,
    actor: ActorParam = None,
    task_ref: TaskRefParam = None,
    lane_id: Annotated[
        str | None,
        Field(description="Lane attributed to a newly added blocker."),
    ] = None,
) -> dict:
    return _core_report_blocker(
        operation=operation,
        description=description,
        blocker_id=blocker_id,
        actor=_dump_actor(actor),
        task_ref=task_ref,
        lane_id=lane_id,
    )


def update_review_finding(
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
                "New finding status to apply. 'integrated' and 'superseded' are managed "
                "statuses and are rejected by the update path with operator guidance."
            )
        ),
    ],
    finding_id: Annotated[
        str | None,
        Field(description="Stable finding identifier. Provide this or finding_db_id."),
    ] = None,
    finding_db_id: Annotated[
        int | None,
        Field(description="Numeric database id alternative to finding_id."),
    ] = None,
    resolution_notes: Annotated[
        str | None,
        Field(description="Optional notes describing how the finding was resolved or dispositioned."),
    ] = None,
    reopen_reason: Annotated[
        str | None,
        Field(description="Required when moving a non-open finding back to open."),
    ] = None,
    task_ref: TaskRefParam = None,
    session: Annotated[str | None, Field(description="Optional session identifier for the update.")] = None,
    actor: ActorParam = None,
    verified_commit_sha: Annotated[
        str | None,
        Field(description="Optional commit SHA that verified a fixed finding."),
    ] = None,
    verification_evidence: Annotated[
        str | None,
        Field(description="Optional verification evidence used when closing a finding as fixed."),
    ] = None,
) -> dict:
    return _core_update_review_finding(
        status=status,
        finding_id=finding_id,
        finding_db_id=finding_db_id,
        resolution_notes=resolution_notes,
        reopen_reason=reopen_reason,
        task_ref=task_ref,
        session=session,
        actor=_dump_actor(actor),
        verified_commit_sha=verified_commit_sha,
        verification_evidence=verification_evidence,
    )


def record_review_run(
    review_run_id: Annotated[str, Field(description="Globally unique review run identifier.")],
    session: Annotated[str, Field(description="Session identifier for the review run.")],
    subject_path: Annotated[str, Field(description="Workspace-relative path reviewed in this run.")],
    subject_kind: Annotated[
        Literal["task_plan", "epic", "branch", "adr", "roadmap", "other"],
        Field(description="Kind of artifact reviewed in this run."),
    ] = "task_plan",
    review_mode: Annotated[str, Field(description="Review mode label, for example planning or branch.")] = "planning",
    verdict: Annotated[
        Literal["pass", "pass_with_findings", "fail", "conditional_pass"] | None,
        Field(description="Optional review verdict to store with the run."),
    ] = None,
    verdict_decision: Annotated[
        str | None,
        Field(description="Optional decision id or summary that explains the verdict."),
    ] = None,
    task_ref: TaskRefParam = None,
    actor: ActorParam = None,
    max_review_rounds: Annotated[
        int,
        Field(
            description=(
                "Optional tighter bound on verdict-bearing rows per task, "
                "subject, and review mode. Values above the module default "
                "are clamped; a caller can only tighten the bound."
            ),
        ),
    ] = 5,
    *,
    subject_sha: str | None = None,
    source_ref: str | None = None,
    cycle_n: int | None = None,
    parent_run_id: str | None = None,
    judge_pin_json: str | None = None,
) -> dict:
    return _core_record_review_run(
        review_run_id=review_run_id,
        session=session,
        subject_path=subject_path,
        subject_kind=subject_kind,
        review_mode=review_mode,
        verdict=verdict,
        verdict_decision=verdict_decision,
        task_ref=task_ref,
        actor=_dump_actor(actor),
        max_review_rounds=max_review_rounds,
        subject_sha=subject_sha,
        source_ref=source_ref,
        cycle_n=cycle_n,
        parent_run_id=parent_run_id,
        judge_pin_json=judge_pin_json,
    )


def link_review_run_findings(
    conn: sqlite3.Connection,
    review_run_id: str,
    finding_ids: list[str],
    *,
    session: str,
) -> None:
    """Correlate this run's recorded open findings without replaying finding writes.

    A carried finding keeps the run that originally recorded it. The caller
    supplies IDs returned by the findings writer, never IDs claimed by a judge.
    """
    if not finding_ids:
        return
    conn.execute(
        """
        UPDATE review_findings AS finding
        SET review_run_id = run.review_run_id
        FROM review_runs AS run
        WHERE run.review_run_id = ? AND run.subject_kind = 'branch' AND run.verdict IS NOT NULL
          AND finding.task_ref = run.task_ref AND finding.session = ?
          AND finding.status = 'open'
          AND (finding.review_run_id IS NULL OR finding.review_run_id = run.review_run_id OR EXISTS (
              SELECT 1 FROM review_runs AS prior
              WHERE prior.review_run_id = finding.review_run_id AND prior.session <> run.session
          ))
          AND finding.finding_id IN (SELECT value FROM json_each(?))
        """,
        (review_run_id, session, json.dumps(finding_ids)),
    )


def review_runs(
    review: Annotated[
        ReviewRunsParam,
        Field(
            description="Typed review-runs payload. operation selects one of the record, complete, list, or coverage variants."
        ),
    ],
) -> dict:
    review_payload = _validate_review_runs(review)
    if isinstance(review_payload, ReviewRunsRecordOp):
        return _core_record_review_run(
            review_run_id=review_payload.review_run_id,
            session=review_payload.session,
            subject_path=review_payload.subject_path,
            subject_kind=review_payload.subject_kind,
            review_mode=review_payload.review_mode,
            verdict=review_payload.verdict,
            verdict_decision=review_payload.verdict_decision,
            task_ref=review_payload.task_ref,
            actor=_dump_actor(review_payload.actor),
            max_review_rounds=review_payload.max_review_rounds,
            subject_sha=review_payload.subject_sha,
            source_ref=review_payload.source_ref,
            cycle_n=review_payload.cycle_n,
            parent_run_id=review_payload.parent_run_id,
            judge_pin_json=review_payload.judge_pin_json,
        )
    if isinstance(review_payload, ReviewRunsCompleteOp):
        return _core_complete_review_run(
            **review_payload.model_dump(exclude={"operation", "actor"}), actor=_dump_actor(review_payload.actor)
        )
    if isinstance(review_payload, ReviewRunsListOp):
        return list_review_runs(
            task_ref=review_payload.task_ref,
            subject_path=review_payload.subject_path,
            limit=review_payload.limit,
            offset=review_payload.offset,
            review_mode=review_payload.review_mode,
            verdict=review_payload.verdict,
        )
    return get_review_coverage(
        task_ref=review_payload.task_ref,
        subject_path=review_payload.subject_path,
    )


def terminal_guard_telemetry(
    telemetry: Annotated[
        TerminalGuardTelemetryParam,
        Field(
            description="Typed terminal-guard telemetry payload. operation selects one of the record, list, or replay variants."
        ),
    ],
) -> dict:
    telemetry_payload = _validate_terminal_guard_telemetry(telemetry)
    if isinstance(telemetry_payload, TerminalGuardTelemetryRecordOp):
        return record_terminal_guard_event(
            task_ref=telemetry_payload.task_ref,
            worktree_path=telemetry_payload.worktree_path,
            harness=telemetry_payload.harness,
            tool_name=telemetry_payload.tool_name,
            decision=telemetry_payload.decision,
            trigger=telemetry_payload.trigger,
            native_tool_hint=telemetry_payload.native_tool_hint,
            command_preview=telemetry_payload.command_preview,
            policy_version=telemetry_payload.policy_version,
            policy_source=telemetry_payload.policy_source,
            fallback_source=telemetry_payload.fallback_source,
            created_at=telemetry_payload.created_at,
        )
    if isinstance(telemetry_payload, TerminalGuardTelemetryReplayOp):
        return replay_terminal_guard_spool(spool_path=telemetry_payload.spool_path)
    return list_terminal_guard_events(
        task_ref=telemetry_payload.task_ref,
        decision=telemetry_payload.decision,
        harness=telemetry_payload.harness,
        tool_name=telemetry_payload.tool_name,
        limit=telemetry_payload.limit,
        offset=telemetry_payload.offset,
    )


def artifacts(
    artifact: Annotated[
        ArtifactsParam,
        Field(
            description="Typed artifacts payload. operation selects one of the record, search, get, or purge variants."
        ),
    ],
) -> dict:
    artifact_payload = _validate_artifacts(artifact)
    if isinstance(artifact_payload, ArtifactsRecordOp):
        return record_artifact(
            source_kind=artifact_payload.source_kind,
            source_label=artifact_payload.source_label,
            content=artifact_payload.content,
            task_ref=artifact_payload.task_ref,
            lane_id=artifact_payload.lane_id,
            app_root=artifact_payload.app_root,
            content_type=artifact_payload.content_type,
            summary=artifact_payload.summary,
            metadata=artifact_payload.metadata,
        )
    if isinstance(artifact_payload, ArtifactsSearchOp):
        return search_artifacts(
            queries=artifact_payload.queries,
            task_ref=artifact_payload.task_ref,
            lane_id=artifact_payload.lane_id,
            app_root=artifact_payload.app_root,
            source_kind=artifact_payload.source_kind,
            content_type=artifact_payload.content_type,
            limit=artifact_payload.limit,
            offset=artifact_payload.offset,
            detail=artifact_payload.detail,
            fields=artifact_payload.fields,
        )
    if isinstance(artifact_payload, ArtifactsGetOp):
        return get_artifact(
            source_id=artifact_payload.source_id,
            task_ref=artifact_payload.task_ref,
            source_label=artifact_payload.source_label,
            include_terms=artifact_payload.include_terms,
            top_n_terms=artifact_payload.top_n_terms,
            detail=artifact_payload.detail,
            fields=artifact_payload.fields,
        )
    return purge_artifacts(
        task_ref=artifact_payload.task_ref,
        lane_id=artifact_payload.lane_id,
        app_root=artifact_payload.app_root,
        older_than_days=artifact_payload.older_than_days,
    )


# Actor-field keys accepted inside a rationale <actor> payload (implementation note S2).
_RATIONALE_ACTOR_FIELDS = frozenset(
    {"agent", "model", "model_label", "reasoning_level", "branch", "commit_sha", "lane_id"}
)
_RATIONALE_ACTOR_OPEN_RE = re.compile(r"(?i)<actor>")
_RATIONALE_ACTOR_CLOSE_RE = re.compile(r"(?i)</actor>")
_RATIONALE_ACTOR_NESTED_TAG_RE = re.compile(r"<\s*/?\s*[A-Za-z_]")


def parse_and_apply_rationale_actor(
    rationale: str | None,
    actor: ActorParam | None,
    *,
    task_ref: str | None = None,
) -> tuple[str | None, ActorParam | None, dict[str, Any] | None, dict[str, Any] | None]:
    """Parse optional ``<actor>...</actor>`` from a close_slice rationale.

    Returns ``(rationale, actor, receipt_info, rejection_data)``:

    - No ``<actor>`` tag → inputs unchanged, ``receipt_info`` and
      ``rejection_data`` are ``None``.
    - Well-formed tag + top-level ``actor`` omitted → strip the span, apply the
      payload as the actor override, ``receipt_info`` is the applied actor dict.
    - Well-formed tag + explicit top-level ``actor`` → strip the span, keep the
      explicit param, ``receipt_info`` is a warning note (no silent override).
    - Malformed / nested / unclosed / empty payload → ``rejection_data`` is the
      existing ``rejection_close_slice_rationale_xml`` envelope (fail closed).

    Never silently defaults attribution when a tag is present but unusable.
    """
    if rationale is None:
        return rationale, actor, None, None

    open_match = _RATIONALE_ACTOR_OPEN_RE.search(rationale)
    if open_match is None:
        return rationale, actor, None, None

    from .structured_rejections import rejection_close_slice_rationale_xml  # noqa: PLC0415

    # RG-0146-03: an <actor> tag inside a fenced code block is documentation,
    # not attribution — but silently ignoring it would store the tag verbatim
    # (the pollution class) and silently applying it would misattribute. Fail
    # closed instead: odd number of ``` fences before the open tag = inside a
    # fence → structured rejection, caller rewrites the example un-tagged.
    if rationale.count("```", 0, open_match.start()) % 2 == 1:
        return (
            rationale,
            actor,
            None,
            rejection_close_slice_rationale_xml(rejected_tag="<actor>", task_ref=task_ref),
        )

    def _reject() -> tuple[str | None, ActorParam | None, dict[str, Any] | None, dict[str, Any]]:
        return (
            rationale,
            actor,
            None,
            rejection_close_slice_rationale_xml(rejected_tag="<actor>", task_ref=task_ref),
        )

    close_match = _RATIONALE_ACTOR_CLOSE_RE.search(rationale, open_match.end())
    if close_match is None:
        return _reject()

    payload = rationale[open_match.end() : close_match.start()]
    stripped_rationale = rationale[: open_match.start()] + rationale[close_match.end() :]

    payload_stripped = payload.strip()
    if not payload_stripped:
        return _reject()

    # BR-0146-S2-01: exactly one actor pair is consumable. Any residual
    # <actor>/</actor> token after stripping the first span would survive the
    # (actor-free) anti-pattern scan and pollute the stored rationale — the
    # #1507/#1508 class this parser replaced. Fail closed on multi-tag input.
    if _RATIONALE_ACTOR_OPEN_RE.search(stripped_rationale) or _RATIONALE_ACTOR_CLOSE_RE.search(stripped_rationale):
        return _reject()

    override: dict[str, str] | None = None
    if payload_stripped.startswith("{"):
        try:
            parsed = json.loads(payload_stripped)
        except json.JSONDecodeError:
            return _reject()
        if not isinstance(parsed, dict):
            return _reject()
        # Fail closed on nested XML/tags or unknown / non-string fields.
        if not set(parsed.keys()).issubset(_RATIONALE_ACTOR_FIELDS):
            return _reject()
        if any(value is not None and not isinstance(value, str) for value in parsed.values()):
            return _reject()
        override = {key: value for key, value in parsed.items() if isinstance(value, str) and value}
        if not override:
            return _reject()
    else:
        # Bare non-empty string → agent override. Nested tags fail closed.
        if _RATIONALE_ACTOR_NESTED_TAG_RE.search(payload_stripped):
            return _reject()
        override = {"agent": payload_stripped}

    if actor is not None:
        receipt: dict[str, Any] = {
            "warning": (
                "explicit top-level actor param takes precedence; "
                "rationale <actor> tag was stripped without applying override"
            ),
            "stripped_override": override,
        }
        return stripped_rationale, actor, receipt, None

    return stripped_rationale, override, override, None


def close_slice(
    session: Annotated[str, Field(description="Session identifier for the slice completion write.")],
    decision: Annotated[str | None, Field(description=SLICE_COMPLETE_DECISION_ID_DESCRIPTION)] = None,
    rationale: Annotated[
        str | None,
        Field(
            description=(
                "Structured markdown rationale. MUST include non-empty sections: "
                "## Changes, ## Verification, ## Schema / Contract Changes, ## Open Threads. "
                "Soft limit: 1,500 chars; hard limit: 4,000 chars (enforced by hook before call reaches server). "
                "See docs/workbay/templates/slice-complete-template.md."
            )
        ),
    ] = None,
    actor: ActorParam = None,
    expected_revision: Annotated[
        int | None,
        Field(description="Optimistic concurrency guard passed to the nested handoff-state update."),
    ] = None,
    task_ref: TaskRefParam = None,
    focus: Annotated[
        str | None,
        Field(description="Optional new focus to store on the task after recording the decision."),
    ] = None,
    author_tag: Annotated[
        str | None,
        Field(description="Optional author tag used to compose the canonical slice-complete decision id."),
    ] = None,
    work_ref: Annotated[
        str | None,
        Field(description="Optional work reference used to compose the canonical slice-complete decision id."),
    ] = None,
    slug: Annotated[
        str | None,
        Field(description="Optional slug used to compose the canonical slice-complete decision id."),
    ] = None,
    changed_files: DecisionChangedFilesParam = None,
    slice_number: Annotated[
        int | None,
        Field(
            description=(
                "Optional integer slice number from the plan heading "
                "### Checklist for Slice N. Stored on the decision row for plan-checklist sync."
            )
        ),
    ] = None,
) -> dict:
    # implementation note S2: consume well-formed <actor>...</actor> before the
    # anti-pattern scan so attribution can be applied (never silently
    # defaulted). Malformed actor payloads return the existing structured
    # rejection. Remaining scan still hard-rejects <changed_files> tags
    # (silent scope pollution; decisions #1507/#1508 class).
    rationale, actor, rationale_actor_receipt, actor_rejection = parse_and_apply_rationale_actor(
        rationale,
        actor,
        task_ref=task_ref,
    )
    if actor_rejection is not None:
        return core._envelope(
            ok=False,
            tool="close_slice",
            data=actor_rejection,
            task_ref=task_ref,
        )

    if rationale is not None:
        # internal: case-insensitive scan so <CHANGED_FILES>, etc. are
        # caught. Constant lives next to close_slice_requirements() so
        # requirements-on-read and the guard share a single source
        # (internal). Actor tags are handled above.
        from .write_contracts import CLOSE_SLICE_RATIONALE_XML_ANTI_PATTERNS  # noqa: PLC0415

        rationale_lower = rationale.lower()
        for tag in CLOSE_SLICE_RATIONALE_XML_ANTI_PATTERNS:
            if tag in rationale_lower:
                from .structured_rejections import (  # noqa: PLC0415
                    rejection_close_slice_rationale_xml,
                )

                return core._envelope(
                    ok=False,
                    tool="close_slice",
                    data=rejection_close_slice_rationale_xml(
                        rejected_tag=tag,
                        task_ref=task_ref,
                    ),
                    task_ref=task_ref,
                )
    resolved_decision, decision_error = _resolve_close_slice_decision(
        decision=decision,
        author_tag=author_tag,
        work_ref=work_ref,
        slug=slug,
    )
    if decision_error is not None:
        return core._envelope(
            ok=False,
            tool="close_slice",
            data={
                "error": decision_error,
                "state_error": decision_error,
                "decision_recorded": False,
                "state_updated": False,
                "current_task_md_written": False,
            },
            task_ref=task_ref,
        )
    result = _core_close_slice(
        session=session,
        decision=str(resolved_decision),
        rationale=rationale,
        actor=_dump_actor(actor),
        expected_revision=expected_revision,
        task_ref=task_ref,
        focus=focus,
        changed_files=changed_files,
        slice_number=slice_number,
    )
    if isinstance(result, dict) and result.get("ok"):
        _attach_opportunistic_integrate_signal(result, task_ref)
        if rationale_actor_receipt is not None:
            data = result.get("data")
            if isinstance(data, dict):
                data["rationale_actor_applied"] = rationale_actor_receipt
            else:
                result["rationale_actor_applied"] = rationale_actor_receipt
    return result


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
class ArgSpec:
    """Declarative specification for a single CLI argument."""

    name: str
    type: type = str
    default: Any = None
    required: bool = False
    help: str = ""
    choices: list[str] | None = None
    action: str | None = None  # e.g. "store_true", "append"
    nargs: str | None = None
    dest: str | None = None  # override argparse dest


@dataclass
class ToolEntry:
    """Registry entry for a single MCP tool."""

    name: str
    handler: Callable[..., Any]
    description: str
    cli_args: list[ArgSpec] = field(default_factory=list)  # CLI argument specs (single source of truth)
    cli_name: str | None = None  # CLI subcommand name; None = no CLI exposure
    deprecated_since: str | None = None  # Version string; non-None appends [DEPRECATED] to description
    profile: str = "core"  # "core" | "extended" — controls which MCP surface the tool is included in
    surface_class: str = "action"  # "query" | "action" | "generator" — matches contract taxonomy
    entity_family: str = (
        "handoff_state"  # "handoff_state" | "review_findings" | "review_runs" | "artifacts" | "session" | "lifecycle"
    )


def _task_state_tool_entries() -> list[ToolEntry]:
    return [
        # Task state (3)
        ToolEntry(
            "set_handoff_state",
            set_handoff_state,
            TOOL_DESCRIPTIONS["set_handoff_state"],
            cli_name="set",
            cli_args=[
                ArgSpec("--task-ref", required=True),
                ArgSpec("--objective", help="Task objective."),
                ArgSpec("--focus", help="Mutable current-focus text."),
                ArgSpec("--status", default="in_progress"),
                ArgSpec("--expected-revision", type=int),
                ArgSpec(
                    "--target-branch",
                    help="Target git branch for this task. Preserved on update when omitted.",
                ),
                ArgSpec(
                    "--target-worktree-path",
                    help=(
                        "Absolute filesystem path of the linked worktree where this task "
                        "should be implemented. Preserved on update when omitted."
                    ),
                ),
                ArgSpec(
                    "--task-plan-path",
                    help=(
                        "Workspace-relative or absolute task-plan path. "
                        "Preserved on update when omitted; pass an empty string to clear."
                    ),
                ),
                ArgSpec(
                    "--event-id",
                    help="Projection event id. Duplicate event ids are accepted as idempotent no-ops.",
                ),
                ArgSpec(
                    "--status-only",
                    action="store_true",
                    help=(
                        "Update only the task status (active row or archived snapshot) "
                        "without touching objective/focus or recording a slice decision."
                    ),
                ),
                ArgSpec(
                    "--commit-sha",
                    help=(
                        "Explicit commit SHA to write into the row's updated_commit_sha. "
                        "Bypasses the resolver's stored-row task_git fallback so callers "
                        "that already know the projected commit (e.g. slice-commit) don't "
                        "have to coax the resolver via target_worktree_path."
                    ),
                ),
                ArgSpec(
                    "--branch",
                    help=(
                        "Explicit branch name to write into the row's updated_branch. "
                        "Pairs with --commit-sha to form a complete actor override."
                    ),
                ),
            ],
            surface_class="action",
            entity_family="handoff_state",
        ),
        ToolEntry(
            "get_handoff_state",
            get_handoff_state,
            TOOL_DESCRIPTIONS["get_handoff_state"],
            cli_name="state",
            cli_args=[
                ArgSpec("task_ref", nargs="?"),
                ArgSpec("--verbose", action="store_true"),
                ArgSpec(
                    "--sections",
                    help="Comma-separated sections to include (e.g. 'decisions_recent,findings_open'). Use 'identity' for identity-only (active + limits).",
                ),
                ArgSpec(
                    "--detail",
                    default=None,
                    choices=["full", "summary"],
                    help=(
                        "Detail level: full or summary. Omit to inherit the read profile's "
                        "default (or 'full' when no --read-profile is set)."
                    ),
                ),
                ArgSpec(
                    "--decision-fields",
                    nargs="+",
                    help=(
                        "Decision-scoped projection for the decisions_recent section. "
                        "Space-separated decision-table columns (e.g. decision branch commit_sha lane_id created_at)."
                    ),
                ),
                ArgSpec("--decision-branch", help="Equality filter on decisions_recent.branch."),
                ArgSpec("--decision-commit-sha", help="Equality filter on decisions_recent.commit_sha."),
                ArgSpec("--decision-lane-id", help="Equality filter on decisions_recent.lane_id."),
                ArgSpec(
                    "--branch",
                    help=(
                        "Explicit caller branch for read-side task resolution. "
                        "Use from interactive linked worktrees when task_ref is omitted."
                    ),
                ),
                ArgSpec(
                    "--decision-id-prefix",
                    help="Literal prefix filter on decisions_recent.decision (e.g. 'codex_slice_complete_').",
                ),
                ArgSpec(
                    "--top-n-decisions",
                    type=int,
                    default=None,
                    help=(
                        "Limit on the decisions_recent section. Defaults to "
                        "the handoff-state limit (currently 3). Raise it when "
                        "callers — e.g. sync-task-plan-checklist — need the "
                        "full slice-complete history, not just the most "
                        "recent three rows. When --read-profile is set, this "
                        "overrides the profile's default."
                    ),
                ),
                ArgSpec(
                    "--read-profile",
                    dest="read_profile",
                    choices=["identity", "hot_summary", "review_packet", "open_items", "full_debug"],
                    help=(
                        "internal named read profile that expands to the existing "
                        "sections / detail / top_n_* knobs. Explicit lower-level "
                        "flags still override the profile."
                    ),
                ),
                ArgSpec(
                    "--response-budget-bytes",
                    dest="response_budget_bytes",
                    type=int,
                    help=(
                        "internal server-side response budget. When set, the "
                        "budget planner may lower limits/detail and omit "
                        "optional sections before fetching heavy rows. "
                        "Required sections for the active profile are never "
                        "omitted by auto_summary."
                    ),
                ),
                ArgSpec(
                    "--budget-policy",
                    dest="budget_policy",
                    choices=["warn", "auto_summary", "fail"],
                    help=(
                        "internal budget policy. Default is 'auto_summary' when "
                        "--response-budget-bytes is supplied, otherwise 'warn'. "
                        "'fail' rejects with ok=false plus a retry_with hint "
                        "when the requested shape exceeds the budget."
                    ),
                ),
                ArgSpec(
                    "--include-write-schemas",
                    dest="include_write_schemas",
                    action="store_true",
                    help=(
                        "Opt in to the limits.write.tools write-contract registry "
                        "(~13KB). Default omits the tools block; scalar write "
                        "limits remain. [T23]"
                    ),
                ),
            ],
            surface_class="query",
            entity_family="handoff_state",
        ),
        ToolEntry(
            "validate",
            validate,
            TOOL_DESCRIPTIONS["validate"],
            cli_name="validate",
            cli_args=[
                ArgSpec(
                    "--kind",
                    required=True,
                    choices=["decision_id", "write"],
                    help="Validation variant to run.",
                ),
                ArgSpec("--decision", help="kind=decision_id: identifier to preflight."),
                ArgSpec(
                    "--decision-kind",
                    help="kind=decision_id: optional required category, e.g. slice_complete.",
                ),
                ArgSpec("--tool-name", help="kind=write: MCP write tool whose registry row gates the payload."),
                ArgSpec(
                    "--payload-json",
                    dest="payload_json",
                    help="JSON-encoded MCP write payload to preflight against the registry.",
                ),
            ],
            surface_class="query",
            entity_family="handoff_state",
        ),
        # Events (1)
        ToolEntry(
            "record_event",
            record_event,
            TOOL_DESCRIPTIONS["record_event"],
            cli_name="event",
            cli_args=[
                ArgSpec("--event-kind", required=True, choices=["decision", "test_result", "blocker"]),
                ArgSpec("--event-id", help="Projection event id for idempotent replay."),
                ArgSpec("--session"),
                ArgSpec("--decision"),
                ArgSpec("--rationale"),
                ArgSpec("--input-tokens", type=int),
                ArgSpec("--output-tokens", type=int),
                ArgSpec("--total-tokens", type=int),
                ArgSpec(
                    "--changed-files",
                    nargs="+",
                    dest="changed_files",
                    help="Monorepo-relative paths touched by this slice.",
                ),
                ArgSpec("--command", dest="command", help="Test command."),
                ArgSpec("--passed", action="store_true"),
                ArgSpec("--result"),
                ArgSpec(
                    "--trace",
                    action="append",
                    dest="traces",
                    help="Raw verification trace to archive. Repeat for multiple trace payloads.",
                ),
                ArgSpec("--exit-code", type=int),
                ArgSpec("--operation", choices=["add", "resolve", "reopen"]),
                ArgSpec("--description"),
                ArgSpec("--blocker-id", type=int),
                ArgSpec("--task-ref"),
                ArgSpec("--agent", help="Actor agent override for write provenance."),
                ArgSpec("--model", help="Actor model identifier for write provenance."),
                ArgSpec(
                    "--model-label",
                    help="Optional canonical model label (validated against --model by the server).",
                ),
                ArgSpec("--reasoning-level", help="Actor reasoning level for write provenance."),
                ArgSpec("--branch", help="Actor branch override for write provenance."),
                ArgSpec("--commit-sha", help="Actor commit SHA override for write provenance."),
                ArgSpec("--lane-id", help="Actor lane id override for write provenance."),
            ],
            surface_class="action",
            entity_family="handoff_state",
        ),
        # Next actions (1)
        ToolEntry(
            "next_actions",
            next_actions,
            TOOL_DESCRIPTIONS["next_actions"],
            cli_name="next-actions",
            cli_args=[
                ArgSpec("--operation", required=True, choices=["list", "add", "update", "complete", "skip"]),
                ArgSpec("--action-id", type=int),
                ArgSpec("--text", dest="action", help="Action text (maps to handler param 'action')."),
                ArgSpec("--lane-id"),
                ArgSpec("--priority", type=int),
                ArgSpec("--status", choices=["all", "pending", "done", "skipped"]),
                ArgSpec("--limit", type=int, default=100),
                ArgSpec("--offset", type=int, default=0),
                ArgSpec("--task-ref"),
            ],
            surface_class="action",
            entity_family="handoff_state",
        ),
    ]


def review_findings(
    review: ReviewFindingsParam,
    response_budget_bytes: Annotated[
        int,
        Field(description="Hard maximum UTF-8 serialized byte size for list replies (default 16000)."),
    ] = DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES,
) -> dict:
    """Dispatch a review operation and cap list replies by serialized bytes."""
    result = _review_findings_api(review)
    operation = review.get("operation") if isinstance(review, dict) else getattr(review, "operation", None)
    if operation == "list" and isinstance(result, dict):
        return cap_review_findings_response(result, response_budget_bytes)
    return result


def _review_tool_entries() -> list[ToolEntry]:
    return [
        # Review findings (1)
        ToolEntry(
            "review_findings",
            review_findings,
            TOOL_DESCRIPTIONS["review_findings"],
            cli_name="review-findings",
            cli_args=[
                ArgSpec(
                    "--operation",
                    required=True,
                    choices=[
                        "record",
                        "batch_record",
                        "update",
                        "resolve",
                        "repair_provenance",
                        "merge",
                        "integrate",
                        "disposition",
                        "list",
                    ],
                ),
                ArgSpec("--session"),
                ArgSpec("--finding-id"),
                ArgSpec("--resolve-finding-id", action="append"),
                ArgSpec("--severity", choices=["high", "medium", "low"]),
                ArgSpec("--file-path"),
                ArgSpec("--description"),
                ArgSpec("--line-start", type=int),
                ArgSpec("--line-end", type=int),
                ArgSpec("--fix"),
                ArgSpec("--impact", choices=["blocking", "follow_up"]),
                ArgSpec("--failure-scenario"),
                ArgSpec("--impact-reason"),
                ArgSpec("--origin", choices=["introduced", "listed_open", "pre_existing"]),
                ArgSpec("--findings-json"),
                ArgSpec("--findings-file"),
                ArgSpec("--source-task-ref", dest="source_task_refs", action="append"),
                ArgSpec("--target-task-ref"),
                ArgSpec("--no-retire-sources", dest="retire_sources", action="store_false"),
                ArgSpec("--all-open", action="store_true"),
                ArgSpec("--status"),
                ArgSpec("--finding-db-id", type=int),
                ArgSpec("--resolution-notes"),
                ArgSpec("--reopen-reason"),
                ArgSpec("--verified-commit-sha"),
                ArgSpec("--verification-evidence"),
                ArgSpec("--review-mode"),
                ArgSpec("--integration-ref", default="main"),
                ArgSpec("--actor-commit-sha"),
                ArgSpec("--actor-branch"),
                ArgSpec("--limit", type=int, default=20),
                ArgSpec("--offset", type=int, default=0),
                ArgSpec("--detail", default="full", choices=["full", "summary"], help="Detail level: full or summary"),
                ArgSpec("--task-ref"),
            ],
            surface_class="action",
            entity_family="review_findings",
        ),
        # Review runs (1)
        ToolEntry(
            "review_runs",
            review_runs,
            TOOL_DESCRIPTIONS["review_runs"],
            cli_name="review-runs",
            cli_args=[
                ArgSpec("--operation", required=True, choices=["record", "list", "coverage"]),
                ArgSpec("--review-run-id"),
                ArgSpec("--session"),
                ArgSpec("--subject-path"),
                ArgSpec(
                    "--subject-kind",
                    default="task_plan",
                    choices=["task_plan", "epic", "branch", "adr", "roadmap", "other"],
                ),
                ArgSpec("--review-mode", default="planning"),
                ArgSpec("--verdict"),
                ArgSpec("--verdict-decision"),
                ArgSpec("--limit", type=int, default=20),
                ArgSpec("--offset", type=int, default=0),
                ArgSpec("--task-ref"),
            ],
            surface_class="action",
            entity_family="review_runs",
        ),
        ToolEntry(
            "terminal_guard_telemetry",
            terminal_guard_telemetry,
            TOOL_DESCRIPTIONS["terminal_guard_telemetry"],
            cli_name="terminal-guard-telemetry",
            cli_args=[
                ArgSpec("--operation", required=True, choices=["record", "list", "replay"]),
                ArgSpec("--task-ref"),
                ArgSpec("--worktree-path"),
                ArgSpec("--harness"),
                ArgSpec("--tool-name"),
                ArgSpec("--decision", choices=["ask", "block"]),
                ArgSpec("--trigger"),
                ArgSpec("--native-tool-hint"),
                ArgSpec("--command-preview"),
                ArgSpec("--policy-version"),
                ArgSpec("--policy-source"),
                ArgSpec("--fallback-source"),
                ArgSpec("--created-at"),
                ArgSpec("--spool-path"),
                ArgSpec("--limit", type=int, default=20),
                ArgSpec("--offset", type=int, default=0),
            ],
            surface_class="action",
            entity_family="handoff_state",
        ),
    ]


def _lifecycle_tool_entries() -> list[ToolEntry]:
    return [
        # Close check + integrity (1, consolidated)
        ToolEntry(
            "integrity_check",
            integrity_check,
            TOOL_DESCRIPTIONS["integrity_check"],
            cli_name="integrity-check",
            cli_args=[
                ArgSpec("--kind", required=True, choices=["working_tree", "post_merge", "close"]),
                ArgSpec("--expected-dirty", nargs="*"),
                ArgSpec("--merged-sha"),
                ArgSpec("--expected-changed-files", nargs="*", default=[]),
                ArgSpec("--task-ref"),
                ArgSpec("--allow-no-active-task", action="store_true"),
                ArgSpec("--enforce", action="store_true"),
                ArgSpec("--require-fresh-tests", action="store_true"),
                ArgSpec("--current-commit-sha"),
            ],
            surface_class="generator",
            entity_family="lifecycle",
        ),
        ToolEntry(
            "render_handoff",
            render_handoff,
            TOOL_DESCRIPTIONS["render_handoff"],
            cli_name="render-handoff",
            cli_args=[
                ArgSpec("--kind", required=True, choices=["current_task", "dashboard"]),
                ArgSpec("--task-ref", help="Task ref (only used when --kind=current_task)."),
                ArgSpec("--no-write", action="store_true"),
            ],
            surface_class="generator",
            entity_family="lifecycle",
        ),
        # Export / import / archive (3)
        ToolEntry(
            "export_handoff_state",
            export_handoff_state,
            TOOL_DESCRIPTIONS["export_handoff_state"],
            profile="extended",
            cli_name="export",
            cli_args=[
                ArgSpec("--task-ref"),
                ArgSpec("--output-path"),
                ArgSpec("--no-markdown", action="store_true"),
            ],
            surface_class="generator",
            entity_family="lifecycle",
        ),
        ToolEntry(
            "import_handoff_state",
            import_handoff_state,
            TOOL_DESCRIPTIONS["import_handoff_state"],
            profile="extended",
            cli_name="import",
            cli_args=[
                ArgSpec("--input-path", required=True),
                ArgSpec("--mode", default="merge"),
                ArgSpec("--set-active", action="store_true"),
                ArgSpec("--allow-destructive-clear", action="store_true"),
            ],
            surface_class="action",
            entity_family="lifecycle",
        ),
        ToolEntry(
            "archive",
            archive,
            TOOL_DESCRIPTIONS["archive"],
            profile="extended",
            cli_name="archive",
            cli_args=[
                ArgSpec(
                    "--operation",
                    required=True,
                    choices=["archive", "gc", "reap", "reap_scratch", "reap_done", "retention", "get"],
                ),
                ArgSpec("--task-ref"),
                ArgSpec("--notes"),
                # Deliberate CLI/library default divergence, kept per implementation note
                # [API-09]: store_true means the flagless CLI default is False, so
                # every caller that omits the flag keeps today's semantics and does
                # not reach the DELETE FROM handoff_state in archive_task_state
                # (whose own library default is clear_active_if_matches=True).
                # Do NOT "fix" this by flipping the default — 0178 revision 2 chose
                # option (b): leave the published default alone and have the
                # terminal caller (task_finish._archive) opt in by adding
                # --clear-active-if-matches to its argv. Opting a caller in is the
                # sanctioned change; changing this default is the breaking one.
                ArgSpec("--clear-active-if-matches", action="store_true"),
                ArgSpec("--prune-working-rows", action="store_true"),
                ArgSpec("--allow-destructive-clear", action="store_true"),
                ArgSpec("--cascade-maint-review", action="store_true"),
                ArgSpec("--no-tombstone-findings", dest="tombstone_findings", action="store_false"),
                ArgSpec("--apply", action="store_true"),
                ArgSpec("--no-snapshot", dest="include_snapshot", action="store_false"),
            ],
            surface_class="action",
            entity_family="lifecycle",
        ),
        ToolEntry(
            "get_verified_tests",
            get_verified_tests,
            TOOL_DESCRIPTIONS["get_verified_tests"],
            profile="extended",
            cli_name="get-verified-tests",
            cli_args=[
                ArgSpec("--task-ref"),
                ArgSpec("--lane-id"),
                ArgSpec("--branch"),
                ArgSpec("--commit-sha"),
                ArgSpec("--passed", choices=["true", "false"]),
                ArgSpec("--include-traces", action="store_true"),
                ArgSpec("--correlated-file"),
                ArgSpec("--correlation-window-minutes", type=int, default=120),
                ArgSpec("--exclude-never-passed", action="store_true"),
                ArgSpec("--limit", type=int, default=100),
                ArgSpec("--offset", type=int, default=0),
            ],
            surface_class="query",
            entity_family="handoff_state",
        ),
        ToolEntry(
            "touched_files",
            touched_files,
            TOOL_DESCRIPTIONS["touched_files"],
            profile="extended",
            cli_name="touched-files",
            cli_args=[
                ArgSpec("--operation", required=True, choices=["record", "list"]),
                ArgSpec("--file-path"),
                ArgSpec("--change-kind", choices=["edit", "add", "delete"]),
                ArgSpec("--session"),
                ArgSpec("--commit-sha"),
                ArgSpec("--task-ref"),
                ArgSpec("--limit", type=int, default=20),
                ArgSpec("--offset", type=int, default=0),
            ],
            surface_class="action",
            entity_family="handoff_state",
        ),
        ToolEntry(
            "compaction",
            compaction,
            TOOL_DESCRIPTIONS["compaction"],
            profile="extended",
            cli_name="compaction",
            cli_args=[
                ArgSpec(
                    "--operation",
                    required=True,
                    choices=["record", "get", "get_latest", "disable", "enable", "status"],
                ),
                ArgSpec("--transcript-path"),
                ArgSpec("--task-ref"),
                ArgSpec("--harness", choices=list(COMPACTION_HARNESS_INPUT_CHOICES)),
                ArgSpec("--session-id", dest="session_id"),
                ArgSpec("--use-taxonomy-expansion", action="store_true", help="Expand decisions for a compaction recording."),
                ArgSpec("--compaction-id", dest="compaction_id"),
            ],
            surface_class="action",
            entity_family="handoff_state",
        ),
        ToolEntry(
            "continuation",
            continuation,
            TOOL_DESCRIPTIONS["continuation"],
            profile="extended",
            cli_name="continuation",
            cli_args=[
                ArgSpec("--operation", required=True, choices=["save", "load", "prepare"]),
                ArgSpec("--task-ref"),
                ArgSpec("--lane-id"),
                ArgSpec("--packet-id", dest="packet_id"),
                ArgSpec(
                    "--prepared-id",
                    dest="prepared_id",
                    help="Draft id from --operation=prepare to merge on save (explicit section flags win).",
                ),
                ArgSpec("--done-do-not-redo", dest="done_do_not_redo"),
                ArgSpec("--next-actions", dest="next_actions"),
                ArgSpec("--verified-anchors", dest="verified_anchors"),
                ArgSpec("--gotchas"),
                ArgSpec(
                    "--pointers-json",
                    dest="pointers_json",
                    help=(
                        "JSON object of typed pointers for save (compaction_id, doc_refs, finding_refs, "
                        "remote_handles, canon_release)."
                    ),
                ),
            ],
            surface_class="action",
            entity_family="artifacts",
        ),
        ToolEntry(
            "retrieve_memory",
            retrieve_memory,
            TOOL_DESCRIPTIONS["retrieve_memory"],
            surface_class="query",
        ),
        ToolEntry(
            "semantic_reinjection_packet",
            semantic_reinjection_packet,
            TOOL_DESCRIPTIONS["semantic_reinjection_packet"],
            deprecated_since="0.3.48",
            profile="extended",
            cli_name="semantic-reinjection-packet",
            cli_args=[
                ArgSpec("--task-ref"),
                ArgSpec("--anchor-text", action="append", dest="anchor_texts"),
                ArgSpec("--semantic-content-budget-chars", type=int, dest="semantic_content_budget_chars"),
            ],
            surface_class="query",
            entity_family="handoff_state",
        ),
        ToolEntry(
            "find_related_prior_work",
            find_related_prior_work,
            TOOL_DESCRIPTIONS["find_related_prior_work"],
            deprecated_since="0.3.48",
            profile="extended",
            cli_name="find-related-prior-work",
            cli_args=[
                ArgSpec("--text"),
                ArgSpec("--finding-id", dest="finding_id"),
                ArgSpec("--task-ref"),
                ArgSpec("--include-task-ref", action="append", dest="include_task_refs"),
                ArgSpec("--include-plan-path", action="append", dest="include_plan_paths"),
                ArgSpec("--include-status", action="append", dest="include_statuses"),
                ArgSpec("--limit", type=int),
                ArgSpec("--min-score", type=float, dest="min_score"),
                ArgSpec(
                    "--semantic",
                    choices=["warm-only", "require", "allow-cold"],
                    default=None,
                    help=(
                        "Semantic embedding mode: warm-only (use warm sidecar/provider only, never spawn), "
                        "require (warm-only and fail with exit 4 if provider_unavailable), "
                        "or allow-cold (allow cold sidecar start within --deadline)."
                    ),
                ),
                ArgSpec(
                    "--deadline",
                    type=float,
                    default=None,
                    help="Optional deadline in seconds for semantic query execution.",
                ),
            ],
            surface_class="query",
            entity_family="handoff_state",
        ),
        # Compound tools (3)
        ToolEntry(
            "load_session",
            load_session,
            TOOL_DESCRIPTIONS["load_session"],
            cli_name="load-session",
            cli_args=[
                ArgSpec("task_ref", nargs="?"),
                ArgSpec(
                    "--sections",
                    help="Comma-separated sections for the nested state payload (e.g. 'identity').",
                ),
                ArgSpec(
                    "--detail",
                    default=None,
                    choices=["full", "summary"],
                    help="Detail level for nested state and open findings.",
                ),
                ArgSpec(
                    "--read-profile",
                    dest="read_profile",
                    choices=["identity", "hot_summary", "review_packet", "open_items", "full_debug"],
                    help="Named read profile applied across state + open_findings + touched_files.",
                ),
                ArgSpec(
                    "--response-budget-bytes",
                    dest="response_budget_bytes",
                    type=int,
                    help="Server-side compound response budget (bytes).",
                ),
                ArgSpec(
                    "--budget-policy",
                    dest="budget_policy",
                    choices=["warn", "auto_summary", "fail"],
                    help="Budget policy when a budget is active (default auto_summary).",
                ),
                ArgSpec(
                    "--include-write-schemas",
                    dest="include_write_schemas",
                    action="store_true",
                    help=(
                        "Opt in to limits.write.tools on the nested state (~13KB). "
                        "Default omits the tools registry; scalar write limits remain. [T23]"
                    ),
                ),
                ArgSpec(
                    "--top-n-touched-files",
                    dest="top_n_touched_files",
                    type=int,
                    help="Bound touched_files (0 omits the section).",
                ),
                ArgSpec(
                    "--open-findings-limit",
                    dest="open_findings_limit",
                    type=int,
                    help="Bound open_findings (0 omits the section).",
                ),
                ArgSpec(
                    "--last-injected-continuation-id",
                    dest="last_injected_continuation_id",
                    help="Dedupe key for data.continuation when the caller already injected this packet.",
                ),
            ],
            surface_class="query",
            entity_family="session",
        ),
        ToolEntry(
            "close_slice",
            close_slice,
            TOOL_DESCRIPTIONS["close_slice"],
            surface_class="action",
            entity_family="lifecycle",
        ),
        ToolEntry(
            "list_handoff_rows",
            _list_handoff_rows_tool,
            TOOL_DESCRIPTIONS["list_handoff_rows"],
            cli_name="handoff-rows",
            cli_args=[
                ArgSpec(
                    "--status",
                    dest="status_filter",
                    nargs="+",
                    help=(
                        "One or more handoff_state status values to filter by. "
                        "Use 'in_progress review blocked' for the LIVE_ACTIVE_STATUSES set. "
                        "Omit to return every non-archived row."
                    ),
                ),
                ArgSpec("--task-ref"),
                ArgSpec("--kind"),
                ArgSpec("--limit", type=int, default=_HANDOFF_ROWS_DEFAULT_LIMIT),
                ArgSpec("--offset", type=int, default=0),
                ArgSpec("--next-cursor", type=lambda value: int(value) if value.lstrip("-").isdigit() else value),
                ArgSpec(
                    "--response-budget-bytes",
                    type=int,
                    default=DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES,
                ),
            ],
            surface_class="query",
            entity_family="handoff_state",
        ),
        ToolEntry(
            "audit_decision_ids",
            audit_decision_ids,
            TOOL_DESCRIPTIONS["audit_decision_ids"],
            profile="extended",
            cli_name="audit-decisions",
            cli_args=[
                ArgSpec("--task-ref"),
                ArgSpec("--limit", type=int, default=50),
                ArgSpec(
                    "--include-categories",
                    nargs="+",
                    choices=["canonical", "legacy_slice", "malformed_slice", "freeform"],
                    dest="include_categories",
                    help="Categories to include in the violations list (default: malformed_slice freeform).",
                ),
            ],
            surface_class="query",
            entity_family="handoff_state",
        ),
    ]


def _artifact_tool_entries() -> list[ToolEntry]:
    return [
        # Artifact tools (1)
        ToolEntry(
            "artifacts",
            artifacts,
            TOOL_DESCRIPTIONS["artifacts"],
            profile="extended",
            cli_name="artifacts",
            cli_args=[
                ArgSpec("--operation", required=True, choices=["record", "search", "get", "purge"]),
                ArgSpec("--task-ref"),
                ArgSpec("--lane-id"),
                ArgSpec("--app-root"),
                ArgSpec("--source-kind"),
                ArgSpec("--source-label"),
                ArgSpec("--content-type", default="text/plain"),
                ArgSpec("--summary"),
                ArgSpec("--content-file", help="Path to a file whose contents will be used as the artifact content."),
                ArgSpec("--content", help="Artifact content as a string."),
                ArgSpec("--metadata-json"),
                ArgSpec("--query", action="append", dest="queries", help="Search term (repeatable)."),
                ArgSpec("--limit", type=int, default=10),
                ArgSpec("--offset", type=int, default=0),
                ArgSpec("--detail", default="full", choices=["full", "summary"], help="Detail level: full or summary"),
                ArgSpec("--fields", help="Comma-separated fields to keep in returned rows."),
                ArgSpec("--source-id", type=int),
                ArgSpec("--include-terms", action="store_true"),
                ArgSpec("--top-n-terms", type=int, default=10),
                ArgSpec("--older-than-days", type=int),
            ],
            surface_class="action",
            entity_family="artifacts",
        ),
        # Search (1)
        ToolEntry(
            "search_handoff",
            search_handoff,
            TOOL_DESCRIPTIONS["search_handoff"],
            profile="extended",
            cli_name="handoff-search",
            surface_class="generator",
            entity_family="handoff_state",
            cli_args=[
                ArgSpec(
                    "--query",
                    action="append",
                    dest="queries",
                    help="Search term (repeatable; multiple terms are OR-joined). At least one required.",
                ),
                ArgSpec("--task-ref", help="Scope results to a specific task."),
                ArgSpec("--lane-id", help="Scope results to a specific lane."),
                ArgSpec(
                    "--record-types",
                    nargs="+",
                    choices=["decision", "finding", "blocker", "action", "verified_test"],
                    help="Limit search to these record types (decision, finding, blocker, action, verified_test).",
                ),
                ArgSpec("--limit", type=int, default=20, help="Max results (default 20, max 100)."),
                ArgSpec("--detail", default="full", choices=["full", "summary"], help="Detail level: full or summary"),
                ArgSpec("--fields", help="Comma-separated fields to keep in each result row."),
                ArgSpec("--use-taxonomy-expansion", action="store_true", help="Search approved synonyms in the task."),
                ArgSpec(
                    "--decision-fields",
                    nargs="+",
                    help=(
                        "Decision-scoped projection. Space-separated decision-table columns to merge "
                        "onto result rows whose record_type == 'decision' (e.g. branch commit_sha "
                        "lane_id created_at). Decision-only fields are not reachable through --fields."
                    ),
                ),
                ArgSpec(
                    "--include-system",
                    action="store_true",
                    default=False,
                    dest="include_system",
                    help=(
                        "Include decision rows with decision_origin='system' in search results. "
                        "Default omits them (NULL origins still match)."
                    ),
                ),
            ],
        ),
    ]


_HANDOFF_OPS_TOOL_NAMES = frozenset(
    {
        "archive",
        "audit_decision_ids",
        "terminal_guard_telemetry",
        "touched_files",
    }
)


def _domain_tool_map() -> dict[str, list[str]]:
    """Derive family domains from their registry builders minus the ops overlay."""
    families = (
        ("task_state", _task_state_tool_entries),
        ("review", _review_tool_entries),
        ("lifecycle", _lifecycle_tool_entries),
        ("artifact", _artifact_tool_entries),
    )
    domain_map = {
        name: [entry.name for entry in builder() if entry.name not in _HANDOFF_OPS_TOOL_NAMES]
        for name, builder in families
    }
    domain_map["ops"] = sorted(_HANDOFF_OPS_TOOL_NAMES)
    return domain_map


def list_tool_domains(*, include_ops: bool = False) -> dict:
    domain_map = _domain_tool_map()
    names = list(domain_map) if include_ops else [name for name in domain_map if name != "ops"]
    boot = _PUBLISHED_BOOT_ROSTER.get()
    if boot is None:
        boot = BootRoster("all", None, False, HANDOFF_TOOL_NAMES)
    return core._envelope(
        ok=True,
        tool="list_tool_domains",
        data={
            "domains": [{"name": name, "tools": domain_map[name]} for name in names],
            "effective_policy": boot.effective_policy,
            "resolved_task_ref": boot.resolved_task_ref,
            "floor_taken": boot.floor_taken,
        },
    )


MAX_SKILL_SLUG_LENGTH = 1024
# Keep identical to workbay_orchestrator_mcp.api.MAX_SKILL_SLUG_LENGTH.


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


def activate_tool_domain(
    *, domain: str | None = None, skill_slugs: list[str] | None = None, task_ref: str | None = None
) -> dict:
    domain_map = _domain_tool_map()
    if task_ref is not None and (not isinstance(task_ref, str) or not task_ref.strip()):
        return core._envelope(
            ok=False,
            tool="activate_tool_domain",
            data={"error": "invalid_task_ref", "task_ref": task_ref},
            task_ref=task_ref if isinstance(task_ref, str) else None,
        )
    if skill_slugs is not None:
        invalid_skill_slugs = _invalid_skill_slug_entries(skill_slugs)
        if invalid_skill_slugs:
            return core._envelope(
                ok=False,
                tool="activate_tool_domain",
                data={
                    "error": "invalid_skill_slugs",
                    "invalid_skill_slugs": invalid_skill_slugs,
                    "max_length": MAX_SKILL_SLUG_LENGTH,
                },
            )
    if domain is None and not skill_slugs:
        return core._envelope(ok=False, tool="activate_tool_domain", data={"error": "empty_write"})
    if domain is not None and domain not in domain_map:
        return core._envelope(
            ok=False,
            tool="activate_tool_domain",
            data={"error": "unknown_domain", "domain": domain, "valid": list(domain_map)},
        )

    with _get_db_connection(begin_immediate=True) as conn:
        resolved_task_ref = task_ref
        if resolved_task_ref is None:
            try:
                from .shared_primitives import resolve_active_task_ref_for_hook  # noqa: PLC0415

                resolved_task_ref = resolve_active_task_ref_for_hook(conn, strict=False).task_ref
            except (ValueError, sqlite3.Error):
                resolved_task_ref = None
        live = None
        if resolved_task_ref is not None:
            placeholders = ",".join("?" for _ in LIVE_ACTIVE_STATUSES)
            live = conn.execute(
                f"SELECT 1 FROM handoff_state WHERE task_ref = ? AND status IN ({placeholders})",
                (resolved_task_ref, *LIVE_ACTIVE_STATUSES),
            ).fetchone()
        if live is None or resolved_task_ref is None:
            return core._envelope(ok=False, tool="activate_tool_domain", data={"error": "no_live_task"})

        row = conn.execute(
            "SELECT skill_slugs, activated_domains FROM task_tool_roster WHERE task_ref = ?",
            (resolved_task_ref,),
        ).fetchone()
        stored_slugs = _parse_roster_cell(row["skill_slugs"]) if row is not None else []
        if stored_slugs is None:
            return core._envelope(
                ok=False,
                tool="activate_tool_domain",
                task_ref=resolved_task_ref,
                data={"error": "invalid_roster_json", "column": "skill_slugs"},
            )
        stored_domains = _parse_roster_cell(row["activated_domains"]) if row is not None else []
        if stored_domains is None:
            return core._envelope(
                ok=False,
                tool="activate_tool_domain",
                task_ref=resolved_task_ref,
                data={"error": "invalid_roster_json", "column": "activated_domains"},
            )
        merged_slugs = _ordered_union(stored_slugs, skill_slugs or [])
        merged_domains = _ordered_union(stored_domains, [domain] if domain is not None else [])
        slug_value = (
            json.dumps(merged_slugs)
            if skill_slugs is not None or (row is not None and row["skill_slugs"] is not None)
            else None
        )
        domain_value = (
            json.dumps(merged_domains)
            if domain is not None or (row is not None and row["activated_domains"] is not None)
            else None
        )
        conn.execute(
            """
            INSERT INTO task_tool_roster (task_ref, skill_slugs, activated_domains, updated_at)
            VALUES (?, ?, ?, datetime('now'))
            ON CONFLICT(task_ref) DO UPDATE SET
                skill_slugs=excluded.skill_slugs,
                activated_domains=excluded.activated_domains,
                updated_at=excluded.updated_at
            """,
            (resolved_task_ref, slug_value, domain_value),
        )
        return core._envelope(
            ok=True,
            tool="activate_tool_domain",
            task_ref=resolved_task_ref,
            data={
                "task_ref": resolved_task_ref,
                "activated_domains": merged_domains,
                "skill_slugs": merged_slugs if slug_value is not None else None,
            },
        )


def _catalog_tool_entries() -> list[ToolEntry]:
    return [
        ToolEntry(
            "list_tool_domains",
            list_tool_domains,
            TOOL_DESCRIPTIONS["list_tool_domains"],
            surface_class="query",
            entity_family="session",
        ),
        ToolEntry(
            "activate_tool_domain",
            activate_tool_domain,
            TOOL_DESCRIPTIONS["activate_tool_domain"],
            surface_class="action",
            entity_family="session",
        ),
    ]


def _resource_view_query(tool: str, owner_repository: str, **options: Any) -> dict:
    """Public read boundary; repository scope is not caller authentication."""
    import sqlite3  # noqa: PLC0415

    from workbay_protocol.resource_lifecycle import (  # noqa: PLC0415
        Correlation,
        Owner,
        ResourceIdentity,
        WorkBayIdentity,
    )

    from . import lifecycle_resource_views as views  # noqa: PLC0415

    task_ref = options.pop("task_ref", None)
    lane_id = options.pop("lane_id", None)
    resource_kind = options.pop("resource_kind", None)
    identity = options.pop("identity", None)
    try:
        owner = Owner(repository=owner_repository)
        resource = None
        if resource_kind is not None or identity is not None:
            resource = ResourceIdentity(owner=owner, resource_kind=resource_kind, identity=identity)
        if lane_id is not None and task_ref is None:
            raise ValueError("lane_id requires task_ref")
        with views.existing_authority(get_runtime_config().db_path) as conn:
            if tool.endswith("history"):
                correlation = (
                    Correlation(workbay=WorkBayIdentity(task=task_ref, lane=lane_id)) if task_ref is not None else None
                )
                data = views.history(conn, owner=owner, resource=resource, correlation=correlation, **options)
            else:
                data = views.status(conn, owner=owner, resource=resource, task_ref=task_ref, lane_id=lane_id)
                native_task = data.get("native_task")
                if tool == "task_status" and lane_id is None and native_task is not None:
                    data["dispatch_attempts"] = _dispatch_attempt_rollup(conn, native_task["task_ref"])
    except ValueError:
        return core._envelope(
            ok=False,
            tool=tool,
            task_ref=task_ref,
            data={
                "error": "invalid_resource_query_or_response_too_large",
                "connection": "unknown",
                "caller_identity": "unverified",
            },
        )
    except (ImportError, sqlite3.Error, OSError):
        return core._envelope(
            ok=False,
            tool=tool,
            task_ref=task_ref,
            data={
                "error": "resource_authority_unavailable",
                "connection": "disconnected",
                "knowledge": "unknown",
                "caller_identity": "unverified",
            },
        )
    return core._envelope(ok=True, tool=tool, task_ref=task_ref, data=data)


def resource_history(
    owner_repository: str,
    resource_kind: str | None = None,
    identity: str | None = None,
    after_id: int = 0,
    limit: int = 25,
) -> dict:
    """Read owner-scoped immutable resource events; limit 1..100, explicit cursor."""
    return _resource_view_query(
        "resource_history",
        owner_repository,
        resource_kind=resource_kind,
        identity=identity,
        after_id=after_id,
        limit=limit,
    )


def resource_status(owner_repository: str, resource_kind: str, identity: str) -> dict:
    """Read latest recorded resource facts and registered stream freshness."""
    return _resource_view_query("resource_status", owner_repository, resource_kind=resource_kind, identity=identity)


def task_history(
    owner_repository: str,
    task_ref: str,
    lane_id: str | None = None,
    after_id: int = 0,
    limit: int = 25,
) -> dict:
    """Read durable WorkBay task/lane history without consulting target files."""
    return _resource_view_query(
        "task_history", owner_repository, task_ref=task_ref, lane_id=lane_id, after_id=after_id, limit=limit
    )


def task_status(owner_repository: str, task_ref: str, lane_id: str | None = None) -> dict:
    """Read lifecycle facts alongside the current native WorkBay task row."""
    return _resource_view_query("task_status", owner_repository, task_ref=task_ref, lane_id=lane_id)


def _dispatch_attempt_rollup(conn: sqlite3.Connection, subject_key: str) -> dict:
    # Status reads an existing authority without bootstrapping it. An old
    # authority with no attempt table cannot attest to zero attempts.
    if not conn.in_transaction:
        conn.execute("BEGIN")  # Read completeness and counts at the same snapshot.
    if (
        conn.execute("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'dispatch_attempts'").fetchone()
        is None
    ):
        return {"state": "unavailable", "reason": "dispatch_attempts_schema_missing"}
    counts = dict(
        conn.execute(
            "SELECT reason, COUNT(*) FROM dispatch_attempts WHERE subject_key = ? GROUP BY reason",
            (subject_key,),
        ).fetchall()
    )
    if review_history_unavailable(conn, subject_key):
        partial = {"known_by_reason": counts, "known_release_blocking": counts.get("real_defect", 0)} if counts else {}
        return {"state": "unavailable", "reason": "dispatch_attempt_history_unavailable", **partial}
    return {
        "state": "available",
        "by_reason": counts,
        "release_blocking": counts.get(DispatchAttemptReason.REAL_DEFECT, 0),
    }


def record_dispatch_attempt(
    *, subject_key: str, ordinal: int, lane_id: str, reason: DispatchAttemptReason, evidence_ref: str
) -> dict:
    """Record a classified failed release dispatch with its producer evidence."""
    tool = "record_dispatch_attempt"
    if (
        type(ordinal) is not int
        or not 1 <= ordinal <= 2**63 - 1
        or any(not isinstance(value, str) or not value.strip() for value in (subject_key, lane_id, evidence_ref))
    ):
        return _envelope(ok=False, tool=tool, data={"error": "invalid_dispatch_attempt_identity"})
    try:
        reason = DispatchAttemptReason(reason)
    except ValueError:
        return _envelope(ok=False, tool=tool, data={"error": "invalid_dispatch_attempt_reason"})
    try:
        with _get_db_connection(begin_immediate=True) as conn:
            task_ref = _canonical_task_ref_from_handoff(conn, subject_key)
            if task_ref is None:
                return _envelope(ok=False, tool=tool, data={"error": "unknown_dispatch_attempt_subject"})
            identity = (task_ref, ordinal, lane_id.strip())
            inserted = conn.execute(
                """INSERT INTO dispatch_attempts (subject_key, ordinal, lane_id, reason, evidence_ref)
                   VALUES (?, ?, ?, ?, ?) ON CONFLICT (subject_key, ordinal, lane_id) DO NOTHING""",
                (*identity, reason.value, evidence_ref),
            ).rowcount
            if not inserted:
                previous = conn.execute(
                    """SELECT reason, evidence_ref FROM dispatch_attempts
                       WHERE subject_key = ? AND ordinal = ? AND lane_id = ?""",
                    identity,
                ).fetchone()
                if tuple(previous) != (reason.value, evidence_ref):
                    return _envelope(
                        ok=False, tool=tool, task_ref=task_ref, data={"error": "dispatch_attempt_evidence_conflict"}
                    )
    except (OSError, sqlite3.Error, SchemaVersionMismatchError):
        return _envelope(ok=False, tool=tool, data={"error": "dispatch_attempt_authority_unavailable"})
    return _envelope(
        ok=True,
        tool=tool,
        task_ref=task_ref,
        data={
            "state": "recorded" if inserted else "replayed",
            "subject_key": task_ref,
            "ordinal": ordinal,
            "lane_id": identity[2],
            "reason": reason.value,
            "evidence_ref": evidence_ref,
        },
    )


def _resource_query_cli_entries() -> list[ToolEntry]:
    """CLI-only lifecycle query entries; built in cli.py so they stay out of the served ToolEntry AST.

    MCP reaches these queries through ``render_handoff(kind=...)``, not as tools.
    """
    from .cli import _resource_query_cli_entries as _build  # noqa: PLC0415

    return _build()


def _build_tool_registry() -> list[ToolEntry]:
    """Build the handoff MCP tool registry (called lazily after all handlers defined)."""
    return (
        _task_state_tool_entries()
        + _review_tool_entries()
        + _lifecycle_tool_entries()
        + _artifact_tool_entries()
        + _catalog_tool_entries()
    )


def _render_current_task_result(
    task_ref: str | None = None,
    write_file: bool = True,
) -> dict:
    """Render the v2 workspace-summary CURRENT_TASK.json (internal).

    The on-disk file is the workspace summary derived from per-task
    projection files; ``task_ref`` is used only to refresh that task's
    per-task projection alongside the workspace write so the summary
    reflects the caller-requested task. An explicitly supplied task_ref may
    legitimately have no handoff_state row yet; that projection is skipped.
    A configured active-task pin remains fail-closed and reports the pin
    diagnostic if its row cannot be resolved.
    """
    from .current_task_rendering import (  # noqa: PLC0415
        _render_current_task_json,
        _write_per_task_projection,
        _write_workspace_summary_current_task_json,
    )

    explicit_task_ref = task_ref is not None
    configured_pin = os.environ.get("WORKBAY_HANDOFF_ACTIVE_TASK", "").strip()
    resolved_task_ref = task_ref
    tiebreak_note: str | None = None
    tiebreak_candidates: tuple[str, ...] | None = None
    if resolved_task_ref is None:
        with core._get_db_connection() as conn:
            from .shared_primitives import resolve_active_task_ref_ex  # noqa: PLC0415

            try:
                resolution = resolve_active_task_ref_ex(conn)
            except ValueError:
                if configured_pin:
                    raise
                resolution = None
            if resolution is not None:
                resolved_task_ref = resolution.task_ref
                tiebreak_note = resolution.tiebreak_note
                tiebreak_candidates = resolution.tiebreak_candidates

    runtime = get_runtime_config()
    current_task_path = runtime.current_task_path

    if write_file:
        # Refresh the requested task's per-task projection first so the
        # workspace summary derive picks it up. Archived tasks (no live
        # handoff_state row) are skipped — the workspace summary will
        # filter them out anyway.
        if resolved_task_ref is not None:
            try:
                _write_per_task_projection(resolved_task_ref)
            except KeyError as exc:
                if configured_pin and not explicit_task_ref:
                    raise ValueError(
                        f"WORKBAY_HANDOFF_ACTIVE_TASK={configured_pin!r} does not match any handoff_state row"
                    ) from exc
                pass
        _write_workspace_summary_current_task_json(unconditional=True)
        current_task_json: str | None = None
    else:
        current_task_json = _render_current_task_json()

    artifacts = []
    if write_file:
        artifacts = [
            {"type": "current_task_md", "path": str(current_task_path), "written": True},
        ]
    return core._envelope(
        ok=True,
        tool="render_handoff",
        data={
            "task_ref": resolved_task_ref,
            "path": str(current_task_path),
            "written": write_file,
            "current_task_json": current_task_json,
            "tiebreak_note": tiebreak_note,
            "tiebreak_candidates": tiebreak_candidates,
        },
        task_ref=resolved_task_ref,
        artifacts=artifacts,
    )


def list_active_tasks() -> list[dict[str, Any]]:
    """Return every row currently in the live ``handoff_state`` table.

    Each dict carries ``task_ref``, ``status``, ``target_branch``,
    ``target_worktree_path``, ``updated_at``, and ``revision``. Archived
    tasks are excluded; use ``get_archived_task`` for those.

    This is the public, schema-stable path for tooling that needs to
    enumerate live tasks (e.g. maintenance archival of stale ``MAINT-*``
    rows) without dropping to raw ``sqlite3`` queries (see rg-018).
    """
    rows: list[dict[str, Any]] = []
    with core._get_db_connection() as conn:
        for raw in conn.execute(
            "SELECT task_ref, status, target_branch, target_worktree_path, updated_at, revision "
            "FROM handoff_state ORDER BY updated_at DESC, task_ref ASC"
        ).fetchall():
            rows.append(
                {
                    "task_ref": raw["task_ref"],
                    "status": raw["status"],
                    "target_branch": raw["target_branch"],
                    "target_worktree_path": raw["target_worktree_path"],
                    "updated_at": raw["updated_at"],
                    "revision": raw["revision"],
                }
            )
    return rows


_HANDOFF_ROWS_DEFAULT_LIMIT = 100
_HANDOFF_ROWS_MAX_LIMIT = 500
_HANDOFF_ROWS_MIN_BUDGET_BYTES = 256


def _handoff_rows_error(
    error_type: str,
    message: str,
    *,
    did_you_mean: list[str] | None = None,
) -> dict:
    error: dict[str, object] = {"type": error_type, "message": message}
    if did_you_mean:
        error["did_you_mean"] = did_you_mean
    return _envelope(ok=False, tool="list_handoff_rows", data={"error": error}, entity="handoff_state")


def _legacy_list_handoff_rows(status_filter: list[str] | None, exclude_archived: bool) -> list[dict[str, Any]] | dict:
    """Keep the Python helper's historical list return for unpaged callers."""
    if not exclude_archived:
        return _handoff_rows_error(
            "unsupported_filter",
            "Archived rows are stored separately; use archive(operation='get', task_ref=...).",
            did_you_mean=["archive(operation='get', task_ref=...)"],
        )
    status_values: set[str] | None = None
    if status_filter:
        status_values = set()
        for status in status_filter:
            if status == "active":
                status_values.update(LIVE_ACTIVE_STATUSES)
            elif status in HANDOFF_ACTIVE_STATUSES:
                status_values.add(status)
            else:
                return _handoff_rows_error(
                    "invalid_filter",
                    f"Invalid status filter value: {status!r}.",
                    did_you_mean=sorted(HANDOFF_ACTIVE_STATUSES),
                )

    with core._get_db_connection() as conn:
        if status_values:
            ordered_statuses = sorted(status_values)
            placeholders = ",".join(["?"] * len(ordered_statuses))
            cursor = conn.execute(
                "SELECT task_ref, status, target_branch, target_worktree_path, "
                "task_plan_path, updated_at, revision "
                f"FROM handoff_state WHERE status IN ({placeholders}) "
                "ORDER BY updated_at DESC, task_ref ASC",
                ordered_statuses,
            )
        elif status_values == set():
            cursor = conn.execute(
                "SELECT task_ref, status, target_branch, target_worktree_path, "
                "task_plan_path, updated_at, revision FROM handoff_state WHERE 1 = 0"
            )
        else:
            cursor = conn.execute(
                "SELECT task_ref, status, target_branch, target_worktree_path, "
                "task_plan_path, updated_at, revision "
                "FROM handoff_state ORDER BY updated_at DESC, task_ref ASC"
            )
        return [
            {
                "task_ref": raw["task_ref"],
                "status": raw["status"],
                "target_branch": raw["target_branch"],
                "target_worktree_path": raw["target_worktree_path"],
                "task_plan_path": raw["task_plan_path"],
                "updated_at": raw["updated_at"],
                "revision": raw["revision"],
            }
            for raw in cursor.fetchall()
        ]


def _list_handoff_rows_page(
    *,
    status_filter: list[str] | None = None,
    exclude_archived: bool = True,
    include_archived: bool | None = None,
    task_ref: str | None = None,
    kind: str | None = None,
    query: str | None = None,
    request: dict[str, object] | str | None = None,
    status: str | None = None,
    limit: int = _HANDOFF_ROWS_DEFAULT_LIMIT,
    offset: int = 0,
    next_cursor: int | str | None = None,
    response_budget_bytes: int | None = DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES,
) -> dict:
    """Return one bounded page of live handoff rows with a snapshot keyset cursor."""
    import base64
    import binascii

    if include_archived is True or not exclude_archived:
        return _handoff_rows_error(
            "unsupported_filter",
            "Archived rows are stored separately and cannot be included in list_handoff_rows.",
            did_you_mean=["exclude_archived=True", "archive(operation='get', task_ref=...)"],
        )
    if query is not None:
        return _handoff_rows_error(
            "unsupported_filter",
            "list_handoff_rows does not search row contents; filter by task_ref, kind, or status_filter.",
            did_you_mean=["task_ref", "kind", "status_filter"],
        )
    if request is not None:
        requested_kind = request.get("kind") if isinstance(request, dict) else None
        suggestions = {
            "findings": ["review_findings(review={'operation': 'list'})"],
            "decisions": ["get_handoff_state(sections='decisions_recent')", "search_handoff"],
            "lanes": ["list_lanes"],
        }.get(str(requested_kind).lower(), ["status_filter", "task_ref", "kind"])
        return _handoff_rows_error(
            "unsupported_request",
            "list_handoff_rows accepts filters directly; it does not accept a query request object.",
            did_you_mean=suggestions,
        )
    if status is not None:
        if status_filter is not None:
            return _handoff_rows_error(
                "conflicting_filters",
                "Pass status or status_filter, not both.",
                did_you_mean=["status_filter"],
            )
        status_filter = [status]
    if include_archived not in (None, False):
        return _handoff_rows_error("invalid_filter", "include_archived must be a boolean.")

    cursor_data = None
    if isinstance(next_cursor, str):
        try:
            cursor_data = json.loads(base64.b64decode(next_cursor, altchars=b"-_", validate=True))
            if (
                not isinstance(cursor_data, dict)
                or type(cursor_data.get("v")) is not int
                or cursor_data["v"] != 2
                or any(
                    not isinstance(cursor_data.get(key), str) or not cursor_data[key]
                    for key in ("updated_at", "task_ref", "high_water", "snapshot_fingerprint")
                )
                or cursor_data["updated_at"] > cursor_data["high_water"]
            ):
                raise ValueError("Invalid cursor fields")
        except (ValueError, UnicodeError, binascii.Error):
            return _handoff_rows_error("invalid_cursor", "Malformed list_handoff_rows cursor.")
        offset = 0
    elif next_cursor is not None:
        if type(next_cursor) is not int:
            return _handoff_rows_error("invalid_cursor", "Cursor must be a token or integer offset.")
        offset = next_cursor
    offset = max(0, int(offset))
    limit = max(1, min(int(limit), _HANDOFF_ROWS_MAX_LIMIT))
    if response_budget_bytes is None:
        response_budget_bytes = DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES
    if response_budget_bytes < _HANDOFF_ROWS_MIN_BUDGET_BYTES:
        return _handoff_rows_error(
            "invalid_response_budget",
            f"response_budget_bytes must be at least {_HANDOFF_ROWS_MIN_BUDGET_BYTES}.",
        )

    normalized_task_ref = task_ref.strip() if isinstance(task_ref, str) else None
    if task_ref is not None and not normalized_task_ref:
        return _handoff_rows_error("invalid_filter", "task_ref must not be empty.", did_you_mean=["task_ref"])

    status_values: set[str] | None = None
    if status_filter:
        status_values = set()
        for status in status_filter:
            if status == "active":
                status_values.update(LIVE_ACTIVE_STATUSES)
            elif status in HANDOFF_ACTIVE_STATUSES:
                status_values.add(status)
            else:
                return _handoff_rows_error(
                    "invalid_filter",
                    f"Unknown handoff status {status!r}.",
                    did_you_mean=(
                        ["in_progress", "review", "blocked"] if status == "active" else sorted(HANDOFF_ACTIVE_STATUSES)
                    ),
                )

    if kind is not None:
        normalized_kind = kind.strip().lower()
        if normalized_kind in {"task", "handoff", "handoff_state"}:
            kind_statuses: set[str] | None = None
        elif normalized_kind == "active":
            kind_statuses = set(LIVE_ACTIVE_STATUSES)
        elif normalized_kind in HANDOFF_ACTIVE_STATUSES:
            kind_statuses = {normalized_kind}
        else:
            kind_suggestions = {
                "findings": ["review_findings(review={'operation': 'list'})"],
                "decisions": ["get_handoff_state(sections='decisions_recent')", "search_handoff"],
                "lanes": ["list_lanes"],
            }.get(normalized_kind, ["task", "active", *sorted(HANDOFF_ACTIVE_STATUSES)])
            return _handoff_rows_error(
                "invalid_filter",
                f"Unknown handoff row kind {kind!r}.",
                did_you_mean=kind_suggestions,
            )
        if kind_statuses is not None:
            status_values = kind_statuses if status_values is None else status_values & kind_statuses

    where_parts: list[str] = []
    params: list[object] = []
    if normalized_task_ref is not None:
        where_parts.append("task_ref = ?")
        params.append(normalized_task_ref)
    if status_values is not None:
        if status_values:
            placeholders = ",".join("?" for _ in sorted(status_values))
            where_parts.append(f"status IN ({placeholders})")
            params.extend(sorted(status_values))
        else:
            where_parts.append("1 = 0")
    where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ""
    select_columns = "task_ref, status, target_branch, target_worktree_path, task_plan_path, updated_at, revision"
    with core._get_db_connection() as conn:
        # Count, high-water mark, and rows must come from the same SQLite snapshot.
        conn.execute("BEGIN")
        stats = conn.execute(
            f"SELECT COUNT(*), MAX(updated_at) FROM handoff_state {where_sql}", tuple(params)
        ).fetchone()
        total_matching, current_high_water = int(stats[0]), stats[1]
        fingerprint_where_sql = where_sql
        fingerprint_params = tuple(params)
        snapshot_fingerprint: str | None = None

        def _get_snapshot_fingerprint() -> str:
            nonlocal snapshot_fingerprint
            if snapshot_fingerprint is None:
                digest = hashlib.sha256()
                digest.update(b"[")
                row_count = 0
                fingerprint_rows = conn.execute(
                    "SELECT task_ref, status, revision, updated_at "
                    f"FROM handoff_state {fingerprint_where_sql} ORDER BY task_ref ASC",
                    fingerprint_params,
                )
                while True:
                    batch = fingerprint_rows.fetchmany(256)
                    if not batch:
                        break
                    for raw in batch:
                        if row_count:
                            digest.update(b",")
                        row_json = json.dumps(
                            [raw["task_ref"], raw["status"], raw["revision"], raw["updated_at"]],
                            ensure_ascii=False,
                            separators=(",", ":"),
                        )
                        digest.update(row_json.encode("utf-8"))
                        row_count += 1
                digest.update(b"]")
                snapshot_fingerprint = digest.hexdigest()
            return snapshot_fingerprint

        high_water = cursor_data["high_water"] if cursor_data else current_high_water
        high_water_invalidated = bool(cursor_data and current_high_water and current_high_water > high_water)
        snapshot_invalidated = False
        if cursor_data:
            snapshot_invalidated = high_water_invalidated or (
                _get_snapshot_fingerprint() != cursor_data["snapshot_fingerprint"]
            )
        if cursor_data:
            where_parts.append("(updated_at < ? OR (updated_at = ? AND task_ref > ?))")
            params.extend((cursor_data["updated_at"], cursor_data["updated_at"], cursor_data["task_ref"]))
            where_sql = f"WHERE {' AND '.join(where_parts)}"
        rows = [
            {
                "task_ref": raw["task_ref"],
                "status": raw["status"],
                "target_branch": raw["target_branch"],
                "target_worktree_path": raw["target_worktree_path"],
                "task_plan_path": raw["task_plan_path"],
                "updated_at": raw["updated_at"],
                "revision": raw["revision"],
            }
            for raw in conn.execute(
                f"SELECT {select_columns} FROM handoff_state {where_sql} "
                "ORDER BY updated_at DESC, task_ref ASC LIMIT ? OFFSET ?",
                (*params, limit + 1, offset),
            ).fetchall()
        ]

        if (
            not cursor_data
            and total_matching == 0
            and normalized_task_ref is None
            and status_values is None
            and kind is None
        ):
            return _envelope(ok=True, tool="list_handoff_rows", data={"rows": []}, entity="handoff_state")

        def _page_envelope(page_rows: list[dict[str, Any]]) -> dict:
            has_more = len(rows) > len(page_rows)
            token = None
            if has_more and page_rows:
                last = page_rows[-1]
                token = base64.urlsafe_b64encode(
                    json.dumps(
                        {
                            "v": 2,
                            "updated_at": last["updated_at"],
                            "task_ref": last["task_ref"],
                            "high_water": high_water,
                            "snapshot_fingerprint": _get_snapshot_fingerprint(),
                        },
                        separators=(",", ":"),
                    ).encode()
                ).decode()
            return _envelope(
                ok=True,
                tool="list_handoff_rows",
                data={
                    "rows": page_rows,
                    "returned": len(page_rows),
                    "total_matching": total_matching,
                    "has_more": has_more,
                    "truncated": has_more,
                    "next_cursor": token,
                    "snapshot_invalidated": snapshot_invalidated,
                    "response_budget_bytes": response_budget_bytes,
                    "filters": {
                        "task_ref": normalized_task_ref,
                        "kind": kind,
                        "status_filter": sorted(status_values) if status_values is not None else None,
                        "limit": limit,
                        "offset": offset,
                    },
                },
                task_ref=normalized_task_ref,
                entity="handoff_state",
            )

        for returned_count in range(min(len(rows), limit), 0 if rows else -1, -1):
            candidate = _page_envelope(rows[:returned_count])
            serialized_bytes = len(json.dumps(candidate, default=str, ensure_ascii=False).encode("utf-8"))
            if serialized_bytes <= response_budget_bytes:
                return candidate
        return _envelope(
            ok=False,
            tool="list_handoff_rows",
            data={"error": {"type": "response_budget_too_small"}},
            entity="handoff_state",
        )


def list_handoff_rows(
    status_filter: list[str] | None = None,
    exclude_archived: bool = True,
    *,
    include_archived: bool | None = None,
    task_ref: str | None = None,
    kind: str | None = None,
    query: str | None = None,
    request: dict[str, object] | str | None = None,
    status: str | None = None,
    limit: int | None = None,
    offset: int = 0,
    next_cursor: int | str | None = None,
    response_budget_bytes: int | None = None,
    **unknown_kwargs: object,
) -> list[dict[str, Any]] | dict:
    """Enumerate handoff rows; paged calls return a byte-capped v2 envelope.

    No-argument and status-only Python calls retain their historical list
    result. The MCP tool uses the explicit paged handler below so every wire
    response includes truncation and cursor metadata.
    """
    if unknown_kwargs:
        return _unknown_argument_envelope(
            tool="list_handoff_rows",
            argument=sorted(unknown_kwargs)[0],
            allowed_arguments=(
                "status_filter",
                "exclude_archived",
                "include_archived",
                "task_ref",
                "kind",
                "query",
                "request",
                "status",
                "limit",
                "offset",
                "next_cursor",
                "response_budget_bytes",
            ),
            aliases={"include_archived": "exclude_archived"},
        )
    legacy_call = (
        include_archived is None
        and task_ref is None
        and kind is None
        and query is None
        and request is None
        and status is None
        and limit is None
        and offset == 0
        and next_cursor is None
        and response_budget_bytes is None
    )
    if legacy_call:
        return _legacy_list_handoff_rows(status_filter, exclude_archived)
    return _list_handoff_rows_page(
        status_filter=status_filter,
        exclude_archived=exclude_archived,
        include_archived=include_archived,
        task_ref=task_ref,
        kind=kind,
        query=query,
        request=request,
        status=status,
        limit=limit if limit is not None else _HANDOFF_ROWS_DEFAULT_LIMIT,
        offset=offset,
        next_cursor=next_cursor,
        response_budget_bytes=response_budget_bytes,
    )


def _list_handoff_rows_tool(
    status_filter: Annotated[
        list[str] | None,
        Field(description="Optional status filter; 'active' selects in_progress, review, and blocked."),
    ] = None,
    exclude_archived: bool = True,
    include_archived: bool | None = None,
    task_ref: str | None = None,
    kind: Annotated[
        str | None,
        Field(description="Row kind/status filter: task, handoff, handoff_state, active, or a handoff status."),
    ] = None,
    query: str | None = None,
    request: dict[str, object] | str | None = None,
    status: str | None = None,
    limit: Annotated[
        int,
        Field(description="Maximum rows for this page; values are clamped to 1..500."),
    ] = _HANDOFF_ROWS_DEFAULT_LIMIT,
    offset: Annotated[int, Field(description="Zero-based page offset; next_cursor can resume the next page.")] = 0,
    next_cursor: Annotated[
        int | str | None,
        Field(description="Opaque snapshot cursor from the previous page; legacy integer offsets are accepted."),
    ] = None,
    response_budget_bytes: Annotated[
        int,
        Field(description="Hard maximum UTF-8 serialized byte size (default 16000)."),
    ] = DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES,
) -> dict:
    return _list_handoff_rows_page(
        status_filter=status_filter,
        exclude_archived=exclude_archived,
        include_archived=include_archived,
        task_ref=task_ref,
        kind=kind,
        query=query,
        request=request,
        status=status,
        limit=limit,
        offset=offset,
        next_cursor=next_cursor,
        response_budget_bytes=response_budget_bytes,
    )


def _render_dashboard_result(write_file: bool = True, *, full: bool = False) -> dict:
    from .dashboard_rendering import generate_dashboard_md as _generate  # noqa: PLC0415

    result = _generate(write_file=write_file, full=full)
    result["tool"] = "render_handoff"
    return result


def render_handoff(
    kind: Annotated[
        Literal[
            "current_task",
            "dashboard",
            "plan_checklist",
            "resource_history",
            "resource_status",
            "task_history",
            "task_status",
        ],
        Field(
            description=(
                "Which handoff surface to render. 'current_task' writes CURRENT_TASK.json "
                "for the requested (or active) task; 'dashboard' writes DASHBOARD.txt — "
                "the cross-task observatory view. Resource/task history/status kinds are bounded reads."
            )
        ),
    ],
    task_ref: Annotated[
        str | None,
        Field(
            description=(
                "Task reference for current_task and task history/status queries. "
                "Defaults to the active task when omitted."
            )
        ),
    ] = None,
    write_file: Annotated[
        bool,
        Field(description="Write the rendered artifact to disk. Defaults to True."),
    ] = True,
    source: Annotated[str | None, Field(description="Optional caller source for orientation-read telemetry.")] = None,
    session: Annotated[
        str | None, Field(description="Optional caller session id for orientation-read telemetry.")
    ] = None,
    full: Annotated[
        bool,
        Field(description="Only used when kind='dashboard'. Include done and archived task history."),
    ] = False,
    owner_repository: Annotated[
        str | None, Field(description="Registered owner namespace; required for resource/task queries.")
    ] = None,
    resource_kind: Annotated[
        str | None, Field(description="Resource kind for resource history/status queries.")
    ] = None,
    identity: Annotated[
        str | None, Field(description="Exact registered resource identity; never opened as a file.")
    ] = None,
    lane_id: Annotated[str | None, Field(description="Optional WorkBay lane scope for task queries.")] = None,
    after_id: Annotated[int, Field(strict=True, ge=0, description="Exclusive history sequence cursor.")] = 0,
    limit: Annotated[int, Field(strict=True, ge=1, le=100, description="History page size, 1..100.")] = 25,
) -> dict:
    """Render native handoff surfaces or query bounded lifecycle history/status."""
    if kind in {"resource_history", "resource_status", "task_history", "task_status"}:
        if owner_repository is None or (kind.startswith("task_") and task_ref is None):
            return core._envelope(
                ok=False,
                tool="render_handoff",
                task_ref=task_ref,
                data={"error": "owner_repository_and_query_identity_required", "connection": "unknown"},
            )
        return _resource_view_query(
            kind,
            owner_repository,
            task_ref=task_ref if kind.startswith("task_") else None,
            lane_id=lane_id,
            resource_kind=resource_kind,
            identity=identity,
            **({"after_id": after_id, "limit": limit} if kind.endswith("history") else {}),
        )
    if kind == "current_task":
        try:
            result = _render_current_task_result(
                task_ref=task_ref,
                write_file=write_file,
            )
        except ValueError as exc:
            return core._envelope(
                ok=False,
                tool="render_handoff",
                task_ref=task_ref,
                data={"error": str(exc)},
            )
    elif kind == "dashboard":
        result = _render_dashboard_result(write_file=write_file, full=full)
    elif kind == "plan_checklist":
        from .plan_checklist_rendering import render_plan_checklist  # noqa: PLC0415

        if not task_ref:
            return core._envelope(
                ok=False, tool="render_handoff", data={"error": "task_ref required for plan_checklist"}
            )
        result = render_plan_checklist(task_ref)
    else:  # pragma: no cover - pydantic rejects unknown kinds at boundary.
        raise ValueError(f"Unknown render_handoff kind: {kind!r}")
    record_orientation_read_once(
        tool="render_handoff",
        task_ref=str(result.get("task_ref") or task_ref or ""),
        resolution_outcome="explicit" if task_ref is not None else "resolved",
        source=source,
        session=session,
        read_profile=kind,
    )
    return result


def _normalize_handler_result(tool: str, result: object) -> object:
    """Normalize non-dict MCP handler returns into the v2 envelope shape."""

    if isinstance(result, (dict, BaseModel)):
        return result
    if isinstance(result, list):
        return core._envelope(ok=True, tool=tool, data={"rows": result})
    if isinstance(result, str) or result is None:
        return core._envelope(ok=True, tool=tool, data={"result": result})
    raise TypeError(f"{tool} returned unsupported MCP result type: {type(result).__name__}")


def _extract_write_selector(tool_name: str, args: tuple, kwargs: dict) -> str | None:
    """Best-effort sub-operation value (``operation``/``event_kind``) for a call.

    Multiplexed tools carry their selector either as a top-level kwarg or
    inside a payload dict/model; scan both. Returns None when the tool has
    no selector or the value is not present/stringy.
    """
    from .write_contracts import get_write_contract  # noqa: PLC0415

    contract = get_write_contract(tool_name)
    if contract is None:
        return None
    selector = contract.selector_field
    if selector is None and "operation" in contract.required:
        selector = "operation"
    if selector is None:
        return None
    direct = kwargs.get(selector)
    if isinstance(direct, str):
        return direct
    for value in (*args, *kwargs.values()):
        if isinstance(value, dict):
            found = value.get(selector)
        elif isinstance(value, BaseModel):
            found = getattr(value, selector, None)
        else:
            continue
        if isinstance(found, str):
            return found
    return None


def _maybe_capture_write_rejection(tool_name: str, result: object, *, sub_operation: str | None = None) -> None:
    """Self-capture an ok:false write-tool envelope as ``mcp_write_rejected``.

    implementation note of implementation note (internal). Only tools with a
    ``write_contracts`` registry row count as writes — ok:false from a
    read tool is not a write rejection — and read-only sub-operations of
    multiplexed tools (``artifacts.get``, ``review_findings.list``, …)
    are excluded the same way (review finding REV-A-001).
    ``capture_write_rejection`` owns the dedup window, re-entrancy
    guard, and never-fail guarantee, so the caller-visible response is
    returned unchanged regardless.
    """
    from .write_contracts import (  # noqa: PLC0415
        READ_ONLY_OPERATIONS,
        READ_ONLY_TOOLS,
        get_write_contract,
    )

    if not isinstance(result, dict) or result.get("ok") is not False:
        return
    if get_write_contract(tool_name) is None:
        return
    if tool_name in READ_ONLY_TOOLS:
        return
    if sub_operation is not None and sub_operation in READ_ONLY_OPERATIONS.get(tool_name, frozenset()):
        return
    data = result.get("data")
    # Registry-wide structured-rejection wrapper (internal): residual
    # unclassified rejections get the default {violated, expected, example, rule_id}
    # envelope so telemetry + callers never see bare prose alone.
    if isinstance(data, dict):
        from .structured_rejections import ensure_structured_rejection_data  # noqa: PLC0415

        structured = ensure_structured_rejection_data(tool_name, data)
        if structured is not data:
            data = structured
            result["data"] = data
    summary: object = None
    if isinstance(data, dict):
        summary = data.get("error") or data.get("state_error") or data.get("violated")
        if summary is None and isinstance(data.get("errors"), list):
            summary = "; ".join(str(item) for item in data["errors"][:5])
    if not isinstance(summary, str) or not summary.strip():
        summary = f"{tool_name} write rejected"
    scope = result.get("scope")
    task_ref = scope.get("task_ref") if isinstance(scope, dict) else None
    # Prefer the envelope's specific handler name (e.g. merge_review_findings)
    # over the coarse registered tool name for implementation note cluster precision
    # (review finding REV-A-002); fall back to tool.sub_operation.
    envelope_tool = result.get("tool")
    if isinstance(envelope_tool, str) and envelope_tool and envelope_tool != tool_name:
        captured_tool = envelope_tool
    elif sub_operation is not None:
        captured_tool = f"{tool_name}.{sub_operation}"
    else:
        captured_tool = tool_name
    capture_write_rejection(
        tool_name=captured_tool,
        summary=summary,
        task_ref=task_ref if isinstance(task_ref, str) else None,
    )


# The read tools whose MCP tool-boundary invocations count as orientation
# reads. Internal/in-process calls to these functions (and every non-read tool)
# run outside the boundary and record nothing.
_ORIENTATION_READ_TOOL_NAMES = frozenset(
    {
        "get_handoff_state",
        "load_session",
        "render_handoff",
        "semantic_reinjection_packet",
        "find_related_prior_work",
    }
)


def _wrapped_handler_in_orientation_boundary(
    entry_name: str, handler: Callable[..., object], args: tuple, kwargs: dict
) -> object:
    """Invoke ``handler`` inside the orientation-read boundary for read tools.

    Only the registered read tools mark the boundary; every other tool
    (and the internal reads those tools trigger, e.g. ``close_slice`` ->
    ``render_handoff``) runs with the boundary OFF so no telemetry is recorded.
    """
    if entry_name in _ORIENTATION_READ_TOOL_NAMES:
        with orientation_read_boundary():
            return handler(*args, **kwargs)
    return handler(*args, **kwargs)


_PUBLISHED_BOOT_ROSTER: ContextVar[BootRoster | None] = ContextVar("handoff_published_boot_roster", default=None)

_MCP_CONTENT_CARRIER_ENV = "WORKBAY_HANDOFF_MCP_CONTENT_CARRIER"
_MCP_CONTENT_CARRIER_BOTH = "both"
_MCP_CONTENT_CARRIER_STRUCTURED = "structured"
# Kept in sync with tests/baselines/mcp_content_carrier_probe_matrix.json.
_PROVEN_STRUCTURED_CONTENT_HARNESSES = frozenset({"codex"})
MCPContentCarrier = Literal["both", "structured"]


def _resolve_mcp_content_carrier(content_carrier: str | None = None) -> MCPContentCarrier:
    """Resolve the registration-time MCP result-carrier policy.

    An explicit argument takes precedence over WORKBAY_HANDOFF_MCP_CONTENT_CARRIER.
    An unset or blank environment value defaults to ``both``, which sends JSON
    text and structured content for compatibility with text-only clients.
    A harness proven to consume structured content can request ``structured``
    to replace the duplicate JSON text with a short pointer. All other
    harnesses, including unspecified ones, require ``both``.
    """
    raw = (
        content_carrier
        if content_carrier is not None
        else resolve_env_alias(_MCP_CONTENT_CARRIER_ENV, default=_MCP_CONTENT_CARRIER_BOTH)
    )
    if not isinstance(raw, str):
        raise ValueError(f"{_MCP_CONTENT_CARRIER_ENV} must be 'both' or 'structured'; got {raw!r}")
    normalized = raw.strip().lower()
    if normalized not in {_MCP_CONTENT_CARRIER_BOTH, _MCP_CONTENT_CARRIER_STRUCTURED}:
        raise ValueError(f"{_MCP_CONTENT_CARRIER_ENV} must be 'both' or 'structured'; got {raw!r}")
    harness = os.environ.get("WORKBAY_HARNESS", "").strip().lower()
    if normalized == _MCP_CONTENT_CARRIER_STRUCTURED and harness not in _PROVEN_STRUCTURED_CONTENT_HARNESSES:
        _log.warning(
            "%s=structured requires a harness proven to read structuredContent. WORKBAY_HARNESS=%r uses both.",
            _MCP_CONTENT_CARRIER_ENV,
            harness,
        )
        return _MCP_CONTENT_CARRIER_BOTH
    return cast(MCPContentCarrier, normalized)


def _structured_only_result(result: object) -> object:
    if isinstance(result, ToolResult):
        if result.structured_content is None:
            return result
        return ToolResult(
            content=[TextContent(type="text", text=STRUCTURED_CARRIER_TEXT_STUB)],
            structured_content=result.structured_content,
            meta=result.meta,
            is_error=result.is_error,
        )
    if isinstance(result, BaseModel):
        result = result.model_dump(mode="json")
    if isinstance(result, dict):
        return ToolResult(
            content=[TextContent(type="text", text=STRUCTURED_CARRIER_TEXT_STUB)],
            structured_content=result,
        )
    return result


def _wrap_structured_only_result(handler: Callable[..., Any]) -> Callable[..., Any]:
    """Return an MCP-only wrapper that replaces duplicate JSON with a pointer.

    ``ToolResult`` is FastMCP's public result type. Returning it from a
    registration wrapper bypasses the library's automatic ``_convert_to_content``
    call while preserving the handler signature and generated output schema.
    Preserve whether the handler is synchronous or asynchronous so completion
    precedes conversion and synchronous handlers keep worker-thread execution.
    """
    signature = inspect.signature(handler)

    if inspect.iscoroutinefunction(handler):

        @functools.wraps(handler)
        async def _wrapped(*args: object, **kwargs: object) -> object:
            return _structured_only_result(await handler(*args, **kwargs))

    else:

        @functools.wraps(handler)
        def _wrapped(*args: object, **kwargs: object) -> object:
            return _structured_only_result(handler(*args, **kwargs))

    _wrapped.__signature__ = signature  # type: ignore[attr-defined]
    return _wrapped


def _bind_registered_content_carrier(
    handler: Callable[..., Any],
    content_carrier: MCPContentCarrier,
    *,
    convert_result: Callable[[Any], ToolResult],
) -> Callable[..., Any]:
    """Verify final counters at the completed, registration-specific boundary.

    No ambient carrier state crosses awaits or worker dispatch. A stale stamp
    is repaired by the same bounded fixed-point helper used by load_session,
    then checked against the actual CallToolResult and the conservative cap.
    """
    from mcp.types import CallToolResult

    signature = inspect.signature(handler)

    def _wire_bytes(converted: ToolResult) -> int:
        wire = CallToolResult(
            content=converted.content,
            structuredContent=converted.structured_content,
            isError=converted.is_error,
            _meta=converted.meta,
        )
        return len(wire.model_dump_json(by_alias=True, exclude_none=True).encode("utf-8"))

    def _finalize(result: object) -> object:
        converted = convert_result(result)
        payload = converted.structured_content
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            return result
        counters = [data[key] for key in ("truncation", "read_budget") if isinstance(data.get(key), dict)]
        # Early refusals and unrelated tools do not publish final byte counters.
        if not any("final_bytes" in counter for counter in counters):
            return result
        emitted_bytes = _wire_bytes(converted)
        if any(counter.get("final_bytes") != emitted_bytes for counter in counters):

            def _rebuild_result() -> object:
                if not isinstance(result, ToolResult):
                    return payload
                # Only the dual carrier embeds counters in its text.
                return ToolResult(
                    content=converted.content if content_carrier == _MCP_CONTENT_CARRIER_STRUCTURED else payload,
                    structured_content=payload,
                    meta=converted.meta,
                    is_error=converted.is_error,
                )

            read_budget_module._stamp_final_bytes(
                payload, measure_bytes=lambda: _wire_bytes(convert_result(_rebuild_result()))
            )
            result = _rebuild_result()
            emitted_bytes = _wire_bytes(convert_result(result))
            if any(counter.get("final_bytes") != emitted_bytes for counter in counters):
                raise ValueError("Final response byte metadata did not converge after 3 passes.")
        read_budget = data.get("read_budget")
        budget = read_budget.get("requested_bytes") if isinstance(read_budget, dict) else None
        if isinstance(budget, int):
            capped_bytes = max(emitted_bytes, read_budget_module.mcp_transport_envelope_bytes(payload))
            if capped_bytes > budget:
                raise ValueError(
                    f"response_budget_bytes={budget} cannot fit final compound shape ({capped_bytes} bytes)."
                )
        return result

    if inspect.iscoroutinefunction(handler):

        @functools.wraps(handler)
        async def _wrapped(*args: object, **kwargs: object) -> object:
            return _finalize(await handler(*args, **kwargs))

    else:

        @functools.wraps(handler)
        def _wrapped(*args: object, **kwargs: object) -> object:
            return _finalize(handler(*args, **kwargs))

    _wrapped.__signature__ = signature  # type: ignore[attr-defined]
    return _wrapped


def _wrap_branch_mismatch_for_mcp(
    entry: ToolEntry, handler_override: Callable[..., Any] | None = None
) -> Callable[..., object]:
    """Return an MCP-only wrapper that normalizes typed connect/write refusals."""

    handler = handler_override or entry.handler
    signature = inspect.signature(handler)

    @functools.wraps(handler)
    def _wrapped(*args: object, **kwargs: object) -> object:
        try:
            result = _normalize_handler_result(
                entry.name, _wrapped_handler_in_orientation_boundary(entry.name, handler, args, kwargs)
            )
        except BranchMismatchError as exc:
            result = core._envelope(
                ok=False,
                tool=entry.name,
                task_ref=exc.task_ref,
                data={
                    "error": str(exc),
                    "task_ref": exc.task_ref,
                    "expected_branch": exc.expected_branch,
                    "actual_branch": exc.actual_branch,
                },
            )
        except SchemaVersionMismatchError as exc:
            # T15: loud typed refusal naming both versions + remedy ([OBS-08]).
            result = core._envelope(
                ok=False,
                tool=entry.name,
                data=exc.as_data(),
            )
        _maybe_capture_write_rejection(
            entry.name,
            result,
            sub_operation=_extract_write_selector(entry.name, args, kwargs),
        )
        return result

    _wrapped.__signature__ = signature.replace(return_annotation=dict)  # type: ignore[attr-defined]
    return _wrapped


def filter_unserved_call_shaped_names(description: str, served: set[str], names: frozenset[str]) -> str:
    """Remove unserved this-server ``name(...)`` spans from a description."""
    result = description
    for match in reversed(list(re.finditer(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(", description))):
        if match.group(1) in served or match.group(1) not in names:
            continue
        depth = 1
        cursor = match.end()
        quote: str | None = None
        escaped = False
        while cursor < len(description) and depth:
            char = description[cursor]
            if quote is not None:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == quote:
                    quote = None
            elif char in {"'", '"'}:
                quote = char
            elif char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
            cursor += 1
        start = match.start()
        end = cursor
        if start and description[start - 1] == "`" and end < len(description) and description[end] == "`":
            start -= 1
            end += 1
        result = result[:start] + result[end:]
    result = re.sub(r"\s+([,.;:])", r"\1", result)
    result = re.sub(r"([,:;])\s*([,.;:])", r"\2", result)
    return re.sub(r" {2,}", " ", result).strip()


def _instructions_for_roster(roster: BootRoster) -> str:
    instructions = (
        f"You are connected to the {BRAND_NAME} Handoff MCP server. "
        "Use these tools for task state, review findings, exports, and close checks.\n\n"
        "## Task State Model\n\n"
        "Multiple tasks can be active concurrently. Live handoff_state rows are keyed by task_ref, "
        "and callers that omit task_ref are resolved from the current workspace path; when several "
        "tasks share a workspace that resolution fails with 'Ambiguous active task', so pass task_ref. "
        "Completed tasks are archived into task_archives with a status snapshot. "
        "DASHBOARD.txt renders the human-readable active-task view plus the cross-task dashboard, "
        "while CURRENT_TASK.json stores the machine-readable active-task snapshot. "
        "The dashboard renders both the active task's live status and each archived task's snapshot status. "
        "Non-archived, non-active tasks default to 'active' in the dashboard — "
        "this is a rendering fallback, not a real stored status.\n\n"
        "## Task Lifecycle\n\n"
        "1. **Start**: `set_handoff_state(task_ref=..., objective=..., status='in_progress')` "
        "or `switch_task(task_ref=...)` (on workbay-orchestrator-mcp).\n"
        "2. **Work**: record decisions with `record_event(event={event_kind:'decision', ...})`, "
        "record test results with `record_event(event={event_kind:'test_result', ...})`, "
        "and record blockers with `record_event(event={event_kind:'blocker', ...})`.\n"
        "3. **Complete slices**: use `close_slice(...)` to record a slice-complete decision. "
        "This keeps the task status as in_progress and always regenerates DASHBOARD.txt; "
        "CURRENT_TASK.json is regenerated only when current_task_auto_regen is enabled "
        "(otherwise refresh it on demand with `render_handoff(kind='current_task')`). "
        "The result reports dashboard_written and current_task_md_written.\n"
        "4. **Finish task**: when all slices are done, update status to done: "
        "`set_handoff_state(task_ref=..., status='done', status_only=True)`. "
        "Then archive: `archive(payload={'operation': 'archive', 'task_ref': ...})`.\n"
        "5. **Archive without finishing**: if you archive a task while it is still in_progress, "
        "its dashboard status will remain in_progress permanently. "
        "Always set status to done before or after archiving.\n\n"
        "## Key Tool Guidance\n\n"
        "- `load_session`: use at session start to get state + open findings + "
        "newest continuation packet (data.continuation) in one call.\n"
        "- `set_handoff_state(status_only=True, ...)`: use to change status "
        "(in_progress/done/blocked/review) without recording a decision. Works for both "
        "active and archived tasks.\n"
        "- `set_handoff_state`: use to update objective, focus, or status on the active task. "
        "Requires expected_revision.\n"
        "- `archive(payload={'operation': ...})`: one tool for archive snapshots (archive), "
        "sweeps (gc, reap, reap_scratch, reap_done, retention), and archived-task fetch (get). "
        "The archive operation does not change task status — the archived snapshot preserves "
        "whatever status the task had at archive time.\n"
        "- `render_handoff`: kind='current_task' refreshes the machine-readable CURRENT_TASK.json "
        "snapshot and kind='dashboard' refreshes the human-readable DASHBOARD.txt observatory "
        "view."
    )
    if roster.effective_policy == "all":
        return instructions

    served = set(roster.served)
    kept: list[str] = []
    for line in instructions.splitlines(keepends=True):
        mentioned = {
            match.group(1)
            for match in re.finditer(r"`([A-Za-z_][A-Za-z0-9_]*)", line)
            if match.group(1) in HANDOFF_TOOL_NAMES
        }
        if mentioned - served:
            continue
        kept.append(line)
    filtered = filter_unserved_call_shaped_names("".join(kept), served, HANDOFF_TOOL_NAMES)
    if roster.floor_taken:
        filtered += (
            "\n\nThis boot took the bootstrap floor; served tools are the in_progress default union "
            "plus catalog and ALWAYS_SERVE."
        )
    return filtered


class _UnknownArgumentFunctionTool(FunctionTool):
    """Return a typed hint when an MCP call includes an unknown argument."""

    _content_carrier: MCPContentCarrier = PrivateAttr(default=_MCP_CONTENT_CARRIER_BOTH)

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        properties = self.parameters.get("properties", {})
        unknown = sorted(set(arguments) - set(properties))
        if unknown:
            payload = _unknown_argument_envelope(
                tool=self.name,
                argument=unknown[0],
                allowed_arguments=properties,
                aliases={"include_archived": "exclude_archived"},
            )
            result = (
                _structured_only_result(payload)
                if self._content_carrier == _MCP_CONTENT_CARRIER_STRUCTURED
                else payload
            )
            return self.convert_result(result)
        return await super().run(arguments)


# Sync read tools whose scan honours a cancel token. FastMCP runs a sync tool
# with anyio.to_thread.run_sync(abandon_on_cancel=False), so a client's
# notifications/cancelled left the worker scanning to completion and then
# answering an already-answered request. These tools bridge the request's
# cancellation into the worker ([CON-03]) without patching fastmcp/mcp.
_CANCELLABLE_SYNC_TOOL_NAMES = frozenset({"find_related_prior_work", "retrieve_memory"})

# True only while _CancellableFunctionTool.run dispatches the call. Direct
# calls of the published ``fn`` (tests, in-process callers) stay synchronous.
_MCP_CANCEL_BRIDGE_ACTIVE: ContextVar[bool] = ContextVar("handoff_mcp_cancel_bridge_active", default=False)


class _CancellableFunctionTool(FunctionTool):
    """FunctionTool whose MCP dispatch lets a cancelled request abandon the worker."""

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        token = _MCP_CANCEL_BRIDGE_ACTIVE.set(True)
        try:
            return await super().run(arguments)
        finally:
            _MCP_CANCEL_BRIDGE_ACTIVE.reset(token)


async def _run_sync_tool_cancellable(handler: Callable[..., Any], args: tuple, kwargs: dict) -> object:
    """Run ``handler`` in a worker thread; on cancellation set its token and re-raise.

    ``abandon_on_cancel=True`` lets the request finish cancelling at once
    instead of waiting for the worker; the ``threading.Event`` passed as
    ``_cancel`` then stops the worker at its next scan-chunk boundary, and its
    late result is never delivered.
    """
    cancel = threading.Event()
    try:
        return await anyio.to_thread.run_sync(
            functools.partial(handler, *args, _cancel=cancel, **kwargs),
            abandon_on_cancel=True,
        )
    except BaseException:
        # CancelledError (client cancel, server shutdown) or any other
        # abandonment: tell the worker nobody is waiting, then re-raise.
        cancel.set()
        raise


def _cancellable_sync_tool(handler: Callable[..., Any]) -> Callable[..., Any]:
    """Outermost wrapper of a cancellable sync tool (published with run_in_thread=False).

    Called by _CancellableFunctionTool.run (inline, on the event loop) it
    returns the coroutine that runs the whole sync wrapper chain in a worker
    thread, which FastMCP awaits. Called directly it is the unchanged sync
    chain. The published signature is the handler's, without ``_cancel``.
    """
    signature = inspect.signature(handler)

    @functools.wraps(handler)
    def _wrapped(*args: object, **kwargs: object) -> object:
        if not _MCP_CANCEL_BRIDGE_ACTIVE.get():
            return handler(*args, **kwargs)
        return _run_sync_tool_cancellable(handler, args, kwargs)

    _wrapped.__signature__ = signature  # type: ignore[attr-defined]
    return _wrapped


def _publishable_tool(
    entry: ToolEntry,
    roster: BootRoster,
    *,
    content_carrier: MCPContentCarrier = _MCP_CONTENT_CARRIER_BOTH,
) -> FunctionTool:
    """Build the sole per-entry object passed to ``mcp.add_tool``."""
    handler_override: Callable[..., Any] | None = None
    if entry.name == "load_session":
        if inspect.iscoroutinefunction(entry.handler):

            @functools.wraps(entry.handler)
            async def _with_content_carrier(*args: object, **kwargs: object) -> object:
                return await entry.handler(*args, **kwargs, _content_carrier=content_carrier)

        else:

            @functools.wraps(entry.handler)
            def _with_content_carrier(*args: object, **kwargs: object) -> object:
                return entry.handler(*args, **kwargs, _content_carrier=content_carrier)

        if entry.handler is load_session:
            # Library documentation includes the direct-call default; the
            # existing published tool docstring stays unchanged.
            _with_content_carrier.__doc__ = core.load_session.__doc__
        handler_override = _with_content_carrier
    if entry.name == "list_tool_domains":

        @functools.wraps(entry.handler)
        def _with_boot_roster(*args: object, **kwargs: object) -> object:
            token = _PUBLISHED_BOOT_ROSTER.set(roster)
            try:
                return entry.handler(*args, **kwargs)
            finally:
                _PUBLISHED_BOOT_ROSTER.reset(token)

        handler_override = _with_boot_roster
    handler = handler_override or entry.handler
    if inspect.iscoroutinefunction(handler):

        @functools.wraps(handler)
        async def tool(*args: object, **kwargs: object) -> object:
            try:
                if entry.name in _ORIENTATION_READ_TOOL_NAMES:
                    with orientation_read_boundary():
                        result = await handler(*args, **kwargs)
                else:
                    result = await handler(*args, **kwargs)
            except (BranchMismatchError, SchemaVersionMismatchError) as exc:

                def _completed(*_args: object, _error: Exception = exc, **_kwargs: object) -> object:
                    raise _error

            else:

                def _completed(*_args: object, **_kwargs: object) -> object:
                    return result

            return _wrap_branch_mismatch_for_mcp(entry, _completed)(*args, **kwargs)

        tool.__signature__ = inspect.signature(handler).replace(return_annotation=dict)  # type: ignore[attr-defined]
    else:
        tool = _wrap_branch_mismatch_for_mcp(entry, handler_override)
    if entry.name in LOCK_RETRY_WRITE_TOOLS:
        tool = wrap_mcp_write_with_lock_retry(
            tool,
            tool=entry.name,
            db_path_resolver=lambda: get_runtime_config().db_path,
        )
    description = entry.description
    if entry.deprecated_since is not None:
        description = f"[DEPRECATED since {entry.deprecated_since}] {description}"
    if roster.effective_policy == "skill":
        description = filter_unserved_call_shaped_names(description, set(roster.served), HANDOFF_TOOL_NAMES)
    if content_carrier == _MCP_CONTENT_CARRIER_STRUCTURED:
        tool = _wrap_structured_only_result(tool)
    tool = _bind_registered_content_carrier(
        tool, content_carrier, convert_result=lambda result: published.convert_result(result)
    )
    function_tool_type = _UnknownArgumentFunctionTool if entry.name == "list_handoff_rows" else FunctionTool
    if entry.name in _CANCELLABLE_SYNC_TOOL_NAMES and not inspect.iscoroutinefunction(tool):
        # Inline dispatch hands the bridge coroutine to FastMCP, which awaits
        # it; the sync chain itself still runs in a worker thread.
        tool = _cancellable_sync_tool(tool)
        published = _CancellableFunctionTool.from_function(
            tool, name=entry.name, description=description, run_in_thread=False
        )
    else:
        published = function_tool_type.from_function(tool, name=entry.name, description=description)
    if isinstance(published, _UnknownArgumentFunctionTool):
        published._content_carrier = content_carrier
        published.parameters = {**published.parameters, "additionalProperties": True}
    return published


def build_handoff_mcp(
    config: RuntimeConfig, *, content_carrier: str | None = None, startup_probe: bool = False
) -> FastMCP:
    resolved_content_carrier = _resolve_mcp_content_carrier(content_carrier)
    # Fail-closed BOOT gate ([OBS-08], [DBG-05]): refuse to build the serving MCP
    # when the on-disk DB is AHEAD of this package (stale copy-editable schema
    # skew) instead of booting into a "connected but every tool errors" state.
    # build_handoff_mcp is the serve-only choke point (cli.py serve-stdio/http);
    # doctor reaches it only through the read-only startup probe.
    assert_boot_schema_compatible(config.db_path, read_only=startup_probe)
    configure_runtime(config)
    roster = resolve_handoff_boot_roster(
        policy=config.tool_roster_policy,
        db_path=config.db_path,
        domain_tool_map=_domain_tool_map(),
        bounded_resolver=bounded_resolve_active_task_ref,
    )
    record_boot_roster(roster)
    mcp = FastMCP(
        f"{BRAND_NAME} Handoff MCP",
        instructions=_instructions_for_roster(roster),
        lifespan=None if startup_probe else _embedding_reconciliation_lifespan(config),
    )
    _apply_tool_descriptions()
    for entry in _build_tool_registry():
        if entry.name not in roster.served:
            continue
        # Tool handlers return native dicts via _envelope() / _json_response()
        # in shared_primitives.py. FastMCP serialises the dict once on its way
        # out — there is no longer a `json.dumps -> json.loads` round trip,
        # and the wire payload is a clean nested object instead of the legacy
        # `structured_content={"result": "<escaped JSON>"}` envelope. internal
        # finished internal's implementation note by removing the _make_dict_wrapper shim
        # that used to translate `-> str` handlers into `-> dict` at this
        # registration site; the production handlers are now `-> dict` end to
        # end and the wrapper is dead code.
        #
        # Whole-call write-lock retry ([RES-01], [RES-02]): only allowlisted
        # tools that take BEGIN IMMEDIATE before side effects. A busy_timeout
        # miss from a live peer is retried with jittered backoff; exhaustion
        # returns typed db_busy naming the registry holder (write_retry.py).
        mcp.add_tool(_publishable_tool(entry, roster, content_carrier=resolved_content_carrier))
    if not startup_probe:
        _emit_semantic_reinjection_startup_probe()
    # T13: surface src↔installed skew at startup (observability only; no reinstall).
    try:
        from .package_skew import emit_src_installed_skew_startup_log

        emit_src_installed_skew_startup_log()
    except Exception:  # noqa: BLE001 — startup probe must not block server boot
        pass
    return mcp


def _embedding_reconciliation_lifespan(config: RuntimeConfig):
    from .embeddings.reconciliation import embedding_reconciliation_lifespan

    return embedding_reconciliation_lifespan(config)


_DOCTOR_STDIO_TIMEOUT_DEFAULT = 20.0
_DOCTOR_DEADLINE_DEFAULT = 30.0


def _resolve_doctor_deadline_seconds(default: float = _DOCTOR_DEADLINE_DEFAULT) -> float:
    """Resolve the overall ``run_doctor`` probe budget (seconds).

    Override with ``WORKBAY_DOCTOR_DEADLINE_SECONDS``. A non-positive or
    unparseable value falls back to the default so a bad env can never disable
    the bound.
    """
    raw = resolve_env_alias("WORKBAY_DOCTOR_DEADLINE_SECONDS", default="").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return value if value > 0 else default


def _remaining_deadline_seconds(deadline_at: float) -> float:
    return max(0.1, deadline_at - time.monotonic())


def _resolve_doctor_stdio_timeout(
    default: float = _DOCTOR_STDIO_TIMEOUT_DEFAULT,
    *,
    deadline_cap: float | None = None,
) -> float:
    """Resolve the stdio-startup probe ceiling (seconds).

    Override with ``WORKBAY_HANDOFF_DOCTOR_STDIO_TIMEOUT``. A non-positive or
    unparseable value falls back to the default so a bad env can never disable
    the bound. When ``deadline_cap`` is set, the returned value never exceeds it.
    """
    raw = resolve_env_alias("WORKBAY_HANDOFF_DOCTOR_STDIO_TIMEOUT", default="").strip()
    if not raw:
        timeout_s = default
    else:
        try:
            value = float(raw)
        except ValueError:
            timeout_s = default
        else:
            timeout_s = value if value > 0 else default
    if deadline_cap is not None:
        return min(timeout_s, deadline_cap)
    return timeout_s


async def _check_stdio_startup(
    config: RuntimeConfig,
    launcher: Path,
    log_dir: Path,
    *,
    timeout_s: float | None = None,
) -> dict[str, Any]:
    """Run the stdio MCP handshake as an async health probe.

    The whole spawn-plus-initialize handshake is bounded by
    ``asyncio.wait_for``. Without a ceiling a subprocess that never finishes the
    MCP ``initialize`` handshake — e.g. asyncio child-watcher contention after
    many subprocess-spawning tests share one process — hangs ``run_doctor`` (and
    the pytest suite) indefinitely, because the broad ``except`` below only
    catches errors, not hangs. On timeout we return the same diagnostic
    ``ok=False`` shape so non-strict callers keep exiting 0.
    """
    if timeout_s is None:
        timeout_s = _resolve_doctor_stdio_timeout()

    async def _probe() -> dict[str, Any]:
        harness = os.environ.get("WORKBAY_HARNESS")
        transport = PythonStdioTransport(
            script_path=launcher,
            args=[
                "--workspace-root", str(config.workspace_root), "--state-dir", str(config.state_dir),
                "serve-stdio", "--startup-probe",
            ],
            # The MCP SDK overlays this on the default inherited environment.
            env={"WORKBAY_HARNESS": harness} if harness else None,
            cwd=str(config.workspace_root),
            python_cmd=sys.executable,
            log_file=log_dir / "doctor-stdio.log",
        )
        async with Client(transport) as client:
            tools = await client.list_tools()
            return {"ok": True, "tools": sorted(tool.name for tool in tools)}

    try:
        # TimeoutError must be caught before the broad clause: it is an OSError
        # subclass (and asyncio.TimeoutError aliases it on 3.11+), so the order
        # here is load-bearing.
        return await asyncio.wait_for(_probe(), timeout=timeout_s)
    except TimeoutError:
        return {
            "ok": False,
            "error": f"stdio startup probe timed out after {timeout_s:.0f}s",
            "remediation": (
                "The stdio MCP transport did not complete the initialize handshake within "
                f"{timeout_s:.0f}s. Verify the launcher starts cleanly and the package is "
                f"installed in the active venv: {launcher}. Override the budget with "
                "WORKBAY_HANDOFF_DOCTOR_STDIO_TIMEOUT (seconds)."
            ),
        }
    except (Exception, OSError) as exc:  # noqa: BLE001 — diagnostic capture
        return {
            "ok": False,
            "error": f"{type(exc).__name__}: {exc}",
            "remediation": (
                "The stdio MCP transport failed to start. "
                "Verify that the launcher exists and the package is installed in the active venv: "
                f"{launcher}"
            ),
        }


def _check_cli_startup(
    config: RuntimeConfig,
    cli_env: dict[str, str],
    *,
    timeout: float | None = None,
) -> dict[str, Any]:
    """Run the read-only CLI initialization check as a subprocess health probe."""
    try:
        probe = subprocess.run(
            [
                sys.executable, "-m", "workbay_handoff_mcp",
                "--workspace-root", str(config.workspace_root), "--state-dir", str(config.state_dir),
                "init-state", "--check",
            ],
            cwd=str(config.workspace_root),
            env=cli_env,
            capture_output=True,
            text=True,
            check=True,
            timeout=timeout,
        )
        json.loads(probe.stdout)
        return {"ok": True}
    except SubprocessTimeoutExpired:
        budget = f"{timeout:.0f}s" if timeout is not None else "budget"
        return {
            "ok": False,
            "error": f"CLI startup probe timed out after {budget}",
            "remediation": (
                "The `mcp-workbay-handoff init-state --check` CLI command did not finish within the "
                f"doctor deadline ({budget}). Check package install and workspace health, or "
                "raise WORKBAY_DOCTOR_DEADLINE_SECONDS."
            ),
        }
    except (subprocess.CalledProcessError, OSError, json.JSONDecodeError) as exc:
        return {
            "ok": False,
            "error": f"{type(exc).__name__}: {exc}",
            "remediation": (
                "The `mcp-workbay-handoff init-state --check` CLI command failed to start. "
                "Check that the package is installed and the workspace root exists: "
                f"{config.workspace_root}"
            ),
        }


def _check_fts5_available() -> dict[str, Any]:
    import sqlite3

    with sqlite3.connect(":memory:") as probe:
        try:
            probe.execute("CREATE VIRTUAL TABLE _fts5_test USING fts5(body)")
            probe.execute("DROP TABLE IF EXISTS _fts5_test")
            return {"ok": True}
        except sqlite3.OperationalError:
            return {
                "ok": False,
                "remediation": (
                    "SQLite FTS5 extension is not available on this system. "
                    "mcp-workbay-handoff artifact indexing requires FTS5. "
                    "Rebuild SQLite with SQLITE_ENABLE_FTS5 or use a Python distribution "
                    "that bundles FTS5 (e.g. system Python on macOS 10.15+ or major Linux distros)."
                ),
            }


def _check_state_dir_writable(state_dir: Path) -> dict[str, Any]:
    """Check permissions on the state directory or its nearest existing parent."""
    existing = next((path for path in (state_dir, *state_dir.parents) if path.exists()), state_dir)
    if existing.is_dir() and os.access(existing, os.W_OK | os.X_OK):
        return {"ok": True}
    return {
        "ok": False,
        "error": f"directory is not writable: {existing}",
        "remediation": f"Check permissions and filesystem mounts for the state directory at {state_dir}.",
    }


_FTS_TABLES = ("decisions_fts", "findings_fts", "blockers_fts", "actions_fts")


def _check_fts_index_health(db_path: Path) -> dict[str, Any]:
    # read_only opens via URI mode=ro, which raises OperationalError when the
    # file is absent (unlike the RW factory, which would create it). Doctor is
    # the first consumer of this check and is exactly the tool operators run
    # when handoff.db is missing — return the same missing-table remediation
    # shape main produced, without opening a connection (so we never create a
    # stray empty database file). [RES-01][OBS-04]
    if not Path(db_path).exists():
        table_counts = {tbl: -1 for tbl in _FTS_TABLES}
        missing = list(_FTS_TABLES)
        return {
            "ok": False,
            "tables": table_counts,
            "remediation": (
                f"FTS index tables are missing: {missing}. "
                f"Run `mcp-workbay-handoff migrate` or delete and reinitialize the database at {db_path}."
            ),
        }

    # closing(): Connection.__exit__ only commits/rolls back; it does not close.
    with closing(connect_handoff_db(db_path, read_only=True)) as conn:
        existing = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name IN (?,?,?,?)",
                _FTS_TABLES,
            ).fetchall()
        }
        table_counts = {}
        for tbl in _FTS_TABLES:
            if tbl in existing:
                table_counts[tbl] = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]  # noqa: S608
            else:
                table_counts[tbl] = -1  # -1 signals table missing

    missing = [t for t, v in table_counts.items() if v < 0]
    if missing:
        return {
            "ok": False,
            "tables": table_counts,
            "remediation": (
                f"FTS index tables are missing: {missing}. "
                f"Run `mcp-workbay-handoff migrate` or delete and reinitialize the database at {db_path}."
            ),
        }
    return {"ok": True, "tables": table_counts}


def _check_review_findings_finding_id_index_health(db_path: Path) -> dict[str, Any]:
    """Read-only doctor facet: fail when ``idx_review_findings_finding_id`` is absent.

    Does not re-enter ``BEGIN IMMEDIATE`` or call the ensure helper. A
    34-stamped operator file whose btree failed to build twice is otherwise
    indistinguishable from a cured one via schema_version / FTS doctor
    checks. Missing file or missing ``review_findings`` table is the same
    class of failure as a missing btree.
    """
    index_name = _REVIEW_FINDINGS_FINDING_ID_INDEX
    if not Path(db_path).exists():
        return {
            "ok": False,
            "index": index_name,
            "present": False,
            "stat1_named": False,
            "remediation": (
                f"{index_name} is missing because {db_path} does not exist. "
                "Run `mcp-workbay-handoff init-state` or migrate."
            ),
        }

    import sqlite3 as _sqlite3

    try:
        with closing(connect_handoff_db(db_path, read_only=True)) as conn:
            present = _review_findings_finding_id_index_present(conn)
            stat1_named = _review_findings_finding_id_index_in_stat1(conn) if present else False
    except _sqlite3.Error as exc:  # noqa: BLE001 — diagnostic capture
        return {
            "ok": False,
            "index": index_name,
            "present": False,
            "stat1_named": False,
            "remediation": (
                f"Could not inspect {index_name} on {db_path} ({exc}). "
                "Run `mcp-workbay-handoff migrate` or reopen with 0.2.19+."
            ),
        }
    if not present:
        return {
            "ok": False,
            "index": index_name,
            "present": False,
            "stat1_named": False,
            "remediation": (
                f"{index_name} is missing on review_findings. "
                "Reopen the database with mcp-workbay-handoff 0.2.19+ "
                "(or run `mcp-workbay-handoff migrate`) so "
                "_ensure_review_findings_finding_id_index can build the btree."
            ),
        }
    result: dict[str, Any] = {
        "ok": True,
        "index": index_name,
        "present": True,
        "stat1_named": bool(stat1_named),
    }
    if not stat1_named:
        result["warning"] = (
            f"{index_name} is present but unnamed in sqlite_stat1; "
            "planner stats are stale (performance, not correctness). "
            "A quiet reopen ANALYZE-heals; vacuum_handoff_db is the "
            "fail-closed refresh."
        )
    return result


def _check_embedding_provider(env: dict[str, str] | None = None) -> dict[str, Any]:
    """Report semantic-reinjection embedding provider state (implementation note/0048).

    Best-effort; never raises. Semantic reinjection is opt-in: an unconfigured
    provider is a healthy degrade (``ok=True, configured=False``) — reinjection
    falls back to recency selection. A *configured* provider has its pinned model
    + tokenizer SHA-256 verified via ``verify_artifacts()`` (hash-only, no session
    load, no network). A corrupt or hash-mismatched artifact surfaces as
    ``ok=False`` before it reaches the embed path.

    When artifacts verify, a lightweight runtime probe imports ``onnxruntime`` and
    ``tokenizers`` (internal). Missing or broken deps yield
    ``runtime_available=False`` with a ``warning`` while keeping ``ok=True``.
    ``runtime_available`` is omitted unless ``artifacts_verified=True``.
    """
    try:
        from .embeddings.provider import (
            MODEL_ID,
            EmbeddingArtifactError,
            EmbeddingProvider,
        )
    except ImportError as exc:
        return {
            "ok": True,
            "configured": False,
            "model_id": None,
            "note": f"embeddings package unavailable ({exc}); semantic reinjection disabled",
        }
    try:
        provider = EmbeddingProvider.from_env(env)
    except Exception as exc:  # noqa: BLE001 — diagnostic capture
        return {"ok": True, "configured": False, "model_id": MODEL_ID, "note": f"provider env resolution failed: {exc}"}
    if provider is None:
        return {
            "ok": True,
            "configured": False,
            # Distinguishes the deliberate "operator has not pointed at a model"
            # soft-degrade (recency fallback) from a broken runtime: the startup
            # probe stays silent for this but is loud for deps/artifact/runtime
            # failures (implementation note boot probe; REV-A-001).
            "unconfigured": True,
            "model_id": MODEL_ID,
            "note": (
                "embedding artifact env vars unset "
                "(WORKBAY_HANDOFF_EMBEDDING_MODEL/_TOKENIZER + matching _SHA256 pins); "
                "semantic reinjection degrades to recency selection"
            ),
        }
    try:
        provider.verify_artifacts()
    except EmbeddingArtifactError as exc:
        return {
            "ok": False,
            "configured": True,
            "model_id": provider.model_id,
            "artifacts_verified": False,
            "error": str(exc),
            "remediation": (
                "The pinned embedding artifact is missing or its SHA-256 does not match the "
                "configured WORKBAY_HANDOFF_EMBEDDING_*_SHA256. Reinstall the model artifact "
                "or correct the pinned hash."
            ),
        }
    try:
        import numpy  # noqa: F401 - optional numerical runtime probe

        from .embeddings.ort_runtime import import_onnxruntime

        import_onnxruntime()  # lazy runtime probe (internal); telemetry off before load
        from tokenizers import Tokenizer  # noqa: F401
    except Exception as exc:  # noqa: BLE001 — broken wheels may raise OSError, etc.
        return {
            "ok": True,
            "configured": True,
            "model_id": provider.model_id,
            "artifacts_verified": True,
            "runtime_available": False,
            "warning": (
                f"embedding runtime deps unavailable ({exc}); run "
                "`uv sync --locked --all-packages --extra embeddings` at the workspace root of a "
                "WorkBay git checkout, then serve handoff from that checkout's `.venv`, or "
                "semantic reinjection will degrade at embed time (recency fallback)"
            ),
        }
    return {
        "ok": True,
        "configured": True,
        "model_id": provider.model_id,
        "artifacts_verified": True,
        "runtime_available": True,
    }


def _semantic_reinjection_env_enabled() -> bool:
    """True when WORKBAY_REINJECT_SEMANTIC promises semantic mode (implementation note)."""
    from .embeddings.provider import resolve_embedding_env

    return (resolve_env_alias("WORKBAY_REINJECT_SEMANTIC", env=resolve_embedding_env()) or "").strip().lower() not in {
        "",
        "0",
        "false",
        "no",
        "off",
    }


def _emit_semantic_reinjection_startup_probe() -> None:
    """Loud boot-time probe when env-on + embedding capability is broken (implementation note).

    Reuses ``_check_embedding_provider`` (doctor parity). Env-off stays silent.
    """
    if not _semantic_reinjection_env_enabled():
        return
    probe = _check_embedding_provider()
    # Fire unless the provider is *fully* healthy: configured AND the runtime
    # imported. Checking only ``artifacts_verified is not False`` /
    # ``runtime_available is not False`` stayed silent for the flagship
    # deps-missing shape — an ImportError makes _check_embedding_provider return
    # ``{configured: False, note: ...}`` with neither key, so both `is not False`
    # tests passed and the promised-but-broken capability went unreported
    # (REV-A-001). Env-off already returned above, so any non-healthy shape here
    # (unconfigured, artifact mismatch, or missing runtime) is worth surfacing.
    healthy = probe.get("configured") is True and probe.get("runtime_available") is True
    # env-on but no model pins is a deliberate soft-degrade to recency, not a
    # broken capability — stay silent (only deps/artifact/runtime failures are loud).
    unconfigured = probe.get("unconfigured") is True
    if healthy or unconfigured:
        return
    message = probe.get("warning") or probe.get("error") or probe.get("note")
    remediation = probe.get("remediation")
    parts = ["[handoff-mcp] semantic reinjection promised (WORKBAY_REINJECT_SEMANTIC=1) but unavailable"]
    if message:
        parts.append(str(message))
    if remediation:
        parts.append(f"remediation: {remediation}")
    print("; ".join(parts), file=sys.stderr)


def _check_embedding_backfill_coverage(db_path: Path, *, env: Mapping[str, str] | None = None) -> dict[str, Any]:
    """Report source coverage for the configured model and vector inventory.

    ``status`` is the coverage verdict, using the same census as lookup.
    ``ok`` retains its informational probe meaning for existing consumers.
    A legacy DB or unavailable census leaves coverage ``unknown`` with a note.
    """
    import sqlite3 as _sqlite3

    block: dict[str, Any] = {
        "ok": True,
        "status": "unknown",
        "embedded_concepts": 0,
        "model_ids": [],
        "anchor_vectors": 0,
    }
    try:
        # closing(): Connection.__exit__ only commits/rolls back; it does not close.
        with closing(connect_handoff_db(db_path, read_only=True)) as conn:
            conn.execute("BEGIN")
            try:
                block["embedded_concepts"] = int(conn.execute("SELECT COUNT(*) FROM concept_embeddings").fetchone()[0])
                block["model_ids"] = [
                    str(row[0])
                    for row in conn.execute(
                        "SELECT DISTINCT model_id FROM concept_embeddings ORDER BY model_id"
                    ).fetchall()
                ]
            except _sqlite3.OperationalError as exc:
                block["note"] = f"concept_embeddings unavailable ({exc}); pre-v15 DB or feature unused"
                return block
            try:
                columns = {row[1] for row in conn.execute("PRAGMA table_info(session_compactions)")}
                vector = "anchor_vector"
                if "versioned_anchor_vector" in columns:
                    vector = "COALESCE(versioned_anchor_vector, anchor_vector)"
                block["anchor_vectors"] = int(conn.execute(
                    f"SELECT COUNT(*) FROM session_compactions WHERE {vector} IS NOT NULL"
                ).fetchone()[0])
            except _sqlite3.OperationalError:
                block["anchor_vectors"] = 0
            from .embeddings.store import concept_embedding_coverage, resolve_embedding_model_id

            block.update(concept_embedding_coverage(conn, resolve_embedding_model_id(env)))
    except (_sqlite3.Error, ImportError) as exc:
        block["note"] = f"coverage probe failed ({exc})"
    return block


_DEFAULT_EMBEDDING_FAILED_WINDOW_SECONDS = 7 * 24 * 60 * 60
_EMBEDDING_FAILED_WINDOW_ENV = "WORKBAY_HANDOFF_EMBEDDING_FAILED_WINDOW_SECONDS"


def _parse_embedding_failed_window() -> tuple[int, str | None]:
    raw_window = os.environ.get(_EMBEDDING_FAILED_WINDOW_ENV)
    window_note: str | None = None
    try:
        window_seconds = (
            _DEFAULT_EMBEDDING_FAILED_WINDOW_SECONDS
            if raw_window is None or not raw_window.strip()
            else int(raw_window)
        )
        if window_seconds <= 0:
            raise ValueError
    except ValueError:
        window_seconds = _DEFAULT_EMBEDDING_FAILED_WINDOW_SECONDS
        window_note = (
            f"{_EMBEDDING_FAILED_WINDOW_ENV} must be a positive integer; "
            f"using the {_DEFAULT_EMBEDDING_FAILED_WINDOW_SECONDS}-second default"
        )
    return window_seconds, window_note


def _query_embedding_failed_signal(
    conn: Any,
    modifier: str,
    embeddings_enabled: bool,
) -> tuple[int, int, Any, int, int | None]:
    row = conn.execute(
        """
        SELECT COUNT(*), COALESCE(SUM(occurrence_count), 0), MAX(last_seen_at)
        FROM agent_errors
        WHERE error_class = 'embedding_failed'
          AND last_seen_at >= datetime('now', ?)
        """,
        (modifier,),
    ).fetchone()
    historical_rows = int(
        conn.execute("SELECT COUNT(*) FROM agent_errors WHERE error_class = 'embedding_failed'").fetchone()[0]
    )
    rows = int(row[0] or 0)
    recent_successes: int | None = None
    if embeddings_enabled and rows == 0 and historical_rows == 0:
        try:
            recent_successes = int(
                conn.execute(
                    "SELECT COUNT(*) FROM concept_embeddings WHERE created_at >= datetime('now', ?)",
                    (modifier,),
                ).fetchone()[0]
            )
        except sqlite3.OperationalError:
            recent_successes = 0
    return rows, int(row[1] or 0), row[2], historical_rows, recent_successes


def _shape_embedding_failed_signal(
    window_seconds: int,
    window_note: str | None,
    query_result: tuple[int, int, Any, int, int | None] | None = None,
) -> dict[str, Any]:
    block: dict[str, Any] = {
        "ok": True,
        "status": "ok",
        "embedding_failed_rows": 0,
        "embedding_failed_occurrences": 0,
        "last_failure_at": None,
        # Keep the original key for consumers of the first facet version.
        "last_seen_at": None,
        "freshness_window_seconds": window_seconds,
        "severity": "ok",
    }
    if window_note is not None:
        block["note"] = window_note
    if query_result is not None:
        rows, occurrences, last_failure_at, _historical_rows, _recent_successes = query_result
        block["embedding_failed_rows"] = rows
        block["embedding_failed_occurrences"] = occurrences
        block["last_failure_at"] = last_failure_at
        block["last_seen_at"] = last_failure_at
    return block


def _decide_embedding_failed_signal(
    block: dict[str, Any],
    query_result: tuple[int, int, Any, int, int | None] | None = None,
    *,
    embeddings_enabled: bool,
    failure_note: str | None = None,
) -> dict[str, Any]:
    if failure_note is not None:
        block["note"] = failure_note
        block["status"] = "unavailable"
        block["severity"] = "warn"
    elif query_result is not None:
        rows, _occurrences, _last_failure_at, historical_rows, recent_successes = query_result
        if rows:
            block["status"] = "warn"
            block["severity"] = "warn"
        elif embeddings_enabled and historical_rows == 0 and recent_successes == 0:
            block["status"] = "no_data"
            block["severity"] = "warn"
    return block


def _check_embedding_failed_signal(
    db_path: Path,
    *,
    embeddings_enabled: bool | None = None,
) -> dict[str, Any]:
    """Report recent embedding failures and configured-writer silence to doctor."""

    if embeddings_enabled is None:
        embeddings_enabled = _check_embedding_provider().get("configured") is True

    window_seconds, window_note = _parse_embedding_failed_window()
    modifier = f"-{window_seconds} seconds"
    block = _shape_embedding_failed_signal(window_seconds, window_note)
    try:
        # closing(): Connection.__exit__ only commits/rolls back; it does not close.
        with closing(connect_handoff_db(db_path, read_only=True)) as conn:
            try:
                query_result = _query_embedding_failed_signal(
                    conn,
                    modifier,
                    embeddings_enabled,
                )
            except sqlite3.OperationalError:
                return _decide_embedding_failed_signal(
                    block,
                    embeddings_enabled=embeddings_enabled,
                    failure_note="agent_errors unavailable",
                )
            block = _shape_embedding_failed_signal(window_seconds, window_note, query_result)
            return _decide_embedding_failed_signal(
                block,
                query_result,
                embeddings_enabled=embeddings_enabled,
            )
    except sqlite3.Error as exc:  # noqa: BLE001 — diagnostic capture
        return _decide_embedding_failed_signal(
            block,
            embeddings_enabled=embeddings_enabled,
            failure_note=f"embedding_failed signal probe failed ({exc})",
        )


def _worker_daemon_log_dir(config: RuntimeConfig) -> Path:
    """Directory the worker daemon writes ``worker-*.jsonl`` into.

    The producer binds ``log_dir`` to ``orchestrator_root / "logs" /
    "worker-daemon"``. ``for_repo`` collapses a linked worktree to that
    primary root; ``for_workspace`` does not. Resolve the primary git
    worktree when one exists so a doctor run from a lane worktree reads
    the directory the producer actually writes.
    """
    primary = _resolve_primary_worktree_root(config.workspace_root)
    root = primary if primary is not None else config.workspace_root
    return root / "logs" / "worker-daemon"


def _worker_jsonl_has_event(log_dir: Path, event_name: str) -> bool:
    """True when any ``worker-*.jsonl`` record has ``event`` equal to ``event_name``."""
    if not log_dir.exists():
        return False
    for path in log_dir.glob("worker-*.jsonl"):
        try:
            raw = path.read_text(encoding="utf-8")
        except OSError:
            continue
        for line in raw.splitlines():
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(record, dict) and record.get("event") == event_name:
                return True
    return False


def run_doctor(config: RuntimeConfig) -> dict[str, Any]:
    from .embeddings.health import read_embed_health
    from .embeddings.provider import resolve_embedding_env

    configure_runtime(config)

    fts5_check = _check_fts5_available()
    if not fts5_check["ok"]:
        raise RuntimeError(fts5_check.get("remediation", "SQLite FTS5 extension is not available"))

    state_dir_check = _check_state_dir_writable(config.state_dir)
    if not state_dir_check["ok"]:
        raise RuntimeError(state_dir_check.get("remediation", "state directory is not writable"))
    handoff_fts_check = _check_fts_index_health(config.db_path)
    finding_id_index_check = _check_review_findings_finding_id_index_health(config.db_path)

    package_src = Path(__file__).resolve().parents[1]
    launcher = package_src / "workbay_handoff_mcp_launcher.py"
    stdio_tools: list[str] = []
    stdio_probe_error: str | None = None
    cli_probe_error: str | None = None
    cli_probe_remediation: str | None = None
    # WORKBAY_HANDOFF_DOCTOR_STRICT=1 makes the stdio handshake a hard gate.
    # Default behaviour is diagnostic: capture
    # the error into stdio_startup.error and continue so fresh consumer venvs
    # — where the fastmcp Client subprocess can race or a transient stdio
    # handshake error can fire — still get an actionable JSON report instead
    # of an opaque exit-1.
    strict_mode = resolve_env_alias(
        "WORKBAY_HANDOFF_DOCTOR_STRICT",
        default="",
    ).strip().lower() in {"1", "true", "yes", "on"}
    with tempfile.TemporaryDirectory() as temp_dir:
        cli_env = _build_doctor_cli_env(__file__)

        # Run the two subprocess startup probes in parallel: each pays a full
        # Python import + package init cost (~6–7s), so running them serially
        # pushes `doctor` past the default pytest-timeout budget on loaded
        # machines. The ThreadPoolExecutor kicks off the CLI probe while the
        # asyncio event loop drives the stdio handshake; the future is
        # awaited afterwards so any CalledProcessError still surfaces.
        #
        # In default (non-strict) mode, both probes are best-effort: errors
        # are captured into stdio_probe_error / cli_probe_error and surfaced
        # in the JSON report under checks.stdio_startup.error /
        # checks.cli_fallback_startup. The doctor still exits 0 unless BOTH
        # probes fail (signal: workspace is structurally broken). In strict
        # mode (WORKBAY_HANDOFF_DOCTOR_STRICT=1) any probe failure re-raises.
        deadline_at = time.monotonic() + _resolve_doctor_deadline_seconds()
        with ThreadPoolExecutor(max_workers=1) as _probe_pool:
            cli_timeout = _remaining_deadline_seconds(deadline_at)
            cli_future = _probe_pool.submit(
                _check_cli_startup,
                config,
                cli_env,
                timeout=cli_timeout,
            )
            try:
                stdio_timeout = _resolve_doctor_stdio_timeout(
                    deadline_cap=_remaining_deadline_seconds(deadline_at),
                )
                stdio_result = asyncio.run(
                    _check_stdio_startup(
                        config,
                        launcher,
                        Path(temp_dir),
                        timeout_s=stdio_timeout,
                    )
                )
                if stdio_result["ok"]:
                    stdio_tools = stdio_result["tools"]
                else:
                    stdio_probe_error = stdio_result.get("error")
            except (Exception, OSError) as exc:  # noqa: BLE001 — diagnostic capture
                stdio_probe_error = f"{type(exc).__name__}: {exc}"
            wait_started = time.monotonic()
            try:
                cli_result = cli_future.result(timeout=_remaining_deadline_seconds(deadline_at))
            except FuturesTimeoutError:
                waited = time.monotonic() - wait_started
                cli_result = {
                    "ok": False,
                    "error": (
                        f"CLI startup probe timed out after {waited:.1f}s wait "
                        f"({_resolve_doctor_deadline_seconds():.0f}s doctor deadline exhausted)"
                    ),
                    "remediation": (
                        "The `mcp-workbay-handoff init-state --check` CLI probe did not return within "
                        "the doctor deadline. Check package install and workspace health, "
                        "or raise WORKBAY_DOCTOR_DEADLINE_SECONDS."
                    ),
                }
            if not cli_result["ok"]:
                cli_probe_error = cli_result.get("error")
                cli_probe_remediation = cli_result.get("remediation")

        if strict_mode:
            if stdio_probe_error:
                raise RuntimeError(stdio_probe_error)
            if cli_probe_error:
                raise RuntimeError(cli_probe_error)

    _registry = _build_tool_registry()
    _core_count = sum(1 for e in _registry if e.profile == "core")
    _extended_count = sum(1 for e in _registry if e.profile == "extended")

    # Portable hook semantics discovery: enumerate defined hooks and check
    # for observable evidence of each one's durable output in this workspace.
    ace_reflect_log = config.state_dir / "ace_reflect_log.jsonl"
    worker_log_dir = _worker_daemon_log_dir(config)
    worker_logs_found = any(worker_log_dir.glob("worker-*.jsonl")) if worker_log_dir.exists() else False
    scope_violation_found = _worker_jsonl_has_event(worker_log_dir, WorkerEventName.SCOPE_VIOLATION)
    portable_hook_semantics = [
        {
            "name": "after_review_findings_recorded",
            "trigger": "worker-daemon review turn produces new findings",
            "durable_output": ".task-state/ace_reflect_log.jsonl",
            "evidence_path": str(ace_reflect_log),
            "evidence_found": ace_reflect_log.exists(),
        },
        {
            "name": "before_close_check",
            "trigger": "integrity_check(kind='close') is invoked",
            "durable_output": "CURRENT_TASK.json rewritten from the live workspace summary",
            "evidence_path": str(config.current_task_path),
            "evidence_found": config.current_task_path.exists(),
        },
        {
            "name": "after_worker_turn",
            "trigger": "worker execution turn completes",
            "durable_output": "any worker-*.jsonl under the primary worktree logs/worker-daemon directory",
            "evidence_path": str(worker_log_dir),
            "evidence_found": worker_logs_found,
        },
        {
            "name": "after_task_switch",
            "trigger": "CURRENT_TASK.json is present at the configured path",
            "durable_output": "CURRENT_TASK.json exists at the configured path",
            "evidence_path": str(config.current_task_path),
            "evidence_found": config.current_task_path.exists(),
        },
        {
            "name": "before_review_prompt_build",
            "trigger": "worker JSONL contains a scope_violation event (owned-path check tripped)",
            "durable_output": "scope_violation event in worker-*.jsonl",
            "evidence_path": str(worker_log_dir),
            "evidence_found": scope_violation_found,
        },
    ]

    # Both stdio and CLI probes failed → workspace is structurally broken.
    # Report ok=false so non-strict callers still see a non-positive signal
    # without the doctor itself raising. A missing idx_review_findings_finding_id
    # is the same class of hard structural miss: nested-only reporting would
    # leave top-level ok true whenever either startup probe works.
    stdio_ok = stdio_probe_error is None
    cli_ok = cli_probe_error is None
    overall_ok = (stdio_ok or cli_ok) and bool(finding_id_index_check.get("ok"))

    stdio_startup_block: dict[str, Any] = {
        "ok": stdio_ok,
        "tool_count": len(stdio_tools),
        "tool_profile": config.tool_profile,
        "registry_counts": {
            "core": _core_count,
            "extended": _extended_count,
            "total": len(_registry),
        },
        # tool_profile cannot subset the registry (_VALID_TOOL_PROFILES is
        # ("all",) only). These counts are an unfiltered inventory of
        # _build_tool_registry(), not a serving-policy slice.
        "registry_inventory_scope": "unfiltered_build_tool_registry",
    }
    if stdio_probe_error is not None:
        stdio_startup_block["error"] = stdio_probe_error
    cli_startup_block: dict[str, Any] = {"ok": cli_ok}
    if cli_probe_error is not None:
        cli_startup_block["error"] = cli_probe_error
    if cli_probe_remediation is not None:
        cli_startup_block["remediation"] = cli_probe_remediation

    # internal: surface semantic-reinjection provider + backfill
    # coverage. Both are informational (opt-in feature) and do not gate
    # overall_ok; a configured-but-corrupt artifact reports its own ok=False.
    embedding_env = resolve_embedding_env(config=config)
    embedding_provider_check = _check_embedding_provider(embedding_env)
    embedding_coverage_check = _check_embedding_backfill_coverage(config.db_path, env=embedding_env)
    embedding_failed_check = _check_embedding_failed_signal(
        config.db_path,
        embeddings_enabled=embedding_provider_check.get("configured") is True,
    )

    # internal / T13: src↔installed skew (surfacing only).
    from .package_skew import detect_src_installed_skew

    src_installed_skew_check = detect_src_installed_skew()
    mcp_protocol_check = check_mcp_protocol()

    from . import __version__

    return {
        "ok": overall_ok,
        "version": __version__,
        "workspace_root": str(config.workspace_root),
        "state_dir": str(config.state_dir),
        "db_path": str(config.db_path),
        "artifact_db_path": str(config.artifact_db_path),
        "current_task_path": str(config.current_task_path),
        "exports_dir": str(config.exports_dir),
        "checks": {
            "sqlite": True,
            "fts5_available": True,
            "state_dir_writable": state_dir_check,
            "handoff_fts_index": handoff_fts_check,
            "review_findings_finding_id_index": finding_id_index_check,
            "stdio_startup": stdio_startup_block,
            "cli_fallback_startup": cli_startup_block,
            "embedding_provider": embedding_provider_check,
            "embedding_backfill_coverage": embedding_coverage_check,
            "embedding_failed_signal": embedding_failed_check,
            "embed_health": read_embed_health(config.db_path, env=embedding_env),
            "src_installed_skew": src_installed_skew_check,
            "mcp_protocol": mcp_protocol_check,
        },
        "portable_hook_semantics": portable_hook_semantics,
    }
