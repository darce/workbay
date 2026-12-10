from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import threading
from contextlib import closing
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Literal, cast

from pydantic import ValidationError

from . import __version__
from .api import (
    TOOL_DESCRIPTIONS,
    ArchiveParam,
    ArgSpec,
    ArtifactsParam,
    CompactionParam,
    ContinuationParam,
    IntegrityCheckParam,
    NextActionsParam,
    RecordEventParam,
    ReviewFindingsParam,
    ReviewRunsParam,
    TerminalGuardTelemetryParam,
    ToolEntry,
    TouchedFilesParam,
    ValidateParam,
    archive,
    artifacts,
    build_handoff_mcp,
    collect_stale_nonscratch_open_findings,
    compaction,
    configure_runtime,
    continuation,
    export_handoff_state,
    find_related_prior_work,
    get_handoff_state,
    get_verified_tests,
    import_handoff_state,
    init_state,
    integrity_check,
    next_actions,
    reconcile_reviewer_scratch_findings_gc,
    record_event,
    render_handoff,
    resource_history,
    resource_status,
    review_findings,
    review_runs,
    run_doctor,
    search_handoff,
    set_handoff_state,
    task_history,
    task_status,
    terminal_guard_telemetry,
    touched_files,
    validate,
)
from .config import RuntimeConfig
from .embedding_env import apply_embedding_env, embedding_workspace_root
from .orientation_reads import resolve_harness
from .review_findings_api import (
    ReviewFindingsBatchRecordOp,
    ReviewFindingsDispositionOp,
    ReviewFindingsIntegrateOp,
    ReviewFindingsListOp,
    ReviewFindingsMergeOp,
    ReviewFindingsReanchorOp,
    ReviewFindingsRecordOp,
    ReviewFindingsRepairProvenanceOp,
    ReviewFindingsResolveOp,
    ReviewFindingsUpdateOp,
)


def _print_json(payload: str | dict, *, exit_nonzero_on_not_ok: bool = True) -> None:
    if isinstance(payload, str):
        print(payload)
        try:
            parsed = json.loads(payload)
        except (TypeError, json.JSONDecodeError):
            parsed = None
    else:
        print(json.dumps(payload, indent=2, sort_keys=True))
        parsed = payload
    if exit_nonzero_on_not_ok and isinstance(parsed, dict) and parsed.get("ok") is False:
        raise SystemExit(1)


# ---------------------------------------------------------------------------
# Registry infrastructure
# ---------------------------------------------------------------------------


@dataclass
class CliEntry:
    """Registry entry for a single CLI sub-command and its failure policy."""

    name: str
    dispatch: Callable[[argparse.Namespace], Any]
    description: str = ""
    args: list[ArgSpec] = field(default_factory=list)
    exit_nonzero_on_not_ok: bool = True


def _auto_dispatch(handler: Callable[..., Any], cli_args: list[ArgSpec]) -> Callable[[argparse.Namespace], Any]:
    """Generate a dispatch function from ArgSpec definitions.

    Works for tools where every ArgSpec dest matches the handler parameter name directly.
    Use ``_CLI_DISPATCH_OVERRIDES`` for tools that require custom logic (negations, dict
    construction, file reading, etc.).
    """

    def dispatch(args: argparse.Namespace) -> Any:
        kwargs: dict[str, Any] = {}
        for spec in cli_args:
            if spec.name.startswith("-"):
                dest = spec.dest or spec.name.lstrip("-").replace("-", "_")
            else:
                dest = spec.dest or spec.name
            value = getattr(args, dest, None)
            if value is None and spec.default is None:
                continue
            kwargs[dest] = value
        return handler(**kwargs)

    return dispatch


def _add_arg(sub: argparse.ArgumentParser, spec: ArgSpec) -> None:
    """Add one ArgSpec to a subparser."""
    is_positional = not spec.name.startswith("-")
    kwargs: dict[str, Any] = {}
    if spec.help:
        # S1-A-006: argparse runs help strings through %-interpolation, so a literal
        # '%' (e.g. in a percentage) raises ValueError on --help. Escape centrally
        # here so every ArgSpec help string is covered, not just parser descriptions.
        kwargs["help"] = spec.help.replace("%", "%%")
    if spec.action:
        kwargs["action"] = spec.action
        if spec.action == "store_true":
            kwargs.setdefault("default", False)
        elif spec.action == "append":
            kwargs["default"] = spec.default
    elif not is_positional:
        if spec.type is not str:
            kwargs["type"] = spec.type
        kwargs["default"] = spec.default
    else:
        # positional — type and default handled by nargs
        if spec.type is not str:
            kwargs["type"] = spec.type
    if not is_positional and spec.required:
        kwargs["required"] = True
    if spec.choices:
        kwargs["choices"] = spec.choices
    if spec.nargs:
        kwargs["nargs"] = spec.nargs
    if spec.dest and not is_positional:
        kwargs["dest"] = spec.dest
    sub.add_argument(spec.name, **kwargs)


# ---------------------------------------------------------------------------
# Command dispatch functions
# ---------------------------------------------------------------------------
# Most MCP-registry tools are dispatched automatically via _auto_dispatch() in
# _build_cli_registry(). Only tools that require custom argument handling
# (negations, dict construction, file reading) need an explicit function here.


# review-findings shares one subparser across every --operation. Argparse
# therefore accepts the union of all flags; the selected op model only carries
# a subset. Map operation -> model so an explicitly set flag that the model
# cannot carry is refused (SystemExit naming the flag) rather than dropped.
_REVIEW_FINDINGS_OP_MODELS: dict[str, type] = {
    "record": ReviewFindingsRecordOp,
    "batch_record": ReviewFindingsBatchRecordOp,
    "update": ReviewFindingsUpdateOp,
    "resolve": ReviewFindingsResolveOp,
    "repair_provenance": ReviewFindingsRepairProvenanceOp,
    "merge": ReviewFindingsMergeOp,
    "integrate": ReviewFindingsIntegrateOp,
    "disposition": ReviewFindingsDispositionOp,
    "reanchor": ReviewFindingsReanchorOp,
    "list": ReviewFindingsListOp,
}

# CLI dest -> model field when names differ or the dest nests under a parent.
_REVIEW_FINDINGS_CLI_TO_FIELD: dict[str, str] = {
    "line_start": "details",
    "line_end": "details",
    "fix": "details",
    "actor_commit_sha": "actor",
    "actor_branch": "actor",
    "findings_json": "findings",
    "findings_file": "findings",
    "resolve_finding_id": "finding_ids",
}

# Destinations always present on the Namespace because the ArgSpec sets a
# non-None default. Treat as "explicitly set" only when the value differs from
# that default so unpassed flags do not false-positive the guard.
_REVIEW_FINDINGS_ALWAYS_DEFAULTS: dict[str, Any] = {
    "limit": 20,
    "offset": 0,
    "detail": "full",
    "integration_ref": "main",
    "all_open": False,
    "retire_sources": True,
}

# Destinations owned by the shared review-findings subparser (not operation).
_REVIEW_FINDINGS_CLI_DESTS: tuple[str, ...] = (
    "session",
    "finding_id",
    "resolve_finding_id",
    "severity",
    "file_path",
    "description",
    "line_start",
    "line_end",
    "fix",
    "impact",
    "origin",
    "failure_scenario",
    "impact_reason",
    "findings_json",
    "findings_file",
    "all_open",
    "status",
    "finding_db_id",
    "resolution_notes",
    "reopen_reason",
    "verified_commit_sha",
    "verification_evidence",
    "review_mode",
    "integration_ref",
    "actor_commit_sha",
    "actor_branch",
    "limit",
    "offset",
    "detail",
    "task_ref",
    "source_task_refs",
    "target_task_ref",
    "retire_sources",
)


def _review_findings_cli_arg_is_set(dest: str, value: Any) -> bool:
    """Return True when the caller explicitly supplied a non-default value."""
    if dest in _REVIEW_FINDINGS_ALWAYS_DEFAULTS:
        return value != _REVIEW_FINDINGS_ALWAYS_DEFAULTS[dest]
    if value is None or value is False or value == []:
        return False
    return True


def _reject_unhonoured_review_findings_flags(args: argparse.Namespace) -> None:
    """Refuse flags the selected operation's pydantic model cannot carry.

    Shared-subparser shape means argparse accepts every review-findings flag on
    every operation. Silently dropping an explicit flag returns ok:true while
    the value never lands (RLSE-05). Drive rejection from the op model field set
    so new flags/ops stay covered without a per-flag blocklist (REF-12).
    """
    model = _REVIEW_FINDINGS_OP_MODELS.get(args.operation)
    if model is None:
        return
    fields = model.model_fields
    for dest in _REVIEW_FINDINGS_CLI_DESTS:
        if not hasattr(args, dest):
            continue
        value = getattr(args, dest)
        if not _review_findings_cli_arg_is_set(dest, value):
            continue
        model_field = _REVIEW_FINDINGS_CLI_TO_FIELD.get(dest, dest)
        if model_field not in fields:
            flag = "--" + dest.replace("_", "-")
            raise SystemExit(f"{flag} is not accepted for --operation={args.operation}")


def _dispatch_review_findings(args: argparse.Namespace) -> Any:
    _reject_unhonoured_review_findings_flags(args)

    payload: dict[str, Any] = {"operation": args.operation}
    if args.task_ref is not None:
        payload["task_ref"] = args.task_ref

    if args.operation in ("resolve", "update", "merge"):
        actor: dict[str, str] = {}
        actor_commit_sha = getattr(args, "actor_commit_sha", None)
        actor_branch = getattr(args, "actor_branch", None)
        if actor_commit_sha is not None:
            actor["commit_sha"] = actor_commit_sha
        if actor_branch is not None:
            actor["branch"] = actor_branch
        if actor:
            payload["actor"] = actor

    if args.operation == "record":
        payload["session"] = args.session
        payload["finding_id"] = args.finding_id
        payload["severity"] = args.severity
        payload["file_path"] = args.file_path
        payload["description"] = args.description
        if args.impact is not None:
            payload["impact"] = args.impact
        for key in ("failure_scenario", "impact_reason"):
            if getattr(args, key, None) is not None:
                payload[key] = getattr(args, key)
        if args.origin is not None:
            payload["origin"] = args.origin
        details: dict[str, Any] = {}
        if args.line_start is not None:
            details["line_start"] = args.line_start
        if args.line_end is not None:
            details["line_end"] = args.line_end
        if args.fix:
            details["fix"] = args.fix
        if details:
            payload["details"] = details
        if args.review_mode is not None:
            payload["review_mode"] = args.review_mode
    elif args.operation == "batch_record":
        payload["session"] = args.session
        findings_json = args.findings_json
        if findings_json is None and args.findings_file:
            findings_json = Path(args.findings_file).read_text()
        payload["findings"] = json.loads(findings_json or "[]")
    elif args.operation == "resolve":
        if args.session is not None:
            payload["session"] = args.session
        if args.resolve_finding_id:
            payload["finding_ids"] = args.resolve_finding_id
        payload["all_open"] = args.all_open
        if args.resolution_notes is not None:
            payload["resolution_notes"] = args.resolution_notes
        if args.verification_evidence is not None:
            payload["verification_evidence"] = args.verification_evidence
    elif args.operation == "integrate":
        if args.integration_ref is not None:
            payload["integration_ref"] = args.integration_ref
    elif args.operation == "merge":
        payload["source_task_refs"] = args.source_task_refs or []
        payload["target_task_ref"] = args.target_task_ref
        payload["retire_sources"] = args.retire_sources
    elif args.operation == "disposition":
        if args.finding_id is None:
            raise SystemExit("--finding-id is required when --operation=disposition")
        if args.task_ref is None:
            raise SystemExit("--task-ref is required when --operation=disposition")
        if args.status is None:
            raise SystemExit("--status is required when --operation=disposition")
        payload["finding_id"] = args.finding_id
        payload["status"] = args.status
        if args.resolution_notes is not None:
            payload["resolution_notes"] = args.resolution_notes
    elif args.operation == "update":
        payload["status"] = args.status
        if args.impact is not None:
            payload["impact"] = args.impact
        for key in ("failure_scenario", "impact_reason"):
            if getattr(args, key, None) is not None:
                payload[key] = getattr(args, key)
        if args.origin is not None:
            payload["origin"] = args.origin
        if args.finding_id is not None:
            payload["finding_id"] = args.finding_id
        if args.finding_db_id is not None:
            payload["finding_db_id"] = args.finding_db_id
        if args.resolution_notes is not None:
            payload["resolution_notes"] = args.resolution_notes
        if args.reopen_reason is not None:
            payload["reopen_reason"] = args.reopen_reason
        if args.verified_commit_sha is not None:
            payload["verified_commit_sha"] = args.verified_commit_sha
        if args.verification_evidence is not None:
            payload["verification_evidence"] = args.verification_evidence
        if args.session is not None:
            payload["session"] = args.session
    else:
        if args.status is not None:
            payload["status"] = args.status
        if args.severity is not None:
            payload["severity"] = args.severity
        payload["limit"] = args.limit
        payload["offset"] = args.offset
        payload["detail"] = args.detail
        if args.review_mode is not None:
            payload["review_mode"] = args.review_mode
        if args.finding_id is not None:
            payload["finding_id"] = args.finding_id
        if args.finding_db_id is not None:
            payload["finding_db_id"] = args.finding_db_id

    return review_findings(review=cast(ReviewFindingsParam, payload))


def _dispatch_review_runs(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"operation": args.operation}
    if args.task_ref is not None:
        payload["task_ref"] = args.task_ref

    if args.operation == "record":
        payload["review_run_id"] = args.review_run_id
        payload["session"] = args.session
        payload["subject_path"] = args.subject_path
        payload["subject_kind"] = args.subject_kind
        payload["review_mode"] = args.review_mode
        if args.verdict is not None:
            payload["verdict"] = args.verdict
        if args.verdict_decision is not None:
            payload["verdict_decision"] = args.verdict_decision
    elif args.operation == "list":
        if args.subject_path is not None:
            payload["subject_path"] = args.subject_path
        if args.review_mode is not None:
            payload["review_mode"] = args.review_mode
        if args.verdict is not None:
            payload["verdict"] = args.verdict
        payload["limit"] = args.limit
        payload["offset"] = args.offset
    else:
        if args.subject_path is not None:
            payload["subject_path"] = args.subject_path

    return review_runs(review=cast(ReviewRunsParam, payload))


def _dispatch_terminal_guard_telemetry(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"operation": args.operation}
    if args.task_ref is not None:
        payload["task_ref"] = args.task_ref

    if args.operation == "record":
        if args.worktree_path is not None:
            payload["worktree_path"] = args.worktree_path
        payload["harness"] = args.harness
        payload["tool_name"] = args.tool_name
        payload["decision"] = args.decision
        if args.trigger is not None:
            payload["trigger"] = args.trigger
        if args.native_tool_hint is not None:
            payload["native_tool_hint"] = args.native_tool_hint
        payload["command_preview"] = args.command_preview
        payload["policy_version"] = args.policy_version
        payload["policy_source"] = args.policy_source
        if args.fallback_source is not None:
            payload["fallback_source"] = args.fallback_source
        if args.created_at is not None:
            payload["created_at"] = args.created_at
    elif args.operation == "replay":
        if args.spool_path is not None:
            payload["spool_path"] = args.spool_path
    else:
        if args.decision is not None:
            payload["decision"] = args.decision
        if args.harness is not None:
            payload["harness"] = args.harness
        if args.tool_name is not None:
            payload["tool_name"] = args.tool_name
        payload["limit"] = args.limit
        payload["offset"] = args.offset

    return terminal_guard_telemetry(telemetry=cast(TerminalGuardTelemetryParam, payload))


def _dispatch_get_verified_tests(args: argparse.Namespace) -> Any:
    passed: bool | None = None
    if args.passed == "true":
        passed = True
    elif args.passed == "false":
        passed = False
    return get_verified_tests(
        task_ref=args.task_ref,
        lane_id=args.lane_id,
        branch=args.branch,
        commit_sha=args.commit_sha,
        passed=passed,
        include_traces=args.include_traces,
        correlated_file=args.correlated_file,
        correlation_window_minutes=args.correlation_window_minutes,
        exclude_never_passed=args.exclude_never_passed,
        limit=args.limit,
        offset=args.offset,
    )


def _dispatch_event_record(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"event_kind": args.event_kind}
    if args.event_id is not None:
        payload["event_id"] = args.event_id
    if args.task_ref is not None:
        payload["task_ref"] = args.task_ref

    actor: dict[str, str] = {}
    for flag in ("agent", "model", "model_label", "reasoning_level", "branch", "commit_sha", "lane_id"):
        value = getattr(args, flag, None)
        if value is not None:
            actor[flag] = value
    harness = resolve_harness()
    if (
        "agent" not in actor
        and "model" not in actor
        and "model_label" not in actor
        and not (os.environ.get("WORKBAY_HANDOFF_DEFAULT_AGENT") or "").strip()
        and ((os.environ.get("WORKBAY_HARNESS") or "").strip() or (os.environ.get("CODEX_HARNESS") or "").strip())
        and harness != "unknown"
    ):
        actor["agent"] = harness
    if actor:
        payload["actor"] = actor

    if args.event_kind == "decision":
        payload["session"] = args.session
        payload["decision"] = args.decision
        if args.rationale is not None:
            payload["rationale"] = args.rationale
        if args.input_tokens is not None:
            payload["input_tokens"] = args.input_tokens
        if args.output_tokens is not None:
            payload["output_tokens"] = args.output_tokens
        if args.total_tokens is not None:
            payload["total_tokens"] = args.total_tokens
        if args.changed_files:
            payload["changed_files"] = args.changed_files
    elif args.event_kind == "test_result":
        payload["session"] = args.session
        payload["command"] = args.command
        payload["passed"] = args.passed
        if args.result is not None:
            payload["result"] = args.result
        if args.traces:
            payload["traces"] = args.traces
        if args.exit_code is not None:
            payload["exit_code"] = args.exit_code
    else:
        payload["operation"] = args.operation
        if args.description is not None:
            payload["description"] = args.description
        if args.blocker_id is not None:
            payload["blocker_id"] = args.blocker_id

    return record_event(event=cast(RecordEventParam, payload))


def _resolve_installed_package_version(package_name: str) -> str | None:
    """Best-effort version provenance for the named (module) package.

    Tries the name as a distribution first, then maps module -> dist via
    ``packages_distributions`` (e.g. ``workbay_handoff_mcp`` ->
    ``mcp-workbay-handoff``). Returns None when unresolvable — the
    error row still lands, just without version provenance.
    """
    try:
        from importlib import metadata as importlib_metadata  # noqa: PLC0415

        try:
            return importlib_metadata.version(package_name)
        except importlib_metadata.PackageNotFoundError:
            dists = importlib_metadata.packages_distributions().get(package_name)
            if dists:
                return importlib_metadata.version(dists[0])
    except Exception:
        pass
    return None


def _dispatch_errors_record(args: argparse.Namespace) -> dict:
    from .agent_errors import record_agent_error_direct  # noqa: PLC0415

    package_version = args.package_version
    if package_version is None and args.package_name:
        package_version = _resolve_installed_package_version(args.package_name)

    return record_agent_error_direct(
        error_class=args.error_class,
        summary=args.summary,
        detail=args.detail,
        tool_name=args.tool_name,
        command_preview=args.command_preview,
        package_name=args.package_name,
        package_version=package_version,
        workbay_release=args.workbay_release,
        harness=args.harness,
        task_ref=args.task_ref,
    )


def _errors_record_exit_nonzero(result: object) -> bool:
    """Fail caller errors; exempt only a failed best-effort spool append."""
    if not isinstance(result, dict) or result.get("ok") is not False:
        return False
    return not str(result.get("error") or "").startswith("spool write failed:")


def _dispatch_errors_replay_spool(args: argparse.Namespace) -> dict:
    from .agent_errors import replay_agent_error_spool  # noqa: PLC0415
    from .runtime import get_runtime_config  # noqa: PLC0415

    # Honour --workspace-root via configure_runtime: replay_agent_error_spool
    # resolves the primary state dir from cwd, so without an explicit cwd the
    # process cwd wins and the flag is inert (internal R1).
    max_batch = getattr(args, "max_batch", None)
    runtime = get_runtime_config()
    return replay_agent_error_spool(
        cwd=runtime.workspace_root,
        spool_path=Path(args.spool_path) if args.spool_path else None,
        max_batch=max_batch,
    )


def _dispatch_terminal_guard_record(args: argparse.Namespace) -> dict:
    """Hook-facing record path for terminal_guard_events (internal)."""
    from .terminal_telemetry import record_terminal_guard_event  # noqa: PLC0415

    return record_terminal_guard_event(
        task_ref=args.task_ref,
        worktree_path=args.worktree_path,
        harness=args.harness,
        tool_name=args.tool_name,
        decision=args.decision,
        trigger=args.trigger,
        native_tool_hint=args.native_tool_hint,
        command_preview=args.command_preview,
        policy_version=args.policy_version,
        policy_source=args.policy_source,
        fallback_source=args.fallback_source,
        created_at=args.created_at,
        event_key=args.event_key,
    )


def _dispatch_terminal_guard_replay_spool(args: argparse.Namespace) -> dict:
    """Lifecycle reclaimer drain for the terminal_guard JSONL spool."""
    from .terminal_telemetry import replay_terminal_guard_spool  # noqa: PLC0415

    # max_batch accepted for CLI parity with errors-replay-spool; current
    # replay_terminal_guard_spool is whole-spool (see internal).
    _ = getattr(args, "max_batch", None)
    return replay_terminal_guard_spool(
        spool_path=args.spool_path,
    )


def _dispatch_errors_report(args: argparse.Namespace) -> dict:
    from .agent_errors_report import errors_report  # noqa: PLC0415

    sources = [Path(s) for s in args.sources] if args.sources else None
    return errors_report(
        sources,
        since=args.since,
        mark_harvested=bool(getattr(args, "mark_harvested", False)),
        error_class=getattr(args, "error_class", None),
        before=getattr(args, "before", None),
    )


def _dispatch_errors_export(args: argparse.Namespace) -> None:
    from .agent_errors_report import errors_export  # noqa: PLC0415

    result = errors_export(
        db_path=Path(args.source) if args.source else None,
        since=args.since,
    )
    if not result.get("ok"):
        _print_json(result)
        return
    lines = "".join(json.dumps(row, sort_keys=True) + "\n" for row in result["rows"])
    if args.output:
        Path(args.output).write_text(lines, encoding="utf-8")
        _print_json(
            {
                "ok": True,
                "exported": len(result["rows"]),
                "output": args.output,
                "db_path": result["db_path"],
                "since": result["since"],
            }
        )
        return
    sys.stdout.write(lines)


def _dispatch_next_actions(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"operation": args.operation}
    if args.task_ref is not None:
        payload["task_ref"] = args.task_ref

    if args.operation == "list":
        if args.lane_id is not None:
            payload["lane_id"] = args.lane_id
        if args.status is not None:
            payload["status"] = args.status
        payload["limit"] = args.limit
        payload["offset"] = args.offset
    else:
        if args.action_id is not None:
            payload["action_id"] = args.action_id
        if args.action is not None:
            payload["action"] = args.action
        if args.priority is not None:
            payload["priority"] = args.priority
        if args.status is not None and args.operation == "update":
            payload["status"] = args.status

    return next_actions(action=cast(NextActionsParam, payload))


def _dispatch_artifacts(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"operation": args.operation}
    if args.task_ref is not None:
        payload["task_ref"] = args.task_ref
    if args.lane_id is not None:
        payload["lane_id"] = args.lane_id
    if args.app_root is not None:
        payload["app_root"] = args.app_root

    if args.operation == "record":
        payload["source_kind"] = args.source_kind
        payload["source_label"] = args.source_label
        payload["content_type"] = args.content_type
        if args.summary is not None:
            payload["summary"] = args.summary
        content = args.content
        if content is None and args.content_file:
            content = Path(args.content_file).read_text()
        payload["content"] = content or ""
        if args.metadata_json is not None:
            payload["metadata"] = json.loads(args.metadata_json)
    elif args.operation == "search":
        if args.queries is not None:
            payload["queries"] = args.queries
        if args.source_kind is not None:
            payload["source_kind"] = args.source_kind
        if args.content_type is not None:
            payload["content_type"] = args.content_type
        payload["limit"] = args.limit
        payload["offset"] = args.offset
        payload["detail"] = args.detail
        if args.fields is not None:
            payload["fields"] = args.fields
    elif args.operation == "get":
        if args.source_id is not None:
            payload["source_id"] = args.source_id
        if args.source_label is not None:
            payload["source_label"] = args.source_label
        payload["include_terms"] = args.include_terms
        payload["top_n_terms"] = args.top_n_terms
        payload["detail"] = args.detail
        if args.fields is not None:
            payload["fields"] = args.fields
    else:
        if args.older_than_days is not None:
            payload["older_than_days"] = args.older_than_days

    return artifacts(artifact=cast(ArtifactsParam, payload))


def _dispatch_render_handoff(args: argparse.Namespace) -> Any:
    return render_handoff(
        kind=args.kind,
        task_ref=getattr(args, "task_ref", None),
        write_file=not args.no_write,
    )


def _dispatch_export(args: argparse.Namespace) -> Any:
    return export_handoff_state(
        task_ref=args.task_ref,
        output_path=args.output_path,
        include_markdown=not args.no_markdown,
    )


def _dispatch_artifact_list(args: argparse.Namespace) -> Any:
    return artifacts(
        artifact=cast(
            ArtifactsParam,
            {
                "operation": "search",
                "task_ref": args.task_ref,
                "lane_id": args.lane_id,
                "app_root": args.app_root,
                "source_kind": args.source_kind,
                "limit": args.limit,
                "offset": args.offset,
                "detail": args.detail,
                "fields": args.fields,
            },
        )
    )


def _dispatch_artifact_terms(args: argparse.Namespace) -> Any:
    return artifacts(
        artifact=cast(
            ArtifactsParam,
            {
                "operation": "get",
                "source_id": args.source_id,
                "task_ref": args.task_ref,
                "source_label": args.source_label,
                "include_terms": True,
                "top_n_terms": args.top_n,
                "detail": args.detail,
                "fields": args.fields,
            },
        )
    )


# ---------------------------------------------------------------------------
# CLI registry
# ---------------------------------------------------------------------------


# Tools that need custom dispatch logic (negation flags, dict construction,
# or file-reading side effects). All other MCP tools use _auto_dispatch().
def _dispatch_validate(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"kind": args.kind}
    if args.kind == "decision_id":
        if args.decision is None:
            raise SystemExit("--decision is required when --kind=decision_id")
        payload["decision"] = args.decision
        if args.decision_kind is not None:
            payload["decision_kind"] = args.decision_kind
    else:  # kind == "write"
        if args.tool_name is None:
            raise SystemExit("--tool-name is required when --kind=write")
        if args.payload_json is None:
            raise SystemExit("--payload-json is required when --kind=write")
        try:
            inner_payload = json.loads(args.payload_json)
        except json.JSONDecodeError as exc:
            raise SystemExit(f"--payload-json is not valid JSON: {exc}") from exc
        if not isinstance(inner_payload, dict):
            raise SystemExit("--payload-json must decode to a JSON object")
        payload["tool_name"] = args.tool_name
        payload["payload"] = inner_payload
    return validate(payload=cast(ValidateParam, payload))


def _dispatch_compaction(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"operation": args.operation}
    if args.operation == "record":
        if args.transcript_path is None:
            raise SystemExit("--transcript-path is required when --operation=record")
        if args.task_ref is None:
            raise SystemExit("--task-ref is required when --operation=record")
        if args.harness is None:
            raise SystemExit("--harness is required when --operation=record")
        if args.session_id is None:
            raise SystemExit("--session-id is required when --operation=record")
        payload["transcript_path"] = args.transcript_path
        payload["task_ref"] = args.task_ref
        payload["harness"] = args.harness
        payload["session_id"] = args.session_id
        payload["use_taxonomy_expansion"] = args.use_taxonomy_expansion
    elif args.operation == "get":
        if args.compaction_id is None:
            raise SystemExit("--compaction-id is required when --operation=get")
        payload["compaction_id"] = args.compaction_id
    elif args.operation == "get_latest":
        if args.task_ref is not None:
            payload["task_ref"] = args.task_ref
    else:  # disable | enable | status (internal)
        if args.task_ref is not None:
            payload["task_ref"] = args.task_ref
    return compaction(payload=cast(CompactionParam, payload))


def _dispatch_continuation(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"operation": args.operation}
    if args.task_ref is not None:
        payload["task_ref"] = args.task_ref
    if args.lane_id is not None:
        payload["lane_id"] = args.lane_id
    pointers_json = getattr(args, "pointers_json", None)
    prepared_id = getattr(args, "prepared_id", None)
    packet_id = getattr(args, "packet_id", None)
    if prepared_id is not None and args.operation != "save":
        raise SystemExit("--prepared-id is only valid with --operation=save")
    if args.operation == "save":
        for field in ("done_do_not_redo", "next_actions", "verified_anchors", "gotchas"):
            value = getattr(args, field, None)
            if value is not None:
                payload[field] = value
        if pointers_json is not None:
            # Single registry path for the flat and noun CLIs: malformed JSON or
            # pointer shapes are usage errors raised before any write ([API-04]).
            try:
                payload["pointers"] = json.loads(pointers_json)
            except json.JSONDecodeError as exc:
                raise SystemExit(f"--pointers-json must be a JSON object: {exc.msg}") from exc
        if prepared_id is not None:
            payload["prepared_id"] = prepared_id
    elif args.operation == "load":
        if pointers_json is not None:
            raise SystemExit("--pointers-json is only valid with --operation=save")
        if packet_id is not None:
            payload["packet_id"] = packet_id
    elif args.operation == "prepare":
        # prepare derives every section from local handoff rows; section,
        # pointer and packet flags would be silently ignored, so refuse them.
        supplied = [
            flag
            for flag, value in (
                ("--done-do-not-redo", getattr(args, "done_do_not_redo", None)),
                ("--next-actions", getattr(args, "next_actions", None)),
                ("--verified-anchors", getattr(args, "verified_anchors", None)),
                ("--gotchas", getattr(args, "gotchas", None)),
                ("--pointers-json", pointers_json),
                ("--packet-id", packet_id),
            )
            if value is not None
        ]
        if supplied:
            raise SystemExit(f"{', '.join(supplied)} not valid with --operation=prepare")
    try:
        return continuation(payload=cast(ContinuationParam, payload))
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}" for error in exc.errors()
        )
        raise SystemExit(f"continuation payload is invalid: {problems}") from exc


def _dispatch_integrity_check(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"kind": args.kind}
    if args.kind == "working_tree":
        if args.workspace_root is not None:
            payload["workspace_root"] = args.workspace_root
        if args.expected_dirty:
            payload["expected_dirty"] = args.expected_dirty
    elif args.kind == "post_merge":
        if args.merged_sha is None:
            raise SystemExit("--merged-sha is required when --kind=post_merge")
        payload["merged_sha"] = args.merged_sha
        payload["expected_changed_files"] = args.expected_changed_files or []
        if args.workspace_root is not None:
            payload["workspace_root"] = args.workspace_root
    else:  # kind == "close"
        if args.task_ref is not None:
            payload["task_ref"] = args.task_ref
        payload["allow_no_active_task"] = args.allow_no_active_task
        payload["enforce"] = args.enforce
        payload["require_fresh_tests"] = args.require_fresh_tests
        if args.current_commit_sha is not None:
            payload["current_commit_sha"] = args.current_commit_sha
    return integrity_check(payload=cast(IntegrityCheckParam, payload))


def _dispatch_archive(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"operation": args.operation}
    if args.operation == "archive":
        if args.task_ref is not None:
            payload["task_ref"] = args.task_ref
        if args.notes is not None:
            payload["notes"] = args.notes
        payload["clear_active_if_matches"] = args.clear_active_if_matches
        payload["prune_working_rows"] = args.prune_working_rows
        payload["allow_destructive_clear"] = args.allow_destructive_clear
        payload["cascade_maint_review"] = args.cascade_maint_review
        payload["tombstone_findings"] = args.tombstone_findings
    elif args.operation == "gc":
        payload["apply"] = args.apply
    elif args.operation == "reap":
        payload["apply"] = args.apply
        if args.task_ref is not None:
            payload["task_ref"] = args.task_ref
    elif args.operation == "reap_scratch":
        payload["apply"] = args.apply
    elif args.operation == "reap_done":
        payload["apply"] = args.apply
        if args.task_ref is not None:
            payload["task_ref"] = args.task_ref
    elif args.operation == "retention":
        payload["apply"] = args.apply
        if getattr(args, "older_than_days", None) is not None:
            payload["older_than_days"] = args.older_than_days
    else:  # operation == "get"
        if args.task_ref is None:
            raise SystemExit("--task-ref is required when --operation=get")
        payload["task_ref"] = args.task_ref
        payload["include_snapshot"] = args.include_snapshot
    return archive(payload=cast(ArchiveParam, payload))


def _dispatch_touched_files(args: argparse.Namespace) -> Any:
    payload: dict[str, Any] = {"operation": args.operation}
    if args.operation == "record":
        if args.file_path is None:
            raise SystemExit("--file-path is required when --operation=record")
        if args.change_kind is None:
            raise SystemExit("--change-kind is required when --operation=record")
        payload["file_path"] = args.file_path
        payload["change_kind"] = args.change_kind
        if args.session is not None:
            payload["session"] = args.session
        if args.commit_sha is not None:
            payload["commit_sha"] = args.commit_sha
        if args.task_ref is not None:
            payload["task_ref"] = args.task_ref
    else:  # operation == "list"
        if args.task_ref is not None:
            payload["task_ref"] = args.task_ref
        payload["limit"] = args.limit
        payload["offset"] = args.offset
    return touched_files(payload=cast(TouchedFilesParam, payload))


def _dispatch_set_handoff_state(args: argparse.Namespace) -> Any:
    """Custom dispatch for `set` — builds an actor override from --commit-sha / --branch.

    internal: the auto-dispatch can't represent the actor block because
    `set_handoff_state` accepts a structured `actor` parameter rather than flat
    branch/commit_sha args. We mirror the actor-block plumbing already used by
    `_dispatch_event_record` so explicit-commit callers (slice-commit) can write
    a known projection without leaning on the resolver's stored-row fallback.
    """
    kwargs: dict[str, Any] = {
        "task_ref": args.task_ref,
        "objective": args.objective,
        "focus": args.focus,
        "status": args.status,
        "expected_revision": args.expected_revision,
        "target_branch": args.target_branch,
        "target_worktree_path": args.target_worktree_path,
        "task_plan_path": args.task_plan_path,
        "event_id": args.event_id,
        "status_only": args.status_only,
    }
    actor: dict[str, str] = {}
    for flag in ("branch", "commit_sha"):
        value = getattr(args, flag, None)
        if value is not None:
            actor[flag] = value
    if actor:
        kwargs["actor"] = actor
    return set_handoff_state(**kwargs)


def _dispatch_findings_triage(args: argparse.Namespace) -> Any:
    """Classify open findings or apply a reviewed manifest (implementation note).

    --manifest: read-only classify write.
    --apply --from-manifest: execute dispositions/re-anchors from a reviewed JSON
    manifest (fixtures/operator-gated; never pass the live DB casually).
    """
    apply_flag = bool(getattr(args, "apply", False))
    from_manifest = getattr(args, "from_manifest", None)
    manifest_path = getattr(args, "manifest", None)

    if apply_flag:
        if not from_manifest:
            raise SystemExit("findings-triage --apply requires --from-manifest PATH (reviewed classification JSON).")
        from .backlog_triage import DEFAULT_APPLY_BATCH_SIZE, apply_reviewed_manifest
        from .shared_schema import _get_db_connection

        src = Path(from_manifest)
        if not src.is_file():
            raise SystemExit(f"--from-manifest not found: {src}")
        loaded = json.loads(src.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise SystemExit("--from-manifest must be a JSON object")

        batch_size = getattr(args, "batch_size", None)
        if batch_size is None:
            batch_size = DEFAULT_APPLY_BATCH_SIZE
        dry_run = bool(getattr(args, "dry_run", False))

        with _get_db_connection() as conn:
            result = apply_reviewed_manifest(
                conn,
                loaded,
                batch_size=int(batch_size),
                dry_run=dry_run,
            )
        return result

    if not manifest_path:
        raise SystemExit("findings-triage requires --manifest PATH (classify) or --apply --from-manifest PATH (apply).")

    rename_map: dict[str, str] = {}
    rename_map_path = getattr(args, "rename_map", None)
    if rename_map_path:
        try:
            raw = Path(rename_map_path).read_text(encoding="utf-8")
        except OSError as exc:
            raise SystemExit(f"--rename-map could not be read ({rename_map_path}): {exc}")
        try:
            loaded = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise SystemExit(f"--rename-map is not valid JSON ({rename_map_path}): {exc}")
        if not isinstance(loaded, dict):
            raise SystemExit("--rename-map must be a JSON object of old_path -> new_path")
        rename_map = {str(k): str(v) for k, v in loaded.items()}

    from .backlog_triage import classify_open_findings
    from .runtime import get_runtime_config
    from .shared_schema import _get_db_connection

    # Pass workspace_root explicitly so any opt-in git shell-out resolves
    # against the configured workspace, not ambient cwd of another checkout.
    workspace_root = get_runtime_config().workspace_root
    use_git_rename_map = bool(getattr(args, "git_rename_map", False))

    with _get_db_connection() as conn:
        result = classify_open_findings(
            conn,
            rename_map,
            workspace_root=workspace_root,
            use_git_rename_map=use_git_rename_map,
        )

    out_path = Path(manifest_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return {
        "ok": True,
        "manifest_path": str(out_path),
        "open_total": result.get("open_total"),
        "counts": result.get("counts"),
        "degrade": result.get("degrade"),
        "rename_map_size": result.get("rename_map_size"),
        "git_rename_map_size": result.get("git_rename_map_size"),
    }


def _dispatch_find_related_prior_work(args: argparse.Namespace) -> Any:
    semantic_flag = getattr(args, "semantic", None)
    semantic_mode: Literal["warm_only", "allow_cold"] = (
        "warm_only" if semantic_flag in ("warm-only", "require") else "allow_cold"
    )
    deadline = getattr(args, "deadline", None)
    if deadline is not None and deadline <= 0:
        raise SystemExit("--deadline must be greater than 0")

    kwargs: dict[str, Any] = {
        "text": getattr(args, "text", None),
        "finding_id": getattr(args, "finding_id", None),
        "task_ref": getattr(args, "task_ref", None),
        "include_task_refs": getattr(args, "include_task_refs", None),
        "include_plan_paths": getattr(args, "include_plan_paths", None),
        "include_statuses": getattr(args, "include_statuses", None),
        "min_score": getattr(args, "min_score", None),
        "semantic_mode": semantic_mode,
    }
    limit = getattr(args, "limit", None)
    if limit is not None:
        kwargs["limit"] = limit

    cancel_event: threading.Event | None = None
    timer: threading.Timer | None = None
    if deadline is not None:
        cancel_event = threading.Event()
        timer = threading.Timer(deadline, cancel_event.set)
        timer.daemon = True
        timer.start()
        kwargs["_cancel"] = cancel_event

    try:
        result = find_related_prior_work(**kwargs)
    except Exception as exc:
        if cancel_event is not None and cancel_event.is_set() and type(exc).__name__ == "ScanCancelled":
            result = {
                "ok": True,
                "status": "provider_unavailable",
                "results": [],
                "query_mode": "finding_id" if kwargs["finding_id"] else "text" if kwargs["text"] else None,
                "query_model_id": None,
                "note": "deadline_exceeded",
                "task_ref": kwargs["task_ref"],
            }
        else:
            raise
    finally:
        if timer is not None:
            timer.cancel()

    if semantic_flag == "require" and isinstance(result, dict) and result.get("status") in ("provider_unavailable", "busy"):
        note = str(result.get("note") or result.get("status") or "provider_unavailable")
        error_kind = "timeout" if note == "deadline_exceeded" else "provider_unavailable"
        result = {
            **result,
            "ok": False,
            "error": {
                "kind": error_kind,
                "note": note,
            },
        }
    return result


_CLI_DISPATCH_OVERRIDES: dict[str, Callable[[argparse.Namespace], Any]] = {
    "set_handoff_state": _dispatch_set_handoff_state,
    "record_event": _dispatch_event_record,
    "next_actions": _dispatch_next_actions,
    "review_findings": _dispatch_review_findings,
    "review_runs": _dispatch_review_runs,
    "terminal_guard_telemetry": _dispatch_terminal_guard_telemetry,
    "get_verified_tests": _dispatch_get_verified_tests,
    "artifacts": _dispatch_artifacts,
    "render_handoff": _dispatch_render_handoff,  # CLI name: render-handoff
    "export_handoff_state": _dispatch_export,
    "validate": _dispatch_validate,
    "compaction": _dispatch_compaction,
    "continuation": _dispatch_continuation,
    "touched_files": _dispatch_touched_files,
    "integrity_check": _dispatch_integrity_check,
    "archive": _dispatch_archive,
    "find_related_prior_work": _dispatch_find_related_prior_work,
}


def _resource_query_cli_entries() -> list[ToolEntry]:
    """CLI-only lifecycle queries; MCP serves them as render_handoff kinds, not as tools."""
    result = []
    for name, handler, task_scoped, is_history in (
        ("resource_history", resource_history, False, True),
        ("resource_status", resource_status, False, False),
        ("task_history", task_history, True, True),
        ("task_status", task_status, True, False),
    ):
        args = [ArgSpec("--owner-repository", required=True)]
        if task_scoped:
            args += [ArgSpec("--task-ref", required=True), ArgSpec("--lane-id")]
        else:
            args += [
                ArgSpec("--resource-kind", required=not is_history),
                ArgSpec("--identity", required=not is_history),
            ]
        if is_history:
            args += [ArgSpec("--after-id", type=int, default=0), ArgSpec("--limit", type=int, default=25)]
        result.append(
            ToolEntry(
                name,
                handler,
                handler.__doc__ or name,
                cli_args=args,
                cli_name=name.replace("_", "-"),
                surface_class="query",
                entity_family="lifecycle",
            )
        )
    return result


def _review_gc_cli_entries() -> list[ToolEntry]:
    """Preserve the legacy CLI commands after retiring their MCP names."""
    return [
        ToolEntry(
            "reconcile_reviewer_scratch_findings_gc",
            reconcile_reviewer_scratch_findings_gc,
            TOOL_DESCRIPTIONS["reconcile_reviewer_scratch_findings_gc"],
            cli_name="reconcile-scratch-gc",
            cli_args=[ArgSpec("--apply", action="store_true")],
            surface_class="action",
            entity_family="review",
        ),
        ToolEntry(
            "collect_stale_nonscratch_open_findings",
            collect_stale_nonscratch_open_findings,
            TOOL_DESCRIPTIONS["collect_stale_nonscratch_open_findings"],
            cli_name="collect-stale-findings",
            cli_args=[ArgSpec("--apply", action="store_true"), ArgSpec("--batch-size", type=int, default=200)],
            surface_class="query",
            entity_family="review",
        ),
    ]


def _build_cli_registry() -> list[CliEntry]:
    from .api import _build_tool_registry  # noqa: PLC0415

    registry: list[CliEntry] = []
    for tool_entry in [*_build_tool_registry(), *_resource_query_cli_entries(), *_review_gc_cli_entries()]:
        if tool_entry.cli_name is None:
            continue
        override = _CLI_DISPATCH_OVERRIDES.get(tool_entry.name)
        dispatch_fn = override if override is not None else _auto_dispatch(tool_entry.handler, tool_entry.cli_args)
        registry.append(
            CliEntry(
                name=tool_entry.cli_name,
                dispatch=dispatch_fn,
                description=tool_entry.description,
                args=tool_entry.cli_args,
            )
        )

    # CLI-only extras: artifact variants + findings-triage (internal).
    registry.extend(
        [
            # --- artifact extras (CLI variants with slightly different arg shapes) ---
            CliEntry(
                name="artifact-list",
                dispatch=_dispatch_artifact_list,
                description="List artifact sources.",
                args=[
                    ArgSpec("--task-ref"),
                    ArgSpec("--lane-id"),
                    ArgSpec("--app-root"),
                    ArgSpec("--source-kind"),
                    ArgSpec("--limit", type=int, default=50),
                    ArgSpec("--offset", type=int, default=0),
                    ArgSpec("--detail", default="full", choices=["full", "summary"]),
                    ArgSpec("--fields", help="Comma-separated fields to keep in each listed source."),
                ],
            ),
            CliEntry(
                name="artifact-terms",
                dispatch=_dispatch_artifact_terms,
                description="Return artifact with distinctive terms.",
                args=[
                    ArgSpec("--source-id", type=int),
                    ArgSpec("--task-ref"),
                    ArgSpec("--source-label"),
                    ArgSpec("--top-n", type=int, default=10),
                    ArgSpec("--detail", default="full", choices=["full", "summary"]),
                    ArgSpec("--fields", help="Comma-separated fields to keep in the returned source."),
                ],
            ),
            # implementation note: classify (--manifest) + apply (--apply --from-manifest).
            CliEntry(
                name="findings-triage",
                dispatch=_dispatch_findings_triage,
                description=(
                    "Classify open review findings into triage buckets (--manifest) or "
                    "apply a reviewed manifest (--apply --from-manifest). Apply uses "
                    "sanctioned disposition/reanchor ops only; fixtures first."
                ),
                args=[
                    ArgSpec(
                        "--manifest",
                        help="Write classification JSON to this path (classify mode).",
                    ),
                    ArgSpec(
                        "--rename-map",
                        help="JSON file of old_path -> new_path (implementation note rename map). Empty/absent degrades to live/high only.",
                    ),
                    ArgSpec(
                        "--git-rename-map",
                        action="store_true",
                        help=(
                            "Opt in to composing a git-derived rename map under the "
                            "caller --rename-map (default off; empty caller map is the fail-safe)."
                        ),
                    ),
                    ArgSpec(
                        "--apply",
                        action="store_true",
                        help="Apply dispositions/re-anchors from a reviewed manifest (requires --from-manifest).",
                    ),
                    ArgSpec(
                        "--from-manifest",
                        help="Reviewed manifest path for --apply.",
                    ),
                    ArgSpec(
                        "--batch-size",
                        type=int,
                        default=200,
                        help="Apply batch size (default 200; mirrors apply_stale_findings_gc).",
                    ),
                    ArgSpec(
                        "--dry-run",
                        action="store_true",
                        help="With --apply: report would-write outcomes without mutating.",
                    ),
                ],
            ),
        ]
    )

    return registry


# ---------------------------------------------------------------------------
# Parser and main
# ---------------------------------------------------------------------------


def _dispatch_complete_task(args: argparse.Namespace) -> Any:
    from .import_export import complete_task_conditionally  # noqa: PLC0415

    actor: dict[str, str] = {}
    for flag in ("agent", "branch", "commit_sha"):
        value = getattr(args, flag, None)
        if value is not None:
            actor[flag] = value
    return complete_task_conditionally(
        task_ref=args.task_ref,
        operation=args.operation,
        expected_revision=args.expected_revision,
        expected_status=args.expected_status,
        expected_target_branch=args.expected_target_branch,
        expected_target_worktree_path=args.expected_target_worktree_path,
        integration_ref=args.integration_ref,
        notes=args.notes,
        actor=cast(Any, actor) if actor else None,
        clear_active_if_matches=not args.keep_live,
        supersession_receipt=args.supersession_receipt,
        supersession_tip=args.supersession_tip,
        expected_handoff_db_path=args.expected_handoff_db_path,
        expected_handoff_db_identity=args.expected_handoff_db_identity,
        expected_task_generation=args.expected_task_generation,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Portable agent handoff MCP server")
    parser.add_argument(
        "--version",
        action="version",
        version=f"mcp-workbay-handoff {__version__}",
    )
    parser.add_argument("--workspace-root")
    parser.add_argument("--state-dir")
    parser.add_argument("--current-task-path")
    # internal: parity with sibling CLIs (compaction_cli, plan_cli).
    # Picked up by RuntimeConfig.from_args() precedence (arg → env).
    parser.add_argument("--dashboard-path")
    parser.add_argument("--exports-dir")
    parser.add_argument(
        "--tool-profile",
        default=None,
        choices=["all"],
        help="Tool-profile selector. Only the unified 'all' surface is supported.",
    )

    subparsers = parser.add_subparsers(dest="subcommand", required=True)

    # Special-case commands not in the generic registry
    stdio_parser = subparsers.add_parser("serve-stdio")
    stdio_parser.add_argument("--startup-probe", action="store_true", help=argparse.SUPPRESS)
    http_parser = subparsers.add_parser("serve-http")
    http_parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Host address to bind to (default: 127.0.0.1)",
    )
    http_parser.add_argument(
        "--port",
        type=int,
        default=8741,
        help="Port to bind to (default: 8741)",
    )
    subparsers.add_parser("doctor")
    anchor_backfill = subparsers.add_parser(
        "backfill-compaction-anchors", help="Embed eligible retained compaction prose in an initialized v54 database."
    )
    anchor_backfill.add_argument("--dry-run", action="store_true", help="Count eligible rows without embedding.")
    anchor_backfill.add_argument("--batch-size", type=int, default=32, help="Rows per inference batch.")
    anchor_backfill.add_argument("--max-rows", type=int, help="Maximum eligible rows selected for this run.")
    taxonomy_extract = subparsers.add_parser(
        "taxonomy-extract", help="Reconcile taxonomy observations from handoff evidence."
    )
    taxonomy_extract.add_argument("--scope", help="Restrict extraction to one task reference.")
    taxonomy_status = subparsers.add_parser("taxonomy-status", help="Read taxonomy revision and status counts.")
    taxonomy_status.add_argument("--scope", help="Restrict counts to one task reference.")
    subparsers.add_parser("taxonomy-rebuild", help="Rebuild an unpublished taxonomy projection from handoff evidence.")
    scope = subparsers.add_parser(
        "plan-acceptance-scope", help="Inspect native scope evidence or record an independently signed decision."
    )
    scope.add_argument("operation", choices=("inspect", "record"))
    scope.add_argument("--task-ref", required=True)
    scope.add_argument("--review-task-ref")
    scope.add_argument("--plan", required=True)
    scope.add_argument("--source-branch", required=True)
    scope.add_argument("--signed-decision", type=Path)
    # internal: direct-path agent-error write for harness
    # hooks. Special-cased (not registry-driven) because it must not
    # touch the configured runtime DB path — it resolves the primary
    # repo state via the git common dir and spools on schema mismatch.
    errors_record_entry = CliEntry(
        name="errors-record",
        dispatch=_dispatch_errors_record,
        exit_nonzero_on_not_ok=False,
    )
    errors_record_parser = subparsers.add_parser(
        errors_record_entry.name,
        help=(
            "Record a workbay-related agent error via the direct primary-DB path; "
            "spools to .task-state/agent-errors-spool.jsonl when the DB schema "
            "version differs from this package."
        ),
    )
    errors_record_parser.set_defaults(_cli_entry=errors_record_entry)
    errors_record_parser.add_argument("--error-class", required=True)
    errors_record_parser.add_argument("--summary", required=True)
    errors_record_parser.add_argument("--detail")
    errors_record_parser.add_argument("--tool-name")
    errors_record_parser.add_argument("--command-preview")
    errors_record_parser.add_argument("--package-name")
    errors_record_parser.add_argument("--package-version")
    errors_record_parser.add_argument("--workbay-release")
    errors_record_parser.add_argument("--harness", default="hook")
    errors_record_parser.add_argument("--task-ref")
    # Replay half of the spool contract (review finding REV-B-001):
    # drain agent-errors-spool.jsonl into the primary DB once a
    # schema-matching install runs. Mirrors terminal_guard_telemetry's
    # operation=replay precedent.
    errors_replay_parser = subparsers.add_parser(
        "errors-replay-spool",
        help=(
            "Replay spooled agent-error events from "
            ".task-state/agent-errors-spool.jsonl into the primary repo DB; "
            "replayed lines are removed, failed lines kept."
        ),
    )
    errors_replay_parser.add_argument(
        "--spool-path",
        help=(
            "Explicit spool file to drain (default: primary repo .task-state "
            "spool). Overrides only the spool location — the target DB is "
            "always the primary repo's handoff.db resolved from the cwd."
        ),
    )
    errors_replay_parser.add_argument(
        "--max-batch",
        type=int,
        default=None,
        help=(
            "Maximum number of spool lines to drain this call ([RES-14]). "
            "Default: unbounded. Lifecycle callers pass 500 so a ~137-line "
            "backlog clears in one make context."
        ),
    )
    # internal: hook-facing terminal-guard record + lifecycle drain.
    # Mirror errors-record / errors-replay-spool (special-cased, not registry).
    terminal_guard_record_parser = subparsers.add_parser(
        "terminal-guard-record",
        help=(
            "Record a non-pass terminal-guard decision (ask|block) into "
            "terminal_guard_events. Used by PreToolUse guards via detached "
            "shell-out; prints the JSON envelope."
        ),
    )
    terminal_guard_record_parser.add_argument(
        "--decision",
        required=True,
        choices=("ask", "block"),
        help="Non-pass guard decision.",
    )
    terminal_guard_record_parser.add_argument("--tool-name", required=True)
    terminal_guard_record_parser.add_argument("--harness", required=True)
    terminal_guard_record_parser.add_argument("--command-preview", required=True)
    terminal_guard_record_parser.add_argument("--policy-version", required=True)
    terminal_guard_record_parser.add_argument("--policy-source", required=True)
    terminal_guard_record_parser.add_argument("--trigger")
    terminal_guard_record_parser.add_argument("--native-tool-hint")
    terminal_guard_record_parser.add_argument("--task-ref")
    terminal_guard_record_parser.add_argument("--worktree-path")
    terminal_guard_record_parser.add_argument("--fallback-source")
    terminal_guard_record_parser.add_argument("--created-at")
    terminal_guard_record_parser.add_argument("--event-key", help="Stable producer key for invocation deduplication.")
    terminal_guard_replay_parser = subparsers.add_parser(
        "terminal-guard-replay-spool",
        help=(
            "Replay spooled terminal-guard events from "
            ".task-state/terminal_guard.jsonl into the durable ledger; "
            "event-key dedupe. Lifecycle reclaimers drain this alongside "
            "agent-errors."
        ),
    )
    terminal_guard_replay_parser.add_argument(
        "--spool-path",
        help=("Explicit spool file to drain (default: runtime .task-state/terminal_guard.jsonl)."),
    )
    terminal_guard_replay_parser.add_argument(
        "--max-batch",
        type=int,
        default=None,
        help=(
            "Reserved for parity with errors-replay-spool / lifecycle "
            "callers (AGENT_ERRORS_REPLAY_MAX_BATCH). Full flock+max_batch "
            "hardening is internal."
        ),
    )
    # internal: harvest surfaces. Special-cased for the same
    # reason as errors-record — they read handoff.db files (or export
    # bundles) directly, never the configured runtime DB.
    errors_report_parser = subparsers.add_parser(
        "errors-report",
        help=(
            "Cluster agent_errors rows by (error_class, package_name) with "
            "version ranges, counts, and representative samples. No --source "
            "reads the primary repo DB; pass N handoff.db paths or "
            "errors-export bundles to merge consumer repos."
        ),
    )
    errors_report_parser.add_argument(
        "--source",
        action="append",
        dest="sources",
        default=None,
        help="A handoff.db path or errors-export .jsonl bundle (repeatable).",
    )
    errors_report_parser.add_argument("--since", help="Keep rows with last_seen_at >= this timestamp.")
    errors_report_parser.add_argument(
        "--mark-harvested",
        action="store_true",
        help="Mark matching unharvested agent_errors rows as harvested and print a receipt.",
    )
    errors_report_parser.add_argument(
        "--class",
        dest="error_class",
        default=None,
        help="Optional error_class filter for --mark-harvested.",
    )
    errors_report_parser.add_argument(
        "--before",
        default=None,
        help="Optional upper-bound timestamp (last_seen_at <= BEFORE) for --mark-harvested.",
    )
    errors_export_parser = subparsers.add_parser(
        "errors-export",
        help=(
            "Emit redacted agent_errors rows as a JSONL bundle for the "
            "workbay maintainer; reads the primary repo DB unless --source "
            "names one."
        ),
    )
    errors_export_parser.add_argument("--source", help="handoff.db path to export (default: primary repo DB).")
    errors_export_parser.add_argument("--since", help="Keep rows with last_seen_at >= this timestamp.")
    errors_export_parser.add_argument(
        "--output",
        help="Write the JSONL bundle here and print a receipt; omit to stream JSONL to stdout.",
    )
    init_state_parser = subparsers.add_parser("init-state")
    init_state_parser.add_argument(
        "--check",
        action="store_true",
        help="Report state initialization status without creating files",
    )
    init_state_parser.add_argument(
        "--force-reuse-state",
        action="store_true",
        help="Allow reuse of pre-existing state even when foreign-state checks would refuse",
    )
    init_state_parser.add_argument(
        "--expected-remote-url",
        help="Require an adjacent .workbay-bootstrap.json manifest to match this remote_url before reuse",
    )

    # Conditional terminal-authority port: a thin adapter over the library
    # function; it is not an MCP tool and leaves `set`/`archive` unchanged.
    complete_parser = subparsers.add_parser(
        "complete-task",
        help="Complete or archive a selected task, or select and resume exact supersession",
    )
    complete_parser.add_argument("--operation", required=True, choices=("done", "archive", "select", "resume"))
    complete_parser.add_argument("--task-ref", required=True)
    complete_parser.add_argument("--expected-revision", required=True, type=int)
    complete_parser.add_argument("--expected-status", required=True)
    complete_parser.add_argument(
        "--expected-target-branch", required=True, help="Selected target_branch; empty string for NULL"
    )
    complete_parser.add_argument(
        "--expected-target-worktree-path", required=True, help="Selected target_worktree_path; empty string for NULL"
    )
    complete_parser.add_argument("--integration-ref", default="main")
    complete_parser.add_argument("--supersession-receipt")
    complete_parser.add_argument("--supersession-tip")
    complete_parser.add_argument("--expected-handoff-db-path", type=Path, help="Canonical selected Handoff DB path")
    complete_parser.add_argument(
        "--expected-handoff-db-identity", type=json.loads, help="Selected Handoff DB identity as JSON st_dev and st_ino"
    )
    complete_parser.add_argument("--expected-task-generation", help="Exact supersession generation issued by select")
    complete_parser.add_argument("--notes")
    complete_parser.add_argument(
        "--keep-live",
        action="store_true",
        default=False,
        help="With archive: keep the selected live Done row after saving its snapshot",
    )
    complete_parser.add_argument("--agent")
    complete_parser.add_argument("--branch")
    complete_parser.add_argument("--commit-sha")

    # Registry-driven commands
    for entry in _build_cli_registry():
        # Tool descriptions are shared with MCP and may contain literal '%'
        # (e.g. the '%-REV-%' LIKE pattern); argparse %-interpolates help
        # strings, so escape or `--help` raises ValueError.
        sub = subparsers.add_parser(entry.name, help=entry.description.replace("%", "%%"))
        sub.set_defaults(_cli_entry=entry)
        for spec in entry.args:
            if entry.name == "find-related-prior-work" and spec.name == "--include-status":
                spec = replace(
                    spec,
                    help="Filter by task status (handoff_state.status), not finding status.",
                )
            _add_arg(sub, spec)

    return parser


_EMBEDDING_CLI_COMMANDS: frozenset[str] = frozenset(
    {
        "find-related-prior-work",
        "semantic-reinjection-packet",
        "compaction",
        "backfill-compaction-anchors",
    }
)


def _apply_embedding_env_for_config(config: RuntimeConfig) -> None:
    """Load ``.workbay/embedding.env`` using the git-toplevel of the caller workspace."""
    try:
        apply_embedding_env(embedding_workspace_root(config.git_workspace_root or config.workspace_root))
    except Exception as exc:
        print(f"Warning: could not load .workbay/embedding.env: {exc!r}", file=sys.stderr)


def main(argv: list[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)
    config = RuntimeConfig.from_args(args)
    configure_runtime(config)

    if args.subcommand in ("serve-stdio", "serve-http") or args.subcommand in _EMBEDDING_CLI_COMMANDS:
        _apply_embedding_env_for_config(config)

    # Special-case commands
    if args.subcommand == "serve-stdio":
        if args.startup_probe:
            build_handoff_mcp(config, startup_probe=True).run(transport="stdio")
        else:
            build_handoff_mcp(config).run(transport="stdio")
        return
    if args.subcommand == "serve-http":
        build_handoff_mcp(config).run(
            transport="streamable-http",
            host=args.host,
            port=args.port,
        )
        return
    if args.subcommand == "doctor":
        _print_json(run_doctor(config))
        return
    if args.subcommand == "backfill-compaction-anchors":
        from .embeddings.store import backfill_compaction_anchors

        if args.batch_size < 1:
            parser.error("--batch-size must be >= 1")
        if args.max_rows is not None and args.max_rows < 0:
            parser.error("--max-rows must be >= 0")
        _print_json(
            backfill_compaction_anchors(
                config.db_path, dry_run=args.dry_run, batch_size=args.batch_size, max_rows=args.max_rows
            )
        )
        return
    if args.subcommand == "plan-acceptance-scope":
        from .plan_acceptance_scope import ScopeRefusal, Selection, inspect_scope, record_scope

        if (args.operation == "record") != (args.signed_decision is not None):
            parser.error("--signed-decision is required for record only")
        selection = Selection(config.workspace_root, args.task_ref, args.plan, args.source_branch, args.review_task_ref)
        try:
            data = inspect_scope(selection) if args.operation == "inspect" else record_scope(selection, args.signed_decision)
        except ScopeRefusal as exc:
            _print_json({"ok": False, "error": str(exc)})
            return
        _print_json({"ok": True, "data": data})
        return
    if args.subcommand in ("taxonomy-extract", "taxonomy-status", "taxonomy-rebuild"):
        from .embeddings.taxonomy import (
            TaxonomyError,
            extract_taxonomy_observations,
            rebuild_taxonomy,
            taxonomy_status,
        )
        from .shared_schema import connect_handoff_db

        read_only = args.subcommand == "taxonomy-status"
        taxonomy_result: dict[str, object] | dict[str, int]
        try:
            with closing(connect_handoff_db(config.db_path, read_only=read_only, existing_only=not read_only)) as conn:
                if read_only:
                    taxonomy_result = taxonomy_status(conn, scope=args.scope)
                elif args.subcommand == "taxonomy-extract":
                    taxonomy_result = extract_taxonomy_observations(conn, scope=args.scope)
                else:
                    taxonomy_result = rebuild_taxonomy(conn)
        except (sqlite3.Error, TaxonomyError) as exc:
            _print_json({"ok": False, "error": str(exc)})
            return
        _print_json({"ok": True, "data": taxonomy_result})
        return
    entry = getattr(args, "_cli_entry", None)
    if isinstance(entry, CliEntry):
        result = entry.dispatch(args)
        exit_nonzero = entry.exit_nonzero_on_not_ok or (
            entry.name == "errors-record" and _errors_record_exit_nonzero(result)
        )
        _print_json(result, exit_nonzero_on_not_ok=exit_nonzero)
        return
    if args.subcommand == "errors-replay-spool":
        _print_json(_dispatch_errors_replay_spool(args))
        return
    if args.subcommand == "terminal-guard-record":
        _print_json(_dispatch_terminal_guard_record(args))
        return
    if args.subcommand == "terminal-guard-replay-spool":
        _print_json(_dispatch_terminal_guard_replay_spool(args))
        return
    if args.subcommand == "errors-report":
        _print_json(_dispatch_errors_report(args))
        return
    if args.subcommand == "errors-export":
        _dispatch_errors_export(args)
        return
    if args.subcommand == "init-state":
        _print_json(
            init_state(
                config,
                check=args.check,
                force_reuse_state=args.force_reuse_state,
                expected_remote_url=args.expected_remote_url,
            )
        )
        return
    if args.subcommand == "complete-task":
        _print_json(_dispatch_complete_task(args))
        return
    parser.error(f"Unknown command: {args.subcommand}")


# internal: without this guard, `python -m workbay_handoff_mcp.cli`
# imports the module and exits silently doing nothing. The real entry points
# are the console script and the package __main__.py; this makes direct module
# invocation run main() too instead of being a silent no-op trap.
if __name__ == "__main__":
    main()
