"""Skill-broadcast wrappers for plan-review and plan-analyze (implementation note).

These targets do not shell out to a CLI subcommand because no
``mcp-workbay-handoff plan-review`` / ``plan-analyze`` subcommand exists.
Instead they print structured guidance instructing the operator or
agent to invoke the live ``/<command_id>`` from
``portable_commands.json`` (the non-tombstone row whose ``skill`` equals
the slug), and emit a ``workflow_intent`` event via
``mcp-workbay-handoff event record`` so the intent is replayable from
handoff. When MCP is offline, the intent is spooled to
``.task-state/pending-workflow-events.jsonl`` at repo root and the
receipt reports ``intent_event_id: null`` with
``handoff_projection: "spooled"`` (CLI ran and rejected) or
``"pending"`` (CLI unreachable). Exit 0 on success or spool; exit
non-zero if cwd is not a git repo or the slash-command lookup fail-closes.

Planning review consumes the authoritative freeze and deterministic lint before
intent, then executes one bounded remote round through plan_review_driver.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import re
import sys
import uuid
from pathlib import Path
from typing import Any

import projection_queue

from . import _common

SKILL_BY_COMMAND: dict[str, str] = {
    "plan-review": "planning-review",
    "plan-analyze": "plan-draft",
}

_MANIFEST_RELATIVE = Path("config") / "agent-workflows" / "portable_commands.json"


def _portable_commands_manifest_path() -> Path:
    """Locate ``portable_commands.json`` from either lifecycle twin.

    The payload copy lives at ``<payload>/config/agent-workflows/...``.
    The root twin lives under ``scripts/workbay_lifecycle/`` and must find
    the same file at
    ``<repo>/packages/workbay-system/workbay_system/payload/config/agent-workflows/...``.
    Walk ancestors instead of hardcoding ``parents[N]`` so a byte-identical
    copy works in both layouts. Missing file is reported later as
    ``slash_command_manifest_unreadable``.
    """
    start = Path(__file__).resolve()
    for parent in start.parents:
        direct = parent / _MANIFEST_RELATIVE
        if direct.is_file():
            return direct
        nested = parent / "packages" / "workbay-system" / "workbay_system" / "payload" / _MANIFEST_RELATIVE
        if nested.is_file():
            return nested
    return start.parent / _MANIFEST_RELATIVE


class SlashCommandLookupError(LookupError):
    """Named fail-closed miss when a skill slug has no live slash command."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


def _slash_command_for_skill(skill: str) -> str:
    """Return the live command_id whose ``skill`` equals ``skill``.

    Fail-closed with a distinct named error when the only matches are
    tombstones or when nothing matches. Does not hardcode command ids.
    """
    manifest_path = _portable_commands_manifest_path()
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise SlashCommandLookupError(
            "slash_command_manifest_unreadable",
            f"slash_command_manifest_unreadable: cannot read {manifest_path}: {exc}",
        ) from exc
    if not isinstance(manifest, dict):
        raise SlashCommandLookupError(
            "slash_command_manifest_invalid",
            "slash_command_manifest_invalid: portable_commands.json must be an object",
        )
    commands = manifest.get("commands")
    if not isinstance(commands, list):
        raise SlashCommandLookupError(
            "slash_command_manifest_invalid",
            "slash_command_manifest_invalid: commands must be a list",
        )

    live_ids: list[str] = []
    tombstone_ids: list[str] = []
    for command in commands:
        if not isinstance(command, dict) or command.get("skill") != skill:
            continue
        command_id = command.get("command_id")
        if not isinstance(command_id, str) or not command_id.strip():
            continue
        if command.get("tombstone") is True:
            tombstone_ids.append(command_id)
        else:
            live_ids.append(command_id)

    if len(live_ids) == 1:
        return live_ids[0]
    if live_ids:
        raise SlashCommandLookupError(
            "slash_command_ambiguous",
            f"slash_command_ambiguous: skill {skill!r} matches live command_ids {live_ids}",
        )
    if tombstone_ids:
        raise SlashCommandLookupError(
            "slash_command_tombstone",
            f"slash_command_tombstone: skill {skill!r} resolves only to tombstone command_id(s) {tombstone_ids}",
        )
    raise SlashCommandLookupError(
        "slash_command_not_found",
        f"slash_command_not_found: skill {skill!r} has no live command_id in portable_commands.json",
    )


# A numbered plan doc leads with its zero-padded ordinal (``docs/plans/0081-*.md``).
_NUMBERED_PLAN_RE = re.compile(r"^(\d+)[-_]")
# A task-plan doc leads with the task ref (``internal-*.md``): uppercase
# segments separated by hyphens ending in a numeric suffix.
_TASK_REF_RE = re.compile(r"^([A-Z][A-Z0-9]*(?:-[A-Z0-9]+)*-\d+)")


def _utc_now_iso() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%d%H%M%S")


def _derive_plan_ref(doc: str) -> str:
    """Derive a workflow-intent plan ref from the analyzed doc path.

    ``docs/plans/0081-foo.md`` -> ``plan0081``; a task-plan doc such as
    ``docs/tasks/internal-foo.md`` -> the lowercased task-ref slug
    ``wb-steady-prov-01``; anything unrecognised -> ``planunknown`` (never the
    hardcoded ``plan0009`` literal the ids used to carry regardless of the doc).
    """
    if not doc:
        return "planunknown"
    name = Path(doc).name
    numbered = _NUMBERED_PLAN_RE.match(name)
    if numbered:
        return f"plan{numbered.group(1)}"
    task = _TASK_REF_RE.match(name)
    if task:
        return task.group(1).lower()
    return "planunknown"


def _build_decision_id(skill: str, doc: str) -> str:
    return f"claude_workflow_intent_{_derive_plan_ref(doc)}_{skill}_{_utc_now_iso()}"


def _spool_pending_event(repo_root: Path, payload: dict[str, Any]) -> bool:
    # Route this writer through the SAME hard-limit gate as projection._spool.
    # workflow_intent is the dominant spool writer -- it was ~80% of the 3.9 GiB
    # crash artifact -- so it must share every backpressure guard: the hard byte
    # limit + dead-letter cap it here, and it is now a first-class replay kind
    # (project_events_replay._build_workflow_intent_argv) that drains and dedups
    # like any other event (the spool_append event_id stamp keys exactly-once
    # replay), so a spooled intent is recoverable rather than unbounded.
    #
    # Returns False when ``spool_append`` SHED the event (live spool and
    # dead-letter sink both at the hard byte limit): the intent was dropped, not
    # parked, so the receipt must not claim it is recoverable.
    return projection_queue.spool_append(
        repo_root,
        payload,
        reason="projection_spool_hard_limit",
    )


_CLI_UNREACHABLE_RETURNCODES = frozenset({124, 127})


def _record_intent_event(decision_id: str, skill: str, doc: str, slash_command: str) -> tuple[str | None, str, int]:
    """Return (intent_event_id, projection_status, returncode).

    intent_event_id is None on failure. internal: distinguish ``spooled``
    (CLI ran and rejected) from ``pending`` (CLI unreachable) so the receipt
    surfaces loud failures to the operator instead of burying them under
    transient unreachability. The returncode is returned so the caller can feed
    the retry-storm breaker symmetrically (only genuine unreachability counts).
    """
    rationale = f"invoke /{slash_command} for {doc}"
    try:
        handoff_bin = _common.mcp_handoff_bin()
    except (RuntimeError, OSError, ValueError):
        return None, "pending", 127
    proc = _common.run_subprocess(
        [
            handoff_bin,
            "event",
            "--event-kind",
            "decision",
            "--session",
            decision_id,
            "--decision",
            decision_id,
            "--rationale",
            rationale,
        ]
    )
    if proc.returncode != 0:
        # Mirror projection._classify_returncode: a negative returncode means the
        # child was signal-killed (SIGKILL/OOM -> -9) -- genuine unreachability,
        # not a logical ok:false rejection -- so it must feed the breaker like
        # 124/127, never be misread as a loud per-payload "spooled" rejection.
        unreachable = proc.returncode < 0 or proc.returncode in _CLI_UNREACHABLE_RETURNCODES
        status = "pending" if unreachable else "spooled"
        return None, status, proc.returncode
    # Best-effort id extraction. The CLI emits JSON with the id; fall back
    # to the decision_id itself when the response is unparseable.
    try:
        parsed = json.loads(proc.stdout)
        candidate = (
            parsed.get("data", {}).get("decision_id")
            or parsed.get("data", {}).get("decision", {}).get("id")
            or decision_id
        )
        return str(candidate), "synced", 0
    except json.JSONDecodeError:
        return decision_id, "synced", 0


def _planning_preflight(repo: Path, args: argparse.Namespace) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Consume NWI02's authoritative freeze, then validate its exact delivery bytes.

    A missing producer is an explicit integration dependency, never a local
    substitute freeze or a successful review. Direct skill entry uses this
    same preflight via --preflight-only.
    """
    from plan_anchor_lint import lint_review_subject

    def unavailable(code: str) -> tuple[None, dict[str, Any]]:
        return None, {
            "schema": "workbay/plan-anchor-lint@1",
            "status": "unknown",
            "subject_sha256": None,
            "source_commit": None,
            "source_tree": None,
            "citations": [],
            "errors": [{"code": code, "status": "unknown"}],
        }

    try:
        from plan_review_freeze import freeze_plan_review
    except ImportError:
        return unavailable("plan_review_freeze_unavailable")
    task_ref = args.task_ref
    if not task_ref:
        try:
            view = _common.derive_workspace_summary_view(repo)
            task_ref = view.resolved_task_ref or view.task_ref
        except (OSError, RuntimeError, ValueError):
            return unavailable("task_scope_unavailable")
    if not task_ref:
        return unavailable("task_scope_unavailable")
    try:
        from workbay_orchestrator_mcp.orchestration.plan_review_driver import existing_subject

        # Anchor to the caller, retaining symlinks and '..' for core validation.
        plan_path = Path.cwd() / args.doc
        run_id = args.review_run_id or f"plan-review-{uuid.uuid4().hex}"
        subject = (
            existing_subject(repo, task_ref, run_id, plan_path, args.source_ref) if args.review_run_id else None
        )
        if subject is None:
            subject = freeze_plan_review(
                repo=repo,
                task_ref=task_ref,
                plan_path=plan_path,
                source_ref=args.source_ref,
                review_run_id=run_id,
                session=args.session,
            )
    except Exception as exc:
        # The separately owned producer's public errors remain named. No intent
        # is recoverable from a failed freeze, regardless of its failure mode.
        code = getattr(exc, "code", "plan_review_freeze_failed")
        return unavailable(code if isinstance(code, str) else "plan_review_freeze_failed")
    result = lint_review_subject(subject, repo=repo)
    if not isinstance(subject, dict) or any(error["code"] == "malformed_review_subject" for error in result["errors"]):
        return None, result
    if isinstance(subject, dict) and subject.get("task_ref") != task_ref:
        return unavailable("review_subject_task_mismatch")
    return subject, result


def run(command: str, argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog=f"lifecycle {command}", add_help=True)
    parser.add_argument("--doc", required=True)
    parser.add_argument("--json", dest="emit_json", action="store_true", default=False)
    if command == "plan-review":
        parser.add_argument("--task", "--task-ref", dest="task_ref")
        parser.add_argument("--source-ref", "--base-sha", dest="source_ref", default="HEAD")
        parser.add_argument("--round", type=int, default=1)
        parser.add_argument("--prior-adjudication")
        parser.add_argument("--scope-decision")
        parser.add_argument("--round-justification")
        parser.add_argument("--review-route", default="codex-remote")
        parser.add_argument("--model")
        parser.add_argument("--effort", default="high")
        parser.add_argument("--speed")
        parser.add_argument("--timeout", type=int, default=900)
        parser.add_argument("--review-run-id")
        parser.add_argument("--session", default="lifecycle-plan-review")
        parser.add_argument("--preflight-only", action="store_true")
    args = parser.parse_args(argv)

    if command == "plan-review" and args.model is None and args.review_route == "codex-remote":
        try:
            from workbay_protocol.reasoning_effort import MODEL_ROUTING_DEFAULTS

            model = MODEL_ROUTING_DEFAULTS["plan_review"]
            if not isinstance(model, str) or not model.strip():
                raise ValueError("empty plan-review model default")
        except (ImportError, KeyError, ValueError):
            _common.emit({"ok": False, "command": command, "error": "routing_source_unavailable"})
            return 2
        args.model = model

    skill = SKILL_BY_COMMAND[command]
    try:
        slash_command = _slash_command_for_skill(skill)
    except SlashCommandLookupError as exc:
        sys.stderr.write(f"{exc.code}: {exc}\n")
        _common.emit(
            {
                "ok": False,
                "command": command,
                "delegation_mode": "in_session_skill",
                "delegated_to": f"skill:{skill}",
                "intent_event_id": None,
                "handoff_projection": "error",
                "events": [],
                "error": exc.code,
            }
        )
        return 2

    repo_root = _common.repo_root()
    if repo_root is None:
        receipt = {
            "ok": False,
            "command": command,
            "delegation_mode": "in_session_skill",
            "delegated_to": f"skill:{skill}",
            "intent_event_id": None,
            "handoff_projection": "error",
            "events": [],
            "error": "not_in_git_repo",
        }
        _common.emit(receipt)
        return 2

    review_subject = None
    anchor_lint = None
    if command == "plan-review":
        review_subject, anchor_lint = _planning_preflight(repo_root, args)
        status = anchor_lint["status"]
        if status != "valid" or args.preflight_only:
            _common.emit(
                {
                    "ok": status == "valid",
                    "command": command,
                    "doc": args.doc,
                    "delegation_mode": "in_session_skill",
                    "delegated_to": f"skill:{skill}",
                    "intent_event_id": None,
                    "handoff_projection": "not_attempted",
                    "events": [],
                    "anchor_lint": anchor_lint,
                    "review_subject": review_subject,
                    **({"error": f"plan_anchor_{status}"} if status != "valid" else {}),
                }
            )
            return {"valid": 0, "invalid": 1, "unknown": 2}[status]

    decision_id = (
        f"plan_review_intent_{review_subject['review_run_id']}"
        if review_subject is not None
        else _build_decision_id(skill, args.doc)
    )
    intent_event_id, projection, returncode = _record_intent_event(decision_id, skill, args.doc, slash_command)

    # Feed the retry-storm breaker symmetrically: skill_broadcast is the dominant
    # handoff-CLI caller, so the breaker must observe ITS failures, not just the
    # mutating-command projections. Only genuine unreachability ("pending", rc
    # 124/127 or a signal-kill) trips it; a loud per-payload rejection ("spooled")
    # keeps it closed, and a sync resets it -- mirroring projection.py.
    if projection == "synced":
        projection_queue.record_projection_success(repo_root)
    elif projection == "pending":
        projection_queue.record_projection_failure(repo_root, returncode=returncode)

    if intent_event_id is None:
        spooled = _spool_pending_event(
            repo_root,
            {
                **({"event_id": decision_id} if review_subject is not None else {}),
                "kind": "workflow_intent",
                "command": command,
                "skill": skill,
                "doc": args.doc,
                "decision_id": decision_id,
            },
        )
        if not spooled:
            # Shed: spool + dead-letter sink both full. The intent was dropped,
            # not parked, so report ``dropped`` instead of a false ``spooled``/
            # ``pending`` and surface a loud line for operator action.
            projection = "dropped"
            sys.stderr.write(
                f"workflow_intent for /{slash_command} {args.doc} was SHED (dropped): the "
                "projection spool and dead-letter sink are both at their hard byte "
                "limit, so it could not be durably queued and no replay will "
                "recover it. Quarantine/drain the projection spool. Operator "
                "action required.\n"
            )

    if intent_event_id is not None:
        intent_event = "workflow_intent_recorded"
    elif projection == "dropped":
        intent_event = "workflow_intent_dropped"
    else:
        intent_event = "workflow_intent_spooled"

    receipt = {
        "ok": True,
        "command": command,
        "doc": args.doc,
        "delegation_mode": "in_session_skill",
        "delegated_to": f"skill:{skill}",
        "intent_event_id": intent_event_id,
        "handoff_projection": projection,
        "events": [intent_event],
    }
    if review_subject is not None:
        receipt.update(review_subject=review_subject, anchor_lint=anchor_lint)

    if review_subject is not None:
        from workbay_orchestrator_mcp.orchestration.plan_review_driver import drive

        rc, execution = drive(repo_root, review_subject, anchor_lint, args)
        # Attribute the backend the driver admitted and ran, never a static
        # vendor. [PROV-01]: a refused route has no admitted model_route, so
        # attribution is None -- never echo the operator's requested backend.
        route = execution.get("model_route")
        backend = route.get("backend") if isinstance(route, dict) else None
        receipt.update(
            execution,
            delegation_mode="remote_plan_review",
            delegated_to=backend if isinstance(backend, str) and backend else None,
            skill_command=f"/{slash_command}",
        )
        _common.emit(receipt)
        return rc

    if not args.emit_json:
        sys.stderr.write(
            f"plan-{'review' if skill == 'planning-review' else 'analyze'} "
            f"is a skill-broadcast wrapper. Invoke `/{slash_command} {args.doc}` "
            f"in-session to run the actual review.\n"
        )
        if review_subject is not None:
            sys.stderr.write(
                f"Review only frozen snapshot {review_subject['snapshot_path']} "
                f"(sha256 {review_subject['subject_sha256']}, "
                f"review_run_id {review_subject['review_run_id']}). "
                "Carry this receipt into the skill; revalidate its digest before review.\n"
            )

    _common.emit(receipt)
    return 0
