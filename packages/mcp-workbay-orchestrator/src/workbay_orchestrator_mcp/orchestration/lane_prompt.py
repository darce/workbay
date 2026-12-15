#!/usr/bin/env python3
from __future__ import annotations

import argparse
import importlib
import json
import logging
import os
import re
import sys
import time
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workbay_protocol import resolve_env_alias
from workbay_protocol.canon_path_scope import is_security_or_hook_canon_path

from workbay_orchestrator_mcp._assets import bundled_rules_dir
from workbay_orchestrator_mcp.lanes import _lane_prep_as_turn_metric, get_lane_activity, record_lane_prep_metric
from workbay_orchestrator_mcp.orchestration.adapters.git_control_paths import _is_git_control_path
from workbay_orchestrator_mcp.orchestration.proc_footprint import (
    current_phys_footprint_mb,
    phys_footprint_source,
)

if TYPE_CHECKING:
    from workbay_protocol.canon_pin import CanonPin


def _loaded_handoff_mcp() -> Any:
    """Return ``workbay_handoff_mcp`` only if it is already imported.

    Importing the package root executes ``__init__`` → ``api`` → ``compaction``
    → ``concept_embed_hook``. When the optional embeddings extra is present,
    that hook re-exports types from ``embeddings.store`` at module load, which
    lands ``workbay_handoff_mcp.embeddings`` in ``sys.modules``. Isolated
    ``_build_prompt`` renders must not pay that cost (S1 import-elimination).
    ``main()`` imports the package before calling ``_build_prompt``, so
    production artifact retrieval still works.
    """
    return sys.modules.get("workbay_handoff_mcp")


def get_handoff_state(*args: Any, **kwargs: Any) -> Any:
    from workbay_handoff_mcp import get_handoff_state as _get_handoff_state

    return _get_handoff_state(*args, **kwargs)


_HANDOFF_NOT_LOADED_ERROR = "workbay_handoff_mcp is not loaded"
_ARTIFACT_CONTEXT_UNAVAILABLE = "artifact context: (unavailable: handoff_package_not_loaded)"


def _mcp_get_artifact(*args: Any, **kwargs: Any) -> Any:
    pkg = _loaded_handoff_mcp()
    if pkg is None:
        raise RuntimeError(_HANDOFF_NOT_LOADED_ERROR)
    return pkg.get_artifact(*args, **kwargs)


def _mcp_search_artifacts(*args: Any, **kwargs: Any) -> Any:
    pkg = _loaded_handoff_mcp()
    if pkg is None:
        raise RuntimeError(_HANDOFF_NOT_LOADED_ERROR)
    return pkg.search_artifacts(*args, **kwargs)


def _handoff_package_loaded() -> bool:
    """True iff ``workbay_handoff_mcp`` is already in ``sys.modules``.

    The artifact helpers require the package to be *loaded*, not merely
    installed. ``importlib.util.find_spec`` would be true whenever the
    package is on disk, which does not denote that precondition (NAME-04).
    Evaluated at call time so the guard tracks process lifetime.
    """
    return "workbay_handoff_mcp" in sys.modules


# test-patch surface: tests/test_lane_prompt_artifacts.py monkeypatches this
# name to a bool. Production binds a zero-arg callable so loadedness is
# checked at call time rather than frozen at import.
_ARTIFACT_SEARCH_AVAILABLE = _handoff_package_loaded


def _artifact_search_available() -> bool:
    """Resolve the patchable availability flag at call time."""
    flag = _ARTIFACT_SEARCH_AVAILABLE
    if callable(flag):
        return bool(flag())
    return bool(flag)


HEURISTICS_CANON_REL = "docs/workbay/rules/heuristics-canon.md"
_CANON_PIN_BLOCK = re.compile(r"^```json heuristics-canon-pin[ \t]*\n(.*?)^```[ \t]*$", re.DOTALL | re.MULTILINE)
_CANON_PIN_KEYS = ("repository", "release_tag", "manifest", "manifest_schema")
_CANON_PIN_MAX_LENGTHS = {"repository": 256, "release_tag": 32, "manifest": 160, "manifest_schema": 80}
_CANON_PIN_OPTIONAL_PATTERNS = {"release_commit": r"[0-9a-f]{40}", "manifest_sha256": r"[0-9a-f]{64}"}

logger = logging.getLogger(__name__)

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from _env import extract_pyenv_version
from backend_registry import get_backend_spec
from orchestrator_helpers import _require_dict_payload

_handoff_read_shapes = importlib.import_module(
    f"{__package__}.handoff_read_shapes" if __package__ else "handoff_read_shapes"
)
_lane_semantic_context = importlib.import_module(
    f"{__package__}.lane_semantic_context" if __package__ else "lane_semantic_context"
)
from lane_manifest import get_lane_config
from lane_test_cmd import classify_remote_test_cmd, classify_test_cmd

NO_WORK_MESSAGE = "No actionable lane inbox items."
WAITING_MESSAGE = "Open worker handoff already sent; waiting for orchestrator response."
NO_WORK_EXIT = 3
WAITING_EXIT = 4
MAX_ASSIGNMENT_ITEMS = 12
MAX_BRIEF_ITEMS = 6
MAX_DECISION_ITEMS = 4
MAX_TEST_ITEMS = 4
MAX_GLOBAL_ITEMS = 6
MAX_BRIEF_REQUIRED_ACTIONS = 20
MAX_BRIEF_ARTIFACTS = 20
MAX_BRIEF_BODY_CHARS = 32000
ANSI = {
    "reset": "\033[0m",
    "red": "\033[31m",
    "yellow": "\033[33m",
    "blue": "\033[34m",
    "cyan": "\033[36m",
    "green": "\033[32m",
}


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Render an actionable worker prompt from lane MCP state.")
    parser.add_argument("--orchestrator-root", required=True)
    parser.add_argument("--task-ref", required=True)
    parser.add_argument("--lane-id", required=True)
    parser.add_argument("--worktree-path", required=True)
    parser.add_argument("--backend", help="Effective execution backend selected by the launcher.")
    parser.add_argument(
        "--check",
        action="store_true",
        help="Exit 0 if actionable work exists, 3 if idle, 4 if waiting for orchestrator.",
    )
    parser.add_argument("--summary", action="store_true", help="Print a color-coded one-line-per-item summary.")
    parser.add_argument(
        "--include-lane-history",
        action="store_true",
        help="Include recent lane decisions and verification history for manual prompt inspection or escalated context reads.",
    )
    parser.add_argument(
        "--include-global-context",
        action="store_true",
        help="Include compact task-wide context that is intentionally omitted from the default lane-scoped prompt.",
    )
    return parser.parse_args()


def _as_dicts(rows: Any) -> list[dict[str, Any]]:
    if not isinstance(rows, list):
        return []
    return [row for row in rows if isinstance(row, dict)]


def _line(text: str) -> str:
    return " ".join(text.split())


def _structured_text(text: str) -> str:
    """Preserve newlines and indent; only normalize line endings.

    ``_line`` is shared by assignment, action, blocker, finding, decision, test,
    global-row, CLI summary, artifact-query, and latest-report formatters. Brief
    bodies need a separate path so those callers stay collapsed.
    """
    return str(text).replace("\r\n", "\n").replace("\r", "\n")


def _bound_announced_text(text: str, *, limit: int, noun: str) -> str:
    """Cut ``text`` at ``limit`` and say so; never silently truncate."""
    if len(text) <= limit:
        return text
    omitted = len(text) - limit
    return f"{text[:limit]}\n... truncated {omitted} character(s) from {noun} (limit {limit})."


def _join_brief_detail_parts(header: str, parts: list[str]) -> str:
    """Join brief fields without rewriting the last body line.

    Compact one-line briefs stay on ``' | '``. When any field already contains a
    newline (a structured ``Body:`` block, fenced markdown, a list), join with
    newlines so Actions/Artifacts cannot glue onto a closing fence or list marker.
    """
    present = [part for part in parts if part]
    if not present:
        return header
    joiner = "\n" if any("\n" in part for part in present) else " | "
    return f"{header}: {joiner.join(present)}"


def _bullet_lines(items: list[str]) -> list[str]:
    return [f"- {item}" for item in items]


def _bounded_items(items: list[str], *, limit: int) -> list[str]:
    if len(items) <= limit:
        return items
    hidden = len(items) - limit
    return [*items[:limit], f"... {hidden} additional item(s) omitted to keep the worker prompt focused."]


class PromptFormatter:
    """Formats individual activity records into compact prompt strings.

    All methods are pure static formatters that convert a record dict into a
    single descriptive line suitable for inclusion in a worker prompt.
    Grouping them into a class makes it easy to discover all formatters in one
    place and to subclass or override individual formatters in test harnesses.
    """

    @staticmethod
    def message(message: dict[str, Any]) -> str:
        subject = str(message.get("subject") or "lane message").strip()
        body = _line(str(message.get("message") or ""))
        return f"[#{message.get('id')}] {subject}: {body}"

    @staticmethod
    def brief_message(message: dict[str, Any]) -> str:
        payload = message.get("payload")
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except (ValueError, TypeError):
                payload = None
        if not isinstance(payload, dict):
            return PromptFormatter.message(message)
        source_lane = str(payload.get("source_lane") or "").strip()
        raw_summary = str(payload.get("summary") or "").strip()
        summary = _line(raw_summary) if raw_summary else ""
        body = _bound_announced_text(
            _structured_text(str(message.get("message") or "")),
            limit=MAX_BRIEF_BODY_CHARS,
            noun="brief body",
        )
        reason = str(payload.get("reason") or "").strip()
        required_actions = [str(item).strip() for item in payload.get("required_actions", []) if str(item).strip()]
        artifacts = [str(item).strip() for item in payload.get("artifacts", []) if str(item).strip()]
        parts = [f"[#{message.get('id')}]"]
        if reason:
            parts.append(f"brief:{reason}")
        if source_lane:
            parts.append(f"from {source_lane}")
        text = " ".join(parts).strip()
        detail_parts: list[str] = []
        if summary:
            detail_parts.append(summary)
            if body.strip():
                detail_parts.append(f"Body:\n{body}")
        elif body.strip():
            # Fallback arm: empty summary still renders the body, structure intact.
            detail_parts.append(body)
        if required_actions:
            detail_parts.append(
                "Actions: " + "; ".join(_bounded_items(required_actions, limit=MAX_BRIEF_REQUIRED_ACTIONS))
            )
        if artifacts:
            detail_parts.append("Artifacts: " + ", ".join(_bounded_items(artifacts, limit=MAX_BRIEF_ARTIFACTS)))
        return _join_brief_detail_parts(text, detail_parts)

    @staticmethod
    def action(action: dict[str, Any]) -> str:
        priority = action.get("priority")
        priority_label = f" [P{priority}]" if isinstance(priority, int) else ""
        return f"[#{action.get('id')}{priority_label}] {_line(str(action.get('action') or ''))}"

    @staticmethod
    def blocker(blocker: dict[str, Any]) -> str:
        return f"[#{blocker.get('id')}] {_line(str(blocker.get('description') or ''))}"

    @staticmethod
    def finding(finding: dict[str, Any]) -> str:
        location = str(finding.get("file_path") or "")
        line_start = finding.get("line_start")
        if isinstance(line_start, int):
            location = f"{location}:{line_start}"
        severity = str(finding.get("severity") or "unknown")
        description = _line(str(finding.get("description") or ""))
        return f"[{finding.get('finding_id')}] [{severity}] {location} - {description}"

    @staticmethod
    def decision(decision: dict[str, Any]) -> str:
        return f"[#{decision.get('id')}] {_line(str(decision.get('decision') or ''))}"

    @staticmethod
    def test(test: dict[str, Any]) -> str:
        passed = test.get("passed")
        status = "pass" if passed else "fail"
        command = _line(str(test.get("command") or test.get("test_command") or "verification command"))
        return f"[#{test.get('id')}] [{status}] {command}"

    @staticmethod
    def global_row(kind: str, row: dict[str, Any]) -> str:
        if kind == "action":
            return f"[action #{row.get('id')}] {_line(str(row.get('action') or ''))}"
        if kind == "blocker":
            return f"[blocker #{row.get('id')}] {_line(str(row.get('description') or ''))}"
        if kind == "finding":
            severity = str(row.get("severity") or "unknown")
            return f"[finding {severity}] {_line(str(row.get('description') or ''))}"
        if kind == "decision":
            return f"[decision #{row.get('id')}] {_line(str(row.get('decision') or ''))}"
        if kind == "test":
            return PromptFormatter.test(row)
        return _line(str(row))


def _format_message(message: dict[str, Any]) -> str:
    return PromptFormatter.message(message)


def _format_brief_message(message: dict[str, Any]) -> str:
    return PromptFormatter.brief_message(message)


def _format_action(action: dict[str, Any]) -> str:
    return PromptFormatter.action(action)


def _format_blocker(blocker: dict[str, Any]) -> str:
    return PromptFormatter.blocker(blocker)


def _format_finding(finding: dict[str, Any]) -> str:
    return PromptFormatter.finding(finding)


def _format_decision(decision: dict[str, Any]) -> str:
    return PromptFormatter.decision(decision)


def _format_test(test: dict[str, Any]) -> str:
    return PromptFormatter.test(test)


def _format_global_row(kind: str, row: dict[str, Any]) -> str:
    return PromptFormatter.global_row(kind, row)


def _summary_color(kind: str, *, severity: str = "", priority: int | None = None) -> str:
    if kind == "blocker":
        return ANSI["red"]
    if kind == "action":
        if priority == 1:
            return ANSI["red"]
        return ANSI["yellow"]
    if kind == "finding":
        if severity == "high":
            return ANSI["red"]
        if severity == "medium":
            return ANSI["yellow"]
        return ANSI["blue"]
    if kind == "message":
        return ANSI["cyan"]
    return ANSI["green"]


def _build_summary_lines(activity: dict[str, Any]) -> list[str]:
    state = _actionable_state(activity)
    if state["awaiting_orchestrator"]:
        return [f"{ANSI['yellow']}[WAITING]{ANSI['reset']} {WAITING_MESSAGE}"]
    if not state["actionable"]:
        return [f"{ANSI['green']}[IDLE]{ANSI['reset']} {NO_WORK_MESSAGE}"]

    messages = state["messages"]
    actions = state["actions"]
    blockers = state["blockers"]
    findings = state["findings"]

    lines: list[str] = []
    for blocker in blockers:
        color = _summary_color("blocker")
        lines.append(f"{color}[BLOCKER]{ANSI['reset']} {_line(str(blocker.get('description') or ''))}")
    for action in actions:
        priority = action.get("priority")
        color = _summary_color("action", priority=priority if isinstance(priority, int) else None)
        label = f"[ACTION P{priority}]" if isinstance(priority, int) else "[ACTION]"
        lines.append(f"{color}{label}{ANSI['reset']} {_line(str(action.get('action') or ''))}")
    for finding in findings:
        severity = str(finding.get("severity") or "unknown")
        color = _summary_color("finding", severity=severity)
        location = str(finding.get("file_path") or "").strip()
        if isinstance(finding.get("line_start"), int):
            location = f"{location}:{finding['line_start']}"
        suffix = f" ({location})" if location else ""
        lines.append(
            f"{color}[REVIEW {severity.upper()}]{ANSI['reset']} {_line(str(finding.get('description') or ''))}{suffix}"
        )
    for message in messages:
        color = _summary_color("message")
        subject = _line(str(message.get("subject") or "lane message"))
        body = _line(str(message.get("message") or ""))
        compact = f"{subject}: {body}" if body else subject
        lines.append(f"{color}[MESSAGE]{ANSI['reset']} {compact}")
    return lines


def _timestamp_text(row: dict[str, Any]) -> str:
    for key in ("updated_at", "created_at"):
        value = row.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def _latest_timestamp(rows: list[dict[str, Any]]) -> str:
    values = [_timestamp_text(row) for row in rows]
    values = [value for value in values if value]
    return max(values) if values else ""


def _actionable_state(activity: dict[str, Any]) -> dict[str, Any]:
    # Compare against the protocol string values from workbay_handoff_mcp.enums
    # (LaneMessageDirection, MessageStatus, ActionStatus, BlockerStatus,
    # FindingStatus). Do not import that package here: the package root pulls
    # embeddings.store whenever the embeddings extra is installed, and this
    # helper runs on every isolated _build_prompt render (S1 import-elimination).
    messages = [
        message
        for message in _as_dicts(activity.get("messages"))
        if message.get("direction") == "orchestrator_to_worker" and message.get("status") == "open"
    ]
    actions = sorted(
        [action for action in _as_dicts(activity.get("actions")) if action.get("status") == "pending"],
        key=lambda action: action.get("priority", 99),
    )
    blockers = [blocker for blocker in _as_dicts(activity.get("blockers")) if blocker.get("status") == "open"]
    findings = [finding for finding in _as_dicts(activity.get("findings")) if finding.get("status") == "open"]
    worker_messages = [
        message
        for message in _as_dicts(activity.get("messages"))
        if message.get("direction") == "worker_to_orchestrator" and message.get("status") == "open"
    ]

    actionable_rows: list[dict[str, Any]] = [*messages, *actions, *blockers, *findings]
    actionable = bool(actionable_rows)
    latest_worker_ts = _latest_timestamp(worker_messages)
    latest_action_ts = _latest_timestamp(actionable_rows)
    awaiting_orchestrator = bool(
        actionable and latest_worker_ts and latest_action_ts and latest_worker_ts >= latest_action_ts
    )
    return {
        "messages": messages,
        "actions": actions,
        "blockers": blockers,
        "findings": findings,
        "worker_messages": worker_messages,
        "actionable": actionable and not awaiting_orchestrator,
        "awaiting_orchestrator": awaiting_orchestrator,
    }


_OWN_BRIEF_SOURCES = frozenset({"", "orchestrator", "coordinator", "self"})
_OWN_BRIEF_REASONS = frozenset({"", "dispatch", "assignment", "re-dispatch", "redispatch", "retry"})


def _parse_message_payload(raw_payload: Any) -> dict[str, Any]:
    if isinstance(raw_payload, dict):
        return raw_payload
    if isinstance(raw_payload, str):
        try:
            parsed = json.loads(raw_payload)
        except (ValueError, TypeError):
            return {}
        if isinstance(parsed, dict):
            return parsed
    return {}


def _is_brief_message(message: dict[str, Any]) -> bool:
    subject = str(message.get("subject") or "").strip().lower()
    return subject.startswith("brief:")


def _is_dependency_brief(message: dict[str, Any], *, lane_id: str | None = None) -> bool:
    """Return True iff *message* is a dependency brief rather than the lane's own brief."""
    subject = str(message.get("subject") or "").strip().lower()
    if not subject.startswith("brief:"):
        return False
    payload = _parse_message_payload(message.get("payload"))
    if str(payload.get("origin") or "").strip().lower() == "self":
        return False
    source_lane = str(payload.get("source_lane") or "").strip().lower()
    raw_reason = payload.get("reason")
    reason = str(raw_reason).strip().lower() if raw_reason is not None else ""
    if not reason:
        reason = subject[len("brief:") :].strip()
    normalized_lane_id = (lane_id or "").strip().lower()
    is_own_source = source_lane in _OWN_BRIEF_SOURCES or (
        bool(normalized_lane_id) and source_lane == normalized_lane_id
    )
    if is_own_source and reason in _OWN_BRIEF_REASONS:
        return False
    return True


def _brief_messages(messages: list[dict[str, Any]], *, lane_id: str | None = None) -> list[dict[str, Any]]:
    return [message for message in messages if _is_dependency_brief(message, lane_id=lane_id)]


def _non_brief_messages(messages: list[dict[str, Any]], *, lane_id: str | None = None) -> list[dict[str, Any]]:
    return [message for message in messages if not _is_dependency_brief(message, lane_id=lane_id)]


def _load_prompt_lane_config(task_ref: str, lane_id: str, *, orchestrator_root: Path) -> dict[str, Any]:
    try:
        return get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root)) or {}
    except FileNotFoundError:
        # A lane without a manifest can still use the lane row's test_cmd.
        return {}


def _resolve_capability_repository_root(worktree_path: str, orchestrator_root: Path | None) -> Path | None:
    """Prefer an existing lane checkout even when it lacks a capability table."""
    if worktree_path:
        worktree_root = Path(worktree_path)
        if worktree_root.is_dir():
            return worktree_root
    if orchestrator_root is not None and orchestrator_root.is_dir():
        return orchestrator_root
    return None


def _runtime_guidance(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    worktree_path: str,
    lane_row: dict[str, Any] | None = None,
    backend: str | None = None,
    lane_config: dict[str, Any] | None = None,
) -> list[str]:
    if lane_config is None:
        lane_config = _load_prompt_lane_config(task_ref, lane_id, orchestrator_root=orchestrator_root)
    manifest_test_commands = [str(item).strip() for item in lane_config.get("test_commands", []) if str(item).strip()]
    test_commands = list(manifest_test_commands)
    unvalidated_row_commands: list[tuple[str, str]] = []
    if not test_commands and isinstance(lane_row, dict):
        _lane_test_state, lane_test_cmd = classify_test_cmd(lane_row.get("test_cmd"))
        if lane_test_cmd:
            # Classify against the lane checkout, falling back to the
            # orchestrator checkout only when the lane directory is absent.
            # This guides the worker. offload_pass enforces admission
            # independently against the dispatch repository before launch.
            admission, reason = classify_remote_test_cmd(
                lane_test_cmd,
                repository_root=_resolve_capability_repository_root(worktree_path, orchestrator_root),
            )
            if admission == "ok":
                test_commands.append(lane_test_cmd)
            else:
                unvalidated_row_commands.append((lane_test_cmd, reason))
    app_root = str(lane_config.get("app_root") or "").strip()
    non_goals = [str(item).strip() for item in lane_config.get("non_goals", []) if str(item).strip()]
    owned_paths = [str(item).strip() for item in lane_config.get("owned_paths", []) if str(item).strip()]
    capability_tags = [str(item).strip() for item in lane_config.get("capability_tags", []) if str(item).strip()]
    preflight_commands = [str(item).strip() for item in lane_config.get("preflight_commands", []) if str(item).strip()]
    # PYENV_VERSION in a manifest command is a requirement of that command,
    # not evidence that every execution backend provisioned the named pyenv.
    # Interpreter selection must therefore always happen in the worker shell.
    pyenv_version = extract_pyenv_version(manifest_test_commands)

    provisions_lane_venv = False
    if backend:
        try:
            provisions_lane_venv = get_backend_spec(backend).capabilities.provisions_lane_venv
        except RuntimeError:
            # Unknown backends must not inherit a provisioning promise. Treating
            # an absent venv as sanctioned avoids falsely halting a local turn.
            provisions_lane_venv = False

    lines: list[str] = [
        "",
        "Lane interpreter:",
        "- From any directory inside the lane, resolve the lane root with `lane_root=\"$(git rev-parse --show-toplevel)\" || { echo 'cannot resolve lane root' >&2; exit 1; }`. Do not derive an interpreter path from an empty lane root.",
    ]
    if provisions_lane_venv:
        lines.extend(
            [
                '- In the same shell invocation where it is used, resolve the lane interpreter with `resolved_python="$lane_root/.venv/bin/python"`.',
                '- Repeat that resolution after every working-directory or shell-session change. The harness provisions this lane-root `.venv`; `if [ ! -x "$resolved_python" ]; then` stop and report `needs_guidance`.',
                "- The managed `.venv` is intentionally a symlink whose target outside the lane worktree is permitted. Do not use a virtualenv from an unrelated checkout.",
                "- Do NOT run bare `python3 -m pytest` as a fallback; backend PATH entries do not guarantee another Python launcher or `uv`.",
                '- Before trusting any test result, and again after the last edit, run `<resolved-python> -c "import <lane_module> as module; print(module.__file__)"` for the package this lane owns.',
            ]
        )
    else:
        lines.extend(
            [
                "- Repeat lane-root resolution after every working-directory or shell-session change. If the lane-root `.venv` is absent, this backend sanctions that state: use the backend-provided interpreter and do not report `needs_guidance` for absence alone.",
                "- Run each declared verification command without substituting bare `python3`; when it invokes Python, use that same backend-provided interpreter for the import-origin check.",
                '- Before trusting any test result, and again after the last edit, run `<backend-provided-interpreter> -c "import <lane_module> as module; print(module.__file__)"` for the package this lane owns.',
            ]
        )
    lines.extend(
        [
            "- If that import resolves outside the lane worktree, stop and report `needs_guidance`; do not treat the test result as passing.",
        ]
    )

    lines.extend(
        [
            "",
            "Import-origin control (Python package lanes only):",
            "- When lane verification exercises an importable Python project package, identify its module from the lane-owned `pyproject.toml` or setup configuration. Do not probe an unrelated package merely because it is importable in the ambient environment.",
            '- Before trusting any test result, and again after the last edit, run the selected interpreter with `-c "import <lane_module> as module; print(module.__file__)"`.',
            "- If the lane owns no importable Python package (for example, a package-less or `MODE=here` lane), skip this import-origin control; an unavailable unrelated import is not a reason to stall.",
            "- When the lane does own that package, if its import resolves outside the lane worktree, stop and report `needs_guidance`; do not treat the test result as passing.",
        ]
    )

    if app_root:
        lines.extend(
            [
                "",
                "Working directory:",
                f"- The lane manifest declares `{app_root}/` as the primary application directory. Run its test and build commands from there.",
                f'- From anywhere in the lane, enter it with `lane_root="$(git rev-parse --show-toplevel)" || {{ echo "cannot resolve lane root" >&2; exit 1; }}; cd "$lane_root/{app_root}"` before running lane verification commands.',
            ]
        )

    if owned_paths:
        lines.extend(["", "Owned paths (only edit files within these):"])
        lines.extend(_bullet_lines([f"`{path}`" for path in owned_paths]))

    if non_goals:
        lines.extend(["", "Constraints:"])
        lines.extend(_bullet_lines(non_goals))

    if test_commands:
        lines.extend(["", "Verification commands for this lane:"])
        lines.extend(_bullet_lines([f"`{command}`" for command in test_commands]))

    # Row-owned test_cmd is verification text only after classify_remote_test_cmd
    # admits it. Held-but-refused row text is labeled unvalidated so a no-op or
    # unsafe command is never presented as the command that verifies the work.
    # A manifest-owned pyenv pin augments the execution-time resolver without
    # replacing its lane-venv arm.
    if unvalidated_row_commands:
        lines.extend(["", "Row test_cmd (unvalidated; NOT a verification command):"])
        lines.extend(_bullet_lines([f"`{command}` — {reason}" for command, reason in unvalidated_row_commands]))
        lines.append("- Do not treat this as a verification command.")
    if pyenv_version:
        app_dir_command = (
            f'lane_root="$(git rev-parse --show-toplevel)" || {{ echo "cannot resolve lane root" >&2; exit 1; }}; cd "$lane_root/{app_root}"'
            if app_root
            else 'lane_root="$(git rev-parse --show-toplevel)" || { echo "cannot resolve lane root" >&2; exit 1; }; cd "$lane_root"'
        )
        lines.extend(
            [
                "",
                "Backend runtime notes:",
                f"- The manifest command requires `PYENV_VERSION={pyenv_version}`; this command text does not prove that the named pyenv is installed or exported by the execution backend.",
                f"- Prefer the executable lane interpreter selected above. Only when the lane `.venv` is unavailable, you may use the `{pyenv_version}` interpreter if `PYENV_VERSION={pyenv_version} pyenv which python` resolves to an executable path; otherwise keep the resolver's `python3` fallback.",
                "- Preserve the manifest's `PYENV_VERSION` assignment and arguments while invoking the selected interpreter. A missing named pyenv alone is not a reason to report `needs_guidance`.",
                f"- Enter the manifest application directory with `{app_dir_command}` first so imports resolve correctly.",
                "- For lane-owned temporary files, use the lane's `.task-state/tmp/` area rather than assuming the launcher exports `TMPDIR`.",
                "- Local reset/bootstrap work depends on backend resources outside the worker sandbox. If PostgreSQL or other local services are unavailable, report `needs_guidance` instead of treating that as a code defect.",
            ]
        )
    if capability_tags or preflight_commands:
        labels = ", ".join(f"`{tag}`" for tag in capability_tags) if capability_tags else "configured lane requirements"
        lines.extend(
            [
                "",
                "Lane capability gate:",
                f"- `make lane-run` and the worker daemon run a preflight before any subagent turn for {labels}.",
                "- If the preflight fails, the lane auto-handoffs `needs_guidance` instead of spending tokens on a backend run that cannot succeed.",
            ]
        )
    return lines


def _render_section(title: str, items: list[str]) -> list[str]:
    if not items:
        return []
    return ["", f"{title}:", *_bullet_lines(items)]


def _worker_cycle_marker(orchestrator_root: Path, lane_id: str) -> int | None:
    state_dir = orchestrator_root / ".task-state"
    path = state_dir / f"worker-{lane_id}.status.json"
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(errors="replace"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    cycle = payload.get("cycle")
    return cycle if isinstance(cycle, int) else None


def _parse_canon_pin(text: str) -> tuple[dict[str, str] | None, str]:
    """Return ``(pin, "")`` or ``(None, cause)`` for the pointer's one pin block."""
    blocks = _CANON_PIN_BLOCK.findall(text)
    if not blocks:
        return None, "pin_block_missing"
    if len(blocks) > 1:
        return None, "pin_block_invalid"
    try:
        pin = json.loads(blocks[0])
    except json.JSONDecodeError:
        return None, "pin_block_invalid"
    if (
        not isinstance(pin, dict)
        or not set(_CANON_PIN_KEYS).issubset(pin)
        or not set(pin).issubset(set(_CANON_PIN_KEYS) | set(_CANON_PIN_OPTIONAL_PATTERNS))
    ):
        return None, "pin_block_invalid"
    for key, max_length in _CANON_PIN_MAX_LENGTHS.items():
        value = pin.get(key)
        if not isinstance(value, str) or not value.strip() or len(value) > max_length or not value.isprintable():
            return None, "pin_block_invalid"
    if re.fullmatch(r"v\d+\.\d+\.\d+", pin["release_tag"]) is None:
        return None, "pin_block_invalid"
    for key, pattern in _CANON_PIN_OPTIONAL_PATTERNS.items():
        if key in pin:
            value = pin[key]
            if not isinstance(value, str) or not value.isprintable() or re.fullmatch(pattern, value) is None:
                return None, "pin_block_invalid"
    return pin, ""


def _read_canon_pointer(path: Path) -> tuple[dict[str, str] | None, str]:
    try:
        if not path.is_file():
            return None, "pointer_missing"
        text = path.read_text(encoding="utf-8", errors="replace")
    except (FileNotFoundError, IsADirectoryError):
        return None, "pointer_missing"
    except OSError as exc:
        logger.warning("unable to read heuristics canon pointer %s: %s", path, exc, exc_info=True)
        return None, "pointer_unreadable"
    return _parse_canon_pin(text)


def _canon_unavailable(cause: str) -> list[str]:
    logger.warning("heuristics canon: UNAVAILABLE (%s)", cause)
    return [f"heuristics canon: UNAVAILABLE ({cause})"]


def _declared_canon_paths(*sources: dict[str, Any]) -> list[str]:
    paths = []
    for source in sources:
        for key in ("owned_paths", "target_paths"):
            values = source.get(key)
            if isinstance(values, (list, tuple)):
                paths.extend(path.strip() for path in values if isinstance(path, str) and path.strip())
    return paths


# Decision #51072: path-matched Canon rules ride only on high-stakes passes.
# Routine implementation briefs carry ROUTINE_CANON_POINTER instead of the ambient
# block; review-class lanes, and lanes whose declared paths touch a security,
# hook, git-control, or custody path, keep the exact rules.
# ``include_canon_rules=True`` opts any pass in.
#
# Lane kinds whose briefs always carry the exact rules. Persisted lane rows are
# limited to ``implement``/``review`` by the handoff schema CHECK, but
# ``_build_prompt`` is also called directly with caller-supplied kinds and lane
# config, so the other review-class spellings are accepted defensively.
HIGH_STAKES_LANE_KINDS = frozenset({"review", "gate", "audit", "plan", "planning_review", "security"})
# Custody and control-path module stems (TLA-backed state machines). Security
# and hook words are not listed here: they come from
# ``workbay_protocol.canon_path_scope``, the vocabulary the Canon rule selector
# uses, and git control paths come from ``_is_git_control_path`` [ARCH-13].
CANON_CONTROL_PATH_MARKERS = (
    "custody",
    "review_cycle_",
    "control_path",
    "a2a_egress",
    "state_layout",
    "offload_pass",
    "offload_receipt",
    "remote_job",
    "warm_sandbox",
    "workbay_vm_reclaim",
)
ROUTINE_CANON_POINTER = "Run workbay canon lint on changed files"


def _canon_rules_in_scope(*, lane_kind: str, declared_paths: Sequence[str]) -> bool:
    """Return True when a pass is high-stakes enough to carry path-matched Canon rules.

    A declared path is high-stakes when it carries a whole-word term that the
    Canon selector maps to a security or hook rule, when it is a git control
    path the remote-exec quarantine guards, or when it names a custody or
    control-path module.
    """
    if str(lane_kind).strip().lower() in HIGH_STAKES_LANE_KINDS:
        return True
    for path in declared_paths:
        normalized = path.replace("\\", "/")
        if is_security_or_hook_canon_path(normalized) or _is_git_control_path(normalized):
            return True
        folded = normalized.lower()
        if any(marker in folded for marker in CANON_CONTROL_PATH_MARKERS):
            return True
    return False


def _path_matched_canon_lines(paths: Sequence[str], pin: CanonPin) -> list[str]:
    if _loaded_handoff_mcp() is None:
        return ["UNAVAILABLE (handoff_package_not_loaded)"]
    try:
        from workbay_handoff_mcp.canon_telemetry import (
            CanonPathRule,
            select_relevant_canon_rules_for_paths,
        )
    except ImportError:
        return ["UNAVAILABLE (canon_selector_import_failed)"]

    rules: list[CanonPathRule] = select_relevant_canon_rules_for_paths(paths, canon_pin=pin)
    if not rules:
        return []
    return [
        f"Canon v{pin.version} (manifest SHA-256 {pin.manifest_sha256[:12]})",
        *(f"[{rule.rule_id}] {rule.title} ({rule.source_locator}) `{rule.row_locator}`" for rule in rules),
    ]


def _engineering_guidance_lines(
    worktree_path: str, *, paths: Sequence[str] = (), include_canon_rules: bool = True
) -> list[str]:
    """Render the active release or verification instructions for the shipped pin.

    ``include_canon_rules=False`` renders only ``ROUTINE_CANON_POINTER`` and resolves no pin.
    """
    if not include_canon_rules:
        return [ROUTINE_CANON_POINTER]
    try:
        from workbay_protocol.canon_pin import (
            CANON_MANIFEST_FILENAME,
            CANON_MANIFEST_SCHEMA,
            CANON_ROOT_ENV,
            PUBLISHED_CANON_LINK,
            CanonPinError,
            resolve_canon_pin,
        )
    except ImportError:
        return _canon_unavailable("canon_pin_import_failed")
    try:
        live = resolve_canon_pin()
    except CanonPinError as exc:
        if exc.code != "canon_root_unavailable" or exc.reason != "link_missing":
            return _canon_unavailable(exc.code)
        live = None

    worktree_pointer = Path(worktree_path).expanduser() / HEURISTICS_CANON_REL
    bundled_pointer = bundled_rules_dir() / worktree_pointer.name
    pointer, pointer_cause = _read_canon_pointer(worktree_pointer)
    fallback, fallback_cause = _read_canon_pointer(bundled_pointer)
    if pointer_cause == "pointer_missing":
        pointer, pointer_cause = fallback, fallback_cause

    if live is None:
        if fallback is None or not {"release_commit", "manifest_sha256"}.issubset(fallback):
            return _canon_unavailable(pointer_cause or "canon_root_unavailable")
        provenance = _canon_unavailable("canon_root_unavailable")
        provenance.append(
            f"shipped fallback: {fallback['repository']} @ {fallback['release_tag']}. "
            f"Verify tag commit {fallback['release_commit']} and {fallback['manifest']} "
            f"(sha256 {fallback['manifest_sha256']}, {fallback['manifest_schema']}) and indexed file digests before use."
        )
        source = f"shipped {bundled_pointer.name}"
    else:
        live_tag = f"v{live.version}"
        if fallback and (
            fallback["release_tag"] != live_tag
            or fallback.get("manifest_sha256", live.manifest_sha256) != live.manifest_sha256
        ):
            logger.warning(
                "heuristics canon: shipped fallback %s (manifest sha256 %s) differs from "
                "the active release %s (manifest sha256 %s)",
                fallback["release_tag"],
                fallback.get("manifest_sha256", "unrecorded"),
                live_tag,
                live.manifest_sha256,
            )
        if pointer and pointer != fallback and pointer["release_tag"] != live_tag:
            logger.warning(
                "heuristics canon: pointer metadata lists %s while the active release is %s",
                pointer["release_tag"],
                live_tag,
            )
        metadata = pointer or fallback
        repository = f"{metadata['repository']} @ " if metadata else ""
        provenance = [
            f"heuristics canon: pinned {repository}{live_tag}; verify file digests "
            f"against {CANON_MANIFEST_FILENAME} (sha256 {live.manifest_sha256[:12]}, {CANON_MANIFEST_SCHEMA})."
        ]
        source = CANON_ROOT_ENV if CANON_ROOT_ENV in os.environ else f"~/{PUBLISHED_CANON_LINK}"

    lines = [
        *provenance,
        "apply: keep only rows whose trigger fires; apply the Verification of every card "
        "listing a kept ID; cite [FAM-NN] **Name** (Source) beside the decision; "
        "B blocks, S needs a named exemption, J escalates; stop when every applicable "
        "B and S rule is satisfied, exempted or escalated.",
        f"pointer: {source}",
        "access: without readable canon rows/cards, report unavailable; do not guess.",
    ]
    if live is not None and paths:
        try:
            path_rules = _path_matched_canon_lines(paths, live)
        except CanonPinError as exc:
            logger.warning("path-matched canon rules unavailable (%s): %s", exc.code, exc)
            path_rules = [f"UNAVAILABLE ({exc.code})"]
        lines.extend(_render_section("Relevant Canon Rules (Path-Matched)", path_rules))
    return lines


# Stage-2 ("injected") Canon usage telemetry. Strict best effort: the write
# runs after the prompt text is final, never edits it, and is bounded by a
# short lock budget ([OBS-24]).
CANON_INJECTION_LOCK_TIMEOUT_S = 0.1
_INJECTED_CANON_CITATION = re.compile(r"\[([A-Z][A-Z0-9]*-[0-9]{2,})\]")


def injected_canon_rule_ids(text: str, *, exclude: str = "") -> list[str]:
    """Sorted, deduplicated ``[FAM-NN]`` rule IDs cited in ``text``.

    A citation that occurs in ``exclude`` (for example a reviewed diff) as
    often as in ``text`` did not come from the prompt builder and is dropped.
    """
    counts = Counter(_INJECTED_CANON_CITATION.findall(text))
    if exclude:
        counts.subtract(_INJECTED_CANON_CITATION.findall(exclude))
    return sorted(rule_id for rule_id, count in counts.items() if count > 0)


def _canon_injection_db_path(orchestrator_root: Path | None) -> Path | None:
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError, get_runtime_config

    try:
        return Path(get_runtime_config().db_path).expanduser()
    except RuntimeNotConfiguredError:
        if orchestrator_root is None:
            return None
    from workbay_handoff_mcp.config import RuntimeConfig

    return Path(RuntimeConfig.for_repo(orchestrator_root).db_path).expanduser()


def record_injected_canon_rules(
    prompt: str,
    *,
    surface: str,
    task_ref: str | None,
    lane_id: str | None,
    orchestrator_root: Path | None = None,
    exclude_text: str = "",
) -> str:
    """Record one Stage-2 ``injected`` row for the Canon rules ``prompt`` carries.

    Returns ``"recorded"``, ``"skipped"`` or ``"degraded"``. Skips when the
    prompt cites no active-release rule, the handoff runtime is unresolved, or
    no handoff database exists (it is never created here). Every other failure,
    including a read-only or locked database and a forbidden-DB refusal raised
    before any open, is logged and swallowed: telemetry never fails or alters
    prompt construction ([OBS-24][SECD-05]).
    """
    try:
        cited = injected_canon_rule_ids(prompt, exclude=exclude_text)
        if not cited:
            return "skipped"
        db_path = _canon_injection_db_path(orchestrator_root)
        if db_path is None or not db_path.is_file():
            return "skipped"
        from workbay_handoff_mcp.canon_telemetry import load_canon_rule_ids, record_canon_rule_event
        from workbay_handoff_mcp.shared_schema import (
            _assert_schema_version_compatible,
            _refuse_forbidden_handoff_db_write,
            connect_handoff_db,
        )
        from workbay_protocol.canon_pin import resolve_canon_pin

        pin = resolve_canon_pin()
        rule_ids = sorted(set(cited) & load_canon_rule_ids(pin))
        if not rule_ids:
            return "skipped"
        _refuse_forbidden_handoff_db_write(db_path, via="record_injected_canon_rules")
        deadline = time.monotonic() + CANON_INJECTION_LOCK_TIMEOUT_S
        with closing(connect_handoff_db(db_path, existing_only=True, deadline=deadline)) as conn:
            remaining_ms = max(1, int((deadline - time.monotonic()) * 1000))
            conn.execute(f"PRAGMA busy_timeout={remaining_ms}")
            conn.execute("BEGIN IMMEDIATE")
            try:
                _assert_schema_version_compatible(conn)
                record_canon_rule_event(
                    conn,
                    stage="injected",
                    surface=surface,
                    canon_version=pin.version,
                    manifest_sha256=pin.manifest_sha256,
                    rule_ids=rule_ids,
                    task_ref=task_ref or None,
                    lane_id=lane_id or None,
                    payload_bytes=len(prompt.encode("utf-8")),
                )
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
    except Exception as exc:  # noqa: BLE001 - telemetry must never fail or alter the prompt
        logger.warning("canon injected telemetry skipped (%s): %s", surface, exc)
        return "degraded"
    return "recorded"


THREAT_MODEL_SECTION_HEADER = "--- THREAT MODEL ---"
_DISPATCH_MODULE = "workbay_orchestrator_mcp.orchestration.review_cycle_dispatch"


def _expand_declared_paths_at_base(
    repo: Path, integration_tip_sha: str, declared_paths: Iterable[str]
) -> tuple[str, ...]:
    """Expand declared owned/target globs against the integration tip's tracked files.

    Canon v0.31.1 [ARCH-13] Architecture hoisting: delegates to the one dispatch helper.
    """
    dispatch = importlib.import_module(_DISPATCH_MODULE)
    return dispatch.expand_paths_at_base(repo, integration_tip_sha, declared_paths)


def _pinned_scope(base: Mapping[str, Any], pin: Mapping[str, Any]) -> Any:
    """The scope for exactly the pinned surface IDs of the re-read pinned registry."""
    from workbay_protocol.threat_model import ResolvedSurfaceScope, _merge_scopes

    if base["registry_path"] != pin.get("registry_path") or base["registry_sha256"] != pin.get("registry_sha256"):
        raise ValueError("threat_model_pin_mismatch")
    wanted = pin.get("matched_surface_ids")
    if not isinstance(wanted, list) or not all(isinstance(item, str) for item in wanted):
        raise ValueError("threat_model_pin_mismatch")
    surfaces = tuple(sorted((s for s in base["registry"].surfaces if s.id in set(wanted)), key=lambda s: s.id))
    if len(surfaces) != len(set(wanted)):
        raise ValueError("threat_model_pin_mismatch")
    in_scope, out_of_scope = _merge_scopes(surfaces)
    return ResolvedSurfaceScope(
        registry_path=base["registry_path"],
        registry_sha256=base["registry_sha256"],
        matched_paths=(),
        surfaces=surfaces,
        surface_ids=tuple(surface.id for surface in surfaces),
        effective_in_scope=in_scope,
        effective_out_of_scope=out_of_scope,
    )


def _threat_model_lines(
    *,
    repo: Path,
    task_ref: str,
    lane_id: str,
    lane_config: Mapping[str, Any] | None,
    orchestrator_root: Path,
    threat_model_pin: Mapping[str, Any] | None = None,
) -> list[str]:
    """Packet lines for the integration tip's threat model, or ``[]`` (zero bytes).

    Canon v0.31.1 [OBS-09] Independent watcher the optimizer cannot tune: the
    registry is always read from the integration tip, never the lane's branch.
    Canon v0.31.1 [SEC-03] Delimit untrusted prompt segments: the protocol renderer
    bounds the packet to 2,048 UTF-8 bytes of sanitized prose.
    """
    if threat_model_pin is not None and not isinstance(threat_model_pin, Mapping):
        return _threat_model_unavailable("threat_model_pin_mismatch")
    if not repo.is_dir():
        return []
    from workbay_protocol.threat_model import render_threat_model_packet, resolve_surfaces_for_paths

    dispatch = importlib.import_module(_DISPATCH_MODULE)
    try:
        if threat_model_pin is not None:
            tip = threat_model_pin.get("integration_tip_sha")
            if not isinstance(tip, str):
                raise ValueError("threat_model_pin_mismatch")
            base = dispatch.resolve_threat_model_base(repo, integration_tip_sha=tip)
            if base is None:
                raise ValueError("threat_model_pin_mismatch")
            scope = _pinned_scope(base, threat_model_pin)
        else:
            base = dispatch.resolve_threat_model_base(
                repo, task_ref=task_ref, lane_id=lane_id, orchestrator_root=orchestrator_root
            )
            if base is None:
                return []
            tip = base["integration_tip_sha"]
            head = dispatch._subject_probe(repo, "rev-parse", "--verify", "--quiet", "HEAD^{commit}")
            head_sha = head.stdout.strip() if head.returncode == 0 else None
            declared = _declared_canon_paths(dict(lane_config or {}))
            paths = {
                *_expand_declared_paths_at_base(repo, tip, declared),
                *dispatch._valid_repo_paths(dispatch.diff_paths_from_base(repo, tip, head_sha)),
            }
            scope = resolve_surfaces_for_paths(
                base["registry"],
                paths,
                registry_path=base["registry_path"],
                registry_sha256=base["registry_sha256"],
            )
    except ValueError as exc:
        if str(exc) == dispatch.THREAT_MODEL_TIP_UNRESOLVED and threat_model_pin is None:
            return []
        return _threat_model_unavailable(str(exc))
    if not scope.surfaces:
        return []
    packet = render_threat_model_packet(scope, integration_tip_sha=tip)
    return packet.splitlines() if packet else []


def _threat_model_unavailable(cause: str) -> list[str]:
    # A refused registry or pin is named, never silently replaced by a weaker one.
    logger.warning("threat model packet unavailable: %s", cause)
    return [f"threat model: UNAVAILABLE ({cause[:120]})"]


def _relevant_concepts_section(
    *,
    activity: dict[str, Any],
    task_ref: str,
    lane_id: str,
    orchestrator_root: Path,
    objective: str,
) -> tuple[list[str], bool]:
    result = _lane_semantic_context.build_lane_semantic_context(
        task_ref=task_ref,
        lane_id=lane_id,
        workspace_root=orchestrator_root,
        objective=objective,
        declared_file_anchors=_lane_semantic_context.declared_file_anchors(activity),
    )
    status = str(result.get("status") or "unavailable")
    if status == "selected":
        lines = result.get("relevant_lines")
        if isinstance(lines, list) and lines:
            return [str(line) for line in lines if isinstance(line, str)], True
        return ["relevant concepts: (unavailable: semantic_packet_malformed)"], False

    display_line = result.get("display_line")
    if not isinstance(display_line, str) or not display_line.strip():
        reason = str(result.get("skip_reason") or "semantic_service_unavailable")
        marker = "skipped" if status == "skipped" else "unavailable"
        display_line = f"relevant concepts: ({marker}: {reason})"
    lines = [display_line]
    config_hint = result.get("config_hint")
    if isinstance(config_hint, str) and config_hint.strip():
        lines.append(f"semantic context config: {config_hint.strip()[:240]}")
    return lines, False


def _approx_chars(items: list[str]) -> int:
    return sum(len(item) for item in items)


def _discover_artifact_refs(activity: dict[str, Any]) -> list[int]:
    """Extract explicitly referenced artifact source_ids from activity data.

    Sources checked in priority order:
    1. Lane-message payloads (includes briefs, which are messages with ``subject``
       starting with ``"brief:"`` and may carry ``payload.artifacts``)
    2. Latest worker report payload (forward-compatible: currently a no-op since
       worker_reports do not yet have a payload column, but makes the scan explicit
       so future additions are automatically picked up)

    Returns a deduplicated list of integer source IDs in discovery order.
    """
    seen: set[int] = set()
    refs: list[int] = []

    def _collect(raw_payload: Any) -> None:
        payload = raw_payload
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except (ValueError, TypeError):
                return
        if not isinstance(payload, dict):
            return
        for raw_id in payload.get("artifacts", []):
            try:
                sid = int(raw_id)
            except (ValueError, TypeError):
                continue
            if sid not in seen:
                seen.add(sid)
                refs.append(sid)

    # Phase 1: all lane messages (includes briefs stored as messages)
    for message in _as_dicts(activity.get("messages", [])):
        _collect(message.get("payload"))

    # Phase 2: latest worker report (forward-compatible scan; no-op with current schema)
    for report in _as_dicts(activity.get("reports", []))[:1]:
        _collect(report.get("payload") or report.get("payload_json"))

    return refs


def _build_artifact_queries(activity: dict[str, Any]) -> list[str]:
    """Extract search query terms from assignment messages, blockers, findings, brief summaries, and latest report.

    Priority: assignment message bodies > brief payload summaries/reasons >
    blocker descriptions > finding descriptions > latest report summary.
    Capped at 4 queries so FTS search stays focused.
    """
    queries: list[str] = []

    # Assignment message bodies (non-brief messages)
    for message in _as_dicts(activity.get("messages", [])):
        subject = str(message.get("subject") or "").strip().lower()
        if subject.startswith("brief:"):
            continue  # briefs handled separately below
        body = _line(str(message.get("message") or "")).strip()
        if body:
            queries.append(body[:120])

    # Brief payload summaries and reasons (highest-signal source for orchestrator briefs)
    for message in _as_dicts(activity.get("messages", [])):
        subject = str(message.get("subject") or "").strip().lower()
        if not subject.startswith("brief:"):
            continue
        payload = message.get("payload")
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except (ValueError, TypeError):
                payload = {}
        if isinstance(payload, dict):
            brief_summary = _line(str(payload.get("summary") or "")).strip()
            brief_reason = _line(str(payload.get("reason") or "")).strip()
            if brief_summary:
                queries.append(brief_summary[:120])
            elif brief_reason:
                queries.append(brief_reason[:120])

    for blocker in _as_dicts(activity.get("blockers", [])):
        desc = _line(str(blocker.get("description") or "")).strip()
        if desc:
            queries.append(desc[:120])
    for finding in _as_dicts(activity.get("findings", [])):
        desc = _line(str(finding.get("description") or "")).strip()
        if desc:
            queries.append(desc[:120])

    # Latest worker report summary as a fallback when messages are sparse
    for report in _as_dicts(activity.get("reports", []))[:1]:
        report_summary = _line(str(report.get("summary") or "")).strip()
        if report_summary:
            queries.append(report_summary[:120])

    return queries[:4]


def _artifact_context_section(
    *,
    task_ref: str,
    lane_id: str,
    activity: dict[str, Any],
    budget_chars: int,
) -> list[str]:
    """Retrieve artifact snippets that fit within *budget_chars*.

    Returns compact rendered lines of the form ``[source_label] title: snippet``.
    Exhausted budget returns ``[]``. A not-loaded handoff package with remaining
    budget returns the unavailability marker rather than silent empty.

    Strategy:
    1. Retrieve explicitly pinned artifacts (from ``payload.artifacts`` on lane messages)
       by source ID first — these are deterministic and highest-priority.
    2. Fall back to lexical FTS search with the remaining budget, skipping already-rendered
       source IDs so pinned refs are never duplicated.
    """
    if budget_chars <= 0:
        return []
    if not _artifact_search_available():
        return [_ARTIFACT_CONTEXT_UNAVAILABLE]
    lines: list[str] = []
    used = 0
    rendered_ids: set[int] = set()

    # Phase 1: pinned artifact refs from message payloads
    pinned_ids = _discover_artifact_refs(activity)
    for sid in pinned_ids:
        if used >= budget_chars:
            break
        try:
            payload = _require_dict_payload(_mcp_get_artifact(source_id=sid), source=f"get_artifact({sid})")
            if not payload.get("ok"):
                continue
            data = payload.get("data")
            source = data.get("source") if isinstance(data, dict) else None
            if not source:
                continue
            label = str(source.get("source_label") or "artifact")
            summary = str(source.get("summary") or "").strip()
            if not summary:
                chunks = source.get("chunks") or []
                summary = str(chunks[0].get("body") or "") if chunks else ""
            snippet = summary[:200].rstrip()
            rendered = f"[{label}] {snippet}"
            if used + len(rendered) > budget_chars:
                break
            lines.append(rendered)
            used += len(rendered)
            rendered_ids.add(sid)
        except Exception:  # noqa: BLE001
            continue

    # Phase 2: lexical FTS search with remaining budget
    remaining = budget_chars - used
    if remaining <= 0:
        return lines
    queries = _build_artifact_queries(activity)
    if not queries:
        return lines
    try:
        payload = _require_dict_payload(
            _mcp_search_artifacts(queries=queries, task_ref=task_ref, lane_id=lane_id, limit=4),
            source=f"search_artifacts({lane_id})",
        )
        data = payload.get("data")
        hits = data.get("hits") if isinstance(data, dict) else []
        if not isinstance(hits, list) or not hits:
            return lines
    except Exception:  # noqa: BLE001
        return lines
    for hit in hits:
        sid = hit.get("source_id")
        if sid is not None and int(sid) in rendered_ids:
            continue
        label = str(hit.get("source_label") or "artifact")
        title = str(hit.get("title") or "")
        snippet = str(hit.get("snippet") or "")
        rendered = f"[{label}] {title}: {snippet}" if title else f"[{label}] {snippet}"
        if used + len(rendered) > budget_chars:
            break
        lines.append(rendered)
        used += len(rendered)
    return lines


_CHARS_PER_TOKEN_APPROX = 4
_TRUE_ENV_VALUES = {"1", "true", "yes", "on"}
_TIKTOKEN_OPENAI_EXACT_MODEL_RE = re.compile(
    r"^(gpt-(5|4\.1|4o)(?:[-\w.]*)?|o[134](?:[-\w.]*)?)$",
    re.IGNORECASE,
)
_TIKTOKEN_OPENAI_ESTIMATE_MODEL_RE = re.compile(
    r"^(gpt|o[134])[-\w.]*$",
    re.IGNORECASE,
)

try:
    import tiktoken
except ImportError:  # pragma: no cover - exercised via monkeypatch tests
    tiktoken = None  # type: ignore[assignment]


def _normalize_model_name(model: str | None) -> str:
    if not isinstance(model, str):
        return ""
    normalized = model.strip()
    if not normalized:
        return ""
    for separator in (":", "@"):
        if separator in normalized:
            normalized = normalized.split(separator, 1)[0].strip()
    return normalized


def _supports_exact_tiktoken_model(model_name: str) -> bool:
    """Return True only for model names with an explicit exact-tokenizer path."""
    return bool(_TIKTOKEN_OPENAI_EXACT_MODEL_RE.match(model_name))


def _prompt_token_count(
    rendered_prompt: str,
    *,
    backend: str | None,
    model: str | None,
) -> tuple[int, str]:
    prompt_chars = len(rendered_prompt)
    fallback_tokens = prompt_chars // _CHARS_PER_TOKEN_APPROX
    backend_name = (backend or "").strip()
    model_name = _normalize_model_name(model)
    if not backend_name or not model_name or tiktoken is None:
        return fallback_tokens, "char_estimate"

    try:
        tokenizer_family = get_backend_spec(backend_name).capabilities.preflight_tokenizer_family
    except RuntimeError:
        tokenizer_family = None
    if tokenizer_family != "tiktoken":
        return fallback_tokens, "char_estimate"

    if _supports_exact_tiktoken_model(model_name):
        try:
            encoding = tiktoken.encoding_for_model(model_name)
            return len(encoding.encode(rendered_prompt)), "observed"
        except Exception:  # noqa: BLE001
            return fallback_tokens, "char_estimate"

    if _TIKTOKEN_OPENAI_ESTIMATE_MODEL_RE.match(model_name):
        try:
            encoding = tiktoken.get_encoding("o200k_base")
            return len(encoding.encode(rendered_prompt)), "tokenizer_estimate"
        except Exception:  # noqa: BLE001
            return fallback_tokens, "char_estimate"

    return fallback_tokens, "char_estimate"


def _env_flag(name: str) -> bool:
    value = resolve_env_alias(name)
    return isinstance(value, str) and value.strip().lower() in _TRUE_ENV_VALUES


def _env_nonnegative_int(name: str) -> int:
    raw_value = resolve_env_alias(name)
    if not isinstance(raw_value, str) or not raw_value.strip():
        return 0
    try:
        return max(0, int(raw_value.strip()))
    except ValueError:
        return 0


def _runtime_attribution_from_env() -> dict[str, Any]:
    ctx7_query_count = _env_nonnegative_int("WORKBAY_HANDOFF_CTX7_QUERY_COUNT")
    used_ctx7 = _env_flag("WORKBAY_HANDOFF_USED_CTX7") or ctx7_query_count > 0
    return {
        "used_ace_guidance": _env_flag("WORKBAY_HANDOFF_ACE_GUIDANCE_USED"),
        "used_ctx7": used_ctx7,
        "ctx7_query_count": ctx7_query_count,
    }


def _measure_context_utilization(
    rendered_prompt: str,
    model_context_window: int,
    section_sizes: dict[str, int],
    *,
    attribution: dict[str, Any] | None = None,
    backend: str | None = None,
    model: str | None = None,
) -> dict:
    """Compute prompt context utilization metrics for a rendered prompt.

    Args:
        rendered_prompt: The fully rendered prompt text.
        model_context_window: Target model context window in tokens.
        section_sizes: Mapping of section name to character count.

    Returns:
        A dict with keys:
        - ``prompt_chars``: total character count of the rendered prompt
        - ``prompt_tokens``: current prompt token count (estimated here via chars / 4)
        - ``usage_source``: whether the prompt-token count is observed or estimated
        - ``utilization_ratio``: prompt_tokens / model_context_window
        - ``domain_signal_ratio``: fraction of chars that are domain-signal
          sections (assignment, runtime_guidance, dependency_briefs)
        - ``pressure``: "high", "medium", or "low" pressure indicator
    """
    prompt_chars = len(rendered_prompt)
    prompt_tokens, usage_source = _prompt_token_count(
        rendered_prompt,
        backend=backend,
        model=model,
    )
    utilization_ratio = prompt_tokens / model_context_window if model_context_window > 0 else 0.0

    domain_keys = {"assignment", "runtime_guidance", "dependency_briefs"}
    domain_chars = sum(v for k, v in section_sizes.items() if k in domain_keys)
    total_chars = sum(section_sizes.values()) if section_sizes else 0
    domain_signal_ratio = domain_chars / total_chars if total_chars > 0 else 0.0

    if utilization_ratio > 0.4 and domain_signal_ratio < 0.5:
        pressure = "high"
    elif utilization_ratio > 0.3:
        pressure = "elevated"
    else:
        pressure = "normal"

    return {
        "prompt_chars": prompt_chars,
        "prompt_tokens": prompt_tokens,
        "prompt_tokens_approx": prompt_tokens if usage_source != "observed" else None,
        "usage_source": usage_source,
        "utilization_ratio": round(utilization_ratio, 4),
        "domain_signal_ratio": round(domain_signal_ratio, 4),
        "pressure": pressure,
        "pressure_level": pressure,
        "section_sizes": dict(section_sizes),
        "attribution": dict(attribution or {}),
    }


def _prompt_budget_section(
    *,
    assignment_items: list[str],
    brief_items: list[str],
    runtime_guidance: list[str],
    recent_decisions: list[str],
    recent_tests: list[str],
    global_items: list[str],
    include_lane_history: bool,
    include_global_context: bool,
) -> list[str]:
    lines = [
        f"Assignment inbox contributes {len(assignment_items)} item(s), about {_approx_chars(assignment_items)} characters.",
        f"Dependency briefs contribute {len(brief_items)} item(s), about {_approx_chars(brief_items)} characters.",
        f"Runtime guidance contributes {len(runtime_guidance)} line(s), about {_approx_chars(runtime_guidance)} characters.",
    ]
    if include_lane_history:
        history_items = [*recent_decisions, *recent_tests]
        lines.append(
            f"Recent lane history contributes {len(history_items)} item(s), about {_approx_chars(history_items)} characters."
        )
    else:
        lines.append("Recent lane history is omitted from the default prompt budget.")
    if include_global_context:
        lines.append(
            f"Escalated task context contributes {len(global_items)} item(s), about {_approx_chars(global_items)} characters."
        )
    else:
        lines.append("Escalated task context is omitted from the default prompt budget.")
    return lines


def _task_global_context(task_ref: str) -> dict[str, list[dict[str, Any]]]:
    payload = _require_dict_payload(
        _handoff_read_shapes.read_handoff_state(
            **_handoff_read_shapes.global_context_kwargs(task_ref, limit=MAX_GLOBAL_ITEMS)
        ),
        source=f"get_handoff_state(global:{task_ref})",
    )
    return {
        "actions": [row for row in _as_dicts(payload.get("actions_pending")) if row.get("lane_id") in (None, "")],
        "blockers": [row for row in _as_dicts(payload.get("blockers_open")) if row.get("lane_id") in (None, "")],
        "findings": [row for row in _as_dicts(payload.get("findings_open")) if row.get("lane_id") in (None, "")],
        "decisions": [row for row in _as_dicts(payload.get("decisions_recent")) if row.get("lane_id") in (None, "")],
        "tests": [row for row in _as_dicts(payload.get("tests_recent")) if row.get("lane_id") in (None, "")],
    }


def _build_prompt_sections(
    activity: dict[str, Any],
    task_ref: str,
    lane_id: str,
    worktree_path: str,
    *,
    orchestrator_root: Path,
    include_lane_history: bool = False,
    include_global_context: bool = False,
    backend: str | None = None,
    lane_config: dict[str, Any] | None = None,
    threat_model_pin: Mapping[str, Any] | None = None,
) -> dict[str, list[str]]:
    lane_value = activity.get("lane")
    lane: dict[str, Any] = lane_value if isinstance(lane_value, dict) else {}
    branch = str(lane.get("branch") or "")
    objective = str(lane.get("objective") or "").strip()
    state = _actionable_state(activity)
    messages = state["messages"]
    actions = state["actions"]
    blockers = state["blockers"]
    findings = state["findings"]
    brief_messages = _brief_messages(messages, lane_id=lane_id)
    assignment_messages = _non_brief_messages(messages, lane_id=lane_id)
    latest_report = _as_dicts(activity.get("reports"))[:1]

    header = [
        f"You are the worker agent for lane `{lane_id}` on task `{task_ref}`.",
        f"Worktree: `{worktree_path}`",
    ]
    if branch:
        header.append(f"Branch: `{branch}`")
    if objective:
        header.append(f"Objective: {objective}")
    header.extend(
        [
            "",
            "Operate only within this lane's owned files and do not edit sibling-lane paths.",
        ]
    )

    assignment_items = _bounded_items(
        [
            *[
                _format_brief_message(message) if _is_brief_message(message) else _format_message(message)
                for message in assignment_messages
            ],
            *[_format_action(action) for action in actions],
            *[_format_finding(finding) for finding in findings],
            *[_format_blocker(blocker) for blocker in blockers],
        ],
        limit=MAX_ASSIGNMENT_ITEMS,
    )
    brief_items = _bounded_items(
        [_format_brief_message(message) for message in brief_messages],
        limit=MAX_BRIEF_ITEMS,
    )
    recent_decisions = _bounded_items(
        [_format_decision(decision) for decision in _as_dicts(activity.get("decisions"))],
        limit=MAX_DECISION_ITEMS,
    )
    recent_tests = _bounded_items(
        [_format_test(test) for test in _as_dicts(activity.get("tests"))],
        limit=MAX_TEST_ITEMS,
    )
    runtime_guidance = [
        line
        for line in _runtime_guidance(
            orchestrator_root=orchestrator_root,
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
            lane_row=lane,
            backend=backend,
            lane_config=lane_config,
        )
        if line
    ]

    latest_report_lines: list[str] = []
    if latest_report:
        report = latest_report[0]
        latest_report_lines = [f"[{report.get('status')}] {_line(str(report.get('summary') or ''))}"]

    lane_test_cmd = str(lane.get("test_cmd") or "").strip()
    if lane_test_cmd:
        test_scope = [
            f"Run only this lane's `test_cmd` as the test suite: `{lane_test_cmd}`.",
            "If Runtime Guidance labels this `test_cmd` unvalidated, ask the orchestrator for a usable lane command before running tests.",
        ]
    else:
        test_scope = [
            "Run only the verification command(s) declared for this lane; if none are listed, ask the orchestrator for a lane test_cmd before running tests."
        ]
    reporting_contract = [
        "Inspect the referenced files and implement the highest-priority open work in this lane.",
        *test_scope,
        "Do not run repo-wide test discovery, including `pytest` with no path or `unittest discover`.",
        "Run the lane-local tests before handoff.",
        "Report the outcome, merge-ready or blocked, through the JSON handoff described at the end of this prompt.",
    ]
    context_budget = [
        f"Assignment inbox is capped at {MAX_ASSIGNMENT_ITEMS} items.",
        f"Dependency briefs are capped at {MAX_BRIEF_ITEMS} items.",
        f"Per-brief required actions are capped at {MAX_BRIEF_REQUIRED_ACTIONS} items; artifacts at {MAX_BRIEF_ARTIFACTS}.",
        f"Per-brief body is capped at {MAX_BRIEF_BODY_CHARS} characters.",
        "Broader task/global context is intentionally excluded from worker prompts; ask the orchestrator for a compact brief instead of replaying full transcripts.",
    ]
    if include_lane_history:
        context_budget.append(
            "Escalated lane history is included below for this render because `--include-lane-history` was requested."
        )
    else:
        context_budget.append(
            "Recent lane decisions/tests are omitted by default to preserve tokens; rerun with `--include-lane-history` when manual inspection truly needs them."
        )
    if include_global_context:
        context_budget.append(
            "Compact task-wide context is included below because `--include-global-context` was requested."
        )
    else:
        context_budget.append(
            "Broader task/global context is excluded by default; rerun with `--include-global-context` only when lane-local state and briefs are insufficient."
        )

    global_items: list[str] = []
    if include_global_context:
        global_context = _task_global_context(task_ref)
        global_items = _bounded_items(
            [
                *[_format_global_row("action", row) for row in global_context["actions"]],
                *[_format_global_row("blocker", row) for row in global_context["blockers"]],
                *[_format_global_row("finding", row) for row in global_context["findings"]],
                *[_format_global_row("decision", row) for row in global_context["decisions"]],
                *[_format_global_row("test", row) for row in global_context["tests"]],
            ],
            limit=MAX_GLOBAL_ITEMS,
        )
    prompt_budget = _prompt_budget_section(
        assignment_items=assignment_items,
        brief_items=brief_items,
        runtime_guidance=runtime_guidance,
        recent_decisions=recent_decisions,
        recent_tests=recent_tests,
        global_items=global_items,
        include_lane_history=include_lane_history,
        include_global_context=include_global_context,
    )

    sections: dict[str, list[str]] = {
        "header": header,
        "context_budget": context_budget,
        "prompt_budget": prompt_budget,
        "assignment": assignment_items,
        "runtime_guidance": runtime_guidance,
        "dependency_briefs": brief_items,
        "latest_report": latest_report_lines,
        "reporting_contract": reporting_contract,
    }
    threat_model = _threat_model_lines(
        repo=Path(worktree_path),
        task_ref=task_ref,
        lane_id=lane_id,
        lane_config=lane_config,
        orchestrator_root=orchestrator_root,
        threat_model_pin=threat_model_pin,
    )
    # Zero bytes when absent or unmatched (orientation-readout 2026-12-07 freeze).
    sections["threat_model"] = [THREAT_MODEL_SECTION_HEADER, *threat_model] if threat_model else []
    if include_lane_history:
        sections["recent_lane_history"] = [*recent_decisions, *recent_tests]
    if include_global_context:
        sections["global_context"] = global_items
    return sections


def _build_prompt(
    activity: dict[str, Any],
    task_ref: str,
    lane_id: str,
    worktree_path: str,
    *,
    orchestrator_root: Path,
    include_lane_history: bool = False,
    include_global_context: bool = False,
    model_context_window: int = 128_000,
    backend: str | None = None,
    model: str | None = None,
    threat_model_pin: Mapping[str, Any] | None = None,
    include_canon_rules: bool = False,
) -> tuple[str, dict[str, Any]]:
    """Return ``(rendered_prompt, context_utilization_metrics)``.

    Path-matched Canon rules render only for high-stakes passes (see
    ``_canon_rules_in_scope``); other briefs get ``ROUTINE_CANON_POINTER``.
    ``include_canon_rules=True`` opts any pass in and never opts a high-stakes
    pass out.
    """
    state = _actionable_state(activity)
    if state["awaiting_orchestrator"]:
        return WAITING_MESSAGE, {}
    if not state["actionable"]:
        return NO_WORK_MESSAGE, {}
    lane_config = _load_prompt_lane_config(task_ref, lane_id, orchestrator_root=orchestrator_root)
    sections = _build_prompt_sections(
        activity,
        task_ref=task_ref,
        lane_id=lane_id,
        worktree_path=worktree_path,
        orchestrator_root=orchestrator_root,
        include_lane_history=include_lane_history,
        include_global_context=include_global_context,
        backend=backend,
        lane_config=lane_config,
        threat_model_pin=threat_model_pin,
    )
    lane_value = activity.get("lane")
    lane_row: dict[str, Any] = lane_value if isinstance(lane_value, dict) else {}
    objective = str(lane_row.get("objective") or "").strip()
    relevant_concepts, used_semantic_reinjection = _relevant_concepts_section(
        activity=activity,
        task_ref=task_ref,
        lane_id=lane_id,
        orchestrator_root=orchestrator_root,
        objective=objective,
    )
    canon_paths = _declared_canon_paths(lane_config, lane_row, activity)
    lane_kind = str(lane_row.get("lane_kind") or lane_config.get("lane_kind") or "implement")
    canon_in_scope = include_canon_rules or _canon_rules_in_scope(lane_kind=lane_kind, declared_paths=canon_paths)
    engineering_guidance = _engineering_guidance_lines(
        worktree_path, paths=canon_paths, include_canon_rules=canon_in_scope
    )
    lines: list[str] = list(sections["header"])
    lines.extend(_render_section("Context Budget", list(sections["context_budget"])))
    lines.extend(_render_section("Prompt Budget", list(sections["prompt_budget"])))
    lines.extend(_render_section("Assignment Inbox", list(sections["assignment"])))
    lines.extend(_render_section("Runtime Guidance", list(sections["runtime_guidance"])))
    lines.extend(_render_section("Dependency Briefs", list(sections["dependency_briefs"])))
    if relevant_concepts and relevant_concepts[0].startswith("relevant concepts: (unavailable:"):
        lines.extend(["", *relevant_concepts])
    else:
        lines.extend(_render_section("Relevant concepts", relevant_concepts))
    lines.extend(["", *engineering_guidance])
    if sections["threat_model"]:
        lines.extend(["", *sections["threat_model"]])
    lines.extend(_render_section("Recent Lane History", list(sections.get("recent_lane_history", []))))
    lines.extend(_render_section("Escalated Task Context", list(sections.get("global_context", []))))
    lines.extend(_render_section("Latest Worker Report", list(sections["latest_report"])))
    lines.extend(_render_section("Reporting Contract", list(sections["reporting_contract"])))
    rendered = "\n".join(lines)
    section_sizes = {k: sum(len(line) for line in v) for k, v in sections.items() if isinstance(v, list)}
    section_sizes["relevant_concepts"] = sum(len(line) for line in relevant_concepts)
    section_sizes["engineering_guidance"] = sum(len(line) for line in engineering_guidance)
    runtime_attribution = _runtime_attribution_from_env()
    attribution = {
        "used_ace_guidance": runtime_attribution["used_ace_guidance"],
        "used_artifact_context": False,
        "used_slice_packet": bool(sections["dependency_briefs"]),
        "used_recent_lane_history": include_lane_history,
        "used_global_context": include_global_context,
        "used_ctx7": runtime_attribution["used_ctx7"],
        "ctx7_query_count": runtime_attribution["ctx7_query_count"],
        "used_semantic_reinjection": used_semantic_reinjection,
    }
    ctx_metrics = _measure_context_utilization(
        rendered,
        model_context_window,
        section_sizes,
        attribution=attribution,
        backend=backend,
        model=model,
    )

    # Budget-aware artifact retrieval: skip when context is already elevated
    artifact_context: list[str] = []
    if ctx_metrics.get("pressure") not in ("elevated", "high"):
        # Remaining char budget = total window minus what the base prompt already uses
        budget_chars = max(0, model_context_window * _CHARS_PER_TOKEN_APPROX - len(rendered))
        artifact_context = _artifact_context_section(
            task_ref=task_ref,
            lane_id=lane_id,
            activity=activity,
            budget_chars=budget_chars,
        )
    if artifact_context:
        # Match the semantic degrade path: an (unavailable: ...) line is a
        # visible skip, not retrieved content. Wrapping it under Relevant
        # Artifacts and flipping used_artifact_context would report success
        # for a structural miss (PROV-06).
        if artifact_context[0].startswith("artifact context: (unavailable:"):
            lines.extend(["", *artifact_context])
        else:
            lines.extend(_render_section("Relevant Artifacts", artifact_context))
            attribution["used_artifact_context"] = True
        rendered = "\n".join(lines)
        section_sizes["artifact_context"] = sum(len(line) for line in artifact_context)
        ctx_metrics = _measure_context_utilization(
            rendered,
            model_context_window,
            section_sizes,
            attribution=attribution,
            backend=backend,
            model=model,
        )

    return rendered, ctx_metrics


def _emit_lane_prep_footprint_metric(
    *,
    task_ref: str,
    lane_id: str,
    orchestrator_root: Path,
    backend: str | None,
) -> dict | None:
    """Self-write one lane prep metric row capturing this short-lived
    ``lane_prompt`` subprocess's phys_footprint (D4/D6). It lands only on the full
    execution-turn render path (never on ``--check``/``--summary``), so a freshness gate
    must key off the worker-daemon liveness heartbeat, not "expect a periodic lane_prep
    row" — idle silence is not breakage ([OBS-08]).

    Observability ONLY: this MUST NOT call ``evaluate_admission`` or refuse any lane —
    ``COST_REMOTE`` stays ungated by directive (D4). Fail-open: any measurement or
    DB-write error is logged to stderr and swallowed so telemetry never blocks the
    render ([OBS-01][RES-13]).
    """
    try:
        cycle = _worker_cycle_marker(orchestrator_root, lane_id)
        phys_mb = current_phys_footprint_mb()
        # cost_class is resolved ONLY for a genuinely registered backend. Reusing
        # cost_class_for_backend's admission-safety fallback (unknown/None -> COST_HEAVY)
        # as an observability LABEL would mislabel the common unpinned local lane as
        # "heavy" and invert the COST_REMOTE dimension this signal exists to surface
        # (REF-16 leaky abstraction / PROV-06). Unregistered/absent backend -> None.
        cost_class: str | None = None
        if backend:
            try:
                from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
                    BACKENDS,
                    cost_class_for_backend,
                )

                if backend in BACKENDS:
                    cost_class = cost_class_for_backend(backend)
            except Exception:  # noqa: BLE001 - cost-class resolution is best-effort telemetry
                cost_class = None
        resolved_backend = backend or "lane_prompt"
        # Flag state only (PROV-06): post-S1 this does NOT mean reinjection ran.
        reinject_flag = os.environ.get("WORKBAY_OFFLOAD_SEMANTIC_REINJECTION", "0").strip().lower() in (
            "1",
            "true",
            "yes",
        )
        attribution = {
            "phys_footprint_mb": phys_mb,
            # A null measurement must not claim a concrete mechanism (PROV-06).
            "phys_footprint_source": phys_footprint_source() if phys_mb is not None else "unavailable",
            "pid": os.getpid(),
            "cost_class": cost_class,
            "lane_id": lane_id,
            "offload_semantic_reinjection_flag": reinject_flag,
        }
        # Latest-wins in the same DB transaction as the insert (RES-07 / CON-11).
        payload = record_lane_prep_metric(
            session=f"lane_prep:{lane_id}:{cycle}",
            backend=resolved_backend,
            cycle=cycle,
            lane_id=lane_id,
            task_ref=task_ref,
            attribution=attribution,
            replace_prior_same_phase=True,
        )
        if payload.get("ok"):
            payload["turn_metric"] = _lane_prep_as_turn_metric(payload["lane_prep_metric"])
            return payload
        return None
    except Exception as exc:  # noqa: BLE001 - telemetry must never break the render
        print(f"lane_prep footprint telemetry skipped: {exc!r}", file=sys.stderr)
        return None


def main() -> int:
    from workbay_handoff_mcp import RuntimeConfig, configure_runtime  # noqa: PLC0415

    args = _parse_args()
    orchestrator_root = Path(args.orchestrator_root).expanduser().resolve()
    runtime = RuntimeConfig.for_repo(orchestrator_root)
    configure_runtime(runtime)

    history_limit = 20 if args.include_lane_history else 1
    activity = _require_dict_payload(
        get_lane_activity(
            lane_id=args.lane_id,
            task_ref=args.task_ref,
            limit_decisions=history_limit,
            limit_tests=history_limit,
            limit_findings=50,
            limit_actions=50,
            limit_blockers=50,
        ),
        source=f"get_lane_activity(prompt:{args.lane_id})",
    )
    if activity.get("ok") is not True:
        raise RuntimeError(f"Unable to load lane activity: {activity}")

    # Load model_context_window and preferred backend/model from manifest (fall back to defaults)
    model_context_window = 128_000
    preferred_backend: str | None = args.backend
    preferred_model: str | None = None
    try:
        from lane_manifest import get_lane_config as _get_lane_cfg

        _lcfg = _get_lane_cfg(args.task_ref, args.lane_id)
        model_context_window = int(_lcfg.get("model_context_window") or model_context_window)
        preferred_backend = str(_lcfg.get("preferred_backend")).strip() if _lcfg.get("preferred_backend") else None
        preferred_model = str(_lcfg.get("preferred_model")).strip() if _lcfg.get("preferred_model") else None
    except Exception:  # noqa: BLE001
        pass

    state = _actionable_state(activity)
    # --check / --summary only need actionable state; skip semantic packet +
    # full prompt assembly (capacity-multiplier / chatty path).
    if args.check:
        if state["actionable"]:
            return 0
        if state["awaiting_orchestrator"]:
            return WAITING_EXIT
        return NO_WORK_EXIT
    if args.summary:
        print("\n".join(_build_summary_lines(activity)))
        return 0
    prompt, ctx_metrics = _build_prompt(
        activity,
        task_ref=args.task_ref,
        lane_id=args.lane_id,
        worktree_path=args.worktree_path,
        orchestrator_root=orchestrator_root,
        include_lane_history=args.include_lane_history,
        include_global_context=args.include_global_context,
        model_context_window=model_context_window,
        backend=preferred_backend,
        model=preferred_model,
    )
    # Emit context utilization metrics to stderr so callers can capture without
    # polluting the prompt text that goes to stdout.
    if ctx_metrics:
        import json as _json

        print(_json.dumps({"context_utilization": ctx_metrics}), file=sys.stderr)
        # Per-lane-prep phys_footprint telemetry (S2 / D4-D6): fires once per full
        # execution-turn render, after the --check/--summary early-returns. Gated on a
        # real render (non-empty ctx_metrics) so the WAITING/NO_WORK short-circuits
        # (_build_prompt -> (msg, {})) do NOT dilute the footprint samples. Observability
        # only — never gates a lane. Fail-open, writes to the DB + stderr, never stdout.
        _emit_lane_prep_footprint_metric(
            task_ref=args.task_ref,
            lane_id=args.lane_id,
            orchestrator_root=orchestrator_root,
            backend=preferred_backend,
        )
    print(prompt)
    # Stage-2 Canon usage telemetry for the exact text just emitted; best effort,
    # after the prompt is final so it can neither alter nor delay it ([OBS-24]).
    record_injected_canon_rules(
        prompt,
        surface="lane_prompt",
        task_ref=args.task_ref,
        lane_id=args.lane_id,
        orchestrator_root=orchestrator_root,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
