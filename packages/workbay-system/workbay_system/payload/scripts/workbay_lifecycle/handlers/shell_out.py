"""Shell-out wrappers (implementation note).

``review-run`` / ``handoff-review-run`` shell out to ``mcp-workbay-handoff
review-runs --operation record --review-mode={branch,planning} ...``;
``handoff-close-check`` delegates to the local ``close-check --json`` gate
(implementation note S3) or to native ``integrity-check --kind close --enforce``
when enforcement is requested. It exits non-zero whenever ``ready`` is false. Review-run
wrappers shell out to ``mcp-workbay-handoff`` and pass ``--workspace-root``
so the underlying CLI does not fall back to cwd.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from . import _common

# Hook-layer probe_error vocabulary (finding 9928). Reused here so cwd
# lookup empty-states do not mint a parallel token set [DATA-14].
_CWD_TOKEN_UNAVAILABLE = "handoff_unavailable"
_CWD_TOKEN_UNREADABLE = "snapshot_unreadable"
_CWD_TOKEN_NONE_LIVE = "snapshot_no_worktree_match"
_CWD_TOKEN_AMBIGUOUS = "snapshot_worktree_ambiguous"
_CWD_TOKEN_ACTIVE_MISSING = "handoff_active_missing"
_CWD_SURFACE_TOKENS: frozenset[str] = frozenset(
    {
        _CWD_TOKEN_AMBIGUOUS,
        _CWD_TOKEN_UNREADABLE,
        _CWD_TOKEN_ACTIVE_MISSING,
    }
)

DELEGATED_TO_TEMPLATES: dict[str, str] = {
    "review-run": "mcp-workbay-handoff review-runs record --review-mode=branch",
    "handoff-review-run": "mcp-workbay-handoff review-runs record --review-mode=planning",
    "handoff-close-check": "lifecycle close-check --json",
    "handoff-set": "mcp-workbay-handoff set --status-only",
}

_ENFORCED_CLOSE_TARGET = "mcp-workbay-handoff integrity-check --kind close --enforce"

REVIEW_MODE_BY_COMMAND: dict[str, str] = {
    "review-run": "branch",
    "handoff-review-run": "planning",
}

REVIEW_MODES: frozenset[str] = frozenset({"branch", "planning", "release_audit"})

SUBJECT_KIND_BY_COMMAND: dict[str, str] = {
    "review-run": "branch",
    "handoff-review-run": "task_plan",
}


def _utc_stamp() -> str:
    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _summarize(stdout: str, limit: int = 200) -> str:
    return stdout if len(stdout) <= limit else stdout[:limit]


@dataclass(frozen=True, slots=True)
class CwdTaskResolution:
    """Typed cwd-keyed active-task lookup [OBS-08].

    ``probe_error`` is None only when ``task_ref`` is a unique resolved
    match. Empty outcomes reuse the hook-layer token vocabulary
    (finding 9928) so callers can discriminate missing DB, no match,
    ambiguity, and unreadable sources instead of collapsing them to
    ``None``.
    """

    task_ref: str | None = None
    probe_error: str | None = None
    candidates: tuple[str, ...] = ()


class CwdTaskLookupError(RuntimeError):
    """Ambiguous or unreadable cwd lookup — not a silent absence [OBS-08]."""

    def __init__(self, resolution: CwdTaskResolution) -> None:
        self.resolution = resolution
        self.probe_error = resolution.probe_error or _CWD_TOKEN_UNAVAILABLE
        self.candidates = resolution.candidates
        super().__init__(_format_cwd_lookup_message(resolution))


def _format_cwd_lookup_message(resolution: CwdTaskResolution) -> str:
    token = resolution.probe_error or _CWD_TOKEN_UNAVAILABLE
    if token == _CWD_TOKEN_AMBIGUOUS:
        refs = ", ".join(resolution.candidates) if resolution.candidates else "(none)"
        return f"Ambiguous active task. Known task_refs: {refs}"
    return f"Active-task lookup failed: {token}"


def _resolve_active_task_ref_via_cwd(workspace_root: Path) -> CwdTaskResolution:
    """Resolve the active task whose ``target_worktree_path`` matches the
    operator's cwd (or any ancestor of cwd) via the canonical handoff DB.

    Walks cwd up to filesystem root, returning the unique task_ref at the
    closest ancestor that has exactly one active row. Empty outcomes are
    typed: missing DB (``handoff_unavailable``), no match on the parent
    chain (``snapshot_no_worktree_match``), multiple matches at the same
    tier (``snapshot_worktree_ambiguous`` with candidate refs), or
    unreadable cwd/sqlite (``snapshot_unreadable``).

    Walking the parent chain (rather than only matching cwd exactly)
    keeps the wrapper deterministic when the operator runs from a
    subdirectory of the worktree (e.g. ``cd packages/foo && make
    handoff-close-check``); an exact-match form would fall through to the
    workspace-wide summary, which cannot say which worktree the subdir
    actually belongs to.

    The DB is opened read-only (``?mode=ro`` + ``query_only``) at
    :func:`_common.handoff_db_path`, and each tier uses the literal
    live-status predicate so the lookup stays on the active-set index.

    This lookup is cwd-path keyed, not the workspace-singular Resolution
    Rule. ``resolve_active_task_ref`` is not called: lifecycle handlers
    may lack ``workbay_handoff_mcp`` on the import path, and that
    resolver does not walk the cwd parent chain. On-main MAINT rows are
    not excluded: if a live row claims this ``target_worktree_path`` it
    is an owner of this cwd, unlike ``_resolve_workspace_handoff_row``
    (decision 1663) which answers a different contention question.
    Ambiguity is reported rather than tie-broken by ``updated_at``
    [DATA-14].
    """
    db_path = _common.handoff_db_path(workspace_root)
    if not db_path.is_file():
        return CwdTaskResolution(probe_error=_CWD_TOKEN_UNAVAILABLE)
    try:
        cwd_resolved = Path.cwd().resolve()
    except (FileNotFoundError, OSError):
        return CwdTaskResolution(probe_error=_CWD_TOKEN_UNREADABLE)
    path_candidates: list[Path] = [cwd_resolved, *cwd_resolved.parents]
    try:
        with closing(_common.connect_handoff_db_readonly(db_path)) as conn:
            for candidate in path_candidates:
                rows = conn.execute(
                    "SELECT task_ref FROM handoff_state "
                    f"WHERE {_common.live_handoff_state_predicate()} "
                    "AND target_worktree_path = ?",
                    (str(candidate),),
                ).fetchall()
                if len(rows) == 1:
                    task_ref = rows[0][0]
                    if isinstance(task_ref, str) and task_ref:
                        return CwdTaskResolution(task_ref=task_ref)
                    return CwdTaskResolution(probe_error=_CWD_TOKEN_ACTIVE_MISSING)
                if len(rows) > 1:
                    # Ambiguous at this tier — bail rather than guess.
                    refs = tuple(
                        sorted(
                            {
                                str(row[0])
                                for row in rows
                                if isinstance(row[0], str) and row[0]
                            }
                        )
                    )
                    return CwdTaskResolution(
                        probe_error=_CWD_TOKEN_AMBIGUOUS,
                        candidates=refs,
                    )
    except sqlite3.Error:
        return CwdTaskResolution(probe_error=_CWD_TOKEN_UNREADABLE)
    return CwdTaskResolution(probe_error=_CWD_TOKEN_NONE_LIVE)


def _read_active_task_ref(workspace_root: Path | None) -> str | None:
    """Resolve the active task_ref the wrapper should bind to.

    Consults the workspace-summary Resolution Rule
    (:func:`_common.derive_workspace_summary_view`) first so lane binding
    and ``WORKBAY_HANDOFF_ACTIVE_TASK`` validation precede ambient cwd
    inference. The cwd-keyed sqlite lookup remains the fallback for an
    unresolved derived view. Returns ``None`` when neither source
    resolves a task — the wrapper then leans on the operator-supplied
    ``--task-ref`` (or the underlying CLI's own ambiguity guard).

    ``workspace_ambiguous`` from the derived view yields ``None`` — the
    operator's ``--task-ref`` flag is the disambiguation surface.

    Ambiguous, unreadable, or identity-missing cwd results raise
    ``CwdTaskLookupError`` instead of falling through as "no active
    task" [OBS-08]. Missing DB (``handoff_unavailable``) and genuine
    no-match still fall back so unseeded workspaces keep working.
    """
    if workspace_root is None:
        return None
    view = _common.derive_workspace_summary_view(workspace_root)
    if view.shape == "unreadable":
        raise _common.WorkspaceSummaryUnreadableError(view.probe_error)
    cwd_result = _resolve_active_task_ref_via_cwd(workspace_root)
    if cwd_result.probe_error in _CWD_SURFACE_TOKENS:
        raise CwdTaskLookupError(cwd_result)
    resolved_task_ref = getattr(view, "resolved_task_ref", None)
    if resolved_task_ref:
        return resolved_task_ref
    if view.shape == "single" and view.task_ref:
        return view.task_ref
    if cwd_result.task_ref:
        return cwd_result.task_ref
    return None


def _current_branch(workspace_root: Path | None) -> str | None:
    if workspace_root is None:
        return None
    proc = _common.run_subprocess(
        ["git", "-C", str(workspace_root), "rev-parse", "--abbrev-ref", "HEAD"]
    )
    if proc.returncode != 0:
        return None
    name = proc.stdout.strip()
    return name or None


def _build_review_run_argv(
    command: str, args: argparse.Namespace, workspace_root: Path
) -> list[str]:
    """Compose the review-runs record argv with derived defaults."""
    review_mode = args.review_mode or REVIEW_MODE_BY_COMMAND[command]
    task_ref = args.task_ref or _read_active_task_ref(workspace_root) or ""

    if command == "handoff-review-run":
        subject_path = args.subject_path or args.doc or ""
    else:  # review-run (branch)
        subject_path = args.subject_path or _current_branch(workspace_root) or "HEAD"

    subject_kind = args.subject_kind or SUBJECT_KIND_BY_COMMAND[command]
    stamp = _utc_stamp()
    review_run_id = (
        args.review_run_id or f"br-{review_mode}-{task_ref or 'unknown'}-{stamp}"
    )
    session = args.session or f"sess-{review_mode}-{task_ref or 'unknown'}-{stamp}"

    # ``--workspace-root`` is registered on the parent parser before
    # ``add_subparsers`` on the real ``mcp-workbay-handoff`` adapter, so
    # it MUST precede the subcommand. Putting it after exits 2 with
    # ``unrecognized arguments``. Guarded by
    # ``test_review_run_workspace_root_precedes_subcommand``.
    argv: list[str] = [
        "--workspace-root",
        str(workspace_root),
        "review-runs",
        "--operation",
        "record",
        "--review-mode",
        review_mode,
        "--review-run-id",
        review_run_id,
        "--session",
        session,
        "--subject-path",
        subject_path,
        "--subject-kind",
        subject_kind,
    ]
    if task_ref:
        argv.extend(["--task-ref", task_ref])
    if args.verdict:
        argv.extend(["--verdict", args.verdict])
    if args.verdict_decision:
        argv.extend(["--verdict-decision", args.verdict_decision])
    return argv


def _run_local_close_check(
    workspace_root: Path, args: argparse.Namespace
) -> tuple[int, dict[str, Any]]:
    """Invoke ``close-check --json`` and map its ``ready`` flag to exit code."""
    lifecycle_pkg = Path(__file__).resolve().parent.parent
    task_ref = args.task_ref or _read_active_task_ref(workspace_root)
    argv = [sys.executable, str(lifecycle_pkg), "close-check", "--json"]
    if task_ref:
        argv.extend(["--task-ref", task_ref])
    if args.allow_no_active_task:
        argv.append("--allow-no-active-task")
    proc = _common.run_subprocess(argv, cwd=str(workspace_root))
    return _close_check_result(proc, enforced=False)


def _close_check_result(
    proc: subprocess.CompletedProcess[str], *, enforced: bool
) -> tuple[int, dict[str, Any]]:
    if not proc.stdout.strip():
        return proc.returncode or 2, {
            "ok": False,
            "error": "close_check_no_output",
            "delegated_exit_code": proc.returncode,
        }
    try:
        close_receipt = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return (proc.returncode if enforced and proc.returncode else 2), {
            "ok": False,
            "error": "close_check_malformed_json",
            "delegated_exit_code": proc.returncode,
        }
    close_data = (
        close_receipt.get("data") if enforced and isinstance(close_receipt, dict) else close_receipt
    )
    if not isinstance(close_data, dict):
        return proc.returncode or 2, {
            "ok": False,
            "ready": False,
            "error": "close_check_invalid_receipt",
            "delegated_exit_code": proc.returncode,
            "close_check": close_receipt,
        }

    if enforced:
        ready = (
            proc.returncode == 0
            and close_receipt.get("ok") is True
            and close_data.get("ready_to_close") is True
        )
        exit_code = proc.returncode or int(not ready)
        delegated_exit_code = proc.returncode
        reason = close_data.get("error") or close_data.get("reason")
        reasons = close_data.get("failures") or ([reason] if reason else [])
        scope = close_receipt.get("scope")
        task_ref = scope.get("task_ref") if isinstance(scope, dict) else None
    else:
        ready = bool(close_data.get("ready"))
        exit_code = delegated_exit_code = int(not ready)
        reasons = close_data.get("reasons", [])
        task_ref = close_data.get("task_ref")

    receipt: dict[str, Any] = {
        "ok": ready,
        "ready": ready,
        "reasons": reasons,
        "next_command": close_data.get("next_command"),
        "findings_open": close_data.get("findings_open"),
        "mergeable": close_data.get("mergeable"),
        "delegated_exit_code": delegated_exit_code,
        "close_check": close_receipt,
    }
    if task_ref:
        receipt["task_ref"] = task_ref
    return exit_code, receipt


def _build_close_check_argv(
    args: argparse.Namespace, workspace_root: Path
) -> list[str]:
    # ``--workspace-root`` is a *parent* flag on the real adapter
    # (registered before ``add_subparsers``); positioning it after the
    # subcommand exits 2.
    argv: list[str] = [
        "--workspace-root",
        str(workspace_root),
        "integrity-check",
        "--kind",
        "close",
    ]
    if args.task_ref is not None:
        argv.extend(["--task-ref", args.task_ref])
    if args.enforce:
        argv.append("--enforce")
    if args.allow_no_active_task:
        argv.append("--allow-no-active-task")
    if args.require_fresh_tests:
        argv.append("--require-fresh-tests")
    if args.current_commit_sha:
        argv.extend(["--current-commit-sha", args.current_commit_sha])
    return argv


def _parse_review_run_args(
    command: str, argv: list[str]
) -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(prog=f"lifecycle {command}", add_help=False)
    parser.add_argument("--json", dest="emit_json", action="store_true", default=False)
    parser.add_argument("--task-ref", dest="task_ref", default=None)
    parser.add_argument("--mode", "--review-mode", dest="review_mode", default=None)
    parser.add_argument("--review-run-id", dest="review_run_id", default=None)
    parser.add_argument("--session", dest="session", default=None)
    parser.add_argument("--subject-path", dest="subject_path", default=None)
    parser.add_argument("--subject-kind", dest="subject_kind", default=None)
    parser.add_argument("--verdict", dest="verdict", default=None)
    parser.add_argument("--verdict-decision", dest="verdict_decision", default=None)
    if command == "handoff-review-run":
        parser.add_argument("--doc", dest="doc", default=None)
    else:
        parser.set_defaults(doc=None)
    return parser.parse_known_args(argv)


def _parse_handoff_set_args(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(prog="lifecycle handoff-set", add_help=False)
    parser.add_argument("--json", dest="emit_json", action="store_true", default=False)
    parser.add_argument("--task-ref", dest="task_ref", default=None)
    parser.add_argument("--status", dest="status", default=None)
    return parser.parse_known_args(argv)


def _build_handoff_set_argv(
    args: argparse.Namespace, workspace_root: Path
) -> list[str]:
    """Compose the status-only ``set`` argv (``wb stop`` routes through here).

    ``--workspace-root`` is a *parent* flag on the real adapter (registered
    before ``add_subparsers``) so it must precede the subcommand.
    """
    argv: list[str] = [
        "--workspace-root",
        str(workspace_root),
        "set",
        "--status-only",
    ]
    task_ref = args.task_ref or _read_active_task_ref(workspace_root)
    if task_ref:
        argv.extend(["--task-ref", task_ref])
    if args.status:
        argv.extend(["--status", args.status])
    return argv


def _parse_close_check_args(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(
        prog="lifecycle handoff-close-check", add_help=False
    )
    parser.add_argument("--json", dest="emit_json", action="store_true", default=False)
    parser.add_argument("--task-ref", dest="task_ref", default=None)
    parser.add_argument("--enforce", action="store_true", default=False)
    parser.add_argument(
        "--allow-no-active-task",
        dest="allow_no_active_task",
        action="store_true",
        default=False,
    )
    parser.add_argument(
        "--require-fresh-tests",
        dest="require_fresh_tests",
        action="store_true",
        default=False,
    )
    parser.add_argument("--current-commit-sha", dest="current_commit_sha", default=None)
    return parser.parse_known_args(argv)


def run(command: str, argv: list[str]) -> int:
    if command in REVIEW_MODE_BY_COMMAND:
        args, passthrough = _parse_review_run_args(command, argv)
        if args.review_mode is not None and args.review_mode not in REVIEW_MODES:
            receipt = {
                "ok": False,
                "command": command,
                "delegation_mode": "shell_out",
                "delegated_to": DELEGATED_TO_TEMPLATES[command],
                "delegated_exit_code": None,
                "events": [],
                "error": "review_mode_invalid",
                "review_mode": args.review_mode,
                "allowed_review_modes": sorted(REVIEW_MODES),
            }
            _common.emit(receipt)
            return 2

    workspace_root = _common.repo_root()
    if workspace_root is None:
        receipt = {
            "ok": False,
            "command": command,
            "delegation_mode": "shell_out",
            "delegated_to": DELEGATED_TO_TEMPLATES[command],
            "delegated_exit_code": None,
            "events": [],
            "error": "not_in_git_repo",
        }
        _common.emit(receipt)
        return 2

    try:
        if command == "handoff-close-check":
            args, passthrough = _parse_close_check_args(argv)
            delegated_to = (
                _ENFORCED_CLOSE_TARGET if args.enforce else DELEGATED_TO_TEMPLATES[command]
            )
            try:
                handoff_bin = _common.resolve_handoff_cli_bin(workspace_root)
                if passthrough:
                    sys.stderr.write(
                        f"{command}: ignoring unknown passthrough args: {passthrough!r}\n"
                    )
                if args.enforce:
                    native_argv = _build_close_check_argv(args, workspace_root)
                    proc = _common.run_handoff_subprocess(
                        workspace_root, [handoff_bin, *native_argv], cwd=str(workspace_root)
                    )
            except ValueError as exc:
                receipt = {
                    "ok": False,
                    "command": command,
                    "delegation_mode": "shell_out",
                    "delegated_to": delegated_to,
                    "delegated_exit_code": None,
                    "events": [],
                    "error": "handoff_cli_unavailable",
                    "message": str(exc),
                }
                sys.stderr.write(f"{command}: {exc}\n")
                _common.emit(receipt)
                return 127

            if args.enforce:
                exit_code, close_payload = _close_check_result(proc, enforced=True)
            else:
                exit_code, close_payload = _run_local_close_check(workspace_root, args)
            receipt = {
                "command": command,
                "delegation_mode": "shell_out" if args.enforce else "local_close_check",
                "delegated_to": delegated_to,
                "events": [f"{command}_delegated"],
                **close_payload,
            }
            if not args.emit_json and not receipt.get("ok"):
                reasons = receipt.get("reasons") or []
                sys.stderr.write(
                    f"{command}: NOT READY: {', '.join(reasons)}\n"
                )
            _common.emit(receipt)
            return exit_code
        elif command == "handoff-set":
            args, passthrough = _parse_handoff_set_args(argv)
            base_argv = _build_handoff_set_argv(args, workspace_root)
        else:
            base_argv = _build_review_run_argv(command, args, workspace_root)

        full_cmd = [_common.mcp_handoff_bin(), *base_argv, *passthrough]
        proc = _common.run_subprocess(full_cmd)

        receipt = {
            "ok": proc.returncode == 0,
            "command": command,
            "delegation_mode": "shell_out",
            "delegated_to": DELEGATED_TO_TEMPLATES[command],
            "delegated_exit_code": proc.returncode,
            "delegated_stdout_summary": _summarize(proc.stdout),
            "events": [f"{command}_delegated"],
        }
        _common.emit(receipt)
        return 0 if proc.returncode == 0 else proc.returncode
    except (CwdTaskLookupError, _common.WorkspaceSummaryRenderError) as exc:
        receipt = {
            "ok": False,
            "command": command,
            "delegation_mode": "shell_out",
            "delegated_to": DELEGATED_TO_TEMPLATES[command],
            "delegated_exit_code": None,
            "events": [],
            "message": str(exc),
        }
        if isinstance(exc, CwdTaskLookupError):
            receipt["error"] = exc.probe_error
            if exc.candidates:
                receipt["known_task_refs"] = list(exc.candidates)
        else:
            receipt["error"] = exc.code
            if exc.probe_error is not None:
                receipt["probe_error"] = exc.probe_error
        sys.stderr.write(f"{command}: {exc}\n")
        _common.emit(receipt)
        return 2
