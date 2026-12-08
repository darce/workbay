#!/usr/bin/env python3
"""Block checklist glyph edits to archived task plans on protected branches."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

_CHECKBOX_LINE_RE = re.compile(r"^(\s*-\s*)\[( |x|X)\](\s+.*)$", re.MULTILINE)
_TASK_PLAN_MARKERS = ("/docs/tasks/", "/docs/epics/")
_TASK_PLAN_DIR_NAMES = frozenset({"tasks", "epics"})
# Bound every child process so a wedged git or handoff CLI cannot hang
# ``git commit``. The handoff CLI is a Python entry point (~2s warm), so it gets
# more headroom than git; a cold start must not trip the fail-open path.
_GIT_TIMEOUT_S = 5
_HANDOFF_TIMEOUT_S = 10


def _run(
    cmd: list[str], *, timeout: float, cwd: Path | None = None
) -> subprocess.CompletedProcess[str] | None:
    """Run ``cmd``; return None (after a stderr note) if it cannot run or finish.

    This file runs as a git pre-commit hook (``... || exit $?``), so an escaping
    exception refuses the commit with a traceback. A consumer repo, GUI git
    client, or stripped PATH may lack ``mcp-workbay-handoff`` (FileNotFoundError),
    and any child can hang (TimeoutExpired). The guard cannot decide in either
    case, so callers skip the check -- loudly, on stderr -- instead of crashing.
    """
    try:
        return subprocess.run(
            cmd,
            cwd=cwd,
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        sys.stderr.write(
            f"guard_archived_plan_checklist: could not run {cmd[0]} "
            f"({type(exc).__name__}: {exc}); skipping archived-plan check\n"
        )
        return None


def _is_task_plan_path(path: str) -> bool:
    """True for repo-root or nested docs/tasks|epics markdown plans.

    Staged paths from ``git diff --cached --name-only`` are repo-relative and
    have no leading slash, so a bare substring match against markers that
    include a leading slash misses plans at the repository root. Match on path
    segments instead so both ``docs/tasks/...`` and
    ``packages/*/docs/tasks/...`` are recognised without treating an unrelated
    path that merely contains those names as a substring as a plan.
    """
    if not path.endswith(".md"):
        return False
    parts = Path(path).parts
    for index in range(len(parts) - 1):
        if parts[index] == "docs" and parts[index + 1] in _TASK_PLAN_DIR_NAMES:
            return True
    return False


def _checklist_glyph_changes(before: str, after: str) -> bool:
    before_boxes = {m.group(0) for m in _CHECKBOX_LINE_RE.finditer(before)}
    after_boxes = {m.group(0) for m in _CHECKBOX_LINE_RE.finditer(after)}
    return before_boxes != after_boxes


def _task_ref_from_plan_path(path: str) -> str | None:
    name = Path(path).name
    if "-task-plan" not in name:
        return None
    # Plan filenames are "<TASK-REF>-<lowercase-descriptor-slug>-task-plan.md".
    # Task refs are UPPERCASE alnum/underscore/hyphen (grammar ^[A-Z][A-Z0-9_-]+$)
    # and the descriptor slug that follows is lowercase-kebab. Take the leading
    # run of non-lowercase segments as the full task ref. `split("-", 1)[0]`
    # collapsed "internal" to "WB", so the archive lookup
    # never matched and the guard was inert for every real hyphenated task ref.
    stem = name.split("-task-plan", 1)[0]
    ref_parts: list[str] = []
    for segment in stem.split("-"):
        if segment and not segment.islower():
            ref_parts.append(segment)
        else:
            break
    if not ref_parts:
        return None
    return "-".join(ref_parts).upper()


def _is_archived_task(repo: Path, task_ref: str) -> bool:
    proc = _run(
        [
            "mcp-workbay-handoff",
            "--workspace-root",
            str(repo),
            "archive",
            "--operation",
            "get",
            "--task-ref",
            task_ref,
        ],
        timeout=_HANDOFF_TIMEOUT_S,
    )
    if proc is None or proc.returncode != 0:
        return False
    try:
        payload = json.loads(proc.stdout)
    except (ValueError, json.JSONDecodeError):
        return False
    return isinstance(payload, dict) and payload.get("ok") is True


def scan_staged(repo: Path, branch: str) -> list[str]:
    if branch not in {"main", "master"}:
        return []
    proc = _run(
        ["git", "-C", str(repo), "diff", "--cached", "--name-only"],
        timeout=_GIT_TIMEOUT_S,
    )
    if proc is None:
        return []
    violations: list[str] = []
    for rel in proc.stdout.splitlines():
        if not _is_task_plan_path(rel):
            continue
        task_ref = _task_ref_from_plan_path(rel)
        if not task_ref or not _is_archived_task(repo, task_ref):
            continue
        show = _run(
            ["git", "-C", str(repo), "diff", "--cached", "--", rel],
            timeout=_GIT_TIMEOUT_S,
        )
        if show is None or not show.stdout:
            continue
        # crude split: use file at HEAD vs staged
        head = _run(
            ["git", "-C", str(repo), "show", f"HEAD:{rel}"],
            timeout=_GIT_TIMEOUT_S,
        )
        work = _run(
            ["git", "-C", str(repo), "show", f":{rel}"],
            timeout=_GIT_TIMEOUT_S,
        )
        if head is None or work is None:
            # Unreadable revision: skip rather than diff against "" and
            # misreport every checkbox in the plan as a glyph edit.
            continue
        before = head.stdout if head.returncode == 0 else ""
        after = work.stdout if work.returncode == 0 else ""
        if _checklist_glyph_changes(before, after):
            violations.append(rel)
    return violations


def _current_branch(repo: Path) -> str:
    """Return the current branch name, or empty string when git cannot answer.

    An unborn HEAD (repository first commit) makes ``rev-parse --abbrev-ref``
    exit non-zero. Returning empty keeps the guard from crashing the pre-commit
    hook; empty is not a protected branch, so scan_staged short-circuits.
    The same applies when git itself cannot be run or times out.
    """
    proc = _run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
        cwd=repo,
        timeout=_GIT_TIMEOUT_S,
    )
    if proc is None or proc.returncode != 0:
        return ""
    return proc.stdout.strip()


def main(argv: list[str] | None = None) -> int:
    repo = Path.cwd()
    branch = _current_branch(repo)
    hits = scan_staged(repo, branch)
    if hits:
        sys.stderr.write(
            "guard_archived_plan_checklist: refuse checklist edits to archived plan(s) on main: "
            + ", ".join(hits)
            + "\n"
        )
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
