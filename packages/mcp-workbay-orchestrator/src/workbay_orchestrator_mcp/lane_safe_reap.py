"""Task-scoped merged-lane reap preflight and structured retirement results."""

from __future__ import annotations

import os
import re
import subprocess
from collections.abc import Callable, Mapping
from contextvars import copy_context
from dataclasses import dataclass
from functools import partial
from inspect import signature
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

from workbay_handoff_mcp.git_merge import is_ancestor_in_repo
from workbay_protocol.cli_contract import ExitCode

from .lanes_support import TERMINAL_LANE_STATUSES

SafeReapOutcome = Literal["ok", "degraded", "validation_error", "fault"]
SAFE_REAP_EXIT_CODES: Mapping[SafeReapOutcome, ExitCode] = MappingProxyType(
    {
        "ok": ExitCode.OK,
        "degraded": ExitCode.DEGRADED,
        "validation_error": ExitCode.USAGE,
        "fault": ExitCode.INTERNAL,
    }
)

_SOURCE = "workbay lane reap"
# `git show-ref --exists`, which tells a missing branch from an unreadable one, first shipped in Git 2.43.
MIN_GIT_VERSION: tuple[int, int] = (2, 43)
_PAGE_SIZE = 50
_PREVIEW_OUTCOMES = {"would_retire", "would_reclaim"}
_APPLIED_OUTCOMES = {"retired", "reclaimed"}
_ABSENT_OUTCOMES = {"already_retired", "already_absent", "already_reaped", "worktree_absent"}
_GUARD_OUTCOMES = {
    "authority_mismatch",
    "branch_not_merged",
    "coordination_retirement_held",
    "dirty",
    "held",
    "lane_not_found",
    "live_owner",
    "not_terminal",
    "ref_lock_busy",
    "review_hold",
    "row_changed_after_close",
    "tip_moved_after_bundle",
    "tip_moved_after_close",
}
_PEER_LOCK_DETAILS = {
    "branch_open_lock_held",
    "lane_custody_lock_busy",
    "lock_held",
    "mutation_lock_held",
    "worker_lock_held",
}


@dataclass(frozen=True, slots=True)
class SafeReapExecution:
    outcome: SafeReapOutcome
    payload: Mapping[str, Any]
    exit_code: ExitCode


@dataclass(frozen=True, slots=True)
class _PreflightRefusal:
    reason: str
    degraded: bool = False


def _execution(outcome: SafeReapOutcome, payload: Mapping[str, Any]) -> SafeReapExecution:
    return SafeReapExecution(outcome, payload, SAFE_REAP_EXIT_CODES[outcome])


def _validation_error(code: str, message: str) -> SafeReapExecution:
    return _execution(
        "validation_error",
        {"ok": False, "source": _SOURCE, "error": {"kind": "usage", "code": code, "message": message}},
    )


def _git_probe(
    argv: list[str], *, timeout: float = 5, stdout: int = subprocess.DEVNULL
) -> subprocess.CompletedProcess[str] | None:
    from workbay_handoff_mcp.shared_write_context import assert_no_write_lock_held

    assert_no_write_lock_held("subprocess")
    env = {
        "PATH": os.environ.get("PATH", os.defpath),
        "LC_ALL": "C",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_GRAFT_FILE": os.devnull,
        "GIT_NO_REPLACE_OBJECTS": "1",
        "GIT_NO_LAZY_FETCH": "1",
        "GIT_ALLOW_PROTOCOL": "",
        "GIT_TERMINAL_PROMPT": "0",
    }
    try:
        return subprocess.run(
            ["git", "--no-optional-locks", *argv[1:]],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=timeout,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired, ValueError):
        return None


def parse_git_version(text: str | None) -> tuple[int, int] | None:
    """Return ``(major, minor)`` from ``git --version`` output, or None when it does not parse."""
    if not isinstance(text, str):
        return None
    match = re.match(r"git version (\d+)\.(\d+)", text)
    return (int(match.group(1)), int(match.group(2))) if match else None


def _unsupported_git_version(payload: dict[str, Any]) -> SafeReapExecution | None:
    # Read once per run, before any lane is listed; an unreadable version is not a refusal.
    probe = _git_probe(["git", "--version"], stdout=subprocess.PIPE)
    if probe is None or probe.returncode != 0:
        return None
    version = parse_git_version(probe.stdout)
    if version is None or version >= MIN_GIT_VERSION:
        return None
    found = f"{version[0]}.{version[1]}"
    required = f"{MIN_GIT_VERSION[0]}.{MIN_GIT_VERSION[1]}"
    payload["ok"] = False
    payload["degraded"] = True
    payload["failed"] = [{"reason": "git_version_unsupported"}]
    payload["error"] = {
        "kind": "precondition",
        "code": "git_version_unsupported",
        "found": found,
        "required": required,
        "message": (
            f"Git {found} is installed but the merged-only reap needs Git {required} or later, "
            "because it relies on git show-ref --exists."
        ),
    }
    return _execution("degraded", payload)


def _local_ref(branch: str) -> str:
    return branch if branch.startswith("refs/heads/") else f"refs/heads/{branch}"


def _git_is_ancestor(root: Path, branch: str, integration_ref: str) -> bool | None:
    ref = _local_ref(branch)
    integration = integration_ref if integration_ref.startswith("refs/") else _local_ref(integration_ref)
    # Require exact refs before merge-base, which otherwise resolves ambiguous revision spellings.
    exact = _git_probe(["git", "-C", str(root), "show-ref", "--verify", "--quiet", "--", ref, integration])
    if exact is None or exact.returncode != 0:
        return None
    ancestry = is_ancestor_in_repo(root, ref, integration, runner=_git_probe)
    return ancestry if isinstance(ancestry, bool) else None


def _branch_present(root: Path, branch: str) -> bool | None:
    # --exists distinguishes a missing ref (2) from an unreadable one (1).
    present = _git_probe(["git", "-C", str(root), "show-ref", "--exists", _local_ref(branch)])
    return {0: True, 2: False}.get(present.returncode) if present is not None else None


def _worktree_present(path: str | None) -> bool | None:
    if path is None:
        return False
    try:
        Path(path).lstat()
    except FileNotFoundError:
        return False
    except (OSError, ValueError):
        return None
    return True


def _lane_rows(
    list_lanes: Callable[..., Mapping[str, Any]], task_ref: str, max_lanes: int
) -> tuple[list[Mapping[str, Any]], bool, str | None]:
    rows: list[Mapping[str, Any]] = []
    while len(rows) < max_lanes:
        remaining = max_lanes - len(rows)
        limit = min(_PAGE_SIZE, remaining)
        pagination = {"offset": len(rows)} if rows else {}
        page = list_lanes(task_ref=task_ref, status="all", limit=limit, **pagination)
        if page.get("ok", True) is not True:
            return [], bool(rows), page.get("error_kind") or "lane_list_failed"
        batch = page["lanes"]
        if not isinstance(batch, list) or any(not isinstance(row, Mapping) for row in batch):
            raise TypeError("Invalid lane list")
        rows.extend(batch[:remaining])
        has_more = bool(page.get("has_more")) or len(batch) > remaining
        if has_more and (not batch or len(rows) == max_lanes):
            return rows, True, None
        if not has_more:
            return rows, False, None
    return rows, False, None


def _retire_reason(result: Mapping[str, Any], outcome: str) -> str:
    if outcome and outcome not in {"error", "failed", "refused", "skipped"}:
        return outcome
    for field in ("reason", "error_kind", "worktree_reclaim", "detail"):
        value = result.get(field)
        if isinstance(value, str) and value.isidentifier():
            return value
    error = result.get("error")
    if isinstance(error, Mapping):
        value = error.get("code") or error.get("kind")
        if isinstance(value, str) and value.isidentifier():
            return value
    return outcome or "retire_failed"


def _record_retirement(
    payload: dict[str, Any], lane: dict[str, Any], result: Mapping[str, Any], *, apply: bool
) -> None:
    outcome = result.get("outcome")
    outcome = outcome if isinstance(outcome, str) else ""
    reason = _retire_reason(result, outcome)
    deleted = apply and result.get("branch_deleted") is True
    if deleted:
        payload["deleted_branches"].append(lane["branch"])
    entry = {**lane, "outcome": outcome or reason}
    if apply:
        for key in ("bundle_path", "bundle_tip_sha", "worktree_reclaim"):
            value = result.get(key)
            if isinstance(value, str) and value:
                entry[key] = value
        entry["branch_deleted"] = deleted
    if result.get("cleanup_pending"):
        payload["failed"].append({**entry, "reason": "cleanup_pending"})
    elif reason in _ABSENT_OUTCOMES:
        payload["skipped"].append({**entry, "reason": "already_reaped"})
    elif reason in _PEER_LOCK_DETAILS or reason in {"refused_lock_held", "refused_lock_unavailable"}:
        detail = result.get("detail") or result.get("worktree_reclaim_detail")
        lock_code = detail.partition(":")[0] if isinstance(detail, str) else ""
        if lock_code in _PEER_LOCK_DETAILS or (reason in _PEER_LOCK_DETAILS and not lock_code):
            payload["skipped"].append({**entry, "reason": reason, "detail": detail})
            payload["degraded"] |= result.get("worktree_reclaim") == "reclaimed"
        else:
            payload["failed"].append(
                {**entry, "reason": lock_code if lock_code.isidentifier() else reason, "detail": detail}
            )
    elif reason in _GUARD_OUTCOMES or reason.startswith("refused_"):
        payload["skipped"].append({**entry, "reason": reason})
        if result.get("worktree_reclaim") == "reclaimed" or reason.endswith(
            ("_unknown", "_unavailable", "_unresolved", "_timeout")
        ):
            payload["degraded"] = True
    elif (
        apply
        and result.get("ok") is not False
        and result.get("dry_run") is not True
        and outcome not in _PREVIEW_OUTCOMES
        and (outcome in _APPLIED_OUTCOMES or result.get("ok") is True)
    ):
        payload["reaped"].append(entry)
    elif (
        not apply
        and result.get("ok") is not False
        and result.get("eligible") is not False
        and (
            outcome in _PREVIEW_OUTCOMES
            or result.get("ok") is True
            and (result.get("dry_run") is True or result.get("eligible") is True)
        )
    ):
        payload["would_reap"].append({**entry, "would_delete_branch": result.get("would_delete_branch") is True})
    else:
        payload["failed"].append({**entry, "reason": reason})


def _with_workspace(workspace_root: Path, fn: Callable[..., Mapping[str, Any]], **kwargs: Any) -> Mapping[str, Any]:
    from workbay_handoff_mcp.config import RuntimeConfig
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError, configure_runtime, get_runtime_config

    try:
        runtime = get_runtime_config()
    except RuntimeNotConfiguredError:
        context = copy_context()
        context.run(configure_runtime, RuntimeConfig.for_workspace(workspace_root))
        return context.run(fn, **kwargs)
    if runtime.workspace_root.resolve() != workspace_root:
        return {"ok": False, "error_kind": "workspace_root_mismatch"}
    return fn(**kwargs)


def _default_list(**kwargs: Any) -> Mapping[str, Any]:
    from .lanes import manage_worktree_lane

    return manage_worktree_lane(operation="list", **kwargs)


def _default_retire(*, integration_ref: str, **kwargs: Any) -> Mapping[str, Any]:
    from .lanes import manage_worktree_lane

    return manage_worktree_lane(operation="retire", integration_ref=integration_ref, **kwargs)


def _lane_refusal(
    workspace_root: Path,
    resolved_root: Path,
    integration_ref: str,
    branch: str | None,
    path: str | None,
    is_ancestor: Callable[[Path, str, str], bool | None],
) -> _PreflightRefusal | None:
    if path is not None:
        try:
            target = Path(path).resolve()
            cwd = Path.cwd()
        except (OSError, ValueError, RuntimeError):
            return _PreflightRefusal("worktree_probe_failed", degraded=True)
        if target == resolved_root:
            return _PreflightRefusal("refused_repo_root")
        if cwd.is_relative_to(target):
            return _PreflightRefusal("refused_cwd_worktree")

    if branch is not None and branch.removeprefix("refs/heads/").startswith("-"):
        return _PreflightRefusal("invalid_branch")
    ancestry = is_ancestor(workspace_root, branch, integration_ref) if branch is not None else None
    if ancestry is True:
        return None
    if ancestry is False:
        return _PreflightRefusal("branch_not_merged")

    # Recorded tip SHAs are historical. Absence requires live ref and filesystem probes.
    present = _branch_present(workspace_root, branch) if branch is not None else False
    tree_present = _worktree_present(path)
    if present is False and tree_present is False:
        return _PreflightRefusal("already_reaped")
    return _PreflightRefusal("merge_ancestry_unproven", degraded=present is not False or tree_present is None)


def run_lane_safe_reap(
    *,
    workspace_root: Path,
    merged_only: bool,
    task_ref: str | None,
    lane_id: str | None = None,
    apply: bool = False,
    list_lanes_fn: Callable[..., Mapping[str, Any]] | None = None,
    retire_lane_fn: Callable[..., Mapping[str, Any]] | None = None,
    is_ancestor_fn: Callable[[Path, str, str], bool | None] | None = None,
    integration_ref: str = "main",
    max_lanes: int = 50,
) -> SafeReapExecution:
    """Preview or retire scoped lanes through the custody engine."""
    if merged_only is not True:
        return _validation_error("merged_only_required", "--merged-only is required.")
    if not isinstance(task_ref, str) or not str.strip(task_ref):
        return _validation_error("task_ref_required", "--task-ref is required.")
    if lane_id is not None and (not isinstance(lane_id, str) or not str.strip(lane_id)):
        return _validation_error("blank_lane_id", "--lane-id must be non-blank when provided.")
    if type(max_lanes) is not int or not 1 <= max_lanes <= 200:
        return _validation_error("invalid_max_lanes", "max_lanes must be an integer from 1 to 200.")

    scoped_task_ref = str.strip(task_ref)
    payload: dict[str, Any] = {
        "ok": True,
        "source": _SOURCE,
        "task_ref": scoped_task_ref,
        "merged_only": True,
        "applied": False,
        "degraded": False,
        "candidates_count": 0,
        "reaped": [],
        "would_reap": [],
        "deleted_branches": [],
        "skipped": [],
        "failed": [],
    }
    try:
        payload["applied"] = bool(apply)
        refused = _unsupported_git_version(payload)
        if refused is not None:
            return refused
        resolved_root = workspace_root.resolve()
        if list_lanes_fn is None:
            list_lanes_fn = partial(_with_workspace, resolved_root, _default_list)
        supports_merged_only = True
        if retire_lane_fn is None:
            retire_lane_fn = partial(_with_workspace, resolved_root, _default_retire, integration_ref=integration_ref)
        else:
            try:
                signature(retire_lane_fn).bind_partial(merged_only=True)
            except (TypeError, ValueError):
                supports_merged_only = False
        is_ancestor = _git_is_ancestor if is_ancestor_fn is None else is_ancestor_fn

        rows, truncated, list_error = _lane_rows(list_lanes_fn, scoped_task_ref, max_lanes)
        if list_error:
            payload["failed"].append({"reason": list_error})
        if truncated:
            payload["truncated"] = True
            payload["degraded"] = True

        seen: set[str] = set()
        for row in rows:
            row_id = row.get("lane_id")
            if row.get("task_ref") != scoped_task_ref or (lane_id is not None and row_id != lane_id):
                continue
            if not isinstance(row_id, str) or not row_id or row_id.strip() != row_id:
                payload["failed"].append({"reason": "invalid_registry_lane_id"})
                continue
            if row_id in seen:
                payload["truncated"] = True
                payload["degraded"] = True
                continue
            seen.add(row_id)
            payload["candidates_count"] = len(seen)
            status = row.get("status")
            if not isinstance(status, str) or status not in TERMINAL_LANE_STATUSES:
                payload["skipped"].append(
                    {"lane_id": row_id, "task_ref": scoped_task_ref, "reason": "non_terminal_status"}
                )
                continue
            branch = row.get("branch")
            path = row.get("worktree_path")
            if (branch is not None and not isinstance(branch, str)) or (path is not None and not isinstance(path, str)):
                payload["failed"].append({"lane_id": row_id, "reason": "invalid_registry_lane"})
                continue
            branch = (branch or "").strip() or None
            path = (path or "").strip() or None
            lane = {"lane_id": row_id, "task_ref": scoped_task_ref, "branch": branch, "worktree_path": path}
            refusal = _lane_refusal(workspace_root, resolved_root, integration_ref, branch, path, is_ancestor)
            if refusal is not None:
                payload["skipped"].append({**lane, "reason": refusal.reason})
                payload["degraded"] |= refusal.degraded
                continue
            if not supports_merged_only:
                payload["failed"].append({**lane, "reason": "merged_only_retire_unavailable"})
                continue
            result = retire_lane_fn(
                task_ref=scoped_task_ref,
                lane_id=row_id,
                apply=payload["applied"],
                delete_merged_branch=True,
                merged_only=True,
            )
            _record_retirement(payload, lane, result, apply=payload["applied"])

        if lane_id is not None and not seen and not list_error:
            reason = "lane_search_incomplete" if payload.get("truncated") else "lane_not_found"
            payload["skipped"].append({"lane_id": lane_id, "reason": reason})
        payload["degraded"] = bool(payload["degraded"] or payload["failed"])
        return _execution("degraded" if payload["degraded"] else "ok", payload)
    except Exception as exc:  # noqa: BLE001 — never-raise surface
        payload.update(ok=False, error={"kind": "internal", "type": type(exc).__name__})
        return _execution("fault", payload)
