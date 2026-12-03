"""Projection adapter wrapper (internal).

Mirrors a lifecycle-runner decision into the handoff DB via
``mcp-workbay-handoff event record``. When the adapter is unavailable
the call must spool the payload to
``.task-state/pending-workflow-events.jsonl`` so a later
``make project-events-replay`` can retry it. Adapter failure never
blocks the primary git operation.

Status mapping:

* ``synced`` — state sync requires a correlated native task-row and atomic
  event receipt. Legacy decision/test projection requires exit 0 and no loud
  ``ok:false`` envelope. A zero-exit ``ok:false`` is treated as a rejection,
  not a sync — see :func:`_rejection_data`. The returned id is the one
  parsed out of the CLI's JSON response when present, otherwise the
  supplied ``decision_id`` (caller-id fallback matches the
  skill-broadcast wrapper).
* ``spooled`` — the CLI ran and rejected the payload (any non-zero
  returncode that is *not* a CLI-unreachable signal). The payload is
  appended to the pending-events spool so a later replay can retry,
  and the receipt surfaces the loud failure to the operator.
* ``pending`` — the CLI could not be invoked at all (missing binary
  or timeout). The payload is still spooled, but the receipt routes
  the case as a transient unreachability rather than a contract
  rejection.
* ``dropped`` — the adapter failed *and* the spool could not park the
  event: the live spool is at its hard byte limit and the dead-letter
  sink is also full, so the load-shedding last resort discarded it. No
  replay will recover it; the receipt reports ``dropped`` (never a false
  ``spooled``/``pending``) and a loud stderr line demands operator action.
* ``error`` — the caller passed a malformed payload (e.g. empty
  ``decision_id``); short-circuits before the adapter is touched.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from subprocess import CompletedProcess
from typing import Any
from uuid import uuid4

import projection_queue
import resolver
from handlers import _common

# Returncodes that ``run_subprocess`` synthesises when the CLI cannot be
# invoked at all (missing binary -> 127, timeout -> 124). Anything else
# non-zero means the CLI ran and rejected the payload.
_CLI_UNREACHABLE_RETURNCODES = frozenset({124, 127})


def _classify_returncode(returncode: int) -> str:
    """Map a ``run_subprocess`` returncode to a projection status.

    Returns ``"synced"`` on success, ``"pending"`` when the CLI was
    unreachable, and ``"spooled"`` when the CLI ran but rejected the
    payload. internal introduces the ``spooled`` split so
    operator-visible receipts distinguish loud rejections from
    transient unreachability.
    """
    if returncode == 0:
        return "synced"
    # A negative returncode means run_subprocess's child was killed by a signal
    # (SIGKILL/OOM -> -9, SIGTERM -> -15): genuine unreachability, not a logical
    # ok:false rejection, so it must feed the breaker the same as 124/127.
    if returncode < 0 or returncode in _CLI_UNREACHABLE_RETURNCODES:
        return "pending"
    return "spooled"


def _rejection_data(stdout: str) -> dict[str, Any] | None:
    """Return the ``data`` block of an ``ok:false`` envelope, else None.

    A rejected write — e.g. ``set`` refusing an insert for a missing objective,
    or an update that needs an ``expected_revision`` — can be accompanied by a
    non-zero CLI exit. Returns the rejection's ``data`` dict (possibly empty)
    when ``stdout`` decodes to a dict carrying an explicit ``ok == False``;
    returns ``None`` on a non-rejection (``ok`` truthy or absent), non-dict, or
    unparseable output (e.g. a bare ``echo ok`` from a stub) so only a clearly
    rejected envelope affects the status. Callers inspect the returned
    ``data`` (e.g. ``current_revision``) to tell a retryable CAS rejection from
    a real one.
    """
    try:
        parsed = json.loads(stdout)
    except (json.JSONDecodeError, ValueError):
        return None
    if not isinstance(parsed, dict) or parsed.get("ok") is not False:
        return None
    data = parsed.get("data")
    return data if isinstance(data, dict) else {}


def _task_ambiguity_failure(
    proc: CompletedProcess[str],
    rejection: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Promote an explicit task selection refusal above exit-code heuristics."""
    reason = projection_queue.AMBIGUOUS_ACTIVE_TASK
    if proc.returncode < 0:
        return None
    if rejection is None:
        ambiguous = proc.returncode > 0 and projection_queue.is_active_task_ambiguity(proc.stderr or "")
    else:
        error = rejection.get("error")
        kind = rejection.get("error_kind") or rejection.get("error_code")
        if isinstance(error, dict):
            kind = error.get("kind") or kind
        ambiguous = kind == reason or (
            kind is None and isinstance(error, str) and projection_queue.is_active_task_ambiguity(error)
        )
    if not ambiguous:
        return None
    return {
        "returncode": proc.returncode,
        "rejection": rejection,
        "reason": reason,
        "hint": projection_queue.AMBIGUOUS_ACTIVE_TASK_HINT,
    }


def _spool(repo_root: Path, payload: dict[str, Any]) -> bool:
    # The circuit breaker gates *commands* at preflight; it must never divert the
    # in-flight event away from the durable spool here. Dead-lettering on
    # breaker-open silently lost replayable events (the dead-letter sink has no
    # replay-back path) and, with the default failure threshold of 1, the very
    # first failed projection dead-lettered its own payload. The hard byte limit
    # is the only legitimate drop boundary (bounded disk); every other event
    # spools for a later ``project-events-replay`` to drain.
    #
    # Returns False only when ``spool_append`` SHED the event — live spool at its
    # hard byte limit AND the dead-letter sink also full (the load-shedding last
    # resort). The event is then dropped, not parked, so callers must not report
    # it as durably ``spooled``/``pending``.
    failure = payload.get("projection_failure", {})
    if isinstance(failure, dict) and failure.get("reason") == projection_queue.AMBIGUOUS_ACTIVE_TASK:
        sys.stderr.write(f"{failure['reason']}: {failure['hint']}\n")
    repo_root = resolver.canonical_workspace_root(repo_root) or repo_root
    return projection_queue.spool_append(
        repo_root,
        payload,
        reason="projection_spool_hard_limit",
    )


def _warn_shed(repo_root: Path, kind: str) -> None:
    """Emit one loud line when a projection event is shed (dropped, not parked)."""
    sys.stderr.write(
        f"projection event kind={kind!r} was SHED (dropped): the live projection "
        "spool and the dead-letter sink are both at their hard byte limit, so it "
        "could not be durably queued and no replay will recover it. Quarantine/"
        "drain the projection spool to restore durability. Operator action "
        "required.\n"
    )


def project_decision(
    repo_root: Path,
    *,
    decision_id: str,
    rationale: str,
    session: str,
    task_ref: str | None = None,
) -> tuple[str, str | None]:
    """Project a decision event into the handoff DB.

    Returns ``(status, returned_id)``. ``status`` is one of
    ``"synced"``, ``"spooled"``, ``"pending"``, or ``"error"``.
    ``returned_id`` is the decision id reported by the adapter (or the
    supplied ``decision_id`` when the adapter response is unparseable
    on a zero-exit invocation), and ``None`` when the call was spooled,
    pending, or rejected.
    """
    if not decision_id or not session:
        return "error", None

    worktree_branch = resolver.current_branch(repo_root)
    worktree_head = resolver.head_sha(repo_root)
    try:
        argv: list[str] = _common.handoff_command_argv(
            repo_root,
            "event",
            "--event-kind", "decision",
            "--session", session,
            "--decision", decision_id,
            "--rationale", rationale,
            *_common.worktree_write_context_argv(repo_root, task_ref=task_ref),
        )

        proc = _common.run_subprocess(argv, timeout=_common.handoff_timeout())
    except ValueError as exc:
        if getattr(exc, "code", None) not in ("native_runtime_unqualified", "native_runtime_unverified"):
            raise
        proc = _common.subprocess.CompletedProcess([], 127, stdout="", stderr=str(exc))
    status = _classify_returncode(proc.returncode)
    rejection = _rejection_data(proc.stdout)
    ambiguity = _task_ambiguity_failure(proc, rejection)
    # Same exit-0-on-rejection contract as project_state_sync: the CLI exits 0
    # even when ``record_event`` rejects the payload, so a zero-exit ``ok:false``
    # must spool rather than masquerade as a synced decision id.
    if ambiguity is not None or (status == "synced" and rejection is not None):
        status = "spooled"
    if status == "synced":
        projection_queue.record_projection_success(repo_root)
    elif status == "pending":
        # Only genuine CLI-unreachability (rc 124/127 -> "pending") feeds the
        # retry-storm breaker. A loud per-payload rejection ("spooled") means the
        # CLI is up and answering, so it must not trip the breaker and lock out
        # unrelated mutating commands; the event is spooled for replay either way.
        projection_queue.record_projection_failure(repo_root, returncode=proc.returncode)
    if status != "synced":
        spool_payload: dict[str, Any] = {
            "kind": "decision",
            "decision_id": decision_id,
            "rationale": rationale,
            "session": session,
        }
        if task_ref:
            spool_payload["task_ref"] = task_ref
        if worktree_branch:
            spool_payload["branch"] = worktree_branch
        if worktree_head:
            spool_payload["commit_sha"] = worktree_head
        if ambiguity is not None:
            spool_payload["projection_failure"] = ambiguity
        if not _spool(repo_root, spool_payload):
            _warn_shed(repo_root, "decision")
            return "dropped", None
        return status, None

    try:
        parsed = json.loads(proc.stdout)
    except (json.JSONDecodeError, ValueError):
        return "synced", decision_id

    candidate: Any = decision_id
    if isinstance(parsed, dict):
        data = parsed.get("data") if isinstance(parsed.get("data"), dict) else {}
        decision_obj = data.get("decision") if isinstance(data, dict) else None
        candidate = (
            (data.get("decision_id") if isinstance(data, dict) else None)
            or (decision_obj.get("id") if isinstance(decision_obj, dict) else None)
            or decision_id
        )
    return "synced", str(candidate)


def project_test_result(
    repo_root: Path,
    *,
    session: str,
    command: str,
    passed: bool,
    exit_code: int | None = None,
    result: str | None = None,
    task_ref: str | None = None,
) -> str:
    """Project a test_result event into the handoff DB.

    Mirrors :func:`project_decision`'s shell-out pattern: shells out to
    ``mcp-workbay-handoff event --event-kind test_result``. On adapter
    failure, spools a ``test_result`` payload to the pending file so a
    later ``project-events-replay`` can drain it. Returns ``"synced"``,
    ``"spooled"`` (CLI ran and rejected), or ``"pending"`` (CLI
    unreachable).
    """
    if not session or not command:
        return "error"
    worktree_branch = resolver.current_branch(repo_root)
    worktree_head = resolver.head_sha(repo_root)
    try:
        argv: list[str] = _common.handoff_command_argv(
            repo_root,
            "event",
            "--event-kind", "test_result",
            "--session", session,
            "--command", command,
            *_common.worktree_write_context_argv(repo_root, task_ref=task_ref),
        )
        if passed:
            argv.append("--passed")
        if exit_code is not None:
            argv.extend(["--exit-code", str(exit_code)])
        if result:
            argv.extend(["--result", result])

        proc = _common.run_subprocess(argv, timeout=_common.handoff_timeout())
    except ValueError as exc:
        if getattr(exc, "code", None) not in ("native_runtime_unqualified", "native_runtime_unverified"):
            raise
        proc = _common.subprocess.CompletedProcess([], 127, stdout="", stderr=str(exc))
    status = _classify_returncode(proc.returncode)
    rejection = _rejection_data(proc.stdout)
    ambiguity = _task_ambiguity_failure(proc, rejection)
    # Same exit-0-on-rejection contract as project_state_sync: a zero-exit
    # ``ok:false`` from ``record_event`` must spool rather than report synced.
    if ambiguity is not None or (status == "synced" and rejection is not None):
        status = "spooled"
    if status == "synced":
        projection_queue.record_projection_success(repo_root)
    elif status == "pending":
        # Only genuine CLI-unreachability (rc 124/127 -> "pending") feeds the
        # retry-storm breaker. A loud per-payload rejection ("spooled") means the
        # CLI is up and answering, so it must not trip the breaker and lock out
        # unrelated mutating commands; the event is spooled for replay either way.
        projection_queue.record_projection_failure(repo_root, returncode=proc.returncode)
    if status != "synced":
        spool_payload: dict[str, Any] = {
            "kind": "test_result",
            "session": session,
            "command": command,
            "passed": passed,
            "exit_code": exit_code,
            "result": result,
        }
        if task_ref:
            spool_payload["task_ref"] = task_ref
        # Persist actor provenance alongside the payload so replay can
        # re-issue the event with matching --branch/--commit-sha and
        # avoid the drift the online path already guards against.
        if worktree_branch:
            spool_payload["branch"] = worktree_branch
        if worktree_head:
            spool_payload["commit_sha"] = worktree_head
        if ambiguity is not None:
            spool_payload["projection_failure"] = ambiguity
        if not _spool(repo_root, spool_payload):
            _warn_shed(repo_root, "test_result")
            return "dropped"
    return status


def state_sync_receipt_matches(stdout: str, payload: dict[str, Any]) -> bool:
    """A sync acknowledges the native task row and its atomic event, never exit 0."""
    try:
        result = json.loads(stdout)
    except (json.JSONDecodeError, ValueError):
        return False
    if not isinstance(result, dict) or result.get("ok") is not True:
        return False
    data = result.get("data")
    if not isinstance(data, dict):
        return False
    active, lifecycle = data.get("active"), data.get("lifecycle_resource")
    if not isinstance(active, dict) or not isinstance(lifecycle, dict):
        return False
    if lifecycle.get("knowledge") != "observed" or type(lifecycle.get("sequence")) is not int:
        return False
    if (lifecycle["sequence"] <= 0 or type(lifecycle.get("inserted")) is not bool
            or not isinstance(lifecycle.get("event_id"), str)
            or re.fullmatch(r"sha256:[0-9a-f]{64}", lifecycle["event_id"]) is None):
        return False
    # A redelivery can arrive after a later mutation. Compare the original
    # retained snapshot, while leaving the public API's current active row intact.
    if data.get("idempotent") is True:
        active = lifecycle.get("snapshot")
        if not isinstance(active, dict):
            return False
    for field in ("task_ref", "target_branch", "target_worktree_path", "status"):
        if active.get(field) != payload.get(field):
            return False
    for field in ("objective", "task_plan_path"):
        if payload.get(field) is not None and active.get(field) != payload[field]:
            return False
    return type(active.get("revision")) is int and active["revision"] >= 0


def _state_sync_failure(proc: CompletedProcess[str]) -> dict[str, Any]:
    """Retain a typed failure without copying arbitrary stderr into the spool."""
    rejection = _rejection_data(proc.stdout)
    ambiguity = _task_ambiguity_failure(proc, rejection)
    if ambiguity is not None:
        return ambiguity
    failure = {
        "returncode": proc.returncode, "rejection": rejection,
        "reason": "native_rejected" if rejection is not None else "native_receipt_unconfirmed",
    }
    try:
        envelope = json.loads(proc.stdout)
    except (json.JSONDecodeError, ValueError):
        envelope = {}
    data = envelope.get("data") if isinstance(envelope, dict) else None
    lifecycle = data.get("lifecycle_resource") if isinstance(data, dict) else None
    if isinstance(lifecycle, dict) and lifecycle.get("knowledge") == "unknown":
        failure["reason"] = "lifecycle_resource_unknown"
        failure["lifecycle_resource"] = lifecycle
    if proc.returncode != 0 and rejection is None:
        failure["reason"] = "handoff_cli_unreachable" if _classify_returncode(proc.returncode) == "pending" else "handoff_cli_failed"
        for name in ("WriteActorAttributionError", "BranchMismatchError", "InvalidCommitShaError",
                     "WorktreeNotFoundError", "WriteLockHeldAcrossBlockingWorkError"):
            if name in proc.stderr:
                failure["error_class"] = name
                break
    return failure


def project_state_sync(
    repo_root: Path,
    *,
    task_ref: str,
    target_branch: str,
    target_worktree_path: str,
    task_plan_path: str | None,
    objective: str | None = None,
    status: str = "in_progress",
) -> str:
    """Project a handoff-state sync into the handoff DB.

    Shells out to ``mcp-workbay-handoff set`` with the git-derived task
    ref / branch / worktree path / plan path so the handoff state row
    follows the started task. ``objective`` is forwarded as ``--objective``
    so the very first ``set`` for a brand-new ``task_ref`` can INSERT the
    row — ``set_handoff_state`` rejects an insert with no objective, and
    a zero-exit rejection would otherwise be silently misclassified as
    ``synced`` (the row never lands). Falls back
    to spooling a ``state_sync`` payload to
    ``.task-state/pending-workflow-events.jsonl`` when the adapter is
    unavailable *or* returns a loud ``ok:false`` envelope. A rejection that
    reports ``current_revision`` is retried once with that expected revision.
    Returns
    ``"synced"``, ``"spooled"`` (CLI ran and rejected), or ``"pending"``
    (CLI unreachable).
    """
    repo_root = resolver.canonical_workspace_root(repo_root) or repo_root
    target_head = resolver.head_sha(Path(target_worktree_path))
    payload = {
        "kind": "state_sync", "task_ref": task_ref, "target_branch": target_branch,
        "target_worktree_path": target_worktree_path, "task_plan_path": task_plan_path,
        "objective": objective, "status": status, "branch": target_branch,
        "commit_sha": target_head, "event_id": "lifecycle-state-" + uuid4().hex,
        "staging_root": str(repo_root),
    }
    try:
        argv = _common.handoff_command_argv(
            repo_root,
            "set",
            "--task-ref", task_ref,
            "--target-branch", target_branch,
            "--target-worktree-path", target_worktree_path,
            "--status", status,
        )
        argv.extend(["--event-id", payload["event_id"]])
        if objective is not None:
            argv.extend(["--objective", objective])
        if task_plan_path:
            argv.extend(["--task-plan-path", task_plan_path])
        if target_branch:
            argv.extend(["--branch", target_branch])
        if target_head:
            argv.extend(["--commit-sha", target_head])

        proc = _common.run_handoff_subprocess(repo_root, argv, timeout=_common.handoff_timeout(), cwd=target_worktree_path)
        projection_status = _classify_returncode(proc.returncode)
        # A structured rejection can arrive with a non-zero exit. Inspect stdout
        # regardless of the returncode so an expected-revision rejection can still
        # retry once using the revision the CLI observed. A second rejection is a
        # real failure even if it reports another current_revision.
        rejection = _rejection_data(proc.stdout)
        if rejection is not None and _task_ambiguity_failure(proc, rejection) is None:
            current_revision = rejection.get("current_revision")
            if isinstance(current_revision, int) and not isinstance(current_revision, bool) and current_revision >= 0:
                retry_argv = [*argv, "--expected-revision", str(current_revision)]
                proc = _common.run_handoff_subprocess(repo_root, retry_argv, timeout=_common.handoff_timeout(), cwd=target_worktree_path)
                projection_status = _classify_returncode(proc.returncode)
                if _rejection_data(proc.stdout) is not None:
                    projection_status = "spooled"
            else:
                projection_status = "spooled"
    except ValueError as exc:
        if getattr(exc, "code", None) not in ("native_runtime_unqualified", "native_runtime_unverified"):
            raise
        proc = _common.subprocess.CompletedProcess([], 127, stdout="", stderr=str(exc))
        projection_status = "pending"
    if projection_status == "synced" and not state_sync_receipt_matches(proc.stdout, payload):
        projection_status = "spooled"
    if projection_status == "synced":
        projection_queue.record_projection_success(repo_root)
    else:
        failure = _state_sync_failure(proc)
        if failure["reason"] == projection_queue.AMBIGUOUS_ACTIVE_TASK:
            projection_status = "spooled"
        if projection_status == "pending":
            projection_queue.record_projection_failure(repo_root, returncode=proc.returncode)
        spooled = _spool(
            repo_root,
            {**payload, "projection_failure": failure},
        )
        if not spooled:
            _warn_shed(repo_root, "state_sync")
            return "dropped"
    return projection_status
