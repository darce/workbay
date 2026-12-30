"""Read-only runtime oversight of cross-store state-machine invariants.

One dispatch subject (a task, its lane branch, and the passes that work it) is
recorded by several independent machines, each in its own store:

* ``handoff.db`` -- ``handoff_state``, ``worktree_lanes``, ``lane_completion_events``
  and ``decisions``;
* ``.task-state/offload-pass-*.json`` -- offload pass records;
* ``.task-state/remote-jobs/`` -- the remote job ledger;
* ``<git-common-dir>/workbay/review_cycle_ledger.json`` (flat, or the signed
  ``{"data": {...}, "sha256": ...}`` envelope the ledger writes) and
  ``<git-common-dir>/workbay/review_cycle_dispatch/*.json`` -- review-cycle
  reservations and their dispatch receipts;
* ``git for-each-ref refs/heads refs/archive`` -- live and archived lane branches.

Each machine is internally consistent, but when two stores disagree the
fail-closed guards downstream can strand a subject in an absorbing non-terminal
product state that no single machine will ever leave. This module composes the
stores on demand ([REF-09]: nothing is cached, nothing is mirrored) and checks
the cross-machine invariants ``INV-SM-01`` .. ``INV-SM-10`` structurally
([ARCH-13]), naming a responsible actor and a recovery step for each violation.

It is strictly read-only ([DATA-14]): SQLite is opened with ``mode=ro`` and
``PRAGMA query_only``; JSON receipts are opened ``O_NOFOLLOW`` as regular files
that must resolve inside the workspace root (or the resolved git common dir for
``.git/workbay``) ([SECD-03]). Missing stores or tables are reported as
degraded telemetry rather than raised, and no error detail ever echoes file
bytes ([SECD-05]). Lane and task vocabularies are imported from their owning
packages; declared machine compositions are read from
``config/state-machines/state_machine_compositions.yaml`` when installed.

CLI (``--root`` is an alias of ``--workspace-root``)::

    workbay fleet oversee [--root PATH] [--task-ref T] [--lane-id L] [--limit N] [--fail-on-trap] [--json]
    python -m workbay_orchestrator_mcp.orchestration.state_machine_oversight [same flags]
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import sqlite3
import stat
import subprocess
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Iterable, Iterator, Mapping
from pathlib import Path
from typing import Any, NamedTuple

from workbay_handoff_mcp.enums import LIVE_LANE_STATUSES, TERMINAL_LANE_STATUSES, HandoffStatus, LaneStatus
from workbay_handoff_mcp.lane_landing_proof import DISCARD_DECISION_PREFIX

from workbay_orchestrator_mcp.orchestration.offload_queue_intent import claimable as _queue_claimable
from workbay_orchestrator_mcp.orchestration.remote_job_ledger import (
    BEFORE_SEND_OWNER_CLOSED,
    BEFORE_SEND_RECLAIMED,
    REMOTE_JOB_LOSS_STATES,
)

SCHEMA = "workbay/state-machine-oversight@1"

_COMPOSITION_DECLARATION_PATHS = (
    Path("config/state-machines/state_machine_compositions.yaml"),
    Path(".workbay/state_machine_compositions.yaml"),
)
_TASK_STATE_DIR = ".task-state"
_HANDOFF_DB_NAME = "handoff.db"
_PASS_PREFIX = "offload-pass-"
_LEDGER_NAME = "review_cycle_ledger.json"
_RECEIPT_DIR_NAME = "review_cycle_dispatch"

# Bounded reads: a supervisor must never be the process that falls over.
_MAX_JSON_BYTES = 8 * 1024 * 1024
_MAX_STORE_FILES = 5000
_MAX_SQL_ROWS = 50000
_SQLITE_TIMEOUT_SECONDS = 2.0
# Lock waits are bounded by the timeout above; the scan itself by this execution deadline ([RES-01]).
_SQLITE_SCAN_DEADLINE_SECONDS = 10.0
_SQLITE_PROGRESS_INSTRUCTIONS = 1_000
_GIT_TIMEOUT_SECONDS = 5.0
_MAX_GIT_REFS = 200_000
_MAX_EVIDENCE_ITEMS = 20

# Local lookup sets over tokens owned by other machines. They are membership
# tests only; no new vocabulary is declared here.
_PRE_EXEC_PASS_KINDS = frozenset({"submitted", "admitted"})
_TERMINAL_PASS_KINDS = frozenset({"done", "failed", "error", "abandoned", "refused", "lost"})
_FAILED_PASS_KINDS = _TERMINAL_PASS_KINDS - {"done"}
_NON_TERMINAL_PASS_OUTCOME_KINDS = frozenset({"remote_job_pending"})
_ACTIVE_TASK_KINDS = frozenset(
    member.value for member in (HandoffStatus.IN_PROGRESS, HandoffStatus.REVIEW, HandoffStatus.BLOCKED)
)
_UNDISCHARGED_ATTENTION_KINDS = frozenset({"prepared", "held"})
_PRE_MODEL_OUTCOME_KINDS = frozenset({"admission_deferred", "remote_required"})
_PRE_MODEL_REASON_KINDS = frozenset({"rescue_pending"})
_PRE_MODEL_RECEIPT_MARKER_KEYS = ("native_pre_model_refusal", "adapter_pre_dispatch_refusal")
# Submits proven never to have reached the VM. ``ambiguous`` is deliberately absent: a submit that timed
# out before its reply may have been accepted and be running, so it stays provisionally in flight until
# reconciliation proves what ran ([RES-21]).
_UNSENT_SUBMIT_KINDS = frozenset(
    {"not_sent", "refused", "admission_refused", BEFORE_SEND_RECLAIMED, BEFORE_SEND_OWNER_CLOSED}
)
_CLOSED_SUBMIT_KINDS = _UNSENT_SUBMIT_KINDS
_REFUSED_SUBMIT_KINDS = frozenset({"refused", "admission_refused"})
_AMBIGUOUS_JOB_KINDS = frozenset({"ambiguous"})
_ACTIVE_JOB_STEP_KINDS = frozenset({"intent", "submitted"})
# Steps the job ledger reaches only after reconciliation proved what ran (or that it never will): they end
# an older ``submit_state == "ambiguous"`` the ledger does not clear when it advances ``stage``.
_CONFIRMED_TERMINAL_JOB_STEP_KINDS = frozenset({"completed", "dead_letter", "abandoned", "failed", "error", "refused"})
# ``done`` is a finished VM process still awaiting collection by its offload pass, not a stranded job.
_COLLECTABLE_JOB_STEP_KINDS = frozenset({"done"})
_STRANDED_JOB_KINDS = REMOTE_JOB_LOSS_STATES | {
    "completed", "dead_letter", "refused", "failed", "error", "abandoned",
}
_RESERVED_DECISION = "reserved"
_PENDING_OUTCOME_CLASS = "pending"
_INFRA_STOP_OUTCOME_CLASS = "infra_stop"
_GATE_KIND = "gate"
_ANALYSIS_KIND = "analysis"
_TRANSPORT_OPEN_KINDS = frozenset({"transport_started"})
# A shell-owned reservation (remote_agent.sh -> shell_reserve) runs with neither an offload pass nor a host
# remote-job entry and settles itself after the run, so the absence of those owners proves nothing.
_SHELL_SETTLEMENT_KINDS = frozenset({"shell"})
_SETTLED_KINDS = frozenset({"settled"})
_GIT_SHA = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
_HEADS_REF_PREFIX = "refs/heads/"
_ARCHIVE_REF_PREFIX = "refs/archive/"

_WAITING_ON_KINDS = ("agent", "coordinator", "operator", "vm", "nobody")


class _Invariant(NamedTuple):
    code: str
    absorbing_trap: bool
    waiting_on: str
    recovery: str


# Recovery templates are formatted with shell-quoted ``task_ref``/``lane_id``/``branch``.
_INVARIANTS: Mapping[str, _Invariant] = {
    "INV-SM-01": _Invariant(
        "duplicate_live_subject_lanes",
        True,
        "operator",
        "Attest which live lane owns branch {branch} and close the duplicate worktree_lanes row before any "
        "further dispatch: workbay lane close --task-ref {task_ref} --lane-id {lane_id}",
    ),
    "INV-SM-02": _Invariant(
        "self_target_lane_branch",
        True,
        "coordinator",
        "Close the misregistered self-target lane (workbay lane close --task-ref {task_ref} --lane-id {lane_id}) "
        "and provision the lane on its own feature/... branch instead of the task target branch.",
    ),
    "INV-SM-03": _Invariant(
        "pre_execution_pass_stranded",
        True,
        "operator",
        "Dispose or reconcile the interrupted pre-execution offload pass record {pass_ref} (no model ran and no "
        "remote job is active) before re-admitting lane {lane_id} of {task_ref}.",
    ),
    "INV-SM-04": _Invariant(
        "pre_model_refusal_stranded_ledger",
        True,
        "coordinator",
        "Settle the unjudged pre-model review-cycle reservation {dispatch_ref} on {branch} (or prove VM absence) "
        "so the branch unlocks without a round charge.",
    ),
    "INV-SM-05": _Invariant(
        "terminal_pass_unsettled_review_ledger",
        True,
        "operator",
        "Settle or void the stranded review-cycle gate/reservation row {dispatch_ref} on {branch}; its offload "
        "pass or remote job is already terminal.",
    ),
    "INV-SM-06": _Invariant(
        "discarded_lane_still_live",
        True,
        "coordinator",
        "The lane tip was recorded as discarded; transition the row to "
        + LaneStatus.CLOSED.value
        + ": workbay lane close --task-ref {task_ref} --lane-id {lane_id}",
    ),
    "INV-SM-07": _Invariant(
        "done_task_with_live_obligations",
        False,
        "coordinator",
        "Task {task_ref} is done but still owns live lane obligations: reopen the task, or close/discharge the "
        "remaining lane rows and completion events (workbay lane close --task-ref {task_ref} --lane-id {lane_id}).",
    ),
    "INV-SM-08": _Invariant(
        "ambiguous_root_worktree_tasks",
        False,
        "coordinator",
        "Several active tasks resolve target_worktree_path to the workspace root; pass an explicit "
        "--task-ref {task_ref} to cwd-scoped commands, or run make task-reap.",
    ),
    "INV-SM-09": _Invariant(
        "unsettled_in_flight_dispatch_receipt",
        True,
        "coordinator",
        "Review-cycle dispatch {dispatch_ref} (receipt {receipt_ref}) on {branch} is still transport_started while "
        "the ledger has not settled it and no active offload pass or remote job owns it: reconcile {dispatch_ref} "
        "to confirm no live worker or VM unit is still running before settling or voiding it in "
        "review_cycle_ledger.json.",
    ),
    "INV-SM-10": _Invariant(
        "archived_ref_ghost_holder",
        True,
        "operator",
        "Branch {branch} of lane {lane_id} ({task_ref}) was archived to {archive_ref} while its worktree_lanes "
        "row was never merged or discarded, so review_cycle_holds keeps it as a ghost holder: restore "
        "refs/heads/{branch} from {archive_ref} to preserve unintegrated commits, or after verifying integration "
        "or explicit operator custody approval record decision {discard_decision} (do not delete {archive_ref} "
        "while it is the sole ref reaching unintegrated work).",
    ),
}
# INV-SM-10 when every archived tip is discarded and only the recorded lane tip is not: no archive ref is
# known to point at that tip, so the recovery must not claim the archive restores it ([DIAG-02]).
_INV_SM_10_STORED_TIP_RECOVERY = (
    "Branch {branch} of lane {lane_id} ({task_ref}) was archived to {archive_ref} while its worktree_lanes row was "
    "never merged or discarded, so review_cycle_holds keeps it as a ghost holder. Every archived tip is already "
    "discarded, but the recorded lane tip {named_tip} is named by no archive ref, so its restoration source is "
    "unknown: locate commit {named_tip} and restore refs/heads/{branch} from it to preserve unintegrated work, or "
    "after verifying integration or explicit operator custody approval record decision {discard_decision}."
)


# INV-SM-09 when a shell-owned receipt already has its native completion: the shell publishes it BEFORE it
# harvests and settles (review_cycle_dispatch.shell_entry / shell_collect), so after a host restart in that gap
# the finished review result is still retained. Any earlier settlement makes ReviewCycleLedger.settle refuse
# the harvested verdict (dispatch_outcome_mismatch) and loses the finished review, so only the harvest is offered.
_INV_SM_09_NATIVE_HARVEST_RECOVERY = (
    "Review-cycle dispatch {dispatch_ref} (receipt {receipt_ref}) on {branch} recorded its native completion "
    "(rc {native_rc}) but the ledger has not settled it: the shell stopped between publishing that completion "
    "and harvesting the review result. Replay reads only the frozen receipt and reviewed commit, so it also "
    "works after the branch, its worktree, the lane or the manifest changes. "
    "Resume the native harvest from the retained producer artifacts first: "
    "rerun review_cycle_dispatch.shell_collect for a detached job (remote_agent.sh: _review_cycle_bridge "
    "collect {dispatch_ref} <retained-bundle> {native_rc}) or review_cycle_dispatch.shell_entry in settle mode "
    "with the run's retained result, provenance and patch paths; both replay the recorded completion, join "
    "harvest_shell_gate and settle the row with the harvested verdict. Do not settle {dispatch_ref} by any "
    "other path while that result is retained: the ledger then refuses the harvested verdict "
    "(dispatch_outcome_mismatch) and the finished review is lost."
)


# --------------------------------------------------------------------------- reads


class _Read(NamedTuple):
    value: Any
    problem: str | None


def _text(value: object) -> str | None:
    if isinstance(value, str):
        stripped = value.strip()
        return stripped or None
    return None


def _is_inside(path: Path, allowed: Path) -> bool:
    try:
        return path.is_relative_to(allowed)
    except ValueError:
        return False


def _contained_file(path: Path, allowed: Path) -> str | None:
    """``None`` when ``path`` is a non-symlink regular file resolving inside ``allowed``; else a problem code."""
    try:
        info = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return "absent"
    except OSError:
        return "unreadable"
    if not stat.S_ISREG(info.st_mode):
        return "refused"
    if not _is_inside(Path(os.path.realpath(path)), allowed):
        return "refused"
    return None


def _contained_dir(path: Path, allowed: Path) -> str | None:
    try:
        info = os.stat(path)
    except (FileNotFoundError, NotADirectoryError):
        return "absent"
    except OSError:
        return "unreadable"
    if not stat.S_ISDIR(info.st_mode):
        return "refused"
    if not _is_inside(Path(os.path.realpath(path)), allowed):
        return "refused"
    return None


def _read_contained_json(path: Path, allowed: Path) -> _Read:
    """Read one JSON document from a contained regular file; never echo its bytes on failure."""
    problem = _contained_file(path, allowed)
    if problem is not None:
        return _Read(None, problem)
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        return _Read(None, "unreadable")
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_size > _MAX_JSON_BYTES:
            return _Read(None, "refused")
        with os.fdopen(os.dup(fd), "rb") as stream:
            payload = stream.read(_MAX_JSON_BYTES + 1)
    except OSError:
        return _Read(None, "unreadable")
    finally:
        os.close(fd)
    if len(payload) > _MAX_JSON_BYTES:
        return _Read(None, "refused")
    try:
        return _Read(json.loads(payload), None)
    except (ValueError, UnicodeDecodeError, RecursionError):
        return _Read(None, "invalid_json")


def _scan_json_names(directory: Path, allowed: Path, predicate) -> tuple[list[Path], bool]:
    """``(paths, truncated)``: at most ``_MAX_STORE_FILES`` candidate files of a contained directory.

    Enumeration stops once one name past the cap is seen, so memory stays bounded; ``truncated`` then
    tells callers the store was not fully observed (no recursion).
    """
    if _contained_dir(directory, allowed) is not None:
        return [], False
    names: list[str] = []
    try:
        with os.scandir(directory) as entries:
            for entry in entries:
                if predicate(entry.name):
                    names.append(entry.name)
                    if len(names) > _MAX_STORE_FILES:
                        break
    except OSError:
        return [], False
    truncated = len(names) > _MAX_STORE_FILES
    return [directory / name for name in sorted(names)[:_MAX_STORE_FILES]], truncated


def _mtime(path: Path) -> float:
    try:
        return os.lstat(path).st_mtime
    except OSError:
        return 0.0


# --------------------------------------------------------------------------- compositions


def _composition_declaration(
    label: str,
    path: str | None,
    ids: list[str] | None = None,
    known_uncomposed: int = 0,
    detail: str | None = None,
) -> dict[str, Any]:
    ids = ids or []
    return {
        "state": label,
        "path": path,
        "composition_count": len(ids),
        "composition_ids": ids,
        "known_uncomposed_count": known_uncomposed,
        "detail": detail,
    }


def _load_compositions(root: Path) -> dict[str, Any]:
    """Read declared cross-machine compositions from their owning file; never keep a second list here."""
    present = [candidate for candidate in _COMPOSITION_DECLARATION_PATHS if os.path.lexists(root / candidate)]
    if not present:
        return _composition_declaration("not_installed", None)
    relative = present[0].as_posix()
    if len(present) > 1:
        return _composition_declaration(
            "invalid", relative, detail="both the primary and the fallback composition declarations exist"
        )
    read = _read_contained_json(root / present[0], root)
    if read.problem == "invalid_json":
        return _composition_declaration("invalid", relative, detail="declaration is not valid JSON")
    if read.problem is not None:
        return _composition_declaration(
            "invalid", relative, detail=f"declaration refused: {read.problem} (must be a contained regular file)"
        )
    document = read.value
    entries = document.get("compositions") if isinstance(document, dict) else None
    if not isinstance(entries, list):
        return _composition_declaration("invalid", relative, detail="declaration has no compositions list")
    ids: list[str] = []
    for entry in entries:
        identifier = _text(entry.get("id")) if isinstance(entry, dict) else None
        if identifier is None:
            return _composition_declaration("invalid", relative, detail="a composition entry lacks a string id")
        ids.append(identifier)
    uncomposed = document.get("known_uncomposed", [])
    if not isinstance(uncomposed, (list, dict)):
        return _composition_declaration("invalid", relative, detail="known_uncomposed must be a list or mapping")
    return _composition_declaration("loaded", relative, ids=sorted(ids), known_uncomposed=len(uncomposed))


# --------------------------------------------------------------------------- handoff.db

_HANDOFF_TABLE_COLUMNS: Mapping[str, tuple[str, ...]] = {
    "handoff_state": ("task_ref", "status", "target_branch", "target_worktree_path"),
    "worktree_lanes": ("task_ref", "lane_id", "branch", "status", "branch_tip_sha", "worktree_path"),
    "lane_completion_events": ("event_id", "task_ref", "lane_id", "state"),
    "decisions": ("task_ref", "lane_id", "decision"),
}


def _select_rows(
    connection: sqlite3.Connection, table: str, available: set[str], *, where: str = "", params: tuple = ()
) -> list[dict[str, Any]]:
    wanted = [column for column in _HANDOFF_TABLE_COLUMNS[table] if column in available]
    if not wanted:
        return []
    projection = ", ".join(f'"{column}"' for column in wanted)
    query = f'SELECT {projection} FROM "{table}" {where} LIMIT {_MAX_SQL_ROWS}'
    rows = connection.execute(query, params).fetchall()
    return [{column: row[index] for index, column in enumerate(wanted)} for row in rows]


def _load_handoff_db(root: Path) -> tuple[dict[str, Any], dict[str, list[dict[str, Any]]]]:
    tables: dict[str, list[dict[str, Any]]] = {name: [] for name in _HANDOFF_TABLE_COLUMNS}
    db_path = root / _TASK_STATE_DIR / _HANDOFF_DB_NAME
    observed: dict[str, Any] = {
        "availability": "absent",
        "path": f"{_TASK_STATE_DIR}/{_HANDOFF_DB_NAME}",
        "tables": {name: None for name in _HANDOFF_TABLE_COLUMNS},
        "missing_tables": [],
        "detail": None,
    }
    problem = _contained_file(db_path, root)
    if problem is not None:
        observed["availability"] = problem
        return observed, tables
    # ``mode=ro`` on a WAL database whose -wal/-shm sidecars are absent makes SQLite create them, which
    # would be a filesystem mutation. With no sidecars there is no uncheckpointed writer state, so the
    # main file is the whole database and ``immutable=1`` reads it without creating anything.
    sidecars = any(os.path.lexists(f"{db_path}{suffix}") for suffix in ("-wal", "-shm"))
    query = "mode=ro" if sidecars else "mode=ro&immutable=1"
    connection: sqlite3.Connection | None = None
    timed_out = False
    try:
        connection = sqlite3.connect(
            f"{db_path.resolve().as_uri()}?{query}", uri=True, timeout=_SQLITE_TIMEOUT_SECONDS
        )
        deadline = time.monotonic() + _SQLITE_SCAN_DEADLINE_SECONDS

        def past_deadline() -> bool:
            nonlocal timed_out
            timed_out = time.monotonic() >= deadline
            return timed_out

        connection.set_progress_handler(past_deadline, _SQLITE_PROGRESS_INSTRUCTIONS)
        connection.execute("PRAGMA query_only = ON")
        # One read transaction: every table below is read from the same committed snapshot ([DATA-19]).
        connection.execute("BEGIN")
        existing = {
            row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
        }
        for table in _HANDOFF_TABLE_COLUMNS:
            if table not in existing:
                observed["missing_tables"].append(table)
                continue
            available = {row[1] for row in connection.execute(f'PRAGMA table_info("{table}")').fetchall()}
            if table == "decisions":
                rows = _select_rows(
                    connection,
                    table,
                    available,
                    where="WHERE substr(decision, 1, ?) = ?",
                    params=(len(DISCARD_DECISION_PREFIX), DISCARD_DECISION_PREFIX),
                )
            else:
                rows = _select_rows(connection, table, available)
            tables[table] = rows
            observed["tables"][table] = len(rows)
    except sqlite3.Error as exc:
        if timed_out:
            observed["availability"] = "timeout"
            observed["detail"] = "sqlite scan exceeded its execution deadline (incomplete)"
        else:
            observed["availability"] = "unreadable"
            observed["detail"] = f"sqlite read failed ({type(exc).__name__})"
        return observed, {name: [] for name in _HANDOFF_TABLE_COLUMNS}
    finally:
        if connection is not None:
            connection.close()
    observed["availability"] = "partial" if observed["missing_tables"] else "present"
    return observed, tables


# --------------------------------------------------------------------------- JSON stores


def _pass_record(pass_id: str, record: Mapping[str, Any], mtime: float) -> dict[str, Any]:
    lane_spec = record.get("lane_spec") if isinstance(record.get("lane_spec"), dict) else {}
    result = record.get("result") if isinstance(record.get("result"), dict) else {}
    superseded = record.get("superseded_invocations")
    superseded_null = isinstance(superseded, list) and any(
        isinstance(entry, dict) and "completion_config" in entry and entry["completion_config"] is None
        for entry in superseded
    )
    reason = _text(result.get("reason")) or _text(result.get("refusal_reason")) or _text(record.get("reason"))
    return {
        "pass_id": pass_id,
        "task_ref": _text(record.get("task_ref")) or _text(lane_spec.get("task_ref")),
        "lane_id": _text(record.get("lane_id")) or _text(lane_spec.get("lane_id")),
        "pass_val": _text(record.get("status")),
        "completion_config_missing": record.get("completion_config") is None,
        "superseded_null": superseded_null,
        "dispatch_ids": sorted({pass_id, *filter(None, [_text(record.get("review_cycle_dispatch_id"))])}),
        "branch": _text(record.get("review_cycle_subject_branch")) or _text(lane_spec.get("branch")),
        "outcome": _text(result.get("outcome")),
        "reason": reason,
        "model_dispatched_false": result.get("model_dispatched") is False or record.get("model_dispatched") is False,
        "job_id": _text(record.get("job_id")) or _text(result.get("job_id")),
        # A queued submission the offload queue worker may still claim is owned, not stranded.
        "queue_claimable": _queue_claimable(dict(record)),
        "mtime": mtime,
    }


def _load_passes(root: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    state_dir = root / _TASK_STATE_DIR
    availability = _contained_dir(state_dir, root) or "present"
    passes: list[dict[str, Any]] = []
    unreadable = 0
    paths, truncated = _scan_json_names(
        state_dir, root, lambda name: name.startswith(_PASS_PREFIX) and name.endswith(".json")
    )
    for path in paths:
        read = _read_contained_json(path, root)
        if read.problem is not None or not isinstance(read.value, dict):
            unreadable += 1
            continue
        pass_id = path.name.removeprefix(_PASS_PREFIX).removesuffix(".json")
        passes.append(_pass_record(pass_id, read.value, _mtime(path)))
    observed = {"availability": availability, "count": len(passes), "unreadable_count": unreadable,
                "truncated": truncated}
    return observed, passes


def _job_record(record: Mapping[str, Any], mtime: float) -> dict[str, Any] | None:
    spec = record.get("spec")
    if not isinstance(spec, dict) or _text(spec.get("job_id")) is None:
        return None
    job_step = _text(record.get("stage"))
    submit_val = _text(record.get("submit_state"))
    remote_val = _text(record.get("remote_state"))
    lost = remote_val in REMOTE_JOB_LOSS_STATES
    closed = submit_val in _CLOSED_SUBMIT_KINDS
    confirmed = job_step in _CONFIRMED_TERMINAL_JOB_STEP_KINDS
    # A reported loss or a reconciled terminal step is evidence; otherwise an ambiguous submit may be running.
    ambiguous = (
        not lost and not closed and not confirmed and bool(_AMBIGUOUS_JOB_KINDS & {job_step, submit_val, remote_val})
    )
    if lost:
        token = remote_val
    elif submit_val in _REFUSED_SUBMIT_KINDS:
        token = "refused"
    elif ambiguous:
        token = "ambiguous"
    else:
        token = job_step
    active = job_step in _ACTIVE_JOB_STEP_KINDS and not lost and not closed
    return {
        "job_id": _text(spec.get("job_id")),
        "pass_id": _text(spec.get("pass_id")),
        "task_ref": _text(spec.get("task_ref")),
        "lane_id": _text(spec.get("lane_id")),
        "branch": _text(spec.get("branch")),
        "token": token,
        "submit_val": submit_val,
        "active": active,
        "ambiguous": ambiguous,
        "in_flight": active or ambiguous,
        "collectable": job_step in _COLLECTABLE_JOB_STEP_KINDS and not lost and not closed and not ambiguous,
        "terminal": not ambiguous and token in _STRANDED_JOB_KINDS,
        "pre_model": not ambiguous and submit_val in _UNSENT_SUBMIT_KINDS,
        "mtime": mtime,
    }


def _load_remote_jobs(root: Path) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    jobs_dir = root / _TASK_STATE_DIR / "remote-jobs"
    availability = _contained_dir(jobs_dir, root) or "present"
    jobs: dict[str, dict[str, Any]] = {}
    unreadable = 0
    truncated = False
    for directory in (jobs_dir, jobs_dir / "ledger"):
        paths, cut = _scan_json_names(directory, root, lambda name: name.endswith(".json") and name[:1] != ".")
        truncated = truncated or cut
        for path in paths:
            read = _read_contained_json(path, root)
            if read.problem is not None or not isinstance(read.value, dict):
                unreadable += 1
                continue
            job = _job_record(read.value, _mtime(path))
            if job is not None:
                jobs[job["job_id"]] = job
    return (
        {"availability": availability, "count": len(jobs), "unreadable_count": unreadable, "truncated": truncated},
        sorted(jobs.values(), key=lambda job: job["job_id"]),
    )


def _git_environment(root: Path) -> dict[str, str]:
    # Never discover a repository above the workspace root, and never take optional locks ([SECD-03]).
    return {**os.environ, "GIT_CEILING_DIRECTORIES": str(root.parent), "GIT_OPTIONAL_LOCKS": "0"}


def _symlinked_checkout(root: Path) -> bool:
    """A symlinked ``.git`` would borrow another checkout's authority; every git-backed reader refuses it."""
    return (root / ".git").is_symlink()


def _review_authority_dir(root: Path) -> Path | None:
    """``<git-common-dir>/workbay`` without following a symlinked ``.git``; ``None`` outside a checkout."""
    dot_git = root / ".git"
    if _symlinked_checkout(root):
        return None
    if dot_git.is_dir():
        return dot_git / "workbay"
    try:
        completed = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--path-format=absolute", "--git-common-dir"],
            capture_output=True,
            text=True,
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
            env=_git_environment(root),
        )
    except (OSError, subprocess.SubprocessError):
        return None
    common = completed.stdout.strip()
    if completed.returncode != 0 or not common:
        return None
    return Path(os.path.realpath(common)) / "workbay"


def _ledger_rows(document: Mapping[str, Any]) -> list[dict[str, Any]]:
    try:
        from workbay_orchestrator_mcp.orchestration.review_cycle_ledger import (  # noqa: PLC0415
            effective_outcome_class,
        )
    except ImportError:  # pragma: no cover - the ledger module ships with this package
        effective_outcome_class = None
    rows: list[dict[str, Any]] = []
    for key, row in sorted(document["rows"].items()):
        if not isinstance(row, dict):
            continue
        dispatch_id = _text(row.get("dispatch_id")) or _text(key)
        row_decision = _text(row.get("decision"))
        reserved = row_decision == _RESERVED_DECISION
        outcome_class = _text(row.get("outcome_class"))
        settled = row.get("settlement_status") is not None
        settle_token = _text(row.get("settlement_status"))
        completion = row.get("completion")
        try:
            effective = effective_outcome_class(document, row) if effective_outcome_class else outcome_class
        except (KeyError, TypeError, AttributeError, ValueError):
            effective = outcome_class
        rows.append({
            "dispatch_id": dispatch_id,
            "subject_branch": _text(row.get("subject_branch")),
            "kind": _text(row.get("kind")),
            "outcome_class": outcome_class,
            "unsettled": reserved and row.get("completion") is None and not settled,
            "gate_unjudged": reserved and _text(row.get("kind")) == _GATE_KIND
            and outcome_class == _PENDING_OUTCOME_CLASS,
            "charged": reserved and effective != _INFRA_STOP_OUTCOME_CLASS,
            # review_cycle_holds releases a transport once the row carries a completion; the ledger's
            # own settlement marker is authoritative too. Either one means "not in flight".
            "settled": settle_token in _SETTLED_KINDS or (isinstance(completion, dict) and bool(completion)),
            "settlement_status": settle_token,
        })
    return rows


def _mapping(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, dict) else {}


def _unwrap_ledger(document: object) -> Mapping[str, Any] | None:
    """The authenticated ledger body, or ``None`` (unreadable).

    The integrity check is review_cycle_holds' own: a ``{"data": ..., "sha256": ...}`` envelope must carry
    the writer's digest of its data, a flat document is the legacy shape ([ARCH-13]).
    """
    from workbay_orchestrator_mcp.orchestration.review_cycle_holds import (  # noqa: PLC0415
        _ledger_rows as authenticated_rows,
    )

    if not isinstance(document, dict) or authenticated_rows(document) is None:
        return None
    return document["data"] if "data" in document or "sha256" in document else document


def _receipt_identity_fields(document: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """``(dispatch_id, branch)`` from the identity block, then the nested decision/settlement rows."""
    identity = _mapping(document.get("identity"))
    decision_row = _mapping(_mapping(document.get("decision")).get("row"))
    settlement_row = _mapping(_mapping(document.get("settlement")).get("row"))
    sources = (identity, document, decision_row, settlement_row)
    dispatch_id = next(filter(None, (_text(source.get("dispatch_id")) for source in sources)), None)
    branch = next(filter(None, (_text(source.get("subject_branch")) for source in sources)), None)
    return dispatch_id, branch or _text(document.get("source_branch"))


def _receipt_row_kind(document: Mapping[str, Any]) -> str | None:
    return _text(_mapping(_mapping(document.get("decision")).get("row")).get("kind"))


def _receipt_issuer(document: Mapping[str, Any]) -> tuple[str | None, str | None]:
    for key in ("source_issuer", "managed_identity"):
        stamp = _mapping(document.get(key))
        if _text(stamp.get("task_ref")) and _text(stamp.get("lane_id")):
            return _text(stamp.get("task_ref")), _text(stamp.get("lane_id"))
    return None, None


def _receipt_record(path: Path, document: Mapping[str, Any]) -> dict[str, Any] | None:
    identity = _mapping(document.get("identity"))
    dispatch_id, branch = _receipt_identity_fields(document)
    if dispatch_id is None:
        return None
    rcpt_token = _text(document.get("state"))
    settle_token = _text(_mapping(document.get("settlement")).get("status"))
    issuer_task, issuer_lane = _receipt_issuer(document)
    result = document.get("result") if isinstance(document.get("result"), dict) else {}
    signals = sorted(key for key in _PRE_MODEL_RECEIPT_MARKER_KEYS if isinstance(document.get(key), dict))
    if document.get("model_dispatched") is False or result.get("model_dispatched") is False:
        signals.append("model_dispatched_false")
    for source in (document, result):
        if _text(source.get("outcome")) in _PRE_MODEL_OUTCOME_KINDS:
            signals.append(f"outcome:{_text(source.get('outcome'))}")
        if _text(source.get("reason")) in _PRE_MODEL_REASON_KINDS:
            signals.append(f"reason:{_text(source.get('reason'))}")
    return {
        "receipt": path.name,
        "dispatch_id": dispatch_id,
        "settlement_owner": _text(document.get("settlement_owner")),
        "branch": branch,
        "kind": _text(identity.get("kind")) or _receipt_row_kind(document),
        "pre_model_signals": sorted(set(signals)),
        "transport_open": rcpt_token in _TRANSPORT_OPEN_KINDS,
        "receipt_token": rcpt_token,
        "receipt_settlement": settle_token,
        "native_completion_absent": document.get("native_completion") is None,
        "native_rc": _text(_mapping(document.get("native_completion")).get("rc")),
        "issuer_task_ref": issuer_task,
        "issuer_lane_id": issuer_lane,
    }


def _load_review_cycle(root: Path) -> tuple[dict[str, Any], dict[str, Any], list[dict], list[dict]]:
    authority = _review_authority_dir(root)
    if authority is None:
        absent = {"availability": "absent", "count": 0, "unreadable_count": 0, "truncated": False}
        return {"availability": "absent", "row_count": 0}, absent, [], []
    # .git/workbay may legitimately live in the git common dir of a linked worktree, so the reference
    # monitor root is the resolved common dir's own ``workbay`` entry; a symlinked ``workbay`` escapes it.
    allowed = Path(os.path.realpath(authority.parent)) / authority.name
    ledger_read = _read_contained_json(authority / _LEDGER_NAME, allowed)
    rows: list[dict[str, Any]] = []
    ledger_doc = _unwrap_ledger(ledger_read.value) if ledger_read.problem is None else None
    if ledger_read.problem is not None:
        ledger_observed = {"availability": ledger_read.problem, "row_count": 0}
    elif ledger_doc is None:
        ledger_observed = {"availability": "unreadable", "row_count": 0}
    else:
        rows = _ledger_rows(ledger_doc)
        ledger_observed = {"availability": "present", "row_count": len(rows)}
    receipts_dir = authority / _RECEIPT_DIR_NAME
    receipts: list[dict[str, Any]] = []
    unreadable = 0
    paths, truncated = _scan_json_names(
        receipts_dir, allowed, lambda name: name.endswith(".json") and name[:1] != "."
    )
    for path in paths:
        read = _read_contained_json(path, allowed)
        if read.problem is not None or not isinstance(read.value, dict):
            unreadable += 1
            continue
        receipt = _receipt_record(path, read.value)
        if receipt is not None:
            receipts.append(receipt)
    receipts_observed = {
        "availability": _contained_dir(receipts_dir, allowed) or "present",
        "count": len(receipts),
        "unreadable_count": unreadable,
        "truncated": truncated,
    }
    return ledger_observed, receipts_observed, rows, receipts


class _GitRefs(NamedTuple):
    heads: Mapping[str, str]  # branch name -> objectname
    archived: Mapping[str, tuple[tuple[str, str], ...]]  # branch suffix -> ((refname, objectname), ...)
    truncated: bool = False


def _load_git_refs(root: Path) -> tuple[dict[str, Any], _GitRefs | None]:
    """One bounded ``git for-each-ref`` over live and archived branches; ``None`` outside a checkout."""
    if _symlinked_checkout(root):
        return {"availability": "unreadable", "head_count": 0, "archived_count": 0, "truncated": False}, None
    try:
        completed = subprocess.run(
            [
                "git", "-C", str(root), "for-each-ref", f"--count={_MAX_GIT_REFS + 1}",
                "--format=%(objectname) %(refname)", "refs/heads", "refs/archive",
            ],
            capture_output=True,
            text=True,
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
            env=_git_environment(root),
        )
    except subprocess.TimeoutExpired:
        return {"availability": "timeout", "head_count": 0, "archived_count": 0, "truncated": False}, None
    except (OSError, subprocess.SubprocessError, ValueError):
        return {"availability": "unreadable", "head_count": 0, "archived_count": 0, "truncated": False}, None
    if completed.returncode != 0:
        return {"availability": "absent", "head_count": 0, "archived_count": 0, "truncated": False}, None
    heads: dict[str, str] = {}
    archived: dict[str, list[tuple[str, str]]] = defaultdict(list)
    archived_count = 0
    lines = completed.stdout.splitlines()
    truncated = len(lines) > _MAX_GIT_REFS
    for line in lines[:_MAX_GIT_REFS]:
        objectname, _, refname = line.partition(" ")
        if refname.startswith(_HEADS_REF_PREFIX):
            heads[refname.removeprefix(_HEADS_REF_PREFIX)] = objectname.lower()
        elif refname.startswith(_ARCHIVE_REF_PREFIX):
            archived_count += 1
            parts = refname.removeprefix(_ARCHIVE_REF_PREFIX).split("/")
            # ``refs/archive/**/<branch>``: index every trailing path suffix of the archived name.
            for start in range(len(parts)):
                archived["/".join(parts[start:])].append((refname, objectname.lower()))
    observed = {
        "availability": "present", "head_count": len(heads), "archived_count": archived_count, "truncated": truncated,
    }
    return observed, _GitRefs(heads, {key: tuple(sorted(value)) for key, value in archived.items()}, truncated)


# --------------------------------------------------------------------------- invariants


def _q(value: str | None) -> str:
    return shlex.quote(value) if value else "<unknown>"


def _violation(
    invariant_id: str,
    *,
    task_ref: str | None,
    lane_id: str | None,
    branch: str | None,
    evidence: dict[str, Any],
    recovery: str | None = None,
    **recovery_fields: str | None,
) -> dict[str, Any]:
    invariant = _INVARIANTS[invariant_id]
    fields = {"task_ref": _q(task_ref), "lane_id": _q(lane_id), "branch": _q(branch)}
    fields.update({key: _q(value) for key, value in recovery_fields.items()})
    return {
        "invariant_id": invariant_id,
        "code": invariant.code,
        "severity": "high" if invariant.absorbing_trap else "medium",
        "task_ref": task_ref,
        "lane_id": lane_id,
        "branch": branch,
        "absorbing_trap": invariant.absorbing_trap,
        "waiting_on": invariant.waiting_on,
        "recommended_recovery": (recovery or invariant.recovery).format(**fields),
        "evidence": evidence,
    }


def _bounded(values: Iterable[Any]) -> list[Any]:
    return list(values)[:_MAX_EVIDENCE_ITEMS]


class _Snapshot(NamedTuple):
    root: Path
    tasks: dict[str, dict[str, Any]]
    lanes: list[dict[str, Any]]
    attention: list[dict[str, Any]]
    discards: list[dict[str, Any]]
    passes: list[dict[str, Any]]
    jobs: list[dict[str, Any]]
    ledger: list[dict[str, Any]]
    receipts: list[dict[str, Any]]
    refs: _GitRefs | None = None
    # False when a store INV-SM-09 must search to prove "no owner, no settlement" was not fully observed.
    owner_coverage_complete: bool = True
    # Dispatch ids whose receipts were already transport_started before the owner stores were read. INV-SM-09
    # only judges these: a transport launched mid-scan was compared against a stale owner list ([DATA-19]).
    open_before_owner_read: frozenset[str] = frozenset()
    # False when the live branch heads could not be fully listed (git timeout/refusal/truncation).
    heads_known: bool = True


def _live(lane: Mapping[str, Any]) -> bool:
    return lane["lane_val"] in LIVE_LANE_STATUSES


def _pass_terminal(record: Mapping[str, Any]) -> bool:
    return record["pass_val"] in _TERMINAL_PASS_KINDS and record["outcome"] not in _NON_TERMINAL_PASS_OUTCOME_KINDS


def _job_disposition(job: Mapping[str, Any], owner: Mapping[str, Any] | None) -> tuple[bool, bool]:
    """``(in_flight, stranded_terminal)`` for one remote job given its owning offload pass.

    Active and ambiguous submits are in flight. A finished (``done``) process awaits collection while its
    pass is missing or not yet terminal; it is stranded only once that pass ended in failure.
    """
    if job["in_flight"]:
        return True, False
    if job["collectable"]:
        if owner is None or not _pass_terminal(owner):
            return True, False
        return False, owner["pass_val"] in _FAILED_PASS_KINDS
    return False, job["terminal"]


def _job_dispatch_ids(job: Mapping[str, Any], owner: Mapping[str, Any] | None) -> list[str]:
    if owner is not None:
        return list(owner["dispatch_ids"])
    return [job["pass_id"]] if job["pass_id"] else []


def _check_duplicate_live_branches(snap: _Snapshot) -> Iterator[dict[str, Any]]:
    by_branch: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for lane in snap.lanes:
        if _live(lane) and lane["branch"]:
            by_branch[lane["branch"]].append(lane)
    for branch, owners in sorted(by_branch.items()):
        if len(owners) < 2:
            continue
        holders = _bounded(f"{lane['task_ref']}/{lane['lane_id']}" for lane in owners)
        for lane in owners:
            yield _violation(
                "INV-SM-01",
                task_ref=lane["task_ref"],
                lane_id=lane["lane_id"],
                branch=branch,
                evidence={"live_lane_rows": holders, "live_row_count": len(owners), "lane_status": lane["lane_val"]},
            )


def _check_self_target(snap: _Snapshot) -> Iterator[dict[str, Any]]:
    for lane in snap.lanes:
        task = snap.tasks.get(lane["task_ref"] or "")
        if not _live(lane) or not lane["branch"] or task is None:
            continue
        target = task["target_branch"]
        inferred = target is None
        integration = target or "main"
        # A task may legitimately target its own single feature/... branch; only a lane provisioned on a
        # non-feature integration branch (main, release/..., develop, ...) is the self-target bug.
        if lane["branch"] == integration and not integration.startswith("feature/"):
            yield _violation(
                "INV-SM-02",
                task_ref=lane["task_ref"],
                lane_id=lane["lane_id"],
                branch=lane["branch"],
                evidence={
                    "lane_status": lane["lane_val"],
                    "task_target_branch": target,
                    "target_branch_inferred": inferred,
                },
            )


def _check_stranded_pre_execution(snap: _Snapshot, live_lanes: Mapping[tuple, dict]) -> Iterator[dict[str, Any]]:
    for record in snap.passes:
        lane = live_lanes.get((record["task_ref"], record["lane_id"]))
        if lane is None or record["pass_val"] not in _PRE_EXEC_PASS_KINDS:
            continue
        if not (record["completion_config_missing"] or record["superseded_null"]):
            continue
        if record["queue_claimable"]:
            continue  # the offload queue worker still owns a claimable queued submission
        linked = [
            job for job in snap.jobs
            if job["pass_id"] == record["pass_id"] or (record["job_id"] and job["job_id"] == record["job_id"])
        ]
        if any(_job_disposition(job, record)[0] for job in linked):
            continue
        yield _violation(
            "INV-SM-03",
            task_ref=record["task_ref"],
            lane_id=record["lane_id"],
            branch=lane["branch"],
            pass_ref=f"{_PASS_PREFIX}{record['pass_id']}.json",
            evidence={
                "pass_id": record["pass_id"],
                "pass_status": record["pass_val"],
                "completion_config_missing": record["completion_config_missing"],
                "superseded_null_completion_config": record["superseded_null"],
                "linked_remote_jobs": _bounded(f"{job['job_id']}:{job['token']}" for job in linked),
                "lane_status": lane["lane_val"],
            },
        )


def _ledger_signals(snap: _Snapshot) -> list[dict[str, Any]]:
    """Normalize pass, receipt and remote-job facts into ledger-linkable signals."""
    passes_by_id = {record["pass_id"]: record for record in snap.passes}
    signals: list[dict[str, Any]] = []
    for record in snap.passes:
        pre_model = (
            record["model_dispatched_false"]
            or record["outcome"] in _PRE_MODEL_OUTCOME_KINDS
            or record["reason"] in _PRE_MODEL_REASON_KINDS
        )
        terminal = _pass_terminal(record)
        signals.append({
            "source": "offload_pass",
            "ref": record["pass_id"],
            "dispatch_ids": record["dispatch_ids"],
            "branch": record["branch"],
            "task_ref": record["task_ref"],
            "lane_id": record["lane_id"],
            "pre_model": pre_model,
            "terminal": terminal,
            "fact": record["outcome"] or record["pass_val"],
        })
    for receipt in snap.receipts:
        signals.append({
            "source": "review_cycle_dispatch_receipt",
            "ref": receipt["receipt"],
            "dispatch_ids": [receipt["dispatch_id"]],
            "branch": receipt["branch"],
            "task_ref": None,
            "lane_id": None,
            "pre_model": bool(receipt["pre_model_signals"]),
            "terminal": False,
            "fact": ",".join(receipt["pre_model_signals"]) or None,
        })
    for job in snap.jobs:
        owner = passes_by_id.get(job["pass_id"] or "")
        in_flight, terminal = _job_disposition(job, owner)
        signals.append({
            "source": "remote_job",
            "ref": job["job_id"],
            "dispatch_ids": _job_dispatch_ids(job, owner),
            "branch": job["branch"] or (owner or {}).get("branch"),
            "task_ref": job["task_ref"],
            "lane_id": job["lane_id"],
            "pre_model": job["pre_model"] and not in_flight,
            "terminal": terminal,
            "fact": job["submit_val"] if job["pre_model"] else job["token"],
        })
    return signals


def _check_ledger_strands(snap: _Snapshot, lanes_by_branch: Mapping[str, dict]) -> Iterator[dict[str, Any]]:
    rows_by_id = {row["dispatch_id"]: row for row in snap.ledger if row["dispatch_id"]}
    # A dispatch still owned by a running pass or an in-flight/collectable job is never settled from here.
    reported: set[str] = set(_active_dispatch_ids(snap))
    signals = _ledger_signals(snap)
    # Pre-model evidence outranks terminality: the more specific recovery (no round charge) wins.
    for invariant_id, wants in (("INV-SM-04", "pre_model"), ("INV-SM-05", "terminal")):
        for signal in signals:
            if not signal[wants]:
                continue
            # Only an explicit dispatch identity links a signal to a reservation: an older terminal pass
            # on the same branch must never blame a newly reserved round ([CAL-02]).
            matched = [rows_by_id[dispatch_id] for dispatch_id in signal["dispatch_ids"] if dispatch_id in rows_by_id]
            for row in matched:
                stranded = row["unsettled"] or (invariant_id == "INV-SM-05" and row["gate_unjudged"])
                if not stranded or row["dispatch_id"] in reported:
                    continue
                reported.add(row["dispatch_id"])
                branch = row["subject_branch"] or signal["branch"]
                lane = lanes_by_branch.get(branch or "") or {}
                yield _violation(
                    invariant_id,
                    task_ref=signal["task_ref"] or lane.get("task_ref"),
                    lane_id=signal["lane_id"] or lane.get("lane_id"),
                    branch=branch,
                    dispatch_ref=row["dispatch_id"],
                    evidence={
                        "signal_source": signal["source"],
                        "signal_ref": signal["ref"],
                        "signal_fact": signal["fact"],
                        "ledger_dispatch_id": row["dispatch_id"],
                        "ledger_kind": row["kind"],
                        "ledger_outcome_class": row["outcome_class"],
                        "ledger_unsettled": row["unsettled"],
                    },
                )


def _active_dispatch_ids(snap: _Snapshot) -> set[str]:
    """Dispatch ids still owned by a running offload pass or an in-flight / collectable remote job."""
    passes_by_id = {record["pass_id"]: record for record in snap.passes}
    active: set[str] = set()
    for record in snap.passes:
        running = record["pass_val"] is not None and record["pass_val"] not in _TERMINAL_PASS_KINDS
        if running or record["outcome"] in _NON_TERMINAL_PASS_OUTCOME_KINDS:
            active.update(record["dispatch_ids"])
    for job in snap.jobs:
        owner = passes_by_id.get(job["pass_id"] or "")
        if _job_disposition(job, owner)[0]:
            active.update(_job_dispatch_ids(job, owner))
    return active


def _check_unsettled_receipts(
    snap: _Snapshot, lanes_by_branch: Mapping[str, dict], already_reported: set[str]
) -> Iterator[dict[str, Any]]:
    if not snap.owner_coverage_complete:
        return  # proving "no owner and no settlement" needs every owner store fully observed ([CAL-02])
    rows_by_id = {row["dispatch_id"]: row for row in snap.ledger if row["dispatch_id"]}
    active = _active_dispatch_ids(snap)
    for receipt in snap.receipts:
        dispatch_id = receipt["dispatch_id"]
        if not receipt["transport_open"] or receipt["kind"] == _ANALYSIS_KIND:
            continue
        if dispatch_id not in snap.open_before_owner_read:
            continue  # launched after the owner stores were read: no fresh owner evidence to judge it by
        if (
            receipt["settlement_owner"] in _SHELL_SETTLEMENT_KINDS
            and receipt["native_completion_absent"]
            and not receipt["pre_model_signals"]
        ):
            continue  # the native shell gate owns and settles its own run; absent pass/job proves nothing
        row = rows_by_id.get(dispatch_id)
        if (row is not None and row["settled"]) or dispatch_id in active or dispatch_id in already_reported:
            continue
        branch = receipt["branch"] or (row or {}).get("subject_branch")
        lane = lanes_by_branch.get(branch or "") or {}
        harvest_pending = (
            receipt["settlement_owner"] in _SHELL_SETTLEMENT_KINDS and not receipt["native_completion_absent"]
        )
        yield _violation(
            "INV-SM-09",
            task_ref=receipt["issuer_task_ref"] or lane.get("task_ref"),
            lane_id=receipt["issuer_lane_id"] or lane.get("lane_id"),
            branch=branch,
            recovery=_INV_SM_09_NATIVE_HARVEST_RECOVERY if harvest_pending else None,
            dispatch_ref=dispatch_id,
            receipt_ref=receipt["receipt"],
            native_rc=receipt["native_rc"],
            evidence={
                "dispatch_id": dispatch_id,
                "receipt": receipt["receipt"],
                "receipt_state": receipt["receipt_token"],
                "receipt_settlement": receipt["receipt_settlement"],
                "settlement_owner": receipt["settlement_owner"],
                "native_completion_absent": receipt["native_completion_absent"],
                "ledger_row_present": row is not None,
                "ledger_settlement_status": (row or {}).get("settlement_status"),
            },
        )


def _discard_prefix(lane: Mapping[str, Any]) -> str:
    return f"{DISCARD_DECISION_PREFIX}{lane['task_ref']}_{lane['lane_id']}_"


def _discarded_tips(snap: _Snapshot, prefix: str) -> set[str]:
    """Exact (lower-cased) tips named by this lane's discard decisions; never a bare prefix match."""
    tips: set[str] = set()
    for item in snap.discards:
        text = _text(item.get("decision")) or ""
        if text.startswith(prefix):
            tip = text.removeprefix(prefix).lower()
            if _GIT_SHA.fullmatch(tip):
                tips.add(tip)
    return tips


def _check_archived_ghosts(snap: _Snapshot) -> Iterator[dict[str, Any]]:
    if snap.refs is None or snap.refs.truncated:
        return  # a truncated ref listing cannot prove the live head is absent
    merged_value = LaneStatus.MERGED.value
    for lane in snap.lanes:
        branch = lane["branch"]
        if not branch or lane["lane_val"] == merged_value or branch in snap.refs.heads:
            continue
        archived = snap.refs.archived.get(branch)
        if not archived:
            continue
        prefix = _discard_prefix(lane)
        stored_tip = (_text(lane["branch_tip_sha"]) or "").lower() or None
        # Every archived tip and the recorded tip must be covered by an exact-tip discard: an older discard
        # of tip A says nothing about unintegrated tip B archived later ([ARCH-13]). Each archive ref stays
        # paired with its own tip; the recorded tip is never attributed to an archive that does not name it.
        discarded = _discarded_tips(snap, prefix)
        archived_tips = {tip for _, tip in archived if _text(tip)}
        archived_undiscarded = [(ref, tip) for ref, tip in archived if _text(tip) and tip not in discarded]
        stored_unarchived = stored_tip is not None and stored_tip not in archived_tips and stored_tip not in discarded
        if (archived_tips or stored_tip is not None) and not archived_undiscarded and not stored_unarchived:
            continue
        recovery = None
        if archived_undiscarded:
            archive_ref, named_tip = archived_undiscarded[0]
        elif stored_unarchived:
            archive_ref, named_tip, recovery = archived[0][0], stored_tip, _INV_SM_10_STORED_TIP_RECOVERY
        else:
            archive_ref, named_tip = archived[0][0], None
        undiscarded = {tip for _, tip in archived_undiscarded} | ({stored_tip} if stored_unarchived else set())
        yield _violation(
            "INV-SM-10",
            task_ref=lane["task_ref"],
            lane_id=lane["lane_id"],
            branch=branch,
            recovery=recovery,
            archive_ref=archive_ref,
            named_tip=named_tip,
            discard_decision=f"{prefix}{named_tip or '<tip>'}",
            evidence={
                "archived_refs": _bounded(ref for ref, _ in archived),
                "archived_tips": _bounded(sorted(archived_tips)),
                "undiscarded_tips": _bounded(sorted(undiscarded)),
                "stored_tip_unarchived": stored_unarchived,
                "branch_tip_sha": _text(lane["branch_tip_sha"]),
                "live_head_present": False,
                "lane_status": lane["lane_val"],
            },
        )


def _check_discarded_live(snap: _Snapshot) -> Iterator[dict[str, Any]]:
    if not snap.heads_known:
        return  # lane close checks the live head too; an unlisted head cannot be proven discarded ([CAL-02])
    heads: Mapping[str, str] = snap.refs.heads if snap.refs is not None else {}
    for lane in snap.lanes:
        if not _live(lane) or not lane["task_ref"] or not lane["lane_id"]:
            continue
        stored_tip = _text(lane["branch_tip_sha"])
        live_head = heads.get(lane["branch"] or "")
        # lane_landing_proof refuses a close while any current tip -- the recorded one or an advanced live
        # head -- lacks its own exact discard, so every known tip must be covered ([CAL-02]).
        tips = sorted({tip.lower() for tip in (stored_tip, live_head) if tip})
        if not tips:
            continue  # the current tip is unknown: a historical discard cannot be matched to it
        prefix = _discard_prefix(lane)
        if not set(tips) <= _discarded_tips(snap, prefix):
            continue
        yield _violation(
            "INV-SM-06",
            task_ref=lane["task_ref"],
            lane_id=lane["lane_id"],
            branch=lane["branch"],
            evidence={
                "discard_decisions": [f"{prefix}{tip}" for tip in tips],
                "branch_tip_sha": stored_tip or live_head,
                "live_head_sha": live_head,
                "tip_source": "worktree_lanes" if stored_tip else "git_head",
                "lane_status": lane["lane_val"],
            },
        )


def _check_done_with_obligations(snap: _Snapshot) -> Iterator[dict[str, Any]]:
    done_value = HandoffStatus.DONE.value
    for task_ref, task in sorted(snap.tasks.items()):
        if task["task_val"] != done_value:
            continue
        live = [lane for lane in snap.lanes if lane["task_ref"] == task_ref and _live(lane)]
        pending = [event for event in snap.attention if event["task_ref"] == task_ref]
        lane_ids = sorted({lane["lane_id"] for lane in live} | {event["lane_id"] for event in pending}, key=str)
        for lane_id in lane_ids:
            lane_rows = [lane for lane in live if lane["lane_id"] == lane_id]
            events = [event for event in pending if event["lane_id"] == lane_id]
            yield _violation(
                "INV-SM-07",
                task_ref=task_ref,
                lane_id=lane_id,
                branch=lane_rows[0]["branch"] if lane_rows else None,
                evidence={
                    "task_status": task["task_val"],
                    "live_lane_status": lane_rows[0]["lane_val"] if lane_rows else None,
                    "undischarged_events": _bounded(f"{event['event_id']}:{event['attention_val']}" for event in events),
                },
            )


def _check_ambiguous_root(snap: _Snapshot) -> Iterator[dict[str, Any]]:
    rooted: list[str] = []
    for task_ref, task in sorted(snap.tasks.items()):
        raw = _text(task["target_worktree_path"])
        if raw is None or task["task_val"] not in _ACTIVE_TASK_KINDS:
            continue
        candidate = Path(raw) if os.path.isabs(raw) else snap.root / raw
        if Path(os.path.realpath(candidate)) == snap.root:
            rooted.append(task_ref)
    if len(rooted) < 2:
        return
    for task_ref in rooted:
        yield _violation(
            "INV-SM-08",
            task_ref=task_ref,
            lane_id=None,
            branch=None,
            evidence={
                "root_resolving_task_refs": _bounded(rooted),
                "root_resolving_count": len(rooted),
                "task_status": snap.tasks[task_ref]["task_val"],
            },
        )


def _evaluate_invariants(snap: _Snapshot) -> list[dict[str, Any]]:
    live_lanes = {(lane["task_ref"], lane["lane_id"]): lane for lane in snap.lanes if _live(lane)}
    lanes_by_branch: dict[str, dict[str, Any]] = {}
    for lane in sorted(snap.lanes, key=lambda item: (not _live(item), str(item["task_ref"]), str(item["lane_id"]))):
        if lane["branch"]:
            lanes_by_branch.setdefault(lane["branch"], lane)
    strands = list(_check_ledger_strands(snap, lanes_by_branch))
    stranded_ids = {item["evidence"]["ledger_dispatch_id"] for item in strands}
    violations = [
        *_check_duplicate_live_branches(snap),
        *_check_self_target(snap),
        *_check_stranded_pre_execution(snap, live_lanes),
        *strands,
        *_check_discarded_live(snap),
        *_check_done_with_obligations(snap),
        *_check_ambiguous_root(snap),
        *_check_unsettled_receipts(snap, lanes_by_branch, stranded_ids),
        *_check_archived_ghosts(snap),
    ]
    return sorted(
        violations,
        key=lambda item: (item["invariant_id"], str(item["task_ref"]), str(item["lane_id"]), str(item["branch"])),
    )


# --------------------------------------------------------------------------- composition


def _snapshot(
    root: Path, tables: Mapping[str, list[dict[str, Any]]], passes, jobs, ledger, receipts, refs=None
) -> _Snapshot:
    tasks: dict[str, dict[str, Any]] = {}
    for row in tables["handoff_state"]:
        task_ref = _text(row.get("task_ref"))
        if task_ref is not None:
            tasks[task_ref] = {
                "task_val": _text(row.get("status")),
                "target_branch": _text(row.get("target_branch")),
                "target_worktree_path": row.get("target_worktree_path"),
            }
    lanes = [
        {
            "task_ref": _text(row.get("task_ref")),
            "lane_id": _text(row.get("lane_id")),
            "branch": _text(row.get("branch")),
            "lane_val": _text(row.get("status")),
            "branch_tip_sha": row.get("branch_tip_sha"),
        }
        for row in tables["worktree_lanes"]
    ]
    attention = []
    for row in tables["lane_completion_events"]:
        attention_val = _text(row.get("state"))
        if attention_val in _UNDISCHARGED_ATTENTION_KINDS:
            attention.append({
                "event_id": _text(row.get("event_id")),
                "task_ref": _text(row.get("task_ref")),
                "lane_id": _text(row.get("lane_id")),
                "attention_val": attention_val,
            })
    return _Snapshot(root, tasks, lanes, attention, tables["decisions"], passes, jobs, ledger, receipts, refs)


def _latest(items: Iterable[dict[str, Any]], identity: str) -> dict[str, Any] | None:
    return max(items, key=lambda item: (item["mtime"], str(item[identity])), default=None)


def _subjects(snap: _Snapshot, violations: list[dict[str, Any]]) -> list[dict[str, Any]]:
    keys: list[tuple[str | None, str | None]] = [(lane["task_ref"], lane["lane_id"]) for lane in snap.lanes]
    laned = {lane["task_ref"] for lane in snap.lanes}
    keys.extend((task_ref, None) for task_ref in snap.tasks if task_ref not in laned)
    lanes_by_key = {(lane["task_ref"], lane["lane_id"]): lane for lane in snap.lanes}
    subjects = []
    for task_ref, lane_id in sorted(set(keys), key=lambda key: (str(key[0]), str(key[1]))):
        lane = lanes_by_key.get((task_ref, lane_id)) or {}
        task = snap.tasks.get(task_ref or "") or {}
        branch = lane.get("branch")
        latest_pass = _latest((p for p in snap.passes if (p["task_ref"], p["lane_id"]) == (task_ref, lane_id)), "pass_id")
        latest_job = _latest((j for j in snap.jobs if (j["task_ref"], j["lane_id"]) == (task_ref, lane_id)), "job_id")
        branch_rows = [row for row in snap.ledger if branch and row["subject_branch"] == branch]
        own = [
            item for item in violations
            if item["task_ref"] == task_ref and (item["lane_id"] == lane_id or item["lane_id"] is None)
        ]
        own.sort(key=lambda item: (not item["absorbing_trap"], item["invariant_id"]))
        lane_val = lane.get("lane_val")
        if own:
            waiting_on = own[0]["waiting_on"]
        elif latest_job is not None and latest_job["in_flight"]:
            waiting_on = "vm"
        elif lane_val in TERMINAL_LANE_STATUSES or (not lane and task.get("task_val") == HandoffStatus.DONE.value):
            waiting_on = "nobody"
        else:
            waiting_on = "agent"
        subjects.append({
            "task_ref": task_ref,
            "lane_id": lane_id,
            "branch": branch,
            "task_status": task.get("task_val"),
            "lane_status": lane_val,
            "latest_pass_status": latest_pass["pass_val"] if latest_pass else None,
            "remote_job_state": latest_job["token"] if latest_job else None,
            "ledger_pending_count": sum(1 for row in branch_rows if row["unsettled"]),
            "charged_rounds": sum(1 for row in branch_rows if row["charged"]),
            "absorbing_trap": any(item["absorbing_trap"] for item in own),
            "waiting_on": waiting_on,
            "next_command": own[0]["recommended_recovery"] if own else None,
        })
    return subjects


def _error(kind: str, message: str) -> dict[str, Any]:
    return {"ok": False, "schema": SCHEMA, "error": {"kind": kind, "message": message}}


def _open_transport_ids(receipts: Iterable[Mapping[str, Any]]) -> frozenset[str]:
    return frozenset(receipt["dispatch_id"] for receipt in receipts if receipt["transport_open"])


def _settled_dispatch_ids(root: Path) -> frozenset[str]:
    """Dispatch ids a fresh ledger + receipt read shows settled (the INV-SM-09 confirming read)."""
    _, _, rows, receipts = _load_review_cycle(root)
    settled = {row["dispatch_id"] for row in rows if row["settled"]}
    settled.update(receipt["dispatch_id"] for receipt in receipts if receipt["receipt_settlement"] in _SETTLED_KINDS)
    return frozenset(settled)


def evaluate_workspace_oversight(
    workspace_root: str | Path,
    *,
    task_ref: str | None = None,
    lane_id: str | None = None,
    limit: int = 200,
) -> dict[str, Any]:
    """Compose every store read-only and report cross-machine invariant violations and absorbing traps."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        return _error("invalid_argument", "limit must be a positive integer")
    try:
        root = Path(workspace_root).resolve(strict=True)
    except (OSError, RuntimeError, TypeError):
        return _error("invalid_argument", "workspace_root does not exist")
    if not root.is_dir():
        return _error("invalid_argument", "workspace_root is not a directory")

    db_observed, tables = _load_handoff_db(root)
    # Three-phase bracket ([DATA-19]): receipts open before the owner stores are read, then the owners, then the
    # ledger and receipts again. A run publishes its offload pass before it reserves transport, so a receipt
    # already open in phase 1 had its owner published before phase 2; one opened later is never judged.
    open_before_owner_read = _open_transport_ids(_load_review_cycle(root)[3])
    passes_observed, passes = _load_passes(root)
    jobs_observed, jobs = _load_remote_jobs(root)
    ledger_observed, receipts_observed, ledger, receipts = _load_review_cycle(root)
    refs_observed, refs = _load_git_refs(root)
    owner_coverage_complete = ledger_observed["availability"] == "present" and all(
        observed.get("availability") in {"present", "absent"}
        and not observed.get("truncated")
        and not observed.get("unreadable_count")
        for observed in (passes_observed, jobs_observed)
    )
    snap = _snapshot(root, tables, passes, jobs, ledger, receipts, refs)._replace(
        owner_coverage_complete=owner_coverage_complete,
        open_before_owner_read=open_before_owner_read,
        heads_known=refs_observed["availability"] in {"present", "absent"} and not refs_observed["truncated"],
    )
    violations = _evaluate_invariants(snap)
    if any(item["invariant_id"] == "INV-SM-09" for item in violations):
        # Phase 4 ([DATA-19]): the shell publishes native_completion before it harvests and settles, so the
        # phase-3 ledger can predate a settlement the phase-3 receipt already reflects. Re-read both after the
        # decision; a dispatch settled by then was harvested mid-scan, not stranded.
        settled = _settled_dispatch_ids(root)
        violations = [
            item for item in violations
            if item["invariant_id"] != "INV-SM-09" or item["evidence"]["dispatch_id"] not in settled
        ]
    subjects = _subjects(snap, violations)

    if task_ref is not None:
        subjects = [item for item in subjects if item["task_ref"] == task_ref]
        violations = [item for item in violations if item["task_ref"] == task_ref]
    if lane_id is not None:
        lane_tasks = {lane["task_ref"] for lane in snap.lanes if lane["lane_id"] == lane_id}
        subjects = [item for item in subjects if item["lane_id"] == lane_id]
        violations = [
            item for item in violations
            if item["lane_id"] == lane_id or (item["lane_id"] is None and item["task_ref"] in lane_tasks)
        ]

    by_waiting_on = Counter(item["waiting_on"] for item in violations)
    return {
        "ok": True,
        "schema": SCHEMA,
        "workspace_root": root.as_posix(),
        "compositions_declaration": _load_compositions(root),
        "stores_observed": {
            "handoff_db": db_observed,
            "offload_passes": passes_observed,
            "remote_jobs": jobs_observed,
            "review_cycle_ledger": ledger_observed,
            "review_cycle_dispatch": receipts_observed,
            "git_refs": refs_observed,
        },
        "summary": {
            "subject_count": len(subjects),
            "violation_count": len(violations),
            "absorbing_trap_count": sum(1 for item in violations if item["absorbing_trap"]),
            "by_invariant": dict(sorted(Counter(item["invariant_id"] for item in violations).items())),
            "by_waiting_on": {key: by_waiting_on[key] for key in _WAITING_ON_KINDS if by_waiting_on[key]},
        },
        "subjects": subjects[:limit],
        "invariant_violations": violations[:limit],
    }


# --------------------------------------------------------------------------- CLI


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="workbay fleet oversee",
        description="Read-only cross-store state-machine oversight: invariant violations and absorbing traps.",
    )
    parser.add_argument(
        "--workspace-root", "--root", dest="workspace_root", default=".",
        help="Workspace root to inspect (default: .); --root is an alias.",
    )
    parser.add_argument("--task-ref", default=None, help="Only report this task.")
    parser.add_argument("--lane-id", default=None, help="Only report this lane.")
    parser.add_argument("--limit", type=int, default=200, help="Maximum subjects/violations listed (default: 200).")
    parser.add_argument("--fail-on-trap", action="store_true", help="Exit 1 when any absorbing trap is detected.")
    parser.add_argument("--json", action="store_true", help="Emit compact single-line JSON.")
    return parser


def _emit(payload: Mapping[str, Any], compact: bool) -> None:
    if compact:
        sys.stdout.write(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n")
    else:
        sys.stdout.write(json.dumps(payload, sort_keys=True, indent=2) + "\n")


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.limit <= 0:
        _emit(_error("usage", "--limit must be a positive integer"), args.json)
        return 2
    payload = evaluate_workspace_oversight(
        args.workspace_root, task_ref=args.task_ref, lane_id=args.lane_id, limit=args.limit
    )
    _emit(payload, args.json)
    if not payload["ok"]:
        return 2
    if args.fail_on_trap and payload["summary"]["absorbing_trap_count"] > 0:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
