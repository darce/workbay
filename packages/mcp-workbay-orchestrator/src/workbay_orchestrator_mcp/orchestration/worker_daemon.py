#!/usr/bin/env python3
"""Worker daemon: poll for lane work, run implementation/review/fix cycles, emit one final handoff.

Usage:
    python3 scripts/mcp/worker_daemon.py \
        --orchestrator-root . --task-ref <task> --lane-id <lane> \
        --worktree-path ../example-repo-<lane> \
        [--single-pass] [--max-review-cycles 3] [--max-repeated-state 2] [--poll-interval 30] [--dry-run]
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import logging
import os
import re
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Mapping
from contextlib import closing, suppress
from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workbay_protocol import reasoning_effort as model_routing

if TYPE_CHECKING:
    from workbay_handoff_mcp.validation_lane import NativeValidationResult

    from workbay_orchestrator_mcp.orchestration.lane_routing import RoutingQuad
    from workbay_orchestrator_mcp.orchestration.merge_classification_doc_only import DocOnlyClassification

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
PACKAGE_SRC = SCRIPT_DIR.parents[1]
if str(PACKAGE_SRC) not in sys.path:
    sys.path.insert(0, str(PACKAGE_SRC))

from _env import WORKER_REASONING_EFFORT_CHOICES, pythonpath_env, resolve_lane_python
from adapters.grok_session_tokens import (
    USAGE_SOURCE_GROK_CONTEXT_DELTA as _USAGE_SOURCE_GROK_CONTEXT_DELTA,
)
from backend_registry import (
    backend_supports_adapter_timeout_bounds,
    backend_supports_token_budget_cycle_bounds,
    cost_class_for_backend,
    get_backend_choices,
)
from lane_test_cmd import TEST_CMD_NOT_SUPPLIED, lane_row_test_cmd_read_failure, resolve_dispatch_test_cmd
from orchestrator_helpers import _normalize_text, rotate_jsonl_if_needed

from workbay_orchestrator_mcp.orchestration.worker_lock import (
    purge_stale_worker_locks,
    release_worker_lock,
    try_acquire_worker_lock,
)

_MAX_LOG_BYTES = 1_000_000
_STATUS_FILE_VERSION = 1
_OBSERVABILITY_HISTORY_LIMIT = 20
_DEFAULT_DORMANT_POLL_DEADLINE = 120
# Match codex_lane_config.LANE_TIMEOUT_S: dormant lane-lock ownership gets the
# same established 300-second absolute bound as an individual lane turn.
_DEFAULT_DORMANT_MAX_WALL_CLOCK_SECONDS = 300
ADMISSION_DEFER_BREAKER_THRESHOLD = 3
ADMISSION_DEFER_SLEEP_POLL_MULTIPLIER = 3
_DEFAULT_AGE_PROBE_TIMEOUT_SECONDS = 5.0
_N3_RECLAIM_INTERVAL_SECONDS = 300.0
_N3_RECLAIM_MAX_SECONDS = 2.0
_N3_RECLAIM_MAX_ITEMS = 200
_N3_RECLAIM_MAX_SCAN = 2048
_CHECKPOINT_GIT_TIMEOUT_SECONDS = 30.0
_HANDOFF_QUARANTINE_LIMIT = 20
_DEGENERATE_NO_ATTEMPT_RETRY_BUDGET = 1
AGE_PROBE_EXPIRED = "expired"
AGE_PROBE_FRESH = "fresh"
AGE_PROBE_POLL_ERROR = "poll_error"
AGE_PROBE_ERROR_REASON = "age_probe_error"
AGE_PROBE_TIMEOUT_REASON = "age_probe_timeout"
POLL_ERROR_SKIP_REASON = "poll_error_skip"
POLL_ERROR_CEILING = 8
POLL_ERROR_CEILING_REASON = "poll_error_ceiling"
POLL_CHECK_TIMEOUT_SECONDS = 60
SIGNAL_KILLED_REASON = "signal_killed"
DAEMON_EXIT_WITH_WORK = "daemon_exit_with_work"
CHECKPOINT_TIMEOUT_REASON = "checkpoint_timeout"
CONVERGED_REVIEW_MISSING_IMPLEMENTATION_RESULT = "converged_review_missing_implementation_result"
BACKEND_CHOICES = get_backend_choices()
SESSION_MODE_CHOICES = ("fresh_turn", "shared_lane")
logger = logging.getLogger(__name__)


def _poll_sleep(seconds: float) -> None:
    """Sleep between worker-loop polls through a patchable module seam."""
    time.sleep(seconds)


# Remote-admissible resumable_reason values accepted as execute_stop_reason
# control keys. Derived from stop_reasons.STOP_REASON_REGISTRY
# (remote_admissible=True only). Host-local reasons such as max_turns are
# checkpoint-eligible but never admitted from a remote payload (E8R2-L2-04).
#
# Import via the package path — not a bare ``from stop_reasons import ...`` —
# so this binding is the same object as package consumers see. A bare import
# after inserting SCRIPT_DIR on sys.path dual-loads stop_reasons.py under a
# second sys.modules key and breaks identity (SREG-R1-G-01).
from workbay_handoff_mcp.db_writer_liveness import (  # noqa: E402
    WRITER_HEARTBEAT_STALE_SECONDS,
)

from workbay_orchestrator_mcp.orchestration import dispatch_breaker  # noqa: E402
from workbay_orchestrator_mcp.orchestration.learned_wave_cap import LockDeadlineExceeded  # noqa: E402
from workbay_orchestrator_mcp.orchestration.offload_preflight import (  # noqa: E402
    OffloadPreflightError,
    check_disk_headroom,
)
from workbay_orchestrator_mcp.orchestration.remote_agent_root import resolve_remote_agent_root  # noqa: E402
from workbay_orchestrator_mcp.orchestration.stop_reasons import (
    REMOTE_ADMISSIBLE_STOP_REASONS as _ALLOWED_EXECUTE_STOP_REASONS,
)

# Host pass control outcome; it is not a stop reason authored by a remote agent.
_PASS_LOCAL_EXEC_STOP_REASONS = frozenset({"remote_job_pending"})
from workbay_orchestrator_mcp.orchestration.stop_reasons import (  # noqa: E402
    SALVAGE_STOP_REASONS as _SALVAGE_STOP_REASONS,
)
from workbay_orchestrator_mcp.orchestration.stop_reasons import (  # noqa: E402
    STOP_REASONS_CHECKPOINT as _CHECKPOINT_ELIGIBLE_STOP_REASONS,
)
from workbay_orchestrator_mcp.orchestration.stop_reasons import (  # noqa: E402  # noqa: E402
    UNKNOWN_REMOTE_STOP,
    admission_defer_summary,
)

# ---------------------------------------------------------------------------
# JSONL logger
# ---------------------------------------------------------------------------


def _log(lane_id: str, log_dir: Path, level: str, event: str, **extra: Any) -> None:
    """Append one JSONL record to ``<log_dir>/worker-<lane_id>.jsonl``."""
    log_dir.mkdir(parents=True, exist_ok=True)
    entry: dict[str, Any] = {
        "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "lane": lane_id,
        "level": level,
        "event": event,
        **extra,
    }
    path = log_dir / f"worker-{lane_id}.jsonl"
    rotate_jsonl_if_needed(path, _MAX_LOG_BYTES)
    with path.open("a") as fh:
        fh.write(json.dumps(entry, default=str) + "\n")
    # Also print for interactive visibility.
    preview_parts: list[str] = []
    for key in ("cycle", "elapsed_seconds", "finding_count", "passed", "interval", "pid"):
        if key in extra:
            preview_parts.append(f"{key}={extra[key]}")
    for key in ("result_path", "error", "stderr_tail", "stdout_tail"):
        value = extra.get(key)
        if not value:
            continue
        text = str(value).replace("\n", " ")
        if len(text) > 160:
            text = text[:157] + "..."
        preview_parts.append(f"{key}={text}")
    suffix = f" {' '.join(preview_parts)}" if preview_parts else ""
    print(f"[{level}] {event}{suffix}", flush=True)


# ---------------------------------------------------------------------------
# Graceful shutdown flag (set by SIGTERM handler)
# ---------------------------------------------------------------------------

_shutdown_requested: bool = False


def _handle_sigterm(signum: int, frame: object) -> None:
    global _shutdown_requested
    _shutdown_requested = True


# ---------------------------------------------------------------------------
# Exclusive per-lane lock (flock + heartbeat lease + fencing token)
# ---------------------------------------------------------------------------


def _fence_path(state_dir: Path, lane_id: str) -> Path:
    return state_dir / f"worker-{lane_id}.fence.json"


def read_highest_fencing_token(state_dir: Path, lane_id: str) -> int:
    """Return the persisted highest-seen fencing token for ``lane_id`` (0 if none)."""
    path = _fence_path(state_dir, lane_id)
    if not path.exists():
        return 0
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return 0
    if not isinstance(raw, dict):
        return 0
    try:
        return int(raw.get("highest_seen") or 0)
    except (TypeError, ValueError):
        return 0


def persist_highest_fencing_token(state_dir: Path, lane_id: str, token: int) -> None:
    """Atomically persist ``token`` as the highest-seen fencing token."""
    state_dir.mkdir(parents=True, exist_ok=True)
    path = _fence_path(state_dir, lane_id)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps({"highest_seen": int(token)}, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def mint_fencing_token(state_dir: Path, lane_id: str) -> int:
    """Mint a token strictly greater than any previously seen for this lane.

    The counter is a monotonic integer persisted beside the lock — never a
    wall-clock value (clocks go backwards).
    """
    token = read_highest_fencing_token(state_dir, lane_id) + 1
    persist_highest_fencing_token(state_dir, lane_id, token)
    return token


def apply_lane_row_write(
    state_dir: Path,
    lane_id: str,
    *,
    fencing_token: int,
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Write lane state only when ``fencing_token`` is not stale.

    Enforcement lives at the resource: a client-side lease check is not
    enough. A token lower than the highest seen is refused; the current
    (or newer) token is accepted.
    """
    token = int(fencing_token)
    highest = read_highest_fencing_token(state_dir, lane_id)
    if token < highest:
        return {
            "ok": False,
            "error": "stale_fencing_token",
            "fencing_token": token,
            "highest_seen": highest,
        }
    if token > highest:
        persist_highest_fencing_token(state_dir, lane_id, token)
        highest = token
    row = dict(payload or {})
    row["fencing_token"] = token
    row["highest_seen_fencing_token"] = highest
    state_dir.mkdir(parents=True, exist_ok=True)
    (state_dir / f"worker-{lane_id}.status.json").write_text(
        json.dumps(row, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    return {"ok": True, "fencing_token": token, "highest_seen": highest}


class WorkerLock:
    """flock-based exclusive lock so only one daemon runs per lane.

    The kernel releases the flock on process death (including SIGKILL). The
    lock payload is a heartbeat+TTL lease; the fencing token is a monotonic
    counter persisted beside the lock.
    """

    def __init__(self, lane_id: str, state_dir: Path) -> None:
        self._lane_id = lane_id
        self._state_dir = state_dir
        self._lock_path = state_dir / f"worker-{lane_id}.lock"
        self._fh: Any = None
        self.fencing_token: int | None = None

    def _write_lease_payload(self) -> None:
        if self._fh is None or self.fencing_token is None:
            return
        payload = {
            "pid": os.getpid(),
            "fencing_token": self.fencing_token,
            "heartbeat_ts": time.time(),
            "lease_ttl_seconds": WRITER_HEARTBEAT_STALE_SECONDS,
        }
        self._fh.seek(0)
        self._fh.truncate()
        self._fh.write(json.dumps(payload))
        self._fh.flush()
        try:
            os.fsync(self._fh.fileno())
        except OSError:
            pass

    def acquire(self) -> bool:
        """Try to acquire the lock.  Returns True on success."""
        purge_stale_worker_locks(self._state_dir)
        try:
            self._fh = try_acquire_worker_lock(self._lock_path)
        except OSError:
            return False
        if self._fh is None:
            return False
        try:
            self.fencing_token = mint_fencing_token(self._state_dir, self._lane_id)
            self._write_lease_payload()
        except BaseException:
            release_worker_lock(self._fh)
            self._fh = None
            self.fencing_token = None
            raise
        return True

    def refresh_heartbeat(self) -> None:
        """Refresh ``heartbeat_ts`` on the held lock (one poll-cycle pulse)."""
        if self._fh is None or self.fencing_token is None:
            return
        self._write_lease_payload()

    def release(self) -> None:
        if self._fh is None:
            return
        release_worker_lock(self._fh)
        self._fh = None
        self.fencing_token = None


# ---------------------------------------------------------------------------
# Actionable-work detection
# ---------------------------------------------------------------------------


_NO_WORK_EXIT = 3
_WAITING_EXIT = 4


def poll_lane_state(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    worktree_path: Path,
) -> str:
    """Return one of ``actionable``, ``idle``, or ``waiting``.

    Exit code 3 means the lane is idle. Exit code 4 means the worker
    already handed control back to the orchestrator and should remain
    dormant until a new dispatch arrives. Any other non-zero exit
    indicates a runtime/config error and raises ``RuntimeError`` so the
    caller can surface it instead of silently sleeping.
    """
    cmd = [
        resolve_lane_python(orchestrator_root),
        str(SCRIPT_DIR / "lane_prompt.py"),
        "--orchestrator-root",
        str(orchestrator_root),
        "--task-ref",
        task_ref,
        "--lane-id",
        lane_id,
        "--worktree-path",
        str(worktree_path),
        "--check",
    ]
    env = pythonpath_env(orchestrator_root, task_ref=task_ref, lane_id=lane_id)
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=False,
            env=env,
            timeout=POLL_CHECK_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(f"lane_prompt.py --check timed out after {POLL_CHECK_TIMEOUT_SECONDS}s") from exc
    if result.returncode == 0:
        return "actionable"
    if result.returncode == _NO_WORK_EXIT:
        return "idle"
    if result.returncode == _WAITING_EXIT:
        return "waiting"
    raise RuntimeError(f"lane_prompt.py --check failed (exit {result.returncode}):\n{result.stderr.strip()}")


class _LaneParams(dict[str, Any]):
    """Lane parameters with an out-of-band typed row-read failure."""

    def __init__(self, *args: Any, row_read_note: dict[str, Any] | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.row_read_note = row_read_note


def _failed_lane_params(task_ref: str, lane_id: str, error: object, *, cause: str | None = None) -> _LaneParams:
    return _LaneParams(
        row_read_note=lane_row_test_cmd_read_failure(
            task_ref=task_ref,
            lane_id=lane_id,
            error=error,
            cause=cause,
        )
    )


def _fetch_mcp_lane_params(orchestrator_root: Path, task_ref: str, lane_id: str) -> dict[str, Any]:
    """Fetch the dynamic routing snapshot and self-verify parameters from MCP."""
    try:
        # Avoid circular or heavy imports at module level
        from workbay_handoff_mcp import api  # noqa: PLC0415
        from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

        from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415

        config = RuntimeConfig.for_repo(orchestrator_root)
        api.configure_runtime(config)

        page_size = 100
        offset = 0
        while True:
            data = manage_worktree_lane(
                operation="list",
                task_ref=task_ref,
                status="all",
                limit=page_size,
                offset=offset,
            )
            if not isinstance(data, dict) or not data.get("ok"):
                error = (
                    data.get("error", "lane list returned not ok") if isinstance(data, dict) else "invalid lane list"
                )
                return _failed_lane_params(task_ref, lane_id, error, cause="list_not_ok")

            lanes = data.get("lanes", [])
            if not isinstance(lanes, list):
                return _failed_lane_params(task_ref, lane_id, "lane list lanes is not a list", cause="invalid_page")
            for lane in lanes:
                if isinstance(lane, dict) and lane.get("lane_id") == lane_id:
                    routing = {key: lane.get(key) for key in ("model", "backend", "reasoning_effort", "speed", "tier")}
                    return _LaneParams(
                        {
                            **routing,
                            "test_cmd": lane.get("test_cmd"),
                            "lane_kind": lane.get("lane_kind"),
                        }
                    )

            has_more = data.get("has_more")
            total_matching = data.get("total_matching")
            # Older handoff ports did not advertise pagination. Their short
            # pages are terminal; a full page without metadata is ambiguous
            # and must not be mistaken for an exhaustive lookup.
            if has_more is None and total_matching is None and len(lanes) < page_size:
                return _failed_lane_params(task_ref, lane_id, "lane row not found", cause="missing_lane")
            if not isinstance(has_more, bool):
                return _failed_lane_params(
                    task_ref, lane_id, "lane list missing boolean has_more", cause="invalid_page"
                )
            if type(total_matching) is not int or total_matching < 0:
                return _failed_lane_params(
                    task_ref,
                    lane_id,
                    "lane list missing non-negative total_matching",
                    cause="invalid_page",
                )
            next_offset = offset + len(lanes)
            if has_more:
                if not lanes or next_offset >= total_matching:
                    return _failed_lane_params(
                        task_ref,
                        lane_id,
                        "lane list pagination made no valid progress",
                        cause="invalid_page",
                    )
                offset = next_offset
                continue
            if next_offset != total_matching:
                return _failed_lane_params(
                    task_ref,
                    lane_id,
                    "lane list total_matching disagrees with collected rows",
                    cause="invalid_page",
                )
            return _failed_lane_params(task_ref, lane_id, "lane row not found", cause="missing_lane")
    except (
        ImportError,
        FileNotFoundError,
        KeyError,
        OSError,
        TypeError,
        ValueError,
        json.JSONDecodeError,
        sqlite3.Error,
    ) as exc:
        logger.warning("lane params unavailable for %s/%s: %s", task_ref, lane_id, exc)
        return _failed_lane_params(task_ref, lane_id, exc)


def has_actionable_work(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    worktree_path: Path,
) -> bool:
    """Backwards-compatible bool wrapper used by older callers/tests."""
    return (
        poll_lane_state(
            orchestrator_root=orchestrator_root,
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
        )
        == "actionable"
    )


# ---------------------------------------------------------------------------
# Verification (make lane-check)
# ---------------------------------------------------------------------------

# GNU make maps every non-zero recipe exit to process exit 2. The four-way
# vocabulary therefore lives in LANE_GATE_STATUS= tokens, not in returncode.
# A bound is mandatory: an unbounded wait here holds the lane verify slot.
_LANE_CHECK_TIMEOUT_SECONDS = 1800
_LANE_GATE_STATUS_RE = re.compile(r"^LANE_GATE_STATUS=(\S+)", re.MULTILINE)
_LANE_GATE_REASON_RE = re.compile(r"^LANE_GATE_REASON=(\S+)", re.MULTILINE)
_LANE_GATE_STYLE_DEBT_RE = re.compile(r"^LANE_GATE_STYLE_DEBT=([^\r\n]*)", re.MULTILINE)
_LANE_GATE_TERMINAL_RE = re.compile(r"^LANE_GATE_TERMINAL=1\s*$", re.MULTILINE)
_LANE_GATE_ADVISORY_RE = re.compile(r"^LANE_GATE_ADVISORY=(.*)$", re.MULTILINE)
_MISSING_TARGET_RE = re.compile(r"No rule to make target", re.IGNORECASE)
_MAKE_ABORT_RE = re.compile(
    r"(?:^|\n)(?:make(?:\[\d+\])?:|[^:\n]+:\d+:) \*\*\* "
    r"(?!\[[^\]]+\] Error \d+).*?(?:Stop\.|$)",
    re.IGNORECASE,
)
_KNOWN_LANE_GATE_STATUSES = frozenset({"passed", "skipped", "failed", "system_error", "timed_out"})
_GENERIC_VERIFY_BLOCKER = "Lane verification failed after review convergence."
_TIMED_OUT_BLOCKER = "Lane verification timed out waiting for make lane-check."
_SYSTEM_ERROR_BLOCKER = "Lane verification could not run (harness system_error)."


class LaneGateResult(dict):
    """Observability dict that is truthy only when the gate passed.

    Callers outside this file (offload_pass, exhaustion) still treat the
    verify return as a bool. A plain dict is always truthy, which would
    promote failed/skipped/system_error to success. Only ``passed`` is True.
    """

    style_debt: int
    advisories: list[str]

    def __bool__(self) -> bool:
        return self.get("passed") is True


def _lane_check_timeout_seconds() -> int:
    raw = os.environ.get("WORKBAY_LANE_CHECK_TIMEOUT", str(_LANE_CHECK_TIMEOUT_SECONDS))
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return _LANE_CHECK_TIMEOUT_SECONDS
    return value if value > 0 else _LANE_CHECK_TIMEOUT_SECONDS


def _stream_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    if isinstance(value, str):
        return value
    return ""


def interpret_lane_gate(
    *,
    returncode: int | None,
    stdout: object = "",
    stderr: object = "",
    timed_out: bool = False,
    command_missing: bool = False,
) -> LaneGateResult:
    """Parse make streams into the four-way (plus timed_out) gate vocabulary.

    Status tokens are taken from stdout only — that is the rail's stream.
    A subject command can write ``LANE_GATE_STATUS=`` to stderr; that must
    not outrank the rail. ``No rule to make target`` is a harness
    ``system_error``, not a clean skip. A ``passed`` token that disagrees
    with a nonzero process exit is refused. Style-debt and advisory tokens use
    the same stdout-only rail and are additive observability fields.
    """
    stdout_text = _stream_text(stdout)
    stderr_text = _stream_text(stderr)
    combined = f"{stdout_text}\n{stderr_text}"
    # The rail writes LANE_GATE_STATUS to stdout. Concatenating stderr after
    # stdout and taking the last match lets a subject command forge
    # LANE_GATE_STATUS=passed on stderr and outrank the rail's honest failed.
    status_matches = list(_LANE_GATE_STATUS_RE.finditer(stdout_text))
    terminal_matches = list(_LANE_GATE_TERMINAL_RE.finditer(stdout_text))
    stdout_tokens = [match.group(1) for match in status_matches]
    terminal_marker = terminal_matches[0] if terminal_matches else None
    terminal_boundary = terminal_marker.start() if terminal_marker else None

    def _rail_matches(pattern: re.Pattern[str]) -> list[re.Match[str]]:
        matches = list(pattern.finditer(stdout_text))
        if terminal_boundary is None:
            return matches
        # Once the lane-gate rail has emitted its terminal marker, subject
        # commands may still be draining stdout. Their look-alike telemetry is
        # outside the authenticated rail segment and must not overwrite it.
        return [match for match in matches if match.start() < terminal_boundary]

    reasons = [match.group(1) for match in _rail_matches(_LANE_GATE_REASON_RE)]
    style_debt_matches = _rail_matches(_LANE_GATE_STYLE_DEBT_RE)
    advisories = [match.group(1) for match in _rail_matches(_LANE_GATE_ADVISORY_RE)]
    style_debt = 0
    style_debt_reported = False
    if style_debt_matches:
        raw_style_debt = style_debt_matches[-1].group(1).strip()
        try:
            parsed_style_debt = int(raw_style_debt, 10)
        except (TypeError, ValueError):
            advisories.append("style_debt_unparseable")
        else:
            if parsed_style_debt >= 0:
                style_debt = parsed_style_debt
                style_debt_reported = True
            else:
                advisories.append("style_debt_unparseable")
    token = stdout_tokens[-1] if stdout_tokens else None
    reason = reasons[-1] if reasons else None
    terminal_forgery = bool(terminal_marker and any(match.start() > terminal_marker.end() for match in status_matches))

    if timed_out:
        status = "timed_out"
        reason = reason or "timeout"
    elif command_missing:
        status = "system_error"
        reason = reason or "unresolvable_command"
    elif terminal_forgery:
        status = "system_error"
        reason = "terminal_status_forgery"
    elif token in _KNOWN_LANE_GATE_STATUSES:
        status = token
    elif token:
        status = "system_error"
        reason = reason or "unknown_status"
    elif _MISSING_TARGET_RE.search(combined):
        # Harness fault: the rail never loaded. A declared empty
        # test_commands list emits LANE_GATE_STATUS=skipped on stdout and
        # is handled above. missing_target used to share that token and
        # become merge_ready.
        status = "system_error"
        reason = reason or "missing_target"
    elif _MAKE_ABORT_RE.search(combined):
        status = "system_error"
        reason = reason or "make_abort"
    else:
        status = "system_error"
        reason = reason or "no_rail_token"

    if status == "passed" and not timed_out and returncode is not None and returncode != 0:
        status = "system_error"
        reason = reason or "status_exit_disagreement"

    return LaneGateResult(
        status=status,
        reason=reason,
        skipped=status == "skipped",
        passed=status == "passed",
        exit_code=124 if timed_out else (returncode if returncode is not None else 1),
        output_tail=_tail_text(stdout_text + stderr_text),
        injected_env=[],
        style_debt=style_debt,
        style_debt_reported=style_debt_reported,
        advisories=advisories,
    )


def _build_lane_check_command(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    worktree_path: Path,
) -> list[str]:
    """Build the one judge-pinned lane-check command used by all consumers."""
    root = Path(orchestrator_root).resolve()
    makefile = (root / "Makefile").resolve()
    judge_root = makefile.parent
    return [
        "make",
        "-f",
        str(makefile),
        "-C",
        str(worktree_path),
        f"JUDGE_ROOT={judge_root}",
        f"ORCHESTRATOR_ROOT={root}",
        "lane-check",
        f"TASK={task_ref}",
        f"LANE={lane_id}",
    ]


@dataclass
class _ProcessIdentity:
    __module__ = "builtins"

    pid: int
    uid: int
    start: str
    handle: int | None


def _process_identity(pid: int) -> tuple[int, str, int, int, str]:
    """Read UID and start identity independently of pidfd availability."""
    if not sys.platform.startswith("linux"):
        result = subprocess.run(
            ["ps", "-p", str(pid), "-o", "uid=,ppid=,pgid=,stat=,lstart="],
            capture_output=True,
            text=True,
            timeout=0.2,
            check=False,
            env={**os.environ, "LC_ALL": "C"},
        )
        fields = result.stdout.split()
        if result.returncode == 1 and not fields and not result.stderr.strip():
            raise ProcessLookupError(pid)
        if result.returncode:
            raise OSError("process start probe failed")
        if len(fields) != 9:
            raise OSError("missing process start identity")
        return int(fields[0]), " ".join(fields[4:]), int(fields[1]), int(fields[2]), fields[3][0]
    root = Path(f"/proc/{pid}")
    fields = (root / "stat").read_text().rsplit(")", 1)[1].split()
    uid = root.stat().st_uid
    start = fields[19]
    if not start:
        raise OSError("missing process start identity")
    return uid, start, int(fields[1]), int(fields[2]), fields[0]


def _bind_process(pid: int) -> _ProcessIdentity:
    before = _process_identity(pid)
    handle = None
    if sys.platform.startswith("linux") and hasattr(os, "pidfd_open") and hasattr(signal, "pidfd_send_signal"):
        try:
            handle = os.pidfd_open(pid)
        except OSError:
            pass
    try:
        if _process_identity(pid) != before:
            raise OSError("process identity changed while binding")
        return _ProcessIdentity(pid, before[0], before[1], handle)
    except BaseException:
        if handle is not None:
            os.close(handle)
        raise


def _process_descendant_pids(parent_pid: int, deadline: float) -> list[_ProcessIdentity]:
    """Snapshot the tree and retain handles; failed inventory is never empty success."""
    children: dict[int, list[int]] = {}
    identities: dict[int, tuple[int, str]] = {}
    records: list[_ProcessIdentity] = []
    try:
        if sys.platform.startswith("linux"):
            pids = [int(entry.name) for entry in Path("/proc").iterdir() if entry.name.isdecimal()]
        else:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise OSError("inventory deadline exceeded")
            result = subprocess.run(
                ["ps", "-axo", "pid=,ppid=,pgid=,uid=,stat=,lstart="],
                capture_output=True,
                text=True,
                check=True,
                timeout=remaining,
                env={**os.environ, "LC_ALL": "C"},
            )
            if result.returncode:
                raise OSError("process inventory failed")
            for line in result.stdout.splitlines():
                if time.monotonic() >= deadline:
                    raise OSError("inventory deadline exceeded")
                fields = line.split()
                try:
                    pid, ppid = int(fields[0]), int(fields[1])
                except (ValueError, IndexError):
                    # Without a parent edge we cannot exclude a truncated child.
                    raise OSError("incomplete process inventory")
                children.setdefault(ppid, []).append(pid)
                try:
                    if len(fields) != 10:
                        raise ValueError("missing process start identity")
                    int(fields[2])  # Validate the process group, too.
                    identities[pid] = int(fields[3]), " ".join(fields[5:])
                except ValueError:
                    # Preserve the edge: malformed owned records must fail below.
                    continue
            if parent_pid not in identities:
                raise OSError("root missing from process inventory")
            pids = []
        for pid in pids:
            if time.monotonic() >= deadline:
                raise OSError("inventory deadline exceeded")
            try:
                identity = _process_identity(pid)
            except (FileNotFoundError, ProcessLookupError):
                continue
            children.setdefault(identity[2], []).append(pid)
            identities[pid] = identity[:2]
        pending = list(children.get(parent_pid, []))
        seen = {parent_pid}
        while pending:
            if time.monotonic() >= deadline:
                raise OSError("inventory deadline exceeded")
            pid = pending.pop()
            if pid in seen:
                raise OSError("inconsistent process tree")
            seen.add(pid)
            if pid not in identities:
                raise OSError("missing descendant process identity")
            if sys.platform.startswith("linux"):
                records.append(_bind_process(pid))
            else:
                uid, start = identities[pid]
                records.append(_ProcessIdentity(pid, uid, start, None))
            if (records[-1].uid, records[-1].start) != identities[pid]:
                raise OSError("descendant identity changed after inventory")
            pending.extend(children.get(pid, []))
        return records
    except BaseException:
        for record in records:
            if record.handle is not None:
                os.close(record.handle)
        raise


def _identity_live(record: _ProcessIdentity, *, leader: bool = False) -> bool:
    import select

    if record.handle is not None and select.select([record.handle], [], [], 0)[0]:
        return False
    try:
        uid, start, _, group, state = _process_identity(record.pid)
    except (FileNotFoundError, ProcessLookupError):
        return False
    if (
        uid != os.getuid()
        or uid != record.uid
        or start != record.start
        or record.pid in {os.getpid(), os.getpgrp(), os.getsid(0)}
        or group == os.getpgrp()
        or (leader and group != record.pid)
    ):
        raise OSError("process ownership or identity mismatch")
    return state != "Z"


def _run_lane_check_process(
    cmd: list[str], *, timeout_seconds: int, env: dict[str, str] | None = None
) -> subprocess.CompletedProcess[str]:
    """Bound timeout cleanup, using identity-bound signals for detached children."""
    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
        env=env,
    )
    leader = None
    try:
        leader = _bind_process(process.pid)
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        pass
    try:
        try:
            stdout, stderr = process.communicate(timeout=timeout_seconds)
        except subprocess.TimeoutExpired as exc:
            deadline = time.monotonic() + 2
            records: list[_ProcessIdentity] = []
            unknown = False
            descendants_unobserved = False
            group_killed = False
            signaled: list[int] = []
            survivors: list[int] = []
            stdout, stderr = exc.output, exc.stderr
            try:
                if leader is None or not _identity_live(leader, leader=True):
                    raise OSError("root identity unavailable")
                records = _process_descendant_pids(process.pid, deadline)
            except (OSError, ValueError, IndexError, subprocess.SubprocessError):
                unknown = True
                descendants_unobserved = True
            try:
                if time.monotonic() >= deadline:
                    raise OSError("cleanup deadline exceeded")
                if leader is None or not _identity_live(leader, leader=True):
                    raise OSError("root identity unavailable")
                if time.monotonic() >= deadline:
                    raise OSError("cleanup deadline exceeded")
                # Popen has not reaped the leader, so its PID cannot be reused.
                os.killpg(process.pid, signal.SIGKILL)
                group_killed = True
            except (OSError, ValueError, IndexError, subprocess.SubprocessError):
                unknown = True
                survivors.append(process.pid)
            try:
                for record in records:
                    try:
                        if time.monotonic() >= deadline:
                            raise OSError("cleanup deadline exceeded")
                        if _identity_live(record):
                            if time.monotonic() >= deadline:
                                raise OSError("cleanup deadline exceeded")
                            if record.handle is not None:
                                signal.pidfd_send_signal(record.handle, signal.SIGKILL)
                            else:
                                # UID/start were rechecked immediately above. Numeric kill
                                # retains a residual re-check -> kill PID-reuse race.
                                os.kill(record.pid, signal.SIGKILL)
                            signaled.append(record.pid)
                    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
                        unknown = True
                        survivors.append(record.pid)
                pending = [record for record in records if record.pid not in survivors]
                while pending and time.monotonic() < deadline:
                    remaining = []
                    for index, record in enumerate(pending):
                        if time.monotonic() >= deadline:
                            unknown = True
                            remaining.extend(pending[index:])
                            break
                        try:
                            if _identity_live(record):
                                remaining.append(record)
                        except (OSError, ValueError, IndexError, subprocess.SubprocessError):
                            unknown = True
                            survivors.append(record.pid)
                    pending = remaining
                    if pending:
                        time.sleep(min(0.01, max(0, deadline - time.monotonic())))
                survivors.extend(record.pid for record in pending)
                try:
                    stdout, stderr = process.communicate(timeout=max(0, deadline - time.monotonic()))
                except subprocess.TimeoutExpired as drain:
                    unknown = True
                    if process.poll() is None:
                        survivors.append(process.pid)
                    stdout, stderr = drain.output or stdout, drain.stderr or stderr
                    if process.stdout is not None:
                        process.stdout.close()
                    if process.stderr is not None:
                        process.stderr.close()
                outcome = "unknown" if unknown or survivors else "confirmed"
                logger.warning(
                    "lane-check timeout cleanup %s",
                    outcome,
                    extra={
                        "event": "cleanup_unknown" if outcome == "unknown" else "lane_check_cleanup_confirmed",
                        "cleanup_outcome": outcome,
                        "group_kill_sent": group_killed,
                        "direct_descendant_signals": signaled,
                        "survivor_pids": survivors,
                        "descendants_unobserved": descendants_unobserved,
                    },
                )
                error = subprocess.TimeoutExpired(cmd, timeout_seconds, output=stdout, stderr=stderr)
                error.cleanup_outcome = outcome
                error.survivor_pids = survivors
                error.descendants_unobserved = descendants_unobserved
                raise error from exc
            finally:
                for record in records:
                    if record.handle is not None:
                        os.close(record.handle)
        return subprocess.CompletedProcess(cmd, process.returncode, stdout, stderr)
    finally:
        if leader is not None and leader.handle is not None:
            os.close(leader.handle)


def _run_lane_check(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    worktree_path: Path,
    timeout: int | None = None,
) -> LaneGateResult:
    """Run ``make lane-check`` and return the parsed gate outcome.

    Strategy: parse ``LANE_GATE_STATUS=`` at this consumer. GNU make cannot
    keep a four-way exit table (every non-zero recipe becomes process exit 2),
    so publishing richer exit codes and hoping is not a fix.
    """
    cmd = _build_lane_check_command(
        orchestrator_root=orchestrator_root,
        task_ref=task_ref,
        lane_id=lane_id,
        worktree_path=worktree_path,
    )
    timeout_seconds = timeout if timeout is not None else _lane_check_timeout_seconds()
    process_env: dict[str, str] = dict(os.environ)
    # The rail owns a separate process group for each declared command. Give
    # its group cleanup time to finish before this daemon-level bulkhead fires;
    # otherwise the command group has intentionally escaped make's group.
    inner_timeout = max(1, timeout_seconds - 2)
    try:
        configured_inner_timeout = int(process_env.get("LANE_GATE_CMD_TIMEOUT", ""))
    except ValueError:
        configured_inner_timeout = inner_timeout
    if configured_inner_timeout > 0:
        inner_timeout = min(inner_timeout, configured_inner_timeout)
    process_env["LANE_GATE_CMD_TIMEOUT"] = str(inner_timeout)
    try:
        result = _run_lane_check_process(cmd, timeout_seconds=timeout_seconds, env=process_env)
    except subprocess.TimeoutExpired as exc:
        parsed = interpret_lane_gate(
            returncode=124,
            stdout=exc.stdout if exc.stdout is not None else exc.output,
            stderr=exc.stderr,
            timed_out=True,
        )
        parsed["cleanup_outcome"] = getattr(exc, "cleanup_outcome", "unknown")
        if parsed["cleanup_outcome"] == "unknown":
            parsed["reason"] = "cleanup_unknown"
        parsed["command"] = cmd
        parsed["output_tail"] = _tail_text(
            f"lane-check timed out after {timeout_seconds}s\n"
            f"{_stream_text(exc.stderr)}{_stream_text(exc.stdout if exc.stdout is not None else exc.output)}"
        )
        return parsed
    except OSError as exc:
        parsed = interpret_lane_gate(
            returncode=127,
            stdout="",
            stderr=str(exc),
            command_missing=True,
        )
        parsed["command"] = cmd
        parsed["output_tail"] = _tail_text(str(exc))
        return parsed
    parsed = interpret_lane_gate(
        returncode=result.returncode,
        stdout=result.stdout,
        stderr=result.stderr,
    )
    parsed["command"] = cmd
    parsed["output_tail"] = _tail_text(_stream_text(result.stdout) + _stream_text(result.stderr))
    parsed["exit_code"] = result.returncode
    return parsed


# ---------------------------------------------------------------------------
# Final handoff (lane_result.py handoff)
# ---------------------------------------------------------------------------


def _positive_handoff_max_turns(value: Any) -> int | None:
    """Return a positive turn cap, or None when the execute path did not resolve one."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        return None
    return value


def _max_turns_from_result_file(result_path: Path) -> int | None:
    """Read the cap the execute path stamped onto a persisted result envelope."""
    try:
        payload = json.loads(result_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    candidates: list[Any] = []
    if "max_turns" in payload:
        candidates.append(payload.get("max_turns"))
    raw_payload = payload.get("raw_payload")
    if isinstance(raw_payload, dict):
        if "max_turns" in raw_payload:
            candidates.append(raw_payload.get("max_turns"))
        timing = raw_payload.get("phase_timing")
        if isinstance(timing, dict) and "max_turns" in timing:
            candidates.append(timing.get("max_turns"))
    timing = payload.get("phase_timing")
    if isinstance(timing, dict) and "max_turns" in timing:
        candidates.append(timing.get("max_turns"))
    for candidate in candidates:
        resolved = _positive_handoff_max_turns(candidate)
        if resolved is not None:
            return resolved
    return None


def _backend_execute_path_max_turns(config: WorkerConfig) -> int | None:
    """Cap the named backend's execute path enforces when the envelope has none."""
    backend = config.backend
    if backend_supports_token_budget_cycle_bounds(backend):
        from grok_lane_config import GROK_MAX_TURNS_CAP  # noqa: PLC0415

        return _positive_handoff_max_turns(config.grok_max_turns) or GROK_MAX_TURNS_CAP
    if backend_supports_adapter_timeout_bounds(backend):
        from cursor_lane_config import CURSOR_TIMEOUT_CAP  # noqa: PLC0415

        from workbay_orchestrator_mcp.orchestration.adapters.cursor_cli import (  # noqa: PLC0415
            timeout_derived_max_turns,
        )

        timeout = config.adapter_timeout if config.adapter_timeout is not None else config.grok_timeout
        if timeout is None:
            timeout = CURSOR_TIMEOUT_CAP
        return timeout_derived_max_turns(timeout)
    if backend in {"codex-cli", "codex-remote"}:
        from workbay_orchestrator_mcp.orchestration.adapters.codex_cli import (  # noqa: PLC0415
            DEFAULT_CODEX_MAX_TURNS,
        )

        return _positive_handoff_max_turns(DEFAULT_CODEX_MAX_TURNS)
    if backend == "claude-code":
        from workbay_orchestrator_mcp.orchestration.adapters.claude_code import (  # noqa: PLC0415
            DEFAULT_CLAUDE_MAX_TURNS,
        )

        return _positive_handoff_max_turns(DEFAULT_CLAUDE_MAX_TURNS)
    return _positive_handoff_max_turns(config.grok_max_turns)


def _handoff_max_turns_for(config: WorkerConfig, result_path: Path) -> int | None:
    """Prefer receiver-owned execute policy; use stamped metadata as fallback."""
    enforced = _backend_execute_path_max_turns(config)
    if enforced is not None:
        return enforced
    return _max_turns_from_result_file(result_path)


def build_final_handoff_argv(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    worktree_path: Path,
    result_path: Path,
    dry_run: bool = False,
    outcome: str | None = None,
    delivery_id: str | None = None,
    max_turns: int | None = None,
) -> list[str]:
    """Build the one canonical ``lane_result.py handoff`` command."""
    cmd = [
        resolve_lane_python(orchestrator_root),
        str(SCRIPT_DIR / "lane_result.py"),
        "handoff",
        "--orchestrator-root",
        str(orchestrator_root),
        "--task-ref",
        task_ref,
        "--lane-id",
        lane_id,
        "--session",
        session,
        "--worktree-path",
        str(worktree_path),
        "--result-file",
        str(result_path),
    ]
    if outcome:
        cmd.extend(["--outcome", outcome])
    if dry_run:
        cmd.append("--dry-run")
    if delivery_id:
        cmd.extend(["--delivery-id", delivery_id])
    resolved_max_turns = _positive_handoff_max_turns(max_turns)
    if resolved_max_turns is not None:
        cmd.extend(["--max-turns", str(resolved_max_turns)])
    return cmd


def _run_final_handoff(
    *,
    orchestrator_root: Path,
    state_dir: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    worktree_path: Path,
    result_path: Path,
    dry_run: bool = False,
    run_id: str | None = None,
    outcome: str | None = None,
    max_turns: int | None = None,
    config: WorkerConfig | None = None,
    run_ctx: Any = None,
) -> int:
    """Call ``lane_result.py handoff`` for the one final report."""
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    if run_ctx is not None:
        run_ctx.handoff_stderr_head = None
        run_ctx.worker_handoff_action = None
        run_ctx.worker_blockers = []
        try:
            worker_result = _load_result(result_path)
        except (OSError, json.JSONDecodeError, RuntimeError, TypeError, ValueError):
            worker_result = {}
        if isinstance(worker_result, dict):
            worker_action = worker_result.get("handoff_action")
            if isinstance(worker_action, str):
                run_ctx.worker_handoff_action = worker_action
            worker_blockers = worker_result.get("blockers")
            if isinstance(worker_blockers, list):
                run_ctx.worker_blockers = [item for item in worker_blockers if isinstance(item, str)]

    resolved_max_turns = _positive_handoff_max_turns(max_turns)
    if resolved_max_turns is None and config is not None:
        resolved_max_turns = _handoff_max_turns_for(config, result_path)
    elif resolved_max_turns is None:
        resolved_max_turns = _max_turns_from_result_file(result_path)

    try:
        delivery_id = _ensure_handoff_delivery_id(
            state_dir=state_dir,
            lane_id=lane_id,
            task_ref=task_ref,
            result_path=result_path,
        )
    except OSError as exc:
        _log(
            lane_id,
            orchestrator_root / "logs" / "worker-daemon",
            "ERROR",
            "handoff_delivery_id_persist_failed",
            run_id=run_id,
            error=str(exc),
        )
        return 1
    if delivery_id is None:
        _log(
            lane_id,
            orchestrator_root / "logs" / "worker-daemon",
            "ERROR",
            "handoff_delivery_id_unavailable",
            run_id=run_id,
            result_path=str(result_path),
        )
        return 1
    cmd = build_final_handoff_argv(
        orchestrator_root=orchestrator_root,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        worktree_path=worktree_path,
        result_path=result_path,
        dry_run=dry_run,
        outcome=outcome,
        delivery_id=delivery_id,
        max_turns=resolved_max_turns,
    )
    from workbay_orchestrator_mcp.lanes import handoff_subprocess_env  # noqa: PLC0415

    # Propagate the lane session as write-actor identity when the caller has
    # not already declared one and no harness transcript can attribute the
    # write. Remote lanes otherwise raise WriteActorAttributionError after a
    # successful execution because this subprocess inherited no actor.
    # Whitespace-only session is blank after strip; fall back to task/lane.
    # Child write CLI loads the contract from --workspace-root worktree_path;
    # detect against that same root (orchestrator_root only if worktree is blank).
    detection_root = worktree_path if str(worktree_path).strip() else orchestrator_root
    env = handoff_subprocess_env(
        os.environ,
        default_agent=(session or "").strip() or f"{task_ref}-{lane_id}",
        workspace_root=detection_root,
    )
    result = subprocess.run(cmd, check=False, capture_output=True, text=True, env=env)
    if run_ctx is not None:
        run_ctx.handoff_stderr_head = (result.stderr or "")[:500] or None
    if result.returncode != 0:
        stderr_tail = (result.stderr or "")[-500:]
        stdout_tail = (result.stdout or "")[-500:]
        log_dir = orchestrator_root / "logs" / "worker-daemon"
        _log(
            lane_id,
            log_dir,
            "ERROR",
            WorkerEventName.HANDOFF_SUBPROCESS_FAILED,
            exit_code=result.returncode,
            run_id=run_id,
            stderr_tail=stderr_tail,
            stdout_tail=stdout_tail,
        )
    return result.returncode


def _terminal_outcome_for_worker_report(outcome: str | None) -> str | None:
    """Map known terminal outcomes; forward unknown tokens so the lanes CHECK fires.

    ``map_pass_outcome_to_worker_report`` collapses unmapped strings to
    ``failed``, which hid typos from ``worker_reports`` (the CHECK never saw
    them). Known report-vocabulary values pass through; known pass-engine
    members and declared daemon tokens map via explicit tables; anything else
    is forwarded unchanged.
    """
    from workbay_orchestrator_mcp.orchestration.worker_report_outcome import (  # noqa: PLC0415
        DAEMON_OUTCOME_TO_WORKER_REPORT,
        PASS_OUTCOME_TO_WORKER_REPORT,
        WORKER_REPORT_OUTCOMES,
    )

    if outcome is None:
        return None
    key = str(outcome).strip().lower()
    if not key:
        return None
    if key in WORKER_REPORT_OUTCOMES:
        return key
    mapped = PASS_OUTCOME_TO_WORKER_REPORT.get(key)
    if mapped is not None:
        return mapped
    return DAEMON_OUTCOME_TO_WORKER_REPORT.get(key, key)


def _record_terminal_outcome(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    summary: str,
    outcome: str | None,
) -> None:
    """Freeze terminal evidence before attempting delivery; persistence failure is fatal."""
    from workbay_handoff_mcp import api
    from workbay_handoff_mcp.config import RuntimeConfig

    from workbay_orchestrator_mcp.orchestration.worker_daemon_ctl import (
        _drive_terminal_replay,
        _persist_terminal_event,
    )

    state_dir = orchestrator_root / ".task-state"
    _persist_terminal_event(
        state_dir=state_dir,
        task_ref=task_ref,
        lane_id=lane_id,
        report_payload=dict(
            session=session, summary=summary, outcome=_terminal_outcome_for_worker_report(outcome), merge_ready=False
        ),
    )
    api.configure_runtime(RuntimeConfig.for_repo(orchestrator_root))
    _drive_terminal_replay(state_dir=state_dir, task_ref=task_ref, lane_id=lane_id)


def _maybe_record_lane_jail_denial(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    error_text: str,
    jailed_run: bool,
) -> None:
    """Best-effort ``agent_errors`` row when a jailed lane run trips a write denial.

    implementation note / adoption C telemetry: on a nonzero agent exit whose stderr carries a
    Seatbelt file-write* denial signature (and only where the jail could have been
    active), record an ``error_class='lane_jail_denial'`` row via the same handoff
    ``agent_errors`` sink the server uses. Must never raise: telemetry cannot be
    allowed to disturb the real failure/handoff path.
    """
    try:
        from lane_jail import is_sandbox_denial  # noqa: PLC0415

        if not jailed_run or not is_sandbox_denial(error_text):
            return
        from workbay_handoff_mcp import api  # noqa: PLC0415
        from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

        api.configure_runtime(RuntimeConfig.for_repo(orchestrator_root))
        api.record_agent_error(
            error_class="lane_jail_denial",
            summary=f"lane {lane_id} agent run tripped a Seatbelt write-jail denial",
            detail=error_text,
            task_ref=task_ref,
            harness="worker-daemon",
        )
    except Exception as exc:  # noqa: BLE001 - best-effort telemetry on the failure path
        logger.warning("lane_jail_denial telemetry skipped for %s/%s: %s", task_ref, lane_id, exc)


def _outcome_for_result_file(path: Path, *, max_turns: int | None = None) -> str:
    """Derive a worker-report outcome for a saved result file (implementation note S1).

    Always returns a report-enum (or mappable pass) outcome so retry handoffs
    never write NULL ``worker_reports.outcome``.
    """
    try:
        from workbay_orchestrator_mcp.orchestration.lane_result import (  # noqa: PLC0415
            _load_result as load_received_result,
        )

        result = load_received_result(path, max_turns=max_turns)
    except Exception:  # noqa: BLE001 - legacy replay snapshots predate lifecycle stamps
        try:
            result = _load_result(path)
        except Exception:  # noqa: BLE001 - retry paths still fail closed on unreadable bytes
            return "failed"
    action = result.get("handoff_action")
    if action == "merge_ready":
        return "finished"
    if action == "needs_guidance":
        return "stopped"
    return "failed"


def _cleanup_result_file(path: Path | None) -> None:
    """Delete a consumed lane result artifact if it still exists."""
    if path is None:
        return
    try:
        path.unlink()
    except FileNotFoundError:
        return


class HandoffFailureClass(StrEnum):
    """Failure classes that determine whether an unchanged handoff may be retried."""

    TRANSPORT = "transport"
    DEGENERATE_HANDOFF = "degenerate_handoff"
    SCHEMA_INVALID = "schema_invalid"


def _classify_handoff_failure(result_path: Path) -> HandoffFailureClass:
    """Classify a failed handoff from its saved content, never its exit code."""
    from workbay_orchestrator_mcp.orchestration import lane_result  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_exec import (  # noqa: PLC0415
        _validate_lane_result_payload,
    )

    try:
        payload = json.loads(result_path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise RuntimeError("Expected JSON object in result file.")
        if lane_result._is_typed_transport_result(payload):
            return HandoffFailureClass.TRANSPORT
        _validate_lane_result_payload(payload)
        lane_result._load_result(result_path)
    except lane_result.DegenerateHandoffError:
        return HandoffFailureClass.DEGENERATE_HANDOFF
    except OSError:
        return HandoffFailureClass.TRANSPORT
    except (json.JSONDecodeError, KeyError, RuntimeError, TypeError, ValueError):
        return HandoffFailureClass.SCHEMA_INVALID
    return HandoffFailureClass.TRANSPORT


def _is_retryable_handoff_failure(failure_class: HandoffFailureClass) -> bool:
    """Only transport failures can improve when the saved artifact is unchanged."""
    return failure_class == HandoffFailureClass.TRANSPORT


def _quarantine_result_file(path: Path, failure_class: HandoffFailureClass) -> Path:
    """Atomically move a rejected result aside while retaining it for diagnosis."""
    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    quarantine_path = path.with_name(f"{path.name}.rejected-{failure_class.value}-{timestamp}")
    os.replace(path, quarantine_path)
    directory_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory_fd)
    finally:
        os.close(directory_fd)
    return quarantine_path


def _capture_final_result(ctx: WorkerRunContext, path: Path | None) -> None:
    """Keep terminal evidence for the pass classifier before spool cleanup [OBS-08]."""
    if path is None:
        return
    try:
        result = _load_result(path)
    except (OSError, ValueError, TypeError):
        return
    if isinstance(result, dict):
        ctx.final_result_snapshot = result
        raw = result.get("raw_payload")
        remote_path = raw.get("result_path") if isinstance(raw, dict) else None
        if isinstance(remote_path, str) and remote_path:
            ctx.remote_result_path = Path(remote_path)


def _require_result_path(result_path: Path | None) -> Path:
    if result_path is None:
        raise RuntimeError("Worker result path is not available for this phase.")
    return result_path


class CheckpointOperationTimeout(RuntimeError):
    """Typed failure for a git checkpoint operation that exceeded its deadline."""

    def __init__(self, operation: str, timeout_seconds: float = _CHECKPOINT_GIT_TIMEOUT_SECONDS) -> None:
        self.operation = operation
        self.timeout_seconds = timeout_seconds
        super().__init__(f"{CHECKPOINT_TIMEOUT_REASON}: git {operation} exceeded {timeout_seconds:g}s deadline")


# ---------------------------------------------------------------------------
# Durable worker status
# ---------------------------------------------------------------------------


def _utcnow_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def _status_path(state_dir: Path, lane_id: str) -> Path:
    return state_dir / f"worker-{lane_id}.status.json"


def _read_worker_status(state_dir: Path, lane_id: str) -> dict[str, Any] | None:
    path = _status_path(state_dir, lane_id)
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(errors="replace"))
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _write_worker_status(
    state_dir: Path,
    lane_id: str,
    *,
    task_ref: str | None = None,
    session: str | None = None,
    worktree_path: Path | None = None,
    state: str,
    summary: str,
    result_path: Path | None = None,
    clear_result_path: bool = False,
    failure_stage: str | None = None,
    cycle: int | None = None,
    handoff_action: str | None = None,
    failure_class: str | None = None,
    attention_required: bool = False,
    observability: dict[str, Any] | None = None,
    context_utilization: dict[str, Any] | None = None,
    routing_effective: dict[str, str | None] | None = None,
    handoff_refusal: dict[str, Any] | None = None,
    dispatch_refusal: dict[str, Any] | None = None,
    capability_receipt_id: str | None = None,
    capability_config_digest: str | None = None,
    remote_lease: dict[str, Any] | None = None,
    degenerate_retries: int | None = None,
) -> dict[str, Any]:
    state_dir.mkdir(parents=True, exist_ok=True)
    previous = _read_worker_status(state_dir, lane_id) or {}
    payload: dict[str, Any] = {
        "version": _STATUS_FILE_VERSION,
        "lane_id": lane_id,
        "task_ref": task_ref or previous.get("task_ref"),
        "session": session or previous.get("session"),
        "state": state,
        "summary": summary,
        "attention_required": attention_required,
        "updated_at": _utcnow_iso(),
        "pid": os.getpid(),
    }
    if previous.get("handoff_delivery_id"):
        payload["handoff_delivery_id"] = previous["handoff_delivery_id"]
    if previous.get("handoff_delivery_result_identity"):
        payload["handoff_delivery_result_identity"] = previous["handoff_delivery_result_identity"]
    if worktree_path is not None:
        payload["worktree_path"] = str(worktree_path)
    elif previous.get("worktree_path"):
        payload["worktree_path"] = previous["worktree_path"]
    if result_path is not None:
        payload["result_path"] = str(result_path)
    elif clear_result_path:
        payload.pop("result_path", None)
    elif "result_path" in previous and state != "handoff_failed":
        payload["result_path"] = previous["result_path"]
    if failure_stage is not None:
        payload["failure_stage"] = failure_stage
    if cycle is not None:
        payload["cycle"] = cycle
    if handoff_action is not None:
        payload["handoff_action"] = handoff_action
    if failure_class is not None:
        payload["failure_class"] = failure_class
    if observability is not None:
        payload["observability"] = observability
    elif isinstance(previous.get("observability"), dict):
        payload["observability"] = previous["observability"]
    if context_utilization is not None:
        payload["context_utilization_latest"] = context_utilization
    elif isinstance(previous.get("context_utilization_latest"), dict):
        payload["context_utilization_latest"] = previous["context_utilization_latest"]
    if routing_effective is not None:
        payload["routing_effective"] = routing_effective
    elif isinstance(previous.get("routing_effective"), dict):
        payload["routing_effective"] = previous["routing_effective"]
    if handoff_refusal is not None:
        payload["handoff_refusal"] = handoff_refusal
    if dispatch_refusal is not None:
        payload.update(dispatch_refusal)
    if capability_receipt_id is not None:
        payload["capability_receipt_id"] = capability_receipt_id
    elif previous.get("capability_receipt_id"):
        payload["capability_receipt_id"] = previous["capability_receipt_id"]
    if capability_config_digest is not None:
        payload["capability_config_digest"] = capability_config_digest
    elif previous.get("capability_config_digest"):
        payload["capability_config_digest"] = previous["capability_config_digest"]
    if remote_lease is not None:
        payload["remote_lease"] = dict(remote_lease)
    elif isinstance(previous.get("remote_lease"), dict):
        payload["remote_lease"] = dict(previous["remote_lease"])
    if degenerate_retries is not None:
        payload["degenerate_retries"] = degenerate_retries
    elif "degenerate_retries" in previous:
        payload["degenerate_retries"] = previous["degenerate_retries"]
    _write_worker_status_payload(_status_path(state_dir, lane_id), payload)
    return payload


def _write_worker_status_payload(path: Path, payload: dict[str, Any]) -> None:
    """Durably replace a worker status snapshot in its containing directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as temporary_file:
            json.dump(payload, temporary_file, indent=2, sort_keys=True)
            temporary_file.write("\n")
            temporary_file.flush()
            os.fsync(temporary_file.fileno())
        os.replace(temporary_path, path)
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise


def _record_failed_handoff_status(
    *,
    state_dir: Path,
    lane_id: str,
    task_ref: str,
    session: str,
    worktree_path: Path,
    result_path: Path,
    summary: str,
    handoff_action: str,
    cycle: int | None = None,
) -> HandoffFailureClass:
    """Persist a failed submission, quarantining permanent content refusals immediately."""
    failure_class = _classify_handoff_failure(result_path)
    retryable = _is_retryable_handoff_failure(failure_class)
    durable_result_path = result_path
    durable_summary = summary
    state = "handoff_failed"
    if not retryable:
        state = "handoff_rejected"
        try:
            durable_result_path = _quarantine_result_file(result_path, failure_class)
            durable_summary = (
                f"The final worker handoff was rejected as {failure_class.value}; "
                f"the artifact was quarantined at {durable_result_path}."
            )
        except OSError as exc:
            durable_summary = (
                f"The final worker handoff was rejected as {failure_class.value}; "
                f"artifact quarantine failed and requires operator cleanup: {exc}."
            )
    _write_worker_status(
        state_dir,
        lane_id,
        task_ref=task_ref,
        session=session,
        worktree_path=worktree_path,
        state=state,
        summary=durable_summary,
        result_path=durable_result_path,
        failure_stage="final_handoff",
        cycle=cycle,
        handoff_action=handoff_action,
        failure_class=failure_class.value,
        attention_required=True,
    )
    return failure_class


def _ensure_handoff_delivery_id(
    *,
    state_dir: Path,
    lane_id: str,
    task_ref: str,
    result_path: Path,
) -> str | None:
    """Persist one operation-scoped id before the original handoff submission."""
    status_path = _status_path(state_dir, lane_id)
    status = _read_worker_status(state_dir, lane_id) or {}
    result_identity = _handoff_result_identity(
        task_ref=task_ref,
        lane_id=lane_id,
        result_path=result_path,
    )
    existing = str(status.get("handoff_delivery_id") or "").strip()
    existing_identity = str(status.get("handoff_delivery_result_identity") or "").strip()
    if existing and existing_identity == result_identity:
        return existing
    if status.get("state") != "handoff":
        return None
    delivery_id = _handoff_delivery_id_for_identity(result_identity)
    persisted = dict(status)
    persisted.update(
        {
            "task_ref": task_ref,
            "result_path": str(result_path),
            "handoff_delivery_id": delivery_id,
            "handoff_delivery_result_identity": result_identity,
        }
    )
    _write_worker_status_payload(status_path, persisted)
    return delivery_id


def _handoff_result_identity(*, task_ref: str, lane_id: str, result_path: Path) -> str:
    """Return the stable identity of the exact saved result being delivered."""
    result_digest = hashlib.sha256(result_path.read_bytes()).hexdigest()
    return f"{task_ref}:{lane_id}:{result_path.resolve()}:{result_digest}"


def _handoff_delivery_id_for_identity(result_identity: str) -> str:
    """Derive the receiver claim from a result identity, independent of status persistence."""
    identity_digest = hashlib.sha256(result_identity.encode("utf-8")).hexdigest()
    return f"handoff-{identity_digest[:32]}"


def _usage_component(primary: Any, fallback: Any, name: str) -> Any:
    """A usage component, preferring the record ``total_tokens`` was read from.

    Falls back to the other record only when the primary omits the key outright,
    which keeps producers that populate just one of the two working. A present
    zero is a real answer and is returned as-is.
    """
    for src in (primary, fallback):
        if isinstance(src, dict):
            value = src.get(name)
            if value is not None:
                return value
    return None


def _observability_entry(
    *,
    task_ref: str,
    lane_id: str,
    cycle: int,
    phase: str,
    backend: str,
    model: str | None = None,
    requested_reasoning_effort: str,
    effective_reasoning_effort: str,
    telemetry: dict[str, Any],
    context_utilization: dict[str, Any] | None = None,
) -> dict[str, Any]:
    token_usage = telemetry.get("token_usage")
    total_usage = token_usage.get("total") if isinstance(token_usage, dict) else None
    last_usage = token_usage.get("last") if isinstance(token_usage, dict) else None
    response_model = _normalize_text(telemetry.get("response_model")) or model
    effective_reasoning = _normalize_text(telemetry.get("reasoning_effort")) or effective_reasoning_effort
    usage_source = token_usage.get("usage_source") if isinstance(token_usage, dict) else None
    # Same fallback the promoter's admission test applies
    # (``total.get("total_tokens") if total else last.get("total_tokens")``).
    # Reading only ``total`` here let a producer with an empty ``total`` and a
    # populated ``last`` be admitted as observed and then written with
    # ``total_tokens: None`` -- the gate and the row it gates disagreeing about
    # the same record.
    total_tokens = _usage_component(total_usage, last_usage, "total_tokens")
    # implementation note S2: promote raw grok session-token reader result onto the entry
    # so _record_token_usage_to_handoff can relax the zero-token gate.
    grok_session_tokens = telemetry.get("grok_session_tokens")
    if (
        (not total_tokens)
        and isinstance(grok_session_tokens, dict)
        and grok_session_tokens.get("available")
        and grok_session_tokens.get("turn_delta") is not None
    ):
        try:
            delta = int(grok_session_tokens["turn_delta"])
        except (TypeError, ValueError):
            delta = 0
        if delta > 0:
            total_tokens = delta
            usage_source = _USAGE_SOURCE_GROK_CONTEXT_DELTA
            if not isinstance(token_usage, dict):
                token_usage = {
                    "last": {"total_tokens": delta},
                    "total": {"total_tokens": delta},
                    "usage_source": _USAGE_SOURCE_GROK_CONTEXT_DELTA,
                }
                total_usage = token_usage["total"]
                last_usage = token_usage["last"]
            else:
                token_usage = dict(token_usage)
                token_usage["usage_source"] = _USAGE_SOURCE_GROK_CONTEXT_DELTA
    entry: dict[str, Any] = {
        "recorded_at": _utcnow_iso(),
        "task_ref": task_ref,
        "lane_id": lane_id,
        "cycle": cycle,
        "phase": phase,
        "backend": backend,
        "model": response_model,
        "requested_reasoning_effort": requested_reasoning_effort,
        "effective_reasoning_effort": effective_reasoning,
        "thread_id": telemetry.get("thread_id"),
        "turn_id": telemetry.get("turn_id"),
        "response_model": response_model,
        "token_usage": token_usage,
        "token_usage_totals": {
            # Components come from the record ``total_tokens`` came from, or the
            # row contradicts itself. This is a no-op for every on-box adapter:
            # ``normalize_cli_usage`` returns the *same dict object* for ``last``
            # and ``total``, so they cannot disagree there. It matters for the
            # remote debug-log harvest -- the first producer where the two really
            # differ (session rollup vs final call, ~5.4x apart on the reference
            # lane), which produced rows whose input + output did not come close
            # to the total printed beside them.
            "input_tokens": _usage_component(total_usage, last_usage, "input_tokens"),
            "output_tokens": _usage_component(total_usage, last_usage, "output_tokens"),
            "cached_input_tokens": _usage_component(total_usage, last_usage, "cached_input_tokens"),
            "total_tokens": total_tokens,
            "reasoning_output_tokens": _usage_component(total_usage, last_usage, "reasoning_output_tokens"),
            "usage_source": usage_source,
            "model_context_window": (
                token_usage.get("model_context_window") if isinstance(token_usage, dict) else None
            ),
        },
    }
    if isinstance(grok_session_tokens, dict):
        entry["grok_session_tokens"] = grok_session_tokens
    # implementation note S2: session id + deterministic estimates for usage-less backends.
    session_id = telemetry.get("session_id") or telemetry.get("sessionId")
    if isinstance(session_id, str) and session_id.strip():
        entry["session_id"] = session_id.strip()
    token_estimates = telemetry.get("token_estimates")
    if isinstance(token_estimates, dict):
        entry["token_estimates"] = token_estimates
    if context_utilization is not None:
        entry["context_utilization"] = context_utilization
    return entry


def _merge_observability(
    existing: dict[str, Any] | None,
    *,
    entry: dict[str, Any],
) -> dict[str, Any]:
    history = (
        list(existing.get("history", []))
        if isinstance(existing, dict) and isinstance(existing.get("history"), list)
        else []
    )
    history.append(entry)
    if len(history) > _OBSERVABILITY_HISTORY_LIMIT:
        history = history[-_OBSERVABILITY_HISTORY_LIMIT:]
    by_phase = (
        dict(existing.get("by_phase", {}))
        if isinstance(existing, dict) and isinstance(existing.get("by_phase"), dict)
        else {}
    )
    phase = str(entry.get("phase") or "").strip()
    if phase:
        by_phase[phase] = entry
    return {
        "latest": entry,
        "by_phase": by_phase,
        "history": history,
    }


@dataclass
class ObservabilityContext:
    __module__ = "builtins"
    requested_reasoning_effort: str
    effective_reasoning_effort: str
    telemetry: dict[str, Any]
    state: str
    summary: str
    result_path: Path | None = None
    handoff_action: str | None = None
    attention_required: bool = False
    context_utilization: dict[str, Any] | None = None


# Governor add-path allowlist. Only observed API usage may increment
# cumulative_tokens. Matching the single string "unavailable" missed the
# in-tree poison class (grok_context_delta, missing, unknown).
_GOVERNOR_TRUSTED_USAGE_SOURCES = frozenset({"observed"})


def _accumulate_run_ctx_tokens(run_ctx: "WorkerRunContext | None", entry: dict[str, Any]) -> None:
    if run_ctx is None:
        return
    totals = entry.get("token_usage_totals") or {}
    if totals.get("usage_source") not in _GOVERNOR_TRUSTED_USAGE_SOURCES:
        return
    tokens = int(totals.get("total_tokens") or 0)
    if tokens > 0:
        run_ctx.cumulative_tokens += tokens
        return
    budget = run_ctx.config.token_budget
    if budget is not None and budget > 0 and not run_ctx.token_usage_absent_warned:
        run_ctx.token_usage_absent_warned = True
        logger.warning(
            "token_budget=%s set for %s/%s but a turn reported no token usage; "
            "the per-lane token governor may be unenforceable for this backend/session_mode.",
            budget,
            run_ctx.config.task_ref,
            run_ctx.config.lane_id,
        )


def _record_observability(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    cycle: int,
    phase: str,
    backend: str,
    model: str | None = None,
    obs_ctx: ObservabilityContext,
    run_ctx: "WorkerRunContext | None" = None,
) -> dict[str, Any]:
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    requested_reasoning_effort = obs_ctx.requested_reasoning_effort
    effective_reasoning_effort = obs_ctx.effective_reasoning_effort
    telemetry = obs_ctx.telemetry
    state = obs_ctx.state
    summary = obs_ctx.summary
    result_path = obs_ctx.result_path
    handoff_action = obs_ctx.handoff_action
    attention_required = obs_ctx.attention_required
    context_utilization = obs_ctx.context_utilization
    state_dir = orchestrator_root / ".task-state"
    log_dir = orchestrator_root / "logs" / "worker-daemon"
    previous = _read_worker_status(state_dir, lane_id) or {}
    entry = _observability_entry(
        task_ref=task_ref,
        lane_id=lane_id,
        cycle=cycle,
        phase=phase,
        backend=backend,
        model=model,
        requested_reasoning_effort=requested_reasoning_effort,
        effective_reasoning_effort=effective_reasoning_effort,
        telemetry=telemetry,
        context_utilization=context_utilization,
    )
    observability = _merge_observability(previous.get("observability"), entry=entry)
    _write_worker_status(
        state_dir,
        lane_id,
        task_ref=task_ref,
        session=session,
        state=state,
        summary=summary,
        result_path=result_path,
        cycle=cycle,
        handoff_action=handoff_action,
        attention_required=attention_required,
        observability=observability,
    )
    _log(
        lane_id,
        log_dir,
        "INFO",
        WorkerEventName.SUBAGENT_TURN_OBSERVED,
        cycle=cycle,
        phase=phase,
        backend=backend,
        model=model,
        requested_reasoning_effort=requested_reasoning_effort,
        effective_reasoning_effort=effective_reasoning_effort,
        token_usage=entry["token_usage"],
        token_usage_totals=entry["token_usage_totals"],
        total_tokens=entry["token_usage_totals"]["total_tokens"],
        reasoning_output_tokens=entry["token_usage_totals"]["reasoning_output_tokens"],
        thread_id=entry.get("thread_id"),
        turn_id=entry.get("turn_id"),
    )
    _record_token_usage_to_handoff(
        orchestrator_root=orchestrator_root,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        cycle=cycle,
        phase=phase,
        backend=backend,
        model=model,
        entry=entry,
        # The exec clock times the execute call only; a review turn's row gets no
        # duration rather than the execute phase's (review_runner records its own).
        duration_seconds=(
            run_ctx.last_exec_duration_seconds if run_ctx is not None and phase != "review" else None
        ),
    )
    _accumulate_run_ctx_tokens(run_ctx, entry)
    return entry


_EMPTY_LANE_ID_REFUSAL_REASON = "empty_lane_id"


def _record_token_budget_blocker(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    description: str,
    blocker_id: str | None = None,
) -> None:
    """Best-effort MCP blocker for per-lane token-budget governor stops.

    Must never raise: a failure here cannot be allowed to abort the governor's
    real preserve-work / handoff path in ``_handle_token_budget_exceeded``.
    Empty/whitespace ``lane_id`` is refused so the write cannot regress to an
    unkeyed (NULL lane_id) INSERT.
    """
    keyed_lane = lane_id.strip() if isinstance(lane_id, str) else ""
    if not keyed_lane:
        logger.warning(
            "token_budget blocker recording refused for %s: %s",
            task_ref,
            _EMPTY_LANE_ID_REFUSAL_REASON,
        )
        return
    try:
        from workbay_handoff_mcp import api  # noqa: PLC0415
        from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

        config = RuntimeConfig.for_repo(orchestrator_root)
        api.configure_runtime(config)
        blocker_kwargs: dict[str, Any] = {
            "operation": "add",
            "description": description,
            "actor": api.build_write_actor(lane_id=keyed_lane),
            "task_ref": task_ref,
            "lane_id": lane_id,
        }
        if blocker_id:
            blocker_kwargs["blocker_id"] = blocker_id
        api.report_blocker(**blocker_kwargs)
    except Exception as exc:  # noqa: BLE001 - best-effort; must not abort the governor handoff
        logger.warning("token_budget blocker recording skipped for %s: %s", task_ref, exc)


def _record_handoff_content_blocker(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    description: str,
) -> None:
    """Best-effort operator blocker for a terminal content refusal."""
    try:
        from workbay_handoff_mcp import api  # noqa: PLC0415
        from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

        api.configure_runtime(RuntimeConfig.for_repo(orchestrator_root))
        api.report_blocker(
            operation="add",
            blocker_id=f"handoff_content_invalid_{lane_id}",
            description=description,
            task_ref=task_ref,
            lane_id=lane_id,
        )
    except Exception as exc:  # noqa: BLE001 - visibility failure must not restart a permanent retry
        logger.warning("handoff content blocker recording skipped for %s/%s: %s", task_ref, lane_id, exc)


# implementation note S2: grok session-artifact approximation (context fill delta). Different
# unit from observed input/output — always stamped explicitly, never defaulted
# to 'observed' (PR-0094-05). SSOT: adapters.grok_session_tokens (REV-HARM-03)
# via _USAGE_SOURCE_GROK_CONTEXT_DELTA imported above.


def _as_optional_nonneg_int(value: Any) -> int | None:
    """Best-effort non-negative int coercion; ``None`` / invalid → ``None``."""
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def _resolve_grok_context_delta_tokens(entry: dict[str, Any]) -> int | None:
    """Return a positive grok context-delta token count when available on ``entry``.

    Accepts either an already-shaped token_usage (usage_source=grok_context_delta
    with total_tokens) or the raw reader result attached as ``grok_session_tokens``
    (available + turn_delta). Returns None when the reader degraded to unavailable
    or no approximation is present — keeps the zero-token gate closed.
    """
    token_usage = entry.get("token_usage") if isinstance(entry.get("token_usage"), dict) else {}
    totals = entry.get("token_usage_totals") if isinstance(entry.get("token_usage_totals"), dict) else {}
    source = token_usage.get("usage_source") or totals.get("usage_source")
    if source == _USAGE_SOURCE_GROK_CONTEXT_DELTA:
        for candidate in (
            totals.get("total_tokens"),
            (token_usage.get("total") or {}).get("total_tokens")
            if isinstance(token_usage.get("total"), dict)
            else None,
            (token_usage.get("last") or {}).get("total_tokens") if isinstance(token_usage.get("last"), dict) else None,
        ):
            if candidate is not None and int(candidate) > 0:
                return int(candidate)

    session_tokens = entry.get("grok_session_tokens")
    if not isinstance(session_tokens, dict):
        return None
    if not session_tokens.get("available"):
        return None
    delta = session_tokens.get("turn_delta")
    if delta is None:
        return None
    try:
        value = int(delta)
    except (TypeError, ValueError):
        return None
    return value if value > 0 else None


def _record_token_usage_to_handoff(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    cycle: int,
    phase: str,
    backend: str,
    model: str | None,
    entry: dict[str, Any],
    duration_seconds: float | None = None,
) -> None:
    """Best-effort recording of token usage to MCP handoff as a decision."""
    from workbay_handoff_mcp.enums import WorkerEventName, normalize_model_label  # noqa: PLC0415

    totals = entry.get("token_usage_totals") or {}
    total_tokens = totals.get("total_tokens")
    token_usage = entry.get("token_usage") or {}
    if not isinstance(token_usage, dict):
        token_usage = {}
    # Prefer an explicit source on the entry; default observed only for the
    # non-grok path after the gate (never default grok_context_delta away).
    usage_source = token_usage.get("usage_source") or totals.get("usage_source")
    grok_delta = _resolve_grok_context_delta_tokens(entry)
    # S2-REV-02: prefer observed when both are present; use grok only when
    # observed is absent/zero, or the entry is already stamped as context-delta.
    if grok_delta is not None and (not total_tokens or usage_source == _USAGE_SOURCE_GROK_CONTEXT_DELTA):
        # implementation note S2: relax zero-token gate when a context-delta is available.
        total_tokens = grok_delta
        usage_source = _USAGE_SOURCE_GROK_CONTEXT_DELTA
    elif not total_tokens:
        # Truly zero / unavailable — drop the row (degrade path stays closed).
        return
    else:
        usage_source = usage_source or "observed"
    try:
        from workbay_handoff_mcp import api  # noqa: PLC0415
        from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

        config = RuntimeConfig.for_repo(orchestrator_root)
        api.configure_runtime(config)
        from workbay_orchestrator_mcp.lanes import (  # noqa: PLC0415
            PromptMetrics,
            TokenUsage,
            turn_metrics,
        )

        # A retried detached completion re-installs the same collected result in a
        # fresh context, so only the stored row can say this job's spend is already
        # recorded (RES-19 / DATA-13). Completion of one job holds its per-job
        # completion lock, which serializes this read with the insert below.
        remote_job = next(
            (
                (source["remote_job_id"], source.get("remote_job_attempt"))
                for source in (token_usage, entry.get("grok_session_tokens"))
                if isinstance(source, dict) and source.get("remote_job_id")
            ),
            None,
        )
        if remote_job is not None:
            from workbay_orchestrator_mcp.lanes_support import (  # noqa: PLC0415
                _get_db_connection,
                _resolve_task_ref,
            )

            with _get_db_connection() as conn:
                stored = conn.execute(
                    "SELECT 1 FROM turn_metrics WHERE task_ref = ? AND phase = ? AND CASE"
                    " WHEN json_valid(raw_usage_json) THEN json_extract(raw_usage_json, '$.remote_job_id') = ?"
                    " AND json_extract(raw_usage_json, '$.remote_job_attempt') IS ? END LIMIT 1",
                    (_resolve_task_ref(conn, task_ref), phase, *remote_job),
                ).fetchone()
            if stored is not None:
                logger.info(
                    "token usage for remote job %s attempt %s already recorded; not recording it again",
                    *remote_job,
                )
                return

        reasoning_tokens = totals.get("reasoning_output_tokens") or 0
        last = token_usage.get("last") or {}
        if not isinstance(last, dict):
            last = {}
        context_utilization = entry.get("context_utilization") or {}
        if not isinstance(context_utilization, dict):
            context_utilization = {}
        # implementation note S2: deterministic estimates for usage-less backends (grok).
        # total_tokens keeps grok_context_delta; input_tokens stays NULL unless
        # observed; output/prompt estimates are labeled and never conflated with
        # observed usage (PR-0094-05).
        estimates = entry.get("token_estimates") if isinstance(entry.get("token_estimates"), dict) else {}
        estimated_output = _as_optional_nonneg_int(estimates.get("output_tokens"))
        estimated_prompt_tokens = _as_optional_nonneg_int(estimates.get("prompt_tokens"))
        estimated_prompt_chars = _as_optional_nonneg_int(estimates.get("prompt_chars"))
        estimated_prompt_source = estimates.get("prompt_token_source")
        if not isinstance(estimated_prompt_source, str) or not estimated_prompt_source.strip():
            estimated_prompt_source = None
        else:
            estimated_prompt_source = estimated_prompt_source.strip()
        estimated_output_source = estimates.get("output_token_source")
        if not isinstance(estimated_output_source, str) or not estimated_output_source.strip():
            estimated_output_source = None
        else:
            estimated_output_source = estimated_output_source.strip()

        if usage_source == _USAGE_SOURCE_GROK_CONTEXT_DELTA:
            resolved_input = None
            resolved_output = estimated_output
            resolved_cached = None
            resolved_reasoning = None
            # REF-09 / PR-0094-05: the output estimate is extracted from the
            # whole session ``updates.jsonl``, but ``total_tokens`` for a resumed
            # session (pre_total>0) is only THIS turn's context delta. A per-turn
            # output can never exceed the turn's total, so clamp the whole-session
            # estimate to the turn scope rather than over-attributing prior turns'
            # output to this one.
            if resolved_output is not None and total_tokens is not None:
                try:
                    if int(resolved_output) > int(total_tokens):
                        resolved_output = int(total_tokens)
                except (TypeError, ValueError):
                    pass
        else:
            resolved_input = last.get("input_tokens")
            resolved_output = last.get("output_tokens")
            resolved_cached = last.get("cached_input_tokens")
            resolved_reasoning = totals.get("reasoning_output_tokens")

        # Resolve the prompt ``(value, chars, source)`` as one ATOMIC triple from a
        # single source-set: observed lane_prompt ``context_utilization`` when it
        # carries prompt usage, else the labeled adapter-brief estimate. Resolving
        # each field with an independent or-chain would let an observed value pick
        # up an estimate label (or vice-versa) (PR-0094-05 / DATA-13).
        cu_prompt_tokens = context_utilization.get("prompt_tokens")
        cu_prompt_chars = context_utilization.get("prompt_chars")
        if cu_prompt_tokens is not None or cu_prompt_chars is not None:
            prompt_tokens = cu_prompt_tokens
            prompt_chars = cu_prompt_chars
            prompt_token_source = context_utilization.get("usage_source") or context_utilization.get(
                "prompt_token_source"
            )
        else:
            prompt_tokens = estimated_prompt_tokens
            prompt_chars = estimated_prompt_chars
            prompt_token_source = estimated_prompt_source

        observed_model = _normalize_text(entry.get("response_model")) or model
        effective_reasoning = _normalize_text(entry.get("effective_reasoning_effort"))
        model_label = normalize_model_label(observed_model)
        actor_payload = api.build_write_actor(
            model=observed_model,
            model_label=model_label,
            reasoning_level=effective_reasoning,
            lane_id=lane_id,
        )
        actor = api.WriteActorInput.model_validate(actor_payload)

        rationale = (
            f"cycle={cycle} phase={phase} backend={backend} model={observed_model or 'default'} "
            f"total_tokens={total_tokens} usage_source={usage_source} "
            f"input={resolved_input if resolved_input is not None else 'n/a'} "
            f"output={resolved_output if resolved_output is not None else last.get('output_tokens', 'n/a')} "
            f"cached={resolved_cached if resolved_cached is not None else 'n/a'} "
            f"reasoning={reasoning_tokens} "
            f"context_window={token_usage.get('model_context_window', 'n/a')}"
        )
        api.record_decision(
            session=session,
            decision=f"token_usage_c{cycle}_{phase}",
            rationale=rationale,
            actor=actor,
            task_ref=task_ref,
        )
        # Explicit usage_source — grok_context_delta must never fall through to
        # the 'observed' default (implementation note S2 / worker_daemon:803).
        # Prefer an explicit duration on the entry (per-turn) then the caller-
        # threaded wall-clock around adapter execute (implementation note S1).
        resolved_duration = duration_seconds
        if resolved_duration is None:
            raw_duration = entry.get("duration_seconds")
            if raw_duration is not None:
                try:
                    resolved_duration = float(raw_duration)
                except (TypeError, ValueError):
                    resolved_duration = None
        # Persist session id + estimate provenance into raw_usage_json so future
        # reruns/joins are exact (implementation note S2). Preserve existing totals shape.
        raw_usage: dict[str, Any]
        if token_usage:
            raw_usage = dict(token_usage)
        elif isinstance(entry.get("grok_session_tokens"), dict):
            raw_usage = dict(entry["grok_session_tokens"])
        else:
            raw_usage = {}
        session_id = entry.get("session_id")
        if not (isinstance(session_id, str) and session_id.strip()):
            for key in ("session_id", "sessionId"):
                cand = raw_usage.get(key)
                if isinstance(cand, str) and cand.strip():
                    session_id = cand.strip()
                    break
            else:
                session_id = None
        if isinstance(session_id, str) and session_id.strip():
            raw_usage["session_id"] = session_id.strip()
        # Estimate-provenance keys belong only on the grok_context_delta (estimate)
        # branch; writing them beside an observed output would mislabel observed
        # usage as an estimate (PR-0094-05 / DATA-13).
        if usage_source == _USAGE_SOURCE_GROK_CONTEXT_DELTA:
            if estimated_output_source is not None:
                raw_usage["output_token_source"] = estimated_output_source
            if estimated_output is not None:
                raw_usage["estimated_output_tokens"] = estimated_output
        if remote_job is not None:
            # The dedup key must reach the row the check above reads.
            raw_usage["remote_job_id"], raw_usage["remote_job_attempt"] = remote_job

        result = turn_metrics(
            operation="record",
            task_ref=task_ref,
            session=session,
            phase=phase,
            backend=backend,
            cycle=cycle,
            lane_id=lane_id,
            model=observed_model,
            thread_id=entry.get("thread_id"),
            turn_id=entry.get("turn_id"),
            token_usage=TokenUsage(
                input_tokens=resolved_input,
                output_tokens=resolved_output,
                cached_input_tokens=resolved_cached,
                reasoning_output_tokens=resolved_reasoning,
                total_tokens=total_tokens,
                usage_source=usage_source,
            ),
            prompt_metrics=PromptMetrics(
                model_context_window=token_usage.get("model_context_window")
                or context_utilization.get("model_context_window"),
                prompt_tokens=prompt_tokens,
                prompt_chars=prompt_chars,
                prompt_token_source=prompt_token_source,
                utilization_ratio=context_utilization.get("utilization_ratio"),
                domain_signal_ratio=context_utilization.get("domain_signal_ratio"),
                pressure_level=context_utilization.get("pressure_level") or context_utilization.get("pressure"),
            ),
            attribution=context_utilization.get("attribution"),
            section_sizes=context_utilization.get("section_sizes"),
            raw_usage=raw_usage if raw_usage else None,
            actor=actor_payload,
            duration_seconds=resolved_duration,
        )
        if isinstance(result, Mapping) and result.get("ok") is False:
            error = result.get("error")
            _log(
                lane_id,
                orchestrator_root / "logs" / "worker-daemon",
                "WARNING",
                WorkerEventName.TOKEN_METRIC_REFUSED,
                task_ref=task_ref,
                cycle=cycle,
                phase=phase,
                writer="workbay_orchestrator_mcp.lanes.turn_metrics",
                error=error[:200] if isinstance(error, str) else "",
            )
    except (RuntimeError, TypeError, ValueError, json.JSONDecodeError, OSError, sqlite3.Error) as exc:
        # sqlite3.Error covers schema skew against an older handoff DB (e.g. a
        # v25 CHECK constraint rejecting usage_source='grok_context_delta' with
        # IntegrityError): degrade to a warning, never fail the worker cycle.
        logger.warning("telemetry turn-metrics logging skipped for %s/%s: %s", task_ref, lane_id, exc)


def _record_routing_switch_to_handoff(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    dispatch_id: str,
    cycle: int,
    from_quad: dict[str, str | None],
    to_quad: dict[str, str | None],
) -> bool:
    """Record a row update with an identity unique to this daemon dispatch."""

    try:
        from workbay_handoff_mcp import api  # noqa: PLC0415
        from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

        api.configure_runtime(RuntimeConfig.for_repo(orchestrator_root))
        rationale = json.dumps(
            {
                "lane_id": lane_id,
                "from_quad": from_quad,
                "to_quad": to_quad,
                "trigger": "row_update",
                "boundary": "cycle_start",
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        decision_id = f"worker_routing_switch:{task_ref}:{session}:{lane_id}:{dispatch_id}:{cycle}"
        # ``record_event`` deliberately omits the decision_origin field.  Use
        # the owning decision writer so this daemon-authored audit row cannot
        # be classified as an agent judgment by the schema's default trigger.
        recorded = api.record_decision(
            event_id=decision_id,
            session=session,
            decision=decision_id,
            rationale=rationale,
            task_ref=task_ref,
            decision_origin="system",
        )
        if not isinstance(recorded, dict) or recorded.get("ok") is not True:
            logger.warning(
                "routing switch decision refused for %s/%s dispatch %s: %r",
                task_ref,
                lane_id,
                dispatch_id,
                recorded,
            )
            return False
        return True
    except (ImportError, OSError, RuntimeError, TypeError, ValueError, sqlite3.Error) as exc:
        logger.warning("routing switch decision unavailable for %s/%s: %s", task_ref, lane_id, exc)
        return False


# ---------------------------------------------------------------------------
# Result file helpers
# ---------------------------------------------------------------------------


def _load_result(path: Path) -> dict[str, Any]:
    raw = path.read_text()
    return json.loads(raw)


def _mint_fresh_dispatch_id(config: WorkerConfig) -> str:
    """Replace the current dispatch identity so a retry cannot reuse the same turn."""
    fresh = str(uuid.uuid4())
    config.dispatch_id = fresh
    return fresh


def _bind_fresh_dispatch_capability_receipt(config: WorkerConfig) -> dict[str, Any]:
    """Remint a managed receipt bound to ``config.dispatch_id``, or skip if unbound.

    Unmanaged workers have no receipt and retry with the fresh dispatch id alone.
    A managed retry must not spawn on the predecessor receipt: remint failure is
    a typed refusal.
    """
    from workbay_orchestrator_mcp.orchestration import preflight_attestation  # noqa: PLC0415

    predecessor = config.capability_receipt_id
    if not isinstance(predecessor, str) or not predecessor.strip():
        return {"ok": True, "skipped": True}
    dispatch_id = config.dispatch_id
    if not isinstance(dispatch_id, str) or not dispatch_id.strip():
        return {"ok": False, "reason": preflight_attestation.CAPABILITY_RECEIPT_UNAVAILABLE_REASON}
    record = preflight_attestation.capability_receipt_record(
        config.orchestrator_root,
        predecessor,
        task_ref=config.task_ref,
        lane_id=config.lane_id,
        worktree_path=config.worktree_path,
    )
    if not isinstance(record, dict) or not record:
        return {"ok": False, "reason": preflight_attestation.CAPABILITY_RECEIPT_UNAVAILABLE_REASON}
    if (
        isinstance(config.task_ref, str)
        and config.task_ref.strip()
        and record.get("task_ref") != config.task_ref.strip()
    ):
        return {"ok": False, "reason": preflight_attestation.CAPABILITY_IDENTITY_MISMATCH_REASON}
    source = record.get("source")
    if source not in ("operator_env", "operator_file", "live_probe", "vm_commit"):
        source = "operator_file"
    minted = preflight_attestation.remint_capability_receipt(
        config.orchestrator_root,
        predecessor_receipt_id=predecessor,
        gate_host=str(record.get("gate_host") or ""),
        sandbox_flags=record.get("sandbox_flags") or [],
        task_ref=record.get("task_ref"),
        lane_id=record.get("lane_id"),
        pass_id=record.get("pass_id"),
        dispatch_id=dispatch_id,
        worktree_path=record.get("worktree_path"),
        config_digest=record.get("config_digest") or config.capability_config_digest,
        transport_digest=str(record.get("transport_digest") or ""),
        codex_version=str(record.get("codex_version") or ""),
        source=str(source),
        transport_verdict=str(record.get("transport_verdict") or "positive"),
    )
    if not minted.get("ok"):
        reason = str(minted.get("reason") or preflight_attestation.CAPABILITY_RECEIPT_UNAVAILABLE_REASON)
        return {"ok": False, "reason": reason}
    receipt_id = minted.get("capability_receipt_id")
    if not isinstance(receipt_id, str) or not receipt_id.strip():
        return {"ok": False, "reason": preflight_attestation.CAPABILITY_RECEIPT_UNAVAILABLE_REASON}
    config.capability_receipt_id = receipt_id
    digest = minted.get("capability_config_digest")
    if isinstance(digest, str) and digest.strip():
        config.capability_config_digest = digest
    return minted


def _persist_capability_remint_refusal(
    ctx: WorkerRunContext,
    config: WorkerConfig,
    bound: Mapping[str, Any],
) -> None:
    """Write a typed adapter refusal so a failed remint cannot spawn."""
    from workbay_orchestrator_mcp.orchestration.preflight_attestation import (  # noqa: PLC0415
        CAPABILITY_RECEIPT_UNAVAILABLE_REASON,
    )

    reason = str(bound.get("reason") or CAPABILITY_RECEIPT_UNAVAILABLE_REASON)
    payload = {
        "handoff_action": "needs_guidance",
        "summary": f"{ctx.backend} refused before model spawn: {reason}",
        "details": (f"Degenerate-retry remint failed; refusing to spawn on the predecessor receipt ({reason})."),
        "tests_run": [],
        "blockers": [reason],
        "merge_ready": False,
        "raw_payload": {
            "adapter_refusal": True,
            "refusal_cause": "policy_or_classifier_refusal",
            "retryable": False,
            "failure_reason": reason,
            "capability_receipt_reason": reason,
            "typed_outcome": True,
        },
    }
    ctx.state_dir.mkdir(parents=True, exist_ok=True)
    path = ctx.state_dir / f"{config.lane_id}.remint-refusal.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    ctx.final_result_path = path


def _begin_degenerate_retry(ctx: WorkerRunContext, config: WorkerConfig) -> str:
    """Mint a fresh dispatch id and bind a receipt. Return ``retry`` or ``refuse``."""
    ctx.degenerate_retries += 1
    _mint_fresh_dispatch_id(config)
    bound = _bind_fresh_dispatch_capability_receipt(config)
    if bound.get("ok"):
        _write_worker_status(
            ctx.state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="executing",
            summary=(
                "First-turn degenerate_no_attempt; re-dispatching the same brief "
                f"once (retry {ctx.degenerate_retries})."
            ),
            cycle=ctx.cycle,
            result_path=ctx.final_result_path,
            degenerate_retries=ctx.degenerate_retries,
        )
        return "retry"
    _persist_capability_remint_refusal(ctx, config, bound)
    return "refuse"


def _operator_stop_classify_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Stamp typed operator-stop markers when SIGTERM arrived mid-cycle.

    The breaker classifies typed evidence only and must not read the
    process-wide shutdown flag. A copy is returned so the result file is
    left unchanged.
    """
    if not _shutdown_requested:
        return payload
    stamped = dict(payload)
    stamped["operator_stop"] = True
    stamped["operator_stop_reason"] = "sigterm"
    raw = dict(stamped.get("raw_payload") or {}) if isinstance(stamped.get("raw_payload"), dict) else {}
    raw["operator_stop"] = True
    stamped["raw_payload"] = raw
    return stamped


def _review_lane_breaker_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Remove review degeneracy markers while preserving independent fault evidence."""
    copied = dict(payload)
    sources = [copied]
    if isinstance(copied.get("raw_payload"), dict):
        copied["raw_payload"] = dict(copied["raw_payload"])
        sources.append(copied["raw_payload"])
    for source in sources:
        if source.get("outcome") == "degenerate_no_attempt":
            source.pop("outcome")
        source.pop("degenerate_reason", None)
    return copied


def _degenerate_no_attempt_classify_payload(
    result: dict[str, Any],
    *,
    max_turns: int,
) -> dict[str, Any]:
    """Stamp typed degenerate markers for classify_failure without rewriting the file.

    Detection stays in ``lane_result.classify_degeneracy``; this only copies the
    typed outcome onto the breaker payload so substring inference is unused.
    Adapter refusals are recognized first, matching ``lane_result._load_result``.
    Detached remote job results with an identity carry an adapter-owned cause,
    so it must not be replaced by the no-attempt retry marker.
    """
    from lane_result import (  # noqa: PLC0415
        DegenerateHandoffReason,
        adapter_refusal_metadata,
        classify_degeneracy,
    )

    payload = dict(result)
    if adapter_refusal_metadata(payload.get("raw_payload")) is not None:
        return payload
    raw_payload = payload.get("raw_payload")
    if (
        isinstance(raw_payload, dict)
        and raw_payload.get("remote_exec_mode") == "detached"
        and isinstance(raw_payload.get("job_id"), str)
        and raw_payload["job_id"].strip()
    ):
        return payload
    try:
        classification = classify_degeneracy(result, max_turns=max_turns)
    except (TypeError, ValueError, KeyError):
        return payload
    if classification != "degenerate_no_attempt":
        return payload
    reason = DegenerateHandoffReason.GUIDANCE_WITHOUT_ATTEMPT.value
    payload["outcome"] = "degenerate_no_attempt"
    payload["degenerate_reason"] = reason
    raw = dict(payload.get("raw_payload") or {}) if isinstance(payload.get("raw_payload"), dict) else {}
    raw["outcome"] = "degenerate_no_attempt"
    raw["degenerate_reason"] = reason
    payload["raw_payload"] = raw
    return payload


def _patch_result(path: Path, overrides: dict[str, Any]) -> None:
    """Merge overrides into the result file on disk."""
    data = _load_result(path)
    data.update(overrides)
    path.write_text(json.dumps(data, indent=2))


def _append_result_warning(path: Path, warning: dict[str, Any]) -> None:
    """Append one typed warning without duplicating an existing lane-exec copy."""
    data = _load_result(path)
    warnings = list(data.get("warnings") or [])
    if warning not in warnings:
        warnings.append(dict(warning))
    data["warnings"] = warnings
    path.write_text(json.dumps(data, indent=2))


# ---------------------------------------------------------------------------
# Per-session hardening helpers
# ---------------------------------------------------------------------------


def _finding_stable_id(finding: dict[str, Any]) -> str:
    """Derive a stable ID for a review finding to track recurrence across cycles.

    Canonical definition is ``review_runner.finding_stable_id`` — both callers
    share that one scheme. Do not invent a second id format here.
    """
    from review_runner import finding_stable_id  # noqa: PLC0415

    return finding_stable_id(finding)


def _compute_finding_diff(
    prev_finding_ids: set[str],
    current_findings: list[dict[str, Any]],
) -> dict[str, Any]:
    """Compare current findings against a previous set of stable IDs.

    Returns a dict with three keys:
    - ``new``: findings not present in ``prev_finding_ids``
    - ``recurring``: findings that were already in ``prev_finding_ids``
    - ``resolved_count``: number of IDs from ``prev_finding_ids`` not re-found
    """
    current_ids = {_finding_stable_id(f) for f in current_findings}
    new_findings = [f for f in current_findings if _finding_stable_id(f) not in prev_finding_ids]
    recurring = [f for f in current_findings if _finding_stable_id(f) in prev_finding_ids]
    resolved_count = len(prev_finding_ids - current_ids)
    return {
        "new": new_findings,
        "recurring": recurring,
        "resolved_count": resolved_count,
    }


def _update_exhaustion_streak(state_dir: Path, lane_id: str, run_id: str) -> int:
    """Increment and return the exhaustion streak counter for the current daemon session.

    The counter is scoped to ``run_id`` so a fresh daemon session always
    starts from zero even if the status file persists from a previous run.
    """
    status = _read_worker_status(state_dir, lane_id) or {}
    streak_info = status.get("exhaustion_streak")
    if not isinstance(streak_info, dict) or streak_info.get("run_id") != run_id:
        streak_info = {"run_id": run_id, "count": 0}
    streak_info["count"] = int(streak_info.get("count") or 0) + 1
    status["exhaustion_streak"] = streak_info
    _status_path(state_dir, lane_id).parent.mkdir(parents=True, exist_ok=True)
    _status_path(state_dir, lane_id).write_text(json.dumps(status, indent=2, sort_keys=True))
    return streak_info["count"]


def _reset_exhaustion_streak(state_dir: Path, lane_id: str, run_id: str) -> None:
    """Reset exhaustion streak to zero after successful review convergence."""
    status = _read_worker_status(state_dir, lane_id) or {}
    status["exhaustion_streak"] = {"run_id": run_id, "count": 0}
    _status_path(state_dir, lane_id).parent.mkdir(parents=True, exist_ok=True)
    _status_path(state_dir, lane_id).write_text(json.dumps(status, indent=2, sort_keys=True))


def _check_token_burn(
    *,
    state_dir: Path,
    lane_id: str,
    run_id: str,
    threshold: int,
    log_dir: Path,
) -> bool:
    """Emit a ``token_burn_warning`` event if cumulative token usage exceeds threshold.

    Returns True if the threshold was exceeded.
    """
    status = _read_worker_status(state_dir, lane_id) or {}
    obs = status.get("observability") or {}
    history = obs.get("history") if isinstance(obs, dict) else None
    if not isinstance(history, list):
        return False
    cumulative = sum(
        int((entry.get("token_usage_totals") or {}).get("total_tokens") or 0)
        for entry in history
        if isinstance(entry, dict)
    )
    if cumulative < threshold:
        return False
    entry: dict[str, Any] = {
        "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "lane": lane_id,
        "level": "WARNING",
        "event": "token_burn_warning",
        "run_id": run_id,
        "cumulative_tokens": cumulative,
        "threshold": threshold,
    }
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / f"worker-{lane_id}.jsonl"
    rotate_jsonl_if_needed(path, _MAX_LOG_BYTES)
    with path.open("a") as fh:
        fh.write(json.dumps(entry, default=str) + "\n")
    print(
        f"[WARNING] token_burn_warning cumulative_tokens={cumulative} threshold={threshold}",
        flush=True,
    )
    return True


# ---------------------------------------------------------------------------
# Worker loop
# ---------------------------------------------------------------------------


def _resolve_grok_cycle_bounds(config: WorkerConfig) -> WorkerConfig:
    """Derive single-cycle bounds from token_budget when unset.

    Covers both bounded families: the wall-clock-only family (timeout alone) is
    handled first, because it must NOT be handed a ``max_turns`` its CLI has no
    flag to enforce.
    """
    if config.token_budget is None or config.token_budget <= 0:
        return config

    if backend_supports_adapter_timeout_bounds(config.backend):
        from workbay_orchestrator_mcp.orchestration.backend_spec import (  # noqa: PLC0415
            remote_lane_timeout_ceiling_s,
            resolve_remote_lane_timeout_s,
        )

        if config.adapter_timeout is not None:
            return replace(
                config,
                adapter_timeout=resolve_remote_lane_timeout_s(config.backend, config.adapter_timeout),
            )
        from offload_profiles import derive_adapter_timeout_bounds  # noqa: PLC0415

        # Deliberately NOT grok_timeout: that field also drives the local
        # TEST_CMD self-verify clock, and an agent-turn bound must not silently
        # double as a test deadline.
        # Size derived bounds against the same call-time ceiling the resolver
        # enforces. resolve_adapter_timeout_cap reads import-time
        # CURSOR_TIMEOUT_CAP (900); remote_lane_timeout_ceiling_s reads
        # WORKBAY_CURSOR_TIMEOUT so a derived value cannot exceed the ceiling
        # it is later checked against (REF-03).
        timeout_cap = remote_lane_timeout_ceiling_s(config.backend)
        derived_timeout = derive_adapter_timeout_bounds(config.token_budget, timeout_cap=timeout_cap)["timeout"]
        return replace(
            config,
            adapter_timeout=resolve_remote_lane_timeout_s(config.backend, derived_timeout),
        )

    if not backend_supports_token_budget_cycle_bounds(config.backend):
        return config
    if config.grok_max_turns is not None and config.grok_timeout is not None:
        return config
    from grok_lane_config import GROK_TIMEOUT_CAP, SECONDS_PER_TURN  # noqa: PLC0415
    from offload_preflight import derive_grok_single_cycle_bounds  # noqa: PLC0415

    bounds = derive_grok_single_cycle_bounds(config.token_budget)
    grok_max_turns = config.grok_max_turns if config.grok_max_turns is not None else bounds["max_turns"]
    if config.grok_timeout is not None:
        # Inverse case: caller set the clock only. Keep their timeout and use
        # token-budget-derived turns — never silently rewrite a caller value.
        grok_timeout = config.grok_timeout
    elif config.grok_max_turns is not None:
        # Caller set turns without a clock: fund those turns (cap-respecting).
        # Do not reduce caller-supplied max_turns to fit a smaller derived clock
        # ([AGT-10] no silent caps).
        funded_timeout = min(GROK_TIMEOUT_CAP, config.grok_max_turns * SECONDS_PER_TURN)
        grok_timeout = max(bounds["timeout"], funded_timeout)
    else:
        grok_timeout = bounds["timeout"]
    return replace(
        config,
        grok_max_turns=grok_max_turns,
        grok_timeout=grok_timeout,
    )


@dataclass
class WorkerConfig:
    __module__ = "builtins"
    orchestrator_root: Path
    task_ref: str
    lane_id: str
    session: str
    worktree_path: Path
    max_review_cycles: int = 3
    max_repeated_state: int = 2
    poll_interval: int = 30
    # dormant_poll_deadline is measured in polls; this independent ceiling is seconds.
    dormant_poll_deadline: int = _DEFAULT_DORMANT_POLL_DEADLINE
    dormant_max_wall_clock_seconds: int = _DEFAULT_DORMANT_MAX_WALL_CLOCK_SECONDS
    single_pass: bool = False
    backend: str = "codex-cli"
    session_mode: str = "fresh_turn"
    reasoning_effort: str = "inherit"
    speed: str | None = None
    tier: str | None = None
    model: str | None = None
    codex_bin: str | None = None
    codex_args: list[str] | None = None
    grok_bin: str | None = None
    grok_args: list[str] | None = None
    grok_max_turns: int | None = None
    grok_timeout: int | None = None
    # Wall-clock-only adapter family: the per-cycle AGENT bound. Separate
    # from grok_timeout because that field also drives the local TEST_CMD
    # self-verify clock — reusing it would let a small token_budget cap the test
    # suite and fail a green run for being slow rather than broken.
    adapter_timeout: int | None = None
    dry_run: bool = False
    token_budget: int | None = None
    test_cmd: str | None = None
    # Set only by the managed daemon controller. Direct CLI/test starts have no
    # supervisor and must remain alive independently of their invoking shell.
    supervisor_pid: int | None = None
    # Present for MCP offload passes; daemon-started sessions have no pass id.
    # Kept last to preserve the positional shape of this established dataclass.
    pass_id: str | None = None
    # Capability evidence is a worker-generation input, not ambient process
    # state. These fields are threaded unchanged through every remote attempt.
    capability_receipt_id: str | None = None
    capability_config_digest: str | None = None
    dispatch_id: str | None = None
    # Offload passes that authorize a separate model clock carry the caller's
    # total lifecycle deadline (remote_phase_budget.RemotePhaseBudget) here.
    # adapter_timeout then bounds only the model process; local TEST_CMD and
    # daemon loops never read this field. None keeps the established contract.
    remote_phase_budget: Any = None
    # Managed passes resolve once before reservation and capability preflight.
    # Daemon sessions keep their existing per-cycle row routing when absent.
    resolved_routing: RoutingQuad | None = None
    native_validation_config: Path | None = None
    native_validation_digest: str | None = None


@dataclass
class WorkerRunContext:
    """Mutable per-cycle state threaded through the worker phase functions."""

    __module__ = "builtins"
    # Stable references (set once, read by all phases)
    config: WorkerConfig
    log_dir: Path
    state_dir: Path
    run_id: str
    token_burn_threshold: int
    log: Any
    # Dynamic per-cycle params (may be overridden by MCP each cycle)
    backend: str
    model: "str | None"
    reasoning_effort: str
    speed: "str | None" = None
    tier: "str | None" = None
    routing_initialized: bool = False
    # Per-cycle mutable state
    cycle: int = 0
    final_result_path: "Path | None" = None
    lane_kind: "str | None" = None
    implementation_result: "dict[str, Any] | None" = None
    last_findings: "list[dict[str, Any]]" = field(default_factory=list)
    prev_finding_ids: "set[str]" = field(default_factory=set)
    # Canonical receipt this worker's previous review cycle produced (D1); the
    # next cycle must load exactly it rather than review as a first round.
    review_receipt_pass_id: "str | None" = None
    handoff_exit: int = 1
    # handoff_exit defaults to 1 (fail-closed), so a nonzero value alone cannot
    # distinguish "submit failed" from "submit never ran". This flag is the
    # discriminator's precondition. Post-init reassignment of handoff_exit
    # auto-sets this True (see __setattr__); cycle reset clears it.
    handoff_attempted: bool = False
    handoff_stderr_head: "str | None" = None
    worker_handoff_action: "str | None" = None
    worker_blockers: "list[str]" = field(default_factory=list)
    previous_run_exhausted: bool = False
    cumulative_tokens: int = 0
    token_budget_tripped: bool = False
    dispatch_breaker_failure_class: str | None = None
    dispatch_breaker_refusal: dict[str, Any] | None = None
    dispatch_breaker_blocker_tripped: bool = False
    # First-turn toolless placeholders get one re-dispatch of the same brief.
    # Genuine handoff-content refusals keep a separate quarantine retry budget of 0.
    degenerate_retries: int = 0
    # Continuous workers keep a small, typed admission-defer circuit separate
    # from backend transport breakers. A lease-backed defer is not a backend
    # failure, but an identical stream must still converge to one operator
    # blocker instead of redispatching forever.
    admission_defer_reason: str | None = None
    # The current-cycle arm above is cleared before every dispatch. Keep the
    # previous typed reason separately so identical deferrals remain a streak
    # across those cycle boundaries.
    admission_defer_last_reason: str | None = None
    admission_defer_expiry_epoch: int | None = None
    admission_defer_streak: int = 0
    admission_defer_blocker_tripped: bool = False
    # The remote lease carrier is persisted in worker status before the remote
    # runner starts so a force-stop can release it after local SIGKILL.
    remote_lease: dict[str, Any] | None = None
    token_usage_absent_warned: bool = False
    # True once a SUBAGENT_TURN_COMPLETE event with usable token usage was
    # recorded during the current exec (reset per exec). Gates the post-exec
    # result-telemetry path so observed usage is never double-recorded.
    event_turn_usage_seen: bool = False
    # Wall-clock seconds around the last adapter execute (implementation note S1).
    last_exec_duration_seconds: float | None = None
    # implementation note S1.3: per-cycle host wall epoch (int(time.time())) at the
    # dispatch decision site. Opens pre_spawn (= spawn_ts − decision_ts).
    # Optional / fail-open: None flows through without changing dispatch.
    decision_ts: int | None = None
    # Cycle-level reasoning effort (resolved per-cycle, set by _execute_phase)
    cycle_reasoning_effort: "str | None" = None
    execution_requested_effort: str = "inherit"
    execution_effective_effort: str = "inherit"
    # Set only by an adapter's EXEC_SPAWNED callback.  In particular, a
    # structured preflight refusal may return a result file without starting a
    # transport and must not mint an observed-routing receipt.
    current_process_ran: bool = False
    # A failed protected observation is an accounting hold, never a verdict.
    adapter_refusal_evidence_error: str | None = None
    execute_stop_reason: str | None = None
    # Last execute-phase exception text (implementation note S3: named bootstrap/manifest errors).
    execute_error: str | None = None
    # A failed lane-row read is distinct from an operator-cleared command. Keep
    # the spawn carrier for parity, but make the verification gate inconclusive.
    row_read_note: "dict[str, Any] | None" = None
    # Monotonic timestamp of the current dormant spell. Cleared on wake so a
    # later idle period cannot inherit a stale age and reap immediately.
    dormant_entered_monotonic: float | None = None
    # Durable checkpoint SHAs landed by the daemon caller. The shared offload
    # helper uses the list length for idempotent checkpoint numbering.
    checkpoint_commits: "list[str]" = field(default_factory=list)
    # Git-state signatures captured at the start of an actionable pass. The
    # daemon checkpoint path may commit only paths changed after this boundary,
    # so pre-dispatch dirt and unrelated staged work are never swept in.
    checkpoint_baseline: "dict[str, dict[str, str]] | None" = None
    checkpoint_head_baseline: "dict[str, str] | None" = None
    checkpoint_baseline_error: str | None = None
    checkpoint_baseline_captured: bool = False
    # A preserve failure is an open circuit: continuous mode must stop instead
    # of immediately redispatching against the same dirty tree.
    checkpoint_failed: bool = False
    final_result_snapshot: "dict[str, Any] | None" = None
    remote_result_path: "Path | None" = None
    # Consecutive poll_lane_state RuntimeError count. Reset on every successful
    # poll so a later outage cannot inherit a stale streak (RES-05).
    consecutive_poll_errors: int = 0
    last_poll_error: str | None = None
    # Persisted exact-tip gate for the current cycle, set by the offload pass or
    # by an ordinary daemon cycle (persist_verified_lane_gate). An off-box
    # _verify_phase consumes it and never re-runs lane-check on the host.
    verified_gate_evidence: dict[str, Any] | None = None
    native_validation_result: "NativeValidationResult | None" = None
    native_validation_milestone: str | None = None
    native_validation_attempt_id: str | None = None
    native_validation_prepared: bool = False
    native_validation_error: str | None = None
    n3_reclaim_last_monotonic: float | None = None
    n3_reclaim_cursor: str | None = None
    n3_reclaim_pending_child: subprocess.Popen[bytes] | None = None

    def __setattr__(self, name: str, value: object) -> None:
        # Couple post-init handoff_exit writes to attempted-ness so a recorded
        # submit exit (production _run_final_handoff sites or test injects) cannot
        # drift from the discriminator precondition. Init's first write leaves
        # handoff_attempted at its default False.
        if name == "handoff_exit" and "handoff_exit" in self.__dict__:
            object.__setattr__(self, name, value)
            object.__setattr__(self, "handoff_attempted", True)
            return
        object.__setattr__(self, name, value)

    def reset_for_new_cycle(self) -> None:
        """Reset per-cycle handoff observation state to its fail-closed default.

        Order matters and is the whole point of this method living here: writing
        handoff_exit re-arms handoff_attempted through __setattr__, so the
        sentinel must be cleared afterwards, and via object.__setattr__ so the
        clear cannot itself be re-armed. Keeping this in one place means no call
        site can get the order wrong.

        Scope is handoff state plus the checkpoint-failure circuit latch
        (INTEGB-05). ``execute_error`` is last-execute diagnostic state and is
        not cleared here: it does not participate in the
        handoff_exit/__setattr__ coupling, and the sole production reader
        (offload early execute-fail arm) co-breaks with the sole write, so
        sticky values are unreachable as a cross-cycle named cause under
        production control flow.
        """
        self.handoff_exit = 1
        object.__setattr__(self, "handoff_attempted", False)
        self.checkpoint_failed = False

    def note_admission_defer(self, reason: str | None, expiry_epoch: int | None = None) -> None:
        """Record one typed defer and update the consecutive-reason streak."""
        normalized_reason = str(reason or "unknown").strip() or "unknown"
        if normalized_reason == self.admission_defer_last_reason:
            self.admission_defer_streak += 1
        else:
            self.admission_defer_streak = 1
            self.admission_defer_blocker_tripped = False
        self.admission_defer_last_reason = normalized_reason
        self.admission_defer_reason = normalized_reason
        self.admission_defer_expiry_epoch = expiry_epoch

    def clear_admission_defer(self) -> None:
        """Clear the current defer marker after a non-deferred cycle."""
        self.admission_defer_reason = None
        self.admission_defer_last_reason = None
        self.admission_defer_expiry_epoch = None
        self.admission_defer_streak = 0
        self.admission_defer_blocker_tripped = False


_MAX_TURNS_FAILURE_RE = re.compile(r"max\s+turns?\s+reached", re.IGNORECASE)

# implementation note S3 [DATA-14]: single-sourced hermetic self-verify env injection.
# Explicit brief values already present in TEST_CMD win (string-scan per key).
HERMETIC_SELF_VERIFY_ENV_KEYS: tuple[str, ...] = (
    "HOME",
    "TMPDIR",
    "WORKBAY_DISABLE_INVOKING_REPO_TRIPWIRE",
    # Unconditional (all backends, unlike the grok-cli-scoped tripwire): lane
    # self-verify runs `../../.venv/bin/python -m pytest` from the linked
    # worktree, and workbay-system's pytest path-guard would otherwise hard-fail
    # the session on the cross-worktree editable load (decision 4885). This trades
    # the guard's fail-closed catch of a mis-resolved editable for fail-open in
    # self-verify; the compensating control is check_worktree_env_readiness (offload
    # preflight), which probes sibling-import health from the lane .venv up front.
    "WORKBAY_DISABLE_PYTEST_PATH_GUARD",
)
HERMETIC_SELF_VERIFY_TMPDIR = "/tmp"
HERMETIC_SELF_VERIFY_TRIPWIRE = "1"
HERMETIC_SELF_VERIFY_PATH_GUARD = "1"
# S3-A-03: only TRUE leading env assignments (POSIX prefix position) count as
# explicit brief values. Matching KEY= anywhere in the string false-positived on
# quoted/embedded occurrences (e.g. ``pytest -k "HOME=x"``) and silently skipped
# the hermetic injection. Values may be quoted; an empty value (``KEY=``) is valid.
_HERMETIC_LEADING_ASSIGN_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)=(?:\"[^\"]*\"|'[^']*'|[^\s\"']+)*")

# Finite fallback bound for the self-verify TEST_CMD subprocess when the lane has
# no resolved single-cycle timeout (e.g. non-grok backends). Prevents a hanging
# test command from stalling a synchronous offload pass indefinitely.
_SELF_VERIFY_TIMEOUT_SECONDS = 1800
_OFF_BOX_SELF_VERIFY_ABSENCE_KEY = "off_box_self_verify_absence"
_OFF_BOX_SELF_VERIFY_ABSENCE_REASONS = frozenset(
    {
        "absent",
        "empty",
        "oversized",
        "unparseable",
        "missing_exit_code",
        "unreadable",
    }
)


def _coerce_captured(value: "str | bytes | None") -> str:
    """Normalize a subprocess capture (str, raw bytes, or None) to text.

    ``subprocess.TimeoutExpired`` carries raw ``bytes`` for captured streams even
    in text mode, and ``None`` for a stream that produced no data, so callers must
    coerce each stream independently before concatenation.
    """
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return value


def _tail_text(text: str, limit: int = 2000) -> str:
    normalized = (text or "").strip()
    if len(normalized) <= limit:
        return normalized
    return normalized[-limit:]


def _is_max_turns_failure_message(message: str) -> bool:
    return bool(_MAX_TURNS_FAILURE_RE.search(message or ""))


def _record_self_verify_blocker(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    test_cmd: str,
    output_tail: str,
    self_verify_gate: str | None = None,
) -> None:
    """Best-effort typed blocker for worker self-verify gate failures.

    ``self_verify_gate`` is the caller's ``offload_pass._self_verify_gate_status``
    verdict. Only ``unrun`` (no suite ran, e.g. a missing off-box capture) is
    labelled "verification unavailable"; anything else, including an omitted
    gate and mixed evidence the classifier vetoed to ``red``, keeps the red
    label (fail-safe). The blocker ID and attribution are identical in both arms.
    """
    tail = _tail_text(output_tail, 500)
    if self_verify_gate == "unrun":
        description = (
            f"Worker self-verify unavailable for lane '{lane_id}' on `{test_cmd}` "
            f"(self_verify_gate=unrun: verification did not run, not a red test); "
            f"no green commit recorded. Output tail: {tail}"
        )
    else:
        description = (
            f"Worker self-verify failed for lane '{lane_id}' on `{test_cmd}`; "
            f"no green commit recorded. Output tail: {tail}"
        )
    try:
        from workbay_handoff_mcp import api  # noqa: PLC0415
        from workbay_handoff_mcp.config import RuntimeConfig  # noqa: PLC0415

        config = RuntimeConfig.for_repo(orchestrator_root)
        api.configure_runtime(config)
        api.report_blocker(
            operation="add",
            blocker_id=f"self_verify_failed_{lane_id}",
            description=description,
            task_ref=task_ref,
            lane_id=lane_id,
        )
    except Exception as exc:  # noqa: BLE001 - best-effort; must not abort the pass
        logger.warning("self_verify blocker recording skipped for %s/%s: %s", task_ref, lane_id, exc)


def hermetic_self_verify_home(worktree_path: Path | str) -> str:
    """Lane-scoped HOME for hermetic TEST_CMD injection (implementation note S3 / T16)."""
    home = Path(worktree_path).expanduser().resolve() / ".workbay" / "self-verify-home"
    home.mkdir(parents=True, exist_ok=True)
    return str(home)


def _leading_env_assignment_names(cmd: str) -> set[str]:
    """Names of TRUE leading ``KEY=value`` assignments at the head of ``cmd``.

    Consumes consecutive assignment tokens from the start only — a quoted or
    embedded ``KEY=`` later in the command line is an argument, not an explicit
    env override (S3-A-03).
    """
    names: set[str] = set()
    rest = cmd.strip()
    while rest:
        match = _HERMETIC_LEADING_ASSIGN_RE.match(rest)
        if not match:
            break
        names.add(match.group(1))
        rest = rest[match.end() :].lstrip()
    return names


def inject_hermetic_test_cmd_env(test_cmd: str, *, home: str, backend: str | None = None) -> tuple[str, list[str]]:
    """Prepend missing hermetic env assignments to TEST_CMD ([DATA-14], [TEST-06]).

    Explicit values already present as LEADING assignments in the command win
    (S3-A-03). The invoking-repo tripwire disable is scoped to grok-cli backends
    only by default (S3-A-04) — other backends keep the tripwire armed unless
    the brief disables it explicitly. Returns
    ``(possibly_prefixed_cmd, injected_key_names)``.
    """
    cmd = str(test_cmd or "").strip()
    if not cmd:
        return cmd, []
    present = _leading_env_assignment_names(cmd)
    defaults: dict[str, str] = {
        "HOME": home,
        "TMPDIR": HERMETIC_SELF_VERIFY_TMPDIR,
        "WORKBAY_DISABLE_INVOKING_REPO_TRIPWIRE": HERMETIC_SELF_VERIFY_TRIPWIRE,
        "WORKBAY_DISABLE_PYTEST_PATH_GUARD": HERMETIC_SELF_VERIFY_PATH_GUARD,
    }
    prefixes: list[str] = []
    injected: list[str] = []
    for key in HERMETIC_SELF_VERIFY_ENV_KEYS:
        if key in present:
            continue
        if key == "WORKBAY_DISABLE_INVOKING_REPO_TRIPWIRE" and (backend or "").strip() != "grok-cli":
            continue
        prefixes.append(f"{key}={defaults[key]}")
        injected.append(key)
    if not prefixes:
        return cmd, []
    return f"{' '.join(prefixes)} {cmd}", injected


def _consume_off_box_self_verify(ctx: WorkerRunContext, test_cmd: str) -> dict[str, Any]:
    """Consume an off-box backend's captured self-verify result (item 26).

    Reads ``off_box_self_verify`` from the lane result file and maps it to the
    self-verify return shape WITHOUT a local re-run. OBS-08: a commit-landed
    off-box lane that reported NO capture is a typed FAILURE (the gate cannot be
    confirmed), never a silent pass and never a venv-less local re-run.

    Surfaces ``self_verify_outcome`` from ``raw_payload`` when the adapter stamped
    it (``passed`` / ``failed`` / ``harness_error``). When there is no capture the
    consumer-side decision is ``not_run`` (the script never emits that literal).
    ``passed`` remains the gate; the enum only makes the failure legible.
    """
    captured: dict[str, Any] | None = None
    stamped_outcome: str | None = None
    capture_absence_reason: str | None = None
    if ctx.final_result_path is not None and ctx.final_result_path.exists():
        try:
            result = _load_result(ctx.final_result_path)
        except (OSError, json.JSONDecodeError, RuntimeError):
            result = {}
        if not isinstance(result, dict):
            result = {}
        raw = result.get("off_box_self_verify")
        if isinstance(raw, dict):
            captured = raw
        # Enum travels on raw_payload (adapter stamps it; never inside the
        # four-key off_box_self_verify whitelist).
        raw_payload = result.get("raw_payload")
        if isinstance(raw_payload, dict):
            candidate = raw_payload.get("self_verify_outcome")
            if candidate in ("passed", "failed", "harness_error"):
                stamped_outcome = str(candidate)
            candidate_reason = raw_payload.get(_OFF_BOX_SELF_VERIFY_ABSENCE_KEY)
            if candidate_reason in _OFF_BOX_SELF_VERIFY_ABSENCE_REASONS:
                capture_absence_reason = str(candidate_reason)
    if captured is None:
        # No capture → consumer-side "not_run" (script defers this decision).
        reason_detail = (
            f"; {_OFF_BOX_SELF_VERIFY_ABSENCE_KEY}={capture_absence_reason}"
            if capture_absence_reason is not None
            else ""
        )
        out: dict[str, Any] = {
            "skipped": False,
            "passed": False,
            "command": test_cmd,
            "output_tail": _tail_text(
                "off-box self-verify result unavailable (self_verify_outcome=not_run"
                f"{reason_detail}): "
                "this backend runs tests off-box but reported no off_box_self_verify "
                "capture, so the gate cannot be confirmed "
                "(not re-running locally in a venv-less linked worktree)."
            ),
            "exit_code": 70,
            "injected_env": [],
            "off_box_delegated": True,
            "self_verify_outcome": "not_run",
        }
        if capture_absence_reason is not None:
            out[_OFF_BOX_SELF_VERIFY_ABSENCE_KEY] = capture_absence_reason
        return out
    try:
        exit_code = int(captured.get("exit_code", 1))
    except (TypeError, ValueError):
        exit_code = 1
    passed = bool(captured.get("passed", exit_code == 0))
    command = str(captured.get("command") or test_cmd)
    if ctx.final_result_path is not None and ctx.final_result_path.exists():
        _patch_result(ctx.final_result_path, {"tests_run": [command]})
    tail = str(captured.get("output_tail") or "")
    # Include the outcome in the human-facing tail so an operator can tell
    # "your tests failed" from "I could not find an interpreter" (harness_error).
    # The prefix gets its own line: the shared classifier in offload_pass anchors
    # red evidence (``FAILED <nodeid>``) at line start, so a same-line prefix
    # would hide it and let quoted shell text promote a red suite to unrun
    # (internal / [ARCH-13]).
    if stamped_outcome is not None:
        if tail:
            tail = f"self_verify_outcome={stamped_outcome}\n{tail}"
        else:
            tail = f"self_verify_outcome={stamped_outcome}"
    out: dict[str, Any] = {
        "skipped": False,
        "passed": passed,
        "command": command,
        "output_tail": _tail_text(tail),
        "exit_code": exit_code,
        "injected_env": [],
        "off_box_delegated": True,
    }
    if stamped_outcome is not None:
        out["self_verify_outcome"] = stamped_outcome
    return out


def _self_verify_phase(ctx: WorkerRunContext) -> dict[str, Any]:
    """Run the lane's structured TEST_CMD in the worktree (backend-neutral).

    Returns a result dict with keys: skipped, passed, command, output_tail,
    exit_code, injected_env (list of hermetic keys prepended when absent).
    Patches the lane result file's tests_run when a result path exists.
    """
    raw_test_cmd = str(ctx.config.test_cmd or "").strip()
    if ctx.row_read_note:
        return {
            "skipped": False,
            "passed": False,
            "command": raw_test_cmd or None,
            "output_tail": "self_verify_outcome=not_run: lane row test_cmd read failed",
            "exit_code": 75,
            "injected_env": [],
            "self_verify_outcome": "not_run",
            "warning": dict(ctx.row_read_note),
        }
    if not raw_test_cmd:
        return {
            "skipped": True,
            "passed": True,
            "command": None,
            "output_tail": "",
            "exit_code": 0,
            "injected_env": [],
        }

    # Off-box self-verify consumption (item 26, backend-NEUTRAL): a backend that
    # runs the lane TEST_CMD on the same remote host as the agent (grok-remote
    # today, codex-remote next) reports the outcome on
    # BackendResult.off_box_self_verify. Consume that captured result instead of
    # re-running the suite locally — the linked worktree has no root .venv
    # (`../../.venv/bin/python` → exit 127) and re-running an off-box lane is
    # redundant (REF-20 / RES-13). The capability is declared in the registry,
    # never a backend-name check (REF-24).
    from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
        backend_runs_self_verify_off_box,
    )

    if backend_runs_self_verify_off_box(ctx.backend):
        return _consume_off_box_self_verify(ctx, raw_test_cmd)

    # implementation note S3 [DATA-14]: hermetic env prefix when absent from the brief's
    # test_cmd (HOME/TMPDIR; tripwire disable is grok-cli-only, S3-A-04).
    # Explicit LEADING brief assignments win (S3-A-03).
    home = hermetic_self_verify_home(ctx.config.worktree_path)
    test_cmd, injected_env = inject_hermetic_test_cmd_env(raw_test_cmd, home=home, backend=ctx.backend)

    env = pythonpath_env(ctx.config.orchestrator_root, task_ref=ctx.config.task_ref, lane_id=ctx.config.lane_id)
    # Bound the self-verify subprocess: the offload pass only checks its deadline
    # cooperatively between phases and cannot interrupt a blocked child, so a
    # hanging TEST_CMD would otherwise stall the whole synchronous pass past its
    # budget. Prefer the resolved single-cycle timeout; fall back to a finite cap.
    #
    # Reads `grok_timeout` only, and that is deliberate. The wall-clock-only
    # family carries its derived AGENT bound in `adapter_timeout` instead, kept
    # out of this clock: that bound can be as low as the 60s floor, and capping
    # the suite with it would fail a green suite for being slow rather than
    # broken (this package's own suite takes ~120s). An explicitly-supplied
    # `grok_timeout` stays a real self-verify bound for any backend.
    timeout_seconds = int(ctx.config.grok_timeout or _SELF_VERIFY_TIMEOUT_SECONDS)
    # internal D4: serialize the lane suite behind the global suite lock so
    # two lanes never run heavy suites concurrently (the memory-spike this plan
    # exists to prevent). A lock timeout is a typed deferral; the bulkhead is a
    # no-op when disabled (WORKBAY_HOSTGOV_DISABLE / enforcement=off).
    from workbay_orchestrator_mcp.orchestration.host_resources import (  # noqa: PLC0415
        SuiteLockTimeout,
        acquire_suite_bulkhead,
    )

    try:
        suite_fd = acquire_suite_bulkhead(ctx.config.orchestrator_root)
    except SuiteLockTimeout as exc:
        return {
            "skipped": False,
            "passed": False,
            "command": test_cmd,
            "output_tail": _tail_text(f"self-verify deferred (suite lock): {exc}"),
            "exit_code": 75,
            "injected_env": injected_env,
            "suite_lock_timeout": True,
        }
    try:
        try:
            completed = subprocess.run(
                ["/bin/bash", "-lc", test_cmd],
                cwd=ctx.config.worktree_path,
                capture_output=True,
                text=True,
                check=False,
                env=env,
                timeout=timeout_seconds,
            )
        except subprocess.TimeoutExpired as exc:
            # In text mode TimeoutExpired.stdout/.stderr are raw bytes (never encoded)
            # or None for a stream that produced nothing — decode each independently
            # BEFORE concatenating, or a single-stream-output command (every real test
            # runner) would raise `str + bytes` TypeError and lose the typed outcome.
            partial = _coerce_captured(exc.stderr) + _coerce_captured(exc.stdout)
            output_tail = _tail_text(f"self-verify TEST_CMD timed out after {timeout_seconds}s\n{partial}")
            if ctx.final_result_path is not None and ctx.final_result_path.exists():
                _patch_result(ctx.final_result_path, {"tests_run": [test_cmd]})
            return {
                "skipped": False,
                "passed": False,
                "command": test_cmd,
                "output_tail": output_tail,
                "exit_code": 124,
                "injected_env": injected_env,
            }
        output_tail = _tail_text((completed.stderr or "") + (completed.stdout or ""))
        passed = completed.returncode == 0
        if ctx.final_result_path is not None and ctx.final_result_path.exists():
            _patch_result(ctx.final_result_path, {"tests_run": [test_cmd]})
        return {
            "skipped": False,
            "passed": passed,
            "command": test_cmd,
            "output_tail": output_tail,
            "exit_code": completed.returncode,
            "injected_env": injected_env,
        }
    finally:
        if suite_fd is not None:
            os.close(suite_fd)


def _grok_build_contamination_info(ctx: WorkerRunContext) -> dict[str, Any] | None:
    """Return grok-build contamination metadata from the execution result, if present.

    implementation note S2 [REF-19]: pin attestation is retired, so the old
    ``scan_input_absence`` / ``format_drift`` arms were unreachable (the adapter
    no longer emits their blocker strings) and are deleted. The only remaining
    branch is ``contamination`` — grok-build authored AssistantItems.
    """
    if ctx.final_result_path is None or not ctx.final_result_path.exists():
        return None
    try:
        result = _load_result(ctx.final_result_path)
    except (OSError, json.JSONDecodeError):
        return None
    raw = result.get("raw_payload") if isinstance(result.get("raw_payload"), dict) else {}
    evidence = raw.get("composer_violation_evidence")
    blockers = [str(item) for item in result.get("blockers", []) if str(item).strip()]
    contaminated = bool(evidence) or any(model_routing.ModelId.GROK_BUILD in blocker.lower() for blocker in blockers)
    if not contaminated:
        return None
    return {
        "branch": "contamination",
        "blockers": blockers,
        "evidence": list(evidence) if isinstance(evidence, list) else [],
        "contamination_count": len(evidence) if isinstance(evidence, list) else 0,
    }


def _poll_phase(ctx: WorkerRunContext) -> "str | None":
    """Poll lane state.  Returns the lane_state string, or raises on hard errors.

    Returns ``None`` if the caller should skip to the next poll cycle
    (i.e. lane is not actionable).  Returns ``"actionable"`` to proceed.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = ctx.config
    try:
        lane_state = poll_lane_state(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            worktree_path=config.worktree_path,
        )
    except RuntimeError as exc:
        ctx.last_poll_error = str(exc)
        ctx.consecutive_poll_errors += 1
        ctx.log(
            "ERROR",
            WorkerEventName.POLL_ERROR,
            error=str(exc),
            reason=POLL_ERROR_SKIP_REASON,
        )
        return None
    ctx.consecutive_poll_errors = 0
    ctx.last_poll_error = None
    return lane_state


def _breaker_dispatch_id(ctx: WorkerRunContext) -> str | None:
    """Read the latest dispatch, including a brief consumed by this execution."""
    from workbay_handoff_mcp.config import RuntimeConfig
    from workbay_handoff_mcp.shared_schema import connect_handoff_db

    try:
        db_path = RuntimeConfig.for_repo(ctx.config.orchestrator_root).db_path
        with closing(connect_handoff_db(db_path, read_only=True)) as conn:
            row = conn.execute(
                "SELECT dispatch_id FROM lane_messages WHERE task_ref = ? AND lane_id = ? "
                "AND subject = 'brief:dispatch' ORDER BY id DESC LIMIT 1",
                (ctx.config.task_ref, ctx.config.lane_id),
            ).fetchone()
        return str(row[0]) if row and row[0] else None
    except (OSError, RuntimeError, sqlite3.Error):
        return None


def _breaker_trial_head(ctx: WorkerRunContext) -> str | None:
    try:
        result = _run_checkpoint_git(ctx.config.worktree_path, "rev-parse", "HEAD")
        return result.stdout.strip() if result.returncode == 0 else None
    except (OSError, RuntimeError):
        return None


def _breaker_trial_landed(ctx: WorkerRunContext, dispatch_id: str | None, before: str | None) -> bool:
    """Bind transport evidence to this dispatch and its synchronous execute interval."""
    if not dispatch_id or not before or _breaker_dispatch_id(ctx) != dispatch_id:
        return False
    after = _breaker_trial_head(ctx)
    if not after or after == before:
        return False
    try:
        return (
            _run_checkpoint_git(ctx.config.worktree_path, "merge-base", "--is-ancestor", before, after).returncode == 0
        )
    except (OSError, RuntimeError):
        return False


def _breaker_trial_has_model_result(result: dict[str, Any]) -> bool:
    """Recognize typed adapter evidence that a trial reached a model result."""
    raw = result.get("raw_payload") if isinstance(result.get("raw_payload"), dict) else {}
    if dispatch_breaker._is_worktree_local_prespawn_refusal(result, raw):
        return False
    response_model = result.get("response_model")
    return (isinstance(response_model, str) and bool(response_model.strip())) or isinstance(
        result.get("off_box_self_verify"), dict
    )


def _is_detached_pass_begin(config: WorkerConfig) -> bool:
    """Whether this worker call only submits a managed remote pass job."""
    from workbay_orchestrator_mcp.orchestration.remote_exec_mode import (
        current_remote_exec_selection,
        resolve_remote_exec_mode,
    )

    selection = current_remote_exec_selection(config.backend, repo_root=config.orchestrator_root)
    if selection is None:
        selection = resolve_remote_exec_mode(config.backend, repo_root=config.orchestrator_root)
    return (
        config.single_pass
        and bool(config.pass_id)
        and str(config.backend).endswith("-remote")
        and selection.mode == "detached"
    )


def _execute_phase(ctx: WorkerRunContext) -> bool:
    """Run the implementation pass for the current cycle.

    Returns True on success, False if execution failed (caller should break
    the cycle loop).  On success, ``ctx.final_result_path`` is updated and
    ``ctx.cycle_reasoning_effort`` / effort strings are set.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = ctx.config
    from workbay_orchestrator_mcp.orchestration.remote_exec_mode import RemoteExecModeError

    try:
        detached_pass_begin = _is_detached_pass_begin(config)
    except RemoteExecModeError as exc:
        ctx.execute_error = exc.code
        ctx.execute_stop_reason = exc.code
        ctx.log("WARNING", "dispatch_refused", failure_reason=exc.code, detail=str(exc))
        return False
    from backend_registry import get_adapter  # noqa: PLC0415
    from lane_exec import build_fix_prompt, run_lane_exec  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration.worker_daemon_ctl import _begin_terminal_attempt

    if not _is_detached_pass_begin(config):
        _begin_terminal_attempt(
            state_dir=ctx.state_dir,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            run_id=ctx.run_id,
        )

    # A previous cycle's verdict must never satisfy the current review.
    ctx.final_result_snapshot = None
    ctx.remote_result_path = None

    def _log_lock_deadline(exc: LockDeadlineExceeded, boundary: str) -> None:
        ctx.log(
            "WARNING",
            "lock_deadline_exceeded",
            lock_path=str(exc.lock_path),
            boundary=boundary,
            cycle=ctx.cycle,
        )

    def _record_breaker_failure(failure_class: str, *, model: str | None = None) -> bool:
        nonlocal trial_admitted, trial_outcome
        if trial_admitted and failure_class in {"transport", "checkpoint"}:
            trial_outcome = failure_class
            try:
                dispatch_breaker.finish_trial(config.orchestrator_root, trial_admission, failure_class)
            except LockDeadlineExceeded as exc:
                _log_lock_deadline(exc, "dispatch_breaker.finish_trial")
                return False
            trial_admitted = False
            return True
        if trial_admitted and failure_class != "configuration":
            trial_outcome = failure_class
            return True
        try:
            dispatch_breaker.record_failure(
                config.orchestrator_root,
                ctx.backend,
                failure_class,
                model=model,
            )
        except LockDeadlineExceeded as exc:
            _log_lock_deadline(exc, "dispatch_breaker.record_failure")
            return False
        return True

    def _record_breaker_success() -> bool:
        nonlocal trial_admitted, trial_outcome
        if trial_admitted:
            trial_outcome = "success"
            try:
                dispatch_breaker.finish_trial(config.orchestrator_root, trial_admission, "success")
            except LockDeadlineExceeded as exc:
                _log_lock_deadline(exc, "dispatch_breaker.finish_trial")
                return False
            trial_admitted = False
            return True
        try:
            dispatch_breaker.record_success(config.orchestrator_root, ctx.backend)
        except LockDeadlineExceeded as exc:
            _log_lock_deadline(exc, "dispatch_breaker.record_success")
            return False
        return True

    trial_admitted = False
    trial_admission = None
    trial_outcome = "neutral"

    def _breaker_admits_backend() -> bool:
        nonlocal trial_admitted, trial_admission
        try:
            dispatch_admission = dispatch_breaker.admit(
                config.orchestrator_root,
                ctx.backend,
                model=ctx.model,
                pid=os.getpid(),
                pass_id=config.pass_id,
                session=config.session,
            )
        except LockDeadlineExceeded as exc:
            _log_lock_deadline(exc, "dispatch_breaker.admit")
            setattr(ctx, "execute_error", str(exc))
            ctx.dispatch_breaker_refusal = {
                "refusal_kind": "dispatch_breaker_lock_refused",
                "breaker_key": ctx.backend,
                "opened_at": None,
                "failure_class": "neutral",
            }
            _write_worker_status(
                ctx.state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                state="execution_failed",
                summary=f"Dispatch breaker lock refused backend {ctx.backend}: {exc}",
                failure_stage="execute",
                cycle=ctx.cycle,
                attention_required=False,
                dispatch_refusal=ctx.dispatch_breaker_refusal,
            )
            return False
        if dispatch_admission.allowed:
            trial_admission = dispatch_admission
            trial_admitted = dispatch_admission.state == "half_open"
            return True
        ctx.dispatch_breaker_failure_class = dispatch_admission.failure_class
        error = (
            f"Dispatch breaker {dispatch_admission.breaker_key} refused admission: {dispatch_admission.reason}. "
            f"Reset with dispatch_breaker.reset(root, {ctx.backend!r}) / WORKBAY_DISPATCH_BREAKER_RESET."
        )
        setattr(ctx, "execute_error", error)
        remaining = re.search(r"remaining_cooldown_s=([0-9]+(?:\.[0-9]+)?)", dispatch_admission.reason)
        retryable = dispatch_admission.failure_class == "transport"
        ctx.dispatch_breaker_refusal = {
            "refusal_kind": "dispatch_breaker_open",
            "failure_kind": "breaker_open",
            "breaker_key": dispatch_admission.breaker_key,
            "opened_at": dispatch_admission.opened_at,
            "failure_class": dispatch_admission.failure_class,
            "retry_after_s": float(remaining.group(1)) if retryable and remaining else None,
            "retryable": retryable,
        }
        ctx.log(
            "WARNING",
            WorkerEventName.EXEC_FAILED,
            error=error,
            cycle=ctx.cycle,
            backend=ctx.backend,
            breaker_state=dispatch_admission.state,
            **ctx.dispatch_breaker_refusal,
        )
        _write_worker_status(
            ctx.state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="execution_failed",
            summary=error,
            result_path=ctx.final_result_path,
            failure_stage="execute",
            cycle=ctx.cycle,
            attention_required=dispatch_admission.failure_class == "configuration",
            dispatch_refusal=ctx.dispatch_breaker_refusal,
        )
        return False

    # Routing is resolved at the cycle boundary before breaker admission.  The
    # backend selected in the previous cycle may have an open breaker, but a
    # persisted row update must still be able to reroute this cycle to a healthy
    # backend without restarting the daemon.  NULL row cells are omitted from
    # the snapshot below so they remain unspecified rather than clearing the
    # prior dispatch pin ([RLSE-05]).
    ctx.dispatch_breaker_failure_class = None
    if ctx.dispatch_breaker_refusal is not None:
        setattr(ctx, "execute_error", None)
    ctx.dispatch_breaker_refusal = None

    # Fetch dynamic overrides from MCP at the start of each cycle
    mcp_params = _fetch_mcp_lane_params(config.orchestrator_root, config.task_ref, config.lane_id)
    lane_kind = mcp_params.get("lane_kind")
    ctx.lane_kind = lane_kind.strip().lower() if isinstance(lane_kind, str) and lane_kind.strip() else None
    if not ctx.routing_initialized and ctx.speed is None:
        ctx.speed = config.speed
    previous_quad = {
        "backend": ctx.backend,
        "model": ctx.model,
        "effort": ctx.reasoning_effort,
        "speed": ctx.speed,
        "tier": ctx.tier,
    }
    routing_snapshot = {
        key: str(mcp_params[key])
        for key in ("backend", "model", "reasoning_effort", "speed", "tier")
        if key in mcp_params and mcp_params[key] is not None
    }
    routing_values = routing_snapshot
    if config.resolved_routing is not None:
        route = config.resolved_routing
        routing_values = dict(
            backend=route.backend,
            model=route.model,
            reasoning_effort=route.effort or "inherit",
            speed=route.speed,
            tier=route.tier,
        )
    if "backend" in routing_values:
        ctx.log("INFO", WorkerEventName.MCP_BACKEND_OVERRIDE, old=ctx.backend, new=routing_values["backend"])
        ctx.backend = routing_values["backend"]
    if "model" in routing_values:
        ctx.log("INFO", WorkerEventName.MCP_MODEL_OVERRIDE, old=ctx.model, new=routing_values["model"])
        ctx.model = routing_values["model"]
    if "reasoning_effort" in routing_values:
        ctx.log(
            "INFO",
            WorkerEventName.MCP_EFFORT_OVERRIDE,
            old=ctx.reasoning_effort,
            new=routing_values["reasoning_effort"],
        )
        ctx.reasoning_effort = routing_values["reasoning_effort"]
    if "speed" in routing_values:
        ctx.speed = routing_values["speed"]
    if "tier" in routing_values:
        ctx.tier = routing_values["tier"]
    current_quad = {
        "backend": ctx.backend,
        "model": ctx.model,
        "effort": ctx.reasoning_effort,
        "speed": ctx.speed,
        "tier": ctx.tier,
    }
    if ctx.routing_initialized and current_quad != previous_quad:
        routing_recorded = _record_routing_switch_to_handoff(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            dispatch_id=ctx.run_id,
            cycle=ctx.cycle,
            from_quad=previous_quad,
            to_quad=current_quad,
        )
        if routing_recorded is False:
            _write_worker_status(
                ctx.state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                state="execution_failed",
                summary="Routing switch audit could not be persisted; refusing unaudited execution",
                failure_stage="execute",
                cycle=ctx.cycle,
                attention_required=True,
            )
            return False
    ctx.routing_initialized = True
    row_read_note = getattr(mcp_params, "row_read_note", None)
    ctx.row_read_note = dict(row_read_note) if row_read_note else None
    resolved_test_cmd, test_cmd_warning = resolve_dispatch_test_cmd(
        config.test_cmd,
        lane_id=config.lane_id,
        lane_row_value=TEST_CMD_NOT_SUPPLIED if row_read_note else mcp_params.get("test_cmd"),
    )
    if row_read_note:
        logger.warning(
            "%s task_ref=%s lane_id=%s cause=%s error=%s",
            row_read_note.get("type"),
            row_read_note.get("task_ref"),
            row_read_note.get("lane_id"),
            row_read_note.get("cause"),
            row_read_note.get("error"),
        )
    if test_cmd_warning:
        logger.warning(
            "lane %s test_cmd: row value len=%s digest=%s overrides explicit config len=%s digest=%s",
            config.lane_id,
            test_cmd_warning.get("held_len"),
            test_cmd_warning.get("held_digest"),
            test_cmd_warning.get("discarded_len"),
            test_cmd_warning.get("discarded_digest"),
        )
    config.test_cmd = resolved_test_cmd

    # Gate only the authoritative backend selected for this cycle.  In the
    # no-reroute case this is the configured backend; after a row update it is
    # the new backend, never the stale backend whose breaker prompted rerouting.
    if not _is_detached_pass_begin(config) and not _breaker_admits_backend():
        return False

    try:
        ctx.log("INFO", WorkerEventName.CYCLE_START, cycle=ctx.cycle)
        _write_worker_status(
            ctx.state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="executing",
            summary=f"Worker execution cycle {ctx.cycle + 1} is running.",
            cycle=ctx.cycle,
            routing_effective=current_quad,
        )

        # Build fix prompt override for cycles after the first
        prompt_override = None
        if ctx.cycle > 0 and ctx.final_result_path and ctx.last_findings:
            base_prompt_cmd = [
                resolve_lane_python(config.orchestrator_root),
                str(SCRIPT_DIR / "lane_prompt.py"),
                "--orchestrator-root",
                str(config.orchestrator_root),
                "--task-ref",
                config.task_ref,
                "--lane-id",
                config.lane_id,
                "--worktree-path",
                str(config.worktree_path),
            ]
            env = pythonpath_env(config.orchestrator_root, task_ref=config.task_ref, lane_id=config.lane_id)
            base_result = subprocess.run(base_prompt_cmd, capture_output=True, text=True, check=False, env=env)
            if base_result.returncode == 0:
                prompt_override = build_fix_prompt(base_result.stdout, ctx.last_findings)
            else:
                ctx.log(
                    "WARNING",
                    WorkerEventName.FIX_PROMPT_FAILED,
                    cycle=ctx.cycle,
                    error=(base_result.stderr or base_result.stdout or "").strip()[:200],
                )

        ratchet_context = getattr(ctx, "review_ratchet_context", None)
        if ratchet_context is not None:
            from workbay_orchestrator_mcp.orchestration.review_ratchet import render_brief

            base_command = [
                resolve_lane_python(config.orchestrator_root),
                str(SCRIPT_DIR / "lane_prompt.py"),
                "--orchestrator-root",
                str(config.orchestrator_root),
                "--task-ref",
                config.task_ref,
                "--lane-id",
                config.lane_id,
                "--worktree-path",
                str(config.worktree_path),
            ]
            base_result = subprocess.run(
                base_command,
                capture_output=True,
                text=True,
                check=False,
                env=pythonpath_env(config.orchestrator_root, task_ref=config.task_ref, lane_id=config.lane_id),
            )
            if base_result.returncode:
                raise RuntimeError("review_ratchet_brief_unavailable")
            prompt_override = (prompt_override or base_result.stdout) + render_brief(ratchet_context)

        # Grok-family CLI workers (grok-cli, grok-remote) share cycle-bounds + bin
        # kwargs. Capability gate (not a name literal) so derived bounds reach
        # RemoteExecAdapter's internal GrokCliAdapter, not only the local CLI path
        # (0144 S5a / [RES-02] apply the timeout that was accepted).
        # Routing note: supports_token_budget_cycle_bounds implies the grok CTOR
        # kwargs (grok_bin/grok_args/max_turns/timeout). A backend bounded by wall
        # clock alone declares supports_adapter_timeout_bounds instead and takes the
        # branch below, which passes `timeout` and nothing else — so it is never
        # handed grok kwargs it cannot accept.
        adapter_kwargs: dict[str, Any] = {}
        if ctx.backend == "codex-cli":
            adapter_kwargs = {"codex_bin": config.codex_bin, "codex_args": config.codex_args}
            execute_cap = _backend_execute_path_max_turns(config)
            if execute_cap is not None:
                adapter_kwargs["max_turns"] = execute_cap
        elif backend_supports_token_budget_cycle_bounds(ctx.backend):
            adapter_kwargs = {"grok_bin": config.grok_bin, "grok_args": config.grok_args}
            if config.grok_max_turns is not None:
                adapter_kwargs["max_turns"] = config.grok_max_turns
            if config.grok_timeout is not None:
                adapter_kwargs["timeout"] = config.grok_timeout
        elif backend_supports_adapter_timeout_bounds(ctx.backend):
            # Wall-clock-only family: the derived bound and NOTHING else. This is the
            # PRIMARY wall-clock-only dispatch path (offload_pass -> WorkerConfig -> worker
            # daemon); without this branch _resolve_grok_cycle_bounds derives the
            # timeout and the get_adapter call below silently drops it.
            if config.adapter_timeout is not None:
                adapter_kwargs = {"timeout": config.adapter_timeout}

        def _prepare_adapter() -> tuple[Any, str | None, list[str]]:
            # Keep the preflight inside the same failure boundary as execution so
            # every execute failure has one durable named-cause writer.  It must
            # remain before get_adapter: a disk refusal performs no adapter work.
            check_disk_headroom(config.worktree_path, cost_class=cost_class_for_backend(ctx.backend))
            adapter = get_adapter(ctx.backend, **adapter_kwargs)
            cycle_reasoning_effort, effort_reasons = adapter.resolve_reasoning_effort(
                orchestrator_root=config.orchestrator_root,
                task_ref=config.task_ref,
                lane_id=config.lane_id,
                requested=ctx.reasoning_effort,
                cycle=ctx.cycle,
                prompt_override=prompt_override,
                previous_run_exhausted=ctx.previous_run_exhausted,
            )
            return adapter, cycle_reasoning_effort, effort_reasons

        def _worker_progress(event: str, **kw: Any) -> None:
            if event == "remote_lease_acquired":
                lease = {
                    "active": True,
                    "lane_key": str(kw.get("lane_key") or ""),
                    "nonce": str(kw.get("nonce") or ""),
                    "host": str(kw.get("host") or ""),
                    "sandbox_root": str(kw.get("sandbox_root") or resolve_remote_agent_root()),
                }
                ctx.remote_lease = lease
                try:
                    _write_worker_status(
                        ctx.state_dir,
                        config.lane_id,
                        task_ref=config.task_ref,
                        session=config.session,
                        state="executing",
                        summary=f"Worker execution cycle {ctx.cycle + 1} is running.",
                        cycle=ctx.cycle,
                        remote_lease=lease,
                    )
                except OSError as exc:
                    # The remote adapter still owns the transport. Keep the
                    # turn running, but make the missing force-stop carrier
                    # explicit in the worker log.
                    ctx.log("WARNING", "remote_lease_status_write_failed", error=str(exc), cycle=ctx.cycle)
                return
            if event == WorkerEventName.EXEC_COMPLETE and isinstance(ctx.remote_lease, dict):
                completed_lease = dict(ctx.remote_lease)
                completed_lease["active"] = False
                ctx.remote_lease = completed_lease
                try:
                    _write_worker_status(
                        ctx.state_dir,
                        config.lane_id,
                        task_ref=config.task_ref,
                        session=config.session,
                        state="executing",
                        summary=f"Worker execution cycle {ctx.cycle + 1} is running.",
                        cycle=ctx.cycle,
                        remote_lease=completed_lease,
                    )
                except OSError as exc:
                    ctx.log("WARNING", "remote_lease_status_write_failed", error=str(exc), cycle=ctx.cycle)
            if event == WorkerEventName.EXEC_SPAWNED:
                ctx.current_process_ran = True
            if event == WorkerEventName.SUBAGENT_TURN_COMPLETE:
                phase = str(kw.get("phase") or "execution")
                phase_state = "reviewing" if phase == "review" else "executing"
                progress_entry = _record_observability(
                    orchestrator_root=config.orchestrator_root,
                    task_ref=config.task_ref,
                    lane_id=config.lane_id,
                    session=config.session,
                    cycle=ctx.cycle,
                    phase=phase,
                    backend=str(kw.get("backend") or ctx.backend),
                    model=ctx.model,
                    obs_ctx=ObservabilityContext(
                        requested_reasoning_effort=ctx.execution_requested_effort,
                        effective_reasoning_effort=ctx.execution_effective_effort,
                        telemetry=kw,
                        state=phase_state,
                        summary=f"Worker {phase} telemetry captured for cycle {ctx.cycle + 1}.",
                        result_path=ctx.final_result_path,
                    ),
                    run_ctx=ctx,
                )
                # REV-S2-01: remember that observed token usage was already
                # persisted for this exec so the post-exec result-telemetry path
                # does not record the same usage a second time.
                if (progress_entry.get("token_usage_totals") or {}).get("total_tokens"):
                    ctx.event_turn_usage_seen = True
                exceeded = _check_token_burn(
                    state_dir=ctx.state_dir,
                    lane_id=config.lane_id,
                    run_id=ctx.run_id,
                    threshold=ctx.token_burn_threshold,
                    log_dir=ctx.log_dir,
                )
                if exceeded:
                    _write_worker_status(
                        ctx.state_dir,
                        config.lane_id,
                        task_ref=config.task_ref,
                        session=config.session,
                        state=phase_state,
                        summary=(
                            f"Token burn threshold ({ctx.token_burn_threshold:,} tokens) exceeded;"
                            " manual attention may be required."
                        ),
                        result_path=ctx.final_result_path,
                        cycle=ctx.cycle,
                        attention_required=True,
                    )
            else:
                ctx.log("INFO", event, cycle=ctx.cycle, **kw)

        _exec_start = time.monotonic()
        ctx.degenerate_retries = 0
        trial_dispatch_id = None
        trial_start_head = None
        result: dict[str, Any] = {}
        failure_class = None
        while True:
            ctx.current_process_ran = False
            ctx.event_turn_usage_seen = False
            ctx.last_exec_duration_seconds = None
            try:
                adapter, cycle_reasoning_effort, effort_reasons = _prepare_adapter()
                ctx.log(
                    "INFO",
                    WorkerEventName.REASONING_EFFORT_SELECTED,
                    cycle=ctx.cycle,
                    requested_reasoning_effort=ctx.reasoning_effort,
                    effective_reasoning_effort=cycle_reasoning_effort or "inherit",
                    reasons="; ".join(effort_reasons),
                )
                ctx.cycle_reasoning_effort = cycle_reasoning_effort
                ctx.execution_requested_effort = str(ctx.reasoning_effort or "inherit")
                ctx.execution_effective_effort = cycle_reasoning_effort or "inherit"
                ctx.log("INFO", WorkerEventName.EXEC_START, cycle=ctx.cycle, worktree_path=str(config.worktree_path))
                trial_dispatch_id = _breaker_dispatch_id(ctx) if trial_admitted else None
                trial_start_head = _breaker_trial_head(ctx) if trial_dispatch_id else None
                ctx.final_result_path = run_lane_exec(
                    orchestrator_root=config.orchestrator_root,
                    task_ref=config.task_ref,
                    lane_id=config.lane_id,
                    session=config.session,
                    worktree_path=config.worktree_path,
                    backend=ctx.backend,
                    session_mode=config.session_mode,
                    reasoning_effort=ctx.cycle_reasoning_effort,
                    speed=ctx.speed,
                    model=ctx.model,
                    tier=ctx.tier,
                    # Managed passes retain the resolved caller through this
                    # seam. Supplying a row here would suppress that caller in
                    # lane_exec and reintroduce stale provider-only fields.
                    # Daemon sessions pass only the actual row coordinates;
                    # context/profile values must not impersonate database cells.
                    routing_row=None if config.resolved_routing is not None else dict(routing_snapshot),
                    codex_bin=config.codex_bin,
                    codex_args=config.codex_args,
                    grok_bin=config.grok_bin,
                    grok_args=config.grok_args,
                    # Thread derived cycle bounds into the execute-path adapter (0144 S5a):
                    # resolve_reasoning_effort above uses them, but the real turn runs via
                    # run_lane_exec → get_adapter and must not fall back to GrokCliAdapter
                    # ctor defaults (GROK_TIMEOUT_CAP / GROK_MAX_TURNS_CAP from
                    # grok_lane_config — the named symbols are authoritative).
                    grok_max_turns=config.grok_max_turns,
                    # The grok-family cycle clock remains distinct from the wall-clock-
                    # only family's agent bound so TEST_CMD cannot inherit the latter.
                    grok_timeout=config.grok_timeout,
                    adapter_timeout=config.adapter_timeout,
                    # Off-box self-verify (item 26): an off-box backend runs this TEST_CMD
                    # on the VM and reports the result on BackendResult.off_box_self_verify,
                    # which _self_verify_phase then consumes instead of re-running locally.
                    test_cmd=config.test_cmd,
                    prompt_override=prompt_override,
                    progress_callback=_worker_progress,
                    dry_run=config.dry_run,
                    # implementation note S1.3: forward pass-stamped per-cycle decision_ts so the
                    # adapter can open pre_spawn. None is fail-open (optional keyword).
                    decision_ts=ctx.decision_ts,
                    # Capability evidence is explicit worker-generation state. Passing
                    # the key even when its value is None makes remote execution refuse
                    # before model spawn instead of silently falling back to ambient env.
                    capability_receipt_id=config.capability_receipt_id,
                    capability_config_digest=config.capability_config_digest,
                    pass_id=config.pass_id,
                    dispatch_id=config.dispatch_id,
                    **(
                        {"remote_phase_budget": config.remote_phase_budget}
                        if config.remote_phase_budget is not None
                        else {}
                    ),
                    # The pass engine's submit-only opt-in, the only producer:
                    # the adapter never infers it from orchestrator_root or
                    # the job identity, which review and ACE also send.
                    **({"detached_pass_begin": True} if detached_pass_begin else {}),
                )
                if ctx.row_read_note and ctx.final_result_path.exists():
                    _append_result_warning(ctx.final_result_path, ctx.row_read_note)
            except Exception as exc:
                from lane_routing import RoutingDisagreement  # noqa: PLC0415

                err_text = str(exc)
                refusal_outcome = getattr(exc, "outcome", None)
                degenerate_reason = getattr(exc, "degenerate_reason", None)
                routing_refusal = isinstance(exc, RoutingDisagreement)
                classify_payload: dict[str, object] = {
                    "ok": False,
                    "error": err_text,
                    "outcome": refusal_outcome,
                }
                if isinstance(degenerate_reason, str) and degenerate_reason.strip():
                    classify_payload["degenerate_reason"] = degenerate_reason
                classify_payload = _operator_stop_classify_payload(classify_payload)
                if ctx.lane_kind == "review":
                    classify_payload = _review_lane_breaker_payload(classify_payload)
                failure_class = "routing" if routing_refusal else dispatch_breaker.classify_failure(classify_payload)
                if (
                    failure_class is None
                    and refusal_outcome is None
                    and isinstance(exc, (TimeoutError, subprocess.TimeoutExpired))
                ):
                    failure_class = "transport"
                # A routing refusal happens before backend contact. It is observable on
                # the worker status but must never train/open a backend breaker.
                if failure_class is not None and not routing_refusal:
                    if _record_breaker_failure(failure_class, model=ctx.model):
                        if failure_class != "neutral":
                            ctx.dispatch_breaker_failure_class = failure_class
                elif routing_refusal:
                    ctx.dispatch_breaker_failure_class = "routing"
                if ctx.lane_kind == "review" and refusal_outcome == "degenerate_no_attempt":
                    ctx.log(
                        "INFO",
                        "degenerate_retry_skipped",
                        cycle=ctx.cycle,
                        lane_kind=ctx.lane_kind,
                        reason="review_lane_no_attempt_evidence_expected",
                    )
                if (
                    not routing_refusal
                    and refusal_outcome == "degenerate_no_attempt"
                    and ctx.lane_kind != "review"
                    and ctx.degenerate_retries < _DEGENERATE_NO_ATTEMPT_RETRY_BUDGET
                ):
                    if _begin_degenerate_retry(ctx, config) == "retry":
                        continue
                    final_result_path = _require_result_path(ctx.final_result_path)
                    result = _load_result(final_result_path)
                    _capture_final_result(ctx, final_result_path)
                    classify_payload = _operator_stop_classify_payload(result)
                    failure_class = dispatch_breaker.classify_failure(classify_payload)
                    break
                if _is_max_turns_failure_message(err_text):
                    ctx.execute_stop_reason = "max_turns"
                # implementation note S3 [OBS-08]: keep the named cause for the pass payload
                # (generic "execute phase failed" must not erase materialize_* hints).
                ctx.execute_error = err_text
                ctx.last_exec_duration_seconds = round(time.monotonic() - _exec_start, 2)
                disk_refusal = isinstance(exc, OffloadPreflightError) and refusal_outcome == "disk_headroom_refused"
                ctx.log(
                    "WARNING" if disk_refusal or routing_refusal else "ERROR",
                    WorkerEventName.EXEC_FAILED,
                    error=err_text,
                    cycle=ctx.cycle,
                    failure_class=failure_class,
                )
                _write_worker_status(
                    ctx.state_dir,
                    config.lane_id,
                    task_ref=config.task_ref,
                    session=config.session,
                    state="routing_refused"
                    if routing_refusal
                    else ("admission_refused" if disk_refusal else "execution_failed"),
                    summary=(
                        err_text if disk_refusal or routing_refusal else f"Worker execution failed: {err_text[:200]}"
                    ),
                    failure_stage="routing" if routing_refusal else ("preflight" if disk_refusal else "execute"),
                    cycle=None if disk_refusal else ctx.cycle,
                    attention_required=not (disk_refusal or routing_refusal),
                    degenerate_retries=ctx.degenerate_retries,
                )
                _maybe_record_lane_jail_denial(
                    orchestrator_root=config.orchestrator_root,
                    task_ref=config.task_ref,
                    lane_id=config.lane_id,
                    error_text=err_text,
                    jailed_run=bool(getattr(exc, "jailed", False)),
                )
                _record_terminal_outcome(
                    orchestrator_root=config.orchestrator_root,
                    task_ref=config.task_ref,
                    lane_id=config.lane_id,
                    session=config.session,
                    summary=(
                        err_text if disk_refusal or routing_refusal else f"Worker execution failed: {err_text[:200]}"
                    ),
                    outcome="routing_refused"
                    if routing_refusal
                    else ("admission_refused" if disk_refusal else "error"),
                )
                return False

            exec_seconds = round(time.monotonic() - _exec_start, 2)
            ctx.last_exec_duration_seconds = exec_seconds
            ctx.log(
                "INFO",
                WorkerEventName.EXEC_COMPLETE,
                result_path=str(ctx.final_result_path),
                cycle=ctx.cycle,
                exec_seconds=exec_seconds,
            )

            # Emit artifact_indexed event when lane_exec compressed a large details field
            final_result_path = _require_result_path(ctx.final_result_path)
            result = _load_result(final_result_path)
            _capture_final_result(ctx, final_result_path)
            if not ctx.current_process_ran and ctx.cycle == 0 and not ctx.cumulative_tokens:
                from workbay_orchestrator_mcp.orchestration.review_cycle_dispatch import _record_adapter_refusal

                try:
                    _record_adapter_refusal(
                        Path(config.worktree_path),
                        final_result_path,
                        dict(
                            task_ref=config.task_ref,
                            lane_id=config.lane_id,
                            pass_id=config.pass_id,
                            worktree_path=str(Path(config.worktree_path).resolve()),
                        ),
                    )
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    ctx.adapter_refusal_evidence_error = str(exc) or type(exc).__name__
                    ctx.log("WARNING", "adapter_refusal_evidence_unavailable", error=ctx.adapter_refusal_evidence_error)
            max_turns = _backend_execute_path_max_turns(config) or 2**31 - 1
            if ctx.lane_kind == "review":
                classify_payload = _operator_stop_classify_payload(result)
                review_payload = _review_lane_breaker_payload(classify_payload)
                supplied_marker_ignored = review_payload != classify_payload
                classify_payload = review_payload
                ctx.log(
                    "INFO",
                    "degenerate_retry_skipped",
                    cycle=ctx.cycle,
                    lane_kind=ctx.lane_kind,
                    reason="review_lane_no_attempt_evidence_expected",
                    supplied_marker_ignored=supplied_marker_ignored,
                )
            else:
                classify_payload = _operator_stop_classify_payload(
                    _degenerate_no_attempt_classify_payload(result, max_turns=max_turns)
                )
            failure_class = dispatch_breaker.classify_failure(classify_payload)
            if (
                classify_payload.get("outcome") == "degenerate_no_attempt"
                and ctx.lane_kind != "review"
                and ctx.degenerate_retries < _DEGENERATE_NO_ATTEMPT_RETRY_BUDGET
            ):
                if failure_class is not None:
                    breaker_updated = _record_breaker_failure(failure_class, model=ctx.model)
                    if breaker_updated and failure_class != "neutral":
                        ctx.dispatch_breaker_failure_class = failure_class
                if _begin_degenerate_retry(ctx, config) == "retry":
                    continue
                final_result_path = _require_result_path(ctx.final_result_path)
                result = _load_result(final_result_path)
                _capture_final_result(ctx, final_result_path)
                classify_payload = _operator_stop_classify_payload(result)
                failure_class = dispatch_breaker.classify_failure(classify_payload)
            break

        if failure_class is None and trial_admitted and _breaker_trial_landed(ctx, trial_dispatch_id, trial_start_head):
            # Landed work proves transport independently of the self-verify verdict.
            _record_breaker_success()
        elif failure_class is not None:
            breaker_updated = _record_breaker_failure(failure_class, model=ctx.model)
            if breaker_updated and failure_class != "neutral":
                ctx.dispatch_breaker_failure_class = failure_class
            if failure_class == "configuration":
                return False
        elif failure_class is None and trial_admitted and _breaker_trial_has_model_result(result):
            # These adapter stamps prove a model result returned even if lane
            # verification failed. Breaker health tracks transport, not lane correctness.
            _record_breaker_success()
        elif result.get("ok") is True:
            # A completed agent result is a successful transport even when its
            # handoff asks for guidance. Unknown non-zero exits remain unclassified.
            _record_breaker_success()
        elif result.get("returncode") not in (None, 0):
            breaker_row = dispatch_breaker.breaker_state(config.orchestrator_root, ctx.backend)
            if breaker_row["state"] == "half_open" and breaker_row["trial_in_progress"] is True:
                if _record_breaker_failure("transport"):
                    ctx.dispatch_breaker_failure_class = "transport"
        # implementation note S3 / exit-8: salvage channel for remote exit-3/exit-8 with work.
        # Marker PAIR required (resumable_work is True AND truthy resumable_reason).
        # Propagate the real resumable_reason into execute_stop_reason so exit-8's
        # wall_clock_expiry stays distinct from exit-3's agent_exit_with_work
        # (offload_pass classifies them differently for salvage-commit).
        # Returns False so the offload checkpoint arm can run — NOT the
        # _review_phase admission_deferred path (opposite shape).
        # E8FIX-A-02 / E8R2: allowlist the reason before it becomes a control-flow
        # key. Host-local or unknown remote reasons fail closed to
        # UNKNOWN_REMOTE_STOP (checkpoint-eligible, never salvage-eligible) and
        # return False so the checkpoint arm can still run; the rejection is
        # written to the operator-durable worker JSONL via ctx.log (OBS-08).
        raw = result.get("raw_payload") if isinstance(result.get("raw_payload"), dict) else {}
        if raw.get("resumable_work") is True and raw.get("resumable_reason"):
            stop_reason = str(raw["resumable_reason"])
            if stop_reason not in _ALLOWED_EXECUTE_STOP_REASONS and stop_reason not in _PASS_LOCAL_EXEC_STOP_REASONS:
                allowlist_sorted = sorted(_ALLOWED_EXECUTE_STOP_REASONS)
                logger.warning(
                    "rejecting unknown resumable_reason %r (not in allowlist %s); substituting host sentinel %r",
                    stop_reason,
                    allowlist_sorted,
                    UNKNOWN_REMOTE_STOP,
                )
                ctx.execute_stop_reason = UNKNOWN_REMOTE_STOP
                ctx.log(
                    "WARNING",
                    WorkerEventName.EXEC_COMPLETE,
                    result_path=str(ctx.final_result_path),
                    cycle=ctx.cycle,
                    rejected_resumable_reason=stop_reason,
                    remote_allowlist=allowlist_sorted,
                    execute_stop_reason=UNKNOWN_REMOTE_STOP,
                )
                return False
            ctx.execute_stop_reason = stop_reason
            ctx.log(
                "INFO",
                WorkerEventName.EXEC_COMPLETE,
                result_path=str(ctx.final_result_path),
                cycle=ctx.cycle,
                execute_stop_reason=stop_reason,
                resumable_reason=stop_reason,
            )
            return False
        _details_ref = result.get("details_artifact_ref")
        if _details_ref is not None:
            # NB: ctx.log -> _loop_log -> _log(config.lane_id, ...) already stamps the
            # lane on every record, so DO NOT pass lane_id= here (it double-binds the
            # _log positional -> TypeError that crashes the whole pass when a large
            # review `details` is compressed to an artifact). task_ref is a plain extra.
            ctx.log(
                "INFO",
                WorkerEventName.ARTIFACT_INDEXED,
                cycle=ctx.cycle,
                details_artifact_ref=_details_ref,
                task_ref=config.task_ref,
            )

        # S2-REV-01 / implementation note S2: grok adapters leave context-delta on
        # raw_payload.grok_session_tokens and do not fire SUBAGENT_TURN_COMPLETE.
        # Promote post-exec result tokens into observability so the handoff gate
        # can persist a turn_metrics row (best-effort; never blocks execute).
        _maybe_record_result_token_telemetry(
            config=config,
            ctx=ctx,
            result=result,
        )

        # Emit context_pressure event when the prompt was under elevated or high pressure
        _ctx_util = result.get("context_utilization")
        if isinstance(_ctx_util, dict):
            _pressure = str(_ctx_util.get("pressure") or "normal")
            if _pressure in ("elevated", "high"):
                ctx.log(
                    "WARNING",
                    WorkerEventName.CONTEXT_PRESSURE,
                    cycle=ctx.cycle,
                    pressure=_pressure,
                    utilization_ratio=_ctx_util.get("utilization_ratio"),
                    domain_signal_ratio=_ctx_util.get("domain_signal_ratio"),
                    prompt_tokens_approx=_ctx_util.get("prompt_tokens_approx"),
                )
                _write_worker_status(
                    ctx.state_dir,
                    config.lane_id,
                    task_ref=config.task_ref,
                    session=config.session,
                    state="executing",
                    summary=f"Context pressure is {_pressure}; utilization={_ctx_util.get('utilization_ratio')}.",
                    cycle=ctx.cycle,
                    context_utilization=_ctx_util,
                )
            _record_observability(
                orchestrator_root=config.orchestrator_root,
                task_ref=config.task_ref,
                lane_id=config.lane_id,
                session=config.session,
                cycle=ctx.cycle,
                phase="context_freshness",
                backend=ctx.backend,
                model=ctx.model,
                obs_ctx=ObservabilityContext(
                    requested_reasoning_effort=ctx.execution_requested_effort,
                    effective_reasoning_effort=ctx.execution_effective_effort,
                    telemetry={},
                    state="executing",
                    summary=f"Context-freshness metrics recorded for cycle {ctx.cycle + 1}.",
                    result_path=ctx.final_result_path,
                    context_utilization=_ctx_util,
                ),
                run_ctx=ctx,
            )

        return True
    finally:
        if trial_admitted:
            try:
                dispatch_breaker.finish_trial(config.orchestrator_root, trial_admission, trial_outcome)
            except LockDeadlineExceeded as exc:
                _log_lock_deadline(exc, "dispatch_breaker.finish_trial")



def _envelope_duration_seconds(token_usage: Any) -> float | None:
    """``duration_ms`` from a CLI usage envelope as seconds, or None (never negative)."""
    if not isinstance(token_usage, dict):
        return None
    millis = token_usage.get("duration_ms")
    if isinstance(millis, bool) or not isinstance(millis, (int, float)) or not 0 <= millis < 7 * 24 * 3600 * 1000:
        return None
    return round(float(millis) / 1000.0, 3)


def record_phase_token_usage(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    cycle: int,
    phase: str,
    backend: str,
    model: str | None,
    token_usage: dict[str, Any],
    duration_seconds: float | None = None,
    requested_reasoning_effort: str | None = None,
    effective_reasoning_effort: str | None = None,
    response_model: str | None = None,
) -> bool:
    """Record one observed ``turn_metrics`` row for a turn outside the execute promoter.

    The review pass (``phase='review'``, T2) and a detached job refused before
    install (T4) have no ``WorkerRunContext`` exec to promote, so they reach the
    same writer (``_record_token_usage_to_handoff``) through the same entry
    shape. A ``remote_job_id`` on ``token_usage`` keeps the writer's per-job
    dedupe. Returns whether an observed total was handed to the writer; the
    writer itself never raises.
    """
    if not isinstance(token_usage, dict):
        return False
    total = token_usage.get("total") if isinstance(token_usage.get("total"), dict) else {}
    last = token_usage.get("last") if isinstance(token_usage.get("last"), dict) else {}
    if not (total.get("total_tokens") if total else last.get("total_tokens")):
        return False
    telemetry: dict[str, Any] = {"token_usage": token_usage}
    if response_model:
        telemetry["response_model"] = response_model
    session_id = token_usage.get("session_id")
    if isinstance(session_id, str) and session_id.strip():
        telemetry["session_id"] = session_id.strip()
    entry = _observability_entry(
        task_ref=task_ref,
        lane_id=lane_id,
        cycle=cycle,
        phase=phase,
        backend=backend,
        model=model,
        requested_reasoning_effort=requested_reasoning_effort or "",
        effective_reasoning_effort=effective_reasoning_effort or "",
        telemetry=telemetry,
    )
    if duration_seconds is None:
        duration_seconds = _envelope_duration_seconds(token_usage)
    _record_token_usage_to_handoff(
        orchestrator_root=orchestrator_root,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        cycle=cycle,
        phase=phase,
        backend=backend,
        model=model,
        entry=entry,
        duration_seconds=duration_seconds,
    )
    return True


def _maybe_record_result_token_telemetry(
    *,
    config: "WorkerConfig",
    ctx: "WorkerRunContext",
    result: dict[str, Any],
    duration_seconds: float | None = None,
) -> None:
    """Promote backend result token telemetry into handoff when present.

    Grok puts session-token reader output on ``raw_payload.grok_session_tokens``
    without firing ``SUBAGENT_TURN_COMPLETE``; telemetry-capable backends
    (codex-cli/claude-code/local_model) already record mid-turn via that event
    AND attach the same token_usage to the result, so this post-exec path only
    records observed usage when no SUBAGENT_TURN_COMPLETE usage was seen for
    this exec (``ctx.event_turn_usage_seen``) — never a second identical row
    (REV-S2-01/REV-HARM-01). No-ops when nothing usable is present (including
    unavailable grok deltas).

    Execution-phase only (REV-S2-03): the review pass (``run_review``) does not
    surface adapter token telemetry on its output, so there is no review-side
    result to promote here; grok review-pass tokens remain unrecorded until
    review_runner exposes them. The former dead ``phase='reviewing'`` branch
    was removed. Review turns now record ``phase='review'`` through
    ``record_phase_token_usage`` (T2).

    ``duration_seconds`` is the measured wall-clock of the exec this result
    came from. The attached path sets ``ctx.last_exec_duration_seconds`` around
    the adapter call; a detached collection never runs that call, so it passes
    the VM-derived interval here (T3). With neither, the CLI usage envelope's
    ``duration_ms`` is the last honest source; otherwise the row stays NULL.
    """
    raw = result.get("raw_payload") if isinstance(result.get("raw_payload"), dict) else {}
    session_tokens = raw.get("grok_session_tokens") if isinstance(raw, dict) else None
    token_usage = result.get("token_usage") if isinstance(result.get("token_usage"), dict) else None
    # If the event path already persisted observed usage for this exec, the
    # result's token_usage is the same telemetry — never record it again.
    event_already_recorded = bool(ctx.event_turn_usage_seen)
    has_observed = False
    if isinstance(token_usage, dict) and not event_already_recorded:
        total = token_usage.get("total") if isinstance(token_usage.get("total"), dict) else {}
        last = token_usage.get("last") if isinstance(token_usage.get("last"), dict) else {}
        observed_total = total.get("total_tokens") if total else last.get("total_tokens")
        has_observed = bool(observed_total)
    # The context-delta approximation is only worth recording when no observed
    # usage was already persisted for this exec — if grok ever gains event
    # telemetry, the approximation would otherwise double-advance cumulative
    # spend (REV2-A-03, latent).
    has_grok_delta = (
        not event_already_recorded
        and isinstance(session_tokens, dict)
        and session_tokens.get("available") is True
        and session_tokens.get("turn_delta") is not None
    )
    if not has_observed and not has_grok_delta:
        return
    if duration_seconds is not None:
        ctx.last_exec_duration_seconds = duration_seconds
    elif ctx.last_exec_duration_seconds is None:
        ctx.last_exec_duration_seconds = _envelope_duration_seconds(token_usage)
    telemetry: dict[str, Any] = {}
    if token_usage is not None and not event_already_recorded:
        telemetry["token_usage"] = token_usage
    if isinstance(session_tokens, dict):
        telemetry["grok_session_tokens"] = session_tokens
    # A detached result carries its ledger job identity. A retried completion
    # re-installs it into a fresh context whose in-memory flag cannot tell a
    # recovery from a new execution, so the writer keys on this identity instead.
    job_id = raw.get("job_id") if raw.get("remote_exec_mode") == "detached" else None
    if isinstance(job_id, str) and job_id.strip():
        remote_job = {"remote_job_id": job_id.strip(), "remote_job_attempt": raw.get("attempt")}
        for key in ("token_usage", "grok_session_tokens"):
            if isinstance(telemetry.get(key), dict):
                telemetry[key] = {**telemetry[key], **remote_job}
    # implementation note S2: carry session id + deterministic estimates into the handoff
    # metric writer (raw_usage_json / output_tokens / prompt_* fields).
    session_id = None
    if isinstance(raw, dict):
        for key in ("session_id", "sessionId"):
            cand = raw.get(key)
            if isinstance(cand, str) and cand.strip():
                session_id = cand.strip()
                break
        token_estimates = raw.get("token_estimates")
        if isinstance(token_estimates, dict):
            telemetry["token_estimates"] = token_estimates
    if session_id:
        telemetry["session_id"] = session_id
    response_model = result.get("response_model") or result.get("model")
    if response_model is not None:
        telemetry["response_model"] = response_model
    if result.get("reasoning_effort") is not None:
        telemetry["reasoning_effort"] = result.get("reasoning_effort")
    try:
        _record_observability(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            cycle=ctx.cycle,
            phase="execution",
            backend=ctx.backend,
            model=ctx.model,
            obs_ctx=ObservabilityContext(
                requested_reasoning_effort=ctx.execution_requested_effort,
                effective_reasoning_effort=ctx.execution_effective_effort,
                telemetry=telemetry,
                state="executing",
                summary=f"Worker execution token telemetry captured for cycle {ctx.cycle + 1}.",
                result_path=ctx.final_result_path,
            ),
            run_ctx=ctx,
        )
    except Exception as exc:  # noqa: BLE001 - best-effort; never fail execute
        logger.warning(
            "result token telemetry recording skipped for %s/%s: %s",
            config.task_ref,
            config.lane_id,
            exc,
        )


def _read_manifest_lane_self_review(
    task_ref: str,
    lane_id: str,
    *,
    repo: Path,
    orchestrator_root: Path | str | None = None,
) -> bool:
    """Read the self-review policy; only an explicit boolean false opts out.

    Missing evidence preserves self-review. Present malformed evidence raises
    rather than falling through to a later candidate or disabling review.
    """
    from lane_postmerge import (  # noqa: PLC0415
        ManifestResolutionError,
        _manifest_path_is_present_regular,
        _task_manifest_candidates,
    )

    for path in _task_manifest_candidates(task_ref, repo=repo, orchestrator_root=orchestrator_root):
        if not _manifest_path_is_present_regular(path):
            continue
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeError) as exc:
            raise ManifestResolutionError(f"task manifest {path} could not be resolved: {exc}") from exc
        if not isinstance(raw, Mapping):
            raise ManifestResolutionError(f"task manifest {path} is not a mapping: {type(raw).__name__}")
        if "lanes" not in raw:
            continue
        lanes = raw["lanes"]
        if not isinstance(lanes, Mapping):
            raise ManifestResolutionError(
                f"task manifest {path} field lanes has invalid type {type(lanes).__name__} (expected mapping)"
            )
        if lane_id not in lanes:
            continue
        spec = lanes[lane_id]
        if not isinstance(spec, Mapping):
            raise ManifestResolutionError(
                f"task manifest {path} lane {lane_id} has invalid type {type(spec).__name__} (expected mapping)"
            )
        if "self_review" not in spec:
            return True
        value = spec["self_review"]
        if not isinstance(value, bool):
            raise ManifestResolutionError(f"lane '{lane_id}' self_review must be a boolean: {path}")
        return value
    return True


def _review_phase(ctx: WorkerRunContext) -> "dict[str, Any]":
    """Run the self-review pass.  Returns the review_output dict, or raises on failure.

    Also handles the needs_guidance early-exit path: if the execution result
    already signals ``needs_guidance`` or a scope violation, this function
    performs the handoff and raises ``StopIteration`` so the caller breaks
    the review cycle cleanly.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = ctx.config
    from review_runner import _is_exhausted_empty_salvage, run_review  # noqa: PLC0415

    final_result_path = _require_result_path(ctx.final_result_path)
    result = _load_result(final_result_path)
    ctx.implementation_result = None

    # S3b-2: retryable VM memory-pressure defer (remote_agent.sh exit 75).
    # MUST run before the needs_guidance check: handoff_action stays
    # needs_guidance as a fail-safe, but the raw_payload marker means this is
    # NOT blocked work for a human — signal admission_deferred so the orchestrator
    # can recover via a fresh re-dispatch (admission is re-checked).
    raw_admission_payload = result.get("raw_payload") if isinstance(result.get("raw_payload"), dict) else {}
    if raw_admission_payload.get("admission_deferred"):
        # Retryable VM memory-pressure defer (remote_agent.sh exit 75): NOT a
        # blocked result. Signal the recoverable admission_deferred outcome so the
        # orchestrator can recover via a fresh re-dispatch when the VM regains
        # headroom (admission is re-checked) — do NOT submit a needs_guidance
        # handoff (there is no blocked work to hand back).
        reason = str(raw_admission_payload.get("defer_reason") or "vm_memory_pressure")
        expiry_epoch = _as_optional_nonneg_int(raw_admission_payload.get("lease_expiry_epoch"))
        ctx.note_admission_defer(reason, expiry_epoch)
        ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason=f"admission_deferred: {reason}")
        raise StopIteration("admission_deferred")

    # internal: terminal wall-clock expiry with no salvageable patch.
    # MUST run before the needs_guidance check, exactly like the
    # admission_deferred escape above. RemoteExecAdapter already stamps
    # redispatch_exhausted=True into raw_payload once the empty-salvage
    # re-dispatch budget is spent (_empty_salvage_redispatch_payload), but
    # nothing consumed it: a turn killed by the lane wall-clock bound fell
    # through to the generic needs_guidance arm below, submitted a
    # blocked-work handoff, and then sat dormant for ~1h holding the lane
    # lock. There is no blocked work for a human here and no patch to
    # salvage - the bound simply expired. Stop deterministically (canon
    # DIAG-07 looping hint / OBS-08 silence is not success) and leave the
    # re-dispatch decision to the orchestrator, which can raise the budget.
    # Same AGT-21 precedent as above: handoff_action stays a known value and
    # the typed signal travels as a distinct `outcome`.
    raw_payload = result.get("raw_payload")
    if _is_exhausted_empty_salvage(raw_payload):
        reason = str(raw_payload.get("redispatch_reason") or "wall_clock_expiry")
        attempts = raw_payload.get("redispatch_attempts")
        ctx.log(
            "WARNING",
            WorkerEventName.DAEMON_STOP,
            reason=(f"redispatch_exhausted: {reason} (attempts={attempts}); no salvageable patch"),
        )
        raise StopIteration("redispatch_exhausted")

    # up0824-rlo D6: RemoteExecAdapter's typed transport handoff_action is a
    # deliberately distinct value the run_offload_pass exec-probe reads
    # directly off this same result file BEFORE this phase runs (that check
    # in offload_pass.py already ran and is unaffected by the patch below).
    # The structured lane-result pipeline this phase feeds next
    # (_run_final_handoff -> lane_result.py handoff -> _build_command_plan)
    # only understands merge_ready/needs_guidance (_VALID_HANDOFF_ACTIONS /
    # lane_result._schema) and previously crashed with "Unsupported
    # handoff_action: rate_limited" on a daemon-driven lane started via
    # manage_worker. Same admission_deferred precedent above: keep
    # handoff_action a safe/known value here and carry the typed signal
    # forward via a distinct `outcome` string instead of widening the
    # handoff_action enum (canon AGT-21); raw_payload already carries
    # rate_limit_detail/rate_limit_reset from the adapter untouched.
    original_handoff_action = result.get("original_handoff_action") or result.get("handoff_action")
    if result.get("handoff_action") in {"rate_limited", "transport_failure"}:
        result["original_handoff_action"] = original_handoff_action
        result["handoff_action"] = "needs_guidance"
        _patch_result(
            final_result_path,
            {
                "original_handoff_action": original_handoff_action,
                "handoff_action": "needs_guidance",
            },
        )

    # Preserve the original lane product before run_review atomically replaces
    # final_result_path with its review carrier. The review carrier remains the
    # terminal evidence consumed by offload_pass; _handoff_phase uses this copy
    # only to build a separate report input.
    if "handoff_action" in result:
        ctx.implementation_result = dict(result)

    # Check for needs_guidance
    if result.get("handoff_action") == "needs_guidance":
        ctx.log("INFO", WorkerEventName.NEEDS_GUIDANCE, cycle=ctx.cycle)
        _write_worker_status(
            ctx.state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="handoff",
            summary="Worker is handing a blocked/needs-guidance result back to the orchestrator.",
            result_path=final_result_path,
            cycle=ctx.cycle,
            handoff_action="needs_guidance",
        )
        ctx.handoff_exit = _run_final_handoff(
            orchestrator_root=config.orchestrator_root,
            state_dir=ctx.state_dir,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            worktree_path=config.worktree_path,
            result_path=final_result_path,
            dry_run=config.dry_run,
            run_id=ctx.run_id,
            outcome=(
                "rate_limited"
                if original_handoff_action == "rate_limited"
                else "error"
                if original_handoff_action == "transport_failure"
                else "needs_guidance"
            ),
            config=config,
            run_ctx=ctx,
        )
        ctx.handoff_attempted = True
        if ctx.handoff_exit == 0:
            _capture_final_result(ctx, final_result_path)
            _cleanup_result_file(final_result_path)
            _write_worker_status(
                ctx.state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                state="waiting_for_orchestrator",
                summary="Blocked worker handoff submitted; waiting for orchestrator guidance.",
                handoff_action="needs_guidance",
                clear_result_path=True,
            )
        elif (refusal_reason := _handoff_content_refusal_reason(config, final_result_path)) is not None:
            _stop_for_content_invalid_handoff(
                ctx,
                result_path=final_result_path,
                refusal_reason=refusal_reason,
                handoff_retry_count=0,
            )
        else:
            _record_failed_handoff_status(
                state_dir=ctx.state_dir,
                lane_id=config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                worktree_path=config.worktree_path,
                summary=(
                    "The final worker handoff failed; replay the saved lane result with "
                    "manage_worker action=retry_handoff without re-running execution."
                ),
                result_path=final_result_path,
                cycle=ctx.cycle,
                handoff_action="needs_guidance",
            )
            ctx.log("ERROR", WorkerEventName.HANDOFF_FAILED, cycle=ctx.cycle, result_path=str(final_result_path))
        raise StopIteration("needs_guidance")

    # Scope violation gate
    if result.get("scope_violation"):
        scope_violations = result.get("scope_violations", [])
        ctx.log("WARNING", WorkerEventName.SCOPE_VIOLATION, cycle=ctx.cycle, violations=scope_violations)
        _record_observability(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            cycle=ctx.cycle,
            phase="scope_check",
            backend=ctx.backend,
            model=ctx.model or "unknown",
            obs_ctx=ObservabilityContext(
                requested_reasoning_effort=ctx.execution_requested_effort,
                effective_reasoning_effort=ctx.execution_effective_effort,
                telemetry={"scope_violations": scope_violations},
                state="scope_violation",
                summary=f"Scope violation: {len(scope_violations)} file(s) outside owned_paths.",
                result_path=final_result_path,
            ),
            run_ctx=ctx,
        )
        _patch_result(
            final_result_path,
            {
                "handoff_action": "needs_guidance",
                "blockers": [
                    f"Scope violation: {len(scope_violations)} file(s) modified outside owned_paths: "
                    + str(scope_violations[:5])
                ],
            },
        )
        _write_worker_status(
            ctx.state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="handoff",
            summary=(
                f"Scope violation detected ({len(scope_violations)} file(s));"
                " handing blocked result back to orchestrator."
            ),
            result_path=final_result_path,
            cycle=ctx.cycle,
            handoff_action="needs_guidance",
            attention_required=True,
        )
        ctx.handoff_exit = _run_final_handoff(
            orchestrator_root=config.orchestrator_root,
            state_dir=ctx.state_dir,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            worktree_path=config.worktree_path,
            result_path=final_result_path,
            dry_run=config.dry_run,
            run_id=ctx.run_id,
            outcome="error",
            config=config,
            run_ctx=ctx,
        )
        ctx.handoff_attempted = True
        if ctx.handoff_exit == 0:
            _capture_final_result(ctx, final_result_path)
            _cleanup_result_file(final_result_path)
            _write_worker_status(
                ctx.state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                state="waiting_for_orchestrator",
                summary="Scope-violation blocked handoff submitted; waiting for orchestrator guidance.",
                handoff_action="needs_guidance",
                clear_result_path=True,
            )
        else:
            _record_failed_handoff_status(
                state_dir=ctx.state_dir,
                lane_id=config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                worktree_path=config.worktree_path,
                summary=(
                    "Scope-violation handoff failed; replay the saved result with manage_worker action=retry_handoff."
                ),
                result_path=final_result_path,
                cycle=ctx.cycle,
                handoff_action="needs_guidance",
            )
            ctx.log("ERROR", WorkerEventName.HANDOFF_FAILED, cycle=ctx.cycle, result_path=str(final_result_path))
        raise StopIteration("scope_violation")

    self_review = _read_manifest_lane_self_review(
        config.task_ref,
        config.lane_id,
        repo=config.worktree_path,
        orchestrator_root=config.orchestrator_root,
    )
    if ctx.lane_kind == "review" or (
        self_review is False and getattr(config, "native_validation_config", None) is None
    ):
        scope_reason = "lane_kind_review" if ctx.lane_kind == "review" else "manifest_self_review_false"
        review_output = {
            "converged": True,
            "findings": [],
            "review": "skipped_self_review",
            "review_kind": "self_review_skipped",
            "scope_reason": scope_reason,
        }
        ctx.last_findings = []
        ctx.log(
            "INFO",
            WorkerEventName.REVIEW_COMPLETE,
            cycle=ctx.cycle,
            converged=True,
            finding_count=0,
            review_kind=review_output["review_kind"],
            scope_reason=scope_reason,
        )
        return review_output

    # Self-review pass
    ctx.log("INFO", WorkerEventName.REVIEW_START, cycle=ctx.cycle)
    _write_worker_status(
        ctx.state_dir,
        config.lane_id,
        task_ref=config.task_ref,
        session=config.session,
        state="reviewing",
        summary=f"Worker review cycle {ctx.cycle + 1} is checking the latest lane changes.",
        result_path=final_result_path,
        cycle=ctx.cycle,
    )
    _review_start = time.monotonic()
    try:
        review_output = run_review(
            worktree_path=config.worktree_path,
            lane_id=config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            orchestrator_root=config.orchestrator_root,
            backend=ctx.backend,
            reasoning_effort=ctx.cycle_reasoning_effort,
            speed=ctx.speed,
            model=ctx.model,
            # Same per-backend binary/args the execute phase used, so the review
            # pass does not fall back to a different grok build or crash on a
            # non-PATH binary (s6-a-002).
            codex_bin=config.codex_bin,
            codex_args=config.codex_args,
            grok_bin=config.grok_bin,
            grok_args=config.grok_args,
            grok_max_turns=config.grok_max_turns,
            # Grok-family cycle clock; the wall-clock-only agent bound stays in
            # adapter_timeout and out of the self-verify clock.
            grok_timeout=config.grok_timeout,
            adapter_timeout=config.adapter_timeout,
            record_findings=True,
            final_result_path=ctx.final_result_path,
            dry_run=config.dry_run,
            expected_preceding_pass_id=ctx.review_receipt_pass_id,
            progress_callback=lambda event, **kw: (
                ctx.log("INFO", event, cycle=ctx.cycle, **kw)
                if event != WorkerEventName.SUBAGENT_TURN_COMPLETE
                else _record_observability(
                    orchestrator_root=config.orchestrator_root,
                    task_ref=config.task_ref,
                    lane_id=config.lane_id,
                    session=config.session,
                    cycle=ctx.cycle,
                    phase=str(kw.get("phase") or "execution"),
                    backend=str(kw.get("backend") or ctx.backend),
                    model=ctx.model,
                    obs_ctx=ObservabilityContext(
                        requested_reasoning_effort=ctx.execution_requested_effort,
                        effective_reasoning_effort=ctx.execution_effective_effort,
                        telemetry=kw,
                        state="reviewing" if str(kw.get("phase") or "") == "review" else "executing",
                        summary=f"Worker {str(kw.get('phase') or 'execution')} telemetry captured for cycle {ctx.cycle + 1}.",
                        result_path=ctx.final_result_path,
                    ),
                    run_ctx=ctx,
                )
            ),
        )
    except Exception as exc:
        from review_runner import ReviewAdmissionDeferred  # noqa: PLC0415

        if isinstance(exc, ReviewAdmissionDeferred):
            # Retryable VM admission defer during the REVIEW turn (r07163433
            # HIGH-2): mirror the execute-result marker path above — signal
            # admission_deferred, never a terminal review error.
            ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason=f"admission_deferred: {exc}")
            raise StopIteration("admission_deferred") from exc
        ctx.log("ERROR", WorkerEventName.REVIEW_FAILED, error=str(exc), cycle=ctx.cycle)
        raise

    review_seconds = round(time.monotonic() - _review_start, 2)
    # An unrecorded (e.g. unparseable) round keeps the previous receipt as history.
    ctx.review_receipt_pass_id = (review_output.get("review_receipt") or {}).get("pass_id") or (
        ctx.review_receipt_pass_id
    )
    findings = review_output.get("findings", [])
    converged = review_output.get("converged", False)
    ctx.log(
        "INFO",
        WorkerEventName.REVIEW_COMPLETE,
        cycle=ctx.cycle,
        converged=converged,
        finding_count=len(findings),
        review_seconds=review_seconds,
        review_kind=review_output.get("review_kind"),
        scope_source=review_output.get("scope_source"),
        scope_reason=review_output.get("scope_reason"),
    )

    # ACE reflection is now handled by the project-local PostToolUse hook
    # (scripts/hooks/ace-detect.py) rather than embedded in the daemon.
    # See scripts/ace/ace_reflect.py for the extracted logic.

    # Compute finding diff
    if ctx.prev_finding_ids or findings:
        diff = _compute_finding_diff(ctx.prev_finding_ids, findings)
        ctx.log(
            "INFO",
            WorkerEventName.FINDING_DIFF,
            cycle=ctx.cycle,
            new_count=len(diff["new"]),
            recurring_count=len(diff["recurring"]),
            resolved_count=diff["resolved_count"],
        )

    ctx.last_findings = findings
    ctx.prev_finding_ids = {_finding_stable_id(f) for f in findings}

    return review_output


def _vm_gate_refused(command: str | None, reason: str, detail: str) -> LaneGateResult:
    return LaneGateResult(
        status="system_error",
        reason=reason,
        skipped=False,
        passed=False,
        exit_code=70,
        command=command,
        output_tail=_tail_text(f"{reason}: {detail}"),
        injected_env=[],
        style_debt=0,
        style_debt_reported=False,
        advisories=[],
    )


def _manifest_declared_test_commands(ctx: WorkerRunContext) -> list[str]:
    """Return the lane manifest's ``test_commands``.

    The host lane-check runs a non-empty manifest list in place of TEST_CMD, so
    the VM proof covers the gate only when that list is empty or exactly TEST_CMD.
    A missing, unreadable or lane-less manifest raises, as the host lane-check
    refuses it (lane-gate.mk ``unreadable_manifest``); it never reads as "declares nothing".
    """
    from workbay_orchestrator_mcp.orchestration import lane_manifest  # noqa: PLC0415

    config = ctx.config
    manifest = lane_manifest.load_manifest(config.task_ref, orchestrator_root=str(config.orchestrator_root))
    lanes = manifest.get("lanes")
    lane = lanes.get(config.lane_id) if isinstance(lanes, dict) else None
    if not isinstance(lane, dict):
        raise RuntimeError(f"lane {config.lane_id!r} is not in the manifest")
    declared = lane.get("test_commands")
    if not isinstance(declared, list) or not all(isinstance(item, str) for item in declared):
        raise RuntimeError(f"lane {config.lane_id!r} test_commands must be a list of strings")
    return [item.strip() for item in declared]


def _off_box_verified_gate(ctx: WorkerRunContext) -> LaneGateResult:
    """Post-review gate for an off-box backend, decided from the persisted VM proof.

    The offload pass persists the green exact-tip gate before review and hands
    it over on ``ctx.verified_gate_evidence``. Passing needs that evidence to be
    persisted and green, bound to the current HEAD, and for the lane TEST_CMD,
    and the lane manifest must declare no other ``test_commands``. A lane with
    no TEST_CMD persists no proof, so it reports the host lane-check's skipped
    verdict unless the manifest declares commands or its lane row could not be
    read; both fail closed. Any other state fails closed; this never starts a
    host subprocess.
    """
    command = str(ctx.config.test_cmd or "").strip()
    if not command:
        try:
            declared = _manifest_declared_test_commands(ctx)
        except (OSError, ValueError, RuntimeError) as exc:
            return _vm_gate_refused(command, "vm_gate_manifest_unusable", str(exc))
        if declared:
            # The host lane-check would run these declared commands; nothing on the VM proved them.
            return _vm_gate_refused(
                command,
                "vm_gate_command_mismatch",
                f"manifest test_commands {declared!r} with no VM-proven lane TEST_CMD",
            )
        if ctx.row_read_note:
            # The host lane-check refuses an unreadable lane store (lane-gate.mk unreadable_lane_store);
            # an unknown TEST_CMD is not a lane that declares no tests.
            return _vm_gate_refused(
                command,
                "vm_gate_lane_store_unreadable",
                f"lane row test_cmd read failed: {ctx.row_read_note.get('cause')!r}",
            )
        # Skipped never passes a code lane: _handoff_outcome_for_gate finishes only a doc-only lane.
        return LaneGateResult(
            status="skipped",
            reason=None,
            skipped=True,
            passed=False,
            exit_code=2,
            command=None,
            output_tail=_tail_text("skipped: lane declares no TEST_CMD and no manifest test_commands"),
            injected_env=[],
            style_debt=0,
            style_debt_reported=False,
            advisories=[],
        )
    evidence = ctx.verified_gate_evidence
    if not isinstance(evidence, dict):
        return _vm_gate_refused(command, "vm_gate_evidence_missing", "no persisted VM gate evidence for this cycle")
    if evidence.get("persisted") is not True or evidence.get("ok") is not True:
        return _vm_gate_refused(
            command,
            "vm_gate_evidence_refused",
            f"persisted={evidence.get('persisted')!r} ok={evidence.get('ok')!r} reason={evidence.get('reason')!r}",
        )
    tip = evidence.get("tip")
    try:
        head_result = _run_checkpoint_git(ctx.config.worktree_path, "rev-parse", "HEAD")
        head = head_result.stdout.strip() if head_result.returncode == 0 else ""
    except (OSError, RuntimeError):
        head = ""
    if not head or not isinstance(tip, str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", tip) or tip != head:
        return _vm_gate_refused(command, "vm_gate_tip_moved", f"evidence tip {tip!r} != HEAD {head or 'unreadable'!r}")
    evidence_command = str(evidence.get("command") or "").strip()
    if evidence_command != command:
        return _vm_gate_refused(
            command,
            "vm_gate_command_mismatch",
            f"evidence command {evidence_command!r} != lane TEST_CMD {command!r}",
        )
    try:
        declared = _manifest_declared_test_commands(ctx)
    except (OSError, ValueError, RuntimeError) as exc:
        return _vm_gate_refused(command, "vm_gate_manifest_unusable", str(exc))
    if declared and declared != [command]:
        # The host lane-check would run these declared commands; the VM proof covers only TEST_CMD.
        return _vm_gate_refused(
            command,
            "vm_gate_command_mismatch",
            f"manifest test_commands {declared!r} != VM-proven lane TEST_CMD {command!r}",
        )
    return LaneGateResult(
        status="passed",
        reason="vm_verified",
        skipped=False,
        passed=True,
        exit_code=0,
        command=evidence_command,
        output_tail=_tail_text(f"vm_verified: tip={tip} test_id={evidence.get('test_id')}"),
        injected_env=[],
        style_debt=0,
        style_debt_reported=False,
        advisories=[],
    )


_OFF_BOX_REMAINDER_KEYS = (
    "uncommitted_remainder_present",
    "uncommitted_remainder_read_error",
    "uncommitted_remainder_path",
    "uncommitted_remainder_bytes",
    "work_status",
)


def _persist_off_box_vm_gate(run_ctx: WorkerRunContext) -> None:
    """Persist this cycle's off-box VM proof before review, as the offload pass does.

    The off-box TEST_CMD already ran on the VM. The native writer
    (``persist_verified_lane_gate``) records that green result against the
    exact checkpoint tip and refuses, typed and writing nothing, on any
    missing, red, dirty, moved, or mismatched evidence. The result is handed
    to ``ctx.verified_gate_evidence`` for both verify callers, so the post-review
    gate never needs a host lane-check. Host and dry-run backends are untouched.
    """
    from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
        backend_runs_self_verify_off_box,
    )
    from workbay_orchestrator_mcp.orchestration.offload_pass import (  # noqa: PLC0415
        _GIT_EVIDENCE_PROBE_MAX_SECONDS,
        _GitEvidenceProbeTimeout,
        _worktree_tree_sha_with_retry,
        persist_verified_lane_gate,
    )

    config = run_ctx.config
    if config.dry_run or not config.test_cmd or not backend_runs_self_verify_off_box(run_ctx.backend):
        return
    command = str(config.test_cmd).strip()
    verification = dict(_self_verify_phase(run_ctx))
    adapter_result: dict[str, Any] = {}
    if run_ctx.final_result_path is not None and run_ctx.final_result_path.exists():
        try:
            loaded = _load_result(run_ctx.final_result_path)
        except (OSError, json.JSONDecodeError, RuntimeError):
            loaded = {}
        adapter_result = loaded if isinstance(loaded, dict) else {}
    raw_payload = adapter_result.get("raw_payload")
    payload: dict[str, Any] = raw_payload if isinstance(raw_payload, dict) else {}
    try:
        product_tree = _worktree_tree_sha_with_retry(
            config.worktree_path,
            deadline=time.monotonic() + _GIT_EVIDENCE_PROBE_MAX_SECONDS,
        )
    except _GitEvidenceProbeTimeout:
        product_tree = None
    try:
        head = _run_checkpoint_git(config.worktree_path, "rev-parse", "HEAD")
        tip = head.stdout.strip() if head.returncode == 0 else ""
    except (OSError, RuntimeError):
        tip = ""
    # The delegated flag is true for every off-box backend here, so the writer
    # always requires the adapter lineage. Missing lineage is refused, not skipped.
    verification.update(
        execution_ran=bool(run_ctx.current_process_ran),
        off_box_delegated=True,
        product_tree=product_tree,
        producer_capture=adapter_result.get("off_box_self_verify"),
        source_provenance=payload.get("source_provenance"),
        producer_remainder_evidence={key: payload[key] for key in _OFF_BOX_REMAINDER_KEYS if key in payload},
    )
    # Daemon-started sessions carry no pass id; the run id is this daemon's own identity.
    run_ctx.verified_gate_evidence = persist_verified_lane_gate(
        config.task_ref,
        config.lane_id,
        config.session,
        config.pass_id or run_ctx.run_id,
        config.worktree_path,
        tip,
        command,
        verification,
    )


def _verify_phase(ctx: WorkerRunContext, review_output: "dict[str, Any]") -> bool | LaneGateResult:
    """Run lane-local verification after review convergence or a review-loop bound.

    Returns a ``LaneGateResult`` (truthy only when the gate passed) so
    callers that still treat this as a bool stay fail-closed, while
    ``_handoff_phase`` can distinguish skipped / failed / system_error /
    timed_out. Exhaustion-streak reset is owned by the converged success
    path only — a bound-stop must not clobber ``_update_exhaustion_streak``.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
        backend_runs_self_verify_off_box,
    )

    config = ctx.config
    converged = bool(review_output.get("converged"))
    if converged:
        _reset_exhaustion_streak(ctx.state_dir, config.lane_id, ctx.run_id)
        ctx.previous_run_exhausted = False
    ctx.log("INFO", WorkerEventName.VERIFICATION_START)
    verify_summary = (
        "Worker review converged; lane-local verification is running."
        if converged
        else "Review loop reached a bound; lane-local verification is running."
    )
    _write_worker_status(
        ctx.state_dir,
        config.lane_id,
        task_ref=config.task_ref,
        session=config.session,
        state="verifying",
        summary=verify_summary,
        result_path=_require_result_path(ctx.final_result_path),
        cycle=ctx.cycle,
    )
    vm_verified: bool | None = None
    if config.dry_run:
        check: bool | LaneGateResult = LaneGateResult(
            skipped=False,
            passed=True,
            command=None,
            output_tail="",
            exit_code=0,
            injected_env=[],
            status="passed",
            reason=None,
            style_debt=0,
            style_debt_reported=False,
            advisories=[],
        )
    elif backend_runs_self_verify_off_box(ctx.backend):
        # Off-box passes never run lane-check on the host, so its lint and
        # style-debt reporting is skipped for them (accepted consequence). The
        # VM proof covers TEST_CMD only, so a manifest declaring other commands fails closed.
        check = _off_box_verified_gate(ctx)
        vm_verified = bool(check)
    else:
        check = _run_lane_check(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            worktree_path=config.worktree_path,
        )
    from workbay_orchestrator_mcp.orchestration.native_validation import finish_native

    check = finish_native(ctx, review_output, check)
    log_kw: dict[str, Any] = {"passed": bool(check) if not isinstance(check, dict) else bool(check.get("passed"))}
    if isinstance(check, dict):
        log_kw["command"] = check.get("command")
        log_kw["exit_code"] = check.get("exit_code")
        log_kw["output_tail"] = check.get("output_tail")
        log_kw["status"] = check.get("status")
        log_kw["skipped"] = check.get("skipped")
        log_kw["style_debt"] = check.get("style_debt", 0)
        log_kw["advisories"] = check.get("advisories", [])
    if vm_verified is not None:
        log_kw["vm_verified"] = vm_verified
    ctx.log("INFO", WorkerEventName.VERIFICATION_COMPLETE, **log_kw)
    return check


def _handoff_outcome_for_gate(
    check_ok: bool | dict[str, Any],
    *,
    doc_only: bool = False,
) -> tuple[bool, str, list[str] | None]:
    """Return (overwrite_result, handoff_outcome, blockers_or_None).

    ``None`` blockers means leave the lane result file untouched.
    """
    if isinstance(check_ok, dict):
        status = str(check_ok.get("status") or "")
        if check_ok.get("cleanup_outcome") == "unknown":
            return True, "needs_guidance", ["cleanup_unknown: reconcile surviving processes before retrying."]
        if check_ok.get("skipped") or status == "skipped":
            if doc_only:
                return False, "finished", None
            return (
                True,
                "needs_guidance",
                ["Lane verification declared no tests; merge requires verification evidence."],
            )
        if check_ok.get("passed") or status == "passed":
            return False, "finished", None
        if status == "timed_out":
            return True, "timed_out", [_TIMED_OUT_BLOCKER]
        if status == "system_error":
            reason = str(check_ok.get("reason") or "").strip()
            blocker = _SYSTEM_ERROR_BLOCKER
            if reason:
                blocker = f"Lane verification could not run (harness system_error: {reason})."
            return True, "system_error", [blocker]
        return True, "self_verify_failed", [_GENERIC_VERIFY_BLOCKER]
    if check_ok:
        return False, "finished", None
    return True, "self_verify_failed", [_GENERIC_VERIFY_BLOCKER]


def _classify_doc_only_gate(repository: Path, base_repository: Path) -> "DocOnlyClassification":
    """Measure the lane tip against the integration checkout's exact HEAD."""
    from workbay_orchestrator_mcp.orchestration.merge_classification_doc_only import (  # noqa: PLC0415
        _resolve_commit,
        classify_doc_only,
    )

    # Resolve integration HEAD through the classifier's git helper so ambient
    # GIT_DIR / GIT_WORK_TREE cannot point the measurement at another clone.
    base_commit, _error = _resolve_commit(Path(base_repository), "HEAD")
    base_ref = base_commit or ""
    # classify_doc_only owns validation of both refs and fails closed when the
    # integration HEAD could not be measured (OBS-04 / OBS-08).
    return classify_doc_only(repository, base_ref, "HEAD")


def _handoff_phase(ctx: WorkerRunContext, check_ok: bool | dict[str, Any]) -> None:
    """Submit the final handoff after verification.

    Updates ``ctx.handoff_exit`` with the result. A declared skip (lane
    has no ``test_commands``) is fail-closed: it overwrites the result with
    ``needs_guidance`` and a blocker. A missing rail
    (``reason=missing_target``) is also a harness fault and overwrites with
    ``needs_guidance``.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = ctx.config
    if getattr(config, "native_validation_config", None) is not None and ctx.lane_kind != "review":
        from workbay_handoff_mcp.validation_lane import NativeValidationResult, fresh_qualified

        native_result = getattr(ctx, "native_validation_result", None)
        claims_pass = check_ok is True or (
            isinstance(check_ok, dict) and (check_ok.get("passed") is True or check_ok.get("status") == "passed")
        )
        if claims_pass and not (
            isinstance(native_result, NativeValidationResult)
            and ctx.native_validation_milestone == "gated"
            and fresh_qualified(native_result, config.worktree_path)
        ):
            check_ok = LaneGateResult(
                dict(check_ok) if isinstance(check_ok, dict) else {},
                passed=False,
                status="system_error",
                skipped=False,
                reason="native_validation_not_gated",
            )
    final_result_path = _require_result_path(ctx.final_result_path)
    handoff_result_path = final_result_path
    current_result = _load_result(final_result_path)
    review_carrier_written = current_result.get("review_result_carrier") is True
    if ctx.lane_kind != "review" and review_carrier_written:
        if ctx.implementation_result is None:
            reason = CONVERGED_REVIEW_MISSING_IMPLEMENTATION_RESULT
            summary = "Final handoff refused: converged review has no captured implementation result."
            ctx.handoff_exit = 1
            ctx.handoff_attempted = True
            ctx.log(
                "ERROR",
                WorkerEventName.HANDOFF_FAILED,
                cycle=ctx.cycle,
                result_path=str(final_result_path),
                reason=reason,
            )
            _write_worker_status(
                ctx.state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                worktree_path=config.worktree_path,
                state="handoff_failed",
                summary=summary,
                result_path=final_result_path,
                failure_stage="final_handoff",
                cycle=ctx.cycle,
                failure_class=reason,
                attention_required=True,
            )
            return

        handoff_result_path = final_result_path.with_name(final_result_path.name + ".handoff.json")
        from workbay_orchestrator_mcp.orchestration.pass_rescue import _atomic_write  # noqa: PLC0415

        _atomic_write(
            handoff_result_path,
            json.dumps(ctx.implementation_result, indent=2, sort_keys=True) + "\n",
        )
    style_debt: int | None = None
    style_advisories: list[str] = []
    if isinstance(check_ok, dict):
        raw_style_debt = check_ok.get("style_debt")
        if (
            check_ok.get("style_debt_reported") is True
            and isinstance(raw_style_debt, int)
            and not isinstance(raw_style_debt, bool)
        ):
            style_debt = raw_style_debt
        raw_advisories = check_ok.get("advisories")
        if isinstance(raw_advisories, list):
            style_advisories = [str(item) for item in raw_advisories]
    _patch_result(
        handoff_result_path,
        {
            "native_validation": (
                ctx.native_validation_result.as_dict()
                | {"milestone": ctx.native_validation_milestone, "milestone_error": ctx.native_validation_error}
                if ctx.native_validation_result is not None
                else None
            ),
            "style_debt": style_debt,
            "style_advisories": style_advisories,
            "style_debt_reported": style_debt is not None,
        },
    )
    # A reported zero is useful result telemetry but is not debt. Do not create
    # an open handoff finding for a clean lane; positive observations are
    # recorded by style_debt as deferred/advisory findings.
    if style_debt is not None and style_debt > 0:
        from workbay_orchestrator_mcp.orchestration.style_debt import (  # noqa: PLC0415
            StyleDebtRecord,
            persist_style_debt,
        )

        branch = ""
        tip_sha = ""

        def _git_metadata(*arguments: str) -> str:
            try:
                git_probe = subprocess.run(
                    ["git", "-C", str(config.worktree_path), *arguments],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=5,
                )
            except (OSError, subprocess.TimeoutExpired):
                return ""
            return git_probe.stdout.strip() if git_probe.returncode == 0 else ""

        branch = _git_metadata("symbolic-ref", "--short", "HEAD")
        tip_sha = _git_metadata("rev-parse", "HEAD")
        gate_command = check_ok.get("command") if isinstance(check_ok, dict) else ""
        if isinstance(gate_command, list):
            gate_command = " ".join(str(part) for part in gate_command)
        try:
            persistence = persist_style_debt(
                StyleDebtRecord(
                    lane_id=config.lane_id,
                    task_ref=config.task_ref,
                    branch=branch or "unknown",
                    tip_sha=tip_sha or "unknown",
                    count=style_debt,
                    advisories=style_advisories,
                    gate_command=str(gate_command or ""),
                ),
                state_dir=ctx.state_dir,
            )
            if persistence.get("recorded") is not True:
                ctx.log("WARNING", "style_debt_persistence_degraded", result=persistence)
        except Exception as exc:  # noqa: BLE001 - style observation never blocks handoff
            ctx.log("WARNING", "style_debt_persistence_failed", error=str(exc))
    doc_only = False
    if isinstance(check_ok, dict) and (check_ok.get("skipped") or check_ok.get("status") == "skipped"):
        classification = _classify_doc_only_gate(config.worktree_path, config.orchestrator_root)
        doc_only = classification.doc_only
        ctx.log(
            "INFO" if doc_only else "WARNING",
            "doc_only_merge_classification",
            doc_only=doc_only,
            reason=classification.reason,
            changed_paths=list(classification.changed_paths),
        )
    overwrite, outcome, blockers = _handoff_outcome_for_gate(check_ok, doc_only=doc_only)
    if overwrite and blockers is not None:
        _patch_result(
            handoff_result_path,
            {
                "handoff_action": "needs_guidance",
                "blockers": blockers,
            },
        )

    handoff_action = "needs_guidance" if overwrite else "merge_ready"
    _write_worker_status(
        ctx.state_dir,
        config.lane_id,
        task_ref=config.task_ref,
        session=config.session,
        state="handoff",
        summary="Worker verification finished; final handoff is being submitted.",
        result_path=handoff_result_path,
        cycle=ctx.cycle,
        handoff_action=handoff_action,
    )
    ctx.handoff_exit = _run_final_handoff(
        orchestrator_root=config.orchestrator_root,
        state_dir=ctx.state_dir,
        task_ref=config.task_ref,
        lane_id=config.lane_id,
        session=config.session,
        worktree_path=config.worktree_path,
        result_path=handoff_result_path,
        dry_run=config.dry_run,
        run_id=ctx.run_id,
        outcome=outcome,
        config=config,
        run_ctx=ctx,
    )
    ctx.handoff_attempted = True
    if ctx.handoff_exit == 0:
        _capture_final_result(ctx, final_result_path)
        if handoff_result_path != final_result_path and isinstance(ctx.final_result_snapshot, dict):
            try:
                submitted_result = _load_result(handoff_result_path)
            except (OSError, json.JSONDecodeError, RuntimeError, TypeError, ValueError):
                submitted_result = {}
            for key in ("handoff_action", "blockers", "native_validation"):
                if key in submitted_result:
                    ctx.final_result_snapshot[key] = submitted_result[key]
        _cleanup_result_file(final_result_path)
        if handoff_result_path != final_result_path:
            _cleanup_result_file(handoff_result_path)
        _write_worker_status(
            ctx.state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="waiting_for_orchestrator",
            summary="Worker handoff submitted successfully; waiting for orchestrator follow-up.",
            handoff_action=handoff_action,
            clear_result_path=True,
        )
    elif (
        handoff_action == "needs_guidance"
        and (refusal_reason := _handoff_content_refusal_reason(config, handoff_result_path)) is not None
    ):
        _stop_for_content_invalid_handoff(
            ctx,
            result_path=handoff_result_path,
            refusal_reason=refusal_reason,
            handoff_retry_count=0,
        )
    else:
        _record_failed_handoff_status(
            state_dir=ctx.state_dir,
            lane_id=config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            worktree_path=config.worktree_path,
            summary=(
                "The final worker handoff failed after verification; replay the saved lane result with "
                "manage_worker action=retry_handoff without re-running execution."
            ),
            result_path=handoff_result_path,
            cycle=ctx.cycle,
            handoff_action=handoff_action,
        )
        ctx.log("ERROR", WorkerEventName.HANDOFF_FAILED, cycle=ctx.cycle, result_path=str(handoff_result_path))


def _handle_token_budget_exceeded(run_ctx: WorkerRunContext, *, work_landed: bool = False) -> None:
    """Stop the worker at a cycle boundary after the per-lane token budget is crossed.

    ``work_landed=True`` (engine-verified: the commit landed and self_verify did
    not fail) means the budget stopped further review turns, not the work. That
    arm delivers the worker's own result verbatim — no blocker, no
    needs_guidance rewrite, no attention flag — because a task-wide blocker on
    delivered work misleads orchestrators into treating it as lost.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = run_ctx.config
    if run_ctx.token_budget_tripped:
        # Already handled on an earlier boundary; never re-record a duplicate blocker.
        return
    run_ctx.token_budget_tripped = True
    budget = config.token_budget
    cumulative = run_ctx.cumulative_tokens
    run_ctx.log(
        "WARNING",
        WorkerEventName.TOKEN_BUDGET_EXCEEDED,
        cumulative_tokens=cumulative,
        token_budget=budget,
        cycle=run_ctx.cycle,
    )
    blocker_msg = f"token_budget_exceeded: cumulative_tokens={cumulative} exceeded token_budget={budget}"
    if not work_landed:
        # Attribute the blocker to its lane in the description: report_blocker
        # keys blockers by task_ref only, so an unlabelled description renders
        # on every lane row of the task (blocker-written-unkeyed finding).
        _record_token_budget_blocker(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            description=f"lane={config.lane_id}: {blocker_msg}",
        )
    if run_ctx.final_result_path:
        handoff_action = "needs_guidance"
        if work_landed:
            try:
                probe = _load_result(Path(run_ctx.final_result_path))
                declared = str(probe.get("handoff_action") or "").strip() if isinstance(probe, dict) else ""
                if declared:
                    handoff_action = declared
            except (OSError, json.JSONDecodeError, ValueError, TypeError):
                pass
            _patch_result(run_ctx.final_result_path, {"token_budget_note": blocker_msg})
            stop_summary = (
                "Worker reached its per-lane token budget after landing verified work; delivering the result."
            )
        else:
            _patch_result(
                run_ctx.final_result_path,
                {
                    "handoff_action": "needs_guidance",
                    "blockers": [blocker_msg],
                },
            )
            stop_summary = "Worker stopped after exceeding its per-lane token budget; handing partial work back."
        _write_worker_status(
            run_ctx.state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="handoff",
            summary=stop_summary,
            result_path=run_ctx.final_result_path,
            handoff_action=handoff_action,
            attention_required=not work_landed,
        )
        run_ctx.handoff_exit = _run_final_handoff(
            orchestrator_root=config.orchestrator_root,
            state_dir=run_ctx.state_dir,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            worktree_path=config.worktree_path,
            result_path=run_ctx.final_result_path,
            dry_run=config.dry_run,
            run_id=run_ctx.run_id,
            outcome="exhausted",
            config=config,
            run_ctx=run_ctx,
        )
        run_ctx.handoff_attempted = True
        if run_ctx.handoff_exit == 0:
            _capture_final_result(run_ctx, run_ctx.final_result_path)
            _cleanup_result_file(run_ctx.final_result_path)
            _write_worker_status(
                run_ctx.state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                state="waiting_for_orchestrator",
                summary="Token-budget worker handoff submitted; waiting for orchestrator follow-up.",
                handoff_action=handoff_action,
                clear_result_path=True,
            )
        else:
            _record_failed_handoff_status(
                state_dir=run_ctx.state_dir,
                lane_id=config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                worktree_path=config.worktree_path,
                summary=(
                    "The token-budget worker handoff failed; replay the saved lane result with "
                    "manage_worker action=retry_handoff without re-running execution."
                ),
                result_path=run_ctx.final_result_path,
                handoff_action=handoff_action,
            )
            run_ctx.log("ERROR", WorkerEventName.HANDOFF_FAILED, result_path=str(run_ctx.final_result_path))


EXHAUSTED_GATE_PASSED_OUTCOME = "exhausted_gate_passed"
_REVIEW_DID_NOT_CONVERGE = "Review did not converge after {max_cycles} cycles."


def _handle_review_loop_terminal(
    run_ctx: WorkerRunContext,
    review_output: dict[str, Any],
    *,
    stop_reason: str,
    consecutive_repeats: int = 0,
) -> None:
    """Shared terminal path for cap exhaustion and repeated-state stops.

    Consults the lane verify gate before any result patch. A passing gate
    keeps the worker's own handoff_action and does not write the
    did-not-converge blocker; a failing gate preserves today's parked
    ``needs_guidance`` behaviour. Exhaustion-streak telemetry runs on both
    arms — it is load-bearing and independent of the gate.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = run_ctx.config
    if stop_reason == "repeated_state":
        run_ctx.log(
            "WARNING",
            "review_repeated_state",
            max_repeated_state=config.max_repeated_state,
            consecutive_repeats=consecutive_repeats,
            cycle=run_ctx.cycle,
        )
    else:
        run_ctx.log("WARNING", WorkerEventName.REVIEW_EXHAUSTED, max_cycles=config.max_review_cycles)
    run_ctx.previous_run_exhausted = True
    exhaustion_streak = _update_exhaustion_streak(run_ctx.state_dir, config.lane_id, run_ctx.run_id)
    run_ctx.log("WARNING", WorkerEventName.EXHAUSTION_STREAK, streak=exhaustion_streak, lane=config.lane_id)
    if exhaustion_streak >= 3:
        run_ctx.log("WARNING", WorkerEventName.LANE_EXHAUSTION_FORCED_STOP, streak=exhaustion_streak)
    if not run_ctx.final_result_path:
        return
    check_ok = _verify_phase(run_ctx, review_output)
    if check_ok:
        handoff_action = "merge_ready"
        try:
            current = _load_result(run_ctx.final_result_path)
            action = current.get("handoff_action") if isinstance(current, dict) else None
            if action:
                handoff_action = str(action)
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            pass
        outcome = EXHAUSTED_GATE_PASSED_OUTCOME
        handoff_summary = (
            "Worker review loop exhausted with a passing verify gate; residual findings left for adjudication."
        )
        waiting_summary = (
            "Exhausted-loop worker handoff submitted with a passing verify gate; waiting for orchestrator follow-up."
        )
        failed_summary = (
            "The exhausted-loop worker handoff failed; replay the saved lane result with "
            "manage_worker action=retry_handoff without re-running execution."
        )
        attention_required = False
    else:
        _patch_result(
            run_ctx.final_result_path,
            {
                "handoff_action": "needs_guidance",
                "blockers": [_REVIEW_DID_NOT_CONVERGE.format(max_cycles=config.max_review_cycles)],
            },
        )
        handoff_action = "needs_guidance"
        outcome = "exhausted"
        handoff_summary = "Worker review did not converge; handing the blocked result back to the orchestrator."
        waiting_summary = "Non-converged worker handoff submitted; waiting for orchestrator follow-up."
        failed_summary = (
            "The blocked worker handoff failed; replay the saved lane result with "
            "manage_worker action=retry_handoff without re-running execution."
        )
        attention_required = exhaustion_streak >= 2
    _write_worker_status(
        run_ctx.state_dir,
        config.lane_id,
        task_ref=config.task_ref,
        session=config.session,
        state="handoff",
        summary=handoff_summary,
        result_path=run_ctx.final_result_path,
        handoff_action=handoff_action,
        attention_required=attention_required,
    )
    run_ctx.handoff_exit = _run_final_handoff(
        orchestrator_root=config.orchestrator_root,
        state_dir=run_ctx.state_dir,
        task_ref=config.task_ref,
        lane_id=config.lane_id,
        session=config.session,
        worktree_path=config.worktree_path,
        result_path=run_ctx.final_result_path,
        dry_run=config.dry_run,
        run_id=run_ctx.run_id,
        outcome=outcome,
        config=config,
        run_ctx=run_ctx,
    )
    run_ctx.handoff_attempted = True
    if run_ctx.handoff_exit == 0:
        _capture_final_result(run_ctx, run_ctx.final_result_path)
        _cleanup_result_file(run_ctx.final_result_path)
        _write_worker_status(
            run_ctx.state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="waiting_for_orchestrator",
            summary=waiting_summary,
            handoff_action=handoff_action,
            clear_result_path=True,
        )
    else:
        _record_failed_handoff_status(
            state_dir=run_ctx.state_dir,
            lane_id=config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            worktree_path=config.worktree_path,
            summary=failed_summary,
            result_path=run_ctx.final_result_path,
            handoff_action=handoff_action,
        )
        run_ctx.log("ERROR", WorkerEventName.HANDOFF_FAILED, result_path=str(run_ctx.final_result_path))


def _checkpoint_handoff_state_is_preserved(state: object) -> bool:
    """Return whether a checkpoint write must keep this handoff latch intact."""
    return isinstance(state, str) and state in _CHECKPOINT_PRESERVE_HANDOFF_STATES


def _write_daemon_checkpoint_status(
    run_ctx: WorkerRunContext,
    *,
    state: str,
    summary: str,
    failure_stage: str | None = None,
    attention_required: bool = False,
    checkpoint_sha: str | None = None,
    execute_stop_reason: str | None = None,
    checkpoint: dict[str, Any] | None = None,
) -> bool:
    """Persist a checkpoint outcome without overwriting a durable handoff latch.

    One owner for the preserve rule [REF-26]: every checkpoint recorder routes
    through here. A preserved handoff keeps its original fields; checkpoint
    evidence lands in side fields (``checkpoint_sha`` / nested ``checkpoint``).
    Returns True when a prior handoff state was kept.
    """
    config = run_ctx.config
    previous = _read_worker_status(run_ctx.state_dir, config.lane_id) or {}
    if _checkpoint_handoff_state_is_preserved(previous.get("state")):
        payload = dict(previous)
        payload["updated_at"] = _utcnow_iso()
        if checkpoint_sha is not None:
            payload["checkpoint_sha"] = checkpoint_sha
        if execute_stop_reason is not None:
            payload["execute_stop_reason"] = execute_stop_reason
        evidence = dict(checkpoint or {})
        evidence.setdefault("state", state)
        evidence.setdefault("summary", summary)
        if execute_stop_reason is not None:
            evidence.setdefault("stop_reason", execute_stop_reason)
        payload["checkpoint"] = evidence
        _write_worker_status_payload(_status_path(run_ctx.state_dir, config.lane_id), payload)
        return True

    _write_worker_status(
        run_ctx.state_dir,
        config.lane_id,
        task_ref=config.task_ref,
        session=config.session,
        worktree_path=config.worktree_path,
        state=state,
        summary=summary,
        result_path=run_ctx.final_result_path,
        failure_stage=failure_stage,
        cycle=run_ctx.cycle,
        attention_required=attention_required,
    )
    if checkpoint_sha is None and execute_stop_reason is None:
        return False
    payload = _read_worker_status(run_ctx.state_dir, config.lane_id) or {}
    if checkpoint_sha is not None:
        payload["checkpoint_sha"] = checkpoint_sha
    if execute_stop_reason is not None:
        payload["execute_stop_reason"] = execute_stop_reason
    _write_worker_status_payload(_status_path(run_ctx.state_dir, config.lane_id), payload)
    return False


def _record_daemon_checkpoint_refusal(
    run_ctx: WorkerRunContext,
    stop_reason: str | None,
    summary: str,
    failure_stage: str = "checkpoint",
) -> bool:
    """Record a policy or verification refusal without consuming dirty work."""
    config = run_ctx.config
    preserved = _write_daemon_checkpoint_status(
        run_ctx,
        state="uncommitted_work" if failure_stage == "self_verify" else "checkpoint_refused",
        summary=summary,
        failure_stage=failure_stage,
        attention_required=True,
        checkpoint={"stop_reason": stop_reason, "failure_stage": failure_stage},
    )
    run_ctx.checkpoint_failed = True
    run_ctx.log(
        "ERROR",
        "daemon_checkpoint_refused",
        cycle=run_ctx.cycle,
        execute_stop_reason=stop_reason,
        failure_stage=failure_stage,
        checkpoint_eligible_reasons=sorted(_CHECKPOINT_ELIGIBLE_STOP_REASONS),
    )
    if not preserved and failure_stage == "self_verify" and not config.dry_run:
        _record_terminal_outcome(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            summary=summary,
            outcome="self_verify_failed",
        )
    return False


def _record_daemon_checkpoint_failure(run_ctx: WorkerRunContext, stop_reason: str, failure_cause: str) -> bool:
    """Make a best-effort checkpoint failure durable and operator-visible."""
    config = run_ctx.config
    summary = (
        f"Worker stopped with {stop_reason}, but the daemon could not preserve "
        f"the dirty tree in a checkpoint commit: {failure_cause}."
    )
    preserved = _write_daemon_checkpoint_status(
        run_ctx,
        state="uncommitted_work",
        summary=summary,
        failure_stage="checkpoint",
        attention_required=True,
        checkpoint={
            "stop_reason": stop_reason,
            "failure_stage": "checkpoint",
            "failure_cause": failure_cause,
        },
    )
    run_ctx.checkpoint_failed = True
    run_ctx.log(
        "ERROR",
        "daemon_checkpoint_failed",
        cycle=run_ctx.cycle,
        execute_stop_reason=stop_reason,
        failure_cause=failure_cause,
    )
    if not preserved and not config.dry_run:
        _record_terminal_outcome(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            summary=summary,
            outcome="error",
        )
    return False


def _record_daemon_checkpoint_success(run_ctx: WorkerRunContext, stop_reason: str, checkpoint_sha: str) -> None:
    """Record the durable checkpoint and the stop reason that required it."""
    config = run_ctx.config
    summary = f"Worker stopped with {stop_reason}; daemon preserved the dirty tree as checkpoint {checkpoint_sha}."
    preserved = _write_daemon_checkpoint_status(
        run_ctx,
        state="checkpointed",
        summary=summary,
        checkpoint_sha=checkpoint_sha,
        execute_stop_reason=stop_reason,
        checkpoint={"stop_reason": stop_reason, "sha": checkpoint_sha},
    )
    if not preserved:
        terminal_outcome = f"checkpointed_after_{stop_reason}"
        _record_terminal_outcome(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            summary=summary,
            outcome=terminal_outcome,
        )
    run_ctx.log(
        "INFO",
        "daemon_checkpoint_complete",
        cycle=run_ctx.cycle,
        execute_stop_reason=stop_reason,
        checkpoint_sha=checkpoint_sha,
        checkpoint_count=len(run_ctx.checkpoint_commits),
    )


def _record_daemon_clean_checkpoint_probe(run_ctx: WorkerRunContext, stop_reason: str) -> None:
    """Record that a checkpoint-eligible stop left no dirty work to preserve."""
    _write_daemon_checkpoint_status(
        run_ctx,
        state="checkpoint_not_needed",
        summary=(
            f"Worker stopped with {stop_reason}; checkpoint probe found no dirty work "
            "and did not create an empty commit."
        ),
        checkpoint={"stop_reason": stop_reason},
    )
    run_ctx.log(
        "INFO",
        "daemon_checkpoint_not_needed",
        cycle=run_ctx.cycle,
        execute_stop_reason=stop_reason,
        checkpoint_count=len(run_ctx.checkpoint_commits),
    )


def _record_daemon_dry_run_checkpoint_probe(run_ctx: WorkerRunContext, stop_reason: str) -> None:
    """Record that dirty work would require a checkpoint outside dry-run mode."""
    _write_daemon_checkpoint_status(
        run_ctx,
        state="checkpoint_would_be_needed",
        summary=(
            f"Worker stopped with {stop_reason}; checkpoint probe found dirty work, "
            "but dry-run mode did not create a checkpoint commit."
        ),
        checkpoint={"stop_reason": stop_reason},
    )
    run_ctx.log(
        "INFO",
        "daemon_checkpoint_would_be_needed",
        cycle=run_ctx.cycle,
        execute_stop_reason=stop_reason,
        checkpoint_count=len(run_ctx.checkpoint_commits),
    )


def _daemon_checkpoint_dirty_probe(run_ctx: WorkerRunContext) -> tuple[bool, str | None]:
    """Probe every location the shared salvage helper may checkpoint."""
    from workbay_orchestrator_mcp.orchestration.offload_pass import _salvage_probe_paths  # noqa: PLC0415

    try:
        dirty = False
        for path in _salvage_probe_paths(run_ctx.backend, run_ctx.config.worktree_path):
            status = _run_checkpoint_git(path, "status", "--porcelain")
            if status.returncode != 0:
                stderr = str(status.stderr or "").strip()
                raise RuntimeError(f"git status failed in {path}: {stderr or 'git failed'}")
            if str(status.stdout or "").strip():
                dirty = True
                break
    except Exception as exc:  # noqa: BLE001 - unreadable dirtiness must fail closed into preserve
        return True, f"{type(exc).__name__}: {exc}"
    return dirty, None


def _run_checkpoint_git(repository: Path, *args: str, text: bool = True) -> subprocess.CompletedProcess[Any]:
    """Run one checkpoint git operation with a bounded wait."""
    operation = " ".join(args)
    try:
        return subprocess.run(
            ["git", "-C", str(repository), *args],
            capture_output=True,
            text=text,
            check=False,
            timeout=_CHECKPOINT_GIT_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as exc:
        raise CheckpointOperationTimeout(operation) from exc


def _git_checkpoint_snapshot(repository: Path) -> dict[str, str]:
    """Return content/index signatures for every currently changed path."""
    changed = _run_checkpoint_git(repository, "diff", "--name-only", "-z", "HEAD", text=False)
    staged = _run_checkpoint_git(repository, "diff", "--cached", "--name-only", "-z", "HEAD", text=False)
    untracked = _run_checkpoint_git(repository, "ls-files", "--others", "--exclude-standard", "-z", text=False)
    if changed.returncode != 0 or staged.returncode != 0 or untracked.returncode != 0:
        error = (changed.stderr or staged.stderr or untracked.stderr).decode(errors="replace").strip()
        raise RuntimeError(f"could not snapshot checkpoint paths in {repository}: {error or 'git failed'}")
    names = set(changed.stdout.split(b"\0") + staged.stdout.split(b"\0") + untracked.stdout.split(b"\0"))
    signatures: dict[str, str] = {}
    for raw_name in names:
        if not raw_name:
            continue
        name = os.fsdecode(raw_name)
        index = _run_checkpoint_git(repository, "ls-files", "-s", "--", name)
        hashed = _run_checkpoint_git(repository, "hash-object", "--no-filters", "--", name)
        content = hashed.stdout.strip() if hashed.returncode == 0 else "<deleted>"
        signatures[name] = f"{index.stdout.strip()}\0{content}"
    return signatures


def _capture_daemon_checkpoint_baseline(run_ctx: WorkerRunContext) -> None:
    """Capture the pre-dispatch boundary used to constrain salvage staging."""
    from workbay_orchestrator_mcp.orchestration.offload_pass import _salvage_probe_paths  # noqa: PLC0415

    baseline: dict[str, dict[str, str]] = {}
    heads: dict[str, str] = {}
    run_ctx.checkpoint_baseline_captured = False
    try:
        for repository in _salvage_probe_paths(run_ctx.backend, run_ctx.config.worktree_path):
            key = str(repository.resolve())
            is_worktree = _run_checkpoint_git(repository, "rev-parse", "--is-inside-work-tree")
            if is_worktree.returncode != 0 or is_worktree.stdout.strip() != "true":
                run_ctx.log("WARNING", "daemon_checkpoint_disabled_non_git_tree", repository=str(repository))
                return
            baseline[key] = _git_checkpoint_snapshot(repository)
            head = _run_checkpoint_git(repository, "rev-parse", "HEAD")
            if head.returncode != 0 or not head.stdout.strip():
                raise RuntimeError(f"could not snapshot checkpoint HEAD in {repository}")
            heads[key] = head.stdout.strip()
    except Exception as exc:  # noqa: BLE001 - execute may proceed, salvage later fails closed
        run_ctx.checkpoint_baseline_error = f"{type(exc).__name__}: {exc}"
    else:
        run_ctx.checkpoint_baseline_error = None
        run_ctx.checkpoint_baseline_captured = True
    run_ctx.checkpoint_baseline = baseline
    run_ctx.checkpoint_head_baseline = heads


def _daemon_checkpoint_touched_paths(run_ctx: WorkerRunContext) -> dict[Path, list[str]]:
    """Return dirty paths changed after the pass baseline, grouped by repo."""
    from workbay_orchestrator_mcp.orchestration.offload_pass import _salvage_probe_paths  # noqa: PLC0415

    if run_ctx.checkpoint_baseline_error:
        raise RuntimeError(run_ctx.checkpoint_baseline_error)
    touched: dict[Path, list[str]] = {}
    baseline = run_ctx.checkpoint_baseline
    head_baseline = run_ctx.checkpoint_head_baseline or {}
    for repository in _salvage_probe_paths(run_ctx.backend, run_ctx.config.worktree_path):
        key = str(repository.resolve())
        prior_head = head_baseline.get(key)
        if prior_head is not None:
            current_head_result = _run_checkpoint_git(repository, "rev-parse", "HEAD")
            current_head = current_head_result.stdout.strip()
            if current_head_result.returncode != 0 or not current_head:
                raise RuntimeError(f"could not compare checkpoint HEAD in {repository}")
            if current_head != prior_head:
                run_ctx.log(
                    "INFO",
                    "daemon_checkpoint_skipped_turn_already_committed",
                    cycle=run_ctx.cycle,
                    repository=str(repository),
                    baseline_head=prior_head,
                    current_head=current_head,
                )
                continue
        current = _git_checkpoint_snapshot(repository)
        if baseline is None:
            previous: dict[str, str] = {}
        else:
            previous = baseline.get(key, {})
        paths = sorted(name for name in set(previous) | set(current) if previous.get(name) != current.get(name))
        overlap = sorted(set(paths) & set(previous))
        if overlap:
            raise RuntimeError(
                f"checkpoint candidates overlap baseline-dirty paths in {repository}: {overlap!r}; "
                "preserving the worktree and index for operator recovery"
            )
        if paths:
            touched[repository] = paths
    return touched


def _recover_checkpoint_commit(
    run_ctx: WorkerRunContext,
    repository: Path,
    paths: list[str],
    message: str,
) -> str | None:
    """Recognize a commit that landed before a bounded git call timed out."""
    key = str(repository.resolve())
    baseline_head = (run_ctx.checkpoint_head_baseline or {}).get(key)
    if not baseline_head:
        return None
    head = _run_checkpoint_git(repository, "rev-parse", "HEAD")
    if head.returncode != 0:
        return None
    sha = head.stdout.strip()
    if not sha or sha == baseline_head:
        return None
    subject = _run_checkpoint_git(repository, "log", "-1", "--format=%s")
    if subject.returncode != 0 or subject.stdout.strip() != message:
        return None
    committed_paths = _run_checkpoint_git(
        repository,
        "diff-tree",
        "--no-commit-id",
        "--name-only",
        "-r",
        sha,
    )
    if committed_paths.returncode != 0:
        return None
    landed_paths = {line for line in committed_paths.stdout.splitlines() if line}
    if not set(paths).issubset(landed_paths):
        return None
    return sha


def _checkpoint_touched_paths(run_ctx: WorkerRunContext, touched: dict[Path, list[str]]) -> bool:
    """Commit only pass-created path deltas, excluding unrelated staged work."""
    from workbay_orchestrator_mcp.orchestration.offload_pass import (  # noqa: PLC0415
        _ENGINE_GIT_IDENTITY,
        build_checkpoint_commit_message,
    )

    if run_ctx.config.dry_run:
        return True
    for repository, paths in touched.items():
        message = build_checkpoint_commit_message(
            lane_id=run_ctx.config.lane_id,
            checkpoint_number=len(run_ctx.checkpoint_commits) + 1,
        )
        recovered = _recover_checkpoint_commit(run_ctx, repository, paths, message)
        if recovered is not None:
            if recovered not in run_ctx.checkpoint_commits:
                run_ctx.checkpoint_commits.append(recovered)
            continue
        add = _run_checkpoint_git(repository, "add", "-A", "--", *paths)
        if add.returncode != 0:
            return False
        try:
            commit = _run_checkpoint_git(
                repository,
                *_ENGINE_GIT_IDENTITY,
                "commit",
                "--only",
                "-m",
                message,
                "--",
                *paths,
            )
        except CheckpointOperationTimeout:
            recovered = _recover_checkpoint_commit(run_ctx, repository, paths, message)
            if recovered is None:
                raise
            if recovered not in run_ctx.checkpoint_commits:
                run_ctx.checkpoint_commits.append(recovered)
            continue
        if commit.returncode != 0:
            return False
        try:
            sha_result = _run_checkpoint_git(repository, "rev-parse", "HEAD")
        except CheckpointOperationTimeout:
            recovered = _recover_checkpoint_commit(run_ctx, repository, paths, message)
            if recovered is None:
                raise
            sha = recovered
        else:
            sha = sha_result.stdout.strip() if sha_result.returncode == 0 else ""
        if not sha:
            return False
        if sha not in run_ctx.checkpoint_commits:
            run_ctx.checkpoint_commits.append(sha)
    return True


def _daemon_checkpoint_verification_allows(run_ctx: WorkerRunContext, stop_reason: str) -> bool:
    """Gate checkpoints, preserving red work only for registry salvage reasons."""
    from workbay_orchestrator_mcp.orchestration.offload_pass import (  # noqa: PLC0415
        _self_verify_gate_status,
    )

    config = run_ctx.config
    if config.dry_run or (not config.test_cmd and not run_ctx.row_read_note):
        return True
    verification = _self_verify_phase(run_ctx)
    # Classify once via the shared offload_pass classifier; ``unrun`` is exactly
    # "not passed/skipped and inconclusive", so no second predicate is needed.
    gate = _self_verify_gate_status(verification)
    if verification.get("passed") or gate == "unrun":
        return True
    _record_self_verify_blocker(
        orchestrator_root=config.orchestrator_root,
        task_ref=config.task_ref,
        lane_id=config.lane_id,
        test_cmd=str(verification.get("command") or config.test_cmd),
        output_tail=str(verification.get("output_tail") or ""),
        self_verify_gate=gate,
    )
    if stop_reason in _SALVAGE_STOP_REASONS or stop_reason == DAEMON_EXIT_WITH_WORK:
        return True
    summary = (
        f"Worker stopped with {stop_reason}, but self-verification failed on "
        f"`{verification.get('command') or config.test_cmd}` (exit {verification.get('exit_code')}); "
        "the daemon left the dirty work uncommitted for operator recovery."
    )
    return _record_daemon_checkpoint_refusal(run_ctx, stop_reason, summary=summary, failure_stage="self_verify")


def _checkpoint_daemon_exit_with_work(run_ctx: WorkerRunContext, dirty: bool | None = None) -> bool:
    """Verify and preserve checkpoint-eligible daemon work through shared policy."""
    config = run_ctx.config
    stop_reason = run_ctx.execute_stop_reason
    if stop_reason not in _CHECKPOINT_ELIGIBLE_STOP_REASONS and stop_reason != DAEMON_EXIT_WITH_WORK:
        summary = (
            f"Worker stopped with non-checkpoint-eligible reason {stop_reason or '<missing>'}; "
            "the daemon refused to create an unclassified checkpoint."
        )
        return _record_daemon_checkpoint_refusal(run_ctx, stop_reason, summary=summary)
    if dirty is None:
        dirty, _probe_error = _daemon_checkpoint_dirty_probe(run_ctx)
    if not dirty:
        _record_daemon_clean_checkpoint_probe(run_ctx, stop_reason)
        return True
    if not _daemon_checkpoint_verification_allows(run_ctx, stop_reason):
        return False
    try:
        touched = _daemon_checkpoint_touched_paths(run_ctx)
    except Exception as exc:  # noqa: BLE001 - an unbounded checkpoint must fail closed
        return _record_daemon_checkpoint_failure(run_ctx, stop_reason, f"{type(exc).__name__}: {exc}")
    if not touched:
        run_ctx.log(
            "INFO",
            "daemon_checkpoint_untouched_dirty_tree",
            cycle=run_ctx.cycle,
            execute_stop_reason=stop_reason,
        )
        return True
    before = len(run_ctx.checkpoint_commits)
    try:
        checkpointed = _checkpoint_touched_paths(run_ctx, touched)
    except Exception as exc:  # noqa: BLE001 - durability is best-effort and failure-transparent
        return _record_daemon_checkpoint_failure(run_ctx, stop_reason, f"{type(exc).__name__}: {exc}")
    if not checkpointed:
        return _record_daemon_checkpoint_failure(run_ctx, stop_reason, "checkpoint helper returned failure")
    if len(run_ctx.checkpoint_commits) > before:
        _record_daemon_checkpoint_success(run_ctx, stop_reason, run_ctx.checkpoint_commits[-1])
    elif config.dry_run:
        _record_daemon_dry_run_checkpoint_probe(run_ctx, stop_reason)
    else:
        _record_daemon_clean_checkpoint_probe(run_ctx, stop_reason)
    return True


def _checkpoint_daemon_dirty_tree_after_execute(run_ctx: WorkerRunContext) -> bool:
    """Preserve pass-created dirty work at the common daemon-exit boundary.

    Older/alternate remote failure envelopes can name changed files and leave
    the host tree dirty without publishing ``resumable_reason``.  Probe the
    same host/remote paths as the offload pass.  A dirty or unreadable probe is
    routed through the normal checkpoint function with a daemon-owned exit
    reason; a confirmed clean probe is a no-op.
    """
    dirty, probe_error = _daemon_checkpoint_dirty_probe(run_ctx)
    if not dirty:
        if run_ctx.execute_stop_reason in _CHECKPOINT_ELIGIBLE_STOP_REASONS:
            return _checkpoint_daemon_exit_with_work(run_ctx, dirty=False)
        return True
    if run_ctx.execute_stop_reason is None:
        run_ctx.execute_stop_reason = DAEMON_EXIT_WITH_WORK
        run_ctx.log(
            "WARNING",
            "daemon_dirty_tree_without_stop_reason",
            cycle=run_ctx.cycle,
            execute_stop_reason=DAEMON_EXIT_WITH_WORK,
            probe_error=probe_error,
        )
    return _checkpoint_daemon_exit_with_work(run_ctx, dirty=dirty)


def _run_worker_cycles_without_checkpoint(run_ctx: WorkerRunContext, single_pass: bool) -> "int | None":
    """Execute the review-cycle loop; the public wrapper owns preservation.

    Returns an early exit code if single_pass caused an early return inside the
    loop, or None if the loop ran to completion (caller should use run_ctx.handoff_exit).
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = run_ctx.config
    from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
        backend_supports_token_telemetry,
    )
    from workbay_orchestrator_mcp.orchestration.native_validation import begin_native, configure, prepare_native

    run_ctx.config = configure(run_ctx.config)
    config = run_ctx.config
    review_output: dict[str, Any] = {}
    consecutive_repeats = 0
    # A dispatch starts with no VM proof, and a zero-cycle run must not reuse one.
    run_ctx.verified_gate_evidence = None
    run_ctx.native_validation_result = None
    run_ctx.native_validation_milestone = None
    for cycle in range(config.max_review_cycles):
        run_ctx.cycle = cycle
        run_ctx.execute_stop_reason = None
        # Cycle-local proof: an earlier cycle's green gate never authorizes this one.
        run_ctx.verified_gate_evidence = None
        # The streak spans cycles, but the current reason/expiry describe only
        # this dispatch. A non-admission cycle must clear the arm before the
        # outer loop decides whether to sleep or open the breaker.
        run_ctx.admission_defer_reason = None
        run_ctx.admission_defer_expiry_epoch = None
        # Re-read each cycle: MCP_BACKEND_OVERRIDE can change run_ctx.backend
        # after the previous execute, and a sticky dispatch-time gate would
        # keep enforcing (or skipping) against the wrong backend.
        token_budget_enforceable = backend_supports_token_telemetry(run_ctx.backend)
        if (
            token_budget_enforceable
            and config.token_budget is not None
            and config.token_budget > 0
            and run_ctx.cumulative_tokens > config.token_budget
        ):
            _handle_token_budget_exceeded(run_ctx)
            return run_ctx.handoff_exit if single_pass else None
        prepare_native(run_ctx)
        exec_ok = _execute_phase(run_ctx)
        if not exec_ok:
            break
        # Durable exact-tip proof before review; the normal and terminal verify callers both read it.
        _persist_off_box_vm_gate(run_ctx)
        begin_native(run_ctx)
        if getattr(run_ctx.native_validation_result, "reason", None) == "battery_cancelled":
            return 1
        prev_finding_ids = set(run_ctx.prev_finding_ids)
        try:
            review_output = _review_phase(run_ctx)
        except StopIteration as _stop:
            if _stop.args and _stop.args[0] == "admission_deferred":
                defer_reason = str(run_ctx.admission_defer_reason or "vm_memory_pressure")
                if run_ctx.admission_defer_streak <= 0:
                    run_ctx.note_admission_defer(defer_reason)
                if single_pass:
                    _record_terminal_outcome(
                        orchestrator_root=config.orchestrator_root,
                        task_ref=config.task_ref,
                        lane_id=config.lane_id,
                        session=config.session,
                        summary=admission_defer_summary(run_ctx.backend, defer_reason),
                        outcome="admission_deferred",
                    )
                return 1  # deferred: stop; recovery is a fresh re-dispatch (admission re-checked)
            if _stop.args and _stop.args[0] == "redispatch_exhausted":
                timeout_summary = (
                    "remote turn killed by the lane wall-clock bound with no "
                    "salvageable patch after the empty-salvage re-dispatch "
                    "budget was spent"
                )
                _record_terminal_outcome(
                    orchestrator_root=config.orchestrator_root,
                    task_ref=config.task_ref,
                    lane_id=config.lane_id,
                    session=config.session,
                    summary=timeout_summary,
                    outcome="timeout",
                )
                _write_worker_status(
                    run_ctx.state_dir,
                    config.lane_id,
                    task_ref=config.task_ref,
                    session=config.session,
                    worktree_path=config.worktree_path,
                    state="redispatch_exhausted",
                    summary=timeout_summary,
                    result_path=run_ctx.final_result_path,
                    failure_stage="review",
                    cycle=run_ctx.cycle,
                    handoff_action="needs_guidance",
                    attention_required=True,
                )
                return 1  # wall-clock expiry: stop rather than idle dormant holding the lane lock
            return run_ctx.handoff_exit if single_pass else None
        except (RuntimeError, TypeError, ValueError, json.JSONDecodeError, OSError) as exc:
            from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
                ReviewTransportFailure,
            )

            if isinstance(exc, ReviewTransportFailure):
                _record_terminal_outcome(
                    orchestrator_root=config.orchestrator_root,
                    task_ref=config.task_ref,
                    lane_id=config.lane_id,
                    session=config.session,
                    summary=str(exc),
                    outcome="transport_failure",
                )
                return 1
            logger.warning("review phase failed for %s/%s cycle %s: %s", config.task_ref, config.lane_id, cycle, exc)
            break
        converged = review_output.get("converged", False)
        if converged:
            check_ok = _verify_phase(run_ctx, review_output)
            _handoff_phase(run_ctx, check_ok)
            return run_ctx.handoff_exit if single_pass else None
        run_ctx.log("INFO", WorkerEventName.FIX_CYCLE_NEEDED, cycle=cycle)
        findings = list(review_output.get("findings") or [])
        diff = _compute_finding_diff(prev_finding_ids, findings)
        # Cycle 0 has no previous review to match; identical-to-empty on the
        # first pass is not a repeated state.
        if cycle > 0 and not diff["new"] and diff["resolved_count"] == 0:
            consecutive_repeats += 1
        else:
            consecutive_repeats = 0
        if config.max_repeated_state > 0 and consecutive_repeats >= config.max_repeated_state:
            _handle_review_loop_terminal(
                run_ctx,
                review_output,
                stop_reason="repeated_state",
                consecutive_repeats=consecutive_repeats,
            )
            return run_ctx.handoff_exit if single_pass else None
    else:
        _handle_review_loop_terminal(
            run_ctx,
            review_output,
            stop_reason="max_review_cycles",
            consecutive_repeats=consecutive_repeats,
        )
    return None


def _run_worker_cycles(run_ctx: WorkerRunContext, single_pass: bool) -> "int | None":
    """Run one actionable pass and preserve any work at its exit boundary.

    The checkpoint decision is deliberately independent of the execute
    adapter's boolean/result markers.  Normal convergence, review exceptions,
    execute exceptions, cycle exhaustion, and single-pass returns all cross
    this one boundary.
    """
    _capture_daemon_checkpoint_baseline(run_ctx)
    try:
        result = _run_worker_cycles_without_checkpoint(run_ctx, single_pass)
    except BaseException:
        if run_ctx.checkpoint_baseline_captured or run_ctx.checkpoint_baseline_error:
            _checkpoint_daemon_dirty_tree_after_execute(run_ctx)
        raise
    if run_ctx.admission_defer_reason is None:
        run_ctx.clear_admission_defer()
    if not run_ctx.checkpoint_baseline_captured:
        if run_ctx.checkpoint_baseline_error and not _checkpoint_daemon_dirty_tree_after_execute(run_ctx):
            return 1
        return result
    if not _checkpoint_daemon_dirty_tree_after_execute(run_ctx):
        return 1
    return result


def _setup_worker_run(config: WorkerConfig) -> "tuple[WorkerRunContext, str | None]":
    """Build WorkerRunContext from a WorkerConfig and write initial status.

    Returns (run_ctx, initial_dormant_state).
    """
    from workbay_orchestrator_mcp.orchestration.native_validation import configure

    config = configure(config)
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    log_dir = config.orchestrator_root / "logs" / "worker-daemon"
    state_dir = config.orchestrator_root / ".task-state"
    run_id = str(uuid.uuid4())

    def _loop_log(level: str, event: str, **kw: Any) -> None:
        _log(config.lane_id, log_dir, level, event, run_id=run_id, **kw)

    from workbay_orchestrator_mcp.orchestration.worker_daemon_ctl import (
        _begin_terminal_attempt,
        _drive_terminal_replay,
        _raise_if_terminal_recovery_required,
        _terminal_attempt_path,
    )

    if (state_dir / "terminal-events").exists():
        from workbay_handoff_mcp import api as handoff_api
        from workbay_handoff_mcp.config import RuntimeConfig

        handoff_api.configure_runtime(RuntimeConfig.for_repo(config.orchestrator_root))
        retained = _drive_terminal_replay(state_dir=state_dir, task_ref=config.task_ref, lane_id=config.lane_id)
        _raise_if_terminal_recovery_required(retained)
    if (
        not _is_detached_pass_begin(config)
        and not _terminal_attempt_path(state_dir, config.task_ref, config.lane_id).exists()
    ):
        _begin_terminal_attempt(
            state_dir=state_dir,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            run_id=run_id,
        )

    existing_status = _read_worker_status(state_dir, config.lane_id) or {}

    try:
        from lane_manifest import get_lane_config as _get_lane_config  # noqa: PLC0415

        _lane_cfg = (
            _get_lane_config(config.task_ref, config.lane_id, orchestrator_root=str(config.orchestrator_root)) or {}
        )
    except (ImportError, FileNotFoundError, KeyError, OSError, TypeError, ValueError, json.JSONDecodeError) as exc:
        logger.warning("lane config unavailable for %s/%s: %s", config.task_ref, config.lane_id, exc)
        _lane_cfg = {}
    token_burn_threshold = int(_lane_cfg.get("token_burn_threshold") or 2_000_000)

    _loop_log(
        "INFO",
        WorkerEventName.DAEMON_START,
        task_ref=config.task_ref,
        single_pass=config.single_pass,
        max_review_cycles=config.max_review_cycles,
        max_repeated_state=config.max_repeated_state,
        backend=config.backend,
        session_mode=config.session_mode,
        reasoning_effort=config.reasoning_effort,
        model=config.model,
        dormant_poll_deadline=config.dormant_poll_deadline,
        dormant_max_wall_clock_seconds=config.dormant_max_wall_clock_seconds,
        dormancy_bounding_disabled=(config.dormant_poll_deadline <= 0 and config.dormant_max_wall_clock_seconds <= 0),
        capability_receipt_id=config.capability_receipt_id,
        capability_config_digest=config.capability_config_digest,
    )
    # Both retryable and permanent handoff failures must survive daemon
    # restart.  In particular, replacing ``handoff_rejected`` with
    # ``starting`` here would clear the terminal latch before worker_loop can
    # observe it and allow the still-actionable assignment to execute again.
    existing_state = existing_status.get("state")
    if not _is_terminal_handoff_state(existing_state) and existing_state != "handoff_failed":
        _write_worker_status(
            state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="starting",
            summary="Worker daemon started and is preparing its lane-scoped runtime.",
            capability_receipt_id=config.capability_receipt_id,
            capability_config_digest=config.capability_config_digest,
        )

    run_ctx = WorkerRunContext(
        config=config,
        log_dir=log_dir,
        state_dir=state_dir,
        run_id=run_id,
        token_burn_threshold=token_burn_threshold,
        log=_loop_log,
        backend=config.backend,
        model=config.model,
        reasoning_effort=config.reasoning_effort,
        speed=config.speed,
        tier=config.tier,
    )
    return run_ctx, None


def _remote_sandbox_reap_maintenance(run_ctx: WorkerRunContext) -> None:
    """Run the shared cadence arm; every outcome is non-fatal to the worker."""
    from workbay_orchestrator_mcp.orchestration.lane_census import (  # noqa: PLC0415
        run_remote_sandbox_reap_maintenance,
    )

    config = run_ctx.config
    try:
        if not config.dry_run:
            from workbay_orchestrator_mcp.orchestration import remote_sandbox_reap, worker_daemon_ctl
            from workbay_orchestrator_mcp.orchestration.backend_registry import _resolve_remote_gate_host_for_probe

            def cleanup_runner(script, *, host, timeout, on_ready):
                authorized_host = _resolve_remote_gate_host_for_probe(workspace_root=config.orchestrator_root)
                return remote_sandbox_reap.run_owned_probe_cleanup_ssh(
                    script, host=host, timeout=timeout, on_ready=on_ready, authorized_host=authorized_host
                )

            retained = worker_daemon_ctl._replay_terminal_events(
                state_dir=run_ctx.state_dir, task_ref=config.task_ref, lane_id=config.lane_id, read_only=True
            )
            for event in retained:
                if event["cleanup_state"] == "complete" or "event_id" not in event:
                    continue
                receipt = event.get("cleanup_receipt")
                outcome = remote_sandbox_reap.reap_owned_probe_process(
                    receipt if isinstance(receipt, dict) else {}, ssh_runner=cleanup_runner
                )
                path = Path(event.pop("event_path"))
                event.update(cleanup_state=outcome["state"], cleanup_error=outcome["diagnostic"])
                worker_daemon_ctl._terminal_write(path, event)
        result = run_remote_sandbox_reap_maintenance(
            config.task_ref,
            root=config.orchestrator_root,
            state_dir=run_ctx.state_dir,
            apply=not config.dry_run,
            log=run_ctx.log,
        )
    except Exception as exc:  # noqa: BLE001 - maintenance is a daemon bulkhead
        result = {
            "skipped": True,
            "skip_reason": "maintenance_exception",
            "error": str(exc)[:512],
        }
    try:
        run_ctx.log("INFO", "remote_sandbox_reap_maintenance", **result)
    except Exception:  # noqa: BLE001 - observability cannot take down the worker
        pass


_N3_RECLAIM_CHILD = """\
import json
import sys
import time

from workbay_orchestrator_mcp.orchestration.state_reclaimer_n3 import reclaim_state

request = json.load(sys.stdin)
deadline = request.pop("deadline")
receipt = reclaim_state(**request, max_seconds=max(0.0, deadline - time.monotonic()))
print(json.dumps(receipt.to_dict()), flush=True)
"""


def _run_n3_reclaim_bounded(run_ctx: WorkerRunContext, *, timeout_s: float) -> dict[str, Any]:
    """Keep reclaimer filesystem I/O within a killable child process."""
    start = time.monotonic()
    config = run_ctx.config
    # Anchor both paths lexically so the child can reject a symlink at state_dir.
    payload = json.dumps(
        {
            "workspace_root": str(Path(config.orchestrator_root).absolute()),
            "state_dir": str(Path(run_ctx.state_dir).absolute()),
            "dry_run": config.dry_run,
            "max_items": _N3_RECLAIM_MAX_ITEMS,
            "max_scan": _N3_RECLAIM_MAX_SCAN,
            "open_custody_holds": [config.pass_id] if config.pass_id else [],
            "after": run_ctx.n3_reclaim_cursor,
            "deadline": start + 0.9 * timeout_s,
        }
    ).encode("utf-8")
    packages_dir = PACKAGE_SRC.parents[1]
    pythonpath = os.pathsep.join(
        (
            str(PACKAGE_SRC),
            str(packages_dir / "workbay-protocol" / "src"),
            str(packages_dir / "mcp-workbay-handoff" / "src"),
        )
    )
    child = subprocess.Popen(
        [sys.executable, "-P", "-s", "-B", "-c", _N3_RECLAIM_CHILD],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        close_fds=True,
        env={"PYTHONPATH": pythonpath},
    )
    try:
        stdout, _ = child.communicate(payload, timeout=max(0.0, start + timeout_s - time.monotonic()))
    except BaseException:
        with suppress(OSError):
            child.kill()
        # A filesystem-blocked child may take longer to exit after SIGKILL.
        if child.poll() is None:
            run_ctx.n3_reclaim_pending_child = child
        raise
    finally:
        for pipe in (child.stdin, child.stdout, child.stderr):
            if pipe is not None:
                with suppress(OSError):
                    pipe.close()

    if child.returncode != 0:
        raise RuntimeError(f"N3 state reclaimer child exited with code {child.returncode}")
    receipt = json.loads(stdout)
    if not isinstance(receipt, dict) or "next_cursor" not in receipt:
        raise ValueError("Invalid N3 state reclaimer receipt")
    return receipt


def _state_reclaimer_n3_maintenance(run_ctx: WorkerRunContext, *, now: float | None = None) -> None:
    """Run a bounded N3 sweep when maintenance is due."""
    level = "WARNING"
    try:
        clock = time.monotonic() if now is None else now
        last = run_ctx.n3_reclaim_last_monotonic
        if last is not None and clock - last < _N3_RECLAIM_INTERVAL_SECONDS:
            return
        run_ctx.n3_reclaim_last_monotonic = clock
        pending = run_ctx.n3_reclaim_pending_child
        if pending is not None and pending.poll() is None:
            receipt = {"skipped": True, "skip_reason": "previous_child_unreaped"}
        else:
            run_ctx.n3_reclaim_pending_child = None
            receipt = _run_n3_reclaim_bounded(run_ctx, timeout_s=_N3_RECLAIM_MAX_SECONDS)
            cursor = receipt["next_cursor"]
            if cursor is not None and not isinstance(cursor, str):
                raise ValueError("Invalid N3 state reclaimer cursor")
            run_ctx.n3_reclaim_cursor = cursor
            if not receipt.get("refused") and not receipt.get("incomplete"):
                level = "INFO"
    except subprocess.TimeoutExpired:
        receipt = {
            "interrupted": True,
            "skip_reason": "maintenance_timeout",
            "timeout_seconds": _N3_RECLAIM_MAX_SECONDS,
        }
    except Exception as exc:  # noqa: BLE001 - maintenance is a daemon bulkhead
        receipt = {"skipped": True, "skip_reason": "maintenance_exception", "error": type(exc).__name__}
    try:
        run_ctx.log(level, "state_reclaimer_n3_maintenance", **receipt)
    except Exception:  # noqa: BLE001 - observability cannot take down the worker
        pass


def worker_loop_from_kwargs(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    worktree_path: Path,
    max_review_cycles: int = 3,
    max_repeated_state: int = 2,
    poll_interval: int = 30,
    dormant_poll_deadline: int = _DEFAULT_DORMANT_POLL_DEADLINE,
    dormant_max_wall_clock_seconds: int = _DEFAULT_DORMANT_MAX_WALL_CLOCK_SECONDS,
    single_pass: bool = False,
    backend: str = "codex-cli",
    session_mode: str = "fresh_turn",
    reasoning_effort: str = "inherit",
    model: str | None = None,
    speed: str | None = None,
    tier: str | None = None,
    codex_bin: str | None = None,
    codex_args: list[str] | None = None,
    grok_bin: str | None = None,
    grok_args: list[str] | None = None,
    grok_max_turns: int | None = None,
    # Grok-family cycle clock or an explicitly supplied self-verify bound.
    grok_timeout: int | None = None,
    adapter_timeout: int | None = None,
    dry_run: bool = False,
    token_budget: int | None = None,
    test_cmd: str | None = None,
    supervisor_pid: int | None = None,
    capability_receipt_id: str | None = None,
    capability_config_digest: str | None = None,
    pass_id: str | None = None,
    dispatch_id: str | None = None,
) -> int:
    """Keyword-argument adapter for ``worker_loop``.  Builds a ``WorkerConfig`` and delegates."""
    config = WorkerConfig(
        orchestrator_root=orchestrator_root,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        worktree_path=worktree_path,
        max_review_cycles=max_review_cycles,
        max_repeated_state=max_repeated_state,
        poll_interval=poll_interval,
        dormant_poll_deadline=dormant_poll_deadline,
        dormant_max_wall_clock_seconds=dormant_max_wall_clock_seconds,
        single_pass=single_pass,
        backend=backend,
        session_mode=session_mode,
        reasoning_effort=reasoning_effort,
        model=model,
        speed=speed,
        tier=tier,
        codex_bin=codex_bin,
        codex_args=codex_args,
        grok_bin=grok_bin,
        grok_args=grok_args,
        grok_max_turns=grok_max_turns,
        grok_timeout=grok_timeout,
        adapter_timeout=adapter_timeout,
        dry_run=dry_run,
        token_budget=token_budget,
        test_cmd=test_cmd,
        supervisor_pid=supervisor_pid,
        capability_receipt_id=capability_receipt_id,
        capability_config_digest=capability_config_digest,
        pass_id=pass_id,
        dispatch_id=dispatch_id,
    )
    config = _resolve_grok_cycle_bounds(config)
    return worker_loop(config)


def _age_probe_timeout_seconds() -> float:
    raw = os.environ.get("WORKBAY_DORMANT_AGE_PROBE_TIMEOUT", str(_DEFAULT_AGE_PROBE_TIMEOUT_SECONDS))
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return _DEFAULT_AGE_PROBE_TIMEOUT_SECONDS
    if value <= 0 or value != value:  # NaN
        return _DEFAULT_AGE_PROBE_TIMEOUT_SECONDS
    return value


def _dormant_ttl_seconds(config: WorkerConfig) -> float:
    """Return the tighter enabled poll-derived or absolute dormancy bound.

    ``dormant_poll_deadline`` stays in poll units so the existing CLI flag
    keeps its meaning; the age probe converts it to seconds via poll_interval.
    Each bound can be disabled independently with a non-positive value. Both
    must be disabled to opt out of dormancy bounding entirely.
    """
    ceiling = int(config.dormant_max_wall_clock_seconds)
    deadline = int(config.dormant_poll_deadline)
    if deadline <= 0:
        return float(ceiling) if ceiling > 0 else 0.0
    interval = int(config.poll_interval)
    if interval > 0:
        poll_derived = float(deadline * interval)
    else:
        poll_derived = float(deadline)
    if ceiling > 0:
        return min(poll_derived, float(ceiling))
    return poll_derived


# Replayability of a saved lane result. The receiving validator is a pure
# function of the saved document, and the document is immutable once written,
# so a refusal is the same refusal on every future replay.
REPLAY_REPLAYABLE = "replayable"
REPLAY_PERMANENTLY_INVALID = "handoff_permanently_invalid"
_HANDOFF_TERMINAL_STATES = frozenset({"handoff_rejected", REPLAY_PERMANENTLY_INVALID, POLL_ERROR_CEILING_REASON})
# One owner for checkpoint-write preservation [REF-26]: never overwrite these
# latches with checkpointed / uncommitted_work / probe outcomes. Includes the
# retryable transport failure plus content/quarantine refusals and every
# existing terminal handoff state.
_CHECKPOINT_PRESERVE_HANDOFF_STATES = (
    frozenset(
        {
            "handoff_failed",
            "handoff_rejected",
            "handoff_content_refused",
            "handoff_quarantine_failed",
        }
    )
    | _HANDOFF_TERMINAL_STATES
)


def _is_terminal_handoff_state(state: object) -> bool:
    """Return whether a persisted handoff state must stop the daemon."""
    return isinstance(state, str) and state in _HANDOFF_TERMINAL_STATES


def _classify_saved_result_replayability(
    result_path: Path,
    *,
    config: WorkerConfig | None = None,
) -> tuple[str, str | None]:
    """Return whether replaying ``result_path`` could ever succeed.

    Runs the real receiving validator rather than a second copy of its rules,
    so the two can never drift. Only errors that are *not* about the document's
    content -- an unreadable file, a transient IO fault -- stay replayable.
    """
    from lane_result import DegenerateHandoffError, _load_result  # noqa: PLC0415

    max_turns = (
        _handoff_max_turns_for(config, result_path) if config is not None else _max_turns_from_result_file(result_path)
    )
    try:
        _load_result(result_path, max_turns=max_turns)
    except DegenerateHandoffError as exc:
        return REPLAY_PERMANENTLY_INVALID, f"degenerate_handoff:{exc.reason.value}"
    except OSError:
        return REPLAY_REPLAYABLE, None
    except (RuntimeError, ValueError) as exc:
        return REPLAY_PERMANENTLY_INVALID, f"invalid_result_document:{exc}"
    return REPLAY_REPLAYABLE, None


def _classify_retry_exit(exit_code: int) -> str:
    """Classify a subprocess retry exit.

    POSIX ``subprocess`` returncodes are negative when the child died from a
    signal (``-N`` = signal N). That includes ``-1`` (SIGHUP). Those deaths
    are not ``handoff_failed`` and must not share the daemon's continue-sentinel.
    """
    if exit_code < 0:
        return SIGNAL_KILLED_REASON
    if exit_code == 0:
        return "ok"
    return "handoff_failed"


def _compute_dormant_age_result(run_ctx: WorkerRunContext, dormant_since: float, now: float) -> str:
    ttl = _dormant_ttl_seconds(run_ctx.config)
    if ttl <= 0:
        return AGE_PROBE_FRESH
    if now - dormant_since >= ttl:
        return AGE_PROBE_EXPIRED
    return AGE_PROBE_FRESH


def _call_with_timeout(fn: Callable[[], str], timeout_seconds: float) -> str:
    """Keep the age-probe seam while sharing the bounded-call contract."""
    from workbay_handoff_mcp.bounded_call import run_with_daemon_timeout  # noqa: PLC0415

    return run_with_daemon_timeout(
        fn, timeout_seconds=timeout_seconds, timeout_message=f"age probe timed out after {timeout_seconds}s"
    )


def _probe_dormant_age(
    run_ctx: WorkerRunContext,
    *,
    dormant_since: float,
    now: float | None = None,
    timeout_seconds: float | None = None,
    probe: Callable[[], str] | None = None,
) -> str:
    """Confirm dormant age. Timeout-bounded; timeout and I/O errors are poll_error.

    Only ``expired`` may reap. ``poll_error`` (including timeout) means skip
    the lane this cycle — never treat a failed probe as expiry.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    timeout = _age_probe_timeout_seconds() if timeout_seconds is None else float(timeout_seconds)
    clock_now = time.monotonic() if now is None else now
    compute = probe if probe is not None else (lambda: _compute_dormant_age_result(run_ctx, dormant_since, clock_now))
    try:
        result = _call_with_timeout(compute, timeout)
    except TimeoutError:
        run_ctx.log(
            "ERROR",
            WorkerEventName.POLL_ERROR,
            reason=AGE_PROBE_TIMEOUT_REASON,
            timeout_seconds=timeout,
        )
        return AGE_PROBE_POLL_ERROR
    except Exception as exc:  # noqa: BLE001 — probe failure skips; it must not reap
        run_ctx.log(
            "ERROR",
            WorkerEventName.POLL_ERROR,
            reason=AGE_PROBE_ERROR_REASON,
            error=str(exc),
        )
        return AGE_PROBE_POLL_ERROR
    if result not in (AGE_PROBE_EXPIRED, AGE_PROBE_FRESH, AGE_PROBE_POLL_ERROR):
        run_ctx.log(
            "ERROR",
            WorkerEventName.POLL_ERROR,
            reason=AGE_PROBE_ERROR_REASON,
            error=f"unexpected age probe result {result!r}",
        )
        return AGE_PROBE_POLL_ERROR
    return result


def _stop_for_dormancy_deadline(run_ctx: WorkerRunContext) -> int:
    """Terminal stop when a confirmed age probe expires the dormant wait.

    Returns 1 so supervisors cannot read a broken/idle-expired lane as a
    clean completion. Emits a worker_report unless this is a dry_run.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    cfg = run_ctx.config
    run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason="dormancy_deadline_exceeded")
    if not cfg.dry_run:
        _record_terminal_outcome(
            orchestrator_root=cfg.orchestrator_root,
            task_ref=cfg.task_ref,
            lane_id=cfg.lane_id,
            session=cfg.session,
            summary=(
                "Worker reached the configured dormancy deadline; "
                "the lane requires triage and this process is stopping in a terminal state."
            ),
            outcome="exhausted",
        )
    return 1


def _supervisor_reparented(cfg: WorkerConfig) -> bool:
    """True only when a managed supervisor pid is set and we are no longer its child.

    Direct CLI/test starts leave ``supervisor_pid`` as None and must not consult
    ``os.getppid()``. Reparenting is the only death signal.
    """
    if cfg.supervisor_pid is None:
        return False
    return os.getppid() != cfg.supervisor_pid


def _stop_for_orphan(run_ctx: WorkerRunContext) -> int:
    """Terminal stop when the worker has been reparented away from its supervisor.

    Reparenting (``os.getppid() != supervisor_pid``) is the only death signal.
    Returns 1 so supervisors cannot read an orphaned lane as a clean completion.
    Writes ``state=orphaned`` with ``attention_required``, releases the heavy
    admission slot, and emits a worker_report unless this is a dry_run.
    The report uses ``stopped`` — the same worker_reports bucket as SIGTERM
    and ``needs_guidance`` — because ``orphaned`` is not a report-vocabulary
    token and must not be recorded as ``failed``.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    cfg = run_ctx.config
    summary = f"Supervisor {cfg.supervisor_pid} died; worker released its admission slot."
    run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason="orphaned")
    _write_worker_status(
        run_ctx.state_dir,
        cfg.lane_id,
        task_ref=cfg.task_ref,
        session=cfg.session,
        state="orphaned",
        summary=summary,
        attention_required=True,
    )
    _release_worker_heavy_slot()
    if not cfg.dry_run:
        _record_terminal_outcome(
            orchestrator_root=cfg.orchestrator_root,
            task_ref=cfg.task_ref,
            lane_id=cfg.lane_id,
            session=cfg.session,
            summary=summary,
            outcome="stopped",
        )
    return 1


def _handoff_content_refusal_reason(config: WorkerConfig, result_path: Path) -> str | None:
    """Return a deterministic receiver refusal, or None for retryable/unknown failures."""
    from workbay_orchestrator_mcp.orchestration import lane_result  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_result import (  # noqa: PLC0415
        ContentInvalidHandoffError,
        validate_handoff_content,
    )

    try:
        payload = json.loads(result_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        return str(exc)
    except OSError:
        # A read failure is not evidence that the bytes themselves are bad.
        return None
    if not isinstance(payload, dict):
        return "expected JSON object in result file"
    # Typed transport-remediation results retain bounded retry behavior. Every
    # other deterministic content refusal is terminal regardless of the action:
    # retrying immutable invalid merge_ready bytes cannot make them valid.
    # Legacy merge-ready snapshots predate the full result document and cannot
    # be locally distinguished from a truncated persistence write. Keep their
    # established replay routing; current full-shape merge-ready documents are
    # deterministic and are subject to content validation below.
    if payload.get("handoff_action") == "merge_ready" and not {
        "details",
        "tests_run",
        "blockers",
    }.issubset(payload):
        return None
    if lane_result._is_typed_transport_result(payload):
        return None
    try:
        validate_handoff_content(
            result_path,
            max_turns=_backend_execute_path_max_turns(config),
        )
    except ContentInvalidHandoffError as exc:
        return exc.reason
    except OSError:
        return None
    return None


def _quarantine_content_invalid_result(result_path: Path) -> tuple[Path, int, int, str | None]:
    """Atomically move one poisoned result and reclaim old quarantine entries.

    Returns ``(quarantined_path, retained_count, high_water_count,
    bookkeeping_error)``.  Once the atomic move succeeds, retention work is
    best-effort so a directory read or reclaim failure cannot hide the actual
    location of the only saved result.
    """
    quarantine_dir = result_path.parent / ".workbay-handoff-quarantine"
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    quarantined_path = quarantine_dir / f"{result_path.name}.{timestamp}.{uuid.uuid4().hex}.content-invalid"
    os.replace(result_path, quarantined_path)

    bookkeeping_failures: list[str] = []
    try:
        candidates = [candidate for candidate in quarantine_dir.iterdir() if candidate.is_file()]
    except OSError as exc:
        bookkeeping_failures.append(f"quarantine enumeration failed: {type(exc).__name__}: {exc}")
        return quarantined_path, 1, 1, "; ".join(bookkeeping_failures)
    high_water = len(candidates)

    def _age(candidate: Path) -> tuple[int, str]:
        try:
            return candidate.stat().st_mtime_ns, candidate.name
        except OSError:
            return 0, candidate.name

    reclaimable = [candidate for candidate in candidates if candidate != quarantined_path]
    reclaimed = 0
    for stale in sorted(reclaimable, key=_age)[: max(0, high_water - _HANDOFF_QUARANTINE_LIMIT)]:
        try:
            stale.unlink()
            reclaimed += 1
        except OSError as exc:
            logger.warning("could not reclaim stale handoff quarantine artifact %s", stale)
            bookkeeping_failures.append(f"could not reclaim {stale}: {type(exc).__name__}: {exc}")
    retained = high_water - reclaimed
    return quarantined_path, retained, high_water, "; ".join(bookkeeping_failures) or None


def _stop_for_content_invalid_handoff(
    run_ctx: WorkerRunContext,
    *,
    result_path: Path,
    refusal_reason: str,
    handoff_retry_count: int,
) -> tuple[int, str, int]:
    """Break hold-and-wait on immutable invalid bytes and expose the breaker."""
    config = run_ctx.config
    try:
        (
            quarantined_path,
            quarantine_count,
            quarantine_high_water,
            quarantine_bookkeeping_error,
        ) = _quarantine_content_invalid_result(result_path)
    except OSError as exc:
        quarantined_path = result_path
        quarantine_count = 0
        quarantine_high_water = 0
        quarantine_bookkeeping_error = None
        refusal_reason = f"{refusal_reason}; quarantine failed: {exc}"
        clear_result_path = False
        state = "handoff_quarantine_failed"
        disposition = "Poisoned result remains at"
    else:
        clear_result_path = True
        state = "handoff_content_refused"
        disposition = "Poisoned result quarantined at"

    bookkeeping_summary = (
        f" Quarantine retention bookkeeping was incomplete: {quarantine_bookkeeping_error}."
        if quarantine_bookkeeping_error
        else ""
    )
    summary = (
        f"Terminal handoff content refusal for {result_path}: {refusal_reason}. "
        f"{disposition} {quarantined_path}; retry budget consumed: 0."
        f"{bookkeeping_summary}"
    )
    refusal = {
        "result_path": str(result_path),
        "quarantined_result_path": str(quarantined_path),
        "reason": refusal_reason,
        "retry_count": handoff_retry_count,
        "retry_budget_consumed": 0,
        "quarantine_count": quarantine_count,
        "quarantine_high_water": quarantine_high_water,
    }
    if quarantine_bookkeeping_error:
        refusal["quarantine_bookkeeping_error"] = quarantine_bookkeeping_error
    _write_worker_status(
        run_ctx.state_dir,
        config.lane_id,
        task_ref=config.task_ref,
        session=config.session,
        worktree_path=config.worktree_path,
        state=state,
        summary=summary,
        result_path=None if clear_result_path else result_path,
        clear_result_path=clear_result_path,
        failure_stage="final_handoff_content",
        handoff_action="needs_guidance",
        attention_required=True,
        handoff_refusal=refusal,
    )
    run_ctx.log(
        "ERROR",
        "handoff_content_refused",
        result_path=str(result_path),
        quarantined_result_path=str(quarantined_path),
        refusal_reason=refusal_reason,
        retry_count=handoff_retry_count,
        retry_budget_consumed=0,
        quarantine_count=quarantine_count,
        quarantine_high_water=quarantine_high_water,
        quarantine_bookkeeping_error=quarantine_bookkeeping_error,
    )
    if not config.dry_run:
        _record_handoff_content_blocker(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            description=f"lane={config.lane_id}: {summary}",
        )
        _record_terminal_outcome(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            summary=summary,
            outcome="stopped",
        )
    return 1, state, handoff_retry_count


def _handle_handoff_retry_path(
    run_ctx: WorkerRunContext,
    dormant_state: "str | None",
    handoff_retry_count: int,
) -> "tuple[int | None, str | None, int]":
    """Handle the handoff-failed retry path.

    Returns (exit_code_or_None, new_dormant_state, new_handoff_retry_count).
    exit_code_or_None is set when the caller should return immediately or continue;
    None means this path was not taken (persisted state is not handoff_failed).
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = run_ctx.config
    state_dir = run_ctx.state_dir
    poll_interval = config.poll_interval
    single_pass = config.single_pass
    MAX_HANDOFF_RETRIES = 3
    persisted_status = _read_worker_status(state_dir, config.lane_id) or {}
    if persisted_status.get("state") != "handoff_failed":
        return None, dormant_state, handoff_retry_count

    result_path_raw = str(persisted_status.get("result_path") or "").strip()
    result_path = Path(result_path_raw) if result_path_raw else None
    if result_path is not None and result_path.exists():
        replayability, refusal_reason = _classify_saved_result_replayability(result_path, config=config)
        if replayability == REPLAY_PERMANENTLY_INVALID:
            # Deterministic stop trigger. Spending the retry budget here cannot
            # change the verdict, and the path after the budget parks the lane
            # dormant -- holding the lane lock for the whole dormancy window
            # while nothing can ever change. Stop now and release the lock. The
            # saved result stays on disk so an operator can triage it.
            summary = (
                "The saved lane handoff can never pass the receiving validator on replay "
                f"({refusal_reason}); stopped instead of retrying a deterministic failure. "
                "Triage the saved result and re-run execution."
            )
            run_ctx.log(
                "ERROR",
                WorkerEventName.HANDOFF_RETRY_FAILED,
                result_path=str(result_path),
                reason=refusal_reason,
                permanent=True,
            )
            _write_worker_status(
                state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                worktree_path=config.worktree_path,
                state=REPLAY_PERMANENTLY_INVALID,
                summary=summary,
                result_path=result_path,
                failure_stage="final_handoff",
                handoff_action="needs_guidance",
                attention_required=True,
            )
            _record_terminal_outcome(
                orchestrator_root=config.orchestrator_root,
                task_ref=config.task_ref,
                lane_id=config.lane_id,
                session=config.session,
                summary=summary,
                outcome="failed",
            )
            return 1, REPLAY_PERMANENTLY_INVALID, handoff_retry_count
    if result_path is not None and result_path.exists() and handoff_retry_count < MAX_HANDOFF_RETRIES:
        refusal_reason = _handoff_content_refusal_reason(config, result_path)
        if refusal_reason is not None:
            return _stop_for_content_invalid_handoff(
                run_ctx,
                result_path=result_path,
                refusal_reason=refusal_reason,
                handoff_retry_count=handoff_retry_count,
            )
        backoff = min(poll_interval * (2**handoff_retry_count), 300)
        if handoff_retry_count > 0:
            time.sleep(backoff)
        run_ctx.log(
            "INFO", WorkerEventName.HANDOFF_RETRY_START, result_path=str(result_path), retry=handoff_retry_count + 1
        )
        retry_exit = _run_final_handoff(
            orchestrator_root=config.orchestrator_root,
            state_dir=state_dir,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            worktree_path=config.worktree_path,
            result_path=result_path,
            dry_run=config.dry_run,
            run_id=run_ctx.run_id,
            outcome=_outcome_for_result_file(
                result_path,
                max_turns=_backend_execute_path_max_turns(config),
            ),
            config=config,
            run_ctx=run_ctx,
        )
        handoff_retry_count += 1
        classification = _classify_retry_exit(retry_exit)
        if classification == "ok":
            _capture_final_result(run_ctx, result_path)
            # Current full-shape results are reconciliation records: receiver
            # recognition does not prove optional post-report ceremony or the
            # following status write completed.  Preserve those bytes. Legacy
            # summary-only snapshots retain their established consume-on-ack
            # behavior because they cannot be replayed through today's sink.
            try:
                retry_payload = _load_result(result_path)
            except (OSError, UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError):
                retry_payload = {}
            # Reconciliation evidence is current only when the receiver-owned
            # fields are at the envelope top level. Legacy accepted documents
            # may carry a nested raw-payload hint, but remain consume-on-ack.
            retain_result = {"details", "tests_run", "blockers"}.issubset(retry_payload) and any(
                key in retry_payload for key in ("receiver_num_turns", "tool_call_count", "tool_call_count_status")
            )
            if not retain_result:
                _cleanup_result_file(result_path)
            _write_worker_status(
                state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                state="waiting_for_orchestrator",
                summary="Worker handoff submitted successfully; waiting for orchestrator follow-up.",
                result_path=result_path if retain_result else None,
                clear_result_path=not retain_result,
            )
            run_ctx.log("INFO", WorkerEventName.HANDOFF_RETRY_COMPLETE, result_path=str(result_path))
            exit_code = 0 if single_pass else -1  # -1 = continue polling
            return exit_code, dormant_state, handoff_retry_count
        if classification == SIGNAL_KILLED_REASON:
            run_ctx.log(
                "ERROR",
                WorkerEventName.HANDOFF_RETRY_FAILED,
                result_path=str(result_path),
                reason=SIGNAL_KILLED_REASON,
                exit_code=retry_exit,
            )
            return (1 if single_pass else -1), SIGNAL_KILLED_REASON, handoff_retry_count
        run_ctx.log("ERROR", WorkerEventName.HANDOFF_RETRY_FAILED, result_path=str(result_path))
    if dormant_state != "handoff_failed":
        run_ctx.log(
            "ERROR",
            WorkerEventName.DORMANT_ENTERED,
            state="handoff_failed",
            interval=poll_interval,
            retry_count=handoff_retry_count,
        )
        dormant_state = "handoff_failed"
    return (1 if single_pass else -1), dormant_state, handoff_retry_count


def _handoff_rejection_is_terminal(state_dir: Path, lane_id: str) -> bool:
    """Return whether a permanent result refusal has latched this worker."""
    status = _read_worker_status(state_dir, lane_id) or {}
    state = status.get("state")
    # handoff_failed stays retryable; every other preserved latch is terminal
    # for this process. Restart still clears content/quarantine refusals via
    # _setup_worker_run (RES-07).
    return isinstance(state, str) and state in _CHECKPOINT_PRESERVE_HANDOFF_STATES and state != "handoff_failed"


def _handle_dormant_state(
    run_ctx: WorkerRunContext,
    lane_state: "str | None",
    dormant_state: "str | None",
    dormant_polls: int,
) -> "tuple[str | None, bool, int, bool]":
    """Handle a poll result and enforce the consecutive-dormant-poll deadline.

    should_wake=True means lane_state is 'actionable' and execution should proceed.
    should_stop=True means a confirmed age probe expired the dormant wait and the
    daemon should stop in a terminal state after leaving an operator-visible status.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = run_ctx.config
    state_dir = run_ctx.state_dir
    if lane_state == "actionable":
        if dormant_state is not None:
            wake_reason = "orchestrator_dispatch" if dormant_state == "waiting" else "new_lane_work"
            run_ctx.log("INFO", WorkerEventName.DORMANT_EXITED, previous_state=dormant_state, reason=wake_reason)
        run_ctx.dormant_entered_monotonic = None
        return None, True, 0, False
    if lane_state == "poll_error":
        # F1: a poll_error is not confirmed dormancy and must not reap.
        run_ctx.log(
            "ERROR",
            WorkerEventName.POLL_ERROR,
            reason=POLL_ERROR_SKIP_REASON,
            state="poll_error",
        )
        return dormant_state, False, dormant_polls, False
    if run_ctx.dormant_entered_monotonic is None:
        run_ctx.dormant_entered_monotonic = time.monotonic()
    dormant_polls += 1
    if dormant_state != lane_state:
        if lane_state == "waiting":
            run_ctx.log(
                "INFO", WorkerEventName.DORMANT_ENTERED, state="waiting_for_orchestrator", interval=config.poll_interval
            )
            _write_worker_status(
                state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                state="waiting_for_orchestrator",
                summary="Worker already handed off this lane and is waiting for orchestrator follow-up.",
            )
        elif lane_state == "idle":
            run_ctx.log("INFO", WorkerEventName.DORMANT_ENTERED, state="idle", interval=config.poll_interval)
            _write_worker_status(
                state_dir,
                config.lane_id,
                task_ref=config.task_ref,
                session=config.session,
                state="idle",
                summary="No actionable lane inbox items are currently assigned to this worker.",
            )
        # handoff_failed is logged by _handle_handoff_retry_path and its status
        # must retain the saved result_path until the bounded wait expires.
    deadline = config.dormant_poll_deadline
    ttl = _dormant_ttl_seconds(config)
    elapsed = time.monotonic() - run_ctx.dormant_entered_monotonic
    poll_deadline_fired = deadline > 0 and dormant_polls >= deadline
    wall_clock_ceiling_fired = ttl > 0 and elapsed >= ttl
    if poll_deadline_fired or wall_clock_ceiling_fired:
        probe_result = _probe_dormant_age(
            run_ctx,
            dormant_since=run_ctx.dormant_entered_monotonic,
        )
        if probe_result != AGE_PROBE_EXPIRED:
            if probe_result == AGE_PROBE_FRESH:
                run_ctx.log(
                    "INFO",
                    "age_probe_fresh",
                    reason="age_probe_fresh",
                    dormant_polls=dormant_polls,
                )
            return lane_state, False, dormant_polls, False
        dormancy_trigger = "poll_deadline" if poll_deadline_fired else "wall_clock_ceiling"
        run_ctx.log(
            "WARNING",
            WorkerEventName.DORMANT_DEADLINE_EXCEEDED,
            state=lane_state or "idle",
            dormant_polls=dormant_polls,
            deadline_polls=deadline,
            dormancy_trigger=dormancy_trigger,
            ttl_seconds=ttl,
            dormant_elapsed_seconds=elapsed,
            reason="age_probe_expired",
        )
        if dormancy_trigger == "poll_deadline":
            summary = (
                f"Worker reached the configured dormancy deadline of {deadline} consecutive polls "
                f"while in {lane_state or 'idle'}; the heavy admission slot was released and this lane requires triage."
            )
        else:
            summary = (
                f"Worker reached the configured dormancy wall-clock ceiling of {ttl:g} seconds "
                f"while in {lane_state or 'idle'}; the heavy admission slot was released and this lane requires triage."
            )
        _write_worker_status(
            state_dir,
            config.lane_id,
            task_ref=config.task_ref,
            session=config.session,
            state="dormancy_deadline_exceeded",
            summary=summary,
            attention_required=True,
        )
        _release_worker_heavy_slot()
        return lane_state, False, dormant_polls, True
    return lane_state, False, dormant_polls, False


# internal: the worker process holds one heavy admission slot for its whole
# lifetime. Module-global fd so the flock survives until the process exits — the
# kernel then releases it (the no-reclaimer steady state).
_HELD_SLOT_FD: int | None = None
_HELD_SLOT_INDEX: int | None = None


def _release_worker_heavy_slot() -> None:
    """Release this worker's process-lifetime admission slot, if it holds one."""
    global _HELD_SLOT_FD, _HELD_SLOT_INDEX
    if _HELD_SLOT_FD is None or _HELD_SLOT_INDEX is None:
        return
    from workbay_orchestrator_mcp.orchestration.host_resources import (  # noqa: PLC0415
        _release_heavy_slot,
    )

    _release_heavy_slot(_HELD_SLOT_INDEX, _HELD_SLOT_FD)
    _HELD_SLOT_FD = None
    _HELD_SLOT_INDEX = None


def _acquire_worker_heavy_slot(config: WorkerConfig) -> tuple[bool, str]:
    """Acquire this worker's heavy admission slot at run entry.

    Returns ``(admitted, reason)``. Evaluate-then-acquire: refuse dimensions
    (pressure/swap/width-0) block under ``enforce``; otherwise take a slot up to
    the derived width, deferring when the registry is full.
    ``warn_only``/``off``/``WORKBAY_HOSTGOV_DISABLE=1`` always admit. The slot is
    held for the process lifetime via the module-global fd; a registry failure
    fails open (a broken slot dir must not brick the worker).
    """
    global _HELD_SLOT_FD, _HELD_SLOT_INDEX
    if os.environ.get("WORKBAY_HOSTGOV_DISABLE") == "1":
        return True, "admission disabled"
    from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
        cost_class_for_backend,
    )
    from workbay_orchestrator_mcp.orchestration.host_resources import (  # noqa: PLC0415
        COST_REMOTE,
        _release_heavy_slot,
        acquire_backend_local_slot,
        acquire_heavy_slot,
        bind_backend_slot_to_class,
        count_held_backend_slots,
        crash_breaker_width_cap,
        derive_width,
        evaluate_admission,
        load_host_memory_policy,
        locks_root,
        probe_host,
    )

    # internal: a fully off-box worker (grok-remote) runs its
    # agent + tests on the VM (which enforces its OWN MemAvailable floor + lane cap
    # in remote_agent.sh). It must NEVER take a LOCAL heavy slot: holding one would
    # (a) false-defer the remote worker when local heavies are full, and (b) starve
    # real local heavies for a ~0-RSS off-box worker. Skip the local slot dance
    # entirely (concurrency + memory are capped on the VM, not here).
    # Must stay ahead of every local slot / per-backend ledger path below — applying
    # any local cap to COST_REMOTE would collapse the 20-lane remote envelope.
    backend = getattr(config, "backend", None)
    if cost_class_for_backend(backend) == COST_REMOTE:
        return True, "off-box remote: no local heavy slot (VM-side admission caps it)"

    policy = load_host_memory_policy(config.orchestrator_root)
    if policy.enforcement == "off":
        return True, "enforcement=off"
    resources = probe_host()
    # internal D1: this is the ONLY slot-ACQUIRING gate
    # (the 3 dispatch-surface gates are evaluate-only), so it must use the SAME
    # cost class the pre-spawn gate used — else the gate admits a grok-cli lane as
    # remote-API while the worker self-refuses as heavy (width 0 on a small host)
    # and dies at entry. Resolve the class from the backend profile. (COST_REMOTE
    # short-circuited above — off-box workers take no local slot.)
    cost_class = cost_class_for_backend(backend)

    # Per-backend held-slot ledger (internal): live flock count under
    # admission/by-backend/<backend>/ so evaluate_admission's cap can fire.
    locks = None
    held_slots_by_backend: dict[str, int] | None = None
    backend_key = str(backend) if backend else None
    try:
        locks = locks_root(config.orchestrator_root)
        if backend_key and policy.per_backend_local_cap > 0:
            held_slots_by_backend = {
                backend_key: count_held_backend_slots(locks, backend_key, policy.per_backend_local_cap)
            }
        elif backend_key:
            held_slots_by_backend = {backend_key: 0}
    except Exception:  # noqa: BLE001 — ledger read failure must not brick admission
        if backend_key:
            held_slots_by_backend = {backend_key: 0}

    decision = evaluate_admission(
        resources,
        cost_class,
        policy,
        held_slots=0,
        backend=backend_key,
        held_slots_by_backend=held_slots_by_backend,
    )
    if decision.decision != "allow":
        if policy.enforcement == "warn_only":
            return True, f"warn_only: would {decision.decision} ({decision.reason})"
        # Preserve evaluate_admission's reason (names saturated backend on cap).
        return False, decision.reason
    width = derive_width(resources, policy, cost_class)
    # D5 post-crash breaker: >=2 lanes active in the 6h before this boot =>
    # resume at width 1 regardless of derived width (marker-persisted; reset
    # via admission_override on a dispatch surface).
    cap, cap_reason = crash_breaker_width_cap(config.orchestrator_root, config.task_ref, resources.boot_time)
    if cap is not None and cap < width:
        width = cap
    try:
        if locks is None:
            locks = locks_root(config.orchestrator_root)
        slot = acquire_heavy_slot(locks, width)
    except Exception as exc:  # noqa: BLE001 — a slot-registry failure must not brick the worker
        return True, f"slot registry unavailable ({exc})"
    if slot is None:
        if policy.enforcement == "warn_only":
            return True, "warn_only: heavy slots full"
        return False, "all heavy slots busy"

    # Per-backend local slot (IN ADDITION to class-wide). TOCTOU-safe gate: the
    # evaluate_admission count can race; flock is the real concurrency boundary.
    if backend_key and policy.per_backend_local_cap > 0:
        try:
            backend_slot = acquire_backend_local_slot(locks, backend_key, policy.per_backend_local_cap)
        except Exception as exc:  # noqa: BLE001 — registry failure must not brick the worker
            _release_heavy_slot(slot[0], slot[1])
            return True, f"slot registry unavailable ({exc})"
        if backend_slot is None:
            _release_heavy_slot(slot[0], slot[1])
            if policy.enforcement == "warn_only":
                return True, f"warn_only: backend {backend_key} local cap full"
            return (
                False,
                f"backend {backend_key} at local concurrency cap (held, cap {policy.per_backend_local_cap})",
            )
        bind_backend_slot_to_class(slot[0], backend_slot[0], backend_slot[1])

    _HELD_SLOT_INDEX, _HELD_SLOT_FD = slot
    return True, f"acquired slot {slot[0]} of width {width}"


def _admission_defer_sleep_seconds(run_ctx: WorkerRunContext) -> float:
    """Return a bounded wait for a lease-backed admission defer.

    A remote lease expiry is useful pacing information, but it is not a
    promise that the lane will be available at that exact instant. Keep the
    wait bounded by a small multiple of the normal poll interval so a stale or
    malformed expiry cannot create an unbounded dormant spell.
    """
    try:
        poll_interval = max(0.0, float(run_ctx.config.poll_interval))
    except (TypeError, ValueError):
        poll_interval = 0.0
    cap = max(1.0, poll_interval * ADMISSION_DEFER_SLEEP_POLL_MULTIPLIER)
    expiry = run_ctx.admission_defer_expiry_epoch
    if isinstance(expiry, int) and not isinstance(expiry, bool):
        remaining = float(expiry) - time.time()
        if remaining > 0:
            return min(cap, remaining)
    return max(1.0, poll_interval)


def _stop_for_admission_defer_breaker(run_ctx: WorkerRunContext) -> int:
    """Latch one typed blocker after repeated identical admission deferrals."""
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    config = run_ctx.config
    reason = str(run_ctx.admission_defer_reason or "unknown").strip() or "unknown"
    streak = max(1, int(run_ctx.admission_defer_streak or 0))
    expiry = run_ctx.admission_defer_expiry_epoch
    expiry_text = str(expiry) if isinstance(expiry, int) and not isinstance(expiry, bool) else "unknown"
    summary = (
        f"{admission_defer_summary(run_ctx.backend, reason)} "
        f"Admission-defer breaker opened after {streak} consecutive deferrals; "
        f"lease expiry epoch={expiry_text}."
    )
    if not run_ctx.admission_defer_blocker_tripped:
        run_ctx.admission_defer_blocker_tripped = True
        _record_token_budget_blocker(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            blocker_id=f"admission_deferred_{config.lane_id}",
            description=(
                f"lane={config.lane_id}: admission_deferred breaker open after {streak} consecutive "
                f"deferrals from backend {run_ctx.backend} ({reason}); lease expiry epoch={expiry_text}. "
                "Wait for VM admission capacity or release the conflicting lane lease, then restart the worker."
            ),
        )
    _write_worker_status(
        run_ctx.state_dir,
        config.lane_id,
        task_ref=config.task_ref,
        session=config.session,
        worktree_path=config.worktree_path,
        state="admission_deferred_breaker_open",
        summary=summary,
        failure_stage="execute",
        cycle=run_ctx.cycle,
        handoff_action="needs_guidance",
        attention_required=True,
    )
    if not config.dry_run:
        _record_terminal_outcome(
            orchestrator_root=config.orchestrator_root,
            task_ref=config.task_ref,
            lane_id=config.lane_id,
            session=config.session,
            summary=summary,
            outcome="admission_deferred",
        )
    run_ctx.log(
        "WARNING",
        WorkerEventName.DAEMON_STOP,
        reason="admission_deferred_breaker_open",
        backend=run_ctx.backend,
        defer_reason=reason,
        defer_streak=streak,
        lease_expiry_epoch=expiry,
    )
    return 1


def worker_loop(config: WorkerConfig, lock: WorkerLock | None = None) -> int:
    """Main daemon loop.  Accepts a fully-populated WorkerConfig.

    To call from keyword arguments use the ``worker_loop_from_kwargs`` adapter.
    Returns 0 on clean handoff, 1 on failure.
    """
    from workbay_handoff_mcp.enums import WorkerEventName  # noqa: PLC0415

    from workbay_orchestrator_mcp.orchestration.daemon_startup import (  # noqa: PLC0415
        emit_daemon_startup_warning,
    )
    from workbay_orchestrator_mcp.orchestration.remote_exec_mode import RemoteExecModeError

    try:
        _is_detached_pass_begin(config)
    except RemoteExecModeError as exc:
        print(
            json.dumps({"outcome": "dispatch_refused", "failure_reason": exc.code, "error": str(exc)}), file=sys.stderr
        )
        return 1
    run_ctx, dormant_state = _setup_worker_run(config)
    cfg = run_ctx.config
    dispatch_breaker.consume_reset_env(cfg.orchestrator_root, os.environ)
    admitted, admission_reason = _acquire_worker_heavy_slot(cfg)
    if not admitted:
        run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason=f"admission_deferred: {admission_reason}")
        _record_terminal_outcome(
            orchestrator_root=cfg.orchestrator_root,
            task_ref=cfg.task_ref,
            lane_id=cfg.lane_id,
            session=cfg.session,
            summary=f"Worker admission deferred at spawn: {admission_reason}",
            outcome="admission_deferred",
        )
        return 1
    emit_daemon_startup_warning("worker", poll_interval=cfg.poll_interval)
    single_pass = cfg.single_pass
    handoff_retry_count = 0
    dormant_polls = 0
    while True:
        if lock is not None:
            lock.refresh_heartbeat()
        if _supervisor_reparented(cfg):
            return _stop_for_orphan(run_ctx)
        if _shutdown_requested:
            run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason="sigterm")
            if dormant_state != "waiting" and run_ctx.handoff_exit != 0:
                _record_terminal_outcome(
                    orchestrator_root=cfg.orchestrator_root,
                    task_ref=cfg.task_ref,
                    lane_id=cfg.lane_id,
                    session=cfg.session,
                    summary="Worker daemon stopped before completing a lane handoff.",
                    outcome="stopped",
                )
            return 0
        if _handoff_rejection_is_terminal(run_ctx.state_dir, cfg.lane_id):
            run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason="handoff_rejected")
            return 1
        exit_code, dormant_state, handoff_retry_count = _handle_handoff_retry_path(
            run_ctx, dormant_state, handoff_retry_count
        )
        if exit_code is not None:
            if exit_code == -1:
                # -1 is the continue-sentinel, not a POSIX signal death. Only a
                # confirmed handoff_failed retry may enter the dormant-TTL path;
                # signal-kill is classified separately and must not reap.
                if dormant_state == "handoff_failed":
                    dormant_state, _should_wake, dormant_polls, should_stop = _handle_dormant_state(
                        run_ctx, "handoff_failed", dormant_state, dormant_polls
                    )
                    if should_stop:
                        return _stop_for_dormancy_deadline(run_ctx)
                # TODO(internal): Pull-based poll -- see packages/mcp-workbay-orchestrator/docs/reworks/event-driven-daemon-design-note.md
                _poll_sleep(cfg.poll_interval)
                continue
            return exit_code
        lane_state = _poll_phase(run_ctx)
        if lane_state is None:
            if single_pass:
                return 1
            if run_ctx.consecutive_poll_errors >= POLL_ERROR_CEILING:
                last_error = run_ctx.last_poll_error or "poll_lane_state failed"
                summary = f"Worker stopped after {POLL_ERROR_CEILING} consecutive poll errors: {last_error}"
                run_ctx.log(
                    "ERROR",
                    WorkerEventName.POLL_ERROR,
                    error=last_error,
                    reason=POLL_ERROR_CEILING_REASON,
                )
                _write_worker_status(
                    run_ctx.state_dir,
                    cfg.lane_id,
                    task_ref=cfg.task_ref,
                    session=cfg.session,
                    worktree_path=cfg.worktree_path,
                    state=POLL_ERROR_CEILING_REASON,
                    summary=summary,
                    attention_required=True,
                )
                _record_terminal_outcome(
                    orchestrator_root=cfg.orchestrator_root,
                    task_ref=cfg.task_ref,
                    lane_id=cfg.lane_id,
                    session=cfg.session,
                    summary=summary,
                    outcome=POLL_ERROR_CEILING_REASON,
                )
                _release_worker_heavy_slot()
                return 1
            # F1: poll_error is not lane expiry. _poll_phase already logged
            # POLL_ERROR_SKIP_REASON; skip this cycle without advancing TTL.
            # TODO(internal): Pull-based poll -- see packages/mcp-workbay-orchestrator/docs/reworks/event-driven-daemon-design-note.md
            _poll_sleep(cfg.poll_interval)
            continue
        # Reap only after a completed ordinary poll; recovery and failed polls
        # must keep their subprocess and durable-artifact behavior isolated.
        _remote_sandbox_reap_maintenance(run_ctx)
        _state_reclaimer_n3_maintenance(run_ctx)
        dormant_state, should_wake, dormant_polls, should_stop = _handle_dormant_state(
            run_ctx, lane_state, dormant_state, dormant_polls
        )
        if should_stop:
            return _stop_for_dormancy_deadline(run_ctx)
        if not should_wake:
            if single_pass:
                if lane_state == "idle":
                    # internal S1: an empty inbox is a typed no-work
                    # outcome, never exit 0 — the coordinator must be able to
                    # distinguish "did the slice" from "found nothing and quit".
                    # S1-A-005: a dry_run pass must not write a real worker_reports
                    # row, so skip the terminal-outcome DB write under dry_run.
                    # HARM-A-006: use the canonical 'no_actionable_work' name shared
                    # with worker_start / run_offload_pass, not the legacy 'no_work'.
                    if not cfg.dry_run:
                        _record_terminal_outcome(
                            orchestrator_root=cfg.orchestrator_root,
                            task_ref=cfg.task_ref,
                            lane_id=cfg.lane_id,
                            session=cfg.session,
                            summary=(
                                "Single-pass worker found no actionable lane work "
                                "(no open brief); exiting with typed no-work outcome."
                            ),
                            outcome="no_actionable_work",
                        )
                    return _NO_WORK_EXIT
                return 0
            # TODO(internal): Pull-based poll -- see packages/mcp-workbay-orchestrator/docs/reworks/event-driven-daemon-design-note.md
            _poll_sleep(cfg.poll_interval)
            continue
        run_ctx.final_result_path = None
        run_ctx.reset_for_new_cycle()
        run_ctx.last_findings = []
        run_ctx.prev_finding_ids = set()
        run_ctx.review_receipt_pass_id = None
        early_exit = _run_worker_cycles(run_ctx, single_pass)
        if _supervisor_reparented(cfg):
            # Supervisor died during execute/review/verify/handoff. The orphan
            # stop overrides a merge-ready handoff_exit so single-pass cannot
            # look like a clean completion, and continuous mode does not sleep.
            return _stop_for_orphan(run_ctx)
        if single_pass:
            return run_ctx.handoff_exit if early_exit is None else early_exit
        if run_ctx.checkpoint_failed:
            # Preserve failure is an open circuit.  Continuing would feed the
            # same dirty tree to the next dispatch and recreate the refusal /
            # retry / parked-lane deadlock this checkpoint path exists to break.
            run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason="checkpoint_failed")
            return 1
        if _handoff_rejection_is_terminal(run_ctx.state_dir, cfg.lane_id):
            run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason="handoff_rejected")
            return 1
        if run_ctx.token_budget_tripped:
            # Open-circuit: a tripped per-lane token budget stops the daemon in
            # continuous mode too, instead of re-tripping every poll and spamming
            # duplicate blockers (Release It! 5.2 open circuit = stop, inspectable).
            run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason="token_budget_exceeded")
            return run_ctx.handoff_exit
        if run_ctx.dispatch_breaker_failure_class == "configuration":
            # Configuration failures cannot heal on the next poll. Latch the
            # operator blocker and stop this daemon so the backend is not hit
            # every poll interval while its durable breaker remains open.
            if not run_ctx.dispatch_breaker_blocker_tripped:
                run_ctx.dispatch_breaker_blocker_tripped = True
                _record_token_budget_blocker(
                    orchestrator_root=cfg.orchestrator_root,
                    task_ref=cfg.task_ref,
                    lane_id=cfg.lane_id,
                    description=(
                        f"Dispatch breaker for backend {run_ctx.backend} is open after a configuration failure. "
                        "Fix the backend configuration, then restart with "
                        "WORKBAY_DISPATCH_BREAKER_RESET set to this backend id."
                    ),
                )
            run_ctx.log("INFO", WorkerEventName.DAEMON_STOP, reason="dispatch_breaker_configuration_open")
            return 1
        if run_ctx.admission_defer_reason:
            if run_ctx.admission_defer_streak >= ADMISSION_DEFER_BREAKER_THRESHOLD:
                return _stop_for_admission_defer_breaker(run_ctx)
            defer_sleep = _admission_defer_sleep_seconds(run_ctx)
            run_ctx.log(
                "INFO",
                WorkerEventName.POLL_SLEEP,
                interval=defer_sleep,
                reason="admission_deferred",
                defer_reason=run_ctx.admission_defer_reason,
                lease_expiry_epoch=run_ctx.admission_defer_expiry_epoch,
                defer_streak=run_ctx.admission_defer_streak,
            )
            _poll_sleep(defer_sleep)
            continue
        run_ctx.log("INFO", WorkerEventName.POLL_SLEEP, interval=cfg.poll_interval)
        # TODO(internal): Pull-based poll -- see packages/mcp-workbay-orchestrator/docs/reworks/event-driven-daemon-design-note.md
        _poll_sleep(cfg.poll_interval)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Worker daemon: poll, implement, review, verify, handoff.")
    parser.add_argument(
        "--native-validation-config",
        type=Path,
        default=None,
        help="Coordinator-held full40377 config@1 outside candidate roots.",
    )
    parser.add_argument(
        "--native-validation-digest", default=None, help="Independently held SHA-256 of native config bytes."
    )
    parser.add_argument("--orchestrator-root", required=True, help="Absolute path to the monorepo root.")
    parser.add_argument("--task-ref", required=True, help="MCP task reference (e.g. example-multi-lane-task).")
    parser.add_argument("--lane-id", required=True, help="Lane identifier (e.g. domain).")
    parser.add_argument("--session", default=None, help="MCP session. Defaults to <task>-<lane>.")
    parser.add_argument("--worktree-path", required=True, help="Absolute path to the lane worktree.")
    parser.add_argument(
        "--max-review-cycles", type=int, default=3, help="Max review/fix cycles before declaring blocked (default: 3)."
    )
    parser.add_argument(
        "--max-repeated-state",
        type=int,
        default=2,
        help="Stop after this many consecutive identical review cycles (default: 2).",
    )
    parser.add_argument("--poll-interval", type=int, default=30, help="Seconds between poll cycles (default: 30).")
    parser.add_argument(
        "--dormant-poll-deadline",
        type=int,
        default=_DEFAULT_DORMANT_POLL_DEADLINE,
        help=(
            "Dormant TTL in consecutive non-actionable polls; reap only after a "
            "confirmed age probe "
            f"(default: {_DEFAULT_DORMANT_POLL_DEADLINE}; <=0 disables only this poll-derived bound). "
            "--dormant-max-wall-clock-seconds remains active when positive; set both flags to 0 to disable all "
            "dormancy bounding."
        ),
    )
    parser.add_argument(
        "--dormant-max-wall-clock-seconds",
        type=int,
        default=_DEFAULT_DORMANT_MAX_WALL_CLOCK_SECONDS,
        help=(
            "Absolute dormant TTL in seconds beside the consecutive-poll deadline "
            f"(default: {_DEFAULT_DORMANT_MAX_WALL_CLOCK_SECONDS}; <=0 disables only this ceiling). "
            "--dormant-poll-deadline remains active when positive; set both flags to 0 to disable all dormancy "
            "bounding."
        ),
    )
    parser.add_argument(
        "--supervisor-pid",
        type=int,
        default=None,
        help="Managed supervisor PID. Omit for an independently started daemon.",
    )
    parser.add_argument("--single-pass", action="store_true", help="Run one cycle and exit instead of looping.")
    parser.add_argument(
        "--backend", default="codex-cli", choices=BACKEND_CHOICES, help="Execution backend to use (default: codex-cli)."
    )
    parser.add_argument(
        "--session-mode",
        default="fresh_turn",
        choices=SESSION_MODE_CHOICES,
        help="Use a fresh backend session per turn, or preserve continuity within this lane only.",
    )
    parser.add_argument(
        "--reasoning-effort",
        default="inherit",
        choices=WORKER_REASONING_EFFORT_CHOICES,
        help="Worker reasoning mode: inherit existing defaults, auto-tune per cycle, or force a specific effort.",
    )
    parser.add_argument("--codex-bin", default=None, help="Explicit path to the codex binary.")
    parser.add_argument("--codex-args", default=None, help="Extra args for codex exec (space-separated).")
    parser.add_argument("--grok-bin", default=None, help="Explicit path to the grok binary.")
    parser.add_argument("--grok-args", default=None, help="Extra args for grok exec (space-separated).")
    parser.add_argument("--model", default=None, help="Explicit model to use.")
    parser.add_argument(
        "--speed",
        default=None,
        choices=("standard", "fast"),
        help="Codex-remote service speed: standard or fast (default: unset).",
    )
    parser.add_argument(
        "--tier",
        default=None,
        choices=("senior", "junior"),
        help="Codex model tier: senior or junior (default: unset).",
    )
    parser.add_argument(
        "--token-budget",
        type=int,
        default=None,
        help="Optional per-lane token budget enforced at cycle boundaries (default: off).",
    )
    parser.add_argument(
        "--adapter-max-turns",
        "--grok-max-turns",
        dest="adapter_max_turns",
        type=int,
        default=None,
        help="Per-invocation adapter turn cap (derived from --token-budget when unset; --grok-max-turns is deprecated).",
    )
    parser.add_argument(
        "--adapter-timeout",
        "--grok-timeout",
        dest="adapter_timeout",
        type=int,
        default=None,
        help="Per-invocation adapter wall-clock timeout seconds (derived from --token-budget when unset; --grok-timeout is deprecated).",
    )
    parser.add_argument("--dry-run", action="store_true", help="Skip Codex execution and simulate results.")
    parser.add_argument(
        "--test-cmd",
        default=None,
        help=(
            "Off-box self-verify command. A held or cleared lane-row value "
            "overrides this each cycle; the flag is used only when the row "
            "has no value."
        ),
    )
    parser.add_argument("--capability-receipt-id", default=None, help="Explicit capability receipt for remote turns.")
    parser.add_argument(
        "--capability-config-digest", default=None, help="Worker configuration digest bound to the receipt."
    )
    parser.add_argument("--pass-id", default=None, help="Pass identity bound to the capability receipt.")
    parser.add_argument("--dispatch-id", default=None, help="Dispatch identity bound to the capability receipt.")
    return parser.parse_args()


def _route_cli_cycle_bounds(
    backend: str,
    adapter_max_turns: int | None,
    adapter_timeout: int | None,
) -> tuple[int | None, int | None, int | None]:
    """Route harness-agnostic CLI bounds to capability-specific config fields."""
    if backend_supports_adapter_timeout_bounds(backend):
        return None, None, adapter_timeout
    # The surviving grok fields mean the grok-family cycle bounds here. For an
    # unbounded backend, grok_timeout remains an explicit self-verify deadline.
    return adapter_max_turns, adapter_timeout, None


def main() -> int:
    args = _parse_args()

    orchestrator_root = Path(args.orchestrator_root).expanduser().resolve()
    worktree_path = Path(args.worktree_path).expanduser().resolve()
    session = args.session or f"{args.task_ref}-{args.lane_id}"
    state_dir = orchestrator_root / ".task-state"
    codex_args = args.codex_args.split() if args.codex_args else None
    grok_args = args.grok_args.split() if args.grok_args else None
    grok_max_turns, grok_timeout, adapter_timeout = _route_cli_cycle_bounds(
        args.backend,
        args.adapter_max_turns,
        args.adapter_timeout,
    )

    # Ensure SCRIPT_DIR is on sys.path so lazy imports work
    if str(SCRIPT_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPT_DIR))

    from workbay_orchestrator_mcp.orchestration.remote_exec_mode import RemoteExecModeError, resolve_remote_exec_mode

    try:
        resolve_remote_exec_mode(args.backend, repo_root=orchestrator_root)
    except RemoteExecModeError as exc:
        print(
            json.dumps({"outcome": "dispatch_refused", "failure_reason": exc.code, "error": str(exc)}), file=sys.stderr
        )
        return 1
    # Per-lane exclusive lock
    lock = WorkerLock(args.lane_id, state_dir)
    if not lock.acquire():
        print(f"Another worker daemon is already running for lane '{args.lane_id}'.", file=sys.stderr)
        return 1

    signal.signal(signal.SIGTERM, _handle_sigterm)
    try:
        config = WorkerConfig(
            orchestrator_root=orchestrator_root,
            task_ref=args.task_ref,
            lane_id=args.lane_id,
            session=session,
            worktree_path=worktree_path,
            max_review_cycles=args.max_review_cycles,
            max_repeated_state=args.max_repeated_state,
            poll_interval=args.poll_interval,
            dormant_poll_deadline=args.dormant_poll_deadline,
            dormant_max_wall_clock_seconds=args.dormant_max_wall_clock_seconds,
            single_pass=args.single_pass,
            backend=args.backend,
            session_mode=args.session_mode,
            reasoning_effort=args.reasoning_effort,
            model=args.model,
            speed=args.speed,
            tier=args.tier,
            codex_bin=args.codex_bin,
            codex_args=codex_args,
            grok_bin=args.grok_bin,
            grok_args=grok_args,
            grok_max_turns=grok_max_turns,
            grok_timeout=grok_timeout,
            adapter_timeout=adapter_timeout,
            dry_run=args.dry_run,
            token_budget=args.token_budget,
            test_cmd=args.test_cmd,
            supervisor_pid=args.supervisor_pid,
            capability_receipt_id=args.capability_receipt_id,
            capability_config_digest=args.capability_config_digest,
            pass_id=args.pass_id,
            dispatch_id=args.dispatch_id,
            native_validation_config=args.native_validation_config,
            native_validation_digest=args.native_validation_digest,
        )
        config = _resolve_grok_cycle_bounds(config)
        return worker_loop(config, lock)
    finally:
        lock.release()


if __name__ == "__main__":
    sys.exit(main())
