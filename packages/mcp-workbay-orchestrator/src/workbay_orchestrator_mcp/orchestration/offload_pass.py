"""Synchronous offload pass engine (internal S2).

Carves the worker daemon's single-pass internals into a synchronous,
outcome-typed engine: one call validates the lane is actionable, runs the
bounded execute→review→fix loop, enforces a commit gate between execute and
review (review never sees a dirty tree), and returns a typed outcome enum —
never a bare ok/exit-0 the caller has to guess about.

Contract highlights (task plan `internal`):
- Mandatory positive ``token_budget`` and ``timeout_seconds``; the MCP layer
  refuses un-bounded calls before any spend and the engine re-asserts.
- Budget enforcement is fail-closed and three-point: pre-turn admission,
  backend turn bound where supported, post-turn reconciliation. A budgeted
  turn that reports no token usage is a typed ``error``, never
  warn-and-continue.
- ``timeout`` / ``error`` outcomes never re-execute inside the engine;
  recovery is a new explicit dispatch (idempotent on ``dispatch_id``).
- Dirty implementation-lane execute output is checkpointed
  (``wip(offload): <lane_id> checkpoint <n>``); review-lane output stays
  uncommitted so review findings cannot land as implementation work.
- Pass state persists in ``<state_dir>/offload-pass-<pass_id>.json`` so a
  disconnected client can recover the outcome via ``await_offload_pass``.
"""

from __future__ import annotations

import contextlib
import copy
import fcntl
import hashlib
import html
import json
import logging
import math
import os
import random
import re
import shlex
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Iterable, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
from dataclasses import field as dataclass_field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from enum import StrEnum
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Callable, NamedTuple

from workbay_protocol import reasoning_effort as model_routing

if TYPE_CHECKING:
    from .review_cycle_dispatch import ValidationGateResult
    from .review_loop_fsm import ExecutableCounterexample
    from .validation_gate_bridge import ValidationReviewController

logger = logging.getLogger(__name__)

_PROCESS_OWNED_ACCEPTANCE_STATUSES = ("admitted", "submitted")
_ACTIVE_PRODUCTION_HISTORY: ContextVar[Any] = ContextVar("offload_production_history", default=None)

_ACTIVE_OFFLOAD_PASS_SWEEP_STATE: ContextVar[dict[str, Any] | None] = ContextVar(
    "active_offload_pass_sweep_state",
    default=None,
)
_ACTIVE_DETACHED_JOB_ID: ContextVar[str | None] = ContextVar("active_detached_job_id", default=None)
_ACTIVE_DETACHED_CHECKPOINT_PASS: ContextVar[tuple[Path, str] | None] = ContextVar(
    "active_detached_checkpoint_pass", default=None
)
_ACTIVE_COMPLETION_DEADLINE: ContextVar[float | None] = ContextVar("completion_deadline", default=None)
_COMPLETION_MARGIN_SECONDS = 30.0


class CompletionDeadlineExceeded(TimeoutError):
    """RES-13 lexicons/engineering.md:124: overdue completion stays retryable."""

    reason = "completion_deadline_exceeded"

    def __init__(self) -> None:
        super().__init__(self.reason)


def completion_timeout_seconds(pass_state: dict[str, Any]) -> float:
    """Bound status (30s), collection (300s), engine, and cleanup margin."""
    config = pass_state.get("completion_config")
    value = config.get("timeout_seconds", 60.0) if isinstance(config, dict) else 60.0
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError("completion timeout_seconds must be finite and positive")
    return 30.0 + 300.0 + float(value) + _COMPLETION_MARGIN_SECONDS


def _completion_remaining() -> float:
    deadline = _ACTIVE_COMPLETION_DEADLINE.get()
    if deadline is None:
        return float("inf")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise CompletionDeadlineExceeded()
    return remaining


from workbay_handoff_mcp.bounded_call import run_with_daemon_timeout
from workbay_handoff_mcp.runtime import get_runtime_config
from workbay_handoff_mcp.shared_schema import connect_handoff_db
from workbay_handoff_mcp.shared_write_context import assert_no_write_lock_held
from workbay_protocol.lifecycle_coordination import LifecycleLease, LifecycleLeaseTimeout, LifecycleOwnershipError
from workbay_protocol.review_impact import is_blocking

from workbay_orchestrator_mcp.lanes import BRIEF_ACK_SUCCESS_OUTCOMES
from workbay_orchestrator_mcp.lanes_support import TERMINAL_LANE_STATUSES
from workbay_orchestrator_mcp.orchestration import remote_job_ledger
from workbay_orchestrator_mcp.orchestration.backend_adapter import BackendResult
from workbay_orchestrator_mcp.orchestration.backend_registry import (
    BACKENDS,
    COST_REMOTE,
    backend_supports_adapter_timeout_bounds,
    backend_supports_token_budget_cycle_bounds,
    backend_supports_token_telemetry,
    cost_class_for_backend,
    token_telemetry_presentation_for_backend,
    token_telemetry_total_key_for_backend,
)
from workbay_orchestrator_mcp.orchestration.grok_lane_config import (
    ENGINE_GIT_IDENTITY as _ENGINE_GIT_IDENTITY,
)
from workbay_orchestrator_mcp.orchestration.lane_context_packet import lookup_related_prior
from workbay_orchestrator_mcp.orchestration.lane_lifecycle_contracts import RemoteJobIdentity
from workbay_orchestrator_mcp.orchestration.lane_publication_fence import (
    LanePassPublicationRefused,
    lane_publication_lease,
)
from workbay_orchestrator_mcp.orchestration.offload_pass_index import (
    lane_pass_records,
    record_pass_id,
)
from workbay_orchestrator_mcp.orchestration.offload_preflight import (
    TOKEN_BUDGET_BELOW_FLOOR_PREFIX,
    OffloadPreflightError,
    check_disk_headroom,
    ensure_lane_manifest_for_offload,
)
from workbay_orchestrator_mcp.orchestration.offload_profiles import OFFLOAD_AGENT_PROFILES
from workbay_orchestrator_mcp.orchestration.remote_agent_root import resolve_remote_agent_root
from workbay_orchestrator_mcp.orchestration.remote_job_ledger import (
    RemoteCompletionDeferred,
    RemoteJobLedger,
    RemoteJobLedgerError,
    plan_review_failure,
)
from workbay_orchestrator_mcp.orchestration.remote_phase_budget import RemotePhaseBudget
from workbay_orchestrator_mcp.orchestration.stop_reasons import (
    SALVAGE_STOP_REASONS as _SALVAGE_STOP_REASONS,
)
from workbay_orchestrator_mcp.orchestration.stop_reasons import (
    STOP_REASONS_CHECKPOINT as _STOP_REASONS_CHECKPOINT,
)
from workbay_orchestrator_mcp.orchestration.stop_reasons import admission_defer_summary
from workbay_orchestrator_mcp.orchestration.transport_ref import is_transport_ref


class OffloadOutcome(StrEnum):
    """Canonical terminal and progress outcomes produced by one offload pass."""

    HANDOFF_READY = "handoff_ready"
    # implementation note R3: clean review lane with a parseable findings block harvested.
    REVIEW_COMPLETE = "review_complete"
    # internal: routing persisted for a junior-to-senior switch.
    ESCALATED = "escalated"
    NEEDS_GUIDANCE = "needs_guidance"
    RATE_LIMITED = "rate_limited"
    TRANSPORT_FAILURE = "transport_failure"
    # Green self-verified committed work without a genuine worker question.
    COMPLETED_UNREVIEWED = "completed_unreviewed"
    NO_ACTIONABLE_WORK = "no_actionable_work"
    UNCOMMITTED_WORK = "uncommitted_work"
    TOKEN_BUDGET_EXCEEDED = "token_budget_exceeded"
    TIMEOUT = "timeout"
    ERROR = "error"
    STILL_RUNNING = "still_running"
    LANE_NOT_FOUND = "lane_not_found"
    SELF_VERIFY_FAILED = "self_verify_failed"
    SELF_VERIFY_INCONCLUSIVE = "self_verify_inconclusive"
    COMPOSER_VIOLATION_QUARANTINED = "composer_violation_quarantined"
    CHECKPOINT = "checkpoint"
    SERVER_STALE_RESTART_REQUIRED = "server_stale_restart_required"
    REMOTE_JOB_PENDING = "remote_job_pending"
    ADMISSION_DEFERRED = "admission_deferred"
    ADMISSION_REFUSED = "admission_refused"
    DISPATCH_REFUSED = "dispatch_refused"
    REMOTE_REQUIRED = "remote_required"
    WORKTREE_UNRECOVERABLE = "worktree_unrecoverable"
    WORKTREE_CLAIM_HELD = "worktree_claim_held"
    CEREMONY_FAILED = "ceremony_failed"
    REVIEW_INCOMPLETE = "review_incomplete"
    VERIFICATION_FAILED = "verification_failed"
    VERIFICATION_SKIPPED = "verification_skipped"
    VERIFICATION_HARNESS_ERROR = "verification_harness_error"
    GUIDANCE_CONTRACT_INVALID = "guidance_contract_invalid"


PASS_OUTCOMES = frozenset(outcome.value for outcome in OffloadOutcome)

# Canonical completed-pass products are shared with the lane brief-ack gate.
# Keep this compatibility name as an alias rather than a second hand-maintained
# outcome set; new success outcomes must update the canonical set in ``lanes``.
PASS_SUCCESS_OUTCOMES = BRIEF_ACK_SUCCESS_OUTCOMES

_SELF_VERIFY_PASS_GATE_STATUSES = frozenset({"passed", "skipped"})


def __getattr__(name: str) -> Any:
    """Build the legacy presentation view from registry-owned capabilities."""
    if name != "_TOKEN_TELEMETRY_BACKEND_PRESENTATION":
        raise AttributeError(name)
    return {
        backend_name: (
            {
                "usage_source": presentation.usage_source,
                "total_key": presentation.total_key,
                "pending_reason": presentation.pending_reason,
            }
            if (presentation := spec.capabilities.token_telemetry_presentation) is not None
            and presentation.usage_source is not None
            else None
        )
        for backend_name, spec in BACKENDS.items()
    }


def _build_token_telemetry_payload(
    run_ctx: Any,
    *,
    backend: str,
    lane_id: str,
    token_budget: int,
    token_telemetry_supported: bool,
) -> dict[str, Any]:
    """Build pass-end token telemetry from observations and backend presentation."""
    cumulative = int(getattr(run_ctx, "cumulative_tokens", 0) or 0)
    main_tokens: dict[str, Any] | None = None
    try:
        from workbay_orchestrator_mcp.orchestration.main_agent_tokens import (  # noqa: PLC0415
            read_main_agent_turn_tokens,
        )

        main_tokens = read_main_agent_turn_tokens()
    except Exception:  # noqa: BLE001 — degrade loudly via unavailable line
        main_tokens = None

    resolved_backend = str(getattr(run_ctx, "backend", None) or backend)
    resolved_telemetry_supported = (
        token_telemetry_supported
        if resolved_backend == str(backend)
        else backend_supports_token_telemetry(resolved_backend)
    )
    presentation = None if resolved_telemetry_supported else token_telemetry_presentation_for_backend(resolved_backend)
    effective_telemetry_supported = resolved_telemetry_supported or (
        cumulative > 0 and (presentation is None or presentation.usage_source is None)
    )
    subagents: list[dict[str, Any]] = []
    if effective_telemetry_supported:
        if cumulative > 0:
            subagents.append(
                {
                    "lane_id": lane_id,
                    "usage_source": "observed",
                    "total_tokens": cumulative,
                }
            )
        else:
            subagents.append(
                {
                    "lane_id": lane_id,
                    "usage_source": None,
                    "total_tokens": None,
                    "reason": "unavailable",
                }
            )
        usage_source_label = "observed" if cumulative > 0 else "unavailable"
    elif presentation is not None and presentation.usage_source is not None:
        if cumulative > 0:
            subagents.append(
                {
                    "lane_id": lane_id,
                    "usage_source": presentation.usage_source,
                    "total_tokens": cumulative,
                }
            )
            usage_source_label = presentation.usage_source
        else:
            subagents.append(
                {
                    "lane_id": lane_id,
                    "usage_source": presentation.usage_source,
                    "total_tokens": None,
                    "reason": presentation.pending_reason,
                }
            )
            usage_source_label = "unavailable"
    else:
        subagents.append(
            {
                "lane_id": lane_id,
                "usage_source": None,
                "total_tokens": None,
                "reason": "unavailable",
            }
        )
        usage_source_label = "unavailable"

    try:
        from workbay_orchestrator_mcp.orchestration.turn_summary import (  # noqa: PLC0415
            render_turn_token_summary,
        )

        summary = render_turn_token_summary(main_tokens, subagents)
    except Exception:  # noqa: BLE001 — summary is additive; never fail the pass
        lane_ids = [str(entry.get("lane_id") or "unknown") for entry in subagents]
        fallback_lines = ["main-agent: unavailable"] + [f"subagent {lid}: unavailable" for lid in lane_ids]
        summary = {
            "text": "\n".join(fallback_lines),
            "lines": fallback_lines,
            "main_agent_available": False,
            "observed_total": 0,
            "grok_context_approx_total": 0,
            "total_tokens_by_usage_source": {},
            "unavailable_lanes": lane_ids,
        }

    tokens: dict[str, Any] = {
        "token_budget": token_budget,
        "token_telemetry": effective_telemetry_supported,
        "usage_source": usage_source_label,
        "summary": summary,
        "summary_text": summary.get("text") if isinstance(summary, dict) else str(summary),
    }
    if effective_telemetry_supported:
        tokens["cumulative_total"] = cumulative
    else:
        tokens["cumulative_total"] = None
        if presentation is not None and presentation.total_key is not None and cumulative > 0:
            tokens[presentation.total_key] = cumulative
    return tokens


def _pass_ok_from_outcome_and_self_verify_gate(outcome: str, self_verify_gate: str) -> bool:
    """Return the lane ``ok`` flag only for a successful, verified pass."""
    return outcome in PASS_SUCCESS_OUTCOMES and self_verify_gate in _SELF_VERIFY_PASS_GATE_STATUSES


# Candidate names intersected with PASS_OUTCOMES so a retired member cannot
# linger as a dead attach site (`no_tests_executed` is not live; the live
# equivalent is `self_verify_inconclusive`).
_FAILURE_PRIOR_ART_OUTCOME_CANDIDATES = frozenset(
    {
        "needs_guidance",
        "error",
        "transport_failure",
        "timeout",
        "self_verify_failed",
        "self_verify_inconclusive",
        "uncommitted_work",
        "rate_limited",
        "token_budget_exceeded",
    }
)
FAILURE_PRIOR_ART_OUTCOMES = frozenset(_FAILURE_PRIOR_ART_OUTCOME_CANDIDATES & PASS_OUTCOMES)

# Advisory lookup is optional context. A short bound keeps a hung embedding
# provider from stalling pass publish; the handoff package owns the shared
# abandonable daemon-call helper used by both paths.
FAILURE_PRIOR_ART_LOOKUP_TIMEOUT_SECONDS = 5.0
FAILURE_PRIOR_ART_QUERY_FRAGMENT_CHARS = 300
_FAILURE_PRIOR_ART_FRAGMENT_KEYS = ("description", "summary", "title", "text")
_FAILURE_PRIOR_ART_ERROR_PAYLOAD = {
    "status": "error",
    "results": [],
    "note": "related_prior:error",
}
_FAILURE_PRIOR_ART_TIMEOUT_PAYLOAD = {
    "status": "error",
    "results": [],
    "note": "failure_prior_art:timeout",
}

# Dual-axis terminal discriminators (internal / engoutcome).
# The outcome enum used to collapse "did work land?" and "did the handoff
# ceremony complete?" into one value; ceremony failure then overwrote a
# work-landed success into error/needs_guidance. Callers branch on these
# fields without parsing prose [OBS-08].
WORK_STATUS_LANDED = "landed"
WORK_STATUS_NOT_LANDED = "not_landed"
WORK_STATUS_UNCOMMITTED_SALVAGED = "uncommitted_salvaged"
WORK_STATUSES = frozenset(
    {
        WORK_STATUS_LANDED,
        WORK_STATUS_NOT_LANDED,
        WORK_STATUS_UNCOMMITTED_SALVAGED,
    }
)

CEREMONY_STATUS_CLEAN = "clean"
CEREMONY_STATUS_FAILED = "failed"
CEREMONY_STATUS_NOT_ATTEMPTED = "not_attempted"
CEREMONY_STATUSES = frozenset({CEREMONY_STATUS_CLEAN, CEREMONY_STATUS_FAILED, CEREMONY_STATUS_NOT_ATTEMPTED})

# Exit codes that mean the gate did not meaningfully execute tests.
# 4/5 = pytest usage / no tests collected; 70 = off-box not_run; 75 = suite-lock
# deferral; 126/127 = harness not-executable / not-found. Exit 2 (bash misuse /
# syntax) is handled via output_tail patterns so a real suite interrupted with
# exit 2 is not mislabeled unrun.
# Bare pytest after a red suite exits 1 (uses 0–5 only). Codes 70/75/126/127
# are reachable only via a harness wrapper and MUST be corroborated by the
# absence of red-suite evidence in the tail (see ``_self_verify_is_inconclusive``).
# These must not share the self_verify_failed bucket with a red suite.
_SELF_VERIFY_INCONCLUSIVE_EXIT_CODES = frozenset({4, 5, 70, 75, 126, 127})

# Red-suite evidence in output_tail. Presence vetoes promotion to unrun
# regardless of exit code, stamped outcome, or unrun-shaped substrings that
# merely appear inside assertion text (OFFP-A-R1 / MC1–MC7).
# Non-zero count required: "0 failed" is the wrong polarity for a suite-failed
# detector (OFFP2A-R1-01). Error-count / ERROR nodeid alternations cover
# collection/fixture/setup failures that carry no "failed" token (OFFP2A-R1-02).
_SELF_VERIFY_RED_TAIL_RE = re.compile(
    r"^\s*FAILED\s+\S+"
    r"|^\s*ERROR\s+\S+"
    r"|\b[1-9]\d*\s+failed\b"
    r"|\b[1-9]\d*\s+errors?\b"
    r"|^={3,}\s*FAILURES\s*={3,}",
    re.IGNORECASE | re.MULTILINE,
)

# Tail / stamped-outcome evidence that the TEST_CMD never reached a real suite.
# Syntax-error alternative is anchored to a shell diagnostic line so a red
# pytest run whose assertion text *quotes* the phrase is not typed unrun.
# Includes residual double-entity ``&&`` markers (``&amp;amp;``) that appear
# only when the suite never ran (red evidence above vetoes quote contamination).
_SELF_VERIFY_UNRUN_TAIL_RE = re.compile(
    r"(?m)^(?:ba)?sh:[^\n]*syntax error near unexpected token"
    r"|&amp;amp;"
    r"|self_verify_outcome=(?:harness_error|not_run)"
    r"|(?:^|[\s:`])(?:ba)?sh: .*(?:command not found|No such file or directory|Permission denied)",
    re.IGNORECASE | re.MULTILINE,
)

# Off-box / consumer-side stamped outcomes that mean the gate did not run.
_SELF_VERIFY_UNRUN_OUTCOMES = frozenset({"harness_error", "not_run"})

# Double-or-deeper HTML-entity encoding of ``&&`` (two amp-chains, each with
# at least two ``amp;`` units). Single-escaped ``&amp;&amp;`` and unrelated
# entities (``&amp;``, ``&lt;``, numeric ``&#38;``) are intentionally NOT
# matched — identity on those inputs (OFFP-B-R1 narrow repair).
# Case policy (OFFP2B-R1-01 / OFFP2B-R1-04): matcher is IGNORECASE; the decode
# step folds named-entity names to lowercase before html.unescape so mixed-case
# spans (``&Amp;``) are admitted *and* decodable. stdlib html.unescape handles
# ``&amp;``/``&AMP;`` but not mixed case — without the fold, IGNORECASE admits
# spans that never converge and raise ValueError.
_DOUBLE_ENTITY_AND_AND_RE = re.compile(r"&(?:amp;){2,}&(?:amp;){2,}", re.IGNORECASE)

# Named HTML entity token used to case-fold before stdlib unescape (decoder
# half of the case policy above).
_NAMED_ENTITY_TOKEN_RE = re.compile(r"&([A-Za-z][A-Za-z0-9]*);")

# Max html.unescape iterations when repairing one matched span. Exhaustion is
# a hard failure (never ship a partial residual entity string).
_NORMALIZE_AND_AND_MAX_UNESCAPE = 8


def _html_unescape_named_ci(text: str) -> str:
    """``html.unescape`` with case-insensitive named-entity recognition.

    Folds ``&Amp;`` / ``&aMp;`` → ``&amp;`` before decoding so the normalizer's
    IGNORECASE matcher and its decoder share one case policy (OFFP2B-R1-01).
    """
    folded = _NAMED_ENTITY_TOKEN_RE.sub(lambda m: f"&{m.group(1).lower()};", text)
    return html.unescape(folded)


# implementation note S3 / exit-8: checkpoint / salvage gates — derived from the single
# owner registry (stop_reasons.STOP_REASON_REGISTRY). Names kept for existing
# callers/tests; membership is never re-typed here.


def normalize_lane_test_cmd(test_cmd: str | None) -> str | None:
    """Return ``test_cmd`` with double-entity ``&&`` corruption repaired, or identity.

    Finding OFFLOAD-LANE-TESTCMD-AMPERSAND-DOUBLE-HTML-ESCAPED-AT-SHELL: a
    literal ``&&`` that reaches bash as ``&amp;amp;&amp;amp;`` is rejected with
    ``syntax error near unexpected token ;&`` and the pass reports a red-like
    failure even though no suite ran.

    Producer search (OFFP-B-R1 / this repair lane): zero production
    ``html.escape`` sites on the ``test_cmd`` path in this repository (control
    probe: ``def normalize_lane_test_cmd`` and ``def run_offload_pass_engine``
    are found; ``html.escape`` hits are this docstring and synthetic test
    fixtures only). Visibility ends at the sandbox boundary — an external
    MCP client / HTML round-trip / paste may still introduce the form. With
    no in-tree producer, this function is a narrow, logged peel of the
    specific double-or-deeper entity-encoded ``&&`` shape, and the engine
    converges the stored ``worktree_lanes.test_cmd`` row when it fires so
    operator-visible storage matches the executed value.

    Contract:
    - No double-entity ``&&`` match → byte-identical identity (other entities
      untouched).
    - Match → replace each span with literal ``&&``; log both forms.
    - Bounded unescape cannot reach ``&&`` → raise (never ship partial).
    Emptiness is not this function's job. ``classify_test_cmd`` is the owner:
    not-supplied stays ``None``; a cleared command stays ``""`` (run no test
    command, as distinct from leaving the stored row in place).
    """
    from workbay_orchestrator_mcp.orchestration.lane_test_cmd import (  # noqa: PLC0415
        classify_test_cmd,
    )

    state, text = classify_test_cmd(test_cmd)
    if state == "not_supplied":
        return None
    if state == "cleared":
        return ""
    cmd = text if text is not None else ""
    if not _DOUBLE_ENTITY_AND_AND_RE.search(cmd):
        return cmd

    def _repair_span(match: re.Match[str]) -> str:
        span = match.group(0)
        cur = span
        for _ in range(_NORMALIZE_AND_AND_MAX_UNESCAPE):
            # Case-insensitive named-entity decode (matches IGNORECASE matcher).
            nxt = _html_unescape_named_ci(cur)
            if nxt == cur:
                break
            cur = nxt
            if cur == "&&":
                return "&&"
        if cur != "&&":
            raise ValueError(
                "normalize_lane_test_cmd: could not fully repair entity-encoded "
                f"&& (span={span!r} residual={cur!r}); refusing partial result"
            )
        return "&&"

    fixed = _DOUBLE_ENTITY_AND_AND_RE.sub(_repair_span, cmd)
    if fixed != cmd:
        logger.warning(
            "normalize_lane_test_cmd repaired double-entity &&: before=%r after=%r",
            cmd,
            fixed,
        )
    return fixed


def _converge_stored_lane_test_cmd(*, task_ref: str, lane_id: str, test_cmd: str) -> bool:
    """Write the repaired ``test_cmd`` back to ``worktree_lanes`` (source converge).

    Returns True when at least one row was updated. Best-effort: never raises
    into the pass outcome path — the runtime value is already repaired on the
    consumer; storage convergence is the durable fix for other readers.
    Returns False (not a false success) when the row is absent or the DB is
    unopenable (OFFP2B-R1-03). The UPDATE is scoped by task_ref AND lane_id so
    a peel cannot rewrite sibling lanes under the same task.

    Connection lifecycle (OFFP2B-R1-02): ``sqlite3.connect`` as a context
    manager manages the *transaction* only (commit/rollback); the connection
    stays open. Wrap with ``contextlib.closing`` so each peel closes its handle.
    """
    try:
        # closing() owns the connection; the inner with-conn still commits.
        with contextlib.closing(connect_handoff_db(_handoff_db_path())) as conn:
            cur = conn.execute(
                """
                UPDATE worktree_lanes
                SET test_cmd = ?, updated_at = datetime('now')
                WHERE task_ref = ? AND lane_id = ?
                """,
                (test_cmd, task_ref, lane_id),
            )
            conn.commit()
            updated = int(cur.rowcount or 0) > 0
    except Exception as exc:  # noqa: BLE001 — storage converge must not abort pass
        logger.warning(
            "normalize_lane_test_cmd: failed to converge stored test_cmd for task_ref=%s lane_id=%s: %s",
            task_ref,
            lane_id,
            exc,
        )
        return False
    if updated:
        logger.warning(
            "normalize_lane_test_cmd: converged worktree_lanes.test_cmd for task_ref=%s lane_id=%s to %r",
            task_ref,
            lane_id,
            test_cmd,
        )
    return updated


def _host_admission_should_park(orchestrator_root: Path, backend: str | None = None) -> str | None:
    """internal pre-turn re-check: reason to park a long pass, or None.

    Only a hard *refuse* dimension (rising memory pressure / swap floor / width
    0) parks mid-pass — slot capacity does not apply because the worker already
    holds its slot. ``WORKBAY_HOSTGOV_DISABLE`` and non-``enforce`` modes never
    park. Never raises (a probe failure returns None — the pass proceeds).

    The re-check runs under the pass's OWN cost class (resolved from ``backend``):
    a fully off-box COST_REMOTE lane is never gated by local memory, so it never
    parks on local pressure mid-pass — otherwise a multi-cycle grok-remote pass
    would defer on exactly the local condition the exemption ignores at dispatch
    (internal). Unknown/None backend => conservative heavy.
    """
    if os.environ.get("WORKBAY_HOSTGOV_DISABLE") == "1":
        return None
    try:
        from workbay_orchestrator_mcp.orchestration.backend_registry import (
            cost_class_for_backend,
        )
        from workbay_orchestrator_mcp.orchestration.host_resources import (
            evaluate_admission,
            load_host_memory_policy,
            probe_host,
            record_admission_telemetry,
        )

        policy = load_host_memory_policy(orchestrator_root)
        if policy.enforcement != "enforce":
            return None
        # Forward backend identity + live per-backend held ledger so the
        # per-backend local cap can evaluate (internal). Mid-pass only
        # parks on *refuse*; slots_full_outcome defaults to defer, so a saturated
        # peer does not abort a worker that already holds its own slot.
        held_slots_by_backend = None
        backend_key = str(backend) if backend else None
        if backend_key and policy.per_backend_local_cap > 0:
            try:
                from workbay_orchestrator_mcp.orchestration.host_resources import (  # noqa: PLC0415
                    count_held_backend_slots,
                    locks_root,
                )

                held_slots_by_backend = {
                    backend_key: count_held_backend_slots(
                        locks_root(orchestrator_root),
                        backend_key,
                        policy.per_backend_local_cap,
                    )
                }
            except Exception:  # noqa: BLE001 — ledger failure degrades to empty count
                held_slots_by_backend = {backend_key: 0}
        elif backend_key:
            held_slots_by_backend = {backend_key: 0}
        decision = evaluate_admission(
            probe_host(),
            cost_class_for_backend(backend),
            policy,
            held_slots=0,
            backend=backend_key,
            held_slots_by_backend=held_slots_by_backend,
        )
    except Exception:  # noqa: BLE001 — a probe failure must not abort a live pass
        return None
    if decision.decision != "refuse":
        return None
    record_admission_telemetry(orchestrator_root, decision, surface="pre_turn_recheck")
    return decision.reason


#: Stage markers carried on every outcome payload so the gate can branch without
#: git archaeology (internal). ``None`` means no failure stage (success
#: / pre-pass refusal / non-stage terminal like timeout with no phase fault).
FAILED_STAGES = frozenset(
    {
        "execute",
        "self_verify",
        "review",
        "handoff",
        "attestation",
        "history",
    }
)


def _payload_failed_stage(failed_stage: str | None) -> str | None:
    """Keep declared stage markers and clear unrecognized payload values."""
    if failed_stage is not None and failed_stage not in FAILED_STAGES:
        return None
    return failed_stage


# Machine-readable prefixes on engine refusals for remote implement dispatch.
# TOKEN_BUDGET_BELOW_FLOOR_PREFIX is owned by offload_preflight; this module
# owns the test-command prefix so a cycle is not required to name the input.
TEST_CMD_UNUSABLE_PREFIX = "test_cmd_unusable: "


# The reset value's unit is provider/header-defined, not derivable from
# magnitude alone (up0824-rlo-local-f03, API-05). RFC 9110's Retry-After is
# numeric delay-SECONDS (never milliseconds) or an HTTP-date; the
# OpenRouter-family headers this diff targets (x-ratelimit-reset /
# rate_limit_reset) are documented MILLISECONDS, epoch or duration. Convert
# per header; magnitude only breaks the epoch-vs-duration tie within a unit —
# a 13+ digit value is unambiguously a millisecond epoch (a millisecond
# DURATION that large would be 400+ years).
_MS_UNIT_RESET_HEADERS = frozenset({"x-ratelimit-reset", "rate_limit_reset"})
_RETRY_AFTER_NUMERIC_RE = re.compile(r"(\d+)(?:\s*(ms|milliseconds|s|sec|secs|second|seconds))?")
_MS_EPOCH_FLOOR = 1_000_000_000_000  # 13-digit floor


def _retry_after_seconds(reset: str | None, *, header: str | None = None, now: float | None = None) -> int | None:
    if reset is None:
        return None
    value = reset.strip()
    current = time.time() if now is None else now

    # RFC 9110 HTTP-date form — the only non-numeric Retry-After shape.
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        parsed = None
    if parsed is not None:
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        now_dt = datetime.fromtimestamp(current, tz=timezone.utc)
        return max(0, int((parsed - now_dt).total_seconds()))

    match = _RETRY_AFTER_NUMERIC_RE.fullmatch(value.lower())
    if match is None:
        return None
    n = int(match.group(1))
    unit_suffix = match.group(2)
    header_key = header.strip().lower() if header else None

    if unit_suffix in ("ms", "milliseconds"):
        return max(0, round(n / 1000))
    if n >= _MS_EPOCH_FLOOR:
        return max(0, int(n / 1000 - current))
    if n >= 1_000_000_000:
        return max(0, int(n - current))
    if header_key in _MS_UNIT_RESET_HEADERS:
        return max(0, round(n / 1000))
    return n


def _worker_daemon_module() -> Any:
    """Resolve the worker_daemon module with bare-name-first semantics.

    Mirrors ``api._import_orchestration_module`` so tests that patch the
    module the API layer resolves patch the same object this engine calls.
    """
    module = sys.modules.get("worker_daemon")
    if module is not None:
        return module
    from workbay_orchestrator_mcp.orchestration import worker_daemon  # noqa: PLC0415

    return worker_daemon


REVIEW_DEFER_RETRY_DELAYS_SECONDS = (30.0, 60.0, 120.0)


def _review_defer_wait(seconds: float) -> None:
    time.sleep(seconds)


def _review_admission_defer_reason(stop: StopIteration) -> str | None:
    """Read a typed review deferral from either module identity used at runtime."""
    cause = stop.__cause__
    if cause is None:
        return None
    for module_name in ("review_runner", "workbay_orchestrator_mcp.orchestration.review_runner"):
        review_runner = sys.modules.get(module_name)
        defer_type = getattr(review_runner, "ReviewAdmissionDeferred", None) if review_runner is not None else None
        if isinstance(defer_type, type) and isinstance(cause, defer_type):
            return str(getattr(cause, "defer_reason", None) or "vm_admission")
    return None


# ---------------------------------------------------------------------------
# Pass state persistence (disconnect recovery)
# ---------------------------------------------------------------------------


def _pass_state_path(state_dir: Path, pass_id: str) -> Path:
    return Path(state_dir) / f"offload-pass-{pass_id}.json"


def _terminal_pass_terminal_at(payload: dict[str, Any]) -> float | None:
    """Return ``terminal_at`` as epoch seconds for a terminal pass, else ``None``.

    ``None`` means the pass is not provably terminal: an unrecognized or
    non-terminal status, a ``done`` pass without an explicit known terminal
    outcome, or a missing/unparseable ``terminal_at``.
    """

    from .pass_terminality import pass_outcome_is_terminal  # noqa: PLC0415

    status = payload.get("status")
    if not isinstance(status, str) or (status != "done" and status not in _TERMINAL_NON_DONE_PASS_STATUSES):
        return None
    result = payload.get("result")
    if status == "done" and not (
        isinstance(result, dict)
        and isinstance(result.get("outcome"), str)
        and result["outcome"] in PASS_OUTCOMES
        and pass_outcome_is_terminal(result["outcome"])
    ):
        return None
    return _history_timestamp(payload.get("terminal_at"))


def _latest_pass_payload(records: Sequence[Any]) -> dict[str, Any] | None:
    """Choose the latest pass using its recorded start/sequence and identity.

    A pass can be rewritten as checkpoints or when it completes, so file mtime
    and terminal time do not describe when the pass started. Legacy single-pass
    lanes remain readable; ambiguous multi-pass history fails closed, except
    that legacy records which are all terminal are ordered by ``terminal_at``.
    """

    candidates: list[tuple[int | None, float | None, str, dict[str, Any]]] = []
    for record in records:
        payload = getattr(record, "payload", None)
        if not isinstance(payload, dict):
            continue
        pass_id_value = payload.get("pass_id") or getattr(record, "pass_id", None)
        if not isinstance(pass_id_value, str) or not pass_id_value:
            continue
        sequence_value = payload.get("pass_sequence", payload.get("sequence"))
        sequence = sequence_value if type(sequence_value) is int and sequence_value >= 0 else None
        raw_started_at = payload.get("started_at") or payload.get("created_at")
        started_at: float | None = None
        if isinstance(raw_started_at, str) and raw_started_at.strip():
            try:
                parsed = datetime.fromisoformat(raw_started_at.strip().replace("Z", "+00:00"))
            except ValueError:
                parsed = None
            if parsed is not None:
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                started_at = parsed.astimezone(timezone.utc).timestamp()
        candidates.append((sequence, started_at, pass_id_value, {**payload, "pass_id": pass_id_value}))

    if not candidates:
        return None
    if len(candidates) == 1:
        return candidates[0][3]
    if all(sequence is not None for sequence, _started_at, _pass_id, _payload in candidates):
        candidates.sort(
            key=lambda item: (
                item[0],
                item[1] if item[1] is not None else float("-inf"),
                item[2],
            )
        )
    elif all(started_at is not None for _sequence, started_at, _pass_id, _payload in candidates):
        candidates.sort(
            key=lambda item: (
                item[1],
                item[0] if item[0] is not None else -1,
                item[2],
            )
        )
    else:
        # DATA-15: wall-clock ``terminal_at`` is NOT a safe order for passes in
        # general (clock skew, rewrites). It is used here only because every
        # candidate is terminal: no running pass can be hidden by the
        # ordering, so the caller's retire verdict cannot flip between
        # "terminal" and "not terminal" whichever record is picked. Any
        # non-terminal candidate or unparseable terminal_at keeps the
        # SECD-05 fail-closed ``None``.
        by_terminal_at: list[tuple[float, str, dict[str, Any]]] = []
        for _sequence, _started_at, pass_id, payload in candidates:
            terminal_at = _terminal_pass_terminal_at(payload)
            if terminal_at is None:
                return None
            by_terminal_at.append((terminal_at, pass_id, payload))
        by_terminal_at.sort(key=lambda item: (item[0], item[1]))
        return by_terminal_at[-1][2]
    return candidates[-1][3]


_REHARVEST_KEY = "reharvest"


@contextlib.contextmanager
def _pass_publication_lock(path: Path, *, deadline: float | None = None):
    """Bounded per-pass EX; callers take lane SH first, release before index."""
    assert_no_write_lock_held("pass publication lock")
    resource = path.with_name(f".{path.name}.publication")
    try:
        with LifecycleLease(resource, exclusive=True, timeout=1.0, deadline=deadline):
            yield
    except LifecycleLeaseTimeout as exc:
        raise LanePassPublicationRefused("lane_pass_publication_busy") from exc


_PUBLICATION_BUSY_REASON = "lane_pass_publication_busy"
_SUPERSEDED_PUBLICATION_REFUSAL_KEY = "superseded_publication_refusal"


def _publication_busy(exc: BaseException) -> bool:
    """True for the retryable lane/pass publication timeout only."""
    return isinstance(exc, LanePassPublicationRefused) and exc.reason == _PUBLICATION_BUSY_REASON


def _log_detached_publication_deferred(pass_id: str, job_id: Any, stage: str) -> None:
    logger.warning(
        "detached_submit_publication_deferred pass_id=%s job_id=%s stage=%s reason=%s",
        pass_id,
        job_id,
        stage,
        _PUBLICATION_BUSY_REASON,
    )


def _publication_busy_laundered_terminal(
    pass_state: dict[str, Any], recorded_result: dict[str, Any], job_id: str
) -> bool:
    """Recognize the receipt a busy publication laundered into ``done/error``.

    Before the submit-path guard, ``lane_pass_publication_busy`` raised after a
    successful detached submit reached the engine's generic crash handler and
    published ``outcome=error`` for a job the ledger still held open. Only that
    exact signature, fenced to this job, is recognized; any other terminal
    receipt keeps its meaning.
    """
    if recorded_result.get("outcome") != OffloadOutcome.ERROR.value:
        return False
    if pass_state.get("job_id") not in (None, job_id) or recorded_result.get("job_id") not in (None, job_id):
        return False
    error = recorded_result.get("error")
    return (
        isinstance(error, str)
        and error.startswith("offload pass crashed: LanePassPublicationRefused")
        and error.endswith(_PUBLICATION_BUSY_REASON)
    )


def _reopen_publication_busy_terminal(
    state_dir: Path,
    pass_id: str,
    pass_state: dict[str, Any],
    *,
    job_id: str,
    attempt: int,
    task_ref: str,
    lane_id: str,
) -> dict[str, Any] | None:
    """Restore a laundered receipt to the pending receipt its live job requires.

    The superseded receipt is retained for audit. The write is a CAS against
    the record the caller authenticated; ``None`` means it did not commit and
    nothing (including the ledger) may advance.
    """
    recorded = pass_state.get("result")
    reopened = {
        **pass_state,
        "status": "done",
        "job_id": job_id,
        "attempt": attempt,
        "result": {
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached job is live; a busy lane publication had recorded a terminal error.",
        },
        _SUPERSEDED_PUBLICATION_REFUSAL_KEY: {"job_id": job_id, "result": recorded},
    }
    try:
        if not write_pass_state(state_dir, pass_id, reopened, expected_record=pass_state):
            return None
    except LanePassPublicationRefused:
        return None
    return read_pass_state(state_dir, pass_id, strict=True)


def _first_pass_lane_cycle_binding(task_ref: str, lane_id: str) -> dict[str, Any]:
    """One RO snapshot; close it before resolving the authoritative source base."""
    binding = {
        "v": 1,
        "task_ref": task_ref,
        "lane_id": lane_id,
        "row_id": None,
        "cycle_epoch": None,
        "worktree_path": None,
        "branch": None,
        "source_base_sha": None,
        "captured_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }
    try:
        config = get_runtime_config()
        deadline = time.monotonic() + min(0.5, _completion_remaining())
        with contextlib.closing(connect_handoff_db(config.db_path, read_only=True, deadline=deadline)) as conn:
            rows = conn.execute(
                "SELECT * FROM worktree_lanes WHERE task_ref=? AND lane_id=? LIMIT 2",
                (task_ref, lane_id),
            ).fetchall()
            row = dict(rows[0]) if len(rows) == 1 else None
        if row is None:
            return binding
        binding.update(
            row_id=row["id"],
            cycle_epoch=row.get("cycle_epoch"),
            worktree_path=row.get("worktree_path"),
            branch=row.get("branch"),
        )
        from workbay_orchestrator_mcp.orchestration.lane_postmerge import (  # noqa: PLC0415
            _try_authoritative_lane_base_sha,
        )

        source, detail = _try_authoritative_lane_base_sha(
            row=row,
            task_ref=task_ref,
            lane_id=lane_id,
            repo=config.workspace_root,
        )
        binding["source_base_sha"] = source
        if detail is not None:
            logger.warning("lane_cycle_binding_source_unknown: %s", detail)
    except Exception:  # noqa: BLE001 — unknown authority blocks release, never publication
        logger.warning("lane_cycle_binding_unknown for %s/%s", task_ref, lane_id, exc_info=True)
    return binding


_COMPLETION_IDENTITY_HOLES = ("start_head_ref", "capability_receipt_id", "capability_config_digest", "dispatch_id")


def _completion_requires_live_probe(backend: Any) -> bool:
    """Apply the selected backend's AgentSpec live-sandbox-preflight contract.

    The adapter authorizes spawn with complete probe evidence only when the
    AgentSpec runs a live sandbox probe. Unregistered backends stay probe-complete.
    """
    from workbay_orchestrator_mcp.orchestration import backend_spec, wave_dispatch  # noqa: PLC0415

    if not isinstance(backend, str) or backend not in backend_spec.invocation_backend_ids():
        return True
    try:
        # The admission mirror reads only the backend of the selected spec.
        return bool(wave_dispatch._requires_live_sandbox_preflight(SimpleNamespace(backend=backend)))
    except Exception:  # noqa: BLE001 — an unresolvable contract keeps the strict check
        return True


def _completion_requires_complete_capability(
    root: Path, capability_receipt_id: Any, backend: Any, identity: dict[str, Any]
) -> bool:
    """Keep the backend's probe-complete check unless the named receipt defers.

    Only a receipt that itself carries the typed native-boundary deferral is
    validated for identity without positive probe gates; negatives still refuse.
    """
    if not _completion_requires_live_probe(backend):
        return False
    from workbay_orchestrator_mcp.orchestration import preflight_attestation  # noqa: PLC0415

    record = preflight_attestation.capability_receipt_record(
        root,
        capability_receipt_id,
        task_ref=identity.get("task_ref"),
        lane_id=identity.get("lane_id"),
        worktree_path=identity.get("worktree_path"),
    )
    return not (
        isinstance(record, dict)
        and record.get("preflight_authority") == preflight_attestation.NATIVE_BOUNDARY_AUTHORITY
    )


def _merge_completion_identity(
    pass_id: str,
    previous: dict[str, Any],
    payload: dict[str, Any],
    *,
    validate_receipt: bool = True,
) -> dict[str, Any]:
    """D-contract: keep first; authenticate hole-fill; log conflicts without raising."""
    frozen = dict(previous["completion_config"])
    candidate = payload.get("completion_config")
    if not isinstance(candidate, dict):
        return frozen
    conflicts = [
        key for key, value in frozen.items() if value is not None and key in candidate and candidate[key] != value
    ]
    if conflicts:
        logger.warning("completion_identity_conflict pass_id=%s fields=%s", pass_id, sorted(conflicts))
    holes = [key for key in _COMPLETION_IDENTITY_HOLES if frozen.get(key) is None and candidate.get(key) is not None]
    if not holes or not validate_receipt:
        return frozen
    try:
        from workbay_orchestrator_mcp.orchestration.preflight_attestation import (
            validate_capability_receipt,  # noqa: PLC0415
        )

        # Validate the persisted invocation, not identity asserted by a rewrite.
        identity = {**payload, **previous}
        config = {**candidate, **{key: value for key, value in frozen.items() if value is not None}}
        root = identity.get("orchestrator_root")
        if root is None or candidate.get("pass_id", pass_id) != pass_id:
            return frozen
        # The attestation store has its own longer lock budget. Validate before
        # taking publication permission, with a bounded wait and no DB/lease
        # carried into the worker. A timeout only declines optional hole-fill.
        valid = run_with_daemon_timeout(
            lambda: validate_capability_receipt(
                Path(root),
                candidate.get("capability_receipt_id") or frozen.get("capability_receipt_id"),
                task_ref=identity.get("task_ref"),
                lane_id=identity.get("lane_id"),
                pass_id=pass_id,
                dispatch_id=config.get("dispatch_id"),
                worktree_path=identity.get("worktree_path"),
                config_digest=config.get("capability_config_digest"),
                require_complete_identity=False,
                require_complete_capability=_completion_requires_complete_capability(
                    Path(root),
                    candidate.get("capability_receipt_id") or frozen.get("capability_receipt_id"),
                    config.get("backend"),
                    identity,
                ),
            ),
            timeout_seconds=min(0.5, _completion_remaining()),
            timeout_message="completion identity validation timed out",
        )
        if valid.get("ok") is True:
            for key in holes:
                frozen[key] = candidate[key]
    except Exception:  # noqa: BLE001 — identity enrichment must never strand a running pass
        logger.warning("completion_identity_validation_failed pass_id=%s", pass_id, exc_info=True)
    return frozen


def _pass_lane_identity(payload: dict[str, Any], previous: dict[str, Any]) -> tuple[str | None, str | None]:
    values = []
    for key in ("task_ref", "lane_id"):
        value = previous.get(key) or payload.get(key)
        values.append(value if isinstance(value, str) and value else None)
    return values[0], values[1]


def _merge_pass_state(
    pass_id: str,
    payload: dict[str, Any],
    previous_record: dict[str, Any] | None,
    invocation_token: str | None,
    validated_previous: dict[str, Any],
    validated_completion: dict[str, Any] | None,
    first_publication: bool,
) -> dict[str, Any]:
    previous = previous_record or {}
    payload = dict(payload)
    payload.pop("acceptance_owner", None)
    # These fields are generated only here, never accepted from a callback.
    payload.pop("lane_cycle_binding", None)
    payload.pop("invocation_token", None)
    payload.pop("superseded_invocations", None)
    # Administrative read projections are derived from immutable custody,
    # never accepted as producer fields on a later invocation.
    payload.pop("administration", None)
    payload.pop("observed_execution", None)
    for key in ("queue_intent", "queue_intent_committed", "queue_claim", "wave_submission"):
        payload.pop(key, None)
        if key in previous:
            payload[key] = previous[key]
    task_ref, lane_id = _pass_lane_identity(payload, previous)
    if task_ref is not None:
        payload["task_ref"] = task_ref
    if lane_id is not None:
        payload["lane_id"] = lane_id
    if first_publication and task_ref is not None and lane_id is not None:
        payload["lane_cycle_binding"] = _first_pass_lane_cycle_binding(task_ref, lane_id)
    elif "lane_cycle_binding" in previous:
        payload["lane_cycle_binding"] = previous["lane_cycle_binding"]
    history = list(previous.get("superseded_invocations") or [])
    new_invocation = invocation_token is not None and invocation_token != previous.get("invocation_token")
    if new_invocation and previous_record is not None:
        history.append(
            {
                "invocation_token": previous.get("invocation_token"),
                "completion_config": previous.get("completion_config"),
            }
        )
        # All rescue/progress identity is invocation-scoped; the native binding
        # remains first-publication-only, including for legacy records.
        previous = {}
        previous_record = None
    token = invocation_token or previous.get("invocation_token")
    if token is not None:
        payload["invocation_token"] = token
    if history:
        payload["superseded_invocations"] = history
    result = payload.get("result")
    cycle = previous.get("review_cycle")
    # A synchronous terminal fallback may only have the publication error.
    # Keep the running invocation's already-published reservation under the
    # same pass lock. The historical reader still verifies receipt and ledger.
    if (
        payload.get("status") == "done"
        and isinstance(result, dict)
        and result.get("error") == _PUBLICATION_BUSY_REASON
        and result.get("outcome") == "error"
        and previous.get("status") == "running"
        and previous.get("invocation_token") is not None
        and all(previous.get(key) is None for key in
                ("job_id", "attempt", "detached_checkpoint", "detached_collection", "custody_hold"))
        and not any(key in previous for key in ("queue_intent", "queue_claim", "queue_intent_committed"))
        and (previous.get("lane_spec") or {}).get("lane_kind") in ("implement", "review")
        and previous.get("review_cycle_dispatch_id") == pass_id
        and isinstance(cycle, dict)
        and cycle.get("status") == "reserved"
    ):
        selection = previous.get("remote_exec_selection")
        if selection is not None:
            payload["remote_exec_selection"] = selection
        if selection is None or (isinstance(selection, dict) and selection.get("mode") == "attached"):
            for key in ("review_cycle_dispatch_id", "review_cycle_subject_branch", "review_cycle"):
                if key in previous:
                    payload.setdefault(key, previous[key])
    for key in (
        "started_at",
        "dispatch_id",
        "lane_spec",
        "lineage",
        "branch",
        "worktree_path",
        "agent_stream_path",
        "job_id",
        "attempt",
        "detached_checkpoint",
        "session",
        "orchestrator_root",
        # Audit of a reopened terminal receipt; must survive the engine's own rewrites.
        _REHARVEST_KEY,
        # Audit of a receipt a busy lane publication laundered (and its reopen).
        _SUPERSEDED_PUBLICATION_REFUSAL_KEY,
        # The begin's guidance inputs and their one settled receipt: a detached
        # completion or its replay consumes exactly what the begin saw.
        "guidance_snapshot",
        "guidance_consumption",
    ):
        if previous.get(key) is not None and (key != "agent_stream_path" or not payload.get(key)):
            if key == "detached_checkpoint":
                old = previous[key]
                new = payload.get(key)
                if (
                    isinstance(old, dict)
                    and old.get("prepared") is True
                    and isinstance(new, dict)
                    and new.get("job_id") == old.get("job_id")
                    and new.get("head") == old.get("head")
                    and "prepared" not in new
                ):
                    continue
            if key == _REHARVEST_KEY:
                old = previous[key]
                new = payload.get(key)
                # Each locked reopen appends the receipt it supersedes. Accept only that
                # append; any other rewrite keeps the recorded history unchanged.
                if (
                    isinstance(old, dict)
                    and isinstance(new, dict)
                    and isinstance(old.get("superseded_results"), list)
                    and isinstance(new.get("superseded_results"), list)
                    and new["superseded_results"][: len(old["superseded_results"])] == old["superseded_results"]
                    and {k: v for k, v in new.items() if k != "superseded_results"}
                    == {k: v for k, v in old.items() if k != "superseded_results"}
                ):
                    continue
            payload[key] = previous[key]
    if previous_record is not None and previous.get("started_at") is None:
        # A legacy record's rewrite time cannot establish when its pass started.
        payload.pop("started_at", None)
    elif payload.get("started_at") is None:
        payload["started_at"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(previous.get("completion_config"), dict):
        payload["completion_config"] = (
            validated_completion
            if previous == validated_previous and validated_completion is not None
            else _merge_completion_identity(pass_id, previous, payload, validate_receipt=False)
        )
    # Completion custody is job-scoped and survives the engine's progress writes.
    for key in ("detached_collection", "custody_hold"):
        if key not in payload and key in previous:
            payload[key] = previous[key]
    previous_progress = previous.get("progress")
    next_progress = payload.get("progress")
    if isinstance(previous_progress, dict):
        payload["progress"] = {
            **previous_progress,
            **(next_progress if isinstance(next_progress, dict) else {}),
        }
    return payload


def _terminal_review_cycle_publication(record: Any) -> bool:
    """A terminal first publication bound to a consumed review-cycle reservation.

    The pass id is the reservation's dispatch identity, so this record is the
    reservation's only source binding (lane cycle, start head, carrier). A
    pending detached receipt is not terminal and stays completable.
    """
    if not isinstance(record, dict) or record.get("status") != "done":
        return False
    result, cycle = record.get("result"), record.get("review_cycle")
    dispatch_id = record.get("review_cycle_dispatch_id")
    return (
        isinstance(result, dict)
        and result.get("outcome") != OffloadOutcome.REMOTE_JOB_PENDING.value
        and isinstance(dispatch_id, str)
        and bool(dispatch_id)
        and isinstance(cycle, dict)
        and cycle.get("status") == "reserved"
    )


def _terminal_review_cycle_refusal(record: dict[str, Any], *, pass_id: str) -> dict[str, Any]:
    """Typed same-ID refusal (AGT-21); a read-only view of the first publication."""
    first = record.get("result") if isinstance(record.get("result"), dict) else {}
    return {
        "ok": False,
        "outcome": OffloadOutcome.DISPATCH_REFUSED.value,
        "reason": "pass_id_terminal_review_cycle_bound",
        "error": (
            "pass_id already has a terminal review-cycle-bound publication; dispatch new work under a new pass_id"
        ),
        "pass_id": pass_id,
        "task_ref": record.get("task_ref"),
        "lane_id": record.get("lane_id"),
        "commit_landed": False,
        "work_status": WORK_STATUS_NOT_LANDED,
        "failed_stage": None,
        "findings": [],
        "review_cycle_dispatch_id": record.get("review_cycle_dispatch_id"),
        "first_publication": {
            "outcome": first.get("outcome"),
            "terminal_at": record.get("terminal_at"),
            "start_head_ref": (record.get("completion_config") or {}).get("start_head_ref"),
        },
    }


def _terminal_attempt_identity(record: dict) -> tuple:
    result = record["result"]
    return (
        *(
            record.get(key)
            for key in (
                "lane_cycle_binding",
                "review_cycle_dispatch_id",
                "invocation_token",
                "orchestrator_root",
                "job_id",
                "attempt",
                "status",
                "terminal_at",
            )
        ),
        *(result.get(key) for key in ("outcome", "job_id", "attempt", "result_path")),
        result.get("agent_stream_path") or record.get("agent_stream_path"),
    )


_TERMINAL_ATTEMPT_REMAINDER_FIELDS = (
    "uncommitted_remainder_present",
    "uncommitted_remainder_bytes",
    "uncommitted_remainder_path",
    "uncommitted_remainder_read_error",
)


def _terminal_attempt_facts(state_dir: Path, record: dict, previous: dict | None) -> None:
    """Publish attempt facts from the host spool, ignoring any result-supplied claim."""
    result = record.get("result")
    if not isinstance(result, dict):
        return
    result = dict(result)
    result.pop("terminal_attempt_facts", None)
    result.pop("terminal_attempt_evidence_changed", None)
    record["result"] = result
    binding = record.get("lane_cycle_binding")
    dispatch_id = record.get("review_cycle_dispatch_id")
    result_stream = result.get("agent_stream_path")
    record_stream = record.get("agent_stream_path")
    if result_stream and record_stream and result_stream != record_stream:
        return
    stream = record_stream or result_stream
    if (
        _terminal_pass_terminal_at(record) is None
        or not isinstance(binding, dict)
        or not isinstance(dispatch_id, str)
        or not isinstance(stream, str)
    ):
        return
    # The pass lock authenticates the previous publication. Bookkeeping may
    # change after the spool is reaped, but observations belong to this exact
    # invocation, attempt, and terminal result.
    old = (previous or {}).get("result")
    if (
        isinstance(old, dict)
        and isinstance(old.get("terminal_attempt_facts"), dict)
        and _terminal_attempt_identity(previous) == _terminal_attempt_identity(record)
    ):
        result["terminal_attempt_facts"] = old["terminal_attempt_facts"]
        if old.get("terminal_attempt_evidence_changed"):
            result["terminal_attempt_evidence_changed"] = True
        if old.get("uncommitted_remainder_present") or old.get("uncommitted_remainder_read_error"):
            for key in _TERMINAL_ATTEMPT_REMAINDER_FIELDS:
                if key in old:
                    result[key] = old[key]
    from . import review_cycle_dispatch as cycle
    from .lane_close_observation import CloseObservationHold, _started_attempt, protected_record

    try:
        private = cycle.authority(Path(record["orchestrator_root"]))
        stem = hashlib.sha256(dispatch_id.encode()).hexdigest()
        receipt, _ = protected_record(
            private / "review_cycle_dispatch" / (stem + ".json"), private, "receipt_inventory_incomplete"
        )
        native, source = receipt["native_dispatch"], receipt["managed_source"]
        if (
            receipt.get("source_issuer") != {key: binding[key] for key in ("row_id", "task_ref", "lane_id")}
            or source["head_sha"] != binding["source_base_sha"]
            or source["branch"] != binding["branch"]
        ):
            return
        facts = _started_attempt(
            state_dir.resolve(),
            binding["lane_id"],
            binding["branch"],
            source["head_sha"],
            source["head_tree"],
            Path(stream),
            native,
            None,
        )
        measured = {key: facts[key] for key in ("patch_bytes", "sandbox_base_tree")}
        if result.setdefault("terminal_attempt_facts", measured) != measured:
            result["terminal_attempt_evidence_changed"] = True
        if facts["remainder_bytes"]:
            result.update(
                uncommitted_remainder_present=True,
                uncommitted_remainder_bytes=facts["remainder_bytes"],
                uncommitted_remainder_path=str(Path(stream).with_name("uncommitted-remainder.patch")),
                work_status=WORK_STATUS_UNCOMMITTED_SALVAGED,
            )
        if facts.get("remainder_read_error"):
            result["uncommitted_remainder_read_error"] = True
    except (CloseObservationHold, OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError):
        return


def _engine_terminal_assessment_matches(published: Any, engine_result: dict[str, Any]) -> bool:
    if not isinstance(published, dict):
        return False
    expected = {**engine_result, "history_complete": None}
    if (
        published.get("work_status") == WORK_STATUS_UNCOMMITTED_SALVAGED
        and published.get("uncommitted_remainder_present") is True
        and isinstance(published.get("terminal_attempt_facts"), dict)
    ):
        expected["work_status"] = WORK_STATUS_UNCOMMITTED_SALVAGED
    # The writer restamps these fields from the spool after the engine publishes.
    actual = dict(published)
    for key in ("terminal_attempt_facts", "terminal_attempt_evidence_changed", *_TERMINAL_ATTEMPT_REMAINDER_FIELDS):
        actual.pop(key, None)
        expected.pop(key, None)
    return actual == expected


def _has_custody_disposition_marker(record: Any) -> bool:
    result = record.get("result") if isinstance(record, dict) else None
    return isinstance(result, dict) and "custody_disposition" in result


def _crashed_disposition_charge(record: Any) -> tuple[int, int] | None:
    """The (questions, rounds) floor a CustodyDisposition crashed-pass record charges.

    Reject invalid charge fields. Readers still apply the conservative floors
    when the marker is present and authentication fails ([SECD-05]).
    """
    if not isinstance(record, dict) or record.get("status") != "abandoned":
        return None
    from .custody_disposition import (  # noqa: PLC0415
        ABANDON_CONSERVATIVE_CHARGE,
        CONSERVATIVE_PRODUCER_QUESTION_CHARGE,
        CONSERVATIVE_ROUND_CHARGE,
    )

    result = record.get("result")
    marker = result.get("custody_disposition") if isinstance(result, dict) else None
    if not isinstance(marker, dict) or marker.get("action") != ABANDON_CONSERVATIVE_CHARGE:
        return None
    charge = marker.get("charge")
    if not isinstance(charge, dict):
        return None
    questions, rounds = charge.get("producer_question_count"), charge.get("rounds")
    if (
        type(questions) is not int
        or questions < CONSERVATIVE_PRODUCER_QUESTION_CHARGE
        or type(rounds) is not int
        or rounds < CONSERVATIVE_ROUND_CHARGE
    ):
        return None
    return questions, rounds


def _custody_disposition_preserved(
    previous: dict[str, Any] | None, published: dict[str, Any], *, previous_raw: bytes | None
) -> bool:
    """Bind the first marker to the locked record and preserve its charge thereafter."""
    previous_marked = _has_custody_disposition_marker(previous)
    if not previous_marked and not _has_custody_disposition_marker(published):
        return True
    charge = _crashed_disposition_charge(published)
    if charge is None:
        return False
    from .custody_disposition import _crashed_marker_fields_valid, _effective_charge_holds, _encoded  # noqa: PLC0415

    result = published["result"]
    marker = result["custody_disposition"]
    try:
        encoded = _encoded(marker)
        if previous_marked:
            if encoded != _encoded(previous["result"]["custody_disposition"]):
                return False
        elif (
            previous is None
            or not isinstance(previous_raw, bytes)
            or not _crashed_marker_fields_valid(marker)
            or marker.get("prior_status") != previous.get("status")
            or marker.get("record_sha256") != hashlib.sha256(previous_raw).hexdigest()
        ):
            return False
    except (TypeError, ValueError, RecursionError):
        return False
    return _effective_charge_holds(result, {"producer_question_count": charge[0], "rounds": charge[1]})


def _publish_pass_record(path: Path, record: dict[str, Any]) -> None:
    try:
        # The strict reader refuses nonfinite numbers.
        encoded = json.dumps(record, sort_keys=False, allow_nan=False)
    except ValueError as exc:
        raise LanePassPublicationRefused("native_pass_payload_nonfinite") from exc
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
    try:
        # Protect the new inode before replacement, regardless of the umask.
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            os.fchmod(stream.fileno(), 0o600)
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        _completion_remaining()
        os.replace(tmp, path)
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        tmp.unlink(missing_ok=True)


def _pass_acceptance_path(path: Path) -> Path:
    return path.with_name(f".{path.name}.acceptance")


def _pass_acceptance_digest(record: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def _read_pass_acceptance_receipt(path: Path, record: dict[str, Any]) -> dict[str, Any] | None:
    from .invocation_disposition import _private, read_record

    try:
        receipt_path = _pass_acceptance_path(path)
        _private(receipt_path.parent, directory=True)
        _private(receipt_path)
        receipts, _ = read_record(receipt_path)
        receipt = receipts.get(_pass_acceptance_digest(record))
    except (OSError, ValueError):
        return None
    return receipt if isinstance(receipt, dict) else None


def _read_pass_acceptance_owner(path: Path, record: dict[str, Any]) -> dict[str, Any] | None:
    receipt = _read_pass_acceptance_receipt(path, record)
    if receipt is None:
        return None
    # Older companions stored the owner directly at the matching digest.
    owner = receipt.get("owner", receipt)
    return owner if isinstance(owner, dict) else None


def _acceptance_lineage_matches(record: dict[str, Any], predecessors: list[dict[str, Any]]) -> bool:
    prior = record.get("superseded_invocations", [])
    if not isinstance(prior, list) or len(prior) != len(predecessors):
        return False
    current = record.get("invocation_token")
    if current is not None and (not isinstance(current, str) or re.fullmatch(r"[0-9a-f]{32}", current) is None):
        return False
    seen = {current}
    for attempt, proof in zip(prior, predecessors, strict=True):
        if not isinstance(attempt, dict) or not isinstance(proof, dict):
            return False
        token = attempt.get("invocation_token")
        if (
            not isinstance(token, str)
            or re.fullmatch(r"[0-9a-f]{32}", token) is None
            or token in seen
            or attempt != {"invocation_token": token, "completion_config": None}
            or proof.get("invocation_token") != token
            or proof.get("process_evidence") not in ("pid_dead", "pid_start_time_mismatch")
            or not proof.get("pid_namespace")
            or not re.fullmatch(r"[0-9a-f]{64}", str(proof.get("record_sha256")))
        ):
            return False
        seen.add(token)
    return True


def _publish_pass_acceptance_owner(
    path: Path, published: dict[str, Any], previous: dict[str, Any] | None, owner: dict[str, Any]
) -> None:
    predecessors: list[dict[str, Any]] = []
    receipts = {}
    if previous is not None and _unstarted_acceptance(previous):
        receipt = _read_pass_acceptance_receipt(path, previous)
        if receipt is not None:
            # Keep the visible version readable if the pass rename fails.
            receipts[_pass_acceptance_digest(previous)] = receipt
            prior_proofs = receipt.get("predecessors", [])
            if isinstance(prior_proofs, list) and _acceptance_lineage_matches(previous, prior_proofs):
                if previous.get("invocation_token") == published.get("invocation_token"):
                    predecessors = prior_proofs
                elif (evidence := _exited_acceptance_owner(path, previous)) is not None:
                    # The locked retry can only vouch for the exact thin row it replaces.
                    predecessors = [*prior_proofs, evidence]
    receipts[_pass_acceptance_digest(published)] = {"owner": owner, "predecessors": predecessors}
    _publish_pass_record(_pass_acceptance_path(path), receipts)


def _authenticated_abandoned_nonexecution(state_dir: Path, pass_id: str, record: dict[str, Any]) -> bool:
    if record.get("status") != "abandoned":
        return False
    receipt = _read_pass_acceptance_receipt(_pass_state_path(state_dir, pass_id), record)
    if not receipt or receipt.get("schema") != "workbay/offload-abandoned-nonexecution@1":
        return False
    attempts = receipt.get("attempts")
    result = record.get("result")
    if (
        receipt.get("pass_id") != pass_id
        or not isinstance(result, dict)
        or result.get("outcome") != "abandoned"
        or result.get("model_dispatched") is not False
        or not isinstance(attempts, list)
        or not attempts
        or not isinstance(attempts[-1], dict)
    ):
        return False
    evidence = attempts[-1]
    accepted = {key: value for key, value in record.items() if key not in ("result", "terminal_at")}
    accepted["status"] = evidence.get("prior_status")
    return (
        evidence == result.get("abandonment_evidence")
        and evidence.get("record_sha256") == _pass_acceptance_digest(accepted)
        and evidence.get("invocation_token") == record.get("invocation_token")
        and evidence.get("process_evidence") in ("pid_dead", "pid_start_time_mismatch")
        and bool(evidence.get("pid_namespace"))
        and _unstarted_acceptance(accepted)
        and _acceptance_lineage_matches(accepted, attempts[:-1])
    )


# Keys a pass record can carry before the engine publishes execution inputs
# (``completion_config``) or its first progress write; the model is invoked only
# after both, so a record shaped like this proves zero execution.
_PREFLIGHT_RECORD_KEYS = frozenset(
    {
        "status",
        "task_ref",
        "lane_id",
        "started_at",
        "session",
        "lane_cycle_binding",
        "invocation_token",
        "completion_config",
        "queue_intent",
        "queue_intent_committed",
        "wave_submission",
        "queue_claim",
    }
)


_PREFLIGHT_HISTORY_OUTCOMES = frozenset({"error", "dispatch_refused", "run_pass_error"})


def _zero_execution_receipt() -> dict[str, Any]:
    local = {"turns": 0, "rounds": 0, "high_finding_count": 0, "routing_history": []}
    return {
        **local,
        "observed_tokens": 0,
        "tokens_complete": True,
        "pass_history": dict(local, routing_history=[]),
    }


def _zero_execution_tokens() -> dict[str, Any]:
    return {
        "usage_source": "unavailable",
        "token_telemetry": False,
        "cumulative_total": None,
        "summary": {"observed_total": 0},
    }


_DETACHED_PRE_MODEL_DEFER_REASONS = frozenset({"vm_admission_refused", "rescue_pending"})


def _detached_refused_accounting(
    job: Mapping[str, Any], pass_state: Mapping[str, Any], *, backend_id: str
) -> dict[str, Any] | None:
    """Zero-execution history for a detached submit refused before publication.

    Only a ledger record verified by ``RemoteJobLedger.refused_without_unit``
    qualifies. Any observed token usage, non-dict progress, or an unexplained
    ``model_call_in_flight`` marker (wrong phase, missing timestamp, or started
    after the job's ``intent_at``) returns ``None`` [SECD-05].
    """
    if not RemoteJobLedger.refused_without_unit(job):
        return None
    progress = pass_state.get("progress")
    if progress is not None:
        if not isinstance(progress, dict):
            return None
        observed = progress.get("observed_tokens")
        if progress.get("tokens_observed") is True or (
            observed is not None and (isinstance(observed, bool) or observed != 0)
        ):
            return None
        in_flight = progress.get("model_call_in_flight")
        if in_flight is not None:
            if not isinstance(in_flight, dict) or in_flight.get("phase") != "execute":
                return None
            started_at = _history_timestamp(in_flight.get("started_at"))
            intent_at = _history_timestamp(job.get("intent_at"))
            if started_at is None or intent_at is None or started_at > intent_at:
                return None
    receipt = {**_zero_execution_receipt(), "backend_id": backend_id or None, "routing_effective": None}
    return {
        "dispatch_receipt": receipt,
        "tokens": {**_zero_execution_tokens(), "cumulative_total": 0},
        "model_dispatched": False,
    }


def _detached_pre_model_deferral_accounting(
    job: Mapping[str, Any], pass_state: Mapping[str, Any], *, backend_id: str
) -> dict[str, Any] | None:
    """Zero-execution history for a detached job the VM deferred before its model.

    Issue #65 deadlock: a detached exit-75 terminal published ``status=done``
    without ``dispatch_receipt``/``tokens``, so every later history fold read
    the lane as doubtful forever.

    What certifies zero execution: the zero-turn certification rests on one
    script invariant, ``rc == 75 => pre-model``. scripts/remote_agent.sh exits
    75 only before the model runner is bound (``_lane_scope_bind_runner``) and
    never between that bind and ``model_process_started``. A static scan in
    test_issue65_remote_exec_exit78_and_detached_rc75.py pins that invariant
    for the post-bind region only as far as it reaches: literal and quoted
    75/78 exits (shell and Python forms), non-literal shell exits other than
    the allow-listed, source-bounded dynamic statuses, and calls to pre-bind
    helpers whose bodies (transitively) contain a literal or quoted 75/78
    form. It does NOT pin a pre-bind helper that forwards a dynamic status
    (``return "$rc"``) nor a ``set -e`` (errexit) child whose 75/78 status
    propagates as the script's exit; those stay review-enforced. This
    function is only as sound as that pin plus review. Nothing here observes
    the VM directly.

    The remaining checks are fail-closed defense-in-depth guards, not the
    proof: an exact integer rc 75 receipt, no supervisor failure, no loss, an
    explicitly recorded pre-model ``defer_reason`` (as ``mark_native_done``
    always stamps; a missing or empty one returns ``None``), and a pass record
    whose ``progress`` shows no in-flight model call or observed usage. Any
    guard tripping returns ``None`` and keeps the fail-closed doubtful
    accounting [SECD-05].
    """
    rc = job.get("rc")
    if type(rc) is not int or rc != 75:
        return None
    if (
        job.get("stage") not in {"done", "completed"}
        or job.get("supervisor_failure") is True
        or job.get("loss_cause") is not None
        or job.get("remote_state") == "lost"
        or job.get("defer_reason") not in _DETACHED_PRE_MODEL_DEFER_REASONS
    ):
        return None
    return _detached_pre_model_accounting(pass_state, backend_id=backend_id)


def _detached_pre_model_accounting(
    pass_state: Mapping[str, Any], *, backend_id: str
) -> dict[str, Any] | None:
    """A proven pre-model end counts as zero only if progress agrees."""
    progress = pass_state.get("progress")
    if progress is not None:
        if not isinstance(progress, dict):
            return None
        if (
            progress.get("model_call_in_flight") is not None
            or progress.get("tokens_observed") is True
            or progress.get("observed_tokens") not in (None, 0)
        ):
            return None
    receipt = {**_zero_execution_receipt(), "backend_id": backend_id or None, "routing_effective": None}
    return {
        "dispatch_receipt": receipt,
        "tokens": {**_zero_execution_tokens(), "cumulative_total": 0},
        "model_dispatched": False,
    }


def _preflight_terminal_with_history(
    published: dict[str, Any], previous_record: dict[str, Any] | None
) -> dict[str, Any]:
    """Give a preflight terminal record the zero-execution history facts it lacks.

    Live 0.3.66 deadlock #5 (Finding #32535 SSHG-HD-03): a preflight exception
    or refusal published ``status=done`` with no ``dispatch_receipt``,
    ``tokens`` or ``producer_question_count``, so every later history fold
    read the lane as incomplete forever. Only a record whose locked
    predecessor proves the engine never started (no execution inputs, no
    progress, no predecessors) is completed, and only with zero counts;
    fields a writer did supply are never replaced.
    """
    result = published.get("result")
    if published.get("status") != "done" or not isinstance(result, dict):
        return published
    # Typed refusals with their own attested shapes (e.g. worktree guards) keep them.
    if result.get("outcome") not in _PREFLIGHT_HISTORY_OUTCOMES:
        return published
    if all(key in result for key in ("dispatch_receipt", "tokens", "producer_question_count")):
        return published
    if previous_record is not None and (
        previous_record.get("status") not in {*_PROCESS_OWNED_ACCEPTANCE_STATUSES, "running"}
        or previous_record.get("wave_submission", True) is not True
        or previous_record.get("completion_config") is not None
        or previous_record.get("superseded_invocations")
        or not previous_record.keys() <= _PREFLIGHT_RECORD_KEYS | {"superseded_invocations"}
    ):
        return published
    if published.get("completion_config") is not None or published.get("superseded_invocations"):
        return published
    if (published.keys() - {"result", "terminal_at"}) - _PREFLIGHT_RECORD_KEYS:
        return published
    completed = dict(result)
    completed.setdefault("dispatch_receipt", _zero_execution_receipt())
    completed.setdefault("tokens", _zero_execution_tokens())
    completed.setdefault("producer_question_count", 0)
    completed.setdefault("model_dispatched", False)
    record = {**published, "result": completed}
    task_ref, lane_id = record.get("task_ref"), record.get("lane_id")
    if record.get("session") is None and isinstance(task_ref, str) and isinstance(lane_id, str):
        # The engine's own default session for a pass that never set one.
        record["session"] = f"{task_ref}-{lane_id}"
    return record


def write_pass_state(
    state_dir: Path,
    pass_id: str,
    payload: dict[str, Any],
    *,
    invocation_token: str | None = None,
    expected_invocation_token: str | None = None,
    expected_record: dict[str, Any] | None = None,
    expected_record_sha256: str | None = None,
    enqueue_intent: dict[str, Any] | None = None,
    queue_claim: str | None = None,
    abandonment_attempts: list[dict[str, Any]] | None = None,
    wave_submission: bool = False,
    require_lane_binding: bool = False,
) -> bool:
    """Publish one pass record under lane SH + per-pass EX (CON-11).

    Returns False without writing when the expected invocation lost authority,
    or when a NEW invocation would supersede a terminal review-cycle-bound
    first publication: that record is the reservation's immutable source
    binding (DATA-14, GRPH-14) and the engine answers the retry read-only.
    ``expected_record_sha256`` is an exact-bytes CAS checked under the
    per-pass lock (decoded records can compare equal for different bytes).
    A CustodyDisposition crashed-pass record is a terminal custody fence:
    no publication may drop its marker or lower its charge.
    The first marker binds the prior status and exact bytes read under lock.
    """
    _completion_remaining()
    assert_no_write_lock_held("pass publication")
    from .invocation_disposition import DispositionHold, _pass_path, ensure_state_directory, publication_allowed

    _pass_path(state_dir, pass_id)
    if invocation_token is not None and re.fullmatch(r"[0-9a-f]{32}", invocation_token) is None:
        raise ValueError("invocation_token must be 32 lowercase hex characters")
    path = _pass_state_path(state_dir, pass_id)
    try:
        ensure_state_directory(path.parent)
    except OSError as exc:
        raise LanePassPublicationRefused("native_state_directory_invalid") from exc
    deadline: float | None = None
    while True:
        hint = read_pass_state(state_dir, pass_id) or {}
        validated_completion = None
        if isinstance(hint.get("completion_config"), dict) and invocation_token in (None, hint.get("invocation_token")):
            validated_completion = _merge_completion_identity(pass_id, hint, payload)
        # A routing retry retains the original lock-acquisition deadline.
        if deadline is None:
            deadline = time.monotonic() + min(1.0, _completion_remaining())
        task_ref, lane_id = _pass_lane_identity(payload, hint)
        with contextlib.ExitStack() as leases:
            if task_ref is not None and lane_id is not None:
                try:
                    lease = leases.enter_context(
                        lane_publication_lease(state_dir, task_ref, lane_id, deadline=deadline)
                    )
                except LifecycleLeaseTimeout as exc:
                    raise LanePassPublicationRefused("lane_pass_publication_busy") from exc
                if lease.borrowed:
                    raise LanePassPublicationRefused("lane_pass_publication_destructive_owner")
            with _pass_publication_lock(path, deadline=deadline):
                previous_record, previous_raw = _read_pass_state_with_raw(state_dir, pass_id)
                if (
                    expected_record is None
                    and previous_record is not None
                    and previous_record.get("status") == "done"
                    and invocation_token in (None, previous_record.get("invocation_token"))
                    and isinstance(previous_record.get("result"), dict)
                    and previous_record["result"].get("reason") == "remote_job_never_sent"
                    # A late progress write copies the result even as it reopens the pass.
                    and (
                        payload.get("status") != "done"
                        or not isinstance(payload.get("result"), dict)
                        or payload["result"].get("reason") != "remote_job_never_sent"
                    )
                ):
                    return False
                if expected_record is not None and previous_record != expected_record:
                    return False
                if expected_record_sha256 is not None and (
                    previous_raw is None or hashlib.sha256(previous_raw).hexdigest() != expected_record_sha256
                ):
                    return False
                if previous_raw is not None:
                    from .nonexecution_history import authenticated_publication_fence

                    # Bytes bound by committed exact-record custody (a reconciled
                    # constructor, a non-execution recovery or a legacy
                    # abandonment) are immutable, whether or not execution
                    # occurred. This uses configured host authority, never payload paths.
                    try:
                        runtime_config = get_runtime_config()
                    except RuntimeError:
                        runtime_config = None
                    if (
                        runtime_config is not None
                        and (Path(runtime_config.workspace_root) / ".git").exists()
                        and Path(runtime_config.state_dir).resolve() == Path(state_dir).resolve()
                    ):
                        try:
                            if authenticated_publication_fence(
                                Path(runtime_config.workspace_root), Path(state_dir), pass_id, previous_raw
                            ):
                                return False
                        except (OSError, ValueError, KeyError, TypeError) as exc:
                            raise LanePassPublicationRefused("nonexecution_custody_invalid") from exc
                # A malformed/link-swapped record is never an absent first
                # publication. The fence and write share this native lock.
                if previous_record is None and os.path.lexists(path):
                    raise LanePassPublicationRefused("native_pass_evidence_invalid")
                if enqueue_intent is not None and (
                    previous_record is not None or invocation_token is None or payload.get("status") != "submitted"
                ):
                    return False
                if previous_record is not None and "queue_intent" in previous_record:
                    from .offload_queue_intent import claimable

                    token = previous_record.get("invocation_token")
                    if invocation_token not in (None, token) or payload.get("status") == "submitted":
                        return False
                    if claimable(previous_record):
                        if expected_record is None or not token or expected_invocation_token != token:
                            return False
                        if payload.get("status") != ("running" if queue_claim is not None else "done"):
                            return False
                    elif queue_claim is not None:
                        return False
                elif queue_claim is not None:
                    return False
                try:
                    if not publication_allowed(
                        state_dir,
                        pass_id,
                        previous_record,
                        invocation_token=invocation_token,
                        expected_invocation_token=expected_invocation_token,
                    ):
                        return False
                except (OSError, DispositionHold) as exc:
                    raise LanePassPublicationRefused("native_disposition_evidence_invalid") from exc
                # A competing first writer may establish a different lane.
                # Retry in total lock order, never acquire a second lane SH here.
                if _pass_lane_identity(payload, previous_record or {}) != (task_ref, lane_id):
                    continue
                if (
                    expected_invocation_token is not None
                    and (previous_record or {}).get("invocation_token") != expected_invocation_token
                ):
                    return False
                if (
                    invocation_token is not None
                    and invocation_token != (previous_record or {}).get("invocation_token")
                    and _terminal_review_cycle_publication(previous_record)
                ):
                    # Decided on the locked record: no supersession history,
                    # rebinding or index refresh for a consumed reservation.
                    return False
                acceptance_owner = payload.get("acceptance_owner")
                # Wave UUIDs are create-only. The process owns the acceptance
                # even though each member now also has an invocation token.
                if wave_submission and (previous_record is not None or invocation_token is None):
                    return False
                if (
                    previous_record is None
                    and enqueue_intent is None
                    and (invocation_token is None or wave_submission)
                    and payload.get("status") == "submitted"
                    and payload.keys() == {"status", "task_ref", "lane_id"}
                ):
                    acceptance_owner = _offload_acceptance_identity()
                published = _merge_pass_state(
                    pass_id, payload, previous_record, invocation_token, hint, validated_completion, not path.exists()
                )
                if wave_submission:
                    binding = published.get("lane_cycle_binding") or {}
                    if require_lane_binding and not (
                        binding.get("row_id")
                        and binding.get("cycle_epoch") is not None
                        and binding.get("worktree_path")
                        and binding.get("branch")
                        and binding.get("source_base_sha")
                    ):
                        # Never freeze an incomplete first binding into native history.
                        return False
                    published["wave_submission"] = True
                published = _preflight_terminal_with_history(published, previous_record)
                if not _custody_disposition_preserved(previous_record, published, previous_raw=previous_raw):
                    return False
                if enqueue_intent is not None:
                    published["queue_intent"] = enqueue_intent
                if queue_claim is not None:
                    published["queue_claim"] = queue_claim
                _terminal_attempt_facts(state_dir, published, previous_record)
                if abandonment_attempts is not None:
                    if previous_record is None or expected_record is None or not abandonment_attempts:
                        return False
                    previous_digest = _pass_acceptance_digest(previous_record)
                    receipt = _read_pass_acceptance_receipt(path, previous_record)
                    if (
                        receipt is None
                        or receipt.get("predecessors", []) != abandonment_attempts[:-1]
                        or abandonment_attempts[-1].get("record_sha256") != previous_digest
                    ):
                        return False
                    _publish_pass_record(
                        _pass_acceptance_path(path),
                        {
                            previous_digest: receipt,
                            _pass_acceptance_digest(published): {
                                "schema": "workbay/offload-abandoned-nonexecution@1",
                                "pass_id": pass_id,
                                "attempts": abandonment_attempts,
                            },
                        },
                    )
                elif (
                    isinstance(acceptance_owner, dict)
                    and published.get("status") in _PROCESS_OWNED_ACCEPTANCE_STATUSES
                    and "queue_intent" not in published
                ):
                    _publish_pass_acceptance_owner(path, published, previous_record, acceptance_owner)
                _publish_pass_record(path, published)
                if (
                    abandonment_attempts is None
                    and previous_record is not None
                    and previous_record.get("status") in _PROCESS_OWNED_ACCEPTANCE_STATUSES
                    and published.get("status") not in _PROCESS_OWNED_ACCEPTANCE_STATUSES
                ):
                    with contextlib.suppress(OSError):
                        _pass_acceptance_path(path).unlink(missing_ok=True)
                if enqueue_intent is not None:
                    # Lock-free readers can see a rename before its directory
                    # sync. Publish proof in the same record only after the
                    # original acceptance is durable.
                    published["queue_intent_committed"] = enqueue_intent["sha256"]
                    _publish_pass_record(path, published)
            # The derived index is short and bounded; lane SH lasts through
            # visibility, while the per-pass lock is already released.
            if task_ref is not None and lane_id is not None:
                try:
                    record_pass_id(
                        state_dir,
                        task_ref=task_ref,
                        lane_id=lane_id,
                        pass_id=pass_id,
                        index_lock_timeout_seconds=max(0.0, deadline - time.monotonic()),
                    )
                except Exception:  # noqa: BLE001 — readers heal the derived index
                    logger.exception("could not record offload pass %s in the lane index", pass_id)
            return True


class PassStateUnreadable(RemoteCompletionDeferred):
    """A failed execution-state read. The persisted bytes retain custody."""

    def __init__(self, pass_id: str, store: str, cause: Exception) -> None:
        super().__init__("pass_state_unreadable", preserve_job=True, store=store)
        self.pass_id = pass_id
        self.error_type = type(cause).__name__

    def hold(self, job_id: str | None = None) -> dict[str, Any]:
        return {
            "ok": False,
            "terminal": False,
            "state": "unknown",
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value if job_id is not None else self.reason,
            "reason": self.reason,
            "pass_id": self.pass_id,
            "job_id": job_id,
            "store": self.store,
            "error_type": self.error_type,
        }


def read_pass_state(state_dir: Path, pass_id: str, *, strict: bool = False) -> dict[str, Any] | None:
    """Read the pass and its custody projection. Strict readers can distinguish absence from read doubt."""
    payload, _ = _read_pass_state_with_raw(state_dir, pass_id, strict=strict)
    return payload


def _read_pass_state_with_raw(
    state_dir: Path, pass_id: str, *, strict: bool = False
) -> tuple[dict[str, Any] | None, bytes | None]:
    from .invocation_disposition import _custody_dir, _pass_path, administrative_view, read_record

    store = _pass_state_path(state_dir, pass_id).name
    try:
        path = _pass_path(state_dir, pass_id)
        try:
            payload, raw = read_record(path)
        except FileNotFoundError:
            return None, None
        store = str(_custody_dir(state_dir, pass_id).relative_to(state_dir))
        view = administrative_view(state_dir, pass_id, payload, raw)
        if view is not None:
            # A read projection only: submitted bytes, execution result and
            # historical accounting remain intact. Native await exposes this
            # separate administrative state in its existing progress view.
            payload["administration"] = view
            payload["observed_execution"] = "UNKNOWN"
            payload["native_admission"] = False
    except (OSError, ValueError) as exc:
        if strict or _ACTIVE_COMPLETION_DEADLINE.get() is not None:
            raise PassStateUnreadable(pass_id, store, exc) from exc
        return None, None
    return payload, raw


# Allow for clock steps and coarse filesystem timestamps around submission.
_DETACHED_SUBMIT_MTIME_MARGIN_SECONDS = 24 * 60 * 60


def _detached_submit_pass_ids(state_dir: Path, job_created_at: object) -> Iterable[str]:
    created = _history_timestamp(job_created_at)
    cutoff = created - _DETACHED_SUBMIT_MTIME_MARGIN_SECONDS if created is not None else None
    if created is not None and created > time.time():
        cutoff = None

    # A pass can only name the job after submission. Lane index rows can be stale.
    with os.scandir(state_dir) as entries:
        for entry in entries:
            if not entry.name.startswith("offload-pass-") or not entry.name.endswith(".json"):
                continue
            if cutoff is not None:
                try:
                    if entry.stat(follow_symlinks=False).st_mtime < cutoff:
                        continue
                except OSError:
                    pass  # Let the strict read decide when metadata is unavailable.
            yield entry.name.removeprefix("offload-pass-").removesuffix(".json")


def _backfill_detached_submit_pass_receipts(
    *,
    state_dir: Path,
    job_id: str,
    current_pass_id: str,
    tokens_payload: dict[str, Any],
    dispatch_receipt: dict[str, Any] | None,
    observed_tokens: int,
    served_model: str | None,
    job_created_at: object = None,
) -> int:
    """Project completed job usage onto earlier submit receipts for that job."""
    if not job_id or observed_tokens <= 0:
        return 0
    if served_model is None and dispatch_receipt is not None:
        model = dispatch_receipt.get("served_model")
        served_model = model if isinstance(model, str) else None

    updated = 0
    try:
        for pass_id in _detached_submit_pass_ids(state_dir, job_created_at):
            if pass_id == current_pass_id:
                continue
            try:
                record = read_pass_state(state_dir, pass_id, strict=True)
                if record is None:
                    continue
                result = record.get("result")
                if not isinstance(result, dict) or result.get("outcome") != OffloadOutcome.REMOTE_JOB_PENDING.value:
                    continue
                # Older receipts can carry the job identity at either level.
                job_ids = (record.get("job_id"), result.get("job_id"))
                if job_id not in job_ids or any(value not in (None, job_id) for value in job_ids):
                    continue
                prior_receipt = result.get("dispatch_receipt")
                receipt = dict(prior_receipt) if isinstance(prior_receipt, dict) else {}
                receipt["observed_tokens"] = observed_tokens
                if served_model:
                    receipt["served_model"] = served_model
                backfilled = {
                    **result,
                    "tokens": tokens_payload,
                    "dispatch_receipt": receipt,
                    "token_accounting": "observed",
                }
                if backfilled != result and write_pass_state(
                    state_dir, pass_id, {**record, "result": backfilled}, expected_record=record
                ):
                    updated += 1
            except Exception as exc:  # best-effort enrichment of an independent receipt
                logger.warning("could not backfill detached submit receipt %s: %s", pass_id, exc)
    except OSError as exc:
        logger.warning("could not scan detached submit receipts in %s: %s", state_dir, exc)
    return updated


def _bounded_finding_fragment(finding: Any) -> str:
    """Return a capped scalar snippet from a finding; never ``str(finding)``.

    A raising ``__str__`` / ``__repr__`` on the finding object must not escape
    the typed-degrade path. Prefer a known text field and slice the string
    before any concatenation.
    """
    if isinstance(finding, dict):
        for key in _FAILURE_PRIOR_ART_FRAGMENT_KEYS:
            value = finding.get(key)
            if isinstance(value, str):
                stripped = value.strip()
                if stripped:
                    return stripped[:FAILURE_PRIOR_ART_QUERY_FRAGMENT_CHARS]
        return ""
    if isinstance(finding, str):
        return finding.strip()[:FAILURE_PRIOR_ART_QUERY_FRAGMENT_CHARS]
    return ""


def _failure_prior_art_query_text(
    *,
    outcome: str,
    failed_stage: str | None,
    lane_id: Any,
    backend: Any,
    model: Any,
    findings: list[Any] | None,
) -> str:
    query_text = (
        f"failed pass outcome={outcome} failed_stage={failed_stage or 'none'} "
        f"lane={lane_id} backend={backend} model={model}"
    )
    if isinstance(findings, list) and findings:
        fragment = _bounded_finding_fragment(findings[0])
        if fragment:
            query_text = f"{query_text} {fragment}"
    return query_text


def _call_related_prior_with_timeout(fn: Any, *, timeout_seconds: float) -> Any:
    """Run *fn* with a wall-clock bound in an abandonable daemon worker.

    A stuck embedding provider raises ``TimeoutError`` instead of blocking
    forever, and the worker cannot delay interpreter shutdown.
    """
    return run_with_daemon_timeout(
        fn,
        timeout_seconds=timeout_seconds,
        timeout_message=f"failure_prior_art lookup timed out after {timeout_seconds}s",
    )


def _attach_failure_prior_art(result: dict[str, Any]) -> None:
    """Annotate a failed, unpublished pass with bounded related-prior lookup.

    Must never raise. A ``timeout`` pass outcome skips the provider (budget
    already exhausted) and attaches the typed timeout degrade. Other attach
    outcomes run ``lookup_related_prior`` inside a wall-clock bound.
    """
    outcome = result.get("outcome")
    if outcome not in FAILURE_PRIOR_ART_OUTCOMES or result.get("commit_landed"):
        return
    if outcome == "timeout":
        result["failure_prior_art"] = dict(_FAILURE_PRIOR_ART_TIMEOUT_PAYLOAD)
        return
    try:
        query_text = _failure_prior_art_query_text(
            outcome=str(outcome),
            failed_stage=result.get("failed_stage"),
            lane_id=result.get("lane_id"),
            backend=result.get("backend"),
            model=result.get("model"),
            findings=result.get("findings") if isinstance(result.get("findings"), list) else None,
        )
        task_ref = str(result.get("task_ref") or "")

        def _call() -> dict[str, Any]:
            return lookup_related_prior(query_text=query_text, task_ref=task_ref)

        result["failure_prior_art"] = _call_related_prior_with_timeout(
            _call,
            timeout_seconds=FAILURE_PRIOR_ART_LOOKUP_TIMEOUT_SECONDS,
        )
    except TimeoutError as exc:
        logger.warning("failure-prior-art lookup timed out: %s", exc)
        result["failure_prior_art"] = dict(_FAILURE_PRIOR_ART_TIMEOUT_PAYLOAD)
    except Exception as exc:  # noqa: BLE001 — never raise from the result builder
        logger.warning("failure-prior-art lookup failed: %s", exc)
        result["failure_prior_art"] = dict(_FAILURE_PRIOR_ART_ERROR_PAYLOAD)


# ---------------------------------------------------------------------------
# Commit gate
# ---------------------------------------------------------------------------


class WorktreeUnrecoverableError(RuntimeError):
    """Git can no longer resolve a path that was admitted as a worktree."""


class _PassAuthorityChanged(RuntimeError):
    """Durable invocation/runtime authority changed after the first source publication."""

    def __init__(self, fields: Sequence[str]) -> None:
        self.fields = tuple(fields)
        super().__init__(f"pass publication authority changed before external execution: {', '.join(self.fields)}")


def _worktree_dirty(worktree_path: Path) -> bool:
    result = subprocess.run(
        ["git", "--no-optional-locks", "-C", str(worktree_path), "status", "--porcelain"],
        capture_output=True,
        text=True,
        check=False,
    )
    # Fail closed: a non-zero git status (corrupt repo, missing binary, permission
    # error) must NOT be read as "clean" — that would silently skip the commit gate
    # and let review run against an unknown tree state. Raise so the caller maps it
    # to a typed error / uncommitted_work rather than proceeding as if clean.
    if result.returncode != 0:
        error_type = WorktreeUnrecoverableError if result.returncode == 128 else RuntimeError
        raise error_type(
            f"git status failed in {worktree_path} (rc={result.returncode}): {result.stderr.strip() or 'no stderr'}"
        )
    return bool(result.stdout.strip())


def _attach_lane_commit_message_readback(
    result: dict[str, Any],
    worktree_path: Path | str,
    *,
    commit_sha: str | None = None,
    forbidden_patterns: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Attach additive commit-message readback and trailer violations on landed commits.

    Fail-open: any git or screening error is logged and never fails the pass.
    """
    if not result.get("commit_landed") and not commit_sha:
        return result
    sha = commit_sha.strip() if isinstance(commit_sha, str) and commit_sha.strip() else None
    if sha is None:
        raw_sha = result.get("commit_sha")
        if isinstance(raw_sha, str) and raw_sha.strip():
            sha = raw_sha.strip()
    if sha is None:
        try:
            sha = _git_stdout(Path(worktree_path), "rev-parse", "HEAD") or None
        except (OSError, RuntimeError, TypeError, ValueError):
            sha = None
    if sha is None:
        checkpoints_raw = result.get("checkpoint_commits")
        if isinstance(checkpoints_raw, list) and checkpoints_raw:
            last_cp = checkpoints_raw[-1]
            if isinstance(last_cp, str) and last_cp.strip():
                sha = last_cp.strip()
    if not sha:
        return result
    try:
        from workbay_orchestrator_mcp.orchestration.commit_subject import (  # noqa: PLC0415
            read_and_screen_lane_commit_message,
        )

        screened = read_and_screen_lane_commit_message(
            worktree_path,
            sha,
            forbidden_patterns=forbidden_patterns,
        )
        result["commit_message"] = screened["commit_message"]
        result["commit_message_violations"] = list(screened["violations"])
    except Exception as exc:  # noqa: BLE001 — readback is additive; fail-open
        logger.warning("lane commit message readback unavailable for %s: %s", sha, exc)
    return result


def build_checkpoint_commit_message(*, lane_id: str, checkpoint_number: int, job_id: str | None = None) -> str:
    """Pure builder for the checkpoint commit subject line.

    Neutral template only: lane id and checkpoint number. No vendor, backend,
    model, or trailer. ``lane_id`` is an *identifier*, not prose: sanitize for
    line-structure safety and length, but never run the commit-subject *prose*
    screen on it. That screen collapses credit-looking identifiers into the
    single fallback ``remote turn``, erasing lane identity from history
    (REVBYL-B-02). Identifier credit is handled by the lane-id sanitizer's
    discriminating digest path instead.
    """
    from workbay_orchestrator_mcp.orchestration.commit_subject import (  # noqa: PLC0415
        sanitize_lane_id_for_commit_message,
    )

    prefix = "wip(offload): "
    suffix = f" checkpoint {checkpoint_number}"
    # Git's hard wrap is on the whole subject, not on the lane_id component alone.
    max_lane_len = max(0, 72 - len(prefix) - len(suffix))
    safe_lane = sanitize_lane_id_for_commit_message(lane_id, max_len=max_lane_len)
    message = f"{prefix}{safe_lane}{suffix}"
    if job_id:
        message = f"{message}\n\nRemote-Job-Id: {job_id}"
    return message


def _checkpoint_commit(
    worktree_path: Path,
    lane_id: str,
    checkpoint_number: int,
    *,
    job_id: str | None = None,
) -> str | None:
    """Create the engine-identity checkpoint commit; return its sha or None."""
    add = subprocess.run(
        ["git", "-C", str(worktree_path), "add", "-A"],
        capture_output=True,
        text=True,
        check=False,
    )
    if add.returncode != 0:
        return None
    message = build_checkpoint_commit_message(lane_id=lane_id, checkpoint_number=checkpoint_number, job_id=job_id)
    checkpoint_pass = _ACTIVE_DETACHED_CHECKPOINT_PASS.get()
    if job_id is not None and checkpoint_pass is not None:
        return _commit_bound_detached_checkpoint(worktree_path, job_id, message, checkpoint_pass)
    history = _ACTIVE_PRODUCTION_HISTORY.get()
    if history is not None and history.prepared and not history.hold:
        return _commit_production_checkpoint(worktree_path, message, history)
    commit = subprocess.run(
        ["git", "-C", str(worktree_path), *_ENGINE_GIT_IDENTITY, "commit", "-m", message],
        capture_output=True,
        text=True,
        check=False,
    )
    if commit.returncode != 0:
        logger.warning(
            "checkpoint commit failed lane_id=%s returncode=%s stderr=%s",
            lane_id,
            commit.returncode,
            (commit.stderr or "")[:500],
        )
        return None
    committed_ref = "HEAD"
    if job_id is not None:
        # Resolve the commit Git just created, rather than a mutable HEAD an
        # operator could move between commit and the checkpoint receipt write.
        created = re.search(r"^\[[^\]\n]* ([0-9a-f]{4,64})\]", commit.stdout or "", re.MULTILINE)
        if created is None:
            return None
        committed_ref = f"{created.group(1)}^{{commit}}"
    sha = subprocess.run(
        ["git", "-C", str(worktree_path), "rev-parse", "--verify", committed_ref],
        capture_output=True,
        text=True,
        check=False,
    )
    return sha.stdout.strip() or None


def _commit_production_checkpoint(worktree: Path, message: str, history: Any) -> str | None:
    """Retain the exact object and parent before publishing a recorded checkpoint."""
    deadline = _bounded_git_probe_deadline(_ACTIVE_COMPLETION_DEADLINE.get())

    def probe(*args: str) -> str:
        result = _run_git_evidence_probe(worktree, *args, deadline=deadline)
        if result is None or result.returncode != 0:
            raise RuntimeError("production checkpoint Git evidence unavailable")
        return result.stdout.strip()

    try:
        parent = probe("rev-parse", "HEAD")
        tree = probe("write-tree")
        oid = probe(
            *_ENGINE_GIT_IDENTITY, "-c", "commit.gpgsign=false", "commit-tree", tree, "-p", parent, "-m", message
        )
        facts = {"oid": oid, "parent": parent, "tree": tree, "expected_ref": "HEAD", "repository": str(worktree)}
        operation_id = history.prepare_checkpoint(facts)
        if operation_id is None:
            return None
        probe("update-ref", "-m", f"commit: {message.splitlines()[0]}", "HEAD", oid, parent)
        history.settle_checkpoint(operation_id, facts)
        return oid
    except (OSError, RuntimeError, _GitEvidenceProbeTimeout) as exc:
        history.unavailable("production_history_unavailable", exc)
        return None


def _commit_bound_detached_checkpoint(
    worktree: Path, job_id: str, message: str, checkpoint_pass: tuple[Path, str]
) -> str | None:
    """Durably prepare an exact commit object before atomically advancing HEAD.

    A kill before or after update-ref leaves the same prepared object available
    to replay. A later commit with a copied job trailer cannot replace its SHA.
    """
    state_dir, pass_id = checkpoint_pass
    state = read_pass_state(state_dir, pass_id) or {}
    deadline = _bounded_git_probe_deadline(_ACTIVE_COMPLETION_DEADLINE.get())

    def probe(*args: str) -> str:
        result = _run_git_evidence_probe(worktree, *args, deadline=deadline)
        if result is None or result.returncode != 0:
            raise RuntimeError("detached checkpoint commit failed")
        return result.stdout.strip()

    try:
        source = probe("rev-parse", "HEAD")
        tree = probe("write-tree")
        receipt = state.get("detached_checkpoint")
        if receipt is not None:
            sha = _recorded_detached_checkpoint(state, job_id)
            if not sha or not isinstance(receipt, dict) or receipt.get("prepared") is not True:
                return None
            if probe("show", "-s", "--format=%P", sha) != source or probe("rev-parse", f"{sha}^{{tree}}") != tree:
                return None
        else:
            sha = probe(
                *_ENGINE_GIT_IDENTITY, "-c", "commit.gpgsign=false", "commit-tree", tree, "-p", source, "-m", message
            )
            write_pass_state(
                state_dir,
                pass_id,
                {**state, "detached_checkpoint": {"job_id": job_id, "head": sha, "prepared": True}},
            )
        history = _ACTIVE_PRODUCTION_HISTORY.get()
        operation_id = None
        facts = {"oid": sha, "parent": source, "tree": tree, "expected_ref": "HEAD", "repository": str(worktree)}
        if history is not None and history.prepared and not history.hold:
            operation_id = history.prepare_checkpoint(facts)
            if operation_id is None:
                return None
        probe("update-ref", "-m", f"commit: {message.splitlines()[0]}", "HEAD", sha, source)
        if operation_id is not None:
            history.settle_checkpoint(operation_id, facts)
        return sha
    except (OSError, RuntimeError, _GitEvidenceProbeTimeout):
        return None


def _recover_production_checkpoints(history: Any, worktree: Path) -> list[str]:
    """Recover only retained exact objects of this pass; never re-run the worker."""
    commits = []
    deadline = _bounded_git_probe_deadline(_ACTIVE_COMPLETION_DEADLINE.get())
    for receipt in history.checkpoint_receipts():
        facts = receipt["payload"]["facts"]
        repo = Path(facts["repository"])
        if repo != worktree:
            # Salvage may have used another explicitly recorded probe repository.
            if not repo.is_dir():
                raise RuntimeError("checkpoint repository unavailable")
        oid = facts["oid"]
        for args, expected in (
            (("show", "-s", "--format=%P", oid), facts["parent"]),
            (("rev-parse", f"{oid}^{{tree}}"), facts["tree"]),
        ):
            result = _run_git_evidence_probe(repo, *args, deadline=deadline)
            if result is None or result.returncode != 0 or result.stdout.strip() != expected:
                raise RuntimeError("retained checkpoint object differs or is missing")
        published = _run_git_evidence_probe(repo, "merge-base", "--is-ancestor", oid, "HEAD", deadline=deadline)
        if published is None or published.returncode != 0:
            raise RuntimeError("retained checkpoint publication is unproven")
        if history.settled(receipt["operation_id"]) is None:
            history.settle_checkpoint(receipt["operation_id"], facts)
        commits.append(oid)
    return commits


def _finish_production_history(
    history: Any, result: dict[str, Any], *, worktree: Path, run_ctx: Any = None, job_record: Any = None
) -> None:
    """Collect actual artifact references, never infer zero from an empty list."""
    from . import offload_pass_recovery as recovery

    clean_ref, artifacts_complete = False, True
    artifacts: dict[str, Any] = {}
    native_commits: list[str] = []
    retained = result.get("production_history", {}).get("settlement_facts")
    if history.resuming and isinstance(retained, dict):
        history.reconcile(result)
        return
    if history.prepared and not history.hold and not history.failed:
        try:
            deadline = _bounded_git_probe_deadline(_ACTIVE_COMPLETION_DEADLINE.get())
            head = _git_stdout(worktree, "rev-parse", "HEAD", deadline=deadline)
            prepares = [
                r
                for r in history.rows
                if r["operation_id"] == history.pass_id and r["evidence_kind"] == "production_prepare"
            ]
            old = (
                prepares[0]["payload"]["facts"]["expected_old_oid"]
                if prepares
                else result.get("completion_config", {}).get("start_head_ref")
            )
            clean_ref = bool(old and head == old and not _worktree_dirty(worktree))
            if (
                result.get("commit_landed")
                and head
                and head != old
                and head not in result.get("checkpoint_commits", [])
            ):
                native_commits.append(head)
            paths = {}
            final_path = getattr(run_ctx, "final_result_path", None)
            if final_path is not None:
                paths["worker_result"] = Path(final_path)
            raw = _safe_final_result(run_ctx).get("raw_payload") if run_ctx is not None else None
            if isinstance(raw, dict):
                for key in (
                    "result_path",
                    "patch_path",
                    "debug_path",
                    "stream_path",
                    "selfverify_path",
                    "uncommitted_path",
                    "phases_path",
                    "provenance_path",
                ):
                    if isinstance(raw.get(key), str) and raw[key]:
                        paths[key] = Path(raw[key])
            if isinstance(job_record, dict):
                paths.update(_detached_artifact_paths((job_record.get("spec") or {}).get("argv"), worktree))
            for name, path in paths.items():
                if not path.is_absolute():
                    path = worktree / path
                try:
                    contents = recovery.regular_file_bytes(path)
                except FileNotFoundError:
                    artifacts[name] = {"path": str(path), "missing": True}
                    artifacts_complete = False
                    continue
                artifacts[name] = {"path": str(path), "sha256": recovery.sha256_hex(contents), "bytes": len(contents)}
        except Exception as exc:  # noqa: BLE001 — unknown artifacts or Git evidence stay pending
            history.unavailable("production_history_unavailable", exc)
    history.finish(
        result,
        clean_ref=clean_ref,
        native_artifacts=artifacts,
        artifacts_complete=artifacts_complete,
        native_commits=native_commits,
    )


def _terminal_production_view(
    result: dict[str, Any],
    *,
    task_ref: Any,
    lane_id: Any,
    pass_id: Any,
    job_id: Any = None,
    seed: dict[str, Any] | None = None,
    detail: str = "terminal has no retained settlement facts",
) -> dict[str, Any]:
    """A terminal read's view with its original open operation reconciled.

    The terminal source bytes are never rewritten: the reconciliation is a
    read projection plus, after an exact owner refresh, one settle under the
    original pass operation_id. Repeated reads append nothing (RES-19).
    """
    view = dict(result)
    if all(isinstance(value, str) and value for value in (task_ref, lane_id, pass_id)):
        from .offload_pass_recovery import OffloadProductionHistory

        history = OffloadProductionHistory(
            task_ref=task_ref, lane_id=lane_id, pass_id=pass_id, job_id=job_id if isinstance(job_id, str) else None
        )
        history.recover_terminal(view, seed=seed, detail=detail)
    return view


def _held_production_view(result: Any) -> Any:
    """A held completion is not terminal: its producer stays open, typed pending.

    Custody holds keep their own result shape; this read-only projection never
    settles, because a non-terminal result carries no settlement facts.
    """
    if not isinstance(result, dict) or result.get("terminal") is not False or "production_history" in result:
        return result
    return _terminal_production_view(
        result,
        task_ref=result.get("task_ref"),
        lane_id=result.get("lane_id"),
        pass_id=result.get("pass_id"),
        job_id=result.get("job_id"),
        detail="detached completion is not terminal; the producer stays open",
    )


def _checkpoint_if_dirty(
    worktree_path: Path,
    lane_id: str,
    checkpoints: list[str],
    *,
    dry_run: bool = False,
) -> bool:
    """Checkpoint any dirty tree. Returns False only when the checkpoint failed.

    ``dry_run=True`` never mutates HEAD: dirty or clean, the probe reports success
    without writing so inspection-mode passes cannot land real commits
    (OFFLOAD-DRY-RUN-COMMITS-TO-THE-BRANCH-UNDER-REVIEW-01).
    """
    if dry_run:
        return True
    if not _worktree_dirty(worktree_path):
        return True
    _completion_remaining()
    job_id = _ACTIVE_DETACHED_JOB_ID.get()
    sha = _checkpoint_commit(worktree_path, lane_id, len(checkpoints) + 1, job_id=job_id)
    if sha is None:
        return False
    checkpoints.append(sha)
    checkpoint_pass = _ACTIVE_DETACHED_CHECKPOINT_PASS.get()
    if job_id is not None and checkpoint_pass is not None:
        state_dir, pass_id = checkpoint_pass
        state = read_pass_state(state_dir, pass_id) or {}
        write_pass_state(
            state_dir,
            pass_id,
            {**state, "detached_checkpoint": {"job_id": job_id, "head": sha}},
        )
    return True


def _remote_lane_key(branch: str) -> str:
    """Mirror ``remote_agent.sh`` LANE_KEY derivation (branch sanitise + 8-hex)."""
    import hashlib  # noqa: PLC0415
    import re  # noqa: PLC0415

    branch_hash = hashlib.sha256(branch.encode("utf-8", errors="surrogatepass")).hexdigest()[:8]
    key = re.sub(r"[^A-Za-z0-9-]", "-", branch)[:40]
    while key.startswith("-"):
        key = key[1:]
    key = key or "lane"
    return f"{key}-{branch_hash}"


def _detached_artifact_paths(argv: Any, worktree_path: Path) -> dict[str, Path]:
    """Read the output paths from a persisted remote-agent build command."""
    if not isinstance(argv, list) or len(argv) < 2 or argv[1] != "build":
        return {}
    output_flags = {
        "--out": "patch",
        "--result-out": "result",
        "--debug-out": "debug",
        "--stream-out": "stream",
        "--selfverify-out": "selfverify",
        "--uncommitted-out": "uncommitted",
        "--phases-out": "phases",
        "--provenance-out": "provenance",
    }
    paths: dict[str, Path] = {}
    for index, value in enumerate(argv[:-1]):
        name = output_flags.get(value) if isinstance(value, str) else None
        target = argv[index + 1]
        if name is None or not isinstance(target, str) or not target.strip():
            continue
        path = Path(target).expanduser()
        if not path.is_absolute():
            path = worktree_path / path
        paths[name] = path
    if "provenance" in paths:
        # The collector installs this separately from its protected ROOT source;
        # an author outbox field or a new public output flag has no authority.
        paths["preflight_effect"] = Path(str(paths["provenance"]) + ".effect")
    return paths


_DETACHED_PATCH_SOURCE_MOVED = "detached_patch_source_moved"


def _recorded_detached_checkpoint(pass_state: dict[str, Any], job_id: str) -> str | None:
    receipt = pass_state.get("detached_checkpoint")
    if receipt is None:
        return None
    if (
        isinstance(receipt, dict)
        and receipt.get("job_id") == job_id
        and isinstance(receipt.get("head"), str)
        and re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", receipt["head"])
    ):
        return receipt["head"]
    return ""  # A malformed or foreign host receipt never falls back to ancestry.


def _detached_checkpoint_refusal(
    *,
    worktree_path: Path,
    patch_file: Path | None,
    job_id: str,
    start_head: str | None,
    checkpoint_head: str | None = None,
    expected_tip: str | None = None,
    checkpoint_prepared: bool = False,
) -> str | None:
    """Bind replay to the source or the exact job checkpoint with its exact patch tree.

    A job trailer on an ancestor cannot certify today's HEAD. Even on HEAD the
    trailer is insufficient: the checkpoint must have the authenticated source
    as its sole parent and contain exactly that source plus the retained patch.
    The private index never touches the lane index or working files.
    """
    if not isinstance(start_head, str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", start_head):
        return _DETACHED_PATCH_SOURCE_MOVED
    if checkpoint_head is not None and (
        not isinstance(checkpoint_head, str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", checkpoint_head)
    ):
        return _DETACHED_PATCH_SOURCE_MOVED
    probe_deadline = _bounded_git_probe_deadline(_ACTIVE_COMPLETION_DEADLINE.get())

    def probe(*args: str, env: dict[str, str] | None = None) -> str:
        result = _run_git_evidence_probe(worktree_path, *args, deadline=probe_deadline, env=env)
        if result is None or result.returncode != 0:
            raise RuntimeError("detached checkpoint probe unavailable")
        return result.stdout.strip()

    try:
        head = probe("rev-parse", "HEAD")
        if expected_tip is not None and head != expected_tip:
            return _DETACHED_PATCH_SOURCE_MOVED
        prepared_at_source = checkpoint_prepared and head == start_head
        if checkpoint_head is not None and head != checkpoint_head and not prepared_at_source:
            return _DETACHED_PATCH_SOURCE_MOVED
        checkpoint = probe("log", "-1", "--format=%H", "--grep", f"^Remote-Job-Id: {job_id}$")
        if prepared_at_source:
            checkpoint = checkpoint_head or ""
        if not checkpoint:
            return None if head == start_head else _DETACHED_PATCH_SOURCE_MOVED
        if (head != checkpoint and not prepared_at_source) or probe(
            "show", "-s", "--format=%P", checkpoint
        ) != start_head:
            return _DETACHED_PATCH_SOURCE_MOVED
        if checkpoint_head is None:
            return _DETACHED_PATCH_SOURCE_MOVED
        if patch_file is None or not patch_file.is_file() or not patch_file.stat().st_size:
            return _DETACHED_PATCH_SOURCE_MOVED
        with tempfile.TemporaryDirectory(prefix="detached-checkpoint-") as scratch:
            env = dict(os.environ, GIT_INDEX_FILE=str(Path(scratch) / "index"))
            probe("read-tree", start_head, env=env)
            probe("apply", "--cached", str(patch_file), env=env)
            expected_tree = probe("write-tree", env=env)
        if probe("rev-parse", f"{checkpoint}^{{tree}}") != expected_tree:
            return _DETACHED_PATCH_SOURCE_MOVED
    except (OSError, RuntimeError, _GitEvidenceProbeTimeout):
        return _DETACHED_PATCH_SOURCE_MOVED
    return None


def _apply_detached_patch_once(
    *,
    worktree_path: Path,
    patch_file: Path | None,
    lane_id: str,
    summary: str,
    job_id: str,
    start_head: str | None = None,
    checkpoint_head: str | None = None,
    checkpoint_prepared: bool = False,
) -> str | None:
    """Use the attached adapter's apply helper and recognize an interrupted replay.

    Returns a typed refusal reason, or None when the patch is applied or this
    job already applied it. ``start_head`` is the authenticated source the VM
    patch was generated against; only it or this job's exact patch checkpoint
    may consume the retained capture, including jobs with no patch.
    """
    _completion_remaining()
    if start_head is None:
        # Legacy direct callers lack a provenance carrier. Product installation
        # supplies the authenticated source explicitly, never this inference.
        deadline = _bounded_git_probe_deadline(_ACTIVE_COMPLETION_DEADLINE.get())
        checkpoint = _run_git_evidence_probe(
            worktree_path, "log", "-1", "--format=%P", "--grep", f"^Remote-Job-Id: {job_id}$", deadline=deadline
        )
        if checkpoint is not None and checkpoint.returncode == 0 and checkpoint.stdout.strip():
            start_head = checkpoint.stdout.strip()
            legacy_head = _run_git_evidence_probe(worktree_path, "rev-parse", "HEAD", deadline=deadline)
            checkpoint_head = (
                legacy_head.stdout.strip() if legacy_head is not None and legacy_head.returncode == 0 else ""
            )
        else:
            source = _run_git_evidence_probe(worktree_path, "rev-parse", "HEAD", deadline=deadline)
            start_head = source.stdout.strip() if source is not None and source.returncode == 0 else ""
    refusal = _detached_checkpoint_refusal(
        worktree_path=worktree_path,
        patch_file=patch_file,
        job_id=job_id,
        start_head=start_head,
        checkpoint_head=checkpoint_head,
        checkpoint_prepared=checkpoint_prepared,
    )
    if refusal is not None:
        return refusal
    if patch_file is None or not patch_file.is_file() or not patch_file.stat().st_size:
        return None
    if _git_stdout(worktree_path, "rev-parse", "HEAD") != start_head:
        # The guard already authenticated the installed checkpoint and its tree.
        return None
    reverse_check = ["git", "-C", str(worktree_path), "apply", "--reverse", "--cached", "--check", str(patch_file)]
    if _ACTIVE_COMPLETION_DEADLINE.get() is None:
        already_staged = subprocess.run(reverse_check, capture_output=True, text=True, check=False).returncode == 0
    else:
        # RES-02/RES-13: the replay check gets only the remaining lifecycle
        # deadline. Overrunning it kills the process group and raises the typed,
        # retryable deadline; a late answer is never an "already applied" None.
        timeout = _completion_remaining()
        proc = subprocess.Popen(
            reverse_check,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=(os.name == "posix"),
        )
        try:
            proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            _terminate_git_probe_group(proc)
            raise CompletionDeadlineExceeded() from exc
        already_staged = proc.returncode == 0
    if already_staged:
        return None
    from workbay_orchestrator_mcp.orchestration.adapters.remote_exec import (  # noqa: PLC0415
        _apply_and_commit,
    )

    _completion_remaining()
    _apply_and_commit(worktree_path, patch_file, lane_id=lane_id, summary=summary, commit=False)
    return None


def _stamp_detached_off_box_capture(
    result_payload: dict[str, Any], raw_payload: dict[str, Any], selfverify_file: Path | None
) -> None:
    """Stamp the off-box self-verify capture where the attached adapter puts it.

    The collected ``--selfverify-out`` file is the only authority. The four-key
    capture lives on the top-level result (read by
    ``worker_daemon._consume_off_box_self_verify`` and the verified-gate writer).
    The enum rides ``raw_payload.self_verify_outcome`` only alongside an accepted
    capture, so a malformed file never leaves a "passed" claim behind. A typed
    absence reason otherwise explains the missing capture. Any capture or enum a
    remote result.json carried is discarded.
    """
    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec  # noqa: PLC0415

    result_payload.pop("off_box_self_verify", None)
    raw_payload.pop("off_box_self_verify", None)
    raw_payload.pop("self_verify_outcome", None)
    raw_payload.pop(remote_exec._OFF_BOX_SELF_VERIFY_ABSENCE_KEY, None)
    if selfverify_file is None:
        return
    read = remote_exec._off_box_self_verify_read(selfverify_file)
    if read.capture is not None:
        result_payload["off_box_self_verify"] = read.capture
        if read.outcome is not None:
            raw_payload["self_verify_outcome"] = read.outcome
    if read.absence_reason is not None:
        raw_payload[remote_exec._OFF_BOX_SELF_VERIFY_ABSENCE_KEY] = read.absence_reason


def _stamp_detached_remainder_evidence(raw_payload: dict[str, Any], uncommitted_file: Path | None) -> None:
    """Stamp dirty-remainder evidence from the observed local artifact, as the adapter does.

    A remote result.json cannot claim a remainder: the four remainder keys and
    ``work_status`` are removed, then restated from ``--uncommitted-out`` alone.
    """
    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec  # noqa: PLC0415

    for key in (
        "uncommitted_remainder_present",
        "uncommitted_remainder_path",
        "uncommitted_remainder_bytes",
        "uncommitted_remainder_read_error",
        "work_status",
    ):
        raw_payload.pop(key, None)
    if uncommitted_file is None:
        return
    raw_payload.update(remote_exec._uncommitted_remainder_payload(uncommitted_file))


def _stamp_detached_source_provenance(
    raw_payload: dict[str, Any],
    provenance_file: Path | None,
    *,
    worktree_path: Path,
    start_head: str | None,
) -> str | None:
    """Stamp the gate-authored source receipt, bound to the recorded source head.

    Returns the adapter's failure reason (``missing``/``malformed``/...) when the
    receipt does not validate against the host branch and the recorded head's tree,
    else None. A worker-authored ``source_provenance`` is never trusted.
    """
    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec  # noqa: PLC0415

    raw_payload.pop("source_provenance", None)
    if provenance_file is None:
        return "missing"
    # Each probe gets only the remaining completion deadline and raises the typed
    # CompletionDeadlineExceeded when it elapses (RES-13).
    bound_head = start_head or _git_stdout(worktree_path, "rev-parse", "HEAD")
    head_tree = _git_stdout(worktree_path, "rev-parse", f"{bound_head}^{{tree}}") if bound_head else ""
    provenance, failure = remote_exec._source_provenance_from_json(
        provenance_file,
        branch=_git_stdout(worktree_path, "rev-parse", "--abbrev-ref", "HEAD"),
        head_sha=bound_head or None,
        head_tree=head_tree or None,
    )
    # A validation that finished after the deadline is never accepted.
    _completion_remaining()
    if provenance is None:
        return failure or "malformed"
    raw_payload["source_provenance"] = provenance
    if provenance.get("model_process_started") is not True:
        raw_payload["execution_failure"] = "model_process_not_started"

    return None


def _refuse_detached_result(result_payload: dict[str, Any], raw_payload: dict[str, Any], reason: str) -> None:
    """Turn a harvested result into a typed, non-green refusal. Nothing is applied."""
    raw_payload["failure_reason"] = reason
    result_payload["handoff_action"] = "needs_guidance"
    result_payload["merge_ready"] = False
    original_summary = str(result_payload.get("summary") or "").strip()
    result_payload["summary"] = f"Detached result refused ({reason}). {original_summary}".rstrip()
    blockers = list(result_payload.get("blockers") or [])
    if reason not in blockers:
        blockers.insert(0, reason)
    result_payload["blockers"] = blockers


def _salvaged_detached_token_usage(
    paths: Mapping[str, Path], *, backend_id: Any, result_outcome: str
) -> dict[str, Any] | None:
    """Observed usage from a detached job's fetched artifacts when its result is unusable (T4).

    Never raises: a telemetry harvest must not cost the collection [AGT-10].
    """

    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec  # noqa: PLC0415

    try:
        usage = remote_exec.harvest_remote_token_usage(
            debug_file=paths.get("debug"),
            stream_file=paths.get("stream"),
            backend_id=backend_id if isinstance(backend_id, str) else None,
        )
    except Exception as exc:  # noqa: BLE001 - telemetry never costs the collection
        logger.warning("salvaged token usage harvest failed (%s): %s", result_outcome, type(exc).__name__)
        return None
    if usage is None:
        return None
    return {**usage, "result_outcome": result_outcome}


def _record_refused_detached_spend(
    job_record: Mapping[str, Any],
    *,
    orchestrator_root: Path,
    worktree_path: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    backend: str,
    model: str | None,
    job_id: str,
    attempt: Any,
    result_outcome: str,
) -> bool:
    """Record a refused detached job's observed spend without installing its result (T4).

    The refusal returns before ``_install_detached_result`` runs, which is the
    only other place a detached job's usage is promoted. The writer dedupes on
    ``remote_job_id``/``remote_job_attempt``, so a replayed refusal records once.
    Best effort: returns whether a row was handed to the writer, never raises.
    """
    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec  # noqa: PLC0415

    try:
        spec = job_record.get("spec")
        spec = spec if isinstance(spec, Mapping) else {}
        job_backend = str(spec.get("backend") or backend)
        paths = _detached_artifact_paths(spec.get("argv"), worktree_path)
        usage = _salvaged_detached_token_usage(paths, backend_id=job_backend, result_outcome=result_outcome)
        if usage is None:
            return False
        usage = {**usage, "remote_job_id": job_id, "remote_job_attempt": attempt}
        duration = remote_exec.remote_turn_duration_seconds(phases_file=paths.get("phases"), token_usage=usage)
        return bool(
            _worker_daemon_module().record_phase_token_usage(
                orchestrator_root=orchestrator_root,
                task_ref=task_ref,
                lane_id=lane_id,
                session=session,
                cycle=0,
                phase="execution",
                backend=job_backend,
                model=model,
                token_usage=usage,
                duration_seconds=duration,
            )
        )
    except Exception as exc:  # noqa: BLE001 - telemetry never costs the refusal
        logger.warning("refused detached job %s spend not recorded: %s", job_id, type(exc).__name__)
        return False


def _install_detached_result(
    *,
    run_ctx: Any,
    job_record: dict[str, Any],
    worktree_path: Path,
    state_dir: Path,
    job_id: str,
    lane_kind: str | None = None,
    start_head: str | None = None,
) -> bool:
    """Load collected result evidence and apply its patch before the shared pass gates.

    ``lane_kind`` is the engine's confirmed authority. This path skips
    ``worker_daemon._execute_phase``, the only other writer of ``run_ctx.lane_kind``,
    so the caller's value is stamped here before the patch gate reads it.
    ``start_head`` is the recorded source the VM patch was generated against.
    """
    spec = job_record.get("spec")
    spec = spec if isinstance(spec, dict) else {}
    paths = _detached_artifact_paths(spec.get("argv"), worktree_path)
    result_file = paths.get("result")
    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec  # noqa: PLC0415

    backend_result = remote_exec._result_from_json(result_file) if result_file is not None else None
    if backend_result is None:
        result_payload: dict[str, Any] = {
            "handoff_action": "needs_guidance",
            "summary": "Detached remote job finished without a readable result artifact.",
            "details": "The collected result.json was absent, oversized, or unparseable.",
            "blockers": ["detached_result_unavailable"],
            "merge_ready": False,
            "raw_payload": {"outcome": "transport_failure", "failure_reason": "detached_result_unavailable"},
        }
        # T4 [OBS-24][OBS-08]: no readable result is not no spend. The stream and
        # debug artifacts were fetched either way; record what they observed,
        # labelled with the failure so the row never implies a completed turn.
        salvaged_usage = _salvaged_detached_token_usage(
            paths, backend_id=spec.get("backend"), result_outcome="detached_result_unavailable"
        )
        if salvaged_usage is not None:
            result_payload["token_usage"] = salvaged_usage
    else:
        backend_result = remote_exec._stamp_backend_result_token_usage(
            backend_result,
            debug_file=paths.get("debug"),
            stream_file=paths.get("stream"),
            backend_id=spec.get("backend"),
        )
        result_payload = backend_result.to_dict()
    raw_payload = result_payload.get("raw_payload")
    raw_payload = dict(raw_payload) if isinstance(raw_payload, dict) else {}
    persisted_stamp = spec.get("remote_exec_mode")
    persisted_mode = (
        persisted_stamp.get("mode")
        if isinstance(persisted_stamp, dict) and persisted_stamp.get("mode") in ("attached", "detached")
        else (persisted_stamp if persisted_stamp in ("attached", "detached") else "detached")
    )
    raw_payload.update(
        {
            "job_id": job_id,
            "attempt": spec.get("attempt", 0),
            "remote_exec_mode": persisted_mode,
            **({"remote_exec_selection": dict(persisted_stamp)} if isinstance(persisted_stamp, dict) else {}),
        }
    )
    _stamp_detached_off_box_capture(result_payload, raw_payload, paths.get("selfverify"))
    _stamp_detached_remainder_evidence(raw_payload, paths.get("uncommitted"))
    provenance_failure = _stamp_detached_source_provenance(
        raw_payload,
        paths.get("provenance"),
        worktree_path=worktree_path,
        start_head=start_head,
    )
    effective_lane_kind = lane_kind if lane_kind is not None else getattr(run_ctx, "lane_kind", None)
    run_ctx.lane_kind = effective_lane_kind
    claims_change = result_payload.get("merge_ready") is True or bool(result_payload.get("changed_files"))
    refusal: str | None = None
    if provenance_failure is not None and (claims_change or effective_lane_kind == "implement"):
        # The attached adapter refuses a claimed change without its receipt; a patch
        # is never applied without one.
        refusal = f"source_provenance_{provenance_failure}"
    elif effective_lane_kind == "implement":
        source_provenance = raw_payload.get("source_provenance") or {}
        authenticated_head = start_head or source_provenance.get("remote_source_commit")
        pass_state = read_pass_state(state_dir, str(spec.get("pass_id") or "unknown")) or {}
        checkpoint_receipt = pass_state.get("detached_checkpoint")
        patch_file = paths.get("patch")
        lane_id = str(spec.get("lane_id") or run_ctx.config.lane_id)
        try:
            refusal = _apply_detached_patch_once(
                worktree_path=worktree_path,
                patch_file=patch_file,
                lane_id=lane_id,
                summary=str(result_payload.get("summary") or ""),
                job_id=job_id,
                start_head=authenticated_head,
                checkpoint_head=_recorded_detached_checkpoint(pass_state, job_id),
                checkpoint_prepared=isinstance(checkpoint_receipt, dict) and checkpoint_receipt.get("prepared") is True,
            )
        except remote_exec.PatchUnreadableError as exc:
            # The host's refusal supersedes the producer's original verdict.
            for key in ("handoff_action", "merge_ready", "outcome"):
                raw_payload.pop(key, None)
            raw_payload.update(failure_reason="salvage_read_error", salvage_patch_cause="salvage_read_error")
            result_payload.update(
                handoff_action="needs_guidance",
                summary="Detached remote patch could not be read (patch_unreadable)",
                details=str(exc).strip()[-500:] or "The host failed to read the collected patch.",
                merge_ready=False,
                blockers=["salvage_read_error", "patch_unreadable"],
                changed_files=[],
                tests_run=[],
            )
        except RuntimeError as exc:
            if "quarantined:" not in str(exc):
                raise
            quarantined = BackendResult(
                handoff_action="needs_guidance",
                summary="Detached remote patch touches git control paths",
                details=str(exc).strip()[-500:],
                merge_ready=False,
                blockers=["control_path_quarantine"],
                changed_files=[],
                raw_payload={**raw_payload, "failure_reason": "control_path_quarantine"},
                off_box_self_verify=result_payload.get("off_box_self_verify"),
            )
            if patch_file is not None:
                quarantined = remote_exec._attach_control_path_review(
                    quarantined, patch_file, worktree_path, lane_id=lane_id, state_root=state_dir
                )
            result_payload.update(quarantined.to_dict())
            raw_payload = result_payload["raw_payload"]
    if refusal is not None:
        _refuse_detached_result(result_payload, raw_payload, refusal)
    result_payload["raw_payload"] = raw_payload

    result_path = state_dir / f"detached-result-{str(spec.get('pass_id') or 'unknown')}.json"
    temporary = result_path.with_name(f"{result_path.name}.tmp-{os.getpid()}")
    try:
        result_path.parent.mkdir(parents=True, exist_ok=True)
        temporary.write_text(json.dumps(result_payload, sort_keys=True), encoding="utf-8")
        with temporary.open("rb") as stream:
            os.fsync(stream.fileno())
        os.replace(temporary, result_path)
        directory_fd = os.open(result_path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except OSError as exc:
        raise _DetachedArtifactPersistenceError(str(exc)) from exc
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError as exc:
            raise _DetachedArtifactPersistenceError(str(exc)) from exc
    run_ctx.final_result_path = result_path
    run_ctx.final_result_snapshot = dict(result_payload)
    # Harvesting a transport result is not evidence of paid model entry.
    run_ctx.current_process_ran = (raw_payload.get("source_provenance") or {}).get("model_process_started") is True
    run_ctx.event_turn_usage_seen = False
    # T3: the attached path times the adapter call; this path never makes it, so
    # the interval comes from VM evidence (the phases record, then the CLI
    # envelope's duration_ms). A stale value from another exec must not be
    # attributed to this job, hence the unconditional reset first.
    run_ctx.last_exec_duration_seconds = None
    # The result is already durably installed above. Telemetry over
    # VM-authored numbers is best effort and must never turn that installed
    # result into a failed collection [AGT-10][B2].
    try:
        run_ctx.last_exec_duration_seconds = remote_exec.remote_turn_duration_seconds(
            phases_file=paths.get("phases"),
            token_usage=(
                result_payload.get("token_usage") if isinstance(result_payload.get("token_usage"), dict) else None
            ),
        )
        config = getattr(run_ctx, "config", None)
        if config is not None:
            _worker_daemon_module()._maybe_record_result_token_telemetry(
                config=config,
                ctx=run_ctx,
                result=result_payload,
                duration_seconds=run_ctx.last_exec_duration_seconds,
            )
    except Exception as exc:  # noqa: BLE001 - telemetry never costs an installed result
        logger.warning("detached job %s token telemetry skipped: %s", job_id, type(exc).__name__)
    # The result artifact carries observed usage even if metrics recording was skipped.
    token_usage = result_payload.get("token_usage")
    if not getattr(run_ctx, "cumulative_tokens", 0) and isinstance(token_usage, dict):
        for usage in (token_usage.get("total"), token_usage.get("last"), token_usage):
            total = usage.get("total_tokens") if isinstance(usage, dict) else None
            if type(total) is int and total > 0:
                run_ctx.cumulative_tokens = total
                break
    return True


def _co_located_remote_sandbox(worktree_path: Path) -> Path | None:
    """Best-effort path to a co-located remote_agent sandbox for this branch.

    When the orchestrator host is the same machine as ``WORKBAY_REMOTE_AGENT_ROOT``
    (gate layout), uncommitted remote work lives under
    ``$HOME/<agent_root>/<LANE_KEY>`` — not under the linked host worktree. Returns
    None when the sandbox is absent or unreadable.
    """
    branch = _git_stdout(worktree_path, "rev-parse", "--abbrev-ref", "HEAD")
    if not branch or branch == "HEAD":
        return None
    try:
        agent_root = resolve_remote_agent_root()
    except ValueError:
        return None
    root = Path(agent_root) if agent_root.startswith("/") else Path.home() / agent_root
    sbx = root / _remote_lane_key(branch)
    if not sbx.is_dir():
        return None
    if (sbx / ".git").exists() or (sbx / ".workbay-lane-sandbox").is_file():
        return sbx
    return None


def _backend_is_remote(backend: str | None) -> bool:
    """True for off-box remote backends whose agent writes outside the host worktree."""
    if not backend:
        return False
    try:
        from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
            backend_runs_self_verify_off_box,
        )

        if backend_runs_self_verify_off_box(backend):
            return True
    except Exception:  # noqa: BLE001 — registry must not break salvage
        pass
    return str(backend).endswith("-remote")


def _salvage_probe_paths(backend: str | None, worktree_path: Path) -> list[Path]:
    """Trees the end-of-pass salvage arm must probe.

    Remote backends: prefer the co-located remote sandbox (where the agent
    actually wrote), then the host worktree (exit-3 may have applied a patch
    there). Local backends: host worktree only.
    """
    host = Path(worktree_path)
    if not _backend_is_remote(backend):
        return [host]
    paths: list[Path] = []
    sbx = _co_located_remote_sandbox(host)
    if sbx is not None:
        paths.append(sbx)
    paths.append(host)
    # De-dupe while preserving order.
    seen: set[str] = set()
    out: list[Path] = []
    for path in paths:
        key = str(path)
        try:
            key = str(path.resolve())
        except OSError:
            pass
        if key in seen:
            continue
        seen.add(key)
        out.append(path)
    return out


def _salvage_checkpoint_if_dirty(
    backend: str | None,
    worktree_path: Path,
    lane_id: str,
    checkpoints: list[str],
    *,
    dry_run: bool = False,
) -> bool:
    """Checkpoint dirty trees across salvage probe paths. Fail only if a dirty tree could not commit."""
    if dry_run:
        return True
    any_failed = False
    for path in _salvage_probe_paths(backend, worktree_path):
        try:
            if not _checkpoint_if_dirty(path, lane_id, checkpoints, dry_run=False):
                any_failed = True
        except RuntimeError:
            any_failed = True
    return not any_failed


def _self_verify_is_inconclusive(self_verify_result: dict[str, Any] | None) -> bool:
    """True when the gate did not meaningfully run tests (unrun), not a red suite.

    Covers pytest zero-collection (exit 4/5), off-box ``not_run`` / harness
    errors, suite-lock deferral, and shell-level syntax rejection (including a
    double-HTML-escaped ``&&``). A genuine red suite must return False so the
    red-gate salvage arm stays separate from the unrun arm.

    Corroboration rule (OFFP-A-R1): ``unrun`` is a claim that no suite ran. Red
    evidence in the tail (pytest failure count / FAILED nodeid / FAILURES
    banner) **vetoes** every unrun signal — stamped outcome, tail regex, and
    inconclusive exit codes alike. Mixed evidence degrades to red (fail-safe),
    never to unrun.
    """
    if not isinstance(self_verify_result, dict):
        return False
    if self_verify_result.get("passed") or self_verify_result.get("skipped"):
        return False
    tail = str(self_verify_result.get("output_tail") or "")
    # Mixed evidence → red. Veto before any unrun promotion path.
    if _SELF_VERIFY_RED_TAIL_RE.search(tail):
        return False
    stamped = self_verify_result.get("self_verify_outcome")
    if stamped in _SELF_VERIFY_UNRUN_OUTCOMES:
        return True
    if _SELF_VERIFY_UNRUN_TAIL_RE.search(tail):
        return True
    try:
        exit_code = int(self_verify_result.get("exit_code"))
    except (TypeError, ValueError):
        return False
    return exit_code in _SELF_VERIFY_INCONCLUSIVE_EXIT_CODES


def _self_verify_gate_status(self_verify_result: dict[str, Any] | None) -> str:
    """Typed gate status for the pass surface: ``passed`` / ``skipped`` / ``unrun`` /
    ``red`` / ``not_reached``.

    Promotes the unrun-vs-red distinction so orchestrators can branch without
    parsing ``output_tail`` prose (findings 3 and 4).

    Total by construction [PIPE-SV-01]. A pass that failed before the
    self-verify phase has no result to classify, and the previous ``None``
    answer made the stamp site skip the key entirely -- so an absent
    ``self_verify_gate`` meant "never reached", "field predates this record",
    and "read the wrong path" at once, and only inference over adjacent fields
    could tell them apart. ``not_reached`` names the state instead. [OBS-08]
    """
    if not isinstance(self_verify_result, dict):
        return "not_reached"
    if self_verify_result.get("skipped"):
        return "skipped"
    if self_verify_result.get("passed"):
        return "passed"
    if _self_verify_is_inconclusive(self_verify_result):
        return "unrun"
    return "red"


# Single source of truth for the max-turns execute contract string (E8FIX-R2-B-01 /
# REF-26). Both the early execute-stop arm and the review→execute reclassification
# arm must use this helper so the bare phrasing and the optional named-cause
# suffix cannot diverge.
_MAX_TURNS_EXECUTE_ERROR_BASE = "execute stopped: max turns reached"


def _max_turns_execute_error_reason(named_exec: str = "") -> str:
    """Contract string for a max_turns execute stop.

    ``named_exec`` is the stripped ``run_ctx.execute_error`` text when the
    adapter-exception path wrote it (worker_daemon run_lane_exec except). On the
    marker path ``execute_error`` stays unset and the bare base string is used.
    """
    named = (named_exec or "").strip()
    if named:
        return f"{_MAX_TURNS_EXECUTE_ERROR_BASE} ({named})"
    return _MAX_TURNS_EXECUTE_ERROR_BASE


def _result_handoff_was_defaulted(probe: dict[str, Any]) -> bool:
    """True when the persisted envelope recorded an omitted/blank handoff_action.

    ``from_dict`` keeps the {merge_ready, needs_guidance} vocabulary and stamps
    provenance onto the serialized result. Classify from those stamps, not from
    whether ``handoff_action`` is present — after defaulting the key is always
    ``needs_guidance``.
    """
    if probe.get("handoff_action_explicit") is False:
        return True
    if probe.get("handoff_action_source") == "defaulted":
        return True
    nested = probe.get("raw_payload")
    return isinstance(nested, dict) and nested.get("handoff_action_source") == "defaulted"


def _guidance_contract_is_invalid(probe: dict[str, Any]) -> bool:
    """Return True for guidance whose only blockers are parse-time advisories."""
    if probe.get("handoff_action") != OffloadOutcome.NEEDS_GUIDANCE.value:
        return False
    if _result_handoff_was_defaulted(probe):
        return False
    raw_payload = probe.get("raw_payload")
    if isinstance(raw_payload, dict) and raw_payload.get("admission_deferred"):
        return False
    return not _guidance_contract_has_concrete_blocker(probe)


def _guidance_contract_has_concrete_blocker(probe: dict[str, Any]) -> bool:
    """Return True when an explicit guidance result includes a worker blocker."""
    if probe.get("handoff_action") != OffloadOutcome.NEEDS_GUIDANCE.value:
        return False
    if _result_handoff_was_defaulted(probe):
        return False
    raw_payload = probe.get("raw_payload")
    if isinstance(raw_payload, dict) and raw_payload.get("admission_deferred"):
        return False
    blockers = probe.get("blockers")
    advisory_notes = _advisory_floor_notes()
    return isinstance(blockers, list) and any(
        isinstance(item, str) and item.strip() and item.strip() not in advisory_notes for item in blockers
    )


_GENUINE_ERROR_MARKERS = (
    "lane verification failed",
    "no parseable findings",
    "record_failed",
    "scope_violation",
    "claim_contradicted_by_evidence",
)
_GENERIC_BLOCKED_HANDOFF_PREFIX = "worker handed a blocked result back for guidance"
_RESULT_LOAD_ERRORS = (
    OSError,
    json.JSONDecodeError,
    RuntimeError,
    TypeError,
    ValueError,
    AttributeError,
)


def _advisory_floor_notes() -> frozenset[str]:
    """Legacy floor notes that are not worker asks.

    Strip the guidance and merge-ready advisories from saved envelopes, so a
    parser note cannot be mistaken for a substantive worker ask.
    """
    # Function-local to match backend_adapter: worker_daemon also loads
    # lane_result as a top-level module.
    from workbay_orchestrator_mcp.orchestration import lane_result as _lane_result

    return frozenset(
        {
            _lane_result._ADVISORY_EMPTY_BLOCKERS,
            _lane_result._ADVISORY_EMPTY_TESTS_RUN,
        }
    )


def _load_result_blockers(wd: Any, path: Any) -> tuple[list[str], str | None, Any]:
    """Load structured blockers, provenance, and adapter markers from one result read.

    Advisory floor notes are stripped: they record a waived schema floor, not
    an orchestrator question.
    """
    if path is None:
        return [], None, None
    try:
        probe = wd._load_result(Path(path))
    except _RESULT_LOAD_ERRORS:
        return [], None, None
    if not isinstance(probe, dict):
        return [], None, None
    raw_blockers = probe.get("blockers")
    blockers: list[str] = []
    if isinstance(raw_blockers, list):
        floor_notes = _advisory_floor_notes()
        for raw in raw_blockers:
            text = str(raw).strip()
            if text and text not in floor_notes:
                blockers.append(text)
    provenance = "defaulted" if _result_handoff_was_defaulted(probe) else None
    return blockers, provenance, probe.get("raw_payload")


def _question_from(
    provenance: str | None,
    blockers: list[str],
    error_reason: str | None,
    raw_payload: Any = None,
    *,
    served: bool = False,
) -> bool:
    """Apply genuine-question precedence, first match wins.

    1. Adapter-owned admission/transport markers, exit 75, or VM defer reason
       → not a question, even for a served turn.
    1b. An unserved turn (including unknown served evidence) whose blockers
        or error_reason name ``vm_<gauge> saturation`` → not a question.
    2. Non-empty blockers → genuine question.
    3. A typed genuine error marker → genuine question.
    4. Defaulted provenance → not a question.
    5. Empty error_reason → not a question.
    6. Generic blocked-handoff template → not a question.
    7. Any more specific error_reason → genuine question.
    """
    if isinstance(raw_payload, dict) and (
        raw_payload.get("admission_deferred") is True
        or raw_payload.get("transport_failure") is True
        or raw_payload.get("outcome") in ("admission_deferred", "transport_failure")
    ):
        return False
    if isinstance(raw_payload, dict):
        if any(raw_payload.get(key) == 75 for key in ("exit_code", "agent_exit_code", "remote_exit_code")):
            return False
        defer_reason = raw_payload.get("defer_reason")
        if isinstance(defer_reason, str) and defer_reason.casefold().startswith("vm_"):
            return False
    if not served and any(
        re.search(r"\bvm_[a-z0-9_]+\s+saturation\b", text.casefold()) for text in [*blockers, error_reason or ""]
    ):
        return False
    if blockers:
        return True
    text = (error_reason or "").strip()
    lowered = text.casefold()
    if any(marker in lowered for marker in _GENUINE_ERROR_MARKERS):
        return True
    if provenance == "defaulted":
        return False
    if not text:
        return False
    if lowered.startswith(_GENERIC_BLOCKED_HANDOFF_PREFIX):
        return False
    return True


def _handoff_carries_genuine_question(
    *,
    error_reason: str | None,
    run_ctx: Any,
    wd: Any,
) -> bool:
    """Fail-closed detector: only reclassify completed_unreviewed when no real ask.

    Precedence, first match wins:

    1. Adapter-owned admission-deferred or transport-failure markers → not a question.
    1b. An unserved turn (including unknown served evidence) whose blockers
        or error_reason name ``vm_<gauge> saturation`` → not a question.
    2. Non-empty structured blockers on the result file (excluding
       per-action floor advisories) → genuine question.
    3. error_reason carrying a typed genuine marker (lane verification,
       parseable-findings, record_failed, scope_violation,
       claim_contradicted_by_evidence) → genuine question.
    4. Defaulted provenance with no structured blocker → not a question,
       whatever the error_reason text.
    5. Empty error_reason → not a question.
    6. Generic blocked-handoff template → not a question.
    7. Any more specific error_reason → genuine question.
    """
    result_path = getattr(run_ctx, "final_result_path", None)
    blockers, provenance, raw_payload = _load_result_blockers(wd, result_path)
    return _question_from(provenance, blockers, error_reason, raw_payload)


def _ceremony_status_for(run_ctx: Any) -> str:
    """Classify handoff/reporting ceremony from run_ctx (always one of CEREMONY_STATUSES).

    ``handoff_exit`` defaults to 1 (fail-closed) even when no submit was attempted,
    so ``handoff_attempted`` is the required precondition for failed/clean.
    Attempted + exit ``None`` is failed (unknown submit), not clean.
    """
    if run_ctx is None or not getattr(run_ctx, "handoff_attempted", False):
        return CEREMONY_STATUS_NOT_ATTEMPTED
    exit_code = getattr(run_ctx, "handoff_exit", None)
    if exit_code == 0:
        return CEREMONY_STATUS_CLEAN
    return CEREMONY_STATUS_FAILED


def _worker_guidance_blockers(run_ctx: Any) -> list[str]:
    """Return substantive blockers from an explicit worker guidance result.

    Parser advisory floor notes record a waived schema floor, not a worker
    ask. An empty guidance request that only carries those notes is not
    substantive and must not keep a failed handoff on the guidance path.
    """
    blockers = getattr(run_ctx, "worker_blockers", None)
    if not isinstance(blockers, list):
        return []
    floor_notes = _advisory_floor_notes()
    substantive: list[str] = []
    for item in blockers:
        if not isinstance(item, str):
            continue
        text = item.strip()
        if text and text not in floor_notes:
            substantive.append(text)
    return substantive


def _worker_requested_guidance(run_ctx: Any) -> bool:
    """True when the worker's submitted result explicitly requested guidance."""
    return getattr(run_ctx, "worker_handoff_action", None) == "needs_guidance" and bool(
        _worker_guidance_blockers(run_ctx)
    )


# ``timeout(1)`` exits 124 when it kills the command it was supervising. 106
# passes in the ``.task-state`` corpus ended on this status and every one was
# filed under the generic handoff message, so a deadline problem was never once
# legible as a deadline problem.
HANDOFF_EXIT_TIMEOUT = 124


def _handoff_failure_reason(run_ctx: Any) -> str | None:
    """Name the handoff failure by its ``(attempted, exit)`` cell; ``None`` when clean.

    The terminal used to branch on ``handoff_exit != 0`` alone and emit one
    fixed string. That reads one dimension of a two-dimensional state, and
    ``handoff_exit`` defaults to 1 fail-closed when nothing was submitted (see
    ``_ceremony_status_for``), so "the submit failed" and "no submit ever ran"
    arrived at the operator as the same sentence. Across the 3772 recorded
    passes that sentence covers 618 of them -- 16% -- with at least three
    distinct causes underneath and 294 of them holding a landed commit.

    Every cell is enumerated here rather than left to fall through to a
    neighbour, and the residual cell (any other non-zero status) is total by
    construction: it formats the code it was given, so a status this function
    has never seen still reaches the operator intact. [GRPH-27] [OBS-08]
    """
    status = _ceremony_status_for(run_ctx)
    if status == CEREMONY_STATUS_CLEAN:
        return None
    if status == CEREMONY_STATUS_NOT_ATTEMPTED:
        # Deliberately quotes no exit code: the stored 1 is this module's
        # fail-closed default, not something the submit reported.
        return (
            "review phase ended without a handoff: submit was never attempted "
            "(recorded status is the fail-closed default, not an observed result)"
        )
    exit_code = getattr(run_ctx, "handoff_exit", None)
    if exit_code is None:
        return "review handoff submit ended with an unknown exit status"
    if exit_code == HANDOFF_EXIT_TIMEOUT:
        return (
            f"review handoff submit timed out (exit {HANDOFF_EXIT_TIMEOUT}: "
            "timeout(1) killed the submit at its deadline)"
        )
    return f"review handoff submit failed (exit {exit_code})"


# Post-review lane-check statuses that are not an explicit pass. Unknown is
# fail-closed: a verification failure must stay a verification class.
_POST_REVIEW_GATE_NON_PASS_STATUSES = frozenset({"skipped", "failed", "system_error", "timed_out", "unknown"})
_POST_REVIEW_GATE_NOT_RUN_REASONS = frozenset({"make_abort", "missing_target", "no_rail_token", "unresolvable_command"})


def _exhaustion_review_residual(review_output: Any, *, wd: Any, run_ctx: Any) -> dict[str, Any] | None:
    """Typed residual when review cycles end on recorded findings.

    HIGH skips the lane-check. MEDIUM and LOW run ``wd._verify_phase`` once.
    Severity comes from ``blocking_findings``, the same rule as the review loop.
    A lane-check exception is ``lane_check: error`` with its reason (RES-13).
    """
    if not isinstance(review_output, dict):
        return None
    raw_findings = review_output.get("findings")
    if not isinstance(raw_findings, (list, tuple)):
        return None
    typed = [item for item in raw_findings if isinstance(item, dict)]
    if not typed:
        return None
    from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
        blocking_findings,
        residual_max_severity,
    )

    recorded = review_output.get("recorded_finding_ids")
    if not isinstance(recorded, list):
        recorded = review_output.get("recorded_ids")
    if not isinstance(recorded, list):
        recorded = [item.get("finding_id") for item in typed]
    recorded_ids = [str(item) for item in recorded if isinstance(item, str) and item]
    raw_unrecorded = review_output.get("unrecorded_ids")
    unrecorded_ids = (
        [str(item) for item in raw_unrecorded if isinstance(item, str) and item]
        if isinstance(raw_unrecorded, list)
        else []
    )
    block: dict[str, Any] = {
        "max_severity": residual_max_severity(typed),
        "recorded_ids": recorded_ids,
        "unrecorded_ids": unrecorded_ids,
    }
    result_parse = review_output.get("result_parse")
    if isinstance(result_parse, str) and result_parse:
        block["result_parse"] = result_parse
    high_residual = any(str(item.get("severity") or "").strip().upper() == "HIGH" for item in blocking_findings(typed))
    if high_residual:
        block["lane_check"] = "not_run_high_residual"
        return block
    try:
        gate = wd._verify_phase(run_ctx, review_output)
    except Exception as exc:  # noqa: BLE001 — typed residual, never a silent pass
        block["lane_check"] = "error"
        block["reason"] = str(exc)
        return block
    block["lane_check"] = "passed" if _post_review_gate_passed(gate) else "failed"
    return block


def _post_review_gate_passed(gate_result: Any) -> bool:
    """True only when the post-review lane-check explicitly passed.

    Fail-closed: skip / system-error / timeout / unknown / missing are not a pass.
    A boolean True is accepted for tests and historical bool-only callers.
    """
    if gate_result is True:
        return True
    if isinstance(gate_result, dict):
        status = str(gate_result.get("status") or "").strip().casefold()
        if gate_result.get("skipped") or status in _POST_REVIEW_GATE_NON_PASS_STATUSES:
            return False
        return gate_result.get("passed") is True and status in {"", "passed"}
    return False


def _post_review_gate_outcome(gate_result: Any, *, pass_process_ran: bool) -> tuple[str, str]:
    """Classify a non-passing post-review gate without losing its reason."""
    reason = ""
    status = ""
    if isinstance(gate_result, dict):
        status = str(gate_result.get("status") or "").strip().casefold()
        reason = str(gate_result.get("reason") or "").strip()
    if status == "system_error" and reason in _POST_REVIEW_GATE_NOT_RUN_REASONS:
        return OffloadOutcome.VERIFICATION_SKIPPED.value, f"verification_skipped:{reason}"
    if status == "system_error":
        return (
            OffloadOutcome.VERIFICATION_HARNESS_ERROR.value,
            f"verification_harness_error:{reason or 'unknown'}",
        )
    if not pass_process_ran:
        suffix = f": {reason}" if status == "system_error" and reason else ""
        return (
            OffloadOutcome.NEEDS_GUIDANCE.value,
            f"lane verification failed after review convergence{suffix}",
        )
    if status == "system_error" and reason:
        return (
            OffloadOutcome.VERIFICATION_FAILED.value,
            f"lane verification failed after review convergence: {reason}",
        )
    return OffloadOutcome.VERIFICATION_FAILED.value, "lane verification failed after review convergence"


def _post_review_gate_blocks_ceremony_reclass(gate_result: Any) -> bool:
    """True when a post-review gate ran and did not pass.

    ``None`` means the gate never ran (review did not converge); that is not a
    verification failure to preserve, so it does not block ceremony reclass.
    An explicit non-pass — False, skip, system-error, timeout, unknown — does.
    """
    if gate_result is None:
        return False
    return not _post_review_gate_passed(gate_result)


def _work_status_for(commit_landed: bool) -> str:
    return WORK_STATUS_LANDED if commit_landed else WORK_STATUS_NOT_LANDED


def _self_verify_not_failed(self_verify_result: dict[str, Any] | None) -> bool:
    """True when self_verify is absent, skipped, or passed (not a red suite)."""
    if not isinstance(self_verify_result, dict):
        return True
    if self_verify_result.get("skipped"):
        return True
    return bool(self_verify_result.get("passed"))


def _budget_trip_work_landed(
    *,
    failed_stage: str | None,
    commit_landed: bool,
    self_verify_result: dict[str, Any] | None,
) -> bool:
    """True when a token-budget trip stopped a lane whose work already landed green.

    The budget governor is an admission bound on further agent turns, not a
    verdict on the work: the post-commit trip sits between the commit gate and
    review, so the product is already committed and self-verified. Typing that
    as token_budget_exceeded (plus a task-wide blocker) reads as a failure and
    misleads orchestrators into treating delivered work as lost.
    """
    if failed_stage in ("execute", "self_verify"):
        return False
    if not commit_landed:
        return False
    return _self_verify_not_failed(self_verify_result)


def _final_result_merge_ready_clean(run_ctx: Any, wd: Any) -> bool:
    """True when the lane's final result is merge_ready with no structured blockers.

    Used to stop a green, merge-ready worker reply from being stuck as
    needs_guidance solely because a findings block was absent or the generic
    blocked-handoff template was applied (ENGINE-NEEDS-GUIDANCE-MISREPORTS…).
    """
    try:
        result_path = getattr(run_ctx, "final_result_path", None)
        if result_path is None:
            return False
        probe = wd._load_result(Path(result_path))
        if not isinstance(probe, dict):
            return False
        if str(probe.get("handoff_action") or "").strip() != "merge_ready":
            return False
        raw_blockers = probe.get("blockers")
        if isinstance(raw_blockers, list) and any(str(b).strip() for b in raw_blockers):
            return False
        return True
    except (OSError, json.JSONDecodeError, RuntimeError, TypeError, ValueError, AttributeError):
        return False


def _maybe_reclassify_completed_unreviewed(
    *,
    outcome: str,
    failed_stage: str | None,
    commit_landed: bool,
    self_verify_result: dict[str, Any] | None,
    error_reason: str | None,
    run_ctx: Any,
    wd: Any,
    task_ref: str | None = None,
    lane_id: str | None = None,
    baseline_report_id: int = 0,
) -> tuple[str, str | None, str | None]:
    """OL-PF2 fail-closed guard for ``completed_unreviewed``.

    May reclassify only when:
    - outcome is needs_guidance
    - self_verify passed (or was a no-op skip / absent)
    - commit_landed is true
    - failed_stage is NOT execute or self_verify
    - the handoff ceremony did not fail (attempted + exit != 0 stays needs_guidance)
    - handoff carries no genuine question
      OR the final result is merge_ready with empty blockers (engoutcome finding 2)
    - latest worker report is not a composer-violation handoff

    Returns (outcome, failed_stage, error_reason).
    """
    if outcome != "needs_guidance":
        return outcome, failed_stage, error_reason
    if failed_stage in ("execute", "self_verify"):
        return outcome, failed_stage, error_reason
    if not commit_landed:
        return outcome, failed_stage, error_reason
    if not _self_verify_not_failed(self_verify_result):
        return outcome, failed_stage, error_reason
    # A failed submit is not a no-question green lane. The ceremony helper
    # rewrites needs_guidance when the gate passed; when it did not, this
    # fallback must still refuse so ceremony_failed never becomes
    # completed_unreviewed. Consult a real bool only — mock run_ctx objects
    # in older pins leave MagicMock attributes here.
    if getattr(run_ctx, "handoff_attempted", False) is True and getattr(run_ctx, "handoff_exit", None) != 0:
        return outcome, failed_stage, error_reason
    # Fail closed without identity: report-backed guards cannot run safely
    # (SECD-05). Skipping them would reclassify without consulting durable evidence.
    if not task_ref or not lane_id:
        return outcome, failed_stage, error_reason
    # Load the fresh report once for composer + durable-blocker checks. Do not
    # depend on run_ctx.final_result_path here: a successful blocked handoff
    # deletes that file after persisting blockers into worker_reports (OBS-08).
    report = _fresh_worker_report(task_ref, lane_id, baseline_report_id)
    # Composer violation must never look like green completed_unreviewed (and
    # must stay needs_guidance so salvage stays gated off that report shape).
    if report is not None and _is_composer_violation_handoff_report(report):
        return outcome, failed_stage, error_reason
    # Real structured blockers survive only on the durable report after handoff
    # success cleans the result file — refuse reclass when any are present (AGT-10).
    if report is not None and _report_carries_blockers(report):
        return outcome, failed_stage, error_reason
    # Green merge_ready with empty blockers is never a genuine "blocked for
    # guidance" result — even when the engine error string mentions a missing
    # findings block or the generic blocked template (engoutcome finding 2).
    if _final_result_merge_ready_clean(run_ctx, wd):
        return "completed_unreviewed", None, None
    if _handoff_carries_genuine_question(error_reason=error_reason, run_ctx=run_ctx, wd=wd):
        return outcome, failed_stage, error_reason
    return "completed_unreviewed", None, None


def _maybe_reclassify_ceremony_failed(
    *,
    outcome: str,
    failed_stage: str | None,
    commit_landed: bool,
    self_verify_result: dict[str, Any] | None,
    run_ctx: Any,
    post_review_gate: Any = None,
) -> str:
    """Reclassify a failed outcome when work landed but its ceremony did not.

    Fail-closed: never widens success enums or failed execute/self-verify work.
    Rewrites ``error`` / engine-generated ``needs_guidance`` when commit_landed
    is true and the only terminal failure is a failed handoff attempt downstream
    of product execution and verification. An explicit worker guidance result
    with structured blockers retains ``needs_guidance``
    (ENGINE-HANDOFF-SUBMIT-FAILURE-REPORTS-ERROR-FOR-COMPLETED-LANE).
    A post-review gate that did not pass (including skip / system-error /
    timeout / unknown) is a verification failure and is never rewritten to
    ceremony_failed, even when submit also failed. Rewriting ``needs_guidance``
    here is what keeps a failed ceremony from falling through to
    ``completed_unreviewed``.
    """
    if outcome not in ("error", "needs_guidance"):
        return outcome
    # An explicit worker question remains a guidance outcome even when its
    # submit could not reach the receiver. The failed submit is surfaced on the
    # independent ceremony axis; it does not erase the worker's product intent.
    if outcome == "needs_guidance" and _worker_requested_guidance(run_ctx):
        return outcome
    if not commit_landed:
        return outcome
    # A landed commit is durable product evidence even when review fails before
    # handoff submit; keep execute/self-verify failures fail-closed [OBS-08][OBS-04].
    if failed_stage in ("execute", "self_verify"):
        return outcome
    if not _self_verify_not_failed(self_verify_result):
        return outcome
    # Post-review lane-check is product verification. Refuse the rewrite when
    # that gate did not pass so a crossed submit failure cannot erase it.
    if _post_review_gate_blocks_ceremony_reclass(post_review_gate):
        return outcome
    # Keep this classifier aligned with the status exposed to callers: ceremony
    # that never ran is not_attempted, and an exit-0 blocked handoff is clean.
    if _ceremony_status_for(run_ctx) != CEREMONY_STATUS_FAILED:
        return outcome
    return "ceremony_failed"


# ---------------------------------------------------------------------------
# Worker end-state contract (PR-09/PR-10): evidence + engine-recorded closure
# ---------------------------------------------------------------------------


_GIT_EVIDENCE_PROBE_MAX_SECONDS = 20.0
_PRODUCT_TREE_PROBE_MAX_SECONDS = 120.0
_ACTIVE_GIT_PROBE_MAX_SECONDS: ContextVar[float | None] = ContextVar(
    "active_git_probe_max_seconds",
    default=None,
)


class _GitEvidenceProbeTimeout(TimeoutError):
    """A product-identity or lineage Git probe exceeded its deadline."""


def _bounded_git_probe_deadline(deadline: float | None) -> float:
    active_max = _ACTIVE_GIT_PROBE_MAX_SECONDS.get()
    cap = _GIT_EVIDENCE_PROBE_MAX_SECONDS if active_max is None else active_max
    bounded = time.monotonic() + cap
    if deadline is not None:
        bounded = min(bounded, deadline)
    return bounded


def _terminate_git_probe_group(proc: subprocess.Popen[str]) -> None:
    """Terminate Git and any filter/helper children started by its probe."""
    try:
        if os.name == "posix":
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.kill()
        except OSError:
            pass
    try:
        proc.communicate(timeout=1)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
        except OSError:
            pass
        try:
            proc.communicate(timeout=1)
        except subprocess.TimeoutExpired:
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    stream.close()
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass


def _run_git_evidence_probe(
    worktree_path: Path,
    *args: str,
    deadline: float | None = None,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str] | None:
    """Run an evidence Git probe with a process-group timeout and cleanup."""
    bounded_deadline = _bounded_git_probe_deadline(deadline)
    timeout = bounded_deadline - time.monotonic()
    if timeout <= 0:
        raise _GitEvidenceProbeTimeout("Git evidence probe deadline elapsed")
    command = ["git", "-C", str(worktree_path), *args]
    probe_env = dict(os.environ if env is None else env)
    probe_env["GIT_OPTIONAL_LOCKS"] = "0"
    try:
        proc = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=probe_env,
            start_new_session=(os.name == "posix"),
        )
    except OSError:
        return None
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        _terminate_git_probe_group(proc)
        raise _GitEvidenceProbeTimeout("Git evidence probe timed out") from exc
    return subprocess.CompletedProcess(command, proc.returncode, stdout, stderr)


def _git_stdout(worktree_path: Path, *args: str, deadline: float | None = None) -> str:
    """Return a Git read's stripped stdout, or "" when Git reports failure.

    RES-13: inside a completion the read gets only the remaining lifecycle
    deadline, never a fresh budget of its own. Overrunning it kills the probe's
    process group and raises the typed, retryable CompletionDeadlineExceeded; a
    timeout is never an empty answer. An explicit pass deadline also bounds
    source capture before completion; other reads retain their existing behavior.
    """
    command = ["git", "-C", str(worktree_path), *args]
    if deadline is not None:
        result = _run_git_evidence_probe(worktree_path, *args, deadline=deadline)
        return result.stdout.strip() if result is not None and result.returncode == 0 else ""
    if _ACTIVE_COMPLETION_DEADLINE.get() is None:
        result = subprocess.run(command, capture_output=True, text=True, check=False)
        return result.stdout.strip() if result.returncode == 0 else ""
    timeout = _completion_remaining()
    proc = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=(os.name == "posix"),
    )
    try:
        stdout, _stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        _terminate_git_probe_group(proc)
        raise CompletionDeadlineExceeded() from exc
    return stdout.strip() if proc.returncode == 0 else ""


_OFFLOAD_TEST_TREE_PREFIX = "offload-test-tree-"
# Bound leftover removal so one probe cannot scan-delete without a limit (RES-07).
_OFFLOAD_TEST_TREE_RECLAIM_LIMIT = 8
_OFFLOAD_TEST_TREE_LEASE = "owner.lease"
_OFFLOAD_TEST_TREE_CUSTODY = ".custody-"


def _offload_test_tree_custody(path: Path, directory: os.stat_result) -> Path:
    # Bind the alias to the directory inode, so pathname reuse cannot confer custody.
    return path.with_name(f"{path.name}{_OFFLOAD_TEST_TREE_CUSTODY}{directory.st_dev}-{directory.st_ino}")


def _reclaim_offload_test_tree_custody(path: Path) -> bool:
    """Reap an alias left by interruption after the directory was removed."""
    name, separator, identity = path.name.rpartition(_OFFLOAD_TEST_TREE_CUSTODY)
    if not separator or re.fullmatch(r"[0-9]+-[0-9]+", identity) is None:
        return False
    lease = None
    try:
        lease = os.open(path, os.O_RDWR | os.O_NOFOLLOW)
        if not stat.S_ISREG(os.fstat(lease).st_mode):
            return False
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if path.with_name(name).exists():
            return False
        current, opened = path.stat(follow_symlinks=False), os.fstat(lease)
        if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
            return False
        path.unlink()
        return True
    except OSError:
        return False
    finally:
        if lease is not None:
            os.close(lease)


def _allocate_offload_test_tree(temp_root: Path) -> tuple[Path, int]:
    """Lock before publication: expose the marker only after locking its inode,
    then publish the directory. Each open file description has its own flock, including
    same-process threads. Kernel close on process death releases custody.
    """
    staging = Path(tempfile.mkdtemp(prefix="." + _OFFLOAD_TEST_TREE_PREFIX, dir=temp_root))
    lease = None
    try:
        pending_marker = staging / ("." + _OFFLOAD_TEST_TREE_LEASE)
        lease = os.open(pending_marker, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.rename(pending_marker, staging / _OFFLOAD_TEST_TREE_LEASE)
        published = staging.with_name(staging.name[1:])
        staging.rename(published)
        return published, lease
    except BaseException:
        try:
            _release_offload_test_tree(staging, event="offload_test_tree_cleanup_failed")
        finally:
            if lease is not None:
                os.close(lease)
        raise


def _reclaim_offload_test_tree(path: Path) -> bool:
    """Delete only after nonblocking proof of abandonment; unknown legacy
    directories and symlink markers do not supply that proof. Never create a
    replacement marker: all owners/reclaimers must lock the same inode.
    """
    directory = lease = None
    try:
        directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            lease = os.open(_OFFLOAD_TEST_TREE_LEASE, os.O_RDWR | os.O_NOFOLLOW, dir_fd=directory)
        except FileNotFoundError:
            lease = os.open(_offload_test_tree_custody(path, os.fstat(directory)), os.O_RDWR | os.O_NOFOLLOW)
        if not stat.S_ISREG(os.fstat(lease).st_mode):
            return False
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # A competing reclaimer may already have removed this directory. Keep
        # the lock through removal and check the pathname still names our inode.
        current = path.stat(follow_symlinks=False)
        opened = os.fstat(directory)
        if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
            return False
        _release_offload_test_tree(path, event="offload_test_tree_leftover_remains")
        return True
    except OSError:
        return False
    finally:
        if lease is not None:
            os.close(lease)
        if directory is not None:
            os.close(directory)


def _release_offload_test_tree(path: Path, *, event: str) -> None:
    """Remove one probe temp directory. A removal OSError is logged, not raised.

    The caller both allocates and releases the directory (RES-20). Contain the
    removal failure here (RES-13) and emit one WARNING with errno, path, and why
    the directory remains (OBS-08). Equivalent to TemporaryDirectory
    ignore_cleanup_errors, plus the warning that flag would swallow.
    """
    try:
        if path.is_symlink():
            logger.warning("%s errno=%s path=%s reason=%s", event, None, path, "refusing to remove a symlink")
            return
        custody = _offload_test_tree_custody(path, path.stat(follow_symlinks=False))
        marker = path / _OFFLOAD_TEST_TREE_LEASE
        if marker.exists():
            # Hard-link before destructive progress, retaining the locked inode
            # outside rmtree's reach even on BaseException or process death.
            try:
                os.link(marker, custody, follow_symlinks=False)
            except FileExistsError:
                original = marker.stat(follow_symlinks=False)
                retained = custody.stat(follow_symlinks=False)
                if (original.st_dev, original.st_ino) != (retained.st_dev, retained.st_ino):
                    raise FileExistsError("custody inode mismatch")
        shutil.rmtree(path)
        custody.unlink(missing_ok=True)
    except FileNotFoundError:
        return
    except OSError as exc:
        logger.warning(
            "%s errno=%s path=%s reason=%s",
            event,
            exc.errno,
            path,
            exc.strerror or type(exc).__name__,
        )


def _product_tree_seed_is_file(path: Path) -> bool | None:
    """Unknown seed inputs require read-tree, rather than failing the probe."""
    try:
        return path.is_file()
    except OSError:
        return None


def _product_tree_seed_external_attributes_reason(
    worktree_path: Path, *, deadline: float, env: dict[str, str]
) -> str | None:
    """Return a fallback reason when external attributes make cached blobs unsafe."""
    try:
        info_attributes = _run_git_evidence_probe(
            worktree_path,
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            "info/attributes",
            deadline=deadline,
            env=env,
        )
        if info_attributes is None or info_attributes.returncode != 0:
            return "repository attributes could not be checked"
        info_attributes_present = _product_tree_seed_is_file(Path((info_attributes.stdout or "").strip()))
        if info_attributes_present is None:
            return "repository attributes could not be checked"
        if info_attributes_present:
            return "repository info attributes are present"

        xdg_config_home = os.environ.get("XDG_CONFIG_HOME")
        try:
            default_attributes_root = Path(xdg_config_home) if xdg_config_home else Path.home() / ".config"
        except (OSError, RuntimeError):
            return "default global attributes path could not be resolved"
        default_attributes_present = _product_tree_seed_is_file(default_attributes_root / "git" / "attributes")
        if default_attributes_present is None:
            return "default global attributes could not be checked"
        if default_attributes_present:
            return "default global attributes are present"

        configured_attributes = _run_git_evidence_probe(
            worktree_path,
            "config",
            "--path",
            "--get",
            "core.attributesFile",
            deadline=deadline,
            env=env,
        )
        if configured_attributes is None or configured_attributes.returncode not in {0, 1}:
            return "configured attributes could not be checked"
        if configured_attributes.returncode == 0:
            return "a core attributes file is configured"
        return None
    except UnicodeError:
        # Attribute paths are printed by Git and may be raw bytes. Discard the seed.
        return "external attributes metadata could not be decoded"


def _product_tree_seed_conversion_reason(worktree_path: Path, *, deadline: float, env: dict[str, str]) -> str | None:
    """Cached blobs equal a full rehash only when no conversion can apply.

    Attribute contents cannot prove safety: a selected filter's configuration
    may have changed since staging. Unselected filter configuration is harmless.
    """
    try:
        tracked_attributes = _run_git_evidence_probe(
            worktree_path,
            "ls-files",
            "-z",
            "--",
            ":(glob)**/.gitattributes",
            deadline=deadline,
            env=env,
        )
        if tracked_attributes is None or tracked_attributes.returncode != 0:
            return "tracked attributes could not be checked"
        if tracked_attributes.stdout:
            return "tracked attributes may select a conversion"

        autocrlf = _run_git_evidence_probe(
            worktree_path,
            "config",
            "--type=bool-or-str",
            "--get",
            "core.autocrlf",
            deadline=deadline,
            env=env,
        )
        if autocrlf is None or autocrlf.returncode not in {0, 1}:
            return "core.autocrlf could not be checked"
        if autocrlf.returncode == 0:
            value = (autocrlf.stdout or "").strip().lower()
            if value in {"true", "input"}:
                return "core.autocrlf converts line endings"
            if value != "false":
                return "core.autocrlf could not be checked"
    except _GitEvidenceProbeTimeout:
        # Never seed after an inconclusive check. The fallback still uses the
        # same deadline, so an exhausted budget retains the existing timeout.
        return "conversion safety probe timed out"
    except UnicodeError:
        # Tracked attributes paths are raw bytes under -z, which the text-mode
        # runner cannot always decode. Discard the seed; the read-tree path runs.
        return "conversion safety metadata could not be decoded"
    return None


def _product_tree_seed_cached_size_reason(worktree_path: Path, *, deadline: float, env: dict[str, str]) -> str | None:
    """Reject cached blobs whose sizes show a retired conversion.

    The caller has already proved that the private index equals HEAD, so one
    ls-tree --long supplies object-database sizes for exactly those entries.
    ls-files --debug supplies cached worktree sizes without opening the files;
    unavailable fields on older Git versions require the read-tree fallback.
    Checking all entries conservatively covers every stat-clean entry.

    Known Round 3 limit: a retired clean filter whose output has exactly the
    input's size is undetectable by this metadata-only proof. Closing that gap
    would require rehashing the worktree, defeating this seed optimization.
    """
    try:
        cached = _run_git_evidence_probe(
            worktree_path, "ls-files", "--stage", "--debug", "-z", deadline=deadline, env=env
        )
        if cached is None or cached.returncode != 0:
            return "cached worktree sizes could not be checked"
        objects = _run_git_evidence_probe(
            worktree_path, "ls-tree", "--long", "-r", "-z", "HEAD", deadline=deadline, env=env
        )
        if objects is None or objects.returncode != 0:
            return "cached blob sizes could not be checked"
    except _GitEvidenceProbeTimeout:
        return "cached size safety probe timed out"
    except UnicodeError:
        # The shared text-mode runner cannot decode every valid POSIX path.
        # Its process has exited; discard the seed and use the existing scan.
        return "cached size metadata could not be decoded"

    object_entries: dict[str, tuple[str, str, int | None]] = {}
    object_output = objects.stdout or ""
    if object_output and not object_output.endswith("\0"):
        return "cached blob size metadata could not be parsed"
    for entry in object_output.split("\0"):
        if not entry:
            continue
        header, separator, path = entry.partition("\t")
        fields = header.split()
        if not separator or len(fields) != 4 or path in object_entries:
            return "cached blob size metadata could not be parsed"
        mode, kind, oid, size = fields
        if mode == "160000" and kind == "commit" and size == "-":
            # Gitlinks are commit references, not cached worktree file blobs.
            blob_size = None
        elif kind == "blob" and size.isascii() and size.isdigit():
            blob_size = int(size)
        else:
            return "cached blob size differs from worktree size"
        object_entries[path] = (mode, oid, blob_size)

    cached_output = cached.stdout or ""
    offset = 0
    while offset < len(cached_output):
        entry_end = cached_output.find("\0", offset)
        if entry_end < 0:
            return "cached worktree size metadata could not be parsed"
        entry = cached_output[offset:entry_end]
        header, path_separator, path = entry.partition("\t")
        fields = header.split()
        stat_start = entry_end + 1
        stat_end = stat_start
        for _ in range(5):
            newline = cached_output.find("\n", stat_end)
            if newline < 0:
                return "cached worktree size metadata could not be parsed"
            stat_end = newline + 1
        stat_lines = cached_output[stat_start : stat_end - 1].split("\n")
        if not path_separator or len(fields) != 3:
            return "cached worktree size metadata could not be parsed"
        mode, oid, stage = fields
        if stage != "0" or not all(
            line.startswith(prefix)
            for line, prefix in zip(stat_lines[:4], ("  ctime:", "  mtime:", "  dev:", "  uid:"), strict=True)
        ):
            return "cached worktree size metadata could not be parsed"
        size_field = re.fullmatch(r"  size: ([0-9]+)\tflags: [0-9a-fA-F]+", stat_lines[4])
        if size_field is None:
            return "cached worktree size metadata could not be parsed"
        object_entry = object_entries.pop(path, None)
        if object_entry is None or object_entry[:2] != (mode, oid):
            return "cached blob size metadata differs from private index"
        blob_size = object_entry[2]
        if blob_size is not None and blob_size != int(size_field.group(1)):
            return "cached blob size differs from worktree size"
        offset = stat_end
    if object_entries:
        return "cached blob size metadata differs from private index"
    return None


def _worktree_tree_sha(worktree_path: Path, *, deadline: float | None = None) -> str | None:
    """Return the Git tree for tracked and non-ignored untracked worktree files.

    Use a private temporary index so capturing the product does not stage files
    in the worker's real index before self-verify. The complete scan shares one
    bounded deadline and kills Git's whole process group if a clean filter stalls.
    Cleanup of that private directory cannot change the hash this function
    already computed. A later call reclaims leftover offload-test-tree
    directories from a previous failed cleanup, up to a fixed bound. Only an
    unlocked owner lease proves abandonment; legacy directories are unknown.
    """
    temp_root = Path(tempfile.gettempdir())
    temp_dir, owner_lease = _allocate_offload_test_tree(temp_root)
    probe_limit_token = None
    try:
        reclaimed = 0
        try:
            candidates = sorted(temp_root.iterdir(), key=lambda entry: entry.name)
        except OSError as exc:
            logger.warning(
                "offload_test_tree_leftover_remains errno=%s path=%s reason=%s",
                exc.errno,
                temp_root,
                exc.strerror or "temp root unreadable",
            )
            candidates = []
        root_resolved = temp_root.resolve()
        excluded = temp_dir.resolve()
        for entry in candidates:
            if reclaimed >= _OFFLOAD_TEST_TREE_RECLAIM_LIMIT:
                break
            if not entry.name.startswith((_OFFLOAD_TEST_TREE_PREFIX, "." + _OFFLOAD_TEST_TREE_PREFIX)):
                continue
            try:
                if entry.is_symlink():
                    continue
                if not entry.is_dir():
                    if _reclaim_offload_test_tree_custody(entry):
                        reclaimed += 1
                    continue
                resolved = entry.resolve()
            except OSError as exc:
                logger.warning(
                    "offload_test_tree_leftover_remains errno=%s path=%s reason=%s",
                    exc.errno,
                    entry,
                    exc.strerror or type(exc).__name__,
                )
                reclaimed += 1
                continue
            if resolved == excluded or (resolved != root_resolved and root_resolved not in resolved.parents):
                continue
            if _reclaim_offload_test_tree(entry):
                reclaimed += 1
        probe_limit_token = _ACTIVE_GIT_PROBE_MAX_SECONDS.set(_PRODUCT_TREE_PROBE_MAX_SECONDS)
        probe_deadline = _bounded_git_probe_deadline(deadline)
        env = dict(os.environ)
        private_index = temp_dir / "index"
        env["GIT_INDEX_FILE"] = str(private_index)
        tree_sha = ""
        try:
            # Resolve the worktree's index without inheriting a caller's private
            # index override, then preserve its stat cache and racy-git timestamp.
            source_index_env = dict(os.environ)
            source_index_env.pop("GIT_INDEX_FILE", None)
            seeded_private_index = False
            fallback_reason = "worktree index path lookup failed"
            try:
                source_index = _run_git_evidence_probe(
                    worktree_path,
                    "rev-parse",
                    "--path-format=absolute",
                    "--git-path",
                    "index",
                    deadline=probe_deadline,
                    env=source_index_env,
                )
                if source_index is not None and source_index.returncode == 0:
                    source_index_path = Path((source_index.stdout or "").strip())
                    source_index_present = _product_tree_seed_is_file(source_index_path)
                    if source_index_present is None:
                        fallback_reason = "worktree index file could not be checked"
                    elif not source_index_present:
                        fallback_reason = "worktree index file is missing"
                    else:
                        try:
                            shutil.copy2(source_index_path, private_index)
                        except OSError as exc:
                            fallback_reason = (
                                f"worktree index copy failed (errno={exc.errno}, "
                                f"reason={exc.strerror or type(exc).__name__})"
                            )
                        else:
                            listing = _run_git_evidence_probe(
                                worktree_path,
                                "ls-files",
                                "-v",
                                deadline=probe_deadline,
                                env=env,
                            )
                            if listing is None or listing.returncode != 0:
                                fallback_reason = "private index flags could not be checked"
                            else:
                                unrefreshable_tags = {
                                    line[:1]
                                    for line in (listing.stdout or "").splitlines()
                                    if line and (line[:1].islower() or line[:1] in {"S", "M"})
                                }
                                if unrefreshable_tags:
                                    fallback_reason = "private index contains entries add --all may not refresh"
                                else:
                                    staged_changes = _run_git_evidence_probe(
                                        worktree_path,
                                        "diff-index",
                                        "--cached",
                                        "--quiet",
                                        "HEAD",
                                        "--",
                                        deadline=probe_deadline,
                                        env=env,
                                    )
                                    if staged_changes is None or staged_changes.returncode != 0:
                                        fallback_reason = "private index differs from HEAD"
                                    else:
                                        changed_attributes = _run_git_evidence_probe(
                                            worktree_path,
                                            "status",
                                            "--porcelain",
                                            "--untracked-files=all",
                                            "--ignored=traditional",
                                            "--",
                                            ":(glob)**/.gitattributes",
                                            deadline=probe_deadline,
                                            env=env,
                                        )
                                        if changed_attributes is None or changed_attributes.returncode != 0:
                                            fallback_reason = "worktree attributes could not be checked"
                                        elif (changed_attributes.stdout or "").strip():
                                            fallback_reason = "worktree attributes differ from the index"
                                        else:
                                            external_attributes_reason = _product_tree_seed_external_attributes_reason(
                                                worktree_path, deadline=probe_deadline, env=env
                                            )
                                            if external_attributes_reason is not None:
                                                fallback_reason = external_attributes_reason
                                            else:
                                                conversion_reason = _product_tree_seed_conversion_reason(
                                                    worktree_path, deadline=probe_deadline, env=env
                                                )
                                                if conversion_reason is not None:
                                                    fallback_reason = conversion_reason
                                                else:
                                                    size_reason = _product_tree_seed_cached_size_reason(
                                                        worktree_path, deadline=probe_deadline, env=env
                                                    )
                                                    if size_reason is not None:
                                                        fallback_reason = size_reason
                                                    else:
                                                        seeded_private_index = True
            except UnicodeError:
                # The shared text-mode runner cannot decode every valid POSIX path.
                # Discard any partial seed; the read-tree sequence below then runs.
                fallback_reason = "worktree index metadata could not be decoded"

            if not seeded_private_index:
                logger.warning("Using read-tree for product-tree probe: %s", fallback_reason)
                try:
                    private_index.unlink()
                except FileNotFoundError:
                    pass
                commands = (("read-tree", "HEAD"), ("add", "--all"), ("write-tree",))
            else:
                commands = (("add", "--all"), ("write-tree",))

            for args in commands:
                result = _run_git_evidence_probe(
                    worktree_path,
                    *args,
                    deadline=probe_deadline,
                    env=env,
                )
                if result is None or result.returncode != 0:
                    return None
                tree_sha = (result.stdout or "").strip()
        except _GitEvidenceProbeTimeout:
            raise
        except OSError:
            # Probe I/O failure is a missing tree (typed by the caller), not a pass crash.
            return None
        return tree_sha or None
    finally:
        if probe_limit_token is not None:
            _ACTIVE_GIT_PROBE_MAX_SECONDS.reset(probe_limit_token)
        try:
            _release_offload_test_tree(temp_dir, event="offload_test_tree_cleanup_failed")
        finally:
            os.close(owner_lease)


_PRODUCT_TREE_PROBE_RETRY_MIN_REMAINING_SECONDS = 0.25


def _worktree_tree_sha_with_retry(worktree_path: Path, *, deadline: float) -> str | None:
    """Retry a timed-out product-tree probe once, within the pass deadline."""
    try:
        return _worktree_tree_sha(worktree_path, deadline=deadline)
    except _GitEvidenceProbeTimeout:
        remaining = deadline - time.monotonic()
        if remaining <= _PRODUCT_TREE_PROBE_RETRY_MIN_REMAINING_SECONDS:
            raise
        backoff = random.uniform(0.02, 0.10)
        if backoff >= remaining:
            raise
        time.sleep(backoff)
        if time.monotonic() >= deadline:
            raise _GitEvidenceProbeTimeout("Git evidence probe deadline elapsed before retry")
        return _worktree_tree_sha(worktree_path, deadline=deadline)
    except OSError:
        return None


def _worktree_state_after_probe_timeout(worktree_path: Path, *, deadline: float) -> str:
    """Return a bounded porcelain status classification after a tree timeout."""
    try:
        result = _run_git_evidence_probe(worktree_path, "status", "--porcelain", deadline=deadline)
    except _GitEvidenceProbeTimeout:
        return "unknown"
    if result is None or result.returncode != 0:
        return "unknown"
    return "dirty" if (result.stdout or "").strip() else "clean"


def _handoff_db_path() -> Path:
    from workbay_handoff_mcp.runtime import get_runtime_config  # noqa: PLC0415

    return Path(get_runtime_config().db_path)


def _open_dispatch_id(task_ref: str, lane_id: str) -> str | None:
    with sqlite3.connect(_handoff_db_path()) as conn:
        row = conn.execute(
            """
            SELECT dispatch_id FROM lane_messages
            WHERE task_ref = ? AND lane_id = ? AND direction = 'orchestrator_to_worker'
              AND status = 'open' AND dispatch_id IS NOT NULL
            ORDER BY id DESC LIMIT 1
            """,
            (task_ref, lane_id),
        ).fetchone()
    if row is None:
        return None
    dispatch_id = str(row[0] or "").strip()
    return dispatch_id or None


def _select_pass_guidance_snapshot(task_ref: str, lane_id: str) -> tuple[list[int], list[int]]:
    """Open worker asks and submitted reports of this task/lane: the pass inputs."""
    from workbay_handoff_mcp.shared_schema import _get_db_connection  # noqa: PLC0415

    with _get_db_connection() as conn:
        message_ids = [
            row["id"]
            for row in conn.execute(
                "SELECT id FROM lane_messages WHERE task_ref = ? AND lane_id = ? "
                "AND direction = 'worker_to_orchestrator' AND status = 'open' ORDER BY id",
                (task_ref, lane_id),
            )
        ]
        report_ids = [
            row["id"]
            for row in conn.execute(
                "SELECT id FROM worker_reports WHERE task_ref = ? AND lane_id = ? AND status = 'submitted' ORDER BY id",
                (task_ref, lane_id),
            )
        ]
    return message_ids, report_ids


def _durable_id_list(value: Any) -> list[int] | None:
    if not isinstance(value, list) or not all(isinstance(item, int) and not isinstance(item, bool) for item in value):
        return None
    return list(value)


def _durable_pass_guidance_snapshot(record: dict[str, Any]) -> dict[str, Any] | None:
    """The begin snapshot a detached completion replays; None when absent or malformed."""
    snapshot = record.get("guidance_snapshot")
    if not isinstance(snapshot, dict):
        return None
    message_ids = _durable_id_list(snapshot.get("message_ids"))
    report_ids = _durable_id_list(snapshot.get("report_ids"))
    error = snapshot.get("error")
    if message_ids is None or report_ids is None or not (error is None or isinstance(error, str)):
        return None
    return {"message_ids": message_ids, "report_ids": report_ids, "error": error}


def _durable_guidance_receipt(record: dict[str, Any]) -> dict[str, Any] | None:
    """The settled consumption receipt an earlier attempt of this pass wrote down."""
    receipt = record.get("guidance_consumption")
    if not isinstance(receipt, dict) or receipt.get("ok") is not True:
        return None
    message_ids = _durable_id_list(receipt.get("message_ids"))
    report_ids = _durable_id_list(receipt.get("report_ids"))
    if message_ids is None or report_ids is None:
        return None
    return {"ok": True, "message_ids": message_ids, "report_ids": report_ids}


def _max_worker_report_id(task_ref: str, lane_id: str) -> int:
    with sqlite3.connect(_handoff_db_path()) as conn:
        row = conn.execute(
            "SELECT COALESCE(MAX(id), 0) FROM worker_reports WHERE task_ref = ? AND lane_id = ?",
            (task_ref, lane_id),
        ).fetchone()
    return int(row[0])


def _prior_producer_question_count(task_ref: str, lane_id: str) -> int:
    """Count durable earlier producer handoffs carrying structured questions."""
    with contextlib.closing(connect_handoff_db(_handoff_db_path(), read_only=True)) as conn:
        rows = conn.execute(
            """
            SELECT blockers_json FROM worker_reports
            WHERE task_ref = ? AND lane_id = ? AND outcome = 'stopped'
            """,
            (task_ref, lane_id),
        ).fetchall()
    count = 0
    for (raw_blockers,) in rows:
        try:
            blockers = json.loads(raw_blockers or "[]")
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(blockers, list) and any(str(item).strip() for item in blockers):
            count += 1
    return count


def _fresh_worker_report(task_ref: str, lane_id: str, baseline_report_id: int) -> dict[str, Any] | None:
    with sqlite3.connect(_handoff_db_path()) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            """
            SELECT * FROM worker_reports
            WHERE task_ref = ? AND lane_id = ? AND id > ?
            ORDER BY id DESC LIMIT 1
            """,
            (task_ref, lane_id, baseline_report_id),
        ).fetchone()
    return dict(row) if row is not None else None


_UNPARSEABLE_SUMMARY = "grok produced no parseable JSON result"
_UNPARSEABLE_BLOCKER_PREFIX = "grok output unparseable"
_COMPOSER_VIOLATION_SUMMARY = "grok Composer-only guarantee not confirmed"
_COMPOSER_VIOLATION_BLOCKER_MARKERS = (
    f"{model_routing.ModelId.GROK_BUILD} authored",
    "Composer-only guarantee violated",
    "Composer-only guarantee not confirmed",
)


def _max_verified_test_id(task_ref: str) -> int:
    with sqlite3.connect(_handoff_db_path()) as conn:
        row = conn.execute(
            "SELECT COALESCE(MAX(id), 0) FROM verified_tests WHERE task_ref = ?",
            (task_ref,),
        ).fetchone()
    return int(row[0])


class _BlockerEvidence(NamedTuple):
    """Decoded ``blockers_json`` with unreadable as a first-class state.

    ``blockers`` is empty when the payload is unreadable or genuinely empty —
    callers that need "do blockers exist?" must consult ``readable`` (and
    ``present``) rather than treating empty as absence of evidence (OBS-08).

    ``blockers`` keeps only strings for marker scanning (composer / unparseable
    prefixes). ``any_non_empty_item`` is the fail-closed safety answer over
    *all* decoded list items with ``any(str(i).strip() for i in items)`` so a
    structured blocker such as ``[{"msg": "disk full"}]`` still carries.
    """

    blockers: tuple[str, ...]  # string blockers only — marker scanning
    readable: bool
    present: bool
    any_non_empty_item: bool  # any(str(i).strip() for i in <all items>)


def _decode_blockers_json(report: dict[str, Any]) -> _BlockerEvidence:
    """Total decode of durable ``blockers_json``; never raises.

    Handles null / 42 / true / corrupt text / missing key / pre-decoded lists.
    ``readable=False`` means the payload did not decode to a JSON list — that
    is distinct from an empty list of blockers.
    """
    if "blockers_json" not in report:
        # Key absent: not present. Readable empty so the missing-key fail-open
        # in _report_carries_blockers stays intentional (see that helper).
        return _BlockerEvidence(blockers=(), readable=True, present=False, any_non_empty_item=False)

    raw = report.get("blockers_json")
    if raw is None:
        # SQL NULL / Python None stored in the column: present, empty, readable.
        return _BlockerEvidence(blockers=(), readable=True, present=True, any_non_empty_item=False)

    if isinstance(raw, list):
        # String filter is correct for marker scanning; safety uses all items.
        blockers = tuple(str(item) for item in raw if isinstance(item, str))
        any_item = any(str(item).strip() for item in raw)
        return _BlockerEvidence(
            blockers=blockers,
            readable=True,
            present=True,
            any_non_empty_item=any_item,
        )

    if not isinstance(raw, str):
        # Non-string durable cell (int/bool/dict): unreadable, not a list.
        return _BlockerEvidence(blockers=(), readable=False, present=True, any_non_empty_item=False)

    text = raw.strip()
    if not text or text == "null":
        return _BlockerEvidence(blockers=(), readable=True, present=True, any_non_empty_item=False)

    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return _BlockerEvidence(blockers=(), readable=False, present=True, any_non_empty_item=False)

    if parsed is None:
        return _BlockerEvidence(blockers=(), readable=True, present=True, any_non_empty_item=False)

    if not isinstance(parsed, list):
        # Valid JSON that is not a list (42, true, {}, ...): unreadable as blockers.
        return _BlockerEvidence(blockers=(), readable=False, present=True, any_non_empty_item=False)

    # String filter is correct for marker scanning; safety uses all items.
    blockers = tuple(str(item) for item in parsed if isinstance(item, str))
    any_item = any(str(item).strip() for item in parsed)
    return _BlockerEvidence(
        blockers=blockers,
        readable=True,
        present=True,
        any_non_empty_item=any_item,
    )


def _parse_worker_report_blockers(report: dict[str, Any]) -> list[str]:
    """Return decoded string blockers; total over any ``blockers_json`` shape.

    Never raises. Unreadable payloads yield ``[]`` — callers that need to
    distinguish unreadable from empty must use ``_decode_blockers_json``.
    """
    return list(_decode_blockers_json(report).blockers)


def _report_carries_blockers(report: dict[str, Any]) -> bool:
    """True when the durable worker report carries any non-empty blocker.

    Used by the completed_unreviewed reclassifier so genuine asks survive after
    a successful blocked handoff deletes the result file. Fail-closed on
    unparseable or non-list blocker payloads: malformed evidence is not evidence
    of absence (OBS-08). Empty / missing / whitespace-only / JSON null / ``[]``
    are treated as no blockers.

    List items are judged with the original total rule
    ``any(str(item).strip() for item in parsed)`` via
    ``any_non_empty_item`` — not the string-only ``blockers`` tuple used for
    marker scanning. Structured items such as ``[{"msg": "..."}]`` still carry.

    Missing-key fail-open: production ``_fresh_worker_report`` does
    ``SELECT *`` then ``dict(sqlite3.Row)``, so the ``blockers_json`` column is
    always present on real loader rows. The ``not present`` branch is only
    reachable from hand-built / mocked dicts; flipping it would churn tests
    for no production gain. The SELECT * invariant is pinned in tests.
    """
    evidence = _decode_blockers_json(report)
    if not evidence.present:
        return False  # missing-key fail-open, unchanged, still commented
    if not evidence.readable:
        return True  # OBS-08, unchanged
    return evidence.any_non_empty_item


def _first_nonempty_blocker(value: Any) -> str:
    """Return the first operator-visible blocker, ignoring blank list entries."""
    if not isinstance(value, list):
        return ""
    return next((str(item).strip() for item in value if str(item).strip()), "")


def _transport_failure_reason(exec_probe: dict[str, Any], raw_payload: Any) -> str:
    """Fold typed transport evidence into the single operator-facing reason."""
    blocker_reason = _first_nonempty_blocker(exec_probe.get("blockers"))
    if not isinstance(raw_payload, dict):
        return " ".join((blocker_reason or "remote provider transport failure").split())[:1_024]
    code_value = " ".join(str(raw_payload.get("provider_error_code") or blocker_reason).split())[:128]
    detail_value = " ".join(str(raw_payload.get("provider_error_detail") or "").split())
    if len(detail_value) > 1_024:
        detail_value = detail_value[:1_010].rstrip() + "… [truncated]"
    if code_value and detail_value:
        return f"{code_value}: {detail_value}"
    return code_value or detail_value or "remote provider transport failure"


def _is_composer_violation_handoff_report(report: dict[str, Any]) -> bool:
    summary = str(report.get("summary") or "")
    if _COMPOSER_VIOLATION_SUMMARY in summary:
        return True
    for blocker in _parse_worker_report_blockers(report):
        if any(marker in blocker for marker in _COMPOSER_VIOLATION_BLOCKER_MARKERS):
            return True
    return False


def _is_unparseable_handoff_report(report: dict[str, Any]) -> bool:
    if _is_composer_violation_handoff_report(report):
        return False
    summary = str(report.get("summary") or "")
    if summary != _UNPARSEABLE_SUMMARY:
        return False
    evidence = _decode_blockers_json(report)
    if not evidence.readable:
        # Unreadable blockers_json is not absence of the unparseable marker.
        # With a matching summary, keep the salvage route open rather than
        # fail-opening to an empty list and silently dropping the candidate.
        return True
    return any(_UNPARSEABLE_BLOCKER_PREFIX in blocker for blocker in evidence.blockers)


def _latest_worker_report(task_ref: str, lane_id: str) -> dict[str, Any] | None:
    from workbay_orchestrator_mcp.lanes import worker_reports  # noqa: PLC0415

    payload = worker_reports(
        operation="list",
        task_ref=task_ref,
        lane_id=lane_id,
        limit=1,
        fields="id,session,summary,blockers_json,created_at",
    )
    if not isinstance(payload, dict) or payload.get("ok") is not True:
        return None
    reports = payload.get("reports")
    if not isinstance(reports, list) or not reports:
        return None
    report = reports[0]
    return report if isinstance(report, dict) else None


def _commits_since_start(worktree_path: Path, start_head: str) -> list[str]:
    if not start_head:
        return []
    output = _git_stdout(worktree_path, "rev-list", f"{start_head}..HEAD")
    if not output:
        return []
    return [sha.strip() for sha in output.splitlines() if sha.strip()]


def _passing_test_since_baseline(task_ref: str, lane_id: str, baseline_test_id: int) -> dict[str, Any] | None:
    with sqlite3.connect(_handoff_db_path()) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            """
            SELECT * FROM verified_tests
            WHERE task_ref = ? AND (lane_id = ? OR lane_id IS NULL) AND id > ? AND passed = 1
            ORDER BY id DESC LIMIT 1
            """,
            (task_ref, lane_id, baseline_test_id),
        ).fetchone()
    return dict(row) if row is not None else None


def _tail_text(text: str, *, limit: int = 500) -> str:
    collapsed = " ".join(text.split())
    if len(collapsed) <= limit:
        return collapsed
    return collapsed[-limit:]


def _malformed_raw_output_tail(task_ref: str, lane_id: str) -> str:
    with sqlite3.connect(_handoff_db_path()) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            """
            SELECT message FROM lane_messages
            WHERE task_ref = ? AND lane_id = ? AND direction = 'worker_to_orchestrator'
            ORDER BY id DESC LIMIT 1
            """,
            (task_ref, lane_id),
        ).fetchone()
    if row is None:
        return ""
    return _tail_text(str(row["message"] or ""))


def _evaluate_malformed_handoff_salvage(
    *,
    task_ref: str,
    lane_id: str,
    worktree_path: Path,
    start_head: str,
    baseline_test_id: int,
    baseline_report_id: int,
) -> dict[str, Any] | None:
    report = _fresh_worker_report(task_ref, lane_id, baseline_report_id)
    if report is None or not _is_unparseable_handoff_report(report):
        return None
    commits = _commits_since_start(worktree_path, start_head)
    if not commits:
        return None
    passing_test = _passing_test_since_baseline(task_ref, lane_id, baseline_test_id)
    if passing_test is None:
        return None
    return {
        "commit_shas": commits,
        "passing_test": {
            "id": passing_test.get("id"),
            "command": passing_test.get("command"),
            "verified_at": passing_test.get("verified_at"),
        },
        "worker_report_id": report.get("id"),
        "raw_output_tail": _malformed_raw_output_tail(task_ref, lane_id),
    }


def _record_salvage_audit_decision(
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    evidence: dict[str, Any],
) -> None:
    from workbay_handoff_mcp import record_decision  # noqa: PLC0415

    passing_test_raw = evidence.get("passing_test")
    passing_test = passing_test_raw if isinstance(passing_test_raw, dict) else {}
    test_id = passing_test.get("id", "unknown")
    commits_raw = evidence.get("commit_shas")
    commits = commits_raw if isinstance(commits_raw, list) else []
    raw_tail = str(evidence.get("raw_output_tail") or "")
    decision_id = f"offload_salvage_candidate_{task_ref}_{lane_id}_{test_id}"
    rationale = (
        "## Salvage candidate (malformed handoff)\n"
        "Worker produced committed, test-green work but the final grok turn was unparseable.\n\n"
        "## Evidence\n"
        f"- Commits: {', '.join(str(commit) for commit in commits)}\n"
        f"- Passing test: #{passing_test.get('id')} `{passing_test.get('command')}` "
        f"at {passing_test.get('verified_at')}\n"
        f"- Worker report: #{evidence.get('worker_report_id')}\n\n"
        "## Malformed raw output tail\n"
        f"```\n{raw_tail}\n```\n"
    )
    record_decision(
        session=session,
        decision=decision_id,
        rationale=rationale,
        task_ref=task_ref,
    )


def _collect_pass_findings(*, task_ref: str, limit: int = 50) -> list[dict[str, Any]]:
    """Return worker-recorded in-lane findings for the pass payload (T4 / [OBS-04]).

    Surfaces BR-* rows the worker wrote via MCP so the orchestrator does not need
    close-check archaeology after a degraded smoke review.
    """
    try:
        from workbay_handoff_mcp.review_findings_queries import list_review_findings  # noqa: PLC0415
    except Exception:  # pragma: no cover - optional import degrade
        return []
    try:
        envelope = list_review_findings(task_ref=task_ref, status="open", limit=limit, detail="summary")
    except Exception:  # pragma: no cover - I/O degrade; never fail the pass on listing
        return []
    data = envelope.get("data") if isinstance(envelope.get("data"), dict) else envelope
    if not isinstance(data, dict):
        return []
    raw = data.get("findings")
    if not isinstance(raw, list):
        return []
    findings: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        findings.append(
            {
                "finding_id": item.get("finding_id"),
                "severity": item.get("severity"),
                "file_path": item.get("file_path"),
                "description": item.get("description"),
                "status": item.get("status"),
            }
        )
    return findings


_FINDINGS_SCOPE_LIMIT = 500
# Independent cap on the read: 20 pages of 500 is 10,000 open rows.
_FINDINGS_SCOPE_MAX_PAGES = 20
_FINDINGS_SCOPE_LOOKUP_FAILED = "findings_scope_lookup_failed"
_FINDINGS_SCOPE_INCOMPLETE = "findings_scope_incomplete"
# Server severity order for open findings. Unknown severities sort first, as NULL does in SQLite.
_FINDINGS_SCOPE_SEVERITY_RANK = {"high": 0, "medium": 1, "low": 2}
_LANE_VERIFICATION_FAILED_REASON = "lane verification failed after review convergence"


@dataclass(frozen=True)
class _LaneFindingsScope:
    """Open findings split between this lane and the rest of the task."""

    ok: bool
    lane_findings: list[dict[str, Any]]
    task_open_blockers: list[dict[str, Any]]
    code: str | None = None
    lane_high: list[dict[str, Any]] = dataclass_field(default_factory=list)
    downgraded_from: str | None = None


def _findings_scope_document(scope: _LaneFindingsScope) -> dict[str, Any]:
    document: dict[str, Any] = {"ok": scope.ok}
    if not scope.ok and scope.code:
        document["code"] = scope.code
    if scope.downgraded_from == OffloadOutcome.HANDOFF_READY.value and scope.lane_high:
        document["downgraded_from"] = scope.downgraded_from
        document["lane_high"] = scope.lane_high
    return document


def _scope_refusal(code: str) -> _LaneFindingsScope:
    return _LaneFindingsScope(ok=False, lane_findings=[], task_open_blockers=[], code=code)


def _normalize_repo_relative(path: str) -> str | None:
    value = path.strip().replace("\\", "/")
    while value.startswith("./"):
        value = value[2:]
    if not value or value in {".", "/"}:
        return None
    if value.startswith("/") or re.match(r"^[A-Za-z]:(?:/|$)", value):
        return None
    parts = [part for part in value.split("/") if part not in {"", "."}]
    if not parts or any(part == ".." for part in parts):
        return None
    return "/".join(parts)


def _owned_root(raw: str) -> str | None:
    from workbay_orchestrator_mcp.orchestration.lane_manifest import _normalize_owned_path  # noqa: PLC0415

    try:
        return _normalize_owned_path(raw)
    except ValueError:
        return None


def _file_in_owned_paths(file_path: object, owned_paths: list[str]) -> bool:
    if not isinstance(file_path, str):
        return False
    path = _normalize_repo_relative(file_path)
    if path is None:
        return False
    for raw in owned_paths:
        root = _owned_root(raw)
        if root is None:
            continue
        if root == "" or path == root or path.startswith(root + "/"):
            return True
    return False


def _blank_lane_id(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None


def _project_scoped_finding(item: dict[str, Any]) -> dict[str, Any]:
    projected: dict[str, Any] = {
        "finding_id": item.get("finding_id"),
        "severity": item.get("severity"),
        "file_path": item.get("file_path"),
        "description": item.get("description"),
        "status": item.get("status"),
        "lane_id": _blank_lane_id(item.get("lane_id")),
    }
    # Review scope v2: carry impact/origin only when stored, so legacy rows keep their shape.
    for key in ("impact", "origin"):
        if key in item:
            projected[key] = item[key]
    return projected


def _finding_is_high(item: dict[str, Any]) -> bool:
    """HIGH and blocking. A ``follow_up`` HIGH never holds the lane (review scope v2)."""
    return str(item.get("severity") or "").strip().casefold() == "high" and is_blocking(item)


def _finding_belongs_to_lane(item: dict[str, Any], *, lane_id: str, owned_paths: list[str]) -> bool:
    attributed = _blank_lane_id(item.get("lane_id"))
    if attributed is not None:
        return attributed == lane_id
    return _file_in_owned_paths(item.get("file_path"), owned_paths)


def _lane_owned_paths_for_findings_scope(
    *,
    task_ref: str,
    lane_id: str,
    orchestrator_root: Path,
) -> tuple[list[str] | None, str | None]:
    """Return owned paths, or ``(None, code)`` when the scope lookup itself failed.

    A missing manifest is an empty ownership set. A corrupt manifest is a
    lookup failure: treating it as "no owned paths" would hide a null-lane
    finding that sits on a path this lane owns.
    """
    try:
        from workbay_orchestrator_mcp.orchestration.lane_manifest import get_lane_config  # noqa: PLC0415
    except Exception:
        return None, _FINDINGS_SCOPE_LOOKUP_FAILED
    try:
        lane = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root))
    except FileNotFoundError:
        return [], None
    except Exception:
        return None, _FINDINGS_SCOPE_LOOKUP_FAILED
    if not isinstance(lane, dict):
        return [], None
    raw = lane.get("owned_paths", [])
    if raw is None:
        return [], None
    if not isinstance(raw, list):
        return None, _FINDINGS_SCOPE_LOOKUP_FAILED
    owned: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            return None, _FINDINGS_SCOPE_LOOKUP_FAILED
        owned.append(item.strip())
    return owned, None


def _validate_findings_page(
    envelope: object,
    *,
    page_index: int,
    last_id: int | None,
) -> tuple[tuple[list[dict[str, Any]], bool, int | None] | None, str | None]:
    """Check one keyset page of open findings.

    Returns ``((rows, has_more, next_after_id), None)`` for a page the read can use, or ``(None, code)``
    for a page it must refuse. ``last_id`` is the cursor this page followed, so across the whole read
    the ids must strictly descend from it.
    """
    if not isinstance(envelope, dict) or envelope.get("ok") is not True:
        return None, _FINDINGS_SCOPE_LOOKUP_FAILED
    data = envelope["data"] if "data" in envelope else envelope
    if not isinstance(data, dict):
        return None, _FINDINGS_SCOPE_LOOKUP_FAILED
    has_more = data.get("has_more")
    if type(has_more) is not bool:
        return None, _FINDINGS_SCOPE_INCOMPLETE
    page = data.get("findings")
    if not isinstance(page, list) or any(not isinstance(item, dict) for item in page):
        return None, _FINDINGS_SCOPE_LOOKUP_FAILED
    # A terminal first page is the entire result; only its integer total must agree.
    # Multi-page totals can drift while the immutable-id cursor walk remains valid.
    total_matching = data.get("total_matching")
    if page_index == 0 and has_more is False and type(total_matching) is int and total_matching != len(page):
        return None, _FINDINGS_SCOPE_INCOMPLETE
    # A page that claims more rows must be full; a short one is not a page the server produced.
    if has_more is True and len(page) != _FINDINGS_SCOPE_LIMIT:
        return None, _FINDINGS_SCOPE_INCOMPLETE
    next_after_id = data.get("next_after_id")
    if page_index > 0 or has_more is True:
        # Multi-page read: each id is a plain int below the one before it, so a repeat, a reorder or a row
        # that moved between reads is refused. A cursor that does not name the last row is refused too.
        previous = last_id
        for item in page:
            row_id = item.get("id")
            if type(row_id) is not int or (previous is not None and row_id >= previous):
                return None, _FINDINGS_SCOPE_INCOMPLETE
            previous = row_id
        if has_more is True and (type(next_after_id) is not int or next_after_id != previous):
            return None, _FINDINGS_SCOPE_INCOMPLETE
    return (page, has_more, next_after_id), None


def _read_open_findings_keyset(
    list_review_findings: Any,
    *,
    task_ref: str,
) -> tuple[list[dict[str, Any]] | None, str | None]:
    """Read every open finding by keyset cursor, or return ``(None, code)`` when completeness is not proven.

    The cursor is the table's immutable integer id, so a row closed or opened between two reads cannot move
    a still-open row across a page boundary. The walk is capped and never retries.
    """
    rows: list[dict[str, Any]] = []
    cursor: int | None = None
    for page_index in range(_FINDINGS_SCOPE_MAX_PAGES):
        try:
            envelope = list_review_findings(
                task_ref=task_ref,
                status="open",
                limit=_FINDINGS_SCOPE_LIMIT,
                after_id=cursor,
                detail="full",
            )
        except Exception:
            return None, _FINDINGS_SCOPE_LOOKUP_FAILED
        page, code = _validate_findings_page(envelope, page_index=page_index, last_id=cursor)
        if page is None:
            return None, code
        page_rows, has_more, next_after_id = page
        rows.extend(page_rows)
        if has_more is False:
            break
        cursor = next_after_id
    else:
        # Every page claimed more rows: the cap, not the data, ended the read.
        return None, _FINDINGS_SCOPE_INCOMPLETE
    # The keyset walk serves id DESC. Restore the order the server used (severity, then recency, then id).
    # Each sort is stable, so the least significant key is applied first.
    rows.sort(key=lambda item: item.get("id") if type(item.get("id")) is int else -1, reverse=True)
    rows.sort(key=lambda item: str(item.get("updated_at") or item.get("created_at") or ""), reverse=True)
    rows.sort(key=lambda item: _FINDINGS_SCOPE_SEVERITY_RANK.get(str(item.get("severity")), -1))
    return rows, None


def _scope_lane_open_findings(
    *,
    task_ref: str,
    lane_id: str,
    orchestrator_root: Path,
) -> _LaneFindingsScope:
    """Split open task findings into this lane's rows and other lanes' HIGHs.

    A finding belongs to this lane when its ``lane_id`` matches, or when
    ``lane_id`` is blank and ``file_path`` is inside this lane's owned paths.
    Other open HIGHs are task blockers. They do not decide this lane's outcome.
    A failed or truncated lookup is a typed refusal, never an empty success.
    """
    owned_paths, owned_error = _lane_owned_paths_for_findings_scope(
        task_ref=task_ref,
        lane_id=lane_id,
        orchestrator_root=orchestrator_root,
    )
    if owned_error is not None or owned_paths is None:
        return _scope_refusal(_FINDINGS_SCOPE_LOOKUP_FAILED)
    try:
        from workbay_handoff_mcp.review_findings_queries import list_review_findings  # noqa: PLC0415
    except Exception:
        return _scope_refusal(_FINDINGS_SCOPE_LOOKUP_FAILED)
    raw, code = _read_open_findings_keyset(list_review_findings, task_ref=task_ref)
    if raw is None:
        return _scope_refusal(code or _FINDINGS_SCOPE_LOOKUP_FAILED)
    lane_findings: list[dict[str, Any]] = []
    task_open_blockers: list[dict[str, Any]] = []
    lane_high: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            return _scope_refusal(_FINDINGS_SCOPE_LOOKUP_FAILED)
        projected = _project_scoped_finding(item)
        if _finding_belongs_to_lane(item, lane_id=lane_id, owned_paths=owned_paths):
            lane_findings.append(projected)
            if _finding_is_high(item):
                lane_id_value = _blank_lane_id(item.get("lane_id"))
                evidence = {
                    "finding_id": item.get("finding_id"),
                    "file_path": item.get("file_path"),
                    "attribution": "lane_id" if lane_id_value is not None else "owned_path",
                }
                created_at = item.get("created_at")
                if created_at is not None:
                    evidence["created_at"] = created_at
                lane_high.append(evidence)
        elif _finding_is_high(item):
            task_open_blockers.append(projected)
    lane_high.sort(key=lambda item: str(item.get("finding_id") or ""))
    return _LaneFindingsScope(
        ok=True,
        lane_findings=lane_findings,
        task_open_blockers=task_open_blockers,
        lane_high=lane_high,
    )


def _apply_lane_findings_scope(
    scope: _LaneFindingsScope,
    *,
    outcome: str | None,
    failed_stage: str | None,
    error_reason: str | None,
) -> tuple[str | None, str | None, str | None]:
    """Downgrade a successful lane pass when its own scope is unsafe.

    Only ``handoff_ready`` fails closed on this lane's own open HIGH. Task-level
    merge readiness stays with the landing gate. A lookup or truncated page
    refuses every success outcome instead of reading silence as a clean pass.
    An already-failing outcome keeps its reason.
    """
    if outcome not in PASS_SUCCESS_OUTCOMES:
        return outcome, failed_stage, error_reason
    if not scope.ok:
        return (
            OffloadOutcome.VERIFICATION_HARNESS_ERROR.value,
            "review",
            scope.code or _FINDINGS_SCOPE_LOOKUP_FAILED,
        )
    if outcome == OffloadOutcome.HANDOFF_READY.value and any(_finding_is_high(item) for item in scope.lane_findings):
        return (
            OffloadOutcome.VERIFICATION_FAILED.value,
            "review",
            _LANE_VERIFICATION_FAILED_REASON,
        )
    return outcome, failed_stage, error_reason


# ---------------------------------------------------------------------------
# implementation note R2: harvest GROK_REVIEW_FINDINGS_JSON from review-lane terminal results
# ---------------------------------------------------------------------------

_GROK_REVIEW_FINDINGS_MARKER = "GROK_REVIEW_FINDINGS_JSON"
_MARKER_LINE_RE = re.compile(rf"(?m)^{re.escape(_GROK_REVIEW_FINDINGS_MARKER)}(?=[ \t\r\n:=\[{{]|$)[ \t]*[:=]?[ \t]*")
# Harness-agnostic completeness marker. Last occurrence in details, then
# summary, wins. Tokens are exact and case-sensitive.
_REVIEW_VERDICT_LINE_RE = re.compile(r"(?m)^REVIEW_VERDICT:[ \t]*(\S+)[ \t]*\r?$")
_REVIEW_COMPLETE_TOKENS = frozenset({"pass", "pass_with_findings", "fail"})
_REVIEW_INCOMPLETE_TOKEN = "incomplete"
_CARRIER_INCOMPLETE_STATUSES = frozenset({"skipped_unparseable", "refused"})
REVIEW_COMPLETION_DECLARED = "review_verdict_declared"
REVIEW_COMPLETION_INCOMPLETE = "review_incomplete"
REVIEW_COMPLETION_UNAVAILABLE = "review_verdict_unavailable"
REVIEW_COMPLETION_INVALID = "review_verdict_invalid"
# Opening fence only — do NOT match a closing fence with a non-greedy span:
# real finding descriptions can embed ``` (code-fence examples) which would
# truncate a ``.*?````` capture mid-JSON (R1 fixture, attribution-parsing item).
_OPEN_FENCE_RE = re.compile(r"^```(?:json)?[ \t]*\r?\n", re.IGNORECASE)
_VALID_HARVEST_SEVERITIES = frozenset({"high", "medium", "low"})
_UNSTRUCTURED_SALVAGE_MAX_CHARS = 4_000
_UNSTRUCTURED_SALVAGE_PREFIX = "UNSTRUCTURED SALVAGE: "
_UNSTRUCTURED_SALVAGE_FILE_PATH = "<review-output>"
_SALVAGE_SEVERITY_MARKER = re.compile(
    r"\[(CRITICAL|HIGH|MEDIUM|LOW)\]|\*\*(CRITICAL|HIGH|MEDIUM|LOW)\*\*|"
    r"(?<![\w-])severity\b\s*:\s*(CRITICAL|HIGH|MEDIUM|LOW)(?![\w-])",
    re.IGNORECASE,
)
_DISPATCH_REFUSAL_CARRIER = re.compile(
    r"^\s*(?:"
    r"[\w.-]+\s+refused(?::|\s+before\s+(?:dispatch|ssh|model\s+spawn|probing)\b)|"
    r"(?:backend|dispatch)\s+(?:refusal|refused|failed|failure)\b|"
    r"(?:transport|ssh)\s+(?:error|failure|failed|refused)\b|"
    r"ssh:|"
    r"connection\s+(?:timed\s+out|refused|reset|closed)\b|"
    r"(?:timeout(?:error)?|connectionerror):"
    r")",
    re.IGNORECASE,
)


def _salvage_severity(text: str) -> tuple[str, dict[str, int]]:
    """Return the most severe explicit review marker and counts by severity."""
    counts = {"high": 0, "medium": 0, "low": 0}
    for match in _SALVAGE_SEVERITY_MARKER.finditer(text):
        marker = next(group for group in match.groups() if group is not None).lower()
        severity = "high" if marker == "critical" else marker
        counts[severity] += 1

    if counts["high"]:
        severity = "high"
    elif counts["medium"]:
        severity = "medium"
    else:
        severity = "low"
    return severity, counts


def _is_dispatch_refusal_carrier(text: str) -> bool:
    """Recognize adapter failures that mean the reviewer never got a turn."""
    return _DISPATCH_REFUSAL_CARRIER.search(text) is not None


def _is_typed_dispatch_refusal(raw_payload: Any) -> bool:
    """Recognize explicit adapter provenance that proves no review turn ran."""
    if not isinstance(raw_payload, dict):
        return False
    pre_dispatch = raw_payload.get("pre_dispatch_refusal")
    if isinstance(pre_dispatch, dict) and pre_dispatch.get("outcome") == "dispatch_refused":
        return True
    return raw_payload.get("adapter_refusal") is True


def _extract_findings_json(text: str) -> tuple[Any | None, str]:
    """Locate ``GROK_REVIEW_FINDINGS_JSON`` and parse the following JSON value.

    Returns ``(parsed, status)`` where status is one of:
    ``no_marker``, ``unparseable_block``, ``ok``.

    After the marker (optionally followed by : or =), accept inline JSON or
    a following line with an optional opening ```` ```json ```` /
    ```` ``` ```` fence then ``json.JSONDecoder.raw_decode`` the payload. Using
    raw_decode (not closing-fence scan) tolerates nested ``` inside description
    strings (implementation note R1 fixture).
    """
    if not isinstance(text, str) or not text:
        return None, "no_marker"
    matches = list(_MARKER_LINE_RE.finditer(text))
    if not matches:
        return None, "no_marker"
    # The marker is a machine contract, not an append-only log. More than one
    # block is ambiguous (and may contain contradictory verdicts), so never
    # select the first block and silently ignore the rest.
    if len(matches) != 1:
        return None, "unparseable_block"
    match = matches[0]
    rest = text[match.end() :]
    # Drop a single leading newline after the marker line.
    if rest.startswith("\r\n"):
        rest = rest[2:]
    elif rest.startswith("\n"):
        rest = rest[1:]
    if not rest.strip():
        return None, "unparseable_block"
    open_fence = _OPEN_FENCE_RE.match(rest)
    if open_fence is not None:
        rest = rest[open_fence.end() :]
    try:
        parsed, _end = json.JSONDecoder().raw_decode(rest.lstrip())
    except (json.JSONDecodeError, ValueError, TypeError):
        return None, "unparseable_block"
    return parsed, "ok"


def _tolerant_harvest_items(raw_items: Any) -> tuple[list[dict[str, Any]], int]:
    """Keep items with non-empty file_path + description; free-form categories.

    Intentionally does **not** use ``review_runner._validate_review_result``:
    real review-lane categories are free-form (``contract-drift``, …) and the
    self-review enum would drop every finding ([DATA-03] / implementation note R2).
    Severity is stripped and case-normalized to {high,medium,low}. Unknown
    values become high with severity_raw and severity_coerced audit metadata;
    category defaults to ``GAP`` when absent.
    """
    if not isinstance(raw_items, list):
        return [], 0
    from workbay_protocol.review_impact import sanitize_model_impact_reason  # noqa: PLC0415

    kept: list[dict[str, Any]] = []
    dropped = 0
    for raw_item in raw_items:
        if not isinstance(raw_item, dict):
            dropped += 1
            continue
        # Untrusted ingress (internal, Canon v0.31.1 [SEC-01]): reserved
        # threat_model_* reasons and [threat_model_escalation:] tags are engine-only.
        item = sanitize_model_impact_reason(raw_item)
        file_path = item.get("file_path")
        description = item.get("description")
        if not isinstance(file_path, str) or not file_path.strip():
            dropped += 1
            continue
        if not isinstance(description, str) or not description.strip():
            dropped += 1
            continue
        severity_raw = item.get("severity")
        severity = severity_raw.strip().lower() if isinstance(severity_raw, str) else None
        severity_coerced = severity not in _VALID_HARVEST_SEVERITIES
        if severity_coerced:
            severity = "high"
        category_raw = item.get("category")
        category = category_raw.strip() if isinstance(category_raw, str) and category_raw.strip() else "GAP"
        normalized: dict[str, Any] = {
            "severity": severity,
            "category": category,
            "file_path": file_path.strip(),
            "description": description.strip(),
        }
        if severity_coerced:
            normalized["severity_raw"] = severity_raw
            normalized["severity_coerced"] = True
        from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
            _review_protocol_fields,
        )

        # The runner owns v2 tags and D6 format classification on every carrier.
        normalized.update(_review_protocol_fields({**item, "category": category}))
        if isinstance(item.get("evidence"), dict):
            normalized["evidence"] = dict(item["evidence"])
        line_start = item.get("line_start")
        if isinstance(line_start, int):
            normalized["line_start"] = line_start
        line_end = item.get("line_end")
        if isinstance(line_end, int):
            normalized["line_end"] = line_end
        fix = item.get("fix")
        if isinstance(fix, str):
            normalized["fix"] = fix
        threat_class = item.get("threat_class")
        if isinstance(threat_class, str) and threat_class:
            normalized["threat_class"] = threat_class
        kept.append(normalized)
    return kept, dropped


def _rematerialize_details_artifact(source_id: int, orchestrator_root: Path) -> str | None:
    """Reassemble dematerialized details from the artifact sidecar. Fail-open → None."""
    try:
        from workbay_handoff_mcp import (
            RuntimeConfig,  # noqa: PLC0415
            artifact_index,  # noqa: PLC0415
        )

        artifact_db_path = RuntimeConfig.for_repo(orchestrator_root).artifact_db_path
        source = artifact_index.get_artifact_source(
            source_id=int(source_id),
            artifact_db_path=artifact_db_path,
        )
        if not isinstance(source, dict):
            return None
        chunks = source.get("chunks") or []
        if not chunks:
            return None
        parts: list[str] = []
        for chunk in chunks:
            if isinstance(chunk, dict) and isinstance(chunk.get("body"), str):
                parts.append(chunk["body"])
        if not parts:
            return None
        return "\n".join(parts)
    except Exception:  # noqa: BLE001 — artifact_unavailable: never raise from harvest
        return None


def _report_scan_text(report: dict[str, Any] | str | None) -> str | None:
    """Scannable text from a worker report carrier (expected miss for real reviews)."""
    if report is None:
        return None
    if isinstance(report, str):
        return report if report.strip() else None
    if not isinstance(report, dict):
        return None
    details = report.get("details")
    if isinstance(details, str) and details.strip():
        return details
    return None


def _extract_style_telemetry(*results: Any) -> tuple[int | None, list[str]]:
    """Extract style telemetry from the final lane gate, then self-verify fallback."""
    style_debt: int | None = None
    advisories: list[str] = []
    for candidate in results:
        if not isinstance(candidate, dict):
            continue
        if not advisories:
            raw_advisories = candidate.get("advisories")
            if isinstance(raw_advisories, list):
                advisories = [str(item) for item in raw_advisories]
        raw_style_debt = candidate.get("style_debt")
        if (
            style_debt is None
            and candidate.get("style_debt_reported") is True
            and isinstance(raw_style_debt, int)
            and not isinstance(raw_style_debt, bool)
        ):
            style_debt = raw_style_debt
    return style_debt, advisories


def _parse_findings_from_text(text: str) -> tuple[str, list[dict[str, Any]] | None, int]:
    """Scan one carrier text.

    Returns ``(status, findings_or_none, dropped)`` where status is one of:
    ``no_marker``, ``unparseable_block``, ``no_valid_findings``, ``ok``.
    """
    parsed, extract_status = _extract_findings_json(text)
    if extract_status == "no_marker":
        return "no_marker", None, 0
    if extract_status == "unparseable_block" or parsed is None:
        return "unparseable_block", None, 0
    if isinstance(parsed, dict):
        parsed = parsed.get("findings")
    # Fail closed on roots without an explicit findings list; they must never
    # become a "reviewed clean" empty array (implementation note review, grok/B2).
    if not isinstance(parsed, list):
        return "unparseable_block", None, 0
    kept, dropped = _tolerant_harvest_items(parsed)
    if not kept:
        return "no_valid_findings", None, dropped
    return "ok", kept, dropped


def _parse_review_payload_from_text(
    text: str,
) -> tuple[str, list[dict[str, Any]] | None, list[dict[str, Any]], int]:
    """Scan one carrier text, keeping both ``findings`` and ``threat_model_escalations``.

    Returns ``(status, findings_or_none, escalations, dropped)`` with the same
    statuses as ``_parse_findings_from_text``. Findings are sanitized at this
    ingress; escalations are validated but left raw so the harvest pipeline
    converts each exactly once. An escalation-only block is ``ok``, never empty.
    """
    from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
        _escalation_document_error,
    )

    parsed, extract_status = _extract_findings_json(text)
    if extract_status == "no_marker":
        return "no_marker", None, [], 0
    if extract_status == "unparseable_block" or parsed is None:
        return "unparseable_block", None, [], 0
    raw_escalations: Any = []
    if isinstance(parsed, dict):
        raw_escalations = parsed.get("threat_model_escalations") or []
        parsed = parsed.get("findings")
    # Fail closed on roots without an explicit findings list; they must never
    # become a "reviewed clean" empty array (implementation note review, grok/B2).
    if not isinstance(parsed, list) or not isinstance(raw_escalations, list):
        return "unparseable_block", None, [], 0
    kept, dropped = _tolerant_harvest_items(parsed)
    escalations: list[dict[str, Any]] = []
    for item in raw_escalations:
        if _escalation_document_error(item) is None:
            escalations.append(dict(item))
        else:
            dropped += 1
    if not kept and not escalations:
        return "no_valid_findings", None, [], dropped
    return "ok", kept, escalations, dropped


def _threat_model_identity(receipt: Any) -> dict[str, Any]:
    """Optional identity fields carrying a dispatch receipt's ``threat_model_pin``.

    Empty for pre-upgrade receipts, so legacy identities keep their exact shape.
    ``threat_model_registry_sha256`` is the replay-checked pin digest; it is not
    a declarable identity field, so receipt identity matching is unchanged.
    """
    pin = receipt.get("threat_model_pin") if isinstance(receipt, dict) else None
    if not isinstance(pin, dict):
        return {}
    return {"threat_model_pin": dict(pin), "threat_model_registry_sha256": pin.get("registry_sha256")}


# Harvest reasons that leave the review ceremony failed (the pass outcome itself stands).
_CEREMONY_FAILED_HARVEST_REASONS = frozenset({"record_failed", "record_pending", "review_ratchet_context_mismatch"})


def _harvest_ceremony_failed(findings_harvest: Any) -> bool:
    """True when finding persistence did not complete, including a refused v2 carrier binding."""
    return isinstance(findings_harvest, dict) and findings_harvest.get("reason") in _CEREMONY_FAILED_HARVEST_REASONS


def _carrier_ratchet_plan(
    result: dict[str, Any], review_context: Any, *, reconcile_committed: bool
) -> tuple[bool, Any] | dict[str, Any]:
    """Reconcile a host carrier's ratchet binding with the harvest-time ``review_context``.

    Returns ``(run_apply, context)`` or a terminal harvest. Non-carrier documents
    and legacy pre-upgrade carriers (neither ``carrier_schema`` nor
    ``ratchet_context_identity``) keep the exact pre-upgrade rule: apply only
    with a context. A v2 carrier holds pre-ratchet findings, so it binds the
    stable ``(preceding_pass_id, reviewed_tip)`` receipt identity, never the
    moving ``baseline_tip``. Canon v0.31.1 [SECD-05] Fail-safe defaults: a
    malformed or disagreeing binding refuses before any write, leaving the
    recorded blocker in place.
    """
    mismatch = {"status": "record_pending", "reason": "review_ratchet_context_mismatch"}
    is_carrier = result.get("review_result_carrier") is True
    if not is_carrier or ("carrier_schema" not in result and "ratchet_context_identity" not in result):
        return review_context is not None, review_context
    schema = result.get("carrier_schema")
    binding = result.get("ratchet_context_identity")
    if type(schema) is not int or schema != 2 or not isinstance(binding, dict):
        return mismatch
    mode = binding.get("mode")
    if mode == "context_none" and set(binding) == {"mode"}:
        # No context at review time: apply's D1 demotion runs with whatever the
        # harvest loaded (None, or a first-review empty context).
        return True, review_context
    preceding, tip = binding.get("preceding_pass_id"), binding.get("reviewed_tip")
    if mode != "ratcheted" or not isinstance(preceding, str) or not isinstance(tip, str) or not tip:
        return mismatch
    if not reconcile_committed:
        # The runner already recorded this ratcheted product; a redundant
        # receipt-less harvest must not overwrite it.
        return {"status": "skipped", "reason": "recorded_by_runner"}
    if review_context is None or (review_context.preceding_pass_id, review_context.reviewed_tip) != (preceding, tip):
        return mismatch
    return True, review_context


def _harvest_resolution_metadata(text: str) -> dict[str, Any]:
    """Pass through resolution IDs for the coordinator, without resolving rows."""
    parsed, _ = _extract_findings_json(text)
    if isinstance(parsed, dict) and isinstance(parsed.get("findings"), list):
        resolved = parsed.get("resolved_findings")
        if isinstance(resolved, list) and all(isinstance(item, str) for item in resolved):
            return {"resolved_findings": resolved}
    return {}


def _lane_kind(orchestrator_root: Path, task_ref: str, lane_id: str) -> tuple[str | None, bool]:
    """Return (kind, confirmed). confirmed only when MCP params carry an explicit kind.

    Fail-closed: unresolved lookup (exception, missing params, or invalid kind)
    returns ``(None, False)`` — never fabricates the domain default ``"implement"``
    (cs0166-r07-10 / DOM-06). Callers must refuse implement-only and review-only
    routing until kind is confirmed; treating a blipped review lane as implement
    would run TEST_CMD and misclassify clean-tree needs_guidance as transport failure.
    """
    try:
        from workbay_orchestrator_mcp.orchestration import worker_daemon as _wd  # noqa: PLC0415

        params = _wd._fetch_mcp_lane_params(Path(orchestrator_root), task_ref, lane_id)
        if not isinstance(params, dict):
            return None, False
        kind = params.get("lane_kind")
        if kind in ("implement", "review"):
            return str(kind), True
        return None, False
    except Exception:  # noqa: BLE001 — unresolved is typed unavailable, not implement
        return None, False


def _claim_contradicted_by_evidence(exec_probe: dict[str, Any], raw_payload: Any) -> bool:
    """True when structured payload claims finished work under a clean, unmoved tree.

    Structured signals only — never NLP-match the free-form summary alone (implementation note S4).
    """
    if bool(exec_probe.get("tests_run")):
        return True
    if isinstance(raw_payload, dict):
        if raw_payload.get("handoff_action") == "merge_ready":
            return True
        if raw_payload.get("merge_ready") is True:
            return True
    return False


# Machine-readable harvest verdicts threaded onto the pass payload (fail-closed
# review contract). Only ``recorded`` and ``reviewed_clean`` may produce a
# passing review outcome; ``harvest_failed`` must never look like either.
# ``not_attempted`` is emitted only for non-review terminals (no review product
# expected) and is intentionally excluded from _PASSING_HARVEST_VERDICTS so it
# can never promote a lane to review_complete.
HARVEST_VERDICT_RECORDED = "recorded"
HARVEST_VERDICT_REVIEWED_CLEAN = "reviewed_clean"
HARVEST_VERDICT_HARVEST_FAILED = "harvest_failed"
HARVEST_VERDICT_NOT_ATTEMPTED = "not_attempted"
_PASSING_HARVEST_VERDICTS = frozenset({HARVEST_VERDICT_RECORDED, HARVEST_VERDICT_REVIEWED_CLEAN})


def _harvest_verdict(harvest: dict[str, Any] | None) -> str:
    """Stable typed harvest verdict from harvest *data* [AGT-21][OBS-08][SECD-05].

    - ``recorded``: ≥1 finding parsed and persisted with no malformed items
      dropped (status == recorded and dropped == 0).
    - ``reviewed_clean``: well-formed EMPTY findings array (reason
      ``no_valid_findings`` with ``dropped == 0``) — genuine reviewed-and-found-nothing.
    - ``harvest_failed``: every other case — including ``salvaged_unstructured``,
      missing/duplicate marker, unparseable JSON, any malformed array item
      (``dropped > 0``), persist failure, or non-dict harvest. Never eligible for ``review_complete``;
      must not be collapsed into the empty-findings shape of ``reviewed_clean``.

    Callers that emit onto the pass payload must further gate with
    ``review_product_harvest``: non-review terminals emit
    ``HARVEST_VERDICT_NOT_ATTEMPTED`` instead of ``harvest_failed`` so
    implement lanes never look like broken review capture.
    """
    if not isinstance(harvest, dict):
        return HARVEST_VERDICT_HARVEST_FAILED
    dropped = harvest.get("dropped", 0)
    if harvest.get("status") == "recorded" and type(dropped) is int and dropped == 0:
        return HARVEST_VERDICT_RECORDED
    if harvest.get("status") == "salvaged_unstructured":
        return HARVEST_VERDICT_HARVEST_FAILED
    if (
        harvest.get("reason") == "no_valid_findings"
        and type(dropped) is int
        and dropped == 0
        and not harvest.get("unverified_listed_finding_ids")
    ):
        return HARVEST_VERDICT_REVIEWED_CLEAN
    return HARVEST_VERDICT_HARVEST_FAILED


def _pass_result_summary(
    final_result: dict[str, Any] | None,
    *,
    outcome: str,
    error: str | None = None,
    reason: str | None = None,
) -> str:
    """Return the required non-empty summary for a terminal pass envelope."""
    candidates = (error, final_result.get("summary") if isinstance(final_result, dict) else None, reason)
    for candidate in candidates:
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return f"Offload pass ended with outcome '{outcome}'."


def _harvest_block_parsed(harvest: dict[str, Any] | None) -> bool:
    """True when harvest found a *clean well-formed* GROK_REVIEW_FINDINGS_JSON block (implementation note R3).

    ``recorded`` (>=1 finding) or an EMPTY array (``no_valid_findings`` with
    ``dropped == 0`` — "reviewed clean") both mean a reviewer emitted a well-formed
    block. Completeness is a separate ``_review_completion`` predicate; a parsed
    block is necessary for ``review_complete`` but not sufficient. A missing
    marker (``no_findings_block``), invalid / non-list JSON (``unparseable_block``),
    an ALL-MALFORMED array (``no_valid_findings`` with ``dropped > 0`` — a broken
    reviewer), or a persist failure (``record_failed``) is NOT a clean block and
    must not type review_complete (grok/B2 false-success guard).
    """
    return _harvest_verdict(harvest) in _PASSING_HARVEST_VERDICTS


def _last_review_verdict_token(text: str) -> str | None:
    """Return the last ``REVIEW_VERDICT: <token>`` on its own line, or None."""
    token = None
    for match in _REVIEW_VERDICT_LINE_RE.finditer(text):
        token = match.group(1)
    return token


def _review_completion(final_result: dict[str, Any] | None) -> dict[str, Any]:
    """Typed review completeness. Fail closed [SECD-05][AGT-21][OBS-08].

    Returns ``{"complete": bool, "verdict": str | None, "reason": str}``.
    Never infers completeness from harvest, handoff_action, blockers, or summary prose.
    """
    unavailable = {
        "complete": False,
        "verdict": None,
        "reason": REVIEW_COMPLETION_UNAVAILABLE,
    }
    if not isinstance(final_result, dict):
        return unavailable
    if final_result.get("review_result_carrier") is True:
        status = final_result.get("review")
        if not isinstance(status, str) or not status:
            status = "ok"
        complete = status not in _CARRIER_INCOMPLETE_STATUSES
        return {
            "complete": complete,
            "verdict": f"carrier:{status}",
            "reason": REVIEW_COMPLETION_DECLARED if complete else REVIEW_COMPLETION_INCOMPLETE,
        }
    token: str | None = None
    for key in ("details", "summary"):
        text = final_result.get(key)
        if not isinstance(text, str) or not text:
            continue
        found = _last_review_verdict_token(text)
        if found is not None:
            token = found
    if token is None:
        return unavailable
    if token in _REVIEW_COMPLETE_TOKENS:
        return {"complete": True, "verdict": token, "reason": REVIEW_COMPLETION_DECLARED}
    if token == _REVIEW_INCOMPLETE_TOKEN:
        return {"complete": False, "verdict": token, "reason": REVIEW_COMPLETION_INCOMPLETE}
    return {"complete": False, "verdict": token, "reason": REVIEW_COMPLETION_INVALID}


def _safe_final_result(run_ctx: Any) -> dict[str, Any]:
    """Read the current spool, pre-cleanup snapshot, or exact remote result."""
    from workbay_orchestrator_mcp.orchestration import worker_daemon as _wd  # noqa: PLC0415

    try:
        if getattr(run_ctx, "final_result_path", None):
            loaded = _wd._load_result(Path(run_ctx.final_result_path))
            if isinstance(loaded, dict) and loaded:
                return loaded
    except (OSError, json.JSONDecodeError, RuntimeError, TypeError, ValueError):
        pass
    snapshot = getattr(run_ctx, "final_result_snapshot", None)
    if isinstance(snapshot, dict) and snapshot:
        return snapshot
    # The adapter stamps this execution's raw_payload.result_path. Never glob
    # for the newest lane spool: that could silently import an older verdict.
    try:
        remote_path = getattr(run_ctx, "remote_result_path", None)
        if remote_path:
            loaded = _wd._load_result(Path(remote_path))
            if isinstance(loaded, dict):
                return loaded
    except (OSError, json.JSONDecodeError, RuntimeError, TypeError, ValueError):
        pass
    return {}


def _safe_latest_worker_report(task_ref: str, lane_id: str) -> dict[str, Any] | str | None:
    """Best-effort latest worker report for harvest; ``None`` on any failure (implementation note)."""
    try:
        return _latest_worker_report(task_ref, lane_id)
    except Exception:  # noqa: BLE001 — report load is best-effort for harvest
        return None


def _is_transport_only_carrier(carrier_name: str, text: str, raw_payload: Any) -> bool:
    """Exclude adapter-stamped stderr copies, never infer provenance from prose.

    Reports are independent reviewer evidence even when they quote the same
    diagnostic. The adapter must stamp the exact stderr tail it forwards into
    result fields; absent that provenance, those fields remain reviewer text.
    """
    if carrier_name == "report" or not isinstance(raw_payload, dict):
        return False
    return any(
        isinstance(tail, str) and bool(tail.strip()) and text.strip() == tail.strip()
        for tail in (raw_payload.get("transport_stderr_tail"), raw_payload.get("stderr_tail"))
    )


_REVIEW_REQUIRED_IDENTITY_FIELDS = (
    "pass_id",
    "task_ref",
    "lane_id",
    "base_sha",
    "tip_sha",
    "backend",
    "model",
    "reasoning_effort",
)
_REVIEW_DECLARABLE_IDENTITY_FIELDS = ("dispatch_id", "agent_stream_path")
_REVIEW_IDENTITY_FIELDS = _REVIEW_REQUIRED_IDENTITY_FIELDS + _REVIEW_DECLARABLE_IDENTITY_FIELDS


def _review_identity_complete(identity: dict[str, Any]) -> bool:
    return all(
        isinstance(identity.get(key), str) and bool(identity[key].strip()) for key in _REVIEW_REQUIRED_IDENTITY_FIELDS
    ) and all(
        key in identity and (identity[key] is None or (isinstance(identity[key], str) and bool(identity[key].strip())))
        for key in _REVIEW_DECLARABLE_IDENTITY_FIELDS
    )


def _review_identity_matches(saved: dict[str, Any], current: dict[str, Any]) -> bool:
    return (
        _review_identity_complete(saved)
        and _review_identity_complete(current)
        and all(saved.get(key) == current.get(key) for key in _REVIEW_IDENTITY_FIELDS)
    )


class _IncompleteReviewStream(ValueError):
    pass


def _review_stream_text(identity: dict[str, Any]) -> str | None:
    """Read only the bounded terminal tail of this pass's attributed spool."""
    path = identity.get("agent_stream_path")
    if not identity.get("pass_id") or not isinstance(path, str) or not path:
        return None
    try:
        if not Path(path).is_file():
            return None
        with Path(path).open("rb") as stream:
            stream.seek(0, 2)
            size = stream.tell()
            stream.seek(max(0, size - 2 * 1024 * 1024))
            tail = stream.read(2 * 1024 * 1024)
            if size > 2 * 1024 * 1024:
                boundary = tail.find(b"\n")
                if boundary < 0:
                    raise _IncompleteReviewStream()
                tail = tail[boundary + 1 :]
            lines = tail.decode("utf-8", errors="replace").splitlines()
    except OSError:
        return None

    def texts(value: Any, depth: int = 0) -> list[str]:
        if depth > 12:
            return []
        if isinstance(value, str):
            return [value]
        if isinstance(value, list):
            return [text for item in value for text in texts(item, depth + 1)]
        if isinstance(value, dict):
            if value.get("role") in {"user", "system", "tool"} or value.get("type") in {
                "user",
                "tool_use",
                "tool_result",
            }:
                return []
            return [
                text
                for key in ("text", "details", "content", "message", "delta", "result", "item", "output")
                if key in value
                for text in texts(value[key], depth + 1)
            ]
        return []

    chunks = []
    incomplete = False
    for line in lines:
        if len(line) > 1024 * 1024:
            incomplete = True
            continue
        try:
            candidate = "\n".join(texts(json.loads(line)))
        except (ValueError, RecursionError):
            incomplete = True
            continue
        chunks.append(candidate)
    text = "\n".join(chunks)
    marker = text.rfind("GROK_REVIEW_FINDINGS_JSON")
    if incomplete:
        raise _IncompleteReviewStream()
    return text[marker:] if marker >= 0 else None


def _harvest_structured_degraded_findings(
    findings: list[dict[str, Any]],
    *,
    task_ref: str,
    lane_id: str | None,
    session: str,
    orchestrator_root: Path,
    reconcile_committed: bool = False,
    operation_token: str | None = None,
) -> dict[str, Any]:
    """Record schema-valid degraded findings without a marker or parse rewrite.

    The self-reported ``result_parse`` stays ``degraded`` (OBS-08). A failed
    write names ``unrecorded_ids`` and never looks recorded.
    """
    from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
        FindingsPersistError,
        _persist_shortfall_block,
        _record_findings,
        finding_stable_id,
    )

    findings = _link_prior_findings(findings, task_ref=task_ref, orchestrator_root=Path(orchestrator_root))
    finding_links = _harvest_finding_links(findings, lane_id)
    record_kwargs: dict[str, Any] = {}
    if reconcile_committed:
        record_kwargs = {"reconcile_committed": True, "operation_token": operation_token}

    def _unrecorded_fallback() -> list[str]:
        ids = [finding_stable_id(item) for item in findings if isinstance(item, dict)]
        return ids or ["unrecorded"]

    try:
        persist = _record_findings(
            findings,
            task_ref=task_ref,
            session=session,
            lane_id=lane_id,
            orchestrator_root=Path(orchestrator_root),
            **record_kwargs,
        )
    except FindingsPersistError as exc:
        shortfall = _persist_shortfall_block(exc)
        if not shortfall["unrecorded_ids"]:
            shortfall["unrecorded_ids"] = _unrecorded_fallback()
        return {
            "status": "skipped",
            "reason": "record_failed",
            "result_parse": "degraded",
            **shortfall,
        }
    except Exception as exc:  # noqa: BLE001 — harvest must never raise
        return {
            "status": "skipped",
            "reason": "record_failed",
            "result_parse": "degraded",
            "recorded_ids": [],
            "unrecorded_ids": _unrecorded_fallback(),
            "unrecorded_findings": [dict(item) for item in findings if isinstance(item, dict)],
            "causes": {"record": f"{type(exc).__name__}: {exc}"},
        }
    findings = _link_prior_findings(findings, task_ref=task_ref, orchestrator_root=Path(orchestrator_root))
    finding_links = _harvest_finding_links(findings, lane_id)
    shortfall = _persist_shortfall_block(persist)
    recorded_ids = list(shortfall["recorded_ids"])
    if shortfall["unrecorded_ids"] or not recorded_ids:
        if not shortfall["unrecorded_ids"]:
            shortfall["unrecorded_ids"] = _unrecorded_fallback()
        return {
            "status": "skipped",
            "reason": "record_failed",
            "result_parse": "degraded",
            "legacy_reconciliation": persist.get("legacy_reconciliation", "none"),
            "legacy_cause": persist.get("legacy_cause"),
            **shortfall,
        }
    return {
        "status": "recorded",
        "result_parse": "degraded",
        "legacy_reconciliation": persist.get("legacy_reconciliation", "none"),
        "legacy_cause": persist.get("legacy_cause", shortfall["causes"].get("legacy_reconciliation")),
        "count": len(recorded_ids),
        "finding_ids": [
            next((link["finding_id"] for link in finding_links if link["reported_finding_id"] == fid), fid)
            for fid in recorded_ids
        ],
        "finding_links": finding_links,
        "carrier": "schema",
        "dropped": 0,
        **shortfall,
    }


def _structured_degraded_rows(document: dict[str, Any], threat_model: Any) -> list[dict[str, Any]]:
    """The shared ingress pipeline for a schema-valid degraded document.

    Sanitize model findings, convert raw escalations exactly once, then apply
    the pinned threat-model scope (``review_runner.threat_model_review_findings``).
    """
    from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
        threat_model_review_findings,
    )

    rows, _invalid = threat_model_review_findings(
        document["findings"], document.get("threat_model_escalations"), threat_model
    )
    return rows


def _stamp_schema_degraded_review(review_output: Any, *, threat_model_pin: Any = None, **kwargs: Any) -> Any:
    """Persist a schema-valid degraded review onto a copy of the review output.

    Dormant on ``run_review`` outputs: their extra keys never match the review
    document schema, so only a bare (3- or 4-key) degraded document is stamped.
    """
    if not isinstance(review_output, dict):
        return review_output
    from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
        finding_stable_id,
        schema_degraded_document,
        threat_model_review_context,
    )

    document = schema_degraded_document(review_output)
    if document is None:
        return review_output
    orchestrator_root = kwargs.get("orchestrator_root")
    threat_model = threat_model_review_context(
        Path(orchestrator_root) if orchestrator_root is not None else None, threat_model_pin
    )
    findings = _structured_degraded_rows(document, threat_model)
    if not findings:
        return review_output
    harvest = _harvest_structured_degraded_findings(findings, **kwargs)
    stamped = dict(review_output)
    stamped["result_parse"] = "degraded"
    recorded = harvest.get("recorded_ids")
    if not isinstance(recorded, list):
        recorded = harvest.get("finding_ids")
    stamped["recorded_finding_ids"] = (
        [str(item) for item in recorded if isinstance(item, str) and item] if isinstance(recorded, list) else []
    )
    raw_unrecorded = harvest.get("unrecorded_ids")
    unrecorded_ids = (
        [str(item) for item in raw_unrecorded if isinstance(item, str) and item]
        if isinstance(raw_unrecorded, list)
        else []
    )
    if harvest.get("status") != "recorded" and not unrecorded_ids:
        unrecorded_ids = [finding_stable_id(item) for item in findings]
    stamped["unrecorded_ids"] = unrecorded_ids
    return stamped


def _link_prior_findings(
    findings: list[dict[str, Any]],
    *,
    task_ref: str,
    orchestrator_root: Path,
) -> list[dict[str, Any]]:
    """Apply durable dispositions before recording or deciding on another fix round."""
    from workbay_handoff_mcp import RuntimeConfig, configure_runtime
    from workbay_handoff_mcp.review_findings_recording import link_prior_review_findings

    runtime = RuntimeConfig.for_repo(orchestrator_root)
    if not isinstance(runtime.db_path, Path) or not runtime.db_path.exists():
        return findings
    configure_runtime(runtime)
    return link_prior_review_findings(task_ref, findings)


def _harvest_finding_links(findings: list[dict[str, Any]], lane_id: str | None) -> list[dict[str, Any]]:
    from workbay_orchestrator_mcp.orchestration.review_runner import _generate_finding_id  # noqa: PLC0415

    occurrences: dict[str, int] = {}
    links = []
    for finding in sorted(findings, key=lambda f: (_generate_finding_id(lane_id, 0, f), json.dumps(f, sort_keys=True))):
        base_id = _generate_finding_id(lane_id, 0, finding)
        occurrences[base_id] = occurrences.get(base_id, 0) + 1
        ordinal = occurrences[base_id]
        reported_id = base_id if ordinal == 1 else f"{base_id}-{ordinal}"
        if finding.get("linked_finding_id"):
            links.append(
                {
                    "reported_finding_id": reported_id,
                    "finding_id": finding["linked_finding_id"],
                    "prior_disposition": finding["prior_disposition"],
                }
            )
    return links


def _harvest_review_findings(
    result: dict[str, Any],
    report: dict[str, Any] | str | None,
    *,
    task_ref: str,
    lane_id: str | None,
    session: str,
    orchestrator_root: Path,
    salvage_unstructured: bool = True,
    receipt_path: Path | None = None,
    receipt_identity: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Persist review intent before MCP writes; retain source and attribution."""
    from workbay_orchestrator_mcp.orchestration.pass_rescue import _atomic_write

    kwargs = dict(
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        orchestrator_root=str(orchestrator_root),
        salvage_unstructured=salvage_unstructured,
    )
    import uuid

    identity = {**(receipt_identity or {}), "task_ref": task_ref, "lane_id": lane_id}
    receipt = dict(
        identity=identity,
        result=result,
        report=report,
        kwargs=kwargs,
        status="record_pending",
        operation_token=result.get("review_operation_token") or uuid.uuid4().hex,
    )
    if receipt_path is not None:
        if not _review_identity_complete(identity):
            return {"status": "refused", "reason": "identity_incomplete"}
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        if receipt_path.exists():
            receipt = json.loads(receipt_path.read_text())
            saved_identity = {
                **receipt["identity"],
                "task_ref": receipt["kwargs"]["task_ref"],
                "lane_id": receipt["kwargs"].get("lane_id"),
            }
            if not _review_identity_complete(saved_identity) or not _review_identity_complete(identity):
                return {"status": "refused", "reason": "identity_incomplete"}
            if not _review_identity_matches(saved_identity, identity) or any(
                saved_identity.get(key) != identity.get(key)
                for key in ("branch", "worktree_path", "threat_model_registry_sha256")
                if saved_identity.get(key) is not None or identity.get(key) is not None
            ):
                # Absent and None are the same legacy value; a one-sided or differing
                # threat-model registry pin cannot replay this receipt.
                return {"status": "refused", "reason": "review_receipt_identity_mismatch"}
            if receipt.get("status") == "recorded":
                return receipt["harvest"]
            result, report, kwargs = receipt["result"], receipt["report"], receipt["kwargs"]
            # The pin is derived from the current identity only; saved kwargs never supply it.
            kwargs = {key: value for key, value in kwargs.items() if key != "threat_model_pin"}
        else:
            _atomic_write(receipt_path, json.dumps(receipt))
    from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
        schema_degraded_document,
    )

    threat_model_pin = identity.get("threat_model_pin")
    # A schema-valid degraded document is harvested from its findings. Do not
    # promote result_parse to ok or replace the document with a stream marker.
    structured_degraded = schema_degraded_document(result)
    try:
        stream_text = None if structured_degraded is not None else _review_stream_text(identity)
    except _IncompleteReviewStream:
        return {"status": "skipped", "reason": "incomplete_stream"}
    if stream_text:
        result = {**result, "details": stream_text, "result_parse": "ok"}
    review_context = None
    if receipt_path is not None and identity.get("branch"):
        from workbay_orchestrator_mcp.orchestration.review_ratchet import RatchetRefused, load_context

        try:
            review_context = load_context(
                Path(identity.get("worktree_path") or orchestrator_root),
                receipt_path.parent,
                task_ref=task_ref,
                branch=identity["branch"],
                current_pass_id=identity.get("pass_id"),
                before=identity.get("started_at"),
                orchestrator_root=Path(orchestrator_root),
                **({"before_native": identity} if identity.get("native_result_sha256") else {}),
            )
        except RatchetRefused as exc:
            return {"status": "refused", "reason": str(exc)}
    harvest = _harvest_review_findings_once(
        result,
        report,
        reconcile_committed=receipt_path is not None,
        operation_token=receipt.get("operation_token") if receipt_path is not None else None,
        review_context=review_context,
        review_repo=Path(identity.get("worktree_path") or orchestrator_root),
        threat_model_pin=threat_model_pin,
        **kwargs,
    )
    if receipt_path is not None and harvest.get("reason") == "record_failed":
        harvest = {**harvest, "status": "record_pending"}
    if harvest.get("reason") == "review_ratchet_context_mismatch":
        # Refused before any write: no carried-list blending, receipt stays record_pending.
        receipt["harvest"] = harvest
        receipt["status"] = "record_pending"
        if receipt_path is not None:
            _atomic_write(receipt_path, json.dumps(receipt))
        return harvest
    if review_context is not None:
        from workbay_orchestrator_mcp.orchestration.review_ratchet import unresolved_listed

        harvest["unverified_listed_finding_ids"] = unresolved_listed(
            Path(orchestrator_root), review_context, task_ref=task_ref
        )
    carried = (
        harvest.get("unverified_listed_finding_ids") or []
        if receipt_path is not None and review_context is not None
        else []
    )
    if receipt_path is not None and (harvest.get("status") == "recorded" or carried):
        from workbay_handoff_mcp.shared_schema import _get_db_connection
        from workbay_protocol.review_impact import is_blocking

        with _get_db_connection() as conn:
            ids = set(harvest.get("finding_ids") or [])
            harvest["blocking_findings"] = [
                dict(row)
                for row in conn.execute("SELECT * FROM review_findings WHERE task_ref = ?", (task_ref,))
                if row["finding_id"] in ids and row["status"] == "open" and is_blocking(dict(row))
            ]
        # The next load_context names only this receipt's blocking snapshots. Carry
        # each still-unverified named blocker forward with its original snapshot
        # until an explicit verified disposition releases it.
        if carried:
            published = {row["finding_id"] for row in harvest["blocking_findings"]}
            snapshots = {str(item["finding_id"]): item for item in review_context.listed_findings}
            harvest["blocking_findings"] += [dict(snapshots[fid]) for fid in carried if fid not in published]
            harvest["finding_ids"] = [*(harvest.get("finding_ids") or []), *(fid for fid in carried if fid not in ids)]
        # A listed-only final gate classifies only its trusted reserved scope.
        from workbay_orchestrator_mcp.orchestration.review_cycle_dispatch import scope_harvest

        harvest = scope_harvest(Path(identity.get("worktree_path") or orchestrator_root), identity, harvest)
    receipt["harvest"] = harvest
    receipt["status"] = (
        "recorded"
        if (_harvest_block_parsed(harvest) or harvest.get("status") == "salvaged_unstructured")
        else "record_pending"
    )
    if receipt_path is not None:
        _atomic_write(receipt_path, json.dumps(receipt))
    return harvest


def _harvest_review_findings_once(
    result: dict[str, Any],
    report: dict[str, Any] | str | None,
    *,
    task_ref: str,
    lane_id: str | None,
    session: str,
    orchestrator_root: Path,
    salvage_unstructured: bool = True,
    reconcile_committed: bool = False,
    operation_token: str | None = None,
    review_context: Any = None,
    review_repo: Path | None = None,
    threat_model_pin: Any = None,
) -> dict[str, Any]:
    """Scan terminal pass result for ``GROK_REVIEW_FINDINGS_JSON`` and record findings.

    internal: every parsed product runs sanitize -> escalation
    conversion -> pinned threat-model scope before the ratchet, and a host
    carrier's ratchet binding is reconciled by ``_carrier_ratchet_plan`` before
    any record.

    Fail-open: never raises, never mutates pass outcome. Carrier order (first
    that yields ≥1 parseable finding wins): details → summary →
    raw_payload.details → details_artifact_ref rematerialization → report body
    (implementation note R1/R2). If every non-empty carrier is marker-free, preserve the
    first one's prose as one typed, bounded unstructured finding [OBS-08].
    """
    try:
        if not isinstance(result, dict):
            result = {}
        raw_payload = result.get("raw_payload")
        typed_dispatch_refusal = _is_typed_dispatch_refusal(raw_payload)

        # implementation note D9: harvest skips any result whose result_parse is not "ok",
        # except a schema-valid self-reported degraded document with findings.
        from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
            _persist_shortfall_block,
            review_result_is_harvestable,
            review_schema_document,
            schema_degraded_document,
            threat_model_review_context,
            threat_model_review_findings,
        )

        plan = _carrier_ratchet_plan(result, review_context, reconcile_committed=reconcile_committed)
        if isinstance(plan, dict):
            return plan
        run_apply, ratchet_context = plan
        threat_model = (
            threat_model_review_context(review_repo or Path(orchestrator_root), threat_model_pin)
            if threat_model_pin is not None
            else None
        )

        document = schema_degraded_document(result)
        if document is not None:
            structured = _structured_degraded_rows(document, threat_model)
            if run_apply:
                from workbay_orchestrator_mcp.orchestration.review_ratchet import apply, reopen_new_damage

                structured = apply(review_repo or Path(orchestrator_root), structured, ratchet_context)
                if ratchet_context is not None:
                    reopen_new_damage(Path(orchestrator_root), structured, ratchet_context, task_ref=task_ref)
            return _harvest_structured_degraded_findings(
                structured,
                task_ref=task_ref,
                lane_id=lane_id,
                session=session,
                orchestrator_root=Path(orchestrator_root),
                reconcile_committed=reconcile_committed,
                operation_token=operation_token,
            )

        if not review_result_is_harvestable(result):
            if (
                isinstance(result, dict)
                and "findings" in result
                and result.get("result_parse") == "degraded"
                and review_schema_document(result) is None
            ):
                return {"status": "skipped", "reason": "schema_invalid"}
            return {"status": "skipped", "reason": "result_parse_degraded"}

        carriers: list[tuple[str, str | None]] = []
        details = result.get("details")
        carriers.append(("details", details if isinstance(details, str) else None))
        summary = result.get("summary")
        carriers.append(("summary", summary if isinstance(summary, str) else None))

        if isinstance(raw_payload, dict):
            raw_details = raw_payload.get("details")
            carriers.append(("raw_payload", raw_details if isinstance(raw_details, str) else None))
        else:
            carriers.append(("raw_payload", None))

        artifact_text: str | None = None
        artifact_ref = result.get("details_artifact_ref")
        if artifact_ref is not None:
            try:
                artifact_text = _rematerialize_details_artifact(int(artifact_ref), Path(orchestrator_root))
            except (TypeError, ValueError):
                artifact_text = None
        carriers.append(("artifact", artifact_text))
        carriers.append(("report", _report_scan_text(report)))

        findings_block_present = any(
            isinstance(text, str) and _MARKER_LINE_RE.search(text) is not None for _, text in carriers
        )
        text_refusal_present = any(
            carrier_name != "report" and text and text.strip() and _is_dispatch_refusal_carrier(text)
            for carrier_name, text in carriers
        )
        refusal_product_metadata = {}
        if findings_block_present and (typed_dispatch_refusal or text_refusal_present):
            refusal_product_metadata = {
                "salvage_suppressed": "none",
                "salvage_suppressed_by": "none",
                "salvage_note": "structured_findings_block_present; refusal did not suppress review product",
            }

        # A loaded result with blank review fields is an empty product, not
        # missing evidence. Only the absent-result sentinel implies source loss.
        if not result and not any(text and text.strip() for _, text in carriers):
            return {"status": "skipped", "reason": "harvest_source_missing"}

        saw_unparseable = False
        saw_no_valid = False
        last_dropped = 0
        last_resolution_metadata: dict[str, Any] = {}
        salvage_carrier: tuple[str, str] | None = None
        transport_carrier: str | None = None
        dispatch_refusal_carrier: str | None = None
        dispatch_refusal_by: str | None = None

        for carrier_name, text in carriers:
            if not text or not text.strip():
                continue
            if carrier_name != "report" and typed_dispatch_refusal and not findings_block_present:
                if dispatch_refusal_carrier is None:
                    dispatch_refusal_carrier = carrier_name
                    dispatch_refusal_by = "typed"
                continue
            if _is_transport_only_carrier(carrier_name, text, raw_payload):
                if transport_carrier is None:
                    transport_carrier = carrier_name
                continue
            if carrier_name != "report" and not findings_block_present and _is_dispatch_refusal_carrier(text):
                if dispatch_refusal_carrier is None:
                    dispatch_refusal_carrier = carrier_name
                    dispatch_refusal_by = "text"
                continue
            status, findings, escalations, dropped = _parse_review_payload_from_text(text)
            if status == "no_marker":
                if salvage_carrier is None:
                    salvage_carrier = (carrier_name, text.strip())
                continue
            if status == "unparseable_block":
                # Marker present but unparseable here — remember it and keep trying
                # later, more-authoritative carriers. A truncated top-level
                # ``details`` can hold a partial marker while ``raw_payload.details``
                # / the rematerialized artifact hold the full block; short-circuiting
                # here would drop harvestable findings (reported post-loop only if
                # no carrier parses).
                saw_unparseable = True
                continue
            if status == "no_valid_findings":
                saw_no_valid = True
                last_dropped = dropped
                last_resolution_metadata = _harvest_resolution_metadata(text)
                continue
            # status == "ok"
            assert findings is not None
            # Escalations convert once here (v2 carriers hold them raw), then scope.
            findings, _invalid = threat_model_review_findings(findings, escalations, threat_model)
            attribution_evidence = []
            if run_apply:
                from workbay_orchestrator_mcp.orchestration.review_ratchet import apply, reopen_new_damage

                findings = apply(
                    review_repo or Path(orchestrator_root), findings, ratchet_context, evidence_log=attribution_evidence
                )
                if ratchet_context is not None:
                    reopen_new_damage(Path(orchestrator_root), findings, ratchet_context, task_ref=task_ref)
            findings = _link_prior_findings(findings, task_ref=task_ref, orchestrator_root=Path(orchestrator_root))
            finding_links = _harvest_finding_links(findings, lane_id)
            try:
                from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
                    _record_findings,
                )

                persist = _record_findings(
                    findings,
                    task_ref=task_ref,
                    session=session,
                    lane_id=lane_id,
                    orchestrator_root=Path(orchestrator_root),
                    **({"review_context": review_context} if review_context is not None else {}),
                    **(
                        {"reconcile_committed": True, "operation_token": operation_token} if reconcile_committed else {}
                    ),
                )
            except Exception as exc:  # noqa: BLE001 — harvest must never raise
                logger.warning(
                    "review findings persist failed with zero rows recorded (task_ref=%s session=%s lane_id=%s): %s",
                    task_ref,
                    session,
                    lane_id,
                    exc,
                )
                evidence = getattr(exc, "persist", {})
                return {
                    "status": "skipped",
                    "reason": "record_failed",
                    **{key: evidence[key] for key in ("legacy_reconciliation", "legacy_cause") if key in evidence},
                    **_persist_shortfall_block(evidence),
                }
            findings = _link_prior_findings(findings, task_ref=task_ref, orchestrator_root=Path(orchestrator_root))
            finding_links = _harvest_finding_links(findings, lane_id)
            shortfall = _persist_shortfall_block(persist)
            recorded_ids = shortfall["recorded_ids"]
            unrecorded_ids = shortfall["unrecorded_ids"]
            causes = shortfall["causes"]
            reconciliation = {
                "legacy_reconciliation": persist.get("legacy_reconciliation", "none"),
                "legacy_cause": persist.get("legacy_cause", causes.get("legacy_reconciliation")),
            }
            if unrecorded_ids:
                logger.warning(
                    "review findings persist shortfall "
                    "(task_ref=%s session=%s lane_id=%s recorded=%s unrecorded=%s): %s",
                    task_ref,
                    session,
                    lane_id,
                    recorded_ids,
                    unrecorded_ids,
                    causes,
                )
                return {
                    "status": "skipped",
                    "reason": "record_failed",
                    **reconciliation,
                    **shortfall,
                    "carrier": carrier_name,
                    "dropped": dropped,
                }
            return {
                "status": "recorded",
                "unrecorded_ids": [],
                **reconciliation,
                "causes": causes,
                "count": len(recorded_ids),
                "finding_ids": [
                    next((link["finding_id"] for link in finding_links if link["reported_finding_id"] == fid), fid)
                    for fid in recorded_ids
                ],
                "finding_links": finding_links,
                **({"attribution_evidence": attribution_evidence} if attribution_evidence else {}),
                "carrier": carrier_name,
                "dropped": dropped,
                **refusal_product_metadata,
                **_harvest_resolution_metadata(text),
            }

        if saw_unparseable:
            return {"status": "skipped", "reason": "unparseable_block"}
        if saw_no_valid:
            return {
                "status": "skipped",
                "reason": "no_valid_findings",
                "unrecorded_ids": [],
                "dropped": last_dropped,
                **last_resolution_metadata,
            }
        if salvage_unstructured and salvage_carrier is not None:
            carrier_name, salvage_text = salvage_carrier
            description_chars = _UNSTRUCTURED_SALVAGE_MAX_CHARS - len(_UNSTRUCTURED_SALVAGE_PREFIX)
            severity, marker_counts = _salvage_severity(salvage_text)
            severity_source = "explicit_marker" if any(marker_counts.values()) else "default_low"
            salvage_finding = {
                "severity": severity,
                "category": "harvest-salvage",
                "file_path": _UNSTRUCTURED_SALVAGE_FILE_PATH,
                "description": _UNSTRUCTURED_SALVAGE_PREFIX + salvage_text[:description_chars],
            }
            try:
                from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
                    _record_findings,
                )

                persist = _record_findings(
                    [salvage_finding],
                    task_ref=task_ref,
                    session=session,
                    lane_id=lane_id,
                    orchestrator_root=Path(orchestrator_root),
                    **(
                        {"reconcile_committed": True, "operation_token": operation_token} if reconcile_committed else {}
                    ),
                )
            except Exception as exc:  # noqa: BLE001 — harvest must never raise
                evidence = getattr(exc, "persist", {})
                return {
                    "status": "skipped",
                    "reason": "record_failed",
                    **{key: evidence[key] for key in ("legacy_reconciliation", "legacy_cause") if key in evidence},
                    **_persist_shortfall_block(evidence),
                }
            shortfall = _persist_shortfall_block(persist)
            recorded_ids = shortfall["recorded_ids"]
            unrecorded_ids = shortfall["unrecorded_ids"]
            causes = shortfall["causes"]
            reconciliation = {
                "legacy_reconciliation": persist.get("legacy_reconciliation", "none"),
                "legacy_cause": persist.get("legacy_cause", causes.get("legacy_reconciliation")),
            }
            if unrecorded_ids:
                logger.warning(
                    "review findings persist shortfall "
                    "(task_ref=%s session=%s lane_id=%s recorded=%s unrecorded=%s): %s",
                    task_ref,
                    session,
                    lane_id,
                    recorded_ids,
                    unrecorded_ids,
                    causes,
                )
                return {
                    "status": "skipped",
                    "reason": "record_failed",
                    **reconciliation,
                    **shortfall,
                    "carrier": carrier_name,
                }
            return {
                "status": "salvaged_unstructured",
                **reconciliation,
                "causes": causes,
                "reason": "no_findings_block",
                "salvaged_chars": len(salvage_text),
                "carrier": carrier_name,
                "count": len(recorded_ids),
                "finding_ids": recorded_ids,
                "severity_source": severity_source,
                "severity_marker_counts": marker_counts,
            }
        if salvage_unstructured and transport_carrier is not None:
            return {
                "status": "skipped",
                "reason": "no_findings_block",
                "carrier": transport_carrier,
                "salvage_suppressed": "transport_stderr",
            }
        if salvage_unstructured and dispatch_refusal_carrier is not None:
            return {
                "status": "skipped",
                "reason": "no_review_turn",
                "carrier": dispatch_refusal_carrier,
                "salvage_suppressed": "dispatch_refusal",
                "salvage_suppressed_by": dispatch_refusal_by,
            }
        return {"status": "skipped", "reason": "no_findings_block"}
    except Exception:  # noqa: BLE001 — ultimate fail-open for the pass
        return {"status": "skipped", "reason": "record_failed"}


# implementation note R9: a grok pass can die pre-work on a backend-INTERNAL fault (e.g.
# ``max_tokens_truncation``, a provider rate-limit / overload / 5xx). The engine's
# no-auto-retry policy is correct, but a bare ``error`` outcome forces the
# coordinator into log forensics before it can re-dispatch. Classify these as a
# ``backend_transient`` discriminator on the error payload so re-dispatch is a
# mechanical decision (the outcome stays ``error`` — no new enum value).
_BACKEND_TRANSIENT_PATTERNS = re.compile(
    r"(?i)(max_tokens_truncation|max[-_ ]?tokens|truncat|rate[-_ ]?limit|\b429\b|overloaded"
    r"|temporarily unavailable|\b50[023]\b|internal server error|connection reset|connection error"
    r"|service unavailable|upstream (?:error|timeout))"
)


def _is_backend_transient_error(text: str | None) -> bool:
    """implementation note R9: True when an ``error`` outcome's text names a backend-internal
    transient fault safe to mechanically re-dispatch (not a code/worker fault)."""
    if not text:
        return False
    return _BACKEND_TRANSIENT_PATTERNS.search(str(text)) is not None


# implementation note R7: the engine spawns these scripts as subprocesses from the imported
# module's own dir (``SCRIPT_DIR = Path(__file__).parent`` in worker_daemon /
# lane_exec). If a concurrent env flip deletes that source after import, the spawn
# fails as a bare ``lane_prompt.py --check failed (exit 2)`` crash mid-pass.
_ENGINE_CRITICAL_SCRIPTS: tuple[str, ...] = ("offload_pass.py", "lane_prompt.py", "worker_daemon.py")


def _engine_source_integrity_note(engine_dir: Path | None = None) -> str | None:
    """implementation note R7: verify the engine's own on-disk source still exists.

    Returns a remedy string naming ``server_stale_restart_required`` when a
    critical engine script has vanished from the module dir since import (the
    concurrent-env-flip incident), else ``None``. ``engine_dir`` defaults to this
    module's own directory; it is a parameter only so the check is unit-testable.
    Existence is a distinct signal from version/commit skew (already surfaced at
    startup by handoff ``package_skew.emit_src_installed_skew_startup_log``), so
    this is not a forked fingerprint mechanism ([REF-19]).
    """
    resolved = engine_dir if engine_dir is not None else Path(__file__).resolve().parent
    missing = [name for name in _ENGINE_CRITICAL_SCRIPTS if not (resolved / name).exists()]
    if not missing:
        return None
    return (
        "server_stale_restart_required: the orchestrator engine's on-disk source no "
        f"longer exists ({', '.join(missing)} missing under {resolved}); a concurrent "
        "environment flip (e.g. a dev-redirect .pth removing the installed package) "
        "invalidated the running server. Restart the MCP orchestrator server before "
        "dispatching further offload passes."
    )


# implementation note R5: close-time package-smoke wall-clock cap (per touched package).
# A slice whose full-package suite fits under the cap is smoked at closure; a
# suite that overruns degrades to a typed skip (never an unbounded run).
_PACKAGE_SMOKE_WALL_CLOCK_CAP_SECONDS = 300


def _touched_packages(changed_files: list[str] | None, worktree_path: Path) -> dict[str, Path]:
    """Map a slice's ``changed_files`` to the ``packages/<name>/tests`` dirs it
    touched (only packages that actually ship a ``tests`` dir). Sorted by name
    for determinism. implementation note R5."""
    packages: dict[str, Path] = {}
    for entry in changed_files or []:
        parts = str(entry).split("/")
        if len(parts) >= 2 and parts[0] == "packages":
            name = parts[1]
            tests_dir = worktree_path / "packages" / name / "tests"
            if tests_dir.is_dir():
                packages[name] = tests_dir
    return dict(sorted(packages.items()))


def _package_smoke_pythonpath(worktree_path: Path) -> str:
    """Prefer source trees from the checkout being smoked over editable installs."""
    root = Path(worktree_path).resolve()
    source_roots = sorted(path for path in (root / "packages").glob("*/src") if path.is_dir())
    source_roots.append(root / "packages" / "workbay-system")
    inherited = os.environ.get("PYTHONPATH")
    entries = [str(path) for path in source_roots]
    if inherited:
        entries.append(inherited)
    return os.pathsep.join(entries)


def _package_smoke_evidence(proc: subprocess.CompletedProcess[str]) -> str:
    """Keep both output streams and the exit status in a compact smoke note."""
    stdout = "\n".join((proc.stdout or "").strip().splitlines()[-15:])
    stderr = "\n".join((proc.stderr or "").strip().splitlines()[-15:])
    prefix = f"rc={proc.returncode}\nstdout tail:\n"
    stderr_label = "\nstderr tail:\n"
    budget = max(0, 1900 - len(prefix) - len(stderr_label))
    stdout_budget = budget // 2
    stderr_budget = budget - stdout_budget
    if len(stdout) > stdout_budget:
        stdout = stdout[-stdout_budget:] if stdout_budget else ""
    else:
        stderr_budget += stdout_budget - len(stdout)
    if len(stderr) > stderr_budget:
        stderr = stderr[-stderr_budget:] if stderr_budget else ""
    return f"{prefix}{stdout}{stderr_label}{stderr}"


def _package_smoke_failed_node_ids(*streams: str | None) -> list[str]:
    """Parse pytest's ``-rfE`` summary node ids, preserving first-seen order."""
    failed: list[str] = []
    for stream in streams:
        for line in (stream or "").splitlines():
            match = re.match(r"^(?:FAILED|ERROR)\s+(.+)$", line.strip())
            if not match:
                continue
            summary = match.group(1)
            node_id = summary.rsplit(" - ", maxsplit=1)[0] if " - " in summary else summary
            node_id = node_id.strip()
            if node_id and node_id not in failed:
                failed.append(node_id)
    return failed


def _package_smoke_path_guard_fault(*streams: str | None) -> bool:
    marker = re.compile(
        r"ERROR: [A-Za-z_][A-Za-z0-9_.]* loaded from .+, but cwd is .+\. "
        r"Run uv sync --extra dev in this worktree's package directory and retry\."
    )
    return any(marker.fullmatch(line.strip()) for stream in streams for line in (stream or "").splitlines())


def _package_smoke_pytest_unavailable(*streams: str | None) -> bool:
    """Recognize Python's missing-pytest startup error as an environment fault."""
    pytest_started = re.compile(
        r"^(?:={3,}\s*test session starts\s*={3,}|platform\s+\S+|rootdir:|collected\s+\d+\s+items?\b)"
    )
    if any(pytest_started.match(line.strip()) for stream in streams for line in (stream or "").splitlines()):
        return False
    if _package_smoke_failed_node_ids(*streams):
        return False

    # Python prints this diagnostic before pytest can emit a session header.
    # Only interpreter-like prefixes count; arbitrary words can be exception
    # class names emitted by a plugin or wrapper. The bare form keeps
    # compatibility with existing runners that omit the interpreter prefix.
    missing_pytest = re.compile(r"^(?P<program>(?:[A-Za-z]:)?[^:\s]+): No module named pytest$")
    python_basename = re.compile(r"^python(?:[0-9]+(?:\.[0-9]+)*)?$")
    current_interpreter_basename = sys.executable.replace("\\", "/").rsplit("/", maxsplit=1)[-1]
    if current_interpreter_basename.lower().endswith(".exe"):
        current_interpreter_basename = current_interpreter_basename[:-4]
    bare_missing_pytest = re.compile(r"^No module named pytest$")

    def is_interpreter_prefix(program: str) -> bool:
        if program.endswith(("Error", "Exception")):
            return False

        basename = program.rsplit("/", maxsplit=1)[-1].rsplit("\\", maxsplit=1)[-1]
        unqualified_program = program == basename
        if basename.lower().endswith(".exe"):
            basename = basename[:-4]
        python_name = python_basename.fullmatch(basename) is not None
        if not python_name and basename != current_interpreter_basename:
            return False

        # An unqualified non-Python token is not an interpreter path.
        return "/" in program or "\\" in program or (unqualified_program and python_name)

    return any(
        (
            (match := missing_pytest.fullmatch(line.strip())) is not None
            and is_interpreter_prefix(match.group("program"))
        )
        or bare_missing_pytest.fullmatch(line.strip())
        for stream in streams
        for line in (stream or "").splitlines()
    )


class _PackageSmokeReason(StrEnum):
    """Typed outcome of comparing a failed lane smoke with its base run."""

    PASS = "pass"
    ENV_FAULT = "env_fault"
    UNRUNNABLE_REGRESSION = "unrunnable_regression"
    UNRECOGNIZED_UNRUNNABLE = "unrecognized_unrunnable"
    NEW_FAILURES = "new_failures"
    PREEXISTING_FAILURES = "preexisting_failures"
    SUITE_FAILURE = "suite_failure"
    BASELINE_UNAVAILABLE = "baseline_unavailable"


def _classify_package_smoke(
    lane_returncode: int,
    lane_path_guard: bool,
    baseline_returncode: int | None,
    baseline_path_guard: bool,
    has_new_failures: bool | None,
    lane_pytest_unavailable: bool = False,
    baseline_pytest_unavailable: bool = False,
) -> _PackageSmokeReason:
    """Classify package smoke with one ordered, pure decision table.

    A normal pytest failure (rc=1) is always judged by its failing node ids,
    regardless of marker-like output. A path-guard or missing-pytest startup
    fault is shared only when the base has the same recognized diagnostic.
    """
    if lane_returncode == 0:
        return _PackageSmokeReason.PASS
    if lane_returncode == 1:
        if has_new_failures is True:
            return _PackageSmokeReason.NEW_FAILURES
        if has_new_failures is False:
            return _PackageSmokeReason.PREEXISTING_FAILURES
        return _PackageSmokeReason.SUITE_FAILURE
    if lane_path_guard:
        if baseline_returncode is None:
            return _PackageSmokeReason.BASELINE_UNAVAILABLE
        if baseline_path_guard and baseline_returncode != 0:
            return _PackageSmokeReason.ENV_FAULT
        if baseline_returncode in (0, 1, 5):
            return _PackageSmokeReason.UNRUNNABLE_REGRESSION
        if baseline_returncode in (3, 4):
            return _PackageSmokeReason.UNRECOGNIZED_UNRUNNABLE
        return _PackageSmokeReason.BASELINE_UNAVAILABLE
    if lane_returncode in (3, 4):
        if baseline_returncode is None:
            return _PackageSmokeReason.BASELINE_UNAVAILABLE
        if lane_pytest_unavailable and baseline_pytest_unavailable:
            return _PackageSmokeReason.ENV_FAULT
        if baseline_returncode in (0, 1, 5):
            return _PackageSmokeReason.UNRUNNABLE_REGRESSION
        if baseline_returncode in (3, 4):
            return _PackageSmokeReason.UNRECOGNIZED_UNRUNNABLE
        return _PackageSmokeReason.BASELINE_UNAVAILABLE
    return _PackageSmokeReason.SUITE_FAILURE


class _PackageSmokeBaseline(NamedTuple):
    base_sha: str
    rootdir_relative: Path
    tests_relative: Path | None


def _package_smoke_resolve_baseline(
    worktree_path: Path,
    lane_result: subprocess.CompletedProcess[str],
    *,
    tests_dir: Path,
    base_sha: str | None,
    cap_seconds: int,
    infer_rootdir: bool,
    map_tests_dir: bool,
) -> tuple[_PackageSmokeBaseline | None, str | None]:
    """Resolve rootdir and merge base once for either baseline comparison."""
    rootdir_relative, rootdir_reason = _package_smoke_rootdir_relative(
        worktree_path,
        lane_result.stdout,
        lane_result.stderr,
        tests_dir=tests_dir if infer_rootdir else None,
    )
    if rootdir_reason:
        return None, rootdir_reason
    assert rootdir_relative is not None
    tests_relative = None
    if map_tests_dir:
        try:
            tests_relative = tests_dir.resolve().relative_to(Path(worktree_path).resolve())
        except (OSError, RuntimeError, ValueError) as exc:
            return None, f"package test path could not be mapped to the base worktree ({exc})"

    resolved_base = base_sha
    if not resolved_base:
        try:
            base_proc = subprocess.run(
                ["git", "merge-base", "HEAD", "main"],
                cwd=str(worktree_path),
                capture_output=True,
                text=True,
                timeout=cap_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return None, "git merge-base timed out"
        except OSError as exc:
            return None, f"git merge-base could not run ({exc})"
        if base_proc.returncode == 0 and base_proc.stdout.strip():
            resolved_base = base_proc.stdout.strip().splitlines()[0]
        else:
            return None, f"git merge-base failed; {_package_smoke_evidence(base_proc)}"
    return _PackageSmokeBaseline(resolved_base, rootdir_relative, tests_relative), None


def _run_package_smoke_suite(
    worktree_path: Path,
    tests_dir: Path,
    *,
    python_bin: str,
    cap_seconds: int,
) -> tuple[subprocess.CompletedProcess[str] | None, str | None]:
    """Run one package's full test directory, reporting bounded runner faults."""
    try:
        result = subprocess.run(
            [
                python_bin,
                "-m",
                "pytest",
                str(tests_dir),
                "-q",
                "-v",
                "-p",
                "no:cacheprovider",
                "-rfE",
            ],
            cwd=str(worktree_path),
            env={**os.environ, "PYTHONPATH": _package_smoke_pythonpath(worktree_path)},
            capture_output=True,
            text=True,
            timeout=cap_seconds,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return None, "timeout"
    except OSError:
        return None, "unavailable"
    return result, None


def _package_smoke_classification_note(
    reason: _PackageSmokeReason,
    name: str,
    lane_result: subprocess.CompletedProcess[str],
    baseline: subprocess.CompletedProcess[str],
    *,
    evidence: str,
    resolved_base: str,
    failed_node_ids: list[str] | None = None,
    new_failures: list[str] | None = None,
    unrunnable_reason: str | None = None,
) -> str:
    """Build user-facing evidence for a completed lane/base comparison."""
    lane_error = _package_smoke_first_error_line(lane_result)
    baseline_error = _package_smoke_first_error_line(baseline)
    unrunnable_detail = f"unrunnable_reason: {unrunnable_reason}; " if unrunnable_reason else ""
    if reason is _PackageSmokeReason.ENV_FAULT:
        return (
            f"smoke_env_fault: {unrunnable_detail}package {name!r} suite was unrunnable at both lane and base "
            f"(lane_rc={lane_result.returncode}; lane_error={lane_error!r}; "
            f"baseline_rc={baseline.returncode}; baseline_error={baseline_error!r}); {evidence}"
        )
    if reason is _PackageSmokeReason.UNRUNNABLE_REGRESSION:
        return (
            f"smoke_unrunnable_regression: {unrunnable_detail}package {name!r} suite cannot run on lane but did on base "
            f"(lane_rc={lane_result.returncode}; lane_error={lane_error!r}; "
            f"baseline_rc={baseline.returncode}; baseline_error={baseline_error!r}); {evidence}"
        )
    if reason is _PackageSmokeReason.UNRECOGNIZED_UNRUNNABLE:
        return (
            f"smoke_unrecognized_unrunnable: package {name!r} suite returned startup failures without a matching "
            f"recognized environment diagnostic (lane_rc={lane_result.returncode}; lane_error={lane_error!r}; "
            f"baseline_rc={baseline.returncode}; baseline_error={baseline_error!r}); "
            f"lane evidence:\n{evidence}\nbaseline evidence:\n{_package_smoke_evidence(baseline)}"
        )
    if reason is _PackageSmokeReason.NEW_FAILURES:
        assert new_failures
        return f"package_smoke_failed: package {name!r} new failing ids: {', '.join(new_failures)}\n{evidence}"
    if reason is _PackageSmokeReason.PREEXISTING_FAILURES:
        assert failed_node_ids is not None
        return (
            f"smoke_preexisting_failures: {len(failed_node_ids)} ids also red at "
            f"{resolved_base[:12]}: {', '.join(failed_node_ids)}\n{evidence}"
        )
    return (
        f"package_smoke_failed: package {name!r} full test suite failed at slice close "
        f"(a slice must not break its own package; green scoped-suite is not enough); {evidence}"
    )


def _package_smoke_first_error_line(proc: subprocess.CompletedProcess[str]) -> str:
    """Return a compact, useful error line from pytest output."""
    lines = [
        line.strip() for stream in (proc.stderr, proc.stdout) for line in (stream or "").splitlines() if line.strip()
    ]
    for line in lines:
        if re.search(r"error|exception|traceback|failed|usage", line, re.IGNORECASE):
            return line[:240]
    return "<no error line>"


def _package_smoke_rootdir_relative(
    worktree_path: Path,
    *streams: str | None,
    tests_dir: Path | None = None,
) -> tuple[Path | None, str | None]:
    """Resolve or infer pytest's rootdir relative to the lane worktree."""
    output = "\n".join(stream or "" for stream in streams)
    match = re.search(r"(?m)^\s*rootdir:\s*(.+?)\s*$", output)
    if not match:
        if tests_dir is None:
            return None, "baseline_unavailable: pytest rootdir was missing from lane output"
        try:
            resolved_worktree = Path(worktree_path).resolve()
            resolved_tests = Path(tests_dir).resolve()
            resolved_tests.relative_to(resolved_worktree)
        except (OSError, RuntimeError, ValueError) as exc:
            return None, f"baseline_unavailable: pytest rootdir could not be inferred ({exc})"
        config_sections = {
            "tox.ini": r"(?m)^\s*\[pytest\]\s*$",
            "setup.cfg": r"(?m)^\s*\[tool:pytest\]\s*$",
            "pyproject.toml": r"(?m)^\s*\[tool\.pytest(?:\.ini_options)?\]\s*$",
        }
        for directory in (resolved_tests, *resolved_tests.parents):
            try:
                relative = directory.relative_to(resolved_worktree)
            except ValueError:
                break
            for filename, section_pattern in config_sections.items():
                config_path = directory / filename
                try:
                    content = config_path.read_text(encoding="utf-8")
                except OSError:
                    continue
                if re.search(section_pattern, content):
                    return relative, None
            if any((directory / filename).is_file() for filename in ("pytest.ini", ".pytest.ini")):
                return relative, None
        # With no discovered config, the lane invocation's cwd is the
        # worktree root, which is pytest's common-ancestor rootdir.
        return Path("."), None

    reported_rootdir = Path(match.group(1))
    if not reported_rootdir.is_absolute():
        reported_rootdir = Path(worktree_path) / reported_rootdir
    try:
        resolved_rootdir = reported_rootdir.resolve()
        resolved_worktree = Path(worktree_path).resolve()
    except (OSError, RuntimeError) as exc:
        return None, f"baseline_unavailable: pytest rootdir could not be resolved ({exc})"
    try:
        return resolved_rootdir.relative_to(resolved_worktree), None
    except ValueError:
        return (
            None,
            f"baseline_unavailable: pytest rootdir is outside the lane worktree ({resolved_rootdir})",
        )


def _package_smoke_unrunnable_baseline(
    worktree_path: Path,
    *,
    base_sha: str,
    rootdir_relative: Path,
    tests_relative: Path,
    python_bin: str,
    cap_seconds: int,
) -> tuple[subprocess.CompletedProcess[str] | None, str | None]:
    """Run the same full package smoke at base to classify lane rc 3 or 4."""
    base_path: Path | None = None
    baseline: subprocess.CompletedProcess[str] | None = None
    failure_reason: str | None = None
    cleanup_reason: str | None = None
    try:
        base_path = Path(tempfile.mkdtemp(prefix="workbay-package-smoke-unrunnable-base-"))
        try:
            add = subprocess.run(
                ["git", "worktree", "add", "--detach", str(base_path), base_sha],
                cwd=str(worktree_path),
                capture_output=True,
                text=True,
                timeout=cap_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired:
            failure_reason = "git worktree add timed out"
        except OSError as exc:
            failure_reason = f"git worktree add could not run ({exc})"
        else:
            if add.returncode != 0:
                failure_reason = f"git worktree add failed; {_package_smoke_evidence(add)}"
            else:
                baseline_cwd = base_path / rootdir_relative
                baseline_tests = base_path / tests_relative
                if not baseline_cwd.is_dir():
                    failure_reason = (
                        "baseline_unavailable: pytest rootdir "
                        f"{rootdir_relative.as_posix() or '.'!r} is absent from base worktree"
                    )
                elif not baseline_tests.is_dir():
                    failure_reason = (
                        "baseline_unavailable: package tests directory "
                        f"{tests_relative.as_posix()!r} is absent from base worktree"
                    )
                else:
                    try:
                        baseline = subprocess.run(
                            [
                                python_bin,
                                "-m",
                                "pytest",
                                str(baseline_tests),
                                "-q",
                                "-v",
                                "-p",
                                "no:cacheprovider",
                                "-rfE",
                            ],
                            cwd=str(baseline_cwd),
                            env={**os.environ, "PYTHONPATH": _package_smoke_pythonpath(base_path)},
                            capture_output=True,
                            text=True,
                            timeout=cap_seconds,
                            check=False,
                        )
                    except subprocess.TimeoutExpired:
                        failure_reason = f"base pytest smoke exceeded the {cap_seconds}s cap"
                    except OSError as exc:
                        failure_reason = f"base pytest smoke could not run ({exc})"
    except OSError as exc:
        failure_reason = f"temporary base worktree could not be created ({exc})"
    finally:
        if base_path is not None:
            try:
                removed = subprocess.run(
                    ["git", "worktree", "remove", "--force", str(base_path)],
                    cwd=str(worktree_path),
                    capture_output=True,
                    text=True,
                    timeout=cap_seconds,
                    check=False,
                )
                if removed.returncode != 0:
                    cleanup_reason = f"git worktree remove failed; {_package_smoke_evidence(removed)}"
            except (OSError, subprocess.TimeoutExpired) as exc:
                cleanup_reason = f"git worktree remove could not complete ({exc})"
            finally:
                shutil.rmtree(base_path, ignore_errors=True)
    if cleanup_reason:
        failure_reason = f"{failure_reason}; {cleanup_reason}" if failure_reason else cleanup_reason
    return baseline, failure_reason


def _package_smoke_base_failures(
    worktree_path: Path,
    failed_node_ids: list[str],
    *,
    base_sha: str,
    rootdir_relative: Path,
    python_bin: str,
    cap_seconds: int,
) -> tuple[list[str] | None, str | None]:
    """Run only slice-failing node ids at base; return red ids or a fail-closed reason."""
    base_path: Path | None = None
    base_failures: list[str] | None = None
    failure_reason: str | None = None
    cleanup_reason: str | None = None
    try:
        base_path = Path(tempfile.mkdtemp(prefix="workbay-package-smoke-base-"))
        try:
            add = subprocess.run(
                ["git", "worktree", "add", "--detach", str(base_path), base_sha],
                cwd=str(worktree_path),
                capture_output=True,
                text=True,
                timeout=cap_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired:
            failure_reason = "git worktree add timed out"
        except OSError as exc:
            failure_reason = f"git worktree add could not run ({exc})"
        else:
            if add.returncode != 0:
                add_evidence = _package_smoke_evidence(add)
                failure_reason = f"git worktree add failed; {add_evidence}"
            else:
                baseline_cwd = base_path / rootdir_relative
                if not baseline_cwd.is_dir():
                    rootdir_label = rootdir_relative.as_posix() or "."
                    failure_reason = (
                        f"baseline_unavailable: pytest rootdir {rootdir_label!r} is absent from base worktree"
                    )
                else:
                    try:
                        baseline = subprocess.run(
                            [
                                python_bin,
                                "-m",
                                "pytest",
                                *failed_node_ids,
                                "-q",
                                "-p",
                                "no:cacheprovider",
                                "-rfE",
                            ],
                            cwd=str(baseline_cwd),
                            env={**os.environ, "PYTHONPATH": _package_smoke_pythonpath(base_path)},
                            capture_output=True,
                            text=True,
                            timeout=cap_seconds,
                            check=False,
                        )
                    except subprocess.TimeoutExpired:
                        failure_reason = f"base pytest rerun exceeded the {cap_seconds}s cap"
                    except OSError as exc:
                        failure_reason = f"base pytest rerun could not run ({exc})"
                    else:
                        if baseline.returncode == 1:
                            identified = _package_smoke_failed_node_ids(baseline.stdout, baseline.stderr)
                            if identified:
                                failed_set = set(failed_node_ids)
                                base_failures = [node_id for node_id in identified if node_id in failed_set]
                            else:
                                failure_reason = (
                                    "base pytest rerun failed without identifiable node ids; "
                                    f"{_package_smoke_evidence(baseline)}"
                                )
                        elif baseline.returncode in (3, 4) or _package_smoke_path_guard_fault(
                            baseline.stdout, baseline.stderr
                        ):
                            fault = (
                                "pytest usage error (rc=4)"
                                if baseline.returncode == 4
                                else "pytest internal error (rc=3)"
                                if baseline.returncode == 3
                                else "pytest path-guard refusal"
                            )
                            failure_reason = (
                                f"baseline_env_fault: base pytest rerun had a {fault}; "
                                f"{_package_smoke_evidence(baseline)}"
                            )
                        elif baseline.returncode == 0:
                            base_failures = []
                        else:
                            failure_reason = (
                                "baseline_unavailable: base pytest rerun returned "
                                f"rc={baseline.returncode}; {_package_smoke_evidence(baseline)}"
                            )
    except OSError as exc:
        failure_reason = f"temporary base worktree could not be created ({exc})"
    finally:
        if base_path is not None:
            try:
                removed = subprocess.run(
                    ["git", "worktree", "remove", "--force", str(base_path)],
                    cwd=str(worktree_path),
                    capture_output=True,
                    text=True,
                    timeout=cap_seconds,
                    check=False,
                )
                if removed.returncode != 0:
                    cleanup_reason = f"git worktree remove failed; {_package_smoke_evidence(removed)}"
            except (OSError, subprocess.TimeoutExpired) as exc:
                cleanup_reason = f"git worktree remove could not complete ({exc})"
            finally:
                shutil.rmtree(base_path, ignore_errors=True)
    if cleanup_reason:
        failure_reason = f"{failure_reason}; {cleanup_reason}" if failure_reason else cleanup_reason
    if failure_reason:
        return None, failure_reason
    return base_failures, None


def _close_lane_regressions(worktree_path: Path, base_sha: str, tip_sha: str) -> tuple[bool, str | None]:
    """Check reachable tests after execution, using the exact committed diff."""
    return _package_smoke(worktree_path.resolve(), None, base_sha=base_sha, tip_sha=tip_sha)


def _package_smoke(
    worktree_path: Path,
    changed_files: list[str] | None,
    *,
    cap_seconds: int = _PACKAGE_SMOKE_WALL_CLOCK_CAP_SECONDS,
    python_bin: str | None = None,
    base_sha: str | None = None,
    tip_sha: str | None = None,
) -> tuple[bool, str | None]:
    """Close-time package smoke; compare failures with the merge-base suite.

    A path-guard startup fault is non-blocking only if the same full smoke at
    base also emits the exact path-guard marker. Normal rc=1 failures always
    use the failed-node comparison, regardless of marker-like output.
    """
    if tip_sha is not None and base_sha is not None:
        from .validation_battery import committed_test_directories

        try:
            selectors = committed_test_directories(Path(worktree_path), base_sha, tip_sha)
        except (OSError, subprocess.SubprocessError):
            return False, "lane_regressions_unknown: source_diff_unavailable"
        packages = {path: Path(worktree_path) / path for path in selectors}
    else:
        packages = _touched_packages(changed_files, Path(worktree_path))
    if not packages:
        return True, None
    if python_bin is None:
        py = os.path.abspath(Path(worktree_path) / ".venv" / "bin" / "python")
    else:
        py = python_bin
    if python_bin is not None and not os.path.isabs(py) and (os.sep in py or (os.altsep and os.altsep in py)):
        py = os.path.abspath(Path(worktree_path) / py)
    # Only confirmed metadata drift licenses skipping smoke. An unavailable
    # probe leaves the existing suite behavior intact.
    try:
        drift_probe = subprocess.run(
            [py, "scripts/version_of_drift.py", "--print-drifted-names"],
            cwd=str(worktree_path),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        pass
    else:
        if drift_probe.returncode == 0:
            drifted_names = (drift_probe.stdout or "").split()
            if drifted_names:
                return True, (
                    f"smoke_env_drift: {', '.join(drifted_names)}; smoke was skipped because "
                    "the interpreter environment, not the slice, is stale; "
                    "run make sync-version-drift-venv"
                )
    # internal D4: serialize the close-time smoke behind the global suite
    # lock — the worktree's git-common-dir resolves to the shared lock, so a
    # smoke run and a concurrent lane's self-verify never spike memory together.
    # A lock timeout degrades non-blocking (the scoped self-verify already
    # stands); the bulkhead is a no-op when disabled.
    from workbay_orchestrator_mcp.orchestration.host_resources import (
        SuiteLockTimeout,
        acquire_suite_bulkhead,
    )

    try:
        suite_fd = acquire_suite_bulkhead(Path(worktree_path))
    except SuiteLockTimeout as exc:
        return True, f"smoke_skipped_suite_lock_timeout: {exc}; the scoped self-verify stands"
    notes: list[str] = []
    try:
        if tip_sha is not None and base_sha is not None:
            from .validation_battery import run_closure_regressions, run_lane_regressions

            worktree = Path(worktree_path).resolve()
            selectors = [path.relative_to(worktree).as_posix() for path in packages.values()]
            command = shlex.join([py, "-m", "pytest", "-q", "-p", "no:cacheprovider", *selectors])
            compare = (
                run_closure_regressions if os.environ.get("WORKBAY_BASE_RESULT_SIGNING_FD") else run_lane_regressions
            )
            result = compare(worktree, base_sha, tip_sha, command, timeout=cap_seconds)
            evidence = json.dumps(result["evidence"], sort_keys=True)
            return result["status"] == "pass", f"lane_regressions_{result['status']}: {result['reason']} {evidence}"
        for name, tests_dir in packages.items():
            proc, runner_fault = _run_package_smoke_suite(
                Path(worktree_path),
                tests_dir,
                python_bin=py,
                cap_seconds=cap_seconds,
            )
            if runner_fault == "timeout":
                return True, (
                    f"smoke_skipped_too_slow: package {name!r} suite exceeded the "
                    f"{cap_seconds}s close-time cap; the scoped self-verify stands"
                )
            if runner_fault == "unavailable":
                return True, f"smoke_skipped: package {name!r} suite could not run ({py} unavailable)"
            assert proc is not None
            evidence = _package_smoke_evidence(proc)
            if proc.returncode == 0:
                continue

            lane_path_guard = _package_smoke_path_guard_fault(proc.stdout, proc.stderr)
            lane_pytest_unavailable = _package_smoke_pytest_unavailable(proc.stdout, proc.stderr)
            if proc.returncode == 1 and not lane_pytest_unavailable:
                failed_node_ids = _package_smoke_failed_node_ids(proc.stdout, proc.stderr)
                if not failed_node_ids:
                    return False, (
                        f"package_smoke_failed: package {name!r} suite failed with rc=1 but pytest "
                        f"reported no failing node ids; {evidence}"
                    )
                baseline_info, baseline_reason = _package_smoke_resolve_baseline(
                    Path(worktree_path),
                    proc,
                    tests_dir=tests_dir,
                    base_sha=base_sha,
                    cap_seconds=cap_seconds,
                    infer_rootdir=False,
                    map_tests_dir=False,
                )
                if baseline_reason or baseline_info is None:
                    return False, (
                        f"package_smoke_failed: package {name!r} has failing ids but the "
                        f"baseline check could not run ({baseline_reason or 'baseline unavailable'}); {evidence}"
                    )
                base_failures, base_reason = _package_smoke_base_failures(
                    Path(worktree_path),
                    failed_node_ids,
                    base_sha=baseline_info.base_sha,
                    rootdir_relative=baseline_info.rootdir_relative,
                    python_bin=py,
                    cap_seconds=cap_seconds,
                )
                if base_reason:
                    return False, (
                        f"package_smoke_failed: package {name!r} has failing ids but the "
                        f"baseline check could not run ({base_reason}); {evidence}"
                    )
                assert base_failures is not None
                new_failures = [node_id for node_id in failed_node_ids if node_id not in base_failures]
                reason = _classify_package_smoke(
                    proc.returncode,
                    lane_path_guard,
                    1 if base_failures else 0,
                    False,
                    bool(new_failures),
                )
                note = _package_smoke_classification_note(
                    reason,
                    name,
                    proc,
                    subprocess.CompletedProcess([], 1 if base_failures else 0, stdout="", stderr=""),
                    evidence=evidence,
                    resolved_base=baseline_info.base_sha,
                    failed_node_ids=failed_node_ids,
                    new_failures=new_failures,
                )
                if reason is _PackageSmokeReason.NEW_FAILURES:
                    return False, note
                if reason is _PackageSmokeReason.PREEXISTING_FAILURES:
                    notes.append(note)
                    continue
                return False, note

            if lane_path_guard or proc.returncode in (3, 4) or lane_pytest_unavailable:
                lane_error = _package_smoke_first_error_line(proc)
                lane_unrunnable_reason = "interpreter_missing_pytest" if lane_pytest_unavailable else None
                unrunnable_detail = f"unrunnable_reason: {lane_unrunnable_reason}; " if lane_unrunnable_reason else ""
                baseline_info, baseline_reason = _package_smoke_resolve_baseline(
                    Path(worktree_path),
                    proc,
                    tests_dir=tests_dir,
                    base_sha=base_sha,
                    cap_seconds=cap_seconds,
                    infer_rootdir=True,
                    map_tests_dir=True,
                )
                if baseline_reason or baseline_info is None:
                    return False, (
                        f"smoke_baseline_unavailable: {unrunnable_detail}package {name!r} suite was unrunnable at lane "
                        f"(lane_rc={proc.returncode}; lane_error={lane_error!r}); "
                        f"{baseline_reason or 'baseline unavailable'}; {evidence}"
                    )
                assert baseline_info.tests_relative is not None
                baseline, baseline_reason = _package_smoke_unrunnable_baseline(
                    Path(worktree_path),
                    base_sha=baseline_info.base_sha,
                    rootdir_relative=baseline_info.rootdir_relative,
                    tests_relative=baseline_info.tests_relative,
                    python_bin=py,
                    cap_seconds=cap_seconds,
                )
                if baseline_reason or baseline is None:
                    return False, (
                        f"smoke_baseline_unavailable: {unrunnable_detail}package {name!r} suite was unrunnable at lane "
                        f"(lane_rc={proc.returncode}; lane_error={lane_error!r}); "
                        f"baseline_rc=unavailable; baseline_error={baseline_reason or 'no baseline result'}; "
                        f"{evidence}"
                    )
                baseline_path_guard = _package_smoke_path_guard_fault(baseline.stdout, baseline.stderr)
                baseline_pytest_unavailable = _package_smoke_pytest_unavailable(
                    baseline.stdout,
                    baseline.stderr,
                )
                reason = _classify_package_smoke(
                    3 if lane_pytest_unavailable else proc.returncode,
                    lane_path_guard,
                    3 if baseline_pytest_unavailable else baseline.returncode,
                    baseline_path_guard,
                    None,
                    lane_pytest_unavailable=lane_pytest_unavailable,
                    baseline_pytest_unavailable=baseline_pytest_unavailable,
                )
                if reason is _PackageSmokeReason.ENV_FAULT:
                    notes.append(
                        _package_smoke_classification_note(
                            reason,
                            name,
                            proc,
                            baseline,
                            evidence=evidence,
                            resolved_base=baseline_info.base_sha,
                            unrunnable_reason=lane_unrunnable_reason,
                        )
                    )
                    continue
                if reason in (
                    _PackageSmokeReason.UNRUNNABLE_REGRESSION,
                    _PackageSmokeReason.UNRECOGNIZED_UNRUNNABLE,
                ):
                    return False, _package_smoke_classification_note(
                        reason,
                        name,
                        proc,
                        baseline,
                        evidence=evidence,
                        resolved_base=baseline_info.base_sha,
                        unrunnable_reason=lane_unrunnable_reason,
                    )
                baseline_error = _package_smoke_first_error_line(baseline)
                return False, (
                    f"smoke_baseline_unavailable: package {name!r} base smoke did not complete "
                    f"(lane_rc={proc.returncode}; lane_error={lane_error!r}; "
                    f"baseline_rc={baseline.returncode}; baseline_error={baseline_error!r}); {evidence}"
                )

            return False, (
                f"package_smoke_failed: package {name!r} full test suite failed at slice close "
                f"(a slice must not break its own package; green scoped-suite is not enough); {evidence}"
            )
        return True, "\n".join(notes) if notes else None
    finally:
        if suite_fd is not None:
            os.close(suite_fd)


def _verified_lane_gate_event_id(
    *,
    task_ref: str,
    lane_id: str,
    pass_id: str,
    tip: str,
    command: str,
) -> str:
    """Stable store-level identity for replaying one pass/tip/command gate."""
    identity = json.dumps(
        [task_ref, lane_id, pass_id, tip, command],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return f"offload-gate-v1-{hashlib.sha256(identity.encode('utf-8')).hexdigest()}"


class _WriterProbeRefused(RuntimeError):
    """A native-writer Git query expired or could not run; ``reason`` is the typed refusal."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _writer_git_probe(
    worktree: Path,
    probe: str,
    *args: str,
    deadline: float,
) -> subprocess.CompletedProcess[str]:
    """Run one native-writer Git query under the shared probe deadline.

    Expiry or a git process that cannot start is a typed refusal, never a clean
    or empty answer. A non-zero exit is returned for the caller to classify.
    """
    try:
        result = _run_git_evidence_probe(worktree, *args, deadline=deadline)
    except _GitEvidenceProbeTimeout as exc:
        raise _WriterProbeRefused(f"{probe}_probe_timeout") from exc
    if result is None:
        raise _WriterProbeRefused(f"{probe}_probe_unavailable")
    return result


# Static git check-ref-format rules that need no ref lookup, so the check stays in-process.
_BRANCH_NAME_FORBIDDEN_CHARS = frozenset(" ~^:?*[\\")


def _is_well_formed_branch_name(name: str) -> bool:
    """Whether a non-empty branch read is one plain git branch name.

    Mirrors the static ``git check-ref-format --branch`` rules, with the component rules
    applied to each ``/``-separated part. A zero-exit read can still carry malformed text
    (an embedded newline, NUL, control character, space, leading ``-``, an empty or
    dot-led component, or a ``.lock`` component); recording that would store a name no branch has.
    """
    if name.startswith("-"):
        return False
    if any(ord(char) < 0x20 or ord(char) == 0x7F for char in name):
        return False
    if any(char in _BRANCH_NAME_FORBIDDEN_CHARS for char in name):
        return False
    if ".." in name or "@{" in name or name.endswith("."):
        return False
    return all(bool(part) and not part.startswith(".") and not part.endswith(".lock") for part in name.split("/"))


def persist_verified_lane_gate(
    task_ref: str,
    lane_id: str,
    session: str,
    pass_id: str,
    worktree_path: Path,
    expected_tip: str,
    test_command: str,
    verification: dict[str, Any],
    *,
    deadline: float | None = None,
) -> dict[str, Any]:
    """Persist one green self-verify result against the exact checkpoint tip.

    This writer only records a verified_tests row. Slice closure and the main
    HIGH review gate remain separate decisions. Off-box captures keep their
    established four-key gate object; adapter-stamped source lineage and clean
    remainder evidence are required alongside it before recording a positive
    result. Every Git query here shares one bounded deadline; expiry or an
    unavailable git is a typed refusal that writes nothing.
    """

    def refused(reason: str) -> dict[str, Any]:
        return {
            "ok": False,
            "persisted": False,
            "reason": reason,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "pass_id": pass_id,
            "tip": expected_tip,
            "command": test_command,
        }

    if any(not isinstance(value, str) or not value.strip() for value in (task_ref, lane_id, session, pass_id)):
        return refused("gate_identity_missing")
    if not isinstance(test_command, str) or not test_command.strip():
        return refused("test_command_missing")
    if not isinstance(verification, dict):
        return refused("verification_missing")
    if verification.get("execution_ran") is not True:
        return refused("execution_not_observed")
    if verification.get("skipped") is True:
        return refused("verification_skipped")
    if verification.get("passed") is not True:
        return refused("verification_not_green")
    if verification.get("command") != test_command:
        return refused("test_command_mismatch")
    exit_code = verification.get("exit_code")
    if isinstance(exit_code, bool) or not isinstance(exit_code, int) or exit_code != 0:
        return refused("verification_exit_not_zero")
    outcome = verification.get("self_verify_outcome")
    if outcome is not None and outcome != "passed":
        return refused("verification_outcome_not_passed")

    worktree = Path(worktree_path)
    if not isinstance(expected_tip, str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", expected_tip):
        return refused("expected_tip_invalid")
    # One shared budget for every native Git query in this writer: a caller's
    # earlier deadline wins, and no query gets a fresh budget of its own.
    probe_deadline = _bounded_git_probe_deadline(deadline)
    try:
        head = _writer_git_probe(worktree, "checkpoint_head", "rev-parse", "HEAD", deadline=probe_deadline)
        current_tip = head.stdout.strip() if head.returncode == 0 else ""
        if current_tip != expected_tip:
            return refused("worktree_tip_moved")
        status = _writer_git_probe(worktree, "checkpoint_status", "status", "--porcelain", deadline=probe_deadline)
        # A failed status is unknown, so it is refused rather than read as clean.
        if status.returncode != 0:
            return refused("checkpoint_status_unavailable")
        if status.stdout.strip():
            return refused("checkpoint_worktree_dirty")
    except _WriterProbeRefused as exc:
        return refused(exc.reason)
    product_tree = verification.get("product_tree")
    if not isinstance(product_tree, str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", product_tree):
        return refused("tested_product_identity_missing")
    try:
        tree = _writer_git_probe(
            worktree, "checkpoint_tree", "rev-parse", f"{expected_tip}^{{tree}}", deadline=probe_deadline
        )
    except _WriterProbeRefused as exc:
        return refused(exc.reason)
    committed_tree = tree.stdout.strip() if tree.returncode == 0 else ""
    if committed_tree != product_tree:
        return refused("checkpoint_product_differs_from_tested_product")

    provenance_note = "worker_self_verify"
    if verification.get("off_box_delegated") is True:
        # [GRPH-14] Keep the source receipt as a walkable lineage from the
        # producer's verified source identity to the host checkpoint product.
        # The off-box producer's capture whitelist is command/exit_code/passed/output_tail.
        # Outcome and source lineage are separate raw_payload fields by contract.
        capture = verification.get("producer_capture")
        if not isinstance(capture, dict):
            return refused("off_box_capture_missing")
        if capture.get("command") != test_command or capture.get("passed") is not True or capture.get("exit_code") != 0:
            return refused("off_box_capture_mismatch")
        remainder = verification.get("producer_remainder_evidence")
        if not isinstance(remainder, dict) or "uncommitted_remainder_present" not in remainder:
            return refused("off_box_remainder_evidence_missing")
        if remainder.get("uncommitted_remainder_read_error") is True:
            return refused("off_box_remainder_read_error")
        remainder_present = remainder.get("uncommitted_remainder_present")
        remainder_bytes = remainder.get("uncommitted_remainder_bytes")
        remainder_path = remainder.get("uncommitted_remainder_path")
        if (
            remainder_present is True
            or remainder.get("work_status") == WORK_STATUS_UNCOMMITTED_SALVAGED
            or (isinstance(remainder_bytes, int) and not isinstance(remainder_bytes, bool) and remainder_bytes > 0)
            or (isinstance(remainder_path, str) and bool(remainder_path.strip()))
        ):
            return refused("off_box_remainder_present")
        if remainder_present is not False:
            return refused("off_box_remainder_evidence_uncertain")
        remainder_read_error = remainder.get("uncommitted_remainder_read_error")
        if remainder_read_error is not None and remainder_read_error is not False:
            return refused("off_box_remainder_evidence_uncertain")
        provenance = verification.get("source_provenance")
        if not isinstance(provenance, dict):
            return refused("off_box_source_provenance_missing")
        nonce = provenance.get("dispatch_nonce")
        source_commit = provenance.get("remote_source_commit")
        source_tree = provenance.get("remote_source_tree")
        source_head = provenance.get("agent_spec_head_sha")
        base_tree = provenance.get("sandbox_base_tree")
        base_commit = provenance.get("sandbox_base_commit")
        object_id = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})\Z")
        try:
            branch_probe = _writer_git_probe(
                worktree, "off_box_branch", "rev-parse", "--abbrev-ref", "HEAD", deadline=probe_deadline
            )
        except _WriterProbeRefused as exc:
            return refused(exc.reason)
        branch = branch_probe.stdout.strip() if branch_probe.returncode == 0 else ""
        if (
            provenance.get("schema_version") != 1
            or provenance.get("history_stripped") is not True
            or provenance.get("model_process_started") is not True
            or not isinstance(nonce, str)
            or not nonce
            or not isinstance(branch, str)
            or not branch
            or provenance.get("requested_branch") != branch
            or provenance.get("requested_ref") != f"refs/heads/{branch}"
            or not isinstance(provenance.get("dispatch_ref"), str)
            or not is_transport_ref(provenance["dispatch_ref"], nonce)
            or not all(
                isinstance(value, str) and object_id.fullmatch(value)
                for value in (source_commit, source_tree, source_head, base_tree, base_commit)
            )
            or source_commit != source_head
            or source_tree != base_tree
        ):
            return refused("off_box_source_provenance_invalid")
        try:
            ancestry = _run_git_evidence_probe(
                worktree,
                "merge-base",
                "--is-ancestor",
                source_commit,
                expected_tip,
                deadline=probe_deadline,
            )
        except _GitEvidenceProbeTimeout:
            return refused("off_box_source_ancestry_probe_timeout")
        if ancestry is None:
            return refused("off_box_source_ancestry_probe_unavailable")
        if ancestry.returncode != 0:
            return refused("off_box_source_not_ancestor_of_tip")
        provenance_note = (
            f"off_box dispatch={nonce} source_commit={source_commit} source_tree={source_tree} "
            f"sandbox_base_commit={base_commit}"
        )

    event_id = _verified_lane_gate_event_id(
        task_ref=task_ref,
        lane_id=lane_id,
        pass_id=pass_id,
        tip=expected_tip,
        command=test_command,
    )
    try:
        record_probe = _writer_git_probe(
            worktree, "checkpoint_branch", "rev-parse", "--abbrev-ref", "HEAD", deadline=probe_deadline
        )
    except _WriterProbeRefused as exc:
        return refused(exc.reason)
    # A failed branch read is unknown metadata, not a detached HEAD: refuse before any write.
    if record_probe.returncode != 0:
        return refused("checkpoint_branch_unavailable")
    branch = record_probe.stdout.strip()
    # A zero exit with malformed text is unknown metadata too: refuse before the passing write.
    if branch and not _is_well_formed_branch_name(branch):
        return refused("checkpoint_branch_unavailable")
    # Detached HEAD is the one legitimate empty branch; it is recorded without a branch.
    if branch == "HEAD":
        branch = ""
    evidence_note = (
        f"Verified lane gate pass_id={pass_id}; tip={expected_tip}; command={test_command}; "
        f"provenance={provenance_note}."
    )

    try:
        from workbay_handoff_mcp.decisions import record_test_result  # noqa: PLC0415
        from workbay_handoff_mcp.shared_write_context import build_write_actor  # noqa: PLC0415

        actor = build_write_actor(
            agent="offload-engine",
            branch=branch or None,
            commit_sha=expected_tip,
            lane_id=lane_id,
        )
        # [DATA-13][GRPH-33] The same explicit pass/tip/command identity and
        # structured writer result make a replay a store-level no-op.
        recorded = record_test_result(
            session=session,
            command=test_command,
            passed=True,
            result=evidence_note,
            exit_code=0,
            actor=actor,
            task_ref=task_ref,
            event_id=event_id,
        )
    except Exception as exc:  # noqa: BLE001 - an uncertain ledger write is not green evidence
        # [RES-13] A failed or uncertain store write is contained as a negative
        # evidence result; it never degrades into a successful review input.
        return refused(f"verified_test_write_failed:{type(exc).__name__}:{exc}")

    if not isinstance(recorded, dict) or recorded.get("ok") is not True:
        data = recorded.get("data") if isinstance(recorded, dict) else None
        error = data.get("error") if isinstance(data, dict) else None
        return refused(f"verified_test_write_rejected:{error or 'record_test_result rejected'}")
    data = recorded.get("data")
    test_row = data.get("test") if isinstance(data, dict) else None
    if not isinstance(test_row, dict):
        return refused("verified_test_write_missing_row")
    if (
        test_row.get("task_ref") != task_ref
        or test_row.get("lane_id") != lane_id
        or test_row.get("session") != session
        or test_row.get("command") != test_command
        or test_row.get("commit_sha") != expected_tip
        or test_row.get("passed") not in (1, True)
    ):
        return refused("verified_test_write_identity_mismatch")
    test_id = test_row.get("id")
    if isinstance(test_id, bool) or not isinstance(test_id, int):
        return refused("verified_test_write_missing_id")
    return {
        "ok": True,
        "persisted": True,
        "test_id": test_id,
        "idempotent": bool(data.get("idempotent")) if isinstance(data, dict) else False,
        "event_id": event_id,
        "task_ref": task_ref,
        "lane_id": lane_id,
        "session": session,
        "pass_id": pass_id,
        "tip": expected_tip,
        "command": test_command,
        "provenance": provenance_note,
    }


def _record_worker_closure(
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    backend: str,
    model: str | None,
    worktree_path: Path,
    start_head: str,
    baseline_report_id: int,
    pass_id: str | None = None,
    verified_gate_command: str | None = None,
) -> "tuple[dict[str, Any] | None, str | None]":
    """Verify commit + fresh report + test evidence, then record test_result rows
    and the slice-complete decision with the backend's actor identity.

    Returns ``(closure_info, None)`` in three shapes:
    - ``recorded=True``: evidence + slice-complete decision were written.
    - ``recorded=False`` with a ``reason``: the worker did real work but did NOT
      mark it mergeable (merge_ready=false / blocked / has blockers), so the slice
      is deliberately left open for the review gate — NOT an error.
    Returns ``(None, error_reason)`` when the worker end-state contract is violated
    (no commit, no fresh report, no evidence, write failure) — no closure recorded.
    """
    if not start_head:
        return None, ("worker end-state violated: could not resolve the lane branch HEAD before the pass (fail-closed)")
    head = _git_stdout(worktree_path, "rev-parse", "HEAD")
    if not head or head == start_head:
        return None, ("worker end-state violated: no commit landed on the lane branch during this pass")
    # The landed HEAD must descend from the pre-pass HEAD; a rewound or unrelated
    # HEAD (force-reset, wrong worktree) is not evidence the worker advanced the lane.
    ancestry = subprocess.run(
        ["git", "-C", str(worktree_path), "merge-base", "--is-ancestor", start_head, head],
        capture_output=True,
        text=True,
        check=False,
    )
    if ancestry.returncode != 0:
        return None, ("worker end-state violated: lane HEAD does not descend from the pre-pass HEAD")
    report = _fresh_worker_report(task_ref, lane_id, baseline_report_id)
    if report is None:
        return None, (
            "worker end-state violated: missing/stale worker report — no report was "
            "recorded during this pass; no slice closure recorded"
        )
    try:
        test_commands = json.loads(report.get("test_commands_json") or "[]")
    except json.JSONDecodeError:
        test_commands = []
    if isinstance(test_commands, list):
        test_commands = [command for command in test_commands if isinstance(command, str) and command.strip()]
    else:
        test_commands = []
    if not test_commands:
        return None, ("worker end-state violated: worker report carries no test evidence; no slice closure recorded")

    # Merge-readiness gate: a slice-complete decision asserts the work is ready for
    # the review gate. A worker that finished but reported merge_ready=false (or a
    # blocked/failed outcome, or open blockers) must NOT auto-close the slice.
    merge_ready = bool(report.get("merge_ready"))
    report_outcome = str(report.get("outcome") or "").strip().lower()
    try:
        blockers = json.loads(report.get("blockers_json") or "[]")
    except json.JSONDecodeError:
        blockers = []
    if not merge_ready or report_outcome in {"failed", "exhausted", "stopped"} or blockers:
        return {
            "recorded": False,
            "reason": (
                f"worker report not mergeable (merge_ready={merge_ready}, "
                f"outcome={report_outcome or 'unset'}, blockers={len(blockers) if isinstance(blockers, list) else 0}); "
                "slice left open for the review gate"
            ),
            "merge_ready": merge_ready,
            "commit_sha": head,
            "worker_report_id": report.get("id"),
        }, None

    from workbay_handoff_mcp.core import close_slice as handoff_close_slice  # noqa: PLC0415
    from workbay_handoff_mcp.decisions import record_test_result  # noqa: PLC0415
    from workbay_handoff_mcp.shared_write_context import build_write_actor  # noqa: PLC0415

    author_tag = re.sub(r"[^a-z]", "", str(backend).split("-")[0].lower()) or "worker"
    branch = _git_stdout(worktree_path, "rev-parse", "--abbrev-ref", "HEAD") or None
    if branch == "HEAD":  # detached HEAD has no branch name
        branch = None
    backend_model = f"{backend}/{model or 'default'}"
    # Attribute the write to the offload backend engine (not the model identity):
    # build_write_actor would otherwise derive agent from model and drop the
    # backend marker. lane_id is carried for provenance; branch 'HEAD' -> None.
    actor = build_write_actor(
        agent=f"{author_tag}-offload-engine",
        branch=branch,
        commit_sha=head,
        lane_id=lane_id,
    )
    for command in test_commands:
        evidence = record_test_result(
            session=session,
            command=str(command),
            passed=merge_ready,
            result=f"Recorded by the offload engine ({backend_model}) from worker report #{report.get('id')} at {head}.",
            actor=actor,
            task_ref=task_ref,
            event_id=(
                _verified_lane_gate_event_id(
                    task_ref=task_ref,
                    lane_id=lane_id,
                    pass_id=pass_id,
                    tip=head,
                    command=str(command),
                )
                if pass_id is not None and str(command) == verified_gate_command
                else None
            ),
        )
        if isinstance(evidence, dict) and evidence.get("ok") is False:
            evidence_err = evidence.get("error") or (evidence.get("data") or {}).get("error")
            return None, (
                f"worker evidence write failed for '{command}': {evidence_err or 'record_test_result rejected'}"
            )

    try:
        changed_files_raw = json.loads(report.get("changed_files_json") or "[]")
    except json.JSONDecodeError:
        changed_files_raw = []
    changed_files = [str(path) for path in changed_files_raw if isinstance(path, str)] or None

    smoke_ok, smoke_note = _close_lane_regressions(Path(worktree_path), start_head, head)
    if not smoke_ok:
        return None, smoke_note

    with sqlite3.connect(_handoff_db_path()) as conn:
        revision_row = conn.execute(
            "SELECT revision FROM handoff_state WHERE task_ref = ?",
            (task_ref,),
        ).fetchone()
    expected_revision = int(revision_row[0]) if revision_row is not None else None

    # Bind the decision id to the landed commit so a second pass on the same lane
    # (new commit) writes a distinct decision instead of hitting close_slice's
    # idempotent envelope and silently reporting a false success.
    slug = re.sub(r"\W", "_", f"offload_{lane_id}_{head[:12]}")
    decision_id = f"{author_tag}_slice_complete_{task_ref}_{slug}"
    summary = str(report.get("summary") or "Offloaded slice completed by the backend worker.")
    rationale = (
        f"## Changes\n{summary}\n\n"
        f"## Verification\nWorker test commands recorded as fresh test_result rows at {head} "
        f"by {backend_model}: {', '.join(str(command) for command in test_commands)}. merge_ready={merge_ready}.\n\n"
        "## Schema / Contract Changes\nNone recorded by the offload engine; see the lane diff at the review gate.\n\n"
        "## Open Threads\nLane handoff diff awaits the orchestrator review gate (no auto-merge)."
    )
    closure = handoff_close_slice(
        session=session,
        decision=decision_id,
        rationale=rationale,
        actor=actor,
        expected_revision=expected_revision,
        task_ref=task_ref,
        changed_files=changed_files,
    )
    closure_data = closure.get("data", {}) if isinstance(closure.get("data"), dict) else {}
    if not closure.get("ok"):
        return None, (
            "worker evidence verified but the engine slice closure write failed: "
            f"{closure_data.get('error') or closure_data.get('state_error') or 'unknown close_slice failure'}"
        )
    # close_slice's idempotent envelope returns ok=true but decision_recorded=false
    # when the same decision id already exists. Report that as NOT recorded rather
    # than a false success, so a repeated pass on one commit cannot masquerade as a
    # fresh closure.
    decision_recorded = closure.get("decision_recorded")
    if decision_recorded is None:
        decision_recorded = closure_data.get("decision_recorded")
    idempotent = bool(closure.get("idempotent") or closure_data.get("idempotent"))
    if idempotent or decision_recorded is False:
        return {
            "recorded": False,
            "reason": "idempotent close_slice: a slice-complete decision already exists for this commit; no new decision written",
            "decision": decision_id,
            "commit_sha": head,
            "worker_report_id": report.get("id"),
            "merge_ready": merge_ready,
        }, None
    closure_result: dict[str, Any] = {
        "recorded": True,
        "decision": decision_id,
        "commit_sha": head,
        "worker_report_id": report.get("id"),
        "test_commands": [str(command) for command in test_commands],
        "merge_ready": merge_ready,
        "changed_files": changed_files or [],
    }
    # Propagate close_slice partial/degrade so a degraded close is not reported
    # as clean success ([RES-06], [OBS-08]). partial/side_effect_failures live on
    # the envelope data block; warnings are top-level on the envelope.
    partial = bool(closure.get("partial") or closure_data.get("partial"))
    if partial:
        closure_result["partial"] = True
        failures = closure.get("side_effect_failures") or closure_data.get("side_effect_failures")
        if failures:
            closure_result["side_effect_failures"] = failures
        close_warnings = closure.get("warnings") or closure_data.get("warnings")
        if close_warnings:
            closure_result["warnings"] = close_warnings
    # implementation note R5: surface a non-blocking package-smoke degrade (cap tripped /
    # runner unavailable) so a skipped smoke reads as a named gap, not silence.
    if smoke_note is not None:
        closure_result["smoke_note"] = smoke_note
    return closure_result, None


# ---------------------------------------------------------------------------
# Lane lifecycle (implementation note S13 / T26)
# ---------------------------------------------------------------------------
# Sync /offload creates the worktree lane but historically never transitioned
# its status; only the daemon auto-closed post-intake. Own the lifecycle here:
# handoff_ready → status "review" (closeable state for the gate); gate then
# one-call closes status "merged" via close_offload_lane_merged / next_lane_action.
# MERGECLOSE-01: a plain git merge into main/master also closes via
# close_lanes_merged_into_integration (post-merge hook → close_offload_lane_merged)
# when the lane branch is fully contained in the tip and actually diverged
# before landing; never-started cuts and unmerged branches stay open.
# task-finish remains the disk teardown path, not the row-close trigger.
# Heuristics: [OBS-08] terminal lifecycle must not be silent; [CON-04] avoid
# orphan open lanes after a completed pass.

# Page size matches the binder's historical single-page ask. Cap pages so a
# stuck has_more cannot hang the post-merge hook; past the cap the result
# reports truncation rather than looking complete.
_MERGECLOSE_LIST_PAGE_SIZE = 500
_MERGECLOSE_LIST_MAX_PAGES = 20  # 10_000 lanes per task; hang bound


def _lane_payload_dict(payload: Any) -> dict[str, Any]:
    """Normalize manage_worktree_lane / list responses to a plain dict."""
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except json.JSONDecodeError:
            return {}
    if not isinstance(payload, dict):
        return {}
    if payload.get("schema_version") == 2 and isinstance(payload.get("data"), dict):
        flat = dict(payload)
        flat.update(payload["data"])
        return flat
    return payload


def _persist_escalation_decision(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    pass_id: str,
    review_round: int,
    decision: Any,
    receipt_history: dict[str, Any],
) -> dict[str, Any]:
    """Persist a coherent row+manifest routing switch and its audit decision.

    ``manage_worktree_lane(update_routing)`` is the only permitted row writer:
    unlike upsert it cannot reset status or test_cmd.  If decision recording
    fails after the routing writes, compensate both stores.  The manifest write
    mutates only its five routing keys under the existing manifest flock, so
    work ownership, dependency, base-SHA, and bounded test metadata survive.
    """
    from workbay_handoff_mcp import record_decision  # noqa: PLC0415

    from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
        atomic_update_manifest,
    )

    manifest_path = (
        Path(orchestrator_root).expanduser().resolve() / "config" / "lane-orchestration" / f"{task_ref}.json"
    )
    routing_keys = {
        "preferred_backend": "backend",
        "preferred_model": "model",
        "preferred_reasoning_effort": "effort",
        "preferred_speed": "speed",
        "preferred_tier": "tier",
    }

    def _write_manifest_quad(quad: Any) -> dict[str, tuple[bool, Any]]:
        previous: dict[str, tuple[bool, Any]] = {}

        def _apply(manifest: dict[str, Any]) -> None:
            lanes = manifest.get("lanes")
            lane = lanes.get(lane_id) if isinstance(lanes, dict) else None
            if not isinstance(lane, dict):
                raise RuntimeError(f"lane {lane_id!r} missing from escalation manifest")
            for manifest_key, quad_key in routing_keys.items():
                previous[manifest_key] = (manifest_key in lane, lane.get(manifest_key))
                value = getattr(quad, quad_key)
                if value is None:
                    lane.pop(manifest_key, None)
                else:
                    lane[manifest_key] = value

        atomic_update_manifest(manifest_path, _apply)
        return previous

    def _restore_manifest(previous: dict[str, tuple[bool, Any]]) -> dict[str, Any]:
        def _apply(manifest: dict[str, Any]) -> None:
            lanes = manifest.get("lanes")
            lane = lanes.get(lane_id) if isinstance(lanes, dict) else None
            if not isinstance(lane, dict):
                raise RuntimeError(f"lane {lane_id!r} missing from escalation manifest")
            for key, (was_present, value) in previous.items():
                if was_present:
                    lane[key] = value
                else:
                    lane.pop(key, None)

        atomic_update_manifest(manifest_path, _apply)
        return {"ok": True}

    def _write_row_quad(quad: Any) -> dict[str, Any]:
        return _lane_payload_dict(
            manage_worktree_lane(
                operation="update_routing",
                task_ref=task_ref,
                lane_id=lane_id,
                backend=quad.backend,
                model=quad.model,
                reasoning_effort=quad.effort,
                speed=quad.speed,
                tier=quad.tier,
            )
        )

    to_quad = decision.to_quad
    update = _write_row_quad(to_quad)
    if update.get("ok") is not True:
        raise RuntimeError(f"escalation routing update failed: {update.get('error') or update!r}")
    try:
        previous_manifest = _write_manifest_quad(to_quad)
    except Exception as exc:  # noqa: BLE001 -- restore the row to manifest authority
        rollback = _write_row_quad(decision.from_quad)
        rollback_note = "rollback succeeded" if rollback.get("ok") is True else f"rollback failed: {rollback!r}"
        raise RuntimeError(f"escalation manifest update failed: {exc}; {rollback_note}") from exc

    event_id = f"offload_escalation:{task_ref}:{session}:{pass_id}:{lane_id}:{review_round}"
    rationale = {
        "lane_id": lane_id,
        **decision.as_dict(),
        "receipt_history": {
            "turns": max(0, int(receipt_history.get("turns", 0))),
            "rounds": max(0, int(receipt_history.get("rounds", 0))),
            "tokens": max(0, int(receipt_history.get("tokens", 0))),
            "tokens_complete": bool(receipt_history.get("tokens_complete", True)),
            "high_findings": max(0, int(receipt_history.get("high_findings", 0))),
            "pass_ids": sorted({str(value) for value in receipt_history.get("pass_ids", ()) if str(value).strip()}),
        },
    }
    try:
        recorded = _lane_payload_dict(
            record_decision(
                session=session,
                task_ref=task_ref,
                event_id=event_id,
                decision=event_id,
                rationale=json.dumps(rationale, sort_keys=True),
                decision_origin="system",
                total_tokens=rationale["receipt_history"]["tokens"],
            )
        )
    except Exception as exc:  # noqa: BLE001 -- compensate an unaudited row write
        recorded = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    recorded_decision = recorded.get("decision")
    receipt_matches = (
        isinstance(recorded_decision, dict)
        and recorded_decision.get("task_ref") == task_ref
        and recorded_decision.get("session") == session
        and recorded_decision.get("decision") == event_id
        and recorded_decision.get("rationale") == json.dumps(rationale, sort_keys=True)
    )
    if recorded.get("ok") is not True or not receipt_matches:
        from_quad = decision.from_quad
        try:
            manifest_rollback = _restore_manifest(previous_manifest)
        except Exception as exc:  # noqa: BLE001 -- surface failed compensation
            manifest_rollback = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
        # If the manifest could not roll back, retain the target row so the two
        # routing authorities remain coherent even though the audit write failed.
        if manifest_rollback.get("ok") is True:
            try:
                row_rollback = _write_row_quad(from_quad)
            except Exception as exc:  # noqa: BLE001 -- surface failed compensation
                row_rollback = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
            if row_rollback.get("ok") is not True:
                # The row remains on the target quad.  Restore that same target
                # as manifest authority instead of returning with split routing.
                try:
                    _write_manifest_quad(to_quad)
                    manifest_rollback = {"ok": False, "error": "reapplied target after row rollback failed"}
                except Exception as exc:  # noqa: BLE001 -- report irreducible split state
                    manifest_rollback = {
                        "ok": False,
                        "error": f"target coherence restore failed: {type(exc).__name__}: {exc}",
                    }
        else:
            row_rollback = {"ok": False, "error": "skipped to preserve row/manifest target coherence"}
        rollback_note = (
            "rollback succeeded"
            if manifest_rollback.get("ok") is True and row_rollback.get("ok") is True
            else f"rollback incomplete: manifest={manifest_rollback!r}, row={row_rollback!r}"
        )
        raise RuntimeError(
            "escalation decision record failed: "
            f"{recorded.get('error') or ('idempotent receipt mismatch' if recorded.get('ok') else recorded)!r}; "
            f"{rollback_note}"
        )
    return rationale


def _history_timestamp(value: Any) -> float | None:
    """Normalize pass/SQLite UTC timestamps for accepted-lineage ordering."""

    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


class _MatchingTerminalPasses(list[tuple[float, str, dict[str, Any]]]):
    """Terminal pass records with the completeness of their source scan."""

    complete: bool
    doubtful_pass_ids: tuple[str, ...]
    abandoned_pass_ids: tuple[str, ...]
    orchestrator_root: Path | None

    def __init__(
        self,
        records: list[tuple[float, str, dict[str, Any]]],
        *,
        complete: bool,
        doubtful_pass_ids: tuple[str, ...] = (),
        abandoned_pass_ids: tuple[str, ...] = (),
        orchestrator_root: Path | None = None,
    ) -> None:
        super().__init__(records)
        self.complete = complete
        self.doubtful_pass_ids = doubtful_pass_ids
        self.abandoned_pass_ids = abandoned_pass_ids
        # The trusted authority a fold authenticates custody receipts against.
        self.orchestrator_root = orchestrator_root


_TERMINAL_NON_DONE_PASS_STATUSES = frozenset({"abandoned", "error", "failed", "refused"})
_PASS_HISTORY_RESULT_FIELDS = frozenset(
    {"abandoned_at", "dispatch_receipt", "producer_question_count", "token_accounting", "tokens"}
)


def _approved_terminal_receipt_view(state_dir: Path, pass_id: str, job_id: Any, recorded: Any) -> dict[str, Any] | None:
    """Approved enrichment of a thin detached terminal receipt, else None (read-only).

    Only a valid applied ``terminal_history_repair`` intent bound to the exact
    original pass-state bytes qualifies; the receipt itself is never rewritten.
    Receipts that already carry history, or carry no job, need no lookup.
    """
    if (
        not isinstance(recorded, dict)
        or not isinstance(job_id, str)
        or recorded.get("job_id") != job_id
        or isinstance(recorded.get("dispatch_receipt"), dict)
    ):
        return None
    from .offload_pass_recovery import approved_terminal_result  # noqa: PLC0415

    try:
        return approved_terminal_result(Path(state_dir), pass_id=pass_id, job_id=job_id, recorded=recorded)
    except (OSError, ValueError, TypeError, KeyError):
        return None


def _settled_preflight_history(repo: Path, pass_id: str, persisted: dict[str, Any]) -> dict[str, Any] | None:
    """Reconstruct only a thin exit-7 result from committed, lock-free evidence."""
    result = persisted["result"]
    job_id = persisted.get("job_id")
    refusal = result.get("pre_dispatch_refusal")
    if (
        result.get("outcome") != "dispatch_refused"
        or not isinstance(job_id, str)
        or result.get("job_id") != job_id
        or result.get("model_dispatched", False) is not False
        or any(key in result for key in ("dispatch_receipt", "tokens", "producer_question_count"))
        or not isinstance(refusal, dict)
        or refusal.get("outcome") != result["outcome"]
        or refusal.get("phase") != "execution_preflight"
    ):
        return None
    from .offload_pass_recovery import read_dispatch_receipt
    from .review_cycle_dispatch import _native_pre_model_reason, reserved_row

    _, receipt, _ = read_dispatch_receipt(repo, job_id)
    identity = receipt["identity"]
    managed = receipt["managed_identity"]
    proof = receipt["native_pre_model_refusal"]
    reason = _native_pre_model_reason(receipt, proof)
    if (
        receipt["settlement_owner"] != "engine"
        or identity["dispatch_id"] != job_id
        or managed["task_ref"] != persisted["task_ref"]
        or managed["lane_id"] != persisted["lane_id"]
        or managed["pass_id"] != pass_id
        or proof["phase"] != "execution_preflight"
        or reason is None
        or reason != result["reason"]
        or reason != refusal["reason"]
        or hashlib.sha256(json.dumps(proof, sort_keys=True).encode()).hexdigest() != refusal["proof_sha256"]
    ):
        return None
    row = reserved_row(repo, identity)
    if (
        row["settlement_status"] != "settled"
        or row["completion"]["outcome"] != "dispatch_refused"
        or row["completion"]["refusal_reason"] != reason
    ):
        return None
    # Native validation binds the executed backend even after remote job cleanup.
    accounting = _detached_pre_model_accounting(persisted, backend_id=receipt["executed_route"]["backend"])
    return {**result, **accounting, "producer_question_count": 0} if accounting else None


def _terminal_receipt_history_view(
    state_dir: Path, pass_id: str, persisted: dict[str, Any], *, repo: Path
) -> dict[str, Any]:
    """Prefer approved repairs, then verified preflight history, without rewriting either."""
    try:
        view = _approved_terminal_receipt_view(state_dir, pass_id, persisted.get("job_id"), persisted.get("result"))
        if view is None:
            view = _settled_preflight_history(repo, pass_id, persisted)
    except Exception:
        # Any unavailable or malformed evidence leaves the original history doubtful.
        return persisted
    return persisted if view is None else {**persisted, "result": view}


def _matching_terminal_passes(
    state_dir: Path,
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    current_pass_id: str | None = None,
    orchestrator_root: Path | None = None,
) -> _MatchingTerminalPasses:
    """Read matching terminal ledgers and report unfinished same-session passes.

    If the derived lane index reports ``unknown``, scan the authoritative pass
    record files so recoverable history is not silently omitted. Unreadable or
    non-dict source files remain excluded using the same semantics as
    ``read_pass_state`` and make the returned history incomplete. Session
    identity is checked before pass status. Legacy ``session: null`` records
    remain wildcard matches. An unfinished same-session receipt remains
    doubtful here. The engine owns abandonment under the lane worker lock.
    """

    records: list[tuple[float, str, dict[str, Any]]] = []
    abandoned_pass_ids: set[str] = set()
    lane_records = lane_pass_records(state_dir, task_ref=task_ref, lane_id=lane_id)
    candidates: list[tuple[str, dict[str, Any], float]] = []
    complete = lane_records.sources_complete
    doubtful_pass_ids = set(lane_records.doubtful_pass_ids)
    if lane_records.status == "unknown":
        for path in Path(state_dir).glob("offload-pass-*.json"):
            pass_id = path.name.removeprefix("offload-pass-").removesuffix(".json")
            try:
                persisted = json.loads(path.read_text(encoding="utf-8"))
                metadata = path.stat()
            except (OSError, UnicodeError, json.JSONDecodeError):
                complete = False
                doubtful_pass_ids.add(pass_id)
                continue
            if not isinstance(persisted, dict):
                complete = False
                doubtful_pass_ids.add(pass_id)
                continue
            record_task = persisted.get("task_ref")
            record_lane = persisted.get("lane_id")
            if (
                not isinstance(record_task, str)
                or not record_task
                or not isinstance(record_lane, str)
                or not record_lane
            ):
                complete = False
                doubtful_pass_ids.add(pass_id)
                continue
            if record_task == task_ref and record_lane == lane_id:
                candidates.append((pass_id, persisted, metadata.st_mtime))
    else:
        candidates.extend((record.pass_id, record.payload, record.mtime) for record in lane_records.records)

    for pass_id, persisted, mtime in candidates:
        if pass_id == current_pass_id:
            continue
        if not isinstance(persisted, dict):
            continue
        from .nonexecution_history import authenticated_nonexecution

        marked = _has_custody_disposition_marker(persisted)
        try:
            host_repo = Path(orchestrator_root) if orchestrator_root is not None else Path(state_dir).parent
            if (
                (host_repo / ".git").exists()
                and authenticated_nonexecution(
                    host_repo, Path(state_dir), pass_id, _pass_state_path(state_dir, pass_id).read_bytes()
                )
                and persisted.get("status") != "abandoned"
                and not marked
            ):
                continue
        except (OSError, ValueError, KeyError, TypeError):
            complete = False
            doubtful_pass_ids.add(pass_id)
            if not marked:
                continue
        record_session = persisted.get("session")
        if record_session is not None and record_session != session:
            continue
        result = persisted.get("result")
        if isinstance(result, dict) and "nonexecution_evidence_error" in result:
            complete = False
            doubtful_pass_ids.add(pass_id)
            if not marked:
                continue
        status = persisted.get("status")
        if status != "done" and not marked:
            if isinstance(status, str) and status in _TERMINAL_NON_DONE_PASS_STATUSES:
                if result is None or (
                    isinstance(result, dict) and not _PASS_HISTORY_RESULT_FIELDS.intersection(result)
                ):
                    # Preserve the legacy treatment of terminal status-only records.
                    # A terminal record that has history facts below must not be
                    # silently dropped from the pass-ledger aggregations.
                    continue
            elif status == "running":
                # Read-side scans never estimate spend for an unfinished pass.
                # The engine's lock-protected finalizer owns this transition.
                complete = False
                doubtful_pass_ids.add(pass_id)
                continue
            else:
                complete = False
                doubtful_pass_ids.add(pass_id)
                continue
        if not isinstance(result, dict):
            complete = False
            doubtful_pass_ids.add(pass_id)
            continue
        completed_at = _history_timestamp(persisted.get("terminal_at"))
        if status == "done" and not marked:
            # Derive history in memory only, preserving the original bytes (DATA-14).
            persisted = _terminal_receipt_history_view(state_dir, pass_id, persisted, repo=host_repo)
        records.append((completed_at if completed_at is not None else mtime, pass_id, persisted))
        if status == "abandoned":
            abandoned_pass_ids.add(pass_id)
    records.sort(key=lambda record: (record[0], record[1]))
    return _MatchingTerminalPasses(
        records,
        complete=complete,
        doubtful_pass_ids=tuple(sorted(doubtful_pass_ids)),
        abandoned_pass_ids=tuple(sorted(abandoned_pass_ids)),
        orchestrator_root=Path(orchestrator_root) if orchestrator_root is not None else None,
    )


def _authenticated_terminal_custody_charge(
    orchestrator_root: Path | None, state_dir: Path | None, pass_id: str, persisted: dict[str, Any]
) -> dict[str, Any] | None:
    """Reopen attested custody before accepting a terminal disposition (SECD-05)."""
    if orchestrator_root is None or state_dir is None:
        return None
    marked = _has_custody_disposition_marker(persisted)
    if not marked and not persisted.get("superseded_invocations"):
        return None
    from . import custody_disposition as disposition  # noqa: PLC0415
    from .invocation_disposition import DispositionHold, regular_bytes  # noqa: PLC0415

    try:
        if marked:
            if _crashed_disposition_charge(persisted) is None:
                return None
            marker = persisted["result"]["custody_disposition"]
            applied = disposition._applied_crashed(
                orchestrator_root,
                pass_id,
                persisted,
                marker.get("record_sha256"),
                marker.get("operator_attestation_sha256"),
                state_dir=state_dir,
            )
            return marker["charge"] if applied is not None else None
        # A predecessor's custody can require the current pass to stay byte-for-byte immutable.
        raw = regular_bytes(Path(state_dir) / f"offload-pass-{pass_id}.json")
        return disposition.authenticated_current_invocation_charge(
            Path(orchestrator_root), Path(state_dir), pass_id, raw
        )
    except (DispositionHold, OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return None


def _has_retained_current_invocation_receipt(
    orchestrator_root: Path | None, state_dir: Path | None, pass_id: str, persisted: dict[str, Any]
) -> bool:
    """Check for receipt custody tied to the current on-disk pass bytes."""
    if orchestrator_root is None or state_dir is None or not persisted.get("superseded_invocations"):
        return False
    from . import custody_disposition as disposition
    from .invocation_disposition import DispositionHold, regular_bytes

    if not disposition._terminal_error_or_refusal(persisted):
        return False
    try:
        raw = regular_bytes(_pass_state_path(state_dir, pass_id))
        return disposition._has_retained_current_invocation_receipt(orchestrator_root, pass_id, persisted, raw)
    except (DispositionHold, OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return True


def _pass_admitted_token_budget(persisted: dict[str, Any]) -> int | None:
    """Return a valid positive budget retained by a pass spec or result."""

    result = persisted.get("result")
    sources = [persisted.get("lane_spec")]
    if isinstance(result, dict):
        sources.extend((result.get("lane_spec"), result.get("tokens"), result.get("dispatch_receipt")))
        sources.append(result)
    for source in sources:
        if not isinstance(source, dict):
            continue
        value = source.get("token_budget")
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            return value
    return None


def _abandoned_pass_candidates(state_dir: Path, task_ref: str, lane_id: str) -> list[tuple[str, dict[str, Any]]]:
    lane_records = lane_pass_records(state_dir, task_ref=task_ref, lane_id=lane_id)
    if lane_records.status != "unknown":
        return [(record.pass_id, record.payload) for record in lane_records.records]
    candidates: list[tuple[str, dict[str, Any]]] = []
    for path in state_dir.glob("offload-pass-*.json"):
        pass_id = path.name.removeprefix("offload-pass-").removesuffix(".json")
        persisted = read_pass_state(state_dir, pass_id)
        if isinstance(persisted, dict):
            candidates.append((pass_id, persisted))
    return candidates


def _offload_pid_namespace() -> str | None:
    if sys.platform == "darwin":
        # Darwin has a boot-wide PID table. A kernel boot-session UUID
        # distinguishes that table across boots and same-named hosts.
        try:
            reply = subprocess.run(
                ["/usr/sbin/sysctl", "-n", "kern.bootsessionuuid"],
                capture_output=True,
                text=True,
                check=True,
                timeout=1.0,
            )
            boot = uuid.UUID(reply.stdout.strip())
        except (OSError, subprocess.SubprocessError, ValueError):
            return None
        return f"darwin:{boot}" if boot.int else None
    try:
        # The numeric procfs PID view has to agree with kill(2)'s PID view.
        if os.readlink("/proc/self") != str(os.getpid()):
            return None
        if sys.platform.startswith("linux"):
            status = Path("/proc/self/status").read_bytes()
            # A procfs mount in an ancestor namespace can coincidentally show
            # the same numeric PID. NSpid includes every level from that mount.
            namespace_pids = next((line.split()[1:] for line in status.splitlines() if line.startswith(b"NSpid:")), [])
            if namespace_pids != [str(os.getpid()).encode()]:
                return None
        namespace = os.readlink("/proc/self/ns/pid")
    except OSError:
        return None
    return namespace if re.fullmatch(r"pid:\[[0-9]+\]", namespace) else None


def _offload_linux_boot_id() -> str | None:
    try:
        value = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
        boot = uuid.UUID(value)
    except (OSError, ValueError):
        return None
    return str(boot) if boot.int and str(boot) == value.lower() else None


def _offload_acceptance_identity() -> dict[str, Any]:
    """Record the process that owns a foreground or in-process submission."""
    from .wave_executor import _proc_start_identity

    pid = os.getpid()
    owner = {
        "pid": pid,
        "pid_start_time": _proc_start_identity(pid),
        "pid_namespace": _offload_pid_namespace(),
        "host": socket.gethostname(),
        "admitted_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }
    if sys.platform.startswith("linux"):
        owner["boot_id"] = _offload_linux_boot_id()
    return owner


def _exited_acceptance_owner(path: Path, record: dict[str, Any]) -> dict[str, Any] | None:
    """Prove the exit of the owner bound to this exact acceptance."""
    from .wave_executor import _proc_start_identity

    owner = _read_pass_acceptance_owner(path, record)
    if owner is None:
        return None
    host, pid, namespace = owner.get("host"), owner.get("pid"), owner.get("pid_namespace")
    if (
        host != socket.gethostname()
        or not namespace
        or namespace != _offload_pid_namespace()
        or not isinstance(pid, int)
        or isinstance(pid, bool)
        or pid <= 0
    ):
        return None
    boot_id = None
    if sys.platform.startswith("linux"):
        boot_id = _offload_linux_boot_id()
        if boot_id is None or owner.get("boot_id") != boot_id:
            return None
    recorded_start = owner.get("pid_start_time")
    observed_start = None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        reason = "pid_dead"
    except (OSError, OverflowError):
        return None
    else:
        if not isinstance(recorded_start, str) or not recorded_start.isdecimal():
            return None
        observed_start = _proc_start_identity(pid)
        if not observed_start or not observed_start.isdecimal() or observed_start == recorded_start:
            return None
        reason = "pid_start_time_mismatch"
    return {
        "prior_status": record["status"],
        "invocation_lease": "free",
        "record_sha256": _pass_acceptance_digest(record),
        "invocation_token": record.get("invocation_token"),
        "process_evidence": reason,
        "host": host,
        "pid": pid,
        "pid_namespace": namespace,
        "pid_start_time": recorded_start,
        "observed_pid_start_time": observed_start,
        "admitted_at": owner.get("admitted_at"),
        **({"boot_id": boot_id} if boot_id is not None else {}),
    }


def _unstarted_acceptance(record: dict[str, Any]) -> bool:
    # These are the thin producer rows before the engine publishes execution
    # inputs. A queue claim, progress write or unknown field leaves history doubtful.
    return (
        record.get("status") in _PROCESS_OWNED_ACCEPTANCE_STATUSES
        and record.get("wave_submission", True) is True
        and record.get("completion_config") is None
        and record.keys()
        <= {
            "status",
            "task_ref",
            "lane_id",
            "started_at",
            "session",
            "lane_cycle_binding",
            "wave_submission",
            "invocation_token",
            "superseded_invocations",
            "completion_config",
        }
    )


def _finalize_abandoned_acceptance(state_dir: Path, pass_id: str, candidate: dict[str, Any]) -> bool:
    from .wave_dispatch import pass_invocation_lease

    if not _unstarted_acceptance(candidate):
        return False
    try:
        with pass_invocation_lease(state_dir, pass_id, timeout=0.0) as lease:
            if lease.borrowed or read_pass_state(state_dir, pass_id) != candidate:
                return False
            path = _pass_state_path(state_dir, pass_id)
            receipt = _read_pass_acceptance_receipt(path, candidate)
            if receipt is None or os.path.lexists(state_dir / f"review-receipt-{pass_id}.json"):
                return False
            predecessors = receipt.get("predecessors", [])
            if not isinstance(predecessors, list) or not _acceptance_lineage_matches(candidate, predecessors):
                return False
            evidence = _exited_acceptance_owner(path, candidate)
            if evidence is None:
                return False
            terminal_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            result = {
                "ok": False,
                "outcome": "abandoned",
                "pass_id": pass_id,
                "task_ref": candidate["task_ref"],
                "lane_id": candidate["lane_id"],
                "abandoned_at": terminal_at,
                "abandonment_evidence": evidence,
                "model_dispatched": False,
                "commit_landed": False,
                "failed_stage": None,
                "findings": [],
                "producer_question_count": 0,
                "tokens": {"cumulative_total": 0},
                "dispatch_receipt": {"turns": 0, "rounds": 0, "tokens_complete": True},
            }
            return write_pass_state(
                state_dir,
                pass_id,
                {**candidate, "status": "abandoned", "terminal_at": terminal_at, "result": result},
                expected_record=candidate,
                abandonment_attempts=[*predecessors, evidence],
            )
    except (OSError, LifecycleLeaseTimeout, LifecycleOwnershipError, LanePassPublicationRefused, PassStateUnreadable):
        return False


def _validated_abandoned_pass_current(
    state_dir: Path,
    pass_id: str,
    candidate: dict[str, Any],
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    expected_dispatch_id: Any,
) -> dict[str, Any] | None:
    if (
        candidate.get("status") != "running"
        or candidate.get("task_ref") != task_ref
        or candidate.get("lane_id") != lane_id
        or (candidate.get("session") is not None and candidate.get("session") != session)
    ):
        return None
    current = read_pass_state(state_dir, pass_id)
    if (
        not isinstance(current, dict)
        or current.get("status") != "running"
        or current.get("dispatch_id") != expected_dispatch_id
        or current.get("task_ref") != task_ref
        or current.get("lane_id") != lane_id
        or (current.get("session") is not None and current.get("session") != session)
    ):
        return None
    return current


def _abandoned_pass_token_accounting(
    current: dict[str, Any], progress: dict[str, Any], prior_tokens: dict[str, Any]
) -> tuple[str, int | None, int | None, bool, bool]:
    lane_spec = current.get("lane_spec") if isinstance(current.get("lane_spec"), dict) else {}
    resolved_backend = current.get("backend") or lane_spec.get("backend")
    telemetry_supported = progress.get("token_telemetry_supported")
    if not isinstance(telemetry_supported, bool):
        from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
            backend_supports_token_telemetry,
        )

        telemetry_supported = backend_supports_token_telemetry(
            str(resolved_backend) if isinstance(resolved_backend, str) else None
        )

    observed_value = progress.get("observed_tokens")
    tokens_observed = progress.get("tokens_observed") is True
    if observed_value is None and telemetry_supported:
        observed_value = prior_tokens.get("cumulative_total")
        tokens_observed = observed_value is not None
    observed_tokens = (
        observed_value
        if isinstance(observed_value, int) and not isinstance(observed_value, bool) and observed_value >= 0
        else None
    )
    call_boundary_final = "model_call_in_flight" in progress and progress.get("model_call_in_flight") is None
    token_budget = _pass_admitted_token_budget(current)

    if (
        telemetry_supported
        and call_boundary_final
        and observed_tokens is not None
        and (tokens_observed or observed_tokens > 0)
    ):
        return "observed", observed_tokens, token_budget, telemetry_supported, True
    if telemetry_supported and token_budget is not None:
        # Registry cycle bounds constrain turn count/time, not spend within the
        # in-flight call, so a ceiling cannot certify complete accounting here.
        return "ceiling", None, token_budget, telemetry_supported, call_boundary_final
    return "unknown", None, token_budget, telemetry_supported, False


def _build_abandoned_pass_result(current: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    progress_value = current.get("progress")
    progress = dict(progress_value) if isinstance(progress_value, dict) else {}
    prior_result_value = current.get("result")
    prior_result = dict(prior_result_value) if isinstance(prior_result_value, dict) else {}
    prior_tokens_value = prior_result.get("tokens")
    prior_tokens = dict(prior_tokens_value) if isinstance(prior_tokens_value, dict) else {}
    token_accounting, observed_tokens, token_budget, telemetry_supported, tokens_complete = (
        _abandoned_pass_token_accounting(current, progress, prior_tokens)
    )
    result_tokens = dict(prior_tokens)
    result_tokens.update(
        token_budget=token_budget,
        token_telemetry=telemetry_supported,
        cumulative_total=observed_tokens if token_accounting == "observed" else None,
    )
    receipt_value = prior_result.get("dispatch_receipt")
    dispatch_receipt = dict(receipt_value) if isinstance(receipt_value, dict) else {}
    if token_accounting == "observed":
        dispatch_receipt["observed_tokens"] = observed_tokens
    else:
        dispatch_receipt.pop("observed_tokens", None)
    dispatch_receipt.setdefault("turns", 0)
    dispatch_receipt.setdefault("rounds", 0)
    dispatch_receipt["tokens_complete"] = tokens_complete

    question_value = progress.get("producer_question_count")
    if question_value is None:
        question_value = prior_result.get("producer_question_count")
    question_count = (
        question_value
        if isinstance(question_value, int) and not isinstance(question_value, bool) and question_value >= 0
        else None
    )
    abandoned_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    result = {
        **prior_result,
        "outcome": "abandoned",
        "progress": progress,
        "producer_question_count": question_count,
        "tokens": result_tokens,
        "dispatch_receipt": dispatch_receipt,
        "token_accounting": token_accounting,
        "abandoned_at": abandoned_at,
    }
    if question_count is None:
        result.setdefault("question_count_escalation_emitted", False)
    return abandoned_at, result


def _publish_abandoned_pass_if_unchanged(
    state_dir: Path,
    pass_id: str,
    current: dict[str, Any],
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    abandoned_at: str,
    result: dict[str, Any],
) -> bool:
    latest = read_pass_state(state_dir, pass_id)
    if (
        not isinstance(latest, dict)
        or latest.get("status") != "running"
        or latest.get("dispatch_id") != current.get("dispatch_id")
        or latest.get("task_ref") != task_ref
        or latest.get("lane_id") != lane_id
        or (latest.get("session") is not None and latest.get("session") != session)
    ):
        return False
    # CON-11: the running record observed here is the CAS precondition under
    # the per-pass lock, so an overlapping CustodyDisposition (or any other
    # publication) is never overwritten by this stale read.
    return write_pass_state(
        state_dir,
        pass_id,
        {**latest, "status": "abandoned", "terminal_at": abandoned_at, "result": result},
        expected_record=latest,
    )


def _finalize_abandoned_passes(
    state_dir: Path,
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    current_pass_id: str,
    orchestrator_root: Path,
) -> tuple[str, ...]:
    """Finalize orphaned same-session passes while the lane worker lock is held."""
    state_dir = Path(state_dir)
    if _worker_driver_lock_is_live(Path(orchestrator_root), lane_id, excluding_pid=os.getpid(), state_dir=state_dir):
        return ()
    finalized: list[str] = []
    for pass_id, candidate in _abandoned_pass_candidates(state_dir, task_ref, lane_id):
        if pass_id == current_pass_id:
            continue
        if candidate.get("status") in _PROCESS_OWNED_ACCEPTANCE_STATUSES:
            if (
                candidate.get("task_ref") == task_ref
                and candidate.get("lane_id") == lane_id
                and candidate.get("session") in (None, session)
                and _finalize_abandoned_acceptance(state_dir, pass_id, candidate)
            ):
                finalized.append(pass_id)
            continue
        expected_dispatch_id = candidate.get("dispatch_id")
        current = _validated_abandoned_pass_current(
            state_dir,
            pass_id,
            candidate,
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            expected_dispatch_id=expected_dispatch_id,
        )
        if current is None:
            continue
        abandoned_at, result = _build_abandoned_pass_result(current)
        if _publish_abandoned_pass_if_unchanged(
            state_dir,
            pass_id,
            current,
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            abandoned_at=abandoned_at,
            result=result,
        ):
            finalized.append(pass_id)
    return tuple(sorted(finalized))


def _latest_accepted_output_boundary(records: list[tuple[float, str, dict[str, Any]]]) -> float | None:
    """Return the latest accepted-output completion, which closes a cost lineage."""

    accepted = [
        completed_at
        for completed_at, _pass_id, persisted in records
        if isinstance(persisted.get("result"), dict)
        and persisted["result"].get("outcome") == "handoff_ready"
        and not _has_custody_disposition_marker(persisted)
    ]
    return max(accepted, default=None)


def _abandoned_pass_tokens_incomplete(persisted: dict[str, Any]) -> bool:
    result = persisted.get("result")
    if not isinstance(result, dict):
        return False
    if result.get("token_accounting") == "unknown":
        return True
    receipt = result.get("dispatch_receipt")
    if isinstance(receipt, dict) and receipt.get("tokens_complete") is False:
        return True
    return result.get("token_accounting") == "ceiling" and _pass_admitted_token_budget(persisted) is None


def _terminal_pass_receipt_tokens_incomplete(persisted: dict[str, Any]) -> bool:
    """Detect explicit incomplete accounting and a call left inside its boundary."""
    progress = persisted.get("progress")
    if isinstance(progress, dict) and progress.get("model_call_in_flight") is not None:
        return True
    result = persisted.get("result")
    if not isinstance(result, dict):
        return False
    if result.get("token_accounting") == "unknown":
        # Explicitly unknown paid usage (e.g. recovered native terminal evidence)
        # keeps its hold; it is never read as zero (SECD-05).
        return True
    for accounting in (result.get("tokens"), result.get("dispatch_receipt")):
        if isinstance(accounting, dict) and accounting.get("tokens_complete") is False:
            return True
    return False


def _nonnegative_int(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError):
        return 0


class _EscalationReceiptRow(NamedTuple):
    created_at: float | None
    rationale: dict[str, Any]
    receipt: dict[str, Any]
    pass_ids: list[str]
    total_tokens: Any


def _escalation_receipt_rows(
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    accepted_boundary: float | None,
    closed_pass_ids: set[str],
) -> list[_EscalationReceiptRow]:
    """Read one lane's open-lineage escalation receipts in decision order.

    Database errors propagate so each caller decides how history degrades.
    """
    prefix = "offload_escalation:"
    with contextlib.closing(connect_handoff_db(_handoff_db_path(), read_only=True)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT rationale, total_tokens, created_at
            FROM decisions
            WHERE task_ref = ? AND session = ?
              AND substr(decision, 1, ?) = ?
            ORDER BY id ASC
            """,
            (task_ref, session, len(prefix), prefix),
        ).fetchall()
    selected: list[_EscalationReceiptRow] = []
    for row in rows:
        decision_timestamp = _history_timestamp(row["created_at"])
        try:
            rationale = json.loads(str(row["rationale"] or ""))
        except (json.JSONDecodeError, TypeError, ValueError):
            continue
        if not isinstance(rationale, dict) or str(rationale.get("lane_id") or "") != lane_id:
            continue
        # Daemon row-update audit events use the same decision-id family but
        # are not explicit escalation passes and carry no spend history.
        if rationale.get("trigger") == "row_update":
            continue
        receipt = rationale.get("receipt_history")
        if not isinstance(receipt, dict):
            continue
        pass_ids = sorted({str(value) for value in receipt.get("pass_ids", ()) if str(value).strip()})
        if accepted_boundary is not None:
            # SQLite timestamps have one-second precision while terminal
            # ledgers retain microseconds.  Whole seconds strictly before the
            # boundary are closed; an equal second is resolved by pass ids so
            # a redispatch immediately after acceptance is not discarded.
            if decision_timestamp is None or int(decision_timestamp) < int(accepted_boundary):
                continue
            if pass_ids:
                if all(pass_id in closed_pass_ids for pass_id in pass_ids):
                    continue
        selected.append(_EscalationReceiptRow(decision_timestamp, rationale, receipt, pass_ids, row["total_tokens"]))
    return selected


def _persisted_escalation_receipt_history(
    state_dir: Path,
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    current_pass_id: str | None = None,
    orchestrator_root: Path | None = None,
) -> dict[str, Any]:
    """Load receipt facts carried across explicit escalation redispatches."""
    history: dict[str, Any] = {
        "turns": 0,
        "rounds": 0,
        "tokens": 0,
        "tokens_complete": True,
        "high_findings": 0,
        "escalated_from": None,
        "pass_ids": [],
        "routing_history": [],
        "tier": None,
        "history_complete": True,
        "doubtful_pass_ids": [],
        "abandoned_pass_ids": [],
    }
    terminal_records = _matching_terminal_passes(
        state_dir,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        current_pass_id=current_pass_id,
        orchestrator_root=orchestrator_root,
    )
    history["history_complete"] = terminal_records.complete
    history["doubtful_pass_ids"] = list(terminal_records.doubtful_pass_ids)
    history["abandoned_pass_ids"] = list(terminal_records.abandoned_pass_ids)
    accepted_boundary = _latest_accepted_output_boundary(terminal_records)
    active_terminal_records = [
        (completed_at, pass_id, persisted)
        for completed_at, pass_id, persisted in terminal_records
        if accepted_boundary is None or completed_at > accepted_boundary
    ]
    incomplete_terminal_tokens = any(
        _terminal_pass_receipt_tokens_incomplete(persisted)
        or (persisted.get("status") == "abandoned" and _abandoned_pass_tokens_incomplete(persisted))
        for _completed_at, _pass_id, persisted in active_terminal_records
    )
    if not terminal_records.complete:
        history["tokens_complete"] = False
    if incomplete_terminal_tokens:
        history["tokens_complete"] = False
    closed_pass_ids = {
        pass_id
        for completed_at, pass_id, _persisted in terminal_records
        if accepted_boundary is not None and completed_at <= accepted_boundary
    }

    try:
        rows = _escalation_receipt_rows(
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            accepted_boundary=accepted_boundary,
            closed_pass_ids=closed_pass_ids,
        )
    except (OSError, RuntimeError, sqlite3.Error) as exc:
        logger.warning("escalation receipt history unavailable for %s/%s: %s", task_ref, lane_id, exc)
        history["history_complete"] = False
        history["tokens_complete"] = False
        return history

    legacy_history = dict(history)
    cumulative_history: dict[str, Any] | None = None
    for _decision_timestamp, rationale, receipt, pass_ids, total_tokens in rows:
        from_quad = rationale.get("from_quad")
        if history["escalated_from"] is None and isinstance(from_quad, dict):
            history["escalated_from"] = dict(from_quad)
        stored_tokens = receipt.get("tokens")
        if stored_tokens is None:
            stored_tokens = total_tokens
        if pass_ids:
            # New receipts are cumulative and name the passes they cover.  The
            # latest one supersedes earlier overlapping escalation decisions,
            # avoiding double-counting the same producer pass.
            cumulative_history = {
                "turns": _nonnegative_int(receipt.get("turns")),
                "rounds": _nonnegative_int(receipt.get("rounds")),
                "tokens": _nonnegative_int(stored_tokens),
                "tokens_complete": bool(receipt.get("tokens_complete", True)),
                "high_findings": _nonnegative_int(receipt.get("high_findings")),
                "escalated_from": history["escalated_from"],
                "pass_ids": pass_ids,
                "routing_history": [
                    dict(segment) for segment in receipt.get("routing_history", ()) if isinstance(segment, dict)
                ],
                "tier": receipt.get("tier") if isinstance(receipt.get("tier"), str) else None,
            }
        elif cumulative_history is None:
            legacy_history["turns"] += _nonnegative_int(receipt.get("turns"))
            legacy_history["rounds"] += _nonnegative_int(receipt.get("rounds"))
            legacy_history["tokens"] += _nonnegative_int(stored_tokens)
            legacy_history["tokens_complete"] = bool(legacy_history["tokens_complete"]) and bool(
                receipt.get("tokens_complete", True)
            )
            legacy_history["high_findings"] += _nonnegative_int(receipt.get("high_findings"))
            legacy_history["escalated_from"] = history["escalated_from"]
            legacy_history["routing_history"].extend(
                dict(segment) for segment in receipt.get("routing_history", ()) if isinstance(segment, dict)
            )
            if isinstance(receipt.get("tier"), str):
                legacy_history["tier"] = receipt["tier"]
    if cumulative_history is not None:
        cumulative_history["history_complete"] = terminal_records.complete
        cumulative_history["doubtful_pass_ids"] = list(terminal_records.doubtful_pass_ids)
        cumulative_history["abandoned_pass_ids"] = list(terminal_records.abandoned_pass_ids)
        if not terminal_records.complete or incomplete_terminal_tokens:
            cumulative_history["tokens_complete"] = False
        # A legacy escalation copied the producer's inflated cumulative counts.
        # Its pass ids identify coverage, not an independent count observation.
        # Rebuild effective counts and routes from those ledgers; keep the RAW
        # decision rows untouched for _legacy_escalation_seed's historical math.
        covered = set(cumulative_history["pass_ids"])
        active_ids = {pass_id for _completed_at, pass_id, _persisted in active_terminal_records}
        recovered = _fold_terminal_receipt_records(
            terminal_records,
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            excluded_pass_ids=active_ids - covered,
            escalation_rows=rows,
            state_dir=state_dir,
        )
        missing = covered - active_ids
        counts_complete = recovered["history_counts_complete"] and not missing
        for key in ("turns", "rounds", "high_findings"):
            cumulative_history[key] = recovered[key]
        if not missing and recovered["tokens_complete"]:
            cumulative_history["tokens"] = recovered["tokens"]
        if counts_complete or not cumulative_history["routing_history"]:
            cumulative_history["routing_history"] = recovered["routing_history"]
        cumulative_history["history_counts_complete"] = counts_complete
        cumulative_history["history_complete"] = bool(recovered["history_complete"]) and not missing
        cumulative_history["tokens_complete"] = (
            bool(cumulative_history["tokens_complete"]) and bool(recovered["tokens_complete"]) and not missing
        )
        cumulative_history["doubtful_pass_ids"] = sorted(set(recovered["doubtful_pass_ids"]) | missing)
        return cumulative_history
    history.update(legacy_history)
    if rows:
        # Unnamed decisions cannot prove which cumulative ledgers they cover.
        history["history_complete"] = False
        history["tokens_complete"] = False
    return history


_RECEIPT_COUNT_KEYS = ("turns", "rounds", "high_finding_count")
# Seed counts, the pass ids the seed names, and its route lists.
_LegacySeed = tuple[dict[str, int], set[str], list[list[Any]]]


def _receipt_count_known(value: Any) -> bool:
    try:
        return (
            value is not None
            and not isinstance(value, bool)
            and int(value) >= 0
            and (not isinstance(value, float) or value.is_integer())
        )
    except (TypeError, ValueError, OverflowError):
        return False


def _route_turn_count(routes: list[dict[str, Any]]) -> int | None:
    values = [segment.get("turns") for segment in routes]
    if all(isinstance(value, int) and not isinstance(value, bool) and value > 0 for value in values):
        return sum(values)
    return None


def _pass_history_facts(local: Any) -> tuple[dict[str, int], list[dict[str, Any]], bool] | None:
    """Parse pass-local counters and check them against independent routes."""
    routes = local.get("routing_history") if isinstance(local, dict) else None
    if not isinstance(routes, list) or not all(isinstance(item, dict) for item in routes):
        return None
    counts = dict.fromkeys(_RECEIPT_COUNT_KEYS, 0)
    complete = local.get("counts_complete", True) is True
    for key in counts:
        value = local.get(key)
        if _receipt_count_known(value):
            counts[key] = int(value)
        else:
            complete = False
    route_turns = _route_turn_count(routes)
    if routes and counts["turns"] != route_turns:
        complete = False
        if route_turns is not None:
            counts["turns"] = route_turns
    return counts, routes, complete


def _receipt_counts(receipt: dict[str, Any]) -> tuple[dict[str, int], bool]:
    """Parse receipt counts in the legacy reader's order; report full success.

    The legacy reader added turns, rounds and high findings in that order and
    stopped at the first unparsable value, so later snapshots hold those
    partial counts.
    """
    counts = dict.fromkeys(_RECEIPT_COUNT_KEYS, 0)
    complete = True
    for key in _RECEIPT_COUNT_KEYS:
        try:
            value = receipt.get(key)
            raw_count = int(value or 0)
            counts[key] = max(0, raw_count)
            if not _receipt_count_known(value):
                complete = False
        except (TypeError, ValueError, OverflowError):
            return counts, False
    return counts, complete


def _legacy_escalation_seed(
    rows: list[_EscalationReceiptRow], *, pass_id: str, started_at: float | None
) -> _LegacySeed | None:
    """Rebuild the escalation seed a legacy producer pass read when it started.

    Mirrors ``_persisted_escalation_receipt_history``: the latest receipt naming
    its passes supersedes earlier ones; otherwise unnamed receipts sum.  A
    receipt naming this pass was written by it or later.  SQLite keeps whole
    seconds, so a receipt in the pass's start second is ordered by its pass
    ids.  Returns None when no order can be established.
    """
    named: _LegacySeed | None = None
    summed = dict.fromkeys(_RECEIPT_COUNT_KEYS, 0)
    summed_routes: list[list[Any]] = []
    for row in rows:
        if pass_id in row.pass_ids:
            continue
        if row.created_at is None or started_at is None:
            return None
        if int(row.created_at) > int(started_at):
            continue
        if int(row.created_at) == int(started_at) and not row.pass_ids:
            return None
        counts = {
            "turns": _nonnegative_int(row.receipt.get("turns")),
            "rounds": _nonnegative_int(row.receipt.get("rounds")),
            "high_finding_count": _nonnegative_int(row.receipt.get("high_findings")),
        }
        routes = row.receipt.get("routing_history")
        routes = routes if isinstance(routes, list) else []
        if row.pass_ids:
            named = (counts, set(row.pass_ids), [routes])
        elif named is None:
            for key in _RECEIPT_COUNT_KEYS:
                summed[key] += counts[key]
            summed_routes.append(routes)
    return named if named is not None else (summed, set(), summed_routes)


def _routes_after_inherited_prefix(routes: list[Any], inherited: list[list[Any]]) -> list[dict[str, Any]] | None:
    """Return the routes a receipt appended after its inherited segments.

    The inherited dict items must open ``routes`` element by element.  Compare
    by index and copy only the tail: one legacy snapshot can repeat millions
    of inherited segments (RES-05).
    """
    position = 0
    for segment in inherited:
        for item in segment:
            if not isinstance(item, dict):
                continue
            if position >= len(routes) or routes[position] != item:
                return None
            position += 1
    return [dict(item) for item in routes[position:] if isinstance(item, dict)]


def _legacy_pass_local_facts(
    receipt: dict[str, Any],
    stored_counts: dict[str, int],
    *,
    pass_id: str,
    persisted: dict[str, Any],
    escalation_rows: list[_EscalationReceiptRow] | None,
    earlier_receipts: list[tuple[str, dict[str, int], list[Any]]],
) -> tuple[dict[str, int], list[dict[str, Any]], bool] | None:
    """Recover one legacy snapshot's own facts against its producer's baseline.

    The legacy producer stored seed + RAW earlier receipts + own, including
    every earlier lineage receipt its seed did not name.  Those receipts were
    cumulative already, so subtracting anything else (such as the corrected
    fold) keeps their duplication.  Returns None when the snapshot does not fit
    that baseline.
    """
    if escalation_rows is None:
        return None
    seed = _legacy_escalation_seed(
        escalation_rows, pass_id=pass_id, started_at=_history_timestamp(persisted.get("started_at"))
    )
    if seed is None:
        return None
    seed_counts, covered, seed_routes = seed
    included = [(counts, routes) for pass_id, counts, routes in earlier_receipts if pass_id not in covered]
    routes = receipt.get("routing_history")
    if not isinstance(routes, list) or not all(isinstance(route, dict) for route in routes):
        return None
    inherited = [*seed_routes, *(earlier_routes for _counts, earlier_routes in included)]
    own_routes = _routes_after_inherited_prefix(routes, inherited)
    if own_routes is None:
        # Only a pass whose process never ran published no inherited routes.
        if routes or receipt.get("routing_effective") is not None:
            return None
        own_routes = []
    _counts, complete = _receipt_counts(receipt)
    recorded_route_turns = _route_turn_count(routes)
    if routes and (recorded_route_turns is None or recorded_route_turns > stored_counts["turns"]):
        complete = False
    progress = persisted.get("progress")
    result = persisted["result"]
    raw_tokens = result.get("tokens")
    tokens = raw_tokens if isinstance(raw_tokens, dict) else {}
    execution_uncertain = (
        (isinstance(progress, dict) and progress.get("model_call_in_flight") is not None)
        or _nonnegative_int(tokens.get("cumulative_total")) > 0
        or result.get("model_dispatched") is True
    )
    no_process = (
        not execution_uncertain
        and not routes
        and receipt.get("routing_effective") is None
        and receipt.get("served_model") is None
        and receipt.get("observed_backend") is None
        and receipt.get("observed_tokens") == 0
    )
    defaults = not any(stored_counts.values())
    own_counts = dict.fromkeys(_RECEIPT_COUNT_KEYS, 0)
    for key in _RECEIPT_COUNT_KEYS:
        valid = _receipt_count_known(receipt.get(key))
        if valid and not defaults:
            own_counts[key] = stored_counts[key] - seed_counts[key] - sum(counts[key] for counts, _routes in included)
            if own_counts[key] < 0:
                return None
    if defaults and not no_process:
        # Old outer-error payloads left zero defaults after real execution.
        # Routes can independently establish turns, but not review/findings.
        complete = False
    route_turns = _route_turn_count(own_routes)
    if own_routes and route_turns is not None and (not complete or own_counts["turns"] != route_turns):
        complete = False
        own_counts["turns"] = route_turns
    return own_counts, own_routes, complete


def _backfilled_detached_submit(persisted: dict[str, Any]) -> bool:
    result = persisted.get("result")
    return (
        isinstance(result, dict)
        and result.get("outcome") == OffloadOutcome.REMOTE_JOB_PENDING.value
        and result.get("token_accounting") == "observed"
        and not _has_custody_disposition_marker(persisted)
    )


def _legacy_seed_rows(
    records: list[tuple[float, str, dict[str, Any]]],
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    accepted_boundary: float | None,
) -> list[_EscalationReceiptRow] | None:
    try:
        return _escalation_receipt_rows(
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            accepted_boundary=accepted_boundary,
            closed_pass_ids={
                pass_id
                for completed_at, pass_id, _ in records
                if accepted_boundary is not None and completed_at <= accepted_boundary
            },
        )
    except (OSError, RuntimeError, sqlite3.Error) as exc:
        logger.warning("legacy receipt seeds unavailable for %s/%s: %s", task_ref, lane_id, exc)
        return None


def _is_raw_legacy_baseline_receipt(result: dict[str, Any]) -> bool:
    return isinstance(result.get("dispatch_receipt"), dict) and isinstance(result.get("tokens"), dict)


def _legacy_terminal_receipt_incomplete(repo: Path, state_dir: Path, pass_id: str, persisted: dict[str, Any]) -> bool:
    """Assess attribution for one receipt against the same raw history as dispatch."""
    task_ref, lane_id = persisted["task_ref"], persisted["lane_id"]
    session = persisted.get("session") or f"{task_ref}-{lane_id}"
    completed_at = _history_timestamp(persisted.get("terminal_at"))
    if completed_at is None:
        try:
            completed_at = _pass_state_path(state_dir, pass_id).stat().st_mtime
        except OSError:
            return True
    records = _matching_terminal_passes(
        state_dir, task_ref=task_ref, lane_id=lane_id, session=session, current_pass_id=pass_id, orchestrator_root=repo
    )
    earlier = [record for record in records if record[:2] < (completed_at, pass_id)]
    accepted_boundary = _latest_accepted_output_boundary(earlier)
    escalation_rows = _legacy_seed_rows(
        earlier,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        accepted_boundary=accepted_boundary,
    )
    earlier_receipts = []
    for finished_at, previous_id, previous in earlier:
        if (accepted_boundary is not None and finished_at <= accepted_boundary) or _backfilled_detached_submit(
            previous
        ):
            continue
        result = previous["result"]
        if _is_raw_legacy_baseline_receipt(result):
            receipt = result["dispatch_receipt"]
            counts, _ = _receipt_counts(receipt)
            routes = receipt.get("routing_history")
            earlier_receipts.append((previous_id, counts, routes if isinstance(routes, list) else []))
    receipt = persisted["result"]["dispatch_receipt"]
    counts, _ = _receipt_counts(receipt)
    own = _legacy_pass_local_facts(
        receipt,
        counts,
        pass_id=pass_id,
        persisted=persisted,
        escalation_rows=escalation_rows,
        earlier_receipts=earlier_receipts,
    )
    return own is None or not own[2]


def _prior_terminal_receipt_history(
    state_dir: Path,
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    current_pass_id: str,
    excluded_pass_ids: set[str],
    orchestrator_root: Path | None = None,
) -> dict[str, Any]:
    """Fold terminal receipt lineage, summing only pass-local facts and usage."""

    records = _matching_terminal_passes(
        state_dir,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        current_pass_id=current_pass_id,
        orchestrator_root=orchestrator_root,
    )
    return _fold_terminal_receipt_records(
        records,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        excluded_pass_ids=excluded_pass_ids,
        state_dir=state_dir,
    )


def _authenticated_interrupted_turn_count(
    persisted: dict[str, Any],
    result: dict[str, Any],
    *,
    pass_id: str,
    task_ref: str,
    lane_id: str,
    local_counts: dict[str, int],
    local_routes: list[dict[str, Any]],
    state_dir: Path | None,
) -> int | None:
    """Derive bounded started-turn count for an authenticated mid-turn execute interruption.

    Canon v0.27.1: DATA-14 (lexicons/engineering.md:242) leaves persisted pass
    receipts immutable; FLOW-06 (lexicons/engineering.md:347) derives the fold
    from the retained native stream; SECD-03/SECD-05 (lexicons/security.md:276,
    :278) re-verify ledger custody and identity, full spec-argv artifact manifest,
    provenance, regular-file digests, unknown token accounting, and uncorrupted
    stream facts on every read, failing closed on any mismatch or exception.
    """
    if (
        state_dir is None
        or persisted.get("status") != "done"
        or result.get("outcome") != "transport_failure"
        or result.get("failed_stage") != "execute"
        or result.get("token_accounting") != "unknown"
    ):
        return None
    if (
        persisted.get("task_ref") != task_ref
        or persisted.get("lane_id") != lane_id
        or ("pass_id" in persisted and persisted.get("pass_id") != pass_id)
        or result.get("task_ref") != task_ref
        or result.get("lane_id") != lane_id
        or result.get("pass_id") != pass_id
    ):
        return None
    if local_routes or local_counts.get("rounds") != 0 or local_counts.get("high_finding_count") != 0:
        return None
    tokens = result.get("tokens")
    receipt = result.get("dispatch_receipt")
    if (
        not isinstance(tokens, dict)
        or tokens.get("tokens_complete") is not False
        or tokens.get("cumulative_total") is not None
        or not isinstance(receipt, dict)
        or receipt.get("model_process_started") is not True
        or receipt.get("tokens_complete") is not False
    ):
        return None
    evidence = result.get("terminal_evidence")
    if not isinstance(evidence, dict):
        return None
    from . import offload_pass_recovery as recovery  # noqa: PLC0415

    if (
        evidence.get("status") != "authenticated"
        or evidence.get("schema") != recovery.EVIDENCE_SCHEMA
        or evidence.get("model_process_started") is not True
    ):
        return None
    job_id = evidence.get("job_id")
    rc = evidence.get("rc")
    artifacts = evidence.get("artifacts")
    native = evidence.get("native_dispatch")
    if (
        not isinstance(job_id, str)
        or not job_id
        or persisted.get("job_id") != job_id
        or result.get("job_id") != job_id
        or type(rc) is not int
        or rc in (0, 75)
        or not isinstance(artifacts, dict)
        or not isinstance(native, dict)
        or not isinstance(native.get("dispatch_nonce"), str)
        or not native.get("dispatch_nonce")
        or not isinstance(native.get("dispatch_ref"), str)
        or not native.get("dispatch_ref")
        or set(native) != {"dispatch_nonce", "dispatch_ref"}
    ):
        return None
    if evidence.get("evidence_sha256") != recovery.canonical_sha256(
        {"schema": recovery.EVIDENCE_SCHEMA, "artifacts": artifacts}
    ):
        return None
    worktree_text = persisted.get("worktree_path")
    if not isinstance(worktree_text, str) or not worktree_text.strip():
        return None

    try:
        resolved_state = Path(state_dir)
        worktree_candidate = Path(worktree_text).expanduser()
        if not worktree_candidate.is_absolute():
            return None
        worktree_resolved = worktree_candidate.resolve()
        ledger = RemoteJobLedger(resolved_state / "remote-jobs")
        raw_job = recovery.regular_file_bytes(
            ledger._job_path(job_id),
            root=resolved_state / "remote-jobs" / "ledger",
        )
        job = json.loads(raw_job.decode("utf-8"))
        if not isinstance(job, dict):
            return None
        spec = job.get("spec")
        if (
            not isinstance(spec, dict)
            or job.get("stage") not in {"done", "completed"}
            or job.get("remote_state") == "lost"
            or job.get("supervisor_failure") is True
            or type(job.get("rc")) is not int
            or job.get("rc") != rc
        ):
            return None
        attempt = spec.get("attempt")
        argv = spec.get("argv")
        if (
            spec.get("job_id") != job_id
            or spec.get("task_ref") != task_ref
            or spec.get("lane_id") != lane_id
            or spec.get("pass_id") != pass_id
            or type(attempt) is not int
            or attempt < 0
            or type(persisted.get("attempt")) is not int
            or persisted.get("attempt") != attempt
            or type(result.get("attempt")) is not int
            or result.get("attempt") != attempt
            or not isinstance(argv, list)
            or len(argv) < 2
            or argv[1] != "build"
        ):
            return None
        identity = RemoteJobIdentity(task_ref=task_ref, lane_id=lane_id, pass_id=pass_id, attempt=attempt)
        if identity.job_id != job_id:
            return None
        locators = _detached_artifact_paths(argv, worktree_resolved)
        if set(artifacts) != set(locators) or not all(
            isinstance(artifacts.get(name), dict) for name in recovery.REQUIRED_ARTIFACTS
        ):
            return None
        contents: dict[str, bytes] = {}
        for name, entry in artifacts.items():
            if entry is None:
                continue
            if not isinstance(entry, dict):
                return None
            artifact_path = Path(locators[name])
            if entry.get("path") != str(artifact_path):
                return None
            data = recovery.regular_file_bytes(artifact_path, root=resolved_state)
            if entry != {"path": str(artifact_path), "sha256": recovery.sha256_hex(data), "bytes": len(data)}:
                return None
            contents[name] = data
        provenance_data = json.loads(contents["provenance"].decode("utf-8"))
        if (
            not isinstance(provenance_data, dict)
            or provenance_data.get("model_process_started") is not True
            or provenance_data.get("dispatch_nonce") != native["dispatch_nonce"]
            or provenance_data.get("dispatch_ref") != native["dispatch_ref"]
        ):
            return None
        stream = recovery.stream_turn_facts(contents["stream"])
    except (OSError, ValueError, RuntimeError, TypeError, KeyError, recovery.EvidenceHold, RemoteJobLedgerError):
        return None

    ev_stream = evidence.get("stream")
    if (
        not isinstance(ev_stream, dict)
        or not all(type(value) is int for value in ev_stream.values())
        or stream != ev_stream
    ):
        return None
    if (
        stream["malformed_lines"] != 0
        or stream["turn_started"] <= 0
        or stream["turn_completed"] != local_counts["turns"]
        or stream["turn_started"] < stream["turn_completed"] + stream["turn_failed"]
        or (stream["turn_started"] <= stream["turn_completed"] and stream["turn_failed"] == 0)
    ):
        return None
    return stream["turn_started"]


def _fold_terminal_receipt_records(
    records: _MatchingTerminalPasses,
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    excluded_pass_ids: set[str],
    escalation_rows: list[_EscalationReceiptRow] | None = None,
    state_dir: Path | None = None,
) -> dict[str, Any]:
    """Fold an already selected source scan, including escalation coverage."""
    from .custody_disposition import (  # noqa: PLC0415
        CONSERVATIVE_ROUND_CHARGE,
        _conservative_dispatch_receipt,
        _legacy_cumulative,
        _terminal_error_or_refusal,
        _terminal_question_count_unknown,
    )

    sources_complete = records.complete and not records.doubtful_pass_ids
    history: dict[str, Any] = {
        "turns": 0,
        "rounds": 0,
        "tokens": 0,
        "tokens_complete": sources_complete,
        "high_findings": 0,
        "pass_ids": [],
        "routing_history": [],
        "tier": None,
        "escalated_from": None,
        "history_counts_complete": sources_complete,
        "doubtful_pass_ids": list(records.doubtful_pass_ids),
        "abandoned_pass_ids": list(records.abandoned_pass_ids),
    }
    used_abandonment_ceiling = False
    accepted_boundary = _latest_accepted_output_boundary(records)
    # RAW receipt facts in completion order, as legacy producers summed them.
    # Excluded passes stay here: a later legacy snapshot may include them.
    earlier_receipts: list[tuple[str, dict[str, int], list[Any]]] = []
    escalation_rows_read = escalation_rows is not None
    orchestrator_root = getattr(records, "orchestrator_root", None)
    for completed_at, pass_id, persisted in records:
        if accepted_boundary is not None and completed_at <= accepted_boundary:
            continue
        excluded = pass_id in excluded_pass_ids
        result = persisted.get("result")
        marked = _has_custody_disposition_marker(persisted)
        if _backfilled_detached_submit(persisted):
            # Backfilled submit receipts display the completion's usage. The
            # completion receipt is the accounting entry for the execution.
            continue
        if not isinstance(result, dict):
            if not excluded:
                history["history_counts_complete"] = False
                history["doubtful_pass_ids"] = sorted({*history["doubtful_pass_ids"], pass_id})
                history["tokens_complete"] = False
                history["pass_ids"].append(pass_id)
            continue
        receipt = result.get("dispatch_receipt")
        tokens = result.get("tokens")
        raw_legacy_baseline = _is_raw_legacy_baseline_receipt(result)
        # A CustodyDisposition crashed-pass charge floors this pass's rounds.
        disposed_rounds = 0
        if marked:
            disposed_charge = _crashed_disposition_charge(persisted)
            disposed_rounds = disposed_charge[1] if disposed_charge is not None else CONSERVATIVE_ROUND_CHARGE
        custody_charge = None
        if not raw_legacy_baseline:
            if excluded:
                continue
            history["tokens_complete"] = False
            custody_charge = _authenticated_terminal_custody_charge(orchestrator_root, state_dir, pass_id, persisted)
            if not isinstance(receipt, dict) or custody_charge is None:
                if custody_charge is None:
                    # Missing token telemetry alone does not add a round to a known receipt.
                    if (
                        not isinstance(receipt, dict)
                        or _terminal_error_or_refusal(persisted)
                        or _terminal_question_count_unknown(persisted)
                    ):
                        disposed_rounds = max(disposed_rounds, CONSERVATIVE_ROUND_CHARGE)
                    history["history_counts_complete"] = False
                    history["doubtful_pass_ids"] = sorted({*history["doubtful_pass_ids"], pass_id})
                else:
                    disposed_rounds = max(disposed_rounds, custody_charge["rounds"])
                history["pass_ids"].append(pass_id)
                history["rounds"] += disposed_rounds
                continue
            # The attested charge restores local receipt history with token usage still incomplete.
            tokens = {}
        stored_counts, _counts_parsed = _receipt_counts(receipt)
        stored_routes = receipt.get("routing_history")
        stored = (pass_id, stored_counts, stored_routes if isinstance(stored_routes, list) else [])
        if excluded:
            earlier_receipts.append(stored)
            continue
        own: tuple[dict[str, int], list[dict[str, Any]], bool] | None = None
        if "pass_history" in receipt:
            local = receipt["pass_history"]
            own = _pass_history_facts(local)
            if own is not None:
                local_counts, local_routes, local_complete = own
                if local.get("counts_complete") is False and all(
                    _receipt_count_known(local.get(key)) for key in _RECEIPT_COUNT_KEYS
                ):
                    started_turns = _authenticated_interrupted_turn_count(
                        persisted,
                        result,
                        pass_id=pass_id,
                        task_ref=task_ref,
                        lane_id=lane_id,
                        local_counts=local_counts,
                        local_routes=local_routes,
                        state_dir=state_dir,
                    )
                    if started_turns is not None:
                        local_counts["turns"] = started_turns
                        local_complete = True
                        history["tokens_complete"] = False
                own = (local_counts, [dict(item) for item in local_routes], local_complete)
        elif "routing_history" not in receipt:
            # outcome_dispatch_receipt has always emitted routing_history. Sparse
            # abandoned-progress receipts are local, not cumulative snapshots.
            # This separate progress schema intentionally omitted counters.
            # Its existing observed/ceiling/unknown token marking still applies.
            sparse = {**dict.fromkeys(_RECEIPT_COUNT_KEYS, 0), **receipt}
            sparse_counts, sparse_parsed = _receipt_counts(sparse)
            own = (sparse_counts, [], sparse_parsed)
        else:
            if not escalation_rows_read:
                escalation_rows_read = True
                escalation_rows = _legacy_seed_rows(
                    records, task_ref=task_ref, lane_id=lane_id, session=session, accepted_boundary=accepted_boundary
                )
            own = _legacy_pass_local_facts(
                receipt,
                stored_counts,
                pass_id=pass_id,
                persisted=persisted,
                escalation_rows=escalation_rows,
                earlier_receipts=earlier_receipts,
            )
        reported_incomplete = result.get("history_complete") is False and _terminal_error_or_refusal(persisted)
        if (
            custody_charge is not None
            or marked
            or own is None
            or not own[2]
            or reported_incomplete
            or _terminal_question_count_unknown(persisted)
            or _has_retained_current_invocation_receipt(orchestrator_root, state_dir, pass_id, persisted)
        ):
            # Disposition can supply complete-looking counts. Require the retained
            # receipt and attestation before letting those counts release the hold.
            history["tokens_complete"] = False
            if custody_charge is None:
                custody_charge = _authenticated_terminal_custody_charge(orchestrator_root, state_dir, pass_id, persisted)
            if custody_charge is None:
                disposed_rounds = max(disposed_rounds, CONSERVATIVE_ROUND_CHARGE)
                history["history_counts_complete"] = False
                history["doubtful_pass_ids"] = sorted({*history["doubtful_pass_ids"], pass_id})
            else:
                disposed_rounds = max(disposed_rounds, custody_charge["rounds"])
                # Legacy raw baselines can omit earlier authenticated charges.
                if not marked and (own is None or not own[2] or _legacy_cumulative(receipt)):
                    # Fold the same local facts as a rewritten record while leaving the source bytes intact.
                    normalized = _conservative_dispatch_receipt(receipt, custody_charge)
                    if "pass_history" in normalized:
                        own = _pass_history_facts(normalized["pass_history"])
                    else:
                        own = ({key: normalized.get(key, 0) for key in _RECEIPT_COUNT_KEYS}, [], True)
        if raw_legacy_baseline:
            earlier_receipts.append(stored)
        appended_routes: list[dict[str, Any]] = []
        if own is not None:
            own_counts, appended_routes, _counts_complete = own
            history["turns"] += own_counts["turns"]
            history["rounds"] += max(own_counts["rounds"], disposed_rounds)
            history["high_findings"] += own_counts["high_finding_count"]
        else:
            history["rounds"] += disposed_rounds
        abandoned = persisted.get("status") == "abandoned"
        tokens_incomplete = _terminal_pass_receipt_tokens_incomplete(persisted) or (
            abandoned and _abandoned_pass_tokens_incomplete(persisted)
        )
        if tokens_incomplete:
            history["tokens_complete"] = False
        token_accounting = result.get("token_accounting")
        if token_accounting == "ceiling":
            token_total = _pass_admitted_token_budget(persisted)
            if abandoned:
                used_abandonment_ceiling = True
        elif token_accounting == "unknown":
            token_total = None
        else:
            token_total = tokens.get("cumulative_total")
            if token_total is None:
                result_backend = result.get("backend")
                try:
                    alternate_total_key = token_telemetry_total_key_for_backend(
                        result_backend if isinstance(result_backend, str) else None
                    )
                except ValueError:
                    alternate_total_key = None
                    history["tokens_complete"] = False
                if alternate_total_key is not None:
                    token_total = tokens.get(alternate_total_key)
            if token_total is None:
                token_total = receipt.get("observed_tokens")
        if token_total is None:
            history["tokens_complete"] = False
        else:
            try:
                history["tokens"] += max(0, int(token_total))
            except (TypeError, ValueError):
                history["tokens_complete"] = False
        history["routing_history"].extend(appended_routes)
        route = receipt.get("escalated_from")
        if not isinstance(route, dict) and appended_routes:
            candidate = appended_routes[0].get("routing_effective")
            route = candidate if isinstance(candidate, dict) else None
        if not isinstance(route, dict):
            candidate = receipt.get("routing_effective")
            route = candidate if isinstance(candidate, dict) else None
        if history["escalated_from"] is None and isinstance(route, dict):
            history["escalated_from"] = dict(route)
        tier = receipt.get("tier")
        if not isinstance(tier, str) and isinstance(receipt.get("routing_effective"), dict):
            tier = receipt["routing_effective"].get("tier")
        if isinstance(tier, str):
            history["tier"] = tier
        history["pass_ids"].append(pass_id)
    # A charged ceiling covers spend. It still leaves the receipt history
    # incomplete, even when the available counts can govern the next turn.
    history["history_complete"] = history["history_counts_complete"] and not used_abandonment_ceiling
    return history


class _HistoryCount(int):
    """An integer history count carrying whether its source scan was complete."""

    complete: bool
    doubtful_pass_ids: tuple[str, ...]
    abandoned_pass_ids: tuple[str, ...]
    unknown_abandoned_pass_ids: tuple[str, ...]

    def __new__(
        cls,
        value: int,
        *,
        complete: bool,
        doubtful_pass_ids: tuple[str, ...] = (),
        abandoned_pass_ids: tuple[str, ...] = (),
        unknown_abandoned_pass_ids: tuple[str, ...] = (),
    ) -> _HistoryCount:
        instance = super().__new__(cls, value)
        instance.complete = complete
        instance.doubtful_pass_ids = doubtful_pass_ids
        instance.abandoned_pass_ids = abandoned_pass_ids
        instance.unknown_abandoned_pass_ids = unknown_abandoned_pass_ids
        return instance


def _persisted_producer_question_count(
    state_dir: Path,
    *,
    task_ref: str,
    lane_id: str,
    session: str,
    current_pass_id: str,
    orchestrator_root: Path | None = None,
) -> _HistoryCount:
    """Count producer questions from earlier explicit dispatches.

    A needs-guidance handoff terminates its pass before a review result exists.
    The terminal pass ledger is therefore the durable bridge that lets a later
    explicit redispatch reach the two-question escalation trigger.
    """

    from .custody_disposition import CONSERVATIVE_PRODUCER_QUESTION_CHARGE, _terminal_question_count_unknown

    total = 0
    unknown_abandoned_pass_ids: list[str] = []
    records = _matching_terminal_passes(
        state_dir,
        task_ref=task_ref,
        lane_id=lane_id,
        session=session,
        current_pass_id=current_pass_id,
        orchestrator_root=orchestrator_root,
    )
    doubtful_pass_ids = set(records.doubtful_pass_ids)
    accepted_boundary = _latest_accepted_output_boundary(records)
    for completed_at, pass_id, persisted in records:
        if accepted_boundary is not None and completed_at <= accepted_boundary:
            continue
        result = persisted.get("result")
        if not isinstance(result, dict):
            continue
        # A CustodyDisposition crashed-pass charge is a floor the record's
        # own (possibly reduced) count can never lower.
        marked = _has_custody_disposition_marker(persisted)
        unknown = _terminal_question_count_unknown(persisted)
        if marked:
            reported = _crashed_disposition_charge(persisted)
            total = max(total, reported[0] if reported is not None else CONSERVATIVE_PRODUCER_QUESTION_CHARGE)
        if marked or unknown or persisted.get("superseded_invocations"):
            charge = _authenticated_terminal_custody_charge(orchestrator_root, state_dir, pass_id, persisted)
            if charge is not None:
                total = max(total, charge["producer_question_count"])
            elif (
                marked
                or unknown
                or _has_retained_current_invocation_receipt(orchestrator_root, state_dir, pass_id, persisted)
            ):
                total = max(total, CONSERVATIVE_PRODUCER_QUESTION_CHARGE)
                doubtful_pass_ids.add(pass_id)
                if unknown and not marked and persisted.get("status") == "abandoned":
                    unknown_abandoned_pass_ids.append(pass_id)
                if unknown:
                    continue
        try:
            question_count = result.get("producer_question_count")
            total = max(total, max(0, int(question_count or 0)))
        except (TypeError, ValueError):
            continue
    return _HistoryCount(
        total,
        complete=records.complete and not doubtful_pass_ids,
        doubtful_pass_ids=tuple(sorted(doubtful_pass_ids)),
        abandoned_pass_ids=records.abandoned_pass_ids,
        unknown_abandoned_pass_ids=tuple(sorted(unknown_abandoned_pass_ids)),
    )


def _mark_abandoned_question_count_escalated(state_dir: Path, pass_ids: Sequence[str]) -> None:
    """Durably remember that legacy unknown question history was surfaced once."""

    for pass_id in sorted({str(value) for value in pass_ids if str(value).strip()}):
        try:
            latest = read_pass_state(state_dir, pass_id, strict=True)
            if latest is None or latest.get("status") != "abandoned":
                continue
            result_value = latest.get("result")
            if not isinstance(result_value, dict) or result_value.get("question_count_escalation_emitted") is True:
                continue
            question_count = result_value.get("producer_question_count")
            if isinstance(question_count, int) and not isinstance(question_count, bool) and question_count >= 0:
                continue
            result = {
                **result_value,
                "question_count_escalation_emitted": True,
                "question_count_escalation_emitted_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            }
            if not write_pass_state(
                state_dir,
                pass_id,
                {**latest, "result": result},
                expected_invocation_token=latest.get("invocation_token"),
                expected_record=latest,
            ):
                logger.warning(
                    "could not persist abandoned question-count escalation for pass %s: publication refused", pass_id
                )
        except (LanePassPublicationRefused, OSError, PassStateUnreadable) as exc:
            logger.warning("could not persist abandoned question-count escalation for pass %s: %s", pass_id, exc)


def _turn_evidence_from_result(result: dict[str, Any]) -> Any:
    """Project one worker result onto the escalation evaluator's evidence."""
    from workbay_orchestrator_mcp.orchestration.lane_escalation import (  # noqa: PLC0415
        TurnEvidence,
    )

    raw = result.get("raw_payload")
    raw = raw if isinstance(raw, dict) else {}
    timing = raw.get("phase_timing")
    if not isinstance(timing, dict):
        timing = result.get("phase_timing") if isinstance(result.get("phase_timing"), dict) else {}
    tool_call_count = timing.get("tool_call_count")
    if tool_call_count is None:
        phases = timing.get("phases")
        agent_turn = phases.get("agent_turn") if isinstance(phases, dict) else None
        if isinstance(agent_turn, dict):
            tool_call_count = agent_turn.get("tool_call_count")

    result_path_value = raw.get("result_path")
    spool = Path(result_path_value).parent if isinstance(result_path_value, str) else None
    patch_bytes: int | None = None
    spec_path: Path | None = None
    phases_path: Path | None = None
    if spool is not None:
        patch_path = spool / "turn.patch"
        try:
            patch_bytes = patch_path.stat().st_size
        except OSError:
            patch_bytes = None
        spec_path = spool / "spec.json"
        phases_path = spool / "phases.json"
    return TurnEvidence(
        patch_bytes=patch_bytes,
        tool_call_count=(
            tool_call_count
            if isinstance(tool_call_count, int) and not isinstance(tool_call_count, bool) and tool_call_count >= 0
            else None
        ),
        spec_path=spec_path,
        phases_path=phases_path,
    )


def _review_escalation_findings(review_output: dict[str, Any] | None) -> tuple[dict[str, Any], ...]:
    """Use the same review boundary for routing and receipt HIGH counts."""
    from workbay_orchestrator_mcp.orchestration.lane_escalation import _finding_is_in_diff  # noqa: PLC0415

    if not isinstance(review_output, dict):
        return ()
    subject = review_output.get("review_subject")
    skip_reason = None
    if review_output.get("escalation_skipped") == "review_subject_unbounded":
        skip_reason = "review_subject_unbounded"
    elif isinstance(subject, dict) and subject.get("scope_kind") == "unresolved_base":
        skip_reason = "unresolved_base"
    if skip_reason is not None:
        findings = review_output.get("findings")
        high_count = (
            sum(1 for finding in findings if isinstance(finding, dict) and _finding_is_high(finding))
            if isinstance(findings, (list, tuple))
            else 0
        )
        logger.warning(
            "review escalation skipped reason=%s excluded_high_count=%d",
            skip_reason,
            high_count,
        )
        return ()
    findings = review_output.get("findings")
    if not isinstance(findings, (list, tuple)):
        return ()
    changed_files = review_output.get("changed_files")
    if changed_files is not None and not isinstance(changed_files, (list, tuple)):
        return ()
    return tuple(
        finding
        for finding in findings
        if isinstance(finding, dict)
        and (changed_files is None or _finding_is_in_diff(finding, changed_files, review_output.get("diff_ranges")))
    )


def _evaluate_pass_escalation(
    *,
    run_ctx: Any,
    backend: str,
    model: str | None,
    reasoning_effort: str,
    speed: str | None,
    review_round: int,
    review_output: dict[str, Any] | None,
    turns: list[Any],
    producer_question_count: int,
) -> Any:
    """Build one typed escalation state at both normal and blocked review exits."""
    from workbay_orchestrator_mcp.orchestration.codex_lane_config import CODEX_MODEL_TIERS  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_escalation import (  # noqa: PLC0415
        LaneEscalationState,
        evaluate_escalation,
    )
    from workbay_orchestrator_mcp.orchestration.lane_routing import RoutingQuad  # noqa: PLC0415

    current_model = str(getattr(run_ctx, "model", None) or model or "") or None
    current_tier = str(getattr(run_ctx, "tier", None) or "") or None
    if current_tier is None and current_model in CODEX_MODEL_TIERS:
        current_tier = CODEX_MODEL_TIERS[current_model].tier
    findings = _review_escalation_findings(review_output)
    return evaluate_escalation(
        LaneEscalationState(
            current_quad=RoutingQuad(
                backend=str(getattr(run_ctx, "backend", None) or backend or "") or None,
                model=current_model,
                effort=(
                    str(
                        getattr(run_ctx, "cycle_reasoning_effort", None)
                        or getattr(run_ctx, "reasoning_effort", None)
                        or reasoning_effort
                        or ""
                    )
                    or None
                ),
                speed=str(getattr(run_ctx, "speed", None) or speed or "") or None,
                tier=current_tier,
            ),
            review_round=review_round,
            review_findings=tuple(item for item in findings if isinstance(item, dict)),
            turns=tuple(turns),
            producer_question_count=producer_question_count,
        ),
        changed_files=review_output.get("changed_files") if isinstance(review_output, dict) else None,
        diff_ranges=review_output.get("diff_ranges") if isinstance(review_output, dict) else None,
    )


def _review_consumes_bounded_round(review_output: dict[str, Any] | None) -> bool:
    """Only actionable HIGH/MEDIUM review output consumes the repair cap."""
    if isinstance(review_output, dict) and review_output.get("converged") is True:
        return False
    findings = review_output.get("findings") if isinstance(review_output, dict) else None
    if not isinstance(findings, (list, tuple)):
        return True
    return any(isinstance(finding, dict) and is_blocking(finding) for finding in findings)


def _list_all_worktree_lanes(*, task_ref: str | None, exclude_terminal: bool = False) -> dict[str, Any]:
    """Collect every worktree_lanes page before any mutation.

    When *task_ref* is set, pages the task-scoped list envelope. When absent,
    pages the whole table via the cross-task keyset helper in
    ``lane_worktree`` — ``manage_worktree_lane(list, task_ref=None)`` resolves
    to the active task and cannot serve a post-merge sweep.

    Offset/keyset paging can reshuffle under concurrent closes; collect first,
    then process. Cap pages so an unbounded ``has_more`` cannot hang —
    truncation is reported on the envelope rather than returned as a quiet
    short list.

    *exclude_terminal* narrows the cross-task universe to non-terminal rows in
    SQL (``_list_lanes(exclude_terminal=True)``). The task-scoped list is
    already bounded by one task and is returned unfiltered; the caller drops
    terminal rows from it.
    """
    if task_ref is None:
        return _list_all_worktree_lanes_cross_task(exclude_terminal=exclude_terminal)
    return _list_all_worktree_lanes_for_task(task_ref=task_ref)


def _list_all_worktree_lanes_for_task(*, task_ref: str) -> dict[str, Any]:
    """Collect every worktree_lanes page for a single *task_ref*."""
    from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415

    all_lanes: list[Any] = []
    offset = 0
    last_listed: dict[str, Any] = {}
    for _ in range(_MERGECLOSE_LIST_MAX_PAGES):
        listed = _lane_payload_dict(
            manage_worktree_lane(
                operation="list",
                task_ref=task_ref,
                status="all",
                limit=_MERGECLOSE_LIST_PAGE_SIZE,
                offset=offset,
            )
        )
        last_listed = listed
        if listed.get("ok") is not True:
            return listed
        page = listed.get("lanes")
        if not isinstance(page, list):
            return {
                "ok": False,
                "error": str(listed.get("error") or "list_worktree_lanes returned non-list lanes"),
            }
        all_lanes.extend(page)
        if listed.get("has_more") is not True:
            return {
                "ok": True,
                "lanes": all_lanes,
                "has_more": False,
                "total_matching": listed.get("total_matching"),
                "list_truncated": False,
                "pages_fetched": (offset // _MERGECLOSE_LIST_PAGE_SIZE) + 1,
            }
        if not page:
            break
        offset += len(page)
    else:
        # Page cap hit with has_more still true.
        return {
            "ok": True,
            "lanes": all_lanes,
            "has_more": True,
            "total_matching": last_listed.get("total_matching"),
            "list_truncated": True,
            "pages_fetched": _MERGECLOSE_LIST_MAX_PAGES,
        }
    # has_more claimed with an empty page — treat as truncated universe.
    return {
        "ok": True,
        "lanes": all_lanes,
        "has_more": True,
        "total_matching": last_listed.get("total_matching"),
        "list_truncated": True,
        "pages_fetched": max(1, (offset // _MERGECLOSE_LIST_PAGE_SIZE) + 1),
    }


def _list_all_worktree_lanes_cross_task(*, exclude_terminal: bool = False) -> dict[str, Any]:
    """Page the entire ``worktree_lanes`` table with no active-task resolution.

    Mirrors the ownership-sweep completeness contract in ``lane_worktree``:
    ``has_more`` must be a real bool, and on the final page ``total_matching``
    must be an int equal to the collected length — otherwise fail closed
    rather than claiming a proven-complete universe. ``sqlite3.Error`` is
    named explicitly so a lock/schema fault becomes a structured list
    failure instead of escaping to the hook's catch-everything.

    ``exclude_terminal=True`` asks ``_list_lanes`` to filter terminal rows in
    SQL; ``total_matching`` is then the count of the filtered universe, so the
    same completeness oracle applies. The default call is unchanged.
    """
    from workbay_orchestrator_mcp.orchestration.lane_worktree import (  # noqa: PLC0415
        _list_lanes,
    )

    list_kwargs: dict[str, Any] = {"exclude_terminal": True} if exclude_terminal else {}

    all_lanes: list[Any] = []
    after_id: int | None = None
    last_total: object = None
    for page_idx in range(_MERGECLOSE_LIST_MAX_PAGES):
        try:
            env = _list_lanes(after_id=after_id, limit=_MERGECLOSE_LIST_PAGE_SIZE, **list_kwargs)
        except (ImportError, RuntimeError, AttributeError, OSError, sqlite3.Error) as exc:
            return {
                "ok": False,
                "error": f"cross_task_list_lanes failed: {type(exc).__name__}: {exc}",
            }
        if not isinstance(env, dict) or env.get("ok") is not True:
            detail = "cross_task_list_lanes envelope not ok"
            if isinstance(env, dict):
                data = env.get("data")
                if isinstance(data, dict) and data.get("error"):
                    detail = str(data.get("error"))
            return {"ok": False, "error": detail}
        data = env.get("data")
        if not isinstance(data, dict):
            return {"ok": False, "error": "cross_task_list_lanes data missing or malformed"}
        page = data.get("lanes")
        if not isinstance(page, list):
            return {"ok": False, "error": "cross_task_list_lanes returned non-list lanes"}
        all_lanes.extend(page)
        last_total = data.get("total_matching")
        has_more = data.get("has_more")
        if not isinstance(has_more, bool):
            return {
                "ok": False,
                "error": "cross_task_list_lanes has_more missing or non-bool",
            }
        if not has_more:
            # Completeness oracle (same discipline as lane_worktree ownership
            # sweep): final-page total must be an int and equal collected
            # length. Drift catches inserts above a DESC cursor and rows lost
            # to conversion filters on non-empty pages.
            total = last_total
            if type(total) is not int:
                return {
                    "ok": False,
                    "error": "cross_task_list_lanes total_matching missing or non-int",
                }
            if total != len(all_lanes):
                return {
                    "ok": True,
                    "lanes": all_lanes,
                    "has_more": False,
                    "total_matching": total,
                    "list_truncated": True,
                    "list_truncation_reason": (
                        f"total_matching drift: collected={len(all_lanes)} total_matching={total}"
                    ),
                    "pages_fetched": page_idx + 1,
                }
            return {
                "ok": True,
                "lanes": all_lanes,
                "has_more": False,
                "total_matching": last_total,
                "list_truncated": False,
                "pages_fetched": page_idx + 1,
            }
        if not page:
            break
        next_cursor = data.get("next_after_id")
        if type(next_cursor) is not int:
            return {
                "ok": False,
                "error": "cross_task_list_lanes next_after_id missing while has_more",
            }
        after_id = next_cursor
    else:
        return {
            "ok": True,
            "lanes": all_lanes,
            "has_more": True,
            "total_matching": last_total,
            "list_truncated": True,
            "pages_fetched": _MERGECLOSE_LIST_MAX_PAGES,
        }
    return {
        "ok": True,
        "lanes": all_lanes,
        "has_more": True,
        "total_matching": last_total,
        "list_truncated": True,
        "pages_fetched": max(1, (len(all_lanes) // _MERGECLOSE_LIST_PAGE_SIZE) + 1),
    }


def _lookup_worktree_lane(*, task_ref: str, lane_id: str) -> dict[str, Any] | None:
    """Return the worktree_lanes row for task_ref/lane_id, or None.

    Pages the list envelope until the id is found or the page cap is hit —
    a single-page scan silently misses older lanes on oversized tasks.
    """
    from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415

    offset = 0
    for _ in range(_MERGECLOSE_LIST_MAX_PAGES):
        listed = _lane_payload_dict(
            manage_worktree_lane(
                operation="list",
                task_ref=task_ref,
                status="all",
                limit=_MERGECLOSE_LIST_PAGE_SIZE,
                offset=offset,
            )
        )
        if listed.get("ok") is not True:
            return None
        lanes = listed.get("lanes")
        if not isinstance(lanes, list):
            return None
        for row in lanes:
            if isinstance(row, dict) and str(row.get("lane_id") or "") == lane_id:
                return row
        if listed.get("has_more") is not True:
            return None
        if not lanes:
            return None
        offset += len(lanes)
    return None


def next_lane_close_action(*, task_ref: str, lane_id: str) -> dict[str, Any]:
    """One-call gate close contract exposed on handoff_ready pass results.

    The sync offload flow has no daemon post-intake hook; the review gate
    closes the lane when it merges the slice by invoking
    ``close_offload_lane_merged`` (or the equivalent ``manage_worktree_lane``
    call documented here).
    """
    return {
        "tool": "manage_worktree_lane",
        "helper": "close_offload_lane_merged",
        "operation": "close",
        "status": "merged",
        "lane_id": lane_id,
        "task_ref": task_ref,
        "notes": "Closed by offload review gate post-merge (implementation note S13 / T26).",
    }


def next_lane_guidance_action(
    *, task_ref: str, lane_id: str, blockers: list[str], resolution: dict[str, Any]
) -> dict[str, Any]:
    """Report the classified follow-up for a worker result with open blockers."""
    return {
        "action": "provide_guidance",
        "task_ref": task_ref,
        "lane_id": lane_id,
        "blockers": list(blockers),
        "resolution": resolution,
    }


_MERGE_CLOSE_NOTES = (
    "Closed by post-merge ancestry binder (MERGECLOSE-01); lane branch fully contained in integration tip."
)
_INTEGRATION_RECEIPT_RELDIR = Path(".git") / "workbay" / "integration-receipts"
_NON_ANCESTRAL_COUNTS_FILENAME = "non_ancestral_landing_counts.json"


def _worker_driver_lock_is_live(
    orchestrator_root: Path,
    lane_id: str,
    *,
    excluding_pid: int | None = None,
    state_dir: Path | None = None,
) -> bool:
    """Use the kernel probe, exempting only our actual acquired handle."""
    from .worker_lock import current_process_holds_worker_lock, lock_is_held

    lock_dir = Path(state_dir) if state_dir is not None else Path(orchestrator_root) / ".task-state"
    lock_path = lock_dir / f"worker-{lane_id}.lock"
    if excluding_pid == os.getpid() and current_process_holds_worker_lock(lock_path):
        return False
    return lock_is_held(lock_path)


def _absent_branch_stale_eligibility(
    row: dict[str, Any],
    *,
    lane_id: str,
    orchestrator_root: Path | None,
) -> tuple[bool, str]:
    """Run local presence probes, then make the pure stale decision."""
    from workbay_orchestrator_mcp.orchestration.lane_stale_close import (  # noqa: PLC0415
        absent_branch_stale_eligible,
    )

    raw_worktree_path = row.get("worktree_path")
    worktree_exists = False
    if isinstance(raw_worktree_path, str) and raw_worktree_path.strip():
        worktree_path = Path(raw_worktree_path)
        if not worktree_path.is_absolute() and orchestrator_root is not None:
            worktree_path = Path(orchestrator_root) / worktree_path
        try:
            worktree_path.lstat()
            worktree_exists = True
        except FileNotFoundError:
            worktree_exists = False
        except OSError:
            worktree_exists = True
    driver_live = orchestrator_root is None or _worker_driver_lock_is_live(orchestrator_root, lane_id)
    return absent_branch_stale_eligible(
        row,
        now_epoch=time.time(),
        worktree_exists=worktree_exists,
        driver_live=driver_live,
    )


def _integration_receipt_dir(orchestrator_root: Path) -> Path:
    return Path(orchestrator_root) / _INTEGRATION_RECEIPT_RELDIR


def _receipt_filename(task_ref: str, lane_id: str) -> str:
    def _safe(value: str) -> str:
        cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", value).strip("._-")
        return cleaned or "unknown"

    return f"{_safe(task_ref)}__{_safe(lane_id)}.json"


def _git_is_ancestor(orchestrator_root: Path, maybe_ancestor: str, tip: str) -> bool | None:
    if not maybe_ancestor or not tip:
        return None
    result = subprocess.run(
        ["git", "-C", str(orchestrator_root), "merge-base", "--is-ancestor", maybe_ancestor, tip],
        capture_output=True,
        check=False,
    )
    if result.returncode not in (0, 1):
        return None
    return result.returncode == 0


def _read_integration_receipt(path: Path) -> dict[str, Any] | None:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeError):
        return None
    return raw if isinstance(raw, dict) else None


def _persist_integration_receipt(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, sort_keys=True, indent=2) + "\n"
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(serialized, encoding="utf-8")
    tmp.replace(path)


def _persist_non_ancestral_counts(path: Path, counts: dict[str, int]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(counts, sort_keys=True, indent=2) + "\n"
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(serialized, encoding="utf-8")
    tmp.replace(path)


def list_integration_receipts(orchestrator_root: Path | str) -> list[dict[str, Any]]:
    """Return durable integration receipts stored under the integration repo."""
    directory = _integration_receipt_dir(Path(orchestrator_root))
    if not directory.is_dir():
        return []
    receipts: list[dict[str, Any]] = []
    for path in sorted(directory.glob("*.json")):
        if path.name == _NON_ANCESTRAL_COUNTS_FILENAME:
            continue
        payload = _read_integration_receipt(path)
        if payload is not None:
            receipts.append(payload)
    return receipts


def non_ancestral_landing_counts(orchestrator_root: Path | str) -> dict[str, int]:
    """Return landing-time non-ancestral counts split by lane kind."""
    path = _integration_receipt_dir(Path(orchestrator_root)) / _NON_ANCESTRAL_COUNTS_FILENAME
    payload = _read_integration_receipt(path)
    if not payload:
        return {}
    counts: dict[str, int] = {}
    for key, value in payload.items():
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
            counts[str(key)] = value
    return counts


def _resolved_receipt_lane_kind(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    supplied: str | None,
) -> str:
    if supplied in ("implement", "review"):
        return supplied
    kind, confirmed = _lane_kind(orchestrator_root, task_ref, lane_id)
    if confirmed and kind in ("implement", "review"):
        return kind
    return "unknown"


def _increment_non_ancestral_count(orchestrator_root: Path, lane_kind: str) -> None:
    path = _integration_receipt_dir(orchestrator_root) / _NON_ANCESTRAL_COUNTS_FILENAME
    counts = non_ancestral_landing_counts(orchestrator_root)
    counts[lane_kind] = int(counts.get(lane_kind) or 0) + 1
    _persist_non_ancestral_counts(path, counts)


_UNREAD_INTEGRATION_RECEIPT = object()


def _integration_receipt_matches(
    receipt: object,
    *,
    task_ref: str,
    lane_id: str,
    branch: str | None,
    observed_tip: str | None,
    lane_kind: object,
) -> bool:
    """True when a stored receipt names this lane branch at the observed tip."""
    if not branch or not observed_tip or not isinstance(receipt, dict):
        return False
    return (
        receipt.get("lane_id") == lane_id
        and receipt.get("task_ref") == task_ref
        and receipt.get("branch") == branch
        and receipt.get("branch_tip") == observed_tip
        and lane_kind in ("implement", "review")
        and receipt.get("lane_kind") == lane_kind
        and isinstance(receipt.get("integration_ref"), str)
        and bool(receipt["integration_ref"].strip())
        and type(receipt.get("ancestral")) is bool
    )


def _integration_receipt_reaches(root: Path, receipt: dict[str, Any], landed_sha: str, *, integration_ref: str) -> bool:
    from .orchestrator_lanes import _is_full_commit_sha

    revision = receipt.get("integration_rev")
    tip = receipt.get("branch_tip")
    receipt_ref = receipt["integration_ref"].removeprefix("refs/heads/")
    if (
        receipt_ref not in {"HEAD", integration_ref.removeprefix("refs/heads/")}
        or not _is_full_commit_sha(revision)
        or not _is_full_commit_sha(tip)
        or _git_stdout(root, "cat-file", "-t", revision) != "commit"
        or _git_stdout(root, "cat-file", "-t", tip) != "commit"
        or _git_is_ancestor(root, revision, landed_sha) is not True
    ):
        return False
    ancestral = _git_is_ancestor(root, tip, revision)
    return (
        ancestral is not None
        and ancestral is receipt["ancestral"]
        and (ancestral or _git_is_ancestor(root, revision, tip) is False)
    )


def record_integration_landing(
    *,
    orchestrator_root: Path | str,
    task_ref: str,
    lane_id: str,
    branch: str,
    integration_ref: str = "HEAD",
    lane_kind: str | None = None,
) -> dict[str, Any]:
    """Write a durable receipt at the moment landing is known.

    Idempotent under replay. A receipt-write fault is recorded and never fails
    the landing — the content already landed; evidence is a bulkhead around it.
    """
    root = Path(orchestrator_root)
    observed_tip = _git_stdout(root, "rev-parse", branch)
    integration_rev = _git_stdout(root, "rev-parse", integration_ref)
    ancestral = _git_is_ancestor(root, observed_tip, integration_rev)
    if ancestral is None:
        return {"ok": False, "reason": "ancestry_unreadable"}
    if ancestral is False and _git_is_ancestor(root, integration_rev, observed_tip) is not False:
        return {"ok": False, "reason": "non_ancestral_landing_unproved"}
    kind = _resolved_receipt_lane_kind(root, task_ref, lane_id, lane_kind)
    receipt = {
        "lane_id": lane_id,
        "task_ref": task_ref,
        "branch": branch,
        "branch_tip": observed_tip,
        "integration_ref": integration_ref,
        "integration_rev": integration_rev,
        "lane_kind": kind,
        "ancestral": ancestral,
    }
    result: dict[str, Any] = {
        "ok": True,
        "receipt": receipt,
        "ancestral": ancestral,
    }
    path = _integration_receipt_dir(root) / _receipt_filename(task_ref, lane_id)
    existing = _read_integration_receipt(path)
    replay = (
        isinstance(existing, dict)
        and existing.get("branch") == branch
        and existing.get("branch_tip") == observed_tip
        and existing.get("integration_rev") == integration_rev
    )
    try:
        _persist_integration_receipt(path, receipt)
    except Exception as exc:  # noqa: BLE001 — receipt write must not fail landing
        logger.warning(
            "integration receipt write failed for lane %s: %s",
            lane_id,
            exc,
        )
        result["receipt_write_error"] = f"{type(exc).__name__}: {exc}"
        return result
    if not ancestral and not replay:
        try:
            _increment_non_ancestral_count(root, kind)
        except Exception as exc:  # noqa: BLE001 — counters must not fail landing
            logger.warning(
                "non-ancestral landing counter write failed for lane %s: %s",
                lane_id,
                exc,
            )
            result["counter_write_error"] = f"{type(exc).__name__}: {exc}"
    return result


_DEFAULT_CLOSE_INTEGRATION_REFS: tuple[str, ...] = ("main",)
_INTEGRATION_REF_GIT_TIMEOUT_SECONDS = 30.0


def _git_branch_ref_is_valid(name: str) -> bool:
    """True when ``git check-ref-format --branch`` accepts *name*."""
    try:
        result = subprocess.run(
            ["git", "check-ref-format", "--branch", name],
            capture_output=True,
            text=True,
            check=False,
            timeout=_INTEGRATION_REF_GIT_TIMEOUT_SECONDS,
        )
    except (subprocess.TimeoutExpired, OSError):
        return False
    return result.returncode == 0


def _coerce_integration_ref_list(value: object) -> list[str]:
    """Normalise a validated string or list of refs (strip only)."""
    if isinstance(value, str):
        return [value.strip()]
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        return [str(item).strip() for item in value]
    raise TypeError(f"integration_branch has invalid type {type(value).__name__}")


def _read_manifest_integration_refs(
    orchestrator_root: Path,
    task_ref: str | None,
) -> list[str] | None:
    """Read ``integration_branch`` from the task manifest. Missing → None.

    A present invalid value raises ``ManifestResolutionError`` rather than
    falling through to the default ``main`` (OBS-08 / API-11).
    """
    if not task_ref:
        return None
    path = orchestrator_root / "config" / "lane-orchestration" / f"{task_ref}.json"
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeError):
        return None
    if not isinstance(raw, dict) or "integration_branch" not in raw:
        return None
    from workbay_orchestrator_mcp.orchestration.lane_manifest import (  # noqa: PLC0415
        _validate_integration_branch,
    )
    from workbay_orchestrator_mcp.orchestration.lane_postmerge import (  # noqa: PLC0415
        ManifestResolutionError,
    )

    value = raw.get("integration_branch")
    try:
        _validate_integration_branch(value, path)
    except RuntimeError as exc:
        raise ManifestResolutionError(str(exc)) from exc
    refs = _coerce_integration_ref_list(value)
    for ref in refs:
        if not _git_branch_ref_is_valid(ref):
            raise ManifestResolutionError(
                f"task manifest {path} field integration_branch is not a valid branch name: {ref!r}"
            )
    return refs


def _resolve_close_integration_refs(
    *,
    orchestrator_root: Path,
    task_ref: str | None,
    integration_refs: Sequence[str] | None,
) -> tuple[list[str], str]:
    """Explicit argument, then manifest ``integration_branch``, then ``main``.

    A present invalid manifest value raises ``ManifestResolutionError``.
    """
    if integration_refs is not None:
        refs = [str(ref).strip() for ref in integration_refs if str(ref).strip()]
        return refs, "argument"
    declared = _read_manifest_integration_refs(orchestrator_root, task_ref)
    if declared:
        return list(declared), "manifest"
    return list(_DEFAULT_CLOSE_INTEGRATION_REFS), "default"


def _rev_parse_integration_ref(orchestrator_root: Path, ref: str) -> str:
    if not ref:
        return ""
    try:
        result = subprocess.run(
            ["git", "-C", str(orchestrator_root), "rev-parse", ref],
            capture_output=True,
            text=True,
            check=False,
            timeout=_INTEGRATION_REF_GIT_TIMEOUT_SECONDS,
        )
    except (subprocess.TimeoutExpired, OSError):
        return ""
    return result.stdout.strip() if result.returncode == 0 else ""


def _merge_close_envelope(
    *,
    ok: bool,
    closed: list[dict[str, Any]],
    skipped: list[dict[str, Any]],
    already_terminal: list[dict[str, Any]],
    failed: list[dict[str, Any]],
    integration_refs: Sequence[str],
    integration_ref_source: str,
    error: str | None = None,
    list_truncated: bool = False,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "ok": ok,
        "closed": closed,
        "skipped": skipped,
        "already_terminal": already_terminal,
        "failed": failed,
        "integration_refs": list(integration_refs),
        "integration_ref_source": integration_ref_source,
    }
    if error:
        result["error"] = error
    if list_truncated:
        result["list_truncated"] = True
    return result


def _trigger_background_retire_sweep(root: Path) -> dict[str, str]:
    """Start one bounded sweep, deferring an in-pass merge close until done is durable."""
    pass_state = _ACTIVE_OFFLOAD_PASS_SWEEP_STATE.get()
    if pass_state is not None:
        existing = pass_state.get("trigger")
        if isinstance(existing, dict):
            return dict(existing)
        if pass_state.get("terminal_durable") is not True:
            # A merge-close hook can run while the pass is still publishing its
            # result. Defer its sweep request to _finish so status=done is the
            # durable ordering edge, and the finalizer will spawn only once.
            return {"outcome": "deferred"}

    try:
        from workbay_orchestrator_mcp.orchestration.lane_retire_sweep import (  # noqa: PLC0415
            spawn_background_sweep,
        )

        sweep_result = spawn_background_sweep(root, respect_optout=True)
        trigger_result: dict[str, str] = {"outcome": str(sweep_result.get("outcome") or "unknown")}
        if sweep_result.get("error"):
            trigger_result["error"] = str(sweep_result["error"])
    except Exception as exc:  # noqa: BLE001 — retirement cleanup cannot change pass outcome
        trigger_result = {"outcome": "spawn_failed", "error": f"{type(exc).__name__}: {exc}"}

    if pass_state is not None:
        pass_state["trigger"] = dict(trigger_result)
    if trigger_result["outcome"] == "spawn_failed":
        logger.warning(
            "terminal pass retire sweep spawn failed: %s",
            trigger_result.get("error", "no error supplied"),
        )
    return trigger_result


def close_lanes_merged_into_integration(
    *,
    orchestrator_root: Path | str,
    task_ref: str | None = None,
    integration_refs: Sequence[str] | None = None,
    active_only: bool = False,
    merged_tips: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Bind merge → row close: terminalise lanes whose branch is in the tip.

    Placement: invoked from the post-merge hook (same event that lands the
    branch), not from ``task-finish`` (operator memory) and not from the disk
    reaper (which only acts on already-terminal rows). Calls
    ``close_offload_lane_merged`` only — no worktree/branch deletion.

    Ancestry of the integration tip is the close discriminator, with one
    extra refusal: a branch cut from the tip that never received a commit
    also yields an empty containment range, so after containment succeeds
    the binder checks whether the branch ever diverged (manifest
    ``base_sha`` refusal-only, first-parent lineage, tip-vs-created).
    Never-started cuts are skipped — never closed as ``merged`` with a
    fabricated landing_sha. Unmerged branches are skipped with an explicit
    ``unmerged`` reason (never forced). Already-terminal rows are reported as
    ``already_terminal`` so a second call is an idempotent no-op ([OBS-08]:
    skips are visible; silent empty success is refused).

    When *task_ref* is omitted the sweep is cross-task (full lane table);
    an explicit *task_ref* still scopes to that task alone. A truncated list
    (page cap) sets ``ok`` false so a caller that only checks success cannot
    mistake an incomplete sweep for a clean pass.

    ``force=True`` on the inner close bypasses the gate's ``review``-only
    status check so a manual ``git merge`` of a still-``blocked`` lane can
    close; containment and the empty-cut refusal inside
    ``close_offload_lane_merged`` still refuse when the branch is not fully
    in the tip or never produced commits.

    *integration_refs* wins over the task-manifest ``integration_branch``
    (string or list), which wins over the default ``main``. The winning
    source is returned as ``integration_ref_source``. Ancestry is scored
    against each resolved ref; the first ref that contains the lane tip is
    recorded as ``containing_ref``.

    ``active_only=True`` (post-merge hook fast path) restricts the sweep to
    non-terminal rows: the cross-task listing filters terminal statuses in
    SQL and any terminal row that still reaches the loop (task-scoped list,
    non-canonical spelling) is counted in ``terminal_rows_filtered`` instead
    of being re-probed via ``close_offload_lane_merged``. Terminal rows are
    therefore not reported under ``already_terminal`` in this mode. Every
    non-terminal row goes through the identical ancestry / receipt /
    empty-cut / stale / force-close path as the default mode. Default
    ``False`` is unchanged.

    *merged_tips* is advisory observability only: it is normalised and echoed
    as ``merged_tips`` on the envelope and never used to authorise, skip, or
    reorder a close (ancestry against the integration tip stays the sole
    discriminator).
    """
    root = Path(orchestrator_root)
    merged_tip_hint: list[str] | None = None
    if merged_tips is not None:
        merged_tip_hint = sorted({tip.strip() for tip in merged_tips if isinstance(tip, str) and tip.strip()})

    from workbay_orchestrator_mcp.orchestration.lane_postmerge import (  # noqa: PLC0415
        ManifestResolutionError,
    )
    from workbay_orchestrator_mcp.orchestration.lane_stale_close import (  # noqa: PLC0415
        StaleReason,
        close_lane_stale,
    )
    from workbay_orchestrator_mcp.orchestration.orchestrator_lanes import (  # noqa: PLC0415
        ABSENT_LANE_BRANCH_UNRECOVERABLE,
        ABSENT_LANE_BRANCH_WORK_LANDED,
        _lane_branch_contained_in,
        _lane_branch_never_produced_commits,
        _resolve_lane_branch,
    )

    try:
        resolved_refs, ref_source = _resolve_close_integration_refs(
            orchestrator_root=root,
            task_ref=task_ref,
            integration_refs=integration_refs,
        )
    except ManifestResolutionError as exc:
        return _merge_close_envelope(
            ok=False,
            closed=[],
            skipped=[],
            already_terminal=[],
            failed=[],
            integration_refs=[],
            integration_ref_source="manifest",
            error=f"invalid_manifest_integration_branch: {exc}",
        )
    resolved_tips = [(ref, _rev_parse_integration_ref(root, ref)) for ref in resolved_refs]
    usable_tips = [(ref, tip) for ref, tip in resolved_tips if tip]
    if not usable_tips:
        named = ", ".join(resolved_refs) or "HEAD"
        return _merge_close_envelope(
            ok=False,
            closed=[],
            skipped=[],
            already_terminal=[],
            failed=[],
            integration_refs=resolved_refs,
            integration_ref_source=ref_source,
            error=(f"integration_tip_unresolvable: cannot rev-parse {named} at orchestrator_root"),
        )

    listed = (
        _list_all_worktree_lanes(task_ref=task_ref, exclude_terminal=True)
        if active_only
        else _list_all_worktree_lanes(task_ref=task_ref)
    )
    if listed.get("ok") is not True:
        return _merge_close_envelope(
            ok=False,
            closed=[],
            skipped=[],
            already_terminal=[],
            failed=[],
            integration_refs=resolved_refs,
            integration_ref_source=ref_source,
            error=str(listed.get("error") or "list_worktree_lanes failed"),
        )

    closed: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    already_terminal: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []
    terminal_rows_filtered = 0

    list_truncated = listed.get("list_truncated") is True
    if list_truncated:
        # Incomplete universe must not read as a finished sweep [OBS-08].
        trunc_reason = listed.get("list_truncation_reason") or "list_page_cap_reached"
        failed.append(
            {
                "error": str(trunc_reason),
                "page_size": _MERGECLOSE_LIST_PAGE_SIZE,
                "max_pages": _MERGECLOSE_LIST_MAX_PAGES,
                "pages_fetched": listed.get("pages_fetched"),
                "lanes_collected": len(listed.get("lanes") or []),
                "total_matching": listed.get("total_matching"),
            }
        )

    for row in listed.get("lanes") or []:
        if not isinstance(row, dict):
            continue
        lane_id = str(row.get("lane_id") or "").strip()
        if not lane_id:
            continue
        row_task = str(row.get("task_ref") or task_ref or "").strip()
        if not row_task:
            skipped.append(
                {
                    "lane_id": lane_id,
                    "reason": "missing_task_ref",
                }
            )
            continue
        if task_ref is not None and row_task != task_ref:
            continue

        status = str(row.get("status") or "").strip().lower()
        if active_only and status in TERMINAL_LANE_STATUSES:
            # Fast path: a terminal row needs no ancestry probe and no durable
            # re-read; counted so the filter stays visible [OBS-08].
            terminal_rows_filtered += 1
            continue
        if status in TERMINAL_LANE_STATUSES:
            terminal = close_offload_lane_merged(task_ref=row_task, lane_id=lane_id, lane_row=row)
            if terminal.get("already_terminal") is True:
                already_terminal.append({"lane_id": lane_id, "task_ref": row_task, "status": status})
            else:
                failed.append({"lane_id": lane_id, "task_ref": row_task, "reason": terminal.get("reason")})
            continue

        lane_branch = _resolve_lane_branch(
            root,
            row_task,
            lane_id,
            branch_hint=str(row.get("branch") or "") or None,
        )
        if not lane_branch:
            skipped.append(
                {
                    "lane_id": lane_id,
                    "task_ref": row_task,
                    "reason": "branch_unresolvable",
                }
            )
            continue

        observed_tip = _git_stdout(root, "rev-parse", lane_branch)
        receipt = _read_integration_receipt(_integration_receipt_dir(root) / _receipt_filename(row_task, lane_id))
        receipt_matches = _integration_receipt_matches(
            receipt,
            task_ref=row_task,
            lane_id=lane_id,
            branch=lane_branch,
            observed_tip=observed_tip,
            lane_kind=row.get("lane_kind"),
        )
        # Preliminary triage only: unknown continues to the never-produced
        # check and the strict authorship check below; it never authorises a
        # close by itself. A matching landing receipt is the exception: the
        # fact was recorded when landing was known, including squash landings.
        containing_ref: str | None = None
        containing_tip: str | None = None
        skip_payload: dict[str, Any] | None = None
        timeout_contained: bool | str | None = None
        stale_handled = False
        for ref, tip in usable_tips:
            receipt_reaches = (
                receipt_matches
                and receipt is not None
                and _integration_receipt_reaches(root, receipt, tip, integration_ref=ref)
            )
            contained = _lane_branch_contained_in(
                root,
                tip,
                lane_branch,
                task_ref=row_task,
                lane_id=lane_id,
            )
            if contained is False and not receipt_reaches:
                continue
            if receipt_reaches:
                containing_ref = ref
                containing_tip = tip
                break
            never_produced, empty_reason = _lane_branch_never_produced_commits(
                root,
                tip,
                lane_branch,
                task_ref=row_task,
                lane_id=lane_id,
                lane_created_at=row.get("created_at"),
            )
            if never_produced == ABSENT_LANE_BRANCH_WORK_LANDED:
                # Recorded landing is already an ancestor of the tip. A deleted
                # branch cannot be probed; the recorded SHA is the evidence.
                containing_ref = ref
                containing_tip = tip
                break
            if never_produced == ABSENT_LANE_BRANCH_UNRECOVERABLE:
                stale_eligible, eligibility_reason = _absent_branch_stale_eligibility(
                    row,
                    lane_id=lane_id,
                    orchestrator_root=root,
                )
                if not stale_eligible:
                    skip_payload = {
                        "lane_id": lane_id,
                        "task_ref": row_task,
                        "branch": lane_branch,
                        "reason": eligibility_reason,
                    }
                    break
                stale_handled = True
                stale_reason = empty_reason or "empty_lane_absent_branch_evidence_never_captured"
                stale_notes = f"Auto-closed stale by post-merge reaper: {stale_reason}."
                stale_result = close_lane_stale(
                    task_ref=row_task,
                    lane_id=lane_id,
                    reason=StaleReason.ABSENT_BRANCH_NO_EVIDENCE,
                    notes=stale_notes,
                    expected_status=str(row.get("status") or "").strip() or None,
                    expected_updated_at=row.get("updated_at"),
                    expected_row=dict(row),
                )
                if stale_result.get("ok") is True:
                    stale_lane = stale_result.get("lane")
                    stale_default_status = "closed_stale"
                    stale_status = (
                        str(stale_lane.get("status") or stale_default_status)
                        if isinstance(stale_lane, dict)
                        else stale_default_status
                    )
                    closed.append(
                        {
                            "lane_id": lane_id,
                            "task_ref": row_task,
                            "status": stale_status,
                            "landing_sha": None,
                            "reason": stale_reason,
                        }
                    )
                else:
                    failed.append(
                        {
                            "lane_id": lane_id,
                            "task_ref": row_task,
                            "error_kind": stale_result.get("error_kind"),
                            "error": str(stale_result.get("error") or "closed_stale close failed"),
                            "reason": stale_reason,
                        }
                    )
                break
            if never_produced is not False:
                # True: recorded evidence is not in the tip. None: the probe
                # failed. WORK_LANDED: recorded evidence is in the tip.
                # UNRECOVERABLE: the branch is absent and no evidence was
                # captured. Tagged returns are handled above; refuse the other
                # two rather than fabricate a landing_sha for unknown work.
                skip_payload = {
                    "lane_id": lane_id,
                    "task_ref": row_task,
                    "branch": lane_branch,
                    "reason": empty_reason or "empty_lane_branch_never_diverged",
                }
                break
            # Bulk offload has no trustworthy pre-landing target tip. Candidate-tip
            # equality is therefore ambiguous and must remain a visible skip rather
            # than fabricate a landing record.
            contained = _lane_branch_contained_in(
                root,
                tip,
                lane_branch,
                task_ref=row_task,
                lane_id=lane_id,
                data_loss_safety=True,
            )
            if contained is True:
                containing_ref = ref
                containing_tip = tip
                break
            if contained == "timeout":
                timeout_contained = contained
                continue

        if containing_ref is None:
            if stale_handled:
                continue
            if skip_payload is not None:
                skipped.append(skip_payload)
            elif timeout_contained == "timeout":
                skipped.append(
                    {
                        "lane_id": lane_id,
                        "task_ref": row_task,
                        "branch": lane_branch,
                        "reason": "containment_probe_timeout",
                        "contained": timeout_contained,
                    }
                )
            else:
                skipped.append(
                    {
                        "lane_id": lane_id,
                        "task_ref": row_task,
                        "branch": lane_branch,
                        "reason": "unmerged_commits_not_in_integration_tip",
                        "contained": False,
                    }
                )
            continue

        close_result = close_offload_lane_merged(
            task_ref=row_task,
            lane_id=lane_id,
            notes=_MERGE_CLOSE_NOTES,
            force=True,
            orchestrator_root=root,
            lane_row=row,
            landed_sha=containing_tip,
            _integration_receipt=receipt,
            _integration_ref=containing_ref,
        )
        if close_result.get("already_terminal") is True:
            already_terminal.append(
                {"lane_id": lane_id, "task_ref": row_task, "status": close_result.get("status"), "branch": lane_branch}
            )
        elif close_result.get("ok") is True:
            closed.append(
                {
                    "lane_id": lane_id,
                    "task_ref": row_task,
                    "status": close_result.get("status") or "merged",
                    "landing_sha": close_result.get("landing_sha"),
                    "containing_ref": containing_ref,
                }
            )
        else:
            failed.append(
                {
                    "lane_id": lane_id,
                    "task_ref": row_task,
                    "error": str(close_result.get("error") or "close_offload_lane_merged failed"),
                    "containing_ref": containing_ref,
                    **{key: close_result[key] for key in ("reason", "from", "to") if key in close_result},
                }
            )

    # Truncation must fail the success flag — callers that only check ok
    # must not treat an incomplete sweep as a clean pass [OBS-08].
    result = _merge_close_envelope(
        ok=not list_truncated,
        closed=closed,
        skipped=skipped,
        already_terminal=already_terminal,
        failed=failed,
        integration_refs=resolved_refs,
        integration_ref_source=ref_source,
        error=(str(listed.get("list_truncation_reason") or "list_page_cap_reached") if list_truncated else None),
        list_truncated=list_truncated,
    )
    if active_only:
        result["active_only"] = True
        result["lanes_scanned"] = len(listed.get("lanes") or [])
        result["terminal_rows_filtered"] = terminal_rows_filtered
    if merged_tip_hint is not None:
        result["merged_tips"] = merged_tip_hint
    try:
        _trigger_background_retire_sweep(root)
    except Exception:  # noqa: BLE001 — post-merge cleanup cannot change close result
        pass
    return result


def close_offload_lane_merged(
    *,
    task_ref: str,
    lane_id: str,
    notes: str | None = None,
    force: bool = False,
    orchestrator_root: Path | str | None = None,
    lane_row: dict[str, Any] | None = None,
    lane_created_at: object | None = None,
    landed_sha: str | None = None,
    _integration_receipt: object = _UNREAD_INTEGRATION_RECEIPT,
    _integration_ref: str | None = None,
) -> dict[str, Any]:
    """One-call gate close: terminal ``merged`` for a completed offload lane.

    Symmetric to the daemon post-intake close
    (``orchestrator_daemon`` → ``manage_worktree_lane(operation=close, status=merged)``).

    S13-A-01: refuses unless the lane is in status ``review`` (the state a green
    pass leaves it in) so a premature gate call cannot mark unreviewed work
    terminal-merged. ``force=True`` overrides that review-status gate for
    operator recovery only — it does **not** override containment or the
    empty-cut refusal below. An empty cut must stay open; fabricating a
    landing is unrecoverable. A distinct override for that refusal is
    intentionally not provided.

    internal / review H1–H3: capture the landing SHA from the
    **orchestrator root** (never the lane worktree — this helper performs no
    merge; the lane worktree tip is the worker branch), require the lane branch
    to be fully contained in that SHA before recording, refuse empty cuts that
    never produced commits, and withhold MERGED when a usable SHA is in hand
    but the ledger write fails. A usable integration SHA is required for the
    containment check.

    *landed_sha* is an integration tip already resolved by the caller (the
    batch binder passes its containing tip). A matching integration receipt
    carries the earlier landing revision proven ancestral to that tip.

    *lane_row* / *lane_created_at*: optional facts from a caller that already
    listed the row (the batch binder). When supplied they are preferred over a
    second task-scoped lookup so a pager miss cannot refuse a close the caller
    already authorised. They never override containment.
    """
    from workbay_handoff_mcp.enums import LaneStatus  # noqa: PLC0415
    from workbay_handoff_mcp.lane_status_edges import LANE_STATUS_EDGES  # noqa: PLC0415
    from workbay_handoff_mcp.lanes_api import get_lane  # noqa: PLC0415

    from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_stale_close import (  # noqa: PLC0415
        StaleReason,
        close_lane_stale,
    )
    from workbay_orchestrator_mcp.orchestration.orchestrator_lanes import (  # noqa: PLC0415
        ABSENT_LANE_BRANCH_UNRECOVERABLE,
        ABSENT_LANE_BRANCH_WORK_LANDED,
        _is_full_commit_sha,
        _lane_branch_contained_in,
        _lane_branch_never_produced_commits,
        _resolve_lane_branch,
        record_lane_landing,
    )

    row: dict[str, Any] | None
    if isinstance(lane_row, dict):
        row = lane_row
        if not str(row.get("status") or "").strip():
            row = _lookup_worktree_lane(task_ref=task_ref, lane_id=lane_id) or row
    else:
        row = _lookup_worktree_lane(task_ref=task_ref, lane_id=lane_id)
    if row is None:
        return {"ok": False, "lane_id": lane_id, "task_ref": task_ref, "reason": "lane_not_found"}
    current_status = row.get("status")
    if current_status in TERMINAL_LANE_STATUSES:
        if isinstance(lane_row, dict):
            durable = _lane_payload_dict(get_lane(task_ref=task_ref, lane_id=lane_id)).get("lane")
            identity = (
                "id",
                "identity_seq",
                "cycle_epoch",
                "task_ref",
                "lane_id",
                "branch",
                "worktree_path",
                "status",
                "branch_tip_sha",
                "branch_tip_source",
            )
            if (
                not isinstance(durable, dict)
                or any(row.get(key) is None for key in ("id", "identity_seq", "cycle_epoch"))
                or any(durable.get(key) != row.get(key) for key in identity)
            ):
                return {
                    "ok": False,
                    "lane_id": lane_id,
                    "task_ref": task_ref,
                    "error_kind": "lane_status_conflict",
                    "reason": "lane_status_conflict",
                }
            row = durable
        return {
            "ok": True,
            "lane_id": lane_id,
            "task_ref": task_ref,
            "status": current_status,
            "lane": row,
            "already_terminal": True,
            "reason": "already_terminal",
        }
    if (current_status, "merged") not in LANE_STATUS_EDGES:
        return {
            "ok": False,
            "lane_id": lane_id,
            "task_ref": task_ref,
            "error_kind": "illegal_transition",
            "reason": "illegal_transition",
            "from": current_status,
            "to": "merged",
        }
    if not force:
        if current_status not in {"review", "gated"}:
            return {
                "ok": False,
                "lane_id": lane_id,
                "task_ref": task_ref,
                "error": (
                    f"lane_not_in_review: lane '{lane_id}' status is "
                    f"{current_status!r} (expected 'review' or 'gated'); refuse terminal "
                    "merged close — pass force=True to override"
                ),
            }

    # Capture SHA from the orchestrator/task-branch checkout only (H1). Never
    # read the lane worktree tip — close_offload_lane_merged is a status close,
    # not a merge, so the worker branch tip is frequently not on the task branch.
    repo_for_sha: Path | None = None
    if orchestrator_root is not None:
        candidate = Path(orchestrator_root)
        if candidate.exists():
            repo_for_sha = candidate
    if repo_for_sha is None:
        try:
            from workbay_handoff_mcp.runtime import get_runtime_config  # noqa: PLC0415

            cfg = get_runtime_config()
            root = getattr(cfg, "git_workspace_root", None) or getattr(cfg, "workspace_root", None)
            if root is not None:
                repo_for_sha = Path(root)
        except Exception:  # noqa: BLE001
            repo_for_sha = None

    provided_landed_sha = landed_sha.strip() if _is_full_commit_sha(landed_sha) else None
    landed_sha = provided_landed_sha or ""
    task_branch = "main"
    if repo_for_sha is not None:
        # Prefer the shared capture helper when available for shape/detached-HEAD
        # rules; fall back to local _git_stdout so tests can patch this module.
        raw_sha = landed_sha or (_git_stdout(repo_for_sha, "rev-parse", "HEAD") or "")
        raw_branch = _git_stdout(repo_for_sha, "rev-parse", "--abbrev-ref", "HEAD") or ""
        if _is_full_commit_sha(raw_sha):
            landed_sha = raw_sha.strip()
        if raw_branch and raw_branch != "HEAD":
            task_branch = raw_branch
        else:
            task_branch = "main"

    if not landed_sha or repo_for_sha is None:
        return {
            "ok": False,
            "lane_id": lane_id,
            "task_ref": task_ref,
            "reason": "landing_not_contained",
            "error": "Integration commit unavailable for the containment check.",
        }
    proved_receipt = None
    tip_provenance = None
    observed_tip = None
    if landed_sha and repo_for_sha is not None:
        lane_branch = _resolve_lane_branch(
            repo_for_sha,
            task_ref,
            lane_id,
            branch_hint=str((row or {}).get("branch") or "") or None,
        )
        # Prefer caller-supplied creation stamp (binder already verified the
        # row) over a second lookup that can collapse five failure modes into
        # "undecidable" and refuse an authorised close.
        created_at = lane_created_at if lane_created_at is not None else (row or {}).get("created_at")
        observed_tip = _git_stdout(repo_for_sha, "rev-parse", lane_branch) if lane_branch else None
        receipt = _integration_receipt
        if receipt is _UNREAD_INTEGRATION_RECEIPT:
            receipt = _read_integration_receipt(
                _integration_receipt_dir(repo_for_sha) / _receipt_filename(task_ref, lane_id)
            )
        receipt_matches = _integration_receipt_matches(
            receipt,
            task_ref=task_ref,
            lane_id=lane_id,
            branch=lane_branch,
            observed_tip=observed_tip,
            lane_kind=row.get("lane_kind"),
        )
        if (
            receipt_matches
            and isinstance(receipt, dict)
            and _integration_receipt_reaches(
                repo_for_sha, receipt, landed_sha, integration_ref=_integration_ref or task_branch
            )
        ):
            proved_receipt = receipt
            landed_sha = receipt["integration_rev"]
        receipt_matches = proved_receipt is not None
        tip_provenance = "branch" if _is_full_commit_sha(observed_tip) else None
        # Empty-cut refusal lives here so every path to MERGED passes through
        # it — not only the batch binder. force= does not override. A matching
        # integration receipt, written at landing, is alternate evidence for
        # squash/reimplement landings whose tip is not an ancestor of HEAD.
        never_produced, empty_reason = _lane_branch_never_produced_commits(
            repo_for_sha,
            landed_sha,
            lane_branch,
            task_ref=task_ref,
            lane_id=lane_id,
            lane_created_at=created_at,
        )
        if receipt_matches:
            pass
        elif never_produced == ABSENT_LANE_BRANCH_WORK_LANDED:
            # Recorded landing is already an ancestor of the integration tip.
            # Do not consult the live branch ref: a deleted branch cannot
            # resolve, and the ancestral recorded SHA is the close evidence.
            pass
        elif never_produced == ABSENT_LANE_BRANCH_UNRECOVERABLE:
            stale_eligible, eligibility_reason = _absent_branch_stale_eligibility(
                row or {},
                lane_id=lane_id,
                orchestrator_root=repo_for_sha,
            )
            if not stale_eligible:
                return {
                    "ok": False,
                    "lane_id": lane_id,
                    "task_ref": task_ref,
                    "status": str((row or {}).get("status") or "").strip().lower() or None,
                    "error": f"{eligibility_reason}: refusing absent-branch stale close",
                    "reason": eligibility_reason,
                    "landing_sha": None,
                }
            stale_reason = empty_reason or "empty_lane_absent_branch_evidence_never_captured"
            stale_notes = f"Auto-closed stale by offload close: {stale_reason}."
            stale_result = close_lane_stale(
                task_ref=task_ref,
                lane_id=lane_id,
                reason=StaleReason.ABSENT_BRANCH_NO_EVIDENCE,
                notes=stale_notes,
                expected_status=str((row or {}).get("status") or "").strip() or None,
                expected_updated_at=(row or {}).get("updated_at"),
                expected_row=dict(row or {}),
            )
            if stale_result.get("ok") is True:
                stale_lane = stale_result.get("lane")
                stale_default_status = "closed_stale"
                return {
                    "ok": True,
                    "lane_id": lane_id,
                    "task_ref": task_ref,
                    "status": (
                        str(stale_lane.get("status") or stale_default_status)
                        if isinstance(stale_lane, dict)
                        else stale_default_status
                    ),
                    "lane": stale_lane if isinstance(stale_lane, dict) else None,
                    "landing_sha": None,
                    "reason": stale_reason,
                    **({"already_terminal": True} if stale_result.get("already_terminal") is True else {}),
                }
            return {
                "ok": False,
                "lane_id": lane_id,
                "task_ref": task_ref,
                "error": str(stale_result.get("error") or "closed_stale close failed"),
                "reason": stale_reason,
                "landing_sha": None,
            }
        elif never_produced is not False:
            return {
                "ok": False,
                "lane_id": lane_id,
                "task_ref": task_ref,
                "error": (
                    f"empty_lane_branch: lane '{lane_id}' never produced commits "
                    f"({empty_reason or 'empty_lane_branch_never_diverged'}); "
                    "refuse fabricated landing and MERGED close. "
                    "force= does not override this refusal. If you have confirmed "
                    "by hand that the work really is in the tip, close it through "
                    "the lane-management MCP with the manage_worktree_lane close "
                    "operation and a merged terminal status — that path never "
                    "enters this primitive. (Spelled out in prose on purpose: the "
                    "MERGED-writer inventory pin scans this file's source text, so "
                    "a literal call here would register as a fourth write site.)"
                ),
                "landing_sha": None,
            }
        else:
            # Explicit close has the same evidentiary limit as the bulk path. Even
            # force cannot turn candidate-tip equality into proof of lane authorship.
            contained = (
                _lane_branch_contained_in(
                    repo_for_sha,
                    landed_sha,
                    lane_branch,
                    task_ref=task_ref,
                    lane_id=lane_id,
                    data_loss_safety=True,
                )
                if lane_branch
                else None
            )
            if contained is not True and not receipt_matches:
                # H1/H2: do not stamp false evidence and do not write MERGED.
                return {
                    "ok": False,
                    "lane_id": lane_id,
                    "task_ref": task_ref,
                    "error": (
                        f"landing_not_contained: lane '{lane_id}' branch "
                        f"{lane_branch!r} is not fully contained in orchestrator tip "
                        f"{landed_sha[:12]}; refuse landing record and MERGED close"
                    ),
                    "landing_sha": landed_sha,
                }
            # Package import path already resolved above; tests patch record_lane_landing
            # on orchestrator_lanes.
            if not record_lane_landing(
                task_ref,
                lane_id,
                landed_sha,
                _integration_ref or task_branch,
                expected_row=row,
                observed_tip=observed_tip,
                tip_source=tip_provenance,
            ):
                # H3: SHA in hand but ledger write failed — do not write MERGED.
                return {
                    "ok": False,
                    "lane_id": lane_id,
                    "task_ref": task_ref,
                    "error": (
                        f"landing_record_failed: lane '{lane_id}' tip {landed_sha[:12]} "
                        "could not be recorded; withholding MERGED for retry"
                    ),
                    "landing_sha": landed_sha,
                }
    resolved_notes = notes if notes is not None else "Closed by offload review gate post-merge (implementation note S13 / T26)."
    payload = _lane_payload_dict(
        manage_worktree_lane(
            operation="close",
            lane_id=lane_id,
            status=LaneStatus.MERGED,
            notes=resolved_notes,
            task_ref=task_ref,
            landing_commit_sha=landed_sha,
            branch_tip_sha=observed_tip if tip_provenance is not None else None,
            branch_tip_source=tip_provenance,
            _expected_close_row=row,
            _integration_close_receipt=proved_receipt,
        )
    )
    if payload.get("ok") is True:
        lane_obj = payload.get("lane")
        lane = lane_obj if isinstance(lane_obj, dict) else {}
        result: dict[str, Any] = {
            "ok": True,
            "lane_id": lane_id,
            "task_ref": task_ref,
            "status": str(lane.get("status") or LaneStatus.MERGED),
            "lane": lane or None,
        }
        if payload.get("already_terminal") is True:
            result.update(already_terminal=True, reason="already_terminal")
            return result
        if landed_sha:
            result["landing_sha"] = landed_sha
        return result
    return {
        "ok": False,
        "lane_id": lane_id,
        "task_ref": task_ref,
        "error": str(payload.get("error") or "close_offload_lane_merged failed"),
        **{key: payload[key] for key in ("error_kind", "reason", "from", "to") if key in payload},
    }


def _mark_lane_review_on_handoff_ready(
    *,
    task_ref: str,
    lane_id: str,
    worktree_path: Path,
    notes: str | None = None,
) -> dict[str, Any]:
    """Transition the offload lane to status ``review`` after a green pass.

    Mirrors ``orchestrator_guidance.apply_guidance_resolution`` upsert usage so
    the gate sees an unambiguous closeable state. Failure is surfaced (never
    silent) but does not downgrade handoff_ready — the worker work already
    landed ([OBS-08]).
    """
    from workbay_handoff_mcp.enums import LaneStatus  # noqa: PLC0415

    from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415

    existing = _lookup_worktree_lane(task_ref=task_ref, lane_id=lane_id)
    branch = ""
    title = None
    objective = None
    owner_agent = None
    model = None
    backend = None
    reasoning_effort = None
    test_cmd = None
    path = str(worktree_path)
    if existing is not None:
        branch = str(existing.get("branch") or "")
        title = existing.get("title") if isinstance(existing.get("title"), str) else None
        objective = existing.get("objective") if isinstance(existing.get("objective"), str) else None
        owner_agent = existing.get("owner_agent") if isinstance(existing.get("owner_agent"), str) else None
        model = existing.get("model") if isinstance(existing.get("model"), str) else None
        backend = existing.get("backend") if isinstance(existing.get("backend"), str) else None
        reasoning_effort = (
            existing.get("reasoning_effort") if isinstance(existing.get("reasoning_effort"), str) else None
        )
        test_cmd = existing.get("test_cmd") if isinstance(existing.get("test_cmd"), str) else None
        raw_path = existing.get("worktree_path")
        if isinstance(raw_path, str) and raw_path.strip():
            path = raw_path.strip()

    if not branch:
        return {
            "ok": False,
            "status": None,
            "error": f"lane '{lane_id}' missing branch; cannot upsert status=review",
        }

    payload = _lane_payload_dict(
        manage_worktree_lane(
            operation="upsert",
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=path,
            branch=branch,
            title=title,
            objective=objective,
            owner_agent=owner_agent,
            model=model,
            backend=backend,
            reasoning_effort=reasoning_effort,
            test_cmd=test_cmd,
            status=LaneStatus.REVIEW,
            notes=(
                notes
                if notes is not None
                else "Offload pass handoff_ready; lane awaiting review-gate close (implementation note S13 / T26)."
            ),
        )
    )
    if payload.get("ok") is True:
        lane_obj = payload.get("lane")
        lane = lane_obj if isinstance(lane_obj, dict) else {}
        return {
            "ok": True,
            "status": str(lane.get("status") or LaneStatus.REVIEW),
            "lane": lane or None,
        }
    return {
        "ok": False,
        "status": None,
        "error": str(payload.get("error") or "failed to set lane status=review"),
    }


def _retire_review_lane_at_pass_end(*, repo_root: Path, task_ref: str, lane_id: str) -> dict[str, Any]:
    """Best-effort per-lane epilogue after the terminal pass is durable."""
    from workbay_orchestrator_mcp.orchestration.lane_retire_sweep import (  # noqa: PLC0415
        retire_preserved_review_lane,
    )

    try:
        row = _lookup_worktree_lane(task_ref=task_ref, lane_id=lane_id)
        if row is None:
            return {"ok": False, "reason": "lane_row_missing"}
        result = retire_preserved_review_lane(repo_root=repo_root, row=row)
    except Exception as exc:  # noqa: BLE001 — contain cleanup failure independently of review outcome
        result = {"ok": False, "reason": "review_retire_failed", "error": f"{type(exc).__name__}: {exc}"}
    if result.get("ok") is not True and result.get("reason") != "not_review_lane":
        logger.warning("review lane retirement deferred task_ref=%s lane_id=%s result=%s", task_ref, lane_id, result)
    return result


def _close_lane_on_review_complete(
    *,
    task_ref: str,
    lane_id: str,
    pre_exec_head: str,
) -> dict[str, Any]:
    """Close a clean review lane and publish its terminal branch fact.

    ``pre_exec_head`` is the evidence captured before the review turn.  The
    review worktree may be gone by the time this hook runs, so this helper must
    never re-probe Git for the branch tip.
    """
    from workbay_orchestrator_mcp.lanes import manage_worktree_lane  # noqa: PLC0415
    from workbay_orchestrator_mcp.orchestration.lane_terminal_dispose import (  # noqa: PLC0415
        dispose_terminal_lane,
    )

    existing = _lookup_worktree_lane(task_ref=task_ref, lane_id=lane_id)
    if existing is None:
        error = f"lane '{lane_id}' not found; cannot close review_complete lane"
        logger.warning("%s task_ref=%s", error, task_ref)
        return {"ok": False, "status": None, "error": error}

    branch = str(existing.get("branch") or "").strip()
    tip_sha = str(pre_exec_head or "").strip()
    if not branch:
        error = f"lane '{lane_id}' missing branch; cannot close review_complete lane"
        logger.warning("%s task_ref=%s", error, task_ref)
        return {"ok": False, "status": None, "error": error}
    if not tip_sha:
        error = f"lane '{lane_id}' missing captured pre_exec_head; cannot close review_complete lane"
        logger.warning("%s task_ref=%s", error, task_ref)
        return {"ok": False, "status": None, "error": error}

    raw_notes = existing.get("notes")
    notes: dict[str, Any] = {}
    if isinstance(raw_notes, dict):
        notes = dict(raw_notes)
    elif isinstance(raw_notes, str) and raw_notes.strip():
        try:
            decoded_notes = json.loads(raw_notes)
        except (TypeError, ValueError):
            decoded_notes = None
        if isinstance(decoded_notes, dict):
            notes = dict(decoded_notes)
        else:
            notes["prose"] = raw_notes
    direct_subject = existing.get("review_subject")
    if "review_subject" not in notes and isinstance(direct_subject, dict):
        notes["review_subject"] = dict(direct_subject)
    notes["disposition_pending"] = "review"

    payload = _lane_payload_dict(
        manage_worktree_lane(
            operation="close",
            task_ref=task_ref,
            lane_id=lane_id,
            status="closed",
            notes=json.dumps(notes, sort_keys=True),
            branch_tip_sha=tip_sha,
        )
    )
    if payload.get("ok") is not True:
        error = str(payload.get("error") or "failed to close review_complete lane")
        logger.warning("review-complete lane close failed for %s/%s: %s", task_ref, lane_id, error)
        return {"ok": False, "status": None, "error": error}

    lane_obj = payload.get("lane")
    lane = lane_obj if isinstance(lane_obj, dict) else {}
    try:
        enqueued = dispose_terminal_lane(
            task_ref=task_ref,
            lane_id=lane_id,
            branch=branch,
            tip_sha=tip_sha,
            outcome="terminal_lane",
            disposition="review",
            lane_kind=str(existing.get("lane_kind") or "review"),
        )
    except Exception as exc:  # noqa: BLE001 - terminal publication is best-effort but observable
        enqueued = False
        logger.warning("review-complete terminal publication failed for %s/%s: %s", task_ref, lane_id, exc)
    if not enqueued:
        error = "review_complete lane closed but terminal disposition was not enqueued"
        logger.warning("%s task_ref=%s lane_id=%s", error, task_ref, lane_id)
        return {
            "ok": False,
            "status": str(lane.get("status") or "closed"),
            "lane": lane or None,
            "error": error,
        }
    return {
        "ok": True,
        "status": str(lane.get("status") or "closed"),
        "lane": lane or None,
        "disposition": "review",
    }


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------


def capture_pass_model_discovery(backend_id: str, *, discovery: Any = None) -> Any:
    """Capture the model-discovery object that this pass will walk back to.

    Prefer an injected preflight result. Otherwise reuse the TTL cache
    (``probe=False``) so a just-run preflight is the source of truth. Never
    re-probe here — that would be a second source of weights.
    """
    if discovery is not None:
        return discovery
    if not backend_id:
        return None
    try:
        from workbay_orchestrator_mcp.orchestration.offload_profiles import (  # noqa: PLC0415
            resolve_offbox_model,
        )

        return resolve_offbox_model(str(backend_id), probe=False)
    except (KeyError, RuntimeError):
        return None


def outcome_dispatch_receipt(
    backend_id: str,
    *,
    served_model: str | None,
    discovery: Any,
    process_ran: bool = False,
    routing_effective: dict[str, Any] | None = None,
    turns: int = 0,
    rounds: int = 0,
    escalated_from: dict[str, Any] | None = None,
    accepted_output_tokens: int | None = None,
    high_finding_count: int = 0,
    observed_tokens: int = 0,
    routing_history: list[dict[str, Any]] | None = None,
    tokens_complete: bool = True,
    pass_history: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Walk-back receipt for a finished pass using observed execution facts.

    Discovery is retained only as the pin provenance input.  Served weights,
    gate identity, effective routing, and cost are nulled until execution has
    actually been observed; a preflight refusal must not masquerade as a turn.
    """
    if not backend_id:
        return None
    try:
        from workbay_orchestrator_mcp.orchestration.offload_profiles import (  # noqa: PLC0415
            build_offload_dispatch_receipt,
        )

        if discovery is None:
            # A receipt is passive telemetry. Do not turn a missing cache entry
            # into a fresh remote model probe while publishing a pass outcome.
            receipt = {
                "backend_id": backend_id,
                "resolved_model": served_model if process_ran else None,
                "served_model": served_model if process_ran else None,
                "tracked_pin": None,
                "pin_source": "unavailable",
                "discovery_warning": "model_discovery_failed",
            }
        else:
            receipt = build_offload_dispatch_receipt(
                backend_id,
                served_model=served_model if process_ran else None,
                discovery=discovery,
            )
        if not process_ran:
            receipt["resolved_model"] = None
            receipt["served_model"] = None
            receipt["gate_host"] = None
        receipt.update(
            {
                "observed_backend": (
                    str((routing_effective or {}).get("backend") or backend_id) if process_ran else None
                ),
                "tier": routing_effective.get("tier") if process_ran and routing_effective else None,
                "originating_tier": (
                    escalated_from.get("tier")
                    if isinstance(escalated_from, dict) and escalated_from.get("tier")
                    else routing_effective.get("tier")
                    if process_ran and routing_effective
                    else None
                ),
                "routing_effective": dict(routing_effective) if process_ran and routing_effective else None,
                "turns": max(0, int(turns)),
                "rounds": max(0, int(rounds)),
                "escalated_from": dict(escalated_from) if escalated_from else None,
                "cost_per_accepted_output": (
                    max(0, int(accepted_output_tokens))
                    if tokens_complete and accepted_output_tokens is not None
                    else None
                ),
                "high_finding_count": max(0, int(high_finding_count)),
                # Pass-local observed usage is retained even before an output
                # is accepted so a later escalation can aggregate its cost.
                "observed_tokens": max(0, int(observed_tokens)) if process_ran else 0,
                # Per-route execution segments prevent a multi-cycle pass from
                # rewriting junior work as if every turn used its final route.
                "routing_history": [dict(segment) for segment in (routing_history or ())] if process_ran else [],
                "tokens_complete": bool(tokens_complete),
            }
        )
        if pass_history is not None:
            # Cumulative display fields above remain compatible with readers;
            # lineage consumers use these explicit non-overlapping pass facts.
            receipt["pass_history"] = {
                "turns": max(0, int(pass_history["turns"])),
                "rounds": max(0, int(pass_history["rounds"])),
                "high_finding_count": max(0, int(pass_history["high_finding_count"])),
                "routing_history": [dict(segment) for segment in pass_history["routing_history"]],
            }
            if pass_history.get("counts_complete") is False:
                receipt["pass_history"]["counts_complete"] = False
        return receipt
    except (KeyError, TypeError, ValueError):
        return None


def _remote_implement_input_gate(
    *,
    repository_root: Path,
    lane_kind: str,
    backend: str,
    test_cmd: str | None,
    token_budget: int,
    model: str | None,
) -> tuple[str | None, str | None]:
    """Refuse unusable test_cmd / starved budget for COST_REMOTE implement lanes.

    Returns ``(refuse_error, warn_message)``. Review lanes and non-remote
    backends skip the gate. The numeric floor comes from ``check_token_budget``;
    this function never writes a literal floor. Rows may be empty inside the
    engine — the floor still applies.

    The warn band is unreachable here: ``recommend_token_budget([])`` always
    yields ``source='floor'``, and ``check_token_budget`` only warns when
    ``source == 'turn_metrics'``. This engine has no turn-metrics loader, so
    the warn arm is omitted rather than kept as a prefix it cannot emit.
    """
    if lane_kind != "implement" or cost_class_for_backend(backend) != COST_REMOTE:
        return None, None

    from workbay_orchestrator_mcp.orchestration.budget_floor import (  # noqa: PLC0415
        BudgetAdvice,
        check_token_budget,
        floor_for,
        recommend_token_budget,
    )
    from workbay_orchestrator_mcp.orchestration.lane_test_cmd import (  # noqa: PLC0415
        classify_remote_test_cmd,
    )

    capability_warnings: list[str] = []
    decision, reason = classify_remote_test_cmd(
        test_cmd,
        repository_root=repository_root,
        capability_warnings=capability_warnings,
    )
    if decision == "refuse":
        diagnostic = "; ".join((reason, *capability_warnings))
        return f"{TEST_CMD_UNUSABLE_PREFIX}{diagnostic}", None

    floor = floor_for(lane_kind)
    try:
        advice = recommend_token_budget(
            [],
            backend=backend,
            model=model,
            lane_kind=lane_kind,
        )
    except Exception:  # noqa: BLE001 — metrics are advisory; the floor still applies
        advice = BudgetAdvice(
            floor=floor,
            sample_lanes=0,
            p50=None,
            p90=None,
            recommended=floor,
            source="unavailable",
        )
    verdict = check_token_budget(token_budget, advice)
    if verdict.severity == "refuse":
        return f"{TOKEN_BUDGET_BELOW_FLOOR_PREFIX}{verdict.reason}", None
    if verdict.severity == "warn":
        capability_warnings.append(verdict.reason)
    return None, "; ".join(capability_warnings) or None


def _control_path_quarantine_outcome(exec_probe: dict[str, Any]) -> str | None:
    raw = exec_probe.get("raw_payload")
    outcome = raw.get("outcome") if isinstance(raw, dict) else None
    if outcome in ("control_path_quarantined", "control_path_review_required"):
        return outcome
    blockers = exec_probe.get("blockers")
    if isinstance(blockers, list):
        if "control_path_review_required" in blockers:
            return "control_path_review_required"
        if "control_path_quarantine" in blockers:
            return "control_path_quarantined"
    return None


def _execute_turn_was_served(
    *, cumulative_tokens: int, tokens_before: int, exec_probe: dict[str, Any], lane_id: str | None = None
) -> bool:
    """Use token spend or positive host-observed turns; unknown evidence is unserved."""
    if exec_probe.get("handoff_action") == "needs_guidance":
        quarantine_outcome = _control_path_quarantine_outcome(exec_probe)
        if quarantine_outcome is not None:
            raw = exec_probe.get("raw_payload")
            raw = raw if isinstance(raw, dict) else {}
            store = raw.get("control_path_quarantine_store")
            store = store if isinstance(store, dict) else {}
            logger.warning(
                "turn quarantined lane_id=%s outcome=%s store=%s",
                lane_id or "unknown",
                quarantine_outcome,
                store.get("patch_path") or raw.get("control_path_quarantine_store_error") or "unavailable",
            )
            return True
    if cumulative_tokens > tokens_before:
        return True
    from workbay_orchestrator_mcp.orchestration.adapters.remote_exec import _RECEIVER_NUM_TURNS_KEY, _coerce_count

    receiver_turns = exec_probe.get(_RECEIVER_NUM_TURNS_KEY)
    # Turn stamps require integers; the shared count validator also rejects
    # bool, negative, and implausible counts (and otherwise accepts floats).
    count = _coerce_count(receiver_turns) if isinstance(receiver_turns, int) else None
    if count is not None and count > 0:
        return True
    if exec_probe.get("handoff_action") == "needs_guidance":
        reason = (
            "absent" if _RECEIVER_NUM_TURNS_KEY not in exec_probe else "malformed" if count is None else "non-positive"
        )
        logger.warning(
            "needs_guidance turn classed unserved lane_id=%s: no token delta; receiver_num_turns %s",
            lane_id or "unknown",
            reason,
        )
    return False


def check_review_cycle_bootstrap(request: dict[str, Any], *, repo: Path | None = None) -> dict[str, Any]:
    """Named owner-maintenance seam; qualification never enters the model engine.

    The bootstrap receipt separates historical source authentication, current
    authorization, native grant and retained holders. It is not a dispatch
    transfer token; ordinary native admission still applies at execution time.
    """
    from .review_cycle_bootstrap import check  # noqa: PLC0415

    return check(request, repo=repo)


def _offload_validation_controller(
    worktree_path: Path, manifest_path: str | Path, state_path: str | Path | None
) -> ValidationReviewController:
    from workbay_protocol.validation_contract import load_validation_manifest

    from .validation_gate_bridge import ValidationReviewController

    if state_path is None:
        git_dir = _git_stdout(worktree_path, "rev-parse", "--absolute-git-dir")
        if not git_dir:
            raise ValueError("Validation state requires a Git worktree")
        state_path = Path(git_dir) / "validation-review.json"
    return ValidationReviewController(Path(state_path), worktree_path, load_validation_manifest(Path(manifest_path)))


def evaluate_offload_validation_gate(
    *,
    worktree_path: Path,
    commit_sha: str,
    operation_id: str,
    changed_paths: Sequence[str] | None = None,
    cycle_start_sha: str | None = None,
    validation_manifest_path: str | Path | None = None,
    validation_state_path: str | Path | None = None,
    deadline_monotonic: float | None = None,
) -> ValidationGateResult | None:
    """Submit the candidate using the operation ID issued before execution."""
    if validation_manifest_path is None:
        return None
    from .review_cycle_dispatch import _validation_gate_refusal, dispatch_with_validation_gate

    try:
        controller = _offload_validation_controller(worktree_path, validation_manifest_path, validation_state_path)
    except (OSError, ValueError, RuntimeError):
        return _validation_gate_refusal("validation_configuration_unavailable", operation_id)
    return dispatch_with_validation_gate(
        controller=controller,
        commit_sha=commit_sha,
        operation_id=operation_id,
        changed_paths=changed_paths,
        cycle_start_sha=cycle_start_sha,
        deadline_monotonic=deadline_monotonic,
    )


def _validation_counterexample(review_output: dict[str, Any]) -> ExecutableCounterexample | None:
    from .review_loop_fsm import ExecutableCounterexample

    evidence = review_output.get("counterexample")
    if isinstance(evidence, ExecutableCounterexample):
        return evidence
    if isinstance(evidence, dict):
        command = evidence.get("argv", evidence.get("command"))
        exit_code = evidence.get("exit_code")
    else:
        command = review_output.get("counterexample_command")
        exit_code = review_output.get("counterexample_exit_code")
    if isinstance(command, str):
        try:
            command = shlex.split(command)
        except ValueError:
            command = None
    if type(exit_code) is int and isinstance(command, (list, tuple)) and all(isinstance(arg, str) for arg in command):
        return ExecutableCounterexample(tuple(command), exit_code)

    attribution = review_output.get("attribution_evidence")
    if not isinstance(attribution, list):
        return None
    for row in attribution:
        if not isinstance(row, dict):
            continue
        node_id = row.get("node_id")
        merge_exit = row.get("merge_exit")
        baseline_exit = row.get("baseline_exit")
        # The ratchet records pytest exit 1 for a reproduced test failure.
        if (
            isinstance(node_id, str)
            and node_id.strip()
            and type(merge_exit) is int
            and merge_exit == 1
            and type(baseline_exit) is int
            and baseline_exit == 0
        ):
            return ExecutableCounterexample(
                (sys.executable, "-m", "pytest", "-n0", "-q", "-p", "no:cacheprovider", node_id), merge_exit
            )
    return None


def _with_detached_fence(
    payload: dict[str, Any],
    detached_job_id: str | None,
    detached_job_attempt: int | None,
) -> dict[str, Any]:
    """Attach the active detached job fence when a running pass publication omits it."""
    if (
        detached_job_id is not None
        and detached_job_attempt is not None
        and payload.get("job_id") is None
        and payload.get("attempt") is None
    ):
        return {**payload, "job_id": detached_job_id, "attempt": detached_job_attempt}
    return payload


def _requested_route_kwargs(prepare_fn: Any, *, backend: object, model: object, effort: object) -> dict:
    """The already-resolved in-memory route for a fresh managed ``prepare`` (P2-R2-01).

    Passed only when the installed ``review_cycle_dispatch.prepare`` accepts
    ``requested_route``, so this stays compatible before and after the
    elastic-routes lane lands. The route is the one this engine resolved
    before ``_publish_running_state``; nothing is re-resolved here ([ARCH-13]).
    """
    import inspect

    try:
        parameters = inspect.signature(prepare_fn).parameters
    except (TypeError, ValueError):
        return {}
    if "requested_route" not in parameters:
        return {}
    if not all(isinstance(value, str) and value for value in (backend, model)):
        # R2-10: never a partial route; an absent route is genuinely absent.
        return {"requested_route": None}
    return {"requested_route": {"backend": backend, "model": model, "effort": effort}}


_EFFORT_POLICIES = frozenset({"auto", "inherit", ""})


def _concrete_turn_effort(
    *,
    backend: str,
    model: str | None,
    requested: object,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
) -> str | None:
    """The concrete turn effort an effort *policy* resolves to, before reservation.

    T2-06 (ARCH-13): a managed v2 ``prepare(requested_route=...)`` reserves a
    concrete route, so the policies ``"auto"`` and ``"inherit"`` are resolved
    here exactly once and the same concrete value is executed. ``"auto"`` uses
    the shared first-cycle auto resolver; ``"inherit"`` uses the curated
    profile/model default. An explicit effort is kept. ``None`` means no
    concrete default is known for this model: the caller keeps the policy and
    the reservation refuses it before any execution (fail-closed).
    """
    from workbay_protocol.reasoning_effort import validate_reasoning_effort

    from ._env import resolve_auto_reasoning_effort
    from .effort_policy import default_effort_for_model

    try:
        normalized = validate_reasoning_effort(requested) if isinstance(requested, str) else None
    except ValueError:
        return None
    normalized = normalized or "inherit"
    if normalized not in _EFFORT_POLICIES:
        return normalized
    if normalized == "auto":
        effort, _reasons = resolve_auto_reasoning_effort(
            orchestrator_root=Path(orchestrator_root),
            task_ref=task_ref,
            lane_id=lane_id,
            requested="auto",
            cycle=0,
            prompt_override=None,
        )
        if effort:
            return effort
    return default_effort_for_model(backend, model or "")


def _short_branch_name(value: Any) -> str | None:
    if not isinstance(value, str) or not value:
        return None
    return value[len("refs/heads/") :] if value.startswith("refs/heads/") else value


def _authenticate_detached_completion_receipt(
    worktree_path: Path,
    cycle_id: str,
    *,
    cycle_branch: str,
    kind: str,
    task_ref: str,
    lane_id: str,
    pass_id: str,
    accepted: Mapping[str, Any],
    job_record: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Authenticate the reservation a detached completion settles, without re-admitting it.

    Completion consumes the begin phase's already-reserved receipt. Re-running
    new-dispatch holder admission (``canonical_subject``) would find this very
    receipt as an overlapping holder on any branch with unlanded commits and
    refuse against itself, stranding the paid result and the reservation
    (decision 53775). Instead every binding the receipt froze at reservation is
    re-checked against the live worktree and the pass/job records; any missing,
    corrupt or disagreeing field fails closed. Canon v0.31.1 [SECD-05] Fail-safe
    defaults (Security Engineering); [DATA-14].
    """
    from .review_cycle_dispatch import _receipt_path  # noqa: PLC0415

    path = _receipt_path(Path(worktree_path), cycle_id)
    if not path.is_file():
        raise ValueError("review_cycle_completion_receipt_missing")
    receipt = json.loads(path.read_text())
    if not isinstance(receipt, dict):
        raise ValueError("review_cycle_completion_receipt_invalid")
    identity = receipt.get("identity")
    decision = receipt.get("decision")
    if (
        not isinstance(identity, dict)
        or identity.get("dispatch_id") != cycle_id
        or not isinstance(identity.get("subject_branch"), str)
        or not identity["subject_branch"]
        or identity.get("kind") != kind
    ):
        raise ValueError("review_cycle_completion_receipt_invalid")
    if (
        receipt.get("settlement_owner") != "engine"
        or not isinstance(decision, dict)
        or decision.get("status") != "reserved"
    ):
        raise ValueError("review_cycle_completion_receipt_unowned")
    subject = identity["subject_branch"]

    # Branch binding: the live checkout must still be the branch the receipt
    # reserved from. Every recorded source spelling must agree; with no source
    # recorded (a bare legacy reservation) the subject itself is the branch.
    branch = _short_branch_name(cycle_branch)
    managed_source = receipt.get("managed_source")
    if managed_source is not None and not isinstance(managed_source, dict):
        raise ValueError("review_cycle_completion_receipt_invalid")
    recorded_branches = [
        value
        for value in (
            receipt.get("source_branch"),
            managed_source.get("branch") if isinstance(managed_source, dict) else None,
        )
        if value is not None
    ]
    spec = job_record.get("spec") if isinstance(job_record, Mapping) else None
    if isinstance(spec, Mapping) and spec.get("branch") is not None:
        recorded_branches.append(spec.get("branch"))
    if not recorded_branches:
        recorded_branches = [subject]
    if branch is None or any(_short_branch_name(value) != branch for value in recorded_branches):
        raise ValueError("review_cycle_completion_subject_mismatch")
    # A subject already published for this pass must be the receipt's subject.
    recorded_subject = accepted.get("review_cycle_subject_branch")
    if isinstance(recorded_subject, str) and recorded_subject and recorded_subject != subject:
        raise ValueError("review_cycle_completion_subject_mismatch")

    # Identity binding: host-frozen managed identity, when present, must name
    # exactly this task, lane, pass and worktree.
    managed = receipt.get("managed_identity")
    if managed is not None:
        if not isinstance(managed, dict):
            raise ValueError("review_cycle_completion_identity_mismatch")
        expected = {"task_ref": task_ref, "lane_id": lane_id, "pass_id": pass_id}
        if any(key in managed and managed[key] != value for key, value in expected.items()):
            raise ValueError("review_cycle_completion_identity_mismatch")
        if "worktree_path" in managed:
            recorded_worktree = managed["worktree_path"]
            if not isinstance(recorded_worktree, str) or not recorded_worktree:
                raise ValueError("review_cycle_completion_identity_mismatch")
            if str(Path(recorded_worktree).resolve()) != str(Path(worktree_path).resolve()):
                raise ValueError("review_cycle_completion_identity_mismatch")
    recorded_dispatch = accepted.get("review_cycle_dispatch_id")
    if isinstance(recorded_dispatch, str) and recorded_dispatch and recorded_dispatch != cycle_id:
        raise ValueError("review_cycle_completion_identity_mismatch")
    return receipt


def run_offload_pass_engine(
    *,
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    session: str,
    worktree_path: Path,
    backend: str,
    model: str | None = None,
    reasoning_effort: str = "inherit",
    speed: str | None = None,
    tier: str | None = None,
    token_budget: int,
    timeout_seconds: float,
    max_review_cycles: int = 2,
    turn_timeout_seconds: float | None = None,
    grok_max_turns: int | None = None,
    session_mode: str = "fresh_turn",
    dry_run: bool = False,
    pass_id: str | None = None,
    state_dir: Path | None = None,
    test_cmd: str | None = None,
    dispatch_discovery: Any = None,
    capability_receipt_id: str | None = None,
    capability_config_digest: str | None = None,
    dispatch_id: str | None = None,
    detached_completion_job_id: str | None = None,
    detached_completion_start_head: str | None = None,
    canon_proposal_path: str | None = None,
    native_validation_config: Path | str | None = None,
    native_validation_digest: str | None = None,
    validation_manifest_path: str | Path | None = None,
    validation_state_path: str | Path | None = None,
    progress_callback: Callable[..., None] | None = None,
) -> dict[str, Any]:
    # bool is a subclass of int; token_budget=True would pass isinstance(_, int) and
    # run a pass with an effective budget of 1 token. Reject it explicitly.
    if isinstance(token_budget, bool) or not isinstance(token_budget, int) or token_budget <= 0:
        raise ValueError("token_budget must be a positive integer (mandatory, fail-closed).")
    if timeout_seconds is None or timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive (mandatory bounded wait).")
    if turn_timeout_seconds is not None and turn_timeout_seconds > timeout_seconds:
        raise ValueError("turn_timeout_seconds must not exceed the pass timeout_seconds.")
    if isinstance(max_review_cycles, bool) or not isinstance(max_review_cycles, int) or max_review_cycles < 1:
        raise ValueError("max_review_cycles must be a positive integer (>=1).")
    if tier is not None and tier not in ("junior", "senior"):
        raise ValueError("tier must be 'junior' or 'senior'.")

    from .adapters import remote_exec  # noqa: PLC0415
    from .remote_exec_mode import (
        ACTIVE_REMOTE_EXEC_SELECTION,
        RemoteExecModeError,
        resolve_remote_exec_mode,
    )

    pre_mode_state_dir = Path(state_dir) if state_dir is not None else Path(orchestrator_root) / ".task-state"
    if not dry_run:
        try:
            from . import state_reclaimer_n3

            tick = state_reclaimer_n3.maintenance_tick(
                Path(orchestrator_root).absolute(),
                pre_mode_state_dir.absolute(),
                active_locks=[f"worker-{lane_id}.lock"],
            )
            if tick.get("reason") in ("failed", "unavailable"):
                logger.warning("State retention tick unavailable: %s", tick["reason"])
        except Exception:
            logger.exception("State retention tick failed")
    existing_pass_for_mode: dict[str, Any] | None = None
    if pass_id is not None or detached_completion_job_id is not None:
        try:
            existing_pass_for_mode = read_pass_state(pre_mode_state_dir, pass_id or "") if pass_id else None
        except OSError:
            existing_pass_for_mode = None
    existing_job_id = detached_completion_job_id or (
        existing_pass_for_mode.get("job_id")
        if isinstance(existing_pass_for_mode, dict) and isinstance(existing_pass_for_mode.get("job_id"), str)
        else None
    )
    mode_selection = None
    if isinstance(existing_job_id, str) and existing_job_id:
        try:
            existing_job_record = remote_exec._lookup_persisted_job_record(pre_mode_state_dir, existing_job_id)
        except (OSError, RemoteJobLedgerError):
            existing_job_record = None
        if existing_job_record is not None or isinstance(existing_pass_for_mode, dict):
            persisted_selection, persisted_err = remote_exec.resolve_persisted_remote_exec_selection(
                existing_job_record,
                existing_pass_for_mode,
                expected_job_id=existing_job_id,
                backend_id=backend,
                repo_root=orchestrator_root,
            )
            if persisted_err is not None:
                return {
                    "ok": False,
                    "terminal": False,
                    "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                    "reason": persisted_err,
                    "failure_reason": persisted_err,
                    "error": "persisted job record has no submit-time remote_exec_mode stamp or bound submit evidence",
                    "task_ref": task_ref,
                    "lane_id": lane_id,
                    "pass_id": pass_id,
                    "job_id": existing_job_id,
                    "typed_outcome": True,
                }
            mode_selection = persisted_selection
    elif (
        isinstance(existing_pass_for_mode, dict)
        and existing_pass_for_mode.get("status") == "running"
        and existing_pass_for_mode.get("remote_exec_selection") is not None
    ):
        persisted_selection, persisted_err = remote_exec.resolve_persisted_remote_exec_selection(
            None,
            existing_pass_for_mode,
            expected_job_id=None,
            backend_id=backend,
            repo_root=orchestrator_root,
        )
        if persisted_err is None and persisted_selection is not None:
            mode_selection = persisted_selection

    if mode_selection is None:
        try:
            mode_selection = resolve_remote_exec_mode(backend, repo_root=orchestrator_root)
        except RemoteExecModeError as exc:
            return {
                "ok": False,
                "outcome": "dispatch_refused",
                "reason": exc.code,
                "failure_reason": exc.code,
                "error": str(exc),
                "task_ref": task_ref,
                "lane_id": lane_id,
                "pass_id": pass_id,
                "typed_outcome": True,
            }
    remote_exec_selection = mode_selection.to_mapping()

    if dry_run:
        from .nonexecution_history import preview_pass

        return preview_pass(
            orchestrator_root=orchestrator_root,
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=worktree_path,
            pass_id=pass_id or str(uuid.uuid4()),
            state_dir=Path(state_dir) if state_dir is not None else Path(orchestrator_root) / ".task-state",
            request=dict(
                backend=backend,
                model=model,
                reasoning_effort=reasoning_effort,
                speed=speed,
                tier=tier,
                token_budget=token_budget,
                timeout_seconds=timeout_seconds,
                max_review_cycles=max_review_cycles,
                turn_timeout_seconds=turn_timeout_seconds,
                grok_max_turns=grok_max_turns,
                session=session,
                session_mode=session_mode,
                test_cmd=test_cmd,
                canon_proposal_path=canon_proposal_path,
            ),
        )

    started = time.monotonic()
    # Freeze the public coordinator configuration into completion custody
    # before dispatch, including detached begin/complete on different processes.
    from .native_validation import select_request_pair

    native_validation_config, native_validation_digest = select_request_pair(
        native_validation_config, native_validation_digest
    )
    deadline = started + float(timeout_seconds)
    completion_deadline = _ACTIVE_COMPLETION_DEADLINE.get()
    if completion_deadline is not None:
        deadline = min(deadline, completion_deadline)
    wd = _worker_daemon_module()
    resolved_pass_id = pass_id or str(uuid.uuid4())
    from workbay_handoff_mcp.shared_schema import _get_db_connection as guidance_db_connection  # noqa: PLC0415

    guidance_message_ids: list[int] = []
    guidance_report_ids: list[int] = []
    guidance_snapshot_error: str | None = None
    guidance_snapshot_reason = "pass_snapshot_failed"
    guidance_receipt: dict[str, Any] | None = None

    from .offload_pass_recovery import OffloadProductionHistory

    production_history = OffloadProductionHistory(
        task_ref=task_ref, lane_id=lane_id, pass_id=resolved_pass_id, job_id=detached_completion_job_id
    )
    from .pass_outcome_class import remote_pre_model_refusal_reason
    from .review_cycle_dispatch import (
        ACTIVE_DISPATCH,
        SubjectAmbiguous,
        SubjectResolutionHeld,
        SubjectScopeUnauthenticated,
        _validation_gate_refusal,
        prepare,
        settle_actual,
        settle_review_with_validation_gate,
        subject_resolution_details,
    )
    from .review_loop_fsm import ReviewLoopDispatch

    validation_controller: ValidationReviewController | None = None
    validation_operation_id: str | None = None
    validation_gate: ValidationGateResult | None = None
    validation_review_disposition: str | None = None
    validation_review_reason: str | None = None
    review_cycle_receipt = None
    review_cycle_context_token = None
    # Write-ahead native pre-model proof failures, consumed by _finish as an
    # evidence hold (never as a refusal or a silent charge).
    review_cycle_evidence: dict[str, str] = {}

    pass_started_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    # Writer (this engine) and reader (await_offload_pass) must share one state_dir;
    # deriving it from orchestrator_root here while the reader uses RuntimeConfig
    # .state_dir is a split-brain (recovery reads a directory nothing was written to).
    resolved_state_dir = Path(state_dir) if state_dir is not None else Path(orchestrator_root) / ".task-state"
    previous_production_result = (read_pass_state(resolved_state_dir, resolved_pass_id) or {}).get("result")
    detached_begin = mode_selection.mode == "detached" and backend.endswith("-remote")
    detached_job_id: str | None = None
    detached_job_attempt: int | None = None
    detached_completion_record: dict[str, Any] | None = None
    detached_review_gate = False
    # Non-empty once a busy lane fence deferred a submitted job's running
    # publication; its pending receipt is then built without re-publishing.
    detached_publication_deferred: list[str] = []
    # Capture once, before execute can consume the brief or a newer dispatch arrives.
    try:
        original_dispatch_id = _open_dispatch_id(task_ref, lane_id)
    except (OSError, sqlite3.Error):
        original_dispatch_id = None  # Explicitly unknown; dispatch rearming still requires an ID.
    # Bind once before the first immutable source-bearing publication.
    # Detached completion must retain its authenticated dispatch baseline;
    # an unbound legacy completion cannot acquire identity from current HEAD.
    start_head_ref: str | None = detached_completion_start_head
    if start_head_ref is None and detached_completion_job_id is None:
        try:
            start_head_ref = _git_stdout(Path(worktree_path), "rev-parse", "HEAD", deadline=deadline) or None
        except (OSError, RuntimeError, TypeError, ValueError):
            start_head_ref = None  # Early errors remain explicitly unbound.
    rescue_identity: dict[str, Any] = {
        "remote_exec_selection": remote_exec_selection,
        "orchestrator_root": str(orchestrator_root),
        "started_at": pass_started_at,
        "dispatch_id": original_dispatch_id,
        "agent_stream_path": None,
        "worktree_path": str(worktree_path),
        "backend": backend,
        "model": model,
        "reasoning_effort": reasoning_effort,
        "completion_config": {
            "backend": backend,
            "model": model,
            "reasoning_effort": reasoning_effort,
            "speed": speed,
            "tier": tier,
            "token_budget": token_budget,
            "timeout_seconds": timeout_seconds,
            "max_review_cycles": max_review_cycles,
            "turn_timeout_seconds": turn_timeout_seconds,
            "session_mode": session_mode,
            "dry_run": dry_run,
            "pass_id": resolved_pass_id,
            "grok_max_turns": grok_max_turns,
            "test_cmd": test_cmd,
            "capability_receipt_id": capability_receipt_id,
            "capability_config_digest": capability_config_digest,
            "dispatch_id": dispatch_id,
            "start_head_ref": start_head_ref,
            "native_validation_config": (
                str(native_validation_config)
                if isinstance(native_validation_config, Path)
                else native_validation_config
            ),
            "native_validation_digest": native_validation_digest,
        },
    }
    pass_sweep_state: dict[str, Any] = {"terminal_durable": False, "trigger": None}
    # Durable authority this callback accepted at its first source-bearing
    # publication. Engine rewrites never change these fields.
    try:
        accepted = (
            read_pass_state(
                resolved_state_dir,
                resolved_pass_id,
                strict=pass_id is not None and detached_completion_job_id is None,
            )
            or {}
        )
    except PassStateUnreadable as exc:
        return exc.hold()
    if "queue_intent" in accepted and detached_completion_job_id is None:
        from .offload_queue_intent import owns_claim

        if not owns_claim(resolved_state_dir, resolved_pass_id, accepted.get("queue_claim")):
            return {
                "ok": False,
                "outcome": "dispatch_refused",
                "reason": "offload_queue_claim_required",
                "pass_id": resolved_pass_id,
                "task_ref": task_ref,
                "lane_id": lane_id,
            }
    if detached_completion_job_id is None:
        # Freeze the inputs before worker execution can append another ask/report.
        # Failure leaves the snapshot unknown, never an apparently empty success.
        try:
            guidance_message_ids, guidance_report_ids = _select_pass_guidance_snapshot(task_ref, lane_id)
        except Exception as exc:  # noqa: BLE001 — preserve the pass, withhold consumption
            guidance_snapshot_error = f"{type(exc).__name__}: {exc}"
        # Written ahead of the worker: every running publication carries it, the
        # first one (before submission) wins, and later rewrites keep it.
        rescue_identity["guidance_snapshot"] = {
            "message_ids": guidance_message_ids,
            "report_ids": guidance_report_ids,
            "error": guidance_snapshot_error,
        }
    else:
        # Completion and its crash replay read the begin's note, never the queues.
        # A pass with no such note consumes nothing: unknown, not empty. [RES-17][CAL-02]
        durable_snapshot = _durable_pass_guidance_snapshot(accepted)
        if durable_snapshot is None:
            guidance_snapshot_reason = "pass_snapshot_missing"
            guidance_snapshot_error = "the pending pass record has no well-formed begin snapshot"
        else:
            guidance_message_ids = durable_snapshot["message_ids"]
            guidance_report_ids = durable_snapshot["report_ids"]
            guidance_snapshot_error = durable_snapshot["error"]
        guidance_receipt = _durable_guidance_receipt(accepted)
    if accepted:
        from .nonexecution_history import authenticated_nonexecution

        if authenticated_nonexecution(
            Path(worktree_path),
            resolved_state_dir,
            resolved_pass_id,
            _pass_state_path(resolved_state_dir, resolved_pass_id).read_bytes(),
        ):
            return {
                "ok": False,
                "outcome": "dispatch_refused",
                "reason": "nonexecution_recovered_identity",
                "pass_id": resolved_pass_id,
                "task_ref": task_ref,
                "lane_id": lane_id,
            }
    # Only this invocation's pre-exposure control flow may produce a constructor
    # receipt. Existing execution/unknown records cannot acquire that authority.
    constructor_only = not any(
        accepted.get(key)
        for key in (
            "completion_config",
            "branch",
            "job_id",
            "agent_stream_path",
            "review_cycle_dispatch_id",
            "progress",
        )
    )
    if detached_completion_job_id is None and _terminal_review_cycle_publication(accepted):
        # Same-ID retry of a consumed reservation, in EVERY mode (attached or
        # detached begin) and before the WorkerLock or any other mode-specific
        # lock/error path: write_pass_state declined the new acceptance, so the
        # first publication's token is never borrowed and the engine answers
        # read-only before any publication, reservation, lock or remote contact
        # (DATA-14, GRPH-14, AGT-21). A pending detached job is not terminal and
        # still completes through ``detached_completion_job_id``.
        refusal = _terminal_review_cycle_refusal(accepted, pass_id=resolved_pass_id)
        if accepted.get("task_ref") == task_ref and accepted.get("lane_id") == lane_id:
            # The consumed reservation and first publication stay intact; only the
            # original production operation is reconciled (NPROD-OFFLOAD-REMOTE-RECOVERY-01).
            view = _terminal_production_view(
                accepted["result"],
                task_ref=task_ref,
                lane_id=lane_id,
                pass_id=resolved_pass_id,
                job_id=accepted.get("job_id"),
            )
            if (view.get("production_history") or {}).get("state") in {"pending", "settled"}:
                for key in ("production_history", "production_history_unavailable"):
                    if key in view:
                        refusal[key] = view[key]
        return refusal
    publication_authority: dict[str, Any] = {
        "invocation_token": accepted.get("invocation_token"),
        "orchestrator_root": (
            accepted.get("orchestrator_root")
            if constructor_only
            else accepted.get("orchestrator_root") or str(orchestrator_root)
        ),
    }
    checkpoints: list[str] = []
    # ``checkpoints`` records implementation checkpoint commits only. Review
    # lanes deliberately leave their product uncommitted, so retirement paths
    # need a separate signal for any durable output they must reason about.
    durable_output = False
    verified_gate_evidence: dict[str, Any] | None = None
    dispatch_gate_warnings: list[str] = []
    run_ctx: Any = None
    budget_exhausted = False
    review_defer_reason: str | None = None
    review_defer_retries: int | None = None
    producer_question_count = 0

    # Token-governance mode, resolved once (internal).
    # A backend that emits token telemetry is governed by token_budget; one that
    # does not (grok-cli) is governed by the deadline + turn bounds, and the
    # downgrade is surfaced in every result payload so it is never silent.
    from workbay_orchestrator_mcp.orchestration.backend_registry import (  # noqa: PLC0415
        backend_supports_token_telemetry,
    )

    token_telemetry_supported = backend_supports_token_telemetry(backend)
    token_governance: dict[str, Any] = {
        "mode": "token_budget" if token_telemetry_supported else "degraded_turn_time",
        "enforced_by": "token_budget" if token_telemetry_supported else "turn_time_bounds",
        "token_telemetry": token_telemetry_supported,
    }

    def _live_token_telemetry_supported() -> bool:
        """Re-read telemetry support from the backend the pass is actually on.

        ``token_telemetry_supported`` is captured at dispatch. Execute may
        mutate ``run_ctx.backend`` via MCP_BACKEND_OVERRIDE; the payload
        path already re-resolves, and the governor gates must too.
        """
        live_backend = getattr(run_ctx, "backend", None) if run_ctx is not None else None
        if live_backend:
            return backend_supports_token_telemetry(str(live_backend))
        return token_telemetry_supported

    def _require_publication_authority() -> None:
        """Refuse once this callback's accepted durable authority has changed.

        A plain file read: no lease or write lock is held across execution.
        """
        durable = read_pass_state(resolved_state_dir, resolved_pass_id) or {}
        changed = [key for key, value in publication_authority.items() if durable.get(key) != value]
        if changed:
            raise _PassAuthorityChanged(changed)

    def _publish_running_state(payload: dict[str, Any]) -> None:
        if constructor_only and review_cycle_receipt is None and not production_history.access_started:
            return
        payload = _with_detached_fence(payload, detached_job_id, detached_job_attempt)
        # The accepted token must reach the locked comparison at every write;
        # an earlier authority read cannot protect a later publication.
        if not write_pass_state(
            resolved_state_dir,
            resolved_pass_id,
            payload,
            expected_invocation_token=publication_authority["invocation_token"],
        ):
            raise _PassAuthorityChanged(("invocation_token",))
        publication_authority["orchestrator_root"] = payload.get("orchestrator_root")

    _unset_model_call_boundary = object()

    def _persist_running_progress(*, model_call_in_flight: Any = _unset_model_call_boundary) -> None:
        """Write the latest question and observed-token progress before advancing."""

        if dry_run or run_ctx is None:
            return
        previous = read_pass_state(resolved_state_dir, resolved_pass_id) or {}
        previous_progress = previous.get("progress")
        progress = dict(previous_progress) if isinstance(previous_progress, dict) else {}
        telemetry_supported = _live_token_telemetry_supported()
        try:
            cumulative_tokens = max(0, int(getattr(run_ctx, "cumulative_tokens", 0) or 0))
        except (TypeError, ValueError):
            cumulative_tokens = 0
        tokens_observed = progress.get("tokens_observed") is True
        if telemetry_supported and cumulative_tokens > 0:
            tokens_observed = True
        live_backend = str(getattr(run_ctx, "backend", None) or backend)
        progress.update(
            {
                "producer_question_count": max(0, int(producer_question_count)),
                "token_budget": token_budget,
                "token_telemetry_supported": telemetry_supported,
                "tokens_observed": tokens_observed,
                "observed_tokens": cumulative_tokens if tokens_observed else None,
                "backend": live_backend,
            }
        )
        if model_call_in_flight is not _unset_model_call_boundary:
            progress["model_call_in_flight"] = model_call_in_flight
        _publish_running_state(
            {
                **previous,
                **rescue_identity,
                "status": "running",
                "task_ref": task_ref,
                "lane_id": lane_id,
                "session": session,
                "orchestrator_root": str(orchestrator_root),
                "progress": progress,
            },
        )

    def _persist_inflight_progress_observation() -> dict[str, Any]:
        """Refresh observed usage without erasing an unfinished call boundary."""
        current = read_pass_state(resolved_state_dir, resolved_pass_id) or {}
        progress_value = current.get("progress")
        progress = dict(progress_value) if isinstance(progress_value, dict) else {}
        if isinstance(progress.get("model_call_in_flight"), dict) and run_ctx is not None:
            # An exception can occur after the worker has updated its local usage
            # counter. Persist that lower bound while retaining the write-ahead
            # marker that says the call did not return successfully.
            _persist_running_progress()
            current = read_pass_state(resolved_state_dir, resolved_pass_id) or {}
            progress_value = current.get("progress")
            progress = dict(progress_value) if isinstance(progress_value, dict) else {}
        return progress

    # Capture discovery once at pass start (preflight's cached result when warm)
    # and thread that object into every outcome receipt. Re-resolving after
    # MODEL_DISCOVERY_TTL_S would drop a failed-probe warning and can disagree
    # with the weights that actually ran.
    captured_discovery = capture_pass_model_discovery(backend, discovery=dispatch_discovery)
    persisted_escalation_history: dict[str, Any] = {
        "turns": 0,
        "rounds": 0,
        "tokens": 0,
        "tokens_complete": True,
        "escalated_from": None,
        "pass_ids": [],
        "history_complete": None,
        "doubtful_pass_ids": [],
        "abandoned_pass_ids": [],
    }
    pass_process_ran = False
    pass_routing_effective: dict[str, Any] | None = None
    pass_originating_routing: dict[str, Any] | None = None
    pass_observed_model: str | None = None
    pass_routing_history: list[dict[str, Any]] = []

    def _build_tokens_payload(run_ctx: Any) -> dict[str, Any]:
        return _build_token_telemetry_payload(
            run_ctx,
            backend=backend,
            lane_id=lane_id,
            token_budget=token_budget,
            token_telemetry_supported=token_telemetry_supported,
        )

    def _compute_commit_landed(*, since: str | None = None) -> bool:
        """True when HEAD advanced since ``since``, or since pass start if omitted.

        Pass-scoped (default) is for the outcome payload. The post-turn budget
        gate must pass this cycle's pre-execute HEAD so an earlier cycle's
        commit cannot mint ``completed_unreviewed`` for a turn that landed
        nothing.
        """
        baseline = start_head_ref if since is None else since
        if since is None and checkpoints:
            return True
        if not baseline:
            return False
        try:
            head = _git_stdout(Path(worktree_path), "rev-parse", "HEAD")
        except (OSError, RuntimeError, TypeError, ValueError):
            return False
        return bool(head) and head != baseline

    def _capture_agent_stream() -> None:
        # remote_exec attributes the spool via raw_payload.result_path. Read it
        # even on execute's early-return/exception paths, before terminal publish.
        final_path = getattr(run_ctx, "final_result_path", None)
        if not final_path:
            return
        try:
            probe = wd._load_result(Path(final_path))
        except (OSError, ValueError, RuntimeError):
            return
        raw = probe.get("raw_payload") if isinstance(probe, dict) else None
        result_path = raw.get("result_path") if isinstance(raw, dict) else None
        if isinstance(result_path, str) and result_path:
            rescue_identity["agent_stream_path"] = str(Path(result_path).with_name("agent-stream.jsonl"))

    def _payload(
        outcome: str,
        *,
        run_ctx: Any = None,
        error: str | None = None,
        slice_closure: dict[str, Any] | None = None,
        self_verify: dict[str, Any] | None = None,
        post_review_gate: dict[str, Any] | None = None,
        composer_violation: dict[str, Any] | None = None,
        continuation_dispatch_id: str | None = None,
        failed_stage: str | None = None,
        reason: str | None = None,
        commit_landed: bool | None = None,
        review: str | None = None,
        findings: list[dict[str, Any]] | None = None,
        task_open_blockers: list[dict[str, Any]] | None = None,
        findings_scope: dict[str, Any] | None = None,
        raw_tail: str | None = None,
        receipt_turns: int | None = None,
        receipt_rounds: int | None = None,
        receipt_escalated_from: dict[str, Any] | None = None,
        receipt_prior_tokens: int = 0,
        receipt_prior_tokens_complete: bool = True,
        receipt_high_findings: int | None = None,
        job_id: str | None = None,
        attempt: int | None = None,
    ) -> dict[str, Any]:
        failed_stage = _payload_failed_stage(failed_stage)
        _capture_agent_stream()
        if outcome == OffloadOutcome.REMOTE_JOB_PENDING.value and detached_publication_deferred:
            # The submit returned, so no model call is in flight; the busy fence
            # only kept that from being published. Read, never re-publish here.
            durable_progress = (read_pass_state(resolved_state_dir, resolved_pass_id) or {}).get("progress")
            pass_progress = (
                {key: value for key, value in durable_progress.items() if key != "model_call_in_flight"}
                if isinstance(durable_progress, dict)
                else {}
            )
        else:
            pass_progress = _persist_inflight_progress_observation()
        model_call_marker = pass_progress.get("model_call_in_flight")
        model_call_incomplete_reason = None
        if isinstance(model_call_marker, dict):
            model_call_incomplete_reason = {
                "code": "model_call_failed_in_flight",
                "phase": str(model_call_marker.get("phase") or "unknown"),
                "cycle": model_call_marker.get("cycle"),
            }
        effective_effort = getattr(run_ctx, "execution_effective_effort", None)
        landed = _compute_commit_landed() if commit_landed is None else bool(commit_landed)
        result_backend = getattr(run_ctx, "backend", None) or backend
        result_model = getattr(run_ctx, "model", None) or model
        final_result = _safe_final_result(run_ctx) if run_ctx is not None else {}
        raw_result = final_result.get("raw_payload")
        raw_result = raw_result if isinstance(raw_result, dict) else {}
        routing_effective = raw_result.get("routing_effective")
        if not isinstance(routing_effective, dict):
            candidate = final_result.get("routing_effective")
            routing_effective = candidate if isinstance(candidate, dict) else None
        current_process_ran = bool(getattr(run_ctx, "current_process_ran", False))
        process_ran = pass_process_ran or current_process_ran
        if pass_process_ran:
            routing_effective = dict(pass_routing_effective) if pass_routing_effective else None
        # Omitted finalize counters are only known zero before execution. An
        # outer exception can arrive after a turn cleared its in-flight marker.
        # The independent route segments still prove its turns, not its review
        # rounds or findings; publish that evidence with explicit count doubt.
        execution_observed = (
            process_ran
            or bool(pass_routing_history)
            or bool(getattr(run_ctx, "cumulative_tokens", 0))
            or model_call_marker is not None
        )
        counts_complete = (
            all(value is not None for value in (receipt_turns, receipt_rounds, receipt_high_findings))
            or not execution_observed
        )
        if receipt_turns is None:
            receipt_turns = int(persisted_escalation_history.get("turns", 0)) + sum(
                int(segment["turns"]) for segment in pass_routing_history
            )
        if receipt_rounds is None:
            receipt_rounds = int(persisted_escalation_history.get("rounds", 0))
        if receipt_high_findings is None:
            receipt_high_findings = int(persisted_escalation_history.get("high_findings", 0))
        observed_turns = max(0, int(receipt_turns))
        if not process_ran:
            routing_effective = None
        if process_ran and routing_effective is None:
            # Local adapters do not write a remote spec.  The mutable run
            # context is nevertheless the cycle-boundary value that executed.
            routing_effective = {
                "backend": str(result_backend) if result_backend else None,
                "model": str(result_model) if result_model else None,
                "effort": (
                    effective_effort if effective_effort and effective_effort != "inherit" else reasoning_effort
                ),
                "speed": getattr(run_ctx, "speed", None),
                "tier": getattr(run_ctx, "tier", None),
            }
        effective_escalated_from = receipt_escalated_from
        if (
            effective_escalated_from is None
            and pass_originating_routing is not None
            and routing_effective is not None
            and pass_originating_routing != routing_effective
        ):
            effective_escalated_from = dict(pass_originating_routing)
        observed_model = (
            pass_observed_model if pass_process_ran else final_result.get("response_model") or final_result.get("model")
        )
        if observed_model is None and process_ran and routing_effective is not None:
            observed_model = routing_effective.get("model")
        tokens_payload = _build_tokens_payload(run_ctx)
        telemetry_gap_reason = (
            {"code": "token_telemetry_unavailable", "backend": str(result_backend)}
            if process_ran
            and model_call_incomplete_reason is None
            and tokens_payload.get("token_telemetry") is not True
            else None
        )
        accepted_output_tokens = None
        cumulative_tokens = int(getattr(run_ctx, "cumulative_tokens", 0) or 0)
        observed_tokens_lower_bound = (
            cumulative_tokens if model_call_incomplete_reason is not None and cumulative_tokens > 0 else None
        )
        total_accepted_tokens = max(0, int(receipt_prior_tokens)) + cumulative_tokens
        if (
            outcome == "handoff_ready"
            and landed
            and receipt_prior_tokens_complete
            and total_accepted_tokens > 0
            and telemetry_gap_reason is None
        ):
            accepted_output_tokens = total_accepted_tokens
        dispatch_receipt = outcome_dispatch_receipt(
            str(result_backend) if result_backend else "",
            served_model=str(observed_model) if observed_model else None,
            discovery=captured_discovery,
            process_ran=process_ran,
            routing_effective=routing_effective,
            turns=observed_turns,
            rounds=receipt_rounds,
            escalated_from=effective_escalated_from,
            accepted_output_tokens=accepted_output_tokens,
            high_finding_count=receipt_high_findings,
            observed_tokens=cumulative_tokens,
            routing_history=[
                *(dict(segment) for segment in persisted_escalation_history.get("routing_history", ())),
                *(dict(segment) for segment in pass_routing_history),
            ],
            tokens_complete=(
                receipt_prior_tokens_complete
                and model_call_incomplete_reason is None
                and counts_complete
                and telemetry_gap_reason is None
            ),
            pass_history={
                "turns": max(0, observed_turns - int(persisted_escalation_history["turns"])),
                "rounds": max(0, receipt_rounds - int(persisted_escalation_history["rounds"])),
                "high_finding_count": max(
                    0, receipt_high_findings - int(persisted_escalation_history.get("high_findings", 0))
                ),
                "routing_history": pass_routing_history,
                "counts_complete": counts_complete,
            },
        )
        if dispatch_receipt is not None:
            dispatch_receipt["remote_exec_selection"] = remote_exec_selection
            if detached_completion_job_id is not None and tokens_payload.get("usage_source") == "observed":
                dispatch_receipt["observed_tokens"] = cumulative_tokens
                if observed_model:
                    dispatch_receipt["served_model"] = str(observed_model)
        if model_call_incomplete_reason is not None:
            tokens_payload["tokens_complete"] = False
            tokens_payload["tokens_incomplete_reason"] = dict(model_call_incomplete_reason)
            if observed_tokens_lower_bound is None:
                if tokens_payload.get("token_telemetry") is True:
                    tokens_payload["cumulative_total"] = None
                if dispatch_receipt is not None:
                    dispatch_receipt.pop("observed_tokens", None)
            else:
                tokens_payload["observed_tokens_lower_bound"] = observed_tokens_lower_bound
                if dispatch_receipt is not None:
                    dispatch_receipt["observed_tokens_lower_bound"] = observed_tokens_lower_bound
            if dispatch_receipt is not None:
                dispatch_receipt["tokens_incomplete_reason"] = dict(model_call_incomplete_reason)
        elif telemetry_gap_reason is not None:
            tokens_payload["tokens_complete"] = False
            tokens_payload["tokens_incomplete_reason"] = dict(telemetry_gap_reason)
            if cumulative_tokens > 0:
                tokens_payload["observed_tokens_lower_bound"] = cumulative_tokens
                if dispatch_receipt is not None:
                    dispatch_receipt["observed_tokens_lower_bound"] = cumulative_tokens
            if dispatch_receipt is not None:
                dispatch_receipt["tokens_incomplete_reason"] = dict(telemetry_gap_reason)
        style_debt, style_advisories = _extract_style_telemetry(post_review_gate, self_verify)
        self_verify_gate = _self_verify_gate_status(self_verify if isinstance(self_verify, dict) else None)
        next_wave_records: list[dict[str, Any]] = []
        next_wave_section = ""
        try:
            from workbay_orchestrator_mcp.orchestration.style_debt import (  # noqa: PLC0415
                next_wave_style_debt,
                render_style_debt_section,
            )

            carry_forward = next_wave_style_debt(resolved_state_dir, task_ref=task_ref)
            next_wave_records = [record.to_dict() for record in carry_forward]
            next_wave_section = render_style_debt_section(carry_forward)
        except Exception as exc:  # noqa: BLE001 - carry-forward is additive telemetry
            logger.warning("style debt carry-forward unavailable for %s/%s: %s", task_ref, lane_id, exc)
        result: dict[str, Any] = {
            **rescue_identity,
            "outcome": outcome,
            # WorkBay review/result consumers require this key even on timeout,
            # needs-guidance, and early preflight terminals.
            "summary": _pass_result_summary(final_result, outcome=outcome, error=error, reason=reason),
            "pass_id": resolved_pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "backend": result_backend,
            "model": result_model,
            "reasoning_effort": (
                effective_effort if effective_effort and effective_effort != "inherit" else reasoning_effort
            ),
            "tokens": tokens_payload,
            "token_governance": token_governance,
            "checkpoint_commits": list(checkpoints),
            "production_history": dict(production_history.annotation),
            "slice_closure": slice_closure if slice_closure is not None else {"recorded": False},
            "wall_seconds": round(time.monotonic() - started, 2),
            "retry_policy": "never_in_engine; recover via a new idempotent dispatch (dispatch_id)",
            # internal: always present so the gate branches without git archaeology.
            "commit_landed": landed,
            # Dual-axis discriminators (engoutcome): always populated so a caller
            # can tell work-landed+ceremony-failed from pure error without prose.
            "work_status": _work_status_for(landed),
            "ceremony_status": _ceremony_status_for(run_ctx),
            "failed_stage": failed_stage,
            # T4: always surface worker findings (empty list when none / listing failed).
            "findings": findings if findings is not None else [],
            # ``ok`` is a lane result, not a transport receipt.  A transport
            # must never fill this hole for an unverified or non-success pass.
            "ok": _pass_ok_from_outcome_and_self_verify_gate(outcome, self_verify_gate),
            "merge_status": "merge_ready" if outcome == "handoff_ready" else "not_merge_ready",
            "producer_question_count": producer_question_count,
            "history_complete": persisted_escalation_history.get("history_complete") if counts_complete else False,
            "doubtful_pass_ids": sorted(
                set(persisted_escalation_history.get("doubtful_pass_ids", ()))
                | ({resolved_pass_id} if not counts_complete else set())
            ),
            "abandoned_pass_ids": sorted(persisted_escalation_history.get("abandoned_pass_ids", ())),
            "style_debt": style_debt,
            "style_debt_reported": style_debt is not None,
            "style_advisories": style_advisories,
            "next_wave_style_debt": next_wave_records,
            "next_wave_style_debt_section": next_wave_section,
        }
        if run_ctx is not None and getattr(run_ctx, "native_validation_result", None) is not None:
            result["native_validation"] = run_ctx.native_validation_result.as_dict() | {
                "milestone": run_ctx.native_validation_milestone,
                "milestone_error": run_ctx.native_validation_error,
            }
        if task_open_blockers is not None:
            result["task_open_blockers"] = list(task_open_blockers)
        if findings_scope is not None:
            result["findings_scope"] = dict(findings_scope)
        if job_id is not None:
            result["job_id"] = job_id
        if attempt is not None:
            result["attempt"] = attempt
        if model_call_incomplete_reason is not None:
            result["token_accounting"] = "observed" if observed_tokens_lower_bound is not None else "unknown"
        elif telemetry_gap_reason is not None:
            result["token_accounting"] = "observed" if cumulative_tokens > 0 else "unknown"
        # Preserve provisioning evidence on every receipt path, including an
        # admission refusal before execute (CARD-07 / fail-loudly).
        execute_result = _safe_final_result(run_ctx)
        if "blockers" in execute_result:
            result["blockers"] = execute_result["blockers"]
        context_blockers = getattr(run_ctx, "worker_blockers", None)
        if isinstance(context_blockers, list) and context_blockers:
            result["blockers"] = list(context_blockers)
        raw = execute_result.get("raw_payload") if isinstance(execute_result, dict) else None
        if isinstance(raw, dict):
            for key in (
                "failure_kind",
                "breaker_key",
                "retry_after_s",
                "failure_class",
                "retryable",
                "writable_roots_probe",
                "defer_reason",
            ):
                if key in raw:
                    result[key] = raw[key]
            # Remote dirty-work evidence is adapter-owned and must survive the
            # pass envelope instead of collapsing to the generic not_landed
            # status. Copy only the typed remainder fields emitted by the
            # adapter's durable local artifact boundary [DATA-13][PROV-01].
            if raw.get("work_status") == WORK_STATUS_UNCOMMITTED_SALVAGED:
                result["work_status"] = WORK_STATUS_UNCOMMITTED_SALVAGED
                for key in (
                    "uncommitted_remainder_present",
                    "uncommitted_remainder_path",
                    "uncommitted_remainder_bytes",
                ):
                    if key in raw:
                        result[key] = raw[key]
        if budget_exhausted:
            result["budget_exhausted"] = True
        if dispatch_receipt is not None:
            result["dispatch_receipt"] = dispatch_receipt
            result["resolved_model"] = dispatch_receipt.get("resolved_model")
            if dispatch_receipt.get("discovery_warning"):
                result.setdefault("warnings", [])
                if isinstance(result["warnings"], list):
                    result["warnings"].append(dispatch_receipt["discovery_warning"])
        if dispatch_gate_warnings:
            result.setdefault("warnings", [])
            if isinstance(result["warnings"], list):
                result["warnings"].extend(dispatch_gate_warnings)
        if error is not None:
            result["error"] = error
        # implementation note R9: mark a backend-internal transient error so the coordinator
        # re-dispatches mechanically instead of doing log forensics.
        if outcome == "error" and _is_backend_transient_error(error):
            result["backend_transient"] = True
        if reason is not None:
            result["reason"] = reason
        # E8FIX-A-03: surface the typed execute stop reason on every payload so
        # operators/gates can branch without re-parsing free-form error text.
        stop_reason_payload = getattr(run_ctx, "execute_stop_reason", None) if run_ctx is not None else None
        if stop_reason_payload:
            result["execute_stop_reason"] = str(stop_reason_payload)
        if self_verify is not None:
            result["self_verify"] = self_verify
            if isinstance(self_verify, dict) and "exit_code" in self_verify:
                result["self_verify_exit_code"] = self_verify.get("exit_code")
        if verified_gate_evidence is not None:
            result["verified_gate_evidence"] = dict(verified_gate_evidence)
        # Promote typed gate status so unrun vs red is readable from the pass
        # surface alone (findings 3 and 4) without parsing output_tail prose or
        # opening selfverify.json. Stamped unconditionally [PIPE-SV-01]: a pass
        # that never reached the phase reports ``not_reached`` rather than
        # omitting the key, so "unverified" is a value the surface carries
        # instead of a silence a reader has to interpret. [OBS-08]
        result["self_verify_gate"] = self_verify_gate
        if composer_violation is not None:
            result["composer_violation"] = composer_violation
        if continuation_dispatch_id is not None:
            result["continuation_dispatch_id"] = continuation_dispatch_id
        if review is not None:
            result["review"] = review
        if raw_tail is not None:
            result["raw_tail"] = raw_tail
        if landed:
            _attach_lane_commit_message_readback(result, worktree_path)
        return result

    def _finish(result: dict[str, Any]) -> dict[str, Any]:
        if validation_gate is not None:
            result.update(
                validation_gate_passed=validation_gate["validation_gate_passed"],
                validation_receipt=validation_gate["validation_receipt"],
                validation_gate_status=validation_gate["status"],
                validation_gate_reason=validation_gate["reason"],
                validation_operation_id=validation_gate["operation_id"],
            )
            if "review_dispatch_payload" in validation_gate:
                result["review_dispatch_payload"] = validation_gate["review_dispatch_payload"]
        if validation_review_disposition is not None:
            result["validation_review_disposition"] = validation_review_disposition
            if validation_review_reason is not None:
                result["validation_review_reason"] = validation_review_reason
        if constructor_only and review_cycle_receipt is None and not production_history.access_started:
            from .nonexecution_history import constructor_result

            try:
                result = constructor_result(
                    Path(worktree_path),
                    pass_id=resolved_pass_id,
                    task_ref=task_ref,
                    lane_id=lane_id,
                    request=rescue_identity["completion_config"],
                    result=result,
                    invocation_token=publication_authority["invocation_token"],
                )
            except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
                # A broken/missing authority cannot turn an early typed refusal
                # into an exception, nor authorize history exclusion. Its native
                # receipt stays explicitly doubtful in the governor.
                result = {**result, "nonexecution_evidence_error": str(exc)}
            # Compatibility for await: a terminal admission receipt contains no
            # execution constructor/source identity. The immutable mode authority
            # lives above, outside the executable-history namespace.
            write_pass_state(
                resolved_state_dir,
                resolved_pass_id,
                {"status": "done", "task_ref": task_ref, "lane_id": lane_id, "result": result},
                expected_invocation_token=publication_authority["invocation_token"],
            )
            return result
        if review_cycle_receipt is not None:
            from .review_cycle_dispatch import (
                _model_or_unknown_evidence,
                managed_refusal_evidence,
                record_native_pre_model_refusal,
            )

            cycle_final = _safe_final_result(run_ctx) if run_ctx is not None else {}
            cycle_raw = cycle_final.get("raw_payload") or {}
            cycle_result_path = cycle_raw.get("result_path") if isinstance(cycle_raw, dict) else None
            try:
                cycle_judgment = bool(
                    cycle_result_path and Path(cycle_result_path).is_file() and Path(cycle_result_path).stat().st_size
                )
            except OSError:
                cycle_judgment = True  # an unreadable producer artifact is unknown
            model_started = bool((result.get("dispatch_receipt") or {}).get("process_ran"))
            # The adapter spawned remote_agent.sh, but its review-cycle boundary
            # refused before every transport probe (typed exit 76). The spawn is
            # not model evidence. After shell exit, either its own refusal
            # proof or the host's still-unconsumed transfer proves the boundary.
            # Exit 76 alone or any model/judgment/commit fact keeps the charge.
            bridge_refused = (
                isinstance(cycle_raw, dict)
                and cycle_raw.get("failure_reason") == "review_cycle_reserve_refused"
                and cycle_raw.get("remote_agent_exit_code") == 76
                and not model_started
                and not cycle_judgment
                and not result.get("commit_landed")
                and not getattr(run_ctx, "cumulative_tokens", 0)
            )
            raw_conflict = any(
                isinstance(evidence, dict)
                and (
                    _model_or_unknown_evidence(evidence) is not None
                    or any(
                        evidence.get(key)
                        for key in ("job_id", "findings", "changed_files", "commit_landed", "merge_ready")
                    )
                )
                for evidence in (cycle_final, cycle_raw)
            )
            process_evidence = (bool(pass_process_ran) and not bridge_refused) or (
                result.get("pre_model_stop") is True and raw_conflict
            )
            actual_work = model_started or process_evidence or cycle_judgment or bool(result.get("commit_landed"))
            evidence_hold = None
            settlement_result = result
            # Actual model/judgment/commit evidence dominates and charges; only
            # then is the one positive pre-model proof reader consulted, for
            # both the adapter constructor and native host phases (history).
            if not actual_work:
                try:
                    if getattr(run_ctx, "adapter_refusal_evidence_error", None):
                        raise ValueError(run_ctx.adapter_refusal_evidence_error)
                    if review_cycle_evidence.get("error"):
                        raise ValueError(review_cycle_evidence["error"])
                    if isinstance(cycle_raw, dict) and cycle_raw.get("native_pre_model_refusal_error"):
                        raise ValueError("native_constructor_refusal_unrecorded")
                    refusal = managed_refusal_evidence(Path(worktree_path), review_cycle_receipt)
                    if refusal is None and bridge_refused and not raw_conflict:
                        record_native_pre_model_refusal(Path(worktree_path), phase="shell_transfer_unconsumed")
                        refusal = managed_refusal_evidence(Path(worktree_path), review_cycle_receipt)
                    if refusal is not None and refusal.get("phase") == "constructor_route":
                        raw_conflict = raw_conflict or any(
                            evidence.get("source_provenance") or evidence.get("consumed_source")
                            for evidence in (cycle_final, cycle_raw)
                            if isinstance(evidence, dict)
                        )
                    if refusal is not None and (raw_conflict or getattr(run_ctx, "cumulative_tokens", 0)):
                        # Contradictory/unknown execution defeats this proof.
                        # Ordinary admission/job outcomes without a refusal
                        # proof retain their existing settlement semantics.
                        process_evidence, refusal = True, None
                    if (
                        refusal is not None
                        and bridge_refused
                        and refusal.get("phase") not in {"shell_reserve", "shell_transfer_unconsumed"}
                    ):
                        refusal = None  # a spawned transport is forgiven only by its own bridge proof
                    if refusal is not None:
                        settlement_result = refusal
                        result["pre_dispatch_refusal"] = refusal
                        # Preserve the operator's history guidance alongside the settlement proof.
                        if (
                            refusal.get("phase") != "history"
                            or result.get("reason") != "abandoned_pass_question_count_unknown"
                        ):
                            result["worker_outcome"] = result["outcome"]
                            result["outcome"] = refusal["outcome"]
                            result["reason"] = refusal["reason"]
                    elif bridge_refused:
                        process_evidence = True  # exit 76 without positive proof stays charged
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    from .review_cycle_ledger import LedgerDecision

                    evidence_hold = LedgerDecision(
                        "ledger_hold", "adapter_refusal_evidence_unavailable", {"producer_reason": str(exc)}
                    )
            from .review_cycle_dispatch import provider_refusal_proof

            provider_refusal = None
            candidate = cycle_raw.get("provider_refusal_proof") if isinstance(cycle_raw, dict) else None
            if (
                isinstance(candidate, dict)
                and cycle_raw.get("provider_error_code") == "provider_model_refused"
                and cycle_final.get("handoff_action") == "transport_failure"
            ):
                provider_refusal = provider_refusal_proof(
                    candidate.get("_stream_path"),
                    candidate.get("_spec_path"),
                    result=candidate.get("_result"),
                    patch=candidate.get("_patch"),
                    refusal_code="provider_model_refused",
                )
                if provider_refusal != candidate:
                    provider_refusal = None
            settled = evidence_hold or settle_actual(
                Path(worktree_path),
                review_cycle_receipt["identity"],
                outcome=settlement_result["outcome"],
                model_started=model_started or process_evidence,
                judgment=cycle_judgment,
                commit_landed=bool(result.get("commit_landed")),
                refusal_reason=settlement_result.get("reason"),
                harvest=result.get("findings_harvest"),
                provider_refusal=provider_refusal,
            )
            result["review_cycle"] = {"reservation": review_cycle_receipt["decision"], "settlement": asdict(settled)}
            if isinstance(settled.row, dict) and settled.row.get("provider_refusal") is not None:
                result["round_charged"] = settled.row["round_charged"]
                result["provider_refusal"] = settled.row["provider_refusal"]
                result["retry_after_seconds"] = settled.row["provider_refusal"]["retry_after_seconds"]
            # Raw model/job/token/artifact observations live only in the
            # temporary carrier, which a failed execute never publishes and
            # normalization drops. Retain the engine's own observation in pass
            # custody so later reconciliation cannot forgive it (SECD-05).
            observed = [
                name
                for name, seen in (
                    ("raw_model_or_job", raw_conflict),
                    ("tokens", getattr(run_ctx, "cumulative_tokens", 0)),
                    ("judgment_artifact", cycle_judgment),
                )
                if seen
            ]
            if observed:
                result["review_cycle"]["observed_execution"] = observed
        # Persist the bare failure first so an advisory lookup (even a hung
        # embedding provider) cannot leave the pass `running`. Then attach
        # under a wall-clock bound and republish if the annotation landed.
        terminal_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        current_state = read_pass_state(resolved_state_dir, resolved_pass_id) or {}
        progress_value = current_state.get("progress")
        terminal_state = {
            **rescue_identity,
            "status": "done",
            "task_ref": task_ref,
            "lane_id": lane_id,
            "session": session,
            "terminal_at": terminal_at,
        }
        for key in ("job_id", "attempt"):
            if current_state.get(key) is not None:
                terminal_state[key] = current_state[key]
        if isinstance(progress_value, dict):
            # Keep the write-ahead marker visible after terminal publication so
            # receipt history can detect a call that never returned.
            terminal_state["progress"] = dict(progress_value)

        # The caller sees lineage doubt. The durable record distinguishes it
        # from uncertainty in this pass, so each fold rechecks the original source.
        inherited_history_only = False
        if result.get("history_complete") is False:
            receipt = result.get("dispatch_receipt")
            local = _pass_history_facts(receipt.get("pass_history")) if isinstance(receipt, dict) else None
            if local is not None and local[2]:
                inherited_ceiling = (
                    result.get("outcome") in _PREFLIGHT_HISTORY_OUTCOMES
                    and persisted_escalation_history.get("history_counts_complete") is True
                )
                progress = progress_value if isinstance(progress_value, dict) else {}
                pre_model_history_refusal = (
                    result.get("failed_stage") == "history"
                    and detached_completion_job_id is None
                    and not pass_process_ran
                    and not getattr(run_ctx, "current_process_ran", False)
                    and not getattr(run_ctx, "cumulative_tokens", 0)
                    and (progress_value is None or isinstance(progress_value, dict))
                    and "model_call_in_flight" not in progress
                    and progress.get("tokens_observed") is not True
                    and progress.get("observed_tokens") in (None, 0)
                    and not result.get("commit_landed")
                    and not any(local[0].values())
                    and not local[1]
                )
                inherited_history_only = inherited_ceiling or pre_model_history_refusal

        def publish_terminal() -> bool:
            stored_result = {**result, "history_complete": None} if inherited_history_only else result
            return write_pass_state(
                resolved_state_dir,
                resolved_pass_id,
                {**terminal_state, "result": stored_result},
                expected_invocation_token=publication_authority["invocation_token"],
            )

        if not publish_terminal():
            return result
        _complete_start_without_lock(resolved_state_dir, run_ctx, result)
        if result.get("reason") == "abandoned_pass_question_count_unknown":
            unknown_pass_ids = result.get("abandoned_pass_question_count_unknown_pass_ids", ())
            if isinstance(unknown_pass_ids, (list, tuple)):
                _mark_abandoned_question_count_escalated(resolved_state_dir, unknown_pass_ids)
        cumulative_tokens = int(getattr(run_ctx, "cumulative_tokens", 0) or 0)
        if detached_completion_job_id is not None and cumulative_tokens > 0:
            snapshot = getattr(run_ctx, "final_result_snapshot", None)
            reported_model = (
                (snapshot.get("response_model") or snapshot.get("model")) if isinstance(snapshot, dict) else None
            )
            _backfill_detached_submit_pass_receipts(
                state_dir=resolved_state_dir,
                job_created_at=detached_completion_record.get("created_at") if detached_completion_record else None,
                job_id=detached_completion_job_id,
                current_pass_id=resolved_pass_id,
                tokens_payload=result["tokens"],
                dispatch_receipt=result.get("dispatch_receipt"),
                observed_tokens=cumulative_tokens,
                served_model=reported_model if isinstance(reported_model, str) else None,
            )
        _finish_production_history(
            production_history,
            result,
            worktree=Path(worktree_path),
            run_ctx=run_ctx,
            job_record=detached_completion_record,
        )
        if result.get("outcome") in {"review_complete", "review_incomplete", "needs_guidance"}:
            retirement = _retire_review_lane_at_pass_end(
                repo_root=Path(orchestrator_root),
                task_ref=task_ref,
                lane_id=lane_id,
            )
            if retirement.get("reason") != "not_review_lane":
                result["review_lane_retirement"] = retirement
                result["lane_status_transition"] = retirement
                result["lane_status"] = retirement.get("status")
        pass_sweep_state["terminal_durable"] = True
        # A terminal pass is itself a sweep opportunity, even when it did not
        # land a merge. Keep the status=done write above as the commit marker:
        # the sweep must never observe a pass whose terminal record is not yet
        # durable. A merge-close caller may already have attached this result
        # to the pass payload; in that case its single trigger is authoritative.
        trigger_result = pass_sweep_state.get("trigger")
        if not isinstance(trigger_result, dict):
            trigger_result = result.get("retire_sweep_trigger")
        if not isinstance(trigger_result, dict):
            trigger_result = _trigger_background_retire_sweep(Path(orchestrator_root))
        pass_sweep_state["trigger"] = dict(trigger_result)
        result["retire_sweep_trigger"] = dict(trigger_result)
        # Drain after this pass's effects (including retirement), so terminal
        # inputs arriving during execute do not depend on a running daemon.
        try:
            from workbay_orchestrator_mcp.lanes import drain_terminal_lane_queues  # noqa: PLC0415

            drain_result = _lane_payload_dict(
                drain_terminal_lane_queues(task_ref=task_ref, limit=TERMINAL_QUEUE_DRAIN_LIMIT, dry_run=False)
            )
            if drain_result.get("ok") is not True:
                drain_result = {
                    **drain_result,
                    "ok": False,
                    "reason": "terminal_queue_drain_failed",
                    "error": str(drain_result.get("error") or "drain_terminal_lane_queues did not return ok"),
                }
        except Exception as exc:  # noqa: BLE001 — maintenance failure must not cost the pass outcome
            drain_result = {
                "ok": False,
                "reason": "terminal_queue_drain_failed",
                "error": f"{type(exc).__name__}: {exc}",
            }
        result["terminal_queue_drain"] = drain_result
        try:
            # Persist the spawn result too; the first terminal write remains
            # the ordering barrier observed by the detached sweep.
            if not publish_terminal():
                return result
        except Exception as exc:  # noqa: BLE001 — telemetry failure cannot change pass outcome
            logger.warning(
                "failed to persist terminal pass retire sweep result for %s/%s: %s",
                task_ref,
                lane_id,
                exc,
            )
        _attach_failure_prior_art(result)
        if "failure_prior_art" in result:
            publish_terminal()
        return result

    def _execute_pass() -> dict[str, Any]:
        nonlocal run_ctx, start_head_ref, budget_exhausted, persisted_escalation_history, durable_output
        nonlocal review_defer_reason, review_defer_retries
        nonlocal detached_job_id, detached_job_attempt
        nonlocal verified_gate_evidence
        nonlocal review_cycle_receipt, review_cycle_context_token
        nonlocal producer_question_count
        nonlocal pass_process_ran, pass_routing_effective, pass_originating_routing, pass_observed_model
        nonlocal validation_operation_id, validation_gate, validation_review_disposition, validation_review_reason
        # The DB decides whether this is legacy, before setup can grant source
        # access. Keep the exact projection comparison used by wave dispatch.
        from .lane_manifest import load_manifest

        production_history.job_id = detached_completion_job_id or detached_job_id
        try:
            try:
                manifest = load_manifest(task_ref, orchestrator_root=str(orchestrator_root))
            except FileNotFoundError:
                manifest = {}
            ref = manifest.get("lanes", {}).get(lane_id, {}).get("production_admission_ref")
            production_history.open(ref)
        except Exception as exc:  # noqa: BLE001 — never continue past an unreadable lookup/projection
            production_history.unavailable("production_admission_unreadable", exc, hold=True)
        if not production_history.hold and production_history.admission is not None:
            try:
                old_oid = _git_stdout(Path(worktree_path), "rev-parse", "HEAD", deadline=deadline)
                old_tree = _git_stdout(Path(worktree_path), "rev-parse", "HEAD^{tree}", deadline=deadline)
                old_ref = _git_stdout(Path(worktree_path), "symbolic-ref", "-q", "HEAD", deadline=deadline)
                if not old_oid or not old_tree:
                    raise RuntimeError("pre-access Git identity unavailable")
                production_history.prepare(
                    {
                        "pass_id": resolved_pass_id,
                        "source_reservation": {
                            "pass_id": resolved_pass_id,
                            "job_id": production_history.job_id,
                            "dispatch_id": dispatch_id or original_dispatch_id,
                            "repository": str(worktree_path),
                        },
                        "expected_old_ref": old_ref or "HEAD",
                        "expected_old_oid": old_oid,
                        "expected_old_tree": old_tree,
                        "worker_source_access_started": False,
                    }
                )
            except Exception as exc:  # noqa: BLE001 — no prepare, no execute
                production_history.unavailable("production_history_unavailable", exc, hold=True)
        if production_history.hold:
            return _payload("dispatch_refused", reason=production_history.annotation["reason"])
        if production_history.resuming and detached_completion_job_id is None:
            try:
                checkpoints.extend(_recover_production_checkpoints(production_history, Path(worktree_path)))
                durable_output = bool(checkpoints)
                if isinstance(previous_production_result, dict):
                    previous_history = previous_production_result.get("production_history", {})
                    if previous_history.get("state") in {"pending", "settled"}:
                        return dict(previous_production_result)
                if not checkpoints and production_history.settled(resolved_pass_id) is None:
                    production_history.unavailable(
                        "production_history_unavailable", "prior worker access has no recoverable terminal evidence"
                    )
                result = _payload("completed_unreviewed" if checkpoints else "no_actionable_work", run_ctx=None)
                result["findings_harvest"] = _harvest_review_findings(
                    {},
                    None,
                    task_ref=task_ref,
                    lane_id=lane_id,
                    session=session,
                    orchestrator_root=Path(orchestrator_root),
                    salvage_unstructured=False,
                )
                return result
            except Exception as exc:  # noqa: BLE001 — exact-object recovery cannot fall through to execute
                production_history.unavailable("production_history_unavailable", exc)
                return _payload("needs_guidance", reason="production_history_unavailable")
        _finalize_abandoned_passes(
            resolved_state_dir,
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            current_pass_id=resolved_pass_id,
            orchestrator_root=Path(orchestrator_root),
        )
        # implementation note R7: per-pass engine self-integrity check. Refuse loudly with a
        # typed server_stale_restart_required outcome when the engine's own source
        # vanished since import, rather than crashing later on the lane_prompt.py
        # spawn (the 0108 concurrent-env-flip incident).
        integrity_note = _engine_source_integrity_note()
        if integrity_note is not None:
            return _payload("server_stale_restart_required", error=integrity_note)
        lane_state = wd.poll_lane_state(
            orchestrator_root=Path(orchestrator_root),
            task_ref=task_ref,
            lane_id=lane_id,
            worktree_path=Path(worktree_path),
        )
        if lane_state != "actionable":
            return _payload("no_actionable_work", error=f"lane state: {lane_state}; record a brief first")

        try:
            check_disk_headroom(Path(worktree_path), cost_class=cost_class_for_backend(backend))
        except OffloadPreflightError as exc:
            return _payload(exc.outcome, error=str(exc))

        # implementation note R3: an operator-declared review lane disambiguates the clean-tree
        # + needs_guidance shape (a completed review) from a wedged transport failure.
        # implementation note S4 / cs0166-r07-10: confirmed only when MCP params carry an
        # explicit kind. Unresolved → typed error (never fabricate implement).
        lane_kind, lane_kind_confirmed = _lane_kind(Path(orchestrator_root), task_ref, lane_id)
        if not lane_kind_confirmed or lane_kind not in ("implement", "review"):
            return _payload(
                "error",
                error=(
                    "lane_kind unavailable: MCP params did not resolve an explicit "
                    "implement|review kind (fail-closed; refusing implement default)"
                ),
                failed_stage="execute",
            )
        # Resolve before reservation or capability minting. A managed pass's
        # caller must survive the worker's dynamic row refresh; otherwise a
        # stale provider-only manifest field can undo the preflight route.
        from workbay_orchestrator_mcp.orchestration.codex_lane_config import CODEX_MODEL_TIERS
        from workbay_orchestrator_mcp.orchestration.lane_routing import (
            RoutingDisagreement,
            RoutingQuad,
            normalize_speed,
            resolve_routing_quad,
        )

        requested_routing = RoutingQuad(backend, model, reasoning_effort, speed, tier)
        try:
            resolved_routing = resolve_routing_quad(
                caller=requested_routing,
                row=wd._fetch_mcp_lane_params(Path(orchestrator_root), task_ref, lane_id),
                manifest_entry=manifest_routing,
                tier_table=CODEX_MODEL_TIERS,
                allow_partial_caller=True,
            )
            # The resolver only rejects speeds on speedless backends. Validate
            # the effective speed here: after prepare reserves, InvalidSpeed is
            # a charged crash instead of a typed pre-dispatch refusal.
            canonical_speed = normalize_speed(resolved_routing.backend or backend, resolved_routing.speed)
        except RoutingDisagreement as exc:
            return {
                **_payload("dispatch_refused", reason=exc.reason, error=str(exc)),
                "failure_class": exc.failure_class,
            }
        rescue_identity["routing_requested"] = requested_routing.as_dict()
        rescue_identity["routing_resolved"] = {
            **resolved_routing.as_dict(),
            "source_by_field": resolved_routing.source_by_field,
        }
        from workbay_orchestrator_mcp.orchestration.wave_dispatch import LaneSpec, LaneSpecError

        try:
            rescue_identity["lane_spec"] = asdict(
                LaneSpec(
                    lane_id=lane_id,
                    backend=backend,
                    model=model or "",
                    effort=reasoning_effort,
                    speed=speed,
                    token_budget=token_budget,
                    timeout_seconds=timeout_seconds,
                    lane_kind=lane_kind,
                )
            )
        except (TypeError, ValueError, LaneSpecError):
            # Preserve existing admission outcomes; rescue fails closed without a spec.
            pass
        _require_publication_authority()
        _publish_running_state(
            {**rescue_identity, "status": "running", "task_ref": task_ref, "lane_id": lane_id},
        )
        review_lane = lane_kind == "review"
        if review_lane and validation_controller is not None:
            validation_gate = _validation_gate_refusal("implementation_candidate_required", validation_operation_id)
            return _payload("dispatch_refused", reason=validation_gate["reason"], failed_stage="execute")
        # The executed effort. A fresh managed reservation pins it to the one
        # concrete value it reserves (T2-06); the policy stays as metadata.
        execution_effort = resolved_routing.effort or "inherit"
        if backend.endswith("-remote") and not dry_run:
            try:
                cycle_id = detached_completion_job_id or detached_job_id or dispatch_id or resolved_pass_id
                if detached_completion_job_id or detached_completion_record is not None:
                    # Completion settles the begin's reservation; it never re-runs
                    # new-dispatch admission, which would hold against itself.
                    cycle_branch = _git_stdout(Path(worktree_path), "rev-parse", "--abbrev-ref", "HEAD")
                    review_cycle_receipt = _authenticate_detached_completion_receipt(
                        Path(worktree_path),
                        cycle_id,
                        cycle_branch=cycle_branch,
                        kind="gate" if review_lane else "implement",
                        task_ref=task_ref,
                        lane_id=lane_id,
                        pass_id=resolved_pass_id,
                        accepted=accepted,
                        job_record=detached_completion_record,
                    )
                else:
                    # R2-10 (API-09): a managed reservation names one complete
                    # route. With no model on the caller, lane row or manifest,
                    # the provider's supported default is selected once here
                    # and that exact selection is also executed.
                    if resolved_routing.model is None:
                        from .offload_preflight import _profile_model_for_backend, _route_with_profile_model

                        default_model = _profile_model_for_backend(resolved_routing.backend or backend)
                        if default_model is not None:
                            resolved_routing = _route_with_profile_model(resolved_routing, default_model)
                            rescue_identity["routing_resolved"] = {
                                **resolved_routing.as_dict(),
                                "source_by_field": resolved_routing.source_by_field,
                            }
                    concrete_effort = _concrete_turn_effort(
                        backend=resolved_routing.backend or backend,
                        model=resolved_routing.model,
                        requested=execution_effort,
                        orchestrator_root=Path(orchestrator_root),
                        task_ref=task_ref,
                        lane_id=lane_id,
                    )
                    rescue_identity["routing_effort_policy"] = {
                        "requested": execution_effort,
                        "concrete": concrete_effort,
                    }
                    if concrete_effort is not None:
                        execution_effort = concrete_effort
                    review_cycle_receipt = prepare(
                        Path(worktree_path),
                        dispatch_id=cycle_id,
                        subject_branch=None,
                        state_dir=resolved_state_dir,
                        orchestrator_root=Path(orchestrator_root),
                        kind="gate" if review_lane else "implement",
                        canon_proposal_path=canon_proposal_path,
                        settlement_owner="engine",
                        managed_identity=dict(
                            task_ref=task_ref,
                            lane_id=lane_id,
                            pass_id=resolved_pass_id,
                            worktree_path=str(Path(worktree_path).resolve()),
                        ),
                        **_requested_route_kwargs(
                            prepare,
                            backend=resolved_routing.backend or backend,
                            model=resolved_routing.model,
                            effort=execution_effort,
                        ),
                    )
                if review_cycle_receipt["decision"]["status"] != "reserved":
                    refused = review_cycle_receipt["decision"]
                    hold = review_cycle_receipt.get("subject_resolution")
                    review_cycle_receipt = None
                    if hold is not None:
                        return {
                            **_payload("dispatch_refused", reason="subject_resolution_hold", error=refused["reason"]),
                            "subject_resolution": hold,
                        }
                    return {
                        **_payload("dispatch_refused", reason=refused["status"], error=refused["reason"]),
                        "review_cycle_refusal": refused,
                    }
                cycle_subject = review_cycle_receipt["identity"]["subject_branch"]
                review_cycle_context_token = ACTIVE_DISPATCH.set(review_cycle_receipt)
                rescue_identity.update(
                    review_cycle_dispatch_id=cycle_id,
                    review_cycle_subject_branch=cycle_subject,
                    review_cycle=review_cycle_receipt["decision"],
                )
                # internal: the pre-reservation pin rides on the rescue identity,
                # so every review_carrier_path publication and receipt replay scopes with it.
                rescue_identity.update(_threat_model_identity(review_cycle_receipt))
            except (SubjectResolutionHeld, SubjectScopeUnauthenticated, SubjectAmbiguous) as exc:
                return {
                    **_payload("dispatch_refused", reason="subject_resolution_hold", error=str(exc)),
                    "subject_resolution": subject_resolution_details(
                        Path(worktree_path),
                        exc,
                        kind="gate" if review_lane else "implement",
                        orchestrator_root=Path(orchestrator_root),
                    ),
                }
            except (OSError, ValueError, KeyError, RuntimeError) as exc:
                return _payload("dispatch_refused", reason="ledger_hold", error=str(exc))
        guidance_contract_invalid = False
        findings_harvest: dict[str, Any] | None = None
        # True when this pass used harvest as the *review product* classifier
        # (review_branch_applies). Only then is harvest_failed forbidden from
        # backfilling pre-existing open findings into the payload.
        review_product_harvest = False

        def _review_product_is_durable(candidate: Any) -> bool:
            if not review_lane or not isinstance(candidate, dict):
                return False
            # A review result is durable before terminal harvest only when its
            # blocked handoff actually landed. Failed-submit evidence can still
            # be harvested on a clean review path, but dirty/unharvested review
            # scratch must not become ceremony-landed output.
            if getattr(run_ctx, "handoff_exit", None) != 0:
                return False
            has_findings = isinstance(candidate.get("findings"), (list, tuple))
            has_findings_marker = any(
                isinstance(candidate.get(key), str) and "GROK_REVIEW_FINDINGS_JSON" in candidate[key]
                for key in ("details", "summary")
            )
            raw_payload = candidate.get("raw_payload")
            if isinstance(raw_payload, dict):
                has_findings_marker = has_findings_marker or any(
                    isinstance(raw_payload.get(key), str) and "GROK_REVIEW_FINDINGS_JSON" in raw_payload[key]
                    for key in ("details", "summary")
                )
            if not (has_findings or candidate.get("review_result_carrier") is True or has_findings_marker):
                return False
            from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
                review_result_is_harvestable,
            )

            return review_result_is_harvestable(candidate)

        def _mark_durable_output(candidate: Any = None) -> None:
            nonlocal durable_output
            if checkpoints or _review_product_is_durable(candidate):
                durable_output = True
            if not start_head_ref:
                return
            try:
                current_head = _git_stdout(Path(worktree_path), "rev-parse", "HEAD")
            except (OSError, RuntimeError, TypeError, ValueError):
                return
            if current_head not in ("", start_head_ref):
                durable_output = True

        # Resolve the test command before sandbox/worktree work so the remote
        # implement dispatch gate can fail closed on the inputs (SECD-05 / FM-08).
        from workbay_orchestrator_mcp.orchestration.lane_test_cmd import (  # noqa: PLC0415
            classify_test_cmd,
        )

        # A cleared command (empty string) means run no test command at all.
        # That is distinct from not-supplied (None), which leaves the stored
        # row in place for later consumers. Both states go through normalize:
        # that helper repairs entity-encoded && only and does not collapse a
        # clear back to absent.
        # classify_test_cmd raises ValueError for the exact shell no-op 'true'
        # (V66TRI-08b4). Map that admission failure to dispatch_refused instead
        # of letting the outer crash handler launder it into outcome="error".
        try:
            _cmd_state, _cmd_text = classify_test_cmd(test_cmd)
        except ValueError as exc:
            return _payload(
                "dispatch_refused",
                error=f"{TEST_CMD_UNUSABLE_PREFIX}{exc}",
                failed_stage=None,
            )
        if _cmd_state == "held":
            raw_test_cmd = _cmd_text
        elif _cmd_state == "cleared":
            raw_test_cmd = ""
        else:
            raw_test_cmd = None
        # Typed outcome for an un-repairable test_cmd (OFFP2B-R1-01): never let
        # normalize ValueError reach the outer ``except Exception`` that would
        # launder it into ``outcome="error", error="offload pass crashed: ..."``.
        try:
            resolved_test_cmd = normalize_lane_test_cmd(raw_test_cmd)
        except ValueError as exc:
            return _payload(
                "error",
                error=f"test_cmd unrepairable: {exc}",
                failed_stage="execute",
            )
        refuse_error, budget_warning = _remote_implement_input_gate(
            repository_root=Path(orchestrator_root),
            lane_kind=lane_kind,
            backend=backend,
            test_cmd=resolved_test_cmd,
            token_budget=token_budget,
            model=model,
        )
        if refuse_error is not None:
            return _payload("dispatch_refused", error=refuse_error, failed_stage=None)
        if budget_warning is not None:
            dispatch_gate_warnings.append(budget_warning)

        # implementation note S3 [OBS-08]/T3]: ensure lane manifest before execute/bootstrap
        # (auto-materialize when possible; named error mentions materialize_*).
        try:
            branch_name = _git_stdout(Path(worktree_path), "rev-parse", "--abbrev-ref", "HEAD") or ""
            rescue_identity["branch"] = branch_name if branch_name != "HEAD" else None
            _require_publication_authority()
            _publish_running_state(
                {**rescue_identity, "status": "running", "task_ref": task_ref, "lane_id": lane_id},
            )
            # A concrete pass speed is not written onto the lane manifest.
            # Speed-less profiles still pass an explicit empty speed so the
            # partial caller pin can resolve without inventing a tier
            # (codex-subagent and any profile whose allowed_speeds is empty).
            manifest_kwargs: dict[str, str] = {}
            if speed is None:
                speed_profile = OFFLOAD_AGENT_PROFILES.get(backend)
                if speed_profile is not None and not speed_profile.allowed_speeds:
                    manifest_kwargs["preferred_speed"] = ""
            elif speed == "":
                manifest_kwargs["preferred_speed"] = ""
            manifest_ensure = ensure_lane_manifest_for_offload(
                orchestrator_root=Path(orchestrator_root),
                task_ref=task_ref,
                lane_id=lane_id,
                worktree_path=Path(worktree_path),
                branch=branch_name if branch_name != "HEAD" else None,
                preferred_backend=backend,
                preferred_model=model,
                auto_materialize=True,
                **manifest_kwargs,
            )
        except _PassAuthorityChanged:
            raise
        except Exception as exc:  # noqa: BLE001 — never crash the pass on preflight glue
            return _payload(
                "error",
                error=f"no manifest for {lane_id}; run materialize_offload_manifest ({exc})",
                failed_stage="execute",
            )
        if not manifest_ensure.get("ok"):
            # S2R-4: a typed policy refusal (remote_required) from the ensure
            # path keeps its discriminator instead of collapsing to error.
            _ensure_outcome = str(manifest_ensure.get("outcome") or "error")
            refusal_details = {}
            if _ensure_outcome in {"manifest_unreadable_would_drop_lanes", "manifest_quarantine_failed"}:
                # Manifest policy refusals share the public dispatch discriminator.
                refusal_details["reason"] = manifest_ensure.get("reason") or _ensure_outcome
                _ensure_outcome = "dispatch_refused"
            return _payload(
                _ensure_outcome,
                error=str(
                    manifest_ensure.get("error") or f"no manifest for {lane_id}; run materialize_offload_manifest"
                ),
                failed_stage="execute" if _ensure_outcome == "error" else None,
                **refusal_details,
            )

        # Worker end-state baselines: closure is recorded only from a commit and a
        # worker report produced DURING this pass (freshness gate, PR-10).
        start_head = start_head_ref
        baseline_report_id = _max_worker_report_id(task_ref, lane_id)
        baseline_test_id = _max_verified_test_id(task_ref)

        # Union predicate: BOTH bounded families accept a per-cycle wall clock.
        # Gating on the grok-only predicate silently dropped the caller's
        # turn_timeout_seconds for the wall-clock-only family, so preflight's
        # "governed by turn/time bounds" note described a bound nothing applied.
        # ...but they carry it in DIFFERENT fields: the wall-clock-only family
        # uses adapter_timeout so its agent bound never becomes the local
        # TEST_CMD self-verify deadline (which reads grok_timeout).
        _cycle_timeout = int(turn_timeout_seconds) if turn_timeout_seconds else None
        grok_timeout = _cycle_timeout if backend_supports_token_budget_cycle_bounds(backend) else None
        adapter_timeout = _cycle_timeout if backend_supports_adapter_timeout_bounds(backend) else None
        # Converge a repaired command after the dispatch gate so a refused
        # input never writes. Peel still happens before bash -lc / --test-cmd.
        if resolved_test_cmd is not None and raw_test_cmd is not None and resolved_test_cmd != raw_test_cmd:
            _converge_stored_lane_test_cmd(
                task_ref=task_ref,
                lane_id=lane_id,
                test_cmd=resolved_test_cmd,
            )
        # Mint a worktree-bound receipt for *-remote backends from the
        # resolved cycle bounds the worker will carry. Ambient
        # WORKBAY_CAPABILITY_RECEIPT_ID is never a substitute. dry_run
        # still checks transport/identity (missing worktree transport is a
        # CARD-07 attestation failure) but does not persist a receipt or
        # enter worker setup — the attestation store is one current record.
        from workbay_orchestrator_mcp.orchestration.worker_daemon_ctl import (  # noqa: PLC0415
            WorktreeCapabilityReceiptRefusal,
            is_remote_worker_backend,
            mint_worktree_capability_receipt,
        )

        worker_receipt_id = (
            capability_receipt_id.strip()
            if isinstance(capability_receipt_id, str) and capability_receipt_id.strip()
            else None
        )
        worker_config_digest = (
            capability_config_digest.strip()
            if isinstance(capability_config_digest, str) and capability_config_digest.strip()
            else None
        )
        worker_dispatch_id = (
            dispatch_id.strip()
            if isinstance(dispatch_id, str) and dispatch_id.strip()
            else f"offload-pass:{task_ref}:{lane_id}:{resolved_pass_id}"
        )
        if not is_remote_worker_backend(backend):
            worker_receipt_id = None
            worker_config_digest = None
            worker_dispatch_id = None
        # A caller-supplied turn clock is the MODEL bound; this pass's deadline
        # stays the whole remote lifecycle (setup, model, verify, harvest).
        # Carry that one monotonic deadline to the adapter so turn_timeout_seconds
        # never becomes the whole-job/ledger bound (internal).
        # Turn-bounded (max_turns) families keep their established contract.
        remote_phase_budget = (
            RemotePhaseBudget.start(timeout_seconds, deadline_monotonic=deadline)
            if adapter_timeout is not None and turn_timeout_seconds and is_remote_worker_backend(backend)
            else None
        )
        config = wd.WorkerConfig(
            orchestrator_root=Path(orchestrator_root),
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            worktree_path=Path(worktree_path),
            pass_id=resolved_pass_id,
            max_review_cycles=max_review_cycles,
            single_pass=True,
            backend=resolved_routing.backend or backend,
            session_mode=session_mode,
            reasoning_effort=execution_effort,
            speed=canonical_speed,
            tier=resolved_routing.tier,
            model=resolved_routing.model,
            # Execute the validated speed and the one concrete reserved effort
            # (R2-09): worker_daemon re-reads resolved_routing.effort on every
            # follow-up cycle. The policy stays in routing_requested/provenance.
            resolved_routing=replace(
                resolved_routing,
                speed=canonical_speed,
                effort=(
                    resolved_routing.effort
                    if execution_effort == (resolved_routing.effort or "inherit")
                    else execution_effort
                ),
            ),
            grok_timeout=grok_timeout,
            adapter_timeout=adapter_timeout,
            grok_max_turns=grok_max_turns,
            dry_run=dry_run,
            token_budget=token_budget,
            test_cmd=resolved_test_cmd,
            capability_receipt_id=worker_receipt_id,
            capability_config_digest=worker_config_digest,
            dispatch_id=worker_dispatch_id,
            remote_phase_budget=remote_phase_budget,
            native_validation_config=native_validation_config,
            native_validation_digest=native_validation_digest,
        )
        from .native_validation import begin_native, prepare_native
        from .native_validation import configure as configure_native_validation

        config = configure_native_validation(config)
        config = wd._resolve_grok_cycle_bounds(config)
        if is_remote_worker_backend(backend) and worker_receipt_id is None:
            minted = mint_worktree_capability_receipt(
                orchestrator_root=Path(orchestrator_root),
                backend=config.backend,
                model=config.model,
                speed=canonical_speed,
                reasoning_effort=config.reasoning_effort,
                worktree_path=config.worktree_path,
                grok_max_turns=config.grok_max_turns,
                grok_timeout=config.grok_timeout,
                adapter_timeout=config.adapter_timeout,
                token_budget=config.token_budget,
                lane_id=config.lane_id,
                task_ref=task_ref,
                pass_id=resolved_pass_id,
                dispatch_id=worker_dispatch_id,
                persist=not dry_run,
            )
            if isinstance(minted, WorktreeCapabilityReceiptRefusal):
                return _payload(
                    "error",
                    error=minted.error,
                    reason=minted.reason,
                    failed_stage="attestation",
                )
            if dry_run:
                return _payload("needs_guidance")
            config = replace(
                config,
                capability_receipt_id=minted.capability_receipt_id,
                capability_config_digest=minted.capability_config_digest,
                dispatch_id=minted.dispatch_id,
            )
        elif dry_run and is_remote_worker_backend(backend):
            return _payload("needs_guidance")
        stored_completion_config = rescue_identity.get("completion_config")
        if isinstance(stored_completion_config, dict):
            rescue_identity["completion_config"] = {
                **stored_completion_config,
                "backend": config.backend,
                "model": config.model,
                "reasoning_effort": config.reasoning_effort,
                "speed": config.speed,
                "tier": config.tier,
                "token_budget": config.token_budget,
                "max_review_cycles": config.max_review_cycles,
                "session_mode": config.session_mode,
                "dry_run": config.dry_run,
                "grok_max_turns": config.grok_max_turns,
                "test_cmd": config.test_cmd,
                "capability_receipt_id": config.capability_receipt_id,
                "capability_config_digest": config.capability_config_digest,
                "dispatch_id": config.dispatch_id,
            }
        from workbay_orchestrator_mcp.orchestration.review_ratchet import RatchetRefused, load_context

        try:
            ratchet_context = (
                load_context(
                    Path(worktree_path),
                    resolved_state_dir,
                    task_ref=task_ref,
                    branch=branch_name,
                    current_pass_id=resolved_pass_id,
                    before=pass_started_at,
                    orchestrator_root=Path(orchestrator_root),
                )
                if review_lane
                else None
            )
        except RatchetRefused as exc:
            return _payload("dispatch_refused", reason=str(exc), failed_stage=None)
        # Conservatively mark access before setup; a constructor can consume or
        # publish source even if it raises before returning its context.
        production_history.access_started = True
        _publish_running_state(
            {**rescue_identity, "status": "running", "task_ref": task_ref, "lane_id": lane_id},
        )
        run_ctx, _ = wd._setup_worker_run(config)
        run_ctx.review_ratchet_context = ratchet_context
        if ratchet_context is not None:
            rescue_identity.update(
                listed_finding_ids=ratchet_context.listed_finding_ids,
                prior_reviewed_tip=ratchet_context.prior_reviewed_tip,
            )
        persisted_escalation_history = _persisted_escalation_receipt_history(
            resolved_state_dir,
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            current_pass_id=resolved_pass_id,
            orchestrator_root=Path(orchestrator_root),
        )
        # Cost lineage is pass-ledger based, not escalation-decision based. A
        # failed/timed-out pass followed by an explicit successful redispatch
        # must retain its spend even when no escalation decision was written.
        covered_pass_ids = {str(value) for value in persisted_escalation_history.get("pass_ids", ())}
        prior_terminal_history = _prior_terminal_receipt_history(
            resolved_state_dir,
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            current_pass_id=resolved_pass_id,
            excluded_pass_ids=covered_pass_ids,
            orchestrator_root=Path(orchestrator_root),
        )
        for field in ("turns", "rounds", "tokens", "high_findings"):
            persisted_escalation_history[field] = int(persisted_escalation_history.get(field, 0)) + int(
                prior_terminal_history.get(field, 0)
            )
        persisted_escalation_history["tokens_complete"] = bool(
            persisted_escalation_history.get("tokens_complete", True)
        ) and bool(prior_terminal_history.get("tokens_complete", True))
        history_counts_complete = bool(
            persisted_escalation_history.get(
                "history_counts_complete", persisted_escalation_history["history_complete"]
            )
        ) and bool(prior_terminal_history["history_counts_complete"])
        persisted_escalation_history["history_complete"] = bool(
            persisted_escalation_history.get("history_complete", True)
        ) and bool(prior_terminal_history.get("history_complete", True))
        persisted_escalation_history["doubtful_pass_ids"] = sorted(
            {
                str(pass_id)
                for history in (persisted_escalation_history, prior_terminal_history)
                for pass_id in history.get("doubtful_pass_ids", ())
            }
        )
        persisted_escalation_history["abandoned_pass_ids"] = sorted(
            {
                str(pass_id)
                for history in (persisted_escalation_history, prior_terminal_history)
                for pass_id in history.get("abandoned_pass_ids", ())
            }
        )
        persisted_escalation_history["pass_ids"] = sorted(
            covered_pass_ids | {str(value) for value in prior_terminal_history.get("pass_ids", ())}
        )
        persisted_escalation_history["routing_history"].extend(
            dict(segment) for segment in prior_terminal_history.get("routing_history", ())
        )
        if persisted_escalation_history.get("escalated_from") is None and isinstance(
            prior_terminal_history.get("escalated_from"), dict
        ):
            persisted_escalation_history["escalated_from"] = dict(prior_terminal_history["escalated_from"])
        if isinstance(prior_terminal_history.get("tier"), str):
            persisted_escalation_history["tier"] = prior_terminal_history["tier"]

        outcome: str | None = None
        admission_defer_reason: str | None = None
        error_reason: str | None = None
        history_escalation_reason: str | None = None
        unknown_question_pass_ids: tuple[str, ...] = ()
        failed_stage: str | None = None
        # E8ROUTE-LOCAL-02: typed failure reason from raw_payload["failure_reason"],
        # carried on a distinct pass field so a gate *can* branch on equality
        # without a free-form parse. No in-repo gate branches on it today: the
        # key reaches operators via the MCP envelope (api.py `_offload_payload`
        # spreads additively and never allow-lists), and that is currently its
        # only consumer. Do not read this as evidence of a live in-repo gate.
        execute_failure_reason: str | None = None
        self_verify_result: dict[str, Any] | None = (
            {
                "skipped": True,
                "reason": "review lane does not run self-verify",
            }
            if review_lane
            else None
        )
        composer_violation_result: dict[str, Any] | None = None
        continuation_dispatch_id: str | None = None
        dispatch_reopened: bool | None = None
        reopen_error: str | None = None
        review_discriminator: str | None = None
        review_raw_tail: str | None = None
        rate_limit_detail: str | None = None
        rate_limit_reset: str | None = None
        rate_limit_reset_header: str | None = None
        transport_payload: dict[str, Any] = {}
        escalation_details: dict[str, Any] | None = None
        escalation_turns: list[Any] = []
        completed_review_rounds = 0
        current_pass_high_findings = 0
        budget_trip_cycle_landed = False

        def _attempt_escalation(review_output: dict[str, Any], *, review_round: int) -> tuple[bool, str | None]:
            """Evaluate and durably persist one boundary escalation decision."""

            nonlocal escalation_details, current_pass_high_findings
            if dry_run:
                return False, None
            typed_findings = _review_escalation_findings(review_output)
            current_pass_high_findings += sum(_finding_is_high(item) for item in typed_findings)
            escalation = _evaluate_pass_escalation(
                run_ctx=run_ctx,
                backend=backend,
                model=model,
                reasoning_effort=reasoning_effort,
                speed=speed,
                review_round=review_round,
                review_output=review_output,
                turns=escalation_turns,
                producer_question_count=producer_question_count,
            )
            if escalation is None:
                return False, None
            covered_pass_ids = {str(value) for value in persisted_escalation_history.get("pass_ids", ())}
            prior_terminal = _prior_terminal_receipt_history(
                resolved_state_dir,
                task_ref=task_ref,
                lane_id=lane_id,
                session=session,
                current_pass_id=resolved_pass_id,
                excluded_pass_ids=covered_pass_ids,
                orchestrator_root=Path(orchestrator_root),
            )
            if not prior_terminal["history_counts_complete"]:
                doubtful_pass_ids = prior_terminal.get("doubtful_pass_ids", ())
                source_detail = ", ".join(str(pass_id) for pass_id in doubtful_pass_ids)
                if not source_detail:
                    source_detail = "authoritative source scan incomplete"
                return True, f"persisted offload pass history became incomplete; refusing escalation ({source_detail})"
            try:
                escalation_details = _persist_escalation_decision(
                    orchestrator_root=Path(orchestrator_root),
                    task_ref=task_ref,
                    lane_id=lane_id,
                    session=session,
                    pass_id=resolved_pass_id,
                    review_round=review_round,
                    decision=escalation,
                    receipt_history={
                        "turns": int(persisted_escalation_history["turns"])
                        + int(prior_terminal["turns"])
                        + len(escalation_turns),
                        "rounds": int(persisted_escalation_history["rounds"])
                        + int(prior_terminal["rounds"])
                        + completed_review_rounds,
                        "tokens": int(persisted_escalation_history["tokens"])
                        + int(prior_terminal["tokens"])
                        + int(getattr(run_ctx, "cumulative_tokens", 0) or 0),
                        "tokens_complete": bool(persisted_escalation_history.get("tokens_complete", True))
                        and bool(prior_terminal.get("tokens_complete", True)),
                        "high_findings": int(persisted_escalation_history["high_findings"])
                        + int(prior_terminal["high_findings"])
                        + current_pass_high_findings,
                        "pass_ids": sorted(covered_pass_ids | set(prior_terminal["pass_ids"]) | {resolved_pass_id}),
                        "routing_history": [
                            *(dict(segment) for segment in persisted_escalation_history.get("routing_history", ())),
                            *(dict(segment) for segment in prior_terminal.get("routing_history", ())),
                            *(dict(segment) for segment in pass_routing_history),
                        ],
                        "tier": escalation.from_quad.tier,
                    },
                )
            except RuntimeError as exc:
                return True, f"escalation persistence failed: {exc}"
            return True, None

        producer_question_count = _persisted_producer_question_count(
            resolved_state_dir,
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            current_pass_id=resolved_pass_id,
            orchestrator_root=Path(orchestrator_root),
        )
        unknown_question_pass_ids = producer_question_count.unknown_abandoned_pass_ids
        if unknown_question_pass_ids:
            history_escalation_reason = "abandoned_pass_question_count_unknown"
            outcome = OffloadOutcome.NEEDS_GUIDANCE.value
            failed_stage = "history"
            # Finding #32578: the count can never be recovered from the record
            # itself. CustodyDisposition abandon_conservative_charge settles it
            # at the escalation trigger under an operator attestation.
            error_reason = (
                "a legacy abandoned pass has no persisted producer-question count; "
                "review its context before explicitly redispatching the lane, or settle it with "
                "custody_disposition abandon_conservative_charge ("
                + ", ".join(unknown_question_pass_ids)
                + ")"
            )
        history_counts_complete = (
            history_counts_complete and producer_question_count.complete and not unknown_question_pass_ids
        )
        persisted_escalation_history["history_counts_complete"] = history_counts_complete
        persisted_escalation_history["history_complete"] = (
            persisted_escalation_history["history_complete"] and history_counts_complete
        )
        persisted_escalation_history["doubtful_pass_ids"] = sorted(
            set(persisted_escalation_history.get("doubtful_pass_ids", ()))
            | set(producer_question_count.doubtful_pass_ids)
        )
        persisted_escalation_history["abandoned_pass_ids"] = sorted(
            set(persisted_escalation_history.get("abandoned_pass_ids", ()))
            | set(producer_question_count.abandoned_pass_ids)
        )
        producer_question_count = int(producer_question_count)
        if not history_counts_complete and not unknown_question_pass_ids:
            persisted_escalation_history["tokens_complete"] = False
            doubtful_pass_ids = persisted_escalation_history["doubtful_pass_ids"]
            source_detail = (
                ", ".join(doubtful_pass_ids) if doubtful_pass_ids else "authoritative source scan incomplete"
            )
            outcome = "error"
            failed_stage = "history"
            error_reason = f"persisted offload pass history is incomplete; refusing a new turn ({source_detail})"
        if (
            not history_counts_complete
            and review_cycle_receipt is not None
            and isinstance(review_cycle_receipt.get("managed_identity"), dict)
        ):
            # No model turn follows either history guard. Record the positive
            # pre-model proof under the dispatch receipt lock before settlement
            # (CON-11). A failed proof write leaves an evidence hold (SECD-05).
            from .review_cycle_dispatch import record_native_pre_model_refusal

            try:
                record_native_pre_model_refusal(Path(worktree_path), phase="history")
            except (OSError, ValueError, KeyError, TypeError) as exc:
                review_cycle_evidence["error"] = f"native_pre_model_refusal_unrecorded: {exc}"
        # None = post-review lane-check never ran (review did not converge).
        post_review_gate: Any = None
        review_output: dict[str, Any] | None = None
        review_residual: dict[str, Any] | None = None
        for cycle in range(max_review_cycles if history_counts_complete else 0):
            # A prior cycle's proof remains durable in the ledger, but cannot
            # be surfaced as evidence for a later product in this pass.
            verified_gate_evidence = None
            if run_ctx is not None:
                run_ctx.verified_gate_evidence = verified_gate_evidence
                run_ctx.native_validation_result = None
                run_ctx.native_validation_milestone = None
            run_ctx.cycle = cycle
            run_ctx.current_process_ran = False
            try:
                cycle_start_head = _git_stdout(Path(worktree_path), "rev-parse", "HEAD") or ""
            except (OSError, RuntimeError, TypeError, ValueError):
                cycle_start_head = ""
            # Pre-turn admission (fail-closed point 1 of 3).
            if _live_token_telemetry_supported() and run_ctx.cumulative_tokens >= token_budget:
                outcome = "token_budget_exceeded"
                break
            if time.monotonic() >= deadline:
                outcome = "timeout"
                break
            # implementation note S1.3 / REV0192R12-B-2: per-cycle decision_ts (host wall
            # epoch seconds). Stamp once per cycle at the commit-to-dispatch
            # site, upstream of this cycle's admission_deferred park. Do NOT
            # stamp once before the loop — cycle N's pre_spawn must not absorb
            # cycle N-1's runtime.
            #
            # Admission park does not continue this loop: it checkpoints, sets
            # outcome=admission_deferred, and breaks. A later operator re-dispatch
            # builds a fresh WorkerRunContext and stamps here again; there is no
            # in-loop restamp path for the deferred cycle.
            run_ctx.decision_ts = int(time.time())
            # internal: host-memory re-check beside the budget/timeout gates.
            # If pressure rose since the last turn so a heavy spawn would now be
            # refused, park. Implementation dirt is checkpointed for a recoverable
            # deferred pass; review dirt remains review evidence for terminal
            # harvest instead of being turned into implementation output.
            if not dry_run and cycle > 0:
                park_reason = _host_admission_should_park(Path(orchestrator_root), backend=run_ctx.backend)
                if park_reason is not None:
                    if review_lane:
                        # A review lane's dirty tree is review evidence, not an
                        # implementation checkpoint. Retain it for the caller;
                        # terminal harvest below carries the review product.
                        # It is not durable output until that harvest succeeds.
                        outcome = "uncommitted_work"
                        failed_stage = "execute"
                        error_reason = (
                            f"review lane parked by {park_reason}; "
                            "implementation checkpoint refused; review product retained for harvest"
                        )
                    else:
                        # A checkpoint COMMIT can itself fail (lock contention, disk
                        # full, failing pre-commit hook). If it does, dirty work is
                        # NOT preserved — report uncommitted_work rather than claim a
                        # clean admission_deferred with recoverable state (OBS-08:
                        # silence is not success). Mirrors the sibling checkpoint
                        # call sites in this function.
                        checkpointed = _checkpoint_if_dirty(Path(worktree_path), lane_id, checkpoints, dry_run=dry_run)
                        _mark_durable_output()
                        outcome = "admission_deferred" if checkpointed else "uncommitted_work"
                    admission_defer_reason = "host_memory_guard"
                    break
            tokens_before = run_ctx.cumulative_tokens
            # Capture HEAD before execute so the blocked probe can distinguish a
            # transport/no-run failure (unchanged HEAD + clean tree) from real work
            # that later reported needs_guidance (dirty tree or landed commit).
            pre_exec_head = _git_stdout(Path(worktree_path), "rev-parse", "HEAD")
            _persist_running_progress(
                model_call_in_flight={
                    "cycle": cycle + 1,
                    "phase": "execute",
                    "started_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                }
            )
            prepare_native(run_ctx)
            if detached_completion_record is not None and detached_completion_job_id is not None:
                execute_succeeded = _install_detached_result(
                    run_ctx=run_ctx,
                    job_record=detached_completion_record,
                    worktree_path=Path(worktree_path),
                    state_dir=resolved_state_dir,
                    job_id=detached_completion_job_id,
                    lane_kind=lane_kind,
                    start_head=detached_completion_start_head,
                )
            else:
                _require_publication_authority()
                # The running pass already durably carries this selection.
                if progress_callback is not None:
                    progress_callback(event="remote_exec_selected", remote_exec_selection=dict(remote_exec_selection))
                execute_succeeded = wd._execute_phase(run_ctx)
            # Capture process evidence at the execute return boundary, before
            # branching on success. A transport may start and emit usage/routing
            # before post-process validation makes _execute_phase return False;
            # dropping that turn would understate history and cost receipts.
            exec_probe: dict[str, Any] = {}
            if not dry_run:
                try:
                    if getattr(run_ctx, "final_result_path", None):
                        exec_probe = wd._load_result(Path(run_ctx.final_result_path))
                except (OSError, json.JSONDecodeError, RuntimeError):
                    exec_probe = {}
            raw_exec_result = exec_probe.get("raw_payload")
            if isinstance(raw_exec_result, dict) and detached_begin:
                remote_outcome = remote_job_ledger.detached_pass_outcome(raw_exec_result)
                observed_job_id = raw_exec_result.get("job_id")
                observed_attempt = raw_exec_result.get("attempt")
                if remote_outcome in (
                    OffloadOutcome.REMOTE_JOB_PENDING.value,
                    OffloadOutcome.ADMISSION_DEFERRED.value,
                ) or raw_exec_result.get("remote_job_submit_error"):
                    try:
                        _persist_running_progress(model_call_in_flight=None)
                    except LanePassPublicationRefused as exc:
                        if remote_outcome != OffloadOutcome.REMOTE_JOB_PENDING.value or not _publication_busy(exc):
                            raise
                        detached_publication_deferred.append("progress")
                        _log_detached_publication_deferred(resolved_pass_id, observed_job_id, "progress")
                if remote_outcome == OffloadOutcome.REMOTE_JOB_PENDING.value:
                    if (
                        not isinstance(observed_job_id, str)
                        or not observed_job_id
                        or isinstance(observed_attempt, bool)
                        or not isinstance(observed_attempt, int)
                    ):
                        return _payload(
                            "error",
                            run_ctx=run_ctx,
                            error="detached submit returned an invalid job identity",
                            failed_stage="execute",
                        )
                    if detached_job_id is not None and observed_job_id != detached_job_id:
                        return _payload(
                            "error",
                            run_ctx=run_ctx,
                            error="detached submit returned a different job id than the persisted pass fence",
                            failed_stage="execute",
                        )
                    detached_job_id = observed_job_id
                    detached_job_attempt = observed_attempt
                    state_before_submit = read_pass_state(resolved_state_dir, resolved_pass_id) or {}
                    try:
                        _publish_running_state(
                            {
                                **state_before_submit,
                                **rescue_identity,
                                "status": "running",
                                "task_ref": task_ref,
                                "lane_id": lane_id,
                                "session": session,
                                "job_id": detached_job_id,
                                "attempt": detached_job_attempt,
                            },
                        )
                    except LanePassPublicationRefused as exc:
                        # The job is submitted and live. A busy lane fence must not
                        # launder it into done/error: the generic crash handler would
                        # publish a terminal receipt for a job the ledger still holds
                        # as ``submitted``, and complete_remote_pass would then fail
                        # with invalid_transition. The running record already carries
                        # this job fence, so the pending receipt stays collectable.
                        if not _publication_busy(exc):
                            raise
                        detached_publication_deferred.append("running")
                        _log_detached_publication_deferred(resolved_pass_id, detached_job_id, "running")
                    return _payload(
                        OffloadOutcome.REMOTE_JOB_PENDING.value,
                        run_ctx=run_ctx,
                        failed_stage="execute",
                        job_id=detached_job_id,
                        attempt=detached_job_attempt,
                    )
                if remote_outcome == OffloadOutcome.ADMISSION_DEFERRED.value:
                    defer_reason = str(raw_exec_result.get("defer_reason") or "vm_admission_refused")
                    return _payload(
                        OffloadOutcome.ADMISSION_DEFERRED.value,
                        run_ctx=run_ctx,
                        error=admission_defer_summary(backend, defer_reason),
                        failed_stage="execute",
                        reason=defer_reason,
                        job_id=observed_job_id if isinstance(observed_job_id, str) else detached_job_id,
                        attempt=observed_attempt if isinstance(observed_attempt, int) else detached_job_attempt,
                    )
                submit_error = raw_exec_result.get("remote_job_submit_error")
                if isinstance(submit_error, str) and submit_error:
                    return _payload(
                        OffloadOutcome.ERROR.value,
                        run_ctx=run_ctx,
                        error=submit_error,
                        failed_stage="execute",
                        job_id=observed_job_id if isinstance(observed_job_id, str) else detached_job_id,
                        attempt=observed_attempt if isinstance(observed_attempt, int) else detached_job_attempt,
                    )
            guidance_contract_invalid = _guidance_contract_is_invalid(exec_probe)
            raw_payload = exec_probe.get("raw_payload") or {}
            current_process_ran = bool(getattr(run_ctx, "current_process_ran", False))
            if current_process_ran:
                escalation_turns.append(_turn_evidence_from_result(exec_probe))
                pass_process_ran = True
                raw_routing = raw_payload.get("routing_effective") if isinstance(raw_payload, dict) else None
                if not isinstance(raw_routing, dict):
                    raw_routing = exec_probe.get("routing_effective")
                if isinstance(raw_routing, dict):
                    pass_routing_effective = dict(raw_routing)
                else:
                    pass_routing_effective = {
                        "backend": str(getattr(run_ctx, "backend", None) or backend) or None,
                        "model": getattr(run_ctx, "model", None) or model,
                        "effort": (
                            getattr(run_ctx, "execution_effective_effort", None)
                            if getattr(run_ctx, "execution_effective_effort", None) not in (None, "inherit")
                            else getattr(run_ctx, "cycle_reasoning_effort", None) or reasoning_effort
                        ),
                        "speed": getattr(run_ctx, "speed", None),
                        "tier": getattr(run_ctx, "tier", None),
                    }
                if pass_originating_routing is None:
                    pass_originating_routing = dict(pass_routing_effective)
                observed = exec_probe.get("response_model") or exec_probe.get("model")
                pass_observed_model = str(observed or pass_routing_effective.get("model") or "") or None
                cycle_tokens = max(0, int(getattr(run_ctx, "cumulative_tokens", 0) or 0) - int(tokens_before))
                if pass_routing_history and pass_routing_history[-1].get("routing_effective") == pass_routing_effective:
                    pass_routing_history[-1]["turns"] = int(pass_routing_history[-1].get("turns", 0)) + 1
                    pass_routing_history[-1]["observed_tokens"] = (
                        int(pass_routing_history[-1].get("observed_tokens", 0)) + cycle_tokens
                    )
                else:
                    pass_routing_history.append(
                        {
                            "routing_effective": dict(pass_routing_effective),
                            "turns": 1,
                            "observed_tokens": cycle_tokens,
                        }
                    )
            # Persist the cycle-boundary token observation before any later
            # branch can stop this pass or begin review.
            _persist_running_progress(model_call_in_flight=None)
            transport_refusal = remote_pre_model_refusal_reason(raw_payload)
            if (
                transport_refusal is not None
                and exec_probe.get("handoff_action") == "needs_guidance"
                and _backend_is_remote(run_ctx.backend)
                and not pass_process_ran
                and not run_ctx.cumulative_tokens
            ):
                # Preserve the typed refusal for settlement before worker
                # guidance or verification can treat this as a completed turn.
                return {
                    **_payload(
                        OffloadOutcome.NEEDS_GUIDANCE.value,
                        run_ctx=run_ctx,
                        error=_first_nonempty_blocker(exec_probe.get("blockers")),
                        failed_stage="execute",
                        reason=transport_refusal,
                    ),
                    "failure_reason": transport_refusal,
                    "transport_failure": True,
                    "pre_model_stop": True,
                }
            if review_cycle_receipt is not None and not pass_process_ran and not run_ctx.cumulative_tokens:
                # A constructor refusal is terminal before review. Consume the
                # protected producer here, then re-read it at settlement; the
                # worker's needs_guidance/outcome/zero usage cannot mint proof.
                from .review_cycle_dispatch import _model_or_unknown_evidence, managed_refusal_evidence

                if isinstance(raw_payload, dict) and raw_payload.get("native_pre_model_refusal_error"):
                    review_cycle_evidence["error"] = "native_constructor_refusal_unrecorded"
                    outcome, failed_stage, error_reason = "error", "execute", review_cycle_evidence["error"]
                    break
                try:
                    refusal = managed_refusal_evidence(Path(worktree_path), review_cycle_receipt)
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    review_cycle_evidence["error"] = type(exc).__name__
                    outcome, failed_stage, error_reason = "error", "execute", "pre_model_evidence_unavailable"
                    break
                if refusal is not None and refusal.get("phase") == "constructor_route":
                    if (
                        isinstance(raw_payload, dict)
                        and all(
                            _model_or_unknown_evidence(evidence) is None
                            and not any(
                                evidence.get(key)
                                for key in (
                                    "job_id",
                                    "findings",
                                    "changed_files",
                                    "source_provenance",
                                    "consumed_source",
                                    "commit_landed",
                                    "merge_ready",
                                )
                            )
                            for evidence in (exec_probe, raw_payload)
                        )
                        and not durable_output
                        and not _worktree_dirty(Path(worktree_path))
                        and _git_stdout(Path(worktree_path), "rev-parse", "HEAD") == pre_exec_head
                    ):
                        rescue_identity.update(
                            base_sha=start_head_ref,
                            tip_sha=pre_exec_head,
                            review_carrier_path=str(run_ctx.final_result_path),
                        )
                        outcome, failed_stage, error_reason = "dispatch_refused", "execute", refusal["reason"]
                        break
            if guidance_contract_invalid and not review_lane:
                # A bare guidance result with no durable work can terminate now.
                # Let a dirty tree or advanced HEAD proceed through review and
                # salvage so completed work retains its normal reclassification.
                try:
                    no_durable_work = (
                        not durable_output
                        and not _worktree_dirty(Path(worktree_path))
                        and _git_stdout(Path(worktree_path), "rev-parse", "HEAD") == pre_exec_head
                    )
                except (OSError, RuntimeError, TypeError, ValueError):
                    no_durable_work = False
                if no_durable_work:
                    outcome = OffloadOutcome.GUIDANCE_CONTRACT_INVALID.value
                    failed_stage = "execute"
                    error_reason = "needs_guidance handoff had no substantive blockers"
                    break
            if not execute_succeeded:
                if getattr(run_ctx, "dispatch_breaker_refusal", None):
                    outcome = "dispatch_refused"
                    failed_stage = "execute"
                    error_reason = run_ctx.execute_error
                    if original_dispatch_id:
                        from workbay_orchestrator_mcp.api import _reopen_dispatch

                        try:
                            reopened = _reopen_dispatch(original_dispatch_id, task_ref, lane_id)
                        except (sqlite3.Error, OSError, RuntimeError) as exc:
                            dispatch_reopened = False
                            reopen_error = f"{type(exc).__name__}: {exc}".splitlines()[0]
                        else:
                            dispatch_reopened = bool(reopened)
                            if reopened:
                                continuation_dispatch_id = original_dispatch_id
                    break
                stop_reason = getattr(run_ctx, "execute_stop_reason", None)
                # Remote agents write in the VM sandbox; host tree may be clean while
                # the co-located sandbox still holds uncommitted work. Probe both.
                dirty_for_checkpoint = False
                try:
                    for probe_path in _salvage_probe_paths(
                        getattr(run_ctx, "backend", None) or backend, Path(worktree_path)
                    ):
                        if _worktree_dirty(probe_path):
                            dirty_for_checkpoint = True
                            break
                except WorktreeUnrecoverableError:
                    raise
                except RuntimeError:
                    dirty_for_checkpoint = _worktree_dirty(Path(worktree_path))
                if stop_reason in _STOP_REASONS_CHECKPOINT and dirty_for_checkpoint:
                    # Unrun vs red must not share an arm (CHECKPOINT-BLOCKED-BY-
                    # INCONCLUSIVE-SELFVERIFY-DISCARDS-COMPLETE-LANES). A red gate
                    # still blocks the early checkpoint (post-loop may salvage when
                    # stop_reason is salvage_eligible). Implementation lanes let an
                    # unrun gate fall through to salvage; review lanes retain their
                    # product without entering the implementation checkpoint path.
                    unrun_gate = False
                    # Held → run self-verify. Cleared ("") means run none.
                    # Absent (None) also skips here; the apply site may already
                    # have recovered a stored row onto config.test_cmd.
                    if not review_lane and config.test_cmd and not dry_run:
                        self_verify_result = wd._self_verify_phase(run_ctx)
                        if not self_verify_result.get("passed"):
                            wd._record_self_verify_blocker(
                                orchestrator_root=Path(orchestrator_root),
                                task_ref=task_ref,
                                lane_id=lane_id,
                                test_cmd=str(self_verify_result.get("command") or config.test_cmd),
                                output_tail=str(self_verify_result.get("output_tail") or ""),
                                self_verify_gate=_self_verify_gate_status(self_verify_result),
                            )
                            if _self_verify_is_inconclusive(self_verify_result):
                                unrun_gate = True
                            else:
                                outcome = "self_verify_failed"
                                failed_stage = "self_verify"
                                error_reason = (
                                    f"resumable execute stop ({stop_reason}) checkpoint blocked: "
                                    f"self-verify failed on `{self_verify_result.get('command')}`"
                                )
                                break
                    if not review_lane:
                        salvaged = _salvage_checkpoint_if_dirty(
                            getattr(run_ctx, "backend", None) or backend,
                            Path(worktree_path),
                            lane_id,
                            checkpoints,
                            dry_run=dry_run,
                        )
                        _mark_durable_output()
                    else:
                        # A review lane's dirty tree is review evidence, not an
                        # implementation checkpoint. Retain it for the caller;
                        # terminal harvest below carries the review product.
                        outcome = "uncommitted_work"
                        failed_stage = "self_verify" if unrun_gate else "execute"
                        error_reason = (
                            f"review lane stopped with resumable work ({stop_reason}); "
                            "implementation checkpoint refused; review product retained for harvest"
                        )
                        break
                    if salvaged:
                        continuation_dispatch_id = _open_dispatch_id(task_ref, lane_id)
                        if unrun_gate:
                            outcome = "self_verify_inconclusive"
                            failed_stage = "self_verify"
                            error_reason = (
                                f"resumable execute stop ({stop_reason}) self-verify unrun "
                                f"(exit {self_verify_result.get('exit_code') if self_verify_result else None}; "
                                "zero tests executed) on "
                                f"`{(self_verify_result or {}).get('command')}`; "
                                "checkpoint preserved (unrun gate is not a red suite); "
                                "continue by re-dispatching with dispatch_lane_work(dispatch_id=<same>, "
                                "no brief) → continuation_armed, then run_offload_pass"
                            )
                        else:
                            outcome = "checkpoint"
                            error_reason = (
                                f"execute stopped with resumable work ({stop_reason}) and a "
                                "self-verified checkpoint preserved; "
                                "continue by re-dispatching with dispatch_lane_work(dispatch_id=<same>, "
                                "no brief) → continuation_armed, then run_offload_pass"
                            )
                        break
                    if unrun_gate:
                        # Work in hand but the checkpoint itself failed — still
                        # typed as uncommitted_work, never as a red suite.
                        outcome = "uncommitted_work"
                        failed_stage = "self_verify"
                        error_reason = (
                            f"resumable execute stop ({stop_reason}) self-verify unrun "
                            f"(exit {self_verify_result.get('exit_code') if self_verify_result else None}) "
                            "and checkpoint salvage failed"
                        )
                        break
                outcome = "error"
                failed_stage = "execute"
                # Prefer named execute cause (missing manifest → materialize_*) over
                # a generic status-log pointer (implementation note S3 / [OBS-08]).
                # E8FIX-A-01/A-03: every checkpoint-eligible stop reason is named in
                # the error string (not only max_turns). When the marker path never
                # set execute_error (adapter-exception-only assignment) and the tree
                # is clean, promote adapter blockers so the operator sees the real
                # cause instead of the generic execute-phase-failed string.
                named_exec = str(getattr(run_ctx, "execute_error", None) or "").strip()
                if stop_reason in _STOP_REASONS_CHECKPOINT:
                    blocker_text = ""
                    if not named_exec:
                        try:
                            if getattr(run_ctx, "final_result_path", None):
                                probe = wd._load_result(Path(run_ctx.final_result_path))
                                bl = probe.get("blockers") if isinstance(probe, dict) else None
                                if isinstance(bl, list):
                                    blocker_text = "; ".join(str(b).strip() for b in bl if str(b).strip())
                        except (OSError, json.JSONDecodeError, RuntimeError, TypeError, ValueError):
                            blocker_text = ""
                    if stop_reason == "max_turns":
                        # Preserve the historical max-turns phrasing used by probes.
                        error_reason = _max_turns_execute_error_reason(named_exec)
                    elif named_exec:
                        error_reason = f"execute stopped: {stop_reason} ({named_exec})"
                    elif blocker_text:
                        error_reason = f"execute stopped: {stop_reason}: {blocker_text}"
                    else:
                        error_reason = f"execute stopped: {stop_reason}"
                else:
                    error_reason = named_exec or "execute phase failed; see worker status/log for the failure stage"
                break
            # Post-turn reconciliation (point 3): a budgeted turn with no token
            # telemetry. This is a contract violation ONLY for a backend that
            # declares it emits token usage — for such a backend a zero delta
            # means the governor ran blind, so error out. A backend declared
            # telemetry-less (e.g. grok-cli, which self-meters only
            # approximately via session context-fill deltas — a different unit
            # not governed by token_budget) is not violating any contract; its
            # budget is enforced by the turn-count + deadline bounds in this same
            # loop, so a zero delta on a turn must NOT abort a
            # working turn (internal / TB-001; unifies
            # this with worker_daemon._accumulate_run_ctx_tokens' soft-warn).
            if not dry_run and run_ctx.cumulative_tokens == tokens_before and _live_token_telemetry_supported():
                outcome = "error"
                failed_stage = "execute"
                error_reason = "token telemetry missing on a budgeted turn (telemetry contract violation)"
                break
            # Execute-result blocked probe (width2 dogfood): a turn whose result
            # signals needs_guidance / admission_deferred AND left a clean tree
            # with unchanged HEAD never ran real work (transport/no-run failure).
            # In that case TEST_CMD would fail for the WRONG reason and mask the
            # actual blocker as self_verify_failed — classify before self-verify.
            # Real work (dirty tree or landed commit) must keep the historical
            # self-verify-before-commit ordering even if handoff_action is
            # needs_guidance. _review_phase then routes the blocked handoff /
            # defer as usual when the probe does fire.
            execute_blocked_reason: str | None = None
            probe_blockers_value = exec_probe.get("blockers")
            probe_blockers = probe_blockers_value if isinstance(probe_blockers_value, list) else []
            if (
                current_process_ran
                and exec_probe.get("handoff_action") == "needs_guidance"
                and _question_from(
                    str(exec_probe.get("outcome_provenance") or "") or None,
                    [str(item) for item in probe_blockers if str(item).strip()],
                    str(exec_probe.get("error") or "") or None,
                    raw_payload,
                    served=_execute_turn_was_served(
                        cumulative_tokens=run_ctx.cumulative_tokens,
                        tokens_before=tokens_before,
                        exec_probe=exec_probe,
                        lane_id=lane_id,
                    ),
                )
            ):
                producer_question_count += 1
                # The accepted question is progress intent: publish its count
                # before review or any later cycle can continue.
                _persist_running_progress()
            quarantine_outcome = _control_path_quarantine_outcome(exec_probe)
            if exec_probe.get("handoff_action") == "rate_limited":
                outcome = "rate_limited"
                failed_stage = "execute"
                if isinstance(raw_payload, dict):
                    detail_value = raw_payload.get("rate_limit_detail")
                    reset_value = raw_payload.get("rate_limit_reset")
                    reset_header_value = raw_payload.get("rate_limit_reset_header")
                    rate_limit_detail = str(detail_value) if detail_value is not None else None
                    rate_limit_reset = str(reset_value) if reset_value is not None else None
                    rate_limit_reset_header = str(reset_header_value) if reset_header_value is not None else None
                error_reason = rate_limit_detail or "remote provider quota exhausted"
                break
            if exec_probe.get("handoff_action") == "transport_failure":
                if isinstance(raw_payload, dict):
                    transport_payload = dict(raw_payload)
                outcome = (
                    "transport_failure"
                    if isinstance(raw_payload, dict)
                    and raw_payload.get("provider_error_code") == "provider_model_refused"
                    else "error"
                )
                failed_stage = "execute"
                error_reason = _transport_failure_reason(exec_probe, raw_payload)
                break
            # implementation note R3 [PR-0155-02]: the execute-blocked probe's transport-failure
            # semantics apply to implement lanes only; a review lane's clean-tree +
            # needs_guidance is a completed review, typed at classification below.
            if not dry_run and not review_lane:
                signals_blocked = exec_probe.get("handoff_action") == "needs_guidance" or (
                    isinstance(raw_payload, dict) and raw_payload.get("admission_deferred")
                )
                if (
                    signals_blocked
                    and not _worktree_dirty(Path(worktree_path))
                    and _git_stdout(Path(worktree_path), "rev-parse", "HEAD") == pre_exec_head
                ):
                    # implementation note S4: claim-vs-evidence is a nested refinement of this
                    # clean-tree + unchanged-HEAD guard — never a sibling of it, so a
                    # dirty tree or advanced HEAD can never reach the fabrication token.
                    if quarantine_outcome is not None:
                        from .adapters.remote_exec import _control_path_quarantine_text

                        quarantine_raw = dict(raw_payload) if isinstance(raw_payload, dict) else {}
                        quarantine_raw["outcome"] = quarantine_outcome
                        execute_blocked_reason = _control_path_quarantine_text(quarantine_raw)
                    elif (
                        lane_kind_confirmed
                        and lane_kind == "implement"
                        and not (isinstance(raw_payload, dict) and raw_payload.get("admission_deferred"))
                        and _claim_contradicted_by_evidence(exec_probe, raw_payload)
                    ):
                        execute_blocked_reason = "claim_contradicted_by_evidence"
                    else:
                        probe_blockers = exec_probe.get("blockers")
                        first_blocker = _first_nonempty_blocker(probe_blockers)
                        execute_blocked_reason = (
                            first_blocker or str(exec_probe.get("summary") or "") or "execute returned a blocked result"
                        )
                    # E8ROUTE-LOCAL-02 / E8RA-R1-01: structural consumer for the
                    # typed failure_reason channel already on raw_payload. Keep
                    # execute_blocked_reason as operator-facing prose (blockers[0]);
                    # do not recover the token by substring of that prose.
                    if isinstance(raw_payload, dict):
                        typed_fr = raw_payload.get("failure_reason")
                        if isinstance(typed_fr, str) and typed_fr.strip():
                            execute_failure_reason = typed_fr.strip()
            # Worker self-verify gate (backend-neutral): TEST_CMD must pass before commit.
            # Skipped for a blocked execute result — there is no verified work to gate.
            # Held → run. Cleared ("") → run none, as distinct from a stored row.
            tested_product_tree: str | None = None
            if execute_blocked_reason is None and not review_lane and not dry_run and config.test_cmd:
                product_tree_probe_failure: str | None = None
                try:
                    tested_product_tree = _worktree_tree_sha_with_retry(Path(worktree_path), deadline=deadline)
                except _GitEvidenceProbeTimeout:
                    product_tree_probe_failure = "product_tree_probe_timeout"
                if tested_product_tree is None:
                    product_tree_probe_failure = product_tree_probe_failure or "product_tree_probe_failed"
                    tip = _git_stdout(Path(worktree_path), "rev-parse", "HEAD")
                    worktree_state = _worktree_state_after_probe_timeout(Path(worktree_path), deadline=deadline)
                    verified_gate_evidence = {
                        "ok": False,
                        "persisted": False,
                        "reason": product_tree_probe_failure,
                        "task_ref": task_ref,
                        "lane_id": lane_id,
                        "pass_id": resolved_pass_id,
                        "tip": tip,
                        "worktree_state": worktree_state,
                        "command": str(config.test_cmd).strip(),
                    }
                    if run_ctx is not None:
                        run_ctx.verified_gate_evidence = verified_gate_evidence
                    outcome = "self_verify_inconclusive"
                    failed_stage = "self_verify"
                    head_text = tip or "unknown"
                    error_reason = (
                        "worker self-verify could not establish the product tree "
                        f"({product_tree_probe_failure}; HEAD {head_text}; worktree_state: {worktree_state})"
                    )
                    if worktree_state == "dirty":
                        error_reason += "; dirty work remains uncommitted"
                    break
                self_verify_result = wd._self_verify_phase(run_ctx)
                if not self_verify_result.get("passed"):
                    wd._record_self_verify_blocker(
                        orchestrator_root=Path(orchestrator_root),
                        task_ref=task_ref,
                        lane_id=lane_id,
                        test_cmd=str(self_verify_result.get("command") or config.test_cmd),
                        output_tail=str(self_verify_result.get("output_tail") or ""),
                        self_verify_gate=_self_verify_gate_status(self_verify_result),
                    )
                    if _self_verify_is_inconclusive(self_verify_result):
                        outcome = "self_verify_inconclusive"
                        failed_stage = "self_verify"
                        error_reason = (
                            f"worker self-verify inconclusive on `{self_verify_result.get('command')}` "
                            f"(exit {self_verify_result.get('exit_code')}; zero tests executed — "
                            "host re-verification required, not a red suite)"
                        )
                        # Unrun gate: preserve dirty work before breaking. A red
                        # suite still refuses the commit (fall through to break
                        # without checkpointing below).
                        checkpointed = _checkpoint_if_dirty(Path(worktree_path), lane_id, checkpoints, dry_run=dry_run)
                        _mark_durable_output()
                        if not checkpointed:
                            outcome = "uncommitted_work"
                            failed_stage = "execute"
                            error_reason = (
                                f"self-verify unrun and the checkpoint commit failed; original: {error_reason}"
                            )
                        break
                    outcome = "self_verify_failed"
                    failed_stage = "self_verify"
                    error_reason = (
                        f"worker self-verify failed on `{self_verify_result.get('command')}` "
                        f"(exit {self_verify_result.get('exit_code')})"
                    )
                    break
            # Commit gate: implementation output is checkpointed before the next
            # review turn. Review-lane output stays uncommitted by design: it is
            # evidence for terminal harvest, never an implementation checkpoint.
            # dry_run never writes.
            checkpointed = True
            if not review_lane:
                checkpointed = _checkpoint_if_dirty(Path(worktree_path), lane_id, checkpoints, dry_run=dry_run)
            _mark_durable_output()
            if not checkpointed:
                outcome = "uncommitted_work"
                failed_stage = "execute"
                error_reason = "execute left the worktree dirty and the checkpoint commit failed"
                break
            if (
                self_verify_result is not None
                and self_verify_result.get("passed") is True
                and not review_lane
                and not dry_run
                and config.test_cmd
            ):
                gate_verification = dict(self_verify_result)
                gate_verification["product_tree"] = tested_product_tree
                gate_verification["execution_ran"] = current_process_ran
                if gate_verification.get("off_box_delegated") is True:
                    # [PERF-10] The cycle result is already in memory; reuse its
                    # capture/lineage rather than serially reopening that file.
                    # Reuse this cycle's adapter result snapshot: the existing
                    # consumer binds its four-key capture and raw provenance to
                    # the same return object. Avoid a second result-file read.
                    gate_verification["producer_capture"] = exec_probe.get("off_box_self_verify")
                    adapter_payload = raw_payload if isinstance(raw_payload, dict) else {}
                    gate_verification["source_provenance"] = adapter_payload.get("source_provenance")
                    gate_verification["producer_remainder_evidence"] = {
                        key: adapter_payload[key]
                        for key in (
                            "uncommitted_remainder_present",
                            "uncommitted_remainder_read_error",
                            "uncommitted_remainder_path",
                            "uncommitted_remainder_bytes",
                            "work_status",
                        )
                        if key in adapter_payload
                    }
                    gate_test_command = str(config.test_cmd).strip()
                else:
                    # Worker self-verify records the actual shell command after
                    # its hermetic environment prefix. Compare and persist that
                    # command, while the env helper preserves the lane TEST_CMD.
                    raw_test_command = str(config.test_cmd).strip()
                    verify_home = wd.hermetic_self_verify_home(Path(worktree_path))
                    gate_test_command, _injected_env = wd.inject_hermetic_test_cmd_env(
                        raw_test_command,
                        home=verify_home,
                        backend=getattr(run_ctx, "backend", None) or backend,
                    )
                expected_tip = _git_stdout(Path(worktree_path), "rev-parse", "HEAD")
                if detached_completion_record is not None and detached_completion_job_id is not None:
                    detached_spec = detached_completion_record.get("spec") or {}
                    detached_paths = _detached_artifact_paths(detached_spec.get("argv"), Path(worktree_path))
                    checkpoint_refusal = _detached_checkpoint_refusal(
                        worktree_path=Path(worktree_path),
                        patch_file=detached_paths.get("patch"),
                        job_id=detached_completion_job_id,
                        start_head=detached_completion_start_head,
                        checkpoint_head=_recorded_detached_checkpoint(
                            read_pass_state(resolved_state_dir, resolved_pass_id) or {}, detached_completion_job_id
                        ),
                        expected_tip=expected_tip,
                    )
                    if checkpoint_refusal is not None:
                        outcome = OffloadOutcome.NEEDS_GUIDANCE.value
                        failed_stage = "self_verify"
                        error_reason = checkpoint_refusal
                        break
                    checkpoint_state = read_pass_state(resolved_state_dir, resolved_pass_id) or {}
                    if (
                        checkpoint_state.get("detached_checkpoint") is None
                        or (checkpoint_state.get("detached_checkpoint") or {}).get("prepared") is True
                    ):
                        _publish_running_state(
                            {
                                **checkpoint_state,
                                "detached_checkpoint": {"job_id": detached_completion_job_id, "head": expected_tip},
                            },
                        )
                # [GRPH-01][GRPH-31] Verification → checkpoint → durable row is
                # a causal chain; this row is the prerequisite consumed by review.
                # [GRPH-09] It shares ledger state with review, so serialize one
                # bounded writer before the reviewer can read that state.
                verified_gate_evidence = persist_verified_lane_gate(
                    task_ref,
                    lane_id,
                    session,
                    resolved_pass_id,
                    Path(worktree_path),
                    expected_tip,
                    gate_test_command,
                    gate_verification,
                    deadline=deadline,
                )
                if run_ctx is not None:
                    run_ctx.verified_gate_evidence = verified_gate_evidence
                if not verified_gate_evidence.get("persisted"):
                    outcome = "error"
                    failed_stage = "self_verify"
                    error_reason = (
                        "verified lane gate could not be persisted before review: "
                        f"{verified_gate_evidence.get('reason') or 'unknown persistence failure'}"
                    )
                    break
            # Actual one-pass consumer, after checkpoint and before strict review.
            # Missing/below-floor evidence still reaches the existing reviewer.
            begin_native(run_ctx, deadline=deadline)
            if getattr(run_ctx.native_validation_result, "reason", None) == "battery_cancelled":
                outcome, failed_stage, error_reason = "needs_guidance", "self_verify", "native_validation_cancelled"
                break
            if time.monotonic() >= deadline:
                outcome = "timeout"
                break
            if _live_token_telemetry_supported() and run_ctx.cumulative_tokens >= token_budget:
                budget_trip_cycle_landed = _compute_commit_landed(since=cycle_start_head)
                outcome = "token_budget_exceeded"
                break
            # A producer question is observable before review.  Evaluate the
            # cross-dispatch trigger here so _review_phase cannot submit a
            # blocked handoff and raise StopIteration before escalation runs.
            # Quarantine requires review of the stored bytes. Preserve the
            # normal blocked handoff (and lane_message), never retry a producer.
            if execute_blocked_reason is not None and quarantine_outcome is None:
                escalated, escalation_error = _attempt_escalation({}, review_round=cycle + 1)
                if escalated:
                    if escalation_error is not None:
                        outcome = "error"
                        failed_stage = "review"
                        error_reason = escalation_error
                    else:
                        outcome = "escalated"
                        failed_stage = None
                        error_reason = None
                    break
            # Persist the exact carrier location and review subject before the
            # runner can publish a verdict or begin coordinator writes.
            rescue_identity.update(
                base_sha=start_head_ref, tip_sha=_git_stdout(Path(worktree_path), "rev-parse", "HEAD")
            )
            validation_dispatch = None
            if validation_controller is not None:
                assert validation_operation_id is not None
                changed_files = exec_probe.get("changed_files")
                validation_gate = evaluate_offload_validation_gate(
                    worktree_path=Path(worktree_path),
                    commit_sha=rescue_identity["tip_sha"],
                    operation_id=validation_operation_id,
                    changed_paths=changed_files if isinstance(changed_files, (list, tuple)) else None,
                    cycle_start_sha=(
                        (detached_completion_start_head or cycle_start_head) if cycle == 0 else cycle_start_head
                    ),
                    validation_manifest_path=validation_manifest_path,
                    validation_state_path=validation_state_path,
                    deadline_monotonic=deadline,
                )
                assert validation_gate is not None
                validation_dispatch = validation_gate.get("review_dispatch_payload")
                if validation_dispatch is None:
                    failed_stage = "review"
                    error_reason = validation_gate["reason"]
                    if error_reason == "deadline_exceeded":
                        outcome = OffloadOutcome.TIMEOUT.value
                    elif validation_gate["status"] == "verifier_blocked":
                        outcome = OffloadOutcome.VERIFICATION_HARNESS_ERROR.value
                    else:
                        outcome = OffloadOutcome.VERIFICATION_FAILED.value
                    break
                if time.monotonic() >= deadline:
                    outcome = "timeout"
                    break
            rescue_identity["review_carrier_path"] = (
                str(run_ctx.final_result_path) if run_ctx.final_result_path else None
            )
            _publish_running_state(
                {
                    **rescue_identity,
                    "status": "running",
                    "task_ref": task_ref,
                    "lane_id": lane_id,
                    "session": session,
                    "orchestrator_root": str(orchestrator_root),
                },
            )
            _persist_running_progress(
                model_call_in_flight={
                    "cycle": cycle + 1,
                    "phase": "review",
                    "started_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                }
            )
            review_stopped = False
            try:
                if detached_completion_record is not None and detached_completion_record.get("rc") == 4:
                    needs_guidance = exec_probe.get("handoff_action") == "needs_guidance"
                    if not _detached_rc4_review_exempt(
                        lane_kind, lane_kind_confirmed, is_review_gate=detached_review_gate
                    ):
                        # Admission checked the artifact before install. Recheck
                        # the current bytes before treating them as a handoff.
                        spec = detached_completion_record.get("spec")
                        paths = _detached_artifact_paths(
                            spec.get("argv") if isinstance(spec, dict) else None, Path(worktree_path)
                        )
                        if not (needs_guidance and _detached_rc4_has_typed_needs_guidance(paths.get("result"))):
                            outcome = "transport_failure"
                            failed_stage = "execute"
                            error_reason = "detached remote job exited rc=4 without a typed needs_guidance handoff"
                            break
                    if needs_guidance:
                        wd._handoff_phase(run_ctx, False)
                        raise StopIteration("needs_guidance")
                while True:
                    if (
                        validation_dispatch is not None
                        and validation_controller is not None
                        and (
                            validation_controller.pending_step().review_dispatch_payload != validation_dispatch
                            or _git_stdout(Path(worktree_path), "rev-parse", "HEAD", deadline=deadline)
                            != rescue_identity["tip_sha"]
                        )
                    ):
                        validation_gate = _validation_gate_refusal(
                            "review_authorization_changed",
                            validation_dispatch["operation_id"],
                            receipt=validation_dispatch["validation_receipt"],
                        )
                        outcome = OffloadOutcome.VERIFICATION_FAILED.value
                        failed_stage, error_reason = "review", validation_gate["reason"]
                        _persist_running_progress(model_call_in_flight=None)
                        review_stopped = True
                        break
                    try:
                        review_output = wd._review_phase(run_ctx)
                    except StopIteration as stop:
                        candidate_reason = _review_admission_defer_reason(stop)
                        if (
                            candidate_reason is None
                            or not _compute_commit_landed(since=cycle_start_head)
                            or not _self_verify_not_failed(self_verify_result)
                        ):
                            raise
                        review_defer_reason = candidate_reason
                        if review_defer_retries is None:
                            review_defer_retries = 0
                        _persist_running_progress(model_call_in_flight=None)
                        _mark_durable_output(review_output)
                        _mark_durable_output(_safe_final_result(run_ctx))
                        if review_defer_retries >= len(REVIEW_DEFER_RETRY_DELAYS_SECONDS):
                            outcome = "completed_unreviewed"
                            failed_stage = "review"
                            error_reason = None
                            review_stopped = True
                            break
                        delay = REVIEW_DEFER_RETRY_DELAYS_SECONDS[review_defer_retries]
                        if time.monotonic() + delay >= deadline:
                            outcome = "completed_unreviewed"
                            failed_stage = "review"
                            error_reason = None
                            review_stopped = True
                            break
                        _review_defer_wait(delay)
                        if time.monotonic() >= deadline:
                            outcome = "completed_unreviewed"
                            failed_stage = "review"
                            error_reason = None
                            review_stopped = True
                            break
                        review_defer_retries += 1
                        _persist_running_progress(
                            model_call_in_flight={
                                "cycle": cycle + 1,
                                "phase": "review",
                                "started_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                            }
                        )
                        continue
                    from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
                        review_result_is_harvestable,
                    )

                    # Validate the original document before adding durable write metadata.
                    review_harvestable = review_result_is_harvestable(review_output)
                    review_output = _stamp_schema_degraded_review(
                        review_output,
                        threat_model_pin=rescue_identity.get("threat_model_pin"),
                        task_ref=task_ref,
                        lane_id=lane_id,
                        session=session,
                        orchestrator_root=Path(orchestrator_root),
                    )
                    break
                if review_stopped:
                    break
                _persist_running_progress(model_call_in_flight=None)
                _mark_durable_output(review_output)
            except StopIteration as stop:
                blocked_kind = str(stop.args[0]) if stop.args else "needs_guidance"
                if blocked_kind in {
                    "admission_deferred",
                    "redispatch_exhausted",
                    "needs_guidance",
                    "scope_violation",
                }:
                    # These controlled StopIteration exits occur before a review
                    # model call. Their review write-ahead marker is not evidence
                    # of an unfinished call, including when execute reports no
                    # usage delta.
                    _persist_running_progress(model_call_in_flight=None)
                _mark_durable_output(review_output)
                _mark_durable_output(_safe_final_result(run_ctx))
                # _review_phase raises only after submitting a BLOCKED handoff
                # (needs_guidance / scope_violation, outcome="failed"). A clean
                # exit code means the SUBMISSION succeeded, not that the work is
                # merge-ready — the lane is waiting on the orchestrator.
                # S3b-2 also raises StopIteration("admission_deferred") for a
                # retryable VM memory-pressure defer (no handoff submitted).
                if blocked_kind == "admission_deferred":
                    # Retryable VM memory-pressure defer from the remote adapter: no commit
                    # landed, recoverable via a fresh re-dispatch. Clean deferred outcome
                    # (mirrors the pre-turn admission_deferred); no salvage checkpoint needed.
                    outcome = "admission_deferred"
                    final_result = _safe_final_result(run_ctx)
                    raw_payload = final_result.get("raw_payload") if isinstance(final_result, dict) else None
                    admission_defer_reason = (
                        str(raw_payload.get("defer_reason"))
                        if isinstance(raw_payload, dict) and raw_payload.get("defer_reason")
                        else "unknown"
                    )
                    failed_stage = "execute"
                    error_reason = admission_defer_summary(
                        str(getattr(run_ctx, "backend", None) or backend), admission_defer_reason
                    )
                    break
                if not dry_run and quarantine_outcome is None:
                    escalated, escalation_error = _attempt_escalation({}, review_round=cycle + 1)
                    if escalated:
                        if escalation_error is not None:
                            outcome = "error"
                            failed_stage = "review"
                            error_reason = escalation_error
                        else:
                            outcome = "escalated"
                            failed_stage = None
                            error_reason = None
                        break
                # Review product is decided by harvest, not by handoff-submit exit.
                # handoff_exit is the submit subprocess status only; a review lane may
                # already have recorded findings via _harvest_review_findings. Do not
                # gate the clean-tree review branch on exit 0 (surface submit failure
                # on the payload instead). composer_violation_quarantined stays under
                # the exit-0 guard. `not checkpoints` is required for the review
                # branch because it asks specifically whether an implementation
                # checkpoint exists; pre_exec_head is re-baselined inside the
                # cycle loop, so a multi-cycle lane that already checkpointed
                # can still satisfy HEAD == pre_exec_head.
                try:
                    review_branch_applies = (
                        review_lane
                        and not checkpoints
                        and not _worktree_dirty(Path(worktree_path))
                        and _git_stdout(Path(worktree_path), "rev-parse", "HEAD") == pre_exec_head
                    )
                except WorktreeUnrecoverableError:
                    raise
                except RuntimeError as guard_exc:
                    outcome = "error"
                    failed_stage = "review"
                    error_reason = f"review-lane classification guard failed: {guard_exc}"
                    break
                if review_branch_applies:
                    # implementation note R3 [PR-0155-02/OBS-04]: a review lane that changed
                    # nothing is a COMPLETED review when the findings block is
                    # parseable (even an empty array = "reviewed clean") AND the
                    # reviewer declared a complete verdict, regardless of whether
                    # the handoff-submit subprocess exited 0.
                    # Fail-closed [SECD-05]: only recorded / reviewed_clean may
                    # become review_complete, and only with an explicit complete
                    # verdict; harvest_failed never can. An incomplete review
                    # keeps its findings (durable_output) and leaves the lane open.
                    _capture_agent_stream()
                    rescue_identity.update(base_sha=start_head_ref, tip_sha=pre_exec_head)
                    _publish_running_state(
                        {
                            **rescue_identity,
                            "status": "running",
                            "task_ref": task_ref,
                            "lane_id": lane_id,
                        },
                    )
                    final_result = _safe_final_result(run_ctx)
                    completion = _review_completion(final_result)
                    publication = None
                    if completion["complete"]:
                        from .native_review_evidence import project_branch_judgment, publish_branch_judgment

                        branch = str(rescue_identity.get("branch") or "")
                        verdict = completion["verdict"] if completion["verdict"] in _REVIEW_COMPLETE_TOKENS else None
                        if verdict is None and type(final_result.get("converged")) is bool:
                            if final_result["converged"]:
                                verdict = "pass_with_findings" if final_result.get("findings") else "pass"
                            else:
                                verdict = "fail"
                        publication = publish_branch_judgment(
                            resolved_pass_id,
                            task_ref=task_ref,
                            session=session,
                            subject_path=branch,
                            actor={"lane_id": lane_id, "branch": branch, "commit_sha": pre_exec_head},
                            verdict=verdict,
                            producer="managed",
                            receipt=review_cycle_receipt,
                            judge_pin={
                                "backend": run_ctx.backend,
                                "model": run_ctx.model,
                                "effort": getattr(run_ctx, "cycle_reasoning_effort", None) or run_ctx.reasoning_effort,
                            },
                        )
                    findings_harvest = _harvest_review_findings(
                        final_result,
                        _safe_latest_worker_report(task_ref, lane_id),
                        task_ref=task_ref,
                        lane_id=lane_id,
                        session=session,
                        orchestrator_root=Path(orchestrator_root),
                        receipt_path=resolved_state_dir / f"review-receipt-{resolved_pass_id}.json",
                        receipt_identity={
                            **rescue_identity,
                            "pass_id": resolved_pass_id,
                            "base_sha": start_head_ref,
                            "tip_sha": pre_exec_head,
                        },
                    )
                    review_product_harvest = True
                    if (
                        _harvest_verdict(findings_harvest) in _PASSING_HARVEST_VERDICTS
                        and completion["complete"]
                        and not findings_harvest.get("unrecorded_ids")
                    ):
                        run = project_branch_judgment(
                            publication,
                            finding_ids=findings_harvest.get("recorded_ids")
                            or findings_harvest.get("finding_ids")
                            or [],
                            blocking_ids=[row["finding_id"] for row in findings_harvest.get("blocking_findings", [])],
                        )
                        error = run.get("error") or run.get("reason")
                        if run["status"] == "identity_mismatch":
                            error = "review run receipt identity mismatch"
                        findings_harvest["review_run_receipt"] = {"status": run["status"], "error": error}
                        findings_harvest["judgment_receipt"] = publication
                        if run["status"] == "recorded":
                            findings_harvest["review_run_id"] = run["review_run_id"]
                        else:
                            logger.warning(
                                "review run receipt %s task_ref=%s lane_id=%s: %s",
                                run["status"],
                                task_ref,
                                lane_id,
                                error,
                            )
                    if _harvest_block_parsed(findings_harvest):
                        durable_output = True
                        if completion["complete"]:
                            outcome = "review_complete"
                            failed_stage = None
                            error_reason = None
                        else:
                            outcome = "needs_guidance"
                            failed_stage = "review"
                            error_reason = f"review not complete ({completion['reason']}); findings recorded"
                    elif run_ctx.handoff_exit == 0:
                        # A reviewer that reported nothing structured genuinely
                        # needs guidance ([CON-05]: needs_guidance meanings kept).
                        outcome = "needs_guidance"
                        failed_stage = "review"
                        if isinstance(findings_harvest, dict) and findings_harvest.get("reason") in {
                            "record_failed",
                            "record_pending",
                        }:
                            # Block WAS parseable; persistence failed (grok/F5) — do
                            # not claim "no parseable findings block".
                            error_reason = "review findings block parseable but recording failed (record_failed)"
                        elif (
                            isinstance(findings_harvest, dict)
                            and findings_harvest.get("reason") == "harvest_source_missing"
                        ):
                            error_reason = "review findings source unavailable (harvest_source_missing)"
                        else:
                            error_reason = "review lane submitted no parseable findings block"
                    else:
                        # No product + failed submit: still an error (rescue is scoped
                        # to a review that actually produced its findings block).
                        # Preserve record_failed specificity so a parseable block
                        # whose WRITE failed is not mislabeled as "no parseable block".
                        outcome = "error"
                        failed_stage = "review"
                        if isinstance(findings_harvest, dict) and findings_harvest.get("reason") in {
                            "record_failed",
                            "record_pending",
                        }:
                            error_reason = (
                                "review findings block parseable but recording failed (record_failed); "
                                "handoff submit also failed"
                            )
                        elif (
                            isinstance(findings_harvest, dict)
                            and findings_harvest.get("reason") == "harvest_source_missing"
                        ):
                            error_reason = "review findings source unavailable (harvest_source_missing); handoff submit also failed"
                        else:
                            error_reason = _handoff_failure_reason(run_ctx)
                elif run_ctx.handoff_exit == 0:
                    violation = wd._grok_build_contamination_info(run_ctx)
                    # implementation note S2: Composer attestation retired. Only real
                    # grok-build contamination quarantines durable output
                    # ([OBS-08]); missing/format-drift attestation is no longer
                    # a pass outcome branch.
                    if (
                        violation is not None
                        and durable_output
                        and str(violation.get("branch") or "") == "contamination"
                    ):
                        composer_violation_result = violation
                        outcome = "composer_violation_quarantined"
                        failed_stage = "attestation"
                        error_reason = (
                            f"{model_routing.ModelId.GROK_BUILD} contamination after a self-verified checkpoint; "
                            f"branch={violation.get('branch')}; commit preserved for orchestrator review"
                        )
                    else:
                        outcome = "needs_guidance"
                        # A pre-review blocked EXECUTE result (transport failure /
                        # no-commit) is an execute-stage failure with its real
                        # blocker text, not a generic review-stage handoff.
                        failed_stage = "execute" if execute_blocked_reason else "review"
                        error_reason = execute_blocked_reason or (
                            f"worker handed a blocked result back for guidance ({blocked_kind})"
                        )
                else:
                    if blocked_kind == "needs_guidance" and _worker_requested_guidance(run_ctx):
                        outcome = "needs_guidance"
                        failed_stage = "execute" if execute_blocked_reason else "review"
                        error_reason = _handoff_failure_reason(run_ctx)
                    else:
                        outcome = "error"
                        failed_stage = "review"
                        error_reason = _handoff_failure_reason(run_ctx)
                break
            except (RuntimeError, TypeError, ValueError, json.JSONDecodeError, OSError) as exc:
                from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
                    ReviewTransportFailure,
                )

                outcome = "error"
                if isinstance(exc, ReviewTransportFailure):
                    transport_payload = {
                        "transport_failure": True,
                        "provider_error_code": exc.provider_error_code,
                        "retryable": exc.retryable,
                    }
                _mark_durable_output(_safe_final_result(run_ctx))
                failed_stage = "review"
                error_reason = f"review phase failed: {exc}"
                review_product_harvest = bool(_safe_final_result(run_ctx).get("review_result_carrier"))
                break
            # Capture smoke-review degrade discriminator (T1 / [OBS-08]).
            if isinstance(review_output, dict):
                review_status = review_output.get("review")
                if isinstance(review_status, str) and review_status:
                    review_discriminator = review_status
                raw_tail_value = review_output.get("raw_tail")
                if isinstance(raw_tail_value, str) and raw_tail_value:
                    review_raw_tail = raw_tail_value
            if review_discriminator == "refused":
                # A refusal is not review feedback for another execute cycle.
                # Recovery, when allowed, belongs to a fresh bounded dispatch.
                transport_payload = {
                    "refusal_cause": review_output.get("refusal_cause") or "refusal_without_cause",
                    "retryable": review_output.get("retryable") is True,
                }
                outcome = "error"
                failed_stage = "review"
                error_reason = f"review refused: {transport_payload['refusal_cause']}"
                break
            completion = _review_completion(
                {key: value for key, value in review_output.items() if key != "review_result_carrier"}
            )
            carrier_completion = _review_completion({**review_output, "review_result_carrier": True})
            if (
                not carrier_completion["complete"]
                or not review_harvestable
                or completion["reason"] in {REVIEW_COMPLETION_INCOMPLETE, REVIEW_COMPLETION_INVALID}
                or completion["verdict"] == "fail"
                or review_output.get("verdict") in {"fail", "incomplete"}
            ):
                outcome = OffloadOutcome.REVIEW_INCOMPLETE.value
                failed_stage = "review"
                error_reason = "review did not produce a complete passing product"
                break
            subject = review_output.get("review_subject")
            if isinstance(subject, dict) and subject.get("scope_kind") == "unresolved_base":
                # No convergence override can establish a missing review boundary.
                outcome = OffloadOutcome.REVIEW_INCOMPLETE.value
                failed_stage = "review"
                error_reason = "review subject base could not be resolved"
                break
            review_findings = review_output.get("findings") if isinstance(review_output, dict) else ()
            if not isinstance(review_findings, (list, tuple)):
                review_findings = ()
            typed_findings = _link_prior_findings(
                [item for item in review_findings if isinstance(item, dict)],
                task_ref=task_ref,
                orchestrator_root=Path(orchestrator_root),
            )
            review_output = {**review_output, "findings": typed_findings}
            from workbay_orchestrator_mcp.orchestration.review_runner import (  # noqa: PLC0415
                blocking_findings as review_blocking_findings,
            )

            blocking_findings = review_blocking_findings(typed_findings)
            if review_output.get("result_parse") == "degraded" and not blocking_findings:
                outcome = OffloadOutcome.REVIEW_INCOMPLETE.value
                failed_stage = "review"
                error_reason = "degraded review cannot establish completion"
                break
            if (
                typed_findings
                and all(
                    str(item.get("severity") or "").strip().lower() in _VALID_HARVEST_SEVERITIES
                    for item in typed_findings
                )
                and not blocking_findings
            ):
                # D6's predicate is authoritative at every severity. Convergence
                # only stops rework; the real self-verify and final gate still run.
                review_output = dict(review_output)
                review_output["converged"] = True
                review_output["tech_debt_findings"] = typed_findings
            elif blocking_findings and not review_output.get("converged", False):
                completed_review_rounds += 1

            if validation_dispatch is not None and validation_controller is not None:
                validated_commit = validation_dispatch["commit_sha"]
                if (
                    not isinstance(subject, dict)
                    or subject.get("tip_ref") != validated_commit
                    or _git_stdout(Path(worktree_path), "rev-parse", "HEAD", deadline=deadline) != validated_commit
                ):
                    outcome = OffloadOutcome.REVIEW_INCOMPLETE.value
                    failed_stage, error_reason = "review", "review subject does not match the validated commit"
                    break
                verdict = "pass" if review_output.get("converged") is True else "block"
                review_id = validation_dispatch["operation_id"]
                settled = settle_review_with_validation_gate(
                    controller=validation_controller,
                    verdict=verdict,
                    operation_id=review_id,
                    commit_sha=validated_commit,
                    finding_ids=tuple(str(row["finding_id"]) for row in blocking_findings if "finding_id" in row),
                    counterexample=_validation_counterexample(review_output) if verdict == "block" else None,
                )
                settlement = settled.review_settlement
                next_operation = settled.state.active_operation_id
                if (
                    settlement is not None
                    and settlement.operation_id == review_id
                    and settlement.commit_sha == validated_commit
                    and settlement.verdict == verdict
                    and settled.state.phase == "converged"
                ):
                    validation_review_disposition = settlement.disposition
                    review_output["converged"] = True
                elif (
                    settled.state.phase == "executing"
                    and next_operation is not None
                    and ReviewLoopDispatch("execute", next_operation) in settled.effects
                ):
                    validation_review_disposition = "retry"
                    validation_operation_id = next_operation
                    continue
                elif settled.state.phase == "escalated" and "escalated" in settled.effects:
                    validation_review_disposition = "escalated"
                    validation_review_reason = settled.state.escalation_reason
                    outcome = OffloadOutcome.ESCALATED.value
                    failed_stage, error_reason = "review", validation_review_reason
                    break
                elif (
                    settled.state.phase == "paused_by_operator"
                    and next_operation == review_id
                    and "ignored_stale_event" not in settled.effects
                ):
                    validation_review_disposition = "paused_by_operator"
                    outcome = OffloadOutcome.NEEDS_GUIDANCE.value
                    failed_stage, error_reason = "review", validation_review_disposition
                    break
                else:
                    validation_review_disposition = "ignored_stale_event"
                    outcome = OffloadOutcome.REVIEW_INCOMPLETE.value
                    failed_stage, error_reason = "review", "validation review operation did not settle"
                    break

            escalated, escalation_error = (
                (False, None)
                if validation_review_disposition == "advisory_unreproduced"
                else _attempt_escalation(review_output, review_round=cycle + 1)
            )
            if escalated:
                if escalation_error is not None:
                    outcome = "error"
                    failed_stage = "review"
                    error_reason = escalation_error
                else:
                    outcome = "escalated"
                    failed_stage = None
                    error_reason = None
                break
            if review_output.get("converged", False):
                check_ok = wd._verify_phase(run_ctx, review_output)
                post_review_gate = check_ok
                wd._handoff_phase(run_ctx, check_ok)
                # handoff_exit==0 only means the submission landed. _handoff_phase
                # submits a needs_guidance handoff when verification failed, so a
                # clean exit with check_ok False is a blocked result, NOT ready.
                # Classify the post-review gate before submit-exit: a failed gate
                # plus a failed (or unknown) submit stays a verification class,
                # not ceremony_failed (REV3-FIX-CEREMONYCLASS-01 F1).
                if not check_ok:
                    # BR-0108-S1-01: skipped_unparseable only softens smoke-review
                    # parse; it never overrides lane-check failure ([OBS-08]).
                    # A typed verification outcome needs receiver evidence that
                    # this pass actually ran. Preserve worker blockers in the
                    # result payload, but do not let them hide completed work.
                    outcome, error_reason = _post_review_gate_outcome(
                        check_ok,
                        pass_process_ran=pass_process_ran,
                    )
                    failed_stage = "review"
                elif run_ctx.handoff_exit != 0:
                    outcome = "error"
                    failed_stage = "handoff"
                    error_reason = "final handoff failed after a converged review"
                else:
                    outcome = "handoff_ready"
                break
        else:
            if history_counts_complete:
                outcome = OffloadOutcome.REVIEW_INCOMPLETE.value
                failed_stage = "review"
                error_reason = f"review did not converge after {max_review_cycles} cycles"
                review_residual = _exhaustion_review_residual(review_output, wd=wd, run_ctx=run_ctx)

        # Surface max-turns when it collapsed into a generic review-stage error
        # (remote agent died with max turns; host tree stayed clean so the early
        # checkpoint arm never fired). Prefer the typed stop reason over a
        # handoff-shape mislabel (OFFLOAD-SALVAGE-PROBES-LOCAL-TREE…).
        stop_reason_final = getattr(run_ctx, "execute_stop_reason", None) if run_ctx is not None else None
        if (
            outcome in {OffloadOutcome.ERROR.value, OffloadOutcome.REVIEW_INCOMPLETE.value}
            and failed_stage == "review"
            and (
                stop_reason_final == "max_turns"
                or (isinstance(error_reason, str) and "max turns" in error_reason.casefold())
            )
        ):
            failed_stage = "execute"
            # Bare default only: execute_error is written solely on the adapter-
            # exception path, which always returns False from _execute_phase and
            # is consumed by the early execute-stop arm (break before review).
            # Reaching this reclass arm requires failed_stage == "review", which
            # requires execute returned True — empty intersection with a set field.
            error_reason = _max_turns_execute_error_reason()
            if run_ctx is not None and not getattr(run_ctx, "execute_stop_reason", None):
                run_ctx.execute_stop_reason = "max_turns"

        # Land status BEFORE salvage: ceremony_failed is about durable output the
        # handoff failed to report, not about engine salvage of a dirty tree after
        # the fact (dirty-tree control must stay bare error). ``checkpoints`` is
        # intentionally narrower: review findings can be durable without an
        # implementation checkpoint.
        landed_before_salvage = durable_output

        # Salvage checkpoint: preserve partial implementation work for timeout /
        # budget / error so it is referenced in the outcome rather than lost; a
        # failed salvage downgrades to uncommitted_work. Review lanes retain their
        # dirty review product for terminal harvest instead. Capture the budget trip
        # BEFORE any downgrade so the budget-exceeded handler still fires (the
        # downgrade would flip the guard).
        budget_tripped = outcome == "token_budget_exceeded"
        # implementation note S3a / exit-8: also salvage when self-verify failed after
        # remote exit-3 (agent_exit_with_work). Deliberately excludes max_turns
        # and wall_clock_expiry so the F1 invariant (red time-bound stops stay
        # dirty/uncommitted) holds for both local and remote wall clocks.
        if outcome in ("timeout", "token_budget_exceeded", "error") or (
            outcome == "self_verify_failed" and getattr(run_ctx, "execute_stop_reason", None) in _SALVAGE_STOP_REASONS
        ):
            # A review-lane classification guard failure already means git status
            # was unreadable; re-probing dirty for salvage would raise again and
            # wrongly reclassify the typed review error as uncommitted_work.
            classification_guard_failed = (
                outcome == "error"
                and failed_stage == "review"
                and isinstance(error_reason, str)
                and error_reason.startswith("review-lane classification guard failed:")
            )
            if not classification_guard_failed and failed_stage != "history" and not review_lane:
                try:
                    # Remote backends: probe co-located sandbox first (host worktree
                    # is clean by construction for pre-commit deaths).
                    salvaged = _salvage_checkpoint_if_dirty(
                        getattr(run_ctx, "backend", None) if run_ctx is not None else backend,
                        Path(worktree_path),
                        lane_id,
                        checkpoints,
                        dry_run=dry_run,
                    )
                except RuntimeError as exc:
                    salvaged = False
                    error_reason = f"{outcome}: checkpoint salvage failed: {exc}"
                # Salvage is another durability boundary. Refresh the explicit
                # signal so the post-salvage reclassification below can reason
                # about a salvage checkpoint without consulting ``checkpoints``.
                _mark_durable_output()
                if not salvaged:
                    error_reason = error_reason or f"{outcome}: partial work could not be checkpointed"
                    outcome = "uncommitted_work"
                    failed_stage = failed_stage or "execute"
        if budget_tripped:
            budget_work_landed = _budget_trip_work_landed(
                failed_stage=failed_stage,
                commit_landed=budget_trip_cycle_landed,
                self_verify_result=self_verify_result,
            )
            wd._handle_token_budget_exceeded(run_ctx, work_landed=budget_work_landed)
            # Landed green work whose budget ran out before review is completed
            # work awaiting review, not a budget failure — provided the final
            # handoff the handler just ran did not itself fail (ceremony stays
            # visible as the typed budget stop when it does).
            if (
                budget_work_landed
                and outcome == "token_budget_exceeded"
                and not (
                    getattr(run_ctx, "handoff_attempted", False) is True and getattr(run_ctx, "handoff_exit", None) != 0
                )
            ):
                budget_exhausted = True
                outcome = "completed_unreviewed"
                failed_stage = None
                error_reason = None

        slice_closure: dict[str, Any] | None = None
        # Scope before slice closure so an own open HIGH is not recorded as
        # complete, and a lookup failure is not stored as a clean pass.
        lane_findings_scope = _scope_lane_open_findings(
            task_ref=task_ref,
            lane_id=lane_id,
            orchestrator_root=Path(orchestrator_root),
        )
        outcome_before_scope = outcome
        outcome, failed_stage, error_reason = _apply_lane_findings_scope(
            lane_findings_scope,
            outcome=outcome,
            failed_stage=failed_stage,
            error_reason=error_reason,
        )
        if (
            outcome_before_scope == OffloadOutcome.HANDOFF_READY.value
            and outcome == OffloadOutcome.VERIFICATION_FAILED.value
            and error_reason == _LANE_VERIFICATION_FAILED_REASON
            and lane_findings_scope.lane_high
        ):
            lane_findings_scope = replace(lane_findings_scope, downgraded_from=OffloadOutcome.HANDOFF_READY.value)
        # Closure from the verified commit even when smoke review degraded (T1).
        if outcome == "handoff_ready":
            slice_closure, closure_error = _record_worker_closure(
                task_ref=task_ref,
                lane_id=lane_id,
                session=session,
                backend=run_ctx.backend,
                model=run_ctx.model,
                worktree_path=Path(worktree_path),
                start_head=start_head,
                baseline_report_id=baseline_report_id,
                pass_id=resolved_pass_id,
                verified_gate_command=(
                    str(verified_gate_evidence.get("command"))
                    if isinstance(verified_gate_evidence, dict) and verified_gate_evidence.get("persisted")
                    else None
                ),
            )
            if closure_error is not None:
                outcome = "error"
                failed_stage = "handoff"
                error_reason = closure_error
            # implementation note S2 [REF-19]: handoff_ready_unattested collapsed → handoff_ready.

        # Engoutcome finding 1: work landed + downstream ceremony failure must
        # not collapse to bare error/needs_guidance (orchestrators may discard
        # the committed product). Use pre-salvage land only so a dirty-tree
        # salvage checkpoint does not launder into ceremony_failed [OBS-08].
        operator_paused = validation_review_disposition == "paused_by_operator"
        if outcome in ("error", "needs_guidance") and not operator_paused:
            outcome = _maybe_reclassify_ceremony_failed(
                outcome=outcome,
                failed_stage=failed_stage,
                commit_landed=landed_before_salvage,
                self_verify_result=self_verify_result,
                run_ctx=run_ctx,
                post_review_gate=post_review_gate,
            )

        # OL-PF2: remaining green durable output with a no-question blocked
        # handoff is completed_unreviewed. This post-salvage signal includes an
        # inspectable salvage checkpoint and harvestable review product.
        landed_for_reclass = durable_output
        if outcome == "needs_guidance" and not operator_paused:
            outcome, failed_stage, error_reason = _maybe_reclassify_completed_unreviewed(
                outcome=outcome,
                failed_stage=failed_stage,
                commit_landed=landed_for_reclass,
                self_verify_result=self_verify_result,
                error_reason=error_reason,
                run_ctx=run_ctx,
                wd=wd,
                task_ref=task_ref,
                lane_id=lane_id,
                baseline_report_id=baseline_report_id,
            )

        salvage_candidate: dict[str, Any] | None = None
        if outcome == "needs_guidance" and not operator_paused:
            salvage_candidate = _evaluate_malformed_handoff_salvage(
                task_ref=task_ref,
                lane_id=lane_id,
                worktree_path=Path(worktree_path),
                start_head=start_head,
                baseline_test_id=baseline_test_id,
                baseline_report_id=baseline_report_id,
            )
            if salvage_candidate is not None:
                _record_salvage_audit_decision(
                    task_ref=task_ref,
                    lane_id=lane_id,
                    session=session,
                    evidence=salvage_candidate,
                )

        # The parser records empty blockers as advisory so adapters can pass the
        # handoff onward. Classify only a final blocked implementation pass here:
        # review products, deferred admissions, and durable completed work have
        # already taken their more specific outcomes above.
        if outcome == "needs_guidance" and not operator_paused and not review_lane and guidance_contract_invalid:
            outcome = OffloadOutcome.GUIDANCE_CONTRACT_INVALID.value
            failed_stage = failed_stage or "execute"
            error_reason = "needs_guidance handoff had no substantive blockers"

        # T26 / implementation note S13: handoff_ready → lane status "review" + expose
        # one-call gate close. Settled guidance below can enter review or
        # spend an environment retry, without a merged close. [OBS-08][CON-04]
        lane_status_transition: dict[str, Any] | None = None
        next_lane_action: dict[str, Any] | None = None
        guidance_consumption: dict[str, Any] | None = None
        if outcome == "handoff_ready":
            if getattr(run_ctx, "native_validation_milestone", None) == "gated":
                lane_status_transition = {
                    "ok": True,
                    "status": "gated",
                    "native_validation": run_ctx.native_validation_result.as_dict(),
                }
            else:
                lane_status_transition = _mark_lane_review_on_handoff_ready(
                    task_ref=task_ref,
                    lane_id=lane_id,
                    worktree_path=Path(worktree_path),
                )
            next_lane_action = next_lane_close_action(task_ref=task_ref, lane_id=lane_id)
        elif outcome == "needs_guidance" and not operator_paused and _worker_requested_guidance(run_ctx):
            from workbay_orchestrator_mcp.orchestration.orchestrator_guidance import (  # noqa: PLC0415
                GuidanceFacts,
                decide_guidance,
            )

            blockers = _worker_guidance_blockers(run_ctx)
            landed_commit = _git_stdout(Path(worktree_path), "rev-parse", "HEAD") if _compute_commit_landed() else None
            facts = GuidanceFacts(
                lane_id=lane_id,
                # This pass has no durable guidance-message/report identity.
                # The pure decision is reported only; no effects use this sentinel.
                worker_message_id=0,
                latest_report_id=None,
                combined_text=" ".join(blockers).lower(),
                has_pending_actions=True,
                next_assignment=None,
                redispatch_block_reason=None,
                landed_commit=landed_commit,
                unknown_ancestry=False,
                landing_commit_sha=None,
                branch_tip_sha=landed_commit,
                close_dispatch_ids=(),
                redispatch_close_dispatch_ids=(),
            )
            resolution = decide_guidance(facts)
            next_lane_action = next_lane_guidance_action(
                task_ref=task_ref,
                lane_id=lane_id,
                blockers=blockers,
                resolution={
                    "kind": resolution.kind.value,
                    "reason": resolution.rationale or resolution.decision,
                    "evidence": {"landed_commit": facts.landed_commit, "blockers": list(blockers)},
                },
            )
            guidance_consumption = {"ok": False, "reason": "guidance_unsettled"}
            guidance_effect_error: str | None = None
            if resolution.kind.value == "review":
                next_lane_action["action"] = "review"
                lane_status_transition = _mark_lane_review_on_handoff_ready(
                    task_ref=task_ref,
                    lane_id=lane_id,
                    worktree_path=Path(worktree_path),
                    notes="\n".join(blockers),
                )
                if lane_status_transition.get("ok") is not True:
                    guidance_effect_error = str(lane_status_transition.get("error") or "lane review transition failed")
            elif resolution.kind.value == "blocked":
                from workbay_orchestrator_mcp.orchestration.environment_retry import (  # noqa: PLC0415
                    claim_environment_retry,
                    normalize_environment_cause,
                )

                cause = normalize_environment_cause(" ".join(blockers))
                try:
                    with guidance_db_connection(begin_immediate=True) as conn:
                        retry = claim_environment_retry(
                            conn,
                            task_ref=task_ref,
                            lane_id=lane_id,
                            cause=cause,
                            request_id=dispatch_id or resolved_pass_id,
                        )
                    if retry["granted"]:
                        next_lane_action.update(
                            action="requeue", dispatch_id=retry["dispatch_id"], attempt=retry["attempt"], cause=cause
                        )
                    else:
                        next_lane_action.update(action="escalate", reason=retry["reason"])
                except Exception as exc:  # noqa: BLE001 — a failed spend must never grant a retry
                    guidance_effect_error = f"{type(exc).__name__}: {exc}"
                    next_lane_action.update(action="escalate", reason="environment_retry_claim_failed")

            if next_lane_action["action"] in {"review", "requeue", "escalate"} and guidance_receipt is not None:
                # A replay of a settled completion repeats nothing: its receipt is
                # the outcome, and no row is recorded or consumed twice. [RES-19]
                guidance_consumption = dict(guidance_receipt)
            elif next_lane_action["action"] in {"review", "requeue", "escalate"}:
                # Import at the write boundary, as the daemon guidance path does.
                # Only an acknowledged durable action permits consuming its inputs.
                try:
                    from workbay_handoff_mcp import record_decision  # noqa: PLC0415

                    recorded = _lane_payload_dict(
                        record_decision(
                            session=session,
                            task_ref=task_ref,
                            decision=json.dumps(next_lane_action, sort_keys=True),
                            rationale=resolution.rationale or resolution.decision,
                            event_id=f"offload-guidance:{task_ref}:{lane_id}:{resolved_pass_id}",
                        )
                    )
                    if recorded.get("ok") is not True:
                        guidance_consumption = {
                            "ok": False,
                            "reason": "next_action_record_failed",
                            "error": str(recorded.get("error") or "record_decision did not return ok"),
                        }
                    elif guidance_snapshot_error or guidance_effect_error:
                        guidance_consumption = {
                            "ok": False,
                            "reason": guidance_snapshot_reason if guidance_snapshot_error else "guidance_effect_failed",
                            "error": guidance_snapshot_error or guidance_effect_error,
                        }
                    else:
                        from workbay_orchestrator_mcp.lanes import consume_lane_pass_snapshot  # noqa: PLC0415

                        consumed = _lane_payload_dict(
                            consume_lane_pass_snapshot(
                                lane_id,
                                task_ref=task_ref,
                                message_ids=guidance_message_ids,
                                report_ids=guidance_report_ids,
                            )
                        )
                        if consumed.get("ok") is True:
                            guidance_consumption = {
                                "ok": True,
                                "message_ids": sorted(consumed["closed_message_ids"]),
                                "report_ids": sorted(consumed["acknowledged_report_ids"]),
                            }
                        else:
                            guidance_consumption = {
                                "ok": False,
                                "reason": "pass_snapshot_consume_failed",
                                "error": str(consumed.get("error") or "consume_lane_pass_snapshot did not return ok"),
                            }
                except Exception as exc:  # noqa: BLE001 — report the failed write without losing the pass outcome
                    guidance_consumption = {
                        "ok": False,
                        "reason": "guidance_consumption_failed",
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                if detached_completion_job_id is not None and guidance_consumption.get("ok") is True:
                    # Durable before anything later can fail, so a crash replay of
                    # this completion reports this receipt instead of an empty one.
                    rescue_identity["guidance_consumption"] = guidance_consumption
                    try:
                        _publish_running_state(
                            {**rescue_identity, "status": "running", "task_ref": task_ref, "lane_id": lane_id}
                        )
                    except (LanePassPublicationRefused, OSError):
                        # The terminal publication still carries the receipt.
                        logger.warning(
                            "guidance_consumption_receipt_unpublished pass_id=%s", resolved_pass_id, exc_info=True
                        )
        # implementation note R2/R3: harvest review-lane GROK_REVIEW_FINDINGS_JSON before listing
        # so recorded rows appear in payload["findings"]. A review lane already
        # computed + reused this during outcome classification (do not re-run); every
        # other terminal computes it here. Fail-open — never changes outcome /
        # failed_stage.
        if findings_harvest is None:
            harvest_report: dict[str, Any] | str | None = None
            try:
                harvest_report = _latest_worker_report(task_ref, lane_id)
            except Exception:  # noqa: BLE001 — report load is best-effort for harvest
                harvest_report = None
            _capture_agent_stream()
            try:
                review_tip = _git_stdout(Path(worktree_path), "rev-parse", "HEAD")
            except (OSError, RuntimeError, TypeError, ValueError):
                review_tip = None
            rescue_identity.update(base_sha=start_head_ref, tip_sha=review_tip)
            if review_lane or review_product_harvest:
                _publish_running_state(
                    {
                        **rescue_identity,
                        "status": "running",
                        "task_ref": task_ref,
                        "lane_id": lane_id,
                    },
                )
            findings_harvest = _harvest_review_findings(
                _safe_final_result(run_ctx),
                harvest_report,
                task_ref=task_ref,
                lane_id=lane_id,
                session=session,
                orchestrator_root=Path(orchestrator_root),
                receipt_path=(
                    resolved_state_dir / f"review-receipt-{resolved_pass_id}.json"
                    if review_lane or review_product_harvest
                    else None
                ),
                receipt_identity={
                    **rescue_identity,
                    "pass_id": resolved_pass_id,
                    "base_sha": start_head_ref,
                    "tip_sha": rescue_identity["tip_sha"],
                },
                salvage_unstructured=review_lane or review_product_harvest,
            )

        # Typed harvest verdict [AGT-21][OBS-08]: distinguish reviewed-clean
        # (validated empty array) from harvest-broken so a lost review can never
        # look like a clean merge signal. Emit the real verdict for any review
        # lane (or any terminal that classified on a review product); only
        # non-review terminals emit not_attempted. Findings suppression stays
        # keyed on review_product_harvest alone — widening it would erase
        # pre-existing open rows on unrelated review-lane failure paths.
        if review_lane or review_product_harvest:
            harvest_verdict = _harvest_verdict(findings_harvest)
            review_completion = _review_completion(_safe_final_result(run_ctx))
        else:
            harvest_verdict = HARVEST_VERDICT_NOT_ATTEMPTED
            review_completion = None
        # T4: surface worker-recorded findings on every terminal payload — EXCEPT
        # when a review-product harvest failed: backfilling pre-existing open rows
        # for the task_ref would make a broken review look productive. Implement
        # lanes and non-review terminals keep the usual collect-on-terminal path.
        findings_suppressed_reason: str | None = None
        findings_open_count_at_terminal: int | None = None
        if review_product_harvest and harvest_verdict == HARVEST_VERDICT_HARVEST_FAILED:
            # Count open rows for the discriminator only — do not resurrect them
            # into the payload findings list [OBS-08][AGT-21].
            findings_open_count_at_terminal = len(_collect_pass_findings(task_ref=task_ref))
            findings_suppressed_reason = (
                "salvaged_unstructured"
                if isinstance(findings_harvest, dict) and findings_harvest.get("status") == "salvaged_unstructured"
                else "harvest_failed"
            )
            pass_findings: list[dict[str, Any]] = []
        else:
            # Harvest can record rows after the pre-closure scope. Refresh a
            # successful lookup so those rows are visible, then downgrade again
            # if the refreshed page is this lane's own open HIGH or is incomplete.
            if lane_findings_scope.ok:
                previous_downgrade = lane_findings_scope.downgraded_from
                lane_findings_scope = _scope_lane_open_findings(
                    task_ref=task_ref,
                    lane_id=lane_id,
                    orchestrator_root=Path(orchestrator_root),
                )
                if previous_downgrade == OffloadOutcome.HANDOFF_READY.value and lane_findings_scope.lane_high:
                    lane_findings_scope = replace(lane_findings_scope, downgraded_from=previous_downgrade)
                outcome_before_refresh = outcome
                outcome, failed_stage, error_reason = _apply_lane_findings_scope(
                    lane_findings_scope,
                    outcome=outcome,
                    failed_stage=failed_stage,
                    error_reason=error_reason,
                )
                if (
                    outcome_before_refresh == OffloadOutcome.HANDOFF_READY.value
                    and outcome == OffloadOutcome.VERIFICATION_FAILED.value
                    and error_reason == _LANE_VERIFICATION_FAILED_REASON
                    and lane_findings_scope.lane_high
                ):
                    lane_findings_scope = replace(
                        lane_findings_scope, downgraded_from=OffloadOutcome.HANDOFF_READY.value
                    )
            pass_findings = list(lane_findings_scope.lane_findings) if lane_findings_scope.ok else []
        scoped_blockers = list(lane_findings_scope.task_open_blockers) if lane_findings_scope.ok else []
        payload = _payload(
            outcome,
            run_ctx=run_ctx,
            error=error_reason,
            slice_closure=slice_closure,
            self_verify=self_verify_result,
            post_review_gate=post_review_gate if isinstance(post_review_gate, dict) else None,
            composer_violation=composer_violation_result,
            continuation_dispatch_id=continuation_dispatch_id,
            failed_stage=failed_stage,
            review=review_discriminator,
            findings=pass_findings,
            task_open_blockers=scoped_blockers,
            findings_scope=_findings_scope_document(lane_findings_scope),
            raw_tail=review_raw_tail,
            receipt_turns=int(persisted_escalation_history["turns"]) + len(escalation_turns),
            receipt_rounds=int(persisted_escalation_history["rounds"]) + completed_review_rounds,
            receipt_escalated_from=(
                escalation_details.get("from_quad")
                if isinstance(escalation_details, dict)
                else persisted_escalation_history.get("escalated_from")
            ),
            receipt_prior_tokens=int(persisted_escalation_history["tokens"]),
            receipt_prior_tokens_complete=bool(persisted_escalation_history.get("tokens_complete", True)),
            receipt_high_findings=(int(persisted_escalation_history["high_findings"]) + current_pass_high_findings),
            reason=history_escalation_reason,
        )
        if review_residual is not None:
            payload["review_residual"] = review_residual
        payload["findings_harvest"] = findings_harvest
        if outcome == "dispatch_refused" and getattr(run_ctx, "dispatch_breaker_refusal", None):
            payload["ok"] = False
            payload.update(run_ctx.dispatch_breaker_refusal)
            if dispatch_reopened is not None:
                payload["dispatch_reopened"] = dispatch_reopened
            if reopen_error is not None:
                payload["reopen_error"] = reopen_error
        payload["harvest_verdict"] = harvest_verdict
        if review_completion is not None:
            payload["review_verdict"] = review_completion["verdict"]
            payload["review_completion_reason"] = review_completion["reason"]
        # Finding persistence is post-pass ceremony.  A uniqueness collision or
        # other batch write failure must never rewrite the worker's established
        # outcome or erase commit_landed; expose the independent ceremony axis.
        if _harvest_ceremony_failed(findings_harvest):
            payload["ceremony_status"] = CEREMONY_STATUS_FAILED
        if outcome == "admission_deferred" and admission_defer_reason:
            payload["defer_reason"] = admission_defer_reason
        elif review_defer_reason is not None:
            payload["defer_reason"] = review_defer_reason
        if review_defer_retries is not None:
            payload["review_defer_retries"] = review_defer_retries
        if outcome == "rate_limited":
            payload["rate_limit_detail"] = rate_limit_detail
            payload["rate_limit_reset"] = rate_limit_reset
            payload["retry_after_s"] = _retry_after_seconds(rate_limit_reset, header=rate_limit_reset_header)
        if transport_payload:
            for field_name in (
                "provider_error_code",
                "transport_failure",
                "auth_failed",
                "policy_refused",
                "refusal_cause",
                "retryable",
            ):
                if field_name in transport_payload:
                    payload[field_name] = transport_payload[field_name]
        if transport_payload.get("provider_error_code") == "provider_model_refused":
            payload.update(
                reason="provider_model_refused",
                retryable=True,
                retry_after_seconds=transport_payload.get("retry_after_seconds", 120),
            )
        # E8ROUTE-LOCAL-02: typed channel distinct from free-form error prose.
        if execute_failure_reason:
            payload["failure_reason"] = execute_failure_reason
        if history_escalation_reason:
            payload["failure_reason"] = history_escalation_reason
            payload["abandoned_pass_question_count_unknown_pass_ids"] = list(unknown_question_pass_ids)
        if findings_suppressed_reason is not None:
            payload["findings_suppressed_reason"] = findings_suppressed_reason
            payload["findings_open_count_at_terminal"] = findings_open_count_at_terminal
        # Degrade loudly [AGT-10]: handoff_submit_failed is a fact about the submit
        # subprocess, not a property of one outcome. Surface the discriminator on
        # every terminal payload whenever a submit was attempted and returned nonzero.
        # handoff_attempted is required because handoff_exit defaults to 1 (fail-closed).
        if (
            run_ctx is not None
            and getattr(run_ctx, "handoff_attempted", False)
            and getattr(run_ctx, "handoff_exit", 0) not in (0, None)
        ):
            payload["handoff_submit_failed"] = True
            payload["handoff_exit"] = int(run_ctx.handoff_exit)
        handoff_stderr_head = getattr(run_ctx, "handoff_stderr_head", None)
        if isinstance(handoff_stderr_head, str) and handoff_stderr_head:
            payload["handoff_stderr_head"] = handoff_stderr_head
        if salvage_candidate is not None:
            payload["salvage_candidate"] = salvage_candidate
        if lane_status_transition is not None:
            payload["lane_status"] = lane_status_transition.get("status")
            payload["lane_status_transition"] = lane_status_transition
        if next_lane_action is not None:
            payload["next_lane_action"] = next_lane_action
        if guidance_consumption is not None:
            payload["guidance_consumption"] = guidance_consumption
        if escalation_details is not None:
            payload["escalation"] = escalation_details
        return payload

    # Per-lane exclusive lock: the engine drives _setup_worker_run/_execute_phase
    # directly, bypassing the daemon main()'s WorkerLock. Without this, a concurrent
    # daemon single-pass and an engine pass could act on the same lane at once.
    lock = wd.WorkerLock(lane_id, resolved_state_dir)
    sweep_context_token = _ACTIVE_OFFLOAD_PASS_SWEEP_STATE.set(pass_sweep_state)
    detached_job_context_token = _ACTIVE_DETACHED_JOB_ID.set(detached_completion_job_id)
    checkpoint_pass_token = _ACTIVE_DETACHED_CHECKPOINT_PASS.set(
        (resolved_state_dir, resolved_pass_id) if detached_completion_job_id is not None else None
    )
    production_history_token = _ACTIVE_PRODUCTION_HISTORY.set(production_history)
    mode_selection_token = ACTIVE_REMOTE_EXEC_SELECTION.set(mode_selection)
    try:
        if not lock.acquire():
            if detached_completion_job_id is not None:
                # No pass started: do not persist a terminal receipt via _finish.
                return {
                    "ok": True,
                    "terminal": False,
                    "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                    "reason": "lane_locked",
                    "job_id": detached_completion_job_id,
                }
            return _finish(
                _payload(
                    "no_actionable_work",
                    error=f"lane '{lane_id}' is locked by another worker/daemon; pass not started",
                )
            )
        try:
            if detached_begin or detached_completion_job_id is not None:
                previous_pass = read_pass_state(resolved_state_dir, resolved_pass_id) or {}
                previous_result = previous_pass.get("result")
                previous_job_id = previous_pass.get("job_id")
                previous_attempt = previous_pass.get("attempt")
                previous_is_pending = (
                    isinstance(previous_result, dict)
                    and previous_result.get("outcome") == OffloadOutcome.REMOTE_JOB_PENDING.value
                )
                if (
                    previous_pass.get("status") == "done"
                    and isinstance(previous_result, dict)
                    and not previous_is_pending
                ):
                    # A pass id is an idempotency key. Once a begin returned a
                    # terminal receipt, redispatch returns that receipt rather
                    # than opening another attempt under the same id.
                    if previous_pass.get("task_ref") != task_ref or previous_pass.get("lane_id") != lane_id:
                        return dict(previous_result)
                    return _terminal_production_view(
                        previous_result,
                        task_ref=task_ref,
                        lane_id=lane_id,
                        pass_id=resolved_pass_id,
                        job_id=previous_job_id,
                    )
                is_requested_completion = (
                    detached_completion_job_id is not None and previous_job_id == detached_completion_job_id
                )
                if detached_completion_job_id is not None and not is_requested_completion:
                    return _finish(
                        _payload(
                            "error",
                            error="detached completion job does not match the pass state job id",
                            failed_stage="execute",
                            job_id=detached_completion_job_id,
                        )
                    )
                if (
                    isinstance(previous_job_id, str)
                    and previous_job_id
                    and not isinstance(previous_attempt, bool)
                    and isinstance(previous_attempt, int)
                ):
                    ledger = RemoteJobLedger(resolved_state_dir / "remote-jobs")
                    try:
                        existing_job = ledger.read_job(previous_job_id)
                    except RemoteJobLedgerError as exc:
                        if exc.reason != "job_not_found" or previous_is_pending:
                            return _finish(
                                _payload(
                                    "error",
                                    error=f"detached pass job ledger is unavailable: {exc.reason}",
                                    failed_stage="execute",
                                    job_id=previous_job_id,
                                    attempt=previous_attempt,
                                )
                            )
                        existing_job = None
                    except OSError as exc:
                        return _finish(
                            _payload(
                                "error",
                                error=f"detached pass job ledger could not be read: {type(exc).__name__}: {exc}",
                                failed_stage="execute",
                                job_id=previous_job_id,
                                attempt=previous_attempt,
                            )
                        )
                    if existing_job is not None:
                        stage = existing_job.get("stage")
                        job_rc = existing_job.get("rc")
                        job_is_open = stage in {"intent", "submitted"} or (
                            stage == "done" and job_rc == 0
                        )
                        rc4_admitted = False
                        if is_requested_completion and stage in {"done", "completed"} and job_rc == 4:
                            # Capture the persisted gate kind before the engine
                            # publishes its own running state.
                            detached_review_gate = _is_detached_review_gate(previous_pass)
                            lane_kind_for_rc4, lane_kind_confirmed = _lane_kind(
                                Path(orchestrator_root), task_ref, lane_id
                            )
                            if _detached_rc4_review_exempt(
                                lane_kind_for_rc4, lane_kind_confirmed, is_review_gate=detached_review_gate
                            ):
                                rc4_admitted = True
                            elif lane_kind_confirmed and lane_kind_for_rc4 == "implement":
                                job_spec = existing_job.get("spec")
                                job_argv = job_spec.get("argv") if isinstance(job_spec, dict) else None
                                rc4_paths = _detached_artifact_paths(job_argv, Path(worktree_path))
                                rc4_admitted = _detached_rc4_has_typed_needs_guidance(rc4_paths.get("result"))
                        if (
                            is_requested_completion
                            and stage in {"done", "completed"}
                            and ((stage == "completed" and job_rc != 4) or job_rc == 0 or rc4_admitted)
                        ):
                            detached_completion_record = existing_job
                            detached_job_id = previous_job_id
                            detached_job_attempt = previous_attempt
                        elif is_requested_completion and stage in {"done", "completed"} and job_rc == 4:
                            # T4: the refused rc=4 turn still spent tokens; record them
                            # (labelled with the refusal) before the typed failure.
                            _record_refused_detached_spend(
                                existing_job,
                                orchestrator_root=Path(orchestrator_root),
                                worktree_path=Path(worktree_path),
                                task_ref=task_ref,
                                lane_id=lane_id,
                                session=session,
                                backend=backend,
                                model=model,
                                job_id=previous_job_id,
                                attempt=previous_attempt,
                                result_outcome="detached_rc4_untyped_handoff",
                            )
                            return _finish(
                                _payload(
                                    "transport_failure",
                                    error="detached remote job exited rc=4 without a typed needs_guidance handoff",
                                    failed_stage="execute",
                                    job_id=previous_job_id,
                                    attempt=previous_attempt,
                                )
                            )
                        elif job_is_open and (previous_pass.get("status") == "running" or previous_is_pending):
                            detached_job_id = previous_job_id
                            detached_job_attempt = previous_attempt
                            return _finish(
                                _payload(
                                    OffloadOutcome.REMOTE_JOB_PENDING.value,
                                    failed_stage="execute",
                                    job_id=detached_job_id,
                                    attempt=detached_job_attempt,
                                )
                            )
                        if previous_is_pending and detached_completion_record is None:
                            return _finish(
                                _payload(
                                    "error",
                                    error=f"detached pass job is no longer open (stage={stage})",
                                    failed_stage="execute",
                                    job_id=previous_job_id,
                                    attempt=previous_attempt,
                                )
                            )
                        if (
                            previous_pass.get("status") == "running"
                            and stage == "done"
                            and detached_completion_record is None
                        ):
                            if existing_job.get("rc") == 75:
                                return _finish(
                                    _payload(
                                        OffloadOutcome.ADMISSION_DEFERRED.value,
                                        error=admission_defer_summary(backend, "vm_admission_refused"),
                                        failed_stage="execute",
                                        reason="vm_admission_refused",
                                        job_id=previous_job_id,
                                        attempt=previous_attempt,
                                    )
                                )
                            return _finish(
                                _payload(
                                    OffloadOutcome.ERROR.value,
                                    error=f"detached remote job submit closed with rc={existing_job.get('rc')}",
                                    failed_stage="execute",
                                    job_id=previous_job_id,
                                    attempt=previous_attempt,
                                )
                            )
                        if (
                            previous_pass.get("status") == "running"
                            and stage in {"completed", "dead_letter"}
                            and detached_completion_record is None
                        ):
                            return _finish(
                                _payload(
                                    "error",
                                    error=f"detached pass job cannot be adopted (stage={stage})",
                                    failed_stage="execute",
                                    job_id=previous_job_id,
                                    attempt=previous_attempt,
                                )
                            )
                if detached_completion_record is None:
                    identity = RemoteJobIdentity(
                        task_ref=task_ref,
                        lane_id=lane_id,
                        pass_id=resolved_pass_id,
                        attempt=0,
                    )
                    detached_job_id = identity.job_id
                    detached_job_attempt = identity.attempt
            if validation_manifest_path is not None and not dry_run:
                _require_publication_authority()
                try:
                    validation_manifest_path = Path(validation_manifest_path).resolve()
                    if validation_state_path is None:
                        state_key = hashlib.sha256(resolved_pass_id.encode()).hexdigest()
                        validation_state_path = resolved_state_dir / f"validation-review-{state_key}.json"
                    validation_state_path = Path(validation_state_path).resolve()
                    validation_controller = _offload_validation_controller(
                        Path(worktree_path), validation_manifest_path, validation_state_path
                    )
                    if detached_completion_job_id is not None:
                        # The remote result must echo the execution issued at submit time.
                        validation_operation_id = (accepted.get("completion_config") or {}).get(
                            "validation_operation_id"
                        )
                    elif start_head_ref is not None:
                        # Canon v0.27.1 [OBS-09], Independent watcher the optimizer cannot tune
                        # (Thinking in Systems, ch. 6). Freeze the oracles before producer access.
                        validation_start = validation_controller.start_execution(base_commit_sha=start_head_ref)
                        if validation_start.state.phase == "executing":
                            validation_operation_id = validation_start.state.active_operation_id
                    if not isinstance(validation_operation_id, str):
                        raise ValueError("Validation execution operation is unavailable")
                except (OSError, ValueError, RuntimeError):
                    validation_gate = _validation_gate_refusal("validation_execution_unavailable", None)
                    return _finish(
                        _payload("dispatch_refused", reason=validation_gate["reason"], failed_stage="execute")
                    )
                rescue_identity["completion_config"].update(
                    validation_manifest_path=str(validation_manifest_path),
                    validation_state_path=str(validation_state_path),
                    validation_operation_id=validation_operation_id,
                )
            # Capture this dispatch's manifest before the outer first running
            # publication, not only the later publication inside _execute_pass.
            # Routing still uses the same get_lane_config observation below.
            from workbay_orchestrator_mcp.orchestration.lane_manifest import get_lane_config

            try:
                manifest_routing = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root))
            except FileNotFoundError:
                manifest_routing = None
            if isinstance(manifest_routing, dict) and "lineage" in manifest_routing:
                rescue_identity["lineage"] = copy.deepcopy(manifest_routing["lineage"])
            _publish_running_state(
                {
                    **rescue_identity,
                    "status": "running",
                    "task_ref": task_ref,
                    "lane_id": lane_id,
                    "session": session,
                    **(
                        {"job_id": detached_job_id, "attempt": detached_job_attempt}
                        if detached_job_id is not None and detached_job_attempt is not None
                        else {}
                    ),
                },
            )
            try:
                result = _execute_pass()
            except _PassAuthorityChanged as exc:
                result = _payload("error", run_ctx=run_ctx, error=str(exc), failed_stage="execute")
                if "invocation_token" in exc.fields:
                    # Another invocation owns the durable record; never overwrite it.
                    return result
            except _DetachedArtifactPersistenceError:
                # The receiver has not committed its consequence. The outer job
                # completion publishes a durable retry hold, never a terminal error.
                raise
            except WorktreeUnrecoverableError as exc:
                result = _payload(
                    "worktree_unrecoverable",
                    run_ctx=run_ctx,
                    error=str(exc),
                    failed_stage="execute",
                )
            except Exception as exc:  # noqa: BLE001 - a crash must publish terminal state, never leave the pass 'running'
                result = _payload("error", run_ctx=run_ctx, error=f"offload pass crashed: {type(exc).__name__}: {exc}")
            return _finish(result)
        finally:
            lock.release()
    finally:
        ACTIVE_REMOTE_EXEC_SELECTION.reset(mode_selection_token)
        _ACTIVE_PRODUCTION_HISTORY.reset(production_history_token)
        if review_cycle_context_token is not None:
            ACTIVE_DISPATCH.reset(review_cycle_context_token)
        _ACTIVE_DETACHED_CHECKPOINT_PASS.reset(checkpoint_pass_token)
        _ACTIVE_DETACHED_JOB_ID.reset(detached_job_context_token)
        _ACTIVE_OFFLOAD_PASS_SWEEP_STATE.reset(sweep_context_token)


# Per-queue cap for terminal backlog maintenance at the end of an engine pass.
TERMINAL_QUEUE_DRAIN_LIMIT = 128


# Bound automatic custody retries across processes: eight failed receives or one
# hour from the first hold, whichever comes first. Explicit resume retains the job.
DETACHED_COLLECTION_MAX_ATTEMPTS = 8
DETACHED_COLLECTION_MAX_AGE_SECONDS = 3600
COLLECTION_INDEX_LOCK_WAIT_SECONDS = 20.0
_COLLECTION_INDEX_LOCK_POLL_SECONDS = 0.2


def _wait_for_lane_index_lock(worktree_path: Path) -> str | None:
    """Wait boundedly for a lane checkout's git index.lock to clear without touching it.

    Returns ``None`` when the lock is absent, or a diagnostic error string for a
    retryable custody hold when the lock stays or cannot be read.
    """
    remaining = _completion_remaining()
    wait_deadline = time.monotonic() + max(0.0, min(float(COLLECTION_INDEX_LOCK_WAIT_SECONDS), remaining))
    probe_deadline = _bounded_git_probe_deadline(_ACTIVE_COMPLETION_DEADLINE.get())
    probe_env = dict(os.environ)
    probe_env.pop("GIT_INDEX_FILE", None)
    try:
        result = _run_git_evidence_probe(
            worktree_path,
            "rev-parse",
            "--git-path",
            "index.lock",
            deadline=probe_deadline,
            env=probe_env,
        )
    except _GitEvidenceProbeTimeout as exc:
        return (
            f"could not inspect lane index lock for {worktree_path}: "
            f"git rev-parse timed out ({exc}); lock was not removed"
        )
    except OSError as exc:
        return (
            f"could not inspect lane index lock for {worktree_path}: "
            f"{type(exc).__name__}: {exc}; lock was not removed"
        )
    if result is None:
        return (
            f"could not inspect lane index lock for {worktree_path}: "
            "git rev-parse probe unavailable (OSError); lock was not removed"
        )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip() or "no stderr"
        return (
            f"could not inspect lane index lock for {worktree_path}: "
            f"git rev-parse --git-path index.lock failed (rc={result.returncode}: {detail}); "
            "lock was not removed"
        )
    raw_path = (result.stdout or "").strip()
    if not raw_path:
        return (
            f"could not inspect lane index lock for {worktree_path}: "
            "git rev-parse --git-path index.lock returned an empty path; lock was not removed"
        )
    parsed = Path(raw_path)
    lock_path = Path(os.path.normpath(parsed if parsed.is_absolute() else worktree_path / parsed))

    while True:
        try:
            lock_stat = os.lstat(lock_path)
        except FileNotFoundError:
            return None
        except OSError as exc:
            return (
                f"could not read lane index lock state at {lock_path}: "
                f"{type(exc).__name__}: {exc}; lock was not removed"
            )
        now = time.monotonic()
        remaining_wait = wait_deadline - now
        completion_deadline = _ACTIVE_COMPLETION_DEADLINE.get()
        if completion_deadline is not None:
            remaining_wait = min(remaining_wait, completion_deadline - now)
        if remaining_wait <= 0:
            age_seconds = max(0.0, time.time() - lock_stat.st_mtime)
            return (
                f"lane index lock is still present at {lock_path} "
                f"(age {age_seconds:.1f}s); lock was not removed"
            )
        time.sleep(min(_COLLECTION_INDEX_LOCK_POLL_SECONDS, remaining_wait))


class _DetachedArtifactPersistenceError(OSError):
    """Collected evidence could not be installed durably; retry the same job."""


class _DetachedCollectionUnavailable(Exception):
    """A failed execution has not supplied authentic artifacts yet."""


def _needs_preflight_collection(worktree_path: Path, job_id: str) -> bool:
    """Only the native collector can add missing proof to an engine receipt."""
    from .review_cycle_dispatch import _receipt_path  # noqa: PLC0415

    try:
        receipt = json.loads(_receipt_path(worktree_path, job_id).read_bytes())
    except (OSError, ValueError):
        return False
    return (
        isinstance(receipt, dict)
        and receipt.get("settlement_owner") == "engine"
        and "native_pre_model_refusal" not in receipt
    )


def _detached_collection_manifest(paths: dict[str, Path]) -> dict[str, Any]:
    """Flush the received files and bind replay to their exact bytes and names."""
    manifest: dict[str, Any] = {}
    for name, path in paths.items():
        _completion_remaining()
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            manifest[name] = None
            continue
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise OSError(f"collection artifact is not a regular file: {path}")
            digest = hashlib.sha256()
            size = 0
            while chunk := stream.read(1024 * 1024):
                _completion_remaining()
                digest.update(chunk)
                size += len(chunk)
            os.fsync(stream.fileno())
        directory_fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        manifest[name] = {"path": str(path), "sha256": digest.hexdigest(), "bytes": size}
    return manifest


def _is_detached_review_gate(pass_state: dict[str, Any]) -> bool:
    return pass_state.get("kind") == "review_gate" and isinstance(pass_state.get("review_gate_context"), dict)


def _detached_rc4_review_exempt(
    lane_kind: str | None, lane_kind_confirmed: bool, *, is_review_gate: bool
) -> bool:
    """A persisted gate or confirmed review lane can finish without a commit."""
    return is_review_gate or (lane_kind_confirmed and lane_kind == "review")


def _detached_rc4_has_typed_needs_guidance(result_path: Path | None) -> bool:
    """Return True iff ``result_path`` holds a completed ``needs_guidance`` handoff.

    ``remote_agent.sh`` exits ``rc=4`` when the agent made no committed changes.
    For an implement lane, ``rc=4`` is only a typed non-commit handoff when a
    valid, completed ``needs_guidance`` ``result.json`` was collected; missing
    or malformed ``result.json`` stays ``transport_failure`` ([SECD-05], SSHG-HD-20).
    """
    if result_path is None or not result_path.is_file():
        return False
    try:
        payload = json.loads(result_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return (
        isinstance(payload, dict)
        and payload.get("turn_completed") is True
        and payload.get("handoff_action") == "needs_guidance"
    )


def complete_remote_pass(
    job_id: str, *, state_dir: Path, orchestrator_root: Path, completion_deadline: float | None = None
) -> dict[str, Any]:
    """Enforce one whole-completion deadline, including engine persistence.

    The per-job lock also contains synchronous calls that fail to honor timeout:
    an expired adoption lease cannot admit another collector until they unwind.
    """
    from .remote_job_reconcile import (  # noqa: PLC0415
        CollectionLockOwner,
        RemoteJobReconcileError,
        _completion_lock_path,
        _locked,
        release_terminal_collection_lock_if_unclaimed,
    )

    started = time.monotonic()
    state_path = Path(state_dir)
    try:
        job = RemoteJobLedger(state_path / "remote-jobs").read_job(job_id)
    except (OSError, RemoteJobLedgerError):
        # Preserve the existing typed ledger refusal; no completion runs.
        return _complete_remote_pass(job_id, state_dir=state_dir, orchestrator_root=orchestrator_root)
    spec = job.get("spec")
    spec = spec if isinstance(spec, dict) else {}
    if completion_deadline is None:
        try:
            state = read_pass_state(state_path, str(spec.get("pass_id")), strict=True) or {}
        except PassStateUnreadable as exc:
            return exc.hold(job_id)
        completion_deadline = started + completion_timeout_seconds(state)
    token = _ACTIVE_COMPLETION_DEADLINE.set(completion_deadline)
    try:
        _completion_remaining()
        try:
            with _locked(_completion_lock_path(state_path, job_id), timeout_seconds=_completion_remaining()):
                _completion_remaining()
                completed = _held_production_view(
                    _complete_remote_pass(job_id, state_dir=state_dir, orchestrator_root=orchestrator_root)
                )
        except PassStateUnreadable as exc:
            return exc.hold(job_id)
        except RemoteJobReconcileError:
            _completion_remaining()
            raise
    finally:
        _ACTIVE_COMPLETION_DEADLINE.reset(token)

    # Terminal publication has released its lock and deadline. Cleanup takes
    # the same lock again to validate custody and checkpoint the local release.
    if isinstance(completed, dict) and completed.get("terminal") is True:
        pass_id = completed.get("pass_id", spec.get("pass_id"))
        completed_job_id = completed.get("job_id", spec.get("job_id"))
        attempt = completed.get("attempt", spec.get("attempt"))
        if isinstance(pass_id, str) and pass_id and completed_job_id == job_id and type(attempt) is int:
            try:
                owner = CollectionLockOwner(pass_id, job_id, attempt)
            except ValueError:
                return completed
            release_terminal_collection_lock_if_unclaimed(state_path, owner)
    return completed


_REHARVEST_TRIGGER_OUTCOME = OffloadOutcome.SELF_VERIFY_INCONCLUSIVE.value


def _reharvest_open(pass_state: dict[str, Any], job_id: str) -> bool:
    """True only for a pass that ``reharvest_terminal_pass`` reopened for this exact job.

    The pass must be fenced to the job, and the marker must carry the superseded
    receipts the locked reopen authenticated for that same job. Anything less is
    an ordinary completion with its ordinary review policy.
    """
    marker = pass_state.get(_REHARVEST_KEY)
    if pass_state.get("job_id") != job_id or not isinstance(marker, dict) or marker.get("job_id") != job_id:
        return False
    superseded = marker.get("superseded_results")
    return (
        isinstance(superseded, list)
        and bool(superseded)
        and all(isinstance(receipt, dict) and receipt.get("job_id") == job_id for receipt in superseded)
    )


def reharvest_terminal_pass(job_id: str, *, pass_id: str, state_dir: Path, orchestrator_root: Path) -> dict[str, Any]:
    """Serialize eligibility, checkpoint binding, reopen and completion with collectors."""
    from .remote_job_reconcile import _locked  # noqa: PLC0415

    try:
        # Validate the ledger key before using it in a lock pathname. The locked
        # implementation re-reads all mutable eligibility state under that lock.
        RemoteJobLedger(Path(state_dir) / "remote-jobs").read_job(job_id)
    except (OSError, RemoteJobLedgerError) as exc:
        return {
            "ok": False,
            "terminal": True,
            "outcome": "reharvest_refused",
            "reason": exc.reason if isinstance(exc, RemoteJobLedgerError) else type(exc).__name__,
            "job_id": job_id,
            "pass_id": pass_id,
        }
    started = time.monotonic()
    try:
        state = read_pass_state(Path(state_dir), pass_id, strict=True) or {}
    except PassStateUnreadable as exc:
        return exc.hold(job_id)
    token = _ACTIVE_COMPLETION_DEADLINE.set(started + completion_timeout_seconds(state))
    try:
        with _locked(
            Path(state_dir) / "remote-jobs" / f".{job_id}.completion.lock",
            timeout_seconds=_completion_remaining(),
        ):
            _completion_remaining()
            return _reharvest_terminal_pass_locked(
                job_id, pass_id=pass_id, state_dir=state_dir, orchestrator_root=orchestrator_root
            )
    except PassStateUnreadable as exc:
        return exc.hold(job_id)
    finally:
        _ACTIVE_COMPLETION_DEADLINE.reset(token)


def _reharvest_terminal_pass_locked(
    job_id: str, *, pass_id: str, state_dir: Path, orchestrator_root: Path
) -> dict[str, Any]:
    """Re-harvest a stranded self-verify refusal from its retained artifacts, never the VM.

    Narrow by design. The ledger record must be this exact job for this exact pass,
    completed with rc 0, and the recorded terminal must be an inconclusive self-verify
    (the signature of a detached capture that was never consumed; a red verdict is not
    eligible). The retained ``result.json`` and ``--selfverify-out`` files must still be
    on disk. The superseded receipt is kept in the reopen marker, and then the ordinary
    harvest writes the new terminal receipt. No model, host test, or collection runs.
    """

    def refused(reason: str) -> dict[str, Any]:
        return {
            "ok": False,
            "terminal": True,
            "outcome": "reharvest_refused",
            "reason": reason,
            "job_id": job_id,
            "pass_id": pass_id,
        }

    ledger = RemoteJobLedger(Path(state_dir) / "remote-jobs")
    try:
        job = ledger.read_job(job_id)
    except (OSError, RemoteJobLedgerError) as exc:
        return refused(exc.reason if isinstance(exc, RemoteJobLedgerError) else type(exc).__name__)
    spec = job.get("spec")
    spec = spec if isinstance(spec, dict) else {}
    argv = spec.get("argv")
    if (
        spec.get("pass_id") != pass_id
        or not isinstance(argv, list)
        or len(argv) < 2
        or argv[1] != "build"
        or not all(isinstance(spec.get(key), str) and spec.get(key) for key in ("task_ref", "lane_id"))
        or isinstance(spec.get("attempt"), bool)
        or not isinstance(spec.get("attempt"), int)
    ):
        return refused("identity_mismatch")
    identity = RemoteJobIdentity(
        task_ref=spec["task_ref"], lane_id=spec["lane_id"], pass_id=pass_id, attempt=spec["attempt"]
    )
    if identity.job_id != job_id:
        return refused("identity_mismatch")
    if job.get("stage") not in {"done", "completed"} or job.get("rc") != 0 or job.get("remote_state") == "lost":
        return refused("job_not_harvestable")

    pass_state = read_pass_state(Path(state_dir), pass_id, strict=True) or {}
    recorded = pass_state.get("result")
    if pass_state.get("job_id") != job_id or not isinstance(recorded, dict) or recorded.get("job_id") != job_id:
        return refused("pass_identity_mismatch")

    def receipt_matches_identity(receipt: Any) -> bool:
        # Older receipts can omit labels, but present labels must agree with the
        # native identity recomputed from the ledger (including integer attempts).
        return (
            isinstance(receipt, dict)
            and receipt.get("job_id") == job_id
            and ("pass_id" not in receipt or receipt["pass_id"] == pass_id)
            and (
                "attempt" not in receipt
                or (
                    isinstance(receipt["attempt"], int)
                    and not isinstance(receipt["attempt"], bool)
                    and receipt["attempt"] == identity.attempt
                )
            )
        )

    if not receipt_matches_identity(recorded):
        return refused("pass_identity_mismatch")
    if recorded.get("outcome") != _REHARVEST_TRIGGER_OUTCOME or recorded.get("failed_stage") != "self_verify":
        return refused("not_a_stranded_self_verify_refusal")

    marker = pass_state.get(_REHARVEST_KEY)
    if _REHARVEST_KEY in pass_state:
        # Authenticate history before any result write. The immutable writer
        # would otherwise keep an invalid marker while losing the terminal.
        if (
            not isinstance(marker, dict)
            or marker.get("job_id") != job_id
            or not isinstance(marker.get("superseded_results"), list)
            or not marker["superseded_results"]
            or not all(receipt_matches_identity(receipt) for receipt in marker["superseded_results"])
        ):
            return refused("reharvest_marker_invalid")
    worktree_text = pass_state.get("worktree_path")
    if (
        not isinstance(worktree_text, str)
        or not worktree_text
        or not isinstance(pass_state.get("completion_config"), dict)
    ):
        return refused("pass_identity_incomplete")
    worktree = Path(worktree_text).expanduser().resolve()
    paths = _detached_artifact_paths(argv, worktree)
    if paths.get("result") is None or not paths["result"].is_file():
        return refused("retained_result_missing")
    if paths.get("selfverify") is None or not paths["selfverify"].is_file():
        return refused("retained_capture_missing")
    start_head = pass_state["completion_config"].get("start_head_ref")
    provenance_failure = _stamp_detached_source_provenance(
        {}, paths.get("provenance"), worktree_path=worktree, start_head=start_head
    )
    if provenance_failure is not None:
        return refused(f"source_provenance_{provenance_failure}")
    checkpoint_head = _recorded_detached_checkpoint(pass_state, job_id)
    if checkpoint_head is None:
        # Older terminal receipts predate the durable checkpoint field.
        checkpoints = recorded.get("checkpoint_commits")
        if isinstance(checkpoints, list) and checkpoints:
            checkpoint_head = checkpoints[-1]
    expected_tip = _git_stdout(worktree, "rev-parse", "HEAD")
    checkpoint_refusal = _detached_checkpoint_refusal(
        worktree_path=worktree,
        patch_file=paths.get("patch"),
        job_id=job_id,
        start_head=start_head,
        checkpoint_head=checkpoint_head,
        expected_tip=expected_tip,
    )
    if checkpoint_refusal is not None:
        return refused(checkpoint_refusal)

    superseded = list(marker["superseded_results"]) if isinstance(marker, dict) else []
    superseded.append(dict(recorded))
    write_pass_state(
        Path(state_dir),
        pass_id,
        {
            **pass_state,
            "status": "done",
            "result": {
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "job_id": job_id,
                "attempt": spec["attempt"],
                "pass_id": pass_id,
                "task_ref": spec["task_ref"],
                "lane_id": spec["lane_id"],
                "summary": "Re-harvesting retained detached artifacts.",
            },
            _REHARVEST_KEY: {**(marker or {}), "job_id": job_id, "superseded_results": superseded},
            **(
                {"detached_checkpoint": {"job_id": job_id, "head": checkpoint_head or expected_tip}}
                if checkpoint_head is not None or expected_tip != start_head
                else {}
            ),
        },
    )
    # The same completion lock is still held; do not recursively acquire it.
    # Retained recovery starts no model work: a review needing a new turn is refused.
    fence_token = _fence_retained_reharvest_review(job_id)
    try:
        return _complete_remote_pass(job_id, state_dir=Path(state_dir), orchestrator_root=Path(orchestrator_root))
    finally:
        _RETAINED_REHARVEST_REVIEW_JOB.reset(fence_token)


RETAINED_REHARVEST_REVIEW_REQUIRED = "retained_reharvest_review_required"
_RETAINED_REHARVEST_REVIEW_JOB: ContextVar[str | None] = ContextVar("retained_reharvest_review_job", default=None)


class _RetainedReharvestReviewFence:
    """``run_review`` entry that refuses a new review model turn during retained reharvest.

    Outside a reharvest context every call is delegated unchanged, so ordinary and
    newly executed passes keep their review policy. Inside one, the runner's own
    typed refusal shape is returned before any prompt, prior-work lookup, or adapter
    turn; the engine records it as a non-retryable review refusal next to the landed
    checkpoint and verified gate evidence, which stay in custody for the independent
    gate. Reviews needing no model turn (review lanes and ``self_review: false``
    external-gate lanes) never reach the runner, so they still complete.
    """

    def __init__(self, run_review: Any) -> None:
        self.run_review = run_review

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        job_id = _RETAINED_REHARVEST_REVIEW_JOB.get()
        if job_id is None:
            return self.run_review(*args, **kwargs)
        return {
            "kind": "refused",
            "refusal_cause": RETAINED_REHARVEST_REVIEW_REQUIRED,
            "retryable": False,
            "review": "refused",
            "findings": [],
            "converged": False,
            "excluded_findings_count": 0,
            "out_of_diff_findings": [],
            "summary": (
                f"retained reharvest of job {job_id} refused a new review model turn; "
                "its verified checkpoint awaits independent review"
            ),
        }


def _fence_retained_reharvest_review(job_id: str) -> Any:
    """Interpose the fence on every loaded ``review_runner`` and scope it to this context.

    The worker review phase imports ``run_review`` from the bare ``review_runner``
    module on each call, so the fence sits on that attribute (and on the package
    identity, mirroring ``_review_admission_defer_reason``). It is installed once
    and never removed: removal would unfence a concurrent reharvest in another
    thread, while a delegating fence is inert for every other context. A failed
    import raises here, before the completion, so recovery stays fail-closed.
    """
    import importlib  # noqa: PLC0415

    _worker_daemon_module()  # puts the bare review_runner import path in place
    importlib.import_module("review_runner")
    for module_name in ("review_runner", "workbay_orchestrator_mcp.orchestration.review_runner"):
        module = sys.modules.get(module_name)
        current = getattr(module, "run_review", None) if module is not None else None
        if current is not None and not isinstance(current, _RetainedReharvestReviewFence):
            module.run_review = _RetainedReharvestReviewFence(current)
    return _RETAINED_REHARVEST_REVIEW_JOB.set(job_id)


def _lost_remote_job_terminal(job_id: str, *, loss_cause: object = None) -> dict[str, Any]:
    result = {
        "ok": False,
        "outcome": "transport_failure",
        "failed_stage": "execute",
        "summary": "Detached remote job was lost before collection.",
        "error": f"remote job lost job_id={job_id}",
        "commit_landed": False,
        "work_status": "not_landed",
        "ceremony_status": "not_attempted",
        "findings": [],
    }
    if loss_cause == remote_job_ledger.UNIT_DEAD_NO_RECEIPT:
        result["reason"] = remote_job_ledger.UNIT_DEAD_NO_RECEIPT
    return result


_COLLECT_STDERR_TAIL_BYTES = 2048
_COLLECT_STDERR_TRUNCATION_MARKER = "...[truncated]..."


def _collect_stderr_tail(stderr: object) -> str:
    """Return a bounded UTF-8 stderr tail for a failed collect; absent or non-text stderr yields ''."""
    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", errors="replace")
    if not isinstance(stderr, str):
        return ""
    text = stderr.strip()
    encoded = text.encode("utf-8", errors="replace")
    if len(encoded) <= _COLLECT_STDERR_TAIL_BYTES:
        return text
    tail = encoded[-_COLLECT_STDERR_TAIL_BYTES:].decode("utf-8", errors="replace")
    return f"{_COLLECT_STDERR_TRUNCATION_MARKER}{tail}"


_DETACHED_EXIT_PAID_ARTIFACTS = ("patch", "result", "stream", "debug", "selfverify", "uncommitted")
# Ledger refusals a retry of the same settlement request cannot change. Anything
# else (contention, unreadable storage) keeps custody so the retry can settle.
_DETACHED_EXIT_DETERMINISTIC_HOLDS = frozenset(
    {
        "gate_harvest_required",
        "dispatch_outcome_mismatch",
        "dispatch_identity_mismatch",
        "dispatch_was_not_reserved",
        "invalid_completion",
    }
)


def _detached_exit_model_started(
    collection: Mapping[str, Any], remainder: Mapping[str, Any], paths: Mapping[str, Path]
) -> bool:
    """Whether a failed detached run may have entered the paid model, failing closed to True.

    Only the gate-authored source provenance can say the model never started,
    and only when no retained artifact contradicts it. A missing or unreadable
    observation is never read as "no model" (Canon v0.31.1 [SECD-05]).
    """
    provenance = collection.get("source_provenance") if isinstance(collection, Mapping) else None
    if not isinstance(provenance, Mapping) or provenance.get("model_process_started") is not False:
        return True
    if remainder.get("uncommitted_remainder_present") or remainder.get("uncommitted_remainder_read_error"):
        return True
    for name in _DETACHED_EXIT_PAID_ARTIFACTS:
        artifact = paths.get(name)
        if artifact is None:
            continue
        try:
            if artifact.stat().st_size > 0:
                return True
        except FileNotFoundError:
            continue
        except OSError:
            return True
    return False


def _settle_detached_exit_reservation(
    worktree_path: Path,
    job_id: str,
    *,
    vm_rc: int,
    collection: Mapping[str, Any],
    remainder: Mapping[str, Any],
    paths: Mapping[str, Path],
    pre_model_proven: bool = False,
) -> dict[str, Any] | None:
    """Settle the begin phase's engine-owned reservation for a non-zero detached exit.

    ``pre_model_proven`` is set only by a caller holding the exit-75 pre-model
    proof (_detached_pre_model_deferral_accounting); without it the model-start
    reading fails closed from the collected evidence.

    Returns the ``review_cycle`` terminal annotation, or None when this job has
    no engine-owned reservation to settle (a bare or shell-owned dispatch).
    Raises ``ValueError`` when a real reservation cannot be settled, so the
    caller holds custody instead of publishing a terminal result over a pending
    ledger row. A replay of an already-settled exit is answered by the ledger's
    own idempotent ``replay`` (Canon v0.31.1 [RES-19], [DATA-14]).
    """
    return _settle_detached_engine_reservation(
        worktree_path,
        job_id,
        model_started=False if pre_model_proven else _detached_exit_model_started(collection, remainder, paths),
        refusal_reason=f"detached_exit_{vm_rc}",
    )


def _settlement_open(settlement: object) -> bool:
    """True for a review-cycle settlement holding a retryable ledger_hold."""
    return (
        isinstance(settlement, dict)
        and settlement.get("status") == "ledger_hold"
        and settlement.get("reason") not in _DETACHED_EXIT_DETERMINISTIC_HOLDS
    )


def _typed_submit_refusal(reason: object) -> str | None:
    """Return an allow-listed pre-model refusal reason, else None [SECD-05]."""
    from . import pass_outcome_class  # noqa: PLC0415

    if isinstance(reason, str) and reason in pass_outcome_class.REMOTE_PRE_MODEL_REFUSAL_REASONS:
        return reason
    return None


def _complete_start_without_lock(state_dir: Path, run_ctx: Any, result: Mapping[str, Any]) -> None:
    """Complete a settled refused start that holds no collection lock once its pass is durable."""
    if run_ctx is None:
        return
    review_cycle = result.get("review_cycle")
    settlement = review_cycle.get("settlement") if isinstance(review_cycle, Mapping) else None
    if _settlement_open(settlement):
        return
    final = _safe_final_result(run_ctx)
    raw_payload = final.get("raw_payload") if isinstance(final, Mapping) else None
    unsent_job_id = raw_payload.get("unsent_job_id") if isinstance(raw_payload, Mapping) else None
    if not isinstance(unsent_job_id, str) or not unsent_job_id:
        return
    ledger = RemoteJobLedger(Path(state_dir) / "remote-jobs")
    try:
        job = ledger.read_job(unsent_job_id)
        if job.get("stage") == "done" and RemoteJobLedger.refused_without_lock(job):
            ledger.mark_completed(unsent_job_id)
    except (OSError, ValueError, RemoteJobLedgerError) as exc:
        logger.warning(
            "complete_start_without_lock_deferred job_id=%s error_type=%s",
            unsent_job_id,
            type(exc).__name__,
        )


def _settle_detached_refused_reservation(
    worktree_path: Path, job_id: str, *, refusal_reason: str | None = None
) -> dict[str, Any] | None:
    """Settle a refused detached submit: native proof or typed refusal forgives, else charge."""
    typed_reason = _typed_submit_refusal(refusal_reason)
    return _settle_detached_engine_reservation(
        worktree_path,
        job_id,
        model_started=False,
        refusal_reason=typed_reason,
        outcome="needs_guidance" if typed_reason is not None else "error",
        accept_refusal_proof=True,
    )


def _settle_recorded_refusal(
    worktree_path: Path,
    job_id: str,
    job: Mapping[str, Any],
    recorded: Mapping[str, Any],
) -> dict[str, Any] | None:
    """Repeat review-cycle settlement for an already-published refused submit [RES-19]."""
    review_cycle = recorded.get("review_cycle")
    observed = review_cycle.get("observed_execution") if isinstance(review_cycle, Mapping) else None
    if isinstance(observed, (list, tuple)):
        if job.get("submit_state") == "admission_refused":
            observed_execution: object = [item for item in observed if item != "raw_model_or_job"]
        else:
            observed_execution = list(observed)
    else:
        observed_execution = observed
    receipt = recorded.get("dispatch_receipt")
    process_ran = isinstance(receipt, Mapping) and receipt.get("process_ran") is True
    model_started = bool(observed_execution) or process_ran
    return _settle_detached_engine_reservation(
        worktree_path,
        job_id,
        model_started=model_started,
        outcome=recorded["outcome"],
        refusal_reason=recorded.get("reason"),
        accept_refusal_proof=not model_started,
    )


def _settle_detached_engine_reservation(
    worktree_path: Path,
    job_id: str,
    *,
    model_started: bool,
    refusal_reason: str | None,
    outcome: str = "transport_failure",
    accept_refusal_proof: bool = False,
) -> dict[str, Any] | None:
    """Settle this job's engine-owned begin reservation.

    Shared by detached terminals that bypass the engine (a non-zero exit, a VM
    admission deferral, a refused submit recovered after a crash). With
    ``accept_refusal_proof``, verified native refusal evidence from
    ``managed_refusal_evidence`` replaces ``outcome`` and ``refusal_reason``
    and is returned as ``pre_dispatch_refusal``. Same return/raise contract as
    _settle_detached_exit_reservation.
    """
    from .review_cycle_dispatch import _receipt_path, managed_refusal_evidence, settle_actual  # noqa: PLC0415

    path = _receipt_path(Path(worktree_path), job_id)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    receipt = json.loads(raw)
    if not isinstance(receipt, dict):
        raise ValueError("review_cycle_receipt_invalid")
    identity = receipt.get("identity")
    decision = receipt.get("decision")
    if (
        receipt.get("settlement_owner") != "engine"
        or not isinstance(identity, dict)
        or identity.get("dispatch_id") != job_id
        or not isinstance(decision, dict)
        or decision.get("status") != "reserved"
    ):
        # Not this engine's reservation: its own owner settles it.
        return None
    pre_dispatch_refusal: dict[str, Any] | None = None
    if accept_refusal_proof:
        pre_dispatch_refusal = managed_refusal_evidence(Path(worktree_path), receipt)
        if pre_dispatch_refusal is not None:
            outcome = pre_dispatch_refusal["outcome"]
            refusal_reason = pre_dispatch_refusal["reason"]
    settled = settle_actual(
        Path(worktree_path),
        identity,
        outcome=outcome,
        model_started=model_started,
        judgment=False,
        commit_landed=False,
        refusal_reason=refusal_reason,
    )
    if settled.status != "settled" and not (
        settled.status == "ledger_hold" and settled.reason in _DETACHED_EXIT_DETERMINISTIC_HOLDS
    ):
        raise ValueError(f"detached_exit_settlement_{settled.status}:{settled.reason}")
    # A deterministic refusal cannot change on retry: publish it on the terminal
    # result (as the attached engine does) instead of retaining custody for it.
    return {
        "reservation": decision,
        "settlement": asdict(settled),
        **({"pre_dispatch_refusal": pre_dispatch_refusal} if pre_dispatch_refusal is not None else {}),
    }


def _first_publication_terminal_history(
    thin: dict[str, Any],
    *,
    job_id: str,
    rc: int,
    spec: dict[str, Any],
    worktree_path: Path,
    state_dir: Path,
    completion_config: dict[str, Any],
) -> dict[str, Any]:
    """Enrich a nonzero detached exit with its authenticated retained history.

    Uses ``offload_pass_recovery.derive_native_terminal_evidence`` -- the same
    derivation as ``terminal_history_repair`` preview/apply and the cached
    views -- over the artifacts the spec argv names. Turns come from the native
    stream, process start from the gate-authored provenance bound to the host
    ``native_dispatch``; usage stays explicitly unknown. Anything unauthenticated
    keeps the thin receipt plus a typed diagnostic (SECD-05); no model, host
    test or collection runs here.
    """
    from . import offload_pass_recovery as recovery  # noqa: PLC0415

    try:
        # The engine reserves and reads the receipt through the pass worktree's
        # Git common dir (``_receipt_path(worktree_path, cycle_id)``).
        _receipt_path, receipt, _raw = recovery.read_dispatch_receipt(Path(worktree_path), job_id)
        evidence = recovery.derive_native_terminal_evidence(
            job_id=job_id,
            rc=rc,
            spec=spec,
            receipt=receipt,
            artifact_paths=_detached_artifact_paths(spec.get("argv"), worktree_path),
            evidence_root=Path(state_dir),
            completion_config=completion_config,
            resolve_tree=lambda head: _git_stdout(worktree_path, "rev-parse", "--verify", f"{head}^{{tree}}"),
        )
    except recovery.EvidenceHold as hold:
        return {**thin, "terminal_evidence": {"status": "unavailable", "reason": hold.reason}}
    except CompletionDeadlineExceeded:
        raise
    except Exception as exc:  # noqa: BLE001 — history enrichment never blocks terminal publication
        return {**thin, "terminal_evidence": {"status": "unavailable", "reason": type(exc).__name__}}
    _completion_remaining()
    return recovery.enriched_terminal_result(thin, evidence)


def _complete_remote_pass(job_id: str, *, state_dir: Path, orchestrator_root: Path) -> dict[str, Any]:
    with contextlib.ExitStack() as transports:
        return _complete_remote_pass_owned(
            job_id,
            state_dir=state_dir,
            orchestrator_root=orchestrator_root,
            transports=transports,
        )


def _complete_remote_pass_owned(
    job_id: str,
    *,
    state_dir: Path,
    orchestrator_root: Path,
    transports: contextlib.ExitStack,
) -> dict[str, Any]:
    """Idempotently collect and finish a previously submitted detached pass.

    A status timeout or ambiguous status remains pending. Only a confirmed
    ``done`` row is collected; a confirmed lost job and VM admission deferral
    become durable terminal outcomes.
    """
    from workbay_orchestrator_mcp.orchestration.adapters import remote_job_runner  # noqa: PLC0415

    resolved_state_dir = Path(state_dir)
    root = Path(orchestrator_root)
    ledger = RemoteJobLedger(resolved_state_dir / "remote-jobs")
    try:
        job = ledger.read_job(job_id)
    except (OSError, RemoteJobLedgerError) as exc:
        reason = exc.reason if isinstance(exc, RemoteJobLedgerError) else type(exc).__name__
        return {
            "ok": False,
            "terminal": True,
            "outcome": "transport_failure",
            "failed_stage": "execute",
            "job_id": job_id,
            "summary": "Detached job ledger could not be read.",
            "error": f"detached job ledger is unavailable: {reason}",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "not_attempted",
            "findings": [],
        }
    spec = job.get("spec")
    if not isinstance(spec, dict):
        return {
            "ok": False,
            "terminal": True,
            "outcome": "transport_failure",
            "failed_stage": "execute",
            "job_id": job_id,
            "summary": "Detached job ledger record is malformed.",
            "error": "detached job ledger record has no job spec",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "not_attempted",
            "findings": [],
        }
    task_ref = spec.get("task_ref")
    lane_id = spec.get("lane_id")
    pass_id = spec.get("pass_id")
    attempt = spec.get("attempt")
    argv = spec.get("argv")
    if (
        not all(isinstance(value, str) and value for value in (task_ref, lane_id, pass_id))
        or isinstance(attempt, bool)
        or not isinstance(attempt, int)
        or isinstance(argv, list) is False
        or len(argv) < 2
        or not isinstance(argv[0], str)
    ):
        return {
            "ok": False,
            "terminal": True,
            "outcome": "transport_failure",
            "failed_stage": "execute",
            "job_id": job_id,
            "summary": "Detached job ledger identity is malformed.",
            "error": "detached job ledger record has an invalid identity or build command",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "not_attempted",
            "findings": [],
        }
    identity = RemoteJobIdentity(task_ref=task_ref, lane_id=lane_id, pass_id=pass_id, attempt=attempt)
    if identity.job_id != job_id or argv[1] != "build":
        return {
            "ok": False,
            "terminal": True,
            "outcome": "transport_failure",
            "failed_stage": "execute",
            "job_id": job_id,
            "summary": "Detached job identity does not match its ledger record.",
            "error": "detached job id or build command does not match the persisted identity",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "not_attempted",
            "findings": [],
        }

    pass_state = read_pass_state(resolved_state_dir, pass_id, strict=True) or {}
    is_review_gate = _is_detached_review_gate(pass_state)
    if "plan_review_binding" in spec:
        # A plan review has no lane-pass configuration. Its original
        # coordinator owns collection and the canonical review verdict.
        failure = plan_review_failure(job)
        if failure is not None:
            return {"ok": False, "terminal": True, "outcome": "transport_failure", **failure}
        return {
            "ok": False,
            "terminal": False,
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
            "job_id": job_id,
            "pass_id": pass_id,
            "reason": "plan_review_owner_pending",
        }
    if pass_state.get("job_id") not in (None, job_id):
        return {
            "ok": False,
            "terminal": True,
            "outcome": "transport_failure",
            "failed_stage": "execute",
            "job_id": job_id,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached job does not match its pass-state fence.",
            "error": "detached job id conflicts with the persisted pass state",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "not_attempted",
            "findings": [],
        }

    from workbay_orchestrator_mcp.orchestration.adapters import remote_exec as _remote_exec_mod  # noqa: PLC0415

    persisted_selection, persisted_mode_err = _remote_exec_mod.resolve_persisted_remote_exec_selection(
        job,
        pass_state,
        expected_job_id=job_id,
        backend_id=str(spec.get("backend") or "remote"),
        repo_root=root,
    )
    if persisted_mode_err is not None:
        return {
            "ok": False,
            "terminal": False,
            "status": "running",
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
            "reason": persisted_mode_err,
            "failure_reason": persisted_mode_err,
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Remote job submit-time execution mode is unknown; retaining custody.",
            "error": "persisted job record has no submit-time remote_exec_mode stamp or bound submit evidence",
        }
    persisted_selection_mapping = persisted_selection.to_mapping()

    def refused_submit_hold(reason: str, detail: str, **extra: Any) -> dict[str, Any]:
        return {
            "ok": False,
            "terminal": False,
            "status": "running",
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
            "reason": reason,
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": detail,
            "error": detail,
            **extra,
        }

    def persist_terminal(
        result: dict[str, Any],
        *,
        publish: bool = True,
        retain_custody: bool = False,
        from_engine: bool = False,
        submit_explains_call: bool = False,
        settled_preflight: bool = False,
    ) -> dict[str, Any]:
        _completion_remaining()
        terminal = {
            **result,
            "ok": result.get("ok", result.get("outcome") == "handoff_ready"),
            "terminal": True,
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "remote_exec_mode": persisted_selection.mode,
            "remote_exec_selection": persisted_selection_mapping,
        }
        latest_pass_state = read_pass_state(resolved_state_dir, pass_id, strict=True) or pass_state
        if settled_preflight:
            accounting = _detached_pre_model_accounting(latest_pass_state, backend_id=str(spec.get("backend") or ""))
            if accounting:
                terminal.update(accounting, producer_question_count=0)
        if submit_explains_call and latest_pass_state.get("progress") != pass_state.get("progress"):
            return refused_submit_hold(
                "detached_refused_submit_contradicted",
                "Detached pass progress changed during refused-submit settlement.",
            )
        if publish and "production_history" not in terminal and not is_review_gate:
            # A terminal that bypassed the engine (error, lost, deferred or exhausted
            # custody) must not drop the original open prepare; project it typed.
            begun = pass_state.get("result")
            terminal = _terminal_production_view(
                terminal,
                task_ref=task_ref,
                lane_id=lane_id,
                pass_id=pass_id,
                job_id=job_id,
                seed=begun.get("production_history") if isinstance(begun, dict) else None,
            )
        if publish:
            # ``publish=False`` finishes an already-published receipt whose approved
            # enrichment is bound to its exact bytes; those bytes are never rewritten.
            stored_result = terminal
            same_invocation = (
                latest_pass_state.get("job_id") in (None, job_id)
                and latest_pass_state.get("attempt") in (None, attempt)
                and latest_pass_state.get("invocation_token") == pass_state.get("invocation_token")
            )
            if (
                from_engine
                and same_invocation
                and result.get("history_complete") is False
                and latest_pass_state.get("status") == "done"
                and latest_pass_state.get("job_id") == job_id
                and _engine_terminal_assessment_matches(latest_pass_state.get("result"), result)
            ):
                # Retain the engine's durable history assessment while adding collection metadata.
                stored_result = {**terminal, "history_complete": None}
            cleared_progress: dict[str, Any] = {}
            if submit_explains_call and isinstance(latest_pass_state.get("progress"), dict):
                cleared_progress = {"progress": {**latest_pass_state["progress"], "model_call_in_flight": None}}
            terminal_pass_state = {
                **latest_pass_state,
                **cleared_progress,
                "status": "done",
                "task_ref": task_ref,
                "lane_id": lane_id,
                "job_id": job_id,
                "attempt": attempt,
                "remote_exec_selection": latest_pass_state.get("remote_exec_selection") or persisted_selection_mapping,
                "result": stored_result,
                **(
                    {"custody_hold": {**latest_pass_state["custody_hold"], "active": retain_custody}}
                    if isinstance(latest_pass_state.get("custody_hold"), dict)
                    else {}
                ),
            }
            if (from_engine and not same_invocation) or not write_pass_state(
                resolved_state_dir,
                pass_id,
                terminal_pass_state,
                expected_record=latest_pass_state if (from_engine or submit_explains_call) else None,
            ):
                # A refused publication is still open custody. In particular,
                # the reconciler must release, rather than finalize, its claim.
                return {
                    "ok": True,
                    "terminal": False,
                    "status": "running",
                    "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                    "reason": "pass_disposition_not_durable",
                    "job_id": job_id,
                    "attempt": attempt,
                    "pass_id": pass_id,
                    "task_ref": task_ref,
                    "lane_id": lane_id,
                    "summary": "Detached pass disposition was refused; retry the same job.",
                }
        if not is_review_gate:
            report_summary = str(terminal.get("summary") or terminal.get("error") or terminal.get("outcome"))
            _completion_remaining()
            _worker_daemon_module()._record_terminal_outcome(
                orchestrator_root=root,
                task_ref=task_ref,
                lane_id=lane_id,
                session=str(pass_state.get("session") or f"{task_ref}-{lane_id}"),
                summary=report_summary,
                outcome=str(terminal.get("outcome") or "error"),
            )
        latest = ledger.read_job(job_id)
        latest_stage = latest.get("stage")
        if latest_stage in {"intent", "submitted"}:
            # mark_completed admits only done -> completed. A terminal receipt
            # for a job the VM has not reported done cannot close the ledger;
            # it stays open for status observation instead of failing with
            # invalid_transition after the receipt was already published.
            logger.warning(
                "detached_terminal_ledger_open job_id=%s pass_id=%s stage=%s", job_id, pass_id, latest_stage
            )
        elif latest_stage != "completed":
            _completion_remaining()
            ledger.mark_completed(job_id)
        return terminal

    stage = job.get("stage")

    def mark_native_done(row: dict[str, Any], rc: int) -> dict[str, Any]:
        # Persist the observed classification so a refused publication can be
        # retried even after the native receipt expires.
        supervisor = row.get("supervisor_failure") is True
        reason = None
        if rc == 75 and not supervisor:
            reason = "rescue_pending" if row.get("defer_reason") == "rescue_pending" else "vm_admission_refused"
        return ledger.mark_done(job_id, rc, supervisor_failure=supervisor, defer_reason=reason)

    def settle_dead_job(record: dict[str, Any]) -> dict[str, Any]:
        loss_cause = record.get("loss_cause")
        result = _lost_remote_job_terminal(job_id, loss_cause=loss_cause)
        if record.get("supervisor_failure") is True:
            result.update(
                reason="supervisor_failure",
                summary="Detached remote job ended with a failed supervisor receipt.",
                error=f"remote supervisor recorded exit {record['rc']} for job_id={job_id}",
            )
        elif loss_cause != remote_job_ledger.UNIT_DEAD_NO_RECEIPT:
            return persist_terminal(result)
        try:
            base = pinned_base
            if base is not None and (not isinstance(base, str) or re.fullmatch(r"[0-9a-f]{40}", base) is None):
                raise ValueError("rescue base identity unavailable")
            if not base:
                # Older pass records may only pin the branch. The VM must
                # independently match this commit to its generation binding.
                ref = f"refs/heads/{spec['branch']}^{{commit}}" if worktree_missing else "HEAD"
                base = _git_stdout(observation_cwd, "rev-parse", "--verify", ref)
            base_tree = pinned_tree
            if not base_tree and base:
                base_tree = _git_stdout(observation_cwd, "rev-parse", "--verify", f"{base}^{{tree}}")
            if worktree_missing and not base_tree:
                raise ValueError("pinned source tree unavailable")
            observation = remote_job_runner.persist_dead_job_rescue(
                ledger,
                record,
                transport_command,
                cwd=str(observation_cwd),
                env=env,
                base=base,
                base_tree=base_tree,
                remaining=_completion_remaining,
            )
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError, RemoteJobLedgerError) as exc:
            return {
                "ok": True,
                "terminal": False,
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "reason": "detached_artifact_persistence_retryable",
                "rescue_status": "rescue_pending",
                "job_id": job_id,
                "attempt": attempt,
                "pass_id": pass_id,
                "summary": f"Detached job rescue is pending ({type(exc).__name__}).",
            }
        if retry_terminal_rescue:
            # The original terminal outcome is already published. Keep its
            # exact receipt when updating the discoverable archive reference.
            if observation.get("rescue_artifact") != recorded_result.get("rescue_artifact"):
                corrected = {**recorded_result, **observation}
                if not write_pass_state(
                    resolved_state_dir,
                    pass_id,
                    {**pass_state, "superseded_rescue_result": recorded_result, "result": corrected},
                    expected_record=pass_state,
                ):
                    return transport_hold("detached_rescue_publication_pending")
            else:
                corrected = recorded_result
            if record["stage"] == "done":
                return persist_terminal(corrected, publish=False, retain_custody=observation["partial"])
            return _terminal_production_view(
                corrected, task_ref=task_ref, lane_id=lane_id, pass_id=pass_id, job_id=job_id
            )
        return persist_terminal(
            {**result, **observation},
            retain_custody=observation["partial"],
        )

    recorded_result = pass_state.get("result")
    rescue = job.get("rescue")
    retry_terminal_rescue = (
        stage in {"done", "completed"}
        and isinstance(rescue, dict)
        and pass_state.get("status") == "done"
        and isinstance(recorded_result, dict)
        and recorded_result.get("terminal") is True
        and (job.get("loss_cause") == remote_job_ledger.UNIT_DEAD_NO_RECEIPT or job.get("supervisor_failure") is True)
        and (
            (
                rescue.get("partial") is False
                and ("capture_scope" not in rescue or job.get("rescue_confirmed") is not True)
            )
            or recorded_result.get("rescue_artifact") != rescue.get("rescue_artifact")
        )
    )
    hold = pass_state.get("custody_hold")
    # Automatic consumers leave a settled pass alone. A later explicit resume
    # may recover an exhausted receive, under this same lock and job identity.
    resume_custody = (
        isinstance(hold, dict)
        and hold.get("job_id") == job_id
        and hold.get("active") is True
        and (
            isinstance(recorded_result, dict)
            and recorded_result.get("reason") == "remote_collection_retry_exhausted"
            or hold.get("resume_pending") is True
            and hold.get("exhausted") is True
        )
    )
    if (
        pass_state.get("status") == "done"
        and isinstance(recorded_result, dict)
        and not resume_custody
        and not retry_terminal_rescue
        and stage != "completed"
        and _publication_busy_laundered_terminal(pass_state, recorded_result, job_id)
    ):
        # A busy lane publication laundered this live job's pending receipt into
        # done/error. Restore the pending receipt (CAS) and collect the job
        # normally; never close a submitted job from the laundered receipt.
        reopened = _reopen_publication_busy_terminal(
            resolved_state_dir,
            pass_id,
            pass_state,
            job_id=job_id,
            attempt=attempt,
            task_ref=task_ref,
            lane_id=lane_id,
        )
        if reopened is None:
            return {
                "ok": True,
                "terminal": False,
                "status": "running",
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "reason": "pass_disposition_not_durable",
                "job_id": job_id,
                "attempt": attempt,
                "pass_id": pass_id,
                "task_ref": task_ref,
                "lane_id": lane_id,
                "summary": "Detached pass reopen was refused; retry the same job.",
            }
        pass_state = reopened
        recorded_result = pass_state.get("result")
    worktree_text = pass_state.get("worktree_path")
    completion_config = pass_state.get("completion_config")
    worktree_path = (
        Path(worktree_text).expanduser().resolve() if isinstance(worktree_text, str) and worktree_text else root
    )
    worktree_missing = not isinstance(worktree_text, str) or not worktree_text or not worktree_path.is_dir()
    observation_cwd = root if worktree_missing else worktree_path
    if (
        pass_state.get("status") == "done"
        and isinstance(recorded_result, dict)
        and not resume_custody
        and not retry_terminal_rescue
    ):
        recorded_outcome = recorded_result.get("outcome")
        if recorded_outcome != OffloadOutcome.REMOTE_JOB_PENDING.value:
            # A cached terminal read serves the approved enrichment when, and only
            # when, a valid applied intent is bound to these exact receipt bytes.
            approved = _approved_terminal_receipt_view(resolved_state_dir, pass_id, job_id, recorded_result)

            def view(terminal: dict[str, Any]) -> dict[str, Any]:
                if is_review_gate:
                    return terminal
                return _terminal_production_view(
                    terminal, task_ref=task_ref, lane_id=lane_id, pass_id=pass_id, job_id=job_id
                )

            def settle_published_refusal(recorded: dict[str, Any]) -> dict[str, Any]:
                if job.get("submit_state") not in {"refused", "admission_refused"} or job.get("unit") is not None:
                    return view(persist_terminal(recorded))
                job_hold = job.get("custody_hold")
                if job_hold is not None and (not isinstance(job_hold, Mapping) or job_hold.get("active") is not False):
                    return refused_submit_hold(
                        "detached_refused_submit_contradicted",
                        "Detached refused submit has an active custody hold and cannot be completed.",
                    )
                review_cycle = recorded.get("review_cycle")
                settlement = review_cycle.get("settlement") if isinstance(review_cycle, Mapping) else None
                if not _settlement_open(settlement):
                    return view(persist_terminal(recorded))
                try:
                    settled = _settle_recorded_refusal(observation_cwd, job_id, job, recorded)
                except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
                    return refused_submit_hold(
                        "detached_collection_retryable",
                        f"Detached refused submit settlement is pending ({type(exc).__name__}: {exc}).",
                        settlement_hold="detached_refused_submit_settlement_hold",
                    )
                if settled is None:
                    return refused_submit_hold(
                        "detached_collection_retryable",
                        "Detached refused submit settlement receipt is unavailable.",
                        settlement_hold="detached_refused_submit_settlement_hold",
                    )
                updated = {**recorded, "review_cycle": {**review_cycle, **settled}}
                proof = settled.get("pre_dispatch_refusal")
                if isinstance(proof, dict):
                    updated["worker_outcome"] = recorded.get("worker_outcome", recorded.get("outcome"))
                    updated["outcome"] = proof["outcome"]
                    updated["reason"] = proof["reason"]
                    updated["pre_dispatch_refusal"] = proof
                return view(persist_terminal(updated))

            if job.get("stage") == "completed":
                return view(approved if approved is not None else recorded_result)
            if approved is not None:
                return view(persist_terminal(approved, publish=False))
            return settle_published_refusal(dict(recorded_result))
    reharvest_open = _reharvest_open(pass_state, job_id)
    if job.get("stage") == "completed" and not reharvest_open and not resume_custody and not retry_terminal_rescue:
        return {
            "ok": False,
            "terminal": True,
            "outcome": "transport_failure",
            "failed_stage": "execute",
            "job_id": job_id,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached job is complete but its pass outcome is missing.",
            "error": "completed ledger record has no terminal pass result",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "failed",
            "findings": [],
        }

    env = {**os.environ, **identity.to_env(), "WORKBAY_HANDOFF_STATE_DIR": str(resolved_state_dir)}
    pinned_base = completion_config.get("start_head_ref") if isinstance(completion_config, dict) else None
    pinned_tree = ""
    transport_command = argv
    original_script = Path(argv[0])
    rebound = worktree_missing and (
        "recovery_transport" in spec or (original_script.is_absolute() and not original_script.exists())
    )

    def transport_hold(reason: str) -> dict[str, Any]:
        return {
            "ok": True,
            "terminal": False,
            "status": "running",
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
            "reason": reason,
            "rescue_status": "rescue_pending",
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached job recovery is waiting for its original transport identity.",
        }

    reservation_linked = any(
        pass_state.get(k) for k in ("review_cycle_dispatch_id", "review_cycle_subject_branch", "review_cycle")
    )

    def settle_reservation(settle: Callable[[], dict[str, Any] | None]) -> dict[str, Any] | None:
        if not reservation_linked and not (observation_cwd / ".git").exists():
            return None
        settled = settle()
        if reservation_linked and settled is None:
            raise ValueError("detached_settlement_authority_missing")
        return settled

    def settle_refused(record: dict[str, Any]) -> dict[str, Any]:
        accounting = _detached_refused_accounting(record, pass_state, backend_id=str(spec.get("backend") or ""))
        if accounting is None:
            return refused_submit_hold(
                "detached_refused_submit_contradicted",
                "Detached refused submit cannot be settled because ledger or pass evidence contradicts zero execution.",
            )
        typed = _typed_submit_refusal(record.get("refusal_reason"))
        try:
            settlement = settle_reservation(
                lambda: _settle_detached_refused_reservation(observation_cwd, job_id, refusal_reason=typed)
            )
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            return refused_submit_hold(
                "detached_collection_retryable",
                f"Detached refused submit settlement is pending ({type(exc).__name__}: {exc}).",
                settlement_hold="detached_refused_submit_settlement_hold",
            )
        proof = settlement.get("pre_dispatch_refusal") if isinstance(settlement, dict) else None
        if isinstance(proof, dict):
            outcome, reason = proof["outcome"], proof["reason"]
            summary = f"Detached submit was refused before publication ({reason}); nothing ran."
        elif typed is not None:
            outcome, reason = "needs_guidance", typed
            summary = f"Detached submit was refused before publication ({reason}); nothing ran."
        else:
            outcome, reason = "error", "error"
            summary = (
                f"Detached submit was refused before publication (rc={record.get('rc')}); "
                "settled without native refusal proof."
            )
        return persist_terminal(
            {
                "ok": False,
                "outcome": outcome,
                "reason": reason,
                "failed_stage": "execute",
                "summary": summary,
                "error": summary,
                "commit_landed": False,
                "work_status": "not_landed",
                "ceremony_status": "not_attempted",
                "findings": [],
                "producer_question_count": 0,
                **accounting,
                **({"pre_dispatch_refusal": proof} if isinstance(proof, dict) else {}),
                **({"review_cycle": settlement} if settlement is not None else {}),
            },
            submit_explains_call=True,
        )

    if stage == "done" and job.get("submit_state") == "refused" and not (reharvest_open or retry_terminal_rescue):
        return settle_refused(job)

    if retry_terminal_rescue:
        fence = {"task_ref": task_ref, "lane_id": lane_id, "job_id": job_id, "attempt": attempt}
        if recorded_result.get("pass_id") != pass_id or any(
            source.get(key) != value for source in (pass_state, recorded_result) for key, value in fence.items()
        ):
            return transport_hold("detached_rescue_identity_changed")

    recorded_loss = stage == "done" and job.get("remote_state") == "lost"
    if (
        recorded_loss
        and job.get("loss_cause") != remote_job_ledger.UNIT_DEAD_NO_RECEIPT
        and not job.get("supervisor_failure")
    ):
        return settle_dead_job(job)
    if rebound:
        from .adapters import remote_exec  # noqa: PLC0415

        route = remote_exec.detached_recovery_route(root, env, timeout=min(5.0, _completion_remaining()))
        binding = spec.get("recovery_transport")
        if route is None or (
            "recovery_transport" in spec and (not isinstance(binding, dict) or binding.get("route") != route)
        ):
            return transport_hold("detached_recovery_route_unverified")
        env.update(route)
        if (
            not isinstance(pinned_base, str)
            or re.fullmatch(r"[0-9a-f]{40}", pinned_base) is None
            or _git_stdout(root, "--no-replace-objects", "rev-parse", "--verify", f"{pinned_base}^{{commit}}")
            != pinned_base
        ):
            return transport_hold("detached_recovery_source_unverified")
        pinned_tree = _git_stdout(root, "--no-replace-objects", "rev-parse", "--verify", f"{pinned_base}^{{tree}}")
        if not pinned_tree:
            return transport_hold("detached_recovery_source_unverified")
        try:
            if isinstance(binding, dict):
                digest = binding.get("transport_digest")
                if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                    raise ValueError("invalid recorded transport digest")
            else:
                digest = remote_exec.retired_transport_digest(
                    worktree_path,
                    root,
                    original_script,
                    pinned_base,
                    remaining=_completion_remaining,
                )
            if original_script.exists():
                script = original_script
            else:
                script = remote_exec.resolve_transport(
                    worktree_path,
                    primary_repo=root,
                    expected_digest=digest,
                ).path
            transport_command = transports.enter_context(
                remote_job_runner._authenticated_transport(
                    [str(script), *argv[1:]],
                    {"transport_path": str(script), "transport_digest": digest},
                    admitted_source=remote_exec._read_transport_source(script),
                )
            )
        except (
            OSError,
            ValueError,
            subprocess.SubprocessError,
            remote_exec.TransportMissingError,
            remote_job_runner._TransportBindingRefused,
        ):
            return transport_hold("detached_recovery_transport_unavailable")

    if retry_terminal_rescue or (stage == "done" and (recorded_loss or job.get("supervisor_failure") is True)):
        return settle_dead_job(job)
    timeout_value = spec.get("bound_seconds")
    timeout = float(timeout_value) if isinstance(timeout_value, int) and not isinstance(timeout_value, bool) else 60.0
    timeout = max(1.0, min(timeout, 300.0))

    def fence_unsent() -> str | None:
        from .adapters import remote_exec  # noqa: PLC0415

        binding = spec.get("recovery_transport")
        if not isinstance(binding, dict):
            return None
        try:
            route = remote_exec.detached_recovery_route(root, env, timeout=min(5.0, _completion_remaining()))
            if not route or binding.get("route") != route:
                return None
            script = remote_exec.resolve_transport(worktree_path, primary_repo=root).path
            answer = remote_job_runner._run_child(
                [str(script), "fence-unsent", "--job-id", job_id],
                cwd=str(observation_cwd),
                env={**env, **route},
                timeout=min(timeout, 30.0, _completion_remaining()),
            )
            if answer.returncode != 0:
                return None
            row = remote_job_runner._status_payload(answer, identity)
        except (OSError, ValueError, RecursionError, subprocess.SubprocessError, remote_exec.TransportMissingError):
            return None
        if row is None or type(row.get("schema_version")) is not int or row["schema_version"] != 1:
            return None
        return row["state"]

    def check_never_sent(row: dict[str, Any] | None) -> dict[str, Any] | None:
        if rebound or row is None:
            return None
        done = row["state"] == "done"
        if done:
            if (
                row.get("rc") != 75
                or row.get("attempt") is not None
                or not isinstance(spec.get("recovery_transport"), dict)
            ):
                return None
        elif row["state"] != "unknown" or row.get("observer_error") != "job_record_unavailable":
            return None
        if not ledger.never_sent_question_allowed(job, seen_done=done):
            return None
        if _detached_refused_accounting(
            {**job, "stage": "done", "submit_state": "refused", "rc": 75},
            pass_state,
            backend_id=str(spec.get("backend") or ""),
        ) is None:
            return None
        answer = fence_unsent()
        if answer == "exists":
            return None
        if answer != "never_sent":
            if stage == "done":
                return transport_hold("detached_collection_retryable")
            return pending_status()
        _completion_remaining()
        try:
            refused = ledger.mark_never_sent(job_id, pass_id=pass_id, attempt=attempt)
        except (OSError, RemoteJobLedgerError):
            return transport_hold("detached_collection_retryable")
        return settle_refused(refused)

    def pending_status() -> dict[str, Any]:
        return {
            "ok": True,
            "terminal": False,
            "status": "running",
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached job status is unknown; ask again.",
        }

    if stage == "done" or reharvest_open or resume_custody:
        vm_rc = job.get("rc")
    else:
        status_command = remote_job_runner._operation_command(transport_command, "status", identity)
        try:
            status = remote_job_runner._run_child(
                status_command,
                cwd=str(observation_cwd),
                env=env,
                timeout=min(timeout, 30.0, _completion_remaining()),
            )
        except (OSError, subprocess.TimeoutExpired):
            if rebound:
                return transport_hold("detached_recovery_job_unverified")
            return {
                "ok": True,
                "terminal": False,
                "status": "running",
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "job_id": job_id,
                "attempt": attempt,
                "pass_id": pass_id,
                "task_ref": task_ref,
                "lane_id": lane_id,
                "summary": "Detached job status is unknown; ask again.",
            }
        if status.returncode != 0:
            if rebound:
                return transport_hold("detached_recovery_job_unverified")
            return {
                "ok": True,
                "terminal": False,
                "status": "running",
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "job_id": job_id,
                "attempt": attempt,
                "pass_id": pass_id,
                "task_ref": task_ref,
                "lane_id": lane_id,
                "summary": "Detached job status could not be confirmed; ask again.",
                "status_error": (status.stderr or "").strip()[-500:],
            }
        status_row = remote_job_runner._status_payload(status, identity, strict=rebound)
        if rebound and (
            status_row is None
            or status_row.get("attempt") != attempt
            or status_row.get("observer_error") is not None
            or status_row["state"] == "lost"
        ):
            return transport_hold("detached_recovery_job_unverified")
        resolution = check_never_sent(status_row)
        if resolution is not None:
            return resolution
        if status_row is None or (status_row.get("observer_error") is not None and status_row["state"] != "done"):
            return pending_status()
        remote_state = status_row.get("state")
        if isinstance(remote_state, str) and remote_state in remote_job_ledger.REMOTE_JOB_LOSS_STATES:
            _completion_remaining()
            settled = ledger.mark_done(job_id, 1, lost=remote_state)
            return settle_dead_job(settled)
        if remote_state != "done":
            return {
                "ok": True,
                "terminal": False,
                "status": "running",
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "job_id": job_id,
                "attempt": attempt,
                "pass_id": pass_id,
                "task_ref": task_ref,
                "lane_id": lane_id,
                "summary": "Detached remote job is still open.",
            }
        vm_rc = status_row.get("rc")
        if isinstance(vm_rc, bool) or not isinstance(vm_rc, int):
            return {
                "ok": True,
                "terminal": False,
                "status": "running",
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "job_id": job_id,
                "attempt": attempt,
                "pass_id": pass_id,
                "task_ref": task_ref,
                "lane_id": lane_id,
                "summary": "Detached job exit status is unknown; ask again.",
            }
        _completion_remaining()
        settled = mark_native_done(status_row, vm_rc)
        if settled.get("supervisor_failure") is True:
            return settle_dead_job(settled)
        job = settled

    if isinstance(vm_rc, bool) or not isinstance(vm_rc, int):
        return {
            "ok": True,
            "terminal": False,
            "status": "running",
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached job exit status is unknown; ask again.",
        }
    classify_wake = stage == "done" and vm_rc != 0 and not reharvest_open and not resume_custody
    if classify_wake and (vm_rc == 75 or not worktree_path.is_dir() or rebound) and not job.get("defer_reason"):
        try:
            status_command = remote_job_runner._operation_command(transport_command, "status", identity)
            status_limit = min(8.0, timeout, _completion_remaining())
            if rebound:
                status = remote_job_runner._run_child(
                    status_command,
                    cwd=str(observation_cwd),
                    env=env,
                    timeout=status_limit,
                )
            else:
                status = remote_job_runner.run_status(status_command, cwd=str(observation_cwd), timeout=status_limit)
            row = remote_job_runner._status_payload(status, identity, strict=True) if status.returncode == 0 else None
        except (OSError, subprocess.SubprocessError):
            row = None
        if rebound and (not row or row.get("attempt") != attempt or row.get("observer_error") is not None):
            return transport_hold("detached_recovery_job_unverified")
        if not row or row.get("state") != "done" or type(row.get("rc")) is not int or row["rc"] != vm_rc:
            return {
                "ok": True,
                "terminal": False,
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "job_id": job_id,
                "pass_id": pass_id,
                "reason": "detached_artifact_persistence_retryable",
                "rescue_status": "rescue_pending",
            }
        resolution = check_never_sent(row)
        if resolution is not None:
            return resolution
        _completion_remaining()
        job = mark_native_done(row, vm_rc)
        if job.get("supervisor_failure") is True:
            return settle_dead_job(job)

    # A proven pre-model exit 75 settles with zero-execution history, so its
    # terminal never wedges the lane's pass-history fold (issue #65). Every
    # other early terminal keeps its fail-closed thin receipt.
    pre_model_accounting = (
        _detached_pre_model_deferral_accounting(job, pass_state, backend_id=str(spec.get("backend") or ""))
        if vm_rc == 75 and not reharvest_open and not resume_custody
        else None
    ) or {}
    if (
        not isinstance(worktree_text, str)
        or not worktree_text
        or (not is_review_gate and not isinstance(completion_config, dict))
    ):
        failure = {
            "ok": False,
            "terminal": True,
            "outcome": "needs_guidance",
            "failed_stage": "execute",
            "job_id": job_id,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached pass cannot be resumed because its execution identity is incomplete.",
            "error": "persisted detached pass is missing worktree_path or completion_config",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "not_attempted",
            "findings": [],
            **pre_model_accounting,
        }
        return persist_terminal(failure)
    if worktree_missing:
        failure = {
            "ok": False,
            "terminal": True,
            "outcome": "worktree_unrecoverable",
            "failed_stage": "execute",
            "job_id": job_id,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached pass worktree is unavailable for harvest.",
            "error": f"detached pass worktree does not exist: {worktree_path}",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "not_attempted",
            "findings": [],
            **pre_model_accounting,
        }
        return persist_terminal(failure)

    if vm_rc == 75:
        defer_reason = job.get("defer_reason")
        defer_reason = defer_reason or "vm_admission_refused"
        summary = admission_defer_summary(str(spec.get("backend") or "remote"), defer_reason)
        # The begin reservation must not stay pending and hold the subject
        # (job j4d9174ef531e0b0fb2b3). A proven pre-model deferral settles as an
        # infra stop; without that proof the shared helper fails closed.
        try:
            deferral_settlement = settle_reservation(
                lambda: _settle_detached_exit_reservation(
                    worktree_path, job_id, vm_rc=vm_rc, collection={}, remainder={}, paths={},
                    pre_model_proven=bool(pre_model_accounting),
                )
            )
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            return {
                "ok": True,
                "terminal": False,
                "status": "running",
                "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                "reason": "detached_collection_retryable",
                "settlement_hold": "detached_exit_settlement_hold",
                "job_id": job_id,
                "attempt": attempt,
                "pass_id": pass_id,
                "task_ref": task_ref,
                "lane_id": lane_id,
                "summary": f"Detached deferral settlement is pending ({type(exc).__name__}: {exc}).",
            }
        return persist_terminal(
            {
                "ok": False,
                "outcome": OffloadOutcome.ADMISSION_DEFERRED.value,
                "failed_stage": "execute",
                "reason": defer_reason,
                "summary": summary,
                "error": summary,
                "commit_landed": False,
                "work_status": "not_landed",
                "ceremony_status": "not_attempted",
                "findings": [],
                **pre_model_accounting,
                **({"review_cycle": deferral_settlement} if deferral_settlement is not None else {}),
            }
        )

    receive_directory: str | None = None

    def custody_hold(
        reason: str,
        *,
        error: str,
        stderr: object = "",
        collection_rc: int | None = None,
        permanent: bool = False,
    ) -> dict[str, Any]:
        latest = read_pass_state(resolved_state_dir, pass_id, strict=True) or pass_state
        previous = latest.get("custody_hold")
        previous = previous if isinstance(previous, dict) and previous.get("job_id") == job_id else {}
        now = datetime.now(timezone.utc)
        first_held_at = previous.get("first_held_at")
        first_held_time = _history_timestamp(first_held_at)
        if first_held_time is None:
            first_held_at, first_held_time = now.isoformat(), now.timestamp()
        attempts = int(previous.get("attempts", 0)) + 1
        exhausted = (
            attempts >= DETACHED_COLLECTION_MAX_ATTEMPTS
            or now.timestamp() - first_held_time >= DETACHED_COLLECTION_MAX_AGE_SECONDS
        )
        diagnostic = {
            "reason": reason,
            "error": error,
            "collection_rc": collection_rc,
            "transport_stderr_tail": _collect_stderr_tail(stderr),
        }
        directories = list(previous.get("receive_directories", []))
        if receive_directory is not None and receive_directory not in directories:
            directories.append(receive_directory)
        pending = {
            "ok": True,
            "terminal": False,
            "status": "running",
            "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
            "job_id": job_id,
            "attempt": attempt,
            "pass_id": pass_id,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "summary": "Detached completion retains artifact custody; retry the same job.",
            **diagnostic,
        }
        write_pass_state(
            resolved_state_dir,
            pass_id,
            {
                **latest,
                "status": "running",
                "result": pending,
                "custody_hold": {
                    **previous,
                    "job_id": job_id,
                    "active": True,
                    **diagnostic,
                    "attempts": attempts,
                    "first_held_at": first_held_at,
                    "exhausted": exhausted,
                    "receive_directories": directories,
                    "diagnostics": [*previous.get("diagnostics", []), diagnostic][-10:],
                },
            },
        )
        if permanent or exhausted:
            return persist_terminal(
                {
                    **diagnostic,
                    "reason": "remote_collection_producer_failed" if permanent else "remote_collection_retry_exhausted",
                    "ok": False,
                    "outcome": "transport_failure",
                    "failed_stage": "execute",
                    "summary": "Detached collection failed; artifacts and remote custody are retained.",
                    "commit_landed": False,
                    "work_status": "not_landed",
                    "ceremony_status": "not_attempted",
                    "findings": [],
                },
                retain_custody=True,
            )
        return pending

    paths = _detached_artifact_paths(argv, worktree_path)
    collection = pass_state.get("detached_collection")
    try:
        retained = (
            isinstance(collection, dict)
            and collection.get("job_id") == job_id
            and collection.get("artifacts") == _detached_collection_manifest(paths)
        )
    except OSError as exc:
        return custody_hold("detached_artifact_persistence_retryable", error=str(exc))
    lane_kind, lane_kind_confirmed = (None, False) if is_review_gate else _lane_kind(root, task_ref, lane_id)
    review_gate_success_rc = vm_rc in (0, 4) and _detached_rc4_review_exempt(
        lane_kind, lane_kind_confirmed, is_review_gate=is_review_gate
    )
    if not reharvest_open and (not retained or (vm_rc == 7 and _needs_preflight_collection(worktree_path, job_id))):
        # collect propagates the VM exit status, so a failed execution's receive
        # uses fresh destinations. Old artifacts can never certify a failed fetch.
        try:
            with contextlib.ExitStack() as receive_cleanup:
                # Retain failed receives, including partial bundles. Register cleanup
                # only after the installed bytes and their receipt are durable.
                receive_directory = tempfile.mkdtemp(prefix=f"custody-{job_id}-", dir=resolved_state_dir)
                temporary = receive_directory
                collect_argv = list(argv)
                receive_paths = paths
                if vm_rc != 0 and not review_gate_success_rc:
                    receive_paths = {name: Path(temporary) / name for name in paths}
                    if "provenance" in receive_paths:
                        receive_paths["preflight_effect"] = Path(str(receive_paths["provenance"]) + ".effect")
                    for index in range(2, len(collect_argv) - 1):
                        if collect_argv[index] in {
                            "--out",
                            "--result-out",
                            "--debug-out",
                            "--stream-out",
                            "--selfverify-out",
                            "--uncommitted-out",
                            "--phases-out",
                            "--provenance-out",
                        }:
                            original = Path(collect_argv[index + 1]).expanduser()
                            if not original.is_absolute():
                                original = worktree_path / original
                            name = next(name for name, path in paths.items() if path == original)
                            collect_argv[index + 1] = str(receive_paths[name])
                rescue_notice = Path(temporary) / "supervisor-failure"
                collect_env = {**env, "WORKBAY_REMOTE_RESCUE_NOTICE": str(rescue_notice)}
                try:
                    collected = remote_job_runner.collect_only(
                        collect_argv,
                        cwd=str(worktree_path),
                        env=collect_env,
                        timeout=min(timeout, _completion_remaining()),
                    )
                except subprocess.TimeoutExpired as exc:
                    return custody_hold(
                        "detached_collection_retryable", error="collection timed out", stderr=exc.stderr
                    )
                except OSError as exc:
                    return custody_hold("detached_collection_retryable", error=str(exc))
                if vm_rc != 0 and collected.returncode == 73 and rescue_notice.is_file():
                    if rescue_notice.read_text().strip() != job_id:
                        raise OSError("supervisor receipt identity mismatch")
                    settled = ledger.mark_done(job_id, vm_rc, supervisor_failure=True)
                    receive_cleanup.callback(shutil.rmtree, temporary)
                    return settle_dead_job(settled)
                if "remote_agent: artifact_snapshot_failed" in (collected.stderr or "").splitlines():
                    return custody_hold(
                        "detached_collection_artifacts_unavailable",
                        error="artifact_snapshot_failed",
                        stderr=collected.stderr,
                        collection_rc=collected.returncode,
                        permanent=True,
                    )
                if collected.returncode == 75:
                    return custody_hold(
                        "detached_collection_retryable",
                        error="collection not ready",
                        collection_rc=75,
                        stderr=collected.stderr,
                    )
                if (
                    collected.returncode == 76
                    and "remote_agent: review_cycle_analysis refused: analysis_mutated_source"
                    in (collected.stderr or "")
                ):
                    # The transport's analysis_mutated_source refusal is permanent,
                    # bounded to one receive. Preserve its existing terminal outcome.
                    return persist_terminal(
                        {
                            "ok": False,
                            "outcome": "transport_failure",
                            "failed_stage": "execute",
                            "summary": "Detached remote job artifacts could not be collected.",
                            "error": f"detached remote job collection exited rc={collected.returncode}",
                            "transport_stderr_tail": _collect_stderr_tail(collected.stderr),
                            "commit_landed": False,
                            "work_status": "not_landed",
                            "ceremony_status": "not_attempted",
                            "findings": [],
                        }
                    )
                if collected.returncode not in {0, vm_rc}:
                    return custody_hold(
                        "detached_collection_retryable",
                        error=f"detached remote job collection exited rc={collected.returncode}",
                        stderr=collected.stderr,
                        collection_rc=collected.returncode,
                    )
                try:
                    provenance: dict[str, Any] = {}
                    # A retry may add protected proof, never replace the first collection.
                    if not retained and vm_rc != 0 and not review_gate_success_rc:
                        _detached_collection_manifest(receive_paths)
                        if "patch" not in receive_paths or not receive_paths["patch"].is_file():
                            raise _DetachedCollectionUnavailable("detached_patch_unavailable")
                        refusal = _stamp_detached_source_provenance(
                            provenance,
                            receive_paths.get("provenance"),
                            worktree_path=worktree_path,
                            start_head=completion_config.get("start_head_ref"),
                        )
                        if refusal == "missing":
                            if vm_rc == 7:
                                return custody_hold(
                                    "detached_preflight_evidence_hold",
                                    error="source_provenance_missing",
                                    stderr=collected.stderr,
                                    collection_rc=collected.returncode,
                                )
                            # A complete receive from a finished failed producer
                            # has no provenance to retry (setup failed before it).
                            return custody_hold(
                                "detached_collection_artifacts_unavailable",
                                error="source_provenance_missing",
                                stderr=collected.stderr,
                                collection_rc=collected.returncode,
                                permanent=True,
                            )
                        if refusal is not None:
                            raise _DetachedCollectionUnavailable(f"source_provenance_{refusal}")
                        for name, source in receive_paths.items():
                            target = paths[name]
                            target.parent.mkdir(parents=True, exist_ok=True)
                            if source.exists():
                                # Destinations may be on another filesystem from state_dir.
                                staged = target.with_name(f".custody-{job_id}-{name}")
                                try:
                                    shutil.copyfile(source, staged)
                                    with staged.open("rb") as stream:
                                        os.fsync(stream.fileno())
                                    os.replace(staged, target)
                                finally:
                                    staged.unlink(missing_ok=True)
                            else:
                                target.unlink(missing_ok=True)
                    if not retained:
                        collection = {"job_id": job_id, "artifacts": _detached_collection_manifest(paths), **provenance}
                        latest = read_pass_state(resolved_state_dir, pass_id, strict=True) or pass_state
                        write_pass_state(resolved_state_dir, pass_id, {**latest, "detached_collection": collection})
                    receive_directory = None
                    receive_cleanup.callback(shutil.rmtree, temporary)
                except _DetachedCollectionUnavailable as exc:
                    return custody_hold(
                        "detached_collection_artifacts_unavailable",
                        error=str(exc),
                        stderr=collected.stderr,
                        collection_rc=collected.returncode,
                    )
                except OSError as exc:
                    return custody_hold(
                        "detached_artifact_persistence_retryable", error=str(exc), stderr=collected.stderr
                    )
        except OSError as exc:
            return custody_hold("detached_artifact_persistence_retryable", error=str(exc))

    remainder: dict[str, Any] = {}
    _stamp_detached_remainder_evidence(remainder, paths.get("uncommitted"))
    if vm_rc == 7:
        # Exit 7 alone is unknown. Only the real collector's authenticated
        # wrapper/protected-effect observation can release this reservation.
        # Re-read that proof and the installed pair on every crash/retry; never
        # derive forgiveness from the author result or rewrite settled history.
        from .review_cycle_dispatch import (
            _receipt_path,
            managed_refusal_evidence,
            read_execution_effect,
            settle_actual,
        )

        try:
            receipt = json.loads(_receipt_path(worktree_path, job_id).read_bytes())
            if not isinstance(receipt, dict):
                raise ValueError("detached_preflight_proof_unknown")
            refusal = managed_refusal_evidence(worktree_path, receipt)
            execution = (receipt.get("native_pre_model_refusal") or {}).get("execution")
            if (
                receipt.get("settlement_owner") != "engine"
                or receipt.get("identity", {}).get("dispatch_id") != job_id
                or refusal is None
                or refusal.get("phase") != "execution_preflight"
                or not isinstance(execution, dict)
                or execution.get("provenance") != read_execution_effect(paths["provenance"])
                or execution.get("effect") != read_execution_effect(paths["preflight_effect"])
                or collection.get("artifacts") != _detached_collection_manifest(paths)
            ):
                raise ValueError("detached_preflight_proof_unknown")
            settled = settle_actual(
                worktree_path, receipt["identity"], outcome=refusal["outcome"], refusal_reason=refusal["reason"]
            )
            if settled.status != "settled":
                raise ValueError(f"detached_preflight_settlement_{settled.reason}")
        except (OSError, ValueError, KeyError, TypeError) as exc:
            return custody_hold("detached_preflight_evidence_hold", error=str(exc))
        return persist_terminal(
            {
                "ok": False,
                "outcome": refusal["outcome"],
                "reason": refusal["reason"],
                "failed_stage": "execute",
                "summary": "Native provisioning refused before model entry; original reservation settled.",
                "commit_landed": False,
                "work_status": "not_landed",
                "ceremony_status": "not_attempted",
                "findings": [],
                "pre_dispatch_refusal": refusal,
                "review_cycle": {"reservation": receipt["decision"], "settlement": asdict(settled)},
            },
            settled_preflight=True,
        )
    implement_rc4_typed_handoff = (
        vm_rc == 4
        and lane_kind_confirmed
        and lane_kind == "implement"
        and _detached_rc4_has_typed_needs_guidance(paths.get("result"))
    )
    if vm_rc != 0 and not review_gate_success_rc and not implement_rc4_typed_handoff:
        # The begin phase's engine-owned reservation must be settled before the
        # terminal publication, or it stays pending forever (decision 53775).
        try:
            exit_settlement = _settle_detached_exit_reservation(
                worktree_path, job_id, vm_rc=vm_rc, collection=collection, remainder=remainder, paths=paths
            )
        except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            return custody_hold("detached_exit_settlement_hold", error=f"{type(exc).__name__}: {exc}")
        # The exit code alone certifies nothing: keep every AVAILABLE authentic
        # fact of a paid attempt at first publication (same derivation as repair).
        return persist_terminal(
            _first_publication_terminal_history(
                {
                    "ok": False,
                    "outcome": "transport_failure",
                    "failed_stage": "execute",
                    "summary": "Detached remote job exited unsuccessfully.",
                    "error": f"detached remote job exited rc={vm_rc}",
                    "commit_landed": False,
                    "work_status": "not_landed",
                    "ceremony_status": "not_attempted",
                    "findings": [],
                    "source_provenance": collection.get("source_provenance"),
                    **remainder,
                    **({"review_cycle": exit_settlement} if exit_settlement is not None else {}),
                },
                job_id=job_id,
                rc=vm_rc,
                spec=spec,
                worktree_path=worktree_path,
                state_dir=resolved_state_dir,
                completion_config=completion_config,
            )
        )

    if not is_review_gate and not (lane_kind_confirmed and lane_kind == "review"):
        index_lock_error = _wait_for_lane_index_lock(worktree_path)
        if index_lock_error is not None:
            return custody_hold("detached_collection_retryable", error=f"lane_index_locked: {index_lock_error}")

    if resume_custody:
        latest = read_pass_state(resolved_state_dir, pass_id, strict=True) or pass_state
        retained_hold = dict(latest["custody_hold"])
        superseded = list(retained_hold.get("superseded_results", []))
        if isinstance(recorded_result, dict) and recorded_result.get("reason") == "remote_collection_retry_exhausted":
            superseded.append(dict(recorded_result))
        # The engine's idempotency check must see a pending receipt. Keep the
        # failed settlement and a crash-replay marker with the original hold.
        write_pass_state(
            resolved_state_dir,
            pass_id,
            {
                **latest,
                "status": "running",
                "result": {
                    "terminal": False,
                    "outcome": OffloadOutcome.REMOTE_JOB_PENDING.value,
                    "job_id": job_id,
                    "attempt": attempt,
                    "pass_id": pass_id,
                    "task_ref": task_ref,
                    "lane_id": lane_id,
                },
                "custody_hold": {**retained_hold, "resume_pending": True, "superseded_results": superseded},
            },
        )

    if is_review_gate:
        from . import review_runner as _review_runner_mod  # noqa: PLC0415

        gate_result = _review_runner_mod.finalize_detached_review_gate(
            job=job,
            pass_state=pass_state,
            persisted_selection=persisted_selection,
            worktree_path=worktree_path,
            orchestrator_root=root,
            result_file=paths.get("result"),
            debug_file=paths.get("debug"),
            stream_file=paths.get("stream"),
            phases_file=paths.get("phases"),
        )
        return persist_terminal(gate_result)

    engine_args = dict(completion_config)
    _completion_remaining()
    engine_args.pop("start_head_ref", None)
    engine_args.pop("validation_operation_id", None)
    engine_args.update(
        {
            "orchestrator_root": root,
            "task_ref": task_ref,
            "lane_id": lane_id,
            "session": str(pass_state.get("session") or f"{task_ref}-{lane_id}"),
            "worktree_path": worktree_path,
            "pass_id": pass_id,
            "state_dir": resolved_state_dir,
            "test_cmd": completion_config.get("test_cmd"),
            "detached_completion_job_id": job_id,
            "detached_completion_start_head": completion_config.get("start_head_ref"),
        }
    )
    # A reopened retained receipt is artifact-only on every completion entry. The
    # direct reharvest's own fence ends with its call, so a collector replaying an
    # interrupted reharvest takes the restriction from the durable reopen marker.
    fence_token = _fence_retained_reharvest_review(job_id) if reharvest_open else None
    try:
        result = run_offload_pass_engine(**engine_args)
    except _DetachedArtifactPersistenceError as exc:
        return custody_hold("detached_artifact_persistence_retryable", error=str(exc))
    finally:
        if fence_token is not None:
            _RETAINED_REHARVEST_REVIEW_JOB.reset(fence_token)
    _completion_remaining()
    if isinstance(result, dict) and result.get("terminal") is False:
        return result
    if not isinstance(result, dict):
        result = {
            "ok": False,
            "outcome": "error",
            "failed_stage": "execute",
            "summary": "Detached pass completion returned an invalid result.",
            "error": "offload engine returned a non-object completion result",
            "commit_landed": False,
            "work_status": "not_landed",
            "ceremony_status": "failed",
            "findings": [],
        }
    return persist_terminal(result, from_engine=True)
