"""Hub-owned worktree_lanes read/write operations."""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager, ExitStack, closing, nullcontext
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, unquote

from workbay_protocol.lane_terminal import LaneTerminalPayload, LaneTerminalPinnedSource

from . import lane_landing_proof
from .coordination_declaration import ExecutionDomain, declaration_errors
from .lane_close_evidence import TerminalPinConflictError, hold_terminal_pin, verify_direct_terminal_pin
from .lane_notes import REGISTRY_CORRECTION_KEY, ReservedLaneNotesError, merge_lane_notes, notes_envelope
from .lane_resource_producer import LaneResourceConflict, execute_lane_change, prepare_lane_binding, replay_receipt
from .lane_status_edges import (
    LANE_STATUS_CHART_ID,
    LANE_STATUS_CHART_VERSION,
    LANE_STATUS_EDGE_DIGEST,
    LANE_STATUS_EDGES,
)
from .runtime import get_runtime_config
from .shared_primitives import (
    CLOSEABLE_LANE_STATUSES,
    TERMINAL_LANE_STATUSES,
    _envelope,
    _normalize_optional_text,
    _resolve_task_ref,
    _row_to_dict,
)
from .shared_schema import WORKTREE_LANE_BRANCH_TIP_SOURCES, _get_db_connection, connect_handoff_db
from .shared_write_context import (
    WriteActor,
    _resolve_write_actor,
    assert_no_write_lock_held,
    collect_target_context_warnings,
)

if TYPE_CHECKING:
    from workbay_orchestrator_mcp.orchestration.resource_events import LaneTerminalReceipt

_log = logging.getLogger(__name__)

# closed_stale is the reaper terminal status (schema CHECK + reclaim scans);
# operators open/update through LANE_STATUSES; close_lane stays closed|merged.
LANE_STATUSES = frozenset(
    {"planned", "active", "blocked", "review", "validated", "gated", "merged", "closed", "closed_stale"}
)
# The public open/update schema can round-trip closed_stale rows. New
# transitions into closed_stale require the reaper's stale observation.
OPENABLE_LANE_STATUSES = frozenset({"planned", "active", "blocked", "review", "validated", "gated", "closed_stale"})
# SQL IN-list text for the lane terminal set, in sorted (process-stable) order.
_TERMINAL_LANE_STATUS_SQL = ", ".join(f"'{status}'" for status in sorted(TERMINAL_LANE_STATUSES))

# Sentinel so "after_id omitted" and "after_id=None" are distinct modes.
# Omitted -> legacy OFFSET paging; None -> keyset first page (PLAN0181-S2KEYSETSEED-01).
_UNSET = object()
# Omitted update_lane expectation disables CAS; explicit None requires SQL NULL.
_EXPECTED_TIP_UNSET = object()
_EXPECTED_SOURCE_UNSET = object()
_ROUTING_FIELDS = ("backend", "model", "reasoning_effort", "speed", "tier")
_LANE_CLOSE_OBSERVATION = (
    "id",
    "identity_seq",
    "cycle_epoch",
    "status",
    "worktree_path",
    "branch",
    "lane_kind",
    "branch_tip_sha",
    "branch_tip_source",
    "branch_tip_observed_at",
    "landing_commit_sha",
)
LANE_CENSUS_OBSERVATION = (
    "id",
    "identity_seq",
    "cycle_epoch",
    "branch_tip_sha",
    "status",
    "branch",
    "worktree_path",
    "notes",
)

# Machine-readable cause when the CURRENT_TASK side-effect fails after a
# committed lane SQL write (FW2-WV04-F1 / OBS-04). Callers must not string-match
# the prose ``error`` field.
CURRENT_TASK_SIDE_EFFECT_ERROR_TYPE = "current_task_side_effect_failed"
# Programming / contract errors (TypeError, AttributeError, ImportError) from the
# side-effect path must not be typed as infrastructure failure (OBS-08).
CURRENT_TASK_SIDE_EFFECT_PROGRAMMING_ERROR_TYPE = "current_task_side_effect_programming_error"

# Exception classes that indicate a programming/contract bug in the side-effect
# call path rather than an infrastructure/render failure.
_PROGRAMMING_SIDE_EFFECT_ERRORS = (TypeError, AttributeError, ImportError)

# Full identity only. A short SHA is refused, never truncated or padded.
_FULL_COMMIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def _parse_full_commit_sha(value: object, field: str) -> tuple[str | None, str | None]:
    """Return ``(normalized_sha_or_none, error_or_none)``.

    ``None`` / blank means omit (preserve the stored column). Any other
    present value must be a full 40-hex SHA; mixed case is normalized to
    lowercase. Never truncate, pad, or expand an abbreviation.
    """
    if value is None:
        return None, None
    if not isinstance(value, str):
        return None, f"{field} must be a full 40-hex commit sha."
    stripped = value.strip()
    if not stripped:
        return None, None
    normalized = stripped.lower()
    if not _FULL_COMMIT_SHA_RE.fullmatch(normalized):
        return None, f"{field} must be a full 40-hex commit sha."
    return normalized, None


def _parse_lane_identity(
    landing_commit_sha: object, branch_tip_sha: object, branch_tip_source: object
) -> tuple[str | None, str | None, str | None, str | None]:
    """Validate identity before any write, including a source supplied alone."""
    landing, landing_error = _parse_full_commit_sha(landing_commit_sha, "landing_commit_sha")
    tip, tip_error = _parse_full_commit_sha(branch_tip_sha, "branch_tip_sha")
    source = None
    source_error = None
    if branch_tip_source is not None:
        if isinstance(branch_tip_source, str):
            source = _normalize_optional_text(branch_tip_source)
        if not isinstance(branch_tip_source, str) or (
            source is not None and source not in WORKTREE_LANE_BRANCH_TIP_SOURCES
        ):
            source_error = "branch_tip_source must be one of: " + ", ".join(WORKTREE_LANE_BRANCH_TIP_SOURCES)
    return landing, tip, source, landing_error or tip_error or source_error


def _echo_identity_shas(lane: dict[str, Any] | None) -> dict[str, object]:
    if not isinstance(lane, dict):
        return {
            "landing_commit_sha": None,
            "branch_tip_sha": None,
            "branch_tip_source": None,
            "branch_tip_observed_at": None,
        }
    return {
        "landing_commit_sha": lane.get("landing_commit_sha"),
        "branch_tip_sha": lane.get("branch_tip_sha"),
        "branch_tip_source": lane.get("branch_tip_source"),
        "branch_tip_observed_at": lane.get("branch_tip_observed_at"),
    }


def _current_task_md_written_from_result(result: object) -> bool:
    """Interpret a ``generate_current_task_md`` / ``render_handoff`` envelope.

    Production returns a v2 envelope ``{ok: True, data: {written: bool, ...}}``.
    Only a recognised success envelope with nested ``written is True`` reports
    written; every other shape (including unrecognised) is NOT written (OBS-08 /
    FW2-WV04-F2). The ``ok is not True`` guard is load-bearing: a falsy ok with a
    valid nested ``data.written is True`` must still report NOT written (TEST-15 /
    CARD-07).
    """
    if not isinstance(result, dict):
        return False
    if result.get("ok") is not True:
        return False
    data = result.get("data")
    if not isinstance(data, dict):
        return False
    return data.get("written") is True


def _write_current_task_md_for_task(conn: object, task_ref: str) -> tuple[bool, str | None]:
    """Regenerate CURRENT_TASK side-effect after a successful lane SQL write.

    Returns ``(written, error_type)``. ``written`` is True only when the render
    call returns a recognised success envelope with nested ``data.written is
    True``. Unrecognised shapes, ``ok is not True``, and ``written is not True``
    all report ``written=False`` with ``error_type`` set to the infrastructure
    side-effect constant (OBS-08). Never raises: callers surface dual-write
    outcome on the MCP envelope instead of leaking exceptions
    [cs0166-r13-17]. ``conn`` is discarded — generate_current_task_md opens its
    own connection. Callers must invoke this **after** the primary write
    transaction commits (HOLDERCLASS-R1-F3 / CON-18): the nested open + full
    render + file write must not run while RESERVED is held.

    On swallowed exceptions, logs the exception type (OBS-08) and classifies
    TypeError / AttributeError / ImportError under the programming-error
    ``error_type`` so a signature/refactor bug is not misreported as
    infrastructure failure. Other exceptions keep the infrastructure type.
    Broad ``Exception`` is still caught and not re-raised.
    """
    del conn
    try:
        from . import generate_current_task_md  # noqa: PLC0415

        result = generate_current_task_md(task_ref=task_ref, write_file=True)
    except Exception as exc:
        # OBS-08: do not hide the exception class when swallowing.
        _log.warning(
            "CURRENT_TASK side-effect failed for task_ref=%s: %s: %s",
            task_ref,
            type(exc).__name__,
            exc,
            exc_info=True,
        )
        if isinstance(exc, _PROGRAMMING_SIDE_EFFECT_ERRORS):
            return False, CURRENT_TASK_SIDE_EFFECT_PROGRAMMING_ERROR_TYPE
        return False, CURRENT_TASK_SIDE_EFFECT_ERROR_TYPE
    if _current_task_md_written_from_result(result):
        return True, None
    return False, CURRENT_TASK_SIDE_EFFECT_ERROR_TYPE


def _get_lane_row(conn: sqlite3.Connection, task_ref: str, lane_id: str) -> sqlite3.Row | None:
    row: sqlite3.Row | None = conn.execute(
        "SELECT * FROM worktree_lanes WHERE task_ref = ? AND lane_id = ?",
        (task_ref, lane_id),
    ).fetchone()
    return row


@dataclass(frozen=True)
class LaneReceiptEvidence:
    """Historical event identity, verified by the orchestrator before mutation."""

    task_ref: str
    lane_id: str
    run_id: str
    receipt_commit: str
    tip: str
    gate_id: int
    observed_at: str

    def audit_line(self) -> str:
        return "Receipt-backed tip repair: " + json.dumps(asdict(self), sort_keys=True)


@dataclass(frozen=True)
class LaneReceiptCASResult:
    applied: bool
    reason: str


def repair_lane_receipt_identity(
    *, expected_row: dict[str, Any], evidence: LaneReceiptEvidence
) -> LaneReceiptCASResult:
    """Internal sink: caller holds ownership and revalidates immutable receipt proof.

    Every column of the observed row participates in one NULL-safe predicate.
    The ordinary update API and its ranking remain unchanged; this is a
    separate, explicit historical correction with a retained audit line.
    """
    if (
        expected_row.get("task_ref") != evidence.task_ref
        or expected_row.get("lane_id") != evidence.lane_id
        or expected_row.get("status") != "merged"
        or expected_row.get("landing_commit_sha") != evidence.receipt_commit
        or expected_row.get("branch_tip_source") != "branch"
        or expected_row.get("branch_tip_observed_at") != expected_row.get("created_at")
        or not evidence.observed_at
        or not _FULL_COMMIT_SHA_RE.fullmatch(evidence.tip)
        or not _FULL_COMMIT_SHA_RE.fullmatch(evidence.receipt_commit)
        or not re.fullmatch(r"[0-9a-f]{32}", evidence.run_id)
    ):
        return LaneReceiptCASResult(False, "invalid_repair_identity")
    with _get_db_connection(begin_immediate=True) as conn:
        columns = [row[1] for row in conn.execute("PRAGMA table_info(worktree_lanes)")]
        if set(columns) != set(expected_row):
            return LaneReceiptCASResult(False, "incomplete_row_snapshot")
        predicate = " AND ".join(f'"{column}" IS ?' for column in columns)
        notes = merge_lane_notes(expected_row.get("notes"), evidence.audit_line(), append_to_prose=True)
        cursor = conn.execute(
            "UPDATE worktree_lanes SET branch_tip_sha = ?, branch_tip_source = 'backfill', "
            "branch_tip_observed_at = ?, notes = ?, updated_at = datetime('now') WHERE " + predicate,
            (
                evidence.tip,
                evidence.observed_at,
                notes,
                *(expected_row[column] for column in columns),
            ),
        )
        return LaneReceiptCASResult(cursor.rowcount == 1, "applied" if cursor.rowcount == 1 else "row_changed")


def _illegal_lane_transition(tool: str, row: Any, target: str) -> dict[str, Any]:
    source = row["status"]
    return _envelope(
        ok=False,
        tool=tool,
        entity="lane",
        data={
            "error": f"Lane status change {source!r} to {target!r} refused.",
            "error_kind": "illegal_transition",
            "reason": "illegal_transition",
            "from": source,
            "to": target,
            "receipt": {
                "schema": "workbay/illegal-transition@1",
                "task_ref": row["task_ref"],
                "lane_id": row["lane_id"],
                "from": source,
                "to": target,
                "chart_id": LANE_STATUS_CHART_ID,
                "chart_version": LANE_STATUS_CHART_VERSION,
                "edge_set_digest": LANE_STATUS_EDGE_DIGEST,
                "enforced": True,
                "caller": tool,
                "reason": "illegal_transition",
                "at": datetime.now(UTC).isoformat(),
            },
        },
    )


def _public_lane_transition_allowed(source: str | None, target: str) -> bool:
    if source == target:
        return True
    # Stale close, tip-move recovery, and materialization release each require
    # an observation from their generation-fenced writers.
    return (
        source != "closed"
        and target != "closed_stale"
        and (source, target) != ("closed_stale", "blocked")
        and not (target == "planned" and source in {"active", "blocked"})
        and (source, target) in LANE_STATUS_EDGES
    )


def _census_reset_allowed(
    source: str | None,
    target: str,
    expected_row: Mapping[str, object] | None,
    evidence: Mapping[str, object] | None,
) -> bool:
    if expected_row is None or evidence is None:
        return False
    commits = evidence.get("commit_count")
    return (
        (source, target) == ("active", "planned")
        and (source, target) in LANE_STATUS_EDGES
        and all(field in expected_row for field in LANE_CENSUS_OBSERVATION)
        and all(type(expected_row[field]) is int for field in ("id", "identity_seq", "cycle_epoch"))
        and all(evidence.get(field) is False for field in ("live_process", "fresh_marker", "dirty"))
        and type(commits) is int
        and commits == 0
    )


def lane_reopen_forbidden(row: Any) -> bool:
    """True when reopening would erase recorded landing evidence."""
    if row is None:
        return False
    return row["status"] == "merged" or row["landing_commit_sha"] is not None


def _lane_terminal_refusal(tool: str, row: Any) -> dict[str, Any]:
    """The one ``lane_terminal`` refusal (finding 26118): a terminal row is not rewritten."""
    return _envelope(
        ok=False,
        tool=tool,
        data={
            "error": "Terminal lanes require an explicit reopen_reason before changing status.",
            "error_kind": "lane_terminal",
            "lane": _row_to_dict(row),
        },
        entity="lane",
    )


def _lane_status_conflict(tool: str, *, reason: str | None = None) -> dict[str, Any]:
    return _envelope(
        ok=False,
        tool=tool,
        entity="lane",
        data={
            "error": "Lane status changed or the released row is terminal.",
            "error_kind": "lane_status_conflict",
            **({"reason": reason} if reason is not None else {}),
        },
    )


def _matches_lane_observation(row: Any, expected: Mapping[str, object]) -> bool:
    return row is not None and all(key in row.keys() and row[key] == value for key, value in expected.items())


def _merge_proof_refusal(tool: str, row: Any, probe: lane_landing_proof.LaneMergeProbe) -> dict[str, Any]:
    return _envelope(
        ok=False,
        tool=tool,
        entity="lane",
        data={
            "error": f"Lane '{row['lane_id']}' has no proved integration commit containing its tip.",
            "error_kind": "unlanded_branch_tip",
            "reason": probe.reason,
            "lane_id": row["lane_id"],
            "branch": row["branch"],
            "branch_tip_sha": probe.tip,
            "integration_ref": probe.integration_ref,
        },
    )


def _lane_reclaim_fenced(tool: str) -> dict[str, Any]:
    return _envelope(
        ok=False,
        tool=tool,
        entity="lane",
        data={
            "error": "Lane reclaim is in progress; retry after the fence is released.",
            "error_kind": "lane_reclaim_fenced",
            "retryable": True,
        },
    )


def _lane_resource_conflict(tool: str, exc: LaneResourceConflict) -> dict[str, Any]:
    return _envelope(ok=False, tool=tool, entity="lane", data={"error": str(exc), "error_kind": str(exc)})


def _lane_replay(conn, *, tool: str, task_ref: str, lane_id: str, event_id: str | None) -> dict | None:
    try:
        receipt = replay_receipt(conn, task_ref=task_ref, lane_id=lane_id, operation=tool, event_id=event_id)
    except LaneResourceConflict as exc:
        return _lane_resource_conflict(tool, exc)
    if receipt is None:
        return None
    data = {
        "lane": receipt["snapshot"]["lane"],
        "task_ref": task_ref,
        "lifecycle_resource": receipt,
        "idempotent": True,
        "current_task_md_written": None,
    }
    if tool == "close_lane":
        data["pruned_lane_messages"] = 0
    return _envelope(ok=True, tool=tool, entity="lane", data=data)


def _close_notes_refusal(exc: ReservedLaneNotesError) -> dict[str, Any]:
    return _envelope(
        ok=False,
        tool="close_lane",
        data={"error": str(exc), "error_kind": "reserved_engine_field", "fields": exc.fields},
        entity="lane",
    )


def _already_terminal_close(
    conn, row: Any, event_id: str | None, warnings: list[str], notes: str | None
) -> dict[str, Any]:
    lane = _row_to_dict(row)
    replay = _lane_replay(conn, tool="close_lane", task_ref=row["task_ref"], lane_id=row["lane_id"], event_id=event_id)
    if replay is not None and not replay["ok"]:
        return replay
    try:
        merge_lane_notes(row["notes"], notes)
    except ReservedLaneNotesError as exc:
        return _close_notes_refusal(exc)
    data = replay["data"] if replay is not None and replay["data"]["lane"] == lane else {}
    return _envelope(
        ok=True,
        tool="close_lane",
        entity="lane",
        data={
            **data,
            "lane": lane,
            "task_ref": row["task_ref"],
            "already_terminal": True,
            "terminal_status": row["status"],
            "reason": "already_terminal",
            "pruned_lane_messages": 0,
            "current_task_md_written": None,
            **_echo_identity_shas(lane),
        },
        warnings=warnings,
    )


@declaration_errors
def open_lane(
    *,
    lane_id: str,
    worktree_path: str,
    branch: str,
    title: str | None = None,
    objective: str | None = None,
    owner_agent: str | None = None,
    model: str | None = None,
    backend: str | None = None,
    reasoning_effort: str | None = None,
    speed: str | None = None,
    tier: str | None = None,
    test_cmd: str | None = None,
    lane_kind: str | None = None,
    status: str = "planned",
    notes: str | None = None,
    task_ref: str | None = None,
    actor: WriteActor | None = None,
    landing_commit_sha: str | None = None,
    branch_tip_sha: str | None = None,
    branch_tip_source: str | None = None,
    reopen_reason: str | None = None,
    expected_status: str | None = None,
    event_id: str | None = None,
    execution_domain: ExecutionDomain | None = None,
    coordination_owner_proof: dict | None = None,
    refuse_landed: bool = False,
    _insert_only: bool = False,
    _expected_row: Mapping[str, object] | None = None,
    _routing_values: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Insert or update a worktree lane row (upsert).

    ``lane_kind`` is ``'implement'`` (default) or ``'review'`` (implementation note R3).
    Omitting it (``None``) defaults a NEW lane to ``'implement'`` and PRESERVES the
    stored kind on a re-upsert (so a status/notes refresh never resets a review
    lane) — the same omit-preserve contract test_cmd uses, kept NOT NULL via the
    column default.

    Omit-preserve on re-upsert also applies to optional text fields whose Python
    default is ``None``: ``title``, ``objective``, ``notes``, ``owner_agent``,
    ``model``, ``backend``, ``reasoning_effort``, ``speed``, ``tier``, and
    ``test_cmd``. A caller that
    refreshes ``worktree_path``/``branch``/``status`` without re-supplying those
    fields must not wipe stored values via bare ``excluded.*`` (NULL wins)
    [cs0166-r13-18]. Required path/branch and explicit status still overwrite.

    A charted reopen of a stale-closed row requires ``reopen_reason``, which
    is appended to notes. ``refuse_landed=True`` additionally protects
    landing-stamped rows on the explicit reopen path.
    """
    if status in {"validated", "gated"}:
        return _envelope(
            ok=False,
            tool="open_lane",
            data={"error": "native milestone permit required", "error_kind": "native_validation_required"},
            entity="lane",
        )
    parsed_landing, parsed_tip, parsed_source, identity_error = _parse_lane_identity(
        landing_commit_sha, branch_tip_sha, branch_tip_source
    )
    if identity_error is not None:
        return _envelope(
            ok=False,
            tool="open_lane",
            data={"error": identity_error, "error_kind": "invalid_lane_identity"},
            entity="lane",
        )
    normalized_lane_id = _normalize_optional_text(lane_id)
    normalized_path = _normalize_optional_text(worktree_path)
    normalized_branch = _normalize_optional_text(branch)
    if normalized_lane_id is None:
        return _envelope(ok=False, tool="open_lane", data={"error": "lane_id is required."}, entity="lane")
    if normalized_path is None:
        return _envelope(ok=False, tool="open_lane", data={"error": "worktree_path is required."}, entity="lane")
    if normalized_branch is None:
        return _envelope(ok=False, tool="open_lane", data={"error": "branch is required."}, entity="lane")
    if status not in OPENABLE_LANE_STATUSES | {"closed", "merged"}:
        return _envelope(
            ok=False,
            tool="open_lane",
            data={
                "error": (
                    f"Invalid status for open_lane. Valid: "
                    f"{', '.join(sorted(OPENABLE_LANE_STATUSES))}. "
                    "Use close_lane for closed|merged (reclaims lane_messages)."
                )
            },
            entity="lane",
        )
    if lane_kind is not None and lane_kind not in ("implement", "review"):
        return _envelope(
            ok=False,
            tool="open_lane",
            data={"error": "Invalid lane_kind. Valid: implement, review"},
            entity="lane",
        )
    # Registration identity round-trips; landing projects the authoritative tip
    # before marking the lane merged if the branch has advanced since setup.
    opened_tip = parsed_tip
    opened_tip_source = parsed_source
    normalized_reopen_reason = _normalize_optional_text(reopen_reason)
    if _routing_values is not None:
        backend, model, reasoning_effort, speed, tier = (_routing_values[field] for field in _ROUTING_FIELDS)
    routing_assignments = ", ".join(
        f"{field} = excluded.{field}"
        if _routing_values is not None
        else f"{field} = COALESCE(excluded.{field}, worktree_lanes.{field})"
        for field in _ROUTING_FIELDS
    )
    merge_probe = None
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        warnings: list[str] = []
        resolved_owner = owner_agent
        if actor is not None:
            ctx = _resolve_write_actor(conn, actor, task_ref=resolved_task_ref)
            warnings = collect_target_context_warnings(conn, ctx, task_ref=resolved_task_ref)
            resolved_owner = owner_agent or ctx.agent
        prepared_row = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        prepared_row = dict(prepared_row) if prepared_row is not None else None
        replay_values = dict(
            branch=normalized_branch,
            worktree_path=normalized_path,
            owner_agent=resolved_owner,
            branch_tip_sha=opened_tip or (prepared_row or {}).get("branch_tip_sha"),
            status=status,
            backend=backend,
            model=model,
            reasoning_effort=reasoning_effort,
            speed=speed,
            tier=tier,
        )
        if execution_domain is not None:
            replay = _lane_replay(
                conn, tool="open_lane", task_ref=resolved_task_ref, lane_id=normalized_lane_id, event_id=event_id
            )
            if replay is not None:
                if replay.get("ok") is True:
                    from .coordination_declaration import verify_declaration_replay

                    verify_declaration_replay(
                        conn,
                        replay["data"]["lifecycle_resource"]["snapshot"],
                        prepared_row,
                        domain=execution_domain,
                        proof=coordination_owner_proof,
                        values=replay_values,
                    )
                return replay
        from .validation_lane import policy_source_current

        validation_fresh = (
            policy_source_current(conn, prepared_row) if status == "merged" and prepared_row is not None else False
        )
        if (
            status == "merged"
            and prepared_row is not None
            and prepared_row["status"] not in TERMINAL_LANE_STATUSES
            and prepared_row["landing_commit_sha"] is not None
            and normalized_reopen_reason is not None
            and _public_lane_transition_allowed(prepared_row["status"], status)
        ):
            merge_probe = lane_landing_proof.prove_lane_merge(
                conn,
                prepared_row,
                tip=opened_tip,
                tip_source=opened_tip_source,
                landing_commit=parsed_landing or prepared_row["landing_commit_sha"],
            )
    binding = prepare_lane_binding(normalized_path, normalized_branch)
    adopting_retired = False
    if (
        execution_domain is not None
        and prepared_row is not None
        and prepared_row.get("status") == "merged"
        and binding.reason
    ):
        from .coordination_declaration import retired_adoption_binding

        if (
            status != "merged"
            or normalized_branch != prepared_row["branch"]
            or normalized_path != prepared_row["worktree_path"]
            or parsed_tip not in {None, prepared_row["branch_tip_sha"]}
        ):
            raise ValueError("coordination_retired_adoption_identity_changed")
        binding = retired_adoption_binding(prepared_row, coordination_owner_proof)
        adopting_retired = True
    if execution_domain is not None:
        from .coordination_declaration import CoordinationHold

        if (
            binding.reason
            or binding.source is None
            or binding.resource is None
            or (
                not adopting_retired
                and binding.source.revision != (opened_tip or (prepared_row or {}).get("branch_tip_sha"))
            )
        ):
            raise CoordinationHold("coordination_declaration_source_unknown")
    # Keep actual process I/O outside SQLite's writer critical section.
    execution_guard = nullcontext()
    if execution_domain is not None:
        from .coordination_declaration import probe_execution_process, worker_fence

        observed_owner = prepared_row or dict(task_ref=resolved_task_ref, lane_id=normalized_lane_id)
        probe_execution_process(observed_owner)
        execution_guard = worker_fence(observed_owner)
    # Serialize the special same-terminal-status upsert case with its check.
    with execution_guard, _get_db_connection(begin_immediate=True) as conn:
        replay = _lane_replay(
            conn, tool="open_lane", task_ref=resolved_task_ref, lane_id=normalized_lane_id, event_id=event_id
        )
        if replay is not None:
            if execution_domain is not None and replay.get("ok") is True:
                from .coordination_declaration import verify_declaration_replay

                current = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
                verify_declaration_replay(
                    conn,
                    replay["data"]["lifecycle_resource"]["snapshot"],
                    dict(current) if current is not None else None,
                    domain=execution_domain,
                    proof=coordination_owner_proof,
                    values=replay_values,
                )
            return replay
        existing_before_upsert = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        if _expected_row is not None and not _matches_lane_observation(existing_before_upsert, _expected_row):
            return _lane_status_conflict("open_lane")
        if expected_status is not None and (
            existing_before_upsert is None or existing_before_upsert["status"] != expected_status
        ):
            return _lane_status_conflict("open_lane")
        if existing_before_upsert is not None:
            if _insert_only:
                return _lane_status_conflict("open_lane")
            if not _public_lane_transition_allowed(existing_before_upsert["status"], status):
                return _illegal_lane_transition("open_lane", existing_before_upsert, status)
        if refuse_landed and lane_reopen_forbidden(existing_before_upsert):
            # Re-checked under the writer lock: a landing stamped after the
            # caller's own pre-check still refuses, writing nothing [FLOW-14].
            return _lane_terminal_refusal("open_lane", existing_before_upsert)
        if status in {"closed", "merged"} and (
            existing_before_upsert is None or existing_before_upsert["status"] != status
        ):
            if existing_before_upsert is not None and (
                existing_before_upsert["status"] in TERMINAL_LANE_STATUSES
                or existing_before_upsert["landing_commit_sha"] is not None
            ):
                if normalized_reopen_reason is None:
                    return _lane_terminal_refusal("open_lane", existing_before_upsert)
            else:
                return _envelope(
                    ok=False,
                    tool="open_lane",
                    data={
                        "error": (
                            f"Invalid status for open_lane. Valid: "
                            f"{', '.join(sorted(OPENABLE_LANE_STATUSES))}. "
                            "Use close_lane for closed|merged (reclaims lane_messages)."
                        )
                    },
                    entity="lane",
                )
        if existing_before_upsert is not None and status == "merged":
            from .validation_lane import transition_error

            if prepared_row is None or not _matches_lane_observation(
                existing_before_upsert,
                {key: prepared_row[key] for key in _LANE_CLOSE_OBSERVATION if key in prepared_row},
            ):
                return _lane_status_conflict("open_lane")
            if (
                normalized_branch != prepared_row["branch"]
                or normalized_path != prepared_row["worktree_path"]
                or lane_kind not in (None, prepared_row["lane_kind"])
            ):
                return _lane_status_conflict("open_lane")
            if prepared_row["status"] == "merged":
                if (
                    parsed_landing not in (None, prepared_row["landing_commit_sha"])
                    or opened_tip not in (None, prepared_row["branch_tip_sha"])
                    or opened_tip_source not in (None, prepared_row["branch_tip_source"])
                ):
                    return _lane_status_conflict("open_lane")
            elif merge_probe is None:
                return _lane_status_conflict("open_lane")
            elif merge_probe.landing_commit is None:
                return _merge_proof_refusal("open_lane", prepared_row, merge_probe)
            else:
                if not lane_landing_proof.merge_registration_current(conn, resolved_task_ref, merge_probe):
                    return _lane_status_conflict("open_lane", reason="integration_ref_changed")
                parsed_landing = merge_probe.landing_commit
                opened_tip, opened_tip_source = merge_probe.tip, merge_probe.tip_source
            error = (
                None
                if adopting_retired
                else transition_error(conn, existing_before_upsert, status, source_current=validation_fresh)
            )
            if error:
                return _envelope(
                    ok=False,
                    tool="open_lane",
                    data={"error": error, "error_kind": "native_validation_required"},
                    entity="lane",
                )
        declaration = None
        if execution_domain is not None:
            from .coordination_declaration import prepare_declaration

            declaration = prepare_declaration(
                conn,
                current=existing_before_upsert,
                values=dict(
                    task_ref=resolved_task_ref,
                    lane_id=normalized_lane_id,
                    owner_agent=resolved_owner,
                    branch=normalized_branch,
                    worktree_path=normalized_path,
                    branch_tip_sha=opened_tip or (prepared_row or {}).get("branch_tip_sha"),
                    backend=backend,
                    model=model,
                    reasoning_effort=reasoning_effort,
                    speed=speed,
                    tier=tier,
                ),
                domain=execution_domain,
                proof=coordination_owner_proof,
                event_id=event_id,
            )
        try:
            cursor, lifecycle_resource = execute_lane_change(
                conn,
                f"""
                INSERT INTO worktree_lanes (
                    task_ref, lane_id, title, objective, worktree_path, branch,
                    owner_agent, model, backend, reasoning_effort, speed, tier,
                    test_cmd, lane_kind, status, notes,
                    landing_commit_sha, branch_tip_sha, branch_tip_source, branch_tip_observed_at,
                    created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, COALESCE(?, 'implement'), ?, ?,
                        ?, ?, ?, CASE WHEN ? IS NOT NULL THEN datetime('now') END, datetime('now'), datetime('now'))
                ON CONFLICT(task_ref, lane_id) DO UPDATE SET
                    title = COALESCE(excluded.title, worktree_lanes.title),
                    objective = COALESCE(excluded.objective, worktree_lanes.objective),
                    worktree_path = excluded.worktree_path,
                    branch = excluded.branch,
                    owner_agent = COALESCE(excluded.owner_agent, worktree_lanes.owner_agent),
                    {routing_assignments},
                    test_cmd = COALESCE(excluded.test_cmd, worktree_lanes.test_cmd),
                    lane_kind = COALESCE(?, worktree_lanes.lane_kind),
                    status = excluded.status,
                    landing_commit_sha = COALESCE(excluded.landing_commit_sha, worktree_lanes.landing_commit_sha),
                    branch_tip_sha = COALESCE(excluded.branch_tip_sha, worktree_lanes.branch_tip_sha),
                    branch_tip_source = COALESCE(excluded.branch_tip_source, worktree_lanes.branch_tip_source),
                    branch_tip_observed_at = CASE
                        WHEN excluded.branch_tip_sha IS NOT NULL
                            AND excluded.branch_tip_sha IS NOT worktree_lanes.branch_tip_sha
                        THEN excluded.branch_tip_observed_at ELSE worktree_lanes.branch_tip_observed_at END,
                    notes = CASE
                        WHEN ? IS NOT NULL
                            AND excluded.status IS NOT worktree_lanes.status
                            AND (
                                worktree_lanes.status IN ({_TERMINAL_LANE_STATUS_SQL})
                                OR worktree_lanes.landing_commit_sha IS NOT NULL
                            ) THEN
                            CASE
                                WHEN COALESCE(excluded.notes, worktree_lanes.notes) IS NULL
                                THEN 'Reopen reason: ' || ?
                                ELSE COALESCE(excluded.notes, worktree_lanes.notes) || char(10) || 'Reopen reason: ' || ?
                            END
                        ELSE COALESCE(excluded.notes, worktree_lanes.notes)
                    END,
                    updated_at = datetime('now')
                WHERE excluded.status = worktree_lanes.status
                    OR ? IS NOT NULL
                    OR (
                        worktree_lanes.status NOT IN ({_TERMINAL_LANE_STATUS_SQL})
                        AND worktree_lanes.landing_commit_sha IS NULL
                    )
                """,
                (
                    resolved_task_ref,
                    normalized_lane_id,
                    title,
                    objective,
                    normalized_path,
                    normalized_branch,
                    resolved_owner,
                    model,
                    backend,
                    reasoning_effort,
                    speed,
                    tier,
                    test_cmd,
                    lane_kind,
                    status,
                    notes,
                    parsed_landing,
                    opened_tip,
                    opened_tip_source,
                    opened_tip,
                    lane_kind,
                    normalized_reopen_reason,
                    normalized_reopen_reason,
                    normalized_reopen_reason,
                    normalized_reopen_reason,
                ),
                binding=binding,
                task_ref=resolved_task_ref,
                lane_id=normalized_lane_id,
                operation="open_lane",
                expected_row=prepared_row,
                event_id=event_id,
                execution_declaration=declaration,
            )
        except LaneResourceConflict as exc:
            return _lane_resource_conflict("open_lane", exc)
        except sqlite3.IntegrityError as exc:
            if "illegal_transition" in str(exc) and existing_before_upsert is not None:
                return _illegal_lane_transition("open_lane", existing_before_upsert, status)
            if "worktree_lane_reclaim_fenced" in str(exc):
                return _lane_reclaim_fenced("open_lane")
            if "released_no_work_row_is_terminal" not in str(exc):
                raise
            return _lane_status_conflict("open_lane")
        row = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        if cursor.rowcount == 0:
            if (
                row is not None
                and row["status"] == "closed"
                and (row["notes"] or "").lower().startswith("released_no_work:")
            ):
                return _lane_status_conflict("open_lane")
            return _lane_terminal_refusal("open_lane", row)
        if (
            merge_probe is not None
            and prepared_row["status"] == "gated"
            and lifecycle_resource.get("knowledge") != "observed"
        ):
            conn.rollback()
            return _envelope(
                ok=False,
                tool="open_lane",
                entity="lane",
                data={
                    "error": "native merge source/custody observation is unknown",
                    "error_kind": "native_validation_required",
                    "lifecycle_resource": lifecycle_resource,
                },
            )
        if declaration is not None and lifecycle_resource.get("knowledge") != "observed":
            conn.rollback()
            return _envelope(
                ok=False,
                tool="open_lane",
                entity="lane",
                data={
                    "error_kind": "coordination_declaration_held",
                    "error": "coordination_declaration_authority_unknown",
                },
            )
        lane_dict = _row_to_dict(row)
        if lifecycle_resource["knowledge"] == "unknown":
            warnings.append("lifecycle_resource_unknown: " + lifecycle_resource["reason"])
        # HOLDERCLASS-R1-F3 / CON-18: defer CURRENT_TASK render past commit.
        # Primary SQL write lands on with-block exit; render opens its own
        # connection and must not hold RESERVED across nested open + file I/O.
    md_written, side_effect_error_type = _write_current_task_md_for_task(object(), resolved_task_ref)
    if not md_written:
        # Primary SQL write already landed; keep diagnostics + typed cause
        # so callers can tell the row committed (FW2-WV04-F1 / OBS-04 /
        # DATA-01). current_task_md_written is False (attempted+failed),
        # not None (never attempted) — OBS-08 three-state.
        return _envelope(
            ok=False,
            tool="open_lane",
            data={
                "error": "Lane row written but CURRENT_TASK side-effect failed.",
                "error_type": side_effect_error_type or CURRENT_TASK_SIDE_EFFECT_ERROR_TYPE,
                "lane": lane_dict,
                "lifecycle_resource": lifecycle_resource,
                "task_ref": resolved_task_ref,
                "current_task_md_written": False,
            },
            entity="lane",
            warnings=warnings,
        )
    return _envelope(
        ok=True,
        tool="open_lane",
        data={
            "lane": lane_dict,
            "lifecycle_resource": lifecycle_resource,
            "task_ref": resolved_task_ref,
            "current_task_md_written": True,
        },
        entity="lane",
        warnings=warnings,
    )


def update_lane(
    *,
    lane_id: str,
    title: str | None = None,
    objective: str | None = None,
    worktree_path: str | None = None,
    branch: str | None = None,
    owner_agent: str | None = None,
    model: str | None = None,
    backend: str | None = None,
    reasoning_effort: str | None = None,
    speed: str | None = None,
    tier: str | None = None,
    test_cmd: str | None = None,
    status: str | None = None,
    expected_status: str | None = None,
    notes: str | None = None,
    task_ref: str | None = None,
    actor: WriteActor | None = None,
    landing_commit_sha: str | None = None,
    branch_tip_sha: str | None = None,
    branch_tip_source: str | None = None,
    expected_branch_tip_sha: object = _EXPECTED_TIP_UNSET,
    expected_branch_tip_source: object = _EXPECTED_SOURCE_UNSET,
    event_id: str | None = None,
    _validation_permit: object = None,
    _expected_row: Mapping[str, object] | None = None,
    _census_no_work: Mapping[str, object] | None = None,
    _routing_values: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Patch an existing worktree lane row.

    ``expected_branch_tip_sha`` omitted disables compare-and-set; explicit
    ``None`` requires the stored tip to be SQL NULL. ``expected_branch_tip_source``
    follows the same omitted-versus-NULL contract and is compared in the same
    update statement when supplied.

    ``_census_no_work`` permits a census status-and-notes reset of an idle
    remote lane when the observed generation still matches under the write lock.
    """
    parsed_landing, parsed_tip, parsed_source, identity_error = _parse_lane_identity(
        landing_commit_sha, branch_tip_sha, branch_tip_source
    )
    expected_tip_supplied = expected_branch_tip_sha is not _EXPECTED_TIP_UNSET
    expected_source_supplied = expected_branch_tip_source is not _EXPECTED_SOURCE_UNSET
    parsed_expected_tip: str | None = None
    if expected_tip_supplied and expected_branch_tip_sha is not None:
        parsed_expected_tip, expected_error = _parse_full_commit_sha(expected_branch_tip_sha, "expected_branch_tip_sha")
        identity_error = identity_error or expected_error
    parsed_expected_source: str | None = None
    if expected_source_supplied and expected_branch_tip_source is not None:
        expected_sources = (*WORKTREE_LANE_BRANCH_TIP_SOURCES, "registration")
        if isinstance(expected_branch_tip_source, str):
            parsed_expected_source = _normalize_optional_text(expected_branch_tip_source)
        if not isinstance(expected_branch_tip_source, str) or parsed_expected_source not in expected_sources:
            identity_error = identity_error or (
                "expected_branch_tip_source must be one of: " + ", ".join(expected_sources) + ", or null."
            )
    if identity_error is not None:
        return _envelope(
            ok=False,
            tool="update_lane",
            data={"error": identity_error, "error_kind": "invalid_lane_identity"},
            entity="lane",
        )
    normalized_lane_id = _normalize_optional_text(lane_id)
    if normalized_lane_id is None:
        return _envelope(ok=False, tool="update_lane", data={"error": "lane_id is required."}, entity="lane")
    if status is not None and status not in OPENABLE_LANE_STATUSES:
        return _envelope(
            ok=False,
            tool="update_lane",
            data={
                "error": (
                    f"Invalid status for update_lane. Valid: "
                    f"{', '.join(sorted(OPENABLE_LANE_STATUSES))}. "
                    "Use close_lane for closed|merged (reclaims lane_messages)."
                )
            },
            entity="lane",
        )
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        warnings: list[str] = []
        if actor is not None:
            ctx = _resolve_write_actor(conn, actor, task_ref=resolved_task_ref)
            warnings = collect_target_context_warnings(conn, ctx, task_ref=resolved_task_ref)
        existing = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        if existing is None:
            return _envelope(
                ok=False,
                tool="update_lane",
                data={"error": f"Lane '{normalized_lane_id}' not found for task '{resolved_task_ref}'."},
                entity="lane",
            )
        patch: dict[str, object | None] = {
            "title": title,
            "objective": objective,
            "worktree_path": _normalize_optional_text(worktree_path) if worktree_path is not None else None,
            "branch": _normalize_optional_text(branch) if branch is not None else None,
            "owner_agent": owner_agent if owner_agent is not None else (ctx.agent if actor is not None else None),
            "model": model,
            "backend": backend,
            "reasoning_effort": reasoning_effort,
            "speed": speed,
            "tier": tier,
            "test_cmd": test_cmd,
            "status": status,
            "notes": notes,
            "landing_commit_sha": parsed_landing,
            "branch_tip_sha": parsed_tip,
            "branch_tip_source": parsed_source,
        }
        if _routing_values is not None:
            patch.update({field: _routing_values[field] for field in _ROUTING_FIELDS})
        fields: list[str] = []
        params: list[object] = []

        def cas_conflict_kind(current: Any | None) -> str:
            if expected_status is not None and (current is None or current["status"] != expected_status):
                return "lane_status_conflict"
            if expected_tip_supplied and (current is None or current["branch_tip_sha"] != parsed_expected_tip):
                return "tip_changed"
            if expected_source_supplied and (current is None or current["branch_tip_source"] != parsed_expected_source):
                return "tip_source_changed"
            return "tip_changed" if expected_tip_supplied else "tip_source_changed"

        def cas_conflict(current: Any | None) -> dict[str, Any]:
            error_kind = cas_conflict_kind(current)
            if error_kind == "lane_status_conflict":
                return _lane_status_conflict("update_lane")
            if error_kind == "tip_source_changed":
                error = "Stored branch tip source changed before the update."
            else:
                error = "Stored branch tip changed before the update."
            return _envelope(
                ok=False,
                tool="update_lane",
                data={"error": error, "error_kind": error_kind},
                entity="lane",
            )

        if parsed_tip is not None:
            fields.append(
                "branch_tip_observed_at = CASE WHEN branch_tip_sha IS NOT ? "
                "THEN datetime('now') ELSE branch_tip_observed_at END"
            )
            params.append(parsed_tip)
        for column, value in patch.items():
            if value is not None or (_routing_values is not None and column in _ROUTING_FIELDS):
                fields.append(f"{column} = ?")
                params.append(value)
        if not fields:
            if expected_status is not None and existing["status"] != expected_status:
                return _lane_status_conflict("update_lane")
            if expected_tip_supplied or expected_source_supplied:
                conflict = cas_conflict(existing)
                if conflict["ok"] is False:
                    return conflict
            # No SQL patch and no CURRENT_TASK render attempt. OBS-08 three-state:
            # None = never attempted (distinct from False = attempted and failed).
            return _envelope(
                ok=True,
                tool="update_lane",
                data={
                    "lane": _row_to_dict(existing),
                    "task_ref": resolved_task_ref,
                    "current_task_md_written": None,
                },
                entity="lane",
                warnings=warnings,
            )
        fields.append("updated_at = datetime('now')")
        params.extend([resolved_task_ref, normalized_lane_id])
        where = "task_ref = ? AND lane_id = ?"
        if expected_status is not None:
            where += " AND status = ?"
            params.append(expected_status)
        if expected_tip_supplied:
            where += " AND branch_tip_sha IS ?"
            params.append(parsed_expected_tip)
        if expected_source_supplied:
            where += " AND branch_tip_source IS ?"
            params.append(parsed_expected_source)
        prepared_row = dict(existing)
    from .validation_lane import NativeReviewGate, fresh_qualified

    validation_result = (
        _validation_permit.validation if isinstance(_validation_permit, NativeReviewGate) else _validation_permit
    )
    validation_fresh = (
        fresh_qualified(validation_result, Path(prepared_row["worktree_path"]))
        if status in {"validated", "gated"}
        else False
    )
    binding = prepare_lane_binding(
        str(patch.get("worktree_path") or existing["worktree_path"]),
        str(patch.get("branch") or existing["branch"]),
    )
    with _get_db_connection(begin_immediate=True) as conn:
        replay = _lane_replay(
            conn, tool="update_lane", task_ref=resolved_task_ref, lane_id=normalized_lane_id, event_id=event_id
        )
        if replay is not None:
            return replay
        from .validation_lane import persist_milestone, transition_error

        current = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        if current is None:
            return _lane_status_conflict("update_lane")
        if _expected_row is not None and not _matches_lane_observation(current, _expected_row):
            return _lane_status_conflict("update_lane")
        source = current["status"]
        if status is not None and not (
            _public_lane_transition_allowed(source, status)
            or (
                _census_reset_allowed(source, status, _expected_row, _census_no_work)
                and _routing_values is None
                and all(value is None for key, value in patch.items() if key not in {"status", "notes"})
            )
        ):
            if (
                (expected_status is not None and current["status"] != expected_status)
                or (expected_tip_supplied and current["branch_tip_sha"] != parsed_expected_tip)
                or (expected_source_supplied and current["branch_tip_source"] != parsed_expected_source)
            ):
                return cas_conflict(current)
            if any(
                current[key] != prepared_row[key]
                for key in ("id", "identity_seq", "cycle_epoch", "worktree_path", "branch")
            ):
                return _lane_resource_conflict("update_lane", LaneResourceConflict("lane_resource_identity_changed"))
            return _illegal_lane_transition("update_lane", current, status)
        if source == "merged" and parsed_landing is not None and parsed_landing != current["landing_commit_sha"]:
            return _envelope(
                ok=False,
                tool="update_lane",
                data={
                    "error": "The proved landing commit of a merged lane is immutable.",
                    "error_kind": "landing_commit_immutable",
                },
                entity="lane",
            )
        error = transition_error(conn, current, status, _validation_permit, source_current=validation_fresh)
        if error:
            return _envelope(
                ok=False,
                tool="update_lane",
                data={"error": error, "error_kind": "native_validation_required"},
                entity="lane",
            )
        if status in {"validated", "gated"}:
            conn.execute("SAVEPOINT native_validation_milestone")
        try:
            cursor, lifecycle_resource = execute_lane_change(
                conn,
                f"UPDATE worktree_lanes SET {', '.join(fields)} WHERE {where}",
                tuple(params),
                binding=binding,
                task_ref=resolved_task_ref,
                lane_id=normalized_lane_id,
                operation="update_lane",
                expected_row=prepared_row,
                event_id=event_id,
            )
        except LaneResourceConflict as exc:
            return _lane_resource_conflict("update_lane", exc)
        except sqlite3.IntegrityError as exc:
            if "illegal_transition" in str(exc) and status is not None:
                return _illegal_lane_transition("update_lane", current, status)
            if "worktree_lane_reclaim_fenced" in str(exc):
                return _lane_reclaim_fenced("update_lane")
            if "released_no_work_row_is_terminal" not in str(exc):
                raise
            return _lane_status_conflict("update_lane")
        if status in {"validated", "gated"} and lifecycle_resource.get("knowledge") != "observed":
            conn.execute("ROLLBACK TO native_validation_milestone")
            conn.execute("RELEASE native_validation_milestone")
            return _envelope(
                ok=False,
                tool="update_lane",
                data={
                    "error": "native milestone source/custody observation is unknown",
                    "error_kind": "native_validation_required",
                    "lifecycle_resource": lifecycle_resource,
                },
                entity="lane",
            )
        if (expected_status is not None or expected_tip_supplied or expected_source_supplied) and cursor.rowcount == 0:
            return cas_conflict(_get_lane_row(conn, resolved_task_ref, normalized_lane_id))
        if status in {"validated", "gated"}:
            persist_milestone(conn, current, status, _validation_permit)
            conn.execute("RELEASE native_validation_milestone")
        row = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        lane_dict = _row_to_dict(row)
        if lifecycle_resource["knowledge"] == "unknown":
            warnings.append("lifecycle_resource_unknown: " + lifecycle_resource["reason"])
        # HOLDERCLASS-R1-F3 / CON-18: defer CURRENT_TASK render past commit.
    md_written, side_effect_error_type = _write_current_task_md_for_task(object(), resolved_task_ref)
    if not md_written:
        # Primary SQL write already landed; keep diagnostics + typed cause
        # so callers can tell the row committed (FW2-WV04-F1 / OBS-04 /
        # DATA-01). current_task_md_written is False (attempted+failed).
        return _envelope(
            ok=False,
            tool="update_lane",
            data={
                "error": "Lane row written but CURRENT_TASK side-effect failed.",
                "error_type": side_effect_error_type or CURRENT_TASK_SIDE_EFFECT_ERROR_TYPE,
                "lane": lane_dict,
                "lifecycle_resource": lifecycle_resource,
                "task_ref": resolved_task_ref,
                "current_task_md_written": False,
            },
            entity="lane",
            warnings=warnings,
        )
    return _envelope(
        ok=True,
        tool="update_lane",
        data={
            "lane": lane_dict,
            "lifecycle_resource": lifecycle_resource,
            "task_ref": resolved_task_ref,
            "current_task_md_written": True,
        },
        entity="lane",
        warnings=warnings,
    )


def record_lane_terminal_with_outbox(
    conn: sqlite3.Connection,
    event: LaneTerminalPayload,
    *,
    expected_status: str,
    close_fence: AbstractContextManager[object],
    repo_root: Path | None = None,
    expected_tip: str | None = None,
    expected_fence: str | None = None,
    commit_publisher: Callable[..., LaneTerminalReceipt] | None = None,
) -> LaneTerminalReceipt:
    """Commit a qualified opening's terminal transition and durable receipt.

    The caller supplies the close fence for this opening, including resource
    locks for pinned custody, and an idle connection to the enrolled handoff DB.
    The fence and per-ref locks stay held through verification and commit or rollback.
    The publisher owns the status CAS and immutable replay in this transaction.
    """
    if conn.in_transaction:
        raise ValueError("lane_terminal_transaction_already_open")
    assert_no_write_lock_held("lane terminal close fence")
    if commit_publisher is None:
        from workbay_orchestrator_mcp.orchestration.resource_events import commit_lane_terminal

        commit_publisher = commit_lane_terminal
    event = LaneTerminalPayload.model_validate(event.model_dump(mode="python"))

    with close_fence, ExitStack() as pin_locks:
        if isinstance(event.source, LaneTerminalPinnedSource):
            if repo_root is None:
                raise TerminalPinConflictError("terminal_pin_conflict: pin repository is required")
            pin_locks.enter_context(hold_terminal_pin(repo_root, event.opening.pin_ref, event.source.final_tip))
            verify_direct_terminal_pin(repo_root, event.opening.pin_ref, event.source.final_tip)

        conn.execute("BEGIN IMMEDIATE")
        try:
            receipt = commit_publisher(
                conn, event, expected_status=expected_status, expected_tip=expected_tip, expected_fence=expected_fence
            )
            conn.execute("COMMIT")
        except BaseException:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        return receipt


def close_lane(
    *,
    lane_id: str,
    status: str = "closed",
    notes: str | None = None,
    task_ref: str | None = None,
    actor: WriteActor | None = None,
    landing_commit_sha: str | None = None,
    branch_tip_sha: str | None = None,
    branch_tip_source: str | None = None,
    event_id: str | None = None,
    _expected_row: Mapping[str, object] | None = None,
    _integration_receipt: Mapping[str, object] | None = None,
    _project_unrequested_tip: bool = True,
) -> dict[str, Any]:
    """Transition a lane to a closeable terminal status.

    ``landing_commit_sha`` and ``branch_tip_sha`` are omit-preserve: a
    missing/blank value keeps a stored observation. A merged close can derive
    its landing and fill an unobserved tip from the merge proof. Internal
    receipt-driven callers can defer that tip projection. A present value
    must be a full 40-hex SHA. A short SHA returns an envelope error without
    mutating the row.

    Writing a new ``branch_tip_sha`` also stamps ``branch_tip_source``
    (``branch`` for a live ref, ``manifest`` for a caller-supplied value)
    and ``branch_tip_observed_at``. Omit-preserve leaves those columns
    untouched so a derived tip stays observationally distinct from
    never-observed.

    Close prose is recorded in the current notes envelope when one exists.
    Caller-authored changes to reserved fields refuse the close.
    """
    normalized_lane_id = _normalize_optional_text(lane_id)
    if normalized_lane_id is None:
        return _envelope(ok=False, tool="close_lane", data={"error": "lane_id is required."}, entity="lane")
    if status not in CLOSEABLE_LANE_STATUSES:
        return _envelope(
            ok=False,
            tool="close_lane",
            data={
                "error": f"handoff.close_lane: invalid public close status {status!r}",
                "error_kind": "status_reserved_for_reaper"
                if status in TERMINAL_LANE_STATUSES
                else "lane_status_invalid",
                "surface": "handoff.close_lane",
                "allowed": sorted(CLOSEABLE_LANE_STATUSES),
            },
            entity="lane",
        )
    parsed_landing, parsed_tip, parsed_source, identity_error = _parse_lane_identity(
        landing_commit_sha, branch_tip_sha, branch_tip_source
    )
    if identity_error is not None:
        return _envelope(ok=False, tool="close_lane", data={"error": identity_error}, entity="lane")
    if parsed_tip is not None and parsed_source is None:
        parsed_source = "manifest"
    merge_probe = None
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        warnings: list[str] = []
        if actor is not None:
            ctx = _resolve_write_actor(conn, actor, task_ref=resolved_task_ref)
            warnings = collect_target_context_warnings(conn, ctx, task_ref=resolved_task_ref)
        existing = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        if _expected_row is not None and not _matches_lane_observation(existing, _expected_row):
            return _lane_status_conflict("close_lane")
        if existing is None:
            return _envelope(
                ok=False,
                tool="close_lane",
                data={"error": f"Lane '{normalized_lane_id}' not found for task '{resolved_task_ref}'."},
                entity="lane",
            )
        if existing["status"] in TERMINAL_LANE_STATUSES:
            return _already_terminal_close(conn, existing, event_id, warnings, notes)
        from .validation_lane import policy_source_current

        validation_fresh = policy_source_current(conn, existing) if status == "merged" else False
        prepared_row = dict(existing)
        # Compare this exact snapshot under the write lock after the Git proof.
        observed_row = {key: prepared_row[key] for key in _LANE_CLOSE_OBSERVATION if key in prepared_row}
        if status == "merged":
            merge_probe = lane_landing_proof.prove_lane_merge(
                conn,
                prepared_row,
                tip=parsed_tip,
                tip_source=parsed_source,
                landing_commit=parsed_landing or prepared_row["landing_commit_sha"],
                integration_receipt=_integration_receipt,
            )
            unlanded = []
        else:
            landing_fence = lane_landing_proof.lane_roster_fingerprint(conn, resolved_task_ref, [normalized_lane_id])
            unlanded = lane_landing_proof.unlanded_lane_tips(
                conn,
                resolved_task_ref,
                [normalized_lane_id],
                extra_tips={normalized_lane_id: parsed_tip} if parsed_tip is not None else None,
            )
    binding = prepare_lane_binding(existing["worktree_path"], existing["branch"])
    with _get_db_connection(begin_immediate=True) as conn:
        current = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        if _expected_row is not None and not _matches_lane_observation(current, _expected_row):
            return _lane_status_conflict("close_lane")
        if current is not None and current["status"] in TERMINAL_LANE_STATUSES:
            if not _matches_lane_observation(
                current, {key: prepared_row[key] for key in ("id", "identity_seq") if key in prepared_row}
            ):
                return _lane_status_conflict("close_lane")
            return _already_terminal_close(conn, current, event_id, warnings, notes)
        if not _matches_lane_observation(current, observed_row):
            return _lane_status_conflict("close_lane")
        replay = _lane_replay(
            conn, tool="close_lane", task_ref=resolved_task_ref, lane_id=normalized_lane_id, event_id=event_id
        )
        if replay is not None:
            return _lane_status_conflict("close_lane") if replay["ok"] else replay
        if (current["status"], status) not in LANE_STATUS_EDGES:
            return _illegal_lane_transition("close_lane", current, status)
        from .validation_lane import transition_error

        error = transition_error(conn, current, status, source_current=validation_fresh)
        if error:
            return _envelope(
                ok=False,
                tool="close_lane",
                data={"error": error, "error_kind": "native_validation_required"},
                entity="lane",
            )
        if merge_probe is not None:
            if merge_probe.landing_commit is None:
                return _merge_proof_refusal("close_lane", current, merge_probe)
            if not lane_landing_proof.merge_registration_current(conn, resolved_task_ref, merge_probe):
                return _lane_status_conflict("close_lane", reason="integration_ref_changed")
            if (
                parsed_tip is not None
                or (parsed_landing is None and merge_probe.tip != current["branch_tip_sha"])
                or (_project_unrequested_tip and current["branch_tip_sha"] is None)
            ):
                parsed_tip = merge_probe.tip
                parsed_source = merge_probe.tip_source
            parsed_landing = merge_probe.landing_commit
        elif lane_landing_proof.lane_roster_fingerprint(conn, resolved_task_ref, [normalized_lane_id]) != landing_fence:
            return _lane_status_conflict("close_lane")
        if parsed_tip == current["branch_tip_sha"] and (
            current["branch_tip_source"] == "branch"
            or (merge_probe is not None and parsed_source == current["branch_tip_source"])
        ):
            # The supplied tip was checked against the locked row and proof.
            # Retain an existing observation of this exact tip.
            parsed_tip = None
            parsed_source = None
        if unlanded:
            tip_entry = unlanded[0]
            return _envelope(
                ok=False,
                tool="close_lane",
                data={
                    "error": (
                        f"Lane '{normalized_lane_id}' branch tip {tip_entry['tip'] or 'unknown'} is not on "
                        f"{tip_entry['integration_ref']} ({tip_entry['reason']}); land it, or record "
                        f"{tip_entry['discard_decision_expected'] or 'a lane_discarded_<task>_<lane>_<tip40> decision'}"
                    ),
                    "error_kind": "unlanded_branch_tip",
                    "lane_id": normalized_lane_id,
                    "branch": tip_entry["branch"],
                    "branch_tip_sha": tip_entry["tip"],
                    "integration_ref": tip_entry["integration_ref"],
                    "reason": tip_entry["reason"],
                    "discard_decision_expected": tip_entry["discard_decision_expected"],
                },
                entity="lane",
            )
        try:
            merged_notes = merge_lane_notes(current["notes"], notes)
        except ReservedLaneNotesError as exc:
            return _close_notes_refusal(exc)
        native_merge = status == "merged" and current["status"] == "gated"
        if native_merge:
            conn.execute("SAVEPOINT native_validation_merge")
        try:
            cursor, lifecycle_resource = execute_lane_change(
                conn,
                """
                UPDATE worktree_lanes
                SET status = ?,
                    notes = ?,
                    landing_commit_sha = COALESCE(?, landing_commit_sha),
                    branch_tip_sha = COALESCE(?, branch_tip_sha),
                    branch_tip_source = CASE WHEN ? IS NOT NULL THEN ? ELSE branch_tip_source END,
                    branch_tip_observed_at = CASE WHEN ? IS NOT NULL THEN datetime('now') ELSE branch_tip_observed_at END,
                    updated_at = datetime('now')
                WHERE task_ref = ? AND lane_id = ? AND status IS ?
                """,
                (
                    status,
                    merged_notes,
                    parsed_landing,
                    parsed_tip,
                    parsed_tip,
                    parsed_source,
                    parsed_tip,
                    resolved_task_ref,
                    normalized_lane_id,
                    current["status"],
                ),
                binding=binding,
                task_ref=resolved_task_ref,
                lane_id=normalized_lane_id,
                operation="close_lane",
                expected_row=prepared_row,
                event_id=event_id,
            )
        except LaneResourceConflict as exc:
            return _lane_resource_conflict("close_lane", exc)
        except sqlite3.IntegrityError as exc:
            if "illegal_transition" in str(exc):
                return _illegal_lane_transition("close_lane", current, status)
            if "worktree_lane_reclaim_fenced" in str(exc):
                return _lane_reclaim_fenced("close_lane")
            if "released_no_work_row_is_terminal" not in str(exc):
                raise
            return _lane_status_conflict("close_lane")
        if cursor.rowcount == 0:
            return _lane_status_conflict("close_lane")
        if native_merge:
            if lifecycle_resource.get("knowledge") != "observed":
                conn.execute("ROLLBACK TO native_validation_merge")
                conn.execute("RELEASE native_validation_merge")
                return _envelope(
                    ok=False,
                    tool="close_lane",
                    data={
                        "error": "native merge source/custody observation is unknown",
                        "error_kind": "native_validation_required",
                        "lifecycle_resource": lifecycle_resource,
                    },
                    entity="lane",
                )
            conn.execute("RELEASE native_validation_merge")
        # Steady-state reclaimer (internal S1): brief/inbox rows have
        # no other deletion path, so a terminal lane status reclaims its inbox to
        # bound accumulation. S1-A-003: prune only already-terminal messages
        # (acknowledged/closed); an 'open' message is unresolved history that
        # archive_task must still snapshot before deleting — close_lane must not
        # destroy it ahead of that snapshot.
        pruned = conn.execute(
            "DELETE FROM lane_messages WHERE task_ref = ? AND lane_id = ? AND status != 'open'",
            (resolved_task_ref, normalized_lane_id),
        )
        row = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        lane_dict = _row_to_dict(row)
        if lifecycle_resource["knowledge"] == "unknown":
            warnings.append("lifecycle_resource_unknown: " + lifecycle_resource["reason"])
        pruned_count = pruned.rowcount
        # HOLDERCLASS-R1-F3 / CON-18: defer CURRENT_TASK render past commit.
        # The DB transition (status + message reclaim) commits on with-block
        # exit; render must not extend the RESERVED window.
    md_written, side_effect_error_type = _write_current_task_md_for_task(object(), resolved_task_ref)
    if not md_written:
        # Direction for FW2-WV04-F3 / DATA-01 / CLM-04: the DB transition
        # (status + message reclaim) is the primary effect and is committed
        # by ``_get_db_connection`` on with-block exit. Returning ok=False
        # would misreport that committed mutation as a failure and is more
        # likely to provoke a naive retry. It does not, by itself, change
        # retry prune accounting — a second close still reports
        # pruned_lane_messages=0 after a successful first reclaim. Honest
        # envelope is success with an explicit typed side-effect warning so
        # a retry is less likely to be provoked.
        typed_cause = side_effect_error_type or CURRENT_TASK_SIDE_EFFECT_ERROR_TYPE
        side_effect_warnings = list(warnings)
        side_effect_warnings.append(typed_cause)
        return _envelope(
            ok=True,
            tool="close_lane",
            data={
                "lane": lane_dict,
                "lifecycle_resource": lifecycle_resource,
                "task_ref": resolved_task_ref,
                "pruned_lane_messages": pruned_count,
                # OBS-08 three-state: False = attempted and failed.
                "current_task_md_written": False,
                "error_type": typed_cause,
                **_echo_identity_shas(lane_dict),
            },
            entity="lane",
            warnings=side_effect_warnings,
        )
    return _envelope(
        ok=True,
        tool="close_lane",
        data={
            "lane": lane_dict,
            "lifecycle_resource": lifecycle_resource,
            "task_ref": resolved_task_ref,
            "pruned_lane_messages": pruned_count,
            "current_task_md_written": True,
            **_echo_identity_shas(lane_dict),
        },
        entity="lane",
        warnings=warnings,
    )


def get_lane(*, lane_id: str, task_ref: str | None = None) -> dict[str, Any]:
    """Return a single lane row."""
    normalized_lane_id = _normalize_optional_text(lane_id)
    if normalized_lane_id is None:
        return _envelope(ok=False, tool="get_lane", data={"error": "lane_id is required."}, entity="lane")
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        row = _get_lane_row(conn, resolved_task_ref, normalized_lane_id)
        if row is None:
            return _envelope(
                ok=False,
                tool="get_lane",
                data={"error": f"Lane '{normalized_lane_id}' not found for task '{resolved_task_ref}'."},
                entity="lane",
            )
        return _envelope(
            ok=True,
            tool="get_lane",
            data={"lane": _row_to_dict(row), "task_ref": resolved_task_ref},
            entity="lane",
        )


def latest_lane_landing(*, lane_id: str, task_ref: str) -> dict[str, Any]:
    """Return the newest recorded landing commit for a lane, if one exists.

    Landing rows are ``lane_landed_<task_ref>_<lane_id>`` decisions written by the
    orchestrator before every MERGED transition. Each re-land inserts a new row
    (SHA-scoped session), so ``session`` is deliberately not part of the match;
    ``created_at`` is ``datetime('now')`` at 1-second resolution, so ``id DESC``
    is the deterministic tie-break. An absent landing is ``ok=True`` with
    ``landing=None`` -- it is a normal predicate state, not a read error.

    Both ``lane_id`` and ``task_ref`` are required and keyword-only: the only
    intended caller always knows both values, and the two opaque strings must
    not be swapped by positional call order.
    """
    normalized_lane_id = _normalize_optional_text(lane_id)
    if normalized_lane_id is None:
        return _envelope(
            ok=False,
            tool="latest_lane_landing",
            data={"error": "lane_id is required."},
            entity="lane",
        )
    normalized_task_ref = _normalize_optional_text(task_ref)
    if normalized_task_ref is None:
        return _envelope(
            ok=False,
            tool="latest_lane_landing",
            data={"error": "task_ref is required."},
            entity="lane",
        )
    with _get_db_connection() as conn:
        decision_id = f"lane_landed_{normalized_task_ref}_{normalized_lane_id}"
        row = conn.execute(
            """
            SELECT id, task_ref, lane_id, session, decision, branch, commit_sha, agent,
                   decision_origin, created_at
            FROM decisions
            WHERE task_ref = ?
              AND decision = ?
              AND commit_sha IS NOT NULL
              AND TRIM(commit_sha) <> ''
            ORDER BY created_at DESC, id DESC
            LIMIT 1
            """,
            (normalized_task_ref, decision_id),
        ).fetchone()
        # Cheap defence: decision ids embed task_ref + lane_id and are ambiguous
        # under underscore-containing components; refuse a row whose column
        # task_ref disagrees with the query (writer inconsistency / SQL drift).
        if row is not None and str(row["task_ref"]) != normalized_task_ref:
            return _envelope(
                ok=False,
                tool="latest_lane_landing",
                data={
                    "error": "landing row task_ref does not match query task_ref.",
                    "task_ref": normalized_task_ref,
                    "lane_id": normalized_lane_id,
                    "decision": decision_id,
                    "row_task_ref": str(row["task_ref"]),
                },
                task_ref=normalized_task_ref,
                entity="lane",
            )
        return _envelope(
            ok=True,
            tool="latest_lane_landing",
            data={
                "task_ref": normalized_task_ref,
                "lane_id": normalized_lane_id,
                "decision": decision_id,
                "landing": _row_to_dict(row),
            },
            task_ref=normalized_task_ref,
            entity="lane",
        )


def _encode_reclaim_id_component(value: str) -> str:
    """Percent-encode one id component so the underscore join stays injective.

    ``urllib.parse.quote`` leaves RFC 3986 unreserved characters (including
    ``_``) alone even with ``safe=""``. Encode ``_`` explicitly so
    ``(a, b_c)`` and ``(a_b, c)`` cannot compose the same decision string.
    """
    return quote(value, safe="").replace("_", "%5F")


def reclaim_candidate_decision_id(*, task_ref: str, lane_id: str) -> str:
    """Build the decision id for a reclaim-candidate ledger row.

    Components are stripped, then percent-encoded, then joined on ``_``. The
    strip lives **here and nowhere else**: writer and reader share this one
    constructor so the two packages cannot disagree about whitespace at the
    edge (PLAN0181-S2IDFMT-01) [CON-05][REF-19]. Pushing normalisation back to
    callers would let an unstripped caller compose a different id and read
    ``candidate=None`` -- indistinguishable from "never scanned".

    The encoding is injective over the stripped components, which is the
    property the underscore join needs: ``('a', 'b_c')`` and ``('a_b', 'c')``
    compose distinct ids. It is deliberately *not* injective over surrounding
    whitespace -- ``'internal '`` and ``'internal'`` name the same task, so
    collapsing them onto one ledger row is correct, not a collision. Do not
    substitute a "safe" separator.
    """
    return (
        "lane_reclaim_candidate_"
        f"{_encode_reclaim_id_component(task_ref.strip())}_"
        f"{_encode_reclaim_id_component(lane_id.strip())}"
    )


def branch_reclaim_candidate_decision_id(*, task_ref: str, lane_id: str) -> str:
    """Build the decision id for a branch-reclaim-candidate ledger row.

    This is deliberately a peer of :func:`reclaim_candidate_decision_id`, not
    a transformation of its output.  Both constructors apply the same
    strip-and-encode discipline so embedded prefixes and separators remain
    data rather than structure [CON-05][DATA-03].
    """
    return (
        "lane_branch_reclaim_candidate_"
        f"{_encode_reclaim_id_component(task_ref.strip())}_"
        f"{_encode_reclaim_id_component(lane_id.strip())}"
    )


def is_reclaim_candidate_decision_id(decision: str) -> bool:
    """Recognize only canonical, nonempty reclaim ledger ids from either builder."""
    for builder in (reclaim_candidate_decision_id, branch_reclaim_candidate_decision_id):
        # Empty components expose the builder's prefix plus the join separator.
        prefix = builder(task_ref="", lane_id="")[:-1]
        if not decision.startswith(prefix):
            continue
        components = decision[len(prefix) :].split("_")
        if len(components) != 2 or not all(components):
            continue
        task_ref, lane_id = (unquote(component) for component in components)
        if builder(task_ref=task_ref, lane_id=lane_id) == decision:
            return True
    return False


def _latest_reclaim_candidate(
    *,
    lane_id: str,
    task_ref: str,
    decision_id_builder: Any,
    tool: str,
) -> dict[str, Any]:
    """Shared exact-id reader for worktree and branch reclaim ledgers."""
    normalized_lane_id = _normalize_optional_text(lane_id)
    if normalized_lane_id is None:
        return _envelope(
            ok=False,
            tool=tool,
            data={"error": "lane_id is required."},
            entity="lane",
        )
    normalized_task_ref = _normalize_optional_text(task_ref)
    if normalized_task_ref is None:
        return _envelope(
            ok=False,
            tool=tool,
            data={"error": "task_ref is required."},
            entity="lane",
        )
    with _get_db_connection() as conn:
        decision_id = decision_id_builder(task_ref=normalized_task_ref, lane_id=normalized_lane_id)
        row = conn.execute(
            """
            SELECT id, task_ref, lane_id, session, decision, branch, commit_sha, agent,
                   decision_origin, rationale, created_at
            FROM decisions
            WHERE task_ref = ?
              AND decision = ?
            ORDER BY created_at DESC, id DESC
            LIMIT 1
            """,
            (normalized_task_ref, decision_id),
        ).fetchone()
        # The decision id embeds lane_id, but decisions.lane_id comes from the
        # actor and can disagree. Refuse ambiguous ownership [CON-05].
        if row is not None:
            stored_lane = _normalize_optional_text(row["lane_id"])
            if stored_lane != normalized_lane_id:
                return _envelope(
                    ok=False,
                    tool=tool,
                    data={
                        "error": ("reclaim-candidate row lane_id does not match query lane_id."),
                        "task_ref": normalized_task_ref,
                        "lane_id": normalized_lane_id,
                        "decision": decision_id,
                        "row_lane_id": (None if row["lane_id"] is None else str(row["lane_id"])),
                    },
                    task_ref=normalized_task_ref,
                    entity="lane",
                )
        return _envelope(
            ok=True,
            tool=tool,
            data={
                "task_ref": normalized_task_ref,
                "lane_id": normalized_lane_id,
                "decision": decision_id,
                "candidate": _row_to_dict(row),
            },
            task_ref=normalized_task_ref,
            entity="lane",
        )


def latest_reclaim_candidate(*, lane_id: str, task_ref: str) -> dict[str, Any]:
    """Return the newest recorded reclaim-candidate decision for a lane, if any.

    Candidate rows use :func:`reclaim_candidate_decision_id` (percent-encoded
    components) written by the orchestrator scan. Re-evaluations reuse a stable
    per-lane session so they collapse onto one row via the
    ``(task_ref, decision, session)`` unique key (newest-wins rationale when the
    writer opts into refresh). ``created_at`` is frozen on that row (creation
    fact); when multiple historical rows still exist, ``id DESC`` is the
    deterministic tie-break after ``created_at DESC``. An absent candidate is
    ``ok=True`` with ``candidate=None`` -- a normal state for lanes that have
    never been scanned, not a read error.

    Both ``lane_id`` and ``task_ref`` are required and keyword-only.
    """
    return _latest_reclaim_candidate(
        lane_id=lane_id,
        task_ref=task_ref,
        decision_id_builder=reclaim_candidate_decision_id,
        tool="latest_reclaim_candidate",
    )


def latest_branch_reclaim_candidate(*, lane_id: str, task_ref: str) -> dict[str, Any]:
    """Return the newest branch-reclaim-candidate decision for a lane, if any.

    The envelope and absence contract exactly match
    :func:`latest_reclaim_candidate`; only the decision-id namespace differs.
    """
    return _latest_reclaim_candidate(
        lane_id=lane_id,
        task_ref=task_ref,
        decision_id_builder=branch_reclaim_candidate_decision_id,
        tool="latest_branch_reclaim_candidate",
    )


def list_lanes(
    *,
    task_ref: str | None = None,
    all_tasks: bool = False,
    status: str = "all",
    limit: int = 100,
    offset: int = 0,
    after_id: int | None = _UNSET,  # type: ignore[assignment]
    deadline: float | None = None,
) -> dict[str, Any]:
    """List lane rows for a task with optional status filter.

    Mode selection is separable from cursor value (PLAN0181-S2KEYSETSEED-01):

    - ``after_id`` omitted (default ``_UNSET``) -> legacy OFFSET paging by
      ``updated_at DESC, id DESC`` so existing callers keep working.
      OFFSET pages never emit ``next_after_id`` (PLAN0181-S2GATE-NEXTAFTERID-OFFSET-01):
      that cursor is only valid under keyset ``ORDER BY id DESC``, not under the
      OFFSET ordering. A keyset sweep must seed with ``after_id=None`` and must
      not start from an OFFSET page's cursor. [API-01][DATA-03]
    - ``after_id=None`` -> keyset first page: ``ORDER BY id DESC``, no id filter.
    - ``after_id`` int -> keyset continuation: ``WHERE id < ? ORDER BY id DESC``.
      Booleans are refused (``bool`` subclasses ``int``) so a wire/JSON true is
      not silently bound as ``id < 1`` (PLAN0181-S2GATE-AFTERID-BOOL-01). [DATA-03]

    Keyset pages fetch limit+1 so ``has_more`` / ``next_after_id`` are
    cursor-derived. Offset paging remains available for existing callers.
    A deadline uses an existing read-only database with bounded lock patience.
    """
    limit = max(1, limit)
    offset = max(0, offset)
    valid_statuses = {"all", *LANE_STATUSES}
    if status not in valid_statuses:
        return _envelope(
            ok=False,
            tool="list_lanes",
            data={"error": f"Invalid status. Valid: {', '.join(sorted(valid_statuses))}"},
            entity="lane",
        )
    connection = (
        _get_db_connection()
        if deadline is None
        else closing(
            connect_handoff_db(get_runtime_config().db_path, read_only=True, deadline=deadline, min_busy_timeout_ms=50)
        )
    )
    with connection as conn:
        if deadline is not None:
            # Keep the count and the page in one read snapshot.
            conn.execute("BEGIN")
        if all_tasks and task_ref is not None:
            return _envelope(
                ok=False,
                tool="list_lanes",
                data={"error": "task_ref and all_tasks=True are mutually exclusive."},
                entity="lane",
            )
        resolved_task_ref = None if all_tasks else _resolve_task_ref(conn, task_ref)
        params: list[object] = [] if all_tasks else [resolved_task_ref]
        where_sql = "1 = 1" if all_tasks else "task_ref = ?"
        if status != "all":
            where_sql += " AND status = ?"
            params.append(status)
        total = int(
            conn.execute(
                f"SELECT COUNT(*) AS count FROM worktree_lanes WHERE {where_sql}",
                tuple(params),
            ).fetchone()["count"]
        )
        if after_id is not _UNSET:
            # Keyset over immutable id: ORDER BY id DESC.
            # None seeds the first page (no id filter); a real int continues below it.
            # type(x) is int rejects bool (bool subclasses int) so True/False cannot
            # silently become WHERE id < 1 / id < 0 (PLAN0181-S2GATE-AFTERID-BOOL-01).
            # Fetch limit+1 so has_more is derived from the cursor, not OFFSET math.
            if after_id is None:
                fetched = [
                    _row_to_dict(row)
                    for row in conn.execute(
                        f"SELECT * FROM worktree_lanes WHERE {where_sql} ORDER BY id DESC LIMIT ?",
                        (*params, limit + 1),
                    ).fetchall()
                ]
            elif type(after_id) is int:
                keyset_params: list[object] = [*params, after_id]
                fetched = [
                    _row_to_dict(row)
                    for row in conn.execute(
                        f"SELECT * FROM worktree_lanes WHERE {where_sql} AND id < ? ORDER BY id DESC LIMIT ?",
                        (*keyset_params, limit + 1),
                    ).fetchall()
                ]
            else:
                return _envelope(
                    ok=False,
                    tool="list_lanes",
                    data={"error": (f"after_id must be an int or None; got {type(after_id).__name__}.")},
                    entity="lane",
                )
            has_more = len(fetched) > limit
            rows = fetched[:limit]
            # next_after_id is keyset-only: it is an id DESC cursor, not valid for
            # OFFSET order (PLAN0181-S2GATE-NEXTAFTERID-OFFSET-01). [API-01]
            next_after_id = rows[-1]["id"] if rows and has_more else None
        else:
            rows = [
                _row_to_dict(row)
                for row in conn.execute(
                    f"SELECT * FROM worktree_lanes WHERE {where_sql} "
                    f"ORDER BY updated_at DESC, id DESC LIMIT ? OFFSET ?",
                    (*params, limit, offset),
                ).fetchall()
            ]
            has_more = offset + len(rows) < total
            # OFFSET must not advertise a keyset cursor (PLAN0181-S2GATE-NEXTAFTERID-OFFSET-01).
            next_after_id = None
        return _envelope(
            ok=True,
            tool="list_lanes",
            data={
                "task_ref": resolved_task_ref,
                "status": status,
                "total_matching": total,
                "returned": len(rows),
                "has_more": has_more,
                "next_after_id": next_after_id,
                "lanes": rows,
            },
            entity="lane",
        )


def list_lanes_by_worktree_path(*, worktree_path: str) -> dict[str, Any]:
    """Return every lane row whose stored ``worktree_path`` equals *worktree_path*.

    Cross-task by design: no ``task_ref`` filter. The schema only enforces
    ``UNIQUE(task_ref, lane_id)`` — ``worktree_path`` is not unique — so two
    tasks may legally register the same checkout. Task-scoped ``list_lanes``
    is blind to that collision; reclaim's shared-path guard uses this reader
    for a genuinely global view (PLAN0181-S2GATE2-SHAREDPATH-SCOPE-01).

    Exact string match on the stored column (table scan; no index required).
    Callers that need path-equality across spellings resolve and compare
    themselves after reading.
    """
    normalized_path = _normalize_optional_text(worktree_path)
    if normalized_path is None:
        return _envelope(
            ok=False,
            tool="list_lanes_by_worktree_path",
            data={"error": "worktree_path is required."},
            entity="lane",
        )
    with _get_db_connection() as conn:
        rows = [
            _row_to_dict(row)
            for row in conn.execute(
                "SELECT * FROM worktree_lanes WHERE worktree_path = ? ORDER BY id DESC",
                (normalized_path,),
            ).fetchall()
        ]
        return _envelope(
            ok=True,
            tool="list_lanes_by_worktree_path",
            data={
                "worktree_path": normalized_path,
                "total_matching": len(rows),
                "returned": len(rows),
                "lanes": rows,
            },
            entity="lane",
        )


def _normalize_branch_lookup_name(branch: object) -> str | None:
    """Return a normalized local or remote-tracking branch name."""
    normalized = _normalize_optional_text(branch)
    if normalized is None:
        return None
    if normalized.startswith("refs/heads/"):
        short_name = normalized.removeprefix("refs/heads/")
    elif normalized.startswith("refs/remotes/"):
        short_name = normalized.removeprefix("refs/remotes/")
    elif normalized.startswith("refs/"):
        return None
    else:
        short_name = normalized

    if not short_name or short_name == "@" or short_name.startswith((".", "-")) or short_name.endswith("/"):
        return None
    if short_name.startswith("/") or short_name.endswith(".") or "//" in short_name or ".." in short_name:
        return None
    if "@{" in short_name:
        return None
    if any(ord(char) <= 0x20 or ord(char) == 0x7F or char in "~^:?*[\\" for char in short_name):
        return None
    components = short_name.split("/")
    if any(component.startswith(".") or component.lower().endswith(".lock") for component in components):
        return None
    return short_name


def _lanes_naming_branch(
    conn: sqlite3.Connection, short_name: str, task_ref: str | None = None
) -> list[dict[str, Any]]:
    where_sql = "branch IN (?, ?, ?)"
    params: list[object] = [short_name, f"refs/heads/{short_name}", f"refs/remotes/{short_name}"]
    if task_ref is not None:
        where_sql += " AND task_ref = ?"
        params.append(task_ref)
    candidate_rows = [
        _row_to_dict(row)
        for row in conn.execute(
            f"SELECT * FROM worktree_lanes WHERE {where_sql} ORDER BY id DESC",
            tuple(params),
        ).fetchall()
    ]
    return [row for row in candidate_rows if _normalize_branch_lookup_name(row.get("branch")) == short_name]


def list_lanes_by_branch(branch: str, *, task_ref: str | None = None) -> dict[str, Any]:
    """Return lane rows that name a branch, across tasks by default.

    Both short names (``feature/example``) and fully qualified local refs
    (``refs/heads/feature/example``) or remote-tracking refs
    (``refs/remotes/origin/feature/example``) are accepted. Stored rows may use
    any of those spellings. Passing ``task_ref`` narrows the otherwise cross-task
    result. The read is side-effect free and treats a healthy empty result as success.
    """
    short_name = _normalize_branch_lookup_name(branch)
    if short_name is None:
        return _envelope(
            ok=False,
            tool="list_lanes_by_branch",
            data={
                "error": "branch must be a valid branch name, refs/heads/<branch>, or refs/remotes/<remote>/<branch>."
            },
            entity="lane",
        )
    normalized_task_ref = _normalize_optional_text(task_ref) if task_ref is not None else None
    if task_ref is not None and normalized_task_ref is None:
        return _envelope(
            ok=False,
            tool="list_lanes_by_branch",
            data={"error": "task_ref must not be blank."},
            entity="lane",
        )

    with _get_db_connection() as conn:
        rows = _lanes_naming_branch(conn, short_name, normalized_task_ref)
        return _envelope(
            ok=True,
            tool="list_lanes_by_branch",
            data={
                "branch": short_name,
                "task_ref": normalized_task_ref,
                "total_matching": len(rows),
                "returned": len(rows),
                "lanes": rows,
            },
            entity="lane",
        )


_NOTES_PROSE_KEY = "prose"
_CORRECTION_IDENTITY_KEYS = ("row_id", "task_ref", "lane_id", "branch", "worktree_path", "identity_seq")


def _correction_identity(row: dict[str, Any]) -> dict[str, Any]:
    """Immutable id plus the identity_seq-fenced path/branch of a superseded row."""
    return {
        "row_id": row["id"],
        "task_ref": row["task_ref"],
        "lane_id": row["lane_id"],
        "branch": row["branch"],
        "worktree_path": row["worktree_path"],
        "identity_seq": row.get("identity_seq"),
    }


def _task_branch(conn: sqlite3.Connection, task_ref: str) -> tuple[sqlite3.Row | None, str | None]:
    row = conn.execute(
        "SELECT status, target_branch, revision FROM handoff_state WHERE task_ref = ?", (task_ref,)
    ).fetchone()
    return row, (_normalize_branch_lookup_name(row["target_branch"]) if row is not None else None)


def _validated_correction(
    conn: sqlite3.Connection, row: dict[str, Any], rows_by_id: dict[int, dict[str, Any]], short_name: str
) -> int | None:
    """Return the row id a correction on ``row`` validly supersedes, else ``None``.

    Re-checked on every read, so a stale (identity moved) or forged marker never
    selects a row: it must name its own row, the superseded row's exact current
    identity, and canonical task records in which the corrected task targets this
    branch and the superseded task does not.
    """
    marker = (notes_envelope(row.get("notes")) or {}).get(REGISTRY_CORRECTION_KEY)
    if not isinstance(marker, dict) or (marker.get("task_ref"), marker.get("lane_id")) != (
        row["task_ref"],
        row["lane_id"],
    ):
        return None
    supersedes = marker.get("supersedes")
    if not isinstance(supersedes, dict) or set(supersedes) != set(_CORRECTION_IDENTITY_KEYS):
        return None
    row_id = supersedes["row_id"]
    old = rows_by_id.get(row_id) if type(row_id) is int else None
    if (
        old is None
        or _correction_identity(old) != supersedes
        or old["task_ref"] == row["task_ref"]
        or old["worktree_path"] != row["worktree_path"]
    ):
        return None
    if _task_branch(conn, row["task_ref"])[1] != short_name or _task_branch(conn, old["task_ref"])[1] == short_name:
        return None
    return old["id"]


def resolve_lane_by_branch(branch: str) -> dict[str, Any]:
    """Return the one current registration of a branch, honoring validated corrections.

    History stays complete: :func:`list_lanes_by_branch` still returns every row
    in every status. Here a row is set aside only when another row naming the
    branch carries a correction that still validates (see
    :func:`_validated_correction`). Status, recency and unproven markers never
    select a row, so an uncorrected collision stays ``ambiguous``.
    """
    short_name = _normalize_branch_lookup_name(branch)
    if short_name is None:
        return _envelope(
            ok=False,
            tool="resolve_lane_by_branch",
            data={
                "error": "branch must be a valid branch name, refs/heads/<branch>, or refs/remotes/<remote>/<branch>."
            },
            entity="lane",
        )
    with _get_db_connection() as conn:
        rows = _lanes_naming_branch(conn, short_name)
        rows_by_id = {row["id"]: row for row in rows}
        superseded: dict[int, int] = {}
        for row in rows:
            old_id = _validated_correction(conn, row, rows_by_id, short_name)
            if old_id is not None:
                superseded[old_id] = row["id"]
    current = [row for row in rows if row["id"] not in superseded]
    return _envelope(
        ok=True,
        tool="resolve_lane_by_branch",
        data={
            "branch": short_name,
            "lane": current[0] if len(current) == 1 else None,
            "ambiguous": len(current) > 1,
            "current": current,
            "superseded": [{"row_id": old, "superseded_by": new} for old, new in sorted(superseded.items())],
        },
        entity="lane",
    )


def rebind_lane(
    *,
    from_task_ref: str,
    lane_id: str,
    to_task_ref: str,
    to_lane_id: str,
    expected_row_id: int,
    expected_identity_seq: int | None,
    expected_task_revision: int,
    reason: str,
    actor: str | None = None,
) -> dict[str, Any]:
    """Record an audited, history-preserving correction of a misregistered lane.

    The upsert key ``(task_ref, lane_id)`` cannot move a row to another task, so
    the canonical task's own registration of the same branch and worktree
    (``to_task_ref``/``to_lane_id``, written by the ordinary producer) records
    that it supersedes the misregistered row. One write transaction fences the
    superseded row's immutable id and ``identity_seq``, the corrected task's
    ``revision``, and both tasks' canonical branch ownership. The superseded
    row, its custody and cleanup records stay untouched. Replaying the identical
    correction is a no-op; any other existing correction conflicts.
    """
    tool = "rebind_lane"

    def refuse(kind: str, error: str, **extra: object) -> dict[str, Any]:
        return _envelope(ok=False, tool=tool, entity="lane", data={"error": error, "error_kind": kind, **extra})

    names = {
        "from_task_ref": _normalize_optional_text(from_task_ref),
        "lane_id": _normalize_optional_text(lane_id),
        "to_task_ref": _normalize_optional_text(to_task_ref),
        "to_lane_id": _normalize_optional_text(to_lane_id),
        "reason": _normalize_optional_text(reason),
    }
    missing = sorted(key for key, value in names.items() if value is None)
    if missing:
        return refuse("lane_rebind_invalid", f"{', '.join(missing)} required.")
    if (
        type(expected_row_id) is not int
        or type(expected_task_revision) is not int
        or not (expected_identity_seq is None or type(expected_identity_seq) is int)
    ):
        return refuse(
            "lane_rebind_invalid",
            "expected_row_id/expected_task_revision must be ints; expected_identity_seq an int or null.",
        )
    source_task, source_lane = names["from_task_ref"], names["lane_id"]
    target_task, target_lane = names["to_task_ref"], names["to_lane_id"]
    if source_task == target_task:
        return refuse("lane_rebind_invalid", "from_task_ref and to_task_ref must differ.")
    with _get_db_connection(begin_immediate=True) as conn:
        old_row = _get_lane_row(conn, source_task, source_lane)
        if old_row is None:
            return refuse("lane_rebind_source_missing", f"Lane '{source_lane}' not found for task '{source_task}'.")
        old = _row_to_dict(old_row)
        identity = _correction_identity(old)
        if old["id"] != expected_row_id or old.get("identity_seq") != expected_identity_seq:
            return refuse("lane_rebind_stale", "Superseded row identity changed.", observed=identity)
        new_row = _get_lane_row(conn, target_task, target_lane)
        if new_row is None:
            return refuse("lane_rebind_target_missing", f"Lane '{target_lane}' not found for task '{target_task}'.")
        new = _row_to_dict(new_row)
        short_name = _normalize_branch_lookup_name(old["branch"])
        if (
            short_name is None
            or _normalize_branch_lookup_name(new["branch"]) != short_name
            or new["worktree_path"] != old["worktree_path"]
        ):
            return refuse("lane_rebind_identity_mismatch", "Corrected row must name the same branch and worktree.")
        task, task_branch = _task_branch(conn, target_task)
        if task is None:
            return refuse("lane_rebind_task_missing", f"Task '{target_task}' has no canonical task record.")
        if task["revision"] != expected_task_revision:
            return refuse("lane_rebind_stale", "Corrected task revision changed.", observed_revision=task["revision"])
        if task["status"] == "done":
            return refuse("lane_rebind_task_done", f"Task '{target_task}' is done.")
        if task_branch != short_name:
            return refuse("lane_rebind_task_mismatch", f"Task '{target_task}' does not target branch '{short_name}'.")
        if _task_branch(conn, source_task)[1] == short_name:
            return refuse("lane_rebind_source_owns_branch", f"Task '{source_task}' targets branch '{short_name}'.")
        marker = {
            "task_ref": target_task,
            "lane_id": target_lane,
            "supersedes": identity,
            "task_revision": expected_task_revision,
            "reason": names["reason"],
            "actor": _normalize_optional_text(actor),
        }
        for row in _lanes_naming_branch(conn, short_name):
            existing = (notes_envelope(row.get("notes")) or {}).get(REGISTRY_CORRECTION_KEY)
            if not isinstance(existing, dict):
                continue
            if row["id"] == new["id"] and all(existing.get(key) == value for key, value in marker.items()):
                return _envelope(
                    ok=True,
                    tool=tool,
                    entity="lane",
                    task_ref=target_task,
                    data={"lane": new, "superseded": identity, "correction": existing, "replayed": True},
                )
            supersedes = existing.get("supersedes")
            if row["id"] == new["id"] or (isinstance(supersedes, dict) and supersedes.get("row_id") == old["id"]):
                return refuse("lane_rebind_conflict", "A different registry correction already exists.", lane=row)
        marker["corrected_at"] = conn.execute("SELECT datetime('now')").fetchone()[0]
        envelope = notes_envelope(new["notes"])
        if envelope is None:
            envelope = {} if new["notes"] is None else {_NOTES_PROSE_KEY: new["notes"]}
        envelope[REGISTRY_CORRECTION_KEY] = marker
        try:
            cursor = conn.execute(
                "UPDATE worktree_lanes SET notes = ?, updated_at = datetime('now') WHERE id = ? AND notes IS ?",
                (json.dumps(envelope, sort_keys=True), new["id"], new["notes"]),
            )
        except sqlite3.IntegrityError as exc:
            if "worktree_lane_reclaim_fenced" in str(exc):
                return _lane_reclaim_fenced(tool)
            raise
        if cursor.rowcount != 1:
            return refuse("lane_rebind_stale", "Corrected row changed during the correction.")
        lane = _row_to_dict(_get_lane_row(conn, target_task, target_lane))
    md_written, side_effect_error_type = _write_current_task_md_for_task(object(), target_task)
    data = {"lane": lane, "superseded": identity, "correction": marker, "current_task_md_written": md_written}
    if not md_written:
        data.update(
            error="Registry correction written but CURRENT_TASK side-effect failed.",
            error_type=side_effect_error_type or CURRENT_TASK_SIDE_EFFECT_ERROR_TYPE,
        )
    return _envelope(ok=md_written, tool=tool, entity="lane", task_ref=target_task, data=data)


def list_nonterminal_lanes_with_worktree_path() -> dict[str, Any]:
    """Return all non-terminal lane rows that carry a non-empty ``worktree_path``.

    Cross-task full-table scan for shared-path identity [SECD-03]. Exact-SQL
    ``WHERE worktree_path = ?`` cannot recover a stored symlink alias when the
    query only supplies a differently-resolved spelling; path identity must
    close on the reader side by returning every live path owner so callers
    can normalize both sides in Python (expanduser+resolve with a resolve-
    failure fallback).

    Row volume is small; a teardown-path full scan is acceptable. Does not
    filter by path spelling — callers perform identity comparison.
    """
    terminals = tuple(sorted(TERMINAL_LANE_STATUSES))
    placeholders = ", ".join("?" for _ in terminals)
    with _get_db_connection() as conn:
        rows = [
            _row_to_dict(row)
            for row in conn.execute(
                f"""
                SELECT * FROM worktree_lanes
                WHERE worktree_path IS NOT NULL
                  AND TRIM(worktree_path) != ''
                  AND status NOT IN ({placeholders})
                ORDER BY id DESC
                """,
                terminals,
            ).fetchall()
        ]
        return _envelope(
            ok=True,
            tool="list_nonterminal_lanes_with_worktree_path",
            data={
                "total_matching": len(rows),
                "returned": len(rows),
                "lanes": rows,
            },
            entity="lane",
        )
