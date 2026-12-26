"""Format evaluated review-cycle holders without reading or changing authority."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterable, Mapping
from copy import deepcopy
from hashlib import sha256
from typing import Any

from .review_artifact_provenance import (
    LIVE_WRITER_RECOVERY_ACTION,
    REVIEW_PROOF_PREFIX,
    REVIEW_PROOF_RECOVERY_ACTION,
    REVIEW_SCOPE_RECOVERY_ACTION,
)

_IDENTITY_FIELDS = ("dispatch_id", "lane_id", "task_ref", "source_branch", "subject_branch", "receipt")
_MAX_PAGE_SIZE = 50
_CURSOR = re.compile(r"v1\.([0-9a-f]{64})\.([1-9][0-9]{0,18})")
_ACTIONS = {
    "unknown": "Inspect the retained holder and its recorded evidence in a reconciliation preview.",
    "overlap": "Land, discard (lane_discarded_<task>_<lane>_<tip40>) or wait for the holder's unlanded commits on overlap_paths.",
    "missing_incoming_scope": "Provide the incoming task's authorized scope and rerun subject resolution.",
    "evidence_unavailable": "Check access to the recorded holder evidence and rerun subject resolution.",
}
_PROVENANCE_CODES = {
    "unproven_review_artifact_provenance": "overlap",
    "review_artifact_tampered": "overlap",
    "live_writer_review_overlap": "overlap",
    "review_scope_evidence_unavailable": "evidence_unavailable",
}
_CODE_ALIASES = {
    "holder_scope_overlap": "overlap",
    "incoming_scope_missing": "missing_incoming_scope",
    "incoming_scope_unknown": "missing_incoming_scope",
    "holder_evidence_unavailable": "evidence_unavailable",
    "holder_custody_unavailable": "evidence_unavailable",
    "review_cycle_holder_release_ledger_unavailable": "evidence_unavailable",
    # review_cycle_holds.holder_blocks reasons.
    "paths_overlap": "overlap",
    "holder_tip_unreadable": "evidence_unavailable",
    "integration_unreadable": "evidence_unavailable",
    **_PROVENANCE_CODES,
}
#: Hold-walk phases timed by ``review_cycle_hold_cache.HoldWalkPhaseTimer``.
PHASE_TIMING_PHASES = ("registry", "holders", "tombstone_index", "git_diff", "lineage")
PHASE_TIMING_COUNTERS = ("unlanded_tips", "short_circuited_tips", "cache_hits", "cache_misses")
#: The only keys accepted in ``format_holder_diagnostics(metrics=...)``.
PHASE_TIMING_FIELDS = (*(f"{name}_ms" for name in PHASE_TIMING_PHASES), "total_ms", *PHASE_TIMING_COUNTERS)
_MAX_PHASE_MS = 86_400_000.0  # one day: anything larger is not a hold-walk timing
_MAX_PHASE_COUNT = 1_000_000_000


def _blocker(row: Mapping[str, Any]) -> str:
    code = row.get("holder_code")
    signals = (code,) if code is not None else (row.get("reason"), row.get("missing_proof"))
    for signal in signals:
        if isinstance(signal, str):
            blocker = _CODE_ALIASES.get(signal, signal)
            if blocker in _ACTIONS:
                if signal in _PROVENANCE_CODES and blocker == "overlap" and row.get("blocks") == "unknown":
                    return "evidence_unavailable"
                return blocker
    return "unknown"


def _next_action(row: Mapping[str, Any], blocker: str) -> str:
    missing = row.get("missing_proof")
    provenance = (
        bool(row.get("unproven_review_overlap_paths"))
        or (isinstance(missing, str) and missing.startswith(REVIEW_PROOF_PREFIX))
        or any(isinstance(code, str) and code in _PROVENANCE_CODES for code in (row.get("holder_code"), row.get("reason")))
    )
    if not provenance:
        return _ACTIONS[blocker]

    action = row.get("next_action")
    if not isinstance(action, str) or not action:
        if row.get("blocks") == "unknown" or blocker == "evidence_unavailable":
            action = REVIEW_SCOPE_RECOVERY_ACTION
        elif "live_writer_review_overlap" in (row.get("holder_code"), row.get("reason")):
            action = LIVE_WRITER_RECOVERY_ACTION
        elif row.get("reason") == "paths_overlap":
            action = _ACTIONS[blocker]
        else:
            action = REVIEW_PROOF_RECOVERY_ACTION
    if isinstance(missing, str) and missing and missing not in action:
        action = f"{action} Missing proof is {missing}."
    return action


def _phase_timings(metrics: Mapping[str, Any]) -> dict[str, float | int]:
    """Validate hold-walk telemetry: known keys, finite non-negative bounded numbers."""
    if not isinstance(metrics, Mapping):
        raise ValueError("holder diagnostics metrics must be a mapping")
    unknown = set(metrics) - set(PHASE_TIMING_FIELDS)
    if unknown:
        raise ValueError(f"unknown holder diagnostics metrics: {sorted(map(str, unknown))}")
    timings: dict[str, float | int] = {}
    for key in PHASE_TIMING_FIELDS:
        if key not in metrics:
            continue
        value = metrics[key]
        if key.endswith("_ms"):
            if (type(value) not in (int, float) or not math.isfinite(value)
                    or not 0 <= value <= _MAX_PHASE_MS):
                raise ValueError(f"holder diagnostics metric {key} must be a finite duration in milliseconds")
            timings[key] = round(float(value), 3)
        else:
            if type(value) is not int or not 0 <= value <= _MAX_PHASE_COUNT:
                raise ValueError(f"holder diagnostics metric {key} must be a non-negative integer count")
            timings[key] = value
    return timings


def format_holder_diagnostics(
    rows: Iterable[Mapping[str, Any]],
    *,
    limit: int = 10,
    cursor: str | None = None,
    metrics: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return one page of retained holders and blocker counts across all rows.

    Pass JSON-compatible evaluated rows with the six holder identity fields.
    Each returned row keeps its raw fields and adds ``blocker`` and
    ``next_action``. A supplied ``holder_code`` takes precedence. Legacy
    ``reason`` and ``missing_proof`` are recognized by exact code only.
    The blocker values are ``unknown``, ``overlap``, ``missing_incoming_scope``,
    and ``evidence_unavailable``.

    ``limit`` must be positive and is capped at 50. Pass ``next_cursor`` back
    with the same evaluated rows (in any order) to read the next page. Invalid
    cursors and cursors for changed rows raise ``ValueError``.

    ``metrics`` (optional) is hold-walk telemetry, for example
    ``HoldWalkPhaseTimer.metrics()``. Only ``PHASE_TIMING_FIELDS`` are
    accepted: ``*_ms`` as finite durations up to one day, and the counters as
    non-negative integers. Anything else raises ``ValueError``. The validated
    subset is returned as ``phase_timings``. It is never part of the cursor
    fingerprint, so a cursor stays valid whether or not metrics are passed.
    Without ``metrics`` the result is unchanged.
    """
    if type(limit) is not int or limit < 1:
        raise ValueError("holder diagnostics limit must be a positive integer")
    timings = None if metrics is None else _phase_timings(metrics)
    limit = min(limit, _MAX_PAGE_SIZE)

    # Use the full identity to distinguish holders that share an individual ID.
    # Canonical row content breaks ties and binds the cursor to the evaluated input.
    ordered = []
    blocker_counts = dict.fromkeys(_ACTIONS, 0)
    for row in rows:
        identity = tuple(row.get(field) or "" for field in _IDENTITY_FIELDS)
        raw = json.dumps(dict(row), sort_keys=True, separators=(",", ":"))
        blocker = _blocker(row)
        ordered.append((identity, raw, blocker, row))
        blocker_counts[blocker] += 1
    ordered.sort(key=lambda entry: (entry[0], entry[1]))

    # Compact JSON escapes newlines within values, so each row occupies one line.
    snapshot = sha256()
    for _, raw, _, _ in ordered:
        snapshot.update(raw.encode("ascii") + b"\n")
    fingerprint = snapshot.hexdigest()
    total = len(ordered)
    offset = 0
    if cursor is not None:
        match = _CURSOR.fullmatch(cursor) if isinstance(cursor, str) else None
        if match is None or match[1] != fingerprint or int(match[2]) >= total:
            raise ValueError("invalid or stale holder diagnostics cursor")
        offset = int(match[2])

    end = min(offset + limit, total)
    holders = [
        dict(deepcopy(dict(row)), blocker=blocker, next_action=_next_action(row, blocker))
        for _, _, blocker, row in ordered[offset:end]
    ]
    result = {
        "holders": holders,
        "total_count": total,
        "returned_count": len(holders),
        "blocker_counts": blocker_counts,
        "next_cursor": f"v1.{fingerprint}.{end}" if end < total else None,
    }
    if timings is not None:
        result["phase_timings"] = timings
    return result
