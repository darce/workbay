"""Typed cross-session continuation packets (internal).

Storage decision (ARCH-08 boring-first)
--------------------------------------
Reuse the existing artifacts sidecar (`artifact_sources` + FTS chunks) via
``record_artifact`` / ``get_artifact`` rather than a new handoff table or a
``HANDOFF_SCHEMA_VERSION`` bump. Collision-free upsert is already keyed by
``(task_ref, lane_id, source_kind, source_label)``; we pin
``source_kind='continuation'`` and compose ``source_label`` from the optional
lane (fixed label when no lane). Packet sections + supersedes lineage live in
the JSON body (and mirrored ``metadata``) so load stays schema'd without new
columns. Lineage is stored as ``prior_packet_id`` inside the body because the
artifacts upsert keeps the same numeric ``source_id`` on update.

Prepared drafts (Consumer #64 C1+C5)
------------------------------------
``prepare`` derives a draft packet from the local handoff database only (no
network, no embeddings/ONNX, no orchestrator import). Its inputs are the rows
it reads plus two named non-row inputs: whether each live lane's worktree
directory exists (probed on the caller thread after the bounded read, never
inside it) and, only when ``WORKBAY_HEURISTICS_CANON_ROOT`` is set, that canon
release's manifest (hashed; its ``version`` bounded to 64 characters). The
draft is a pure function of those inputs, so the same state yields the same
``prepared_id`` (a content digest). Drafts live in the same sidecar under
``source_kind='continuation_prepared'`` keyed by ``prepared:<prepared_id>``
and are bounded to ``PREPARED_KEEP`` per ``(task_ref, lane_id)``. A draft is
never the system of record ([DATA-14]): ``save`` with ``prepared_id`` merges
it into the one head packet (caller sections and pointers win key by key) and
the head stays the only authority that ``load`` and ``load_session`` read.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sqlite3
import time
import uuid
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import artifact_index
from .read_budget import (
    DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES,
    TRANSPORT_TRUNCATION_RESERVE_BYTES,
    mcp_transport_envelope_bytes,
)
from .runtime import get_runtime_config
from .shared_primitives import _envelope, _normalize_optional_text, _resolve_task_ref
from .shared_schema import bounded_handoff_read

SOURCE_KIND = "continuation"
ARCHIVE_SOURCE_KIND = "continuation_archive"
ARCHIVE_KEEP = 20
PREPARED_SOURCE_KIND = "continuation_prepared"
PREPARED_KEEP = 10
PREPARED_ID_PREFIX = "prep-"
DEFAULT_SOURCE_LABEL = "packet"
CONTENT_TYPE = "application/json"
SECTION_KEYS: tuple[str, ...] = (
    "done_do_not_redo",
    "next_actions",
    "verified_anchors",
    "gotchas",
)
# Cap across all section text (UTF-8 bytes) so a single packet stays prompt-cheap.
MAX_SECTIONS_BYTES = 16 * 1024
_CONTINUATION_BUDGET_SECONDS = 0.75
# Share of the remaining save budget the post-commit chunk reclaim may use.
# Deadline-bound saves queue superseded legacy chunks instead of scanning for
# them; with no other writer they would accumulate ([RES-07]). Each save
# therefore attempts the atomic reclaim pass after its head commits: two
# EXISTS probes when nothing is queued, otherwise bounded by this cap and
# rolled back (reported as ``deferred``) when the pass does not fit.
_CHUNK_RECLAIM_BUDGET_SECONDS = 0.25

# Optional typed pointers ([DATA-14]): references to the single source of truth
# for each fact (compaction, docs, findings, remote handles, canon release)
# rather than copies of it. Omitted pointers leave the packet shape unchanged
# ([API-09]). The pointer schema is the contract ([API-12]); a malformed pointer
# refuses the whole save instead of storing a partial packet ([AGT-10]).
POINTER_STRING_KEYS: tuple[str, ...] = ("compaction_id",)
POINTER_LIST_KEYS: tuple[str, ...] = ("doc_refs", "finding_refs", "remote_handles")
POINTER_KEYS: tuple[str, ...] = (*POINTER_STRING_KEYS, *POINTER_LIST_KEYS, "canon_release")
MAX_POINTERS_BYTES = 4 * 1024

# load_session attaches the head packet under the bare-call response budget and
# moves it to omitted_sections when the final MCP transport envelope does not
# fit. That budget is enforced on ``mcp_transport_envelope_bytes`` (the packet
# is carried twice: JSON text and structuredContent), not on the stored body.
# Saves therefore measure the marginal transport cost of the exact compact
# shape load_session attaches, using the same serializer and constants
# ([ARCH-13]), and warn loudly before an omission ([AGT-10]). The truncation
# reserve stands in for the smallest session envelope the packet must share
# the budget with, so ``exceeds`` means omission on any session.
LOAD_SESSION_BUDGET_BYTES = DEFAULT_BARE_CALL_RESPONSE_BUDGET_BYTES
LOAD_SESSION_TRANSPORT_RESERVE_BYTES = TRANSPORT_TRUNCATION_RESERVE_BYTES
LOAD_SESSION_AVAILABLE_BYTES = LOAD_SESSION_BUDGET_BYTES - LOAD_SESSION_TRANSPORT_RESERVE_BYTES
LOAD_SESSION_SOFT_WARN_BYTES = LOAD_SESSION_AVAILABLE_BYTES // 2


class _PhaseTimer:
    """Measure non-overlapping wall-clock phases without changing packet data."""

    def __init__(self) -> None:
        self._last = time.perf_counter_ns()
        self._durations: dict[str, int] = {}

    def mark(self, name: str) -> None:
        now = time.perf_counter_ns()
        self._durations[name] = now - self._last
        self._last = now

    def snapshot(self) -> dict[str, object]:
        # The session transport budget is checked against serialized bytes.
        # Keep measurement digits from changing its size between equivalent
        # requests while retaining the actual numeric nanosecond values.
        padding = max(0, 20 * len(self._durations) - sum(len(str(v)) for v in self._durations.values()))
        return {**self._durations, "serialization_padding": " " * padding}


def continuation_source_label(lane_id: str | None) -> str:
    """Compose the artifacts source_label for a continuation packet key."""
    normalized = _normalize_optional_text(lane_id)
    if normalized is None:
        return DEFAULT_SOURCE_LABEL
    return f"lane:{normalized}"


def _new_packet_id() -> str:
    # Monotonic-ish: UTC timestamp prefix + short random suffix.
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    return f"cont-{stamp}-{uuid.uuid4().hex[:8]}"


def _normalize_sections(
    *,
    done_do_not_redo: str | None,
    next_actions: str | None,
    verified_anchors: str | None,
    gotchas: str | None,
) -> dict[str, str] | dict[str, object]:
    """Return non-empty section map or an error envelope payload."""
    raw = {
        "done_do_not_redo": done_do_not_redo,
        "next_actions": next_actions,
        "verified_anchors": verified_anchors,
        "gotchas": gotchas,
    }
    sections: dict[str, str] = {}
    total_bytes = 0
    for key in SECTION_KEYS:
        value = raw[key]
        if value is None:
            continue
        if not isinstance(value, str):
            return {
                "error": f"section {key!r} must be a string.",
                "code": "invalid_section_type",
            }
        text = value.strip()
        if not text:
            continue
        total_bytes += len(text.encode("utf-8"))
        sections[key] = text
    if not sections:
        return {
            "error": (f"At least one continuation section is required ({', '.join(SECTION_KEYS)})."),
            "code": "missing_sections",
        }
    if total_bytes > MAX_SECTIONS_BYTES:
        return {
            "error": (f"Continuation sections total {total_bytes} bytes; max allowed is {MAX_SECTIONS_BYTES} bytes."),
            "code": "sections_too_large",
            "total_bytes": total_bytes,
            "max_bytes": MAX_SECTIONS_BYTES,
        }
    return sections


def _invalid_pointers(message: str) -> dict[str, object]:
    return {"error": f"Invalid continuation pointers: {message}", "code": "invalid_pointers"}


def _non_blank_string(value: object) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _normalize_pointers(pointers: object) -> dict[str, Any] | None:
    """Return canonical pointers, ``None`` when omitted, or an error payload (``"error"`` key)."""
    if pointers is None:
        return None
    if not isinstance(pointers, dict):
        return _invalid_pointers(f"expected an object, got {type(pointers).__name__}.")
    unknown = sorted(str(key) for key in pointers if key not in POINTER_KEYS)
    if unknown:
        return _invalid_pointers(f"unknown keys {unknown}; allowed keys are {list(POINTER_KEYS)}.")
    normalized: dict[str, Any] = {}
    for key in POINTER_KEYS:
        value = pointers.get(key)
        if value is None:
            continue
        if key in POINTER_STRING_KEYS:
            text = _non_blank_string(value)
            if text is None:
                return _invalid_pointers(f"{key!r} must be a non-empty string.")
            normalized[key] = text
        elif key in POINTER_LIST_KEYS:
            if not isinstance(value, list):
                return _invalid_pointers(f"{key!r} must be a list of non-empty strings.")
            items = [_non_blank_string(item) for item in value]
            if any(item is None for item in items):
                return _invalid_pointers(f"{key!r} must be a list of non-empty strings.")
            normalized[key] = items
        else:  # canon_release: release tag string or a JSON object describing it
            if isinstance(value, str):
                text = _non_blank_string(value)
                if text is None:
                    return _invalid_pointers("'canon_release' must be a non-empty string or an object.")
                normalized[key] = text
            elif isinstance(value, dict):
                if not value or not all(isinstance(k, str) for k in value):
                    return _invalid_pointers("'canon_release' object must be non-empty with string keys.")
                try:
                    json.dumps(value, ensure_ascii=False, allow_nan=False)
                except (TypeError, ValueError):
                    return _invalid_pointers("'canon_release' object must be JSON-serializable.")
                normalized[key] = value
            else:
                return _invalid_pointers("'canon_release' must be a non-empty string or an object.")
    if not normalized:
        return None
    pointers_bytes = len(json.dumps(normalized, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    if pointers_bytes > MAX_POINTERS_BYTES:
        return {
            "error": (
                f"Continuation pointers total {pointers_bytes} bytes; max allowed is {MAX_POINTERS_BYTES} bytes."
            ),
            "code": "pointers_too_large",
            "total_bytes": pointers_bytes,
            "max_bytes": MAX_POINTERS_BYTES,
        }
    return normalized


def session_continuation_shape(packet: dict[str, Any]) -> dict[str, Any]:
    """Return the compact packet shape ``load_session`` attaches at ``data.continuation``."""
    sections = packet.get("sections")
    if not isinstance(sections, dict):
        sections = {}
    compact: dict[str, Any] = {
        "packet_id": str(packet["packet_id"]),
        "saved_at": packet.get("saved_at"),
        "lane_id": packet.get("lane_id"),
        "sections": {
            key: sections[key]
            for key in SECTION_KEYS
            if key in sections and isinstance(sections[key], str) and sections[key].strip()
        },
    }
    pointers = packet.get("pointers")
    if isinstance(pointers, dict) and pointers:
        compact["pointers"] = pointers
    return compact


def session_continuation_transport_bytes(packet: dict[str, Any], *, task_ref: str | None) -> int:
    """Marginal MCP transport bytes the packet adds to a ``load_session`` response.

    Measured with the serializer load_session's final budget check uses, as the
    difference between a load_session envelope with and without the compact
    packet (a sibling key keeps the separator in the measurement).
    """
    base_data: dict[str, Any] = {"read_budget": None}
    without = _envelope(ok=True, tool="load_session", data=base_data, task_ref=task_ref)
    with_packet = _envelope(
        ok=True,
        tool="load_session",
        data={**base_data, "continuation": session_continuation_shape(packet)},
        task_ref=task_ref,
    )
    return mcp_transport_envelope_bytes(with_packet) - mcp_transport_envelope_bytes(without)


def _budget_check(packet: dict[str, Any], *, task_ref: str | None) -> tuple[dict[str, object], list[str]]:
    """Predict whether a bare ``load_session`` can attach ``packet``."""
    packet_bytes = len(json.dumps(packet, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    transport_bytes = session_continuation_transport_bytes(packet, task_ref=task_ref)
    exceeds = transport_bytes > LOAD_SESSION_AVAILABLE_BYTES
    approaching = not exceeds and transport_bytes > LOAD_SESSION_SOFT_WARN_BYTES
    check: dict[str, object] = {
        "packet_bytes": packet_bytes,
        "transport_bytes": transport_bytes,
        "load_session_budget_bytes": LOAD_SESSION_BUDGET_BYTES,
        "transport_reserve_bytes": LOAD_SESSION_TRANSPORT_RESERVE_BYTES,
        "available_bytes": LOAD_SESSION_AVAILABLE_BYTES,
        "soft_warn_bytes": LOAD_SESSION_SOFT_WARN_BYTES,
        "remaining_bytes": LOAD_SESSION_AVAILABLE_BYTES - transport_bytes,
        "session_headroom_bytes": LOAD_SESSION_BUDGET_BYTES - transport_bytes,
        "approaching_load_session_budget": approaching,
        "exceeds_load_session_budget": exceeds,
    }
    warnings: list[str] = []
    if exceeds:
        warnings.append(
            f"continuation_packet_exceeds_load_session_budget: packet adds {transport_bytes} MCP transport bytes "
            f"({packet_bytes} stored bytes, carried as JSON text and structuredContent), over the "
            f"{LOAD_SESSION_AVAILABLE_BYTES} bytes a {LOAD_SESSION_BUDGET_BYTES}-byte bare load_session leaves "
            "after its envelope reserve; load_session will omit it (data.truncation.scoped_fetch recovers it). "
            "Trim sections or move detail behind pointers."
        )
    elif approaching:
        # The packet still fits the envelope reserve, but the rest of the
        # session competes for what is left of the whole budget, not of
        # ``available_bytes``: omission starts once that rest exceeds
        # ``session_headroom_bytes``. Say so, and say what to do ([AGT-10]).
        warnings.append(
            f"continuation_packet_near_load_session_budget: packet adds {transport_bytes} MCP transport bytes "
            f"({packet_bytes} stored bytes, carried as JSON text and structuredContent), over the "
            f"{LOAD_SESSION_SOFT_WARN_BYTES}-byte soft limit of the {LOAD_SESSION_AVAILABLE_BYTES} bytes available "
            f"to it. A bare load_session attaches it only while the rest of the session response fits in the other "
            f"{LOAD_SESSION_BUDGET_BYTES - transport_bytes} bytes of its {LOAD_SESSION_BUDGET_BYTES}-byte budget, "
            "so even a small session can omit it (data.truncation.scoped_fetch recovers it). "
            "Trim sections or move detail behind pointers to keep it attached."
        )
    return check, warnings


def _packet_from_source(source: dict[str, Any] | None) -> dict[str, Any] | None:
    if source is None:
        return None
    metadata = source.get("metadata")
    if isinstance(metadata, dict) and metadata.get("packet_id"):
        return dict(metadata)
    # Fallback: reassemble JSON body from FTS chunks (title = label.key).
    chunks = source.get("chunks") or []
    if not chunks:
        return None
    reassembled: dict[str, Any] = {}
    for chunk in chunks:
        title = str(chunk.get("title") or "")
        body = chunk.get("body")
        if not isinstance(body, str):
            continue
        key = title.rsplit(".", 1)[-1] if "." in title else title
        try:
            reassembled[key] = json.loads(body)
        except (ValueError, TypeError):
            reassembled[key] = body
    if reassembled.get("packet_id"):
        return reassembled
    if "sections" in reassembled:
        return reassembled
    return None


def _packet_from_row(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any] | None:
    # Current packets carry the full body in metadata. Only legacy rows need
    # to touch the FTS table, where source_id is not indexed.
    try:
        metadata = json.loads(row["metadata_json"] or "null")
    except ValueError:
        metadata = None
    if isinstance(metadata, dict) and metadata.get("packet_id"):
        return _packet_from_source({"metadata": metadata})
    return _packet_from_source(dict(artifact_index._source_with_chunks(conn, row)))


def _head_row(conn: sqlite3.Connection, task_ref: str, lane_id: str | None, source_label: str) -> sqlite3.Row | None:
    return conn.execute(
        """
        SELECT * FROM artifact_sources
        WHERE task_ref = ? AND lane_id IS ? AND source_kind = ? AND source_label = ?
        ORDER BY id DESC LIMIT 1
        """,
        (task_ref, lane_id, SOURCE_KIND, source_label),
    ).fetchone()


def _read_head(conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
    packet = _packet_from_row(conn, row)
    if packet is None or (packet.get("task_ref") and packet["task_ref"] != row["task_ref"]):
        raise ValueError("Stored continuation head is invalid")  # noqa: TRY003
    return packet


def _load_packet_by_id(
    conn: sqlite3.Connection, packet_id: str, task_ref: str | None
) -> tuple[dict[str, Any] | None, bool]:
    archives = conn.execute(
        """
        SELECT * FROM artifact_sources WHERE source_kind = ? AND source_label = ?
        ORDER BY task_ref IS ? DESC, updated_at DESC, id DESC LIMIT 1
        """,
        (ARCHIVE_SOURCE_KIND, f"archive:{packet_id}", task_ref),
    )
    for row in archives:
        packet = _packet_from_row(conn, row)
        if packet is None or packet.get("packet_id") != packet_id:
            raise ValueError("Stored continuation archive is invalid")  # noqa: TRY003
        packet["source_id"] = int(row["id"])
        return packet, True

    # Read modern heads in one query. Only rows without a usable metadata ID
    # remain candidates for legacy chunk reconstruction.
    heads = conn.execute(
        """
        SELECT * FROM artifact_sources
        WHERE source_kind = ? AND coalesce(
            CASE WHEN json_valid(metadata_json) THEN json_extract(metadata_json, '$.packet_id') END, ''
        ) IN ('', 0, ?)
        ORDER BY task_ref IS ? DESC, updated_at DESC, id DESC
        """,
        (SOURCE_KIND, packet_id, task_ref),
    )
    for row in heads:
        packet = _packet_from_row(conn, row)
        if packet and packet.get("packet_id") == packet_id:
            packet["source_id"] = int(row["id"])
            return packet, False
    return None, False


def _resolve_continuation_task(task_ref: str | None, deadline: float) -> str:
    # Explicit refs are authoritative in the shared resolver and need no DB.
    if task_ref:
        return task_ref
    return bounded_handoff_read(
        get_runtime_config().db_path,
        lambda conn: _resolve_task_ref(conn, task_ref),
        deadline=deadline,
    )


def _failure_details(exc: Exception) -> dict[str, str]:
    details = {"error": str(exc) or type(exc).__name__, "exception_type": type(exc).__name__}
    sqlite_name = getattr(exc, "sqlite_errorname", None)
    if isinstance(sqlite_name, str):
        details["sqlite_error"] = sqlite_name
    return details


def save_continuation(
    *,
    task_ref: str | None = None,
    lane_id: str | None = None,
    done_do_not_redo: str | None = None,
    next_actions: str | None = None,
    verified_anchors: str | None = None,
    gotchas: str | None = None,
    pointers: dict[str, Any] | None = None,
    prepared_id: str | None = None,
) -> dict:
    """Upsert the newest continuation packet for ``(task_ref, lane_id)``.

    With ``prepared_id`` the stored ``prepare`` draft for the same
    ``(task_ref, lane_id)`` is merged first: each section and pointer key the
    caller supplies wins, every other key comes from the draft
    (:func:`merge_prepared`). Successful saves carry an additive structured
    ``console_receipt`` (:func:`console_receipt`).
    """
    deadline = time.monotonic() + _CONTINUATION_BUDGET_SECONDS
    timer = _PhaseTimer()

    def finish(result: dict, phase: str) -> dict:
        timer.mark(phase)
        result["data"].setdefault("operation", "save")
        result["data"]["phase_timings_ns"] = timer.snapshot()
        return result

    def refused(payload: dict[str, Any], phase: str, *, envelope_task_ref: str | None) -> dict:
        return finish(
            _envelope(
                ok=False, tool="continuation", data={**payload, "outcome": "refused"}, task_ref=envelope_task_ref
            ),
            phase,
        )

    caller_sections: dict[str, str | None] = {
        "done_do_not_redo": done_do_not_redo,
        "next_actions": next_actions,
        "verified_anchors": verified_anchors,
        "gotchas": gotchas,
    }
    prepared_ref = _normalize_optional_text(prepared_id)
    sections: dict[str, Any] = {}
    if prepared_ref is None:
        sections = _normalize_sections(**caller_sections)
        if "error" in sections:
            return refused(sections, "validate", envelope_task_ref=task_ref)
    normalized_pointers = _normalize_pointers(pointers)
    if normalized_pointers is not None and "error" in normalized_pointers:
        return refused(normalized_pointers, "validate", envelope_task_ref=task_ref)
    timer.mark("validate")

    try:
        resolved_task_ref = _resolve_continuation_task(task_ref, deadline)
    except Exception as exc:  # noqa: BLE001 — surface as write-contract-shaped error
        return refused(
            {**_failure_details(exc), "code": "task_ref_unresolved"}, "resolve_task", envelope_task_ref=task_ref
        )
    timer.mark("resolve_task")

    normalized_lane = _normalize_optional_text(lane_id)
    source_label = continuation_source_label(normalized_lane)

    merge_report: dict[str, Any] | None = None
    if prepared_ref is not None:
        try:
            prepared_packet = _load_prepared(resolved_task_ref, normalized_lane, prepared_ref, deadline)
        except Exception as exc:  # noqa: BLE001 — a draft that cannot be read must not be half-merged
            return refused(
                {**_failure_details(exc), "code": "prepared_load_failed", "prepared_id": prepared_ref},
                "merge",
                envelope_task_ref=resolved_task_ref,
            )
        if prepared_packet is None:
            return refused(
                {
                    "error": (
                        f"No prepared continuation {prepared_ref!r} for task_ref={resolved_task_ref!r} "
                        f"lane_id={normalized_lane!r}; run continuation(operation='prepare') for the same "
                        f"task_ref/lane_id (only the newest {PREPARED_KEEP} drafts are kept)."
                    ),
                    "code": "prepared_not_found",
                    "prepared_id": prepared_ref,
                },
                "merge",
                envelope_task_ref=resolved_task_ref,
            )
        merged_sections, merged_pointers, merge_report = merge_prepared(
            prepared_packet, sections=caller_sections, pointers=normalized_pointers
        )
        sections = _normalize_sections(**merged_sections)
        if "error" in sections:
            return refused({**sections, "prepared_id": prepared_ref}, "merge", envelope_task_ref=resolved_task_ref)
        normalized_pointers = _normalize_pointers(merged_pointers)
        if normalized_pointers is not None and "error" in normalized_pointers:
            return refused(
                {**normalized_pointers, "prepared_id": prepared_ref}, "merge", envelope_task_ref=resolved_task_ref
            )
        timer.mark("merge")
    # The prior read, the archive and the head write share one BEGIN IMMEDIATE
    # transaction, so a concurrent saver (thread or process) waits for this commit and
    # then archives this packet rather than the stale prior (CON-05, DATA-18). Failures
    # are caught outside the ``with`` so the archive rolls back with a failed head.
    phase = "open"
    try:
        config = get_runtime_config()
        with artifact_index._immediate_write(config.artifact_db_path, deadline=deadline) as conn:
            phase = "read"
            head = _head_row(conn, resolved_task_ref, normalized_lane, source_label)
            quarantined_corrupt_head: dict[str, Any] | None = None
            try:
                prior_packet = _read_head(conn, head) if head is not None else None
            except ValueError as exc:
                # Train 4 P2 ([AGT-10] Degrade loudly): quarantine a corrupt head
                # under a distinct archive label instead of permanently wedging
                # future saves for (task_ref, lane_id).
                assert head is not None
                corrupt_id = int(head["id"])
                quarantine_label = f"corrupt-head:{corrupt_id}:{_new_packet_id()}"
                try:
                    raw_source = dict(artifact_index._source_with_chunks(conn, head))
                    raw_chunks = raw_source.get("chunks") or []
                except Exception:  # noqa: BLE001 — preserve whatever raw head metadata exists
                    raw_chunks = []
                quarantined_corrupt_head = {
                    "prior_source_id": corrupt_id,
                    "quarantine_label": quarantine_label,
                    "reason": str(exc),
                    "prior_metadata_json": head["metadata_json"],
                    "prior_chunks": raw_chunks,
                }
                phase = "quarantine"
                artifact_index._upsert_source_in(
                    conn,
                    task_ref=resolved_task_ref,
                    lane_id=normalized_lane,
                    app_root=None,
                    source_kind=ARCHIVE_SOURCE_KIND,
                    source_label=quarantine_label,
                    content_type=CONTENT_TYPE,
                    summary=f"quarantined corrupt continuation head {corrupt_id}",
                    content=json.dumps(quarantined_corrupt_head, ensure_ascii=False, separators=(",", ":")),
                    metadata=quarantined_corrupt_head,
                )
                prior_packet = None
            prior_source_id = int(head["id"]) if head is not None else None
            prior_packet_id = prior_packet.get("packet_id") if isinstance(prior_packet, dict) else None
            if prior_packet_id is not None and not isinstance(prior_packet_id, str):
                prior_packet_id = str(prior_packet_id)
            prior_sections = prior_packet.get("sections", {}) if prior_packet else {}
            dropped_sections = sorted(set(prior_sections) - set(sections)) if isinstance(prior_sections, dict) else []

            if prior_packet_id is not None:
                phase = "archive"
                artifact_index._upsert_source_in(
                    conn,
                    task_ref=resolved_task_ref,
                    lane_id=normalized_lane,
                    app_root=None,
                    source_kind=ARCHIVE_SOURCE_KIND,
                    source_label=f"archive:{prior_packet_id}",
                    content_type=CONTENT_TYPE,
                    summary=f"archived continuation packet {prior_packet_id}",
                    content=json.dumps(prior_packet, ensure_ascii=False, separators=(",", ":")),
                    metadata=prior_packet,
                )

            phase = "head"
            packet_id = _new_packet_id()
            saved_at = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            body: dict[str, Any] = {
                "packet_id": packet_id,
                "prior_packet_id": prior_packet_id,
                "task_ref": resolved_task_ref,
                "lane_id": normalized_lane,
                "saved_at": saved_at,
                "sections": sections,
            }
            if normalized_pointers is not None:
                body["pointers"] = normalized_pointers
            if prepared_ref is not None:
                body["prepared_id"] = prepared_ref
            content = json.dumps(body, ensure_ascii=False, separators=(",", ":"))
            head_result = artifact_index._upsert_source_in(
                conn,
                task_ref=resolved_task_ref,
                lane_id=normalized_lane,
                app_root=None,
                source_kind=SOURCE_KIND,
                source_label=source_label,
                content_type=CONTENT_TYPE,
                summary=f"continuation packet {packet_id}",
                content=content,
                metadata=body,
            )
    except Exception as exc:  # noqa: BLE001 — rolled back; never replace a packet whose archive failed
        code = "continuation_archive_failed" if phase == "archive" else "continuation_write_failed"
        return finish(
            _envelope(
                ok=False,
                tool="continuation",
                data={**_failure_details(exc), "code": code, "outcome": "refused", "failure_phase": phase},
                task_ref=resolved_task_ref,
            ),
            "durable_write",
        )
    timer.mark("durable_write")

    retention = "complete"
    try:
        artifact_index.prune_artifact_sources(
            task_ref=resolved_task_ref,
            lane_id=normalized_lane,
            source_kind=ARCHIVE_SOURCE_KIND,
            keep=ARCHIVE_KEEP,
            artifact_db_path=config.artifact_db_path,
            deadline=deadline,
        )
    except Exception:  # noqa: BLE001 — the head is committed; retention is best effort
        retention = "failed"
        logging.getLogger(__name__).warning(
            "Continuation archive prune failed for task_ref=%s lane_id=%s packet_id=%s",
            resolved_task_ref,
            normalized_lane,
            packet_id,
            exc_info=True,
        )
    timer.mark("archive_retention")

    chunk_reclaim = _reclaim_superseded_chunks(config.artifact_db_path, deadline)

    source_id = head_result["source_id"]
    budget_check, budget_warnings = _budget_check(body, task_ref=resolved_task_ref)
    receipt = console_receipt(
        packet_id=packet_id,
        task_ref=resolved_task_ref,
        lane_id=normalized_lane,
        sections=sections,
        pointers=normalized_pointers,
        superseded=prior_packet_id is not None,
        prepared_id=prepared_ref,
        budget_check=budget_check,
    )
    return finish(
        _envelope(
            ok=True,
            tool="continuation",
            data={
                "operation": "save",
                "outcome": "saved",
                "packet_id": packet_id,
                "prior_packet_id": prior_packet_id,
                "source_id": source_id,
                "prior_source_id": prior_source_id,
                "task_ref": resolved_task_ref,
                "lane_id": normalized_lane,
                "source_label": source_label,
                "saved_at": saved_at,
                "sections": sections,
                "superseded": prior_packet_id is not None,
                "dropped_sections": dropped_sections,
                "archive_retention": retention,
                "chunk_reclaim": chunk_reclaim,
                "budget_check": budget_check,
                "console_receipt": receipt,
                **({"pointers": normalized_pointers} if normalized_pointers is not None else {}),
                **({"prepared_id": prepared_ref, "merge": merge_report} if prepared_ref is not None else {}),
                **(
                    {"quarantined_corrupt_head": quarantined_corrupt_head}
                    if quarantined_corrupt_head is not None
                    else {}
                ),
            },
            task_ref=resolved_task_ref,
            mutation={"entity": "continuation_packet", "operation": "upsert"},
            warnings=budget_warnings,
        ),
        "chunk_reclaim",
    )


def _reclaim_superseded_chunks(artifact_db_path: Path, deadline: float) -> str:
    """Run the bounded maintenance reclaim after a committed save; return its status.

    ``idle``/``complete``/``deferred`` come from
    ``artifact_index.reclaim_artifact_chunks_bounded``; ``failed`` means a
    non-deadline error, logged with its traceback. The head is already
    committed, so no outcome here refuses the save.
    """
    try:
        outcome = artifact_index.reclaim_artifact_chunks_bounded(
            artifact_db_path=artifact_db_path,
            deadline=min(deadline, time.monotonic() + _CHUNK_RECLAIM_BUDGET_SECONDS),
        )
    except Exception:  # noqa: BLE001 — the head is committed; reclaim is maintenance
        logging.getLogger(__name__).warning(
            "Continuation chunk reclaim failed for artifact_db_path=%s", artifact_db_path, exc_info=True
        )
        return "failed"
    return outcome["status"]


def load_continuation(
    *,
    task_ref: str | None = None,
    lane_id: str | None = None,
    packet_id: str | None = None,
) -> dict:
    """Load newest packet for ``(task_ref, lane_id)`` or a specific packet by id.

    Absent packets return ``ok=True`` with ``packet: null`` and a typed
    ``not_found`` outcome. An explicitly supplied id is compared exactly.
    """
    deadline = time.monotonic() + _CONTINUATION_BUDGET_SECONDS
    timer = _PhaseTimer()

    lookup_path = "packet_id" if packet_id is not None else "head"

    def finish(result: dict, phase: str) -> dict:
        timer.mark(phase)
        data = result["data"]
        data["operation"] = "load"
        data["lookup_path"] = lookup_path
        data["phase_timings_ns"] = timer.snapshot()
        return result

    resolved_task_ref = task_ref or None
    if packet_id is None:
        try:
            resolved_task_ref = _resolve_continuation_task(task_ref, deadline)
        except Exception as exc:  # noqa: BLE001 — preserve the task-resolution refusal envelope
            return finish(
                _envelope(
                    ok=False,
                    tool="continuation",
                    data={**_failure_details(exc), "code": "task_ref_unresolved", "outcome": "refused"},
                    task_ref=task_ref,
                ),
                "resolve_task",
            )
    timer.mark("resolve_task")

    packet = None
    archived = False
    try:
        path = get_runtime_config().artifact_db_path
        try:
            path.stat()
        except FileNotFoundError:
            # No sidecar has been created yet. A resume read can stay read-only.
            pass
        else:
            with closing(artifact_index.get_artifact_db_connection(path, deadline=deadline, read_only=True)) as conn:
                # A packet can move from head to archive during a save. Read
                # both from the same SQLite snapshot.
                conn.execute("BEGIN")
                if packet_id is not None:
                    packet, archived = _load_packet_by_id(conn, packet_id, resolved_task_ref)
                else:
                    assert resolved_task_ref is not None
                    normalized_lane = _normalize_optional_text(lane_id)
                    row = _head_row(
                        conn, resolved_task_ref, normalized_lane, continuation_source_label(normalized_lane)
                    )
                    if row is not None:
                        packet = _read_head(conn, row)
                        packet["source_id"] = int(row["id"])
    except Exception as exc:  # noqa: BLE001 — storage failure is distinct from an absent packet
        return finish(
            _envelope(
                ok=False,
                tool="continuation",
                data={**_failure_details(exc), "code": "continuation_load_failed", "outcome": "unavailable"},
                task_ref=resolved_task_ref,
            ),
            "lookup",
        )

    return finish(
        _envelope(
            ok=True,
            tool="continuation",
            data={
                "outcome": "found" if packet is not None else "not_found",
                "packet": packet,
                "archived": archived,
            },
            task_ref=packet.get("task_ref", resolved_task_ref) if packet else resolved_task_ref,
        ),
        "lookup",
    )


def build_session_continuation(
    task_ref: str | None,
    *,
    last_injected_continuation_id: str | None = None,
) -> dict[str, Any] | None:
    """Compact continuation packet for ``load_session`` injection.

    Returns ``None`` when no packet exists (caller leaves the section absent).
    A storage failure returns an unavailable status instead of an empty result.
    When ``last_injected_continuation_id`` matches the newest packet, returns
    only ``{packet_id, deduped: true}`` instead of the full body.
    Compact full shape: ``packet_id``, ``saved_at``, ``lane_id``, ``sections``,
    plus ``pointers`` when the packet was saved with them.
    """
    if not task_ref:
        return None
    envelope = load_continuation(task_ref=task_ref)
    if not envelope.get("ok"):
        data = envelope.get("data") if isinstance(envelope.get("data"), dict) else {}
        return {"status": "unavailable", "code": data.get("code", "continuation_load_failed")}
    data = envelope.get("data") if isinstance(envelope.get("data"), dict) else {}
    packet = data.get("packet")
    if packet is None:
        return None
    if not isinstance(packet, dict) or not packet.get("packet_id"):
        return {"status": "unavailable", "code": "continuation_load_failed"}

    packet_id = str(packet["packet_id"])
    injected = (last_injected_continuation_id or "").strip()
    if injected and injected == packet_id:
        return {"packet_id": packet_id, "deduped": True}

    return session_continuation_shape(packet)


# ---------------------------------------------------------------------------
# Consumer #64 C1+C5: deterministic local-only prepare, prepared_id merge,
# console receipt.
# ---------------------------------------------------------------------------

# Rows read per source and characters kept per rendered line. Both bound the
# draft before the budget trim below, so prepare stays O(limit) on large tasks.
_PREPARED_ROW_LIMIT = 20
_PREPARED_DECISION_LIMIT = 10
_PREPARED_TEST_SCAN_LIMIT = 60
_PREPARED_LINE_MAX_CHARS = 280
# Stand-ins with the exact lengths ``save`` produces (``_new_packet_id`` and
# ``saved_at``) so the prepare-time trim measures the shape load_session attaches.
_BUDGET_PROBE_PACKET_ID = "cont-00000000T000000000000Z-00000000"
_BUDGET_PROBE_SAVED_AT = "0000-00-00T00:00:00.000000Z"
# Opt-in canon release pointer ([DATA-14]). Read only when the root is set; the
# manifest is hashed and its version bounded, so a bad release never refuses a draft.
CANON_ROOT_ENV = "WORKBAY_HEURISTICS_CANON_ROOT"
CANON_MANIFEST_RELATIVE_PATH = ("meta", "release-manifest.json")
CANON_MANIFEST_MAX_BYTES = 256 * 1024
CANON_VERSION_MAX_CHARS = 64
_PREPARED_HANDLE_LIMIT = 10
_PREPARED_STALE_LANE_LIMIT = 10
# CARD-21 selection: over budget, drop the lowest-value line first in this order.
# Gotchas go last because they carry the blockers a resumed agent must not miss.
_PREPARED_TRIM_ORDER: tuple[str, ...] = ("done_do_not_redo", "verified_anchors", "next_actions", "gotchas")
_PREPARE_SOURCE_KEYS: tuple[str, ...] = (
    "state",
    "next_actions",
    "decisions",
    "verified_tests",
    "blockers",
    "findings",
    "compactions",
    "lanes",
    "worker_handles",
    "embed_dirty",
    "stale_lanes",
)


def _prepared_source_label(prepared_id: str) -> str:
    return f"prepared:{prepared_id}"


def _clip_line(value: object) -> str:
    text = " ".join(str(value).split())
    if len(text) <= _PREPARED_LINE_MAX_CHARS:
        return text
    return text[: _PREPARED_LINE_MAX_CHARS - 1] + "…"


def _optional_rows(conn: sqlite3.Connection, sql: str, params: list[object]) -> list[sqlite3.Row]:
    """Run a prepare read; a table or column an older database lacks reads as empty."""
    try:
        return conn.execute(sql, params).fetchall()
    except sqlite3.OperationalError as exc:
        message = str(exc)
        if "no such table" in message or "no such column" in message:
            return []
        raise


def _empty_prepare_sources() -> dict[str, list[dict]]:
    return {key: [] for key in _PREPARE_SOURCE_KEYS}


def _worktree_present(path: object) -> bool:
    """Probe one lane worktree directory. Runs outside the bounded read (A1, [RES-02])."""
    text = _non_blank_string(path)
    if text is None:
        return False
    try:
        return Path(text).is_dir()
    except (OSError, ValueError):
        return False


def _stale_lane_rows(lanes: list[dict]) -> list[dict]:
    """Lane rows whose worktree directory is missing. Call on the caller thread only."""
    return [row for row in lanes if not _worktree_present(row.get("worktree_path"))]


def _canon_release_pointer() -> tuple[dict[str, str] | None, str | None]:
    """Return ``(canon_release, warning)``; reads nothing unless the canon root is set.

    The pinned release manifest is hashed (SHA-256 of its bytes) and its
    ``version`` must be a non-blank string of at most ``CANON_VERSION_MAX_CHARS``.
    A problem is reported as a warning and the pointer is omitted ([AGT-10]).
    """
    root = os.environ.get(CANON_ROOT_ENV, "").strip()
    if not root:
        return None, None
    manifest = Path(root, *CANON_MANIFEST_RELATIVE_PATH)
    try:
        with manifest.open("rb") as handle:
            data = handle.read(CANON_MANIFEST_MAX_BYTES + 1)
    except OSError as exc:
        return (
            None,
            f"continuation_prepare_canon_release_skipped: {type(exc).__name__} reading {CANON_ROOT_ENV} manifest.",
        )
    if len(data) > CANON_MANIFEST_MAX_BYTES:
        return None, f"continuation_prepare_canon_release_skipped: {CANON_ROOT_ENV} manifest exceeds the size bound."
    try:
        parsed = json.loads(data)
    except ValueError:
        return None, f"continuation_prepare_canon_release_skipped: {CANON_ROOT_ENV} manifest is not JSON."
    version = _non_blank_string(parsed.get("version")) if isinstance(parsed, dict) else None
    if version is None or len(version) > CANON_VERSION_MAX_CHARS:
        return None, (
            "continuation_prepare_canon_release_skipped: manifest version is missing or longer than "
            f"{CANON_VERSION_MAX_CHARS} characters."
        )
    return {"version": version, "manifest_sha256": hashlib.sha256(data).hexdigest()}, None


def _read_prepare_sources(conn: sqlite3.Connection, task_ref: str, lane_id: str | None) -> dict[str, list[dict]]:
    """Read the handoff rows a draft is derived from, as detached dicts in a fixed order.

    Every query orders on stable keys (priority/ids), never on wall-clock alone,
    so the same rows always yield the same draft. A task-level prepare (no lane)
    reads every lane's rows for the task; a lane-scoped prepare reads only that
    lane's rows plus task-wide (``lane_id IS NULL``) rows.
    """
    lane_clause = "" if lane_id is None else " AND (lane_id IS ? OR lane_id IS NULL)"
    lane_params: list[object] = [] if lane_id is None else [lane_id]

    def rows(sql: str, params: list[object]) -> list[dict]:
        return [dict(row) for row in _optional_rows(conn, sql, params)]

    state = rows(
        "SELECT focus, task_plan_path, target_branch, updated_commit_sha FROM handoff_state WHERE task_ref = ?",
        [task_ref],
    )
    actions = rows(
        "SELECT id, action FROM next_actions WHERE task_ref = ? AND status = 'pending'"
        f"{lane_clause} ORDER BY priority ASC, id ASC LIMIT ?",
        [task_ref, *lane_params, _PREPARED_ROW_LIMIT],
    )
    decisions = rows(
        "SELECT id, decision FROM decisions WHERE task_ref = ? AND coalesce(decision_origin, 'agent') = 'agent'"
        f"{lane_clause} ORDER BY id DESC LIMIT ?",
        [task_ref, *lane_params, _PREPARED_DECISION_LIMIT],
    )
    decisions.reverse()  # newest N, rendered oldest-first
    tests = rows(
        "SELECT id, command, passed, exit_code, commit_sha FROM verified_tests WHERE task_ref = ?"
        f"{lane_clause} ORDER BY id DESC LIMIT ?",
        [task_ref, *lane_params, _PREPARED_TEST_SCAN_LIMIT],
    )
    blockers = rows(
        f"SELECT id, description FROM blockers WHERE task_ref = ? AND status = 'open'{lane_clause} ORDER BY id ASC LIMIT ?",
        [task_ref, *lane_params, _PREPARED_ROW_LIMIT],
    )
    findings = rows(
        "SELECT finding_id, severity, file_path, description FROM review_findings"
        f" WHERE task_ref = ? AND status = 'open'{lane_clause}"
        " ORDER BY CASE severity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END, id ASC LIMIT ?",
        [task_ref, *lane_params, _PREPARED_ROW_LIMIT],
    )
    compactions = rows(
        "SELECT compaction_id FROM session_compactions WHERE task_ref = ? ORDER BY created_at DESC, rowid DESC LIMIT 1",
        [task_ref],
    )
    # Live lanes only: planned and closed lanes have no worktree that must exist on disk.
    lanes = rows(
        "SELECT id, lane_id, status, worktree_path FROM worktree_lanes WHERE task_ref = ?"
        f" AND status IN ('active', 'blocked', 'review', 'validated', 'gated'){lane_clause}"
        " ORDER BY id ASC LIMIT ?",
        [task_ref, *lane_params, _PREPARED_ROW_LIMIT],
    )
    # Submitted-but-unacknowledged remote deliveries are the handles a resume must cite.
    worker_handles = rows(
        "SELECT delivery_id FROM worker_reports WHERE task_ref = ? AND status = 'submitted'"
        f" AND delivery_id IS NOT NULL{lane_clause} ORDER BY id DESC LIMIT ?",
        [task_ref, *lane_params, _PREPARED_HANDLE_LIMIT],
    )
    embed_dirty = rows(
        "SELECT COUNT(*) AS pending FROM embed_dirty WHERE lexical_epoch < marker_epoch OR semantic_epoch < marker_epoch",
        [],
    )
    return {
        "state": state,
        "next_actions": actions,
        "decisions": decisions,
        "verified_tests": tests,
        "blockers": blockers,
        "findings": findings,
        "compactions": compactions,
        "lanes": lanes,
        "worker_handles": worker_handles,
        "embed_dirty": embed_dirty,
    }


def _draft_from_sources(sources: dict[str, list[dict]]) -> tuple[dict[str, list[str]], dict[str, Any], dict[str, int]]:
    """Render section lines, pointers and per-source counts from detached rows (pure)."""
    state = sources["state"][0] if sources["state"] else {}
    lines: dict[str, list[str]] = {key: [] for key in SECTION_KEYS}

    focus = _non_blank_string(state.get("focus"))
    if focus is not None:
        lines["next_actions"].append(_clip_line(f"Focus: {focus}"))
    for row in sources["next_actions"]:
        lines["next_actions"].append(_clip_line(f"- [next_action #{row['id']}] {row['action']}"))

    for row in sources["decisions"]:
        lines["done_do_not_redo"].append(_clip_line(f"- [decision #{row['id']}] {row['decision']}"))

    plan_path = _non_blank_string(state.get("task_plan_path"))
    branch = _non_blank_string(state.get("target_branch"))
    if plan_path is not None:
        lines["verified_anchors"].append(_clip_line(f"- plan: {plan_path}"))
    if branch is not None:
        lines["verified_anchors"].append(_clip_line(f"- branch: {branch}"))
    commit = _non_blank_string(state.get("updated_commit_sha"))
    # The newest run of each command decides: passing -> anchor, failing -> gotcha.
    seen_commands: set[str] = set()
    failing: list[dict] = []
    passing = 0
    for row in sources["verified_tests"]:
        command = str(row["command"])
        if command in seen_commands:
            continue
        seen_commands.add(command)
        sha = _non_blank_string(row.get("commit_sha"))
        at = f" @ {sha[:12]}" if sha else ""
        if row["passed"]:
            if passing < _PREPARED_DECISION_LIMIT:
                lines["verified_anchors"].append(_clip_line(f"- passed: `{command}` (exit {row['exit_code']}){at}"))
                passing += 1
        else:
            failing.append(row)

    for row in sources["blockers"]:
        lines["gotchas"].append(_clip_line(f"- open blocker #{row['id']}: {row['description']}"))
    for row in sources["findings"]:
        lines["gotchas"].append(
            _clip_line(
                f"- open finding {row['finding_id']} [{row['severity']}] {row['file_path']}: {row['description']}"
            )
        )
    for row in failing[:_PREPARED_DECISION_LIMIT]:
        lines["gotchas"].append(_clip_line(f"- last run failed: `{row['command']}` (exit {row['exit_code']})"))
    stale_lanes = list(sources.get("stale_lanes", []))
    for row in stale_lanes[:_PREPARED_STALE_LANE_LIMIT]:
        lines["gotchas"].append(
            _clip_line(f"- stale lane {row['lane_id']} [{row['status']}]: worktree missing at {row['worktree_path']}")
        )

    pointers: dict[str, Any] = {}
    if sources["compactions"]:
        compaction_id = _non_blank_string(sources["compactions"][0].get("compaction_id"))
        if compaction_id is not None:
            pointers["compaction_id"] = compaction_id
    if plan_path is not None:
        pointers["doc_refs"] = [plan_path]
    finding_refs = [ref for ref in (_non_blank_string(row["finding_id"]) for row in sources["findings"]) if ref]
    if finding_refs:
        pointers["finding_refs"] = finding_refs
    handles: list[str] = []
    for row in sources.get("worker_handles", []):
        handle = _non_blank_string(row.get("delivery_id"))
        if handle is not None and handle not in handles:
            handles.append(handle)
    if handles:
        pointers["remote_handles"] = handles

    # The commit anchor accompanies content only, so a task with no rows stays an empty draft.
    if commit is not None and any(lines.values()):
        lines["verified_anchors"].insert(0, _clip_line(f"- commit: {commit[:12]}"))
    counts = {
        "next_actions": len(sources["next_actions"]),
        "decisions": len(sources["decisions"]),
        "verified_tests": len(seen_commands),
        "blockers": len(sources["blockers"]),
        "findings": len(sources["findings"]),
        "compactions": len(sources["compactions"]),
        "stale_lanes": len(stale_lanes),
        "remote_handles": len(handles),
    }
    return lines, pointers, counts


def _render_sections(lines: dict[str, list[str]]) -> dict[str, str]:
    return {key: "\n".join(lines[key]) for key in SECTION_KEYS if lines[key]}


def _fit_prepared_draft(
    lines: dict[str, list[str]], pointers: dict[str, Any], *, task_ref: str, lane_id: str | None
) -> tuple[dict[str, str], dict[str, int]]:
    """Select lines out, lowest value first, until the draft attaches to a bare load_session.

    CARD-21 selection, not truncation: each step drops one line from the first
    non-empty section in ``_PREPARED_TRIM_ORDER`` (oldest decision first, then
    the tail of the others). Gotchas are dropped last. The target is the
    save-time soft limit, so equal inputs trim equally, and the caller sees
    ``trimmed_lines`` instead of a silent omission at load time ([AGT-10]).
    """
    working = {key: list(lines[key]) for key in SECTION_KEYS}
    trimmed = {key: 0 for key in SECTION_KEYS}
    while True:
        sections = _render_sections(working)
        if not sections:
            return sections, {key: n for key, n in trimmed.items() if n}
        probe: dict[str, Any] = {
            "packet_id": _BUDGET_PROBE_PACKET_ID,
            "saved_at": _BUDGET_PROBE_SAVED_AT,
            "lane_id": lane_id,
            "sections": sections,
        }
        if pointers:
            probe["pointers"] = pointers
        section_bytes = sum(len(text.encode("utf-8")) for text in sections.values())
        if (
            section_bytes <= MAX_SECTIONS_BYTES
            and session_continuation_transport_bytes(probe, task_ref=task_ref) <= LOAD_SESSION_SOFT_WARN_BYTES
        ):
            return sections, {key: n for key, n in trimmed.items() if n}
        victim = next((key for key in _PREPARED_TRIM_ORDER if working[key]), None)
        if victim is None:
            return sections, {key: n for key, n in trimmed.items() if n}
        if victim == "done_do_not_redo":
            working[victim].pop(0)  # decisions are rendered oldest-first: keep the newest
        else:
            working[victim].pop()
        trimmed[victim] += 1


def prepared_id_for(draft: dict[str, Any]) -> str:
    """Content digest of a draft body (without its id): identical handoff rows give an identical id.

    The whole stored body is hashed, so one ``prepared_id`` always names one
    exact draft and re-preparing unchanged state rewrites nothing.
    """
    canonical = json.dumps(
        {key: value for key, value in draft.items() if key != "prepared_id"},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return PREPARED_ID_PREFIX + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


def merge_prepared(
    prepared: dict[str, Any],
    *,
    sections: dict[str, str | None],
    pointers: dict[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any]]:
    """Deterministically merge a prepared draft with caller-supplied save fields.

    Key by key, an explicit caller value wins: a section the caller passes as a
    non-blank value (or as a non-string, so validation refuses it) replaces the
    draft's; a pointer key the caller passes replaces the draft's. Every other
    key is taken from the draft unchanged. Returns ``(sections, pointers,
    merge_report)``; the report names the origin of every resulting key.
    """
    raw_sections = prepared.get("sections")
    raw_pointers = prepared.get("pointers")
    draft_sections: dict[str, Any] = raw_sections if isinstance(raw_sections, dict) else {}
    draft_pointers: dict[str, Any] = raw_pointers if isinstance(raw_pointers, dict) else {}
    merged_sections: dict[str, Any] = {}
    section_origin: dict[str, str] = {}
    for key in SECTION_KEYS:
        value = sections.get(key)
        if value is not None and (not isinstance(value, str) or value.strip()):
            merged_sections[key] = value
            section_origin[key] = "caller"
        elif isinstance(draft_sections.get(key), str) and draft_sections[key].strip():
            merged_sections[key] = draft_sections[key]
            section_origin[key] = "prepared"
        else:
            merged_sections[key] = None
    caller_pointers = pointers or {}
    merged_pointers: dict[str, Any] = {}
    pointer_origin: dict[str, str] = {}
    for key in POINTER_KEYS:
        if key in caller_pointers:
            merged_pointers[key] = caller_pointers[key]
            pointer_origin[key] = "caller"
        elif draft_pointers.get(key) is not None:
            merged_pointers[key] = draft_pointers[key]
            pointer_origin[key] = "prepared"
    report = {
        "prepared_id": prepared.get("prepared_id"),
        "sections": section_origin,
        "pointers": pointer_origin,
    }
    return merged_sections, (merged_pointers or None), report


def console_receipt(
    *,
    packet_id: str,
    task_ref: str,
    lane_id: str | None,
    sections: dict[str, str],
    pointers: dict[str, Any] | None,
    superseded: bool,
    prepared_id: str | None,
    budget_check: dict[str, object],
) -> dict[str, Any]:
    """Structured receipt for a committed save (Consumer #64 C5; additive).

    ``continuation_id``, ``compaction_id``, ``active_remote_handles``,
    ``budget_bytes_used`` and ``prepared_id`` are the contract keys;
    ``summary`` is a one-line human rendering that carries no generated ids.
    """
    effective_pointers = pointers or {}
    if budget_check.get("exceeds_load_session_budget"):
        attach = "omitted"
    elif budget_check.get("approaching_load_session_budget"):
        attach = "at_risk"
    else:
        attach = "attached"
    budget_bytes_used = budget_check.get("transport_bytes")
    summary = (
        f"continuation saved task={task_ref} lane={lane_id or '-'} "
        f"sections={','.join(key for key in SECTION_KEYS if key in sections)} "
        f"superseded={'yes' if superseded else 'no'} prepared={'yes' if prepared_id else 'no'} "
        f"load_session={attach} ({budget_bytes_used}/{budget_check.get('available_bytes')} B)"
    )
    return {
        "continuation_id": packet_id,
        "compaction_id": effective_pointers.get("compaction_id"),
        "active_remote_handles": list(effective_pointers.get("remote_handles") or ()),
        "budget_bytes_used": budget_bytes_used,
        "prepared_id": prepared_id,
        "summary": summary,
    }


def _load_prepared(task_ref: str, lane_id: str | None, prepared_id: str, deadline: float) -> dict[str, Any] | None:
    """Read one stored draft for exactly ``(task_ref, lane_id)``; ``None`` when absent."""
    path = get_runtime_config().artifact_db_path
    try:
        path.stat()
    except FileNotFoundError:
        return None
    with closing(artifact_index.get_artifact_db_connection(path, deadline=deadline, read_only=True)) as conn:
        row = conn.execute(
            """
            SELECT metadata_json FROM artifact_sources
            WHERE task_ref = ? AND lane_id IS ? AND source_kind = ? AND source_label = ?
            """,
            (task_ref, lane_id, PREPARED_SOURCE_KIND, _prepared_source_label(prepared_id)),
        ).fetchone()
    if row is None:
        return None
    packet = json.loads(row["metadata_json"] or "null")
    if (
        not isinstance(packet, dict)
        or packet.get("prepared_id") != prepared_id
        or not isinstance(packet.get("sections"), dict)
    ):
        raise ValueError("Stored prepared continuation is invalid")  # noqa: TRY003
    return packet


def prepare_continuation(*, task_ref: str | None = None, lane_id: str | None = None) -> dict:
    """Derive, store and return a deterministic draft packet from local handoff rows.

    Local-only: reads the handoff database read-only and writes one bounded
    ``continuation_prepared`` artifact; no network, embeddings or orchestrator.
    Named non-row inputs: lane worktree directories (probed after the bounded
    read) and, when ``WORKBAY_HEURISTICS_CANON_ROOT`` is set, the canon release
    manifest. ``embed_dirty_pending`` is reported on the receipt only, so index
    churn never changes ``prepared_id``. The draft is never loaded by
    ``load``/``load_session``; pass its ``prepared_id`` to ``save`` to merge it
    into the head packet.
    """
    deadline = time.monotonic() + _CONTINUATION_BUDGET_SECONDS
    timer = _PhaseTimer()

    def finish(result: dict, phase: str) -> dict:
        timer.mark(phase)
        result["data"]["operation"] = "prepare"
        result["data"]["phase_timings_ns"] = timer.snapshot()
        return result

    try:
        resolved_task_ref = _resolve_continuation_task(task_ref, deadline)
    except Exception as exc:  # noqa: BLE001 — preserve the task-resolution refusal envelope
        return finish(
            _envelope(
                ok=False,
                tool="continuation",
                data={**_failure_details(exc), "code": "task_ref_unresolved", "outcome": "refused"},
                task_ref=task_ref,
            ),
            "resolve_task",
        )
    timer.mark("resolve_task")
    normalized_lane = _normalize_optional_text(lane_id)

    try:
        db_path = get_runtime_config().db_path
        if Path(db_path).exists():
            sources = bounded_handoff_read(
                db_path,
                lambda conn: _read_prepare_sources(conn, resolved_task_ref, normalized_lane),
                deadline=deadline,
            )
        else:
            sources = _empty_prepare_sources()
        # A1: worktree probes run here, after the bounded read has returned, so a
        # hung mount can never hold the shared resolver worker ([RES-02]).
        sources["stale_lanes"] = _stale_lane_rows(sources["lanes"])
    except Exception as exc:  # noqa: BLE001 — an unreadable source is not an empty task
        return finish(
            _envelope(
                ok=False,
                tool="continuation",
                data={**_failure_details(exc), "code": "continuation_prepare_failed", "outcome": "unavailable"},
                task_ref=resolved_task_ref,
            ),
            "read_sources",
        )
    timer.mark("read_sources")

    lines, raw_pointers, counts = _draft_from_sources(sources)
    embed_dirty_pending = sum(int(row.get("pending") or 0) for row in sources["embed_dirty"])
    prepare_warnings: list[str] = []
    # canon_release joins the raw pointers before validation, so the schema and the
    # 4 KiB cap apply to it exactly as to caller pointers ([DATA-14]).
    canon_release, canon_warning = _canon_release_pointer()
    if canon_warning is not None:
        prepare_warnings.append(canon_warning)
    if canon_release is not None:
        raw_pointers = {**raw_pointers, "canon_release": canon_release}
    normalized_pointers = _normalize_pointers(raw_pointers or None)
    if normalized_pointers is not None and "error" in normalized_pointers:
        # Derived from stored rows (e.g. too many long finding ids): keep the
        # sections, drop the pointers and say so ([AGT-10]).
        prepare_warnings.append(f"continuation_prepare_pointers_dropped: {normalized_pointers['error']}")
        normalized_pointers = None
    pointers: dict[str, Any] = normalized_pointers or {}
    sections, trimmed = _fit_prepared_draft(lines, pointers, task_ref=resolved_task_ref, lane_id=normalized_lane)
    timer.mark("render")

    base: dict[str, Any] = {
        "task_ref": resolved_task_ref,
        "lane_id": normalized_lane,
        "sources": counts,
        "trimmed_lines": trimmed,
    }
    if not sections:
        return finish(
            _envelope(
                ok=True,
                tool="continuation",
                data={**base, "outcome": "empty", "prepared_id": None, "sections": {}, "stored": False},
                task_ref=resolved_task_ref,
                warnings=[
                    *prepare_warnings,
                    "continuation_prepare_empty: no local handoff rows to derive a draft from.",
                ],
            ),
            "render",
        )

    draft: dict[str, Any] = {**base, "sections": sections}
    if pointers:
        draft["pointers"] = pointers
    prepared_id = prepared_id_for(draft)
    body: dict[str, Any] = {"prepared_id": prepared_id, **draft}
    source_label = _prepared_source_label(prepared_id)
    try:
        config = get_runtime_config()
        with artifact_index._immediate_write(config.artifact_db_path, deadline=deadline) as conn:
            upsert = artifact_index._upsert_source_in(
                conn,
                task_ref=resolved_task_ref,
                lane_id=normalized_lane,
                app_root=None,
                source_kind=PREPARED_SOURCE_KIND,
                source_label=source_label,
                content_type=CONTENT_TYPE,
                summary=f"prepared continuation draft {prepared_id}",
                content=json.dumps(body, ensure_ascii=False, separators=(",", ":")),
                metadata=body,
            )
            # Re-preparing an unchanged draft refreshes its recency so retention
            # keeps the drafts callers most recently asked for.
            conn.execute(
                "UPDATE artifact_sources SET updated_at = datetime('now') WHERE id = ?", (upsert["source_id"],)
            )
    except Exception as exc:  # noqa: BLE001 — an unstored draft cannot be referenced by save
        return finish(
            _envelope(
                ok=False,
                tool="continuation",
                data={**_failure_details(exc), "code": "continuation_prepare_write_failed", "outcome": "refused"},
                task_ref=resolved_task_ref,
            ),
            "durable_write",
        )
    timer.mark("durable_write")

    retention = "complete"
    try:
        artifact_index.prune_artifact_sources(
            task_ref=resolved_task_ref,
            lane_id=normalized_lane,
            source_kind=PREPARED_SOURCE_KIND,
            keep=PREPARED_KEEP,
            artifact_db_path=config.artifact_db_path,
            deadline=deadline,
        )
    except Exception:  # noqa: BLE001 — the draft is committed; retention is best effort
        retention = "failed"
        logging.getLogger(__name__).warning(
            "Prepared continuation prune failed for task_ref=%s lane_id=%s",
            resolved_task_ref,
            normalized_lane,
            exc_info=True,
        )
    timer.mark("prepared_retention")

    budget_check, budget_warnings = _budget_check(
        {"packet_id": _BUDGET_PROBE_PACKET_ID, "saved_at": _BUDGET_PROBE_SAVED_AT, **body},
        task_ref=resolved_task_ref,
    )
    return finish(
        _envelope(
            ok=True,
            tool="continuation",
            data={
                **base,
                "outcome": "prepared",
                "prepared_id": prepared_id,
                "embed_dirty_pending": embed_dirty_pending,
                "source_id": upsert["source_id"],
                "source_label": source_label,
                "sections": sections,
                **({"pointers": pointers} if pointers else {}),
                "stored": True,
                "reused": not upsert["was_updated"],
                "prepared_retention": retention,
                "budget_check": budget_check,
                "next_step": {
                    "tool": "continuation",
                    "arguments": {
                        "payload": {
                            "operation": "save",
                            "task_ref": resolved_task_ref,
                            **({"lane_id": normalized_lane} if normalized_lane is not None else {}),
                            "prepared_id": prepared_id,
                        }
                    },
                },
            },
            task_ref=resolved_task_ref,
            mutation={"entity": "continuation_prepared", "operation": "upsert"},
            warnings=[*prepare_warnings, *budget_warnings],
        ),
        "budget_check",
    )
