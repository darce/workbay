from __future__ import annotations

import json
import sqlite3
from contextlib import closing, nullcontext
from datetime import UTC, datetime
from pathlib import Path
from statistics import median
from typing import Any, TypedDict

from .decision_influences import read_influence_metrics
from .shared_schema import connect_handoff_db

_WRITE_QUERIES = (
    (
        "decisions",
        "SELECT task_ref, session, 'decision' AS write_kind, created_at AS created_at FROM decisions",
    ),
    (
        "verified_tests",
        "SELECT task_ref, session, 'verified_test' AS write_kind, verified_at AS created_at FROM verified_tests",
    ),
    (
        "review_findings",
        "SELECT task_ref, session, 'review_finding' AS write_kind, created_at AS created_at FROM review_findings",
    ),
)


def _parse_ts(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        timestamp = datetime.fromisoformat(value)
        return timestamp.replace(tzinfo=UTC) if timestamp.tzinfo is None else timestamp.astimezone(UTC)
    except (ValueError, OverflowError):
        return None


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)).fetchone()
    return row is not None


def _read_orientation_rows(conn: sqlite3.Connection, *, task_ref: str | None = None) -> dict[str, list[dict]]:
    task_filter = " WHERE task_ref = ?" if task_ref is not None else ""
    args = (task_ref,) if task_ref is not None else ()
    reads = (
        [
            dict(row)
            for row in conn.execute(
                f"SELECT * FROM orientation_reads{task_filter} ORDER BY created_at ASC, id ASC", args
            )
        ]
        if _table_exists(conn, "orientation_reads")
        else []
    )
    reinjections = (
        [
            dict(row)
            for row in conn.execute(f"SELECT * FROM session_reinjections{task_filter} ORDER BY created_at ASC", args)
        ]
        if _table_exists(conn, "session_reinjections")
        else []
    )
    writes: list[dict] = []
    for table, query in _WRITE_QUERIES:
        if _table_exists(conn, table):
            writes.extend(dict(row) for row in conn.execute(query + task_filter, args))
    writes.sort(key=lambda row: (str(row.get("created_at") or ""), str(row.get("task_ref") or "")))
    return {"reads": reads, "writes": writes, "reinjections": reinjections}


def _rows_from_db(path: Path) -> dict[str, list[dict]]:
    with closing(connect_handoff_db(path, read_only=True)) as conn:
        conn.execute("BEGIN DEFERRED")
        if not _table_exists(conn, "orientation_reads"):
            raise ValueError(f"{path}: no orientation_reads table (schema predates v21)")
        return _read_orientation_rows(conn)


def collect_orientation_rows(sources: list[Path], *, since: str | None = None) -> dict[str, object]:
    cutoff = _parse_ts(since)
    if since is not None and cutoff is None:
        raise ValueError("since must be an ISO timestamp that can be represented in UTC")

    def within_cutoff(rows: list[dict]) -> list[dict]:
        if cutoff is None:
            return rows
        return [
            row for row in rows if (timestamp := _parse_ts(row.get("created_at"))) is not None and timestamp >= cutoff
        ]

    reads: list[dict] = []
    writes: list[dict] = []
    reinjections: list[dict] = []
    source_receipts: list[dict] = []
    for source in sources:
        packet = _rows_from_db(Path(source))
        source_reads = within_cutoff(packet["reads"])
        source_writes = within_cutoff(packet["writes"])
        source_reinjections = within_cutoff(packet["reinjections"])
        reads.extend(source_reads)
        writes.extend(source_writes)
        reinjections.extend(source_reinjections)
        source_receipts.append(
            {
                "path": str(source),
                "reads": len(source_reads),
                "writes": len(source_writes),
                "reinjections": len(source_reinjections),
            }
        )
    return {"reads": reads, "writes": writes, "reinjections": reinjections, "sources": source_receipts}


def _semantic_reinjection_emitted(row: dict) -> bool:
    encoded = row.get("semantic_detail_json")
    if not encoded:
        return False
    try:
        detail = json.loads(encoded)
    except (TypeError, ValueError):
        return False
    # Same emission evidence used by compaction.session_reinjection_exists.
    if not isinstance(detail, dict) or detail.get("status") != "selected":
        return False
    selected, chars_used = detail.get("selected"), detail.get("chars_used")
    return (isinstance(selected, list) and bool(selected)) or (isinstance(chars_used, (int, float)) and chars_used > 0)


def build_influence_and_telemetry_summary(db_path: Path, *, task_ref: str | None = None) -> dict[str, Any]:
    """Combine decision and orientation metrics with workspace-wide Canon lint runs."""
    try:
        from workbay_canon_lint.telemetry import read_lint_telemetry
    except ModuleNotFoundError as exc:
        if exc.name not in {"workbay_canon_lint", "workbay_canon_lint.telemetry"}:
            raise
        lint_reader = None
    else:
        lint_reader = read_lint_telemetry

    db_path = db_path.expanduser()
    with closing(connect_handoff_db(db_path, read_only=True)) if db_path.exists() else nullcontext() as conn:
        if conn is not None:
            conn.execute("BEGIN DEFERRED")
        influence = read_influence_metrics(conn, task_ref=task_ref)
        lint_telemetry = lint_reader(conn) if lint_reader is not None else None
        packet = _read_orientation_rows(conn, task_ref=task_ref) if conn is not None else {}
    reads = packet.get("reads", [])
    reinjections = packet.get("reinjections", [])
    return {
        "canon": influence,
        "canon_lint": lint_telemetry,
        "semantic_embeddings": {
            "influenced_decisions": influence["influenced_by_kind"].get("semantic_embedding", 0),
            "reversals": influence["reversals_by_kind"].get("semantic_embedding", 0),
            "orientation_reads_count": sum(
                row["tool"] in {"find_related_prior_work", "semantic_reinjection_packet"} for row in reads
            ),
            "reinjections_count": sum(_semantic_reinjection_emitted(row) for row in reinjections),
        },
        "orientation": {
            **build_orientation_report(packet),
            "orientation_reads_count": len(reads),
            "reinjections_count": len(reinjections),
        },
    }


# Session-window segmentation gap. Reads carry no session (only the reinject
# hook populates one) and writes carry the actor's own session, so the two
# never share a session key; windows must be segmented on ``task_ref`` +
# a time gap, session-agnostic, associating reads to writes by time proximity.
# The readout doc reports sensitivity to this size (3h/6h/12h).
_WINDOW_GAP_SECONDS = 6 * 3600

# Event kinds ordered so that reads/reinjections at the same instant as a write
# sort *before* it and therefore count as prior orientation for that window.
_READ = "read"
_REINJECTION = "reinjection"
_WRITE = "write"
_KIND_ORDER = {_READ: 0, _REINJECTION: 0, _WRITE: 1}


class _Event(TypedDict):
    ts: datetime
    kind: str
    row: dict[str, object]


def _arm_summary(values: list[float]) -> dict[str, object]:
    return {
        "window_count": len(values),
        "median_m2_seconds": float(median(values)) if values else None,
    }


def _events_by_task(packet: dict[str, object]) -> dict[str, list[_Event]]:
    by_task: dict[str, list[_Event]] = {}

    def _add(rows_key: str, kind: str) -> None:
        rows = packet.get(rows_key, [])
        if not isinstance(rows, list):
            return
        for row in rows:
            if not isinstance(row, dict):
                continue
            ts = _parse_ts(row.get("created_at"))
            task_ref = str(row.get("task_ref") or "")
            if ts is None or not task_ref:
                continue
            by_task.setdefault(task_ref, []).append({"ts": ts, "kind": kind, "row": row})

    _add("reads", _READ)
    _add("reinjections", _REINJECTION)
    _add("writes", _WRITE)
    return by_task


def _segment_windows(events: list[_Event]) -> list[list[_Event]]:
    """Split time-ordered events into windows separated by > _WINDOW_GAP_SECONDS."""
    ordered = sorted(events, key=lambda e: (e["ts"], _KIND_ORDER.get(str(e["kind"]), 9)))
    windows: list[list[_Event]] = []
    current: list[_Event] = []
    prev_ts = None
    for event in ordered:
        ts = event["ts"]
        if prev_ts is not None and (ts - prev_ts).total_seconds() > _WINDOW_GAP_SECONDS:
            windows.append(current)
            current = []
        current.append(event)
        prev_ts = ts
    if current:
        windows.append(current)
    return windows


def build_orientation_report(packet: dict[str, object]) -> dict[str, object]:
    oriented: list[float] = []
    non_oriented: list[float] = []
    reinjected: list[float] = []
    not_reinjected: list[float] = []
    windows: list[dict[str, object]] = []
    cold_window_count = 0

    for task_ref, events in sorted(_events_by_task(packet).items()):
        for window_events in _segment_windows(events):
            writes = [e for e in window_events if e["kind"] == _WRITE]
            if not writes:
                # A window with orientation activity but no ledger write has no
                # measurable time-to-first-write; skip it (still nothing to gate on).
                continue
            first_write = min(writes, key=lambda e: e["ts"])
            first_write_at = first_write["ts"]
            prior_reads = [e for e in window_events if e["kind"] == _READ and e["ts"] <= first_write_at]
            prior_reinjections = [e for e in window_events if e["kind"] == _REINJECTION and e["ts"] <= first_write_at]
            is_oriented = bool(prior_reads)
            is_reinjected = bool(prior_reinjections)
            is_cold = not is_oriented and not is_reinjected
            if is_oriented:
                start_at = min(e["ts"] for e in prior_reads)
            elif is_reinjected:
                start_at = min(e["ts"] for e in prior_reinjections)
            else:
                # Cold window: no orientation read and no reinjection preceded
                # the first write, so the window opens at the write itself and
                # m2' is 0. These stay in the non-oriented arm (they represent
                # "wrote without orienting") rather than being dropped — dropping
                # them would starve the arm and force extend_window forever.
                start_at = first_write_at
                cold_window_count += 1
            m2_seconds = (first_write_at - start_at).total_seconds()
            (oriented if is_oriented else non_oriented).append(m2_seconds)
            (reinjected if is_reinjected else not_reinjected).append(m2_seconds)
            first_write_row = first_write["row"] if isinstance(first_write["row"], dict) else {}
            windows.append(
                {
                    "task_ref": task_ref,
                    "window_start_at": start_at.isoformat(),
                    "first_write_at": first_write_at.isoformat(),
                    "oriented": is_oriented,
                    "reinjected": is_reinjected,
                    "cold": is_cold,
                    "m2_seconds": m2_seconds,
                    "first_write_kind": first_write_row.get("write_kind"),
                }
            )

    oriented_median = _arm_summary(oriented)["median_m2_seconds"]
    non_oriented_median = _arm_summary(non_oriented)["median_m2_seconds"]
    improvement_ratio = None
    if isinstance(oriented_median, float) and isinstance(non_oriented_median, float) and non_oriented_median > 0:
        improvement_ratio = round((non_oriented_median - oriented_median) / non_oriented_median, 4)
    return {
        "total_windows": len(windows),
        "cold_window_count": cold_window_count,
        "oriented": _arm_summary(oriented),
        "non_oriented": _arm_summary(non_oriented),
        "reinjected": _arm_summary(reinjected),
        "not_reinjected": _arm_summary(not_reinjected),
        "improvement_ratio": improvement_ratio,
        "windows": windows,
    }


def apply_orientation_gate(report: dict[str, object]) -> dict[str, object]:
    oriented = report["oriented"]
    non_oriented = report["non_oriented"]
    assert isinstance(oriented, dict)
    assert isinstance(non_oriented, dict)
    oriented_count = int(oriented.get("window_count") or 0)
    non_oriented_count = int(non_oriented.get("window_count") or 0)
    oriented_median = oriented.get("median_m2_seconds")
    non_oriented_median = non_oriented.get("median_m2_seconds")
    powered = oriented_count >= 10 and non_oriented_count >= 10
    if not powered or oriented_median is None or non_oriented_median is None:
        # Underpowered or an empty arm: not enough signal to decide.
        recommendation = "extend_window"
    elif float(non_oriented_median) == 0.0:
        # Non-oriented sessions write with no measurable pre-write latency
        # (cold windows: they just write). An orientation read can only add
        # pre-write latency, so it cannot be >=20% *below* a zero baseline —
        # the readout shows orientation is not reducing time-to-first-write.
        # This is a real signal, not a degenerate one, so freeze rather than
        # extend the collection window forever.
        recommendation = "freeze"
    else:
        improvement = (float(non_oriented_median) - float(oriented_median)) / float(non_oriented_median)
        recommendation = "invest" if improvement >= 0.20 else "freeze"
    return {
        "recommendation": recommendation,
        "rule": "invest iff oriented median m2 is >=20% lower than non-oriented median and both arms have >=10 windows; underpowered extends collection",
        "min_windows_per_arm": 10,
        "required_improvement_ratio": 0.20,
        "oriented_window_count": oriented_count,
        "non_oriented_window_count": non_oriented_count,
        "oriented_median_m2_seconds": oriented_median,
        "non_oriented_median_m2_seconds": non_oriented_median,
    }
