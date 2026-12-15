"""Read-only task snapshot collection for exports, archives, and close checks."""

from __future__ import annotations

import json
import sqlite3
from typing import TypedDict

from .shared_primitives import (
    _decode_lane_message_row_dict,
    _decode_turn_metric_row_dict,
    _row_to_dict,
)


class TaskSnapshot(TypedDict):
    """Raw data collected from the DB for a single task reference."""

    task_ref: str
    active: dict | None
    blockers: list[dict]
    next_actions: list[dict]
    decisions: list[dict]
    verified_tests: list[dict]
    review_findings: list[dict]
    worktree_lanes: list[dict]
    worker_reports: list[dict]
    lane_messages: list[dict]
    task_tool_roster: dict | None
    plan_cursors: list[dict]
    turn_metrics: list[dict]
    repo_instances: list[dict]
    terminal_guard_events: list[dict]


def _collect_task_snapshot(
    conn: sqlite3.Connection,
    task_ref: str,
    *,
    max_findings_per_bucket: int | None = None,
) -> TaskSnapshot:
    """Collect all findings by default. Close checks can cap their diagnostic rows."""
    active_row = conn.execute("SELECT * FROM handoff_state WHERE task_ref = ?", (task_ref,)).fetchone()
    active = _row_to_dict(active_row) if active_row is not None else None

    def _rows(query: str) -> list[dict]:
        rows = [dict(row) for row in conn.execute(query, (task_ref,)).fetchall()]
        if "lane_messages" in query:
            return [_decode_lane_message_row_dict(row) for row in rows]
        if "turn_metrics" in query:
            return [_decode_turn_metric_row_dict(row) for row in rows]
        return rows

    def _snapshot_review_findings() -> list[dict]:
        order_by = (
            "CASE severity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 WHEN 'low' THEN 2 END, "
            "COALESCE(updated_at, created_at) DESC"
        )
        if max_findings_per_bucket is None:
            return _rows(f"SELECT * FROM review_findings WHERE task_ref = ? ORDER BY {order_by}")

        findings: list[dict] = []
        for row in conn.execute(
            f"""
            SELECT * FROM (
                SELECT
                    review_findings.*,
                    ROW_NUMBER() OVER (
                        PARTITION BY CASE
                            WHEN status = 'open' THEN 'open'
                            WHEN status IN ('deferred', 'wontfix') THEN 'deferred'
                            WHEN status IN ('fixed', 'resolved_on_branch', 'integrated') THEN 'resolved'
                            WHEN status = 'superseded' THEN 'superseded'
                            ELSE status
                        END
                        ORDER BY {order_by}
                    ) AS _rn
                FROM review_findings
                WHERE task_ref = ?
            )
            WHERE _rn <= ?
            ORDER BY {order_by}
            """,
            (task_ref, max_findings_per_bucket),
        ).fetchall():
            item = dict(row)
            item.pop("_rn", None)
            findings.append(item)
        return findings

    terminal_guard_events = _rows(
        "SELECT * FROM terminal_guard_events WHERE task_ref = ? ORDER BY created_at DESC, event_key DESC"
    )
    repo_instances = [
        dict(row)
        for row in conn.execute(
            """
            SELECT repo_instances.*
            FROM repo_instances
            JOIN (
                SELECT DISTINCT repo_instance_id
                FROM terminal_guard_events
                WHERE task_ref = ?
            ) AS telemetry USING (repo_instance_id)
            ORDER BY repo_instances.created_at DESC, repo_instances.repo_instance_id DESC
            """,
            (task_ref,),
        ).fetchall()
    ]
    roster_row = conn.execute(
        "SELECT task_ref, skill_slugs, activated_domains, updated_at FROM task_tool_roster WHERE task_ref = ?",
        (task_ref,),
    ).fetchone()
    task_tool_roster = dict(roster_row) if roster_row is not None else None
    if task_tool_roster is not None:
        for key in ("skill_slugs", "activated_domains"):
            raw = task_tool_roster.get(key)
            task_tool_roster[key] = json.loads(raw) if isinstance(raw, str) else None

    return {
        "task_ref": task_ref,
        "active": active,
        "blockers": _rows("SELECT * FROM blockers WHERE task_ref = ? ORDER BY created_at DESC"),
        "next_actions": _rows("SELECT * FROM next_actions WHERE task_ref = ? ORDER BY priority ASC, created_at ASC"),
        "decisions": _rows("SELECT * FROM decisions WHERE task_ref = ? ORDER BY created_at DESC"),
        "verified_tests": _rows("SELECT * FROM verified_tests WHERE task_ref = ? ORDER BY verified_at DESC"),
        "review_findings": _snapshot_review_findings(),
        "worktree_lanes": _rows("SELECT * FROM worktree_lanes WHERE task_ref = ? ORDER BY updated_at DESC, id DESC"),
        "worker_reports": _rows("SELECT * FROM worker_reports WHERE task_ref = ? ORDER BY created_at DESC, id DESC"),
        "lane_messages": _rows("SELECT * FROM lane_messages WHERE task_ref = ? ORDER BY updated_at DESC, id DESC"),
        "task_tool_roster": task_tool_roster,
        "plan_cursors": _rows("SELECT * FROM plan_cursors WHERE task_ref = ? ORDER BY updated_at DESC, id DESC"),
        # Exclude phase='lane_prep' footprint telemetry from the default task
        # snapshot (internal). Prep rows remain queryable via
        # list_turn_metrics(phase='lane_prep'); mixing them here crowds agent-turn evidence.
        "turn_metrics": _rows(
            "SELECT * FROM turn_metrics WHERE task_ref = ? AND COALESCE(phase, '') != 'lane_prep' "
            "ORDER BY created_at DESC, id DESC"
        ),
        "repo_instances": repo_instances,
        "terminal_guard_events": terminal_guard_events,
    }
