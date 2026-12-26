#!/usr/bin/env python3
"""Replay charted exits from ``closed_stale`` for a specific committed drain.

Supply a JSON object whose ``rows`` are the drain results' ``restore_snapshot``
objects. Dry-run by default. ``--apply`` checks the committed receipt and
the current row under the storage guard and exits 3 if any row is refused.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

from workbay_handoff_mcp.lane_status_edges import LANE_STATUS_EDGES
from workbay_handoff_mcp.shared_schema import _ensure_lane_status_transition_trigger
from workbay_orchestrator_mcp.lane_reaping import (
    STALE_DRAIN_CLOSE_DECISION,
    STALE_DRAIN_SESSION_PREFIX,
    STALE_DRAIN_SNAPSHOT_FIELDS,
)

CLOSED_STALE = "closed_stale"
# Every snapshot identity field the CAS UPDATE re-checks with NULL-safe ``IS``.
_CAS_IDENTITY_FIELDS = tuple(sorted(set(STALE_DRAIN_SNAPSHOT_FIELDS) - {"id", "status", "cycle_epoch"}))
# Column names come from the code constant above, never from snapshot input.
_CAS_IDENTITY_SQL = "".join(f" AND {field} IS ?" for field in _CAS_IDENTITY_FIELDS)
_CAS_RESTORE_SQL = (
    "UPDATE worktree_lanes SET status = ?, updated_at = datetime('now') "  # noqa: S608
    f"WHERE id = ? AND status = ? AND cycle_epoch = ?{_CAS_IDENTITY_SQL}"
)


def _refusal(conn: sqlite3.Connection, snapshot: dict, current: sqlite3.Row) -> str | None:
    fields = (*STALE_DRAIN_SNAPSHOT_FIELDS, "closed_epoch")
    if any(field not in snapshot for field in fields) or any(
        type(snapshot.get(key)) is not int or snapshot[key] < 1
        for key in ("id", "identity_seq", "cycle_epoch", "closed_epoch", "close_receipt_id")
    ):
        return "unproved_drain_close"
    session = snapshot.get("close_session")
    if not isinstance(session, str) or not session.startswith(STALE_DRAIN_SESSION_PREFIX):
        return "unproved_drain_close"
    if snapshot["closed_epoch"] <= snapshot["cycle_epoch"]:
        return "unproved_drain_close"
    identity = set(STALE_DRAIN_SNAPSHOT_FIELDS) - {"status", "cycle_epoch"}
    if not (identity | {"cycle_epoch"}) <= set(current.keys()) or (
        any(current[field] != snapshot[field] for field in identity)
        or current["cycle_epoch"] != snapshot["closed_epoch"]
    ):
        return "lane_generation_changed"
    receipt = conn.execute(
        "SELECT rationale FROM decisions WHERE id = ? AND task_ref = ? AND lane_id = ? "
        "AND session = ? AND decision = ? AND decision_origin = 'system'",
        (
            snapshot["close_receipt_id"], snapshot["task_ref"], snapshot["lane_id"], session,
            f"{STALE_DRAIN_CLOSE_DECISION}:{snapshot['id']}",
        ),
    ).fetchone()
    if receipt is not None:
        try:
            if json.loads(receipt["rationale"]) == {field: snapshot[field] for field in fields}:
                return None
        except (TypeError, ValueError):
            pass
    return "unproved_drain_close"


def _process(conn: sqlite3.Connection, want: dict[int, dict], *, apply: bool) -> tuple[int, int, int, list[str]]:
    reverted = skipped = refused = 0
    messages = []
    for lane_pk, snapshot in sorted(want.items()):
        row = conn.execute("SELECT * FROM worktree_lanes WHERE id = ?", (lane_pk,)).fetchone()
        if row is None:
            skipped += 1
            messages.append(f"lane {lane_pk}: skipped (row gone)")
            continue
        current, target = str(row["status"] or ""), str(snapshot.get("status") or "")
        if current == target:
            continue
        if current != CLOSED_STALE:
            skipped += 1
            messages.append(f"lane {lane_pk}: skipped (current={current!r} has not been closed stale)")
            continue
        reason = _refusal(conn, snapshot, row)
        if reason is None and not apply and (current, target) not in LANE_STATUS_EDGES:
            reason = "illegal_transition"
        if reason is None and apply:
            _ensure_lane_status_transition_trigger(conn)
            # [CON-05]: the guard lives in the UPDATE itself, so a writer that
            # moved the row after the SELECT matches zero rows instead of
            # being clobbered (closed_epoch is the cycle_epoch _refusal verified).
            try:
                cur = conn.execute(
                    _CAS_RESTORE_SQL,
                    (
                        target, lane_pk, CLOSED_STALE, snapshot["closed_epoch"],
                        *(snapshot[field] for field in _CAS_IDENTITY_FIELDS),
                    ),
                )
            except sqlite3.IntegrityError as exc:
                if "illegal_transition" not in str(exc):
                    raise
                reason = "illegal_transition"
            else:
                if cur.rowcount != 1:
                    reason = "lane_generation_changed"
        if reason is None:
            reverted += 1
            messages.append(f"lane {lane_pk}: {current} -> {target}")
        else:
            refused += 1
            messages.append(f"lane {lane_pk}: refused {reason} {current} -> {target}")
    return reverted, skipped, refused, messages


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path, help="snapshot JSON including committed drain receipts")
    parser.add_argument(
        "--db",
        type=Path,
        default=Path(".task-state/handoff.db"),
        help="handoff database (default: .task-state/handoff.db)",
    )
    parser.add_argument("--apply", action="store_true", help="write; otherwise dry-run")
    args = parser.parse_args(argv)

    if not args.snapshot.is_file():
        print(f"snapshot not found: {args.snapshot}", file=sys.stderr)
        return 2
    if not args.db.is_file():
        print(f"database not found: {args.db}", file=sys.stderr)
        return 2

    payload = json.loads(args.snapshot.read_text())
    want = {int(row["id"]): row for row in payload.get("rows", [])}
    if not want:
        print("snapshot holds no rows; nothing to restore")
        return 0

    conn = sqlite3.connect(str(args.db))
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN IMMEDIATE" if args.apply else "BEGIN")
        with conn:
            reverted, skipped, refused, messages = _process(conn, want, apply=args.apply)
        for message in messages:
            print(message)
        if not args.apply:
            print(f"\nDRY RUN — would revert {reverted} row(s), skip {skipped}, refuse {refused}")
            return 0
        print(f"\nAPPLIED — reverted {reverted} row(s), skipped {skipped}, refused {refused}")
        return 3 if refused else 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
