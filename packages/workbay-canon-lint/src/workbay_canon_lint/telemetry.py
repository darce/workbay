"""Persist and summarize bounded Canon lint run telemetry."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import sys
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_MAX_SQLITE_INTEGER = 2**63 - 1
_log = logging.getLogger(__name__)

# Query exposure telemetry is best effort: it never blocks a read command or hook.
QUERY_EXPOSURE_LOCK_TIMEOUT_S = 0.1
QUERY_TELEMETRY_ENV = "WORKBAY_CANON_QUERY_TELEMETRY"


def _is_handoff_db(conn: sqlite3.Connection) -> bool:
    tables = {
        name
        for (name,) in conn.execute(
            "SELECT name FROM sqlite_schema WHERE type = 'table' "
            "AND name IN ('handoff_state', 'decisions', 'tasks', 'schema_meta', 'schema_migrations')"
        )
    }
    return "handoff_state" in tables or (
        "decisions" in tables and bool(tables & {"tasks", "schema_meta", "schema_migrations"})
    )


def _connect_telemetry_db(path: Path, *, read_only: bool = False) -> sqlite3.Connection:
    # The writer must wait for BEGIN IMMEDIATE before it can classify the DB.
    timeout = 30.0
    if read_only:
        return sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=timeout)
    return sqlite3.connect(path, timeout=timeout)


def _validate_counter(value: int, name: str) -> None:
    if type(value) is not int or not 0 <= value <= _MAX_SQLITE_INTEGER:
        message = f"{name} must be a nonnegative SQLite integer"
        raise ValueError(message)


def _read_counter(value: object) -> int | None:
    if isinstance(value, str) and len(value) <= 19 and value.isascii() and value.isdecimal():
        value = int(value)
    return value if type(value) is int and 0 <= value <= _MAX_SQLITE_INTEGER else None


def ensure_canon_lint_telemetry_schema(conn: sqlite3.Connection) -> None:
    """Install the telemetry table on the supplied connection."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS canon_lint_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            command TEXT NOT NULL,
            ok INTEGER NOT NULL,
            findings_count INTEGER NOT NULL,
            blocked_count INTEGER NOT NULL,
            rule_hits_json TEXT NOT NULL,
            duration_ms INTEGER NOT NULL,
            repo_sha TEXT,
            created_at TEXT NOT NULL
        )
        """
    )


def record_lint_run(
    db_path: Path,
    *,
    command: str,
    ok: bool,
    findings_count: int,
    blocked_count: int,
    rule_hits: Mapping[str, int],
    duration_ms: int,
    repo_sha: str | None = None,
    max_rows: int = 5000,
) -> dict[str, Any]:
    """Write one run and keep the newest max_rows runs in the same transaction."""
    _validate_counter(max_rows, "max_rows")
    _validate_counter(findings_count, "findings_count")
    _validate_counter(blocked_count, "blocked_count")
    _validate_counter(duration_ms, "duration_ms")
    rule_hits = dict(rule_hits)
    for rule_id, hits in rule_hits.items():
        _validate_counter(hits, f"rule_hits[{rule_id!r}]")
    rule_hits_json = json.dumps(rule_hits, sort_keys=True)
    created_at = datetime.now(UTC).isoformat()
    path = db_path.expanduser()
    with closing(_connect_telemetry_db(path)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if _is_handoff_db(conn):
            from workbay_handoff_mcp.shared_schema import _assert_schema_version_compatible

            _assert_schema_version_compatible(conn)
        ensure_canon_lint_telemetry_schema(conn)
        cursor = conn.execute(
            """
            INSERT INTO canon_lint_runs (
                command, ok, findings_count, blocked_count, rule_hits_json, duration_ms, repo_sha, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (command, int(ok), findings_count, blocked_count, rule_hits_json, duration_ms, repo_sha, created_at),
        )
        conn.execute(
            """
            DELETE FROM canon_lint_runs
            WHERE id <= (SELECT id FROM canon_lint_runs ORDER BY id DESC LIMIT 1 OFFSET ?)
            """,
            (max_rows,),
        )
    return {
        "id": cursor.lastrowid,
        "command": command,
        "ok": ok,
        "findings_count": findings_count,
        "blocked_count": blocked_count,
        "rule_hits": rule_hits,
        "duration_ms": duration_ms,
        "repo_sha": repo_sha,
        "created_at": created_at,
    }


def query_lint_telemetry(db_path: Path) -> dict[str, Any]:
    """Summarize retained runs, including an empty summary before the first write."""
    path = db_path.expanduser()
    if not path.exists():
        return read_lint_telemetry(None)
    with closing(_connect_telemetry_db(path, read_only=True)) as conn:
        conn.execute("BEGIN DEFERRED")
        return read_lint_telemetry(conn)


def read_lint_telemetry(conn: sqlite3.Connection | None) -> dict[str, Any]:
    """Summarize retained runs using the caller's snapshot."""
    retained = passed = total_findings = total_blocked = 0
    rule_hit_counts: Counter[str] = Counter()
    malformed_hits = 0
    if conn is not None and conn.execute("PRAGMA table_info(canon_lint_runs)").fetchone() is not None:
        for ok, findings, blocked, rule_hits in conn.execute(
            "SELECT ok, findings_count, blocked_count, rule_hits_json FROM canon_lint_runs"
        ):
            retained += 1
            passed += bool(ok)
            total_findings += _read_counter(findings) or 0
            total_blocked += _read_counter(blocked) or 0
            try:
                hits = json.loads(rule_hits)
            except (TypeError, ValueError, RecursionError):
                hits = None
            if not isinstance(hits, dict):
                malformed_hits += 1
                continue
            for rule, value in hits.items():
                count = _read_counter(value)
                if count is None:
                    malformed_hits += 1
                else:
                    rule_hit_counts[rule] += count
    if malformed_hits:
        _log.warning("Ignored %d malformed entries in retained Canon lint rule hits", malformed_hits)
    return {
        "retained_runs": retained,
        "total_runs_retained": retained,
        "passed_runs": passed,
        "failed_runs": retained - passed,
        "total_findings": total_findings,
        "total_blocked": total_blocked,
        "rule_hit_counts": dict(sorted(rule_hit_counts.items())),
    }


def resolve_workspace_handoff_db() -> Path:
    """Return the workspace ``handoff.db`` that ``workbay canon-telemetry report`` reads."""
    from workbay_handoff_mcp.config import _resolve_primary_worktree_root
    from workbay_protocol import resolve_env_alias
    from workbay_protocol.state_layout import resolve_state_layout

    start = Path(resolve_env_alias("WORKBAY_HANDOFF_WORKSPACE_ROOT") or Path.cwd()).expanduser().resolve()
    return resolve_state_layout(_resolve_primary_worktree_root(start) or start).state_dir / "handoff.db"


def _query_telemetry_disabled() -> bool:
    return os.environ.get(QUERY_TELEMETRY_ENV, "").strip().casefold() in ("0", "false", "no", "off")


def _warn_degraded(exc: BaseException) -> None:
    print(
        f"workbay canon: canon_query_telemetry_degraded: {type(exc).__name__}: {exc}",
        file=sys.stderr,
    )


def _classify_handoff_db(path: Path, deadline: float) -> bool:
    """Return whether ``path`` is a handoff database, using a read-only handle.

    The write-capable factory applies ``journal_mode=WAL`` on open, so a foreign
    SQLite file must be rejected before that open, not after it ([RES-02]).
    """
    from workbay_handoff_mcp.shared_schema import connect_handoff_db

    with closing(connect_handoff_db(path, read_only=True, deadline=deadline)) as conn:
        return _is_handoff_db(conn)


def record_canon_query_exposure(
    *,
    command: str,
    rule_ids: Sequence[str],
    canon_version: str,
    manifest_sha256: str | None,
    payload_bytes: int,
    route_key: str | None = None,
    db_path: Path | None = None,
    lock_timeout_s: float = QUERY_EXPOSURE_LOCK_TIMEOUT_S,
) -> str:
    """Record one ``queried`` exposure in the workspace handoff.db.

    Returns the per-call outcome ``"recorded"``, ``"skipped"``, or ``"degraded"``;
    the outcome is not persisted.

    Skips silently when telemetry is disabled, nothing was exposed, the handoff
    package is not installed, or there is no existing handoff database. A
    foreign SQLite file is classified through a read-only handle and left
    untouched. SQLite lock waits are bounded by ``lock_timeout_s``; resolving the
    default path may first run ``git rev-parse``, which has its own timeout.
    Any other failure prints a degraded warning to stderr and returns
    ``"degraded"`` so the read command still succeeds ([AGT-10]).

    Raises ``ProductionHandoffDBWriteError`` when the target is a handoff DB the
    session declared forbidden. That refusal is checked before any open and is
    never converted into a warning ([SECD-05]).
    """
    if _query_telemetry_disabled() or not rule_ids:
        return "skipped"
    try:
        from workbay_handoff_mcp.shared_schema import (
            ProductionHandoffDBWriteError,
            _refuse_forbidden_handoff_db_write,
        )
    except ImportError:
        return "skipped"
    try:
        path = (db_path if db_path is not None else resolve_workspace_handoff_db()).expanduser()
        if not path.is_file():
            return "skipped"
        _refuse_forbidden_handoff_db_write(path, via="record_canon_query_exposure")
        from workbay_handoff_mcp.canon_telemetry import record_canon_rule_event
        from workbay_handoff_mcp.shared_schema import _assert_schema_version_compatible, connect_handoff_db

        deadline = time.monotonic() + min(lock_timeout_s, QUERY_EXPOSURE_LOCK_TIMEOUT_S)
        if not _classify_handoff_db(path, deadline):
            return "skipped"
        with closing(connect_handoff_db(path, existing_only=True, deadline=deadline)) as conn:
            remaining_ms = max(1, int((deadline - time.monotonic()) * 1000))
            conn.execute(f"PRAGMA busy_timeout={remaining_ms}")
            conn.execute("BEGIN IMMEDIATE")
            try:
                # Re-check under the write lock: the file may have changed since the probe.
                if not _is_handoff_db(conn):
                    conn.rollback()
                    return "skipped"
                _assert_schema_version_compatible(conn)
                record_canon_rule_event(
                    conn,
                    stage="queried",
                    surface=f"canon_{command}",
                    canon_version=canon_version,
                    manifest_sha256=manifest_sha256,
                    rule_ids=list(rule_ids),
                    route_key=route_key,
                    payload_bytes=payload_bytes,
                    lane_id=os.environ.get("WORKBAY_LANE_ID") or None,
                )
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
    except ProductionHandoffDBWriteError:
        # Deliberately not a sqlite3/OS error: a forbidden-DB refusal must surface ([AGT-10]).
        raise
    except Exception as exc:  # noqa: BLE001 - telemetry must never fail the read command
        _warn_degraded(exc)
        return "degraded"
    return "recorded"
