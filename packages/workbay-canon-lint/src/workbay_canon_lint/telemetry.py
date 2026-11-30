"""Persist and summarize bounded Canon lint run telemetry."""

from __future__ import annotations

import json
import logging
import sqlite3
from collections import Counter
from collections.abc import Mapping
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_MAX_SQLITE_INTEGER = 2**63 - 1
_log = logging.getLogger(__name__)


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
