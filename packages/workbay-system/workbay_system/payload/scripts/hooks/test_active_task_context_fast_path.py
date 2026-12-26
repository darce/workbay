"""Hook-facing task resolution answers from a read-only handoff.db query.

internal established why hooks cannot lean on the handoff package:
the bare ``python3`` hooks are spawned with often cannot import it, and where it
does import, ``get_handoff_state`` against a large database costs seconds on the
blocking ``Edit|Write`` path, against a 5s harness budget.

The first fix answered from the ``CURRENT_TASK.json`` snapshot, which then
needed a freshness protocol (content fingerprints, sidecar mtimes, staleness
windows) to stop serving stale identity. internal removes that cache:
``_try_load_active_task_from_db`` reads ``handoff_state`` directly with stdlib
``sqlite3`` over a ``?mode=ro`` URI. The database is the authority, so there is
nothing to keep fresh.

The invariants these arms pin, on both hand-maintained twins:

* **Answer or say so.** A confident DB answer (a resolved task, or a verified
  empty database with ``identity_state="none"``) never reaches the package
  fallback. Anything the query cannot settle returns ``None`` so the
  authoritative probe answers; it never reports "could not determine" as "no
  active task", and never reports a task that is not there [OBS-08].
* **Read-only.** The database is never created, written or schema-touched
  [DATA-14].
* **Indexed.** The live-row query is planned on
  ``idx_handoff_state_active_status``, never a full ``SCAN handoff_state``
  [PERF-08].
* **Fail fast under contention.** A locked/busy database answers
  ``handoff_probe_locked`` instead of paying the multi-second import [NDM-02].
* **Never crash the guard.** Any other reader or selection error falls through
  to ``None``; only lock contention short-circuits [API-09].
* **Resolution parity.** ``WORKBAY_LANE_ID`` (via ``worktree_lanes`` on the same
  connection), ``WORKBAY_HANDOFF_ACTIVE_TASK`` and the canonical worktree match
  follow the handoff package's hook resolver order.
* **Python 3.9 floor.** The hook sources parse and run without 3.10+ syntax or
  stdlib, since bare ``python3`` may be macOS's 3.9 [API-09][TEST-15].
"""

from __future__ import annotations

import ast
import hashlib
import importlib
import importlib.util
import json
import os
import re
import sqlite3
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from pathlib import Path

import pytest

HOOKS_DIR = Path(__file__).resolve().parent


def _find_repo_root(start: Path) -> Path:
    """Resolve monorepo root from either scripts/hooks or the payload twin.

    The payload copy lives five levels deeper than ``scripts/hooks``, so a
    fixed ``parents[1]`` only works for the root twin. Walk upward for the
    directory that holds both hook trees.
    """
    for candidate in (start, *start.parents):
        root_hooks = candidate / "scripts" / "hooks" / "_active_task_context.py"
        payload_hooks = (
            candidate
            / "packages"
            / "workbay-system"
            / "workbay_system"
            / "payload"
            / "scripts"
            / "hooks"
            / "_active_task_context.py"
        )
        if root_hooks.is_file() and payload_hooks.is_file():
            return candidate
    return start.parents[1]


REPO_ROOT = _find_repo_root(HOOKS_DIR)
PAYLOAD_HOOKS_DIR = REPO_ROOT / "packages" / "workbay-system" / "workbay_system" / "payload" / "scripts" / "hooks"

# Every contract must hold on both hand-maintained twins.
TWINS = [
    pytest.param(HOOKS_DIR, id="root"),
    pytest.param(PAYLOAD_HOOKS_DIR, id="payload"),
]

# Minimal mirror of the production DDL (workbay_handoff_mcp.shared_schema):
# the columns the hook reads plus both partial indexes, verbatim. The
# package-schema arms below re-check the planner against the real bootstrap.
_FIXTURE_SCHEMA_SQL = """
CREATE TABLE handoff_state (
    id                   INTEGER UNIQUE CHECK (id IS NULL OR id = 1),
    task_ref             TEXT PRIMARY KEY,
    objective            TEXT NOT NULL,
    status               TEXT NOT NULL DEFAULT 'in_progress'
                         CHECK (status IN ('in_progress', 'blocked', 'review', 'done')),
    target_branch        TEXT,
    target_worktree_path TEXT,
    task_plan_path       TEXT,
    revision             INTEGER NOT NULL DEFAULT 0,
    updated_at           TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX idx_handoff_state_active_status
ON handoff_state(status, updated_at DESC)
WHERE status != 'done';
CREATE TABLE worktree_lanes (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT NOT NULL,
    worktree_path TEXT NOT NULL DEFAULT '',
    branch        TEXT NOT NULL DEFAULT '',
    status        TEXT NOT NULL DEFAULT 'planned',
    updated_at    TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(task_ref, lane_id)
);
CREATE INDEX idx_worktree_lanes_active_status
ON worktree_lanes(status, task_ref, updated_at DESC)
WHERE status NOT IN ('closed', 'closed_stale', 'merged');
"""

_REMOVED_SNAPSHOT_SURFACE = (
    "_try_load_active_task_from_snapshot",
    "_snapshot_fresh_enough",
    "_handoff_content_revision",
    "_handoff_db_authority_mtime",
    "_SNAPSHOT_SCHEMA_VERSION",
    "_SNAPSHOT_MAX_STALENESS_SECONDS",
    "_scan_workspace_ambiguous_tasks",
)


def _load_module(hooks_dir: Path):
    name = f"_active_task_context_under_test_{hooks_dir.resolve().as_posix().replace('/', '_')}"
    spec = importlib.util.spec_from_file_location(name, hooks_dir / "_active_task_context.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # Register before exec: dataclasses resolves string annotations through
    # sys.modules[cls.__module__]; without this the import itself raises.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(autouse=True)
def _scrub_resolver_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ambient identity/state env must not steer any arm unless it sets it."""
    for name in (
        "WORKBAY_HANDOFF_STATE_DIR",
        "WORKBAY_LANE_ID",
        "WORKBAY_HANDOFF_ACTIVE_TASK",
        "WORKBAY_GUARD_AMBIGUITY_FALLBACK",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(params=TWINS)
def atc(request: pytest.FixtureRequest):
    return _load_module(request.param)


@pytest.fixture
def primary(atc, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """A primary worktree the resolver is pinned to (no git needed)."""
    root = tmp_path / "primary"
    root.mkdir()
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda _root: str(root))
    return root


def _row(
    task_ref: str,
    worktree: Path | str | None,
    *,
    status: str = "in_progress",
    branch: str | None = None,
    plan: str | None = None,
    updated_at: str = "2026-12-01 00:00:00",
) -> dict:
    return {
        "task_ref": task_ref,
        "objective": f"objective for {task_ref}",
        "status": status,
        "target_branch": branch if branch is not None else f"feature/{task_ref.lower()}",
        "target_worktree_path": None if worktree is None else str(worktree),
        "task_plan_path": plan,
        "updated_at": updated_at,
    }


def _lane(task_ref: str, lane_id: str, *, status: str = "active", updated_at: str = "2026-12-01 00:00:00") -> dict:
    return {"task_ref": task_ref, "lane_id": lane_id, "status": status, "updated_at": updated_at}


def _seed_db(
    root: Path,
    rows: list[dict] | tuple[dict, ...] = (),
    lanes: list[dict] | tuple[dict, ...] = (),
    *,
    state_dir: Path | None = None,
    wal: bool = True,
    schema: str = _FIXTURE_SCHEMA_SQL,
) -> Path:
    """Create a handoff.db (production-shaped schema) and return its path."""
    state = state_dir if state_dir is not None else root / ".task-state"
    state.mkdir(parents=True, exist_ok=True)
    db_path = state / "handoff.db"
    conn = sqlite3.connect(db_path)
    try:
        if wal:
            conn.execute("PRAGMA journal_mode=WAL")
        else:
            conn.execute("PRAGMA journal_mode=DELETE")
        conn.executescript(schema)
        conn.executemany(
            "INSERT INTO handoff_state (task_ref, objective, status, target_branch, "
            "target_worktree_path, task_plan_path, updated_at) VALUES "
            "(:task_ref, :objective, :status, :target_branch, :target_worktree_path, "
            ":task_plan_path, :updated_at)",
            list(rows),
        )
        if lanes:
            conn.executemany(
                "INSERT INTO worktree_lanes (task_ref, lane_id, status, updated_at, worktree_path, branch) "
                "VALUES (:task_ref, :lane_id, :status, :updated_at, '', '')",
                list(lanes),
            )
        conn.commit()
    finally:
        conn.close()
    return db_path


def _without_handoff_package(monkeypatch: pytest.MonkeyPatch, module) -> None:
    """Simulate the production interpreter, which cannot import the package."""
    real_import = importlib.import_module

    def _blocked(name, *args, **kwargs):
        if name == "workbay_handoff_mcp" or name.startswith("workbay_handoff_mcp."):
            raise ImportError(f"No module named {name!r}")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(module.importlib, "import_module", _blocked)


def _forbid_fallback(monkeypatch: pytest.MonkeyPatch, module) -> None:
    """Fail the arm if the package fallback runs (in-process or bounded worker)."""

    def _in_process():
        raise AssertionError("the handoff-package fallback ran although the DB answered")

    def _bounded(_root, _deadline):
        raise AssertionError("the bounded handoff worker ran although the DB answered")

    monkeypatch.setattr(module, "_load_handoff_exports", _in_process)
    monkeypatch.setattr(module, "_load_bounded_handoff", _bounded)


class _RecordingConnection:
    """Thin proxy over a real sqlite3 connection that logs executed SQL."""

    def __init__(self, inner: sqlite3.Connection, log: list[str]) -> None:
        self._inner = inner
        self._log = log

    def execute(self, sql: str, *args):
        self._log.append(sql)
        return self._inner.execute(sql, *args)

    def close(self) -> None:
        self._inner.close()


def _record_connects(monkeypatch: pytest.MonkeyPatch, module) -> tuple[list[tuple], list[str]]:
    """Spy on the module's sqlite3.connect; returns (connect calls, executed SQL)."""
    calls: list[tuple] = []
    executed: list[str] = []
    real_connect = sqlite3.connect

    def _spy(database, *args, **kwargs):
        calls.append((database, args, kwargs))
        return _RecordingConnection(real_connect(database, *args, **kwargs), executed)

    monkeypatch.setattr(module.sqlite3, "connect", _spy)
    return calls, executed


def _plan(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> list[str]:
    return [str(row[3]) for row in conn.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()]


def _file_fingerprint(path: Path) -> tuple[str, int]:
    return hashlib.sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns


# --- Answers without the handoff package -------------------------------------------


def test_db_answers_without_an_importable_handoff_package(atc, primary, monkeypatch):
    """The production interpreter case: no package, but handoff.db is right there."""
    _seed_db(primary, [_row("internal", primary, branch="feature/wb-hook-latency-01")])
    _without_handoff_package(monkeypatch, atc)

    ctx = atc._load_active_task(primary)

    assert ctx.task_ref == "internal"
    assert ctx.probe_error is None, f"a DB answer is an answer, not a degraded one: {ctx.probe_error!r}"
    assert ctx.target_branch == "feature/wb-hook-latency-01"
    assert ctx.target_worktree == str(primary)
    assert ctx.primary_worktree == str(primary)
    assert ctx.identity_state == "registered"


def test_db_answer_never_reaches_the_handoff_fallback(atc, primary, monkeypatch):
    """Both entry shapes (unbounded and edit-deadline) stop at the DB answer."""
    _seed_db(primary, [_row("internal", primary, plan="docs/plans/0001-x.md")])
    _forbid_fallback(monkeypatch, atc)

    unbounded = atc._load_active_task(primary)
    bounded = atc._load_active_task(primary, edit_deadline=0.5)

    assert unbounded == bounded
    assert unbounded.task_ref == "internal"
    assert unbounded.task_plan_path == "docs/plans/0001-x.md"
    assert unbounded.resolution_note is None


def test_db_path_does_not_import_the_handoff_package(atc, primary, monkeypatch):
    """Structural cost pin: the fast path never imports the package."""
    _seed_db(primary, [_row("internal", primary)])
    imported: list[str] = []
    real_import = importlib.import_module

    def _record(name, *args, **kwargs):
        imported.append(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(atc.importlib, "import_module", _record)

    ctx = atc._load_active_task(primary)

    assert ctx.task_ref == "internal"
    assert "workbay_handoff_mcp" not in imported


# --- Verified clean negative ----------------------------------------------------------


@pytest.mark.parametrize("strict", [False, True], ids=["fallback-default", "fallback-off"])
def test_verified_empty_db_is_a_clean_negative(atc, primary, monkeypatch, strict):
    """Zero live rows is a verified absence: identity_state none, no probe_error."""
    if strict:
        monkeypatch.setenv("WORKBAY_GUARD_AMBIGUITY_FALLBACK", "0")
    _seed_db(primary)
    _forbid_fallback(monkeypatch, atc)

    ctx = atc._load_active_task(primary)

    assert ctx.task_ref is None
    assert ctx.target_worktree is None
    assert ctx.probe_error is None, f"a verified empty DB is not a probe failure: {ctx.probe_error!r}"
    assert ctx.identity_state == "none"
    assert ctx.primary_worktree == str(primary)


def test_done_rows_only_is_a_clean_negative(atc, primary, monkeypatch):
    """The DB is the authority, so ``done`` rows are proof of absence (unlike a
    lagging projection)."""
    _seed_db(primary, [_row("internal", primary, status="done"), _row("internal", None, status="done")])
    _forbid_fallback(monkeypatch, atc)

    ctx = atc._load_active_task(primary)

    assert ctx.task_ref is None
    assert ctx.probe_error is None
    assert ctx.identity_state == "none"


# --- Fall through (None) ---------------------------------------------------------------


def test_missing_db_falls_through_and_is_never_created(atc, primary, monkeypatch):
    """No handoff.db: could-not-determine via the fallback, and nothing created."""
    _without_handoff_package(monkeypatch, atc)

    assert atc._try_load_active_task_from_db(primary) is None
    assert not (primary / ".task-state").exists(), "the read-only probe must not create the state dir"

    ctx = atc._load_active_task(primary)
    assert ctx.task_ref is None
    assert ctx.probe_error == "handoff_unavailable", (
        f"no package and no DB means could-not-determine, got {ctx.probe_error!r}"
    )
    assert not (primary / ".task-state" / "handoff.db").exists()


def test_unbootstrapped_db_falls_through_untouched(atc, primary):
    """A zero-byte file is a valid empty SQLite DB without our tables."""
    state = primary / ".task-state"
    state.mkdir()
    db_path = state / "handoff.db"
    db_path.write_bytes(b"")

    assert atc._try_load_active_task_from_db(primary) is None
    assert db_path.read_bytes() == b"", "the probe must not bootstrap schema"


def test_corrupt_db_falls_through(atc, primary):
    state = primary / ".task-state"
    state.mkdir()
    (state / "handoff.db").write_bytes(b"this is not a sqlite database at all" * 200)

    assert atc._try_load_active_task_from_db(primary) is None


def test_db_path_that_is_a_directory_falls_through(atc, primary):
    (primary / ".task-state" / "handoff.db").mkdir(parents=True)

    assert atc._try_load_active_task_from_db(primary) is None


def test_lane_table_absent_falls_through(atc, primary, monkeypatch):
    """Schema skew under a lane binding is the authoritative probe's to answer."""
    monkeypatch.setenv("WORKBAY_LANE_ID", "lane-x")
    handoff_only = _FIXTURE_SCHEMA_SQL.split("CREATE TABLE worktree_lanes")[0]
    _seed_db(primary, [_row("internal", primary)], schema=handoff_only)

    assert atc._try_load_active_task_from_db(primary) is None


def test_unresolvable_primary_falls_through_not_clean_negative(atc, monkeypatch, tmp_path):
    """Identity degrade must not compose into a clean negative."""
    _seed_db(tmp_path)  # a verified-empty DB that must NOT be consulted
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda _root: None)
    _without_handoff_package(monkeypatch, atc)

    assert atc._try_load_active_task_from_db(tmp_path) is None
    ctx = atc._load_active_task(tmp_path)
    assert ctx.task_ref is None
    assert ctx.probe_error is not None, "could-not-determine must carry a probe_error"


def test_strict_many_live_rows_without_worktree_match_fall_through(atc, primary, monkeypatch):
    here = primary.parent / "unknown-worktree"
    here.mkdir()
    monkeypatch.chdir(here)
    monkeypatch.setenv("WORKBAY_GUARD_AMBIGUITY_FALLBACK", "0")
    _seed_db(primary, [_row("internal", "/elsewhere/repo-a"), _row("internal", "/elsewhere/repo-b")])
    _without_handoff_package(monkeypatch, atc)

    assert atc._try_load_active_task_from_db(here) is None
    ctx = atc._load_active_task(here)
    assert ctx.task_ref is None, "naming one of the unrelated tasks would be a fabricated answer"
    assert ctx.probe_error == "handoff_unavailable"


def test_strict_rows_for_one_worktree_fall_through(atc, primary, monkeypatch):
    monkeypatch.chdir(primary)
    monkeypatch.setenv("WORKBAY_GUARD_AMBIGUITY_FALLBACK", "0")
    _seed_db(primary, [_row("TASK-A", primary), _row("TASK-B", primary)])

    assert atc._try_load_active_task_from_db(primary) is None


# --- Read-only contract and query plan -------------------------------------------------


def test_probe_opens_read_only_uri_and_sets_query_only(atc, primary, monkeypatch):
    _seed_db(primary, [_row("internal", primary)])
    calls, executed = _record_connects(monkeypatch, atc)

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal"
    assert len(calls) == 1
    database, args, kwargs = calls[0]
    assert database == f"{(primary / '.task-state' / 'handoff.db').resolve().as_uri()}?mode=ro"
    assert kwargs.get("uri") is True
    assert kwargs.get("timeout") == 1.0
    assert not args
    assert executed[0] == "PRAGMA query_only=ON", f"query_only must precede any read; executed={executed!r}"


@pytest.mark.parametrize("wal", [True, False], ids=["wal", "rollback-journal"])
def test_probe_never_writes_the_db(atc, primary, wal):
    db_path = _seed_db(primary, [_row("internal", primary)], wal=wal)
    before = _file_fingerprint(db_path)

    assert atc._try_load_active_task_from_db(primary) is not None
    assert atc._try_load_active_task_from_db(primary.parent) is not None

    assert _file_fingerprint(db_path) == before, "handoff.db bytes or mtime changed under a read-only probe"


def test_query_plan_hits_partial_indexes(atc, primary):
    """PERF-08: the live-row read is a SEARCH on the partial index, never a SCAN."""
    db_path = _seed_db(primary)
    conn = sqlite3.connect(db_path)
    try:
        active = _plan(conn, atc._ACTIVE_ROWS_SQL)
        lanes = _plan(conn, atc._LANE_TASK_REFS_SQL, ("lane-x",))
    finally:
        conn.close()

    assert any("idx_handoff_state_active_status" in step for step in active), active
    assert not any(step.startswith("SCAN handoff_state") for step in active), active
    assert not any(step == "SCAN worktree_lanes" for step in lanes), lanes


def test_query_plan_on_package_schema(atc, primary, monkeypatch):
    """Same planner invariant against the real handoff bootstrap, when available."""
    monkeypatch.setenv("WORKBAY_HANDOFF_EMBEDDINGS_DISABLED", "1")
    shared_schema = pytest.importorskip("workbay_handoff_mcp.shared_schema")
    db_path = primary / "package-handoff.db"
    conn = shared_schema.connect_handoff_db(db_path)
    try:
        shared_schema._bootstrap_handoff_schema(conn)
        conn.commit()
        active = _plan(conn, atc._ACTIVE_ROWS_SQL)
        lanes = _plan(conn, atc._LANE_TASK_REFS_SQL, ("lane-x",))
    finally:
        conn.close()

    assert any("idx_handoff_state_active_status" in step for step in active), active
    assert not any(step.startswith("SCAN handoff_state") for step in active), active
    assert not any(step == "SCAN worktree_lanes" for step in lanes), lanes


def test_sql_literals_pin_package_status_sets(atc, monkeypatch):
    """The SQL literals must equal the package's live / terminal-lane sets."""
    monkeypatch.setenv("WORKBAY_HANDOFF_EMBEDDINGS_DISABLED", "1")
    primitives = pytest.importorskip("workbay_handoff_mcp.shared_primitives")
    enums = pytest.importorskip("workbay_handoff_mcp.enums")

    live_sql = ", ".join(f"'{status}'" for status in atc._LIVE_ACTIVE_STATUSES)
    assert atc._LIVE_ACTIVE_STATUSES == primitives.LIVE_ACTIVE_STATUSES
    assert f"status IN ({live_sql})" in atc._ACTIVE_ROWS_SQL
    assert "status != 'done'" in atc._ACTIVE_ROWS_SQL
    terminal_sql = ", ".join(f"'{status}'" for status in sorted(enums.TERMINAL_LANE_STATUSES))
    assert f"status NOT IN ({terminal_sql})" in atc._LANE_TASK_REFS_SQL


# --- Lock contention ------------------------------------------------------------------


def test_lock_contention_is_fail_closed_without_fallback(atc, primary, monkeypatch):
    """NDM-02: a locked DB answers handoff_probe_locked; the import never runs."""
    db_path = _seed_db(primary, [_row("internal", primary)], wal=False)
    monkeypatch.setattr(atc, "_DB_PROBE_TIMEOUT_S", 0.05)
    _forbid_fallback(monkeypatch, atc)
    writer = sqlite3.connect(db_path, isolation_level=None)
    try:
        writer.execute("BEGIN EXCLUSIVE")
        unbounded = atc._load_active_task(primary)
        bounded = atc._load_active_task(primary, edit_deadline=0.5)
    finally:
        writer.execute("ROLLBACK")
        writer.close()

    for ctx in (unbounded, bounded):
        assert ctx.probe_error == "handoff_probe_locked", ctx
        assert ctx.task_ref is None
        assert ctx.identity_state == "unknown", "contention is could-not-determine, not absence"
        assert ctx.primary_worktree == str(primary)


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (sqlite3.OperationalError("database is locked"), True),
        (sqlite3.OperationalError("database table is locked: handoff_state"), True),
        (sqlite3.OperationalError("database is busy"), True),
        (sqlite3.OperationalError("no such table: handoff_state"), False),
        (sqlite3.DatabaseError("file is not a database"), False),
        (ValueError("locked"), False),
    ],
)
def test_lock_classifier(atc, exc, expected):
    assert atc._is_sqlite_lock_contention(exc) is expected


# --- Unexpected reader errors [API-09] -------------------------------------------------


def _raise_from(exc: BaseException):
    def _raiser(*_args, **_kwargs):
        raise exc

    return _raiser


_NON_LOCK_ERRORS = [
    # The 3.9 failure itself: zip() takes no keyword arguments before 3.10.
    pytest.param(TypeError("zip() takes no keyword arguments"), id="type-error"),
    pytest.param(AttributeError("'NoneType' object has no attribute 'description'"), id="attribute-error"),
    pytest.param(KeyError("task_ref"), id="key-error"),
    pytest.param(OSError("disk I/O error"), id="os-error"),
    pytest.param(sqlite3.OperationalError("no such table: handoff_state"), id="sqlite-schema-skew"),
    pytest.param(sqlite3.DatabaseError("file is not a database"), id="sqlite-corrupt"),
]


@pytest.mark.parametrize("stage", ["_read_live_rows", "_select_live_row"])
@pytest.mark.parametrize("exc", _NON_LOCK_ERRORS)
def test_unexpected_non_lock_error_falls_through_to_none(atc, primary, monkeypatch, stage, exc):
    """A reader or selection failure is could-not-determine, never a crash.

    Under the 3.9 floor ``zip(..., strict=True)`` raised TypeError on every
    read. It escaped the fast path and crashed the fail-closed drift guard,
    whose call site only classifies ValueError [API-09].
    """
    _seed_db(primary, [_row("internal", primary)])
    monkeypatch.setattr(atc, stage, _raise_from(exc))

    assert atc._try_load_active_task_from_db(primary) is None


@pytest.mark.parametrize("edit_deadline", [None, 0.5], ids=["unbounded", "edit-deadline"])
def test_unexpected_reader_error_reaches_the_authoritative_probe(atc, primary, monkeypatch, edit_deadline):
    """The guard's entry point gets the authoritative answer, not the TypeError."""
    _seed_db(primary, [_row("internal", primary)])
    monkeypatch.setattr(atc, "_read_live_rows", _raise_from(TypeError("zip() takes no keyword arguments")))
    authoritative = atc._empty_context(str(primary), probe_error="handoff_unavailable")
    calls: list[tuple[str, Path]] = []

    def _in_process(root):
        calls.append(("in-process", root))
        return authoritative

    def _bounded(root, _deadline):
        calls.append(("bounded", root))
        return authoritative

    monkeypatch.setattr(atc, "_load_active_task_via_handoff", _in_process)
    monkeypatch.setattr(atc, "_load_bounded_handoff", _bounded)

    ctx = atc._load_active_task(primary, edit_deadline=edit_deadline)

    assert ctx is authoritative
    assert calls == [("in-process" if edit_deadline is None else "bounded", primary)]


@pytest.mark.parametrize(
    "message",
    ["database is locked", "database table is locked: handoff_state", "database is busy"],
)
def test_lock_error_from_reader_still_fails_fast(atc, primary, monkeypatch, message):
    """The widened handler must not turn contention into a fallthrough [NDM-02]."""
    _seed_db(primary, [_row("internal", primary)])
    monkeypatch.setattr(atc, "_read_live_rows", _raise_from(sqlite3.OperationalError(message)))
    _forbid_fallback(monkeypatch, atc)

    direct = atc._try_load_active_task_from_db(primary)
    unbounded = atc._load_active_task(primary)
    bounded = atc._load_active_task(primary, edit_deadline=0.5)

    for ctx in (direct, unbounded, bounded):
        assert ctx is not None
        assert ctx.probe_error == "handoff_probe_locked", ctx
        assert ctx.task_ref is None
        assert ctx.identity_state == "unknown"
        assert ctx.primary_worktree == str(primary)


def test_reader_answers_under_py39_zip_semantics(atc, primary, monkeypatch):
    """Runtime twin of the AST floor check: ``zip`` that rejects keywords, as on 3.9."""
    _seed_db(primary, [_row("internal", primary, branch="feature/wb-db-01")])
    builtin_zip = zip

    def _zip_py39(*iterables, **kwargs):
        if kwargs:
            raise TypeError("zip() takes no keyword arguments")
        return builtin_zip(*iterables)

    # A module global shadows the builtin for every lookup inside the module.
    monkeypatch.setattr(atc, "zip", _zip_py39, raising=False)
    _forbid_fallback(monkeypatch, atc)

    ctx = atc._load_active_task(primary)

    assert ctx.task_ref == "internal", "the DB must answer, not fall through, on 3.9"
    assert ctx.target_branch == "feature/wb-db-01"
    assert ctx.probe_error is None


# --- Database location ----------------------------------------------------------------


def test_state_dir_env_absolute_is_honored(atc, primary, monkeypatch, tmp_path):
    _seed_db(primary, [_row("internal", primary)])
    elsewhere = tmp_path / "hermetic-state"
    _seed_db(primary, [_row("internal", primary)], state_dir=elsewhere)
    monkeypatch.setenv("WORKBAY_HANDOFF_STATE_DIR", str(elsewhere))

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal"


def test_state_dir_env_relative_anchors_at_primary(atc, primary, monkeypatch):
    _seed_db(primary, [_row("internal", primary)], state_dir=primary / "custom-state")
    monkeypatch.setenv("WORKBAY_HANDOFF_STATE_DIR", "custom-state")

    ctx = atc._try_load_active_task_from_db(primary.parent)

    assert ctx is not None
    assert ctx.task_ref == "internal"


def test_state_dir_env_blank_is_unset(atc, primary, monkeypatch):
    _seed_db(primary, [_row("internal", primary)])
    monkeypatch.setenv("WORKBAY_HANDOFF_STATE_DIR", "   ")

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal"


def test_state_dir_env_without_db_falls_through(atc, primary, monkeypatch, tmp_path):
    """An override naming an absent DB must not silently read the default one."""
    _seed_db(primary, [_row("internal", primary)])
    empty = tmp_path / "empty-state"
    empty.mkdir()
    monkeypatch.setenv("WORKBAY_HANDOFF_STATE_DIR", str(empty))

    assert atc._try_load_active_task_from_db(primary) is None
    assert not (empty / "handoff.db").exists()


# --- Selection ------------------------------------------------------------------------


@pytest.mark.parametrize("status", ["in_progress", "review", "blocked"])
def test_single_live_row_answers_for_any_worktree(atc, primary, status):
    """One live row resolves wherever it points, so drift can still engage."""
    task_worktree = primary.parent / "task-worktree"
    task_worktree.mkdir()
    mismatched = primary.parent / "mismatched-worktree"
    mismatched.mkdir()
    _seed_db(
        primary,
        [
            _row("internal", task_worktree, status=status, branch="feature/wb-live-status"),
            _row("internal", mismatched, status="done"),
        ],
    )

    ctx = atc._try_load_active_task_from_db(mismatched)

    assert ctx is not None
    assert ctx.task_ref == "internal", f"status={status!r} is live"
    assert ctx.probe_error is None
    assert ctx.target_worktree == str(task_worktree)
    assert ctx.target_branch == "feature/wb-live-status"
    want_target = atc._canonical_target_worktree(ctx.target_worktree)
    assert want_target == str(task_worktree.resolve(strict=False))
    assert want_target != str(mismatched.resolve(strict=False)), "drift needs a distinct target to deny"


def test_matching_worktree_wins_among_many_live_rows(atc, primary, monkeypatch):
    """Several live rows: the row naming this worktree resolves, unambiguously."""
    here = primary.parent / "repo-wb-hook-latency-01"
    here.mkdir()
    monkeypatch.chdir(here)
    _seed_db(
        primary,
        [
            _row("internal", "/elsewhere/repo-a", updated_at="2026-12-03 00:00:00"),
            _row("internal", "/elsewhere/repo-b", status="review"),
            _row("internal", here, updated_at="2026-11-01 00:00:00"),
            _row("internal", "/elsewhere/repo-c", status="blocked"),
        ],
    )

    ctx = atc._try_load_active_task_from_db(here)

    assert ctx is not None
    assert ctx.task_ref == "internal", "must match target_worktree_path, not recency"
    assert ctx.probe_error is None
    # Parity with the handoff resolver: a unique exact worktree match carries
    # no tiebreak note, so the drift guard enforces instead of falling back.
    assert ctx.resolution_note is None


def test_worktree_match_is_independent_of_ambiguity_kill_switch(atc, primary, monkeypatch):
    here = primary.parent / "feature"
    here.mkdir()
    monkeypatch.chdir(here)
    _seed_db(primary, [_row("internal", here), _row("internal", "/elsewhere/other")])
    monkeypatch.setenv("WORKBAY_GUARD_AMBIGUITY_FALLBACK", "0")

    ctx = atc._try_load_active_task_from_db(here)

    assert ctx is not None
    assert ctx.task_ref == "internal"
    assert ctx.resolution_note is None


def test_worktree_match_canonicalizes_stored_path(atc, primary, monkeypatch):
    """Canonicalization happens in Python (symlinks, ``..``), not in SQL."""
    real = primary.parent / "real-worktree"
    real.mkdir()
    link = primary.parent / "linked-name"
    link.symlink_to(real, target_is_directory=True)
    _seed_db(
        primary,
        [
            _row("internal", link),
            _row("internal", primary.parent / "real-worktree" / ".." / "other-worktree"),
        ],
    )

    other = primary.parent / "other-worktree"
    other.mkdir()
    monkeypatch.chdir(real)
    via_symlink = atc._try_load_active_task_from_db(real)
    monkeypatch.chdir(other)
    via_dotdot = atc._try_load_active_task_from_db(other)

    assert via_symlink is not None
    assert via_symlink.task_ref == "internal"
    assert via_symlink.target_worktree == str(link), "the stored value is reported as stored"
    assert via_dotdot is not None
    assert via_dotdot.task_ref == "internal"


def test_unresolvable_stored_path_is_skipped_not_fatal(atc, primary, monkeypatch):
    """An expanduser RuntimeError on one row must not abort the scan [CON-11]."""
    _seed_db(primary, [_row("internal", "~nosuchuser1234/x"), _row("internal", primary)])
    real_expanduser = Path.expanduser

    def _expanduser(self):
        if str(self).startswith("~nosuchuser"):
            raise RuntimeError("Could not determine home directory")
        return real_expanduser(self)

    monkeypatch.setattr(Path, "expanduser", _expanduser)

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal"


def test_canonical_target_worktree_expanduser_runtime_error_returns_none(atc, monkeypatch):
    """The canonicalizer itself degrades to None on an unresolvable ``~``."""

    def _raise_expanduser(self):
        raise RuntimeError("Could not determine home directory")

    monkeypatch.setattr(Path, "expanduser", _raise_expanduser)
    assert atc._canonical_target_worktree("~/anything") is None
    assert atc._canonical_target_worktree("~nosuchuser/path") is None


@pytest.mark.parametrize(
    "case",
    ["exact", "prefix", "main-maint", "all-maint", "tiebreak", "no-match", "strict", "pinned", "lane"],
)
def test_ledger_selection_matches_package_hook_resolver(atc, primary, monkeypatch, case):
    """Check the actual package probe and forbid it on the bounded fast path.

    The package resolver anchors its workspace tier on the process directory,
    so the parity holds where the supplied workspace is that directory. The
    fast path anchors on the supplied workspace alone (see
    ``test_supplied_workspace_not_process_directory_selects_the_row``).
    """
    schema = pytest.importorskip("workbay_handoff_mcp.shared_schema")
    write_context = pytest.importorskip("workbay_handoff_mcp.shared_write_context")
    monkeypatch.setenv("WORKBAY_HANDOFF_EMBEDDINGS_DISABLED", "1")
    here = primary.parent / "feature"
    nested = here / "src"
    nested.mkdir(parents=True)
    cwd = nested if case == "prefix" else here
    if case in {"main-maint", "all-maint", "tiebreak", "strict", "pinned", "lane"}:
        cwd = primary
    monkeypatch.chdir(cwd)

    primary_row = _row("internal", primary, status="review", updated_at="2026-12-09")
    feature_row = _row("internal", f" {here} ", status="review")
    maint_row = _row("internal", primary, branch=" main ", status="review", updated_at="2026-12-15")
    # NB: ambiguous candidates use stripped timestamps. Equal timestamps
    # then choose the lexicographically greatest task_ref.
    same_a = _row("TASK-A", primary, status="review", updated_at=" 2026-12-07 ")
    same_b = _row("TASK-B", primary, status="review", updated_at="2026-12-07")
    other = _row("TASK-NEWER", here, status="review", updated_at="2026-12-31")
    choices = {
        "exact": ([primary_row, feature_row], "internal", False),
        "prefix": ([primary_row, feature_row], "internal", False),
        "main-maint": ([maint_row, primary_row], "internal", False),
        "all-maint": ([maint_row, _row("internal", primary, branch="master")], "internal", True),
        "tiebreak": ([same_a, same_b, other], "TASK-B", True),
        "no-match": (
            [_row("TASK-OTHER", "/elsewhere", status="review"), _row("TASK-NEWER", None, status="review")],
            "TASK-OTHER",
            True,
        ),
        "strict": ([same_a, same_b], None, False),
        "pinned": ([same_a, same_b, other], "TASK-NEWER", False),
        "lane": ([same_a, same_b, other], "TASK-A", False),
    }
    rows, expected_ref, expect_note = choices[case]
    lanes = []
    if case in {"strict", "all-maint"}:
        monkeypatch.setenv("WORKBAY_GUARD_AMBIGUITY_FALLBACK", " Off ")
    if case in {"pinned", "lane"}:
        monkeypatch.setenv("WORKBAY_HANDOFF_ACTIVE_TASK", " TASK-NEWER ")
    if case == "lane":
        monkeypatch.setenv("WORKBAY_LANE_ID", " my-lane ")
        lanes = [
            _lane("TASK-A", "my-lane"),
            _lane("TASK-B", "my-lane", status="merged", updated_at="2026-12-31"),
        ]
    _seed_db(primary, rows, lanes, schema=schema.HANDOFF_SCHEMA_SQL)

    if expected_ref is None:
        with pytest.raises(write_context.AmbiguousWorkspaceContextError):
            copy_context().run(atc._load_active_task_via_handoff, primary)
        assert atc._try_load_active_task_from_db(cwd, accept_tiebreak=True) is None
        return
    authoritative = copy_context().run(atc._load_active_task_via_handoff, primary)
    assert authoritative.task_ref == expected_ref
    assert authoritative.identity_state == "registered"
    assert (authoritative.resolution_note is not None) == expect_note
    if expect_note:
        assert atc._try_load_active_task_from_db(cwd) is None, "the DB-only advisory needs a confident task"
    _forbid_fallback(monkeypatch, atc)

    fast = atc._load_active_task(cwd, edit_deadline=1.0)

    assert fast == authoritative


# --- Supplied workspace, not the process directory [SECD-03] -------------------------


def _workspace_entry_forms(atc, workspace):
    """Every entry the guards use, keyed by name; the package fallback is forbidden."""
    return {
        "fast-path": atc._try_load_active_task_from_db(workspace),
        "unbounded": atc._load_active_task(workspace),
        "edit-deadline": atc._load_active_task(workspace, edit_deadline=1.0),
    }


def _primary_and_feature(primary):
    feature = primary.parent / "feature"
    (feature / "src").mkdir(parents=True)
    return feature


@pytest.mark.parametrize("direction", ["process-in-primary", "process-in-feature"])
def test_supplied_workspace_not_process_directory_selects_the_row(atc, primary, monkeypatch, direction):
    """The caller's workspace picks the row; the hook's own directory cannot substitute one.

    A hook process started in the primary checkout used to answer with the
    primary's task for a command from the feature worktree, so a write from
    that shell into the primary checkout was allowed instead of blocked.
    """
    feature = _primary_and_feature(primary)
    # The process directory's row is the newest, so neither recency nor the
    # process directory may decide.
    _seed_db(
        primary,
        [
            _row(
                "internal",
                primary,
                updated_at="2026-12-09 00:00:00" if direction == "process-in-feature" else "2026-12-31 00:00:00",
            ),
            _row(
                "internal",
                feature,
                updated_at="2026-12-31 00:00:00" if direction == "process-in-feature" else "2026-12-09 00:00:00",
            ),
        ],
    )
    _forbid_fallback(monkeypatch, atc)
    if direction == "process-in-primary":
        monkeypatch.chdir(primary)
        workspace, expected = feature, "internal"
    else:
        monkeypatch.chdir(feature)
        workspace, expected = primary, "internal"

    for form, ctx in _workspace_entry_forms(atc, workspace).items():
        assert ctx is not None, form
        assert ctx.task_ref == expected, f"{form}: the process directory chose {ctx.task_ref}"
        assert ctx.resolution_note is None, form


def test_subdirectory_workspace_resolves_its_containing_worktree(atc, primary, monkeypatch):
    feature = _primary_and_feature(primary)
    _seed_db(
        primary,
        [_row("internal", primary, updated_at="2026-12-31 00:00:00"), _row("internal", feature)],
    )
    _forbid_fallback(monkeypatch, atc)
    monkeypatch.chdir(primary)

    for form, ctx in _workspace_entry_forms(atc, feature / "src").items():
        assert ctx is not None, form
        assert ctx.task_ref == "internal", form


def test_unregistered_workspace_does_not_borrow_the_process_directory_row(atc, primary, monkeypatch):
    """A workspace that matches no row gets the answer it gets as the process directory."""
    feature = _primary_and_feature(primary)
    unregistered = primary.parent / "unregistered"
    unregistered.mkdir()
    _seed_db(
        primary,
        [
            _row("internal", feature, updated_at="2026-12-01 00:00:00"),
            _row("internal", "/elsewhere/repo", updated_at="2026-12-31 00:00:00"),
        ],
    )
    _forbid_fallback(monkeypatch, atc)

    monkeypatch.chdir(unregistered)
    at_home = atc._try_load_active_task_from_db(unregistered, accept_tiebreak=True)
    monkeypatch.chdir(feature)
    borrowed = atc._try_load_active_task_from_db(unregistered, accept_tiebreak=True)

    assert atc._try_load_active_task_from_db(unregistered) is None, "no confident row for this workspace"
    assert borrowed == at_home
    assert borrowed is not None and borrowed.task_ref == "internal", "the annotated tiebreak, not the cwd row"
    assert borrowed.resolution_note is not None
    assert atc._load_active_task(unregistered, edit_deadline=1.0) == at_home


def test_answer_is_stable_when_the_process_directory_changes_between_reads(atc, primary, monkeypatch):
    feature = _primary_and_feature(primary)
    _seed_db(primary, [_row("internal", primary), _row("internal", feature)])
    _forbid_fallback(monkeypatch, atc)

    for workspace in (primary, feature, feature / "src"):
        monkeypatch.chdir(primary)
        first = _workspace_entry_forms(atc, workspace)
        monkeypatch.chdir(feature)
        second = _workspace_entry_forms(atc, workspace)
        assert first == second, f"workspace={workspace}"


def test_concurrent_callers_for_different_workspaces(atc, primary, monkeypatch):
    """Three callers at once, while another thread keeps moving the process directory."""
    feature = _primary_and_feature(primary)
    other = primary.parent / "other"
    other.mkdir()
    _seed_db(primary, [_row("internal", primary), _row("internal", feature), _row("internal", other)])
    _forbid_fallback(monkeypatch, atc)
    monkeypatch.chdir(primary)
    expected = {primary: "internal", feature: "internal", other: "internal"}
    stop = threading.Event()
    barrier = threading.Barrier(len(expected) + 1)

    def wander() -> None:
        barrier.wait(timeout=10)
        directories = (primary, feature, other)
        index = 0
        while not stop.is_set():
            os.chdir(directories[index % len(directories)])
            index += 1

    def resolve(workspace: Path) -> list[str | None]:
        barrier.wait(timeout=10)
        answers = []
        for _ in range(25):
            for form, ctx in _workspace_entry_forms(atc, workspace).items():
                answers.append(f"{form}:{None if ctx is None else ctx.task_ref}")
        return answers

    wanderer = threading.Thread(target=wander, daemon=True)
    wanderer.start()
    try:
        with ThreadPoolExecutor(max_workers=len(expected)) as pool:
            results = {workspace: pool.submit(resolve, workspace) for workspace in expected}
            answers = {workspace: future.result(timeout=60) for workspace, future in results.items()}
    finally:
        stop.set()
        wanderer.join(timeout=10)

    for workspace, ref in expected.items():
        assert set(answers[workspace]) == {f"{form}:{ref}" for form in ("fast-path", "unbounded", "edit-deadline")}


def test_in_process_package_answer_cannot_follow_the_process_directory(atc, primary, monkeypatch):
    """The unbounded fallback: the package breaks a workspace tie by ``os.getcwd()``.

    Two live rows share the feature worktree, so the unbounded fast path
    defers to the package. Run from the primary checkout, the package names
    the primary's row; the workspace-anchored tiebreak must replace it.
    """
    feature = _primary_and_feature(primary)
    _seed_db(
        primary,
        [
            _row("internal", primary, updated_at="2026-12-31 00:00:00"),
            _row("internal", feature, updated_at="2026-12-01 00:00:00"),
            _row("internal", feature, updated_at="2026-12-02 00:00:00"),
        ],
    )
    cwd_answer = atc.ActiveTaskContext(
        task_ref="internal",
        target_worktree=str(primary),
        target_branch="feature/wb-primary",
        primary_worktree=str(primary),
        identity_state="registered",
    )
    monkeypatch.setattr(atc, "_load_active_task_via_handoff", lambda _root: cwd_answer)

    monkeypatch.chdir(primary)
    assert atc._try_load_active_task_from_db(feature) is None, "the unbounded fast path must defer"
    ctx = atc._load_active_task(feature)
    assert ctx.task_ref == "internal"
    assert ctx.resolution_note is not None
    assert ctx == atc._load_active_task(feature, edit_deadline=1.0)

    # Where the workspace is the process directory the package answer stands.
    monkeypatch.chdir(feature)
    assert atc._load_active_task(feature) is cwd_answer


def test_bounded_worker_runs_in_the_supplied_workspace(atc, primary, monkeypatch):
    """The cold worker's package resolver tiers on its own cwd, so that is the workspace."""
    feature = _primary_and_feature(primary)
    monkeypatch.chdir(primary)
    seen = {}

    class _Worker:
        pid = 0
        returncode = 0

        def __init__(self, argv, **kwargs):
            seen["argv"] = argv
            seen["cwd"] = kwargs.get("cwd")

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

        def communicate(self, timeout=None):
            seen["timeout"] = timeout
            return json.dumps(
                {
                    "context": {
                        "task_ref": None,
                        "target_worktree": None,
                        "target_branch": None,
                        "primary_worktree": str(primary),
                    }
                }
            ), None

    monkeypatch.setattr(atc.subprocess, "Popen", _Worker)

    atc._load_bounded_handoff(feature / "src", 0.5)

    assert seen["cwd"] == str(feature / "src")
    assert seen["argv"][-1] == str(feature / "src")
    assert seen["timeout"] == 0.5


def test_maint_demotion_that_depends_on_git_falls_through(atc, primary, monkeypatch):
    monkeypatch.chdir(primary)
    _seed_db(primary, [_row("internal", primary, branch="origin/trunk"), _row("internal", primary)])

    assert atc._try_load_active_task_from_db(primary, accept_tiebreak=True) is None


# --- Env-bound identity ---------------------------------------------------------------


def test_active_task_pin_selects_the_pinned_live_row(atc, primary, monkeypatch):
    here = primary.parent / "feature"
    here.mkdir()
    _seed_db(primary, [_row("internal", here), _row("internal", "/elsewhere/pinned")])
    monkeypatch.setenv("WORKBAY_HANDOFF_ACTIVE_TASK", " internal ")

    ctx = atc._try_load_active_task_from_db(here)

    assert ctx is not None
    assert ctx.task_ref == "internal", "the env pin outranks the worktree match"
    assert ctx.target_worktree == "/elsewhere/pinned"


@pytest.mark.parametrize("pinned", ["internal", "internal"])
def test_active_task_pin_without_a_live_row_falls_through(atc, primary, monkeypatch, pinned):
    """The authoritative resolver raises for these pins; let it classify them."""
    _seed_db(primary, [_row("internal", primary), _row("internal", primary, status="done")])
    monkeypatch.setenv("WORKBAY_HANDOFF_ACTIVE_TASK", pinned)

    assert atc._try_load_active_task_from_db(primary) is None


def test_lane_id_binds_through_worktree_lanes(atc, primary, monkeypatch):
    here = primary.parent / "feature"
    here.mkdir()
    _seed_db(
        primary,
        [_row("internal", here), _row("internal", "/elsewhere/lane")],
        [_lane("internal", "lane-fix-hooklat")],
    )
    monkeypatch.setenv("WORKBAY_LANE_ID", "lane-fix-hooklat")

    ctx = atc._try_load_active_task_from_db(here)

    assert ctx is not None
    assert ctx.task_ref == "internal", "the lane binding outranks the worktree match"


def test_lane_binding_takes_newest_lane_with_a_live_task(atc, primary, monkeypatch):
    _seed_db(
        primary,
        [
            _row("internal", "/elsewhere/old"),
            _row("internal", "/elsewhere/new"),
            _row("internal", "/elsewhere/done", status="done"),
        ],
        [
            _lane("internal", "shared-lane", updated_at="2026-12-01 00:00:00"),
            _lane("internal", "shared-lane", updated_at="2026-12-02 00:00:00"),
            _lane("internal", "shared-lane", updated_at="2026-12-03 00:00:00"),
        ],
    )
    monkeypatch.setenv("WORKBAY_LANE_ID", "shared-lane")

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal", "newest lane whose task is live (a done task never binds)"


@pytest.mark.parametrize("lane_status", ["closed", "closed_stale", "merged"])
def test_terminal_lane_does_not_bind(atc, primary, monkeypatch, lane_status):
    here = primary.parent / "feature"
    here.mkdir()
    monkeypatch.chdir(here)
    _seed_db(
        primary,
        [_row("internal", here), _row("internal", "/elsewhere/lane")],
        [_lane("internal", "lane-x", status=lane_status)],
    )
    monkeypatch.setenv("WORKBAY_LANE_ID", "lane-x")

    ctx = atc._try_load_active_task_from_db(here)

    assert ctx is not None
    assert ctx.task_ref == "internal", "an ended lane falls through to worktree resolution"


def test_lane_binding_beats_active_task_pin(atc, primary, monkeypatch):
    _seed_db(
        primary,
        [_row("internal", "/elsewhere/pinned"), _row("internal", "/elsewhere/lane")],
        [_lane("internal", "lane-x")],
    )
    monkeypatch.setenv("WORKBAY_LANE_ID", "lane-x")
    monkeypatch.setenv("WORKBAY_HANDOFF_ACTIVE_TASK", "internal")

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal"


def test_stale_lane_id_falls_back_to_the_pin(atc, primary, monkeypatch):
    _seed_db(primary, [_row("internal", "/elsewhere/pinned"), _row("internal", "/elsewhere/other")])
    monkeypatch.setenv("WORKBAY_LANE_ID", "lane-that-does-not-exist")
    monkeypatch.setenv("WORKBAY_HANDOFF_ACTIVE_TASK", "internal")

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal"


def test_lane_lookup_reuses_the_read_only_connection(atc, primary, monkeypatch):
    _seed_db(primary, [_row("internal", primary)], [_lane("internal", "lane-x")])
    monkeypatch.setenv("WORKBAY_LANE_ID", "lane-x")
    calls, executed = _record_connects(monkeypatch, atc)

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal"
    assert len(calls) == 1, "the lane lookup must not open a second connection"
    assert calls[0][0].endswith("?mode=ro")
    assert executed == ["PRAGMA query_only=ON", "BEGIN", atc._ACTIVE_ROWS_SQL, atc._LANE_TASK_REFS_SQL]


def test_blank_lane_id_skips_the_lane_lookup(atc, primary, monkeypatch):
    _seed_db(primary, [_row("internal", primary)])
    monkeypatch.setenv("WORKBAY_LANE_ID", "   ")
    _calls, executed = _record_connects(monkeypatch, atc)

    ctx = atc._try_load_active_task_from_db(primary)

    assert ctx is not None
    assert ctx.task_ref == "internal"
    assert atc._LANE_TASK_REFS_SQL not in executed


# --- Removed snapshot surface ---------------------------------------------------------


def test_snapshot_helpers_are_gone(atc):
    for name in _REMOVED_SNAPSHOT_SURFACE:
        assert not hasattr(atc, name), f"{name} belongs to the retired CURRENT_TASK.json fast path"
    # guard-bash-lifecycle-primitives.py imports the authoritative probe.
    assert callable(atc._load_active_task_via_handoff)
    assert callable(atc._try_load_active_task_from_db)


def test_current_task_json_is_not_consulted(atc, primary):
    """A CURRENT_TASK.json naming a task is not evidence; the DB is."""
    (primary / "CURRENT_TASK.json").write_text(
        json.dumps(
            {
                "schema_version": 2,
                "shape": "single",
                "active": _row("internal", primary),
            }
        ),
        encoding="utf-8",
    )

    assert atc._try_load_active_task_from_db(primary) is None

    _seed_db(primary, [_row("internal", primary)])
    ctx = atc._try_load_active_task_from_db(primary)
    assert ctx is not None
    assert ctx.task_ref == "internal"


def test_git_primary_timeout_token_absent_from_module_source(atc) -> None:
    """Dead-token control: primary resolution is pure FS [OBS-08]."""
    source = Path(atc.__file__).read_text(encoding="utf-8")
    assert "git_primary_timeout" not in source
    assert "_SNAPSHOT_PRIMARY_TIMEOUT_S" not in source


def test_fixture_schema_matches_package_partial_indexes(monkeypatch):
    """Keep the local DDL mirror honest against the package definitions."""
    monkeypatch.setenv("WORKBAY_HANDOFF_EMBEDDINGS_DISABLED", "1")
    shared_schema = pytest.importorskip("workbay_handoff_mcp.shared_schema")

    def _normalized(sql: str) -> str:
        return " ".join(sql.replace("IF NOT EXISTS ", "").split())

    fixture = _normalized(_FIXTURE_SCHEMA_SQL)
    assert _normalized(shared_schema._HANDOFF_STATE_ACTIVE_STATUS_INDEX_SQL) in fixture
    assert _normalized(shared_schema._WORKTREE_LANES_ACTIVE_STATUS_INDEX_SQL) in fixture
    assert shared_schema.HANDOFF_STATE_ACTIVE_STATUS_INDEX == "idx_handoff_state_active_status"


# --- Python 3.9 floor [API-09][TEST-15] ------------------------------------------------

# Hooks start under bare ``python3`` with a 3.9 floor (the _launch_python.sh
# startup probe, _run_guard._MIN_LAUNCH_PYTHON); macOS ships 3.9. A 3.10+
# construct here raises TypeError / SyntaxError / ImportError at hook time,
# which a fail-closed guard turns into a block. _worktree_identity.py is the
# fast path's import closure: a SyntaxError there escapes the ImportError
# guard in _primary_workspace_root.
_PY39_FLOOR_SOURCES = ("_active_task_context.py", "advise-worktree-cd.py", "_worktree_identity.py", "_protocol.py")

# Grammar the 3.9 parser lacks. ast.parse(feature_version=...) is documented as
# best-effort, so these node types are also rejected directly.
_POST_39_NODE_TYPES = tuple(
    node_type
    for node_type in (
        getattr(ast, name, None) for name in ("Match", "TryStar", "TypeAlias", "TypeVar", "ParamSpec", "TypeVarTuple")
    )
    if node_type is not None
)
# Keywords added after 3.9 to callables that exist on 3.9: they parse and import
# fine and only raise TypeError when the call runs.
_POST_39_CALL_KEYWORDS = {
    "zip": frozenset({"strict"}),
    "bisect": frozenset({"key"}),
    "bisect_left": frozenset({"key"}),
    "bisect_right": frozenset({"key"}),
    "insort": frozenset({"key"}),
    "insort_left": frozenset({"key"}),
    "insort_right": frozenset({"key"}),
    "dataclass": frozenset({"slots", "kw_only", "match_args"}),
}
_POST_39_MODULES = frozenset({"tomllib"})
_POST_39_MODULE_ATTRS = frozenset(
    {
        ("itertools", "pairwise"),
        ("itertools", "batched"),
        ("contextlib", "aclosing"),
        ("contextlib", "chdir"),
        ("datetime", "UTC"),
        ("enum", "StrEnum"),
        ("dataclasses", "KW_ONLY"),
        ("typing", "TypeAlias"),
        ("typing", "ParamSpec"),
        ("typing", "Concatenate"),
        ("typing", "TypeGuard"),
        ("typing", "Self"),
        ("typing", "Never"),
        ("typing", "LiteralString"),
        ("typing", "assert_never"),
        ("typing", "Required"),
        ("typing", "NotRequired"),
        ("typing", "Unpack"),
        ("typing", "TypeVarTuple"),
        ("typing", "override"),
    }
)
_POST_39_BUILTINS = frozenset({"aiter", "anext", "EncodingWarning", "ExceptionGroup", "BaseExceptionGroup"})
# Method names unambiguous enough to ban by attribute alone.
_POST_39_METHODS = frozenset({"bit_count", "hardlink_to", "is_junction", "with_segments", "add_note"})
# Operands that make ``X | Y`` a PEP 604 union (3.10+ at runtime) rather than
# an integer or set ``|``.
_UNION_OPERAND_NAMES = frozenset(
    {"str", "int", "float", "bytes", "bool", "list", "dict", "tuple", "set", "frozenset", "type", "object", "Path"}
)


def _annotation_node_ids(tree: ast.AST) -> set[int]:
    roots: list[ast.AST] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.arg) and node.annotation is not None:
            roots.append(node.annotation)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.returns is not None:
            roots.append(node.returns)
        elif isinstance(node, ast.AnnAssign):
            roots.append(node.annotation)
    return {id(child) for root in roots for child in ast.walk(root)}


def _is_union_operand(node: ast.expr) -> bool:
    if isinstance(node, ast.Constant) and node.value is None:
        return True
    if isinstance(node, ast.Subscript):
        return isinstance(node.value, ast.Name) and node.value.id in _UNION_OPERAND_NAMES
    return isinstance(node, ast.Name) and node.id in _UNION_OPERAND_NAMES


def _py39_floor_violations(source: str, filename: str) -> list[str]:
    """List every 3.10+ construct in ``source`` that breaks a 3.9 interpreter."""
    violations: list[str] = []
    try:
        ast.parse(source, filename=filename, feature_version=(3, 9))
    except SyntaxError as exc:
        violations.append(f"{filename}:{exc.lineno}: not 3.9 grammar: {exc.msg}")
    try:
        tree = ast.parse(source, filename=filename)
    except SyntaxError as exc:
        violations.append(f"{filename}:{exc.lineno}: unparseable on the host: {exc.msg}")
        return violations

    future_annotations = any(
        isinstance(node, ast.ImportFrom)
        and node.module == "__future__"
        and any(alias.name == "annotations" for alias in node.names)
        for node in tree.body
    )
    in_annotation = _annotation_node_ids(tree)

    def flag(node: ast.AST, what: str) -> None:
        violations.append(f"{filename}:{getattr(node, 'lineno', '?')}: {what}")

    for node in ast.walk(tree):
        if isinstance(node, _POST_39_NODE_TYPES):
            flag(node, f"3.10+ syntax node ast.{type(node).__name__}")
        elif isinstance(node, ast.Call):
            func = node.func
            name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None
            for keyword in node.keywords:
                if keyword.arg in _POST_39_CALL_KEYWORDS.get(name or "", ()):
                    flag(node, f"{name}(..., {keyword.arg}=...) is 3.10+")
        elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
            if id(node) in in_annotation:
                if not future_annotations:
                    flag(node, "X | Y annotation needs `from __future__ import annotations` on 3.9")
            elif _is_union_operand(node.left) or _is_union_operand(node.right):
                flag(node, "runtime X | Y union is 3.10+")
        elif isinstance(node, ast.Name) and node.id in _POST_39_BUILTINS:
            flag(node, f"builtin {node.id} is 3.10+")
        elif isinstance(node, ast.Attribute):
            if node.attr in _POST_39_METHODS:
                flag(node, f".{node.attr}() is 3.10+")
            elif isinstance(node.value, ast.Name) and (node.value.id, node.attr) in _POST_39_MODULE_ATTRS:
                flag(node, f"{node.value.id}.{node.attr} is 3.10+")
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name in _POST_39_MODULES:
                    flag(node, f"module {alias.name} is 3.10+")
        elif isinstance(node, ast.ImportFrom) and node.module:
            if node.module in _POST_39_MODULES:
                flag(node, f"module {node.module} is 3.10+")
            for alias in node.names:
                if (node.module, alias.name) in _POST_39_MODULE_ATTRS:
                    flag(node, f"{node.module}.{alias.name} is 3.10+")
    return violations


@pytest.mark.parametrize("hooks_dir", TWINS)
@pytest.mark.parametrize("source_name", _PY39_FLOOR_SOURCES)
def test_hook_sources_stay_within_the_python39_floor(hooks_dir, source_name):
    source = (hooks_dir / source_name).read_text(encoding="utf-8")

    assert _py39_floor_violations(source, source_name) == []


_PY39_FLOOR_BREAKERS = {
    "zip-strict": "pairs = [dict(zip(columns, row, strict=True)) for row in rows]\n",
    "match": "match value:\n    case 1:\n        pass\n",
    "except-star": "try:\n    pass\nexcept* ValueError:\n    pass\n",
    "type-statement": "type Pair = tuple[int, int]\n",
    "generic-def": "def first[T](items: list[T]) -> T:\n    return items[0]\n",
    "runtime-union-isinstance": "ok = isinstance(value, str | None)\n",
    "runtime-union-alias": "MaybeText = None | str\n",
    "runtime-subscript-union-alias": (
        "from __future__ import annotations\n"
        "_FieldSpec = tuple[type[Any] | tuple[type[Any], ...], bool]\n"
    ),
    "annotation-union-without-future": "def f(x: str | None) -> None:\n    pass\n",
    "bisect-key": "import bisect\nbisect.bisect_left(rows, 3, key=len)\n",
    "dataclass-slots": "from dataclasses import dataclass\n@dataclass(frozen=True, slots=True)\nclass C:\n    x: int\n",
    "from-itertools-pairwise": "from itertools import pairwise\n",
    "contextlib-chdir": "import contextlib\nwith contextlib.chdir('/'):\n    pass\n",
    "tomllib": "import tomllib\n",
    "anext": "value = anext(iterator)\n",
    "bit-count": "n = (5).bit_count()\n",
}

_PY39_FLOOR_SAFE = {
    "plain-zip": "pairs = [dict(zip(columns, row)) for row in rows]\n",
    "future-annotation-union": (
        "from __future__ import annotations\n"
        "def f(x: str | None) -> int | None:\n"
        "    y: list[str] | None = None\n"
        "    return None\n"
    ),
    "integer-or": "flags = left | right\n",
    "removeprefix": "name = 'abc'.removeprefix('a')\n",
    "parenthesized-with": "with (open(a) as b, open(c) as d):\n    pass\n",
    "quoted-subscript-union-alias": (
        "from __future__ import annotations\n"
        '_FieldSpec = tuple["type[Any] | tuple[type[Any], ...]", bool]\n'
    ),
}


@pytest.mark.parametrize("snippet", [pytest.param(code, id=key) for key, code in _PY39_FLOOR_BREAKERS.items()])
def test_python39_floor_check_rejects_known_breakers(snippet):
    """Negative controls: the floor check is not vacuous."""
    assert _py39_floor_violations(snippet, "<snippet>"), snippet


@pytest.mark.parametrize("snippet", [pytest.param(code, id=key) for key, code in _PY39_FLOOR_SAFE.items()])
def test_python39_floor_check_allows_39_idioms(snippet):
    assert _py39_floor_violations(snippet, "<snippet>") == []


# The handoff / protocol packages need newer interpreters than the hooks. On a
# real 3.9, importing them raised TypeError (``dataclass(slots=True)``), which
# crashed the unbounded fallback and made the advisory hook exit 1. Below a
# package's floor its tree stays off sys.path and the import is never tried.
_PACKAGE_FLOORS = [
    pytest.param("_PROTOCOL_MIN_PYTHON", "workbay-protocol", id="protocol"),
    pytest.param("_HANDOFF_MIN_PYTHON", "mcp-workbay-handoff", id="handoff"),
]
_UNREACHABLE_FLOOR = (99, 0)


@pytest.mark.parametrize(("constant", "package"), _PACKAGE_FLOORS)
def test_package_floor_pins_requires_python(atc, constant, package):
    tomllib = pytest.importorskip("tomllib")
    pyproject = REPO_ROOT / "packages" / package / "pyproject.toml"
    if not pyproject.is_file():
        pytest.skip(f"{package} is not in this checkout")
    spec = tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]["requires-python"]
    floor = re.fullmatch(r">=\s*(\d+)\.(\d+)", spec.strip())
    assert floor, f"unexpected requires-python shape: {spec!r}"

    assert getattr(atc, constant) == (int(floor[1]), int(floor[2]))


@pytest.mark.parametrize(
    ("protocol_supported", "handoff_supported"),
    [(False, False), (True, False), (True, True)],
    ids=["below-both", "protocol-only", "both"],
)
def test_src_trees_follow_package_floors(atc, monkeypatch, protocol_supported, handoff_supported):
    if handoff_supported and sys.version_info < atc._HANDOFF_MIN_PYTHON:
        pytest.skip("the host interpreter is below the handoff floor")
    if not protocol_supported:
        monkeypatch.setattr(atc, "_PROTOCOL_MIN_PYTHON", _UNREACHABLE_FLOOR)
    if not handoff_supported:
        monkeypatch.setattr(atc, "_HANDOFF_MIN_PYTHON", _UNREACHABLE_FLOOR)
    protocol_src = atc._resolve_protocol_src()
    assert protocol_src is not None, "the monorepo protocol tree must resolve here"
    protocol_str, handoff_str = str(protocol_src), str(atc._resolve_package_src())
    monkeypatch.setattr(sys, "path", [entry for entry in sys.path if entry not in {protocol_str, handoff_str}])

    atc._ensure_handoff_import_paths()

    assert (protocol_str in sys.path) is protocol_supported
    assert (handoff_str in sys.path) is handoff_supported


def test_below_handoff_floor_fallback_is_unavailable_not_a_crash(atc, primary, monkeypatch):
    monkeypatch.setattr(atc, "_HANDOFF_MIN_PYTHON", _UNREACHABLE_FLOOR)
    attempted: list[str] = []

    def _import_like_py39(name, *_args, **_kwargs):
        attempted.append(name)
        raise TypeError("dataclass() got an unexpected keyword argument 'slots'")

    monkeypatch.setattr(atc.importlib, "import_module", _import_like_py39)

    assert atc._load_handoff_exports() is None
    # No handoff.db, so the fast path falls through to the in-process fallback.
    ctx = atc._load_active_task(primary)

    assert ctx.probe_error == "handoff_unavailable"
    assert ctx.task_ref is None
    assert ctx.identity_state == "unknown"
    assert attempted == [], "the package import must not even be attempted below its floor"


def test_broken_package_on_a_supported_interpreter_still_raises(atc, monkeypatch):
    """The floor gate is not a blanket catch: fail closed where the package should load."""
    if sys.version_info < atc._HANDOFF_MIN_PYTHON:
        pytest.skip("the host interpreter is below the handoff floor")
    monkeypatch.setattr(atc.importlib, "import_module", _raise_from(TypeError("broken handoff package")))

    with pytest.raises(TypeError, match="broken handoff package"):
        atc._load_handoff_exports()
