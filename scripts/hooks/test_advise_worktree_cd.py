"""Tests for the advise-worktree-cd advisory hook.

Drives the hook via subprocess with a synthetic payload on stdin and
asserts on the JSON shape printed to stdout. The active-task resolvers
are monkeypatched at module level by importing the hook as a module and
swapping `_load_active_task` (SessionStart / full-probe path) or
`_try_load_active_task_from_db` (UserPromptSubmit read-only DB
path) for fakes.
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

HOOK_SCRIPT = Path(__file__).parent / "advise-worktree-cd.py"
HOOKS_DIR = Path(__file__).parent


def _load_hook() -> ModuleType:
    sys.path.insert(0, str(HOOKS_DIR))
    spec = importlib.util.spec_from_file_location("advise_worktree_cd_hook", HOOK_SCRIPT)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _run_hook(payload: dict[str, Any], *, env_extra: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    import os

    env = os.environ.copy()
    if env_extra:
        env.update(env_extra)
    return subprocess.run(
        [sys.executable, str(HOOK_SCRIPT)],
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        timeout=10,
        env=env,
    )


def _fake_context(
    task_ref: str | None = None,
    target: str | None = None,
    branch: str | None = None,
    primary: str = "/tmp/primary",
    plan_path: str | None = None,
) -> Any:
    from _active_task_context import ActiveTaskContext

    return ActiveTaskContext(task_ref, target, branch, primary, plan_path)


def test_silent_when_cwd_matches_target(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    target = tmp_path / "worktree"
    target.mkdir()

    mod = _load_hook()
    monkeypatch.setattr(mod, "_load_active_task", lambda _root: _fake_context("internal", str(target)))
    monkeypatch.setattr(mod, "_workspace_root", lambda: target)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(target.resolve(strict=False)))

    payload = {"hook_event_name": "SessionStart", "session_id": "s", "source": "startup", "cwd": str(target)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out == ""


def test_silent_when_no_active_task(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_hook()
    monkeypatch.setattr(mod, "_try_load_active_task_from_db", lambda _root: _fake_context(None, None))
    monkeypatch.setattr(mod, "_workspace_root", lambda: tmp_path)

    payload = {"hook_event_name": "UserPromptSubmit", "session_id": "s", "prompt": "hi", "cwd": str(tmp_path)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out == ""


def test_silent_for_maint_task_prefix(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    target = tmp_path / "worktree"
    target.mkdir()
    cwd = tmp_path / "elsewhere"
    cwd.mkdir()

    mod = _load_hook()
    monkeypatch.setattr(
        mod,
        "_try_load_active_task_from_db",
        lambda _root: _fake_context("MAINT-cleanup-20260501", str(target)),
    )
    monkeypatch.setattr(mod, "_workspace_root", lambda: cwd)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(cwd.resolve(strict=False)))

    payload = {"hook_event_name": "UserPromptSubmit", "session_id": "s", "prompt": "hi", "cwd": str(cwd)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out == ""


def test_silent_when_target_worktree_path_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_hook()
    monkeypatch.setattr(mod, "_load_active_task", lambda _root: _fake_context("internal", None))
    monkeypatch.setattr(mod, "_workspace_root", lambda: tmp_path)

    payload = {"hook_event_name": "SessionStart", "session_id": "s", "source": "startup", "cwd": str(tmp_path)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out == ""


def test_silent_on_unresolved_task_context_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    mod = _load_hook()

    def _raise(_root: Path) -> Any:
        raise ValueError("Ambiguous active task for workspace path.")

    monkeypatch.setattr(mod, "_try_load_active_task_from_db", _raise)
    monkeypatch.setattr(mod, "_workspace_root", lambda: tmp_path)

    payload = {"hook_event_name": "UserPromptSubmit", "session_id": "s", "prompt": "hi", "cwd": str(tmp_path)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out == ""


def test_silent_on_handoff_import_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """When the handoff exports return None (MCP package unavailable),
    `_load_active_task` returns an empty context — the hook stays silent."""
    mod = _load_hook()
    import _active_task_context as ctx_mod

    monkeypatch.setattr(ctx_mod, "_load_handoff_exports", lambda: None)
    monkeypatch.setattr(mod, "_workspace_root", lambda: tmp_path)

    payload = {"hook_event_name": "SessionStart", "session_id": "s", "source": "startup", "cwd": str(tmp_path)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out == ""


def test_strict_mode_rejects_mismatched_event_name() -> None:
    """Strict-mode validation must reject a payload whose hook_event_name
    is not SessionStart or UserPromptSubmit."""
    payload = {
        "hook_event_name": "Stop",
        "session_id": "s",
        "tool_name": "Bash",
        "tool_input": {"command": "echo ok"},
        "tool_response": {"stdout": "", "stderr": "", "exitCode": 0},
        "prompt": "",
    }
    result = _run_hook(payload, env_extra={"WORKBAY_HOOK_PROTOCOL_STRICT": "1"})
    # Mismatched event name shape: hook treats it as unrecognized and routes
    # through validate_event which exits non-zero in strict mode.
    assert result.returncode != 0, (
        f"strict mode did not block mismatched event name. stdout={result.stdout!r} stderr={result.stderr!r}"
    )


def test_emits_directive_in_process(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """In-process variant of the divergence test: full monkeypatching
    proves the directive payload shape and content."""
    target = tmp_path / "worktree-feature"
    target.mkdir()
    cwd = tmp_path / "worktree-primary"
    cwd.mkdir()

    mod = _load_hook()
    monkeypatch.setattr(
        mod,
        "_try_load_active_task_from_db",
        lambda _root: _fake_context("internal", str(target)),
    )
    monkeypatch.setattr(mod, "_workspace_root", lambda: cwd)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(cwd.resolve(strict=False)))

    payload = {"hook_event_name": "UserPromptSubmit", "session_id": "s", "prompt": "hi", "cwd": str(cwd)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out, "expected stdout payload on cwd/target divergence"
    parsed = json.loads(captured.out)
    assert parsed["hookSpecificOutput"]["hookEventName"] == "UserPromptSubmit"
    addl = parsed["hookSpecificOutput"]["additionalContext"]
    assert "internal" in addl
    assert str(target.resolve(strict=False)) in addl
    assert f"cd {target.resolve(strict=False)}" in addl


def test_warns_plan_suffix_drift_even_when_cwd_matches(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """implementation note D3: a plan-bound task (``task_plan_path`` = ``docs/plans/<NNNN>-*``)
    whose branch lacks the ``-plan<NNNN>`` suffix triggers a one-line drift warning
    naming the relink command — even when cwd already matches target (so the
    cwd-nudge is silent), proving the warn is independent of the cd early-return.
    The hook only warns; it never mutates."""
    target = tmp_path / "worktree"
    target.mkdir()

    mod = _load_hook()
    ctx = _fake_context(
        "internal",
        str(target),
        branch="feature/ws-foo-01",
        plan_path="docs/plans/0068-ws-foo-01.md",
    )
    monkeypatch.setattr(mod, "_load_active_task", lambda _root: ctx)
    monkeypatch.setattr(mod, "_workspace_root", lambda: target)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(target.resolve(strict=False)))

    payload = {"hook_event_name": "SessionStart", "session_id": "s", "source": "startup", "cwd": str(target)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out, "expected a plan-drift warning even when cwd matches target"
    parsed = json.loads(captured.out)
    addl = parsed["hookSpecificOutput"]["additionalContext"]
    assert "-plan0068" in addl, addl
    assert "make plan-accept TASK=internal" in addl, addl
    # The cwd-nudge must NOT fire (cwd matches target).
    assert "before any further tool calls" not in addl, addl


def test_silent_when_plan_suffix_present(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """implementation note D3: a correctly-suffixed plan-bound branch is silent."""
    target = tmp_path / "worktree"
    target.mkdir()

    mod = _load_hook()
    ctx = _fake_context(
        "internal",
        str(target),
        branch="feature/ws-foo-01-plan0068",
        plan_path="docs/plans/0068-ws-foo-01.md",
    )
    monkeypatch.setattr(mod, "_load_active_task", lambda _root: ctx)
    monkeypatch.setattr(mod, "_workspace_root", lambda: target)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(target.resolve(strict=False)))

    payload = {"hook_event_name": "SessionStart", "session_id": "s", "source": "startup", "cwd": str(target)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out == ""


def test_invalid_json_payload_exits_zero() -> None:
    """Non-JSON stdin must not crash; hook exits silent."""
    result = subprocess.run(
        [sys.executable, str(HOOK_SCRIPT)],
        input="this is not json",
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 0
    assert result.stdout == ""


def test_prompt_event_never_calls_authoritative_probe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """UserPromptSubmit must not pay the handoff-package fallback: when the
    read-only DB query cannot answer (returns None), the hook stays silent instead of
    falling back to `_load_active_task` (multi-second import against the
    harness hook timeout, on every prompt)."""
    mod = _load_hook()
    monkeypatch.delenv("WORKBAY_ADVISE_CD_PROMPT_FULL_PROBE", raising=False)

    def _must_not_run(_root: Path) -> Any:
        raise AssertionError("authoritative probe must not run on UserPromptSubmit")

    monkeypatch.setattr(mod, "_load_active_task", _must_not_run)
    monkeypatch.setattr(mod, "_try_load_active_task_from_db", lambda _root: None)
    monkeypatch.setattr(mod, "_workspace_root", lambda: tmp_path)

    payload = {"hook_event_name": "UserPromptSubmit", "session_id": "s", "prompt": "hi", "cwd": str(tmp_path)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out == ""


def test_session_start_still_uses_authoritative_probe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """SessionStart keeps the full probe: the DB-only resolver must not be
    consulted, and the probe's answer drives the directive."""
    target = tmp_path / "worktree-feature"
    target.mkdir()
    cwd = tmp_path / "worktree-primary"
    cwd.mkdir()

    mod = _load_hook()

    def _must_not_run(_root: Path) -> Any:
        raise AssertionError("DB-only resolver must not run on SessionStart")

    monkeypatch.setattr(mod, "_try_load_active_task_from_db", _must_not_run)
    monkeypatch.setattr(mod, "_load_active_task", lambda _root: _fake_context("internal", str(target)))
    monkeypatch.setattr(mod, "_workspace_root", lambda: cwd)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(cwd.resolve(strict=False)))

    payload = {"hook_event_name": "SessionStart", "session_id": "s", "source": "startup", "cwd": str(cwd)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out, "expected directive from the SessionStart full probe"
    parsed = json.loads(captured.out)
    assert parsed["hookSpecificOutput"]["hookEventName"] == "SessionStart"


def test_prompt_full_probe_env_restores_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """WORKBAY_ADVISE_CD_PROMPT_FULL_PROBE=1 restores the authoritative probe
    on UserPromptSubmit (opt-out valve for the DB-only policy)."""
    target = tmp_path / "worktree-feature"
    target.mkdir()
    cwd = tmp_path / "worktree-primary"
    cwd.mkdir()

    mod = _load_hook()
    monkeypatch.setenv("WORKBAY_ADVISE_CD_PROMPT_FULL_PROBE", "1")

    def _must_not_run(_root: Path) -> Any:
        raise AssertionError("DB-only resolver must not run under the full-probe valve")

    monkeypatch.setattr(mod, "_try_load_active_task_from_db", _must_not_run)
    monkeypatch.setattr(mod, "_load_active_task", lambda _root: _fake_context("internal", str(target)))
    monkeypatch.setattr(mod, "_workspace_root", lambda: cwd)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(cwd.resolve(strict=False)))

    payload = {"hook_event_name": "UserPromptSubmit", "session_id": "s", "prompt": "hi", "cwd": str(cwd)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()
    assert rc == 0
    assert captured.out, "expected directive from the env-restored full probe"


def _seed_handoff_db(primary: Path, task_ref: str, target: Path, *, wal: bool = True) -> Path:
    """Production-shaped handoff_state subset at ``primary/.task-state``."""
    state = primary / ".task-state"
    state.mkdir(parents=True, exist_ok=True)
    db_path = state / "handoff.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL" if wal else "PRAGMA journal_mode=DELETE")
        conn.executescript(
            """
            CREATE TABLE handoff_state (
                task_ref TEXT PRIMARY KEY,
                objective TEXT NOT NULL DEFAULT 'objective',
                status TEXT NOT NULL,
                target_branch TEXT,
                target_worktree_path TEXT,
                task_plan_path TEXT,
                updated_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE INDEX idx_handoff_state_active_status
            ON handoff_state(status, updated_at DESC) WHERE status != 'done';
            """
        )
        conn.execute(
            "INSERT INTO handoff_state (task_ref, status, target_branch, target_worktree_path) VALUES (?, ?, ?, ?)",
            (task_ref, "in_progress", f"feature/{task_ref.lower()}", str(target)),
        )
        conn.commit()
    finally:
        conn.close()
    return db_path


def _pin_db_resolver(monkeypatch: pytest.MonkeyPatch, mod: ModuleType, primary: Path) -> dict[str, Any]:
    """Pin the DB resolver's primary worktree through its own module globals.

    Patching via ``__globals__`` targets whichever ``_active_task_context`` twin
    the hook actually bound, regardless of import order in the session.
    """
    for name in (
        "WORKBAY_HANDOFF_STATE_DIR",
        "WORKBAY_LANE_ID",
        "WORKBAY_HANDOFF_ACTIVE_TASK",
        "WORKBAY_ADVISE_CD_PROMPT_FULL_PROBE",
    ):
        monkeypatch.delenv(name, raising=False)
    resolver_globals = mod._try_load_active_task_from_db.__globals__
    monkeypatch.setitem(resolver_globals, "_primary_workspace_root", lambda _root: str(primary))
    return resolver_globals


def test_prompt_event_answers_from_the_read_only_db(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """End to end, no resolver stub: UserPromptSubmit reads handoff.db directly
    and nudges toward the task worktree without the authoritative probe."""
    primary = tmp_path / "primary"
    primary.mkdir()
    target = tmp_path / "worktree-feature"
    target.mkdir()
    db_path = _seed_handoff_db(primary, "internal", target)
    before = db_path.read_bytes()

    mod = _load_hook()
    _pin_db_resolver(monkeypatch, mod, primary)

    def _must_not_run(_root: Path) -> Any:
        raise AssertionError("authoritative probe must not run on UserPromptSubmit")

    monkeypatch.setattr(mod, "_load_active_task", _must_not_run)
    monkeypatch.setattr(mod, "_workspace_root", lambda: primary)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(primary.resolve(strict=False)))

    payload = {"hook_event_name": "UserPromptSubmit", "session_id": "s", "prompt": "hi", "cwd": str(primary)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    rc = mod.main()
    captured = capsys.readouterr()

    assert rc == 0
    assert captured.out, "a DB-resolved task in another worktree must produce the cd nudge"
    directive = json.loads(captured.out)["hookSpecificOutput"]
    assert directive["hookEventName"] == "UserPromptSubmit"
    assert "Active task internal" in directive["additionalContext"]
    assert f"cd {target.resolve(strict=False)}" in directive["additionalContext"]
    assert db_path.read_bytes() == before, "the prompt hook must not write handoff.db"


def test_prompt_event_stays_silent_on_locked_db(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A locked handoff.db answers handoff_probe_locked: silent, no fallback."""
    primary = tmp_path / "primary"
    primary.mkdir()
    target = tmp_path / "worktree-feature"
    target.mkdir()
    db_path = _seed_handoff_db(primary, "internal", target, wal=False)

    mod = _load_hook()
    resolver_globals = _pin_db_resolver(monkeypatch, mod, primary)
    monkeypatch.setitem(resolver_globals, "_DB_PROBE_TIMEOUT_S", 0.05)

    def _must_not_run(_root: Path) -> Any:
        raise AssertionError("lock contention must not fall back to the authoritative probe")

    monkeypatch.setattr(mod, "_load_active_task", _must_not_run)
    monkeypatch.setattr(mod, "_workspace_root", lambda: primary)
    monkeypatch.setattr(mod, "_cwd_worktree", lambda _cwd: str(primary.resolve(strict=False)))

    payload = {"hook_event_name": "UserPromptSubmit", "session_id": "s", "prompt": "hi", "cwd": str(primary)}
    monkeypatch.setattr("sys.stdin", _StdinFromString(json.dumps(payload)))
    writer = sqlite3.connect(db_path, isolation_level=None)
    try:
        writer.execute("BEGIN EXCLUSIVE")
        assert mod._try_load_active_task_from_db(primary).probe_error == "handoff_probe_locked"
        rc = mod.main()
    finally:
        writer.execute("ROLLBACK")
        writer.close()
    captured = capsys.readouterr()

    assert rc == 0
    assert captured.out == ""


class _StdinFromString:
    """Tiny stdin-replacement for in-process hook execution."""

    def __init__(self, text: str) -> None:
        self._text = text

    def read(self) -> str:
        return self._text
