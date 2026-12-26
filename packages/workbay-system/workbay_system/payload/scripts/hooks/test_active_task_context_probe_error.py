"""A failed active-task probe must not be indistinguishable from "no task".

internal. ``_load_active_task`` currently collapses three different
situations into the same value -- ``ActiveTaskContext(task_ref=None, ...)``:

* the handoff package cannot be imported at all,
* ``get_handoff_state`` raised,
* the handoff DB answered cleanly and there genuinely is no active task.

Callers therefore cannot tell "I could not determine this" from "the answer is
no", and every one of them that phrases the negative as a fact is asserting
something it never established. ``guard-main-branch.sh`` is the live repro: its
probe has been failing against a schema-mismatched CLI, and the hook has been
printing ``WARNING: Editing on main without an active handoff task`` on every
edit while an active task existed the whole time.

Silence from a dead probe must not read as health [OBS-08], and a swallowed
error must still leave a durable trace rather than vanish into a default
[AGT-10]. The repo already holds this line for slow git scans -- see
``test_branch_isolation_guard_timeout.py``, where a timeout is
could-not-determine and never a crash. This pins the same distinction for the
active-task probe.

The mechanism: ``ActiveTaskContext`` grows a defaulted ``probe_error`` field
(the dataclass already documents that convention for ``task_plan_path``), set to
a short stable token when the probe could not answer and left ``None`` when it
did. Defaulted, so the existing 4-positional constructions keep working.
"""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path

import pytest

HOOKS_DIR = Path(__file__).resolve().parent
if str(HOOKS_DIR) not in sys.path:
    sys.path.insert(0, str(HOOKS_DIR))

import _active_task_context as atc  # noqa: E402


def _seed_handoff_db(root: Path, rows: list[tuple[str, str, str | None]]) -> Path:
    """Create ``root/.task-state/handoff.db`` with (task_ref, status, worktree) rows.

    Production-shaped ``handoff_state`` subset plus the partial active-status
    index the read-only fast path is planned on.
    """
    state = root / ".task-state"
    state.mkdir(parents=True, exist_ok=True)
    db_path = state / "handoff.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE handoff_state (
                task_ref TEXT PRIMARY KEY,
                objective TEXT NOT NULL DEFAULT 'objective',
                status TEXT NOT NULL CHECK (status IN ('in_progress', 'blocked', 'review', 'done')),
                target_branch TEXT,
                target_worktree_path TEXT,
                task_plan_path TEXT,
                updated_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE INDEX idx_handoff_state_active_status
            ON handoff_state(status, updated_at DESC) WHERE status != 'done';
            CREATE TABLE worktree_lanes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                task_ref TEXT NOT NULL,
                lane_id TEXT NOT NULL,
                status TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            """
        )
        conn.executemany(
            "INSERT INTO handoff_state (task_ref, status, target_branch, target_worktree_path) VALUES (?, ?, ?, ?)",
            [(ref, status, f"feature/{ref.lower()}", worktree) for ref, status, worktree in rows],
        )
        conn.commit()
    finally:
        conn.close()
    return db_path


def test_import_failure_is_reported_as_a_probe_error(tmp_path, monkeypatch):
    """No handoff package -> could-not-determine, not "no active task"."""
    monkeypatch.setattr(atc, "_load_handoff_exports", lambda: None)
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.setattr(atc, "_try_load_active_task_from_db", lambda _root, **_kwargs: None)

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref is None
    assert ctx.probe_error == "handoff_unavailable", (
        "the handoff package could not be imported, so the probe never ran -- "
        f"expected handoff_unavailable, got {ctx.probe_error!r}"
    )


def test_raising_probe_is_reported_as_a_probe_error(tmp_path, monkeypatch):
    """The live repro: the probe blew up and the failure was swallowed.

    A distinct arm from the import failure because they take different branches
    and each owns its own early return -- one can be fixed while the other
    silently keeps conflating.
    """

    class _Runtime:
        workspace_root = str(tmp_path)

        @staticmethod
        def for_repo(root):  # noqa: ANN001, ANN205 - test stub
            return _Runtime()

    def _boom(*args, **kwargs):  # noqa: ANN002, ANN003 - test stub
        raise RuntimeError("schema_version_mismatch: db user_version=33 package 32")

    monkeypatch.setattr(
        atc,
        "_load_handoff_exports",
        lambda: (_Runtime, lambda runtime: None, _boom, ValueError),
    )
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.setattr(atc, "_try_load_active_task_from_db", lambda _root, **_kwargs: None)

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref is None
    assert ctx.probe_error == "handoff_probe_failed", (
        "get_handoff_state raised and the exception was swallowed into a "
        f"task_ref=None default -- expected handoff_probe_failed, got {ctx.probe_error!r}"
    )


def test_a_clean_negative_answer_carries_no_probe_error(tmp_path, monkeypatch):
    """Control arm: a probe that ran and found nothing is NOT an error.

    Without this, "always set probe_error" satisfies both arms above and the
    field becomes a constant that tells callers nothing. The two states must be
    distinguishable in both directions.
    """

    class _Runtime:
        workspace_root = str(tmp_path)

        @staticmethod
        def for_repo(root):  # noqa: ANN001, ANN205 - test stub
            return _Runtime()

    monkeypatch.setattr(
        atc,
        "_load_handoff_exports",
        lambda: (
            _Runtime,
            lambda runtime: None,
            lambda **kwargs: {"ok": True, "data": {"active": {}}},
            ValueError,
        ),
    )
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.setattr(atc, "_try_load_active_task_from_db", lambda _root, **_kwargs: None)

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref is None
    assert ctx.probe_error is None, (
        f"the probe answered cleanly with no active task, so this is a real "
        f"negative -- probe_error must stay None, got {ctx.probe_error!r}"
    )


def test_a_resolved_task_carries_no_probe_error(tmp_path, monkeypatch):
    """Second control arm: the happy path must stay clean.

    Guards against a fix that sets probe_error unconditionally on any path that
    does not raise.
    """

    class _Runtime:
        workspace_root = str(tmp_path)

        @staticmethod
        def for_repo(root):  # noqa: ANN001, ANN205 - test stub
            return _Runtime()

    payload = {
        "ok": True,
        "data": {"active": {"task_ref": "internal", "target_branch": "feature/x"}},
    }
    monkeypatch.setattr(
        atc,
        "_load_handoff_exports",
        lambda: (_Runtime, lambda runtime: None, lambda **kwargs: payload, ValueError),
    )
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.setattr(atc, "_try_load_active_task_from_db", lambda _root, **_kwargs: None)

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref == "internal"
    assert ctx.probe_error is None


def test_probe_error_field_is_defaulted(tmp_path):
    """Existing positional constructions must keep working [CON-17].

    ``_load_active_task`` builds ``ActiveTaskContext(None, None, None, primary)``
    in several places and other hooks construct it too; a required field would
    break every one of them at import time rather than at the call site.
    """
    ctx = atc.ActiveTaskContext(None, None, None, str(tmp_path))

    assert ctx.probe_error is None


def test_invalid_json_from_package_is_probe_error(tmp_path, monkeypatch):
    """D3: package JSONDecodeError must set probe_error, not look like absence."""

    class _Runtime:
        workspace_root = str(tmp_path)

        @staticmethod
        def for_repo(root):  # noqa: ANN001, ANN205 - test stub
            return _Runtime()

    monkeypatch.setattr(
        atc,
        "_load_handoff_exports",
        lambda: (_Runtime, lambda runtime: None, lambda **kwargs: "not-json", ValueError),
    )
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.setattr(atc, "_try_load_active_task_from_db", lambda _root, **_kwargs: None)

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref is None
    assert ctx.probe_error == "handoff_json_invalid"


def test_missing_active_object_is_probe_error(tmp_path, monkeypatch):
    """D3: package answer without an active object is could-not-determine."""

    class _Runtime:
        workspace_root = str(tmp_path)

        @staticmethod
        def for_repo(root):  # noqa: ANN001, ANN205 - test stub
            return _Runtime()

    monkeypatch.setattr(
        atc,
        "_load_handoff_exports",
        lambda: (
            _Runtime,
            lambda runtime: None,
            lambda **kwargs: {"ok": True, "data": {}},
            ValueError,
        ),
    )
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.setattr(atc, "_try_load_active_task_from_db", lambda _root, **_kwargs: None)

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref is None
    assert ctx.probe_error == "handoff_active_missing"


def test_non_live_status_entry_is_not_a_clean_negative() -> None:
    """A status outside the live set must not build a context at all.

    ``_context_from_task_entry`` is the single row-to-context builder. Returning
    a populated or empty context for an unrecognised status would be an
    affirmative answer the resolver never established; ``None`` keeps it a
    fall-through so the authoritative probe answers.
    """
    for status in ("paused", "done", "", None):
        result = atc._context_from_task_entry(
            {"task_ref": "internal", "status": status, "target_worktree_path": "/wt"},
            "/primary",
        )
        assert result is None, f"status={status!r} is not live; the builder must return None, got {result!r}"


def test_db_location_override_without_db_is_could_not_determine(tmp_path, monkeypatch):
    """The DB location comes from WORKBAY_HANDOFF_STATE_DIR, never a guess.

    A verified-empty database sits at the conventional ``.task-state`` path, but
    the state-dir override names a directory with no database. Reading the
    conventional one would turn "could not determine" into a clean negative;
    the probe must instead fall through and report handoff_unavailable.
    """
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.setattr(atc, "_load_handoff_exports", lambda: None)
    monkeypatch.delenv("WORKBAY_LANE_ID", raising=False)
    monkeypatch.delenv("WORKBAY_HANDOFF_ACTIVE_TASK", raising=False)
    _seed_handoff_db(tmp_path, [])
    relocated = tmp_path / "relocated-state"
    relocated.mkdir()
    monkeypatch.setenv("WORKBAY_HANDOFF_STATE_DIR", str(relocated))

    assert atc._try_load_active_task_from_db(tmp_path) is None
    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref is None
    assert ctx.probe_error == "handoff_unavailable", (
        f"the overridden DB is absent, so this is could-not-determine; got {ctx.probe_error!r}"
    )
    assert ctx.identity_state == "unknown"

    monkeypatch.delenv("WORKBAY_HANDOFF_STATE_DIR")
    control = atc._load_active_task(tmp_path)
    assert control.probe_error is None, "control: the conventional DB is a verified clean negative"
    assert control.identity_state == "none"


def test_unresolvable_workspace_root_returns_none_not_probe_error(tmp_path, monkeypatch):
    """An uncanonicalizable workspace root must fall through, not terminalise.

    Returning a probe_error context short-circuits the authoritative probe and
    wedges the drift guard; fall through with None instead [OBS-08].
    """
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.delenv("WORKBAY_HANDOFF_STATE_DIR", raising=False)
    monkeypatch.delenv("WORKBAY_LANE_ID", raising=False)
    monkeypatch.delenv("WORKBAY_HANDOFF_ACTIVE_TASK", raising=False)
    _seed_handoff_db(
        tmp_path,
        [("internal", "in_progress", str(tmp_path)), ("internal", "in_progress", "/elsewhere/b")],
    )

    def _boom_expand(self):  # noqa: ANN001
        raise RuntimeError("cannot expanduser")

    monkeypatch.setattr(Path, "expanduser", _boom_expand)

    result = atc._try_load_active_task_from_db(tmp_path)

    assert result is None, (
        "unresolvable workspace_root must return None, not a context carrying "
        f"probe_error; got {result!r} probe_error="
        f"{getattr(result, 'probe_error', None)!r}"
    )


# --- Handoff fallback wall-clock budget (finding 9069) ---------------------------


def _resolved_handoff_exports(tmp_path: Path, get_state):
    class _Runtime:
        workspace_root = str(tmp_path)

        @staticmethod
        def for_repo(root):  # noqa: ANN001, ANN205 - test stub
            return _Runtime()

    return (_Runtime, lambda runtime: None, get_state, ValueError)


def test_handoff_fallback_over_budget_sets_probe_error(tmp_path, monkeypatch):
    """Budget control arm 1: slow fallback is labeled, not silent [OBS-08].

    The answer is still returned (slow is better than none); probe_error
    carries ``handoff_probe_over_budget`` so the cold path is visible.
    """
    import time

    monkeypatch.setattr(atc, "_HANDOFF_FALLBACK_BUDGET_S", 0.01)
    monkeypatch.delenv(atc._HANDOFF_FALLBACK_BUDGET_ENV, raising=False)
    monkeypatch.setattr(atc, "_try_load_active_task_from_db", lambda _root, **_kwargs: None)
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))

    payload = {
        "ok": True,
        "data": {
            "active": {
                "task_ref": "internal",
                "target_branch": "feature/slow",
            }
        },
    }

    def _slow_get_state(*, sections: str = "identity"):
        time.sleep(0.05)
        return payload

    monkeypatch.setattr(atc, "_load_handoff_exports", lambda: _resolved_handoff_exports(tmp_path, _slow_get_state))

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref == "internal", (
        f"over-budget must still return the probe answer; got task_ref={ctx.task_ref!r}"
    )
    assert ctx.probe_error == "handoff_probe_over_budget", (
        f"elapsed over budget on the handoff fallback must set handoff_probe_over_budget, got {ctx.probe_error!r}"
    )


def test_handoff_fallback_within_budget_leaves_probe_error_none(tmp_path, monkeypatch):
    """Budget control arm 2: same sleep under a high budget stays clean.

    Without this arm the fix degenerates into "always report over budget".
    """
    import time

    monkeypatch.setattr(atc, "_HANDOFF_FALLBACK_BUDGET_S", 5.0)
    monkeypatch.delenv(atc._HANDOFF_FALLBACK_BUDGET_ENV, raising=False)
    monkeypatch.setattr(atc, "_try_load_active_task_from_db", lambda _root, **_kwargs: None)
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))

    payload = {
        "ok": True,
        "data": {
            "active": {
                "task_ref": "internal",
                "target_branch": "feature/fast",
            }
        },
    }

    def _brief_get_state(*, sections: str = "identity"):
        time.sleep(0.05)
        return payload

    monkeypatch.setattr(
        atc,
        "_load_handoff_exports",
        lambda: _resolved_handoff_exports(tmp_path, _brief_get_state),
    )

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref == "internal"
    assert ctx.probe_error is None, f"sleep within budget must not set a timing token; got {ctx.probe_error!r}"


def test_over_budget_relabel_preserves_every_other_field():
    """The over-budget relabel adds probe_error and changes nothing else.

    ``_with_over_budget_probe_error`` has to forward every field of the
    context it relabels. Rebuilding it positionally — the natural thing to do
    when a field is added to ``ActiveTaskContext`` — silently shifts every
    value one slot and still returns a plausible-looking context.

    Asserting field-by-field rather than on one field alone: the
    mis-assignment failure mode is about *all* the fields, and a pin that only
    watches one of them still passes while the rest are scrambled.
    """
    original = atc.ActiveTaskContext(
        task_ref="internal",
        target_worktree="/wt/feature",
        target_branch="feature/port",
        primary_worktree="/primary",
        task_plan_path="docs/tasks/internal.md",
        resolution_note="ambiguous active task; picked most recent",
        probe_error=None,
    )

    relabeled = atc._with_over_budget_probe_error(original)

    assert relabeled.probe_error == "handoff_probe_over_budget"
    for field in (
        "task_ref",
        "target_worktree",
        "target_branch",
        "primary_worktree",
        "task_plan_path",
        "resolution_note",
    ):
        assert getattr(relabeled, field) == getattr(original, field), (
            f"{field} must survive the over-budget relabel unchanged; "
            f"got {getattr(relabeled, field)!r}, expected "
            f"{getattr(original, field)!r}"
        )


def test_over_budget_relabel_keeps_a_more_specific_probe_error():
    """A context that already failed for a named reason keeps that reason.

    Over-budget is the weakest diagnosis available; it must not overwrite a
    caller's more specific one [OBS-08].
    """
    original = atc.ActiveTaskContext(
        task_ref=None,
        target_worktree=None,
        target_branch=None,
        primary_worktree="/primary",
        task_plan_path=None,
        resolution_note=None,
        probe_error="handoff_import_failed",
    )

    assert atc._with_over_budget_probe_error(original) is original


def test_live_db_answer_skips_fallback_and_timing_token(tmp_path, monkeypatch):
    """Fast-path control: a live DB answer must not run the handoff fallback.

    Regression arm for the whole point of the read-only DB query — the cold
    path is not taken, so no over-budget token can appear.
    """
    monkeypatch.setattr(atc, "_primary_workspace_root", lambda root, *, timeout=5.0: str(root))
    monkeypatch.setattr(atc, "_HANDOFF_FALLBACK_BUDGET_S", 0.0001)
    monkeypatch.delenv(atc._HANDOFF_FALLBACK_BUDGET_ENV, raising=False)
    monkeypatch.delenv("WORKBAY_HANDOFF_STATE_DIR", raising=False)
    monkeypatch.delenv("WORKBAY_LANE_ID", raising=False)
    monkeypatch.delenv("WORKBAY_HANDOFF_ACTIVE_TASK", raising=False)
    target = tmp_path / "wt-feature"
    _seed_handoff_db(tmp_path, [("internal", "in_progress", str(target))])

    def _must_not_run() -> None:
        raise AssertionError("handoff fallback must not run when the DB answered")

    monkeypatch.setattr(atc, "_load_handoff_exports", _must_not_run)

    ctx = atc._load_active_task(tmp_path)

    assert ctx.task_ref == "internal"
    assert ctx.target_worktree == str(target)
    assert ctx.probe_error is None, f"live DB answer must not carry a timing token; got {ctx.probe_error!r}"


def test_git_primary_timeout_absent_from_source() -> None:
    """Dead-token control: git_primary_timeout appears nowhere in the module."""
    source_path = Path(atc.__file__).resolve()
    source = source_path.read_text(encoding="utf-8")
    assert "git_primary_timeout" not in source, (
        f"git_primary_timeout must be deleted from {source_path.name}; "
        "no code path can raise subprocess.TimeoutExpired on primary resolution"
    )
