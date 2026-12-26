"""The drift guard's ambiguity-fallback valve, and the ordering that makes it safe.

``scripts/hooks/`` is a materialized mirror of the payload tree with nothing
gating it. The payload copies of ``_active_task_context.py`` and
``_worktree_drift.py`` carry a paired feature the root copies lack entirely:

* ``ActiveTaskContext.resolution_note`` records that the active task row was
  *guessed* from several live candidates rather than resolved unambiguously.
* ``evaluate_payload`` reads that note and returns ``outcome="fallback"``
  instead of evaluating candidate-path drift against a guessed row — a
  mis-picked row would block edits legitimately belonging to another task.
* ``_ambiguity_fallback_disabled()`` reads ``WORKBAY_GUARD_AMBIGUITY_FALLBACK``
  so an operator can switch the valve off and force the fail-closed behaviour.

The root copies have no ``resolution_note`` field at all, so the valve is not
merely off there — it is unreachable, and an ambiguous workspace takes whatever
the unguessed probe happens to do.

**The ordering is the load-bearing part.** The fallback must sit AFTER the
MAINT bypass, the ``ALT_ALLOW_WORKTREE_DRIFT`` hatch, the non-allowlisted
``probe_error`` gate, and the root-worktree-on-non-main guard. Those checks key
on the live branch and primary-worktree identity, not on the guessed task row,
so an ambiguity rationale must not exempt them. Emitting the fallback earlier
lets an ambiguous multi-row database slip a root-worktree feature-branch edit
through. Tests 3 and 4 pin that ordering; without them a "fix" that returns the
fallback at the top of the function would satisfy test 2 and reintroduce the
regression.

Controls: with no note, drift must still block, and an edit into the task's own
target worktree must still be allowed. A valve that blanket-allows would pass
the fallback assertions while retiring the guard.
"""

from __future__ import annotations

import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts" / "hooks"))

import _active_task_context as atc  # noqa: E402
from _active_task_context import ActiveTaskContext  # noqa: E402
from _worktree_drift import evaluate_payload  # noqa: E402

CONTRACT_SOURCE = REPO_ROOT / "docs" / "workbay" / "contracts" / "harness-protocol.yaml"

NOTE = "snapshot_workspace_ambiguous: selected by target_worktree_path match among multiple live tasks"


def _git(*args: str, cwd: Path) -> None:
    subprocess.run(
        ["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
        check=True,
        capture_output=True,
        text=True,
    )


def _seed_contract(repo: Path) -> None:
    """Copy the live contract in so ``load_branch_isolation_policy`` resolves.

    Only the non-fallback arms reach the allow-list loop, but seeding
    unconditionally keeps the control and the fallback arms on one fixture.
    """
    target = repo / "docs" / "workbay" / "contracts" / "harness-protocol.yaml"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(CONTRACT_SOURCE.read_bytes())


def _make_two_worktrees(tmp_path: Path) -> tuple[Path, Path]:
    """A primary worktree on ``main`` plus a linked worktree on a feature branch."""
    primary = tmp_path / "primary"
    primary.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main", str(primary)], check=True)
    _seed_contract(primary)
    (primary / "README.md").write_text("seed\n", encoding="utf-8")
    _git("add", "-A", cwd=primary)
    _git("commit", "-q", "-m", "init", cwd=primary)

    feature_root = tmp_path / "primary-feature"
    _git(
        "worktree",
        "add",
        "-b",
        "feature/ambiguity-drift",
        str(feature_root),
        cwd=primary,
    )
    return primary, feature_root


def _drifting_payload(primary: Path) -> dict[str, object]:
    """An Edit into the primary worktree while the task targets elsewhere.

    ``_candidate_worktree_root`` probes the parent directory when the file does
    not exist yet (the common Edit/Write case), so the parent must be real.
    """
    (primary / "docs" / "scopes").mkdir(parents=True, exist_ok=True)
    return {
        "toolName": "Edit",
        "toolInput": {"file_path": str(primary / "docs" / "scopes" / "would-be-drift.md")},
    }


def test_context_carries_a_resolution_note() -> None:
    """The field the whole valve hangs on. Absent here, every arm below is moot."""
    context = ActiveTaskContext(
        task_ref="internal",
        target_worktree="/tmp/somewhere",
        target_branch="feature/example",
        primary_worktree="/tmp/primary",
        resolution_note=NOTE,
    )
    assert context.resolution_note == NOTE


def test_ambiguous_resolution_falls_back_instead_of_blocking(tmp_path: Path) -> None:
    """A guessed task row must not be used to adjudicate candidate-path drift."""
    primary, feature_root = _make_two_worktrees(tmp_path)
    context = ActiveTaskContext(
        task_ref="internal",
        target_branch="feature/ambiguity-drift",
        target_worktree=str(feature_root),
        primary_worktree=str(primary),
        resolution_note=NOTE,
    )

    decision = evaluate_payload(_drifting_payload(primary), workspace_root=primary, active_task=context)

    assert decision is not None, "the ambiguity valve must report a decision, not fall silent"
    assert decision.outcome == "fallback", (
        "drift was adjudicated against a guessed task row; a mis-picked row "
        f"blocks edits belonging to another task. got outcome={decision.outcome!r}"
    )
    assert decision.reason == NOTE, (
        "the fallback must surface the tiebreak note as its reason so an "
        f"operator can see why the guard stood down; got {decision.reason!r}"
    )


def test_ambiguity_note_does_not_exempt_the_root_worktree_guard(tmp_path: Path) -> None:
    """Ordering pin: the root worktree must stay on main even under ambiguity.

    This guard keys on the *live* branch and primary-worktree identity, not on
    the guessed task row, so the ambiguity rationale does not apply to it.
    A fallback emitted before this check lets an ambiguous multi-row database
    slip a root-worktree feature-branch edit through.
    """
    primary, feature_root = _make_two_worktrees(tmp_path)
    _git("checkout", "-q", "-b", "feature/root-is-drifted", cwd=primary)

    context = ActiveTaskContext(
        task_ref="internal",
        target_branch="feature/ambiguity-drift",
        target_worktree=str(feature_root),
        primary_worktree=str(primary),
        resolution_note=NOTE,
    )

    decision = evaluate_payload(_drifting_payload(primary), workspace_root=primary, active_task=context)

    assert decision is not None and decision.outcome == "block", (
        "an ambiguity note exempted the root-worktree-on-non-main guard; got "
        f"{decision.outcome if decision else None!r}"
    )
    assert "RootWorktreeNotOnMainError" in (decision.reason or ""), f"blocked for the wrong reason: {decision.reason!r}"


def test_ambiguity_note_does_not_exempt_the_probe_error_gate(tmp_path: Path) -> None:
    """Ordering pin: could-not-determine stays fail-closed under ambiguity.

    ``probe_error`` values outside the allow-list mean the probe could not
    answer at all. That is a different failure from "answered, but ambiguously",
    and the valve must not launder one into the other.
    """
    primary, feature_root = _make_two_worktrees(tmp_path)
    context = ActiveTaskContext(
        task_ref="internal",
        target_branch="feature/ambiguity-drift",
        target_worktree=str(feature_root),
        primary_worktree=str(primary),
        resolution_note=NOTE,
        probe_error="handoff_probe_exploded",
    )

    decision = evaluate_payload(_drifting_payload(primary), workspace_root=primary, active_task=context)

    assert decision is not None and decision.outcome == "block", (
        "an ambiguity note downgraded a non-allowlisted probe_error from block; "
        f"got {decision.outcome if decision else None!r}"
    )


def test_handoff_probe_locked_allows_edit(tmp_path: Path) -> None:
    """Transient sqlite locked/busy must not hard-block every Edit/Write.

    Protocol sys.path made the real DB probe reachable under bare python3; a
    concurrent writer locking the DB is environmental, not identity failure.
    """
    primary, _feature_root = _make_two_worktrees(tmp_path)
    context = ActiveTaskContext(
        task_ref=None,
        target_worktree=None,
        target_branch=None,
        primary_worktree=str(primary),
        probe_error="handoff_probe_locked",
    )

    decision = evaluate_payload(_drifting_payload(primary), workspace_root=primary, active_task=context)

    assert decision is None, (
        "handoff_probe_locked must be allowlisted so a busy DB does not "
        f"hard-block edits; got {decision.outcome if decision else None!r} "
        f"reason={getattr(decision, 'reason', None)!r}"
    )


def test_handoff_probe_ambiguous_allows_edit(tmp_path: Path) -> None:
    """Ambiguous active task is recoverable (make task-reap) and must allow.

    Previously raised ValueError → unconditional block; now a returned token
    on the allowlist so recovery tooling can still edit.
    """
    primary, _feature_root = _make_two_worktrees(tmp_path)
    context = ActiveTaskContext(
        task_ref=None,
        target_worktree=None,
        target_branch=None,
        primary_worktree=str(primary),
        probe_error="handoff_probe_ambiguous",
        resolution_note="Ambiguous active task: multiple live rows",
    )

    decision = evaluate_payload(_drifting_payload(primary), workspace_root=primary, active_task=context)

    assert decision is None, (
        "handoff_probe_ambiguous must be allowlisted; got "
        f"{decision.outcome if decision else None!r} "
        f"reason={getattr(decision, 'reason', None)!r}"
    )


def test_unrecognised_probe_error_still_blocks(tmp_path: Path) -> None:
    """Control: unknown tokens stay fail-closed [AGT-10].

    Proves the locked/ambiguous allowlist is not a blanket allow of every
    probe_error string. Edit targets the resolved worktree so path-drift cannot
    fire; the non-allowlisted token is the sole block-worthy property
    [RELAND-REV-C-02].
    """
    primary, feature_root = _make_two_worktrees(tmp_path)
    unknown = "handoff_probe_totally_unknown_token_xyz"
    context = ActiveTaskContext(
        task_ref="internal",
        target_branch="feature/ambiguity-drift",
        target_worktree=str(feature_root),
        primary_worktree=str(primary),
        probe_error=unknown,
    )
    # Path inside the task target — ordinary drift arm must not fire.
    (feature_root / "docs" / "scopes").mkdir(parents=True, exist_ok=True)
    payload = {
        "toolName": "Edit",
        "toolInput": {"file_path": str(feature_root / "docs" / "scopes" / "in-target.md")},
    }

    decision = evaluate_payload(payload, workspace_root=primary, active_task=context)

    assert decision is not None and decision.outcome == "block", (
        f"unrecognised probe_error must still block (no blanket allow); got {decision.outcome if decision else None!r}"
    )
    assert unknown in (decision.reason or ""), (
        "block reason must name the non-allowlisted token so the probe_error "
        f"gate (not path-drift) is what fired; got {decision.reason!r}"
    )


@pytest.mark.parametrize("value", ["0", "false", "off", "no", "FALSE", " Off "])
def test_kill_switch_disables_the_valve(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """The operator switch that forces fail-closed resolution."""
    monkeypatch.setenv("WORKBAY_GUARD_AMBIGUITY_FALLBACK", value)
    assert atc._ambiguity_fallback_disabled() is True


@pytest.mark.parametrize("value", ["1", "true", "on", ""])
def test_kill_switch_left_on_keeps_the_valve(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    """Control: only the explicit off-tokens disable it, so the default stands."""
    monkeypatch.setenv("WORKBAY_GUARD_AMBIGUITY_FALLBACK", value)
    assert atc._ambiguity_fallback_disabled() is False


def test_without_a_resolution_note_drift_still_blocks(tmp_path: Path) -> None:
    """Control: the valve must not leak into the unambiguous path.

    Same fixture as the fallback arm with the note removed. If this turns green
    only because everything now falls back, the guard has been retired rather
    than refined.
    """
    primary, feature_root = _make_two_worktrees(tmp_path)
    context = ActiveTaskContext(
        task_ref="internal",
        target_branch="feature/ambiguity-drift",
        target_worktree=str(feature_root),
        primary_worktree=str(primary),
    )

    decision = evaluate_payload(_drifting_payload(primary), workspace_root=primary, active_task=context)

    assert decision is not None and decision.outcome == "block", (
        f"unambiguous drift stopped blocking; got {decision.outcome if decision else None!r}"
    )


def test_edit_into_the_target_worktree_is_still_allowed(tmp_path: Path) -> None:
    """Control: the guard still permits work in the task's own worktree."""
    primary, feature_root = _make_two_worktrees(tmp_path)
    (feature_root / "docs").mkdir(parents=True, exist_ok=True)
    context = ActiveTaskContext(
        task_ref="internal",
        target_branch="feature/ambiguity-drift",
        target_worktree=str(feature_root),
        primary_worktree=str(primary),
    )

    decision = evaluate_payload(
        {
            "toolName": "Edit",
            "toolInput": {"file_path": str(feature_root / "docs" / "ok.md")},
        },
        workspace_root=primary,
        active_task=context,
    )

    assert decision is None, f"an in-target edit was not allowed: {decision!r}"


_LEDGER_SCHEMA = """
CREATE TABLE handoff_state (
    task_ref TEXT PRIMARY KEY,
    objective TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL,
    target_branch TEXT,
    target_worktree_path TEXT,
    task_plan_path TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE worktree_lanes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref TEXT NOT NULL,
    lane_id TEXT NOT NULL,
    status TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


def _seed_ledger(primary: Path, rows: list[tuple[str, str, Path, str]]) -> None:
    state = primary / ".task-state"
    state.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(state / "handoff.db")
    try:
        conn.executescript(_LEDGER_SCHEMA)
        conn.executemany(
            "INSERT INTO handoff_state (task_ref, status, target_branch, target_worktree_path, updated_at) "
            "VALUES (?, 'in_progress', ?, ?, ?)",
            [(ref, branch, str(worktree), updated) for ref, branch, worktree, updated in rows],
        )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.parametrize("edit_deadline", [1.0, None], ids=["edit-deadline", "unbounded"])
@pytest.mark.parametrize("process_dir", ["primary", "feature"])
def test_feature_shell_write_into_primary_blocks_wherever_the_hook_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, process_dir: str, edit_deadline: float | None
) -> None:
    """SECD-03 end to end: the shell's worktree, not the hook's directory, picks the task.

    A hook process whose own directory was the primary checkout resolved the
    primary's task for a Bash command issued from the feature worktree, so a
    write from that shell into the primary checkout was allowed.
    """
    primary, feature = _make_two_worktrees(tmp_path)
    for name in (
        "ALT_ALLOW_WORKTREE_DRIFT",
        "WORKBAY_HANDOFF_STATE_DIR",
        "WORKBAY_LANE_ID",
        "WORKBAY_HANDOFF_ACTIVE_TASK",
        "WORKBAY_GUARD_AMBIGUITY_FALLBACK",
    ):
        monkeypatch.delenv(name, raising=False)
    _seed_ledger(
        primary,
        [
            ("internal", "main", primary, "2026-12-31 00:00:00"),
            ("internal", "feature/ambiguity-drift", feature, "2026-12-01 00:00:00"),
        ],
    )

    def no_package_probe(*_args: object) -> None:
        pytest.fail("the read-only ledger answers; the package probe must not run")

    monkeypatch.setattr(atc, "_load_active_task_via_handoff", no_package_probe)
    monkeypatch.setattr(atc, "_load_bounded_handoff", no_package_probe)
    monkeypatch.chdir(primary if process_dir == "primary" else feature)
    payload = {"tool_name": "Bash", "tool_input": {"command": f"sed -i 's/seed/drift/' {primary / 'README.md'}"}}

    decision = evaluate_payload(payload, workspace_root=feature, edit_deadline=edit_deadline)

    assert decision is not None and decision.outcome == "block", (
        f"a write from the feature shell into the primary checkout must block; got {decision!r}"
    )
    assert decision.task_ref == "internal"
