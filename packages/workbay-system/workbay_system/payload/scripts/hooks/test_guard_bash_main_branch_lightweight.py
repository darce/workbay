"""Regression coverage for Bash main-branch enforcement and checkout probes.

Drive the hook as a subprocess against temporary repositories that use the
production contract:

- **Plain branch creation is allowed.** ``git checkout -b
  feature/internal-03-smoke`` from a main worktree must exit 0 — the
  surface 4 friction in the parent scope was operators expecting this
  path to be blocked. The Bash scanner does not write to a protected
  path here, so it must pass through.
- **Bash writes to protected code paths still block.** A ``sed -i`` or
  redirect that targets a ``packages/**/*.py`` file is still a real
  bypass of the file-mutation PreToolUse hook, and must continue to
  exit 2.
- **The legacy planning-artefact surface still blocks Bash writes.**
  ``protected_main_surfaces`` was retained in the contract during the
  internal transition for back-compat with this scanner; an ``echo > ``
  to ``docs/scopes/foo.md`` must still trip the hook so first-edit
  isolation does not regress via the Bash bypass.

State-file Bash writes (``echo > CURRENT_TASK.json``,
``rm .task-state/handoff.db``) are intentionally NOT asserted here:
their enforcement surface is the post-merge ``check-main-clean``
tripwire (implementation note). Extending the Bash scanner to also block state
surfaces is a follow-up scope edit, recorded in the slice-close
rationale.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest


# Resolve against this test file's directory so the same constants work from the
# root tree (scripts/hooks/) and the packaged payload twin.
HOOK_SCRIPT = Path(__file__).resolve().parent / "guard-bash-main-branch.py"
PACKAGE_ROOT = Path(__file__).resolve().parents[2]
CONTRACT_SOURCE = PACKAGE_ROOT / "docs" / "workbay" / "contracts" / "harness-protocol.yaml"


def _seed_contract(repo: Path) -> None:
    target = repo / "docs" / "workbay" / "contracts" / "harness-protocol.yaml"
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(CONTRACT_SOURCE, target)


def _git(*args: str, cwd: Path) -> None:
    subprocess.run(
        ["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
        check=True,
        capture_output=True,
        text=True,
    )


@pytest.fixture
def main_repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True)
    _seed_contract(repo)
    (repo / "README.md").write_text("hello\n", encoding="utf-8")
    _git("add", "-A", cwd=repo)
    _git("commit", "-q", "-m", "init", cwd=repo)
    return repo


def _invoke(repo: Path, command: str, *, workdir: Path | None = None) -> subprocess.CompletedProcess[str]:
    tool_input = {"command": command}
    if workdir is not None:
        tool_input["workdir"] = str(workdir)
    payload = {"toolName": "Bash", "toolInput": tool_input}
    env = os.environ.copy()
    env["WORKBAY_TERMINAL_GUARD_RECORD"] = f"{shlex.quote(sys.executable)} -c pass"
    return subprocess.run(
        [sys.executable, str(HOOK_SCRIPT)],
        cwd=repo,
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )


# ---------------------------------------------------------------------------
# Pass-through: plain branch creation from main must not block.
# ---------------------------------------------------------------------------


def test_plain_branch_creation_allowed_on_main(main_repo: Path) -> None:
    proc = _invoke(main_repo, "git checkout -b feature/internal-03-smoke")
    assert proc.returncode == 0, (
        "plain `git checkout -b feature/<task>` from main must not be blocked; "
        f"stderr=\n{proc.stderr}"
    )
    assert "BLOCKED" not in proc.stderr


def test_maint_branch_creation_allowed_on_main(main_repo: Path) -> None:
    proc = _invoke(main_repo, "git checkout -b MAINT-cleanup-2026-05-23")
    assert proc.returncode == 0, proc.stderr
    assert "BLOCKED" not in proc.stderr


def test_branch_creation_with_set_upstream_allowed(main_repo: Path) -> None:
    proc = _invoke(main_repo, "git checkout -b feature/internal-03-smoke && git push -u origin HEAD")
    assert proc.returncode == 0, proc.stderr


# ---------------------------------------------------------------------------
# Hard-block regression: Bash writes to protected code/planning surfaces.
# ---------------------------------------------------------------------------


def test_sed_in_place_on_code_file_still_blocked(main_repo: Path) -> None:
    proc = _invoke(main_repo, "sed -i 's/x/y/' packages/foo/bar.py")
    assert proc.returncode == 2, (
        "sed -i on a packages/**/*.py path on main must still hard-block; "
        f"stdout=\n{proc.stdout}\nstderr=\n{proc.stderr}"
    )
    assert "BLOCKED" in proc.stderr
    assert "packages/foo/bar.py" in proc.stderr


def test_redirect_to_planning_artifact_still_blocked(main_repo: Path) -> None:
    proc = _invoke(main_repo, 'echo "draft" > docs/scopes/new-scope.md')
    assert proc.returncode == 2, (
        "Bash redirect to a planning artefact on main must still hard-block via "
        "the legacy `protected_main_surfaces` surface; "
        f"stdout=\n{proc.stdout}\nstderr=\n{proc.stderr}"
    )
    assert "BLOCKED" in proc.stderr
    assert "docs/scopes/new-scope.md" in proc.stderr


def test_rm_on_protected_code_file_still_blocked(main_repo: Path) -> None:
    proc = _invoke(main_repo, "rm packages/foo/bar.py")
    assert proc.returncode == 2, proc.stderr
    assert "BLOCKED" in proc.stderr


# ---------------------------------------------------------------------------
# Non-protected commands stay non-blocking.
# ---------------------------------------------------------------------------


def test_read_only_command_not_blocked(main_repo: Path) -> None:
    proc = _invoke(main_repo, "git status --porcelain")
    assert proc.returncode == 0, proc.stderr


def _git_starts(trace: Path) -> list[list[str]]:
    events = (json.loads(line) for line in trace.read_text().splitlines())
    return [event["argv"] for event in events if event["event"] == "start"]


@pytest.mark.parametrize("explicit_workdir", [False, True])
def test_read_only_command_uses_one_checkout_probe(
    main_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, explicit_workdir: bool
) -> None:
    trace = tmp_path / "git-trace.jsonl"
    monkeypatch.setenv("GIT_TRACE2_EVENT", str(trace))

    proc = _invoke(main_repo, "git status --short", workdir=main_repo.resolve() if explicit_workdir else None)

    assert proc.returncode == 0, proc.stderr
    starts = _git_starts(trace)
    assert len(starts) == 1, starts


def test_distinct_session_checkout_keeps_its_own_probe_and_write_scan(
    main_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    linked = (tmp_path / "linked").resolve()
    _git("worktree", "add", "-qb", "feature/selected", str(linked), cwd=main_repo)
    trace = tmp_path / "git-trace.jsonl"
    with monkeypatch.context() as env:
        env.setenv("GIT_TRACE2_EVENT", str(trace))
        proc = _invoke(main_repo, "git status --short", workdir=linked)

    assert proc.returncode == 0, proc.stderr
    starts = _git_starts(trace)
    assert len(starts) == 2, starts

    protected = main_repo / "packages/foo/bar.py"
    proc = _invoke(main_repo, f"echo x > {shlex.quote(str(protected))}", workdir=linked)
    assert proc.returncode == 2, proc.stderr
    assert f"checkout {main_repo.resolve()}" in proc.stderr


@pytest.mark.parametrize("unborn", [False, True], ids=["detached", "unborn"])
def test_unresolved_revision_still_checks_branch_and_blocks_write(
    main_repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unborn: bool
) -> None:
    if unborn:
        _git("switch", "--orphan", "master", cwd=main_repo)
        _seed_contract(main_repo)
    else:
        _git("switch", "--detach", cwd=main_repo)
    trace = tmp_path / "git-trace.jsonl"
    monkeypatch.setenv("GIT_TRACE2_EVENT", str(trace))

    proc = _invoke(main_repo, "echo x > packages/foo/bar.py")

    assert proc.returncode == 2, proc.stderr
    label = "master" if unborn else "detached HEAD"
    assert label in proc.stderr
    starts = _git_starts(trace)
    # Discovery, the fallback branch check, and the independent write-path check.
    assert len(starts) == 3, starts
    assert starts[1][-2:] == ["branch", "--show-current"]


def test_pytest_invocation_not_blocked(main_repo: Path) -> None:
    proc = _invoke(main_repo, "pytest packages/foo/tests -q")
    assert proc.returncode == 0, proc.stderr
