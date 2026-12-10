"""Tests for the SessionStart coherence self-check (internal).

For already-installed Claude workspaces the wrapper only engages once
configs are re-rendered; this SessionStart hook surfaces dangling hook
references at session start instead. Always exits 0 — it warns via
``additionalContext``, never blocks a session.
"""

from __future__ import annotations

import json
import os
import runpy
import subprocess
import sys
from pathlib import Path

import pytest

HOOK_SCRIPT = Path(__file__).parent / "coherence-self-check.py"


def _run(root: Path) -> subprocess.CompletedProcess:
    env = os.environ.copy()
    env["CLAUDE_PROJECT_DIR"] = str(root)
    return subprocess.run(
        [sys.executable, str(HOOK_SCRIPT)],
        input="{}",
        capture_output=True,
        text=True,
        timeout=15,
        cwd=root,
        env=env,
    )


def _workspace(tmp_path: Path) -> Path:
    root = tmp_path / "ws"
    (root / ".github" / "hooks").mkdir(parents=True)
    (root / "scripts" / "hooks").mkdir(parents=True)
    return root


def _config(commands: list[str]) -> str:
    return json.dumps(
        {
            "hooks": {
                "PreToolUse": [
                    {"matcher": "Bash", "type": "command", "command": c}
                    for c in commands
                ]
            }
        }
    )


@pytest.mark.parametrize(
    ("claude", "grok", "expected"),
    [("/claude", "/grok", "/claude"), (" ", "/grok", "/grok"), ("", "", None)],
    ids=["claude-first", "grok-fallback", "cwd-fallback"],
)
def test_workspace_root_preserves_anchor_order(
    monkeypatch: pytest.MonkeyPatch, claude: str, grok: str, expected: str | None
) -> None:
    monkeypatch.setenv("CLAUDE_PROJECT_DIR", claude)
    monkeypatch.setenv("GROK_WORKSPACE_ROOT", grok)
    workspace_root = runpy.run_path(str(HOOK_SCRIPT))["_workspace_root"]
    assert workspace_root() == (expected or os.getcwd())


def test_coherent_workspace_silent_exit_0(tmp_path: Path) -> None:
    root = _workspace(tmp_path)
    (root / "scripts" / "hooks" / "guard-ok.py").write_text("print('ok')\n")
    (root / ".github" / "hooks" / "terminal-guard.json").write_text(
        _config(["python3 scripts/hooks/guard-ok.py"])
    )

    result = _run(root)

    assert result.returncode == 0
    assert result.stdout == ""


def test_dangling_reference_warns_via_additional_context(tmp_path: Path) -> None:
    root = _workspace(tmp_path)
    (root / ".github" / "hooks" / "terminal-guard.json").write_text(
        _config(["python3 scripts/hooks/deleted-guard.py"])
    )

    result = _run(root)

    assert result.returncode == 0
    payload = json.loads(result.stdout)
    context = payload["hookSpecificOutput"]["additionalContext"]
    assert payload["hookSpecificOutput"]["hookEventName"] == "SessionStart"
    assert "deleted-guard.py" in context
    assert "coherence" in context.lower()


def test_wrapper_two_path_form_checks_handler_argument(tmp_path: Path) -> None:
    """The implementation note rendered form is two-path; a dangling handler behind a
    healthy wrapper must still be reported."""
    root = _workspace(tmp_path)
    (root / "scripts" / "hooks" / "_run_guard.py").write_text("pass\n")
    (root / ".github" / "hooks" / "terminal-guard.json").write_text(
        _config(["python3 scripts/hooks/_run_guard.py scripts/hooks/gone.py"])
    )

    result = _run(root)

    assert result.returncode == 0
    payload = json.loads(result.stdout)
    assert "gone.py" in payload["hookSpecificOutput"]["additionalContext"]


@pytest.mark.parametrize(
    "flags",
    [
        "--event PreToolUse --tools invoke_subagent,swarm",
        "--event=PreToolUse --tools=invoke_subagent,swarm",
        "--event events/ignored.py --tools tools/ignored.sh",
    ],
    ids=["separate-values", "equals", "path-like-values"],
)
def test_bound_agy_runner_checks_installed_handler(tmp_path: Path, flags: str) -> None:
    root = _workspace(tmp_path)
    handler = root / "scripts" / "hooks" / "guard-agent-remote-only-implementation.py"
    handler.write_text("pass\n")
    command = f"python3 ./hooks/run.py {flags} {handler.name}"
    config = root / ".workbay/generated/plugins/workbay-system/effective/agy/hooks.json"
    runner = config.parent / "hooks" / "run.py"
    runner.parent.mkdir(parents=True)
    runner.write_text("pass\n")
    config.write_text(json.dumps({"workbay-guards": {"PreToolUse": [{"hooks": [{"command": command}]}]}}))

    result = _run(root)
    assert result.returncode == 0
    assert result.stdout == ""

    handler.unlink()
    (root / handler.name).write_text("pass\n")
    result = _run(root)
    assert result.returncode == 0
    context = json.loads(result.stdout)["hookSpecificOutput"]["additionalContext"]
    assert context.splitlines()[1:] == [f"- {config.relative_to(root)}: `{command}` -> {handler.name}"]


_AGY_CONFIG = ".workbay/generated/plugins/workbay-system/effective/agy/hooks.json"
_BINDING = "--event PreToolUse --tools invoke_subagent,swarm"


def _agy_command(root: Path, command: str, config: str = _AGY_CONFIG) -> Path:
    path = root / config
    runner = path.parent / "hooks" / "run.py"
    runner.parent.mkdir(parents=True, exist_ok=True)
    runner.write_text("pass\n")
    path.write_text(json.dumps({"workbay-guards": {"PreToolUse": [{"hooks": [{"command": command}]}]}}))
    return path


def _reported(root: Path) -> list[str]:
    result = _run(root)
    assert result.returncode == 0
    if not result.stdout:
        return []
    return json.loads(result.stdout)["hookSpecificOutput"]["additionalContext"].splitlines()[1:]


@pytest.mark.parametrize(
    ("argv", "reported"),
    [
        (_BINDING, "<missing handler>"),
        ("--event=PreToolUse --tools=invoke_subagent,swarm", "<missing handler>"),
        ("--event PreToolUse --tools", "<missing handler>"),
        (f"{_BINDING} ''", "<missing handler>"),
        (f"{_BINDING} --extra", "--extra"),
        ("--event=PreToolUse --tools=invoke_subagent,swarm -guard.py", "-guard.py"),
        (f"{_BINDING} ' guard.py'", " guard.py"),
        (f"{_BINDING} 'guard.py '", "guard.py "),
        (f"{_BINDING} ../scripts/hooks/guard.py", "../scripts/hooks/guard.py"),
        (f"{_BINDING} ..", ".."),
    ],
    ids=[
        "absent",
        "absent-equals",
        "flag-value-absent",
        "empty",
        "flag-prefixed",
        "dash-prefixed-present",
        "leading-space",
        "trailing-space",
        "slash",
        "dot-dot",
    ],
)
def test_bound_agy_runner_warns_on_missing_or_noncanonical_handler(tmp_path: Path, argv: str, reported: str) -> None:
    """implementation note A2-R2: doctor errors and the runtime denies these; SessionStart must warn."""
    root = _workspace(tmp_path)
    for name in ("-guard.py", "guard.py"):
        (root / "scripts" / "hooks" / name).write_text("pass\n")
    command = f"python3 ./hooks/run.py {argv}"
    config = _agy_command(root, command)

    assert _reported(root) == [f"- {config.relative_to(root)}: `{command}` -> {reported}"]


@pytest.mark.parametrize(
    "prefix",
    [
        "python3",
        "exec python3",
        "exec -- python3",
        "command python3",
        "command -p -- python3",
        "env FOO=1 python3",
        "FOO=1 python3",
        "env -i -u HOME -C . -- BAR=2 python3",
        "/usr/bin/env -0 FOO=1 python3",
        "python3 -X dev -W ignore --check-hash-based-pycs never -I --",
        "python3 -Wd -Xutf8 -u",
        "{root}/bin/python3.12",
        "python",
    ],
)
def test_invoked_runner_is_found_behind_launchers_and_python_options(tmp_path: Path, prefix: str) -> None:
    root = _workspace(tmp_path)
    (root / "bin").mkdir()
    (root / "bin" / "python3.12").write_text("")
    prefix = prefix.format(root=root)
    command = f"{prefix} ./hooks/run.py {_BINDING} guard.py"
    config = _agy_command(root, command)

    assert _reported(root) == [f"- {config.relative_to(root)}: `{command}` -> guard.py"]
    (root / "scripts" / "hooks" / "guard.py").write_text("pass\n")
    assert _reported(root) == []


@pytest.mark.parametrize(
    "command",
    [
        f"python3 -m ./hooks/run.py {_BINDING} gone",
        f"python3 -c pass ./hooks/run.py {_BINDING} gone",
        f"command -v python3 ./hooks/run.py {_BINDING} gone",
        f"bin/python3 ./hooks/run.py {_BINDING} gone",
        f"node ./hooks/run.py {_BINDING} gone",
    ],
    ids=["module", "inline-program", "command-lookup", "relative-interpreter", "other-program"],
)
def test_runner_word_that_is_not_invoked_names_no_handler(tmp_path: Path, command: str) -> None:
    root = _workspace(tmp_path)
    (root / "bin").mkdir()
    (root / "bin" / "python3").write_text("")
    _agy_command(root, command)

    assert _reported(root) == []


def test_trailing_runner_argument_is_not_a_second_invocation(tmp_path: Path) -> None:
    """A handler may receive ./hooks/run.py as an argument; only the invoked runner names a handler."""
    root = _workspace(tmp_path)
    (root / "scripts" / "hooks" / "guard.py").write_text("pass\n")
    _agy_command(root, f"python3 ./hooks/run.py {_BINDING} guard.py ./hooks/run.py")

    assert _reported(root) == []


def test_agy_handler_resolves_only_from_installed_hooks_not_plugin_local(tmp_path: Path) -> None:
    root = _workspace(tmp_path)
    command = f"python3 ./hooks/run.py {_BINDING} guard.py"
    config = _agy_command(root, command)
    (config.parent / "hooks" / "guard.py").write_text("pass\n")

    assert _reported(root) == [f"- {config.relative_to(root)}: `{command}` -> guard.py"]
    (root / "scripts" / "hooks" / "guard.py").write_text("pass\n")
    assert _reported(root) == []


def test_agy_handler_without_suffix_finds_python_hook(tmp_path: Path) -> None:
    root = _workspace(tmp_path)
    (root / "scripts" / "hooks" / "guard.py").write_text("pass\n")
    _agy_command(root, f"python3 ./hooks/run.py {_BINDING} guard")

    assert _reported(root) == []


def test_non_agy_plugin_handler_resolves_plugin_local(tmp_path: Path) -> None:
    root = _workspace(tmp_path)
    config_name = ".workbay/generated/plugins/workbay-system/effective/other/hooks.json"
    command = f"python3 ./hooks/run.py {_BINDING} guard.py"
    config = _agy_command(root, command, config_name)

    assert _reported(root) == [f"- {config.relative_to(root)}: `{command}` -> guard.py"]
    (config.parent / "hooks" / "guard.py").write_text("pass\n")
    assert _reported(root) == []


def test_agy_handler_escaping_the_workspace_is_reported(tmp_path: Path) -> None:
    root = _workspace(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "guard.py").write_text("pass\n")
    (root / "scripts" / "hooks" / "guard.py").symlink_to(outside / "guard.py")
    command = f"python3 ./hooks/run.py {_BINDING} guard.py"
    config = _agy_command(root, command)

    assert _reported(root) == [f"- {config.relative_to(root)}: `{command}` -> guard.py"]


def test_agy_hooks_directory_escaping_the_workspace_is_reported(tmp_path: Path) -> None:
    root = _workspace(tmp_path)
    outside = tmp_path / "outside-hooks"
    outside.mkdir()
    (outside / "guard.py").write_text("pass\n")
    (root / "scripts" / "hooks").rmdir()
    (root / "scripts" / "hooks").symlink_to(outside, target_is_directory=True)
    command = f"python3 ./hooks/run.py {_BINDING} guard.py"
    config = _agy_command(root, command)

    assert _reported(root) == [f"- {config.relative_to(root)}: `{command}` -> guard.py"]


def test_no_configs_silent_exit_0(tmp_path: Path) -> None:
    root = _workspace(tmp_path)

    result = _run(root)

    assert result.returncode == 0
    assert result.stdout == ""


def test_unreadable_config_never_blocks(tmp_path: Path) -> None:
    root = _workspace(tmp_path)
    (root / ".github" / "hooks" / "terminal-guard.json").write_text("{not json")

    result = _run(root)

    assert result.returncode == 0


def _git(cwd: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "user.email=t@example.com", "-c", "user.name=T", *args],  # noqa: S607
        cwd=cwd,
        check=True,
        capture_output=True,
        timeout=30,
    )


def _linked_worktree(tmp_path: Path) -> tuple[Path, Path]:
    """Mirror workbay_bootstrap.adopt.adopt_worktree's scripts/hooks layout."""
    primary = tmp_path / "primary"
    primary.mkdir()
    _git(primary, "init", "--initial-branch=main")
    (primary / "seed.txt").write_text("seed\n")
    _git(primary, "add", "-A")
    _git(primary, "commit", "-m", "seed")
    (primary / ".workbay-bootstrap.json").write_text("{}\n")
    hooks = primary / ".workbay" / "remote" / "scripts" / "hooks"
    hooks.mkdir(parents=True)
    (hooks / "guard.py").write_text("pass\n")
    worktree = tmp_path / "wt"
    _git(primary, "worktree", "add", str(worktree))
    (worktree / "scripts").mkdir()
    (worktree / "scripts" / "hooks").symlink_to(
        Path("..", "..", "primary", ".workbay", "remote", "scripts", "hooks"), target_is_directory=True
    )
    return primary, worktree


def test_agy_handler_in_adopted_linked_worktree_resolves(tmp_path: Path) -> None:
    """[API-09]: adopted worktrees link scripts/hooks to the primary's clone."""
    _primary, worktree = _linked_worktree(tmp_path)
    _agy_command(worktree, f"python3 ./hooks/run.py {_BINDING} guard.py")
    _agy_command(worktree, "python3 ./hooks/run.py guard", _AGY_CONFIG.replace("hooks.json", "hooks-unbound.json"))

    assert _reported(worktree) == []


def test_agy_handler_without_bootstrap_primary_marker_is_reported(tmp_path: Path) -> None:
    primary, worktree = _linked_worktree(tmp_path)
    (primary / ".workbay-bootstrap.json").unlink()
    command = f"python3 ./hooks/run.py {_BINDING} guard.py"
    config = _agy_command(worktree, command)

    assert _reported(worktree) == [f"- {config.relative_to(worktree)}: `{command}` -> guard.py"]


def test_agy_handler_behind_poisoned_primary_remote_is_reported(tmp_path: Path) -> None:
    """[SECD-05]: a primary .workbay/remote symlinked outside the primary is untrusted."""
    primary, worktree = _linked_worktree(tmp_path)
    escaped = tmp_path / "escaped-remote"
    (primary / ".workbay" / "remote").rename(escaped)
    (primary / ".workbay" / "remote").symlink_to(escaped, target_is_directory=True)
    command = f"python3 ./hooks/run.py {_BINDING} guard.py"
    config = _agy_command(worktree, command)

    assert (worktree / "scripts" / "hooks" / "guard.py").is_file()
    assert _reported(worktree) == [f"- {config.relative_to(worktree)}: `{command}` -> guard.py"]


def test_agy_handler_symlinked_out_of_adopted_hooks_is_reported(tmp_path: Path) -> None:
    primary, worktree = _linked_worktree(tmp_path)
    outside = tmp_path / "outside.py"
    outside.write_text("pass\n")
    (primary / ".workbay" / "remote" / "scripts" / "hooks" / "leak.py").symlink_to(outside)
    command = f"python3 ./hooks/run.py {_BINDING} leak.py"
    config = _agy_command(worktree, command)

    assert _reported(worktree) == [f"- {config.relative_to(worktree)}: `{command}` -> leak.py"]


def test_agy_handler_in_package_payload_resolves_and_other_roots_do_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Package installs link scripts/hooks to workbay_system.data_root()/scripts/hooks."""
    site = tmp_path / "site"
    package_hooks = site / "workbay_system" / "payload" / "scripts" / "hooks"
    package_hooks.mkdir(parents=True)
    (site / "workbay_system" / "__init__.py").write_text("raise SystemExit('must not be imported')\n")
    (package_hooks / "guard.py").write_text("pass\n")
    monkeypatch.setenv("PYTHONPATH", str(site))
    root = _workspace(tmp_path)
    (root / "scripts" / "hooks").rmdir()
    (root / "scripts" / "hooks").symlink_to(package_hooks, target_is_directory=True)
    command = f"python3 ./hooks/run.py {_BINDING} guard.py"
    config = _agy_command(root, command)

    assert _reported(root) == []
    (root / "scripts" / "hooks").unlink()
    (root / "scripts" / "hooks").symlink_to(site / "workbay_system" / "payload" / "scripts", target_is_directory=True)
    (site / "workbay_system" / "payload" / "scripts" / "guard.py").write_text("pass\n")
    assert _reported(root) == [f"- {config.relative_to(root)}: `{command}` -> guard.py"]
