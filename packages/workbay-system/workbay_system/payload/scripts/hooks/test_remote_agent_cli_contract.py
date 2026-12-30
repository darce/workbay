"""Verify the shell guard's contract and tracked hook registrations."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
PAYLOAD = Path("packages/workbay-system/workbay_system/payload")
CONTRACT = Path("docs/workbay/contracts/harness-protocol.yaml")
SIBLING = "bash-remote-gate-routing"
GUARD = "bash-remote-agent-cli"
HANDLER = f"guard-{GUARD}.py"
HARNESS_COMMANDS = {
    f"{harness}_command" for harness in ("claude", "vscode", "codex", "cursor", "grok", "agy")
}

HOOK_RENDERS = (
    Path(".claude/settings.hooks.json"),
    Path(".codex/hooks.json"),
    Path(".github/hooks/terminal-guard.json"),
)
CONTRACTS = [CONTRACT]
RENDERS = list(HOOK_RENDERS)
if (ROOT / PAYLOAD).is_dir():
    CONTRACTS.append(PAYLOAD / CONTRACT)
    RENDERS.extend([Path(".claude/settings.json"), *(PAYLOAD / path for path in HOOK_RENDERS)])


def _assert_contract(path: Path) -> None:
    rows = yaml.safe_load(path.read_text())["hooks"]["pre_tool_use"]
    ids = [row["id"] for row in rows]
    assert ids.count(GUARD) == 1, f"expected one {GUARD} PreToolUse row"
    assert ids.index(GUARD) == ids.index(SIBLING) + 1
    sibling = rows[ids.index(SIBLING)]
    guard = rows[ids.index(GUARD)]
    assert HARNESS_COMMANDS <= sibling.keys()
    assert guard == {
        **sibling,
        "id": GUARD,
        "status_message": "Guarding remote agent CLI routing",
        "timeout": 45,
        **{key: sibling[key].replace(f"guard-{SIBLING}.py", HANDLER) for key in HARNESS_COMMANDS},
    }
    assert guard.get("fail_mode") == "closed", f"{GUARD} must declare fail_mode: closed (SSHGUARD-G2-09)"
    assert all(HANDLER in guard[key] for key in HARNESS_COMMANDS)


@pytest.mark.parametrize("path", CONTRACTS, ids=str)
def test_remote_agent_cli_contract(path: Path) -> None:
    _assert_contract(ROOT / path)


def test_contract_assertion_rejects_removed_guard(tmp_path: Path) -> None:
    contract = yaml.safe_load((ROOT / CONTRACT).read_text())
    rows = contract["hooks"]["pre_tool_use"]
    contract["hooks"]["pre_tool_use"] = [row for row in rows if row["id"] != GUARD]
    mutated = tmp_path / CONTRACT.name
    mutated.write_text(yaml.safe_dump(contract))

    with pytest.raises(AssertionError, match=f"expected one {GUARD} PreToolUse row"):
        _assert_contract(mutated)


@pytest.mark.parametrize("path", RENDERS, ids=str)
def test_remote_agent_cli_pre_tool_use_registration(path: Path) -> None:
    entries = json.loads((ROOT / path).read_text())["hooks"]["PreToolUse"]
    registrations = [
        (entry.get("matcher"), hook["command"])
        for entry in entries
        for hook in entry.get("hooks", [entry])
    ]
    (sibling,) = [
        (matcher, command)
        for matcher, command in registrations
        if f"guard-{SIBLING}.py" in command
    ]
    matcher, command = sibling
    expected = (matcher, command.replace(f"guard-{SIBLING}.py", HANDLER))
    assert registrations.count(expected) == 1, f"{path} must register {HANDLER} once"
