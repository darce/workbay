"""Lane-local tests for the raw SSH agent CLI hook."""

from __future__ import annotations

import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

_HOOKS = Path(__file__).resolve().parent
_HANDLER = "guard-bash-remote-agent-cli.py"
_PROJECTION = "_remote_agent_clis.json"
_BYPASS = "WORKBAY_ALLOW_RAW_REMOTE_AGENT_CLI"
_AUDIT = Path(".task-state/remote_agent_cli_guard_bypass.jsonl")
_CLIS = {
    "agy": ["agy-remote"],
    "claude": ["claude-api-remote", "claude-remote"],
    "codex": ["codex-remote"],
    "cursor-agent": ["cursor-remote"],
}
_RAW = """ssh gate@remote-host 'claude -p "say OK"'"""
_DIRECT = "raw_remote_agent_cli"
_OPAQUE = "raw_remote_agent_cli_unmodelled_form"


@pytest.fixture
def guard(monkeypatch):
    monkeypatch.delenv(_BYPASS, raising=False)
    spec = importlib.util.spec_from_file_location("remote_agent_cli_guard_for_test", _HOOKS / _HANDLER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    ("command", "reason", "cli"),
    [
        (_RAW, _DIRECT, "claude"),
        ('ssh -o BatchMode=yes gate@h "cd /tmp/x && /home/gate/.local/bin/claude -p x --model m"',
         _DIRECT, "claude"),
        ("ssh gate@h 'claude auth status'", _DIRECT, "claude"),
        ("ssh gate@h 'claude --version'", _DIRECT, "claude"),
        ('ssh gate@h codex exec --json "fix it"', _DIRECT, "codex"),
        ("""ssh gate@h 'bash -lc "claude -p hi"'""", _DIRECT, "claude"),
        ("cd /tmp && timeout 600 ssh -tt gate@h 'nohup cursor-agent -p x > out.log 2>&1 &'",
         _DIRECT, "cursor-agent"),
        ("true | env -u TOKEN KEY=value nohup /usr/bin/ssh gate@h 'source ~/.env; (~/bin/agy -p x) | cat'",
         _DIRECT, "agy"),
        ("ssh -B eth0 -- gate@h 'env --unset=TOKEN AA=1 command -- claude -p hi'",
         _DIRECT, "claude"),
        ("ssh -vp 2222 gate@h 'if true; then claude --version; fi'", _DIRECT, "claude"),
        ('ssh -o "RemoteCommand=claude -p x" gate@h', _DIRECT, "claude"),
        ("ssh gate@h 'A=x; bash -O extglob -lc \"nohup claude -p hi\"'", _DIRECT, "claude"),
        ("ssh h 'printf %s \"$(claude --version)\"'", _DIRECT, "claude"),
        ('ssh gate@h "$REMOTE_CMD claude -p hi"', _OPAQUE, "claude"),
        ("""ssh h '$(printf %s /bin/agy) -p hi'""", _OPAQUE, "agy"),
        ("""ssh h 'eval "nohup /bin/claude -p x"'""", _DIRECT, "claude"),
        ("""ssh h '${REMOTE_CMD:-codex} exec'""", _DIRECT, "codex"),
        ("""ssh h 'bash -c "\"$1\" --version" shell claude'""", _DIRECT, "claude"),
        ("""ssh h 'bash -c "eval \\"$@\\"" shell claude'""", _DIRECT, "claude"),
        ("""ssh h 'bash -c "echo \\"$1\\"" shell claude'""", _DIRECT, "claude"),
        ("""ssh h 'printf %s "claude -p x" | sh'""", _DIRECT, "claude"),
        (f"export {_BYPASS}=1; {_RAW}", _DIRECT, "claude"),
        (f"env {_BYPASS}=1 {_RAW}", _DIRECT, "claude"),
        (f"ssh h 'export {_BYPASS}=1; claude -p x'", _DIRECT, "claude"),
        (f"ssh h '{_BYPASS}=1 claude -p x'", _DIRECT, "claude"),
    ],
)
def test_remote_agent_command(guard, command, reason, cli):
    assert guard.decide(command, _CLIS) == {"action": "block", "reason": reason, "cli": cli}


@pytest.mark.parametrize(
    "command",
    [
        "ssh gate@h 'nproc; free -m'",
        "ssh gate@h 'ls -l ~/.local/bin/claude'",
        "ssh gate@h 'grep -c claude f'",
        "ssh gate@h 'systemctl --user status claude-lane.service'",
        "ssh h 'printf %s claude >claude'",
        "ssh h 'command -v claude'",
        "ssh h 'echo \"bash -c claude\"'",
        "claude -p hi",
        "bash scripts/remote_agent.sh status --host gate@h",
        """echo "ssh gate@h 'claude -p hi'" """,
        """rg "ssh gate@h claude" docs""",
        "ssh gate@h",
        "cat <<'EOF'\nssh h claude\nEOF\n",
    ],
)
def test_non_dispatch(guard, command):
    assert guard.decide(command, _CLIS) == {"action": "allow", "reason": "ok", "cli": None}


_ROUND_FOUR_CASES = {
    case["id"]: case
    for case in map(json.loads, r'''
{"id":"L01","cmd":"watch -n 2 'ssh gate@remote-host claude -p hi'","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-01"}
{"id":"L02","cmd":"builtin command ssh gate@remote-host claude -p hi","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-01"}
{"id":"L03","cmd":"xargs -n 1 ssh gate@remote-host claude -p","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-01"}
{"id":"L04","cmd":"parallel ssh gate@remote-host claude -p ::: hi","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-01"}
{"id":"L05","cmd":"watch -n 2 'ssh gate@remote-host nproc'","action":"allow","finding":"SSHGUARD-G2-01 control"}
{"id":"L06","cmd":"builtin command ssh gate@remote-host nproc","action":"allow","finding":"SSHGUARD-G2-01 control"}
{"id":"L07","cmd":"watch -n 2 'ssh gate@remote-host nproc'","clis":null,"action":"block","reason":"projection_unavailable","finding":"SSHGUARD-G2-01"}
{"id":"L08","cmd":"builtin command ssh gate@remote-host nproc","clis":null,"action":"block","reason":"projection_unavailable","finding":"SSHGUARD-G2-01"}
{"id":"S01","cmd":"ssh -T gate@remote-host < diagnostic.sh","action":"block","reason":null,"cli":null,"finding":"SSHGUARD-G2-02"}
{"id":"S02","cmd":"cat diagnostic.sh | ssh gate@remote-host sh","action":"block","reason":null,"cli":null,"finding":"SSHGUARD-G2-02"}
{"id":"S03","cmd":"printf nproc | ssh gate@remote-host 'bash -c \"$(cat)\"'","action":"block","reason":null,"cli":null,"finding":"SSHGUARD-G2-02"}
{"id":"S04","cmd":"ssh gate@remote-host bash -s <<'EOF'\nprintf '%s\\n' claude\nEOF","action":"allow","finding":"SSHGUARD-G2-02"}
{"id":"S05","cmd":"ssh gate@remote-host 'cat > /tmp/brief.md' < brief.md","action":"allow","finding":"SSHGUARD-G2-02 control"}
{"id":"S06","cmd":"cat brief.md | ssh gate@remote-host 'cat > /tmp/brief.md'","action":"allow","finding":"SSHGUARD-G2-02 control"}
{"id":"M01","cmd":"git commit -m \"$(cat <<'EOF'\ndon't mention ssh or claude\nEOF\n)\"","action":"allow","finding":"SSHGUARD-G2-03"}
{"id":"M02","cmd":"gh pr create --title docs --body \"$(cat <<'EOF'\nIt's about ssh and claude\nEOF\n)\"","action":"allow","finding":"SSHGUARD-G2-03"}
{"id":"M03","cmd":"git commit -m \"$(cat <<'EOF'\nit's done\nEOF\n)\" && ssh gate@remote-host claude -p hi","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-03 control"}
{"id":"D01","cmd":"ssh gate@remote-host 'du -sh /opt/claude'","action":"allow","finding":"SSHGUARD-G2-04"}
{"id":"D02","cmd":"ssh gate@remote-host 'file /usr/bin/claude'","action":"allow","finding":"SSHGUARD-G2-04"}
{"id":"D03","cmd":"ssh gate@remote-host 'du -sh /opt; claude -p hi'","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-04 control"}
{"id":"X01","cmd":"ssh gate@remote-host 'sort --compress-program=claude /tmp/x'","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-06"}
{"id":"X02","cmd":"ssh gate@remote-host 'sort -u /tmp/x'","action":"allow","finding":"SSHGUARD-G2-06 control"}
{"id":"O01","cmd":"ssh -B eth0 -o RemoteCommand=\"claude -p hi\" gate@remote-host","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-08"}
{"id":"O02","cmd":"ssh -B eth0 gate@remote-host claude -p hi","action":"block","reason":null,"cli":"claude","finding":"SSHGUARD-G2-08 control"}
{"id":"E01","cmd":"ssh gate@remote-host nproc","clis":{},"action":"block","reason":"projection_unavailable","finding":"SSHGUARD-G2-07"}
{"id":"T01","cmd":"logger -- ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ssh h echo ","action":"allow","max_seconds":1,"e2e":true,"finding":"SSHGUARD-G2-05"}
'''.strip().splitlines())
}


@pytest.mark.parametrize(
    "case_id",
    [pytest.param(case_id, marks=pytest.mark.timing) if "max_seconds" in case else case_id
     for case_id, case in _ROUND_FOUR_CASES.items()],
)
def test_round_four_frozen_cases(guard, case_id, tmp_path, monkeypatch):
    case = _ROUND_FOUR_CASES[case_id]
    if case_id.startswith("S"):
        (tmp_path / "diagnostic.sh").write_text("nproc\n", encoding="utf-8")
        (tmp_path / "brief.md").write_text("Notes about claude\n", encoding="utf-8")
        monkeypatch.chdir(tmp_path)
    start = time.monotonic()
    decision = guard.decide(case["cmd"], case.get("clis", _CLIS))
    elapsed = time.monotonic() - start
    assert decision["action"] == case["action"]
    assert decision["cli"] == case.get("cli")
    if case["action"] == "allow":
        assert decision["reason"] == "ok"
    elif case.get("reason") is not None:
        assert decision["reason"] == case["reason"]
    if "max_seconds" in case:
        assert elapsed < case["max_seconds"]


_ROUND_FIVE_CASES = {
    case["id"]: case
    for case in map(json.loads, r'''
{"id":"A01","cmd":"ionice -c 3 sh -c 'ssh gate@remote-host claude -p hi'","action":"block","cli":"claude"}
{"id":"A02","cmd":"frobnicate --run 'ssh gate@remote-host claude -p hi'","action":"block","cli":"claude"}
{"id":"A03","cmd":"frobnicate --run 'ssh gate@remote-host nproc'","action":"allow"}
{"id":"A04","cmd":"ionice -c 3 sh -c 'ssh gate@remote-host nproc'","action":"allow"}
{"id":"A05","cmd":"xargs -a brief.md ssh gate@remote-host echo","action":"block","reason":"raw_remote_agent_cli_unmodelled_form"}
{"id":"A06","cmd":"parallel ::: 'ssh gate@remote-host claude -p hi'","action":"block","cli":"claude"}
{"id":"A07","cmd":"xargs -a brief.md wc -l","action":"allow"}
{"id":"B01","cmd":"echo \"${X:-$(ssh gate@remote-host claude -p hi)}\"","action":"block","cli":"claude"}
{"id":"B02","cmd":"arr=( $(ssh gate@remote-host claude -p hi) )","action":"block","cli":"claude"}
{"id":"B03","cmd":"echo \"${X:-$(ssh gate@remote-host nproc)}\"","action":"allow"}
{"id":"B04","cmd":"arr=( $(ssh gate@remote-host nproc) )","action":"allow"}
{"id":"C01","cmd":"( ssh gate@remote-host bash -s ) < diagnostic.sh","action":"block","reason":"raw_remote_agent_cli_unmodelled_form"}
{"id":"C02","cmd":"exec < diagnostic.sh; ssh gate@remote-host bash -s","action":"block","reason":"raw_remote_agent_cli_unmodelled_form"}
{"id":"C03","cmd":"ssh gate@remote-host bash -s","action":"block","reason":"raw_remote_agent_cli_unmodelled_form"}
{"id":"C04","cmd":"( ssh gate@remote-host 'cat > /tmp/brief.md' ) < brief.md","action":"allow"}
{"id":"R01","cmd":"make test","action":"allow","clis":null}
{"id":"R02","cmd":"mkdir -p docs/ssh","action":"allow","clis":{}}
{"id":"R03","cmd":"ionice -c 3 sh -c 'ssh gate@remote-host nproc'","action":"block","reason":"projection_unavailable","clis":null}
{"id":"X03","cmd":"ssh gate@remote-host 'sort --co=claude /tmp/x'","action":"block","cli":"claude"}
{"id":"X04","cmd":"ssh gate@remote-host 'sort --com claude /tmp/x'","action":"block","cli":"claude"}
{"id":"X05","cmd":"ssh gate@remote-host 'sort -k 2 /opt/claude/list.txt'","action":"allow"}
{"id":"O03","cmd":"ssh -F custom.conf gate@remote-host nproc","action":"block","reason":"raw_remote_agent_cli_unmodelled_form"}
{"id":"O04","cmd":"ssh -o ProxyCommand='nc %h %p' gate@remote-host nproc","action":"block","reason":"raw_remote_agent_cli_unmodelled_form"}
{"id":"O05","cmd":"ssh -o BatchMode=yes -o ConnectTimeout=15 -o StrictHostKeyChecking=accept-new -p 22 gate@remote-host nproc","action":"allow"}
{"id":"D04","cmd":"mkdir -p docs/ssh","action":"allow","e2e":true}
{"id":"D05","cmd":"gh pr create --title ssh --body done","action":"allow"}
{"id":"D06","cmd":"ssh gate@remote-host 'readlink /opt/claude'","action":"allow"}
{"id":"D07","cmd":"ssh gate@remote-host 'readlink /opt/claude; claude -p hi'","action":"block","cli":"claude"}
{"id":"D08","cmd":"frobnicate docs/ssh","action":"allow"}
{"id":"D09","cmd":"make slice-commit MSG='fix ssh host parsing in the guard'","action":"allow"}
'''.strip().splitlines())
}


def _nested_command(depth, body):
    return "echo $(" * depth + body + ")" * depth


_ROUND_FIVE_CASES.update({
    "T02": {
        "cmd": "{ " + "sh; " * 96 + "} <<'EOF'\n"
        + "".join(f"echo line {i}\n" for i in range(96)) + "EOF",
        "action": "allow", "max_seconds": 1, "e2e": True,
    },
    "T03": {"cmd": _nested_command(13, "echo x"), "action": "allow", "max_seconds": 1, "e2e": True},
    "T04": {"cmd": _nested_command(256, "echo x"), "action": "allow", "max_seconds": 1},
    "T05": {"cmd": _nested_command(12, "ssh gate@remote-host claude -p hi"), "action": "block", "max_seconds": 1},
    "T06": {"cmd": _nested_command(12, "ssh gate@remote-host nproc"), "action": "allow", "max_seconds": 1},
})


@pytest.mark.parametrize(
    "case_id",
    [pytest.param(case_id, marks=pytest.mark.timing) if "max_seconds" in case else case_id
     for case_id, case in _ROUND_FIVE_CASES.items()],
)
def test_round_five_frozen_cases(guard, case_id, installed_hook, monkeypatch):
    case = _ROUND_FIVE_CASES[case_id]
    (installed_hook / "diagnostic.sh").write_text("nproc\n", encoding="utf-8")
    (installed_hook / "brief.md").write_text("x\n", encoding="utf-8")
    monkeypatch.chdir(installed_hook)
    start = time.monotonic()
    decision = guard.decide(case["cmd"], case.get("clis", _CLIS))
    elapsed = time.monotonic() - start
    assert decision["action"] == case["action"]
    if case.get("cli") is not None:
        assert decision["cli"] == case["cli"]
    if case.get("reason") is not None:
        assert decision["reason"] == case["reason"]
    if case["action"] == "allow":
        assert decision["reason"] == "ok"
    if "max_seconds" in case:
        assert elapsed < case["max_seconds"]
    if case.get("e2e"):
        payload = json.dumps({"tool_name": "Bash", "tool_input": {"command": case["cmd"]}})
        expected_exit = 0 if case["action"] == "allow" else 2
        assert _invoke(installed_hook, payload).returncode == expected_exit


@pytest.mark.parametrize(
    ("command", "reason", "cli"),
    [
        ("watch -tn2 'ssh h nproc'", "ok", None),
        ("watch --exec --interval=2 /usr/bin/ssh h claude", _DIRECT, "claude"),
        ("xargs -rn1 -- ssh h nproc", _OPAQUE, None),
        ("xargs -a brief.md ssh", _OPAQUE, None),
        ("su gate -c 'ssh h claude'", _DIRECT, "claude"),
        ("find . -name ssh -exec echo claude \\; -exec ssh h claude \\;", _OPAQUE, "claude"),
        ("find . -name ssh -exec echo claude \\;", "ok", None),
        ("cat diagnostic.sh | (\nssh h sh\n)", _OPAQUE, None),
        ("ssh h sh <<< nproc < diagnostic.sh", _OPAQUE, None),
        ("ssh h sh < diagnostic.sh <<< nproc", "ok", None),
        ("ssh h sh 2< diagnostic.sh", _OPAQUE, None),
        ("ssh h sh /dev/stdin < diagnostic.sh", _OPAQUE, None),
        ("printf '%s\\n' 'echo claude' 'claude -p hi' |\nssh h sh", _DIRECT, "claude"),
        ("printf '%s\\n' 'echo claude' 'nproc' | ssh h sh", "ok", None),
        ("gh pr create --body \"$(cat <<EOF\nit's about (ssh) and claude\nEOF\n)\"", "ok", None),
        ("cat <<EOF\n$(ssh h claude)\nEOF", _DIRECT, "claude"),
        ("ssh h 'tar -cIclaude -f archive /tmp/x'", _DIRECT, "claude"),
        ("ssh h 'tar --use-compress=claude -cf archive /tmp/x'", _DIRECT, "claude"),
        ("ssh h 'sort -- --compress-program=claude'", "ok", None),
        ("ssh h '[ -x /opt/claude ]'", "ok", None),
        ("""ssh -vE/tmp/log h -oRemoteCommand='claude -p hi'""", _DIRECT, "claude"),
        ("""ssh -vE/tmp/log -P label h -oRemoteCommand='claude -p hi'""", _OPAQUE, "claude"),
        ("ssh -o RemoteCommand=none gate@h", _OPAQUE, None),
        ("ssh gate@h -o User=claude", _OPAQUE, None),
        ("ssh gate@h ''", _OPAQUE, None),
        ("ssh -? h", _OPAQUE, None),
    ],
)
def test_executable_operands_and_stdin_sources(guard, command, reason, cli):
    action = "allow" if reason == "ok" else "block"
    assert guard.decide(command, _CLIS) == {"action": action, "reason": reason, "cli": cli}


_GATE_CASES = {
    case["id"]: case
    for case in map(json.loads, r'''
{"id":"G1-01","cmd":"ssh gate@remote-host 'setsid nohup claude -p hi > log 2>&1 &'","action":"block","cli":"claude"}
{"id":"G1-02","cmd":"ssh gate@remote-host 'tmux new-session -d -s x \"claude -p hi\"'","action":"block","cli":"claude"}
{"id":"G1-03","cmd":"ssh gate@remote-host 'script -qc \"claude -p hi\" /dev/null'","action":"block","cli":"claude"}
{"id":"G1-04","cmd":"ssh gate@remote-host 'su - gate -c \"claude -p hi\"'","action":"block","cli":"claude"}
{"id":"G1-05","cmd":"setsid ssh gate@remote-host claude -p hi","action":"block","cli":"claude"}
{"id":"G1-06","cmd":"sshpass -p x ssh gate@remote-host claude -p hi","action":"block","cli":"claude"}
{"id":"G1-07","cmd":"find . -maxdepth 0 -exec ssh gate@remote-host claude -p hi \\;","action":"block","cli":"claude"}
{"id":"G1-08","cmd":"ssh gate@remote-host 'systemd-run --user --scope codex exec fix'","action":"block","cli":"codex"}
{"id":"G1-09","cmd":"ssh gate@remote-host 'flock /tmp/l claude -p hi'","action":"block","cli":"claude"}
{"id":"G2-01","cmd":"ssh gate@remote-host bash -s <<'EOF'\nclaude -p hi\nEOF","action":"block","cli":"claude"}
{"id":"G2-02","cmd":"ssh gate@remote-host <<'EOF'\nclaude -p hi\nEOF","action":"block","cli":"claude"}
{"id":"G2-03","cmd":"echo 'claude -p hi' | ssh gate@remote-host bash -l","action":"block","cli":"claude"}
{"id":"G2-04","cmd":"ssh -T gate@remote-host <<< \"claude -p hi\"","action":"block","cli":"claude"}
{"id":"G3-01","cmd":"gh pr create --title \"x\" --body \"$(cat <<'EOF'\n## Summary\n- it's fine\nEOF\n)\"","action":"allow","cli":null}
{"id":"G3-02","cmd":"git commit -m \"$(cat <<'EOF'\nfix: don't crash\nEOF\n)\"","action":"allow","cli":null}
{"id":"G3-03","cmd":"MSG=$(cat <<'EOF'\ndon't\nEOF\n)","action":"allow","cli":null}
{"id":"G3-04","cmd":"echo \"claude's notes mention ssh but run nothing\"","action":"allow","cli":null}
{"id":"R-01","cmd":"ssh gate@remote-host 'pgrep -af claude'","action":"allow","cli":null}
{"id":"R-02","cmd":"ssh gate@remote-host 'ls -la ~/.local/bin/claude'","action":"allow","cli":null}
{"id":"R-03","cmd":"ssh gate@remote-host 'tmux ls'","action":"allow","cli":null}
{"id":"R-04","cmd":"ssh gate@remote-host 'systemctl --user status workbay-lane.service; journalctl --user -n 20'","action":"allow","cli":null}
{"id":"R-05","cmd":"ssh gate@remote-host bash -s <<'EOF'\nnproc\ndf -h /\nEOF","action":"allow","cli":null}
{"id":"R-06","cmd":"ssh gate@remote-host 'sha256sum /tmp/x; wc -l /tmp/y; git -C repo log -1 --oneline'","action":"allow","cli":null}
{"id":"R-07","cmd":"rsync -a ./out/ gate@remote-host:/tmp/out/ && scp gate@remote-host:/tmp/claude-review.md .","action":"allow","cli":null}
'''.strip().splitlines())
}


@pytest.mark.parametrize("case_id", _GATE_CASES)
def test_gate_regressions(guard, case_id):
    case = _GATE_CASES[case_id]
    decision = guard.decide(case["cmd"], _CLIS)
    assert decision["action"] == case["action"]
    assert decision["cli"] == case["cli"]
    if case["action"] == "allow":
        assert decision["reason"] == "ok"


@pytest.mark.parametrize(
    ("command", "reason"),
    [
        ("ssh h bash -s < /tmp/claude", _OPAQUE),
        ("ssh h <<'EOF'\nnproc\nclaude -p hi\nEOF", _DIRECT),
        ("""ssh h 'bash -c "sh"' <<< "claude -p hi" """, _DIRECT),
    ],
)
def test_stdin_code_or_opaque_input_is_refused(guard, command, reason):
    assert guard.decide(command, _CLIS) == {"action": "block", "reason": reason, "cli": "claude"}


def test_direct_ssh_after_substitution_heredoc(guard):
    command = f"{_GATE_CASES['G3-01']['cmd']}; {_RAW}"
    assert guard.decide(command, _CLIS) == {"action": "block", "reason": _DIRECT, "cli": "claude"}


@pytest.mark.parametrize(
    ("command", "reason"),
    [
        (_RAW, "projection_unavailable"),
        ("ssh h 'nproc'", "projection_unavailable"),
        ("timeout 5 ssh -- h 'free -m'", "projection_unavailable"),
        ("ssh h <<< 'nproc'", "projection_unavailable"),
        (f"{_GATE_CASES['G3-01']['cmd']}; ssh h", "projection_unavailable"),
        ("ssh gate@h", "projection_unavailable"),
        ("echo 'ssh h claude'", "ok"),
        ("claude -p hi", "ok"),
        ("make test", "ok"),
    ],
)
def test_decide_without_projection(guard, command, reason):
    action = "allow" if reason == "ok" else "block"
    assert guard.decide(command, None) == {"action": action, "reason": reason, "cli": None}


@pytest.mark.parametrize("clis", [None, {}, {"claude": "claude-remote"}, {"/bin/claude": ["remote"]}])
def test_projection_required_only_for_judged_calls(guard, clis):
    assert guard.decide("mkdir -p docs/ssh", clis) == {"action": "allow", "reason": "ok", "cli": None}
    assert guard.decide("ssh h nproc", clis) == {"action": "block", "reason": "projection_unavailable", "cli": None}


def test_unaccounted_occurrence_defaults_to_block(guard):
    assert guard.decide("frobnicate 'ssh://host'", _CLIS) == {"action": "block", "reason": _OPAQUE, "cli": None}


def test_opaque_stdin_defaults_to_block(guard):
    assert guard.decide("ssh h bash -s", _CLIS) == {"action": "block", "reason": _OPAQUE, "cli": None}


def test_unknown_ssh_setting_is_refused(guard):
    command = "ssh -o UnreviewedKey=yes h nproc"
    assert guard.decide(command, _CLIS) == {"action": "block", "reason": _OPAQUE, "cli": None}


def test_expired_scan_deadline_refuses_ssh(guard, monkeypatch):
    monkeypatch.setattr(guard, "_SCAN_SECONDS", 0)
    assert guard.decide("ssh h nproc", _CLIS) == {"action": "block", "reason": _OPAQUE, "cli": None}


def test_ssh_free_command_skips_lexer_and_projection(guard, monkeypatch):
    def unexpected(*_args):
        pytest.fail("SSH-free input must skip both the lexer and projection reads")

    command = _nested_command(13, "echo 'unterminated")
    monkeypatch.setattr(guard, "_lex", unexpected)
    monkeypatch.setattr(guard, "_load_projection", unexpected)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"tool_name": "Bash", "command": command})))
    assert guard.decide(command, None) == {"action": "allow", "reason": "ok", "cli": None}
    assert guard.main() == 0


def test_proven_data_skips_projection_read(guard, monkeypatch):
    def unexpected():
        pytest.fail("Projection reads are reserved for judged SSH invocations")

    monkeypatch.setattr(guard, "_load_projection", unexpected)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"tool_name": "Bash", "command": "mkdir -p docs/ssh"})))
    assert guard.main() == 0


@pytest.mark.parametrize(
    ("command", "reason", "cli"),
    [
        ("echo \"$(case x in x) ssh h claude;; esac)\"", _DIRECT, "claude"),
        ("echo \"$(case x in x) ssh h nproc;; esac)\"", "ok", None),
        ("cat <(ssh h claude)", _DIRECT, "claude"),
        ("echo \x60echo \\\x60ssh h claude\\\x60\x60", _DIRECT, "claude"),
        ("echo \"${X:-'$(ssh h claude)'}\"", _DIRECT, "claude"),
        ("echo \"${X:-'$(ssh h nproc)'}\"", "ok", None),
        ("'/opt/tools with spaces/ssh' h claude", _DIRECT, "claude"),
        ("rg --pre 'ssh h claude' docs", _DIRECT, "claude"),
        ("rg ./\"$OPTIONS\" 'ssh h claude' docs", _DIRECT, "claude"),
        ("rg --pre --pre-glob 'ssh h claude'", _DIRECT, "claude"),
        ("rg -e 'ssh h claude' docs", "ok", None),
        ("frobnicate --command='ssh h claude'", _DIRECT, "claude"),
        ("s\"s\"\\h h claude", _DIRECT, "claude"),
        ("printf '%s\\n' nproc |\nssh h sh", "ok", None),
        ("echo nproc | ssh h 'bash -c \"$(cat)\"'", "ok", None),
        ("ssh h 'exec < diagnostic.sh; sh' <<< nproc", _OPAQUE, None),
        ("ssh h '(sh) < diagnostic.sh' <<< nproc", _OPAQUE, None),
        ("ssh h 'ls -I claude /tmp'", _DIRECT, "claude"),
        ("ssh h 'stat -c %n /opt/claude'", "ok", None),
    ],
)
def test_accounting_in_nested_shells_and_data_positions(guard, command, reason, cli):
    action = "allow" if reason == "ok" else "block"
    assert guard.decide(command, _CLIS) == {"action": action, "reason": reason, "cli": cli}


def test_reuses_identical_literal_heredoc_script(guard, monkeypatch):
    body = "echo claude\n"
    command = f"ssh h sh <<'EOF'\n{body}EOF\n" * 20
    parsed = []
    lex = guard._lex

    def record(text, check):
        parsed.append(text)
        return lex(text, check)

    monkeypatch.setattr(guard, "_lex", record)
    assert guard.decide(command, _CLIS)["action"] == "allow"
    assert parsed.count(body) == 1


@pytest.fixture
def installed_hook(tmp_path):
    for name in (
        _HANDLER,
        "_shell_tool_payload.py",
        "_agy_hook_adapter.py",
    ):
        shutil.copyfile(_HOOKS / name, tmp_path / name)
    (tmp_path / _PROJECTION).write_text(
        json.dumps({"schema": "workbay/remote-agent-cli@1", "clis": _CLIS}), encoding="utf-8"
    )
    return tmp_path


def _invoke(root, payload, override=None, *, timeout=6):
    env = os.environ.copy()
    env.pop(_BYPASS, None)
    env.pop("CLAUDE_PROJECT_DIR", None)
    if override is not None:
        env[_BYPASS] = override
    return subprocess.run(
        [sys.executable, str(root / _HANDLER)],
        input=payload,
        env=env,
        cwd=root,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


@pytest.mark.timing
def test_hook_allows_long_logger_command(installed_hook):
    command = _ROUND_FOUR_CASES["T01"]["cmd"]
    payload = json.dumps({"tool_name": "Bash", "tool_input": {"command": command}})
    result = _invoke(installed_hook, payload, timeout=2)
    assert result.returncode == 0, result


def test_hook_allows_ssh_free_pr_body(installed_hook):
    payload = {"tool_name": "Bash", "tool_input": {"command": _GATE_CASES["G3-01"]["cmd"]}}
    result = _invoke(installed_hook, json.dumps(payload))
    assert result.returncode == 0, result


@pytest.mark.parametrize(("body", "expected_exit"), [("ssh h nproc", 0), ("ssh h claude", 2)])
def test_deep_substitutions_with_ssh_reach_the_invocation(installed_hook, body, expected_exit):
    command = _nested_command(1200, body)
    result = _invoke(installed_hook, json.dumps({"tool_name": "Bash", "command": command}))
    assert result.returncode == expected_exit, result
    if expected_exit:
        assert result.stderr.startswith(f"BLOCKED: {_DIRECT}")


@pytest.mark.parametrize(
    "payload",
    [
        {"tool_name": "Bash", "tool_input": {"command": _RAW}},
        {"toolName": "Shell", "toolArgs": json.dumps({"command": _RAW})},
        {"tool_name": "exec_command", "tool_input": {"cmd": _RAW}},
        {"tool_name": "functions.exec_command", "tool_input": {"cmd": _RAW}},
        {"tool_name": "run_command", "tool_input": {"command": _RAW}},
        {"toolName": "run_command", "toolArgs": {"CommandLine": _RAW}},
        {"toolCall": {"name": "run_command", "args": {"CommandLine": _RAW}}},
    ],
)
def test_hook_payload_and_remedy(installed_hook, payload):
    result = _invoke(installed_hook, json.dumps(payload))
    assert result.returncode == 2, result
    assert result.stderr.startswith("BLOCKED:")
    assert _DIRECT in result.stderr
    assert "raw SSH invocation of claude" in result.stderr
    for backend in _CLIS["claude"]:
        assert f"run_offload_pass backend={backend}" in result.stderr
    assert "list_available_backends(probe=true)" in result.stderr
    assert 'credential environment file and can falsely report "Not logged in"' in result.stderr


@pytest.mark.parametrize(
    "projection",
    [
        None,
        b"\xff",
        b"not-json",
        b'{"schema":"other","clis":{"claude":["claude-remote"]}}',
        b'{"schema":"workbay/remote-agent-cli@1","clis":{"claude":"claude-remote"}}',
        b'{"schema":"workbay/remote-agent-cli@1","clis":{}}',
    ],
)
def test_hook_degrades_when_projection_unavailable(installed_hook, projection):
    path = installed_hook / _PROJECTION
    if projection is None:
        path.unlink()
    else:
        path.write_bytes(projection)
    for command, expected_exit in [("ssh h nproc", 2), ("ssh h", 2), ("git status", 0)]:
        result = _invoke(installed_hook, json.dumps({"tool_name": "Bash", "command": command}))
        assert result.returncode == expected_exit, result
        if expected_exit == 2:
            assert result.stderr.startswith("BLOCKED: projection_unavailable")


def test_environment_override_is_audited(installed_hook, guard, monkeypatch):
    payload = json.dumps({"tool_name": "Bash", "command": _RAW})
    audit = installed_hook / _AUDIT
    assert _invoke(installed_hook, payload, override="true").returncode == 2
    assert not audit.exists()
    assert _invoke(installed_hook, payload, override="1").returncode == 0
    records = [json.loads(line) for line in audit.read_text(encoding="utf-8").splitlines()]
    assert len(records) == 1
    assert records[0]["reason"] == "operator_override"
    assert records[0]["bypass_var"] == _BYPASS
    assert records[0]["bypass_source"] == "env"
    monkeypatch.setenv(_BYPASS, "1")
    assert guard.decide(_RAW, _CLIS) == {"action": "allow", "reason": "operator_override", "cli": None}


def test_command_text_override_is_refused_without_audit(installed_hook):
    payload = json.dumps({"tool_name": "Bash", "command": f"export {_BYPASS}=1; {_RAW}"})
    assert _invoke(installed_hook, payload).returncode == 2
    assert not (installed_hook / _AUDIT).exists()


def test_override_requires_audit(installed_hook):
    (installed_hook / ".task-state").touch()
    payload = json.dumps({"tool_name": "Bash", "command": _RAW})
    result = _invoke(installed_hook, payload, override="1")
    assert result.returncode == 2
    assert result.stderr.startswith("BLOCKED: remote agent CLI guard itself failed")


def test_non_shell_payload_is_allowed(installed_hook):
    result = _invoke(installed_hook, json.dumps({"tool_name": "Read", "command": _RAW}), override="1")
    assert result.returncode == 0
    assert not (installed_hook / _AUDIT).exists()


@pytest.mark.parametrize("payload", ["", "not-json", "[]", '{"tool_name":"Bash","command":3}'])
def test_malformed_payload_fails_closed(installed_hook, payload):
    result = _invoke(installed_hook, payload)
    assert result.returncode == 2
    assert result.stderr.startswith("BLOCKED: remote agent CLI guard itself failed")


def test_missing_dependency_fails_closed(installed_hook):
    (installed_hook / "_shell_tool_payload.py").unlink()
    result = _invoke(installed_hook, json.dumps({"tool_name": "Bash", "command": _RAW}))
    assert result.returncode == 2
    assert result.stderr.startswith("BLOCKED: remote agent CLI guard itself failed")


@pytest.mark.parametrize("stalled", [False, True])
def test_stdin_error_or_timeout_fails_closed(guard, monkeypatch, capsys, stalled):
    class BadInput:
        def read(self):
            if stalled:
                time.sleep(1)
            raise OSError("stdin unavailable")

    monkeypatch.setattr(guard, "_HOOK_SECONDS", 0.01)
    monkeypatch.setattr(sys, "stdin", BadInput())
    assert guard.main() == 2
    error = capsys.readouterr().err
    assert error.startswith("BLOCKED: remote agent CLI guard itself failed")
    assert ("TimeoutError" if stalled else "OSError") in error


def test_internal_exception_fails_closed(guard, monkeypatch, capsys):
    def broken_decide(*_args):
        raise RuntimeError("guard error")

    monkeypatch.setattr(guard, "_decide", broken_decide)
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({"tool_name": "Bash", "command": _RAW})))
    assert guard.main() == 2
    assert capsys.readouterr().err.startswith("BLOCKED: remote agent CLI guard itself failed")


@pytest.mark.timing
def test_64_kib_command_finishes_within_two_seconds(guard):
    tail = "ssh h 'claude --version'"
    unit = "echo 'ssh h claude'; "
    count, remainder = divmod(64 * 1024 - len(tail), len(unit))
    command = unit * count + " " * remainder + tail
    assert len(command.encode()) == 64 * 1024
    start = time.monotonic()
    assert guard.decide(command, _CLIS)["cli"] == "claude"
    assert time.monotonic() - start < 2


@pytest.mark.parametrize(
    "command",
    [
        'bash -s ssh gate ls <<< "ssh gate claude"',
        'bash -s -- ssh gate ls <<< "ssh gate claude"',
        'sh -s ssh gate ls <<EOF\nssh gate claude\nEOF',
        'echo "ssh gate claude" | bash -s ssh gate ls',
    ],
)
def test_shell_operand_ssh_does_not_bypass_stdin_scan(guard, command):
    """SM-1 regression: benign ssh operand on a local shell must still scan shell stdin."""
    result = guard.decide(command, _CLIS)
    assert result["action"] == "block", result
    assert result["cli"] == "claude", result


def test_unmatched_closing_brace_fails_closed(guard):
    """SM-1/SECD-05 regression: unmatched '}' in shell construct fails closed."""
    result = guard.decide("ssh gate ls; }", _CLIS)
    assert result["action"] == "block", result
    assert result["reason"] == "raw_remote_agent_cli_unmodelled_form", result


@pytest.mark.parametrize(
    ("command", "expected_action"),
    [
        ("case x in ssh) echo ok ;; esac", "allow"),
        ("case x in ssh) ssh gate claude ;; esac", "block"),
        ("case x in a|b) ssh gate ls ;; c) ssh gate claude ;; esac", "block"),
        ("case x in ssh) echo ok", "block"),
        ("esac; ssh gate ls", "allow"),
    ],
)
def test_case_phase_state_machine_transitions(guard, command, expected_action):
    """SM-2 explicit-table verification of _Frame.cases (subject -> in -> pattern -> body)."""
    assert guard.decide(command, _CLIS)["action"] == expected_action


@pytest.mark.parametrize(
    "command",
    [
        # P1-1: first-shell shadowing (remote & local)
        "ssh gate 'env -u sh bash' <<< 'claude'",
        "echo claude | ssh gate 'env -u sh bash'",
        "ssh gate 'env -u sh bash' <<'EOF'\nclaude\nEOF",
        "ssh -o 'RemoteCommand=env -u sh bash' gate <<< 'claude'",
        "env -u sh bash <<< 'ssh gate claude'",
        "echo 'ssh gate claude' | env -u sh bash",
        "env -u sh bash <<'EOF'\nssh gate claude\nEOF",
        # P1-2: local bash -c with stdin recursion
        "bash -c 'sh' <<< 'ssh gate claude'",
        "bash -c 'bash' <<< 'ssh gate claude'",
        "echo 'ssh gate claude' | bash -c 'sh'",
        "bash -c 'sh' <<'EOF'\nssh gate claude\nEOF",
        "bash -c 'cat | sh' <<< 'ssh gate claude'",
        "bash -c 'eval \"$(cat)\"' <<< 'ssh gate claude'",
        "ssh gate 'eval \"$(cat)\"' <<< 'claude'",
        # P1-3: POSIX backslash-newline line continuation in prefilter
        "ss\\\nh gate claude",
        's"\\\n"sh gate claude',
        # P2-1: cat pipe forwarding into local shell
        "cat <<'EOF' | bash\nssh gate claude\nEOF",
        "cat <<EOF | bash\nssh gate claude\nEOF",
        "echo 'ssh gate claude' | cat | bash",
        # P2-3: source / . reading /dev/stdin
        "ssh gate 'source /dev/stdin' <<< 'claude'",
        "ssh gate '. /dev/stdin' <<< 'claude'",
        "ssh gate 'source -- /dev/stdin' <<< 'claude'",
        # eval executes its operand words (must not break after eval)
        "ssh gate 'eval bash' <<< 'claude'",
        "ssh gate 'eval sh' <<< 'claude'",
        "echo claude | ssh gate 'eval bash'",
        "ssh gate 'eval source /dev/stdin' <<< 'claude'",
    ],
)
def test_independent_review_bypass_regressions_blocked(guard, command):
    """Independent branch review P1/P2 bypass reproducers must all fail closed."""
    result = guard.decide(command, _CLIS)
    assert result["action"] == "block", result
    assert result["cli"] == "claude", result


@pytest.mark.parametrize(
    "command",
    [
        "ssh gate ls; }",
        "echo $(ssh gate ls; })",
    ],
)
def test_unmatched_closing_brace_before_delimiters_blocked(guard, command):
    """P2-2: unmatched '}' before end, ';', ')', '&', or '|' fails closed."""
    result = guard.decide(command, _CLIS)
    assert result["action"] == "block", result
    assert result["reason"] == "raw_remote_agent_cli_unmodelled_form", result


@pytest.mark.parametrize(
    "command",
    [
        "ssh gate 'env -u sh bash' <<< 'nproc'",
        "env -u sh bash <<< 'ssh gate nproc'",
        "bash -c 'sh' <<< 'ssh gate nproc'",
        "bash -c 'echo hello' <<< 'ssh gate claude'",
        "cat <<'EOF' | grep ssh\nssh gate claude\nEOF",
        "echo $( { ssh gate ls; } )",
        "echo $({ ssh gate ls; })",
        "ssh gate 'source /dev/stdin' <<< 'nproc'",
        # POSIX $0 idiom where positional arg names a shell/builtin
        "ssh gate 'sh -c \"echo ok\" sh'",
        "ssh gate 'bash -c \"nproc\" bash'",
        "ssh gate 'sh -c \"echo ok\" _ source /dev/stdin'",
        "bash -c 'echo ok' sh <<< 'ssh gate claude'",
    ],
)
def test_independent_review_safe_controls_allowed(guard, command):
    """Safe controls for the P1/P2 fixes must remain allowed."""
    result = guard.decide(command, _CLIS)
    assert result["action"] == "allow", result
