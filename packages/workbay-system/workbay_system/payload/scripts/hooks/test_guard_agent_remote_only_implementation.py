"""Regression coverage for the remote-only Agent-tool guard.

Operator directive (2026-09-08): under ``--with-remote`` (install ledger
``execution_mode: remote_only``) implementation lanes go to the remote VM via
``dispatch_wave`` / ``run_offload_pass``; in-process subagents are limited to
read-only grunt work. A rule that lives only in a playbook holds exactly as long
as the coordinator remembers it, so this hook is the drain -- and the tests pin
both halves of that contract:

- **Implementation-shaped local subagents are refused** under ``remote_only``.
- **Everything else passes**: ``local_ok`` installs, read-only subagent types,
  prompts that declare themselves read-only, prompts with no implementation
  intent, and -- the easy override the directive asked for -- a ``[local-ok]``
  marker or ``WORKBAY_ALLOW_LOCAL_IMPLEMENT_SUBAGENT=1``, both audit-logged.
- **Fail-open on noise**: malformed stdin, foreign tool names, unreadable
  ledgers never block work.

Driven as a subprocess against the real hook so the stdin/exit-code contract is
exercised exactly as the harness invokes it.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

HOOK_SCRIPT = Path(__file__).resolve().parent / "guard-agent-remote-only-implementation.py"
BYPASS_ENV = "WORKBAY_ALLOW_LOCAL_IMPLEMENT_SUBAGENT"
BYPASS_MARKER = "[local-ok]"
AUDIT_LOG = Path(".task-state") / "agent_remote_only_bypass.jsonl"

IMPL_PROMPT = (
    "Implement the fix in packages/mcp-workbay-orchestrator/src/lane_reaping.py: "
    "edit _probe_branch_dead to route through _run_reclaim_command, then run the "
    "tests and commit with make slice-commit."
)
READONLY_PROMPT = (
    "Classify each of these seven branches as SUPERSEDED or LANDABLE by comparing "
    "their diffs against main. Write your report to stdout only."
)


def _ledger(root: Path, mode: str | None) -> None:
    if mode is None:
        return
    (root / ".workbay-bootstrap.json").write_text(
        json.dumps({"schema_version": 1, "execution_mode": mode}), encoding="utf-8"
    )


def _run(
    root: Path,
    *,
    prompt: str = IMPL_PROMPT,
    subagent_type: str | None = "general-purpose",
    tool_name: str = "Agent",
    env: dict[str, str] | None = None,
    raw_stdin: str | None = None,
    timeout: float = 4,
) -> subprocess.CompletedProcess[str]:
    tool_input: dict[str, object] = {"prompt": prompt, "description": "lane work"}
    if subagent_type is not None:
        tool_input["subagent_type"] = subagent_type
    payload = {"tool_name": tool_name, "tool_input": tool_input}
    run_env = dict(os.environ)
    run_env.pop(BYPASS_ENV, None)
    run_env.pop("WORKBAY_HARNESS", None)
    run_env["CLAUDE_PROJECT_DIR"] = str(root)
    if env:
        run_env.update(env)
    return subprocess.run(
        [sys.executable, str(HOOK_SCRIPT)],
        input=json.dumps(payload) if raw_stdin is None else raw_stdin,
        capture_output=True,
        text=True,
        env=run_env,
        cwd=str(root),
        timeout=timeout,
    )


@pytest.fixture
def remote_root(tmp_path: Path) -> Path:
    _ledger(tmp_path, "remote_only")
    return tmp_path


# --- refusals -----------------------------------------------------------


def test_remote_only_blocks_implementation_subagent(remote_root: Path) -> None:
    proc = _run(remote_root)
    assert proc.returncode == 2, proc.stderr
    assert "BLOCKED" in proc.stderr
    # The refusal must name the sanctioned primitive AND the override, or it is
    # a wall instead of a drain.
    assert "dispatch_wave" in proc.stderr
    assert "run_offload_pass" in proc.stderr
    assert BYPASS_MARKER in proc.stderr
    assert BYPASS_ENV in proc.stderr


@pytest.mark.parametrize(
    "prompt",
    [
        "Fix the failing test in test_lane_routing.py and commit.",
        "Refactor resolve_routing_quad to keep provenance; run make slice-commit when green.",
        "Apply the patch from turn.patch with patch -p1 and stage the result.",
        "Write the new module scripts/hooks/foo.py implementing the guard.",
        "Resolve the merge conflict in lane_worktree.py and complete the merge.",
    ],
)
def test_remote_only_blocks_other_implementation_phrasings(remote_root: Path, prompt: str) -> None:
    proc = _run(remote_root, prompt=prompt)
    assert proc.returncode == 2, (prompt, proc.stderr)


def test_legacy_task_tool_name_is_guarded_too(remote_root: Path) -> None:
    proc = _run(remote_root, tool_name="Task")
    assert proc.returncode == 2, proc.stderr


# --- pass-throughs -----------------------------------------------------


def test_local_ok_install_never_blocks(tmp_path: Path) -> None:
    _ledger(tmp_path, "local_ok")
    assert _run(tmp_path).returncode == 0


def test_missing_ledger_reads_as_local_ok(tmp_path: Path) -> None:
    assert _run(tmp_path).returncode == 0


def test_unreadable_ledger_fails_open(tmp_path: Path) -> None:
    (tmp_path / ".workbay-bootstrap.json").write_text("{not json", encoding="utf-8")
    assert _run(tmp_path).returncode == 0


@pytest.mark.parametrize("subagent_type", ["Explore", "Plan", "claude-code-guide"])
def test_read_only_subagent_types_pass(remote_root: Path, subagent_type: str) -> None:
    # Tool-restricted types cannot edit even when the prompt says "implement".
    assert _run(remote_root, subagent_type=subagent_type).returncode == 0


def test_read_only_prompt_passes(remote_root: Path) -> None:
    assert _run(remote_root, prompt=READONLY_PROMPT).returncode == 0


def test_explicit_read_only_declaration_wins_over_impl_words(remote_root: Path) -> None:
    prompt = "READ-ONLY: do not edit any file. Report which fix landed and where."
    assert _run(remote_root, prompt=prompt).returncode == 0


def test_foreign_tool_name_passes(remote_root: Path) -> None:
    assert _run(remote_root, tool_name="Bash").returncode == 0


def test_malformed_stdin_fails_open(remote_root: Path) -> None:
    assert _run(remote_root, raw_stdin="{not json").returncode == 0
    assert _run(remote_root, raw_stdin="[]").returncode == 0


# --- the easy override ----------------------------------------------------


def _audit_lines(root: Path) -> list[dict[str, object]]:
    path = root / AUDIT_LOG
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def test_prompt_marker_overrides_and_is_audited(remote_root: Path) -> None:
    proc = _run(remote_root, prompt=f"{BYPASS_MARKER} {IMPL_PROMPT}")
    assert proc.returncode == 0, proc.stderr
    rows = _audit_lines(remote_root)
    assert len(rows) == 1
    assert rows[0]["event"] == "agent_remote_only_bypass"
    assert rows[0]["via"] == "marker"


def test_env_override_overrides_and_is_audited(remote_root: Path) -> None:
    proc = _run(remote_root, env={BYPASS_ENV: "1"})
    assert proc.returncode == 0, proc.stderr
    rows = _audit_lines(remote_root)
    assert len(rows) == 1
    assert rows[0]["via"] == "env"


def test_no_audit_line_when_nothing_was_bypassed(remote_root: Path) -> None:
    _run(remote_root, prompt=READONLY_PROMPT)
    _run(remote_root)  # blocked, not bypassed
    assert _audit_lines(remote_root) == []


def _agy_payload(tool, args, **fields):
    return {"harness": "agy-cli", "tool_name": tool, "tool_input": args, **fields}


def _run_agy(root, payload, **env):
    run_env = dict(os.environ)
    run_env.update({
        "WORKBAY_HARNESS": "agy-cli",
        "CLAUDE_PROJECT_DIR": str(root),
        "HOME": str(root / "home"),
        "PYTHONIOENCODING": "utf-8:strict",
    })
    for key, value in {BYPASS_ENV: None, "WORKBAY_AGY_PLUGIN_ROOT": None, **env}.items():
        if value is None:
            run_env.pop(key, None)
        else:
            run_env[key] = str(value)
    return subprocess.run(
        [sys.executable, str(HOOK_SCRIPT)],
        input=payload if isinstance(payload, bytes) else json.dumps(payload).encode(),
        capture_output=True,
        env=run_env,
        cwd=root,
        timeout=4,
    )


def _assert_agy_allow(proc):
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout.strip() == b'{"decision": "allow"}'


def _assert_agy_deny(proc, reason):
    assert proc.returncode == 2, (proc.stdout, proc.stderr)
    assert reason.encode() in proc.stderr, proc.stderr


def _spawn(tool, prompt, description=""):
    if tool == "invoke_subagent":
        return {"TypeName": "self", "Prompt": prompt, "Role": description}
    return {"action": "add", "brief": prompt, "name": description}


@pytest.mark.parametrize("tool", ["invoke_subagent", "swarm"])
@pytest.mark.parametrize(
    "prompt,description,env_value,via",
    [
        ("Implement a fix", "", None, None),
        ("READ ONLY: report which fix landed", "", None, None),
        ("Summarize this file without writes", "", None, None),
        ("Résumé en lecture seule", "", None, None),
        ("Read this [read-only] source", "", None, None),
        ("Inspect this", "[read-only] reviewer", None, None),
        ("[read-only-ish] inspect", "", None, None),
        ("[read-only]", "", None, None),
        ("[read-only] \t ", "", None, None),
        ("\t[ReAd-OnLy] inspect", "", None, "read_only_marker"),
        ("[read-only]\n見る", "", None, "read_only_marker"),
        ("Implement this [local-ok]", "", None, "marker"),
        ("Implement this", "review [local-ok]", None, "marker"),
        ("Implement this", "", "1", "env"),
        ("Implement this", "", "0", None),
        ("", "", "1", "env"),
    ],
)
def test_agy_spawn_grants(remote_root, tool, prompt, description, env_value, via):
    payload = _agy_payload(
        tool, _spawn(tool, prompt, description), session_id="session", tool_use_id="call",
    )
    proc = _run_agy(remote_root, payload, **{BYPASS_ENV: env_value})
    if via is None:
        _assert_agy_deny(proc, "remote_only")
        assert _audit_lines(remote_root) == []
    else:
        _assert_agy_allow(proc)
        row, = _audit_lines(remote_root)
        assert (row["via"], row["session_id"], row["tool_use_id"]) == (via, "session", "call")
        assert row["attribution_source"] == "host"


@pytest.mark.parametrize("action", ["status", "models", "title", "kill", "model"])
@pytest.mark.parametrize("mixed", [False, True])
def test_agy_management_verbs_skip_spawn_checks_and_audit(remote_root, action, mixed):
    roots = [str(remote_root)]
    if mixed:
        local = remote_root / "local"
        local.mkdir()
        roots.append(str(local))
    payload = _agy_payload(
        "swarm", {"action": action, "brief": [], "name": False}, workspace_paths=roots,
    )
    _assert_agy_allow(_run_agy(remote_root, payload, **{BYPASS_ENV: "1"}))
    assert _audit_lines(remote_root) == []


_MISSING_ARG = object()


@pytest.mark.parametrize(
    "tool,key,invalid,reason",
    [
        ("invoke_subagent", "TypeName", _MISSING_ARG, "malformed_tool_input"),
        ("invoke_subagent", "TypeName", [], "malformed_tool_input"),
        ("invoke_subagent", "Prompt", _MISSING_ARG, "malformed_tool_input"),
        ("invoke_subagent", "Prompt", 7, "malformed_tool_input"),
        ("invoke_subagent", "Role", None, "malformed_tool_input"),
        ("swarm", "brief", _MISSING_ARG, "malformed_tool_input"),
        ("swarm", "brief", {}, "malformed_tool_input"),
        ("swarm", "name", False, "malformed_tool_input"),
        ("swarm", "action", _MISSING_ARG, "invalid_swarm_action"),
        ("swarm", "action", 7, "invalid_swarm_action"),
        ("swarm", "action", "reset", "invalid_swarm_action"),
        ("swarm", "action", " status ", "invalid_swarm_action"),
    ],
)
def test_agy_malformed_native_fields_are_terminal(remote_root, tool, key, invalid, reason):
    args = {**_spawn(tool, "[read-only] report", "[local-ok]"),
            "subagent_type": "research", "prompt": "[read-only] forged"}
    if invalid is _MISSING_ARG:
        del args[key]
    else:
        args[key] = invalid
    proc = _run_agy(remote_root, _agy_payload(tool, args), **{BYPASS_ENV: "1"})
    _assert_agy_deny(proc, reason)
    assert _audit_lines(remote_root) == []


@pytest.mark.parametrize(
    "tool,reason", [("invoke_subagent", "malformed_tool_input"), ("swarm", "invalid_swarm_action")],
)
@pytest.mark.parametrize("args", [None, "status", [], 3])
def test_agy_non_object_native_args(remote_root, tool, reason, args):
    _assert_agy_deny(_run_agy(remote_root, _agy_payload(tool, args), **{BYPASS_ENV: "1"}), reason)


@pytest.mark.parametrize("tool", ["invoke_subagent", "swarm"])
def test_agy_optional_native_description_can_be_absent(remote_root, tool):
    args = _spawn(tool, "[read-only] inspect")
    del args["Role" if tool == "invoke_subagent" else "name"]
    _assert_agy_allow(_run_agy(remote_root, _agy_payload(tool, args)))


def test_agy_empty_swarm_brief_is_overridable(remote_root):
    payload = _agy_payload("swarm", {"action": "add", "brief": " \n "})
    _assert_agy_deny(_run_agy(remote_root, payload), "empty_brief")
    _assert_agy_allow(_run_agy(remote_root, payload, **{BYPASS_ENV: "1"}))


_PRIMARY = ".workbay-bootstrap.json"
_OVERLAY = ".workbay-overlay.json"
_REMOTE = b'{"execution_mode":"remote_only"}'


@pytest.mark.parametrize("harness", ["agy-cli", "claude-code", "grok"])
@pytest.mark.parametrize(
    "primary,overlay,agy_reason,legacy_code",
    [
        (None, None, None, 0),
        (None, _REMOTE, "remote_only", 2),
        (None, b"bad", "policy_unreadable", 0),
        ("dangling", _REMOTE, "policy_unreadable", 2),
        ("directory", _REMOTE, "policy_unreadable", 2),
        ("oversize", None, "policy_unreadable", 2),
        (b"\xff", _REMOTE, "policy_unreadable", 0),
        (b"{bad", _REMOTE, "policy_unreadable", 0),
        (b'{"execution_mode":"remote_only","extra":NaN}', None, "policy_unreadable", 2),
        (b'{"execution_mode":"remote_only","extra":1e1000}', None, "policy_unreadable", 2),
        (b'{"execution_mode":"local_ok","execution_mode":"remote_only"}', None, "policy_unreadable", 2),
        (b'{"execution_mode":"remote_only","extra":"\\ud800"}', None, "policy_unreadable", 2),
        (b'{"execution_mode":"remote_only","extra":' + b"1" * 641 + b"}", None, "policy_unreadable", 2),
        (b'{"execution_mode":"remote_only","extra":' + b"1" * 4300 + b"}", None, "policy_unreadable", 2),
        (b'{"execution_mode":"remote_only","extra":' + b"1" * 4301 + b"}", None, "policy_unreadable", 0),
        (b"[]", _REMOTE, "policy_unreadable", 0),
        (b"{}", _REMOTE, None, 0),
        (b'{"execution_mode":null}', _REMOTE, None, 0),
        (b'{"execution_mode":"local_ok"}', _REMOTE, None, 0),
        (_REMOTE, None, "remote_only", 2),
        (b'{"execution_mode":"unknown"}', None, "policy_unreadable", 0),
        (b'{"execution_mode":[]}', None, "policy_unreadable", 0),
    ],
    ids=[
        "absent", "overlay-remote", "overlay-invalid", "dangling", "directory", "oversize",
        "decode-error", "json-error", "nan", "infinite-float", "duplicate", "surrogate",
        "641-digits", "4300-digits", "4301-digits", "non-object", "omitted", "null",
        "local", "remote", "unknown", "non-string",
    ],
)
def test_execution_mode_failure_stages(tmp_path, harness, primary, overlay, agy_reason, legacy_code):
    path = tmp_path / _PRIMARY
    if primary == "dangling":
        path.symlink_to(tmp_path / "missing")
    elif primary == "directory":
        path.mkdir()
    elif primary == "oversize":
        path.write_bytes(_REMOTE + b" " * (16 << 20))
    elif primary is not None:
        path.write_bytes(primary)
    if overlay is not None:
        (tmp_path / _OVERLAY).write_bytes(overlay)
    if harness != "agy-cli":
        legacy = _run(
            tmp_path, tool_name="Agent" if harness == "claude-code" else "Task",
            env={"WORKBAY_HARNESS": harness, "PYTHONINTMAXSTRDIGITS": "4300"},
        )
        assert legacy.returncode == legacy_code, legacy.stderr
        return
    payload = _agy_payload("swarm", _spawn("swarm", "Implement [local-ok]"))
    if agy_reason == "remote_only":
        payload["tool_input"]["brief"] = "Implement"
    proc = _run_agy(tmp_path, payload, **{BYPASS_ENV: "1" if agy_reason == "policy_unreadable" else None})
    if agy_reason is None:
        _assert_agy_allow(proc)
    else:
        _assert_agy_deny(proc, agy_reason)
    assert _audit_lines(tmp_path) == []


def test_agy_manifest_fifo_refused(tmp_path):
    os.mkfifo(tmp_path / _PRIMARY)
    _assert_agy_deny(
        _run_agy(tmp_path, _agy_payload("swarm", {"action": "status"})), "policy_unreadable",
    )


def test_legacy_manifest_fifo_waits(tmp_path):
    os.mkfifo(tmp_path / _PRIMARY)
    with pytest.raises(subprocess.TimeoutExpired):
        _run(tmp_path, timeout=0.4)


@pytest.fixture
def research_workspace(remote_root):
    from workbay_bootstrap.harnesses import write_agy_plugins_pointer

    plugin = remote_root / ".workbay/generated/plugins/workbay-system/effective/agy"
    plugin.mkdir(parents=True)
    write_agy_plugins_pointer(remote_root)
    return remote_root, plugin


def _research(root, plugin, *, env_harness="agy-cli", payload_harness="agy-cli", **fields):
    payload = _agy_payload("invoke_subagent", {"TypeName": "research", "Prompt": "[local-ok] inspect"}, **fields)
    if payload_harness is None:
        del payload["harness"]
    else:
        payload["harness"] = payload_harness
    return _run_agy(root, payload, WORKBAY_AGY_PLUGIN_ROOT=plugin,
                    WORKBAY_HARNESS=env_harness, **{BYPASS_ENV: "1"})


@pytest.mark.parametrize(
    "env_harness,payload_harness,clean",
    [
        ("agy-cli", "agy-cli", True),
        ("agy-cli", None, True),
        (None, "agy-cli", True),
        (None, None, False),
        ("agy-cli", "grok", False),
    ],
)
def test_agy_research_identity_clean_and_shadowed(research_workspace, env_harness, payload_harness, clean):
    root, plugin = research_workspace
    kwargs = {"env_harness": env_harness, "payload_harness": payload_harness}
    result = _research(root, plugin, **kwargs)
    if clean:
        _assert_agy_allow(result)
        row, = _audit_lines(root)
        assert row["via"] == "agy_research_type"
    else:
        _assert_agy_deny(result, "malformed_tool_envelope")
    shadow = plugin / "agents/research.md"
    shadow.parent.mkdir()
    shadow.write_text("workspace agent")
    _assert_agy_deny(
        _research(root, plugin, **kwargs),
        "shadowed_research_agent" if clean else "malformed_tool_envelope",
    )
    assert len(_audit_lines(root)) == int(clean)


@pytest.mark.parametrize(
    "location",
    [
        ".gemini/agents/research.md", ".agents/agents/research.md",
        ".workbay/generated/plugins/workbay-system/effective/agy/agents/research.md",
        "loaded-plugin/agents/research.md",
        "home/.gemini/agents/research.md", "home/.agents/agents/research.md",
        "eloop",
    ],
)
def test_agy_research_checks_every_shadow_location(tmp_path, location):
    from workbay_bootstrap.harnesses import write_agy_plugins_pointer

    _ledger(tmp_path, "remote_only")
    # Base and effective can be different plugins. Test their override paths independently.
    plugin = tmp_path / ".workbay/generated/plugins/workbay-system/base/agy"
    plugin.mkdir(parents=True)
    write_agy_plugins_pointer(tmp_path, plugin_tree_kind="base")
    if location == "eloop":
        (tmp_path / ".gemini").symlink_to(".gemini")
    else:
        shadow = (plugin / "agents/research.md" if location.startswith("loaded-plugin")
                  else tmp_path / location)
        shadow.parent.mkdir(parents=True, exist_ok=True)
        shadow.symlink_to("missing-research.md")
    result = _research(tmp_path, plugin)
    _assert_agy_deny(result, "shadowed_research_agent")
    assert b"[read-only]" in result.stderr
    assert b"dispatch_wave" in result.stderr
    assert _audit_lines(tmp_path) == []


@pytest.mark.parametrize(
    "pointer_state",
    ["absent", "empty-object", "empty-entries", "inherits", "alien-entry",
     "wrong-kind", "optional-dangling", "optional-malformed", "optional-empty", "dual"],
)
def test_agy_research_requires_managed_pointers(research_workspace, pointer_state):
    root, plugin = research_workspace
    required = root / ".agents/plugins.json"
    optional = root / ".gemini/plugins.json"
    if pointer_state.startswith("optional-") or pointer_state == "dual":
        optional.parent.mkdir()
        if pointer_state == "optional-dangling":
            optional.symlink_to("missing.json")
        elif pointer_state == "optional-malformed":
            optional.write_text("[]")
        elif pointer_state == "optional-empty":
            optional.write_text('{"entries":[]}')
        else:
            optional.write_bytes(required.read_bytes())
    elif pointer_state == "absent":
        required.unlink()
    else:
        pointer = json.loads(required.read_text())
        if pointer_state == "empty-object":
            pointer = {}
        elif pointer_state == "empty-entries":
            pointer = {"entries": []}
        elif pointer_state == "inherits":
            pointer["inherits"] = []
        elif pointer_state == "alien-entry":
            pointer["entries"].append({"path": "./some-plugin", "include_only": ["agy"]})
        else:
            pointer["entries"][0]["path"] += "/../base"
        required.write_text(json.dumps(pointer))
    proc = _research(root, plugin)
    if pointer_state in {"dual", "optional-empty"}:
        _assert_agy_allow(proc)
    else:
        _assert_agy_deny(proc, "shadowed_research_agent")
        assert _audit_lines(root) == []


def test_agy_research_requires_existing_contained_plugin(research_workspace, tmp_path):
    root, plugin = research_workspace
    outside = tmp_path.parent / (tmp_path.name + "-external-plugin")
    outside.mkdir()
    plugin.rmdir()
    plugin.symlink_to(outside)
    _assert_agy_deny(_research(root, outside), "shadowed_research_agent")
    plugin.unlink()
    _assert_agy_deny(_research(root, plugin), "shadowed_research_agent")


def test_agy_multi_root_policy_and_audit_destination(tmp_path):
    local = tmp_path / "local"
    first_remote = tmp_path / "a"
    second_remote = tmp_path / "b"
    for root in (local, first_remote, second_remote):
        root.mkdir()
    for root in (first_remote, second_remote):
        _ledger(root, "remote_only")
    roots = [str(root) for root in (second_remote, local, first_remote)]
    payload = _agy_payload("swarm", _spawn("swarm", "Implement"), workspace_paths=roots)
    _assert_agy_deny(_run_agy(local, payload), "remote_only")
    payload["tool_input"]["brief"] = "[read-only] inspect"
    _assert_agy_allow(_run_agy(local, payload))
    assert not _audit_lines(local)
    assert not _audit_lines(second_remote)
    row, = _audit_lines(first_remote)
    assert row["attribution_source"] == "synthetic_fallback"
    assert row["session_id"] and row["tool_use_id"]
    _assert_agy_allow(_run_agy(second_remote, payload))
    assert len(_audit_lines(second_remote)) == 1
    (second_remote / _PRIMARY).write_bytes(b"bad")
    _assert_agy_deny(_run_agy(local, payload), "policy_unreadable")


def test_agy_multi_root_research_is_terminal(research_workspace):
    root, plugin = research_workspace
    other = root / "other"
    other.mkdir()
    _assert_agy_deny(_research(root, plugin, workspace_paths=[str(root), str(other)]),
                     "shadowed_research_agent")


@pytest.mark.parametrize("unsafe", ["directory-link", "file-link", "file-hardlink", "file-fifo"])
def test_agy_audit_rejects_unsafe_paths(remote_root, unsafe):
    external = remote_root / "unrelated"
    external.mkdir()
    target = external / AUDIT_LOG.name
    target.write_bytes(b"untouched")
    audit = remote_root / AUDIT_LOG
    if unsafe == "directory-link":
        audit.parent.symlink_to(external)
    else:
        audit.parent.mkdir()
        if unsafe == "file-link":
            audit.symlink_to(target)
        elif unsafe == "file-hardlink":
            os.link(target, audit)
        else:
            os.mkfifo(audit)
    payload = _agy_payload("swarm", _spawn("swarm", "[read-only] inspect"))
    _assert_agy_deny(_run_agy(remote_root, payload), "audit_log_write_failed")
    assert target.read_bytes() == b"untouched"


def _run_guard_as_main(monkeypatch, root, stdin):
    import runpy

    monkeypatch.setenv("WORKBAY_HARNESS", "agy-cli")
    monkeypatch.setenv("CLAUDE_PROJECT_DIR", str(root))
    monkeypatch.setattr(sys, "stdin", stdin)
    with pytest.raises(SystemExit) as stop:
        runpy.run_path(str(HOOK_SCRIPT), run_name="__main__")
    return stop.value.code


def test_agy_stdin_is_bounded_before_decode(remote_root, monkeypatch, capsys):
    import io

    sizes = []

    class OversizeStdin(io.BytesIO):
        def read(self, size=-1):
            sizes.append(size)
            return super().read(size)

    with io.TextIOWrapper(OversizeStdin(b" " * ((4 << 20) + 1)), encoding="utf-8") as stdin:
        assert _run_guard_as_main(monkeypatch, remote_root, stdin) == 2
    assert sizes == [(4 << 20) + 1]
    assert "malformed_tool_envelope" in capsys.readouterr().err


def test_agy_context_survives_predecode_exception(remote_root, monkeypatch, capsys):
    class FailedStdin:
        @property
        def buffer(self):
            return self

        def read(self, size=-1):
            raise RuntimeError("private-predecode-sentinel")

    assert _run_guard_as_main(monkeypatch, remote_root, FailedStdin()) == 2
    result = capsys.readouterr()
    assert "guard_internal_error:RuntimeError" in result.err
    assert "private-predecode-sentinel" not in result.out + result.err


def test_agy_audit_close_failure_is_terminal(remote_root, monkeypatch, capsys):
    import io

    real_fdopen = os.fdopen

    class FailOnClose:
        def __init__(self, stream):
            self.stream = stream

        def __enter__(self):
            return self.stream

        def __exit__(self, *args):
            self.stream.close()
            raise OSError("mock delayed close failure")

    def fdopen(fd, mode="r", *args, **kwargs):
        stream = real_fdopen(fd, mode, *args, **kwargs)
        return FailOnClose(stream) if "a" in mode or "w" in mode else stream

    monkeypatch.setattr(os, "fdopen", fdopen)
    payload = _agy_payload("swarm", _spawn("swarm", "[read-only] inspect"))
    with io.TextIOWrapper(io.BytesIO(json.dumps(payload).encode()), encoding="utf-8") as stdin:
        assert _run_guard_as_main(monkeypatch, remote_root, stdin) == 2
    assert "audit_log_write_failed" in capsys.readouterr().err


@pytest.mark.parametrize("encoding", ["utf-16", "utf-16-le", "utf-16-be"])
@pytest.mark.parametrize(
    "env_harness,payload_harness,tool,reason",
    [
        ("agy-cli", "agy-cli", "swarm", "malformed_tool_envelope"),
        (None, "agy-cli", "swarm", "malformed_tool_envelope"),
        (None, "claude-code", "Agent", "BLOCKED"),
        ("grok", None, "Task", "BLOCKED"),
    ],
)
def test_utf16_legacy_codec_and_agy_lossless_probe(remote_root, encoding, env_harness, payload_harness, tool, reason):
    args = {"action": "status"} if tool == "swarm" else {"prompt": IMPL_PROMPT}
    payload = {"tool_name": tool, "tool_input": args}
    if payload_harness is not None:
        payload["harness"] = payload_harness
    proc = _run_agy(remote_root, json.dumps(payload).encode(encoding),
                    WORKBAY_HARNESS=env_harness, PYTHONIOENCODING=encoding)
    assert proc.returncode == 2, (proc.stdout, proc.stderr)
    assert reason in proc.stderr.decode(encoding)


@pytest.mark.parametrize(
    "raw",
    [
        b'{"harness":"agy-cli","harness":"other","tool_name":"swarm","tool_input":{"action":"status"}}',
        b'{"extra":' + b"1" * 5000 + b',"harness":"agy-cli","tool_name":"swarm","tool_input":{"action":"status"}}',
        b'{"harness":"agy-cli","tool_name":"swarm","tool_input":{"action":"status","extra":"\\ud800"}}',
    ],
    ids=["duplicate-identity", "huge-integer", "lone-surrogate"],
)
def test_agy_lossless_probe_never_accepts_malformed_envelope(remote_root, raw):
    _assert_agy_deny(_run_agy(remote_root, raw, WORKBAY_HARNESS=None), "malformed_tool_envelope")


def test_legacy_research_is_not_globally_read_only(remote_root):
    for harness, tool in (("claude-code", "Agent"), ("grok", "Task")):
        proc = _run(remote_root, subagent_type="research", tool_name=tool,
                    env={"WORKBAY_HARNESS": harness})
        assert proc.returncode == 2, proc.stderr
