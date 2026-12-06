#!/usr/bin/env python3
"""PreToolUse admission under ``remote_only``.

AGY launches are evaluated against all host workspaces. Management verbs,
verified built-in research, and audited explicit grants admit AGY tool calls.
The check runs at launch. The host owns worker tool permissions after launch.

Operator directive (2026-09-08): when the install was provisioned with
``--with-remote`` (install ledger ``execution_mode: remote_only``), every
implement / fix / repair lane is dispatched to the remote VM through
``dispatch_wave`` / ``run_offload_pass``; in-process harness subagents are
limited to **read-only** grunt work (classification, prior-art lookup, fetching,
report drafting). A coordinator that spawns a local ``Agent`` to "just edit the
small thing" has silently dropped that policy -- the same prohibited
substitution as a local backend fallback -- and nothing complained at the time.

A rule that depends on an agent remembering it is a buffer, not a drain: this
hook is the drain. It refuses the implementation-shaped local subagent before it
runs and names the sanctioned primitive.

Contract (Claude Code harness; ``Agent`` is the in-process subagent tool):
    stdin  : JSON payload with tool_name and tool_input.{prompt,description,subagent_type}
    args   : none
    stderr : BLOCKED message naming dispatch_wave / run_offload_pass + the override
             (exit-2 PreToolUse feedback is read from stderr; stdout is dropped)
    exit 0 : allow
    exit 2 : block

Predicate -- ALL of:
    1. the ledger at ``$CLAUDE_PROJECT_DIR`` (or cwd) reads ``execution_mode: remote_only``
       (same file precedence as ``workbay_protocol.bootstrap.load_execution_mode``;
       any other value, a missing file, or unreadable JSON reads as ``local_ok``);
    2. the subagent type is not tool-restricted read-only (``Explore``, ``Plan``, ...);
    3. the prompt/description does not declare itself read-only;
    4. the prompt/description carries implementation intent (implement / fix /
       edit / patch / refactor / commit / resolve conflict / ...).

Easy override (the directive: "an easy override so work does not get blocked"):
    - put ``[local-ok]`` anywhere in the Agent prompt or description, or
    - set ``WORKBAY_ALLOW_LOCAL_IMPLEMENT_SUBAGENT=1`` in the harness environment.
    Every bypass is audit-logged to ``.task-state/agent_remote_only_bypass.jsonl``.

Legacy Agent/Task fail-open: parse errors, foreign tool names, and unexpected
shapes allow. AGY uses a separate fail-closed envelope and policy reader.
"""

from __future__ import annotations

from contextlib import suppress
import datetime
import io
import json
import math
import os
import re
import stat
import sys
import uuid
from pathlib import Path

_BYPASS_ENV = "WORKBAY_ALLOW_LOCAL_IMPLEMENT_SUBAGENT"
_BYPASS_MARKER = "[local-ok]"
_AUDIT_FILE = "agent_remote_only_bypass.jsonl"

# Mirrors workbay_protocol.paths.MANIFEST_NAME_PRECEDENCE. Duplicated on purpose:
# hooks run under the harness's python3, not the repo .venv, so importing the
# package would make the guard's availability depend on an editable install.
_MANIFEST_NAME_PRECEDENCE = (".workbay-bootstrap.json", ".workbay-overlay.json")

_GUARDED_TOOL_NAMES = frozenset({"Agent", "Task"})
_AGY_HARNESS = "agy-cli"
_AGY_TOOLS = frozenset({"invoke_subagent", "swarm"})
_SWARM_MANAGEMENT = frozenset({"status", "models", "title", "kill", "model"})
_READ_ONLY_MARKER = "[read-only]"
_MAX_CANONICAL_STDIN_BYTES = 4 << 20
_MAX_POLICY_BYTES = 16 << 20
_MAX_JSON_DEPTH = 512
_AGY_PLUGIN_TREE = Path(".workbay/generated/plugins/workbay-system")
_MANAGED_POINTER_PATHS = {(_AGY_PLUGIN_TREE / kind).as_posix() for kind in ("base", "effective")}
_LAST_AGY_CONTEXT = False

# Subagent types whose tool set excludes Edit/Write/NotebookEdit. They cannot
# implement regardless of what the prompt says.
_READ_ONLY_SUBAGENT_TYPES = frozenset({"Explore", "Plan", "claude-code-guide"})

# An affirmative read-only declaration in the brief wins over implementation
# vocabulary: "READ-ONLY: report which fix landed" is a classifier, not a lane.
_READ_ONLY_DECLARATION = re.compile(
    r"\bread[\s_-]?only\b|\bdo not (?:edit|modify|write|touch|change)\b|\bno (?:edits|writes|code changes)\b",
    re.IGNORECASE,
)

# Implementation intent. Word-bounded so "fixture" / "commitment" / "editor" do
# not match; verbs are anchored to their common objects where the bare verb is
# too ambiguous ("write a report" is read-only, "write the module" is not).
_IMPLEMENTATION_INTENT = re.compile(
    r"\b(?:"
    r"implement(?:s|ed|ing)?"
    r"|fix(?:es|ed|ing)?"
    r"|patch(?:es|ed|ing)?"
    r"|refactor(?:s|ed|ing)?"
    r"|edit(?:s|ed|ing)?"
    r"|modify(?:ing)?|modifies|modified"
    r"|rewrite(?:s|ing)?|rewrote"
    r"|resolve (?:the |these |all )?(?:merge )?conflicts?"
    r"|complete the merge"
    r"|git commit|slice-commit|slice-start|stage the (?:result|changes|diff)"
    r"|apply (?:the |this |a )?(?:patch|diff|change|fix)"
    r"|(?:write|create|add|update|change) (?:the |a |an |this |new )?(?:file|module|function|class|test|hook|script|code)s?"
    r")\b",
    re.IGNORECASE,
)


def _repo_root() -> Path:
    return Path(os.environ.get("CLAUDE_PROJECT_DIR") or os.getcwd())


class _AgyDenial(ValueError):
    """A terminal AGY denial with a safe-to-report reason."""


def _no_duplicate_keys(pairs: list[tuple[str, object]]) -> dict:
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate JSON key")
        obj[key] = value
    return obj


def _limited_int(token: str) -> int:
    if len(token.removeprefix("-")) > 640:
        raise ValueError("oversized JSON integer")
    return int(token)


def _finite_float(token: str) -> float:
    value = float(token)
    if not math.isfinite(value):
        raise ValueError("non-finite JSON number")
    return value


def _validate_json_tree(value: object, depth: int = 0) -> None:
    if depth > _MAX_JSON_DEPTH:
        raise ValueError("JSON nesting exceeds depth limit")
    if isinstance(value, str):
        value.encode("utf-8")  # Reject escaped lone surrogates.
    elif isinstance(value, dict):
        for key, item in value.items():
            key.encode("utf-8")
            _validate_json_tree(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            _validate_json_tree(item, depth + 1)


def _strict_json_object(raw: bytes) -> dict:
    data = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_no_duplicate_keys,
        parse_int=_limited_int,
        parse_float=_finite_float,
        parse_constant=_finite_float,
    )
    if not isinstance(data, dict):
        raise ValueError("expected JSON object")
    _validate_json_tree(data)
    return data


def _read_policy_object(path: Path, *, no_follow: bool = False) -> dict:
    extra_flags = os.O_NONBLOCK | (os.O_NOFOLLOW if no_follow else 0)
    with open(path, "rb", opener=lambda name, flags: os.open(name, flags | extra_flags)) as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > _MAX_POLICY_BYTES:
            raise ValueError("policy file is not a bounded regular file")
        raw = stream.read(_MAX_POLICY_BYTES + 1)
    if len(raw) > _MAX_POLICY_BYTES:
        raise ValueError("policy file exceeds size limit")
    return _strict_json_object(raw)


def _agy_execution_mode(root: Path) -> str:
    for name in _MANIFEST_NAME_PRECEDENCE:
        candidate = root / name
        try:
            os.lstat(candidate)
        except FileNotFoundError:
            continue
        except OSError:
            return "indeterminate"
        try:
            mode = _read_policy_object(candidate).get("execution_mode")
        except (OSError, ValueError, RecursionError):
            return "indeterminate"
        if mode in (None, "local_ok"):
            return "local_ok"
        if mode == "remote_only":
            return "remote_only"
        return "indeterminate"
    return "local_ok"


def _execution_mode(root: Path, *, fail_closed_on_error: bool = False) -> str:
    """Read policy with the selected harness's error and fallback contract."""
    if fail_closed_on_error:
        return _agy_execution_mode(root)
    for name in _MANIFEST_NAME_PRECEDENCE:
        candidate = root / name
        try:
            raw = candidate.read_text(encoding="utf-8")
        except OSError:
            continue
        try:
            data = json.loads(raw)
        except ValueError:
            return "local_ok"
        if isinstance(data, dict) and data.get("execution_mode") == "remote_only":
            return "remote_only"
        return "local_ok"
    return "local_ok"


def _brief_text(tool_input: dict) -> str:
    parts = []
    for key in ("prompt", "description"):
        value = tool_input.get(key)
        if isinstance(value, str):
            parts.append(value)
    return "\n".join(parts)


def classify(tool_input: dict) -> tuple[str, str | None]:
    """Return ``(verdict, detail)`` where verdict is ``allow`` | ``block``.

    Pure function over the tool input so the decision table is unit-testable
    without the ledger; ``main`` layers the ledger and the bypasses on top.
    """
    subagent_type = tool_input.get("subagent_type")
    if isinstance(subagent_type, str) and subagent_type in _READ_ONLY_SUBAGENT_TYPES:
        return "allow", f"read-only subagent_type {subagent_type!r}"
    text = _brief_text(tool_input)
    if not text:
        return "allow", "no brief text"
    if _READ_ONLY_DECLARATION.search(text):
        return "allow", "brief declares itself read-only"
    match = _IMPLEMENTATION_INTENT.search(text)
    if match is None:
        return "allow", "no implementation intent"
    return "block", match.group(0)


def _append_agy_audit(audit_root: Path, record: dict) -> bool:
    wrote_ok = False
    try:
        root_fd = os.open(audit_root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            # Reopen an existing state directory with O_NOFOLLOW below.
            with suppress(FileExistsError):
                os.mkdir(".task-state", 0o700, dir_fd=root_fd)
            state_fd = os.open(".task-state", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root_fd)
            try:
                flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK
                audit_fd = os.open(_AUDIT_FILE, flags, 0o600, dir_fd=state_fd)
                try:
                    info = os.fstat(audit_fd)
                    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                        return False
                    with os.fdopen(audit_fd, "a", encoding="utf-8", closefd=False) as fh:
                        fh.write(json.dumps(record) + "\n")
                    wrote_ok = True
                finally:
                    os.close(audit_fd)
            finally:
                os.close(state_fd)
        finally:
            os.close(root_fd)
    except OSError:
        return False
    return wrote_ok


def _correlation_id(value: object) -> str | None:
    if isinstance(value, str):
        return value.strip() or None
    return None


def _log_bypass(
    *, via: str, tool_input: dict, intent: str | None, audit_root: Path | None = None,
    session_id: object = None, tool_use_id: object = None,
) -> bool | None:
    """Append an AGY grant receipt or a legacy best-effort audit record."""
    record = {
        "event": "agent_remote_only_bypass",
        "via": via,
        "bypass_env": _BYPASS_ENV,
        "bypass_marker": _BYPASS_MARKER,
        "subagent_type": tool_input.get("subagent_type"),
        "description": tool_input.get("description"),
        "matched_intent": intent,
        "ts": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    if audit_root is not None:
        session_id = _correlation_id(session_id)
        tool_use_id = _correlation_id(tool_use_id)
        record.update(
            session_id=session_id or uuid.uuid4().hex,
            tool_use_id=tool_use_id or uuid.uuid4().hex,
            attribution_source="host" if session_id and tool_use_id else "synthetic_fallback",
        )
        return _append_agy_audit(audit_root, record)

    try:
        state_dir = _repo_root() / ".task-state"
        state_dir.mkdir(parents=True, exist_ok=True)
        with (state_dir / _AUDIT_FILE).open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record) + "\n")
    except OSError:  # Agent/Task audit has always been best effort.
        pass


def _blocked_message(intent: str, subagent_type: object) -> str:
    return (
        "BLOCKED: local implementation subagent under execution_mode=remote_only.\n\n"
        f"This install was provisioned with --with-remote: implementation lanes go to "
        f"the remote VM, not to an in-process Agent (matched intent: {intent!r}, "
        f"subagent_type={subagent_type!r}).\n\n"
        "Dispatch it instead:\n"
        "  - dispatch_wave / dispatch_lane_work on workbay-orchestrator-mcp (lane fan-out), or\n"
        "  - run_offload_pass for a single bounded pass.\n"
        "Model and effort are chosen per session; do not hardcode one in the brief.\n\n"
        "Local Agent subagents stay allowed for read-only work (classification, "
        "prior-art lookup, fetching, report drafting) -- say so in the brief "
        "(e.g. 'READ-ONLY:'), or use a read-only subagent_type such as Explore.\n\n"
        f"Override when the VM genuinely cannot do it: put `{_BYPASS_MARKER}` in the "
        f"Agent prompt, or set {_BYPASS_ENV}=1 in the harness environment. Every "
        f"bypass is logged to .task-state/{_AUDIT_FILE}.\n"
        "See docs/workbay/rules/offload-remote-playbook.md (When remote preference applies)."
    )


def _agy_roots(root: Path, payload: dict) -> tuple[Path, list[Path]]:
    inputs = payload.get("workspace_paths", [str(root)])
    if not isinstance(inputs, list) or not inputs:
        raise _AgyDenial("malformed_tool_envelope")
    try:
        root = root.resolve(strict=True)
        roots = []
        for entry in inputs:
            if not isinstance(entry, str) or not Path(entry).is_absolute():
                raise _AgyDenial("malformed_tool_envelope")
            workspace = Path(entry).resolve(strict=True)
            if not workspace.is_dir():
                raise _AgyDenial("malformed_tool_envelope")
            roots.append(workspace)
    except (OSError, ValueError, RuntimeError) as exc:
        raise _AgyDenial("malformed_tool_envelope") from exc
    if root not in roots:
        raise _AgyDenial("malformed_tool_envelope")
    return root, roots


def _managed_pointer_entry(root: Path, plugin: Path, entry: object) -> bool:
    if not isinstance(entry, dict) or entry.get("include_only") != ["agy"]:
        return False
    path = entry.get("path")
    if not isinstance(path, str):
        return False
    # Follow workbay_bootstrap.harnesses._normalize_rel_pointer_path.
    rel = path.strip()
    while rel.startswith("./"):
        rel = rel[2:]
    rel = rel.rstrip("/")
    if rel not in _MANAGED_POINTER_PATHS:
        return False
    resolved = (root / rel / "agy").resolve(strict=True)
    return resolved == plugin and resolved.is_relative_to(root)


def _managed_research_pointer(
    path: Path, root: Path, plugin: Path, *, required: bool,
) -> bool:
    try:
        info = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return not required
    if not stat.S_ISREG(info.st_mode):
        return False
    pointer = _read_policy_object(path, no_follow=True)
    entries = pointer.get("entries")
    return (
        "inherits" not in pointer and isinstance(entries, list)
        and (bool(entries) or not required)
        and all(_managed_pointer_entry(root, plugin, entry) for entry in entries)
    )


def _verified_builtin_research(root: Path, roots: list[Path]) -> bool:
    plugin_root = os.environ.get("WORKBAY_AGY_PLUGIN_ROOT")
    if roots != [root] or not plugin_root:
        return False
    try:
        plugin = Path(plugin_root).resolve(strict=True)
        if not plugin.is_dir() or not plugin.is_relative_to(root):
            return False
        home = Path.home()
        for search_root in (
            root / ".gemini", root / ".agents", root / _AGY_PLUGIN_TREE / "effective/agy",
            plugin, home / ".gemini", home / ".agents",
        ):
            try:
                os.lstat(search_root / "agents/research.md")
            except (FileNotFoundError, NotADirectoryError):
                continue
            return False
        return _managed_research_pointer(root / ".agents/plugins.json", root, plugin, required=True) and (
            _managed_research_pointer(root / ".gemini/plugins.json", root, plugin, required=False)
        )
    except (OSError, ValueError, RuntimeError):
        # A pointer or override directory with an uncertain state cannot prove the provider.
        return False


def _agy_spawn_fields(tool: str, args: dict) -> dict:
    if tool == "invoke_subagent":
        required = {"TypeName": "subagent_type", "Prompt": "prompt"}
        optional = "Role"
    else:
        required = {"brief": "prompt"}
        optional = "name"
    if any(not isinstance(args.get(field), str) for field in required) or (
        optional in args and not isinstance(args[optional], str)
    ):
        raise _AgyDenial("malformed_tool_input")
    result = {dest: args[src] for src, dest in required.items()}
    if optional in args:
        result["description"] = args[optional]
    return result


def _agy_spawn_grant(tool: str, brief: dict) -> str:
    prompt = brief["prompt"].lstrip()
    marker_length = len(_READ_ONLY_MARKER)
    if prompt[:marker_length].lower() == _READ_ONLY_MARKER and prompt[marker_length:].strip():
        return "read_only_marker"
    if os.environ.get(_BYPASS_ENV) == "1":
        return "env"
    if _BYPASS_MARKER in _brief_text(brief):
        return "marker"
    reason = "empty_brief" if tool == "swarm" and not prompt else "remote_only"
    raise _AgyDenial(
        f"{reason}: use a leading [read-only] token with a non-empty brief for advisory work. "
        "Dispatch implementation via dispatch_wave or run_offload_pass. "
        f"Use {_BYPASS_MARKER} or {_BYPASS_ENV}=1 for an audited local override."
    )


def _emit_agy_allow() -> int:
    print('{"decision": "allow"}')
    return 0


def _emit_agy_deny(reason: str) -> int:
    print(f"BLOCKED: {reason}", file=sys.stderr)
    return 2


def _admit_agy(payload: dict) -> int:
    raw_payload_harness = payload.get("harness")
    tool = payload.get("tool_name", payload.get("toolName"))
    if raw_payload_harness not in (None, _AGY_HARNESS) or (
        not isinstance(tool, str) or tool not in _AGY_TOOLS
    ) or payload.get("hook_event_name", "PreToolUse") != "PreToolUse":
        raise _AgyDenial("malformed_tool_envelope")

    root, roots = _agy_roots(_repo_root(), payload)
    modes = {workspace: _execution_mode(workspace, fail_closed_on_error=True) for workspace in roots}
    if "indeterminate" in modes.values():
        raise _AgyDenial("policy_unreadable")
    remote_roots = [workspace for workspace, mode in modes.items() if mode == "remote_only"]
    if not remote_roots:
        return _emit_agy_allow()

    args = payload.get("tool_input")
    if tool == "swarm":
        action = args.get("action") if isinstance(args, dict) else None
        if not isinstance(action, str):
            raise _AgyDenial("invalid_swarm_action")
        if action in _SWARM_MANAGEMENT:
            return _emit_agy_allow()
        if action != "add":
            raise _AgyDenial("invalid_swarm_action")
    if not isinstance(args, dict):
        raise _AgyDenial("malformed_tool_input")
    brief = _agy_spawn_fields(tool, args)
    if brief.get("subagent_type") == "research":
        if os.environ.get("WORKBAY_HARNESS") != _AGY_HARNESS and raw_payload_harness != _AGY_HARNESS:
            raise _AgyDenial("malformed_tool_envelope")
        if not _verified_builtin_research(root, roots):
            raise _AgyDenial(
                'shadowed_research_agent: use a leading [read-only] brief with swarm(action="add") '
                'or invoke_subagent(TypeName="self"). For implementation, use dispatch_wave or run_offload_pass.'
            )
        via = "agy_research_type"
    else:
        via = _agy_spawn_grant(tool, brief)
    audit_root = root if modes[root] == "remote_only" else min(remote_roots, key=str)
    if not _log_bypass(
        via=via, tool_input=brief, intent=None, audit_root=audit_root,
        session_id=payload.get("session_id"), tool_use_id=payload.get("tool_use_id"),
    ):
        raise _AgyDenial("audit_log_write_failed")
    return _emit_agy_allow()


class _ObjectPairs(list):
    """Retain JSON object key order and duplicates during harness discovery."""


def _probe_agy_identity(raw: bytes) -> bool:
    # The probe identifies the harness only. Keep raw bytes for strict decoding
    # and retain integer tokens without applying Python's integer digits limit.
    try:
        pairs = json.loads(raw, object_pairs_hook=_ObjectPairs, parse_int=str)
    except (ValueError, RecursionError):
        return False
    return isinstance(pairs, _ObjectPairs) and any(
        (key == "harness" and value == _AGY_HARNESS)
        or (key in {"tool_name", "toolName"} and isinstance(value, str) and value in _AGY_TOOLS)
        for key, value in pairs
    )


def _read_agy_payload(raw: bytes) -> dict:
    if len(raw) > _MAX_CANONICAL_STDIN_BYTES:
        raise _AgyDenial("malformed_tool_envelope")
    try:
        return _strict_json_object(raw)
    except (ValueError, RecursionError) as exc:
        raise _AgyDenial("malformed_tool_envelope") from exc


def _legacy_main(payload: object) -> int:
    if not isinstance(payload, dict):
        return 0
    if payload.get("tool_name", payload.get("toolName")) not in _GUARDED_TOOL_NAMES:
        return 0
    tool_input = payload.get("tool_input")
    if not isinstance(tool_input, dict):
        return 0
    if _execution_mode(_repo_root()) != "remote_only":
        return 0

    verdict, detail = classify(tool_input)
    if verdict == "allow":
        return 0

    if os.environ.get(_BYPASS_ENV) == "1":
        _log_bypass(via="env", tool_input=tool_input, intent=detail)
        return 0
    if _BYPASS_MARKER in _brief_text(tool_input):
        _log_bypass(via="marker", tool_input=tool_input, intent=detail)
        return 0

    print(_blocked_message(detail or "", tool_input.get("subagent_type")), file=sys.stderr)
    return 2


def main() -> int:
    global _LAST_AGY_CONTEXT
    _LAST_AGY_CONTEXT = os.environ.get("WORKBAY_HARNESS") == _AGY_HARNESS
    try:
        if _LAST_AGY_CONTEXT:
            raw = sys.stdin.buffer.read(_MAX_CANONICAL_STDIN_BYTES + 1)
            return _admit_agy(_read_agy_payload(raw))
        raw = sys.stdin.buffer.read()
        if _probe_agy_identity(raw):
            _LAST_AGY_CONTEXT = True
            return _admit_agy(_read_agy_payload(raw))
    except _AgyDenial as exc:
        return _emit_agy_deny(str(exc))

    # Replay the untouched bytes through the harness's original text codec.
    with io.TextIOWrapper(io.BytesIO(raw), encoding=sys.stdin.encoding, errors=sys.stdin.errors) as stream:
        try:
            payload = json.load(stream)
        except ValueError:
            return 0
    return _legacy_main(payload)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # Legacy handlers retain their exit-0 error contract.
        sys.exit(_emit_agy_deny(f"guard_internal_error:{type(exc).__name__}") if _LAST_AGY_CONTEXT else 0)
