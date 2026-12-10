#!/usr/bin/env python3
"""Stdlib-only agy plugin hook boundary adapter.

Bundled into ``effective/agy/hooks/run.py`` by ``generate_agent_workflows.py``.
``agy`` executes plugin hooks with OS ``cwd == <plugin_dir>`` as::

    python3 ./hooks/run.py <hook-script-name> [args...]

This adapter reads camelCase stdin JSON from ``agy``, resolves the workspace
root from ``cwd`` or ``workspacePaths[0]``, ``os.chdir``s into it, sets
``WORKBAY_HARNESS=agy-cli``, normalizes stdin into WorkBay's canonical snake_case
hook payload, invokes ``<workspace>/scripts/hooks/<hook>`` with the active
workspace Python (``.venv/bin/python`` when present else ``sys.executable``),
and translates WorkBay hook outputs into ``agy`` stdout JSON.

Bound hooks prepend --event PreToolUse --tools <csv>. They verify the host
stage, tool and workspace, and require an explicit verdict from the guard.
"""

from __future__ import annotations

from contextlib import suppress
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import selectors
import signal
import subprocess
import sys
import time
from typing import Any

_DEFAULT_TIMEOUT_SECONDS = 30
_MAX_STDIN_BYTES = 1 << 20
_MAX_OUTPUT_BYTES = 64 << 10
_MAX_REASON_CHARS = 2048
_MAX_JSON_DEPTH = 512
_PIPE_CHUNK_BYTES = 16 << 10
_CLEANUP_TIMEOUT_SECONDS = 0.25
_BINDING_FLAGS = frozenset({"--event", "--tools"})
_CANONICAL_HOOK_NAME = re.compile(r"[A-Za-z0-9_.][A-Za-z0-9_.-]*")
_TOOL_NAME_MAP: dict[str, str] = {
    "grep_search": "Grep",
    "find_by_name": "Glob",
}
_NATIVE_AGENT_ARGS = {
    "invoke_subagent": {"TypeName": "subagent_type", "Prompt": "prompt", "Role": "description"},
    "swarm": {"brief": "prompt", "name": "description"},
}


class _BoundDenial(ValueError):
    """Expected, safe-to-report denial at the bound adapter boundary."""


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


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


def _strict_json_object(text: str) -> dict[str, Any]:
    data = json.loads(
        text,
        object_pairs_hook=_unique_object,
        parse_int=_limited_int,
        parse_float=_finite_float,
        parse_constant=_finite_float,
    )
    if not isinstance(data, dict):
        raise ValueError("expected JSON object")
    _validate_json_tree(data)
    return data


def resolve_workspace_root(payload: dict[str, Any]) -> Path:
    """Resolve the workspace root from ``agy`` stdin payload."""
    cwd_value = payload.get("cwd")
    if isinstance(cwd_value, str) and cwd_value.strip():
        candidate = Path(cwd_value).expanduser()
        if candidate.is_dir():
            return candidate.resolve()

    workspace_paths = payload.get("workspacePaths")
    if isinstance(workspace_paths, list):
        for entry in workspace_paths:
            if isinstance(entry, str) and entry.strip():
                candidate = Path(entry).expanduser()
                if candidate.is_dir():
                    return candidate.resolve()

    if isinstance(cwd_value, str) and cwd_value.strip():
        return Path(cwd_value).expanduser().resolve()
    return Path.cwd().resolve()


def resolve_workspace_python(workspace_root: Path) -> str:
    """Prefer workspace ``.venv/bin/python`` when executable; else ``sys.executable``."""
    venv_python = workspace_root / ".venv" / "bin" / "python"
    if venv_python.is_file() and os.access(venv_python, os.X_OK):
        return str(venv_python)
    return sys.executable


def is_canonical_hook_name(hook_name: object) -> bool:
    """Accept only a plain file name; never strip or otherwise rewrite it.

    The release classifier resolves bound handlers by their exact name, so the
    runtime must refuse any name it would have to rewrite to dispatch.
    """
    return (
        isinstance(hook_name, str)
        and _CANONICAL_HOOK_NAME.fullmatch(hook_name) is not None
        and hook_name not in {".", ".."}
    )


def _git_common_dir(workspace_dir: Path) -> Path | None:
    """Return the resolved git common dir of a linked worktree, else ``None``."""
    if not (workspace_dir / ".git").is_file():
        return None
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update({"GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_TERMINAL_PROMPT": "0"})
    try:
        proc = subprocess.run(
            ["git", "-C", str(workspace_dir), "rev-parse", "--git-common-dir"],  # noqa: S607 - fixed argv, scrubbed GIT_* env
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
            env=env,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    value = proc.stdout.strip()
    if proc.returncode != 0 or not value:
        return None
    common_dir = Path(value)
    if not common_dir.is_absolute():
        common_dir = workspace_dir / common_dir
    return common_dir.resolve()


def _package_hooks_dir() -> Path | None:
    """Return ``workbay_system.data_root()/scripts/hooks`` without importing it."""
    try:
        spec = importlib.util.find_spec("workbay_system")
    except (ImportError, ValueError):
        return None
    if spec is None or not spec.origin or not spec.submodule_search_locations:
        return None
    return (Path(spec.origin).resolve().parent / "payload" / "scripts" / "hooks").resolve()


def _is_allowed_hooks_dir(workspace_dir: Path, hooks_dir: Path) -> bool:
    """Accept an in-workspace hooks dir or one of the two bootstrap-owned roots.

    Adopted linked worktrees link ``scripts/hooks`` to the primary's
    ``.workbay/remote`` clone; package installs link it to the installed
    ``workbay_system`` payload. Any other external target fails closed.
    """
    if hooks_dir.is_relative_to(workspace_dir):
        return True
    common_dir = _git_common_dir(workspace_dir)
    if common_dir is not None and common_dir.name == ".git":
        primary = common_dir.parent
        if (primary / ".workbay-bootstrap.json").is_file():
            remote_root = (primary / ".workbay" / "remote").resolve()
            if remote_root.is_relative_to(primary) and hooks_dir == (remote_root / "scripts" / "hooks").resolve():
                return True
    package_hooks = _package_hooks_dir()
    return package_hooks is not None and hooks_dir == package_hooks


def resolve_hook_script(workspace_root: Path, hook_name: str) -> Path:
    """Resolve ``<hook_name>`` strictly under ``<workspace>/scripts/hooks/``."""
    if not is_canonical_hook_name(hook_name):
        raise ValueError(f"invalid hook script name: {hook_name!r}")

    workspace_dir = workspace_root.resolve()
    hooks_dir = (workspace_root / "scripts" / "hooks").resolve()
    if not _is_allowed_hooks_dir(workspace_dir, hooks_dir):
        raise ValueError(f"scripts/hooks escapes the workspace: {hook_name!r}")
    candidates = [hooks_dir / hook_name]
    if not hook_name.endswith((".py", ".sh")):
        candidates.append(hooks_dir / f"{hook_name}.py")

    for candidate in candidates:
        resolved = candidate.resolve()
        if not resolved.is_relative_to(hooks_dir):
            raise ValueError(f"hook script escapes scripts/hooks: {hook_name!r}")
        if resolved.is_file():
            return resolved

    raise FileNotFoundError(f"hook script not found under {hooks_dir}: {hook_name!r}")


def _normalize_tool_input(
    raw_args: Any, tool_name: str | None = None
) -> dict[str, Any]:
    if not isinstance(raw_args, dict):
        return {}
    normalized = dict(raw_args)
    if "command" not in normalized and isinstance(raw_args.get("CommandLine"), str):
        normalized["command"] = raw_args["CommandLine"]
    if "file_path" not in normalized:
        for key in ("Path", "TargetFile", "AbsolutePath"):
            value = raw_args.get(key)
            if isinstance(value, str) and value.strip():
                normalized["file_path"] = value
                break
    if tool_name in {"Grep", "Glob", "grep_search", "find_by_name"}:
        if "pattern" not in normalized:
            for key in ("Pattern", "Query", "query"):
                value = raw_args.get(key)
                if isinstance(value, str) and value.strip():
                    normalized["pattern"] = value
                    break
            else:
                exts = raw_args.get("Extensions") or raw_args.get("extensions")
                if isinstance(exts, list):
                    clean_exts = [
                        e.strip().lstrip(".")
                        for e in exts
                        if isinstance(e, str) and e.strip().lstrip(".")
                    ]
                    if clean_exts:
                        normalized["pattern"] = f"*.{clean_exts[0]}"
        if "path" not in normalized:
            for key in (
                "SearchPath",
                "searchPath",
                "SearchDirectory",
                "searchDirectory",
                "Path",
                "AbsolutePath",
            ):
                value = raw_args.get(key)
                if isinstance(value, str) and value.strip():
                    normalized["path"] = value
                    break
        if "glob" not in normalized and "include" not in normalized:
            for key in ("Glob", "Include"):
                value = raw_args.get(key)
                if isinstance(value, str) and value.strip():
                    normalized["glob"] = value
                    break
            else:
                includes = raw_args.get("Includes") or raw_args.get("includes")
                if isinstance(includes, list):
                    clean_includes = [
                        item.strip()
                        for item in includes
                        if isinstance(item, str) and item.strip()
                    ]
                    if clean_includes:
                        normalized["glob"] = (
                            clean_includes[0]
                            if len(clean_includes) == 1
                            else ",".join(clean_includes)
                        )
    return normalized


def normalize_stdin_payload(
    payload: dict[str, Any], workspace_root: Path
) -> dict[str, Any]:
    """Translate ``agy`` camelCase stdin JSON into WorkBay's canonical hook payload."""
    canonical: dict[str, Any] = {
        "cwd": str(workspace_root),
        "harness": "agy-cli",
    }

    if isinstance(payload.get("conversationId"), str):
        canonical["session_id"] = payload["conversationId"]
    if isinstance(payload.get("transcriptPath"), str):
        canonical["transcript_path"] = payload["transcriptPath"]
    if isinstance(payload.get("artifactDirectoryPath"), str):
        canonical["artifact_directory_path"] = payload["artifactDirectoryPath"]
    if isinstance(payload.get("modelName"), str):
        canonical["model_name"] = payload["modelName"]
    if isinstance(payload.get("lastUserInput"), str):
        canonical["prompt"] = payload["lastUserInput"]
        canonical["last_user_input"] = payload["lastUserInput"]
    if isinstance(payload.get("hookEventName"), str):
        canonical["hook_event_name"] = payload["hookEventName"]
    if isinstance(payload.get("workspacePaths"), list):
        canonical["workspace_paths"] = list(payload["workspacePaths"])
    if isinstance(payload.get("continuationActive"), bool):
        canonical["stop_hook_active"] = payload["continuationActive"]
        canonical["continuation_active"] = payload["continuationActive"]
    if isinstance(payload.get("terminationReason"), str):
        canonical["termination_reason"] = payload["terminationReason"]

    tool_call = payload.get("toolCall")
    if isinstance(tool_call, dict):
        if isinstance(tool_call.get("id"), str):
            canonical["tool_use_id"] = tool_call["id"]
        raw_tool_name = tool_call.get("name")
        normalized_tool_name: str | None = None
        if isinstance(raw_tool_name, str):
            normalized_tool_name = _TOOL_NAME_MAP.get(raw_tool_name, raw_tool_name)
            canonical["tool_name"] = normalized_tool_name
        canonical["tool_input"] = _normalize_tool_input(
            tool_call.get("args"), tool_name=normalized_tool_name
        )

    return canonical


def _parse_json_output(stdout: str) -> dict[str, Any] | None:
    text = stdout.strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None
    return parsed if isinstance(parsed, dict) else None


def _extract_reason(
    parsed: dict[str, Any] | None, stdout: str, stderr: str, default: str
) -> str:
    if isinstance(parsed, dict):
        hso = parsed.get("hookSpecificOutput")
        if isinstance(hso, dict):
            for key in ("permissionDecisionReason", "reason", "additionalContext"):
                val = hso.get(key)
                if isinstance(val, str) and val.strip():
                    return val.strip()
        for key in ("reason", "permissionDecisionReason", "stopReason", "systemMessage", "errorMessage"):
            val = parsed.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    if stderr.strip():
        return stderr.strip()
    if stdout.strip():
        return stdout.strip()
    return default


def _is_explicit_deny(parsed: dict[str, Any] | None) -> bool:
    if not isinstance(parsed, dict):
        return False
    decision = str(parsed.get("decision") or "").lower()
    if decision in {"deny", "block"}:
        return True
    if parsed.get("continue") is False:
        return True
    perm = str(parsed.get("permissionDecision") or "").lower()
    if perm in {"deny", "block"}:
        return True
    hso = parsed.get("hookSpecificOutput")
    if isinstance(hso, dict):
        hso_perm = str(hso.get("permissionDecision") or "").lower()
        if hso_perm in {"deny", "block"}:
            return True
    return False


def _extract_injected_text(parsed: dict[str, Any] | None, stdout: str) -> str | None:
    if isinstance(parsed, dict):
        chunks: list[str] = []
        hso = parsed.get("hookSpecificOutput")
        if isinstance(hso, dict):
            add_ctx = hso.get("additionalContext")
            if isinstance(add_ctx, str) and add_ctx.strip():
                chunks.append(add_ctx.strip())
        for key in ("additionalContext", "systemMessage"):
            val = parsed.get(key)
            if isinstance(val, str) and val.strip() and val.strip() not in chunks:
                chunks.append(val.strip())
        return "\n\n".join(chunks) if chunks else None
    text = stdout.strip()
    return text if text else None


def translate_hook_result(
    event_name: str,
    returncode: int,
    stdout: str,
    stderr: str,
    *,
    continuation_active: bool = False,
    strict_output: bool = False,
) -> dict[str, Any]:
    """Translate WorkBay hook exit/stdout/stderr into ``agy`` hook output JSON."""
    if strict_output:
        return _translate_bound_result(returncode, stdout, stderr)
    parsed = _parse_json_output(stdout)

    if event_name == "PostToolUse":
        return {}

    if event_name == "Stop":
        if continuation_active:
            return {}
        if returncode == 2 or _is_explicit_deny(parsed):
            reason = _extract_reason(
                parsed, stdout, stderr, "WorkBay Stop hook requested continuation"
            )
            return {"decision": "continue", "reason": reason}
        return {}

    if event_name in {"SessionStart", "PreInvocation"}:
        if returncode == 2 or _is_explicit_deny(parsed):
            reason = _extract_reason(
                parsed, stdout, stderr, f"WorkBay {event_name} hook blocked execution"
            )
            return {
                "errorMessage": reason,
                "terminationBehavior": "terminate",
            }
        if returncode != 0:
            return {}
        injected = _extract_injected_text(parsed, stdout)
        if injected:
            return {"injectSteps": [{"systemMessage": {"systemMessage": injected}}]}
        return {}

    # Default / PreToolUse: fail closed on guard block or error (SECD-05).
    if returncode != 0 or _is_explicit_deny(parsed):
        reason = _extract_reason(
            parsed,
            stdout,
            stderr,
            f"WorkBay PreToolUse guard denied tool call (exit {returncode})",
        )
        return {"decision": "deny", "reason": reason}

    return {"decision": "allow"}


def _translate_bound_result(returncode: int, stdout: str, stderr: str) -> dict[str, Any]:
    if returncode == 0:
        try:
            parsed = _strict_json_object(stdout)
        except (ValueError, RecursionError):
            return {"decision": "deny", "reason": "bound guard stdout is not strict JSON"}
    else:
        try:
            parsed = _parse_json_output(stdout)
        except (ValueError, RecursionError):
            parsed = None

    if _is_explicit_deny(parsed) or returncode != 0:
        reason = _extract_reason(parsed, stdout, stderr, f"bound guard denied tool call (exit {returncode})")
        reason = reason[:_MAX_REASON_CHARS].encode("utf-8", errors="replace").decode("utf-8")
        return {"decision": "deny", "reason": reason}

    specific = parsed.get("hookSpecificOutput")
    if parsed.get("decision") == "allow" or (
        isinstance(specific, dict) and specific.get("permissionDecision") == "allow"
    ):
        return {"decision": "allow"}
    return {"decision": "deny", "reason": "bound guard stdout has no explicit verdict"}


def _is_bound(argv: list[str]) -> bool:
    return bool(argv and argv[0].partition("=")[0] in _BINDING_FLAGS)


def _parse_binding(argv: list[str]) -> tuple[set[str], list[str]]:
    """Parse ``--event``/``--tools`` in separate or ``=value`` form, failing closed."""
    flags: dict[str, str] = {}
    index = 0
    while index < len(argv):
        name, separator, value = argv[index].partition("=")
        if name not in _BINDING_FLAGS:
            break
        if separator:
            index += 1
        elif index + 1 < len(argv):
            value = argv[index + 1]
            index += 2
        else:
            raise _BoundDenial("invalid bound hook flags")
        if name in flags or not value or value.startswith("-"):
            raise _BoundDenial("invalid bound hook flags")
        flags[name] = value
    hook_args = argv[index:]
    if flags.keys() != _BINDING_FLAGS or flags["--event"] != "PreToolUse":
        raise _BoundDenial("bound hook requires --event PreToolUse and --tools")
    tools = [item.strip() for item in flags["--tools"].split(",")]
    if not all(tool.isidentifier() for tool in tools) or len(set(tools)) != len(tools):
        raise _BoundDenial("invalid bound tool matcher")
    if not hook_args or not is_canonical_hook_name(hook_args[0]):
        raise _BoundDenial("bound hook requires a script name")
    return set(tools), hook_args


def _read_bound_input(stdin_text: str | bytes | None) -> dict[str, Any]:
    try:
        if stdin_text is None:
            raw = sys.stdin.buffer.read(_MAX_STDIN_BYTES + 1)
        elif isinstance(stdin_text, str):
            if len(stdin_text) > _MAX_STDIN_BYTES:
                raise _BoundDenial("bound hook stdin exceeds 1 MiB")
            raw = stdin_text.encode("utf-8")
        else:
            raw = stdin_text
        if len(raw) > _MAX_STDIN_BYTES:
            raise _BoundDenial("bound hook stdin exceeds 1 MiB")
        return _strict_json_object(raw.decode("utf-8"))
    except _BoundDenial:
        raise
    except (ValueError, RecursionError) as exc:
        raise _BoundDenial("bound hook stdin is not a strict UTF-8 JSON object") from exc


def _existing_absolute_directory(value: Any) -> Path:
    if not isinstance(value, str) or not Path(value).is_absolute():
        raise _BoundDenial("bound workspace paths must be absolute directories")
    try:
        resolved = Path(value).resolve(strict=True)
        if resolved.is_dir():
            return resolved
    except (OSError, ValueError, RuntimeError) as exc:
        raise _BoundDenial("bound workspace path cannot be resolved") from exc
    raise _BoundDenial("bound workspace path is not a directory")


def _bound_workspace(payload: dict[str, Any]) -> tuple[Path, list[Path]]:
    entries = payload.get("workspacePaths")
    if not isinstance(entries, list) or not entries:
        raise _BoundDenial("bound hook requires workspacePaths")
    roots = [_existing_absolute_directory(entry) for entry in entries]
    if "cwd" not in payload:
        if len(roots) == 1:
            return roots[0], roots
        raise _BoundDenial("bound hook requires cwd for multiple workspaces")
    cwd = _existing_absolute_directory(payload["cwd"])
    enclosing = [root for root in roots if cwd.is_relative_to(root)]
    if not enclosing:
        raise _BoundDenial("bound hook cwd is outside workspacePaths")
    return max(enclosing, key=lambda root: len(root.parts)), roots


def _bound_payload(
    payload: dict[str, Any], allowed_tools: set[str],
) -> tuple[Path, dict[str, Any]]:
    if payload.get("hookEventName", "PreToolUse") != "PreToolUse":
        raise _BoundDenial("bound hook event mismatch")
    call = payload.get("toolCall")
    name = call.get("name") if isinstance(call, dict) else None
    if not isinstance(name, str) or _TOOL_NAME_MAP.get(name, name) not in allowed_tools:
        raise _BoundDenial("bound hook tool mismatch")

    workspace, roots = _bound_workspace(payload)
    canonical = normalize_stdin_payload(payload, workspace)
    canonical["workspace_paths"] = [str(root) for root in roots]
    canonical["hook_event_name"] = "PreToolUse"
    for key in ("session_id", "tool_use_id"):
        value = canonical.pop(key, "")
        if value.strip():
            canonical[key] = value.strip()

    mapping = _NATIVE_AGENT_ARGS.get(name)
    if mapping is not None:
        args = call.get("args")
        if isinstance(args, dict):
            mapped = {key: value for key, value in args.items()
                      if key not in {"prompt", "description", "subagent_type"}}
            mapped.update({dest: args[src] for src, dest in mapping.items() if src in args})
            args = mapped
        canonical["tool_input"] = args
    return workspace, canonical


def _child_environment(canonical: dict[str, Any]) -> dict[str, str]:
    env = os.environ.copy()
    env["WORKBAY_HARNESS"] = "agy-cli"
    env.setdefault("WORKBAY_HANDOFF_HARNESS", "agy-cli")
    if isinstance(canonical.get("transcript_path"), str):
        env.setdefault("AGY_SESSION_TRANSCRIPT_PATH", canonical["transcript_path"])
    return env


def _hook_command(workspace: Path, script: Path, extra_args: list[str]) -> list[str]:
    interpreter = "bash" if script.suffix == ".sh" else resolve_workspace_python(workspace)
    return [interpreter, str(script), *extra_args]


def _time_left(deadline: float, command: list[str]) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise subprocess.TimeoutExpired(command, _DEFAULT_TIMEOUT_SECONDS)
    return remaining


def _exchange_pipes(
    proc: subprocess.Popen[bytes], data: bytes, deadline: float,
) -> tuple[bytearray, bytearray]:
    pending = memoryview(data)
    output = {"stdout": bytearray(), "stderr": bytearray()}
    with selectors.DefaultSelector() as selector:
        for name, events in (("stdin", selectors.EVENT_WRITE),
                             ("stdout", selectors.EVENT_READ),
                             ("stderr", selectors.EVENT_READ)):
            stream = getattr(proc, name)
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, events, name)

        while selector.get_map():
            for key, _ in selector.select(_time_left(deadline, proc.args)):
                name = key.data
                try:
                    if name == "stdin":
                        if pending:
                            written = os.write(key.fd, pending[:_PIPE_CHUNK_BYTES])
                            pending = pending[written:]
                        active = bool(pending)
                    else:
                        buffer = output[name]
                        chunk = os.read(key.fd, min(_PIPE_CHUNK_BYTES, _MAX_OUTPUT_BYTES + 1 - len(buffer)))
                        buffer.extend(chunk)
                        if len(buffer) > _MAX_OUTPUT_BYTES:
                            raise _BoundDenial(f"bound guard {name} exceeds 64 KiB")
                        active = bool(chunk)
                except BlockingIOError:
                    continue
                except BrokenPipeError:
                    active = False  # Child exited or closed its stdin. Evaluate its verdict.
                if not active:
                    selector.unregister(key.fileobj)
                    key.fileobj.close()
    return output["stdout"], output["stderr"]


def _run_bound_child(
    command: list[str], workspace: Path, env: dict[str, str], data: bytes,
) -> tuple[int, str, str]:
    deadline = time.monotonic() + _DEFAULT_TIMEOUT_SECONDS
    proc = subprocess.Popen(
        command, cwd=workspace, env=env, start_new_session=True, bufsize=0,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    completed = False
    try:
        stdout, stderr = _exchange_pipes(proc, data, deadline)
        code = proc.wait(timeout=_time_left(deadline, command))
        completed = True
    except subprocess.TimeoutExpired as exc:
        raise _BoundDenial("bound guard timed out") from exc
    finally:
        try:
            if not completed:
                # The group can still own a pipe after its leader has exited.
                with suppress(ProcessLookupError):
                    os.killpg(proc.pid, signal.SIGKILL)
        finally:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                stream.close()
            if not completed:
                with suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=_CLEANUP_TIMEOUT_SECONDS)
    try:
        return code, stdout.decode("utf-8"), stderr.decode("utf-8", errors="replace")
    except UnicodeDecodeError as exc:
        raise _BoundDenial("bound guard stdout is not UTF-8") from exc


def _run_bound_adapter(argv: list[str], stdin_text: str | bytes | None) -> dict[str, Any]:
    try:
        allowed_tools, hook_args = _parse_binding(argv)
        workspace, payload = _bound_payload(_read_bound_input(stdin_text), allowed_tools)
        script = resolve_hook_script(workspace, hook_args[0])
        command = _hook_command(workspace, script, hook_args[1:])
        env = _child_environment(payload)
        env.update(
            CLAUDE_PROJECT_DIR=str(workspace),
            WORKBAY_AGY_PLUGIN_ROOT=str(Path(__file__).resolve().parent.parent),
            PYTHONIOENCODING="utf-8:strict",
            PYTHONUTF8="1",
        )
        data = json.dumps(payload, allow_nan=False, ensure_ascii=False).encode("utf-8")
        code, stdout, stderr = _run_bound_child(command, workspace, env, data)
        return translate_hook_result("PreToolUse", code, stdout, stderr, strict_output=True)
    except _BoundDenial as exc:
        return {"decision": "deny", "reason": str(exc)}
    except Exception as exc:  # Fail closed at the host boundary with type-only diagnostics.
        return {"decision": "deny", "reason": f"bound hook adapter error:{type(exc).__name__}"}


def run_adapter(argv: list[str], stdin_text: str | bytes) -> dict[str, Any]:
    """Execute the target WorkBay hook and return the ``agy`` JSON response."""
    if _is_bound(argv):
        return _run_bound_adapter(argv, stdin_text)
    if not argv:
        return {
            "decision": "deny",
            "reason": "agy hook adapter requires a hook script name argument",
        }

    hook_name = argv[0]
    try:
        raw_payload = json.loads(stdin_text) if stdin_text.strip() else {}
    except json.JSONDecodeError as exc:
        return {
            "decision": "deny",
            "reason": f"agy hook adapter received invalid stdin JSON: {exc}",
        }
    if not isinstance(raw_payload, dict):
        raw_payload = {}

    event_name = str(raw_payload.get("hookEventName") or "PreToolUse")
    continuation_active = bool(raw_payload.get("continuationActive") is True)

    if event_name == "Stop" and continuation_active:
        return {}

    workspace_root = resolve_workspace_root(raw_payload)
    try:
        script_path = resolve_hook_script(workspace_root, hook_name)
    except (FileNotFoundError, ValueError) as exc:
        if event_name == "PreToolUse":
            return {"decision": "deny", "reason": str(exc)}
        return {}

    canonical_payload = normalize_stdin_payload(raw_payload, workspace_root)
    env = _child_environment(canonical_payload)
    cmd = _hook_command(workspace_root, script_path, argv[1:])

    if workspace_root.is_dir():
        os.chdir(workspace_root)

    try:
        proc = subprocess.run(
            cmd,
            input=json.dumps(canonical_payload),
            text=True,
            capture_output=True,
            cwd=str(workspace_root),
            env=env,
            timeout=_DEFAULT_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        if event_name == "PreToolUse":
            return {
                "decision": "deny",
                "reason": f"agy hook adapter failed executing {hook_name}: {exc}",
            }
        return {}

    return translate_hook_result(
        event_name,
        proc.returncode,
        proc.stdout,
        proc.stderr,
        continuation_active=continuation_active,
    )


def main() -> int:
    argv = sys.argv[1:]
    if _is_bound(argv):
        response = _run_bound_adapter(argv, None)
        sys.stdout.buffer.write((json.dumps(response, ensure_ascii=False) + "\n").encode("utf-8"))
    else:
        response = run_adapter(argv, sys.stdin.read())
        sys.stdout.write(json.dumps(response, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
