#!/usr/bin/env python3
"""SessionStart hook: warn when installed hook surfaces are incoherent.

internal. For already-installed Claude workspaces the fail-open
``_run_guard.py`` wrapper only engages once configs are re-rendered with the
wrapper prefix; this self-check surfaces dangling hook references at session
start instead of letting them fail-close mid-session.

Stdlib-only, offline, and always exits 0: findings are reported through the
Claude SessionStart ``additionalContext`` channel, never as a block. This is
a lightweight projection of the resolve-every-script gate in
``workbay_bootstrap.coherence`` (which consumers may not have installed);
the full assessment still runs via ``make check-harness-coherence`` /
``make doctor``.
"""

from __future__ import annotations

import glob
import importlib.util
import json
import os
import re
import shlex
import subprocess
import sys

_PLUGIN_HOOK_CONFIG_GLOB = ".workbay/generated/plugins/**/hooks*.json"
_HOOK_CONFIG_CANDIDATE_GLOBS = (
    ".github/hooks/*.json",
    ".codex/hooks.json",
    _PLUGIN_HOOK_CONFIG_GLOB,
)
_INTERPRETERS = frozenset({"python", "python3", "bash", "sh", "uv", "uvx"})
_ENV_ANCHOR_RE = re.compile(r"^\$\{?[A-Za-z_][A-Za-z0-9_]*\}?/")
_PLUGIN_RUNNER_PATHS = {"./hooks/run.py", "hooks/run.py"}
_BINDING_FLAGS = frozenset({"--event", "--tools"})
_MISSING_HANDLER = "<missing handler>"
_ASSIGNMENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=.*", re.DOTALL)
_PYTHON_RE = re.compile(r"python(?:3(?:\.[0-9]+)?)?")
_PYTHON_FLAGS_RE = re.compile(r"-[bBdEiIOPqRsSuvx]+")
# Must match _agy_hook_adapter.is_canonical_hook_name: never strip or rewrite.
_CANONICAL_HOOK_NAME_RE = re.compile(r"[A-Za-z0-9_.][A-Za-z0-9_.-]*")


def _workspace_root() -> str:
    # Match resolve_handoff_src.workspace_env_anchor's lookup order.
    for name in ("CLAUDE_PROJECT_DIR", "GROK_WORKSPACE_ROOT"):
        value = os.environ.get(name, "")
        if value.strip():
            return value
    return os.getcwd()


def _iter_command_strings(node: object) -> list[str]:
    commands: list[str] = []
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "command" and isinstance(value, str):
                commands.append(value)
            else:
                commands.extend(_iter_command_strings(value))
    elif isinstance(node, list):
        for item in node:
            commands.extend(_iter_command_strings(item))
    return commands


def _is_canonical_hook_name(handler: str) -> bool:
    return _CANONICAL_HOOK_NAME_RE.fullmatch(handler) is not None and handler not in {".", ".."}


def _skip_launchers(words: list[str]) -> int:
    """Skip shell assignments and exec/command/env wrappers before a program.

    Returns -1 when a wrapper does not run its operand (``command -v``).
    """
    index = 0
    while index < len(words):
        word = words[index]
        if _ASSIGNMENT_RE.fullmatch(word):
            index += 1
        elif word == "exec":
            index += 1
            if words[index : index + 1] == ["--"]:
                index += 1
        elif word == "command":
            index += 1
            while index < len(words) and words[index] in {"-p", "-v", "-V", "--"}:
                if words[index] in {"-v", "-V"}:
                    return -1
                index += 1
                if words[index - 1] == "--":
                    break
        elif word in {"env", "/usr/bin/env", "/bin/env"}:
            index += 1
            while index < len(words):
                option = words[index]
                if option == "--":
                    index += 1
                    break
                if option in {"-", "-i", "-0", "-S", "--ignore-environment", "--null"}:
                    index += 1
                elif option in {"-u", "-C", "--unset", "--chdir"}:
                    index += 2
                elif option.startswith(("--unset=", "--chdir=")) or _ASSIGNMENT_RE.fullmatch(option):
                    index += 1
                else:
                    break
        else:
            return index
    return index


def _invoked_runner_index(words: list[str]) -> int:
    """Index of ``hooks/run.py`` when the command itself runs it, else -1.

    Only the invoked runner names a handler: a later ``./hooks/run.py`` word is
    an argument to that handler, not a second runner invocation.
    """
    index = _skip_launchers(words)
    if index < 0 or index >= len(words):
        return -1
    interpreter = words[index]
    if "/" in interpreter and not interpreter.startswith("/"):
        return -1
    if _PYTHON_RE.fullmatch(interpreter.rsplit("/", 1)[-1]) is None:
        return -1
    index += 1
    while index < len(words):
        option = words[index]
        if option == "--":
            index += 1
            break
        if not option.startswith("-"):
            break
        if option in {"-W", "-X", "--check-hash-based-pycs"}:
            index += 2
        elif option.startswith(("-W", "-X")) or _PYTHON_FLAGS_RE.fullmatch(option):
            index += 1
        else:
            # -c, -m and unknown options do not run a script operand.
            return -1
    if index < len(words) and words[index] in _PLUGIN_RUNNER_PATHS:
        return index
    return -1


def _runner_handler_index(words: list[str], runner_index: int) -> int:
    index = runner_index + 1
    while index < len(words):
        option, equals, _ = words[index].partition("=")
        if option not in _BINDING_FLAGS:
            break
        index += 1 if equals else 2
    return index


def _command_path_tokens(command: str, *, plugin: bool) -> list[tuple[str, bool, bool]]:
    """Return paths with flags for plugin-relative paths and runner handlers."""
    try:
        words = shlex.split(command)
    except ValueError:
        return []
    if len(words) >= 3 and words[0] in {"sh", "bash"} and words[1] == "-c":
        # Substitutions and cd only establish execution context; resolve paths
        # in the remaining commands, including wrapper and handler arguments.
        script = re.sub(r"\$\([^)]*\)", "", words[2])
        tokens: list[tuple[str, bool, bool]] = []
        for segment in re.split(r"&&|;|\|", script):
            try:
                inner = shlex.split(segment)
            except ValueError:
                continue
            if not inner or inner[0] == "cd":
                continue
            if inner[0] == "exec":
                inner = inner[1:]
            tokens.extend(_command_path_tokens(shlex.join(inner), plugin=plugin))
        return tokens
    tokens = []
    runner_index = _invoked_runner_index(words) if plugin else -1
    handler_index = -1
    if runner_index >= 0:
        handler_index = _runner_handler_index(words, runner_index)
        if handler_index >= len(words) or not words[handler_index]:
            tokens.append((_MISSING_HANDLER, False, True))
    for index, raw_word in enumerate(words):
        if runner_index < index < handler_index:
            # Binding flags and their values are data, not paths.
            continue
        if index == handler_index:
            if raw_word:
                tokens.append((raw_word, False, True))
            continue
        word = _ENV_ANCHOR_RE.sub("", raw_word)
        if word in _INTERPRETERS or word.startswith("-"):
            continue
        if "/" in word or word.endswith((".py", ".sh")):
            plugin_relative = plugin and (raw_word.startswith("./") or raw_word in _PLUGIN_RUNNER_PATHS)
            tokens.append((word, plugin_relative, False))
    return tokens


def _is_within(path: str, base: str) -> bool:
    return path == base or path.startswith(base.rstrip(os.sep) + os.sep)


def _git_common_dir(root_real: str) -> str | None:
    # Mirrors _agy_hook_adapter._git_common_dir: linked worktrees only.
    if not os.path.isfile(os.path.join(root_real, ".git")):
        return None
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update({"GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_TERMINAL_PROMPT": "0"})
    try:
        proc = subprocess.run(  # noqa: S603 - fixed argv, scrubbed GIT_* env
            ["git", "-C", root_real, "rev-parse", "--git-common-dir"],  # noqa: S607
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
    return os.path.realpath(os.path.join(root_real, value))


def _package_hooks_dir() -> str | None:
    # workbay_system.data_root()/scripts/hooks, located without importing it.
    try:
        spec = importlib.util.find_spec("workbay_system")
    except (ImportError, ValueError):
        return None
    if spec is None or not spec.origin or not spec.submodule_search_locations:
        return None
    package_dir = os.path.dirname(os.path.realpath(spec.origin))
    return os.path.realpath(os.path.join(package_dir, "payload", "scripts", "hooks"))


def _is_allowed_hooks_dir(root_real: str, hooks_real: str) -> bool:
    # Must match _agy_hook_adapter._is_allowed_hooks_dir: the workspace itself,
    # an adopted worktree's primary .workbay/remote clone, or the installed
    # workbay_system payload. Any other external target fails closed.
    if _is_within(hooks_real, root_real):
        return True
    common_dir = _git_common_dir(root_real)
    if common_dir is not None and os.path.basename(common_dir) == ".git":
        primary = os.path.dirname(common_dir)
        if os.path.isfile(os.path.join(primary, ".workbay-bootstrap.json")):
            remote_root = os.path.realpath(os.path.join(primary, ".workbay", "remote"))
            remote_hooks = os.path.realpath(os.path.join(remote_root, "scripts", "hooks"))
            if _is_within(remote_root, primary) and hooks_real == remote_hooks:
                return True
    return hooks_real == _package_hooks_dir()


def _runner_handler_exists(root: str, config_dir: str, handler: str) -> bool:
    if not _is_canonical_hook_name(handler):
        return False
    if os.path.basename(config_dir) == "agy":
        # The generated Agy adapter dispatches only installed workspace hooks,
        # never plugin-local ones, and refuses any outside the workspace or a
        # bootstrap-owned hooks root.
        root_real = os.path.realpath(root)
        hooks_real = os.path.realpath(os.path.join(root, "scripts", "hooks"))
        if not _is_allowed_hooks_dir(root_real, hooks_real):
            return False
        names = [handler] if handler.endswith((".py", ".sh")) else [handler, f"{handler}.py"]
        for name in names:
            target = os.path.realpath(os.path.join(hooks_real, name))
            if not _is_within(target, hooks_real):
                return False
            if os.path.isfile(target):
                return True
        return False
    return os.path.isfile(os.path.join(config_dir, "hooks", handler))


def _dangling_references(root: str) -> list[str]:
    dangling: list[str] = []
    for pattern in _HOOK_CONFIG_CANDIDATE_GLOBS:
        for config_path in glob.glob(os.path.join(root, pattern), recursive=True):
            try:
                payload = json.loads(open(config_path, encoding="utf-8").read())
            except (OSError, ValueError):
                continue
            rel_config = os.path.relpath(config_path, root)
            plugin = pattern == _PLUGIN_HOOK_CONFIG_GLOB
            config_dir = os.path.dirname(config_path)
            for command in _iter_command_strings(payload):
                for token, plugin_relative, runner_handler in _command_path_tokens(command, plugin=plugin):
                    if runner_handler:
                        exists = _runner_handler_exists(root, config_dir, token)
                    else:
                        exists = os.path.exists(os.path.join(config_dir if plugin_relative else root, token))
                    if not exists:
                        dangling.append(f"{rel_config}: `{command}` -> {token}")
    return dangling


def main() -> int:
    try:
        root = _workspace_root()
        dangling = _dangling_references(root)
        if not dangling:
            return 0
        lines = "\n".join(f"- {entry}" for entry in sorted(set(dangling)))
        context = (
            "Installed hook-surface coherence warning: rendered hook configs "
            "reference scripts that do not resolve from their expected locations. "
            "A missing handler is fail-open at runtime (_run_guard.py) but "
            "should be repaired: run `make check-harness-coherence` (or "
            "`make doctor`) and re-render/reinstall the hook surfaces.\n"
            f"{lines}"
        )
        print(
            json.dumps(
                {
                    "hookSpecificOutput": {
                        "hookEventName": "SessionStart",
                        "additionalContext": context,
                    }
                }
            )
        )
        return 0
    except Exception:
        # Self-check must never block a session.
        return 0


if __name__ == "__main__":
    sys.exit(main())
