"""Runtime-derived import reach for code invoked by repository hooks.

The hook set is read from the checked-out harness configurations and the Git
hook directory. Local hook imports are followed with ``ast``; remaining
imports are resolved using bounded probes for the hooks' launch contexts.
Results are cached only while their source, configuration and runtime inputs
remain unchanged.
"""

from __future__ import annotations

import ast
import getopt
import hashlib
import importlib.machinery
import importlib.util
import json
import keyword
import os
import re
import shlex
import subprocess
import sys
import tomllib
import zipimport
from collections import deque
from dataclasses import dataclass, replace
from functools import cache, lru_cache
from itertools import chain
from pathlib import Path
from types import ModuleType
from typing import Callable, Literal, NoReturn

REACH_PROBE_TIMEOUT_SECONDS = 8
REACH_PROBE_RETRY_SECONDS = 60
_PAYLOAD_HOOK_ROOT = "packages/workbay-system/workbay_system/payload/scripts/hooks"
_REMOTE_CLI_GUARD = "scripts/hooks/guard-bash-remote-agent-cli.py"
_REMOTE_CLI_GUARD_SHA256 = "65cecb198470ddd38a25598b287dc5771b2bb6b868c85fd92247b8fb0a5e7378"
_REMOTE_CLI_GUARD_SIBLINGS = ("_shell_tool_payload.py", "_agy_hook_adapter.py")
_PYTHON_LAUNCHER = "scripts/hooks/_launch_python.sh"
_LAUNCHER_PROBE = '"$_interp" -I "$@" </dev/null >"$_probe_stdout" 2>/dev/null &'
_LAUNCHER_INLINE_PROBE_CALL = """_probe_viable "$_c" -c 'raise SystemExit(0)'"""
_LAUNCHER_CACHED_PROBE_CALL = '_probe_viable /usr/bin/python3 -S "$1" --cached-policy-python'
_LAUNCHER_PROBE_CALLS = {_LAUNCHER_INLINE_PROBE_CALL, _LAUNCHER_CACHED_PROBE_CALL}
_LAUNCHER_EXEC = 'exec "$_chosen" -I "$@"'
# The supervised probe and cached guard share shell state. Match their complete
# launcher form so the writers, shifts, readiness environment, and fd handling
# are covered by the same check as both isolated Python invocations.
# Each delimiter starts the next section. The digest covers the exact bytes
# leading up to that delimiter, including the preceding newline.
_LAUNCHER_SUPERVISED_SECTIONS = (
    (b"_claim_startup_timeout() {\n", "cb8f74ea7c48fe33208cadacdfe78d6459da4c6bddc248d62d078eddc40dceaf"),
    (b"_remove_startup_work() {\n", "2adabe978922125dca55ecaeb21cf5754cf18c64eb479f6f80edf4bbe46c7e05"),
    (b"_bounded_start() {\n", "853d001d8c71122fc5a934cfa456342c7a070d440f3ce7001a171cb6714206be"),
    (b"_probe_viable() {\n", "15a103d1eee41eec0b8f42a7e4f7b483a204beda5d3e2e3bf25a7ade56fa5997"),
    (b"_launch_stat() {\n", "74b491f0cf76b14bf3849694f30fe11c0b3fd73667275981cdddf5967b650735"),
    (b"_read_cached_launch() {\n", "0889151bddb442061fc55a6ce7c06ec293443971c004febde1bf9552abd4e39f"),
    (b"_consider() {\n", "a4866885435ae5d9d6e3bb2f0efb07e8b9b5979b9438e8a5c22455f88a5aa19d"),
    (b"_consider_workbay_shebang() {\n", "7a145680698e81100555db604f059c2073e285409fed08cc28e5f6b70339c368"),
    (
        b"# Isolated interpreter options precede the original argv (guard path first).\n",
        "bcc591a27fbe09160c8975e38283a6b3118fe884ad54aae96629933dc463e57a",
    ),
)
# The forwarding rule depends on these writers and on the scope of each
# positional-argument change in the launcher. Other writes invalidate it.
_LAUNCHER_WRITERS = {
    "_chosen": {("", "_chosen="), ("_consider", "_chosen=$_c"), ("", "_chosen=$_probe_output")},
    "_interp": {("_probe_viable", "_interp=$1")},
    "_c": {("_consider", "_c=$1")},
    "_root": {("", "_root=${CLAUDE_PROJECT_DIR:-}"), ("", "_root=${GROK_WORKSPACE_ROOT:-}"), ("", "_root=$(pwd)")},
    "_path_py": {("", "_path_py=$(command -v python3 2>/dev/null)"), ("", "_path_py=")},
    "_probe_output": {("_probe_viable", "_probe_output=")},
    "_probe_stdout": {("_probe_viable", "_probe_stdout=/dev/null"), ("_probe_viable", "_probe_stdout=$_work/output")},
    "_shebang": {("_consider_workbay_shebang", r"_shebang=${_shebang#\#!}")},
    "_python": set(),
    "_tool_python": set(),
}
_LAUNCHER_ARG_CHANGES = {
    ("_descendant_list",): {"set -- $_line"},
    ("_signal_list",): {"shift"},
    ("_probe_viable",): {"shift", "set -- $_tree_wd $_tree_pr"},
    ("_probe_viable", "<subshell>"): {"set -- $_tree"},
}
_LAUNCHER_READS = {
    ("_descendant_list", "IFS= read -r _line"),
    ("<subshell>", 'IFS= read -r _old < "$_work/pid"'),
    ("_probe_viable", 'IFS= read -r _probe_output < "$_work/output"'),
    ("_consider_workbay_shebang", 'IFS= read -r _shebang < "$1"'),
    ("_consider_workbay_shebang", "read -r _python _options <<EOF"),
}
_LAUNCHER_CANDIDATE_CALLS = {
    "_consider": {
        ("_consider_workbay_shebang", '_consider "$_python"'),
        ("_consider_uv_tools", '_consider "$1/workbay/bin/python"'),
        ("_consider_uv_tools", '_consider "$_tool_python"'),
        ("", '_consider "${_root}/.venv/bin/python"'),
        ("", '_consider "$WORKBAY_TOOL_PYTHON"'),
        ("", '_consider "$(command -v "$WORKBAY_TOOL_PYTHON" 2>/dev/null)"'),
        ("", "_consider /usr/bin/python3"),
        ("", "_consider /opt/homebrew/bin/python3"),
        ("", '_consider "$_path_py"'),
    },
    "_consider_workbay_shebang": {
        ("", '_consider_workbay_shebang "$(command -v workbay 2>/dev/null)"'),
        ("", '_consider_workbay_shebang "$UV_TOOL_BIN_DIR/workbay"'),
        ("", '_consider_workbay_shebang "$XDG_BIN_HOME/workbay"'),
        ("", '_consider_workbay_shebang "$HOME/.local/bin/workbay"'),
    },
    "_consider_uv_tools": {
        ("", '_consider_uv_tools "${UV_TOOL_DIR:-}"'),
        ("", '_consider_uv_tools "$XDG_DATA_HOME/uv/tools"'),
        ("", '_consider_uv_tools "$HOME/.local/share/uv/tools"'),
    },
}
_OVERLAY_CLI = "packages/workbay-system/workbay_system/overlay_tooling/cli.py"
_WORKBAY_CONSOLE = ".venv/bin/workbay"
_CANON_ENTRY_POINT = "@workbay.commands:canon"
_BOOTSTRAP_CLI_MODULE = "workbay_bootstrap.cli"
_PYTHON_PROGRAM = re.compile(r"python(?:[0-9]+(?:\.[0-9]+)?)?")
_VENV_SITE_PACKAGES = re.compile(r"\.venv/lib(?:64)?/python[0-9]+\.[0-9]+t?/site-packages")
_PYTHON_ISOLATION_FLAGS = frozenset({"-E", "-I", "-P", "-S", "-s"})
_SHELL_PYTHON_FLAGS = _PYTHON_ISOLATION_FLAGS | {"-B", "-u"}
_SYSTEM_PYTHON_DIRS = {Path(path) for path in ("/bin", "/usr/bin", "/usr/local/bin", "/opt/homebrew/bin")}
_STDLIB_OBJECT_FACTORIES = {
    ("contextvars", "ContextVar"),
    ("logging", "getLogger"),
    ("pathlib", "Path"),
    ("re", "compile"),
}
_MODULE_LOADERS = {"importlib": "import_module", "builtins": "__import__"}
_CORE_OVERRIDE_MODULE = "workbay_handoff_mcp.shared_write_context"
_MAKE_TARGET_ENTRYPOINTS: dict[str, frozenset[str]] = {
    # Make routes through the installed `workbay-overlay-tooling` console
    # entrypoint in source checkouts and through the payload script in a
    # consumer checkout. Include the CLI's finite generator dispatch target.
    "plugins-build": frozenset(
        {
            _OVERLAY_CLI,
            "packages/workbay-system/workbay_system/overlay_tooling/_generator.py",
            "packages/workbay-system/workbay_system/payload/scripts/generate_agent_workflows.py",
        }
    ),
    "generate-agent-workflows": frozenset(
        {
            _OVERLAY_CLI,
            "packages/workbay-system/workbay_system/overlay_tooling/_generator.py",
            "packages/workbay-system/workbay_system/payload/scripts/generate_agent_workflows.py",
        }
    ),
}
_PROBE_PROGRAM = r"""
import sys
if sys.argv[1] and not getattr(sys.flags, "safe_path", sys.flags.isolated):
    sys.path[0] = sys.argv[1]
import _imp, importlib.machinery, importlib.util, json
search_paths = list(sys.path)
non_path_modules = list(sys.builtin_module_names)
non_path_modules.extend(name for name in getattr(_imp, "_frozen_module_names", lambda: ())() if _imp.is_frozen(name))
mapped = {}
search_bounded = True
for finder in sys.meta_path:
    owner = getattr(finder, "__module__", "")
    if owner.startswith("__editable__"):
        provider = sys.modules.get(owner)
        mapping = getattr(provider, "MAPPING", None)
        namespaces = getattr(provider, "NAMESPACES", {})
        if isinstance(mapping, dict) and isinstance(namespaces, dict):
            for name, path in mapping.items():
                if isinstance(name, str) and isinstance(path, str):
                    mapped.setdefault(name, []).append(path)
                else:
                    search_bounded = False
            for name, locations in namespaces.items():
                if isinstance(name, str) and isinstance(locations, list) and all(isinstance(p, str) for p in locations):
                    mapped.setdefault(name, []).extend(locations)
                else:
                    search_bounded = False
        else:
            search_bounded = False
    elif owner not in {"_frozen_importlib", "_frozen_importlib_external", "_virtualenv", "_distutils_hack"}:
        search_bounded = False
for hook in sys.path_hooks:
    owner = getattr(hook, "__module__", "")
    if owner not in {"zipimport", "_frozen_importlib_external"} and not owner.startswith("__editable__"):
        search_bounded = False
result = {}
for name in json.loads(sys.argv[-1]):
    module = name
    member = None
    bootstrap_fallback = False
    if name == "@workbay.commands:canon":
        from importlib.metadata import entry_points
        entries = tuple(entry_points().select(group="workbay.commands", name="canon"))
        if entries:
            module, member = entries[-1].module, entries[-1].attr
        else:
            module, member = "workbay_bootstrap.cli", "main"
            bootstrap_fallback = True
    before = set(sys.modules)
    try:
        spec = importlib.util.find_spec(module)
    except Exception:
        spec = None
    loaded = {}
    for module_name in sys.modules.keys() - before:
        module_spec = getattr(sys.modules.get(module_name), "__spec__", None)
        if module_spec is not None and module_spec.has_location and isinstance(module_spec.origin, str):
            loaded[module_name] = module_spec.origin
    result[name] = {
        "origin": None if spec is None else spec.origin,
        "submodule_search_locations": (
            None if spec is None or spec.submodule_search_locations is None
            else list(spec.submodule_search_locations)
        ),
        "has_location": spec is not None and spec.has_location,
        "loaded": loaded,
    }
    if module != name:
        result[name]["entry_point"] = [module, member]
    if bootstrap_fallback:
        # The shell tracer admits only canon lint calls. WorkBay forwards a
        # missing plugin's argv unchanged to bootstrap.
        from os.path import join
        stdlib_dir = getattr(sys, "_stdlib_dir", None)
        try:
            argparse_spec = importlib.util.find_spec("argparse")
        except (ImportError, ValueError):
            argparse_spec = None
        if stdlib_dir and argparse_spec and argparse_spec.origin == join(stdlib_dir, "argparse.py"):
            result[name]["bootstrap_subcommand"] = "canon"
if result:
    next(iter(result.values())).update(
        search_paths=search_paths, mapped_packages=mapped, search_bounded=search_bounded,
        extension_suffixes=importlib.machinery.EXTENSION_SUFFIXES, non_path_modules=non_path_modules,
    )
print(json.dumps(result, sort_keys=True))
"""


@dataclass(frozen=True)
class ReachResult:
    """Repository-relative hook paths and the evidence chains that reach them."""

    paths: frozenset[str]
    chains: dict[str, list[str]]
    status: Literal["ok", "degraded"]
    cause: str = ""
    notes: tuple[str, ...] = ()
    # These roots still cover package data. Python files have their own
    # entries when the probe has concrete module origins for the tree.
    package_data_roots: frozenset[str] = frozenset()
    config_paths: frozenset[str] = frozenset()


_SymlinkHops = tuple[tuple[str, str], ...]
_SourceFingerprint = tuple[str, str, _SymlinkHops]
_SourceFingerprints = dict[Path, _SourceFingerprint]
_RuntimeFingerprint = tuple[str, int, int, int, int]
_RuntimeFingerprints = dict[Path, _RuntimeFingerprint]
_InlineSource = tuple[Path, str, tuple[str, ...]]
_CACHE: dict[str, tuple[str, ReachResult, _SourceFingerprints, _RuntimeFingerprints]] = {}
_MISSING_SOURCE = "<missing-source>"
_SOURCE_DIRECTORY = "<source-directory>"
_AGY_PLUGINS_POINTER = ".agents/plugins.json"
_AGY_EFFECTIVE_HOOKS = ".workbay/generated/plugins/workbay-system/effective/agy/hooks.json"
_AGY_EFFECTIVE_MCP_CONFIG = ".workbay/generated/plugins/workbay-system/effective/agy/mcp_config.json"
_AGY_HOOK_EVENTS = frozenset(
    {
        "PreToolUse",
        "PostToolUse",
        "SessionStart",
        "PreInvocation",
        "PostInvocation",
        "Stop",
    }
)


def _repository_path(root: Path, path: Path) -> Path:
    resolved = path.resolve()
    if not path.is_relative_to(root) or not resolved.is_relative_to(root):
        raise ValueError("hook_path_outside_repository")
    return resolved


def _repository_path_and_hops(root: Path, path: Path) -> tuple[Path, _SymlinkHops]:
    """Resolve a lexical path while retaining every in-repository symlink traversed."""
    if not path.is_relative_to(root):
        raise ValueError("hook_path_outside_repository")
    parts = deque(path.relative_to(root).parts)
    current = root
    hops: list[tuple[str, str]] = []
    while parts:
        part = parts.popleft()
        if part == "..":
            if current == root:
                raise ValueError("hook_path_outside_repository")
            current = current.parent
            continue
        current /= part
        if not current.is_symlink():
            continue
        if len(hops) == 40:
            raise ValueError("hook_symlink_depth")
        link = os.readlink(current)
        hops.append((current.relative_to(root).as_posix(), link))
        target = Path(link)
        if target.is_absolute():
            if not target.is_relative_to(root):
                raise ValueError("hook_path_outside_repository")
            target = target.relative_to(root)
            current = root
        else:
            current = current.parent
        parts.extendleft(reversed(target.parts))
    return current, tuple(hops)


def _read_source(root: Path, path: Path) -> tuple[_SourceFingerprint, bytes | None]:
    """Fingerprint a lexical input and the file it currently names."""
    resolved, hops = _repository_path_and_hops(root, path)
    try:
        payload = resolved.read_bytes()
    except (FileNotFoundError, NotADirectoryError):
        return (str(resolved), _MISSING_SOURCE, hops), None
    except IsADirectoryError:
        mode = "x" if os.access(path, os.X_OK) else "-"
        return (str(resolved), _SOURCE_DIRECTORY + mode, hops), None
    return (str(resolved), hashlib.sha256(payload).hexdigest(), hops), payload


def _agy_pointer_plugin_configs(root: Path, pointer: Path) -> tuple[list[Path], bool]:
    """Resolve in-workspace plugin hook/MCP configs referenced by ``.agents/plugins.json``.

    Include prospective dispatch files so that creating one is a control edit.
    Explicit external plugin paths are outside the in-worktree plugin constraint.
    """
    try:
        document = json.loads(pointer.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return [], False
    if not isinstance(document, dict):
        return [], False
    entries = document.get("entries")
    if not isinstance(entries, list):
        return [], False

    discovered: list[Path] = []
    valid = True
    for entry in entries:
        if not isinstance(entry, dict):
            valid = False
            continue
        raw_path = entry.get("path")
        if not isinstance(raw_path, str) or not raw_path.strip():
            valid = False
            continue
        base = Path(os.path.abspath(root / raw_path))
        if not base.is_relative_to(root):
            continue
        if ".." in (root / raw_path).parts:
            valid = False
            continue
        include_only = entry.get("include_only")
        plugin_dirs: list[Path] = []
        if include_only is None:
            plugin_dirs.append(base)
        elif isinstance(include_only, list):
            for item in include_only:
                if not isinstance(item, str) or not item.strip():
                    valid = False
                    continue
                candidate_dir = Path(os.path.abspath(base / item))
                if candidate_dir.is_relative_to(root):
                    if ".." in (base / item).parts:
                        valid = False
                        continue
                    plugin_dirs.append(candidate_dir)
        else:
            valid = False
            continue
        for plugin_dir in plugin_dirs:
            for filename in ("hooks.json", "mcp_config.json"):
                discovered.append(plugin_dir / filename)
    return discovered, valid


def _is_agy_plugin_config(root: Path, config: Path) -> bool:
    rel = config.relative_to(root).as_posix()
    if rel in {_AGY_EFFECTIVE_HOOKS, _AGY_EFFECTIVE_MCP_CONFIG}:
        return True
    return config.name in {"hooks.json", "mcp_config.json"} and not rel.startswith((".codex/", ".github/hooks/"))


def _validate_agy_hooks_document(document: object) -> bool:
    """Validate ``agy`` root-level named-group ``hooks.json`` structure."""
    if not isinstance(document, dict):
        return False
    for group_name, group_body in document.items():
        if not isinstance(group_name, str) or not isinstance(group_body, dict):
            return False
        for event_name, handlers in group_body.items():
            if not isinstance(event_name, str) or not isinstance(handlers, list):
                return False
            for item in handlers:
                if not isinstance(item, dict):
                    return False
                if event_name in {"PreToolUse", "PostToolUse"} and "hooks" in item:
                    nested = item["hooks"]
                    if not isinstance(nested, list) or not all(isinstance(h, dict) for h in nested):
                        return False
    return True


def _validate_agy_mcp_config(document: object) -> bool:
    """Validate ``agy`` plugin ``mcp_config.json`` structure."""
    if not isinstance(document, dict):
        return False
    servers = document.get("mcpServers")
    if servers is None:
        return True
    if not isinstance(servers, dict):
        return False
    for name, spec in servers.items():
        if not isinstance(name, str) or not isinstance(spec, dict):
            return False
        cmd = spec.get("command")
        if cmd is not None and not isinstance(cmd, str):
            return False
        args = spec.get("args")
        if args is not None and (not isinstance(args, list) or not all(isinstance(arg, str) for arg in args)):
            return False
    return True


def _config_files(root: Path) -> list[Path]:
    candidates = [
        *root.glob(".claude/settings*.json"),
        *(
            root / name
            for name in (".codex/hooks.json", _AGY_PLUGINS_POINTER, _AGY_EFFECTIVE_HOOKS, _AGY_EFFECTIVE_MCP_CONFIG)
        ),
    ]
    github_hooks = root / ".github/hooks"
    if github_hooks.is_dir():
        candidates.extend(github_hooks.glob("*.json"))
    return sorted(set(candidates))


def _commands(value: object) -> list[tuple[str, object]]:
    found: list[tuple[str, object]] = []
    if isinstance(value, dict):
        command = value.get("command")
        if isinstance(command, str):
            args = value.get("args")
            if isinstance(args, list) and all(isinstance(arg, str) for arg in args):
                command = shlex.join([command, *args])
            found.append((command, value.get("cwd")))
        for key, child in value.items():
            if key in {"command", "args"} and isinstance(command, str):
                continue
            found.extend(_commands(child))
    elif isinstance(value, list):
        for child in value:
            found.extend(_commands(child))
    return found


def _resolve_agy_run_hook_arg(hook_arg: str, root: Path) -> str | None:
    """Resolve the hook argument passed to ``./hooks/run.py`` under ``scripts/hooks/``.

    Fail closed on absolute paths, parent traversals (``..``), invalid segments,
    or symlinks escaping ``scripts/hooks/``.
    """
    value = hook_arg.rstrip(";,|&")
    if not value or value.startswith("/"):
        return None
    while value.startswith("./"):
        value = value[2:]
    if not value or value.startswith("/"):
        return None
    parts = value.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        return None
    if not all(re.fullmatch(r"[A-Za-z0-9_.-]+", part) for part in parts):
        return None

    root_resolved = root.resolve()
    hooks_root = (root_resolved / "scripts/hooks").resolve()
    if not hooks_root.is_relative_to(root_resolved):
        return None

    if parts[-1].endswith((".py", ".sh")):
        candidates = [f"scripts/hooks/{value}"]
    else:
        candidates = [
            f"scripts/hooks/{value}.py",
            f"scripts/hooks/{value}.sh",
            f"scripts/hooks/{value}",
        ]

    for candidate_rel in candidates:
        candidate_path = root_resolved / candidate_rel
        try:
            resolved = candidate_path.resolve()
        except OSError:
            continue
        if not resolved.is_relative_to(hooks_root) or not resolved.is_relative_to(root_resolved):
            return None
        if candidate_path.is_file():
            return candidate_rel

    if parts[-1].endswith((".py", ".sh")):
        try:
            resolved = (root_resolved / "scripts/hooks" / value).resolve()
        except OSError:
            return None
        if resolved.is_relative_to(hooks_root) and resolved.is_relative_to(root_resolved):
            return f"scripts/hooks/{value}"
    return None


def _split_shell_commands(
    value: str, *, case_arms: bool = False, separators: list[str] | None = None
) -> tuple[list[str], str]:
    def substitution_end(text: str, start: int) -> int:
        depth = 2 if text.startswith("$((", start) else 1
        index = start + (3 if depth == 2 else 2)
        quote = ""
        escaped = False
        while index < len(text) and depth:
            char = text[index]
            if escaped:
                escaped = False
            elif char == "\\" and quote != "'":
                escaped = True
            elif char in {"'", '"'}:
                if not quote:
                    quote = char
                elif quote == char:
                    quote = ""
            elif not quote and text.startswith("$(", index):
                depth += 1
                index += 1
            elif not quote and char == "(":
                depth += 1
            elif not quote and char == ")":
                depth -= 1
            index += 1
        return index if not depth else len(text)

    parts: list[str] = []
    start = 0
    quote = ""
    escaped = False
    index = 0
    while index < len(value):
        char = value[index]
        if escaped:
            escaped = False
            index += 1
            continue
        if char == "\\" and quote != "'":
            escaped = True
            index += 1
            continue
        if value.startswith("$(", index) and quote != "'":
            index = substitution_end(value, index)
            continue
        if char in {"'", '"'}:
            if not quote:
                quote = char
            elif quote == char:
                quote = ""
            index += 1
            continue
        if quote:
            index += 1
            continue
        if char == "#" and (not index or value[index - 1].isspace() or value[index - 1] in ";|&"):
            newline = value.find("\n", index)
            if newline == -1 or case_arms:
                value = value[:index]
                break
            parts.append(value[start:index])
            if separators is not None:
                separators.append("\n")
            index = start = newline + 1
            continue
        if case_arms:
            if value.startswith(";;", index):
                parts.append(value[start:index])
                index += 2
                start = index
                continue
            index += 1
            continue
        if value.startswith(("&&", "||"), index):
            parts.append(value[start:index])
            if separators is not None:
                separators.append(value[index : index + 2])
            index += 2
            start = index
            continue
        if char in ";|\n":
            parts.append(value[start:index])
            if separators is not None:
                separators.append(char)
            index += 1
            start = index
            continue
        if char == "&" and (not index or value[index - 1] not in "<>"):
            parts.append(value[start : index + 1])
            if separators is not None:
                separators.append(char)
            index += 1
            start = index
            continue
        index += 1
    parts.append(value[start:])
    return parts, quote


@dataclass(frozen=True)
class _ProbeContext:
    cwd: Path
    flags: tuple[str, ...] = ()
    clear_env: bool = False
    env_changes: tuple[tuple[str, str | None], ...] = ()
    script_dir: Path | None = None
    interpreter: str = ""
    console_module: str | None = None

    def safe_path(self) -> bool:
        if "-I" in self.flags or "-P" in self.flags:
            return True
        inherited = None if self.clear_env else os.environ.get("PYTHONSAFEPATH")
        return "-E" not in self.flags and bool(dict(self.env_changes).get("PYTHONSAFEPATH", inherited))


def _python_script_argv(arguments: list[str]) -> tuple[list[str], tuple[str, ...]]:
    """Return the script argv and the interpreter options that affect import search."""
    index = 0
    isolation: set[str] = set()
    while index < len(arguments):
        option = arguments[index]
        if option == "--":
            index += 1
            break
        if not option.startswith("-"):
            break
        if option in {"-W", "-X", "--check-hash-based-pycs"}:
            index += 2
        elif option.startswith(("-W", "-X")):
            index += 1
        elif re.fullmatch(r"-[bBdEiIOPqRsSuvx]+", option):
            isolation.update(flag for flag in option[1:] if flag in "IEsSP")
            index += 1
        else:
            return [], ()
    return arguments[index:], tuple(f"-{flag}" for flag in sorted(isolation))


_GIT_ROOT_COMMANDS = {
    "$(git rev-parse --show-toplevel 2>/dev/null)",
    "$(git rev-parse --show-toplevel 2>/dev/null || pwd)",
    "$(git rev-parse --show-toplevel 2>/dev/null || echo .)",
}
_CONFIG_ASSIGNMENT = re.compile(r"([A-Za-z_]\w*)=(.*)", re.DOTALL)
# Check the raw word so quoting a name or adjoining a shell operator cannot
# turn a different shell construct into an assignment after shlex removes quotes.
_CONFIG_ENV_PREFIX = re.compile(
    r"""[A-Za-z_][A-Za-z0-9_]*=(?:[^ \t\r\n'"\\(){}<>;&|]|'[^']*'|"(?:[^"\\]|\\.)*"|\\.)*(?=[ \t])"""
)
_CONFIG_UNSAFE_PREFIX_ENV = {
    "PATH",
    "PYTHONPATH",
    "PYTHONSTARTUP",
    "PYTHONHOME",
    "PYTHONUSERBASE",
    "IFS",
    "BASH_ENV",
    "ENV",
    "CDPATH",
}
_CONFIG_LOCAL_NAME = re.compile(r"[a-z_][a-z0-9_]*")
_CONFIG_SCALAR_VALUE = re.compile(r"[A-Za-z0-9_./-]*")
_SHELL_SPECIAL_LOWERCASE = {"_", "auto_resume", "histchars"}
_CONFIG_ROOT_NAMES = {"CLAUDE_PROJECT_DIR", "GROK_WORKSPACE_ROOT", "REPO_ROOT"}
_CONFIG_ROOT_REFERENCE = re.compile(r"^\$(?:\{([A-Za-z_]\w*)\}|([A-Za-z_]\w*))/")
_SHELL_CONTROL_WORDS = {
    "if",
    "then",
    "elif",
    "else",
    "fi",
    "for",
    "while",
    "until",
    "case",
    "set",
    "eval",
    "export",
    "unset",
    "read",
    "pushd",
    "popd",
    "alias",
    "function",
    "trap",
}


def _configured_python(path: Path, default: str) -> str:
    # Keep the invocation path so CPython can locate its own pyvenv.cfg.
    # A config operand must identify an installed interpreter before we run it.
    trusted = {Path(value) for value in (default, sys.executable, sys._base_executable) if value}
    if (
        path in trusted
        or path.parent in _SYSTEM_PYTHON_DIRS
        or any(
            path.parent.resolve() == known.parent.resolve() and path.resolve() == known.resolve() for known in trusted
        )
    ):
        return str(path)
    raise ValueError("hook_config_invalid")


@dataclass(frozen=True)
class _ConsoleScript:
    manifest: Path
    module: str
    member: str


def _console_launch(
    root: Path, program: str, script: _ConsoleScript, default: str
) -> tuple[_ProbeContext, dict[str, set[_MemberCall]]]:
    console = root / program
    if not console.is_file() or not os.access(console, os.X_OK):
        return _ProbeContext(root), {}
    with console.open("rb") as stream:
        payload = stream.read(4097)
    lines = payload.decode("utf-8").splitlines()
    if len(payload) > 4096 or not lines or not lines[0].startswith("#!"):
        raise ValueError("spec_probe_search_unbounded")
    shebang = lines[0][2:].strip().split(maxsplit=1)
    body = lines[1:]
    if shebang == ["/bin/sh"]:
        # uv and pip use this trampoline for long or quoted interpreter paths.
        prefix, suffix = "'''exec' ", ' "$0" "$@"'
        if len(lines) < 3 or not lines[1].startswith(prefix) or not lines[1].endswith(suffix) or lines[2] != "' '''":
            raise ValueError("spec_probe_search_unbounded")
        launcher = lines[1][len(prefix) : -len(suffix)]
        if any(char in launcher for char in "$`\\;&|<>*?[]"):
            raise ValueError("spec_probe_search_unbounded")
        shebang = shlex.split(launcher)
        body = lines[3:]
    if not shebang:
        raise ValueError("spec_probe_search_unbounded")
    imported = f"from {script.module} import {script.member.split('.')[0]}"
    call = f"    sys.exit({script.member}())"
    header = f"import sys\n{imported}\nif __name__ == '__main__':\n"
    uv_argv = (
        "    if sys.argv[0].endswith('-script.pyw'):\n"
        "        sys.argv[0] = sys.argv[0][:-11]\n"
        "    elif sys.argv[0].endswith('.exe'):\n"
        "        sys.argv[0] = sys.argv[0][:-4]\n"
    )
    pip_argv = r"    sys.argv[0] = re.sub(r'(-script\.pyw|\.exe)?$', '', sys.argv[0])" + "\n"
    # Observe only the declared import in standard generated wrappers.
    try:
        normalized = ast.unparse(ast.parse("\n".join(body)))
    except SyntaxError as exc:
        raise ValueError("spec_probe_search_unbounded") from exc
    pip_wrapper = ast.unparse(ast.parse("import re\n" + header + pip_argv + call))
    if normalized not in {imported, header + call, header + uv_argv + call, pip_wrapper}:
        raise ValueError("spec_probe_search_unbounded")
    executable, *options = shebang
    path = Path(executable)
    argv, flags = _python_script_argv([*options, str(console)])
    if not path.is_absolute() or not _PYTHON_PROGRAM.fullmatch(path.name) or argv != [str(console)]:
        raise ValueError("spec_probe_search_unbounded")
    interpreter = _configured_python(path, default)
    context = _ProbeContext(root, flags=flags, script_dir=console.resolve().parent, interpreter=interpreter)
    return context, {"re": {_MemberCall("sub")}} if normalized == pip_wrapper else {}


def _is_literal_exit(argv: list[str]) -> bool:
    if argv == ["exit"]:
        return True
    if len(argv) != 2 or argv[0] != "exit":
        return False
    status = argv[1]
    if not status.isascii() or not status.isdigit():
        return False
    status = status.lstrip("0") or "0"
    return len(status) <= 3 and int(status) <= 255


def _paths_in_command(
    command: str,
    *,
    base_dir: Path | None,
    cwd: object,
    root: Path,
    sources: _SourceFingerprints,
    runtime_inputs: _RuntimeFingerprints,
    interpreter: str,
) -> tuple[dict[str, set[_ProbeContext]], bool]:
    """Keep the script operands and launch contexts found before any parse error."""
    paths: dict[str, set[_ProbeContext]] = {}

    def literal(value: str) -> bool:
        return bool(value) and not any(char in value for char in "$`*?[]~\r\n\0")

    def checkout_path(value: str, directory: Path, anchors: set[str]) -> Path:
        if reference := _CONFIG_ROOT_REFERENCE.match(value):
            if (reference[1] or reference[2]) not in anchors:
                raise ValueError("hook_config_invalid")
            value = value[reference.end() :]
            directory = root
        if not literal(value):
            raise ValueError("hook_config_invalid")
        candidate = directory / value
        if not candidate.is_relative_to(root) or ".." in candidate.relative_to(root).parts:
            raise ValueError("hook_config_invalid")
        return candidate

    def directory_path(
        value: str, current: Path, anchors: set[str], *, shell_cd: bool = False, cdpath: str | None = None
    ) -> Path:
        if shell_cd and value in _GIT_ROOT_COMMANDS:
            if not (root / ".git").exists() and (current != root or "||" not in value):
                raise ValueError("hook_config_invalid")
            return root
        if shell_cd and cdpath and literal(value) and value != "." and not value.startswith(("/", "./", "../")):
            raise ValueError("hook_config_invalid")
        directory = checkout_path(value, current, anchors)
        sources[directory], _ = _read_source(root, directory)
        if not directory.is_dir() or not os.access(directory, os.X_OK):
            raise ValueError("hook_config_invalid")
        return directory

    def add_script(script: Path, args: list[str], context: _ProbeContext, anchors: set[str]) -> None:
        relative = script.relative_to(root).as_posix()
        paths.setdefault(relative, set()).add(context)
        if base_dir is not None and script == base_dir / "hooks/run.py":
            handler_context = replace(context, cwd=root, flags=())
            for adapter_rel in (
                "scripts/hooks/_agy_hook_adapter.py",
                f"{_PAYLOAD_HOOK_ROOT}/_agy_hook_adapter.py",
            ):
                if (root / adapter_rel).is_file():
                    paths.setdefault(adapter_rel, set()).add(handler_context)
            handler_index = 0
            while handler_index < len(args):
                option, equals, _ = args[handler_index].partition("=")
                if option not in {"--event", "--tools"}:
                    break
                handler_index += 1 if equals else 2
            if (
                handler_index < len(args)
                and (handler := _resolve_agy_run_hook_arg(args[handler_index], root)) is not None
            ):
                paths.setdefault(handler, set()).add(handler_context)
                if handler_index > 0 and not (root / handler).is_file():
                    raise ValueError("hook_config_invalid")
        if relative == "scripts/hooks/_run_guard.py":
            # This reviewed dispatcher executes its first non-option operand.
            handler = next((arg for arg in args if not arg.startswith("--")), None)
            if handler is not None and handler.endswith((".py", ".sh")):
                target = checkout_path(handler, context.cwd, anchors)
                paths.setdefault(target.relative_to(root).as_posix(), set()).add(context)

    def argv_context(
        words: list[str], context: _ProbeContext, anchors: set[str], *, segment: str
    ) -> tuple[list[str], _ProbeContext]:
        edits = dict(context.env_changes)
        clear_env = context.clear_env
        env_operands = False
        prefix_text = segment.lstrip(" \t")
        while words:
            executable = words[0]
            if assignment := _CONFIG_ASSIGNMENT.fullmatch(executable):
                name, value = assignment.groups()
                if name.startswith(("LD_", "DYLD_")) or (value and not literal(value)):
                    raise ValueError("hook_config_invalid")
                if not env_operands:
                    prefix = _CONFIG_ENV_PREFIX.match(prefix_text)
                    if prefix is None or len(words) == 1 or name in _CONFIG_UNSAFE_PREFIX_ENV:
                        raise ValueError("hook_config_invalid")
                    prefix_text = prefix_text[prefix.end() :].lstrip(" \t")
                edits[name] = value
                words = words[1:]
            elif executable in {"exec", "command"}:
                env_operands = False
                prefix_text = ""
                words = words[1:]
                if executable == "command" and words and words[0] in {"-v", "-V"}:
                    return [], context
                if words[:1] == ["--"]:
                    words = words[1:]
                if not words or words[0].startswith("-"):
                    raise ValueError("hook_config_invalid")
            elif executable in {"env", "/usr/bin/env", "/bin/env"}:
                env_operands = True
                env_args = words[1:]
                if env_args[:1] == ["-"]:
                    clear_env, edits = True, {}
                    env_args = env_args[1:]
                try:
                    options, words = getopt.getopt(env_args, "iu:C:", ["ignore-environment", "unset=", "chdir="])
                except getopt.GetoptError as exc:
                    raise ValueError("hook_config_invalid") from exc
                env_cwd = None
                for option, value in options:
                    if option in {"-i", "--ignore-environment"}:
                        clear_env, edits = True, {}
                    elif option in {"-u", "--unset"}:
                        if re.fullmatch(r"[A-Za-z_]\w*", value) is None:
                            raise ValueError("hook_config_invalid")
                        edits[value] = None
                    else:
                        env_cwd = value
                if env_cwd is not None:
                    context = replace(context, cwd=directory_path(env_cwd, context.cwd, anchors))
            else:
                break
        return words, replace(context, clear_env=clear_env, env_changes=tuple(sorted(edits.items())))

    def python_from_path(program: str, invocation: _ProbeContext) -> str:
        edits = dict(invocation.env_changes)
        if "PATH" not in edits and not invocation.clear_env:
            return ""
        search_path = edits.get("PATH")
        for directory in (os.defpath if search_path is None else search_path).split(os.pathsep):
            candidate = invocation.cwd / directory / program
            runtime_inputs[candidate] = _runtime_fingerprint(candidate)
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return _configured_python(candidate, interpreter)
        raise ValueError("hook_config_invalid")

    def scan_invocation(
        argv: list[str], invocation: _ProbeContext, anchors: set[str], *, original_executable: str
    ) -> None:
        if not argv:
            return
        executable, *args = argv
        program = Path(executable).name
        if program in _SHELL_CONTROL_WORDS or not literal(program) or any(symbol in program for symbol in "(){}<>;&|"):
            raise ValueError("hook_config_invalid")
        if executable == "exit":
            # env and exec can resolve an external executable called exit.
            if (
                original_executable == executable
                and not invocation.env_changes
                and not invocation.clear_env
                and _is_literal_exit(argv)
            ):
                return
            raise ValueError("hook_config_invalid")
        is_shell = executable in {"sh", "bash", "/bin/sh", "/bin/bash", "/usr/bin/sh", "/usr/bin/bash"}
        if is_shell and args[:1] == ["-c"] and len(args) >= 2:
            scan(args[1], invocation, anchors.copy())
            return
        if _PYTHON_PROGRAM.fullmatch(program):
            if "/" in executable:
                path = Path(executable)
                if not path.is_absolute():
                    path = checkout_path(executable, invocation.cwd, anchors)
                selected = _configured_python(path, interpreter)
            else:
                selected = python_from_path(program, invocation)
            script_argv, flags = _python_script_argv(args)
            if not script_argv or not script_argv[0].endswith(".py"):
                raise ValueError("hook_config_invalid")
            script, *script_args = script_argv
            launch = replace(invocation, flags=flags, interpreter=selected)
            add_script(checkout_path(script, launch.cwd, anchors), script_args, launch, anchors)
            return
        has_script_operand = is_shell or executable in {".", "source"}
        operands = args if has_script_operand else argv
        if not operands or not operands[0].endswith((".py", ".sh")):
            if executable in {":", "true", "false", "echo", "printf", "/bin/printf", "/usr/bin/printf"} and not any(
                "$(" in arg or "`" in arg for arg in args
            ):
                return
            raise ValueError("hook_config_invalid")
        script, *script_args = operands
        script_path = checkout_path(script, invocation.cwd, anchors)
        add_script(script_path, script_args, invocation, anchors)
        if script_path == root / _PYTHON_LAUNCHER and script_args and script_args[0].endswith(".py"):
            target = checkout_path(script_args[0], invocation.cwd, anchors)
            add_script(target, script_args[1:], replace(invocation, flags=("-I",)), anchors)

    def scan(value: str, context: _ProbeContext, anchors: set[str]) -> None:
        separators: list[str] = []
        commands, quote = _split_shell_commands(value, separators=separators)
        success = {context.cwd}
        failure: set[Path] = set()
        incoming = ""
        cdpath = dict(context.env_changes).get("CDPATH", None if context.clear_env else os.environ.get("CDPATH"))
        for segment, outgoing in zip(commands, [*separators, ""], strict=True):
            words = shlex.split(segment.removesuffix("&") if outgoing == "&" else segment)
            if not words:
                continue  # A newline after && or || continues the same chain.
            entering = success if incoming == "&&" else failure if incoming == "||" else success | failure
            original_executable = words[0]
            if len(words) == 1 and (assignment := _CONFIG_ASSIGNMENT.fullmatch(original_executable)):
                name, expression = assignment.groups()
                if not segment.lstrip().startswith(f"{name}="):
                    raise ValueError("hook_config_invalid")
                local_name = (
                    _CONFIG_LOCAL_NAME.fullmatch(name) is not None
                    and name not in _SHELL_SPECIAL_LOWERCASE
                    and name not in _LAUNCHER_WRITERS
                )
                if (
                    local_name
                    and name not in anchors
                    and incoming not in {"|", "&"}
                    and outgoing not in {"|", "&"}
                    and segment.strip() == original_executable
                    and _CONFIG_SCALAR_VALUE.fullmatch(expression)
                ):
                    # Lowercase local scalars leave modeled launch state intact.
                    # Match the raw segment so quotes and escapes stay visible.
                    words = []
                elif (
                    (local_name or name in _CONFIG_ROOT_NAMES)
                    and expression in _GIT_ROOT_COMMANDS
                    and incoming not in {"&&", "||", "|", "&"}
                    and outgoing not in {"&&", "||", "|", "&"}
                    and all(directory_path(expression, current, anchors, shell_cd=True) == root for current in entering)
                ):
                    # The installed MCP wrapper computes this anchor before exec.
                    anchors.add(name)
                    success, failure, incoming = entering, set(), outgoing
                    continue
                else:
                    raise ValueError("hook_config_invalid")
            next_success: set[Path] = set()
            next_failure: set[Path] = set()
            for current in entering:
                local = replace(context, cwd=current)
                argv, invocation = argv_context(words, local, anchors, segment=segment)
                if not argv or argv[0] != "cd":
                    scan_invocation(argv, invocation, anchors, original_executable=original_executable)
                    next_success.add(current)
                    next_failure.add(current)
                    continue
                args = argv[2:] if argv[1:2] == ["--"] else argv[1:]
                if len(args) != 1 or invocation != local or incoming in {"|", "&"} or outgoing in {"|", "&"}:
                    raise ValueError("hook_config_invalid")
                next_success.add(directory_path(args[0], current, anchors, shell_cd=True, cdpath=cdpath))
            if incoming == "&&":
                next_failure.update(failure)
            elif incoming == "||":
                next_success.update(success)
            success, failure = next_success, next_failure
            incoming = outgoing
        if quote:
            raise ValueError("hook_config_invalid")

    anchors = {"CLAUDE_PROJECT_DIR", "GROK_WORKSPACE_ROOT"}
    try:
        if cwd is not None and not isinstance(cwd, str):
            raise ValueError("hook_config_invalid")
        initial_dir = (base_dir or root) if cwd is None else directory_path(cwd, root, anchors)
        scan(command, _ProbeContext(initial_dir), anchors)
    except ValueError:
        return paths, False
    return paths, True


def _launcher_script_argument(
    command: str, entrypoint: str, root: Path, config: Path, cwd: object, *, inert: bool
) -> str | None:
    """Find the forwarded script in the first argv position of a known launch."""
    try:
        words = shlex.split(command, comments=True)
        if len(words) == 3 and words[0] in {"sh", "bash", "/bin/sh", "/bin/bash"} and words[1] == "-c":
            command = words[2]
        root_cd = 'cd "$(git rev-parse --show-toplevel 2>/dev/null)" && '
        fallback_cd = 'cd "$(git rev-parse --show-toplevel 2>/dev/null || pwd)" && '
        command = command.strip(" \t")
        # Repository hook configs launch from the workspace root by default.
        # The generated Codex command can also reset cwd to the owning Git root.
        workspace_root_cwd = cwd in (None, ".", str(root)) and (
            config.is_relative_to(root / ".github/hooks")
            or config == root / ".codex/hooks.json"
            and (root / ".git").exists()
        )
        cwd_at_root = workspace_root_cwd or cwd is None and command.startswith(root_cd)
        command = command.removeprefix(root_cd).removeprefix(fallback_cd)
        separators: list[str] = []
        segments, quote = _split_shell_commands(command, separators=separators)
        if not quote and separators == ["||"] and _is_literal_exit(shlex.split(segments[1])):
            command = segments[0].rstrip(" \t")
        literal = r"[A-Za-z0-9_./:=@%+!-]+"
        anchor = r"\$(?:\{(?:CLAUDE_PROJECT_DIR|GROK_WORKSPACE_ROOT)\}|CLAUDE_PROJECT_DIR|GROK_WORKSPACE_ROOT)/"
        word = rf"""(?:{literal}|'{literal}'|"(?:{anchor})?{literal}")"""
        if re.fullmatch(rf"{word}(?:[ \t]+{word})+", command) is None:
            return None
        words = shlex.split(command)
    except ValueError:
        return None
    if words[:1] == ["exec"]:
        words = words[1:]
    if len(words) < 2:
        return None

    def checkout_path(value: str) -> str | None:
        if anchored := re.match(anchor, value):
            return value[anchored.end() :].removeprefix("./")
        path = Path(value)
        if path.is_absolute():
            return path.relative_to(root).as_posix() if path.is_relative_to(root) else None
        # The inert launcher has no executable interpreter to receive argv.
        if cwd_at_root or inert:
            return value.removeprefix("./")
        return None

    executable, script = map(checkout_path, words[:2])
    if (
        executable != entrypoint
        or script is None
        or not re.fullmatch(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*\.py", script)
    ):
        return None
    target = root / script
    if any(part in {".", ".."} for part in script.split("/")) or not target.is_file():
        return None
    return script if _relative_path(root, target) is not None else None


def _load_interp(root: Path) -> ModuleType | None:
    interp_path = root / "scripts/hooks/_interp.py"
    try:
        spec = importlib.util.spec_from_file_location("_workbay_hook_interp", interp_path)
        if spec is None or spec.loader is None:
            return None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    except (ImportError, OSError, SyntaxError, ValueError):
        return None


def _resolve_hook_interpreter(root: Path) -> str:
    """Resolve the hooks' interpreter through their own `_interp` helper."""
    module = _load_interp(root)
    if module is None:
        return ""
    resolver = getattr(module, "_venv_python", None)
    if not callable(resolver):
        return ""
    try:
        value = resolver(str(root))
    except Exception:  # The caller must degrade safely on resolver failure.
        return ""
    return value if isinstance(value, str) else ""


def _install_metadata(interpreter: str) -> list[tuple[str, str, int, str]]:
    if not interpreter:
        return []
    interp_dir = Path(interpreter).parent
    venv = interp_dir.parent.resolve()
    if not venv.is_dir():
        return []
    resolved_interp_dir = None if interp_dir.is_symlink() else interp_dir.resolve()
    visited_dirs: set[tuple[int, int]] = set()
    metadata: list[tuple[str, str, int, str]] = []

    def scan(directory: Path, kind: Literal["root", "lib", "version", "site", "direct"]) -> None:
        info = directory.stat()
        identity = (info.st_dev, info.st_ino)
        if identity in visited_dirs:
            return
        visited_dirs.add(identity)
        with os.scandir(directory) as entries:
            for entry in entries:
                name = entry.name
                if entry.is_dir(follow_symlinks=False):
                    child = Path(entry.path)
                    if kind in {"root", "lib", "version"} and name.lower() in {"site-packages", "dist-packages"}:
                        scan(child, "site")
                    elif kind == "root" and name.lower() in {"lib", "lib64"}:
                        scan(child, "lib")
                    elif kind == "root" and child == resolved_interp_dir:
                        scan(child, "direct")
                    elif kind == "lib" and name.startswith(("python", "pypy")):
                        scan(child, "version")
                    elif kind == "site" and name.endswith((".dist-info", ".egg-info")):
                        scan(child, "direct")
                elif (
                    kind not in {"lib", "version"}
                    and (
                        name in {"direct_url.json", "entry_points.txt", "pyvenv.cfg"}
                        or Path(name).suffix == ".pth"
                        or (name.startswith("__editable__") and Path(name).suffix == ".py")
                    )
                    and entry.is_file()
                ):
                    path = Path(entry.path)
                    resolved = path.resolve()
                    metadata.append(
                        (
                            str(path),
                            str(resolved),
                            resolved.stat().st_mtime_ns,
                            hashlib.sha256(resolved.read_bytes()).hexdigest(),
                        )
                    )

    scan(venv, "root")
    return sorted(metadata)


def _runtime_fingerprint(path: Path) -> _RuntimeFingerprint:
    resolved = path.resolve()
    try:
        info = resolved.stat()
    except (FileNotFoundError, NotADirectoryError):
        return str(resolved), 0, 0, 0, 0
    return str(resolved), info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns


def _content_key(root: Path, interpreter: str, config_files: list[Path]) -> str:
    source_files = [path for path in (root / "scripts/hooks").rglob("*") if path.is_file()]
    github_hooks = root / ".github/hooks"
    if github_hooks.is_dir():
        source_files.extend(
            path for path in github_hooks.rglob("*") if path.is_file() and path.suffix in {".py", ".sh"}
        )
    fields = (
        [
            (path.relative_to(root).as_posix(), *_read_source(root, path)[0])
            for path in sorted(set(config_files + source_files))
        ],
        interpreter,
        str(Path(interpreter).resolve()) if interpreter else None,
        sorted((name, value) for name, value in os.environ.items() if name.startswith("PYTHON") or name == "CDPATH"),
        os.environ.get("WORKBAY_LIFECYCLE_DIR", ""),
        bool(os.environ.get("_chosen")),
        (root / ".git").exists(),
        (root / ".venv/bin/python").is_file(),
        _runtime_fingerprint(root / _WORKBAY_CONSOLE),
        sorted(path.relative_to(root).as_posix() for path in root.glob("packages/*/pyproject.toml")),
        _install_metadata(interpreter),
    )
    return hashlib.sha256(json.dumps(fields).encode("ascii")).hexdigest()


def _module_files(hooks_root: Path) -> dict[str, Path]:
    modules: dict[str, Path] = {}
    for path in hooks_root.rglob("*.py"):
        relative = path.relative_to(hooks_root).with_suffix("")
        if relative.name == "__init__":
            relative = relative.parent
        if relative.parts:
            name = ".".join(relative.parts)
            if path.name == "__init__.py" or name not in modules:
                modules[name] = path
    return modules


def _resolve_local_module(name: str, modules: dict[str, Path]) -> Path | None:
    parts = name.split(".")
    for size in range(len(parts), 0, -1):
        module = ".".join(parts[:size])
        path = modules.get(module)
        if path is not None:
            return path
    return None


def _literal_path(node: ast.AST, bindings: dict[str, str], anchors: dict[str, str]) -> str | None:
    """Evaluate only literals and explicitly file-anchored path operations."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        return bindings.get(node.id, anchors.get(node.id))
    if isinstance(node, ast.Attribute) and node.attr == "parent":
        value = _literal_path(node.value, bindings, anchors)
        return str(Path(value).parent) if value is not None else None
    if isinstance(node, ast.Subscript) and isinstance(node.value, ast.Attribute) and node.value.attr == "parents":
        value = _literal_path(node.value.value, bindings, anchors)
        index = node.slice
        if value is not None and isinstance(index, ast.Constant) and type(index.value) is int and index.value >= 0:
            parents = Path(value).parents
            return str(parents[index.value]) if index.value < len(parents) else None
    if isinstance(node, ast.Call) and not node.keywords:
        if isinstance(node.func, ast.Name) and node.func.id in anchors and len(node.args) == 1:
            if node.func.id in {"Path", "str"}:
                return _literal_path(node.args[0], bindings, anchors)
        if isinstance(node.func, ast.Attribute) and node.func.attr == "resolve" and not node.args:
            value = _literal_path(node.func.value, bindings, anchors)
            return str(Path(value).resolve()) if value is not None else None
        if (
            isinstance(node.func, ast.Attribute)
            and node.func.attr == "with_name"
            and len(node.args) == 1
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
            and _file_anchored_path(node.func.value, anchors)
        ):
            value = _literal_path(node.func.value, bindings, anchors)
            if value is not None:
                try:
                    return str(Path(value).with_name(node.args[0].value))
                except ValueError:
                    return None
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Div, ast.Add)):
        left = _literal_path(node.left, bindings, anchors)
        right = _literal_path(node.right, bindings, anchors)
        if left is not None and right is not None:
            return str(Path(left) / right) if isinstance(node.op, ast.Div) else left + right
    return None


def _shell_targets(
    path: Path,
    root: Path,
    *,
    inline_sources: list[_InlineSource] | None = None,
    passthrough: list[tuple[int | None, bool]] | None = None,
    shell_edges: list[tuple[Path, Path]] | None = None,
    console_calls: dict[tuple[Path, str], _ConsoleScript] | None = None,
    python_flags: dict[tuple[Path, Path], set[tuple[str, ...]]] | None = None,
    sources: _SourceFingerprints | None = None,
    _visited: set[Path] | None = None,
) -> list[Path]:
    """Trace repository Python reached by a shell hook, failing closed otherwise.

    The supported shell grammar is intentionally small: control structures and
    brace function definitions are inert syntax, but their bodies are scanned.
    Subshell function bodies accept only flat commands in an isolated scope.
    Only known shell utilities, sourced in-repository shell files, literal
    Python targets, and the reviewed Make routes are accepted.
    """
    root = root.resolve()
    targets: list[Path] = []
    visited = _visited if _visited is not None else set()
    inline = inline_sources if inline_sources is not None else []
    pass_results = passthrough if passthrough is not None else []
    edges = shell_edges if shell_edges is not None else []
    fingerprints = sources if sources is not None else {}

    def fail(shell_file: Path, line_number: int) -> NoReturn:
        relative = _relative_path(root, shell_file) or shell_file.as_posix()
        try:
            excerpt = shell_file.read_text(encoding="utf-8").splitlines()[line_number - 1].strip()
        except (OSError, UnicodeError, IndexError):
            excerpt = ""
        diagnostic = f":{excerpt}" if excerpt else ""
        if parsed_command:
            diagnostic += f":parsed={parsed_command!r}"
        raise ValueError(f"shell_hook_unparsed:{relative}:{line_number}{diagnostic}")

    def supervised_launcher_forwarding_line(shell_file: Path, payload: bytes) -> int:
        if not (shell_file == path == root / _PYTHON_LAUNCHER):
            fail(shell_file, 1)
        line_number = 1
        for delimiter, expected_digest in _LAUNCHER_SUPERVISED_SECTIONS:
            end = payload.find(b"\n" + delimiter) + 1
            section = payload[:end]
            if not end or hashlib.sha256(section).hexdigest() != expected_digest:
                fail(shell_file, line_number)
            line_number += section.count(b"\n")
            payload = payload[end:]
        # The final delimiter is the reviewed comment above the cold launch.
        _, _, payload = payload.partition(b"\n")
        line_number += 1
        forwarding = _LAUNCHER_EXEC.encode("ascii") + b"\n"
        if not payload.startswith(forwarding):
            fail(shell_file, line_number)
        if payload != forwarding:
            fail(shell_file, line_number + 1)
        return line_number

    def normalize_path(token: str, bindings: dict[str, str | None]) -> str | None:
        value = token
        if value in bindings:
            return bindings[value]
        if value.startswith("$") and not value.startswith("${") and value[1:] in bindings:
            return bindings[value[1:]]
        if value.startswith("${") and value.endswith("}") and value[2:-1] in bindings:
            return bindings[value[2:-1]]
        # The root aliases are established only by the recognized repo-root
        # resolution idioms below. Any other shell expansion stays unknown.
        for name in ("REPO_ROOT", "repo_root", "root", "CLAUDE_PROJECT_DIR", "GROK_WORKSPACE_ROOT"):
            if (
                name in bindings
                and bindings[name] is None
                and re.search(rf"\$(?:{name}(?![A-Za-z0-9_])|\{{{name}\}})", value)
            ):
                return None
            value = value.replace("${" + name + "}", bindings.get(name) or "")
            value = re.sub(rf"\${name}(?![A-Za-z0-9_])", bindings.get(name) or "", value)
        for name in ("HOOK_DIR", "GUARD_DIR"):
            replacement = bindings.get(name)
            if replacement is not None:
                value = value.replace("${" + name + "}", replacement).replace("$" + name, replacement)
        if value.startswith("${") or re.search(r"\$[A-Za-z_]|`", value):
            return None
        marker_matches = [marker for marker in ("scripts/hooks/", ".github/hooks/") if marker in value]
        if len(marker_matches) > 1:
            return None
        if marker_matches:
            marker = marker_matches[0]
            suffix = value.split(marker, 1)[1]
            candidate = marker + suffix
            if not re.fullmatch(r"(?:scripts/hooks|\.github/hooks)/[A-Za-z0-9_./-]+\.(?:py|sh)", candidate):
                return None
            return candidate
        if value in bindings:
            return bindings[value]
        if value.startswith(("$", "${")):
            name = value[2:-1] if value.startswith("${") and value.endswith("}") else value[1:]
            return bindings.get(name)
        return None

    def scan_substitutions(text: str, shell_file: Path, line_number: int, bindings: dict[str, str | None]) -> str:
        def scan_nested(body: str) -> None:
            _, quote = _split_shell_commands(body)
            if quote:
                fail(shell_file, line_number)
            outer_facts = facts(shell_file)
            outer_flow = cwd_flow[shell_file]
            # The substitution inherits the enclosing executable test.
            cwd_flow[shell_file] = [
                Branch("substitution", outer_facts, [], workbay_guard=has_workbay_guard(shell_file))
            ]
            inner_bindings = bindings.copy()
            try:
                scan_sequence(body, shell_file, line_number, inner_bindings, in_substitution=True)
            finally:
                put_facts(shell_file, outer_facts)
                cwd_flow[shell_file] = outer_flow

        result: list[str] = []
        index = 0
        outer_quote = ""
        while index < len(text):
            char = text[index]
            if char == "\\" and outer_quote != "'":
                result.append(text[index : index + 2])
                index += 2
                continue
            if char in {"'", '"'} and outer_quote in {"", char}:
                outer_quote = "" if outer_quote else char
                result.append(char)
                index += 1
                continue
            if outer_quote == "'":
                result.append(char)
                index += 1
                continue
            if text.startswith("$((", index):
                depth = 2
                end = index + 3
                while end < len(text) and depth:
                    if text[end] == "(":
                        depth += 1
                    elif text[end] == ")":
                        depth -= 1
                    end += 1
                if depth or not re.fullmatch(r"[A-Za-z0-9_+\-*/%<>=!~&|^?: \t()]+", text[index + 3 : end - 2]):
                    fail(shell_file, line_number)
                if (
                    shell_file == root / _PYTHON_LAUNCHER
                    and set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", text[index + 3 : end - 2])) & _LAUNCHER_WRITERS.keys()
                ):
                    fail(shell_file, line_number)
                result.append("__shell_expansion__")
                index = end
                continue
            if text.startswith("$(", index):
                depth = 1
                quote = ""
                escaped = False
                end = index + 2
                while end < len(text) and depth:
                    char = text[end]
                    if escaped:
                        escaped = False
                    elif char == "\\" and quote != "'":
                        escaped = True
                    elif char in {"'", '"'}:
                        if not quote:
                            quote = char
                        elif quote == char:
                            quote = ""
                    elif not quote and text.startswith("$(", end):
                        depth += 1
                        end += 1
                    elif not quote and char == "(":
                        depth += 1
                    elif not quote and char == ")":
                        depth -= 1
                    end += 1
                if depth:
                    fail(shell_file, line_number)
                scan_nested(text[index + 2 : end - 1])
                result.append("__shell_expansion__")
                index = end
                continue
            if text[index] == "`":
                end = text.find("`", index + 1)
                if end < 0:
                    fail(shell_file, line_number)
                scan_nested(text[index + 1 : end])
                result.append("__shell_expansion__")
                index = end + 1
                continue
            result.append(text[index])
            index += 1
        return "".join(result)

    wrapped_utilities = {
        "[",
        ":",
        "cat",
        "cd",
        "dirname",
        "echo",
        "git",
        "git-lfs",
        "grep",
        "kill",
        "mkdir",
        "mktemp",
        "ps",
        "printf",
        "pwd",
        "read",
        "readlink",
        "rm",
        "rmdir",
        "sleep",
        "test",
        "trap",
        "umask",
        "wait",
        "python",
        "python3",
        "make",
        "unset",
        "export",
        "local",
        "readonly",
        "set",
        "shift",
    }
    function_names: set[str] = set()
    subshell_header = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(\)\s*\(\s*$")
    brace_header = re.compile(r"(?:([A-Za-z_][A-Za-z0-9_]*)\s*\(\)|function\s+([A-Za-z_][A-Za-z0-9_]*))\s*\{\s*$")
    case_word = r"""(?:[^\s"'()`\\;<>|&]|'[^'\n]*'|"[^"\n]*")+"""
    case_header = re.compile(rf"case[ \t]+({case_word})[ \t]+in(?:[ \t]+|$)")
    case_arm = re.compile(rf"\(?{case_word}(?:[ \t]*\|[ \t]*{case_word})*[ \t]*\)")
    venv_inline = re.compile(
        r"(?:\./)?\.venv/bin/python(?:[ \t]+-[BEIPSsu])*[ \t]+-c[ \t]+'(?P<code>[^']*)'(?:[ \t]+2>/dev/null)?"
    )
    # A flat word is literal text (possibly quoted), with only quoted variable
    # references allowed to expand. No operators, globbing, redirection, escapes
    # or executable expansions can enter the general scanner through this rule.
    literal = r"[A-Za-z0-9_./:=,@%+!-]+"
    single_quoted = r"'[^'$`\n]*'"
    double_quoted = r'"(?:[^"$`\\\n]|\$(?:[A-Za-z_][A-Za-z0-9_]*|[@#?0-9]|\{[A-Za-z_][A-Za-z0-9_]*\}))*"'
    flat_word = rf"(?:{literal}|{single_quoted}|{double_quoted})+"
    flat_command = re.compile(rf"{flat_word}(?:[ \t]+{flat_word})*")
    console_program = re.compile(r"\.venv/bin/([A-Za-z0-9_.-]+)")
    console_word = rf"""(?>(?:{literal}|{single_quoted}|"[^"$`\\\n]*")+)"""
    console_command = re.compile(
        rf"(?:\./)?{console_program.pattern}(?P<args>(?:[ \t]+{console_word})*)"
        rf"(?:[ \t]+[012]?(?:>>?|<)[ \t]*(?>(?:{flat_word}|&[012])))*"
    )
    loop_end = re.compile(rf"done(?:[ \t]*(?:[0-9]+)?(?:>>?|<)[ \t]*{flat_word})*")
    command_prefix = r"command[ \t]+(?:(?:-p|--)[ \t]+)*"
    variable_name = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
    # Closed command set for subshell function bodies, deliberately separate
    # from safe_utilities: nothing here may run code the tracer does not follow
    # or write a shell binding or working directory the tracer relies on.
    # Anything else (trap, read, cd, export, set, shift, getopts, alias, printf,
    # eval, ., source and every shell function call) degrades.
    flat_body_commands = {
        # Writes only bindings, and they are invalidated rather than trusted.
        "unset",
        # A child process like base's inert git; its global options are closed below.
        "git",
        # Sets the exit status only.
        "true",
        # Sets the exit status only.
        "false",
        # Leaves the isolated subshell; tracing later lines only over-approximates.
        "exit",
        # Leaves the isolated subshell; tracing later lines only over-approximates.
        "return",
        # Writes its operands to stdout; it has no option that expands or runs them.
        "echo",
        # Only a resolved script path or a literal -c program is traced; stdin degrades.
        "python",
        # Only a resolved script path or a literal -c program is traced; stdin degrades.
        "python3",
        # Only declared _MAKE_TARGET_ENTRYPOINTS targets, at most -C to the repo root.
        "make",
        # Bypasses functions only; the wrapped command must pass the same check.
        "command",
        # Replaces the subshell; the wrapped command must pass the same check.
        "exec",
    }
    # Root and hook-directory anchors are modelled by normalize_path. Any other
    # assigned or env-prefixed name must be lowercase: the variables that select
    # commands, interpreters, loaders or shell startup (PATH, PYTHON*, LD_*, ENV,
    # BASH_ENV, IFS, GIT_*) are uppercase and could change what a command runs.
    flat_anchor_names = {"REPO_ROOT", "CLAUDE_PROJECT_DIR", "GROK_WORKSPACE_ROOT", "HOOK_DIR", "GUARD_DIR"}
    # Git environment that only skips optional index lock refreshes.
    flat_env_prefixes = {"GIT_OPTIONAL_LOCKS"}
    # Git -c setting that only disables the fsmonitor hook and names no command.
    flat_git_settings = {"core.fsmonitor=false"}
    # Shell functions shadow builtins and utilities at call time, so a flat
    # command named like any function defined anywhere in the trace degrades.
    defined_functions: set[str] = set()
    flat_commands_used: list[tuple[str, Path, int]] = []
    python_targets = 0
    passthrough_line: int | None = None
    probe_setup_line = 0
    probe_braces = 0
    launcher_probe_seen = False
    inert_launcher = False
    launcher_writes: set[tuple[str, str]] = set()
    launcher_shift_scopes: set[tuple[str, ...]] = set()
    source_lines: dict[Path, list[str]] = {}
    cwd_at_root: dict[Path, bool] = {}
    assigned_git_root: dict[Path, bool] = {}
    root_assignment = 'REPO_ROOT="$(git rev-parse --show-toplevel 2>/dev/null)"'
    workbay_executable_test = f"if [ -x {_WORKBAY_CONSOLE} ]; then"
    parsed_command = ""
    CwdFacts = tuple[bool, bool]

    @dataclass
    class Branch:
        kind: str
        entry: CwdFacts
        exits: list[CwdFacts]
        exhaustive: bool = False
        testing: bool = False
        workbay_guard: bool = False
        case_selector: str = ""
        case_label: str = ""

    cwd_flow: dict[Path, list[Branch]] = {}
    shell_scopes: dict[Path, list[str]] = {}
    launcher_cases: list[Branch] = []

    def has_workbay_guard(shell_file: Path) -> bool:
        return any(branch.workbay_guard and not branch.testing for branch in cwd_flow[shell_file])

    @cache
    def project_scripts() -> dict[str, list[tuple[Path, object]]]:
        declared: dict[str, list[tuple[Path, object]]] = {}
        for manifest in sorted(root.glob("packages/*/pyproject.toml")):
            fingerprints[manifest], payload = _read_source(root, manifest)
            if payload is None:
                raise ValueError("project scripts unavailable")
            project = tomllib.loads(payload.decode("utf-8")).get("project", {})
            scripts = project.get("scripts", {}) if isinstance(project, dict) else None
            if not isinstance(scripts, dict):
                raise ValueError("invalid project scripts table")
            for name, target in scripts.items():
                declared.setdefault(name, []).append((manifest, target))
        return declared

    def facts(shell_file: Path) -> CwdFacts:
        return cwd_at_root[shell_file], assigned_git_root[shell_file]

    def put_facts(shell_file: Path, value: CwdFacts) -> None:
        cwd_at_root[shell_file], assigned_git_root[shell_file] = value

    def invalidate_bindings(shell_file: Path, bindings: dict[str, str | None], names: list[str]) -> None:
        if not all(variable_name.fullmatch(name) for name in names):
            names = [*bindings, "REPO_ROOT"]
        for name in names:
            bindings[name] = None
            if name == "REPO_ROOT":
                assigned_git_root[shell_file] = False

    def meet(states: list[CwdFacts | None]) -> CwdFacts | None:
        live = [state for state in states if state is not None]
        return (all(state[0] for state in live), all(state[1] for state in live)) if live else None

    def scan_sequence(
        value: str,
        shell_file: Path,
        line_number: int,
        bindings: dict[str, str | None],
        *,
        in_substitution: bool = False,
    ) -> None:
        separators: list[str] = []
        commands, _ = _split_shell_commands(value, separators=separators)
        initial = facts(shell_file)
        success: CwdFacts | None = initial
        failure = success
        flow = cwd_flow[shell_file]
        pipeline: CwdFacts | None = None
        for position, (op, raw, outgoing) in enumerate(
            zip([";", *separators], commands, [*separators, ";"], strict=True)
        ):
            command = raw.strip()
            entering = success if op == "&&" else failure if op == "||" else meet([success, failure])
            if op == "|" or outgoing == "|":
                if pipeline is None:
                    pipeline = entering or (False, False)
                entering = pipeline
            put_facts(shell_file, entering or (False, False))
            if not command:
                continue
            if re.match(r"done(?=$|[ \t<>])", command):
                if position < len(separators) or loop_end.fullmatch(command) is None:
                    fail(shell_file, line_number)
                command = "done"
            head = command.split(maxsplit=1)[0]
            if head in {"if", "while", "until"}:
                flow.append(
                    Branch(
                        "if" if head == "if" else "loop",
                        facts(shell_file),
                        [],
                        testing=head == "if",
                        workbay_guard=value.strip() == workbay_executable_test and cwd_at_root[shell_file],
                    )
                )
                if head != "if":
                    put_facts(shell_file, (False, False))
            elif head in {"elif", "else", "fi", "done"} and flow:
                branch = flow[-1]
                if (branch.kind == "if" and head != "done") or (branch.kind == "loop" and head == "done"):
                    if entering is not None:
                        branch.exits.append(entering)
                    if head in {"elif", "else"}:
                        branch.exhaustive = head == "else"
                        branch.testing = head == "elif"
                        branch.workbay_guard = False
                        entering = branch.entry
                    else:
                        flow.pop()
                        entering = meet(branch.exits + ([] if branch.exhaustive else [branch.entry]))
                    put_facts(shell_file, entering or (False, False))
            elif head == "then" and flow and flow[-1].kind == "if":
                flow[-1].testing = False
            scan_command(command, shell_file, line_number, bindings, in_substitution=in_substitution)
            after = facts(shell_file) if entering is not None else None
            if pipeline is not None:
                after = pipeline
                if outgoing != "|":
                    pipeline = None
            if outgoing == "&":
                after = entering
            cd = re.match(rf"(?:(?:if|elif|while|until|then|do)\s+)*(?:{command_prefix})*cd(?:\s|$)", command)
            next_success = after
            next_failure = (entering[0], after[1]) if cd and entering is not None and after is not None else after
            if re.fullmatch(r"(?:exit|return)(?:\s+(?:\d+|\$\?))?", command) and head not in defined_functions:
                next_success = next_failure = None
            success = meet([next_success, success if op == "||" else None])
            failure = meet([next_failure, failure if op == "&&" else None])
            if flow and flow[-1].testing:
                condition = flow[-1]
                condition.entry = meet([condition.entry, success, failure]) or condition.entry
        put_facts(shell_file, meet([success, failure]) or initial)

    def add_target(relative: str, shell_file: Path, line_number: int) -> Path:
        target = root / relative
        if ".." in Path(relative).parts or not target.is_file() or _relative_path(root, target) is None:
            fail(shell_file, line_number)
        if target not in targets:
            targets.append(target)
        edge = (shell_file, target)
        if edge not in edges:
            edges.append(edge)
        return target

    def process_python(words: list[str], shell_file: Path, line_number: int, bindings: dict[str, str | None]) -> None:
        nonlocal python_targets
        if words[1:2] == ["-"]:
            return  # The caller attaches and parses the Python heredoc body.
        index = 1
        while index < len(words) and words[index] in _SHELL_PYTHON_FLAGS:
            index += 1
        if index >= len(words):
            fail(shell_file, line_number)
        flags = tuple(sorted(_PYTHON_ISOLATION_FLAGS.intersection(words[1:index])))
        if words[index] == "-c":
            if index + 1 >= len(words) or "__shell_expansion__" in words[index + 1]:
                fail(shell_file, line_number)
            inline.append((shell_file, words[index + 1], flags))
            return
        if words[index].startswith("-"):
            fail(shell_file, line_number)
        relative = normalize_path(words[index], bindings)
        if relative is None or not relative.endswith(".py"):
            fail(shell_file, line_number)
        python_targets += 1
        target = add_target(relative, shell_file, line_number)
        if python_flags is not None:
            python_flags.setdefault((shell_file, target), set()).add(flags)

    def scan_command(
        raw: str,
        shell_file: Path,
        line_number: int,
        bindings: dict[str, str | None],
        *,
        in_substitution: bool = False,
    ) -> None:
        nonlocal parsed_command, passthrough_line, probe_braces, launcher_probe_seen
        parsed_command = raw.strip()
        for variable in re.findall(r"\$\{([A-Za-z_][A-Za-z0-9_]*):?=", raw):
            invalidate_bindings(shell_file, bindings, [variable])
        if re.search(r"\$\(\([^)]*\bREPO_ROOT\b", raw):
            invalidate_bindings(shell_file, bindings, ["REPO_ROOT"])
        text = scan_substitutions(raw.strip(), shell_file, line_number, bindings).strip()
        parsed_command = text
        is_launcher = shell_file == root / _PYTHON_LAUNCHER
        scopes = tuple(shell_scopes[shell_file])
        scope = scopes[-1] if scopes else ""
        in_probe_setup = is_launcher and probe_braces > 0
        if in_probe_setup and not in_substitution:
            if text == "{":
                probe_braces += 1
            elif text == "}":
                probe_braces -= 1
                if not probe_braces:
                    fail(shell_file, line_number)
            elif text == _LAUNCHER_PROBE:
                # The cached-policy call forwards the launcher's first script
                # argument. The caller is checked before building reach.
                if shell_file != path or scopes != ("_probe_viable",):
                    fail(shell_file, line_number)
                passthrough_line = line_number
                launcher_probe_seen = True
                probe_braces = 0
                return
        if not text or text in {"{", "}", ";;"}:
            return
        text = re.sub(r"^(?:(?:if|elif|while|until|!|then|do)\s+)+", "", text)
        text = re.sub(r"\s+(?:then|do)$", "", text)
        if not text or text in {"then", "do", "fi", "done", "else", "return", "break", "continue", "esac"}:
            return
        try:
            words = shlex.split(text, comments=True)
        except ValueError:
            fail(shell_file, line_number)
            return
        if not words:
            return
        has_assignment = False
        while words and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=.*", words[0]):
            has_assignment = True
            name, value = words.pop(0).split("=", 1)
            if is_launcher and name in _LAUNCHER_WRITERS:
                site = (scope, raw.strip())
                if (
                    in_substitution
                    or site not in _LAUNCHER_WRITERS[name]
                    or (site in launcher_writes and name != "_probe_output")
                ):
                    fail(shell_file, line_number)
                if name == "_chosen" and value:
                    previous = source_lines[shell_file][line_number - 2].strip()
                    expected = {f"if {call}; then" for call in _LAUNCHER_PROBE_CALLS}
                    if previous not in expected or (value == "$_c") != (scope == "_consider"):
                        fail(shell_file, line_number)
                launcher_writes.add(site)
            if in_probe_setup and name == "_interp" and (line_number != probe_setup_line or in_substitution):
                fail(shell_file, line_number)
            if name in {"REPO_ROOT", "repo_root", "root", "CLAUDE_PROJECT_DIR", "GROK_WORKSPACE_ROOT"}:
                if name == "REPO_ROOT":
                    assigned_git_root[shell_file] = raw.strip() == root_assignment and "git" not in defined_functions
                # An unresolved variable cannot re-establish a root alias
                # explicitly invalidated by unset.
                if bindings.get(name, "") is None and "$" in value:
                    bindings[name] = normalize_path(value, bindings)
                else:
                    bindings[name] = ""
            elif name == "HOOK_DIR":
                current_rel = _relative_path(root, shell_file)
                bindings[name] = (
                    current_rel.rsplit("/", 1)[0] if current_rel and "/" in current_rel else "scripts/hooks"
                )
            elif name == "GUARD_DIR":
                bindings[name] = "scripts/hooks"
            else:
                bindings[name] = normalize_path(value, bindings)
        if not words:
            return
        name = words.pop(0)
        if in_probe_setup and name == "command" and words[:2] in (["-p", "mkdir"], ["-p", "rmdir"]):
            return
        wrapped = name == "command"
        while name == "command":
            if "command" in defined_functions:
                fail(shell_file, line_number)
            while words and words[0] in {"-p", "-v", "--"}:
                option = words.pop(0)
                if option == "-v":
                    return
                if option == "--":
                    break
            if not words:
                return
            name = words.pop(0)
            if name != "command" and name not in wrapped_utilities:
                fail(shell_file, line_number)
        if is_launcher:
            # An executable forwarding site must inherit the configured cwd.
            if name in {"cd", "unset", "export", "local", "readonly", ".", "source"}:
                fail(shell_file, line_number)
            if name in {"set", "shift"}:
                if in_substitution or raw.strip() not in _LAUNCHER_ARG_CHANGES.get(scopes, ()):
                    fail(shell_file, line_number)
                if name == "shift":
                    if scopes in launcher_shift_scopes:
                        fail(shell_file, line_number)
                    launcher_shift_scopes.add(scopes)
            if name in _LAUNCHER_CANDIDATE_CALLS:
                if in_substitution or (scope, raw.strip()) not in _LAUNCHER_CANDIDATE_CALLS[name]:
                    fail(shell_file, line_number)
            if name == "read" and (
                in_substitution or (scope, re.sub(r"^while\s+", "", raw.strip())) not in _LAUNCHER_READS
            ):
                fail(shell_file, line_number)
        if in_probe_setup:
            if name == "shift" and line_number == probe_setup_line + 1 and not in_substitution and not words:
                return
            if name == "return" and words != ["1"]:
                fail(shell_file, line_number)
            if name not in {"[", ":", "umask", "return"}:
                fail(shell_file, line_number)
        if name == "_probe_viable" and is_launcher:
            inline_probe = text == _LAUNCHER_INLINE_PROBE_CALL and scopes == ("_consider",)
            cached_probe = (
                text == _LAUNCHER_CACHED_PROBE_CALL
                and not scopes
                and any(
                    branch.case_selector == '"${1:-}"' and branch.case_label == "_run_guard.py|*/_run_guard.py)"
                    for branch in launcher_cases
                )
            )
            if not in_substitution and launcher_probe_seen and (inline_probe or cached_probe):
                return
            fail(shell_file, line_number)
        if name == "trap" and is_launcher and text not in {"trap '_reap_timer' HUP INT TERM", "trap - HUP INT TERM"}:
            fail(shell_file, line_number)
        if "__shell_expansion__" in name:
            fail(shell_file, line_number)
        if name == "exec":
            if words == ["$_chosen", "-I", "$@"]:
                if (
                    not is_launcher
                    or shell_file != path
                    or in_substitution
                    or scopes
                    or raw.strip() != _LAUNCHER_EXEC
                    or (not inert_launcher and (not launcher_probe_seen or ("", "_chosen=") not in launcher_writes))
                ):
                    fail(shell_file, line_number)
                passthrough_line = line_number
                return
            if words and words[0] in {"python", "python3"}:
                process_python(words, shell_file, line_number, bindings)
                return
            fail(shell_file, line_number)
        if name == "$_interp" and len(words) >= 3 and words[:2] == ["-I", "-c"]:
            if "__shell_expansion__" in words[2]:
                fail(shell_file, line_number)
            tail = words[3:]
            while tail:
                token = tail.pop(0)
                if token in {"<", ">", "2>", "1>"}:
                    if not tail:
                        fail(shell_file, line_number)
                    tail.pop(0)
                elif token.startswith(("</", ">")) or re.fullmatch(r"\d+[<>]&\d+", token) or token == "&":
                    continue
                else:
                    fail(shell_file, line_number)
            inline.append((shell_file, words[2], ("-I",)))
            return
        if name in {"python", "python3"}:
            process_python([name, *words], shell_file, line_number, bindings)
            return
        venv_program = name.removeprefix("./")
        venv_match = console_program.fullmatch(venv_program)
        if venv_match and (not cwd_at_root[shell_file] or has_assignment):
            fail(shell_file, line_number)
        if venv_program == ".venv/bin/python":
            inline_match = venv_inline.fullmatch(text)
            if inline_match is None:
                fail(shell_file, line_number)
            try:
                ast.parse(inline_match["code"])
            except SyntaxError:
                fail(shell_file, line_number)
            # The shipped pre-commit wrapper skips its canon block if WorkBay
            # is absent. Its inline programs otherwise go through the AST probe.
            if not has_workbay_guard(shell_file) or (root / _WORKBAY_CONSOLE).exists():
                process_python([name, *words], shell_file, line_number, bindings)
            return
        if venv_match:
            invocation = console_command.fullmatch(text)
            if invocation is None or "__shell_expansion__" in text:
                fail(shell_file, line_number)
            if venv_program == _WORKBAY_CONSOLE:
                args = shlex.split(invocation["args"])
                if args[:2] != ["canon", "lint"] or set(args[2:]) - {"--staged", "--quiet", "--json"}:
                    fail(shell_file, line_number)
                if has_workbay_guard(shell_file) and not (root / venv_program).exists():
                    return
            try:
                entries = project_scripts().get(venv_match[1], [])
            except (OSError, ValueError):
                fail(shell_file, line_number)
            if len(entries) != 1:
                fail(shell_file, line_number)
            manifest, entry = entries[0]
            if not isinstance(entry, str):
                fail(shell_file, line_number)
            module, _, member = entry.strip().partition(":")
            if not all(
                part.isidentifier() and not keyword.iskeyword(part) for part in (module + "." + member).split(".")
            ):
                fail(shell_file, line_number)
            if console_calls is not None:
                console_calls[shell_file, venv_program] = _ConsoleScript(manifest, module, member)
            return
        if name in {".", "source"}:
            if not words:
                fail(shell_file, line_number)
            relative = normalize_path(words[0], bindings)
            if relative is None or not relative.endswith(".sh"):
                fail(shell_file, line_number)
            sourced = add_target(relative, shell_file, line_number)
            trace_file(sourced, bindings)
            put_facts(shell_file, (False, False))
            return
        if name == "make":
            args = list(words)
            targets_seen: list[str] = []
            while args:
                token = args.pop(0)
                if token in {"-C", "-f", "-j", "--directory"}:
                    if args:
                        args.pop(0)
                    continue
                if token.startswith((">", "<")) or re.match(r"\d+[<>]", token):
                    continue
                if token.startswith("-") or re.match(r"[A-Za-z_][A-Za-z0-9_]*=", token):
                    continue
                targets_seen.append(token)
            if not targets_seen:
                fail(shell_file, line_number)
            for make_target in targets_seen:
                declared = _MAKE_TARGET_ENTRYPOINTS.get(make_target)
                if declared is None:
                    fail(shell_file, line_number)
                for relative in sorted(declared):
                    add_target(relative, shell_file, line_number)
            return
        if name == "unset":
            # Only literal variable names are finite. Invalidate prior path
            # bindings rather than tracing a target the shell no longer has.
            for variable in words:
                if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", variable):
                    fail(shell_file, line_number)
                function_names.discard(variable)
            invalidate_bindings(shell_file, bindings, words)
            return
        if name in {"set", "local", "export", "readonly", "shift", "eval"}:
            if name == "eval":
                fail(shell_file, line_number)
            if name in {"local", "export", "readonly"}:
                invalidate_bindings(shell_file, bindings, [word.split("=", 1)[0] for word in words])
            return
        if name == "cd" and words != ["."]:
            cwd_at_root[shell_file] = (
                re.fullmatch(rf'(?:{command_prefix})*cd[ \t]+"\$REPO_ROOT"', text) is not None
                and assigned_git_root[shell_file]
                and (wrapped or "cd" not in defined_functions)
            )
        if name == "read":
            invalidate_bindings(shell_file, bindings, [word for word in words if word not in {"-r", "--"}])
        if name == "printf" and words and words[0].startswith("-v"):
            if is_launcher:
                fail(shell_file, line_number)
            invalidate_bindings(shell_file, bindings, [words[0][2:] or (words[1] if len(words) > 1 else "")])
        if name in {
            "(",
            ")",
            "exit",
            "return",
            "true",
            "false",
            "printf",
            "echo",
            "[",
            ":",
            "test",
            "cd",
            "dirname",
            "pwd",
            "cat",
            "git",
            "git-lfs",
            "grep",
            "kill",
            "mkdir",
            "mktemp",
            "ps",
            "read",
            "readlink",
            "rm",
            "rmdir",
            "sleep",
            "trap",
            "umask",
            "wait",
        }:
            return
        if name in function_names:
            put_facts(shell_file, (False, False))
            return
        fail(shell_file, line_number)

    def flat_variable(name: str) -> bool:
        return name in flat_anchor_names or re.fullmatch(r"[a-z_][a-z0-9_]*", name) is not None

    def scan_flat_command(
        words: list[str], shell_file: Path, line_number: int, bindings: dict[str, str | None]
    ) -> None:
        # Every flat-body command passes flat_body_commands; nothing falls back
        # to the general scanner's open utility set or its function calls.
        if not words or words[0] not in flat_body_commands:
            fail(shell_file, line_number)
        name, args = words[0], words[1:]
        flat_commands_used.append((name, shell_file, line_number))
        if name == "exec":
            scan_flat_command(args, shell_file, line_number, bindings)
        elif name == "command":
            if args[:1] == ["-p"]:
                args = args[1:]
            if args[:1] == ["--"]:
                args = args[1:]
            scan_flat_command(args, shell_file, line_number, bindings)
        elif name in {"python", "python3"}:
            # A flat body attaches no heredoc, so stdin mode has no program to
            # trace, and an expanded -c program is not a static source.
            if not args or args[0] == "-" or (args[0] == "-c" and "$" in "".join(args[1:2])):
                fail(shell_file, line_number)
            process_python(words, shell_file, line_number, bindings)
        elif name == "make":
            rest = list(args)
            while rest:
                token = rest.pop(0)
                if token == "-C" and rest and normalize_path(rest[0], bindings) == "":
                    rest.pop(0)
                elif token not in _MAKE_TARGET_ENTRYPOINTS:
                    fail(shell_file, line_number)
            scan_command(shlex.join(words), shell_file, line_number, bindings)
        elif name == "git":
            rest = list(args)
            while rest and rest[0].startswith("-"):
                option = rest.pop(0)
                if option == "-C" and rest:
                    rest.pop(0)
                elif option == "-c" and rest and rest[0].lower() in flat_git_settings:
                    rest.pop(0)
                else:
                    fail(shell_file, line_number)
        elif name == "unset":
            scan_command(shlex.join(words), shell_file, line_number, bindings)

    def scan_flat_body(lines: list[str], index: int, shell_file: Path, bindings: dict[str, str | None]) -> int:
        nonlocal parsed_command
        # Definitions are scanned before call time, so inherited ordinary path
        # variables are unknown. Keep only the existing directory anchors.
        local_bindings = {
            name: value
            if name
            in {
                "REPO_ROOT",
                "repo_root",
                "root",
                "CLAUDE_PROJECT_DIR",
                "GROK_WORKSPACE_ROOT",
                "HOOK_DIR",
                "GUARD_DIR",
            }
            else None
            for name, value in bindings.items()
        }
        outer_functions = function_names.copy()
        outer_facts = facts(shell_file)
        try:
            while index < len(lines):
                line_number = index + 1
                line = lines[index].strip()
                parsed_command = line
                index += 1
                if line == ")":
                    return index
                if not line or line.startswith("#"):
                    continue
                if not flat_command.fullmatch(line):
                    fail(shell_file, line_number)
                words = shlex.split(line)
                prefix = 0
                # Shell assignment names must be unquoted, even when their
                # values are quoted. shlex alone loses that distinction.
                if re.match(r"[A-Za-z_][A-Za-z0-9_]*=", line):
                    prefix = 1
                if prefix:
                    name, value = words[0].split("=", 1)
                    if len(words) == 1:
                        if not flat_variable(name):
                            fail(shell_file, line_number)
                        local_bindings[name] = normalize_path(value, local_bindings)
                        continue
                    if not flat_variable(name) and name not in flat_env_prefixes:
                        fail(shell_file, line_number)
                # An env prefix affects the command environment, not expansion
                # of its operands or subsequent commands in this body.
                scan_flat_command(words[prefix:], shell_file, line_number, local_bindings)
            fail(shell_file, len(lines))
        finally:
            function_names.clear()
            function_names.update(outer_functions)
            put_facts(shell_file, outer_facts)
        return index

    def trace_file(shell_file: Path, bindings: dict[str, str | None]) -> None:
        nonlocal probe_setup_line, probe_braces, inert_launcher, passthrough_line
        try:
            fingerprint, payload = _read_source(root, shell_file)
            fingerprints[shell_file] = fingerprint
            resolved = Path(fingerprint[0])
            if resolved in visited:
                return
            if payload is None:
                fail(shell_file, 1)
                return
            lines = payload.decode("utf-8").splitlines()
        except (OSError, UnicodeError):
            fail(shell_file, 1)
            return
        visited.add(resolved)
        current_rel = _relative_path(root, shell_file)
        if current_rel == _PYTHON_LAUNCHER and b"\n_bounded_start() {\n" in payload:
            passthrough_line = supervised_launcher_forwarding_line(shell_file, payload)
            return
        current_dir = current_rel.rsplit("/", 1)[0] if current_rel and "/" in current_rel else ""
        bindings.setdefault("HOOK_DIR", current_dir)
        put_facts(shell_file, (False, False))
        cwd_flow[shell_file] = []
        shell_scopes[shell_file] = []
        source_lines[shell_file] = lines
        if current_dir.endswith("/git"):
            bindings.setdefault("GUARD_DIR", "scripts/hooks")
        function_names.update(
            match.group(1) or match.group(2) for line in lines if (match := brace_header.fullmatch(line.strip()))
        )
        function_names.update(match.group(1) for line in lines if (match := subshell_header.fullmatch(line.strip())))
        defined_functions.update(
            match.group(1) or match.group(2)
            for line in lines
            if (
                match := re.match(
                    r"\s*(?:function\s+([A-Za-z_][A-Za-z0-9_]*)|([A-Za-z_][A-Za-z0-9_]*)\s*\(\s*\))", line
                )
            )
        )
        if current_rel == _PYTHON_LAUNCHER:
            executable_lines = [line.strip() for line in lines if line.strip() and not line.lstrip().startswith("#")]
            # A bare exec with an unset interpreter has no executable
            # candidate. Still trace its literal configured script.
            inert_launcher = executable_lines == [_LAUNCHER_EXEC] and not os.environ.get("_chosen")
            declared = [
                match.group(1) or match.group(2) for line in lines if (match := brace_header.fullmatch(line.strip()))
            ]
            if len(declared) != len(set(declared)) or set(declared) & {
                "cd",
                "command",
                "exec",
                "read",
                "set",
                "shift",
                "pwd",
            }:
                fail(shell_file, 1)
        case_patterns: list[bool] = []
        case_flow = launcher_cases if current_rel == _PYTHON_LAUNCHER else []
        saved_scopes: list[tuple[CwdFacts, list[Branch], dict[str, str | None]]] = []
        braces: list[CwdFacts | None] = []

        def enter_scope(name: str, *, function: bool) -> None:
            nonlocal bindings
            saved_scopes.append((facts(shell_file), cwd_flow[shell_file], bindings))
            cwd_flow[shell_file] = []
            shell_scopes[shell_file].append(name)
            if function:
                bindings = bindings.copy()
                put_facts(shell_file, (False, False))

        def leave_scope() -> None:
            nonlocal bindings
            saved_facts, cwd_flow[shell_file], bindings = saved_scopes.pop()
            put_facts(shell_file, saved_facts)
            shell_scopes[shell_file].pop()

        index = 0
        while index < len(lines):
            original = lines[index]
            line_number = index + 1
            line = original.strip()
            index += 1
            if not line or line.startswith("#"):
                continue
            if current_rel == _PYTHON_LAUNCHER and re.search(r"\$\{[A-Za-z_][A-Za-z0-9_]*:?=", line):
                fail(shell_file, line_number)
            if match := brace_header.fullmatch(line):
                enter_scope(match.group(1) or match.group(2), function=True)
                braces.append(None)
                if current_rel != _PYTHON_LAUNCHER or line != "_probe_viable() {":
                    continue
            if current_rel == _PYTHON_LAUNCHER and line == "_probe_viable() {":
                if (
                    probe_setup_line
                    or [item.strip() for item in lines[index : index + 2]] != ["_interp=$1", "shift"]
                    or defined_functions & {"umask", "command", "mkdir", "rmdir"}
                ):
                    fail(shell_file, line_number)
                probe_setup_line = line_number + 1
                probe_braces = 1
                continue
            if current_rel == _PYTHON_LAUNCHER and probe_braces and re.match(r"(?:for|case)\b", line):
                fail(shell_file, line_number)
            if subshell_header.fullmatch(line):
                index = scan_flat_body(lines, index, shell_file, bindings)
                continue
            if line.endswith("\\"):
                start_line = line_number
                continued = line[:-1]
                while index < len(lines):
                    next_line = lines[index].strip()
                    index += 1
                    if next_line.endswith("\\"):
                        continued += " " + next_line[:-1]
                    else:
                        continued += " " + next_line
                        break
                line = continued
                line_number = start_line
            if line.endswith("=$(") or line == "$ (":
                # The contents are scanned as shell below, including any
                # Python heredoc body; the surrounding command substitution
                # itself only captures command output.
                enter_scope("<subshell>", function=False)
                continue
            if line == "(":
                enter_scope("<subshell>", function=False)
                continue
            if line.startswith("(") and not case_patterns:
                group = re.fullmatch(r"\(\s*(.+?)\s*\)(?:\s*&)?", line)
                if group is not None:
                    enter_scope("<subshell>", function=False)
                    scan_sequence(group.group(1), shell_file, line_number, bindings)
                    leave_scope()
                    continue
            if line.startswith(")"):
                if shell_scopes[shell_file][-1:] == ["<subshell>"]:
                    leave_scope()
                tail = line[1:].strip()
                if tail == "&":
                    continue
                if tail:
                    scan_sequence(tail, shell_file, line_number, bindings)
                continue
            _, quote = _split_shell_commands(line, case_arms=True)
            while quote:
                if index == len(lines):
                    fail(shell_file, line_number)
                line += "\n" + lines[index]
                index += 1
                _, quote = _split_shell_commands(line, case_arms=True)
            heredoc = re.search(r"<<-?\s*(['\"]?)([A-Za-z_][A-Za-z0-9_]*)\1", line)
            if heredoc:
                delimiter = heredoc.group(2)
                body: list[str] = []
                while index < len(lines):
                    candidate = lines[index]
                    index += 1
                    if candidate.strip() == delimiter:
                        break
                    body.append(candidate)
                else:
                    fail(shell_file, line_number)
                try:
                    words = shlex.split(scan_substitutions(line, shell_file, line_number, bindings), comments=True)
                except ValueError:
                    fail(shell_file, line_number)
                    continue
                if any(word in {"python", "python3"} for word in words) and "-" in words:
                    # Unquoted heredocs can interpolate shell data into Python;
                    # those expansions are not a static source and degrade.
                    if not heredoc.group(1) and any("$" in item or "`" in item for item in body):
                        fail(shell_file, line_number)
                    python_source = "\n".join(body) + "\n"
                    inline.append((shell_file, python_source, ()))
                    try:
                        tree = ast.parse(python_source)
                    except SyntaxError:
                        fail(shell_file, line_number)
                    for node in ast.walk(tree):
                        if isinstance(node, ast.Import):
                            imports = [alias.name for alias in node.names]
                        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                            imports = [node.module]
                        else:
                            continue
                        for module_name in imports:
                            local = root / "scripts/hooks" / (module_name.replace(".", "/") + ".py")
                            if local.is_file() and local not in targets:
                                targets.append(local)
                                edges.append((shell_file, local))
                scan_sequence(line, shell_file, line_number, bindings)
                continue
            if line == "}" and braces:
                scan_command(line, shell_file, line_number, bindings)
                restore = braces.pop()
                if restore is None:
                    leave_scope()
                else:
                    put_facts(shell_file, meet([restore, facts(shell_file)]) or restore)
                continue
            if line == "{" or line.endswith("|| {") or line.endswith("&& {"):
                braces.append(facts(shell_file))
            if line in {"do", "return"}:
                continue
            if re.match(r"(?:for|select)\s+.+\s+in\s+.+;?\s+do$", line):
                if current_rel == _PYTHON_LAUNCHER and line.split()[1] in _LAUNCHER_WRITERS:
                    if (
                        shell_scopes[shell_file] != ["_consider_uv_tools"]
                        or line != 'for _tool_python in "$1"/workbay*/bin/python; do'
                    ):
                        fail(shell_file, line_number)
                cwd_flow[shell_file].append(Branch("loop", facts(shell_file), []))
                put_facts(shell_file, (False, False))
                continue
            if match := case_header.match(line):
                scan_substitutions(match.group(1), shell_file, line_number, bindings)
                case_patterns.append(True)
                case_flow.append(Branch("case", facts(shell_file), [], case_selector=match.group(1)))
                line = line[match.end() :]
            arms = _split_shell_commands(line, case_arms=True)[0] if case_patterns else [line]
            for arm_index, arm in enumerate(arms):
                command_line = arm.strip()
                if arm_index and case_patterns:
                    if not case_patterns[-1]:
                        case_flow[-1].exits.append(facts(shell_file))
                    case_patterns[-1] = True
                    case_flow[-1].case_label = ""
                    put_facts(shell_file, case_flow[-1].entry)
                if command_line == "esac" and case_patterns:
                    branch = case_flow.pop()
                    if not case_patterns[-1]:
                        branch.exits.append(facts(shell_file))
                    result = meet(branch.exits + ([] if branch.exhaustive else [branch.entry]))
                    put_facts(shell_file, result or (False, False))
                    case_patterns.pop()
                    continue
                if not command_line:
                    continue
                if case_patterns and case_patterns[-1]:
                    label = case_arm.match(command_line)
                    if label is None:
                        fail(shell_file, line_number)
                        return
                    scan_substitutions(label.group(), shell_file, line_number, bindings)
                    if label.group().strip() in {"*)", "(*)"}:
                        case_flow[-1].exhaustive = True
                    case_patterns[-1] = False
                    case_flow[-1].case_label = label.group()
                    command_line = command_line[label.end() :]
                scan_sequence(command_line, shell_file, line_number, bindings)
        if case_patterns:
            fail(shell_file, len(lines))

    initial: dict[str, str | None] = {}
    relative = _relative_path(root, path)
    if relative and "/" in relative:
        initial["HOOK_DIR"] = relative.rsplit("/", 1)[0]
        if initial["HOOK_DIR"].endswith("/git"):
            initial["GUARD_DIR"] = "scripts/hooks"
    trace_file(path, initial)
    for name, shell_file, line_number in flat_commands_used:
        if name in defined_functions:
            parsed_command = name
            fail(shell_file, line_number)
    if passthrough is not None:
        pass_results.append((passthrough_line, inert_launcher))
    if passthrough_line is not None and python_targets:
        fail(path, passthrough_line)
    return targets


def _file_anchored_path(node: ast.AST, anchors: dict[str, str]) -> bool:
    """Accept only Path(__file__) with optional resolve()/parent chains."""
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "Path":
        return (
            "Path" in anchors
            and not node.keywords
            and len(node.args) == 1
            and isinstance(node.args[0], ast.Name)
            and node.args[0].id == "__file__"
            and "__file__" in anchors
        )
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "resolve":
        return not node.args and not node.keywords and _file_anchored_path(node.func.value, anchors)
    if isinstance(node, ast.Attribute) and node.attr == "parent":
        return _file_anchored_path(node.value, anchors)
    return False


def _scope_for(node: ast.AST, parents: dict[ast.AST, ast.AST], tree: ast.Module) -> ast.AST:
    current = node
    while current in parents:
        current = parents[current]
        if isinstance(current, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            return current
    return tree


def _binding_names(node: ast.AST) -> tuple[str, ...]:
    """Names changed or declared by a single node, including binding forms without Name nodes."""
    if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
        return (node.id,)
    if isinstance(node, ast.arg):
        return (node.arg,)
    if isinstance(node, (ast.Global, ast.Nonlocal)):
        return tuple(node.names)
    if isinstance(node, (ast.Import, ast.ImportFrom)):
        return tuple(alias.asname or alias.name.split(".")[0] for alias in node.names)
    if (
        isinstance(
            node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.ExceptHandler, ast.MatchAs, ast.MatchStar)
        )
        and node.name is not None
    ):
        return (node.name,)
    if isinstance(node, ast.MatchMapping) and node.rest is not None:
        return (node.rest,)
    return ()


class _AstIndex:
    """Read-only module facts shared across launch contexts."""

    def __init__(self, tree: ast.Module) -> None:
        self.parents: dict[ast.AST, ast.AST] = {}
        self.enter: dict[ast.AST, int] = {}
        self.exit: dict[ast.AST, int] = {}
        self.scope_of: dict[ast.AST, ast.AST] = {}
        self.lexical_owner: dict[ast.AST, ast.AST] = {}
        scopes = (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
        lexical = (*scopes, ast.Lambda, ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)
        # Bucket DFS visits by depth to retain ast.walk order for callers and bindings.
        levels: list[list[tuple[ast.AST, ast.AST | None]]] = []
        stack: list[tuple[ast.AST, ast.AST | None, int]] = [(tree, None, 0)]
        clock = 0
        while stack:
            node, parent, depth = stack.pop()
            clock += 1
            if depth == -1:
                self.exit[node] = clock
                continue
            self.enter[node] = clock
            if depth == len(levels):
                levels.append([])
            levels[depth].append((node, parent))
            stack.append((node, parent, -1))
            for child in reversed(list(ast.iter_child_nodes(node))):
                stack.append((child, node, depth + 1))

        self.nodes = tuple(node for level in levels for node, _ in level)
        self.bindings_by_name: dict[str, list[ast.AST]] = {}
        self.bindings: dict[ast.AST, dict[str, list[ast.AST]]] = {}
        self.names_by_id: dict[str, list[ast.Name]] = {}
        self.reads: dict[str, list[ast.Name]] = {}
        self.imports: list[ast.Import | ast.ImportFrom] = []
        self.calls: list[ast.Call] = []
        self.attributes: list[ast.Attribute] = []
        self.written_attributes: set[str] = set()
        # Python shares operator and context nodes. As in ast.walk, the last
        # breadth-first occurrence determines their parent and enclosing scopes.
        for node, parent in chain.from_iterable(levels):
            if parent is None:
                self.scope_of[node] = self.lexical_owner[node] = tree
            else:
                self.parents[node] = parent
                self.scope_of[node] = parent if isinstance(parent, scopes) else self.scope_of[parent]
                self.lexical_owner[node] = parent if isinstance(parent, lexical) else self.lexical_owner[parent]
            for name in _binding_names(node):
                self.bindings_by_name.setdefault(name, []).append(node)
                self.bindings.setdefault(self.lexical_owner[node], {}).setdefault(name, []).append(node)
            if isinstance(node, ast.Name):
                self.names_by_id.setdefault(node.id, []).append(node)
                if isinstance(node.ctx, ast.Load):
                    self.reads.setdefault(node.id, []).append(node)
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                self.imports.append(node)
            elif isinstance(node, ast.Call):
                self.calls.append(node)
            elif isinstance(node, ast.Attribute):
                self.attributes.append(node)
                if isinstance(node.ctx, (ast.Store, ast.Del)):
                    self.written_attributes.add(node.attr)
        self.stores = {name: len(nodes) for name, nodes in self.bindings_by_name.items()}

    def is_within(self, node: ast.AST, ancestor: ast.AST) -> bool:
        return self.enter[ancestor] <= self.enter[node] <= self.exit[ancestor]


@lru_cache(maxsize=512)
def _parse_indexed(source_sha256: str | None, source: str) -> tuple[ast.Module, _AstIndex]:
    tree = ast.parse(source)
    return tree, _AstIndex(tree)


def _scope_write_count(scope: ast.AST, name: str) -> int:
    """Count bindings in one scope without attributing nested scopes to it."""
    pending = list(reversed(list(getattr(scope, "body", ()))))
    count = 0
    while pending:
        node = pending.pop()
        count += _binding_names(node).count(name)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            continue
        pending.extend(reversed(list(ast.iter_child_nodes(node))))
    return count


def _scope_file_anchor(name: str, scope: ast.AST, anchors: dict[str, str]) -> str | None:
    """Resolve one un-rebound local assigned directly from Path(__file__)."""
    if _scope_write_count(scope, name) != 1 or not hasattr(scope, "body"):
        return None
    values: list[ast.AST] = []
    for statement in scope.body:
        if isinstance(statement, ast.Assign) and len(statement.targets) == 1:
            target = statement.targets[0]
            if isinstance(target, ast.Name) and target.id == name:
                values.append(statement.value)
        elif isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
            if statement.target.id == name and statement.value is not None:
                values.append(statement.value)
    if len(values) != 1 or not _file_anchored_path(values[0], anchors):
        return None
    return _literal_path(values[0], {}, anchors)


def _scope_literal_path(name: str, scope: ast.AST, bindings: dict[str, str], anchors: dict[str, str]) -> str | None:
    """Resolve one single-assignment local path expression within its scope."""
    if _scope_write_count(scope, name) != 1 or not hasattr(scope, "body"):
        return None
    values: list[ast.AST] = []
    pending = list(reversed(list(getattr(scope, "body", ()))))
    while pending:
        node = pending.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            continue
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name) and target.id == name:
                values.append(node.value)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.target.id == name and node.value is not None:
                values.append(node.value)
        pending.extend(reversed(list(ast.iter_child_nodes(node))))
    if len(values) != 1:
        return None
    return _literal_path(values[0], bindings, anchors)


def _ancestor_search_bases(anchor: str, root: Path) -> tuple[list[Path], bool] | None:
    """Return file ancestors through repo root and whether higher ones were clipped."""
    path = Path(anchor)
    repository = root.resolve()
    try:
        path.relative_to(repository)
    except ValueError:
        return None
    ancestors = list(path.parents)
    try:
        root_index = ancestors.index(repository)
    except ValueError:
        return None
    return ancestors[: root_index + 1], root_index + 1 < len(ancestors)


def _loop_join_segments(node: ast.AST, loop_name: str) -> tuple[str, ...] | None:
    """Recognize a loop path joined only with constant string segments."""
    if isinstance(node, ast.Name):
        return () if node.id == loop_name else None
    if (
        isinstance(node, ast.BinOp)
        and isinstance(node.op, ast.Div)
        and isinstance(node.right, ast.Constant)
        and type(node.right.value) is str
    ):
        left = _loop_join_segments(node.left, loop_name)
        return left + (node.right.value,) if left is not None else None
    return None


def _loop_body_nodes(loop: ast.For) -> list[ast.AST]:
    """Walk one loop body without crossing nested scopes or loops."""
    found: list[ast.AST] = []
    pending = list(reversed(loop.body))
    while pending:
        node = pending.pop()
        if isinstance(
            node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda, ast.For, ast.AsyncFor, ast.While)
        ):
            continue
        found.append(node)
        pending.extend(reversed(list(ast.iter_child_nodes(node))))
    return found


def _dynamic_load_argument(node: ast.Call, name: str) -> ast.AST | None:
    position = 1 if name == "spec_from_file_location" else 0
    keyword_name = {
        "spec_from_file_location": "location",
        "run_path": "path_name",
        "run_module": "mod_name",
        "import_module": "name",
        "__import__": "name",
    }[name]
    return (
        node.args[position]
        if len(node.args) > position
        else next((keyword.value for keyword in node.keywords if keyword.arg == keyword_name), None)
    )


def _literal_module_name(node: ast.AST | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        if all(part.isidentifier() for part in node.value.split(".")):
            return node.value
    return None


def _attribute_parts(node: ast.AST) -> tuple[str, ...]:
    attributes = []
    while isinstance(node, ast.Attribute):
        attributes.append(node.attr)
        node = node.value
    if not isinstance(node, ast.Name):
        return ()
    return (node.id, *reversed(attributes))


def _module_loader_argument(node: ast.Call, name: str) -> ast.AST | None:
    if len(node.args) + len(node.keywords) != 1:
        return None
    return _dynamic_load_argument(node, name)


def _module_loader_calls(
    tree: ast.Module,
    parents: dict[ast.AST, ast.AST],
    stores: dict[str, int],
    *,
    reject_escapes: bool = False,
    index: _AstIndex | None = None,
) -> dict[ast.Call, str | None]:
    """Identify module loader calls and name their loader only for proven bindings."""
    modules: dict[tuple[str, str], set[ast.AST]] = {}
    functions: dict[str, dict[str, set[ast.AST]]] = {}
    index = index or _AstIndex(tree)
    written_attributes = index.written_attributes
    for node in index.imports:
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".")[0]
                if top in _MODULE_LOADERS and (alias.name == top or alias.asname is None):
                    modules.setdefault((alias.asname or top, _MODULE_LOADERS[top]), set()).add(node)
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module in _MODULE_LOADERS:
            for alias in node.names:
                if alias.name == _MODULE_LOADERS[node.module]:
                    functions.setdefault(alias.asname or alias.name, {}).setdefault(alias.name, set()).add(node)

    loader_names = set(_MODULE_LOADERS.values())
    module_names = {name for name, _ in modules}
    calls = {}
    if reject_escapes:
        for node in chain(index.attributes, chain.from_iterable(index.names_by_id.values())):
            parent = parents.get(node)
            loader_value = (
                isinstance(node, ast.Name)
                and (node.id in functions or node.id == "__import__")
                or isinstance(node, ast.Attribute)
                and node.attr in loader_names
            )
            if loader_value and (not isinstance(parent, ast.Call) or parent.func is not node):
                raise ValueError("dynamic_hook_load_unparsed")
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and node.id in module_names:
                if not isinstance(parent, ast.Attribute) or parent.value is not node:
                    raise ValueError("dynamic_hook_load_unparsed")
    for node in index.calls:
        parts = _attribute_parts(node.func)
        if isinstance(node.func, ast.Attribute) and node.func.attr in loader_names:
            loader = node.func.attr
            declarations = modules.get((parts[0], loader), set()) if len(parts) == 2 else set()
        elif len(parts) == 1 and (parts[0] in functions or parts[0] in loader_names):
            imported = functions.get(parts[0], {})
            if len(imported) > 1:
                calls[node] = None
                continue
            loader, declarations = next(iter(imported.items()), (parts[0], set()))
        else:
            continue
        calls[node] = None
        if loader in written_attributes:
            continue
        if parts == ("__import__",) and "__import__" not in stores and "__builtins__" not in stores:
            calls[node] = "__import__"
        elif declarations and stores.get(parts[0]) == len(declarations):
            child: ast.AST = node
            while child in parents:
                owner = parents[child]
                body = getattr(owner, "body", ())
                if isinstance(owner, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef)) and child in body:
                    if any(declaration in declarations for declaration in body[: body.index(child)]):
                        calls[node] = loader
                        break
                child = owner
    return calls


def _local_helper_callers(
    helper: ast.FunctionDef, tree: ast.Module, parents: dict[ast.AST, ast.AST], *, index: _AstIndex | None = None
) -> list[ast.Call] | None:
    """Return the complete call sites of an unescaped, single-binding local helper."""
    if helper.decorator_list:
        return None
    index = index or _AstIndex(tree)
    enclosing = index.scope_of[helper]
    if not isinstance(enclosing, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef)):
        return None
    scope = enclosing
    while scope is not tree:
        if isinstance(scope, ast.ClassDef):
            return None
        scope = index.scope_of[scope]

    callers: list[ast.Call] = []
    for binding in index.bindings_by_name.get(helper.name, ()):
        if binding is not helper and binding is not enclosing and index.is_within(binding, enclosing):
            return None
    for node in index.names_by_id.get(helper.name, ()):
        if not index.is_within(node, enclosing):
            continue
        caller = parents[node]
        if (
            not isinstance(caller, ast.Call)
            or caller.func is not node
            or not isinstance(enclosing, ast.Module)
            and index.scope_of[caller] is not enclosing
            or any(isinstance(arg, ast.Starred) for arg in caller.args)
            or any(keyword.arg is None for keyword in caller.keywords)
        ):
            return None
        callers.append(caller)
    return callers


def _literal_call_bindings(helper: ast.FunctionDef, caller: ast.Call) -> dict[str, str]:
    """Resolve unchanged helper parameters to the string values at this call."""
    signature = helper.args
    positional = signature.posonlyargs + signature.args
    parameters = positional + signature.kwonlyargs
    defaults = dict(
        zip([arg.arg for arg in positional][len(positional) - len(signature.defaults) :], signature.defaults)
    )
    defaults.update(zip((arg.arg for arg in signature.kwonlyargs), signature.kw_defaults, strict=True))
    writes = {name for node in ast.walk(helper) if node not in parameters for name in _binding_names(node)}
    literals = {}
    for index, parameter in enumerate(parameters):
        name = parameter.arg
        default = defaults.get(name)
        if (
            name in writes
            or default is not None
            and not (isinstance(default, ast.Constant) and isinstance(default.value, str))
        ):
            continue
        values = [keyword.value for keyword in caller.keywords if keyword.arg == name]
        if values and index < len(signature.posonlyargs):
            continue
        if index < min(len(positional), len(caller.args)):
            values.append(caller.args[index])
        if len(values) <= 1:
            value = values[0] if values else default
            if isinstance(value, ast.Constant) and isinstance(value.value, str):
                literals[name] = value.value
    return literals


def _local_helper_imports(
    name: str, call: ast.Call, tree: ast.Module, parents: dict[ast.AST, ast.AST], *, index: _AstIndex | None = None
) -> set[str] | None:
    """Resolve a loader parameter from every direct call of its local helper."""
    helper = _scope_for(call, parents, tree)
    if not isinstance(helper, ast.FunctionDef) or not isinstance(
        _scope_for(helper, parents, tree), (ast.FunctionDef, ast.AsyncFunctionDef)
    ):
        return None
    # Defaults and annotations are evaluated in a scope outside the body.
    statement: ast.AST = call
    while parents[statement] is not helper:
        statement = parents[statement]
    if statement not in helper.body or not (callers := _local_helper_callers(helper, tree, parents, index=index)):
        return None

    modules: set[str] = set()
    for caller in callers:
        module = _literal_call_bindings(helper, caller).get(name)
        if module is None or not all(part.isidentifier() for part in module.split(".")):
            return None
        modules.add(module)
    return modules


def _literal_dispatch_modules(
    argument: ast.Name,
    call: ast.Call,
    tree: ast.Module,
    parents: dict[ast.AST, ast.AST],
    stores: dict[str, int],
    *,
    verb: str | None = None,
) -> set[str] | None:
    """Resolve a positional unpack from an immutable, literal dispatch table."""
    scope = _scope_for(call, parents, tree)
    if not isinstance(scope, ast.FunctionDef) or stores.get(argument.id) != 1:
        return None
    for statement in scope.body:
        if not isinstance(statement, ast.Assign) or len(statement.targets) != 1:
            continue
        target = statement.targets[0]
        if not isinstance(target, ast.Tuple) or not isinstance(statement.value, ast.Name):
            continue
        for index, item in enumerate(target.elts):
            if isinstance(item, ast.Name) and item.id == argument.id:
                break
        else:
            continue
        key = statement.value.id
        if stores.get(key) != 1:
            return None
        lookup = next(
            (
                stmt.value
                for stmt in scope.body
                if isinstance(stmt, ast.Assign)
                and len(stmt.targets) == 1
                and isinstance(stmt.targets[0], ast.Name)
                and stmt.targets[0].id == key
            ),
            None,
        )
        if not isinstance(lookup, ast.Call) or not isinstance(lookup.func, ast.Attribute):
            return None
        table = lookup.func.value
        if lookup.func.attr != "get" or not isinstance(table, ast.Name) or stores.get(table.id) != 1:
            return None
        if len(lookup.args) != 1 or lookup.keywords:
            return None
        if verb is not None:
            selector = lookup.args[0]
            if (
                not isinstance(selector, ast.Name)
                or _scope_write_count(scope, selector.id) != 1
                or not any(
                    isinstance(stmt, ast.Assign)
                    and len(stmt.targets) == 1
                    and isinstance(stmt.targets[0], ast.Name)
                    and stmt.targets[0].id == selector.id
                    and ast.unparse(stmt.value) == "argv[0]"
                    for stmt in scope.body
                )
            ):
                return None
        definition = next(
            (
                stmt.value
                for stmt in tree.body
                if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.target.id == table.id
            ),
            None,
        )
        if not isinstance(definition, ast.Dict):
            return None
        for reference in ast.walk(tree):
            if (
                not isinstance(reference, ast.Name)
                or reference.id != table.id
                or not isinstance(reference.ctx, ast.Load)
            ):
                continue
            parent = parents.get(reference)
            if reference is not table and not (
                isinstance(parent, ast.Starred) and isinstance(parents.get(parent), ast.Tuple)
            ):
                return None
        modules: set[str] = set()
        for key_node, value in zip(definition.keys, definition.values, strict=True):
            if not isinstance(key_node, ast.Constant) or not isinstance(key_node.value, str):
                return None
            if not isinstance(value, ast.Tuple) or len(value.elts) != len(target.elts):
                return None
            module = _literal_module_name(value.elts[index])
            if module is None or not all(isinstance(element, ast.Constant) for element in value.elts):
                return None
            if verb is None or key_node.value == verb:
                modules.add(module)
        return modules
    return None


def _run_guard_sibling_targets(
    tree: ast.Module, node: ast.Call, root: Path, parents: dict[ast.AST, ast.AST]
) -> set[Path] | None:
    """Resolve _run_guard's finite helper-name loader from its literal callsites."""
    scope = _scope_for(node, parents, tree)
    if not isinstance(scope, ast.FunctionDef) or scope.name != "_load_sibling_module":
        return None
    if len(node.args) < 2 or not isinstance(node.args[1], ast.Name) or node.args[1].id != "path":
        return None
    path_values: list[ast.AST] = []
    for statement in scope.body:
        if isinstance(statement, ast.Assign) and len(statement.targets) == 1:
            target = statement.targets[0]
            if isinstance(target, ast.Name) and target.id == "path":
                path_values.append(statement.value)
    if len(path_values) != 1:
        return None
    expression = path_values[0]
    if (
        not isinstance(expression, ast.BinOp)
        or not isinstance(expression.op, ast.Div)
        or not isinstance(expression.left, ast.Name)
        or expression.left.id != "_HOOKS_DIR"
        or not isinstance(expression.right, ast.JoinedStr)
    ):
        return None
    pieces = expression.right.values
    if (
        len(pieces) != 2
        or not isinstance(pieces[0], ast.FormattedValue)
        or not isinstance(pieces[0].value, ast.Name)
        or pieces[0].value.id != "name"
        or not isinstance(pieces[1], ast.Constant)
        or pieces[1].value != ".py"
    ):
        return None

    names: set[str] = set()
    for candidate in ast.walk(tree):
        if not isinstance(candidate, ast.Call) or not isinstance(candidate.func, ast.Name):
            continue
        if candidate.func.id != "_load_sibling_module":
            continue
        if (
            not candidate.args
            or not isinstance(candidate.args[0], ast.Constant)
            or not isinstance(candidate.args[0].value, str)
        ):
            return None
        names.add(candidate.args[0].value)
    targets = {root / "scripts/hooks" / f"{name}.py" for name in names}
    return targets if names and all(path.is_file() for path in targets) else None


def _remote_cli_guard_sibling_targets(
    root: Path,
    source: Path,
    source_sha256: str | None,
    *,
    file_bindings_opaque: bool,
) -> set[Path] | None:
    """Resolve the two sibling loads from the reviewed guard source."""
    if (
        file_bindings_opaque
        or source_sha256 != _REMOTE_CLI_GUARD_SHA256
        or _relative_path(root, source) != _REMOTE_CLI_GUARD
    ):
        return None
    directory = (root / _REMOTE_CLI_GUARD).parent
    targets = {directory / filename for filename in _REMOTE_CLI_GUARD_SIBLINGS}
    if all(
        target.is_file() and not target.is_symlink() and _relative_path(root, target) is not None for target in targets
    ):
        return targets
    return None


def _declared_generator_target(
    tree: ast.Module, node: ast.Call, root: Path, source: Path, parents: dict[ast.AST, ast.AST]
) -> Path | None:
    """Resolve the Make-declared payload script loaded by overlay_tooling._generator."""
    if _relative_path(root, source) != "packages/workbay-system/workbay_system/overlay_tooling/_generator.py":
        return None
    scope = _scope_for(node, parents, tree)
    if not isinstance(scope, ast.FunctionDef) or scope.name != "main":
        return None
    if len(node.args) < 2 or not isinstance(node.args[1], ast.Name) or node.args[1].id != "path":
        return None
    path_values = [
        statement.value
        for statement in scope.body
        if isinstance(statement, ast.Assign)
        and len(statement.targets) == 1
        and isinstance(statement.targets[0], ast.Name)
        and statement.targets[0].id == "path"
    ]
    if (
        len(path_values) != 1
        or not isinstance(path_values[0], ast.Call)
        or not isinstance(path_values[0].func, ast.Name)
        or path_values[0].func.id != "_generator_script"
        or path_values[0].args
        or path_values[0].keywords
    ):
        return None
    generator = next(
        (child for child in tree.body if isinstance(child, ast.FunctionDef) and child.name == "_generator_script"),
        None,
    )
    if (
        generator is None
        or generator.args.args
        or generator.args.kwonlyargs
        or generator.args.vararg
        or generator.args.kwarg
    ):
        return None
    returns = [child for child in ast.walk(generator) if isinstance(child, ast.Return) and child.value is not None]
    if len(returns) != 1:
        return None
    expression = returns[0].value
    suffix: list[str] = []
    while isinstance(expression, ast.BinOp) and isinstance(expression.op, ast.Div):
        if not isinstance(expression.right, ast.Constant) or not isinstance(expression.right.value, str):
            return None
        suffix.append(expression.right.value)
        expression = expression.left
    if not isinstance(expression, ast.Name) or expression.id != "PACKAGE_ROOT":
        return None
    suffix.reverse()
    if suffix != ["workbay_system", "payload", "scripts", "generate_agent_workflows.py"]:
        return None
    imports_package_root = any(
        isinstance(child, ast.ImportFrom)
        and child.module == "workbay_system.overlay_tooling._paths"
        and any(alias.name == "PACKAGE_ROOT" and alias.asname in {None, "PACKAGE_ROOT"} for alias in child.names)
        for child in tree.body
    )
    if not imports_package_root:
        return None
    package_root = root / "packages/workbay-system"
    target = package_root.joinpath(*suffix)
    target_rel = _relative_path(root, target)
    declared = _MAKE_TARGET_ENTRYPOINTS.get("generate-agent-workflows", frozenset())
    return target if target_rel in declared and target.is_file() else None


def _finite_expression_paths(
    node: ast.AST,
    bindings: dict[str, str | set[str]],
    anchors: dict[str, str],
    literal_maps: dict[str, dict[str, str]],
) -> set[str] | None:
    """Evaluate bounded literal path expressions and finite dictionary values."""
    fixed_bindings = {key: value for key, value in bindings.items() if isinstance(value, str)}
    literal = _literal_path(node, fixed_bindings, anchors)
    if literal is not None:
        return {literal}
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return {node.value}
    if isinstance(node, ast.Name):
        value = bindings.get(node.id)
        if isinstance(value, str):
            return {value}
        return set(value) if isinstance(value, set) else None
    if isinstance(node, ast.Subscript) and isinstance(node.value, ast.Name):
        mapping = literal_maps.get(node.value.id)
        if mapping is None:
            return None
        if isinstance(node.slice, ast.Constant) and isinstance(node.slice.value, str):
            value = mapping.get(node.slice.value)
            return {value} if value is not None else None
        return set(mapping.values()) if mapping else None
    if isinstance(node, ast.BinOp) and isinstance(node.op, (ast.Div, ast.Add)):
        left = _finite_expression_paths(node.left, bindings, anchors, literal_maps)
        right = _finite_expression_paths(node.right, bindings, anchors, literal_maps)
        if left is None or right is None:
            return None
        if isinstance(node.op, ast.Div):
            return {str(Path(parent) / child) for parent in left for child in right}
        return {parent + child for parent in left for child in right}
    if isinstance(node, ast.Call) and not node.keywords:
        if isinstance(node.func, ast.Name) and node.func.id in {"str", "Path"} and len(node.args) == 1:
            return _finite_expression_paths(node.args[0], bindings, anchors, literal_maps)
        if isinstance(node.func, ast.Attribute) and node.func.attr == "resolve" and not node.args:
            values = _finite_expression_paths(node.func.value, bindings, anchors, literal_maps)
            return {str(Path(value).resolve()) for value in values} if values is not None else None
    return None


def _scope_finite_paths(
    name: str,
    scope: ast.AST,
    bindings: dict[str, str],
    anchors: dict[str, str],
    literal_maps: dict[str, dict[str, str]],
) -> set[str] | None:
    """Resolve a single-write local path from a finite literal dictionary."""
    if not isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)) or _scope_write_count(scope, name) != 1:
        return None
    local_values: dict[str, str | set[str]] = dict(bindings)
    assignments: list[tuple[str, ast.AST]] = []
    pending = list(reversed(scope.body))
    while pending:
        node = pending.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Lambda)):
            continue
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            assignments.append((node.targets[0].id, node.value))
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            assignments.append((node.target.id, node.value))
        pending.extend(reversed(list(ast.iter_child_nodes(node))))
    for _ in range(max(1, len(assignments))):
        changed = False
        for target, expression in assignments:
            if _scope_write_count(scope, target) != 1:
                continue
            value = _finite_expression_paths(expression, local_values, anchors, literal_maps)
            if value is not None and local_values.get(target) != value:
                local_values[target] = value
                changed = True
        if not changed:
            break
    value = local_values.get(name)
    if isinstance(value, str):
        return {value}
    return set(value) if isinstance(value, set) else None


def _reflective_attribute_is_data(node: ast.Attribute, parents: dict[ast.AST, ast.AST]) -> bool:
    """Exempt only un-rebound method fields and attributes consumed as booleans."""
    if isinstance(node.ctx, (ast.Store, ast.Del)):
        if not isinstance(node.value, ast.Name) or node.value.id != "self":
            return False
        scope: ast.AST = node
        while scope in parents:
            scope = parents[scope]
            if isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
                break
        if not isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return False
        if not isinstance(parents.get(scope), ast.ClassDef):
            return False
        positional = scope.args.posonlyargs + scope.args.args
        if not positional or positional[0].arg != "self":
            return False
        # Include every binding form, even in nested code: uncertainty about
        # the receiver must retain the module's opaque classification.
        for child in ast.walk(scope):
            if isinstance(child, ast.Name) and child.id == "self" and isinstance(child.ctx, (ast.Store, ast.Del)):
                return False
            if isinstance(child, ast.arg) and child is not positional[0] and child.arg == "self":
                return False
            if (
                child is not scope
                and isinstance(
                    child,
                    (
                        ast.FunctionDef,
                        ast.AsyncFunctionDef,
                        ast.ClassDef,
                        ast.ExceptHandler,
                        ast.MatchAs,
                        ast.MatchStar,
                    ),
                )
                and child.name == "self"
            ):
                return False
            if isinstance(child, ast.alias) and (child.asname or child.name.split(".")[0]) == "self":
                return False
            if isinstance(child, (ast.Global, ast.Nonlocal)) and "self" in child.names:
                return False
            if isinstance(child, ast.MatchMapping) and child.rest == "self":
                return False
        return True
    if isinstance(node.ctx, ast.Load):
        current: ast.AST = node
        parent = parents.get(current)
        while isinstance(parent, ast.BoolOp):
            current = parent
            parent = parents.get(current)
        return (isinstance(parent, (ast.If, ast.While, ast.IfExp, ast.Assert)) and parent.test is current) or (
            isinstance(parent, ast.UnaryOp) and isinstance(parent.op, ast.Not) and parent.operand is current
        )
    return False


def _dynamic_loads(
    tree: ast.Module,
    root: Path,
    local: set[Path],
    unresolved: set[str],
    source: Path,
    reachable: set[Path],
    notes: set[str],
    *,
    index: _AstIndex | None = None,
    cwd: Path | None = None,
    run_paths: dict[ast.Call, set[Path]] | None = None,
    sources: _SourceFingerprints | None = None,
    source_has_file_anchor: bool = True,
    source_sha256: str | None = None,
    dispatch_verb: str | None = None,
) -> dict[ast.Call, set[str]]:
    """Fail closed on mutable names, independently of scope or execution order.

    Count bindings across the entire AST, then discover calls with the same
    exhaustive traversal. Local import helpers require a proof over their
    enclosing function's bindings and call sites.
    """
    working_directory = root if cwd is None else cwd
    index = index or _AstIndex(tree)
    stores = index.stores
    opaque = False
    reflective = {
        "exec",
        "eval",
        "globals",
        "locals",
        "vars",
        "setattr",
        "delattr",
        "_getframe",
        "_current_frames",
        "f_locals",
        "currentframe",
    }
    parents = index.parents
    for child in index.nodes:
        if isinstance(child, ast.Name):
            if child.id in reflective:
                opaque = True
        elif (
            isinstance(child, ast.Attribute)
            and child.attr in reflective
            and not _reflective_attribute_is_data(child, parents)
        ):
            opaque = True
        elif isinstance(child, (ast.Import, ast.ImportFrom)):
            if any(alias.name in reflective or alias.name.split(".")[0] == "inspect" for alias in child.names):
                opaque = True
            if isinstance(child, ast.ImportFrom) and (
                child.module == "inspect" or any(alias.name == "*" for alias in child.names)
            ):
                opaque = True
        elif (
            isinstance(child, ast.Constant)
            and isinstance(child.value, str)
            and child.value in reflective | {"__import__"}
        ):
            parent = parents.get(child)
            if (
                isinstance(parent, ast.Call)
                and isinstance(parent.func, ast.Name)
                and parent.func.id == "getattr"
                and len(parent.args) > 1
                and parent.args[1] is child
            ):
                opaque = True

    anchors: dict[str, str] = {}
    stable: dict[str, str] = {}
    literal_maps: dict[str, dict[str, str]] = {}
    module_loaders = _module_loader_calls(tree, parents, stores, reject_escapes=True, index=index)
    # Preserve the conservative file-path binding proof in mixed-loader code.
    file_bindings_opaque = opaque or "__import__" in module_loaders.values()
    if not file_bindings_opaque:
        if source_has_file_anchor and "__file__" not in stores:
            anchors["__file__"] = str(source)
        if "str" not in stores:
            anchors["str"] = ""
        for statement in tree.body:
            if (
                isinstance(statement, ast.Assign)
                and isinstance(statement.value, ast.Dict)
                and len(statement.targets) == 1
            ):
                target = statement.targets[0]
                mapping: dict[str, str] = {}
                for key, value in zip(statement.value.keys, statement.value.values, strict=True):
                    if not (
                        isinstance(key, ast.Constant)
                        and isinstance(key.value, str)
                        and isinstance(value, ast.Constant)
                        and isinstance(value.value, str)
                    ):
                        mapping = {}
                        break
                    mapping[key.value] = value.value
                is_mutated = any(
                    isinstance(candidate, ast.Subscript)
                    and isinstance(candidate.ctx, ast.Store)
                    and isinstance(candidate.value, ast.Name)
                    and candidate.value.id == getattr(target, "id", None)
                    for candidate in index.nodes
                )
                if isinstance(target, ast.Name) and stores.get(target.id) == 1 and mapping and not is_mutated:
                    literal_maps[target.id] = mapping
            if isinstance(statement, ast.ImportFrom) and statement.module == "pathlib" and not statement.level:
                if any(alias.name == "Path" and alias.asname in {None, "Path"} for alias in statement.names):
                    if stores.get("Path") == 1:
                        anchors["Path"] = ""
        # Literal file-anchored assignments may appear inside a function, as in
        # a lazy helper loader. Resolve only single-write names, iterating so a
        # chain of local aliases remains finite and mutation still degrades.
        for _ in range(max(1, len(stores))):
            changed = False
            for statement in index.nodes:
                if not isinstance(statement, (ast.Assign, ast.AnnAssign)) or statement.value is None:
                    continue
                value = _literal_path(statement.value, stable, anchors)
                targets = statement.targets if isinstance(statement, ast.Assign) else [statement.target]
                for target in targets:
                    if (
                        isinstance(target, ast.Name)
                        and stores.get(target.id) == 1
                        and value is not None
                        and stable.get(target.id) != value
                    ):
                        stable[target.id] = value
                        changed = True
            if not changed:
                break

    # Model only the repository's ancestor-search loader idiom. The iterator
    # must be .parents on Path(__file__) (optionally resolved / parent-chained),
    # or on one unique local assigned from that exact anchor. Its loaded path
    # must join the loop variable to constant string segments only.
    loop_call_targets: dict[int, set[Path]] = {}
    for loop in index.nodes:
        if not isinstance(loop, ast.For) or not isinstance(loop.target, ast.Name):
            continue
        loop_name = loop.target.id
        if not isinstance(loop.iter, ast.Attribute) or loop.iter.attr != "parents":
            continue
        scope = index.scope_of[loop]
        if _scope_write_count(scope, loop_name) != 1:
            continue
        anchor_expr = loop.iter.value
        if _file_anchored_path(anchor_expr, anchors):
            anchor = _literal_path(anchor_expr, {}, anchors)
        elif isinstance(anchor_expr, ast.Name):
            anchor = _scope_file_anchor(anchor_expr.id, scope, anchors)
        else:
            anchor = None
        bases = _ancestor_search_bases(anchor, root) if anchor is not None else None
        if bases is None:
            continue
        ancestor_dirs, ignored_outside = bases

        body_nodes = _loop_body_nodes(loop)
        candidate_segments: dict[str, tuple[tuple[str, ...], int]] = {}
        candidate_writes: dict[str, int] = {}
        for child in body_nodes:
            if isinstance(child, ast.Name) and isinstance(child.ctx, (ast.Store, ast.Del)):
                candidate_writes[child.id] = candidate_writes.get(child.id, 0) + 1
        scope_has_global = any(
            isinstance(child, (ast.Global, ast.Nonlocal)) and any(name in child.names for name in candidate_writes)
            for child in ast.walk(scope)
        )
        if scope_has_global:
            continue

        for statement_index, statement in enumerate(loop.body):
            if isinstance(statement, ast.Assign) and len(statement.targets) == 1:
                target = statement.targets[0]
                expression = statement.value
            elif isinstance(statement, ast.AnnAssign) and statement.value is not None:
                target = statement.target
                expression = statement.value
            else:
                continue
            if not isinstance(target, ast.Name):
                continue
            segments = _loop_join_segments(expression, loop_name)
            if segments:
                candidate_segments[target.id] = (segments, statement_index)

        candidate_segments = {
            name: value
            for name, value in candidate_segments.items()
            if candidate_writes.get(name) == 1 and _scope_write_count(scope, name) == 1
        }
        for child in body_nodes:
            if not isinstance(child, ast.Call):
                continue
            name = (
                child.func.attr
                if isinstance(child.func, ast.Attribute)
                else (child.func.id if isinstance(child.func, ast.Name) else "")
            )
            if name not in {"spec_from_file_location", "run_path"}:
                continue
            argument = _dynamic_load_argument(child, name)
            statement = child
            while parents.get(statement) is not loop:
                statement = parents.get(statement, loop)
            statement_index = loop.body.index(statement) if statement in loop.body else -1
            if isinstance(argument, ast.Name) and argument.id in candidate_segments:
                segments, assignment_index = candidate_segments[argument.id]
                if assignment_index >= statement_index:
                    continue
            else:
                segments = _loop_join_segments(argument, loop_name) if argument is not None else None
            if not segments:
                continue
            targets: set[Path] = set()
            for directory in ancestor_dirs:
                target = directory.joinpath(*segments)
                if not target.is_relative_to(root) or ".." in target.relative_to(root).parts:
                    raise ValueError("dynamic_hook_load_unparsed")
                try:
                    fingerprint, payload = _read_source(root, target)
                except ValueError as exc:
                    raise ValueError("dynamic_hook_load_unparsed") from exc
                if sources is not None:
                    sources[target] = fingerprint
                targets.add(target)
                if payload is not None:
                    local.add(target)
            reachable.update(targets)
            loop_call_targets[id(child)] = targets
            if ignored_outside:
                notes.add("ancestor_search_outside_repo_ignored")

    resolved_loads: dict[ast.Call, set[str]] = {}
    for node in index.calls:
        name = (
            node.func.attr
            if isinstance(node.func, ast.Attribute)
            else (node.func.id if isinstance(node.func, ast.Name) else "")
        )
        if node in module_loaders:
            loader = module_loaders[node]
            if loader is None or opaque:
                raise ValueError("dynamic_hook_load_unparsed")
            argument = _module_loader_argument(node, loader)
            if (module := _literal_module_name(argument)) is not None:
                resolved_loads[node] = {module}
                continue
            if isinstance(argument, ast.Name):
                targets = _local_helper_imports(argument.id, node, tree, parents, index=index)
                if targets is None and loader == "import_module":
                    targets = _literal_dispatch_modules(argument, node, tree, parents, stores, verb=dispatch_verb)
                if targets:
                    resolved_loads[node] = targets
                    continue
            raise ValueError("dynamic_hook_load_unparsed")
        if name not in {"spec_from_file_location", "run_path", "run_module"}:
            continue
        resolved_loads[node] = set()
        if id(node) in loop_call_targets:
            if name == "run_path" and run_paths is not None:
                run_paths[node] = loop_call_targets[id(node)] & local
            continue
        argument = _dynamic_load_argument(node, name)
        literal = _literal_path(argument, stable, anchors) if argument is not None else None
        if literal is None and isinstance(argument, ast.Name) and not file_bindings_opaque:
            scope = index.scope_of[node]
            if isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
                literal = _scope_literal_path(argument.id, scope, stable, anchors)
        if not literal:
            sibling_targets = (
                _run_guard_sibling_targets(tree, node, root, parents)
                if source.name == "_run_guard.py" and name == "spec_from_file_location"
                else None
            )
            if sibling_targets is None and name == "spec_from_file_location":
                sibling_targets = _remote_cli_guard_sibling_targets(
                    root, source, source_sha256, file_bindings_opaque=file_bindings_opaque
                )
            if sibling_targets is not None:
                local.update(sibling_targets)
                reachable.update(sibling_targets)
                continue
            generator_target = (
                _declared_generator_target(tree, node, root, source, parents)
                if name == "spec_from_file_location"
                else None
            )
            if generator_target is not None:
                local.add(generator_target)
                reachable.add(generator_target)
                continue
            finite_targets: set[str] | None = None
            if argument is not None and not file_bindings_opaque:
                scope = index.scope_of[node]
                if isinstance(argument, ast.Name):
                    finite_targets = _scope_finite_paths(argument.id, scope, stable, anchors, literal_maps)
                elif (
                    isinstance(argument, ast.Call)
                    and isinstance(argument.func, ast.Name)
                    and argument.func.id == "str"
                    and len(argument.args) == 1
                    and isinstance(argument.args[0], ast.Name)
                ):
                    finite_targets = _scope_finite_paths(argument.args[0].id, scope, stable, anchors, literal_maps)
            if not finite_targets:
                raise ValueError("dynamic_hook_load_unparsed")
            for finite_literal in finite_targets:
                target = Path(finite_literal)
                if not target.is_absolute():
                    target = working_directory / target
                if _relative_path(root, target) is None or not target.is_file():
                    raise ValueError("dynamic_hook_load_unparsed")
                if name == "run_module":
                    resolved_loads[node].add(finite_literal)
                else:
                    local.add(target)
                    reachable.add(target)
                    if name == "run_path" and run_paths is not None:
                        run_paths.setdefault(node, set()).add(target)
            continue
        if name == "run_module":
            if not all(part.isidentifier() for part in literal.split(".")):
                raise ValueError("dynamic_hook_load_unparsed")
            resolved_loads[node].add(literal)
        else:
            target = working_directory / literal
            if _relative_path(root, target) is None or not target.is_file():
                raise ValueError("dynamic_hook_load_unparsed")
            local.add(target)
            if name == "run_path" and run_paths is not None:
                run_paths.setdefault(node, set()).add(target)
    unresolved.update(name for targets in resolved_loads.values() for name in targets)
    return resolved_loads


def _import_base(node: ast.ImportFrom, module_name: str) -> str:
    base = node.module or ""
    if node.level:
        parent = module_name.split(".")[:-1]
        if node.level <= len(parent):
            base = ".".join(parent[: len(parent) - node.level + 1] + ([base] if base else []))
    return base


def _import_names(node: ast.AST, module_name: str) -> list[str]:
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if not isinstance(node, ast.ImportFrom):
        return []
    base = _import_base(node, module_name)
    names = [base] if base else []
    names.extend(".".join(part for part in (base, alias.name) if part) for alias in node.names)
    return names


@dataclass(frozen=True)
class _CallArguments:
    keywords: frozenset[str]
    literals: tuple[tuple[str, str], ...] = ()
    bounded_keywords: frozenset[str] = frozenset()
    bootstrap_subcommand: str | None = None


@dataclass(frozen=True)
class _MemberCall:
    name: str
    arguments: _CallArguments | None = None


def _literal_branch(test: ast.expr, literals: tuple[tuple[str, str], ...]) -> bool | None:
    if not isinstance(test, ast.Compare) or not isinstance(test.left, ast.Name) or len(test.ops) != 1:
        return None
    value = dict(literals).get(test.left.id)
    operand = test.comparators[0]
    if value is None or not isinstance(operand, ast.Constant) or not isinstance(operand.value, str):
        return None
    if isinstance(test.ops[0], ast.Eq):
        return value == operand.value
    if isinstance(test.ops[0], ast.NotEq):
        return value != operand.value
    return None


def _lazy_export_table(tree: ast.Module, module_name: str) -> dict[str, tuple[str, str]]:
    """Bound the handoff package's declared module-level lazy re-exports."""
    if module_name != "workbay_handoff_mcp.__init__":
        return {}
    resolver = next(
        (node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "_resolve_lazy_export"),
        None,
    )
    if resolver is None:
        return {}
    dispatch = {ast.unparse(node) for node in resolver.body}
    if (
        not {
            "target = _LAZY_EXPORTS.get(name)",
            "module_name, attribute_name = target",
            "module = import_module(module_name, __name__)",
            "return getattr(module, attribute_name)",
        }
        <= dispatch
    ):
        return {}
    tables = [
        node.value
        for node in tree.body
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == "_LAZY_EXPORTS"
    ]
    if len(tables) != 1 or not isinstance(tables[0], ast.Dict):
        return {}
    exports = {}
    for key, target in zip(tables[0].keys, tables[0].values, strict=True):
        if not isinstance(key, ast.Constant) or not isinstance(key.value, str):
            return {}
        if not isinstance(target, ast.Tuple) or len(target.elts) != 2:
            return {}
        name, member = target.elts
        if not isinstance(name, ast.Constant) or not isinstance(name.value, str) or not _literal_module_name(member):
            return {}
        qualified = f"workbay_handoff_mcp{name.value}" if name.value.startswith(".") else name.value
        if not all(part.isidentifier() for part in qualified.split(".")):
            return {}
        exports[key.value] = qualified, member.value
    return exports


def _valid_core_override(function: ast.AST) -> bool:
    """Verify the handoff helper only selects a core member or its supplied fallback."""
    if not isinstance(function, ast.FunctionDef) or function.decorator_list:
        return False
    if [arg.arg for arg in function.args.args] != ["attr_name", "fallback"]:
        return False
    body = function.body[1:] if ast.get_docstring(function) is not None else function.body
    return [ast.unparse(node) for node in body] == [
        "import sys",
        "_core_mod = sys.modules.get('workbay_handoff_mcp.core')",
        "fn = getattr(_core_mod, attr_name, None) if _core_mod is not None else None",
        "return fn if fn is not None else fallback",
    ]


def _module_imports(
    tree: ast.Module,
    module_name: str,
    called: set[_MemberCall],
    *,
    path: Path,
    index: _AstIndex | None = None,
    whole_file: bool = False,
    file_targets: set[str] | None = None,
    resolved_loads: dict[ast.Call, set[str]] | None = None,
    run_paths: dict[ast.Call, set[Path]] | None = None,
    path_calls: dict[Path, set[_MemberCall]] | None = None,
    scanned_modules: dict[str, Path] | None = None,
    dispatch_verb: str | None = None,
) -> tuple[dict[str, set[_MemberCall]], bool]:
    """Follow import bindings used as call targets across modules and re-exports."""
    module_index = index or _AstIndex(tree)
    parents = module_index.parents
    bindings = module_index.bindings
    stores = module_index.stores
    reads = module_index.reads
    written_attributes = module_index.written_attributes

    def owner(node: ast.AST) -> ast.AST:
        return module_index.lexical_owner.get(node, tree)

    if module_name == _CORE_OVERRIDE_MODULE:
        definitions = bindings.get(tree, {}).get("_resolve_core_override", ())
        if len(definitions) != 1 or "getattr" in stores or not _valid_core_override(definitions[0]):
            return {}, True
    loaders = _module_loader_calls(tree, parents, stores, index=module_index)
    known_loads = resolved_loads if resolved_loads is not None else {}
    lazy_exports = _lazy_export_table(tree, module_name)
    dependencies: dict[str, set[_MemberCall]] = {}
    opaque = False
    Facts = tuple[tuple[tuple[str, str], ...], frozenset[ast.arg]]
    unknown: Facts = ((), frozenset())
    pending = [(node, unknown) for node in (module_index.nodes if whole_file else tree.body)]
    visited: set[tuple[ast.AST, Facts]] = set()
    scheduled: set[tuple[ast.AST, _CallArguments | None]] = set()
    helper_calls: dict[ast.FunctionDef, frozenset[ast.Call]] = {}

    def add(name: str, member: str = "", call: _CallArguments | None = None) -> None:
        if name and all(part.isidentifier() for part in name.split(".")):
            members = dependencies.setdefault(name, set())
            if member:
                members.add(_MemberCall(member, call))

    def add_export(member: str, tail: tuple[str, ...], call: _CallArguments | None) -> bool:
        if member not in lazy_exports:
            return False
        name, attr = lazy_exports[member]
        add(name, ".".join((attr, *tail)), call)
        return True

    def module_literal(argument: ast.AST | None, arguments: dict[str, str] | None = None) -> str | None:
        if isinstance(argument, ast.Name) and arguments is not None and argument.id in arguments:
            value = arguments[argument.id]
            return value if all(part.isidentifier() for part in value.split(".")) else None
        if isinstance(argument, ast.Name) and stores.get(argument.id) == 1:
            for binding in bindings.get(tree, {}).get(argument.id, ()):
                statement = parents.get(binding)
                if statement in tree.body and isinstance(statement, (ast.Assign, ast.AnnAssign)):
                    return _literal_module_name(statement.value)
        return _literal_module_name(argument)

    def bootstrap_parse_prefix(function: ast.FunctionDef, subcommand: str) -> list[ast.stmt] | None:
        """Keep parser setup when stdlib argparse rejects the known fallback command."""
        if module_name != _BOOTSTRAP_CLI_MODULE or function.name != "main":
            return None
        body = function.body[1:] if ast.get_docstring(function) is not None else function.body
        if [arg.arg for arg in function.args.posonlyargs + function.args.args] != ["argv"] or [
            ast.unparse(node) for node in body[:2]
        ] != ["parser = _build_parser()", "args = parser.parse_args(argv)"]:
            return None

        module_bindings = bindings.get(tree, {})
        builders = module_bindings.get("_build_parser", ())
        argparse_bindings = module_bindings.get("argparse", ())
        if (
            stores.get("_build_parser") != 1
            or len(builders) != 1
            or not isinstance(builder := builders[0], ast.FunctionDef)
            or builder not in tree.body
            or builder.decorator_list
        ):
            return None
        if ast.unparse(builder.args) or (
            stores.get("argparse") != 1
            or len(argparse_bindings) != 1
            or argparse_bindings[0] not in tree.body
            or ast.unparse(argparse_bindings[0]) != "import argparse"
            or written_attributes.intersection(
                {"ArgumentParser", "add_subparsers", "add_parser", "parse_args", "error", "exit"}
            )
        ):
            return None
        for node in module_index.nodes:
            if node is argparse_bindings[0]:
                continue
            if (
                isinstance(node, ast.ImportFrom)
                and node.module == "argparse"
                or isinstance(node, ast.Import)
                and any(alias.name == "argparse" for alias in node.names)
            ):
                return None

        builder_bindings = bindings.get(builder, {})
        parsers = builder_bindings.get("parser", ())
        groups = builder_bindings.get("sub", ())
        if len(parsers) != 1 or len(groups) != 1:
            return None
        create = parents[parsers[0]]
        register = parents[groups[0]]
        returned = builder.body[-1]
        if (
            not isinstance(create, ast.Assign)
            or create.targets != list(parsers)
            or not isinstance(factory := create.value, ast.Call)
            or _attribute_parts(factory.func) != ("argparse", "ArgumentParser")
            or factory.args
            or any(
                kw.arg not in {"prog", "description"}
                or not isinstance(kw.value, ast.Constant)
                or not isinstance(kw.value.value, str)
                for kw in factory.keywords
            )
            or create not in builder.body
            or not isinstance(register, ast.Assign)
            or register not in builder.body
            or builder.body.index(create) >= builder.body.index(register)
            or ast.unparse(register) != "sub = parser.add_subparsers(dest='command', required=True)"
            or ast.unparse(returned) != "return parser"
        ):
            return None

        for read in reads["argparse"]:
            attr = parents[read]
            use = parents.get(attr)
            if attr is factory.func:
                continue
            if isinstance(attr, ast.Attribute) and isinstance(attr.ctx, ast.Load):
                if isinstance(use, ast.arg) and use.annotation is attr:
                    continue
                if isinstance(use, ast.FunctionDef) and use.returns is attr:
                    continue
                if (
                    attr.attr == "RawDescriptionHelpFormatter"
                    and isinstance(use, ast.keyword)
                    and use.arg == "formatter_class"
                ):
                    continue
            return None

        # The root parser cannot escape to helpers or acquire other actions.
        # Its subparser action can only publish statically named commands.
        for node in ast.walk(builder):
            if isinstance(node, ast.Nonlocal) and {"parser", "sub"}.intersection(node.names):
                return None
            if isinstance(node, ast.Return) and owner(node) is builder and node is not returned:
                return None
        for read in reads["parser"]:
            if binding_scope(owner(read), "parser") is builder and (
                parents[read] is not returned and parents.get(parents[read]) is not register.value
            ):
                return None
        for read in reads["sub"]:
            if binding_scope(owner(read), "sub") is not builder:
                continue
            method = parents[read]
            invocation = parents.get(method)
            if (
                not isinstance(method, ast.Attribute)
                or method.attr != "add_parser"
                or not isinstance(invocation, ast.Call)
                or invocation.func is not method
                or len(invocation.args) != 1
                or any(kw.arg is None for kw in invocation.keywords)
            ):
                return None
            name = invocation.args[0]
            if isinstance(name, ast.Name):
                helper = owner(invocation)
                if not isinstance(helper, ast.FunctionDef) or helper not in builder.body:
                    return None
                callers = _local_helper_callers(helper, tree, parents, index=module_index)
                if not callers:
                    return None
                names = [_literal_call_bindings(helper, caller).get(name.id) for caller in callers]
            else:
                names = [name.value if isinstance(name, ast.Constant) and isinstance(name.value, str) else None]
            if None in names or subcommand in names:
                return None
            for kw in invocation.keywords:
                if kw.arg == "aliases" and (
                    not isinstance(kw.value, (ast.Tuple, ast.List))
                    or any(
                        not isinstance(alias, ast.Constant)
                        or not isinstance(alias.value, str)
                        or alias.value == subcommand
                        for alias in kw.value.elts
                    )
                ):
                    return None
        return body[:2]

    def schedule(function: ast.FunctionDef | ast.AsyncFunctionDef, call: _CallArguments | None = None) -> None:
        if (function, call) in scheduled:
            return
        scheduled.add((function, call))
        args = {arg.arg for arg in function.args.args + function.args.kwonlyargs}
        literals = call.literals if call is not None else ()
        stable = tuple((key, value) for key, value in literals if key in args and not _scope_write_count(function, key))
        known_arguments = frozenset(
            arg
            for arg, default in zip(function.args.kwonlyargs, function.args.kw_defaults, strict=True)
            if call is not None
            and (
                arg.arg in call.bounded_keywords
                or arg.arg not in call.keywords
                and isinstance(default, ast.Constant)
                and default.value is None
            )
        )
        if (stable or known_arguments) and any(
            isinstance(node, ast.Name)
            and node.id in {"eval", "exec", "locals", "globals", "vars", "inspect"}
            or isinstance(node, ast.Attribute)
            and node.attr in {"_getframe", "f_locals", "currentframe"}
            or isinstance(node, ast.Nonlocal)
            and (any(key in node.names for key, _ in stable) or any(arg.arg in node.names for arg in known_arguments))
            for node in ast.walk(function)
        ):
            stable = ()
            known_arguments = frozenset()
        body = function.body
        if call is not None and call.bootstrap_subcommand is not None and isinstance(function, ast.FunctionDef):
            body = bootstrap_parse_prefix(function, call.bootstrap_subcommand) or body
        pending.extend((node, (stable, known_arguments)) for node in body)

    def import_target(
        node: ast.Import | ast.ImportFrom, name: str, tail: tuple[str, ...], call: _CallArguments | None
    ) -> bool:
        for alias in node.names:
            if (alias.asname or alias.name.split(".")[0]) != name:
                continue
            if isinstance(node, ast.ImportFrom):
                add(_import_base(node, module_name), ".".join((alias.name, *tail)), call)
            else:
                base = alias.name if alias.asname else name
                add(base, ".".join(tail) or "*", call)
            return True
        return False

    def binding_scope(scope: ast.AST, name: str) -> ast.AST:
        while name not in bindings.get(scope, {}) and scope is not tree:
            scope = owner(scope)
            if isinstance(scope, ast.ClassDef):
                scope = owner(scope)
        return scope

    def assigned_value(binding: ast.AST) -> ast.expr | None:
        statement = parents[binding]
        if isinstance(statement, (ast.Assign, ast.AnnAssign)):
            return statement.value
        return None

    def trace_argument(
        expression: ast.expr,
        scope: ast.AST,
        known_arguments: frozenset[ast.arg],
        seen: frozenset[ast.AST] = frozenset(),
    ) -> bool:
        """Trace callbacks passed explicitly as keyword arguments at the call site."""
        if isinstance(expression, ast.Constant):
            return True
        if isinstance(expression, ast.Lambda):
            pending.append((expression.body, unknown))
            return True
        if isinstance(expression, ast.BoolOp):
            return all([trace_argument(value, scope, known_arguments, seen) for value in expression.values])
        if not isinstance(expression, ast.Name):
            return False
        declaration = binding_scope(scope, expression.id)
        results = []
        for binding in bindings.get(declaration, {}).get(expression.id, ()):
            if binding in seen:
                return False
            if isinstance(binding, (ast.FunctionDef, ast.AsyncFunctionDef)) and not binding.decorator_list:
                schedule(binding)
                results.append(True)
            elif isinstance(binding, ast.arg):
                results.append(binding in known_arguments)
            elif isinstance(binding, ast.Name) and (value := assigned_value(binding)) is not None:
                results.append(trace_argument(value, declaration, known_arguments, seen | {binding}))
            else:
                results.append(False)
        return bool(results) and all(results)

    def from_file_spec(expression: ast.Call, scope: ast.AST) -> bool:
        if (
            not known_loads
            or _attribute_parts(expression.func) != ("importlib", "util", "module_from_spec")
            or len(expression.args) != 1
            or expression.keywords
        ):
            return False
        declaration_scope = binding_scope(scope, "importlib")
        declarations = bindings.get(declaration_scope, {}).get("importlib", ())
        if not declarations or not all(
            isinstance(declaration, ast.Import)
            and any(
                alias.name in {"importlib", "importlib.util"} and alias.asname is None for alias in declaration.names
            )
            for declaration in declarations
        ):
            return False
        spec = expression.args[0]
        if isinstance(spec, ast.Name):
            spec_scope = binding_scope(scope, spec.id)
            definitions = bindings.get(spec_scope, {}).get(spec.id, ())
            if len(definitions) != 1 or (value := assigned_value(definitions[0])) is None:
                return False
            spec = value
        return (
            isinstance(spec, ast.Call)
            and spec in known_loads
            and _attribute_parts(spec.func)[-1:] == ("spec_from_file_location",)
        )

    def core_override(expression: ast.Call, scope: ast.AST) -> str | None:
        if (
            _attribute_parts(expression.func) != ("_resolve_core_override",)
            or len(expression.args) != 2
            or expression.keywords
            or (member := _literal_module_name(expression.args[0])) is None
            or not member.isidentifier()
        ):
            return None
        declaration = binding_scope(scope, "_resolve_core_override")
        definitions = bindings.get(declaration, {}).get("_resolve_core_override", ())
        if len(definitions) != 1:
            return None
        definition = definitions[0]
        if module_name == _CORE_OVERRIDE_MODULE and _valid_core_override(definition):
            return member
        if (
            isinstance(definition, ast.ImportFrom)
            and _import_base(definition, module_name) == _CORE_OVERRIDE_MODULE
            and any(alias.name == "_resolve_core_override" and alias.asname is None for alias in definition.names)
        ):
            return member
        return None

    def from_run_path(expression: ast.AST, scope: ast.AST) -> bool:
        if (
            not isinstance(expression, ast.Call)
            or run_paths is None
            or expression not in run_paths
            or "run_path" in written_attributes
            or len(expression.args) > 1
            or any(keyword.arg not in {"path_name", "run_name"} for keyword in expression.keywords)
        ):
            return False
        parts = _attribute_parts(expression.func)
        if not parts or parts[-1] != "run_path" or stores.get(parts[0]) != 1:
            return False
        declaration = binding_scope(scope, parts[0])
        for binding in bindings.get(declaration, {}).get(parts[0], ()):
            if isinstance(binding, ast.ImportFrom) and parts == ("run_path",):
                return (
                    binding.level == 0
                    and binding.module == "runpy"
                    and any(alias.name == "run_path" and alias.asname is None for alias in binding.names)
                )
            if isinstance(binding, ast.Import) and len(parts) == 2:
                return any(
                    alias.name == "runpy" and (alias.asname or alias.name) == parts[0] for alias in binding.names
                )
        return False

    def dict_get(expression: ast.AST) -> bool:
        return (
            isinstance(expression, ast.Call)
            and isinstance(expression.func, ast.Attribute)
            and expression.func.attr == "get"
            and len(expression.args) == 1
            and not expression.keywords
        )

    def callback_values(
        table: ast.expr, selector: ast.expr, scope: ast.AST, lookup: ast.expr
    ) -> tuple[list[ast.expr], ast.AST, set[Path]] | None:
        name = table.id if isinstance(table, ast.Name) else None
        statement: ast.AST | None = None
        lookup_scope = scope
        if name is not None:
            declaration = binding_scope(scope, name)
            definitions = bindings.get(declaration, {}).get(name, ())
            if (
                len(definitions) != 1
                or not isinstance(definition := definitions[0], ast.Name)
                or any(
                    isinstance(binding, (ast.Global, ast.Nonlocal))
                    for declared in bindings.values()
                    for binding in declared.get(name, ())
                )
            ):
                return None
            statement = parents[definition]
            if (
                not (
                    isinstance(statement, ast.Assign)
                    and statement.targets == [definition]
                    or isinstance(statement, ast.AnnAssign)
                    and statement.target is definition
                )
                or statement.value is None
            ):
                return None
            table, scope = statement.value, declaration

        namespace = from_run_path(table, scope)
        overrides: list[ast.Assign] = []
        if name is not None:
            for read in reads[name]:
                if binding_scope(owner(read), name) is not scope:
                    continue
                access = parents[read]
                if isinstance(access, ast.Subscript) and access.value is read:
                    if isinstance(access.ctx, ast.Load):
                        continue
                    if namespace and isinstance(access.slice, ast.Constant):
                        if isinstance(selector, ast.Constant) and selector.value != access.slice.value:
                            continue
                        assignment = parents[access]
                        if (
                            isinstance(assignment, ast.Assign)
                            and assignment.targets == [access]
                            and owner(assignment) is scope
                        ):
                            overrides.append(assignment)
                            continue
                if (
                    (namespace or isinstance(table, ast.Dict))
                    and isinstance(access, ast.Attribute)
                    and dict_get(parents.get(access, access))
                ):
                    continue
                if (
                    isinstance(table, ast.Dict)
                    and isinstance(access, ast.Compare)
                    and access.comparators == [read]
                    and isinstance(access.ops[0], (ast.In, ast.NotIn))
                ):
                    continue
                return None
        if namespace:
            if (
                isinstance(table, ast.Call)
                and run_paths is not None
                and (targets := run_paths[table])
                and (member := _literal_module_name(selector)) is not None
                and member.isidentifier()
            ):
                if overrides and statement is not None and lookup_scope is scope:
                    # Each actual statement list is a separate block. A write
                    # in an if body, for example, cannot dominate its else.
                    blocks: list[tuple[ast.AST, dict[ast.AST, int], int]] = []
                    node: ast.AST = lookup
                    while node is not scope:
                        container = parents[node]
                        if isinstance(node, ast.stmt):
                            for _, body in ast.iter_fields(container):
                                if isinstance(body, list) and node in body:
                                    order = {stmt: index for index, stmt in enumerate(body)}
                                    blocks.append((container, order, order[node]))
                                    break
                        node = container

                    initialized = False
                    replacement = None
                    for container, order, before_lookup in reversed(blocks):
                        initializer = order.get(statement, -1)
                        initialized |= 0 <= initializer < before_lookup
                        if initialized:
                            last_write = max(
                                (
                                    order[write]
                                    for write in overrides
                                    if initializer < order.get(write, -1) < before_lookup
                                ),
                                default=-1,
                            )
                            if last_write >= 0:
                                replacement = container, order, last_write, before_lookup
                    if replacement is not None:
                        container, order, last_write, before_lookup = replacement
                        values = []
                        for write in overrides:
                            node = write
                            while node in parents and parents[node] is not container:
                                node = parents[node]
                            if last_write <= order.get(node, -1) <= before_lookup:
                                values.append(write.value)
                        return values, scope, set()
                return [write.value for write in overrides], scope, targets
            return None
        if isinstance(table, ast.Dict):
            values = {}
            for key, value in zip(table.keys, table.values, strict=True):
                if not isinstance(key, ast.Constant):
                    return None
                values[key.value] = value
            if isinstance(selector, ast.Constant):
                selected = values.get(selector.value)
                choices = [selected] if selected is not None else []
            else:
                choices = list(values.values())
        elif (
            isinstance(lookup, ast.Subscript)
            and isinstance(table, (ast.List, ast.Tuple))
            and not any(isinstance(elt, ast.Starred) for elt in table.elts)
        ):
            if isinstance(selector, ast.Constant):
                index = selector.value
                choices = (
                    [table.elts[index]]
                    if isinstance(index, int) and -len(table.elts) <= index < len(table.elts)
                    else []
                )
            else:
                choices = table.elts
        else:
            return None
        return (choices, scope, set()) if choices else None

    def follow_expression(
        expression: ast.AST,
        scope: ast.AST,
        seen: frozenset[ast.AST] = frozenset(),
        tail: tuple[str, ...] = (),
        call: _CallArguments | None = None,
        arguments: dict[str, str] | None = None,
        item: tuple[int, int] | None = None,
        known_arguments: frozenset[ast.arg] = frozenset(),
    ) -> bool:
        if item is not None and isinstance(expression, (ast.Tuple, ast.List)):
            index, width = item
            if len(expression.elts) != width or any(isinstance(value, ast.Starred) for value in expression.elts):
                return False
            return follow_expression(
                expression.elts[index], scope, seen, tail, call, arguments, known_arguments=known_arguments
            )
        if isinstance(expression, (ast.BoolOp, ast.IfExp)):
            values = expression.values if isinstance(expression, ast.BoolOp) else [expression.body, expression.orelse]
            return all(
                [
                    follow_expression(value, scope, seen, tail, call, arguments, item, known_arguments)
                    for value in values
                ]
            )
        if isinstance(expression, ast.Constant) and expression.value is None:
            return True
        while isinstance(expression, ast.Attribute):
            tail = (expression.attr, *tail)
            expression = expression.value
        lookup = None
        if isinstance(expression, ast.Subscript):
            lookup = expression.value, expression.slice
        elif isinstance(expression, ast.Call) and isinstance(expression.func, ast.Attribute) and dict_get(expression):
            lookup = expression.func.value, expression.args[0]
        if lookup is not None:
            if expression in seen:
                return False
            table, selector = lookup
            resolved = callback_values(table, selector, scope, expression)
            if resolved is None:
                return False
            values, declaration, files = resolved
            if files:
                if path_calls is None or item is not None or (member := _literal_module_name(selector)) is None:
                    return False
                for target in files:
                    path_calls.setdefault(target, set()).add(_MemberCall(".".join((member, *tail)), call))
            # Even an unmodified namespace needs a member request on the loaded file.
            followed = [
                follow_expression(
                    value,
                    declaration,
                    seen | {expression},
                    tail,
                    call,
                    arguments if declaration is scope else None,
                    item,
                    known_arguments,
                )
                for value in values
            ]
            return bool(files or followed) and all(followed)
        if isinstance(expression, ast.Name):
            return follow((expression.id, *tail), scope, seen, call, arguments, item, known_arguments)
        if isinstance(expression, ast.Lambda) and not tail:
            pending.append((expression.body, unknown))
            return True
        if not isinstance(expression, ast.Call):
            return False
        if item is None and from_file_spec(expression, scope):
            # The finite file targets are scanned in full by the caller.
            return True
        if item is None and (member := core_override(expression, scope)) is not None:
            add("workbay_handoff_mcp.core", ".".join((member, *tail)), call)
            return follow_expression(
                expression.args[1], scope, seen, tail, call, arguments, known_arguments=known_arguments
            )
        if loader := loaders.get(expression):
            literal = module_literal(_module_loader_argument(expression, loader), arguments)
            targets = {literal} if literal is not None else known_loads.get(expression, set())
            if targets:
                for name in targets:
                    add(name)
                    module = name.split(".", 1)[0] if loader == "__import__" else name
                    add(module, ".".join(tail) or "*", call)
                return True
        if (
            isinstance(expression.func, ast.Name)
            and expression.func.id == "getattr"
            and "getattr" not in stores
            and (
                len(expression.args) == 2
                or len(expression.args) == 3
                and isinstance(default := expression.args[2], ast.Constant)
                and default.value is None
            )
            and not expression.keywords
        ):
            obj, name = expression.args[:2]
            member = module_literal(name, arguments)
            if member is None and isinstance(name, ast.Name) and obj in known_loads:
                declared = _literal_dispatch_modules(name, expression, tree, parents, stores, verb=dispatch_verb)
                if declared is not None and len(declared) == 1:
                    member = next(iter(declared))
            if member is not None and member.isidentifier():
                return follow_expression(
                    obj, scope, seen, (member, *tail), call, arguments, known_arguments=known_arguments
                )
            return False
        if (
            isinstance(expression.func, ast.Name)
            and expression.func.id == "__getattr__"
            and len(expression.args) == 1
            and (export := _literal_module_name(expression.args[0]))
        ):
            return add_export(export, tail, call)
        factory = _attribute_parts(expression.func)
        if tail and factory and stores.get(factory[0]) == 1:
            name, *member = factory
            for binding in bindings.get(binding_scope(scope, name), {}).get(name, ()):
                if isinstance(binding, ast.Import):
                    qualified = (
                        (alias.name, *member) for alias in binding.names if (alias.asname or alias.name) == name
                    )
                elif isinstance(binding, ast.ImportFrom) and binding.module and not binding.level:
                    qualified = (
                        (binding.module, alias.name, *member)
                        for alias in binding.names
                        if (alias.asname or alias.name) == name
                    )
                else:
                    continue
                if any(target in _STDLIB_OBJECT_FACTORIES for target in qualified):
                    return follow((*factory, *tail), scope, seen, call)
        if isinstance(expression.func, ast.Name):
            name = expression.func.id
            declaration_scope = binding_scope(scope, name)
            declarations = bindings.get(declaration_scope, {}).get(name, ())
            if len(declarations) == 1 and isinstance(helper := declarations[0], ast.FunctionDef) and helper not in seen:
                if helper not in helper_calls:
                    helper_calls[helper] = frozenset(
                        _local_helper_callers(helper, tree, parents, index=module_index) or ()
                    )
                if expression in helper_calls[helper]:
                    values = _literal_call_bindings(helper, expression)
                    targets = [
                        follow_expression(node.value, helper, seen | {helper}, tail, call, values, item)
                        for node in ast.walk(helper)
                        if isinstance(node, ast.Return) and node.value is not None and owner(node) is helper
                    ]
                    return bool(targets) and all(targets)
        return False

    def follow(
        parts: tuple[str, ...],
        scope: ast.AST,
        seen: frozenset[ast.AST] = frozenset(),
        call: _CallArguments | None = None,
        arguments: dict[str, str] | None = None,
        item: tuple[int, int] | None = None,
        known_arguments: frozenset[ast.arg] = frozenset(),
    ) -> bool:
        if not parts:
            return False
        name, *tail = parts
        if tail and isinstance(scope, (ast.FunctionDef, ast.AsyncFunctionDef)):
            positional = scope.args.posonlyargs + scope.args.args
            enclosing = owner(scope)
            if positional and name == positional[0].arg and isinstance(enclosing, ast.ClassDef):
                methods = bindings.get(enclosing, {}).get(tail[0], ())
                for method in methods:
                    if isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
                        schedule(method, call)
                if methods:
                    return True
        declaration_scope = binding_scope(scope, name)
        if declaration_scope is not scope:
            arguments = None
        scope = declaration_scope
        known = []
        for binding in bindings.get(scope, {}).get(name, ()):
            resolved = False
            if binding in seen:
                continue
            if isinstance(binding, (ast.Import, ast.ImportFrom)):
                resolved = import_target(binding, name, tuple(tail), call)
            elif isinstance(binding, (ast.FunctionDef, ast.AsyncFunctionDef)):
                schedule(binding, call if not binding.decorator_list else None)
                resolved = True
            elif isinstance(binding, ast.ClassDef):
                methods = [node for node in binding.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))]
                invoked = {tail[0]} if tail else {"__new__", "__init__", "__post_init__"}
                selected = [node for node in methods if node.name in invoked]
                for method in selected:
                    schedule(method, call if not method.decorator_list else None)
                resolved = bool(selected) or not tail
                if tail and not selected:
                    for base in binding.bases:
                        resolved |= follow((*_attribute_parts(base), *tail), scope, seen | {binding}, call)
            elif isinstance(binding, ast.arg) and binding in known_arguments:
                resolved = True
            elif isinstance(binding, ast.Name):
                target = parents[binding]
                selection = item
                if (
                    item is None
                    and isinstance(target, (ast.Tuple, ast.List))
                    and all(isinstance(element, ast.Name) for element in target.elts)
                ):
                    selection = (target.elts.index(binding), len(target.elts))
                    value = assigned_value(target)
                else:
                    value = assigned_value(binding)
                if value is not None:
                    # A call on literal data operates on a built-in object,
                    # even when the data is exported by another module.
                    if (
                        selection is None
                        and tail
                        and isinstance(value, (ast.Constant, ast.Dict, ast.DictComp, ast.List, ast.Set, ast.Tuple))
                    ):
                        resolved = True
                    else:
                        resolved = follow_expression(
                            value, scope, seen | {binding}, tuple(tail), call, arguments, selection, known_arguments
                        )
            known.append(resolved)
        return bool(known) and all(known)

    def import_backed_callable(
        expression: ast.AST,
        scope: ast.AST,
        seen: frozenset[ast.AST] = frozenset(),
        *,
        module_receiver: bool = False,
    ) -> bool:
        """Check whether an unresolved callable can have untracked reach."""
        if isinstance(expression, ast.Attribute):
            return import_backed_callable(expression.value, scope, seen, module_receiver=True)
        if isinstance(expression, ast.Subscript):
            return not module_receiver or import_backed_callable(expression.value, scope, seen, module_receiver=True)
        if isinstance(expression, (ast.BoolOp, ast.IfExp)):
            values = expression.values if isinstance(expression, ast.BoolOp) else [expression.body, expression.orelse]
            return any(import_backed_callable(value, scope, seen, module_receiver=module_receiver) for value in values)
        if isinstance(expression, ast.Call):
            if not module_receiver and isinstance(expression.func, ast.Attribute) and expression.func.attr == "get":
                return True
            if expression in known_loads:
                return bool(known_loads[expression])
            if expression in loaders:
                return True
            if _attribute_parts(expression.func) == ("getattr",) and len(expression.args) >= 2:
                obj, member = expression.args[:2]
                return _literal_module_name(member) in {
                    "__import__",
                    "import_module",
                    "run_module",
                    "run_path",
                    "eval",
                    "exec",
                    "spec_from_file_location",
                } or import_backed_callable(obj, scope, seen, module_receiver=module_receiver)
            if isinstance(expression.func, ast.Name):
                name = expression.func.id
                declaration = binding_scope(scope, name)
                for definition in bindings.get(declaration, {}).get(name, ()):
                    if (
                        isinstance(definition, ast.FunctionDef)
                        and definition not in seen
                        and any(
                            import_backed_callable(
                                node.value, definition, seen | {definition}, module_receiver=module_receiver
                            )
                            for node in ast.walk(definition)
                            if isinstance(node, ast.Return) and node.value is not None and owner(node) is definition
                        )
                    ):
                        return True
            if module_receiver:
                # For attribute calls, follow unresolved module bindings and
                # loader values. Ordinary object methods have no module selector.
                return False
            return import_backed_callable(expression.func, scope, seen)
        if not isinstance(expression, ast.Name):
            return False
        declaration = binding_scope(scope, expression.id)
        for binding in bindings.get(declaration, {}).get(expression.id, ()):
            if binding in seen:
                continue
            if isinstance(binding, (ast.Import, ast.ImportFrom)):
                names = _import_names(binding, module_name)
                if any(
                    name.partition(".")[0] not in sys.stdlib_module_names
                    and (scanned_modules is None or _resolve_local_module(name, scanned_modules) is None)
                    for name in names
                ):
                    return True
            elif isinstance(binding, ast.Name):
                target = parents[binding]
                value = assigned_value(target) if isinstance(target, (ast.List, ast.Tuple)) else assigned_value(binding)
                if value is not None and import_backed_callable(
                    value, declaration, seen | {binding}, module_receiver=module_receiver
                ):
                    return True
        return False

    def payload_dispatch_branch(test: ast.expr, scope: ast.AST) -> bool | None:
        """Select the payload branch of the overlay CLI for a known Make verb."""
        if (
            dispatch_verb is None
            or not isinstance(scope, ast.FunctionDef)
            or scope.name != "_dispatch"
            or not isinstance(test, ast.Compare)
            or not isinstance(test.left, ast.Name)
            or len(test.ops) != 1
            or not isinstance(test.ops[0], ast.In)
            or not isinstance(comparator := test.comparators[0], ast.Name)
            or comparator.id != "_PAYLOAD_SCRIPT_VERBS"
            or _scope_write_count(scope, test.left.id) != 1
            or _scope_write_count(scope, "argv")
            or not any(
                isinstance(stmt, ast.Assign)
                and len(stmt.targets) == 1
                and isinstance(stmt.targets[0], ast.Name)
                and stmt.targets[0].id == test.left.id
                and ast.unparse(stmt.value) == "argv[0]"
                and stmt.lineno < test.lineno
                for stmt in scope.body
            )
        ):
            return None
        table = comparator.id
        definitions = bindings.get(tree, {}).get(table, ())
        if stores.get(table) != 1 or len(definitions) != 1:
            return None
        if not isinstance(mapping := assigned_value(definitions[0]), ast.Dict):
            return None
        if not all(isinstance(key, ast.Constant) and isinstance(key.value, str) for key in mapping.keys):
            return None
        keys = {key.value for key in mapping.keys if isinstance(key, ast.Constant)}
        for read in reads[table]:
            access = parents[read]
            if isinstance(access, ast.Compare) and access.comparators == [read] and isinstance(access.ops[0], ast.In):
                continue
            if isinstance(access, ast.Subscript) and access.value is read and isinstance(access.ctx, ast.Load):
                continue
            if isinstance(access, ast.Starred) and isinstance(parents[access], ast.Tuple):
                continue
            return None
        for read in reads["argv"]:
            if owner(read) is not scope:
                continue
            access = parents[read]
            if not (
                isinstance(access, ast.Subscript)
                and access.value is read
                and isinstance(access.ctx, ast.Load)
                or isinstance(access, ast.UnaryOp)
                and isinstance(access.op, ast.Not)
            ):
                return None
        return dispatch_verb in keys

    package = path.name == "__init__.py"
    for member in called:
        if member.name == "*":
            pending.extend((node, unknown) for node in module_index.nodes)
        elif not follow(tuple(member.name.split(".")), tree, call=member.arguments):
            first, _, rest = member.name.partition(".")
            if add_export(first, tuple(rest.split(".")) if rest else (), member.arguments):
                continue
            if package and first not in bindings.get(tree, {}):
                add(f"{module_name.removesuffix('.__init__')}.{first}", rest, member.arguments)
                # An ordinary package can expose a submodule on import. A
                # dynamic package attribute with no such child is unbounded.
                if rest and ((path.parent / first).is_dir() or (path.parent / f"{first}.py").is_file()):
                    continue
            opaque = True
            pending.extend((node, unknown) for node in module_index.nodes)

    while pending:
        node, facts = pending.pop()
        if (node, facts) in visited:
            continue
        visited.add((node, facts))
        literals, known_arguments = facts
        for name in _import_names(node, module_name):
            add(name)
        if isinstance(node, ast.ImportFrom) and any(alias.name == "*" for alias in node.names):
            add(_import_base(node, module_name), "*")
            opaque = True
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            pending.extend((child, unknown) for child in [node.args, *node.decorator_list])
            if node.returns is not None:
                pending.append((node.returns, unknown))
        elif (
            not whole_file
            and isinstance(node, ast.If)
            and isinstance(test := node.test, ast.Compare)
            and isinstance(test.left, ast.Name)
            and test.left.id == "__name__"
            and len(test.ops) == 1
            and isinstance(test.ops[0], ast.Eq)
            and isinstance(comparator := test.comparators[0], ast.Constant)
            and comparator.value == "__main__"
        ):
            pending.extend((child, facts) for child in node.orelse)
        elif isinstance(node, ast.If):
            branch = _literal_branch(node.test, literals)
            if branch is None:
                branch = payload_dispatch_branch(node.test, owner(node))
            children = ast.iter_child_nodes(node) if branch is None else iter(node.body if branch else node.orelse)
            pending.extend((child, facts) for child in children)
        elif not isinstance(node, ast.Lambda):
            pending.extend((child, facts) for child in ast.iter_child_nodes(node))
        if not isinstance(node, ast.Call):
            continue
        parts = _attribute_parts(node.func)
        scope = owner(node)
        call = None
        if all(keyword.arg is not None for keyword in node.keywords) and not any(
            isinstance(arg, ast.Starred) for arg in node.args
        ):
            keyword_literals = tuple(
                sorted(
                    (kw.arg, kw.value.value)
                    for kw in node.keywords
                    if kw.arg is not None and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str)
                )
            )
            call = _CallArguments(
                frozenset(kw.arg for kw in node.keywords if kw.arg is not None),
                keyword_literals,
                frozenset(
                    kw.arg
                    for kw in node.keywords
                    if kw.arg is not None and trace_argument(kw.value, scope, known_arguments)
                ),
            )
        if (
            parts == ("__getattr__",)
            and len(node.args) == 1
            and (export := _literal_module_name(node.args[0]))
            and export in lazy_exports
        ):
            add(lazy_exports[export][0])
        elif not follow_expression(
            node.func, scope, call=call, known_arguments=known_arguments
        ) and import_backed_callable(node.func, scope):
            opaque = True
        call_name = node.func.attr if isinstance(node.func, ast.Attribute) else parts[-1] if parts else ""
        if node in known_loads:
            for name in known_loads[node]:
                add(name)
        elif node in loaders or call_name == "run_module":
            loader = loaders.get(node) if node in loaders else "run_module"
            argument = _module_loader_argument(node, loader) if loader is not None else None
            literal = module_literal(argument)
            if literal:
                add(literal)
            else:
                opaque = True
        elif call_name in {"eval", "exec", "run_path", "spec_from_file_location", "SourceFileLoader"}:
            basename = None
            if (
                call_name == "spec_from_file_location"
                and file_targets is not None
                and module_name == "workbay_orchestrator_mcp.orchestration.lane_reclaim"
                and isinstance(scope, ast.FunctionDef)
                and scope.name == "_load_session_heartbeat"
            ):
                argument = _dynamic_load_argument(node, call_name)
                if isinstance(argument, ast.Name) and _scope_write_count(scope, argument.id) == 1:
                    for statement in ast.walk(scope):
                        if (
                            isinstance(statement, ast.Assign)
                            and owner(statement) is scope
                            and any(
                                isinstance(target, ast.Name) and target.id == argument.id
                                for target in statement.targets
                            )
                        ):
                            literal_path = ast.unparse(statement.value)
                            basename = {
                                "(lifecycle_dir / 'resolver.py').resolve()": "resolver.py",
                                "(lifecycle_dir / 'session_heartbeat.py').resolve()": "session_heartbeat.py",
                            }.get(literal_path)
            if basename is None:
                opaque = True
            elif file_targets is not None:
                file_targets.add(basename)
    return dependencies, opaque


_ValidatedFileLoads = dict[
    tuple[Path, Path], tuple[_SourceFingerprint, ast.Module, _AstIndex, dict[ast.Call, set[str]]]
]


def _imports(
    path: Path,
    module_name: str,
    modules: dict[str, Path],
    root: Path,
    sources: _SourceFingerprints,
    notes: set[str],
    *,
    called: set[_MemberCall],
    cwd: Path,
    validated_loads: _ValidatedFileLoads,
    source_text: str | None = None,
    dispatch_verb: str | None = None,
) -> tuple[dict[Path, set[_MemberCall]], dict[str, set[_MemberCall]], set[Path]]:
    source_sha256 = None
    try:
        if source_text is None:
            fingerprint, payload = _read_source(root, path)
            sources[path] = fingerprint
            if payload is None:
                raise FileNotFoundError(path)
            source_sha256 = fingerprint[1]
            source = payload.decode("utf-8")
        else:
            source = source_text
        tree, index = _parse_indexed(source_sha256, source)
    except (OSError, UnicodeError, SyntaxError) as exc:
        raise ValueError(f"hook_parse_failed:{path}") from exc

    local: set[Path] = set()
    dynamic_modules: set[str] = set()
    reachable: set[Path] = set()
    run_paths: dict[ast.Call, set[Path]] = {}
    resolved_loads = _dynamic_loads(
        tree,
        root,
        local,
        dynamic_modules,
        path,
        reachable,
        notes,
        cwd=cwd,
        run_paths=run_paths,
        sources=sources,
        source_has_file_anchor=source_text is None,
        source_sha256=source_sha256,
        index=index,
        dispatch_verb=dispatch_verb,
    )
    for target in reachable:
        if target not in sources:
            sources[target], _ = _read_source(root, target)
    path_calls: dict[Path, set[_MemberCall]] = {target: set() for target in local}
    names, opaque = _module_imports(
        tree,
        module_name,
        called | {_MemberCall("main")} if dispatch_verb is not None and tree.body else called,
        path=path,
        whole_file=dispatch_verb is None,
        resolved_loads=resolved_loads,
        run_paths=run_paths,
        path_calls=path_calls,
        scanned_modules=modules,
        index=index,
        dispatch_verb=dispatch_verb,
    )
    if opaque:
        raise ValueError("dynamic_hook_load_unparsed")
    if source_text is None and dispatch_verb is None:
        validated_loads[path, cwd] = (sources[path], tree, index, resolved_loads)
    for name in dynamic_modules:
        names.setdefault(name, set())
    unresolved: dict[str, set[_MemberCall]] = {}
    for name, members in names.items():
        target = _resolve_local_module(name, modules) if name.partition(".")[0] not in sys.stdlib_module_names else None
        if target is not None:
            selectors = path_calls.setdefault(target, set())
            if called and name in modules:
                selectors.update(members)
        else:
            unresolved[name] = members
    return path_calls, unresolved, reachable


def _relative_path(root: Path, path: str | Path) -> str | None:
    try:
        return Path(path).resolve().relative_to(root.resolve()).as_posix()
    except (OSError, RuntimeError, ValueError):
        return None


def _source_trees(origin: str | None, locations: list[str] | None, module_name: str, root: Path) -> set[Path]:
    parts = module_name.split(".")
    bases: set[Path] = set()

    def parent(candidate: Path, depth: int) -> Path:
        if depth >= len(candidate.relative_to(root).parts):
            raise ValueError("spec_probe_search_unbounded")
        return candidate.parents[depth]

    for location in locations or ():
        candidate = root / location
        if candidate.is_relative_to(root) and candidate.parts[len(root.parts) : len(root.parts) + 1] != (".venv",):
            _repository_path(root, candidate)
            bases.add(parent(candidate, len(parts) - 1))
    if origin is not None and origin not in {"built-in", "frozen"}:
        candidate = root / origin
        if candidate.is_relative_to(root) and _relative_path(root, candidate) is not None:
            depth = len(parts) if candidate.name == "__init__.py" else len(parts) - 1
            relative = candidate.relative_to(root)
            base = parent(candidate, depth)
            if relative.parts[:1] == ("packages",) and len(relative.parts) >= 3:
                base = parent(candidate, min(depth, len(relative.parts) - 3))
            bases.add(base)
    if any(not base.is_relative_to(root) for base in bases):
        raise ValueError("spec_probe_search_unbounded")
    return bases


def _record_best(chains: dict[str, list[str]], path: str, chain: list[str]) -> None:
    previous = chains.get(path)
    if previous is None or len(chain) < len(previous):
        chains[path] = chain


_ProbeImports = dict[str, tuple[list[str], set[_MemberCall]]]
_FileImports = tuple[dict[str, set[_MemberCall]], bool, set[str], Path]


def _build_result(
    root: Path,
    runner: Callable[..., object],
    interpreter: str,
    sources: _SourceFingerprints,
    runtime_inputs: _RuntimeFingerprints,
    config_files: list[Path],
    config_paths: frozenset[str],
) -> ReachResult:
    hook_root = root / "scripts/hooks"
    payload_root = f"{_PAYLOAD_HOOK_ROOT}/"
    paths: set[str] = set()
    chains: dict[str, list[str]] = {}
    notes: set[str] = set()
    data_roots: set[str] = set()
    opaque_roots: set[str] = set()

    def finish(status: Literal["ok", "degraded"], cause: str = "") -> ReachResult:
        return ReachResult(
            frozenset(paths),
            chains,
            status,
            cause,
            tuple(sorted(notes)),
            frozenset(data_roots - opaque_roots),
            config_paths,
        )

    def record_path(candidate: Path, chain: list[str]) -> list[str]:
        if candidate in sources:
            resolved_name, _, hops = sources[candidate]
            resolved = Path(resolved_name)
        else:
            resolved, hops = _repository_path_and_hops(root, candidate)
        names = dict.fromkeys(
            (candidate.relative_to(root).as_posix(), *(hop for hop, _ in hops), resolved.relative_to(root).as_posix())
        )
        evidence = chain
        for name in names:
            if name != evidence[-1]:
                evidence = [*evidence, name]
            paths.add(name)
            _record_best(chains, name, evidence)
        return evidence

    def record_base(base: Path, chain: list[str], exact: bool) -> None:
        resolved = _repository_path(root, base)
        if resolved == root:
            if not exact:
                raise ValueError("spec_probe_search_unbounded")
            return
        for source in {base.relative_to(root).as_posix(), resolved.relative_to(root).as_posix()}:
            paths.add(source)
            (data_roots if exact else opaque_roots).add(source)
            _record_best(chains, source, chain)

    config_invalid = False
    entrypoints: set[str] = set()
    contexts: dict[str, set[_ProbeContext]] = {}
    configured_commands: list[tuple[str, Path, object, set[str]]] = []

    for config in config_files:
        if config == root / _AGY_PLUGINS_POINTER or not config.is_file():
            continue
        try:
            _, payload = _read_source(root, config)
            document = json.loads(payload) if payload is not None else None
        except (OSError, UnicodeError, json.JSONDecodeError):
            config_invalid = True
            continue
        base_dir: Path | None = None
        if _is_agy_plugin_config(root, config):
            if config.name == "hooks.json":
                base_dir = config.parent
                if not _validate_agy_hooks_document(document):
                    config_invalid = True
                    continue
            if config.name == "mcp_config.json" and not _validate_agy_mcp_config(document):
                config_invalid = True
                continue
        for command, cwd in _commands(document):
            command_paths, valid = _paths_in_command(
                command,
                base_dir=base_dir,
                cwd=cwd,
                root=root,
                sources=sources,
                runtime_inputs=runtime_inputs,
                interpreter=interpreter,
            )
            config_invalid |= not valid
            configured_commands.append((command, config, cwd, set(command_paths)))
            entrypoints.update(command_paths)
            for path, launches in command_paths.items():
                contexts.setdefault(path, set()).update(launches)

    git_hooks = hook_root / "git"
    if git_hooks.is_dir():
        entrypoints.update(
            path.relative_to(root).as_posix() for path in git_hooks.iterdir() if path.is_file() and not path.suffix
        )

    for entrypoint in sorted(entrypoints):
        paths.add(entrypoint)
        chains[entrypoint] = [entrypoint]
        if entrypoint.startswith("scripts/hooks/"):
            twin = payload_root + entrypoint.removeprefix("scripts/hooks/")
            paths.add(twin)
            chains[twin] = [entrypoint, twin]

    if config_invalid:
        for entrypoint in sorted(entrypoints):
            try:
                record_path(root / entrypoint, [entrypoint])
            except (OSError, ValueError):
                continue
        return finish("degraded", "hook_config_invalid")
    if not interpreter and (
        not entrypoints
        or any(path not in contexts or any(not launch.interpreter for launch in contexts[path]) for path in entrypoints)
    ):
        return finish("degraded", "interp_missing")

    modules = _module_files(hook_root)
    github_hooks = root / ".github/hooks"
    if github_hooks.is_dir():
        modules.update(_module_files(github_hooks))
    system_package = root / "packages/workbay-system/workbay_system"
    pending: list[tuple[Path, list[str], _ProbeContext, str | None, set[_MemberCall]]] = []
    probes: dict[_ProbeContext, _ProbeImports] = {}

    def enqueue_scripts(path: Path, chain: list[str], launches: set[_ProbeContext]) -> None:
        script_dir = _repository_path(root, path).parent
        for launch in launches:
            directory = None if {"-I", "-P"}.intersection(launch.flags) else script_dir
            pending.append((path, chain, replace(launch, script_dir=directory), None, set()))

    shell_chains: dict[Path, list[str]] = {}
    default_context = {_ProbeContext(root)}
    for entrypoint in sorted(entrypoints):
        path = root / entrypoint
        launches = contexts.get(entrypoint, default_context)
        sources[path], _ = _read_source(root, path)
        entry_chain = record_path(path, [entrypoint])
        if not path.is_file():
            continue
        if path.suffix == ".py":
            enqueue_scripts(path, entry_chain, launches)
        else:
            inline_sources: list[_InlineSource] = []
            shell_edges: list[tuple[Path, Path]] = []
            console_calls: dict[tuple[Path, str], _ConsoleScript] = {}
            python_flags: dict[tuple[Path, Path], set[tuple[str, ...]]] = {}
            passthrough: list[tuple[int | None, bool]] = []
            try:
                shell_targets = _shell_targets(
                    path,
                    root,
                    inline_sources=inline_sources,
                    passthrough=passthrough,
                    shell_edges=shell_edges,
                    console_calls=console_calls,
                    python_flags=python_flags,
                    sources=sources,
                )
            except (OSError, UnicodeError, ValueError) as exc:
                cause = str(exc)
                if not cause.startswith("shell_hook_unparsed:"):
                    cause = f"shell_hook_unparsed:{entrypoint}:1"
                return finish("degraded", cause)
            if path.name == "_launch_python.sh":
                pass_line, inert = passthrough[0]
                if pass_line is None:
                    return finish("degraded", f"shell_hook_unparsed:{entrypoint}:1")
                for command, config, cwd, command_paths in configured_commands:
                    if entrypoint not in command_paths:
                        continue
                    script = _launcher_script_argument(command, entrypoint, root, config, cwd, inert=inert)
                    if script is None:
                        return finish("degraded", f"shell_hook_unparsed:{entrypoint}:{pass_line}")
                    if script not in entrypoints:
                        enqueue_scripts(root / script, [entrypoint, script], launches)

            edge_map: dict[Path, list[tuple[Path, set[tuple[str, ...]]]]] = {}
            for parent, child in shell_edges:
                edge_map.setdefault(parent.resolve(), []).append((child, python_flags.get((parent, child), {()})))
            start = Path(sources[path][0])
            shell_chains[start] = entry_chain
            queue = [start]
            while queue:
                shell_parent = queue.pop(0)
                parent_chain = shell_chains[shell_parent]
                for child, flags_seen in edge_map.get(shell_parent, []):
                    child_chain = record_path(child, parent_chain)
                    if child.suffix == ".py":
                        child_launches = {replace(launch, flags=flags) for launch in launches for flags in flags_seen}
                        enqueue_scripts(child, child_chain, child_launches)
                    if child.suffix == ".sh":
                        resolved = Path(sources[child][0]) if child in sources else child.resolve()
                        if resolved not in shell_chains:
                            shell_chains[resolved] = child_chain
                            queue.append(resolved)
            for (shell_file, program), script in sorted(console_calls.items()):
                runtime_inputs[root / program] = _runtime_fingerprint(root / program)
                console, requested = _console_launch(root, program, script, interpreter)
                evidence = record_path(script.manifest, shell_chains[shell_file.resolve()])
                if (program, script.module, script.member) == (_WORKBAY_CONSOLE, "workbay.cli", "main"):
                    # The shell parser admits only canon lint here. The probe
                    # resolves the installed dispatcher (or bootstrap fallback).
                    requested.setdefault(script.module, set())
                    requested[_CANON_ENTRY_POINT] = set()
                else:
                    requested.setdefault(script.module, set()).add(_MemberCall(script.member))
                for launch in launches:
                    console_context = replace(
                        console,
                        clear_env=launch.clear_env,
                        env_changes=launch.env_changes,
                        console_module=script.module,
                    )
                    imports = probes.setdefault(console_context, {})
                    for name, members in requested.items():
                        previous, previous_members = imports.get(name, (evidence, set()))
                        imports[name] = (min(previous, evidence, key=len), previous_members | members)
            for shell_file, source_text, flags in inline_sources:
                source_chain = shell_chains.get(
                    shell_file.resolve(), [entrypoint, _relative_path(root, shell_file) or entrypoint]
                )
                for launch in launches:
                    pending.append((shell_file, source_chain, replace(launch, flags=flags), source_text, set()))
            # Keep a shell edge that the parser reported even if it had no
            # executable Python child (for example the launcher's argv pass-through).
            for target in shell_targets:
                target_rel = _relative_path(root, target)
                if target_rel is not None and target.suffix == ".sh":
                    paths.add(target_rel)

    visited: dict[tuple[Path, _ProbeContext, str | None], set[_MemberCall]] = {}
    validated_loads: _ValidatedFileLoads = {}

    @cache
    def read_hook_imports(
        current: Path,
        cwd: Path,
        source_text: str | None,
        selectors: frozenset[_MemberCall],
        safe_path: bool,
    ) -> tuple[dict[Path, set[_MemberCall]], dict[str, set[_MemberCall]], set[Path]]:
        relative = _repository_path(root, current).relative_to(root).as_posix()
        module_name = current.stem
        local_modules: dict[str, Path] = {}
        if current.is_relative_to(hook_root):
            module_name = current.relative_to(hook_root).with_suffix("").as_posix().replace("/", ".")
            local_modules = modules
        elif current.is_relative_to(github_hooks):
            module_name = current.relative_to(github_hooks).with_suffix("").as_posix().replace("/", ".")
            local_modules = modules
        elif current.is_relative_to(system_package):
            name = current.relative_to(system_package).with_suffix("").as_posix().replace("/", ".")
            module_name = f"workbay_system.{name}"
        return _imports(
            current,
            module_name,
            {} if safe_path else local_modules,
            root,
            sources,
            notes,
            called=set(selectors),
            cwd=cwd,
            validated_loads=validated_loads,
            source_text=source_text,
            dispatch_verb="generate-agent-workflows"
            if relative == _OVERLAY_CLI and relative not in entrypoints
            else None,
        )

    while pending:
        current, chain, launch, source_text, selectors = pending.pop()
        relative = _relative_path(root, current)
        visit_key = (current, launch, source_text)
        previous = visited.get(visit_key)
        new_selectors = selectors if previous is None else selectors - previous
        if relative is None or previous is not None and not new_selectors:
            continue
        expanded = selectors if previous is None else previous | selectors
        if len(expanded) > 128 or any(member.name.count(".") >= 16 for member in expanded):
            return finish("degraded", "dynamic_hook_load_unparsed")
        visited[visit_key] = expanded
        chain = record_path(current, chain)
        try:
            local_imports, external_imports, dynamic_reach = read_hook_imports(
                current, launch.cwd, source_text, frozenset(new_selectors), launch.safe_path()
            )
        except ValueError as exc:
            return finish("degraded", str(exc).split(":", 1)[0])
        for target in dynamic_reach:
            record_path(target, chain)
        for child in sorted(local_imports, key=str):
            if _relative_path(root, child) is not None:
                pending.append((child, chain, launch, None, local_imports[child]))
        imports_to_probe = probes.setdefault(launch, {})
        for name, members in external_imports.items():
            evidence, previous_members = imports_to_probe.get(name, (chain, set()))
            imports_to_probe[name] = (min(evidence, chain, key=len), previous_members | members)

    @cache
    def observe(candidate: Path) -> bytes | None:
        sources[candidate], payload = _read_source(root, candidate)
        return payload

    @cache
    def parse(candidate: Path) -> tuple[ast.Module, _AstIndex] | None:
        payload = observe(candidate)
        if payload is None:
            return None
        tree = ast.parse(payload)
        return tree, _AstIndex(tree)

    @cache
    def read_module_imports(
        candidate: Path, cwd: Path, module: str, members: frozenset[_MemberCall]
    ) -> _FileImports | None:
        known_loads = None
        if validated := validated_loads.get((candidate, cwd)):
            fingerprint, tree, index, known_loads = validated
            observe(candidate)
            if sources[candidate] != fingerprint:
                raise ValueError("hook_source_unavailable")
        else:
            parsed = parse(candidate)
            if parsed is None:
                return None
            tree, index = parsed
        qualified = f"{module}.__init__" if candidate.name == "__init__.py" else module
        lifecycle_files: set[str] = set()
        dependencies, opaque = _module_imports(
            tree,
            qualified,
            set(members),
            index=index,
            path=candidate,
            file_targets=lifecycle_files,
            resolved_loads=known_loads,
        )
        return dependencies, opaque, lifecycle_files, Path(sources[candidate][0])

    for launch, imports_to_probe in probes.items():
        selected_interpreter = launch.interpreter or interpreter
        if launch.interpreter:
            executable = Path(launch.interpreter)
            runtime_inputs[executable] = _runtime_fingerprint(executable)
            for directory in (executable.parent, executable.parent.parent):
                venv_config = directory / "pyvenv.cfg"
                runtime_inputs[venv_config] = _runtime_fingerprint(venv_config)
        if imports_to_probe and (
            cause := _probe_reach(
                root,
                runner,
                selected_interpreter,
                launch,
                imports_to_probe,
                observe,
                read_module_imports,
                record_path,
                record_base,
                runtime_inputs,
            )
        ):
            return finish("degraded", cause)
    return finish("ok")


def _probe_reach(
    root: Path,
    runner: Callable[..., object],
    interpreter: str,
    launch: _ProbeContext,
    imports_to_probe: _ProbeImports,
    observe: Callable[[Path], bytes | None],
    read_module_imports: Callable[[Path, Path, str, frozenset[_MemberCall]], _FileImports | None],
    record_path: Callable[[Path, list[str]], list[str]],
    record_base: Callable[[Path, list[str], bool], None],
    runtime_inputs: _RuntimeFingerprints,
) -> str:
    command = [
        interpreter,
        *launch.flags,
        "-c",
        _PROBE_PROGRAM,
        str(launch.script_dir) if launch.script_dir is not None else "",
        json.dumps(sorted(imports_to_probe)),
    ]
    options: dict[str, object] = {}
    if launch.clear_env or launch.env_changes:
        environment = {} if launch.clear_env else dict(os.environ)
        for name, value in launch.env_changes:
            if value is None:
                environment.pop(name, None)
            else:
                environment[name] = value
        options["env"] = environment
    for timeout in (REACH_PROBE_TIMEOUT_SECONDS, REACH_PROBE_RETRY_SECONDS):
        try:
            completed = runner(
                command,
                cwd=str(launch.cwd),
                capture_output=True,
                text=True,
                timeout=timeout,
                **options,
            )
            break
        except subprocess.TimeoutExpired:
            continue
        except OSError:
            return "spec_probe_failed"
    else:
        return "spec_probe_timeout"
    if getattr(completed, "returncode", 1) != 0:
        return "spec_probe_failed"
    stdout = getattr(completed, "stdout", "")
    if isinstance(stdout, bytes):
        try:
            stdout = stdout.decode("utf-8")
        except UnicodeError:
            return "spec_probe_failed"
    try:
        result = json.loads(stdout)
    except (TypeError, json.JSONDecodeError):
        return "spec_probe_failed"
    if not isinstance(result, dict) or set(result) != set(imports_to_probe):
        return "spec_probe_failed"

    search_roots: set[Path] = set()
    origin_bases: dict[str, set[Path]] = {}
    origins: dict[str, set[Path]] = {}
    package_locations: dict[str, set[Path]] = {}
    missing_specs: set[str] = set()
    runtime_paths: dict[Path, bool] = {}
    top_origins: dict[str, Path] = {}
    reported_origins: dict[str, Path] = {}
    reported_locations: dict[str, tuple[Path, ...]] = {}
    extension_suffixes = importlib.machinery.EXTENSION_SUFFIXES
    non_path_tops: set[str] = set()
    chains_by_module = {name: chain for name, (chain, _) in imports_to_probe.items()}
    called_members = {name: members for name, (_, members) in imports_to_probe.items()}
    external_tops: set[str] = set()
    pending_names = deque(name for name in imports_to_probe if name != _CANON_ENTRY_POINT)
    queued = set(pending_names)
    console_modules = {launch.console_module} if launch.console_module is not None else set()

    def enqueue(name: str) -> None:
        if name not in queued:
            pending_names.append(name)
            queued.add(name)

    def request(name: str, members: set[_MemberCall], chain: list[str]) -> None:
        current = chains_by_module.get(name)
        selected = called_members.setdefault(name, set())
        expanded = selected | members
        if any(member.name == "*" or member.name.count(".") >= 16 for member in expanded):
            expanded = {_MemberCall("*")}
        elif len(expanded) > 128:
            expanded = {_MemberCall(member.name) for member in expanded}
        if current is None or expanded != selected:
            enqueue(name)
        called_members[name] = expanded
        _record_best(chains_by_module, name, chain)

    def in_repo_search_path(candidate: Path) -> bool:
        if not candidate.is_relative_to(root):
            return False
        if candidate.is_relative_to(root / ".venv") and _relative_path(root, candidate) is None:
            return False
        observe(candidate)
        return True

    def observe_runtime(candidate: Path) -> None:
        if candidate not in runtime_inputs:
            runtime_inputs[candidate] = _runtime_fingerprint(candidate)

    for requested in sorted(imports_to_probe):
        value = result[requested]
        if not isinstance(value, dict):
            return "spec_probe_failed"
        name = requested
        origin = value.get("origin")
        locations = value.get("submodule_search_locations")
        has_location = value.get("has_location", False)
        loaded = value.get("loaded", {})
        search_paths = value.get("search_paths", [])
        mapped = value.get("mapped_packages", {})
        search_bounded = value.get("search_bounded", True)
        suffixes = value.get("extension_suffixes", extension_suffixes)
        non_path_modules = value.get("non_path_modules", [])
        if origin is not None and not isinstance(origin, str):
            return "spec_probe_failed"
        if locations is not None and (
            not isinstance(locations, list) or not all(isinstance(location, str) for location in locations)
        ):
            return "spec_probe_failed"
        if (
            not isinstance(has_location, bool)
            or not isinstance(loaded, dict)
            or not all(isinstance(key, str) and isinstance(item, str) for key, item in loaded.items())
            or not isinstance(search_paths, list)
            or not all(isinstance(search_path, str) for search_path in search_paths)
            or not isinstance(mapped, dict)
            or not all(
                isinstance(package, str)
                and all(part.isidentifier() for part in package.split("."))
                and isinstance(directories, list)
                and all(isinstance(directory, str) for directory in directories)
                for package, directories in mapped.items()
            )
            or not isinstance(search_bounded, bool)
            or not isinstance(suffixes, list)
            or not all(isinstance(suffix, str) and suffix.startswith(".") and "/" not in suffix for suffix in suffixes)
            or not isinstance(non_path_modules, list)
            or not all(isinstance(module, str) for module in non_path_modules)
        ):
            return "spec_probe_failed"

        if not search_bounded:
            return "spec_probe_search_unbounded"
        if origin and origin not in {"built-in", "frozen"}:
            origin = str(launch.cwd / origin)
        extension_suffixes = suffixes
        non_path_tops.update(non_path_modules)
        for search_path in search_paths:
            candidate = launch.cwd / search_path
            in_repo = in_repo_search_path(candidate)
            runtime_paths[candidate] = in_repo
            if not in_repo:
                observe_runtime(candidate)
            if in_repo:
                if candidate.is_file():
                    return "spec_probe_search_unbounded"
                search_roots.add(candidate)
        for package, directories in mapped.items():
            for directory in directories:
                mapped_path = root / directory
                if in_repo_search_path(mapped_path):
                    package_locations.setdefault(package, set()).add(mapped_path)
        if name == _CANON_ENTRY_POINT:
            entry = value.get("entry_point")
            if entry is None:
                continue
            if (
                not isinstance(entry, list)
                or len(entry) != 2
                or not isinstance(entry[0], str)
                or not all(part.isidentifier() for part in entry[0].split("."))
                or entry[1] is not None
                and (not isinstance(entry[1], str) or not all(part.isidentifier() for part in entry[1].split(".")))
            ):
                return "spec_probe_failed"
            name, member = entry
            console_modules.add(name)
            subcommand = value.get("bootstrap_subcommand")
            if subcommand is not None and (subcommand != "canon" or (name, member) != (_BOOTSTRAP_CLI_MODULE, "main")):
                return "spec_probe_failed"
            arguments = _CallArguments(frozenset(), bootstrap_subcommand=subcommand) if subcommand is not None else None
            request(
                name, {_MemberCall(member, arguments)} if member is not None else set(), chains_by_module[requested]
            )
        if locations is not None:
            locations = [str(launch.cwd / location) for location in locations]
            reported_locations[name] = tuple(Path(location) for location in locations)
        local_locations = set()
        for location in locations or ():
            directory = root / location
            if in_repo_search_path(directory):
                local_locations.add(directory)
            else:
                observe_runtime(directory)
        if local_locations:
            package_locations.setdefault(name, set()).update(local_locations)
        if origin is None and locations is None:
            missing_specs.add(name)
        elif "." not in name:
            if origin in {"built-in", "frozen"}:
                non_path_tops.add(name)
            elif origin is not None and has_location:
                top_origins[name] = root / origin
        chain = chains_by_module[name]
        for imported_name, imported_origin in loaded.items():
            if all(part.isidentifier() for part in imported_name.split(".")):
                origin_path = root / imported_origin
                if "." not in imported_name:
                    top_origins.setdefault(imported_name, origin_path)
                if origin_path.is_relative_to(root) and _relative_path(root, origin_path) is not None:
                    origins.setdefault(imported_name, set()).add(origin_path)
                    request(imported_name, set(), chain)
                    base = origin_bases.setdefault(imported_name.partition(".")[0], set())
                    base.update(_source_trees(imported_origin, None, imported_name, root))
        source_bases = _source_trees(origin, locations, name, root)
        origin_bases.setdefault(name.partition(".")[0], set()).update(source_bases)
        candidate = root / origin if origin and origin not in {"built-in", "frozen"} else None
        if candidate is not None and has_location:
            reported_origins[name] = candidate
        exact = bool(
            has_location
            and candidate is not None
            and candidate.suffix == ".py"
            and candidate.is_file()
            and _relative_path(root, candidate) is not None
        )
        if candidate is not None and candidate.is_relative_to(root):
            if not candidate.is_relative_to(root / ".venv") or _relative_path(root, candidate) is not None:
                chain = record_path(candidate, chain)
                if exact:
                    origins.setdefault(name, set()).add(candidate)
        elif has_location or origin in {"built-in", "frozen"}:
            external_tops.add(name.split(".", 1)[0])
        for base in source_bases:
            if base == root and local_locations and not exact:
                for location in local_locations:
                    record_base(location, chain, False)
            else:
                record_base(base, chain, exact and (locations is None or len(locations) == 1))

    # Match installed search directories in both forms so an editable symlink
    # into repository source still gets the repository-source checks.
    venv_site_packages: dict[Path, Path] = {}
    for base in search_roots:
        if _VENV_SITE_PACKAGES.fullmatch(base.relative_to(root).as_posix()):
            resolved = _repository_path(root, base)
            if _VENV_SITE_PACKAGES.fullmatch(resolved.relative_to(root).as_posix()):
                venv_site_packages[base] = resolved

    for base, in_repo in runtime_paths.items():
        if launch.interpreter and base.name in {"site-packages", "dist-packages"}:
            runtime_inputs[base] = _runtime_fingerprint(base)
            for pattern in ("*.pth", "__editable__*.py"):
                for metadata in base.glob(pattern):
                    runtime_inputs[metadata] = _runtime_fingerprint(metadata)
        if _CANON_ENTRY_POINT in imports_to_probe:
            # Entry point discovery can also see metadata supplied on PYTHONPATH.
            runtime_inputs[base] = _runtime_fingerprint(base)
            for pattern in ("*.dist-info", "*.egg-info"):
                for distribution in base.glob(pattern):
                    metadata = distribution / "entry_points.txt"
                    if in_repo:
                        observe(metadata)
                    else:
                        runtime_inputs[metadata] = _runtime_fingerprint(metadata)

    @cache
    def find_in_directory(base: Path) -> importlib.machinery.FileFinder | zipimport.zipimporter | None:
        if base.is_dir():
            return importlib.machinery.FileFinder(
                str(base),
                (importlib.machinery.ExtensionFileLoader, extension_suffixes),
                (importlib.machinery.SourceFileLoader, importlib.machinery.SOURCE_SUFFIXES),
                (importlib.machinery.SourcelessFileLoader, importlib.machinery.BYTECODE_SUFFIXES),
            )
        try:
            return zipimport.zipimporter(str(base))
        except zipimport.ZipImportError:
            return None

    @cache
    def runtime_lookup(module: str) -> tuple[Path | None, tuple[Path, ...], tuple[Path, ...]]:
        # Resolve new imports in the runtime's observed path order. A namespace
        # accumulates locations until a regular module or package wins.
        if module in non_path_tops:
            return None, (), ()
        parent, _, member = module.rpartition(".")
        namespace_parent = False
        if parent:
            directories = reported_locations.get(parent)
            if directories is None:
                parent_origin, directories, _ = runtime_lookup(parent)
                namespace_parent = parent_origin is None
            else:
                namespace_parent = parent not in reported_origins
        else:
            directories = tuple(runtime_paths)
        searched = []
        namespaces = []
        for base in directories:
            searched.append(base)
            if namespace_parent and (not base.is_relative_to(root) or _relative_path(root, base) is None):
                # Adding a child can change the winner without modifying the
                # sys.path entry above this namespace directory.
                observe_runtime(base)
                observe_runtime(base / member)
                observe_runtime(base / f"{member}.py")
            finder = find_in_directory(base)
            if finder is None or (spec := finder.find_spec(module)) is None:
                continue
            locations = [Path(location) for location in spec.submodule_search_locations or ()]
            if spec.origin is not None:
                origin = Path(spec.origin)
                if not origin.is_relative_to(root):
                    observe_runtime(origin)
                return origin, tuple(locations), tuple(searched)
            for location in locations:
                if not location.is_relative_to(root) or _relative_path(root, location) is None:
                    observe_runtime(location)
            namespaces.extend(locations)
        return None, tuple(namespaces), tuple(searched)

    # A spec origin establishes a base for its own top-level name. Only
    # sys.path entries can supply unrelated top-level imports by directory.
    known_bases: dict[str, set[Path]] = {}

    def matching_bases(top: str) -> set[Path]:
        if top not in known_bases:
            bases = search_roots | origin_bases.get(top, set())
            known_bases[top] = {base for base in bases if (base / top).is_dir() or (base / f"{top}.py").is_file()}
        return known_bases[top]

    def runtime_precedence(top: str) -> tuple[set[Path], set[Path]]:
        if top in non_path_tops:
            return set(), set()
        origin = top_origins.get(top)
        earlier: set[Path] = set()
        later: set[Path] = set()
        selected = False
        for base, in_repo in runtime_paths.items():
            if origin is not None and (
                origin.is_relative_to(base / top) or origin.parent == base and origin.name.startswith(f"{top}.")
            ):
                selected = True
            elif in_repo:
                (later if selected else earlier).add(base)
        return earlier, later

    seen_members: dict[str, frozenset[_MemberCall]] = {}
    while pending_names:
        module = pending_names.popleft()
        queued.remove(module)
        selectors = frozenset(called_members[module])
        previous = seen_members.get(module)
        if previous == selectors:
            continue
        seen_members[module] = selectors
        new_selectors = selectors if previous is None else selectors - previous
        chain = chains_by_module[module]
        parts = module.split(".")
        top = parts[0]
        for count in range(1, len(parts)):
            request(".".join(parts[:count]), set(), chain)
        if top not in top_origins and top not in non_path_tops:
            runtime_origin, _, _ = runtime_lookup(top)
            if runtime_origin is not None:
                top_origins[top] = runtime_origin
                if _relative_path(root, runtime_origin) is None:
                    external_tops.add(top)
        candidates = set(origins.get(module, ()))
        matching = matching_bases(top)
        # A missing spec can become an import after a patch adds its file.
        # When no package directory exists, keep prospective locations in
        # each bounded source root, except for already resolved external tops.
        search_bases = matching
        if top in non_path_tops:
            search_bases = set()
        elif top not in external_tops and (
            module in missing_specs or not matching and top not in sys.stdlib_module_names
        ):
            search_bases = search_roots | origin_bases.get(top, set())
        earlier, later = runtime_precedence(top)
        search_bases = search_bases - later
        if len(parts) == 1:
            # A new module or package can supersede the selected top-level
            # import even when an earlier search root has no match today.
            search_bases.update(earlier)
        planned: dict[Path, Path] = {}
        winner, _, searched = runtime_lookup(module)
        eligible_dirs = None
        if (winner is not None or len(parts) > 1 and searched) and reported_origins.get(module, winner) == winner:
            eligible_dirs = set(searched)

        def plan(prefix: Path, base: Path, include_module: bool = True) -> None:
            if eligible_dirs is not None and prefix.parent not in eligible_dirs:
                return
            initializer = prefix / "__init__.py"
            planned.setdefault(initializer, base)
            # A regular package wins over its same-directory module.
            if include_module and observe(initializer) is None:
                planned.setdefault(prefix.with_suffix(".py"), base)

        for base in search_bases:
            plan(base.joinpath(*parts), base)
        for count in range(1, len(parts) + 1):
            for location in package_locations.get(".".join(parts[:count]), ()):
                if location.suffix == ".py":
                    if count == len(parts):
                        planned[location] = location.parent
                    continue
                prefix = location.joinpath(*parts[count:])
                plan(prefix, location, include_module=count < len(parts) or not location.is_dir())
        for candidate, base in planned.items():
            payload = observe(candidate)
            evidence = record_path(candidate, chain)
            if payload is not None:
                record_base(base, evidence, True)
                candidates.add(candidate)
        for candidate in sorted(candidates):
            evidence = record_path(candidate, chain)
            if candidate.suffix != ".py":
                continue
            try:
                imported = read_module_imports(candidate, launch.cwd, module, new_selectors)
            except SyntaxError:
                for base in _source_trees(str(candidate), None, module, root):
                    record_base(base, evidence, False)
                continue
            if imported is None:
                continue
            dependencies, opaque, lifecycle_files, resolved = imported
            if opaque:
                if module in console_modules:
                    return "dynamic_hook_load_unparsed"
                if not any(
                    candidate.is_relative_to(base) and resolved.is_relative_to(installed)
                    for base, installed in venv_site_packages.items()
                ):
                    return "spec_probe_search_unbounded"
            for dependency, members in dependencies.items():
                request(dependency, members, evidence)
            if lifecycle_files:
                lifecycle_dirs = {
                    root / "scripts/workbay_lifecycle",
                    (root / _PAYLOAD_HOOK_ROOT).with_name("workbay_lifecycle"),
                }
                if override := os.environ.get("WORKBAY_LIFECYCLE_DIR"):
                    override_path = Path(os.path.abspath(root / override))
                    if override_path.is_relative_to(root):
                        lifecycle_dirs.add(override_path)
                for directory in lifecycle_dirs:
                    for filename in lifecycle_files:
                        target = directory / filename
                        payload = observe(target)
                        reached = record_path(target, evidence)
                        if payload is not None:
                            name = target.stem
                            known = origins.setdefault(name, set())
                            if target not in known:
                                known.add(target)
                                request(name, set(), reached)
                                seen_members.pop(name, None)
                                enqueue(name)

    return ""


def hook_reach_set(
    repo_root: str | Path,
    *,
    runner: Callable[..., object] = subprocess.run,
) -> ReachResult:
    """Return hook entrypoints and their repository-local import paths.

    A failed interpreter/spec probe is explicitly degraded. Callers must treat
    every ``packages/*/src/**`` path as reachable in that state.
    """
    config_paths: set[str] = set()
    try:
        root = Path(repo_root).resolve()
        config_files = _config_files(root)
    except (OSError, RuntimeError, ValueError):
        return ReachResult(frozenset(), {}, "degraded", "hook_config_invalid")
    config_valid = True
    pointer = root / _AGY_PLUGINS_POINTER
    if pointer in config_files:
        try:
            resolved = _repository_path(root, pointer)
            if resolved.is_file():
                discovered, config_valid = _agy_pointer_plugin_configs(root, resolved)
                config_files = sorted(set(config_files + discovered))
        except (OSError, RuntimeError, ValueError):
            config_valid = False
    for path in config_files:
        config_paths.add(path.relative_to(root).as_posix())
        try:
            config_paths.add(_repository_path(root, path).relative_to(root).as_posix())
        except (OSError, RuntimeError, ValueError):
            config_valid = False
    if not config_valid:
        return ReachResult(frozenset(), {}, "degraded", "hook_config_invalid", config_paths=frozenset(config_paths))

    try:
        _repository_path(root, root / "scripts/hooks/_interp.py")
        interpreter = _resolve_hook_interpreter(root)
        key = _content_key(root, interpreter, config_files)
        root_key = str(root)
        cached = _CACHE.get(root_key)
        if cached is not None and cached[0] == key:
            _, previous, source_inputs, runtime_inputs = cached
            if all(_runtime_fingerprint(path) == fingerprint for path, fingerprint in runtime_inputs.items()) and all(
                _read_source(root, path)[0] == fingerprint for path, fingerprint in source_inputs.items()
            ):
                return previous
        sources: _SourceFingerprints = {}
        runtime_inputs = {}
        result = _build_result(
            root, runner, interpreter, sources, runtime_inputs, config_files, frozenset(config_paths)
        )
    except RecursionError:
        result = ReachResult(frozenset(), {}, "degraded", "hook_parse_failed", config_paths=frozenset(config_paths))
    except (OSError, RuntimeError, ValueError) as exc:
        cause = str(exc)
        if cause not in {"spec_probe_search_unbounded", "hook_path_outside_repository"}:
            cause = "hook_source_unavailable"
        result = ReachResult(frozenset(), {}, "degraded", cause, config_paths=frozenset(config_paths))
    else:
        if result.status == "ok":
            _CACHE[root_key] = (key, result, sources, runtime_inputs)
    return result


def _clear_hook_reach_cache() -> None:
    """Private test seam for isolating process-cache assertions."""
    _CACHE.clear()
