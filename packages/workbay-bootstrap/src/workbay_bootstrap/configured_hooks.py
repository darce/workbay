"""Materialize the bounded native hook closure selected by actual Claude settings.

No configured command or payload module runs here. The catalogue describes
imports (including optional imports), reviewed dynamic loaders, and shell
sources/handlers. A dependency change requires a deliberate catalogue update.
File readiness does not qualify the consumer's Python runtime or its harness.
"""

from __future__ import annotations

import ast
import hashlib
import importlib.metadata as metadata
import json
import os
import re
import secrets
import stat
import sys
from contextlib import ExitStack, suppress
from pathlib import Path

from . import hook_helpers as fs

_payload_root = fs._payload_root
_Refused = fs._Refused

# Static imports, separately from path loaders and shell edges below. Keeping
# these distinct detects a missing optional import rather than silently pruning
# it from the closure when the installed payload changes.
_IMPORTS = {
    "_active_task_context.py": ("_worktree_identity.py",),
    "_agy_hook_adapter.py": (),
    "_bash_isolation_guard.py": ("_branch_isolation_guard.py", "_harness_protocol.py", "_shell_tool_payload.py"),
    "_branch_isolation_guard.py": ("_harness_protocol.py",),
    "_guard_main_branch_inline.py": ("_branch_isolation_guard.py", "_harness_protocol.py", "_interp.py"),
    "_harness_protocol.py": (),
    "_hook_failure_sink.py": (),
    "_interp.py": (),
    "_make_goal_closure.py": (),
    "_protocol.py": ("_interp.py",),
    "_run_guard.py": (),
    "_shell_tool_payload.py": (),
    "_worktree_drift.py": (
        "_active_task_context.py",
        "_bash_isolation_guard.py",
        "_harness_protocol.py",
        "_protocol.py",
    ),
    "_worktree_identity.py": (),
    "ace-detect.py": (),
    "advise-worktree-cd.py": ("_active_task_context.py", "_protocol.py"),
    "capture-agent-errors.py": ("_hook_failure_sink.py", "_interp.py", "_protocol.py", "resolve_handoff_src.py"),
    "coherence-self-check.py": (),
    "filter-test-output.py": ("_protocol.py",),
    "guard-agent-remote-only-implementation.py": (),
    "guard-bash-lifecycle-primitives.py": ("_active_task_context.py",),
    "guard-bash-main-branch.py": (
        "_bash_isolation_guard.py",
        "_harness_protocol.py",
        "_interp.py",
        "_protocol.py",
        "_worktree_identity.py",
    ),
    "guard-bash-remote-agent-cli.py": (),
    "guard-bash-remote-gate-routing.py": (),
    "guard-codemap-first.py": (),
    "guard-generated-render-write.py": ("_protocol.py", "resolve_handoff_src.py"),
    "guard-network-sourced-authority.py": ("_protocol.py",),
    "guard-rationale-size.py": ("_protocol.py",),
    "guard-review-finding-resolve.py": ("_protocol.py",),
    "guard-task-plan-findings.py": ("_protocol.py", "resolve_handoff_src.py"),
    "record-file-touch.py": ("_hook_failure_sink.py", "_interp.py", "_protocol.py", "resolve_handoff_src.py"),
    "resolve_handoff_src.py": (),
    "slim-handoff-response.py": ("_protocol.py",),
    "validate-mcp-dict-params.py": ("_protocol.py",),
}
# A finite catalogue cannot soundly analyze arbitrary Python (aliases, exec,
# string programs and subprocess paths included). Accept the reviewed native
# executable syntax only. Comments/formatting may vary; any new executable
# syntax requires auditing its closure and updating this catalogue. A future
# package with different syntax receives source_catalog refusal, never a partial
# "ready" receipt. The receipt separately hashes the actual source bytes.
# Representation executable-ast@2 (CPython 3.12 ast.dump): the published wheel
# build scrubs internal references from comments and docstrings, so docstring
# text is elided while its slot stays. All other constants are fingerprinted.
_PYTHON_AST = {
    "_active_task_context.py": "0f59234056420efac0baa6fdafcf1698544400450dc152adf8eac039e931f0b1",
    "_agy_hook_adapter.py": "ca305fb5e7b2b97c949ba88a1e340221277b1fa50e6520ba26c99d398200ef79",
    "_bash_isolation_guard.py": "3e95e9c283e65da69502493f5d3aed5a9ca4b925539aeb75d664c1f5f886caa0",
    "_branch_isolation_guard.py": "4eae677cc52e4836453dcceacc53383df00a2e423e129da370e50c7c0f95e0c4",
    "_guard_main_branch_inline.py": "078d97a2de9c1253e2b99823508d2fb5543c54d2210dd8ed596230d36fd29015",
    "_harness_protocol.py": "24d768090bcfd01cc53686591a396222ba18c2271d7f28f2637d3388c60264bf",
    "_hook_failure_sink.py": "3365ce251ba017b15ec00ec51b7e08b38ceaf53a6f901b3e025f270b8676d827",
    "_interp.py": "4401731a29d21dc889722af547a4137d1340a6c83ff3399b78aedc6375b1d5f3",
    "_make_goal_closure.py": "cadd991ea860fbcc68e1fe91446210f140dd69318712467dd2418671268ac910",
    "_protocol.py": "126352024362dc2d37e266f0b73637b4809450aba66a67a95b98e482efa18529",
    "_run_guard.py": "b985c8c5d9c6db91436f5641d2166197bde7cf9197b121696de4b46888a89ebb",
    "_shell_tool_payload.py": "42c67883b3c399f2e80a31316d604d5828ef20882f0a011788d2ec3ba87a4cf3",
    "_worktree_drift.py": "89d51424e6e55c43da823c5b9c97ae3350223a691fddb805570a0d0cd47abb80",
    "_worktree_identity.py": "2e536f49d0420e04bb3affdde6088ee0e52860b3b1f4d8add2ecb5316edd9213",
    "ace-detect.py": "d3b9372d53cf3bb290f1941ba7ceddd51456c68743277cc42a0b5495f3df8ad2",
    "advise-worktree-cd.py": "3b6d5aa602ed9f587f6485c04f0bfa2f8ca6319dba78df7618930026e8e8f5f7",
    "capture-agent-errors.py": "e2f5a3072e79aba902385afbaf93acd23e1d5116be7eaa059275507dbdec25c1",
    "coherence-self-check.py": "520a67347b0073e937080d091e16655bb774703f9d1eeda1cb30699cccde410e",
    "filter-test-output.py": "a2603ce08d2606fcbda9bef579a399683395416f0b89fc908b602d122e74a2f0",
    "guard-agent-remote-only-implementation.py": "463385c499199e6e464f6247f1e9c4b4d0c747292f55dc21363422e5347a34f3",
    "guard-bash-lifecycle-primitives.py": "dd911923323c7e7d643cbfe90d572a34aeb4d3146a306a1e14019920abcd3140",
    "guard-bash-main-branch.py": "fb381721dae97d9b2f2b10515483c56f469a516cc3139dd905b131b74726f130",
    "guard-bash-remote-agent-cli.py": "104846d93b411e81e19e6a3679bc9c2c17680600866a604502d4fd2e8a077da7",
    "guard-bash-remote-gate-routing.py": "15435d0c24f18a9d2bb2a94b68383df5967485a1771430fb8c3c8ca2638b1e2f",
    "guard-codemap-first.py": "9d9ed4b56eb5c7b05f60bc4baca6ff024dcacdb59e110b6f5c0d69840f3dd893",
    "guard-generated-render-write.py": "71c88cf3b5e0373472890f8f6e7e382a6f1e1aff818442313d2ebf0b2ac0d2c8",
    "guard-network-sourced-authority.py": "cdf526605afe080d6e64c1ba406bcf2742e6f6015786937d79c5662a8c709153",
    "guard-rationale-size.py": "a5ac3bf5bc03003631487f5217fe2f7e38a65bd94cd6f78430d391acdcf44762",
    "guard-review-finding-resolve.py": "2806d0fb30da8ab67624aa4311cb5bedd215586339cd14500866b43b8c1387c1",
    "guard-task-plan-findings.py": "ffa6ee95abd87182ba142605789eb966aa9e3e92c593f8ce1e1b92c12b596e31",
    "record-file-touch.py": "503ad04defcf6f14b24a9d81a9c53d32384c7ef56e633a874a31cec3dddd56fc",
    "resolve_handoff_src.py": "467cc14de9d05020be3159a173da67810f1b917a064893d6c23363731c372662",
    "slim-handoff-response.py": "baa84f9a4960dafee61a5afd128ab7a8de97484b9a147e65156ba9c20fde2d25",
    "validate-mcp-dict-params.py": "f65d922755b064046b51d9131e876e6b9f35219f212a958dbe011cf3e26debb9",
}

_PATH_DEPS = {
    "_run_guard.py": ("_interp.py", "resolve_handoff_src.py", "guard-codemap-first.py"),
    "_worktree_drift.py": ("_shell_tool_payload.py",),
    "capture-agent-errors.py": ("_shell_tool_payload.py",),
    "filter-test-output.py": ("_shell_tool_payload.py",),
    "guard-bash-lifecycle-primitives.py": ("_shell_tool_payload.py", "_harness_protocol.py"),
    "guard-bash-main-branch.py": ("_shell_tool_payload.py",),
    "guard-bash-remote-agent-cli.py": (
        "_agy_hook_adapter.py",
        "_remote_agent_clis.json",
        "_shell_tool_payload.py",
    ),
    "guard-bash-remote-gate-routing.py": ("_make_goal_closure.py", "_shell_tool_payload.py"),
    "guard-codemap-first.py": ("_shell_tool_payload.py",),
    "guard-main-branch.sh": ("_resolve_repo_root.sh", "_guard_main_branch_inline.py", "_active_task_context.py"),
    "guard-worktree-drift.sh": ("_resolve_repo_root.sh", "_worktree_drift.py"),
}
_SHELL_DIGESTS = {
    "_launch_python.sh": "686ed0477dff01954320a4e08d37e20e0b6847c26246debe6253021cc5398459",
    "_resolve_repo_root.sh": "d5a5c8005f59fc3137515a908fceac340b18f70e42ff3ac32b13afdcf0421cde",
    "guard-main-branch.sh": "ccf2387d2d079e77c8904e9da5cd8e8a4e7766b80f8e30b05ea340447d39f5ef",
    "guard-worktree-drift.sh": "6df4312d69dda7df0a4263151e55c8e9f21e617737884aef2bfc540087e0303f",
}
_DATA_DIGESTS = {
    "_remote_agent_clis.json": "e3780e1218f20b52df3dbd138eb748c418cab1325e113cea4c4c7b3c9335994a",
}
_TASK_PROBE_GUARDS = frozenset({"guard-main-branch.sh", "guard-worktree-drift.sh"})
_CLOSED_GUARDS = _TASK_PROBE_GUARDS | {
    "guard-agent-remote-only-implementation.py",
    "guard-bash-lifecycle-primitives.py",
    "guard-bash-main-branch.py",
    "guard-bash-remote-agent-cli.py",
    "guard-bash-remote-gate-routing.py",
    "guard-codemap-first.py",
    "guard-generated-render-write.py",
    "guard-network-sourced-authority.py",
    "guard-rationale-size.py",
    "guard-review-finding-resolve.py",
    "guard-task-plan-findings.py",
    "validate-mcp-dict-params.py",
}
_ENTRYPOINTS = _CLOSED_GUARDS | {
    "ace-detect.py",
    "advise-worktree-cd.py",
    "capture-agent-errors.py",
    "coherence-self-check.py",
    "ensure-agent-surfaces.sh",
    "filter-test-output.py",
    "record-file-touch.py",
    "slim-handoff-response.py",
}
_EXTERNAL = {"workbay_protocol": "workbay-protocol", "workbay_handoff_mcp": "mcp-workbay-handoff", "yaml": "PyYAML"}
_CONFIG_NAMES = ("settings.json", "settings.local.json")
_ANCHOR = '"$CLAUDE_PROJECT_DIR/scripts/hooks/'
_COMMAND = re.compile(r'(bash|python3) "\$CLAUDE_PROJECT_DIR/scripts/hooks/([A-Za-z0-9_-]+\.(?:sh|py))"')
_WRAPPED_PREFIX = _ANCHOR + '_launch_python.sh" ' + _ANCHOR + '_run_guard.py" --fail-mode=closed '
_LEGACY_WRAPPED = _WRAPPED_PREFIX + "--policy-aware " + _ANCHOR + 'guard-codemap-first.py"'
_WRAPPED = re.compile(
    re.escape(_WRAPPED_PREFIX)
    + r"(--policy-aware )?"
    + re.escape(_ANCHOR)
    + r'([A-Za-z0-9_-]+\.(?:sh|py))"( [0-9]+(?:\.[0-9]+)?(?:e[+-][0-9]+)?)? \|\| exit 2'
)


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _stamp(info: os.stat_result) -> tuple:
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_mode)


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise _Refused(f"config_invalid: duplicate JSON key {key}")
        result[key] = value
    return result


def _wrapped_handler(command: str) -> str | None:
    # Preserve the original consumer codemap binding. New bindings must match
    # the rendered wrapper and name a reviewed guard with its supported arguments.
    if command == _LEGACY_WRAPPED:
        return "guard-codemap-first.py"
    match = _WRAPPED.fullmatch(command)
    if match is None:
        return None
    policy_flag, name, deadline = match.groups()
    if (
        name not in _CLOSED_GUARDS
        or bool(policy_flag) != (name == "guard-codemap-first.py")
        or (deadline is not None and name not in _TASK_PROBE_GUARDS)
    ):
        return None
    return name


def _commands(data: bytes, path: str) -> set[str]:
    try:
        config = json.loads(data, object_pairs_hook=_unique_object)
    except (ValueError, UnicodeError) as exc:
        raise _Refused(f"config_invalid: {path}: {exc}") from exc
    if not isinstance(config, dict) or not isinstance(config.get("hooks", {}), dict):
        raise _Refused(f"config_invalid: expected object with hooks object: {path}")
    selected = set()
    for event, bindings in config.get("hooks", {}).items():
        if event not in {"PreToolUse", "PostToolUse", "SessionStart", "UserPromptSubmit", "Stop"} or not isinstance(
            bindings, list
        ):
            raise _Refused(f"config_invalid: unsupported hook event/shape: {path}: {event}")
        for binding in bindings:
            if not isinstance(binding, dict) or not isinstance(binding.get("hooks"), list):
                raise _Refused(f"config_invalid: expected hook binding: {path}: {event}")
            for hook in binding["hooks"]:
                if (
                    not isinstance(hook, dict)
                    or hook.get("type") != "command"
                    or not isinstance(hook.get("command"), str)
                ):
                    raise _Refused(f"config_command: only bounded native command hooks are supported: {path}: {event}")
                command = hook["command"]
                if (name := _wrapped_handler(command)) is not None:
                    selected.update(("_launch_python.sh", "_run_guard.py", name))
                    continue
                match = _COMMAND.fullmatch(command)
                if match is None:
                    raise _Refused(f"config_command: unsupported command syntax: {path}: {event}")
                interpreter, name = match.groups()
                if name not in _ENTRYPOINTS or (interpreter != ("bash" if name.endswith(".sh") else "python3")):
                    raise _Refused(f"config_command: unknown native command/path: {name}")
                selected.add(name)
    return selected


def _config_snapshot(root: int, stack: ExitStack):
    directory = fs._existing_directory(root, ".claude", stack)
    if directory is None:
        raise _Refused("config_missing: .claude/settings.json or settings.local.json required")
    snapshots, selected = {}, set()
    for name in _CONFIG_NAMES:
        try:
            data, info = fs._read_file(directory, name)
        except FileNotFoundError:
            snapshots[name] = None
        else:
            snapshots[name] = (data, _stamp(info))
            selected.update(_commands(data, f".claude/{name}"))
    if all(value is None for value in snapshots.values()):
        raise _Refused("config_missing: no actual Claude settings file exists")
    return directory, snapshots, selected


def _recheck_config(root: int, directory: int, snapshots: dict) -> None:
    current = os.open(".claude", fs._DIR_FLAGS, dir_fd=root)
    try:
        if fs._identity(os.fstat(current)) != fs._identity(os.fstat(directory)):
            raise _Refused("config_changed: .claude directory replaced")
        for name, expected in snapshots.items():
            try:
                data, info = fs._read_file(current, name)
            except FileNotFoundError:
                actual = None
            else:
                actual = (data, _stamp(info))
            if actual != expected:
                raise _Refused(f"config_changed: .claude/{name}; retry from stable configuration")
    finally:
        os.close(current)


def _executable_ast(tree: ast.Module) -> str:
    # Only a str literal that is the first statement of a module/class/function
    # body is a docstring. Its text is blanked, never removed: adding, moving or
    # dropping a docstring, or editing any other string, changes the digest.
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.body:
            first = node.body[0]
            if (
                isinstance(first, ast.Expr)
                and isinstance(first.value, ast.Constant)
                and isinstance(first.value.value, str)
            ):
                first.value.value = ""
    return _digest(ast.dump(tree, include_attributes=False).encode())


def _validate_python(name: str, data: bytes) -> set[str]:
    tree = ast.parse(data, filename=name)
    if _executable_ast(tree) != _PYTHON_AST[name]:
        raise _Refused(
            f"source_catalog: native Python syntax changed; audit imports/path/subprocess dependencies before extending catalogue: {name}"
        )
    # The fingerprint bounds all dynamic loaders, their globals, inline programs
    # and subprocess paths. AST import parsing verifies the catalogue edges,
    # including imports nested in functions and optional try/except blocks.
    modules = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            if node.level:
                raise _Refused(f"source_import: unsupported relative import: {name}")
            modules.append(node.module or "")
        elif isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "import_module":
            if not node.args or not isinstance(node.args[0], ast.Constant) or not isinstance(node.args[0].value, str):
                raise _Refused(f"source_import: unbounded dynamic import: {name}")
            modules.append(node.args[0].value)
    local, external = set(), set()
    for module in modules:
        root = module.split(".")[0]
        if root + ".py" in _IMPORTS:
            if module != root:
                raise _Refused(f"source_import: unsupported local package: {name}: {module}")
            local.add(root + ".py")
        elif root in _EXTERNAL:
            external.add(_EXTERNAL[root])
        elif root not in sys.stdlib_module_names:
            raise _Refused(f"source_import: uncatalogued dependency: {name}: {module}")
    if local != set(_IMPORTS[name]):
        raise _Refused(f"source_import: local import catalogue differs: {name}")
    return external


# SessionStart shell surface. Operands of tests, messages and Git tracked-source
# reads are data; a local script that is run, sourced or handed to a launcher is
# a dependency. Anything outside this finite vocabulary refuses.
_SHELL_PATH = re.compile(r"[\w/-]+\.(?:py|sh)\b")
_SHELL_EXECUTOR = re.compile(r"(?m)(?:^|[;|&()]\s*)\s*(?:source\b|\.\s|exec\b|eval\b|bash\b|sh\b|python[\d.]*\b|\$)")
_SHELL_LOADERS = re.compile(
    r"(?:source|\.|exec|eval|command|builtin|enable|alias|trap|env|nohup|nice|timeout|xargs|sudo|doas|time|coproc"
    r"|bash|sh|dash|zsh|ksh|perl|ruby|node|php|lua|uv|uvx|pipx|pip[\d.]*|python[\d.]*)"
)
_SHELL_DATA = frozenset({"[", "[[", "test", "echo", "printf", "cmp", "realpath", "readlink", "dirname", "basename"})
_SHELL_GIT_READS = frozenset({"ls-files", "ls-tree", "cat-file", "rev-parse"})
_SHELL_DECLARE = frozenset({"local", "readonly", "export", "declare", "typeset"})
_SHELL_ENVIRONMENT = frozenset({"PATH", "BASH_ENV", "ENV"})
_SHELL_RESERVED = frozenset({"if", "then", "else", "elif", "fi", "do", "done", "while", "until", "!", "{", "}"})
_SHELL_ASSIGN = re.compile(r"([A-Za-z_]\w*)\+?=(.*)", re.S)
_SHELL_VARIABLE = re.compile(r"\$(?:[A-Za-z_]\w*|[0-9@*#?$!-])")


def _shell_commands(name: str, text: str):
    """Split shell into simple commands of (word, is_redirect_target).

    Quotes are removed; a command substitution is parsed as its own command and
    its raw text stays in the enclosing word, so data flowing through it remains
    visible. Here-documents, backquotes and similar constructs refuse.
    """
    commands, functions = [], set()

    def unsupported(what):
        return _Refused(f"source_shell: unsupported shell construct ({what}): {name}")

    def dollar(i):
        follow = text[i + 1 : i + 2]
        if follow == "(":
            return text[i : (end := parse(i + 2, nested=True))], end
        if follow == "{":
            end = text.find("}", i + 2)
            if end < 0 or any(token in text[i + 2 : end] for token in ("$(", "`", "{")):
                raise unsupported("parameter expansion")
            return text[i : end + 1], end + 1
        if follow in ("'", '"'):
            raise unsupported("dollar quoting")
        match = _SHELL_VARIABLE.match(text, i)
        return (match.group(), match.end()) if match else ("$", i + 1)

    def double(i):
        parts = []
        while i < len(text):
            char = text[i]
            if char == '"':
                return "".join(parts), i + 1
            if char == "`":
                raise unsupported("backquote")
            if char == "$":
                piece, i = dollar(i)
            else:
                piece, i = (text[i + 1 : i + 2], i + 2) if char == "\\" else (char, i + 1)
            parts.append(piece)
        raise unsupported("unterminated quote")

    def parse(i, nested):
        current, word, redirect, depth = [], None, False, 0

        def end_word():
            nonlocal word, redirect
            if word is not None:
                current.append((word, redirect))
                word, redirect = None, False

        def end_command():
            end_word()
            if current:
                commands.append(list(current))
                current.clear()

        while i < len(text):
            char = text[i]
            if char == "\\":
                if text[i + 1 : i + 2] != "\n":
                    word = (word or "") + text[i + 1 : i + 2]
                i += 2
            elif char == "'":
                end = text.find("'", i + 1)
                if end < 0:
                    raise unsupported("unterminated quote")
                word, i = (word or "") + text[i + 1 : end], end + 1
            elif char in '"$':
                piece, i = double(i + 1) if char == '"' else dollar(i)
                word = (word or "") + piece
            elif char == "`":
                raise unsupported("backquote")
            elif char == "#" and word is None:
                end = text.find("\n", i)
                i = len(text) if end < 0 else end
            elif char in " \t":
                end_word()
                i += 1
            elif char in "<>" or text.startswith("&>", i):
                if text.startswith("<<", i) or text[i + 1 : i + 2] == "(":
                    raise unsupported("here-document or process substitution")
                if word is not None and word.isdigit():
                    word = None
                end_word()
                i += 1
                while i < len(text) and text[i] in "<>&|":
                    i += 1
                redirect = True
            elif char in "\n;&|":
                end_command()
                i += 1
            elif char == "(":
                if word is not None and not current:
                    functions.add(word)
                end_command()
                depth, i = depth + 1, i + 1
            elif char == ")":
                end_command()
                i += 1
                if depth:
                    depth -= 1
                elif nested:
                    return i
                else:
                    raise unsupported("unbalanced parenthesis")
            else:
                word, i = (word or "") + char, i + 1
        if nested or depth:
            raise unsupported("unbalanced parenthesis")
        end_command()
        return i

    parse(0, nested=False)
    return commands, functions


def _validate_shell(name: str, data: bytes) -> None:
    if name in _SHELL_DIGESTS:
        if _digest(data) != _SHELL_DIGESTS[name]:
            raise _Refused(f"source_shell: reviewed shell dependency catalogue changed: {name}")
        return
    # SessionStart's platform-owned consumer-safety guard may change without
    # changing its dependency-free shell surface. Do not infer dependencies by
    # running it. Any new interpreter, shell source, eval, executable variable,
    # or executed local script requires an explicit catalogue extension.
    refused = _Refused(f"source_shell: unbounded or uncatalogued local dependency: {name}")
    text = data.decode("utf-8")
    code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    if name != "ensure-agent-surfaces.sh" or _SHELL_EXECUTOR.search(code):
        raise refused
    commands, functions = _shell_commands(name, text)
    if functions & (_SHELL_DATA | {"git"}):
        raise refused
    tainted = set()

    def names_path(word):
        return bool(_SHELL_PATH.search(word)) or any(v in tainted for v in re.findall(r"\$\{?(\w+)", word))

    def assign(word):
        variable, value = _SHELL_ASSIGN.fullmatch(word).groups()
        if variable in _SHELL_ENVIRONMENT:
            raise refused
        if names_path(value):
            tainted.add(variable)

    for words in commands:
        index = 0
        while index < len(words) and words[index][0] in _SHELL_RESERVED:
            index += 1
        prefix = []
        while index < len(words) and not words[index][1] and _SHELL_ASSIGN.fullmatch(words[index][0]):
            prefix.append(words[index][0])
            index += 1
        position = next((k for k in range(index, len(words)) if not words[k][1]), None)
        if position is None:
            for word in prefix:
                assign(word)
            if any(names_path(word) for word, _ in words[index:]):
                raise refused
            continue
        command = words[position][0]
        args = [word for k, (word, _) in enumerate(words[index:], index) if k != position]
        for word in prefix:
            if _SHELL_ASSIGN.fullmatch(word)[1] in _SHELL_ENVIRONMENT:
                raise refused
        if command in _SHELL_DECLARE:
            for word in args:
                if _SHELL_ASSIGN.fullmatch(word):
                    assign(word)
                elif names_path(word):
                    raise refused
            continue
        if command == "command" and args[:1] in (["-v"], ["-V"]):
            continue
        if command == "function" and args[:1] and args[0] in _SHELL_DATA | {"git"}:
            raise refused
        if (
            command.startswith("$")
            or "/" in command
            or _SHELL_PATH.search(command)
            or _SHELL_LOADERS.fullmatch(command)
        ):
            raise refused
        if not any(names_path(word) for word in prefix + args):
            continue
        if command == "git" and not prefix:
            k = 0
            while k < len(args) and args[k] in {"-C", "--no-optional-locks", "--literal-pathspecs"}:
                k += 2 if args[k] == "-C" else 1
            if k < len(args) and args[k] in _SHELL_GIT_READS:
                continue
        elif command in _SHELL_DATA and not prefix:
            continue
        raise refused


def _runtime_requirements(distributions: set[str]) -> list[dict[str, object]]:
    # Metadata only: do not import third-party packages to discover or qualify
    # dependencies. Requires-Dist retains exact native specifiers and markers.
    result = []
    for name in sorted(distributions):
        try:
            distribution = metadata.distribution(name)
        except metadata.PackageNotFoundError:
            result.append(
                {
                    "distribution": name,
                    "version": None,
                    "requires_dist": [],
                    "provenance": "metadata_unavailable",
                    "qualified": False,
                }
            )
        else:
            result.append(
                {
                    "distribution": name,
                    "version": distribution.version,
                    "requires_dist": sorted(distribution.requires or []),
                    "provenance": "installed_distribution_metadata",
                    "qualified": False,
                }
            )
    return result


def _load_sources(selected: set[str], source: dict, stack: ExitStack):
    try:
        path = _payload_root()
        source["root"] = str(path)
        from .install import _package_version

        source["version"] = _package_version(path)
        root = fs._keep(stack, fs._absolute_directory(path))
        scripts = fs._keep(stack, os.open("scripts", fs._DIR_FLAGS, dir_fd=root))
        hooks = fs._keep(stack, os.open("hooks", fs._DIR_FLAGS, dir_fd=scripts))
        # pop() takes names in ascending order, so the first refusal never depends on PYTHONHASHSEED.
        pending, sources, stamps, modes, external = sorted(selected, reverse=True), {}, {}, {}, set()
        while pending:
            name = pending.pop()
            if name in sources:
                continue
            data, info = fs._read_file(hooks, name)
            mode = stat.S_IMODE(info.st_mode)
            if mode not in {0o644, 0o755}:
                raise _Refused(f"source_mode: expected native 0644/0755: {name}")
            if name.endswith(".py"):
                external.update(_validate_python(name, data))
            elif name in _DATA_DIGESTS:
                if _digest(data) != _DATA_DIGESTS[name]:
                    raise _Refused(f"source_catalog: native data changed: {name}")
            else:
                _validate_shell(name, data)
            sources[name], stamps[name], modes[name] = data, _stamp(info), mode
            pending.extend(sorted(_IMPORTS.get(name, ()), reverse=True))
            pending.extend(sorted(_PATH_DEPS.get(name, ()), reverse=True))
        sources = dict(sorted(sources.items()))
        source["files"] = {f"scripts/hooks/{name}": _digest(data) for name, data in sources.items()}
        source["modes"] = {f"scripts/hooks/{name}": f"{modes[name]:04o}" for name in sources}
        if "_interp.py" in sources:
            external.update({"pydantic", "fastmcp", "workbay-protocol"})
        if {"capture-agent-errors.py", "record-file-touch.py", "_run_guard.py"}.intersection(sources):
            external.add("mcp-workbay-handoff")
        source["runtime_requirements"] = _runtime_requirements(external)
        return path, root, scripts, hooks, sources, stamps, modes
    except (OSError, ValueError, SyntaxError, UnicodeError, ImportError, _Refused) as exc:
        raise _Refused(f"source_unavailable: verify installed workbay-system configured-hook payload: {exc}") from exc


def _recheck_sources(loaded) -> None:
    path, root, scripts, hooks, sources, stamps, _ = loaded
    try:
        fs._bound(path, root, scripts, hooks)
        if _payload_root() != path:
            raise _Refused("installed payload origin changed")
        for name, expected in sources.items():
            data, info = fs._read_file(hooks, name)
            if data != expected or _stamp(info) != stamps[name]:
                raise _Refused(f"payload file changed: {name}")
    except (OSError, _Refused) as exc:
        raise _Refused(f"source_changed: {exc}") from exc


def _repair_hook_mode(hooks: int, name: str, data: bytes, info: os.stat_result, mode: int) -> None:
    # A replacement confines the new mode to the target's directory entry.
    temporary = f".{name}.{secrets.token_hex(8)}.tmp"
    descriptor = os.open(
        temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600, dir_fd=hooks
    )
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fchmod(stream.fileno(), mode)
        current = os.stat(name, dir_fd=hooks, follow_symlinks=False)
        if _stamp(current) != _stamp(info):
            raise _Refused(f"target_changed: scripts/hooks/{name}")
        os.replace(temporary, name, src_dir_fd=hooks, dst_dir_fd=hooks)
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temporary, dir_fd=hooks)


def provision_configured_hooks(*, target: Path, check: bool = False) -> dict[str, object]:
    """Return a single ready/missing/refused receipt; never execute hooks.

    Check is read-only. After complete preflight, apply creates missing files
    and needed directories and restores execute bits on byte-identical shipped
    shell executables. Exclusive creates never overwrite a concurrent writer.
    Rollback removes only this call's unchanged new files and directories.
    Concurrent mutation is detected at bounded checkpoints; no claim of a
    filesystem-wide transaction or qualified package runtime is made.
    """
    target = Path(target)
    source = {
        "kind": "package",
        "package": "workbay-system",
        "version": None,
        "root": None,
        "files": {},
        "catalog": "native-configured-hooks@2",
        "runtime_qualified": False,
        "runtime_requirements": [],
        "runtime_limits": [
            "File readiness only; consumer Python versions, dependency versions/origins, hook execution, and harness/model readiness are not qualified.",
            "Python executable syntax and shell dependency surfaces are version-gated by a finite catalogue; changed native code requires a deliberate closure audit and catalogue update.",
            "Native guards may require workbay-protocol, mcp-workbay-handoff and their declared runtime dependencies; no packages are installed by this operation.",
            "The optional source-checkout branch_naming.py probe uses the installed workbay_handoff_mcp fallback in consumers; no package source trees are copied.",
            "SessionStart consumer-safety qualification is external; this provisioner never runs generators or creates plugin manifests.",
        ],
    }
    receipt = {
        "ok": False,
        "status": "refused",
        "target": str(target.absolute()),
        "source": source,
        "config": [],
        "files": [],
        "reason": None,
    }
    created, directories = [], []
    hooks = None
    with ExitStack() as stack:
        try:
            root = fs._keep(stack, fs._absolute_directory(target))
            fs._git_root(target)
            config_dir, snapshots, selected = _config_snapshot(root, stack)
            receipt["config"] = [
                {"path": f".claude/{name}", "sha256": _digest(value[0])}
                for name, value in snapshots.items()
                if value is not None
            ]
            loaded = _load_sources(selected, source, stack)
            sources, modes = loaded[4], loaded[6]
            # Python handlers run through Python regardless of their payload mode.
            execute_bits = {name: mode & 0o111 for name, mode in modes.items() if name.endswith(".sh")}
            scripts = fs._existing_directory(root, "scripts", stack)
            hooks = fs._existing_directory(scripts, "hooks", stack) if scripts is not None else None
            files = fs._actions(hooks, sources, execute_bits)
            receipt["files"] = files

            def stable():
                fs._bound(target, root, scripts, hooks)
                _recheck_config(root, config_dir, snapshots)
                _recheck_sources(loaded)

            stable()
            if check:
                missing = any(entry["action"] != "identical" for entry in files)
                receipt.update(
                    ok=not missing,
                    status="missing" if missing else "ready",
                    reason="hooks_missing: apply provision-configured-hooks to install files or restore execute bits"
                    if missing
                    else None,
                )
                return receipt
            if not files:
                receipt.update(ok=True, status="ready")
                return receipt
            if scripts is None:
                os.mkdir("scripts", dir_fd=root)
                scripts = fs._keep(stack, os.open("scripts", fs._DIR_FLAGS, dir_fd=root))
                directories.append((root, "scripts", fs._identity(os.fstat(scripts))))
            if hooks is None:
                stable()
                os.mkdir("hooks", dir_fd=scripts)
                hooks = fs._keep(stack, os.open("hooks", fs._DIR_FLAGS, dir_fd=scripts))
                directories.append((scripts, "hooks", fs._identity(os.fstat(hooks))))
            for entry in files:
                stable()
                name = Path(entry["path"]).name
                if entry["action"] != "missing":
                    with fs._opened_file(hooks, name) as (_, data, info):
                        if data != sources[name]:
                            raise _Refused(f"target_changed: {entry['path']}")
                        required_bits = execute_bits.get(name, 0)
                        if required_bits and not info.st_mode & stat.S_IXUSR:
                            _repair_hook_mode(hooks, name, data, info, stat.S_IMODE(info.st_mode) | required_bits)
                            entry["action"] = "mode_repaired"
                        else:
                            entry["action"] = "identical"
                    continue
                descriptor = os.open(
                    name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, modes[name], dir_fd=hooks
                )
                written = bytearray()
                created.append((name, fs._identity(os.fstat(descriptor)), written))
                try:
                    # Only the newly created descriptor: creation must retain
                    # the native executable wrapper mode under any umask.
                    os.fchmod(descriptor, modes[name])
                    data = sources[name]
                    while len(written) < len(data):
                        count = os.write(descriptor, data[len(written) :])
                        if count <= 0:
                            raise OSError("short configured-hook write")
                        written.extend(data[len(written) : len(written) + count])
                finally:
                    os.close(descriptor)
                entry["action"] = "created"
            stable()
            if any(entry["action"] != "identical" for entry in fs._actions(hooks, sources, execute_bits)):
                raise _Refused("target_changed: hook file or executable mode changed during apply")
            receipt.update(ok=True, status="ready", reason=None)
        except (OSError, ValueError, RecursionError, _Refused) as exc:
            retained = fs._rollback(hooks, created, directories)
            reason = str(exc) if isinstance(exc, _Refused) else f"filesystem_refused: {exc}"
            if retained:
                reason += "; rollback_retained: concurrent or unreadable changes at " + ", ".join(retained)
            receipt.update(ok=False, status="refused", files=[], reason=reason)
    return receipt
