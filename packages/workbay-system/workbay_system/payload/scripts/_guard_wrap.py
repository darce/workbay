"""Guard wrapper command transform (internal).

Single source for the wrapped commands shared by the renderer
(``generate_agent_workflows.py``) and the contract-content checker
(``check_harness_sync.py``). Stdlib-only by design: the checker runs in
environments without the renderer's pydantic dependency.
"""

from __future__ import annotations

import re
import shlex

_GUARD_WRAPPER_RELPATH = "scripts/hooks/_run_guard.py"
_GUARD_LAUNCHER_RELPATH = "scripts/hooks/_launch_python.sh"
_FAIL_CLOSED_SUFFIX = " || exit 2"
_REPO_ROOT_ANCHOR = 'cd "$(git rev-parse --show-toplevel 2>/dev/null || pwd)" && '
# Kept aligned with coherence._INTERPRETERS (REV-A-002): the resolve gate and
# the wrap transform must classify the same words as interpreter prefixes.
_WRAP_INTERPRETER_WORDS = frozenset({"python", "python3", "bash", "sh", "uv", "uvx"})
# Workspace-root env anchors ($CLAUDE_PROJECT_DIR/, ${GROK_WORKSPACE_ROOT}/, …)
_WRAP_ANCHOR_RE = re.compile(r"^\$\{?[A-Za-z_][A-Za-z0-9_]*\}?/")


def _looks_like_handler_path(token: str) -> bool:
    stripped = _WRAP_ANCHOR_RE.sub("", token)
    return "/" in stripped or stripped.endswith((".py", ".sh"))


def _quote_command_token(token: str) -> str:
    # Re-add the double quotes the contract uses around env-anchored paths so
    # the harness shell still expands the anchor variable.
    if "$" in token or " " in token:
        return f'"{token}"'
    return token


def _normalize_anchored_command(command: str, words: list[str]) -> str | None:
    if len(words) != 3 or words[:2] != ["sh", "-c"] or not words[2].startswith(_REPO_ROOT_ANCHOR):
        return None
    invocation = words[2].removeprefix(_REPO_ROOT_ANCHOR)
    legacy_prefix = f"exec {_GUARD_LAUNCHER_RELPATH} {_GUARD_WRAPPER_RELPATH} --fail-mode=closed "
    if not invocation.startswith(legacy_prefix):
        return command
    invocation = invocation.removeprefix("exec ").rstrip()
    if not invocation.endswith(_FAIL_CLOSED_SUFFIX):
        invocation += _FAIL_CLOSED_SUFFIX
    return "sh -c " + shlex.quote(_REPO_ROOT_ANCHOR + invocation)


def pre_tool_use_fail_mode_errors(hooks_spec: dict) -> list[str]:
    return [
        f"pre_tool_use guard `{item['id']}` must declare `fail_mode: closed`"
        for item in hooks_spec.get("pre_tool_use") or []
        if item.get("fail_mode") != "closed"
    ]


def wrap_guard_command(
    command: str, *, fail_mode: object = None, policy_aware: object = None
) -> str:
    """Prefix one rendered hook command with the guard runner.

    The wrapper path is emitted with the SAME per-harness anchor the command
    already uses (``$CLAUDE_PROJECT_DIR`` for Claude, ``${GROK_WORKSPACE_ROOT}``
    for Grok, relative for VS Code). Codex commands are anchored by
    ``anchor_to_repo_root`` after wrapping, so wrapper self-resolution rides the
    contract already verified per harness. The original interpreter word is
    dropped: the wrapper re-derives bash vs python3 from the handler
    extension. Wrapping is idempotent, including upgrades of legacy launchers.
    Deny guards declare ``fail_mode: closed`` to pass ``--fail-mode=closed``
    to the runner and map launcher failures to the harness deny status.
    Workflow hooks can omit the mode to use the runner's open behavior.
    ``guard-codemap-first.py`` (or ``policy_aware=True``) also emits
    ``--policy-aware`` so the wrapper classifies before requiring a handler.
    """
    if fail_mode not in (None, "open", "closed"):
        message = f"invalid guard fail_mode {fail_mode!r}; expected 'open' or 'closed'"
        raise ValueError(message)
    try:
        words = shlex.split(command)
    except ValueError:
        return command
    if not words:
        return command
    anchored = _normalize_anchored_command(command, words)
    if anchored is not None:
        return anchored
    rest = words[1:] if words[0] in _WRAP_INTERPRETER_WORDS else list(words)
    if not rest:
        return command
    script = rest[0]
    if any(token.endswith("_launch_python.sh") for token in words[:3]):
        if fail_mode == "closed" and not command.rstrip().endswith(_FAIL_CLOSED_SUFFIX):
            return command.rstrip() + _FAIL_CLOSED_SUFFIX
        return command
    if script.endswith("_run_guard.py"):
        return command
    if not _looks_like_handler_path(script):
        # The leading token is not a recognizable handler path (e.g. an
        # interpreter subcommand like `uv run <script>`): refuse to wrap
        # rather than mis-wrap a non-path token as the handler (REV-A-002).
        return command
    anchor_match = _WRAP_ANCHOR_RE.match(script)
    anchor = anchor_match.group(0) if anchor_match else ""
    tokens = [
        f"{anchor}{_GUARD_LAUNCHER_RELPATH}",
        f"{anchor}{_GUARD_WRAPPER_RELPATH}",
    ]
    if fail_mode == "closed":
        tokens.append("--fail-mode=closed")
    handler_name = _WRAP_ANCHOR_RE.sub("", script).rsplit("/", 1)[-1]
    if policy_aware or handler_name == "guard-codemap-first.py":
        tokens.append("--policy-aware")
    tokens.extend(rest)
    wrapped = " ".join(_quote_command_token(token) for token in tokens)
    if fail_mode == "closed":
        wrapped += _FAIL_CLOSED_SUFFIX
    return wrapped


def anchor_to_repo_root(command: str) -> str:
    """Anchor a Codex command before resolving relative wrapper/handler paths.

    The shell inherits stdin. Closed guards keep the shell available to handle
    launch failures. Other commands use exec to preserve their exit status.
    Already-anchored closed guards may need the legacy exec prefix removed.
    """
    try:
        words = shlex.split(command)
    except ValueError:
        words = []
    anchored = _normalize_anchored_command(command, words)
    if anchored is not None:
        return anchored
    # A failed exec can terminate POSIX sh before it reaches an OR-list arm.
    # With a normal invocation the final arm covers both cd and launch failure.
    invocation = command if command.endswith(_FAIL_CLOSED_SUFFIX) else "exec " + command
    return "sh -c " + shlex.quote(_REPO_ROOT_ANCHOR + invocation)
