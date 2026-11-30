"""Validation shared by the plugin and bootstrap MCP manifest generators."""

from collections.abc import Collection, Mapping

MCP_HARNESSES = frozenset({"agy", "claude", "codex", "cursor", "grok", "vscode"})


def env_by_harness_error(value: object, *, harnesses: Collection[str] = MCP_HARNESSES) -> str | None:
    """Validate a present env_by_harness field without coercing YAML scalars."""
    if not isinstance(value, Mapping):
        return "env_by_harness must be a mapping of harnesses to env mappings"
    for harness, env in value.items():
        if not isinstance(harness, str):
            return "env_by_harness harness names must be strings"
        if harness not in MCP_HARNESSES:
            return f"env_by_harness has unknown harness {harness!r}"
        if harness not in harnesses:
            return f"env_by_harness harness {harness!r} must be declared in harnesses"
        if not isinstance(env, Mapping) or not all(
            isinstance(key, str) and isinstance(item, str) for key, item in env.items()
        ):
            return f"env_by_harness.{harness} must map strings to strings"
    return None
