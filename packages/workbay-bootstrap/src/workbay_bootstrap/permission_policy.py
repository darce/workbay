"""Harness-neutral semantic permission policy (``schema: 2``) and its Claude projection.

The packaged ``config/permissions/policy.json`` is the single source of truth for
WorkBay permission rules. Each rule names a *semantic target* (an MCP tool, a
shell command pattern, or a file action on a path pattern) rather than a
harness-specific rule string, so every harness adapter can project the same
policy into its own syntax. :func:`compile_policy_to_claude_dict` projects it
into the legacy Claude ``schema: 1`` payload; restricted to
:data:`CORE_MCP_SERVERS` that projection is identical to the legacy
``config/claude-permissions/policy.json``.

Protection model
----------------
Every validator here is fail-closed: unsafe or malformed input is rejected with
:class:`SemanticPermissionPolicyError` (a ``ValueError``) instead of being
repaired.

* Policy files are strict JSON: duplicate keys, ``NaN``/``Infinity``, non-UTF-8
  bytes, integers beyond the interpreter's digit limit, and runaway nesting are
  rejected, as are unknown fields and ambiguous container arguments (a bare
  string where a collection of strings is expected).
* ``command_pattern``, ``path_pattern``, ``why``, and every ``canon`` citation
  may not contain a Unicode control (``Cc``, including C1 controls such as
  U+0085), format (``Cf``: bidi overrides/isolates U+202A-U+202E and
  U+2066-U+2069, zero-width U+200B), surrogate (``Cs``), or line/paragraph
  separator (``Zl``/``Zp``) character. Patterns may not carry surrounding
  whitespace.
* MCP ``allow`` rules name exactly one tool. Shell and file ``allow`` rules are
  repo-local and may never be ``global_safe``.
* Shell ``allow`` rules refuse ``VAR=value`` overrides. A wildcard must be a
  single trailing ``*`` on a registered WorkBay query or an action with its
  registered mediated-safe prefix. Exact WorkBay commands can grant queries
  and actions with the required prefix immediately after the verb. Other
  patterns are checked by ``permission_audit`` for WorkBay action grants in
  the whole pattern and every leading-token prefix.
* File patterns use ``/`` separators and contain no ``..`` segment. A file
  ``allow`` rule must also stay rooted under a concrete repo-relative
  directory: no filesystem-absolute ``//`` prefix, no ``~`` home anchor, no
  Windows drive letter, and a first path segment (after one optional leading
  ``/``, which anchors at the repository root) that is neither empty nor ``.``
  and contains none of ``*``, ``?``, ``[``, ``{``, ``!``. ``docs/**`` and
  ``/docs/**`` pass; ``**``, ``/**``, ``*.py``, ``./**``, ``~/x``,
  ``C:/Windows/**`` and ``//tmp/**`` do not. ``deny`` and ``ask`` file rules
  keep full glob freedom.

Fragments and the provider trust boundary
-----------------------------------------
Optional packages contribute their own ``schema: 2`` fragments. Fragments are
validated exactly like the packaged policy and merged fail-closed: no rule id,
semantic target, or MCP server may be claimed by two sources, and no fragment
may govern an MCP server owned by the packaged policy. A fragment can therefore
add rules but never loosen, redefine, or extend a rule owned elsewhere.

Fragments come from two places. ``extra_fragment_paths`` entries must be
absolute paths naming a regular file (never a symlink). Installed fragments come
from the :data:`PERMISSION_POLICY_FRAGMENT_ENTRY_POINT` entry-point group and
are consulted only when the caller opts in with
``include_installed_fragments=True``: discovery *imports and calls* code from
installed distributions, so opting in trusts the Python environment exactly as
much as importing those packages would. The validators bound what a provider
can *grant*, not what its code does when called. A ``Path`` returned by a
provider obeys the same absolute-regular-file rule as ``extra_fragment_paths``.

Every read, decode, validation, or provider failure raises
:class:`SemanticPermissionPolicyError`. The one deliberate exception is a
missing *base* policy, which raises ``FileNotFoundError`` so callers can tell
"no policy" from "bad policy".
"""

from __future__ import annotations

import dataclasses
import functools
import importlib.metadata
import json
import os
import re
import stat
import unicodedata
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, ClassVar, Literal

__all__ = [
    "ALL_KNOWN_MCP_SERVERS",
    "CORE_MCP_SERVERS",
    "EFFECTS",
    "FILE_ACTIONS",
    "LEGACY_CLAUDE_PERMISSIONS_POLICY_REL",
    "LEGACY_CLAUDE_POLICY_SCHEMA",
    "OPTIONAL_MCP_SERVERS",
    "PERMISSIONS_POLICY_REL",
    "PERMISSION_POLICY_FRAGMENT_ENTRY_POINT",
    "RULE_KINDS",
    "SEMANTIC_POLICY_SCHEMA",
    "FilePermissionRule",
    "McpPermissionRule",
    "PermissionRule",
    "SemanticPermissionPolicy",
    "SemanticPermissionPolicyError",
    "ShellPermissionRule",
    "compile_policy_to_claude_dict",
    "compile_rule_to_claude",
    "discover_permission_policy_fragments",
    "load_permission_policy",
    "merge_permission_policies",
    "parse_claude_rule_string",
    "validate_semantic_policy",
    "validate_semantic_rule",
]

PERMISSIONS_POLICY_REL = Path("config/permissions/policy.json")
LEGACY_CLAUDE_PERMISSIONS_POLICY_REL = Path("config/claude-permissions/policy.json")
PERMISSION_POLICY_FRAGMENT_ENTRY_POINT = "workbay.permission_policies"

SEMANTIC_POLICY_SCHEMA = 2
LEGACY_CLAUDE_POLICY_SCHEMA = 1

# MCP servers whose rules the packaged policy owns. Core servers are always
# registered; optional servers are opt-in (``optional_mcp_servers`` in the
# agent-workflows MCP registry). Fragments may never govern either set.
CORE_MCP_SERVERS = frozenset({"workbay-handoff-mcp", "workbay-orchestrator-mcp"})
OPTIONAL_MCP_SERVERS = frozenset({"codebase-graph-mcp"})
ALL_KNOWN_MCP_SERVERS = CORE_MCP_SERVERS | OPTIONAL_MCP_SERVERS

RuleKind = Literal["mcp", "shell", "file"]
Effect = Literal["deny", "ask", "allow"]
FileAction = Literal["write", "edit", "read"]

RULE_KINDS: tuple[RuleKind, ...] = ("mcp", "shell", "file")
EFFECTS: tuple[Effect, ...] = ("deny", "ask", "allow")
FILE_ACTIONS: tuple[FileAction, ...] = ("write", "edit", "read")

# Patterns are applied with ``re.fullmatch`` only: ``$`` would accept a trailing
# newline, so none of these carry anchors.
_RULE_ID_RE = re.compile(r"[a-z0-9][a-z0-9._-]*")
_MCP_SERVER_RE = re.compile(r"[a-z0-9][a-z0-9-]*")
_MCP_EXACT_TOOL_RE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]*")
_MCP_PATTERN_TOOL_RE = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9*?_-]*")
_COMMAND_VARIABLE_OVERRIDE_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=.*")
_SHELL_GLOB_CHARS = frozenset("*?[")
_ID_SLUG_SEPARATOR_RE = re.compile(r"[^a-z0-9_]+")
_WINDOWS_DRIVE_RE = re.compile(r"[A-Za-z]:")
# Glob (``*?[``), brace-expansion (``{``) and negation (``!``) syntax: any of
# them in the first segment of a file allow would widen its anchor.
_FILE_ALLOW_ROOT_FORBIDDEN_CHARS = frozenset("*?[{!")
_FILE_ALLOW_SCOPE = "file allow grants must stay in the repository"
# Shell quoting removed by the audit tokenizer before it resolves the executable.
_SHELL_QUOTING_RE = re.compile(r"[\\'\"]")
_WORKBAY_EXECUTABLE = "workbay"

# Control (C0/C1), format (bidi overrides/isolates, zero-width), lone surrogate,
# and line/paragraph separator characters. None is legitimate in a policy and
# each can hide or reorder what a reviewer sees.
_FORBIDDEN_CHAR_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})

_COMMON_RULE_FIELDS = ("id", "kind", "effect", "global_safe", "canon", "why")
_KIND_RULE_FIELDS: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "mcp": ("server", "tool"),
        "shell": ("command_pattern",),
        "file": ("action", "path_pattern"),
    }
)
_POLICY_FIELDS = frozenset({"schema", "rules"})
_LEGACY_RULE_FIELDS = frozenset({"rule", "effect", "canon", "why"})

_CLAUDE_MCP_PREFIX = "mcp__"
_CLAUDE_MCP_SEPARATOR = "__"
_CLAUDE_SHELL_TOOL = "Bash"
_CLAUDE_FILE_TOOLS: Mapping[str, str] = MappingProxyType({"write": "Write", "edit": "Edit", "read": "Read"})
_CLAUDE_FILE_ACTIONS: Mapping[str, str] = MappingProxyType(
    {tool: action for action, tool in _CLAUDE_FILE_TOOLS.items()}
)
_CLAUDE_TOOL_CALL_RE = re.compile(r"([A-Za-z]+)\((.*)\)", re.DOTALL)

# Executables that behave identically in every repository. A ``deny`` on one of
# them is universally protective, so a schema-1 rule converted from the legacy
# policy is marked ``global_safe``. Repo-local entry points (``make`` targets,
# ``scripts/``, the ``workbay`` CLI, leading-wildcard patterns) are not.
_GLOBAL_SAFE_SHELL_DENY_EXECUTABLES = frozenset({"git"})


class SemanticPermissionPolicyError(ValueError):
    """A semantic permission policy, rule, or fragment is malformed or unsafe."""

    def __init__(self, where: str, problem: str | None = None) -> None:
        self.where = where
        self.problem = problem
        super().__init__(where if problem is None else f"{where}: {problem}")


@functools.cache
def _is_registered_workbay_query_wildcard(command_pattern: str) -> bool:
    """Memoized fail-closed predicate for ``workbay <noun> <verb> *`` query allows.

    Resolving the registered query surfaces imports the ``workbay`` CLI
    manifest, which is expensive; a policy load evaluates the same handful of
    patterns repeatedly.
    """
    from workbay_bootstrap.permission_audit import is_allowed_workbay_query_wildcard_rule

    return is_allowed_workbay_query_wildcard_rule(f"{_CLAUDE_SHELL_TOOL}({command_pattern})")


@functools.cache
def _is_registered_workbay_mediated_safe_wildcard(command_pattern: str) -> bool:
    """Memoize the audit predicate for registered mediated-safe wildcards."""
    from workbay_bootstrap.permission_audit import is_allowed_workbay_mediated_safe_wildcard_rule

    return is_allowed_workbay_mediated_safe_wildcard_rule(f"{_CLAUDE_SHELL_TOOL}({command_pattern})")


@functools.cache
def _workbay_action_reason(command_pattern: str) -> str | None:
    """Memoized ``permission_audit`` predicate: why ``command_pattern`` grants a WorkBay action.

    Resolving the registered action surfaces imports the ``workbay`` CLI
    manifest on every call, so each distinct pattern is evaluated once.
    """
    from workbay_bootstrap.permission_audit import _workbay_action_grant_reason

    return _workbay_action_grant_reason(f"{_CLAUDE_SHELL_TOOL}({command_pattern})")


def _require_non_empty_text(value: object, *, name: str, where: str) -> str:
    if not isinstance(value, str) or not value.strip():
        problem = f"{name} must be a non-empty string"
        raise SemanticPermissionPolicyError(where, problem)
    return value


def _reject_forbidden_characters(text: str, *, name: str, where: str) -> None:
    for char in text:
        if unicodedata.category(char) in _FORBIDDEN_CHAR_CATEGORIES:
            problem = (
                f"{name} {text!r} must not contain control, format, surrogate, or line-separator "
                f"characters (found U+{ord(char):04X})"
            )
            raise SemanticPermissionPolicyError(where, problem)


def _require_clean_text(value: object, *, name: str, where: str) -> str:
    text = _require_non_empty_text(value, name=name, where=where)
    _reject_forbidden_characters(text, name=name, where=where)
    return text


def _require_pattern_text(value: object, *, name: str, where: str) -> str:
    text = _require_non_empty_text(value, name=name, where=where)
    if text != text.strip():
        problem = f"{name} {text!r} must not have leading or trailing whitespace"
        raise SemanticPermissionPolicyError(where, problem)
    _reject_forbidden_characters(text, name=name, where=where)
    return text


def _workbay_action_allow_problem(command_pattern: str) -> str | None:
    """Return why an allow on ``command_pattern`` would grant a WorkBay action verb.

    Check a mediated-safe command as a whole because truncating it can remove
    the mandatory prefix. For other patterns, check the whole command and each
    shorter prefix. Once a candidate's quote-stripped text no longer contains
    ``workbay``, no shorter prefix can contain it either.
    """
    from workbay_bootstrap.permission_audit import is_allowed_workbay_mediated_safe_exact_rule

    if "*" in command_pattern:
        if _is_registered_workbay_mediated_safe_wildcard(command_pattern):
            return None
    elif is_allowed_workbay_mediated_safe_exact_rule(f"{_CLAUDE_SHELL_TOOL}({command_pattern})"):
        return None

    tokens = command_pattern.split()
    prefixes = (" ".join(tokens[:end]) for end in range(len(tokens) - 1, 0, -1))
    for candidate in (command_pattern, *prefixes):
        if _WORKBAY_EXECUTABLE not in _SHELL_QUOTING_RE.sub("", candidate):
            break
        reason = _workbay_action_reason(candidate)
        if reason is not None:
            return (
                f"allow rule {command_pattern!r} grants a WorkBay action command ({reason}); "
                "WorkBay action allows require a registered mediated-safe prefix immediately after the verb"
            )
    return None


def _shell_allow_problem(command_pattern: str) -> str | None:
    tokens = command_pattern.split()
    if any(_COMMAND_VARIABLE_OVERRIDE_RE.fullmatch(token) for token in tokens):
        return f"allow rule {command_pattern!r} carries a VAR=value command or variable override"
    if any(char in _SHELL_GLOB_CHARS for char in command_pattern) and not (
        _is_registered_workbay_query_wildcard(command_pattern)
        or _is_registered_workbay_mediated_safe_wildcard(command_pattern)
    ):
        return (
            f"allow rule {command_pattern!r} contains a *, ?, or [ wildcard; only registered "
            "WorkBay query and mediated-safe prefix wildcards may be allowed"
        )
    return _workbay_action_allow_problem(command_pattern)


def _file_allow_problem(path_pattern: str) -> str | None:
    """Return why a file allow on ``path_pattern`` is not rooted under a concrete repo directory."""
    if path_pattern.startswith("//"):
        return f"allow rule {path_pattern!r} is filesystem-absolute ('//'); {_FILE_ALLOW_SCOPE}"
    relative = path_pattern.removeprefix("/")
    if relative.startswith("~"):
        return f"allow rule {path_pattern!r} is home-anchored ('~'); {_FILE_ALLOW_SCOPE}"
    if _WINDOWS_DRIVE_RE.match(relative):
        return f"allow rule {path_pattern!r} is anchored to a Windows drive letter; {_FILE_ALLOW_SCOPE}"
    root = relative.split("/", 1)[0]
    if root in {"", "."} or any(char in _FILE_ALLOW_ROOT_FORBIDDEN_CHARS for char in root):
        return (
            f"allow rule {path_pattern!r} starts with path segment {root!r}; file allow grants must be rooted "
            "under a concrete repo-relative directory such as 'docs/**' or '/docs/**' (a first segment that "
            "is not empty or '.' and contains no *, ?, [, {, or !)"
        )
    return None


@dataclass(frozen=True, kw_only=True)
class PermissionRule:
    """Fields shared by every semantic permission rule.

    Abstract: construct :class:`McpPermissionRule`, :class:`ShellPermissionRule`,
    or :class:`FilePermissionRule`. Construction validates the whole rule, so
    every instance satisfies the ``schema: 2`` contract.
    """

    id: str
    effect: Effect
    global_safe: bool
    canon: tuple[str, ...]
    why: str

    kind: ClassVar[RuleKind]
    target_fields: ClassVar[tuple[str, ...]] = ()

    def __post_init__(self) -> None:
        if type(self) is PermissionRule:
            message = "PermissionRule is abstract; construct a kind-specific rule class"
            raise TypeError(message)
        if not isinstance(self.id, str) or not _RULE_ID_RE.fullmatch(self.id):
            problem = f"id {self.id!r} must match {_RULE_ID_RE.pattern!r}"
            raise SemanticPermissionPolicyError("rule", problem)
        where = f"rule {self.id!r}"
        if not isinstance(self.effect, str) or self.effect not in EFFECTS:
            problem = f"effect {self.effect!r} must be one of {', '.join(EFFECTS)}"
            raise SemanticPermissionPolicyError(where, problem)
        if type(self.global_safe) is not bool:
            problem = f"global_safe {self.global_safe!r} must be a boolean"
            raise SemanticPermissionPolicyError(where, problem)
        canon = self.canon
        if isinstance(canon, list):
            canon = tuple(canon)
            object.__setattr__(self, "canon", canon)
        if not isinstance(canon, tuple) or not canon:
            problem = "canon must be a non-empty list of non-empty strings"
            raise SemanticPermissionPolicyError(where, problem)
        for citation in canon:
            _require_clean_text(citation, name="canon citation", where=where)
        _require_clean_text(self.why, name="why", where=where)
        self._validate_target(where)
        if self.global_safe and self.effect == "allow" and self.kind in {"shell", "file"}:
            problem = f"{self.kind} allow rules are repo-local and may not be global_safe"
            raise SemanticPermissionPolicyError(where, problem)

    def _validate_target(self, where: str) -> None:
        raise NotImplementedError

    def target_key(self) -> tuple[str, ...]:
        """Return the semantic target; at most one rule per policy may claim it."""
        return (self.kind, *(getattr(self, name) for name in self.target_fields))

    def to_claude_rule(self) -> str:
        """Return the Claude permission rule string for this rule's target."""
        raise NotImplementedError

    def to_dict(self) -> dict[str, Any]:
        """Return the canonical ``schema: 2`` JSON object for this rule."""
        payload: dict[str, Any] = {"id": self.id, "kind": self.kind, "effect": self.effect}
        for name in self.target_fields:
            payload[name] = getattr(self, name)
        payload["global_safe"] = self.global_safe
        payload["canon"] = list(self.canon)
        payload["why"] = self.why
        return payload


@dataclass(frozen=True, kw_only=True)
class McpPermissionRule(PermissionRule):
    """A rule for one MCP server tool (or, for deny/ask, a tool-name pattern)."""

    server: str
    tool: str

    kind: ClassVar[RuleKind] = "mcp"
    target_fields: ClassVar[tuple[str, ...]] = ("server", "tool")

    def _validate_target(self, where: str) -> None:
        if not isinstance(self.server, str) or not _MCP_SERVER_RE.fullmatch(self.server):
            problem = f"server {self.server!r} must match {_MCP_SERVER_RE.pattern!r}"
            raise SemanticPermissionPolicyError(where, problem)
        tool_re = _MCP_EXACT_TOOL_RE if self.effect == "allow" else _MCP_PATTERN_TOOL_RE
        if not isinstance(self.tool, str) or not tool_re.fullmatch(self.tool):
            qualifier = "an exact tool name for allow rules" if self.effect == "allow" else "a tool name or pattern"
            problem = f"tool {self.tool!r} must be {qualifier} matching {tool_re.pattern!r}"
            raise SemanticPermissionPolicyError(where, problem)

    def to_claude_rule(self) -> str:
        return f"{_CLAUDE_MCP_PREFIX}{self.server}{_CLAUDE_MCP_SEPARATOR}{self.tool}"


@dataclass(frozen=True, kw_only=True)
class ShellPermissionRule(PermissionRule):
    """A rule for a shell command pattern (Claude ``Bash(...)``)."""

    command_pattern: str

    kind: ClassVar[RuleKind] = "shell"
    target_fields: ClassVar[tuple[str, ...]] = ("command_pattern",)

    def _validate_target(self, where: str) -> None:
        pattern = _require_pattern_text(self.command_pattern, name="command_pattern", where=where)
        if self.effect == "allow":
            problem = _shell_allow_problem(pattern)
            if problem is not None:
                raise SemanticPermissionPolicyError(where, problem)

    def to_claude_rule(self) -> str:
        return f"{_CLAUDE_SHELL_TOOL}({self.command_pattern})"


@dataclass(frozen=True, kw_only=True)
class FilePermissionRule(PermissionRule):
    """A rule for a file action on a path pattern (Claude ``Write``/``Edit``/``Read``)."""

    action: FileAction
    path_pattern: str

    kind: ClassVar[RuleKind] = "file"
    target_fields: ClassVar[tuple[str, ...]] = ("action", "path_pattern")

    def _validate_target(self, where: str) -> None:
        if not isinstance(self.action, str) or self.action not in FILE_ACTIONS:
            problem = f"action {self.action!r} must be one of {', '.join(FILE_ACTIONS)}"
            raise SemanticPermissionPolicyError(where, problem)
        pattern = _require_pattern_text(self.path_pattern, name="path_pattern", where=where)
        if "\\" in pattern:
            problem = f"path_pattern {pattern!r} must use '/' separators, not backslashes"
            raise SemanticPermissionPolicyError(where, problem)
        if ".." in pattern.split("/"):
            problem = f"path_pattern {pattern!r} must not contain a '..' traversal segment"
            raise SemanticPermissionPolicyError(where, problem)
        if self.effect == "allow":
            problem = _file_allow_problem(pattern)
            if problem is not None:
                raise SemanticPermissionPolicyError(where, problem)

    def to_claude_rule(self) -> str:
        return f"{_CLAUDE_FILE_TOOLS[self.action]}({self.path_pattern})"


_RULE_CLASSES: Mapping[str, type[PermissionRule]] = MappingProxyType(
    {
        "mcp": McpPermissionRule,
        "shell": ShellPermissionRule,
        "file": FilePermissionRule,
    }
)


def _string_set(values: object, *, name: str, where: str) -> frozenset[str]:
    """Return ``values`` as a set of strings, rejecting a bare string container."""
    if isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
        problem = f"{name} must be a collection of strings, not {type(values).__name__}"
        raise SemanticPermissionPolicyError(where, problem)
    items = list(values)
    for item in items:
        if not isinstance(item, str):
            problem = f"{name} entries must be strings, got {type(item).__name__}"
            raise SemanticPermissionPolicyError(where, problem)
    return frozenset(items)


def _mcp_server_set(values: object, *, name: str, where: str) -> frozenset[str]:
    servers = _string_set(values, name=name, where=where)
    for server in sorted(servers):
        if not _MCP_SERVER_RE.fullmatch(server):
            problem = f"{name} entry {server!r} must match {_MCP_SERVER_RE.pattern!r}"
            raise SemanticPermissionPolicyError(where, problem)
    return servers


@dataclass(frozen=True)
class SemanticPermissionPolicy:
    """An ordered, validated set of semantic permission rules.

    Rule ids and semantic targets are unique; two rules may not govern the same
    target even with different effects. ``source`` is diagnostic only and does
    not participate in equality.
    """

    rules: tuple[PermissionRule, ...]
    source: str = field(default="<policy>", compare=False)

    schema: ClassVar[int] = SEMANTIC_POLICY_SCHEMA

    def __post_init__(self) -> None:
        rules = self.rules
        if isinstance(rules, list):
            rules = tuple(rules)
            object.__setattr__(self, "rules", rules)
        where = self.source
        if not isinstance(rules, tuple):
            problem = f"rules must be a tuple of permission rules, not {type(rules).__name__}"
            raise SemanticPermissionPolicyError(where, problem)
        ids: dict[str, int] = {}
        targets: dict[tuple[str, ...], str] = {}
        for index, rule in enumerate(rules):
            if not isinstance(rule, (McpPermissionRule, ShellPermissionRule, FilePermissionRule)):
                problem = f"rules[{index}] is {type(rule).__name__}, not a semantic permission rule"
                raise SemanticPermissionPolicyError(where, problem)
            if rule.id in ids:
                problem = f"duplicate rule id {rule.id!r} (rules[{ids[rule.id]}] and rules[{index}])"
                raise SemanticPermissionPolicyError(where, problem)
            ids[rule.id] = index
            key = rule.target_key()
            if key in targets:
                problem = (
                    f"rules {targets[key]!r} and {rule.id!r} both govern {rule.to_claude_rule()!r}; "
                    "a semantic target may carry exactly one effect"
                )
                raise SemanticPermissionPolicyError(where, problem)
            targets[key] = rule.id

    def to_dict(self) -> dict[str, Any]:
        """Return the canonical ``schema: 2`` JSON payload."""
        return {"schema": SEMANTIC_POLICY_SCHEMA, "rules": [rule.to_dict() for rule in self.rules]}

    def filter(
        self,
        *,
        kinds: Collection[str] | None = None,
        mcp_servers: Collection[str] | None = None,
        global_safe_only: bool = False,
    ) -> SemanticPermissionPolicy:
        """Return the rules matching every given criterion, in policy order.

        ``mcp_servers`` restricts MCP rules to those servers and leaves shell and
        file rules untouched; ``None`` keeps every server.
        """
        where = f"{self.source} filter"
        kind_set = None if kinds is None else _string_set(kinds, name="kinds", where=where)
        if kind_set is not None and not kind_set <= set(RULE_KINDS):
            problem = f"unknown kinds {sorted(kind_set - set(RULE_KINDS))!r}"
            raise SemanticPermissionPolicyError(where, problem)
        server_set = None if mcp_servers is None else _mcp_server_set(mcp_servers, name="mcp_servers", where=where)
        if type(global_safe_only) is not bool:
            problem = "global_safe_only must be a boolean"
            raise SemanticPermissionPolicyError(where, problem)
        kept: list[PermissionRule] = []
        for rule in self.rules:
            if kind_set is not None and rule.kind not in kind_set:
                continue
            if server_set is not None and isinstance(rule, McpPermissionRule) and rule.server not in server_set:
                continue
            if global_safe_only and not rule.global_safe:
                continue
            kept.append(rule)
        return SemanticPermissionPolicy(rules=tuple(kept), source=self.source)

    def by_id(self) -> Mapping[str, PermissionRule]:
        """Return a read-only ``id -> rule`` mapping in policy order."""
        return MappingProxyType({rule.id: rule for rule in self.rules})

    def mcp_servers(self) -> frozenset[str]:
        """Return every MCP server this policy governs."""
        return frozenset(rule.server for rule in self.rules if isinstance(rule, McpPermissionRule))


def validate_semantic_rule(raw: Any, *, context: str = "rule") -> PermissionRule:
    """Validate one ``schema: 2`` rule object and return its typed rule."""
    if not isinstance(raw, Mapping):
        problem = f"must be a JSON object, not {type(raw).__name__}"
        raise SemanticPermissionPolicyError(context, problem)
    kind = raw.get("kind")
    if not isinstance(kind, str) or kind not in RULE_KINDS:
        problem = f"kind {kind!r} must be one of {', '.join(RULE_KINDS)}"
        raise SemanticPermissionPolicyError(context, problem)
    expected = {*_COMMON_RULE_FIELDS, *_KIND_RULE_FIELDS[kind]}
    present = set(raw)
    missing = expected - present
    if missing:
        problem = f"{kind} rule is missing required fields: {', '.join(sorted(missing))}"
        raise SemanticPermissionPolicyError(context, problem)
    unknown = present - expected
    if unknown:
        problem = f"{kind} rule has unknown fields: {', '.join(sorted(map(str, unknown)))}"
        raise SemanticPermissionPolicyError(context, problem)
    canon = raw["canon"]
    if not isinstance(canon, (list, tuple)):
        problem = "canon must be a non-empty list of non-empty strings"
        raise SemanticPermissionPolicyError(context, problem)
    values = {name: raw[name] for name in expected if name != "kind"}
    values["canon"] = tuple(canon)
    try:
        return _RULE_CLASSES[kind](**values)
    except SemanticPermissionPolicyError as exc:
        raise SemanticPermissionPolicyError(context, str(exc)) from None


def _id_slug(text: str) -> str:
    return _ID_SLUG_SEPARATOR_RE.sub("-", text.lower()).strip("-_") or "any"


def _derive_rule_id(target: Mapping[str, str]) -> str:
    """Derive the deterministic id a converted schema-1 rule receives."""
    kind = target["kind"]
    if kind == "mcp":
        # Slug the server too: a malformed server must surface from the server
        # validator, not as a misleading id error.
        return f"mcp.{_id_slug(target['server'])}.{_id_slug(target['tool'])}"
    if kind == "shell":
        return f"shell.{_id_slug(target['command_pattern'])}"
    return f"file.{target['action']}.{_id_slug(target['path_pattern'])}"


def _infer_global_safe(target: Mapping[str, str], effect: object) -> bool:
    """Infer ``global_safe`` for a schema-1 rule, which does not carry the field."""
    if target["kind"] == "mcp":
        return True
    if target["kind"] == "shell" and effect == "deny":
        words = target["command_pattern"].split()
        return bool(words) and words[0] in _GLOBAL_SAFE_SHELL_DENY_EXECUTABLES
    return False


def _claude_rule_target(rule: object, *, context: str) -> dict[str, str]:
    if not isinstance(rule, str) or not rule:
        problem = "Claude rule must be a non-empty string"
        raise SemanticPermissionPolicyError(context, problem)
    if rule != rule.strip():
        problem = f"Claude rule {rule!r} must not have leading or trailing whitespace"
        raise SemanticPermissionPolicyError(context, problem)
    if rule.startswith(_CLAUDE_MCP_PREFIX):
        server, separator, tool = rule[len(_CLAUDE_MCP_PREFIX) :].partition(_CLAUDE_MCP_SEPARATOR)
        if not separator:
            problem = f"MCP rule {rule!r} must have the form mcp__<server>__<tool>"
            raise SemanticPermissionPolicyError(context, problem)
        return {"kind": "mcp", "server": server, "tool": tool}
    match = _CLAUDE_TOOL_CALL_RE.fullmatch(rule)
    if match is None:
        problem = f"unsupported Claude rule {rule!r}; expected mcp__<server>__<tool>, Bash(...), Write(...), Edit(...), or Read(...)"
        raise SemanticPermissionPolicyError(context, problem)
    tool_name, argument = match.groups()
    if tool_name == _CLAUDE_SHELL_TOOL:
        return {"kind": "shell", "command_pattern": argument}
    action = _CLAUDE_FILE_ACTIONS.get(tool_name)
    if action is None:
        problem = f"unsupported Claude tool {tool_name!r} in rule {rule!r}"
        raise SemanticPermissionPolicyError(context, problem)
    return {"kind": "file", "action": action, "path_pattern": argument}


def parse_claude_rule_string(
    rule: str,
    *,
    effect: str,
    canon: Sequence[str],
    why: str,
    rule_id: str | None = None,
    global_safe: bool | None = None,
    context: str = "rule",
) -> PermissionRule:
    """Convert one Claude permission rule string into a validated semantic rule.

    Without ``rule_id`` the id is derived deterministically from the target
    (``mcp.<server>.<tool>``, ``shell.<slug>``, ``file.<action>.<slug>``).
    Without ``global_safe`` the flag is inferred: MCP rules and ``deny`` rules on
    universal executables are global-safe; every other rule is repo-local.
    """
    target = _claude_rule_target(rule, context=context)
    raw: dict[str, Any] = {
        "id": _derive_rule_id(target) if rule_id is None else rule_id,
        **target,
        "effect": effect,
        "global_safe": _infer_global_safe(target, effect) if global_safe is None else global_safe,
        "canon": canon,
        "why": why,
    }
    return validate_semantic_rule(raw, context=context)


def compile_rule_to_claude(rule: PermissionRule) -> str:
    """Return the Claude permission rule string for ``rule``."""
    if not isinstance(rule, (McpPermissionRule, ShellPermissionRule, FilePermissionRule)):
        problem = f"cannot compile {type(rule).__name__}; expected a semantic permission rule"
        raise SemanticPermissionPolicyError("compile", problem)
    return rule.to_claude_rule()


def compile_policy_to_claude_dict(
    policy: SemanticPermissionPolicy,
    *,
    enabled_mcp_servers: Collection[str] | None = None,
) -> dict[str, Any]:
    """Project ``policy`` into the Claude ``schema: 1`` permission payload.

    ``enabled_mcp_servers`` keeps only the MCP rules for those servers (shell and
    file rules always project); ``None`` projects every rule. An empty projection
    is refused rather than emitted, because it would silently drop every deny.
    """
    if not isinstance(policy, SemanticPermissionPolicy):
        problem = f"expected a SemanticPermissionPolicy, not {type(policy).__name__}"
        raise SemanticPermissionPolicyError("compile", problem)
    projected = policy if enabled_mcp_servers is None else policy.filter(mcp_servers=enabled_mcp_servers)
    if not projected.rules:
        problem = "projects to an empty Claude permission policy"
        raise SemanticPermissionPolicyError(policy.source, problem)
    return {
        "schema": LEGACY_CLAUDE_POLICY_SCHEMA,
        "rules": [
            {
                "rule": compile_rule_to_claude(rule),
                "effect": rule.effect,
                "canon": list(rule.canon),
                "why": rule.why,
            }
            for rule in projected.rules
        ],
    }


def _convert_legacy_rules(entries: Sequence[Any], *, source: str) -> list[PermissionRule]:
    converted: list[PermissionRule] = []
    used_ids: set[str] = set()
    for index, entry in enumerate(entries):
        context = f"{source} rules[{index}]"
        if not isinstance(entry, Mapping):
            problem = f"must be a JSON object, not {type(entry).__name__}"
            raise SemanticPermissionPolicyError(context, problem)
        if set(entry) != _LEGACY_RULE_FIELDS:
            problem = f"schema-1 rules have exactly the fields {', '.join(sorted(_LEGACY_RULE_FIELDS))}"
            raise SemanticPermissionPolicyError(context, problem)
        canon = entry["canon"]
        if not isinstance(canon, (list, tuple)):
            problem = "canon must be a non-empty list of non-empty strings"
            raise SemanticPermissionPolicyError(context, problem)
        rule = parse_claude_rule_string(
            entry["rule"],
            effect=entry["effect"],
            canon=tuple(canon),
            why=entry["why"],
            context=context,
        )
        # Distinct targets can share a slug (``git push`` vs ``git push *``).
        # Suffix deterministically; a true duplicate target still fails below.
        if rule.id in used_ids:
            suffix = 2
            while f"{rule.id}-{suffix}" in used_ids:
                suffix += 1
            rule = dataclasses.replace(rule, id=f"{rule.id}-{suffix}")
        used_ids.add(rule.id)
        converted.append(rule)
    return converted


def validate_semantic_policy(raw: Any, *, source: str = "<policy>") -> SemanticPermissionPolicy:
    """Validate a ``schema: 2`` policy payload (or convert a legacy Claude ``schema: 1`` one)."""
    if not isinstance(raw, Mapping):
        problem = f"must be a JSON object, not {type(raw).__name__}"
        raise SemanticPermissionPolicyError(source, problem)
    present = set(raw)
    if present != _POLICY_FIELDS:
        missing = sorted(_POLICY_FIELDS - present)
        unknown = sorted(map(str, present - _POLICY_FIELDS))
        problem = f"policy must have exactly the fields schema and rules (missing {missing}, unknown {unknown})"
        raise SemanticPermissionPolicyError(source, problem)
    schema = raw["schema"]
    if type(schema) is not int or schema not in {SEMANTIC_POLICY_SCHEMA, LEGACY_CLAUDE_POLICY_SCHEMA}:
        problem = (
            f"schema {schema!r} must be the integer {SEMANTIC_POLICY_SCHEMA} (or legacy {LEGACY_CLAUDE_POLICY_SCHEMA})"
        )
        raise SemanticPermissionPolicyError(source, problem)
    rules = raw["rules"]
    if not isinstance(rules, (list, tuple)) or not rules:
        problem = "rules must be a non-empty list"
        raise SemanticPermissionPolicyError(source, problem)
    if schema == LEGACY_CLAUDE_POLICY_SCHEMA:
        parsed = _convert_legacy_rules(rules, source=source)
    else:
        parsed = [validate_semantic_rule(item, context=f"{source} rules[{index}]") for index, item in enumerate(rules)]
    return SemanticPermissionPolicy(rules=tuple(parsed), source=source)


class _StrictJsonError(ValueError):
    pass


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for key, value in pairs:
        if key in payload:
            message = f"duplicate JSON key {key!r}"
            raise _StrictJsonError(message)
        payload[key] = value
    return payload


def _reject_json_constant(constant: str) -> Any:
    message = f"non-standard JSON constant {constant!r}"
    raise _StrictJsonError(message)


def _load_policy_file(path: Path, *, source: str, fragment: bool = False) -> SemanticPermissionPolicy:
    """Strictly load one policy file; a ``fragment`` must declare ``schema: 2``.

    A missing base policy raises ``FileNotFoundError``; every other failure,
    including a fragment that vanished after it was checked, raises
    :class:`SemanticPermissionPolicyError`.
    """
    try:
        data = path.read_bytes()
    except (OSError, ValueError) as exc:
        if isinstance(exc, FileNotFoundError) and not fragment:
            raise
        problem = f"cannot read policy file: {type(exc).__name__}: {exc}"
        raise SemanticPermissionPolicyError(source, problem) from exc
    try:
        raw = json.loads(
            data.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_json_constant,
        )
    except (ValueError, RecursionError) as exc:
        # ValueError covers strict-JSON violations, JSONDecodeError,
        # UnicodeDecodeError, and integers past the interpreter's digit limit.
        problem = f"invalid policy JSON: {exc}"
        raise SemanticPermissionPolicyError(source, problem) from exc
    if fragment:
        _require_schema(raw, SEMANTIC_POLICY_SCHEMA, source=source)
    return validate_semantic_policy(raw, source=source)


def _fragment_file_problem(path: Path) -> str | None:
    """Return why ``path`` cannot name a fragment: fragments are absolute regular files, never symlinks."""
    if not path.is_absolute():
        return "is relative; fragment paths must be absolute"
    try:
        mode = path.lstat().st_mode
    except (OSError, ValueError) as exc:
        return f"is not a fragment file ({type(exc).__name__}: {exc})"
    if stat.S_ISLNK(mode):
        return "is a symlink, which is not a fragment file; name the regular file itself"
    if not stat.S_ISREG(mode):
        return "is not a fragment file (not a regular file)"
    return None


def _require_schema(raw: object, schema: int, *, source: str) -> None:
    declared = raw.get("schema") if isinstance(raw, Mapping) else None
    if type(declared) is not int or declared != schema:
        problem = f"policy fragments must declare schema {schema}, not {declared!r}"
        raise SemanticPermissionPolicyError(source, problem)


def merge_permission_policies(
    base: SemanticPermissionPolicy,
    fragments: Sequence[SemanticPermissionPolicy],
) -> SemanticPermissionPolicy:
    """Append ``fragments`` to ``base`` fail-closed.

    Refuses any fragment that reuses a rule id or semantic target already
    claimed by ``base`` or an earlier fragment (whatever the effect), that
    governs an MCP server in :data:`ALL_KNOWN_MCP_SERVERS`, or that governs an
    MCP server already governed by ``base`` or an earlier fragment. A fragment
    can therefore never redefine, loosen, or extend rules owned elsewhere.
    """
    if not isinstance(base, SemanticPermissionPolicy):
        problem = f"base must be a SemanticPermissionPolicy, not {type(base).__name__}"
        raise SemanticPermissionPolicyError("merge", problem)
    if isinstance(fragments, (str, bytes)) or not isinstance(fragments, Sequence):
        problem = f"fragments must be a sequence of SemanticPermissionPolicy, not {type(fragments).__name__}"
        raise SemanticPermissionPolicyError("merge", problem)
    id_owner = {rule.id: base.source for rule in base.rules}
    target_owner = {rule.target_key(): (base.source, rule.id) for rule in base.rules}
    server_owner = dict.fromkeys(base.mcp_servers(), base.source)
    merged = list(base.rules)
    for index, fragment in enumerate(fragments):
        if not isinstance(fragment, SemanticPermissionPolicy):
            problem = f"fragments[{index}] is {type(fragment).__name__}, not a SemanticPermissionPolicy"
            raise SemanticPermissionPolicyError("merge", problem)
        where = fragment.source
        for rule in fragment.rules:
            if rule.id in id_owner:
                problem = f"rule id {rule.id!r} is already defined by {id_owner[rule.id]}"
                raise SemanticPermissionPolicyError(where, problem)
            prior = target_owner.get(rule.target_key())
            if prior is not None:
                problem = (
                    f"rule {rule.id!r} ({rule.effect} {rule.to_claude_rule()!r}) conflicts with "
                    f"rule {prior[1]!r} from {prior[0]}; fragments may not redefine existing targets"
                )
                raise SemanticPermissionPolicyError(where, problem)
        for server in sorted(fragment.mcp_servers()):
            if server in ALL_KNOWN_MCP_SERVERS:
                problem = f"MCP server {server!r} is governed by the packaged WorkBay policy"
                raise SemanticPermissionPolicyError(where, problem)
            if server in server_owner:
                problem = f"MCP server {server!r} is already governed by {server_owner[server]}"
                raise SemanticPermissionPolicyError(where, problem)
        for rule in fragment.rules:
            id_owner[rule.id] = where
            target_owner[rule.target_key()] = (where, rule.id)
            merged.append(rule)
        for server in fragment.mcp_servers():
            server_owner[server] = where
    return SemanticPermissionPolicy(rules=tuple(merged), source=base.source)


def _fragment_from_payload(payload: object, *, source: str) -> SemanticPermissionPolicy:
    if isinstance(payload, SemanticPermissionPolicy):
        # Round-trip through the validators: the instance may be a subclass.
        raw: object = payload.to_dict()
    elif isinstance(payload, Path):
        problem = _fragment_file_problem(payload)
        if problem is not None:
            raise SemanticPermissionPolicyError(source, f"returned path {str(payload)!r} {problem}")
        return _load_policy_file(payload, source=f"{source} [{payload}]", fragment=True)
    elif isinstance(payload, Mapping):
        raw = payload
    else:
        problem = f"returned {type(payload).__name__}; expected a Path, a dict, or a SemanticPermissionPolicy"
        raise SemanticPermissionPolicyError(source, problem)
    _require_schema(raw, SEMANTIC_POLICY_SCHEMA, source=source)
    return validate_semantic_policy(raw, source=source)


def discover_permission_policy_fragments(
    *,
    entry_point_group: str = PERMISSION_POLICY_FRAGMENT_ENTRY_POINT,
) -> tuple[SemanticPermissionPolicy, ...]:
    """Load every installed ``schema: 2`` policy fragment, in ``(name, value)`` order.

    Trust boundary: this imports and calls code from installed distributions,
    so only call it (or ``include_installed_fragments=True``) for a Python
    environment you already trust to import. Each entry point names a callable
    taking no required arguments that returns an absolute ``Path`` to a regular
    (non-symlink) fragment JSON file, a raw fragment mapping, or a
    :class:`SemanticPermissionPolicy`. Any failure to enumerate, load, call,
    read, decode, or validate a provider raises
    :class:`SemanticPermissionPolicyError`.
    """
    try:
        entry_points = sorted(
            importlib.metadata.entry_points(group=entry_point_group), key=lambda ep: (ep.name, ep.value)
        )
    except Exception as exc:
        problem = f"failed to enumerate entry points: {type(exc).__name__}: {exc}"
        raise SemanticPermissionPolicyError(str(entry_point_group), problem) from exc
    fragments: list[SemanticPermissionPolicy] = []
    for entry_point in entry_points:
        source = f"{entry_point_group} entry point {entry_point.name!r} ({entry_point.value})"
        try:
            provider = entry_point.load()
        except Exception as exc:
            problem = f"failed to load: {type(exc).__name__}: {exc}"
            raise SemanticPermissionPolicyError(source, problem) from exc
        if not callable(provider):
            problem = f"is {type(provider).__name__}, not a callable fragment provider"
            raise SemanticPermissionPolicyError(source, problem)
        try:
            payload = provider()
        except Exception as exc:
            problem = f"provider raised {type(exc).__name__}: {exc}"
            raise SemanticPermissionPolicyError(source, problem) from exc
        try:
            fragment = _fragment_from_payload(payload, source=source)
        except SemanticPermissionPolicyError:
            raise
        except Exception as exc:
            problem = f"returned an unusable fragment: {type(exc).__name__}: {exc}"
            raise SemanticPermissionPolicyError(source, problem) from exc
        fragments.append(fragment)
    return tuple(fragments)


def _as_path(value: object, *, name: str) -> Path:
    if not isinstance(value, (str, os.PathLike)):
        problem = f"{name} must be a path, not {type(value).__name__}"
        raise SemanticPermissionPolicyError("load", problem)
    try:
        return Path(value)
    except (TypeError, ValueError) as exc:
        problem = f"{name} is not a usable path: {type(exc).__name__}: {exc}"
        raise SemanticPermissionPolicyError("load", problem) from exc


def _load_base_policy(path: Path, *, fallback_to_packaged: bool) -> SemanticPermissionPolicy:
    if path.suffix == ".json" or path.is_file():
        return _load_policy_file(path, source=str(path))
    if not path.is_dir():
        message = f"permission policy source {path} is neither a policy file nor a clone directory"
        raise FileNotFoundError(message)

    from workbay_bootstrap.surfaces import clone_layout_probe_roots

    roots = clone_layout_probe_roots(path)
    for relpath in (PERMISSIONS_POLICY_REL, LEGACY_CLAUDE_PERMISSIONS_POLICY_REL):
        for root in roots:
            candidate = root / relpath
            if candidate.is_file():
                return _load_policy_file(candidate, source=str(candidate))
    if not fallback_to_packaged:
        probed = ", ".join(str(root) for root in roots)
        message = f"no permission policy under clone {path} (probed {probed})"
        raise FileNotFoundError(message)

    # The installed workbay-system package ships the same payload; an older one
    # may predate the semantic policy and carry only the legacy Claude policy.
    from workbay_system import data_root

    packaged_root = data_root()
    for relpath in (PERMISSIONS_POLICY_REL, LEGACY_CLAUDE_PERMISSIONS_POLICY_REL):
        candidate = packaged_root / relpath
        if candidate.is_file():
            return _load_policy_file(candidate, source=str(candidate))
    message = f"no permission policy under clone {path} or packaged payload {packaged_root}"
    raise FileNotFoundError(message)


def load_permission_policy(
    path_or_clone: Path,
    *,
    fallback_to_packaged: bool = True,
    include_installed_fragments: bool = False,
    extra_fragment_paths: Sequence[Path] = (),
) -> SemanticPermissionPolicy:
    """Load the base permission policy and merge any requested fragments.

    ``path_or_clone`` is either a policy ``.json`` file (loaded as-is) or a
    clone directory, probed for ``config/permissions/policy.json`` and then the
    legacy ``config/claude-permissions/policy.json`` before falling back to the
    packaged payload. ``extra_fragment_paths`` (absolute paths to regular,
    non-symlink files) and, when ``include_installed_fragments`` opts in to
    running installed entry-point providers, the installed fragments must all
    be ``schema: 2`` and are merged with :func:`merge_permission_policies`.

    A missing base policy raises ``FileNotFoundError``; every other failure
    raises :class:`SemanticPermissionPolicyError`.
    """
    base_path = _as_path(path_or_clone, name="path_or_clone")
    for flag_name, flag in (
        ("fallback_to_packaged", fallback_to_packaged),
        ("include_installed_fragments", include_installed_fragments),
    ):
        if type(flag) is not bool:
            problem = f"{flag_name} must be a boolean"
            raise SemanticPermissionPolicyError("load", problem)
    if isinstance(extra_fragment_paths, (str, bytes, os.PathLike)) or not isinstance(extra_fragment_paths, Iterable):
        problem = f"extra_fragment_paths must be a sequence of paths, not {type(extra_fragment_paths).__name__}"
        raise SemanticPermissionPolicyError("load", problem)
    extra_paths: list[Path] = []
    for index, extra in enumerate(extra_fragment_paths):
        name = f"extra_fragment_paths[{index}]"
        extra_path = _as_path(extra, name=name)
        problem = _fragment_file_problem(extra_path)
        if problem is not None:
            raise SemanticPermissionPolicyError("load", f"{name} {str(extra_path)!r} {problem}")
        extra_paths.append(extra_path)

    base = _load_base_policy(base_path, fallback_to_packaged=fallback_to_packaged)
    fragments = [_load_policy_file(extra, source=str(extra), fragment=True) for extra in extra_paths]
    if include_installed_fragments:
        fragments.extend(discover_permission_policy_fragments())
    if not fragments:
        return base
    return merge_permission_policies(base, fragments)
