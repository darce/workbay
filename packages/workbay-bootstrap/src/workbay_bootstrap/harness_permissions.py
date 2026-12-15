"""Cross-harness projection of the semantic permission policy (``schema: 2``).

Each WorkBay harness gets a pure, deterministic compiler that lowers a validated
:class:`~workbay_bootstrap.permission_policy.SemanticPermissionPolicy` into a
typed :class:`PermissionProjectionResult` receipt. The receipt is either
``projected`` (native rule strings for the harness's permission surface) or
``unsupported_by_harness`` (a typed ``reason`` plus ``capability_gaps``), so no
rule is ever dropped silently. Every receipt records the ``scope``, the
``enabled_mcp_servers`` filter and the ``rule_counts`` it was compiled with.

Per-harness metadata lives in :data:`HARNESS_PERMISSION_SPECS` and mirrors the
``harness_capabilities.permission_projection.rows`` of the harness protocol
contract. Dispatch by harness key goes through the ``HARNESSES`` registry in
:mod:`workbay_bootstrap.harnesses`; every adapter's ``compile_permissions``
delegates to the compiler for its harness here.

Scopes
------
``scope`` bounds the blast radius of a projection:

* ``"mcp"``: MCP rules only (the fail-safe default for every harness whose
  target is not repo-scoped Claude Code).
* ``"global-safe"``: rules marked ``global_safe`` (safe in every repository).
* ``"all"``: every rule (the default for repo-scoped ``.claude/settings.json``).

``scope=None`` selects the harness default (``HarnessPermissionSpec.default_scope``).
``enabled_mcp_servers`` additionally keeps only the MCP rules for those
servers; shell and file rules are unaffected. ``None`` keeps every server.

Cursor (two tiers)
------------------
Cursor's CLI permission file (``.cursor/cli.json``) has only ``allow`` and
``deny``; anything unlisted prompts. The Cursor compiler therefore:

* never places an ``ask`` rule in ``allow``. Ask rules are omitted (so Cursor
  prompts) and their ids are recorded in ``omitted_ask_rules``;
* drops any ``allow`` whose match set may intersect an ``ask`` or ``deny``
  target. The overlap test (:func:`_spellings_may_intersect`) is a sound
  over-approximation: two globs count as overlapping unless they are proven
  disjoint, so a partial overlap such as ``Write(docs/**)`` and
  ``Write(**/CHANGELOG.md)`` is caught, not only a nested one. It covers the
  ``fnmatch`` reading and the globstar reading, where ``**`` matches zero or
  more directory segments (so ``Write(**/CHANGELOG.md)`` also governs
  ``CHANGELOG.md`` and ``Write(docs/**)`` governs ``docs``), and widens
  character classes, brace and extglob groups, escapes and negations. Shell
  rules are also compared as whole command lines, because a Cursor deny can
  match less than its semantic rule;
* never emits an empty tier. A local ``"allow": []`` overrides Cursor's global
  allowlist, so an empty tier is omitted instead.

Cursor prompts for an omitted ask target only while no allow entry covers it.
WorkBay emits no allow that may, but a user-authored allow can, so every ask
and deny target is carried in ``restricted_spellings`` and the sync reports
each allow entry that may reach one as a typed conflict. A user entry is
compared verbatim and with its whitespace normalized, and an entry that is not
a ``Tool(args)`` call fails closed: it may reach every target.

Cursor matches ``Shell(...)`` against the first token of a command line and
takes an optional ``command:args`` glob for the arguments, so a semantic shell
pattern ``make context`` lowers to ``Shell(make:context)``. A bare
``Shell(make)`` would match every ``make`` invocation, so a single-token
``allow`` (an exact zero-argument grant) is dropped with a warning instead of
widened. Write and edit actions both lower to Cursor's ``Write(...)``.

The Cursor sync records the entries WorkBay adds in a managed provenance
sidecar (``.cursor/.workbay-permissions-managed.json``). A re-sync prunes only
WorkBay-managed entries the current projection no longer grants; user-authored
entries are never modified.

Codex, VS Code and Grok have no repo-scoped, per-tool MCP approval surface.
They return ``unsupported_by_harness``. The Codex receipt never emits a
whole-server approval mode, because a server-wide grant would auto-approve that
server's ask and deny tools.
"""

from __future__ import annotations

import contextvars
import copy
import enum
import errno
import functools
import hashlib
import importlib
import inspect
import json
import math
import os
import re
import stat
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

from workbay_bootstrap.permission_policy import (
    EFFECTS,
    FilePermissionRule,
    McpPermissionRule,
    PermissionRule,
    SemanticPermissionPolicy,
    SemanticPermissionPolicyError,
    ShellPermissionRule,
    compile_rule_to_claude,
)

__all__ = [
    "CURSOR_CLI_PERMISSIONS_PATH",
    "CURSOR_PERMISSIONS_SIDECAR_PATH",
    "HARNESS_KEY_ALIASES",
    "HARNESS_PERMISSION_KEYS",
    "HARNESS_PERMISSION_SPECS",
    "PERMISSION_SCOPES",
    "PROJECTION_STATUSES",
    "RULE_COUNT_KEYS",
    "TARGET_SCOPES",
    "CursorPermissionConflict",
    "CursorPermissionsSyncPlan",
    "HarnessPermissionSpec",
    "PermissionProjectionError",
    "PermissionProjectionResult",
    "RestrictedSpelling",
    "apply_cursor_permissions_sync",
    "compile_agy_permissions_projection",
    "compile_all_harness_permissions",
    "compile_claude_permissions_projection",
    "compile_codex_permissions_projection",
    "compile_cursor_permissions_projection",
    "compile_grok_permissions_projection",
    "compile_vscode_permissions_projection",
    "normalize_permission_harness_key",
    "plan_cursor_permissions_sync",
    "render_cursor_cli_permissions_json",
]

ProjectionStatus = Literal["projected", "unsupported_by_harness"]
TargetScope = Literal["repo", "user_home", "repo_or_user_home"]
PermissionScope = Literal["mcp", "global-safe", "all"]
RestrictedEffect = Literal["ask", "deny"]

PROJECTION_STATUSES: tuple[ProjectionStatus, ...] = ("projected", "unsupported_by_harness")
TARGET_SCOPES: tuple[TargetScope, ...] = ("repo", "user_home", "repo_or_user_home")
PERMISSION_SCOPES: tuple[PermissionScope, ...] = ("mcp", "global-safe", "all")
# ``policy`` == ``selected`` + ``excluded_by_scope`` + ``excluded_by_mcp_servers``.
RULE_COUNT_KEYS: tuple[str, ...] = ("policy", "selected", "excluded_by_scope", "excluded_by_mcp_servers")
_RESTRICTED_EFFECTS: tuple[RestrictedEffect, ...] = ("ask", "deny")

# ``SemanticPermissionPolicy.filter`` arguments for each scope.
_SCOPE_FILTERS: Mapping[str, Mapping[str, Any]] = MappingProxyType(
    {
        "mcp": MappingProxyType({"kinds": ("mcp",)}),
        "global-safe": MappingProxyType({"global_safe_only": True}),
        "all": MappingProxyType({}),
    }
)

CURSOR_CLI_PERMISSIONS_PATH = Path(".cursor") / "cli.json"
CURSOR_PERMISSIONS_SIDECAR_PATH = Path(".cursor") / ".workbay-permissions-managed.json"
_CURSOR_TIERS = ("deny", "allow")
_SIDECAR_SCHEMA = 1
# Cursor sync reads (cli.json and its provenance sidecar) are refused beyond this size.
_CURSOR_FILE_MAX_BYTES = 16 * 1024 * 1024
_SIDECAR_KEYS = frozenset({"schema", "harness", "target_path", "managed"})


class PermissionProjectionError(ValueError):
    """A projection receipt, harness selection, or permission sync is invalid or unsafe."""


@dataclass(frozen=True)
class HarnessPermissionSpec:
    """Static permission-projection capabilities of one harness.

    Mirrors one ``permission_projection`` row of the harness protocol contract.
    """

    key: str
    status: ProjectionStatus
    target_scope: TargetScope
    target_path: str | None
    auto_sync_on_install: bool
    supported_tiers: tuple[str, ...]
    unsupported_reason: str | None = None
    capability_gaps: tuple[str, ...] = ()
    # Never emit an empty tier list: it would override the harness's broader
    # (global) list for that tier instead of leaving it alone.
    omit_empty_tiers: bool = False
    # Scope used when a compiler is called with ``scope=None``.
    default_scope: PermissionScope = "mcp"

    def __post_init__(self) -> None:
        if self.default_scope not in PERMISSION_SCOPES:
            problem = f"{self.key} default_scope {self.default_scope!r} must be one of {', '.join(PERMISSION_SCOPES)}"
            raise PermissionProjectionError(problem)


HARNESS_PERMISSION_SPECS: Mapping[str, HarnessPermissionSpec] = MappingProxyType(
    {
        "claude-code": HarnessPermissionSpec(
            key="claude-code",
            status="projected",
            target_scope="repo",
            target_path=".claude/settings.json",
            auto_sync_on_install=True,
            supported_tiers=("deny", "ask", "allow"),
            default_scope="all",
        ),
        "agy-cli": HarnessPermissionSpec(
            key="agy-cli",
            status="projected",
            target_scope="user_home",
            target_path="~/.gemini/antigravity-cli/settings.json",
            auto_sync_on_install=False,
            supported_tiers=("deny", "ask", "allow"),
        ),
        "cursor": HarnessPermissionSpec(
            key="cursor",
            status="projected",
            target_scope="repo_or_user_home",
            target_path=CURSOR_CLI_PERMISSIONS_PATH.as_posix(),
            auto_sync_on_install=False,
            supported_tiers=_CURSOR_TIERS,
            capability_gaps=("ask_tier",),
            omit_empty_tiers=True,
        ),
        "codex": HarnessPermissionSpec(
            key="codex",
            status="unsupported_by_harness",
            target_scope="repo",
            target_path=".codex/config.toml",
            auto_sync_on_install=False,
            supported_tiers=(),
            unsupported_reason="no_per_tool_mcp_approval_granularity",
            capability_gaps=("per_tool_mcp_allow_ask_split",),
        ),
        "vscode": HarnessPermissionSpec(
            key="vscode",
            status="unsupported_by_harness",
            target_scope="user_home",
            target_path=None,
            auto_sync_on_install=False,
            supported_tiers=(),
            unsupported_reason="no_repo_declarative_mcp_allowlist",
            capability_gaps=("repo_declarative_mcp_allowlist",),
        ),
        "grok": HarnessPermissionSpec(
            key="grok",
            status="unsupported_by_harness",
            target_scope="repo",
            target_path=".grok/",
            auto_sync_on_install=False,
            supported_tiers=(),
            unsupported_reason="no_declarative_mcp_permission_surface",
            capability_gaps=("declarative_mcp_permission_manifest",),
        ),
    }
)
HARNESS_PERMISSION_KEYS: tuple[str, ...] = tuple(HARNESS_PERMISSION_SPECS)

# Accepted spellings for harness selection; canonical keys map to themselves.
HARNESS_KEY_ALIASES: Mapping[str, str] = MappingProxyType(
    {
        **{key: key for key in HARNESS_PERMISSION_KEYS},
        "claude": "claude-code",
        "agy": "agy-cli",
        "antigravity": "agy-cli",
    }
)


def _string_tuple(values: object, *, name: str) -> tuple[str, ...]:
    if isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
        problem = f"{name} must be a collection of strings, not {type(values).__name__}"
        raise PermissionProjectionError(problem)
    items = tuple(values)
    if not all(isinstance(item, str) for item in items):
        problem = f"{name} entries must be strings"
        raise PermissionProjectionError(problem)
    return items


@dataclass(frozen=True)
class RestrictedSpelling:
    """An ask or deny target that no allow entry of a two-tier harness may reach.

    ``cursor_spellings`` are the target's Cursor rule strings (emitted for a
    deny, withheld for an omitted ask); ``claude_spellings`` are its semantic,
    Claude-form match strings. ``narrowed`` marks a deny whose Cursor spelling
    matches less than the semantic rule, so Cursor's deny tier cannot be relied
    on to block every action the rule covers.
    """

    rule_id: str
    effect: RestrictedEffect
    cursor_spellings: tuple[str, ...]
    claude_spellings: tuple[str, ...]
    narrowed: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.rule_id, str) or not self.rule_id:
            problem = "a restricted spelling needs a non-empty rule_id"
            raise PermissionProjectionError(problem)
        if self.effect not in _RESTRICTED_EFFECTS:
            problem = f"restricted spelling {self.rule_id!r} effect {self.effect!r} must be 'ask' or 'deny'"
            raise PermissionProjectionError(problem)
        for name in ("cursor_spellings", "claude_spellings"):
            values = _string_tuple(getattr(self, name), name=name)
            if not values:
                problem = f"restricted spelling {self.rule_id!r} must carry at least one entry in {name}"
                raise PermissionProjectionError(problem)
            object.__setattr__(self, name, values)
        if type(self.narrowed) is not bool:
            problem = f"restricted spelling {self.rule_id!r} narrowed must be a boolean"
            raise PermissionProjectionError(problem)
        if self.narrowed and self.effect != "deny":
            problem = f"restricted spelling {self.rule_id!r}: only a deny can be narrowed"
            raise PermissionProjectionError(problem)

    def to_dict(self) -> dict[str, Any]:
        return {
            "rule_id": self.rule_id,
            "effect": self.effect,
            "cursor_spellings": list(self.cursor_spellings),
            "claude_spellings": list(self.claude_spellings),
            "narrowed": self.narrowed,
        }


@dataclass(frozen=True)
class PermissionProjectionResult:
    """Typed receipt of projecting a semantic policy into one harness.

    Construction enforces the projection contract: ``reason`` is set iff the
    status is ``unsupported_by_harness`` (whose ``rules`` are always empty),
    only repo-scoped targets may sync on install, tiers are limited to the
    harness's supported tiers, harnesses that omit empty tiers never carry an
    empty rule list, ``rule_counts`` accounts for every policy rule, and
    ``restricted_spellings`` covers exactly the omitted ask rules (plus any
    deny targets).
    """

    harness: str
    status: ProjectionStatus
    target_scope: TargetScope
    target_path: str | None
    auto_sync_on_install: bool
    rules: dict[str, list[str]] = field(default_factory=dict)
    omitted_ask_rules: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    reason: str | None = None
    capability_gaps: tuple[str, ...] = ()
    scope: str | None = None
    enabled_mcp_servers: tuple[str, ...] | None = None
    rule_counts: dict[str, int] = field(default_factory=dict)
    restricted_spellings: tuple[RestrictedSpelling, ...] = ()

    def __post_init__(self) -> None:
        spec = HARNESS_PERMISSION_SPECS.get(self.harness)
        if spec is None:
            problem = f"unknown harness {self.harness!r}; expected one of {', '.join(HARNESS_PERMISSION_KEYS)}"
            raise PermissionProjectionError(problem)
        if self.status not in PROJECTION_STATUSES:
            problem = f"status {self.status!r} must be one of {', '.join(PROJECTION_STATUSES)}"
            raise PermissionProjectionError(problem)
        if self.target_scope not in TARGET_SCOPES:
            problem = f"target_scope {self.target_scope!r} must be one of {', '.join(TARGET_SCOPES)}"
            raise PermissionProjectionError(problem)
        if self.target_path is not None and not isinstance(self.target_path, str):
            problem = "target_path must be a string or None"
            raise PermissionProjectionError(problem)
        if type(self.auto_sync_on_install) is not bool:
            problem = "auto_sync_on_install must be a boolean"
            raise PermissionProjectionError(problem)
        if self.auto_sync_on_install and (self.target_scope != "repo" or self.status != "projected"):
            problem = "only a projected, repo-scoped permission target may sync on install"
            raise PermissionProjectionError(problem)
        unsupported = self.status == "unsupported_by_harness"
        if unsupported != (isinstance(self.reason, str) and bool(self.reason)):
            problem = "reason must be a non-empty string iff status is 'unsupported_by_harness'"
            raise PermissionProjectionError(problem)
        object.__setattr__(self, "rules", self._validated_rules(spec))
        if unsupported and self.rules:
            problem = "an unsupported_by_harness projection must not carry rules"
            raise PermissionProjectionError(problem)
        for name in ("omitted_ask_rules", "warnings", "capability_gaps"):
            object.__setattr__(self, name, _string_tuple(getattr(self, name), name=name))
        if self.omitted_ask_rules and "ask" in spec.supported_tiers:
            problem = f"{self.harness} supports an ask tier; ask rules must be projected, not omitted"
            raise PermissionProjectionError(problem)
        if self.scope is not None and self.scope not in PERMISSION_SCOPES:
            problem = f"scope {self.scope!r} must be one of {', '.join(PERMISSION_SCOPES)}"
            raise PermissionProjectionError(problem)
        if self.enabled_mcp_servers is not None:
            servers = _string_tuple(self.enabled_mcp_servers, name="enabled_mcp_servers")
            object.__setattr__(self, "enabled_mcp_servers", servers)
        object.__setattr__(self, "rule_counts", self._validated_rule_counts())
        object.__setattr__(self, "restricted_spellings", self._validated_restrictions())
        if unsupported and self.restricted_spellings:
            problem = "an unsupported_by_harness projection must not carry restricted spellings"
            raise PermissionProjectionError(problem)

    def _validated_rules(self, spec: HarnessPermissionSpec) -> dict[str, list[str]]:
        if not isinstance(self.rules, Mapping):
            problem = f"rules must be a mapping of tier to rule strings, not {type(self.rules).__name__}"
            raise PermissionProjectionError(problem)
        rules: dict[str, list[str]] = {}
        for tier, values in self.rules.items():
            if tier not in spec.supported_tiers:
                problem = f"{self.harness} does not support the {tier!r} tier"
                raise PermissionProjectionError(problem)
            strings = list(_string_tuple(values, name=f"rules[{tier!r}]"))
            if not strings and spec.omit_empty_tiers:
                problem = f"{self.harness} must omit an empty {tier!r} tier instead of emitting []"
                raise PermissionProjectionError(problem)
            rules[tier] = strings
        return rules

    def _validated_rule_counts(self) -> dict[str, int]:
        counts = self.rule_counts
        if not isinstance(counts, Mapping):
            problem = f"rule_counts must be a mapping, not {type(counts).__name__}"
            raise PermissionProjectionError(problem)
        if not counts:
            return {}
        if set(counts) != set(RULE_COUNT_KEYS) or any(type(value) is not int or value < 0 for value in counts.values()):
            problem = f"rule_counts must map exactly {', '.join(RULE_COUNT_KEYS)} to non-negative integers"
            raise PermissionProjectionError(problem)
        if counts["policy"] != sum(counts[key] for key in RULE_COUNT_KEYS[1:]):
            problem = "rule_counts must account for every policy rule as selected or excluded"
            raise PermissionProjectionError(problem)
        return {key: counts[key] for key in RULE_COUNT_KEYS}

    def _validated_restrictions(self) -> tuple[RestrictedSpelling, ...]:
        values = self.restricted_spellings
        if isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
            problem = f"restricted_spellings must be a collection, not {type(values).__name__}"
            raise PermissionProjectionError(problem)
        entries = tuple(values)
        if not all(isinstance(entry, RestrictedSpelling) for entry in entries):
            problem = "restricted_spellings entries must be RestrictedSpelling instances"
            raise PermissionProjectionError(problem)
        if {entry.rule_id for entry in entries if entry.effect == "ask"} != set(self.omitted_ask_rules):
            problem = "restricted_spellings must cover exactly the omitted ask rules"
            raise PermissionProjectionError(problem)
        return entries

    @property
    def projected(self) -> bool:
        return self.status == "projected"

    def to_dict(self) -> dict[str, Any]:
        """Return a JSON-serializable copy of the receipt."""
        return {
            "harness": self.harness,
            "status": self.status,
            "target_scope": self.target_scope,
            "target_path": self.target_path,
            "auto_sync_on_install": self.auto_sync_on_install,
            "scope": self.scope,
            "enabled_mcp_servers": None if self.enabled_mcp_servers is None else list(self.enabled_mcp_servers),
            "rule_counts": dict(self.rule_counts),
            "rules": {tier: list(values) for tier, values in self.rules.items()},
            "omitted_ask_rules": list(self.omitted_ask_rules),
            "restricted_spellings": [entry.to_dict() for entry in self.restricted_spellings],
            "warnings": list(self.warnings),
            "reason": self.reason,
            "capability_gaps": list(self.capability_gaps),
        }


def _select_rules(
    policy: SemanticPermissionPolicy,
    *,
    scope: str,
    enabled_mcp_servers: Collection[str] | None,
) -> SemanticPermissionPolicy:
    """Validate the compiler inputs and return the rules in scope, in policy order."""
    if not isinstance(policy, SemanticPermissionPolicy):
        problem = f"expected a validated SemanticPermissionPolicy, not {type(policy).__name__}"
        raise SemanticPermissionPolicyError("compile", problem)
    scope_filter = _SCOPE_FILTERS.get(scope) if isinstance(scope, str) else None
    if scope_filter is None:
        problem = f"scope {scope!r} must be one of {', '.join(PERMISSION_SCOPES)}"
        raise SemanticPermissionPolicyError("compile", problem)
    return policy.filter(mcp_servers=enabled_mcp_servers, **scope_filter)


@dataclass(frozen=True)
class _Selection:
    """The rules a compiler projects, plus the receipt metadata describing the selection."""

    policy: SemanticPermissionPolicy
    scope: str
    enabled_mcp_servers: tuple[str, ...] | None
    rule_counts: dict[str, int]

    def receipt_fields(self) -> dict[str, Any]:
        return {
            "scope": self.scope,
            "enabled_mcp_servers": self.enabled_mcp_servers,
            "rule_counts": dict(self.rule_counts),
        }


def _select(
    policy: SemanticPermissionPolicy,
    spec: HarnessPermissionSpec,
    *,
    scope: str | None,
    enabled_mcp_servers: Collection[str] | None,
) -> _Selection:
    resolved = spec.default_scope if scope is None else scope
    servers: Any = enabled_mcp_servers
    if servers is not None and not isinstance(servers, (str, bytes)) and isinstance(servers, Iterable):
        # Filtering runs twice below; a one-shot iterator must be read only once.
        servers = tuple(servers)
    selected = _select_rules(policy, scope=resolved, enabled_mcp_servers=servers)
    scoped = policy.filter(**_SCOPE_FILTERS[resolved])
    counts = {
        "policy": len(policy.rules),
        "selected": len(selected.rules),
        "excluded_by_scope": len(policy.rules) - len(scoped.rules),
        "excluded_by_mcp_servers": len(scoped.rules) - len(selected.rules),
    }
    normalized = None if servers is None else tuple(sorted(set(servers)))
    return _Selection(policy=selected, scope=resolved, enabled_mcp_servers=normalized, rule_counts=counts)


def _append_unique(values: list[str], item: str) -> None:
    if item not in values:
        values.append(item)


def _unique(values: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(values))


def _three_tier_rules(policy: SemanticPermissionPolicy, lower: Callable[[Any], str]) -> dict[str, list[str]]:
    rules: dict[str, list[str]] = {effect: [] for effect in EFFECTS}
    for rule in policy.rules:
        _append_unique(rules[rule.effect], lower(rule))
    return rules


def _projected(spec: HarnessPermissionSpec, selection: _Selection, **fields: Any) -> PermissionProjectionResult:
    gaps = list(spec.capability_gaps)
    for gap in fields.pop("capability_gaps", ()):
        _append_unique(gaps, gap)
    return PermissionProjectionResult(
        harness=spec.key,
        status=spec.status,
        target_scope=spec.target_scope,
        target_path=spec.target_path,
        auto_sync_on_install=spec.auto_sync_on_install,
        capability_gaps=tuple(gaps),
        **selection.receipt_fields(),
        **fields,
    )


# --- Claude Code ------------------------------------------------------------


def compile_claude_permissions_projection(
    policy: SemanticPermissionPolicy,
    *,
    scope: str | None = None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> PermissionProjectionResult:
    """Project ``policy`` into Claude Code ``permissions.{deny,ask,allow}`` rule strings.

    ``scope=None`` selects ``"all"``: ``.claude/settings.json`` is repo-scoped.
    """
    spec = HARNESS_PERMISSION_SPECS["claude-code"]
    selection = _select(policy, spec, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    return _projected(spec, selection, rules=_three_tier_rules(selection.policy, compile_rule_to_claude))


# --- Antigravity CLI ----------------------------------------------------------

_AGY_SIBLING_MODULE = "workbay_bootstrap.agy_permissions"
# Set while the sibling compiler runs, so a sibling that calls back into this
# projection gets the local lowering instead of recursing.
_AGY_DELEGATING: contextvars.ContextVar[bool] = contextvars.ContextVar("workbay_agy_delegating", default=False)


def _agy_rule(rule: PermissionRule) -> str:
    if isinstance(rule, McpPermissionRule):
        return f"mcp({rule.server}/{rule.tool})"
    if isinstance(rule, ShellPermissionRule):
        return f"command({rule.command_pattern})"
    if isinstance(rule, FilePermissionRule):
        return f"{rule.action}_file({rule.path_pattern})"
    problem = f"cannot compile {type(rule).__name__}; expected a semantic permission rule"
    raise SemanticPermissionPolicyError("compile", problem)


def _sibling_agy_compiler() -> Callable[..., Any] | None:
    """Return ``agy_permissions.compile_agy_permissions`` when that module ships, else ``None``.

    Only the sibling module itself being absent falls back; a sibling that
    fails to import, or ships without the compiler, is an error.
    """
    try:
        module = importlib.import_module(_AGY_SIBLING_MODULE)
    except ModuleNotFoundError as exc:
        if exc.name != _AGY_SIBLING_MODULE:
            raise
        return None
    compiler = getattr(module, "compile_agy_permissions", None)
    if not callable(compiler):
        problem = f"{_AGY_SIBLING_MODULE} must define a callable compile_agy_permissions"
        raise PermissionProjectionError(problem)
    return compiler


def _agy_tiers(output: object) -> tuple[dict[str, list[str]], tuple[str, ...]]:
    """Normalize the sibling compiler's output to ``deny``/``ask``/``allow`` rule strings plus warnings."""
    warnings: tuple[str, ...] = ()
    raw: object
    if isinstance(output, PermissionProjectionResult):
        if output.harness != "agy-cli":
            problem = f"{_AGY_SIBLING_MODULE}.compile_agy_permissions returned a {output.harness} receipt"
            raise PermissionProjectionError(problem)
        raw, warnings = output.rules, output.warnings
    else:
        raw = getattr(output, "rules", output)
        if isinstance(raw, Mapping) and isinstance(raw.get("permissions"), Mapping):
            raw = raw["permissions"]
    if not isinstance(raw, Mapping) or not set(raw) <= set(EFFECTS):
        problem = (
            f"{_AGY_SIBLING_MODULE}.compile_agy_permissions returned {type(output).__name__}; "
            "expected a mapping of deny/ask/allow rule strings"
        )
        raise PermissionProjectionError(problem)
    tiers = {effect: list(_string_tuple(raw.get(effect, ()), name=f"agy {effect} rules")) for effect in EFFECTS}
    return tiers, warnings


def _delegated_agy_rules(selection: _Selection) -> tuple[dict[str, list[str]], tuple[str, ...]] | None:
    """Compile through the sibling AGY compiler (the single SSOT), or ``None`` to use the local lowering."""
    if _AGY_DELEGATING.get():
        return None
    compiler = _sibling_agy_compiler()
    if compiler is None:
        return None
    try:
        parameters: Mapping[str, inspect.Parameter] = inspect.signature(compiler).parameters
    except (TypeError, ValueError):
        parameters = MappingProxyType({})
    open_keywords = any(param.kind is inspect.Parameter.VAR_KEYWORD for param in parameters.values())
    # The policy is already filtered, so a sibling that applies the same filter again is a no-op.
    options = {
        name: value
        for name, value in (("scope", selection.scope), ("enabled_mcp_servers", selection.enabled_mcp_servers))
        if open_keywords or name in parameters
    }
    token = _AGY_DELEGATING.set(True)
    try:
        output = compiler(selection.policy, **options)
    finally:
        _AGY_DELEGATING.reset(token)
    return _agy_tiers(output)


def compile_agy_permissions_projection(
    policy: SemanticPermissionPolicy,
    *,
    scope: str | None = None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> PermissionProjectionResult:
    """Project ``policy`` into Antigravity CLI ``permissions.{deny,ask,allow}`` rule strings.

    The rule strings come from ``agy_permissions.compile_agy_permissions`` when
    that module ships, so this receipt and the AGY sync share one compiler; the
    local lowering is only the fallback for builds without it. The target is a
    user-home file shared by every repository on the machine, so it is never
    synced on install, ``scope=None`` selects ``"mcp"``, and non-MCP rules
    carry a blast-radius warning.
    """
    spec = HARNESS_PERMISSION_SPECS["agy-cli"]
    selection = _select(policy, spec, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    delegated = _delegated_agy_rules(selection)
    if delegated is None:
        rules, warnings = _three_tier_rules(selection.policy, _agy_rule), []
    else:
        rules, warnings = delegated[0], list(delegated[1])
    global_rules = [rule.id for rule in selection.policy.rules if not isinstance(rule, McpPermissionRule)]
    if global_rules:
        _append_unique(
            warnings,
            f"scope {selection.scope!r} projects {len(global_rules)} shell/file rule(s) into the user-home "
            f"{spec.target_path}, which applies to every repository on this machine",
        )
    return _projected(spec, selection, rules=rules, warnings=tuple(warnings))


# --- Sound glob overlap ---------------------------------------------------------


class _Glob(enum.Enum):
    """Non-literal glob tokens: ``ANY`` matches one character, ``STAR`` any string."""

    ANY = "?"
    STAR = "*"


_GlobToken = str | _Glob

# A character that opens an extglob group when followed by "(" (``?(..)``, ``!(..)``).
_EXTGLOB_OPENERS = frozenset("?*+@!")
# Group openers and the closer of the widest group each could start.
_GLOB_GROUPS: Mapping[str, str] = MappingProxyType({"[": "]", "{": "}", "(": ")"})
_TOOL_CALL_RE = re.compile(r"([A-Za-z][A-Za-z0-9_]*)\((.*)\)", re.DOTALL)
# A user-authored ``Tool(args)`` entry, tolerating whitespace around the name and the parentheses.
_LENIENT_TOOL_CALL_RE = re.compile(r"\s*([A-Za-z][A-Za-z0-9_]*)\s*\((.*)\)\s*", re.DOTALL)
# Tools that govern the same actions in at least one harness compare as one tool.
_TOOL_ALIASES: Mapping[str, str] = MappingProxyType({"edit": "write"})
_PATH_TOOLS = frozenset({"read", "write"})


@functools.lru_cache(maxsize=8192)
def _glob_tokens(pattern: str) -> tuple[_GlobToken, ...]:
    """Tokenize ``pattern`` into a glob whose match set contains its match set in each covered dialect.

    The dialects covered are ``fnmatch`` (``*`` crosses ``/``) and globstar
    path globs (gitignore, Claude Code, Cursor, minimatch, bash ``globstar``),
    where ``*`` and ``?`` stay inside one segment and ``**`` matches zero or
    more whole segments. ``?`` keeps its meaning, and ``STAR`` crosses ``/``
    (so it covers both ``*`` and ``**``). A run of two or more ``*`` also
    absorbs one ``/`` on each side, because a globstar matches zero segments:
    ``**/X`` matches ``X``, ``a/**/b`` matches ``a/b`` and ``docs/**`` matches
    ``docs``, so they tokenize as ``*X``, ``a*b`` and ``docs*``. A single
    ``*`` keeps its separators. Every construct whose meaning differs between
    dialects widens to ``STAR``: a ``[...]`` class, a ``{...}`` brace group or
    a ``(...)``/extglob group (each spanning to the pattern's last closer), a
    backslash escape, and a leading ``!`` negation.
    """
    if pattern.startswith("!"):
        return (_Glob.STAR,)
    tokens: list[_GlobToken] = []

    def star() -> None:
        if not tokens or tokens[-1] is not _Glob.STAR:
            tokens.append(_Glob.STAR)

    index = 0
    while index < len(pattern):
        char = pattern[index]
        opener = "(" if char in _EXTGLOB_OPENERS and pattern.startswith("(", index + 1) else char
        if opener in _GLOB_GROUPS:
            star()
            index = max(pattern.rfind(_GLOB_GROUPS[opener]), index) + 1
            continue
        if pattern.startswith("**", index):
            # Dropping a literal next to a STAR only widens the match set, so this stays sound.
            if tokens and tokens[-1] == "/":
                tokens.pop()
            star()
            while pattern.startswith("*", index):
                index += 1
            if pattern.startswith("/", index):
                index += 1
            continue
        if char in "*\\":
            star()
        elif char == "?":
            tokens.append(_Glob.ANY)
        else:
            tokens.append(char)
        index += 1
    return tuple(tokens)


def _literal_prefix(tokens: Sequence[_GlobToken]) -> str:
    chars: list[str] = []
    for token in tokens:
        if isinstance(token, _Glob):
            break
        chars.append(token)
    return "".join(chars)


def _literal_suffix(tokens: Sequence[_GlobToken]) -> str:
    return _literal_prefix(tokens[::-1])[::-1]


def _tokens_share_char(first: _GlobToken, second: _GlobToken) -> bool:
    return isinstance(first, _Glob) or isinstance(second, _Glob) or first == second


def _product_accepts(first: Sequence[_GlobToken], second: Sequence[_GlobToken]) -> bool:
    """Search the product of two glob automata for a string both accept."""
    end = (len(first), len(second))
    seen = {(0, 0)}
    pending = [(0, 0)]
    while pending:
        i, j = pending.pop()
        if (i, j) == end:
            return True
        steps: list[tuple[int, int]] = []
        star_i = i < end[0] and first[i] is _Glob.STAR
        star_j = j < end[1] and second[j] is _Glob.STAR
        if star_i:
            steps.append((i + 1, j))
        if star_j:
            steps.append((i, j + 1))
        if i < end[0] and j < end[1] and not (star_i and star_j) and _tokens_share_char(first[i], second[j]):
            # Consume one common character; a star stays put to match more.
            steps.append((i if star_i else i + 1, j if star_j else j + 1))
        for step in steps:
            if step not in seen:
                seen.add(step)
                pending.append(step)
    return False


@functools.lru_cache(maxsize=16384)
def _globs_may_intersect(first: str, second: str) -> bool:
    """Return ``False`` only if no string can match both glob patterns.

    Sound by construction: both patterns are first widened by
    :func:`_glob_tokens`, whose match set covers the ``fnmatch`` and globstar
    (zero-or-more-segment ``**``) readings. The prefilter reads those same
    widened tokens, so the separators a globstar absorbs never enter a literal
    prefix or suffix (``a/**/b`` has prefix ``a`` and suffix ``b``). A common
    match starts with both literal prefixes and ends with both literal
    suffixes, so if neither prefix (or suffix) extends the other, the patterns
    are disjoint. Otherwise the product automaton is searched, which finds a
    common match iff the widened patterns share one.
    """
    a, b = _glob_tokens(first), _glob_tokens(second)
    prefix_a, prefix_b = _literal_prefix(a), _literal_prefix(b)
    if not (prefix_a.startswith(prefix_b) or prefix_b.startswith(prefix_a)):
        return False
    suffix_a, suffix_b = _literal_suffix(a), _literal_suffix(b)
    if not (suffix_a.endswith(suffix_b) or suffix_b.endswith(suffix_a)):
        return False
    return _product_accepts(a, b)


def _tool_call(spelling: str) -> tuple[str, str] | None:
    """Split ``Tool(args)`` into a normalized tool name and its argument glob."""
    match = _TOOL_CALL_RE.fullmatch(spelling)
    if match is None:
        return None
    tool = match.group(1).casefold()
    return _TOOL_ALIASES.get(tool, tool), match.group(2)


def _comparable_paths(first: str, second: str) -> tuple[str, str]:
    """Return two path globs under one anchoring, widening where anchoring is ambiguous.

    A leading ``./`` is dropped and ``~`` (some home directory) widens to
    ``*``. When only one pattern is absolute, the relative one is anchored
    under an unknown root (``*/``), so an absolute spelling of the same file
    still overlaps.
    """
    mixed = first.startswith(("/", "~")) != second.startswith(("/", "~"))
    return _anchored_path(first, unknown_root=mixed), _anchored_path(second, unknown_root=mixed)


def _anchored_path(path: str, *, unknown_root: bool) -> str:
    while path.startswith("./"):
        path = path[2:]
    if path.startswith("~"):
        return f"*{path[1:]}"
    if unknown_root and not path.startswith("/"):
        return f"*/{path}"
    return path


def _spellings_may_intersect(first: str, second: str) -> bool:
    """Return ``False`` only if no action can match both permission spellings.

    ``Tool(args)`` spellings of different tools (``Write(...)`` and
    ``Mcp(...)``) govern different actions and are disjoint; the arguments of
    one tool are compared with :func:`_globs_may_intersect`. A string that is
    not a ``Tool(args)`` call is compared as a whole glob.
    """
    a, b = _tool_call(first), _tool_call(second)
    if a is None or b is None:
        return _globs_may_intersect(first, second)
    if a[0] != b[0]:
        return False
    if a[0] in _PATH_TOOLS:
        return _globs_may_intersect(*_comparable_paths(a[1], b[1]))
    return _globs_may_intersect(a[1], b[1])


def _cursor_match_forms(spelling: str) -> tuple[str, ...]:
    """Return Cursor spellings whose union covers what ``spelling`` matches.

    A bare ``Shell(cmd)`` matches ``cmd`` with any arguments, so it also yields
    ``Shell(cmd:*)``; a bare ``Mcp(name)`` may name a server or a tool.
    """
    call = _tool_call(spelling)
    if call is None or ":" in call[1]:
        return (spelling,)
    tool, inner = call
    if tool == "shell":
        return (spelling, f"Shell({inner}:*)")
    if tool == "mcp":
        return (spelling, f"Mcp({inner}:*)", f"Mcp(*:{inner})")
    return (spelling,)


def _command_line_forms(spelling: str) -> tuple[str, ...]:
    """Return semantic (Claude-form) match strings covering what a Cursor allow may approve.

    ``Shell(cmd:args)`` approves the command line ``cmd args`` (every ``:`` is
    tried as the separator, and ``args *`` also covers ``args``); a bare
    ``Shell(cmd)`` approves ``cmd`` with any arguments; ``Mcp(server:tool)``
    approves ``mcp__server__tool``. File spellings compare in Cursor form only.
    """
    call = _tool_call(spelling)
    if call is None:
        return (spelling,)
    tool, inner = call
    splits = [(inner[:index], inner[index + 1 :]) for index, char in enumerate(inner) if char == ":"]
    forms: list[str] = []
    if tool == "shell":
        if not splits:
            return (f"Bash({inner})", f"Bash({inner} *)")
        for base, args in splits:
            forms.append(f"Bash({base} {args})")
            if args == "*" or args.endswith(" *"):
                trimmed = args[:-1].rstrip()
                forms.append(f"Bash({base} {trimmed})" if trimmed else f"Bash({base})")
    elif tool == "mcp":
        if not splits:
            return (f"mcp__{inner}__*", f"mcp__*__{inner}")
        forms.extend(f"mcp__{server}__{name}" for server, name in splits)
    return tuple(_unique(forms))


def _allow_may_reach(spelling: str, restriction: RestrictedSpelling, *, semantic: Sequence[str] = ()) -> bool:
    """Return whether the Cursor allow ``spelling`` may approve an action ``restriction`` governs.

    Sound: the allow is compared with the restriction's Cursor spellings, and
    its command-line forms (plus ``semantic``, the allow rule's own Claude
    forms when known) with the restriction's semantic spellings. Only a pair of
    proven-disjoint comparisons clears the allow.
    """
    restricted = [form for target in restriction.cursor_spellings for form in _cursor_match_forms(target)]
    if any(_spellings_may_intersect(own, other) for own in _cursor_match_forms(spelling) for other in restricted):
        return True
    own_forms = _unique([*_command_line_forms(spelling), *semantic])
    return any(_spellings_may_intersect(own, other) for own in own_forms for other in restriction.claude_spellings)


def _user_allow_forms(entry: str) -> tuple[str, ...] | None:
    """Return the spellings a user-authored allow entry may mean, or ``None`` if it is not ``Tool(args)``.

    WorkBay never knows how leniently Cursor trims whitespace, so the entry is
    kept verbatim and also normalized: trimmed around the tool name and the
    arguments, inner whitespace runs collapsed to one space, and whitespace
    around each ``:`` dropped (``Mcp(server: *)`` reads as ``Mcp(server:*)``).
    """
    match = _LENIENT_TOOL_CALL_RE.fullmatch(entry)
    if match is None:
        return None
    tool, inner = match.groups()
    collapsed = " ".join(inner.split())
    forms = (entry, f"{tool}({inner.strip()})", f"{tool}({collapsed})", f"{tool}({re.sub(r' ?: ?', ':', collapsed)})")
    return tuple(_unique(forms))


def _user_allow_may_reach(entry: str, restriction: RestrictedSpelling) -> bool:
    """Return whether the ``cli.json`` allow ``entry`` may approve an action ``restriction`` governs.

    Fails closed: an entry that is blank matches nothing, but any other entry
    that is not a ``Tool(args)`` call may reach every restriction. A parsed
    entry is compared in each of its :func:`_user_allow_forms`.
    """
    if not entry.strip():
        return False
    forms = _user_allow_forms(entry)
    return forms is None or any(_allow_may_reach(form, restriction) for form in forms)


def _cursor_spellings_may_intersect(first: str, second: str) -> bool:
    return any(
        _spellings_may_intersect(own, other)
        for own in _cursor_match_forms(first)
        for other in _cursor_match_forms(second)
    )


# --- Cursor -----------------------------------------------------------------


def _cursor_path(path_pattern: str) -> str:
    """Lower a semantic path pattern to Cursor's workspace-relative form.

    A single leading ``/`` anchors at the repository root (Cursor scopes
    relative paths to the workspace); ``//`` marks a filesystem-absolute path.
    """
    if path_pattern.startswith("//"):
        return path_pattern[1:]
    # A bare "/" (the repository root) becomes "**", which is broader; only
    # deny and ask rules can name it, and a broader restriction fails closed.
    return path_pattern.removeprefix("/") or "**"


def _shell_parts(command_pattern: str) -> tuple[str, str]:
    parts = command_pattern.split(maxsplit=1)
    return parts[0], parts[1] if len(parts) > 1 else ""


def _cursor_shell_rules(rule: ShellPermissionRule) -> tuple[str, ...]:
    """Return Cursor ``Shell(...)`` spellings for ``rule``.

    ``Shell(<base>:<args>)`` matches the first token and the argument glob. For
    restrictions, ``<args> *`` and ``*`` also cover the bare command, which the
    ``command:args`` glob alone would not match.
    """
    base, args = _shell_parts(rule.command_pattern)
    if not args:
        return (f"Shell({base})",)
    spellings = [f"Shell({base}:{args})"]
    if rule.effect != "allow":
        if args == "*":
            spellings.append(f"Shell({base})")
        elif args.endswith(" *"):
            spellings.append(f"Shell({base}:{args[:-2].rstrip()})")
    return tuple(spellings)


def _cursor_rules(rule: PermissionRule) -> tuple[str, ...]:
    if isinstance(rule, McpPermissionRule):
        return (f"Mcp({rule.server}:{rule.tool})",)
    if isinstance(rule, ShellPermissionRule):
        return _cursor_shell_rules(rule)
    if isinstance(rule, FilePermissionRule):
        tool = "Read" if rule.action == "read" else "Write"
        return (f"{tool}({_cursor_path(rule.path_pattern)})",)
    problem = f"cannot compile {type(rule).__name__}; expected a semantic permission rule"
    raise SemanticPermissionPolicyError("compile", problem)


def _claude_match_forms(rule: PermissionRule) -> tuple[str, ...]:
    """Return the Claude spelling plus, for ``<cmd> *``, the bare ``<cmd>`` it also matches."""
    spelling = compile_rule_to_claude(rule)
    if isinstance(rule, ShellPermissionRule) and spelling.endswith(" *)"):
        return (spelling, spelling.removesuffix(" *)").rstrip() + ")")
    return (spelling,)


def _cursor_allow_problem(rule: PermissionRule) -> tuple[str, str] | None:
    """Return ``(capability_gap, warning)`` when Cursor cannot express ``rule`` as an exact allow."""
    if not isinstance(rule, ShellPermissionRule):
        return None
    base, args = _shell_parts(rule.command_pattern)
    if ":" in base:
        return (
            "shell_command_colon",
            f"dropped allow {rule.id!r}: command {base!r} contains ':', which Cursor reads as its "
            "command:args separator",
        )
    if not args:
        return (
            "exact_shell_allow",
            f"dropped allow {rule.id!r}: Cursor Shell({base}) would allow {base!r} with any arguments, "
            f"not only the exact command {rule.command_pattern!r}",
        )
    return None


def _cursor_restriction_warning(rule: PermissionRule) -> tuple[str, str] | None:
    """Return ``(capability_gap, warning)`` when a Cursor deny is narrower than the semantic rule."""
    if not isinstance(rule, ShellPermissionRule):
        return None
    base, _args = _shell_parts(rule.command_pattern)
    if ":" in base:
        return (
            "shell_command_colon",
            f"deny {rule.id!r} ({rule.command_pattern!r}): command {base!r} contains ':', which Cursor reads "
            "as its command:args separator, so the Cursor deny may not match",
        )
    if any(char in base for char in "*?["):
        return (
            "shell_first_token_match",
            f"deny {rule.id!r} ({rule.command_pattern!r}) can match anywhere in a command line, but Cursor "
            "matches Shell() rules against the first command token, so the Cursor deny is narrower",
        )
    return None


def _describe_restrictions(restrictions: Iterable[RestrictedSpelling]) -> str:
    return ", ".join(
        f"{entry.effect} {entry.rule_id!r}{' (narrowed in Cursor)' if entry.narrowed else ''}" for entry in restrictions
    )


def compile_cursor_permissions_projection(
    policy: SemanticPermissionPolicy,
    *,
    scope: str | None = None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> PermissionProjectionResult:
    """Project ``policy`` into Cursor CLI ``permissions.{deny,allow}`` rule strings.

    Ask rules are omitted (Cursor prompts for unlisted actions) and listed in
    ``omitted_ask_rules``. An allow whose match set may intersect any ask or
    deny target (sound over-approximation) is dropped with a warning naming the
    blocking rules, and an empty tier is omitted rather than emitted. Every ask
    and deny target is recorded in ``restricted_spellings`` for the sync's
    conflict check. ``scope=None`` selects ``"mcp"``.
    """
    spec = HARNESS_PERMISSION_SPECS["cursor"]
    selection = _select(policy, spec, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    deny: list[str] = []
    allow: list[str] = []
    omitted_ask: list[str] = []
    warnings: list[str] = []
    gaps: list[str] = []
    restrictions: list[RestrictedSpelling] = []
    allow_rules: list[PermissionRule] = []

    for rule in selection.policy.rules:
        if rule.effect == "allow":
            allow_rules.append(rule)
            continue
        cursor_forms = _cursor_rules(rule)
        narrowed = None
        if rule.effect == "ask":
            omitted_ask.append(rule.id)
        else:
            for spelling in cursor_forms:
                _append_unique(deny, spelling)
            narrowed = _cursor_restriction_warning(rule)
            if narrowed is not None:
                _append_unique(gaps, narrowed[0])
                warnings.append(narrowed[1])
        restrictions.append(
            RestrictedSpelling(
                rule_id=rule.id,
                effect=rule.effect,
                cursor_spellings=cursor_forms,
                claude_spellings=_claude_match_forms(rule),
                narrowed=narrowed is not None,
            )
        )

    for rule in allow_rules:
        problem = _cursor_allow_problem(rule)
        if problem is not None:
            _append_unique(gaps, problem[0])
            warnings.append(problem[1])
            continue
        (spelling,) = _cursor_rules(rule)
        # File rules compare in Cursor form, whose anchoring _cursor_path normalizes; in a
        # Claude path a leading "/" is repo-relative, so mixing the two would misanchor it.
        semantic = () if isinstance(rule, FilePermissionRule) else _claude_match_forms(rule)
        blocking = [entry for entry in restrictions if _allow_may_reach(spelling, entry, semantic=semantic)]
        if blocking:
            warnings.append(
                f"dropped allow {rule.id!r} ({spelling}): its match set may intersect "
                f"{_describe_restrictions(blocking)}, and Cursor has no ask tier, so the allow could "
                "auto-approve actions those rules must prompt for or block"
            )
            continue
        _append_unique(allow, spelling)

    if omitted_ask:
        warnings.append(
            f"omitted {len(omitted_ask)} ask rule(s) from Cursor (no ask tier); Cursor prompts for an omitted ask "
            "target only while no allow entry covers it. WorkBay emits no allow that may, but a user-authored "
            "or global Cursor allow can (the sync reports those in .cursor/cli.json as conflicts), and "
            "--force/--yolo approves every action that no deny rule blocks"
        )
    rules = {tier: values for tier, values in (("deny", deny), ("allow", allow)) if values}
    return _projected(
        spec,
        selection,
        rules=rules,
        omitted_ask_rules=tuple(omitted_ask),
        restricted_spellings=tuple(restrictions),
        warnings=tuple(warnings),
        capability_gaps=tuple(gaps),
    )


def _require_cursor_projection(projection: object) -> PermissionProjectionResult:
    if not isinstance(projection, PermissionProjectionResult) or projection.harness != "cursor":
        problem = "expected a Cursor PermissionProjectionResult"
        raise PermissionProjectionError(problem)
    if not projection.projected:
        problem = f"Cursor projection status is {projection.status!r}, not 'projected'"
        raise PermissionProjectionError(problem)
    return projection


def render_cursor_cli_permissions_json(projection: PermissionProjectionResult) -> dict[str, Any]:
    """Return the ``.cursor/cli.json`` payload for ``projection``; empty tiers are never emitted."""
    projection = _require_cursor_projection(projection)
    return {"permissions": {tier: list(projection.rules[tier]) for tier in _CURSOR_TIERS if projection.rules.get(tier)}}


# --- Cursor sync ----------------------------------------------------------------


_CursorAllowOwner = Literal["packaged", "operator", "user"]


@dataclass(frozen=True)
class CursorPermissionConflict:
    """A ``permissions.allow`` entry that may auto-approve an ask or deny target.

    ``managed`` identifies packaged allows. Combined sync also reports the
    owner of each conflicting occurrence when operator provenance is available.
    """

    allow: str
    rule_id: str
    effect: RestrictedEffect
    narrowed: bool
    managed: bool
    owner: _CursorAllowOwner | None = None

    @property
    def warning(self) -> str:
        operator_owned = self.owner == "operator"
        owner = "operator-managed" if operator_owned else ("WorkBay-managed" if self.managed else "user-authored")
        if self.effect == "ask":
            consequence = "Cursor auto-approves it instead of prompting"
        elif self.narrowed:
            consequence = "the Cursor deny spelling is narrower than the policy rule and may not block it"
        else:
            consequence = "only the exact Cursor deny spelling still blocks it"
        remedy = "" if self.managed or operator_owned else "; WorkBay never edits user-authored entries, so narrow or remove it"
        return (
            f"conflict: {owner} allow {self.allow} may approve actions governed by {self.effect} rule "
            f"{self.rule_id!r}: {consequence}{remedy}"
        )

    def to_dict(self) -> dict[str, Any]:
        receipt: dict[str, Any] = {
            "allow": self.allow,
            "rule_id": self.rule_id,
            "effect": self.effect,
            "narrowed": self.narrowed,
            "managed": self.managed,
        }
        if self.owner is not None:
            receipt["owner"] = self.owner
        return receipt


@dataclass(frozen=True)
class CursorPermissionsSyncPlan:
    """Dry-run result of syncing a Cursor projection into ``.cursor/cli.json``.

    ``added`` and ``removed`` list the WorkBay-managed entries the sync adds or
    prunes, and ``managed`` is the provenance record afterwards. ``conflicts``
    lists every remaining allow entry, user-authored ones included, that may
    auto-approve an ask or deny target. ``after`` is ``None`` when the file does
    not exist and nothing would be added. ``rendered`` and ``sidecar_rendered``
    are the exact texts a write commits (``None`` when unchanged);
    ``sidecar_staged`` records ownership for both settings images before
    ``cli.json`` is replaced, so recovery can tell whether a prune landed.
    """

    path: str
    existed: bool
    changed: bool
    before: dict[str, Any] | None
    after: dict[str, Any] | None
    added: dict[str, list[str]]
    removed: dict[str, list[str]]
    managed: dict[str, list[str]]
    conflicts: tuple[CursorPermissionConflict, ...]
    warnings: tuple[str, ...]
    rendered: str | None
    before_sha256: str | None
    sidecar_path: str
    sidecar_before_sha256: str | None
    sidecar_staged: str | None
    sidecar_rendered: str | None

    @property
    def has_conflicts(self) -> bool:
        return bool(self.conflicts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "existed": self.existed,
            "changed": self.changed,
            "before": copy.deepcopy(self.before),
            "after": copy.deepcopy(self.after),
            "added": {tier: list(values) for tier, values in self.added.items()},
            "removed": {tier: list(values) for tier, values in self.removed.items()},
            "managed": {tier: list(values) for tier, values in self.managed.items()},
            "sidecar_path": self.sidecar_path,
            "has_conflicts": self.has_conflicts,
            "conflicts": [conflict.to_dict() for conflict in self.conflicts],
            "warnings": list(self.warnings),
        }


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for key, value in pairs:
        if key in payload:
            problem = f"duplicate JSON key {key!r}"
            raise PermissionProjectionError(problem)
        payload[key] = value
    return payload


def _reject_json_constant(constant: str) -> Any:
    problem = f"non-standard JSON constant {constant!r}"
    raise PermissionProjectionError(problem)


def _finite_json_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        problem = f"JSON number {text!r} is not a finite float"
        raise PermissionProjectionError(problem)
    return value


def _parse_json_object(data: bytes, relpath: str) -> dict[str, Any]:
    """Parse strict JSON: no duplicate keys, no ``NaN``/``Infinity``, no non-finite numbers."""
    try:
        parsed = json.loads(
            data.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_json_constant,
            parse_float=_finite_json_float,
        )
    except (ValueError, RecursionError) as exc:
        problem = f"{relpath} is not valid strict JSON: {exc}"
        raise PermissionProjectionError(problem) from exc
    if not isinstance(parsed, dict):
        problem = f"{relpath} must contain a JSON object"
        raise PermissionProjectionError(problem)
    return parsed


def _render_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, indent=2, allow_nan=False, ensure_ascii=False) + "\n"


def _encode_cursor_json(rendered: str) -> bytes:
    try:
        return rendered.encode("utf-8")
    except UnicodeEncodeError as exc:
        problem = "Cursor permission JSON cannot be encoded as UTF-8"
        raise PermissionProjectionError(problem) from exc


@contextmanager
def _cursor_path_guard() -> Iterator[None]:
    """Raise every unsafe-path refusal or I/O failure of the Cursor sync as ``PermissionProjectionError``."""
    from workbay_bootstrap.agy_permissions import AgyPermissionSyncError, PermissionLockBusyError
    from workbay_bootstrap.mcp_sync import SurfacePathRefusalError

    try:
        yield
    except PermissionLockBusyError:
        raise
    except AgyPermissionSyncError as exc:
        raise PermissionProjectionError(str(exc)) from exc
    except SurfacePathRefusalError as exc:
        problem = f"refusing unsafe Cursor permission path: {exc}"
        raise PermissionProjectionError(problem) from exc
    except OSError as exc:
        detail = "refusing symlink" if exc.errno == errno.ELOOP else "I/O failure"
        problem = f"Cursor permission sync {detail} at {exc.filename or '<unknown>'}: {exc.strerror or exc}"
        raise PermissionProjectionError(problem) from exc


def _absolute_root(target: Path) -> Path:
    return Path(os.path.abspath(os.fspath(target)))


def _read_cursor_file_at(parent_fd: int, dest: Path) -> bytes | None:
    from workbay_bootstrap.mcp_sync import SurfacePathRefusalError

    try:
        fd = os.open(dest.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            problem = f"refusing non-regular file {dest}"
            raise SurfacePathRefusalError(problem)
        data = stream.read(_CURSOR_FILE_MAX_BYTES + 1)
    if len(data) > _CURSOR_FILE_MAX_BYTES:
        problem = f"{dest.parent.name}/{dest.name} exceeds the {_CURSOR_FILE_MAX_BYTES}-byte Cursor permission file limit"
        raise PermissionProjectionError(problem)
    return data


def _read_contained_file(target: Path, relpath: str) -> bytes | None:
    """Read ``relpath`` under ``target`` without following any symlink; ``None`` if it or its parent is absent.

    The root is pinned ``O_DIRECTORY|O_NOFOLLOW``, each parent and the file are
    opened no-follow from it, and the file must be regular. Path refusals raise
    ``mcp_sync.SurfacePathRefusalError``; callers wrap them in
    :func:`_cursor_path_guard`. A file larger than
    :data:`_CURSOR_FILE_MAX_BYTES` raises :class:`PermissionProjectionError`.
    """
    from workbay_bootstrap.mcp_sync import (
        _assert_pinned_root,
        _pin_consumer_root,
        _pin_contained_parent,
    )

    with _pin_consumer_root(target) as pinned:
        try:
            os.lstat(pinned.path / Path(relpath).parent)
        except FileNotFoundError:
            return None
        with _pin_contained_parent(pinned, relpath, create=False) as contained:
            parent_fd, _name, dest, validate = contained
            data = _read_cursor_file_at(parent_fd, dest)
            validate(require_dest=data is not None)
            _assert_pinned_root(pinned)
            return data


def _existing_cursor_tier(permissions: Mapping[str, Any], tier: str) -> list[str]:
    values = permissions.get(tier, [])
    if not isinstance(values, list) or not all(isinstance(item, str) for item in values):
        problem = f"{CURSOR_CLI_PERMISSIONS_PATH.as_posix()} permissions.{tier} must be a list of strings"
        raise PermissionProjectionError(problem)
    return values


def _managed_record(managed: Mapping[str, list[str]]) -> dict[str, Any]:
    return {
        "schema": _SIDECAR_SCHEMA,
        "harness": "cursor",
        "target_path": CURSOR_CLI_PERMISSIONS_PATH.as_posix(),
        "managed": {tier: list(managed.get(tier, [])) for tier in _CURSOR_TIERS},
    }


def _parse_cursor_managed(managed: object) -> dict[str, list[str]]:
    relpath = CURSOR_PERMISSIONS_SIDECAR_PATH.as_posix()
    if not isinstance(managed, dict) or not set(managed) <= set(_CURSOR_TIERS):
        problem = f"{relpath} must contain valid managed permission tiers"
        raise PermissionProjectionError(problem)
    tiers: dict[str, list[str]] = {}
    for tier in _CURSOR_TIERS:
        values = managed.get(tier, [])
        if not isinstance(values, list) or not all(isinstance(item, str) for item in values):
            problem = f"{relpath} managed.{tier} must be a list of strings"
            raise PermissionProjectionError(problem)
        tiers[tier] = values
    return tiers


def _parse_managed_record(
    data: bytes | None, settings: bytes | None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Return the stored record and its settled image for the settings on disk."""
    from workbay_bootstrap.agy_permissions import _settled_packaged_record

    relpath = CURSOR_PERMISSIONS_SIDECAR_PATH.as_posix()
    if data is None:
        return None, None
    record = _parse_json_object(data, relpath)
    schema = record.get("schema")
    if (
        set(record) - {"pending"} != _SIDECAR_KEYS
        or type(schema) is not int
        or schema != _SIDECAR_SCHEMA
        or record.get("harness") != "cursor"
        or record.get("target_path") != CURSOR_CLI_PERMISSIONS_PATH.as_posix()
    ):
        problem = (
            f"{relpath} is not a schema-{_SIDECAR_SCHEMA} WorkBay Cursor permission provenance record; "
            "refusing to guess which entries WorkBay manages"
        )
        raise PermissionProjectionError(problem)
    try:
        settled = _settled_packaged_record(record, settings, _parse_cursor_managed)
    except PermissionProjectionError:
        raise
    except ValueError as exc:
        problem = f"{relpath}: {exc}"
        raise PermissionProjectionError(problem) from exc
    return record, settled


def _remove_last(values: list[str], item: str) -> None:
    """Remove the last occurrence of ``item``: WorkBay appends its entries after user-authored ones."""
    del values[len(values) - 1 - values[::-1].index(item)]


def _cursor_allow_owners(
    allows: list[str], packaged_allows: Collection[str], operator_allows: Collection[str] | None,
) -> Iterator[tuple[str, list[_CursorAllowOwner]]]:
    packaged_owned, operator_owned = set(packaged_allows), set(operator_allows or ())
    for entry, copies in Counter(allows).items():
        owners: list[_CursorAllowOwner] = []
        if entry in operator_owned:
            owners.append("operator")
        if entry in packaged_owned:
            owners.append("packaged")
        if not owners or (operator_allows is not None and copies > len(owners)):
            owners.append("user")
        yield entry, owners


def _sync_restrictions(projection: PermissionProjectionResult) -> tuple[RestrictedSpelling, ...]:
    """Return every target an allow must not reach: the typed restrictions plus every projected deny."""
    restrictions = list(projection.restricted_spellings)
    covered = {spelling for entry in restrictions for spelling in entry.cursor_spellings}
    restrictions.extend(
        RestrictedSpelling(
            rule_id=f"deny:{spelling}", effect="deny", cursor_spellings=(spelling,), claude_spellings=(spelling,)
        )
        for spelling in projection.rules.get("deny", [])
        if spelling not in covered
    )
    return tuple(restrictions)


def _sha256(data: bytes | None) -> str | None:
    return None if data is None else hashlib.sha256(data).hexdigest()


def plan_cursor_permissions_sync(target: Path, projection: PermissionProjectionResult) -> CursorPermissionsSyncPlan:
    """Plan a sync of ``projection`` into ``<target>/.cursor/cli.json`` without writing.

    Entries WorkBay added are tracked in the provenance sidecar
    (:data:`CURSOR_PERMISSIONS_SIDECAR_PATH`). The sync adds the projection's
    missing deny and allow entries, prunes WorkBay-managed entries the
    projection no longer grants (a pruned deny warns ``weakened_managed_guard``),
    and skips an allow that may overlap an existing deny. User-authored entries
    and other keys are kept verbatim; an entry that already existed before
    WorkBay synced it stays user-authored. Every remaining allow entry is
    checked against the projection's ask and deny targets with the sound
    overlap test (a user entry also in its whitespace-normalized forms, and an
    entry that is not ``Tool(args)`` fails closed), and each possible overlap
    becomes a typed conflict and a warning. A tier is never introduced or left as ``[]``. A symlinked file,
    sidecar or parent, malformed or non-strict JSON, or a malformed
    ``permissions`` object or sidecar record, or a file over
    :data:`_CURSOR_FILE_MAX_BYTES`, is refused.
    """
    from workbay_bootstrap.agy_permissions import _packaged_plan_context, _stage_packaged_sidecar

    projection = _require_cursor_projection(projection)
    relpath = CURSOR_CLI_PERMISSIONS_PATH.as_posix()
    sidecar_relpath = CURSOR_PERMISSIONS_SIDECAR_PATH.as_posix()
    root = _absolute_root(target)
    with _cursor_path_guard():
        data = _read_contained_file(root, relpath)
        sidecar_data = _read_contained_file(root, sidecar_relpath)
    before = None if data is None else _parse_json_object(data, relpath)
    record, settled = _parse_managed_record(sidecar_data, data)
    recorded = {tier: [] for tier in _CURSOR_TIERS} if settled is None else settled["managed"]

    after: dict[str, Any] = copy.deepcopy(before) if before is not None else {}
    permissions = after.get("permissions", {})
    if not isinstance(permissions, dict):
        problem = f"{relpath} permissions must be a JSON object"
        raise PermissionProjectionError(problem)
    existing = {tier: _existing_cursor_tier(permissions, tier) for tier in _CURSOR_TIERS}
    tiers = {tier: list(values) for tier, values in existing.items()}
    # An entry is WorkBay-managed only while the record claims it and the file still holds it.
    managed = {tier: _unique(item for item in recorded[tier] if item in existing[tier]) for tier in _CURSOR_TIERS}
    desired = {tier: list(projection.rules.get(tier, [])) for tier in _CURSOR_TIERS}
    context = _packaged_plan_context(root / relpath)
    relinquished = {} if context is None else context.relinquished
    incoming = () if context is None else context.operator_restrictions
    retiring = {
        tier: set(relinquished.get(tier, ())).intersection(existing[tier]).difference(managed[tier])
        for tier in _CURSOR_TIERS
    }
    added: dict[str, list[str]] = {tier: [] for tier in _CURSOR_TIERS}
    removed: dict[str, list[str]] = {tier: [] for tier in _CURSOR_TIERS}
    warnings: list[str] = []

    for spelling in managed["deny"]:
        if spelling not in desired["deny"]:
            _remove_last(tiers["deny"], spelling)
            removed["deny"].append(spelling)
            warnings.append(
                f"weakened_managed_guard: removed WorkBay-managed deny {spelling}, "
                "which the current projection no longer denies"
            )
    for spelling in desired["deny"]:
        if spelling not in tiers["deny"]:
            tiers["deny"].append(spelling)
            added["deny"].append(spelling)

    # Ignore the operator-owned copy of an obsolete deny in the prospective
    # tiers. The operator phase removes it under the same destination lock.
    guarding_denies = list(tiers["deny"])
    for spelling in retiring["deny"].difference(desired["deny"]):
        _remove_last(guarding_denies, spelling)
    granted: list[str] = []
    for spelling in desired["allow"]:
        if any(_user_allow_may_reach(spelling, restriction) for restriction in incoming):
            warnings.append(f"skipped allow {spelling}: overlaps an operator restriction")
            continue
        covering = [deny for deny in guarding_denies if _cursor_spellings_may_intersect(spelling, deny)]
        if covering:
            warnings.append(f"skipped allow {spelling}: overlaps existing deny {', '.join(covering)}")
            continue
        granted.append(spelling)
    for spelling in managed["allow"]:
        if spelling not in granted:
            _remove_last(tiers["allow"], spelling)
            removed["allow"].append(spelling)
    for spelling in granted:
        if spelling not in tiers["allow"]:
            tiers["allow"].append(spelling)
            added["allow"].append(spelling)

    now_managed = {
        tier: [item for item in wanted if item in managed[tier] or item in added[tier] or item in retiring[tier]]
        for tier, wanted in (("deny", desired["deny"]), ("allow", granted))
    }
    restrictions = _sync_restrictions(projection)
    operator_allows = None if context is None else set(context.operator_managed.get("allow", ())) - set(now_managed["allow"])
    conflicts = tuple(
        CursorPermissionConflict(
            allow=entry,
            rule_id=restriction.rule_id,
            effect=restriction.effect,
            narrowed=restriction.narrowed,
            managed=owner == "packaged",
            owner=owner if context is not None else None,
        )
        for entry, owners in _cursor_allow_owners(tiers["allow"], now_managed["allow"], operator_allows)
        for restriction in restrictions
        if _user_allow_may_reach(entry, restriction)
        for owner in owners
    )
    warnings.extend(conflict.warning for conflict in conflicts)

    rendered = None
    if any(added.values()) or any(removed.values()):
        for tier in _CURSOR_TIERS:
            if tiers[tier]:
                permissions[tier] = tiers[tier]
            elif tier in permissions and existing[tier]:
                # Pruning emptied the tier: drop it, since "[]" would override Cursor's global list.
                del permissions[tier]
        after["permissions"] = permissions
        rendered = _render_json(after)

    final_record = _managed_record(now_managed)
    sidecar_staged = None
    if rendered is not None:
        staged = _stage_packaged_sidecar(_managed_record(recorded), {"managed": now_managed}, data, _encode_cursor_json(rendered))
        if staged != record:
            sidecar_staged = _render_json(staged)
    untracked = record is None and not any(now_managed.values()) and rendered is None
    sidecar_rendered = None
    if not untracked and (sidecar_staged is not None or final_record != record):
        sidecar_rendered = _render_json(final_record)

    return CursorPermissionsSyncPlan(
        path=relpath,
        existed=before is not None,
        changed=rendered is not None or sidecar_staged is not None or sidecar_rendered is not None,
        before=before,
        after=after if rendered is not None else copy.deepcopy(before),
        added={tier: values for tier, values in added.items() if values},
        removed={tier: values for tier, values in removed.items() if values},
        managed=now_managed,
        conflicts=conflicts,
        warnings=tuple(warnings),
        rendered=rendered,
        before_sha256=_sha256(data),
        sidecar_path=sidecar_relpath,
        sidecar_before_sha256=_sha256(sidecar_data),
        sidecar_staged=sidecar_staged,
        sidecar_rendered=sidecar_rendered,
    )


def _compare_cursor_sync_bytes(relpath: str, data: bytes | None, planned_sha256: str | None) -> None:
    if _sha256(data) != planned_sha256:
        problem = f"{relpath} changed while the permission sync was being planned; re-run the sync"
        raise PermissionProjectionError(problem)


def apply_cursor_permissions_sync(
    target: Path,
    projection: PermissionProjectionResult,
    *,
    apply: bool = False,
) -> dict[str, Any]:
    """Preview (default) or apply a Cursor permission sync into ``<target>/.cursor/cli.json``.

    The receipt ``action`` is ``"preview"`` with ``apply=False``, and
    ``"created"``/``"updated"`` once written. Nothing to change yields
    ``"unchanged"``, or ``"conflict"`` while any allow entry may reach an ask
    or deny target (``has_conflicts``, ``conflicts`` and ``warnings`` carry the
    details in every case). Writes go through the pinned-root, no-follow,
    ``0600`` atomic replace writer: the provenance record first, then
    ``cli.json``, then the final record. A file that changed since it was
    planned, or any symlinked path, is refused before the first write; every
    path refusal raises :class:`PermissionProjectionError`.
    """
    if type(apply) is not bool:
        problem = "apply must be a boolean"
        raise PermissionProjectionError(problem)
    from workbay_bootstrap.agy_permissions import _packaged_plan_context

    plan = plan_cursor_permissions_sync(target, projection)
    context = _packaged_plan_context(_absolute_root(target) / plan.path)
    if context is not None:
        publication = _cursor_publication_payloads(plan)
        context.settings_bytes = next((payload for path, payload in publication if path == plan.path), None)
        context.managed = plan.managed
        context.restricted_spellings = _sync_restrictions(projection)
        context.publish = lambda: _publish_cursor_plan(target, plan)
    receipt = plan.to_dict()
    if apply:
        receipt["action"] = _publish_cursor_plan(target, plan)
    elif plan.changed:
        receipt["action"] = "preview"
    else:
        receipt["action"] = "conflict" if plan.has_conflicts else "unchanged"
    return receipt


def _cursor_publication_payloads(plan: CursorPermissionsSyncPlan) -> list[tuple[str, bytes]]:
    publication = []
    for relpath, label, rendered in (
        (plan.sidecar_path, "staged provenance", plan.sidecar_staged),
        (plan.path, "settings", plan.rendered),
        (plan.sidecar_path, "final provenance", plan.sidecar_rendered),
    ):
        if rendered is None:
            continue
        data = _encode_cursor_json(rendered)
        if len(data) > _CURSOR_FILE_MAX_BYTES:
            problem = f"{relpath} {label} would exceed the {_CURSOR_FILE_MAX_BYTES}-byte limit"
            raise PermissionProjectionError(problem)
        publication.append((relpath, data))
    return publication


def _publish_cursor_plan(target: Path, plan: CursorPermissionsSyncPlan) -> str:
    if not plan.changed:
        return "conflict" if plan.has_conflicts else "unchanged"
    publication = _cursor_publication_payloads(plan)

    from workbay_bootstrap.agy_permissions import _permission_destination_lock
    from workbay_bootstrap.mcp_sync import (
        _assert_pinned_root,
        _commit_pinned_destination_bytes,
        _pin_consumer_root,
        _pin_contained_parent,
    )
    from workbay_bootstrap.operator_permissions import _require_no_pending_operator_write

    root = _absolute_root(target)
    directory = (root / plan.path).parent
    expected = {plan.path: plan.before_sha256, plan.sidecar_path: plan.sidecar_before_sha256}
    if not os.path.lexists(directory):
        # Refuse a stale plan without creating a previously absent directory.
        # This preflight only avoids that side effect. Publication always
        # compares again once the destination lock is held.
        with _cursor_path_guard():
            _require_no_pending_operator_write(root / plan.path)
            for relpath, digest in expected.items():
                _compare_cursor_sync_bytes(relpath, _read_contained_file(root, relpath), digest)
    with (
        _cursor_path_guard(),
        _pin_consumer_root(root) as pinned,
        _pin_contained_parent(pinned, plan.path, create=True) as contained,
        _permission_destination_lock(contained[0], directory),
    ):
        parent_fd, _name, _dest, validate = contained
        _assert_pinned_root(pinned)
        validate()
        _require_no_pending_operator_write(root / plan.path, dir_fd=parent_fd)
        for relpath, digest in expected.items():
            _compare_cursor_sync_bytes(relpath, _read_cursor_file_at(parent_fd, root / relpath), digest)
        for relpath, payload in publication:
            dest = root / relpath

            def validate_publication(*, require_dest: bool = False, rel: str = relpath, path: Path = dest) -> None:
                validate()
                if not require_dest:
                    _compare_cursor_sync_bytes(rel, _read_cursor_file_at(parent_fd, path), expected[rel])
                    if rel == plan.sidecar_path:
                        settings = _read_cursor_file_at(parent_fd, root / plan.path)
                        _compare_cursor_sync_bytes(plan.path, settings, expected[plan.path])

            _commit_pinned_destination_bytes(
                pinned, parent_fd, dest.name, dest, relpath, validate_publication, payload, mark_published=False,
            )
            expected[relpath] = _sha256(payload)
    return "updated" if plan.existed or plan.rendered is None else "created"


# --- Unsupported harnesses ----------------------------------------------------


def _unsupported(spec: HarnessPermissionSpec, selection: _Selection, *, detail: str) -> PermissionProjectionResult:
    rules = selection.policy.rules
    counts = {effect: sum(1 for rule in rules if rule.effect == effect) for effect in EFFECTS}
    summary = ", ".join(f"{effect}={count}" for effect, count in counts.items())
    warnings = (
        f"{len(rules)} permission rule(s) in scope {selection.scope!r} are not projected to {spec.key} "
        f"({summary}): {spec.unsupported_reason}",
        detail,
    )
    return PermissionProjectionResult(
        harness=spec.key,
        status=spec.status,
        target_scope=spec.target_scope,
        target_path=spec.target_path,
        auto_sync_on_install=spec.auto_sync_on_install,
        rules={},
        warnings=warnings,
        reason=spec.unsupported_reason,
        capability_gaps=spec.capability_gaps,
        **selection.receipt_fields(),
    )


def compile_codex_permissions_projection(
    policy: SemanticPermissionPolicy,
    *,
    scope: str | None = None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> PermissionProjectionResult:
    """Return the typed ``unsupported_by_harness`` receipt for Codex.

    ``.codex/config.toml`` exposes only a per-server MCP approval mode, with no
    per-tool allow/ask split. Emitting a server-wide automatic approval would
    auto-approve the server's ask and deny tools, so nothing is emitted.
    """
    spec = HARNESS_PERMISSION_SPECS["codex"]
    selection = _select(policy, spec, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    guarded = sorted(
        {
            rule.server
            for rule in selection.policy.rules
            if isinstance(rule, McpPermissionRule) and rule.effect != "allow"
        }
    )
    detail = (
        f"{spec.target_path} offers only a per-server MCP tool approval mode, not a per-tool allow/ask split; "
        "WorkBay emits no Codex permission config and never sets a server-wide automatic approval"
    )
    if guarded:
        detail += f" (servers owning ask/deny tools: {', '.join(guarded)})"
    return _unsupported(spec, selection, detail=detail)


def compile_vscode_permissions_projection(
    policy: SemanticPermissionPolicy,
    *,
    scope: str | None = None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> PermissionProjectionResult:
    """Return the typed ``unsupported_by_harness`` receipt for VS Code."""
    spec = HARNESS_PERMISSION_SPECS["vscode"]
    selection = _select(policy, spec, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    detail = (
        "VS Code approves MCP tools only through user-scoped settings, with no repo-local declarative "
        "allowlist; WorkBay does not modify the VS Code user profile"
    )
    return _unsupported(spec, selection, detail=detail)


def compile_grok_permissions_projection(
    policy: SemanticPermissionPolicy,
    *,
    scope: str | None = None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> PermissionProjectionResult:
    """Return the typed ``unsupported_by_harness`` receipt for Grok."""
    spec = HARNESS_PERMISSION_SPECS["grok"]
    selection = _select(policy, spec, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    detail = (
        f"{spec.target_path} has no declarative per-tool MCP permission manifest; "
        "WorkBay emits no Grok permission config"
    )
    return _unsupported(spec, selection, detail=detail)


# --- Cross-harness ----------------------------------------------------------


def normalize_permission_harness_key(name: str) -> str:
    """Return the canonical harness key for ``name`` (``agy`` -> ``agy-cli``, ``claude`` -> ``claude-code``)."""
    key = HARNESS_KEY_ALIASES.get(name) if isinstance(name, str) else None
    if key is None:
        problem = f"unknown harness {name!r}; expected one of {', '.join(sorted(HARNESS_KEY_ALIASES))}"
        raise PermissionProjectionError(problem)
    return key


def compile_all_harness_permissions(
    policy: SemanticPermissionPolicy,
    *,
    harnesses: Sequence[str] | None = None,
    scope: str | None = None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> dict[str, PermissionProjectionResult]:
    """Project ``policy`` through each selected harness adapter, keyed by canonical harness key.

    ``harnesses=None`` selects every registered harness. Aliases are
    normalized and duplicates collapse; an unknown name is refused.
    ``scope=None`` gives each harness its own default scope.
    """
    from workbay_bootstrap.harnesses import HARNESSES

    if harnesses is None:
        keys = list(HARNESSES)
    else:
        keys = []
        for name in _string_tuple(harnesses, name="harnesses"):
            _append_unique(keys, normalize_permission_harness_key(name))
    return {
        key: HARNESSES[key].compile_permissions(policy, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
        for key in keys
    }
