"""Wholesale Claude project settings ownership helpers (implementation note)."""

from __future__ import annotations

import errno
import fnmatch
import importlib.util
import json
import os
import posixpath
import re
import shlex
import stat
import sys
import uuid
from collections.abc import Collection, Iterable
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from workbay_bootstrap.harnesses import (
    CLAUDE_SETTINGS_PATH,
    HARNESS_PROTOCOL_REL,
    PLUGIN_MARKETPLACE_NAME,
    PLUGIN_SELECTOR,
)
from workbay_bootstrap.permission_policy import (
    CORE_MCP_SERVERS,
    PermissionRule,
    SemanticPermissionPolicy,
    SemanticPermissionPolicyError,
    compile_policy_to_claude_dict,
    compile_rule_to_claude,
    discover_permission_policy_fragments,
    load_permission_policy,
    merge_permission_policies,
    parse_claude_rule_string,
    validate_semantic_rule,
)

if TYPE_CHECKING:
    from workbay_protocol.bootstrap import PluginOverrideManifest

CLAUDE_SETTINGS_LOCAL_PATH = Path(".claude") / "settings.local.json"
CLAUDE_SETTINGS_HOOKS_PATH = Path(".claude") / "settings.hooks.json"
# Legacy Claude-only policy location. The semantic ``schema: 2`` policy at
# ``config/permissions/policy.json`` is preferred; ``permission_policy`` falls
# back to this path for clones that predate it.
CLAUDE_PERMISSIONS_POLICY_REL = Path("config/claude-permissions/policy.json")
# Target-repo MCP registrations that opt optional/fragment server rules in.
MCP_JSON_PATH = Path(".mcp.json")
_CODEBASE_GRAPH_MCP = "codebase-graph-mcp"
MANAGED_BY = "workbay-bootstrap"
MANAGED_TOP_LEVEL_KEYS = frozenset(
    {
        "hooks",
        "enabledPlugins",
        "extraKnownMarketplaces",
        "permissions",
        "_permission_overrides",
        "_managed_by",
    }
)
# Consumer-owned repository policy stays shared, unlike personal residual
# settings. Declare already-migrated policy in overrides.yaml, for example:
# components: {claude_settings_shared: {attribution: {commit: "", pr: ""}}}
# Never infer shared policy from the gitignored settings.local.json.
_SHARED_CONSUMER_VALUE_VALIDATORS = {
    "attribution": (lambda value: isinstance(value, dict), "a JSON object"),
    "enableAllProjectMcpServers": (lambda value: isinstance(value, bool), "a bool"),
    "disabledMcpjsonServers": (
        lambda value: (
            isinstance(value, list)
            and all(isinstance(item, str) and item.strip() for item in value)
            and len(value) == len(set(value))
        ),
        "a list of non-empty strings with no duplicates",
    ),
}
SHARED_CONSUMER_TOP_LEVEL_KEYS = frozenset(_SHARED_CONSUMER_VALUE_VALIDATORS)
# Bootstrap validates/renders these independently of the strict plugin model.
# Keep literal copies in the standalone generator and harness checker: the
# overlay clone can run with an older installed workbay_protocol.
# ``permissions`` is the canonical harness-neutral component; ``claude_permissions``
# remains its validated Claude-string alias.
BOOTSTRAP_SEPARATED_OVERRIDE_COMPONENTS = frozenset({"permissions", "claude_permissions", "claude_settings_shared"})
GENERATOR_SCRIPT = "scripts/generate_agent_workflows.py"
PLUGIN_OVERRIDE_MANIFEST = "overrides.yaml"


class ClaudePermissionError(ValueError):
    """A Claude permission component or effective allow rule is unsafe."""


@dataclass
class LoadedPluginOverrideManifest:
    """Typed plugin overrides plus components the protocol model does not own."""

    manifest: PluginOverrideManifest | None
    separated_components: dict[str, Any]

    @property
    def claude_permissions(self) -> dict[str, list[dict[str, Any]]]:
        return self.separated_components.get("claude_permissions", {"add": [], "remove": []})

    @property
    def permissions(self) -> dict[str, list[dict[str, Any]]]:
        """The canonical ``components.permissions`` declaration, as validated.

        ``add`` holds semantic ``schema: 2`` rule objects and/or Claude-string
        rule objects; ``remove`` holds ``{"id", "why"}`` and/or ``{"rule", "why"}``
        requests. Ids resolve against the policy at render time.
        """
        return self.separated_components.get("permissions", {"add": [], "remove": []})

    def to_payload(self) -> dict[str, Any]:
        if self.manifest is None:
            raise ValueError("cannot serialize a missing plugin override manifest")
        payload = self.manifest.model_dump(mode="python", exclude_unset=True)
        payload.setdefault("components", {}).update(deepcopy(self.separated_components))
        return payload


def _resolve_existing_in_clone(clone: Path, relpath: str) -> Path:
    from workbay_bootstrap.surfaces import clone_layout_probe_roots

    payload_root, nested_root, clone_root = clone_layout_probe_roots(clone)
    for root in (payload_root, nested_root, clone_root):
        candidate = root / relpath
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(
        f"missing {relpath!r} under clone {clone} (probed {payload_root}, {nested_root}, {clone_root})"
    )


def claude_generator_available(clone: Path) -> bool:
    """Whether the Claude settings generator script is resolvable in ``clone``.

    ``write_plugin_pins`` supports a clone-less call shape (``clone or target``)
    for callers that only need the marketplace pins; in that degenerate case
    there is no overlay generator/contract to render managed settings from, so
    the wholesale write must be skipped rather than raising — mirroring the
    ``ClaudeHarnessAdapter.activation_step`` ``skipped_no_contract``
    degradation. Real installs always pass a populated clone, so this returns
    True there and the wholesale write proceeds unchanged.
    """
    try:
        _resolve_existing_in_clone(clone, GENERATOR_SCRIPT)
    except FileNotFoundError:
        return False
    return True


def _load_generator_module(clone: Path):
    script = _resolve_existing_in_clone(clone, GENERATOR_SCRIPT)
    spec = importlib.util.spec_from_file_location("gaw_claude_settings", script)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load generator module from {script}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_harness_hooks(clone: Path) -> dict[str, Any]:
    contract_path = _resolve_existing_in_clone(clone, HARNESS_PROTOCOL_REL.as_posix())
    contract = yaml.safe_load(contract_path.read_text()) or {}
    hooks = contract.get("hooks")
    if not isinstance(hooks, dict):
        raise ValueError(f"{contract_path} is missing hooks")
    return hooks


def _validate_permission_rule(rule: Any, *, context: str) -> dict[str, Any]:
    if not isinstance(rule, dict):
        raise ValueError(f"{context} must be an object")
    name = rule.get("rule")
    effect = rule.get("effect")
    canon = rule.get("canon")
    why = rule.get("why")
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"{context}.rule must be a nonempty string")
    if name != name.strip():
        # Claude matches rules verbatim: a padded deny never restricts, and a
        # padded allow would slip past prefix-based validators.
        raise ValueError(f"{context}.rule {name!r} must not have leading or trailing whitespace")
    # Type first: a YAML list value (``effect: [allow]``) is unhashable.
    if not isinstance(effect, str) or effect not in {"deny", "ask", "allow"}:
        raise ValueError(f"{context}.effect must be deny, ask, or allow")
    if not isinstance(canon, list) or not canon or any(not isinstance(cite, str) or not cite.strip() for cite in canon):
        raise ValueError(f"{context}.canon must be a nonempty list of citations")
    if not isinstance(why, str) or not why.strip():
        raise ValueError(f"{context}.why must be a nonempty string")
    if set(rule) != {"rule", "effect", "canon", "why"}:
        raise ValueError(f"{context} has unknown fields")
    return {
        "rule": name,
        "effect": effect,
        "canon": list(canon),
        "why": why,
    }


def _requested_mcp_servers(enabled_mcp_servers: Iterable[str]) -> frozenset[str]:
    # A bare string would iterate as characters; a mapping (such as a resolved
    # MCP server spec table) contributes its keys.
    if isinstance(enabled_mcp_servers, (str, bytes)) or not isinstance(enabled_mcp_servers, Iterable):
        raise TypeError(
            f"enabled_mcp_servers must be a collection of MCP server names, not {type(enabled_mcp_servers).__name__}"
        )
    names = frozenset(enabled_mcp_servers)
    if any(not isinstance(name, str) for name in names):
        raise TypeError("enabled_mcp_servers entries must be strings")
    return names


def _resolve_permission_policy(
    clone: Path,
    enabled_mcp_servers: Iterable[str] | None,
) -> tuple[SemanticPermissionPolicy, frozenset[str]]:
    """Load the permission policy for ``clone`` and choose the MCP servers to project.

    The loader prefers the semantic ``config/permissions/policy.json``
    (``schema: 2``) and falls back to the legacy Claude ``schema: 1`` policy,
    in the clone and then in the installed workbay-system payload.

    ``None`` projects only :data:`CORE_MCP_SERVERS`, which is exactly the legacy
    Claude baseline. Otherwise the core servers are always projected, plus each
    requested server the policy governs. A requested server the base policy
    does not govern opts in to installed ``workbay.permission_policies``
    fragments. Server names are never hardcoded here: optional packages are
    discovered through their entry points alone.

    Installed fragments are consulted only when some requested server lies
    outside the base policy; a core- or optional-only registration (and
    ``None``) never runs entry-point providers. Whenever they are consulted,
    every installed fragment is discovered and validated together against the
    base policy exactly as
    ``load_permission_policy(..., include_installed_fragments=True)`` does, so
    a conflicting or unsafe fragment fails closed even when its own server is
    not requested. Only fragments governing a requested server are merged
    into the projection: a fragment's shell and file rules carry no server, so
    merging every fragment would let an installed but unregistered package's
    rules reach a repository that never opted in to it.

    Every policy validation failure surfaces as :class:`ClaudePermissionError`.
    """
    try:
        base = load_permission_policy(clone)
        if enabled_mcp_servers is None:
            return base, CORE_MCP_SERVERS
        requested = _requested_mcp_servers(enabled_mcp_servers)
        policy = base
        if requested - base.mcp_servers():
            fragments = discover_permission_policy_fragments()
            # Validation only: every installed fragment must merge cleanly.
            merge_permission_policies(base, fragments)
            selected = [fragment for fragment in fragments if requested & fragment.mcp_servers()]
            if selected:
                policy = merge_permission_policies(base, selected)
    except SemanticPermissionPolicyError as exc:
        raise ClaudePermissionError(str(exc)) from exc
    return policy, CORE_MCP_SERVERS | (requested & policy.mcp_servers())


def _compile_claude_permission_policy(
    policy: SemanticPermissionPolicy,
    enabled_mcp_servers: frozenset[str],
) -> dict[str, Any]:
    try:
        return compile_policy_to_claude_dict(policy, enabled_mcp_servers=enabled_mcp_servers)
    except SemanticPermissionPolicyError as exc:
        raise ClaudePermissionError(str(exc)) from exc


def _load_claude_permission_policy(
    clone: Path,
    *,
    enabled_mcp_servers: Collection[str] | None = None,
) -> dict[str, Any]:
    """Return the Claude ``schema: 1`` projection of the clone's permission policy.

    See :func:`_resolve_permission_policy` for how ``enabled_mcp_servers``
    selects the projected MCP servers.
    """
    policy, enabled = _resolve_permission_policy(clone, enabled_mcp_servers)
    return _compile_claude_permission_policy(policy, enabled)


def _read_json_object(path: Path) -> dict[str, Any] | None:
    try:
        if not path.is_file():
            return None
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return document if isinstance(document, dict) else None


def registered_mcp_servers(target: Path) -> frozenset[str]:
    """Return the MCP server names the target repository registers.

    Sources are the bootstrap ledger (``mcp_servers``, plus
    ``codebase_graph_enabled: true``) and the project ``.mcp.json``
    (``mcpServers`` keys). Unreadable or malformed files contribute nothing.
    That is safe because a name only selects rules the trusted permission
    policy already defines for that server: missing evidence falls back to
    the core baseline.
    """
    from workbay_protocol import BOOTSTRAP_MANIFEST_NAME

    names: set[str] = set()
    ledger = _read_json_object(target / BOOTSTRAP_MANIFEST_NAME)
    if ledger is not None:
        declared = ledger.get("mcp_servers")
        if isinstance(declared, (list, dict)):
            names.update(name for name in declared if isinstance(name, str))
        if ledger.get("codebase_graph_enabled") is True:
            names.add(_CODEBASE_GRAPH_MCP)
    mcp_json = _read_json_object(target / MCP_JSON_PATH)
    if mcp_json is not None:
        servers = mcp_json.get("mcpServers")
        if isinstance(servers, dict):
            names.update(name for name in servers if isinstance(name, str))
    return frozenset(names)


def _validate_claude_permission_overrides(
    declared: Any,
    *,
    manifest_path: Path,
) -> dict[str, list[dict[str, Any]]]:
    if not isinstance(declared, dict):
        raise ClaudePermissionError(f"{manifest_path} components.claude_permissions must be a mapping")
    unknown = set(declared) - {"add", "remove"}
    if unknown:
        raise ClaudePermissionError(
            f"{manifest_path} components.claude_permissions has unknown fields: {', '.join(sorted(unknown))}"
        )
    additions = declared.get("add", [])
    removals = declared.get("remove", [])
    if not isinstance(additions, list) or not isinstance(removals, list):
        raise ClaudePermissionError(f"{manifest_path} permission add and remove must be lists")
    validated_additions = [
        _validate_claude_string_addition(item, context=f"{manifest_path} components.claude_permissions.add[{index}]")
        for index, item in enumerate(additions)
    ]
    validated_removals: list[dict[str, Any]] = []
    for index, item in enumerate(removals):
        context = f"{manifest_path} components.claude_permissions.remove[{index}]"
        if not isinstance(item, dict):
            raise ClaudePermissionError(f"{context} must be an object")
        name = item.get("rule")
        why = item.get("why")
        if not isinstance(name, str) or not name.strip():
            raise ClaudePermissionError(f"{context}.rule must be a nonempty string")
        if not isinstance(why, str) or not why.strip():
            raise ClaudePermissionError(f"{context}.why is required to remove a policy rule")
        if set(item) != {"rule", "why"}:
            raise ClaudePermissionError(f"{context} accepts only rule and why")
        validated_removals.append({"rule": name, "why": why})
    removal_names = [item["rule"] for item in validated_removals]
    if len(removal_names) != len(set(removal_names)):
        raise ClaudePermissionError(f"{manifest_path} contains duplicate permission removals")
    return {"add": validated_additions, "remove": validated_removals}


_MCP_RULE_PREFIX = "mcp__"
_MCP_RULE_SEPARATOR = "__"
_RULE_GLOB_CHARS = frozenset("*?[")


def _broad_mcp_allow_problem(rule: str) -> str | None:
    """Return why a Claude allow rule grants more than one MCP tool, if it does.

    Claude reads ``mcp__<server>`` (no tool) as every tool of that server, and
    glob characters in the server or tool widen the grant the same way.
    """
    if not rule.startswith(_MCP_RULE_PREFIX):
        return None
    server, separator, tool = rule[len(_MCP_RULE_PREFIX) :].partition(_MCP_RULE_SEPARATOR)
    if not separator or not server or not tool:
        return f"allow rule {rule!r} must name exactly one tool as mcp__<server>__<tool>"
    if any(char in _RULE_GLOB_CHARS for char in rule):
        return f"allow rule {rule!r} is an MCP wildcard; MCP allow rules must name exactly one tool"
    return None


# Fixed id for validation-only semantic parses, so a problem never depends on
# the id a Claude rule string would derive.
_ALLOW_CHECK_RULE_ID = "claude-allow-check"
_ALLOW_CHECK_CANON = ("Effective Claude allow validation",)
_ALLOW_CHECK_WHY = "Every effective Claude allow passes the semantic allow validators."
# Claude tools whose allow rules the semantic policy expresses. A bare name
# (``Bash``, ``Read``) grants every command or path, so it must parse too.
_SEMANTIC_ALLOW_TOOL_RE = re.compile(r"(?:Bash|Read|Write|Edit)(?![A-Za-z0-9_])")


def _semantic_allow_problem(
    rule: str,
    *,
    canon: Iterable[str] = _ALLOW_CHECK_CANON,
    why: str = _ALLOW_CHECK_WHY,
) -> str | None:
    """Return why the semantic policy refuses ``rule`` as an allow, if it does.

    Runs :func:`permission_policy.parse_claude_rule_string`, so an allow gets
    exactly the validators a ``schema: 2`` rule gets. WorkBay action grants
    require registered mediated-safe prefixes. Shell wildcards require a
    registered query or mediated-safe action, and ``VAR=value`` overrides are
    refused. File grants must stay under a concrete repo directory with no
    ``..`` segment, and MCP grants must name one exact tool.
    """
    try:
        parse_claude_rule_string(
            rule,
            effect="allow",
            canon=tuple(canon),
            why=why,
            rule_id=_ALLOW_CHECK_RULE_ID,
            context="allow",
        )
    except SemanticPermissionPolicyError as exc:
        problem = (exc.problem or str(exc)).removeprefix(f"rule {_ALLOW_CHECK_RULE_ID!r}: ")
        return f"allow rule {rule!r} violates the semantic permission policy: {problem}"
    return None


def _effective_allow_problem(rule: str) -> str | None:
    """Return why an effective Claude allow rule is unsafe, if it is.

    Applies to every allow the render emits, whether it comes from the
    policy, an override addition, or the tracked document's carry-forward.
    The rule may not carry surrounding whitespace, an MCP allow must name
    exactly one tool, and every allow the semantic policy can express
    (``Bash``/``Read``/``Write``/``Edit``, bare or with an argument) must pass
    :func:`_semantic_allow_problem`. Allows for other Claude tools (such as
    ``WebFetch(...)``) are outside the semantic policy and pass through.
    """
    if rule != rule.strip():
        return f"allow rule {rule!r} must not have leading or trailing whitespace"
    if rule.startswith(_MCP_RULE_PREFIX):
        return _broad_mcp_allow_problem(rule)
    if _SEMANTIC_ALLOW_TOOL_RE.match(rule):
        return _semantic_allow_problem(rule)
    return None


def _validate_claude_string_addition(item: Any, *, context: str) -> dict[str, Any]:
    """Validate one Claude-string rule added by ``permissions`` or ``claude_permissions``.

    Both components share this path, so an addition is accepted or refused
    identically wherever it is declared. Deny and ask rules keep full Claude
    rule freedom. An allow must be a rule the semantic policy can express and
    must pass its allow validators (see :func:`_semantic_allow_problem`); a
    broad MCP grant is reported as such first.
    """
    try:
        rule = _validate_permission_rule(item, context=context)
    except ValueError as exc:
        raise ClaudePermissionError(str(exc)) from exc
    if rule["effect"] == "allow":
        problem = _broad_mcp_allow_problem(rule["rule"]) or _semantic_allow_problem(
            rule["rule"], canon=rule["canon"], why=rule["why"]
        )
        if problem is not None:
            raise ClaudePermissionError(f"{context} {problem}")
    return rule


def _lower_semantic_rule(rule: PermissionRule) -> dict[str, Any]:
    return {
        "rule": compile_rule_to_claude(rule),
        "effect": rule.effect,
        "canon": list(rule.canon),
        "why": rule.why,
    }


def _lower_permission_addition(item: dict[str, Any], *, context: str) -> dict[str, Any]:
    """Lower one validated ``components.permissions`` addition to a Claude rule dict."""
    if "kind" not in item:
        return dict(item)
    try:
        return _lower_semantic_rule(validate_semantic_rule(item, context=context))
    except SemanticPermissionPolicyError as exc:
        raise ClaudePermissionError(str(exc)) from exc


def _validate_permissions_component(
    declared: Any,
    *,
    manifest_path: Path,
) -> dict[str, list[dict[str, Any]]]:
    """Validate canonical ``components.permissions``.

    ``add`` takes semantic ``schema: 2`` rule objects (identified by ``kind``)
    or Claude-string rule objects (``rule``/``effect``/``canon``/``why``). A
    Claude-string allow passes the same semantic allow validators as a
    semantic rule (see :func:`_validate_claude_string_addition`), exactly as
    in the ``claude_permissions`` alias.
    ``remove`` takes ``{"id", "why"}`` naming a semantic policy rule id or
    ``{"rule", "why"}`` naming a compiled Claude rule string. The declared shape
    is retained so the manifest round-trips; lowering happens at render time.
    """
    context = f"{manifest_path} components.permissions"
    if not isinstance(declared, dict):
        raise ClaudePermissionError(f"{context} must be a mapping")
    unknown = set(declared) - {"add", "remove"}
    if unknown:
        raise ClaudePermissionError(f"{context} has unknown fields: {', '.join(sorted(map(str, unknown)))}")
    additions = declared.get("add", [])
    removals = declared.get("remove", [])
    if not isinstance(additions, list) or not isinstance(removals, list):
        raise ClaudePermissionError(f"{context} add and remove must be lists")

    validated_additions: list[dict[str, Any]] = []
    semantic_ids: set[str] = set()
    for index, item in enumerate(additions):
        item_context = f"{context}.add[{index}]"
        if isinstance(item, dict) and "kind" in item:
            try:
                rule = validate_semantic_rule(item, context=item_context)
            except SemanticPermissionPolicyError as exc:
                raise ClaudePermissionError(str(exc)) from exc
            if rule.id in semantic_ids:
                raise ClaudePermissionError(f"{item_context} repeats rule id {rule.id!r}")
            semantic_ids.add(rule.id)
            # Keep the declared object (validated as exactly the rule fields)
            # so rewriting overrides.yaml preserves the consumer's key order.
            validated_additions.append(deepcopy(item))
            continue
        validated_additions.append(_validate_claude_string_addition(item, context=item_context))

    validated_removals: list[dict[str, Any]] = []
    for index, item in enumerate(removals):
        item_context = f"{context}.remove[{index}]"
        if not isinstance(item, dict):
            raise ClaudePermissionError(f"{item_context} must be an object")
        why = item.get("why")
        if not isinstance(why, str) or not why.strip():
            raise ClaudePermissionError(f"{item_context}.why is required to remove a policy rule")
        keys = set(item) - {"why"}
        if keys not in ({"id"}, {"rule"}):
            raise ClaudePermissionError(f"{item_context} accepts exactly one of id or rule, plus why")
        (key,) = keys
        value = item[key]
        if not isinstance(value, str) or not value.strip():
            raise ClaudePermissionError(f"{item_context}.{key} must be a nonempty string")
        validated_removals.append({key: value, "why": why})
    removal_keys = [(key, value) for item in validated_removals for key, value in item.items() if key != "why"]
    if len(removal_keys) != len(set(removal_keys)):
        raise ClaudePermissionError(f"{manifest_path} components.permissions contains duplicate permission removals")
    return {"add": validated_additions, "remove": validated_removals}


def _reject_conflicting_permission_components(
    canonical_rules: Iterable[str],
    alias: dict[str, list[dict[str, Any]]],
    *,
    where: str,
) -> None:
    """Refuse a Claude rule declared by both ``permissions`` and ``claude_permissions``.

    Each rule has one owning declaration, so an add cannot be cancelled,
    duplicated, or re-scoped from the other component.
    """
    alias_rules = {item["rule"] for item in (*alias["add"], *alias["remove"])}
    conflicts = sorted(set(canonical_rules) & alias_rules)
    if conflicts:
        raise ClaudePermissionError(
            f"{where} components.permissions and components.claude_permissions both declare "
            f"{', '.join(map(repr, conflicts))}; declare each rule in exactly one component"
        )


def _effective_permission_overrides(
    loaded: LoadedPluginOverrideManifest,
    policy: SemanticPermissionPolicy,
    projected_rules: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Merge canonical ``components.permissions`` into the ``claude_permissions`` alias shape.

    Semantic additions lower to Claude rule dicts and ``id`` removals resolve
    against the loaded policy. Removing a rule that the loaded policy defines
    but this repository does not project (its MCP server is not registered)
    is inert. Alias entries keep their position ahead of canonical ones, so a
    consumer's existing alias render is unchanged by new canonical entries.
    """
    canonical = loaded.permissions
    alias = loaded.claude_permissions
    where = "overrides.yaml"
    additions = [
        _lower_permission_addition(item, context=f"{where} components.permissions.add[{index}]")
        for index, item in enumerate(canonical["add"])
    ]
    rules_by_id = policy.by_id()
    removals: list[dict[str, Any]] = []
    for index, request in enumerate(canonical["remove"]):
        if "id" in request:
            rule = rules_by_id.get(request["id"])
            if rule is None:
                raise ClaudePermissionError(
                    f"{where} components.permissions.remove[{index}] id {request['id']!r} is not a policy rule id"
                )
            name = compile_rule_to_claude(rule)
        else:
            name = request["rule"]
        removals.append({"rule": name, "why": request["why"]})
    removal_names = [item["rule"] for item in removals]
    if len(removal_names) != len(set(removal_names)):
        raise ClaudePermissionError(f"{where} components.permissions contains duplicate permission removals")
    _reject_conflicting_permission_components(
        (item["rule"] for item in (*additions, *removals)),
        alias,
        where=where,
    )
    loaded_names = {compile_rule_to_claude(rule) for rule in policy.rules}
    projected_names = {rule["rule"] for rule in projected_rules}
    effective_removals = [
        item
        for item in (*alias["remove"], *removals)
        if item["rule"] in projected_names or item["rule"] not in loaded_names
    ]
    return {"add": [*alias["add"], *additions], "remove": effective_removals}


def load_plugin_override_manifest(
    override_root: Path | None,
) -> LoadedPluginOverrideManifest:
    """Validate one plugin manifest and separate its Claude permission extension."""
    if override_root is None:
        return LoadedPluginOverrideManifest(None, {})
    manifest_path = override_root / PLUGIN_OVERRIDE_MANIFEST
    if not manifest_path.is_file():
        return LoadedPluginOverrideManifest(None, {})

    payload = yaml.safe_load(manifest_path.read_text()) or {}
    if not isinstance(payload, dict):
        raise ValueError(f"{manifest_path} must contain a YAML mapping")
    components = payload.get("components", {})
    if not isinstance(components, dict):
        raise ValueError(f"{manifest_path} components must be a mapping")
    separated_components: dict[str, Any] = {}
    if "permissions" in components:
        separated_components["permissions"] = _validate_permissions_component(
            components["permissions"], manifest_path=manifest_path
        )
    if "claude_permissions" in components:
        separated_components["claude_permissions"] = _validate_claude_permission_overrides(
            components["claude_permissions"], manifest_path=manifest_path
        )
    if "permissions" in separated_components and "claude_permissions" in separated_components:
        # Id removals resolve against the policy at render time; everything
        # else is comparable now, so a conflicting manifest fails on load.
        canonical = separated_components["permissions"]
        _reject_conflicting_permission_components(
            (
                *(
                    _lower_permission_addition(item, context=f"{manifest_path} components.permissions.add")["rule"]
                    for item in canonical["add"]
                ),
                *(item["rule"] for item in canonical["remove"] if "rule" in item),
            ),
            separated_components["claude_permissions"],
            where=str(manifest_path),
        )
    if "claude_settings_shared" in components:
        shared = components["claude_settings_shared"]
        context = f"{manifest_path} components.claude_settings_shared"
        if not isinstance(shared, dict):
            raise ClaudePermissionError(f"{context} must be an object")
        for key, value in shared.items():
            if key not in SHARED_CONSUMER_TOP_LEVEL_KEYS:
                raise ClaudePermissionError(f"{context} has unknown key {key!r}")
            validate, expected = _SHARED_CONSUMER_VALUE_VALIDATORS[key]
            if not validate(value):
                raise ClaudePermissionError(f"{context}.{key} must be {expected}")
            try:
                json.dumps(value, allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise ClaudePermissionError(f"{context}.{key} must be {expected}: {exc}") from exc
        separated_components["claude_settings_shared"] = deepcopy(shared)

    # The protocol model remains strict for every established component.
    from workbay_protocol.bootstrap import PluginOverrideManifest

    manifest_payload = deepcopy(payload)
    for component in BOOTSTRAP_SEPARATED_OVERRIDE_COMPONENTS:
        manifest_payload.get("components", {}).pop(component, None)
    manifest = PluginOverrideManifest.model_validate(manifest_payload)
    return LoadedPluginOverrideManifest(manifest, separated_components)


def _permission_pattern_shadows(allow_rule: str, restricted_rule: str) -> bool:
    # Either pattern may be broader. Discarding a partially shadowed grant is
    # conservative and avoids presenting a misleading allow to Claude Code.
    return fnmatch.fnmatchcase(allow_rule, restricted_rule) or fnmatch.fnmatchcase(restricted_rule, allow_rule)


def _validate_command_executing_allow_rules(allow_rules: list[str]) -> None:
    """Refuse any unsafe effective allow rule, whatever its source.

    Runs on the final allow list, so policy rules, override additions, and
    allows carried over from the tracked document are all held to the same
    bar. Check command wildcards against registered WorkBay queries and
    mediated-safe prefixes, refuse ``VAR=value`` overrides, then apply
    :func:`_effective_allow_problem` to every allow.
    """
    from workbay_bootstrap.permission_audit import is_allowed_workbay_wildcard_rule

    for name in allow_rules:
        if name.startswith("Bash(") and name.endswith(")"):
            command = name[len("Bash(") : -1]
            tokens = command.split()
            has_make_variable_override = any(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*=.*", token) for token in tokens)
            # fnmatch honours *, ?, and bracket classes even inside shell quotes
            # or after backslashes. Reject every class opener, including malformed
            # classes and literal bracket escapes, to keep exact grants fail-closed.
            if has_make_variable_override or (
                any(marker in command for marker in "*?[") and not is_allowed_workbay_wildcard_rule(name)
            ):
                raise ClaudePermissionError(
                    f"claude permission effective allow rule {name!r} admits a wildcard argument or command "
                    "variable override"
                )
        problem = _effective_allow_problem(name)
        if problem is not None:
            raise ClaudePermissionError(f"claude permission effective {problem}")


def _migrate_legacy_managed_allows(
    tracked_allows: list[str], policy_rules: list[dict[str, Any]]
) -> tuple[list[str], list[dict[str, Any]]]:
    exact_make_allows = [
        rule["rule"] for rule in policy_rules if rule["effect"] == "allow" and rule["rule"].startswith("Bash(make ")
    ]
    equivalents = {
        "Bash(make test-* *)": [rule for rule in exact_make_allows if rule.startswith("Bash(make test-")],
        "Bash(make check-* *)": [rule for rule in exact_make_allows if rule.startswith("Bash(make check-")],
        "Bash(make context *)": [rule for rule in exact_make_allows if rule == "Bash(make context)"],
    }
    retained: list[str] = []
    migrated: list[dict[str, Any]] = []
    for rule in tracked_allows:
        replacement = equivalents.get(rule)
        if replacement is None:
            retained.append(rule)
            continue
        migrated.append({"from": rule, "to": list(replacement)})
        retained.extend(replacement)
    return retained, migrated


def _render_claude_permissions(
    policy: dict[str, Any],
    existing_permissions: Any,
    overrides: dict[str, list[dict[str, Any]]],
    *,
    unprojected_rules: Collection[str] = frozenset(),
) -> tuple[dict[str, list[str]], dict[str, Any] | None]:
    """Render the managed ``permissions`` subtree and its audit block.

    ``policy`` is the projected Claude ``schema: 1`` payload. Allows carried
    over from ``existing_permissions`` (the tracked document) never resurrect
    a policy rule: an effectively removed rule and every rule named in
    ``unprojected_rules`` (rules the loaded policy defines for MCP servers
    this repository does not register) are dropped from the carry-forward,
    including rules a legacy ``make`` wildcard would migrate to.
    """
    policy_rules = policy["rules"]
    rules_by_name = {rule["rule"]: rule for rule in policy_rules}
    removed: list[dict[str, Any]] = []
    removal_names = {item["rule"] for item in overrides["remove"]}
    unknown_removals = removal_names - set(rules_by_name)
    if unknown_removals:
        raise ClaudePermissionError(
            "claude permission override can remove only policy rules; unknown: " + ", ".join(sorted(unknown_removals))
        )
    for request in overrides["remove"]:
        removed_rule = rules_by_name[request["rule"]]
        removed.append(
            {
                "rule": removed_rule["rule"],
                "effect": removed_rule["effect"],
                "why": request["why"],
            }
        )

    rules = [rule for rule in policy_rules if rule["rule"] not in removal_names]
    added: list[dict[str, Any]] = []
    for rule in overrides["add"]:
        same_name = [item for item in (*rules, *added) if item["rule"] == rule["rule"]]
        if same_name and any(item["effect"] != rule["effect"] for item in same_name):
            raise ClaudePermissionError(f"claude permission override conflicts with existing rule {rule['rule']!r}")
        if not same_name:
            added.append(rule)

    all_rules = [*rules, *added]
    deny = [rule["rule"] for rule in all_rules if rule["effect"] == "deny"]
    ask = [rule["rule"] for rule in all_rules if rule["effect"] == "ask"]
    allow_candidates = [rule["rule"] for rule in all_rules if rule["effect"] == "allow"]
    tracked_allow: list[str] = []
    if isinstance(existing_permissions, dict):
        tracked_allow = existing_permissions.get("allow", [])
        if tracked_allow is None:
            tracked_allow = []
        if not isinstance(tracked_allow, list) or any(
            not isinstance(rule, str) or not rule.strip() for rule in tracked_allow
        ):
            raise ValueError("tracked Claude permissions.allow must be a list of rules")
        tracked_allow, migrated = _migrate_legacy_managed_allows(tracked_allow, rules)
        retired = removal_names | set(unprojected_rules)
        tracked_allow = [rule for rule in tracked_allow if rule not in retired]
    else:
        migrated = []
    allow_candidates.extend(tracked_allow)
    unique_allows = list(dict.fromkeys(allow_candidates))
    restrictions = [*deny, *ask]
    shadowed = [
        rule
        for rule in unique_allows
        if any(_permission_pattern_shadows(rule, restricted) for restricted in restrictions)
    ]
    shadowed_set = set(shadowed)
    effective_allows = [rule for rule in unique_allows if rule not in shadowed_set]
    _validate_command_executing_allow_rules(effective_allows)
    permissions = {
        "deny": deny,
        "ask": ask,
        "allow": effective_allows,
    }
    audit: dict[str, Any] = {}
    if overrides["add"]:
        audit["added"] = [dict(rule) for rule in added]
    if removed:
        audit["removed"] = removed
    if migrated:
        audit["migrated_allows"] = migrated
    if shadowed:
        audit["shadowed_allow_count"] = len(shadowed)
        audit["shadowed_allows"] = shadowed
    return permissions, audit or None


def _load_override_manifest(override_root: Path | None):
    return load_plugin_override_manifest(override_root).manifest


def render_managed_hooks(
    clone: Path,
    *,
    override_root: Path | None = None,
) -> dict[str, list[dict[str, Any]]]:
    generator = _load_generator_module(clone)
    hooks_spec = _load_harness_hooks(clone)
    manifest = _load_override_manifest(override_root)
    if manifest is None:
        rendered = generator.render_claude_hooks_config(hooks_spec)
    else:
        rendered = generator.render_composed_claude_settings_hooks(
            hooks_spec,
            override_root=override_root,
            override_manifest=manifest,
        )
    hooks = rendered.get("hooks")
    if not isinstance(hooks, dict):
        raise ValueError("rendered Claude hooks payload is missing hooks")
    return hooks


def marketplace_block() -> dict[str, Any]:
    return {
        PLUGIN_MARKETPLACE_NAME: {
            "source": {
                "source": "directory",
                "path": ".",
            }
        }
    }


def build_managed_claude_settings(
    hooks: dict[str, list[dict[str, Any]]],
    *,
    preserve_enabled_plugins: dict[str, Any] | None = None,
    preserve_marketplaces: dict[str, Any] | None = None,
    preserve_shared_settings: dict[str, Any] | None = None,
    permissions: dict[str, list[str]] | None = None,
    permission_overrides: dict[str, Any] | None = None,
) -> dict[str, Any]:
    enabled = {PLUGIN_SELECTOR: True}
    if isinstance(preserve_enabled_plugins, dict):
        if PLUGIN_SELECTOR in preserve_enabled_plugins:
            enabled[PLUGIN_SELECTOR] = preserve_enabled_plugins[PLUGIN_SELECTOR]
        for key, value in preserve_enabled_plugins.items():
            if key != PLUGIN_SELECTOR:
                enabled[key] = value
    # The workbay marketplace entry is always (re)stamped from the canonical
    # block, but any user-declared marketplace is preserved so the wholesale
    # overwrite does not drop it — and so a preserved enabledPlugins selector
    # cannot end up referencing a marketplace that no longer exists (F-D3).
    marketplaces = dict(marketplace_block())
    if isinstance(preserve_marketplaces, dict):
        for key, value in preserve_marketplaces.items():
            if key != PLUGIN_MARKETPLACE_NAME:
                marketplaces[key] = deepcopy(value)
    settings = {
        "_managed_by": MANAGED_BY,
        "extraKnownMarketplaces": marketplaces,
        "enabledPlugins": enabled,
        "hooks": hooks,
    }
    if permissions is not None:
        settings["permissions"] = deepcopy(permissions)
    if permission_overrides is not None:
        settings["_permission_overrides"] = deepcopy(permission_overrides)
    if isinstance(preserve_shared_settings, dict):
        for key in sorted(SHARED_CONSUMER_TOP_LEVEL_KEYS):
            if key in preserve_shared_settings:
                settings[key] = deepcopy(preserve_shared_settings[key])
    return settings


def managed_claude_settings_document(
    clone: Path,
    existing: dict[str, Any] | None,
    *,
    override_root: Path | None = None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> dict[str, Any]:
    """Render the managed ``.claude/settings.json`` document.

    ``enabled_mcp_servers`` names the MCP servers registered for the target
    repository; ``None`` projects only the core servers (the legacy baseline).
    See :func:`_resolve_permission_policy`.
    """
    hooks = render_managed_hooks(clone, override_root=override_root)
    policy, enabled = _resolve_permission_policy(clone, enabled_mcp_servers)
    permission_policy = _compile_claude_permission_policy(policy, enabled)
    overrides = load_plugin_override_manifest(override_root)
    permission_overrides = _effective_permission_overrides(overrides, policy, permission_policy["rules"])
    existing_permissions = existing.get("permissions") if isinstance(existing, dict) else None
    # Shell and file rules always project, so these are exactly the MCP rules
    # of loaded-but-unregistered servers (such as an unregistered graph server).
    unprojected_rules = {compile_rule_to_claude(rule) for rule in policy.rules} - {
        rule["rule"] for rule in permission_policy["rules"]
    }
    permissions, permission_audit = _render_claude_permissions(
        permission_policy, existing_permissions, permission_overrides, unprojected_rules=unprojected_rules
    )
    preserve_enabled = None
    preserve_marketplaces = None
    shared_settings = {}
    if isinstance(existing, dict):
        shared_settings = {key: existing[key] for key in SHARED_CONSUMER_TOP_LEVEL_KEYS if key in existing}
        enabled = existing.get("enabledPlugins")
        if isinstance(enabled, dict):
            preserve_enabled = dict(enabled)
        marketplaces = existing.get("extraKnownMarketplaces")
        if isinstance(marketplaces, dict):
            preserve_marketplaces = dict(marketplaces)
    # An explicit tracked declaration restores policy and wins over carry-through.
    shared_settings.update(overrides.separated_components.get("claude_settings_shared", {}))
    return build_managed_claude_settings(
        hooks,
        preserve_enabled_plugins=preserve_enabled,
        preserve_marketplaces=preserve_marketplaces,
        preserve_shared_settings=shared_settings,
        permissions=permissions,
        permission_overrides=permission_audit,
    )


def _extract_non_managed_top_level(
    existing: dict[str, Any], *, managed_keys: frozenset[str] = MANAGED_TOP_LEVEL_KEYS | SHARED_CONSUMER_TOP_LEVEL_KEYS
) -> dict[str, Any]:
    residual: dict[str, Any] = {}
    for key, value in existing.items():
        if key not in managed_keys:
            residual[key] = deepcopy(value)
    return residual


# Matches a ``$CLAUDE_PROJECT_DIR/<path>`` token (with optional surrounding
# quotes) anywhere in a hook command string, capturing the repo-relative path.
_PROJECT_DIR_TOKEN_RE = re.compile(r"""["']?\$CLAUDE_PROJECT_DIR/([^"'\s]*)["']?""")

# Known managed-hook path renames (repo-relative, after project-dir strip).
# implementation note Defect 2 / BR-0106-S3-01: re-pointing SessionStart from
# ``.claude/hooks/ensure-agent-surfaces.sh`` to ``scripts/hooks/...`` makes
# raw command strings unequal, so residual migration would park the pre-
# rename Project registration into settings.local while managed settings
# keep the new path (dual SessionStart). Alias old → new so the canonical
# key absorbs the rename.
_HOOK_COMMAND_PATH_ALIASES: tuple[tuple[str, str], ...] = (
    (
        ".claude/hooks/ensure-agent-surfaces.sh",
        "scripts/hooks/ensure-agent-surfaces.sh",
    ),
)


def _normalize_hook_command(command: str) -> str:
    """Collapse ``$CLAUDE_PROJECT_DIR/<path>`` to the bare repo-relative ``<path>``.

    A hook command that was migrated from a repo-relative form
    (``bash .claude/hooks/x.sh``) to the absolute ``$CLAUDE_PROJECT_DIR`` form
    (``bash "$CLAUDE_PROJECT_DIR/.claude/hooks/x.sh"``) — or vice versa — refers
    to the *same* hook. Normalizing both to the bare path makes the dedup key
    recognize them as one entry, so a managed-side rename does not orphan a
    stale copy in ``settings.local.json``. The rewrite is targeted to the
    ``$CLAUDE_PROJECT_DIR/`` token (and the quotes hugging that one path), so
    unrelated quoting elsewhere in the command is left intact.

    After the project-dir strip, known managed path renames are rewritten to
    their current location so residual migration absorbs pre-rename Project
    registrations instead of dual-registering (BR-0106-S3-01).
    """
    command = _PROJECT_DIR_TOKEN_RE.sub(r"\1", command)
    for old, new in _HOOK_COMMAND_PATH_ALIASES:
        if old in command:
            command = command.replace(old, new)
    return command


_CONSUMER_ROOT_TOKEN_RE = re.compile(r"\{\{consumer_root\}\}/?")


def normalize_hook_command_for_compare(command: str, *, target: Path) -> str:
    """Normalize hook command strings for drift comparison across portable forms."""
    import os

    command = _CONSUMER_ROOT_TOKEN_RE.sub("", command)
    command = _normalize_hook_command(command)
    root = str(target.resolve())
    prefix = root + os.sep
    if command.startswith(prefix):
        command = command[len(prefix) :]
    elif command == root:
        command = ""
    return command


# One hook item's dedup identity: ``("command", normalized command)`` for a
# command hook, ``("payload", canonical JSON)`` for anything else.
_HookItemKey = tuple[str, str]
_HookEntryKey = tuple[str, tuple[_HookItemKey, ...]]


def _hook_command_text(hook: object) -> str | None:
    """The command string of a ``command`` hook item (``type`` omitted or ``"command"``), else ``None``."""
    if not isinstance(hook, dict) or hook.get("type", "command") != "command":
        return None
    command = hook.get("command")
    return command if isinstance(command, str) else None


def _hook_item_canonical_key(hook: object) -> _HookItemKey:
    """Stable dedup identity of one hook item.

    A ``command`` hook is keyed by its normalized command (``timeout``,
    ``_managed_by`` … are ignored, as before). Every other item — ``prompt`` /
    ``agent`` hooks, a command hook without a string command, non-dict junk —
    is keyed by its full canonical JSON payload, so two distinct non-command
    hooks never collapse into one key and silently drop a user hook (Astra
    A3), while byte-identical ones still deduplicate.
    """
    command = _hook_command_text(hook)
    if command is not None:
        # An interpreter word carrying the project-root prefix is the consumer's
        # own executable; keep the prefix so it never keys equal to a released
        # bare ``python3`` / ``bash`` spelling (SECD-05).
        head = _PROJECT_DIR_TOKEN_RE.match(command, len(command) - len(command.lstrip()))
        if head is not None and _GUARD_INTERPRETER_RE.fullmatch(head.group(1)):
            return ("command", command[: head.end()] + _normalize_hook_command(command[head.end() :]))
        return ("command", _normalize_hook_command(command))
    return ("payload", json.dumps(hook, sort_keys=True, separators=(",", ":"), default=repr))


def _hook_entry_canonical_key(entry: dict[str, Any]) -> _HookEntryKey:
    """Stable dedup key: (matcher, per-item hook identities). Ignores entry metadata."""
    # ``or ""`` collapses None / missing / "" to one matcher so an explicit
    # ``matcher: null`` canonicalizes identically to an omitted/empty matcher.
    matcher = str(entry.get("matcher") or "")
    hooks = entry.get("hooks")
    if not isinstance(hooks, list):
        return (matcher, ())
    return (matcher, tuple(_hook_item_canonical_key(hook) for hook in hooks))


# --- managed guard identity (GH #73) ----------------------------------------
#
# ``_hook_entry_canonical_key`` compares full normalized command strings, so a
# managed guard whose *launcher* changed between releases (``python3 x.py`` →
# ``_launch_python.sh _run_guard.py --fail-mode=closed x.py || exit 2``) keys
# differently from its predecessor. Residual migration then parked every
# superseded managed copy in ``settings.local.json`` as a "user hook", running
# each guard twice per tool call. The guard identity below strips only the
# known launcher/wrapper grammar and is consulted ONLY to recognize whether a
# residual/local entry re-registers a guard the managed render already owns.
# Drift comparison (``normalize_hook_command_for_compare``) is unaffected.

# Interpreters accepted as a launcher word. The interpreter never decides
# identity; the managed paths below do. Only the bare word is accepted: every
# release-emitted spelling (harness contract ``*_command`` fields, payload
# ``settings.hooks.json``, ``configured_hooks._COMMAND``) uses bare
# ``python3`` / ``bash``. A path-qualified executable (``tools/audit/bin/python3``,
# ``/usr/bin/python3.12``, ``.venv/bin/python``) was written by the consumer and
# may run something else entirely, so it is never collapsed (SECD-05: a kept
# duplicate runs a guard twice; a wrong prune deletes a consumer hook).
_GUARD_INTERPRETER_RE = re.compile(r"(?:python(?:3(?:\.[0-9]+)?)?|bash|sh)")
# Characters that make a token shell syntax rather than a plain word: control
# operators / redirections (``shlex`` punctuation), command substitution,
# and any whitespace or control character surviving inside a quoted token.
_GUARD_SHELL_META_CHARS = frozenset("();<>|&`")
# The single supported trailing suffix, ``|| exit <digits>``, matched on the raw
# command text so a quoted or escaped ``'||'`` argument never counts as it; the
# text before it must still tokenize on its own (balanced quotes, no dangling
# backslash), which proves the ``||`` sits outside any quoting.
_GUARD_EXIT_SUFFIX_RE = re.compile(r"\|\|[ \t]*exit[ \t]+[0-9]+[ \t]*\Z")
# Repo-relative directories that hold workbay-managed hook scripts. Only a
# script directly inside one of these is a managed guard candidate; consumer
# scripts elsewhere (``tools/``, ``bin/`` …) are never collapsed (Astra A1).
_MANAGED_HOOK_DIRS: tuple[str, ...] = ("scripts/hooks", ".github/hooks")
_GUARD_LAUNCHER_NAME = "_launch_python.sh"
_GUARD_RUNNER_NAME = "_run_guard.py"
# Exact managed wrapper paths (after project-dir / consumer-root stripping and
# ``normpath``). A same-named wrapper at any other path is a consumer script.
_MANAGED_GUARD_LAUNCHERS = frozenset(f"{d}/{_GUARD_LAUNCHER_NAME}" for d in _MANAGED_HOOK_DIRS)
_MANAGED_GUARD_RUNNERS = frozenset(f"{d}/{_GUARD_RUNNER_NAME}" for d in _MANAGED_HOOK_DIRS)
_GUARD_WRAPPER_SCRIPT_NAMES = frozenset({_GUARD_LAUNCHER_NAME, _GUARD_RUNNER_NAME})
# The exact options ``scripts/hooks/_run_guard.py:main`` accepts. Any other
# ``--flag`` (e.g. a consumer ``--audit``) makes the command unrecognized.
# The two-token ``--fail-mode closed`` spelling is deliberately absent: the
# runner parses ``--fail-mode`` by ``partition("=")`` and rejects it.
_GUARD_RUNNER_FLAGS = frozenset({"--fail-mode=closed", "--fail-mode=open", "--policy-aware"})
_GUARD_SCRIPT_SUFFIXES = (".py", ".sh")
# Positional args after the guard script that do not change its identity:
# none, or the legacy ``1`` marker carried by the shell guards.
_GUARD_IGNORABLE_TRAILING_ARGS: frozenset[tuple[str, ...]] = frozenset({(), ("1",)})
# Per-script extra trailing argument tuples emitted by a WorkBay release.
# Keep this an exact table of released values rather than parsing numbers or
# adding a general argument rule (AGT-10): a consumer's own argument (such as
# ``60``) must stay unrecognized so upgrades preserve it.
# - ``scripts/hooks/guard-worktree-drift.sh``: v0.2.11 raised the task-probe
#   deadline from ``1`` to ``15`` seconds; recognizing ``15`` lets upgrades
#   absorb the previous release's ``1`` registration and lets coherence flag an
#   already-parked copy as ``duplicate_hook_guard``.
_GUARD_RELEASED_TRAILING_ARGS: dict[str, frozenset[tuple[str, ...]]] = {
    "scripts/hooks/guard-worktree-drift.sh": frozenset({("15",)}),
}


# Project-dir prefixes left on a shlex token when the variable alone was quoted
# (``"$CLAUDE_PROJECT_DIR"/scripts/hooks/x.py``), which the string-level
# ``_PROJECT_DIR_TOKEN_RE`` rewrite does not cover.
_PROJECT_DIR_TOKEN_PREFIXES = ("$CLAUDE_PROJECT_DIR/", "${CLAUDE_PROJECT_DIR}/")


def _managed_hook_path(token: str) -> str | None:
    """``normpath(token)`` when it names a file directly inside a managed hook dir."""
    for prefix in _PROJECT_DIR_TOKEN_PREFIXES:
        if token.startswith(prefix):
            token = token[len(prefix) :]
            break
    if not token or token.startswith("-"):
        return None
    path = posixpath.normpath(token)
    if posixpath.dirname(path) not in _MANAGED_HOOK_DIRS:
        return None
    return path


def _shell_words(text: str) -> list[str] | None:
    """``shlex`` words of ``text`` with operators split out, or ``None`` if unparsable."""
    lexer = shlex.shlex(text, posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    try:
        return list(lexer)
    except ValueError:
        return None


def _guard_command_tokens(command: str) -> list[str] | None:
    """Shell-aware tokens of a guard command, or ``None`` if it is not one simple command.

    ``shlex`` with ``punctuation_chars`` splits shell control operators into
    their own tokens even when glued to a word (``a.sh&&python3`` →
    ``a.sh``, ``&&``, ``python3``); comments are not stripped. The one
    supported ``|| exit <digits>`` suffix is removed from the raw ``command``
    text, before ``_normalize_hook_command`` drops any quotes, and only when
    the text before it parses on its own, so a quoted or escaped ``'||'`` is
    never mistaken for it. Any remaining operator, redirection, command
    substitution, newline or control character makes the command
    compound/unrecognized (Astra A4).
    """
    if any(ch in command for ch in "\n\r\x00"):
        return None
    suffix = _GUARD_EXIT_SUFFIX_RE.search(command)
    if suffix is not None:
        command = command[: suffix.start()]
        if _shell_words(command) is None:
            return None
    tokens = _shell_words(_normalize_hook_command(command))
    if tokens is None:
        return None
    for token in tokens:
        if (
            not token
            or "$(" in token
            or any(ch in _GUARD_SHELL_META_CHARS or ch.isspace() or not ch.isprintable() for ch in token)
        ):
            return None
    return tokens


def hook_guard_script_identity(command: str) -> str | None:
    """Return the repo-relative managed guard script a hook command runs, or ``None``.

    Single canonical guard-recognition helper (shared with
    ``coherence._duplicate_hook_guard_gate`` via
    :func:`iter_hook_guard_registrations`). Recognizes exactly the managed
    launcher grammar::

        [interpreter] [LAUNCHER] [RUNNER [RUNNER_FLAG ...]] <GUARD> ["1" | RELEASED_ARG] [|| exit N]

    after stripping ``$CLAUDE_PROJECT_DIR`` / ``{{consumer_root}}`` and applying
    ``_HOOK_COMMAND_PATH_ALIASES``, where ``LAUNCHER`` / ``RUNNER`` are the
    exact managed ``_launch_python.sh`` / ``_run_guard.py`` paths (a launcher
    must be followed by the runner), ``RUNNER_FLAG`` is one of the options
    ``_run_guard.py`` supports, ``GUARD`` is a ``.py``/``.sh`` file directly
    inside a managed hook directory, and ``RELEASED_ARG`` is an exact trailing
    argument tuple listed for that script in ``_GUARD_RELEASED_TRAILING_ARGS``.
    Anything else — a same-named wrapper at a consumer path, an unsupported
    ``--flag``, extra arguments, shell chaining, redirections, ``-c`` inline
    code, unparsable quoting, a path-qualified interpreter, a quoted/escaped
    ``'||'`` — returns ``None`` so the caller falls back to exact-command
    comparison and a user-authored hook is never collapsed into a managed one by
    accident. Shell control operators are rejected even when glued to adjacent
    words (``a.sh&&python3 …``, ``a;python3 …``), and the interpreter must be a
    bare name.
    """
    tokens = _guard_command_tokens(_CONSUMER_ROOT_TOKEN_RE.sub("", command))
    if tokens is None:
        return None
    index = 0
    if index < len(tokens) and _GUARD_INTERPRETER_RE.fullmatch(tokens[index]):
        # Ownership is decided from the word as written, before any project-root
        # prefix is stripped: ``"$CLAUDE_PROJECT_DIR/python3"`` or
        # ``{{consumer_root}}/bash`` is a consumer executable, not a released one.
        raw_words = _shell_words(command)
        if not raw_words or raw_words[0] != tokens[index]:
            return None
        index += 1
    if index < len(tokens) and _managed_hook_path(tokens[index]) in _MANAGED_GUARD_LAUNCHERS:
        index += 1
        if index >= len(tokens) or _managed_hook_path(tokens[index]) not in _MANAGED_GUARD_RUNNERS:
            return None
    if index < len(tokens) and _managed_hook_path(tokens[index]) in _MANAGED_GUARD_RUNNERS:
        index += 1
        while index < len(tokens) and tokens[index] in _GUARD_RUNNER_FLAGS:
            index += 1
    if index >= len(tokens):
        return None
    script = _managed_hook_path(tokens[index])
    if (
        script is None
        or not script.endswith(_GUARD_SCRIPT_SUFFIXES)
        or posixpath.basename(script) in _GUARD_WRAPPER_SCRIPT_NAMES
    ):
        return None
    trailing = tuple(tokens[index + 1 :])
    if trailing not in _GUARD_IGNORABLE_TRAILING_ARGS and trailing not in _GUARD_RELEASED_TRAILING_ARGS.get(
        script, frozenset()
    ):
        return None
    return script


# Per-stage index of what the managed render registers, one row per hook item:
# exact ``(matcher, item key)`` identities (see ``_hook_item_canonical_key``)
# and recognized ``(matcher, guard_script)`` registrations.
_ManagedHookIndex = tuple[set[tuple[str, _HookItemKey]], set[tuple[str, str]]]


def _managed_hook_index_by_stage(document: dict[str, Any] | None) -> dict[str, _ManagedHookIndex]:
    index: dict[str, _ManagedHookIndex] = {}
    hooks = document.get("hooks") if isinstance(document, dict) else None
    if not isinstance(hooks, dict):
        return index
    for stage, entries in hooks.items():
        if not isinstance(entries, list):
            continue
        exact, guards = index.setdefault(stage, (set(), set()))
        for entry in entries:
            if not isinstance(entry, dict) or not isinstance(entry.get("hooks"), list):
                continue
            matcher = str(entry.get("matcher") or "")
            for hook in entry["hooks"]:
                if not isinstance(hook, dict):
                    continue
                exact.add((matcher, _hook_item_canonical_key(hook)))
                command = _hook_command_text(hook)
                script = hook_guard_script_identity(command) if command is not None else None
                if script is not None:
                    guards.add((matcher, script))
    return index


def _hook_item_is_managed(matcher: str, hook: object, stage_index: _ManagedHookIndex) -> bool:
    """True when the managed render registers this one hook item (exact or same guard)."""
    if not isinstance(hook, dict):
        return False
    exact, guards = stage_index
    if (matcher, _hook_item_canonical_key(hook)) in exact:
        return True
    command = _hook_command_text(hook)
    if command is None:
        return False
    script = hook_guard_script_identity(command)
    return script is not None and (matcher, script) in guards


def _strip_managed_hooks(
    entry: dict[str, Any],
    stage_managed_keys: set[_HookEntryKey],
    stage_index: _ManagedHookIndex,
) -> dict[str, Any] | None:
    """``entry`` minus the hook items the managed render already registers.

    Each item in ``entry["hooks"]`` is judged individually (Astra A2): grouped
    legacy guards are pruned even when the render registers them in separate
    entries, and a mixed entry keeps its metadata (``matcher``, ``timeout`` …)
    with only its non-managed items, in order. Returns ``None`` when nothing
    user-authored remains, and ``entry`` itself when nothing was stripped.
    """
    if _hook_entry_canonical_key(entry) in stage_managed_keys:
        return None
    hooks = entry.get("hooks")
    if not isinstance(hooks, list) or not hooks:
        return entry
    matcher = str(entry.get("matcher") or "")
    remaining = [hook for hook in hooks if not _hook_item_is_managed(matcher, hook, stage_index)]
    if len(remaining) == len(hooks):
        return entry
    if not remaining:
        return None
    stripped = dict(entry)
    stripped["hooks"] = remaining
    return stripped


def iter_hook_guard_registrations(document: object) -> list[tuple[str, str, str]]:
    """Every ``(stage, matcher, guard_script)`` a Claude settings document registers.

    One row per ``command`` hook item recognized by
    :func:`hook_guard_script_identity` (duplicates preserved, so callers can
    count them). Unrecognized commands and non-command hooks (``prompt`` …)
    are skipped — they are not comparable guard registrations.
    """
    rows: list[tuple[str, str, str]] = []
    hooks = document.get("hooks") if isinstance(document, dict) else None
    if not isinstance(hooks, dict):
        return rows
    for stage, entries in hooks.items():
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if not isinstance(entry, dict) or not isinstance(entry.get("hooks"), list):
                continue
            matcher = str(entry.get("matcher") or "")
            for hook in entry["hooks"]:
                command = _hook_command_text(hook)
                script = hook_guard_script_identity(command) if command is not None else None
                if script is not None:
                    rows.append((str(stage), matcher, script))
    return rows


def _canonical_keys_by_stage(
    document: dict[str, Any] | None,
) -> dict[str, set[_HookEntryKey]]:
    keys_by_stage: dict[str, set[_HookEntryKey]] = {}
    if not isinstance(document, dict):
        return keys_by_stage
    hooks = document.get("hooks")
    if not isinstance(hooks, dict):
        return keys_by_stage
    for stage, entries in hooks.items():
        if not isinstance(entries, list):
            continue
        stage_keys = keys_by_stage.setdefault(stage, set())
        for entry in entries:
            if isinstance(entry, dict):
                stage_keys.add(_hook_entry_canonical_key(entry))
    return keys_by_stage


def _migrate_residual_hooks(
    existing: dict[str, Any],
    managed: dict[str, Any],
    *,
    existing_local: dict[str, Any] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Migrate every user hook entry NOT already present in the managed render
    to ``.local.json`` (internal: relocate residual hooks rather than dropping
    them under wholesale ownership).

    A wholesale overwrite of the Project file would otherwise silently drop any
    user hook whose matcher does not collide with a managed matcher (e.g. a
    ``PreToolUse:Read`` hook, or a whole stage the generator never emits such
    as ``Stop``). The managed subtree is the set-difference anchor: an entry
    whose canonical key ``(matcher, per-item hook identities)`` matches a managed
    render entry is already present in the rewritten Project file and is
    dropped (not relocated), which also makes
    re-running ``pin_surfaces`` idempotent (a second pass reads back the
    managed-only document and migrates nothing — managed PostToolUse hooks are
    never relocated to local, satisfying grok guardrail internalb).
    """
    managed_keys = _canonical_keys_by_stage(managed)
    managed_index = _managed_hook_index_by_stage(managed)
    local_keys = _canonical_keys_by_stage(existing_local)
    migrated: dict[str, list[dict[str, Any]]] = {}
    hooks = existing.get("hooks")
    if not isinstance(hooks, dict):
        return migrated
    for stage, entries in hooks.items():
        if not isinstance(entries, list):
            continue
        stage_managed_keys = managed_keys.get(stage, set())
        stage_index = managed_index.get(stage, (set(), set()))
        stage_local_keys = local_keys.get(stage, set())
        seen_in_stage: set[_HookEntryKey] = set()
        for raw_entry in entries:
            if not isinstance(raw_entry, dict):
                continue
            # Superseded managed registrations (older launcher for a guard the
            # managed render still owns) are dropped item by item, not
            # relocated; user items in the same entry are kept (GH #73).
            entry = _strip_managed_hooks(raw_entry, stage_managed_keys, stage_index)
            if entry is None:
                continue
            key = _hook_entry_canonical_key(entry)
            if key in stage_local_keys or key in seen_in_stage:
                continue
            seen_in_stage.add(key)
            migrated.setdefault(stage, []).append(deepcopy(entry))
    return migrated


def merge_local_claude_settings(
    existing_local: dict[str, Any] | None,
    *,
    residual_top_level: dict[str, Any],
    migrated_hooks: dict[str, list[dict[str, Any]]],
) -> dict[str, Any]:
    local = deepcopy(existing_local) if isinstance(existing_local, dict) else {}
    for key, value in residual_top_level.items():
        local[key] = deepcopy(value)
    if not migrated_hooks:
        return local
    hooks = local.setdefault("hooks", {})
    if not isinstance(hooks, dict):
        hooks = {}
        local["hooks"] = hooks
    for stage, entries in migrated_hooks.items():
        stage_entries = hooks.setdefault(stage, [])
        if not isinstance(stage_entries, list):
            stage_entries = []
            hooks[stage] = stage_entries
        stage_entries.extend(deepcopy(entries))
    return local


def _prune_local_hooks_against_managed(
    existing_local: dict[str, Any] | None,
    managed: dict[str, Any],
) -> dict[str, Any] | None:
    """Drop local hook entries already owned by the managed render (self-heal).

    The managed Project file is the single source for managed hooks; a copy of
    the same hook lingering in ``.local.json`` is redundant. Before this pass a
    ``$CLAUDE_PROJECT_DIR``-vs-relative rename left the stale local copy
    un-dedupable (its raw command string no longer matched managed), so it
    orphaned permanently. With normalized keys, a local entry whose canonical
    key matches a managed entry — or an exact within-stage duplicate — is pruned
    here, so the next ``pin_surfaces`` pass cleans the orphan instead of
    accreting it. A local entry running the same guard script under the same
    ``(stage, matcher)`` through an older launcher (plain ``python3``, a prior
    wrapper, a trailing legacy ``1``) is superseded by the managed copy and
    pruned too (GH #73). Pruning is per hook item: a mixed entry loses only its
    managed items and keeps its metadata and user items. Non-managed residual
    hooks (custom scripts, consumer wrappers, other matchers/stages,
    unrecognized command shapes) are preserved.
    """
    if not isinstance(existing_local, dict):
        return existing_local
    managed_keys = _canonical_keys_by_stage(managed)
    managed_index = _managed_hook_index_by_stage(managed)
    pruned = deepcopy(existing_local)
    hooks = pruned.get("hooks")
    if not isinstance(hooks, dict):
        return pruned
    for stage, entries in list(hooks.items()):
        if not isinstance(entries, list):
            continue
        stage_managed = managed_keys.get(stage, set())
        stage_index = managed_index.get(stage, (set(), set()))
        seen_in_stage: set[_HookEntryKey] = set()
        kept: list[Any] = []
        for raw_entry in entries:
            if not isinstance(raw_entry, dict):
                kept.append(raw_entry)
                continue
            entry = _strip_managed_hooks(raw_entry, stage_managed, stage_index)
            if entry is None:
                continue
            key = _hook_entry_canonical_key(entry)
            if key in seen_in_stage:
                continue
            seen_in_stage.add(key)
            kept.append(entry)
        if kept:
            hooks[stage] = kept
        else:
            del hooks[stage]
    if not hooks:
        del pruned["hooks"]
    return pruned


def migrate_residual_claude_settings(
    existing_project: dict[str, Any] | None,
    managed: dict[str, Any],
    existing_local: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if not isinstance(existing_project, dict):
        return None
    pruned_local = _prune_local_hooks_against_managed(existing_local, managed)
    managed_keys = MANAGED_TOP_LEVEL_KEYS | SHARED_CONSUMER_TOP_LEVEL_KEYS
    if "permissions" not in managed:
        # The lower-level builder remains usable by older callers that only
        # manage hooks/plugin pins; they do not own the permissions subtree.
        managed_keys = frozenset(key for key in managed_keys if key not in {"permissions", "_permission_overrides"})
    residual_top = _extract_non_managed_top_level(existing_project, managed_keys=managed_keys)
    migrated_hooks = _migrate_residual_hooks(existing_project, managed, existing_local=pruned_local)
    if not residual_top and not migrated_hooks and existing_local is None:
        return None
    return merge_local_claude_settings(
        pruned_local,
        residual_top_level=residual_top,
        migrated_hooks=migrated_hooks,
    )


def ensure_claude_settings_local_gitignore(target: Path) -> dict[str, str]:
    gitignore = target / ".gitignore"
    entry = ".claude/settings.local.json"
    if gitignore.is_file():
        # Normalize existing patterns so an equivalent git-anchored form
        # ("/.claude/settings.local.json") or a parent-directory ignore
        # (".claude/") counts as already-covering; otherwise the append emits a
        # redundant duplicate line (observed: this repo already ignored the
        # anchored form and a bare second line was appended).
        existing = {
            line.strip().lstrip("/")
            for line in gitignore.read_text().splitlines()
            if line.strip() and not line.lstrip().startswith("#")
        }
        if entry in existing or ".claude/" in existing:
            return {"path": ".gitignore", "action": "already_present"}
        gitignore.write_text(gitignore.read_text().rstrip() + f"\n{entry}\n")
        return {"path": ".gitignore", "action": "appended"}
    gitignore.write_text(f"{entry}\n")
    return {"path": ".gitignore", "action": "created"}


class SidecarSymlinkRefusalError(ValueError):
    """The hook sidecar destination is a symlink and cannot be adopted."""


def adopt_payload_settings_hooks(
    target: Path,
    clone: Path,
    *,
    write_json: Any,
) -> list[dict[str, str]]:
    """Adopt the payload copy of ``.claude/settings.hooks.json`` on install.

    Upstream REQUEST 2026-08-23: the payload has always shipped a correct copy
    of the sidecar while the installer declined to write it, so a stale on-disk
    copy became an ``orphan_hook_config`` the coherence gate then fail-closed
    on with no in-band repair. Materializing the payload copy through the same
    wholesale-write path as the other payload-managed Claude surfaces — and
    returning a config row so the install receipt records the file — makes the
    gate self-healing: the refusal condition is now one install itself repairs.

    Payloads that predate the sidecar (no copy in the clone/package) degrade to
    a noop rather than raising.

    Local precedence (review r1 W3, mirroring the residual-content migration in
    ``migrate_residual_claude_settings``): when an on-disk copy exists, diverges
    from the payload, and the install receipt records no previous adoption of
    it, the divergence may be user edits -- adoption is skipped and the file is
    left untouched. The coherence orphan downgrade keeps the gate a warning
    with an adopt/delete remedy, so nothing fail-closes. A receipt-known copy
    (a previous adoption wrote it) is refreshed as before.
    """
    dest = target / CLAUDE_SETTINGS_HOOKS_PATH
    if dest.is_symlink():
        raise SidecarSymlinkRefusalError(f"Refusing hook sidecar symlink: {dest}")
    try:
        source = _resolve_existing_in_clone(clone, CLAUDE_SETTINGS_HOOKS_PATH.as_posix())
    except FileNotFoundError:
        return []
    payload = json.loads(source.read_text())
    if not isinstance(payload, dict):
        raise ValueError(f"{source} must contain a JSON object")
    # The callback remains part of the calling seam, but sidecar IO must stay
    # descriptor-relative throughout; a path-based writer cannot provide this.
    return _adopt_sidecar_nofollow(target, payload)


@contextmanager
def _claude_directory(target: Path, parents: tuple[str, ...] = (), names: tuple[str, ...] = ()):
    """Pin every destination component before any Claude settings write."""
    with _settings_directory(
        target,
        (".claude", *parents),
        names or ("settings.json", "settings.local.json", "settings.hooks.json"),
    ) as directory:
        yield directory


@contextmanager
def _settings_directory(target: Path, parents: tuple[str, ...], names: tuple[str, ...]):
    """Share descriptor-relative, no-follow mediation for adapter destinations."""
    # Keep the lexical components so the no-follow walk can refuse symlinks.
    target = target.absolute()
    root = Path(target.anchor)
    target_components = target.parts[1:]
    components = (*target_components, *parents)
    # Only the final directory needs a descriptor that supports fsync.
    search = getattr(os, "O_SEARCH", getattr(os, "O_PATH", os.O_RDONLY))
    directory_flags = os.O_DIRECTORY | os.O_NOFOLLOW
    fds = []
    try:
        fds.append(os.open(root, directory_flags | (search if components else os.O_RDONLY)))
        component_path = root
        for index, component in enumerate(components):
            component_path /= component
            try:
                if index >= len(target_components):
                    try:
                        os.mkdir(component, dir_fd=fds[-1])
                    except FileExistsError:
                        pass
                access = os.O_RDONLY if index == len(components) - 1 else search
                fds.append(os.open(component, directory_flags | access, dir_fd=fds[-1]))
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    raise SidecarSymlinkRefusalError(f"Refusing Claude settings parent: {component_path}") from exc
                raise OSError(exc.errno, exc.strerror, str(component_path)) from exc

        def validate():
            component_path = root
            for index, component in enumerate(components):
                component_path /= component
                try:
                    current = os.stat(component, dir_fd=fds[index], follow_symlinks=False)
                    opened = os.fstat(fds[index + 1])
                except FileNotFoundError as exc:
                    raise SidecarSymlinkRefusalError(
                        f"Refusing changed Claude settings parent: {component_path}"
                    ) from exc
                except OSError as exc:
                    raise OSError(exc.errno, exc.strerror, str(component_path)) from exc
                if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
                    raise SidecarSymlinkRefusalError(f"Refusing swapped Claude settings parent: {component_path}")
            for name in names:
                try:
                    info = os.stat(name, dir_fd=fds[-1], follow_symlinks=False)
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(info.st_mode):
                    raise SidecarSymlinkRefusalError(
                        f"Refusing settings destination: {target.joinpath(*parents, name)}"
                    )

        validate()
        yield fds[-1], validate
    finally:
        for fd in reversed(fds):
            os.close(fd)


def _read_claude_file(parent_fd: int, name: str):
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
    except FileNotFoundError:
        return None
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise SidecarSymlinkRefusalError(f"Refusing Claude settings destination: {name}") from exc
        raise
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise SidecarSymlinkRefusalError(f"Refusing Claude settings destination: {name}")
    with os.fdopen(fd, errors="surrogateescape") as stream:
        return stream.read()


def _write_claude_file(directory, name: str, payload: dict[str, Any]):
    parent_fd, validate = directory
    validate()
    previous = _read_claude_file(parent_fd, name)
    content = json.dumps(payload, indent=2) + "\n"
    action = "created" if previous is None else "unchanged" if previous == content else "updated"
    if action != "unchanged":
        temp_name = f".{name}.{uuid.uuid4().hex}.tmp"
        try:
            fd = os.open(temp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=parent_fd)
            with os.fdopen(fd, "w") as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            validate()
            os.replace(temp_name, name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            os.fsync(parent_fd)
        finally:
            try:
                os.unlink(temp_name, dir_fd=parent_fd)
            except FileNotFoundError:
                pass
    return {"path": f".claude/{name}", "action": action}


def merge_claude_document(target: Path, relative: Path, merge: Any) -> dict[str, str]:
    """Read, merge in memory, and persist through the sole no-follow writer.

    The callback returns whether a managed entry already existed, retaining
    the adapter receipt's historical created/noop/merged actions.
    """
    if relative.is_absolute() or ".." in relative.parts or len(relative.parts) < 2 or relative.parts[0] != ".claude":
        raise ValueError(f"refusing Claude adapter target: {relative}")
    with _claude_directory(target, relative.parts[1:-1], (relative.name,)) as directory:
        previous = _read_claude_file(directory[0], relative.name)
        doc = json.loads(previous) if previous is not None else {}
        matched = merge(doc)
        _write_claude_file(directory, relative.name, doc)
    action = "created" if previous is None else "noop" if matched else "merged"
    return {"path": relative.as_posix(), "action": action}


def merge_adapter_document(target: Path, relative: Path, merge: Any) -> dict[str, str]:
    """Merge a non-Claude manifest destination using the shared no-follow writer."""
    if (
        relative.is_absolute()
        or ".." in relative.parts
        or not relative.parts
        or any(part.casefold() == ".claude" for part in relative.parts)
    ):
        raise SidecarSymlinkRefusalError(f"refusing adapter target: {relative}")
    with _settings_directory(target, relative.parts[:-1], (relative.name,)) as directory:
        previous = _read_claude_file(directory[0], relative.name)
        doc = json.loads(previous) if previous is not None else {}
        matched = merge(doc)
        _write_claude_file(directory, relative.name, doc)
    action = "created" if previous is None else "noop" if matched else "merged"
    return {"path": relative.as_posix(), "action": action}


def _adopt_sidecar_in_directory(target, payload, directory):
    previous = _read_claude_file(directory[0], CLAUDE_SETTINGS_HOOKS_PATH.name)
    if previous is not None:
        try:
            matches = json.loads(previous) == payload
        except ValueError:
            matches = False
        if not matches and not _settings_hooks_receipt_known(target):
            return []
    entry = _write_claude_file(directory, CLAUDE_SETTINGS_HOOKS_PATH.name, payload)
    entry["ownership"] = "generated"
    return [entry]


def _adopt_sidecar_nofollow(target: Path, payload: dict[str, Any]) -> list[dict[str, str]]:
    with _claude_directory(target) as directory:
        return _adopt_sidecar_in_directory(target, payload, directory)


def _settings_hooks_receipt_known(target: Path) -> bool:
    """True when the on-disk bootstrap receipt records the sidecar -- evidence
    that a previous adoption (not the user) wrote the current copy. A missing
    or unreadable receipt is no such evidence and reads as unknown."""
    from workbay_protocol.bootstrap_ledger_view import load_ledger_view

    try:
        receipt = load_ledger_view(target)
    except (OSError, ValueError):
        return False
    if not isinstance(receipt, dict):
        return False
    rel = CLAUDE_SETTINGS_HOOKS_PATH.as_posix()
    for key in ("configs", "surfaces"):
        entries = receipt.get(key)
        if not isinstance(entries, list):
            continue
        for entry in entries:
            if isinstance(entry, dict) and str(entry.get("path") or "") == rel:
                return entry.get("ownership") == "generated"
    return False


def preflight_validate_claude_settings(
    target: Path,
    clone: Path,
    *,
    override_root: Path | None,
    enabled_mcp_servers: Collection[str] | None = None,
) -> None:
    """Validate ``managed_claude_settings_document()`` in memory before any writes.

    Fails atomically on ``ClaudePermissionError`` or malformed existing
    ``.claude/settings.json`` before the install plan materializes agent
    workflows, plugin trees, or ``.claude/`` directories ([SECD-05]).
    ``enabled_mcp_servers`` defaults to :func:`registered_mcp_servers` of
    ``target``, matching :func:`write_wholesale_claude_settings`.
    """
    if not claude_generator_available(clone):
        return
    settings_path = target / CLAUDE_SETTINGS_PATH
    existing_project: dict[str, Any] | None = None
    if settings_path.is_file():
        doc = json.loads(settings_path.read_text(encoding="utf-8"))
        if not isinstance(doc, dict):
            raise ValueError(f"{CLAUDE_SETTINGS_PATH.name} must contain a JSON object")
        existing_project = doc
    servers = registered_mcp_servers(target) if enabled_mcp_servers is None else enabled_mcp_servers
    managed_claude_settings_document(clone, existing_project, override_root=override_root, enabled_mcp_servers=servers)


def write_wholesale_claude_settings(
    target: Path,
    clone: Path,
    *,
    override_root: Path | None,
    write_json: Any,
    enabled_mcp_servers: Collection[str] | None = None,
) -> list[dict[str, Any]]:
    """Write the managed Claude settings for ``target``.

    Optional MCP server rules (such as ``codebase-graph-mcp`` or a
    fragment-contributed server) are projected for the servers the target
    registers in its bootstrap ledger or ``.mcp.json``; pass
    ``enabled_mcp_servers`` to supply the selection explicitly instead (for
    example before an install has written those files). The core servers are
    always projected.
    """
    servers = registered_mcp_servers(target) if enabled_mcp_servers is None else enabled_mcp_servers
    # Retain the callback API, but all settings IO uses the pinned directory.
    with _claude_directory(target) as directory:

        def read_document(name):
            content = _read_claude_file(directory[0], name)
            if content is None:
                return None
            doc = json.loads(content)
            if not isinstance(doc, dict):
                raise ValueError(f"{name} must contain a JSON object")
            return doc

        existing_project = read_document(CLAUDE_SETTINGS_PATH.name)
        existing_local = read_document(CLAUDE_SETTINGS_LOCAL_PATH.name)
        managed = managed_claude_settings_document(
            clone, existing_project, override_root=override_root, enabled_mcp_servers=servers
        )
        local_doc = migrate_residual_claude_settings(existing_project, managed, existing_local)
        entries: list[dict[str, Any]] = [_write_claude_file(directory, CLAUDE_SETTINGS_PATH.name, managed)]
        if local_doc is not None:
            moved_keys = set(_extract_non_managed_top_level(existing_project or {}))
            # Report partial hook moves too, including entries already in local:
            # the shared file still loses those registrations on this pass.
            if _migrate_residual_hooks(existing_project or {}, managed):
                moved_keys.add("hooks")
            local_entry: dict[str, Any] = _write_claude_file(directory, CLAUDE_SETTINGS_LOCAL_PATH.name, local_doc)
            local_entry["migrated_top_level_keys"] = sorted(moved_keys)
            entries.append(local_entry)
            entries.append(ensure_claude_settings_local_gitignore(target))
            if moved_keys:
                print(
                    f"Claude settings: migrated top-level keys from {CLAUDE_SETTINGS_PATH.as_posix()} "
                    f"to {CLAUDE_SETTINGS_LOCAL_PATH.as_posix()}: {', '.join(sorted(moved_keys))}",
                    file=sys.stderr,
                )
        try:
            source = _resolve_existing_in_clone(clone, CLAUDE_SETTINGS_HOOKS_PATH.as_posix())
        except FileNotFoundError:
            pass
        else:
            payload = json.loads(source.read_text())
            if not isinstance(payload, dict):
                raise ValueError(f"{source} must contain a JSON object")
            entries.extend(_adopt_sidecar_in_directory(target, payload, directory))
        return entries
