#!/usr/bin/env python3
"""Check committed harness surfaces against harness-protocol.yaml.

The contract at ``docs/workbay/contracts/harness-protocol.yaml`` defines four
sections that every managed harness must keep in sync:

* ``cold_start.shared_steps``   — phrases that must appear in each shared
                                  cold-start doc (CLAUDE.md, copilot
                                  instructions).
* ``branch_isolation``          — protected branches, code roots, and file
                                  extensions that every enforcer script must
                                  reference.
* ``hooks``                     — matcher+command pairs that each harness
                                  settings file must list.
* ``python_api_fallback``       — package-root symbols the Python fallback
                                  surface must export (checked when
                                  ``--check-api-surface`` is passed).

The validator fails fast with a named error for any drift between the contract
and the committed surface. Generated per-agent artifacts such as
``.claude/settings.json`` are optional at this layer; when present with
``_managed_by: workbay-bootstrap`` the checker validates only the managed
subtree (hooks, plugin pins, and the permissions bootstrap projects from the
schema-2 policy for the target's registered MCP servers), leaving
non-managed user keys untouched.
"""

from __future__ import annotations

import ast
import fnmatch
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

try:
    import yaml
except ModuleNotFoundError as exc:
    yaml = None
    _YAML_IMPORT_ERROR = exc
else:
    _YAML_IMPORT_ERROR = None

try:
    from workbay_system.overlay_tooling.overlay_resolver import (
        OverlayResolverError,
        detect_overlay_mode,
        resolve_surface,
    )
except ModuleNotFoundError:
    from .overlay_resolver import (
        OverlayResolverError,
        detect_overlay_mode,
        resolve_surface,
    )

from workbay_system.overlay_tooling._paths import PACKAGE_ROOT as REPO_ROOT
from workbay_system.overlay_tooling._paths import PACKAGES_ROOT

CONTRACT_PATH = REPO_ROOT / "docs" / "workbay" / "contracts" / "harness-protocol.yaml"
VSCODE_SETTINGS_PATH = REPO_ROOT / ".vscode" / "settings.json"
PYTHON_EXPORTS_PATH = PACKAGES_ROOT / "mcp-workbay-handoff" / "src" / "workbay_handoff_mcp" / "__init__.py"
CONTRACT_RELATIVE = Path("docs/workbay/contracts/harness-protocol.yaml")
PACKAGE_CONTRACT_RELATIVE = Path("workbay_system/payload") / CONTRACT_RELATIVE
PAYLOAD_RELATIVE = Path("workbay_system/payload")
GUARD_WRAP_RELATIVE = PAYLOAD_RELATIVE / "scripts" / "_guard_wrap.py"
GENERATOR_RELATIVE = PAYLOAD_RELATIVE / "scripts" / "generate_agent_workflows.py"
CLAUDE_MANAGED_BY = "workbay-bootstrap"
CLAUDE_PLUGIN_SELECTOR = "workbay-system@workbay-marketplace"
CLAUDE_PLUGIN_MARKETPLACE_NAME = "workbay-marketplace"
CLAUDE_OVERRIDE_ROOT_REL = Path("workbay-overrides") / "workbay-system"
# Bootstrap validates these independently; keep parity with its loader and the
# standalone generator without requiring a newer workbay_protocol at runtime.
BOOTSTRAP_SEPARATED_OVERRIDE_COMPONENTS = frozenset({"permissions", "claude_permissions", "claude_settings_shared"})
FIXTURE_COPY_FILES = (
    Path(".vscode/settings.json"),
    Path(".github/hooks/guard-main-branch.py"),
    Path(".github/hooks/guard-worktree-drift.py"),
    Path("scripts/hooks/_active_task_context.py"),
    Path("scripts/hooks/_branch_isolation_guard.py"),
    Path("scripts/hooks/_guard_main_branch_inline.py"),
    Path("scripts/hooks/_harness_protocol.py"),
    # _interp supplies resolve_env_alias, imported by both the VS Code
    # guard-main-branch.py and the Claude _guard_main_branch_inline.py. It
    # arrived with the WorkBay env-alias bridge but the fixture copy-list was
    # never extended; without it both guards die with ModuleNotFoundError
    # (exit 2, no BLOCKED text), which reads as "did not block code roots" AND
    # "blocked CLAUDE.md" at once. Keep this list a complete closure over the
    # guards' sibling imports.
    Path("scripts/hooks/_interp.py"),
    Path("scripts/hooks/_worktree_drift.py"),
    Path("scripts/hooks/_worktree_identity.py"),
    Path("scripts/hooks/guard-main-branch.sh"),
    Path("scripts/hooks/guard-worktree-drift.sh"),
)
FIXTURE_PACKAGE_SRC = Path("packages/mcp-workbay-handoff/src")
FIXTURE_PROTOCOL_SRC = Path("packages/workbay-protocol/src")
# Identity the fixture's lone handoff write self-attributes with, passed as an
# explicit actor= at the seed call site (see _seed_active_task). Attributing at
# the call site instead of through ambient env keeps the write hermetic
# regardless of who runs the check.
_FIXTURE_WRITE_AGENT = "check-harness-sync-fixture"
EDIT_TOOL_MATCHER = "Edit|Write|apply_patch|create_file|replace_string_in_file|multi_replace_string_in_file"
REQUIRED_VSCODE_SETTINGS = {
    "files.autoSave": "off",
    "files.refactoring.autoSave": False,
    "editor.formatOnSave": False,
}
REQUIRED_FIRST_EDIT_PATTERNS = (
    "docs/tasks/**/*.md",
    "docs/assessments/**",
    "docs/scopes/**",
    "docs/epics/**",
    "docs/specs/**",
    "docs/adrs/**",
    "packages/*/docs/tasks/**",
    "packages/*/docs/assessments/**",
    "packages/*/docs/specs/**",
    "packages/*/docs/epics/**",
    "packages/*/docs/adrs/**",
)


def _candidate_path(repo_root: Path, relative: Path) -> Path:
    """Resolve package-local checks against source, payload, then monorepo root.

    Package-local surfaces (``.vscode/``, payload ``.github/hooks/``, …) live
    under ``packages/workbay-system`` even when the check target is the monorepo
    root. Probe both directions so ``--target <repo root>`` does not crash on
    ``shutil.copy2`` / ``read_text`` for files that exist only in the package
    tree (or only at the monorepo root when the target is the package).
    """
    candidates = [repo_root / relative, repo_root / PAYLOAD_RELATIVE / relative]
    if repo_root.name == "workbay-system" and repo_root.parent.name == "packages":
        candidates.append(repo_root.parent.parent / relative)
    else:
        package_root = repo_root / "packages" / "workbay-system"
        if package_root.is_dir():
            candidates.append(package_root / relative)
            candidates.append(package_root / PAYLOAD_RELATIVE / relative)
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return candidates[0]


def _resolve_claude_settings(repo_root: Path) -> Path:
    """Where ``.claude/settings.json`` lives relative to the check target.

    Single fact, single helper (REF-26). Callers must still gate on
    ``.is_file()`` — ``_candidate_path`` returns ``candidates[0]`` when nothing
    exists, so a naive unconditional read would hard-fail standalone package
    trees with no ``.claude/`` anywhere.
    """
    return _candidate_path(repo_root, Path(".claude/settings.json"))


def _load_contract(*, repo_root: Path = REPO_ROOT) -> dict:
    contract_path = _candidate_path(repo_root, CONTRACT_RELATIVE)
    package_contract_path = repo_root / PACKAGE_CONTRACT_RELATIVE
    resolved_contract = next(
        (
            path
            for path in resolve_surface("contracts", repo_root)
            if path.effective_path.name == CONTRACT_RELATIVE.name
        ),
        None,
    )

    if resolved_contract is None:
        if not contract_path.is_file():
            if not package_contract_path.is_file():
                raise OverlayResolverError(
                    f"missing harness contract `{CONTRACT_RELATIVE.as_posix()}` after overlay resolution "
                    "fell back to the source tree"
                )
            contract_path = package_contract_path
        payload = yaml.safe_load(contract_path.read_text()) or {}
    elif resolved_contract.source == "overlapping":
        shared_payload = yaml.safe_load(resolved_contract.shared_path.read_text()) or {}
        local_payload = yaml.safe_load(resolved_contract.local_path.read_text()) or {}
        if not isinstance(shared_payload, dict) or not isinstance(local_payload, dict):
            raise ValueError("harness-protocol.yaml must parse to a mapping")
        payload = dict(shared_payload)
        payload.update(local_payload)
    else:
        payload = yaml.safe_load(resolved_contract.effective_path.read_text()) or {}

    if not isinstance(payload, dict):
        raise ValueError("harness-protocol.yaml must parse to a mapping")
    return payload


def _format_success_message(*, repo_root: Path = REPO_ROOT) -> str:
    # Overlay mode (canonical bootstrap ledger or legacy mapping) is detected
    # through the shared resolver detector, not a raw `.workbay-overlay.json`
    # filename probe, so a canonical `.workbay-bootstrap.json` consumer is
    # reported with surface counts instead of a bare OK.
    if detect_overlay_mode(repo_root) == "source_tree":
        return "check-harness-sync: OK"

    counts: Counter[str] = Counter(
        path.source
        for path in resolve_surface("contracts", repo_root)
        if path.effective_path.name == CONTRACT_RELATIVE.name
    )
    total = sum(counts.values())
    return (
        "check-harness-sync: OK "
        f"(contracts={total}; shared={counts['shared']} local={counts['local']} overlapping={counts['overlapping']})"
    )


def _flatten_claude_entries(stage_entries: list[dict]) -> set[tuple[str, str]]:
    found: set[tuple[str, str]] = set()
    for entry in stage_entries:
        matcher = entry.get("matcher", "")
        for hook in entry.get("hooks", []):
            command = hook.get("command")
            if isinstance(command, str):
                found.add((matcher, command))
    return found


def _flatten_vscode_entries(stage_entries: list[dict]) -> set[tuple[str, str]]:
    found: set[tuple[str, str]] = set()
    for entry in stage_entries:
        matcher = entry.get("matcher", "")
        hooks = entry.get("hooks")
        if isinstance(hooks, list):
            for hook in hooks:
                command = hook.get("command")
                if isinstance(command, str):
                    found.add((matcher, command))
            continue
        command = entry.get("command")
        if isinstance(command, str):
            found.add((matcher, command))
    return found


# (contract-stage-key, vscode/claude-stage-key) — vscode + claude share the same
# CamelCase stage names in their respective hook configs.
HOOK_STAGES: tuple[tuple[str, str], ...] = (
    ("pre_tool_use", "PreToolUse"),
    ("post_tool_use", "PostToolUse"),
    ("session_start", "SessionStart"),
    ("user_prompt_submit", "UserPromptSubmit"),
)
GROK_PLUGIN_HOOKS_PATH = Path(".workbay/generated/plugins/workbay-system/base/grok/hooks/hooks.json")
CURSOR_PLUGIN_HOOKS_PATH = Path(".workbay/generated/plugins/workbay-system/base/cursor/hooks.json")
AGY_PLUGIN_HOOKS_PATH = Path(".workbay/generated/plugins/workbay-system/base/agy/hooks.json")
AGY_PLUGIN_MCP_CONFIG_PATH = Path(".workbay/generated/plugins/workbay-system/base/agy/mcp_config.json")


class CheckFindings(list):
    """Drift error strings as a list; missing generated surfaces on ``.absences``.

    DIAG: an instrument that cannot distinguish absence from violation cannot
    adjudicate either. Callers that need both channels read ``.absences``
    (named relative paths of required-but-missing generated surfaces)
    separately from the list body, which holds only contract violations /
    render drift. List equality and truthiness continue to reflect drift only,
    so existing ``errors.extend(...)`` / ``assert errors == []`` call sites
    keep their drift semantics without treating absence as failure.
    """

    def __init__(
        self,
        errors: list[str] | None = None,
        *,
        absences: list[str] | None = None,
    ) -> None:
        super().__init__(errors or [])
        self.absences: list[str] = list(absences or [])

    def extend(self, values) -> None:  # type: ignore[override]
        if isinstance(values, CheckFindings):
            super().extend(values)
            self.absences.extend(values.absences)
            return
        super().extend(values)


def _load_hook_pairs(
    *, repo_root: Path = REPO_ROOT
) -> tuple[set[tuple[str, str]], set[tuple[str, str]], set[tuple[str, str]]]:
    claude_path = _resolve_claude_settings(repo_root)
    vscode_path = _candidate_path(repo_root, Path(".github/hooks/terminal-guard.json"))
    codex_path = _candidate_path(repo_root, Path(".codex/hooks.json"))

    # Generated per-agent artifacts are optional at this layer: missing files
    # yield empty pair sets. A present file with malformed JSON still raises
    # (REF-37 — no silent swallow of parse errors).
    claude_pairs: set[tuple[str, str]] = set()
    if claude_path.is_file():
        claude_hooks = json.loads(claude_path.read_text()).get("hooks", {})
        for _, stage_key in HOOK_STAGES:
            claude_pairs |= _flatten_claude_entries(claude_hooks.get(stage_key) or [])

    vscode_pairs: set[tuple[str, str]] = set()
    # Unreachable defense-in-depth: a mutation battery that forced unconditional
    # json.loads here turned no test red. The green is not proof the guard is
    # load-bearing — keep it so a future missing-file path fails closed rather
    # than FileNotFoundError, but do not read the green as coverage of that path.
    if vscode_path.is_file():
        vscode_hooks = json.loads(vscode_path.read_text()).get("hooks", {})
        for _, stage_key in HOOK_STAGES:
            vscode_pairs |= _flatten_vscode_entries(vscode_hooks.get(stage_key) or [])

    # Codex mixes flat command entries with nested matcher+hooks[] groups; the
    # tolerant VS Code flattener handles both shapes.
    codex_pairs: set[tuple[str, str]] = set()
    if codex_path.is_file():
        codex_hooks = json.loads(codex_path.read_text()).get("hooks", {})
        for _, stage_key in HOOK_STAGES:
            codex_pairs |= _flatten_vscode_entries(codex_hooks.get(stage_key) or [])

    return (claude_pairs, vscode_pairs, codex_pairs)


def _load_python_exports(exports_path: Path = PYTHON_EXPORTS_PATH) -> set[str]:
    module = ast.parse(exports_path.read_text(), filename=str(exports_path))
    for node in module.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "__all__":
                    if not isinstance(node.value, (ast.List, ast.Tuple)):
                        raise ValueError("__all__ must be a list or tuple literal")
                    exports: set[str] = set()
                    for elt in node.value.elts:
                        if not isinstance(elt, ast.Constant) or not isinstance(elt.value, str):
                            raise ValueError("__all__ must contain only string literals")
                        exports.add(elt.value)
                    return exports
    raise ValueError("workbay_handoff_mcp.__all__ not found")


def _load_grok_plugin_hook_pairs(repo_root: Path) -> set[tuple[str, str]]:
    hooks_path = _candidate_path(repo_root, GROK_PLUGIN_HOOKS_PATH)
    if not hooks_path.is_file():
        return set()
    payload = json.loads(hooks_path.read_text())
    hooks = payload.get("hooks") or {}
    entries = hooks.get("PreToolUse") or []
    pairs: set[tuple[str, str]] = set()
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        matcher = entry.get("matcher", "")
        for hook in entry.get("hooks") or []:
            if not isinstance(hook, dict):
                continue
            command = hook.get("command")
            if isinstance(command, str) and command:
                pairs.add((matcher, command))
    return pairs


def _load_cursor_plugin_hook_pairs(repo_root: Path) -> set[tuple[str, str]]:
    hooks_path = _candidate_path(repo_root, CURSOR_PLUGIN_HOOKS_PATH)
    if not hooks_path.is_file():
        return set()
    payload = json.loads(hooks_path.read_text())
    hooks = payload.get("hooks") or {}
    pairs: set[tuple[str, str]] = set()
    for stage_entries in hooks.values():
        if not isinstance(stage_entries, list):
            continue
        pairs |= _flatten_vscode_entries(stage_entries)
    return pairs


def _load_agy_plugin_hook_pairs(repo_root: Path) -> set[tuple[str, str]]:
    hooks_path = _candidate_path(repo_root, AGY_PLUGIN_HOOKS_PATH)
    if not hooks_path.is_file():
        return set()
    payload = json.loads(hooks_path.read_text())
    if not isinstance(payload, dict):
        return set()
    pairs: set[tuple[str, str]] = set()
    for group_payload in payload.values():
        if not isinstance(group_payload, dict):
            continue
        for stage_entries in group_payload.values():
            if not isinstance(stage_entries, list):
                continue
            for entry in stage_entries:
                if not isinstance(entry, dict):
                    continue
                nested = entry.get("hooks")
                if isinstance(nested, list):
                    matcher = entry.get("matcher", "")
                    for hook in nested:
                        if not isinstance(hook, dict):
                            continue
                        command = hook.get("command")
                        if isinstance(command, str) and command:
                            pairs.add((matcher, command))
                else:
                    command = entry.get("command")
                    if isinstance(command, str) and command:
                        pairs.add(("", command))
    return pairs


def _load_guard_wrap_module(repo_root: Path = REPO_ROOT):
    """Import the renderer's ``wrap_guard_command`` so checker and renderer
    classify the guard wrapper prefix identically
    (single-sourced from the stdlib-only payload module ``_guard_wrap.py`` —
    a local reimplementation would be a second opinion).
    """
    import importlib.util

    module_path = repo_root / GUARD_WRAP_RELATIVE
    if not module_path.is_file():
        module_path = REPO_ROOT / GUARD_WRAP_RELATIVE
    spec = importlib.util.spec_from_file_location("_check_harness_sync_guard_wrap", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load guard-wrap module at {module_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_wrap_guard_command(repo_root: Path = REPO_ROOT):
    return _load_guard_wrap_module(repo_root).wrap_guard_command


def _load_claude_generator_module(repo_root: Path = REPO_ROOT):
    import importlib.util

    module_path = repo_root / GENERATOR_RELATIVE
    if not module_path.is_file():
        module_path = REPO_ROOT / GENERATOR_RELATIVE
    spec = importlib.util.spec_from_file_location("_check_harness_sync_gaw", module_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load generator module at {module_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _render_hook_command(item: dict, command_key: str, repo_root: Path) -> str | None:
    if "task_probe" not in item:
        return item.get(command_key)
    return _load_claude_generator_module(repo_root).render_hook_command(item, command_key)


def _discover_claude_override_root(repo_root: Path) -> Path | None:
    candidate = repo_root / CLAUDE_OVERRIDE_ROOT_REL
    if (candidate / "overrides.yaml").is_file():
        return candidate
    return None


def _expected_managed_claude_hooks(contract: dict, *, repo_root: Path = REPO_ROOT) -> dict:
    generator = _load_claude_generator_module(repo_root)
    hooks_spec = contract.get("hooks", {})
    override_root = _discover_claude_override_root(repo_root)
    if override_root is None:
        return generator.render_claude_hooks_config(hooks_spec)["hooks"]
    from workbay_protocol.bootstrap import PluginOverrideManifest

    manifest_payload = yaml.safe_load((override_root / "overrides.yaml").read_text()) or {}
    if isinstance(manifest_payload, dict) and isinstance(manifest_payload.get("components"), dict):
        components = manifest_payload["components"]
        if any(key in components for key in BOOTSTRAP_SEPARATED_OVERRIDE_COMPONENTS):
            manifest_payload = dict(manifest_payload)
            manifest_payload["components"] = dict(components)
            # Bootstrap validates these extensions separately from the plugin
            # protocol model. Neither changes the composed hooks subtree.
            for key in BOOTSTRAP_SEPARATED_OVERRIDE_COMPONENTS:
                manifest_payload["components"].pop(key, None)
    manifest = PluginOverrideManifest.model_validate(manifest_payload)
    return generator.render_composed_claude_settings_hooks(
        hooks_spec,
        override_root=override_root,
        override_manifest=manifest,
    )["hooks"]


# Claude projection of semantic ``schema: 2`` permission rules. Literal copy of
# ``workbay_bootstrap.permission_policy``'s compiler: this checker runs from the
# overlay clone without workbay_bootstrap installed. Bootstrap owns full rule
# validation (it refuses to render an unsafe rule); this only checks shape.
_SEMANTIC_PERMISSION_TARGET_FIELDS = {
    "mcp": ("server", "tool"),
    "shell": ("command_pattern",),
    "file": ("action", "path_pattern"),
}
_SEMANTIC_PERMISSION_FILE_TOOLS = {"write": "Write", "edit": "Edit", "read": "Read"}
_SEMANTIC_PERMISSION_POLICY_RELATIVE = Path("config/permissions/policy.json")
_LEGACY_PERMISSION_POLICY_RELATIVE = Path("config/claude-permissions/policy.json")
_PERMISSION_EFFECTS = frozenset({"deny", "ask", "allow"})
_SEMANTIC_PERMISSION_SCHEMA = 2
_LEGACY_PERMISSION_SCHEMA = 1
# Literal copies of bootstrap's MCP registration inputs, parity-tested against
# ``permission_policy.CORE_MCP_SERVERS``, ``workbay_protocol.BOOTSTRAP_MANIFEST_NAME``
# and ``claude_settings.MCP_JSON_PATH``. Core server rules always project; any
# other governed server's rules project only when the target registers it.
_CORE_MCP_SERVERS = frozenset({"workbay-handoff-mcp", "workbay-orchestrator-mcp"})
_CODEBASE_GRAPH_MCP = "codebase-graph-mcp"
_BOOTSTRAP_LEDGER_NAME = ".workbay-bootstrap.json"
_MCP_JSON_NAME = ".mcp.json"
_MCP_RULE_PREFIX = "mcp__"
_MCP_RULE_SEPARATOR = "__"


def _has_claude_permission_metadata(rule: dict) -> bool:
    effect = rule.get("effect")
    canon = rule.get("canon")
    why = rule.get("why")
    return (
        # Type first: a YAML list value (``effect: [allow]``) is unhashable.
        isinstance(effect, str)
        and effect in _PERMISSION_EFFECTS
        and isinstance(canon, list)
        and bool(canon)
        and all(isinstance(item, str) and item.strip() for item in canon)
        and isinstance(why, str)
        and bool(why.strip())
    )


def _is_claude_permission_addition(rule: object) -> bool:
    return (
        isinstance(rule, dict)
        and set(rule) == {"rule", "effect", "canon", "why"}
        and isinstance(rule["rule"], str)
        and bool(rule["rule"].strip())
        # Bootstrap refuses a padded rule: Claude would never match it.
        and rule["rule"] == rule["rule"].strip()
        and _has_claude_permission_metadata(rule)
    )


def _compile_semantic_permission_rule(rule: object, *, context: str) -> dict:
    """Lower one semantic rule to its Claude ``{rule, effect, canon, why}`` dict."""
    kind = rule.get("kind") if isinstance(rule, dict) else None
    fields = _SEMANTIC_PERMISSION_TARGET_FIELDS.get(kind) if isinstance(kind, str) else None
    if (
        fields is None
        or set(rule) != {"id", "kind", "effect", "global_safe", "canon", "why", *fields}
        or any(not isinstance(rule[name], str) or not rule[name].strip() for name in ("id", *fields))
        or not isinstance(rule["global_safe"], bool)
        or not _has_claude_permission_metadata(rule)
    ):
        raise ValueError(f"{context} is not a semantic permission rule")
    if rule["kind"] == "mcp":
        name = f"mcp__{rule['server']}__{rule['tool']}"
    elif rule["kind"] == "shell":
        name = f"Bash({rule['command_pattern']})"
    elif rule["action"] in _SEMANTIC_PERMISSION_FILE_TOOLS:
        name = f"{_SEMANTIC_PERMISSION_FILE_TOOLS[rule['action']]}({rule['path_pattern']})"
    else:
        raise ValueError(f"{context} has unknown file action {rule['action']!r}")
    return {"rule": name, "effect": rule["effect"], "canon": list(rule["canon"]), "why": rule["why"]}


def _lower_canonical_permission_addition(item: object, *, context: str) -> dict:
    """Lower a ``components.permissions`` addition: semantic (``kind``) or Claude-string."""
    if isinstance(item, dict) and "kind" in item:
        return _compile_semantic_permission_rule(item, context=context)
    if not _is_claude_permission_addition(item):
        raise ValueError(f"{context} is malformed")
    return dict(item)


def _claude_rule_mcp_server(name: str) -> str | None:
    """The MCP server a Claude rule governs (``mcp__<server>__<tool>``), if any."""
    if not name.startswith(_MCP_RULE_PREFIX):
        return None
    server, separator, _tool = name[len(_MCP_RULE_PREFIX) :].partition(_MCP_RULE_SEPARATOR)
    return server if separator else None


def _load_managed_permission_policy(
    payload_roots: tuple[Path, ...],
) -> tuple[Path, list[tuple[str | None, dict]], dict[str, str]]:
    """Load the permission policy bootstrap renders from, as bootstrap resolves it.

    The semantic ``config/permissions/policy.json`` wins over the legacy
    ``config/claude-permissions/policy.json`` in any payload root; the legacy
    file is read only when no semantic policy exists. Like bootstrap, the file's
    declared ``schema`` (2, or legacy 1) decides how it is read. Returns the
    policy path, its ``(mcp_server_or_None, claude_rule)`` pairs in policy
    order, and the ``schema: 2`` rule id to Claude rule map (empty for legacy).
    """
    policy_path = next(
        (
            root / relative
            for relative in (_SEMANTIC_PERMISSION_POLICY_RELATIVE, _LEGACY_PERMISSION_POLICY_RELATIVE)
            for root in payload_roots
            if (root / relative).is_file()
        ),
        None,
    )
    if policy_path is None:
        probed = ", ".join(str(root) for root in payload_roots)
        raise FileNotFoundError(f"no permission policy under any payload root ({probed})")
    policy = json.loads(policy_path.read_text())
    schema = policy.get("schema") if isinstance(policy, dict) else None
    rules = policy.get("rules") if isinstance(policy, dict) else None
    if type(schema) is not int or schema not in {_SEMANTIC_PERMISSION_SCHEMA, _LEGACY_PERMISSION_SCHEMA}:
        raise ValueError(f"{policy_path} must use permission policy schema 2 (or legacy Claude schema 1)")
    if not isinstance(rules, list) or not rules:
        raise ValueError(f"{policy_path} must contain a nonempty rules list")
    loaded: list[tuple[str | None, dict]] = []
    names_by_id: dict[str, str] = {}
    for index, rule in enumerate(rules):
        context = f"{policy_path} rules[{index}]"
        if schema == _SEMANTIC_PERMISSION_SCHEMA:
            lowered = _compile_semantic_permission_rule(rule, context=context)
            if rule["id"] in names_by_id:
                raise ValueError(f"{policy_path} contains duplicate rule id {rule['id']!r}")
            names_by_id[rule["id"]] = lowered["rule"]
            loaded.append((rule["server"] if rule["kind"] == "mcp" else None, lowered))
            continue
        if not _is_claude_permission_addition(rule):
            raise ValueError(f"{context} is malformed")
        loaded.append((_claude_rule_mcp_server(rule["rule"]), dict(rule)))
    if len({rule["rule"] for _server, rule in loaded}) != len(loaded):
        raise ValueError(f"{policy_path} contains duplicate rule names")
    return policy_path, loaded, names_by_id


def _read_json_object(path: Path) -> dict | None:
    try:
        if not path.is_file():
            return None
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return document if isinstance(document, dict) else None


def _registered_mcp_servers(target: Path) -> frozenset[str]:
    """Literal copy of ``claude_settings.registered_mcp_servers``.

    Sources are the bootstrap ledger (``mcp_servers``, plus
    ``codebase_graph_enabled: true``) and the project ``.mcp.json``
    (``mcpServers`` keys); unreadable or malformed files contribute nothing.
    """
    names: set[str] = set()
    ledger = _read_json_object(target / _BOOTSTRAP_LEDGER_NAME)
    if ledger is not None:
        declared = ledger.get("mcp_servers")
        if isinstance(declared, (list, dict)):
            names.update(name for name in declared if isinstance(name, str))
        if ledger.get("codebase_graph_enabled") is True:
            names.add(_CODEBASE_GRAPH_MCP)
    mcp_json = _read_json_object(target / _MCP_JSON_NAME)
    if mcp_json is not None:
        servers = mcp_json.get("mcpServers")
        if isinstance(servers, dict):
            names.update(name for name in servers if isinstance(name, str))
    return frozenset(names)


def _bootstrap_permission_policy_module():
    """``workbay_bootstrap.permission_policy`` when importable with the fragment API, else None."""
    try:
        module = importlib.import_module("workbay_bootstrap.permission_policy")
    except ImportError:
        return None
    required = (
        "compile_rule_to_claude",
        "discover_permission_policy_fragments",
        "load_permission_policy",
        "merge_permission_policies",
    )
    return module if all(hasattr(module, name) for name in required) else None


def _fragment_permission_rules(
    policy_path: Path,
    requested: frozenset[str],
    outside_policy: frozenset[str],
) -> tuple[list[tuple[str | None, dict]], dict[str, str]]:
    """Mirror bootstrap's installed-fragment merge for servers the base policy does not govern.

    Bootstrap discovers installed ``workbay.permission_policies`` fragments
    when a registered server lies outside the base policy, validates them all
    against the base, and merges only the fragments governing a registered
    server. Fragment discovery runs installed provider code, so it needs
    ``workbay_bootstrap``; without it the checker names every server it cannot
    verify instead of reporting a silent false drift.
    """
    permission_policy = _bootstrap_permission_policy_module()
    if permission_policy is None:
        raise ValueError(
            "; ".join(
                f"cannot verify fragment-contributed MCP server {name!r} without workbay_bootstrap"
                for name in sorted(outside_policy)
            )
            + " (install workbay-bootstrap, or unregister the server)"
        )
    base = permission_policy.load_permission_policy(policy_path)
    fragments = permission_policy.discover_permission_policy_fragments()
    # Validation only, as in bootstrap: every installed fragment merges cleanly.
    permission_policy.merge_permission_policies(base, fragments)
    selected = [fragment for fragment in fragments if requested & fragment.mcp_servers()]
    if not selected:
        return [], {}
    merged = permission_policy.merge_permission_policies(base, selected)
    loaded: list[tuple[str | None, dict]] = []
    names_by_id: dict[str, str] = {}
    for rule in merged.rules[len(base.rules) :]:
        name = permission_policy.compile_rule_to_claude(rule)
        names_by_id[rule.id] = name
        lowered = {"rule": name, "effect": rule.effect, "canon": list(rule.canon), "why": rule.why}
        loaded.append((getattr(rule, "server", None), lowered))
    return loaded, names_by_id


def _migrate_legacy_managed_allows(tracked_allows: list[str], policy_rules: list[dict]) -> list[str]:
    """Literal copy of bootstrap's legacy ``make`` wildcard allow migration."""
    exact_make_allows = [
        rule["rule"] for rule in policy_rules if rule["effect"] == "allow" and rule["rule"].startswith("Bash(make ")
    ]
    equivalents = {
        "Bash(make test-* *)": [rule for rule in exact_make_allows if rule.startswith("Bash(make test-")],
        "Bash(make check-* *)": [rule for rule in exact_make_allows if rule.startswith("Bash(make check-")],
        "Bash(make context *)": [rule for rule in exact_make_allows if rule == "Bash(make context)"],
    }
    retained: list[str] = []
    for rule in tracked_allows:
        retained.extend(equivalents.get(rule, [rule]))
    return retained


def _expected_managed_claude_permissions(
    *,
    repo_root: Path,
    settings_path: Path,
    existing_permissions: object,
) -> dict[str, list[str]]:
    """Render the managed ``permissions`` subtree exactly as bootstrap does.

    The schema-2 SSOT (legacy schema-1 fallback) is projected for the MCP
    servers the target repository (``settings_path.parent.parent``) registers:
    core server rules always, a governed server's rules only when registered,
    and fragment-contributed servers through bootstrap's own fragment loader.
    A removal is effective when its rule is projected and inert when the
    loaded policy defines it for an unregistered server. Allows carried over
    from the tracked document never resurrect an effectively removed rule or a
    rule of an unregistered server.
    """
    payload_roots = (
        repo_root / "workbay_system" / "payload",
        repo_root / "payload",
        repo_root / "packages" / "workbay-system" / "workbay_system" / "payload",
    )
    policy_path, loaded, names_by_id = _load_managed_permission_policy(payload_roots)
    target_root = settings_path.parent.parent
    requested = _registered_mcp_servers(target_root)
    policy_servers = frozenset(server for server, _rule in loaded if server is not None)
    outside_policy = requested - policy_servers
    if outside_policy:
        fragment_rules, fragment_ids = _fragment_permission_rules(policy_path, requested, outside_policy)
        loaded = [*loaded, *fragment_rules]
        names_by_id = {**names_by_id, **fragment_ids}
        policy_servers |= frozenset(server for server, _rule in fragment_rules if server is not None)
    enabled_servers = _CORE_MCP_SERVERS | (requested & policy_servers)
    rules = [rule for server, rule in loaded if server is None or server in enabled_servers]
    if not rules:
        raise ValueError(f"{policy_path} projects to an empty Claude permission policy")
    rule_by_name = {rule["rule"]: rule for rule in rules}
    loaded_names = {rule["rule"] for _server, rule in loaded}
    unprojected_names = loaded_names - set(rule_by_name)

    override_root = target_root / CLAUDE_OVERRIDE_ROOT_REL
    manifest_path = override_root / "overrides.yaml"
    declared: dict = {}
    canonical: dict = {}
    if manifest_path.is_file():
        manifest = yaml.safe_load(manifest_path.read_text()) or {}
        if not isinstance(manifest, dict):
            raise ValueError(f"{manifest_path} must contain a YAML mapping")
        components = manifest.get("components", {})
        if not isinstance(components, dict):
            raise ValueError(f"{manifest_path} components must be a mapping")
        declared = components.get("claude_permissions", {})
        if not isinstance(declared, dict) or set(declared) - {"add", "remove"}:
            raise ValueError(f"{manifest_path} components.claude_permissions is malformed")
        canonical = components.get("permissions", {})
        if not isinstance(canonical, dict) or set(canonical) - {"add", "remove"}:
            raise ValueError(f"{manifest_path} components.permissions is malformed")
    additions = declared.get("add", [])
    removals = declared.get("remove", [])
    canonical_additions = canonical.get("add", [])
    canonical_removals = canonical.get("remove", [])
    if not all(isinstance(items, list) for items in (additions, removals, canonical_additions, canonical_removals)):
        raise ValueError(f"{manifest_path} permission add and remove must be lists")
    for index, rule in enumerate(additions):
        if not _is_claude_permission_addition(rule):
            raise ValueError(f"{manifest_path} claude_permissions.add[{index}] is malformed")
    alias_removal_names: set[str] = set()
    for index, removal in enumerate(removals):
        if (
            not isinstance(removal, dict)
            or set(removal) != {"rule", "why"}
            or not isinstance(removal.get("rule"), str)
            or not removal["rule"].strip()
            or not isinstance(removal.get("why"), str)
            or not removal["why"].strip()
        ):
            raise ValueError(f"{manifest_path} claude_permissions.remove[{index}] requires rule and why")
        if removal["rule"] not in loaded_names:
            raise ValueError(f"{manifest_path} claude_permissions.remove[{index}] is not a policy rule")
        if removal["rule"] in alias_removal_names:
            raise ValueError(f"{manifest_path} contains duplicate permission removals")
        alias_removal_names.add(removal["rule"])

    # Canonical ``components.permissions`` lowers into the alias shape exactly
    # as bootstrap's ``claude_settings._effective_permission_overrides`` does.
    lowered_additions = [
        _lower_canonical_permission_addition(item, context=f"{manifest_path} permissions.add[{index}]")
        for index, item in enumerate(canonical_additions)
    ]
    canonical_removal_names: set[str] = set()
    for index, removal in enumerate(canonical_removals):
        context = f"{manifest_path} permissions.remove[{index}]"
        key = "id" if isinstance(removal, dict) and set(removal) == {"id", "why"} else "rule"
        if (
            not isinstance(removal, dict)
            or set(removal) != {key, "why"}
            or not isinstance(removal[key], str)
            or not removal[key].strip()
            or not isinstance(removal["why"], str)
            or not removal["why"].strip()
        ):
            raise ValueError(f"{context} requires exactly one of id or rule, plus why")
        name = removal[key]
        if key == "id":
            name = names_by_id.get(removal["id"])
            if name is None:
                raise ValueError(f"{context} id {removal['id']!r} is not a policy rule id")
        if name not in loaded_names:
            raise ValueError(f"{context} is not a policy rule")
        if name in canonical_removal_names:
            raise ValueError(f"{manifest_path} components.permissions contains duplicate permission removals")
        canonical_removal_names.add(name)
    conflicts = ({rule["rule"] for rule in lowered_additions} | canonical_removal_names) & (
        {rule["rule"] for rule in additions} | alias_removal_names
    )
    if conflicts:
        raise ValueError(
            f"{manifest_path} components.permissions and components.claude_permissions both declare "
            f"{', '.join(map(repr, sorted(conflicts)))}"
        )
    # Removing a projected rule is effective; removing a rule the loaded
    # policy defines for an unregistered server is inert.
    removed_names = (alias_removal_names | canonical_removal_names) & set(rule_by_name)

    effective_rules = [rule for rule in rules if rule["rule"] not in removed_names]
    by_name = {rule["rule"]: rule for rule in effective_rules}
    declared_additions = [
        *((f"claude_permissions.add[{index}]", rule) for index, rule in enumerate(additions)),
        *((f"permissions.add[{index}]", rule) for index, rule in enumerate(lowered_additions)),
    ]
    for where, rule in declared_additions:
        current = by_name.get(rule["rule"])
        if current is not None and current["effect"] != rule["effect"]:
            raise ValueError(f"{manifest_path} {where} conflicts with policy rule {rule['rule']!r}")
        if current is None:
            effective_rules.append(rule)
            by_name[rule["rule"]] = rule

    deny = [rule["rule"] for rule in effective_rules if rule["effect"] == "deny"]
    ask = [rule["rule"] for rule in effective_rules if rule["effect"] == "ask"]
    allowed = [rule["rule"] for rule in effective_rules if rule["effect"] == "allow"]
    if isinstance(existing_permissions, dict):
        tracked_allow = existing_permissions.get("allow", [])
        if tracked_allow is None:
            tracked_allow = []
        if not isinstance(tracked_allow, list) or any(
            not isinstance(rule, str) or not rule.strip() for rule in tracked_allow
        ):
            raise ValueError("tracked Claude permissions.allow must be a list of rules")
        # Mirrors bootstrap's carry-forward: legacy ``make`` wildcards migrate
        # to the remaining exact policy allows, and the carry-forward never
        # resurrects a removed rule or a rule of an unregistered server.
        policy_after_removals = [rule for rule in rules if rule["rule"] not in removed_names]
        retired = removed_names | unprojected_names
        allowed.extend(
            rule for rule in _migrate_legacy_managed_allows(tracked_allow, policy_after_removals) if rule not in retired
        )
    unique_allowed = list(dict.fromkeys(allowed))
    restrictions = [*deny, *ask]
    allowed = [
        rule
        for rule in unique_allowed
        if not any(
            fnmatch.fnmatchcase(rule, restricted) or fnmatch.fnmatchcase(restricted, rule)
            for restricted in restrictions
        )
    ]
    return {"deny": deny, "ask": ask, "allow": allowed}


def _check_managed_claude_settings(
    contract: dict,
    *,
    repo_root: Path = REPO_ROOT,
    settings_path: Path | None = None,
) -> list[str]:
    # Resolve the same way _load_hook_pairs does: package targets walk up to the
    # monorepo root. Callers that already resolved must pass that path so the
    # decision and the read cannot disagree (REF-26).
    if settings_path is None:
        settings_path = _resolve_claude_settings(repo_root)
    errors: list[str] = []
    try:
        payload = json.loads(settings_path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        return [f"claude_settings: unable to load `.claude/settings.json`: {exc}"]
    if payload.get("_managed_by") != CLAUDE_MANAGED_BY:
        errors.append(
            f"claude_settings: managed `.claude/settings.json` must declare `_managed_by: {CLAUDE_MANAGED_BY!r}`"
        )
        return errors
    expected_hooks = _expected_managed_claude_hooks(contract, repo_root=repo_root)
    actual_hooks = payload.get("hooks")
    if actual_hooks != expected_hooks:
        errors.append("claude_settings: managed hooks subtree drift from rendered contract golden")
    actual_permissions = payload.get("permissions")
    try:
        expected_permissions = _expected_managed_claude_permissions(
            repo_root=repo_root,
            settings_path=settings_path,
            existing_permissions=actual_permissions,
        )
    except (OSError, ValueError, yaml.YAMLError) as exc:
        errors.append(f"claude_settings: unable to render managed permissions: {exc}")
    else:
        if actual_permissions != expected_permissions:
            errors.append("claude_settings: managed permissions subtree drift from policy render")
    # Presence-only by design: the wholesale writer preserves the user's
    # enabledPlugins value (so a deliberate `selector: false` opt-out survives
    # regeneration); the checker therefore asserts the selector key is present
    # for activation parity, not that it is truthy.
    enabled = payload.get("enabledPlugins")
    if not isinstance(enabled, dict) or CLAUDE_PLUGIN_SELECTOR not in enabled:
        errors.append(f"claude_settings: missing enabledPlugins[{CLAUDE_PLUGIN_SELECTOR!r}]")
    marketplaces = payload.get("extraKnownMarketplaces")
    if not isinstance(marketplaces, dict) or CLAUDE_PLUGIN_MARKETPLACE_NAME not in (marketplaces or {}):
        errors.append(f"claude_settings: missing extraKnownMarketplaces {CLAUDE_PLUGIN_MARKETPLACE_NAME!r}")
    return errors


def _check_hooks(contract: dict, *, repo_root: Path = REPO_ROOT) -> CheckFindings:
    claude_pairs, vscode_pairs, codex_pairs = _load_hook_pairs(repo_root=repo_root)
    wrap = _load_wrap_guard_command()
    anchor = _load_guard_wrap_module().anchor_to_repo_root
    grok_pairs = _load_grok_plugin_hook_pairs(repo_root)
    cursor_pairs = _load_cursor_plugin_hook_pairs(repo_root)
    agy_pairs = _load_agy_plugin_hook_pairs(repo_root)
    errors: list[str] = []
    # Generated per-agent artifacts are optional at this layer: Claude and
    # Codex wiring is only validated when the harness config file exists.
    # Resolve via _resolve_claude_settings so a package target still finds
    # monorepo-root `.claude/settings.json`. Gate on the resolved candidate
    # being a file — not unconditional — so standalone package trees with no
    # `.claude/` anywhere stay optional (not "unable to load").
    claude_settings_path = _resolve_claude_settings(repo_root)
    check_claude = claude_settings_path.is_file()
    check_codex = (repo_root / ".codex" / "hooks.json").is_file()
    claude_managed_mode = False
    if check_claude:
        try:
            claude_payload = json.loads(claude_settings_path.read_text())
            claude_managed_mode = (
                isinstance(claude_payload, dict) and claude_payload.get("_managed_by") == CLAUDE_MANAGED_BY
            )
        except (OSError, json.JSONDecodeError):
            claude_managed_mode = False
    hook_spec = contract.get("hooks", {})
    # The codex_enabled opt-out shape rule only binds codex-aware contracts;
    # a legacy contract pre-dating the Codex fields entirely must not fail.
    codex_aware = any(
        "codex_command" in item or "codex_enabled" in item
        for stage, _ in HOOK_STAGES
        for item in hook_spec.get(stage, [])
    )
    for stage, _vscode_stage in HOOK_STAGES:
        for item in hook_spec.get(stage, []):
            # session_start / user_prompt_submit have no tool matcher.
            matcher = item.get("matcher", "")
            # Harnesses may surface MCP tools under different names (e.g.
            # VS Code uses `mcp_workbay-handoff-mcp_*`, Claude Code and Codex
            # use `mcp__workbay-handoff-mcp__*`). Per-harness matchers
            # override the shared `matcher` when present.
            claude_matcher = item.get("claude_matcher", matcher)
            vscode_matcher = item.get("vscode_matcher", matcher)
            codex_matcher = item.get("codex_matcher", matcher)
            claude_command = _render_hook_command(item, "claude_command", repo_root)
            vscode_command = _render_hook_command(item, "vscode_command", repo_root)
            cursor_command = _render_hook_command(item, "cursor_command", repo_root)
            codex_command = _render_hook_command(item, "codex_command", repo_root)
            has_claude_command = isinstance(claude_command, str) and bool(claude_command.strip())
            has_vscode_command = isinstance(vscode_command, str) and bool(vscode_command.strip())
            has_cursor_command = isinstance(cursor_command, str) and bool(cursor_command.strip())
            has_codex_command = isinstance(codex_command, str) and bool(codex_command.strip())
            # Codex opt-out contract: an entry may omit `codex_command` only by
            # declaring `codex_enabled: false` plus a non-empty
            # `unsupported_reason`; silent omission (and the inverse — an
            # opted-out entry that still carries a command) is contract drift.
            # Validated unconditionally: this is a contract-shape rule, not a
            # rendered-config presence check.
            unsupported_reason = item.get("unsupported_reason")
            if not has_codex_command:
                if codex_aware and (
                    item.get("codex_enabled") is not False
                    or not isinstance(unsupported_reason, str)
                    or not unsupported_reason.strip()
                ):
                    errors.append(
                        f"hook `{item['id']}` ({stage}) omits codex_command without "
                        "`codex_enabled: false` + non-empty `unsupported_reason`"
                    )
            elif item.get("codex_enabled") is False:
                errors.append(
                    f"hook `{item['id']}` ({stage}) declares `codex_enabled: false` but still sets codex_command"
                )
            # claude_command has no opt-out analogue: every entry is
            # Claude-delivered, so a missing value is named contract drift
            # rather than an uncaught KeyError (the renderer silently skips such
            # entries — the validator must not).
            if not has_claude_command:
                errors.append(f"hook `{item['id']}` ({stage}) omits claude_command")
            # vscode_command opt-out (symmetric with codex): an entry may omit
            # `vscode_command` only by declaring `vscode_enabled: false` plus a
            # non-empty `unsupported_reason` — e.g. a Claude-only SessionStart
            # bootstrap that VS Code cannot trigger and that runs monorepo-only
            # tooling. Silent omission (and the inverse) is contract drift.
            if not has_vscode_command:
                if (
                    item.get("vscode_enabled") is not False
                    or not isinstance(unsupported_reason, str)
                    or not unsupported_reason.strip()
                ):
                    errors.append(
                        f"hook `{item['id']}` ({stage}) omits vscode_command without "
                        "`vscode_enabled: false` + non-empty `unsupported_reason`"
                    )
            elif item.get("vscode_enabled") is False:
                errors.append(
                    f"hook `{item['id']}` ({stage}) declares `vscode_enabled: false` but still sets vscode_command"
                )
            # cursor_command opt-out, symmetric with vscode/codex. Cursor is not
            # membership-checked (no rendered cursor pairs here), but the
            # contract-shape rule still binds so the opt-out flag is enforced:
            # omit `cursor_command` only with `cursor_enabled: false` + a
            # non-empty `unsupported_reason`, and never combine the opt-out with
            # a command.
            if not has_cursor_command:
                if (
                    item.get("cursor_enabled") is not False
                    or not isinstance(unsupported_reason, str)
                    or not unsupported_reason.strip()
                ):
                    errors.append(
                        f"hook `{item['id']}` ({stage}) omits cursor_command without "
                        "`cursor_enabled: false` + non-empty `unsupported_reason`"
                    )
            elif item.get("cursor_enabled") is False:
                errors.append(
                    f"hook `{item['id']}` ({stage}) declares `cursor_enabled: false` but still sets cursor_command"
                )
            # Check the runner and declared failure mode together. Claude
            # wraps closed guards and runs legacy workflow commands directly.
            fail_mode = item.get("fail_mode")
            claude_expected = claude_command
            if has_claude_command and fail_mode == "closed":
                claude_expected = wrap(claude_command, fail_mode=fail_mode)
            if (
                check_claude
                and not claude_managed_mode
                and has_claude_command
                and (claude_matcher, claude_expected) not in claude_pairs
            ):
                errors.append(f"missing Claude hook `{item['id']}` ({stage})")
            if has_vscode_command and (vscode_matcher, wrap(vscode_command, fail_mode=fail_mode)) not in vscode_pairs:
                errors.append(f"missing VS Code hook `{item['id']}` ({stage})")
            if (
                check_codex
                and has_codex_command
                and (codex_matcher, anchor(wrap(codex_command, fail_mode=fail_mode))) not in codex_pairs
            ):
                errors.append(f"missing Codex hook `{item['id']}` ({stage})")
    if check_claude and claude_managed_mode:
        errors.extend(
            _check_managed_claude_settings(
                contract,
                repo_root=repo_root,
                settings_path=claude_settings_path,
            )
        )
    findings = CheckFindings(errors)
    # Grok plugin hooks live under the gitignored ``.workbay/generated`` tree
    # (materialized by ``make plugins-build``). Their absence is not drift;
    # merge the separate absence channel rather than folding it into errors.
    findings.extend(_check_grok_plugin_hooks(contract, grok_pairs, repo_root=repo_root))
    findings.extend(_check_cursor_plugin_hooks(contract, cursor_pairs, repo_root=repo_root))
    findings.extend(_check_agy_plugin_hooks(contract, agy_pairs, repo_root=repo_root))
    findings.extend(_check_agy_plugin_mcp_config(repo_root=repo_root))
    return findings


def _check_capture_agent_errors_grok_command(contract: dict) -> list[str]:
    """internal: ``capture-agent-errors`` must declare ``grok_command``.

    Grok delivery rides compat-loaded ``.claude/settings.json`` (implementation note); the
    plugin ``hooks.json`` renderer stays PreToolUse-only — this gate checks
    contract completeness only, not rendered Grok PostToolUse output.
    """
    errors: list[str] = []
    for item in (contract.get("hooks") or {}).get("post_tool_use") or []:
        if not isinstance(item, dict):
            continue
        if item.get("id") != "capture-agent-errors":
            continue
        grok_command = item.get("grok_command")
        if not isinstance(grok_command, str) or not grok_command.strip():
            errors.append("capture-agent-errors (post_tool_use) omits grok_command")
        return errors
    errors.append("capture-agent-errors missing from post_tool_use contract")
    return errors


def _check_codex_status_messages(*, repo_root: Path = REPO_ROOT) -> list[str]:
    """Require a non-empty ``statusMessage`` on every Codex command handler.

    Codex renders handlers without ``statusMessage`` as anonymous "Hook 1 /
    Hook 2" entries, so the generated ``.codex/hooks.json`` must label every
    command handler — both flat entries and nested ``PostToolUse[].hooks[]``
    handlers. Skipped when the repo has no Codex hook config.
    """
    codex_path = repo_root / ".codex" / "hooks.json"
    if not codex_path.is_file():
        return []
    errors: list[str] = []
    codex_hooks = json.loads(codex_path.read_text()).get("hooks", {})
    for stage_key, stage_entries in codex_hooks.items():
        if not isinstance(stage_entries, list):
            continue
        for entry in stage_entries:
            nested = entry.get("hooks")
            if stage_key == "PreToolUse" and "command" in entry:
                errors.append("Codex PreToolUse entry is flat; nested hooks are required")
            handlers = nested if isinstance(nested, list) else [entry]
            for handler in handlers:
                command = handler.get("command")
                if not isinstance(command, str):
                    continue
                message = handler.get("statusMessage")
                if not isinstance(message, str) or not message.strip():
                    errors.append(f"Codex hook handler missing statusMessage: {stage_key} `{command}`")
    return errors


def _check_grok_plugin_hooks(
    contract: dict,
    grok_pairs: set[tuple[str, str]],
    *,
    repo_root: Path = REPO_ROOT,
) -> CheckFindings:
    """Assert emitted grok plugin PreToolUse hooks match harness-protocol rows.

    Returns :class:`CheckFindings` so a missing generated ``hooks.json`` is
    reported on ``.absences`` (named relative path) rather than as drift on
    the error list. DIAG: absence is not a contract violation; the generated
    tree is gitignored and only materializes after ``make plugins-build``.

    The absence channel is reserved for *true non-existence*. Anything else
    that merely fails ``is_file()`` — a directory in place, a broken symlink,
    an unstattable path — is drift, because it is not distinguishable from a
    clean unbuilt checkout by exit code otherwise, and ``main`` exits 0 on
    absence.
    """
    hook_spec_rows = (contract.get("hooks") or {}).get("pre_tool_use") or []
    # Mirror the codex_aware posture: a legacy contract that pre-dates the
    # grok fields entirely (e.g. a stale consumer mirror) is skipped rather
    # than hard-failed; the live contract is pinned grok-aware by tests.
    grok_aware = any(isinstance(item, dict) and "grok_command" in item for item in hook_spec_rows)
    if not grok_aware:
        return CheckFindings()
    hooks_path = _candidate_path(repo_root, GROK_PLUGIN_HOOKS_PATH)
    if not hooks_path.is_file():
        # SECD-05 / DIAG: only *true non-existence* is a benign absence.
        # ``is_file()`` is False for three materially different states —
        # nothing there at all; something there that is not a readable
        # regular file (a directory in place, a broken symlink); and a stat
        # that failed outright (EACCES on a parent). Routing all three to the
        # absence channel makes ``main`` soft-exit 0 on states the gate must
        # fail, and leaves this instrument unable to tell "not built yet"
        # from "built wrong" — the very distinction the split exists to draw.
        # ``os.lstat`` rather than ``Path.exists``: the latter swallows
        # OSError into False, and following symlinks would report a broken
        # link as absent.
        named = GROK_PLUGIN_HOOKS_PATH.as_posix()
        try:
            os.lstat(hooks_path)
        except FileNotFoundError:
            # Absence channel only — do not put this on the drift error list.
            return CheckFindings(absences=[named])
        except OSError as exc:
            return CheckFindings([f"unable to stat generated Grok plugin hooks `{named}`: {exc}"])
        return CheckFindings([f"generated Grok plugin hooks `{named}` exists but is not a readable regular file"])

    errors: list[str] = []
    wrap = _load_wrap_guard_command()
    hook_spec = contract.get("hooks", {})
    for item in hook_spec.get("pre_tool_use", []):
        if not isinstance(item, dict):
            continue
        hook_id = item.get("id", "<unknown>")
        grok_command = _render_hook_command(item, "grok_command", repo_root)
        if not isinstance(grok_command, str) or not grok_command.strip():
            # grok_command opt-out, symmetric with vscode/codex/cursor: a
            # pre_tool_use guard may omit `grok_command` only by declaring
            # `grok_enabled: false` plus a non-empty `unsupported_reason` (e.g. a
            # Claude-transcript guard with no grok-side transcript/event). Absent
            # that opt-out, a missing command is contract drift.
            unsupported_reason = item.get("unsupported_reason")
            if not (
                item.get("grok_enabled") is False and isinstance(unsupported_reason, str) and unsupported_reason.strip()
            ):
                errors.append(f"missing grok_command on pre_tool_use guard `{hook_id}`")
            continue
        if item.get("grok_enabled") is False:
            errors.append(f"pre_tool_use guard `{hook_id}` declares `grok_enabled: false` but still sets grok_command")
        matcher = item.get("matcher", "")
        wrapped = wrap(grok_command, fail_mode=item.get("fail_mode"))
        if (matcher, wrapped) not in grok_pairs:
            errors.append(f"missing Grok plugin hook `{hook_id}` (pre_tool_use)")
    return CheckFindings(errors)


def _check_cursor_plugin_hooks(
    contract: dict,
    cursor_pairs: set[tuple[str, str]],
    *,
    repo_root: Path = REPO_ROOT,
) -> CheckFindings:
    """Assert emitted Cursor plugin hooks match harness-protocol rows.

    Cursor plugin ``hooks.json`` lives under the gitignored
    ``.workbay/generated`` tree. Absence is not drift; a present file is
    membership-checked against wrapped ``cursor_command`` values, including
    ``fail_mode: closed`` (implementation note C3).
    """
    hook_spec = contract.get("hooks") or {}
    cursor_aware = any(
        isinstance(item, dict) and "cursor_command" in item
        for stage, _ in HOOK_STAGES
        for item in hook_spec.get(stage) or []
    )
    if not cursor_aware:
        return CheckFindings()
    hooks_path = _candidate_path(repo_root, CURSOR_PLUGIN_HOOKS_PATH)
    if not hooks_path.is_file():
        named = CURSOR_PLUGIN_HOOKS_PATH.as_posix()
        try:
            os.lstat(hooks_path)
        except FileNotFoundError:
            return CheckFindings(absences=[named])
        except OSError as exc:
            return CheckFindings([f"unable to stat generated Cursor plugin hooks `{named}`: {exc}"])
        return CheckFindings([f"generated Cursor plugin hooks `{named}` exists but is not a readable regular file"])

    wrap = _load_wrap_guard_command()
    errors: list[str] = []
    for stage, _ in HOOK_STAGES:
        for item in hook_spec.get(stage) or []:
            if not isinstance(item, dict):
                continue
            cursor_command = _render_hook_command(item, "cursor_command", repo_root)
            if not isinstance(cursor_command, str) or not cursor_command.strip():
                continue
            matcher = item.get("cursor_matcher", item.get("matcher", ""))
            wrapped = wrap(cursor_command, fail_mode=item.get("fail_mode"))
            if (matcher, wrapped) not in cursor_pairs:
                errors.append(f"missing Cursor plugin hook `{item.get('id', '<unknown>')}` ({stage})")
    return CheckFindings(errors)


def _check_agy_plugin_hooks(
    contract: dict,
    agy_pairs: set[tuple[str, str]],
    *,
    repo_root: Path = REPO_ROOT,
) -> CheckFindings:
    """Assert emitted agy plugin ``hooks.json`` matches harness-protocol rows.

    Mirrors ``_check_grok_plugin_hooks`` / ``_check_cursor_plugin_hooks``:
    true non-existence under the gitignored ``.workbay/generated`` tree is
    reported on ``.absences``, while non-regular files or missing rows are
    reported as drift errors.
    """
    hook_spec = contract.get("hooks") or {}
    pre_rows = hook_spec.get("pre_tool_use") or []
    agy_aware = any(isinstance(item, dict) and "agy_command" in item for item in pre_rows)
    if not agy_aware:
        return CheckFindings()
    hooks_path = _candidate_path(repo_root, AGY_PLUGIN_HOOKS_PATH)
    if not hooks_path.is_file():
        named = AGY_PLUGIN_HOOKS_PATH.as_posix()
        try:
            os.lstat(hooks_path)
        except FileNotFoundError:
            return CheckFindings(absences=[named])
        except OSError as exc:
            return CheckFindings([f"unable to stat generated agy plugin hooks `{named}`: {exc}"])
        return CheckFindings([f"generated agy plugin hooks `{named}` exists but is not a readable regular file"])

    errors: list[str] = []
    for item in pre_rows:
        if not isinstance(item, dict):
            continue
        hook_id = item.get("id", "<unknown>")
        agy_command = _render_hook_command(item, "agy_command", repo_root)
        if not isinstance(agy_command, str) or not agy_command.strip():
            unsupported_reason = item.get("unsupported_reason")
            if not (
                item.get("agy_enabled") is False and isinstance(unsupported_reason, str) and unsupported_reason.strip()
            ):
                errors.append(f"missing agy_command on pre_tool_use guard `{hook_id}`")
            continue
        if item.get("agy_enabled") is False:
            errors.append(f"pre_tool_use guard `{hook_id}` declares `agy_enabled: false` but still sets agy_command")
        matcher = item.get("agy_matcher", item.get("matcher", ""))
        if (matcher, agy_command) not in agy_pairs:
            errors.append(f"missing agy plugin hook `{hook_id}` (pre_tool_use)")

    for stage in ("session_start", "user_prompt_submit"):
        for item in hook_spec.get(stage) or []:
            if not isinstance(item, dict) or item.get("agy_enabled") is False:
                continue
            agy_command = _render_hook_command(item, "agy_command", repo_root)
            if not isinstance(agy_command, str) or not agy_command.strip():
                continue
            if ("", agy_command) not in agy_pairs:
                errors.append(f"missing agy plugin hook `{item.get('id', '<unknown>')}` ({stage})")

    return CheckFindings(errors)


def _check_agy_plugin_mcp_config(*, repo_root: Path = REPO_ROOT) -> CheckFindings:
    """Assert emitted agy plugin ``mcp_config.json`` matches ``mcp_servers.yaml``."""
    mcp_manifest_path = _candidate_path(repo_root, Path("config/agent-workflows/mcp_servers.yaml"))
    if not mcp_manifest_path.is_file():
        return CheckFindings()
    manifest = yaml.safe_load(mcp_manifest_path.read_text()) or {}
    if not isinstance(manifest, dict):
        return CheckFindings()
    registration = manifest.get("registration") or {}
    if registration.get("agy") != "plugin":
        return CheckFindings()

    mcp_config_path = _candidate_path(repo_root, AGY_PLUGIN_MCP_CONFIG_PATH)
    if not mcp_config_path.is_file():
        named = AGY_PLUGIN_MCP_CONFIG_PATH.as_posix()
        try:
            os.lstat(mcp_config_path)
        except FileNotFoundError:
            return CheckFindings(absences=[named])
        except OSError as exc:
            return CheckFindings([f"unable to stat generated agy plugin MCP config `{named}`: {exc}"])
        return CheckFindings([f"generated agy plugin MCP config `{named}` exists but is not a readable regular file"])

    payload = json.loads(mcp_config_path.read_text())
    if not isinstance(payload, dict) or not isinstance(payload.get("mcpServers"), dict):
        return CheckFindings(["generated agy plugin mcp_config.json must declare a top-level `mcpServers` mapping"])
    rendered_servers = payload["mcpServers"]
    errors: list[str] = []
    for server in manifest.get("mcp_servers") or []:
        if not isinstance(server, dict):
            continue
        harnesses = server.get("harnesses") or []
        if harnesses and "agy" not in harnesses:
            continue
        name = server.get("name")
        if not isinstance(name, str) or not name:
            continue
        entry = rendered_servers.get(name)
        if not isinstance(entry, dict):
            errors.append(f"missing agy plugin MCP server `{name}` in mcp_config.json")
            continue
        if "type" in entry:
            errors.append(f"agy plugin MCP server `{name}` must omit `type` in mcp_config.json")
        if entry.get("command") != server.get("command") or entry.get("args") != list(server.get("args", [])):
            errors.append(f"agy plugin MCP server `{name}` command/args drifted from mcp_servers.yaml")
    return CheckFindings(errors)


def _check_cold_start(contract: dict, *, repo_root: Path = REPO_ROOT) -> list[str]:
    errors: list[str] = []
    steps = ((contract.get("cold_start") or {}).get("shared_steps")) or []
    if not isinstance(steps, list):
        return ["cold_start.shared_steps must be a list"]
    cache: dict[Path, str] = {}
    for idx, step in enumerate(steps):
        if not isinstance(step, dict):
            errors.append(f"cold_start.shared_steps[{idx}] must be a mapping with id/phrase/references")
            continue
        step_id = step.get("id") or f"<index {idx}>"
        phrase = step.get("phrase")
        references = step.get("references")
        if not isinstance(phrase, str) or not phrase:
            errors.append(f"cold_start: step `{step_id}` missing non-empty `phrase`")
            continue
        if not isinstance(references, list) or not references:
            errors.append(f"cold_start: step `{step_id}` missing non-empty `references`")
            continue
        for reference in references:
            if not isinstance(reference, str) or not reference:
                errors.append(f"cold_start: step `{step_id}` has invalid reference entry")
                continue
            full = repo_root / reference
            if not full.exists():
                errors.append(f"cold_start: reference `{reference}` for step `{step_id}` not found")
                continue
            text = cache.get(full)
            if text is None:
                text = full.read_text()
                cache[full] = text
            if phrase not in text:
                errors.append(f"cold_start: `{reference}` does not contain phrase `{phrase}` for step `{step_id}`")
    return errors


def _check_workspace_settings(*, repo_root: Path = REPO_ROOT) -> list[str]:
    settings_path = repo_root / VSCODE_SETTINGS_PATH.relative_to(REPO_ROOT)
    try:
        payload = json.loads(settings_path.read_text())
    except FileNotFoundError:
        return ["workspace_settings: `.vscode/settings.json` not found"]
    except (OSError, json.JSONDecodeError) as exc:
        return [f"workspace_settings: unable to load `.vscode/settings.json`: {exc}"]

    errors: list[str] = []
    missing = object()
    for key, expected in REQUIRED_VSCODE_SETTINGS.items():
        actual = payload.get(key, missing)
        if actual == expected:
            continue
        actual_repr = "<missing>" if actual is missing else repr(actual)
        errors.append(
            f"workspace_settings: `.vscode/settings.json` must set `{key}` to {expected!r} (found {actual_repr})"
        )
    return errors


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    )


def _fixture_env(repo: Path) -> dict[str, str]:
    env = os.environ.copy()
    src_paths = [repo / FIXTURE_PACKAGE_SRC, repo / FIXTURE_PROTOCOL_SRC]
    pythonpath_parts = [str(path) for path in src_paths]
    existing_pythonpath = env.get("PYTHONPATH", "")
    if existing_pythonpath:
        pythonpath_parts.append(existing_pythonpath)
    env["PYTHONPATH"] = os.pathsep.join(pythonpath_parts)
    env["CLAUDE_PROJECT_DIR"] = str(repo)
    env["WORKBAY_SKIP_ACTIVE_TASK_PROBE"] = "1"
    # Deliberately NOT pinning WORKBAY_HANDOFF_DEFAULT_AGENT here. The fixture's
    # only handoff write — the active-task seed — self-attributes with an
    # explicit actor= at its call site (see _seed_active_task). Attribution via
    # ambient global env was action-at-a-distance: it relied on the var
    # surviving env-copy + uv-run propagation, and made this subprocess one more
    # place that had to remember the pin (the same chore already duplicated
    # across four conftests). The call-site actor is hermetic on its own; do not
    # re-introduce the env pin here.
    return env


def _fixture_python_command(*, packages_root: Path = PACKAGES_ROOT) -> list[str]:
    # The overlay CLI may run in a bootstrap/tool environment without handoff
    # dependencies. Preserve the caller only when it can run fixture children.
    fixture_dependencies = ("fastmcp", "packaging", "pydantic", "tiktoken")
    if sys.executable and all(importlib.util.find_spec(name) is not None for name in fixture_dependencies):
        return [sys.executable]
    uv_bin = shutil.which("uv")
    if uv_bin:
        return [
            uv_bin,
            "run",
            "--project",
            str(packages_root / "mcp-workbay-handoff"),
            "python",
        ]
    return [sys.executable]


def _render_contract_yaml(contract: dict) -> str:
    branch_isolation = contract.get("branch_isolation") or {}
    lines = ["version: 1", "", "branch_isolation:"]

    def _append_string_list(key: str) -> None:
        lines.append(f"  {key}:")
        for value in branch_isolation.get(key, []):
            lines.append(f"    - {value}")

    for key in (
        "protected_branches",
        "code_roots",
        "protected_extensions",
        "root_protected_files",
    ):
        _append_string_list(key)

    lines.append("  first_edit_protected_surfaces:")
    for entry in branch_isolation.get("first_edit_protected_surfaces", []):
        lines.append(f"    - pattern: {entry['pattern']!r}")
        lines.append(f"      reason: {entry['reason']!r}")

    lines.append("  permitted_main_surfaces:")
    for entry in branch_isolation.get("permitted_main_surfaces", []):
        lines.append(f"    - pattern: {entry['pattern']!r}")
        lines.append(f"      reason: {entry['reason']!r}")

    lines.append("  enforcers:")
    for entry in branch_isolation.get("enforcers", []):
        lines.append(f"    - path: {entry['path']}")
        lines.append(f"      harness: {entry['harness']}")

    return "\n".join(lines) + "\n"


def _build_guard_fixture(
    contract: dict, *, repo_root: Path, packages_root: Path = PACKAGES_ROOT
) -> tuple[tempfile.TemporaryDirectory[str], Path]:
    tmpdir = tempfile.TemporaryDirectory(prefix="check-harness-sync-")
    repo = Path(tmpdir.name) / "repo"
    repo.mkdir()

    for relative in FIXTURE_COPY_FILES:
        source = _candidate_path(repo_root, relative)
        destination = repo / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        if destination.suffix == ".sh":
            destination.chmod(0o755)

    package_src = repo / FIXTURE_PACKAGE_SRC
    package_src.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(packages_root / "mcp-workbay-handoff" / "src", package_src)

    protocol_src = repo / FIXTURE_PROTOCOL_SRC
    protocol_src.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(packages_root / "workbay-protocol" / "src", protocol_src)

    contract_path = repo / CONTRACT_RELATIVE
    contract_path.parent.mkdir(parents=True, exist_ok=True)
    contract_path.write_text(_render_contract_yaml(contract), encoding="utf-8")

    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "init")
    return tmpdir, repo


def _run_python_hook(
    script: Path,
    payload: dict,
    *,
    cwd: Path,
    env: dict[str, str],
    packages_root: Path = PACKAGES_ROOT,
) -> tuple[int, dict | None, str]:
    proc = subprocess.run(
        [*_fixture_python_command(packages_root=packages_root), str(script)],
        cwd=cwd,
        env=env,
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        timeout=10,
    )
    stdout_json = json.loads(proc.stdout) if proc.stdout.strip() else None
    return proc.returncode, stdout_json, proc.stderr


def _run_shell_hook(script: Path, payload: dict, *, cwd: Path, env: dict[str, str]) -> tuple[int, dict | None, str]:
    proc = subprocess.run(
        [str(script)],
        cwd=cwd,
        env=env,
        input=json.dumps(payload),
        capture_output=True,
        text=True,
        timeout=10,
    )
    stdout_json = json.loads(proc.stdout) if proc.stdout.strip() else None
    return proc.returncode, stdout_json, proc.stderr


def _main_guard_paths(contract: dict) -> tuple[str, str]:
    spec = contract.get("branch_isolation")
    if not isinstance(spec, dict):
        raise ValueError("branch_isolation must be a mapping")
    enforcers = spec.get("enforcers") or []
    if not isinstance(enforcers, list):
        raise ValueError("branch_isolation.enforcers must be a list")

    vscode_path = next(
        (
            item.get("path")
            for item in enforcers
            if isinstance(item, dict) and item.get("harness") == "vscode" and isinstance(item.get("path"), str)
        ),
        None,
    )
    claude_path = next(
        (
            item.get("path")
            for item in enforcers
            if isinstance(item, dict) and item.get("harness") == "claude" and isinstance(item.get("path"), str)
        ),
        None,
    )
    if not isinstance(vscode_path, str) or not isinstance(claude_path, str):
        raise ValueError("branch_isolation.enforcers must include vscode and claude guard paths")
    return vscode_path, claude_path


def _first_protected_extension(spec: dict) -> str:
    extensions = spec.get("protected_extensions") or []
    if not isinstance(extensions, list) or not extensions:
        raise ValueError("branch_isolation.protected_extensions must be a non-empty list")
    extension = extensions[0]
    if not isinstance(extension, str) or not extension.startswith("."):
        raise ValueError("branch_isolation.protected_extensions entries must be dot-prefixed strings")
    return extension


def _path_for_code_root(code_root: str, extension: str) -> Path:
    return Path(code_root.rstrip("/")) / f"fixture{extension}"


def _ensure_parent(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)


def _validate_surface_patterns(spec: dict, *, key: str, sample_paths: tuple[str, ...]) -> list[str]:
    errors: list[str] = []
    entries = spec.get(key) or []
    if not isinstance(entries, list) or not entries:
        return [f"branch_isolation.{key} must be a non-empty list"]

    for idx, entry in enumerate(entries):
        if not isinstance(entry, dict):
            errors.append(f"branch_isolation.{key}[{idx}] must be a mapping")
            continue
        pattern = entry.get("pattern")
        reason = entry.get("reason")
        if not isinstance(pattern, str) or not pattern:
            errors.append(f"branch_isolation.{key}[{idx}] missing non-empty `pattern`")
            continue
        if not isinstance(reason, str) or not reason:
            errors.append(f"branch_isolation.{key}[{idx}] missing non-empty `reason`")
        try:
            for sample in sample_paths:
                Path(sample).match(pattern)
        except (re.error, ValueError) as exc:
            errors.append(f"branch_isolation.{key}[{idx}] has invalid glob `{pattern}`: {exc}")
    return errors


def _pattern_targets_planning_surface(pattern: str) -> bool:
    if pattern.startswith("docs/tasks/archive/") or pattern == "docs/tasks/archive/**":
        return False
    return any(
        pattern.startswith(prefix)
        for prefix in (
            "docs/tasks/",
            "docs/assessments/",
            "docs/scopes/",
            "docs/epics/",
            "docs/specs/",
            "docs/adrs/",
            "packages/*/docs/tasks/",
            "packages/*/docs/assessments/",
            "packages/*/docs/specs/",
            "packages/*/docs/epics/",
            "packages/*/docs/adrs/",
        )
    )


def _check_branch_isolation(
    contract: dict, *, repo_root: Path = REPO_ROOT, packages_root: Path = PACKAGES_ROOT
) -> list[str]:
    errors: list[str] = []
    spec = contract.get("branch_isolation")
    if not isinstance(spec, dict):
        return ["branch_isolation must be a mapping"]
    protected_branches = spec.get("protected_branches") or []
    code_roots = spec.get("code_roots") or []
    root_protected_files = spec.get("root_protected_files") or []
    enforcers = spec.get("enforcers") or []
    if not isinstance(enforcers, list) or not enforcers:
        return ["branch_isolation.enforcers must be a non-empty list"]
    errors.extend(
        _validate_surface_patterns(
            spec,
            key="first_edit_protected_surfaces",
            sample_paths=(
                "docs/tasks/17.0/sample.md",
                "docs/assessments/sample.md",
                "docs/specs/sample.md",
                "packages/foo/docs/tasks/sample.md",
            ),
        )
    )
    errors.extend(
        _validate_surface_patterns(
            spec,
            key="permitted_main_surfaces",
            sample_paths=(
                "CLAUDE.md",
                ".github/copilot-instructions.md",
                "docs/workbay/contracts/harness-protocol.yaml",
            ),
        )
    )
    first_edit_patterns = {
        entry.get("pattern")
        for entry in (spec.get("first_edit_protected_surfaces") or [])
        if isinstance(entry, dict) and isinstance(entry.get("pattern"), str)
    }
    legacy_patterns = {
        entry.get("pattern")
        for entry in (spec.get("protected_main_surfaces") or [])
        if isinstance(entry, dict) and isinstance(entry.get("pattern"), str)
    }
    if legacy_patterns and legacy_patterns != first_edit_patterns:
        errors.append(
            "branch_isolation.protected_main_surfaces must match "
            "first_edit_protected_surfaces until the legacy key is removed"
        )
    for pattern in REQUIRED_FIRST_EDIT_PATTERNS:
        if pattern not in first_edit_patterns:
            errors.append(
                f"branch_isolation.first_edit_protected_surfaces is missing required planning pattern `{pattern}`"
            )
    for idx, entry in enumerate(spec.get("permitted_main_surfaces") or []):
        if not isinstance(entry, dict):
            continue
        pattern = entry.get("pattern")
        if isinstance(pattern, str) and _pattern_targets_planning_surface(pattern):
            errors.append(
                f"branch_isolation.permitted_main_surfaces must not include planning pattern `{pattern}` (entry {idx})"
            )
    claude_payload: dict | None = None
    # Same resolution as _check_hooks / _load_hook_pairs (REF-26). Gate on the
    # resolved candidate being a file so a standalone package tree with no
    # `.claude/` anywhere skips this block rather than hard-failing.
    claude_settings_path = _resolve_claude_settings(repo_root)
    if claude_settings_path.is_file():
        try:
            claude_payload = json.loads(claude_settings_path.read_text())
        except (OSError, json.JSONDecodeError) as exc:
            errors.append(f"branch_isolation: unable to load `.claude/settings.json`: {exc}")
            return errors
    try:
        vscode_guard_config = _candidate_path(repo_root, Path(".github/hooks/terminal-guard.json"))
        vscode_payload = json.loads(vscode_guard_config.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        errors.append(f"branch_isolation: unable to load `.github/hooks/terminal-guard.json`: {exc}")
        return errors
    main_guard = next(
        (row for row in contract.get("hooks", {}).get("pre_tool_use", []) if row.get("id") == "main-branch"),
        {},
    )
    claude_command = _render_hook_command(main_guard, "claude_command", repo_root)
    fail_mode = main_guard.get("fail_mode")
    wrap = _load_wrap_guard_command()
    if claude_payload is not None:
        expected_claude_main_guard = claude_command or 'bash "$CLAUDE_PROJECT_DIR/scripts/hooks/guard-main-branch.sh"'
        if fail_mode == "closed":
            expected_claude_main_guard = wrap(expected_claude_main_guard, fail_mode=fail_mode)
        claude_main_guard_entry = next(
            (
                entry
                for entry in claude_payload.get("hooks", {}).get("PreToolUse", [])
                if any(
                    isinstance(hook, dict) and hook.get("command") == expected_claude_main_guard
                    for hook in entry.get("hooks", [])
                )
            ),
            None,
        )
        if claude_main_guard_entry is None:
            errors.append("branch_isolation: Claude PreToolUse missing `guard-main-branch.sh` entry")
        elif claude_main_guard_entry.get("matcher") != EDIT_TOOL_MATCHER:
            errors.append(f"branch_isolation: Claude `guard-main-branch.sh` entry must scope to `{EDIT_TOOL_MATCHER}`")
    expected_vscode_main_guard = wrap("python3 .github/hooks/guard-main-branch.py", fail_mode=fail_mode)
    main_guard_entry = next(
        (
            entry
            for entry in vscode_payload.get("hooks", {}).get("PreToolUse", [])
            if entry.get("command") == expected_vscode_main_guard
        ),
        None,
    )
    if main_guard_entry is None:
        errors.append("branch_isolation: VS Code PreToolUse missing `guard-main-branch.py` entry")
    elif main_guard_entry.get("matcher") != EDIT_TOOL_MATCHER:
        errors.append(f"branch_isolation: VS Code `guard-main-branch.py` entry must scope to `{EDIT_TOOL_MATCHER}`")
    helper_path = _candidate_path(repo_root, Path("scripts/hooks/_harness_protocol.py"))
    if not helper_path.exists():
        return ["branch_isolation: shared contract loader `scripts/hooks/_harness_protocol.py` not found"]
    for idx, enforcer in enumerate(enforcers):
        if not isinstance(enforcer, dict):
            errors.append(f"branch_isolation.enforcers[{idx}] must be a mapping with a `path`")
            continue
        path = enforcer.get("path")
        harness = enforcer.get("harness") or "?"
        if not isinstance(path, str) or not path:
            errors.append(f"branch_isolation.enforcers[{idx}] missing non-empty `path`")
            continue
        full = _candidate_path(repo_root, Path(path))
        if not full.exists():
            errors.append(f"branch_isolation: enforcer `{path}` ({harness}) not found")
            continue
        text = full.read_text()
        # internal delegation: if the enforcer delegates to a companion
        # inline Python file, include that file's text when checking for
        # policy-loading evidence.
        companion_dir = full.parent
        for companion_name in ("_guard_main_branch_inline.py",):
            companion = companion_dir / companion_name
            if companion.exists() and companion_name in text:
                text += "\n" + companion.read_text()
        for branch in protected_branches:
            if not isinstance(branch, str):
                errors.append("branch_isolation: protected_branches entries must be strings")
                continue
            if branch not in text:
                errors.append(f"branch_isolation: `{path}` ({harness}) does not reference protected branch `{branch}`")
        if "_harness_protocol" not in text or "load_branch_isolation_policy" not in text:
            errors.append(
                f"branch_isolation: `{path}` ({harness}) does not load policy from `scripts/hooks/_harness_protocol.py`"
            )

    if errors:
        return errors

    try:
        vscode_path, claude_path = _main_guard_paths(contract)
        extension = _first_protected_extension(spec)
    except ValueError as exc:
        return [f"branch_isolation: {exc}"]

    tmpdir, fixture_repo = _build_guard_fixture(contract, repo_root=repo_root, packages_root=packages_root)
    try:
        env = _fixture_env(fixture_repo)
        vscode_guard = fixture_repo / vscode_path
        claude_guard = fixture_repo / claude_path

        for root in code_roots:
            if not isinstance(root, str) or not root:
                errors.append("branch_isolation: code_roots entries must be non-empty strings")
                continue
            rel_path = _path_for_code_root(root, extension)
            absolute_path = fixture_repo / rel_path
            _ensure_parent(absolute_path)

            _, output, stderr = _run_python_hook(
                vscode_guard,
                {
                    "toolName": "create_file",
                    "toolInput": {"filePath": str(absolute_path)},
                },
                cwd=fixture_repo,
                env=env,
                packages_root=packages_root,
            )
            if output is None or output["hookSpecificOutput"]["permissionDecision"] != "block":
                errors.append(f"branch_isolation: VS Code guard did not block code_root `{root}`")

            shell_code, _, shell_stderr = _run_shell_hook(
                claude_guard,
                {"tool_input": {"file_path": str(absolute_path)}},
                cwd=fixture_repo,
                env=env,
            )
            if shell_code != 2 or "BLOCKED" not in shell_stderr:
                errors.append(f"branch_isolation: Claude guard did not block code_root `{root}`")

        for root_file in root_protected_files:
            if not isinstance(root_file, str) or not root_file:
                errors.append("branch_isolation: root_protected_files entries must be non-empty strings")
                continue
            absolute_path = fixture_repo / root_file
            _ensure_parent(absolute_path)
            _, output, _ = _run_python_hook(
                vscode_guard,
                {
                    "toolName": "replace_string_in_file",
                    "toolInput": {"filePath": str(absolute_path)},
                },
                cwd=fixture_repo,
                env=env,
                packages_root=packages_root,
            )
            if output is None or output["hookSpecificOutput"]["permissionDecision"] != "block":
                errors.append(f"branch_isolation: VS Code guard did not block root protected file `{root_file}`")

            shell_code, _, shell_stderr = _run_shell_hook(
                claude_guard,
                {"tool_input": {"file_path": str(absolute_path)}},
                cwd=fixture_repo,
                env=env,
            )
            if shell_code != 2 or "BLOCKED" not in shell_stderr:
                errors.append(f"branch_isolation: Claude guard did not block root protected file `{root_file}`")

        planning_path = fixture_repo / "docs" / "tasks" / "12.0" / "fixture-task-plan.md"
        _ensure_parent(planning_path)
        _, output, _ = _run_python_hook(
            vscode_guard,
            {"toolName": "create_file", "toolInput": {"filePath": str(planning_path)}},
            cwd=fixture_repo,
            env=env,
            packages_root=packages_root,
        )
        if output is None or output["hookSpecificOutput"]["permissionDecision"] != "block":
            errors.append("branch_isolation: VS Code guard did not block protected planning docs on main")

        shell_code, _, shell_stderr = _run_shell_hook(
            claude_guard,
            {"tool_input": {"file_path": str(planning_path)}},
            cwd=fixture_repo,
            env=env,
        )
        if shell_code != 2 or "BLOCKED" not in shell_stderr:
            errors.append("branch_isolation: Claude guard did not block protected planning docs on main")

        allowed_path = fixture_repo / "CLAUDE.md"
        _ensure_parent(allowed_path)
        _, output, _ = _run_python_hook(
            vscode_guard,
            {"toolName": "create_file", "toolInput": {"filePath": str(allowed_path)}},
            cwd=fixture_repo,
            env=env,
            packages_root=packages_root,
        )
        if output is not None:
            errors.append("branch_isolation: VS Code guard blocked allow-listed operator doc `CLAUDE.md`")

        shell_code, _, _ = _run_shell_hook(
            claude_guard,
            {"tool_input": {"file_path": str(allowed_path)}},
            cwd=fixture_repo,
            env=env,
        )
        if shell_code != 0:
            errors.append("branch_isolation: Claude guard blocked allow-listed operator doc `CLAUDE.md`")

        dirty_code_path = fixture_repo / _path_for_code_root(code_roots[0], extension)
        _ensure_parent(dirty_code_path)
        dirty_code_path.write_text("print('dirty main')\n", encoding="utf-8")
        _, output, _ = _run_python_hook(
            vscode_guard,
            {"toolName": "create_file", "toolInput": {"filePath": str(allowed_path)}},
            cwd=fixture_repo,
            env=env,
            packages_root=packages_root,
        )
        if output is not None:
            errors.append(
                "branch_isolation: VS Code guard blocked allow-listed operator doc when unrelated protected paths were dirty on main"
            )

        shell_code, _, shell_stderr = _run_shell_hook(
            claude_guard,
            {"tool_input": {"file_path": str(allowed_path)}},
            cwd=fixture_repo,
            env=env,
        )
        if shell_code != 0:
            errors.append(
                "branch_isolation: Claude guard blocked allow-listed operator doc when unrelated protected paths were dirty on main"
            )

        contract_path = fixture_repo / CONTRACT_RELATIVE
        contract_backup = fixture_repo / CONTRACT_RELATIVE.with_suffix(".yaml.bak")
        contract_path.rename(contract_backup)
        missing_target = fixture_repo / "scripts" / f"missing{extension}"
        _ensure_parent(missing_target)
        _, output, _ = _run_python_hook(
            vscode_guard,
            {"toolName": "create_file", "toolInput": {"filePath": str(missing_target)}},
            cwd=fixture_repo,
            env=env,
            packages_root=packages_root,
        )
        if output is None or output["hookSpecificOutput"]["permissionDecision"] != "block":
            errors.append("branch_isolation: VS Code guard did not block when harness-protocol.yaml was missing")
        elif "HarnessContractMissingError" not in output["hookSpecificOutput"]["permissionDecisionReason"]:
            errors.append("branch_isolation: VS Code guard missing named HarnessContractMissingError reason")

        shell_code, _, shell_stderr = _run_shell_hook(
            claude_guard,
            {"tool_input": {"file_path": str(missing_target)}},
            cwd=fixture_repo,
            env=env,
        )
        if shell_code != 2:
            errors.append("branch_isolation: Claude guard did not block when harness-protocol.yaml was missing")
        elif "HarnessContractMissingError" not in shell_stderr:
            errors.append("branch_isolation: Claude guard missing named HarnessContractMissingError stderr")
        contract_backup.rename(contract_path)
    finally:
        tmpdir.cleanup()
    return errors


def _seed_active_task(
    repo: Path,
    *,
    task_ref: str,
    branch: str,
    target_worktree_path: Path,
    packages_root: Path = PACKAGES_ROOT,
) -> None:
    env = _fixture_env(repo)
    proc = subprocess.run(
        [
            *_fixture_python_command(packages_root=packages_root),
            "-c",
            (
                "import json; "
                "from pathlib import Path; "
                "from workbay_handoff_mcp import RuntimeConfig, configure_runtime, get_handoff_state, set_handoff_state; "
                # Exercise resolved identity without relying on cold import speed
                # on shared CI workers. The contract separately bounds cold probes.
                f"configure_runtime(RuntimeConfig.for_repo(Path({str(repo)!r}))); "
                "identity = get_handoff_state(sections='identity'); "
                "parsed = json.loads(identity) if isinstance(identity, str) else identity; "
                "data = parsed.get('data') if isinstance(parsed, dict) else None; "
                "active = data.get('active') if isinstance(data, dict) else None; "
                "expected_revision = active.get('revision') if isinstance(active, dict) else None; "
                f"set_handoff_state(task_ref={task_ref!r}, objective='fixture', status='in_progress', "
                f"target_branch={branch!r}, target_worktree_path={str(target_worktree_path)!r}, "
                "expected_revision=expected_revision, "
                f"actor={{'agent': {_FIXTURE_WRITE_AGENT!r}}})"
            ),
        ],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"failed to seed active task fixture: stdout={proc.stdout.strip()!r} stderr={proc.stderr.strip()!r}"
        )


def _create_worktree(repo: Path, *, branch: str, suffix: str) -> Path:
    worktree_path = repo.parent / f"repo-{suffix}"
    _git(repo, "branch", branch, "main")
    _git(repo, "worktree", "add", str(worktree_path), branch)
    return worktree_path


def _check_worktree_drift(
    contract: dict, *, repo_root: Path = REPO_ROOT, packages_root: Path = PACKAGES_ROOT
) -> list[str]:
    errors: list[str] = []
    tmpdir, fixture_repo = _build_guard_fixture(contract, repo_root=repo_root, packages_root=packages_root)
    try:
        env = _fixture_env(fixture_repo)
        feature_worktree = _create_worktree(fixture_repo, branch="feature/e17-8", suffix="feature")
        feature_guard = feature_worktree / ".github" / "hooks" / "guard-worktree-drift.py"
        _seed_active_task(
            fixture_repo,
            task_ref="internal",
            branch="feature/e17-8",
            target_worktree_path=feature_worktree,
            packages_root=packages_root,
        )

        blocked_path = fixture_repo / "scripts" / "check.py"
        _ensure_parent(blocked_path)
        code, output, stderr = _run_python_hook(
            feature_guard,
            {"toolName": "create_file", "toolInput": {"filePath": str(blocked_path)}},
            cwd=feature_worktree,
            env=env,
            packages_root=packages_root,
        )
        if output is None or output["hookSpecificOutput"]["permissionDecision"] != "block":
            errors.append(
                "worktree_drift: drift hook did not block a main-worktree code edit "
                f"(exit={code}, stderr={stderr.strip()!r}, output={output!r})"
            )
        elif "WorkspaceRootDriftError" not in output["hookSpecificOutput"]["permissionDecisionReason"]:
            errors.append("worktree_drift: block reason did not name WorkspaceRootDriftError")

        allowed_path = fixture_repo / "CLAUDE.md"
        _ensure_parent(allowed_path)
        _, output, _ = _run_python_hook(
            feature_guard,
            {"toolName": "create_file", "toolInput": {"filePath": str(allowed_path)}},
            cwd=feature_worktree,
            env=env,
            packages_root=packages_root,
        )
        if output is not None:
            errors.append("worktree_drift: drift hook blocked an allow-listed operator doc")

        maint_worktree = _create_worktree(
            fixture_repo,
            branch="feature/maint-dashboard",
            suffix="maint",
        )
        maint_guard = maint_worktree / ".github" / "hooks" / "guard-worktree-drift.py"
        _seed_active_task(
            fixture_repo,
            task_ref="MAINT-dashboard",
            branch="feature/maint-dashboard",
            target_worktree_path=maint_worktree,
        )
        _, output, _ = _run_python_hook(
            maint_guard,
            {"toolName": "create_file", "toolInput": {"filePath": str(blocked_path)}},
            cwd=maint_worktree,
            env=env,
            packages_root=packages_root,
        )
        if output is not None:
            errors.append("worktree_drift: drift hook did not honor the MAINT-* bypass")

        env_bypass = env | {"ALT_ALLOW_WORKTREE_DRIFT": "1"}
        _, output, _ = _run_python_hook(
            feature_guard,
            {"toolName": "create_file", "toolInput": {"filePath": str(blocked_path)}},
            cwd=feature_worktree,
            env=env_bypass,
            packages_root=packages_root,
        )
        if output is not None:
            errors.append("worktree_drift: drift hook did not honor ALT_ALLOW_WORKTREE_DRIFT=1")
    finally:
        tmpdir.cleanup()
    return errors


def _check_python_api_surface(contract: dict, *, packages_root: Path = PACKAGES_ROOT) -> list[str]:
    exports_path = packages_root / "mcp-workbay-handoff" / "src" / "workbay_handoff_mcp" / "__init__.py"
    exports = _load_python_exports(exports_path)
    required = set(contract.get("python_api_fallback", {}).get("required_exports", []))
    missing = sorted(required - exports)
    return [f"missing workbay_handoff_mcp export `{name}`" for name in missing]


def _check_compaction_contract(contract: dict) -> list[str]:
    compaction = contract.get("compaction")
    if not isinstance(compaction, dict):
        return ["compaction must be a mapping"]

    errors: list[str] = []

    advisory_field = compaction.get("advisory_field")
    if advisory_field != "compaction_recommended":
        errors.append("compaction.advisory_field must be `compaction_recommended`")

    for key in ("threshold_tokens", "threshold_chars"):
        value = compaction.get(key)
        if not isinstance(value, int) or value <= 0:
            errors.append(f"compaction.{key} must be a positive integer")

    if compaction.get("unknown_harness") != "warn_and_skip":
        errors.append("compaction.unknown_harness must be `warn_and_skip`")

    transcript_discovery = compaction.get("transcript_discovery")
    if not isinstance(transcript_discovery, dict):
        errors.append("compaction.transcript_discovery must be a mapping")
        return errors

    expected_harnesses = {"agy-cli", "claude-code", "codex", "grok", "vscode"}
    actual_harnesses = set(transcript_discovery)
    if actual_harnesses != expected_harnesses:
        errors.append(
            "compaction.transcript_discovery must define exactly `agy-cli`, `claude-code`, `codex`, `grok`, and `vscode`"
        )

    for harness in sorted(expected_harnesses & actual_harnesses):
        rule = transcript_discovery.get(harness)
        if not isinstance(rule, dict):
            errors.append(f"compaction.transcript_discovery.{harness} must be a mapping")
            continue
        for key in ("env_var", "fallback_glob"):
            value = rule.get(key)
            if not isinstance(value, str) or not value.strip():
                errors.append(f"compaction.transcript_discovery.{harness}.{key} must be a non-empty string")

    return errors


def _check_state_machine_registry_projections(*, repo_root: Path = REPO_ROOT) -> list[str]:
    effective = repo_root / ".workbay/generated/plugins/workbay-system/effective"
    has_projection = False
    for directory in effective.glob("*/config"):
        path = directory / "state_machine_registry.projected.json"
        try:
            # A dangling projection still needs verification.
            path.lstat()
        except (FileNotFoundError, NotADirectoryError):
            continue
        except OSError as exc:
            return [f"could not inspect state-machine registry projection {path} ({exc})"]
        has_projection = True
        break

    try:
        # Standalone workbay-system consumers may run without bootstrap.
        if not has_projection and not effective.is_dir():
            return []

        from workbay_bootstrap.harnesses import state_machine_registry_harness_dirs
        from workbay_bootstrap.state_machine_projection import (
            resolve_authoritative_registry,
            verify_registry_projections,
        )

        if not has_projection and resolve_authoritative_registry(repo_root) is None:
            return []
        report = verify_registry_projections(repo_root, state_machine_registry_harness_dirs(repo_root))
    except (ImportError, OSError, ValueError) as exc:
        return [f"could not verify state-machine registry projections ({exc})"]

    errors: list[str] = []
    if has_projection and report["source_registry_sha256"] is None:
        errors.append("state-machine registry projections have no authoritative registry")
    errors.extend(f"missing state-machine registry projection for {key}" for key in report["missing"])
    errors.extend(f"drifted state-machine registry projection for {key}" for key in report["drifted"])
    return errors


def _check_explicit_review_routing_projections(*, repo_root: Path = REPO_ROOT) -> list[str]:
    effective = repo_root / ".workbay/generated/plugins/workbay-system/effective"
    has_projection = True
    try:
        # Standalone workbay-system consumers may run without a bootstrap tree.
        # Once the tree exists, verify all harnesses even after total deletion.
        if not effective.is_dir():
            return []

        from workbay_bootstrap.explicit_review_projection import (
            PROJECTED_EXPLICIT_REVIEW_RELPATH,
            verify_explicit_review_projections,
        )
        from workbay_bootstrap.harnesses import GROK_PLUGIN_DEST, state_machine_registry_harness_dirs

        harness_dirs = state_machine_registry_harness_dirs(repo_root)
        paths = [directory / PROJECTED_EXPLICIT_REVIEW_RELPATH for directory in harness_dirs.values()]
        paths.append(repo_root / GROK_PLUGIN_DEST / PROJECTED_EXPLICIT_REVIEW_RELPATH)
        has_projection = any(path.is_symlink() or path.exists() for path in paths)
        report = verify_explicit_review_projections(repo_root, harness_dirs)
    except (ImportError, OSError, ValueError) as exc:
        if isinstance(exc, ModuleNotFoundError) and exc.name == "workbay_orchestrator_mcp" and not has_projection:
            return []
        return [f"could not verify explicit review routing projections ({exc})"]

    return [
        f"{status} explicit review routing projection for {key}"
        for status in ("missing", "drifted")
        for key in report[status]
    ]


def run_checks(
    contract: dict,
    *,
    check_api_surface: bool = False,
    repo_root: Path = REPO_ROOT,
    packages_root: Path = PACKAGES_ROOT,
) -> CheckFindings:
    errors = CheckFindings()
    errors.extend(_load_guard_wrap_module().pre_tool_use_fail_mode_errors(contract.get("hooks") or {}))
    errors.extend(_check_hooks(contract, repo_root=repo_root))
    # internal: real-contract completeness gate. Lives here (not in
    # _check_hooks) so fixture/legacy contracts passed to _check_hooks by
    # tests are not forced to carry the capture-agent-errors entry.
    errors.extend(_check_capture_agent_errors_grok_command(contract))
    errors.extend(_check_codex_status_messages(repo_root=repo_root))
    errors.extend(_check_cold_start(contract, repo_root=repo_root))
    errors.extend(_check_compaction_contract(contract))
    errors.extend(_check_workspace_settings(repo_root=repo_root))
    errors.extend(_check_state_machine_registry_projections(repo_root=repo_root))
    errors.extend(_check_explicit_review_routing_projections(repo_root=repo_root))
    errors.extend(_check_branch_isolation(contract, repo_root=repo_root, packages_root=packages_root))
    errors.extend(_check_worktree_drift(contract, repo_root=repo_root, packages_root=packages_root))
    if check_api_surface:
        errors.extend(_check_python_api_surface(contract, packages_root=packages_root))
    return errors


def main(argv: list[str]) -> int:
    from workbay_system.overlay_tooling._paths import parse_overlay_tooling_argv

    try:
        ctx, remaining = parse_overlay_tooling_argv(argv)
    except ValueError as exc:
        print(f"check-harness-sync: infrastructure error: {exc}", file=sys.stderr)
        return 1

    check_api_surface = "--check-api-surface" in remaining
    if _YAML_IMPORT_ERROR is not None:
        print(
            "check-harness-sync: infrastructure error: PyYAML is required to load harness contracts",
            file=sys.stderr,
        )
        return 1
    try:
        contract = _load_contract(repo_root=ctx.target_root)
        errors = run_checks(
            contract,
            check_api_surface=check_api_surface,
            repo_root=ctx.target_root,
            packages_root=ctx.packages_root,
        )
        if errors:
            print("check-harness-sync: FAILED", file=sys.stderr)
            for error in errors:
                print(f"  - {error}", file=sys.stderr)
            return 1
        # Absence is not drift (DIAG). Report named missing generated surfaces
        # as a soft note; exit 0 so a clean checkout without plugins-build is
        # not a false-positive harness failure.
        if errors.absences:
            print(f"check-harness-sync: OK (absent generated surfaces skipped: {', '.join(errors.absences)})")
            return 0
        print(_format_success_message())
        return 0
    except (OverlayResolverError, ValueError, yaml.YAMLError) as exc:
        print(f"check-harness-sync: infrastructure error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
