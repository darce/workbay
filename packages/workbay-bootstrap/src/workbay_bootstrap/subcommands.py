"""Post-install subcommands: status / doctor / update / repair.

Each subcommand is a small library function with a clear contract:

- ``status(target)`` returns a human-readable summary of the overlay manifest.
- ``doctor(target, mcp_servers=None)`` returns a list of drift findings.
- ``update(target, remote_ref, ...)`` (future slice) re-runs install at a new ref.
- ``repair(target, ..., force_dirty)`` (future slice) rewrites drifted overlays.

The CLI in ``workbay_bootstrap.cli`` is a thin argparse wrapper over these.
"""

from __future__ import annotations

import importlib.util
import inspect
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tomllib
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum
from importlib import metadata as importlib_metadata
from pathlib import Path
from typing import Any, Literal, Mapping

import yaml
from workbay_protocol import LEGACY_WORKBAY_OVERLAY_MANIFEST_NAME, RUNTIME_ROOT_DIRNAME
from workbay_protocol.bootstrap_ledger_view import InvalidHostReceipt, InvalidLedgerShape, load_ledger_view
from workbay_protocol.embedding_policy import (
    OPERATOR_POLICY_FIELD,
    EmbeddingPolicyError,
    EmbeddingPolicyRead,
    load_embeddings_policy,
    require_readable_policy,
)

from workbay_bootstrap._mcp_pins import DEFAULT_MCP_SERVERS, MCP_REGISTRATION
from workbay_bootstrap.embedding_backfill_doctor import (
    _doctor_embedding_backfill_gap,
)
from workbay_bootstrap.explicit_review_projection import (
    NATIVE_GROK_PROJECTION_KEY,
    PROJECTED_EXPLICIT_REVIEW_RELPATH,
    project_explicit_review_to_harnesses,
    verify_explicit_review_projections,
)
from workbay_bootstrap.harnesses import (
    AGY_PLUGINS_POINTER_PATH,
    CURSOR_COMMANDS_DEST,
    CURSOR_HOOKS_PATH,
    CURSOR_SKILLS_DEST,
    LEGACY_CODEX_PLUGIN_SELECTOR,
    agy_activation_receipt,
    agy_plugin_surface_problems,
    cursor_native_surface_problems,
    explicit_review_harness_dirs,
    plugin_activation_row,
    state_machine_registry_harness_dirs,
    write_plugin_activation,
)
from workbay_bootstrap.install import (
    _CODEBASE_GRAPH_FLAG,
    _MCP_SERVER_SPECS_KEY,
    BOOTSTRAP_MANIFEST_NAME,
    CLAUDE_MARKETPLACE_PATH,
    CLONE_RELPATH,
    CLONE_SUBDIR,
    CODEX_CONFIG_PATH,
    CODEX_MARKETPLACE_PATH,
    GENERATOR_MANIFEST,
    GENERATOR_SCRIPT,
    GENERATOR_SKILLS_SOURCE,
    GROK_PLUGIN_DEST,
    LEDGER_POLICY_KEYS,
    PLUGIN_GENERATED_ROOT,
    PLUGIN_MARKETPLACE_NAME,
    PLUGIN_NAME,
    PLUGIN_OVERRIDE_LOCK,
    PLUGIN_OVERRIDE_MANIFEST,
    PLUGIN_OVERRIDE_ROOT,
    RULES_DIR,
    SCHEMA_VERSION,
    SURFACE_CHILD_EXCLUSIONS,
    BootstrapManifestValidationError,
    _discover_plugin_override_root,
    _gitonly_tool_embeddings_mode,
    _installed_with_codebase_graph,
    _is_literal_mcp_credential,
    _is_uvx_command,
    _mcp_http_origin,
    _mcp_launch_form,
    _mcp_launch_spec,
    _mcp_url_has_credentials,
    _mcp_url_origin_changed,
    _migrate_legacy_manifest,
    _names_clone_subtree,
    _parse_mcp_surface_servers,
    _persist_install_manifest_bytes,
    _plugin_codebase_graph_args,
    _plugin_tree_out,
    _read_mcp_surface_servers,
    _relative_plugin_tree_path,
    _resolve_in_clone,
    _snapshot_mcp_headers,
    _stack_member_drift_findings,
    self_host_payload_root,
    validate_stack_source,
)
from workbay_bootstrap.install import (
    UpdateDowngradeRefusedError as UpdateDowngradeRefusedError,
)
from workbay_bootstrap.install_plan import WORKTREE_WORKFLOW_PROMPTS
from workbay_bootstrap.ledger_host_facts import load_manifest_for_partial_write
from workbay_bootstrap.mcp_sync import (
    _MCP_OWNERSHIP_KEY,
    SurfacePathRefusalError,
    _McpOwnership,
    _PinnedRoot,
    resolve_mcp_profile_servers,
)
from workbay_bootstrap.mcp_sync import _SURFACE_PATHS as _CONFIG_PATH_BY_MANAGED_SURFACE
from workbay_bootstrap.state_machine_projection import PROJECTED_REGISTRY_RELPATH, verify_registry_projections
from workbay_bootstrap.surfaces import surfaces_for_kind
from workbay_bootstrap.worktree import (
    WorktreeError,
    is_linked_worktree,
    overlay_is_materialized,
    primary_overlay_root,
)

_GENERATOR_INPUT_SURFACES = frozenset(surfaces_for_kind("generator_input"))


def validate_overrides(*, override_root: Path) -> None:
    """Validate plugin overrides, including bootstrap-owned Claude components."""
    from workbay_bootstrap.claude_settings import load_plugin_override_manifest

    load_plugin_override_manifest(override_root)


def _is_under(surface: str, child: str) -> bool:
    return child == surface or child.startswith(surface + "/")


def _rel_under(surface: str, child: str) -> str:
    if child == surface:
        return ""
    return child[len(surface) + 1 :]


def _unadopted_worktree_primary(target: Path) -> Path | None:
    """Return the primary overlay root when ``target`` is a linked worktree whose
    overlay has not been adopted yet, else ``None``.

    Adoption state is keyed on the CLONE redirect (``.workbay/remote``), not the
    marker: the ``.workbay-bootstrap.json`` marker is typically tracked and so
    survives into a fresh worktree, while the gitignored clone does not. A
    non-git, primary, or already-adopted target returns ``None`` so the regular
    doctor checks proceed untouched.
    """
    try:
        if not is_linked_worktree(target):
            return None
        if target.joinpath(*CLONE_SUBDIR).exists():
            return None  # clone redirect present -> already adopted
        primary = primary_overlay_root(target)
    except WorktreeError:
        return None
    if primary != target and overlay_is_materialized(primary):
        return primary
    return None


def _is_selfhost_worktree(target: Path) -> bool:
    """True when ``target`` is a linked worktree of a *self-host* primary.

    Self-host means the primary ships the in-tree payload
    (``packages/workbay-system/workbay_system/payload``) instead of a
    ``.workbay/remote`` clone — the ``no_overlay_clone`` shape where consumer
    ``adopt-worktree`` is skipped, so a linked worktree carries the tracked
    payload but none of the generated surfaces. Distinguished from
    :func:`_unadopted_worktree_primary` (which requires a *materialized* primary
    with a clone) by the worktree shipping the payload and having no clone.
    """
    try:
        if not is_linked_worktree(target):
            return False
    except WorktreeError:
        return False
    if target.joinpath(*CLONE_SUBDIR).exists():
        return False  # has a clone -> consumer adopt path, not self-host
    return self_host_payload_root(target) is not None


def _selfhost_missing_surface_paths(target: Path) -> list[str]:
    """The bootstrap-surfaces outputs a self-host worktree is missing, if any:
    the effective cursor plugin manifest, root ``.github/prompts``,
    ``.cursor/hooks.json``, and the shared ``docs/workbay/rules`` doc surface
    (the branch-review skill cites it by path, so a worktree that lacks it has
    dangling policy links). Empty when every expected surface is present."""
    missing: list[str] = []
    effective_cursor_plugin = _plugin_tree_out(target, "effective") / "cursor" / ".cursor-plugin" / "plugin.json"
    if not effective_cursor_plugin.is_file():
        # Built from target.joinpath(...), so it is always under target.
        missing.append(effective_cursor_plugin.relative_to(target).as_posix())
    prompts_dir = target / ".github" / "prompts"
    if not (prompts_dir.is_dir() and any(prompts_dir.glob("*.prompt.md"))):
        missing.append(".github/prompts")
    if not (target / CURSOR_HOOKS_PATH).is_file():
        missing.append(CURSOR_HOOKS_PATH.as_posix())
    # Shared doc surface (install.SHARED_SURFACES): a symlink into the in-tree
    # payload on the primary, absent from a bare worktree checkout. Resolve
    # through the symlink and require at least one rule doc so an empty/broken
    # link still flags. Repaired by the same `bootstrap-surfaces` emission.
    rules_dir = target / RULES_DIR
    if not (rules_dir.is_dir() and any(rules_dir.glob("*.md"))):
        missing.append(RULES_DIR)
    effective_agy = _plugin_tree_out(target, "effective") / "agy"
    effective_agy_plugin = effective_agy / "plugin.json"
    has_agy_pointer = (target / AGY_PLUGINS_POINTER_PATH).is_file()
    if has_agy_pointer and (not effective_agy_plugin.is_file() or effective_agy.is_symlink()):
        missing.append(effective_agy_plugin.relative_to(target).as_posix())
    elif effective_agy.is_dir() and not has_agy_pointer and plugin_activation_row(target, "agy-cli") is not None:
        missing.append(AGY_PLUGINS_POINTER_PATH.as_posix())
    return missing


def _doctor_selfhost_worktree_missing_surfaces(target: Path) -> list[Finding]:
    """Single actionable finding for a self-host worktree starved of its
    generated agent surfaces. Distinct from ``unadopted_worktree`` and the
    ``missing_clone`` storm: the fix is local emission (``bootstrap-surfaces``),
    not ``adopt-worktree``. Returns ``[]`` for non-self-host targets or once the
    surfaces are present (idempotent post-heal)."""
    if not _is_selfhost_worktree(target):
        return []
    missing = _selfhost_missing_surface_paths(target)
    if not missing:
        return []
    return [
        {
            "kind": "selfhost_worktree_missing_surfaces",
            "path": ", ".join(missing),
            "message": (
                "self-host linked worktree is missing generated agent surfaces; "
                "run `workbay-bootstrap bootstrap-surfaces` (or repair) to emit them"
            ),
        }
    ]


def _read_legacy_manifest(target: Path) -> dict[str, object] | None:
    path = target / LEGACY_WORKBAY_OVERLAY_MANIFEST_NAME
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    # Match the migrator's shape check for consumer-owned legacy names.
    return payload if isinstance(payload, dict) and isinstance(payload.get("surfaces"), list) else None


def _validate_manifest_schema(payload: Mapping[str, object]) -> None:
    version = payload.get("schema_version")
    if type(version) is not int or version != SCHEMA_VERSION:
        raise BootstrapManifestValidationError(f"unsupported bootstrap ledger schema version {version!r}")


def _load_manifest(target: Path, *, check_schema: bool = False, for_partial_write: bool = False) -> dict[str, object]:
    """Read either ledger name without changing the worktree or index."""
    load = load_manifest_for_partial_write if for_partial_write else load_ledger_view
    manifest_path = target / BOOTSTRAP_MANIFEST_NAME
    has_canonical = manifest_path.exists()
    legacy = _read_legacy_manifest(target) if check_schema or not has_canonical else None
    if manifest_path.is_file():
        try:
            payload = load(target)
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"{manifest_path} is not valid JSON (torn or corrupt write); re-run "
                "`workbay-bootstrap install` to regenerate it."
            ) from exc
        except InvalidLedgerShape as exc:
            raise BootstrapManifestValidationError(
                f"{manifest_path} is not a JSON object; re-run `workbay-bootstrap install` to regenerate it."
            ) from exc
    elif legacy is not None and not has_canonical:
        payload = load(target, manifest_name=LEGACY_WORKBAY_OVERLAY_MANIFEST_NAME)
    else:
        raise FileNotFoundError(f"{manifest_path} not found. Run `workbay-bootstrap install --target {target}` first.")
    if check_schema:
        _validate_manifest_schema(payload)
        if has_canonical and legacy is not None:
            _validate_manifest_schema(legacy)
    if "stack_source" in payload:
        payload["stack_source"] = validate_stack_source(payload["stack_source"])
    return payload


def _persisted_gitonly_closure_pin(
    manifest: Mapping[str, object],
) -> tuple[str | None, str | None]:
    """Read the ledger's explicit gitonly closure pin.

    Repair and package-source update share this reader (DATA-14 / REF-26):
    the ledger is the single authority. Callers pass the values through and
    never re-derive them from clone or ambient uv-receipt.
    """
    remote_url = manifest.get("gitonly_closure_url", manifest.get("remote_url"))
    remote_ref = manifest.get("gitonly_closure_ref", manifest.get("remote_ref"))
    return (
        remote_url if isinstance(remote_url, str) else None,
        remote_ref if isinstance(remote_ref, str) else None,
    )


# internal: opt-in flag -> install() keyword. Derivation mirrors the
# CLI contract (`--install-x-y` -> `install_x_y`); the explicit map doubles as
# an allowlist so a corrupted manifest row can never inject arbitrary kwargs.
_HOOK_OPT_IN_KWARGS: dict[str, str] = {
    "--install-claude-stop-hook-local": "install_claude_stop_hook_local",
    "--install-codex-stop-hook": "install_codex_stop_hook",
    "--install-vscode-stop-hook": "install_vscode_stop_hook",
    "--install-grok-stop-hook": "install_grok_stop_hook",
    "--install-claude-reinject-hook-local": "install_claude_reinject_hook_local",
    "--install-codex-ensure-agent-surfaces-hook": "install_codex_ensure_agent_surfaces_hook",
    "--install-vscode-ensure-agent-surfaces-hook": "install_vscode_ensure_agent_surfaces_hook",
    "--install-grok-ensure-agent-surfaces-hook": "install_grok_ensure_agent_surfaces_hook",
}

HOOK_PROFILE_CHOICES: tuple[str, ...] = ("none", "recorded", "repo", "all")

# BR-H5-02 / OBS-08: skip is not a silent restore; remediations name both verbs.
HOOK_ADAPTER_DRIFT_NONE_SKIP_DETAIL = "--hooks none; doctor still reports this drift"
HOOK_ADAPTER_DRIFT_REMEDIATION = (
    "restore with `workbay repair --hooks recorded`; leave drift with `workbay repair --hooks none`"
)

_REPO_HOOK_KWARGS: dict[str, bool] = {
    "install_codex_stop_hook": True,
    "install_vscode_stop_hook": True,
    "install_grok_stop_hook": True,
    "install_codex_ensure_agent_surfaces_hook": True,
    "install_vscode_ensure_agent_surfaces_hook": True,
    "install_grok_ensure_agent_surfaces_hook": True,
}

_CLAUDE_LOCAL_HOOK_KWARGS: dict[str, bool] = {
    "install_claude_stop_hook_local": True,
    "install_claude_reinject_hook_local": True,
}


def hook_kwargs_for_profile(
    profile: str | None,
    *,
    recorded: Mapping[str, bool] | None = None,
) -> dict[str, bool]:
    """Map ``--hooks`` to the existing ``install_*_hook`` kwargs.

    ``none`` / omitted → no adapters. ``repo`` → in-repo Codex/VS Code/Grok
    adapters. ``all`` → ``repo`` plus Claude gitignored local adapters.
    ``recorded`` → the caller-supplied preserved dict (repair/update only).
    """
    if profile in (None, "none"):
        return {}
    if profile == "repo":
        return dict(_REPO_HOOK_KWARGS)
    if profile == "all":
        return {**_REPO_HOOK_KWARGS, **_CLAUDE_LOCAL_HOOK_KWARGS}
    if profile == "recorded":
        return dict(recorded or {})
    raise ValueError(f"unknown --hooks profile: {profile}")


def merge_hook_opt_ins(
    *,
    profile: str | None,
    recorded: Mapping[str, bool] | None = None,
    explicit: Mapping[str, bool] | None = None,
) -> dict[str, bool]:
    """Select inherited or profile adapters, then add explicit aliases."""
    merged = dict(recorded or {}) if profile is None else hook_kwargs_for_profile(profile, recorded=recorded)
    for key, enabled in (explicit or {}).items():
        if enabled:
            merged[key] = True
    return merged


def _preserved_hook_opt_ins(manifest: Mapping[str, object]) -> dict[str, bool]:
    """Return install() kwargs for hook adapters recorded in ``manifest``.

    A refresh reapplies these adapters and keeps their receipts available to
    doctor and repair. The walker identifies managed rows with the
    ``kind=hook_adapter`` tag.
    """
    kwargs: dict[str, bool] = {}
    for entry in manifest.get("configs", []) or []:
        if not isinstance(entry, dict) or entry.get("kind") != "hook_adapter":
            continue
        keyword = _HOOK_OPT_IN_KWARGS.get(str(entry.get("opt_in_flag")))
        if keyword is not None:
            kwargs[keyword] = True
    return kwargs


class _ManagedMcpSpecUnavailable(ValueError):
    def __init__(self, path: str, detail: str) -> None:
        self.path = path
        super().__init__(f"{path}: {detail}. Pass --mcp-servers PATH with the original managed MCP spec.")

    def finding(self) -> Finding:
        return {"kind": "mcp_spec_unavailable", "path": self.path, "detail": str(self)}


def _server_env(spec: object) -> Mapping[str, str]:
    env = spec.get("env") if isinstance(spec, Mapping) else None
    return env if isinstance(env, Mapping) else {}


def _recover_mcp_launch_spec(
    name: str,
    wiring: dict[str, Any],
    projections: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    """Resolve the ledger's launch spec before handing it to a renderer."""
    args = wiring.get("args", [])
    if not isinstance(args, (list, tuple)) or not all(isinstance(arg, str) for arg in args):
        raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"cannot recover args for {name}")
    if "url" in wiring:
        url = wiring["url"]
        # An older ledger or a surviving config can still contain a private URL.
        if not isinstance(url, str) or _mcp_url_has_credentials(url):
            raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"cannot recover url for {name}")
    headers = wiring.get("headers", {})
    if not isinstance(headers, dict) or not all(value is None or isinstance(value, str) for value in headers.values()):
        raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"cannot recover headers for {name}")
    if None not in headers.values():
        return wiring

    # A surviving header is usable when the launch and the rest of its
    # declared header map match and the surviving values agree.
    launch = {key: value for key, value in wiring.items() if key != "headers"}
    recovered = None
    for spec in projections:
        candidate = _mcp_launch_spec(spec)
        candidate_headers = candidate.pop("headers", None)
        if candidate != launch or not isinstance(candidate_headers, Mapping):
            continue
        values = {key: candidate_headers.get(key) for key in headers}
        if _snapshot_mcp_headers(values) != headers:
            continue
        if recovered is not None and recovered != values:
            raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"conflicting headers for {name}")
        recovered = values
    if recovered is None:
        raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"cannot recover headers for {name}")
    return {**launch, "headers": recovered}


def _recover_legacy_mcp_headers(
    name: str,
    spec: Mapping[str, Any],
    projections: tuple[Mapping[str, Any], ...],
) -> dict[str, str]:
    """Infer shared HTTP headers from agreeing managed registrations."""
    headers = spec.get("headers", {}) if "url" in spec else {}
    if headers == {} and all("url" not in candidate or candidate.get("headers", {}) == {} for candidate in projections):
        return {}

    origin = _mcp_http_origin(spec.get("url"))
    if (
        origin is None
        or not projections
        or any(
            _mcp_http_origin(candidate.get("url")) != origin or candidate.get("headers", {}) != headers
            for candidate in projections
        )
    ):
        raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"cannot establish shared headers for {name}")
    if (
        not isinstance(headers, dict)
        or _snapshot_mcp_headers(headers) != headers
        or any(
            not value.strip() or "\r" in value or "\n" in value or _is_literal_mcp_credential(value)
            for value in headers.values()
        )
    ):
        raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"cannot recover portable headers for {name}")
    return headers


def _recover_mcp_env(
    name: str,
    snapshot: Mapping[str, Any],
    projections: Mapping[str, Mapping[str, Any]],
    ownership: Mapping[str, Any],
) -> dict[str, Any]:
    """Resolve withheld values only from a surface known to project that value."""

    def recover(values: Mapping[str, str | None], harness: str | None = None) -> dict[str, str]:
        recovered: dict[str, str] = {}
        for key, value in values.items():
            if value is None:
                candidates = set()
                for surface, entries in ownership.items():
                    entry = entries.get(name, {})
                    scoped = key in entry.get("scoped_env_keys", ())
                    if (harness is None and not scoped) or (harness == surface and scoped):
                        if key in entry.get("env_keys", ()):
                            candidate = _server_env(projections.get(surface, {}).get(name)).get(key)
                            if isinstance(candidate, str):
                                candidates.add(candidate)
                if len(candidates) != 1:
                    path = _CONFIG_PATH_BY_MANAGED_SURFACE.get(harness or "", BOOTSTRAP_MANIFEST_NAME)
                    scope = harness or "shared"
                    raise _ManagedMcpSpecUnavailable(path, f"cannot recover {scope} env key {key} for {name}")
                value = candidates.pop()
            recovered[key] = value
        return recovered

    env = recover(snapshot.get("env", {}))
    overrides = {harness: recover(values, harness) for harness, values in snapshot.get("env_by_harness", {}).items()}
    return ({"env": env} if env else {}) | ({"env_by_harness": overrides} if overrides else {})


def _legacy_mcp_env_snapshot(
    name: str,
    source: str,
    projections: Mapping[str, Mapping[str, Any]],
    ownership: Mapping[str, Any],
    *,
    use_builtin_keys: bool,
) -> dict[str, Any]:
    """Recover legacy env declarations from recorded keys and the built-in map."""
    scoped_keys = {harness: entries.get(name, {}).get("scoped_env_keys", ()) for harness, entries in ownership.items()}
    builtin_keys = set(_server_env(DEFAULT_MCP_SERVERS.get(name))) if use_builtin_keys else set()
    shared_keys = {
        harness: builtin_keys.union(entries.get(name, {}).get("env_keys", ())) - set(scoped_keys[harness])
        for harness, entries in ownership.items()
    }
    source_scoped = scoped_keys.get(source, ())
    shared = {
        key: value
        for key, value in _server_env(projections[source][name]).items()
        if key in shared_keys.get(source, builtin_keys)
    }
    for key in source_scoped:
        siblings = {
            env[key]
            for harness, servers in projections.items()
            if key in shared_keys.get(harness, builtin_keys)
            and key in (env := _server_env(servers.get(name)))
            and isinstance(env[key], str)
        }
        if len(siblings) == 1:
            shared[key] = siblings.pop()
        elif siblings:
            raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"conflicting shared env key {key} for {name}")
    return {
        "env": shared,
        "env_by_harness": {harness: dict.fromkeys(keys) for harness, keys in scoped_keys.items() if keys},
    }


def _preserved_mcp_servers(
    target: Path,
    manifest: Mapping[str, object],
    *,
    recover_missing: bool = False,
    require_ownership: bool = False,
) -> Mapping[str, Mapping[str, Any]] | None:
    """Read the recorded MCP declarations or recover a legacy registration."""
    from workbay_bootstrap.mcp_sync import (
        _lock_mcp_configs,
        _pin_consumer_root,
        _preflight_ledger,
        _read_mcp_ownership,
    )

    with _pin_consumer_root(target) as pinned, _lock_mcp_configs(pinned, shared=True):
        ownership = _read_mcp_ownership(pinned, _preflight_ledger(pinned, tracked_only=True))
        return _preserved_mcp_servers_pinned(
            pinned,
            manifest,
            ownership,
            recover_missing=recover_missing,
            require_ownership=require_ownership,
        )


def _preserved_mcp_servers_pinned(
    pinned: _PinnedRoot,
    manifest: Mapping[str, object],
    ownership: _McpOwnership,
    *,
    recover_missing: bool,
    require_ownership: bool = False,
) -> Mapping[str, Mapping[str, Any]] | None:
    from workbay_bootstrap.install import _load_claude_mcp_document
    from workbay_bootstrap.mcp_sync import _open_relative_regular_file

    target = pinned.path
    recorded = manifest.get(_MCP_SERVER_SPECS_KEY, {})
    if not isinstance(recorded, dict) or not all(isinstance(spec, dict) for spec in recorded.values()):
        raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, "invalid managed MCP launch specs")
    if require_ownership and not recorded and ownership.env_specs is None and not ownership.surfaces:
        return None

    registered = _registered_managed_surfaces(manifest)
    names = manifest.get("mcp_servers", list(recorded))
    managed_names = {name for name in names if isinstance(name, str)} if isinstance(names, list) else set()
    projections: dict[str, Mapping[str, Any]] = {}
    path = _CONFIG_PATH_BY_MANAGED_SURFACE["claude"]
    if not recover_missing:
        # A reinstall also adopts a committed consumer registration from before
        # the ledger existed. Only the built-in required IDs imply ownership.
        try:
            fd = _open_relative_regular_file(pinned.fd, path)
        except FileNotFoundError:
            if "claude" in registered and managed_names - recorded.keys():
                raise FileNotFoundError(
                    f"{target / path} missing for managed update; re-run repair or pass --mcp-servers."
                ) from None
        else:
            with os.fdopen(fd, "rb") as stream:
                doc = _load_claude_mcp_document(target / path, contents=stream.read())
            projections["claude"] = doc.get("mcpServers", {})
            if not managed_names:
                managed_names = DEFAULT_MCP_SERVERS.keys() & projections["claude"].keys()

    if not managed_names or not (recorded or registered or ownership.surfaces or projections):
        return None
    for harness, path in _CONFIG_PATH_BY_MANAGED_SURFACE.items():
        if harness in projections or (harness not in registered and harness not in ownership.surfaces):
            continue
        try:
            fd = _open_relative_regular_file(pinned.fd, path)
            with os.fdopen(fd, "rb") as stream:
                servers = _parse_mcp_surface_servers(stream.read(), path)
        except (OSError, SurfacePathRefusalError):
            continue  # The sync preflight reports unusable destinations.
        if harness == "grok":
            # Native Grok configurations can mix managed and operator-owned entries.
            owned = ownership.surfaces.get(harness, {})
            servers = {name: servers[name] for name in owned if name in servers}
        projections[harness] = servers

    preserved: dict[str, Mapping[str, Any]] = {}
    for name in sorted(managed_names):
        source = next(
            (harness for harness, servers in projections.items() if isinstance(servers.get(name), dict)), None
        )
        recorded_wiring = recorded.get(name)
        wiring = recorded_wiring
        spec = projections[source][name] if source is not None else {}
        managed_projections = tuple(
            servers[name]
            for harness, servers in projections.items()
            if (harness in registered or name in ownership.surfaces.get(harness, {}))
            and isinstance(servers.get(name), Mapping)
        )
        # Install and update adopt intentional edits to the root registration.
        # Repair, doctor and implicit sync replay the ledger's declaration.
        if wiring is None or (source == "claude" and not recover_missing):
            if source is None:
                raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, f"cannot recover launch wiring for {name}")
            wiring = _mcp_launch_spec(spec)
            wiring.pop("headers", None)
            if recorded_wiring is None:
                if headers := _recover_legacy_mcp_headers(name, spec, managed_projections):
                    wiring["headers"] = headers
            elif _mcp_url_origin_changed(recorded_wiring.get("url"), wiring.get("url")):
                if spec.get("headers", {}) != {}:
                    raise _ManagedMcpSpecUnavailable(
                        BOOTSTRAP_MANIFEST_NAME,
                        f"headers for {name} require an explicit spec after an origin change",
                    )
            elif "headers" in recorded_wiring:
                wiring["headers"] = recorded_wiring["headers"]
        launch_changed = source == "claude" and not recover_missing and wiring != recorded_wiring
        wiring = _recover_mcp_launch_spec(name, wiring, managed_projections)
        if ownership.env_specs is None:
            snapshot = (
                _legacy_mcp_env_snapshot(
                    name,
                    source,
                    projections,
                    ownership.surfaces,
                    use_builtin_keys=recorded_wiring is None,
                )
                if source
                else {}
            )
        else:
            snapshot = ownership.env_specs.get(name, {})
        if launch_changed:
            shared = snapshot.get("env", {})
            claude_scope = ownership.surfaces.get("claude", {}).get(name, {})
            scoped = set(snapshot.get("env_by_harness", {}).get("claude", {})).union(
                claude_scope.get("scoped_env_keys", ())
            )
            managed = (shared.keys() & set(claude_scope.get("env_keys", ()))) - scoped
            updates = {
                key: value for key, value in _server_env(spec).items() if key in managed and isinstance(value, str)
            }
            if updates:
                snapshot = {**snapshot, "env": {**shared, **updates}}
        preserved[name] = wiring | _recover_mcp_env(name, snapshot, projections, ownership.surfaces)
    return preserved


def _mcp_servers_from_manifest(target: Path, manifest: Mapping[str, object]) -> Mapping[str, Mapping[str, Any]] | None:
    """Reconstruct the managed MCP mapping from abort-snapshot provenance.

    A legacy presync abort persisted only the sorted server-name list
    (no config surfaces yet). Repair can recover the launch specs by
    intersecting those names with the install-time default map resolved for
    this target/ref.
    """
    from workbay_bootstrap.install import _resolve_install_mcp_servers
    from workbay_bootstrap.mcp_resolve import resolve_managed_mcp_servers

    names = manifest.get("mcp_servers")
    if not isinstance(names, list) or not names:
        return None
    active_flags = frozenset({_CODEBASE_GRAPH_FLAG}) if _installed_with_codebase_graph(manifest) else frozenset()
    resolved = _resolve_install_mcp_servers(
        target,
        str(manifest.get("remote_ref") or "main"),
        resolve_managed_mcp_servers(active_flags),
    )
    if not resolved:
        return None
    reconstructed: dict[str, Mapping[str, Any]] = {}
    for name in names:
        if not isinstance(name, str):
            continue
        spec = resolved.get(name)
        if isinstance(spec, dict):
            reconstructed[name] = spec
    return reconstructed or None


def clean_overlay(*, target: Path, dry_run: bool = False, apply: bool = False) -> dict[str, object]:
    """Plan or apply overlay reclaim (orphan clones, stale package dirs)."""
    from workbay_bootstrap.fsutil import execute_overlay_reclaim

    result = execute_overlay_reclaim(target.resolve(), dry_run=dry_run, apply=apply)
    lines: list[str] = []
    reclaimed = set(result.get("reclaimed") or [])
    if apply:
        for path in sorted(reclaimed):
            lines.append(f"reclaimed: {path}")
        for entry in result.get("refused") or []:
            lines.append(f"refused ({entry['reason']}): {entry['path']}")
        for entry in result.get("failed") or []:
            lines.append(f"failed: {entry['path']} ({entry['error']})")
    else:
        for entry in result.get("planned") or []:
            if entry.get("load_bearing"):
                lines.append(f"refused ({entry['reason']}): {entry['path']}")
            else:
                lines.append(f"would reclaim: {entry['path']} ({entry['reason']})")
    result["lines"] = lines
    return result


def status(*, target: Path) -> str:
    """Return a multi-line human-readable summary of the overlay manifest at
    ``<target>/.workbay-bootstrap.json``.

    When the install registered MCP servers (``.mcp.json`` recorded in
    ``configs``), invokes ``init-state --check`` to append the resolved
    state directory, database path, exports directory, and schema
    version. ``--no-mcp-servers`` installs skip this section.

    Raises ``FileNotFoundError`` when the manifest is absent, ``ValueError``
    when it is not valid JSON, and ``BootstrapManifestValidationError`` when a
    recorded field breaks the wire shape (e.g. an invalid ``stack_source``).
    The CLI turns all three into a stderr line plus exit 1.
    """
    target = Path(target).resolve()
    manifest = _load_manifest(target)

    surfaces = manifest.get("surfaces", []) or []
    configs = manifest.get("configs", []) or []
    shared = sum(1 for s in surfaces if s.get("source") == "shared")
    local = sum(1 for s in surfaces if s.get("source") == "local")
    generated = sum(1 for s in surfaces if s.get("source") == "generated")

    lines = [
        f"workbay-bootstrap overlay at {target}",
        f"  remote_url:  {manifest.get('remote_url')}",
        f"  remote_ref:  {manifest.get('remote_ref')}",
        f"  remote_sha:  {manifest.get('remote_sha')}",
    ]
    stack_source = manifest.get("stack_source")
    if isinstance(stack_source, dict) and stack_source.get("resolved_from"):
        parts = [str(stack_source["resolved_from"])]
        ref = stack_source.get("ref")
        sha = stack_source.get("sha")
        if isinstance(ref, str) and ref:
            parts.append(f"ref={ref}")
        if isinstance(sha, str) and sha:
            parts.append(f"sha={sha[:12]}" if len(sha) >= 12 else f"sha={sha}")
        lines.append(f"  stack_source: {' '.join(parts)}")
    lines.extend(
        [
            f"  surfaces:    {len(surfaces)} ({shared} shared, {local} local, {generated} generated)",
            f"  configs:     {len(configs)}",
        ]
    )
    for entry in configs:
        lines.append(f"    - {entry.get('path')} ({entry.get('action')})")

    state_lines = _status_handoff_state_lines(target, configs)
    if state_lines:
        lines.append("  handoff state:")
        lines.extend(f"    {line}" for line in state_lines)

    from workbay_bootstrap.host_footprint import summarize_host_footprint

    lines.append(f"  host footprint: {summarize_host_footprint(host_footprint_summary(target))}")

    return "\n".join(lines) + "\n"


def _status_handoff_state_lines(target: Path, configs: list[dict[str, Any]]) -> list[str]:
    """Invoke ``init-state --check`` against the workbay-handoff-mcp entry in
    ``.mcp.json`` and return zero or more summary lines.

    Returns an empty list when the install did not register MCP servers
    (so init-state was never expected to run) — this mirrors doctor's
    state-check gating.
    """

    registered_mcp = any(isinstance(entry, dict) and entry.get("path") == ".mcp.json" for entry in configs)
    if not registered_mcp:
        return []

    mcp_path = target / ".mcp.json"
    if not mcp_path.is_file():
        return ["error: .mcp.json missing — re-run install"]

    try:
        mcp_doc = json.loads(mcp_path.read_text())
    except json.JSONDecodeError:
        return ["error: .mcp.json is not valid JSON"]
    if not isinstance(mcp_doc, dict):
        return ["error: .mcp.json is not a JSON object — re-run install"]
    servers = mcp_doc.get("mcpServers")
    if servers is not None and not isinstance(servers, dict):
        return ["error: .mcp.json mcpServers is malformed — re-run install"]
    spec = None
    if isinstance(servers, dict):
        spec = servers.get("workbay-handoff-mcp")
    if not isinstance(spec, dict):
        return []

    cmd = _resolve_init_state_check_command(target, spec)
    if cmd is None:
        return ["error: workbay-handoff-mcp entry in .mcp.json is malformed"]
    if _is_uvx_command(cmd[0]):
        # Same closure gate as install's uvx prewarm: a WorkBay member with no
        # git-only source must not be resolved by uvx here either.
        from workbay_bootstrap.gitonly_closure import GitonlySourceClosureError, require_closure_member_requirement
        from workbay_bootstrap.install import _uvx_requirements

        try:
            for requirement in _uvx_requirements(cmd[1:])[1]:
                require_closure_member_requirement(requirement, cwd=target)
        except GitonlySourceClosureError as refusal:
            return [f"error: init-state --check refused: {refusal}"]

    env = os.environ.copy()
    raw_env = spec.get("env")
    if isinstance(raw_env, dict):
        for key, value in raw_env.items():
            if isinstance(key, str) and isinstance(value, str):
                env[key] = value

    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    try:
        proc = run_external(
            cmd,
            call_class="handoff_cli",
            check=False,
            capture_output=True,
            text=True,
            cwd=str(target),
            env=env,
        )
    except (OSError, ExternalCallTimeout) as exc:
        return [f"error: init-state --check failed: {exc}"]

    if proc.returncode != 0:
        first = (proc.stderr or proc.stdout or "").strip().splitlines()
        detail = first[-1] if first else f"exit {proc.returncode}"
        return [f"error: init-state --check failed: {detail}"]

    payload: dict[str, Any]
    try:
        payload = json.loads(proc.stdout)
    except json.JSONDecodeError:
        return [f"error: init-state --check returned non-JSON: {proc.stdout[:120]!r}"]

    return [
        f"state_dir:      {payload.get('state_dir')}",
        f"db_path:        {payload.get('db_path')}",
        f"exports_dir:    {payload.get('exports_dir')}",
        f"schema_version: {payload.get('schema_version')}",
        f"initialized:    {payload.get('initialized')}",
    ]


def _resolve_init_state_check_command(target: Path, spec: dict[str, Any]) -> list[str] | None:
    """Map the ``.mcp.json`` workbay-handoff-mcp entry to an
    ``init-state --check`` invocation, mirroring install-time resolution
    in ``install._run_init_state``.
    """
    command = spec.get("command")
    raw_args = spec.get("args", [])
    if not isinstance(command, str) or not command:
        return None
    if not isinstance(raw_args, list) or not all(isinstance(a, str) for a in raw_args):
        return None

    args = list(raw_args)
    if args and args[-1] in {"serve-stdio", "serve-http", "init-state"}:
        args = args[:-1]
    if not any(a == "--workspace-root" or a.startswith("--workspace-root=") for a in args):
        args.extend(["--workspace-root", str(target)])
    raw_env = spec.get("env")
    env_has_state_dir = isinstance(raw_env, dict) and "WORKBAY_HANDOFF_STATE_DIR" in raw_env
    if not any(a == "--state-dir" or a.startswith("--state-dir=") for a in args) and not env_has_state_dir:
        args.extend(["--state-dir", str(target / ".task-state")])
    args.extend(["init-state", "--check"])
    return [command, *args]


# ---------------------------------------------------------------------------
# doctor
# ---------------------------------------------------------------------------


Finding = dict[str, str]
_EMBEDDINGS_PROJECTION_DRIFT = "embeddings_policy_projection_disagreement"


class RepairModeError(RuntimeError):
    """repair --with-remote / --no-remote policy flip failed (probe or I/O)."""


class RepairMcpSyncRefusedError(ValueError):
    """Typed MCP sync refusal; repair must not claim those surfaces repaired.

    Carries the ``{repaired, skipped}`` report so callers can inspect the
    skipped ``config_drift`` rows. The repair CLI maps ``ValueError`` to
    a nonzero exit (CARD-07).
    """

    def __init__(self, report: dict[str, list[Finding]], detail: str) -> None:
        super().__init__(detail)
        self.report = report


class GitonlyClosurePinError(ValueError):
    """Persisted gitonly closure pin cannot be silently replaced or nulled."""


class UpdateMcpVerificationError(ValueError):
    """Opted-in, strict live MCP verification after ``update`` failed (OBS-08).

    Raised only once the update *and* its post-update launcher-coherence and
    redundant-surface adoption steps have completed on disk — the refreshed
    install stays in place; only the boot check failed. A ``ValueError`` so
    the ``update`` CLI prints the diagnostics to stderr and exits ``1``
    without a traceback. ``mcp_health_report`` carries the
    :class:`~workbay_bootstrap.mcp_health.McpLifecycleVerificationReport` and
    ``manifest`` the returned manifest (with ``mcp_health`` attached).
    """

    def __init__(self, message: str, *, report: Any = None, manifest: Mapping[str, Any] | None = None) -> None:
        super().__init__(message)
        self.mcp_health_report = report
        self.manifest = manifest


class RecordedProfileError(ValueError):
    """The ledger's recorded install ``profile`` is not a supported profile.

    ``update`` refuses before re-installing rather than widening the install
    to the ``all`` default. The update CLI maps ``ValueError`` to exit 1.
    """


def _recorded_profile(manifest: Mapping[str, object]) -> str:
    """Return the ledger's recorded install ``profile``.

    The one rule every ledger reader shares: an absent key is a legacy ledger
    and gets install's ``all`` default; a supported value is returned; any
    other value (including ``null`` and ``""``) raises
    :class:`RecordedProfileError` instead of widening the install to ``all``.
    """
    from workbay_bootstrap.install import PROFILE_ALL, SUPPORTED_PROFILES

    profile = manifest.get("profile", PROFILE_ALL)
    if not isinstance(profile, str) or profile not in SUPPORTED_PROFILES:
        raise RecordedProfileError(
            f"recorded profile={profile!r} in {BOOTSTRAP_MANIFEST_NAME} is not a recognized "
            f"install profile; expected one of {sorted(SUPPORTED_PROFILES)!r}. Re-run "
            "`workbay-bootstrap install --profile <profile>` to record a supported profile."
        )
    return profile


def _doctor_execution_mode(target: Path, manifest: Mapping[str, object]) -> list[Finding]:
    """Report ledger ``execution_mode``; probe the gate when ``remote_only``."""
    from workbay_protocol.bootstrap import load_execution_mode
    from workbay_protocol.remote_probe import probe_remote_gate, resolve_remote_gate_host

    mode = load_execution_mode(target)
    # Prefer the on-disk field when present so a fresh write is reflected even
    # if the reader defaulted; load_execution_mode already normalizes unknowns.
    raw = manifest.get("execution_mode")
    if isinstance(raw, str) and raw in ("local_ok", "remote_only"):
        mode = raw

    if mode != "remote_only":
        return [
            {
                "kind": "execution_mode",
                "path": BOOTSTRAP_MANIFEST_NAME,
                "severity": "info",
                "message": f"execution_mode={mode}",
            }
        ]

    result = probe_remote_gate(resolve_remote_gate_host(target))
    if result.ok:
        return [
            {
                "kind": "execution_mode",
                "path": BOOTSTRAP_MANIFEST_NAME,
                "severity": "info",
                "message": (f"execution_mode=remote_only; probe {result.state}: {result.detail}"),
            }
        ]
    return [
        {
            "kind": "execution_mode",
            "path": BOOTSTRAP_MANIFEST_NAME,
            "severity": "error",
            "message": (f"execution_mode=remote_only; probe {result.state}: {result.detail}"),
        }
    ]


def _doctor_install_receipt_findings(manifest: dict[str, object]) -> list[Finding]:
    """Trust receipted install-step outcomes before live probing (implementation note S6)."""
    from workbay_bootstrap.install_receipt import receipt_failed_steps

    findings: list[Finding] = []
    for step in receipt_failed_steps(manifest):
        findings.append(
            {
                "kind": "install_step_receipt",
                "path": str(step.get("step", "unknown")),
                "detail": str(step.get("reason") or step.get("status") or ""),
                "severity": "error" if step.get("status") == "failed" else "warning",
            }
        )
    return findings


def _is_worktree_workflow_prompts(manifest: Mapping[str, object], path: Path) -> bool:
    # The source-tree generator emits these on demand. The row bounds
    # reclaim's byte comparison against the primary copy.
    return manifest.get("source_kind") == "worktree" and path.as_posix() == WORKTREE_WORKFLOW_PROMPTS


def _doctor_ledger_surface_missing(target: Path, manifest: Mapping[str, object]) -> list[Finding]:
    """Report receipt surfaces expected in the consumer but absent on disk.

    ``generator_input`` surfaces are source-only for git-overlay installs.
    Package receipts may record those same paths as consumer surfaces, so
    missing package-mode copies are still actionable doctor findings.
    """
    entries = manifest.get("surfaces")
    if not isinstance(entries, list):
        return []
    package_source = manifest.get("source_kind") == "package"

    findings: list[Finding] = []
    seen: set[str] = set()
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        raw_path = entry.get("path")
        if not isinstance(raw_path, str) or not raw_path:
            continue
        rel = Path(raw_path)
        if rel.is_absolute() or ".." in rel.parts:
            continue
        surface = rel.as_posix()
        if _is_worktree_workflow_prompts(manifest, rel):
            continue
        if surface in seen or (surface in _GENERATOR_INPUT_SURFACES and not package_source):
            continue
        seen.add(surface)
        if (target / rel).exists():
            continue
        findings.append(
            {
                "kind": "ledger_surface_missing",
                "path": surface,
                "severity": "warning",
                "message": (
                    "receipt records this managed surface but it is missing; "
                    "run `workbay install --target <target>` to materialize it"
                ),
            }
        )
    return findings


def _doctor_embeddings_policy_missing(manifest: Mapping[str, object]) -> list[Finding]:
    """Warn when a verified embeddings receipt lacks its operator policy."""
    if manifest.get("embeddings_mode") != "verified":
        return []
    if manifest.get(OPERATOR_POLICY_FIELD) is not None:
        return []
    return [
        {
            "kind": "embeddings_policy_missing",
            "path": BOOTSTRAP_MANIFEST_NAME,
            "severity": "warning",
            "message": (
                "embeddings_mode=verified but embeddings_operator_policy is missing; "
                "repair with `workbay install`, which runs migrate_embeddings_policy."
            ),
        }
    ]


def _inspect_embeddings_projection(target: Path) -> tuple[EmbeddingPolicyRead | None, Finding | None]:
    """Read operator intent and report drift or an unreadable projection."""
    from workbay_bootstrap.embedding_provision import EMBEDDING_ENV_REL, embeddings_projection_disagreement

    try:
        policy = require_readable_policy(load_embeddings_policy(target))
    except (EmbeddingPolicyError, OSError) as exc:
        return None, {
            "kind": "embeddings_policy_unreadable",
            "path": BOOTSTRAP_MANIFEST_NAME,
            "severity": "warning",
            "message": f"Cannot read the persisted embeddings operator policy ({exc}).",
        }
    if policy.status != "ok":
        return policy, None

    path = EMBEDDING_ENV_REL.as_posix()
    try:
        disagreement: dict[str, Any] | None = embeddings_projection_disagreement(target)
    except (EmbeddingPolicyError, OSError, UnicodeError) as exc:
        return policy, {
            "kind": "embeddings_policy_projection_unreadable",
            "path": path,
            "severity": "warning",
            "message": f"Cannot read the embeddings policy projection ({exc}).",
        }
    if disagreement is None:
        return policy, None

    keys = disagreement["keys"]
    return policy, {
        "kind": _EMBEDDINGS_PROJECTION_DRIFT,
        "path": path,
        "severity": "warning",
        "message": (
            f"Embedding settings differ from persisted operator policy for {', '.join(keys)}. "
            "Run `workbay repair` to re-derive the settings."
        ),
        "policy_revision": disagreement["policy_revision"],
        "projected_revision": disagreement["projected_revision"],
        "keys": keys,
    }


def _doctor_consumer_venv_stack(target: Path, manifest: Mapping[str, object]) -> list[Finding]:
    """Check the consumer venv stack when a recorded lifecycle surface can use it."""
    surfaces = manifest.get("surfaces")
    if not isinstance(surfaces, list):
        return []
    lifecycle_recorded = False
    for entry in surfaces:
        if not isinstance(entry, dict):
            continue
        surface = entry.get("path")
        if surface == "Makefile.d/lifecycle.mk":
            lifecycle_recorded = True
            break
        if surface == "Makefile.d" and (target / "Makefile.d" / "lifecycle.mk").is_file():
            lifecycle_recorded = True
            break
    if not lifecycle_recorded:
        return []

    python = target / ".venv" / "bin" / "python"
    if not python.is_file() or not os.access(python, os.X_OK):
        return []

    expected = _consumer_venv_expected_stack(manifest)
    distributions = tuple(sorted(set(expected) | {"workbay-protocol", "workbay-system"}))
    probe = (
        "import importlib.metadata, json\n"
        "modules = ('workbay_protocol', 'workbay_system')\n"
        "imports = {}\n"
        "for module in modules:\n"
        "    try:\n"
        "        __import__(module)\n"
        "        imports[module] = True\n"
        "    except Exception:\n"
        "        imports[module] = False\n"
        "versions = {}\n"
        f"for distribution in {distributions!r}:\n"
        "    try:\n"
        "        versions[distribution] = importlib.metadata.version(distribution)\n"
        "    except importlib.metadata.PackageNotFoundError:\n"
        "        versions[distribution] = None\n"
        "print(json.dumps({'imports': imports, 'versions': versions}))\n"
    )
    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    try:
        proc = run_external(
            [str(python), "-c", probe],
            call_class="probe",
            check=False,
            capture_output=True,
            text=True,
            cwd=str(target),
        )
    except (OSError, ExternalCallTimeout) as exc:
        return [_consumer_venv_missing_finding(f"could not inspect imports ({exc})", manifest)]
    if proc.returncode != 0:
        return [_consumer_venv_missing_finding(f"probe exited {proc.returncode}", manifest)]
    try:
        result = json.loads(proc.stdout or "")
    except (TypeError, ValueError):
        return [_consumer_venv_missing_finding("probe returned an invalid result", manifest)]
    if not isinstance(result, dict):
        return [_consumer_venv_missing_finding("probe returned an invalid result", manifest)]
    imports = result.get("imports")
    versions = result.get("versions")
    if not isinstance(imports, dict) or not isinstance(versions, dict):
        return [_consumer_venv_missing_finding("probe returned an invalid result", manifest)]

    missing_modules = [module for module in ("workbay_protocol", "workbay_system") if imports.get(module) is not True]
    expected = _consumer_venv_expected_stack(manifest)
    missing_distributions = [
        distribution for distribution, required in expected.items() if required and versions.get(distribution) is None
    ]
    if missing_modules or missing_distributions:
        details = []
        if missing_modules:
            details.append("cannot import " + ", ".join(missing_modules))
        if missing_distributions:
            details.append("missing distribution metadata for " + ", ".join(missing_distributions))
        return [_consumer_venv_missing_finding("; ".join(details), manifest)]

    skew = [
        f"{distribution} installed {versions.get(distribution)} but ledger requires {required}"
        for distribution, required in expected.items()
        if required and versions.get(distribution) != required
    ]
    if not skew:
        return []
    repair = _consumer_venv_repair_line(manifest)
    return [
        {
            "kind": "consumer_venv_stack_skew",
            "path": ".venv/bin/python",
            "severity": "warning",
            "message": f"{'; '.join(skew)}; repair with `{repair}`.",
        }
    ]


def _consumer_venv_expected_stack(manifest: Mapping[str, object]) -> dict[str, str]:
    expected: dict[str, str] = {}
    distribution = manifest.get("stack_distribution")
    version = manifest.get("stack_version")
    if isinstance(distribution, str) and isinstance(version, str):
        expected[distribution] = version
    members = manifest.get("stack_members")
    if isinstance(members, dict):
        for name, member_version in members.items():
            if isinstance(name, str) and isinstance(member_version, str):
                expected[name] = member_version
    return expected


def _consumer_venv_repair_line(manifest: Mapping[str, object]) -> str:
    packages = []

    def safe_token(value: str) -> bool:
        return bool(value) and all(character.isalnum() or character in "._+-" for character in value)

    for name, version in sorted(_consumer_venv_expected_stack(manifest).items()):
        if safe_token(name) and safe_token(version):
            packages.append(f"{name}=={version}")
    if not packages:
        packages = ["workbay-protocol", "workbay-system"]
    return "uv pip install --python .venv/bin/python --no-sources " + " ".join(packages)


def _consumer_venv_missing_finding(reason: str, manifest: Mapping[str, object]) -> Finding:
    repair = _consumer_venv_repair_line(manifest)
    return {
        "kind": "consumer_venv_stack_missing",
        "path": ".venv/bin/python",
        "severity": "warning",
        "message": f"consumer .venv stack is incomplete: {reason}; repair with `{repair}`.",
    }


def _gitonly_mcp_tools_step_needs_repair(step: object) -> bool:
    """True when a receipt row should be retried by gitonly repair.

    Covers deferred offline rows and failed+abort rows. After ROUND 5 the
    gitonly hard abort runs *after* surfaces/configs are on disk, so repair
    retries tools in place (not a bare-tree full install re-run).
    """
    if not isinstance(step, dict) or step.get("step") != "gitonly_mcp_tools":
        return False
    status = step.get("status")
    if status == "deferred":
        return True
    return status == "failed" and step.get("criticality") == "abort"


def _repair_embeddings_mode(target: Path, policy: EmbeddingPolicyRead) -> str:
    """Honor a disabled install receipt before considering operator policy."""
    if policy.embeddings_mode == "disabled":
        return "disabled"
    if policy.status == "ok":
        return "disabled" if policy.embeddings_policy == "off" else "verified"
    return _gitonly_tool_embeddings_mode(target, "unspecified")


def _install_repair_options(
    retry: Callable[..., tuple[list[Finding], list[Finding]]], *, no_embeddings: bool
) -> dict[str, bool]:
    """Keep legacy three-argument retries callable during a one-run opt-out."""
    if not no_embeddings:
        return {}
    parameters = inspect.signature(retry).parameters.values()
    if any(
        param.kind is inspect.Parameter.VAR_KEYWORD
        or (
            param.name == "no_embeddings"
            and param.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
        )
        for param in parameters
    ):
        return {"no_embeddings": True}
    return {}


def _repair_deferred_install_steps(
    target: Path,
    manifest: dict[str, object],
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
    *,
    no_embeddings: bool = False,
) -> tuple[list[Finding], list[Finding]]:
    """Retry receipt-marked deferred (and gitonly failed+abort) install steps.

    Recovery-Oriented Computing: deferred offline steps, plus the gitonly
    hard-abort row after ROUND 5 surface materialization, converge by
    re-running the same ``_install_gitonly_mcp_tools`` path — not a full
    install re-run (presync premise of a bare tree does not apply).

    Returns ``(repaired, skipped)``. ``install_step_repair`` means a repair
    actually converged; non-convergence uses ``install_step_repair_skipped``
    so the operator CLI does not print a false "repaired" line (ROUND 7 / D1).
    """
    steps = manifest.get("install_steps")
    if not isinstance(steps, list):
        return [], []
    deferred = {step.get("step") for step in steps if isinstance(step, dict) and step.get("status") == "deferred"}
    gitonly_needs_repair = any(_gitonly_mcp_tools_step_needs_repair(step) for step in steps)
    repaired: list[Finding] = []
    skipped: list[Finding] = []

    # ROUND 6 / D3 + ROUND 7 / D1+D2: empty servers must still surface
    # non-convergence for gitonly *and* prewarm, as skipped (not repaired).
    if not mcp_servers:
        if gitonly_needs_repair:
            skipped.append(
                {
                    "kind": "install_step_repair_skipped",
                    "path": "gitonly_mcp_tools",
                    "detail": (
                        "repair cannot proceed without MCP server config "
                        "(mcp_servers empty or missing); supply .mcp.json "
                        "or pass --mcp-servers; gitonly receipt row left "
                        "unchanged"
                    ),
                }
            )
        if "prewarm_uvx_mcp" in deferred:
            skipped.append(
                {
                    "kind": "install_step_repair_skipped",
                    "path": "prewarm_uvx_mcp",
                    "detail": (
                        "repair cannot proceed without MCP server config "
                        "(mcp_servers empty or missing); supply .mcp.json "
                        "or pass --mcp-servers; prewarm receipt row left "
                        "unchanged"
                    ),
                }
            )
        return repaired, skipped

    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock

    def persist_observations(*updated_fields: str) -> None:
        with _bootstrap_writer_lock(target):
            latest = _load_manifest(target, for_partial_write=True)
            for key in ("install_steps", *updated_fields):
                if key in manifest:
                    latest[key] = manifest[key]
                else:
                    latest.pop(key, None)
            _persist_install_manifest_bytes(target, latest)

    if "prewarm_uvx_mcp" in deferred:
        from workbay_bootstrap.external import reset_offline_latch
        from workbay_bootstrap.gitonly_closure import GitonlySourceClosureError
        from workbay_bootstrap.install import _prewarm_uvx_mcp_envs

        reset_offline_latch()
        try:
            warmed = _prewarm_uvx_mcp_envs(target, mcp_servers)
        except GitonlySourceClosureError as refusal:
            # Source policy refusal: retrying cannot converge until the spec
            # names a git-only source; report it instead of crashing repair.
            warmed = []
            skipped.append({"kind": "install_step_repair_skipped", "path": "prewarm_uvx_mcp", "detail": str(refusal)})
        if warmed:
            for step in steps:
                if isinstance(step, dict) and step.get("step") == "prewarm_uvx_mcp":
                    step["status"] = "ok"
                    step.pop("reason", None)
                    step.pop("failure_class", None)
            manifest["prewarm_refs"] = list(warmed)
            # attach_to_manifest omits offline_latch when False; mirror that
            # convention rather than persisting an explicit false.
            manifest.pop("offline_latch", None)
            persist_observations("prewarm_refs", "offline_latch")
            repaired.append(
                {
                    "kind": "install_step_repair",
                    "path": "prewarm_uvx_mcp",
                    "detail": f"prewarmed {len(warmed)} package ref(s)",
                }
            )
        elif not any(item["path"] == "prewarm_uvx_mcp" for item in skipped):
            # ROUND 7 / D2: empty prewarm result is non-convergence, not silence.
            skipped.append(
                {
                    "kind": "install_step_repair_skipped",
                    "path": "prewarm_uvx_mcp",
                    "detail": (
                        "prewarm produced no package refs; repair did not "
                        "converge; re-run when online or after MCP package "
                        "pins are available"
                    ),
                }
            )
    if gitonly_needs_repair:
        # Best-effort twin of prewarm for deferred offline rows, and the
        # ROUND 5 converger for failed+abort gitonly rows: surfaces/configs
        # already describe a non-bare tree, so retry tools only.
        import subprocess

        from workbay_bootstrap.external import (
            DeferredExternalCall,
            ExternalCallTimeout,
            reset_offline_latch,
        )
        from workbay_bootstrap.install import (
            _append_unknown_front_door_receipt_step,
            _GitonlyMcpInstallResult,
            _install_gitonly_mcp_tools,
            _resolve_gitonly_member_specs,
        )

        reset_offline_latch()
        remote_url, remote_ref = _persisted_gitonly_closure_pin(manifest)
        member_specs = _resolve_gitonly_member_specs(
            target,
            source_kind=str(manifest.get("source_kind") or "git_overlay"),
            remote_url=remote_url,
            remote_ref=remote_ref,
        )
        installed: list[dict[str, str]] | None = None
        # Caller-owned so the receipt classification survives a uv failure
        # partway through the install (the raise would otherwise drop it).
        install_result = _GitonlyMcpInstallResult()
        install_failed = False
        unresolved_reason: str | None = None
        if not member_specs:
            # Application grounding still missing (ROUND 6 / D1): selected
            # the row but cannot install. Never silent-no-op.
            unresolved_reason = (
                "application grounding still missing: "
                "no_resolvable_member_specs; repair did not converge; "
                "restore a grounded git overlay, package --source path, "
                "or front-door uv-receipt pin"
            )
        else:
            embeddings_mode = "disabled"
            if not no_embeddings:
                embeddings_mode = _repair_embeddings_mode(target, load_embeddings_policy(target))
            try:
                installed = _install_gitonly_mcp_tools(
                    target,
                    member_specs=member_specs,
                    embeddings_mode=embeddings_mode,
                    result=install_result,
                )
            except DeferredExternalCall as exc:
                # ROUND 7 / D4: offline latch is intentional deferral, not a
                # system failure — send the operator to "re-run when online".
                install_failed = True
                unresolved_reason = (
                    f"offline during gitonly repair "
                    f"({type(exc).__name__}: {exc or 'deferred'}); "
                    f"repair did not converge; re-run when online"
                )
            except (
                subprocess.CalledProcessError,
                ExternalCallTimeout,
                OSError,
            ) as exc:
                # Still failing: leave the receipt as-is but surface an
                # observable non-repair result (D1).
                install_failed = True
                unresolved_reason = (
                    f"retryable system failure during gitonly repair "
                    f"({type(exc).__name__}: {exc or 'failed'}); "
                    f"repair did not converge"
                )
            except Exception as exc:
                # ROUND 7 / D3: KeyError / RuntimeError / ValueError from the
                # install path must not abort the whole doctor/repair walk.
                install_failed = True
                unresolved_reason = (
                    f"retryable system failure during gitonly repair "
                    f"({type(exc).__name__}: {exc or 'failed'}); "
                    f"repair did not converge"
                )
        if installed is not None and not install_failed:
            # Classification lives on the result object; list() keeps only rows.
            # A result without it is passed on as None, never defaulted to a
            # clean value: the producer records the missing classification.
            receipt_classification = getattr(installed, "receipt_classification", None)
            receipt_error = getattr(installed, "receipt_error", None)
            # Defensive guard only (ROUND 7 claim correction): production
            # always returns one entry per GITONLY_MCP_PACKAGES or raises;
            # the ``is not None`` check avoids truthiness conflation of []
            # and is not a demonstrated reachable empty-success closure.
            for step in steps:
                if isinstance(step, dict) and step.get("step") == "gitonly_mcp_tools":
                    step["status"] = "ok"
                    step.pop("reason", None)
                    step.pop("failure_class", None)
                    step.pop("criticality", None)
            manifest["gitonly_mcp_tools"] = list(installed)
            _append_unknown_front_door_receipt_step(
                manifest,
                receipt_classification,
                receipt_error if isinstance(receipt_error, str) else None,
            )
            # attach_to_manifest omits offline_latch when False; mirror that
            # convention rather than persisting an explicit false.
            manifest.pop("offline_latch", None)
            persist_observations("gitonly_mcp_tools", "offline_latch")
            repaired.append(
                {
                    "kind": "install_step_repair",
                    "path": "gitonly_mcp_tools",
                    "detail": f"installed {len(installed)} git-only MCP tool(s)",
                }
            )
        elif unresolved_reason is not None:
            # ROUND 7 / D1: selection without convergence is skipped, not
            # repaired — kind must match so CLI polarity is correct.
            skipped.append(
                {
                    "kind": "install_step_repair_skipped",
                    "path": "gitonly_mcp_tools",
                    "detail": unresolved_reason,
                }
            )
            if install_result.receipt_classification is not None:
                # The install got as far as classifying the front-door receipt
                # before it failed: keep that evidence (unknown stays recorded,
                # a now-readable receipt clears an older record). The gitonly
                # row is left untouched so it stays retryable.
                steps_before = json.dumps(steps)
                _append_unknown_front_door_receipt_step(
                    manifest,
                    install_result.receipt_classification,
                    install_result.receipt_error,
                )
                if json.dumps(steps) != steps_before:
                    persist_observations()
    return repaired, skipped


def _repair_failed_presync_install(
    target: Path,
    manifest: dict[str, object],
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
    *,
    no_embeddings: bool = False,
) -> tuple[list[Finding], list[Finding]]:
    """Converge a presync-abort snapshot by re-running the full install
    (internal, S6-02).

    A failed ``presync_local_mcp`` aborts ``execute_install_plan`` BEFORE any
    surface/config/generator/init-state work, so the abort snapshot describes
    an incomplete install. Flipping the receipt step in place would produce a
    manifest that lies about a half-built tree; the only honest convergence
    is a full install re-run from the snapshot's recorded inputs, whose fresh
    manifest supersedes the snapshot. On a still-failing presync the re-run
    aborts again and rewrites an equivalent snapshot — no dummy writes.

    Returns ``(repaired, skipped)`` finding lists in the doctor shape.
    """
    steps = manifest.get("install_steps")
    if not isinstance(steps, list):
        return [], []
    failed_presync = any(
        isinstance(step, dict) and step.get("step") == "presync_local_mcp" and step.get("status") == "failed"
        for step in steps
    )
    if not failed_presync:
        return [], []
    if mcp_servers is None:
        return [], [
            {
                "kind": "install_step_repair_skipped",
                "path": "presync_local_mcp",
                "detail": ("abort snapshot lacks recoverable MCP server mapping; pass --mcp-servers"),
            }
        ]
    source_kind = str(manifest.get("source_kind") or "git_overlay")
    remote_url = manifest.get("remote_url")
    if source_kind != "git_overlay" or not remote_url:
        return [], [
            {
                "kind": "install_step_repair_skipped",
                "path": "presync_local_mcp",
                "detail": (f"abort snapshot lacks re-runnable git-overlay install inputs (source_kind={source_kind})"),
            }
        ]
    try:
        profile = _recorded_profile(manifest)
    except RecordedProfileError as exc:
        # Refuse before the re-run touches the tree: widening the snapshot's
        # profile to ``all`` would install surfaces the operator never chose.
        return [], [
            {
                "kind": "install_step_repair_skipped",
                "path": "presync_local_mcp",
                "detail": str(exc),
            }
        ]
    from workbay_bootstrap.install import _lock_install_writer, install
    from workbay_bootstrap.install_receipt import InstallExecutionError

    remote_ref = str(manifest.get("remote_ref") or "main")
    try:
        # Read the receipt and operator policy under the replay's writer lock.
        with _lock_install_writer(target):
            prior = _load_manifest(target, for_partial_write=True)
            policy = require_readable_policy(load_embeddings_policy(target))
            prior_mode = prior.get("embeddings_mode", "unspecified")
            if prior_mode != policy.embeddings_mode:
                raise EmbeddingPolicyError("Invalid embeddings mode in the current install receipt.")
            # An unspecified mode inherits the receipt. The opt-out applies
            # to tool installation for this replay.
            install(
                target=target,
                remote_url=str(remote_url),
                remote_ref=remote_ref,
                mcp_servers=mcp_servers,
                profile=profile,
                enforce_required_surfaces=False,
                embeddings_mode="unspecified",
                execution_mode="inherit",
                no_embeddings=no_embeddings or prior_mode == "disabled",
                finalize_embeddings=False,
                verify_mcp=False,
            )
    except (EmbeddingPolicyError, InstallExecutionError) as exc:
        return [], [
            {
                "kind": "install_step_repair_skipped",
                "path": "presync_local_mcp",
                "detail": f"install re-run still failing: {exc}",
            }
        ]
    fresh = _load_manifest(target)
    steps_after = fresh.get("install_steps")
    presync_ok = isinstance(steps_after, list) and any(
        isinstance(step, dict) and step.get("step") == "presync_local_mcp" and step.get("status") == "ok"
        for step in steps_after
    )
    if not presync_ok:
        return [], [
            {
                "kind": "install_step_repair_skipped",
                "path": "presync_local_mcp",
                "detail": "install re-run completed without presync convergence",
            }
        ]
    return [
        {
            "kind": "install_step_repair",
            "path": "presync_local_mcp",
            "detail": "full install re-run converged presync abort snapshot",
        }
    ], []


_UPDATE_HINT = "run `make workbay-update` (or `workbay-bootstrap update`)"


def _doctor_package_versions(manifest: dict[str, Any]) -> list[Finding]:
    """Offline package/stack version checks for package-source installs
    (internal).

    - ``package_drift`` — installed workbay-system wheel differs from (or
      is missing vs) ``manifest.package_version``: the overlay no longer
      matches the environment that should have produced it.
    - ``stack_drift`` — the installed anchor or any recorded ``stack_members``
      distribution differs from / is missing vs its recorded exact version.
    - ``stack_provenance_missing`` — legacy package manifest without stack
      fields; informational, backfilled by the next package update.
    """
    source_kind = str(manifest.get("source_kind") or "git_overlay")
    if source_kind != "package":
        return []
    findings: list[Finding] = []

    def installed_version(distribution: str) -> str | None:
        try:
            return importlib_metadata.version(distribution)
        except importlib_metadata.PackageNotFoundError:
            return None

    recorded = manifest.get("package_version")
    installed = installed_version("workbay-system")
    if installed is None:
        findings.append(
            {
                "kind": "package_drift",
                "path": "workbay-system",
                "detail": (f"workbay-system not installed (manifest recorded {recorded}) — {_UPDATE_HINT}"),
            }
        )
    elif recorded and installed != recorded:
        findings.append(
            {
                "kind": "package_drift",
                "path": "workbay-system",
                "detail": (f"installed {installed} != manifest {recorded} — {_UPDATE_HINT}"),
            }
        )

    stack_distribution = manifest.get("stack_distribution")
    if not stack_distribution:
        findings.append(
            {
                "kind": "stack_provenance_missing",
                "path": BOOTSTRAP_MANIFEST_NAME,
                "severity": "info",
                "detail": (
                    "package manifest predates stack provenance; the next "
                    "package update backfills stack_distribution/"
                    "stack_version/stack_members"
                ),
            }
        )
        return findings

    for finding in _stack_member_drift_findings(manifest, version_lookup=installed_version):
        findings.append(
            {
                **finding,
                "detail": f"{finding['detail']} — {_UPDATE_HINT}",
            }
        )

    return findings


def _import_installed_drift(
    target: Path | None = None,
) -> Callable[..., dict[str, tuple[str, str]]] | None:
    """Load ``scripts/version_of_drift.installed_drift`` when monorepo scripts exist.

    Resolution is anchored on the doctor ``target`` — ``<target>/scripts/
    version_of_drift.py`` — so an *installed* bootstrap copy (site-packages,
    uv tool) still finds the detector when doctoring the monorepo, while any
    other target (consumer workspace, hermetic tmp dir) is deterministically
    inert regardless of where this module's file lives. Loaded via an isolated
    module spec, and a stray ``version_of_drift`` elsewhere on ``sys.path``
    cannot shadow the real one. The loaded module inserts its own directory into
    ``sys.path`` at import time (load-bearing for its ``workspace_members``
    sibling import); that side effect is contained here — ``sys.path`` is
    snapshot before and restored after ``exec_module`` — so this call leaves
    ``sys.path`` unchanged. Returns ``None`` when the detector is unavailable so
    doctor can degrade instead of crashing.
    """
    if target is None:
        return None
    try:
        script = Path(target) / "scripts" / "version_of_drift.py"
        if not script.is_file():
            return None
        spec = importlib.util.spec_from_file_location("_workbay_bootstrap_version_of_drift", script)
        if spec is None or spec.loader is None:
            return None
        module = importlib.util.module_from_spec(spec)
        # version_of_drift.py inserts its own dir into sys.path at import time
        # (load-bearing for its workspace_members sibling import). Contain that
        # side effect: snapshot and restore sys.path around exec_module so the
        # doctor probe leaves the process sys.path unchanged (docstring claim).
        _sys_path_snapshot = list(sys.path)
        try:
            spec.loader.exec_module(module)
        finally:
            sys.path[:] = _sys_path_snapshot
        return module.installed_drift
    except Exception:  # noqa: BLE001 — degrade path; never crash doctor
        return None


def _doctor_version_of_skew(
    target: Path | None = None,
    *,
    resolver: Callable[[str], str | None] | None = None,
    _probe: Callable[..., dict[str, tuple[str, str]]] | None = None,
) -> list[Finding]:
    """Surface installed-vs-pyproject ``version_of`` skew for this interpreter.

    Reuses ``scripts/version_of_drift.installed_drift`` (do not reimplement),
    located from the doctor ``target`` (monorepo root) or not at all: a target
    without ``scripts/version_of_drift.py`` (consumer workspace, hermetic tmp
    dir) yields no probe and no findings, keeping non-monorepo doctors inert.
    Findings use severity ``error`` so CLI exit is non-zero. The message names
    ``sys.executable``: the probe covers only the current interpreter ([OBS-08]);
    cross-interpreter pyenv coverage stays with ``check-version-drift-pyenv``.
    """
    try:
        if _probe is not None:
            drift = _probe(resolver=resolver) if resolver is not None else _probe()
        else:
            probe = _import_installed_drift(target)
            if probe is None:
                return []
            drift = probe(resolver=resolver) if resolver is not None else probe()
    except Exception:  # noqa: BLE001 — import/probe failure must not crash doctor
        return []

    if not drift:
        return []

    interpreter = sys.executable
    findings: list[Finding] = []
    for dist_name, (installed, declared) in sorted(drift.items()):
        findings.append(
            {
                "kind": "version_of_skew",
                "path": dist_name,
                "severity": "error",
                "detail": (
                    f"{dist_name}: installed metadata {installed!r} != "
                    f"pyproject declared {declared!r} under interpreter "
                    f"{interpreter} (current-interpreter probe only — not a "
                    f"global all-clear; cross-interpreter pyenv coverage is "
                    f"check-version-drift-pyenv). Prefer doctor / "
                    f"src-provisioning over reinstall band-aids."
                ),
            }
        )
    return findings


_EMBEDDINGS_RUNTIME_MODULES = ("numpy", "onnxruntime", "tokenizers")
_HANDOFF_EMBEDDINGS_DECL = "mcp-workbay-handoff[embeddings]"
_EMBEDDINGS_RUNTIME_REMEDY = (
    "from the workspace root run `uv sync --group dev` "
    "(installs mcp-workbay-handoff[embeddings] into the root .venv), then "
    "`make backfill-handoff-embeddings` "
    "(equivalent: `python -m workbay_handoff_mcp.scripts.backfill_concept_embeddings`), "
    "then restart the handoff MCP server (operator-owned)"
)


def _target_declares_handoff_embeddings_extra(target: Path) -> bool:
    """True when root pyproject dependency-groups pin the handoff embeddings extra.

    Only monorepo roots that declare the durable sync path activate the runtime
    drift facet; consumer workspaces stay inert (no monorepo-sync remedy spam).
    """
    pyproject = Path(target) / "pyproject.toml"
    if not pyproject.is_file():
        return False
    try:
        payload = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError, UnicodeDecodeError):
        return False
    groups = payload.get("dependency-groups") or {}
    if not isinstance(groups, dict):
        return False
    for entries in groups.values():
        if not isinstance(entries, list):
            continue
        if _HANDOFF_EMBEDDINGS_DECL in {str(item) for item in entries}:
            return True
    return False


def _probe_embeddings_runtime_modules(interpreter: str) -> list[str]:
    """Return missing embeddings-runtime module names under ``interpreter``.

    Empty list means all of numpy/onnxruntime/tokenizers import successfully
    *or* the probe was inconclusive (infrastructure failure — OSError /
    timeout). Callers must treat empty as "no warning finding", never as a
    confirmed healthy install when a timeout is possible; doctor only warns on
    a positive missing-module result (OBS-04: probe infra ≠ missing dep).

    Uses a short subprocess probe so the doctor inspects the *serving*
    interpreter (root ``.venv`` / mcp_launch path), not the doctor process.
    """
    _status, missing, _reason = _probe_embeddings_runtime_status(interpreter)
    return missing


def _probe_embeddings_runtime_status(interpreter: str) -> tuple[str, list[str], str]:
    """Distinguish missing runtime modules from an inconclusive import probe."""
    import subprocess

    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    if not interpreter:
        return "missing", list(_EMBEDDINGS_RUNTIME_MODULES), ""
    # Import each module independently so the finding can name which are absent.
    missing: list[str] = []
    for name in _EMBEDDINGS_RUNTIME_MODULES:
        try:
            proc = run_external(
                [interpreter, "-c", f"import {name}"],
                call_class="probe",
                check=False,
                capture_output=True,
                text=True,
                timeout_override=30,
            )
            if int(proc.returncode) != 0:
                missing.append(name)
        except (ExternalCallTimeout, subprocess.TimeoutExpired):
            return "inconclusive", [], "probe_timeout"
        except OSError:
            return "inconclusive", [], "probe_oserror"
    return ("missing" if missing else "ok"), missing, ""


class EmbeddingsFacetMiss(str, Enum):
    """Why the shared embeddings preamble declined to run a facet."""

    DISABLED = "disabled"
    UNDECLARED = "undeclared"
    UNREADABLE = "unreadable"
    IMPORT_FAILED = "import-failed"


@dataclass(frozen=True)
class EmbeddingsFacetPreamble:
    """Resolved target, or a typed miss — never collapse I/O failure to opt-out."""

    target: Path | None = None
    miss: EmbeddingsFacetMiss | None = None
    detail: str | None = None


def _embeddings_facet_preamble(target: Path) -> EmbeddingsFacetPreamble:
    """Return resolved ``target`` when embeddings doctor facets should run.

    Shared by runtime-drift, artifacts and backfill-gap so the gate/declare
    short-circuit cannot drift. Callers must treat ``UNREADABLE`` /
    ``IMPORT_FAILED`` as distinct from intentional disable or an undeclared
    extra.

    The disable rule has exactly one owner:
    ``embedding_backfill_doctor._doctor_embeddings_disabled``, which reads
    ``merge_embedding_env`` (nonempty-process-overlay, quote stripping) — the
    same parser the backfill CLI applies and the action note probes. Bootstrap's
    presence-OR ``embeddings_disabled() or embeddings_gate_disabled_from_file()``
    check disagreed with it on a quoted file value or an empty process overlay
    (CL0816-SEMRET-R3REV-claude-04), and the two facets are co-emitted from the
    same ``doctor()`` call.
    """
    target = Path(target).resolve()
    try:
        from workbay_bootstrap.embedding_provision import embedding_env_path
    except Exception as exc:  # noqa: BLE001 — distinguish fail from opt-out
        return EmbeddingsFacetPreamble(
            miss=EmbeddingsFacetMiss.IMPORT_FAILED,
            detail=f"embedding provision import failed: {type(exc).__name__}: {exc}",
        )
    env_path = embedding_env_path(target)
    if env_path.exists() and not env_path.is_file():
        return EmbeddingsFacetPreamble(
            miss=EmbeddingsFacetMiss.UNREADABLE,
            detail="embedding.env unreadable: not a file",
        )
    if env_path.exists():
        # Readability is a *separate fact* from the disable rule, and it has to
        # be probed here: the delegate below routes through
        # ``_doctor_embedding_env_map``, which deliberately swallows
        # ``(OSError, UnicodeDecodeError)`` and returns ``{}`` so an unreadable
        # env file cannot be mislabelled as an unreadable handoff.db. That
        # swallow makes an unreadable gate file indistinguishable from an
        # absent one, which would report a broken probe as a measured-clean
        # corpus. Fail closed here instead (SECD-05).
        try:
            env_path.read_text(encoding="utf-8")
        except (PermissionError, UnicodeDecodeError, OSError) as exc:
            return EmbeddingsFacetPreamble(
                miss=EmbeddingsFacetMiss.UNREADABLE,
                detail=f"embedding.env unreadable: {type(exc).__name__}: {exc}",
            )
    from workbay_bootstrap.embedding_backfill_doctor import (
        _doctor_embeddings_disabled,
        _EmbeddingEnvUnavailable,
    )

    try:
        if _doctor_embeddings_disabled(target):
            return EmbeddingsFacetPreamble(miss=EmbeddingsFacetMiss.DISABLED)
    except _EmbeddingEnvUnavailable as exc:
        # ``mcp-workbay-handoff`` is a dev-only dependency of this package, so an
        # absent parser is an absent instrument — not an opt-out
        # (CL0816-SEMRET-R3REV-claude-02).
        return EmbeddingsFacetPreamble(miss=EmbeddingsFacetMiss.IMPORT_FAILED, detail=str(exc))
    except (PermissionError, UnicodeDecodeError, OSError) as exc:
        return EmbeddingsFacetPreamble(
            miss=EmbeddingsFacetMiss.UNREADABLE,
            detail=f"embedding.env unreadable: {type(exc).__name__}: {exc}",
        )
    if not _target_declares_handoff_embeddings_extra(target):
        return EmbeddingsFacetPreamble(miss=EmbeddingsFacetMiss.UNDECLARED)
    return EmbeddingsFacetPreamble(target=target)


def _doctor_embeddings_runtime_drift(target: Path) -> list[Finding]:
    """Distinguish intentional embeddings gate-disable from runtime drift.

    - Gate disabled (``.workbay/embedding.env`` or process kill-switch) → silent
      (no warning; false alarms train operators to ignore real ones).
    - Unreadable gate file / env I/O errors → fail-safe silent (doctor must not
      crash the whole ``doctor()`` run).
    - Target does not declare ``mcp-workbay-handoff[embeddings]`` in a root
      dependency group → inert (consumer / non-monorepo).
    - Gate enabled + serving interpreter cannot import numpy/onnxruntime/
      tokenizers → ``warning`` naming the probed interpreter and the durable
      remedy (``uv sync --group dev``, backfill, operator-owned restart).
    - Probe infrastructure failure (timeout / OSError) → silent (OBS-04), not
      a missing-module warning.
    """
    resolved = _embeddings_facet_preamble(target)
    if resolved.target is None:
        return []
    target = resolved.target

    interpreter = _resolve_hook_healed_python(target)
    if not interpreter:
        return []

    try:
        missing = _probe_embeddings_runtime_modules(interpreter)
    except Exception:  # noqa: BLE001 — probe failure must not crash doctor
        return []
    if not missing:
        return []

    missing_label = ", ".join(missing)
    return [
        {
            "kind": "embeddings_runtime_drift",
            "path": interpreter,
            "severity": "warning",
            "message": (
                f"embeddings runtime drift under serving interpreter {interpreter}: "
                f"missing modules ({missing_label}). Durable remedy: "
                f"{_EMBEDDINGS_RUNTIME_REMEDY}"
            ),
        }
    ]


def _sqlite_readonly_uri(db_path: Path) -> str:
    """``file:`` URI that keeps ``mode=ro`` even when the path contains ``?``/``#``.

    An unencoded ``file:{path}?mode=ro`` truncates at the first ``?`` or ``#``,
    drops the read-only flag, and can create a *different* writable file.
    """
    from urllib.parse import quote

    return f"file:{quote(Path(db_path).resolve().as_posix(), safe='/')}?mode=ro"


def _connect_sqlite_readonly(db_path: Path) -> Any:
    import sqlite3

    return sqlite3.connect(_sqlite_readonly_uri(db_path), uri=True)


def _import_uv_tool_schema_drift(
    target: Path | None = None,
) -> Callable[..., dict[str, tuple[int, int]]] | None:
    """Load ``scripts/uv_tool_schema_drift.installed_drift`` when monorepo scripts exist.

    Anchored on the doctor ``target`` — ``<target>/scripts/uv_tool_schema_drift.py``
    — so an installed bootstrap copy still finds the detector when doctoring the
    monorepo. Isolated module-spec load; ``sys.path`` snapshot/restore mirrors
    :func:`_import_installed_drift` so the probe leaves the process path
    unchanged. Returns ``None`` when unavailable so doctor degrades instead of
    crashing (consumer workspaces, hermetic tmp dirs).
    """
    module = _load_uv_tool_schema_drift_module(target)
    if module is None:
        return None
    return module.installed_drift


def _import_uv_tool_floor_drift(
    target: Path | None = None,
) -> Callable[..., dict[str, tuple[str, int | None, int | None]]] | None:
    """Load ``scripts/uv_tool_schema_drift.installed_floor_drift`` when available."""
    module = _load_uv_tool_schema_drift_module(target)
    if module is None:
        return None
    return getattr(module, "installed_floor_drift", None)


def _load_uv_tool_schema_drift_module(target: Path | None = None) -> object | None:
    """Isolated load of ``scripts/uv_tool_schema_drift`` for doctor probes."""
    if target is None:
        return None
    try:
        script = Path(target) / "scripts" / "uv_tool_schema_drift.py"
        if not script.is_file():
            return None
        spec = importlib.util.spec_from_file_location("_workbay_bootstrap_uv_tool_schema_drift", script)
        if spec is None or spec.loader is None:
            return None
        module = importlib.util.module_from_spec(spec)
        _sys_path_snapshot = list(sys.path)
        try:
            spec.loader.exec_module(module)
        finally:
            sys.path[:] = _sys_path_snapshot
        return module
    except Exception:  # noqa: BLE001 — degrade path; never crash doctor
        return None


def _doctor_uv_tool_schema_skew(
    target: Path | None = None,
    *,
    _probe: Callable[..., dict[str, tuple[int, int]]] | None = None,
    _floor_probe: (Callable[..., dict[str, tuple[str, int | None, int | None]]] | None) = None,
) -> list[Finding]:
    """Surface vendored schema/floor skew in installed uv tools (REV-A-002).

    Reuses ``scripts/uv_tool_schema_drift.installed_drift`` and
    ``installed_floor_drift`` (do not reimplement). A target without the
    monorepo script yields no probe and no findings. Severity ``error`` so CLI
    exit is non-zero. Remediation names ``make sync-uv-tool-schema-drift``.
    Floor ABSENT is a distinct finding from floor DIFFER [OBS-08].
    """
    findings: list[Finding] = []
    probed_subject = str(Path(target).resolve()) if target is not None else "uv-tools"
    try:
        if _probe is not None:
            drift = _probe()
        else:
            probe = _import_uv_tool_schema_drift(target)
            if probe is None:
                drift = {}
            else:
                drift = probe(repo=Path(target) if target is not None else None)
    except Exception as exc:  # noqa: BLE001 — probe failure must not crash doctor
        findings.append(
            {
                "kind": "uv_tool_schema_probe_unavailable",
                "path": probed_subject,
                "severity": "error",
                "detail": (
                    f"uv-tool schema drift probe could not determine an answer: "
                    f"{type(exc).__name__}: {exc}. This is NOT a clean result — "
                    f"the probe failed. Investigate before trusting this facet."
                ),
            }
        )
        drift = {}

    for tool_name, (installed, source) in sorted(drift.items()):
        findings.append(
            {
                "kind": "uv_tool_schema_skew",
                "path": tool_name,
                "severity": "error",
                "detail": (
                    f"{tool_name}: uv-tool vendored HANDOFF_SCHEMA_VERSION "
                    f"{installed} != in-tree source {source}. Isolated tool "
                    f"envs are outside the root .venv gates (REV-A-002). "
                    f"Reinstall drifted tools from the working tree: "
                    f"make sync-uv-tool-schema-drift"
                ),
            }
        )

    try:
        if _floor_probe is not None:
            floor_drift = _floor_probe()
        else:
            floor_probe = _import_uv_tool_floor_drift(target)
            if floor_probe is None:
                floor_drift = {}
            else:
                floor_drift = floor_probe(repo=Path(target) if target is not None else None)
    except Exception as exc:  # noqa: BLE001 — probe failure must not crash doctor
        findings.append(
            {
                "kind": "uv_tool_schema_probe_unavailable",
                "path": probed_subject,
                "severity": "error",
                "detail": (
                    f"uv-tool schema drift probe could not determine an answer: "
                    f"{type(exc).__name__}: {exc}. This is NOT a clean result — "
                    f"the probe failed. Investigate before trusting this facet."
                ),
            }
        )
        floor_drift = {}

    for tool_name, (status, installed_floor, source_floor) in sorted(floor_drift.items()):
        if status == "absent":
            detail = (
                f"{tool_name}: uv-tool vendored MIN_COMPATIBLE_READER_VERSION "
                f"absent (in-tree floor {source_floor}). Isolated tool envs "
                f"are outside the root .venv gates (REV-A-002). Reinstall "
                f"drifted tools from the working tree: "
                f"make sync-uv-tool-schema-drift"
            )
        else:
            detail = (
                f"{tool_name}: uv-tool vendored MIN_COMPATIBLE_READER_VERSION "
                f"{installed_floor} != in-tree floor {source_floor}. Isolated "
                f"tool envs are outside the root .venv gates (REV-A-002). "
                f"Reinstall drifted tools from the working tree: "
                f"make sync-uv-tool-schema-drift"
            )
        findings.append(
            {
                "kind": "uv_tool_reader_floor_skew",
                "path": tool_name,
                "severity": "error",
                "detail": detail,
            }
        )
    return findings


def _doctor_source_kind_materialization_drift(target: Path, manifest: Mapping[str, object]) -> list[Finding]:
    """Report when manifest ``source_kind`` disagrees with physical overlay."""
    source_kind = str(manifest.get("source_kind") or "git_overlay")
    clone_git = target.joinpath(*CLONE_SUBDIR) / ".git"
    findings: list[Finding] = []
    surfaces = manifest.get("surfaces") or []
    shared_symlinks = [
        entry.get("path", "")
        for entry in surfaces
        if isinstance(entry, dict)
        and entry.get("source") == "shared"
        and (target / str(entry.get("path", ""))).is_symlink()
    ]
    if source_kind == "package" and (clone_git.exists() or shared_symlinks):
        findings.append(
            {
                "kind": "source_kind_drift",
                "path": BOOTSTRAP_MANIFEST_NAME,
                "message": (
                    "manifest records source_kind=package but the overlay is "
                    "clone/symlink-backed; reconcile with "
                    "`make dogfood DOGFOOD_SOURCE=worktree` or "
                    "`make dogfood DOGFOOD_SOURCE=package` after removing "
                    ".workbay/remote."
                ),
            }
        )
    elif source_kind == "worktree" and clone_git.exists():
        findings.append(
            {
                "kind": "source_kind_drift",
                "path": BOOTSTRAP_MANIFEST_NAME,
                "message": (
                    "manifest records source_kind=worktree but "
                    ".workbay/remote/.git still exists; reconcile with "
                    "`make dogfood DOGFOOD_SOURCE=worktree`."
                ),
            }
        )
    elif source_kind == "git_overlay" and not clone_git.exists():
        for entry in surfaces:
            if not isinstance(entry, dict) or entry.get("source") != "shared":
                continue
            surface = entry.get("path", "")
            link = target / str(surface)
            if link.is_symlink():
                findings.append(
                    {
                        "kind": "source_kind_drift",
                        "path": BOOTSTRAP_MANIFEST_NAME,
                        "message": (
                            "manifest records source_kind=git_overlay but no "
                            "managed clone exists while shared surfaces are "
                            "symlinked; reconcile with "
                            "`make dogfood DOGFOOD_SOURCE=git_overlay`."
                        ),
                    }
                )
                break
    return findings


def _resolve_installed_overlay_root(target: Path, manifest: Mapping[str, object]) -> Path:
    """Return the on-disk overlay source root for an installed target."""
    source_kind = str(manifest.get("source_kind") or "git_overlay")
    if source_kind == "package":
        # Package installs never persist an overlay path in the manifest (the
        # installer records only `package_version` + stack provenance). The
        # payload is re-resolved fresh from the installed workbay-system
        # distribution via data_root(), matching exactly what install/update
        # materialize surfaces from. `_package_source_root(None)` does that.
        from workbay_bootstrap.install import _package_source_root

        return _package_source_root(None)
    if source_kind == "worktree":
        return target.resolve()
    return target.joinpath(*CLONE_SUBDIR)


def _doctor_dangling_managed_links(
    target: Path, manifest: Mapping[str, object], overlay_source_root: Path
) -> list[Finding]:
    findings: list[Finding] = []
    source_kind = str(manifest.get("source_kind") or "git_overlay")
    # Package-mode only. A package consumer copies its managed surfaces from the
    # workbay-system payload, so a dangling managed link there is genuinely
    # repairable by `repair --materialize-managed` (which re-resolves the payload
    # from data_root()). For a git_overlay consumer a dangling managed link means
    # the `.workbay/remote` clone/surface is missing — already owned by the
    # missing_clone / surface_drift facets, whose repair rebuilds the clone.
    # materialize would resolve from the (missing) overlay_source_root and be a
    # guaranteed no-op, so stay silent and let those facets own the git_overlay
    # case instead of emitting a duplicate finding pointing at a dead repair.
    if source_kind != "package":
        return findings
    for entry in manifest.get("surfaces") or []:
        if not isinstance(entry, dict) or entry.get("source") not in {
            "shared",
            "generated",
        }:
            continue
        surface = str(entry.get("path") or "")
        if not surface:
            continue
        link = target / surface
        if not link.is_symlink():
            continue
        try:
            raw_target = os.readlink(link)
        except OSError:
            raw_target = ""
        dangling = not link.exists()
        mounts_into_clone = _names_clone_subtree(raw_target)
        if not dangling and not mounts_into_clone:
            continue
        payload_source = overlay_source_root / surface
        # The facet flags two shapes: a still-live symlink mounting into the
        # `.workbay/remote` clone (a hybrid-mount surviving a package migration —
        # package mode should own every surface) and a plain dangling link
        # (readlink target simply missing, which also catches a stale symlink
        # whose clone/target has since been removed). Describe each accurately.
        reason = (
            "mounts into the .workbay/remote clone"
            if mounts_into_clone and not dangling
            else "points at a missing target"
        )
        findings.append(
            {
                "kind": "managed_link_dangling",
                "path": surface,
                "payload_source": str(payload_source),
                "message": (f"managed link {surface} {reason}; run `workbay repair --materialize-managed`"),
            }
        )
    return findings


def _uv_receipt_source(uv_tools_root: Path, name: str) -> tuple[str, str] | None:
    """Resolve a uv tool's live provenance from its ``uv-receipt.toml``.

    Returns ``("git", <url>)`` for a git-pinned install, ``("directory",
    <path>)`` for a local-path install, ``("unpinned", "")`` when the receipt
    was read and a matching requirement exists but carries neither key (the
    receipt holds no source provenance for the tool), or ``None`` when the
    receipt is missing, unparseable, or has no matching requirement.
    Never raises: one bad receipt must not fail the whole doctor facet.
    """
    receipt_path = uv_tools_root / name / "uv-receipt.toml"
    try:
        with receipt_path.open("rb") as handle:
            data = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError, ValueError):
        return None
    tool = data.get("tool")
    if not isinstance(tool, dict):
        return None
    requirements = tool.get("requirements")
    if not isinstance(requirements, list):
        return None
    for requirement in requirements:
        if not isinstance(requirement, dict):
            continue
        if str(requirement.get("name") or "") != name:
            continue
        git = requirement.get("git")
        if isinstance(git, str) and git:
            return ("git", git)
        directory = requirement.get("directory")
        if isinstance(directory, str) and directory:
            return ("directory", directory)
        # Matching requirement with neither key: the receipt was read but
        # carries no source provenance for the tool.
        return ("unpinned", "")
    return None


_GITONLY_LEDGER_REFRESH_NOTE = (
    "After reinstalling from the pinned ref, re-run `workbay install` to "
    "refresh the `gitonly_mcp_tools` ledger in the manifest."
)


def _doctor_gitonly_mcp_tool_sources(
    manifest: Mapping[str, object], *, uv_tools_root: Path | None = None
) -> list[Finding]:
    """Flag git-only MCP tools whose live install source is a local path.

    The manifest records each git-sourced MCP server as ``{name, from_spec}``
    (internal), but that block is an install-time
    snapshot: the source of truth for how a tool is *currently* installed is
    its uv receipt at ``<uv_tools_root>/<name>/uv-receipt.toml``. This audit
    resolves live provenance from the receipt (``[tool].requirements[].git``
    vs ``.directory``) and compares it with the manifest:

    - receipt git-pinned + manifest ``git+`` spec → clean;
    - receipt git-pinned but manifest still records a local path →
      ``gitonly_mcp_tool_manifest_drift`` (warning): provenance was corrected
      on disk, only the ledger is stale;
    - receipt records a local ``directory`` source →
      ``gitonly_mcp_tool_source`` naming the reinstall command;
    - receipt missing/unparseable → fall back to the manifest-snapshot
      judgment, noting the receipt could not be read;
    - receipt read but its matching requirement carries no source key → the
      same manifest-snapshot fallback, noting the receipt carries no source
      provenance for the tool (it was read fine).

    The audit only applies when the install's provenance is expected to be
    git-pinned. For ``source_kind == "worktree"`` (a local-source install of
    the overlay itself) a local-path source is the expected provenance, so no
    findings are emitted. Legacy name-only entries (bare strings) carry no
    source to audit and are skipped — back-compat with pre-slice-4 ledgers.

    ``uv_tools_root`` is injectable for tests; when ``None`` it resolves
    ``$UV_TOOL_DIR``, else ``~/.local/share/uv/tools``.
    """
    findings: list[Finding] = []
    # A worktree/local-source install expects local-path provenance: the
    # reproducibility audit does not apply.
    if str(manifest.get("source_kind") or "git_overlay") == "worktree":
        return findings
    if uv_tools_root is None:
        env_root = os.environ.get("UV_TOOL_DIR")
        uv_tools_root = Path(env_root) if env_root else Path.home() / ".local" / "share" / "uv" / "tools"
    for entry in manifest.get("gitonly_mcp_tools") or []:
        if not isinstance(entry, dict):
            # Legacy name-only entry: no from_spec recorded, nothing to audit.
            continue
        name = str(entry.get("name") or "")
        from_spec = str(entry.get("from_spec") or "")
        if not name or not from_spec:
            continue
        manifest_git_pinned = from_spec.startswith("git+")
        live_source = _uv_receipt_source(uv_tools_root, name)
        if live_source is not None and live_source[0] == "git":
            if manifest_git_pinned:
                # Receipt and manifest agree on a pinned git ref: clean.
                continue
            # Provenance was corrected on disk; only the manifest snapshot is
            # stale. Not a reproducibility defect — a ledger-refresh note.
            findings.append(
                {
                    "kind": "gitonly_mcp_tool_manifest_drift",
                    "path": name,
                    "severity": "warning",
                    "detail": (
                        f"{name} is installed from the pinned git ref "
                        f"'{live_source[1]}' per its live uv receipt, but the "
                        f"manifest still records the local path source "
                        f"'{from_spec}': provenance was corrected on disk. "
                        "Re-run `workbay install` to refresh the "
                        "`gitonly_mcp_tools` ledger in the manifest."
                    ),
                }
            )
            continue
        if live_source is not None and live_source[0] == "directory":
            reported_source = live_source[1]
            receipt_note = ""
        else:
            # Receipt missing/unreadable, or read but carrying no source
            # provenance for the tool: fall back to the manifest snapshot's
            # judgment either way, but word the note by cause.
            if manifest_git_pinned:
                continue
            reported_source = from_spec
            if live_source is not None and live_source[0] == "unpinned":
                receipt_note = (
                    " (the live uv receipt carries no source provenance for "
                    "the tool; judged from the manifest snapshot)"
                )
            else:
                receipt_note = " (the live uv receipt could not be read; judged from the manifest snapshot)"
        findings.append(
            {
                "kind": "gitonly_mcp_tool_source",
                "path": name,
                "severity": "warning",
                "detail": (
                    f"{name} was installed from a local path source "
                    f"'{reported_source}', not a pinned git ref; the install "
                    "is not reproducible. Reinstall from the pinned ref, e.g. "
                    "`uv tool install --no-sources --force --from "
                    f"git+<repo-url>@<tag>#subdirectory=packages/{name} {name}`. "
                    f"{_GITONLY_LEDGER_REFRESH_NOTE}{receipt_note}"
                ),
            }
        )
    return findings


def _doctor_ledger_baseline(target: Path) -> list[Finding]:
    """Compare policy to HEAD and inventory host fields in tracked ledgers."""
    from workbay_protocol.bootstrap_ledger_view import split_ledger

    try:
        indexed = (
            subprocess.run(
                ["git", "ls-files", "--error-unmatch", "--", BOOTSTRAP_MANIFEST_NAME],
                cwd=target,
                capture_output=True,
                check=False,
                timeout=30,
            ).returncode
            == 0
        )
        committed = subprocess.run(
            ["git", "show", f"HEAD:{BOOTSTRAP_MANIFEST_NAME}"],
            cwd=target,
            capture_output=True,
            check=False,
            timeout=30,
        )
        if not indexed and committed.returncode != 0:
            return []
    except (OSError, subprocess.TimeoutExpired):
        return []
    try:
        manifest = json.loads((target / BOOTSTRAP_MANIFEST_NAME).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []  # The ordinary manifest facet reports unreadable ledgers.
    if not isinstance(manifest, dict):
        return []
    findings: list[Finding] = []
    if committed.returncode == 0:
        try:
            baseline = json.loads(committed.stdout)
        except (ValueError, UnicodeDecodeError):
            baseline = None
        if not isinstance(baseline, dict):
            findings.append(
                {
                    "kind": "ledger_policy_baseline_invalid",
                    "path": BOOTSTRAP_MANIFEST_NAME,
                    "severity": "error",
                    "detail": "Cannot check policy drift against an invalid committed ledger at HEAD.",
                }
            )
        else:
            missing = object()
            keys = sorted(key for key in LEDGER_POLICY_KEYS if baseline.get(key, missing) != manifest.get(key, missing))
            if keys:
                findings.append(
                    {
                        "kind": "ledger_policy_drift",
                        "path": BOOTSTRAP_MANIFEST_NAME,
                        "severity": "error",
                        "detail": f"Policy drift from committed HEAD: {', '.join(keys)}",
                    }
                )
    tracked, _host = split_ledger(manifest)
    keys = sorted(key for key, value in manifest.items() if key not in tracked or tracked[key] != value)
    if keys:
        findings.append(
            {
                "kind": "ledger_host_facts_in_tracked",
                "path": BOOTSTRAP_MANIFEST_NAME,
                "severity": "info",
                "detail": (
                    f"host facts in tracked ledger: {', '.join(keys)}. "
                    "Re-run `workbay install` to migrate them to .workbay/host-receipt.json."
                ),
            }
        )
    return findings


def doctor(
    *,
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None = None,
    plugin_overrides: Path | None = None,
    include_embedding_state: bool = False,
    include_orca_remote_host: bool | None = None,
    verify_mcp_health: bool | None = None,
    verify_mcp_timeout_s: float = 60.0,
    include_harness_permissions: bool | None = None,
) -> list[Finding]:
    """Return drift findings for ``target``; see ``_doctor_findings`` for kinds.

    With ``include_embedding_state`` (the CLI ``doctor`` path) one more
    observability finding is appended on every branch:

    - ``host_footprint`` — read-only census of local WorkBay MCP stdio
      servers, coordinator sessions, attached remote turns and (under
      ``remote_only``) stray local test runs. ``severity`` is ``info`` when
      within budget or unmeasured and ``warning`` when over budget; the kind is
      never exit-gating. The full JSON report rides under ``host_footprint``.
      Like embedding state it stays off repair's drift loop.
    - ``control_plane_profile_unwired`` — only when the ledger explicitly sets
      ``control_plane_profile: "detached_lean"``. That field is a staged
      declaration install/update do not enforce yet, so doctor says so rather
      than silently ignoring the operator setting. ``status`` is
      ``not_yet_enforced``; ``mcp_profile_preview`` carries the
      ``resolve_mcp_profile_servers`` diff (servers kept and dropped) the
      profile would apply. Severity ``warning``, never exit-gating, and off
      repair's drift loop.

    ``verify_mcp_health`` boots every managed MCP server through
    ``mcp_health.verify_installed_mcp_servers`` (under
    ``verify_mcp_timeout_s``, CAL-02) and appends one ``mcp_health`` finding
    carrying the full report: ``info``/``ok`` when every probed server booted;
    ``warning``/``unverifiable`` (advisory, never exit-gating) when a recorded
    spec is an operator-customized command this gate cannot verify
    (``unsupported_launch_form``) and nothing really failed;
    ``warning``/``optional_degraded`` when only an optional server failed; and
    ``error``/``failed`` (exit-gating) when a required server really failed
    (timeout, handshake/resolve error, invalid or escaping spec …) or the
    manifest is unreadable / invalid (OBS-08, CAL-02). ``None`` runs it on the CLI path
    (``include_embedding_state``) unless ``WORKBAY_BOOTSTRAP_SKIP_MCP_VERIFY``
    is set; an explicit ``True`` / ``False`` always wins.

    ``include_harness_permissions`` appends the read-only harness permission
    facets of :func:`_doctor_harness_permissions` (``agy_permissions`` and
    ``permission_capability``; ``info``/``warning``, never exit-gating).
    ``None`` follows ``include_embedding_state``, so like embedding state they
    stay off repair's drift loop. They read, and never write,
    ``~/.gemini/antigravity-cli/settings.json``.

    ``include_orca_remote_host`` adds advisory Orca admission diagnostics.
    ``None`` follows ``include_embedding_state``, keeping them off repair's drift loop.
    """
    findings = _doctor_findings(
        target=target,
        mcp_servers=mcp_servers,
        plugin_overrides=plugin_overrides,
        include_embedding_state=include_embedding_state,
    )
    findings.extend(_doctor_git_hooks_path_guards(Path(target).resolve()))
    if include_embedding_state:
        resolved = Path(target).resolve()
        findings.append(_doctor_host_footprint(resolved))
        profile_finding = _doctor_control_plane_profile(resolved, mcp_servers)
        if profile_finding is not None:
            findings.append(profile_finding)
    if include_embedding_state if include_harness_permissions is None else include_harness_permissions:
        findings.extend(_doctor_harness_permissions(Path(target).resolve()))
    if _doctor_should_verify_mcp(verify_mcp_health, include_embedding_state=include_embedding_state):
        findings.append(_doctor_mcp_health(Path(target).resolve(), timeout_s=verify_mcp_timeout_s))
    if include_embedding_state if include_orca_remote_host is None else include_orca_remote_host:
        from workbay_bootstrap.orca_doctor import inspect_orca_remote_host

        findings.append(inspect_orca_remote_host(Path(target).resolve()))
    return findings


_SKIP_MCP_VERIFY_ENV = "WORKBAY_BOOTSTRAP_SKIP_MCP_VERIFY"


def _doctor_should_verify_mcp(verify_mcp_health: bool | None, *, include_embedding_state: bool) -> bool:
    """Explicit choice wins; ``None`` follows the CLI path minus operator opt-out."""
    if verify_mcp_health is not None:
        return bool(verify_mcp_health)
    if not include_embedding_state:
        return False
    return os.environ.get(_SKIP_MCP_VERIFY_ENV, "").strip().lower() not in {"1", "true", "yes"}


def _doctor_mcp_health(target: Path, *, timeout_s: float) -> Finding:
    """One typed ``mcp_health`` finding from a live boot of the managed servers."""
    from workbay_bootstrap.mcp_health import verify_installed_mcp_servers

    report = verify_installed_mcp_servers(target, timeout_s=timeout_s)
    finding: dict[str, Any] = {
        "kind": "mcp_health",
        "path": BOOTSTRAP_MANIFEST_NAME,
        "mcp_health": report.as_dict(),
    }
    manifest_failed = report.manifest_status not in ("ok", "absent")
    # A vacuous failure (nothing verified on a non-``ok`` ledger) with no
    # unverifiable spec to explain it stays a hard failure (fail closed).
    vacuous = not report.ok and not report.results
    if manifest_failed or report.hard_failed_server_ids or vacuous:
        finding.update(severity="error", status="failed", message=report.format_diagnostics())
    elif report.unverifiable_server_ids:
        # "Cannot verify" is not "failed to boot" (CAL-02 / API-09): advisory.
        finding.update(severity="warning", status="unverifiable", message=report.format_diagnostics())
    elif report.optional_warnings:
        finding.update(severity="warning", status="optional_degraded", message=report.format_diagnostics())
    else:
        booted = ", ".join(f"{r.server_id} ({r.tool_count} tools)" for r in report.results) or "none declared"
        finding.update(severity="info", status="ok", message=f"managed MCP servers booted: {booted}")
    return finding  # type: ignore[return-value]


def _doctor_control_plane_profile(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
) -> Finding | None:
    """Report an explicit ``detached_lean`` profile as not yet enforced.

    ``control_plane_profile`` is accepted by the ledger schema but install and
    update do not apply it yet. When the operator sets ``detached_lean`` this
    returns a non-gating finding with the server diff the profile would apply,
    computed by ``resolve_mcp_profile_servers``. The preview starts from the
    ``--mcp-servers`` map when one is given, otherwise from the ledger's
    recorded ``mcp_servers`` list. An absent, ``standard`` or unreadable
    profile returns ``None``; other doctor checks own ledger validity.
    """
    try:
        manifest = _load_manifest(target)
    except Exception:  # noqa: BLE001 - ledger validity is reported by other doctor checks
        return None
    if manifest.get("control_plane_profile") != "detached_lean":
        return None
    if mcp_servers is not None:
        source = "--mcp-servers"
        configured = [str(name) for name in mcp_servers]
    else:
        source = "ledger"
        recorded = manifest.get("mcp_servers")
        configured = [name for name in recorded if isinstance(name, str)] if isinstance(recorded, list) else []
    configured = list(dict.fromkeys(configured))
    kept = list(resolve_mcp_profile_servers("detached_lean", configured))
    dropped = [name for name in configured if name not in kept]
    finding: dict[str, Any] = {
        "kind": "control_plane_profile_unwired",
        "path": BOOTSTRAP_MANIFEST_NAME,
        "severity": "warning",
        "status": "not_yet_enforced",
        "control_plane_profile": "detached_lean",
        "detail": (
            "control_plane_profile=detached_lean is set but not yet enforced: install/update do not "
            "apply it, so managed MCP servers are not trimmed. "
            f"Preview from {source}: keep [{', '.join(kept)}]; would drop [{', '.join(dropped)}]. "
            "To apply it today, run `workbay-bootstrap mcp-sync --apply --prune-removed-managed` "
            "with an explicit --mcp-servers JSON mapping holding only the kept servers."
        ),
        "mcp_profile_preview": {"source": source, "configured": configured, "kept": kept, "dropped": dropped},
    }
    return finding  # type: ignore[return-value]  # additive nested preview


def host_footprint_summary(target: Path) -> dict[str, Any]:
    """Fail-open host footprint report for ``target``; never raises.

    Any unexpected error becomes an ``unmeasured`` report so the census can
    never break ``doctor`` or ``status``.
    """
    from workbay_bootstrap.host_footprint import measure_host_footprint

    try:
        return dict(measure_host_footprint(repo_root=Path(target)))
    except Exception as exc:  # noqa: BLE001 - observability must not break doctor/status
        reason = f"census error: {exc.__class__.__name__}"
        return {
            "ok": False,
            "status": "unmeasured",
            "reason": reason,
            "remediation": [f"host footprint unmeasured: {reason}"],
        }


def _doctor_host_footprint(target: Path) -> Finding:
    from workbay_bootstrap.host_footprint import summarize_host_footprint

    report = host_footprint_summary(target)
    finding: dict[str, Any] = {
        "kind": "host_footprint",
        "path": "host",
        "severity": "warning" if report.get("status") == "over_budget" else "info",
        "detail": "; ".join([summarize_host_footprint(report), *report.get("remediation", [])]),
        "host_footprint": report,
    }
    return finding  # type: ignore[return-value]  # additive nested report


def _doctor_findings(
    *,
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None = None,
    plugin_overrides: Path | None = None,
    include_embedding_state: bool = False,
) -> list[Finding]:
    """Return a list of drift findings for the overlay at ``target``.

    Each finding is a dict with at least ``kind`` and ``path``. Recognized
    kinds:

    - ``missing_manifest`` — ``.workbay-bootstrap.json`` is gone.
    - ``missing_clone`` — ``.workbay/remote/.git`` is gone.
    - ``surface_drift`` — a surface recorded as ``shared`` in the manifest is
      no longer a symlink resolving into the clone.
    - ``ledger_surface_missing`` — a package receipt names a materialized
      surface that is absent from the consumer tree.
    - ``embeddings_policy_missing`` — a verified embeddings receipt has no
      operator policy; rerun install to migrate the field.
    - ``embeddings_policy_projection_disagreement`` — policy keys in
      ``.workbay/embedding.env`` differ from the persisted operator policy.
    - ``consumer_venv_stack_missing`` / ``consumer_venv_stack_skew`` — a
      consumer ``.venv`` selected by the lifecycle make fragment cannot import
      the stack or differs from ledger ``stack_members``.
    - ``local_stale`` — a ``source=local`` surface exactly matches an *older*
      payload revision: a bootstrap-era copy silently starving updates
      (internal).
    - ``local_redundant`` — a ``source=local`` surface is identical to the
      current payload; candidate for adoption into a managed surface.
    - ``local_override`` — a ``source=local`` surface matches no payload
      revision: consumer-authored. Emitted with ``severity=info``; never
      affects the doctor exit code and is never repair-eligible.
    - ``generated_drift`` — a surface recorded as ``generated`` differs from
      what ``scripts/generate_agent_workflows.py`` would write today. Detected
      by re-running the generator in ``--check`` mode against the target.
        - ``stale_override`` — a warn-mode replacement override still composes, but
            its recorded upstream digest no longer matches the current base skill.
    - ``config_drift`` — an installed MCP projection or its ownership differs
      from the supplied or recorded managed MCP spec.
    - ``mcp_spec_unavailable`` — the recorded registration needs a launcher or
      env value that could not be recovered from the surviving surfaces.
        - ``pin_target_drift`` — a plugin marketplace pin no longer points at the
            expected base/effective generated tree for the current override state.
        - ``plugin_source_drift`` — a plugin marketplace pin resolves to a missing
            or incomplete plugin tree (missing plugin.json, .mcp.json, or skills).
    - ``state_drift`` — ``.task-state/handoff.db`` is missing even though the
      manifest's ``configs`` array recorded ``.mcp.json``. Suppressed when the
      install was ``--no-mcp-servers`` (no managed servers registered, so no
      state init was expected).
    - ``mcp_console_missing`` — a local MCP server routed through the implementation note
      launcher shim has no per-package/root ``.venv`` console script, so the
      shim will degrade to the slower ``uv run`` path (a boot-miss risk under
      concurrent startup). ``severity=warning``. Derived from the INSTALLED local
      server map (implementation note A1), so it fires on the operator path where doctor is
      invoked with no ``--mcp-servers``; only shim-routed (worktree) servers can
      trip it.
    - ``hook_adapter_drift`` — a compact-session Stop adapter that bootstrap
      installed (its target is in the manifest ``configs``) is missing or no
      longer matches the manifest-declared managed entry. Never-installed
      adapters stay optional and are not reported (internal).
    - ``cursor_native_surface_drift`` — root ``.cursor/commands`` or
      ``.cursor/skills`` carry bootstrap-managed duplicates (Path A: any
      generated-tag command markdown or effective-tree-identical SKILL.md;
      Path B: entry-set mismatch vs the effective cursor plugin tree). Inferred
      from native-plugin registration state; repaired by
      ``materialize_cursor_plugin``.
    - ``state_machine_registry_projection_drift`` — the effective plugin trees
      have a missing, invalid, or stale registry projection.
    - ``explicit_review_routing_projection_drift`` — a locally managed effective
      plugin tree or native Grok copy has a missing, invalid, or stale projection.
    - ``tracked_overlay_boundary`` — a consumer path crosses the declared
      tracked-vs-overlay boundary (duplicate tracked skill, or a self-host
      source path that would be silently gitignored).
    - ``embedding_artifact_env_unwritten`` / ``embedding_artifact_missing`` / ``embedding_artifact_digest_mismatch`` / ``embedding_extra_absent`` / ``embedding_extra_unverified`` — embedding model delivery-state (info/warning; never blocks unrelated repair).
    - ``execution_mode`` — ledger offload policy (``local_ok`` / ``remote_only``).
      Always reports the recorded value. When ``remote_only``, also probes the
      remote gate; severity ``error`` when the probe is not ok, ``info`` otherwise.
    - ``selfhost_worktree_missing_surfaces`` — a linked worktree of a self-host
      primary (ships the in-tree payload, no ``.workbay/remote`` clone) is
      missing locally-emitted surfaces (effective cursor plugin, root
      ``.github/prompts``, ``.cursor/hooks.json``). Short-circuit kind, like
      ``unadopted_worktree``; repaired by ``bootstrap-surfaces`` (local
      emission), not ``adopt-worktree``.
    - ``version_of_skew`` — installed distribution metadata differs from in-tree
      pyproject for a ``version_of``-calling workspace dist under the current
      interpreter (``sys.executable`` named in the detail). Severity ``error``
      (actionable / exit 1). Probe is current-interpreter only; cross-interpreter
      pyenv coverage stays with ``check-version-drift-pyenv``.
    - ``embeddings_runtime_drift`` — monorepo root declares
      ``mcp-workbay-handoff[embeddings]`` in a dependency group, the embeddings
      gate is enabled, but the serving interpreter cannot import
      numpy/onnxruntime/tokenizers. Severity ``warning``. Intentional gate
      disable (``.workbay/embedding.env``) stays silent — no false warnings.
      Remediation: ``uv sync --group dev``, backfill, operator-owned restart.
    - ``embedding_backfill_gap`` — an embeddable ``entity_kind`` has eligible
      ``(kind, entity_id)`` pairs absent from ``concept_embeddings`` or stored
      under a stale ``(text_hash, model_id)``. Severity ``warning``. Names the
      kind plus eligible/embedded counts. Remediation:
      ``make backfill-handoff-embeddings`` when a provider can be constructed;
      otherwise names the missing ``WORKBAY_HANDOFF_EMBEDDING_*`` artifact env
      vars (opt-in; never invoked by sync).
      Opt-in via ``include_embedding_state`` (same seam as embedding artifacts)
      so repair's drift loop never sees it. Silent when the embeddings gate is
      disabled or the target does not declare ``mcp-workbay-handoff[embeddings]``.
      Absent DB is silent. Unreadable DB / missing ``concept_embeddings`` /
      failed probe emits ``embedding_backfill_unmeasurable`` (severity error).
    - ``uv_tool_schema_skew`` — an installed ``uv tool`` env vendors a
      ``workbay_handoff_mcp.HANDOFF_SCHEMA_VERSION`` that differs from the
      in-tree source (REV-A-002). Severity ``error``. Remediation:
      ``make sync-uv-tool-schema-drift``.
    - ``mcp_launcher_version_skew`` — the repo ``.venv`` console selected by
      ``mcp_launch.py`` reports a different package version from the same-named
      uv-tool console. Severity ``error``; both paths and versions are named.
    - ``claude_permissions`` — ``.claude/settings.local.json`` has allow rules
      or ``WORKBAY_*`` cap env keys the permissions audit would flag. Severity
      ``warning`` (does not fail doctor). ``detail`` is counts per kind.
      Omitted when the file is missing or clean. Never rewrites the file.
      (Antigravity and cross-harness permission facets are opt-in; see
      ``doctor(include_harness_permissions=...)``.)
    Returns an empty list when everything is clean.
    """
    target = Path(target).resolve()
    findings: list[Finding] = _doctor_ledger_baseline(target)
    findings.extend(_doctor_mcp_launcher_version_skew(target))
    if _plugin_tree_out(target, "effective").is_dir():
        findings.extend(_doctor_state_machine_registry_projections(target))
        findings.extend(_doctor_explicit_review_routing_projections(target))

    # Worktree short-circuit (M4): a bare linked worktree lacks the whole overlay,
    # so the marker/clone/surface checks below would emit a missing_clone +
    # surface_drift storm whose naive repair targets the worktree's own absent
    # clone. Emit a single actionable finding and stop; repair routes it to
    # adopt_worktree against the primary.
    unadopted_primary = _unadopted_worktree_primary(target)
    if unadopted_primary is not None:
        return _with_claude_permissions(
            target,
            [
                *findings,
                {"kind": "unadopted_worktree", "path": str(unadopted_primary)},
            ],
        )

    # implementation note: a self-host worktree (ships the in-tree payload, no clone) emits
    # its surfaces locally. Check those surfaces and their hook commands
    # without running the consumer clone checks against the absent clone.
    if _is_selfhost_worktree(target):
        _, projection_finding = _inspect_embeddings_projection(target)
        if projection_finding is not None:
            findings.append(projection_finding)
        return _with_claude_permissions(
            target,
            [
                *findings,
                *_doctor_selfhost_worktree_missing_surfaces(target),
                *_doctor_hook_coherence(target),
            ],
        )

    _migrate_legacy_manifest(target)
    manifest_path = target / BOOTSTRAP_MANIFEST_NAME
    if not manifest_path.is_file():
        findings.append({"kind": "missing_manifest", "path": BOOTSTRAP_MANIFEST_NAME})
        return _with_claude_permissions(target, findings)

    try:
        manifest = load_ledger_view(target)
    except InvalidHostReceipt as exc:
        findings.append({"kind": "corrupt_host_receipt", "path": ".workbay/host-receipt.json", "detail": str(exc)})
        return _with_claude_permissions(target, findings)
    except OSError as exc:
        findings.append({"kind": "unreadable_manifest", "path": BOOTSTRAP_MANIFEST_NAME, "detail": str(exc)})
        return _with_claude_permissions(target, findings)
    except ValueError:
        # A torn/corrupt manifest is exactly the failure doctor exists to
        # surface — report it instead of crashing on the read.
        findings.append({"kind": "corrupt_manifest", "path": BOOTSTRAP_MANIFEST_NAME})
        return _with_claude_permissions(target, findings)
    findings.extend(_doctor_install_receipt_findings(manifest))
    findings.extend(_doctor_ledger_surface_missing(target, manifest))
    from workbay_bootstrap.lifecycle_surfaces import doctor_lifecycle

    findings.extend(doctor_lifecycle(target, manifest))
    findings.extend(_doctor_embeddings_policy_missing(manifest))
    if manifest.get(OPERATOR_POLICY_FIELD) is not None:
        _, projection_finding = _inspect_embeddings_projection(target)
        if projection_finding is not None:
            findings.append(projection_finding)
    findings.extend(_doctor_consumer_venv_stack(target, manifest))
    findings.extend(_doctor_execution_mode(target, manifest))
    source_kind = str(manifest.get("source_kind") or "git_overlay")
    is_package_source = source_kind == "package"
    is_worktree_source = source_kind == "worktree"
    findings.extend(_doctor_package_versions(manifest))
    findings.extend(_doctor_version_of_skew(target))
    findings.extend(_doctor_embeddings_runtime_drift(target))
    findings.extend(_doctor_uv_tool_schema_skew(target))
    findings.extend(_doctor_source_kind_materialization_drift(target, manifest))
    clone = target if is_worktree_source else target.joinpath(*CLONE_SUBDIR)
    clone_resolved = clone.resolve(strict=False)
    overlay_source_root = _resolve_installed_overlay_root(target, manifest)
    findings.extend(_doctor_dangling_managed_links(target, manifest, overlay_source_root))
    findings.extend(_doctor_gitonly_mcp_tool_sources(manifest))

    # Package and worktree sources have no managed git clone; skip missing_clone.
    if not is_package_source and not is_worktree_source and not (clone / ".git").exists():
        findings.append({"kind": "missing_clone", "path": CLONE_RELPATH})

    surfaces = manifest.get("surfaces") or []
    for entry in surfaces:
        if entry.get("source") != "shared":
            continue
        surface = entry.get("path", "")
        if surface in _GENERATOR_INPUT_SURFACES and not is_package_source:
            # Generator inputs resolve against the clone/worktree, not the target.
            if not _resolve_in_clone(clone, surface).exists():
                findings.append({"kind": "surface_drift", "path": surface})
            continue
        link = target / surface
        if is_package_source:
            # Copied surface: drift only when the materialized path is gone.
            if not link.exists():
                findings.append({"kind": "surface_drift", "path": surface})
            continue
        if not link.is_symlink():
            findings.append({"kind": "surface_drift", "path": surface})
            continue
        try:
            resolved = link.resolve(strict=False)
        except OSError:
            findings.append({"kind": "surface_drift", "path": surface})
            continue
        in_clone = resolved == (clone / surface).resolve(strict=False) or str(resolved).startswith(
            str(clone_resolved) + os.sep
        )
        if not in_clone:
            findings.append({"kind": "surface_drift", "path": surface})

    findings.extend(_doctor_local_surfaces(target, clone, manifest, is_package_source=is_package_source))

    override_root = _discover_plugin_override_root(
        target,
        manifest=manifest,
        plugin_overrides=plugin_overrides,
    )

    # Generated-surface, hidden-override, and stop-adapter re-checks re-run the
    # generator / read the portable manifest from the git clone, which the
    # package source does not keep. They are git_overlay-only for now; the
    # consumer-tree checks below (plugin pins, codex activation, plugin source
    # integrity, override state, handoff state) apply to both sources.
    if not is_package_source and not is_worktree_source:
        findings.extend(_doctor_generated_surfaces(target, clone, manifest, override_root))

    recorded_mcp = None
    if mcp_servers is None or _MCP_SERVER_SPECS_KEY in manifest:
        try:
            recorded_mcp = _preserved_mcp_servers(target, manifest, recover_missing=True, require_ownership=True)
        except _ManagedMcpSpecUnavailable as exc:
            findings.append(exc.finding())
        except SurfacePathRefusalError as exc:
            findings.append({"kind": "config_drift", "path": BOOTSTRAP_MANIFEST_NAME, "detail": str(exc)})
    if recorded_mcp:
        findings.extend(_doctor_mcp_config_drift(target, manifest, recorded_mcp))
    if mcp_servers and mcp_servers != recorded_mcp:
        findings.extend(f for f in _doctor_mcp_config_drift(target, manifest, mcp_servers) if f not in findings)
    findings.extend(_doctor_mcp_launch_readiness(target, manifest))

    # implementation note A1: the shim console-script check inspects the INSTALLED local
    # server map, not the caller-supplied one, so it fires on the operator path
    # (`make doctor` / `workbay-bootstrap doctor` / update.sh all pass no
    # --mcp-servers, which cli.py resolves to None) — not only when a python3
    # shim map is handed in explicitly. The base mirrors _resolve_managed_servers:
    # the worktree itself for source_kind=worktree, else the managed clone. A
    # git_overlay clone resolves to uv-run specs the check skips, and a non-local
    # install resolves to None, so this stays a no-op off the shim-routed path.
    from workbay_bootstrap.install import _build_local_default_mcp_servers

    local_mcp_servers = _build_local_default_mcp_servers(target, base=target if is_worktree_source else None)
    if local_mcp_servers:
        findings.extend(_doctor_local_mcp_console_scripts(target, local_mcp_servers))

    findings.extend(_doctor_plugin_pin_targets(target, override_root))
    findings.extend(_doctor_codex_activation_config(target))
    # Hook-surface coherence (internal): runs for ALL source kinds
    # including source=local surfaces — closing the _doctor_local_surfaces
    # blind spot the terminal-guard incident exploited.
    findings.extend(_doctor_hook_coherence(target))
    # internal: provenance surface present but neither tracked nor
    # ignored (git-guarded severity — absent repo → warning only).
    findings.extend(_doctor_materialized_surface_leaks(target))
    effective_missing = _doctor_effective_tree_missing(target)
    if effective_missing:
        # Whole-tree-missing subsumes per-pin plugin_source_drift noise.
        findings.extend(effective_missing)
    else:
        findings.extend(_doctor_plugin_source_integrity(target, manifest))
    if not is_package_source and not is_worktree_source:
        findings.extend(_doctor_hidden_override_collisions(target, clone, override_root))
    findings.extend(_doctor_plugin_override_state(target, override_root))
    if not is_package_source:
        findings.extend(_doctor_managed_stop_adapters(target, clone, manifest))
    findings.extend(_doctor_state(target, manifest))
    findings.extend(_doctor_unharvested_agent_errors(target))
    findings.extend(_doctor_agent_errors_silence(target))
    findings.extend(_doctor_telemetry_freshness(target))
    findings.extend(_doctor_stale_dev_temp(target))
    findings.extend(_doctor_tracked_overlay_boundary(target))
    # Embedding delivery-state is operator-facing observability, NOT overlay
    # drift: it must not enter the findings list that drives repair's drift loop
    # / `if not findings` short-circuit (an always-present info/warning note would
    # make every clean install look drifted). The CLI `doctor` command opts in to
    # surface it. Repair refreshes artifacts when publishing embedding.env.
    # internal: reinject readiness rides the same opt-in seam [OBS-08].
    if include_embedding_state:
        artifacts = _doctor_embedding_artifacts(target)
        findings.extend(artifacts)
        if not any(finding["kind"] == "embedding_artifact_env_unreadable" for finding in artifacts):
            findings.extend(_doctor_reinject_readiness(target))
            findings.extend(_doctor_embedding_backfill_gap(target))

    return _with_claude_permissions(target, findings)


def _with_claude_permissions(target: Path, findings: list[Finding]) -> list[Finding]:
    return [*findings, *_doctor_claude_permissions(target)]


def _doctor_claude_permissions(target: Path) -> list[Finding]:
    """Warn with per-kind counts. Never raises and never writes the local file.

    A missing or clean ``settings.local.json`` adds nothing, so doctor stays
    quiet for consumers that have not accreted local allows.
    """
    from workbay_bootstrap.permission_audit import (
        KIND_ORDER,
        PermissionAuditInputError,
        audit,
        load_managed_policy,
    )

    rel = ".claude/settings.local.json"
    local_path = target / rel
    if not local_path.is_file():
        return []
    try:
        document = json.loads(local_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return [
            {
                "kind": "claude_permissions",
                "path": rel,
                "severity": "warning",
                "detail": "settings.local.json is unreadable",
            }
        ]
    if not isinstance(document, dict):
        return [
            {
                "kind": "claude_permissions",
                "path": rel,
                "severity": "warning",
                "detail": "settings.local.json must be a JSON object",
            }
        ]
    try:
        policy = load_managed_policy()
    except (OSError, UnicodeError, json.JSONDecodeError, ValueError):
        return [
            {
                "kind": "claude_permissions",
                "path": rel,
                "severity": "warning",
                "detail": "managed permission policy is unreadable",
            }
        ]
    try:
        audited = audit(document, policy)
    except PermissionAuditInputError:
        return [
            {
                "kind": "claude_permissions",
                "path": rel,
                "severity": "warning",
                "detail": "unknown: permissions subtree is malformed",
            }
        ]
    if not audited:
        return []
    counts = {kind: 0 for kind in KIND_ORDER}
    for finding in audited:
        kind = finding["kind"]
        if kind in counts:
            counts[kind] += 1
    detail = " ".join(f"{kind}={counts[kind]}" for kind in KIND_ORDER)
    return [
        {
            "kind": "claude_permissions",
            "path": rel,
            "severity": "warning",
            "detail": detail,
        }
    ]


# --------------------------------------------------------------------------- #
# Harness permission projection: ``permissions sync`` and read-only doctor facets
# --------------------------------------------------------------------------- #

PERMISSIONS_SYNC_HARNESSES = ("agy", "agy-cli", "claude", "claude-code", "cursor", "all")
_PERMISSIONS_SYNC_KEYS = {
    "agy": "agy-cli",
    "agy-cli": "agy-cli",
    "claude": "claude-code",
    "claude-code": "claude-code",
    "cursor": "cursor",
    "all": "all",
}
_AGY_SYNC_COMMAND = "workbay permissions sync --harness agy --apply"
_CLAUDE_SETTINGS_REL = ".claude/settings.json"
# Harnesses whose permission file lives in the target repository.
_REPO_SCOPED_HARNESSES = frozenset({"claude-code", "cursor"})
# ``.workbay-bootstrap.json`` MCP-ownership surface name -> harness key.
_MCP_SURFACE_HARNESS = {
    "claude": "claude-code",
    "vscode": "vscode",
    "codex": "codex",
    "cursor": "cursor",
    "agy": "agy-cli",
    "grok": "grok",
}


class PermissionsSyncError(ValueError):
    """``permissions sync`` refused the request; ``exit_code`` is the CLI exit code."""

    def __init__(self, message: str, *, exit_code: int = 2) -> None:
        super().__init__(message)
        self.exit_code = exit_code


def _permission_policy_source(target: Path) -> Path:
    """Return the overlay root whose ``config/permissions/policy.json`` governs ``target``'s repo-scoped files.

    The installed overlay (clone, worktree, or packaged payload) is preferred;
    without a readable ledger the target itself is probed, and
    ``load_permission_policy`` falls back to the installed workbay-system
    payload. Only repo-scoped projections (Claude, Cursor) may use it: the
    result can be repository-controlled. Machine-global projections use
    :func:`_trusted_agy_policy_source`.
    """
    try:
        root = _resolve_installed_overlay_root(target, load_ledger_view(target))
    except Exception:  # noqa: BLE001 - any unreadable ledger falls back to probing the target
        return target
    return root if root.exists() else target


def _trusted_agy_policy_source(target: Path) -> Path:
    """Return the overlay root trusted to govern machine-global (Antigravity) permissions.

    ``~/.gemini/antigravity-cli/settings.json`` applies to every repository
    on the machine, so a repository must never choose its policy. The target
    itself is never probed. Only a ``git_overlay`` ledger selects the managed
    ``.workbay/remote`` clone, and only when ``.workbay``, ``.workbay/remote``
    and ``.workbay/remote/.git`` are all real directories (``lstat``: a
    symlink, or the gitlink file a committed git submodule checks out as its
    ``.git``, is refused) and the target's ``.gitmodules`` declares no
    submodule at or under ``.workbay`` (see
    :func:`_gitmodules_declares_workbay_submodule`). Git never checks out a
    committed ``.git`` path, so committed content cannot otherwise forge that
    layout. A ``package`` or ``worktree`` ledger, a missing or unreadable one,
    and any refused clone resolve to the installed workbay-system payload.
    """
    from workbay_bootstrap.install import _package_source_root

    try:
        manifest = load_ledger_view(target)
    except Exception:  # noqa: BLE001 - an unreadable ledger selects the installed payload
        manifest = None
    if isinstance(manifest, Mapping) and str(manifest.get("source_kind") or "git_overlay") == "git_overlay":
        runtime = target / CLONE_SUBDIR[0]
        clone = target.joinpath(*CLONE_SUBDIR)
        try:
            real_dirs = all(stat.S_ISDIR(os.lstat(path).st_mode) for path in (runtime, clone, clone / ".git"))
        except OSError:
            real_dirs = False
        if real_dirs and not _gitmodules_declares_workbay_submodule(target):
            return clone
    return _package_source_root(None)


# A ``.gitmodules`` larger than this is not scanned: the trusted-source check fails closed.
_GITMODULES_MAX_BYTES = 1 << 20
_GIT_CONFIG_KEY = re.compile(r"([A-Za-z][A-Za-z0-9-]*)[ \t]*(=?)")
_GIT_CONFIG_ESCAPES = {"n": "\n", "t": "\t", "b": "\b", '"': '"', "\\": "\\"}


def _gitmodules_declares_workbay_submodule(target: Path) -> bool:
    """Whether ``<target>/.gitmodules`` may declare a submodule at or under ``.workbay`` (fail closed).

    Every ``path`` value is read with git-config syntax (comments, quotes,
    escapes, and line continuations) and normalized (backslashes, ``./``,
    repeated and trailing slashes, case, trailing dots and spaces). A path at
    or under ``.workbay``, the repository root, an absolute path, or one with
    a ``..`` component counts as a declaration. So does a ``.gitmodules`` that
    is a symlink, not a regular file, unreadable, oversized, not UTF-8, or not
    parseable. An absent ``.gitmodules`` declares nothing.
    """
    gitmodules = target / ".gitmodules"
    try:
        info = os.lstat(gitmodules)
    except FileNotFoundError:
        return False
    except OSError:
        return True
    if not stat.S_ISREG(info.st_mode) or info.st_size > _GITMODULES_MAX_BYTES:
        return True
    try:
        text = gitmodules.read_bytes().decode("utf-8")
    except (OSError, UnicodeError):
        return True
    paths = _git_config_path_values(text)
    return paths is None or any(_submodule_path_reaches_workbay(path) for path in paths)


def _git_config_path_values(text: str) -> list[str] | None:
    """Return every ``path`` value in git-config ``text`` (any section), or ``None`` when it is malformed."""
    lines = text.replace("\r\n", "\n").split("\n")
    paths: list[str] = []
    index = 0
    while index < len(lines):
        line = lines[index].lstrip(" \t")
        index += 1
        if line.startswith("["):
            close = _git_config_header_end(line)
            if close is None:
                return None
            line = line[close + 1 :].lstrip(" \t")
        if not line.strip() or line[0] in "#;":
            continue
        match = _GIT_CONFIG_KEY.match(line)
        if match is None:
            return None
        rest = line[match.end() :]
        if not match.group(2):
            if rest.strip() and rest.lstrip(" \t")[0] not in "#;":
                return None
            continue
        parsed = _git_config_value(rest, lines, index)
        if parsed is None:
            return None
        value, index = parsed
        if match.group(1).lower() == "path":
            paths.append(value)
    return paths


def _git_config_header_end(line: str) -> int | None:
    """Index of the ``]`` closing the section header that opens ``line``; quoted names may escape."""
    quoted = False
    position = 1
    while position < len(line):
        char = line[position]
        if quoted and char == "\\":
            position += 2
            continue
        if char == '"':
            quoted = not quoted
        elif char == "]" and not quoted:
            return position
        position += 1
    return None


def _git_config_value(rest: str, lines: list[str], index: int) -> tuple[str, int] | None:
    """Parse one git-config value as git does; returns ``(value, next line index)`` or ``None`` if malformed."""
    value: list[str] = []
    spaces = ""
    quoted = False
    line = rest
    position = 0
    while True:
        if position >= len(line):
            if quoted:
                return None
            return "".join(value), index
        char = line[position]
        position += 1
        if char == "\\":
            if position >= len(line):
                # Line continuation.
                if index >= len(lines):
                    return None
                line, position, index = lines[index], 0, index + 1
                continue
            escaped = _GIT_CONFIG_ESCAPES.get(line[position])
            if escaped is None:
                return None
            position += 1
            value.append(spaces + escaped)
            spaces = ""
            continue
        if char == '"':
            quoted = not quoted
            continue
        if not quoted and char in "#;":
            return "".join(value), index
        if not quoted and char in " \t":
            if value:
                spaces += " "
            continue
        value.append(spaces + char)
        spaces = ""


def _submodule_path_reaches_workbay(path: str) -> bool:
    """Whether a submodule ``path`` may resolve to, under, or above ``.workbay`` (fail closed)."""
    normalized = path.replace("\\", "/").strip()
    if not normalized or normalized.startswith("/") or re.match(r"[A-Za-z]:", normalized):
        return True
    parts = [part for part in normalized.split("/") if part not in {"", "."}]
    if not parts or ".." in parts:
        return True
    # Case-insensitive and trailing-dot/space-insensitive, as macOS and Windows checkouts resolve it.
    return parts[0].rstrip(". ").casefold() == CLONE_SUBDIR[0].casefold()


def load_trusted_agy_permission_policy(target: Path) -> Any:
    """Load the policy for machine-global projections from :func:`_trusted_agy_policy_source`.

    Installed ``workbay.permission_policies`` fragments are merged, so
    optional packages contribute their servers without being named here.
    Used by ``permissions sync --harness agy``/``all``, ``permissions-audit
    --harness agy``, and the ``doctor`` permission facets, so all of them
    agree on one trusted source.
    """
    from workbay_bootstrap.permission_policy import load_permission_policy

    return load_permission_policy(_trusted_agy_policy_source(target), include_installed_fragments=True)


def _repo_scoped_permission_policy(target: Path, servers: Iterable[str] | None) -> tuple[Any, frozenset[str]]:
    """Resolve the policy and MCP servers exactly as the repo-scoped Claude projection does.

    ``servers`` defaults to the servers the target registers. Core servers are
    always projected, and an installed fragment is merged only when it governs
    a requested server, so an unregistered optional package never reaches a
    repository that did not opt in to it.
    """
    from workbay_bootstrap.claude_settings import _resolve_permission_policy, registered_mcp_servers

    requested = registered_mcp_servers(target) if servers is None else frozenset(servers)
    return _resolve_permission_policy(_permission_policy_source(target), requested)


def permissions_sync(
    *,
    harness: str,
    target: Path,
    scope: str | None = None,
    servers: Iterable[str] | None = None,
    apply: bool = False,
    settings_path: Path | None = None,
) -> dict[str, Any]:
    """Preview (default) or apply one harness's permission projection from the semantic SSOT.

    * ``agy``: plans (or, with ``apply``, writes) the machine-global
      ``~/.gemini/antigravity-cli/settings.json`` through
      :mod:`workbay_bootstrap.agy_permissions`, from
      :func:`load_trusted_agy_permission_policy` (never the target
      repository's own files). ``scope`` defaults to ``mcp``.
    * ``cursor``: plans (or applies) ``<target>/.cursor/cli.json`` through
      :mod:`workbay_bootstrap.harness_permissions`.
    * ``claude``: previews the repo-managed ``.claude/settings.json``
      projection against the file. ``apply`` is refused: ``workbay repair``
      and ``workbay update`` own that file.
    * ``all``: compiles every registered harness exactly as its single-harness
      path does (Claude Code and Cursor from the repo-scoped policy and server
      set, Antigravity, Codex, VS Code, and Grok from the trusted
      machine-global policy) and returns each typed receipt,
      ``unsupported_by_harness`` ones included. A harness whose policy or
      compilation fails yields a typed ``error`` receipt instead of dropping
      the others. ``apply`` is refused.

    ``servers`` (``--servers``) selects MCP servers:

    * ``claude``/``cursor`` (repo-scoped): the core WorkBay servers are always
      kept, plus each requested governed optional server. Omitted, the
      target's registered MCP servers are used.
    * ``agy`` (machine-global): exactly the requested governed servers.
      Omitted, every server the trusted policy governs, installed fragments
      included, so syncing from different repositories never flip-flops the
      machine-global file.

    Every name must be a schema-2 server id (``^[a-z0-9][a-z0-9-]{0,63}$``)
    that a policy governs (its base policy or an installed fragment);
    otherwise the request is refused with exit code 2 (see
    :func:`_refuse_ungoverned_servers`). A single harness accepts only the
    servers its own policy governs: the repo-scoped one for ``claude`` and
    ``cursor``, the trusted machine-global one for ``agy``. ``all`` accepts a
    server governed by either policy and exits 2 only for one neither
    governs. Each harness then projects the requested servers its own policy
    governs: Claude Code and Cursor leave the rest out (core servers are
    always kept), and Antigravity yields a typed ``error`` receipt (exit 1)
    when none of the requested servers is left to project under its scope.

    Each result records the ``policy_source`` it was compiled from. The
    report's ``policy_sources`` maps each harness to its source, and its
    ``policy_source`` is that source when every result shares it (``None``
    when the harnesses used different sources).

    Raises :class:`PermissionsSyncError` for a refused request and
    ``ValueError``/``OSError`` when the policy or a target file is unusable.
    """
    key = _PERMISSIONS_SYNC_KEYS.get(harness)
    if key is None:
        raise PermissionsSyncError(
            f"unknown harness {harness!r}; expected one of {', '.join(sorted(set(_PERMISSIONS_SYNC_KEYS)))}"
        )
    if settings_path is not None and key != "agy-cli":
        raise PermissionsSyncError("--settings-path applies to --harness agy only")
    if apply and key == "all":
        raise PermissionsSyncError(
            "--apply needs one harness: run `workbay permissions sync --harness agy --apply` or "
            "`--harness cursor --apply`; --harness all only reports every harness's projection"
        )
    if apply and key == "claude-code":
        raise PermissionsSyncError(
            f"Claude Code permissions are repo-managed in {_CLAUDE_SETTINGS_REL}; run `workbay repair` "
            "(or `workbay update`) to re-project them. Omit --apply to preview the projection."
        )
    server_list = _validated_server_names(servers)
    target = Path(target).resolve()
    if server_list is not None:
        _refuse_ungoverned_servers(target, key, server_list)
    report: dict[str, Any] = {
        "harness": key,
        "apply": apply,
        "scope": scope,
        "servers": server_list,
        "target": str(target),
    }
    if key == "agy-cli":
        results = [
            _sync_agy_permissions(target, scope=scope, servers=server_list, apply=apply, settings_path=settings_path)
        ]
    elif key == "cursor":
        results = [_sync_cursor_permissions(target, scope=scope, servers=server_list, apply=apply)]
    elif key == "claude-code":
        results = [_preview_claude_permissions(target, scope=scope, servers=server_list)]
    else:
        results = _compile_all_harness_permissions(target, scope=scope, servers=server_list)
    sources = {str(result["harness"]): result.get("policy_source") for result in results}
    distinct = {source for source in sources.values() if source is not None}
    report["policy_source"] = next(iter(distinct)) if len(distinct) == 1 else None
    report["policy_sources"] = sources
    report["results"] = results
    return report


def _validated_server_names(servers: Iterable[str] | None) -> list[str] | None:
    """Return the sorted unique ``--servers`` names, refusing anything but schema-2 server ids (exit 2).

    An invalid name is identified by position, not echoed, because it is free
    operator text.
    """
    from workbay_bootstrap.permission_audit import SAFE_MCP_SERVER_ID, is_safe_mcp_server_id

    if servers is None:
        return None
    if isinstance(servers, (str, bytes)):
        raise PermissionsSyncError("servers must be a collection of MCP server names, not a single string")
    names = list(servers)
    if not names:
        raise PermissionsSyncError("--servers needs at least one MCP server name")
    invalid = [str(position) for position, name in enumerate(names, start=1) if not is_safe_mcp_server_id(name)]
    if invalid:
        raise PermissionsSyncError(
            f"--servers entry {', '.join(invalid)} is not a valid MCP server id; a server id must match "
            f"^{SAFE_MCP_SERVER_ID.pattern}$ (lowercase letters, digits, and hyphens)"
        )
    return sorted(set(names))


def _repo_governed_mcp_servers(target: Path, requested: Iterable[str]) -> frozenset[str]:
    """MCP servers the repo-scoped policy governs: its base policy, plus installed fragments when consulted.

    Fragments are loaded only when a requested server lies outside the base
    policy, exactly as :func:`_repo_scoped_permission_policy` consults them.
    """
    from workbay_bootstrap.permission_policy import load_permission_policy

    source = _permission_policy_source(target)
    governed = load_permission_policy(source).mcp_servers()
    if set(requested) <= governed:
        return governed
    return load_permission_policy(source, include_installed_fragments=True).mcp_servers()


def _refuse_ungoverned_servers(target: Path, key: str, server_list: list[str]) -> None:
    """Refuse (exit 2) a requested server no policy governs for ``key``.

    ``all`` accepts a server governed by either the repo-scoped or the
    machine-global policy. When neither loads, the check is skipped and each
    harness reports the load failure in its own ``error`` receipt.
    """
    loaders: list[Callable[[], frozenset[str]]] = []
    if key in _REPO_SCOPED_HARNESSES or key == "all":
        loaders.append(lambda: _repo_governed_mcp_servers(target, server_list))
    if key == "agy-cli" or key == "all":
        loaders.append(lambda: load_trusted_agy_permission_policy(target).mcp_servers())
    governed: set[str] = set()
    failures = 0
    for load in loaders:
        try:
            governed.update(load())
        except (OSError, ValueError):
            if key != "all":
                raise
            failures += 1
    if failures == len(loaders):
        return
    ungoverned = sorted(set(server_list) - governed)
    if ungoverned:
        raise PermissionsSyncError(
            f"--servers names MCP server(s) no permission policy governs: {', '.join(ungoverned)}; "
            f"governed servers: {', '.join(sorted(governed)) or 'none'}"
        )


def _sync_agy_permissions(
    target: Path,
    *,
    scope: str | None,
    servers: list[str] | None,
    apply: bool,
    settings_path: Path | None,
) -> dict[str, Any]:
    from workbay_bootstrap.agy_permissions import (
        SCOPE_MCP,
        apply_agy_permissions_sync,
        default_agy_settings_path,
        plan_agy_permissions_sync,
    )
    from workbay_bootstrap.harnesses import HARNESSES

    policy = load_trusted_agy_permission_policy(target)
    projection = HARNESSES["agy-cli"].compile_permissions(policy, scope=scope, enabled_mcp_servers=servers)
    resolved_path = default_agy_settings_path() if settings_path is None else Path(settings_path)
    options = {
        "settings_path": resolved_path,
        "scope": scope or SCOPE_MCP,
        "enabled_mcp_servers": servers,
    }
    if apply:
        sync = apply_agy_permissions_sync(policy, apply=True, **options)
        action = str(sync["status"])
    else:
        sync = plan_agy_permissions_sync(policy, **options)
        action = "preview" if sync["changed"] else "unchanged"
    return {
        "harness": "agy-cli",
        "projection_status": projection.status,
        "action": action,
        "policy_source": str(policy.source),
        "projection": projection.to_dict(),
        "sync": _sanitize_agy_sync_receipt(sync),
    }


# A WorkBay-compiled Antigravity rule naming one MCP tool: safe to echo even when no longer desired.
_AGY_PRINTABLE_WORKBAY_RULE = re.compile(r"mcp\([a-z0-9][a-z0-9-]{0,63}/[a-z0-9_][a-z0-9_-]{0,127}\)")
_REDACTED_RULE = "<redacted>"


def _operator_rule_counts(tiers: Mapping[str, Any], managed: Mapping[str, Any]) -> dict[str, int]:
    """Per tier, the entries of ``tiers`` WorkBay does not manage (multiset: each managed rule fills one slot)."""
    return {
        str(tier): sum((Counter(map(str, rules)) - Counter(map(str, managed.get(tier) or ()))).values())
        for tier, rules in tiers.items()
        if isinstance(rules, list)
    }


def _sanitize_agy_sync_receipt(sync: Mapping[str, Any]) -> dict[str, Any]:
    """Return the Antigravity sync receipt with no operator-authored rule text (SEC-01).

    ``resulting_permissions`` holds every operator rule in the machine-global
    settings file verbatim, so it is replaced with
    ``preserved_operator_rule_counts`` (per tier, the entries WorkBay does not
    manage, an operator entry equal to a desired rule included). A rule in
    ``added``, ``removed``, ``preserved_stricter``, or ``warnings`` is echoed
    only when WorkBay authored it (it is desired or managed) or it is a
    single-tool ``mcp(<server>/<tool>)`` rule; any other rule, such as one a
    corrupted sidecar claimed, becomes ``<redacted>``, in the warning message
    too.
    """
    desired = sync.get("desired_permissions") or {}
    managed = sync.get("managed_rules") or {}
    authored = {str(rule) for tiers in (desired, managed) for rules in tiers.values() for rule in rules}

    def shown(rule: Any) -> str:
        text = str(rule)
        return text if text in authored or _AGY_PRINTABLE_WORKBAY_RULE.fullmatch(text) else _REDACTED_RULE

    def entries(key: str) -> list[dict[str, Any]]:
        return [
            {**entry, "rule": shown(entry.get("rule"))} if "rule" in entry else dict(entry)
            for entry in sync.get(key) or ()
            if isinstance(entry, Mapping)
        ]

    receipt = {key: value for key, value in sync.items() if key != "resulting_permissions"}
    receipt["preserved_operator_rule_counts"] = _operator_rule_counts(sync.get("resulting_permissions") or {}, managed)
    for key in ("added", "removed", "preserved_stricter"):
        receipt[key] = entries(key)
    warnings: list[dict[str, Any]] = []
    for warning in sync.get("warnings") or ():
        if not isinstance(warning, Mapping):
            continue
        sanitized = dict(warning)
        rule = warning.get("rule")
        if rule is not None and shown(rule) == _REDACTED_RULE:
            sanitized["rule"] = _REDACTED_RULE
            message = str(warning.get("message", ""))
            sanitized["message"] = message.replace(repr(rule), f"'{_REDACTED_RULE}'").replace(str(rule), _REDACTED_RULE)
        warnings.append(sanitized)
    receipt["warnings"] = warnings
    return receipt


def _sync_cursor_permissions(
    target: Path,
    *,
    scope: str | None,
    servers: list[str] | None,
    apply: bool,
) -> dict[str, Any]:
    from workbay_bootstrap.harness_permissions import apply_cursor_permissions_sync
    from workbay_bootstrap.harnesses import HARNESSES

    policy, enabled = _repo_scoped_permission_policy(target, servers)
    projection = HARNESSES["cursor"].compile_permissions(policy, scope=scope, enabled_mcp_servers=enabled)
    sync = apply_cursor_permissions_sync(target, projection, apply=apply)
    return {
        "harness": "cursor",
        "projection_status": projection.status,
        "action": sync["action"],
        "policy_source": str(policy.source),
        "projection": projection.to_dict(),
        "sync": _sanitize_cursor_sync_receipt(sync, projection.rules),
    }


def _permission_tiers(document: Any) -> dict[str, list[Any]]:
    permissions = document.get("permissions") if isinstance(document, Mapping) else None
    if not isinstance(permissions, Mapping):
        return {}
    return {str(tier): rules for tier, rules in permissions.items() if isinstance(rules, list)}


def _sanitize_cursor_sync_receipt(sync: Mapping[str, Any], desired: Mapping[str, Any]) -> dict[str, Any]:
    """Return the Cursor sync receipt with no operator-authored rule text (SEC-01).

    The raw ``before``/``after`` documents are dropped and
    ``preserved_operator_rule_counts`` counts, per tier, the entries of the
    resulting file WorkBay does not manage. An entry WorkBay neither projects,
    manages, adds, nor prunes is operator-authored: it becomes ``<redacted>``
    in ``conflicts`` and inside ``warnings``.
    """
    before, after = _permission_tiers(sync.get("before")), _permission_tiers(sync.get("after"))
    managed = sync.get("managed") or {}
    authored = {
        str(rule)
        for group in (desired, managed, sync.get("added") or {}, sync.get("removed") or {})
        for rules in group.values()
        for rule in rules
    }
    operator = sorted(
        {rule for tiers in (before, after) for rules in tiers.values() for rule in rules if isinstance(rule, str)}
        - authored,
        key=len,
        reverse=True,
    )

    def redact(text: Any) -> str:
        message = str(text)
        for rule in operator:
            message = message.replace(rule, _REDACTED_RULE)
        return message

    receipt = {key: value for key, value in sync.items() if key not in {"before", "after"}}
    receipt["preserved_operator_rule_counts"] = _operator_rule_counts(
        {tier: after.get(tier, []) for tier in dict.fromkeys([*managed, *after])}, managed
    )
    receipt["conflicts"] = [
        {**conflict, "allow": _REDACTED_RULE if conflict.get("allow") in operator else conflict.get("allow")}
        for conflict in sync.get("conflicts") or ()
        if isinstance(conflict, Mapping)
    ]
    receipt["warnings"] = [redact(warning) for warning in sync.get("warnings") or ()]
    return receipt


def _preview_claude_permissions(target: Path, *, scope: str | None, servers: list[str] | None) -> dict[str, Any]:
    """Compare the Claude projection with ``.claude/settings.json``; never writes.

    Rules the file's ``_permission_overrides`` audit block records as removed
    by ``overrides.yaml`` or as shadowed allows are deliberate exclusions:
    they are listed under ``overridden``, not ``missing``. ``status`` is
    ``absent`` only when nothing exists at the path; a directory, a dangling
    or non-file symlink, unparsable JSON, or a non-object document is
    ``unreadable``.
    """
    from workbay_bootstrap.harnesses import HARNESSES

    policy, enabled = _repo_scoped_permission_policy(target, servers)
    projection = HARNESSES["claude-code"].compile_permissions(policy, scope=scope, enabled_mcp_servers=enabled)
    result: dict[str, Any] = {
        "harness": "claude-code",
        "projection_status": projection.status,
        "action": "preview",
        "target_path": _CLAUDE_SETTINGS_REL,
        "policy_source": str(policy.source),
        "projection": projection.to_dict(),
        "remedy": "workbay repair",
    }
    settings_file = target / _CLAUDE_SETTINGS_REL
    if not os.path.lexists(settings_file):
        result.update(status="absent", missing=projection.to_dict()["rules"])
        return result
    if not settings_file.is_file():
        result.update(status="unreadable", detail=f"{_CLAUDE_SETTINGS_REL} is not a regular file")
        return result
    try:
        document = json.loads(settings_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        result.update(status="unreadable", detail=f"{_CLAUDE_SETTINGS_REL} is unreadable: {exc}")
        return result
    if not isinstance(document, dict):
        result.update(
            status="unreadable",
            detail=f"{_CLAUDE_SETTINGS_REL} must be a JSON object, not {type(document).__name__}",
        )
        return result
    permissions = document.get("permissions")
    tiers = permissions if isinstance(permissions, dict) else {}
    excluded = _claude_override_exclusions(document.get("_permission_overrides"))
    missing: dict[str, list[str]] = {}
    overridden: dict[str, list[str]] = {}
    for tier, rules in projection.rules.items():
        present = tiers.get(tier)
        held = set(present) if isinstance(present, list) else set()
        for rule in rules:
            if rule not in held:
                (overridden if rule in excluded else missing).setdefault(tier, []).append(rule)
    result.update(status="drift" if missing else "in_sync", missing=missing, overridden=overridden)
    return result


def _claude_override_exclusions(audit_block: object) -> frozenset[str]:
    """Rules ``.claude/settings.json`` records as removed by overrides or shadowed by a restriction."""
    if not isinstance(audit_block, dict):
        return frozenset()
    excluded: set[str] = set()
    removed = audit_block.get("removed")
    for entry in removed if isinstance(removed, list) else []:
        if isinstance(entry, dict) and isinstance(entry.get("rule"), str):
            excluded.add(entry["rule"])
    shadowed = audit_block.get("shadowed_allows")
    if isinstance(shadowed, list):
        excluded.update(rule for rule in shadowed if isinstance(rule, str))
    return frozenset(excluded)


def _compile_all_harness_permissions(
    target: Path,
    *,
    scope: str | None,
    servers: list[str] | None,
) -> list[dict[str, Any]]:
    """Compile every registered harness exactly as its single-harness path does.

    Claude Code and Cursor compile from :func:`_repo_scoped_permission_policy`
    with its resolved server set (core servers always kept). Antigravity and
    the harnesses without a projection (Codex, VS Code, Grok) compile from
    :func:`load_trusted_agy_permission_policy` with the requested servers,
    exactly as ``permissions sync --harness agy`` does. A policy that fails to
    load, or an adapter that raises ``ValueError``, yields a typed ``error``
    receipt, so one harness never drops the others' receipts
    (``unsupported_by_harness`` ones included).
    """
    from workbay_bootstrap.harnesses import HARNESSES

    loaded: dict[bool, tuple[Any, Any] | Exception] = {}
    try:
        loaded[True] = _repo_scoped_permission_policy(target, servers)
    except (OSError, ValueError) as exc:
        loaded[True] = exc
    try:
        loaded[False] = (load_trusted_agy_permission_policy(target), servers)
    except (OSError, ValueError) as exc:
        loaded[False] = exc
    results: list[dict[str, Any]] = []
    for key, adapter in HARNESSES.items():
        source = loaded[key in _REPO_SCOPED_HARNESSES]
        if isinstance(source, Exception):
            results.append(_permission_error_receipt(key, source, policy_source=None))
            continue
        policy, enabled = source
        try:
            projection = adapter.compile_permissions(policy, scope=scope, enabled_mcp_servers=enabled)
        except ValueError as exc:
            results.append(_permission_error_receipt(key, exc, policy_source=str(policy.source)))
            continue
        results.append(
            {
                "harness": key,
                "projection_status": projection.status,
                "action": "compiled",
                "reason": projection.reason,
                "policy_source": str(policy.source),
                "projection": projection.to_dict(),
            }
        )
    return results


def _permission_error_receipt(key: str, exc: Exception, *, policy_source: str | None) -> dict[str, Any]:
    """Typed receipt for a harness whose policy or projection failed under ``--harness all``."""
    return {
        "harness": key,
        "projection_status": "error",
        "action": "error",
        "reason": str(exc),
        "policy_source": policy_source,
        "projection": None,
    }


def _active_permission_harnesses(target: Path) -> frozenset[str]:
    """Return the harness keys ``.workbay-bootstrap.json`` records as installed.

    A harness counts as active when the ledger carries its plugin-activation
    row or an MCP-ownership surface. An unreadable ledger yields nothing.
    """
    from workbay_bootstrap.harnesses import HARNESSES

    try:
        manifest = load_ledger_view(target)
    except Exception:  # noqa: BLE001 - doctor never crashes on a ledger it cannot read
        return frozenset()
    activation_kinds = {adapter.activation_kind: key for key, adapter in HARNESSES.items()}
    active: set[str] = set()
    configs = manifest.get("configs")
    for row in configs if isinstance(configs, list) else []:
        if not isinstance(row, dict) or str(row.get("action", "")).startswith(("skipped", "failed")):
            continue
        key = activation_kinds.get(str(row.get("kind") or ""))
        if key is not None:
            active.add(key)
    ownership = manifest.get(_MCP_OWNERSHIP_KEY)
    surfaces = ownership.get("surfaces") if isinstance(ownership, dict) else None
    for surface in surfaces if isinstance(surfaces, dict) else {}:
        key = _MCP_SURFACE_HARNESS.get(str(surface))
        if key is not None:
            active.add(key)
    return frozenset(active & set(HARNESSES))


def _doctor_harness_permissions(target: Path) -> list[Finding]:
    """Read-only permission drift and capability facets (never writes any file).

    * ``agy_permissions`` when Antigravity is active or its user-home settings
      file exists: ``warning`` (never exit-gating, like ``claude_permissions``)
      for a broad ``mcp(<server>/*)`` allow or a missing required ``deny``/``ask``
      guard; ``info`` when the file is absent or only optional allows are
      missing or stale. The user-home file is only ever read.
    * ``permission_capability`` (``info``) for each active harness whose
      permission projection is ``unsupported_by_harness``.
    """
    from workbay_bootstrap.agy_permissions import AgyPermissionSyncError, default_agy_settings_path
    from workbay_bootstrap.harness_permissions import HARNESS_PERMISSION_SPECS

    target = Path(target).resolve()
    active = _active_permission_harnesses(target)
    try:
        # Resolved at call time (not import time) so a redirected HOME is honoured.
        agy_settings: Path | None = default_agy_settings_path()
    except AgyPermissionSyncError:
        agy_settings = None
    check_agy = agy_settings is not None and ("agy-cli" in active or os.path.lexists(agy_settings))
    unsupported = any(
        key in HARNESS_PERMISSION_SPECS and HARNESS_PERMISSION_SPECS[key].status == "unsupported_by_harness"
        for key in active
    )
    if not check_agy and not unsupported:
        return []
    policy: Any = None
    policy_error: str | None = None
    try:
        # The machine-global file is checked against the trusted policy, never the repository's own.
        policy = load_trusted_agy_permission_policy(target)
    except (OSError, ValueError) as exc:
        policy_error = str(exc)
    findings = _doctor_agy_permissions(agy_settings, policy, policy_error) if check_agy and agy_settings else []
    findings.extend(_doctor_permission_capabilities(active, policy))
    return findings


def _doctor_agy_permissions(settings_path: Path, policy: Any, policy_error: str | None) -> list[Finding]:
    """Summarize Antigravity drift without echoing operator-authored rule text.

    A broad grant names its server only when the server is a schema-2 server
    id (:func:`workbay_bootstrap.permission_audit.is_safe_mcp_server_id`);
    any other server text (``Bearer ...``, ``ghp_...``) is reported as an
    unspecified MCP server. A refusal to read the file has its quoted file
    content redacted.
    """
    from workbay_bootstrap.agy_permissions import AgyPermissionSyncError, inspect_agy_permissions_drift
    from workbay_bootstrap.permission_audit import (
        agy_settings_display_paths,
        is_safe_mcp_server_id,
        redact_untrusted_text,
    )

    path = str(settings_path)
    if policy is None:
        return [
            {
                "kind": "agy_permissions",
                "path": path,
                "severity": "warning",
                "detail": f"cannot load the permission policy to check Antigravity drift: {policy_error}",
            }
        ]
    try:
        report = inspect_agy_permissions_drift(policy, settings_path=settings_path)
    except AgyPermissionSyncError as exc:
        return [
            {
                "kind": "agy_permissions",
                "path": path,
                "severity": "warning",
                "detail": "cannot inspect Antigravity permissions: "
                + redact_untrusted_text(str(exc), keep=agy_settings_display_paths(settings_path)),
            }
        ]
    entries = [entry for entry in report.get("findings", []) if isinstance(entry, dict)]
    counts: dict[str, int] = {}
    for entry in entries:
        counts[str(entry.get("kind"))] = counts.get(str(entry.get("kind")), 0) + 1
    summary = " ".join(f"{kind}={counts[kind]}" for kind in sorted(counts))
    status = report.get("status")
    if status == "absent":
        return [
            {
                "kind": "agy_permissions",
                "path": path,
                "severity": "info",
                "status": "absent",
                "detail": (
                    "Antigravity settings file is absent; preview with `workbay permissions sync --harness agy`, "
                    f"then run `{_AGY_SYNC_COMMAND}` to project WorkBay's MCP permissions"
                ),
            }
        ]
    broad = [entry for entry in entries if entry.get("kind") == "broad_mcp_grant"]
    missing_guards = [entry for entry in entries if entry.get("kind") == "missing_required_rule"]
    if broad or missing_guards:
        remedies = []
        if missing_guards:
            remedies.append(f"run `{_AGY_SYNC_COMMAND}` to restore the required deny/ask guards")
        if broad:
            named = {entry.get("server") for entry in broad}
            labels = {str(server) for server in named if is_safe_mcp_server_id(server)}
            if any(not is_safe_mcp_server_id(server) for server in named):
                labels.add("an unspecified MCP server")
            servers = ", ".join(sorted(labels))
            remedies.append(
                f"narrow or remove the broad mcp(<server>/*) allow for {servers} by hand "
                "(WorkBay never edits operator-authored rules)"
            )
        return [
            {
                "kind": "agy_permissions",
                "path": path,
                "severity": "warning",
                "status": str(status),
                "detail": f"{summary}; " + "; ".join(remedies),
            }
        ]
    if entries:
        return [
            {
                "kind": "agy_permissions",
                "path": path,
                "severity": "info",
                "status": str(status),
                "detail": f"{summary}; run `{_AGY_SYNC_COMMAND}` to sync WorkBay's optional allows",
            }
        ]
    return []


def _doctor_permission_capabilities(active: frozenset[str], policy: Any) -> list[Finding]:
    """One ``info`` note per active harness with no permission projection (zero silent drops)."""
    from workbay_bootstrap.harness_permissions import HARNESS_PERMISSION_SPECS
    from workbay_bootstrap.harnesses import HARNESSES

    findings: list[Finding] = []
    for key in sorted(active):
        spec = HARNESS_PERMISSION_SPECS.get(key)
        if spec is None or spec.status != "unsupported_by_harness":
            continue
        reason = spec.unsupported_reason or "unsupported_by_harness"
        detail = f"{key}: unsupported_by_harness ({reason}); WorkBay permission rules are not projected"
        if policy is not None:
            try:
                projection = HARNESSES[key].compile_permissions(policy)
            except ValueError:
                projection = None
            if projection is not None and projection.warnings:
                detail = f"{key}: unsupported_by_harness ({reason}); {projection.warnings[0]}"
        findings.append(
            {
                "kind": "permission_capability",
                "path": spec.target_path or key,
                "severity": "info",
                "harness": key,
                "reason": reason,
                "detail": detail,
            }
        )
    return findings


def _doctor_embedding_artifacts(target: Path) -> list[Finding]:
    """Delivery-state for the pinned embedding model (C1 / S5).

    Informational when unprovisioned; warnings when partially delivered, digest-
    mismatched, or the runtime extra is absent while artifacts verify.
    """
    from workbay_bootstrap.embedding_backfill_doctor import (
        _doctor_embeddings_disabled,
        _EmbeddingEnvUnavailable,
    )
    from workbay_bootstrap.embedding_provision import (
        embedding_env_path,
        parse_embedding_env_file,
        sha256_file,
    )

    rel_env = ".workbay/embedding.env"
    env_path = embedding_env_path(target)
    findings: list[Finding] = []

    # A worktree that has deliberately opted out (process-env or file gate) is
    # not "drifted": provisioning was intentionally skipped, so stay silent
    # rather than nag with unprovisioned / incomplete-env notes. Delegate to
    # the same nonempty-process-overlay rule the backfill-gap facet uses
    # (embedding_backfill_doctor._doctor_embeddings_disabled) so the two
    # facets co-emitted from doctor(include_embedding_state=True) cannot
    # disagree on a quoted file value or a process overlay
    # (CL0816-SEMRET-R3REV-claude-04). An interpreter that lacks
    # mcp-workbay-handoff cannot evaluate the shared rule; stay silent
    # (fail-safe, matching the backfill facet's own UNMEASURABLE handling)
    # rather than nag with a possibly-wrong drift note.
    try:
        if _doctor_embeddings_disabled(target):
            return findings
        env_vars = parse_embedding_env_file(target)
    except _EmbeddingEnvUnavailable:
        return findings
    except (OSError, UnicodeError):
        return [
            {
                "kind": "embedding_artifact_env_unreadable",
                "path": rel_env,
                "severity": "warning",
                "message": "Embedding settings are unreadable. Run `workbay embeddings --enable` to regenerate them.",
            }
        ]

    model = env_vars.get("WORKBAY_HANDOFF_EMBEDDING_MODEL", "").strip()
    tokenizer = env_vars.get("WORKBAY_HANDOFF_EMBEDDING_TOKENIZER", "").strip()
    model_sha = env_vars.get("WORKBAY_HANDOFF_EMBEDDING_MODEL_SHA256", "").strip()
    tok_sha = env_vars.get("WORKBAY_HANDOFF_EMBEDDING_TOKENIZER_SHA256", "").strip()

    if not env_path.is_file():
        findings.append(
            {
                "kind": "embedding_artifact_env_unwritten",
                "path": rel_env,
                "severity": "info",
                "message": (
                    "embedding model not provisioned; run "
                    "`workbay-bootstrap provision-embeddings --target <worktree>` "
                    "or re-run install/repair (use --no-embeddings to opt out)"
                ),
            }
        )
        return findings

    specs = (
        ("model", model, model_sha),
        ("tokenizer", tokenizer, tok_sha),
    )
    artifacts_ok = True
    for label, path_str, expected_sha in specs:
        if not path_str or not expected_sha:
            findings.append(
                {
                    "kind": "embedding_artifact_env_unwritten",
                    "path": rel_env,
                    "severity": "warning",
                    "message": f"embedding env incomplete: missing {label} path or digest",
                }
            )
            artifacts_ok = False
            continue
        artifact = Path(path_str)
        if not artifact.is_file():
            findings.append(
                {
                    "kind": "embedding_artifact_missing",
                    "path": str(artifact),
                    "severity": "warning",
                    "message": f"embedding {label} artifact not found at provisioned path",
                }
            )
            artifacts_ok = False
            continue
        actual = sha256_file(artifact)
        if actual != expected_sha:
            findings.append(
                {
                    "kind": "embedding_artifact_digest_mismatch",
                    "path": str(artifact),
                    "severity": "warning",
                    "message": (
                        f"embedding {label} digest mismatch (expected {expected_sha}, got {actual}); re-run repair"
                    ),
                }
            )
            artifacts_ok = False

    if artifacts_ok:
        from workbay_bootstrap import runtime_interp

        interpreter = runtime_interp.resolve_tool_python("mcp-workbay-handoff")
        reason = ""
        extra_absent = False
        if not interpreter and runtime_interp.last_reject_reason().startswith("probe_"):
            reason = runtime_interp.last_reject_reason()
        elif interpreter:
            try:
                status, _missing, reason = _probe_embeddings_runtime_status(interpreter)
                extra_absent = status == "missing"
            except Exception:  # noqa: BLE001 — probe failure must not crash doctor
                reason = "probe_exception"
        else:
            interpreter = f"{sys.executable} (handoff MCP console unresolved)"
            try:
                extra_absent = any(importlib.util.find_spec(mod) is None for mod in _EMBEDDINGS_RUNTIME_MODULES)
            except ImportError:
                extra_absent = True
        if reason:
            findings.append(
                {
                    "kind": "embedding_extra_unverified",
                    "path": rel_env,
                    "severity": "info",
                    "message": (
                        "embeddings runtime extra could not be verified in the handoff MCP serving interpreter "
                        f"({interpreter or 'unresolved'}; reason: {reason}); re-run doctor, or check the uv tool env"
                    ),
                }
            )
        if extra_absent:
            findings.append(
                {
                    "kind": "embedding_extra_absent",
                    "path": rel_env,
                    "severity": "warning",
                    "message": f"{_EMBEDDING_EXTRA_ABSENT_MESSAGE} (probed interpreter: {interpreter})",
                }
            )

    return findings


# Truthy/falsey set for WORKBAY_REINJECT_SEMANTIC — mirrors reinject-context
# ``_semantic_enabled`` (process env, else target ``.workbay/embedding.env``).
_REINJECT_SEMANTIC_FALSEY = frozenset({"", "0", "false", "no", "off"})
_REINJECT_HOOK_MARKER = "reinject-context"
_REINJECT_IMPORT_PROBE = "import workbay_handoff_mcp.embeddings.reinjection"
_REINJECT_PROVISION_REMEDY = "workbay-bootstrap provision-embeddings --target <target>"

# The probed interpreter is a uv tool venv (no pip); name the uv repairs (#12).
_EMBEDDING_EXTRA_ABSENT_MESSAGE = (
    "embedding artifacts are provisioned but the optional runtime extra is not "
    "installed. Repair: reinstall the front-door tool with "
    '`uv tool install --force --no-sources "workbay @ <git spec>" '
    '--with "mcp-workbay-handoff[embeddings] @ <git spec>"` (same --with closure '
    "as its uv-receipt.toml), then `workbay install --target <target> --with-embeddings` "
    "for the MCP tool"
)


def _reinject_semantic_armed(target: Path) -> bool:
    """Whether semantic reinjection resolves truthy for ``target`` [OBS-08].

    Resolution mirrors the reinject hook: process env wins (set-if-unset load
    of ``.workbay/embedding.env``), else the target's embedding env file.
    """
    from workbay_bootstrap.embedding_provision import parse_embedding_env_file

    raw = os.environ.get("WORKBAY_REINJECT_SEMANTIC")
    if raw is None:
        raw = parse_embedding_env_file(target).get("WORKBAY_REINJECT_SEMANTIC", "")
    return (raw or "").strip().lower() not in _REINJECT_SEMANTIC_FALSEY


def _reinject_hook_wired(target: Path) -> bool:
    """True when SessionStart configs name the reinject-context hook [REF-19].

    Reuses coherence enumeration/command walkers so doctor stays single-sourced
    with hook-coherence settings*.json discovery — no forked settings parser.
    """
    from workbay_bootstrap.coherence import (
        _enumerate_hook_configs,
        _iter_command_strings,
    )

    for config in _enumerate_hook_configs(target):
        try:
            data = json.loads(config.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict):
            continue
        hooks = data.get("hooks")
        if not isinstance(hooks, dict):
            continue
        session_start = hooks.get("SessionStart")
        if session_start is None:
            continue
        for command in _iter_command_strings(session_start):
            if _REINJECT_HOOK_MARKER in command:
                return True
    return False


def _resolve_hook_healed_python(target: Path) -> str:
    """Interpreter path the reinject hook would heal into for ``target``.

    Prefer the target's live ``scripts/hooks/_interp._venv_python`` when present
    (same rules the SessionStart hook uses); fall back to probing
    ``<target>/.venv`` layouts so doctor still works without the hook surface.
    """
    interp_py = target / "scripts" / "hooks" / "_interp.py"
    if interp_py.is_file():
        try:
            spec = importlib.util.spec_from_file_location("_wb_doctor_hook_interp", interp_py)
            if spec is not None and spec.loader is not None:
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                resolved = mod._venv_python(str(target.resolve()))
                if resolved:
                    return str(resolved)
        except Exception:  # noqa: BLE001 — best-effort; fall through
            pass
    root = str(target.resolve())
    for rel in (("bin", "python"), ("Scripts", "python.exe")):
        candidate = os.path.join(root, ".venv", *rel)
        if os.path.exists(candidate):
            return candidate
    # Git-only installs have no <target>/.venv; probe the runtime uv-tool
    # console interpreter (the one mcp_launch.py execs) before giving up.
    # Call-time attribute lookup so monkeypatches of
    # workbay_bootstrap.runtime_interp.resolve_tool_python reach this path.
    from workbay_bootstrap import runtime_interp

    runtime_py = runtime_interp.resolve_tool_python("mcp-workbay-handoff")
    if runtime_py:
        return runtime_py
    return ""


def _reinject_model_artifacts_resolve(target: Path) -> bool:
    """True when embedding model/tokenizer paths from env resolve to files."""
    from workbay_bootstrap.embedding_provision import parse_embedding_env_file

    env_vars = parse_embedding_env_file(target)
    # Process env wins for model paths the same way load_embedding_env does.
    model = (
        os.environ.get("WORKBAY_HANDOFF_EMBEDDING_MODEL") or env_vars.get("WORKBAY_HANDOFF_EMBEDDING_MODEL", "")
    ).strip()
    tokenizer = (
        os.environ.get("WORKBAY_HANDOFF_EMBEDDING_TOKENIZER") or env_vars.get("WORKBAY_HANDOFF_EMBEDDING_TOKENIZER", "")
    ).strip()
    if not model or not tokenizer:
        return False
    return Path(model).is_file() and Path(tokenizer).is_file()


def _probe_reinject_import(interpreter: str) -> bool:
    """Run ``interpreter -c`` import of embeddings.reinjection; short timeout."""
    import subprocess

    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    if not interpreter:
        return False
    try:
        proc = run_external(
            [interpreter, "-c", _REINJECT_IMPORT_PROBE],
            call_class="probe",
            check=False,
            capture_output=True,
            text=True,
            timeout_override=10,
        )
        return int(proc.returncode) == 0
    except (OSError, ExternalCallTimeout, subprocess.TimeoutExpired):
        return False


def _doctor_reinject_readiness(target: Path) -> list[Finding]:
    """internal: semantic reinject readiness (opt-in observability).

    Detect-and-guide only ([RES-02] / Resolved decision 1) — never auto-install.

    - wired + armed + (import fails OR model paths missing) → warning
    - armed but not wired → info (dead instrumentation [OBS-08])
    - wired but not armed, neither, or healthy wired+armed → no finding

    Findings must stay on the ``include_embedding_state`` opt-in path so they
    never enter repair's drift-loop findings list.
    """
    target = Path(target).resolve()
    findings: list[Finding] = []
    wired = _reinject_hook_wired(target)
    armed = _reinject_semantic_armed(target)

    if armed and not wired:
        findings.append(
            {
                "kind": "reinject_readiness_armed_not_wired",
                "path": ".claude/settings",
                "severity": "info",
                "message": (
                    "WORKBAY_REINJECT_SEMANTIC is armed but the reinject-context "
                    "SessionStart hook is not wired in settings*.json; semantic "
                    "reinjection is dead instrumentation until the hook is installed "
                    "(--install-claude-reinject-hook[-local])"
                ),
            }
        )
        return findings

    if not (wired and armed):
        return findings

    interpreter = _resolve_hook_healed_python(target)
    import_ok = _probe_reinject_import(interpreter)
    artifacts_ok = _reinject_model_artifacts_resolve(target)
    if import_ok and artifacts_ok:
        return findings

    interp_label = interpreter or "(no .venv python found)"
    causes: list[str] = []
    remedies: list[str] = []
    if not import_ok:
        causes.append(f"cannot import workbay_handoff_mcp.embeddings.reinjection via {interp_label}")
        # provision-embeddings covers MODEL ARTIFACTS only (0115 S3 grounding:
        # embedding_provision.provision downloads + writes embedding.env; no
        # path installs the runtime extra). The import failure needs the extra
        # in the healed venv — name that remedy, not just provisioning [AGT-08].
        remedies.append(
            "install the optional 'embeddings' extra of mcp-workbay-handoff: "
            "at the workspace root of a WorkBay git checkout, run "
            "`uv sync --locked --all-packages --extra embeddings`, then serve handoff "
            "from that checkout's `.venv`"
        )
    if not artifacts_ok:
        causes.append("embedding model/tokenizer paths do not resolve")
        remedies.append(f"run `{_REINJECT_PROVISION_REMEDY}`")
    findings.append(
        {
            "kind": "reinject_readiness_unavailable",
            "path": interp_label,
            "severity": "warning",
            "message": (
                "semantic reinject is wired and armed but not ready: "
                + "; ".join(causes)
                + "; remedy: "
                + "; then ".join(remedies)
            ),
        }
    )
    return findings


def _doctor_tracked_overlay_boundary(target: Path) -> list[Finding]:
    from .overlay_boundary import validate_tracked_overlay_boundary

    findings: list[Finding] = []
    for item in validate_tracked_overlay_boundary(target):
        findings.append(
            {
                "kind": "tracked_overlay_boundary",
                "path": item["path"],
                "message": item["message"],
                "violation": item["kind"],
            }
        )
    return findings


def _hash_local_files(root: Path) -> dict[str, str] | None:
    """Map of payload-relative path -> git blob OID for a surface's content.

    Works for a single file (key ``""``) or a directory tree. Returns ``None``
    when hashing fails (git unavailable or unreadable content) so the caller
    can skip classification instead of guessing.
    """
    import subprocess

    from workbay_bootstrap.external import run_external

    if root.is_file():
        files: dict[str, Path] = {"": root}
    else:
        files = {p.relative_to(root).as_posix(): p for p in sorted(root.rglob("*")) if p.is_file()}
    if not files:
        return {}
    try:
        out = run_external(
            ["git", "hash-object", "--", *[str(p) for p in files.values()]],
            call_class="git",
            check=True,
            capture_output=True,
            text=True,
        ).stdout.split()
    except (OSError, subprocess.CalledProcessError):
        return None
    if len(out) != len(files):
        return None
    return dict(zip(files.keys(), out))


def _payload_blob_index(clone: Path, sha: str, payload_rel: str) -> dict[str, str] | None:
    """Blob OIDs for ``payload_rel`` at revision ``sha``, keyed like
    ``_hash_local_files`` (relative to the payload path, ``""`` for a file)."""
    import subprocess

    from workbay_bootstrap.external import run_external

    try:
        out = run_external(
            ["git", "-C", str(clone), "ls-tree", "-r", sha, "--", payload_rel],
            call_class="git",
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return None
    index: dict[str, str] = {}
    for line in out.splitlines():
        meta, _, path = line.partition("\t")
        parts = meta.split()
        if len(parts) != 3 or parts[1] != "blob":
            continue
        if path == payload_rel:
            rel = ""
        elif path.startswith(payload_rel + "/"):
            rel = path[len(payload_rel) + 1 :]
        else:
            continue
        index[rel] = parts[2]
    return index


def _strip_excluded_children(index: dict[str, str], excluded: frozenset[str]) -> dict[str, str]:
    """Drop carve-excluded children from a surface blob index.

    A carved surface (:data:`SURFACE_CHILD_EXCLUSIONS`) is materialized
    *without* its excluded children, so comparing a local copy against the
    full payload tree would never match — every carved surface would
    misclassify as ``local_override``. Filtering both sides of the comparison
    restores the carve semantics: keys are payload-relative (``""`` for a
    file), so a key's first path component naming an excluded child drops it.
    """
    if not excluded:
        return index
    return {rel: oid for rel, oid in index.items() if rel.partition("/")[0] not in excluded}


_REMOTE_AGENT_RECIPE_RESOLVER_TOKENS = (
    "_agent_spec_resolve_argv()",
    "{brief_file}",
    "{brief_inline}",
    "{schema_file}",
    "{schema_inline}",
    "{result_file}",
    "{stream_file}",
    "{run_log}",
    "{debug_file}",
    "{out_dir}",
)

_AGENT_SPEC_VARIABLE = re.compile(r"\bAGENT_SPEC_[A-Z0-9_]+\b")


def _is_exact_agent_spec_expansion(
    expression: str,
    spec_value: str,
    *,
    allow_escaped_dollar: bool = False,
) -> bool:
    """Return whether an expression is exactly one supported spec expansion."""
    dollar = r"\\?\$" if allow_escaped_dollar else r"\$"
    variable = rf"\b{re.escape(spec_value)}\b"
    forms = (
        rf"{dollar}{variable}",
        rf"{dollar}\{{{variable}\}}",
        rf'"{dollar}{variable}"',
        rf'"{dollar}\{{{variable}\}}"',
        rf"{dollar}\{{{variable}:\?[^}}]*\}}",
        rf'"{dollar}\{{{variable}:\?[^}}]*\}}"',
    )
    pattern = re.compile(rf"^(?:{'|'.join(forms)})$")
    return pattern.match(expression) is not None


def _recipe_resolver_body(script_text: str) -> str | None:
    """Return the single complete argv resolver body, or ``None`` if malformed."""
    declarations = list(re.finditer(r"(?m)^_agent_spec_resolve_argv\(\)\s*\{\s*$", script_text))
    if len(declarations) != 1:
        return None
    body_start = declarations[0].end()
    closing = re.search(r"(?m)^}\s*$", script_text[body_start:])
    if closing is None:
        return None
    return script_text[body_start : body_start + closing.start()]


def _strip_shell_comments(script_text: str) -> str:
    """Remove shell comments while preserving hashes inside quotes or escapes."""
    result: list[str] = []
    quote: str | None = None
    escaped = False
    in_comment = False
    for char in script_text:
        if in_comment:
            if char in "\r\n":
                result.append(char)
                in_comment = False
            continue
        if escaped:
            result.append(char)
            escaped = False
            continue
        if char == "\\" and quote != "'":
            result.append(char)
            escaped = True
            continue
        if quote is not None:
            result.append(char)
            if char == quote:
                quote = None
            continue
        if char in {"'", '"'}:
            quote = char
            result.append(char)
            continue
        if char == "#":
            in_comment = True
            continue
        result.append(char)
    return "".join(result)


def _case_arm_body(resolver_body: str, token: str) -> str | None:
    """Return the body of one unique placeholder arm, with comments removed."""
    lines = _strip_shell_comments(resolver_body).splitlines()
    arm_start = [index for index, line in enumerate(lines) if line.strip() == f"'{token}')"]
    if len(arm_start) != 1:
        return None
    arm_end = next(
        (index for index in range(arm_start[0] + 1, len(lines)) if lines[index].strip() == ";;"),
        None,
    )
    if arm_end is None:
        return None
    return "\n".join(lines[arm_start[0] + 1 : arm_end])


def _recipe_resolver_spec_values(script_text: str) -> dict[str, str] | None:
    """Read the placeholder-to-spec-variable map from the shipped renderer."""
    resolver_body = _recipe_resolver_body(script_text)
    if resolver_body is None:
        return None
    result: dict[str, str] = {}
    for token in _REMOTE_AGENT_RECIPE_RESOLVER_TOKENS[1:]:
        arm_body = _case_arm_body(resolver_body, token)
        if arm_body is None:
            return None
        variables = set(_AGENT_SPEC_VARIABLE.findall(arm_body))
        if len(variables) != 1:
            return None
        result[token] = variables.pop()
    return result


def _case_arm_handles_argv_placeholder(resolver_body: str, token: str, spec_value: str) -> bool:
    """Require the placeholder arm to assign argv from its matching spec value."""
    arm_body = _case_arm_body(resolver_body, token)
    if arm_body is None:
        return False
    executable_lines = [line.strip() for line in arm_body.splitlines() if line.strip()]
    assignment_lines = [line for line in executable_lines if re.fullmatch(r"AGENT_ARGV\[\s*\$_i\s*\]=.*", line)]
    if len(assignment_lines) != 1:
        return False
    if token == "{brief_inline}":
        inline_assignments = [line for line in executable_lines if re.fullmatch(r"_brief_inline=.*", line)]
        if len(executable_lines) != 2:
            return False
        if len(inline_assignments) != 1:
            return False
        inline_read = re.match(
            r"""^_brief_inline="\$\(\s*cat\s+(.+?)\s*;\s*printf\s+'x'\s*\)"$""",
            inline_assignments[0],
        )
        returns_inline_value = re.match(
            r'^AGENT_ARGV\[\s*\$_i\s*\]="\$\{_brief_inline%x\}"$',
            assignment_lines[0],
        )
        return (
            inline_read is not None
            and _is_exact_agent_spec_expansion(inline_read.group(1), spec_value)
            and returns_inline_value is not None
        )
    assignment = re.match(
        r"^AGENT_ARGV\[\s*\$_i\s*\]=(.*?)$",
        assignment_lines[0],
    )
    return (
        len(executable_lines) == 1
        and assignment is not None
        and _is_exact_agent_spec_expansion(assignment.group(1), spec_value)
    )


def _redirect_resolver_problem(script_text: str, spec_values: dict[str, str]) -> str | None:
    """Return the first redirect placeholder arm that maps to the wrong value."""
    start_marker = "    _spec_stdin='${AGENT_SPEC_STDIN}'"
    end_marker = "    # Reject unresolved '{...}' redirect tokens (same contract as argv) [WEB-02]."
    if script_text.count(start_marker) != 1 or script_text.count(end_marker) != 1:
        return "redirect resolver"
    start = script_text.index(start_marker) + len(start_marker)
    end = script_text.index(end_marker)
    if end < start:
        return "redirect resolver"
    redirect_body = _strip_shell_comments(script_text[start:end])
    redirect_tokens = tuple(token for token in spec_values if token not in {"{brief_inline}", "{schema_inline}"})
    for field in ("_spec_stdin", "_spec_stdout", "_spec_stderr"):
        for token in redirect_tokens:
            pattern = re.compile(rf"^\s*'{re.escape(token)}'\)\s+{field}=([^\n]*?)\s*;;\s*$")
            matches = [pattern.match(line) for line in redirect_body.splitlines()]
            values = [match.group(1) for match in matches if match is not None]
            if len(values) != 1 or not _is_exact_agent_spec_expansion(
                values[0], spec_values[token], allow_escaped_dollar=True
            ):
                return token
    return None


def _remote_agent_recipe_resolver_problem(script_text: str, spec_values: dict[str, str]) -> str | None:
    resolver_body = _recipe_resolver_body(script_text)
    if resolver_body is None:
        return "_agent_spec_resolve_argv"
    for token in spec_values:
        if not _case_arm_handles_argv_placeholder(resolver_body, token, spec_values[token]):
            return token
    return _redirect_resolver_problem(script_text, spec_values)


@dataclass(frozen=True)
class _LocalSurfaceProbe:
    status: Literal["compatible", "incompatible", "unprobed"]
    reason: str | None = None


def _local_surface_is_incompatible(surface: str, local: Path, payload: Path) -> _LocalSurfaceProbe:
    """Probe known compatibility contracts without treating edits as drift.

    Only surfaces with an explicit contract are checked here. A compatible
    local edit remains a ``local_override``; an older recipe transport that
    cannot resolve the current agent-spec placeholders is unsafe to dispatch.
    Read failures are unprobed rather than being interpreted as compatible.
    """
    if surface != "scripts/remote_agent.sh":
        return _LocalSurfaceProbe("compatible")
    try:
        payload_text = payload.read_text()
        local_text = local.read_text()
    except (OSError, UnicodeError) as exc:
        return _LocalSurfaceProbe("unprobed", type(exc).__name__)
    # A package revision that no longer declares this contract must not make
    # every local copy fail the probe; require the canonical payload to define
    # all markers before comparing the consumer's copy.
    if not all(token in payload_text for token in _REMOTE_AGENT_RECIPE_RESOLVER_TOKENS):
        return _LocalSurfaceProbe("compatible")
    # The installed resolver is the renderer source of truth. Extract its
    # placeholder-to-AGENT_SPEC_* mapping once, then use that table for both
    # argv and redirect arms in the consumer's copy.
    spec_values = _recipe_resolver_spec_values(payload_text)
    if spec_values is None:
        return _LocalSurfaceProbe("compatible")
    incompatible_reason = _remote_agent_recipe_resolver_problem(local_text, spec_values)
    if incompatible_reason is not None:
        return _LocalSurfaceProbe("incompatible", incompatible_reason)
    return _LocalSurfaceProbe("compatible")


def _matches_older_payload_revision(
    clone: Path,
    payload: Path,
    local_index: dict[str, str],
    *,
    excluded_children: frozenset[str] = frozenset(),
) -> bool:
    """True when the local content exactly matches the payload path at any
    revision in the clone's history — the update-starvation signature.

    ``excluded_children`` filters carve-excluded children out of each
    historical payload index (``local_index`` must already be filtered by the
    caller) so a carved surface can match the rest of an older revision even
    when that revision shipped the excluded children.
    """
    import subprocess

    try:
        payload_rel = payload.resolve().relative_to(clone.resolve()).as_posix()
    except ValueError:
        return False
    from workbay_bootstrap.external import run_external

    try:
        shas = run_external(
            ["git", "-C", str(clone), "log", "--format=%H", "--", payload_rel],
            call_class="git",
            check=True,
            capture_output=True,
            text=True,
        ).stdout.split()
    except (OSError, subprocess.CalledProcessError):
        return False
    for sha in shas:
        index = _payload_blob_index(clone, sha, payload_rel)
        if index is None:
            continue
        if _strip_excluded_children(index, excluded_children) == local_index:
            return True
    return False


def _doctor_local_surfaces(
    target: Path,
    clone: Path,
    manifest: dict[str, Any],
    *,
    is_package_source: bool,
) -> list[Finding]:
    """Classify ``source=local`` surfaces against the payload (implementation note S1).

    - identical to current payload -> ``local_redundant`` finding (adoption
      candidate)
    - identical to an *older* payload revision -> ``local_stale`` finding (a
      bootstrap-era copy silently starving updates)
    - fails a declared compatibility probe -> ``local_incompatible`` warning
    - cannot be read by a declared compatibility probe -> ``local_unprobed``
      warning, because compatibility was not established
    - matches no payload revision -> ``local_override`` with ``severity=info``:
      consumer-authored, respected, never repair-eligible, never affects the
      doctor exit code.

    History matching needs the git clone; the package source has none, so its
    divergent local content falls back to ``local_override`` (safe default)
    while ``local_redundant`` still works via filesystem comparison.
    """
    local_entries = [
        entry
        for entry in (manifest.get("surfaces") or [])
        if isinstance(entry, dict) and entry.get("source") == "local"
    ]
    if not local_entries:
        return []
    history_available = False
    if is_package_source:
        from workbay_bootstrap.install import _package_source_root

        try:
            source_root = _package_source_root(None)
        except Exception:
            return []
    else:
        if not (clone / ".git").exists():
            # missing_clone is already reported; nothing to diff against.
            return []
        source_root = clone
        history_available = True
    findings: list[Finding] = []
    for entry in local_entries:
        surface = entry.get("path", "")
        if _is_worktree_workflow_prompts(manifest, Path(surface)):
            continue
        local = target / surface
        if not local.exists():
            # Broken symlink or deleted path: name it instead of skipping
            # silently (the never-silent goal of implementation note). Informational
            # only — nothing exists to drift-classify or adopt.
            findings.append({"kind": "local_missing", "path": surface, "severity": "info"})
            continue
        payload = _resolve_in_clone(source_root, surface)
        if not payload.exists():
            # No shipped counterpart: consumer-owned path, nothing to compare.
            continue
        local_index = _hash_local_files(local)
        if local_index is None:
            # Hashing failed (git unavailable / unreadable content): name the
            # surface rather than leaving it indistinguishable from clean. The
            # independent compatibility probe can still establish a warning.
            local_probe = _local_surface_is_incompatible(surface, local, payload)
            if local_probe.status == "incompatible":
                findings.append(
                    {
                        "kind": "local_incompatible",
                        "path": surface,
                        "severity": "warning",
                        "detail": (
                            f"local remote transport has an absent, malformed, or incomplete "
                            f"recipe-resolver arm for placeholder {local_probe.reason}; "
                            "run `workbay-bootstrap repair --replace-local scripts/remote_agent.sh` "
                            "to back it up and restore the payload"
                        ),
                    }
                )
            elif local_probe.status == "unprobed":
                findings.append(
                    {
                        "kind": "local_unprobed",
                        "path": surface,
                        "severity": "warning",
                        "message": (f"local compatibility probe could not read the surface: {local_probe.reason}"),
                    }
                )
            else:
                findings.append({"kind": "local_unreadable", "path": surface, "severity": "info"})
            continue
        # Carved surfaces are materialized without their excluded children;
        # compare both sides minus those children or the carve itself would
        # force every carved surface into local_override. Generated-kind
        # children are likewise stripped so derived files do not force
        # local_override.
        generated_under = [g for g in surfaces_for_kind("generated") if _is_under(surface, g)]
        if any(g == surface for g in generated_under):
            continue
        excluded = SURFACE_CHILD_EXCLUSIONS.get(surface, frozenset())
        generated_children = frozenset(_rel_under(surface, g) for g in generated_under)
        excluded = excluded | generated_children
        local_index = _strip_excluded_children(local_index, excluded)
        payload_index = _hash_local_files(payload)
        if payload_index is not None and local_index == _strip_excluded_children(payload_index, excluded):
            findings.append({"kind": "local_redundant", "path": surface})
            continue
        if history_available and _matches_older_payload_revision(
            clone, payload, local_index, excluded_children=excluded
        ):
            findings.append({"kind": "local_stale", "path": surface})
            continue
        local_probe = _local_surface_is_incompatible(surface, local, payload)
        if local_probe.status == "incompatible":
            findings.append(
                {
                    "kind": "local_incompatible",
                    "path": surface,
                    "severity": "warning",
                    "detail": (
                        f"local remote transport has an absent, malformed, or incomplete "
                        f"recipe-resolver arm for placeholder {local_probe.reason}; "
                        "run `workbay-bootstrap repair --replace-local scripts/remote_agent.sh` "
                        "to back it up and restore the payload"
                    ),
                }
            )
            continue
        if local_probe.status == "unprobed":
            findings.append(
                {
                    "kind": "local_unprobed",
                    "path": surface,
                    "severity": "warning",
                    "message": (f"local compatibility probe could not read the surface: {local_probe.reason}"),
                }
            )
            continue
        findings.append({"kind": "local_override", "path": surface, "severity": "info"})
    return findings


_MANAGED_SURFACE_BY_CONFIG_PATH: dict[str, str] = {
    path: surface for surface, path in _CONFIG_PATH_BY_MANAGED_SURFACE.items()
}


def _registered_managed_surfaces(manifest: Mapping[str, object]) -> list[str]:
    """Return the managed-surface names recorded in the ledger's configs.

    Doctor / repair only reconcile surfaces that ``install`` actually
    wrote. Legacy ledgers without ``.codex/config.toml`` therefore skip
    codex even when the resolved map is supplied.
    """
    registered: list[str] = []
    for entry in manifest.get("configs") or []:
        if not isinstance(entry, dict):
            continue
        path = entry.get("path")
        surface = _MANAGED_SURFACE_BY_CONFIG_PATH.get(str(path))
        if surface is not None and surface not in registered:
            registered.append(surface)
    ownership = manifest.get(_MCP_OWNERSHIP_KEY)
    if manifest.get("mcp_servers") and isinstance(ownership, dict) and isinstance(ownership.get("surfaces"), dict):
        registered.extend(
            surface
            for surface in _CONFIG_PATH_BY_MANAGED_SURFACE
            if surface in ownership["surfaces"] and surface not in registered
        )
    return registered


def _doctor_mcp_config_drift(
    target: Path,
    manifest: Mapping[str, object],
    mcp_servers: Mapping[str, Mapping[str, Any]],
) -> list[Finding]:
    """Run ``sync_mcp_configs(check_only=True)`` and translate per-surface
    drift into ``config_drift`` findings.

    Filtered to surfaces the ledger says ``install`` wrote so doctor
    does not invent drift for surfaces the consumer never opted into.
    """
    from workbay_bootstrap.mcp_sync import sync_mcp_configs

    surfaces = _registered_managed_surfaces(manifest)
    if not surfaces:
        return []
    report = sync_mcp_configs(target, mcp_servers, surfaces=surfaces, check_only=True)
    return [{"kind": "config_drift", "path": s.path} for s in report.surfaces if s.drift]


_DIRECT_HANDOFF_EMBEDDINGS_PROBE = """
import os
import sys
from workbay_handoff_mcp import cli
from workbay_handoff_mcp.api import _check_embedding_provider

launch_args = sys.argv[1:]
if cli._build_parser().parse_args(launch_args).subcommand != 'serve-stdio':
    raise SystemExit(2)

def check_provider(*args, **kwargs):
    # Observe what the serving entry point actually loaded before it starts
    # the server. Passing an explicit env bypasses doctor-only file loading.
    check = _check_embedding_provider(dict(os.environ))
    if not check.get('configured'):
        print('unconfigured')
    elif not check.get('artifacts_verified'):
        print('invalid_artifacts')
    elif not check.get('runtime_available'):
        print('runtime_missing')
    else:
        print('ready')
    raise SystemExit(0)

cli.build_handoff_mcp = check_provider
cli.main(launch_args)
"""


def _probe_direct_handoff_embeddings(
    target: Path,
    command: str,
    args: tuple[str, ...],
    env_overrides: Mapping[str, str],
) -> str:
    from workbay_bootstrap.external import ExternalCallTimeout, run_external
    from workbay_bootstrap.runtime_interp import resolve_tool_console, resolve_tool_python

    console = resolve_tool_console("mcp-workbay-handoff")
    resolved = shutil.which(command)
    if not console or not resolved or Path(resolved).resolve() != Path(console).resolve():
        return "unverified_console"
    python = resolve_tool_python("mcp-workbay-handoff")
    if not python:
        return "unverified_console"
    try:
        proc = run_external(
            [python, "-I", "-B", "-c", _DIRECT_HANDOFF_EMBEDDINGS_PROBE, *args],
            call_class="probe",
            timeout_override=10,
            cwd=target,
            env={**os.environ, **env_overrides},
            check=False,
            capture_output=True,
            text=True,
        )
    except ExternalCallTimeout:
        return "timeout"
    except OSError:
        return "unverified_console"
    return proc.stdout.strip() if proc.returncode == 0 else "unverified_console"


def _doctor_mcp_launch_readiness(target: Path, manifest: Mapping[str, object]) -> list[Finding]:
    from workbay_bootstrap.embedding_provision import EMBEDDING_ENV_REL, parse_embedding_env_file
    from workbay_bootstrap.mcp_sync import _assert_contained_surface_path

    names = manifest.get("mcp_servers")
    if not isinstance(names, list) or not names:
        return []
    findings: list[Finding] = []
    forms: dict[str, set[str]] = {}
    probes: dict[tuple[Path, str, tuple[str, ...], tuple[tuple[str, str], ...]], str] = {}
    env_path = target / EMBEDDING_ENV_REL
    policy = manifest.get("embeddings_operator_policy")
    selected_policy = policy.get("embeddings_policy") if isinstance(policy, dict) else None
    expect_embeddings = selected_policy != "off" and (
        selected_policy in ("preferred", "required")
        or manifest.get("embeddings_mode") == "verified"
        or env_path.is_file()
    )
    file_env = {}
    if expect_embeddings:
        try:
            file_env = parse_embedding_env_file(target)
        except (OSError, UnicodeError):
            file_env = None
    statuses = {
        "unconfigured": "the serving process has no configured embedding provider",
        "invalid_artifacts": "the serving process could not verify the model and tokenizer pins",
        "runtime_missing": "the serving interpreter lacks the embeddings runtime dependencies",
        "timeout": "the serving interpreter probe timed out",
        "unverified_console": "the registered console could not be qualified for the embedding probe",
    }
    for harness in _registered_managed_surfaces(manifest):
        path = _CONFIG_PATH_BY_MANAGED_SURFACE[harness]
        try:
            _assert_contained_surface_path(target, path)
        except SurfacePathRefusalError:
            continue
        servers = _read_mcp_surface_servers(target, path)
        for name in names:
            if not isinstance(name, str) or not isinstance(spec := servers.get(name), dict):
                continue
            form = _mcp_launch_form(name, spec)
            forms.setdefault(name, set()).add(form)
            if name != "workbay-handoff-mcp" or form != "direct":
                continue
            args = spec.get("args")
            if not isinstance(args, list) or "serve-stdio" not in args or not all(isinstance(arg, str) for arg in args):
                findings.append(
                    {
                        "kind": "mcp_launch_readiness",
                        "path": path,
                        "severity": "warning",
                        "message": f"{name} is registered directly without `serve-stdio`. "
                        "Correct the args and run `workbay mcp-sync --target . --mcp-servers PATH --apply`.",
                    }
                )
                continue
            overrides = {
                key: value
                for key, value in _server_env(spec).items()
                if isinstance(value, str)
                and (key.startswith("WORKBAY_HANDOFF_EMBEDDING") or key == "WORKBAY_REINJECT_SEMANTIC")
            }
            if selected_policy == "off" or not (expect_embeddings or overrides):
                continue
            if file_env is None:
                reason = f"{EMBEDDING_ENV_REL} could not be read"
            else:
                gate = "WORKBAY_HANDOFF_EMBEDDINGS_DISABLED"
                disabled = overrides.get(gate, os.environ.get(gate, "")).strip() or file_env.get(gate, "")
                if disabled.strip().lower() in {"1", "true", "yes"}:
                    continue
                cwd_spec = spec.get("cwd")
                cwd = target / cwd_spec if isinstance(cwd_spec, str) else target
                command = spec["command"]
                if "/" in command:
                    command = str(cwd / command)
                key = (cwd, command, tuple(args), tuple(sorted(overrides.items())))
                if key not in probes:
                    probes[key] = _probe_direct_handoff_embeddings(cwd, command, tuple(args), overrides)
                status = probes[key]
                if status == "ready":
                    continue
                reason = statuses.get(status, "the serving interpreter returned an invalid embedding receipt")
            findings.append(
                {
                    "kind": "mcp_embedding_readiness",
                    "path": path,
                    "severity": "warning",
                    "message": f"{name} direct launch cannot confirm embeddings from {EMBEDDING_ENV_REL} because {reason}. "
                    "Refresh the handoff runtime with `workbay install --target . --with-embeddings` or restore the launcher "
                    "with `workbay mcp-sync --target . --mcp-servers default --apply`.",
                }
            )
    findings.extend(
        {
            "kind": "mcp_launch_form",
            "path": BOOTSTRAP_MANIFEST_NAME,
            "severity": "info",
            "message": f"{name} is registered as {', '.join(sorted(registered_forms))}.",
        }
        for name, registered_forms in sorted(forms.items())
    )
    return findings


def _shim_primary_checkout_root(target: Path) -> Path | None:
    """Primary checkout root for a linked worktree, or ``None``.

    Mirrors the launcher shim's ``_primary_checkout_root``: the parent of the
    shared ``--git-common-dir``. A linked worktree (feature / review / harness
    session) often has no ``.venv`` of its own while the primary checkout does,
    and the shim heals to the primary's console script — so this check must probe
    the primary too, or it would false-positive on a perfectly launchable
    worktree. Best-effort: ``None`` when ``target`` is not inside a git repo.
    """
    from workbay_bootstrap.worktree import (
        NotAGitRepositoryError,
        _common_and_git_dir,
    )

    try:
        common, _ = _common_and_git_dir(target)
    except NotAGitRepositoryError:
        return None
    return common.parent


@dataclass
class _McpLauncherProbe:
    rows: list[dict[str, str]]
    error: str | None = None


def _mcp_launcher_build_rows(target: Path) -> _McpLauncherProbe:
    """Probe the installed shim with its own sibling helpers, then restore imports.

    Missing and older shims make the facet unavailable. Other failures carry a
    diagnostic so doctor and update can distinguish a broken probe from no skew.
    """
    from workbay_bootstrap.install import _MCP_LAUNCH_SHIM

    shim = target / _MCP_LAUNCH_SHIM
    if not shim.is_file():
        return _McpLauncherProbe([])
    try:
        sibling_names = {path.stem for path in shim.parent.glob("*.py")}
        saved_modules = {name: sys.modules[name] for name in sibling_names if name in sys.modules}
        saved_path = sys.path[:]
        before_modules = set(sys.modules)
        try:
            for name in saved_modules:
                sys.modules.pop(name)
            sys.path.insert(0, str(shim.parent))
            spec = importlib.util.spec_from_file_location("_workbay_bootstrap_mcp_launch", shim)
            if spec is None or spec.loader is None:
                raise ImportError(f"cannot load launcher spec: {shim}")
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            probe = getattr(module, "resolved_builds", None)
            registry = getattr(module, "SERVERS", None)
            if not callable(probe) or not isinstance(registry, dict):
                return _McpLauncherProbe([])
            rows: list[dict[str, str]] = []
            for server_id in registry:
                row = probe(server_id, str(target))
                if isinstance(row, dict) and row:
                    rows.append({str(key): str(value) for key, value in row.items()})
            return _McpLauncherProbe(rows)
        finally:
            sys.path[:] = saved_path
            for name, imported in list(sys.modules.items()):
                source = getattr(imported, "__file__", None)
                if name in sibling_names or (
                    name not in before_modules and source and Path(source).resolve().parent == shim.parent.resolve()
                ):
                    sys.modules.pop(name, None)
            sys.modules.update(saved_modules)
    except Exception as exc:  # noqa: BLE001 -- diagnostic failure must not crash doctor
        return _McpLauncherProbe([], f"MCP launcher probe failed for {shim}: {type(exc).__name__}: {exc}")


def _doctor_mcp_launcher_version_skew(
    target: Path,
    *,
    _probe: Callable[[Path], list[dict[str, str]]] | None = None,
) -> list[Finding]:
    """Report repo-venv consoles that shadow a different uv-tool build."""
    target = Path(target).resolve()
    result = _McpLauncherProbe(_probe(target)) if _probe is not None else _mcp_launcher_build_rows(target)
    if result.error:
        from workbay_bootstrap.install import _MCP_LAUNCH_SHIM

        return [
            {
                "kind": "mcp_launcher_probe_failed",
                "path": str(target / _MCP_LAUNCH_SHIM),
                "severity": "warning",
                "detail": result.error,
            }
        ]
    findings: list[Finding] = []
    for row in result.rows:
        launcher_path = row.get("launcher_path", "")
        launcher_version = row.get("launcher_version", "")
        tool_path = row.get("uv_tool_path", "")
        tool_version = row.get("uv_tool_version", "")
        if not launcher_path or not tool_path:
            continue
        if os.path.realpath(launcher_path) == os.path.realpath(tool_path):
            continue
        if not launcher_version or not tool_version:
            continue
        if launcher_version == tool_version:
            continue
        server_id = row.get("server_id", "MCP server")
        console = row.get("console", "")
        findings.append(
            {
                "kind": "mcp_launcher_version_skew",
                "path": launcher_path,
                "severity": "error",
                "detail": (
                    f"{server_id}: launcher resolves console {console!r} to "
                    f"{launcher_path} at version {launcher_version}, shadowing "
                    f"uv-tool console {tool_path} at version {tool_version}. "
                    "Refresh or remove the shadowing repo .venv before restart."
                ),
            }
        )
    return findings


def _assert_update_launcher_build_coherence(target: Path) -> None:
    """Refuse update success when the launcher still selects an older build."""
    findings = _doctor_mcp_launcher_version_skew(target)
    for finding in findings:
        if finding["kind"] == "mcp_launcher_probe_failed":
            print(finding["detail"], file=sys.stderr)
    skew = [finding for finding in findings if finding["kind"] == "mcp_launcher_version_skew"]
    if not skew:
        return
    details = "; ".join(str(finding["detail"]) for finding in skew)
    raise ValueError(f"update refreshed the uv-tool install, but a repo .venv console still shadows it: {details}")


def _local_mcp_console_present(target: Path, relpath: str, console: str) -> bool:
    """True when the shim's fast-path console script resolves for ``target``.

    Mirrors the launcher shim's ``_console_path`` exactly, so the doctor neither
    false-negatives nor false-positives against the real launch decision:

    - probes the git toplevel (``target``) and, for a linked worktree, the
      *primary* checkout root (the shim heals a venv-less worktree to the
      primary);
    - per-package ``<pkg>/.venv`` across all roots, then the shared root
      ``.venv`` — the shim's precedence order;
    - POSIX ``bin/<console>`` and Windows ``Scripts/<console>.exe``;
    - a candidate must *exist and be executable* on POSIX (existence only on
      Windows). A present-but-non-executable script makes the shim skip it and
      drop to the slow ``uv run`` path, so it must not read as present here —
      otherwise the doctor stays silent on exactly the half-built venv this
      check exists to flag.
    """
    roots = [target]
    primary = _shim_primary_checkout_root(target)
    if primary is not None and primary not in roots:
        roots.append(primary)
    venvs = [root / relpath / ".venv" for root in roots]
    venvs += [root / ".venv" for root in roots]
    for venv in venvs:
        for rel in (("bin", console), ("Scripts", f"{console}.exe")):
            candidate = venv.joinpath(*rel)
            if candidate.exists() and (os.name == "nt" or os.access(candidate, os.X_OK)):
                return True
    return False


def _doctor_local_mcp_console_scripts(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
) -> list[Finding]:
    """Flag a missing fast-path console script for a shim-routed local server.

    internal. When the generator routes an in-tree MCP server through
    the launcher shim (the cwd-independent ``sh -c`` wrapper), the shim execs
    ``packages/<pkg>/.venv/bin/<console>`` directly. If that script is absent the
    server still starts -- the shim falls back to the slower ``uv run`` -- but
    under concurrent-boot contention that slow path is exactly what overruns the
    MCP startup deadline and silently drops the server's tools for the session.
    Surface it as a ``warning`` so an operator re-runs install/repair (which
    presyncs the per-package venv) before it becomes a silent boot miss.
    uv-run-routed (git_overlay) specs have no shim fast path and are skipped.
    """
    from workbay_bootstrap.install import _LOCAL_MCP_SERVERS, _launch_shim_server_id

    consoles = {sid: (rel, console) for sid, rel, console in _LOCAL_MCP_SERVERS}
    findings: list[Finding] = []
    for server_id, spec in mcp_servers.items():
        # Only the shim launcher (now the cwd-independent ``sh -c`` wrapper, or
        # the legacy ``python3`` form) has the per-package fast-path venv; a
        # uv-run / uvx spec has no shim fast path and is skipped.
        if _launch_shim_server_id(spec.get("command"), spec.get("args")) is None:
            continue
        entry = consoles.get(server_id)
        if entry is None:
            continue
        relpath, console = entry
        if _local_mcp_console_present(target, relpath, console):
            continue
        findings.append(
            {
                "kind": "mcp_console_missing",
                "path": f"{relpath}/.venv/bin/{console}",
                "severity": "warning",
                "detail": (
                    f"{server_id}: shim fast-path console script is missing; MCP "
                    "launch will fall back to the slower uv-run path (a boot-miss "
                    "risk under concurrent startup). Re-run install/repair to "
                    "presync the per-package venv."
                ),
            }
        )
    return findings


def _doctor_state(target: Path, manifest: dict[str, object]) -> list[Finding]:
    # implementation note §4: the manifest's configs array records whether bootstrap
    # registered MCP servers. .mcp.json is only present when an mcp_servers
    # map was provided, so its presence is the gate for expecting init-state
    # to have run. --no-mcp-servers installs leave .mcp.json out of configs
    # and must not trigger state_drift.
    registered_mcp = any(
        isinstance(entry, dict) and entry.get("path") == ".mcp.json" for entry in manifest.get("configs") or []
    )
    if not registered_mcp:
        return []

    db_path = target / ".task-state" / "handoff.db"
    if db_path.is_file():
        return []
    return [{"kind": "state_drift", "path": ".task-state/handoff.db"}]


def _doctor_unharvested_agent_errors(target: Path) -> list[Finding]:
    """Informational note when agent_errors rows await harvest (implementation note).

    Plan-review decision 3: ``severity=info`` only — listed with the
    ``note`` prefix and never affecting the doctor exit code, matching
    the implementation note ``local_override`` convention. Silent when the DB is
    missing, unreadable, predates schema v12 (no ``agent_errors``
    table), or the table is empty; a telemetry note must never make
    doctor itself fail.
    """
    import sqlite3

    db_path = target / ".task-state" / "handoff.db"
    if not db_path.is_file():
        return []
    try:
        conn = _connect_sqlite_readonly(db_path)
        try:
            table = conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'agent_errors'"
            ).fetchone()
            if table is None:
                return []
            columns = {str(row[1]) for row in conn.execute("PRAGMA table_info(agent_errors)").fetchall()}
            where_clause = " WHERE harvested_at IS NULL" if "harvested_at" in columns else ""
            total = conn.execute(f"SELECT COUNT(*) FROM agent_errors{where_clause}").fetchone()[0]
            if not total:
                return []
            top = conn.execute(
                f"SELECT error_class, COUNT(*) AS n FROM agent_errors{where_clause}"
                " GROUP BY error_class ORDER BY n DESC, error_class ASC LIMIT 1"
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return []
    return [
        {
            "kind": "unharvested_agent_errors",
            "path": ".task-state/handoff.db",
            "severity": "info",
            "detail": (f"{total} unharvested error rows, top class {top[0]} — run `make errors-report`"),
        }
    ]


def _doctor_stale_live_onmain_refs(conn: Any, repo_root: Path | None = None) -> list[str] | None:
    """Return live on-main rows past the advisory threshold, or ``None``.

    Uses the handoff server's canonical ``is_stale_live_onmain_row`` (built on
    ``is_onmain_row``) with the integration ref ``resolve_integration_ref``
    reads from ``origin/HEAD`` of ``repo_root``, so this set equals
    ``reap_tasks``'s ``advisory_stale_onmain`` on the same DB and repo (same
    statuses, integration targets and ``WORKBAY_HANDOFF_MAINT_ON_MAIN_REAP_DAYS``
    threshold). ``repo_root=None`` falls back to ``"main"``. When
    ``workbay_handoff_mcp`` is not importable the set is reported unknown
    rather than recomputed from a second, drift-prone copy of the predicate.
    """
    import sqlite3

    try:
        from workbay_handoff_mcp.import_export import (  # noqa: PLC0415
            LIVE_ACTIVE_STATUSES,
            is_stale_live_onmain_row,
            resolve_integration_ref,
        )
    except Exception:  # noqa: BLE001 - doctor must never raise on import drift
        return None
    integration_ref = resolve_integration_ref(repo_root) if repo_root is not None else "main"
    cursor = conn.cursor()
    cursor.row_factory = sqlite3.Row
    status_marks = ",".join("?" * len(LIVE_ACTIVE_STATUSES))
    rows = cursor.execute(
        f"SELECT task_ref, status, target_branch, updated_at FROM handoff_state WHERE status IN ({status_marks})",
        tuple(LIVE_ACTIVE_STATUSES),
    ).fetchall()
    return [
        str(row["task_ref"]) for row in rows if is_stale_live_onmain_row(conn, row, integration_ref=integration_ref)[0]
    ]


def _doctor_stale_live_onmain_count(conn: Any, repo_root: Path | None = None) -> int | None:
    """Count of :func:`_doctor_stale_live_onmain_refs`, or ``None`` when unknown."""
    refs = _doctor_stale_live_onmain_refs(conn, repo_root)
    return None if refs is None else len(refs)


def _doctor_agent_errors_silence(target: Path) -> list[Finding]:
    """Warn when error telemetry is silent while other ledgers keep growing."""
    import sqlite3

    db_path = target / ".task-state" / "handoff.db"
    if not db_path.is_file():
        return []
    try:
        conn = _connect_sqlite_readonly(db_path)
        try:
            tables = {
                str(row[0]) for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()
            }
            if "agent_errors" not in tables or "decisions" not in tables:
                return []
            recent_errors = int(
                conn.execute(
                    "SELECT COUNT(*) FROM agent_errors WHERE last_seen_at >= datetime('now', '-7 days')"
                ).fetchone()[0]
            )
            recent_decisions = int(
                conn.execute(
                    "SELECT COUNT(*) FROM decisions WHERE created_at >= datetime('now', '-7 days')"
                ).fetchone()[0]
            )
            stale_onmain: int | None = 0
            if "handoff_state" in tables:
                stale_onmain = _doctor_stale_live_onmain_count(conn, target)
        finally:
            conn.close()
    except sqlite3.Error:
        return []
    if recent_errors or not recent_decisions:
        return []
    stale_note = (
        f"{stale_onmain} stale live on-main rows (onmain_stale_explicit_close_required)"
        if stale_onmain is not None
        else "stale live on-main row count unavailable (workbay_handoff_mcp not importable)"
    )
    return [
        {
            "kind": "agent_errors_silence",
            "path": ".task-state/handoff.db",
            "severity": "warning",
            "detail": f"0 agent_errors rows in the last 7 days while {recent_decisions} decisions rows grew; {stale_note}",
        }
    ]


# Freshness gate threshold (hours). Env override: WORKBAY_TELEMETRY_FRESH_MAX_AGE_HOURS.
# Default 24h ships now; later tuning is governed by [PERF-06] measure-don't-guess.
_TELEMETRY_FRESH_MAX_AGE_HOURS_DEFAULT = 24
_TELEMETRY_FRESH_MAX_AGE_ENV = "WORKBAY_TELEMETRY_FRESH_MAX_AGE_HOURS"
# Grounded against Slice-1 agent_errors.py spool names + quarantine stamp.
_AGENT_ERRORS_SPOOL_NAME = "agent-errors-spool.jsonl"
_AGENT_ERRORS_SPOOL_REL = f".task-state/{_AGENT_ERRORS_SPOOL_NAME}"
_SPOOL_AT_FIELD = "spooled_at"
_REPLAY_ATTEMPTS_FIELD = "_replay_attempts"
_SPOOL_TS_FMT = "%Y-%m-%d %H:%M:%S"


def _telemetry_fresh_max_age_hours() -> float:
    """Return max age hours for the freshness gate (default 24h).

    Override via env ``WORKBAY_TELEMETRY_FRESH_MAX_AGE_HOURS`` ([PERF-06] later tuning).
    Invalid/empty values fall back to the default — never raise.
    """
    raw = os.environ.get(_TELEMETRY_FRESH_MAX_AGE_ENV)
    if raw is None or not str(raw).strip():
        return float(_TELEMETRY_FRESH_MAX_AGE_HOURS_DEFAULT)
    try:
        value = float(str(raw).strip())
    except (TypeError, ValueError):
        return float(_TELEMETRY_FRESH_MAX_AGE_HOURS_DEFAULT)
    if value <= 0:
        return float(_TELEMETRY_FRESH_MAX_AGE_HOURS_DEFAULT)
    return value


def _replay_quarantine_after_attempts() -> int:
    """Poison-line threshold from Slice-1 producer; fallback 3 if import fails."""
    try:
        from workbay_handoff_mcp.agent_errors import (  # noqa: PLC0415
            REPLAY_QUARANTINE_AFTER_ATTEMPTS,
        )

        return int(REPLAY_QUARANTINE_AFTER_ATTEMPTS)
    except Exception:  # noqa: BLE001 - doctor must never raise on import drift
        return 3


def _parse_spool_timestamp(raw: object) -> datetime | None:
    """Parse producer ``spooled_at`` (``%Y-%m-%d %H:%M:%S``, UTC) or None."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    try:
        return datetime.strptime(text, _SPOOL_TS_FMT).replace(tzinfo=UTC)
    except ValueError:
        # Accept trailing Z / offset if a future writer adds them.
        try:
            normalized = text.replace("Z", "+00:00")
            parsed = datetime.fromisoformat(normalized)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)


def _iter_replayable_spool_ages(spool_path: Path, *, quarantine_after: int) -> list[datetime]:
    """Return ``spooled_at`` times for replayable-undrained spool lines.

    Skips malformed lines and lines at/above the quarantine attempt count
    (poison lines must not hold the gate RED — [OBS-08]↔[OBS-04]). Dead-letter
    sidecar lines live in a separate file and are never present here.
    Never raises.
    """
    ages: list[datetime] = []
    try:
        text = spool_path.read_text(encoding="utf-8")
    except OSError:
        return ages
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        try:
            event = json.loads(stripped)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        try:
            attempts = int(event.get(_REPLAY_ATTEMPTS_FIELD) or 0)
        except (TypeError, ValueError):
            attempts = 0
        if attempts >= quarantine_after:
            continue
        ts = _parse_spool_timestamp(event.get(_SPOOL_AT_FIELD))
        if ts is not None:
            ages.append(ts)
    return ages


def _doctor_stale_dev_temp(target: Path) -> list[Finding]:
    """Non-blocking note when stale ``/tmp/workbay-*`` dirs remain (implementation note S4).

    Severity is ``warning`` (or quiet when none) so the doctor exit code stays
    green — same posture as 0096 skew / informational probes, not the 0095
    freshness *error* gate. ``target`` is unused (global /tmp scan); accepted
    for facet signature parity. Never raises.
    """
    del target  # global temp root; facet signature matches siblings
    try:
        from workbay_bootstrap.dev_temp import reap_stale_dev_temp
    except Exception:  # noqa: BLE001 — doctor must never raise on import drift
        return []
    try:
        report = reap_stale_dev_temp(apply=False)
    except Exception:  # noqa: BLE001 — never-raise degrade
        return []
    try:
        count = int(report.get("stale_count") or 0)
    except (TypeError, ValueError):
        count = 0
    if count <= 0:
        return []
    try:
        max_age = float(report.get("max_age_h") or 24)
    except (TypeError, ValueError):
        max_age = 24.0
    tmp_root = str(report.get("tmp_root") or "/tmp")
    return [
        {
            "kind": "stale_dev_temp",
            "path": f"{tmp_root}/workbay-*",
            # Informational note only (same non-blocking notes path as
            # ``_doctor_unharvested_agent_errors``): stale dev-temp is reclaimed
            # on the lifecycle cadence, so it must NOT fall through to repair()'s
            # generic "re-run with --force-dirty to overwrite" skip noise.
            "severity": "info",
            "detail": (
                f"{count} stale workbay-* dir(s) under {tmp_root} older than "
                f"{max_age:g}h — reclaimed on lifecycle cadence "
                f"(reap_stale_dev_temp apply=True) or after preflight self-clean"
            ),
        }
    ]


def _doctor_telemetry_freshness(target: Path) -> list[Finding]:
    """Fail-loud when a replayable spool entry is itself stale.

    internal / [OBS-08]: severity MUST be ``error`` so
    ``workbay_bootstrap.cli`` classifies the finding as actionable (info/warning
    land in non-exit ``notes``). Removing Makefile ``|| true`` alone is inert
    without this severity.

    FAIL when a replayable-undrained spool line has ``spooled_at`` older than the
    threshold (default 24h; env ``WORKBAY_TELEMETRY_FRESH_MAX_AGE_HOURS``).

    This is the sound signal: drained lines LEAVE the spool, so an undrained line
    IS the lag — and its own ``spooled_at`` age is what matters. A broken drain
    still trips this within ``max_age``. Comparing the spool to the newest
    ``agent_errors`` row was dropped (REV-S2-1): in a low-error repo the table's
    newest row is naturally old, so a FRESH undrained line (spooled just now, will
    drain next lifecycle event) would false-positive the gate RED.

    Quarantined / dead-lettered lines are excluded (attempt stamp ≥ N, or already
    moved to the dead-letter sidecar). Quiet systems (no/empty spool, or only
    quarantined lines) PASS. Missing spool / malformed lines never raise.
    """
    spool_path = target / ".task-state" / _AGENT_ERRORS_SPOOL_NAME
    if not spool_path.is_file():
        return []

    quarantine_after = _replay_quarantine_after_attempts()
    ages = _iter_replayable_spool_ages(spool_path, quarantine_after=quarantine_after)
    if not ages:
        # Empty spool, only poison lines, or unparseable — not a harvest stall.
        return []

    max_age = timedelta(hours=_telemetry_fresh_max_age_hours())
    now = datetime.now(tz=UTC)
    oldest_spool = min(ages)

    reasons: list[str] = []
    stale_count = sum(1 for ts in ages if now - ts > max_age)
    if stale_count:
        age_hours = (now - oldest_spool).total_seconds() / 3600.0
        reasons.append(
            f"{stale_count} replayable spool entr"
            f"{'y' if stale_count == 1 else 'ies'} older than "
            f"{max_age.total_seconds() / 3600.0:g}h "
            f"(oldest spooled_at={oldest_spool.strftime(_SPOOL_TS_FMT)}Z, "
            f"~{age_hours:.1f}h ago)"
        )

    if not reasons:
        return []
    return [
        {
            "kind": "telemetry_freshness",
            "path": _AGENT_ERRORS_SPOOL_REL,
            "severity": "error",
            "detail": (
                "; ".join(reasons) + " — run `make context` (or `mcp-workbay-handoff errors-replay-spool`) "
                "to drain the agent-errors spool"
            ),
        }
    ]


def doctor_telemetry(target: Path) -> list[Finding]:
    """Telemetry-freshness facets ONLY (implementation note / OBS-08).

    Decoupled from the full :func:`doctor` so ``check-telemetry-fresh`` fails on
    a stale / harvest-lagging agent-errors spool WITHOUT coupling to unrelated
    overlay drift (e.g. ``surface_drift`` / ``local_redundant`` on a self-host
    root). Running the whole doctor here dragged every actionable facet into the
    telemetry gate (internal) and also meant a crash in an
    unrelated surface check could fail the telemetry gate.

    Returns the same Finding dicts :func:`doctor` emits for these kinds:
    ``telemetry_freshness`` (severity ``error`` → actionable / exit 1) and the
    ``unharvested_agent_errors`` + ``agent_errors_silence`` notes (info/warning,
    never exit-affecting). Ordered notes-first so the freshness error prints last
    like the full doctor path.
    """
    target = Path(target).resolve()
    findings: list[Finding] = []
    findings.extend(_doctor_unharvested_agent_errors(target))
    findings.extend(_doctor_agent_errors_silence(target))
    findings.extend(_doctor_telemetry_freshness(target))
    return findings


_COMPACT_SESSION_HOOK_ID = "compact-session"


def _manifest_hook_adapters(clone: Path) -> list[tuple[str, str, Mapping[str, Any]]]:
    """Return every manifest hook adapter as ``(hook_id, target, adapter)``.

    internal generalized this from the compact-session-only
    loader so doctor/repair cover every ``hooks[]`` family. Tuples (not a
    target-keyed dict) because two families may share one target path —
    compact-session ``$.hooks.Stop`` and reinject-context
    ``$.hooks.SessionStart`` both patch ``.claude/settings.json``. Read
    from the portable-commands manifest in the clone — the same source
    ``install`` walks. Returns ``[]`` when the manifest predates schema v2
    (no ``hooks`` array) so doctor stays a noop on legacy overlays.
    """
    from workbay_bootstrap.install import _load_portable_manifest

    portable = _load_portable_manifest(clone)
    rows: list[tuple[str, str, Mapping[str, Any]]] = []
    for hook in portable.get("hooks") or []:
        if not isinstance(hook, Mapping):
            continue
        hook_id = str(hook.get("hook_id") or "")
        for adapter in hook.get("adapters") or []:
            if not isinstance(adapter, Mapping):
                continue
            tgt = adapter.get("target")
            if isinstance(tgt, str):
                rows.append((hook_id, tgt, adapter))
    return rows


def _managed_hook_adapters(clone: Path, manifest: Mapping[str, object]) -> list[tuple[str, str, Mapping[str, Any]]]:
    """Subset of :func:`_manifest_hook_adapters` that bootstrap installed.

    Managed-ness is per opt-in flag, matched against the ``kind=hook_adapter``
    rows internal tags in the install manifest — NOT per path, because
    two families can share one target file and only one may have been opted
    into. Legacy manifests without tagged rows fall back to path-membership
    scoped to compact-session (the only family that existed pre-tagging), so
    their doctor behavior is unchanged.
    """
    configs = [e for e in manifest.get("configs") or [] if isinstance(e, dict)]
    tagged_flags = {str(e.get("opt_in_flag")) for e in configs if e.get("kind") == "hook_adapter"}
    legacy_paths: set[object] = {e.get("path") for e in configs} if not tagged_flags else set()
    managed: list[tuple[str, str, Mapping[str, Any]]] = []
    for hook_id, tgt, adapter in _manifest_hook_adapters(clone):
        if tagged_flags:
            if str(adapter.get("opt_in_flag")) in tagged_flags:
                managed.append((hook_id, tgt, adapter))
        elif hook_id == _COMPACT_SESSION_HOOK_ID and tgt in legacy_paths:
            managed.append((hook_id, tgt, adapter))
    return managed


def _normalize_managed_hook_entry(entry: Mapping[str, Any], *, target: Path) -> dict[str, Any]:
    from workbay_bootstrap.claude_settings import normalize_hook_command_for_compare

    normalized: dict[str, Any] = dict(entry)
    command = normalized.get("command")
    if isinstance(command, str):
        normalized["command"] = normalize_hook_command_for_compare(command, target=target)
    hooks = normalized.get("hooks")
    if isinstance(hooks, list):
        new_hooks: list[Any] = []
        for hook in hooks:
            if not isinstance(hook, Mapping):
                new_hooks.append(hook)
                continue
            hook_copy = dict(hook)
            hook_cmd = hook_copy.get("command")
            if isinstance(hook_cmd, str):
                hook_copy["command"] = normalize_hook_command_for_compare(hook_cmd, target=target)
            new_hooks.append(hook_copy)
        normalized["hooks"] = new_hooks
    return normalized


def _managed_stop_adapter_drifted(settings_path: Path, adapter: Mapping[str, Any], *, target: Path) -> bool:
    """True when the installed adapter file no longer carries the
    manifest-declared managed Stop entry.

    Drift covers: the file is gone, is unparseable, the patch container
    (e.g. ``$.hooks.Stop``) is missing, the managed entry (matched by
    ``match_key``) is absent, or it is present but differs from the
    manifest entry after normalizing portable command forms. A present,
    equivalent entry is clean.
    """
    if not settings_path.is_file():
        return True
    try:
        doc = json.loads(settings_path.read_text())
    except (OSError, ValueError):
        return True

    patch = adapter.get("patch") or {}
    json_path = str(patch.get("json_path", ""))
    match_key = patch.get("match_key")
    entry_raw = patch.get("entry")
    if not json_path.startswith("$.") or match_key is None:
        return True
    if not isinstance(entry_raw, Mapping) or match_key not in entry_raw:
        return True
    expected = _normalize_managed_hook_entry(entry_raw, target=target)

    node: Any = doc
    for seg in json_path[2:].split("."):
        if not isinstance(node, Mapping) or seg not in node:
            return True
        node = node[seg]
    if not isinstance(node, list):
        return True

    match_value = expected[match_key]
    for item in node:
        if isinstance(item, Mapping) and item.get(match_key) == match_value:
            installed = _normalize_managed_hook_entry(item, target=target)
            return installed != expected
    return True


def _doctor_managed_stop_adapters(target: Path, clone: Path, manifest: Mapping[str, object]) -> list[Finding]:
    """Flag drift for hook adapters that bootstrap installed (any family).

    internal generalized the internal compact-session check to
    every manifest ``hooks[]`` family via :func:`_managed_hook_adapters`.
    Never-installed adapters stay optional and are not reported here —
    lifecycle doctor owns optional-not-installed visibility. One finding is
    emitted per drifted path (repair re-applies every managed adapter on
    that path).
    """
    findings: list[Finding] = []
    flagged: set[str] = set()
    for _hook_id, tgt, adapter in _managed_hook_adapters(clone, manifest):
        if tgt in flagged:
            continue
        if _managed_stop_adapter_drifted(target / tgt, adapter, target=target):
            findings.append(
                {
                    "kind": "hook_adapter_drift",
                    "path": tgt,
                    "message": HOOK_ADAPTER_DRIFT_REMEDIATION,
                }
            )
            flagged.add(tgt)
    return findings


def _doctor_generated_surfaces(
    target: Path,
    clone: Path,
    manifest: dict[str, object],
    override_root: Path | None,
) -> list[Finding]:
    """Detect drift in per-agent generated surfaces.

    Runs ``scripts/generate_agent_workflows.py --check --target <target>``
    against the target. Each ``drift detected: <path>`` line in the
    generator's stderr is mapped back to the manifest's ``generated``
    surface that owns it; one ``generated_drift`` finding per affected
    surface (deduplicated). Silent when no generated surfaces are recorded
    (legacy manifests) or the generator script is missing from the clone
    (older overlay refs that pre-date implementation note).
    """

    surfaces = manifest.get("surfaces") or []
    generated_surfaces = [
        str(entry.get("path", "")) for entry in surfaces if entry.get("source") == "generated" and entry.get("path")
    ]
    if not generated_surfaces:
        return []

    plugin_root = Path(*PLUGIN_GENERATED_ROOT).as_posix()
    plugin_surfaces = [surface for surface in generated_surfaces if surface.startswith(plugin_root + "/")]
    cursor_surfaces = {
        CURSOR_COMMANDS_DEST.as_posix(),
        CURSOR_SKILLS_DEST.as_posix(),
        CURSOR_HOOKS_PATH.as_posix(),
    }
    legacy_surfaces = [
        surface for surface in generated_surfaces if surface not in plugin_surfaces and surface not in cursor_surfaces
    ]

    # Package installs never persist ``remote_sha`` (their base anchor is a
    # synthetic ``sha1("workbay-system@<version>")``), but the override-aware
    # generator requires ``--plugin-base-remote-sha`` whenever overrides are in
    # play. Install writes that anchor into the override lock, so recover it
    # there when the manifest lacks one — otherwise doctor would --check
    # WITHOUT overrides while install emitted WITH them and report spurious
    # generated_drift on every package install carrying plugin overrides.
    base_remote_sha = _resolve_plugin_base_sha(manifest, override_root)

    findings: list[Finding] = []
    if legacy_surfaces:
        findings.extend(
            _doctor_legacy_generated_surfaces(
                target,
                clone,
                legacy_surfaces,
                override_root,
                base_remote_sha,
            )
        )
    if plugin_surfaces:
        findings.extend(
            _doctor_plugin_generated_surfaces(
                target,
                clone,
                plugin_surfaces,
                override_root,
                base_remote_sha,
                with_codebase_graph=_installed_with_codebase_graph(manifest),
            )
        )
    return findings


def _resolve_plugin_base_sha(manifest: Mapping[str, object], override_root: Path | None) -> str | None:
    """Resolve the base remote SHA the override-aware generator needs.

    Prefers the manifest ``remote_sha`` (git-overlay installs). Falls back to
    the ``base_remote_sha`` recorded in the plugin override lock, which install
    writes from ``source.base_anchor`` for every install — including package
    installs that never persist ``remote_sha`` to the manifest.
    """
    remote_sha = manifest.get("remote_sha")
    if isinstance(remote_sha, str):
        return remote_sha
    if override_root is None:
        return None
    lock_path = override_root / PLUGIN_OVERRIDE_LOCK
    try:
        lock = json.loads(lock_path.read_text())
    except (OSError, json.JSONDecodeError):
        return None
    base = lock.get("base_remote_sha") if isinstance(lock, dict) else None
    return base if isinstance(base, str) else None


def _doctor_legacy_generated_surfaces(
    target: Path,
    clone: Path,
    generated_surfaces: list[str],
    override_root: Path | None = None,
    remote_sha: str | None = None,
) -> list[Finding]:
    import sys

    from workbay_bootstrap.install import _resolve_in_clone

    generator_script = _resolve_in_clone(clone, GENERATOR_SCRIPT)
    manifest_path = _resolve_in_clone(clone, GENERATOR_MANIFEST)
    skills_source = _resolve_in_clone(clone, GENERATOR_SKILLS_SOURCE)
    if not generator_script.is_file() or not manifest_path.is_file():
        return []

    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    cmd = [
        sys.executable,
        str(generator_script),
        "--manifest",
        str(manifest_path),
        "--skills-source-root",
        str(skills_source),
        "--target",
        str(target),
        "--check",
    ]
    if override_root is not None and isinstance(remote_sha, str):
        cmd.extend(
            [
                "--plugin-overrides",
                str(override_root),
                "--plugin-base-remote-sha",
                remote_sha,
            ]
        )

    try:
        proc = run_external(
            cmd,
            call_class="generator",
            cwd=str(clone),
            capture_output=True,
            text=True,
            check=False,
        )
    except (OSError, ExternalCallTimeout):
        # Generator unavailable / hung — surface as a single coarse finding
        # rather than crashing doctor.
        return [{"kind": "generated_drift", "path": surface} for surface in generated_surfaces]

    if proc.returncode == 0:
        return []

    # Parse "drift detected: <abs path>" lines and map each back to the
    # manifest surface whose target-relative path it sits under.
    drifted: set[str] = set()
    for line in (proc.stderr or "").splitlines():
        line = line.strip()
        if not line.startswith("drift detected:"):
            continue
        drifted_path = line.split(":", 1)[1].strip()
        try:
            rel = Path(drifted_path).resolve().relative_to(target)
        except (ValueError, OSError):
            continue
        rel_str = str(rel)
        for surface in generated_surfaces:
            if rel_str == surface or rel_str.startswith(surface.rstrip("/") + "/"):
                drifted.add(surface)
                break

    if not drifted:
        # Generator reported failure but we couldn't map any path. Flag
        # all generated surfaces coarsely so the operator knows there's
        # work to do.
        drifted.update(generated_surfaces)

    return [{"kind": "generated_drift", "path": surface} for surface in sorted(drifted)]


def _doctor_state_machine_registry_projections(target: Path) -> list[Finding]:
    kind = "state_machine_registry_projection_drift"
    effective = _plugin_tree_out(target, "effective").relative_to(target).as_posix()
    harness_dirs = state_machine_registry_harness_dirs(target)
    try:
        report = verify_registry_projections(target, harness_dirs)
    except (OSError, ValueError) as exc:
        return [{"kind": kind, "path": effective, "detail": f"Invalid authoritative state-machine registry ({exc})"}]

    if report["ok"]:
        return []

    findings: list[Finding] = []
    if report["source_registry_sha256"] is None:
        findings.append({"kind": kind, "path": effective, "detail": "Missing authoritative state-machine registry"})
    for status in ("missing", "drifted"):
        for key in report[status]:
            path = harness_dirs[key] / PROJECTED_REGISTRY_RELPATH
            findings.append(
                {
                    "kind": kind,
                    "path": path.relative_to(target).as_posix(),
                    "detail": f"State-machine registry projection for {key} is {status}",
                }
            )
    return findings


_EXPLICIT_REVIEW_PROJECTION_DRIFT = "explicit_review_routing_projection_drift"


def _doctor_explicit_review_routing_projections(target: Path) -> list[Finding]:
    kind = _EXPLICIT_REVIEW_PROJECTION_DRIFT
    effective = _plugin_tree_out(target, "effective")
    effective_dirs = state_machine_registry_harness_dirs(target)
    has_projection = True
    try:
        harness_dirs = explicit_review_harness_dirs(target, effective_dirs)
        paths = {key: directory / PROJECTED_EXPLICIT_REVIEW_RELPATH for key, directory in harness_dirs.items()}
        has_projection = any(
            path.parent.is_symlink() or path.is_symlink() or path.exists()
            for key, path in paths.items()
            if harness_dirs[key].resolve().is_relative_to(target)
        )
        if (
            not has_projection
            and not (effective / "plugin-lock.json").exists()
            and not all(directory.is_dir() for directory in effective_dirs.values())
        ):
            return []
        report = verify_explicit_review_projections(target, harness_dirs)
    except (ImportError, OSError, ValueError) as exc:
        # Standalone bootstrap installs emit projections only with the optional orchestrator.
        if (
            isinstance(exc, ModuleNotFoundError)
            and exc.name == "workbay_orchestrator_mcp"
            and not has_projection
        ):
            return []
        return [{
            "kind": kind,
            "path": effective.relative_to(target).as_posix(),
            "detail": f"Could not verify explicit review routing ({exc})",
        }]

    return [
        {
            "kind": kind,
            "path": paths[key].relative_to(target).as_posix(),
            "detail": (
                f"Explicit review routing projection for "
                f"{'the native Grok copy' if key == NATIVE_GROK_PROJECTION_KEY else key} is {status}"
            ),
        }
        for status in ("missing", "drifted")
        for key in report[status]
    ]


def _repair_explicit_review_routing_projections(
    target: Path, repaired: list[Finding], skipped: list[Finding], *, initial_findings: Iterable[Finding] = ()
) -> None:
    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock

    observed = {
        finding["path"]: finding
        for finding in initial_findings
        if finding["kind"] == _EXPLICIT_REVIEW_PROJECTION_DRIFT
    }
    remaining = _doctor_explicit_review_routing_projections(target)
    observed.update((finding["path"], finding) for finding in remaining)
    if remaining:
        try:
            with _bootstrap_writer_lock(target):
                project_explicit_review_to_harnesses(target, state_machine_registry_harness_dirs(target))
        except (ImportError, OSError, ValueError) as exc:
            skipped.extend({**finding, "message": str(exc)} for finding in observed.values())
            return
    repaired.extend(observed.values())


def _doctor_plugin_generated_surfaces(
    target: Path,
    clone: Path,
    generated_surfaces: list[str],
    override_root: Path | None,
    remote_sha: str | None = None,
    *,
    with_codebase_graph: bool = False,
) -> list[Finding]:
    import sys

    from workbay_bootstrap.install import _resolve_in_clone

    generator_script = _resolve_in_clone(clone, GENERATOR_SCRIPT)
    manifest_path = _resolve_in_clone(clone, GENERATOR_MANIFEST)
    skills_source = _resolve_in_clone(clone, GENERATOR_SKILLS_SOURCE)
    try:
        graph_args = _plugin_codebase_graph_args(generator_script, with_codebase_graph)
    except ValueError as exc:
        return [{"kind": "generated_drift", "path": surface, "detail": str(exc)} for surface in generated_surfaces]
    if not generator_script.is_file() or not manifest_path.is_file():
        return []

    findings: list[Finding] = []
    base_surface = Path(*PLUGIN_GENERATED_ROOT, "base").as_posix()
    effective_surface = Path(*PLUGIN_GENERATED_ROOT, "effective").as_posix()

    for surface in generated_surfaces:
        cmd = [
            sys.executable,
            str(generator_script),
            "--mode=plugin",
            "--manifest",
            str(manifest_path),
            "--skills-source-root",
            str(skills_source),
            "--plugin-out",
            str(target / surface),
            "--check",
            *graph_args,
        ]

        if surface == effective_surface:
            if not isinstance(remote_sha, str):
                findings.append({"kind": "generated_drift", "path": surface})
                continue
            if override_root is None:
                cmd.append("--plugin-passthrough-lock")
            else:
                cmd.extend(["--plugin-overrides", str(override_root)])
            cmd.extend(["--plugin-base-remote-sha", remote_sha])
        elif surface != base_surface:
            findings.append({"kind": "generated_drift", "path": surface})
            continue

        from workbay_bootstrap.external import ExternalCallTimeout, run_external

        try:
            proc = run_external(
                cmd,
                call_class="generator",
                cwd=None if surface == effective_surface else str(clone),
                capture_output=True,
                text=True,
                check=False,
            )
        except (OSError, ExternalCallTimeout):
            findings.append({"kind": "generated_drift", "path": surface})
            continue

        if proc.returncode == 0:
            continue
        stderr = proc.stderr or ""
        if surface == effective_surface and proc.returncode == 1:
            filtered = _plugin_check_without_registry_projections(target, stderr)
            if stderr != filtered and not filtered.strip():
                continue
            stderr = filtered
        if not _plugin_check_reports_only_stale_override(target / surface, stderr):
            findings.append({"kind": "generated_drift", "path": surface})

    return findings


def _plugin_check_without_registry_projections(target: Path, stderr: str) -> str:
    header = "Plugin tree is out of sync with the canonical inputs:\n"
    notes, found, detail = stderr.partition(header)
    if not found:
        return stderr

    # The generator prints file mismatches after this header. The projection
    # verifiers own these exact paths on the effective surface.
    owned_projection_lines = {
        f"- {problem}: {directory / relative}"
        for directory in state_machine_registry_harness_dirs(target).values()
        for relative in (PROJECTED_REGISTRY_RELPATH, PROJECTED_EXPLICIT_REVIEW_RELPATH)
        for problem in ("unexpected plugin tree file", "missing plugin tree file", "plugin tree drift")
    }
    lines = detail.splitlines()
    remaining = [line for line in lines if line.strip() not in owned_projection_lines]
    if remaining == lines:
        return stderr
    if not any(line.strip() for line in remaining):
        return notes
    return notes + header + "\n".join(remaining)


def _plugin_check_reports_only_stale_override(plugin_root: Path, stderr: str) -> bool:
    lines = [line.strip() for line in (stderr or "").splitlines() if line.strip()]
    drift_markers = (
        "Plugin tree is out of sync",
        "missing plugin tree file:",
        "plugin tree drift:",
    )
    if any(any(marker in line for marker in drift_markers) for line in lines):
        return False

    lock_path = plugin_root / "plugin-lock.json"
    if not lock_path.is_file():
        return False

    try:
        payload = json.loads(lock_path.read_text())
    except json.JSONDecodeError:
        return False

    components = payload.get("components", [])
    # internal: merge_conflict (skill patch mode) is, like stale, an override
    # condition — not generated-tree drift. The dedicated doctor finding kinds
    # report it; generated_drift must not double-report.
    return any(isinstance(entry, dict) and entry.get("status") in {"stale", "merge_conflict"} for entry in components)


def _doctor_plugin_pin_targets(target: Path, override_root: Path | None) -> list[Finding]:
    findings: list[Finding] = []
    # internal always-effective: the expected pin target is the effective tree
    # in every state; legacy base/ pins surface as repairable pin_target_drift.
    plugin_tree_kind = "effective"

    claude_path = target / CLAUDE_MARKETPLACE_PATH
    if claude_path.is_file():
        try:
            claude_payload = json.loads(claude_path.read_text())
        except json.JSONDecodeError:
            claude_payload = {}
        plugins = claude_payload.get("plugins")
        expected = _relative_plugin_tree_path(plugin_tree_kind, "claude")
        actual = None
        if isinstance(plugins, list):
            for plugin in plugins:
                if isinstance(plugin, dict) and plugin.get("name") == PLUGIN_NAME:
                    actual = plugin.get("source")
                    break
        if actual != expected:
            findings.append({"kind": "pin_target_drift", "path": CLAUDE_MARKETPLACE_PATH.as_posix()})

    codex_path = target / CODEX_MARKETPLACE_PATH
    if codex_path.is_file():
        try:
            codex_payload = json.loads(codex_path.read_text())
        except json.JSONDecodeError:
            codex_payload = {}
        plugins = codex_payload.get("plugins")
        expected = {
            "source": "local",
            "path": _relative_plugin_tree_path(plugin_tree_kind, "codex"),
        }
        actual = None
        if isinstance(plugins, list):
            for plugin in plugins:
                if isinstance(plugin, dict) and plugin.get("name") == PLUGIN_NAME:
                    actual = plugin.get("source")
                    break
        if actual != expected:
            findings.append({"kind": "pin_target_drift", "path": CODEX_MARKETPLACE_PATH.as_posix()})

    return findings


_MANAGED_GIT_HOOK_GUARDS: dict[str, tuple[tuple[str, str], ...]] = {
    "pre-commit": (
        ("hook_dir", "check_root_branch.py"),
        ("guard_dir", "check_branch_naming.py"),
        ("guard_dir", "guard_archived_plan_checklist.py"),
    ),
    "post-merge": (
        ("guard_dir", "_post_merge_reap_tasks.py"),
        ("guard_dir", "_post_merge_venv_rederive.py"),
        ("guard_dir", "check_main_clean.py"),
    ),
    "post-commit": (
        ("guard_dir", "_post_commit_refresh_sha.py"),
        ("guard_dir", "check_main_clean.py"),
    ),
    "post-rewrite": (("guard_dir", "check_main_clean.py"),),
    "post-checkout": (
        ("guard_dir", "check_main_clean.py"),
        ("guard_dir", "check_branch_naming.py"),
        ("guard_dir", "check_root_on_main.py"),
    ),
}


def _doctor_git_hooks_path_guards(target: Path) -> list[Finding]:
    """Verify managed git hooks under ``core.hooksPath`` can resolve sibling guards (GH #77, AGT-10).

    Reads ``git config --get core.hooksPath`` for ``target``. When set and any
    of the five managed WorkBay git hooks (``pre-commit``, ``post-merge``,
    ``post-commit``, ``post-rewrite``, ``post-checkout``) exists there as a
    regular file or symlink, resolves its real target directory and verifies the
    sibling guard scripts are present. Emits a ``warning`` finding when a hook
    is a broken/cyclic symlink or its resolved directory lacks expected guards.
    """
    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    resolved_target = Path(target).resolve()
    try:
        proc = run_external(
            ["git", "-C", str(resolved_target), "config", "--get", "core.hooksPath"],
            call_class="git",
            check=False,
            capture_output=True,
            text=True,
        )
    except (FileNotFoundError, OSError, subprocess.TimeoutExpired, ExternalCallTimeout):
        return []
    if proc.returncode != 0:
        return []
    raw_hooks_path = (proc.stdout or "").strip()
    if not raw_hooks_path:
        return []

    hooks_path_obj = Path(os.path.expanduser(raw_hooks_path))
    hooks_dir = hooks_path_obj if hooks_path_obj.is_absolute() else (resolved_target / hooks_path_obj)
    if not hooks_dir.is_dir():
        return []

    findings: list[Finding] = []
    for hook_name, expected_guards in _MANAGED_GIT_HOOK_GUARDS.items():
        hook_path = hooks_dir / hook_name
        if not hook_path.is_symlink() and not hook_path.is_file():
            continue
        try:
            display_path = hook_path.relative_to(resolved_target).as_posix()
        except ValueError:
            display_path = str(hook_path)
        try:
            resolved_hook = hook_path.resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            findings.append(
                {
                    "kind": "git_hooks_path_guards_missing",
                    "severity": "warning",
                    "path": display_path,
                    "message": (
                        f"core.hooksPath ({raw_hooks_path}) managed hook {hook_name!r} "
                        f"cannot be resolved ({exc}); WorkBay git guards will not run. "
                        f"Symlink {display_path} to scripts/hooks/git/{hook_name}."
                    ),
                }
            )
            continue

        resolved_hook_dir = resolved_hook.parent
        resolved_guard_dir = resolved_hook_dir.parent
        missing: list[str] = []
        for base, filename in expected_guards:
            candidate = (resolved_hook_dir if base == "hook_dir" else resolved_guard_dir) / filename
            if not candidate.is_file():
                missing.append(filename)
        if missing:
            findings.append(
                {
                    "kind": "git_hooks_path_guards_missing",
                    "severity": "warning",
                    "path": display_path,
                    "message": (
                        f"core.hooksPath ({raw_hooks_path}) managed hook {hook_name!r} "
                        f"resolves to {resolved_hook_dir}, whose guard directory {resolved_guard_dir} "
                        f"is missing sibling guard script(s): {', '.join(missing)}. "
                        f"Symlink {display_path} to scripts/hooks/git/{hook_name} instead of copying it."
                    ),
                }
            )
    return findings


def _doctor_hook_coherence(target: Path) -> list[Finding]:
    """Hook-surface coherence facet (internal).

    Thin doctor projection over ``coherence.assess_hook_coherence`` — runs
    for every source kind (package, git_overlay, AND ``source=local``
    surfaces). Severity rides along so ``error`` findings (a config naming a
    script the harness cannot resolve; mixed-snapshot hook mounts) are
    distinguishable from advisory ``warning`` rows.
    """
    from .coherence import assess_hook_coherence

    findings: list[Finding] = []
    for finding in assess_hook_coherence(target):
        row = finding.as_doctor_finding()
        row["message"] = row.pop("detail")
        findings.append(row)
    return findings


def _git_common_dir_available(target: Path) -> bool:
    """True when ``git rev-parse --git-common-dir`` succeeds at ``target``.

    Used to guard surface-leak severity: git path probes fail-closed to
    False, so an absent repo would otherwise false-read every surface as a
    leak ([OBS-04]/[OBS-08]).
    """
    import subprocess

    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    try:
        run_external(
            ["git", "-C", str(target), "rev-parse", "--git-common-dir"],
            call_class="git",
            check=True,
            capture_output=True,
            text=True,
        )
    except (
        FileNotFoundError,
        OSError,
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
        ExternalCallTimeout,
    ):
        return False
    return True


def _doctor_materialized_surface_leaks(target: Path) -> list[Finding]:
    """internal: provenance surface present but neither tracked nor ignored.

    When git is available → ``error`` (actionable; non-zero doctor exit).
    When git is unavailable → ``warning`` only (probes fail-closed to False;
    do not alarm-fatigue absent-repo consumers).
    """
    from workbay_bootstrap.install import (
        GENERATED_SURFACES,
        SHARED_SURFACES,
        _git_path_is_ignored,
        _git_path_is_tracked,
        _harness_materialized_surfaces,
    )
    from workbay_bootstrap.surfaces import surfaces_for_kind

    git_ok = _git_common_dir_available(target)
    severity = "error" if git_ok else "warning"
    # Materialized provenance set (fence-aligned, not generator_input ledger paths).
    surfaces: list[str] = []
    seen: set[str] = set()
    for surface in (
        *SHARED_SURFACES,
        *GENERATED_SURFACES,
        *surfaces_for_kind("lifecycle"),
        *_harness_materialized_surfaces(),
    ):
        if surface in seen:
            continue
        seen.add(surface)
        surfaces.append(surface)

    findings: list[Finding] = []
    for surface in surfaces:
        path = target / surface
        if not path.exists() and not path.is_symlink():
            continue
        if _git_path_is_tracked(target, surface) or _git_path_is_ignored(target, surface):
            continue
        findings.append(
            {
                "kind": "surface_leak",
                "severity": severity,
                "path": surface,
                "message": (
                    f"materialized surface {surface!r} is present but neither "
                    f"git-tracked nor git-ignored; it will leak into "
                    f"git status. Ensure the consumer ignore fence covers it "
                    f"(workbay install/update) or track it intentionally."
                    + ("" if git_ok else " (git unavailable — severity downgraded to warning)")
                ),
            }
        )
    return findings


def _codex_config_path_refusal(mcp_sync_by_path: Mapping[str, Any]) -> str | None:
    """Return the MCP refusal action for ``.codex/config.toml``, if any.

    ``invalid_codex_config`` is a content refusal that activation repair is
    designed to heal (scalar marketplace/plugin roots). Any other typed
    refusal — notably ``invalid_surface_path`` — means the destination
    itself must not be written.
    """
    from workbay_bootstrap.mcp_sync import _is_refusal

    surface = mcp_sync_by_path.get(CODEX_CONFIG_PATH.as_posix())
    if surface is None:
        return None
    if not _is_refusal(surface.action) or surface.action == "invalid_codex_config":
        return None
    return surface.action


def _normalize_invalid_codex_activation_roots(doc: Any) -> tuple[str, ...]:
    """Replace scalar ``marketplaces`` / ``plugins`` roots with empty tables."""
    import tomlkit

    replaced: list[str] = []
    for key in ("marketplaces", "plugins"):
        if key not in doc:
            continue
        if isinstance(doc[key], Mapping):
            continue
        doc[key] = tomlkit.table(is_super_table=True)
        replaced.append(key)
    return tuple(replaced)


def _render_repaired_codex_activation(raw: bytes) -> tuple[bytes, tuple[str, ...]]:
    """Render scalar-root normalization + pins in memory and validate.

    Uses ``_load_codex_config`` on the rendered bytes (via a temp file) so
    a remaining invalid root such as scalar ``mcp_servers`` refuses before
    any consumer write. On parse failure the original exception propagates.
    """
    import tempfile

    import tomlkit

    from workbay_bootstrap.harnesses import apply_codex_plugin_activation_tables
    from workbay_bootstrap.install import _load_codex_config

    if raw:
        doc = tomlkit.parse(raw.decode("utf-8"))
    else:
        doc = tomlkit.document()
    replaced = _normalize_invalid_codex_activation_roots(doc)
    apply_codex_plugin_activation_tables(doc)
    rendered = tomlkit.dumps(doc).encode("utf-8")
    handle = tempfile.NamedTemporaryFile(suffix=".toml", delete=False)
    try:
        handle.write(rendered)
        handle.close()
        _load_codex_config(Path(handle.name))
    finally:
        Path(handle.name).unlink(missing_ok=True)
    return rendered, replaced


def _repair_codex_activation_atomic(target: Path) -> tuple[str, ...]:
    """One atomic no-follow replace of the full repaired Codex activation doc.

    Original consumer bytes stay untouched if parse, pin application, or
    ``_load_codex_config`` validation fails (W1FIX13R2RV-002).
    """
    from workbay_bootstrap.mcp_sync import _replace_contained_regular_file

    path = target / CODEX_CONFIG_PATH
    try:
        raw = path.read_bytes() if path.is_file() else b""
    except OSError:
        raw = b""
    rendered, replaced = _render_repaired_codex_activation(raw)
    _replace_contained_regular_file(target, CODEX_CONFIG_PATH.as_posix(), rendered)
    return replaced


def _codex_user_config_enabling_legacy() -> Path | None:
    """Return the user Codex config that enables the legacy plugin, if any.

    Read-only diagnosis: bootstrap never edits the config under ``CODEX_HOME``.
    """
    codex_home = os.environ.get("CODEX_HOME")
    try:
        path = (Path(codex_home) if codex_home else Path.home() / ".codex") / "config.toml"
        payload = tomllib.loads(path.read_text())
    except (OSError, RuntimeError, tomllib.TOMLDecodeError, UnicodeDecodeError):
        return None
    plugins = payload.get("plugins")
    legacy = plugins.get(LEGACY_CODEX_PLUGIN_SELECTOR) if isinstance(plugins, dict) else None
    if isinstance(legacy, dict) and legacy.get("enabled") is True:
        return path
    return None


def _doctor_codex_activation_config(target: Path) -> list[Finding]:
    if not (target / CODEX_MARKETPLACE_PATH).is_file():
        return []

    path = target / CODEX_CONFIG_PATH
    if not path.is_file():
        return [{"kind": "codex_activation_drift", "path": CODEX_CONFIG_PATH.as_posix()}]

    problems: list[str] = []
    try:
        payload = tomllib.loads(path.read_text())
    except (tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
        return [
            {
                "kind": "codex_activation_drift",
                "path": CODEX_CONFIG_PATH.as_posix(),
                "message": f"invalid TOML: {exc}",
            }
        ]

    marketplaces = payload.get("marketplaces")
    if not isinstance(marketplaces, dict):
        problems.append("marketplaces must be a table")
        marketplace = None
    else:
        marketplace = marketplaces.get(PLUGIN_MARKETPLACE_NAME)
    if not isinstance(marketplace, dict):
        problems.append(f"missing marketplaces.{PLUGIN_MARKETPLACE_NAME}")
    else:
        if marketplace.get("source_type") != "local":
            problems.append(f"marketplaces.{PLUGIN_MARKETPLACE_NAME}.source_type must be local")
        if marketplace.get("source") != ".":
            problems.append(f"marketplaces.{PLUGIN_MARKETPLACE_NAME}.source must be .")

    selector = f"{PLUGIN_NAME}@{PLUGIN_MARKETPLACE_NAME}"
    plugins = payload.get("plugins")
    if not isinstance(plugins, dict):
        problems.append("plugins must be a table")
        plugin = None
    else:
        plugin = plugins.get(selector)
        legacy = plugins.get(LEGACY_CODEX_PLUGIN_SELECTOR)
        if not isinstance(legacy, dict) or legacy.get("enabled") is not False:
            # Only a project-level false tombstone overrides an inherited
            # user-level enable; name whichever layer enables the duplicate.
            if isinstance(legacy, dict) and legacy.get("enabled") is True:
                source = " (enabled by the project config)"
            else:
                user_config = _codex_user_config_enabling_legacy()
                if user_config:
                    source = f" (enabled by inherited user config {user_config})"
                elif legacy is None:
                    # Installs that predate the tombstone: nothing enables the
                    # legacy plugin, the project entry is simply absent.
                    source = " (missing project tombstone; run `workbay-bootstrap repair`)"
                else:
                    source = ""
            problems.append(f'plugins."{LEGACY_CODEX_PLUGIN_SELECTOR}".enabled must be false{source}')
    if not isinstance(plugin, dict) or not isinstance(plugin.get("enabled"), bool):
        problems.append(f'plugins."{selector}".enabled must be a boolean')

    if not problems:
        return []
    return [
        {
            "kind": "codex_activation_drift",
            "path": CODEX_CONFIG_PATH.as_posix(),
            "message": "; ".join(problems),
        }
    ]


def _resolve_plugin_source_path(
    target: Path,
    raw_path: object,
    *,
    field_name: str,
) -> tuple[Path | None, list[str]]:
    if not isinstance(raw_path, str) or not raw_path.strip():
        return None, [f"{field_name} must be a non-empty string"]
    candidate = Path(raw_path)
    if candidate.is_absolute():
        return None, [f"{field_name} must be relative"]
    if ".." in candidate.parts:
        return None, [f"{field_name} must not traverse outside the repo"]
    resolved = (target / raw_path.removeprefix("./")).resolve(strict=False)
    try:
        resolved.relative_to(target.resolve())
    except ValueError:
        return None, [f"{field_name} resolves outside the repo"]
    return resolved, []


def _plugin_tree_integrity_problems(root: Path, harness: str) -> list[str]:
    problems: list[str] = []
    if not root.is_dir():
        return [f"source path does not exist: {root}"]
    if harness == "agy":
        manifest_path = root / "plugin.json"
        if not manifest_path.is_file():
            problems.append("missing plugin.json")
        else:
            try:
                manifest_payload = json.loads(manifest_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError, UnicodeDecodeError):
                manifest_payload = None
            if not isinstance(manifest_payload, dict):
                problems.append("invalid plugin.json")
            else:
                if manifest_payload.get("name") != PLUGIN_NAME:
                    problems.append(f"plugin.json name must be {PLUGIN_NAME!r}")
                version = manifest_payload.get("version")
                if not isinstance(version, str) or not version.strip():
                    problems.append("plugin.json missing version")
        if not (root / "hooks.json").is_file():
            problems.append("missing hooks.json")
        if MCP_REGISTRATION.get("agy") == "plugin" and not (root / "mcp_config.json").is_file():
            problems.append("missing mcp_config.json")
        if not (root / "rules" / "AGENTS.md").is_file():
            problems.append("missing rules/AGENTS.md")
        if (root / "GEMINI.md").exists() or (root / "rules" / "GEMINI.md").exists():
            problems.append("deprecated GEMINI.md must not be present in agy plugin tree")
        skills_root = root / "skills"
        if not skills_root.is_dir():
            problems.append("missing skills/")
        elif not any(path.is_file() for path in skills_root.glob("*/SKILL.md")):
            problems.append("skills/ contains no SKILL.md entries")
        return problems
    manifest_dir = {
        "claude": ".claude-plugin",
        "codex": ".codex-plugin",
        "grok": ".grok-plugin",
    }.get(harness, f".{harness}-plugin")
    manifest_path = root / manifest_dir / "plugin.json"
    if not manifest_path.is_file():
        problems.append(f"missing {manifest_dir}/plugin.json")
    if harness == "grok" and not (root / "hooks" / "hooks.json").is_file():
        problems.append("missing hooks/hooks.json")
    # implementation note: the tree is self-describing — plugin.json declares
    # `mcpServers` only when the plugin owns MCP registration for this
    # harness. Require the sibling .mcp.json exactly then; a stray
    # .mcp.json without the manifest key is the dual-registration bug.
    if manifest_path.is_file():
        try:
            manifest_payload = json.loads(manifest_path.read_text())
        except (OSError, json.JSONDecodeError):
            manifest_payload = {}
        declares_mcp = "mcpServers" in manifest_payload
        has_mcp_json = (root / ".mcp.json").is_file()
        if declares_mcp and not has_mcp_json:
            problems.append("plugin.json declares mcpServers but sibling .mcp.json is missing")
        elif not declares_mcp and has_mcp_json:
            problems.append("stray .mcp.json (plugin.json does not declare mcpServers; dual MCP registration)")
    skills_root = root / "skills"
    if not skills_root.is_dir():
        problems.append("missing skills/")
    elif not any(path.is_file() for path in skills_root.glob("*/SKILL.md")):
        problems.append("skills/ contains no SKILL.md entries")
    return problems


def _doctor_effective_tree_missing(target: Path) -> list[Finding]:
    """internal fresh-clone diagnosis: pins always target the effective tree,
    so an entirely absent effective root means install/update has not
    materialized the generated target yet. Subsumes per-pin source-drift
    noise for that state."""
    effective_root = target.joinpath(*PLUGIN_GENERATED_ROOT, "effective")
    if effective_root.is_dir():
        return []
    if (
        not (target / CLAUDE_MARKETPLACE_PATH).is_file()
        and not (target / CODEX_MARKETPLACE_PATH).is_file()
        and not (target / AGY_PLUGINS_POINTER_PATH).is_file()
    ):
        return []
    try:
        display = effective_root.relative_to(target).as_posix()
    except ValueError:
        display = str(effective_root)
    return [
        {
            "kind": "effective_tree_missing",
            "path": display,
            "message": (
                "effective plugin tree is missing; run workbay-bootstrap "
                "install or update (or repair) to materialize it"
            ),
        }
    ]


def _doctor_plugin_source_integrity(target: Path, manifest: Mapping[str, object]) -> list[Finding]:
    findings: list[Finding] = []

    claude_path = target / CLAUDE_MARKETPLACE_PATH
    if claude_path.is_file():
        problems: list[str] = []
        try:
            payload = json.loads(claude_path.read_text())
        except json.JSONDecodeError as exc:
            payload = {}
            problems.append(f"invalid JSON: {exc}")
        plugins = payload.get("plugins") if isinstance(payload, dict) else None
        if not isinstance(plugins, list):
            problems.append("plugins must be a list")
        else:
            for plugin in plugins:
                if not isinstance(plugin, dict) or plugin.get("name") != PLUGIN_NAME:
                    continue
                root, path_problems = _resolve_plugin_source_path(
                    target,
                    plugin.get("source"),
                    field_name="plugins[].source",
                )
                problems.extend(path_problems)
                if root is not None:
                    problems.extend(_plugin_tree_integrity_problems(root, "claude"))
                break
            else:
                problems.append(f"missing {PLUGIN_NAME} plugin entry")
        if problems:
            findings.append(
                {
                    "kind": "plugin_source_drift",
                    "path": CLAUDE_MARKETPLACE_PATH.as_posix(),
                    "message": "; ".join(problems),
                }
            )

    codex_path = target / CODEX_MARKETPLACE_PATH
    if codex_path.is_file():
        problems = []
        try:
            payload = json.loads(codex_path.read_text())
        except json.JSONDecodeError as exc:
            payload = {}
            problems.append(f"invalid JSON: {exc}")
        plugins = payload.get("plugins") if isinstance(payload, dict) else None
        if not isinstance(plugins, list):
            problems.append("plugins must be a list")
        else:
            for plugin in plugins:
                if not isinstance(plugin, dict) or plugin.get("name") != PLUGIN_NAME:
                    continue
                source = plugin.get("source")
                if not isinstance(source, dict) or source.get("source") != "local":
                    problems.append("plugins[].source.source must be local")
                    break
                root, path_problems = _resolve_plugin_source_path(
                    target,
                    source.get("path"),
                    field_name="plugins[].source.path",
                )
                problems.extend(path_problems)
                if root is not None:
                    problems.extend(_plugin_tree_integrity_problems(root, "codex"))
                break
            else:
                problems.append(f"missing {PLUGIN_NAME} plugin entry")
        if problems:
            findings.append(
                {
                    "kind": "plugin_source_drift",
                    "path": CODEX_MARKETPLACE_PATH.as_posix(),
                    "message": "; ".join(problems),
                }
            )

    findings.extend(_doctor_grok_plugin_materialization(target))
    findings.extend(_doctor_cursor_native_surfaces(target))
    findings.extend(_doctor_agy_plugin_surface(target, manifest))
    return findings


def _canonical_agy_activation_configs(configs: list[object]) -> list[object]:
    """Keep one activation row at the first managed agy config's position."""
    activation = agy_activation_receipt()
    updated: list[object] = []
    inserted = False
    for row in configs:
        if (
            isinstance(row, dict)
            and row.get("path") == activation["path"]
            and (
                row.get("kind") == activation["kind"]
                or (not row.get("kind") and row.get("action") in ("created", "updated", "unchanged"))
            )
        ):
            if not inserted:
                updated.append(activation)
                inserted = True
        else:
            updated.append(row)
    if not inserted:
        updated.append(activation)
    return updated


def _doctor_agy_plugin_surface(target: Path, manifest: Mapping[str, object]) -> list[Finding]:
    """Validate the agy pointer, plugin tree and recorded activation."""
    effective_agy = _plugin_tree_out(target, "effective") / "agy"
    has_pointer = (target / AGY_PLUGINS_POINTER_PATH).is_file()
    if not has_pointer and not effective_agy.exists() and not effective_agy.is_symlink():
        return []
    problems = agy_plugin_surface_problems(target)
    if not problems:
        configs = manifest.get("configs", [])
        if isinstance(configs, list) and configs == _canonical_agy_activation_configs(configs):
            return []
        problems = ["bootstrap receipt needs a single canonical agy activation row"]
    return [
        {
            "kind": "agy_plugin_drift",
            "path": AGY_PLUGINS_POINTER_PATH.as_posix(),
            "message": "; ".join(problems),
        }
    ]


def _doctor_cursor_native_surfaces(target: Path) -> list[Finding]:
    problems = cursor_native_surface_problems(target)
    if not problems:
        return []
    return [
        {
            "kind": "cursor_native_surface_drift",
            "path": ".cursor",
            "message": "; ".join(problems),
        }
    ]


def _doctor_grok_plugin_materialization(target: Path) -> list[Finding]:
    """Validate materialized grok plugin tree, activation, and stale selectors."""
    from workbay_bootstrap.activation import (
        GROK_BARE_SELECTOR,
        detect_stale_grok_discovery_selectors,
        grok_bare_selector_enabled,
        grok_plugin_surface_problems,
        grok_surface_is_foreign_local,
    )

    findings: list[Finding] = []
    effective_root = _plugin_tree_out(target, "effective") / "grok"
    if not effective_root.is_dir():
        return []

    if grok_surface_is_foreign_local(target):
        # Operator-owned local content is preserved (skipped_foreign_content),
        # never integrity-checked, and never repair-eligible: surface it as a
        # non-fatal advisory instead of perpetual unfixable drift.
        findings.append(
            {
                "kind": "grok_plugin_local_precedence",
                "path": GROK_PLUGIN_DEST.as_posix(),
                "severity": "warning",
                "message": (
                    "operator-owned content is kept under local precedence; "
                    "remove it and re-run repair/adopt to restore the managed "
                    "grok plugin symlink"
                ),
            }
        )

    surface_problems = grok_plugin_surface_problems(target)
    if surface_problems:
        findings.append(
            {
                "kind": "grok_plugin_drift",
                "path": GROK_PLUGIN_DEST.as_posix(),
                "message": "; ".join(surface_problems),
            }
        )
        return findings

    dest_root = target / GROK_PLUGIN_DEST
    if dest_root.exists():
        resolved = dest_root.resolve() if dest_root.is_symlink() else dest_root
        manifest_path = resolved / ".grok-plugin" / "plugin.json"
        if manifest_path.is_file():
            try:
                payload = json.loads(manifest_path.read_text())
            except json.JSONDecodeError as exc:
                findings.append(
                    {
                        "kind": "grok_plugin_drift",
                        "path": GROK_PLUGIN_DEST.as_posix(),
                        "message": f"invalid plugin.json: {exc}",
                    }
                )
            else:
                if isinstance(payload, dict) and payload.get("mcpServers"):
                    findings.append(
                        {
                            "kind": "grok_plugin_drift",
                            "path": GROK_PLUGIN_DEST.as_posix(),
                            "message": ("plugin.json must not declare mcpServers (compat .mcp.json is authoritative)"),
                        }
                    )
        for rel_path in (
            Path("hooks") / "hooks.json",
            Path(".grok-plugin") / "plugin.json",
        ):
            expected_path = effective_root / rel_path
            actual_path = resolved / rel_path
            if expected_path.is_file() and actual_path.is_file():
                if expected_path.read_bytes() != actual_path.read_bytes():
                    findings.append(
                        {
                            "kind": "grok_plugin_drift",
                            "path": GROK_PLUGIN_DEST.as_posix(),
                            "message": (f"{rel_path.as_posix()} differs from effective grok plugin tree"),
                        }
                    )

    enabled = grok_bare_selector_enabled()
    if enabled is False:
        findings.append(
            {
                "kind": "grok_activation_drift",
                "path": GROK_PLUGIN_DEST.as_posix(),
                "message": (
                    f"Grok plugin {GROK_BARE_SELECTOR!r} is not enabled in "
                    "~/.grok/config.toml; run "
                    f"'grok plugin install {GROK_PLUGIN_DEST.as_posix()} --trust' "
                    f"&& grok plugin enable {GROK_BARE_SELECTOR}"
                ),
            }
        )

    stale_selectors = detect_stale_grok_discovery_selectors()
    for selector in stale_selectors:
        findings.append(
            {
                "kind": "grok_stale_selector_warning",
                "path": "~/.grok/config.toml",
                "severity": "warning",
                "message": (
                    f"stale discovery selector {selector!r} in ~/.grok/config.toml; "
                    f"prefer bare-name enablement via "
                    f"'grok plugin enable {GROK_BARE_SELECTOR}' "
                    "(bootstrap never writes hash selectors)"
                ),
            }
        )

    return findings


def _doctor_hidden_override_collisions(target: Path, clone: Path, override_root: Path | None) -> list[Finding]:
    if override_root is None:
        return []

    override_manifest_path = override_root / PLUGIN_OVERRIDE_MANIFEST
    if not override_manifest_path.is_file():
        return []

    try:
        override_manifest = yaml.safe_load(override_manifest_path.read_text()) or {}
    except (OSError, yaml.YAMLError):
        return []

    declared_paths: set[str] = set()
    components = override_manifest.get("components")
    if isinstance(components, dict):
        skills = components.get("skills")
        if isinstance(skills, dict):
            for spec in skills.values():
                if not isinstance(spec, dict):
                    continue
                path = spec.get("path")
                if isinstance(path, str) and path:
                    declared_paths.add(path)

    override_skills_root = override_root / "skills"
    if not override_skills_root.is_dir():
        return []

    skills_source_root = _resolve_in_clone(clone, GENERATOR_SKILLS_SOURCE)
    if not skills_source_root.is_dir():
        return []

    findings: list[Finding] = []
    for candidate in sorted(override_skills_root.glob("*/SKILL.md")):
        relative_path = candidate.relative_to(override_root).as_posix()
        if relative_path in declared_paths:
            continue
        if not (skills_source_root / candidate.parent.name).is_dir():
            continue
        findings.append(
            {
                "kind": "hidden_override_collision",
                "path": _plugin_override_display_path(target, override_root, relative_path),
            }
        )

    return findings


def _plugin_override_display_path(target: Path, override_root: Path | None, relative_path: str) -> str:
    if override_root is None:
        return Path(*PLUGIN_OVERRIDE_ROOT, relative_path).as_posix()

    candidate = override_root / relative_path
    try:
        return candidate.relative_to(target).as_posix()
    except ValueError:
        return candidate.as_posix()


def _doctor_plugin_override_state(target: Path, override_root: Path | None) -> list[Finding]:
    lock_path = target.joinpath(*PLUGIN_GENERATED_ROOT, "effective", "plugin-lock.json")

    findings: list[Finding] = []

    if lock_path.is_file():
        try:
            payload = json.loads(lock_path.read_text())
        except json.JSONDecodeError:
            payload = {}

        # internal: merge_conflict (skill patch mode) gets its own finding kind
        # alongside the existing stale_override reporting.
        status_kinds = {
            "stale": "stale_override",
            "merge_conflict": "override_merge_conflict",
        }
        for entry in payload.get("components", []):
            if not isinstance(entry, dict):
                continue
            kind = status_kinds.get(entry.get("status"))
            if kind is None:
                continue
            override_path = entry.get("override_path")
            if not isinstance(override_path, str) or not override_path:
                continue
            findings.append(
                {
                    "kind": kind,
                    "path": _plugin_override_display_path(target, override_root, override_path),
                }
            )

    override_lock_path = None if override_root is None else override_root / "overrides.lock.json"
    if not override_lock_path or not override_lock_path.is_file():
        return findings

    try:
        override_payload = json.loads(override_lock_path.read_text())
    except json.JSONDecodeError:
        return findings

    unsafe_op_names = {
        "replace_command",
        "replace_args",
        "append_args",
        "upsert_env",
        "remove_env",
    }
    seen_paths: set[str] = set()
    for entry in override_payload.get("components", []):
        if not isinstance(entry, dict) or entry.get("component_kind") != "mcp_server":
            continue
        patch_path = entry.get("patch_path")
        if not isinstance(patch_path, str) or not patch_path:
            continue

        patch_file = override_root / patch_path
        display_path = _plugin_override_display_path(target, override_root, patch_path)
        try:
            patch_payload = yaml.safe_load(patch_file.read_text()) or {}
        except (OSError, yaml.YAMLError):
            if display_path not in seen_paths:
                seen_paths.add(display_path)
                findings.append({"kind": "invalid_override_schema", "path": display_path})
            continue

        ops = patch_payload.get("ops")
        if not isinstance(ops, list):
            if display_path not in seen_paths:
                seen_paths.add(display_path)
                findings.append({"kind": "invalid_override_schema", "path": display_path})
            continue
        if not any(isinstance(op, dict) and op.get("op") in unsafe_op_names for op in ops):
            continue

        if display_path in seen_paths:
            continue
        seen_paths.add(display_path)
        findings.append({"kind": "unsafe_tool_patch", "path": display_path})

    return findings


# ---------------------------------------------------------------------------
# update
# ---------------------------------------------------------------------------


def _adopt_redundant_surfaces(target: Path) -> list[str]:
    """Adopt every ``local_redundant`` surface after an install/update.

    implementation note: a local surface byte-identical to the current payload only
    differs in materialization mode, so adoption (backup + re-materialize +
    receipt ``source=shared``) is provably safe to run unattended. Delegates
    to :func:`repair`'s implementation note adoption path with exactly the redundant
    set; ``local_stale`` remains opt-in and ``local_override`` untouched.
    """
    manifest = _load_manifest(target)
    clone = target.joinpath(*CLONE_SUBDIR)
    is_package_source = str(manifest.get("source_kind") or "git_overlay") == "package"
    findings = _doctor_local_surfaces(target, clone, manifest, is_package_source=is_package_source)
    redundant = sorted({f["path"] for f in findings if f["kind"] == "local_redundant"})
    if not redundant:
        return []
    report = repair(target=target, adopt_stale_local=redundant)
    return sorted(f["path"] for f in report["repaired"] if f["kind"] == "local_redundant")


def _merge_hook_receipt(
    manifest: dict[str, object], hook_configs: list[dict[str, str]], active_flags: set[str]
) -> dict[str, object] | None:
    """Merge adapter rows and keep the receipt of an unchanged reapply."""
    configs = manifest.get("configs", [])
    if not isinstance(configs, list):
        raise BootstrapManifestValidationError("invalid ledger configs")
    preserved: list[object] = []
    previous_hooks: list[tuple[str, str]] = []
    for entry in configs:
        if isinstance(entry, dict) and entry.get("kind") == "hook_adapter":
            flag = entry.get("opt_in_flag")
            if isinstance(flag, str) and flag in active_flags:
                previous_hooks.append((str(entry.get("path")), flag))
                continue
        preserved.append(entry)

    declared_paths = {
        entry["path"] for entry in preserved if isinstance(entry, dict) and isinstance(entry.get("path"), str)
    }
    fresh: list[dict[str, str]] = []
    for row in hook_configs:
        # Shared side effects such as .gitignore need only one declaration.
        if row.get("kind") is None and row["path"] in declared_paths:
            continue
        fresh.append(row)
        declared_paths.add(row["path"])

    # Reapplying a recorded adapter returns `noop` even when the original
    # receipt said `created` or `merged`. Keep the recorded receipt in place.
    if all(row.get("kind") == "hook_adapter" and row["action"] == "noop" for row in fresh) and sorted(
        (row["path"], row["opt_in_flag"]) for row in fresh
    ) == sorted(previous_hooks):
        return None
    merged = [*preserved, *fresh]
    return {**manifest, "configs": merged} if merged != configs else None


def _preview_hook_adapters(
    *, manifest: Mapping[str, Any], clone: Path, target: Path, profile: str, active_flags: set[str]
) -> tuple[list[dict[str, str]], bool]:
    """Calculate receipt rows and detect file changes without invoking adapter writers."""
    from workbay_bootstrap.claude_settings import (
        CLAUDE_SETTINGS_LOCAL_PATH,
        SidecarSymlinkRefusalError,
        _read_claude_file,
    )
    from workbay_bootstrap.install import _merge_array_document
    from workbay_bootstrap.mcp_sync import SurfacePathRefusalError, _pin_consumer_root, _pin_contained_parent

    hooks = manifest.get("hooks") if isinstance(manifest, Mapping) else None
    if not isinstance(hooks, list):
        return [], False

    rows: list[dict[str, str]] = []
    documents: dict[str, str] = {}
    changed = False
    needs_local_ignore = False
    with _pin_consumer_root(target) as pinned:

        def read_file(path: str) -> str | None:
            try:
                with _pin_contained_parent(pinned, path, create=False) as (fd, name, _, validate):
                    content = _read_claude_file(fd, name)
                    validate(require_dest=content is not None)
                    return content
            except SurfacePathRefusalError as exc:
                if isinstance(exc.__cause__, FileNotFoundError):
                    return None
                raise SidecarSymlinkRefusalError(str(exc)) from exc

        for hook in hooks:
            if not isinstance(hook, Mapping):
                continue
            profiles = hook.get("profiles") or []
            if profile not in profiles and "all" not in profiles:
                continue
            adapters = [
                adapter
                for adapter in hook.get("adapters") or []
                if isinstance(adapter, Mapping) and adapter.get("opt_in_flag") in active_flags
            ]
            if not adapters:
                continue
            for artifact in hook.get("required_artifacts") or []:
                path = artifact.get("consumer_path") if isinstance(artifact, Mapping) else None
                if path and not (resolved := _resolve_in_clone(clone, path)).is_file():
                    message = f"hook {hook.get('hook_id')!r}: required artifact {path!r} is missing in the overlay clone (expected at {resolved}). Cannot honour the opt-in."
                    raise RuntimeError(message)
            for adapter in adapters:
                patch = adapter["patch"]
                operation = patch["operation"]
                if operation != "merge_array_entry":
                    message = f"hook {hook.get('hook_id')!r}: unknown adapter patch operation {operation!r}"
                    raise NotImplementedError(message)
                relative = Path(adapter["target"])
                if any(part.casefold() == ".claude" for part in relative.parts) and relative.parts[0] != ".claude":
                    message = f"refusing non-canonical Claude adapter target: {relative}"
                    raise SidecarSymlinkRefusalError(message)
                path = relative.as_posix()
                original = documents[path] if path in documents else read_file(path)
                doc = json.loads(original) if original is not None else {}
                matched = _merge_array_document(doc, patch, path)
                documents[path] = json.dumps(doc, indent=2) + "\n"
                changed |= original != documents[path]
                rows.append(
                    {
                        "path": path,
                        "action": "noop" if matched else "merged",
                        "kind": "hook_adapter",
                        "opt_in_flag": adapter["opt_in_flag"],
                    }
                )
                needs_local_ignore |= (
                    adapter.get("harness") == "claude-code" and adapter.get("write_kind") == "user_owned_local"
                )

        if needs_local_ignore:
            patterns = {line.strip().lstrip("/") for line in (read_file(".gitignore") or "").splitlines()}
            changed |= CLAUDE_SETTINGS_LOCAL_PATH.as_posix() not in patterns and ".claude/" not in patterns
            rows.append({"path": ".gitignore", "action": "already_present"})
    return rows, changed


def _validate_hook_projection_rows(ledger: dict[str, object]) -> dict[str, object]:
    """Validate the pending write with the v2 manifest's array defaults."""
    from workbay_bootstrap.coherence import _projection_ledger_arrays

    normalized = {"surfaces": [], "configs": [], **ledger}
    try:
        _projection_ledger_arrays(normalized)
    except (TypeError, ValueError) as exc:
        raise BootstrapManifestValidationError(str(exc)) from exc
    return normalized


def apply_hooks(
    *,
    target: Path,
    install_claude_stop_hook_local: bool = False,
    install_codex_stop_hook: bool = False,
    install_vscode_stop_hook: bool = False,
    install_grok_stop_hook: bool = False,
    install_claude_reinject_hook_local: bool = False,
    install_codex_ensure_agent_surfaces_hook: bool = False,
    install_vscode_ensure_agent_surfaces_hook: bool = False,
    install_grok_ensure_agent_surfaces_hook: bool = False,
) -> dict[str, object]:
    """Re-apply managed hook adapters without re-resolving the overlay source."""
    from workbay_protocol import BootstrapManifest

    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock
    from workbay_bootstrap.install import (
        _default_codemap_mode,
        _enforce_stack_member_convergence,
        _load_portable_manifest,
        _record_consumer_venv_closure_skew,
        _walk_hook_adapters,
    )

    target = Path(target).resolve()
    manifest = _load_manifest(target, check_schema=True)
    active_flags: set[str] = set()
    flag_values = {
        "--install-claude-stop-hook-local": install_claude_stop_hook_local,
        "--install-codex-stop-hook": install_codex_stop_hook,
        "--install-vscode-stop-hook": install_vscode_stop_hook,
        "--install-grok-stop-hook": install_grok_stop_hook,
        "--install-claude-reinject-hook-local": install_claude_reinject_hook_local,
        "--install-codex-ensure-agent-surfaces-hook": install_codex_ensure_agent_surfaces_hook,
        "--install-vscode-ensure-agent-surfaces-hook": install_vscode_ensure_agent_surfaces_hook,
        "--install-grok-ensure-agent-surfaces-hook": install_grok_ensure_agent_surfaces_hook,
    }
    for flag, enabled in flag_values.items():
        if enabled:
            active_flags.add(flag)
    if not active_flags:
        raise ValueError("apply-hooks requires at least one --install-*-hook opt-in flag.")

    def hook_inputs(ledger: dict[str, object]) -> dict[str, Any]:
        profile = _recorded_profile(ledger)
        clone = _resolve_installed_overlay_root(target, ledger)
        return {
            "manifest": _load_portable_manifest(clone),
            "clone": clone,
            "target": target,
            "profile": profile,
            "active_flags": active_flags,
        }

    prospective_rows, changed = _preview_hook_adapters(**hook_inputs(manifest))
    if not changed and _merge_hook_receipt(manifest, prospective_rows, active_flags) is None:
        return manifest

    with _bootstrap_writer_lock(target):
        # Capacity and file writes use the same locked receipt snapshot.
        latest = _load_manifest(target, check_schema=True, for_partial_write=True)
        inputs = hook_inputs(latest)
        prospective_rows, changed = _preview_hook_adapters(**inputs)
        pending = _merge_hook_receipt(latest, prospective_rows, active_flags)
        if pending is None and not changed:
            return latest
        _validate_hook_projection_rows(pending if pending is not None else latest)

        hook_configs = _walk_hook_adapters(**inputs)
        updated = _merge_hook_receipt(latest, hook_configs, active_flags)
        if updated is None:
            return latest
        updated = _validate_hook_projection_rows(updated)
        _default_codemap_mode(updated)
        _record_consumer_venv_closure_skew(target, updated)
        try:
            BootstrapManifest.model_validate(updated)
        except ValueError as exc:
            message = f"refusing to write {BOOTSTRAP_MANIFEST_NAME}: workbay_protocol.BootstrapManifest validation failed: {exc}"
            raise BootstrapManifestValidationError(message) from exc
        _enforce_stack_member_convergence(updated)
        _migrate_legacy_manifest(target)
        _persist_install_manifest_bytes(target, updated)
    return updated


def update(
    *,
    target: Path,
    remote_ref: str | None = None,
    remote_url: str | None = None,
    package_root: Path | None = None,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None = None,
    plugin_overrides: Path | None = None,
    reset_overrides: bool = False,
    backup_overrides: bool = False,
    enforce_required_surfaces: bool = True,
    adopt_redundant: bool = True,
    allow_member_skew: bool = False,
    allow_downgrade: bool | None = None,
    verify_mcp: bool | None = None,
    verify_mcp_timeout_s: float = 60.0,
    verify_mcp_strict: bool = True,
) -> dict[str, object]:
    """Re-run ``install`` against ``target`` from its recorded source.

    The manifest's ``source_kind`` selects the refresh path (implementation note):

    * ``git_overlay`` — requires ``remote_ref`` (the new tag/branch/sha);
      ``remote_url`` defaults to whatever the manifest already records.
    * ``package`` — re-installs from the **currently installed**
      workbay-system distribution (reinstall the released git-only front door
      first: ``REF=v0.1.55; curl -fsSL "https://raw.githubusercontent.com/darce/workbay/${REF}/scripts/install-workbay-cli.sh" | bash -s -- "$REF"``; choose the release tag in ``REF``);
      ``remote_ref`` is invalid here. ``package_root`` is a test/pinned-install override.

    Closure pin policy: for ``source_kind=package``, an update carries the
    persisted explicit ``gitonly_closure_url`` / ``gitonly_closure_ref``
    ledger pin forward unchanged unless the caller supplies a replacement
    via a fresh ``install --source package --remote-url/--remote-ref``.
    The one exception is a forward upgrade: when the installed ``workbay``
    and ``workbay-system`` both report the same strict ``vX.Y.Z`` release
    tag, strictly above a release-tag ``gitonly_closure_ref`` and not below
    the ledger ``stack_source``, the locked guard advances
    ``gitonly_closure_ref`` to that installed tag (URL unchanged), resolves
    the git-only member specs at it, and persists it (Decision #52481).
    There is no path that silently nulls or lowers the pin. ``--remote-ref`` remains
    git_overlay-only. If the persisted pin cannot be used with the upgraded
    package, update refuses with :class:`GitonlyClosurePinError` naming the
    pin fields and those replacement flags; it never falls back to clone or
    ambient uv-receipt resolution.

    When ``mcp_servers`` is omitted, ``install`` resolves the recorded MCP
    registration under its writer lock. ``enforce_required_surfaces`` defaults
    to ``True`` to match the install CLI contract.

    The recorded ``profile`` is preserved. Legacy manifests without that
    field use install's ``all`` default; an invalid recorded value is refused
    with :class:`RecordedProfileError` before refreshing the install.

    ``adopt_redundant`` (implementation note, default True) adopts every
    ``local_redundant`` surface after the refresh and reports them in the
    returned manifest's ``adopted_redundant`` list.

    Monotonic guard (SECD-03 / DATA-14): ``install`` re-reads the ledger
    under its writer lock and, before any mutation, refuses a source-kind or
    closure-pin race and any strict ``vX.Y.Z`` release tag below the floor
    with :class:`UpdateDowngradeRefusedError`; an installed runtime below the
    ledger ``stack_source`` or ``gitonly_closure_ref`` is a
    ``runtime_downgrade``. ``allow_downgrade=True`` (or
    ``WORKBAY_UPDATE_ALLOW_DOWNGRADE=1`` when ``None``) overrides the floor.
    Inherited hook opt-ins and plugin overrides are delegated from the pre-lock
    read but re-derived authoritatively from that locked ledger.

    Live MCP verification (OBS-08, additive like ``install`` /
    ``adopt_worktree``): ``verify_mcp`` (``None`` reads
    ``WORKBAY_BOOTSTRAP_VERIFY_MCP=1``) boots every managed MCP server exactly
    once, *after* the refresh, launcher-coherence check and redundant-surface
    adoption, and attaches the report as ``manifest["mcp_health"]``; the nested
    ``install`` never verifies. ``verify_mcp_timeout_s`` is the per-server boot
    budget (CAL-02). On failure with ``verify_mcp_strict`` (default ``True``)
    it raises :class:`UpdateMcpVerificationError` (a ``ValueError``; the CLI
    prints the diagnostics to stderr and exits ``1``) — the completed update
    stays on disk. With ``verify_mcp_strict=False`` the failure is only
    recorded and the diagnostics go to stderr.
    """
    from workbay_bootstrap.install import (
        _discover_plugin_override_root,
        install,
    )

    target = Path(target).resolve()
    manifest = _load_manifest(target)
    profile = _recorded_profile(manifest)
    source_kind = str(manifest.get("source_kind") or "git_overlay")
    if source_kind == "package":
        if remote_ref is not None:
            pin_url, pin_ref = _persisted_gitonly_closure_pin(manifest)
            raise GitonlyClosurePinError(
                "--remote-ref is invalid for a package-source install "
                "(source_kind=package refreshes from the installed "
                "workbay-system distribution, not a git ref). The persisted "
                f"gitonly_closure_url={pin_url!r} gitonly_closure_ref={pin_ref!r} "
                "pin is carried forward unchanged. To replace it, re-run "
                "`workbay-bootstrap install --source package --remote-url "
                "<url> --remote-ref <ref>` (the replacement flags); do not "
                "pass --remote-ref to update. Reinstall the released git-only front door "
                'with `REF=v0.1.55; curl -fsSL "https://raw.githubusercontent.com/darce/workbay/${REF}/scripts/install-workbay-cli.sh" | bash -s -- "$REF"` '
                "(choose the release tag in REF), then re-run "
                "`workbay-bootstrap update --target <dir>` without "
                "--remote-ref."
            )
    elif source_kind == "worktree":
        if remote_ref is not None:
            raise ValueError(
                "--remote-ref is invalid for a worktree-source install "
                "(source_kind=worktree refreshes from the local HEAD)."
            )
    elif remote_ref is None:
        raise ValueError(
            "update for a git_overlay install requires --remote-ref (the new tag/branch/sha to refresh the overlay to)."
        )
    # The recorded override root and hook opt-ins are delegated from this
    # pre-lock snapshot (the update -> install contract), but only as hints:
    # install() re-derives both from the ledger it re-reads under its writer
    # lock, so a concurrent writer's add/revoke wins (SECD-03, zero TOCTOU).
    # An explicit plugin_overrides root is validated here and kept as is.
    override_root = _discover_plugin_override_root(target, manifest=manifest, plugin_overrides=plugin_overrides)
    hook_kwargs = _preserved_hook_opt_ins(manifest)
    locked_seam: dict[str, Any] = {
        "enforce_monotonic": True,
        "allow_downgrade": allow_downgrade,
        "inherit_hook_opt_ins": True,
        "inherit_plugin_overrides": plugin_overrides is None,
        "plugin_overrides": override_root,
        **hook_kwargs,
    }
    # Preserve the recorded offload policy across refreshes, same as hook
    # opt-ins: update without this silently demotes a remote_only install to
    # local_ok (the rebuilt manifest would omit the field). remote_only also
    # re-probes the gate inside install(); dropping the policy is repair
    # --no-remote, never an update side effect.
    execution_mode = str(manifest.get("execution_mode") or "inherit")
    if source_kind == "package":
        gitonly_url, gitonly_ref = _persisted_gitonly_closure_pin(manifest)
        result = install(
            target=target,
            source="package",
            package_root=package_root,
            remote_url=gitonly_url,
            remote_ref=gitonly_ref,
            mcp_servers=mcp_servers,
            with_codebase_graph=None,
            inherit_mcp_servers=mcp_servers is None,
            reset_overrides=reset_overrides,
            backup_overrides=backup_overrides,
            enforce_required_surfaces=enforce_required_surfaces,
            allow_member_skew=allow_member_skew,
            profile=profile,
            execution_mode=execution_mode,
            verify_mcp=False,  # verified once below, after coherence + adoption
            **locked_seam,
        )
    elif source_kind == "worktree":
        result = install(
            target=target,
            source="worktree",
            mcp_servers=mcp_servers,
            with_codebase_graph=None,
            inherit_mcp_servers=mcp_servers is None,
            reset_overrides=reset_overrides,
            backup_overrides=backup_overrides,
            enforce_required_surfaces=enforce_required_surfaces,
            allow_member_skew=allow_member_skew,
            profile=profile,
            execution_mode=execution_mode,
            verify_mcp=False,  # verified once below, after coherence + adoption
            **locked_seam,
        )
    else:
        if remote_url is None:
            # Same resolver as install and update.sh: a null or missing ledger
            # URL falls back to the managed clone's origin, never to "None".
            from workbay_bootstrap.install import _resolve_git_overlay_remote_url

            remote_url = _resolve_git_overlay_remote_url(target, manifest.get("remote_url"))
        result = install(
            target=target,
            remote_url=remote_url,
            remote_ref=remote_ref,
            mcp_servers=mcp_servers,
            with_codebase_graph=None,
            inherit_mcp_servers=mcp_servers is None,
            reset_overrides=reset_overrides,
            backup_overrides=backup_overrides,
            enforce_required_surfaces=enforce_required_surfaces,
            allow_member_skew=allow_member_skew,
            profile=profile,
            execution_mode=execution_mode,
            verify_mcp=False,  # verified once below, after coherence + adoption
            **locked_seam,
        )

    # ``install`` refreshes the uv-tool closure, but the launcher gives a repo
    # root .venv console precedence.  Never print update success while that
    # preferred executable still reports a different build.
    _assert_update_launcher_build_coherence(target)

    adopted = _adopt_redundant_surfaces(target) if adopt_redundant else []
    if adopted:
        # repair() rewrote the on-disk manifest (source flips); return the
        # post-adoption shape so callers and the CLI see the final state.
        # install()'s backup paths are transient (never persisted to disk),
        # so carry them over or the CLI's "override backup:" line vanishes.
        post_adoption = dict(_load_manifest(target))
        for transient_key in ("override_backup_path", "state_backup_path"):
            if transient_key in result:
                post_adoption[transient_key] = result[transient_key]
        result = post_adoption
    result["adopted_redundant"] = adopted
    _verify_updated_mcp(target, result, verify_mcp=verify_mcp, timeout_s=verify_mcp_timeout_s, strict=verify_mcp_strict)
    return result


def _verify_updated_mcp(
    target: Path,
    result: dict[str, object],
    *,
    verify_mcp: bool | None,
    timeout_s: float,
    strict: bool,
) -> None:
    """Live MCP boot verification of a completed ``update`` (OBS-08).

    Attaches ``result["mcp_health"]``. A failed report raises
    :class:`UpdateMcpVerificationError` under ``strict`` (the update stays on
    disk); otherwise the diagnostics go to stderr so the failure is never silent.
    """
    from workbay_bootstrap.mcp_sync import _verify_mcp_requested

    if not _verify_mcp_requested(verify_mcp):
        return
    from workbay_bootstrap.mcp_health import verify_installed_mcp_servers

    report = verify_installed_mcp_servers(target, timeout_s=timeout_s)
    result["mcp_health"] = report.as_dict()
    if report.ok:
        return
    if strict:
        raise UpdateMcpVerificationError(
            f"update applied on disk ({_update_source_label(result)}); post-update MCP server verification failed:\n"
            f"{report.format_diagnostics()}",
            report=report,
            manifest=result,
        )
    print(report.format_diagnostics(), file=sys.stderr)


def _update_source_label(result: Mapping[str, object]) -> str:
    """``source_kind=… ref=… sha=…`` of the applied update, from its ledger view.

    Names what is now on disk so a strict-verification exit ``1`` is never read
    as "nothing changed" (OBS-08). Fields absent from the ledger are omitted.
    """
    kind = str(result.get("source_kind") or "git_overlay")
    parts = [f"source_kind={kind}"]
    if kind == "package":
        fields = (("version", "package_version"), ("closure_ref", "gitonly_closure_ref"))
    else:
        fields = (("ref", "remote_ref"), ("sha", "remote_sha"))
    for label, key in fields:
        value = result.get(key)
        if isinstance(value, str) and value:
            parts.append(f"{label}={value[:12] if label == 'sha' else value}")
    return " ".join(parts)


# ---------------------------------------------------------------------------
# repair
# ---------------------------------------------------------------------------


def _backup_local_surface(target: Path, surface: str) -> Path:
    """Copy a local surface to ``.workbay/backup/<utc-ts>/<surface>``."""
    import shutil
    from datetime import datetime, timezone

    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = target / RUNTIME_ROOT_DIRNAME / "backup" / ts / surface
    dest.parent.mkdir(parents=True, exist_ok=True)
    src = target / surface
    if src.is_dir():
        shutil.copytree(src, dest)
    else:
        shutil.copy2(src, dest)
    return dest


def _restore_local_surface(backup: Path, local: Path) -> None:
    """Best-effort rollback: put the backed-up local copy back at ``local``.

    Used when adoption fails between deleting the local surface and finishing
    re-materialization, so a failed adoption never leaves the surface absent.
    """
    import shutil

    if local.is_symlink() or local.is_file():
        local.unlink()
    elif local.is_dir():
        shutil.rmtree(local)
    local.parent.mkdir(parents=True, exist_ok=True)
    if backup.is_dir():
        shutil.copytree(backup, local)
    else:
        shutil.copy2(backup, local)


def _rematerialize_carved_parent(
    target: Path, surface: str, payload: Path, *, is_package_source: bool
) -> list[dict[str, str]]:
    """Re-materialize an adopted carved surface in install's carved form.

    A whole-directory symlink/copy would re-expose the carve-excluded
    children, so the parent becomes a real directory whose non-excluded
    children are symlinked (git overlay) or copied (package source), exactly
    like :func:`workbay_bootstrap.install._materialize_surfaces` /
    ``_materialize_surfaces_copy``. Lifecycle-hoist children are copied as
    real files (the lifecycle pass owns them at install time and does not
    re-run under repair). Returns the per-child manifest entries that replace
    the adopted parent's ``source=local`` receipt entry.
    """
    import shutil

    from workbay_bootstrap.install import (
        _carved_surface_children,
        _lifecycle_hoist_children,
    )

    local = target / surface
    local.mkdir(parents=True, exist_ok=True)
    entries: list[dict[str, str]] = []
    for child in _carved_surface_children(surface, payload):
        dest = local / child.name
        if is_package_source:
            if child.is_dir():
                shutil.copytree(child, dest)
            else:
                shutil.copy2(child, dest)
        else:
            rel = os.path.relpath(child, dest.parent)
            dest.symlink_to(rel, target_is_directory=child.is_dir())
        entries.append({"path": f"{surface}/{child.name}", "source": "shared"})
    for child_name in sorted(_lifecycle_hoist_children(surface)):
        src = payload / child_name
        if not src.exists():
            continue
        dest = local / child_name
        if src.is_dir():
            shutil.copytree(src, dest)
        else:
            shutil.copy2(src, dest)
        entries.append({"path": f"{surface}/{child_name}", "source": "lifecycle"})
    return entries


def _disabled_embeddings_receipt_conflict(policy: EmbeddingPolicyRead) -> Finding | None:
    if policy.embeddings_mode == "disabled" and policy.embeddings_policy in {"preferred", "required"}:
        return {
            "kind": "embeddings_disabled_receipt_conflict",
            "path": BOOTSTRAP_MANIFEST_NAME,
            "severity": "warning",
            "message": (
                f"The disabled embeddings receipt conflicts with operator policy {policy.embeddings_policy!r}. "
                "Run `workbay install --with-embeddings` to enable embeddings explicitly."
            ),
        }
    return None


def _write_repair_embedding_env(target: Path, staged_env: str, policy: EmbeddingPolicyRead) -> None:
    """Merge verified artifact settings and current policy under the writer lock."""
    from workbay_protocol.embedding_policy import POLICY_REVISION_ENV_KEY

    from workbay_bootstrap.embedding_provision import (
        EMBEDDINGS_DISABLED_ENV_KEY,
        REINJECT_SEMANTIC_ENV_KEY,
        _atomic_write_embedding_env,
        _upsert_embedding_env_lines,
        embedding_env_path,
    )

    path = embedding_env_path(target)
    existing = path.read_text(encoding="utf-8") if path.is_file() else ""
    lines = existing.splitlines()
    for line in staged_env.splitlines():
        key, value = line.split("=", 1)
        lines = _upsert_embedding_env_lines(lines, key, value=value)
    if policy.status == "ok":
        # The caller has already ruled out artifact publication for an opt-out.
        lines = _upsert_embedding_env_lines(lines, EMBEDDINGS_DISABLED_ENV_KEY, value=None)
        lines = _upsert_embedding_env_lines(
            lines, REINJECT_SEMANTIC_ENV_KEY, value="0" if policy.reinjection_policy == "off" else "1"
        )
        lines = _upsert_embedding_env_lines(lines, POLICY_REVISION_ENV_KEY, value=str(policy.policy_revision))
    content = "\n".join(lines) + "\n"
    if content != existing:
        _atomic_write_embedding_env(path, content)


def _finish_repair(
    target: Path,
    *,
    no_embeddings: bool,
    repaired: list[Finding],
    skipped: list[Finding],
) -> dict[str, list[Finding]]:
    from workbay_bootstrap.embedding_provision import (
        EMBEDDING_ENV_REL,
        EmbeddingProvisionUnavailable,
        _bootstrap_writer_lock,
        _load_model_pin,
        _project_embedding_env_from_policy,
        _record_embedding_degrade,
        embeddings_disabled,
        embeddings_projection_disagreement,
        provision,
        render_embedding_env_content,
    )

    report = {"repaired": repaired, "skipped": skipped}
    policy, finding = _inspect_embeddings_projection(target)
    if policy is not None:
        finding = _disabled_embeddings_receipt_conflict(policy) or finding
    if policy is None or (finding is not None and finding["kind"] != _EMBEDDINGS_PROJECTION_DRIFT):
        if finding is not None:
            skipped.append(finding)
        return report
    if no_embeddings:
        if finding is not None:
            skipped.append({**finding, "message": "Projection repair skipped because --no-embeddings was passed."})
        return report

    try:
        staged_env = None
        if _repair_embeddings_mode(target, policy) != "disabled" and not embeddings_disabled():
            try:
                artifacts = provision()
                staged_env = render_embedding_env_content(artifacts, _load_model_pin())
            except EmbeddingProvisionUnavailable as exc:
                warning = f"embedding provision skipped: {exc}"
                _record_embedding_degrade(warning, worktree_root=target)
                print(warning, file=sys.stderr)
        if staged_env is None and finding is None:
            return report

        with _bootstrap_writer_lock(target):
            current, finding = _inspect_embeddings_projection(target)
            if current is not None:
                finding = _disabled_embeddings_receipt_conflict(current) or finding
            if current is None or (finding is not None and finding["kind"] != _EMBEDDINGS_PROJECTION_DRIFT):
                if finding is not None:
                    skipped.append(finding)
                return report
            if current.status != "manifest_missing":
                manifest = _load_manifest(target, check_schema=True)
                if manifest.get("embeddings_mode", "unspecified") != current.embeddings_mode:
                    raise EmbeddingPolicyError("Invalid embeddings mode in the current install receipt.")
            elif policy.status != "manifest_missing":
                raise EmbeddingPolicyError("The install receipt disappeared during repair.")
            if policy.status == "ok" and current.status != "ok":
                raise EmbeddingPolicyError("Persisted embeddings policy is no longer available.")

            if staged_env is not None:
                if _repair_embeddings_mode(target, current) == "disabled":
                    if finding is not None:
                        skipped.append({**finding, "message": "Embeddings were disabled during artifact staging."})
                    return report
                _write_repair_embedding_env(target, staged_env, current)
            elif finding is not None:
                _project_embedding_env_from_policy(target, current)
            else:
                return report

            if embeddings_projection_disagreement(target) is not None:
                raise EmbeddingPolicyError("Embedding projection still differs from persisted policy.")
            if finding is not None:
                repaired.append(finding)
    except (BootstrapManifestValidationError, OSError, ValueError) as exc:
        if finding is None:
            finding = {"kind": "embedding_artifact_repair_skipped", "path": EMBEDDING_ENV_REL.as_posix()}
        skipped.append({**finding, "message": f"Cannot repair the embeddings policy projection ({exc})."})
    return report


def _repair_agy_activation(
    target: Path,
    *,
    activation_source: Path,
    selfhost: bool = False,
    adoption_primary: Path | None = None,
) -> dict[str, str]:
    """Heal contract-backed activation and converge the receipt under one lock."""
    from workbay_bootstrap.adopt import _materialize_generated_with_local_agy, _primary_has_effective_agy
    from workbay_bootstrap.coherence import _validate_projection_ledger_size
    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock

    receipt = agy_activation_receipt()
    unchanged = {**receipt, "action": "unchanged"}
    no_contract = {**receipt, "action": "skipped_no_contract"}

    def read_rows(*, for_partial_write: bool = False) -> tuple[dict[str, object] | None, list[object], list[object]]:
        try:
            latest = _load_manifest(target, check_schema=True, for_partial_write=for_partial_write)
        except FileNotFoundError:
            if adoption_primary is None:
                raise
            # Adoption can start from a fresh worktree with an ignored ledger.
            return None, [], [receipt]
        rows = latest.get("configs", [])
        if not isinstance(rows, list):
            raise BootstrapManifestValidationError("invalid ledger configs")
        return latest, rows, _canonical_agy_activation_configs(rows)

    try:
        # Avoid a writer lock when the pointer and ledger already agree.
        _, configs, updated = read_rows()
        contract = plugin_activation_row(activation_source, "agy-cli")
        if updated == configs and not agy_plugin_surface_problems(target):
            return unchanged
        if contract is None:
            return no_contract

        with _bootstrap_writer_lock(target):
            latest, configs, updated = read_rows(for_partial_write=True)
            if plugin_activation_row(activation_source, "agy-cli") is None:
                return no_contract
            problems = agy_plugin_surface_problems(target)
            changed = updated != configs
            if not changed and not problems:
                return unchanged

            surfaces = latest.get("surfaces", []) if latest is not None else []
            if not isinstance(surfaces, list):
                raise BootstrapManifestValidationError("invalid ledger surfaces")
            _validate_projection_ledger_size(surfaces, updated)

            if problems:
                pointer_source = adoption_primary
                if adoption_primary is None and not selfhost and is_linked_worktree(target):
                    pointer_source = primary_overlay_root(target)
                    if _primary_has_effective_agy(pointer_source):
                        _materialize_generated_with_local_agy(target, pointer_source)
                activation = write_plugin_activation(
                    "agy-cli", target, clone=activation_source, agy_pointer_source=pointer_source
                )
                if activation["action"] != "applied":
                    return activation
            if changed and latest is not None:
                latest["configs"] = updated
                _persist_install_manifest_bytes(target, latest)
    except (OSError, ValueError, RuntimeError, yaml.YAMLError) as exc:
        return {**receipt, "action": "failed", "message": str(exc)}
    return receipt


def _repair_selfhost_agy_activation(target: Path, payload_root: Path) -> dict[str, str]:
    if (target / BOOTSTRAP_MANIFEST_NAME).is_file():
        return _repair_agy_activation(target, activation_source=payload_root, selfhost=True)
    return write_plugin_activation("agy-cli", target, clone=payload_root)


def _skipped_agy_repair(finding: Finding, activation: dict[str, str]) -> Finding:
    if activation["action"] == "failed":
        return {**finding, "message": activation["message"]}
    return {**finding, "detail": activation["action"]}


def _flip_execution_mode(
    target: Path,
    *,
    with_remote: bool,
    no_remote: bool,
) -> Finding:
    """Read-modify-write ledger ``execution_mode`` for repair --with/--no-remote.

    ``--with-remote`` resolves the host via :func:`resolve_remote_gate_host` and
    probes via :func:`probe_remote_gate`; on ok flips to ``remote_only``.
    ``--no-remote`` flips to ``local_ok`` with no probe. Raises
    :class:`RepairModeError` on probe failure.
    """
    from workbay_protocol.remote_probe import probe_remote_gate, resolve_remote_gate_host

    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock

    if with_remote and no_remote:
        raise RepairModeError("repair: --with-remote and --no-remote are mutually exclusive")
    if not with_remote and not no_remote:
        raise RepairModeError("repair: internal error — mode flip called without a flag")

    if with_remote:
        result = probe_remote_gate(resolve_remote_gate_host(target))
        if not result.ok:
            raise RepairModeError(f"repair --with-remote: remote gate probe failed ({result.state}): {result.detail}")
        new_mode = "remote_only"
    else:
        new_mode = "local_ok"

    with _bootstrap_writer_lock(target):
        manifest = _load_manifest(target, check_schema=True, for_partial_write=True)
        if new_mode == "remote_only":
            manifest["execution_mode"] = new_mode
        else:
            # Key absence encodes the default, matching install.
            manifest.pop("execution_mode", None)
        _persist_install_manifest_bytes(target, manifest)
    print(f"repair: execution_mode -> {new_mode}", file=sys.stdout)
    return {
        "kind": "execution_mode",
        "path": BOOTSTRAP_MANIFEST_NAME,
        "detail": f"execution_mode -> {new_mode}",
    }


def repair(
    *,
    target: Path,
    force_dirty: bool = False,
    no_embeddings: bool = False,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None = None,
    plugin_overrides: Path | None = None,
    adopt_stale_local: list[str] | None = None,
    replace_local: list[str] | None = None,
    materialize_managed: bool = False,
    with_remote: bool = False,
    no_remote: bool = False,
    skip_hook_adapter_drift: bool = False,
) -> dict[str, list[Finding]]:
    """Restore drifted overlay surfaces flagged by :func:`doctor`.

    For each surface flagged as ``surface_drift``:

    - If the path no longer exists or is a broken/foreign symlink, the
      canonical symlink into the clone is recreated.
    - If the path has been replaced by a real directory or file, the surface
      is **skipped** unless ``force_dirty=True`` (per regression guard rg-017
      "never silently force-remove dirty content"). With ``force_dirty=True``
      the dirty content is removed and the symlink reinstated.

    Config drift (``.mcp.json`` / ``.vscode/mcp.json`` /
    ``.codex/config.toml`` / ``.cursor/mcp.json``) is repaired by
    ``sync_mcp_configs`` using the recorded declaration or an explicit ``mcp_servers`` map. A typed
    refusal (``invalid_codex_config``, ``invalid_surface_path``, or any
    other ``_is_refusal`` action) is skipped, never repaired, and
    raises :class:`RepairMcpSyncRefusedError` so the CLI exits nonzero.

    ``adopt_stale_local`` (internal) opts specific surfaces into
    adoption: a surface doctor classified ``local_stale`` or
    ``local_redundant`` is backed up to ``.workbay/backup/<ts>/<surface>``,
    re-materialized as the managed surface (symlink for the git overlay
    source, copy for the package source), and its receipt entry flips back to
    ``source=shared``. Never automatic; ``local_override`` surfaces are
    excluded even when requested.

    ``replace_local`` explicitly opts ``local_incompatible`` surfaces into the
    same backup and re-materialization flow. ``local_unprobed`` surfaces are
    preserved because compatibility was not established. Compatible edits
    remain ``local_override`` and are never replaced.

    ``materialize_managed`` opts package-mode consumers into replacing dangling
    managed symlinks with payload copies. Local-precedence surfaces are never
    eligible.

    ``with_remote`` / ``no_remote`` flip the ledger ``execution_mode``
    (``remote_only`` / ``local_ok``) via read-modify-write; ``with_remote``
    probes the gate first and raises :class:`RepairModeError` on failure.

    ``skip_hook_adapter_drift`` (``workbay repair --hooks none``) leaves
    hook adapters untouched: drift findings are skipped instead of
    rewritten via ``_apply_merge_array_entry``.

    Returns a report dict ``{"repaired": [...], "skipped": [...]}`` whose
    entries reuse the :func:`doctor` finding shape.
    """
    import shutil

    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock
    from workbay_bootstrap.install import (
        _discover_plugin_override_root,
        _run_generator,
        _set_git_hooks_path,
        _write_plugin_pins,
    )
    from workbay_bootstrap.mcp_sync import (
        _format_refusal_detail,
        _is_refusal,
        sync_mcp_configs,
    )

    target = Path(target).resolve()

    try:
        _load_manifest(target, check_schema=True)
    except FileNotFoundError:
        # A fresh linked worktree can be repaired before it has a ledger.
        pass
    _migrate_legacy_manifest(target)

    mode_repairs: list[Finding] = []
    if with_remote or no_remote:
        mode_repairs.append(_flip_execution_mode(target, with_remote=with_remote, no_remote=no_remote))

    # Worktree short-circuit (M4): an unadopted linked worktree is repaired by
    # adopting the overlay from its primary, not by the surface-drift path below
    # (which would target the worktree's own absent clone). Runs before
    # _load_manifest, which would fail when the marker is gitignored.
    unadopted_primary = _unadopted_worktree_primary(target)
    if unadopted_primary is not None:
        from workbay_bootstrap.adopt import AgyMcpConfigRefusedError, adopt_worktree

        # force_dirty / mcp_servers / plugin_overrides are intentionally NOT
        # threaded here: adoption never force-removes local content (it honors
        # foreign-precedence), so the surface-drift force-overwrite path has no
        # analog for a bare unadopted worktree.
        def activate_agy(worktree: Path, clone: Path) -> dict[str, str]:
            return _repair_agy_activation(worktree, activation_source=clone, adoption_primary=unadopted_primary)

        finding = {"kind": "unadopted_worktree", "path": str(unadopted_primary)}
        try:
            # Repair never live-boots MCP servers mid-flight (OBS-08).
            adoption = adopt_worktree(
                target=target, primary=unadopted_primary, agy_activation=activate_agy, verify_mcp=False
            )
        except AgyMcpConfigRefusedError as exc:
            # A refused carrier (e.g. a symlinked ``.agents``) is a skipped
            # repair with its cause, never a crash or a silent success.
            finding["message"] = str(exc)
            return {"repaired": mode_repairs, "skipped": [finding]}
        if not adoption["ok"]:
            finding["message"] = str(adoption["reason"])
            return {"repaired": mode_repairs, "skipped": [finding]}
        return _finish_repair(
            target,
            no_embeddings=no_embeddings,
            repaired=[*mode_repairs, finding],
            skipped=[],
        )

    # implementation note: a self-host worktree (ships the payload, no clone) is healed by
    # emitting the surfaces locally via bootstrap-surfaces, not by the
    # surface-drift / clone path below (which would target the absent clone).
    # Keep the self-host path independent of clone repair and reconcile the
    # local receipt once agy is usable.
    if _is_selfhost_worktree(target):
        selfhost_repaired = list(mode_repairs)
        selfhost_skipped: list[Finding] = []
        missing = _selfhost_missing_surface_paths(target)
        if missing:
            from workbay_bootstrap.bootstrap_surfaces import bootstrap_surfaces

            finding = {"kind": "selfhost_worktree_missing_surfaces", "path": ", ".join(missing)}
            receipt = bootstrap_surfaces(target=target, agy_activation=_repair_selfhost_agy_activation)
            if receipt.get("ok"):
                selfhost_repaired.append(finding)
            else:
                steps = receipt.get("steps")
                if isinstance(steps, list):
                    error = next(
                        (step.get("error") for step in steps if isinstance(step, dict) and "error" in step), None
                    )
                    if isinstance(error, str):
                        finding["message"] = error
                selfhost_skipped.append(finding)
        elif (
            (target / BOOTSTRAP_MANIFEST_NAME).is_file()
            and (target / AGY_PLUGINS_POINTER_PATH).is_file()
            and (payload_root := self_host_payload_root(target)) is not None
        ):
            finding = {"kind": "agy_plugin_drift", "path": AGY_PLUGINS_POINTER_PATH.as_posix()}
            activation = _repair_selfhost_agy_activation(target, payload_root)
            if activation["action"] == "applied":
                selfhost_repaired.append(finding)
            elif activation["action"] != "unchanged":
                selfhost_skipped.append(_skipped_agy_repair(finding, activation))
        _repair_explicit_review_routing_projections(target, selfhost_repaired, selfhost_skipped)
        return _finish_repair(target, no_embeddings=no_embeddings, repaired=selfhost_repaired, skipped=selfhost_skipped)

    manifest = _load_manifest(target, check_schema=True)
    use_recorded_mcp = False
    if mcp_servers is None:
        try:
            mcp_servers = _preserved_mcp_servers(target, manifest, recover_missing=True)
        except _ManagedMcpSpecUnavailable as exc:
            raise RepairMcpSyncRefusedError({"repaired": mode_repairs, "skipped": [exc.finding()]}, str(exc)) from exc
        # Recheck inferred headers under the sync writer lock before applying.
        use_recorded_mcp = mcp_servers is not None
    if mcp_servers is None:
        mcp_servers = _mcp_servers_from_manifest(target, manifest)
    presync_repairs, presync_skips = _repair_failed_presync_install(
        target,
        manifest,
        mcp_servers,
        **_install_repair_options(_repair_failed_presync_install, no_embeddings=no_embeddings),
    )
    if presync_repairs:
        # The convergence re-run wrote a fresh manifest; everything below
        # (deferred-step retry, doctor, drift repair) must read it, not the
        # superseded abort snapshot.
        with _bootstrap_writer_lock(target):
            manifest = _load_manifest(target, for_partial_write=True)
            # A presync reinstall may have rebuilt the ledger. Reapply the
            # requested mode using the same key-absence convention as install.
            if mode_repairs:
                desired = "remote_only" if with_remote else "local_ok"
                if (manifest.get("execution_mode") or "local_ok") != desired:
                    if desired == "remote_only":
                        manifest["execution_mode"] = desired
                    else:
                        manifest.pop("execution_mode", None)
                    _persist_install_manifest_bytes(target, manifest)
    deferred_repairs, deferred_skips = _repair_deferred_install_steps(
        target,
        manifest,
        mcp_servers,
        **_install_repair_options(_repair_deferred_install_steps, no_embeddings=no_embeddings),
    )
    receipt_repairs = list(mode_repairs) + list(presync_repairs) + list(deferred_repairs)
    override_root = _discover_plugin_override_root(
        target,
        manifest=manifest,
        plugin_overrides=plugin_overrides,
    )
    findings = doctor(
        target=target,
        mcp_servers=mcp_servers,
        plugin_overrides=override_root,
    )
    repaired: list[Finding] = list(receipt_repairs)
    skipped: list[Finding] = list(presync_skips) + list(deferred_skips)

    if not findings:
        return _finish_repair(target, no_embeddings=no_embeddings, repaired=repaired, skipped=skipped)

    # implementation note: repair must resolve payload from the installed overlay root,
    # which is the worktree itself for source_kind=worktree (no managed clone)
    # and the package source root for source_kind=package.
    is_package_source = str(manifest.get("source_kind") or "git_overlay") == "package"
    is_worktree_source = str(manifest.get("source_kind") or "git_overlay") == "worktree"
    # For worktree the managed clone IS the worktree (mirrors doctor's clone
    # short-circuit), so the generator + managed-hook-adapter repair branches
    # below resolve from it instead of the nonexistent .workbay/remote.
    clone = target if is_worktree_source else target.joinpath(*CLONE_SUBDIR)
    overlay_source_root = _resolve_installed_overlay_root(target, manifest)

    config_drift_paths = dict.fromkeys(f["path"] for f in findings if f["kind"] == "config_drift")
    mcp_sync_report = None
    if config_drift_paths and mcp_servers:
        drifted_surfaces = [
            _MANAGED_SURFACE_BY_CONFIG_PATH[p] for p in config_drift_paths if p in _MANAGED_SURFACE_BY_CONFIG_PATH
        ]
        if drifted_surfaces:
            try:
                mcp_sync_report = sync_mcp_configs(
                    target,
                    None if use_recorded_mcp else mcp_servers,
                    surfaces=drifted_surfaces,
                    # Never live-boot mid-repair (OBS-08): the surface /
                    # generator / hook / agy repairs below have not run yet,
                    # and a boot failure here would be misreported as an
                    # mcp-sync refusal.
                    verify_mcp=False,
                )
            except _ManagedMcpSpecUnavailable as exc:
                skipped.append(exc.finding())
                raise RepairMcpSyncRefusedError({"repaired": repaired, "skipped": skipped}, str(exc)) from exc
    mcp_sync_by_path = {s.path: s for s in (mcp_sync_report.surfaces if mcp_sync_report is not None else ())}

    agy_findings: list[Finding] = []
    for finding in findings:
        kind = finding["kind"]
        path = finding["path"]

        if finding.get("severity") == "info":
            # Informational notes (local_override) are never repair-eligible:
            # consumer-authored content in a managed path is respected.
            continue

        if kind in {
            _EMBEDDINGS_PROJECTION_DRIFT,
            "embeddings_policy_unreadable",
            "embeddings_policy_projection_unreadable",
        }:
            # Finish handles these after the other repairs and provisioning.
            continue

        if kind == _EXPLICIT_REVIEW_PROJECTION_DRIFT:
            continue

        if kind == "agy_plugin_drift":
            agy_findings.append(finding)
            continue

        if kind == "local_unprobed":
            # A failed compatibility read cannot authorize destructive repair.
            skipped.append(finding)
            continue

        if kind in {"local_stale", "local_redundant", "local_incompatible"}:
            if kind == "local_incompatible":
                requested = replace_local
            else:
                requested = adopt_stale_local
            if not requested or path not in requested:
                # Adoption is strictly opt-in (internal).
                skipped.append(finding)
                continue
            from workbay_bootstrap.install import _resolve_in_clone

            source_root = overlay_source_root
            payload = _resolve_in_clone(source_root, path)
            local = target / path
            if payload == local or not payload.exists():
                skipped.append(finding)
                continue
            try:
                backup = _backup_local_surface(target, path)
            except OSError:
                skipped.append(finding)
                continue
            # Per-child entries for an adopted carved parent, else None
            # (plain surface: flip the existing entry in place).
            new_entries: list[dict[str, str]] | None = None
            try:
                if local.is_symlink() or local.is_file():
                    local.unlink()
                elif local.is_dir():
                    shutil.rmtree(local)
                local.parent.mkdir(parents=True, exist_ok=True)
                if path in SURFACE_CHILD_EXCLUSIONS:
                    # Carved surface: a whole-directory symlink/copy would
                    # re-expose the carve-excluded children; re-materialize
                    # in install's carved per-child form instead.
                    new_entries = _rematerialize_carved_parent(
                        target, path, payload, is_package_source=is_package_source
                    )
                elif is_package_source:
                    if payload.is_dir():
                        shutil.copytree(payload, local)
                    else:
                        shutil.copy2(payload, local)
                else:
                    rel = os.path.relpath(payload, local.parent)
                    local.symlink_to(rel, target_is_directory=payload.is_dir())
            except OSError:
                # Mid-re-materialization failure must not strand the surface
                # deleted: restore the backup we just took and report the
                # adoption as skipped instead of half-done.
                try:
                    _restore_local_surface(backup, local)
                except OSError:
                    pass  # backup itself remains under .workbay/backup/
                skipped.append(finding)
                continue
            with _bootstrap_writer_lock(target):
                latest = _load_manifest(target, for_partial_write=True)
                surfaces_list = latest.get("surfaces")
                if isinstance(surfaces_list, list):
                    if new_entries is None:
                        for entry in surfaces_list:
                            if isinstance(entry, dict) and entry.get("path") == path:
                                entry["source"] = "shared"
                    else:
                        # Replace a carved parent's local entry with its per-child rows.
                        surfaces_list[:] = [
                            entry
                            for entry in surfaces_list
                            if not (isinstance(entry, dict) and entry.get("path") == path)
                        ]
                        existing = {entry.get("path"): entry for entry in surfaces_list if isinstance(entry, dict)}
                        for new_entry in new_entries:
                            current = existing.get(new_entry["path"])
                            if current is not None:
                                current["source"] = new_entry["source"]
                            else:
                                surfaces_list.append(new_entry)
                    _persist_install_manifest_bytes(target, latest)
            repaired.append(finding)
            continue

        if kind == "managed_link_dangling":
            if not materialize_managed:
                skipped.append(finding)
                continue
            source = overlay_source_root / path
            if not source.exists():
                skipped.append(finding)
                continue
            local = target / path
            try:
                if local.is_symlink() or local.is_file():
                    local.unlink()
                elif local.is_dir():
                    shutil.rmtree(local)
                local.parent.mkdir(parents=True, exist_ok=True)
                if source.is_dir():
                    shutil.copytree(source, local)
                else:
                    shutil.copy2(source, local)
            except OSError:
                skipped.append(finding)
                continue
            repaired.append(finding)
            continue

        if kind == "surface_drift":
            from workbay_bootstrap.install import _resolve_in_clone

            if is_package_source:
                # Package source copies surfaces; the symlink-recreate below
                # does not apply. Preserve the pre-worktree skip behavior.
                skipped.append(finding)
                continue
            link = target / path
            remote_path = _resolve_in_clone(overlay_source_root, path)
            if not remote_path.exists():
                skipped.append(finding)
                continue

            if link.is_symlink() or not link.exists():
                # Broken/foreign symlink or missing entirely: safe to replace.
                if link.is_symlink():
                    link.unlink()
            elif link.is_dir() and any(link.iterdir()):
                if not force_dirty:
                    skipped.append(finding)
                    continue
                shutil.rmtree(link)
            elif link.is_dir():
                link.rmdir()
            else:
                if not force_dirty:
                    skipped.append(finding)
                    continue
                link.unlink()

            link.parent.mkdir(parents=True, exist_ok=True)
            rel = os.path.relpath(remote_path, link.parent)
            link.symlink_to(rel, target_is_directory=True)
            repaired.append(finding)
            continue

        if kind in {"generated_drift", "plugin_source_drift"}:
            # Re-run the generator once for the whole batch — it rewrites
            # every per-agent surface from the canonical source. Collapse
            # subsequent generated/source findings into the same repair op.
            if any(f["kind"] in {"generated_drift", "plugin_source_drift"} for f in repaired):
                repaired.append(finding)
                continue
            try:
                remote_sha = manifest.get("remote_sha")
                if not isinstance(remote_sha, str):
                    raise ValueError("install manifest missing remote_sha")
                with_codebase_graph = _installed_with_codebase_graph(manifest)
                _run_generator(target, clone, remote_sha, override_root, with_codebase_graph)
                _write_plugin_pins(target, override_root, clone=clone, include_agy_pin=False)
            except Exception:
                skipped.append(finding)
                continue
            repaired.append(finding)
            continue

        if kind in {"pin_target_drift", "codex_activation_drift"}:
            dest_rel = CODEX_CONFIG_PATH.as_posix()
            path_refusal = _codex_config_path_refusal(mcp_sync_by_path)
            if path == dest_rel and path_refusal is not None:
                # MCP already refused this destination (typically
                # invalid_surface_path). Do not run activation writers.
                stamped = dict(finding)
                stamped["detail"] = path_refusal
                skipped.append(stamped)
                continue
            if any(f["kind"] in {"pin_target_drift", "codex_activation_drift"} for f in repaired):
                repaired.append(finding)
                continue
            from workbay_bootstrap.mcp_sync import SurfacePathRefusalError

            try:
                replaced_keys: tuple[str, ...] = ()
                if path_refusal is None:
                    # Scalar activation roots raise inside ``_load_codex_config``
                    # (MCP-sync safety). Normalize + pin in memory, validate
                    # with that loader, then one atomic no-follow replace.
                    replaced_keys = _repair_codex_activation_atomic(target)
                _write_plugin_pins(
                    target,
                    override_root,
                    clone=clone,
                    include_codex_activation=False,
                    include_agy_pin=False,
                )
            except SurfacePathRefusalError:
                stamped = dict(finding)
                stamped["detail"] = "invalid_surface_path"
                skipped.append(stamped)
                continue
            except Exception:
                skipped.append(finding)
                continue
            stamped = dict(finding)
            if replaced_keys:
                stamped["message"] = "replaced invalid scalar roots: " + ", ".join(replaced_keys)
            repaired.append(stamped)
            continue

        if kind == "cursor_native_surface_drift":
            if any(f["kind"] == "cursor_native_surface_drift" for f in repaired):
                repaired.append(finding)
                continue
            from workbay_bootstrap.activation import write_plugin_activation
            from workbay_bootstrap.install import _materialize_cursor_plugin

            try:
                cursor_surfaces, _cursor_config = _materialize_cursor_plugin(target)
                if any(entry.get("source") == "local" for entry in cursor_surfaces):
                    skipped.append(finding)
                    continue
                # Activation reads the harness contract from the installed
                # source; package installs have no managed clone.
                activation = write_plugin_activation("cursor", target, clone=overlay_source_root)
                problems = cursor_native_surface_problems(target)
            except Exception:
                skipped.append(finding)
                continue
            action = activation.get("action", "failed")
            if problems or action != "applied":
                # Repaired means converged: report residual drift or a failed /
                # contract-less activation instead of claiming the repair.
                stamped = dict(finding)
                stamped["message"] = "; ".join(problems) if problems else "Cursor activation did not apply"
                stamped["detail"] = action
                skipped.append(stamped)
                continue
            repaired.append(finding)
            continue

        if kind in {"grok_activation_drift", "grok_plugin_drift"}:
            if any(f["kind"] in {"grok_activation_drift", "grok_plugin_drift"} for f in repaired):
                repaired.append(finding)
                continue
            from workbay_bootstrap.activation import (
                activate_grok_plugin,
                grok_dest_is_unmanaged_dir,
                materialize_grok_plugin_symlink,
            )
            from workbay_bootstrap.install import _materialize_grok_plugin

            try:
                dest = target / GROK_PLUGIN_DEST
                if kind == "grok_plugin_drift" or not dest.exists():
                    if is_linked_worktree(target):
                        _, grok_config = materialize_grok_plugin_symlink(target)
                        if grok_config.get("action") == "skipped_foreign_content":
                            # Local precedence honored: nothing changed, so
                            # claiming "repaired" would be a false success and
                            # doctor would re-report the same drift.
                            skipped.append(finding)
                            continue
                    elif grok_dest_is_unmanaged_dir(target):
                        # Primary-repo parity with the worktree path above:
                        # operator-owned content (real dir without the
                        # generated manifest) must not be rmtree'd by
                        # _materialize_grok_plugin. Honest skip.
                        skipped.append(finding)
                        continue
                    else:
                        _materialize_grok_plugin(target)
                activate_grok_plugin(target)
            except Exception:
                skipped.append(finding)
                continue
            repaired.append(finding)
            continue

        if kind == "config_drift":
            surface = mcp_sync_by_path.get(path)
            if surface is not None and _is_refusal(surface.action):
                stamped = dict(finding)
                stamped["detail"] = surface.action
                skipped.append(stamped)
            elif surface is not None and (
                surface.action in {"created", "merged"}
                or (mcp_sync_report is not None and not mcp_sync_report.exit_code)
            ):
                repaired.append(finding)
            else:
                skipped.append(finding)
            continue

        if kind == "hook_adapter_drift":
            if skip_hook_adapter_drift:
                # The skip reason replaces doctor's remediation, which offers
                # the very `--hooks none` run that produced this skip.
                stamped = dict(finding)
                stamped.pop("message", None)
                stamped["detail"] = HOOK_ADAPTER_DRIFT_NONE_SKIP_DETAIL
                skipped.append(stamped)
                continue
            # Re-apply the manifest-declared managed entries for this path —
            # every managed family that patches it (e.g. compact-session Stop
            # AND reinject-context SessionStart can share .claude/settings.json).
            # The walker's merge is idempotent and preserves unrelated user
            # entries, so restoring drifted managed adapters is safe without
            # force_dirty. Never-opted-in adapters on the same path are NOT
            # applied (repair must not install an uninvited family).
            from workbay_bootstrap.install import _apply_merge_array_entry

            path_adapters = [
                adapter for _hook_id, tgt, adapter in _managed_hook_adapters(clone, manifest) if tgt == path
            ]
            if not path_adapters:
                skipped.append(finding)
                continue
            try:
                for adapter in path_adapters:
                    _apply_merge_array_entry(adapter, target=target)
            except Exception:
                skipped.append(finding)
                continue
            repaired.append(finding)
            continue

        # missing_clone / missing_manifest are out of scope here — caller
        # should run install/update instead. Surface as skipped.
        skipped.append(finding)

    # Generator repair can add an effective agy tree. Its matching pointer and
    # receipt go through the same locked validation as an ordinary agy repair.
    if not agy_findings and any(f["kind"] in {"generated_drift", "plugin_source_drift"} for f in repaired):
        agy_findings = _doctor_agy_plugin_surface(target, manifest)
    if agy_findings:
        activation = _repair_agy_activation(target, activation_source=overlay_source_root)
        if activation["action"] in ("applied", "unchanged"):
            repaired.extend(agy_findings)
        else:
            skipped.extend(_skipped_agy_repair(finding, activation) for finding in agy_findings)

    # Activation repair can refresh the linked worktree's effective AGY tree.
    _repair_explicit_review_routing_projections(target, repaired, skipped, initial_findings=findings)

    # Refresh git hooks path defensively when we touched anything.
    if repaired and (target / ".git").exists():
        try:
            _set_git_hooks_path(target)
        except Exception:
            pass

    result = _finish_repair(target, no_embeddings=no_embeddings, repaired=repaired, skipped=skipped)
    if mcp_sync_report is not None and mcp_sync_report.exit_code:
        raise RepairMcpSyncRefusedError(result, _format_refusal_detail(mcp_sync_report.surfaces))
    return result


def refresh_native_launchers(*, target: Path, check: bool = False) -> dict[str, object]:
    """Explicit finite launcher refresh, loaded only when selected by the CLI."""
    from .native_launcher_surfaces import refresh_native_launchers as refresh

    return refresh(target=target, check=check)
