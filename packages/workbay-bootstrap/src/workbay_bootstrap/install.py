"""Minimal install flow for the workbay-bootstrap CLI.

This slice implements four responsibilities:

1. Clone (or fast-forward) ``<remote_url>`` at ``<remote_ref>`` into
   ``<target>/.workbay/remote/``.
2. Symlink the six known shared overlay surfaces from the clone into the
   consumer repo, preserving any pre-existing real local directory at the
   same path (overlay precedence: local wins per surface).
3. When ``mcp_servers`` is provided, configure the three consumer-tool
   surfaces — ``.mcp.json`` (Claude Code), ``.vscode/mcp.json`` (VS Code),
   and ``.codex/config.toml`` (Codex CLI) — by deep-merging or
   tomlkit-replacing only the managed entries while preserving everything
   else the user had configured.
4. When ``<target>`` is a git repo, point ``core.hooksPath`` at the
   materialized ``scripts/hooks/git`` directory so git resolves shared
   hooks by name (``post-checkout``, ``pre-commit``, ``pre-push`` …).
   The parent ``scripts/hooks/`` symlink ships Python helpers and other
   non-git-hook files; setting ``core.hooksPath`` there makes git
    silently resolve nothing; the bootstrap-managed git hook directory is the
    only valid hooksPath target.
5. Write ``<target>/.workbay-bootstrap.json`` describing the resolved remote,
   the materialized surfaces, and the configs that were touched. Older
   installs wrote ``.workbay-overlay.json``; the legacy file is migrated
   in-place on first run when present.

The ``doctor`` / ``repair`` / ``update`` / ``status`` subcommands are
implemented in adjacent modules and are deliberately out of scope here.
"""

from __future__ import annotations

import ast
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tomllib
import warnings
from collections.abc import Callable, Iterable, Iterator, MutableMapping, Sequence
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from importlib import metadata as importlib_metadata
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Mapping, TypedDict, cast
from urllib.parse import parse_qsl, unquote, urlsplit

import tomlkit
from workbay_protocol import (
    BOOTSTRAP_MANIFEST_NAME,
    LEGACY_AGENTIC_OVERLAY_MANIFEST_NAME,
    LEGACY_WORKBAY_OVERLAY_MANIFEST_NAME,
    MANIFEST_NAME_PRECEDENCE,
    REPO_HTTPS_URL,
    RULES_DIR,
    RUNTIME_ROOT_DIRNAME,
)
from workbay_protocol.bootstrap_ledger_view import InvalidHostReceipt, load_ledger_view
from workbay_system.review_surface_ownership import (
    Conflict as ReviewSurfaceConflict,
)
from workbay_system.review_surface_ownership import (
    Unknown as ReviewSurfaceUnknown,
)
from workbay_system.review_surface_ownership import (
    _payload_identical as _payload_identical,
)
from workbay_system.review_surface_ownership import (
    classify as classify_review_surfaces,
)
from workbay_system.review_surface_ownership import (
    read_recorded_paths as read_review_surface_receipt,
)

from workbay_bootstrap._mcp_pins import (
    DEFAULT_MCP_SERVERS as DEFAULT_MCP_SERVERS,
)
from workbay_bootstrap._mcp_pins import (
    MCP_REGISTRATION as MCP_REGISTRATION,
)
from workbay_bootstrap.surfaces import (
    overlay_clone_homes,
    path_resolves_under,
    surfaces_for_kind,
)

if TYPE_CHECKING:
    from workbay_bootstrap.mcp_sync import _McpOwnership, _PinnedRoot

# Manifest-name constants + precedence are the single source of truth in
# workbay_protocol.paths (shared with mcp-workbay-handoff's state_init). They are
# re-exported here because many workbay_bootstrap modules import them from
# install.py (install_receipt, mcp_sync, worktree, coherence, subcommands, ...).
LEGACY_AGENTIC_OVERLAY_REMEDIATION = (
    "legacy agentic-system overlay detected at {target} ({reason}); "
    "remove legacy .agentic* artifacts and re-run workbay-bootstrap install — "
    f"see {REPO_HTTPS_URL}/blob/main/docs/CONSUMER.md"
)
# Deprecated alias kept for downstream code importing the old name. Points
# at the canonical (new) filename, NOT the legacy file. Reading legacy
# installs goes through _migrate_legacy_manifest below.
OVERLAY_MANIFEST_NAME = BOOTSTRAP_MANIFEST_NAME
SCHEMA_VERSION = 2
_MCP_SERVER_SPECS_KEY = "mcp_server_specs"
CLONE_SUBDIR = (RUNTIME_ROOT_DIRNAME, "remote")
# Sole derivation of the clone subpath as a posix relpath (``.workbay/remote``).
# Single-sourced from CLONE_SUBDIR so a runtime-root rename is a one-line codemod;
# re-exported here (next to CLONE_SUBDIR) so coherence.py and subcommands.py share
# one derivation site instead of each hardcoding the literal.
CLONE_RELPATH = "/".join(CLONE_SUBDIR)

# Legacy plan and receipt callers use "local_ok" for an implicit default.
_EXPLICIT_LOCAL_OK = "explicit_local_ok"


def _build_install_manifest(
    *,
    remote_url: str | None = None,
    remote_ref: str | None = None,
    remote_sha: str | None = None,
    source_kind: str = "git_overlay",
    package_version: str | None = None,
    stack_distribution: str | None = None,
    stack_version: str | None = None,
    stack_members: dict[str, str] | None = None,
    stack_source: StackSource | None = None,
    profile: str,
    surfaces: list[dict[str, str]],
    configs: list[dict[str, str]],
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
    plugin_overrides_path: str | None,
    execution_mode: str = "local_ok",
    embeddings_mode: str = "unspecified",
) -> dict[str, object]:
    """Build the full install ledger view.

    ``mcp_servers`` is the mapping that ``install()`` actually used to
    write the harness config surfaces. Persisting the sorted key list as
    ``manifest["mcp_servers"]`` gives ``sync_mcp_configs(prune_removed_managed=True)``
    an authoritative previously-managed provenance: any name in this
    list that disappears from the new managed set is a removal that
    sync may prune from the surface files; everything else is treated
    as third-party and left untouched.

    Omitted policy choices are inherited by the writer under the ledger lock.
    """
    manifest: dict[str, object] = {"schema_version": SCHEMA_VERSION}
    if source_kind == "package":
        manifest["source_kind"] = "package"
        manifest["package_version"] = package_version
        manifest["gitonly_closure_url"] = remote_url
        manifest["gitonly_closure_ref"] = remote_ref
        # Stack provenance (implementation note): recorded only when the workbay
        # anchor is installed; legacy consumers keep the pre-stack shape.
        if stack_distribution is not None:
            manifest["stack_distribution"] = stack_distribution
            manifest["stack_version"] = stack_version
            manifest["stack_members"] = stack_members or {}
            # Source provenance (REQUEST 2026-08-23): which ref/SHA the stack
            # packages were resolved from, so "is this really vX.Y.Z?" is
            # answerable from the ledger alone. Omitted (None) keeps older
            # manifest shapes byte-identical.
            if stack_source is not None:
                manifest["stack_source"] = stack_source
    elif source_kind == "worktree":
        manifest["source_kind"] = "worktree"
        manifest["remote_sha"] = remote_sha
    else:
        # git_overlay output stays byte-identical to pre-internal:
        # source_kind is omitted (BootstrapManifest defaults it) so existing
        # manifests and tests are unaffected.
        manifest["remote_url"] = remote_url
        manifest["remote_ref"] = remote_ref
        manifest["remote_sha"] = remote_sha
    manifest["profile"] = profile
    manifest["surfaces"] = surfaces
    manifest["configs"] = configs
    manifest["mcp_servers"] = sorted(mcp_servers) if mcp_servers else []
    if mcp_servers:
        from workbay_bootstrap.mcp_sync import _MCP_OWNERSHIP_KEY, _snapshot_mcp_env

        manifest[_MCP_SERVER_SPECS_KEY] = _snapshot_mcp_launch_specs(mcp_servers)
        manifest[_MCP_OWNERSHIP_KEY] = {"surfaces": {}, "env_specs": _snapshot_mcp_env(mcp_servers)}
    if plugin_overrides_path is not None:
        manifest["plugin_overrides_path"] = plugin_overrides_path
    if execution_mode == "remote_only":
        manifest["execution_mode"] = "remote_only"
    elif execution_mode == _EXPLICIT_LOCAL_OK:
        manifest["execution_mode"] = "local_ok"
    if embeddings_mode != "unspecified":
        manifest["embeddings_mode"] = embeddings_mode
    return manifest


_RUN_LOCAL_CONFIG_ACTIONS = frozenset({"already_present", "unchanged"})


def _stabilize_ledger_config_actions(target: Path, configs: list[dict[str, str]]) -> list[dict[str, str]]:
    """Keep the last material config action across a no-op reinstall."""
    existing = _read_manifest_for_install(target)
    if existing is None:
        return configs
    prior_actions: dict[str, str] = {}
    for entry in existing.get("configs") or []:
        if not isinstance(entry, dict):
            continue
        entry_path = entry.get("path")
        action = entry.get("action")
        if isinstance(entry_path, str) and isinstance(action, str) and action != "managed":
            prior_actions[entry_path] = action
    if not prior_actions:
        return configs
    stabilized: list[dict[str, str]] = []
    for entry in configs:
        entry_path = entry.get("path")
        action = entry.get("action")
        if entry_path in prior_actions and action in _RUN_LOCAL_CONFIG_ACTIONS and prior_actions[entry_path] != action:
            stabilized.append({**entry, "action": prior_actions[entry_path]})
        else:
            stabilized.append(entry)
    return stabilized


_MANIFEST_REBUILT_KEYS = frozenset(
    {
        "schema_version",
        "source_kind",
        "remote_url",
        "remote_ref",
        "remote_sha",
        "package_version",
        "gitonly_closure_url",
        "gitonly_closure_ref",
        "stack_distribution",
        "stack_version",
        "stack_members",
        "stack_source",
        "profile",
        "surfaces",
        "configs",
        "mcp_servers",
        _MCP_SERVER_SPECS_KEY,
        "plugin_overrides_path",
        "offline_latch",
    }
)
_EMBEDDINGS_OPERATOR_POLICY_KEY = "embeddings_operator_policy"
_EMBEDDINGS_INFERENCE_RECEIPT_KEY = "embeddings_inference_receipt"
_LEDGER_POLICY_MODES = {
    "execution_mode": ("local_ok", "remote_only"),
    "embeddings_mode": ("unspecified", "verified", "disabled"),
}
LEDGER_POLICY_KEYS = _LEDGER_POLICY_MODES.keys() | {
    _EMBEDDINGS_OPERATOR_POLICY_KEY,
    "remote_exec_mode",
    "codemap_mode",
}


def _read_manifest_for_install(
    target: Path, *, manifest_name: str = BOOTSTRAP_MANIFEST_NAME
) -> dict[str, Any] | None:
    """Recover declarations when an install can replace a broken receipt."""
    path = target / manifest_name
    if not path.is_file():
        return None
    try:
        return load_ledger_view(target, manifest_name=manifest_name)
    except InvalidHostReceipt:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        return payload if isinstance(payload, dict) else None
    except (OSError, ValueError):
        return None


def _validate_embeddings_operator_policy(value: object) -> object:
    """Shape-validate a persisted operator policy; refuse rather than drop it."""
    try:
        from workbay_protocol.bootstrap import EmbeddingsOperatorPolicy
    except ImportError:
        if not isinstance(value, dict):
            raise BootstrapManifestValidationError(
                f"refusing to write {BOOTSTRAP_MANIFEST_NAME}: {_EMBEDDINGS_OPERATOR_POLICY_KEY} must be an object"
            )
        return value
    try:
        EmbeddingsOperatorPolicy.model_validate(value)
    except Exception as exc:  # noqa: BLE001
        raise BootstrapManifestValidationError(
            f"refusing to write {BOOTSTRAP_MANIFEST_NAME}: {_EMBEDDINGS_OPERATOR_POLICY_KEY} is invalid: {exc}"
        ) from exc
    return value


def _validate_embeddings_inference_receipt(value: object) -> object:
    """Shape-validate a persisted inference receipt; refuse rather than drop it."""
    try:
        from workbay_protocol.bootstrap import EmbeddingsInferenceReceipt
    except ImportError:
        if not isinstance(value, dict):
            raise BootstrapManifestValidationError(
                f"refusing to write {BOOTSTRAP_MANIFEST_NAME}: {_EMBEDDINGS_INFERENCE_RECEIPT_KEY} must be an object"
            )
        return value
    try:
        EmbeddingsInferenceReceipt.model_validate(value)
    except Exception as exc:  # noqa: BLE001
        raise BootstrapManifestValidationError(
            f"refusing to write {BOOTSTRAP_MANIFEST_NAME}: {_EMBEDDINGS_INFERENCE_RECEIPT_KEY} is invalid: {exc}"
        ) from exc
    return value


def _monotonic_policy_revision(existing: object, incoming: object) -> None:
    """Keep ``policy_revision`` from moving backwards across a rewrite."""
    if not isinstance(existing, dict) or not isinstance(incoming, dict):
        return
    old_rev = existing.get("policy_revision")
    new_rev = incoming.get("policy_revision")
    if isinstance(old_rev, int) and (not isinstance(new_rev, int) or new_rev < old_rev):
        incoming["policy_revision"] = old_rev


def _preserve_existing_manifest_keys(
    target: Path,
    manifest: dict[str, object],
    *,
    installed_gitonly_mcp_tools: object = None,
    selected_harnesses: tuple[str, ...] | None = None,
) -> None:
    """Carry operator policy, inference receipt, and unknown ledger keys forward.

    ``_build_install_manifest`` rebuilds a known key set and historically
    dropped ``embeddings_operator_policy`` / ``embeddings_inference_receipt``
    plus any extra top-level keys. Reinstall and update must not clobber an
    explicit operator opt-out (NW-0227-01R2RV-001). The same merge carries
    forward MCP ownership published by the config writers.
    """
    if isinstance(specs := manifest.get(_MCP_SERVER_SPECS_KEY), dict):
        manifest[_MCP_SERVER_SPECS_KEY] = _canonicalize_managed_servers(target, specs, harness="claude")
    existing = _read_manifest_for_install(target)
    if existing is None:
        return

    from workbay_bootstrap.mcp_sync import _MCP_OWNERSHIP_KEY

    if _MCP_OWNERSHIP_KEY in manifest:
        recorded = existing.get(_MCP_OWNERSHIP_KEY)
        if isinstance(recorded, dict):
            # Keep surface ownership from the config writers, including the
            # journal for any interrupted publish. The plan declares the env
            # even when presync failed before publishing the first surface.
            manifest[_MCP_OWNERSHIP_KEY] = {
                **recorded,
                "env_specs": manifest[_MCP_OWNERSHIP_KEY]["env_specs"],
            }

    prior_ref = existing.get("gitonly_closure_ref")
    if (
        manifest.get("source_kind") == "package"
        and manifest.get("gitonly_closure_ref") is None
        and isinstance(prior_ref, str)
        and prior_ref
    ):
        steps = manifest.get("install_steps")
        incomplete = isinstance(steps, list) and any(
            isinstance(step, dict)
            and (
                (step.get("step") == "gitonly_mcp_tools" and step.get("status") in {"failed", "deferred"})
                or (step.get("status") == "failed" and step.get("criticality") == "abort")
            )
            for step in steps
        )
        if installed_gitonly_mcp_tools:
            warnings.warn(
                f"Dropping prior gitonly_closure_url={existing.get('gitonly_closure_url')!r} "
                f"gitonly_closure_ref={prior_ref!r}: this run installed MCP tools without a shared git pin.",
                UserWarning,
                stacklevel=2,
            )
        elif not incomplete:
            # No tools were installed this run, so the prior pin still
            # describes them. Failed/deferred runs retain base abort semantics.
            manifest["gitonly_closure_ref"] = prior_ref
            if manifest.get("gitonly_closure_url") is None:
                manifest["gitonly_closure_url"] = existing.get("gitonly_closure_url")
            warnings.warn(
                "This run installed no MCP tools; carrying forward "
                f"gitonly_closure_url={manifest.get('gitonly_closure_url')!r} "
                f"gitonly_closure_ref={prior_ref!r} for the unchanged tools.",
                UserWarning,
                stacklevel=2,
            )

    existing_policy = existing.get(_EMBEDDINGS_OPERATOR_POLICY_KEY)
    if existing_policy is not None:
        validated_policy = _validate_embeddings_operator_policy(existing_policy)
        if _EMBEDDINGS_OPERATOR_POLICY_KEY not in manifest:
            manifest[_EMBEDDINGS_OPERATOR_POLICY_KEY] = validated_policy
        else:
            _monotonic_policy_revision(validated_policy, manifest[_EMBEDDINGS_OPERATOR_POLICY_KEY])

    existing_receipt = existing.get(_EMBEDDINGS_INFERENCE_RECEIPT_KEY)
    if existing_receipt is not None and _EMBEDDINGS_INFERENCE_RECEIPT_KEY not in manifest:
        manifest[_EMBEDDINGS_INFERENCE_RECEIPT_KEY] = _validate_embeddings_inference_receipt(existing_receipt)

    # Reap retired overlays before retained-harness accounting: a reaped path is never recorded as retained.
    _prune_retired_overlay_artifacts(target, existing, _projected_row_paths(manifest))
    if selected_harnesses is not None:
        _record_retained_unselected(target, existing, manifest, selected_harnesses)

    for key, value in existing.items():
        if key in manifest or key in _MANIFEST_REBUILT_KEYS:
            continue
        if key in {_EMBEDDINGS_OPERATOR_POLICY_KEY, _EMBEDDINGS_INFERENCE_RECEIPT_KEY}:
            continue
        if key in _LEDGER_POLICY_MODES and value not in _LEDGER_POLICY_MODES[key]:
            continue  # Keep the reader's fallback for invalid legacy modes.
        manifest[key] = value


_CODEMAP_MODE_KEY = "codemap_mode"
_CODEMAP_MODE_DEFAULT = "available"


def _default_codemap_mode(manifest: dict[str, object]) -> None:
    """Fill ``codemap_mode`` with advisory ``available`` when none is explicit.

    Absent and JSON null are not operator choices; the closed codemap-first
    hook maps those to ``policy_missing`` / ``broken_enforcement``. An
    explicit value — valid or invalid — is left untouched so reinstall and
    update cannot clobber ``off``/``enforced`` or silently rewrite a corrupt
    ledger that the reader already reports as ``invalid_value``.
    """
    if manifest.get(_CODEMAP_MODE_KEY) is None:
        manifest[_CODEMAP_MODE_KEY] = _CODEMAP_MODE_DEFAULT


def _default_remote_exec_mode(manifest: dict[str, object]) -> None:
    if "remote_exec_mode" not in manifest:
        from workbay_protocol.bootstrap import DETACHED_CONTROL_PLANE_BACKENDS

        manifest["remote_exec_mode"] = {
            "default": "attached",
            "per_backend": {backend: "detached" for backend in sorted(DETACHED_CONTROL_PLANE_BACKENDS)},
        }


def _persist_install_manifest_bytes(target: Path, manifest: dict[str, object]) -> None:
    from workbay_bootstrap.ledger_host_facts import write_install_manifest

    write_install_manifest(target, manifest)


def _record_installed_gitonly_closure_pin(manifest: dict[str, object], installed_gitonly_mcp_tools: object) -> None:
    """Ground a package ledger in this run's installed tool rows, before merge.

    Explicit operator pins win. Without one, git-only MCP install receipts
    carry the exact git specs selected from the front-door receipt. Derive
    the closure fields from those rows, never from a later ambient receipt
    or from tool rows inherited from the previous manifest.
    """
    from workbay_bootstrap.gitonly_closure import GITONLY_MCP_PACKAGES, git_pin_from_member_specs

    if manifest.get("source_kind") != "package" or manifest.get("gitonly_closure_ref") is not None:
        return
    # The manifest can be a reloaded abort snapshot containing prior rows.
    # Only the tool result passed by this run's executor proves an install.
    rows = installed_gitonly_mcp_tools
    if not isinstance(rows, list) or not rows:
        return
    manifest["gitonly_closure_url"] = None
    manifest["gitonly_closure_ref"] = None
    specs: dict[str, str] = {}
    for row in rows:
        if not isinstance(row, dict):
            return
        name, spec = row.get("name"), row.get("from_spec")
        if not isinstance(name, str) or not isinstance(spec, str):
            return
        specs[name] = spec
    if not all(member in specs for member in GITONLY_MCP_PACKAGES):
        return
    pin = git_pin_from_member_specs(specs)
    if pin is not None:
        manifest["gitonly_closure_url"], manifest["gitonly_closure_ref"] = pin


@contextmanager
def _lock_install_writer(target: Path) -> Iterator[None]:
    """Take the consumer directory lock before the bootstrap writer lock."""
    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock
    from workbay_bootstrap.mcp_sync import _lock_mcp_configs, _pin_consumer_root

    with (
        _pin_consumer_root(target) as pinned,
        _lock_mcp_configs(pinned),
        _bootstrap_writer_lock(target, locked_root_fd=pinned.fd),
    ):
        yield


def _write_install_manifest(
    target: Path,
    manifest: dict[str, object],
    *,
    uv_tools_root: Path | None = None,
    installed_gitonly_mcp_tools: object = None,
) -> None:
    """Persist a success manifest or an intentionally incomplete abort snapshot."""
    with _lock_install_writer(target):
        _record_installed_gitonly_closure_pin(manifest, installed_gitonly_mcp_tools)
        _preserve_existing_manifest_keys(target, manifest, installed_gitonly_mcp_tools=installed_gitonly_mcp_tools)
        _default_codemap_mode(manifest)
        _default_remote_exec_mode(manifest)
        _record_consumer_venv_closure_skew(target, manifest, uv_tools_root=uv_tools_root)
        _persist_install_manifest_bytes(target, manifest)


def _finalize_install_manifest(
    target: Path,
    manifest: dict[str, object],
    *,
    override_backup_path: str | None = None,
    state_backup_path: str | None = None,
    allow_member_skew: bool = False,
    version_lookup: Any | None = None,
    uv_tools_root: Path | None = None,
    installed_gitonly_mcp_tools: object = None,
    selected_harnesses: tuple[str, ...] | None = None,
) -> dict[str, object]:
    """Validate the manifest against the protocol shape, write it, and return
    the install result. Shared by the git-overlay and package install paths.

    When workbay-protocol is not installed (partial migrations), validation
    is skipped — the manifest contract is best-effort until the protocol is
    mandatory.
    """
    with _lock_install_writer(target):
        _record_installed_gitonly_closure_pin(manifest, installed_gitonly_mcp_tools)
        _preserve_existing_manifest_keys(
            target,
            manifest,
            installed_gitonly_mcp_tools=installed_gitonly_mcp_tools,
            selected_harnesses=selected_harnesses,
        )
        _default_codemap_mode(manifest)
        _default_remote_exec_mode(manifest)
        _record_consumer_venv_closure_skew(target, manifest, uv_tools_root=uv_tools_root)
        # Write-side gate first so a bad ``stack_source`` is refused with the
        # field-level message (not a generic pydantic wrap) BEFORE the ledger is
        # written. The production caller passes ``_stack_source()``, which can
        # only emit legal values, but ``stack_source`` is a caller-supplied
        # parameter of ``_build_install_manifest`` -- so this is reachable (and
        # tested) that way. The return is stored so the narrowed ``StackSource``
        # is what actually gets serialized.
        if "stack_source" in manifest:
            manifest["stack_source"] = validate_stack_source(manifest["stack_source"])
        try:
            from workbay_protocol import BootstrapManifest  # type: ignore[import-not-found]

            BootstrapManifest.model_validate(manifest)
        except ImportError:
            pass
        except Exception as exc:  # noqa: BLE001
            raise BootstrapManifestValidationError(
                f"refusing to write {BOOTSTRAP_MANIFEST_NAME}: workbay_protocol.BootstrapManifest validation failed: {exc}"
            ) from exc

        _enforce_stack_member_convergence(
            manifest,
            allow_member_skew=allow_member_skew,
            version_lookup=version_lookup,
        )

        _persist_install_manifest_bytes(target, manifest)

    result = dict(manifest)
    if override_backup_path is not None:
        result["override_backup_path"] = override_backup_path
    if state_backup_path is not None:
        result["state_backup_path"] = state_backup_path
    return result


# In the workbay, the shared workbay-system surfaces live
# under packages/workbay-system/ rather than at the clone root. We probe this
# subdirectory first when resolving a surface in the clone, and fall back to
# the clone root for legacy/hoisted overlay layouts (and for the
# fake_remote_with_surfaces fixture used elsewhere in the test suite).
WORKBAY_SYSTEM_SUBDIR = "packages/workbay-system"

# implementation note S3: the shipped overlay payload moved under
# packages/workbay-system/workbay_system/payload/. Probe this co-located
# payload root FIRST when resolving a surface in the clone, keeping the pre-S3
# subdir and the clone root as fallbacks for already-installed / hoisted
# consumers (and the fake_remote_with_surfaces test fixture).
WORKBAY_SYSTEM_PAYLOAD_SUBDIR = "packages/workbay-system/workbay_system/payload"

# Shared overlay surfaces materialized as symlinks into ``.workbay/remote``.
# Per-agent surfaces (.claude/skills, .claude/commands, .github/prompts,
# .codex/skills) are no longer canonical in the overlay clone; they are
# generated artifacts produced by generate_agent_workflows.py during install.
# Only the truly shared surfaces remain symlinked here.
# Thin view over ``surfaces.SURFACE_PROVENANCE`` (implementation note).
SHARED_SURFACES: tuple[str, ...] = surfaces_for_kind("shared")

# internal Phase A: children of a SHARED_SURFACE that must be *absent*
# from the consumer tree. A whole-directory symlink exposes every child, so a
# surface that has any excluded child is materialized as a real directory with
# an individual symlink per non-excluded child instead — the named children
# simply never appear. The evals harness (config + runner + Make fragment) is
# private operational tooling excluded from the public consumer surface; its
# config (config/evals) was never shipped, so the runner and Make fragment
# that rode the whole-directory symlinks are carved out here to match.
SURFACE_CHILD_EXCLUSIONS: dict[str, frozenset[str]] = {
    "scripts/workbay": frozenset({"evals"}),
    "Makefile.d": frozenset({"evals.mk"}),
}

# Compiled-bytecode caches and OS cruft never materialize as per-child surface
# symlinks. Before implementation note no carved surface shipped a Python module, so a
# ``__pycache__`` child could not arise; the check-all engine
# (``scripts/workbay/check_all_cache.py``) is the first, so a stale bytecode
# cache in a dirty source tree would otherwise be enumerated as a bogus
# per-child surface and leak into a consumer's install manifest. ``.DS_Store``
# is the same leak class on macOS (a Finder visit to a carved surface dir mints
# one). This denylist is folded into :func:`_excluded_carved_children`, the
# single exclusion source, so apply and the drift guard stay in agreement.
CARVED_CHILD_IGNORED_NAMES: frozenset[str] = frozenset({"__pycache__", ".DS_Store"})

# Per-agent surfaces written by the generator into the target as real
# directories (not symlinks). Bootstrap ensures these exist as real
# dirs before the generator runs; pre-existing symlinks pointing into
# .workbay/remote/ (left over from the legacy overlay model) are
# replaced. Recorded in the manifest with ``source: "generated"``.
#
# ``.claude/skills``, ``.codex/skills``, and ``.claude/commands`` were
# dropped when the generated plugin tree became canonical; it
# (``.workbay/generated/plugins/workbay-system/base/{claude,codex}/``)
# now owns the Claude/Codex SKILL.md surface and command discovery. The
# legacy generator path emits Copilot prompts and the codex-command-router
# from the manifest path; everything else flows through the plugin
# marketplace pin.
# Thin view over ``surfaces.SURFACE_PROVENANCE`` (implementation note).
GENERATED_SURFACES: tuple[str, ...] = surfaces_for_kind("generated")

from workbay_bootstrap.harnesses import (  # noqa: E402,F401,I001
    AGY_PLUGINS_POINTER_PATH,
    CLAUDE_MARKETPLACE_PATH,
    CLAUDE_SETTINGS_PATH,
    CODEX_CONFIG_PATH,
    CODEX_MARKETPLACE_PATH,
    GROK_PLUGIN_DEST,
    HARNESS_PLUGIN_DELIVERY,
    PLUGIN_DESCRIPTION,
    PLUGIN_GENERATED_ROOT,
    PLUGIN_MARKETPLACE_NAME,
    PLUGIN_NAME,
    PLUGIN_OWNER_NAME,
    PLUGIN_SELECTOR,
    _codex_activation_root,
    _file_has_bytes,
    agy_plugin_surface_problems,
    harness_materialized_surfaces as _harness_materialized_surfaces,
    materialize_cursor_plugin as _materialize_cursor_plugin,
    materialize_grok_plugin as _materialize_grok_plugin,
    plugin_tree_out as _plugin_tree_out,
    relative_plugin_tree_path as _relative_plugin_tree_path,
    resolve_in_clone,
    write_agy_plugins_pointer,
    write_codex_plugin_activation_config as _write_codex_plugin_activation_config,
    write_plugin_activation,
    write_plugin_pins as _write_plugin_pins,
)

PLUGIN_OVERRIDE_ROOT: tuple[str, ...] = ("workbay-overrides", PLUGIN_NAME)
PLUGIN_OVERRIDE_MANIFEST = "overrides.yaml"
PLUGIN_OVERRIDE_LOCK = "overrides.lock.json"


# Path to the generator script inside the cloned overlay.
GENERATOR_SCRIPT = "scripts/generate_agent_workflows.py"
GENERATOR_MANIFEST = "config/agent-workflows/portable_commands.json"
GENERATOR_SKILLS_SOURCE = "skills"
# Thin view over ``surfaces.SURFACE_PROVENANCE`` (implementation note).
GENERATOR_LEDGER_SURFACES: tuple[str, ...] = surfaces_for_kind("generator_input")

# Lifecycle profile: hoist the lifecycle Make fragment and the Python runner
# package into the consumer overlay.
# Source paths are resolved through ``_resolve_in_clone`` so they pick
# up the ``packages/workbay-system/`` prefix in the monorepo layout and
# fall back to a flat layout for hoisted fixture remotes. Destination
# paths are flat under the consumer root because the runner/Makefile
# fragment must be reachable from a vanilla consumer with no monorepo
# packaging knowledge.
LIFECYCLE_HOISTS: tuple[tuple[str, str], ...] = (
    ("Makefile.d/lifecycle.mk", "Makefile.d/lifecycle.mk"),
    ("scripts/workbay_lifecycle", "scripts/workbay_lifecycle"),
    # implementation note: the one-shot consumer update surface ships with the
    # lifecycle profile too, so `make workbay-update` exists everywhere
    # the lifecycle targets do.
    ("Makefile.d/update.mk", "Makefile.d/update.mk"),
    ("scripts/workbay/update.sh", "scripts/workbay/update.sh"),
)

# Retired consumer-overlay dirs from the PRE-rename lifecycle profile
# (internal). Before the namespace collapse, the lifecycle runner
# hoisted to ``scripts/workbay/lifecycle`` and the evals harness lived at
# ``scripts/workbay/evals`` — both real directories under ``scripts/workbay``
# that made ``workbay`` an importable package (``workbay.lifecycle`` /
# ``workbay.evals``). The rename hoists the runner to the top-level
# ``scripts/workbay_lifecycle`` instead. A copy/copytree refresh never removes
# the old trees, so an overlay upgrading from a pre-rename install would keep
# both — recreating the dual-occupant namespace collision this branch exists to
# eliminate. On every lifecycle-bearing (re)install these retired dirs are
# pruned so no overlay ever holds both. Only a real (non-symlink) directory is
# removed; sibling shims (``scripts/workbay/update.sh``, ``git-plan-cat.sh``)
# and any consumer-owned symlink are never touched.
RETIRED_LIFECYCLE_HOIST_DESTS: tuple[str, ...] = (
    "scripts/workbay/lifecycle",
    "scripts/workbay/evals",
)

# Sentinel block managed by ``_ensure_consumer_makefile_include`` so we
# can recognize and uninstall our edit without clobbering user content.
LIFECYCLE_INCLUDE_SENTINEL_BEGIN = "# >>> WORKBAY_BOOTSTRAP LIFECYCLE INCLUDE >>>"
LIFECYCLE_INCLUDE_SENTINEL_END = "# <<< WORKBAY_BOOTSTRAP LIFECYCLE INCLUDE <<<"
LEGACY_LIFECYCLE_INCLUDE_SENTINEL_BEGIN = "# >>> AGENTIC_BOOTSTRAP LIFECYCLE INCLUDE >>>"
# Historical sentinel pairs migrated in place to the current block (implementation note:
# an unrecognized old marker caused a duplicate append in the 2026-06-05
# consumer incident). Order: (begin, end).
LEGACY_LIFECYCLE_INCLUDE_SENTINELS: tuple[tuple[str, str], ...] = (
    (
        LEGACY_LIFECYCLE_INCLUDE_SENTINEL_BEGIN,
        "# <<< AGENTIC_BOOTSTRAP LIFECYCLE INCLUDE <<<",
    ),
    (
        "# >>> WORKBAY_LIFECYCLE_INCLUDE >>>",
        "# <<< WORKBAY_LIFECYCLE_INCLUDE <<<",
    ),
)
LIFECYCLE_INCLUDE_DIRECTIVE = "-include Makefile.d/*.mk"
LIFECYCLE_TARGET_NAMES = frozenset(
    {
        "task-start",
        "task-finish",
        "context",
        "slice-start",
        "slice-commit",
        "review-ready",
        "close-check",
        "handoff-close-check",
        "plan-review",
        "plan-analyze",
        "review-run",
        "handoff-review-run",
        "status",
        "tasks",
        "doctor",
        "project-events-replay",
        "tasks-gc",
        "format",
    }
)

# Profile contract. ``all`` is the default for both the library
# ``install()`` API and the CLI, so a no-argument ``workbay-bootstrap
# install`` materializes the full surface set out of the box. ``minimal``
# and ``lifecycle`` remain opt-in.
PROFILE_MINIMAL = "minimal"
PROFILE_LIFECYCLE = "lifecycle"
PROFILE_ALL = "all"
SUPPORTED_PROFILES: frozenset[str] = frozenset({PROFILE_MINIMAL, PROFILE_LIFECYCLE, PROFILE_ALL})

# Built-in managed-server map: ``DEFAULT_MCP_SERVERS`` (re-exported from
# the generated ``_mcp_pins`` module, imported at the top of this file).
# The two WorkBay MCP servers ship from this repo and are runnable via
# ``uvx``. Used when callers pass ``mcp_servers="default"`` or, in the
# CLI, when ``--mcp-servers`` is omitted and ``--no-mcp-servers`` is not
# set. Operators wanting a custom managed map keep providing a JSON file
# via ``--mcp-servers <path>``.
#
# implementation note: the map (and the per-harness MCP_REGISTRATION ownership
# table) is GENERATED from the canonical mcp_servers.yaml manifest into
# ``_mcp_pins.py`` by ``scripts/mcp_pins.py sync`` — edit the manifest,
# not that module; ``make mcp-pins-check`` gates drift.


# Distributed MCP servers use WorkBay-native identities
# (``workbay-handoff-mcp`` / ``workbay-orchestrator-mcp``) only. No legacy
# read-side compatibility is carried.
#
# NOTE (D1): the private, non-published MCP server keeps its private/non-distributed
# identity per implementation note §9-D and implementation note §0.5 D1; it is owned by a separate follow-up.


def _local_handoff_project_candidates() -> tuple[tuple[str, str], ...]:
    return (("packages/mcp-workbay-handoff", "mcp-workbay-handoff"),)


def _is_uvx_command(command: object) -> bool:
    """True when an MCP spec's command runs uvx, by bare name or by path
    (``/usr/local/bin/uvx``). Every uvx closure gate keys on this."""
    return isinstance(command, str) and Path(command).name == "uvx"


def _build_local_handoff_retry_cmd(target: Path, cmd: list[str]) -> list[str] | None:
    if not cmd:
        return None

    tail: list[str] | None = None
    use_from = False
    if _is_uvx_command(cmd[0]):
        use_from = len(cmd) >= 4 and cmd[1] == "--from"
        if use_from:
            package_ref = cmd[2]
            tail = cmd[3:]
        elif len(cmd) >= 2:
            package_ref = cmd[1]
            tail = cmd[2:]
        else:
            return None
        if not package_ref.startswith("mcp-workbay-handoff"):
            return None
    elif (
        len(cmd) >= 5
        and cmd[0] == _MCP_LAUNCH_WRAP_CMD
        and cmd[1] == "-c"
        and "mcp_launch.py" in cmd[2]
        and cmd[4].startswith("workbay-handoff")
    ):
        # cwd-independent ``sh -c '… mcp_launch.py … "$@"' sh <server> [args…]``:
        # ``sh`` is $0, the server id is $1 (cmd[4]), forwarded serve args follow.
        tail = cmd[5:]
    elif (
        len(cmd) >= 3
        and cmd[0] in ("python3", "python")
        and "mcp_launch.py" in cmd[1]
        and cmd[2].startswith("workbay-handoff")
    ):
        # Legacy cwd-relative shim form (installs predating the sh wrapper).
        tail = cmd[3:]
    else:
        return None

    from workbay_bootstrap.gitonly_closure import require_complete_gitonly_workspace

    clone = target.joinpath(*CLONE_SUBDIR)
    for relative_path, cli_name in _local_handoff_project_candidates():
        project = clone / relative_path
        if not (project / "pyproject.toml").is_file():
            continue
        # Only a complete clone workspace may serve the retry; raises the
        # typed refusal for a leaf-only or partial clone. There uv maps every
        # sibling through `[tool.uv.sources] { workspace = true }` to the
        # clone, so `--no-sources` (internal, needed only by
        # a leaf clone) is dropped rather than letting siblings fall back to
        # an index.
        require_complete_gitonly_workspace(project)
        base = ["uv", "run", "--project", str(project)]
        # The ``uvx --from <spec> <console> ...`` form already carries the
        # console name as ``tail[0]``; prepending ``cli_name`` would duplicate
        # it (bogus positional -> retry fails). The bare-uvx and shim forms put
        # only trailing args in ``tail``, so they still need ``cli_name``.
        if use_from:
            return [*base, *(tail or [])]
        return [*base, cli_name, *(tail or [])]

    return None


def _resolve_local_mcp_project(
    target: Path,
    candidates: tuple[tuple[str, str], ...],
    base: Path | None = None,
) -> tuple[str, str] | None:
    # ``base`` is the overlay root under which the mcp-workbay-* uv projects
    # live: the managed clone for git_overlay (default), or the worktree itself
    # for source_kind=worktree (implementation note — the packages ship in-tree, no clone).
    base = base if base is not None else target.joinpath(*CLONE_SUBDIR)
    for relative_path, cli_name in candidates:
        project = base / relative_path
        if not (project / "pyproject.toml").is_file():
            continue
        return project.relative_to(target).as_posix(), cli_name
    return None


_MCP_LAUNCH_SHIM = "scripts/hooks/mcp_launch.py"

# cwd-independent managed launcher (internal S3). A bare
# ``python3 scripts/hooks/mcp_launch.py <server>`` resolves that RELATIVE script
# path against the harness's launch cwd; when the server is started from any cwd
# other than the repo root (a linked worktree, a subdir session) python3 cannot
# find the shim and the server never starts. Wrap the launch in ``sh -c`` that
# resolves the shim against the git repo root at launch — portable (no
# machine-absolute path baked into the managed ``.mcp.json``, so a bootstrap
# resync does not revert it). ``sh`` is $0 and the server id is the sole trailing
# positional forwarded via ``"$@"``: recognizers read it as ``args[-1]`` and the
# shim path stays embedded in ``args[1]``. Must stay byte-identical to the
# ``mcp_servers.yaml`` SSOT (the generated ``_mcp_pins.py`` is rendered from it).
_MCP_LAUNCH_WRAP_CMD = "sh"
# Resolve the shim against the git repo root, falling back to the launch cwd
# (``.``) when git can't (a non-git consumer install, or git absent). This
# mirrors the shim's own ``_git_repo_root() or os.getcwd()`` root resolution, so
# a git-repo install becomes cwd-independent while a non-git install keeps the
# prior cwd-relative behavior (the harness launches from the repo/target root).
_MCP_LAUNCH_WRAP_SCRIPT = (
    f'root="$(git rev-parse --show-toplevel 2>/dev/null || echo .)"; exec python3 "$root/{_MCP_LAUNCH_SHIM}" "$@"'
)


def _mcp_launch_spec_args(server_id: str) -> list[str]:
    """Args for the cwd-independent ``sh`` launcher of one managed MCP server."""
    return ["-c", _MCP_LAUNCH_WRAP_SCRIPT, "sh", server_id]


def _is_workbay_graph_launcher(spec: object) -> bool:
    """Match the issued graph shim wiring, including the older relative form."""
    if not isinstance(spec, Mapping):
        return False
    command, args = spec.get("command"), spec.get("args")
    return (command == _MCP_LAUNCH_WRAP_CMD and args == _mcp_launch_spec_args(_CODEBASE_GRAPH_MCP)) or (
        command == "python3" and args == [_MCP_LAUNCH_SHIM, _CODEBASE_GRAPH_MCP]
    )


def _launch_shim_server_id(command: object, args: object) -> str | None:
    """Return the server id when ``(command, args)`` is the managed launch shim.

    Recognizes the current cwd-independent form
    (``sh -c '… mcp_launch.py … "$@"' sh <server>``) and the legacy
    ``python3 scripts/hooks/mcp_launch.py <server>`` form (installs written
    before the cwd-independence fix), so reconcile/presync classify both as the
    managed shim rather than an opaque third-party launcher. Returns ``None`` for
    any other spec (e.g. a published ``uvx`` pin or a ``uv run`` clone launcher).
    """
    if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
        return None
    if command == _MCP_LAUNCH_WRAP_CMD and len(args) >= 4 and args[0] == "-c" and _MCP_LAUNCH_SHIM in args[1]:
        return args[-1]
    if command == "python3" and len(args) >= 2 and args[0] == _MCP_LAUNCH_SHIM:
        return args[1]
    return None


# Single source of truth for the in-tree local MCP servers implementation note routes
# through the launcher shim: (server id, package path under the overlay base,
# console script name). Both the launch-spec builder
# (:func:`_build_local_default_mcp_servers`) and the install-time presync
# (:func:`_local_uv_project_from_spec`) consume this so the two cannot drift.
# The payload shim's own SERVERS registry mirrors it and is pinned by
# tests/test_mcp_sync_unit.py::test_shim_servers_registry_matches_install_routing.
_LOCAL_MCP_SERVERS: tuple[tuple[str, str, str], ...] = (
    (
        "workbay-handoff-mcp",
        "packages/mcp-workbay-handoff",
        "mcp-workbay-handoff",
    ),
    (
        "workbay-orchestrator-mcp",
        "packages/mcp-workbay-orchestrator",
        "mcp-workbay-orchestrator",
    ),
)
# server id -> package path, for recovering the project a shim spec provisions.
_LOCAL_MCP_PROJECTS: dict[str, str] = {server_id: relpath for server_id, relpath, _console in _LOCAL_MCP_SERVERS}

# Harness-local options stay in their config files. Env declarations are
# persisted separately with the existing MCP ownership and redaction rules.
_MCP_LAUNCH_FIELDS = frozenset({"command", "args", "type", "transport", "url", "cwd", "env_vars", "headers"})
_ENV_REFERENCE = re.compile(r"\$\{(?:env:)?[A-Za-z_][A-Za-z0-9_]*\}")
_TOKEN_PREFIX = re.compile(r"\b(?:sk[-_]|gh[pousr]_|github_pat_|xox[baprs]-|eyJ|AKIA|ASIA)")
_MCP_CREDENTIAL_NAME = re.compile(
    r"(?:^|[-_])(?:auth(?:entication|orization)?|cookies?|credentials?|key|pass(?:word|wd|phrase)?|"
    r"pat|secret|sig(?:nature)?|token)(?:$|[-_])|apikey",
    re.IGNORECASE,
)
_MCP_AUTH_SCHEME = re.compile(r"^(?:bearer|basic|token|digest|negotiate)\s+", re.IGNORECASE)
_MCP_ARG_CREDENTIAL = re.compile(r"(?<![\w-])(?:(--?[\w-]+)(?:[=:]\s*|\s+|$)|([\w-]+)\s*[:=]\s*)")
_MCP_ARG_BEARER = re.compile(r"\bbearer\s+", re.IGNORECASE)
_MCP_EMBEDDED_URL = re.compile(r"""[a-z][a-z0-9+.-]*://[^\s"'<>]+""", re.IGNORECASE)


def _mcp_launch_spec(spec: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in spec.items() if key in _MCP_LAUNCH_FIELDS}


def _is_mcp_credential_name(name: str) -> bool:
    normalized = re.sub(r"([a-z0-9])([A-Z])", r"\1-\2", name)
    return bool(_MCP_CREDENTIAL_NAME.search(normalized))


def _is_literal_mcp_credential(value: str) -> bool:
    credential = _MCP_AUTH_SCHEME.sub("", value.strip())
    return bool(credential) and not _ENV_REFERENCE.fullmatch(credential)


def _has_mcp_token(value: str) -> bool:
    return bool(_TOKEN_PREFIX.search(_ENV_REFERENCE.sub("", value)))


def _mcp_url_has_credentials(value: str) -> bool:
    try:
        url = urlsplit(value)
    except ValueError:
        return True
    if any(part and _is_literal_mcp_credential(unquote(part)) for part in (url.username, url.password)):
        return True
    # A service can put credentials under any query key. Persist only references.
    if any(not _ENV_REFERENCE.fullmatch(item) for _, item in parse_qsl(url.query, keep_blank_values=True)):
        return True
    return _has_mcp_token(unquote(url.path)) or any(
        _has_mcp_token(item) or (_is_mcp_credential_name(key) and _is_literal_mcp_credential(item))
        for key, item in parse_qsl(url.fragment, keep_blank_values=True)
    )


def _mcp_http_origin(value: object) -> tuple[str, str, int] | None:
    if not isinstance(value, str):
        return None
    try:
        url = urlsplit(value)
        hostname, port = url.hostname, url.port
    except ValueError:
        return None
    # A templated authority or a backslash may be interpreted differently by clients.
    scheme = url.scheme.lower()
    if scheme not in ("http", "https") or not hostname or "$" in url.netloc or "\\" in url.netloc:
        return None
    return scheme, hostname.lower(), port if port is not None else (443 if scheme == "https" else 80)


def _mcp_url_origin_changed(previous: object, incoming: object) -> bool:
    if previous == incoming:
        return False
    origin = _mcp_http_origin(previous)
    return origin is None or origin != _mcp_http_origin(incoming)


def _mcp_text_has_credentials(value: str) -> bool:
    return _has_mcp_token(value) or any(_mcp_url_has_credentials(match[0]) for match in _MCP_EMBEDDED_URL.finditer(value))


def _snapshot_mcp_args(args: object) -> list[str | None] | None:
    if not isinstance(args, (list, tuple)) or not all(isinstance(arg, str) for arg in args):
        return None
    snapshot: list[str | None] = []
    expects_credential = False
    for arg in args:
        private = expects_credential and _is_literal_mcp_credential(arg)
        expects_credential = arg.casefold() == "bearer"
        for match in _MCP_ARG_CREDENTIAL.finditer(arg):
            if not _is_mcp_credential_name(match[1] or match[2]):
                continue
            value = arg[match.end():]
            private |= _is_literal_mcp_credential(value)
            expects_credential |= not value
        private |= any(_is_literal_mcp_credential(arg[m.end():]) for m in _MCP_ARG_BEARER.finditer(arg))
        private |= _mcp_text_has_credentials(arg)
        snapshot.append(None if private else arg)
    return snapshot


def _snapshot_mcp_headers(headers: object) -> dict[str, str | None] | None:
    if not isinstance(headers, Mapping) or not all(
        isinstance(name, str) and isinstance(value, str) for name, value in headers.items()
    ):
        return None
    if any(_has_mcp_token(name) for name in headers):
        return None
    return {
        name: None
        if _mcp_text_has_credentials(value) or (
            (_is_mcp_credential_name(name) or _MCP_AUTH_SCHEME.match(value.lstrip()))
            and _is_literal_mcp_credential(value)
        )
        else value
        for name, value in headers.items()
    }


def _snapshot_mcp_launch_specs(mcp_servers: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """Store portable wiring, with nulls for values that need private input."""
    snapshot = {}
    for name, spec in sorted(mcp_servers.items()):
        wiring = _mcp_launch_spec(spec)
        if "args" in wiring:
            wiring["args"] = _snapshot_mcp_args(wiring["args"])
        if "url" in wiring:
            url = wiring["url"]
            if not isinstance(url, str) or _mcp_url_has_credentials(url):
                wiring["url"] = None
        if "headers" in wiring:
            wiring["headers"] = _snapshot_mcp_headers(wiring["headers"])
        snapshot[name] = wiring
    return snapshot


def _mcp_launch_form(name: str, spec: Mapping[str, Any]) -> str:
    command, args = spec.get("command"), spec.get("args")
    if _launch_shim_server_id(command, args) == name:
        return "launcher"
    for server_id, _project, console in _LOCAL_MCP_SERVERS:
        if name == server_id and isinstance(command, str) and Path(command).name == console:
            return "direct"
    if _is_uvx_command(command) or (command == "uv" and isinstance(args, list) and args[:1] == ["run"]):
        return "launcher"
    return "custom"


def _local_mcp_spec(server_id: str, project: str, cli: str) -> dict[str, Any]:
    """Launch spec for one local MCP server.

    In-tree (``packages/<pkg>``) routes through the stdlib shim via the
    cwd-independent ``sh -c`` wrapper (``_mcp_launch_spec_args``): per boot the
    wrapper resolves ``mcp_launch.py`` against the git repo root and the shim
    execs the deps-bearing venv console script directly, skipping ``uv run``'s
    per-invocation project resolution — the boot-miss cause (implementation note). The
    forwarded serve args live in the shim's SERVERS registry. A clone-relative
    project (git_overlay) is a layout the shim's registry does not know, so it
    keeps the ``uv run --no-sync`` launcher unchanged (no regression).
    """
    if project == f"packages/{cli}":
        return {
            "type": "stdio",
            "command": _MCP_LAUNCH_WRAP_CMD,
            "args": _mcp_launch_spec_args(server_id),
        }
    return {
        "type": "stdio",
        "command": "uv",
        "args": [
            "run",
            "--no-sync",
            "--project",
            project,
            # The git_overlay clone keeps the workspace's `[tool.uv.sources]
            # { workspace = true }` pins, which `uv run` rejects outside the
            # workspace; --no-sources falls the cloned package back to its plain
            # [project.dependencies] (internal missed this site).
            "--no-sources",
            cli,
            "--workspace-root",
            ".",
            "serve-stdio",
        ],
    }


def _build_local_default_mcp_servers(target: Path, base: Path | None = None) -> dict[str, dict[str, Any]] | None:
    """Build the launch specs for the locally-cloned MCP servers.

    ``base`` selects the overlay root the mcp-workbay-* uv projects live
    under: the managed clone for git_overlay (default), or the worktree itself
    for source_kind=worktree (implementation note). Returns ``None`` when the packages
    are absent under ``base`` (e.g. a consumer repo with no in-tree source), so
    callers fall back to the published uvx map.

    The serve commands pass ``--no-sync`` so launching a server is a plain exec
    against an already-built environment — uv performs no dependency
    resolution, hits no network, and acquires no shared cache lock on the
    startup hot path. That removes the race where two servers cold-starting at
    once contend on uv's lock and one blows the MCP connection timeout (its
    tools then never register for the session). Environment construction is
    hoisted to install time via :func:`_presync_local_mcp_envs`, which must run
    before these specs are written so ``--no-sync`` always finds a ready venv.
    """
    servers: dict[str, dict[str, Any]] = {}
    for server_id, relpath, cli in _LOCAL_MCP_SERVERS:
        resolved = _resolve_local_mcp_project(target, ((relpath, cli),), base=base)
        if resolved is None:
            return None
        project, cli_name = resolved
        spec = dict(_local_mcp_spec(server_id, project, cli_name))
        for field in ("env", "env_by_harness"):
            pinned_env = DEFAULT_MCP_SERVERS[server_id].get(field)
            if isinstance(pinned_env, dict) and pinned_env:
                spec[field] = deepcopy(pinned_env)
        servers[server_id] = spec
    return servers


def _split_managed_optional(
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
) -> tuple[dict[str, Mapping[str, Any]], dict[str, Mapping[str, Any]]]:
    """Partition a resolved managed map into (required_subset, optional_extras).

    Optional entries (e.g. an opted-in codebase-graph server) launch through the
    stdlib shim already and need no local/uvx rewrite, so callers rewrite only
    the required subset and re-merge the optional extras verbatim.
    """
    from workbay_bootstrap._mcp_pins import OPTIONAL_MCP_SERVERS

    optional_keys = set(OPTIONAL_MCP_SERVERS)
    servers = dict(mcp_servers or {})
    required = {k: v for k, v in servers.items() if k not in optional_keys}
    optional = {k: v for k, v in servers.items() if k in optional_keys}
    return required, optional


def _is_pure_default_mcp_map(
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
) -> bool:
    """True when the REQUIRED subset is exactly the default map.

    Opted-in optional servers (a superset key like codebase-graph) do not
    disqualify the map: the required servers must still get their local/uvx
    rewrite, so the presence of an optional entry must not flip this gate off.
    """
    if mcp_servers is DEFAULT_MCP_SERVERS:
        return True
    if mcp_servers is None:
        return False
    required, _optional = _split_managed_optional(mcp_servers)
    base_keys = set(DEFAULT_MCP_SERVERS)
    if set(required) != base_keys:
        return False
    return all(required[k] == DEFAULT_MCP_SERVERS[k] for k in base_keys)


def _resolve_install_mcp_servers(
    target: Path,
    remote_ref: str,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
) -> Mapping[str, Mapping[str, Any]] | None:
    # The --no-sync invariant for local launchers is enforced at the shared
    # render/write seam (_canonicalize_managed_servers), so the resolver does
    # not normalize here — install, update, repair, and mcp-sync all converge
    # on the same launcher when their map is serialised. implementation note A1.
    if not _is_pure_default_mcp_map(mcp_servers):
        return mcp_servers
    if _is_release_tag_ref(remote_ref):
        return mcp_servers
    _required, optional = _split_managed_optional(mcp_servers)
    local = _build_local_default_mcp_servers(target)
    if local is None:
        return mcp_servers
    return {**local, **optional}


def _is_release_tag_ref(ref: str | None) -> bool:
    """True for supported public release tag shapes."""
    return bool(ref and (ref.startswith("v") or ref.startswith("workbay-v")))


def _resolve_worktree_install_mcp_servers(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
) -> Mapping[str, Mapping[str, Any]] | None:
    """Resolve managed MCP servers for a worktree install (implementation note).

    A worktree install runs the repo's own in-tree code, so the default uvx
    package map is rewritten to local ``uv run --project packages/...``
    launchers rooted at the worktree itself (no clone, no release). There is no
    remote_ref / release-tag exception (worktree is always local source). An
    explicit non-default map is honored verbatim; absent in-tree packages fall
    back to the uvx map. The ``--no-sync`` invariant is injected downstream at
    :func:`_canonicalize_managed_servers`.
    """
    if not _is_pure_default_mcp_map(mcp_servers):
        return mcp_servers
    _required, optional = _split_managed_optional(mcp_servers)
    local = _build_local_default_mcp_servers(target, base=target)
    if local is None:
        return mcp_servers
    return {**local, **optional}


def _manifest_source_kind(target: Path) -> str | None:
    """Read ``source_kind`` from the installed bootstrap/overlay manifest."""
    for name in MANIFEST_NAME_PRECEDENCE:
        manifest_path = target / name
        if not manifest_path.is_file():
            continue
        try:
            payload = json.loads(manifest_path.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(payload, dict):
            return str(payload.get("source_kind") or "git_overlay")
    return None


def _local_uv_project_from_spec(
    target: Path,
    spec: Mapping[str, Any],
) -> Path | None:
    """Resolve the in-tree uv project a local MCP launch spec provisions.

    Handles both launcher shapes the generator emits for in-tree packages: the
    ``uv run --no-sync --project <dir>`` form (git_overlay clone base) and the
    implementation note stdlib shim form (worktree base), wrapped in the cwd-independent
    ``sh -c`` launcher (``_launch_shim_server_id`` recognizes it). The shim spec
    carries no project path on its command line, so the project is recovered by
    mapping the launched server id through ``_LOCAL_MCP_PROJECTS`` -- the
    same registry the launch-spec builder uses. Returns ``None`` for any other
    spec (e.g. a published ``uvx`` pin) so presync only touches in-tree projects.
    """
    args = spec.get("args", [])
    if not isinstance(args, list) or not all(isinstance(arg, str) for arg in args):
        return None
    command = spec.get("command")
    target_root = target.resolve()
    shim_server_id = _launch_shim_server_id(command, args)
    if shim_server_id is not None:
        relpath = _LOCAL_MCP_PROJECTS.get(shim_server_id)
        if relpath is None:
            return None
        project = (target_root / relpath).resolve()
    elif command == "uv":
        if not args or args[0] != "run" or "--project" not in args:
            return None
        project_index = args.index("--project") + 1
        if project_index >= len(args):
            return None
        project = (target_root / args[project_index]).resolve()
    else:
        return None
    try:
        project.relative_to(target_root)
    except ValueError:
        return None
    if not (project / "pyproject.toml").is_file():
        return None
    return project


def _target_venv_is_running_env(target: Path) -> bool:
    """True when ``target``'s workspace ``.venv`` is the interpreter running this
    process — a self-host "dogfood into the monorepo" install where the install
    target IS the workspace whose shared ``.venv`` is executing the tool.

    In that case any ``uv sync`` against ``target/.venv`` would uninstall the
    running ``workbay-bootstrap`` (and its siblings) mid-install. Resolved-path
    comparison so symlinked worktrees match. Consumer installs run from a
    separate env (uvx / uv tool), so this is False and normal presync proceeds.
    """
    try:
        target_venv = (target / ".venv").resolve()
    except OSError:
        return False
    return Path(sys.prefix).resolve() == target_venv


def _project_names(project: Path) -> set[str] | None:
    """Directory and declared ``[project].name`` of a uv project, canonicalized.

    ``None`` when a ``packages/<dir>`` project declares no readable name: its
    identity is unknown, so the caller lets the closure validator decide.
    """
    names = {re.sub(r"[-_.]+", "-", project.name).lower()}
    try:
        meta = tomllib.loads((project / "pyproject.toml").read_text(encoding="utf-8")).get("project", {})
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        meta = None
    name = meta.get("name") if isinstance(meta, dict) else None
    if isinstance(name, str):
        names.add(re.sub(r"[-_.]+", "-", name).lower())
    elif project.parent.name == "packages":
        return None
    return names


def _workspace_root_member(project: Path, members: Iterable[str]) -> str | None:
    """A WorkBay member ``project`` declares as its own uv workspace member.

    Structural, so it ignores which member directories exist: the root
    ``pyproject.toml`` must declare ``[tool.uv.workspace]`` globs that select
    ``packages/<member>`` and map that member ``{ workspace = true }`` in
    ``[tool.uv.sources]``. A WorkBay clone root (complete or partial) has one;
    a consumer project that only vendors a member directory does not.
    """
    import fnmatch

    try:
        data = tomllib.loads((project / "pyproject.toml").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return None
    tool = data.get("tool")
    uv = tool.get("uv") if isinstance(tool, dict) else None
    workspace = uv.get("workspace") if isinstance(uv, dict) else None
    sources = uv.get("sources") if isinstance(uv, dict) else None
    globs = workspace.get("members") if isinstance(workspace, dict) else None
    if not isinstance(sources, dict) or not isinstance(globs, list):
        return None
    patterns = [glob.removeprefix("./").rstrip("/") for glob in globs if isinstance(glob, str)]
    for member in members:
        if sources.get(member) == {"workspace": True} and any(
            fnmatch.fnmatchcase(f"packages/{member}", pattern) for pattern in patterns
        ):
            return member
    return None


def _presync_local_mcp_envs(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
) -> list[Path]:
    """Pre-build each locally-cloned MCP server's uv environment at install time.

    The generated serve commands launch with ``uv run --no-sync`` (see
    :func:`_build_local_default_mcp_servers`), so the environment must already
    exist by the time a session starts a server. Resolution belongs in the
    install phase — run once here, off the server-startup hot path — rather
    than lazily on every server boot. Returns the project dirs that were
    synced (deduplicated) so callers/tests can assert coverage. A spec that
    is not a local ``uv run --project`` launch is skipped.
    """
    if not mcp_servers:
        return []
    # internal: never `uv sync` the shared workspace .venv that
    # is running this installer (self-host dogfood self-target). That exact-sync
    # uninstalls the running workbay-bootstrap mid-install (then the git-only
    # closure import crashes) and corrupts the shared env. The workspace .venv
    # already has every member installed editable, so presync is both
    # unnecessary and destructive here. Command-query separation: this modifier
    # must not mutate state the running process depends on.
    if _target_venv_is_running_env(target):
        return []
    from workbay_bootstrap.gitonly_closure import GITONLY_WORKSPACE_MEMBERS, require_complete_gitonly_workspace

    commands: list[tuple[Path, list[str]]] = []
    seen: set[Path] = set()
    for spec in mcp_servers.values():
        project = _local_uv_project_from_spec(target, spec)
        if project is None:
            continue
        if project in seen or not (project / "pyproject.toml").is_file():
            continue
        seen.add(project)
        names = _project_names(project)
        if names is None or names & set(GITONLY_WORKSPACE_MEMBERS):
            # Refuse a leaf-only or partial workspace (typed OSError). In a
            # complete one uv maps every sibling to the clone/worktree through
            # `[tool.uv.sources] { workspace = true }`, so `--no-sources`
            # (internal, needed only by a leaf clone) is dropped
            # rather than letting siblings fall back to an index.
            require_complete_gitonly_workspace(project)
            command = ["uv", "sync", "--project", str(project)]
        elif root_member := _workspace_root_member(project, GITONLY_WORKSPACE_MEMBERS):
            # The WorkBay clone root itself (`uv run --project <clone>`): the
            # validator checks every member, so validate through one of them
            # (a partial clone is refused), then sync the root with its
            # workspace sources intact.
            require_complete_gitonly_workspace(project / "packages" / root_member)
            command = ["uv", "sync", "--project", str(project)]
        else:
            # A consumer's own local server (custom --mcp-servers map) is not
            # a WorkBay member: the closure policy does not apply to it.
            command = ["uv", "sync", "--no-sources", "--project", str(project)]
        # Match the published uvx pin sites, which carry `[bridge]` (see
        # DEFAULT_MCP_SERVERS): when the project declares a `bridge` optional
        # dependency (the orchestrator's workbay-codex-bridge for the
        # `codex-subagent` backend), presync it too — otherwise a locally
        # launched server probes `declared_not_installed` while the published
        # one works. Projects without the extra keep the cheap base sync.
        if _declares_bridge_extra(project):
            command += ["--extra", "bridge"]
        commands.append((project, command))

    # Every project is validated before the first external call.
    from workbay_bootstrap.external import run_external

    synced: list[Path] = []
    for project, command in commands:
        run_external(command, call_class="uv_sync", cwd=str(target))
        synced.append(project)
    return synced


# `uv tool run` options that consume a value (so the parser can find the
# package positional), and the ones whose value is a requirement.
_UVX_VALUE_OPTIONS = frozenset(
    {
        "--from", "--with", "-w", "--with-editable", "--with-requirements", "--constraints", "-c",
        "--build-constraints", "-b", "--overrides", "--env-file", "--python-platform", "--torch-backend",
        "--index", "--default-index", "--index-url", "-i", "--extra-index-url", "--find-links", "-f",
        "--index-strategy", "--keyring-provider", "--upgrade-package", "-P", "--upgrade-group", "--resolution",
        "--prerelease", "--fork-strategy", "--exclude-newer", "--exclude-newer-package", "--no-sources-package",
        "--reinstall-package", "--link-mode", "--config-setting", "-C", "--config-settings-package",
        "--no-build-isolation-package", "--no-build-package", "--no-binary-package", "--cache-dir",
        "--refresh-package", "--python", "-p", "--color", "--allow-insecure-host", "--directory", "--project",
        "--config-file",
    }
)  # fmt: skip
_UVX_REQUIREMENT_OPTIONS = frozenset({"--from", "--with", "-w", "--with-editable"})


def _uvx_requirements(args: list[str]) -> tuple[str | None, list[str]]:
    """Return ``(package_ref, every requirement)`` a ``uvx`` argv resolves."""
    requirements: list[str] = []
    from_ref: str | None = None
    index = 0
    while index < len(args) and args[index].startswith("-"):
        token = args[index]
        if token == "--":
            index += 1
            break
        flag, equal, value = token.partition("=")
        if not token.startswith("--") and len(token) > 2:
            flag, equal, value = token[:2], "=", token[2:]
        if flag in _UVX_VALUE_OPTIONS:
            if not equal:
                index += 1
                value = args[index] if index < len(args) else ""
            if flag == "--from":
                from_ref = value
            elif flag in _UVX_REQUIREMENT_OPTIONS:
                # `--with a,b` lists requirements; keep `name[x,y]` extras whole.
                requirements.extend(part for part in re.split(r",(?![^\[]*\])", value) if part.strip())
        index += 1
    package_ref = from_ref if from_ref is not None else (args[index] if index < len(args) else None)
    return package_ref, ([package_ref] if package_ref else []) + requirements


def _prewarm_uvx_mcp_envs(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
) -> list[str]:
    """Warm uv's tool-env cache for each published ``uvx`` MCP spec.

    The published launch pins resolve their whole environment at session boot
    (``uvx mcp-workbay-orchestrator[bridge]@<ver>``), so an offline host —
    or an index mirror missing the ``[bridge]`` wheel — hard-fails server
    launch where the pre-extra spec degraded to ``declared_not_installed``.
    Hoisting env construction to install time (the
    :func:`_presync_local_mcp_envs` pattern) makes session boots cache-served
    after any online install.

    Best-effort by design: a warm-up failure is reported by uv on stderr and
    skipped — the handoff server must stay installable even when the
    orchestrator extra cannot resolve, and the spec still works on any host
    with a warm cache or a reachable index. Returns the package refs that
    warmed successfully so callers/tests can assert coverage. Local ``uv run``
    specs are :func:`_presync_local_mcp_envs` territory and are skipped.

    Source policy is not best-effort: a WorkBay member named without a
    git-only source (bare or versioned, which uv would take from an index), a
    revless git ref, or a path outside a complete workspace raises
    :class:`~workbay_bootstrap.gitonly_closure.GitonlySourceClosureError` for
    the whole batch before any external call.
    """
    if not mcp_servers:
        return []
    from workbay_bootstrap.gitonly_closure import require_closure_member_requirement

    package_refs: list[str] = []
    for spec in mcp_servers.values():
        if not _is_uvx_command(spec.get("command")):
            continue
        args = spec.get("args", [])
        if not isinstance(args, list) or not args or not all(isinstance(arg, str) for arg in args):
            continue
        package_ref, requirements = _uvx_requirements(args)
        for requirement in requirements:
            require_closure_member_requirement(requirement, cwd=target)
        if package_ref is not None and package_ref not in package_refs:
            package_refs.append(package_ref)

    from workbay_bootstrap.external import DeferredExternalCall, run_external

    warmed: list[str] = []
    for package_ref in package_refs:
        try:
            result = run_external(
                ["uvx", "--from", package_ref, "python", "-c", "import sys"],
                call_class="uvx_prewarm",
                check=False,
                cwd=str(target),
            )
        except DeferredExternalCall:
            continue
        if result.returncode == 0:
            warmed.append(package_ref)
    return warmed


def _mcp_specs_use_launch_shim(
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
) -> bool:
    if not mcp_servers:
        return False
    for spec in mcp_servers.values():
        if _launch_shim_server_id(spec.get("command"), spec.get("args")) is not None:
            return True
    return False


class ReceiptSourceWarning(UserWarning):
    """Receipt provenance may differ from the package overlay version."""


from workbay_bootstrap.install_receipt import FailureClass, InstallExecutionError, InstallPreflightError


class InstallMcpVerificationError(InstallExecutionError):
    """Opted-in, strict live MCP verification of an install failed (OBS-08).

    Raised by :func:`install` *after* the install and its manifest write have
    completed on disk — the tree is installed; only the post-install boot
    check failed. ``mcp_health_report`` carries the
    :class:`~workbay_bootstrap.mcp_health.McpLifecycleVerificationReport` and
    ``manifest`` the returned-ledger view (with ``mcp_health`` attached), so a
    library caller can inspect both without re-reading the tree. Still an
    :class:`InstallExecutionError` with ``failure_class="system"`` (CLI exit 1).
    """

    def __init__(
        self,
        message: str,
        *,
        failure_class: FailureClass = "system",
        report: Any = None,
        manifest: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message, failure_class=failure_class)
        self.mcp_health_report = report
        self.manifest = manifest


class PackageSelfHostError(InstallPreflightError):
    """Package payloads cannot replace live self-host source files."""


def _resolve_gitonly_member_specs(
    target: Path,
    *,
    source_kind: str,
    remote_url: str | None,
    remote_ref: str | None,
) -> dict[str, str] | None:
    """Resolve the git/path member-spec map for the git-only MCP tool install.

    Order (first match wins):

    1. ``worktree`` — path specs from the monorepo root at *target*.
    2. ``git_overlay`` / ``package`` with an explicit *remote_ref*
       — ref-pinned git specs using the explicit or resolved remote URL.
    3. Existing overlay clone under ``<target>/.workbay/remote`` — path specs.
    4. Front-door ``workbay`` ``uv-receipt.toml`` — grounded git URL+rev (or
       directory) pins recorded when the consumer installed the front door
       tool. Consulted **only** for ``source_kind == "package"`` when the
       operator supplied no ``remote_url`` (D6). Never substitutes a host-local
       pin when the operator explicitly named a remote.

    Returns ``None`` only when no grounded source exists. Callers must fail
    closed rather than silently deferring MCP tool install.
    """
    from workbay_bootstrap.gitonly_closure import (
        member_specs_from_git_ref,
        member_specs_from_repo_root,
        member_specs_from_uv_receipt,
    )

    if source_kind == "worktree":
        return member_specs_from_repo_root(target)
    clone = target.joinpath(*CLONE_SUBDIR)
    if source_kind in {"git_overlay", "package"} and remote_ref:
        return member_specs_from_git_ref(
            repo_url=_resolve_git_overlay_remote_url(target, remote_url),
            tag=remote_ref,
        )
    if (clone / "packages" / "mcp-workbay-handoff" / "pyproject.toml").is_file():
        return member_specs_from_repo_root(clone)
    # Receipt fallback is package-mode only, and only when the operator did not
    # name a remote_url. Explicit refs were handled above, so receipt pins
    # can never override an operator-supplied ref (D6).
    if source_kind == "package" and not remote_url:
        receipt_specs = member_specs_from_uv_receipt()
        if receipt_specs:
            warnings.warn(
                "Using front-door uv receipt pins; their revision is not verified "
                "against the package overlay version. Supply --remote-ref to "
                "prevent receipt/version skew.",
                ReceiptSourceWarning,
                stacklevel=2,
            )
            return receipt_specs
    return None


class _GitonlyMcpInstallResult(list[dict[str, Any]]):
    """Installed tool rows plus the front-door receipt classification.

    ``receipt_classification`` is ``absent``, ``unknown``, ``present``, or
    ``stale``. Unknown is never a verified match: the front door is left as
    installed and ``receipt_error`` carries the failed evidence. It stays
    ``None`` until ``_install_gitonly_mcp_tools`` has probed the receipt, so a
    caller that owns the result sees the classification even when the install
    fails partway.
    """

    def __init__(self, classification: str | None = None, receipt_error: str | None = None) -> None:
        super().__init__()
        self.receipt_classification = classification
        self.receipt_error = receipt_error


def _install_gitonly_mcp_tools(
    target: Path,
    *,
    member_specs: Mapping[str, str],
    embeddings_mode: str = "unspecified",
    uv_tools_root: Path | None = None,
    result: _GitonlyMcpInstallResult | None = None,
) -> _GitonlyMcpInstallResult:
    """One-time ``uv tool install`` for the git-sourced MCP server closure (Q5).

    Each installed entry records the resolved ``from_spec`` alongside the tool
    name so the receipt (and the ``gitonly_mcp_tool_source`` doctor facet) can
    audit whether a server was pinned from a git ref or a local dev path.

    When ``embeddings_mode`` is ``"verified"`` (``install --with-embeddings``),
    every tool environment carries the handoff ``[embeddings]`` extra, whether
    handoff is the tool's own ``--from`` or a closure member via ``--with``.
    The installed row records that selection under ``member_extras``.

    The return value is a list of rows that also carries the front-door
    ``receipt_classification`` / ``receipt_error``. A caller that must keep that
    evidence when uv fails partway passes its own ``result``: the receipt is
    classified into it before the first install, and rows are appended as each
    package lands, so it is still populated when this raises.
    """
    from workbay_bootstrap.external import run_external
    from workbay_bootstrap.gitonly_closure import (
        FRONT_DOOR_TOOL_NAME,
        GITONLY_EMBEDDINGS_CAPABILITY,
        GITONLY_MCP_PACKAGES,
        DeclaredFastmcpRequirementError,
        _fallback_uv_tools_root,
        build_uv_tool_install_argv,
        front_door_uv_receipt_path,
        scrub_git_spec_userinfo,
    )
    from workbay_bootstrap.install_receipt import InstallExecutionError

    tools_root = uv_tools_root if uv_tools_root is not None else _fallback_uv_tools_root()
    classification, recorded, receipt_error, *receipt_extra = _probe_front_door_receipt(tools_root)
    # Unknown evidence is not a match and not a clean absence. Keep the
    # installed front door: a failed read is not stale/mismatch evidence.
    # The result classification is what tells unknown apart from absent.
    installed = result if result is not None else _GitonlyMcpInstallResult()
    installed.receipt_classification = classification
    installed.receipt_error = receipt_error
    packages = list(GITONLY_MCP_PACKAGES)
    capability = GITONLY_EMBEDDINGS_CAPABILITY
    member_extras = {capability.package: capability.extras} if embeddings_mode == "verified" else {}
    if classification in {"present", "stale"}:
        desired = {name: scrub_git_spec_userinfo(spec) for name, spec in member_specs.items()}
        refresh_front_door = classification == "stale" or recorded != desired
        if not refresh_front_door and member_extras:
            # Production probes include the extra. Legacy three-field test probes
            # can still supply the classification and pins independently.
            has_extra = (
                receipt_extra[0]
                if receipt_extra
                else _uv_receipt_has_embeddings_extra(front_door_uv_receipt_path(tools_root=tools_root))
            )
            refresh_front_door = has_extra is False
        if refresh_front_door:
            packages.append(FRONT_DOOR_TOOL_NAME)
    for package in packages:
        from_spec = member_specs.get(package) or _closure_sibling_spec(
            member_specs["workbay-bootstrap"], "workbay-bootstrap", package
        )
        package_extras = member_extras.get(package, ())
        # Install argv may still carry whatever the resolver produced (private
        # clones that rely on ephemeral URL userinfo). The *recorded* from_spec
        # that lands in .workbay-bootstrap.json is always scrubbed so secrets
        # never reach a tracked manifest (internal / D3). Prefer host
        # credential helpers / netrc / SSH for durable auth.
        try:
            argv = build_uv_tool_install_argv(
                package=package,
                from_spec=from_spec,
                member_specs=dict(member_specs),
                package_extras=package_extras,
                member_extras=member_extras,
            )
        except DeclaredFastmcpRequirementError as exc:
            raise InstallExecutionError(
                f"gitonly_mcp_tools failed: {exc}",
                failure_class="application",
            ) from exc
        run_external(
            ["uv", *argv],
            call_class="uv_tool_install_gitonly_mcp",
            cwd=str(target),
        )
        row: dict[str, Any] = {"name": package, "from_spec": scrub_git_spec_userinfo(from_spec)}
        if member_extras:
            row["member_extras"] = {name: list(extras) for name, extras in member_extras.items()}
        installed.append(row)
    return installed


def _uv_receipt_has_embeddings_extra(receipt_path: Path) -> bool | None:
    """Check the handoff requirement's extra, returning None on a failed read."""
    try:
        receipt = tomllib.loads(receipt_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return None
    return _receipt_has_embeddings_extra(receipt)


def _receipt_has_embeddings_extra(receipt: Mapping[str, object]) -> bool:
    from workbay_bootstrap.gitonly_closure import GITONLY_EMBEDDINGS_CAPABILITY

    tool = receipt.get("tool")
    requirements = tool.get("requirements") if isinstance(tool, dict) else None
    capability = GITONLY_EMBEDDINGS_CAPABILITY
    if isinstance(requirements, list):
        for requirement in requirements:
            if not isinstance(requirement, dict) or requirement.get("name") != capability.package:
                continue
            extras = requirement.get("extras")
            if isinstance(extras, list) and all(extra in extras for extra in capability.extras):
                return True
    return False


def _probe_front_door_uv_receipt(
    receipt_path: Path,
) -> tuple[dict[str, str] | None, Literal["stale", "unknown"] | None, str | None]:
    """Return grounded pins or distinguish stale readable receipt from failed evidence."""
    recorded, state, error, _ = _probe_front_door_uv_receipt_snapshot(receipt_path)
    return recorded, state, error


def _probe_front_door_uv_receipt_snapshot(
    receipt_path: Path,
) -> tuple[dict[str, str] | None, Literal["stale", "unknown"] | None, str | None, bool | None]:
    """Derive the grounded pins and extra from the same receipt read."""
    from workbay_bootstrap.gitonly_closure import member_specs_from_uv_receipt

    # Only FileNotFoundError means the receipt is absent. Path.exists()
    # swallows every OSError on Python 3.14+, which drops the unknown-evidence
    # warning for an unreadable receipt (EACCES and the rest of OSError).
    try:
        receipt_path.stat()
    except FileNotFoundError:
        return None, None, None, None
    except OSError as exc:
        return None, "unknown", f"{type(exc).__name__}: {exc}", None

    try:
        receipt = tomllib.loads(receipt_path.read_text(encoding="utf-8"))
        recorded = member_specs_from_uv_receipt(receipt)
        has_extra = _receipt_has_embeddings_extra(receipt)
    except Exception as exc:  # noqa: BLE001 — the receipt is advisory evidence, never an install failure
        return None, "unknown", f"{type(exc).__name__}: {exc}", None
    if recorded is None:
        return None, "stale", "receipt is readable but does not contain grounded closure pins", has_extra
    return recorded, None, None, has_extra


FrontDoorReceiptState = Literal["absent", "unknown", "present", "stale"]


def _probe_front_door_receipt(
    tools_root: Path,
) -> tuple[FrontDoorReceiptState, dict[str, str] | None, str | None, bool | None]:
    """Return ``(classification, pins, error, has_extra)`` for one tools root.

    Only ``FileNotFoundError`` is ``absent``. Any other stat, read, or parse
    failure is ``unknown`` and is never a verified match. A readable receipt
    without grounded pins is ``stale``. Grounded pins are ``present``.
    """
    from workbay_bootstrap.gitonly_closure import front_door_uv_receipt_path

    recorded, state, error, has_extra = _probe_front_door_uv_receipt_snapshot(
        front_door_uv_receipt_path(tools_root=tools_root)
    )
    if state is not None:
        return state, None, error, has_extra
    if recorded is None:
        return "absent", None, None, None
    return "present", recorded, None, has_extra


_FRONT_DOOR_RECEIPT_REASON_PREFIX = "front-door uv receipt: "


def _append_unknown_front_door_receipt_step(
    manifest: dict[str, object],
    classification: str | None,
    receipt_error: str | None,
) -> None:
    """Record the current front-door receipt state as the unknown-receipt step.

    Earlier front-door unknown records are replaced in place, so a repeated
    attempt keeps one current record and a receipt that has since become
    readable clears the stale one. ``absent``, ``present`` and ``stale`` are
    known states and add nothing. A classification that is missing (``None`` or
    not a string) is itself unknown evidence and is recorded, never coerced to
    a clean state.
    """
    existing = manifest.get("install_steps")
    if isinstance(existing, list):
        existing[:] = [
            step
            for step in existing
            if not (
                isinstance(step, dict)
                and step.get("step") == "consumer_venv_closure_skew_unknown"
                and str(step.get("reason", "")).startswith(_FRONT_DOOR_RECEIPT_REASON_PREFIX)
            )
        ]
    if not isinstance(classification, str):
        detail = "classification missing from the install result"
    elif classification == "unknown":
        detail = receipt_error or "unknown classification without error detail"
    else:
        return
    cast("list[object]", manifest.setdefault("install_steps", [])).append(
        {
            "step": "consumer_venv_closure_skew_unknown",
            "status": "failed",
            "failure_class": "application",
            "criticality": "continue",
            "reason": f"{_FRONT_DOOR_RECEIPT_REASON_PREFIX}{detail}",
        }
    )


def _closure_sibling_spec(spec: str, package: str, sibling: str) -> str:
    """Keep the resolved source/ref while selecting another closure member."""
    if not spec.endswith("/" + package):
        raise ValueError(f"cannot derive closure member {sibling} from {package}")
    return spec[: -len(package)] + sibling


def _record_consumer_venv_closure_skew(
    target: Path, manifest: dict[str, object], *, uv_tools_root: Path | None = None
) -> None:
    """Warn without modifying a consumer env; use the installed tool as pin evidence."""
    from workbay_bootstrap.external import run_external
    from workbay_bootstrap.gitonly_closure import (
        FRONT_DOOR_TOOL_NAME,
        GITONLY_BRIDGE_MEMBER,
        GITONLY_RUNTIME_MEMBERS,
        _fallback_uv_tools_root,
    )

    # One classification for this tools root. Append that result once,
    # before every early return, instead of probing again on each return.
    tools_root = uv_tools_root if uv_tools_root is not None else _fallback_uv_tools_root()
    classification, recorded_receipt, receipt_error, *_ = _probe_front_door_receipt(tools_root)
    _append_unknown_front_door_receipt_step(manifest, classification, receipt_error)

    # stat(), not exists(): on Python 3.14+ exists() swallows every OSError, so
    # an unreadable consumer .venv would look absent and skip this warning.
    consumer_venv = target / ".venv"
    try:
        consumer_venv.stat()
    except FileNotFoundError:
        return
    except OSError as exc:
        manifest.setdefault("install_steps", []).append(
            {
                "step": "consumer_venv_closure_skew_unknown",
                "status": "failed",
                "failure_class": "application",
                "criticality": "continue",
                "reason": f"consumer .venv: {type(exc).__name__}: {exc}",
            }
        )
        return
    if _target_venv_is_running_env(target):
        return
    tools = manifest.get("gitonly_mcp_tools")
    if not isinstance(tools, list) or not tools:
        return
    consumer_python = consumer_venv / "bin/python"
    members = (*GITONLY_RUNTIME_MEMBERS, GITONLY_BRIDGE_MEMBER)
    probe_members = (*members, FRONT_DOOR_TOOL_NAME)
    specs: list[str] = []
    mismatches: list[dict[str, str | None]] = []
    try:
        anchor = next(row for row in tools if isinstance(row, dict) and row.get("name") == "mcp-workbay-orchestrator")
        specs = [_closure_sibling_spec(anchor["from_spec"], anchor["name"], name) for name in members]
        probe = (
            "import importlib.metadata as m, json\n"
            "versions = {}\n"
            f"for name in {probe_members!r}:\n"
            " try: versions[name] = m.version(name)\n"
            " except m.PackageNotFoundError: versions[name] = None\n"
            "print(json.dumps(versions))\n"
        )

        def versions(python: Path) -> dict[str, str | None]:
            result = run_external(
                [str(python), "-I", "-c", probe],
                call_class="probe",
                capture_output=True,
                text=True,
                check=True,
                timeout_override=30,
            )
            data = json.loads(result.stdout)
            if (
                not isinstance(data, dict)
                or any(name not in data for name in members)
                or any(not isinstance(data.get(name), str | None) for name in probe_members)
            ):
                raise ValueError("invalid closure version probe output")
            return data

        expected = versions(tools_root / "mcp-workbay-orchestrator/bin/python")
        if any(not expected[name] for name in members):
            raise ValueError("installed tool is missing expected closure versions")
        installed = versions(consumer_python)
        mismatches = [
            {"dist": name, "installed": installed[name], "expected": expected[name]}
            for name in members
            if installed[name] != expected[name]
        ]
        installed_workbay = installed.get(FRONT_DOOR_TOOL_NAME)
        if installed_workbay:
            specs.append(_closure_sibling_spec(anchor["from_spec"], anchor["name"], FRONT_DOOR_TOOL_NAME))
            expected_workbay = expected.get(FRONT_DOOR_TOOL_NAME)
            # The front door usually lives in its own uv tool environment.
            # Its receipt must match the closure source before comparing versions.
            if (
                not expected_workbay
                and recorded_receipt
                and recorded_receipt.get(anchor["name"]) == anchor["from_spec"]
            ):
                expected_workbay = versions(tools_root / FRONT_DOOR_TOOL_NAME / "bin/python").get(FRONT_DOOR_TOOL_NAME)
            if expected_workbay and installed_workbay != expected_workbay:
                mismatches.append(
                    {"dist": FRONT_DOOR_TOOL_NAME, "installed": installed_workbay, "expected": expected_workbay}
                )
    except Exception as exc:
        manifest.setdefault("install_steps", []).append(
            {
                "step": "consumer_venv_closure_skew_unknown",
                "status": "failed",
                "failure_class": "application",
                "criticality": "continue",
                "reason": f"{type(exc).__name__}: {exc}",
            }
        )
    if mismatches:
        reason = json.dumps(
            {
                "mismatches": mismatches,
                "remedy": shlex.join(
                    ["uv", "pip", "install", "--no-sources", "--python", str(consumer_python), *specs]
                ),
            }
        )
        manifest.setdefault("install_steps", []).append(
            {
                "step": "consumer_venv_closure_skew",
                "status": "failed",
                "failure_class": "application",
                "criticality": "continue",
                "reason": reason,
            }
        )


def _declares_bridge_extra(project: Path) -> bool:
    """True when the project's pyproject declares a ``bridge`` optional
    dependency. Unparseable metadata reads as no-extra so presync degrades to
    the base sync instead of failing the install."""
    try:
        payload = tomllib.loads((project / "pyproject.toml").read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError):
        return False
    extras = (payload.get("project") or {}).get("optional-dependencies") or {}
    return isinstance(extras, dict) and "bridge" in extras


class BootstrapManifestValidationError(RuntimeError):
    """Raised when the install manifest fails the cross-repo wire-shape contract."""


StackResolvedFrom = Literal["git", "local", "unknown"]


class _StackSourceOptional(TypedDict, total=False):
    """Optional half of :class:`StackSource`; never instantiated on its own."""

    ref: str
    sha: str


class StackSource(_StackSourceOptional):
    """Install-ledger source provenance for the package stack.

    ``resolved_from`` is REQUIRED, and the requirement is encoded in the type
    rather than deferred to a runtime check: it lives on this total-by-default
    subclass while ``ref`` / ``sha`` stay optional on the ``total=False`` base,
    so a type checker rejects ``{}`` and ``{"ref": "x"}`` statically.

    ``ref`` / ``sha`` are recorded only when known. An UNATTESTED git claim --
    ``{"resolved_from": "git"}`` with neither key -- is legal, and is exactly
    what ``_stack_source_from_direct_url`` emits when ``direct_url.json``
    carries no usable ``requested_revision`` and no 40-hex ``commit_id``. The
    read side must never reject what the derive side legitimately writes.
    """

    resolved_from: StackResolvedFrom


STACK_RESOLVED_FROM_VALUES: frozenset[str] = frozenset(["git", "local", "unknown"])
_STACK_SOURCE_LEGAL_VALUES = "git|local|unknown"
_STACK_SOURCE_KEYS: frozenset[str] = frozenset(["ref", "sha", "resolved_from"])
_STACK_SOURCE_ERROR_PREFIX = "manifest stack_source invalid"
_STACK_SOURCE_REMEDY = f"re-run `workbay-bootstrap install` to regenerate {BOOTSTRAP_MANIFEST_NAME}"


def _stack_source_error(detail: str) -> BootstrapManifestValidationError:
    """Refusal carrying the field context, the offending value, and the remedy."""
    return BootstrapManifestValidationError(f"{_STACK_SOURCE_ERROR_PREFIX}: {detail}; {_STACK_SOURCE_REMEDY}")


def validate_stack_source(value: object) -> StackSource:
    """Refuse a manifest ``stack_source`` object that breaks the wire shape.

    Returns the same mapping, narrowed to :class:`StackSource`. Both call
    sites -- the write-side hook in :func:`_finalize_install_manifest` and
    the read-side hook in ``subcommands._load_manifest`` -- store the return
    so the narrowed object is what is written or handed to callers.

    Validates every recorded field, not only the one never in doubt:

    - ``resolved_from`` present, a ``str``, and one of ``git|local|unknown``;
    - ``ref`` optional, but a non-empty ``str`` when present;
    - ``sha`` optional, but matching ``_STACK_SOURCE_SHA_RE`` when present --
      the SAME predicate the derive path gates on, so read and write agree;
    - no unknown keys.

    ``ref`` / ``sha`` stay OPTIONAL on purpose: an unattested git claim is a
    legal derive-path output (see :class:`StackSource`), so requiring ``sha``
    for ``resolved_from == "git"`` would refuse real installs.
    """
    if not isinstance(value, dict):
        raise _stack_source_error(
            f"expected an object with resolved_from in {_STACK_SOURCE_LEGAL_VALUES}, got {type(value).__name__}"
        )
    unknown = set(value) - _STACK_SOURCE_KEYS
    if unknown:
        raise _stack_source_error(
            "unknown key(s) "
            + ", ".join(sorted(repr(key) for key in unknown))
            + "; legal keys are ref, sha, resolved_from"
        )
    if "resolved_from" not in value:
        raise _stack_source_error(f"missing resolved_from, expected one of {_STACK_SOURCE_LEGAL_VALUES}")
    resolved_from = value["resolved_from"]
    if not isinstance(resolved_from, str) or resolved_from not in STACK_RESOLVED_FROM_VALUES:
        raise _stack_source_error(f"resolved_from={resolved_from!r} not in {_STACK_SOURCE_LEGAL_VALUES}")
    if "ref" in value:
        ref = value["ref"]
        if not isinstance(ref, str) or not ref:
            raise _stack_source_error(f"ref={ref!r} must be a non-empty string")
    if "sha" in value:
        sha = value["sha"]
        if not isinstance(sha, str) or not _STACK_SOURCE_SHA_RE.match(sha):
            raise _stack_source_error(f"sha={sha!r} must be a 40-character lowercase hex commit id")
    return cast(StackSource, value)


def _annotate_surface_provenance(
    target: Path,
    manifest: dict[str, object],
    *,
    package_root: Path | None = None,
) -> None:
    """Record the optional additive receipt ``provenance_key`` per surface.

    internal deliverable (REV-B-001): each ``source='shared'``
    surface entry gains the snapshot identity it was mounted from
    (``clone:<sha>`` / ``link:<root>`` / ``package:<version>``). Schema
    additive — v2 receipts without the field keep the live-derivation
    fallback (``coherence._provenance_key``), which stays authoritative for
    the gates; the recorded key is provenance, never a gate substitute.
    """
    from workbay_bootstrap.coherence import _provenance_key

    surfaces = manifest.get("surfaces")
    if not isinstance(surfaces, list):
        return
    resolved_target = Path(target).resolve()
    payload_root = self_host_payload_root(resolved_target)
    for entry in surfaces:
        if not isinstance(entry, dict):
            continue
        rel = entry.get("path")
        if not isinstance(rel, str):
            continue
        path = resolved_target / rel
        # Identical copies may record payload identity as advisory provenance.
        # Keep their source local: install-time equality cannot authorize
        # reaping a copy that an operator may later edit under an ignored root.
        if (
            entry.get("source") in {"local", "shared"}
            and payload_root is not None
            and not path.is_symlink()
            and path.resolve().is_relative_to(resolved_target)
            and (payload_root / rel).resolve().is_relative_to(payload_root)
            and _payload_identical(payload_root / rel, path)
        ):
            entry["provenance_key"] = f"link:{WORKBAY_SYSTEM_PAYLOAD_SUBDIR}"
            continue
        if entry.get("source") != "shared":
            continue
        if not (path.exists() or path.is_symlink()):
            continue
        key = _provenance_key(resolved_target, path, package_root)
        if key is not None:
            entry["provenance_key"] = key


def _enforce_hook_coherence_gate(
    target: Path,
    manifest: dict[str, object],
    *,
    package_root: Path | None = None,
) -> None:
    """Abort before writing a receipt when installed hook surfaces are broken."""
    from workbay_bootstrap.coherence import assess_hook_coherence

    findings = assess_hook_coherence(target, package_root=package_root, receipt=manifest)
    errors = [finding for finding in findings if finding.severity == "error"]
    if not errors:
        return
    lines = [
        "refusing to declare install successful: hook-surface coherence "
        "reported error findings. Repair the hook config or materialized "
        "scripts, then re-run install/update."
    ]
    for finding in errors:
        lines.append(f"- {finding.kind}: {finding.path}: {finding.detail}")
    raise BootstrapManifestValidationError("\n".join(lines))


class RemoteUrlMismatchError(RuntimeError):
    """Raised when an existing ``.workbay/remote`` clone tracks a different
    ``origin`` URL than the one passed to ``install``.

    Silently rewriting the manifest while leaving the on-disk clone pointed at
    the old origin would make ``.workbay-bootstrap.json`` lie about provenance.
    Operators get an actionable error instead.
    """


def _managed_clone_can_switch_remote(
    *,
    existing_origin: str,
    existing_manifest_remote_url: str | None,
) -> bool:
    return existing_manifest_remote_url == existing_origin


def _replace_managed_clone_for_remote_switch(
    clone: Path,
    *,
    existing_origin: str,
    remote_url: str,
) -> None:
    dirty = _git("status", "--short", cwd=clone).strip()
    if dirty:
        raise RemoteUrlMismatchError(
            f"{clone} already tracks origin {existing_origin!r}, "
            f"but install was called with remote_url={remote_url!r}. "
            "The existing managed clone also has uncommitted changes; stash or "
            "remove .workbay/remote before switching overlays."
        )
    shutil.rmtree(clone)


class OverrideResetRequiresBackupError(RuntimeError):
    """Raised when ``reset_overrides`` would delete overrides from a dirty
    git worktree without an explicit backup preflight.
    """


def _migrate_legacy_manifest(target: Path) -> Path | None:
    """One-shot rename of a legacy ``.workbay-overlay.json`` manifest to the canonical ``.workbay-bootstrap.json``.

    Renames only when the legacy file looks like a bootstrap manifest
    (top-level dict with a list ``surfaces`` key) so consumer-owned files
    that happen to share the legacy name are not touched. Prefers
    ``git mv`` when ``target`` is a git worktree so the rename is tracked
    in history; falls back to ``Path.rename`` otherwise. Returns the new
    path on success, ``None`` when no migration was needed or the legacy
    file did not match the bootstrap shape.
    """
    canonical = target / BOOTSTRAP_MANIFEST_NAME
    if canonical.exists():
        return None
    for legacy_name in (LEGACY_WORKBAY_OVERLAY_MANIFEST_NAME,):
        legacy = target / legacy_name
        if not legacy.is_file():
            continue
        try:
            data = json.loads(legacy.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(data, dict) or not isinstance(data.get("surfaces"), list):
            continue
        try:
            from workbay_bootstrap.git_write import GitWriteEscapeError, _git_write

            _git_write(target, "mv", legacy_name, BOOTSTRAP_MANIFEST_NAME, cwd=target)
        except (
            subprocess.CalledProcessError,
            FileNotFoundError,
            GitWriteEscapeError,
        ):
            legacy.rename(canonical)
        return canonical
    return None


def _read_core_hooks_path(target: Path) -> str | None:
    if not (target / ".git").exists():
        return None
    try:
        value = _git("config", "--get", "core.hooksPath", cwd=target).strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    return value or None


def _resolve_hooks_path(target: Path, hooks_path: str) -> Path:
    path = Path(hooks_path)
    if not path.is_absolute():
        path = target / path
    return path.resolve()


def _detect_legacy_agentic_overlay(target: Path) -> str | None:
    """Return a short reason when a legacy agentic-system layout is present."""
    if (target / LEGACY_AGENTIC_OVERLAY_MANIFEST_NAME).is_file():
        return LEGACY_AGENTIC_OVERLAY_MANIFEST_NAME

    agentic_remote = target / ".agentic" / "remote"
    if (agentic_remote / ".git").exists():
        try:
            origin = _git("remote", "get-url", "origin", cwd=agentic_remote)
        except (subprocess.CalledProcessError, FileNotFoundError):
            return ".agentic/remote (embedded legacy clone)"
        if "agentic-system" in origin:
            return ".agentic/remote (agentic-system origin)"

    hooks_path = _read_core_hooks_path(target)
    if hooks_path:
        resolved = _resolve_hooks_path(target, hooks_path)
        agentic_root = (target / ".agentic").resolve()
        try:
            if resolved.is_relative_to(agentic_root):
                return "core.hooksPath under .agentic/"
        except ValueError:
            pass

    return None


def _generator_supports_flag(generator_script: Path, flag: str) -> bool:
    """Recognize an exact argparse option, excluding comments and help text."""
    try:
        tree = ast.parse(generator_script.read_bytes(), filename=str(generator_script))
    except (OSError, SyntaxError, ValueError):
        return False
    return any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "add_argument"
        and any(isinstance(arg, ast.Constant) and arg.value == flag for arg in node.args)
        for node in ast.walk(tree)
    )


def _resolve_git_overlay_remote_url(target: Path, remote_url: str | None) -> str:
    """Derive the git_overlay remote URL for install.

    Explicit ``remote_url`` wins. Otherwise prefer the existing managed
    clone's configured origin, then the adjacent manifest's recorded URL,
    then :data:`workbay_bootstrap.cli.DEFAULT_REMOTE_URL`.
    """
    from workbay_bootstrap.cli import DEFAULT_REMOTE_URL

    if remote_url is not None:
        return remote_url
    clone = target.joinpath(*CLONE_SUBDIR)
    if (clone / ".git").exists():
        try:
            return _git("remote", "get-url", "origin", cwd=clone)
        except (subprocess.CalledProcessError, FileNotFoundError):
            pass
    manifest_url = _load_existing_manifest_remote_url(target)
    if manifest_url:
        return manifest_url
    return DEFAULT_REMOTE_URL


def _prime_worktree_manifest_for_init_state(target: Path, source: Any) -> None:
    """Compatibility hook that deliberately does not synthesize provenance.

    The init-state guard treats an adjacent manifest as proof that an existing
    database is managed. The install source alone cannot establish that proof:
    writing a package-shaped stub here launders foreign state through the
    guard. Fresh databases need no manifest for init-state, while existing
    databases must retain their original adjacent manifest or be accepted via
    the explicit ``--force-reuse-state`` option.

    ``source`` remains in the signature for callers from older install plans.
    """
    del target, source


def _load_existing_manifest_str(target: Path, key: str) -> str | None:
    for name in MANIFEST_NAME_PRECEDENCE:
        payload = _read_manifest_for_install(target, manifest_name=name)
        if payload is None:
            continue
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _load_existing_manifest_remote_url(target: Path) -> str | None:
    return _load_existing_manifest_str(target, "remote_url")


def _package_remote_url(target: Path, remote_url: str | None, remote_ref: str | None) -> str | None:
    """Default a package reinstall's URL to the ledger's ``gitonly_closure_url``.

    Package ledgers record the closure URL under ``gitonly_closure_url``, not
    ``remote_url``; without this the git-ref spec resolver falls through to the
    scp default (rewritten to ``git+ssh``) and the ledger pin is nulled (#12).
    Only applies with a ref: a bare URL would disable the receipt fallback (D6).
    """
    if remote_url is not None or not remote_ref:
        return remote_url
    return _load_existing_manifest_str(target, "gitonly_closure_url")


def _gitonly_tool_embeddings_mode(
    target: Path, embeddings_mode: str, *, uv_tools_root: Path | None = None
) -> str:
    """Resolve the tool extra from explicit intent, the ledger, and uv receipts.

    A presync replay can suppress the extra for one install.
    Process-only ``WORKBAY_HANDOFF_EMBEDDINGS_DISABLED=1`` is a runtime kill
    switch. Under ``preferred`` or ``required``, tool reinstalls still select
    the extra. A disabled gate in ``.workbay/embedding.env`` or operator policy
    ``off`` suppresses inherited extras.
    """
    override = _INSTALL_TOOL_EMBEDDINGS_OVERRIDE.get()
    if override is not None:
        return override
    if embeddings_mode != "unspecified":
        return embeddings_mode
    if _persisted_embeddings_opted_out(target):
        return "disabled"
    recorded_mode = _load_existing_manifest_str(target, "embeddings_mode")
    if recorded_mode == "verified":
        return recorded_mode
    from workbay_protocol.embedding_policy import load_embeddings_policy

    try:
        policy = load_embeddings_policy(target)
    except Exception:  # noqa: BLE001 - policy uncertainty must not opt in
        return "disabled"
    if policy.status == "ok":
        return "verified" if policy.embeddings_policy in {"preferred", "required"} else "disabled"
    if recorded_mode == "disabled":
        return recorded_mode
    from workbay_bootstrap.gitonly_closure import GITONLY_EMBEDDINGS_CAPABILITY, default_uv_tools_root

    tools_root = uv_tools_root if uv_tools_root is not None else default_uv_tools_root()
    receipt_path = tools_root / GITONLY_EMBEDDINGS_CAPABILITY.package / "uv-receipt.toml"
    if _uv_receipt_has_embeddings_extra(receipt_path):
        return "verified"
    return embeddings_mode


def _persisted_embeddings_opted_out(target: Path) -> bool:
    """Return whether persisted state disables embeddings or is unreadable.

    Operator policy and ``embedding.env`` are separate durable inputs. Either
    explicit off signal wins over a historical verified install receipt. A
    malformed or unreadable policy/env is unknown and must fail closed for a
    noninteractive reinstall.
    """
    from workbay_protocol.embedding_policy import load_embeddings_policy

    from workbay_bootstrap.embedding_provision import embeddings_gate_disabled_from_file

    try:
        policy = load_embeddings_policy(target)
        if policy.status in {"unreadable", "malformed", "oversized", "invalid_value", "unsupported_schema"}:
            return True
        policy_off = policy.status == "ok" and policy.embeddings_policy == "off"
    except Exception:  # noqa: BLE001 - policy uncertainty must not opt in
        return True

    try:
        file_off = embeddings_gate_disabled_from_file(target)
    except Exception:  # noqa: BLE001 - unreadable or malformed gate fails closed
        return True
    return policy_off or file_off


def _prepare_state_for_remote_switch(
    target: Path,
    remote_url: str,
) -> tuple[str | None, str | None]:
    existing_remote_url = _load_existing_manifest_remote_url(target)
    if existing_remote_url is None or existing_remote_url == remote_url:
        return remote_url, None

    state_dir = target / ".task-state"
    backup_path: str | None = None
    if state_dir.exists():
        stamp = _utc_stamp()
        backup_root = target / RUNTIME_ROOT_DIRNAME / "state-backups" / stamp
        archive_target = backup_root / state_dir.name
        archive_target.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(state_dir), str(archive_target))
        backup_path = backup_root.relative_to(target).as_posix()

    # The old adjacent bootstrap manifest still points at the prior remote
    # until install writes the new one below. Skip the reuse guard for this
    # init only after moving the old runtime state out of the way.
    return None, backup_path


def _git_worktree_is_dirty(target: Path) -> bool:
    if not (target / ".git").exists():
        return False
    return bool(
        _git(
            "status",
            "--short",
            "--",
            ".",
            f":(exclude){'/'.join(CLONE_SUBDIR)}",
            cwd=target,
        ).strip()
    )


def _prune_empty_parent_dirs(root: Path, stop: Path) -> None:
    current = root.resolve()
    stop = stop.resolve()
    try:
        current.relative_to(stop)
    except ValueError:
        return
    while current != stop:
        try:
            current.rmdir()
        except OSError:
            return
        current = current.parent


def _reset_plugin_overrides(
    target: Path,
    override_root: Path | None,
    *,
    reset_overrides: bool,
    backup_overrides: bool,
) -> tuple[Path | None, str | None]:
    if not reset_overrides or override_root is None:
        return override_root, None

    override_root = override_root.resolve()
    if _git_worktree_is_dirty(target) and not backup_overrides:
        raise OverrideResetRequiresBackupError(
            "refusing to reset plugin overrides from a dirty git worktree without "
            "backup_overrides=True; commit/stash changes first or opt into backup preflight"
        )

    backup_path: str | None = None
    if backup_overrides:
        stamp = _utc_stamp()
        backup_root = target / RUNTIME_ROOT_DIRNAME / "override-backups" / stamp
        archive_target = backup_root / override_root.name
        archive_target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(override_root, archive_target)
        backup_path = backup_root.relative_to(target).as_posix()

    shutil.rmtree(override_root)
    _prune_empty_parent_dirs(override_root.parent, target)
    return None, backup_path


def _utc_stamp() -> str:
    """Return a filesystem-safe UTC timestamp (``YYYYMMDDTHHMMSSZ``).

    Shared by every archive/backup path so the stamp format is defined in
    exactly one place. Never invoked at import time — callers pass the
    resulting string into the path builders.
    """
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def _git(*args: str, cwd: Path | None = None) -> str:
    """Run ``git`` with the given args, returning stripped stdout."""
    cmd = ["git"]
    if cwd is not None:
        cmd.extend(["-C", str(cwd)])
    cmd.extend(args)
    from workbay_bootstrap.external import run_external

    result = run_external(
        cmd,
        call_class="git",
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def _resolve_ref_to_sha(clone: Path, remote_ref: str) -> str:
    """Resolve ``remote_ref`` against the just-fetched clone, preferring the
    fresh remote-tracking branch over any stale local ref.

    Resolution order:

     1. ``refs/remotes/origin/<ref>`` — picks up freshly fetched branch tips
         and avoids the stale local-branch trap that ``git checkout --detach
         <branch>`` falls into after ``fetch``.
    2. ``refs/tags/<ref>`` — tag refs.
    3. ``<ref>`` raw — last-resort for SHAs and exotic refspecs.

    A strict ``vX.Y.Z`` / ``refs/tags/vX.Y.Z`` release tag resolves ONLY in
    ``refs/tags/`` so a same-named branch can never shadow the release.
    """
    release = _canonical_release_tag(remote_ref)
    if release is not None:
        candidates: tuple[str, ...] = (f"refs/tags/{release[1]}",)
    else:
        candidates = (
            f"refs/remotes/origin/{remote_ref}",
            f"refs/tags/{remote_ref}",
            remote_ref,
        )
    for candidate in candidates:
        try:
            return _git("rev-parse", "--verify", f"{candidate}^{{commit}}", cwd=clone)
        except subprocess.CalledProcessError:
            continue
    raise RuntimeError(
        f"could not resolve remote_ref {remote_ref!r} in {clone} (tried remote-tracking branch, tag, and raw ref)"
    )


def _resolve_in_clone(clone: Path, relpath: str) -> Path:
    """Resolve a surface/asset path against the clone (delegates to harnesses)."""
    return resolve_in_clone(clone, relpath)


def _materialize_one_symlink(
    rel: str,
    remote_path: Path,
    target_path: Path,
    clone_resolved: Path,
    remote_subtree_prefix: str,
) -> dict[str, str]:
    """Materialize one ``target_path -> remote_path`` relative symlink.

    Encapsulates the idempotency / repoint / foreign-precedence rules so it
    can be applied to a whole surface or to a single carved child. Returns the
    manifest entry for ``rel``:

    - Target absent: create parent, symlink, record ``source='shared'``.
    - Target already a symlink resolving to the current source: leave it;
        record ``source='shared'`` (idempotent rerun path).
    - Target already a symlink that is a stale/broken bootstrap-owned link
        (stale pointer into our clone, or a dangling link naming a relocated
        ``.workbay/remote`` clone): repoint and record ``source='shared'``.
    - Target a foreign symlink (still resolving, or dangling but not naming our
        clone), or a real file/dir: leave it untouched and record
        ``source='local'`` so overlay precedence is honored.
    """
    expected_rel = os.path.relpath(remote_path, target_path.parent)
    target_is_directory = remote_path.is_dir()

    if target_path.is_symlink():
        raw_target = os.readlink(target_path)
        if os.path.isabs(raw_target):
            abs_target_str = os.path.normpath(raw_target)
        else:
            abs_target_str = os.path.normpath(os.path.join(str(target_path.parent), raw_target))
        try:
            resolved = target_path.resolve(strict=False)
        except OSError:
            resolved = None
        resolves_to_expected = resolved is not None and resolved == remote_path.resolve()
        if resolves_to_expected:
            return {"path": rel, "source": "shared"}
        if _is_repointable_bootstrap_symlink(target_path, abs_target_str, clone_resolved, remote_subtree_prefix):
            # Stale in-tree pointer, or a dangling bootstrap-owned link whose
            # target names a clone that no longer exists here (relocated
            # primary) — repoint to the current canonical location.
            target_path.unlink()
            target_path.parent.mkdir(parents=True, exist_ok=True)
            target_path.symlink_to(expected_rel, target_is_directory=target_is_directory)
            print(f"repointed: {rel}")
            return {"path": rel, "source": "shared"}
        # Foreign symlink — local content takes precedence.
        return {"path": rel, "source": "local"}

    if target_path.exists():
        return {"path": rel, "source": "local"}

    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.symlink_to(expected_rel, target_is_directory=target_is_directory)
    return {"path": rel, "source": "shared"}


def _raw_symlink_target_path(link_path: Path) -> str:
    raw_target = os.readlink(link_path)
    if os.path.isabs(raw_target):
        return os.path.normpath(raw_target)
    return os.path.normpath(os.path.join(str(link_path.parent), raw_target))


def _points_into_remote_subtree(
    abs_target_str: str,
    clone_resolved: Path,
    remote_subtree_prefix: str,
) -> bool:
    return abs_target_str == str(clone_resolved) or abs_target_str.startswith(remote_subtree_prefix)


def _is_repointable_bootstrap_symlink(
    target_path: Path,
    abs_target_str: str,
    clone_resolved: Path,
    remote_subtree_prefix: str,
) -> bool:
    """True when a surface symlink is a stale/broken bootstrap-owned link that
    should be repointed to the current clone.

    Single source of the repoint rule, shared by apply
    (:func:`_materialize_one_symlink`) and the drift guard (``adopt._link_drifts``)
    so they cannot disagree. Two cases:

    1. The link points lexically into our own clone subtree but does not resolve
       to the current source (a stale in-tree pointer).
    2. The link is *dangling* and its stale target names a ``.workbay/remote``
       clone — e.g. the primary was relocated, so the link points at a clone
       path that no longer exists here.

    A foreign symlink that still resolves is NOT repointable (local precedence);
    a dangling link whose target does not name our clone subtree is the
    operator's own broken link and is likewise left untouched.
    """
    if _points_into_remote_subtree(abs_target_str, clone_resolved, remote_subtree_prefix):
        return True
    if target_path.exists():
        try:
            resolved_str = str(target_path.resolve())
        except OSError:
            resolved_str = ""
        if resolved_str and _names_clone_subtree(resolved_str):
            if not _points_into_remote_subtree(resolved_str, clone_resolved, remote_subtree_prefix):
                return True
    return not target_path.exists() and _names_clone_subtree(abs_target_str)


def _names_clone_subtree(abs_target_str: str) -> bool:
    """True when ``abs_target_str`` names a bootstrap clone subtree.

    Matches ``.workbay/remote`` as consecutive path segments (never bare
    substrings).
    """
    parts = abs_target_str.split(os.sep)
    for runtime, remote in (CLONE_SUBDIR,):
        if any(parts[i] == runtime and parts[i + 1] == remote for i in range(len(parts) - 1)):
            return True
    return False


def _remove_bootstrap_owned_excluded_child(
    child_path: Path,
    clone_resolved: Path,
    remote_subtree_prefix: str,
) -> None:
    if not child_path.is_symlink():
        return
    if _points_into_remote_subtree(
        _raw_symlink_target_path(child_path),
        clone_resolved,
        remote_subtree_prefix,
    ):
        child_path.unlink()


def _lifecycle_hoist_children(surface: str) -> frozenset[str]:
    """Child names of ``surface`` that :data:`LIFECYCLE_HOISTS` owns.

    A carved surface must not symlink these children: the lifecycle hoist
    copies them as real files later in ``install()``, and recording a
    ``source='shared'`` symlink entry here would collide with that pass's
    ``source='lifecycle'`` entry for the same path.
    """
    children: set[str] = set()
    for _src_rel, dest_rel in LIFECYCLE_HOISTS:
        parent, _, child = dest_rel.rpartition("/")
        if parent == surface and child:
            children.add(child)
    return frozenset(children)


def _excluded_carved_children(surface: str) -> frozenset[str]:
    """Child names a carved ``surface`` must never materialize as per-child links.

    The single exclusion source shared by the enumerator
    (:func:`_carved_surface_children`) and the pre-materialize symlink cleanup
    (:func:`_prepare_carved_parent`), so the two can never disagree on what a
    carved surface excludes: the surface's own carve-outs
    (:data:`SURFACE_CHILD_EXCLUSIONS`), its lifecycle-hoisted children (copied as
    real files by the lifecycle pass, so a symlink here would collide), and
    compiled-bytecode / OS cruft (:data:`CARVED_CHILD_IGNORED_NAMES`).
    """
    return SURFACE_CHILD_EXCLUSIONS[surface] | _lifecycle_hoist_children(surface) | CARVED_CHILD_IGNORED_NAMES


def _carved_surface_children(surface: str, remote_path: Path) -> list[Path]:
    """Clone-side children of a carved ``surface`` that should be symlinked.

    Every child of ``remote_path`` (in name order) except those in
    :func:`_excluded_carved_children` — the single carve/exclusion source. Shared
    by the materializer (apply) and the drift guard (``--check``) via
    :func:`iter_expected_surface_targets`.
    """
    excluded = _excluded_carved_children(surface)
    return [child for child in sorted(remote_path.iterdir(), key=lambda p: p.name) if child.name not in excluded]


@dataclass(frozen=True)
class ExpectedSurfaceTarget:
    """One bootstrap-owned surface symlink that *should* exist in a target.

    ``rel`` is the manifest-relative path; ``remote_path`` is the clone-side
    source the link points at; ``target_path`` is where the link lives;
    ``carved_parent`` is the owning carved surface for a per-child link, else
    ``None`` for a whole-directory plain surface.
    """

    rel: str
    remote_path: Path
    target_path: Path
    carved_parent: str | None = None


def self_host_payload_root(target: Path) -> Path | None:
    """The live in-tree payload root when ``target`` self-hosts workbay-system.

    Self-host means the target repo IS the overlay source: it ships the
    payload at ``packages/workbay-system/workbay_system/payload``. Returns
    ``None`` for ordinary consumers (the overwhelmingly common case), keeping
    their single-clone mount behavior untouched.

    Public so the ``bootstrap-surfaces`` self-host path (implementation note) can gate on
    the same payload-root resolution this module uses internally; the private
    alias below preserves the historical module-local call sites.
    """
    payload = target / WORKBAY_SYSTEM_PAYLOAD_SUBDIR
    return payload if payload.is_dir() else None


# Historical private alias — internal call sites predate the public promotion.
_self_host_payload_root = self_host_payload_root


def iter_expected_surface_targets(target: Path, clone: Path) -> list[ExpectedSurfaceTarget]:
    """Enumerate the bootstrap-owned surface symlink targets for ``target``.

    This is the **single source** of the surface / carve / exclusion
    enumeration, consumed by both the materializer (:func:`_materialize_surfaces`,
    apply) and the adopt drift guard (``adopt._compute_drift``, ``--check``) so
    the two cannot desync — the root cause of the two false-drift bugs fixed on
    the implementation note branch. Each entry is one expected ``target_path ->
    remote_path`` symlink: a whole-directory link for a plain surface, or one
    per non-excluded child for a carved surface. Surfaces absent in the clone
    are skipped (never recorded). It does not inspect the target's current
    state — per-target idempotency / foreign-precedence stays in
    :func:`_materialize_one_symlink` (apply) and ``_link_drifts`` (check).

    internal (self-host mount repoint): when ``target`` itself ships
    the workbay-system payload, every shared surface that exists in the
    LIVE in-tree payload mounts from there instead of the ``.workbay/remote``
    clone — a payload edit can then never skew against a stale clone mount
    (the terminal-guard incident substrate); same-snapshot coherence holds by
    construction. Consumers without an in-tree payload keep the single-clone
    mounts byte-identical. Because apply and the drift guard share this
    enumeration, the stale-clone-link repoint rule in
    :func:`_materialize_one_symlink` performs the receipted migration
    (``repointed:`` audit line) from the original clone symlink, and the
    Phase-0 hand-repointed payload symlink is already the expected state
    (idempotent, no audit line).
    """
    results: list[ExpectedSurfaceTarget] = []
    self_host_payload = _self_host_payload_root(target)
    for surface in SHARED_SURFACES:
        remote_path = _resolve_in_clone(clone, surface)
        if self_host_payload is not None:
            live_path = self_host_payload / surface
            if live_path.exists():
                remote_path = live_path
        if not remote_path.exists():
            continue
        if surface in SURFACE_CHILD_EXCLUSIONS:
            for child in _carved_surface_children(surface, remote_path):
                results.append(
                    ExpectedSurfaceTarget(
                        f"{surface}/{child.name}",
                        child,
                        target / surface / child.name,
                        carved_parent=surface,
                    )
                )
        else:
            results.append(ExpectedSurfaceTarget(surface, remote_path, target / surface))
    return results


def _prepare_carved_parent(
    surface: str,
    target_path: Path,
    clone_resolved: Path,
    remote_subtree_prefix: str,
) -> dict[str, str] | None:
    """Prep a carved surface's parent dir before its children are symlinked.

    Returns a ``{'path': surface, 'source': 'local'}`` manifest entry when the
    parent is foreign / real local content — the caller then skips its children
    (local precedence). Otherwise ensures the parent is a real directory
    (replacing a legacy whole-directory symlink into our own clone) and removes
    any bootstrap-owned symlinks for now-excluded children, then returns
    ``None``.
    """
    if target_path.is_symlink():
        if _points_into_remote_subtree(
            _raw_symlink_target_path(target_path),
            clone_resolved,
            remote_subtree_prefix,
        ):
            # Legacy whole-directory symlink into our own clone — replace
            # with a real directory so the excluded children can be carved.
            target_path.unlink()
            print(f"carved: {surface}")
        else:
            # Foreign symlink: local content wins, leave untouched.
            return {"path": surface, "source": "local"}
    elif target_path.exists() and not target_path.is_dir():
        # A real file where a directory surface is expected — foreign/local.
        return {"path": surface, "source": "local"}

    target_path.mkdir(parents=True, exist_ok=True)
    excluded = _excluded_carved_children(surface)
    for child_name in excluded:
        _remove_bootstrap_owned_excluded_child(
            target_path / child_name,
            clone_resolved,
            remote_subtree_prefix,
        )
    return None


def _materialize_surfaces(target: Path, clone: Path) -> list[dict[str, str]]:
    """Symlink each known shared surface from ``clone`` into ``target``.

    Driven by :func:`iter_expected_surface_targets` (the shared enumeration), so
    apply and ``--check`` cannot disagree on which targets are bootstrap-owned.
    A plain surface is a single whole-directory symlink; a carved surface
    (listed in :data:`SURFACE_CHILD_EXCLUSIONS`) becomes a real directory whose
    non-excluded children are symlinked individually. Carved parents are prepped
    once via :func:`_prepare_carved_parent`; a foreign parent wins (local
    precedence) and its children are skipped. See :func:`_materialize_one_symlink`
    for the per-target idempotency / repoint / foreign-precedence rules.

    A carved surface whose children are *all* excluded yields no enumeration
    entries, so its parent is intentionally not prepped (no real dir created) —
    this matches the drift guard, which likewise expects nothing for it. The two
    real carved surfaces always ship non-excluded children, so this is a
    theoretical edge, not a live path.
    """

    materialized: list[dict[str, str]] = []
    clone_resolved = clone.resolve()
    remote_subtree_prefix = str(clone_resolved) + os.sep

    # carved surface -> True when its parent is foreign (skip its children).
    carved_parent_is_foreign: dict[str, bool] = {}

    for expected in iter_expected_surface_targets(target, clone):
        parent = expected.carved_parent
        if parent is not None:
            if parent not in carved_parent_is_foreign:
                local_entry = _prepare_carved_parent(parent, target / parent, clone_resolved, remote_subtree_prefix)
                carved_parent_is_foreign[parent] = local_entry is not None
                if local_entry is not None:
                    materialized.append(local_entry)
            if carved_parent_is_foreign[parent]:
                continue

        materialized.append(
            _materialize_one_symlink(
                expected.rel,
                expected.remote_path,
                expected.target_path,
                clone_resolved,
                remote_subtree_prefix,
            )
        )

    return materialized


def _existing_surface_sources(target: Path) -> dict[str, str]:
    """Read the current receipt's surface source map, if a receipt exists."""
    payload = _read_manifest_for_install(target)
    if payload is None:
        return {}
    surfaces = payload.get("surfaces")
    if not isinstance(surfaces, list):
        return {}
    sources: dict[str, str] = {}
    for entry in surfaces:
        if not isinstance(entry, dict):
            continue
        path = entry.get("path")
        source = entry.get("source")
        if isinstance(path, str) and isinstance(source, str):
            sources[path] = source
    return sources


# Bytecode is interpreter-owned state, never part of an installed payload.
_COPY_IGNORE_BYTECODE = shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo")


def _copy_surface_entry(
    src: Path,
    dest: Path,
    rel: str,
    *,
    previous_sources: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Copy one surface (file or whole directory) from a package data root.

    ``shutil.copy2``/``copytree`` preserve file modes, so executable hook
    scripts keep their ``0o755`` bit. Receipt-owned ``source=shared`` copies are
    replaced for idempotent reruns. Preexisting destinations identical to the
    current payload are recorded as ``shared`` without rewriting so
    :func:`_annotate_surface_provenance` can attach the real key; divergent
    local files/directories, foreign symlinks, special nodes, and
    executable/traversal-bit mismatches stay local and untouched.
    Unreadable destinations fail closed as local. Path/name similarity is
    not identity.
    """
    previously_shared = (previous_sources or {}).get(rel) == "shared"
    if dest.is_symlink():
        if not previously_shared:
            return {"path": rel, "source": "local"}
        dest.unlink()
    elif dest.exists():
        if not previously_shared:
            if _payload_identical(src, dest):
                return {"path": rel, "source": "shared"}
            return {"path": rel, "source": "local"}
        if dest.is_dir():
            shutil.rmtree(dest)
        else:
            dest.unlink()
    dest.parent.mkdir(parents=True, exist_ok=True)
    if src.is_dir():
        shutil.copytree(src, dest, ignore=_COPY_IGNORE_BYTECODE)
    else:
        shutil.copy2(src, dest)
    return {"path": rel, "source": "shared"}


def _carved_parent_has_managed_children(surface: str, previous_sources: Mapping[str, str]) -> bool:
    prefix = surface + "/"
    return any(path.startswith(prefix) and source == "shared" for path, source in previous_sources.items())


class UnownedReviewSurfaceConflict(RuntimeError):
    """A legacy receipt cannot authorize an unknown review gate implementation."""


def _materialize_surfaces_copy(
    target: Path,
    source_root: Path,
    *,
    previous_sources: Mapping[str, str] | None = None,
) -> list[dict[str, str]]:
    """Copy each known shared surface from the package data root into target.

    The package delivery source has no clone to symlink into and runs in an
    ephemeral env, so surfaces are **copied** (the git-overlay path symlinks).
    Carved surfaces drop the same excluded children as the symlink path; the
    carve/exclusion rule is single-sourced via :func:`_carved_surface_children`
    so this copy path cannot desync from :func:`_materialize_surfaces`. A real
    plain surface already present in the target is left untouched and treated
    as local unless it is identical to the current payload, in which case it
    is recorded as shared so provenance annotation can fire; foreign symlinks
    stay local. A carved parent that is a real directory is **merged** child
    by child (each child gets :func:`_copy_surface_entry`'s per-path
    precedence), matching :func:`_prepare_carved_parent` on the git_overlay
    path.
    """
    materialized: list[dict[str, str]] = []
    previous_sources = previous_sources or {}
    # Check before copying any surface so failed migration preserves the receipt
    # and consumer customizations. Explicit local overrides remain authorized.
    recorded_paths = read_review_surface_receipt(target)
    if isinstance(recorded_paths, ReviewSurfaceUnknown):
        ownership = recorded_paths
    else:
        ownership = classify_review_surfaces(target, source_root, recorded_paths)
    if isinstance(ownership, ReviewSurfaceConflict):
        paths = " ".join(ownership.paths)
        raise UnownedReviewSurfaceConflict(
            f"unowned_review_surface_conflict: {paths}; preserve these files "
            "as explicit local overrides in the receipt, or move them aside "
            "and rerun update to install the shared payload"
        )
    if isinstance(ownership, ReviewSurfaceUnknown):
        raise UnownedReviewSurfaceConflict(f"review_surface_ownership_unknown: {ownership.cause}")
    for surface in SHARED_SURFACES:
        src = _resolve_in_clone(source_root, surface)
        if not src.exists():
            continue
        dest = target / surface
        if surface in SURFACE_CHILD_EXCLUSIONS:
            previously_managed = previous_sources.get(surface) == "shared" or _carved_parent_has_managed_children(
                surface, previous_sources
            )
            if dest.is_symlink() or (dest.exists() and not dest.is_dir()):
                # Foreign symlink / non-dir file where the carved dir belongs:
                # local precedence wins unless a prior receipt owned this
                # parent (mirrors _prepare_carved_parent on git_overlay).
                if not previously_managed:
                    materialized.append({"path": surface, "source": "local"})
                    continue
                dest.unlink()
            # A pre-existing real directory is merged, never skipped wholesale:
            # each child falls through to _copy_surface_entry's per-path
            # precedence, so consumer files keep winning path by path while
            # managed children still land on first install.
            dest.mkdir(parents=True, exist_ok=True)
            for child in _carved_surface_children(surface, src):
                materialized.append(
                    _copy_surface_entry(
                        child,
                        dest / child.name,
                        f"{surface}/{child.name}",
                        previous_sources=previous_sources,
                    )
                )
        else:
            materialized.append(
                _copy_surface_entry(
                    src,
                    dest,
                    surface,
                    previous_sources=previous_sources,
                )
            )
    return materialized


def _package_source_root(package_root: Path | None) -> Path:
    """Resolve the workbay-system overlay payload root for the package source.

    Uses an explicit ``package_root`` (tests / pinned installs) when given,
    otherwise the installed ``workbay_system`` distribution's data root.
    """
    if package_root is not None:
        return Path(package_root).resolve()
    try:
        from workbay_system import data_root  # type: ignore[import-not-found]
    except ImportError as exc:
        raise FileNotFoundError(
            "source='package' requires the workbay-system distribution to be "
            "installed (import workbay_system failed); install it or pass "
            "package_root explicitly."
        ) from exc
    return Path(data_root()).resolve()


def _package_version(source_root: Path) -> str:
    """Return the installed workbay-system version (distribution metadata),
    falling back to a stable local marker when metadata is unavailable."""
    try:
        return importlib_metadata.version("workbay-system")
    except Exception:  # noqa: BLE001
        return "0.0.0+local"


# The `workbay` front door is the version anchor: its metadata carries the
# exact `==` member pins. (workbay-stack was retired.)
STACK_DISTRIBUTION = "workbay"
_STACK_PIN_RE = re.compile(r"^\s*([A-Za-z0-9._-]+)\s*==\s*([^\s;]+)\s*$")


def _stack_provenance() -> tuple[str | None, str | None, dict[str, str] | None]:
    """Detect the installed ``workbay`` version anchor (implementation note).

    Returns ``(distribution, version, members)`` where ``members`` maps each
    member distribution to the exact version the installed anchor's metadata
    pins (``Requires-Dist: name==X.Y.Z``). All ``None`` when the anchor is
    not installed — legacy consumers keep their pre-stack manifest shape.
    Non-pin requirements (ranges, extras, markers) are ignored: the anchor's
    contract is exact pins only.
    """
    try:
        version = importlib_metadata.version(STACK_DISTRIBUTION)
    except importlib_metadata.PackageNotFoundError:
        return None, None, None
    members: dict[str, str] = {}
    for requirement in importlib_metadata.requires(STACK_DISTRIBUTION) or []:
        match = _STACK_PIN_RE.match(requirement)
        if match:
            members[match.group(1)] = match.group(2)
    return STACK_DISTRIBUTION, version, members


_STACK_SOURCE_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


def _stack_source_from_direct_url(data: object) -> StackSource:
    """Derive the manifest ``stack_source`` object from a parsed PEP 610
    ``direct_url.json`` payload (REQUEST 2026-08-23).

    Returns ``{"ref": ..., "sha": ..., "resolved_from": "git|local|unknown"}``
    with ``ref``/``sha`` present only when known/resolvable: a git install
    records the requested revision and the 40-char commit SHA pip/uv already
    resolved; a local (``file://``) install records the source URL; anything
    else — no direct URL (index install), malformed payload — degrades to
    ``{"resolved_from": "unknown"}``. Pure function, never raises.
    """
    if not isinstance(data, Mapping):
        return {"resolved_from": "unknown"}
    url = data.get("url")
    vcs_info = data.get("vcs_info")
    if isinstance(vcs_info, Mapping) and vcs_info.get("vcs") == "git":
        source: StackSource = {"resolved_from": "git"}
        ref = vcs_info.get("requested_revision")
        if isinstance(ref, str) and ref:
            source["ref"] = ref
        sha = vcs_info.get("commit_id")
        if isinstance(sha, str) and _STACK_SOURCE_SHA_RE.match(sha):
            source["sha"] = sha
        return source
    if isinstance(url, str) and url.startswith("file://"):
        return {"resolved_from": "local", "ref": url}
    return {"resolved_from": "unknown"}


def _distribution_git_source(dist_name: str) -> StackSource:
    """``stack_source``-shaped provenance for any installed distribution.

    Reads the distribution's on-disk ``direct_url.json`` — information the
    installer already resolved — so this NEVER makes a network call and never
    raises: any failure degrades to ``{"resolved_from": "unknown"}``.
    """
    try:
        dist = importlib_metadata.distribution(dist_name)
    except importlib_metadata.PackageNotFoundError:
        return {"resolved_from": "unknown"}
    try:
        raw = dist.read_text("direct_url.json")
        data = json.loads(raw) if raw else None
    except Exception:  # noqa: BLE001 - degrade, never fail the install
        data = None
    return _stack_source_from_direct_url(data)


def _stack_source() -> StackSource:
    """``stack_source`` for the installed stack anchor (implementation note)."""
    return _distribution_git_source(STACK_DISTRIBUTION)


# ---------------------------------------------------------------------------
# Monotonic update guard (SECD-03 / CON-11 / DATA-14 / SECD-05)
# ---------------------------------------------------------------------------

# Strict repo release tags only (``v0.2.4`` / ``refs/tags/v0.2.4``). Python
# distribution versions (``0.3.119``), branches, SHAs and pre-releases never
# match: CHANGELOG ``v0.2.4`` ships distribution ``0.3.119``, so the two
# sequences are never compared. ``[0-9]`` keeps the match ASCII-only.
_RELEASE_TAG_RE = re.compile(r"(?:refs/tags/)?v([0-9]+)\.([0-9]+)\.([0-9]+)")
UPDATE_ALLOW_DOWNGRADE_ENV = "WORKBAY_UPDATE_ALLOW_DOWNGRADE"
_PEP508_NAME_PREFIX_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*(?:\[[^\]]*\])?\s*@\s*")

ReleaseFloor = tuple[tuple[int, int, int], str, str]


def _canonical_release_tag(ref: object) -> tuple[tuple[int, int, int], str] | None:
    """Return ``((X, Y, Z), tag)`` for a strict ``vX.Y.Z`` repo release tag.

    ``tag`` is the bare tag name (``refs/tags/`` stripped) so it names the
    exact ref git stores.
    """
    if not isinstance(ref, str):
        return None
    match = _RELEASE_TAG_RE.fullmatch(ref)
    if match is None:
        return None
    major, minor, patch = (int(group) for group in match.groups())
    return (major, minor, patch), ref.removeprefix("refs/tags/")


def _parse_release_semver(ref: object) -> tuple[int, int, int] | None:
    canonical = _canonical_release_tag(ref)
    return canonical[0] if canonical is not None else None


class UpdateDowngradeRefusedError(ValueError):
    """Update refused before mutation: downgrade, race, or unparseable pin.

    ``diagnostic`` is URL-free: strict tags, fixed source labels, and the
    supported overrides only (downgrade reasons only).
    """

    _NOT_OVERRIDABLE = frozenset({"source_kind_changed", "ledger_changed", "unparseable_git_spec"})

    def __init__(self, reason: str, *, ref: str, ref_source: str, floor: ReleaseFloor | None) -> None:
        overridable = reason not in self._NOT_OVERRIDABLE
        self.reason = reason
        self.diagnostic: dict[str, object] = {
            "reason": reason,
            "ref": ref,
            "ref_source": ref_source,
            "floor": floor[1] if floor else None,
            "floor_source": floor[2] if floor else None,
            "overridable": overridable,
        }
        detail = f"update refused ({reason}): {ref_source} {ref!r}"
        if floor:
            detail += f" is below release floor {floor[1]!r} ({floor[2]})"
        if overridable:
            self.diagnostic["allow_downgrade_arg"] = "allow_downgrade=True"
            self.diagnostic["allow_downgrade_env"] = f"{UPDATE_ALLOW_DOWNGRADE_ENV}=1"
            detail += f"; to downgrade deliberately pass allow_downgrade=True or set {UPDATE_ALLOW_DOWNGRADE_ENV}=1"
        else:
            detail += "; nothing was changed, re-run update"
        super().__init__(detail)


def _source_release_tag(source: object) -> object:
    """The requested ref of a git ``stack_source``-shaped mapping, else None."""
    if isinstance(source, Mapping) and source.get("resolved_from") == "git":
        return source.get("ref")
    return None


def _higher_floor(floor: ReleaseFloor | None, ref: object, label: str) -> ReleaseFloor | None:
    canonical = _canonical_release_tag(ref)
    if canonical is None or (floor is not None and canonical[0] <= floor[0]):
        return floor
    return canonical[0], canonical[1], label


def _release_floor(manifest: Mapping[str, object], source_kind: str) -> ReleaseFloor | None:
    """Highest strict repo release tag across runtime + ledger provenance."""
    floor: ReleaseFloor | None = None
    for ref, label in (
        (_source_release_tag(_distribution_git_source(STACK_DISTRIBUTION)), "runtime direct_url.json"),
        (_source_release_tag(_distribution_git_source("workbay-system")), "workbay-system direct_url.json"),
        (_source_release_tag(manifest.get("stack_source")), "ledger stack_source"),
    ):
        floor = _higher_floor(floor, ref, label)
    if source_kind == "git_overlay":
        floor = _higher_floor(floor, manifest.get("remote_ref"), "ledger remote_ref")
    return floor


def _guard_release_ref(ref: object, floor: ReleaseFloor | None, *, ref_source: str, reason: str = "downgrade") -> None:
    canonical = _canonical_release_tag(ref)
    if floor is not None and canonical is not None and canonical[0] < floor[0]:
        raise UpdateDowngradeRefusedError(reason, ref=canonical[1], ref_source=ref_source, floor=floor)


def _extract_git_spec_ref(spec: str) -> tuple[bool, str | None]:
    """Return ``(is_git_spec, ref)`` for a member spec (pip ``@rev`` semantics).

    Handles ``https``/``http``/``ssh``/``file`` URLs and scp shorthand; the
    authority (and its userinfo ``@``) is never mistaken for the ref.
    """
    text = spec.strip()
    prefix = _PEP508_NAME_PREFIX_RE.match(text)
    if prefix is not None:
        text = text[prefix.end() :]
    if not text.startswith("git+"):
        return False, None
    url = text[len("git+") :].split("#", 1)[0].split("?", 1)[0]
    if "://" in url:
        rest = url.split("://", 1)[1]
        slash = rest.find("/")
        path = rest[slash:] if slash >= 0 else ""
    else:
        path = url.split(":", 1)[1] if ":" in url else ""
    if "@" not in path:
        return True, None
    ref = path.rpartition("@")[2]
    return True, ref or None


def _guard_member_specs(member_specs: Mapping[str, str], floor: ReleaseFloor | None) -> None:
    """Refuse unparseable git specs always; refuse older release tags vs ``floor``."""
    for name, spec in sorted(member_specs.items()):
        is_git, ref = _extract_git_spec_ref(spec)
        if not is_git:
            continue
        if ref is None:
            raise UpdateDowngradeRefusedError(
                "unparseable_git_spec", ref="<unparseable>", ref_source=f"member spec {name}", floor=floor
            )
        _guard_release_ref(ref, floor, ref_source=f"member spec {name}")


def _enforce_monotonic_update(
    target: Path,
    locked: Mapping[str, object],
    *,
    source: str,
    requested_pin: tuple[str | None, str | None],
    remote_url: str | None,
    remote_ref: str | None,
    package_root: Path | None,
    mcp_servers: object,
    allow_downgrade: bool | None,
) -> tuple[bool, dict[str, str] | None, str | None]:
    """Run under ``_lock_install_writer`` against the locked ledger, pre-mutation.

    Returns ``(resolved, member_specs, advanced_ref)``: when ``resolved`` the
    git-only member specs were resolved (and checked) here and must be used
    verbatim. ``advanced_ref`` is set only on a package-mode forward upgrade
    (see :func:`_forward_upgrade_closure_ref`) and replaces the carried-forward
    ``gitonly_closure_ref`` so the ledger records the release actually
    installed; otherwise it is ``None`` and the pin is carried forward as is.
    """
    from workbay_bootstrap.subcommands import _persisted_gitonly_closure_pin

    locked_kind = str(locked.get("source_kind") or "git_overlay")
    if locked_kind != source:
        raise UpdateDowngradeRefusedError(
            "source_kind_changed", ref=locked_kind, ref_source="locked ledger source_kind", floor=None
        )
    allow = allow_downgrade if allow_downgrade is not None else os.environ.get(UPDATE_ALLOW_DOWNGRADE_ENV) == "1"
    floor = None if allow else _release_floor(locked, locked_kind)
    if source == "git_overlay":
        _guard_release_ref(remote_ref, floor, ref_source="--remote-ref")
        return False, None, None
    if source != "package":
        return False, None, None
    locked_url, locked_ref = _persisted_gitonly_closure_pin(locked)
    if tuple(requested_pin) != (locked_url, locked_ref):
        raise UpdateDowngradeRefusedError(
            "ledger_changed", ref="<changed>", ref_source="ledger gitonly closure pin", floor=None
        )
    # The ledger floor for the installed payload is the highest release the
    # ledger already records: the stack_source AND the git-only closure pin.
    # An installed runtime below either is a real downgrade (SECD-05).
    ledger_floor: ReleaseFloor | None = None
    if not allow:
        ledger_floor = _higher_floor(None, _source_release_tag(locked.get("stack_source")), "ledger stack_source")
        ledger_floor = _higher_floor(ledger_floor, locked_ref, "ledger gitonly_closure_ref")
    payload_sources = [(STACK_DISTRIBUTION, "runtime direct_url.json")]
    if package_root is None:
        # An explicit package_root is a local directory override (no git tag);
        # the payload materialized is then not the installed workbay-system.
        payload_sources.append(("workbay-system", "workbay-system direct_url.json"))
    for dist_name, label in payload_sources:
        ref = _source_release_tag(_distribution_git_source(dist_name))
        _guard_release_ref(ref, ledger_floor, ref_source=label, reason="runtime_downgrade")
    # Past the runtime guard: the installed release is not below the ledger.
    # A forward upgrade advances the closure pin to the installed release;
    # any other pin is carried forward and still checked against the floor.
    advanced_ref = _forward_upgrade_closure_ref(locked, locked_ref)
    closure_ref = advanced_ref if advanced_ref is not None else locked_ref
    _guard_release_ref(closure_ref, floor, ref_source="ledger gitonly_closure_ref")
    if advanced_ref is not None:
        remote_ref = advanced_ref
        # Member specs must resolve at (never below) the upgraded release,
        # even when the floor itself was overridden.
        floor = _higher_floor(floor, advanced_ref, "installed release (advanced gitonly_closure_ref)")
    if not (isinstance(mcp_servers, Mapping) and mcp_servers and _mcp_specs_use_launch_shim(mcp_servers)):
        return False, None, advanced_ref
    member_specs = _resolve_gitonly_member_specs(
        target, source_kind="package", remote_url=remote_url, remote_ref=remote_ref
    )
    if member_specs:
        _guard_member_specs(member_specs, floor)
    return True, member_specs, advanced_ref


def _forward_upgrade_closure_ref(locked: Mapping[str, object], locked_ref: object) -> str | None:
    """The installed release tag a package ``gitonly_closure_ref`` advances to, else ``None``.

    Advances only on an unambiguous forward upgrade (DATA-14 / SECD-05):

    * the ledger pin is a strict ``vX.Y.Z`` release tag (a branch / SHA pin is
      an operator choice and is never rewritten);
    * the installed ``workbay`` and ``workbay-system`` ``direct_url.json``
      both report the *same* strict release tag (one installed release, not a
      mixed or untagged runtime);
    * that tag is strictly above the ledger pin and not below the ledger
      ``stack_source``.

    Never returns a tag below the ledger pin, so ``allow_downgrade`` can never
    rewrite the pin downward.
    """
    pin = _canonical_release_tag(locked_ref)
    if pin is None:
        return None
    runtime = _canonical_release_tag(_source_release_tag(_distribution_git_source(STACK_DISTRIBUTION)))
    system = _canonical_release_tag(_source_release_tag(_distribution_git_source("workbay-system")))
    if runtime is None or system is None or runtime[0] != system[0] or runtime[0] <= pin[0]:
        return None
    stack = _canonical_release_tag(_source_release_tag(locked.get("stack_source")))
    if stack is not None and runtime[0] < stack[0]:
        return None
    return runtime[1]


def _stack_member_drift_findings(
    manifest: Mapping[str, object],
    *,
    version_lookup: Any | None = None,
) -> list[dict[str, str]]:
    """Return installed-version drift for the package stack recorded in manifest."""
    if manifest.get("source_kind") != "package":
        return []
    stack_distribution = manifest.get("stack_distribution")
    if not stack_distribution:
        return []
    if version_lookup is None:
        version_lookup = importlib_metadata.version

    expected: dict[str, str] = {str(stack_distribution): str(manifest.get("stack_version") or "")}
    members = manifest.get("stack_members")
    if isinstance(members, dict):
        expected.update({str(k): str(v) for k, v in members.items()})

    findings: list[dict[str, str]] = []
    for distribution in sorted(expected):
        want = expected[distribution]
        try:
            have = version_lookup(distribution)
        except importlib_metadata.PackageNotFoundError:
            have = None
        if have is None:
            findings.append(
                {
                    "kind": "stack_drift",
                    "path": distribution,
                    "detail": (f"{distribution} not installed (stack requires {want})"),
                }
            )
        elif want and have != want:
            findings.append(
                {
                    "kind": "stack_drift",
                    "path": distribution,
                    "detail": (f"installed {have} != stack-required {want}"),
                }
            )
    return findings


def _enforce_stack_member_convergence(
    manifest: Mapping[str, object],
    *,
    allow_member_skew: bool = False,
    version_lookup: Any | None = None,
) -> None:
    """Fail package install/update when installed stack members do not match pins."""
    if allow_member_skew:
        return
    findings = _stack_member_drift_findings(manifest, version_lookup=version_lookup)
    if not findings:
        return
    lines = [
        "refusing to write a mixed workbay package stack; "
        "upgrade/converge the workbay package set and re-run "
        "`make workbay-update` (or `workbay-bootstrap update`). "
        "Use --allow-member-skew only for intentional development skew."
    ]
    lines.extend(f"- {f['path']}: {f['detail']}" for f in findings)
    raise BootstrapManifestValidationError("\n".join(lines))


def _prepare_generated_surfaces(target: Path, clone: Path) -> list[dict[str, str]]:
    """Ensure each per-agent generated surface exists as a real directory.

    Pre-existing symlinks pointing into the clone (left over from the
    pre-Plan-0002 overlay model where these surfaces were shared
    symlinks) are replaced with empty directories so the generator can
    write into them. Pre-existing real local content is preserved —
    the operator may have intentionally placed local overrides there;
    the generator's per-file write logic will only replace the files
    it owns.
    """
    materialized: list[dict[str, str]] = []
    clone_resolved = clone.resolve()

    for surface in GENERATED_SURFACES:
        target_path = target / surface

        if target_path.is_symlink():
            try:
                resolved = target_path.resolve(strict=False)
            except OSError:
                resolved = None
            points_into_clone = resolved is not None and str(resolved).startswith(str(clone_resolved) + os.sep)
            broken = resolved is not None and not target_path.exists()
            if points_into_clone or broken:
                # Legacy overlay symlink, or a dangling symlink whose
                # target is gone — replace with a real directory so the
                # generator can write into it. (A dangling symlink also
                # blocks the mkdir below, since lexists() is True.)
                target_path.unlink()
                target_path.mkdir(parents=True, exist_ok=True)
            # Foreign live symlinks are left alone (operator chose them);
            # the generator will write through them into wherever they point.

        elif not target_path.exists():
            target_path.mkdir(parents=True, exist_ok=True)

        materialized.append({"path": surface, "source": "generated"})

    return materialized


def _prepare_generator_ledger_surfaces(clone: Path) -> list[dict[str, str]]:
    """Record generator inputs in the install manifest surface ledger."""
    entries: list[dict[str, str]] = []
    for rel in GENERATOR_LEDGER_SURFACES:
        if _resolve_in_clone(clone, rel).exists():
            entries.append({"path": rel, "source": "shared"})
    return entries


def _prepare_plugin_generated_surfaces(target: Path, clone: Path, override_root: Path | None) -> list[dict[str, str]]:
    """Record generated plugin trees that install materializes for this target."""
    generator_script = _resolve_in_clone(clone, GENERATOR_SCRIPT)
    manifest_path = _resolve_in_clone(clone, GENERATOR_MANIFEST)
    if not generator_script.is_file() or not manifest_path.is_file():
        return []

    entries = [
        {
            "path": Path(*PLUGIN_GENERATED_ROOT, "base").as_posix(),
            "source": "generated",
        },
        {
            "path": Path(*PLUGIN_GENERATED_ROOT, "effective").as_posix(),
            "source": "generated",
        },
    ]
    return entries


def _plugin_override_root_from_manifest(target: Path, manifest: Mapping[str, object] | None) -> Path | None:
    if manifest is None:
        return None
    raw_path = manifest.get("plugin_overrides_path")
    if not isinstance(raw_path, str) or not raw_path:
        return None
    candidate = Path(raw_path)
    if not candidate.is_absolute():
        candidate = target / candidate
    candidate = candidate.resolve()
    if (candidate / PLUGIN_OVERRIDE_MANIFEST).is_file():
        return candidate
    return None


def _plugin_override_root_manifest_path(target: Path, override_root: Path | None) -> str | None:
    if override_root is None:
        return None
    try:
        return override_root.relative_to(target).as_posix()
    except ValueError:
        return override_root.as_posix()


def _discover_plugin_override_root(
    target: Path,
    *,
    manifest: Mapping[str, object] | None = None,
    plugin_overrides: Path | None = None,
) -> Path | None:
    if plugin_overrides is not None:
        candidate = Path(plugin_overrides).expanduser().resolve()
        manifest_path = candidate / PLUGIN_OVERRIDE_MANIFEST
        if not manifest_path.is_file():
            raise FileNotFoundError(f"plugin override manifest not found: {manifest_path}")
        return candidate

    manifest_root = _plugin_override_root_from_manifest(target, manifest)
    if manifest_root is not None:
        return manifest_root

    override_root = target.joinpath(*PLUGIN_OVERRIDE_ROOT)
    if (override_root / PLUGIN_OVERRIDE_MANIFEST).is_file():
        return override_root

    # internal: an adopted linked worktree shares the primary's generated
    # plugin trees via the adopt symlink at .workbay/generated, but the
    # (untracked) override root only exists in the primary checkout. Any
    # recompose from the worktree writes THROUGH the symlink into the
    # primary's effective tree, so it must use the primary's overrides —
    # otherwise repair/update silently strip them to passthrough.
    adopt_owner = _adopt_primary_root(target)
    if adopt_owner is not None:
        owner_root = adopt_owner.joinpath(*PLUGIN_OVERRIDE_ROOT)
        if (owner_root / PLUGIN_OVERRIDE_MANIFEST).is_file():
            return owner_root
    return None


def _adopt_primary_root(target: Path) -> Path | None:
    """Resolve the primary repo root when ``target`` is an adopted linked
    worktree whose ``.workbay/generated`` is the adopt-managed symlink into
    the primary. Returns None for a primary (real directory) or an
    unmaterialized worktree."""
    generated = target / RUNTIME_ROOT_DIRNAME / "generated"
    if not generated.is_symlink():
        return None
    resolved = generated.resolve(strict=False)
    owner = resolved.parent.parent
    if owner.resolve() == target.resolve():
        return None
    return owner


def _render_plugin_override_lock(
    override_root: Path,
    remote_sha: str,
    accept_provenance: dict[str, dict[str, str]] | None = None,
) -> str:
    from workbay_protocol.bootstrap import PluginOverrideLock

    from workbay_bootstrap.claude_settings import load_plugin_override_manifest

    loaded_manifest = load_plugin_override_manifest(override_root)
    manifest = loaded_manifest.manifest
    if manifest is None:
        raise FileNotFoundError(override_root / PLUGIN_OVERRIDE_MANIFEST)
    components: list[dict[str, object]] = []

    # internal: accept-upstream provenance is durable lock state — re-rendering
    # the lock (every install/update) must carry existing entries forward, and
    # an explicit accept event overrides the carried value for that skill.
    existing_accepts: dict[tuple[str, str], dict[str, str]] = {}
    existing_lock_path = override_root / PLUGIN_OVERRIDE_LOCK
    if existing_lock_path.is_file():
        try:
            existing_payload = json.loads(existing_lock_path.read_text())
        except json.JSONDecodeError:
            existing_payload = {}
        for entry in existing_payload.get("components", []):
            if not isinstance(entry, dict):
                continue
            provenance = entry.get("last_accept_upstream")
            kind = entry.get("component_kind")
            name = entry.get("name")
            if isinstance(provenance, dict) and isinstance(kind, str) and isinstance(name, str):
                existing_accepts[(kind, name)] = provenance

    for name, override in sorted(manifest.components.skills.items()):
        entry: dict[str, object] = {
            "component_kind": "skill",
            "name": name,
            "mode": override.mode,
        }
        if override.path is not None:
            entry["local_path"] = override.path
        if override.base_path is not None:
            entry["base_path"] = override.base_path
        if override.upstream_digest is not None:
            entry["upstream_digest"] = override.upstream_digest
        provenance = None
        if accept_provenance is not None:
            provenance = accept_provenance.get(name)
        if provenance is None:
            provenance = existing_accepts.get(("skill", name))
        if provenance is not None:
            entry["last_accept_upstream"] = provenance
        components.append(entry)

    for name, override in sorted(manifest.components.mcp_servers.items()):
        entry = {
            "component_kind": "mcp_server",
            "name": name,
            "mode": override.mode,
        }
        if override.patch_path is not None:
            entry["patch_path"] = override.patch_path
        components.append(entry)

    for name, override in sorted(manifest.components.portable_commands.items()):
        entry = {
            "component_kind": "portable_command",
            "name": name,
            "mode": override.mode,
        }
        if override.path is not None:
            entry["local_path"] = override.path
        components.append(entry)

    # iter4-g: claude_settings_hooks overrides must also be tracked in the
    # override lock, else doctor/repair lock-reconciliation is blind to a
    # consumer-declared settings-hook override (the lock schema already accepts
    # the component_kind; only this emit step was missing).
    for name, override in sorted(manifest.components.claude_settings_hooks.items()):
        entry = {
            "component_kind": "claude_settings_hooks",
            "name": name,
            "mode": override.mode,
        }
        if override.path is not None:
            entry["local_path"] = override.path
        components.append(entry)

    for name, override in sorted(manifest.components.rules.items()):
        entry = {
            "component_kind": "rules",
            "name": name,
            "mode": override.mode,
        }
        if override.path is not None:
            entry["local_path"] = override.path
        components.append(entry)

    for name, override in sorted(manifest.components.guides.items()):
        entry = {
            "component_kind": "guides",
            "name": name,
            "mode": override.mode,
        }
        if override.path is not None:
            entry["local_path"] = override.path
        components.append(entry)

    payload = PluginOverrideLock.model_validate(
        {
            "schema_version": 1,
            "plugin": manifest.plugin,
            "base_remote_sha": remote_sha,
            "components": components,
        }
    ).model_dump(mode="json")
    return json.dumps(payload, indent=2, ensure_ascii=False) + "\n"


def _import_plugin_override_compose(clone: Path):
    script_dir = str(_resolve_in_clone(clone, "scripts/plugin_override_compose.py").parent)
    if script_dir not in sys.path:
        sys.path.insert(0, script_dir)
    import plugin_override_compose

    return plugin_override_compose


def _apply_doc_surface_overrides(target: Path, override_root: Path, clone: Path) -> None:
    """Copy tracked rules/guides overrides into materialized doc surfaces."""
    from workbay_protocol.paths import DOCS_MIRROR_DIR

    from workbay_bootstrap.claude_settings import load_plugin_override_manifest

    manifest_path = override_root / PLUGIN_OVERRIDE_MANIFEST
    if not manifest_path.is_file():
        return
    loaded_manifest = load_plugin_override_manifest(override_root)
    manifest = loaded_manifest.manifest
    if manifest is None:
        return
    if not manifest.components.rules and not manifest.components.guides:
        return

    compose = _import_plugin_override_compose(clone)
    if manifest.components.rules:
        compose.compose_doc_surface_overrides(
            target_rules_dir=target / RULES_DIR,
            override_root=override_root,
            manifest=manifest,
            kind="rules",
        )
    if manifest.components.guides:
        compose.compose_doc_surface_overrides(
            target_rules_dir=target / DOCS_MIRROR_DIR / "guides",
            override_root=override_root,
            manifest=manifest,
            kind="guides",
        )


def _write_plugin_override_lock(override_root: Path | None, remote_sha: str) -> None:
    if override_root is None:
        return
    lock_path = override_root / PLUGIN_OVERRIDE_LOCK
    lock_path.write_text(_render_plugin_override_lock(override_root, remote_sha))


def _append_config_entry(entries: list[dict[str, str]], entry: dict[str, str]) -> None:
    """Append a manifest config entry, coalescing duplicate managed paths.

    Entries with distinct ``kind`` values are never coalesced — activation
    receipts (``*_plugin_activation``) may reference the same path as
    materialization rows (``grok_plugin``).
    """
    path = entry.get("path")
    kind = entry.get("kind")
    for existing in entries:
        if existing.get("path") == path and existing.get("kind") == kind:
            prior_action = existing.get("action")
            existing.update({k: v for k, v in entry.items() if k != "path"})
            if prior_action is not None and prior_action != entry.get("action"):
                existing["action"] = "merged"
            return
    entries.append(entry)


_CODEBASE_GRAPH_MCP = "codebase-graph-mcp"
_CODEBASE_GRAPH_FLAG = "--with-codebase-graph"
# The install plan calls the generator before writing its MCP configs or ledger.
# Scope the request's opt-in to this install and target until the plan returns.
_INSTALL_CODEBASE_GRAPH_TARGET: ContextVar[Path | None] = ContextVar("install_codebase_graph_target", default=None)
_INSTALL_TOOL_EMBEDDINGS_OVERRIDE: ContextVar[str | None] = ContextVar(
    "_INSTALL_TOOL_EMBEDDINGS_OVERRIDE", default=None
)


def _installed_with_codebase_graph(manifest: Mapping[str, object]) -> bool:
    # Every fresh install defaults codemap_mode to "available". The recorded
    # server is the evidence of consent to register the optional MCP server.
    names = manifest.get("mcp_servers")
    return isinstance(names, list) and _CODEBASE_GRAPH_MCP in names


def _plugin_codebase_graph_args(generator_script: Path, with_codebase_graph: bool) -> list[str]:
    if not with_codebase_graph:
        return []
    if not _generator_supports_flag(generator_script, _CODEBASE_GRAPH_FLAG):
        raise ValueError(f"{generator_script} does not declare {_CODEBASE_GRAPH_FLAG}, required to emit {_CODEBASE_GRAPH_MCP}")
    return [_CODEBASE_GRAPH_FLAG]


def _run_generator(
    target: Path,
    clone: Path,
    remote_sha: str,
    override_root: Path | None = None,
    with_codebase_graph: bool | None = None,
    *,
    skip_native_grok_routing: bool = False,
) -> None:
    """Invoke the agent-workflow generator against the target.

    Uses the generator + manifest + skills source from the overlay
    clone. Writes per-agent surfaces into the target via the
    generator's ``--target`` convenience flag.
    Plugin emission uses the install's MCP selection unless a caller supplies
    ``with_codebase_graph`` explicitly. Install plans can set
    ``skip_native_grok_routing`` for harness selections that exclude Grok.
    """
    resolved_target = target.resolve()
    if with_codebase_graph is None:
        with_codebase_graph = _INSTALL_CODEBASE_GRAPH_TARGET.get() == resolved_target
    generator_script = _resolve_in_clone(clone, GENERATOR_SCRIPT)
    manifest_path = _resolve_in_clone(clone, GENERATOR_MANIFEST)
    skills_source = _resolve_in_clone(clone, GENERATOR_SKILLS_SOURCE)
    graph_args = _plugin_codebase_graph_args(generator_script, with_codebase_graph)

    if not generator_script.is_file():
        # Older overlays don't ship the generator. That's acceptable when
        # bootstrapping from a legacy ref; emit nothing rather than fail.
        return

    cmd = [
        sys.executable,
        str(generator_script),
        "--manifest",
        str(manifest_path),
        "--skills-source-root",
        str(skills_source),
        "--target",
        str(resolved_target),
    ]
    if _generator_supports_flag(generator_script, "--onboard-router-markers"):
        cmd.append("--onboard-router-markers")
    if override_root is not None:
        cmd.extend(
            [
                "--plugin-overrides",
                str(override_root),
                "--plugin-base-remote-sha",
                remote_sha,
            ]
        )
    from workbay_bootstrap.external import run_external

    run_external(cmd, call_class="generator", check=True, cwd=str(clone))

    base_plugin_out = _plugin_tree_out(resolved_target, "base")
    effective_plugin_out = _plugin_tree_out(resolved_target, "effective")

    plugin_cmd = [
        sys.executable,
        str(generator_script),
        "--mode=plugin",
        "--manifest",
        str(manifest_path),
        "--skills-source-root",
        str(skills_source),
        *graph_args,
    ]
    base_plugin_cmd = [*plugin_cmd, "--plugin-out", str(base_plugin_out)]
    run_external(base_plugin_cmd, call_class="generator", check=True, cwd=str(clone))

    # internal always-effective: compose the effective tree on every run. With
    # an override root it composes base + overrides; without one it emits the
    # base tree unchanged plus a passthrough plugin-lock.json receipt.
    effective_plugin_cmd = [
        *plugin_cmd,
        "--plugin-out",
        str(effective_plugin_out),
        "--plugin-base-remote-sha",
        remote_sha,
    ]
    if override_root is not None:
        effective_plugin_cmd.extend(["--plugin-overrides", str(override_root)])
    else:
        effective_plugin_cmd.append("--plugin-passthrough-lock")
    skip_native_grok_flag = "--skip-native-grok-routing"
    if skip_native_grok_routing and _generator_supports_flag(generator_script, skip_native_grok_flag):
        effective_plugin_cmd.append(skip_native_grok_flag)
    # Preserve the caller's base for relative WORKBAY_REVIEW_CYCLE_ROUTES paths,
    # which the in-process pin writer will read again.
    run_external(effective_plugin_cmd, call_class="generator", check=True)


def _prune_retired_lifecycle_hoists(target: Path) -> None:
    """Remove pre-rename lifecycle-hoist dirs orphaned by the namespace rename.

    See :data:`RETIRED_LIFECYCLE_HOIST_DESTS`. Idempotent — absent paths are
    skipped. A symlink at a retired path is left untouched (consumer-owned, or
    a stale bootstrap-owned symlink already handled by the surface
    materializer's excluded-child removal); only a stale *real* directory is
    pruned, so the retired ``workbay.lifecycle`` / ``workbay.evals`` occupant
    can never coexist with the renamed ``workbay_lifecycle`` / ``workbay_evals``
    packages at a consumer site.
    """
    for rel in RETIRED_LIFECYCLE_HOIST_DESTS:
        stale = target / rel
        if stale.is_symlink():
            continue
        if stale.is_dir():
            shutil.rmtree(stale)


# Pre-canon rules docs the payload no longer ships. Reaped only when the previous
# ledger recorded the file as bootstrap-owned; a consumer-owned copy is kept.
RETIRED_OVERLAY_RULE_DESTS: tuple[str, ...] = (
    "docs/workbay/rules/engineering-heuristics.md",
    "docs/workbay/rules/graph-theory-heuristics.md",
)
_BOOTSTRAP_OWNED_SOURCES: frozenset[str] = frozenset({"shared", "generated"})


def _has_symlink_component(target: Path, rel: str) -> bool:
    """True when any component of ``target/rel``, including the leaf, is a symlink."""
    current = target
    for part in Path(rel).parts:
        current = current / part
        if current.is_symlink():
            return True
    return False


def _tree_has_symlink(root: Path) -> bool:
    """True when a symlink sits anywhere under ``root``; ``rglob`` does not descend through one."""
    return any(child.is_symlink() for child in root.rglob("*"))


def _projected_row_paths(manifest: Mapping[str, object]) -> frozenset[str]:
    """Paths this run's manifest projects through its ``surfaces`` and ``configs`` rows."""
    paths: set[str] = set()
    for key in ("surfaces", "configs"):
        rows = manifest.get(key)
        if isinstance(rows, list):
            paths.update(row["path"] for row in rows if isinstance(row, dict) and isinstance(row.get("path"), str))
    return frozenset(paths)


def _prune_retired_overlay_artifacts(
    target: Path, previous: Mapping[str, object], projected: Iterable[str] = ()
) -> tuple[str, ...]:
    """Reap retired overlay artifacts the previous ledger recorded as bootstrap-owned.

    An artifact is retired when this release no longer projects it: a pre-canon
    rules doc in :data:`RETIRED_OVERLAY_RULE_DESTS`, or a ``.grok/`` mirror outside
    the live grok projections (the plugin mirror, the merged ``config.toml``, and
    the opt-in ``.grok/hooks`` wiring). Only paths recorded in the previous
    ledger's ``surfaces`` with ``source`` ``shared`` or ``generated`` are
    candidates, so a ``local`` row or an unrecorded file is never touched. A path
    named in ``projected`` (what this run's manifest projects) is never reaped.
    Symlinks are never followed or removed, and a tree containing one is kept.
    A bootstrap-owned directory is reaped whole, like a receipt-owned copy.
    Idempotent. Runs under ``_lock_install_writer`` before retained-harness
    accounting, so a reaped path is never recorded as retained.
    """
    rows = previous.get("surfaces")
    if not isinstance(rows, list):
        return ()
    owned = {
        row["path"]
        for row in rows
        if isinstance(row, dict)
        and isinstance(row.get("path"), str)
        and row.get("source") in _BOOTSTRAP_OWNED_SOURCES
        and not Path(row["path"]).is_absolute()
        and ".." not in Path(row["path"]).parts
    }
    live = (GROK_PLUGIN_DEST.as_posix(), _GROK_MCP_CONFIG_PATH, ".grok/hooks")

    def is_live(rel: str) -> bool:
        # A live projection, or an ancestor of one: never reap either.
        return any(rel == base or rel.startswith(base + "/") or base.startswith(rel + "/") for base in live)

    retired = set(RETIRED_OVERLAY_RULE_DESTS) | {rel for rel in owned if rel.startswith(".grok/") and not is_live(rel)}
    still_projected = frozenset(projected)
    reaped: list[str] = []
    for rel in sorted((owned & retired) - still_projected):
        path = target / rel
        if _has_symlink_component(target, rel) or not path.exists():
            continue
        if path.is_dir():
            if _tree_has_symlink(path):
                continue
            shutil.rmtree(path)
        else:
            path.unlink()
        _prune_empty_parent_dirs(path.parent, target)
        reaped.append(rel)
    return tuple(reaped)


def _install_lifecycle_profile(target: Path, clone: Path) -> list[dict[str, str]]:
    """Hoist the lifecycle Make fragment + runner into ``target``.

    Each entry in :data:`LIFECYCLE_HOISTS` is resolved against the clone
    (preferring the ``packages/workbay-system/`` layout, falling back to
    a flat layout for hoisted fixture remotes), then copied to the
    consumer at the destination relpath. Files use ``shutil.copy2``;
    directories use ``shutil.copytree`` with ``dirs_exist_ok=True`` so
    re-runs are idempotent. Sources missing in the clone are skipped
    silently for older overlay refs.

    Before hoisting, retired pre-rename hoist dirs are pruned (see
    :func:`_prune_retired_lifecycle_hoists`) so an overlay upgrading from a
    pre-rename install never carries both the old ``scripts/workbay/lifecycle``
    tree and the renamed ``scripts/workbay_lifecycle`` tree.
    """
    _prune_retired_lifecycle_hoists(target)
    entries: list[dict[str, str]] = []
    for src_rel, dest_rel in LIFECYCLE_HOISTS:
        src = _resolve_in_clone(clone, src_rel)
        if not src.exists():
            continue
        dest = target / dest_rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        # Under ``--profile all``, the shared-overlay materialization may
        # already have linked ``dest`` to the same
        # file inside the clone (Makefile.d/ and scripts/workbay/ ride
        # on the overlay symlink path). When dest already resolves to
        # src, ``shutil.copy2``/``copytree`` would raise
        # ``SameFileError``. Treat the existing symlink as the canonical
        # materialization and record the surface entry without copying.
        if dest.exists() and dest.resolve() == src.resolve():
            entries.append({"path": dest_rel, "source": "lifecycle"})
            continue
        if src.is_dir():
            shutil.copytree(src, dest, dirs_exist_ok=True, ignore=_COPY_IGNORE_BYTECODE)
        else:
            shutil.copy2(src, dest)
        entries.append({"path": dest_rel, "source": "lifecycle"})
    return entries


def _makefile_declares_live_include_directive(text: str) -> bool:
    """True when ``-include Makefile.d/*.mk`` exists as a live (non-recipe)
    line — regardless of which sentinel (if any) brackets it. A tab-indented
    line is recipe text echoing the directive, not an include."""
    return any(line.strip() == LIFECYCLE_INCLUDE_DIRECTIVE and not line.startswith("\t") for line in text.splitlines())


def _migrate_legacy_include_block(text: str) -> str | None:
    """Rewrite the first recognized historical sentinel block to the current
    form, in place. Returns the rewritten text, or ``None`` when no complete
    legacy block is present. Lines between the legacy sentinels are replaced
    wholesale with the canonical directive — the block is bootstrap-managed
    by definition, so any extra lines inside it are managed-block remnants,
    not consumer content."""
    for begin, end in LEGACY_LIFECYCLE_INCLUDE_SENTINELS:
        begin_at = text.find(begin)
        if begin_at == -1:
            continue
        end_at = text.find(end, begin_at)
        if end_at == -1:
            continue
        block_end = end_at + len(end)
        if text[block_end : block_end + 1] == "\n":
            block_end += 1
        replacement = (
            f"{LIFECYCLE_INCLUDE_SENTINEL_BEGIN}\n{LIFECYCLE_INCLUDE_DIRECTIVE}\n{LIFECYCLE_INCLUDE_SENTINEL_END}\n"
        )
        return text[:begin_at] + replacement + text[block_end:]
    return None


def _ensure_consumer_makefile_include(target: Path) -> dict[str, str] | None:
    """Idempotently inject the lifecycle ``-include`` directive into
    ``<target>/Makefile``.

    Wraps the directive in a sentinel-bracketed block so re-runs don't
    duplicate, and a future uninstall can excise it cleanly. Dedupe is
    fail-closed on the *directive*, not just the sentinel (implementation note): any
    recognized historical sentinel block is migrated in place to the current
    form (``action='migrated'``), and a live directive under an unknown
    marker — or bare — is honored as ``already_present`` so install can
    never append a second ``-include Makefile.d/*.mk``. When the consumer
    already declares lifecycle target names, the file is left untouched so
    bootstrap does not inject a wildcard include that overrides repo-owned
    recipes. When the consumer has no Makefile, one is created containing
    only the sentinel block.
    """
    makefile = target / "Makefile"
    block = f"{LIFECYCLE_INCLUDE_SENTINEL_BEGIN}\n{LIFECYCLE_INCLUDE_DIRECTIVE}\n{LIFECYCLE_INCLUDE_SENTINEL_END}\n"
    if not makefile.exists():
        makefile.write_text(block)
        return {"path": "Makefile", "action": "created"}
    existing = makefile.read_text()
    if LIFECYCLE_INCLUDE_SENTINEL_BEGIN in existing:
        return {"path": "Makefile", "action": "already_present"}
    migrated = _migrate_legacy_include_block(existing)
    if migrated is not None:
        makefile.write_text(migrated)
        return {"path": "Makefile", "action": "migrated"}
    if _makefile_declares_live_include_directive(existing):
        # Unknown marker (or none) but the directive is live: appending would
        # duplicate the include — the 2026-06-05 incident. Honor it as-is.
        return {"path": "Makefile", "action": "already_present"}
    if _makefile_declares_lifecycle_targets(existing):
        return {"path": "Makefile", "action": "skipped_existing_lifecycle_targets"}
    sep = "" if existing.endswith("\n") else "\n"
    makefile.write_text(existing + sep + block)
    return {"path": "Makefile", "action": "appended"}


def _makefile_declares_lifecycle_targets(text: str) -> bool:
    """Return true when user-owned Makefile text already defines lifecycle recipes."""
    for raw_line in text.splitlines():
        if not raw_line or raw_line[0].isspace():
            continue
        line = raw_line.strip()
        if not line or line.startswith("#") or ":" not in line:
            continue
        before, after = line.split(":", 1)
        if after.lstrip().startswith("="):
            continue
        for token in before.split():
            if token in LIFECYCLE_TARGET_NAMES:
                return True
    return False


GITIGNORE_SENTINEL_BEGIN = "# >>> WORKBAY_BOOTSTRAP OVERLAY IGNORE >>>"
GITIGNORE_SENTINEL_END = "# <<< WORKBAY_BOOTSTRAP OVERLAY IGNORE <<<"


def _consumer_gitignore_entries() -> list[str]:
    """Overlay paths an installed/adopted consumer should ignore.

    Root-anchored, NON-trailing-slash patterns (implementation note M1): a trailing slash
    matches only directories, but adopted surfaces are SYMLINKS (non-directories),
    so ``Makefile.d/`` would miss an adopted ``Makefile.d`` symlink. A
    non-trailing-slash pattern matches files, dirs, and symlinks, and a matched
    directory ignores its contents too.

    The tracked marker ``.workbay-bootstrap.json`` and the harness
    marketplace pointers (``HARNESS_PLUGIN_DELIVERY[*]["marketplace"]``, e.g.
    ``.claude-plugin/marketplace.json``) are intentionally NOT ignored.

    Materialized harness plugin trees (``HARNESS_PLUGIN_DELIVERY[*]
    ["materialized"]``, e.g. Grok's) ARE ignored: those harnesses have no
    marketplace indirection, so the full tree is re-materialized from the
    effective tree on every install/update — same regenerable-content rule
    as ``GENERATED_SURFACES``.

    Lifecycle provenance (implementation note): ``surfaces_for_kind("lifecycle")`` is
    read so hoist destinations enter the fence, but only surfaces not already
    covered by a parent shared/generated/generator_input line are emitted.
    Nested hoist dests under ``Makefile.d`` / ``scripts/workbay`` stay legible
    in provenance without redundant exact pathspecs that expand self-managed
    false-leaks (Defect 1A needs ``/scripts/workbay_lifecycle`` only).
    """
    # The check-all stamp-skip cache now lives under ``.workbay/cache/`` (covered
    # by ``/{RUNTIME_ROOT_DIRNAME}``). Retain ``/.workbay-cache`` for a 1-release
    # compatibility interval (matching ``lane_reaping.py``) so pre-existing stamps
    # in upgraded consumers stay ignored and eligible for automated reaping
    # (OPUS55-GITIGNORE-01, DATA-04).
    entries = [f"/{RUNTIME_ROOT_DIRNAME}", "/.task-state", "/.workbay-cache"]
    entries += [f"/{surface}" for surface in SHARED_SURFACES]
    entries += [f"/{surface}" for surface in GENERATED_SURFACES]
    entries += [f"/{surface}" for surface in surfaces_for_kind("generator_input")]
    covered = {e.lstrip("/") for e in entries}
    for surface in surfaces_for_kind("lifecycle"):
        if any(surface == root or surface.startswith(f"{root}/") for root in covered):
            continue
        entries.append(f"/{surface}")
    entries += [f"/{surface}" for surface in _harness_materialized_surfaces()]
    # Root-owned Antigravity MCP registration (machine-local launch wiring).
    entries.append(f"/{_AGY_MCP_CONFIG_PATH}")
    return entries


def _git_path_is_tracked(target: Path, rel: str) -> bool:
    """True when ``rel`` (relative to ``target``) has tracked content in git.

    ``git ls-files --error-unmatch`` exits non-zero when the pathspec matches no
    tracked file; for a tracked directory it matches the tracked children and
    exits 0. Any git failure (non-zero exit, git absent, not a repo) is reported
    as "not tracked" so the conservative default keeps the managed block.
    """
    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    try:
        run_external(
            ["git", "-C", str(target), "ls-files", "--error-unmatch", "--", rel],
            call_class="git",
            check=True,
            capture_output=True,
            text=True,
        )
    except (
        subprocess.CalledProcessError,
        subprocess.TimeoutExpired,
        ExternalCallTimeout,
        FileNotFoundError,
        OSError,
    ):
        return False
    return True


def _git_path_is_ignored(target: Path, rel: str) -> bool:
    """True when git already ignores ``rel`` (relative to ``target``).

    ``git check-ignore -q`` exits 0 when the path is ignored, 1 when not, and 128
    on error. Only exit 0 counts as ignored; anything else (including git absent /
    not a repo) is "not ignored" so the conservative default keeps the block.

    Probes a child path as a fallback: a hand-authored ``.gitignore`` commonly uses
    a directory-only pattern (``.task-state/``, ``/.github/prompts/``) which
    ``check-ignore`` will NOT match against the bare path when that directory does
    not yet exist on disk (the very M1 trailing-slash subtlety the managed block
    avoids). An ignored directory ignores its contents, so a child probe matches a
    ``dir/`` pattern regardless of whether the directory has been materialized.
    """
    from workbay_bootstrap.external import ExternalCallTimeout, run_external

    for probe in (rel, f"{rel}/.workbay-overlay-probe"):
        try:
            proc = run_external(
                ["git", "-C", str(target), "check-ignore", "-q", "--", probe],
                call_class="git",
                capture_output=True,
                text=True,
                check=False,
            )
        except (
            subprocess.TimeoutExpired,
            ExternalCallTimeout,
            FileNotFoundError,
            OSError,
        ):
            return False
        if proc.returncode == 0:
            return True
        if proc.returncode != 1:  # 128 / fatal — be conservative, keep the block
            return False
    return False


def _leaking_overlay_entries(target: Path) -> list[str]:
    """Managed overlay entries that would surface in ``git status`` as untracked —
    i.e. neither tracked nor already ignored by the consumer's own config.

    These are the ONLY entries the managed overlay-ignore block needs, and the
    only ones it is *safe* to ignore. An entry that is already tracked is the
    repo's own source — emitting a root-anchored ``/scripts/hooks`` ignore for it
    would silently make that tracked source un-trackable (the footgun). An entry
    already ignored is redundant. Filtering per-entry (rather than all-or-nothing)
    keeps a MIXED self-host safe: a transiently-leaking new surface still gets an
    ignore line while a sibling tracked-source surface never does.

    Order is preserved from :func:`_consumer_gitignore_entries` for a stable block.
    The caller checks for our own sentinel block first, so this never sees a
    previously-written managed block masking the consumer's own config.
    """
    leaking: list[str] = []
    for entry in _consumer_gitignore_entries():
        rel = entry.lstrip("/")
        if not (_git_path_is_tracked(target, rel) or _git_path_is_ignored(target, rel)):
            leaking.append(entry)
    return leaking


def _surface_convergence_candidates() -> tuple[str, ...]:
    return tuple(dict.fromkeys([*SHARED_SURFACES, *GENERATED_SURFACES, RULES_DIR]))


def _dedupe_gitignore_workbay_blocks(text: str) -> tuple[str, bool]:
    if text.count(GITIGNORE_SENTINEL_BEGIN) <= 1:
        return text, False
    first = text.find(GITIGNORE_SENTINEL_BEGIN)
    first_end = text.find(GITIGNORE_SENTINEL_END, first)
    if first_end == -1:
        return text, False
    first_end = first_end + len(GITIGNORE_SENTINEL_END)
    if first_end < len(text) and text[first_end] == "\n":
        first_end += 1
    kept = text[first:first_end]
    tail = text[first_end:]
    while GITIGNORE_SENTINEL_BEGIN in tail:
        nxt = tail.find(GITIGNORE_SENTINEL_BEGIN)
        nxt_end = tail.find(GITIGNORE_SENTINEL_END, nxt)
        if nxt_end == -1:
            break
        nxt_end = nxt_end + len(GITIGNORE_SENTINEL_END)
        if nxt_end < len(tail) and tail[nxt_end] == "\n":
            nxt_end += 1
        tail = tail[:nxt] + tail[nxt_end:]
    return text[:first] + kept + tail, True


def _gc_dangling_bootstrap_symlinks(target: Path) -> list[str]:
    removed: list[str] = []
    for rel in _surface_convergence_candidates():
        path = target / rel
        for candidate in (path, path.parent if rel.count("/") else path):
            if not candidate.is_symlink() or candidate.exists():
                continue
            if _names_clone_subtree(_raw_symlink_target_path(candidate)):
                candidate.unlink()
                removed.append(str(candidate.relative_to(target)))
    return removed


def _hooks_path_resolves_through(target: Path, clone_home: Path) -> bool:
    if not (target / ".git").exists():
        return False
    try:
        hooks_rel = _git("config", "--get", "core.hooksPath", cwd=target)
    except subprocess.CalledProcessError:
        return False
    if not hooks_rel:
        return False
    hooks_path = Path(hooks_rel)
    if not hooks_path.is_absolute():
        hooks_path = target / hooks_path
    return path_resolves_under(hooks_path, clone_home)


def _surface_symlinks_resolve_through(target: Path, clone_home: Path) -> bool:
    clone_home = clone_home.resolve()
    for rel in _surface_convergence_candidates():
        path = target / rel
        if not path.is_symlink():
            continue
        raw = _raw_symlink_target_path(path)
        link_target = Path(raw) if os.path.isabs(raw) else path.parent / raw
        if path_resolves_under(link_target, clone_home):
            return True
    return False


def _deep_symlinks_resolve_through(target: Path, clone_home: Path) -> bool:
    """Recursively detect ANY symlink under ``target`` that resolves into the
    clone, not just the top-level registered surfaces.

    ``_surface_symlinks_resolve_through`` only inspects the known surface
    convergence candidates, so a nested / plugin / operator-authored symlink that
    still points into the clone is missed — and the clone would then be
    ``rmtree``'d by the auto-contract or ``clean/gc`` while still load-bearing
    (BA-2). Symlinks located *inside* the clone are internal to it (a git clone
    can carry its own symlinks) and are excluded, so a genuinely orphaned clone
    is still reclaimable.
    """
    # Location of the clone-home entry itself (without following it, so a
    # *symlinked* clone home is not counted as resolving into its own target).
    home_loc = clone_home.parent.resolve() / clone_home.name
    clone_home = clone_home.resolve()
    for path in target.rglob("*"):
        if ".git" in path.parts:
            continue
        if not path.is_symlink():
            continue
        location = path.parent.resolve() / path.name
        if location == home_loc:
            continue  # the clone-home entry itself is not an external resolver
        try:
            location.relative_to(clone_home)
            continue  # link lives inside the clone — internal, not load-bearing
        except ValueError:
            pass
        raw = _raw_symlink_target_path(path)
        link_target = Path(raw) if os.path.isabs(raw) else path.parent / raw
        if path_resolves_under(link_target, clone_home):
            return True
    return False


def _still_resolves_through_clone(target: Path, clone_home: Path) -> bool:
    return (
        _hooks_path_resolves_through(target, clone_home)
        or _surface_symlinks_resolve_through(target, clone_home)
        or _deep_symlinks_resolve_through(target, clone_home)
    )


still_resolves_through_clone = _still_resolves_through_clone


def _contract_orphaned_clone_homes(target: Path) -> None:
    for clone_home in overlay_clone_homes(target):
        if not clone_home.exists():
            continue
        if _still_resolves_through_clone(target, clone_home):
            continue
        shutil.rmtree(clone_home)


def converge_partial_overlay_state(target: Path) -> list[dict[str, str]]:
    """Migrate stale managed blocks and GC dangling bootstrap symlinks before install."""
    actions: list[dict[str, str]] = []
    gitignore = target / ".gitignore"
    if gitignore.is_file():
        existing = gitignore.read_text()
        updated, deduped = _dedupe_gitignore_workbay_blocks(existing)
        if deduped:
            gitignore.write_text(updated)
            actions.append({"path": ".gitignore", "action": "converged_sentinel"})
    for rel in _gc_dangling_bootstrap_symlinks(target):
        actions.append({"path": rel, "action": "gc_dangling_symlink"})
    return actions


def _ensure_consumer_gitignore_block(target: Path) -> dict[str, str]:
    """Idempotently maintain a sentinel-delimited overlay-ignore block in
    ``<target>/.gitignore``.

    Mirrors :func:`_ensure_consumer_makefile_include`: wraps the managed entries
    in a sentinel-bracketed block so re-runs don't duplicate and a future
    uninstall can excise it cleanly, and never clobbers a user-authored
    ``.gitignore`` (the block is appended, preserving prior content). Keeps an
    installed/adopted overlay out of ``git status``. Returns the action taken
    (``created`` / ``appended`` / ``updated`` / ``already_present`` /
    ``skipped_self_managed``).

    Only the *leaking* managed entries are emitted (see
    :func:`_leaking_overlay_entries`): a tracked surface is never ignored (closing
    the self-hosting-source footgun even in a MIXED layout), and an already-ignored
    surface is not duplicated. When nothing leaks the whole block is skipped.

    A pre-existing block is RECONCILED, not trusted: when a managed entry leaks
    even though the sentinel block exists (a surface added to the managed lists
    after the block was first written — e.g. the Grok plugin tree), the missing
    entries are appended inside the sentinels (``updated``). Without this,
    upgrading consumers keep a stale block and the new surface leaks into
    ``git status`` forever.
    """
    leaking = _leaking_overlay_entries(target)
    gitignore = target / ".gitignore"
    existing = gitignore.read_text() if gitignore.exists() else None
    has_block = existing is not None and GITIGNORE_SENTINEL_BEGIN in existing
    if not leaking:
        if has_block:
            return {"path": ".gitignore", "action": "already_present"}
        return {"path": ".gitignore", "action": "skipped_self_managed"}
    if has_block and existing is not None:
        # Stale block: reconcile by inserting the leaking entries that the file
        # does not already carry before the END sentinel (line-set membership,
        # not git state — git probes degrade conservatively outside a repo and
        # would otherwise re-insert forever). Fall through to append a fresh
        # block only when the END sentinel is missing (hand-edited / corrupt).
        end = existing.find(GITIGNORE_SENTINEL_END)
        if end != -1:
            present = {line.strip() for line in existing.splitlines()}
            missing = [entry for entry in leaking if entry not in present]
            if not missing:
                return {"path": ".gitignore", "action": "already_present"}
            insert = "\n".join(missing) + "\n"
            if end > 0 and existing[end - 1] != "\n":
                insert = "\n" + insert
            gitignore.write_text(existing[:end] + insert + existing[end:])
            return {"path": ".gitignore", "action": "updated"}
    block = GITIGNORE_SENTINEL_BEGIN + "\n" + "\n".join(leaking) + "\n" + GITIGNORE_SENTINEL_END + "\n"
    if existing is None:
        gitignore.write_text(block)
        return {"path": ".gitignore", "action": "created"}
    sep = "" if existing.endswith("\n") else "\n"
    gitignore.write_text(existing + sep + block)
    return {"path": ".gitignore", "action": "appended"}


def _probe_remote_gate_for_install(target: Path | None = None):
    """Resolve the remote-gate host (env, then ``.workbay/remote-gate.env``) and probe it.

    Thin wrapper so tests can monkeypatch
    ``workbay_bootstrap.install._probe_remote_gate_for_install`` without real SSH.
    The config-file fallback exists for non-login-shell harnesses that do not
    inherit the operator's env.
    """
    from workbay_protocol.remote_probe import (
        probe_remote_gate,
        resolve_remote_gate_host,
    )

    return probe_remote_gate(resolve_remote_gate_host(target))


def _verify_embeddings_for_install(target: Path) -> None:
    """Advisory probe of the installer/front-door embeddings environment.

    The invoking front door may still carry the bare handoff package before
    the runtime tool closure is installed later in this command. Its optional
    stack is therefore advisory. This probe must never gate installation; the
    post-install runtime-console probe is the sole fail-closed authority.

    Thin seam so tests can monkeypatch
    ``workbay_bootstrap.install._verify_embeddings_for_install`` without real
    model downloads or optional extras.
    """
    from workbay_bootstrap.embedding_provision import _load_model_pin

    try:
        # Useful on editable/worktree installs whose invoking interpreter does
        # carry the extra, but never evidence about the serving interpreter.
        _load_model_pin()
    except Exception as exc:  # noqa: BLE001 - advisory must never gate install
        print(
            f"warning: embeddings front-door probe unavailable for {target}: "
            f"{exc}. Continuing to install and hard-verify the "
            "mcp-workbay-handoff runtime interpreter.",
            file=sys.stderr,
        )


def _embeddings_runtime_error(target: Path, detail: str) -> InstallPreflightError:
    return InstallPreflightError(
        f"embeddings runtime-verify failed: {detail}. "
        f"Repair: re-run `workbay install --target {target} --with-embeddings` "
        "to reinstall the MCP runtime tools with "
        '`--with "mcp-workbay-handoff[embeddings] @ <git spec>"`',
        failure_class="application",
    )


def _run_embeddings_runtime_probe(
    target: Path, tool_name: str, runtime_python: str, probe: str, *, timeout: int
) -> None:
    from workbay_bootstrap.external import (
        ExternalCallTimeout,
        run_resolved_interpreter_probe,
    )

    try:
        result = run_resolved_interpreter_probe(runtime_python, probe, timeout=timeout)
    except ExternalCallTimeout as exc:
        raise _embeddings_runtime_error(
            target, f"the {tool_name} verification probe timed out after {exc.timeout} seconds"
        ) from exc
    if result.returncode != 0:
        tail = (result.stderr or result.stdout or "").strip().splitlines()
        detail = tail[-1] if tail else f"exit {result.returncode}"
        raise _embeddings_runtime_error(
            target, f"the {tool_name} uv-tool interpreter could not import/provision the embeddings stack ({detail})"
        )


def _verify_embeddings_runtime_console(target: Path) -> None:
    """Check every MCP runtime before provisioning embeddings through handoff."""
    from workbay_bootstrap.gitonly_closure import (
        GITONLY_EMBEDDINGS_CAPABILITY,
        GITONLY_MCP_PACKAGES,
    )
    from workbay_bootstrap.runtime_interp import resolve_tool_python

    capability = GITONLY_EMBEDDINGS_CAPABILITY
    module_probe = (
        "import importlib.util, sys\n"
        "sys.dont_write_bytecode = True\n"
        f"missing = [name for name in {capability.modules!r} if importlib.util.find_spec(name) is None]\n"
        "if missing: raise SystemExit('verified_embedding_capability_missing:' + ','.join(missing))\n"
    )
    runtime_pythons = {}
    for tool_name in GITONLY_MCP_PACKAGES:
        runtime_python = resolve_tool_python(tool_name)
        if not runtime_python:
            raise _embeddings_runtime_error(target, f"could not resolve the {tool_name} uv-tool interpreter")
        probe = module_probe
        if tool_name == capability.package:
            probe += "from workbay_handoff_mcp.embeddings.provider import EmbeddingProvider\n"
        _run_embeddings_runtime_probe(
            target, tool_name, runtime_python, probe, timeout=120 if tool_name == capability.package else 30
        )
        runtime_pythons[tool_name] = runtime_python

    _provision_verified_embeddings(target, runtime_pythons[capability.package])


def _provision_verified_embeddings(target: Path, runtime_python: str) -> None:
    from workbay_bootstrap.embedding_provision import set_embeddings_gate
    from workbay_bootstrap.gitonly_closure import GITONLY_EMBEDDINGS_CAPABILITY

    provision_probe = (
        "from pathlib import Path\n"
        "from workbay_bootstrap.embedding_provision import provision\n"
        f"target = Path({str(target)!r})\n"
        "provision(worktree_root=target)\n"
    )
    _run_embeddings_runtime_probe(
        target, GITONLY_EMBEDDINGS_CAPABILITY.package, runtime_python, provision_probe, timeout=120
    )
    set_embeddings_gate(target, enabled=True)


def _preflight_install_modes(
    target: Path,
    *,
    execution_mode: str,
    embeddings_mode: str,
) -> None:
    """Fail closed on remote-only probe and verified-embeddings preconditions."""
    from workbay_bootstrap.install_receipt import InstallPreflightError

    if execution_mode == "remote_only":
        # Probe before any materialization so a failed gate leaves the target
        # untouched (install --with-remote fail-closed; deferred setup is
        # install without the flag, then repair --with-remote later).
        result = _probe_remote_gate_for_install(target)
        if not result.ok:
            raise InstallPreflightError(
                f"remote gate probe failed ({result.state}): {result.detail}",
                failure_class="application",
            )

    if embeddings_mode == "verified":
        # S45R gate fix: explicit --with-embeddings vs the ambient kill-switch
        # is a contradiction the operator must resolve, not a silent override
        # in either direction ([OBS-08]).
        from workbay_bootstrap.embedding_provision import embeddings_disabled

        if embeddings_disabled():
            raise InstallPreflightError(
                "install --with-embeddings conflicts with "
                "WORKBAY_HANDOFF_EMBEDDINGS_DISABLED in the environment; unset "
                "the variable or install without the flag.",
                failure_class="application",
            )
        # Advisory only: the published front door is deliberately extra-less.
        # The MCP uv tools are installed with the embeddings capability and
        # verified before provisioning.
        _verify_embeddings_for_install(target)


def _finish_install_embeddings(
    target: Path,
    *,
    embeddings_mode: str,
    no_embeddings: bool,
) -> None:
    """Runtime embeddings verify when requested; otherwise consent prompts."""
    import sys

    if embeddings_mode == "verified":
        try:
            _verify_embeddings_runtime_console(target)
        except Exception:
            _clear_verified_embeddings_mode(target)
            raise
        from workbay_protocol.embedding_policy import load_embeddings_policy

        policy = load_embeddings_policy(target)
        if policy.status == "ok" and policy.embeddings_policy == "off":
            # An explicit --with-embeddings is an operator change; record it
            # before deriving embedding.env so the ledger and gate stay aligned.
            from workbay_bootstrap.embedding_provision import _apply_operator_policy

            _apply_operator_policy(
                target,
                embeddings_policy="preferred",
                reinjection_policy="on",
            )
        elif policy.status == "ok":
            # Provisioning refreshed the artifact paths. Restore the ledger's policy fields.
            from workbay_bootstrap.embedding_provision import repair_embeddings_projection

            repair_embeddings_projection(target)
        else:
            from workbay_bootstrap.embedding_provision import migrate_embeddings_policy

            report = migrate_embeddings_policy(target)
            print(f"embeddings operator policy: {report}", file=sys.stdout)
        return

    from workbay_bootstrap.install_embeddings_consent import (
        apply_install_embeddings_consent,
    )

    interactive = sys.stdin.isatty()
    for line in apply_install_embeddings_consent(
        target,
        interactive=interactive,
        no_embeddings=(
            no_embeddings
            or embeddings_mode == "disabled"
            or (embeddings_mode == "unspecified" and _persisted_embeddings_opted_out(target))
        ),
    ):
        print(line, file=sys.stderr)


def _finish_inherited_install_embeddings(target: Path, *, recorded_mode: object, prior_opt_out: bool) -> None:
    """Apply durable operator policy before falling back to install history."""
    from workbay_protocol.embedding_policy import load_embeddings_policy

    from workbay_bootstrap.embedding_provision import (
        _bootstrap_writer_lock,
        _project_embedding_env_from_policy,
        set_embeddings_gate,
    )

    with _bootstrap_writer_lock(target):
        policy = load_embeddings_policy(target)
        if policy.status == "ok" and policy.embeddings_policy == "off":
            _project_embedding_env_from_policy(target, policy)
            return
        if (prior_opt_out and policy.status != "ok") or _persisted_embeddings_opted_out(target):
            set_embeddings_gate(target, enabled=False)
            return
        # Historical verification never triggers a new verification. A
        # current operator policy also takes precedence over a disabled receipt.
        if recorded_mode == "verified":
            return
        if recorded_mode == "disabled":
            if policy.status != "ok":
                set_embeddings_gate(target, enabled=False)
            return

    _finish_install_embeddings(target, embeddings_mode="unspecified", no_embeddings=False)


def _clear_verified_embeddings_mode(target: Path) -> None:
    """Drop an unproven verified receipt while preserving the rest of the ledger."""
    from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock
    from workbay_bootstrap.ledger_host_facts import load_manifest_for_partial_write

    with _bootstrap_writer_lock(target):
        try:
            ledger = load_manifest_for_partial_write(target)
        except InvalidHostReceipt:
            ledger = _read_manifest_for_install(target)
        except (OSError, ValueError):
            return
        if ledger is None or ledger.get("embeddings_mode") != "verified":
            return
        ledger.pop("embeddings_mode")
        _persist_install_manifest_bytes(target, ledger)


def _preflight_package_source(
    target: Path,
    source: str,
    remote_url: str | None,
) -> None:
    """Reject credential-bearing package URLs and live self-host targets."""
    if source == "package" and remote_url:
        from urllib.parse import urlsplit

        if urlsplit(remote_url).username is not None:
            raise InstallPreflightError("package remote URL must not contain userinfo")
    if source == "package" and self_host_payload_root(target) is not None:
        tracked = _git("ls-files", cwd=target)
        raise PackageSelfHostError(
            "refusing package install into self-host checkout; protected paths: " + ", ".join(tracked.splitlines()[:12])
        )


def _preflight_install_inputs(
    target: Path,
    source: str,
    remote_url: str | None,
    remote_ref: str | None,
    embeddings_mode: str,
) -> tuple[str | None, bool]:
    """Preflight with the ledger-defaulted package URL.

    Read opt-out before run_install, whose finalization may replace an unreadable
    prior ledger. Preserve URL resolution, opt-out read, then preflight order.
    """
    if source == "package":
        remote_url = _package_remote_url(target, remote_url, remote_ref)
    opt_out = embeddings_mode == "unspecified" and _persisted_embeddings_opted_out(target)
    _preflight_package_source(target, source, remote_url)
    return remote_url, opt_out


def _resolve_install_mcp_selection(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | str | None,
    manifest: Mapping[str, object],
    *,
    inherit_mcp_servers: bool,
    with_codebase_graph: bool | None,
) -> tuple[Mapping[str, Mapping[str, Any]] | str | None, bool]:
    from workbay_bootstrap.mcp_resolve import resolve_managed_mcp_servers
    from workbay_bootstrap.subcommands import _preserved_mcp_servers

    use_defaults = mcp_servers == "default"
    recorded_graph = _installed_with_codebase_graph(manifest)
    preserved = None
    if inherit_mcp_servers and (mcp_servers is None or use_defaults):
        if recorded_graph and with_codebase_graph is False:
            manifest = {
                **manifest,
                "mcp_servers": [name for name in manifest["mcp_servers"] if name != _CODEBASE_GRAPH_MCP],
            }
        preserved = _preserved_mcp_servers(target, manifest)

    if use_defaults:
        graph_enabled = recorded_graph if with_codebase_graph is None else with_codebase_graph
        active_flags = frozenset({_CODEBASE_GRAPH_FLAG}) if graph_enabled else None
        defaults = resolve_managed_mcp_servers(active_flags)
        if preserved is None:
            return defaults, False
        resolved = dict(preserved)
        _, optional = _split_managed_optional(defaults)
        for name, spec in optional.items():
            resolved.setdefault(name, spec)
        return resolved, True

    if preserved is not None:
        return preserved, True
    if with_codebase_graph is False and isinstance(mcp_servers, Mapping):
        mcp_servers = {name: spec for name, spec in mcp_servers.items() if name != _CODEBASE_GRAPH_MCP}
    return mcp_servers, False


def install(
    *,
    target: Path,
    remote_url: str | None = None,
    remote_ref: str | None = None,
    source: str = "git_overlay",
    package_root: Path | None = None,
    mcp_servers: Mapping[str, Mapping[str, Any]] | str | None = None,
    with_codebase_graph: bool | None = None,
    inherit_mcp_servers: bool = False,
    on_mcp_preserved: Callable[[tuple[str, ...]], None] | None = None,
    plugin_overrides: Path | None = None,
    reset_overrides: bool = False,
    backup_overrides: bool = False,
    enforce_required_surfaces: bool = False,
    profile: str = PROFILE_ALL,
    inherit_hook_opt_ins: bool = False,
    inherit_plugin_overrides: bool = False,
    enforce_monotonic: bool = False,
    allow_downgrade: bool | None = None,
    install_claude_stop_hook_local: bool = False,
    install_codex_stop_hook: bool = False,
    install_vscode_stop_hook: bool = False,
    install_grok_stop_hook: bool = False,
    install_claude_reinject_hook_local: bool = False,
    install_codex_ensure_agent_surfaces_hook: bool = False,
    install_vscode_ensure_agent_surfaces_hook: bool = False,
    install_grok_ensure_agent_surfaces_hook: bool = False,
    no_embeddings: bool = False,
    allow_member_skew: bool = False,
    execution_mode: str = "inherit",
    embeddings_mode: str = "unspecified",
    finalize_embeddings: bool = True,
    force_reuse_state: bool = False,
    harnesses: str | Sequence[str] | None = None,
    verify_mcp: bool | None = None,
    verify_mcp_timeout_s: float = 60.0,
    verify_mcp_strict: bool = True,
) -> dict[str, object]:
    """Clone the shared workbay-system remote, materialize overlay surfaces,
    write consumer-tool configs, and write the overlay manifest.

    Args:
        target: Consumer repository root. Must already exist.
        remote_url: Git URL for the shared workbay-system remote.
        remote_ref: Tag, branch, or SHA to check out (e.g. ``"v0.1.0"``).
        mcp_servers: Mapping of ``<server_name> -> {command, args, env}`` to
            register in ``.mcp.json``, ``.vscode/mcp.json``, and
            ``.codex/config.toml``. Pass the sentinel string ``"default"``
            to use :data:`DEFAULT_MCP_SERVERS` (the two MCP servers shipped
            by this monorepo). When ``None``, the three file-writers are
            skipped unless a recorded map is inherited. ``core.hooksPath``
            is set independently whenever the target is a git repo.
        with_codebase_graph: ``None`` inherits graph consent for the default
            map, ``True`` opts in with the default map, and ``False`` removes
            graph from the managed selection.
        inherit_mcp_servers: Resolve recorded MCP specs under the writer lock
            when ``mcp_servers`` is ``None`` or ``"default"``. With the default
            map, add any newly opted-in optional defaults.
        on_mcp_preserved: Report the launch forms after a successful install
            that preserved managed MCP specs.
        plugin_overrides: Optional explicit plugin override root. When set,
            bootstrap composes the effective plugin tree from this root and
            records the resolved path in the manifest for later doctor /
            update / repair runs.
        reset_overrides: When True, remove the resolved plugin override root
            before regeneration. Marketplace pins still target the effective
            plugin tree; with no overrides it is recomposed as a passthrough
            copy of base.
        backup_overrides: When True together with ``reset_overrides``, archive
            the override root under ``.workbay/override-backups/<timestamp>/``
            before removal.
        enforce_required_surfaces: When True, refuse the install if any
            surface declared as required by the manifest fails to
            materialize. Defaults to False (warn-only).
        profile: Install profile selecting how much overlay surface to
            materialize. One of :data:`PROFILE_MINIMAL`,
            :data:`PROFILE_LIFECYCLE`, or :data:`PROFILE_ALL` (default).
        inherit_hook_opt_ins: Include recorded hook adapters (from the ledger
            read under the writer lock) alongside the explicitly enabled
            adapters. With ``enforce_monotonic`` the locked ledger replaces
            the explicit adapters, which are then only a pre-lock hint.
        inherit_plugin_overrides: Resolve the plugin override root from the
            ledger read under the writer lock (``plugin_overrides`` is only a
            pre-lock hint and is replaced).
        enforce_monotonic: Update-only. Under the writer lock and before any
            mutation, refuse a source-kind/pin race or a downgrade below the
            strict ``vX.Y.Z`` release floor (:class:`UpdateDowngradeRefusedError`).
            Off by default so a fresh ``install`` is unchanged.
        allow_downgrade: Override the release floor; ``None`` reads
            ``WORKBAY_UPDATE_ALLOW_DOWNGRADE=1``.
        install_claude_stop_hook_local: When True, write the user-owned,
            gitignored Claude stop-hook wiring at
            ``.claude/settings.local.json``. Off by default.
        install_codex_stop_hook: When True, write the Codex CLI harness
            stop-hook wiring at ``.codex/hooks/stop.json``. Off by default.
        install_vscode_stop_hook: When True, write the VS Code harness
            stop-hook wiring at ``.vscode/workbay-stop-hooks.json``. Off
            by default.
        install_grok_stop_hook: When True, write the Grok harness stop-hook
            wiring at ``.grok/hooks/stop.json``. Off by default.
        install_claude_reinject_hook_local: When True, write the user-owned,
            gitignored Claude SessionStart re-injection wiring at
            ``.claude/settings.local.json``. Off by default.
        install_codex_ensure_agent_surfaces_hook: When True, register the
            self-heal ``ensure-agent-surfaces`` SessionStart hook for the Codex
            harness (adapter declared under hook ``ensure-agent-surfaces`` in
            portable_commands.json). Off by default. Claude's registration is
            always-on via the base ``settings.hooks`` render.
        install_vscode_ensure_agent_surfaces_hook: When True, register the
            self-heal ``ensure-agent-surfaces`` SessionStart hook for the VS
            Code harness. Off by default.
        install_grok_ensure_agent_surfaces_hook: When True, register the
            self-heal ``ensure-agent-surfaces`` SessionStart hook for the Grok
            harness. Off by default.
        execution_mode: Offload policy to record. ``"remote_only"`` probes the
            remote gate before materialization, ``"local_ok"`` allows local
            execution, and ``"inherit"`` (default) keeps the recorded choice.
        embeddings_mode: Semantic-embeddings capability to record.
            ``"verified"`` hard-verifies the [embeddings] extra and digest pin,
            ``"disabled"`` opts out, and ``"unspecified"`` (default) inherits the
            recorded mode or uses best-effort provisioning on first install.
        finalize_embeddings: Complete embeddings consent and projection after
            materialization. Explicit ``embeddings_mode="verified"`` requires
            finalization. Presync repair sets this to False so repair can
            publish ``embedding.env`` atomically at the end.
        force_reuse_state: Pass ``--force-reuse-state`` to init-state only when
            the operator explicitly opts in to reusing an unmanifested state DB.
        verify_mcp: Boot every managed MCP server after the manifest write and
            embeddings completion (``mcp_health.verify_installed_mcp_servers``)
            and attach the report as ``manifest["mcp_health"]``. ``None`` reads
            ``WORKBAY_BOOTSTRAP_VERIFY_MCP=1``.
        verify_mcp_timeout_s: Per-server boot budget (CAL-02; default 60s, the
            cold native qualification budget).
        verify_mcp_strict: When verification runs and fails, raise
            :class:`InstallMcpVerificationError` (an
            :class:`InstallExecutionError`, ``failure_class="system"``; the
            CLI maps it to exit ``1``). That exit-1 failure happens *after* the
            install and manifest write have completed on disk; the exception
            carries ``mcp_health_report`` and ``manifest``. Default ``True`` — an opted-in check fails
            closed (OBS-08 / SECD-05). Pass ``False`` to only record the
            failure in ``manifest["mcp_health"]`` (diagnostics then go to
            stderr; when raising they ride on the exception, which the CLI
            prints to stderr — never twice).

    Returns:
        The full install ledger view, including host observations.

    Raises:
        FileNotFoundError: ``target`` does not exist.
        FileExistsError: ``<target>/.workbay/remote`` exists but is not a git clone.
        RemoteUrlMismatchError: existing clone tracks a different ``origin`` URL.
        subprocess.CalledProcessError: ``git`` command failed.
        InstallPreflightError: remote-only install probe or embeddings hard-verify failed.
    """
    if not finalize_embeddings and embeddings_mode == "verified":
        message = "finalize_embeddings=False cannot be combined with explicit embeddings_mode='verified'"
        raise ValueError(message)

    from workbay_protocol.release_store import parse_harnesses_spec

    from workbay_bootstrap.install_plan import InstallRequest, run_install
    from workbay_bootstrap.subcommands import _HOOK_OPT_IN_KWARGS, _load_manifest, _preserved_hook_opt_ins

    normalized_harnesses = parse_harnesses_spec(harnesses) if harnesses is not None else None
    target = Path(target).resolve()
    if not target.is_dir():
        raise FileNotFoundError(f"target directory does not exist: {target}")
    requested_pin = (remote_url, remote_ref)
    remote_url, opt_out = _preflight_install_inputs(target, source, remote_url, remote_ref, embeddings_mode)
    _preflight_install_modes(
        target,
        execution_mode=execution_mode,
        embeddings_mode=embeddings_mode,
    )
    request = InstallRequest.from_install_kwargs(
        target=target,
        remote_url=remote_url,
        remote_ref=remote_ref,
        source=source,
        package_root=package_root,
        mcp_servers=None,
        plugin_overrides=plugin_overrides,
        reset_overrides=reset_overrides,
        backup_overrides=backup_overrides,
        enforce_required_surfaces=enforce_required_surfaces,
        profile=profile,
        install_claude_stop_hook_local=install_claude_stop_hook_local,
        install_codex_stop_hook=install_codex_stop_hook,
        install_vscode_stop_hook=install_vscode_stop_hook,
        install_grok_stop_hook=install_grok_stop_hook,
        install_claude_reinject_hook_local=install_claude_reinject_hook_local,
        install_codex_ensure_agent_surfaces_hook=install_codex_ensure_agent_surfaces_hook,
        install_vscode_ensure_agent_surfaces_hook=install_vscode_ensure_agent_surfaces_hook,
        install_grok_ensure_agent_surfaces_hook=install_grok_ensure_agent_surfaces_hook,
        allow_member_skew=allow_member_skew,
        execution_mode=_EXPLICIT_LOCAL_OK if execution_mode == "local_ok" else execution_mode,
        embeddings_mode=embeddings_mode,
        force_reuse_state=force_reuse_state,
        harnesses=normalized_harnesses,
    )
    with _lock_install_writer(target):
        # One ledger read under the writer lock feeds every inherited input and
        # the monotonic guard, so nothing is derived from a pre-lock snapshot.
        existing_manifest: dict[str, object] = {}
        if (
            enforce_monotonic
            or inherit_hook_opt_ins
            or inherit_plugin_overrides
            or mcp_servers == "default"
            or (mcp_servers is None and inherit_mcp_servers)
        ):
            try:
                existing_manifest = _load_manifest(target)
            except FileNotFoundError:
                if enforce_monotonic:
                    raise
            except InvalidHostReceipt:
                existing_manifest = _read_manifest_for_install(target) or {}
        mcp_servers, preserved_mcp = _resolve_install_mcp_selection(
            target,
            mcp_servers=mcp_servers,
            manifest=existing_manifest,
            inherit_mcp_servers=inherit_mcp_servers,
            with_codebase_graph=with_codebase_graph,
        )
        overrides: dict[str, Any] = {}
        if inherit_hook_opt_ins:
            if enforce_monotonic:
                # update() passes its pre-lock hook opt-ins only as a hint; the
                # locked ledger is authoritative, so an adapter added or revoked
                # by a concurrent writer is neither dropped nor resurrected.
                overrides.update(dict.fromkeys(_HOOK_OPT_IN_KWARGS.values(), False))
            overrides.update(_preserved_hook_opt_ins(existing_manifest))
        if inherit_plugin_overrides:
            overrides["plugin_overrides"] = _discover_plugin_override_root(target, manifest=existing_manifest)
        if enforce_monotonic:
            resolved, member_specs, advanced_ref = _enforce_monotonic_update(
                target,
                existing_manifest,
                source=source,
                requested_pin=requested_pin,
                remote_url=request.remote_url,
                remote_ref=request.remote_ref,
                package_root=package_root,
                mcp_servers=mcp_servers,
                allow_downgrade=allow_downgrade,
            )
            if resolved:
                overrides["gitonly_member_specs_resolved"] = True
                overrides["resolved_gitonly_member_specs"] = member_specs
            if advanced_ref is not None:
                # Package-mode forward upgrade: the manifest builder persists
                # request.remote_ref as gitonly_closure_ref (URL unchanged).
                overrides["remote_ref"] = advanced_ref
        graph_enabled = isinstance(mcp_servers, Mapping) and _CODEBASE_GRAPH_MCP in mcp_servers
        graph_token = _INSTALL_CODEBASE_GRAPH_TARGET.set(target if graph_enabled else None)
        embeddings_token = _INSTALL_TOOL_EMBEDDINGS_OVERRIDE.set(
            "disabled" if not finalize_embeddings and (no_embeddings or embeddings_mode == "disabled") else None
        )
        try:
            manifest = run_install(replace(request, mcp_servers=mcp_servers, **overrides))
        finally:
            _INSTALL_TOOL_EMBEDDINGS_OVERRIDE.reset(embeddings_token)
            _INSTALL_CODEBASE_GRAPH_TARGET.reset(graph_token)
    if finalize_embeddings:
        if embeddings_mode != "unspecified" or no_embeddings:
            _finish_install_embeddings(
                target,
                embeddings_mode=embeddings_mode,
                no_embeddings=no_embeddings,
            )
        else:
            _finish_inherited_install_embeddings(
                target,
                recorded_mode=manifest.get("embeddings_mode"),
                prior_opt_out=opt_out,
            )
    if preserved_mcp and on_mcp_preserved is not None and isinstance(mcp_servers, Mapping):
        on_mcp_preserved(tuple(sorted({_mcp_launch_form(name, spec) for name, spec in mcp_servers.items()})))
    _verify_installed_mcp(
        target, manifest, verify_mcp=verify_mcp, timeout_s=verify_mcp_timeout_s, strict=verify_mcp_strict
    )
    return manifest


def _verify_installed_mcp(
    target: Path,
    manifest: dict[str, object],
    *,
    verify_mcp: bool | None,
    timeout_s: float,
    strict: bool,
) -> None:
    """Attach live MCP boot verification to the install ledger view (OBS-08).

    Runs after the install and its manifest write have completed on disk. A
    failed report raises :class:`InstallMcpVerificationError` (an
    :class:`InstallExecutionError`, ``failure_class="system"``) carrying
    ``format_diagnostics()`` plus ``mcp_health_report`` / ``manifest`` under
    ``strict`` (the CLI prints it to stderr and exits ``1``; the completed
    install stays on disk); otherwise the diagnostics are written to stderr
    directly so a recorded-only failure is never silent.
    """
    from workbay_bootstrap.mcp_sync import _verify_mcp_requested

    if not _verify_mcp_requested(verify_mcp):
        return
    from workbay_bootstrap.mcp_health import verify_installed_mcp_servers

    report = verify_installed_mcp_servers(target, timeout_s=timeout_s)
    manifest["mcp_health"] = report.as_dict()
    if report.ok:
        return
    if strict:
        raise InstallMcpVerificationError(
            "install applied on disk; post-install MCP server verification failed:\n"
            f"{report.format_diagnostics()}",
            failure_class="system",
            report=report,
            manifest=manifest,
        )
    print(report.format_diagnostics(), file=sys.stderr)


# ---------------------------------------------------------------------------
# Config writers
# ---------------------------------------------------------------------------


HOOKS_PATH_VALUE = "scripts/hooks/git"
"""Workspace-relative ``core.hooksPath`` value.

Points at the ``git/`` subdirectory of the materialized ``scripts/hooks``
surface. The parent directory ships Python helpers, ``.sh`` utilities,
and tests alongside the actual hook scripts; pointing git at the parent
makes git look for hook files by name (``post-checkout`` etc.) at a path
where they do not exist, so it silently resolves nothing. The named
hooks themselves live at ``scripts/hooks/git/<name>``.

Single-line invariant: the on-disk hook layout and this value MUST agree.
The install rehearsal pins both halves of that contract.
"""

_MCP_CONFIG_SURFACE_PATHS: dict[str, str] = {
    "config_claude": ".mcp.json",
    "config_vscode": ".vscode/mcp.json",
    "config_codex": ".codex/config.toml",
    "config_cursor": ".cursor/mcp.json",
    "config_agy": ".agents/mcp_config.json",
}
_AGY_MCP_CONFIG_PATH = ".agents/mcp_config.json"
_GROK_MCP_CONFIG_PATH = ".grok/config.toml"
_GROK_COMPAT_SURFACES = frozenset({"claude", "cursor"})


def _grok_mcp_servers(
    mcp_servers: Mapping[str, Mapping[str, Any]],
) -> dict[str, Mapping[str, Any]]:
    """Select servers that need a native TOML entry over Grok's compat inputs."""
    if MCP_REGISTRATION.get("grok") != "root" or not isinstance(mcp_servers, Mapping):
        return {}
    selected = {}
    for name, spec in mcp_servers.items():
        overrides = spec.get("env_by_harness") if isinstance(spec, Mapping) else None
        if isinstance(overrides, Mapping) and any(overrides.get(h) for h in (*_GROK_COMPAT_SURFACES, "grok")):
            selected[name] = spec
    return selected


class _McpEnvFanout(TypedDict):
    server: str
    env: str
    sources: list[str]
    destinations: list[str]
    bypass_class: bool


def _read_mcp_surface_servers(target: Path, path: str) -> Mapping[str, Any]:
    """Best-effort read of one harness's existing MCP server table."""
    config_path = target / path
    if not config_path.is_file():
        return {}
    try:
        return _parse_mcp_surface_servers(config_path.read_text(encoding="utf-8"), path)
    except (OSError, UnicodeDecodeError):
        return {}


def _parse_mcp_surface_servers(text: str | bytes, path: str) -> Mapping[str, Any]:
    """Extract the server mapping from a harness config, when parseable."""
    try:
        if isinstance(text, bytes):
            text = text.decode("utf-8")
        if path.endswith(".toml"):
            doc = tomllib.loads(text)
            servers = doc.get("mcp_servers", {})
        else:
            doc = json.loads(text)
            container = "servers" if path == ".vscode/mcp.json" else "mcpServers"
            servers = doc.get(container, {}) if isinstance(doc, dict) else {}
    except (json.JSONDecodeError, tomllib.TOMLDecodeError, UnicodeDecodeError):
        return {}
    return servers if isinstance(servers, Mapping) else {}


def _mcp_env_override_fanout(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
) -> list[_McpEnvFanout]:
    """Describe non-baseline env values copied from one surface to others.

    A custom env value is not itself suspicious: callers can intentionally
    provide a custom managed map.  Fan-out is specifically the case where the
    same value already lives on at least one config surface and rendering the
    incoming map will add it to another.  Values are deliberately omitted from
    the report because environment overrides can contain credentials.
    """
    existing = {path: _read_mcp_surface_servers(target, path) for path in _MCP_CONFIG_SURFACE_PATHS.values()}
    rows: list[_McpEnvFanout] = []
    for server_name, spec in sorted(mcp_servers.items()):
        env = spec.get("env")
        if not isinstance(env, Mapping):
            continue
        baseline_spec = DEFAULT_MCP_SERVERS.get(server_name, {})
        baseline_env = baseline_spec.get("env")
        if not isinstance(baseline_env, Mapping):
            baseline_env = {}
        for env_name, env_value in sorted(env.items()):
            if not isinstance(env_name, str):
                continue
            if baseline_env.get(env_name) == env_value:
                continue
            sources: list[str] = []
            destinations: list[str] = []
            for path, surface_servers in existing.items():
                surface_spec = surface_servers.get(server_name)
                surface_env = surface_spec.get("env") if isinstance(surface_spec, Mapping) else None
                if isinstance(surface_env, Mapping) and surface_env.get(env_name) == env_value:
                    sources.append(path)
                else:
                    destinations.append(path)
            if sources and destinations:
                rows.append(
                    {
                        "server": server_name,
                        "env": env_name,
                        "sources": sources,
                        "destinations": destinations,
                        "bypass_class": env_name.endswith(("_PREFLIGHT_OK", "_BREAKER_RESET")),
                    }
                )
    return rows


def _report_mcp_env_override_fanout(
    rows: Iterable[_McpEnvFanout],
    *,
    receipt: Any,
    successful_paths: set[str],
) -> None:
    """Persist and print actual (successfully written) override fan-out."""
    for row in rows:
        destinations = [path for path in row["destinations"] if path in successful_paths]
        if not destinations:
            continue
        reason = (
            f"{row['env']} for {row['server']} propagated from {', '.join(row['sources'])} to {', '.join(destinations)}"
        )
        receipt.ok("mcp_env_override_fanout", reason=reason)
        level = "WARN" if row.get("bypass_class") else "NOTICE"
        print(f"{level}: MCP env override fan-out: {reason}", file=sys.stderr)


class InvalidCodexConfigError(ValueError):
    """Existing Codex configuration cannot be safely regenerated."""


class InvalidMcpJsonError(InvalidCodexConfigError):
    """Existing ``.mcp.json`` cannot be merged; original bytes must stay."""

    kind = "mcp_json_invalid"

    def __init__(self, path: Path | str, reason: str) -> None:
        self.path = str(path)
        self.reason = str(reason)
        super().__init__(f"{self.kind}: {self.path}: {self.reason}")


class InvalidManagedMcpSpecError(InvalidCodexConfigError):
    """Incoming managed MCP map cannot be published to any surface."""

    kind = "mcp_env_invalid"

    def __init__(self, reason: str, *, kind: str = "mcp_env_invalid") -> None:
        self.kind = kind
        self.reason = str(reason)
        super().__init__(f"{kind}: {self.reason}")


# Root surfaces whose registration owner can be flipped to ``plugin`` in
# mcp_servers.yaml. The historical four keep their unconditional selection.
_PLUGIN_OWNABLE_MCP_SURFACES: frozenset[str] = frozenset({"agy"})

_HARNESS_TO_MCP_SURFACE: tuple[tuple[str, str], ...] = (
    ("claude-code", "claude"),
    ("vscode", "vscode"),
    ("codex", "codex"),
    ("cursor", "cursor"),
    ("agy-cli", "agy"),
)


def _record_retained_unselected(
    target: Path,
    previous: Mapping[str, object],
    manifest: dict[str, object],
    selected_harnesses: tuple[str, ...],
) -> None:
    """Describe prior thin adapters that are outside the selection and still present."""
    from workbay_bootstrap.harnesses import CURSOR_COMMANDS_DEST, CURSOR_REFERENCES_DEST, CURSOR_SKILLS_DEST, HARNESSES

    def projected_paths(ledger: Mapping[str, object], *sections: str) -> set[str]:
        paths: set[str] = set()
        for section in sections:
            rows = ledger.get(section)
            if isinstance(rows, list):
                paths.update(
                    row["path"]
                    for row in rows
                    if isinstance(row, dict)
                    and isinstance(row.get("path"), str)
                    and row.get("source") not in ("local", "retired")
                    and not str(row.get("action", "")).startswith(("skipped", "failed"))
                )
        return paths

    previous_paths = projected_paths(previous, "configs", "surfaces", "retained_unselected")
    carried_paths = previous_paths - projected_paths(manifest, "configs", "surfaces")
    mcp_paths = {key: _MCP_CONFIG_SURFACE_PATHS[f"config_{surface}"] for key, surface in _HARNESS_TO_MCP_SURFACE}
    mcp_paths["grok"] = _GROK_MCP_CONFIG_PATH
    retained: list[dict[str, str]] = []
    for harness, adapter in sorted(HARNESSES.items()):
        if harness in selected_harnesses:
            continue
        adapter_paths = {*adapter.marketplace_paths(), *adapter.materialized_paths()}
        if harness == "cursor":
            # Cursor's activation row names the whole directory. Record its concrete projections.
            adapter_paths.update(
                path.as_posix() for path in (CURSOR_COMMANDS_DEST, CURSOR_SKILLS_DEST, CURSOR_REFERENCES_DEST)
            )
        else:
            adapter_paths.add(adapter.activation_path.as_posix())
        if harness in mcp_paths:
            adapter_paths.add(mcp_paths[harness])
        for path in sorted(adapter_paths & carried_paths):
            if os.path.lexists(target / path):
                retained.append({"harness": harness, "path": path})
    if retained or "retained_unselected" in previous:
        manifest["retained_unselected"] = retained


def _selected_mcp_surfaces(harnesses: tuple[str, ...] | None) -> tuple[str, ...]:
    # A ``plugin``-owned harness receives its servers from the emitted plugin
    # tree only; a root surface on top would be a dual registration (DATA-14).
    owned = tuple(
        (key, surface)
        for key, surface in _HARNESS_TO_MCP_SURFACE
        if surface not in _PLUGIN_OWNABLE_MCP_SURFACES or MCP_REGISTRATION.get(surface) == "root"
    )
    if harnesses is None:
        return tuple(surface for _key, surface in owned)
    selected = set(harnesses)
    return tuple(surface for key, surface in owned if key in selected)


def _write_configs(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
    *,
    include_hooks: bool = True,
    receipt: Any | None = None,
    harnesses: tuple[str, ...] | None = None,
) -> list[dict[str, str]]:
    """Run post-install config writers and return per-surface entries
    suitable for ``manifest['configs']``.

    The MCP config file writers run only when ``mcp_servers`` is provided. The git
    ``core.hooksPath`` writer runs whenever the target looks like a git repo.

    Standalone config writers record failures in the install receipt.
    Scoped projections and graph opt-outs use sync's coordinated publication.
    """
    entries: list[dict[str, str]] = []

    if mcp_servers is not None:
        selected_surfaces = _selected_mcp_surfaces(harnesses)
        # Validate the existing Claude document and the complete incoming map
        # once so a typed refusal never publishes a partial harness set
        # (NW-0226-01R2RV-001 / -003).
        if "claude" in selected_surfaces:
            _load_claude_mcp_document(target / ".mcp.json")
        _validate_managed_mcp_servers(mcp_servers)
        fanout_rows = _mcp_env_override_fanout(target, mcp_servers) if receipt is not None else []
        from workbay_bootstrap.mcp_sync import (
            _lock_mcp_configs,
            _pin_consumer_root,
            _preflight_ledger,
            _read_mcp_ownership,
        )

        if selected_surfaces or (harnesses is None or "grok" in harnesses):
            with _pin_consumer_root(target) as pinned, _lock_mcp_configs(pinned):
                ledger = _preflight_ledger(pinned, tracked_only=True)
                ownership = _read_mcp_ownership(pinned, ledger)
                # Remove only graph registrations owned by the previous install.
                prune_names = (
                    (_CODEBASE_GRAPH_MCP,)
                    if _CODEBASE_GRAPH_MCP not in mcp_servers
                    and any(_CODEBASE_GRAPH_MCP in ownership.surfaces.get(name, {}) for name in selected_surfaces)
                    else ()
                )
                scoped = (
                    (harnesses is None or "grok" in harnesses) and bool(ownership.surfaces.get("grok"))
                ) or any(
                    entry.get("scoped_env_keys")
                    for scoped_servers in ownership.surfaces.values()
                    for entry in scoped_servers.values()
                ) or any(any(spec.get("env_by_harness", {}).values()) for spec in mcp_servers.values())
                if scoped or prune_names:
                    entries.extend(
                        _write_scoped_mcp_configs(
                            pinned,
                            mcp_servers,
                            ownership,
                            receipt=receipt,
                            requested_surfaces=selected_surfaces,
                            prune_names=prune_names,
                        )
                    )
                elif mcp_servers or ownership.surfaces:
                    entries.extend(
                        _write_unscoped_mcp_configs(
                            pinned,
                            mcp_servers,
                            ownership,
                            receipt=receipt,
                            requested_surfaces=selected_surfaces,
                        )
                    )
        _report_mcp_env_override_fanout(
            fanout_rows,
            receipt=receipt,
            successful_paths={entry["path"] for entry in entries},
        )

    if include_hooks:
        hooks_entry = _set_git_hooks_path(target, receipt=receipt)
        if hooks_entry is not None:
            entries.append(hooks_entry)

    return entries


def _write_unscoped_mcp_configs(
    pinned: _PinnedRoot,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    ownership: _McpOwnership,
    *,
    receipt: Any | None,
    requested_surfaces: tuple[str, ...] | None = None,
) -> list[dict[str, str]]:
    from workbay_bootstrap.mcp_sync import (
        _evaluate_surface,
        _preflight_ledger,
        _read_mcp_ownership,
        _root_owned_surfaces,
        _SurfacePlan,
        _write_mcp_scope_state,
    )

    entries = []
    requested_set = set(_root_owned_surfaces() if requested_surfaces is None else requested_surfaces)
    for name, writer in (
        ("claude", _write_mcp_json),
        ("vscode", _write_vscode_mcp_json),
        ("codex", _write_codex_config),
        ("cursor", _write_cursor_mcp_json),
        ("agy", _write_agy_mcp_json),
    ):
        if name not in requested_set:
            continue
        step_name = f"config_{name}"
        try:
            if ownership.needs_write:
                _write_mcp_scope_state(pinned, ownership)
            report = _evaluate_surface(
                pinned, _SurfacePlan(name, mcp_servers), ownership, ownership.env_specs, check_only=False, writer=writer,
            )
        except (InvalidMcpJsonError, InvalidManagedMcpSpecError):
            raise
        except Exception as exc:  # bulkhead: classify, record, continue
            if receipt is None:
                raise
            receipt.failed(
                step_name,
                reason=str(exc),
                failure_class="system" if isinstance(exc, OSError) else "application",
                criticality="continue",
            )
            # A failure after the replace can leave a pending ownership record.
            ownership = _read_mcp_ownership(pinned, _preflight_ledger(pinned, tracked_only=True))
        else:
            entries.append({"path": report.path, "action": report.action})
            if receipt is not None:
                receipt.ok(step_name)
    return entries


def _write_scoped_mcp_configs(
    pinned: _PinnedRoot,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    ownership: _McpOwnership,
    *,
    receipt: Any | None,
    requested_surfaces: tuple[str, ...] | None = None,
    prune_names: tuple[str, ...] = (),
) -> list[dict[str, str]]:
    from workbay_bootstrap.install_receipt import InstallExecutionError
    from workbay_bootstrap.mcp_sync import (
        SurfacePathRefusalError,
        _format_refusal_detail,
        _sync_mcp_configs_pinned,
    )

    if requested_surfaces is None:
        from workbay_bootstrap.mcp_sync import _root_owned_surfaces

        requested_surfaces = _root_owned_surfaces()
    if not requested_surfaces:
        return []
    try:
        report = _sync_mcp_configs_pinned(
            pinned,
            mcp_servers,
            requested=requested_surfaces,
            check_only=False,
            prune_removed_managed=False,
            update_ledger=False,
            ownership=ownership,
            prune_names=prune_names,
        )
    except (OSError, SurfacePathRefusalError) as exc:
        raise InstallExecutionError(
            str(exc), failure_class="system" if isinstance(exc, OSError) else "application"
        ) from exc
    if report.exit_code:
        raise InstallExecutionError(_format_refusal_detail(report.surfaces), failure_class="application")
    entries = []
    keep_grok = bool(_grok_mcp_servers(mcp_servers))
    for surface in report.surfaces:
        if receipt is not None:
            receipt.ok(f"config_{surface.name}")
        if surface.name != "grok" or keep_grok:
            entries.append({"path": surface.path, "action": surface.action})
    return entries


def _run_init_state(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
    *,
    expected_remote_url: str | None = None,
    force_reuse_state: bool = False,
) -> None:
    if not mcp_servers:
        return

    spec = mcp_servers.get("workbay-handoff-mcp")
    if spec is None:
        return

    command = spec.get("command")
    if not isinstance(command, str) or not command:
        raise ValueError("workbay-handoff-mcp config must include a non-empty command")

    raw_args = spec.get("args", [])
    if not isinstance(raw_args, list) or not all(isinstance(arg, str) for arg in raw_args):
        raise ValueError("workbay-handoff-mcp config args must be a list[str]")

    args = list(raw_args)
    raw_env = spec.get("env")
    env_has_state_dir = isinstance(raw_env, Mapping) and "WORKBAY_HANDOFF_STATE_DIR" in raw_env
    if args and args[-1] in {"serve-stdio", "serve-http", "init-state"}:
        args = args[:-1]
    if not any(arg == "--workspace-root" or arg.startswith("--workspace-root=") for arg in args):
        args.extend(["--workspace-root", str(target)])
    if not any(arg == "--state-dir" or arg.startswith("--state-dir=") for arg in args) and not env_has_state_dir:
        args.extend(["--state-dir", str(target / ".task-state")])
    args.append("init-state")
    if expected_remote_url is not None:
        args.extend(["--expected-remote-url", expected_remote_url])
    if force_reuse_state:
        args.append("--force-reuse-state")

    cmd = [command, *args]
    if _is_uvx_command(command):
        # Same source policy as prewarm: a WorkBay member uvx would resolve
        # from an index (a legacy `mcp-workbay-handoff@0.3.9` spec that
        # prewarm deferred) is refused here too, before anything runs.
        from workbay_bootstrap.gitonly_closure import GitonlySourceClosureError, require_closure_member_requirement
        from workbay_bootstrap.install_receipt import InstallExecutionError

        try:
            for requirement in _uvx_requirements(args)[1]:
                require_closure_member_requirement(requirement, cwd=target)
        except GitonlySourceClosureError as refusal:
            message = f"init-state refused: {refusal}"
            # Name the clone-local spec a complete .workbay/remote clone can
            # serve; it is a remedy only, never run in place of the refusal.
            try:
                local_spec = _build_local_handoff_retry_cmd(target, [command, *raw_args])
            except GitonlySourceClosureError:
                local_spec = None
            if local_spec is not None:
                message += (
                    f". A complete WorkBay clone exists at {target.joinpath(*CLONE_SUBDIR)}; configure its"
                    f" clone-local handoff spec instead: {shlex.join(local_spec)}"
                )
            raise InstallExecutionError(message, failure_class="application") from refusal
    env = os.environ.copy()
    if raw_env is not None:
        if not isinstance(raw_env, Mapping) or not all(
            isinstance(key, str) and isinstance(value, str) for key, value in raw_env.items()
        ):
            raise ValueError("workbay-handoff-mcp config env must be a mapping[str, str]")
        env.update(raw_env)

    from workbay_bootstrap.external import run_external

    try:
        run_external(
            cmd,
            call_class="handoff_cli",
            check=True,
            capture_output=True,
            text=True,
            cwd=str(target),
            env=env,
        )
    except subprocess.CalledProcessError as exc:
        from workbay_bootstrap.gitonly_closure import GitonlySourceClosureError
        from workbay_bootstrap.install_receipt import InstallExecutionError

        try:
            retry_cmd = _build_local_handoff_retry_cmd(target, cmd)
        except GitonlySourceClosureError as refusal:
            # Keep the shim's failure and add why the clone retry never ran.
            raise InstallExecutionError(
                f"{_init_state_error(exc)}; local retry refused: {refusal}", failure_class="application"
            ) from refusal
        if retry_cmd is None:
            raise _init_state_error(exc) from exc
        try:
            run_external(
                retry_cmd,
                call_class="handoff_cli",
                check=True,
                capture_output=True,
                text=True,
                cwd=str(target),
                env=env,
            )
        except subprocess.CalledProcessError as retry_exc:
            raise _init_state_error(retry_exc) from retry_exc


def _init_state_error(exc: subprocess.CalledProcessError) -> RuntimeError:
    """Build a user-facing install error with only the child's stderr tail."""
    from workbay_bootstrap.install_receipt import InstallExecutionError

    raw_stderr = exc.stderr or ""
    if isinstance(raw_stderr, bytes):
        stderr = raw_stderr.decode("utf-8", errors="replace")
    else:
        stderr = str(raw_stderr)
    tail = stderr[-4096:].strip()
    message = f"init-state failed (exit {exc.returncode})"
    if tail:
        message += f"; stderr tail:\n{tail}"
    return InstallExecutionError(message, failure_class="application")


def _validate_managed_mcp_servers(
    mcp_servers: Mapping[str, Mapping[str, Any]],
) -> Mapping[str, Mapping[str, Any]]:
    """Refuse a managed map that cannot be published on every surface.

    Shared composer for install/update/repair/mcp-sync. A scalar or otherwise
    non-object ``env`` used to render on JSON surfaces and raise untyped
    ValueError in the Codex renderer, which published a partial set
    (NW-0226-01R2RV-003).
    """
    if not isinstance(mcp_servers, Mapping):
        raise InvalidManagedMcpSpecError(f"mcp_servers must be a mapping, not {type(mcp_servers).__name__}")
    for name, spec in mcp_servers.items():
        if not isinstance(name, str) or not name:
            raise InvalidManagedMcpSpecError("mcp server names must be non-empty strings")
        if not isinstance(spec, Mapping):
            raise InvalidManagedMcpSpecError(f"{name}: server spec must be an object, not {type(spec).__name__}")
        env = spec.get("env")
        if env is not None and (
            not isinstance(env, Mapping)
            or not all(isinstance(key, str) and isinstance(value, str) for key, value in env.items())
        ):
            raise InvalidManagedMcpSpecError(
                f"{name}: env must be a mapping[str, str], not {type(env).__name__}",
                kind="mcp_env_invalid",
            )
        if "env_by_harness" in spec:
            from workbay_system.overlay_tooling.mcp_manifest import env_by_harness_error

            if error := env_by_harness_error(spec["env_by_harness"]):
                raise InvalidManagedMcpSpecError(f"{name}: {error}")
    return mcp_servers


def _project_mcp_env(spec: Mapping[str, Any], harness: str) -> Mapping[str, Any]:
    """Project a validated spec to one harness's public launch config."""
    if "env_by_harness" not in spec:
        return spec
    projected = dict(spec)
    overrides = projected.pop("env_by_harness").get(harness)
    if overrides:
        projected["env"] = {**(spec.get("env") or {}), **overrides}
    return projected


def _canonicalize_managed_servers(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    harness: str,
) -> dict[str, Mapping[str, Any]]:
    """Enforce launch invariants at the render seam, independent of how the
    server map was resolved (install/update/repair/mcp-sync all funnel
    through the renderers). implementation note A1: every managed local
    ``uv run --project`` launcher must pass ``--no-sync`` so server startup
    never re-resolves on the hot path. Idempotent; non-local specs pass
    through unchanged."""
    mcp_servers = _validate_managed_mcp_servers(mcp_servers)
    canonical: dict[str, Mapping[str, Any]] = {}
    target_root = target.resolve()
    for name, unprojected in mcp_servers.items():
        spec = _project_mcp_env(unprojected, harness)
        args = spec.get("args")
        if not (
            spec.get("command") == "uv"
            and isinstance(args, list)
            and args[:1] == ["run"]
            and "--project" in args
            and "--no-sync" not in args
        ):
            canonical[name] = spec
            continue

        project_index = args.index("--project") + 1
        # A ledger snapshot can withhold a credential-bearing argument.
        if project_index >= len(args) or args[project_index] is None:
            canonical[name] = spec
            continue

        project = (target_root / args[project_index]).resolve()
        try:
            project.relative_to(target_root)
        except ValueError:
            canonical[name] = spec
            continue

        # Eligible managed local launcher: inject --no-sync. The pyproject.toml
        # existence check that _local_uv_project_from_spec / _presync_local_mcp_envs
        # apply is intentionally omitted here — the seam canonicalizes the
        # launch command at write time, independent of whether the env has been
        # built yet, so a fresh install's not-yet-synced launcher still lands
        # contention-free. implementation note A1.
        canonical[name] = {**spec, "args": [args[0], "--no-sync", *args[1:]]}
    return canonical


_MCP_WIRING_KEYS = frozenset({"command", "args", "url", "type", "transport", "env"})
_ORIGIN_BOUND_HTTP_AUTH_KEYS = (
    "headers",
    "http_headers",
    "env_http_headers",
    "bearer_token_env_var",
)


@dataclass(frozen=True)
class _McpRenderContext:
    consumer_root: Path
    previous_env_keys: Mapping[str, list[str]]


def _compose_managed_server(previous: Mapping[str, Any], spec: Mapping[str, Any]) -> dict[str, Any]:
    """Replace installer-owned wiring, merge env, keep operator keys.

    ``command`` / ``args`` / transport keys come from the incoming spec so a
    removed upstream key disappears. Inherited HTTP headers and credentials
    stay with the current registration's origin.
    """
    composed = {key: value for key, value in previous.items() if key not in _MCP_WIRING_KEYS}
    if _mcp_url_origin_changed(previous.get("url"), spec.get("url")):
        for key in _ORIGIN_BOUND_HTTP_AUTH_KEYS:
            composed.pop(key, None)
    composed.update(dict(spec))
    previous_env = previous.get("env")
    env = dict(previous_env) if isinstance(previous_env, Mapping) else {}
    spec_env = spec.get("env")
    if isinstance(spec_env, Mapping):
        env.update(spec_env)
    if env:
        composed["env"] = env
    else:
        composed.pop("env", None)
    return composed


def _retire_managed_mcp_env(
    servers: Mapping[str, Any],
    specs: Mapping[str, Mapping[str, Any]],
    previous_env_keys: Mapping[str, list[str]],
) -> None:
    for name, keys in previous_env_keys.items():
        existing = servers.get(name)
        if not isinstance(existing, MutableMapping):
            continue
        if name == _CODEBASE_GRAPH_MCP and name not in specs and not _is_workbay_graph_launcher(existing):
            continue
        env = existing.get("env")
        if isinstance(env, MutableMapping):
            incoming = specs.get(name, {}).get("env") or {}
            for key in set(keys).difference(incoming):
                env.pop(key, None)
            if not env:
                del existing["env"]


def _prepare_mcp_merge(
    target: Path,
    servers: Mapping[str, Any],
    specs: Mapping[str, Mapping[str, Any]],
    *,
    harness: str,
    context: _McpRenderContext | None,
) -> dict[str, Mapping[str, Any]]:
    launch_root = context.consumer_root if context is not None else target
    projected = _canonicalize_managed_servers(launch_root, specs, harness=harness)
    if context is not None:
        _retire_managed_mcp_env(servers, projected, context.previous_env_keys)
    return projected


def _prune_managed_mcp_servers(servers: MutableMapping[str, Any], prune_names: Iterable[str]) -> None:
    """Remove the names selected by the surface's ownership plan."""
    for name in prune_names:
        if name in servers:
            del servers[name]


def _render_mcp_json(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> bytes:
    """Pure render half of the .mcp.json seam: read the existing file
    (if any), compose managed servers under ``mcpServers``, and return
    the bytes that ``_write_mcp_json`` would persist. No filesystem
    mutation.

    ``prune_names`` are server names to remove from the existing
    ``mcpServers`` block before the merge — driven by
    ``sync_mcp_configs(prune_removed_managed=True)`` reading the
    ledger's previously-managed provenance. Default ``()`` keeps the
    install path's behavior byte-identical."""
    path = target / ".mcp.json"
    doc: dict[str, Any] = _load_claude_mcp_document(path)
    servers = doc.get("mcpServers")
    if not isinstance(servers, dict):
        servers = {}
        doc["mcpServers"] = servers
    _prune_managed_mcp_servers(servers, prune_names)
    mcp_servers = _prepare_mcp_merge(target, servers, mcp_servers, harness="claude", context=context)
    for name, spec in mcp_servers.items():
        previous = servers.get(name, {})
        if not isinstance(previous, Mapping):
            previous = {}
        servers[name] = _compose_managed_server(previous, spec)
    return _mcp_json_bytes(path, doc)


def _mcp_json_bytes(path: Path, doc: Mapping[str, Any]) -> bytes:
    """Keep the operator's formatting when the registration already matches."""
    with suppress(FileNotFoundError, json.JSONDecodeError, UnicodeDecodeError):
        original = path.read_bytes()
        if _mcp_values_equal(json.loads(original), doc):
            return original
    return (json.dumps(doc, indent=2) + "\n").encode("utf-8")


def _load_json_or_empty(path: Path) -> dict[str, Any]:
    """Return parsed JSON or ``{}`` when the file is missing or malformed.

    Used for VS Code and Cursor MCP surfaces, which keep their existing
    check/refusal contracts. Claude ``.mcp.json`` must not use this
    fallback — see :func:`_load_claude_mcp_document`.
    """
    if not path.exists():
        return {}
    try:
        loaded = json.loads(path.read_text())
    except (json.JSONDecodeError, UnicodeDecodeError):
        return {}
    return loaded if isinstance(loaded, dict) else {}


def _load_claude_mcp_document(path: Path, *, contents: bytes | None = None) -> dict[str, Any]:
    """Load existing ``.mcp.json``, or ``{}`` when the file is absent.

    A present file that is invalid JSON, a non-object root, or a
    non-object ``mcpServers`` is a typed ``mcp_json_invalid`` refusal.
    Never fall back to ``{}`` for a file that exists but does not parse
    (NW-0226-01R2RV-001).
    """
    try:
        loaded = json.loads((path.read_bytes() if contents is None else contents).decode("utf-8"))
    except FileNotFoundError:
        return {}
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise InvalidMcpJsonError(path, f"invalid JSON ({exc})") from exc
    if not isinstance(loaded, dict):
        raise InvalidMcpJsonError(path, f"root must be a JSON object, not {type(loaded).__name__}")
    if "mcpServers" in loaded and not isinstance(loaded["mcpServers"], dict):
        raise InvalidMcpJsonError(path, "mcpServers must be a JSON object")
    return loaded


def _write_mcp_json(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> dict[str, str]:
    """Deep-merge managed servers into ``<target>/.mcp.json`` under
    ``mcpServers``. Preserves all other keys and other servers."""
    path = target / ".mcp.json"
    existed = path.exists()
    rendered = _render_mcp_json(target, mcp_servers, prune_names=prune_names, context=context)
    path.write_bytes(rendered)
    return {"path": ".mcp.json", "action": "merged" if existed else "created"}


def _render_cursor_mcp_json(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> bytes:
    path = target / ".cursor" / "mcp.json"
    doc: dict[str, Any] = _load_json_or_empty(path)
    servers = doc.get("mcpServers")
    if not isinstance(servers, dict):
        servers = {}
        doc["mcpServers"] = servers
    _prune_managed_mcp_servers(servers, prune_names)
    mcp_servers = _prepare_mcp_merge(target, servers, mcp_servers, harness="cursor", context=context)
    for name, spec in mcp_servers.items():
        previous = servers.get(name, {})
        if not isinstance(previous, Mapping):
            previous = {}
        servers[name] = _compose_managed_server(previous, spec)
    return _mcp_json_bytes(path, doc)


def _write_cursor_mcp_json(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> dict[str, str]:
    """Deep-merge managed servers into ``<target>/.cursor/mcp.json``."""
    path = target / ".cursor" / "mcp.json"
    existed = path.exists()
    rendered = _render_cursor_mcp_json(target, mcp_servers, prune_names=prune_names, context=context)
    if _file_has_bytes(path, rendered):
        return {"path": ".cursor/mcp.json", "action": "unchanged"}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(rendered)
    return {"path": ".cursor/mcp.json", "action": "merged" if existed else "created"}


# Antigravity ``mcp_config.json`` entries carry no transport ``type`` key.
_AGY_OMITTED_SERVER_KEYS: tuple[str, ...] = ("type",)


def _render_agy_mcp_json(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> bytes:
    """Pure render of ``<target>/.agents/mcp_config.json`` (Antigravity).

    Mirrors :func:`_render_cursor_mcp_json` (``mcpServers`` top-level object,
    third-party entries untouched) with ``WORKBAY_HARNESS=agy`` projected
    through ``env_by_harness`` and the transport ``type`` key stripped from
    every managed entry, because the Antigravity schema omits it.
    """
    path = target / ".agents" / "mcp_config.json"
    doc: dict[str, Any] = _load_json_or_empty(path)
    servers = doc.get("mcpServers")
    if not isinstance(servers, dict):
        servers = {}
        doc["mcpServers"] = servers
    _prune_managed_mcp_servers(servers, prune_names)
    mcp_servers = _prepare_mcp_merge(target, servers, mcp_servers, harness="agy", context=context)
    for name, spec in mcp_servers.items():
        previous = servers.get(name, {})
        if not isinstance(previous, Mapping):
            previous = {}
        composed = _compose_managed_server(previous, spec)
        for key in _AGY_OMITTED_SERVER_KEYS:
            composed.pop(key, None)
        servers[name] = composed
    return _mcp_json_bytes(path, doc)


def _write_agy_mcp_json(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> dict[str, str]:
    """Deep-merge managed servers into ``<target>/.agents/mcp_config.json``.

    Production publication goes through ``mcp_sync._atomic_write_surface``,
    which runs this writer in a private staging root and commits the bytes
    with the pinned ``O_DIRECTORY|O_NOFOLLOW`` atomic replace (SEC-01).
    """
    path = target / ".agents" / "mcp_config.json"
    existed = path.exists()
    rendered = _render_agy_mcp_json(target, mcp_servers, prune_names=prune_names, context=context)
    if _file_has_bytes(path, rendered):
        return {"path": _AGY_MCP_CONFIG_PATH, "action": "unchanged"}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(rendered)
    return {"path": _AGY_MCP_CONFIG_PATH, "action": "merged" if existed else "created"}


def _render_vscode_mcp_json(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> bytes:
    """Pure render half of the .vscode/mcp.json seam: read the existing
    file (if any), compose managed servers under ``servers``, and
    return the bytes that ``_write_vscode_mcp_json`` would persist. No
    filesystem mutation (the ``.vscode/`` directory is created by the
    write half).

    ``prune_names`` removes those entries from the existing ``servers``
    block before the merge; see ``_render_mcp_json`` for the contract."""
    path = target / ".vscode" / "mcp.json"
    doc: dict[str, Any] = _load_json_or_empty(path)
    servers = doc.get("servers")
    if not isinstance(servers, dict):
        servers = {}
        doc["servers"] = servers
    _prune_managed_mcp_servers(servers, prune_names)
    mcp_servers = _prepare_mcp_merge(target, servers, mcp_servers, harness="vscode", context=context)
    for name, spec in mcp_servers.items():
        previous = servers.get(name, {})
        if not isinstance(previous, Mapping):
            previous = {}
        servers[name] = _compose_managed_server(previous, spec)
    return _mcp_json_bytes(path, doc)


def _write_vscode_mcp_json(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> dict[str, str]:
    """Deep-merge managed servers into ``<target>/.vscode/mcp.json`` under
    ``servers``. Creates the ``.vscode`` directory if absent."""
    path = target / ".vscode" / "mcp.json"
    existed = path.exists()
    rendered = _render_vscode_mcp_json(target, mcp_servers, prune_names=prune_names, context=context)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(rendered)
    return {"path": ".vscode/mcp.json", "action": "merged" if existed else "created"}


def _load_codex_config(path: Path) -> Any:
    return _load_mcp_toml_config(path, harness="codex")


def _load_mcp_toml_config(path: Path, *, harness: str) -> Any:
    error = f"Invalid {harness.capitalize()} config: {path}"
    if path.exists():
        try:
            doc = tomlkit.parse(path.read_text())
        except (tomlkit.exceptions.TOMLKitError, UnicodeDecodeError) as exc:
            raise InvalidCodexConfigError(error) from exc
    else:
        doc = tomlkit.document()

    keys = ("mcp_servers", "marketplaces", "plugins") if harness == "codex" else ("mcp_servers",)
    for key in keys:
        if key not in doc:
            continue
        if not isinstance(doc[key], Mapping):
            raise InvalidCodexConfigError(f"{error}: {key} must be a table")
        for name, value in doc[key].items():
            if not isinstance(value, Mapping):
                raise InvalidCodexConfigError(f"{error}: {key}.{name} must be a table")
            if key == "mcp_servers" and "env" in value and not isinstance(value["env"], Mapping):
                raise InvalidCodexConfigError(f"{error}: {key}.{name}.env must be a table")
    return doc


def _render_codex_config(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> bytes:
    """Pure render half of the .codex/config.toml seam: read the existing
    TOML (if any), replace the ``[mcp_servers.<name>]`` tables for each
    managed server while preserving operator keys and root comments, and
    return the bytes that ``_write_codex_config`` would persist. No
    filesystem mutation (the ``.codex/`` directory is created by the
    write half).

    ``prune_names`` removes those tables from ``[mcp_servers]`` before
    the managed tables are added; see ``_render_mcp_json`` for the
    contract. Line endings normalize to LF; comments inside replaced managed
    tables are not guaranteed to survive."""
    return _render_mcp_toml_config(target, mcp_servers, harness="codex", prune_names=prune_names, context=context)


def _render_grok_config(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> bytes:
    return _render_mcp_toml_config(target, mcp_servers, harness="grok", prune_names=prune_names, context=context)


def _mcp_values_equal(left: Any, right: Any) -> bool:
    """Compare decoded config values with their types at every depth."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(_mcp_values_equal(value, right[key]) for key, value in left.items())
    if isinstance(left, list):
        return len(left) == len(right) and all(_mcp_values_equal(a, b) for a, b in zip(left, right, strict=True))
    if isinstance(left, float):
        return left.hex() == right.hex()
    return left == right


def _render_mcp_toml_config(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    harness: str,
    prune_names: Iterable[str],
    context: _McpRenderContext | None,
) -> bytes:
    path = target / f".{harness}/config.toml"
    doc = _load_mcp_toml_config(path, harness=harness)
    # Shared with the plugins/marketplaces roots: an absent root is created,
    # an inline root becomes a super-table, a standard table is returned as is.
    servers_table = _codex_activation_root(doc, "mcp_servers")

    _prune_managed_mcp_servers(servers_table, prune_names)

    mcp_servers = _prepare_mcp_merge(target, servers_table, mcp_servers, harness=harness, context=context)
    for name, spec in mcp_servers.items():
        previous = servers_table.get(name)
        composed = _compose_managed_server(previous or {}, spec)
        new_table = tomlkit.table()
        for key, value in composed.items():
            # tomlkit may adjust a nested item's trivia when attaching it.
            new_table[key] = deepcopy(value)
        # Replacing an equivalent TOML table discards its trailing whitespace
        # and comments, including the separator added by Codex activation.
        if previous is not None and _mcp_values_equal(previous.unwrap(), new_table.unwrap()):
            continue
        servers_table[name] = new_table

    return tomlkit.dumps(doc).encode("utf-8")


def _write_codex_config(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> dict[str, str]:
    """Replace the ``[mcp_servers.<name>]`` tables in
    ``<target>/.codex/config.toml`` for each managed server, leaving every
    other root keys and tables intact. Line endings normalize to LF; comments
    inside replaced managed tables are not guaranteed to survive."""
    path = target / ".codex" / "config.toml"
    existed = path.exists()
    rendered = _render_codex_config(target, mcp_servers, prune_names=prune_names, context=context)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(rendered)
    return {"path": ".codex/config.toml", "action": "merged" if existed else "created"}


def _write_grok_config(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    prune_names: Iterable[str] = (),
    context: _McpRenderContext | None = None,
) -> dict[str, str]:
    path = target / _GROK_MCP_CONFIG_PATH
    existed = path.exists()
    rendered = _render_grok_config(target, mcp_servers, prune_names=prune_names, context=context)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(rendered)
    return {"path": _GROK_MCP_CONFIG_PATH, "action": "merged" if existed else "created"}


def _set_git_hooks_path(
    target: Path,
    *,
    receipt: Any | None = None,
) -> dict[str, str] | None:
    """If ``target`` is a git repo, set ``core.hooksPath`` to
    ``scripts/hooks/git`` (under the materialized ``scripts/hooks``
    symlink) and return a manifest entry. Otherwise return ``None``
    (silent skip).

    In a *linked worktree* (``.git`` is a file, not a directory) the value is
    written **worktree-locally** via ``extensions.worktreeConfig`` +
    ``git config --worktree`` so adopting or repairing a worktree never mutates
    the primary's shared ``core.hooksPath`` (implementation note isolation invariant).

    See ``HOOKS_PATH_VALUE`` for why the path includes the ``git/``
    subdirectory.
    """
    dot_git = target / ".git"
    if not dot_git.exists():
        return None
    from workbay_bootstrap.git_write import _git_write

    if dot_git.is_file():
        # Linked worktree: scope the write to this worktree's config only.
        from workbay_bootstrap.worktree_config import (
            enable_worktree_config_with_migration,
        )

        enable_worktree_config_with_migration(target, receipt=receipt)
        _git_write(
            target,
            "config",
            "--worktree",
            "core.hooksPath",
            HOOKS_PATH_VALUE,
            cwd=target,
            receipt=receipt,
        )
        return {"path": "core.hooksPath", "action": "set", "scope": "worktree"}
    _git_write(
        target,
        "config",
        "core.hooksPath",
        HOOKS_PATH_VALUE,
        cwd=target,
        receipt=receipt,
    )
    return {"path": "core.hooksPath", "action": "set"}


# Manifest-driven hook walker.
#
# ``portable_commands.json`` (schema v2) is the single source of truth
# for the per-harness adapter rows that materialize bootstrap-owned
# hooks. The walker reads the manifest from the cloned overlay, filters
# by install profile and the active set of opt-in flags, verifies the
# hook's ``required_artifacts`` exist in the clone, and dispatches each
# selected adapter on its ``patch.operation``. The previous single-harness
# writer (``_write_claude_settings_hooks``) is replaced by this table-driven
# walk so new harnesses (Codex, VS Code, etc.) can be
# added by appending adapter rows to the manifest rather than by
# growing bespoke writers in this module.
#
# Adapter target strings are NEVER hardcoded here — every ``.claude/...``
# / ``.codex/...`` path comes from the manifest. The walker only knows
# how to dispatch operations.

_TEMPLATE_CONSUMER_ROOT = "{{consumer_root}}"


def _load_portable_manifest(clone: Path) -> dict[str, Any]:
    """Read the v2 portable-commands manifest out of the clone.

    Returns ``{}`` when the manifest is absent (older overlays that
    predate schema v2) so the walker becomes a noop instead of raising.
    """
    manifest_path = _resolve_in_clone(clone, GENERATOR_MANIFEST)
    if not manifest_path.is_file():
        return {}
    return json.loads(manifest_path.read_text())


def _render_template(value: Any, *, target: Path) -> Any:
    """Recursively substitute ``{{consumer_root}}`` with the resolved
    consumer-root path inside the adapter ``entry`` template."""
    if isinstance(value, str):
        return value.replace(_TEMPLATE_CONSUMER_ROOT, str(target))
    if isinstance(value, Mapping):
        return {k: _render_template(v, target=target) for k, v in value.items()}
    if isinstance(value, list):
        return [_render_template(v, target=target) for v in value]
    return value


def _resolve_dotted_path(doc: dict[str, Any], json_path: str) -> tuple[dict[str, Any], str]:
    """Resolve a closed-set JSONPath like ``$.hooks.Stop`` to the parent
    container and the leaf key, creating intermediate dicts as needed.

    The walker only dispatches array-merge patches today, so this parser
    is intentionally narrow: ``$.<seg>(.<seg>)*`` with object-keyed
    segments. Anything else raises ``ValueError`` rather than silently
    accepting a path the dispatcher can't honour.
    """
    if not json_path.startswith("$."):
        raise ValueError(f"unsupported json_path {json_path!r}; must start with '$.'")
    segments = json_path[2:].split(".")
    if not segments or not all(segments):
        raise ValueError(f"unsupported json_path {json_path!r}; empty segment")
    parent: dict[str, Any] = doc
    for seg in segments[:-1]:
        nxt = parent.setdefault(seg, {})
        if not isinstance(nxt, dict):
            raise ValueError(f"refusing to merge: {seg!r} along {json_path!r} is not an object")
        parent = nxt
    return parent, segments[-1]


def _apply_merge_array_entry(adapter: Mapping[str, Any], *, target: Path) -> dict[str, str]:
    """Idempotently merge a managed entry into an array container in a
    JSON settings file. ``match_key`` identifies prior managed entries
    for replacement-in-place; everything else is preserved verbatim.
    """
    from .claude_settings import (
        SidecarSymlinkRefusalError,
        merge_adapter_document,
        merge_claude_document,
    )

    target_rel = adapter["target"]
    relative = Path(target_rel)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise ValueError(f"refusing adapter target: {target_rel!r}")
    if any(part.casefold() == ".claude" for part in relative.parts) and relative.parts[0] != ".claude":
        raise SidecarSymlinkRefusalError(f"refusing non-canonical Claude adapter target: {target_rel!r}")
    if relative.parts[0] == ".claude":
        return merge_claude_document(
            target,
            relative,
            lambda doc: _merge_array_document(doc, adapter["patch"], target_rel),
        )

    return merge_adapter_document(
        target,
        relative,
        lambda doc: _merge_array_document(doc, adapter["patch"], target_rel),
    )


def _merge_array_document(doc, patch, settings_path):
    """Merge in memory; persistence belongs to the destination's writer."""
    if not isinstance(doc, dict):
        raise ValueError(f"refusing to merge hook into {settings_path}: existing JSON document is not an object")

    parent, leaf_key = _resolve_dotted_path(doc, patch["json_path"])
    array_raw = parent.get(leaf_key, [])
    if not isinstance(array_raw, list):
        raise ValueError(f"refusing to merge hook into {settings_path}: {patch['json_path']!r} is not a list")

    managed_entry = patch["entry"]
    match_key = patch["match_key"]
    if not isinstance(managed_entry, Mapping) or match_key not in managed_entry:
        raise ValueError(f"adapter entry missing match_key {match_key!r}: {managed_entry!r}")
    match_value = managed_entry[match_key]

    new_array: list[Any] = []
    replaced = False
    matched_existing = False
    for item in array_raw:
        if isinstance(item, Mapping) and item.get(match_key) == match_value:
            matched_existing = True
            if not replaced:
                new_array.append(managed_entry)
                replaced = True
            continue
        new_array.append(item)
    if not replaced:
        new_array.append(managed_entry)

    parent[leaf_key] = new_array
    return matched_existing


_ADAPTER_DISPATCH: dict[str, Any] = {
    "merge_array_entry": _apply_merge_array_entry,
}


def _walk_hook_adapters(
    *,
    manifest: Mapping[str, Any],
    clone: Path,
    target: Path,
    profile: str,
    active_flags: set[str],
) -> list[dict[str, str]]:
    """Walk ``manifest.hooks`` and apply each adapter whose opt_in_flag is
    in ``active_flags``. Hooks whose ``profiles`` do not include the
    active install profile are skipped. When at least one adapter is
    selected, every ``required_artifacts`` row is verified to exist in
    the clone before any file is touched — opting in to a hook whose
    artifacts are missing is a hard fail."""
    configs: list[dict[str, str]] = []
    if not isinstance(manifest, Mapping):
        return configs
    hooks = manifest.get("hooks")
    if not isinstance(hooks, list):
        return configs

    for hook in hooks:
        if not isinstance(hook, Mapping):
            continue
        hook_profiles = hook.get("profiles") or []
        if profile not in hook_profiles and "all" not in hook_profiles:
            continue
        adapters = hook.get("adapters") or []
        selected = [a for a in adapters if isinstance(a, Mapping) and a.get("opt_in_flag") in active_flags]
        if not selected:
            continue
        # Required-artifacts gate: refuse to silently skip a user-requested
        # hook just because the overlay clone is missing the script.
        for artifact in hook.get("required_artifacts") or []:
            consumer_path = artifact.get("consumer_path") if isinstance(artifact, Mapping) else None
            if not consumer_path:
                continue
            resolved = _resolve_in_clone(clone, consumer_path)
            if not resolved.is_file():
                raise RuntimeError(
                    f"hook {hook.get('hook_id')!r}: required artifact "
                    f"{consumer_path!r} is missing in the overlay clone "
                    f"(expected at {resolved}). Cannot honour the opt-in."
                )
        for adapter in selected:
            op = adapter["patch"]["operation"]
            handler = _ADAPTER_DISPATCH.get(op)
            if handler is None:
                raise NotImplementedError(f"hook {hook.get('hook_id')!r}: unknown adapter patch operation {op!r}")
            row = handler(adapter, target=target)
            # internal: tag the row so doctor/update can tell a
            # hook-adapter config apart from unrelated rows sharing the
            # same path (e.g. `.claude/settings.json` from the settings
            # writer) and so `update` can re-derive the opt-in flags.
            row["kind"] = "hook_adapter"
            row["opt_in_flag"] = str(adapter.get("opt_in_flag"))
            configs.append(row)
            # internal: Claude only auto-ignores `.claude/settings.local.json`
            # when it created the file itself, so a workbay-written
            # user-owned-local Claude settings file must get its .gitignore
            # entry from us — otherwise an opt-in `*-hook-local` install (with
            # no residual migration to trigger the wholesale writer's own
            # gitignore step) leaves a tracked, un-ignored local file. Keyed off
            # the manifest write_kind/harness rather than a hardcoded path so
            # install.py stays free of settings-path literals.
            if adapter.get("harness") == "claude-code" and adapter.get("write_kind") == "user_owned_local":
                from workbay_bootstrap.claude_settings import (
                    ensure_claude_settings_local_gitignore,
                )

                configs.append(ensure_claude_settings_local_gitignore(target))
    return configs
