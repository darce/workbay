"""Adopt the bootstrap overlay into a linked git worktree (implementation note, Slice S1).

A linked worktree shares the primary's ``.git`` but not gitignored files, so the
bootstrap overlay is absent until it is adopted. ``adopt_worktree`` re-runs the
*existing* install materialization passes against the worktree, but with
the primary's clone or the installed ``workbay-system`` package payload as the
source — reusing the battle-tested carve logic,
foreign-file precedence, relative links to the source, and the lifecycle
real-file hoist. The remote transport and its VM companions are regular files
because native submission admits the worktree's own copy.

Isolation is safe-by-construction rather than via a runtime allow-list (decision
``adopt-drop-runtime-allowlist-for-materializer-scope-invariant``):

* The materializer only ever touches the recorded shared/generated/lifecycle
  surfaces + the clone — the per-worktree mutable set (``.task-state``,
  ``state-backups`` …) is never a
  surface, so it is never adopted.
* ``.workbay/`` is kept a real *local* directory; only its ``remote`` and
  ``generated`` children are symlinked to the primary, so sibling per-worktree
  state under ``.workbay/`` stays local.
* ``_run_init_state`` / MCP presync are intentionally NOT run — the worktree uses
  the primary-rooted MCP server; adopt never fabricates a second ``.task-state``.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import shutil
import stat
import subprocess
import sys
from collections.abc import Callable, Mapping
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

# ``workbay_bootstrap.__init__`` re-exports the install *function*, which
# shadows the submodule only under *attribute* access (``import ... as`` and
# ``getattr(pkg, "install")`` both yield the function). A direct
# ``from workbay_bootstrap.install import ...`` submodule import is
# unaffected — no importlib indirection needed. adopt reuses the install
# materializer's surface enumeration + apply passes (shared so apply and
# ``--check`` cannot desync); the private names below are install internals it
# orchestrates.
from workbay_bootstrap import hook_helpers as _file_io
from workbay_bootstrap.activation import (
    AGY_PLUGINS_POINTER_PATH,
    agy_plugin_surface_problems,
    grok_plugin_surface_problems,
    materialize_grok_plugin_symlink,
    plugin_activation_row,
)
from workbay_bootstrap.external import run_external
from workbay_bootstrap.explicit_review_projection import (
    PROJECTED_EXPLICIT_REVIEW_RELPATH,
    project_explicit_review_to_harnesses,
    verify_explicit_review_projections,
)
from workbay_bootstrap.harnesses import (
    CURSOR_HOOKS_PATH,
    PLUGIN_NAME,
    cursor_native_surface_problems,
    cursor_root_surface_dests,
    write_plugin_activation,
)
from workbay_bootstrap.install import (
    GROK_PLUGIN_DEST,
    HOOKS_PATH_VALUE,
    LEGACY_LIFECYCLE_INCLUDE_SENTINEL_BEGIN,
    LIFECYCLE_HOISTS,
    LIFECYCLE_INCLUDE_SENTINEL_BEGIN,
    RUNTIME_ROOT_DIRNAME,
    InstallPreflightError,
    _ensure_consumer_gitignore_block,
    _ensure_consumer_makefile_include,
    _git,
    _install_lifecycle_profile,
    _is_repointable_bootstrap_symlink,
    _leaking_overlay_entries,
    _materialize_cursor_plugin,
    _materialize_one_symlink,
    _manifest_source_kind,
    _package_source_root,
    _plugin_tree_out,
    _preflight_package_source,
    _prepare_carved_parent,
    _prepare_generated_surfaces,
    _raw_symlink_target_path,
    _resolve_in_clone,
    _set_git_hooks_path,
    iter_expected_surface_targets,
)
from workbay_bootstrap.state_machine_projection import _path_present
from workbay_bootstrap.worktree import (
    WorktreeError,
    is_linked_worktree,
    overlay_is_materialized,
    primary_overlay_root,
)

_RUNTIME = RUNTIME_ROOT_DIRNAME  # ".workbay"
_WORKBAY_CHILDREN = ("remote", "generated")
_TRANSPORT_SCRIPT = "scripts/remote_agent.sh"
_TRANSPORT_COPY_MODES = {
    _TRANSPORT_SCRIPT: 0o755,
    "scripts/vm/host_reservation.py": 0o644,
    "scripts/vm/workbay-lane-queue.timer": 0o644,
}
_TRANSPORT_COPY_MAX_BYTES = 8 * 1024 * 1024
# Private per-worktree record of the transport copies adopt published, so an
# overlay upgrade can refresh an untouched previous copy (but never a local edit).
_TRANSPORT_RECEIPT = "adopted-transport-digests.json"
_TRANSPORT_RECEIPT_SCHEMA = 1
_TRANSPORT_RECEIPT_MAX_BYTES = 64 * 1024


class OverlayNotMaterializedError(WorktreeError):
    """The resolved primary has no materialized overlay to adopt from."""


class PackageSourceError(WorktreeError):
    """The installed workbay-system package cannot safely supply the overlay."""


class AgyMcpConfigRefusedError(WorktreeError):
    """The worktree's ``.agents/mcp_config.json`` carrier was refused (SECD-05).

    Raised after the rest of the overlay is materialized, so a symlinked
    ``.agents`` / destination never yields an "adopted" success (CLI exit 1).
    """


class McpVerificationFailedError(WorktreeError):
    """Opted-in live MCP verification of the adopted worktree failed (OBS-08).

    Raised *after* worktree adoption has completed on disk — the overlay is
    adopted; only the post-adoption boot check failed. ``mcp_health_report``
    carries the :class:`~workbay_bootstrap.mcp_health.McpLifecycleVerificationReport`
    and ``receipt`` the adoption receipt (``ok=False``,
    ``reason="mcp_health_failed"``, ``mcp_health`` attached). Both default to
    ``None`` so ``McpVerificationFailedError(message)`` keeps working.
    """

    def __init__(self, message: str, *, report: Any = None, receipt: Mapping[str, Any] | None = None) -> None:
        super().__init__(message)
        self.mcp_health_report = report
        self.receipt = receipt


def _materialize_workbay_child(target: Path, primary: Path, child: str) -> bool:
    """Symlink ``target/.workbay/<child>`` -> ``primary/.workbay/<child>``.

    ``.workbay/`` itself stays a real local directory (created if absent) so
    sibling per-worktree state does not leak across worktrees. The child link is
    relative for relocation safety. Foreign/real local content at the child path
    is left untouched (overlay precedence). Returns True when the source exists.
    """
    src = primary / _RUNTIME / child
    if not src.exists():
        return False
    ws = target / _RUNTIME
    if ws.is_symlink():
        # A pre-existing .workbay SYMLINK would route the remote/generated
        # child links THROUGH it (into the primary or a foreign dir) — exactly
        # the cross-worktree contamination the isolation invariant forbids.
        # Replace it with a real local directory before materializing children.
        ws.unlink()
    ws.mkdir(parents=True, exist_ok=True)
    dest = ws / child
    rel = os.path.relpath(src, ws)
    if dest.is_symlink():
        if dest.resolve(strict=False) == src.resolve():
            return True
        dest.unlink()
    elif dest.exists():
        return True  # foreign/real local content wins
    dest.symlink_to(rel, target_is_directory=src.is_dir())
    return True


def _primary_has_effective_agy(primary: Path) -> bool:
    return (_plugin_tree_out(primary, "effective") / "agy").is_dir()


def _ensure_relative_symlink(dest: Path, src: Path) -> None:
    if dest.is_symlink():
        if dest.resolve(strict=False) == src.resolve():
            return
        dest.unlink()
    elif dest.exists():
        return  # foreign/real local content wins
    rel = os.path.relpath(src, dest.parent)
    dest.symlink_to(rel, target_is_directory=src.is_dir())


def _agy_tree_snapshot(root: Path, *, allow_symlinks: bool) -> dict[str, bytes] | None:
    """Snapshot the shared AGY files, excluding the worktree-local routing projection."""
    if not root.is_dir() or (not allow_symlinks and root.is_symlink()):
        return None
    projection = root / PROJECTED_EXPLICIT_REVIEW_RELPATH
    files: dict[str, bytes] = {}
    for dirpath, dirnames, filenames in os.walk(root, followlinks=allow_symlinks):
        cur = Path(dirpath)
        if cur == projection.parent and projection.name in dirnames:
            dirnames.remove(projection.name)
        if not allow_symlinks:
            for dname in dirnames:
                if (cur / dname).is_symlink():
                    return None
        for fname in filenames:
            fpath = cur / fname
            if fpath == projection:
                continue
            if not allow_symlinks and fpath.is_symlink():
                return None
            rel = fpath.relative_to(root).as_posix()
            try:
                files[rel] = fpath.read_bytes()
            except OSError:
                return None
    return files


def _agy_trees_match(src: Path, dest: Path) -> bool:
    src_snap = _agy_tree_snapshot(src, allow_symlinks=True)
    dest_snap = _agy_tree_snapshot(dest, allow_symlinks=False)
    return src_snap is not None and dest_snap is not None and src_snap == dest_snap


def _agy_routing_drifts(target: Path, src: Path, dest: Path) -> bool:
    try:
        return not verify_explicit_review_projections(target, {"agy": dest})["ok"]
    except ModuleNotFoundError as exc:
        # Bootstrap-only installs can have an AGY tree without a routing projection.
        if exc.name != "workbay_orchestrator_mcp" or any(
            _path_present(directory / PROJECTED_EXPLICIT_REVIEW_RELPATH) for directory in (src, dest)
        ):
            raise
        return False


def _materialize_generated_with_local_agy(target: Path, primary: Path) -> bool:
    """Materialize ``.workbay/generated`` with a real in-worktree ``effective/agy`` copy.

    Live ``agy -p`` refuses plugin trees reached through symlinks escaping the
    worktree root (S1b). Keep ``base/`` and sibling ``effective/{claude,codex,
    cursor,grok}`` symlinked to primary while copying ``effective/agy`` into a
    real directory contained inside ``target``.
    """
    primary_gen = primary / _RUNTIME / "generated"
    if not primary_gen.exists():
        return False
    ws = target / _RUNTIME
    if ws.is_symlink():
        ws.unlink()
    ws.mkdir(parents=True, exist_ok=True)

    spine: tuple[tuple[Path, Path, str], ...] = (
        (ws / "generated", primary_gen, "plugins"),
        (ws / "generated" / "plugins", primary_gen / "plugins", PLUGIN_NAME),
        (
            ws / "generated" / "plugins" / PLUGIN_NAME,
            primary_gen / "plugins" / PLUGIN_NAME,
            "effective",
        ),
        (
            ws / "generated" / "plugins" / PLUGIN_NAME / "effective",
            primary_gen / "plugins" / PLUGIN_NAME / "effective",
            "agy",
        ),
    )
    for t_dir, p_dir, keep_local in spine:
        if t_dir.is_symlink():
            t_dir.unlink()
        t_dir.mkdir(parents=True, exist_ok=True)
        if p_dir.is_dir():
            for child in p_dir.iterdir():
                if child.name == keep_local:
                    continue
                _ensure_relative_symlink(t_dir / child.name, child)

    src_agy = _plugin_tree_out(primary, "effective") / "agy"
    dest_agy = _plugin_tree_out(target, "effective") / "agy"
    if dest_agy.is_symlink():
        dest_agy.unlink()
    if dest_agy.is_dir() and _agy_trees_match(src_agy, dest_agy):
        return True
    if dest_agy.exists():
        if dest_agy.is_dir():
            shutil.rmtree(dest_agy)
        else:
            dest_agy.unlink()
    projection = src_agy / PROJECTED_EXPLICIT_REVIEW_RELPATH
    shutil.copytree(
        src_agy, dest_agy, symlinks=False,
        ignore=lambda directory, _names: (projection.name,) if Path(directory) == projection.parent else (),
    )
    return True


def _generated_agy_tree_drifts(target: Path, primary: Path) -> bool:
    """Return True iff the local-copy ``effective/agy`` layout or siblings drifted."""
    ws = target / _RUNTIME
    if ws.is_symlink() or not ws.is_dir():
        return True
    primary_gen = primary / _RUNTIME / "generated"
    spine: tuple[tuple[Path, Path, str], ...] = (
        (ws / "generated", primary_gen, "plugins"),
        (ws / "generated" / "plugins", primary_gen / "plugins", PLUGIN_NAME),
        (
            ws / "generated" / "plugins" / PLUGIN_NAME,
            primary_gen / "plugins" / PLUGIN_NAME,
            "effective",
        ),
        (
            ws / "generated" / "plugins" / PLUGIN_NAME / "effective",
            primary_gen / "plugins" / PLUGIN_NAME / "effective",
            "agy",
        ),
    )
    for t_dir, p_dir, keep_local in spine:
        if t_dir.is_symlink() or not t_dir.is_dir():
            return True
        if p_dir.is_dir():
            for child in p_dir.iterdir():
                if child.name == keep_local:
                    continue
                t_child = t_dir / child.name
                if t_child.is_symlink():
                    if t_child.resolve(strict=False) != child.resolve():
                        return True
                elif not t_child.exists():
                    return True

    src_agy = _plugin_tree_out(primary, "effective") / "agy"
    dest_agy = _plugin_tree_out(target, "effective") / "agy"
    if dest_agy.is_symlink() or not dest_agy.is_dir():
        return True
    try:
        dest_agy.resolve().relative_to(target.resolve())
        return not _agy_trees_match(src_agy, dest_agy) or _agy_routing_drifts(target, src_agy, dest_agy)
    except (ImportError, OSError, ValueError):
        return True


def _hooks_path_value(target: Path) -> str:
    try:
        return _git("config", "core.hooksPath", cwd=target)
    except subprocess.CalledProcessError:
        return ""


def _materialize_cursor_mcp_config(target: Path, primary: Path) -> dict[str, str] | None:
    source = primary / ".cursor" / "mcp.json"
    if not source.is_file():
        return None
    dest = target / ".cursor" / "mcp.json"
    existed = dest.exists() or dest.is_symlink()
    if not dest.is_symlink() and dest.exists() and not dest.is_file():
        return {
            "path": ".cursor/mcp.json",
            "action": "skipped_foreign_content",
            "kind": "cursor_mcp_config",
        }
    if not _adopt_cursor_mcp_ownership(target, primary):
        dest.parent.mkdir(parents=True, exist_ok=True)
        if existed:
            dest.unlink()
        dest.write_bytes(source.read_bytes())
    return {
        "path": ".cursor/mcp.json",
        "action": "updated" if existed else "created",
        "kind": "cursor_mcp_config",
    }


def _adopt_cursor_mcp_ownership(target: Path, primary: Path) -> bool:
    """Copy Cursor with its ownership, installing Grok's shielding first."""
    from workbay_bootstrap.mcp_sync import (
        _SURFACE_PATHS,
        _evaluate_surface,
        _lock_mcp_configs,
        _open_relative_regular_file,
        _pin_consumer_root,
        _pin_contained_parent,
        _plan_mcp_surfaces,
        _preflight_ledger,
        _publish_mcp_surface,
        _read_mcp_ownership,
        _rewrite_ledger_mcp_servers,
        _snapshot_mcp_env,
        _SurfacePlan,
    )
    from workbay_bootstrap.subcommands import _preserved_mcp_servers

    path = _SURFACE_PATHS["cursor"]
    with _pin_consumer_root(primary) as source, _lock_mcp_configs(source, shared=True):
        primary_ledger = _preflight_ledger(source, tracked_only=True) or {}
        primary_state = _read_mcp_ownership(source, primary_ledger)
        cursor_entries = primary_state.surfaces.get("cursor", {})
        native_entries = primary_state.surfaces.get("grok", {})
        env_specs = primary_state.env_specs
        if env_specs is None and not (cursor_entries or native_entries):
            return False
        with os.fdopen(_open_relative_regular_file(source.fd, path), "rb") as stream:
            rendered = stream.read()
        try:
            cursor_servers = json.loads(rendered)["mcpServers"]
        except (ValueError, KeyError, TypeError) as exc:
            raise WorktreeError(f"cannot adopt {path} from {primary}: invalid managed MCP config") from exc
        if not isinstance(cursor_servers, dict):
            raise WorktreeError(f"cannot adopt {path} from {primary}: mcpServers must be an object")

        native_specs = {}
        scoped_cursor = {name for name, entry in cursor_entries.items() if entry.get("scoped_env_keys")}
        if native_entries or scoped_cursor or env_specs is None:
            try:
                managed = _preserved_mcp_servers(primary, primary_ledger, recover_missing=True) or {}
            except ValueError as exc:
                raise WorktreeError(str(exc)) from exc
            # A selective sync in the primary can leave its Cursor projection
            # scoped until the next pass. Use the same retirement rules here.
            for plan in _plan_mcp_surfaces(("grok",), managed, primary_state.surfaces, ()):
                native_specs.update(plan.specs)
            if env_specs is None:
                env_specs = _snapshot_mcp_env(managed)
        if unprotected := scoped_cursor - native_specs.keys():
            raise WorktreeError(
                f"cannot adopt scoped Cursor MCP servers {', '.join(sorted(unprotected))} without native Grok specs. "
                f"Run repair with --mcp-servers PATH in {primary} first."
            )

    with _pin_consumer_root(target) as pinned, _lock_mcp_configs(pinned):
        ledger = _preflight_ledger(pinned, tracked_only=True) or {}
        state = _read_mcp_ownership(pinned, ledger)
        copied_names = set(primary_ledger.get("mcp_servers") or []).intersection(cursor_servers) | native_specs.keys()
        adopted_env = dict(state.env_specs or {})
        # Set iteration order follows PYTHONHASHSEED; tracked ledger bytes must not (DATA-14).
        for name in sorted(copied_names):
            adopted_env.pop(name, None)
            if name in env_specs:
                adopted_env[name] = env_specs[name]
        adopted_env = {name: adopted_env[name] for name in sorted(adopted_env)}
        if native_specs:
            _evaluate_surface(pinned, _SurfacePlan("grok", native_specs), state, adopted_env, check_only=False)
        with _pin_contained_parent(pinned, path, create=True) as contained:
            _publish_mcp_surface(pinned, "cursor", contained, rendered, state, (cursor_entries, adopted_env))
        names = set(ledger.get("mcp_servers") or []) | copied_names
        _rewrite_ledger_mcp_servers(pinned, sorted(names))
    return True


_AGY_MCP_CONFIG_KIND = "agy_mcp_config"


def _primary_agy_managed_entries(primary: Path) -> dict[str, object] | None:
    """The primary's *managed* AGY MCP entries, or ``None`` to skip (API-09).

    Gated on AGY ownership: only servers the primary's ledger records as
    managed on the ``agy`` surface (``mcp_ownership.surfaces.agy``) — plus the
    ledger's ``mcp_servers`` when the primary carries an effective AGY plugin
    tree — are carried. A purely user-authored primary file, a missing or
    unreadable ledger / file, or valid JSON without an ``mcpServers`` object
    (e.g. ``{}``) is a clean skip, never a mid-adoption abort. Everything is
    read through the pinned no-follow root descriptor (SEC-01).
    """
    from workbay_bootstrap.mcp_sync import (
        _SURFACE_PATHS,
        SurfacePathRefusalError,
        _lock_mcp_configs,
        _open_relative_regular_file,
        _pin_consumer_root,
        _preflight_ledger,
        _read_mcp_ownership,
    )

    path = _SURFACE_PATHS["agy"]
    try:
        with _pin_consumer_root(primary) as source, _lock_mcp_configs(source, shared=True):
            ledger = _preflight_ledger(source, tracked_only=True) or {}
            owned = set(_read_mcp_ownership(source, ledger).surfaces.get("agy", {}))
            declared = ledger.get("mcp_servers")
            if _primary_has_effective_agy(primary) and isinstance(declared, list):
                owned.update(name for name in declared if isinstance(name, str))
            if not owned:
                return None
            with os.fdopen(_open_relative_regular_file(source.fd, path), "rb") as stream:
                rendered = stream.read()
    except (OSError, ValueError, SurfacePathRefusalError):
        # Missing / unreadable / refused primary carrier or ledger: nothing
        # managed to carry (SurfacePathRefusalError is a ValueError).
        return None
    try:
        servers = json.loads(rendered).get("mcpServers")
    except (ValueError, AttributeError):
        return None
    if not isinstance(servers, dict):
        return None
    managed = {name: entry for name, entry in servers.items() if name in owned}
    return managed or None


def _agy_doc_servers(raw: bytes | None) -> tuple[dict[str, object], dict[str, object]]:
    """``(document, mcpServers)`` of a worktree carrier; malformed reads as empty.

    Mirrors the agy renderer's ``_load_json_or_empty`` contract.
    """
    doc: object = {}
    if raw:
        try:
            doc = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            doc = {}
    if not isinstance(doc, dict):
        doc = {}
    servers = doc.get("mcpServers")
    if not isinstance(servers, dict):
        servers = {}
    return doc, servers


def _managed_entries_match(servers: Mapping[str, object], managed: Mapping[str, object]) -> bool:
    return all(servers.get(name) == entry for name, entry in managed.items())


def _materialize_agy_mcp_config(target: Path, primary: Path) -> dict[str, str] | None:
    """Merge the primary's managed Antigravity MCP entries into ``target``.

    ``registration.agy: root`` makes ``<workspace>/.agents/mcp_config.json`` the
    sole AGY MCP carrier (DATA-14), and a linked worktree does not share that
    gitignored file. Only the primary's *managed* entries
    (:func:`_primary_agy_managed_entries`) are merged; worktree-local
    third-party servers and other top-level keys survive untouched (DATA-14).
    The result is published through the same pinned
    ``O_DIRECTORY|O_NOFOLLOW`` atomic replace every MCP surface uses, so a
    symlinked ``.agents`` / destination in the worktree is refused rather than
    followed (SEC-01 / SECD-05). Ownership stays with the primary's ledger.
    """
    from workbay_bootstrap.mcp_sync import (
        _SURFACE_PATHS,
        SurfacePathRefusalError,
        _lock_mcp_configs,
        _McpOwnership,
        _pin_consumer_root,
        _pin_contained_parent,
        _publish_mcp_surface,
    )

    path = _SURFACE_PATHS["agy"]
    managed = _primary_agy_managed_entries(primary)
    if managed is None:
        return None
    try:
        with (
            _pin_consumer_root(target) as pinned,
            _lock_mcp_configs(pinned),
            _pin_contained_parent(pinned, path, create=True) as contained,
        ):
            parent_fd, dest_name, _dest, _validate = contained
            try:
                with os.fdopen(_open_dest_no_follow(parent_fd, dest_name), "rb") as stream:
                    current: bytes | None = stream.read()
            except FileNotFoundError:
                current = None
            doc, servers = _agy_doc_servers(current)
            if current is not None and _managed_entries_match(servers, managed):
                return {"path": path, "action": "unchanged", "kind": _AGY_MCP_CONFIG_KIND}
            servers.update(managed)
            doc["mcpServers"] = servers
            rendered = (json.dumps(doc, indent=2) + "\n").encode("utf-8")
            _publish_mcp_surface(pinned, "agy", contained, rendered, _McpOwnership(), None)
    except SurfacePathRefusalError as exc:
        return {"path": path, "action": "invalid_surface_path", "kind": _AGY_MCP_CONFIG_KIND, "message": str(exc)}
    return {
        "path": path,
        "action": "created" if current is None else "updated",
        "kind": _AGY_MCP_CONFIG_KIND,
    }


def _open_dest_no_follow(parent_fd: int, name: str) -> int:
    from workbay_bootstrap.mcp_sync import SurfacePathRefusalError

    try:
        return os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
    except FileNotFoundError:
        raise
    except OSError as exc:
        raise SurfacePathRefusalError(f"refusing non-regular or symlink destination: {name}") from exc


def _agy_mcp_config_drifts(target: Path, primary: Path) -> bool:
    """True when a managed primary AGY entry is missing or different in ``target``.

    Only the primary's *managed* entries are compared: worktree-local
    third-party servers are never drift. A missing or symlinked worktree
    carrier is drift; a primary with nothing managed (unowned, missing,
    unreadable or ``mcpServers``-less file) never reports drift here.
    """
    managed = _primary_agy_managed_entries(primary)
    if managed is None:
        return False
    dest = target / ".agents" / "mcp_config.json"
    if dest.is_symlink() or (target / ".agents").is_symlink() or not dest.is_file():
        return True
    try:
        raw = dest.read_bytes()
    except OSError:
        return True
    return not _managed_entries_match(_agy_doc_servers(raw)[1], managed)


def _link_drifts(
    target_path: Path,
    expected_src: Path,
    clone_resolved: Path,
    remote_subtree_prefix: str,
) -> bool:
    """True iff a bootstrap-owned surface link is missing or stale.

    Shares the repoint rule with apply via
    ``install._is_repointable_bootstrap_symlink`` so ``--check`` and apply cannot
    disagree: a correct symlink (resolves to ``expected_src``) is clean; a
    repointable bootstrap-owned link (stale in-tree pointer, or a dangling link
    naming a relocated ``.workbay/remote`` clone) is drift; a foreign symlink
    (resolving, or dangling but not naming our clone) and real local content keep
    local precedence; an absent target is drift.
    """
    if target_path.is_symlink():
        if target_path.resolve(strict=False) == expected_src.resolve():
            return False
        raw = _raw_symlink_target_path(target_path)
        return _is_repointable_bootstrap_symlink(target_path, raw, clone_resolved, remote_subtree_prefix)
    if target_path.exists():
        return False  # real local content — overlay precedence
    return True  # absent


def _read_transport_source(path: Path, *, executable: bool = False) -> bytes | None:
    try:
        with ExitStack() as descriptors:
            parent = _file_io._keep(descriptors, _file_io._absolute_directory(path.parent))
            data, info = _file_io._read_file(parent, path.name, limit=_TRANSPORT_COPY_MAX_BYTES)
    except (OSError, _file_io._Refused):
        return None  # An unsafe primary candidate never displaces the payload.
    if executable and not info.st_mode & 0o111:
        return None
    return data or None


def _transport_parent(
    root_fd: int, relative: str, descriptors: ExitStack, *, create: bool,
) -> int | None:
    parent_fd = root_fd
    for part in Path(relative).parts[:-1]:
        if create:
            with suppress(FileExistsError):
                os.mkdir(part, dir_fd=parent_fd)
        directory = _file_io._existing_directory(parent_fd, part, descriptors)
        if directory is None:
            if create:
                raise OSError(f"directory disappeared during provisioning: {part}")
            return None
        parent_fd = directory
    return parent_fd


def _transport_stat(parent_fd: int, name: str) -> os.stat_result | None:
    try:
        return os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        return None


def _transport_stamp(info: os.stat_result | None) -> tuple[int, ...] | None:
    if info is None:
        return None
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _write_transport_copy(
    dest: Path, parent_fd: int, data: bytes, mode: int, previous: os.stat_result | None,
) -> None:
    def validate_parent() -> None:
        with ExitStack() as descriptors:
            current = _file_io._keep(descriptors, _file_io._absolute_directory(dest.parent))
            if not os.path.samestat(os.fstat(current), os.fstat(parent_fd)):
                raise OSError("parent changed during publication")

    validate_parent()
    temporary = f".{dest.name}.{secrets.token_hex(8)}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    descriptor = os.open(temporary, flags, 0o600, dir_fd=parent_fd)
    staged: os.stat_result | None = None
    try:
        with os.fdopen(descriptor, "wb") as stream:
            staged = os.fstat(stream.fileno())
            stream.write(data)
            stream.flush()
            os.fchmod(stream.fileno(), mode)
            os.fsync(stream.fileno())
            staged = os.fstat(stream.fileno())

        validate_parent()
        if _transport_stamp(_transport_stat(parent_fd, temporary)) != _transport_stamp(staged):
            raise OSError("temporary copy changed before publication")
        if _transport_stamp(_transport_stat(parent_fd, dest.name)) != _transport_stamp(previous):
            raise OSError("destination changed before publication")
        if previous is None:
            # Atomic no-clobber publication if a local file appeared after inspection.
            os.link(temporary, dest.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd, follow_symlinks=False)
        else:
            os.replace(temporary, dest.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        validate_parent()
        published = _transport_stat(parent_fd, dest.name)
        if published is None or not os.path.samestat(staged, published):
            raise OSError("destination changed during publication")
    finally:
        remaining = _transport_stat(parent_fd, temporary)
        if staged is not None and remaining is not None and os.path.samestat(staged, remaining):
            with suppress(FileNotFoundError):
                os.unlink(temporary, dir_fd=parent_fd)


def _transport_digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _is_sha256_hex(value: object) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _read_transport_receipt(root_fd: int) -> dict[str, str] | None:
    """Prior-adoption digests: ``{}`` when absent, ``None`` when present but untrusted.

    Either way ownership narrows back to byte-equality with the current sources,
    so a damaged or foreign receipt can never clobber a local file.
    """
    try:
        with ExitStack() as descriptors:
            runtime_fd = _file_io._existing_directory(root_fd, _RUNTIME, descriptors)
            if runtime_fd is None:
                return {}
            try:
                raw, info = _file_io._read_file(runtime_fd, _TRANSPORT_RECEIPT, limit=_TRANSPORT_RECEIPT_MAX_BYTES)
            except FileNotFoundError:
                return {}
        if info.st_uid != os.geteuid() or info.st_mode & 0o022:
            return None
        document = json.loads(raw)
    except (OSError, ValueError, _file_io._Refused):
        return None
    if not isinstance(document, dict) or document.get("schema") != _TRANSPORT_RECEIPT_SCHEMA:
        return None
    files = document.get("files")
    if not isinstance(files, dict):
        return None
    return {
        rel: digest for rel, digest in files.items()
        if rel in _TRANSPORT_COPY_MODES and _is_sha256_hex(digest)
    }


def _write_transport_receipt(root_fd: int, files: Mapping[str, str]) -> None:
    """Atomically publish the receipt as a private ``0600`` file under ``.workbay``."""
    try:
        runtime_info = os.stat(_RUNTIME, dir_fd=root_fd, follow_symlinks=False)
    except FileNotFoundError:
        with suppress(FileExistsError):
            os.mkdir(_RUNTIME, 0o755, dir_fd=root_fd)
    else:
        if not stat.S_ISDIR(runtime_info.st_mode):
            return  # adopt heals a symlinked .workbay later; never write through it.
    payload = json.dumps(
        {"schema": _TRANSPORT_RECEIPT_SCHEMA, "files": dict(sorted(files.items()))}, indent=2,
    ).encode() + b"\n"
    with ExitStack() as descriptors:
        runtime_fd = _file_io._existing_directory(root_fd, _RUNTIME, descriptors)
        if runtime_fd is None:
            raise OSError(f"{_RUNTIME} disappeared while recording transport ownership")
        temporary = f".{_TRANSPORT_RECEIPT}.{secrets.token_hex(8)}.tmp"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
        descriptor = os.open(temporary, flags, 0o600, dir_fd=runtime_fd)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                os.fchmod(stream.fileno(), 0o600)
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, _TRANSPORT_RECEIPT, src_dir_fd=runtime_fd, dst_dir_fd=runtime_fd)
        finally:
            with suppress(FileNotFoundError):
                os.unlink(temporary, dir_fd=runtime_fd)


@dataclass(frozen=True)
class _TransportCopyPlan:
    include: bool
    needs_copy: bool
    is_local: bool
    previous: os.stat_result | None


def _local_transport_usable(parent_fd: int, name: str, info: os.stat_result, *, executable: bool) -> bool:
    if not executable:
        return True
    # remote_exec runs the script via os.access(X_OK); a group/other bit alone
    # (e.g. 0645) leaves the owner unable to execute it.
    return bool(info.st_mode & stat.S_IXUSR) and os.access(name, os.X_OK, dir_fd=parent_fd)


def _plan_transport_copy(
    dest: Path,
    parent_fd: int | None,
    source: bytes | None,
    payload: Path,
    payload_data: bytes | None,
    legacy_source: Path,
    *,
    tracked: bool,
    executable: bool,
    required: bool,
    mode: int,
    prior_digest: str | None = None,
) -> _TransportCopyPlan:
    if parent_fd is None or (info := _transport_stat(parent_fd, dest.name)) is None:
        if source is None and not required and not _path_present(payload):
            return _TransportCopyPlan(False, False, False, None)  # Older overlay refs can omit transport surfaces.
        if source is None or tracked:
            raise OSError("missing safe source or destination is tracked")
        return _TransportCopyPlan(True, True, False, None)

    if stat.S_ISLNK(info.st_mode):
        # Match the previously materialized slot without following the link.
        link = Path(os.path.abspath(dest.parent / os.readlink(dest.name, dir_fd=parent_fd)))
        if tracked or payload_data is None or link not in (payload, legacy_source):
            raise OSError("refusing to replace an unowned symlink")
        return _TransportCopyPlan(True, True, False, info)

    if source is None and not required and not _path_present(payload):
        return _TransportCopyPlan(True, False, True, info)
    if tracked and not required and stat.S_ISREG(info.st_mode):
        return _TransportCopyPlan(True, False, True, info)  # Git owns the content and mode of a tracked file.
    current, opened = _file_io._read_file(parent_fd, dest.name, limit=_TRANSPORT_COPY_MAX_BYTES)
    if _transport_stamp(info) != _transport_stamp(opened):
        raise OSError("destination changed during inspection")
    # Only identifiable adopt copies can be refreshed: bytes equal to a current
    # source, or to what the previous adoption recorded publishing. Tracked and
    # divergent local files keep precedence even when the primary changes.
    managed = current in (source, payload_data) or (
        source is not None and prior_digest is not None and _transport_digest(current) == prior_digest
    )
    if not tracked and managed:
        exact = current == source and stat.S_IMODE(info.st_mode) == mode
        return _TransportCopyPlan(True, not exact, False, info)
    if not current or not _local_transport_usable(parent_fd, dest.name, info, executable=executable):
        raise OSError("unusable local transport file")
    return _TransportCopyPlan(True, False, True, info)


def _adopt_transport_surfaces(
    target: Path, primary: Path, clone: Path, *, check: bool,
) -> tuple[list[str], list[dict[str, str]]]:
    """Plan copies and refusals once for both apply and the read-only drift check."""
    drift: list[str] = []
    surfaces: list[dict[str, str]] = []
    clone_root = clone.resolve()
    pending: list[tuple[Path, int, bytes, int, os.stat_result | None]] = []
    requires_companions = False
    try:
        # Do not let an ambient GIT_INDEX_FILE authorize replacing a tracked path.
        tracked = run_external(
            ["git", "--no-optional-locks", "-C", str(target), "ls-files", "-z", "--", *_TRANSPORT_COPY_MODES],
            call_class="git", capture_output=True, timeout_override=10,
            env={name: value for name, value in os.environ.items() if not name.startswith("GIT_")},
        )
        tracked_paths = set(os.fsdecode(tracked.stdout).split("\0"))
        with ExitStack() as descriptors:
            root_fd = _file_io._keep(descriptors, _file_io._absolute_directory(target))
            prior = _read_transport_receipt(root_fd)
            owned: dict[str, str] = {}
            for rel, mode in _TRANSPORT_COPY_MODES.items():
                dest = target / rel
                payload = _resolve_in_clone(clone_root, rel)
                payload_data = _read_transport_source(payload)
                executable = rel == _TRANSPORT_SCRIPT
                source = _read_transport_source(primary / rel, executable=executable) or payload_data
                if executable and source is not None:
                    # Older transports predate the local companion check.
                    requires_companions = b"config_missing scripts/vm/" in source
                try:
                    parent_fd = _transport_parent(root_fd, rel, descriptors, create=not check and source is not None)
                except OSError as exc:
                    if not check:
                        raise WorktreeError(f"refusing remote transport parent for {rel}: {exc}") from exc
                    drift.append(rel)
                    continue

                try:
                    plan = _plan_transport_copy(
                        dest, parent_fd, source, payload, payload_data, clone / payload.relative_to(clone_root),
                        tracked=rel in tracked_paths, executable=executable,
                        required=not executable and requires_companions,
                        mode=mode, prior_digest=(prior or {}).get(rel),
                    )
                except (OSError, _file_io._Refused) as exc:
                    if not check:
                        raise WorktreeError(f"refusing remote transport {rel}: {exc}") from exc
                    drift.append(rel)
                    continue

                if not plan.include:
                    continue
                if plan.needs_copy:
                    drift.append(rel)
                    if parent_fd is not None and source is not None:
                        pending.append((dest, parent_fd, source, mode, plan.previous))
                if not plan.is_local and source is not None:
                    owned[rel] = _transport_digest(source)  # Apply leaves exactly these bytes.
                surfaces.append({"path": rel, "source": "local" if plan.is_local else "shared"})

            if not check:
                # A fresh executable becomes visible only after its companions.
                script = target / _TRANSPORT_SCRIPT
                for dest, parent_fd, data, mode, previous in sorted(pending, key=lambda copy: copy[0] == script):
                    _write_transport_copy(dest, parent_fd, data, mode, previous)
                if prior is None or owned != prior:  # Also replaces an untrusted receipt.
                    _write_transport_receipt(root_fd, owned)
    except (OSError, subprocess.SubprocessError, _file_io._Refused) as exc:
        if not check:
            raise WorktreeError(f"could not synchronize remote transport in {target}: {exc}") from exc
        drift = list(_TRANSPORT_COPY_MODES)
    return drift, surfaces


def _materialize_adopt_links(target: Path, clone: Path) -> list[dict[str, str]]:
    """Apply the ordinary install link rules to adoption's non-transport surfaces."""
    clone_resolved = clone.resolve()
    prefix = str(clone_resolved) + os.sep
    surfaces: list[dict[str, str]] = []
    carved: dict[str, bool] = {}
    for expected in iter_expected_surface_targets(target, clone):
        if expected.rel in _TRANSPORT_COPY_MODES:
            continue
        parent = expected.carved_parent
        if parent is not None:
            if parent not in carved:
                local = _prepare_carved_parent(parent, target / parent, clone_resolved, prefix)
                carved[parent] = local is not None
                if local is not None:
                    surfaces.append(local)
            if carved[parent]:
                continue
        surfaces.append(_materialize_one_symlink(
            expected.rel, expected.remote_path, expected.target_path, clone_resolved, prefix,
        ))
    return surfaces


def _compute_drift(target: Path, primary: Path, clone: Path) -> list[str]:
    """Report what an adopt would materialize, without writing anything.

    Shares apply's transport inspection and the install link exclusions.
    Transport symlinks report drift even when their owner prevents replacement.
    """
    drift, _ = _adopt_transport_surfaces(target, primary, clone, check=True)
    clone_resolved = clone.resolve()
    remote_subtree_prefix = str(clone_resolved) + os.sep

    # Clone + generated child redirects.
    for child in _WORKBAY_CHILDREN:
        src = primary / _RUNTIME / child
        if not src.exists():
            continue
        if child == "generated" and _primary_has_effective_agy(primary):
            if _generated_agy_tree_drifts(target, primary):
                drift.append(f"{_RUNTIME}/generated/plugins/{PLUGIN_NAME}/effective/agy")
            continue
        dest = target / _RUNTIME / child
        if not (dest.is_symlink() and dest.resolve(strict=False) == src.resolve()):
            drift.append(f"{_RUNTIME}/{child}")

    # Shared surfaces: enumerated by the SAME helper the materializer uses
    # (install.iter_expected_surface_targets), so the guard cannot desync from
    # apply. Each expected target — a whole-dir plain surface or a carved
    # per-child link — drifts iff it is missing or a stale bootstrap-owned link
    # (foreign/local content is never drift; see _link_drifts).
    for expected in iter_expected_surface_targets(target, clone):
        if expected.rel in _TRANSPORT_COPY_MODES:
            continue
        if _link_drifts(
            expected.target_path,
            expected.remote_path,
            clone_resolved,
            remote_subtree_prefix,
        ):
            drift.append(expected.rel)

    # Lifecycle hoists: expect a real file/dir at the destination.
    for src_rel, dest_rel in LIFECYCLE_HOISTS:
        if not _resolve_in_clone(clone, src_rel).exists():
            continue
        if not (target / dest_rel).exists():
            drift.append(dest_rel)

    # Consumer Makefile include sentinel.
    makefile = target / "Makefile"
    text = makefile.read_text() if makefile.exists() else ""
    if not (LIFECYCLE_INCLUDE_SENTINEL_BEGIN in text or LEGACY_LIFECYCLE_INCLUDE_SENTINEL_BEGIN in text):
        drift.append("Makefile")

    # Managed overlay-ignore block (keeps git status clean). apply writes and
    # reconciles it, so --check must verify coverage too, else a missing OR
    # stale block silently regresses. Any leaking managed entry is drift —
    # whether the sentinel block is absent entirely or present but predating a
    # newer managed surface (apply repairs both: appended / updated). A
    # self-hosting source repo manages the surfaces itself (tracked or already
    # ignored): nothing leaks there, so no drift is reported.
    if _leaking_overlay_entries(target):
        drift.append(".gitignore")

    # core.hooksPath (resolved against this worktree's config).
    if _hooks_path_value(target) != HOOKS_PATH_VALUE:
        drift.append("core.hooksPath")

    effective_grok = _plugin_tree_out(target, "effective") / "grok"
    if effective_grok.is_dir() and grok_plugin_surface_problems(target):
        drift.append(GROK_PLUGIN_DEST.as_posix())

    effective_cursor = _plugin_tree_out(target, "effective") / "cursor"
    if effective_cursor.is_dir() and cursor_native_surface_problems(target):
        drift.extend(
            path.as_posix()
            for path in (*cursor_root_surface_dests(target), CURSOR_HOOKS_PATH)
            if not (target / path).exists()
        )
        if not (target / ".cursor" / "mcp.json").is_file():
            drift.append(".cursor/mcp.json")

    if (
        _primary_has_effective_agy(primary)
        and plugin_activation_row(clone, "agy-cli") is not None
        and agy_plugin_surface_problems(target)
    ):
        drift.append(AGY_PLUGINS_POINTER_PATH.as_posix())

    if _agy_mcp_config_drifts(target, primary):
        drift.append(".agents/mcp_config.json")

    return drift


def adopt_worktree(
    *,
    target: Path,
    primary: Path | None = None,
    check: bool = False,
    agy_activation: Callable[[Path, Path], dict[str, str]] | None = None,
    verify_mcp: bool | None = None,
    verify_mcp_timeout_s: float = 60.0,
    verify_mcp_strict: bool = True,
) -> dict[str, object]:
    """Adopt (or check) the bootstrap overlay into a linked worktree.

    Args:
        target: The linked worktree to adopt. Adoption is a no-op when ``target``
            is the primary worktree (or otherwise not a linked worktree).
        primary: The primary overlay root. Resolved from ``target`` by marker when
            omitted (:func:`primary_overlay_root`).
        check: When True, report drift (``ok``/``drift``) without writing.
        agy_activation: Optional repair callback that also reconciles the local ledger.
        verify_mcp: After a successful apply, boot every managed MCP server
            (``mcp_health.verify_installed_mcp_servers``) and attach the report
            as ``mcp_health``; a failure turns the receipt ``ok=False`` with
            ``reason="mcp_health_failed"``. ``None`` reads
            ``WORKBAY_BOOTSTRAP_VERIFY_MCP=1``. Never runs under ``check``.
        verify_mcp_timeout_s: Per-server boot budget (CAL-02; default 60s).
        verify_mcp_strict: When verification runs and fails, raise
            :class:`McpVerificationFailedError` (a ``WorktreeError``; the CLI
            prints it to stderr and exits ``1``). Default ``True`` — fail
            closed (OBS-08 / SECD-05). Pass ``False`` to only record the
            failure on the receipt (diagnostics then go to stderr).

    Returns:
        A receipt dict with ``adopted``, ``check``, ``ok``, ``drift``, ``reason``,
        ``target``, ``primary``, and (on apply) ``surfaces``.

    Raises:
        OverlayNotMaterializedError: the resolved primary has no overlay to adopt.
        PackageSourceError: the primary uses an unavailable or unsafe package source.
        OverlayMarkerNotFoundError / NotAGitRepositoryError: from resolution.
        AgyMcpConfigRefusedError: the worktree's ``.agents/mcp_config.json``
            carrier was refused (symlink / containment escape), raised after
            the rest of the overlay is materialized.
        WorktreeError: the worktree's local AGY routing could not be projected.
        McpVerificationFailedError: opted-in, strict MCP verification failed.
    """
    target = Path(target).resolve()

    if not is_linked_worktree(target):
        return {
            "adopted": False,
            "check": check,
            "ok": True,
            "drift": [],
            "reason": "not_a_linked_worktree",
            "target": str(target),
            "primary": None,
            "surfaces": [],
        }

    primary = primary_overlay_root(target) if primary is None else Path(primary).resolve()
    if _manifest_source_kind(primary) == "package":
        try:
            _preflight_package_source(primary, "package", None)
            clone = _package_source_root(None)
            # Materializers skip absent surfaces for older clone refs. A missing
            # or empty package must instead refuse before any target writes.
            if not clone.is_dir() or not iter_expected_surface_targets(primary, clone):
                raise PackageSourceError(
                    f"cannot adopt from the workbay-system package at {clone}: "
                    "no shared overlay surfaces found; reinstall workbay-system"
                )
        except (InstallPreflightError, OSError) as exc:
            raise PackageSourceError(f"cannot adopt from the workbay-system package: {exc}") from exc
    else:
        if not overlay_is_materialized(primary):
            raise OverlayNotMaterializedError(
                f"primary overlay is not materialized at {primary}; "
                f"run `workbay-bootstrap install` (or repair) there first"
            )
        clone = primary / _RUNTIME / "remote"

    if check:
        drift = _compute_drift(target, primary, clone)
        return {
            "adopted": False,
            "check": True,
            "ok": not drift,
            "drift": drift,
            "reason": None,
            "target": str(target),
            "primary": str(primary),
            "surfaces": [],
        }

    _, surfaces = _adopt_transport_surfaces(target, primary, clone, check=False)

    # Apply — order mirrors install() under profile=all + lifecycle.
    configs: list[dict[str, str]] = []
    has_agy = _primary_has_effective_agy(primary)
    if has_agy and _materialize_generated_with_local_agy(target, primary):
        if agy_activation is None:
            activation = write_plugin_activation("agy-cli", target, clone=clone, agy_pointer_source=primary)
        else:
            activation = agy_activation(target, clone)
        configs.append(activation)
        if activation["action"] == "failed":
            # Leave the clone redirect absent on a fresh worktree so repair
            # can retry adoption after the operator fixes the activation.
            return {
                "adopted": False,
                "check": False,
                "ok": False,
                "drift": [activation["path"]],
                "reason": activation.get("message", "agy activation failed"),
                "target": str(target),
                "primary": str(primary),
                "clone": str(clone),
                "surfaces": [],
                "configs": configs,
            }
        from workbay_bootstrap.embedding_provision import _bootstrap_writer_lock

        src_agy = _plugin_tree_out(primary, "effective") / "agy"
        dest_agy = _plugin_tree_out(target, "effective") / "agy"
        try:
            with _bootstrap_writer_lock(target):
                if _agy_routing_drifts(target, src_agy, dest_agy):
                    project_explicit_review_to_harnesses(target, {"agy": dest_agy})
        except (ImportError, OSError, ValueError) as exc:
            raise WorktreeError(f"could not project AGY review routing in {target}: {exc}") from exc
    for child in _WORKBAY_CHILDREN:
        if child != "generated" or not has_agy:
            _materialize_workbay_child(target, primary, child)

    surfaces.extend(_materialize_adopt_links(target, clone))
    surfaces.extend(_prepare_generated_surfaces(target, clone))
    surfaces.extend(_install_lifecycle_profile(target, clone))
    effective_grok = _plugin_tree_out(target, "effective") / "grok"
    if effective_grok.is_dir():
        grok_surface, grok_config = materialize_grok_plugin_symlink(target)
        surfaces.append(grok_surface)
        configs.append(grok_config)
        configs.append(write_plugin_activation("grok", target, clone=clone))

    effective_cursor = _plugin_tree_out(target, "effective") / "cursor"
    if effective_cursor.is_dir():
        cursor_surfaces, cursor_config = _materialize_cursor_plugin(target)
        surfaces.extend(cursor_surfaces)
        configs.append(cursor_config)
        cursor_mcp = _materialize_cursor_mcp_config(target, primary)
        if cursor_mcp is not None:
            configs.append(cursor_mcp)
        configs.append(write_plugin_activation("cursor", target, clone=clone))
    agy_mcp = _materialize_agy_mcp_config(target, primary)
    if agy_mcp is not None:
        configs.append(agy_mcp)
    makefile_include = _ensure_consumer_makefile_include(target)
    # _set_git_hooks_path is worktree-aware: for a linked worktree (.git is a
    # file) it writes core.hooksPath with --worktree, never touching the primary.
    hooks = _set_git_hooks_path(target)
    # implementation note S4: ensure the overlay-ignore block exists so the adopted
    # worktree's `git status` is clean even when the primary's tracked
    # .gitignore predates the managed block (idempotent / already_present).
    gitignore = _ensure_consumer_gitignore_block(target)

    receipt: dict[str, object] = {
        "adopted": True,
        "check": False,
        "ok": True,
        "drift": [],
        "reason": None,
        "target": str(target),
        "primary": str(primary),
        "clone": str(clone),
        "surfaces": surfaces,
        "configs": configs,
        "makefile_include": makefile_include,
        "hooks": hooks,
        "gitignore": gitignore,
    }
    if agy_mcp is not None and agy_mcp["action"] == "invalid_surface_path":
        # Fail safe (SECD-05): a refused carrier is never reported as adopted —
        # the CLI would otherwise print "adopted overlay" and exit 0.
        raise AgyMcpConfigRefusedError(
            f"refused {agy_mcp['path']} in {target}: {agy_mcp.get('message', 'invalid surface path')}"
        )
    _verify_adopted_mcp(
        target, receipt, verify_mcp=verify_mcp, timeout_s=verify_mcp_timeout_s, strict=verify_mcp_strict
    )
    return receipt


def _verify_adopted_mcp(
    target: Path,
    receipt: dict[str, object],
    *,
    verify_mcp: bool | None,
    timeout_s: float,
    strict: bool = True,
) -> None:
    """Live MCP boot verification of a freshly adopted worktree (OBS-08).

    Runs after worktree adoption has completed on disk. A failure flips the receipt (``ok=False``, ``reason="mcp_health_failed"``)
    and, under ``strict``, raises :class:`McpVerificationFailedError` carrying
    ``format_diagnostics()`` plus ``mcp_health_report`` / ``receipt`` (the
    adopted overlay stays on disk); otherwise the diagnostics go to stderr.
    """
    from workbay_bootstrap.mcp_sync import _verify_mcp_requested

    if not (_verify_mcp_requested(verify_mcp) and receipt.get("adopted") and receipt.get("ok")):
        return
    from workbay_bootstrap.mcp_health import verify_installed_mcp_servers

    report = verify_installed_mcp_servers(target, timeout_s=timeout_s)
    receipt["mcp_health"] = report.as_dict()
    if report.ok:
        return
    receipt["ok"] = False
    receipt["reason"] = "mcp_health_failed"
    if strict:
        raise McpVerificationFailedError(
            "worktree adopted on disk; post-adoption MCP server verification failed:\n"
            f"{report.format_diagnostics()}",
            report=report,
            receipt=receipt,
        )
    print(report.format_diagnostics(), file=sys.stderr)
