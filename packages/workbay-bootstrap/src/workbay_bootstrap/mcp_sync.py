"""Config-only MCP-server reconciliation for ``workbay-bootstrap``.

Public entry point ``sync_mcp_configs(target, mcp_servers, *, surfaces,
check_only)`` rewrites (or, in check mode, only inspects) the four
client config surfaces and their declarations in the bootstrap ledger —
without fetching the remote, regenerating skill
surfaces, or running ``init-state``. ``install`` and ``mcp-sync`` share
the same render seam in ``install.py`` so byte output is identical.

Apply is two-phase: every requested surface is validated (check mode)
before the first write. An invalid surface refuses the whole apply with
nothing written (CARD-02). The consumer root is pinned once at the
sync boundary (HARM3FIX05RV-001): opened ``O_DIRECTORY|O_NOFOLLOW``
and carried through every surface read, stage, replace, and ledger
rewrite so a swapped ``--target`` cannot be re-resolved into an
outside write (WEB-13, CON-11). The ledger is the owner record
(DATA-14): each surface persist is an atomic same-dir temp file +
``os.replace`` so a writer that raises cannot leave new bytes without
a returned action. Publication is marked immediately after a
successful replace so a later dir-fsync failure still owns the
published names (HARM3FIX05RV-002, DATA-16). After replace, parent
identity (``st_dev``/``st_ino``, no-follow against the pinned root)
and the destination entry are re-checked; a mismatch is
``invalid_surface_path``, never ``created`` (HARM3FIX05RV-003,
CARD-07). The pinned-root identity is the sole authority through
the final replace, reporting, and every post-sync action
(HARM3FIX06R2RV-001): a caller-visible root that no longer names
the pinned inode is ``invalid_surface_path``, never ``created``.
The staged file identity must survive replace (HARM3FIX06R2RV-002).
The ledger parent directory is fsynced after the ledger rename
(HARM3FIX06R2RV-003, DATA-16). The ledger is preflighted through
the pinned root before any surface publication
(HARM3FIX06R2RV-004, DATA-14). The replace is relative to a parent
directory descriptor opened ``O_DIRECTORY|O_NOFOLLOW`` so a
symlinked or swapped ``.vscode`` / ``.codex`` / ``.cursor`` / ``.agents`` cannot
carry bytes outside the consumer (HARM3FIX04RV-001). The staged
inode is re-checked immediately before ``published=True`` and
again before the ledger names it (HARM3FIX09R3RV-002). The ledger
inode pinned at preflight is re-stat'd no-follow immediately
before rewrite (HARM3FIX09R3RV-003). Post-sync advice walks and
launches the shim through the pinned directory fd
(HARM3FIX09R3RV-001). Writes that
do land persist ``mcp_servers`` in the same pass rather than
rolling files back, including when a later writer raises. A
refusal names the invalid surface and path and exits nonzero
(CARD-07).

Non-CLI callers — Make targets, the
``bootstrap doctor`` drift check, future release helpers — drive the
same code path as the CLI subcommand.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import shutil
import stat
import sys
import tempfile
import tomllib
import uuid
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext, suppress
from dataclasses import dataclass, field, replace
from hashlib import sha256
from pathlib import Path
from threading import local
from typing import Any, Literal, NotRequired, TypedDict

from workbay_protocol import RUNTIME_ROOT_DIRNAME
from workbay_protocol.bootstrap import LEAN_CONTROL_PLANE_MCP_SERVERS, MCP_FOOTPRINT_BUDGET_DEFAULT
from workbay_protocol.bootstrap_ledger_view import (
    HOST_RECEIPT_REL,
    InvalidHostReceipt,
    build_host_receipt,
    host_receipt_matches,
    overlay_ledger_view,
    parse_host_receipt,
    split_ledger,
)
from workbay_system.overlay_tooling.mcp_manifest import MCP_HARNESSES

from workbay_bootstrap._mcp_pins import DEFAULT_MCP_SERVERS, OPTIONAL_MCP_SERVERS
from workbay_bootstrap.hook_helpers import _read_file, _Refused
from workbay_bootstrap.install import (
    _AGY_MCP_CONFIG_PATH,
    _CODEBASE_GRAPH_MCP,
    _ENV_REFERENCE,
    _GROK_COMPAT_SURFACES,
    _GROK_MCP_CONFIG_PATH,
    _MCP_SERVER_SPECS_KEY,
    _TOKEN_PREFIX,
    BOOTSTRAP_MANIFEST_NAME,
    InvalidCodexConfigError,
    InvalidManagedMcpSpecError,
    _canonicalize_managed_servers,
    _grok_mcp_servers,
    _installed_with_codebase_graph,
    _is_workbay_graph_launcher,
    _McpRenderContext,
    _parse_mcp_surface_servers,
    _render_agy_mcp_json,
    _render_codex_config,
    _render_cursor_mcp_json,
    _render_grok_config,
    _render_mcp_json,
    _render_vscode_mcp_json,
    _snapshot_mcp_launch_specs,
    _validate_managed_mcp_servers,
    _write_agy_mcp_json,
    _write_codex_config,
    _write_cursor_mcp_json,
    _write_grok_config,
    _write_mcp_json,
    _write_vscode_mcp_json,
)
from workbay_bootstrap.ledger_host_facts import host_receipt_gitignore

_MCP_OWNERSHIP_KEY = "mcp_ownership"
_MCP_CONFIG_LOCKS = local()
_LEGACY_MCP_SCOPE_PATH = f"{RUNTIME_ROOT_DIRNAME}/mcp-scopes.json"
_HOST_RECEIPT_MAX_BYTES = 16 * 1024 * 1024

SurfaceName = Literal["claude", "vscode", "codex", "cursor", "grok", "agy"]
SurfaceAction = Literal[
    "created",
    "merged",
    "unchanged",
    "would_write",
    "invalid_codex_config",
    "invalid_surface_path",
]
_REFUSAL_ACTIONS: frozenset[str] = frozenset({"invalid_codex_config", "invalid_surface_path"})


class SurfacePathRefusalError(ValueError):
    """Destination escaped the target, or a parent/dest path is a symlink."""


@dataclass
class _PinnedRoot:
    """Consumer root opened once at the sync boundary (HARM3FIX05RV-001)."""

    fd: int
    path: Path
    identity: tuple[int, int]
    published: bool = False
    ledger_identity: tuple[int, int] | None = None
    published_identities: dict[str, tuple[int, int]] = field(default_factory=dict)


# Every server name bootstrap manages; anything else in a client config is a
# third-party server that no profile removes.
WORKBAY_MANAGED_MCP_SERVERS: frozenset[str] = frozenset(
    {*DEFAULT_MCP_SERVERS, *OPTIONAL_MCP_SERVERS, *LEAN_CONTROL_PLANE_MCP_SERVERS}
)
MCP_PROFILES: tuple[str, ...] = ("standard", "detached_lean")


def resolve_mcp_profile_servers(profile: str, configured: Sequence[str]) -> tuple[str, ...]:
    """Return the configured server names a control-plane profile keeps, in order.

    ``standard`` keeps every configured name. ``detached_lean`` keeps only the
    lean managed servers (at most ``MCP_FOOTPRINT_BUDGET_DEFAULT``) and every
    third-party name. Duplicates collapse to their first occurrence. An
    unknown profile raises ``ValueError``; it is never read as ``standard``.
    """
    if profile not in MCP_PROFILES:
        raise ValueError(f"unknown MCP profile {profile!r}; expected one of {', '.join(MCP_PROFILES)}")
    kept = tuple(dict.fromkeys(configured))
    if profile == "standard":
        return kept
    lean = tuple(
        name
        for name in kept
        if name not in WORKBAY_MANAGED_MCP_SERVERS or name in LEAN_CONTROL_PLANE_MCP_SERVERS
    )
    managed = sum(1 for name in lean if name in WORKBAY_MANAGED_MCP_SERVERS)
    if managed > MCP_FOOTPRINT_BUDGET_DEFAULT:  # pragma: no cover - guarded by the lean tuple's size
        raise ValueError(f"detached_lean kept {managed} managed MCP servers; budget is {MCP_FOOTPRINT_BUDGET_DEFAULT}")
    return lean


def _is_refusal(action: str) -> bool:
    return action in _REFUSAL_ACTIONS


def _format_refusal_detail(surfaces: Sequence[SurfaceReport]) -> str:
    """Shared refusal classifier text: ``action: path`` for every refusal."""
    refused = [s for s in surfaces if _is_refusal(s.action)]
    return ", ".join(f"{s.action}: {s.path}" for s in refused) or "mcp-sync refused"


SUPPORTED_SURFACES: frozenset[str] = frozenset({"claude", "vscode", "codex", "cursor", "grok", "agy"})
"""Stable set of surface names this sync API knows how to render."""


def _root_owned_surfaces() -> tuple[str, ...]:
    """Surfaces whose harness declares ``root`` MCP registration ownership.

    implementation note: the generated ``MCP_REGISTRATION`` table (rendered from
    mcp_servers.yaml) decides which harnesses get bootstrap-written root
    surfaces. A harness flipped to ``plugin`` ownership stops receiving a
    root surface so the plugin tree is its only registration carrier —
    dual registration is never valid. Grok normally reads compat surfaces.
    A native Grok config is reconciled when scoped env requires it.
    """
    from workbay_bootstrap._mcp_pins import MCP_REGISTRATION

    ordered = ("claude", "vscode", "codex", "cursor", "agy")
    return tuple(surface for surface in ordered if MCP_REGISTRATION.get(surface) == "root")


DEFAULT_SURFACES: tuple[str, ...] = _root_owned_surfaces()
"""Surfaces touched when the caller does not pass an explicit subset."""


_SURFACE_PATHS: dict[str, str] = {
    "claude": ".mcp.json",
    "vscode": ".vscode/mcp.json",
    "codex": ".codex/config.toml",
    "cursor": ".cursor/mcp.json",
    "grok": _GROK_MCP_CONFIG_PATH,
    "agy": _AGY_MCP_CONFIG_PATH,
}


_RENDERERS: dict[str, Any] = {
    "claude": _render_mcp_json,
    "vscode": _render_vscode_mcp_json,
    "codex": _render_codex_config,
    "cursor": _render_cursor_mcp_json,
    "grok": _render_grok_config,
    "agy": _render_agy_mcp_json,
}


_WRITERS: dict[str, Any] = {
    "claude": _write_mcp_json,
    "vscode": _write_vscode_mcp_json,
    "codex": _write_codex_config,
    "cursor": _write_cursor_mcp_json,
    "grok": _write_grok_config,
    "agy": _write_agy_mcp_json,
}


@dataclass(frozen=True)
class SurfaceReport:
    """Per-surface outcome of a sync pass.

    ``drift`` is True when the rendered bytes differ from the on-disk
    file or recorded ownership needs reconciliation. ``action`` is the operator-facing
    label for what happened: ``created`` (file did not exist and apply
    wrote it), ``merged`` (file existed and apply rewrote it),
    ``unchanged`` (config bytes match), ``would_write`` (check mode saw drift
    but did not touch disk), ``invalid_codex_config`` (the Codex
    surface could not be parsed; the whole apply is refused), or
    ``invalid_surface_path`` (a destination parent escaped the target
    or was a symlink; the whole apply is refused).
    """

    name: str
    path: str
    drift: bool
    action: SurfaceAction
    preserved_third_party: tuple[str, ...] = ()


@dataclass(frozen=True)
class SyncReport:
    """Aggregate result of a ``sync_mcp_configs`` call.

    ``exit_code`` matches the CLI contract (``0`` clean reconcile,
    ``1`` drift detected with ``check_only=True``, ``>=2`` reserved for
    resolution failures the CLI raises before reaching this code path).
    ``ledger_mcp_servers`` reflects the names persisted to the ledger
    after this pass — the empty list when the ledger was not rewritten
    (e.g. ``check_only=True``). ``mcp_health`` carries the live
    ``verify_installed_mcp_servers`` report (``as_dict()``) when
    verification ran after a clean apply, else ``None``.
    """

    surfaces: tuple[SurfaceReport, ...]
    preserved_third_party: tuple[str, ...] = ()
    pruned_managed: tuple[str, ...] = ()
    ledger_mcp_servers: tuple[str, ...] = ()
    exit_code: int = 0
    mcp_health: dict[str, Any] | None = None


class _ScopeEntry(TypedDict):
    env_keys: list[str]
    scoped_env_keys: NotRequired[list[str]]
    native_created: NotRequired[bool]


_ScopeEntries = dict[str, _ScopeEntry]
_SurfaceScopes = dict[str, _ScopeEntries]
_EnvValues = dict[str, str | None]


class _EnvSpec(TypedDict, total=False):
    env: _EnvValues
    env_by_harness: dict[str, _EnvValues]


_EnvSnapshot = dict[str, _EnvSpec]


@dataclass
class _McpOwnership:
    surfaces: _SurfaceScopes = field(default_factory=dict)
    env_specs: _EnvSnapshot | None = None
    needs_write: bool = False


_CREDENTIAL_ENV_NAME = re.compile(
    r"TOKEN|SECRET|PASS(?:WORD|WD|PHRASE)|CREDENTIAL|COOKIE|AUTH|(?:^|[_-])(?:KEY|PAT)(?:$|[_-])|APIKEY",
    re.IGNORECASE,
)
_ENV_SETTING_VALUE = re.compile(r"[A-Za-z0-9_.-]{0,48}")
_EMBEDDING_PATH_KEYS = frozenset({"WORKBAY_HANDOFF_EMBEDDING_MODEL", "WORKBAY_HANDOFF_EMBEDDING_TOKENIZER"})
_EMBEDDING_HASH_KEYS = frozenset(f"{name}_SHA256" for name in _EMBEDDING_PATH_KEYS)


def _snapshot_env_values(values: Mapping[str, str]) -> _EnvValues:
    """Keep simple settings and references. Null marks a value to recover locally."""
    return {
        key: value
        if _ENV_REFERENCE.fullmatch(value)
        or (key in _EMBEDDING_PATH_KEYS and value.startswith(("/", "~/")))
        or (key in _EMBEDDING_HASH_KEYS and re.fullmatch(r"[a-fA-F0-9]{64}", value))
        or (
            _ENV_SETTING_VALUE.fullmatch(value)
            and not _CREDENTIAL_ENV_NAME.search(key)
            and not _TOKEN_PREFIX.match(value)
        )
        else None
        for key, value in values.items()
    }


def _snapshot_mcp_env(mcp_servers: Mapping[str, Mapping[str, Any]]) -> _EnvSnapshot:
    snapshot: _EnvSnapshot = {}
    for name, spec in mcp_servers.items():
        env_spec: _EnvSpec = {}
        if env := spec.get("env"):
            env_spec["env"] = _snapshot_env_values(env)
        scopes = {harness: _snapshot_env_values(env) for harness, env in spec.get("env_by_harness", {}).items() if env}
        if scopes:
            env_spec["env_by_harness"] = scopes
        if env_spec:
            snapshot[name] = env_spec
    return _canonical_env_snapshot(snapshot)


def _canonical_env_snapshot(snapshot: _EnvSnapshot) -> _EnvSnapshot:
    """Sorted server order, so tracked ledger bytes never follow set or merge order (DATA-14).

    Each server's own env mapping keeps its declared order: it is copied from
    the operator's spec, never assembled from a set.
    """
    if not isinstance(snapshot, dict):
        return snapshot
    return {name: snapshot[name] for name in sorted(snapshot)}


def _canonical_mcp_ownership(ownership: Any) -> Any:
    """Canonical ``env_specs`` in the tracked ownership block and its pending journal."""
    if not isinstance(ownership, dict):
        return ownership
    canonical = dict(ownership)
    if "env_specs" in canonical:
        canonical["env_specs"] = _canonical_env_snapshot(canonical["env_specs"])
    pending = canonical.get("pending")
    if isinstance(pending, dict) and "env_specs" in pending:
        canonical["pending"] = {**pending, "env_specs": _canonical_env_snapshot(pending["env_specs"])}
    return canonical


@dataclass(frozen=True)
class _SurfacePlan:
    name: str
    specs: Mapping[str, Mapping[str, Any]]
    prune_names: tuple[str, ...] = ()
    release_names: tuple[str, ...] = ()


def _plan_mcp_surfaces(
    requested: tuple[str, ...],
    mcp_servers: Mapping[str, Mapping[str, Any]],
    scopes: _SurfaceScopes,
    prune_names: tuple[str, ...],
) -> list[_SurfacePlan]:
    root_plans = [
        _SurfacePlan(
            name, mcp_servers,
            tuple(server for server in prune_names if server != _CODEBASE_GRAPH_MCP or server in scopes.get(name, {})),
        )
        for name in requested if name != "grok"
    ]
    grok_specs = _grok_mcp_servers(mcp_servers)
    compat = _GROK_COMPAT_SURFACES.intersection(requested)
    previous_grok = scopes.get("grok", {})
    if not (
        "grok" in requested
        or (grok_specs and set(DEFAULT_SURFACES).issubset(requested))
        or (compat and (grok_specs or previous_grok))
    ):
        return root_plans

    # Keep shielding an old compatibility override until its surface is
    # reconciled. A partial sync can refresh the native launcher in the
    # meantime, but cannot retire it while that override still applies.
    retire_now: list[str] = []
    retire_after_compat: list[str] = []
    release: list[str] = []
    for server in sorted(previous_grok.keys() - grok_specs.keys()):
        if not previous_grok[server].get("native_created"):
            # An existing native registration can stay with its owner.
            if server in mcp_servers:
                grok_specs[server] = mcp_servers[server]
            release.append(server)
            continue
        scoped_compat = {
            name for name in _GROK_COMPAT_SURFACES if scopes.get(name, {}).get(server, {}).get("scoped_env_keys")
        }
        if scoped_compat - compat:
            if server in mcp_servers:
                grok_specs[server] = mcp_servers[server]
        elif scoped_compat:
            retire_after_compat.append(server)
        else:
            retire_now.append(server)

    if grok_specs or retire_now or release:
        index = 0 if compat or "grok" not in requested else requested.index("grok")
        root_plans.insert(index, _SurfacePlan("grok", grok_specs, tuple(retire_now), tuple(release)))
    if retire_after_compat:
        root_plans.append(_SurfacePlan("grok", {}, tuple(retire_after_compat)))
    return root_plans


def sync_mcp_configs(
    target: Path,
    mcp_servers: Mapping[str, Mapping[str, Any]] | None,
    *,
    surfaces: Sequence[str] = DEFAULT_SURFACES,
    check_only: bool = False,
    prune_removed_managed: bool = False,
    after_sync: Callable[[_PinnedRoot], None] | None = None,
    verify_mcp: bool | None = None,
    verify_mcp_timeout_s: float = 60.0,
) -> SyncReport:
    """Reconcile the client config surfaces against ``mcp_servers``.

    ``None`` replays the ledger under the same lock used to publish the
    projections. An explicit map replaces the recorded declaration on apply.

    ``check_only=True`` returns drift information without touching disk
    (the render seam guarantees no surface file is created or modified).
    ``check_only=False`` is two-phase: every requested surface is
    validated with no writes, then (only if every surface is valid)
    drifted surfaces are written. The ledger records the synced surfaces
    and the names in ``sorted(mcp_servers.keys())``.

    Ownership policy (DATA-14): the ledger is the owner record. An
    invalid surface refuses the whole apply *before* the first write, so
    there is nothing to own. Each surface write is atomic (temp file
    created with the pinned parent ``dir_fd`` +
    ``os.replace(..., src_dir_fd=fd, dst_dir_fd=fd)``) so a raise
    during a writer cannot publish new bytes without a returned action,
    and a symlink parent cannot redirect the replace. If a
    write still lands (a later writer raises after an earlier surface
    was persisted), this pass records the desired names in the ledger
    rather than rolling files back, so a later ``prune_removed_managed``
    run can remove them. The no-write refusal path leaves the ledger
    unchanged.

    ``prune_removed_managed=True`` reads the ledger's ``mcp_servers``
    provenance block — the authoritative record of names this tool
    previously managed — computes
    ``prune_set = previously_managed - resolved_map.keys()``, and drops
    those keys from the rendered surfaces. Third-party launchers (names
    NOT in the ledger) are never pruned. On legacy targets where the
    ledger lacks the block (or has ``[]``), the first run is a prune
    no-op; the block is seeded from the resolved map at write time so
    the next run has provenance.

    ``after_sync`` runs while the consumer-root descriptor is still
    held so post-sync actions (CLI availability advice) use the pinned
    inode rather than re-resolving the caller path
    (HARM3FIX06R2RV-001). Failures in the hook are swallowed: an
    advisory must not rewrite a completed sync outcome.

    ``verify_mcp`` (default: ``WORKBAY_BOOTSTRAP_VERIFY_MCP=1``) boots every
    managed server after a clean apply through
    :func:`workbay_bootstrap.mcp_health.verify_installed_mcp_servers` under
    ``verify_mcp_timeout_s`` (CAL-02); the report rides on
    ``SyncReport.mcp_health``; a failed required server turns the exit code
    to ``1`` and writes ``format_diagnostics()`` to stderr so the CLI operator
    sees the cause alongside the exit code (OBS-08 / AGT-15). Check mode never
    launches anything.

    Raises:
        ValueError: ``surfaces`` contains a name not in
            :data:`SUPPORTED_SURFACES`.
    """
    target = Path(target)
    requested = tuple(surfaces)
    unknown = [name for name in requested if name not in SUPPORTED_SURFACES]
    if unknown:
        raise ValueError(
            f"surfaces={requested!r} contains unknown name(s) {unknown!r}; "
            f"expected a subset of {sorted(SUPPORTED_SURFACES)!r}."
        )

    try:
        with _pin_consumer_root(target) as pinned, _lock_mcp_configs(pinned, shared=check_only):
            ownership = None
            if mcp_servers is None:
                from workbay_bootstrap.subcommands import _ManagedMcpSpecUnavailable, _preserved_mcp_servers_pinned

                ledger = _preflight_ledger(pinned, tracked_only=True) or {}
                ownership = _read_mcp_ownership(pinned, ledger)
                mcp_servers = _preserved_mcp_servers_pinned(pinned, ledger, ownership, recover_missing=True)
                if mcp_servers is None:
                    raise _ManagedMcpSpecUnavailable(BOOTSTRAP_MANIFEST_NAME, "no recorded managed MCP spec")
            report = _sync_mcp_configs_pinned(
                pinned,
                mcp_servers,
                requested=requested,
                check_only=check_only,
                prune_removed_managed=prune_removed_managed,
                ownership=ownership,
            )
            if after_sync is not None:
                try:
                    after_sync(pinned)
                except Exception:
                    pass
    except SurfacePathRefusalError:
        return _sync_report(
            [
                SurfaceReport(
                    name=name,
                    path=_SURFACE_PATHS[name],
                    drift=True,
                    action="invalid_surface_path",
                )
                for name in requested
            ],
            prune_names=(),
            ledger_names=(),
            exit_code=1,
        )
    if _verify_mcp_requested(verify_mcp) and not check_only and report.exit_code == 0:
        from workbay_bootstrap.mcp_health import verify_installed_mcp_servers

        health = verify_installed_mcp_servers(target, timeout_s=verify_mcp_timeout_s)
        if not health.ok:
            print(health.format_diagnostics(), file=sys.stderr)
        report = replace(report, mcp_health=health.as_dict(), exit_code=0 if health.ok else 1)
    return report


_VERIFY_MCP_ENV = "WORKBAY_BOOTSTRAP_VERIFY_MCP"
_TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes"})


def _verify_mcp_requested(verify_mcp: bool | None) -> bool:
    """Explicit ``verify_mcp`` wins; ``None`` defers to ``WORKBAY_BOOTSTRAP_VERIFY_MCP``."""
    if verify_mcp is not None:
        return bool(verify_mcp)
    return os.environ.get(_VERIFY_MCP_ENV, "").strip().lower() in _TRUTHY_ENV_VALUES


def _sync_mcp_configs_pinned(
    pinned: _PinnedRoot,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    *,
    requested: tuple[str, ...],
    check_only: bool,
    prune_removed_managed: bool,
    update_ledger: bool = True,
    ownership: _McpOwnership | None = None,
    prune_names: tuple[str, ...] = (),
) -> SyncReport:
    try:
        _validate_managed_mcp_servers(mcp_servers)
    except InvalidManagedMcpSpecError:
        return _sync_report(
            [SurfaceReport(name, _SURFACE_PATHS[name], True, "invalid_codex_config") for name in requested],
            prune_names=(),
            ledger_names=(),
            exit_code=1,
        )

    _assert_ledger_identity(pinned)
    ledger = _preflight_ledger(pinned, tracked_only=True)
    if ownership is None:
        ownership = _read_mcp_ownership(pinned, ledger)
    if prune_removed_managed:
        previously_managed = set(_read_ledger_mcp_servers(pinned))
        if any(_CODEBASE_GRAPH_MCP in ownership.surfaces.get(name, {}) for name in requested):
            previously_managed.add(_CODEBASE_GRAPH_MCP)
        prune_names = tuple(sorted(previously_managed - mcp_servers.keys()))
    plans = _plan_mcp_surfaces(requested, mcp_servers, ownership.surfaces, prune_names)
    # Legacy graph ownership enters the plan only after verifying the shim.
    if _CODEBASE_GRAPH_MCP in prune_names and not any(
        _CODEBASE_GRAPH_MCP in plan.prune_names for plan in plans
    ):
        prune_names = tuple(server for server in prune_names if server != _CODEBASE_GRAPH_MCP)
    validation_reports = [
        _evaluate_sync_surface(pinned, plan, ownership, check_only=True) for plan in plans
    ]
    refused = any(_is_refusal(s.action) for s in validation_reports)
    if refused:
        return _sync_report(
            validation_reports,
            prune_names=prune_names,
            ledger_names=(),
            exit_code=1,
        )
    if check_only:
        any_drift = any(s.drift for s in validation_reports)
        return _sync_report(
            validation_reports,
            prune_names=prune_names,
            ledger_names=(),
            exit_code=1 if any_drift else 0,
        )

    # Replay a prior interrupted rebind before any writer can publish, including
    # a bytes-only surface update that skips the ownership journal.
    if ledger is not None:
        with _open_pinned_host_receipt(pinned) as receipt:
            if receipt is not None:
                _recover_host_receipt_rebind(pinned, ledger, receipt)

    if ownership.needs_write:
        _write_mcp_scope_state(pinned, ownership)

    launch_specs = None
    env_specs = None
    if update_ledger:
        launch_specs = _canonicalize_managed_servers(
            pinned.path, _snapshot_mcp_launch_specs(mcp_servers), harness="claude",
        )
        env_specs = _snapshot_mcp_env(mcp_servers)
    surface_reports: list[SurfaceReport] = []
    synced_surfaces: list[str] = []
    written = False
    ledger_names: tuple[str, ...] = ()
    try:
        for plan in plans:
            report = _evaluate_sync_surface(pinned, plan, ownership, check_only=False)
            surface_reports.append(report)
            if report.action in ("created", "merged"):
                written = True
            if _is_refusal(report.action):
                # Race: the surface became invalid after phase-1 validation.
                # Stop further writers; ownership for what already landed is
                # persisted below.
                break
            synced_surfaces.append(plan.name)
        write_refused = any(_is_refusal(s.action) for s in surface_reports)
        if update_ledger and (written or not write_refused):
            _before_ledger_rewrite(pinned)
            try:
                _assert_published_destination_identities(pinned)
                ledger_names = _rewrite_ledger_mcp_servers(
                    pinned, sorted(mcp_servers), launch_specs=launch_specs, env_specs=env_specs,
                    synced_surfaces=synced_surfaces,
                )
            except SurfacePathRefusalError:
                surface_reports.append(
                    SurfaceReport(
                        name="ledger",
                        path=BOOTSTRAP_MANIFEST_NAME,
                        drift=True,
                        action="invalid_surface_path",
                    )
                )
                ledger_names = ()
    except Exception:
        if update_ledger and (written or pinned.published):
            try:
                _assert_published_destination_identities(pinned)
                # A surface can land before its writer returns a report.
                completed = [
                    plan.name for plan in plans
                    if plan.name in synced_surfaces or _SURFACE_PATHS[plan.name] in pinned.published_identities
                ]
                _rewrite_ledger_mcp_servers(
                    pinned, sorted(mcp_servers), launch_specs=launch_specs, env_specs=env_specs,
                    synced_surfaces=completed,
                )
            except Exception:
                pass
        raise

    write_refused = any(_is_refusal(s.action) for s in surface_reports)
    return _sync_report(
        surface_reports,
        prune_names=prune_names,
        ledger_names=ledger_names,
        exit_code=1 if write_refused else 0,
    )


def _sync_report(
    surface_reports: list[SurfaceReport],
    *,
    prune_names: tuple[str, ...],
    ledger_names: tuple[str, ...],
    exit_code: int,
) -> SyncReport:
    by_name: dict[str, SurfaceReport] = {}
    for report in surface_reports:
        if report.name not in by_name or report.drift:
            by_name[report.name] = report
    surface_reports = list(by_name.values())
    preserved = tuple(sorted({name for s in surface_reports for name in s.preserved_third_party}))
    return SyncReport(
        surfaces=tuple(surface_reports),
        preserved_third_party=preserved,
        pruned_managed=prune_names,
        ledger_mcp_servers=ledger_names,
        exit_code=exit_code,
    )


def _evaluate_sync_surface(
    pinned: _PinnedRoot,
    plan: _SurfacePlan,
    ownership: _McpOwnership,
    *,
    check_only: bool,
) -> SurfaceReport:
    try:
        # Publish surface ownership here. Keep the previous env declaration
        # until it can be committed with the launch specs in the same write.
        return _evaluate_surface(pinned, plan, ownership, ownership.env_specs, check_only=check_only)
    except InvalidCodexConfigError:
        return SurfaceReport(plan.name, _SURFACE_PATHS[plan.name], True, "invalid_codex_config")
    except SurfacePathRefusalError:
        return SurfaceReport(plan.name, _SURFACE_PATHS[plan.name], True, "invalid_surface_path")


def _evaluate_surface(
    pinned: _PinnedRoot,
    plan: _SurfacePlan,
    ownership: _McpOwnership,
    env_specs: _EnvSnapshot | None,
    *,
    check_only: bool,
    writer: Callable[..., Any] | None = None,
) -> SurfaceReport:
    # This user-local projection must never become a portable ledger spec.
    # Both the install writer and mcp-sync render through this seam.
    remote_owned = False
    if plan.name in ("claude", "codex"):
        from . import remote_cbm

        server = remote_cbm.NAME
        if server not in plan.specs and server not in plan.prune_names:
            owned = ownership.surfaces.get(plan.name, {}).get(server, {}).get("native_created", False)
            try:
                enabled = remote_cbm.resolve(pinned.path) is not None
            except remote_cbm.ERRORS:
                # A malformed private config grants no runtime access. Keep
                # existing ownership until the operator repairs the config.
                enabled = owned
            if enabled or owned:
                rel = _SURFACE_PATHS[plan.name]
                try:
                    fd = _open_relative_regular_file(pinned.fd, rel)
                except FileNotFoundError:
                    existing = {}
                else:
                    with os.fdopen(fd, "rb") as stream:
                        existing = _parse_mcp_surface_servers(stream.read(), rel)
                matches = owned and existing.get(server) in (remote_cbm.LAUNCH, remote_cbm.LEGACY_LAUNCH)
                if enabled and (server not in existing or matches):
                    plan = replace(plan, specs={**plan.specs, server: remote_cbm.LAUNCH})
                    remote_owned = True
                elif matches:
                    plan = replace(plan, prune_names=(*plan.prune_names, server))
    name, mcp_servers, prune_names = plan.name, plan.specs, plan.prune_names
    previous = ownership.surfaces.get(name, {})
    previous_env = {
        server: entry["env_keys"] if server in mcp_servers or name == "grok" else entry.get("scoped_env_keys", [])
        for server, entry in previous.items()
        if name != "grok" or server in mcp_servers or server in plan.release_names
    }
    render_options = {"prune_names": prune_names, "context": _McpRenderContext(pinned.path, previous_env)}

    surface_path = _SURFACE_PATHS[name]
    on_disk_path = pinned.path / surface_path
    _assert_pinned_root(pinned)
    _assert_contained_surface_path(pinned.path, surface_path)
    rendered = _RENDERERS[name](pinned.path, mcp_servers, **render_options)
    _assert_pinned_root(pinned)
    existed = on_disk_path.exists()
    on_disk = on_disk_path.read_bytes() if existed else b""
    bytes_changed = rendered != on_disk
    if _CODEBASE_GRAPH_MCP in prune_names and _CODEBASE_GRAPH_MCP not in _parse_mcp_surface_servers(
        on_disk, surface_path,
    ):
        # Retain ownership when there was no graph registration to prune.
        plan = replace(plan, prune_names=tuple(server for server in prune_names if server != _CODEBASE_GRAPH_MCP))
    next_scope = _next_scope_entries(plan, previous, on_disk)
    if remote_owned:
        next_scope[remote_cbm.NAME] = {"env_keys": [], "native_created": True}
    ownership_changed = next_scope != previous
    drift = bytes_changed or (bool(previous) and ownership_changed)
    track_change = ownership_changed or (ownership.env_specs is not None and ownership.env_specs != env_specs)

    action: SurfaceAction = "unchanged"
    if check_only:
        if drift:
            action = "would_write"
    elif not bytes_changed:
        if track_change:
            _update_mcp_scope_state(pinned, ownership, name, next_scope, env_specs)
    else:
        next_ownership = (next_scope, env_specs) if track_change else None
        _atomic_write_surface(pinned, plan, render_options, ownership, next_ownership, writer=writer)
        action = "merged" if existed else "created"

    preserved = _preserved_third_party_names(name, on_disk, mcp_servers, prune_names)

    return SurfaceReport(
        name=name,
        path=surface_path,
        drift=drift,
        action=action,
        preserved_third_party=preserved,
    )


def _next_scope_entries(plan: _SurfacePlan, previous: _ScopeEntries, on_disk: bytes) -> _ScopeEntries:
    entries: _ScopeEntries = {}
    for server, spec in plan.specs.items():
        overrides = spec.get("env_by_harness", {}).get(plan.name, {})
        keys = sorted(set(spec.get("env") or {}).union(overrides))
        if keys or server == _CODEBASE_GRAPH_MCP or plan.name == "grok":
            entries[server] = {"env_keys": keys}
            if overrides:
                entries[server]["scoped_env_keys"] = sorted(overrides)
    if plan.name != "grok":
        graph = previous.get(_CODEBASE_GRAPH_MCP)
        if graph is not None and _CODEBASE_GRAPH_MCP not in entries and _CODEBASE_GRAPH_MCP not in plan.prune_names:
            # A refresh without pruning leaves the graph registration in place.
            keys = sorted(set(graph["env_keys"]) - set(graph.get("scoped_env_keys", ())))
            entries[_CODEBASE_GRAPH_MCP] = {"env_keys": keys}
        return entries

    existing = tomllib.loads(on_disk.decode("utf-8")).get("mcp_servers", {})
    # A pruning pass may share Grok's file with an earlier write. Carry
    # ownership for entries outside this pass, including active overrides.
    updated = dict(previous)
    for server, entry in entries.items():
        # A missing file during repair does not make a previously operator-owned
        # native entry eligible for pruning on the next sync.
        entry["native_created"] = previous[server].get("native_created", False) if server in previous else server not in existing
        updated[server] = entry
    released = (server for server in plan.release_names if not entries.get(server, {}).get("env_keys"))
    for server in (*plan.prune_names, *released):
        updated.pop(server, None)
    return updated


def _before_atomic_stage(dest: Path) -> None:
    """Test seam (CON-11): swap dest.parent after pin, before staging."""


def _before_publish_mark(dest: Path) -> None:
    """Test seam (CON-11): swap dest after identity check, before published=True."""


def _before_ledger_rewrite(pinned: _PinnedRoot) -> None:
    """Test seam (CON-11): swap the ledger after publication, before rewrite."""


def _surface_parent_components(target: Path, dest_rel: str) -> tuple[Path, tuple[str, ...], str]:
    """Split a surface path into pinned root, parent parts, and file name.

    Does not re-resolve ``target``: the consumer root is pinned once at the
    sync boundary (HARM3FIX05RV-001, WEB-13, CON-11).
    """
    rel = Path(dest_rel)
    if rel.is_absolute() or any(part == ".." for part in rel.parts):
        raise SurfacePathRefusalError(f"refusing non-relative surface path: {dest_rel}")
    if rel.name in {"", ".", ".."}:
        raise SurfacePathRefusalError(f"refusing surface path without a file name: {dest_rel}")
    parent_parts = tuple(part for part in rel.parent.parts if part not in {"", "."})
    return Path(target), parent_parts, rel.name


def _assert_beneath(root: Path, path: Path) -> None:
    """WEB-13: ``path`` must stay beneath the already-resolved ``root``."""
    root_s = os.path.normpath(os.fspath(root))
    path_s = os.path.normpath(os.fspath(path))
    if path_s != root_s and not path_s.startswith(root_s + os.sep):
        raise SurfacePathRefusalError(f"surface path {path} escapes target {root}")


def _assert_contained_surface_path(target: Path, dest_rel: str) -> None:
    """Refuse symlink parents/destinations without creating missing dirs."""
    resolved, parts, name = _surface_parent_components(target, dest_rel)
    current = resolved
    if current.is_symlink():
        raise SurfacePathRefusalError(f"refusing symlink root: {current}")
    _assert_beneath(resolved, current)
    for part in parts:
        current = current / part
        _assert_beneath(resolved, current)
        if current.is_symlink():
            raise SurfacePathRefusalError(f"refusing symlink parent: {current}")
        if not current.exists():
            return
        if not current.is_dir():
            raise SurfacePathRefusalError(f"refusing non-directory parent: {current}")
    dest = current / name
    if dest.is_symlink():
        raise SurfacePathRefusalError(f"refusing symlink destination: {dest}")


@contextmanager
def _pin_consumer_root(target: Path) -> Iterator[_PinnedRoot]:
    """Open the consumer root once with ``O_DIRECTORY|O_NOFOLLOW``.

    A symlinked ``--target`` is refused. The descriptor is the only handle
    later I/O uses; the caller path is never re-resolved (HARM3FIX05RV-001).
    """
    raw = os.path.abspath(os.fspath(target))
    path = Path(raw)
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        fd = os.open(raw, flags)
    except OSError as exc:
        raise SurfacePathRefusalError(f"refusing symlinked or non-directory consumer root: {path}") from exc
    try:
        info = os.fstat(fd)
        yield _PinnedRoot(fd=fd, path=path, identity=(info.st_dev, info.st_ino))
    finally:
        os.close(fd)


@contextmanager
def _lock_mcp_configs(pinned: _PinnedRoot, *, shared: bool = False) -> Iterator[None]:
    """Serialize scope transitions on the consumer inode without creating a file."""
    # Install holds the directory lock through plan execution, including
    # nested config writers and ledger finalization on separately pinned fds.
    key = (os.getpid(), *pinned.identity)
    held: dict[tuple[int, int, int], bool] = vars(_MCP_CONFIG_LOCKS).setdefault("held", {})
    if key in held:
        if held[key] and not shared:
            raise RuntimeError("cannot upgrade a shared MCP config lock")
        yield
        return
    fcntl.flock(pinned.fd, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
    held[key] = shared
    try:
        yield
    finally:
        del held[key]
        fcntl.flock(pinned.fd, fcntl.LOCK_UN)


def _assert_pinned_root(pinned: _PinnedRoot) -> None:
    """Refuse if the caller path no longer names the pinned inode."""
    try:
        st = os.lstat(pinned.path)
    except OSError as exc:
        raise SurfacePathRefusalError(f"refusing missing consumer root: {pinned.path}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise SurfacePathRefusalError(f"refusing swapped or symlinked consumer root: {pinned.path}")
    if (st.st_dev, st.st_ino) != pinned.identity:
        raise SurfacePathRefusalError(f"refusing swapped consumer root: {pinned.path}")


def _assert_final_pinned_root(pinned: _PinnedRoot) -> None:
    """HARM3FIX06R2RV-001: pinned fd vs caller-visible root at replace."""
    _assert_pinned_root(pinned)


def _descriptor_root_path(dir_fd: int) -> Path:
    """Current path of the directory opened at ``dir_fd``.

    Uses the descriptor, not the caller-visible name, so a later path
    steal cannot redirect post-sync actions (HARM3FIX06R2RV-001). Linux
    uses ``/proc/self/fd/<n>``; macOS uses ``F_GETPATH`` with a
    MAXPATHLEN (1024) buffer. Either result is a name and must still
    name the same inode as ``dir_fd`` (CON-11, CARD-07).
    """
    derived: Path | None = None
    proc = f"/proc/self/fd/{dir_fd}"
    try:
        derived = Path(os.readlink(proc))
    except OSError:
        derived = None
    if derived is None:
        try:
            import fcntl
        except ImportError as exc:
            raise SurfacePathRefusalError("cannot derive pinned consumer root from descriptor") from exc
        if not hasattr(fcntl, "F_GETPATH"):
            raise SurfacePathRefusalError("cannot derive pinned consumer root from descriptor")
        try:
            raw = fcntl.fcntl(dir_fd, fcntl.F_GETPATH, bytes(1024))
        except (OSError, TypeError, ValueError) as exc:
            raise SurfacePathRefusalError("cannot derive pinned consumer root from descriptor") from exc
        if isinstance(raw, bytes):
            raw = os.fsdecode(raw.split(b"\x00", 1)[0])
        derived = Path(raw)
    try:
        path_info = os.stat(derived)
        fd_info = os.fstat(dir_fd)
    except OSError as exc:
        raise SurfacePathRefusalError("cannot derive pinned consumer root from descriptor") from exc
    if not stat.S_ISDIR(path_info.st_mode) or (path_info.st_dev, path_info.st_ino) != (
        fd_info.st_dev,
        fd_info.st_ino,
    ):
        raise SurfacePathRefusalError("cannot derive pinned consumer root from descriptor")
    return derived


def _fsync_directory(dir_fd: int) -> None:
    """Fsync a directory after a same-dir replace (DATA-16, REF-26)."""
    os.fsync(dir_fd)


def _assert_replaced_destination_identity(
    parent_fd: int,
    dest_name: str,
    staged_identity: tuple[int, int],
    dest: Path,
) -> None:
    """HARM3FIX06R2RV-002: dest must still be the staged inode after replace."""
    try:
        info = os.stat(dest_name, dir_fd=parent_fd, follow_symlinks=False)
    except OSError as exc:
        raise SurfacePathRefusalError(f"refusing missing destination after replace: {dest}") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise SurfacePathRefusalError(f"refusing destination identity mismatch: {dest}")
    if (info.st_dev, info.st_ino) != staged_identity:
        raise SurfacePathRefusalError(f"refusing destination identity mismatch: {dest}")


def _open_relative_regular_file(dir_fd: int, rel: str) -> int:
    """Open ``rel`` no-follow, component by component, from ``dir_fd``.

    Directories use ``O_DIRECTORY|O_NOFOLLOW``. The final fd must name a
    regular file. The caller owns the returned descriptor.
    """
    parts = tuple(part for part in Path(rel).parts if part not in {"", "."})
    if not parts or Path(rel).is_absolute() or any(part == ".." for part in parts):
        raise SurfacePathRefusalError(f"refusing non-relative path: {rel}")
    opened: list[int] = []
    current = dir_fd
    try:
        for index, part in enumerate(parts):
            last = index == len(parts) - 1
            flags = os.O_RDONLY | os.O_NOFOLLOW | (os.O_NONBLOCK if last else os.O_DIRECTORY)
            try:
                nxt = os.open(part, flags, dir_fd=current)
            except FileNotFoundError:
                raise
            except OSError as exc:
                raise SurfacePathRefusalError(
                    f"refusing non-directory or symlink component {part!r} of {rel}"
                ) from exc
            opened.append(nxt)
            current = nxt
        info = os.fstat(current)
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise SurfacePathRefusalError(f"refusing non-regular path: {rel}")
        return os.dup(current)
    finally:
        for fd in opened:
            os.close(fd)


def _stat_ledger_identity(pinned: _PinnedRoot) -> tuple[int, int]:
    info = os.stat(BOOTSTRAP_MANIFEST_NAME, dir_fd=pinned.fd, follow_symlinks=False)
    if not stat.S_ISREG(info.st_mode):
        raise SurfacePathRefusalError(f"refusing non-regular ledger {BOOTSTRAP_MANIFEST_NAME}")
    return info.st_dev, info.st_ino


def _assert_ledger_identity(pinned: _PinnedRoot) -> None:
    """HARM3FIX09R3RV-003: ledger inode must still be the preflighted object."""
    try:
        identity = _stat_ledger_identity(pinned)
    except FileNotFoundError as exc:
        if pinned.ledger_identity is not None:
            raise SurfacePathRefusalError(
                f"refusing missing ledger {BOOTSTRAP_MANIFEST_NAME}"
            ) from exc
        return
    except OSError as exc:
        raise SurfacePathRefusalError(
            f"refusing unusable ledger {BOOTSTRAP_MANIFEST_NAME}"
        ) from exc
    if pinned.ledger_identity is not None and identity != pinned.ledger_identity:
        raise SurfacePathRefusalError(f"refusing swapped ledger {BOOTSTRAP_MANIFEST_NAME}")


def _assert_published_destination_identities(pinned: _PinnedRoot) -> None:
    """Re-prove each published dest inode before the ledger names it (CON-11)."""
    for dest_rel, identity in pinned.published_identities.items():
        with _pin_contained_parent(pinned, dest_rel, create=False) as contained:
            parent_fd, dest_name, dest, _validate = contained
            _assert_replaced_destination_identity(parent_fd, dest_name, identity, dest)


@dataclass(frozen=True)
class _PinnedHostReceipt:
    parent_fd: int
    name: str
    path: Path
    validate: Callable[..., None]
    data: bytes
    identity: tuple[int, int]
    payload: dict[str, Any]


@contextmanager
def _open_pinned_host_receipt(pinned: _PinnedRoot) -> Iterator[_PinnedHostReceipt | None]:
    """Read the receipt and hold its parent descriptor for a possible rebind."""
    try:
        os.stat(HOST_RECEIPT_REL.parts[0], dir_fd=pinned.fd, follow_symlinks=False)
    except FileNotFoundError:
        yield None
        return
    with _pin_contained_parent(pinned, HOST_RECEIPT_REL.as_posix(), create=False) as contained:
        parent_fd, name, path, validate = contained
        try:
            data, info = _read_file(parent_fd, name, limit=_HOST_RECEIPT_MAX_BYTES)
            receipt = _PinnedHostReceipt(
                parent_fd, name, path, validate, data, (info.st_dev, info.st_ino), parse_host_receipt(data),
            )
        except FileNotFoundError:
            receipt = None
        except (OSError, _Refused, InvalidHostReceipt) as exc:
            raise SurfacePathRefusalError(f"refusing host receipt {HOST_RECEIPT_REL}: {exc}") from exc
        validate()
        yield receipt


def _pinned_ledger_view(pinned: _PinnedRoot, payload: dict[str, Any]) -> dict[str, Any]:
    with _open_pinned_host_receipt(pinned) as receipt:
        return overlay_ledger_view(payload, receipt.payload if receipt is not None else None)


def _preflight_ledger(pinned: _PinnedRoot, *, tracked_only: bool = False) -> dict[str, Any] | None:
    """Refuse apply when the ledger cannot be updated (HARM3FIX06R2RV-004).

    Open the ledger no-follow through the pinned root. It must be a
    regular parseable object (a JSON object) or absent and creatable in
    the pinned directory. Publish nothing when this fails.
    """
    try:
        infd = os.open(
            BOOTSTRAP_MANIFEST_NAME,
            os.O_RDONLY | os.O_NOFOLLOW,
            dir_fd=pinned.fd,
        )
    except FileNotFoundError:
        try:
            os.stat(BOOTSTRAP_MANIFEST_NAME, dir_fd=pinned.fd, follow_symlinks=False)
        except FileNotFoundError:
            pinned.ledger_identity = None
            return
        raise SurfacePathRefusalError(
            f"refusing unusable ledger path {BOOTSTRAP_MANIFEST_NAME}"
        ) from None
    except OSError as exc:
        raise SurfacePathRefusalError(
            f"refusing symlinked or unusable ledger {BOOTSTRAP_MANIFEST_NAME}"
        ) from exc
    try:
        info = os.fstat(infd)
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise SurfacePathRefusalError(f"refusing non-regular ledger {BOOTSTRAP_MANIFEST_NAME}")
        pinned.ledger_identity = (info.st_dev, info.st_ino)
        with os.fdopen(infd, "r") as inf:
            infd = -1
            try:
                payload = json.loads(inf.read())
            except json.JSONDecodeError as exc:
                raise SurfacePathRefusalError(
                    f"refusing malformed ledger {BOOTSTRAP_MANIFEST_NAME}"
                ) from exc
        if not isinstance(payload, dict):
            raise SurfacePathRefusalError(f"refusing malformed ledger {BOOTSTRAP_MANIFEST_NAME}")
    finally:
        if infd >= 0:
            os.close(infd)

    view = _pinned_ledger_view(pinned, payload)
    return payload if tracked_only else view

@contextmanager
def _pin_contained_parent(
    pinned: _PinnedRoot, dest_rel: str, *, create: bool
) -> Iterator[tuple[int, str, Path, Callable[..., None]]]:
    """Open dest.parent component-by-component with ``O_DIRECTORY|O_NOFOLLOW``.

    One helper used by every surface writer and the ledger rewrite (REF-26).
    Starts from the already-pinned root descriptor rather than re-resolving
    the caller path. Missing parents are created as real directories when
    ``create=True``. Yields ``(parent_fd, dest_name, dest, validate)``.
    """
    resolved, parts, name = _surface_parent_components(pinned.path, dest_rel)
    dest = resolved.joinpath(*parts, name)
    _assert_beneath(resolved, dest)
    fds: list[int] = []
    try:
        fds.append(os.dup(pinned.fd))
        for part in parts:
            if create:
                try:
                    os.mkdir(part, dir_fd=fds[-1])
                except FileExistsError:
                    pass
            try:
                fds.append(
                    os.open(
                        part,
                        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                        dir_fd=fds[-1],
                    )
                )
            except OSError as exc:
                raise SurfacePathRefusalError(f"refusing non-directory or symlink parent for {dest_rel}") from exc

        parent_fd = fds[-1]

        def validate(*, require_dest: bool = False) -> None:
            opened_root = os.fstat(fds[0])
            if (opened_root.st_dev, opened_root.st_ino) != pinned.identity:
                raise SurfacePathRefusalError(f"refusing swapped consumer root for {dest_rel}")
            for index, part in enumerate(parts):
                try:
                    current = os.stat(part, dir_fd=fds[index], follow_symlinks=False)
                except OSError as exc:
                    raise SurfacePathRefusalError(f"refusing changed parent for {dest_rel}") from exc
                opened = os.fstat(fds[index + 1])
                if (current.st_dev, current.st_ino) != (opened.st_dev, opened.st_ino):
                    raise SurfacePathRefusalError(f"refusing swapped parent for {dest_rel}")
                if stat.S_ISLNK(current.st_mode) or not stat.S_ISDIR(current.st_mode):
                    raise SurfacePathRefusalError(f"refusing non-directory or symlink parent for {dest_rel}")
            try:
                info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
            except FileNotFoundError as exc:
                if require_dest:
                    raise SurfacePathRefusalError(f"refusing missing destination after replace: {dest}") from exc
                return
            if stat.S_ISLNK(info.st_mode):
                raise SurfacePathRefusalError(f"refusing symlink destination: {dest}")
            if not stat.S_ISREG(info.st_mode):
                raise SurfacePathRefusalError(f"refusing non-regular destination: {dest}")

        validate()
        yield parent_fd, name, dest, validate
    finally:
        for fd in reversed(fds):
            os.close(fd)


def _copy_regular_file_from_dirfd(parent_fd: int, name: str, dest: Path) -> None:
    """Copy dest into isolated staging without following a dest symlink."""
    try:
        infd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent_fd)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise SurfacePathRefusalError(f"refusing destination {name}") from exc
    try:
        info = os.fstat(infd)
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
            raise SurfacePathRefusalError(f"refusing destination {name}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        with os.fdopen(infd, "rb") as inf:
            infd = -1
            dest.write_bytes(inf.read())
    finally:
        if infd >= 0:
            os.close(infd)


def _commit_pinned_destination_bytes(
    pinned: _PinnedRoot,
    parent_fd: int,
    dest_name: str,
    dest: Path,
    dest_rel: str,
    validate: Callable[..., None],
    payload: bytes,
    *,
    mark_published: bool,
) -> None:
    """Stage ``payload`` in the pinned parent and ``os.replace`` it no-follow.

    Shared by MCP surface publication and Codex activation writes (REF-26):
    one parent opened ``O_DIRECTORY|O_NOFOLLOW``, dest must be a regular
    non-symlink file (or absent), atomic same-dir replace, identity
    re-check. MCP callers pass ``mark_published=True`` so a later ledger
    rewrite owns the inode; activation callers leave publication unmarked.
    """
    tmp_name = f".{dest_name}.{uuid.uuid4().hex}.tmp"
    tmp_created = False
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        out_fd = os.open(tmp_name, flags, 0o600, dir_fd=parent_fd)
        tmp_created = True
        out = os.fdopen(out_fd, "wb")
        try:
            out.write(payload)
            out.flush()
            os.fsync(out.fileno())
            staged = os.fstat(out.fileno())
            staged_identity = (staged.st_dev, staged.st_ino)
        finally:
            out.close()
        validate()
        _assert_final_pinned_root(pinned)
        os.replace(tmp_name, dest_name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        tmp_created = False
        _assert_replaced_destination_identity(parent_fd, dest_name, staged_identity, dest)
        validate(require_dest=True)
        _assert_final_pinned_root(pinned)
        if mark_published:
            _before_publish_mark(dest)
            _assert_replaced_destination_identity(parent_fd, dest_name, staged_identity, dest)
            pinned.published_identities[dest_rel] = staged_identity
            pinned.published = True
        _fsync_directory(parent_fd)
    finally:
        if tmp_created:
            try:
                os.unlink(tmp_name, dir_fd=parent_fd)
            except FileNotFoundError:
                pass


def _replace_contained_regular_file(target: Path, dest_rel: str, payload: bytes) -> bool:
    """Atomically replace ``dest_rel`` under ``target`` without following links.

    Pins the consumer root ``O_DIRECTORY|O_NOFOLLOW``, opens every parent
    component no-follow, and commits through :func:`_commit_pinned_destination_bytes`.
    A dest/parent/root symlink is ``SurfacePathRefusalError`` (WEB-13).
    Returns whether a regular destination existed before the replace.
    """
    with _pin_consumer_root(target) as pinned:
        _assert_contained_surface_path(pinned.path, dest_rel)
        _assert_pinned_root(pinned)
        with _pin_contained_parent(pinned, dest_rel, create=True) as contained:
            parent_fd, dest_name, dest, validate = contained
            try:
                os.stat(dest_name, dir_fd=parent_fd, follow_symlinks=False)
                existed = True
            except FileNotFoundError:
                existed = False
            _assert_final_pinned_root(pinned)
            validate()
            _commit_pinned_destination_bytes(
                pinned,
                parent_fd,
                dest_name,
                dest,
                dest_rel,
                validate,
                payload,
                mark_published=False,
            )
            return existed


def _read_scope_entries(value: object, *, legacy: bool) -> _ScopeEntries:
    if not isinstance(value, dict):
        raise TypeError("invalid managed MCP scope entries")
    entries: _ScopeEntries = {}
    for name, entry in value.items():
        keys = entry.get("env_keys")
        scoped_keys = keys if legacy else entry.get("scoped_env_keys", [])
        if (
            not isinstance(keys, list)
            or not all(isinstance(key, str) for key in keys)
            or not isinstance(scoped_keys, list)
            or not set(scoped_keys).issubset(keys)
        ):
            raise ValueError("invalid managed MCP env keys")
        entries[name] = {"env_keys": keys}
        if scoped_keys:
            entries[name]["scoped_env_keys"] = scoped_keys
        if "native_created" in entry:
            if not isinstance(entry["native_created"], bool):
                raise ValueError("invalid managed MCP native ownership")
            entries[name]["native_created"] = entry["native_created"]
    return entries


def _read_env_snapshot(value: object) -> _EnvSnapshot | None:
    if value is None:
        return None

    def valid_env(env: object) -> bool:
        return isinstance(env, dict) and all(item is None or isinstance(item, str) for item in env.values())

    if not isinstance(value, dict):
        raise TypeError("invalid managed MCP env snapshot")
    for spec in value.values():
        if not valid_env(spec.get("env", {})):
            raise ValueError("invalid managed MCP shared env")
        overrides = spec.get("env_by_harness", {})
        if not isinstance(overrides, dict) or set(overrides) - MCP_HARNESSES or not all(map(valid_env, overrides.values())):
            raise ValueError("invalid managed MCP scoped env")
    return value


def _parse_mcp_ownership(pinned: _PinnedRoot, payload: Any, *, legacy: bool = False) -> _McpOwnership:
    surfaces = payload["surfaces"]
    if not isinstance(surfaces, dict) or set(surfaces) - SUPPORTED_SURFACES:
        raise ValueError("invalid managed MCP scope surface")
    state = _McpOwnership(
        {name: _read_scope_entries(entries, legacy=legacy) for name, entries in surfaces.items()},
        None if legacy else _read_env_snapshot(payload.get("env_specs")),
        needs_write=legacy or "pending" in payload,
    )
    if pending := payload.get("pending"):
        name = pending["surface"]
        entries = _read_scope_entries(pending["entries"], legacy=legacy)
        try:
            fd = _open_relative_regular_file(pinned.fd, _SURFACE_PATHS[name])
        except FileNotFoundError:
            return state
        with os.fdopen(fd, "rb") as stream:
            if sha256(stream.read()).hexdigest() == pending["sha256"]:
                state.surfaces = _scopes_with_surface(state.surfaces, name, entries)
                if not legacy and "env_specs" in pending:
                    state.env_specs = _read_env_snapshot(pending["env_specs"])
    return state


def _surface_has_workbay_graph_launcher(pinned: _PinnedRoot, name: str) -> bool:
    path = _SURFACE_PATHS[name]
    try:
        fd = _open_relative_regular_file(pinned.fd, path)
        with os.fdopen(fd, encoding="utf-8") as stream:
            servers = _parse_mcp_surface_servers(stream.read(), path)
    except (OSError, SurfacePathRefusalError, UnicodeDecodeError, RecursionError):
        return False
    return _is_workbay_graph_launcher(servers.get(_CODEBASE_GRAPH_MCP))


def _seed_legacy_graph_scopes(
    pinned: _PinnedRoot, state: _McpOwnership, ledger: Mapping[str, Any] | None,
) -> _McpOwnership:
    """Recover graph ownership from the global opt-in and each surface's shim."""
    if ledger is None or not _installed_with_codebase_graph(ledger):
        return state
    for name in _root_owned_surfaces():
        if _CODEBASE_GRAPH_MCP in state.surfaces.get(name, {}):
            continue
        if _surface_has_workbay_graph_launcher(pinned, name):
            state.surfaces.setdefault(name, {})[_CODEBASE_GRAPH_MCP] = {"env_keys": []}
            state.needs_write = True
    return state


def _read_mcp_ownership(pinned: _PinnedRoot, ledger: Mapping[str, Any] | None) -> _McpOwnership:
    """Use tracked ownership when present. Read the S1 sidecar only for migration."""
    _assert_pinned_root(pinned)
    if ledger is not None and _MCP_OWNERSHIP_KEY in ledger:
        try:
            payload = ledger[_MCP_OWNERSHIP_KEY]
            state = _parse_mcp_ownership(pinned, payload)
            if payload.get("graph_scopes_tracked") is True:
                return state
            return _seed_legacy_graph_scopes(pinned, state, ledger)
        except (OSError, AttributeError, KeyError, TypeError, ValueError) as exc:
            raise SurfacePathRefusalError(f"refusing invalid MCP ownership in {BOOTSTRAP_MANIFEST_NAME}") from exc
    path = pinned.path / _LEGACY_MCP_SCOPE_PATH
    if not (path.exists() or path.is_symlink()):
        return _seed_legacy_graph_scopes(pinned, _McpOwnership(), ledger)
    try:
        with _pin_contained_parent(pinned, _LEGACY_MCP_SCOPE_PATH, create=False) as contained:
            parent_fd, name, _dest, validate = contained
            data, _info = _read_file(parent_fd, name, limit=16 * 1024 * 1024)
            validate(require_dest=True)
        state = _parse_mcp_ownership(pinned, json.loads(data), legacy=True)
        return _seed_legacy_graph_scopes(pinned, state, ledger)
    except (OSError, _Refused, AttributeError, KeyError, TypeError, ValueError) as exc:
        raise SurfacePathRefusalError(f"refusing invalid MCP scope state: {_LEGACY_MCP_SCOPE_PATH}") from exc


def _scopes_with_surface(scopes: _SurfaceScopes, name: str, entries: _ScopeEntries) -> _SurfaceScopes:
    updated = dict(scopes)
    if entries:
        updated[name] = entries
    else:
        updated.pop(name, None)
    return updated


def _write_mcp_scope_state(
    pinned: _PinnedRoot, state: _McpOwnership, *, pending: dict[str, Any] | None = None
) -> None:
    _assert_pinned_root(pinned)
    payload: dict[str, Any] = {"surfaces": state.surfaces, "graph_scopes_tracked": True}
    if state.env_specs is not None:
        payload["env_specs"] = state.env_specs
    if pending is not None:
        payload["pending"] = pending
    _rewrite_ledger_mcp_servers(pinned, None, ownership=payload)
    state.needs_write = False


def _update_mcp_scope_state(
    pinned: _PinnedRoot, state: _McpOwnership, name: str, entries: _ScopeEntries, env_specs: _EnvSnapshot | None
) -> None:
    updated = _scopes_with_surface(state.surfaces, name, entries)
    _write_mcp_scope_state(pinned, _McpOwnership(updated, env_specs))
    state.surfaces = updated
    state.env_specs = env_specs


def _atomic_write_surface(
    pinned: _PinnedRoot,
    plan: _SurfacePlan,
    render_options: dict[str, Any],
    ownership: _McpOwnership,
    next_ownership: tuple[_ScopeEntries, _EnvSnapshot | None] | None,
    *,
    writer: Callable[..., Any] | None = None,
) -> None:
    """Persist one surface via a pinned parent fd + ``os.replace``.

    HARM3FIX02RV-001: install writers write the destination in place. If
    they persist bytes and then raise, ``_evaluate_surface`` never
    returns an action, ``written`` stays false, and the exception path
    skips ``_rewrite_ledger_mcp_servers`` — file-new, ledger-old
    (DATA-14). Atomic replace was chosen over persist-ledger-first
    because a raise then leaves the previous bytes, so the ledger stays
    the owner record without a dual-write order.

    HARM3FIX04RV-001: staging and replace are relative to a parent
    opened ``O_DIRECTORY|O_NOFOLLOW`` component-by-component so a
    symlinked or swapped ``.vscode`` / ``.codex`` / ``.cursor`` / ``.agents`` cannot
    carry bytes outside the consumer (WEB-13, CON-11).

    HARM3FIX05RV-002: publication is marked immediately after replace
    succeeds and the post-replace identity check passes, so a later
    dir-fsync failure still rewrites the ledger. HARM3FIX05RV-003: a
    parent or destination swap inside ``os.replace`` is
    ``invalid_surface_path``, never ``created``. HARM3FIX06R2RV-001:
    the caller-visible root must still name the pinned inode at the
    replace boundary. HARM3FIX06R2RV-002: the destination inode after
    replace must be the staged file.
    """
    name = plan.name
    rel = _SURFACE_PATHS[name]
    _assert_pinned_root(pinned)
    with _pin_contained_parent(pinned, rel, create=True) as contained:
        parent_fd, dest_name, _dest, _validate = contained
        staging_dir = tempfile.mkdtemp(prefix=f".{dest_name}.")
        staging_root = Path(staging_dir)
        staging_dest = staging_root.joinpath(*Path(rel).parts)
        try:
            staging_dest.parent.mkdir(parents=True, exist_ok=True)
            _copy_regular_file_from_dirfd(parent_fd, dest_name, staging_dest)
            (writer or _WRITERS[name])(staging_root, plan.specs, **render_options)
            rendered = staging_dest.read_bytes()
            _publish_mcp_surface(pinned, name, contained, rendered, ownership, next_ownership)
        finally:
            shutil.rmtree(staging_dir, ignore_errors=True)


def _publish_mcp_surface(
    pinned: _PinnedRoot,
    name: str,
    contained: tuple[int, str, Path, Callable[..., None]],
    rendered: bytes,
    ownership: _McpOwnership,
    next_ownership: tuple[_ScopeEntries, _EnvSnapshot | None] | None,
) -> None:
    parent_fd, dest_name, dest, validate = contained
    _before_atomic_stage(dest)
    _assert_final_pinned_root(pinned)
    validate()
    if next_ownership is not None:
        entries, env_specs = next_ownership
        # The ledger journal recovers ownership if interrupted after replacing
        # the config. Check the published bytes before advancing the record.
        pending = {"surface": name, "sha256": sha256(rendered).hexdigest(), "entries": entries}
        if env_specs != ownership.env_specs:
            pending["env_specs"] = env_specs
        _write_mcp_scope_state(pinned, ownership, pending=pending)
    _commit_pinned_destination_bytes(
        pinned, parent_fd, dest_name, dest, _SURFACE_PATHS[name], validate, rendered, mark_published=True,
    )
    if next_ownership is not None:
        _update_mcp_scope_state(pinned, ownership, name, *next_ownership)


def _preserved_third_party_names(
    name: str,
    on_disk: bytes,
    mcp_servers: Mapping[str, Mapping[str, Any]],
    prune_names: tuple[str, ...] = (),
) -> tuple[str, ...]:
    """Return server names present on disk that are NOT in the managed map.

    These are launchers the consumer added themselves; they survive the
    render path because the writers only merge managed names. Reporting
    the set lets the operator see at a glance that their custom entries
    are not being silently rewritten.
    """
    if not on_disk:
        return ()
    managed = set(mcp_servers)
    if name in ("claude", "agy"):
        try:
            doc = json.loads(on_disk.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return ()
        if not isinstance(doc, dict):
            return ()
        servers = doc.get("mcpServers", {})
    elif name == "vscode":
        try:
            doc = json.loads(on_disk.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return ()
        servers = doc.get("servers", {})
    else:
        # Codex TOML: no managed/third-party split is required for slice
        # 1d's report shape — preservation is structural in the writer
        # (managed tables are replaced; everything else stays). Treat
        # third-party as empty here; the byte-parity test in
        # test_render_seam.py already pins the preservation property.
        return ()
    if not isinstance(servers, dict):
        return ()
    return tuple(sorted(set(servers) - managed - set(prune_names)))


def _read_ledger_mcp_servers(pinned: _PinnedRoot) -> tuple[str, ...]:
    """Return the ledger's previously-managed names, or ``()`` when the
    ledger is missing or the block is absent / empty.

    The empty result drives the legacy-fallback path in
    ``sync_mcp_configs(prune_removed_managed=True)``: the first run is a
    prune no-op for that target; the rewrite step seeds the block from
    the resolved map so the next run has provenance. Reads through the
    pinned root descriptor so a swapped ``--target`` cannot redirect
    provenance (HARM3FIX05RV-001).
    """
    try:
        infd = os.open(
            BOOTSTRAP_MANIFEST_NAME,
            os.O_RDONLY | os.O_NOFOLLOW,
            dir_fd=pinned.fd,
        )
    except FileNotFoundError:
        return ()
    except OSError:
        return ()
    try:
        with os.fdopen(infd, "r") as inf:
            infd = -1
            try:
                payload = json.loads(inf.read())
            except json.JSONDecodeError:
                return ()
    finally:
        if infd >= 0:
            os.close(infd)
    if not isinstance(payload, dict):
        return ()
    block = payload.get("mcp_servers")
    if not isinstance(block, list):
        return ()
    return tuple(name for name in block if isinstance(name, str))


def _rewrite_ledger_mcp_servers(
    pinned: _PinnedRoot,
    names: list[str] | None,
    *,
    ownership: dict[str, Any] | None = None,
    launch_specs: Mapping[str, Mapping[str, Any]] | None = None,
    env_specs: _EnvSnapshot | None = None,
    synced_surfaces: Sequence[str] = (),
) -> tuple[str, ...]:
    """Atomically update MCP fields, preserving all other tracked declarations.

    Writes stay under the pinned root descriptor and rebind the existing host
    receipt when the shared declarations change.
    """
    result = tuple(names or ())
    _assert_ledger_identity(pinned)
    with _pin_contained_parent(pinned, BOOTSTRAP_MANIFEST_NAME, create=False) as contained:
        parent_fd, dest_name, dest, _validate = contained
        ledger_exists = True
        try:
            infd = os.open(dest_name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent_fd)
        except FileNotFoundError:
            if ownership is None and not synced_surfaces:
                return result
            ledger_exists = False
            # MCP-only ownership is not proof of an installed overlay or an
            # initialized handoff DB. Install supplies schema/version on success.
            payload = {}
        except OSError as exc:
            raise SurfacePathRefusalError(f"refusing ledger destination {dest_name}") from exc
        else:
            with os.fdopen(infd, "r") as inf:
                payload = json.load(inf)
        updated = dict(payload)
        names_changed = names is not None and payload.get("mcp_servers") != names
        if names_changed:
            updated["mcp_servers"] = names
        if launch_specs is not None:
            updated[_MCP_SERVER_SPECS_KEY] = launch_specs
        if ownership is not None:
            updated[_MCP_OWNERSHIP_KEY] = ownership
        scopes = updated.get(_MCP_OWNERSHIP_KEY, {})
        if env_specs is not None and (env_specs or "env_specs" in scopes):
            scopes = {"surfaces": {}, **scopes, "env_specs": env_specs}
            updated[_MCP_OWNERSHIP_KEY] = scopes
        if synced_surfaces and not names_changed:
            from workbay_bootstrap.subcommands import _registered_managed_surfaces

            registered = _registered_managed_surfaces(payload)
            synced_surfaces = tuple(
                surface for surface in synced_surfaces
                if surface not in registered and _SURFACE_PATHS[surface] in pinned.published_identities
            )
        if synced_surfaces:
            surfaces = dict(scopes.get("surfaces", {}))
            for surface in synced_surfaces:
                surfaces.setdefault(surface, {})
            updated[_MCP_OWNERSHIP_KEY] = {**scopes, "surfaces": surfaces, "graph_scopes_tracked": True}
        if _MCP_OWNERSHIP_KEY in updated:
            # Every writer (sync, scope state, pending journal, adopt) persists
            # one server order. Mapping equality keeps the no-op check below.
            updated[_MCP_OWNERSHIP_KEY] = _canonical_mcp_ownership(updated[_MCP_OWNERSHIP_KEY])

        with _open_pinned_host_receipt(pinned) as opened_receipt:
            receipt = opened_receipt
            if ledger_exists and receipt is not None:
                receipt = _recover_host_receipt_rebind(pinned, payload, receipt)
            tracked, host = split_ledger(updated)
            if updated == payload and not host:
                return result  # Preserve the original bytes of a no-op sync.
            data = (json.dumps(tracked, indent=2) + "\n").encode("utf-8")
            stage = _stage_ledger_bytes(parent_fd, dest_name, data) if tracked != payload else nullcontext()
            with stage as staged:
                with _rebind_host_receipt(
                    pinned,
                    receipt,
                    tracked,
                    host,
                    previous=payload if ledger_exists else None,
                    staged_ledger_identity=staged[1] if staged is not None else None,
                ) as backup_name:
                    _assert_ledger_identity(pinned)
                    if staged is not None:
                        os.replace(staged[0], dest_name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
                if staged is not None:
                    _assert_replaced_destination_identity(parent_fd, dest_name, staged[1], dest)
                    pinned.ledger_identity = staged[1]
                    _fsync_directory(parent_fd)
                if receipt is not None and backup_name is not None:
                    with suppress(FileNotFoundError):
                        os.unlink(backup_name, dir_fd=receipt.parent_fd)
    return result


def _rebind_backup_name(name: str, ledger: Mapping[str, Any], new_receipt: bytes) -> str:
    # Include the full ledger, even fields omitted from the compatibility digest.
    digest = sha256(json.dumps(ledger, sort_keys=True).encode("utf-8"))
    digest.update(b"\0")
    digest.update(new_receipt)
    # Covered by the same private ignore pattern as the random receipt stages.
    return f".{name}.rebind-{digest.hexdigest()}.tmp"


def _recover_host_receipt_rebind(
    pinned: _PinnedRoot,
    ledger: Mapping[str, Any],
    receipt: _PinnedHostReceipt,
) -> _PinnedHostReceipt:
    """Under the writer lock, consume the backup for this interrupted rebind."""
    if host_receipt_matches(ledger, receipt.payload):
        return receipt
    parent_fd = receipt.parent_fd
    backup = _rebind_backup_name(receipt.name, ledger, receipt.data)
    try:
        data, info = _read_file(parent_fd, backup, limit=_HOST_RECEIPT_MAX_BYTES)
        prior = parse_host_receipt(data)
    except FileNotFoundError:
        return receipt
    except (OSError, _Refused, InvalidHostReceipt) as exc:
        raise SurfacePathRefusalError(f"refusing unusable backup for {HOST_RECEIPT_REL}") from exc
    if info.st_uid != os.geteuid() or info.st_mode & 0o077 or not host_receipt_matches(ledger, prior):
        raise SurfacePathRefusalError(f"refusing unbound or non-private backup for {HOST_RECEIPT_REL}")

    identity = (info.st_dev, info.st_ino)
    _assert_ledger_identity(pinned)
    receipt.validate(require_dest=True)
    _assert_replaced_destination_identity(parent_fd, receipt.name, receipt.identity, receipt.path)
    _assert_replaced_destination_identity(parent_fd, backup, identity, receipt.path.with_name(backup))
    os.replace(backup, receipt.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
    receipt.validate(require_dest=True)
    _assert_replaced_destination_identity(parent_fd, receipt.name, identity, receipt.path)
    _fsync_directory(parent_fd)
    return replace(receipt, data=data, identity=identity, payload=prior)


@contextmanager
def _stage_ledger_bytes(
    parent_fd: int,
    name: str,
    data: bytes,
    *,
    recoverable_as: str | None = None,
) -> Iterator[tuple[str, tuple[int, int]]]:
    tmp_name = f".{name}.{uuid.uuid4().hex}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    fd = os.open(tmp_name, flags, 0o600, dir_fd=parent_fd)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(data)
            out.flush()
            os.fsync(out.fileno())
            staged = os.fstat(out.fileno())
        if recoverable_as is not None:
            os.replace(tmp_name, recoverable_as, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            _fsync_directory(parent_fd)
        # The rebind owns a named backup after promotion. Stage cleanup
        # only removes the temporary name.
        yield recoverable_as or tmp_name, (staged.st_dev, staged.st_ino)
    finally:
        try:
            os.unlink(tmp_name, dir_fd=parent_fd)
        except FileNotFoundError:
            pass


@contextmanager
def _rebind_host_receipt(
    pinned: _PinnedRoot,
    receipt: _PinnedHostReceipt | None,
    tracked: Mapping[str, Any],
    host: Mapping[str, Any],
    *,
    previous: Mapping[str, Any] | None,
    staged_ledger_identity: tuple[int, int] | None,
) -> Iterator[str | None]:
    # This writer changes MCP policy only. Carry forward host facts even
    # when an earlier Git update already changed the tracked declarations.
    prior = receipt.payload if receipt is not None and previous is not None else {}
    if not prior and not host:
        yield None
        return
    rebound = {key: value for key, value in prior.items() if key != "declaration_digest"}
    rebound.update(build_host_receipt(tracked, {**prior.get("facts", {}), **host}))
    if rebound == prior:
        yield None
        return

    data = json.dumps(rebound, ensure_ascii=False, separators=(",", ":")).encode("utf-8", "backslashreplace")
    if len(data) > _HOST_RECEIPT_MAX_BYTES:
        raise SurfacePathRefusalError(f"refusing oversized host receipt {HOST_RECEIPT_REL}")
    _ignore_pinned_host_receipt(pinned)
    if receipt is None:
        parent = _pin_contained_parent(pinned, HOST_RECEIPT_REL.as_posix(), create=False)
    else:
        parent = nullcontext((receipt.parent_fd, receipt.name, receipt.path, receipt.validate))

    # Keep the backup discoverable until the ledger commit or receipt
    # restoration. The caller retires it after syncing the ledger directory.
    prior_ledger_identity = pinned.ledger_identity
    backup_name = None
    if receipt is not None and previous is not None and tracked != previous and host_receipt_matches(previous, prior):
        backup_name = _rebind_backup_name(receipt.name, previous, data)
    with parent as (parent_fd, name, path, validate):
        backup = (
            _stage_ledger_bytes(parent_fd, name, receipt.data, recoverable_as=backup_name)
            if receipt is not None
            else nullcontext()
        )
        with _stage_ledger_bytes(parent_fd, name, data) as (staged, identity), backup as prior_stage:
            validate(require_dest=receipt is not None)
            if receipt is not None:
                _assert_replaced_destination_identity(parent_fd, name, receipt.identity, path)
            os.replace(staged, name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            try:
                validate(require_dest=True)
                _assert_replaced_destination_identity(parent_fd, name, identity, path)
                _fsync_directory(parent_fd)
                yield backup_name
            except BaseException:
                # The ledger rename can land before os.replace returns. Probe
                # under the writer lock before changing either receipt name.
                try:
                    _assert_final_pinned_root(pinned)
                    ledger_identity = _stat_ledger_identity(pinned)
                except (OSError, SurfacePathRefusalError):
                    pass  # Keep the live receipt and its named backup.
                else:
                    if ledger_identity == prior_ledger_identity:
                        validate(require_dest=True)
                        _assert_replaced_destination_identity(parent_fd, name, identity, path)
                        if prior_stage is None:
                            os.unlink(name, dir_fd=parent_fd)
                        else:
                            _assert_replaced_destination_identity(
                                parent_fd, prior_stage[0], prior_stage[1], path.with_name(prior_stage[0]),
                            )
                            os.replace(prior_stage[0], name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
                        _fsync_directory(parent_fd)
                    elif ledger_identity == staged_ledger_identity:
                        pinned.ledger_identity = ledger_identity
                        # The staged ledger and receipt were built from the same
                        # declarations. Sync the commit before retiring the backup.
                        with suppress(OSError, SurfacePathRefusalError):
                            _fsync_directory(pinned.fd)
                            if backup_name is not None and prior_stage is not None:
                                validate(require_dest=True)
                                _assert_replaced_destination_identity(parent_fd, name, identity, path)
                                _assert_replaced_destination_identity(
                                    parent_fd, backup_name, prior_stage[1], path.with_name(backup_name),
                                )
                                os.unlink(backup_name, dir_fd=parent_fd)
                                _fsync_directory(parent_fd)
                raise


def _ignore_pinned_host_receipt(pinned: _PinnedRoot) -> None:
    ignore = HOST_RECEIPT_REL.with_name(".gitignore").as_posix()
    with _pin_contained_parent(pinned, ignore, create=True) as (parent_fd, name, path, validate):
        try:
            data, _info = _read_file(parent_fd, name, limit=_HOST_RECEIPT_MAX_BYTES)
            existing = data.decode("utf-8")
        except FileNotFoundError:
            existing = ""
        except (OSError, UnicodeDecodeError, _Refused) as exc:
            raise SurfacePathRefusalError(f"refusing host receipt ignore file {ignore}: {exc}") from exc
        updated = host_receipt_gitignore(existing)
        if updated != existing:
            with _stage_ledger_bytes(parent_fd, name, updated.encode("utf-8")) as (staged, identity):
                validate()
                os.replace(staged, name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
                _assert_replaced_destination_identity(parent_fd, name, identity, path)
                _fsync_directory(parent_fd)
