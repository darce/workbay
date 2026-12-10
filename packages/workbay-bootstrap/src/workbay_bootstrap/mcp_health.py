"""Live stdio MCP lifecycle verification for installed workspaces.

Answers "do the managed MCP servers of ``target`` actually boot and register
tools?". internal Stage 2C wires it into the lifecycle:
``install.install(verify_mcp=...)``, ``mcp_sync.sync_mcp_configs(verify_mcp=...)``,
``adopt.adopt_worktree(verify_mcp=...)`` and ``subcommands.doctor`` (on by default
on the CLI ``doctor`` path), each with an explicit ``timeout_s`` of at least
60s (CAL-02). It owns *policy* only:

* **No protocol or process code here (DATA-14).** Every handshake is delegated
  to :func:`workbay_bootstrap.mcp_boot_probe.probe_launch`, and the shim
  ``--check`` classification fallback to
  :func:`workbay_bootstrap.mcp_boot_probe.run_bounded` — the single stdio-MCP
  authority with bounded I/O and process-group teardown.
* **No third server registry (DATA-14 / CAL-02).** Required vs optional server
  ids and their pinned launch specs come from :mod:`workbay_bootstrap._mcp_pins`
  (``DEFAULT_MCP_SERVERS`` / ``OPTIONAL_MCP_SERVERS``); shim recognition and
  launch-form classification come from :mod:`workbay_bootstrap.install`
  (``_launch_shim_server_id`` / ``_mcp_launch_form``); the recorded per-server
  wiring is the manifest's ``mcp_server_specs`` snapshot.
* **Manifest-gated plan (CAL-02).** With a readable manifest only *declared*
  servers are verified (an explicit ``mcp_servers: []`` verifies nothing; an
  opt-in optional server is probed only when declared). A readable manifest
  with *no* ``mcp_servers`` key (legacy / ``{}``) falls back to its recorded
  ``mcp_server_specs`` names, else the pinned core pair — it never passes
  vacuously. A linked worktree without its own manifest inherits the ledger
  of its *materialized* (or ``source_kind: package``) primary overlay; with no
  manifest anywhere the pinned core pair is checked.
* **Shim containment (SECD-05).** The workspace launch shim
  ``scripts/hooks/mcp_launch.py`` is executed only after its real path is
  proven to be a regular file inside an explicit trust root: the target itself;
  for a linked worktree of a *materialized* primary overlay, that primary's
  ``.workbay/remote`` clone (and in-tree payload); a self-host payload that
  resolves inside the target itself (a worktree payload linked into the
  primary never widens trust to the whole primary); and the installed
  workbay-system package payload (located from the interpreter's own package,
  never from ``target``). No target-controlled symlink can widen the set.
* **Fail-closed manifest (CAL-02).** ``.workbay-bootstrap.json`` is read with
  no symlink following and a size cap; the report carries an explicit
  ``manifest_status`` (``ok | absent | unreadable | invalid``). Only ``ok`` and
  ``absent`` (fresh pre-manifest check of the default core pair) can pass.
* **Single-pass, actionable reasons (OBS-08 / RES-02).** A healthy server costs
  one spawn: the launch probe gets the caller's whole ``timeout_s`` (cold
  native qualification included). Only a launch that *exited non-zero with a
  handshake_error* is reclassified as ``resolve_error`` / ``unknown_server``,
  from the shim's ``mcp_launch:`` stderr or — when that is silent — a
  ``--check`` fallback bounded by the remaining budget. A timeout is always
  ``timeout``. Results carry structured ``returncode`` / ``stderr_tail``.
* **Calibrated timeouts (RES-02).** ``0 < timeout_s <= MAX_VERIFY_TIMEOUT_S``;
  anything else (including ``nan`` / ``inf``) fails closed ``invalid_timeout``.

Third-party (non-managed) servers declared in the manifest are never launched
here, and a recorded non-shim spec is launched only in a recognized install
launch form with a cwd inside the target: a ``direct`` console whose real path
lies inside the target or a uv tool directory (resolved by
:mod:`workbay_bootstrap.runtime_interp`, honouring ``UV_TOOL_DIR`` /
``UV_TOOL_BIN_DIR`` / ``XDG_*`` / ``uv tool dir``), a ``uv run`` launcher whose
``--project`` resolves inside a shim trust root, that runs the server's
expected console script and whose pre-command options are exactly the install
allowlist (``--no-sync`` / ``--no-sources`` / one ``--project <dir>``, optional
``--`` separator — anything else is refused, never enumerated), or a ``uvx``
pin. A ``launcher`` spec whose recorded ``env`` carries an
interpreter/environment-redirecting key (``UV_*`` / ``PYTHON*`` /
``VIRTUAL_ENV`` / ``PATH``) is refused the same way. Verifying arbitrary
commands is outside this gate's authority: such a spec is reported
``unsupported_launch_form`` — *unverifiable*, not a failed boot (see
:data:`UNVERIFIABLE_REASONS`).
"""

from __future__ import annotations

import json
import math
import os
import shutil
import stat
import sys
import time
from collections.abc import Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from workbay_bootstrap import runtime_interp, worktree
from workbay_bootstrap._mcp_pins import DEFAULT_MCP_SERVERS, OPTIONAL_MCP_SERVERS
from workbay_bootstrap.install import (
    _LOCAL_MCP_SERVERS,
    _MCP_LAUNCH_SHIM,
    _MCP_SERVER_SPECS_KEY,
    CLONE_SUBDIR,
    MANIFEST_NAME_PRECEDENCE,
    WORKBAY_SYSTEM_PAYLOAD_SUBDIR,
    _launch_shim_server_id,
    _manifest_source_kind,
    _mcp_launch_form,
    _package_source_root,
    self_host_payload_root,
)
from workbay_bootstrap.mcp_boot_probe import LaunchSpec, probe_launch, run_bounded

DEFAULT_VERIFY_TIMEOUT_S = 30.0
MAX_VERIFY_TIMEOUT_S = 120.0
#: Oversized manifests are refused rather than parsed.
MAX_MANIFEST_BYTES = 4 * 1024 * 1024
#: Bounded stderr tail kept on each result (the probe keeps up to 4 KiB).
STDERR_TAIL_CHARS = 2000

#: Required core pair, straight from the pinned registry.
REQUIRED_CORE_SERVERS: tuple[str, ...] = tuple(DEFAULT_MCP_SERVERS)
OPTIONAL_SERVERS: tuple[str, ...] = tuple(OPTIONAL_MCP_SERVERS)

MANIFEST_STATUSES = ("ok", "absent", "unreadable", "invalid")
_PASSING_MANIFEST_STATUSES = frozenset({"ok", "absent"})
#: Result reasons meaning "this gate cannot verify the recorded spec" (an
#: operator-customized command outside the managed shim / direct / uv-run
#: allowlist) rather than "the server failed to boot". Callers that run by
#: default (``doctor``) treat these as advisory (CAL-02 / API-09); explicit
#: opt-in gates still fail closed on them through :attr:`ok`.
UNVERIFIABLE_REASONS = frozenset({"unsupported_launch_form"})
#: Non-shim recorded launch forms (``install._mcp_launch_form``) this gate
#: will execute; ``custom`` commands are unverifiable here.
_VERIFIABLE_LAUNCH_FORMS = frozenset({"direct", "launcher"})
#: Head-only safety bound on ``detail``. The probe already bounds the stderr
#: portion it embeds, so this never cuts the leading reason / ``returncode=``.
_DETAIL_CAP = 6000


@dataclass(frozen=True)
class McpServerHealthResult:
    """Live verification outcome for one MCP server.

    ``reason`` is ``ok`` or one of: ``timeout``, ``no_tools``, ``spawn_error``,
    ``handshake_error``, ``probe_error`` (from the probe), ``shim_missing``,
    ``symlink_escape``, ``discovery_error``, ``resolve_error``,
    ``unknown_server``, ``invalid_spec``, ``unsupported_launch_form``,
    ``invalid_timeout``. ``returncode`` / ``stderr_tail`` are the launched
    process's structured diagnostics (``None`` / ``""`` when nothing ran).
    """

    server_id: str
    ok: bool
    reason: str
    optional: bool = False
    launch_form: str = ""
    tool_count: int = 0
    elapsed_s: float = 0.0
    detail: str = ""
    returncode: int | None = None
    stderr_tail: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "server_id": self.server_id,
            "ok": self.ok,
            "reason": self.reason,
            "optional": self.optional,
            "launch_form": self.launch_form,
            "tool_count": self.tool_count,
            "elapsed_s": round(self.elapsed_s, 3),
            "detail": self.detail,
            "returncode": self.returncode,
            "stderr_tail": self.stderr_tail,
        }


@dataclass(frozen=True)
class McpLifecycleVerificationReport:
    """Aggregate verification of a workspace's managed MCP servers.

    ``ok`` requires a passing ``manifest_status`` (``ok`` or ``absent``) and
    every non-optional server healthy; optional-server failures are advisory
    (``optional_warnings``) unless the caller asked to require them. A readable
    manifest that declares no managed server (``mcp_servers: []``) passes with
    nothing verified; otherwise an empty result set never passes vacuously.
    ``manifest_source`` is ``target`` or ``primary`` (inherited from the
    materialized primary overlay of a linked worktree), ``""`` when absent.
    """

    target: str
    manifest_status: str
    results: tuple[McpServerHealthResult, ...] = field(default_factory=tuple)
    manifest_detail: str = ""
    manifest_source: str = ""

    @property
    def failed_server_ids(self) -> tuple[str, ...]:
        return tuple(r.server_id for r in self.results if not r.ok and not r.optional)

    @property
    def unverifiable_server_ids(self) -> tuple[str, ...]:
        """Servers whose recorded spec this gate cannot verify (not a failed boot)."""
        return tuple(r.server_id for r in self.results if not r.ok and r.reason in UNVERIFIABLE_REASONS)

    @property
    def hard_failed_server_ids(self) -> tuple[str, ...]:
        """Required servers that really failed (excludes unverifiable specs)."""
        return tuple(
            r.server_id
            for r in self.results
            if not r.ok and not r.optional and r.reason not in UNVERIFIABLE_REASONS
        )

    @property
    def optional_warnings(self) -> tuple[str, ...]:
        return tuple(
            f"{r.server_id}: {r.reason}" + (f" ({r.detail})" if r.detail else "")
            for r in self.results
            if r.optional and not r.ok
        )

    @property
    def ok(self) -> bool:
        return (
            self.manifest_status in _PASSING_MANIFEST_STATUSES
            and (bool(self.results) or self.manifest_status == "ok")
            and not self.failed_server_ids
        )

    def format_diagnostics(self) -> str:
        """Operator-facing multi-line summary: verdict, manifest, failing servers.

        The leading line always names the verdict and ``manifest_status``;
        each failed server follows with its reason and bounded detail
        (OBS-08: a failure is never reported without its cause).
        """
        if self.ok:
            verdict = "ok"
        elif (
            self.manifest_status in _PASSING_MANIFEST_STATUSES
            and self.unverifiable_server_ids
            and not self.hard_failed_server_ids
        ):
            verdict = "UNVERIFIABLE"
        else:
            verdict = "FAILED"
        source = f", source={self.manifest_source}" if self.manifest_source else ""
        lines = [f"MCP server verification {verdict} (manifest_status={self.manifest_status}{source})"]
        if self.manifest_status not in _PASSING_MANIFEST_STATUSES or (not self.results and not self.ok):
            lines.append(f"  manifest: {self.manifest_detail or 'no servers verified'}")
        for r in self.results:
            if r.ok:
                continue
            tag = " [optional]" if r.optional else ""
            if r.reason in UNVERIFIABLE_REASONS:
                tag += " [unverifiable]"
            lines.append(f"  - {r.server_id}{tag}: {r.reason}" + (f" — {r.detail}" if r.detail else ""))
        return "\n".join(lines)

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "target": self.target,
            "manifest_status": self.manifest_status,
            "manifest_source": self.manifest_source,
            "manifest_detail": self.manifest_detail,
            "failed_server_ids": list(self.failed_server_ids),
            "unverifiable_server_ids": list(self.unverifiable_server_ids),
            "optional_warnings": list(self.optional_warnings),
            "servers": [r.as_dict() for r in self.results],
        }


# --- timeout calibration ------------------------------------------------------


def validate_timeout(timeout_s: object) -> str | None:
    """Return an error message unless ``0 < timeout_s <= MAX_VERIFY_TIMEOUT_S``."""
    if isinstance(timeout_s, bool) or not isinstance(timeout_s, (int, float)):
        return f"timeout_s must be a number, got {type(timeout_s).__name__}"
    if not math.isfinite(timeout_s) or not 0 < timeout_s <= MAX_VERIFY_TIMEOUT_S:
        return f"timeout_s must satisfy 0 < timeout_s <= {MAX_VERIFY_TIMEOUT_S}, got {timeout_s!r}"
    return None


# --- linked-worktree discovery ------------------------------------------------


def _materialized_primary(target: Path) -> tuple[Path | None, str]:
    """``(resolved primary overlay root, discovery note)`` for a linked worktree.

    The root is returned only when ``target`` is a git *linked* worktree whose
    primary overlay is **materialized** (marker + ``.workbay/remote`` clone): a
    stray, unmaterialized ancestor marker (e.g. ``~/.workbay-bootstrap.json``)
    never qualifies. Expected negatives (plain directory, primary or un-adopted
    repo) return ``(None, "")``; an unexpected discovery failure returns
    ``(None, <note>)`` so callers fail closed *and* say why (OBS-08).
    """
    try:
        if not worktree.is_linked_worktree(target):
            return None, ""
        primary = worktree.primary_overlay_root(target)
        if not (worktree.overlay_is_materialized(primary) or _is_package_source_primary(primary)):
            return None, ""
        return primary.resolve(), ""
    except worktree.OverlayMarkerNotFoundError:
        return None, ""
    except worktree.NotAGitRepositoryError as exc:
        if os.path.lexists(target / ".git"):
            # The target claims to be a checkout, yet git could not say so.
            return None, f"linked-worktree discovery failed: {exc}"
        return None, ""
    except Exception as exc:  # noqa: BLE001 -- surfaced as a note, never widens trust
        return None, f"linked-worktree discovery failed: {type(exc).__name__}: {exc}"


def _is_package_source_primary(primary: Path) -> bool:
    """A ``source_kind: package`` primary (adopt.py's package branch).

    Such a primary has no ``.workbay/remote`` clone: its overlay comes from the
    installed workbay-system package, so it qualifies only while that payload
    is present. :func:`_trust_roots` still probes ``<primary>/.workbay/remote``
    and the in-tree payload (each only if it exists and resolves inside the
    primary — normally absent here); the installed package payload is trusted
    independently of any primary.
    """
    if _manifest_source_kind(primary) != "package":
        return False
    try:
        return _package_source_root(None).is_dir()
    except (OSError, ImportError, ValueError):
        return False


# --- shim containment ---------------------------------------------------------


def _contained_dir(path: Path, bounds: tuple[Path, ...]) -> Path | None:
    """``path``'s real directory when it lies inside one of ``bounds``."""
    try:
        real = path.resolve(strict=True)
    except (OSError, RuntimeError):
        return None
    if not real.is_dir() or not any(real.is_relative_to(b) for b in bounds):
        return None
    return real


def _trust_roots(target: Path) -> tuple[tuple[Path, ...], str]:
    """Trust roots for ``target``'s shim plus any discovery note (SECD-05)."""
    root_dir = target.resolve()
    roots: list[Path] = [root_dir]
    primary, note = _materialized_primary(target)
    if primary is not None:
        for sub in (Path(*CLONE_SUBDIR), Path(WORKBAY_SYSTEM_PAYLOAD_SUBDIR)):
            contained = _contained_dir(primary / sub, (primary,))
            if contained is not None:
                roots.append(contained)
    # Self-host payload: only when it really lives in-tree. Bounded by the
    # target alone, so neither an out-of-tree ``packages`` / ``payload``
    # symlink nor a worktree payload linked into ``<primary>`` can widen
    # trust beyond the primary's explicit clone/payload roots above.
    try:
        payload = self_host_payload_root(target)
    except OSError:
        payload = None
    if payload is not None:
        contained = _contained_dir(payload, (root_dir,))
        if contained is not None:
            roots.append(contained)
    # Package-source adoption: the installed workbay_system payload, located
    # from the interpreter's own package — never from a path inside target.
    try:
        package_payload: Path | None = _package_source_root(None)
    except (OSError, ImportError, ValueError):
        package_payload = None
    if package_payload is not None and package_payload.is_dir():
        roots.append(package_payload)
    unique: list[Path] = []
    for root in roots:
        if root not in unique:
            unique.append(root)
    return tuple(unique), note


def mcp_shim_trust_roots(target: Path) -> tuple[Path, ...]:
    """Explicit (resolved) roots the workspace launch shim may resolve into.

    1. ``target`` itself;
    2. for a linked worktree of a *materialized* primary overlay: that
       primary's ``.workbay/remote`` clone and its in-tree payload (each only
       if it resolves inside the primary);
    3. the self-host payload, only if it resolves inside (1) — the target
       alone (a worktree payload linked into the primary never widens trust);
    4. the installed workbay-system package payload.

    Discovery failures only *narrow* the set (fail closed).
    """
    return _trust_roots(Path(target))[0]


def _resolve_shim(
    target: Path, *, trust_roots_info: tuple[tuple[Path, ...], str] | None = None
) -> tuple[Path | None, str, str]:
    """``(real_path | None, status, detail)``; see :func:`resolve_workspace_mcp_shim`.

    ``trust_roots_info`` is a precomputed :func:`_trust_roots` result; a
    report-level caller passes it so discovery runs once per report (CAL-02).
    """
    target = Path(target)
    shim = target.joinpath(*_MCP_LAUNCH_SHIM.split("/"))
    if not os.path.lexists(shim):
        return None, "shim_missing", f"{_MCP_LAUNCH_SHIM} absent under {target}"
    try:
        real = shim.resolve(strict=True)
    except (OSError, RuntimeError):
        return None, "shim_missing", f"{_MCP_LAUNCH_SHIM} under {target} is dangling"
    roots, note = trust_roots_info if trust_roots_info is not None else _trust_roots(target)
    if not any(real.is_relative_to(root) for root in roots):
        detail = f"{_MCP_LAUNCH_SHIM} under {target} resolves to {real}, outside every trust root"
        if note:
            return None, "discovery_error", f"{detail}; {note}"
        return None, "symlink_escape", detail
    try:
        if not stat.S_ISREG(os.stat(real).st_mode):
            return None, "shim_missing", f"{real} is not a regular file"
    except OSError as exc:
        return None, "shim_missing", f"{real}: {exc.strerror or exc}"
    return real, "ok", ""


def resolve_workspace_mcp_shim(target: Path) -> tuple[Path | None, str]:
    """Resolve ``<target>/scripts/hooks/mcp_launch.py`` inside the trust roots.

    Returns ``(real_path, "ok")`` when the shim's real path is an existing
    regular file strictly inside one of :func:`mcp_shim_trust_roots`;
    ``(None, "shim_missing")`` when it is absent, dangling or not a regular
    file; ``(None, "symlink_escape")`` when it resolves outside every root; and
    ``(None, "discovery_error")`` when it resolves outside every root *and*
    linked-worktree discovery failed (fail closed, but not mislabelled).
    """
    shim, status, _detail = _resolve_shim(target)
    return shim, status


# --- manifest -----------------------------------------------------------------


@dataclass(frozen=True)
class _ManifestView:
    status: str
    detail: str = ""
    declared: tuple[str, ...] = ()
    specs: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    source: str = ""
    #: The ledger carried no ``mcp_servers`` key: ``declared`` is a fallback,
    #: and a plan with no required server is topped up with the core pair.
    implicit: bool = False


def _read_manifest_file(root: Path) -> _ManifestView:
    """Fail-closed read of the bootstrap manifest at ``root`` (CAL-02)."""
    path: Path | None = None
    for name in MANIFEST_NAME_PRECEDENCE:
        candidate = Path(root) / name
        if os.path.lexists(candidate):
            path = candidate
            break
    if path is None:
        return _ManifestView("absent", "no bootstrap manifest")
    if path.is_symlink():
        return _ManifestView("invalid", f"{path.name} is a symlink (refused)")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    flags |= getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        return _ManifestView("unreadable", f"{path.name}: {exc.strerror or exc}")
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            return _ManifestView("invalid", f"{path.name} is not a regular file")
        if info.st_size > MAX_MANIFEST_BYTES:
            return _ManifestView("invalid", f"{path.name} exceeds {MAX_MANIFEST_BYTES} bytes")
        chunks: list[bytes] = []
        size = 0
        while size <= MAX_MANIFEST_BYTES:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            chunks.append(chunk)
            size += len(chunk)
    except OSError as exc:
        return _ManifestView("unreadable", f"{path.name}: {exc.strerror or exc}")
    finally:
        os.close(fd)
    if size > MAX_MANIFEST_BYTES:
        return _ManifestView("invalid", f"{path.name} exceeds {MAX_MANIFEST_BYTES} bytes")
    try:
        payload = json.loads(b"".join(chunks))
    except (ValueError, RecursionError) as exc:
        return _ManifestView("invalid", _head_cap(f"{path.name} is not valid JSON: {exc}"))
    if not isinstance(payload, dict):
        return _ManifestView("invalid", f"{path.name} top level is not an object")
    declared = payload.get("mcp_servers")
    if "mcp_servers" in payload and (
        not isinstance(declared, list) or not all(isinstance(s, str) for s in declared)
    ):
        # ``"mcp_servers": null`` is malformed, not "no declaration" (CAL-02).
        return _ManifestView("invalid", "mcp_servers must be a list of strings")
    specs = payload.get(_MCP_SERVER_SPECS_KEY, {})
    if not isinstance(specs, dict) or not all(
        isinstance(k, str) and isinstance(v, dict) for k, v in specs.items()
    ):
        return _ManifestView("invalid", f"{_MCP_SERVER_SPECS_KEY} must map server ids to objects")
    if "mcp_servers" not in payload:
        # Legacy / bare ledger: no declaration is not an opt-out. Verify the
        # recorded spec names, else the pinned core pair (never vacuous).
        fallback = tuple(specs) or REQUIRED_CORE_SERVERS
        origin = _MCP_SERVER_SPECS_KEY if specs else "pinned core pair"
        return _ManifestView(
            "ok", f"{path.name} (no mcp_servers key; verifying {origin})", fallback, specs, implicit=True
        )
    return _ManifestView("ok", path.name, tuple(declared), specs)


def _read_manifest(target: Path) -> _ManifestView:
    """The ledger governing ``target``: its own, else its materialized primary's.

    A linked worktree carries no gitignored ledger of its own until adopted, so
    when ``target`` has none the materialized primary overlay's manifest (read
    with the same no-follow / regular-file / size-cap guards) supplies the
    declared servers and recorded entrypoints. ``absent`` remains only when
    neither exists.
    """
    view = _read_manifest_file(target)
    if view.status != "absent":
        return replace(view, source="target")
    primary, note = _materialized_primary(target)
    if primary is None:
        return replace(view, detail=f"{view.detail}; {note}") if note else view
    inherited = _read_manifest_file(primary)
    if inherited.status == "absent":
        return view
    return replace(
        inherited,
        source="primary",
        detail=f"inherited from materialized primary overlay {primary}: {inherited.detail}",
    )


# --- per-server verification --------------------------------------------------


def _pinned_spec(server_id: str) -> Mapping[str, Any] | None:
    return DEFAULT_MCP_SERVERS.get(server_id) or OPTIONAL_MCP_SERVERS.get(server_id)


def _string_env(spec: Mapping[str, Any]) -> dict[str, str] | None:
    env = spec.get("env")
    if not isinstance(env, Mapping):
        return None
    # Redacted (None) or structured values are never forwarded.
    clean = {k: v for k, v in env.items() if isinstance(k, str) and isinstance(v, str)}
    return clean or None


def _head_cap(text: str, limit: int = _DETAIL_CAP) -> str:
    """Bound ``text`` from the *end* so its leading reason always survives."""
    return text if len(text) <= limit else text[:limit] + "…"


def _shim_failure_reason(stderr: str) -> str:
    return "unknown_server" if "unknown MCP server id" in stderr else "resolve_error"


def _contained_cwd(target: Path, cwd: object) -> tuple[Path | None, str]:
    """Recorded ``cwd`` resolved inside ``target`` (SECD-05), else an error."""
    if cwd is None or cwd == "":
        return target, ""
    if not isinstance(cwd, str):
        return None, f"launch spec cwd is not a string ({type(cwd).__name__})"
    root = target.resolve()
    try:
        run_dir = (target / cwd).resolve()
    except (OSError, RuntimeError) as exc:
        return None, f"launch spec cwd {cwd!r} cannot be resolved: {exc}"
    if not run_dir.is_relative_to(root):
        return None, f"launch spec cwd {cwd!r} escapes {root}"
    return run_dir, ""


#: The only ``uv run`` pre-command flags ``install`` emits (``uv run --no-sync
#: --project <dir> --no-sources <console> ...``). Pre-command parsing is a
#: positive allowlist (SECD-05): every other option — clustered/attached short
#: options (``-qp<py>``, ``-w<pkg>``), index/source options, ``--active``,
#: ``--no-project``, ``--directory`` … — is ``unsupported_launch_form``.
_UV_RUN_ALLOWED_FLAGS = frozenset({"--no-sync", "--no-sources"})
#: Recorded launcher ``env`` keys that redirect uv's project environment, the
#: interpreter or console lookup (compared case-insensitively).
_LAUNCHER_ENV_REDIRECT_PREFIXES = ("UV_", "PYTHON")
_LAUNCHER_ENV_REDIRECT_KEYS = frozenset({"VIRTUAL_ENV", "PATH"})
_EXPECTED_CONSOLE: dict[str, str] = {server_id: console for server_id, _project, console in _LOCAL_MCP_SERVERS}


def _uv_tool_bounds() -> tuple[Path, ...]:
    """Real uv tool roots a ``direct`` console may resolve into (REF-45 / DATA-14).

    Delegates to the single authority, :mod:`workbay_bootstrap.runtime_interp`
    (``_uv_tool_bin_dirs`` / ``_uv_tool_dirs``), so ``UV_TOOL_BIN_DIR``,
    ``UV_TOOL_DIR``, ``XDG_BIN_HOME``, ``XDG_DATA_HOME`` and ``uv tool dir``
    are honoured exactly as the runtime-interpreter probe honours them. Only
    existing directories count; each is bounded by its real path.
    """
    dirs: list[Path] = []
    for candidate in (*runtime_interp._uv_tool_bin_dirs(), *runtime_interp._uv_tool_dirs()):
        try:
            real = Path(candidate).resolve(strict=True)
        except (OSError, RuntimeError):
            continue
        if real.is_dir() and real not in dirs:
            dirs.append(real)
    return tuple(dirs)


class _UvRunUnsupported(ValueError):
    """A ``uv run`` argv carries a pre-command token outside the install allowlist."""

    def __init__(self, option: str, token: str) -> None:
        super().__init__(option)
        self.option = option
        self.token = token


def _uv_run_option_name(token: str) -> str:
    """Display name of an out-of-form ``uv run`` option token.

    ``--opt=val`` -> ``--opt``; an attached/clustered short token (``-p<py>``,
    ``-qp<py>``, ``-w<pkg>``) -> its leading flag (``-p`` / ``-q`` / ``-w``).
    """
    if token.startswith("--"):
        return token.split("=", 1)[0]
    if token.startswith("-") and len(token) > 2:
        return token[:2]
    return token


def _parse_uv_run(args: list[str]) -> tuple[str | None, str | None]:
    """``(--project value, first positional command)`` of a ``uv run`` argv.

    Pre-command tokens are a strict positive allowlist matching what
    ``install`` emits: ``--no-sync``, ``--no-sources``, at most one non-empty
    ``--project <dir>`` / ``--project=<dir>`` and an optional ``--`` right
    before the console. Any other token before the command raises
    :class:`_UvRunUnsupported`, so a caller never resolves ``--project`` for a
    spec whose project/environment/interpreter/index could be redirected.
    """
    project: str | None = None
    index = 1  # args[0] == "run"
    while index < len(args):
        arg = args[index]
        if arg == "--":
            return project, args[index + 1] if index + 1 < len(args) else None
        if arg in _UV_RUN_ALLOWED_FLAGS:
            index += 1
            continue
        if arg == "--project" or arg.startswith("--project="):
            if arg == "--project":
                value = args[index + 1] if index + 1 < len(args) else ""
                index += 2
            else:
                value = arg.split("=", 1)[1]
                index += 1
            if project is not None or not value or value.startswith("-"):
                raise _UvRunUnsupported("--project", arg)
            project = value
            continue
        if not arg.startswith("-"):
            return project, arg
        raise _UvRunUnsupported(_uv_run_option_name(arg), arg)
    return project, None


def _launcher_env_problem(env: Mapping[str, str] | None) -> str | None:
    """Detail naming a recorded launcher ``env`` key that redirects uv/Python.

    ``UV_*`` / ``PYTHON*`` / ``VIRTUAL_ENV`` / ``PATH`` (case-insensitive) can
    re-point ``uv run`` / ``uvx`` at another project environment, interpreter
    or console regardless of the argv (SECD-05); ordinary keys such as
    ``WORKBAY_HARNESS`` pass. Returns ``None`` when every key is benign.
    """
    for key in sorted(env or {}):
        upper = key.upper()
        if upper in _LAUNCHER_ENV_REDIRECT_KEYS or upper.startswith(_LAUNCHER_ENV_REDIRECT_PREFIXES):
            return (
                f"launcher env key {key!r} redirects the uv project/interpreter environment "
                "outside the managed install form"
            )
    return None


def _non_shim_launch_problem(
    target: Path,
    run_dir: Path,
    server_id: str,
    command: str,
    args: list[str],
    form: str,
    trust_roots: tuple[Path, ...] | None = None,
    *,
    uv_tool_bounds: tuple[Path, ...] | None = None,
) -> tuple[str, str] | None:
    """Containment gate for a recorded non-shim launch (SECD-05 / SEC-01).

    ``direct``: the console's real path must lie inside ``target`` or a uv tool
    directory. ``uv run``: the argv must carry a ``--project`` resolving inside
    one of the shim ``trust_roots`` (``target`` itself, or — for an adopted
    linked worktree — the materialized primary's ``.workbay/remote`` clone /
    payload; see :func:`_trust_roots`) and run exactly the server's expected
    console script (``uv run sh -c …`` or an out-of-root project is refused);
    any pre-command token outside the install allowlist (see
    :func:`_parse_uv_run`) is ``unsupported_launch_form``.
    ``uvx`` pins pass through unchanged. Returns ``(reason, detail)`` or ``None``.

    ``uv_tool_bounds`` is a precomputed :func:`_uv_tool_bounds` result (a
    report-level caller resolves it once, outside every server's boot budget);
    ``None`` resolves it here, only for a ``direct`` form.
    """
    root = target.resolve()
    if trust_roots is None:
        trust_roots = _trust_roots(target)[0]
    if form == "direct":
        located = command if os.sep in command or (os.altsep and os.altsep in command) else shutil.which(command)
        if located is None:
            return "spawn_error", f"direct console {command!r} is not on PATH"
        candidate = Path(located)
        if not candidate.is_absolute():
            candidate = run_dir / candidate
        try:
            real = candidate.resolve(strict=True)
        except (OSError, RuntimeError):
            return "spawn_error", f"direct console {command!r} does not exist"
        if uv_tool_bounds is None:
            uv_tool_bounds = _uv_tool_bounds()
        allowed = (root, *uv_tool_bounds)
        if not any(real.is_relative_to(bound) for bound in allowed):
            return "invalid_spec", f"direct console {command!r} resolves to {real}, outside {root} and uv tool dirs"
        return None
    if command == "uv" and args[:1] == ["run"]:
        try:
            project, console = _parse_uv_run(args)
        except _UvRunUnsupported as exc:
            return (
                "unsupported_launch_form",
                f"uv run option {exc.option!r} (token {exc.token!r}) is outside the managed install form "
                "(allowed: --no-sync, --no-sources, one --project <dir>)",
            )
        expected = _EXPECTED_CONSOLE.get(server_id)
        if expected is None or console != expected:
            return (
                "unsupported_launch_form",
                f"uv run launcher must run the {server_id!r} console script {expected!r}, got {console!r}",
            )
        if not project:
            return "invalid_spec", "uv run launcher has no --project inside a trust root"
        try:
            project_dir = (run_dir / project).resolve()
        except (OSError, RuntimeError) as exc:
            return "invalid_spec", f"uv run --project {project!r} cannot be resolved: {exc}"
        if not any(project_dir.is_relative_to(bound) for bound in trust_roots):
            bounds = ", ".join(str(b) for b in trust_roots)
            return "invalid_spec", f"uv run --project {project!r} escapes {root} (trust roots: {bounds})"
    return None


def _shim_check_fallback(
    shim: Path,
    target: Path,
    server_id: str,
    env: Mapping[str, str] | None,
    deadline: float,
    launch_detail: str,
) -> tuple[str, str] | None:
    """Classify a silent shim launch failure with a budget-bounded ``--check``.

    Returns ``(reason, detail)`` overriding ``handshake_error``, or ``None`` to
    keep it (no budget left, ``--check`` unspawnable or passing).
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return None
    check = run_bounded(
        [sys.executable, str(shim), "--check", server_id],
        cwd=str(target),
        timeout_s=remaining,
        env=env,
    )
    if check.spawn_error or check.io_error:
        return None
    if check.timed_out:
        return "timeout", f"shim --check timed out after {remaining:.1f}s; launch probe: {launch_detail}"
    if check.returncode not in (None, 0):
        tail = check.stderr_tail[-STDERR_TAIL_CHARS // 2 :]
        return (
            _shim_failure_reason(check.stderr_tail),
            f"shim --check exited {check.returncode}: {tail}; launch probe: {launch_detail}",
        )
    return None


def verify_mcp_server(
    target: Path,
    server_id: str,
    *,
    spec: Mapping[str, Any] | None = None,
    timeout_s: float = DEFAULT_VERIFY_TIMEOUT_S,
    optional: bool = False,
    shim_resolution: tuple[Path | None, str] | tuple[Path | None, str, str] | None = None,
    shim_resolution_roots: tuple[Path, ...] | None = None,
    uv_tool_bounds: tuple[Path, ...] | None = None,
) -> McpServerHealthResult:
    """Boot ``server_id`` the way ``target``'s harness would and verify tools.

    ``spec`` is the recorded launch wiring (defaults to the pinned spec). A
    managed-shim spec is launched through the *contained* workspace shim; any
    other stdio spec must be a recognized install launch form (``direct``
    console, ``uvx`` / ``uv run`` launcher) with a cwd inside ``target`` and is
    launched exactly as recorded. One spawn on the happy path, under the whole
    ``timeout_s`` budget (one shared monotonic deadline); a non-zero-exit
    ``handshake_error`` through the shim is reclassified from its
    ``mcp_launch:`` stderr or, failing that, a ``--check`` bounded by the
    remaining budget.

    ``shim_resolution`` / ``shim_resolution_roots`` / ``uv_tool_bounds`` are
    report-level precomputations (:func:`verify_installed_mcp_servers` resolves
    each once, before any worker's ``t0``); ``None`` resolves them here.
    """
    target = Path(target)
    t0 = time.monotonic()

    def result(
        reason: str,
        *,
        form: str = "",
        detail: str = "",
        tools: int = 0,
        returncode: int | None = None,
        stderr_tail: str = "",
    ) -> McpServerHealthResult:
        return McpServerHealthResult(
            server_id=server_id,
            ok=reason == "ok",
            reason=reason,
            optional=optional,
            launch_form=form,
            tool_count=tools,
            elapsed_s=time.monotonic() - t0,
            detail=_head_cap(detail),
            returncode=returncode,
            stderr_tail=stderr_tail[-STDERR_TAIL_CHARS:],
        )

    timeout_error = validate_timeout(timeout_s)
    if timeout_error:
        return result("invalid_timeout", detail=timeout_error)
    deadline = t0 + float(timeout_s)
    if spec is None:
        spec = _pinned_spec(server_id)
        if spec is None:
            return result("unknown_server", detail="not a pinned managed MCP server")
    form = _mcp_launch_form(server_id, spec)
    transport = spec.get("type", spec.get("transport", "stdio"))
    if transport != "stdio" or "url" in spec:
        return result("invalid_spec", form=form, detail=f"not a stdio launch spec (type={transport!r})")
    command, args = spec.get("command"), spec.get("args", [])
    if not isinstance(command, str) or not command:
        return result("invalid_spec", form=form, detail="launch spec has no command")
    if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
        return result("invalid_spec", form=form, detail="launch spec args are not all strings (redacted?)")
    env = _string_env(spec)

    shim_id = _launch_shim_server_id(command, args)
    shim: Path | None = None
    if shim_id is not None:
        if shim_id != server_id:
            return result("invalid_spec", form=form, detail=f"shim spec routes to {shim_id!r}")
        shim, status, *rest = shim_resolution or _resolve_shim(target)
        if shim is None:
            note = rest[0] if rest and rest[0] else f"{_MCP_LAUNCH_SHIM} under {target}"
            return result(status, form=form, detail=note)
        launch = LaunchSpec(server_id, sys.executable, [str(shim), server_id], str(target), env)
    else:
        if form not in _VERIFIABLE_LAUNCH_FORMS:
            return result(
                "unsupported_launch_form",
                form=form,
                detail=f"recorded {form!r} launch form is not verifiable (expected direct or launcher)",
            )
        if form == "launcher":
            env_problem = _launcher_env_problem(env)
            if env_problem is not None:
                return result("unsupported_launch_form", form=form, detail=env_problem)
        run_dir, cwd_error = _contained_cwd(target, spec.get("cwd"))
        if run_dir is None:
            return result("invalid_spec", form=form, detail=cwd_error)
        roots = shim_resolution_roots if shim_resolution_roots is not None else _trust_roots(target)[0]
        gate = _non_shim_launch_problem(
            target, run_dir, server_id, command, list(args), form, roots, uv_tool_bounds=uv_tool_bounds
        )
        if gate is not None:
            return result(gate[0], form=form, detail=gate[1])
        launch = LaunchSpec(server_id, command, list(args), str(run_dir), env)

    budget = deadline - time.monotonic()
    if budget <= 0:
        return result("timeout", form=form, detail=f"budget of {timeout_s}s spent before launch")
    probe = probe_launch(launch, deadline_s=budget)
    if probe.registered:
        return result("ok", form=form, tools=probe.tool_count, returncode=probe.returncode)
    reason, detail = probe.reason, probe.detail
    # Only a launch that *exited non-zero* before completing the handshake can
    # be a shim resolution refusal; timeout / no_tools are never overridden.
    # A negative code is the probe's own SIGTERM/SIGKILL teardown, not an exit.
    if shim is not None and reason == "handshake_error" and probe.returncode is not None and probe.returncode > 0:
        if "mcp_launch:" in probe.stderr_tail:
            reason = _shim_failure_reason(probe.stderr_tail)
        else:
            override = _shim_check_fallback(shim, target, server_id, env, deadline, detail)
            if override is not None:
                reason, detail = override
    return result(
        reason,
        form=form,
        detail=detail,
        returncode=probe.returncode,
        stderr_tail=probe.stderr_tail,
    )


def _plan(view: _ManifestView, *, include_optional: bool) -> list[tuple[str, Mapping[str, Any] | None, bool]]:
    """(server_id, recorded spec or None, optional) for every server to verify.

    ``ok`` manifest: only *declared* servers — the declared core servers, any
    declared managed-shim stdio server, and (when ``include_optional``) the
    declared optional pins; ``mcp_servers: []`` plans nothing. ``absent``: the
    pinned core pair only (an undeclared opt-in server is never probed).
    """
    if view.status != "ok":
        return [(name, None, False) for name in REQUIRED_CORE_SERVERS]
    declared = set(view.declared)
    plan: list[tuple[str, Mapping[str, Any] | None, bool]] = [
        (name, view.specs.get(name), False) for name in REQUIRED_CORE_SERVERS if name in declared
    ]
    for name in dict.fromkeys(view.declared):
        recorded = view.specs.get(name)
        if (
            name not in DEFAULT_MCP_SERVERS
            and name not in OPTIONAL_MCP_SERVERS
            and isinstance(recorded, Mapping)
            and _launch_shim_server_id(recorded.get("command"), recorded.get("args")) == name
        ):
            plan.append((name, recorded, False))  # a declared managed-shim stdio server
    if include_optional:
        plan.extend((name, view.specs.get(name), True) for name in OPTIONAL_SERVERS if name in declared)
    return plan


def verify_installed_mcp_servers(
    target: Path,
    *,
    timeout_s: float = DEFAULT_VERIFY_TIMEOUT_S,
    include_optional: bool = True,
    require_optional: bool = False,
) -> McpLifecycleVerificationReport:
    """Verify every managed MCP server of ``target`` concurrently.

    The plan is manifest-gated (see :func:`_plan`); declared optional pins
    (e.g. ``codebase-graph-mcp``) are probed as advisory (``optional=True``)
    unless ``require_optional`` is set. An unreadable / invalid manifest fails
    closed without launching anything.
    """
    target = Path(target)
    view = _read_manifest(target)
    if view.status not in _PASSING_MANIFEST_STATUSES:
        return McpLifecycleVerificationReport(str(target), view.status, (), view.detail, view.source)
    plan = [
        (name, spec, optional and not require_optional)
        for name, spec, optional in _plan(view, include_optional=include_optional or require_optional)
    ]
    if view.implicit and not any(not optional for _name, _spec, optional in plan):
        # An undeclared ledger never passes vacuously (CAL-02 / OBS-08).
        plan[:0] = [(name, view.specs.get(name), False) for name in REQUIRED_CORE_SERVERS]
    if not plan:
        return McpLifecycleVerificationReport(str(target), view.status, (), view.detail, view.source)
    # Report-level discovery runs once, before any worker's t0 (CAL-02 / RES-02):
    # trust roots feed both the shim containment check and the uv-run gate, and
    # ``uv tool dir`` is only consulted when a non-shim ``direct`` spec needs it.
    trust_roots_info = _trust_roots(target)
    roots, _note = trust_roots_info
    shim_resolution = _resolve_shim(target, trust_roots_info=trust_roots_info)
    uv_bounds = _uv_tool_bounds() if any(_needs_uv_tool_bounds(name, spec) for name, spec, _opt in plan) else ()
    with ThreadPoolExecutor(max_workers=len(plan)) as pool:
        futures = [
            pool.submit(
                verify_mcp_server,
                target,
                name,
                spec=spec,
                timeout_s=timeout_s,
                optional=optional,
                shim_resolution=shim_resolution,
                shim_resolution_roots=roots,
                uv_tool_bounds=uv_bounds,
            )
            for name, spec, optional in plan
        ]
        results = tuple(
            _collect(future, name, optional) for future, (name, _spec, optional) in zip(futures, plan, strict=True)
        )
    return McpLifecycleVerificationReport(str(target), view.status, results, view.detail, view.source)


def _needs_uv_tool_bounds(server_id: str, spec: Mapping[str, Any] | None) -> bool:
    """Whether verifying ``server_id`` would consult the uv tool roots.

    True only for a non-shim stdio spec in the ``direct`` launch form (the
    recorded spec, else the pinned one); malformed specs are refused before
    the containment gate and never need them.
    """
    if spec is None:
        spec = _pinned_spec(server_id)
    if not isinstance(spec, Mapping):
        return False
    command, args = spec.get("command"), spec.get("args", [])
    if not isinstance(command, str) or not isinstance(args, list):
        return False
    if _launch_shim_server_id(command, args) is not None:
        return False
    return _mcp_launch_form(server_id, spec) == "direct"


def _collect(future: Future[McpServerHealthResult], server_id: str, optional: bool) -> McpServerHealthResult:
    """One server's result; an unexpected per-server exception stays typed (OBS-08).

    A bug or environment fault while verifying one server never aborts the
    whole report: it becomes a ``probe_error`` result naming the exception.
    """
    try:
        return future.result()
    except Exception as exc:  # noqa: BLE001 -- converted to a typed failing result
        return McpServerHealthResult(
            server_id=server_id,
            ok=False,
            reason="probe_error",
            optional=optional,
            detail=_head_cap(f"verification raised {type(exc).__name__}: {exc}"),
        )
