"""Console entrypoint for ``workbay-bootstrap``."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from collections import Counter
from collections.abc import Iterable
from contextlib import contextmanager, redirect_stdout
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Mapping

from workbay_protocol import REPO_URL
from workbay_protocol.release_store import InvalidHarnessError

from workbay_bootstrap.install import (
    _CODEBASE_GRAPH_FLAG,
    PROFILE_ALL,
    PROFILE_LIFECYCLE,
    PROFILE_MINIMAL,
    BootstrapManifestValidationError,
    _build_local_default_mcp_servers,
    install,
)
from workbay_bootstrap.install_receipt import (
    MAINTENANCE_START_EXAMPLE,
    InstallReceipt,
    TrackedChangeReport,
    snapshot_tracked_files,
)
from workbay_bootstrap.mcp_resolve import resolve_managed_mcp_servers
from workbay_bootstrap.mcp_sync import (
    DEFAULT_SURFACES,
    SUPPORTED_SURFACES,
    SyncReport,
    sync_mcp_configs,
)
from workbay_bootstrap.subcommands import (
    _HOOK_OPT_IN_KWARGS,
    HOOK_PROFILE_CHOICES,
    RepairModeError,
    _ManagedMcpSpecUnavailable,
    apply_hooks,
    doctor,
    doctor_telemetry,
    merge_hook_opt_ins,
    repair,
    status,
    update,
    validate_overrides,
)

if TYPE_CHECKING:
    from workbay_bootstrap.operator_permissions import _PackagedSync, _Snapshot

# implementation note: CLI default flips to ``minimal``. The library
# ``install()`` API keeps ``profile="all"`` for back-compat with
# pre-Plan-0009 callers.
INSTALL_PROFILE_CHOICES: tuple[str, ...] = (
    PROFILE_MINIMAL,
    PROFILE_LIFECYCLE,
    PROFILE_ALL,
)
# internal: flipped from PROFILE_MINIMAL back to PROFILE_ALL so
# a no-argument ``workbay-bootstrap install`` materializes the full
# surface set out of the box. ``--profile minimal`` and
# ``--profile lifecycle`` remain opt-in for lean installs.
INSTALL_PROFILE_DEFAULT: str = PROFILE_ALL


@contextmanager
def _install_output(as_json: bool):
    """Keep both Python and inherited child progress off the JSON stream."""
    if not as_json:
        yield
        return
    sys.stdout.flush()
    saved_stdout = os.dup(1)
    try:
        os.dup2(2, 1)
        with redirect_stdout(sys.stderr):
            yield
    finally:
        sys.stderr.flush()
        os.dup2(saved_stdout, 1)
        os.close(saved_stdout)


def _run_with_tracked_change_report(
    operation: Callable[..., dict[str, Any]], *, as_json: bool, **kwargs: Any
) -> dict[str, Any]:
    target = kwargs["target"].resolve()
    before = snapshot_tracked_files(target)
    with _install_output(as_json):
        manifest = operation(**kwargs)
    after = snapshot_tracked_files(target)
    report = TrackedChangeReport.between(target, before, after)
    receipt = InstallReceipt(tracked_changes=report)
    try:
        receipt.write_tracked_changes(target, manifest)
    except OSError as exc:
        print(f"warning: could not save install receipt: {exc}", file=sys.stderr)
    return manifest


def _print_tracked_change_report(target: Path, manifest: Mapping[str, Any]) -> None:
    report = TrackedChangeReport(**manifest["tracked_changes"])
    lifecycle_recipe = (report.commit_recipe or {}).get("kind") == "lifecycle"
    if lifecycle_recipe or ((target / "Makefile").is_file() and (target / "Makefile.d/lifecycle.mk").is_file()):
        print("For on-main installation maintenance, reuse a registered task if appropriate.")
        if lifecycle_recipe:
            print("Otherwise choose a unique task and objective for the registration recipe below.")
        else:
            print("Otherwise register a unique task and objective from the target repository, as in this example.")
            print(f"  {MAINTENANCE_START_EXAMPLE}")
    report.print_block()


def _collect_mcp_opt_in_flags(args: argparse.Namespace) -> frozenset[str]:
    flags: set[str] = set()
    if getattr(args, "with_codebase_graph", False):
        flags.add(_CODEBASE_GRAPH_FLAG)
    return frozenset(flags)


def _before_advisory_spawn() -> None:
    """Test seam (CON-11): steal the caller-visible root after fd pin, before exec."""


def _skip_optional_mcp_advice(reason: object) -> None:
    print(f"warning: optional MCP availability advice skipped: {reason}", file=sys.stderr)


def _popen_with_dir_fd(orig_popen: Any, extra_fds: tuple[int, ...], child_dir_fd: int) -> Any:
    """Keep ``run_external`` as the only launcher (REF-26) while inheriting fds."""

    def _popen(*args: Any, **kwargs: Any) -> Any:
        inherited = tuple(kwargs.get("pass_fds") or ())
        kwargs["pass_fds"] = tuple(dict.fromkeys((*inherited, *extra_fds)))
        prior = kwargs.get("preexec_fn")

        def _preexec() -> None:
            import os

            os.fchdir(child_dir_fd)
            if prior is not None:
                prior()

        kwargs["preexec_fn"] = _preexec
        return orig_popen(*args, **kwargs)

    return _popen


def _advise_optional_mcp_availability(
    target: Path,
    mcp_servers: Iterable[str] | None,
    *,
    dir_fd: int | None = None,
) -> None:
    """Non-gating: warn when an opted-in optional MCP server is not available.

    Optional servers are materialised unconditionally (render stays a
    deterministic pure function of manifest + flags), so a missing binary only
    surfaces when the harness first launches the server. This advisory brings
    that forward to install/mcp-sync time — the server still fails *fast* at
    launch; the operator just is not surprised by it later.

    The availability check is delegated to the launch shim's ``--check`` mode so
    the concrete binary name lives only in the shim (implementation note §6), never here;
    this CLI reasons purely about neutral server ids. Best-effort: any failure
    to run the probe is swallowed (an advisory must never break an install).
    When ``dir_fd`` is pinned, the shim is opened no-follow from that
    descriptor and launched through the inherited fd (HARM3FIX09R3RV-001).
    Descriptor launch never falls back to a pathname.
    """
    import os
    import subprocess

    from workbay_bootstrap._mcp_pins import OPTIONAL_MCP_SERVERS
    from workbay_bootstrap.external import ExternalCallTimeout, run_external
    from workbay_bootstrap.install import _MCP_LAUNCH_SHIM
    from workbay_bootstrap.mcp_sync import _descriptor_root_path, _open_relative_regular_file

    configured_optional = sorted(set(mcp_servers or {}) & set(OPTIONAL_MCP_SERVERS))
    if not configured_optional:
        return

    script_fd: int | None = None
    spawn_prefix: list[str]
    spawn_cwd: str | None
    extra_fds: tuple[int, ...] = ()
    child_dir_fd: int | None = None

    # After mcp-sync pins the consumer root, post-sync advice must use that
    # descriptor — never re-resolve the caller's raw --target
    # (HARM3FIX06R2RV-001). Install still passes a path and has no pin.
    if dir_fd is not None:
        try:
            # Identity gate only: the derived pathname is never used for I/O.
            _descriptor_root_path(dir_fd)
        except (OSError, ValueError) as exc:
            # OBS-08: the advisory stays non-gating, but a swallowed
            # descriptor failure must still name the reason on stderr.
            _skip_optional_mcp_advice(exc)
            return
        try:
            script_fd = _open_relative_regular_file(dir_fd, _MCP_LAUNCH_SHIM)
        except FileNotFoundError:
            return
        except (OSError, ValueError) as exc:
            _skip_optional_mcp_advice(exc)
            return
        fd_path = f"/dev/fd/{script_fd}"
        if not os.path.exists(fd_path):
            os.close(script_fd)
            _skip_optional_mcp_advice("descriptor launch path unavailable")
            return
        spawn_prefix = [sys.executable, fd_path]
        spawn_cwd = None
        extra_fds = (script_fd, dir_fd)
        child_dir_fd = dir_fd
    else:
        # Normalise the target here so both call sites (install passes a resolved
        # path, mcp-sync passes the raw --target) probe an absolute location — the
        # shim lookup and the subprocess cwd must not depend on the process cwd.
        target = target.resolve()
        shim = target / _MCP_LAUNCH_SHIM
        if not shim.is_file():
            return
        spawn_prefix = [sys.executable, str(shim)]
        spawn_cwd = str(target)

    try:
        for server_id in configured_optional:
            flag = (OPTIONAL_MCP_SERVERS[server_id].get("_meta") or {}).get("opt_in_flag", "")
            try:
                # Availability probe: check=False (advisory must not raise on
                # non-zero); call_class=probe applies the 30s class timeout.
                _before_advisory_spawn()
                if child_dir_fd is not None:
                    # Descriptor launch (/dev/fd/<n>) puts /dev/fd on sys.path[0],
                    # hiding sibling helpers (_native_runtime.py) next to the shim.
                    # Put the relative shim dir on PYTHONPATH; os.fchdir(child_dir_fd)
                    # anchors it at the pinned consumer root with no pathname fallback.
                    shim_dir = Path(_MCP_LAUNCH_SHIM).parent.as_posix()
                    prior_pythonpath = os.environ.get("PYTHONPATH", "")
                    spawn_env = {
                        **os.environ,
                        "PYTHONPATH": (f"{shim_dir}{os.pathsep}{prior_pythonpath}" if prior_pythonpath else shim_dir),
                    }
                    orig_popen = subprocess.Popen
                    subprocess.Popen = _popen_with_dir_fd(orig_popen, extra_fds, child_dir_fd)
                    try:
                        proc = run_external(
                            [*spawn_prefix, "--check", server_id],
                            call_class="probe",
                            check=False,
                            capture_output=True,
                            text=True,
                            cwd=spawn_cwd,
                            env=spawn_env,
                        )
                    finally:
                        subprocess.Popen = orig_popen
                else:
                    proc = run_external(
                        [*spawn_prefix, "--check", server_id],
                        call_class="probe",
                        check=False,
                        capture_output=True,
                        text=True,
                        # Probe the *target* repo, not the CLI's cwd, so a future
                        # console-resolved optional server reasons about the install
                        # target rather than wherever the operator ran the command.
                        cwd=spawn_cwd,
                    )
            except (OSError, ExternalCallTimeout):
                # Best-effort is per-server: one server's spawn/timeout failure
                # must not suppress the advisory for the remaining opted-in servers.
                # Descriptor launch never falls back to a pathname.
                continue
            if proc.returncode != 0:
                detail = (proc.stderr or "").strip() or f"{server_id}: not available"
                hint = f" ({flag})" if flag else ""
                print(
                    f"warning: opted into optional MCP server {server_id!r}{hint} but "
                    f"it is not available; it will fail fast at launch until "
                    f"installed. {detail}",
                    file=sys.stderr,
                )
    finally:
        if script_fd is not None:
            os.close(script_fd)


def _resolve_mcp_servers(
    raw: str | None,
    *,
    no_servers: bool = False,
    active_flags: frozenset[str] | None = None,
) -> Mapping[str, Mapping[str, Any]] | None:
    """Resolve the ``--mcp-servers`` argument into a server map (or None).

    - ``no_servers=True``: explicit opt-out → ``None`` (no config files written).
    - ``raw is None``: no explicit map to check or refresh.
    - ``raw == "default"``: use :data:`DEFAULT_MCP_SERVERS`.
    - ``raw`` is a path: load JSON. Accepts ``{"mcpServers": {...}}`` or a
      flat mapping.
    """
    if no_servers or raw is None:
        return None
    if raw == "default":
        return resolve_managed_mcp_servers(active_flags)
    doc = json.loads(Path(raw).read_text())
    if isinstance(doc, dict) and "mcpServers" in doc:
        return doc["mcpServers"]
    return doc


def _resolve_managed_servers(
    target: Path,
    raw: str | None,
    *,
    active_flags: frozenset[str] | None = None,
) -> Mapping[str, Mapping[str, Any]] | None:
    """Resolve ``--mcp-servers``, making ``default`` profile-aware.

    On a ``git_overlay`` install with local MCP packages, ``default`` resolves
    the LOCAL ``uv run --no-sync --project ...`` launchers (via
    :func:`_build_local_default_mcp_servers`) instead of the uvx package map, so
    ``mcp-sync`` and ``repair`` converge on the same launchers as
    ``install``/``update`` and never silently downgrade a local install. Falls
    back to the uvx map when no local packages are present. implementation note A1.

    implementation note: a ``worktree`` install ships the packages in-tree (no clone), so
    the probe base is the worktree itself; all other installs probe the managed
    clone (default base). This keeps ``mcp-sync``/``repair`` from re-downgrading
    a worktree dogfood's local launchers back to the published uvx map.
    """
    from workbay_bootstrap.install import _manifest_source_kind, _split_managed_optional

    servers = _resolve_mcp_servers(raw, active_flags=active_flags)
    if raw == "default":
        base = target if _manifest_source_kind(target) == "worktree" else None
        local = _build_local_default_mcp_servers(target, base=base)
        if local is not None:
            # The local builder rewrites only the required servers; carry the
            # opted-in optional entries (already shim-launched) onto that base so
            # mcp-sync/repair converge with install instead of dropping them.
            _required, optional = _split_managed_optional(servers)
            return {**local, **optional}
    return servers


DEFAULT_REMOTE_URL = REPO_URL
DEFAULT_REMOTE_REF = "main"
INSTALL_SOURCE_CHOICES: tuple[str, ...] = ("git_overlay", "package", "worktree")


def _add_hooks_profile(
    parser: argparse.ArgumentParser,
    *,
    default: str | None,
    choices: tuple[str, ...] = HOOK_PROFILE_CHOICES,
) -> None:
    recorded_help = (
        "'recorded' reapplies adapters stored in the manifest (repair only). " if "recorded" in choices else ""
    )
    inherit_help = "Omit on install to reapply recorded adapters. " if default is None else ""
    parser.add_argument(
        "--hooks",
        choices=choices,
        default=default,
        help=(
            "Hook opt-in profile. 'none' writes no adapters. "
            f"{inherit_help}"
            f"{recorded_help}"
            "'repo' enables Codex/VS Code/Grok in-repo adapters. "
            "'all' is repo plus Claude gitignored local adapters. "
            "The eight --install-*-hook flags remain aliases."
        ),
    )


def _explicit_hook_flags(args: argparse.Namespace) -> dict[str, bool]:
    return {keyword: bool(getattr(args, keyword, False)) for keyword in _HOOK_OPT_IN_KWARGS.values()}


def _resolve_target(target: Path | None) -> Path:
    """Consumer root: explicit ``--target`` wins, otherwise ``Path.cwd()``.

    Shared by ``doctor`` / ``status`` / ``repair`` / ``apply-hooks`` so
    omitted ``--target`` matches ``workbay embeddings`` (implicit cwd).
    Callers that still require ``--target`` (install, update, clean) must
    not use this helper.
    """
    return (target if target is not None else Path.cwd()).resolve()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="workbay-bootstrap",
        description=(
            "Hoist the shared workbay-system surface into a consumer repo. Future subcommands: doctor, repair, update."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_install = sub.add_parser(
        "install",
        help="Materialize the shared workbay-system overlay and write the manifest.",
        # Disable prefix abbreviation so removed flags (e.g.
        # ``--install-claude-stop-hook``) error as unknown args instead of
        # silently abbreviating to a surviving ``-local`` variant (implementation note).
        allow_abbrev=False,
    )
    p_install.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Consumer repository root. Must already exist.",
    )
    p_install.add_argument("--json", dest="as_json", action="store_true", help="Emit the install receipt as JSON.")
    p_install.add_argument(
        "--remote-url",
        default=None,
        help=(
            "Git URL for the shared workbay-system remote. When omitted, "
            "install derives the URL from the existing managed clone's origin, "
            f"then the adjacent manifest, then {DEFAULT_REMOTE_URL}."
        ),
    )
    p_install.add_argument(
        "--remote-ref",
        default=None,
        help="Tag or branch; package installs use receipt pins when omitted.",
    )
    p_install.add_argument(
        "--source",
        choices=INSTALL_SOURCE_CHOICES,
        default="git_overlay",
        help=(
            "Overlay source. 'git_overlay' keeps the existing clone-backed "
            "default; 'package' resolves payload data from the installed "
            "workbay-system distribution; 'worktree' materializes from the "
            "target repo's own working tree / HEAD (no clone, no release)."
        ),
    )
    mcp_opt = p_install.add_mutually_exclusive_group()
    mcp_opt.add_argument(
        "--mcp-servers",
        default=None,
        help=(
            "Either the literal 'default' (or omit the flag) to register the "
            "monorepo's two managed MCP servers (mcp-workbay-handoff, "
            "mcp-workbay-orchestrator) via uvx, or a path to a JSON file "
            'carrying a custom mapping. Accepts {"mcpServers": {...}} or a '
            "flat mapping. Writes .mcp.json / .vscode/mcp.json / "
            ".codex/config.toml. Use --no-mcp-servers to opt out entirely."
        ),
    )
    mcp_opt.add_argument(
        "--no-mcp-servers",
        action="store_true",
        help=(
            "Opt out of writing .mcp.json / .vscode/mcp.json / "
            ".codex/config.toml. Use when bootstrapping a target that manages "
            "MCP servers separately."
        ),
    )
    graph_opt = p_install.add_mutually_exclusive_group()
    graph_opt.add_argument(
        _CODEBASE_GRAPH_FLAG,
        action="store_true",
        default=None,
        help=(
            "Opt in to the optional codebase-graph MCP server in managed MCP "
            "surfaces. Reinstall keeps a recorded opt-in when using the default "
            "MCP server set."
        ),
    )
    graph_opt.add_argument(
        "--no-codebase-graph",
        dest="with_codebase_graph",
        action="store_false",
        help="Remove the optional codebase-graph MCP server from selected managed surfaces on reinstall.",
    )
    remote_opt = p_install.add_mutually_exclusive_group()
    remote_opt.add_argument(
        "--with-remote",
        dest="execution_mode",
        action="store_const",
        const="remote_only",
        default="inherit",
        help=(
            "Verify the remote gate via WORKBAY_REMOTE_GATE_HOST + SSH probe and "
            "record remote-only offload policy in the bootstrap ledger. Install "
            "fails when the probe fails — re-run without the flag, then "
            "repair --with-remote later, for deferred setup."
        ),
    )
    remote_opt.add_argument(
        "--no-remote",
        dest="execution_mode",
        action="store_const",
        const="local_ok",
        help="Record local execution permission in the bootstrap ledger.",
    )
    emb_opt = p_install.add_mutually_exclusive_group()
    emb_opt.add_argument(
        "--with-embeddings",
        action="store_true",
        help=(
            "Hard-verify that the [embeddings] extra is importable and the "
            "digest pin is readable at install; record embeddings_mode=verified "
            "in the bootstrap ledger. Install fails with the repair command "
            "named when verification fails."
        ),
    )
    emb_opt.add_argument(
        "--no-embeddings",
        action="store_true",
        help=(
            "Skip downloading the pinned embedding model artifact during install. "
            "Records embeddings_mode=disabled in the ledger. Also honored when "
            "WORKBAY_HANDOFF_EMBEDDINGS_DISABLED=1 is set."
        ),
    )
    p_install.add_argument(
        "--force-reuse-state",
        action="store_true",
        help=(
            "Allow init-state to reuse a pre-existing handoff state database "
            "when its adjacent bootstrap manifest is missing."
        ),
    )
    p_install.add_argument(
        "--no-enforce-required-surfaces",
        action="store_true",
        help=(
            "Skip the required-surfaces refusal (currently scripts/hooks). "
            "Use only when bootstrapping from a non-standard remote that "
            "intentionally does not ship the harness hooks; the default is "
            "to refuse install in that case so target-side guardrails cannot "
            "silently no-op."
        ),
    )
    p_install.add_argument(
        "--allow-member-skew",
        action="store_true",
        help=(
            "Allow package-mode stack members to differ from the workbay "
            "anchor pins. Use only for intentional development skew."
        ),
    )
    p_install.add_argument(
        "--plugin-overrides",
        type=Path,
        default=None,
        help=(
            "Optional explicit plugin override root. Defaults to auto-discovery "
            "at workbay-overrides/workbay-system/ when omitted."
        ),
    )
    p_install.add_argument(
        "--reset-overrides",
        action="store_true",
        help=(
            "Remove the resolved plugin override root before regenerating the "
            "plugin trees. Refuses on a dirty git worktree unless --backup is set."
        ),
    )
    p_install.add_argument(
        "--backup",
        action="store_true",
        help=(
            "Archive plugin overrides under .workbay/override-backups/<timestamp>/ before a reset-overrides removal."
        ),
    )
    p_install.add_argument(
        "--profile",
        choices=INSTALL_PROFILE_CHOICES,
        default=INSTALL_PROFILE_DEFAULT,
        help=(
            "Install profile. 'all' (default, internal) materializes "
            "per-agent surfaces, runs the workflow generator, writes MCP "
            "config surfaces, and performs the lifecycle hoist. 'minimal' "
            "clones the remote, writes the manifest, and sets core.hooksPath "
            "only — no per-agent surfaces, no generator, no consumer-tool "
            "config writers. 'lifecycle' adds the hoisted Make fragment + "
            "runner package and injects '-include Makefile.d/*.mk' into the "
            "consumer Makefile."
        ),
    )
    p_install.add_argument(
        "--harnesses",
        default=None,
        help=(
            "Comma-separated list of opted-in harnesses to emit thin adapters "
            "for (agy-cli, claude-code, codex, cursor, grok, vscode; aliases "
            "agy, claude, copilot accepted), or 'all' / 'none'. When omitted, "
            "all harnesses are emitted for backwards compatibility."
        ),
    )
    _add_hooks_profile(p_install, default=None, choices=("none", "repo", "all"))
    p_install.add_argument(
        "--install-claude-stop-hook-local",
        action="store_true",
        help=(
            "Opt in to writing the bootstrap-managed Stop hook into the "
            "user-owned <target>/.claude/settings.local.json (gitignored). "
            "Reversible by deleting the file. Off by default."
        ),
    )
    p_install.add_argument(
        "--install-codex-stop-hook",
        action="store_true",
        help=(
            "Opt in to writing the bootstrap-managed Stop hook into "
            "<target>/.codex/hooks/stop.json (Codex CLI harness). The "
            "adapter rendered is the codex adapter declared under hook "
            "'compact-session' in config/agent-workflows/portable_commands.json. "
            "Off by default."
        ),
    )
    p_install.add_argument(
        "--install-vscode-stop-hook",
        action="store_true",
        help=(
            "Opt in to writing the bootstrap-managed Stop hook into "
            "<target>/.vscode/workbay-stop-hooks.json (VS Code harness). "
            "The adapter rendered is the vscode adapter declared under "
            "hook 'compact-session' in config/agent-workflows/portable_commands.json. "
            "Off by default."
        ),
    )
    p_install.add_argument(
        "--install-grok-stop-hook",
        action="store_true",
        help=(
            "Opt in to writing the bootstrap-managed Stop hook into "
            "<target>/.grok/hooks/stop.json (Grok harness). The adapter "
            "rendered is the grok adapter declared under hook "
            "'compact-session' in config/agent-workflows/portable_commands.json. "
            "Off by default."
        ),
    )
    p_install.add_argument(
        "--install-claude-reinject-hook-local",
        action="store_true",
        help=(
            "Opt in to writing the bootstrap-managed SessionStart re-injection "
            "hook into the user-owned <target>/.claude/settings.local.json "
            "(gitignored). Reversible by deleting the file. Off by default."
        ),
    )
    for _flag, _harness, _target in (
        ("--install-codex-ensure-agent-surfaces-hook", "Codex", ".codex/hooks/session_start.json"),
        ("--install-vscode-ensure-agent-surfaces-hook", "VS Code", ".vscode/workbay-session-start-hooks.json"),
        ("--install-grok-ensure-agent-surfaces-hook", "Grok", ".grok/hooks/session_start.json"),
    ):
        p_install.add_argument(
            _flag,
            action="store_true",
            help=(
                f"Opt in to registering the self-heal ensure-agent-surfaces "
                f"SessionStart hook for the {_harness} harness at "
                f"<target>/{_target} (adapter declared under hook "
                f"'ensure-agent-surfaces' in "
                f"config/agent-workflows/portable_commands.json). Claude is "
                f"always-on via the base settings.hooks render. Off by default."
            ),
        )
    p_status = sub.add_parser(
        "status",
        help="Print a summary of the installed overlay manifest.",
    )
    p_status.add_argument(
        "--target",
        type=Path,
        default=None,
        help="Consumer repository root that was previously installed (defaults to cwd).",
    )

    def _add_overlay_clean_parser(name: str, help_text: str) -> argparse.ArgumentParser:
        parser = sub.add_parser(name, help=help_text)
        parser.add_argument(
            "--target",
            type=Path,
            required=True,
            help="Consumer repository root to scan for reclaimable overlay debris.",
        )
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="List reclaimable paths without removing anything (default).",
        )
        parser.add_argument(
            "--yes",
            action="store_true",
            help="Apply removals for non-load-bearing reclaim candidates.",
        )
        return parser

    _add_overlay_clean_parser(
        "clean",
        "Dry-run or apply reclaim of orphaned overlay clones and stale package dirs.",
    )
    _add_overlay_clean_parser(
        "gc",
        "Alias for clean (orphaned overlay clone / stale package reclaim).",
    )

    p_doctor = sub.add_parser(
        "doctor",
        help="Check the installed overlay for drift. Exit 1 when findings exist.",
    )
    p_doctor.add_argument(
        "--target",
        type=Path,
        default=None,
        help="Consumer repository root that was previously installed (defaults to cwd).",
    )
    p_doctor.add_argument(
        "--mcp-servers",
        default=None,
        help=(
            "Either 'default' for the monorepo's managed-server map, or a "
            "path to a JSON file. When set, config drift is checked."
        ),
    )
    p_doctor.add_argument(
        "--plugin-overrides",
        type=Path,
        default=None,
        help=(
            "Optional explicit plugin override root. Defaults to the path "
            "recorded in the bootstrap manifest or auto-discovery at "
            "workbay-overrides/workbay-system/."
        ),
    )
    p_doctor.add_argument(
        "--only-telemetry",
        action="store_true",
        help=(
            "Assess ONLY the agent-errors telemetry-freshness facets "
            "(implementation note / OBS-08), decoupled from overlay-drift facets. Used by "
            "`make check-telemetry-fresh` so the telemetry gate never fails on "
            "unrelated surface/local drift."
        ),
    )

    p_permissions = sub.add_parser(
        "permissions-audit",
        allow_abbrev=False,
        help=(
            "Lint .claude/settings.local.json against the managed Claude "
            "permission policy. Prints findings. --propose writes a pruned "
            "copy and never rewrites settings.local.json."
        ),
    )
    p_permissions.add_argument(
        "--target",
        type=Path,
        default=None,
        help="Repository whose .claude/settings.local.json should be linted (defaults to cwd).",
    )
    p_permissions.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Print findings as a JSON list.",
    )
    p_permissions.add_argument(
        "--propose",
        type=Path,
        default=None,
        help=(
            "Write a pruned proposal to PATH. Drops stale, shadowed, one-shot, "
            "and MCP-binary bypass rules. Keeps broad grants. Does not modify "
            "settings.local.json."
        ),
    )
    p_permissions.add_argument(
        "--harness",
        choices=("claude", "agy", "all"),
        default="claude",
        help=(
            "Which permission file to lint. 'claude' (default) lints .claude/settings.local.json; "
            "'agy' lints ~/.gemini/antigravity-cli/settings.json read-only (broad mcp(<server>/*) "
            "allows and missing deny/ask guards); 'all' does both."
        ),
    )
    p_permissions.add_argument(
        "--agy-settings-path",
        type=Path,
        default=None,
        help=(
            "Antigravity settings file to lint with --harness agy or all (defaults to "
            "~/.gemini/antigravity-cli/settings.json); refused with --harness claude."
        ),
    )

    # allow_abbrev=False: an abbreviation such as ``--a`` must never reach ``--apply``.
    p_perm_root = sub.add_parser(
        "permissions",
        allow_abbrev=False,
        help="Project the semantic permission policy into harness permission files.",
    )
    perm_sub = p_perm_root.add_subparsers(dest="permissions_command", required=True)
    p_perm_sync = perm_sub.add_parser(
        "sync",
        allow_abbrev=False,
        help=(
            "Preview (default) or --apply a harness permission projection. Never writes without --apply; "
            "--harness agy defaults to --scope mcp because its target is machine-global."
        ),
        description=(
            "Preview (default) or apply the semantic permission policy for one harness. "
            "agy writes ~/.gemini/antigravity-cli/settings.json (monotonic merge, user rules kept); "
            "cursor writes <target>/.cursor/cli.json; claude previews the repo-managed "
            ".claude/settings.json (workbay repair writes it); all reports every harness's projection, "
            "including typed unsupported_by_harness and error receipts. agy (and the machine-global "
            "receipts of all) always use the installed WorkBay policy, never the target repository's own "
            "config/permissions/policy.json; every result reports its policy source."
        ),
    )
    p_perm_sync.add_argument(
        "--harness",
        required=True,
        choices=("agy", "agy-cli", "claude", "claude-code", "cursor", "all"),
        help="Harness to project: agy, claude, cursor, or all.",
    )
    p_perm_sync.add_argument(
        "--scope",
        choices=("mcp", "global-safe", "all"),
        default=None,
        help=(
            "Rule scope. Defaults to the harness default: 'mcp' for agy and cursor, 'all' for claude. "
            "agy 'all' projects repo-local shell/file rules into a machine-global file."
        ),
    )
    p_perm_sync.add_argument(
        "--servers",
        default=None,
        help=(
            "Comma-separated MCP server ids (^[a-z0-9][a-z0-9-]{0,63}$), each governed by the policy or an "
            "installed package fragment; anything else exits 2 for every harness. claude and cursor "
            "(repo-scoped) always keep the core WorkBay servers and add the requested governed servers, "
            "defaulting to the target's registered servers. agy (machine-global) projects exactly the "
            "requested servers, defaulting to every governed server (installed fragments included)."
        ),
    )
    p_perm_sync.add_argument(
        "--apply",
        action="store_true",
        help="Write the change (agy and cursor only). Without it nothing is written.",
    )
    p_perm_sync.add_argument(
        "--settings-path",
        type=Path,
        default=None,
        help="agy only: settings file to sync (defaults to ~/.gemini/antigravity-cli/settings.json).",
    )
    p_perm_sync.add_argument(
        "--target",
        type=Path,
        default=None,
        help="Repository whose policy and repo-scoped files are used (defaults to cwd).",
    )
    p_perm_sync.add_argument(
        "--json",
        action="store_true",
        dest="emit_json",
        help="Print the sync report as JSON.",
    )
    p_perm_sync.add_argument(
        "--include-operator-policy",
        action="store_true",
        help="Project the machine-local operator template after the packaged sync succeeds.",
    )
    p_perm_sync.add_argument(
        "--operator-template",
        type=Path,
        help="Override the template path for --include-operator-policy.",
    )

    p_perm_operator = perm_sub.add_parser(
        "sync-operator",
        allow_abbrev=False,
        help="Project a machine-local operator template into native harness settings.",
    )
    p_perm_operator.add_argument(
        "--harness", default="all", choices=("agy", "agy-cli", "claude", "claude-code", "cursor", "all")
    )
    p_perm_operator.add_argument(
        "--template",
        type=Path,
        help="Defaults to WORKBAY_OPERATOR_PERMISSIONS_TEMPLATE or ~/.config/workbay/operator-permissions.template.json.",
    )
    p_perm_operator.add_argument(
        "--target", type=Path, help="Consumer root for repo-scoped Cursor and optional Claude Code settings."
    )
    p_perm_operator.add_argument(
        "--settings-path", type=Path, help="agy only: settings file to sync instead of the default."
    )
    p_perm_operator.add_argument(
        "--include-repo-claude-local", action="store_true", help="Also project into the target's Claude local settings."
    )
    operator_mode = p_perm_operator.add_mutually_exclusive_group()
    operator_mode.add_argument(
        "--init-template", action="store_true", help="Create a private starter template if absent."
    )
    operator_mode.add_argument("--apply", action="store_true", help="Apply the operator projection.")
    operator_mode.add_argument("--dry-run", action="store_true", help="Preview the projection (the default).")
    p_perm_operator.add_argument("--json", action="store_true", dest="emit_json", help="Print the report as JSON.")

    p_update = sub.add_parser(
        "update",
        help=(
            "Refresh an existing overlay from its recorded source: a new "
            "remote ref (git_overlay) or the installed workbay-system "
            "distribution (package)."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Package-source update example (choose the release tag in REF):\n"
            'REF=v0.1.55; curl -fsSL "https://raw.githubusercontent.com/darce/workbay/${REF}/scripts/install-workbay-cli.sh" | bash -s -- "$REF"\n'
            "Then run update with no --remote-ref."
        ),
    )
    p_update.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Consumer repository root that was previously installed.",
    )
    p_update.add_argument("--json", dest="as_json", action="store_true", help="Emit the update receipt as JSON.")
    p_update.add_argument(
        "--remote-ref",
        default=None,
        help=(
            "New git ref (tag/branch/sha) to update the overlay to. Required "
            "for git_overlay manifests; invalid for package-source manifests "
            "(see the package-source update example below)."
        ),
    )
    p_update.add_argument(
        "--remote-url",
        default=None,
        help="Override remote URL. Defaults to the value in the existing manifest.",
    )
    p_update.add_argument(
        "--mcp-servers",
        default=None,
        help=(
            "Either 'default' for the monorepo's managed-server map, or a "
            "path to a JSON file. When set, configs are refreshed."
        ),
    )
    p_update.add_argument(
        "--plugin-overrides",
        type=Path,
        default=None,
        help=(
            "Optional explicit plugin override root. Defaults to the path "
            "recorded in the bootstrap manifest or auto-discovery at "
            "workbay-overrides/workbay-system/."
        ),
    )
    p_update.add_argument(
        "--reset-overrides",
        action="store_true",
        help=(
            "Remove the resolved plugin override root before regenerating the "
            "updated plugin trees. Refuses on a dirty git worktree unless "
            "--backup is set."
        ),
    )
    p_update.add_argument(
        "--backup",
        action="store_true",
        help=(
            "Archive plugin overrides under .workbay/override-backups/<timestamp>/ before a reset-overrides removal."
        ),
    )
    p_update.add_argument(
        "--no-enforce-required-surfaces",
        action="store_true",
        help=(
            "Skip the required-surfaces refusal during update. Use only for "
            "non-standard remotes or narrow tests that intentionally omit "
            "scripts/hooks."
        ),
    )
    p_update.add_argument(
        "--no-adopt-redundant",
        action="store_true",
        help=(
            "Keep local_redundant surfaces under local precedence instead of "
            "the default post-update adoption (backup + re-materialize as "
            "managed). Identical-content surfaces only; local_stale and "
            "local_override are never auto-adopted."
        ),
    )
    p_update.add_argument(
        "--allow-member-skew",
        action="store_true",
        help=(
            "Allow package-mode stack members to differ from the workbay "
            "anchor pins. Use only for intentional development skew."
        ),
    )

    p_apply_hooks = sub.add_parser(
        "apply-hooks",
        help=(
            "Apply --hooks none|repo|all (default none is a no-op). "
            "Re-apply ledger adapters with workbay repair --hooks recorded."
        ),
        description=(
            "Apply --hooks none|repo|all (default none is a no-op). "
            "Re-apply ledger adapters with workbay repair --hooks recorded."
        ),
        # See ``install`` above: ``allow_abbrev=False`` keeps removed shared
        # Claude hook flags from abbreviating onto surviving ``-local`` flags.
        allow_abbrev=False,
    )
    p_apply_hooks.add_argument(
        "--target",
        type=Path,
        default=None,
        help=("Consumer repository root that was previously installed (defaults to cwd)."),
    )
    _add_hooks_profile(p_apply_hooks, default="none", choices=("none", "repo", "all"))
    for flag, help_text in (
        (
            "--install-claude-stop-hook-local",
            "Apply the bootstrap-managed Claude Stop hook adapter locally.",
        ),
        (
            "--install-codex-stop-hook",
            "Apply the bootstrap-managed Codex Stop hook adapter.",
        ),
        (
            "--install-vscode-stop-hook",
            "Apply the bootstrap-managed VS Code Stop hook adapter.",
        ),
        (
            "--install-grok-stop-hook",
            "Apply the bootstrap-managed Grok Stop hook adapter.",
        ),
        (
            "--install-claude-reinject-hook-local",
            "Apply the bootstrap-managed Claude SessionStart reinject adapter locally.",
        ),
        (
            "--install-codex-ensure-agent-surfaces-hook",
            "Apply the bootstrap-managed Codex ensure-agent-surfaces SessionStart adapter.",
        ),
        (
            "--install-vscode-ensure-agent-surfaces-hook",
            "Apply the bootstrap-managed VS Code ensure-agent-surfaces SessionStart adapter.",
        ),
        (
            "--install-grok-ensure-agent-surfaces-hook",
            "Apply the bootstrap-managed Grok ensure-agent-surfaces SessionStart adapter.",
        ),
    ):
        p_apply_hooks.add_argument(flag, action="store_true", help=help_text)

    p_mcp_sync = sub.add_parser(
        "mcp-sync",
        help=(
            "Reconcile .mcp.json / .vscode/mcp.json / .codex/config.toml "
            "and the ledger's mcp_servers block from a managed-server map. "
            "Does NOT fetch the remote, regenerate skills, or run init-state."
        ),
    )
    p_mcp_sync.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Consumer repository root that was previously installed.",
    )
    p_mcp_sync.add_argument(
        "--mcp-servers",
        help=(
            "Omit to reuse the recorded spec. Pass 'default' for the monorepo's map or a "
            'path to a JSON file. Accepts {"mcpServers": {...}} or a flat '
            "mapping."
        ),
    )
    mode = p_mcp_sync.add_mutually_exclusive_group()
    mode.add_argument(
        "--check",
        action="store_true",
        help=("Report drift without writing. Exit 0 if clean, 1 if any surface drifts."),
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help=(
            "Rewrite drifted surfaces and the ledger mcp_servers block. "
            "Default action when neither --check nor --apply is given."
        ),
    )
    p_mcp_sync.add_argument(
        "--prune-removed-managed",
        action="store_true",
        help=(
            "Drop launchers from the surfaces whose names appear in the "
            "ledger's previously-managed list but NOT in the resolved map. "
            "Third-party launchers (absent from the ledger) are never "
            "pruned. On legacy targets without the ledger block this is a "
            "no-op for the first run; the block is seeded on this pass so "
            "the next run has provenance."
        ),
    )
    p_mcp_sync.add_argument(
        "--surfaces",
        nargs="+",
        choices=sorted(SUPPORTED_SURFACES),
        default=list(DEFAULT_SURFACES),
        metavar="SURFACE",
        help=("Subset of surfaces to reconcile. Default: claude vscode codex cursor."),
    )
    p_mcp_sync.add_argument(
        "--json",
        dest="emit_json",
        action="store_true",
        help=(
            "Emit the SyncReport as JSON on stdout. Schema: "
            "{surfaces: [{name, path, drift, action}], "
            "preserved_third_party: [...], pruned_managed: [...], "
            "ledger_mcp_servers: [...], exit_code: int}."
        ),
    )
    p_mcp_sync.add_argument(
        "--with-codebase-graph",
        action="store_true",
        help=("Opt in to the optional codebase-graph MCP server when --mcp-servers resolves to default."),
    )

    p_provision_embeddings = sub.add_parser(
        "provision-embeddings",
        help="Download and verify the pinned embedding model into the shared cache.",
    )
    p_provision_embeddings.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Worktree root where .workbay/embedding.env should be written.",
    )

    p_embeddings = sub.add_parser(
        "embeddings",
        help=(
            "Show or persist the embeddings on/off gate. This `--target` alias form is "
            "deprecated; prefer `workbay embeddings` from the worktree root (cwd gate, no --target)."
        ),
    )
    p_embeddings.add_argument(
        "--target",
        type=Path,
        default=None,
        help="Worktree root (defaults to the current directory).",
    )
    emb_mode = p_embeddings.add_mutually_exclusive_group(required=True)
    emb_mode.add_argument(
        "--status",
        action="store_true",
        help="Print .workbay/embedding.env file-gate status as JSON (not process-env).",
    )
    emb_mode.add_argument(
        "--enable",
        action="store_true",
        help="Enable embeddings via .workbay/embedding.env file gate (does not clear process-env).",
    )
    emb_mode.add_argument(
        "--disable",
        action="store_true",
        help="Disable embeddings via .workbay/embedding.env file gate.",
    )

    p_repair = sub.add_parser(
        "repair",
        help="Restore drifted overlay surfaces flagged by `doctor`.",
    )
    p_repair.add_argument(
        "--target",
        type=Path,
        default=None,
        help="Consumer repository root that was previously installed (defaults to cwd).",
    )
    _add_hooks_profile(p_repair, default="recorded")
    p_repair.add_argument(
        "--no-embeddings",
        action="store_true",
        help=("Skip re-provisioning the embedding model artifact during repair."),
    )
    repair_remote = p_repair.add_mutually_exclusive_group()
    repair_remote.add_argument(
        "--with-remote",
        action="store_true",
        help=(
            "Probe the remote gate (env then .workbay/remote-gate.env) and flip "
            "the ledger execution_mode to remote_only on success. Exits nonzero "
            "when the probe fails, naming state and detail."
        ),
    )
    repair_remote.add_argument(
        "--no-remote",
        action="store_true",
        help=("Flip the ledger execution_mode to local_ok (no probe). Use to undo a prior remote_only policy."),
    )
    p_repair.add_argument(
        "--force-dirty",
        action="store_true",
        help=(
            "Replace surfaces that contain real local content. Without this flag, dirty surfaces are skipped (rg-017)."
        ),
    )
    p_repair.add_argument(
        "--mcp-servers",
        default=None,
        help=(
            "Either 'default' for the monorepo's managed-server map, or a "
            "path to a JSON file. When set, config drift is also repaired."
        ),
    )
    p_repair.add_argument(
        "--plugin-overrides",
        type=Path,
        default=None,
        help=(
            "Optional explicit plugin override root. Defaults to the path "
            "recorded in the bootstrap manifest or auto-discovery at "
            "workbay-overrides/workbay-system/."
        ),
    )
    p_repair.add_argument(
        "--adopt-stale-local",
        action="append",
        default=None,
        metavar="SURFACE",
        help=(
            "Adopt a surface doctor classified local_stale/local_redundant: "
            "back the local copy up under .workbay/backup/<ts>/ and "
            "re-materialize the managed surface. Repeatable; local_override "
            "surfaces are never adopted."
        ),
    )
    p_repair.add_argument(
        "--replace-local",
        action="append",
        default=None,
        metavar="SURFACE",
        help=(
            "Back up and replace a surface doctor classified local_incompatible "
            "with its managed payload copy. Repeatable; compatible local overrides "
            "are never replaced."
        ),
    )
    p_repair.add_argument(
        "--materialize-managed",
        action="store_true",
        help=("Replace dangling managed symlinks with payload copies. Local-precedence surfaces are left untouched."),
    )

    p_native = sub.add_parser(
        "refresh-native-launchers",
        help="Refresh only the registered copied MCP shim and native runtime helper.",
        allow_abbrev=False,
    )
    p_native.add_argument("--target", type=Path, required=True, help="Absolute existing Git repository root.")
    p_native.add_argument("--check", action="store_true", help="Read only; exit 1 for stale/interrupted, 2 for hold.")
    p_native.add_argument("--json", dest="as_json", action="store_true", help="Emit the two-file custody receipt.")

    p_lifecycle = sub.add_parser(
        "refresh-lifecycle",
        help="Refresh only registered lifecycle managed copies from the installed wheel.",
        allow_abbrev=False,
    )
    p_lifecycle.add_argument("--target", type=Path, required=True, help="Absolute existing Git repository root.")
    p_lifecycle.add_argument(
        "--check", action="store_true", help="Read only; exit 1 for stale/interrupted, 2 for refused."
    )
    p_lifecycle.add_argument(
        "--json", dest="as_json", action="store_true", help="Emit the scoped content/custody receipt."
    )

    p_configured_hooks = sub.add_parser(
        "provision-configured-hooks",
        help="Provision configured shipped hooks and their complete local dependency closure only.",
        allow_abbrev=False,
    )
    p_configured_hooks.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Absolute path to an existing Git repository root; symlink paths are refused.",
    )
    p_configured_hooks.add_argument(
        "--check",
        action="store_true",
        help="Check without writing anything. Exit 1 when hook files are missing, 2 on refusal.",
    )
    p_configured_hooks.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit only the configured hook provisioning receipt as JSON.",
    )

    p_hook_helpers = sub.add_parser(
        "provision-hook-helpers",
        help="Provision an allowlisted shipped hook helper and its local Python dependencies only.",
    )
    p_hook_helpers.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Absolute path to an existing Git repository root; symlink paths are refused.",
    )
    p_hook_helpers.add_argument(
        "--helper",
        choices=("advise-worktree-cd",),
        required=True,
        help="Shipped helper to provision from the installed workbay-system payload.",
    )
    p_hook_helpers.add_argument(
        "--check",
        action="store_true",
        help="Check without writing anything. Exit 1 when helper files are missing, 2 on refusal.",
    )
    p_hook_helpers.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit only the helper provisioning receipt as JSON.",
    )

    p_adopt = sub.add_parser(
        "adopt-worktree",
        help=(
            "Adopt the bootstrap overlay into a linked git worktree by redirecting its surfaces at the primary's clone."
        ),
    )
    p_adopt.add_argument(
        "--target",
        type=Path,
        default=None,
        help="Linked worktree to adopt. Defaults to the current directory.",
    )
    p_adopt.add_argument(
        "--primary",
        type=Path,
        default=None,
        help=("Primary overlay root to adopt from. Defaults to resolving it by the .workbay-bootstrap.json marker."),
    )
    p_adopt.add_argument(
        "--check",
        action="store_true",
        help="Report drift without writing. Exit 1 when the worktree has drift.",
    )
    p_adopt.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit the adoption receipt as JSON.",
    )

    p_bootstrap_surfaces = sub.add_parser(
        "bootstrap-surfaces",
        help=(
            "Emit generated agent surfaces (base + effective plugin trees, "
            "root .github/prompts, Cursor/Grok native wiring) locally inside a "
            "self-host linked worktree that has no .workbay/remote clone."
        ),
    )
    p_bootstrap_surfaces.add_argument(
        "--target",
        type=Path,
        default=None,
        help="Self-host worktree to bootstrap. Defaults to the current directory.",
    )
    p_bootstrap_surfaces.add_argument(
        "--primary",
        type=Path,
        default=None,
        help=(
            "Primary overlay root supplying .cursor/mcp.json. Defaults to "
            "resolving it by the .workbay-bootstrap.json marker."
        ),
    )
    p_bootstrap_surfaces.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit the bootstrap receipt as JSON.",
    )

    p_validate_overrides = sub.add_parser(
        "validate-overrides",
        help="Validate plugin overrides, including bootstrap-owned Claude settings.",
    )
    p_validate_overrides.add_argument("--override-root", type=Path, required=True)

    p_overrides = sub.add_parser(
        "overrides",
        help="Inspect and maintain consumer plugin overrides (internal).",
    )
    overrides_sub = p_overrides.add_subparsers(dest="overrides_command", required=True)
    p_ov_status = overrides_sub.add_parser(
        "status",
        help="Report each declared override with its composition status.",
    )
    p_ov_status.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Consumer repository root that was previously installed.",
    )
    p_ov_status.add_argument(
        "--plugin-overrides",
        type=Path,
        default=None,
        help="Optional explicit plugin override root.",
    )
    p_ov_status.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit the status report as JSON.",
    )
    p_ov_accept = overrides_sub.add_parser(
        "accept-upstream",
        help=(
            "Re-record one skill override's upstream digest against the "
            "current base tree (patch mode also refreshes the stored fork "
            "copy), writing accept provenance into overrides.lock.json."
        ),
    )
    p_ov_accept.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Consumer repository root that was previously installed.",
    )
    p_ov_accept.add_argument(
        "skill",
        help="Skill slug whose override should accept the current upstream.",
    )
    p_ov_accept.add_argument(
        "--plugin-overrides",
        type=Path,
        default=None,
        help="Optional explicit plugin override root.",
    )
    p_ov_accept.add_argument(
        "--force",
        action="store_true",
        help="Proceed even when the override root has uncommitted changes.",
    )
    p_ov_relock = overrides_sub.add_parser(
        "relock",
        help=(
            "Recompute upstream digests in overrides.yaml from on-disk "
            "patch base copies and the generated base tree, then refresh "
            "overrides.lock.json."
        ),
    )
    p_ov_relock.add_argument(
        "--target",
        type=Path,
        required=True,
        help="Consumer repository root that was previously installed.",
    )
    p_ov_relock.add_argument(
        "--plugin-overrides",
        type=Path,
        default=None,
        help="Optional explicit plugin override root.",
    )
    p_ov_relock.add_argument(
        "--force",
        action="store_true",
        help="Proceed even when the override root has uncommitted changes.",
    )
    return parser


_LOCAL_PRECEDENCE_SKIPS_SIDE_FILE = "local_precedence_skips.sha256"


def _local_precedence_skips_side_path(target: Path) -> Path:
    return target / ".workbay" / _LOCAL_PRECEDENCE_SKIPS_SIDE_FILE


def _local_precedence_skips_hash(skipped: list[str]) -> str:
    return hashlib.sha256("\n".join(sorted(skipped)).encode()).hexdigest()


def _print_local_precedence_skips(manifest: Mapping[str, object], target: Path) -> None:
    """Name every surface install/update left under local precedence.

    internal: a receipt that bumps ``remote_ref`` while ``source=local``
    surfaces keep older content must never report silently. One line per skip
    plus an aggregate count.

    ``install_drift`` agent_errors are delta-only: repeated runs with the same
    kept-local set print the info lines but do not re-emit the error.
    """
    surfaces = manifest.get("surfaces")
    if not isinstance(surfaces, list):
        return
    skipped = [entry["path"] for entry in surfaces if isinstance(entry, dict) and entry.get("source") == "local"]
    if not skipped:
        # Clear prior side file so a later re-introduction emits again.
        side = _local_precedence_skips_side_path(target)
        try:
            if side.exists():
                side.unlink()
        except OSError:
            pass
        return
    _record_local_precedence_skip(skipped, target)
    for path in skipped:
        print(
            f"skipped (local precedence): {path} — run doctor for drift detail",
            file=sys.stdout,
        )
    print(
        f"{len(skipped)} surface(s) kept under local precedence.",
        file=sys.stdout,
    )


def _record_local_precedence_skip(skipped: list[str], target: Path) -> None:
    """Emit install_drift only when the kept-local set changes.

    Side file: ``<target>/.workbay/local_precedence_skips.sha256`` holds the
    sha256 of the sorted path set. Matching hash → info lines only; missing,
    unreadable, or differing → one agent_error then write the new hash.
    Suppression is armed ONLY after the emit durably succeeded (ok:true,
    including spool mode) — a failed emit must retry on the next run, never
    be silenced by a pre-armed hash. Write failures never crash install.
    """
    current = _local_precedence_skips_hash(skipped)
    side = _local_precedence_skips_side_path(target)
    unchanged = False
    try:
        if side.is_file():
            previous = side.read_text(encoding="utf-8").strip()
            unchanged = previous == current
    except OSError:
        # Unreadable side file → treat as changed (emit once, attempt write).
        unchanged = False

    if unchanged:
        return

    detail = "\n".join(skipped)
    emitted_ok = False
    try:
        from workbay_handoff_mcp.agent_errors import record_agent_error_direct

        result = record_agent_error_direct(
            error_class="install_drift",
            summary=f"{len(skipped)} surface(s) kept under local precedence",
            detail=detail,
            tool_name="workbay-bootstrap",
            harness="installer",
        )
        emitted_ok = bool(result.get("ok"))
        if not emitted_ok:
            print(f"agent_errors installer capture failed: {result.get('error')}", file=sys.stderr)
    except ImportError:
        # Same reasoning as embedding_provision._record_embedding_degrade:
        # importability is per-interpreter, so this fires both when handoff is
        # genuinely absent (consumer-profile install) and when it is installed and
        # healthy in a venv this interpreter cannot see. "capture failed:
        # ModuleNotFoundError" misreads as a broken install; report a skip and name
        # the interpreter the claim is scoped to.
        print(
            "agent_errors installer capture skipped: mcp-workbay-handoff is not "
            f"importable from the installer interpreter ({sys.executable}); "
            "telemetry only, the install itself is unaffected",
            file=sys.stderr,
        )
    except Exception as exc:  # noqa: BLE001 - local precedence reporting must not block install
        print(f"agent_errors installer capture failed: {type(exc).__name__}: {exc}", file=sys.stderr)

    # BR-0146-S4-01: arm suppression only on a durable emit (ok:true covers
    # spool mode). A failed emit leaves the hash unwritten so the next run
    # retries instead of being silenced forever.
    if not emitted_ok:
        return
    try:
        side.parent.mkdir(parents=True, exist_ok=True)
        side.write_text(current + "\n", encoding="utf-8")
    except OSError:
        # Unwritable .workbay / side file: still print info lines (caller);
        # do not crash. Next successful write will re-arm delta suppression.
        pass


def _report_preserved_mcp(forms: tuple[str, ...]) -> None:
    print(f"mcp: preserved managed MCP registrations ({', '.join(forms)}). Pass --mcp-servers default to reset.")


def _parse_server_csv(raw: str | None) -> list[str] | None:
    """Split ``--servers``; ``None`` keeps the harness default, an empty list is refused by the caller."""
    if raw is None:
        return None
    return [name.strip() for name in raw.split(",") if name.strip()]


def _run_permissions_sync(args: argparse.Namespace) -> int:
    """``permissions sync``: exit 0 on a preview or apply, 1 on a refused file/policy, 2 on a refused request.

    Under ``--harness all`` the full report is still printed when a harness
    yields an ``error`` receipt, and the exit code is then 1.
    """
    from workbay_bootstrap.agy_permissions import AgyPermissionSyncError, PermissionLockBusyError
    from workbay_bootstrap.harness_permissions import (
        CURSOR_CLI_PERMISSIONS_PATH,
        CURSOR_PERMISSIONS_SIDECAR_PATH,
        PermissionProjectionError,
    )
    from workbay_bootstrap.operator_permissions import OperatorPermissionsSyncError, _require_boolean_flags
    from workbay_bootstrap.permission_audit import agy_settings_display_paths, redact_untrusted_text
    from workbay_bootstrap.subcommands import PermissionsSyncError, permissions_sync

    servers = _parse_server_csv(args.servers)
    if servers == []:
        print("permissions sync: --servers needs at least one MCP server name", file=sys.stderr)
        return 2
    target: Path | None = None
    try:
        _require_boolean_flags(apply=args.apply, include_operator_policy=args.include_operator_policy)
        target = _resolve_target(args.target)
        if args.include_operator_policy:
            packaged, operator_report, rc = _combined_permissions_sync(args, target, servers)
            report = _combined_permissions_receipt(packaged, operator_report, alternate=args.settings_path is not None)
            if args.emit_json:
                print(json.dumps(report, indent=2), file=sys.stdout)
            else:
                for result in report["results"]:
                    for line in _private_permissions_lines(result):
                        print(line, file=sys.stdout)
                for line in _operator_permissions_lines(operator_report):
                    print(line, file=sys.stdout)
            return rc
        report = permissions_sync(
            harness=args.harness, target=target, scope=args.scope, servers=servers,
            apply=args.apply, settings_path=args.settings_path,
        )
    except PermissionLockBusyError as exc:
        print(f"permissions sync: {exc}", file=sys.stderr)
        if args.emit_json:
            print(json.dumps({"error": {"kind": "permission_lock_busy", "reason": str(exc)}}), file=sys.stdout)
        return 1
    except OperatorPermissionsSyncError as exc:
        print(f"permissions sync: {redact_untrusted_text(str(exc))}", file=sys.stderr)
        return exc.exit_code
    except PermissionsSyncError as exc:
        print(f"permissions sync: {exc}", file=sys.stderr)
        return exc.exit_code
    except AgyPermissionSyncError as exc:
        # A refused settings file may quote its own content (a duplicate key): never echo it.
        detail = (
            "Antigravity packaged permission sync refused"
            if args.include_operator_policy
            else redact_untrusted_text(str(exc), keep=agy_settings_display_paths(args.settings_path))
        )
        print(f"permissions sync: {detail}", file=sys.stderr)
        return 1
    except PermissionProjectionError as exc:
        # A refused `.cursor/cli.json` may quote its own content (a duplicate key): never echo it.
        if args.include_operator_policy:
            detail = "packaged permission projection refused"
        else:
            keep = [CURSOR_CLI_PERMISSIONS_PATH.as_posix(), CURSOR_PERMISSIONS_SIDECAR_PATH.as_posix()]
            keep += [str(target)] if target is not None else []
            detail = redact_untrusted_text(str(exc), keep=keep)
        print(f"permissions sync: {detail}", file=sys.stderr)
        return 1
    except (OSError, ValueError) as exc:
        detail = "packaged permission sync refused" if args.include_operator_policy else str(exc)
        print(f"permissions sync: {detail}", file=sys.stderr)
        return 1
    rc = 1 if any(result.get("action") == "error" for result in report["results"]) else 0
    if args.emit_json:
        print(json.dumps(report, indent=2), file=sys.stdout)
        return rc
    for result in report["results"]:
        for line in _permissions_sync_lines(result, apply=bool(report["apply"])):
            print(line, file=sys.stdout)
    return rc


def _combined_permissions_sync(
    args: argparse.Namespace, target: Path, servers: list[str] | None
) -> tuple[dict[str, Any], dict[str, Any], int]:
    from workbay_bootstrap.agy_permissions import _compose_packaged_plan, _PackagedPlanContext, _resolve_location
    from workbay_bootstrap.harness_permissions import (
        CURSOR_CLI_PERMISSIONS_PATH,
        PermissionProjectionError,
        PermissionProjectionResult,
        RestrictedSpelling,
        apply_cursor_permissions_sync,
    )
    from workbay_bootstrap.operator_permissions import (
        OperatorPermissionsSyncError,
        _absolute,
        _combined_permissions_lock,
        _PackagedSync,
        _plan_operator_handoff,
        _snapshot,
    )
    from workbay_bootstrap.subcommands import PermissionsSyncError, _sanitize_cursor_sync_receipt, permissions_sync

    settings_path = args.settings_path
    agy = args.harness in {"agy", "agy-cli"}
    if settings_path is not None:
        if not agy:
            problem = "--settings-path applies to --harness agy only"
            raise PermissionsSyncError(problem)
        settings_path = _absolute(settings_path)

    def packaged_sync(*, apply: bool) -> dict[str, Any]:
        return permissions_sync(
            harness=args.harness, target=target, scope=args.scope, servers=servers,
            apply=apply, settings_path=settings_path,
        )

    def operator_sync(packaged: _PackagedSync | None, *, apply: bool) -> tuple[dict[str, Any], int]:
        return _operator_permissions_report(
            harness=args.harness,
            template_path=args.operator_template,
            target=args.target if args.target is not None else target,
            agy_settings_path=settings_path,
            packaged=packaged,
            apply=apply,
        )

    aggregate = None
    if not agy and args.harness != "cursor":
        report = packaged_sync(apply=args.apply)
        if any(result["action"] == "error" for result in report["results"]):
            return report, {
                "results": [],
                "error": {"kind": "packaged_sync_failed", "reason": "The packaged permission projection failed."},
            }, 1
        if args.harness != "all":
            operator_report, rc = operator_sync(None, apply=False)
            return report, operator_report, rc
        aggregate = report

    path = _resolve_location(settings_path).settings_path if agy else target / CURSOR_CLI_PERMISSIONS_PATH

    def compose(before: _Snapshot | None, *, apply: bool) -> tuple[dict[str, Any], dict[str, Any], int]:
        recovery = _plan_operator_handoff(path, before, "agy-cli" if agy else "cursor", args.operator_template)
        composed = _PackagedPlanContext(path, recovery.managed, recovery.desired, recovery.restrictions)
        # Preflight the packaged payload before any operator recovery writes.
        with _compose_packaged_plan(composed):
            if aggregate is None:
                report = packaged_sync(apply=False)
            else:
                report = aggregate
                cursor = next(result for result in report["results"] if result["harness"] == "cursor")
                fields = cursor["projection"]
                projection = PermissionProjectionResult(**{
                    **fields,
                    "restricted_spellings": tuple(RestrictedSpelling(**entry) for entry in fields["restricted_spellings"]),
                })
                sync = apply_cursor_permissions_sync(target, projection)
                cursor.update(action=sync["action"], sync=_sanitize_cursor_sync_receipt(sync, projection.rules))
        if composed.publish is None:
            problem = "missing composed packaged permission plan"
            raise OperatorPermissionsSyncError(problem)
        after = composed.settings_bytes
        if after is None and before is not None:
            after = before.data
        packaged = _PackagedSync(
            path, composed.managed, recovery.managed, before, after, composed.restricted_spellings, recovery.template_before,
        )
        operator_report, rc = operator_sync(packaged, apply=False)
        if apply and rc == 0:
            reconciled = recovery.reconcile()
            report["results"][0]["action"] = composed.publish()
            report["apply"] = True
            operator_report, rc = operator_sync(packaged, apply=True)
            if reconciled and rc == 0:
                operator_report["sidecar_changed"] = True
        return report, operator_report, rc

    try:
        preview = compose(_snapshot(path), apply=False)
    except (OperatorPermissionsSyncError, PermissionProjectionError) as exc:
        if aggregate is None:
            raise
        # The packaged aggregate already compiled. Retain those receipts when
        # reading or rendering native settings or planning the operator projection fails.
        if isinstance(exc, OperatorPermissionsSyncError):
            operator_report, rc = _operator_permissions_refusal(str(exc), exc.exit_code)
        else:
            operator_report, rc = _operator_permissions_refusal(
                "Cursor settings or packaged provenance could not be projected.", 1,
            )
        return aggregate, operator_report, rc
    if args.apply and preview[2] == 0:
        packaged_report, operator_report, _ = preview
        if (
            packaged_report["results"][0]["action"] in {"unchanged", "conflict"}
            and not operator_report["sidecar_changed"]
            and all(result["action"] != "preview" for result in operator_report["results"])
        ):
            packaged_report["apply"] = operator_report["apply"] = True
            return preview
        with _combined_permissions_lock(path) as before:
            return compose(before, apply=True)
    return preview


def _operator_permissions_refusal(reason: str, exit_code: int) -> tuple[dict[str, Any], int]:
    from workbay_bootstrap.operator_permissions import OPERATOR_POLICY_SCHEMA
    from workbay_bootstrap.permission_audit import redact_untrusted_text

    reason = redact_untrusted_text(reason)
    print(f"permissions sync-operator: {reason}", file=sys.stderr)
    return {
        "schema": OPERATOR_POLICY_SCHEMA,
        "results": [],
        "error": {"kind": "usage" if exit_code == 2 else "refused", "reason": reason},
    }, exit_code


def _operator_permissions_report(
    *,
    harness: str,
    template_path: Path | None,
    target: Path | None,
    apply: bool,
    agy_settings_path: Path | None = None,
    packaged: _PackagedSync | None = None,
    include_repo_claude_local: bool = False,
    init_template: bool = False,
) -> tuple[dict[str, Any], int]:
    from workbay_bootstrap.agy_permissions import PermissionLockBusyError
    from workbay_bootstrap.operator_permissions import (
        OPERATOR_POLICY_SCHEMA,
        OperatorPermissionsSyncError,
        _require_boolean_flags,
        apply_operator_permissions_sync,
        init_operator_permissions_template,
    )
    try:
        _require_boolean_flags(apply=apply, include_repo_claude_local=include_repo_claude_local, init_template=init_template)
        if init_template and agy_settings_path is not None:
            reason = "--settings-path requires a sync preview or apply"
            print(f"permissions sync-operator: {reason}", file=sys.stderr)
            return {"schema": OPERATOR_POLICY_SCHEMA, "results": [], "error": {"kind": "usage", "reason": reason}}, 2
        if init_template:
            return init_operator_permissions_template(template_path=template_path), 0
        return apply_operator_permissions_sync(
            harness=harness,
            template_path=template_path,
            target=target,
            apply=apply,
            agy_settings_path=agy_settings_path,
            packaged=packaged,
            include_repo_claude_local=include_repo_claude_local,
        ), 0
    except PermissionLockBusyError as exc:
        print(f"permissions sync-operator: {exc}", file=sys.stderr)
        return {
            "schema": OPERATOR_POLICY_SCHEMA,
            "results": [],
            "error": {"kind": "permission_lock_busy", "reason": str(exc)},
        }, 1
    except OperatorPermissionsSyncError as exc:
        return _operator_permissions_refusal(str(exc), exc.exit_code)


def _combined_permissions_receipt(
    packaged: Mapping[str, Any], operator: Mapping[str, Any], *, alternate: bool
) -> dict[str, Any]:
    """Summarize both phases without exposing native rule text or absolute paths."""
    from workbay_bootstrap.agy_permissions import DEFAULT_AGY_SETTINGS_PATH
    from workbay_bootstrap.harness_permissions import CURSOR_CLI_PERMISSIONS_PATH

    display_paths = {
        "agy-cli": "<settings-path>" if alternate else DEFAULT_AGY_SETTINGS_PATH.as_posix(),
        "cursor": f"<target>/{CURSOR_CLI_PERMISSIONS_PATH.as_posix()}",
        "claude-code": "<target>/.claude/settings.json",
    }
    results = []
    for result in packaged["results"]:
        harness, action = result["harness"], result["action"]
        projection = result.get("projection") or {}
        sync = result.get("sync") or {}
        receipt = {
            "harness": harness,
            "action": action,
            "path": display_paths.get(harness),
            "projection_status": result.get("projection_status"),
            "projected_counts": {tier: len(entries) for tier, entries in projection.get("rules", {}).items()},
            "warning_count": len(sync.get("warnings", projection.get("warnings", ()))),
        }
        if harness == "agy-cli":
            for verb in ("added", "removed"):
                receipt[f"{verb}_counts"] = dict(Counter(entry["effect"] for entry in sync.get(verb, ())))
            receipt["skipped_counts"] = dict(Counter(entry["workbay_effect"] for entry in sync.get("preserved_stricter", ())))
            receipt["blast_radius_warning"] = bool(sync.get("blast_radius_warning"))
        elif harness == "cursor":
            for verb in ("added", "removed"):
                receipt[f"{verb}_counts"] = {tier: len(entries) for tier, entries in sync.get(verb, {}).items()}
            receipt["conflicts"] = [
                {
                    "kind": "cursor_allow_conflicts_with_packaged_restriction",
                    "rule_id": hashlib.sha256(entry["rule_id"].encode("utf-8")).hexdigest(),
                    "effect": entry["effect"],
                    "owner": entry.get("owner", "packaged" if entry["managed"] else "user"),
                }
                for entry in sync.get("conflicts", ())
            ]
        if action == "compiled" and receipt["projection_status"] == "unsupported_by_harness":
            receipt["action"] = "unsupported_by_harness"
        results.append(receipt)
    return {
        "harness": packaged["harness"],
        "apply": packaged["apply"],
        "scope": packaged["scope"],
        "target": "<target>",
        "results": results,
        "operator_permissions": operator,
    }


def _private_permissions_lines(result: Mapping[str, Any], *, prefix: str = "") -> list[str]:
    path = f" — {result['path']}" if result.get("path") else ""
    lines = [f"{prefix}{result['harness']}: {result['action']}{path}"]
    for verb in ("projected", "added", "removed", "skipped"):
        for tier, count in result.get(f"{verb}_counts", {}).items():
            lines.append(f"  {verb} {tier} {count}")
    for code in dict.fromkeys(note["code"] for note in result.get("notes", ())):
        lines.append(f"  {code}")
    if omitted := result.get("omitted_ask_rules"):
        lines.append(f"  ask rules omitted: {len(omitted)}")
    for conflict in result.get("conflicts", ()):
        lines.append(f"  {conflict['kind']} ({conflict['owner']} allow, {conflict['effect']} rule {conflict['rule_id']})")
    if count := result.get("warning_count"):
        lines.append(f"  packaged projection warnings: {count}")
    if result.get("blast_radius_warning"):
        lines.append("  scope 'all' projects repo-local shell and file rules into machine-global Antigravity settings.")
    return lines


def _operator_permissions_lines(report: Mapping[str, Any]) -> list[str]:
    if "template_path" in report and "action" in report:
        return [f"operator template: {report['action']} — {report['template_path']}"]
    if report.get("error", {}).get("kind") == "packaged_sync_failed":
        return ["operator permissions: skipped because the packaged permission projection failed."]
    return [line for result in report["results"] for line in _private_permissions_lines(result, prefix="operator ")]


def _run_operator_permissions_sync(args: argparse.Namespace) -> int:
    report, rc = _operator_permissions_report(
        harness=args.harness,
        template_path=args.template,
        target=args.target,
        apply=args.apply,
        agy_settings_path=args.settings_path,
        include_repo_claude_local=args.include_repo_claude_local,
        init_template=args.init_template,
    )
    if args.emit_json:
        print(json.dumps(report, indent=2), file=sys.stdout)
    else:
        for line in _operator_permissions_lines(report):
            print(line, file=sys.stdout)
    return rc


def _permissions_sync_lines(result: Mapping[str, Any], *, apply: bool) -> list[str]:
    """Human-readable lines for one ``permissions sync`` result; projected lines name the policy source."""
    harness = result["harness"]
    action = result["action"]
    source = result.get("policy_source") or "-"
    if action == "error":
        return [f"{harness}: error — {result['reason']} (policy {source})"]
    if action == "compiled":
        projection = result["projection"]
        if result["projection_status"] != "projected":
            gaps = ", ".join(projection.get("capability_gaps") or ())
            return [f"{harness}: unsupported_by_harness ({result['reason']}; gaps: {gaps or 'none'})"]
        counts = " ".join(f"{tier}={len(rules)}" for tier, rules in projection["rules"].items())
        target = projection.get("target_path") or "-"
        return [f"{harness}: projected to {target} (scope {projection['scope']}; {counts}; policy {source})"]
    if harness == "claude-code":
        lines = [
            f"claude-code: {result['status']} — {result['target_path']} "
            f"(preview only; `workbay repair` writes it; policy {source})"
        ]
        for tier, rules in (result.get("missing") or {}).items():
            lines.extend(f"  missing {tier} {rule}" for rule in rules)
        if result.get("detail"):
            lines.append(f"  {result['detail']}")
        return lines
    sync = result["sync"]
    if harness == "agy-cli":
        lines = [f"agy-cli: {action} — {sync['settings_path']} (scope {sync['scope']}; policy {source})"]
        lines.extend(f"  + {entry['effect']} {entry['rule']}" for entry in sync["added"])
        lines.extend(f"  - {entry['effect']} {entry['rule']} ({entry['reason']})" for entry in sync["removed"])
        lines.extend(f"  warning: {warning['message']}" for warning in sync["warnings"])
    else:
        lines = [f"{harness}: {action} — {sync['path']} (policy {source})"]
        for verb, entries in (("+", sync["added"]), ("-", sync["removed"])):
            lines.extend(f"  {verb} {tier} {rule}" for tier, rules in entries.items() for rule in rules)
        lines.extend(f"  warning: {warning}" for warning in sync["warnings"])
    if action == "preview" and not apply:
        lines.append("  preview only: re-run with --apply to write.")
    return lines


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "install":
        from workbay_bootstrap.install_receipt import (
            InstallExecutionError,
            InstallPreflightError,
        )

        target = args.target.resolve()
        hook_kwargs = merge_hook_opt_ins(
            profile=args.hooks,
            explicit=_explicit_hook_flags(args),
        )
        try:
            mcp_servers = (
                "default"
                if not args.no_mcp_servers and args.mcp_servers in (None, "default")
                else _resolve_mcp_servers(args.mcp_servers, no_servers=args.no_mcp_servers)
            )
            manifest = _run_with_tracked_change_report(
                install,
                as_json=args.as_json,
                target=target,
                remote_url=args.remote_url,
                remote_ref=(args.remote_ref or DEFAULT_REMOTE_REF) if args.source == "git_overlay" else args.remote_ref,
                source=args.source,
                mcp_servers=mcp_servers,
                with_codebase_graph=args.with_codebase_graph,
                inherit_mcp_servers=args.mcp_servers is None and not args.no_mcp_servers,
                on_mcp_preserved=None if args.as_json else _report_preserved_mcp,
                plugin_overrides=args.plugin_overrides,
                reset_overrides=args.reset_overrides,
                backup_overrides=args.backup,
                enforce_required_surfaces=not args.no_enforce_required_surfaces,
                profile=args.profile,
                inherit_hook_opt_ins=args.hooks is None,
                install_claude_stop_hook_local=hook_kwargs.get("install_claude_stop_hook_local", False),
                install_codex_stop_hook=hook_kwargs.get("install_codex_stop_hook", False),
                install_vscode_stop_hook=hook_kwargs.get("install_vscode_stop_hook", False),
                install_grok_stop_hook=hook_kwargs.get("install_grok_stop_hook", False),
                install_claude_reinject_hook_local=hook_kwargs.get("install_claude_reinject_hook_local", False),
                install_codex_ensure_agent_surfaces_hook=hook_kwargs.get(
                    "install_codex_ensure_agent_surfaces_hook", False
                ),
                install_vscode_ensure_agent_surfaces_hook=hook_kwargs.get(
                    "install_vscode_ensure_agent_surfaces_hook", False
                ),
                install_grok_ensure_agent_surfaces_hook=hook_kwargs.get(
                    "install_grok_ensure_agent_surfaces_hook", False
                ),
                no_embeddings=args.no_embeddings,
                allow_member_skew=args.allow_member_skew,
                execution_mode=args.execution_mode,
                embeddings_mode=(
                    "verified" if args.with_embeddings else ("disabled" if args.no_embeddings else "unspecified")
                ),
                force_reuse_state=args.force_reuse_state,
                harnesses=args.harnesses,
            )
        except (InstallExecutionError, InstallPreflightError) as exc:
            print(str(exc), file=sys.stderr)
            return 1 if exc.failure_class == "system" else 2
        except InvalidHarnessError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        except (OSError, RuntimeError, ValueError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        if args.as_json:
            print(json.dumps(manifest, indent=2), file=sys.stdout)
            return 0
        source_kind = manifest.get("source_kind") or "git_overlay"
        if source_kind == "package":
            print(
                f"installed workbay-system overlay: workbay-system=={manifest['package_version']} -> {args.target}",
                file=sys.stdout,
            )
        elif source_kind == "worktree":
            print(
                f"installed workbay-system overlay: worktree@{manifest.get('remote_sha') or 'unknown'} -> {args.target}",
                file=sys.stdout,
            )
        else:
            remote_url = args.remote_url or manifest.get("remote_url", DEFAULT_REMOTE_URL)
            print(
                f"installed workbay-system overlay: {remote_url}@{manifest['remote_sha']} -> {args.target}",
                file=sys.stdout,
            )
        if isinstance(manifest.get("override_backup_path"), str):
            print(f"override backup: {manifest['override_backup_path']}", file=sys.stdout)
        if isinstance(manifest.get("state_backup_path"), str):
            print(f"state backup: {manifest['state_backup_path']}", file=sys.stdout)
        _print_local_precedence_skips(manifest, target)
        installed_servers = manifest.get("mcp_servers")
        _advise_optional_mcp_availability(target, installed_servers if isinstance(installed_servers, list) else None)
        _print_tracked_change_report(args.target, manifest)
        return 0

    if args.command in ("clean", "gc"):
        from workbay_bootstrap.subcommands import clean_overlay

        if args.dry_run:
            dry_run, apply = True, False
        elif args.yes:
            dry_run, apply = False, True
        else:
            dry_run, apply = True, False
            print(
                "overlay clean: dry-run (pass --yes to apply)",
                file=sys.stderr,
            )
        try:
            result = clean_overlay(
                target=args.target.resolve(),
                dry_run=dry_run,
                apply=apply,
            )
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        for line in result.get("lines") or []:
            print(line, file=sys.stdout)
        return 0

    if args.command == "status":
        try:
            summary = status(target=_resolve_target(args.target))
        except (FileNotFoundError, ValueError, BootstrapManifestValidationError, RuntimeError) as exc:
            # A ledger this build refuses to READ (torn JSON, invalid
            # stack_source) must refuse cleanly, not traceback: same handler
            # triple `update` already uses. RuntimeError covers a dual-imported
            # BootstrapManifestValidationError (src vs site-packages).
            print(str(exc), file=sys.stderr)
            return 1
        sys.stdout.write(summary)
        return 0

    if args.command == "doctor":
        target = _resolve_target(args.target)
        try:
            if args.only_telemetry:
                # Telemetry-freshness facets only, decoupled from overlay-drift
                # facets (internal / OBS-08).
                findings = doctor_telemetry(target)
            else:
                findings = doctor(
                    target=target,
                    mcp_servers=_resolve_mcp_servers(args.mcp_servers),
                    plugin_overrides=args.plugin_overrides,
                    include_embedding_state=True,
                )
        except FileNotFoundError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        # Most informational notes and advisory warnings do not affect the
        # exit code. These warnings do gate it: the transport is incompatible
        # or unprobed, or historical embedding coverage needs backfilling.
        gating_warning_kinds = {
            "local_incompatible",
            "local_unprobed",
            "embedding_backfill_gap",
            "mcp_launch_readiness",
            "mcp_embedding_readiness",
        }
        notes = [
            f
            for f in findings
            if f.get("severity") == "info"
            or (f.get("severity") == "warning" and f.get("kind") not in gating_warning_kinds)
        ]
        actionable = [f for f in findings if f not in notes]

        def _line(f: dict[str, str]) -> str:
            # Older facets carry remediation text under 'detail'; newer ones
            # (mcp config, hook coherence, grok) under 'message'.
            detail = f.get("detail") or f.get("message")
            return f"{f['kind']}: {f['path']}" + (f" — {detail}" if detail else "")

        for f in actionable:
            prefix = "warning " if f.get("severity") == "warning" else ""
            print(prefix + _line(f), file=sys.stdout)
        for f in notes:
            prefix = "warning" if f.get("severity") == "warning" else "note"
            print(f"{prefix} {_line(f)}", file=sys.stdout)
        if not actionable:
            print("doctor: no drift detected.", file=sys.stdout)
            return 0
        return 1

    if args.command == "permissions-audit":
        from workbay_bootstrap.permission_audit import run_permissions_audit

        return run_permissions_audit(
            _resolve_target(args.target),
            emit_json=bool(args.emit_json),
            propose_path=args.propose,
            harness=args.harness,
            agy_settings_path=args.agy_settings_path,
        )

    if args.command == "permissions":
        if args.permissions_command == "sync-operator":
            return _run_operator_permissions_sync(args)
        return _run_permissions_sync(args)

    if args.command == "update":
        try:
            manifest = _run_with_tracked_change_report(
                update,
                as_json=args.as_json,
                target=args.target,
                remote_ref=args.remote_ref,
                remote_url=args.remote_url,
                mcp_servers=_resolve_mcp_servers(args.mcp_servers),
                plugin_overrides=args.plugin_overrides,
                reset_overrides=args.reset_overrides,
                backup_overrides=args.backup,
                enforce_required_surfaces=not args.no_enforce_required_surfaces,
                adopt_redundant=not args.no_adopt_redundant,
                allow_member_skew=args.allow_member_skew,
            )
        except (FileNotFoundError, ValueError, BootstrapManifestValidationError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        if args.as_json:
            print(json.dumps(manifest, indent=2), file=sys.stdout)
            return 0
        update_kind = manifest.get("source_kind") or "git_overlay"
        if update_kind == "package":
            print(
                f"update: refreshed overlay from workbay-system=={manifest['package_version']}.",
                file=sys.stdout,
            )
        elif update_kind == "worktree":
            print(
                f"update: refreshed worktree overlay at HEAD (sha={str(manifest.get('remote_sha') or 'unknown')[:12]}).",
                file=sys.stdout,
            )
        else:
            print(
                f"update: refreshed overlay at {manifest['remote_ref']} (sha={manifest['remote_sha'][:12]}).",
                file=sys.stdout,
            )
        if isinstance(manifest.get("override_backup_path"), str):
            print(f"override backup: {manifest['override_backup_path']}", file=sys.stdout)
        for path in manifest.get("adopted_redundant") or []:
            print(
                f"adopted redundant local surface: {path} (identical to payload; backup under .workbay/backup/)",
                file=sys.stdout,
            )
        _print_local_precedence_skips(manifest, args.target.resolve())
        _print_tracked_change_report(args.target, manifest)
        return 0

    if args.command == "apply-hooks":
        if args.hooks == "recorded":
            print(
                "--hooks recorded is valid only on repair",
                file=sys.stderr,
            )
            return 2
        hook_kwargs = merge_hook_opt_ins(
            profile=args.hooks,
            explicit=_explicit_hook_flags(args),
        )
        if not any(hook_kwargs.values()):
            # BR-H7-01 / BR-H8-01 / CLM-05: none is a no-op. Do not claim a
            # ledger write — the target is not opened.
            print(
                "apply-hooks: --hooks none; left managed adapters unchanged.",
                file=sys.stdout,
            )
            return 0
        try:
            manifest = apply_hooks(
                target=_resolve_target(args.target),
                install_claude_stop_hook_local=hook_kwargs.get("install_claude_stop_hook_local", False),
                install_codex_stop_hook=hook_kwargs.get("install_codex_stop_hook", False),
                install_vscode_stop_hook=hook_kwargs.get("install_vscode_stop_hook", False),
                install_grok_stop_hook=hook_kwargs.get("install_grok_stop_hook", False),
                install_claude_reinject_hook_local=hook_kwargs.get("install_claude_reinject_hook_local", False),
                install_codex_ensure_agent_surfaces_hook=hook_kwargs.get(
                    "install_codex_ensure_agent_surfaces_hook", False
                ),
                install_vscode_ensure_agent_surfaces_hook=hook_kwargs.get(
                    "install_vscode_ensure_agent_surfaces_hook", False
                ),
                install_grok_ensure_agent_surfaces_hook=hook_kwargs.get(
                    "install_grok_ensure_agent_surfaces_hook", False
                ),
            )
        except (FileNotFoundError, ValueError, RuntimeError) as exc:
            print(str(exc), file=sys.stderr)
            return 1
        applied = [
            entry.get("opt_in_flag")
            for entry in (manifest.get("configs") or [])
            if isinstance(entry, dict) and entry.get("kind") == "hook_adapter"
        ]
        print(
            f"apply-hooks: recorded {len(applied)} managed adapter(s) in manifest.",
            file=sys.stdout,
        )
        return 0

    if args.command == "provision-embeddings":
        from workbay_bootstrap.embedding_provision import (
            EmbeddingProvisionError,
            maybe_provision_embeddings,
        )

        try:
            warnings = maybe_provision_embeddings(args.target.resolve())
        except EmbeddingProvisionError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        for line in warnings:
            print(line, file=sys.stderr)
        print(
            f"provision-embeddings: wrote {args.target.resolve() / '.workbay/embedding.env'}",
            file=sys.stdout,
        )
        return 0

    if args.command == "embeddings":
        print(
            "workbay-bootstrap embeddings is deprecated; use `workbay embeddings` "
            "from the worktree root instead (no --target; cwd is the gate root).",
            file=sys.stderr,
        )
        from workbay_bootstrap.embedding_provision import run_embeddings_cli

        target = (args.target if args.target is not None else Path.cwd()).resolve()
        return run_embeddings_cli(
            target,
            status=args.status,
            enable=args.enable,
            disable=args.disable,
        )

    if args.command == "repair":
        target = _resolve_target(args.target)
        if args.hooks in {"repo", "all"}:
            hook_kwargs = merge_hook_opt_ins(profile=args.hooks)
            try:
                apply_hooks(target=target, **hook_kwargs)
            except (FileNotFoundError, ValueError, RuntimeError) as exc:
                print(str(exc), file=sys.stderr)
                return 1
        elif args.hooks == "recorded":
            from workbay_bootstrap.subcommands import (
                _load_manifest,
                _preserved_hook_opt_ins,
            )

            try:
                preserved = _preserved_hook_opt_ins(_load_manifest(target))
            except FileNotFoundError:
                preserved = {}
            except (ValueError, RuntimeError) as exc:
                # repair is the remediation command; it must report the ledger
                # defect it detects instead of dying in the reader.
                # RuntimeError covers BootstrapManifestValidationError even
                # when two copies of install.py are loaded (src vs site-packages).
                print(str(exc), file=sys.stderr)
                return 1
            if preserved:
                try:
                    apply_hooks(target=target, **preserved)
                except (FileNotFoundError, ValueError, RuntimeError) as exc:
                    print(str(exc), file=sys.stderr)
                    return 1
        try:
            report = repair(
                target=target,
                force_dirty=args.force_dirty,
                mcp_servers=_resolve_managed_servers(target, args.mcp_servers),
                plugin_overrides=args.plugin_overrides,
                adopt_stale_local=args.adopt_stale_local,
                replace_local=args.replace_local,
                materialize_managed=args.materialize_managed,
                no_embeddings=args.no_embeddings,
                with_remote=args.with_remote,
                no_remote=args.no_remote,
                skip_hook_adapter_drift=args.hooks == "none",
            )
        except FileNotFoundError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        except RepairModeError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        except (ValueError, BootstrapManifestValidationError, RuntimeError) as exc:
            # RepairModeError keeps exit 2; a ledger the reader refuses is a
            # plain refusal (exit 1), never a traceback. RuntimeError covers
            # a dual-imported BootstrapManifestValidationError (src vs
            # site-packages) that would otherwise escape as a traceback.
            print(str(exc), file=sys.stderr)
            return 1
        for f in report["repaired"]:
            print(f"repaired {f['kind']}: {f['path']}", file=sys.stdout)
        for f in report["skipped"]:
            # A skip that carries its own reason prints it: --force-dirty
            # only overwrites dirty surfaces and cannot fix those skips.
            reason = "; ".join(str(f[key]) for key in ("message", "detail") if f.get(key))
            if reason:
                suffix = f" ({reason})"
            elif f.get("kind") == "install_step_repair_skipped":
                suffix = ""
            else:
                suffix = " (re-run with --force-dirty to overwrite)"
            print(f"skipped {f['kind']}: {f['path']}{suffix}", file=sys.stdout)
        if not report["repaired"] and not report["skipped"]:
            print("repair: no drift detected.", file=sys.stdout)
        return 0

    if args.command == "validate-overrides":
        import yaml

        try:
            validate_overrides(override_root=args.override_root)
        except (OSError, ValueError, yaml.YAMLError) as exc:
            print(str(exc), file=sys.stderr)
            return 2
        return 0

    if args.command == "overrides":
        from workbay_bootstrap.overrides import (
            OverridesError,
            accept_upstream,
            overrides_status,
            relock,
        )

        if args.overrides_command == "status":
            try:
                report = overrides_status(target=args.target, plugin_overrides=args.plugin_overrides)
            except OverridesError as exc:
                print(f"overrides status: {exc}", file=sys.stderr)
                return 1
            if args.as_json:
                print(json.dumps(report, indent=2), file=sys.stdout)
            else:
                print(f"override root: {report['override_root']}", file=sys.stdout)
                for row in report["components"]:
                    print(
                        f"  {row['component_kind']} {row['name']}: mode={row['mode']} status={row['status']}",
                        file=sys.stdout,
                    )
            return 0

        if args.overrides_command == "relock":
            try:
                receipt = relock(
                    target=args.target,
                    plugin_overrides=args.plugin_overrides,
                    force=args.force,
                )
            except OverridesError as exc:
                print(f"overrides relock: {exc}", file=sys.stderr)
                return 1
            if not receipt["updated"]:
                print(
                    "overrides relock: digests already match on-disk content.",
                    file=sys.stdout,
                )
            else:
                for row in receipt["updated"]:
                    print(
                        f"relocked {row['skill']} ({row['mode']}): "
                        f"{row['previous_upstream_digest']} -> "
                        f"{row['new_upstream_digest']}",
                        file=sys.stdout,
                    )
                print(f"next: {receipt['next_command']}", file=sys.stdout)
            return 0

        if args.overrides_command == "accept-upstream":
            try:
                receipt = accept_upstream(
                    target=args.target,
                    skill=args.skill,
                    plugin_overrides=args.plugin_overrides,
                    force=args.force,
                )
            except OverridesError as exc:
                print(f"overrides accept-upstream: {exc}", file=sys.stderr)
                return 1
            print(
                f"accepted upstream for {receipt['skill']} "
                f"({receipt['previous_upstream_digest']} -> "
                f"{receipt['new_upstream_digest']}); "
                f"next: {receipt['next_command']}",
                file=sys.stdout,
            )
            return 0

    if args.command == "refresh-native-launchers":
        from workbay_bootstrap.subcommands import refresh_native_launchers

        receipt = refresh_native_launchers(target=args.target, check=args.check)
        if args.as_json:
            print(json.dumps(receipt, indent=2), file=sys.stdout)
        else:
            reason = f" ({receipt['reason']})" if receipt["reason"] else ""
            print(
                f"refresh-native-launchers: {receipt['status']} at {receipt['target']}{reason}",
                file=sys.stdout if receipt["ok"] else sys.stderr,
            )
        return 0 if receipt["ok"] else 1 if receipt["status"] in {"stale", "interrupted"} else 2

    if args.command == "refresh-lifecycle":
        from workbay_bootstrap.lifecycle_surfaces import refresh_lifecycle

        receipt = refresh_lifecycle(target=args.target, check=args.check)
        if args.as_json:
            print(json.dumps(receipt, indent=2), file=sys.stdout)
        else:
            reason = f" ({receipt['reason']})" if receipt["reason"] else ""
            print(
                f"refresh-lifecycle: {receipt['status']} at {receipt['target']}{reason}",
                file=sys.stdout if receipt["ok"] else sys.stderr,
            )
        return 0 if receipt["ok"] else 1 if receipt["status"] in {"stale", "interrupted"} else 2

    if args.command == "provision-configured-hooks":
        from workbay_bootstrap.configured_hooks import provision_configured_hooks

        # Leave path validation to the provisioner, including rejection of
        # relative paths, symlinks, and parent traversal before any writes.
        receipt = provision_configured_hooks(target=args.target, check=args.check)
        if args.as_json:
            print(json.dumps(receipt, indent=2), file=sys.stdout)
        else:
            reason = f" ({receipt['reason']})" if receipt["reason"] is not None else ""
            print(
                f"provision-configured-hooks: {receipt['status']} at {receipt['target']}{reason}",
                file=sys.stdout if receipt["ok"] else sys.stderr,
            )
        if receipt["ok"]:
            return 0
        return 1 if receipt["status"] == "missing" else 2

    if args.command == "provision-hook-helpers":
        from workbay_bootstrap.hook_helpers import provision_hook_helpers

        # Preserve the caller's path so the provisioner can reject symlinks and
        # nonabsolute paths before touching any consumer files.
        receipt = provision_hook_helpers(target=args.target, helper=args.helper, check=args.check)
        if args.as_json:
            print(json.dumps(receipt, indent=2), file=sys.stdout)
        else:
            reason = f" ({receipt['reason']})" if receipt["reason"] is not None else ""
            print(
                f"provision-hook-helpers: {receipt['status']}: {receipt['helper']} at {receipt['target']}{reason}",
                file=sys.stdout if receipt["ok"] else sys.stderr,
            )
        if receipt["ok"]:
            return 0
        return 1 if receipt["status"] == "missing" else 2

    if args.command == "adopt-worktree":
        from workbay_bootstrap.adopt import adopt_worktree
        from workbay_bootstrap.worktree import WorktreeError

        target = args.target if args.target is not None else Path.cwd()
        try:
            receipt: dict[str, Any] = adopt_worktree(target=target, primary=args.primary, check=args.check)
        except WorktreeError as exc:
            print(f"adopt-worktree: {exc}", file=sys.stderr)
            return 1

        if args.as_json:
            print(json.dumps(receipt, indent=2), file=sys.stdout)
        elif args.check:
            if receipt["ok"]:
                print("adopt-worktree: no drift detected.", file=sys.stdout)
            else:
                for entry in receipt["drift"]:
                    print(f"drift: {entry}", file=sys.stdout)
        elif receipt["adopted"]:
            print(
                f"adopt-worktree: adopted overlay from {receipt['primary']}.",
                file=sys.stdout,
            )
        else:
            print(f"adopt-worktree: no-op ({receipt['reason']}).", file=sys.stdout)

        if args.check and not receipt["ok"]:
            return 1
        return 0

    if args.command == "bootstrap-surfaces":
        from workbay_bootstrap.bootstrap_surfaces import bootstrap_surfaces

        target = args.target if args.target is not None else Path.cwd()
        receipt = bootstrap_surfaces(target=target, primary=args.primary)

        if args.as_json:
            print(json.dumps(receipt, indent=2), file=sys.stdout)
        elif receipt["ok"]:
            print(
                f"bootstrap-surfaces: emitted surfaces into {receipt['target']}.",
                file=sys.stdout,
            )
        else:
            print(
                f"bootstrap-surfaces: skipped ({receipt['skipped']}).",
                file=sys.stderr,
            )
        return 0 if receipt["ok"] else 1

    if args.command == "mcp-sync":
        try:
            servers = _resolve_managed_servers(
                args.target,
                args.mcp_servers,
                active_flags=_collect_mcp_opt_in_flags(args),
            )
        except (FileNotFoundError, json.JSONDecodeError) as exc:
            print(f"mcp-sync: --mcp-servers: {exc}", file=sys.stderr)
            return 2
        if servers is None and args.mcp_servers is not None:
            print(
                "mcp-sync: --mcp-servers must resolve to a server mapping.",
                file=sys.stderr,
            )
            return 2
        try:
            report = sync_mcp_configs(
                args.target,
                servers,
                surfaces=tuple(args.surfaces),
                check_only=args.check,
                prune_removed_managed=args.prune_removed_managed,
                after_sync=(lambda pinned: _advise_optional_mcp_availability(pinned.path, servers, dir_fd=pinned.fd))
                if servers is not None
                else None,
            )
        except (FileNotFoundError, _ManagedMcpSpecUnavailable) as exc:
            print(f"mcp-sync: {exc}", file=sys.stderr)
            return 2
        if args.emit_json:
            print(json.dumps(_sync_report_to_dict(report), indent=2))
        else:
            _print_sync_report(report, check_only=args.check)
        return report.exit_code

    # argparse with required=True prevents this branch from being reachable.
    parser.error(f"unknown command: {args.command!r}")
    return 2  # pragma: no cover


def _sync_report_to_dict(report: SyncReport) -> dict[str, Any]:
    return {
        "surfaces": [
            {
                "name": s.name,
                "path": s.path,
                "drift": s.drift,
                "action": s.action,
            }
            for s in report.surfaces
        ],
        "preserved_third_party": list(report.preserved_third_party),
        "pruned_managed": list(report.pruned_managed),
        "ledger_mcp_servers": list(report.ledger_mcp_servers),
        "exit_code": report.exit_code,
    }


def _print_sync_report(report: SyncReport, *, check_only: bool) -> None:
    mode = "check" if check_only else "apply"
    print(f"mcp-sync ({mode}):")
    for s in report.surfaces:
        marker = "*" if s.drift else " "
        print(f"  {marker} {s.name:<7} {s.path:<22} {s.action}")
    if report.preserved_third_party:
        print(f"  preserved third-party: {', '.join(report.preserved_third_party)}")
    if report.pruned_managed:
        print(f"  pruned removed-managed: {', '.join(report.pruned_managed)}")
    if not check_only and report.ledger_mcp_servers:
        print(f"  ledger mcp_servers: {', '.join(report.ledger_mcp_servers)}")


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
