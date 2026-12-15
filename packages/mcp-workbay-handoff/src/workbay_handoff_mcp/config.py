from __future__ import annotations

import json
import logging
import os
import subprocess
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

from workbay_protocol import resolve_env_alias
from workbay_protocol.paths import InstallerOwnedStateError, WorkspaceStatePaths, assert_not_installer_owned
from workbay_protocol.state_layout import resolve_state_layout

_DEFAULT_CLOSE_CHECK_COMMAND_TIMEOUT_SECONDS = 600

_DEFAULT_TOOL_PROFILE = "all"
_VALID_TOOL_PROFILES = ("all",)
_GIT_SUBPROCESS_TIMEOUT_SECONDS = 5


class ConsumerRootResolutionError(RuntimeError):
    """Raised when packaged consumer startup cannot infer a git-backed root."""


class EmbeddingConfigRootDeferred(RuntimeError):
    """Worktree discovery must wait until the current write transaction ends."""


def _resolve_runtime_path(path_value: str | Path, *, workspace_root: Path) -> Path:
    """Resolve config paths relative to the runtime workspace root.

    Explicit relative paths from harness config should anchor at the
    declared workspace root so relative exports directories resolve consistently
    when the server is launched from a different directory.
    """
    candidate = Path(path_value).expanduser()
    if not candidate.is_absolute():
        candidate = workspace_root / candidate
    return candidate.resolve()


def _resolve_primary_worktree_root(start_dir: Path) -> Path | None:
    """Resolve the primary git worktree root from a starting directory.

    Uses ``git rev-parse --git-common-dir`` to find the shared ``.git``
    location across all linked worktrees of the same physical repository,
    then walks one level up to the primary worktree root.

    The probe is told which repo to look at (``git -C <start_dir>``) rather
    than asking ambient environment state. Ambient ``GIT_DIR`` /
    ``GIT_COMMON_DIR`` / ``GIT_WORK_TREE`` are stripped so an outer git
    invocation cannot redirect discovery to another repository. That strip
    set is shared with ``resolve_lane_python``: the two must change together
    or the parity pin reddens.

    Returns ``None`` when git is not available, when the start directory is
    not inside a git repository, or when the resolved common dir does not
    point at a recognisable ``.git`` directory.

    The output of ``git rev-parse --git-common-dir`` is documented to be
    relative to the cwd of the git invocation when the call is made from the
    primary worktree (typically ``.git``) and an absolute path when called
    from a linked worktree (the absolute path of the primary's ``.git``
    directory). The two cases are normalised here so callers always receive
    the primary worktree's root directory.
    """
    if not start_dir.exists():
        return None
    try:
        clean_env = os.environ.copy()
        for key in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE"):
            clean_env.pop(key, None)
        proc = subprocess.run(
            ["git", "-C", str(start_dir), "rev-parse", "--git-common-dir"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_GIT_SUBPROCESS_TIMEOUT_SECONDS,
            env=clean_env,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    raw = proc.stdout.strip()
    if not raw:
        return None
    common_path = Path(raw)
    if not common_path.is_absolute():
        # Relative paths are relative to the cwd of the git invocation, which
        # is start_dir.
        common_path = (start_dir / common_path).resolve()
    else:
        common_path = common_path.resolve()
    if common_path.name == ".git":
        return common_path.parent
    # Defensive: a bare repo or unusual layout returned a non-".git" path.
    # Use it as-is rather than guessing at a parent that may not be a
    # checkout root.
    return common_path


@dataclass(frozen=True)
class RuntimeConfig:
    workspace_root: Path
    state_dir: Path
    db_path: Path
    exports_dir: Path
    artifact_db_path: Path
    artifact_index_min_bytes: int = 4096
    artifact_index_min_lines: int = 80
    tool_profile: str = _DEFAULT_TOOL_PROFILE
    tool_roster_policy: str = "all"
    # internal/5c: feature flag for the two-state finding lifecycle
    # (``open -> resolved_on_branch -> integrated``). Defaulted to True in
    # implementation note now that the backfill script has landed and consumers have
    # absorbed the new ``status`` values. Override to ``False`` via
    # ``finding_lifecycle_states_enabled=False`` kwarg or
    # ``WORKBAY_HANDOFF_FINDING_LIFECYCLE_STATES=0`` to fall back to the legacy
    # one-state ``fixed`` close behavior during regressions.
    finding_lifecycle_states_enabled: bool = True
    # implementation note D2: when True (default), ``task-finish`` runs a bounded
    # ``archive --operation reap`` + ``reap_done`` sweep after close.
    # ``task_finish`` reads ``WORKBAY_HANDOFF_TASK_FINISH_AUTO_REAP`` directly;
    # this field mirrors that env for MCP doctor/runtime surfaces.
    task_finish_auto_reap_enabled: bool = True
    # E7 close-check verification gate. ``close_check_required_commands`` are shell
    # commands run fail-closed during ``handoff_close_check(enforce=True)``; any
    # non-zero / un-launchable / timed-out command blocks the close. Override via
    # ``WORKBAY_HANDOFF_CLOSE_CHECK_REQUIRED_COMMANDS`` as either a JSON array
    # (``["make check-all"]``) or a newline-separated list (NOT comma-separated).
    # Default empty = today's evidence-only behavior (no execution). The per-command
    # timeout (seconds) overrides via
    # ``WORKBAY_HANDOFF_CLOSE_CHECK_COMMAND_TIMEOUT_SECONDS``. See
    # docs/guides/close-check-verification-commands.md.
    close_check_required_commands: tuple[str, ...] = ()
    close_check_command_timeout_seconds: int = _DEFAULT_CLOSE_CHECK_COMMAND_TIMEOUT_SECONDS
    state_workspace_root: Path | None = None
    git_workspace_root: Path | None = None

    def __post_init__(self) -> None:
        if self.tool_profile not in _VALID_TOOL_PROFILES:
            raise ValueError(f"Invalid tool_profile: {self.tool_profile!r}")
        if self.state_workspace_root is None:
            object.__setattr__(self, "state_workspace_root", self.workspace_root)
        if self.git_workspace_root is None:
            object.__setattr__(self, "git_workspace_root", self.workspace_root)

    @cached_property
    def embedding_config_root(self) -> Path:
        """Retain the pin directory for this runtime, never the pin values.

        Resolve the worktree before inference when a pin already exists.
        If publication finds a pin before discovery has succeeded, defer the
        check until Git can run. A failed probe never caches a nested fallback.
        """
        from .embedding_env import probe_embedding_workspace_root

        caller = self.git_workspace_root or self.workspace_root
        # A non-repository may contain an empty .git directory (for
        # example during initialization). Only a gitfile or an admin
        # directory with HEAD can identify an enclosing checkout.
        if not any(
            (path / ".git").is_file() or (path / ".git" / "HEAD").is_file()
            for path in (caller, *caller.parents)
        ):
            return caller

        from .shared_schema import process_holds_write_lock

        if process_holds_write_lock():
            raise EmbeddingConfigRootDeferred("embedding worktree discovery requires Git outside the write lock")
        root = probe_embedding_workspace_root(caller)
        if root is None:
            raise OSError("could not locate the embedding worktree")
        return root

    @property
    def compaction_config_root(self) -> Path:
        """Root used for compaction contracts and overlay settings.

        ``workspace_root`` intentionally collapses linked worktrees to the
        primary checkout so all worktrees share one handoff DB. Compaction
        threshold overlays are source/config files, so they must resolve
        from the calling git worktree when one is known.
        """
        return self.git_workspace_root or self.workspace_root

    @classmethod
    def for_workspace(
        cls,
        workspace_root: str | Path,
        *,
        state_dir: str | Path | None = None,
        exports_dir: str | Path | None = None,
        tool_profile: str | None = None,
        tool_roster_policy: str | None = None,
        finding_lifecycle_states_enabled: bool | None = None,
        task_finish_auto_reap_enabled: bool | None = None,
        close_check_required_commands: tuple[str, ...] | None = None,
        close_check_command_timeout_seconds: int | None = None,
        git_workspace_root: str | Path | None = None,
    ) -> RuntimeConfig:
        """Build a RuntimeConfig anchored at ``workspace_root``."""
        resolved_workspace_root = Path(workspace_root).expanduser().resolve()
        resolved_git_workspace_root = (
            Path(git_workspace_root).expanduser().resolve()
            if git_workspace_root is not None
            else resolved_workspace_root
        )
        # N1: every default slot comes from the canonical resolver
        # (``resolve_workspace_state_paths`` is this same pair of calls).
        # ``resolve_state_layout`` stays a module-level seam so the layout
        # source can be substituted in one place. The lexical slots are made
        # physical, then pass the single ARCH-13 installer-tree guard.
        state_paths = WorkspaceStatePaths.from_state_layout(
            resolve_state_layout(resolved_workspace_root, state_dir=state_dir)
        ).resolved()
        try:
            assert_not_installer_owned(state_paths)
        except InstallerOwnedStateError as exc:
            raise ConsumerRootResolutionError(str(exc)) from exc
        resolved_exports_dir = (
            _resolve_runtime_path(exports_dir, workspace_root=resolved_workspace_root)
            if exports_dir is not None
            else state_paths.exports_dir
        )
        if tool_roster_policy is None:
            resolved_roster_policy = resolve_env_alias("WORKBAY_TOOL_ROSTER_POLICY") or "all"
        else:
            resolved_roster_policy = tool_roster_policy
        if resolved_roster_policy not in {"all", "skill"}:
            logging.getLogger("workbay_handoff_mcp.roster").warning(
                "policy_coerced", extra={"value": resolved_roster_policy}
            )
            resolved_roster_policy = "all"
        if finding_lifecycle_states_enabled is None:
            flag_env = resolve_env_alias("WORKBAY_HANDOFF_FINDING_LIFECYCLE_STATES")
            if flag_env is not None:
                resolved_lifecycle_flag = flag_env.strip().lower() not in {"0", "false", "off", "no"}
            else:
                resolved_lifecycle_flag = True
        else:
            resolved_lifecycle_flag = finding_lifecycle_states_enabled
        if task_finish_auto_reap_enabled is None:
            reap_env = resolve_env_alias("WORKBAY_HANDOFF_TASK_FINISH_AUTO_REAP")
            if reap_env is not None:
                resolved_auto_reap = reap_env.strip().lower() not in {"0", "false", "off", "no"}
            else:
                resolved_auto_reap = True
        else:
            resolved_auto_reap = task_finish_auto_reap_enabled

        def _parse_positive_int(env_name: str, default: int, override: int | None) -> int:
            if override is not None:
                return override
            raw = resolve_env_alias(env_name)
            if raw is None:
                return default
            try:
                return max(1, int(raw.strip()))
            except ValueError:
                return default

        resolved_required_commands = _parse_close_check_required_commands(
            close_check_required_commands,
            env_name="WORKBAY_HANDOFF_CLOSE_CHECK_REQUIRED_COMMANDS",
        )
        resolved_command_timeout = _parse_positive_int(
            "WORKBAY_HANDOFF_CLOSE_CHECK_COMMAND_TIMEOUT_SECONDS",
            _DEFAULT_CLOSE_CHECK_COMMAND_TIMEOUT_SECONDS,
            close_check_command_timeout_seconds,
        )

        return cls(
            workspace_root=resolved_workspace_root,
            state_dir=state_paths.state_dir,
            db_path=state_paths.handoff_db_path,
            exports_dir=resolved_exports_dir,
            artifact_db_path=state_paths.artifacts_db_path,
            tool_profile=tool_profile or _DEFAULT_TOOL_PROFILE,
            tool_roster_policy=resolved_roster_policy,
            finding_lifecycle_states_enabled=resolved_lifecycle_flag,
            task_finish_auto_reap_enabled=resolved_auto_reap,
            close_check_required_commands=resolved_required_commands,
            close_check_command_timeout_seconds=resolved_command_timeout,
            state_workspace_root=resolved_workspace_root,
            git_workspace_root=resolved_git_workspace_root,
        )

    @classmethod
    def for_repo(
        cls,
        start_dir: str | Path | None = None,
        *,
        state_dir: str | Path | None = None,
        exports_dir: str | Path | None = None,
        tool_profile: str | None = None,
        tool_roster_policy: str | None = None,
        finding_lifecycle_states_enabled: bool | None = None,
    ) -> RuntimeConfig:
        """Build a RuntimeConfig anchored at the primary git worktree.

        Resolves the workspace root by walking from ``start_dir`` (or the
        current working directory if omitted) to the primary git worktree
        via ``git rev-parse --git-common-dir``. Every linked worktree of the
        same physical repository will therefore resolve to the same
        ``.task-state/handoff.db``, eliminating the per-worktree DB
        divergence that breaks ``make context`` when run from a linked
        worktree while the MCP server reads the primary worktree's DB.

        When git is not available or ``start_dir`` is not inside a git
        repository, this falls back to ``RuntimeConfig.for_workspace``
        anchored at ``start_dir`` (or the current working directory). This
        keeps non-git contexts (tests, ad-hoc tmpdir setups) working
        unchanged.

        Explicit ``state_dir`` and ``exports_dir`` arguments override their
        defaults. A fixture can use ``state_dir`` to select a snapshot of the
        state directory while keeping the primary worktree as the workspace root.
        """
        start = Path(start_dir).expanduser().resolve() if start_dir is not None else Path.cwd().resolve()
        primary_root = _resolve_primary_worktree_root(start)
        if primary_root is None:
            # OBS-08: silence is not success. Non-git fallback must stay available
            # for tests and ad-hoc contexts, but minting a DB outside any git
            # repository without a signal is worse than a loud fallback.
            # Inverse of OBS-08 for volume: warn once per resolved path so daemon
            # loops that call for_repo repeatedly do not bury real signal
            # (internal).
            start_key = str(start)
            if start_key not in _non_git_fallback_warned_paths:
                _non_git_fallback_warned_paths.add(start_key)
                logger.warning(
                    "No git repository found under probed directory %s; falling back "
                    "to that directory as workspace root (%s). A handoff database may "
                    "be created outside any git repository.",
                    start,
                    start,
                )
            workspace_root = start
        else:
            workspace_root = primary_root
        return cls.for_workspace(
            workspace_root,
            state_dir=state_dir,
            exports_dir=exports_dir,
            tool_profile=tool_profile,
            tool_roster_policy=tool_roster_policy,
            finding_lifecycle_states_enabled=finding_lifecycle_states_enabled,
            git_workspace_root=start,
        )

    @classmethod
    def from_args(cls, args: object) -> RuntimeConfig:
        """Build a RuntimeConfig from CLI args / env vars.

        ``for_repo`` resolves a linked worktree to the primary worktree so
        the CLI, MCP server, and lifecycle scripts share the handoff database.
        Explicit ``--state-dir`` and ``--exports-dir`` overrides take precedence
        over the defaults.
        """
        workspace_root = getattr(args, "workspace_root", None) or resolve_env_alias("WORKBAY_HANDOFF_WORKSPACE_ROOT")
        if not workspace_root:
            cwd = Path.cwd().resolve()
            if _resolve_primary_worktree_root(cwd) is not None:
                workspace_root = str(cwd)
            else:
                raise RuntimeError("WORKBAY_HANDOFF_WORKSPACE_ROOT must be set or passed via --workspace-root")

        state_dir = getattr(args, "state_dir", None) or resolve_env_alias("WORKBAY_HANDOFF_STATE_DIR")
        exports_dir = getattr(args, "exports_dir", None) or resolve_env_alias("WORKBAY_HANDOFF_EXPORTS_DIR")
        start = Path(workspace_root).expanduser().resolve()

        if _resolve_primary_worktree_root(start) is None and state_dir is None and exports_dir is None:
            raise ConsumerRootResolutionError(
                "mcp-workbay-handoff could not resolve <consumer-root> "
                f"- {start} is outside a git repository. "
                "Set WORKBAY_HANDOFF_WORKSPACE_ROOT to a git checkout or provide an explicit "
                "WORKBAY_HANDOFF_STATE_DIR or WORKBAY_HANDOFF_EXPORTS_DIR. "
                "For a non-git fixture, use RuntimeConfig.for_workspace(...)."
            )

        return cls.for_repo(
            workspace_root,
            state_dir=state_dir,
            exports_dir=exports_dir,
            tool_profile=getattr(args, "tool_profile", None) or resolve_env_alias("WORKBAY_HANDOFF_TOOL_PROFILE"),
            tool_roster_policy=getattr(args, "tool_roster_policy", None),
        )


logger = logging.getLogger(__name__)

# Paths already warned for non-git for_repo fallback (once per resolved path).
_non_git_fallback_warned_paths: set[str] = set()


def _parse_close_check_required_commands(
    override: tuple[str, ...] | None,
    *,
    env_name: str,
) -> tuple[str, ...]:
    if override is not None:
        return tuple(cmd.strip() for cmd in override if cmd.strip())
    raw = resolve_env_alias(env_name)
    if raw is None:
        return ()
    stripped = raw.strip()
    if not stripped:
        return ()
    if stripped.startswith("["):
        try:
            parsed = json.loads(stripped)
        except json.JSONDecodeError:
            logger.warning(
                "%s is JSON-shaped but not valid JSON; close-check verification "
                "commands are DISABLED for this run. Fix the value (a JSON array of "
                "command strings) so the fail-closed gate runs.",
                env_name,
            )
            return ()
        if not isinstance(parsed, list):
            logger.warning(
                "%s parsed as %s, not a JSON list; close-check verification commands "
                "are DISABLED for this run. Provide a JSON array of command strings.",
                env_name,
                type(parsed).__name__,
            )
            return ()
        return tuple(str(item).strip() for item in parsed if str(item).strip())
    return tuple(part.strip() for part in stripped.splitlines() if part.strip())
