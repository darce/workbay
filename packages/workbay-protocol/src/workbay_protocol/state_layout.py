"""Resolve the current WorkBay layout without touching the filesystem.

State directory precedence is explicit ``state_dir``, then nonblank
``WORKBAY_HANDOFF_STATE_DIR`` via :func:`resolve_env_alias`, then the layout
default. Legacy uses ``<workspace_root>/.task-state`` and consolidated uses
``<workspace_root>/.workbay/state``. Relative overrides anchor at the
workspace. A relative workspace anchors at the cwd. Paths expand ``~``.

Consolidated artifacts and runs are siblings of ``state`` under ``.workbay``.
Legacy artifacts and runs are relative to the chosen state directory.

The layout is lexical: no git discovery, no file probes (symlinks are not
followed), no writes, and no normalization (``..`` is kept, because collapsing
it changes the result when ``..`` follows a symlinked component). A consumer
that needs physical identity, for example a containment guard, calls
``resolve()`` on the returned path itself. Callers choose the workspace
(including primary-worktree discovery) and enforce any consumer-specific
containment policy.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from .env_aliases import resolve_env_alias
from .paths import runtime_root_path

StateLayoutMode = Literal["legacy", "consolidated"]
LEGACY_STATE_RELPATH = Path(".task-state")
CONSOLIDATED_STATE_RELPATH = runtime_root_path(Path(), "state")
STATE_ADMITTED_SUBDIRS: tuple[str, ...] = ("state", "artifacts")

# Installer aliases can extend ownership to symlink targets outside the install root.
INSTALLER_OWNED_SUBDIRS = (
    "generated",
    "remote",
    "clone",
    "cache",
    "locks",
    "backup",
    "state-backups",
    "override-backups",
    "install",
    "runtime",
)


# These subsystem-specific overrides are documented aliases only. They do not
# participate in global state precedence; their existing callers retain their
# own resolution semantics until migrated. In particular, the dev-temp scan
# root is distinct from the layout's state-local tmp_dir.
SUBSYSTEM_STATE_OVERRIDES = {
    "WORKBAY_EVALS_STATE_DIR": "evals state directory",
    "WORKBAY_DEV_TEMP_ROOT": "dev-temp scan root (default /tmp)",
}


@dataclass(frozen=True)
class StateLayout:
    workspace_root: Path
    install_root: Path
    state_dir: Path
    cache_root: Path
    tmp_dir: Path
    layout_mode: StateLayoutMode = "legacy"

    @property
    def artifacts_dir(self) -> Path:
        """Return the artifact directory for this layout mode."""
        root = self.install_root if self.layout_mode == "consolidated" else self.state_dir
        return root / "artifacts"

    @property
    def runs_dir(self) -> Path:
        """Return the run directory for this layout mode."""
        root = self.install_root if self.layout_mode == "consolidated" else self.state_dir
        return root / "runs"

    def offload_pass_record(self, pass_id: str) -> Path:
        """Return the existing offload-pass record filename under state_dir."""
        return self.state_dir / f"offload-pass-{pass_id}.json"


def resolve_state_layout(
    workspace_root: str | Path,
    *,
    state_dir: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
    layout_mode: StateLayoutMode = "legacy",
) -> StateLayout:
    """Return a single workspace layout using the selected mode's defaults.

    ``environ=None`` reads the ambient environment. A supplied mapping replaces
    it, including when empty. Only ``None`` means ``state_dir`` was omitted.
    """
    if layout_mode not in ("legacy", "consolidated"):
        message = f"Unsupported state layout mode: {layout_mode!r}"
        raise ValueError(message)
    root = Path(workspace_root).expanduser()
    if not root.is_absolute():
        root = Path.cwd() / root
    if state_dir is None:
        state_dir = resolve_env_alias("WORKBAY_HANDOFF_STATE_DIR", env=environ)
    default = CONSOLIDATED_STATE_RELPATH if layout_mode == "consolidated" else LEGACY_STATE_RELPATH
    candidate = Path(state_dir).expanduser() if state_dir is not None else default
    if not candidate.is_absolute():
        candidate = root / candidate
    install_root = runtime_root_path(root)
    return StateLayout(
        workspace_root=root,
        install_root=install_root,
        state_dir=candidate,
        cache_root=install_root / "cache",
        tmp_dir=candidate / "tmp",
        layout_mode=layout_mode,
    )
