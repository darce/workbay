"""Canonical WorkBay path names and the workspace state-root resolver.

Defines the directory and file names (for example ``RUNTIME_ROOT_DIRNAME``,
bootstrap/overlay manifest names, and ``DOCS_MIRROR_DIR``) for packages that
import them, plus the N1 canonical resolver for every workspace state slot:
:func:`resolve_workspace_state_paths` returns an immutable
:class:`WorkspaceStatePaths`, and :func:`assert_not_installer_owned` is the one
structural home of the ARCH-13 installer-tree guard.

Many call sites still hardcode the same strings, so a name change here is not
yet a one-line flip across the tree (NAME-03). New consumers should resolve
through this module instead of adding literals.
"""

from __future__ import annotations

import errno
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # ``state_layout`` imports ``runtime_root_path`` from this module, so runtime
    # uses import it inside functions to keep the import graph acyclic.
    from .state_layout import StateLayout, StateLayoutMode

# Runtime install root — bootstrap materializes overlay surfaces and the remote
# clone under ``<target>/.workbay/``.
RUNTIME_ROOT_DIRNAME = ".workbay"

# Bootstrap/overlay manifest filenames — the single source of truth shared by the
# bootstrap installer (workbay-bootstrap) and the handoff init-state reader
# (mcp-workbay-handoff). The canonical marker install writes is
# ``.workbay-bootstrap.json``; ``.workbay-overlay.json`` is the legacy WorkBay
# overlay name the installer migrates forward. ``.agentic-overlay.json`` is the
# older pre-WorkBay overlay name, handled as a distinct legacy-origin guard (NOT a
# readable manifest) and therefore excluded from MANIFEST_NAME_PRECEDENCE.
BOOTSTRAP_MANIFEST_NAME = ".workbay-bootstrap.json"
LEGACY_WORKBAY_OVERLAY_MANIFEST_NAME = ".workbay-overlay.json"
LEGACY_AGENTIC_OVERLAY_MANIFEST_NAME = ".agentic-overlay.json"
# Canonical lookup order for reading a valid bootstrap/overlay manifest: the
# current name first, then the migrated-forward legacy WorkBay overlay name.
MANIFEST_NAME_PRECEDENCE = (
    BOOTSTRAP_MANIFEST_NAME,
    LEGACY_WORKBAY_OVERLAY_MANIFEST_NAME,
)

# Mirrored docs / contracts path — the SHARED_SURFACES consumed at install time
# (rules, contracts, templates) live under ``docs/workbay/``.
DOCS_MIRROR_DIR = "docs/workbay"

# Common derived locations under the canonical docs mirror.
CONTRACTS_DIR = f"{DOCS_MIRROR_DIR}/contracts"
RULES_DIR = f"{DOCS_MIRROR_DIR}/rules"
TEMPLATES_DIR = f"{DOCS_MIRROR_DIR}/templates"
HARNESS_CONTRACT_RELPATH = Path(CONTRACTS_DIR) / "harness-protocol.yaml"
INSTRUCTIONS_RELPATH = Path(DOCS_MIRROR_DIR) / "instructions.md"

# Workspace state slot names (N1). The state-dir *location* and its precedence
# live in ``state_layout``; these are the names hung off the chosen directories.
# Under the consolidated layout the installer owns ``.workbay/install`` only.
INSTALL_DIRNAME = "install"
HANDOFF_DB_FILENAME = "handoff.db"
ARTIFACTS_DB_FILENAME = "mcp-artifacts.db"
EXPORTS_DIRNAME = "exports"
CURRENT_TASK_FILENAME = "CURRENT_TASK.json"
DASHBOARD_FILENAME = "DASHBOARD.txt"

__all__ = [
    "ARTIFACTS_DB_FILENAME",
    "BOOTSTRAP_MANIFEST_NAME",
    "CONTRACTS_DIR",
    "CURRENT_TASK_FILENAME",
    "DASHBOARD_FILENAME",
    "DOCS_MIRROR_DIR",
    "EXPORTS_DIRNAME",
    "HANDOFF_DB_FILENAME",
    "HARNESS_CONTRACT_RELPATH",
    "INSTALL_DIRNAME",
    "INSTRUCTIONS_RELPATH",
    "LEGACY_AGENTIC_OVERLAY_MANIFEST_NAME",
    "LEGACY_WORKBAY_OVERLAY_MANIFEST_NAME",
    "MANIFEST_NAME_PRECEDENCE",
    "RULES_DIR",
    "RUNTIME_ROOT_DIRNAME",
    "TEMPLATES_DIR",
    "InstallerOwnedStateError",
    "WorkspaceStatePaths",
    "assert_not_installer_owned",
    "docs_mirror_path",
    "resolve_workspace_state_paths",
    "runtime_root_path",
]


def docs_mirror_path(*parts: str) -> Path:
    """Return a path under the canonical docs mirror (``docs/workbay/...``)."""

    return Path(DOCS_MIRROR_DIR, *parts)


def runtime_root_path(base: Path, *parts: str) -> Path:
    """Return a path under ``<base>/.workbay/...``."""

    return base.joinpath(RUNTIME_ROOT_DIRNAME, *parts)


@dataclass(frozen=True)
class WorkspaceStatePaths:
    """Every canonical workspace state slot for one layout.

    Build instances with :func:`resolve_workspace_state_paths` or
    :meth:`from_state_layout`; the fields are derived, never independent.

    ``runtime_root`` is ``<workspace>/.workbay`` in both layouts. ``install_dir``
    is the installer-owned tree: all of ``.workbay`` under ``legacy`` and only
    ``.workbay/install`` under ``consolidated``. ``runs_dir``, ``artifacts_dir``,
    ``cache_dir`` and ``tmp_dir`` follow ``StateLayout`` exactly. The DB files and
    ``exports_dir`` hang off ``state_dir``. ``current_task_path`` and
    ``dashboard_path`` stay at the workspace root (decision D1).
    """

    workspace_root: Path
    layout: StateLayoutMode
    runtime_root: Path
    install_dir: Path
    state_dir: Path
    runs_dir: Path
    artifacts_dir: Path
    cache_dir: Path
    tmp_dir: Path
    handoff_db_path: Path
    artifacts_db_path: Path
    exports_dir: Path
    current_task_path: Path
    dashboard_path: Path

    @classmethod
    def from_state_layout(cls, state_layout: StateLayout) -> WorkspaceStatePaths:
        """Derive every slot from a lexical ``StateLayout``.

        ``StateLayout.install_root`` names the ``.workbay`` runtime root; the
        installer-owned part of it depends on the layout mode.
        """
        runtime_root = state_layout.install_root
        consolidated = state_layout.layout_mode == "consolidated"
        state_dir = state_layout.state_dir
        workspace_root = state_layout.workspace_root
        return cls(
            workspace_root=workspace_root,
            layout=state_layout.layout_mode,
            runtime_root=runtime_root,
            install_dir=runtime_root / INSTALL_DIRNAME if consolidated else runtime_root,
            state_dir=state_dir,
            runs_dir=state_layout.runs_dir,
            artifacts_dir=state_layout.artifacts_dir,
            cache_dir=state_layout.cache_root,
            tmp_dir=state_layout.tmp_dir,
            handoff_db_path=state_dir / HANDOFF_DB_FILENAME,
            artifacts_db_path=state_dir / ARTIFACTS_DB_FILENAME,
            exports_dir=state_dir / EXPORTS_DIRNAME,
            current_task_path=workspace_root / CURRENT_TASK_FILENAME,
            dashboard_path=workspace_root / DASHBOARD_FILENAME,
        )

    def resolved(self) -> WorkspaceStatePaths:
        """Return the slots re-derived from the physical workspace and state dir.

        Only ``workspace_root`` and ``state_dir`` pass through ``Path.resolve()``
        (non-strict). Every other slot is re-derived from those two, so
        ``handoff_db_path`` is ``state_dir.resolve() / "handoff.db"``, not a
        resolve of the DB file itself. ``RuntimeConfig`` uses the same formula.
        Nothing is created.
        """
        from .state_layout import resolve_state_layout

        return WorkspaceStatePaths.from_state_layout(
            resolve_state_layout(
                self.workspace_root.resolve(),
                state_dir=self.state_dir.resolve(),
                environ={},
                layout_mode=self.layout,
            )
        )


def resolve_workspace_state_paths(
    workspace_root: str | Path,
    *,
    state_dir: str | Path | None = None,
    env: Mapping[str, str] | None = None,
    layout: StateLayoutMode = "legacy",
) -> WorkspaceStatePaths:
    """Resolve every workspace state slot for ``layout``.

    State directory precedence [AGT-20] comes from ``resolve_state_layout``.
    An explicit ``state_dir`` wins. Next comes a nonblank
    ``WORKBAY_HANDOFF_STATE_DIR`` from ``env`` (``None`` reads the process
    environment; a supplied mapping replaces it). Last is the layout default:
    ``.task-state`` for ``legacy`` and ``.workbay/state`` for ``consolidated``.
    ``legacy`` stays the default so no live path moves in N1.

    The result is lexical. Nothing is probed or created, symlinks are not
    followed, and no installer guard runs. A durable-state consumer calls
    :meth:`WorkspaceStatePaths.resolved` and then
    :func:`assert_not_installer_owned`.
    """
    from .state_layout import resolve_state_layout

    return WorkspaceStatePaths.from_state_layout(
        resolve_state_layout(workspace_root, state_dir=state_dir, environ=env, layout_mode=layout)
    )


class InstallerOwnedStateError(ValueError):
    """A durable state directory sits at or inside the installer-owned tree."""


def assert_not_installer_owned(paths: WorkspaceStatePaths) -> None:
    """Refuse durable state inside the installer-owned tree [ARCH-13].

    This function is the only home of the guard. ``legacy`` refuses
    ``state_dir`` anywhere under ``<workspace>/.workbay``, except under the
    admitted ``state`` and ``artifacts`` subtrees. Those subtrees must be real
    directories. ``consolidated`` refuses ``state_dir`` at or inside
    ``<workspace>/.workbay/install``, so ``.workbay/state`` is allowed.

    The check is physical. It resolves both paths and matches existing
    ancestors by stat identity, which also catches case aliases on
    case-insensitive volumes. A symlink child of the installer tree extends the
    tree to its target. An installer tree that cannot be listed fails closed.
    Raises :class:`InstallerOwnedStateError`.
    """
    from .state_layout import CONSOLIDATED_STATE_RELPATH, LEGACY_STATE_RELPATH, STATE_ADMITTED_SUBDIRS

    state_dir = paths.state_dir.resolve()
    owned_root = paths.install_dir.resolve()
    legacy = paths.layout != "consolidated"
    admitted = STATE_ADMITTED_SUBDIRS if legacy else ()
    if not _state_conflicts_with_owned_root(state_dir, owned_root, admitted=admitted):
        return
    workspace_root = paths.workspace_root
    consolidated_default = workspace_root / CONSOLIDATED_STATE_RELPATH
    if legacy:
        scope = f"Within {owned_root}, handoff state is allowed only under {', '.join(STATE_ADMITTED_SUBDIRS)}. "
        suggestion = f"{workspace_root / LEGACY_STATE_RELPATH} or {consolidated_default}"
    else:
        scope = f"Under the consolidated layout the installer owns {owned_root}. "
        suggestion = f"{consolidated_default}"
    message = (
        f"state_dir {state_dir} must not sit at or inside an installer-owned directory. "
        f"{scope}"
        f"Use a dedicated runtime state directory such as {suggestion}. "
        "Check the destination if a symlink is involved."
    )
    raise InstallerOwnedStateError(message)


def _relative_to_physical_root(path: Path, root: Path, *, casefold_missing_root: bool = False) -> Path | None:
    """Return the suffix below a resolved root, including existing case aliases."""
    if path.is_relative_to(root):
        return path.relative_to(root)
    try:
        root_stat = root.stat()
    except (FileNotFoundError, NotADirectoryError):
        if casefold_missing_root:
            # Guard a possible case alias while both spellings are absent.
            depth = len(root.parts)
            prefix = path.parts[:depth]
            if (
                len(prefix) == depth
                and tuple(part.casefold() for part in prefix) == tuple(part.casefold() for part in root.parts)
                and not os.path.lexists(Path(*prefix))
            ):
                return Path(*path.parts[depth:])
        return None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            # Non-strict resolve() can leave a loop without a physical target.
            return None
        raise

    # The leaf may still be absent. An existing ancestor can identify the root.
    for ancestor in (path, *path.parents):
        try:
            ancestor_stat = ancestor.stat()
        except (FileNotFoundError, NotADirectoryError):
            continue
        if os.path.samestat(ancestor_stat, root_stat):
            return path.relative_to(ancestor)
    return None


def _state_conflicts_with_owned_root(state_dir: Path, owned_root: Path, *, admitted: tuple[str, ...]) -> bool:
    """Return True when ``state_dir`` falls inside ``owned_root`` outside ``admitted``."""
    admitted_names = frozenset(name.casefold() for name in admitted)
    relative = _relative_to_physical_root(state_dir, owned_root, casefold_missing_root=True)
    if relative is not None:
        first_part = relative.parts[0] if relative.parts else ""
        name = first_part.casefold()
        if name not in admitted_names:
            return True
        # Use the canonical child entry itself to validate alternate spellings.
        admitted_root = owned_root / name
        if admitted_root.is_symlink() or _relative_to_physical_root(owned_root / first_part, admitted_root) is None:
            return True

    # Any symlink child can extend installer ownership beyond the owned root.
    try:
        entries = list(owned_root.iterdir())
    except (FileNotFoundError, NotADirectoryError):
        return False
    except PermissionError:
        # An unreadable root can hide symlink targets.
        return True

    for entry in entries:
        if not entry.is_symlink():
            continue
        try:
            target = entry.resolve()
        except (OSError, RuntimeError):
            continue
        if _relative_to_physical_root(state_dir, target, casefold_missing_root=True) is not None:
            return True
    return False
