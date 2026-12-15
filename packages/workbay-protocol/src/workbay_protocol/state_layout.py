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

The expand-contract helpers at the end of this module are separate from the
lexical resolver. They move the default ``.task-state`` into the default
consolidated slots, and only they touch the filesystem:

- :func:`plan_task_state_migration` reads both trees and returns a plan with
  the SHA-256 digest of every legacy file.
- :func:`migrate_task_state` copies the plan's missing files. Its default is
  a dry run. It never overwrites or deletes.
- :func:`verify_state_consolidation_parity` reads both trees again. It
  reports whether the copy matches the plan and whether the legacy tree is
  safe to retire. It writes nothing.

Run them with every state writer stopped. If both trees hold different
content, nothing names the system of record, so the plan refuses
([DATA-14] No dual writes). A symlink, a special file or an entry that changes
during the scan also refuses ([SECD-05] Fail-safe defaults).
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal, NamedTuple
from uuid import uuid4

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


# --- Expand-contract migration: .task-state into the consolidated slots -------------------------

STATE_MIGRATION_SCHEMA = "workbay.state-migration.v1"
_SQLITE_MAGIC = b"SQLite format 3\x00"
_AUTHORITATIVE_SUFFIXES = (".db", ".sqlite", ".sqlite3", ".json")
# Beside a main SQLite file, one of these means a writer holds it open or committed pages live outside it.
_SQLITE_SIDECAR_SUFFIXES = ("-wal", "-journal", "-shm")
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
_MAX_TREE_DEPTH = 32
_CHUNK_BYTES = 1024 * 1024


class _FileFacts(NamedTuple):
    sha256: str
    size: int
    authoritative: bool


class _UnsafeEntry(Exception):
    """A tree entry the migration will not read or write through. ``reason`` names it."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class StateFileDigest:
    """One legacy state file, its consolidated target and their SHA-256 digests.

    ``source`` and ``target`` are workspace-relative POSIX paths. ``target_sha256``
    is the digest already at the target when the plan was made, or None when the
    target was absent. ``authoritative`` marks SQLite and JSON files.
    """

    source: str
    target: str
    sha256: str
    size: int
    authoritative: bool
    target_sha256: str | None = None

    @property
    def needs_copy(self) -> bool:
        return self.target_sha256 is None

    @property
    def diverged(self) -> bool:
        return self.target_sha256 is not None and self.target_sha256 != self.sha256


@dataclass(frozen=True, slots=True)
class TaskStateMigrationPlan:
    """What a ``.task-state`` migration copies, and every reason it refuses.

    ``consolidated_only`` lists consolidated files that no legacy file maps to.
    The plan is safe only when it has no refusals. ``plan_sha256`` binds every
    field, so :func:`migrate_task_state` can prove nothing changed since planning.
    """

    workspace_root: Path
    legacy_present: bool
    consolidated_present: bool
    entries: tuple[StateFileDigest, ...]
    consolidated_only: tuple[str, ...]
    refusals: tuple[str, ...]
    schema: str = STATE_MIGRATION_SCHEMA

    @property
    def safe(self) -> bool:
        return not self.refusals

    @property
    def copies(self) -> tuple[StateFileDigest, ...]:
        return tuple(entry for entry in self.entries if entry.needs_copy)

    def _body(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "workspace_root": str(self.workspace_root),
            "legacy_present": self.legacy_present,
            "consolidated_present": self.consolidated_present,
            "entries": [asdict(entry) for entry in self.entries],
            "consolidated_only": list(self.consolidated_only),
            "refusals": list(self.refusals),
        }

    @property
    def plan_sha256(self) -> str:
        return _digest_json(self._body())

    def to_wire(self) -> dict[str, Any]:
        return self._body() | {"safe": self.safe, "plan_sha256": self.plan_sha256}


@dataclass(frozen=True, slots=True)
class TaskStateMigrationResult:
    """The copies a migration made, or would make in a dry run. ``applied`` is false on any refusal."""

    applied: bool
    dry_run: bool
    targets: tuple[str, ...]
    refusals: tuple[str, ...]
    plan_sha256: str
    schema: str = STATE_MIGRATION_SCHEMA


@dataclass(frozen=True, slots=True)
class StateConsolidationParity:
    """Whether the consolidated copy matches a plan, and whether the legacy tree may be retired.

    ``parity`` needs every planned target at its planned digest, no unplanned
    consolidated file and no SQLite sidecar there. ``legacy_retirable`` also
    needs the legacy tree unchanged since the plan and free of SQLite sidecars.
    Nothing is ever deleted: retirement is the operator's separate step.
    """

    parity: bool
    legacy_retirable: bool
    parity_failures: tuple[str, ...]
    retirement_blockers: tuple[str, ...]
    verified_files: int
    plan_sha256: str
    schema: str = STATE_MIGRATION_SCHEMA


@dataclass(frozen=True, slots=True)
class _Trees:
    """The legacy tree and the consolidated roots it maps to, all workspace-relative POSIX paths."""

    legacy_root: str
    scratch_name: str
    consolidated_state: str
    relocated: Mapping[str, str]

    @property
    def consolidated_roots(self) -> tuple[tuple[str, str | None], ...]:
        return ((self.consolidated_state, self.scratch_name), *((path, None) for path in self.relocated.values()))

    def target(self, source: str) -> str:
        relative = source[len(self.legacy_root) + 1 :]
        head, _, rest = relative.partition("/")
        if rest and head in self.relocated:
            return f"{self.relocated[head]}/{rest}"
        return f"{self.consolidated_state}/{relative}"


@dataclass(frozen=True, slots=True)
class _Scan:
    legacy_present: bool
    consolidated_present: bool
    legacy: Mapping[str, _FileFacts]
    consolidated: Mapping[str, _FileFacts]
    refusals: tuple[str, ...]


def _digest_json(value: object) -> str:
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def _trees(workspace_root: str | Path) -> tuple[Path, _Trees]:
    """Map the default legacy layout onto the default consolidated one. Overrides never redirect it."""
    legacy = resolve_state_layout(workspace_root, environ={}, layout_mode="legacy")
    consolidated = resolve_state_layout(workspace_root, environ={}, layout_mode="consolidated")
    root = legacy.workspace_root
    relocated = {
        legacy.artifacts_dir.relative_to(legacy.state_dir).as_posix(): consolidated.artifacts_dir.relative_to(
            root
        ).as_posix(),
        legacy.runs_dir.relative_to(legacy.state_dir).as_posix(): consolidated.runs_dir.relative_to(root).as_posix(),
    }
    trees = _Trees(
        legacy_root=legacy.state_dir.relative_to(root).as_posix(),
        scratch_name=legacy.tmp_dir.name,
        consolidated_state=consolidated.state_dir.relative_to(root).as_posix(),
        relocated=relocated,
    )
    return root, trees


def _open_entry(parent: int, name: str, label: str) -> tuple[int, os.stat_result] | None:
    """Open one directory entry without following links. Absent is None.

    A symlink, a special file or an entry replaced between lstat and open raises
    _UnsafeEntry ([SECD-05] Fail-safe defaults).
    """
    try:
        before = os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise _UnsafeEntry(f"entry_unreadable:{label}") from exc
    if stat.S_ISLNK(before.st_mode):
        raise _UnsafeEntry(f"symlink_refused:{label}")
    if stat.S_ISDIR(before.st_mode):
        flags = _DIR_FLAGS
    elif stat.S_ISREG(before.st_mode):
        flags = _FILE_FLAGS
    else:
        raise _UnsafeEntry(f"special_file_refused:{label}")
    try:
        fd = os.open(name, flags, dir_fd=parent)
    except OSError as exc:  # ELOOP when a symlink replaced the entry after lstat.
        raise _UnsafeEntry(f"entry_unreadable:{label}") from exc
    info = os.fstat(fd)
    if not os.path.samestat(before, info):
        os.close(fd)
        raise _UnsafeEntry(f"entry_changed_during_scan:{label}")
    return fd, info


def _open_directory(workspace: int, relpath: str, *, create: bool = False) -> int | None:
    """Open a workspace-relative directory one component at a time, never through a link.

    Absent is None unless ``create`` makes each missing component (mode 0700).
    """
    fd = os.dup(workspace)
    try:
        label = ""
        for part in relpath.split("/"):
            label = f"{label}/{part}" if label else part
            opened = _open_entry(fd, part, label)
            if opened is None and create:
                with suppress(FileExistsError):
                    os.mkdir(part, 0o700, dir_fd=fd)
                    os.fsync(fd)
                opened = _open_entry(fd, part, label)
            if opened is None:
                return None
            child, info = opened
            os.close(fd)
            fd = child
            if not stat.S_ISDIR(info.st_mode):
                raise _UnsafeEntry(f"not_a_directory:{label}")
        opened_fd, fd = fd, -1
        return opened_fd
    finally:
        if fd >= 0:
            os.close(fd)


def _file_facts(fd: int, name: str) -> _FileFacts:
    digest = hashlib.sha256()
    size = 0
    head = b""
    while chunk := os.read(fd, _CHUNK_BYTES):
        if len(head) < len(_SQLITE_MAGIC):
            head += chunk[: len(_SQLITE_MAGIC) - len(head)]
        digest.update(chunk)
        size += len(chunk)
    authoritative = name.endswith(_AUTHORITATIVE_SUFFIXES) or head == _SQLITE_MAGIC
    return _FileFacts(digest.hexdigest(), size, authoritative)


def _walk(
    directory: int,
    label: str,
    skip: str | None,
    files: dict[str, _FileFacts],
    refusals: list[str],
    depth: int = 0,
) -> None:
    """Digest every regular file below directory. Refusals are recorded and the walk continues."""
    if depth > _MAX_TREE_DEPTH:
        refusals.append(f"tree_too_deep:{label}")
        return
    try:
        names = sorted(os.listdir(directory))
    except OSError:
        refusals.append(f"entry_unreadable:{label}")
        return
    for name in names:
        if name == skip:
            continue
        entry = f"{label}/{name}"
        try:
            opened = _open_entry(directory, name, entry)
        except _UnsafeEntry as exc:
            refusals.append(exc.reason)
            continue
        if opened is None:
            continue
        fd, info = opened
        try:
            if stat.S_ISDIR(info.st_mode):
                _walk(fd, entry, None, files, refusals, depth + 1)
            else:
                files[entry] = _file_facts(fd, name)
        except OSError:
            refusals.append(f"entry_unreadable:{entry}")
        finally:
            os.close(fd)


def _inventory(
    workspace: int, relpath: str, skip: str | None, files: dict[str, _FileFacts], refusals: list[str]
) -> bool:
    """Digest the tree at relpath into files. Return whether anything exists there."""
    try:
        fd = _open_directory(workspace, relpath)
    except _UnsafeEntry as exc:
        refusals.append(exc.reason)
        return True
    if fd is None:
        return False
    try:
        _walk(fd, relpath, skip, files, refusals)
    finally:
        os.close(fd)
    return True


def _scan(root: Path, trees: _Trees) -> _Scan:
    legacy: dict[str, _FileFacts] = {}
    consolidated: dict[str, _FileFacts] = {}
    refusals: list[str] = []
    try:
        workspace = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError:
        return _Scan(False, False, legacy, consolidated, ("workspace_unavailable",))
    try:
        legacy_present = _inventory(workspace, trees.legacy_root, trees.scratch_name, legacy, refusals)
        consolidated_present = False
        for relpath, skip in trees.consolidated_roots:
            consolidated_present |= _inventory(workspace, relpath, skip, consolidated, refusals)
    finally:
        os.close(workspace)
    return _Scan(legacy_present, consolidated_present, legacy, consolidated, tuple(refusals))


def _sidecars(files: Mapping[str, _FileFacts]) -> list[str]:
    return [
        f"sqlite_sidecar_present:{path}"
        for path in sorted(files)
        for suffix in _SQLITE_SIDECAR_SUFFIXES
        if path.endswith(suffix) and path[: -len(suffix)] in files
    ]


def _plan(root: Path, trees: _Trees, scan: _Scan) -> TaskStateMigrationPlan:
    entries = []
    for source, facts in sorted(scan.legacy.items()):
        target = trees.target(source)
        existing = scan.consolidated.get(target)
        entries.append(
            StateFileDigest(
                source=source,
                target=target,
                sha256=facts.sha256,
                size=facts.size,
                authoritative=facts.authoritative,
                target_sha256=existing.sha256 if existing is not None else None,
            )
        )
    planned = {entry.target for entry in entries}
    consolidated_only = tuple(sorted(set(scan.consolidated) - planned))
    refusals = [*scan.refusals, *_sidecars(scan.legacy), *_sidecars(scan.consolidated)]
    if scan.legacy_present:
        # Both trees hold different state, so nothing names the system of record [DATA-14].
        refusals += [f"both_present_diverged:{entry.target}" for entry in entries if entry.diverged]
        refusals += [f"both_present_diverged:{path}" for path in consolidated_only]
    return TaskStateMigrationPlan(
        workspace_root=root,
        legacy_present=scan.legacy_present,
        consolidated_present=scan.consolidated_present,
        entries=tuple(entries),
        consolidated_only=consolidated_only,
        refusals=tuple(sorted(set(refusals))),
    )


def plan_task_state_migration(workspace_root: str | Path) -> TaskStateMigrationPlan:
    """Inventory the default ``.task-state`` against the consolidated slots. Read-only.

    Each legacy file maps to ``.workbay/state/<path>``, except ``artifacts/`` and
    ``runs/``, which map to their consolidated ``.workbay`` siblings. The
    ``tmp/`` scratch directory is neither copied nor compared. Every regular
    file gets a SHA-256 digest. The plan refuses when both trees hold differing
    content (``both_present_diverged``), when a SQLite file has a ``-wal``,
    ``-journal`` or ``-shm`` sidecar, or when any entry below the workspace is a
    symlink, a special file or changes during the scan. Entries are opened with
    ``O_NOFOLLOW`` relative to their parent directory descriptor.
    """
    root, trees = _trees(workspace_root)
    return _plan(root, trees, _scan(root, trees))


def _copy_into(source: int, info: os.stat_result, parent: int, name: str, entry: StateFileDigest) -> None:
    """Write source under a private temporary name, check the planned digest, then link it to name.

    The temporary file is created with O_CREAT | O_EXCL and fsynced before the
    link. The link is exclusive, so an existing target is never replaced, and
    the directory is fsynced after it ([DATA-16] write() is not durability).
    """
    temporary = f".{name}.{uuid4().hex}.migrating"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
    try:
        digest = hashlib.sha256()
        with os.fdopen(os.open(temporary, flags, 0o600, dir_fd=parent), "wb") as copy:
            while chunk := os.read(source, _CHUNK_BYTES):
                digest.update(chunk)
                copy.write(chunk)
            copy.flush()
            os.fchmod(copy.fileno(), stat.S_IMODE(info.st_mode) & 0o777)
            os.fsync(copy.fileno())
        if digest.hexdigest() != entry.sha256:
            raise _UnsafeEntry(f"source_changed:{entry.source}")
        try:
            os.link(temporary, name, src_dir_fd=parent, dst_dir_fd=parent)
        except FileExistsError as exc:
            raise _UnsafeEntry(f"target_exists:{entry.target}") from exc
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temporary, dir_fd=parent)
    os.fsync(parent)


def _copy_planned(workspace: int, entry: StateFileDigest) -> None:
    source_dir, _, source_name = entry.source.rpartition("/")
    target_dir, _, target_name = entry.target.rpartition("/")
    parent = _open_directory(workspace, source_dir)
    if parent is None:
        raise _UnsafeEntry(f"source_missing:{entry.source}")
    try:
        opened = _open_entry(parent, source_name, entry.source)
    finally:
        os.close(parent)
    if opened is None:
        raise _UnsafeEntry(f"source_missing:{entry.source}")
    source, info = opened
    try:
        if not stat.S_ISREG(info.st_mode):
            raise _UnsafeEntry(f"source_changed:{entry.source}")
        target_parent = _open_directory(workspace, target_dir, create=True)
        if target_parent is None:
            raise _UnsafeEntry(f"target_unavailable:{entry.target}")
        try:
            _copy_into(source, info, target_parent, target_name, entry)
        finally:
            os.close(target_parent)
    finally:
        os.close(source)


def migrate_task_state(
    workspace_root: str | Path, plan: TaskStateMigrationPlan, *, dry_run: bool = True
) -> TaskStateMigrationResult:
    """Copy the plan's missing files into the consolidated slots. A dry run (the default) writes nothing.

    The workspace is planned again first. An unsafe plan, or one whose digest no
    longer matches the trees on disk, is refused. Copies never overwrite and the
    legacy tree is never modified. The first failed copy stops the migration;
    the targets already copied are reported, and re-planning resumes from them.
    """
    if type(dry_run) is not bool:
        message = "dry_run must be a boolean"
        raise TypeError(message)
    root, trees = _trees(workspace_root)
    targets = tuple(entry.target for entry in plan.copies)
    refusals: list[str] = []
    if not plan.safe:
        refusals.append("plan_unsafe")
    if _plan(root, trees, _scan(root, trees)).plan_sha256 != plan.plan_sha256:
        refusals.append("plan_stale")
    if refusals or dry_run:
        return TaskStateMigrationResult(False, dry_run, targets, tuple(refusals), plan.plan_sha256)
    copied: list[str] = []
    try:
        workspace = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError:
        return TaskStateMigrationResult(False, False, (), ("workspace_unavailable",), plan.plan_sha256)
    try:
        for entry in plan.copies:
            try:
                _copy_planned(workspace, entry)
            except _UnsafeEntry as exc:
                refusals.append(exc.reason)
                break
            except OSError:
                refusals.append(f"copy_failed:{entry.target}")
                break
            copied.append(entry.target)
    finally:
        os.close(workspace)
    return TaskStateMigrationResult(not refusals, False, tuple(copied), tuple(refusals), plan.plan_sha256)


def verify_state_consolidation_parity(
    workspace_root: str | Path, plan: TaskStateMigrationPlan | None = None
) -> StateConsolidationParity:
    """Check the consolidated copy against the plan's exact digests. Read-only; never deletes.

    Without a plan, the current legacy tree is the reference. Parity fails on a
    missing or differing target, an unplanned consolidated file, a SQLite
    sidecar in the consolidated tree, or any unsafe entry. Retirement is also
    blocked when a legacy file changed, vanished or appeared since the plan, or a
    legacy SQLite file has a sidecar, since each means a legacy writer ran.
    """
    root, trees = _trees(workspace_root)
    scan = _scan(root, trees)
    reference = plan if plan is not None else _plan(root, trees, scan)
    failures = [*scan.refusals, *_sidecars(scan.consolidated)]
    blockers = _sidecars(scan.legacy)
    if plan is not None and plan.workspace_root != root:
        failures.append("plan_workspace_mismatch")
    if plan is not None and not plan.safe:
        failures.append("plan_unsafe")
    verified = 0
    for entry in reference.entries:
        copy = scan.consolidated.get(entry.target)
        if copy is None:
            failures.append(f"target_missing:{entry.target}")
        elif copy.sha256 != entry.sha256:
            failures.append(f"target_digest_mismatch:{entry.target}")
        else:
            verified += 1
        original = scan.legacy.get(entry.source)
        if original is None:
            blockers.append(f"legacy_missing:{entry.source}")
        elif original.sha256 != entry.sha256:
            blockers.append(f"legacy_changed:{entry.source}")
    planned_targets = {entry.target for entry in reference.entries}
    planned_sources = {entry.source for entry in reference.entries}
    failures += [f"consolidated_unplanned:{path}" for path in sorted(set(scan.consolidated) - planned_targets)]
    blockers += [f"legacy_unplanned:{path}" for path in sorted(set(scan.legacy) - planned_sources)]
    if not scan.legacy_present:
        blockers.append("legacy_absent")
    parity = not failures
    return StateConsolidationParity(
        parity=parity,
        legacy_retirable=parity and not blockers,
        parity_failures=tuple(sorted(set(failures))),
        retirement_blockers=tuple(sorted(set(blockers))),
        verified_files=verified,
        plan_sha256=reference.plan_sha256,
    )
