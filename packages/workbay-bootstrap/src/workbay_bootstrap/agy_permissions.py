"""Antigravity (``agy``) user-home permission projection, monotonic merge, and safe sync.

Antigravity reads ``permissions.{deny,ask,allow}`` from the user-home file
``~/.gemini/antigravity-cli/settings.json``. That file applies to *every*
repository on the machine, so this module is deliberately conservative:

* **Preview by default.** :func:`plan_agy_permissions_sync` and
  :func:`inspect_agy_permissions_drift` never write.
  :func:`apply_agy_permissions_sync` writes only when called with
  ``apply=True``.
* **Narrow default scope.** ``scope="mcp"`` (the default) projects only MCP
  rules. ``"global-safe"`` adds rules the policy marks ``global_safe`` (such as
  universally destructive ``git`` denies) and never projects repo-local
  ``make`` allows. ``"all"`` projects every rule and carries an explicit
  blast-radius warning. Any other scope is refused.
* **Explicit tool names only.** An ``allow`` entry always names one MCP tool;
  ``mcp(<server>/*)`` is never emitted. :func:`inspect_agy_permissions_drift`
  flags broad MCP grants an operator added by hand.

Native rule syntax
------------------
``mcp(<server>/<tool>)``, ``command(<pattern>)``, and ``write_file(<glob>)`` /
``edit_file(<glob>)`` / ``read_file(<glob>)``. Precedence is
``deny > ask > allow``.

Monotonic merge and provenance
------------------------------
Every top-level key other than ``permissions``, every non-tier key inside
``permissions``, and every user-authored rule are preserved verbatim. WorkBay
never weakens an operator's rule: a rule the operator placed in ``deny`` or
``ask`` is never also added to a weaker tier. When the operator's tier is
stricter, the plan records a ``preserved_stricter_user_rule`` note. When the
operator's entry is weaker than WorkBay's, the operator's entry is kept and
WorkBay adds the stricter one, which wins on precedence.

The rule strings WorkBay itself wrote are recorded per tier in a ``0600``
sidecar (:data:`MANAGED_SIDECAR_FILENAME`) next to the settings file. A
re-sync prunes only those managed entries that left WorkBay's desired set for
their tier. An entry that was already in the file before WorkBay managed it is
never claimed, and therefore never pruned. Before replacing ``settings.json``,
the sidecar records ownership for both settings images and their digests. Once
the replacement lands, the final sidecar records just the new ownership.

Filesystem safety
-----------------
Paths are opened through directory descriptors with ``O_NOFOLLOW``. For a
settings file under the home directory, every directory between home and the
file is checked (``~/.gemini``, ``~/.gemini/antigravity-cli``). For any other
location, every directory from ``/`` down is checked. A symlinked directory,
settings file, or sidecar is refused, as is a non-regular file (directory,
FIFO, device), malformed JSON (duplicate keys, ``NaN``, non-finite numbers,
invalid UTF-8), or a ``permissions`` tier that is not a list of strings.

Writes go to an ``O_CREAT | O_EXCL | O_NOFOLLOW`` ``0600`` temporary file in
the same directory. The temporary file is ``fsync``-ed and atomically renamed
over the target, and the target is re-checked with ``lstat`` after the rename.
Before any write, the settings file and sidecar are re-read through the pinned
directory and compared with the bytes the plan was computed from (compare and
swap). On any failure the temporary file is removed, and every refusal raises
:class:`AgyPermissionSyncError`.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import json
import math
import os
import re
import secrets
import stat
from collections import Counter
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from threading import get_ident
from typing import TYPE_CHECKING, Any, Final

from workbay_bootstrap.permission_policy import (
    FilePermissionRule,
    McpPermissionRule,
    PermissionRule,
    SemanticPermissionPolicy,
    SemanticPermissionPolicyError,
    ShellPermissionRule,
)

if TYPE_CHECKING:
    from workbay_bootstrap.harness_permissions import RestrictedSpelling

__all__ = [
    "AGY_SETTINGS_HOME_RELPATH",
    "DEFAULT_AGY_SETTINGS_PATH",
    "MANAGED_SIDECAR_FILENAME",
    "MANAGED_SIDECAR_SCHEMA",
    "TIERS",
    "TIER_RANK",
    "VALID_SCOPES",
    "AgyPermissionSyncError",
    "apply_agy_permissions_sync",
    "compile_agy_permissions",
    "compile_agy_rule",
    "default_agy_settings_path",
    "inspect_agy_permissions_drift",
    "plan_agy_permissions_sync",
]

HARNESS: Final = "agy"

AGY_SETTINGS_HOME_RELPATH: Final = Path(".gemini") / "antigravity-cli" / "settings.json"
# Unexpanded display form; resolve with :func:`default_agy_settings_path`, which
# reads the home directory at call time rather than at import time.
DEFAULT_AGY_SETTINGS_PATH: Final = Path("~") / AGY_SETTINGS_HOME_RELPATH
_DISPLAY_SETTINGS_PATH: Final = DEFAULT_AGY_SETTINGS_PATH.as_posix()

MANAGED_SIDECAR_FILENAME: Final = ".workbay-permissions-managed.json"
MANAGED_SIDECAR_SCHEMA: Final = 1
_SIDECAR_GENERATOR: Final = "workbay-bootstrap"
_AGY_POLICY_FIELDS: Final = ("scope", "policy_digest")
_SIDECAR_FIELDS: Final = frozenset(
    {"schema", "generator", "harness", "settings_file", "managed", *_AGY_POLICY_FIELDS}
)
_PENDING_SIDECAR_FIELDS: Final = frozenset({"before", "after", "managed"})
_SHA256_HEX: Final = re.compile(r"[0-9a-f]{64}")

SCOPE_MCP: Final = "mcp"
SCOPE_GLOBAL_SAFE: Final = "global-safe"
SCOPE_ALL: Final = "all"
VALID_SCOPES: Final = frozenset({SCOPE_MCP, SCOPE_GLOBAL_SAFE, SCOPE_ALL})

# Antigravity precedence lattice: deny > ask > allow.
TIERS: Final = ("deny", "ask", "allow")
TIER_RANK: Final = {"deny": 3, "ask": 2, "allow": 1}

_AGY_FILE_TOOLS: Final = {"write": "write_file", "edit": "edit_file", "read": "read_file"}
_GLOB_CHARS: Final = frozenset("*?[")
_MCP_RULE_RE: Final = re.compile(r"mcp\((.*)\)", re.DOTALL)

_MAX_FILE_BYTES: Final = 16 * 1024 * 1024
_DIR_MODE: Final = 0o700
_FILE_MODE: Final = 0o600
_DIR_FLAGS: Final = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC
_READ_FLAGS: Final = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
_TEMP_FLAGS: Final = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
_PERMISSION_LOCK_NAME: Final = ".workbay-permissions.lock"
_OPERATOR_PENDING_PREFIX: Final = ".workbay-permissions-pending-"
_PERMISSION_LOCK_FLAGS: Final = os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
_SHARED_PERMISSION_LOCK: ContextVar[tuple[tuple[int, int, Path], int] | None] = ContextVar(
    "shared_permission_destination_lock", default=None
)

_BLAST_RADIUS_WARNING: Final = (
    f"scope 'all' projects repo-local shell and file rules into {_DISPLAY_SETTINGS_PATH}, which applies "
    "globally to all repositories on this machine, including non-WorkBay repositories; prefer the default "
    "'mcp' scope unless every projected rule is safe everywhere"
)


class AgyPermissionSyncError(ValueError):
    """An Antigravity permission projection or sync was refused (fail-closed)."""


class PermissionLockError(AgyPermissionSyncError):
    """The shared permission destination lock could not be used safely."""


class PermissionLockBusyError(PermissionLockError):
    """Another WorkBay writer is already publishing at this destination."""

    def __init__(self) -> None:
        super().__init__("another permission sync holds the destination lock; re-run the sync")


@dataclass
class _PackagedPlanContext:
    """Pass operator ownership to the native planner through the packaged CLI entry point."""

    path: Path
    operator_managed: Mapping[str, list[str]]
    operator_desired: Mapping[str, list[str]]
    operator_restrictions: tuple[RestrictedSpelling, ...]
    settings_bytes: bytes | None = None
    managed: dict[str, list[str]] = field(default_factory=dict)
    restricted_spellings: tuple[RestrictedSpelling, ...] = ()
    publish: Callable[[], str] | None = None

    @property
    def relinquished(self) -> dict[str, list[str]]:
        return {
            tier: [rule for rule in rules if rule not in self.operator_desired[tier]]
            for tier, rules in self.operator_managed.items()
        }


_PACKAGED_PLAN_CONTEXT: ContextVar[_PackagedPlanContext | None] = ContextVar("packaged_permission_plan", default=None)


@contextlib.contextmanager
def _compose_packaged_plan(context: _PackagedPlanContext) -> Iterator[None]:
    token = _PACKAGED_PLAN_CONTEXT.set(context)
    try:
        yield
    finally:
        _PACKAGED_PLAN_CONTEXT.reset(token)


def _packaged_plan_context(path: Path) -> _PackagedPlanContext | None:
    context = _PACKAGED_PLAN_CONTEXT.get()
    return context if context is not None and context.path == path else None


def _check_permission_lock(dir_fd: int, lock_fd: int) -> None:
    opened = os.fstat(lock_fd)
    try:
        current = os.stat(_PERMISSION_LOCK_NAME, dir_fd=dir_fd, follow_symlinks=False)
    except FileNotFoundError as exc:
        raise PermissionLockBusyError from exc
    if not os.path.samestat(opened, current):
        raise PermissionLockBusyError
    if (
        not stat.S_ISREG(opened.st_mode)
        or (stat.S_IMODE(opened.st_mode), opened.st_uid, opened.st_nlink, opened.st_size) != (_FILE_MODE, os.geteuid(), 1, 0)
    ):
        message = "permission destination lock must be an empty, user-owned 0600 regular file with one link"
        raise PermissionLockError(message)


@contextlib.contextmanager
def _permission_destination_lock(dir_fd: int, directory: Path, *, share: bool = False) -> Iterator[None]:
    """Lock a pinned settings directory through publication and provenance finalization.

    This writer unlinks the lock after publication, while still holding the
    flock. An opener that raced cleanup must verify the name still points to
    its inode after acquiring the flock. Combined sync can lend its lock to
    the ordinary writers in the same process and thread.
    """
    key = os.getpid(), get_ident(), directory
    shared = _SHARED_PERMISSION_LOCK.get()
    if shared is not None and shared[0] == key:
        try:
            _check_permission_lock(dir_fd, shared[1])
        except OSError as exc:
            message = "shared permission destination lock changed"
            raise PermissionLockError(message) from exc
        token = _SHARED_PERMISSION_LOCK.set(None)
        try:
            yield
        finally:
            _SHARED_PERMISSION_LOCK.reset(token)
        return

    lock_fd = None
    try:
        try:
            try:
                lock_fd = os.open(
                    _PERMISSION_LOCK_NAME, _PERMISSION_LOCK_FLAGS | os.O_CREAT | os.O_EXCL, _FILE_MODE, dir_fd=dir_fd
                )
            except FileExistsError:
                try:
                    lock_fd = os.open(_PERMISSION_LOCK_NAME, _PERMISSION_LOCK_FLAGS, dir_fd=dir_fd)
                except FileNotFoundError as exc:
                    raise PermissionLockBusyError from exc
            else:
                os.fchmod(lock_fd, _FILE_MODE)
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise PermissionLockBusyError from exc
            _check_permission_lock(dir_fd, lock_fd)
        except OSError as exc:
            message = "cannot acquire a safe permission destination lock"
            raise PermissionLockError(message) from exc
        token = _SHARED_PERMISSION_LOCK.set((key, lock_fd)) if share else None
        try:
            yield
        finally:
            if token is not None:
                _SHARED_PERMISSION_LOCK.reset(token)
            # A failed cleanup leaves an empty lock file available for reuse.
            with contextlib.suppress(OSError, PermissionLockError):
                _check_permission_lock(dir_fd, lock_fd)
                os.unlink(_PERMISSION_LOCK_NAME, dir_fd=dir_fd)
    finally:
        if lock_fd is not None:
            os.close(lock_fd)


# --------------------------------------------------------------------------- #
# Compilation
# --------------------------------------------------------------------------- #


def default_agy_settings_path() -> Path:
    """Return ``~/.gemini/antigravity-cli/settings.json`` for the current home directory."""
    try:
        return Path.home() / AGY_SETTINGS_HOME_RELPATH
    except RuntimeError as exc:
        message = f"cannot resolve the home directory for {_DISPLAY_SETTINGS_PATH}: {exc}"
        raise AgyPermissionSyncError(message) from exc


def compile_agy_rule(rule: PermissionRule) -> str:
    """Return the Antigravity rule string for one semantic rule."""
    if isinstance(rule, McpPermissionRule):
        if rule.effect == "allow" and (_has_glob(rule.server) or _has_glob(rule.tool)):
            message = f"refusing to compile wildcard MCP allow rule {rule.id!r}; allow rules must name one tool"
            raise AgyPermissionSyncError(message)
        return f"mcp({rule.server}/{rule.tool})"
    if isinstance(rule, ShellPermissionRule):
        return f"command({rule.command_pattern})"
    if isinstance(rule, FilePermissionRule):
        return f"{_AGY_FILE_TOOLS[rule.action]}({rule.path_pattern})"
    message = f"cannot compile {type(rule).__name__}; expected a semantic permission rule"
    raise AgyPermissionSyncError(message)


def compile_agy_permissions(
    policy: SemanticPermissionPolicy,
    *,
    scope: str = SCOPE_MCP,
    enabled_mcp_servers: Collection[str] | None = None,
) -> dict[str, Any]:
    """Project ``policy`` into Antigravity ``permissions.{deny,ask,allow}`` for ``scope``.

    ``enabled_mcp_servers`` restricts MCP rules to those servers. ``None`` keeps
    every MCP server the policy governs, including servers contributed by merged
    fragments. Under the default ``"mcp"`` scope, an MCP ``allow`` rule the
    policy marks as not ``global_safe`` is withheld, with a warning, because the
    target file is machine-global. An empty projection is refused because
    syncing it would prune every WorkBay-managed rule.
    """
    _require_policy(policy)
    _require_scope(scope)
    projected = _filter_policy(policy, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    warnings: list[dict[str, Any]] = []
    kept: list[PermissionRule] = []
    for rule in projected.rules:
        if scope == SCOPE_MCP and rule.effect == "allow" and not rule.global_safe:
            warnings.append(
                _warning(
                    "withheld_non_global_safe_allow",
                    f"rule {rule.id!r} is not global_safe; its allow is not projected into the machine-global "
                    f"{_DISPLAY_SETTINGS_PATH} under scope 'mcp'",
                    rule_id=rule.id,
                )
            )
            continue
        kept.append(rule)
    if not kept:
        message = (
            f"policy {policy.source} projects to an empty Antigravity permission set for scope {scope!r}"
            f" and MCP servers {_describe_servers(enabled_mcp_servers)}; refusing to emit it"
        )
        raise AgyPermissionSyncError(message)

    permissions: dict[str, list[str]] = {tier: [] for tier in TIERS}
    rules: list[dict[str, Any]] = []
    owner: dict[str, tuple[str, str]] = {}
    for rule in kept:
        compiled = compile_agy_rule(rule)
        prior = owner.get(compiled)
        if prior is not None:
            if prior[1] != rule.effect:
                message = (
                    f"rules {prior[0]!r} ({prior[1]}) and {rule.id!r} ({rule.effect}) both compile to "
                    f"{compiled!r} with different effects"
                )
                raise AgyPermissionSyncError(message)
            continue
        owner[compiled] = (rule.id, rule.effect)
        permissions[rule.effect].append(compiled)
        rules.append({"id": rule.id, "kind": rule.kind, "effect": rule.effect, "rule": compiled})
    for compiled in permissions["allow"]:
        if _is_broad_mcp_grant(compiled):
            message = f"refusing to emit broad MCP allow {compiled!r}"
            raise AgyPermissionSyncError(message)

    if enabled_mcp_servers is not None:
        governed = policy.mcp_servers()
        for server in sorted(set(enabled_mcp_servers) - governed):
            warnings.append(
                _warning(
                    "unknown_mcp_server",
                    f"MCP server {server!r} has no rules in the permission policy; its tools keep Antigravity's "
                    "default prompt",
                    server=server,
                )
            )
    blast_radius_warning = _BLAST_RADIUS_WARNING if scope == SCOPE_ALL else None
    if blast_radius_warning is not None:
        warnings.insert(0, _warning("blast_radius_warning", blast_radius_warning))
    return {
        "harness": HARNESS,
        "target_scope": "user_home",
        "scope": scope,
        "permissions": permissions,
        "rules": rules,
        "mcp_servers": sorted({rule.server for rule in kept if isinstance(rule, McpPermissionRule)}),
        "policy_digest": _policy_digest(SemanticPermissionPolicy(rules=tuple(kept), source=policy.source)),
        "warnings": warnings,
        "blast_radius_warning": blast_radius_warning,
    }


def _require_policy(policy: object) -> None:
    if not isinstance(policy, SemanticPermissionPolicy):
        message = f"expected a SemanticPermissionPolicy, not {type(policy).__name__}"
        raise AgyPermissionSyncError(message)


def _require_scope(scope: object) -> None:
    if not isinstance(scope, str) or scope not in VALID_SCOPES:
        message = f"invalid Antigravity permission scope {scope!r}; expected one of {', '.join(sorted(VALID_SCOPES))}"
        raise AgyPermissionSyncError(message)


def _filter_policy(
    policy: SemanticPermissionPolicy,
    *,
    scope: str,
    enabled_mcp_servers: Collection[str] | None,
) -> SemanticPermissionPolicy:
    kinds = ("mcp",) if scope == SCOPE_MCP else None
    try:
        return policy.filter(
            kinds=kinds,
            mcp_servers=enabled_mcp_servers,
            global_safe_only=scope == SCOPE_GLOBAL_SAFE,
        )
    except SemanticPermissionPolicyError as exc:
        raise AgyPermissionSyncError(str(exc)) from exc


def _describe_servers(enabled_mcp_servers: Collection[str] | None) -> str:
    return "<all>" if enabled_mcp_servers is None else repr(sorted(enabled_mcp_servers))


def _policy_digest(policy: SemanticPermissionPolicy) -> str:
    canonical = json.dumps(policy.to_dict(), sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _has_glob(text: str) -> bool:
    return any(char in _GLOB_CHARS for char in text)


def _is_broad_mcp_grant(rule: str) -> bool:
    """Return whether ``rule`` grants more than one named MCP tool."""
    match = _MCP_RULE_RE.fullmatch(rule.strip())
    if match is None:
        return False
    server, separator, tool = match.group(1).partition("/")
    return not separator or not server or not tool or _has_glob(server) or _has_glob(tool)


def _mcp_rule_server(rule: str) -> str | None:
    match = _MCP_RULE_RE.fullmatch(rule.strip())
    if match is None:
        return None
    return match.group(1).partition("/")[0]


def _warning(code: str, message: str, **extra: Any) -> dict[str, Any]:
    return {"code": code, "message": message, **extra}


# --------------------------------------------------------------------------- #
# Path resolution and symlink-free filesystem access
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class _Location:
    settings_path: Path
    sidecar_path: Path
    anchor: Path
    dir_parts: tuple[str, ...]
    settings_name: str
    sidecar_name: str


def _resolve_location(settings_path: Path | None) -> _Location:
    raw = default_agy_settings_path() if settings_path is None else settings_path
    if not isinstance(raw, (str, os.PathLike)):
        message = f"settings_path must be a path, not {type(raw).__name__}"
        raise AgyPermissionSyncError(message)
    candidate = Path(os.path.expanduser(os.fspath(raw)))
    if ".." in candidate.parts:
        message = f"settings path {str(candidate)!r} must not contain a '..' segment"
        raise AgyPermissionSyncError(message)
    if not candidate.is_absolute():
        candidate = Path.cwd() / candidate
    name = candidate.name
    if not name or candidate.parent == candidate:
        message = f"settings path {str(candidate)!r} does not name a file"
        raise AgyPermissionSyncError(message)
    if name == MANAGED_SIDECAR_FILENAME:
        message = f"settings path {str(candidate)!r} collides with the managed provenance sidecar name"
        raise AgyPermissionSyncError(message)
    if name == _PERMISSION_LOCK_NAME:
        message = "settings path collides with the permission destination lock"
        raise AgyPermissionSyncError(message)
    if name.startswith(_OPERATOR_PENDING_PREFIX):
        message = "settings path collides with an operator pending-write marker"
        raise AgyPermissionSyncError(message)
    parent = candidate.parent
    anchor = Path(candidate.anchor)
    with contextlib.suppress(RuntimeError):
        home = Path(os.path.abspath(Path.home()))
        if parent == home or parent.is_relative_to(home):
            anchor = home
    dir_parts = parent.relative_to(anchor).parts
    return _Location(
        settings_path=candidate,
        sidecar_path=parent / MANAGED_SIDECAR_FILENAME,
        anchor=anchor,
        dir_parts=dir_parts,
        settings_name=name,
        sidecar_name=MANAGED_SIDECAR_FILENAME,
    )


def _require_dir_fd_support() -> None:
    needed = (os.open, os.stat, os.mkdir, os.unlink, os.rename)
    if not all(function in os.supports_dir_fd for function in needed) or os.stat not in os.supports_follow_symlinks:
        message = "this platform lacks the directory-descriptor operations required for symlink-free sync"
        raise AgyPermissionSyncError(message)


def _refusal(path: Path, problem: str) -> AgyPermissionSyncError:
    return AgyPermissionSyncError(f"refusing {path}: {problem}")


def _open_settings_dir(location: _Location, *, create: bool) -> int | None:
    """Open the settings directory without following any symlink below the anchor.

    Returns ``None`` when a component is missing and ``create`` is false.
    Missing directories are created ``0700`` when ``create`` is true.
    """
    _require_dir_fd_support()
    current = location.anchor
    try:
        fd = os.open(current, _DIR_FLAGS)
    except FileNotFoundError as exc:
        if not create:
            return None
        raise _refusal(current, "anchor directory does not exist") from exc
    except OSError as exc:
        raise _refusal(current, f"cannot open anchor directory ({exc.strerror or exc})") from exc
    for part in location.dir_parts:
        current = current / part
        try:
            child = _open_child_dir(fd, part, current, create=create)
        finally:
            os.close(fd)
        if child is None:
            return None
        fd = child
    return fd


def _open_child_dir(dir_fd: int, part: str, display: Path, *, create: bool) -> int | None:
    """Open one directory component of the settings path with ``O_NOFOLLOW``."""
    info = _lstat_at(dir_fd, part, display)
    if info is None:
        if not create:
            return None
        try:
            os.mkdir(part, _DIR_MODE, dir_fd=dir_fd)
        except FileExistsError:
            pass
        except OSError as exc:
            raise _refusal(display, f"cannot create directory ({exc.strerror or exc})") from exc
        info = _lstat_at(dir_fd, part, display)
        if info is None:
            raise _refusal(display, "directory vanished after creation")
    if stat.S_ISLNK(info.st_mode):
        raise _refusal(display, "path component is a symlink")
    if not stat.S_ISDIR(info.st_mode):
        raise _refusal(display, "path component is not a directory")
    try:
        return os.open(part, _DIR_FLAGS | os.O_NOFOLLOW, dir_fd=dir_fd)
    except OSError as exc:
        problem = f"cannot open directory without following symlinks ({exc.strerror or exc})"
        raise _refusal(display, problem) from exc


def _lstat_at(dir_fd: int, name: str, display: Path) -> os.stat_result | None:
    try:
        return os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise _refusal(display, f"cannot stat ({exc.strerror or exc})") from exc


def _require_regular(info: os.stat_result, display: Path) -> None:
    if stat.S_ISLNK(info.st_mode):
        raise _refusal(display, "is a symlink; name the regular file itself")
    if stat.S_ISDIR(info.st_mode):
        raise _refusal(display, "is a directory, not a regular file")
    if not stat.S_ISREG(info.st_mode):
        raise _refusal(display, "is not a regular file")


def _require_file_size(size: int, display: Path) -> None:
    if size > _MAX_FILE_BYTES:
        raise _refusal(display, f"is larger than {_MAX_FILE_BYTES} bytes")


def _read_regular_at(dir_fd: int, name: str, display: Path) -> bytes | None:
    """Read a regular, non-symlink file relative to ``dir_fd``; ``None`` when absent."""
    info = _lstat_at(dir_fd, name, display)
    if info is None:
        return None
    _require_regular(info, display)
    try:
        fd = os.open(name, _READ_FLAGS, dir_fd=dir_fd)
    except FileNotFoundError as exc:
        raise _refusal(display, "vanished while being read") from exc
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise _refusal(display, "is a symlink; name the regular file itself") from exc
        raise _refusal(display, f"cannot open ({exc.strerror or exc})") from exc
    try:
        opened = os.fstat(fd)
        _require_regular(opened, display)
        if (opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino):
            raise _refusal(display, "was replaced while being read")
        _require_file_size(opened.st_size, display)
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 1024 * 1024)
            if not chunk:
                break
            total += len(chunk)
            _require_file_size(total, display)
            chunks.append(chunk)
        return b"".join(chunks)
    except OSError as exc:
        raise _refusal(display, f"cannot read ({exc.strerror or exc})") from exc
    finally:
        os.close(fd)


def _check_destination_at(dir_fd: int, name: str, display: Path) -> None:
    info = _lstat_at(dir_fd, name, display)
    if info is not None:
        _require_regular(info, display)


def _atomic_write_at(dir_fd: int, name: str, data: bytes, display: Path) -> None:
    """Atomically replace ``name`` in ``dir_fd`` with a fresh ``0600`` regular file holding ``data``."""
    temporary: str | None = None
    temp_fd: int | None = None
    try:
        for _attempt in range(16):
            candidate = f".{name}.workbay-{secrets.token_hex(8)}.tmp"
            try:
                temp_fd = os.open(candidate, _TEMP_FLAGS, _FILE_MODE, dir_fd=dir_fd)
            except FileExistsError:
                continue
            temporary = candidate
            break
        if temp_fd is None or temporary is None:
            raise _refusal(display, "could not create a unique temporary file")
        os.fchmod(temp_fd, _FILE_MODE)
        view = memoryview(data)
        while view:
            written = os.write(temp_fd, view)
            view = view[written:]
        os.fsync(temp_fd)
        written_info = os.fstat(temp_fd)
        os.close(temp_fd)
        temp_fd = None
        _check_destination_at(dir_fd, name, display)
        os.replace(temporary, name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        temporary = None
        # Best-effort durability of the rename itself; the swap is already atomic.
        with contextlib.suppress(OSError):
            os.fsync(dir_fd)
        landed = _lstat_at(dir_fd, name, display)
        if landed is None:
            raise _refusal(display, "vanished after the atomic rename")
        _require_regular(landed, display)
        if (landed.st_dev, landed.st_ino) != (written_info.st_dev, written_info.st_ino):
            raise _refusal(display, "was replaced by another writer after the atomic rename")
    except AgyPermissionSyncError:
        raise
    except OSError as exc:
        raise _refusal(display, f"atomic write failed ({exc.strerror or exc})") from exc
    finally:
        if temp_fd is not None:
            os.close(temp_fd)
        if temporary is not None:
            with contextlib.suppress(OSError):
                os.unlink(temporary, dir_fd=dir_fd)


@dataclass(frozen=True)
class _Snapshot:
    settings_bytes: bytes | None
    sidecar_bytes: bytes | None


def _read_snapshot(location: _Location, *, include_sidecar: bool = True) -> _Snapshot:
    dir_fd = _open_settings_dir(location, create=False)
    if dir_fd is None:
        return _Snapshot(settings_bytes=None, sidecar_bytes=None)
    try:
        settings = _read_regular_at(dir_fd, location.settings_name, location.settings_path)
        sidecar = _read_regular_at(dir_fd, location.sidecar_name, location.sidecar_path) if include_sidecar else None
    finally:
        os.close(dir_fd)
    return _Snapshot(settings_bytes=settings, sidecar_bytes=sidecar)


# --------------------------------------------------------------------------- #
# Strict JSON
# --------------------------------------------------------------------------- #


class _StrictJsonError(ValueError):
    pass


def _object_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for key, value in pairs:
        if key in payload:
            message = f"duplicate JSON key {key!r}"
            raise _StrictJsonError(message)
        payload[key] = value
    return payload


def _reject_constant(constant: str) -> Any:
    message = f"non-standard JSON constant {constant!r}"
    raise _StrictJsonError(message)


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        message = f"number {text!r} is not representable as a finite float"
        raise _StrictJsonError(message)
    return value


def _loads_strict(data: bytes, display: Path) -> Any:
    try:
        return json.loads(
            data.decode("utf-8"),
            object_pairs_hook=_object_pairs,
            parse_constant=_reject_constant,
            parse_float=_finite_float,
        )
    except (ValueError, RecursionError) as exc:
        raise _refusal(
            display, f"is not valid JSON ({exc}); fix or remove it by hand, WorkBay will not overwrite it"
        ) from exc


def _dumps(payload: Any) -> bytes:
    try:
        return (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    except UnicodeEncodeError:
        # Lone surrogates from ``\udXXX`` escapes survive only as escapes.
        return (json.dumps(payload, indent=2, ensure_ascii=True) + "\n").encode("utf-8")


# --------------------------------------------------------------------------- #
# Settings and sidecar parsing
# --------------------------------------------------------------------------- #


def _parse_settings(data: bytes | None, display: Path) -> dict[str, Any]:
    if data is None:
        return {}
    payload = _loads_strict(data, display)
    if not isinstance(payload, dict):
        raise _refusal(display, f"top-level JSON must be an object, not {type(payload).__name__}")
    permissions = payload.get("permissions")
    if "permissions" in payload and not isinstance(permissions, dict):
        raise _refusal(display, f"'permissions' must be an object, not {type(permissions).__name__}")
    if isinstance(permissions, dict):
        for tier in TIERS:
            if tier not in permissions:
                continue
            entries = permissions[tier]
            if not isinstance(entries, list) or not all(isinstance(entry, str) for entry in entries):
                raise _refusal(display, f"'permissions.{tier}' must be a list of strings")
    return payload


def _existing_tiers(settings: Mapping[str, Any]) -> dict[str, list[str]]:
    permissions = settings.get("permissions")
    if not isinstance(permissions, dict):
        return {tier: [] for tier in TIERS}
    return {tier: list(permissions.get(tier, [])) for tier in TIERS}


def _empty_managed() -> dict[str, set[str]]:
    return {tier: set() for tier in TIERS}


def _permission_bytes_digest(data: bytes | None) -> str | None:
    return None if data is None else hashlib.sha256(data).hexdigest()


def _is_sha256_digest(value: object) -> bool:
    return isinstance(value, str) and _SHA256_HEX.fullmatch(value) is not None


def _stage_packaged_sidecar(
    record: dict[str, Any], next_ownership: Mapping[str, Any], before: bytes | None, after: bytes,
) -> dict[str, Any]:
    return {
        **record,
        "pending": {
            "before": _permission_bytes_digest(before),
            "after": _permission_bytes_digest(after),
            **next_ownership,
        },
    }


def _settled_packaged_record(
    record: dict[str, Any], settings: bytes | None, read_managed: Callable[[object], dict[str, list[str]]],
    *, metadata_fields: tuple[str, ...] = (),
) -> dict[str, Any]:
    settled = {**record, "managed": read_managed(record["managed"])}
    if "pending" not in settled:
        return settled
    pending = settled.pop("pending")
    # Legacy AGY journals recorded the requested policy metadata at the top level.
    if (
        not isinstance(pending, dict)
        or pending.keys() not in (_PENDING_SIDECAR_FIELDS, _PENDING_SIDECAR_FIELDS.union(metadata_fields))
        or not _is_sha256_digest(pending["after"])
        or (pending["before"] is not None and not _is_sha256_digest(pending["before"]))
        or pending["before"] == pending["after"]
        or any(not isinstance(pending[field], str) for field in metadata_fields if field in pending)
    ):
        message = "invalid pending write in packaged permission provenance"
        raise ValueError(message)
    next_managed = read_managed(pending["managed"])
    digest = _permission_bytes_digest(settings)
    if digest == pending["after"]:
        settled.update({field: pending[field] for field in metadata_fields if field in pending})
        settled["managed"] = next_managed
    elif digest != pending["before"]:
        message = "settings changed after an interrupted packaged permission sync; provenance is ambiguous"
        raise ValueError(message)
    return settled


def _parse_agy_managed(managed: object, display: Path) -> dict[str, list[str]]:
    if not isinstance(managed, dict) or set(managed) != set(TIERS):
        raise _refusal(display, f"managed sidecar 'managed' must have exactly the tiers {list(TIERS)}")
    for tier in TIERS:
        entries = managed[tier]
        if not isinstance(entries, list) or not all(isinstance(entry, str) for entry in entries):
            raise _refusal(display, f"managed sidecar tier {tier!r} must be a list of strings")
        if len(set(entries)) != len(entries):
            raise _refusal(display, f"managed sidecar tier {tier!r} has duplicate entries")
    return managed


def _parse_sidecar(
    data: bytes | None, location: _Location, settings: bytes | None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Return the stored record and its settled image for the settings on disk."""
    display = location.sidecar_path
    if data is None:
        return None, None
    payload = _loads_strict(data, display)
    if not isinstance(payload, dict) or set(payload) - {"pending"} != _SIDECAR_FIELDS:
        raise _refusal(display, f"managed provenance sidecar must have the fields {sorted(_SIDECAR_FIELDS)}")
    if type(payload["schema"]) is not int or payload["schema"] != MANAGED_SIDECAR_SCHEMA:
        raise _refusal(display, f"unsupported managed sidecar schema {payload['schema']!r}")
    if payload["harness"] != HARNESS or payload["generator"] != _SIDECAR_GENERATOR:
        raise _refusal(display, "managed sidecar was not written by the WorkBay Antigravity sync")
    if payload["settings_file"] != location.settings_name:
        raise _refusal(
            display,
            f"managed sidecar records provenance for {payload['settings_file']!r}, not {location.settings_name!r}",
        )
    if not all(isinstance(payload[field], str) for field in _AGY_POLICY_FIELDS):
        raise _refusal(display, "managed sidecar scope and policy_digest must be strings")
    try:
        settled = _settled_packaged_record(
            payload, settings, lambda entries: _parse_agy_managed(entries, display), metadata_fields=_AGY_POLICY_FIELDS,
        )
    except AgyPermissionSyncError:
        raise
    except ValueError as exc:
        raise _refusal(display, str(exc)) from exc
    return payload, settled


def _sidecar_payload(
    location: _Location,
    *,
    scope: str,
    policy_digest: str,
    managed: Mapping[str, Collection[str]],
) -> dict[str, Any]:
    return {
        "schema": MANAGED_SIDECAR_SCHEMA,
        "generator": _SIDECAR_GENERATOR,
        "harness": HARNESS,
        "settings_file": location.settings_name,
        "scope": scope,
        "policy_digest": policy_digest,
        "managed": {tier: sorted(managed[tier]) for tier in TIERS},
    }


# --------------------------------------------------------------------------- #
# Monotonic merge
# --------------------------------------------------------------------------- #


@dataclass
class _MergeResult:
    tiers: dict[str, list[str]]
    managed: dict[str, set[str]]
    added: list[dict[str, str]]
    removed: list[dict[str, str]]
    preserved_stricter: list[dict[str, str]]
    warnings: list[dict[str, Any]]


def _strictest(tiers: Sequence[str]) -> str | None:
    return max(tiers, key=TIER_RANK.__getitem__, default=None)


def _merge(
    existing: Mapping[str, list[str]],
    old_managed: Mapping[str, set[str]],
    desired: Mapping[str, list[str]],
    *,
    relinquished: Mapping[str, list[str]],
    incoming: Mapping[str, list[str]],
) -> _MergeResult:
    """Monotonically merge WorkBay's ``desired`` tiers into ``existing``.

    An entry is WorkBay-managed when it appears in ``old_managed`` for that
    tier; every other entry is user-authored and is never removed. WorkBay's
    placement of a rule is suppressed when the user already holds the rule in
    an equal or stricter tier.
    """
    present = {tier: set(existing[tier]) for tier in TIERS}
    managed_present = {tier: old_managed[tier] & present[tier] for tier in TIERS}
    adoptable = {}
    user_tiers: dict[str, list[str]] = {}
    for tier in TIERS:
        retiring = set(relinquished.get(tier, ())).intersection(present[tier]).difference(managed_present[tier])
        adoptable[tier] = retiring.intersection(desired[tier])
        # Accepted placements transfer ownership. The operator journal prunes
        # the other retiring occurrences, including candidates suppressed below.
        copies = Counter(existing[tier])
        user = present[tier] - managed_present[tier]
        user.difference_update(rule for rule in retiring if copies[rule] == 1)
        for rule in user:
            user_tiers.setdefault(rule, []).append(tier)

    placement: dict[str, str] = {}
    preserved_stricter: list[dict[str, str]] = []
    warnings: list[dict[str, Any]] = []
    incoming_guards = {tier: set(incoming.get(tier, ())) for tier in TIERS[:-1]}
    for tier in TIERS:
        for rule in desired[tier]:
            user_tier = _strictest(user_tiers.get(rule, ()))
            operator_tier = next((guard for guard, rules in incoming_guards.items() if rule in rules), None)
            if operator_tier is not None and TIER_RANK[operator_tier] > TIER_RANK[tier]:
                preserved_stricter.append(
                    {
                        "rule": rule,
                        "operator_effect": operator_tier,
                        "workbay_effect": tier,
                        "note": "preserved_stricter_operator_rule",
                    }
                )
                continue
            if user_tier is None:
                placement[rule] = tier
                continue
            if TIER_RANK[user_tier] > TIER_RANK[tier]:
                preserved_stricter.append(
                    {
                        "rule": rule,
                        "user_effect": user_tier,
                        "workbay_effect": tier,
                        "note": "preserved_stricter_user_rule",
                    }
                )
            elif TIER_RANK[user_tier] < TIER_RANK[tier]:
                placement[rule] = tier
                warnings.append(
                    _warning(
                        "shadowed_weaker_user_rule",
                        f"user rule {rule!r} in {user_tier!r} is kept verbatim; WorkBay's stricter {tier!r} entry "
                        "takes precedence",
                        rule=rule,
                        user_effect=user_tier,
                        workbay_effect=tier,
                    )
                )
            # Equal tier: the user's own entry already expresses it; never claim it.

    desired_rules = {rule for tier in TIERS for rule in desired[tier]}
    stricter_rules = {entry["rule"]: entry["note"].removeprefix("preserved_") for entry in preserved_stricter}
    tiers = {tier: list(existing[tier]) for tier in TIERS}
    removed: list[dict[str, str]] = []
    for tier in TIERS:
        for rule in sorted(managed_present[tier], key=existing[tier].index):
            if placement.get(rule) == tier:
                continue
            if rule not in desired_rules:
                reason = "no_longer_desired"
            elif rule in placement:
                reason = "moved_to_" + placement[rule]
            elif rule in stricter_rules:
                reason = "superseded_by_" + stricter_rules[rule]
            else:
                reason = "covered_by_user_rule"
            # Remove only the last occurrence: WorkBay appended exactly one.
            index = len(tiers[tier]) - 1 - tiers[tier][::-1].index(rule)
            del tiers[tier][index]
            removed.append({"effect": tier, "rule": rule, "reason": reason})

    added: list[dict[str, str]] = []
    new_managed = _empty_managed()
    for tier in TIERS:
        for rule in desired[tier]:
            if placement.get(rule) != tier:
                continue
            new_managed[tier].add(rule)
            if rule not in managed_present[tier] and rule not in adoptable[tier]:
                tiers[tier].append(rule)
                added.append({"effect": tier, "rule": rule})

    for entry in removed:
        tier, rule = entry["effect"], entry["rule"]
        if tier == "allow":
            continue
        remaining = _strictest([held for held in TIERS if rule in tiers[held]])
        if remaining is None or TIER_RANK[remaining] < TIER_RANK[tier]:
            warnings.append(
                _warning(
                    "weakened_managed_guard",
                    f"WorkBay-managed {tier!r} rule {rule!r} is pruned ({entry['reason']}); the settings file will "
                    f"hold it {'nowhere' if remaining is None else f'only in {remaining!r}'}",
                    rule=rule,
                    effect=tier,
                    remaining_effect=remaining,
                )
            )
    return _MergeResult(
        tiers=tiers,
        managed=new_managed,
        added=added,
        removed=removed,
        preserved_stricter=preserved_stricter,
        warnings=warnings,
    )


def _render_settings(settings: Mapping[str, Any], tiers: Mapping[str, list[str]]) -> dict[str, Any]:
    rendered = dict(settings)
    original = settings.get("permissions")
    permissions = dict(original) if isinstance(original, dict) else {}
    for tier in TIERS:
        if tier in permissions or tiers[tier]:
            permissions[tier] = list(tiers[tier])
    if isinstance(original, dict) or permissions:
        rendered["permissions"] = permissions
    return rendered


# --------------------------------------------------------------------------- #
# Plan / apply / inspect
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class _Plan:
    location: _Location
    snapshot: _Snapshot
    report: dict[str, Any]
    settings_bytes: bytes | None
    sidecar_bytes: bytes | None
    interim_sidecar_bytes: bytes | None


def _preflight_agy_plan(plan: _Plan) -> None:
    for path, payload in (
        (plan.location.sidecar_path, plan.interim_sidecar_bytes),
        (plan.location.settings_path, plan.settings_bytes),
        (plan.location.sidecar_path, plan.sidecar_bytes),
    ):
        if payload is not None:
            _require_file_size(len(payload), path)


def _build_plan(
    policy: SemanticPermissionPolicy,
    *,
    settings_path: Path | None,
    scope: str,
    enabled_mcp_servers: Collection[str] | None,
) -> _Plan:
    compiled = compile_agy_permissions(policy, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    location = _resolve_location(settings_path)
    snapshot = _read_snapshot(location)
    settings = _parse_settings(snapshot.settings_bytes, location.settings_path)
    sidecar, settled = _parse_sidecar(snapshot.sidecar_bytes, location, snapshot.settings_bytes)
    recorded = {tier: [] for tier in TIERS} if settled is None else settled["managed"]
    old_managed = {tier: set(recorded[tier]) for tier in TIERS}

    desired: dict[str, list[str]] = compiled["permissions"]
    context = _packaged_plan_context(location.settings_path)
    merged = _merge(
        _existing_tiers(settings), old_managed, desired,
        relinquished={} if context is None else context.relinquished,
        incoming={} if context is None else context.operator_desired,
    )
    rendered = _render_settings(settings, merged.tiers)
    settings_changed = snapshot.settings_bytes is None and bool(merged.added)
    if snapshot.settings_bytes is not None:
        settings_changed = rendered != settings
    new_settings_bytes = _dumps(rendered) if settings_changed else None

    sidecar_payload = _sidecar_payload(
        location, scope=scope, policy_digest=compiled["policy_digest"], managed=merged.managed
    )
    sidecar_changed = sidecar_payload != sidecar
    if sidecar is None and not settings_changed and not any(merged.managed.values()):
        # Nothing WorkBay-managed to record and nothing to write: stay read-only.
        sidecar_changed = False
    new_sidecar_bytes = _dumps(sidecar_payload) if sidecar_changed or settings_changed else None
    interim_sidecar_bytes = None
    if new_settings_bytes is not None:
        prior = {**sidecar_payload, "managed": recorded} if settled is None else settled
        next_ownership = {field: sidecar_payload[field] for field in ("managed", *_AGY_POLICY_FIELDS)}
        interim_sidecar_bytes = _dumps(
            _stage_packaged_sidecar(prior, next_ownership, snapshot.settings_bytes, new_settings_bytes)
        )

    changed = settings_changed or sidecar_changed
    warnings = list(compiled["warnings"]) + merged.warnings
    report: dict[str, Any] = {
        "harness": HARNESS,
        "status": "would_change" if changed else "unchanged",
        "changed": changed,
        "settings_changed": settings_changed,
        "sidecar_changed": sidecar_changed,
        "dry_run": True,
        "applied": False,
        "settings_path": str(location.settings_path),
        "sidecar_path": str(location.sidecar_path),
        "settings_exists": snapshot.settings_bytes is not None,
        "scope": scope,
        "mcp_servers": compiled["mcp_servers"],
        "policy_digest": compiled["policy_digest"],
        "added": merged.added,
        "removed": merged.removed,
        "preserved_stricter": merged.preserved_stricter,
        "warnings": warnings,
        "blast_radius_warning": compiled["blast_radius_warning"],
        "desired_permissions": {tier: list(desired[tier]) for tier in TIERS},
        "resulting_permissions": {tier: list(merged.tiers[tier]) for tier in TIERS},
        "managed_rules": {tier: sorted(merged.managed[tier]) for tier in TIERS},
    }
    return _Plan(
        location=location,
        snapshot=snapshot,
        report=report,
        settings_bytes=new_settings_bytes,
        sidecar_bytes=new_sidecar_bytes,
        interim_sidecar_bytes=interim_sidecar_bytes,
    )


def plan_agy_permissions_sync(
    policy: SemanticPermissionPolicy,
    *,
    settings_path: Path | None = None,
    scope: str = SCOPE_MCP,
    enabled_mcp_servers: Collection[str] | None = None,
) -> dict[str, Any]:
    """Preview the Antigravity permission sync without writing anything.

    The returned report has ``status`` (``"unchanged"`` or ``"would_change"``),
    ``changed``, ``settings_path``, ``scope``, the ``added`` and ``removed``
    entries (``{"effect", "rule"}``, plus a ``reason`` on removals),
    ``preserved_stricter`` notes, structured ``warnings`` (``{"code",
    "message"}``), ``desired_permissions``, and the ``resulting_permissions``
    the file would hold after the sync.
    """
    plan = _build_plan(policy, settings_path=settings_path, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    context = _packaged_plan_context(plan.location.settings_path)
    if context is not None:
        _preflight_agy_plan(plan)
        context.settings_bytes = plan.settings_bytes
        context.managed = plan.report["managed_rules"]
        context.publish = lambda: str(_publish_agy_plan(plan)["status"])
    return plan.report


def apply_agy_permissions_sync(
    policy: SemanticPermissionPolicy,
    *,
    settings_path: Path | None = None,
    scope: str = SCOPE_MCP,
    enabled_mcp_servers: Collection[str] | None = None,
    apply: bool = False,
) -> dict[str, Any]:
    """Sync WorkBay's Antigravity permissions; a dry run unless ``apply=True``.

    With ``apply=True`` and pending changes, missing directories are created
    ``0700``. The settings file and sidecar are then written atomically as
    ``0600`` files, and ``status`` becomes ``"applied"``. When nothing changed,
    nothing is written and ``status`` is ``"unchanged"``.
    """
    if type(apply) is not bool:
        message = "apply must be a boolean"
        raise AgyPermissionSyncError(message)
    plan = _build_plan(policy, settings_path=settings_path, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    return _publish_agy_plan(plan) if apply else plan.report


def _publish_agy_plan(plan: _Plan) -> dict[str, Any]:
    report = dict(plan.report)
    if not report["changed"]:
        report["dry_run"] = False
        return report

    from workbay_bootstrap.operator_permissions import _require_no_pending_operator_write

    _preflight_agy_plan(plan)
    location = plan.location
    if not os.path.lexists(location.settings_path.parent):
        _require_no_pending_operator_write(location.settings_path)
    dir_fd = _open_settings_dir(location, create=True)
    if dir_fd is None:  # pragma: no cover - create=True never returns None
        raise _refusal(location.settings_path.parent, "cannot open the settings directory")
    try:
        with _permission_destination_lock(dir_fd, location.settings_path.parent):
            _require_no_pending_operator_write(location.settings_path, dir_fd=dir_fd)
            current = _Snapshot(
                settings_bytes=_read_regular_at(dir_fd, location.settings_name, location.settings_path),
                sidecar_bytes=_read_regular_at(dir_fd, location.sidecar_name, location.sidecar_path),
            )
            if current != plan.snapshot:
                raise _refusal(
                    location.settings_path,
                    "settings or managed sidecar changed while the sync was being planned; re-run the sync",
                )
            _check_destination_at(dir_fd, location.settings_name, location.settings_path)
            _check_destination_at(dir_fd, location.sidecar_name, location.sidecar_path)
            if plan.settings_bytes is not None:
                if plan.interim_sidecar_bytes is not None:
                    _atomic_write_at(dir_fd, location.sidecar_name, plan.interim_sidecar_bytes, location.sidecar_path)
                _atomic_write_at(dir_fd, location.settings_name, plan.settings_bytes, location.settings_path)
            if plan.sidecar_bytes is not None:
                expected_settings = plan.snapshot.settings_bytes if plan.settings_bytes is None else plan.settings_bytes
                if _read_regular_at(dir_fd, location.settings_name, location.settings_path) != expected_settings:
                    raise _refusal(location.settings_path, "settings changed before provenance finalization; re-run the sync")
                _atomic_write_at(dir_fd, location.sidecar_name, plan.sidecar_bytes, location.sidecar_path)
    finally:
        os.close(dir_fd)
    report.update(status="applied", dry_run=False, applied=True)
    return report


def inspect_agy_permissions_drift(
    policy: SemanticPermissionPolicy,
    *,
    settings_path: Path | None = None,
    scope: str = SCOPE_MCP,
    enabled_mcp_servers: Collection[str] | None = None,
) -> dict[str, Any]:
    """Read-only drift and wildcard-bypass check of the Antigravity settings file.

    Findings (each ``{"kind", "severity", "message", ...}``):

    * ``missing_required_rule`` (``error``): a desired ``deny``/``ask`` rule is
      absent from its tier and from every stricter tier. ``present_in`` names a
      weaker tier that holds it, if any.
    * ``broad_mcp_grant`` (``error`` for a server the policy governs or a
      wildcard server, ``warning`` otherwise): an ``allow`` entry such as
      ``mcp(<server>/*)`` grants more than one named tool.
    * ``missing_allow_rule`` (``info``): a desired ``allow`` rule is absent and
      the tool will keep prompting.
    * ``stale_managed_rule`` (``info``): a WorkBay-managed entry left the desired
      projection and a re-sync would prune it.

    ``status`` is ``"unsafe"`` when there is any error, ``"drift"`` when there
    are only warnings or info findings, and ``"clean"`` when there are none. When
    the settings file does not exist, ``status`` is ``"absent"`` and ``ok`` is
    true; the per-rule findings are still listed so ``permissions-audit`` can be
    strict.
    """
    compiled = compile_agy_permissions(policy, scope=scope, enabled_mcp_servers=enabled_mcp_servers)
    location = _resolve_location(settings_path)
    snapshot = _read_snapshot(location)
    settings = _parse_settings(snapshot.settings_bytes, location.settings_path)
    _sidecar, settled = _parse_sidecar(snapshot.sidecar_bytes, location, snapshot.settings_bytes)
    managed = {tier: [] for tier in TIERS} if settled is None else settled["managed"]
    existing = _existing_tiers(settings)
    present = {tier: set(existing[tier]) for tier in TIERS}
    desired: dict[str, list[str]] = compiled["permissions"]

    findings: list[dict[str, Any]] = []
    for tier in ("deny", "ask"):
        for rule in desired[tier]:
            holding = [held for held in TIERS if rule in present[held]]
            if any(TIER_RANK[held] >= TIER_RANK[tier] for held in holding):
                continue
            finding = {
                "kind": "missing_required_rule",
                "severity": "error",
                "effect": tier,
                "rule": rule,
                "present_in": _strictest(holding),
                "message": f"required {tier!r} rule {rule!r} is missing from {location.settings_path}",
            }
            if holding:
                finding["message"] = (
                    f"required {tier!r} rule {rule!r} is only present in the weaker {_strictest(holding)!r} tier"
                )
            findings.append(finding)

    governed = policy.mcp_servers()
    for rule in existing["allow"]:
        if not _is_broad_mcp_grant(rule):
            continue
        server = _mcp_rule_server(rule) or ""
        severe = server in governed or not server or _has_glob(server)
        findings.append(
            {
                "kind": "broad_mcp_grant",
                "severity": "error" if severe else "warning",
                "effect": "allow",
                "rule": rule,
                "server": server,
                "message": (
                    f"allow entry {rule!r} grants every tool of an MCP server; name each read-only tool explicitly "
                    "so new mutating tools keep prompting"
                ),
            }
        )

    for rule in desired["allow"]:
        if any(rule in present[tier] for tier in TIERS):
            continue
        findings.append(
            {
                "kind": "missing_allow_rule",
                "severity": "info",
                "effect": "allow",
                "rule": rule,
                "message": f"allow rule {rule!r} is not synced; Antigravity will keep prompting for it",
            }
        )

    for tier in TIERS:
        wanted = set(desired[tier])
        for rule in sorted((set(managed[tier]) & present[tier]) - wanted):
            findings.append(
                {
                    "kind": "stale_managed_rule",
                    "severity": "info",
                    "effect": tier,
                    "rule": rule,
                    "message": f"WorkBay-managed {tier!r} rule {rule!r} is no longer desired; re-sync to prune it",
                }
            )

    severities = {finding["severity"] for finding in findings}
    settings_exists = snapshot.settings_bytes is not None
    if not settings_exists:
        status = "absent"
    elif "error" in severities:
        status = "unsafe"
    elif severities:
        status = "drift"
    else:
        status = "clean"
    return {
        "harness": HARNESS,
        "status": status,
        "ok": not settings_exists or "error" not in severities,
        "clean": settings_exists and not findings,
        "settings_path": str(location.settings_path),
        "settings_exists": settings_exists,
        "scope": scope,
        "findings": findings,
        "missing_required": [f for f in findings if f["kind"] == "missing_required_rule"],
        "missing_allow": [f for f in findings if f["kind"] == "missing_allow_rule"],
        "wildcard_grants": [f for f in findings if f["kind"] == "broad_mcp_grant"],
        "warnings": list(compiled["warnings"]),
        "blast_radius_warning": compiled["blast_radius_warning"],
        "desired_permissions": {tier: list(desired[tier]) for tier in TIERS},
    }
