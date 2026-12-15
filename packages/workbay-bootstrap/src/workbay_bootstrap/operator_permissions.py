"""Project one private operator template without modifying the shipped policy.

Only rules appended by this projector are eligible for pruning. Existing rules
take precedence in stricter tiers, and a Cursor ask never becomes an allow.
Preview is read-only. Apply journals ownership around the settings writes and
refuses unsafe paths, invalid files, and changes to the inputs of the plan.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import stat
import unicodedata
from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from workbay_bootstrap import agy_permissions, harness_permissions
from workbay_bootstrap.agy_permissions import (
    _DIR_FLAGS,
    _OPERATOR_PENDING_PREFIX,
    _PERMISSION_LOCK_NAME,
    _TEMP_FLAGS,
    AGY_SETTINGS_HOME_RELPATH,
    MANAGED_SIDECAR_FILENAME,
    TIERS,
    AgyPermissionSyncError,
    PermissionLockBusyError,
    _finite_float,
    _is_sha256_digest,
    _lstat_at,
    _object_pairs,
    _open_child_dir,
    _permission_bytes_digest,
    _permission_destination_lock,
    _read_regular_at,
    _reject_constant,
    _require_dir_fd_support,
)
from workbay_bootstrap.agy_permissions import (
    _dumps as _render_packaged_provenance,
)
from workbay_bootstrap.agy_permissions import (
    _parse_sidecar as _parse_packaged_agy_sidecar,
)
from workbay_bootstrap.agy_permissions import (
    _resolve_location as _agy_location,
)
from workbay_bootstrap.harness_permissions import (
    CURSOR_CLI_PERMISSIONS_PATH,
    CURSOR_PERMISSIONS_SIDECAR_PATH,
    HARNESS_PERMISSION_KEYS,
    PermissionProjectionError,
    RestrictedSpelling,
    _cursor_allow_owners,
    _cursor_shell_rules,
    _cursor_spellings_may_intersect,
    _globs_may_intersect,
    _parse_managed_record,
    _remove_last,
    _shell_parts,
    _user_allow_forms,
    _user_allow_may_reach,
)
from workbay_bootstrap.permission_audit import (
    _COMMAND_RUNNERS,
    _SHELL_INTERPRETERS,
    _executable_basename,
    _resolve_executable,
    _shell_segments,
)
from workbay_bootstrap.permission_policy import (
    _FORBIDDEN_CHAR_CATEGORIES,
    _RULE_ID_RE,
    ShellPermissionRule,
    _workbay_action_allow_problem,
)

OPERATOR_POLICY_SCHEMA = "workbay.operator-permissions.v1"
DEFAULT_OPERATOR_TEMPLATE_RELPATH = Path(".config") / "workbay" / "operator-permissions.template.json"
OPERATOR_SIDECAR_FILENAME = ".operator-permissions-managed.json"
OPERATOR_TEMPLATE_ENV_VAR = "WORKBAY_OPERATOR_PERMISSIONS_TEMPLATE"

_SIDECAR_SCHEMA = "workbay.operator-permissions-managed.v1"
_CLAUDE_HOME = Path(".claude") / "settings.json"
_CLAUDE_LOCAL = Path(".claude") / "settings.local.json"
_CURSOR_HOME = Path(".cursor") / "cli-config.json"
_GLOBAL_PATHS = {"agy-cli": AGY_SETTINGS_HOME_RELPATH, "claude-code": _CLAUDE_HOME, "cursor": _CURSOR_HOME}
_ALIASES = {"agy": "agy-cli", "claude": "claude-code"}
_CURSOR_TIERS = ("deny", "allow")
_PATTERN_FIELDS = {"id", "kind", "effect", "command_pattern"}
_FILE_MODE = 0o600
_PRIVATE_PATH = Path("<permissions-path>")
_PROVENANCE_NAMES = {MANAGED_SIDECAR_FILENAME, OPERATOR_SIDECAR_FILENAME, _PERMISSION_LOCK_NAME}

# Arguments are checked after stripping shell quoting, common launch wrappers
# and git's global options. Wildcards are compared by possible intersection.
_FORBIDDEN_COMMANDS = {
    "git": (
        "push",
        "reset --hard",
        "reset * --hard",
        "branch -D",
        "branch * -D",
        "worktree remove",
    ),
    "make": ("task-finish", "* task-finish", "lane-reap", "* lane-reap"),
    "rm": (
        "-rf",
        "-fr",
        "* -rf",
        "* -fr",
        "-r -f",
        "-f -r",
        "--recursive --force",
        "--force --recursive",
    ),
    "threat_model_approval": ("",),
    "review_cycle_approval": ("grant",),
    "workbay": ("permissions sync-operator",),
    "workbay-bootstrap": ("permissions sync-operator",),
}
_GIT_OPTIONS_WITH_VALUE = {"-C", "-c", "--git-dir", "--work-tree", "--namespace", "--config-env"}


class OperatorPermissionsSyncError(ValueError):
    """A refused operator projection. Usage refusals carry exit code 2."""

    def __init__(self, message: str, *, exit_code: int = 1) -> None:
        super().__init__(message)
        self.exit_code = exit_code


@dataclass(frozen=True)
class _Rule:
    id: str
    effect: str
    command_pattern: str
    unsandboxed: bool


@dataclass(frozen=True)
class _Snapshot:
    data: bytes
    version: tuple[int, ...]


@dataclass(frozen=True)
class _PackagedProvenance:
    path: Path
    before: _Snapshot | None
    managed: dict[str, list[str]]
    settled: bytes | None


@dataclass(frozen=True)
class _SettingsChange:
    path: Path
    before: _Snapshot | None
    rendered: bytes | None
    tiers: dict[str, list[str]]
    packaged_provenance: _PackagedProvenance | None
    marker_before: _Snapshot | None


@dataclass(frozen=True)
class _PackagedSync:
    """Inputs from the packaged sync at the one settings path it owns."""

    path: Path
    managed: dict[str, list[str]]
    operator_managed: dict[str, list[str]]
    before: _Snapshot | None
    settings_after: bytes | None
    restricted_spellings: tuple[RestrictedSpelling, ...]
    template_before: _Snapshot


def _require_boolean_flags(**flags: bool) -> None:
    for name, value in flags.items():
        if type(value) is not bool:
            problem = f"{name} must be a boolean"
            raise OperatorPermissionsSyncError(problem, exit_code=2)


def _clean(text: object) -> bool:
    return isinstance(text, str) and all(unicodedata.category(char) not in _FORBIDDEN_CHAR_CATEGORIES for char in text)


def _absolute(path: Path) -> Path:
    path = path.expanduser()
    if ".." in path.parts or not _clean(os.fspath(path)):
        problem = "paths must be free of parent traversal and unsafe characters"
        raise OperatorPermissionsSyncError(problem)
    path = path.absolute()
    return Path("/").joinpath(*path.parts[1:])


def _locations(home_dir: Path | None, template_path: Path | None) -> tuple[Path, Path, Path]:
    home = _absolute(Path.home() if home_dir is None else home_dir)
    env_path = os.environ.get(OPERATOR_TEMPLATE_ENV_VAR)
    template = _absolute(
        template_path
        if template_path is not None
        else (Path(env_path) if env_path else home / DEFAULT_OPERATOR_TEMPLATE_RELPATH)
    )
    sidecar = home / DEFAULT_OPERATOR_TEMPLATE_RELPATH.with_name(OPERATOR_SIDECAR_FILENAME)
    if (
        template.name in _PROVENANCE_NAMES
        or template.name.startswith(_OPERATOR_PENDING_PREFIX)
        or template in {home / path for path in _GLOBAL_PATHS.values()}
    ):
        problem = "operator template must be separate from settings and provenance"
        raise OperatorPermissionsSyncError(problem)
    return home, template, sidecar


def _git_checkout(fd: int) -> bool:
    marker = _lstat_at(fd, ".git", _PRIVATE_PATH)
    if marker is not None:
        if not stat.S_ISDIR(marker.st_mode):
            return True
        # An empty .git directory is also used as a sandbox mount target.
        git_fd = _open_child_dir(fd, ".git", _PRIVATE_PATH, create=False)
        if git_fd is None:
            return True
        try:
            return _lstat_at(git_fd, "HEAD", _PRIVATE_PATH) is not None
        finally:
            os.close(git_fd)
    return all(_lstat_at(fd, name, _PRIVATE_PATH) is not None for name in ("HEAD", "objects", "refs"))


@contextmanager
def _directory(path: Path, *, create: bool = False, outside_git: bool = False) -> Iterator[int | None]:
    """Pin each component without following symlinks, even above home or the repo root."""
    _require_dir_fd_support()
    fd = os.open(path.anchor, _DIR_FLAGS | os.O_NOFOLLOW)
    try:
        for part in (*path.parts[1:], None):
            if outside_git and _git_checkout(fd):
                problem = "operator template and provenance must live outside Git"
                raise OperatorPermissionsSyncError(problem)
            if part is None:
                break
            child = _open_child_dir(fd, part, _PRIVATE_PATH, create=create)
            if child is None:
                yield None
                return
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def _version(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_uid,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def _snapshot_at(fd: int, path: Path, *, private: bool) -> _Snapshot | None:
    before = _lstat_at(fd, path.name, _PRIVATE_PATH)
    if before is None:
        return None
    if (
        private
        and stat.S_ISREG(before.st_mode)
        and (stat.S_IMODE(before.st_mode), before.st_uid, before.st_nlink) != (_FILE_MODE, os.geteuid(), 1)
    ):
        problem = "operator template and provenance require a user-owned 0600 file with one link"
        raise OperatorPermissionsSyncError(problem)
    data = _read_regular_at(fd, path.name, _PRIVATE_PATH)
    after = _lstat_at(fd, path.name, _PRIVATE_PATH)
    if after is None or data is None or _version(before) != _version(after):
        problem = "file changed while being read; re-run the sync"
        raise OperatorPermissionsSyncError(problem)
    return _Snapshot(data, _version(after))


def _snapshot(path: Path, *, private: bool = False) -> _Snapshot | None:
    with _directory(path.parent, outside_git=private) as fd:
        return None if fd is None else _snapshot_at(fd, path, private=private)


def _compare(current: _Snapshot | None, expected: _Snapshot | None) -> None:
    if current != expected:
        problem = "file changed while the operator sync was being planned; re-run the sync"
        raise OperatorPermissionsSyncError(problem)


def _atomic_write(
    fd: int, path: Path, data: bytes, expected: _Snapshot | None, *, private: bool = False, initialize: bool = False
) -> _Snapshot:
    temp_name = f".operator-permissions-{secrets.token_hex(12)}.tmp"
    temp_fd = os.open(temp_name, _TEMP_FLAGS, _FILE_MODE, dir_fd=fd)
    try:
        with os.fdopen(temp_fd, "wb") as stream:
            os.fchmod(stream.fileno(), _FILE_MODE)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            prepared = os.fstat(stream.fileno())

        with _directory(path.parent, outside_git=private) as live:
            if live is None or not os.path.samestat(os.fstat(live), os.fstat(fd)):
                problem = "settings or provenance directory changed during sync"
                raise OperatorPermissionsSyncError(problem)
            temporary = _lstat_at(fd, temp_name, _PRIVATE_PATH)
            if temporary is None or _version(temporary) != _version(prepared):
                problem = "temporary file changed before the atomic write"
                raise OperatorPermissionsSyncError(problem)
            _compare(_snapshot_at(fd, path, private=private), expected)
            if initialize:
                # Initializing the template is an exclusive create even if another writer races the check.
                os.link(temp_name, path.name, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
                os.unlink(temp_name, dir_fd=fd)
            else:
                os.replace(temp_name, path.name, src_dir_fd=fd, dst_dir_fd=fd)
            os.fsync(fd)
            landed = _snapshot_at(fd, path, private=private)
            if landed is None or landed.version[:2] != (prepared.st_dev, prepared.st_ino) or landed.data != data:
                problem = "file changed immediately after the atomic write; re-run the sync"
                raise OperatorPermissionsSyncError(problem)
            return landed
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temp_name, dir_fd=fd)


def _json_object(snapshot: _Snapshot | None, label: str) -> dict[str, Any]:
    if snapshot is None:
        return {}
    try:
        value = json.loads(
            snapshot.data.decode("utf-8"),
            object_pairs_hook=_object_pairs,
            parse_constant=_reject_constant,
            parse_float=_finite_float,
        )
    except (ValueError, RecursionError) as exc:
        problem = f"{label} is not valid JSON ({exc})"
        raise OperatorPermissionsSyncError(problem) from exc
    if not isinstance(value, dict):
        problem = f"{label} must be a JSON object"
        raise OperatorPermissionsSyncError(problem)
    return value


def _require_payload_size(data: bytes, *, cursor_repo: bool = False) -> None:
    limit = agy_permissions._MAX_FILE_BYTES
    if cursor_repo:
        limit = min(limit, harness_permissions._CURSOR_FILE_MAX_BYTES)
    if len(data) > limit:
        problem = f"rendered operator permissions file would exceed the {limit}-byte limit"
        raise OperatorPermissionsSyncError(problem)


def _render(value: dict[str, Any], *, cursor_repo: bool = False) -> bytes:
    data = (json.dumps(value, indent=2, allow_nan=False) + "\n").encode("utf-8")
    _require_payload_size(data, cursor_repo=cursor_repo)
    return data


def _git_commands(args: list[str]) -> list[str]:
    index = 0
    while index < len(args) and args[index].startswith("-"):
        option = args[index]
        index += 2 if option in _GIT_OPTIONS_WITH_VALUE else 1
        if option == "--":
            break
    return args[index:]


def _forbidden_invocation(executable: str, args: list[str]) -> bool:
    name = _executable_basename(executable)
    for command, guards in _FORBIDDEN_COMMANDS.items():
        if not _globs_may_intersect(name, command):
            continue
        arguments = " ".join(_git_commands(args) if command == "git" else args)
        forms = (arguments, arguments.removesuffix(" *")) if arguments != "*" else ("*", "")
        for guard in guards:
            if not guard or any(
                _globs_may_intersect(form, guard) or _globs_may_intersect(form, f"{guard} *") for form in forms
            ):
                return True
    return False


def _forbidden_allow(pattern: str) -> bool:
    if "$" in pattern or "`" in pattern:
        return True
    # Cursor splits on Unicode whitespace. Validate the resulting command as
    # well as the native spelling even when the shell tokenizer is narrower.
    try:
        segments = _shell_segments(" ".join(pattern.split()))
    except ValueError:
        return True
    if len(segments) != 1 or (resolved := _resolve_executable(segments[0])) is None:
        return True
    executable, args = resolved
    if _forbidden_invocation(executable, args):
        return True
    name = _executable_basename(executable)
    if name in _COMMAND_RUNNERS or name in _SHELL_INTERPRETERS or name == "workbay":
        for index, arg in enumerate(args):
            if _executable_basename(arg) in _FORBIDDEN_COMMANDS and _forbidden_invocation(arg, args[index + 1 :]):
                return True
            if " " in arg:
                try:
                    nested = _shell_segments(arg)
                except ValueError:
                    return True
                for invocation in nested:
                    nested_command = _resolve_executable(invocation)
                    if nested_command is not None and _forbidden_invocation(*nested_command):
                        return True
    return _workbay_action_allow_problem(pattern) is not None


def _rules(snapshot: _Snapshot) -> list[_Rule]:
    payload = _json_object(snapshot, "operator template")
    if (
        payload.get("schema") != OPERATOR_POLICY_SCHEMA
        or set(payload) - {"schema", "description", "rules"}
        or not _clean(payload.get("description", ""))
        or not isinstance(payload.get("rules"), list)
    ):
        problem = "invalid operator template schema, fields, or rules list"
        raise OperatorPermissionsSyncError(problem)
    rules: list[_Rule] = []
    seen: set[str] = set()
    for entry in payload["rules"]:
        if (
            not isinstance(entry, dict)
            or not _PATTERN_FIELDS <= entry.keys() <= _PATTERN_FIELDS | {"why", "unsandboxed"}
            or entry["kind"] != "shell"
            or entry["effect"] not in TIERS
            or not _clean(entry.get("why", ""))
            or type(entry.get("unsandboxed", False)) is not bool
        ):
            problem = "invalid operator shell rule fields"
            raise OperatorPermissionsSyncError(problem)
        name, effect, pattern = entry["id"], entry["effect"], entry["command_pattern"]
        if not isinstance(name, str) or not _RULE_ID_RE.fullmatch(name) or name in seen:
            problem = "operator rule id must be valid and unique"
            raise OperatorPermissionsSyncError(problem)
        if not _clean(pattern) or not pattern or pattern != pattern.strip() or pattern.startswith("regex:"):
            problem = "invalid command_pattern text or surrounding whitespace"
            raise OperatorPermissionsSyncError(problem)
        if effect == "allow" and _forbidden_allow(pattern):
            problem = "operator allow targets a forbidden command or cannot be resolved safely"
            raise OperatorPermissionsSyncError(problem)
        seen.add(name)
        rules.append(_Rule(name, effect, pattern, entry.get("unsandboxed", False)))
    return rules


def _agy_expression(pattern: str) -> str:
    prefix = pattern.removesuffix(" *")
    if "*" not in prefix and "?" not in prefix:
        return prefix
    base, args = _shell_parts(pattern)
    if args and "*" not in base and "?" not in base:
        prefix = re.escape(base) + r"\s+"
        pattern = args
    else:
        prefix = ""
    glob_regex = re.escape(pattern).replace(r"\*", ".*").replace(r"\?", ".")
    return f"regex:^{prefix}{glob_regex}$"


def _compile(
    harness: str, rules: list[_Rule]
) -> tuple[dict[str, list[str]], list[dict[str, str]], list[RestrictedSpelling]]:
    desired: dict[str, list[str]] = {tier: [] for tier in TIERS}
    notes: list[dict[str, str]] = []
    restrictions: list[RestrictedSpelling] = []
    for rule in rules:
        pattern = rule.command_pattern
        if harness == "agy-cli":
            expr = _agy_expression(pattern)
            desired[rule.effect].append(f"command({expr})")
            if rule.unsandboxed:
                desired[rule.effect].append(f"unsandboxed({expr})")
        elif harness == "claude-code":
            desired[rule.effect].append(f"Bash({pattern})")
        else:
            # Cursor's lowering only reads the validated effect and pattern.
            shell = cast("ShellPermissionRule", rule)
            if rule.effect in {"ask", "deny"}:
                # Include the bare Claude form of a trailing wildcard.
                semantic = [f"Bash({pattern})"]
                if pattern.endswith(" *"):
                    semantic.append(f"Bash({pattern[:-2].rstrip()})")
                restrictions.append(
                    RestrictedSpelling(_opaque_rule_id(rule.id), rule.effect, _cursor_shell_rules(shell), tuple(semantic))
                )
            if rule.effect == "ask":
                continue
            base, args = _shell_parts(pattern)
            if rule.effect == "allow" and (":" in base or not args):
                # A colon is Cursor's separator, and a bare Shell grants all arguments.
                note = "shell_command_colon" if ":" in base else "exact_shell_allow"
                notes.append({"code": note, "rule_id": _opaque_rule_id(rule.id), "effect": rule.effect})
                continue
            desired[rule.effect].extend(_cursor_shell_rules(shell))
    return desired, notes, restrictions


def _tier_values(permissions: dict[str, Any], tier: str) -> list[str]:
    values = permissions.get(tier, [])
    if not isinstance(values, list) or not all(_clean(item) for item in values):
        problem = "permission tiers must be lists of clean strings"
        raise OperatorPermissionsSyncError(problem)
    return values


def _sidecar_record(snapshot: _Snapshot | None) -> dict[str, Any]:
    empty: dict[str, Any] = {"schema": _SIDECAR_SCHEMA, "managed": {}, "pending": {}}
    if snapshot is None:
        return empty
    record = _json_object(snapshot, "operator provenance")
    if (
        record.keys() != empty.keys()
        or record["schema"] != _SIDECAR_SCHEMA
        or not all(isinstance(record[key], dict) for key in ("managed", "pending"))
    ):
        problem = "invalid operator provenance schema or fields"
        raise OperatorPermissionsSyncError(problem)
    for key in record["managed"].keys() | record["pending"].keys():
        path = Path(key)
        if not _clean(key) or not path.is_absolute() or _absolute(path).as_posix() != key:
            problem = "invalid target path in operator provenance"
            raise OperatorPermissionsSyncError(problem)
    for pending in record["pending"].values():
        if (
            not isinstance(pending, dict)
            or pending.keys() != {"before", "after", "managed"}
            or not _is_sha256_digest(pending["after"])
            or (pending["before"] is not None and not _is_sha256_digest(pending["before"]))
        ):
            problem = "invalid interrupted write in operator provenance"
            raise OperatorPermissionsSyncError(problem)
    for tiers in (*record["managed"].values(), *(item["managed"] for item in record["pending"].values())):
        if not isinstance(tiers, dict) or tiers.keys() - TIERS:
            problem = "invalid tiers in operator provenance"
            raise OperatorPermissionsSyncError(problem)
        for tier in tiers:
            entries = _tier_values(tiers, tier)
            if len(set(entries)) != len(entries):
                problem = "duplicate entries in operator provenance"
                raise OperatorPermissionsSyncError(problem)
    return record


def _pending_marker(path: Path) -> Path:
    name_digest = hashlib.sha256(os.fsencode(path.name)).hexdigest()
    return path.with_name(f"{_OPERATOR_PENDING_PREFIX}{name_digest}")


def _journal_identity(sidecar: Path) -> bytes:
    return hashlib.sha256(os.fsencode(sidecar)).hexdigest().encode("ascii")


def _snapshot_pending_marker(path: Path, sidecar: Path) -> _Snapshot | None:
    marker = _pending_marker(path)
    with _directory(marker.parent) as fd:
        snapshot = None if fd is None else _snapshot_at(fd, marker, private=True)
    if snapshot is not None and snapshot.data != _journal_identity(sidecar):
        problem = "An operator permission write from a different home is pending. Recover it with the original operator home."
        raise OperatorPermissionsSyncError(problem)
    return snapshot


def _require_no_pending_operator_write(path: Path, *, dir_fd: int | None = None) -> None:
    """Refuse packaged publication while the operator journal owns recovery at this path."""
    try:
        pending = dir_fd is not None and _lstat_at(dir_fd, _pending_marker(path).name, _PRIVATE_PATH) is not None
        if not pending:
            # Older default-home journals predate the destination marker.
            sidecar = _absolute(Path.home()) / DEFAULT_OPERATOR_TEMPLATE_RELPATH.with_name(OPERATOR_SIDECAR_FILENAME)
            with _directory(sidecar.parent) as fd:
                snapshot = None if fd is None else _snapshot_at(fd, sidecar, private=True)
            key = Path("/").joinpath(*path.parts[1:]).as_posix()
            pending = key in _sidecar_record(snapshot)["pending"]
    except (AgyPermissionSyncError, OperatorPermissionsSyncError, OSError, RuntimeError) as exc:
        problem = "Cannot verify the operator permission journal. Inspect it with permissions sync-operator before retrying."
        raise AgyPermissionSyncError(problem) from exc
    if pending:
        problem = "An operator permission write is pending. Run permissions sync-operator --apply from the original operator home."
        raise AgyPermissionSyncError(problem)


def _opaque_rule_id(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _remember(managed: dict[str, Any], key: str, entries: dict[str, list[str]]) -> None:
    if entries:
        managed[key] = entries
    else:
        managed.pop(key, None)


def _recover_pending(managed: dict[str, Any], pending: dict[str, Any], name: str, digest: str | None) -> None:
    entry = pending.pop(name, None)
    if entry is None:
        return
    if digest == entry["after"]:
        _remember(managed, name, entry["managed"])
    elif digest != entry["before"]:
        problem = "settings changed after an interrupted sync; provenance is ambiguous"
        raise OperatorPermissionsSyncError(problem)


def _blocking_tier(
    harness: str, tiers: dict[str, list[str]], tier: str, rule: str, restrictions: list[RestrictedSpelling]
) -> str | None:
    if harness == "cursor" and tier == "allow":
        for entry in tiers["deny"]:
            forms = _user_allow_forms(entry) or (entry,)
            if any(_cursor_spellings_may_intersect(rule, form) for form in forms):
                return "deny"
        effects = {restriction.effect for restriction in restrictions if _user_allow_may_reach(rule, restriction)}
        if effects:
            return "deny" if "deny" in effects else "ask"
    paired = (
        "command(" + rule.removeprefix("unsandboxed(")
        if harness == "agy-cli" and rule.startswith("unsandboxed(")
        else rule
    )
    return next(
        (
            prior
            for prior in TIERS[: TIERS.index(tier)]
            if rule in tiers.get(prior, ()) or paired in tiers.get(prior, ())
        ),
        None,
    )


def _cursor_conflict(
    entry: str, restriction: RestrictedSpelling, owner: str, *, packaged: bool
) -> dict[str, str]:
    if packaged:
        kind = (
            "cursor_operator_allow_conflicts_with_packaged_restriction" if owner == "operator"
            else "cursor_allow_conflicts_with_packaged_restriction"
        )
    else:
        kind = "cursor_allow_conflicts_with_operator_restriction"
    return {
        "kind": kind,
        "rule_id": _opaque_rule_id(restriction.rule_id) if packaged else restriction.rule_id,
        "effect": restriction.effect,
        "owner": owner,
        "allow_id": _opaque_rule_id(entry),
    }


def _cursor_conflicts(
    allows: list[str],
    restrictions: list[RestrictedSpelling],
    operator_allows: list[str],
    packaged_allows: list[str],
    packaged_restrictions: tuple[RestrictedSpelling, ...],
) -> list[dict[str, str]]:
    return [
        _cursor_conflict(entry, restriction, owner, packaged=is_packaged)
        for entry, owners in _cursor_allow_owners(allows, packaged_allows, operator_allows)
        for is_packaged, source in ((False, restrictions), (True, packaged_restrictions))
        for restriction in source
        if _user_allow_may_reach(entry, restriction)
        for owner in owners
    ]


def _packaged_provenance(settings: Path, harness: str, settings_before: _Snapshot | None) -> _PackagedProvenance | None:
    image = None if settings_before is None else settings_before.data
    if harness == "agy-cli":
        location = _agy_location(settings)
        path = location.sidecar_path
        before = _snapshot(path)
        try:
            record, settled = _parse_packaged_agy_sidecar(None if before is None else before.data, location, image)
        except AgyPermissionSyncError as exc:
            problem = "invalid Antigravity packaged provenance"
            raise OperatorPermissionsSyncError(problem) from exc
    elif harness == "cursor" and settings.name == CURSOR_CLI_PERMISSIONS_PATH.name:
        path = settings.with_name(CURSOR_PERMISSIONS_SIDECAR_PATH.name)
        before = _snapshot(path)
        try:
            record, settled = _parse_managed_record(None if before is None else before.data, image)
        except PermissionProjectionError as exc:
            problem = "invalid Cursor packaged provenance"
            raise OperatorPermissionsSyncError(problem) from exc
    else:
        return None
    if record is None or settled is None:
        return _PackagedProvenance(path, before, {}, None)
    settled_bytes = _render_packaged_provenance(settled) if "pending" in record else None
    return _PackagedProvenance(path, before, settled["managed"], settled_bytes)


def _merge(
    path: Path,
    harness: str,
    before: _Snapshot | None,
    recorded: dict[str, list[str]],
    projection: tuple[dict[str, list[str]], list[dict[str, str]], list[RestrictedSpelling]],
    inherited: dict[str, list[str]],
    *,
    display_path: str,
    packaged: _PackagedSync | None,
    apply: bool,
    marker_before: _Snapshot | None,
) -> tuple[_SettingsChange, dict[str, list[str]], dict[str, Any]]:
    desired, compile_notes, restrictions = projection
    active_packaged = packaged if packaged is not None and packaged.path == path else None
    image = before
    if active_packaged is not None:
        if apply:
            if (None if before is None else before.data) != active_packaged.settings_after:
                problem = "settings changed after packaged sync; re-run the sync"
                raise OperatorPermissionsSyncError(problem)
        else:
            _compare(before, active_packaged.before)
            if active_packaged.settings_after is not None:
                image = _Snapshot(active_packaged.settings_after, ())
    document = _json_object(image, f"{harness} settings")
    permissions = document.get("permissions", {})
    if not isinstance(permissions, dict):
        problem = "settings permissions must be a JSON object"
        raise OperatorPermissionsSyncError(problem)
    native_tiers = _CURSOR_TIERS if harness == "cursor" else TIERS
    existing = {tier: _tier_values(permissions, tier) for tier in native_tiers}
    tiers = {tier: list(entries) for tier, entries in existing.items()}
    guards: dict[str, list[str]] = {}
    added: Counter[str] = Counter()
    removed: Counter[str] = Counter()
    managed: dict[str, list[str]] = {}
    notes = list(compile_notes)
    provenance = _packaged_provenance(path, harness, before) if active_packaged is None else None
    packaged_owned = {} if provenance is None else provenance.managed
    if active_packaged is not None:
        packaged_owned = active_packaged.managed
    packaged_restrictions = packaged.restricted_spellings if harness == "cursor" and packaged is not None else ()
    conflicts = []

    for tier in native_tiers:
        wanted = {}
        for rule in dict.fromkeys(desired[tier]):
            block = _blocking_tier(harness, guards, tier, rule, restrictions)
            if tier == "allow" and packaged_restrictions:
                overlap = [entry for entry in packaged_restrictions if _user_allow_may_reach(rule, entry)]
                conflicts.extend(_cursor_conflict(rule, entry, "operator", packaged=True) for entry in overlap)
                if overlap:
                    block = "deny" if block == "deny" or any(entry.effect == "deny" for entry in overlap) else "ask"
            if block is not None:
                notes.append(
                    {
                        "code": "preserved_stricter_existing_rule",
                        "rule_id": _opaque_rule_id(rule),
                        "effect": tier,
                        "stricter_effect": block,
                    }
                )
            else:
                wanted[rule] = None
        held = tiers[tier]
        present = set(held)
        owned = (set(recorded.get(tier, ())) & present) - set(packaged_owned.get(tier, ()))
        for rule in dict.fromkeys(held):
            if rule in owned and rule not in wanted:
                _remove_last(held, rule)
                removed[tier] += 1
        for rule in wanted:
            if rule not in present:
                held.append(rule)
                added[tier] += 1
                owned.add(rule)
        retained = list(dict.fromkeys(rule for rule in held if rule in owned and rule in wanted))
        if retained:
            managed[tier] = retained
        # A repo file must respect stricter tiers in its global counterpart.
        guards[tier] = [*inherited.get(tier, ()), *held]
        if held != existing[tier]:
            if held:
                permissions[tier] = held
            else:
                permissions.pop(tier, None)
    document["permissions"] = permissions
    cursor_repo = harness == "cursor" and path.name == CURSOR_CLI_PERMISSIONS_PATH.name
    rendered = _render(document, cursor_repo=cursor_repo) if added or removed else None
    if rendered is not None and provenance is not None and provenance.settled is not None:
        _require_payload_size(provenance.settled, cursor_repo=cursor_repo)
    if (restrictions or packaged_restrictions) and tiers["allow"]:
        conflicts.extend(_cursor_conflicts(
            tiers["allow"], restrictions, managed.get("allow", []), packaged_owned.get("allow", []), packaged_restrictions,
        ))
    return (
        _SettingsChange(path, before, rendered, tiers, provenance, marker_before),
        managed,
        {
            "harness": harness,
            "path": display_path,
            "action": "preview" if rendered is not None else ("conflict" if conflicts else "unchanged"),
            "added_counts": dict(added),
            "removed_counts": dict(removed),
            "skipped_counts": dict(Counter(note["effect"] for note in notes)),
            "notes": notes,
            "omitted_ask_rules": [entry.rule_id for entry in restrictions if entry.effect == "ask"],
            "conflicts": conflicts,
        },
    )


def _surfaces(
    harness: str, home: Path, target: Path | None, claude_local: bool, agy_settings_path: Path | None
) -> dict[str, list[Path]]:
    keys = HARNESS_PERMISSION_KEYS if harness == "all" else (harness,)
    paths = {key: [home / _GLOBAL_PATHS[key]] if key in _GLOBAL_PATHS else [] for key in keys}
    if agy_settings_path is not None:
        paths["agy-cli"] = [agy_settings_path]
    if target is not None and "cursor" in paths:
        paths["cursor"].append(target / CURSOR_CLI_PERMISSIONS_PATH)
    if target is not None and claude_local:
        paths["claude-code"].append(target / _CLAUDE_LOCAL)
    return paths


def _display_settings_path(path: Path, harness: str, home: Path, *, alternate: bool) -> str:
    if harness == "agy-cli" and alternate:
        return "<settings-path>"
    if path == home / _GLOBAL_PATHS[harness]:
        return f"~/{_GLOBAL_PATHS[harness].as_posix()}"
    relpath = CURSOR_CLI_PERMISSIONS_PATH if harness == "cursor" else _CLAUDE_LOCAL
    return f"<target>/{relpath.as_posix()}"


def _display_template_path(home: Path, template: Path) -> str:
    if template == home / DEFAULT_OPERATOR_TEMPLATE_RELPATH:
        return f"~/{DEFAULT_OPERATOR_TEMPLATE_RELPATH.as_posix()}"
    return "<operator-template>"


def _root_is_missing(path: Path) -> bool:
    # A symlink, inaccessible ancestor, or other ambiguous lookup leaves the
    # record intact. Only a definitely absent root is eligible for reclamation.
    try:
        with _directory(path) as fd:
            return fd is None
    except (AgyPermissionSyncError, OSError):
        return False


def _missing_repo_targets(managed: Mapping[str, Any], pending: Mapping[str, Any]) -> list[Path]:
    paths = []
    for name in managed.keys() - pending.keys():
        path = Path(name)
        if path.parts[-2:] in {CURSOR_CLI_PERMISSIONS_PATH.parts, _CLAUDE_LOCAL.parts} and _root_is_missing(path.parent.parent):
            paths.append(path)
    return paths


@contextmanager
def _combined_permissions_lock(path: Path) -> Iterator[_Snapshot | None]:
    """Keep the packaged destination locked through both phases of combined apply."""
    with ExitStack() as stack:
        try:
            fd = stack.enter_context(_directory(path.parent, create=True))
            if fd is None:
                problem = "settings directory disappeared"
                raise OperatorPermissionsSyncError(problem)
            stack.enter_context(_permission_destination_lock(fd, path.parent, share=True))
            before = _snapshot_at(fd, path, private=False)
        except PermissionLockBusyError:
            raise
        except (AgyPermissionSyncError, OSError, RuntimeError) as exc:
            raise _filesystem_refusal(exc) from exc
        yield before


def _commit(
    template: Path,
    template_before: _Snapshot,
    sidecar: Path,
    sidecar_before: _Snapshot | None,
    staged: bytes | None,
    final: bytes | None,
    changes: list[_SettingsChange],
    reclaimed: list[Path],
) -> None:
    marker_data = _journal_identity(sidecar)
    if any(change.rendered is not None for change in changes):
        _require_payload_size(marker_data)
    with ExitStack() as stack:
        owner_fd = stack.enter_context(_directory(sidecar.parent, create=True, outside_git=True))
        if owner_fd is None:
            problem = "operator provenance directory disappeared"
            raise OperatorPermissionsSyncError(problem)
        stack.enter_context(_permission_destination_lock(owner_fd, sidecar.parent))
        directories: dict[Path, int | None] = {sidecar.parent: owner_fd}
        writable_parents = {change.path.parent for change in changes if change.rendered is not None}
        for parent in sorted({change.path.parent for change in changes} - directories.keys()):
            fd = stack.enter_context(_directory(parent, create=parent in writable_parents))
            if fd is not None:
                stack.enter_context(_permission_destination_lock(fd, parent))
            directories[parent] = fd
        _compare(_snapshot(template, private=True), template_before)
        _compare(_snapshot_at(owner_fd, sidecar, private=True), sidecar_before)
        expected = {change.path: change.before for change in changes}
        markers: dict[Path, tuple[int, _Snapshot]] = {}
        for change in changes:
            _compare(_snapshot(change.path), change.before)
            fd = directories[change.path.parent]
            marker = _pending_marker(change.path)
            marker_before = None if fd is None else _snapshot_at(fd, marker, private=True)
            _compare(marker_before, change.marker_before)
            if fd is not None and marker_before is not None:
                markers[marker] = fd, marker_before
            provenance = change.packaged_provenance
            if provenance is not None:
                snapshot = _snapshot(provenance.path) if fd is None else _snapshot_at(fd, provenance.path, private=False)
                _compare(snapshot, provenance.before)
        if any(not _root_is_missing(path.parent.parent) for path in reclaimed):
            problem = "a repo target changed during provenance reconciliation; re-run the sync"
            raise OperatorPermissionsSyncError(problem)

        for change in changes:
            if change.rendered is None:
                continue
            fd = directories[change.path.parent]
            if fd is None:
                problem = "settings directory disappeared"
                raise OperatorPermissionsSyncError(problem)
            provenance = change.packaged_provenance
            if provenance is not None and provenance.settled is not None:
                # Settle the packaged transaction while its settings digest still matches.
                _atomic_write(fd, provenance.path, provenance.settled, provenance.before)
            marker = _pending_marker(change.path)
            if marker not in markers:
                # The marker contains only the journal's identity. The private sidecar
                # holds the recovery data and is staged after every marker is durable.
                markers[marker] = fd, _atomic_write(fd, marker, marker_data, None)

        current = sidecar_before
        if staged is not None:
            current = _atomic_write(owner_fd, sidecar, staged, current, private=True)
        for change in changes:
            if change.rendered is not None:
                fd = directories[change.path.parent]
                if fd is None:
                    problem = "settings directory disappeared"
                    raise OperatorPermissionsSyncError(problem)
                _compare(_snapshot(template, private=True), template_before)
                expected[change.path] = _atomic_write(fd, change.path, change.rendered, change.before)
        if final is not None:
            for path, snapshot in expected.items():
                _compare(_snapshot(path), snapshot)
            _atomic_write(owner_fd, sidecar, final, current, private=True)
        # A crash before staging or after finalization leaves a marker that the
        # same operator home can clear by reconciling its private journal.
        for marker, (fd, snapshot) in markers.items():
            _compare(_snapshot_at(fd, marker, private=True), snapshot)
            os.unlink(marker.name, dir_fd=fd)
            os.fsync(fd)


@dataclass(frozen=True)
class _OperatorHandoffPlan:
    template: Path
    template_before: _Snapshot
    sidecar: Path
    sidecar_before: _Snapshot | None
    settings: _SettingsChange
    reconciled: bytes | None
    managed: dict[str, list[str]]
    desired: dict[str, list[str]]
    restrictions: tuple[RestrictedSpelling, ...]

    def reconcile(self) -> bool:
        if self.reconciled is None and self.settings.marker_before is None:
            _compare(_snapshot(self.template, private=True), self.template_before)
            _compare(_snapshot(self.sidecar, private=True), self.sidecar_before)
            _compare(_snapshot(self.settings.path), self.settings.before)
            return False
        _commit(
            self.template, self.template_before, self.sidecar, self.sidecar_before,
            None, self.reconciled, [self.settings], [],
        )
        return True


def _plan_operator_handoff(
    path: Path, before: _Snapshot | None, harness: str, template_path: Path | None
) -> _OperatorHandoffPlan:
    """Resolve ownership against the current image before the packaged writer changes it."""
    _home, template, sidecar = _locations(None, template_path)
    template_before = _snapshot(template, private=True)
    if template_before is None:
        problem = "operator template is missing; use --init-template to create it"
        raise OperatorPermissionsSyncError(problem)
    desired, _notes, restrictions = _compile(harness, _rules(template_before))
    sidecar_before = _snapshot(sidecar, private=True)
    record = _sidecar_record(sidecar_before)
    marker_before = _snapshot_pending_marker(path, sidecar)
    managed, pending = record["managed"].copy(), record["pending"].copy()
    name = str(path)
    _recover_pending(managed, pending, name, _permission_bytes_digest(None if before is None else before.data))
    # A prior combined run may have durably transferred the entry and then
    # stopped before removing the corresponding operator record.
    provenance = _packaged_provenance(path, harness, before)
    packaged = {} if provenance is None else provenance.managed
    held = {
        tier: [rule for rule in rules if rule not in packaged.get(tier, ())]
        for tier, rules in managed.get(name, {}).items()
    }
    held = {tier: rules for tier, rules in held.items() if rules}
    _remember(managed, name, held)
    recovered = {"schema": _SIDECAR_SCHEMA, "managed": managed, "pending": pending}
    return _OperatorHandoffPlan(
        template, template_before, sidecar, sidecar_before, _SettingsChange(path, before, None, {}, provenance, marker_before),
        None if recovered == record else _render(recovered), held, desired, tuple(restrictions),
    )


def _sync(
    harness: str,
    home_dir: Path | None,
    template_path: Path | None,
    target: Path | None,
    claude_local: bool,
    apply: bool,
    agy_settings_path: Path | None,
    packaged: _PackagedSync | None,
) -> dict[str, Any]:
    harness = _ALIASES.get(harness, harness)
    if harness != "all" and harness not in _GLOBAL_PATHS:
        problem = "unknown harness for operator permissions"
        raise OperatorPermissionsSyncError(problem, exit_code=2)
    if claude_local and (target is None or harness not in {"all", "claude-code"}):
        problem = "--include-repo-claude-local needs --target and Claude Code"
        raise OperatorPermissionsSyncError(problem, exit_code=2)
    if agy_settings_path is not None:
        if harness != "agy-cli":
            problem = "--settings-path applies to --harness agy only"
            raise OperatorPermissionsSyncError(problem, exit_code=2)
        agy_settings_path = _absolute(agy_settings_path)
        if (
            not agy_settings_path.name
            or agy_settings_path.name in _PROVENANCE_NAMES
            or agy_settings_path.name.startswith(_OPERATOR_PENDING_PREFIX)
        ):
            problem = "--settings-path must name a settings file separate from provenance and locks"
            raise OperatorPermissionsSyncError(problem, exit_code=2)
    home, template, sidecar = _locations(home_dir, template_path)
    if target is not None:
        target = _absolute(target)
        with _directory(target) as fd:
            if fd is None:
                problem = "--target must name an existing directory"
                raise OperatorPermissionsSyncError(problem, exit_code=2)
    surfaces = _surfaces(harness, home, target, claude_local, agy_settings_path)
    if any(template in paths for paths in surfaces.values()):
        problem = "operator template must be separate from settings"
        raise OperatorPermissionsSyncError(problem)
    template_before = _snapshot(template, private=True)
    if template_before is None:
        problem = "operator template is missing; use --init-template to create it"
        raise OperatorPermissionsSyncError(problem)
    if packaged is not None:
        _compare(template_before, packaged.template_before)
    rules = _rules(template_before)
    sidecar_before = _snapshot(sidecar, private=True)
    record = _sidecar_record(sidecar_before)
    recorded = record["managed"].copy()
    new_pending = record["pending"].copy()
    final_pending = new_pending.copy()
    reclaimed = _missing_repo_targets(recorded, new_pending)
    for path in reclaimed:
        del recorded[str(path)]
    managed = recorded.copy()
    changes: list[_SettingsChange] = []
    receipts: list[dict[str, Any]] = []

    for key, paths in surfaces.items():
        if not paths:
            receipts.append(
                {
                    "harness": key,
                    "action": "unsupported_by_harness",
                    "reason": "This harness has no supported native shell permission projection.",
                }
            )
            continue
        projection = _compile(key, rules)
        inherited: dict[str, list[str]] = {}
        for path in paths:
            name = str(path)
            before = _snapshot(path)
            marker_before = _snapshot_pending_marker(path, sidecar)
            before_hash = _permission_bytes_digest(before.data if before is not None else None)
            _recover_pending(recorded, new_pending, name, before_hash)
            final_pending.pop(name, None)
            if packaged is not None and packaged.path == path and not apply:
                _remember(recorded, name, packaged.operator_managed)
            change, owned, receipt = _merge(
                path, key, before, recorded.get(name, {}), projection, inherited,
                display_path=_display_settings_path(path, key, home, alternate=agy_settings_path is not None),
                packaged=packaged,
                apply=apply,
                marker_before=marker_before,
            )
            inherited = change.tiers
            _remember(managed, name, owned)
            if change.rendered is not None:
                pending_before = before_hash
                if packaged is not None and packaged.path == path:
                    # Preview the same journal the operator phase will stage after packaged publication.
                    pending_before = _permission_bytes_digest(packaged.settings_after)
                new_pending[name] = {
                    "before": pending_before, "after": _permission_bytes_digest(change.rendered), "managed": owned,
                }
            changes.append(change)
            receipts.append(receipt)

    staged = {"schema": _SIDECAR_SCHEMA, "managed": recorded, "pending": new_pending}
    final = {"schema": _SIDECAR_SCHEMA, "managed": managed, "pending": final_pending}
    writes_settings = any(change.rendered is not None for change in changes)
    # First record proposed ownership, then replace settings, then commit only
    # the ownership that landed. Recovery can distinguish either settings image.
    stage_bytes = _render(staged) if writes_settings and staged != record else None
    final_bytes = _render(final) if final != (staged if stage_bytes is not None else record) else None
    if writes_settings and not apply:
        _require_payload_size(_journal_identity(sidecar))
    sidecar_changed = stage_bytes is not None or final_bytes is not None or any(
        change.marker_before is not None for change in changes
    )
    if apply and (writes_settings or sidecar_changed):
        _commit(template, template_before, sidecar, sidecar_before, stage_bytes, final_bytes, changes, reclaimed)
        for receipt in receipts:
            if receipt["action"] == "preview":
                receipt["action"] = "applied"
    return {
        "schema": OPERATOR_POLICY_SCHEMA,
        "harness": harness,
        "apply": apply,
        "template_path": _display_template_path(home, template),
        "sidecar_path": f"~/{DEFAULT_OPERATOR_TEMPLATE_RELPATH.with_name(OPERATOR_SIDECAR_FILENAME).as_posix()}",
        "sidecar_changed": sidecar_changed,
        "results": receipts,
    }


def _filesystem_refusal(exc: AgyPermissionSyncError | OSError | RuntimeError) -> OperatorPermissionsSyncError:
    if isinstance(exc, AgyPermissionSyncError):
        return OperatorPermissionsSyncError(str(exc))
    return OperatorPermissionsSyncError("operator permissions filesystem operation failed")


def plan_operator_permissions_sync(
    *,
    harness: str = "all",
    home_dir: Path | None = None,
    template_path: Path | None = None,
    target: Path | None = None,
    include_repo_claude_local: bool = False,
    agy_settings_path: Path | None = None,
    packaged: _PackagedSync | None = None,
) -> dict[str, Any]:
    """Preview native settings and ownership changes without writing files or directories."""
    return apply_operator_permissions_sync(
        harness=harness,
        home_dir=home_dir,
        template_path=template_path,
        target=target,
        include_repo_claude_local=include_repo_claude_local,
        agy_settings_path=agy_settings_path,
        packaged=packaged,
    )


def apply_operator_permissions_sync(
    *,
    harness: str = "all",
    home_dir: Path | None = None,
    template_path: Path | None = None,
    target: Path | None = None,
    include_repo_claude_local: bool = False,
    agy_settings_path: Path | None = None,
    packaged: _PackagedSync | None = None,
    apply: bool = False,
) -> dict[str, Any]:
    """Preview by default. With explicit apply, commit a checked, journaled plan."""
    _require_boolean_flags(apply=apply, include_repo_claude_local=include_repo_claude_local)
    try:
        return _sync(harness, home_dir, template_path, target, include_repo_claude_local, apply, agy_settings_path, packaged)
    except PermissionLockBusyError:
        raise
    except (AgyPermissionSyncError, OSError, RuntimeError) as exc:
        raise _filesystem_refusal(exc) from exc


def init_operator_permissions_template(
    *, home_dir: Path | None = None, template_path: Path | None = None
) -> dict[str, Any]:
    """Create a private, prompt-only starter without overwriting an existing template."""
    try:
        home, path, _sidecar = _locations(home_dir, template_path)
        display = _display_template_path(home, path)
        before = _snapshot(path, private=True)
        if before is not None:
            return {"schema": OPERATOR_POLICY_SCHEMA, "action": "unchanged", "template_path": display}
        starter = {
            "schema": OPERATOR_POLICY_SCHEMA,
            "description": "Machine-local operator permissions. Edit these example rules before applying.",
            "rules": [
                {
                    "id": name,
                    "kind": "shell",
                    "effect": "ask",
                    "command_pattern": pattern,
                    "unsandboxed": False,
                    "why": "Example operator command.",
                }
                for name, pattern in (("git.merge", "git merge *"), ("git.worktree.add", "git worktree add *"))
            ],
        }
        rendered = _render(starter)
        with _directory(path.parent, create=True, outside_git=True) as fd:
            if fd is None:
                problem = "operator template directory disappeared"
                raise OperatorPermissionsSyncError(problem)
            _atomic_write(fd, path, rendered, None, private=True, initialize=True)
    except (AgyPermissionSyncError, OSError, RuntimeError) as exc:
        raise _filesystem_refusal(exc) from exc
    return {"schema": OPERATOR_POLICY_SCHEMA, "action": "created", "template_path": display}
