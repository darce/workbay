"""Base-commit isolated threat-model audit driver.

Canon v0.31.1 [SECD-02] Minimize the trusted computing base (Security Engineering): this module
imports only the standard library, ``workbay_protocol.threat_model``, and
``workbay_protocol.validation_contract``. It never imports ``workbay.cli`` or an MCP server, so a
copy materialized from a protected commit can run on its own.

Canon v0.31.1 [SECD-03] Check every access at the reference monitor (Security Engineering) and
[OBS-09] Independent watcher the optimizer cannot tune (Thinking in Systems, ch. 6): once the
integration tip carries a registry and the audit code, ``workbay_protocol/**`` and this file are
materialized strictly from ``<integration_tip>^{commit}`` into a private ``0o700`` directory and
executed with ``<python> -I -B -S``, so a candidate's edits to the audit code never judge themselves.

Canon v0.31.1 [SECD-05] Fail-safe defaults (Security Engineering): every probe fault raises
``ThreatModelAuditError`` and nothing is ever ``"skipped"``. A registry at the integration tip is
always loaded and enforced; it is never discarded. ``"bootstrap"`` is reported only when the tip
has no registry and the candidate adds a valid one (initial adoption), and ``"absent"`` only when
neither side has a registry. When the tip has a registry but does not track the audit code (a
consumer repository, or a tip predating ``threat_model_audit.py``), the tip's registry is enforced
in-process (``mode="in_process"``), so deleting or weakening it still fails closed.

Governance digest contract (Canon v0.31.1 [REF-09], shared with ``workbay.threat_model_approval``):
``governance_diff_sha256`` is ``compute_governance_diff_sha256`` over ``(mode, object_type, oid)``
entries for every governed leaf plus every concrete ancestor directory of a governance pattern.
An ancestor that is still a directory (``040000 tree``) is encoded with the canonical sentinel
``ANCESTOR_TREE_OID`` (``("040000", "tree", "tree")``) because its real oid changes whenever an
ungoverned sibling changes; any non-directory at an ancestor slot (for example a ``120000``
symlink) keeps its real ``(mode, object_type, oid)``, and governed leaves always do.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

from workbay_protocol.threat_model import (
    _FALLBACK_REGISTRY_PATH,
    _MAX_APPROVAL_BYTES,
    _MAX_REGISTRY_BYTES,
    DEFAULT_THREAT_MODEL_REGISTRY_PATH,
    LoadedRegistry,
    ThreatModelApproval,
    _strict_json_object,
    audit_threat_model_changed_paths,
    governance_ancestor_prefixes,
    parse_threat_model_approval_bytes,
    parse_threat_model_registry_bytes,
)
from workbay_protocol.validation_contract import _matches

WORKTREE: Final[str] = "WORKTREE"
GOVERNANCE_SURFACE_ID: Final[str] = "threat_model_governance_v1"
CONSUMED_SCHEMA: Final[str] = "workbay/threat-model-consumed@1"
PROTOCOL_SOURCE_PREFIX: Final[str] = "packages/workbay-protocol/src/workbay_protocol/"
THREAT_MODEL_SOURCE_PATH: Final[str] = PROTOCOL_SOURCE_PREFIX + "threat_model.py"
AUDIT_DRIVER_SOURCE_PATH: Final[str] = "packages/workbay/src/workbay/threat_model_audit.py"
_BASE_AUDIT_SOURCES: Final[tuple[str, ...]] = (THREAT_MODEL_SOURCE_PATH, AUDIT_DRIVER_SOURCE_PATH)
CONSUMED_FILE: Final[str] = "consumed.json"
LOCK_FILE: Final[str] = ".lock"

_EXIT_OK: Final[int] = 0
_EXIT_REFUSED: Final[int] = 1
_EXIT_USAGE: Final[int] = 2
_CHILD_FAULT_EXIT: Final[int] = 3
_GIT_TIMEOUT: Final[int] = 30
_LOCK_TIMEOUT_SECONDS: Final[float] = 120.0
_MAX_APPROVAL_FILES: Final[int] = 1024
_MAX_CONSUMED_BYTES: Final[int] = 4 * 1_048_576
_MAX_CHILD_OUTPUT_BYTES: Final[int] = 16 * 1_048_576
_REGULAR_BLOB_MODES: Final[frozenset[str]] = frozenset({"100644", "100755"})
# Canonical oid for an ancestor directory that is still a tree: ancestors are compared by
# (mode, type) only, because their oid changes whenever any ungoverned sibling changes, while
# governed content is already pinned by the leaf entries. Must match the approval CLI's encoding.
ANCESTOR_TREE_OID: Final[str] = "tree"
_ANCESTOR_TREE_OID: Final[str] = ANCESTOR_TREE_OID
_SHA_PATTERN: Final[re.Pattern[str]] = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
# Variables that would redirect Git away from the repository named by ``-C``.
_SCRUBBED_GIT_ENV: Final[frozenset[str]] = frozenset(
    {
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_COMMON_DIR",
        "GIT_NAMESPACE",
        "GIT_REPLACE_REF_BASE",
        "GIT_GRAFT_FILE",
        "GIT_SHALLOW_FILE",
        "GIT_QUARANTINE_PATH",
    }
)
_SNAPSHOT_IDENTITY: Final[Mapping[str, str]] = {
    "GIT_AUTHOR_NAME": "workbay threat-model audit",
    "GIT_AUTHOR_EMAIL": "threat-model-audit@workbay.invalid",
    "GIT_AUTHOR_DATE": "1970-01-01T00:00:00Z",
    "GIT_COMMITTER_NAME": "workbay threat-model audit",
    "GIT_COMMITTER_EMAIL": "threat-model-audit@workbay.invalid",
    "GIT_COMMITTER_DATE": "1970-01-01T00:00:00Z",
}

# Runs inside ``<python> -I -B -S``: no site.py, no .pth files, no PYTHON* variables, no cwd entry.
# ``@CHILD_FAULT_EXIT@`` is substituted below so the child's fault exit cannot drift from the parent.
_TRAMPOLINE: Final[str] = r"""
import json, sys
payload = json.loads(sys.stdin.buffer.read().decode("utf-8"))
sys.path.insert(0, payload["root"])
sys.path.extend(payload["site_packages"])
from pathlib import Path
base = Path(payload["root"]).resolve()
def fault(kind, message):
    sys.stdout.write(json.dumps({"error": {"kind": kind, "message": message[:2000]}}))
    raise SystemExit(@CHILD_FAULT_EXIT@)
try:
    import workbay
    import workbay_protocol
    import workbay_protocol.threat_model
    from workbay import threat_model_audit
except Exception as exc:
    fault("threat_model_audit_import_failed", type(exc).__name__ + ": " + str(exc))
for module in (workbay, workbay_protocol, workbay_protocol.threat_model, threat_model_audit):
    origin = getattr(module, "__file__", None)
    if origin is None or not Path(origin).resolve().is_relative_to(base):
        fault("threat_model_audit_import_escape", module.__name__ + " resolved to " + str(origin))
try:
    result = threat_model_audit._execute_isolated_audit(payload["config"])
except Exception as exc:
    fault(getattr(exc, "kind", "threat_model_audit_failed"), type(exc).__name__ + ": " + str(exc))
sys.stdout.write(json.dumps(result, sort_keys=True, separators=(",", ":")))
""".replace("@CHILD_FAULT_EXIT@", str(_CHILD_FAULT_EXIT))


class ThreatModelAuditError(RuntimeError):
    """A fail-closed probe fault; ``kind`` is a stable machine-readable reason."""

    def __init__(self, kind: str, detail: str = "") -> None:
        super().__init__(f"{kind}: {detail}" if detail else kind)
        self.kind = kind
        self.detail = detail


# --- Git helpers ----------------------------------------------------------------------


def _git_env(extra: Mapping[str, str] | None = None) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if key not in _SCRUBBED_GIT_ENV}
    env["GIT_NO_LAZY_FETCH"] = "1"
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    env["GIT_TERMINAL_PROMPT"] = "0"
    if extra:
        env.update(extra)
    return env


def _run_git(
    repo: Path,
    *args: str,
    extra_env: Mapping[str, str] | None = None,
    accept: frozenset[int] = frozenset({0}),
    timeout: int = _GIT_TIMEOUT,
) -> subprocess.CompletedProcess[bytes]:
    try:
        result = subprocess.run(  # noqa: S603 - fixed Git argv, never a shell
            ["git", "--no-optional-locks", "-C", str(repo), *args],  # noqa: S607 - Git resolved on PATH
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            timeout=timeout,
            env=_git_env(extra_env),
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ThreatModelAuditError("threat_model_git_failed", f"git {args[0]}: {exc}") from exc
    if result.returncode not in accept:
        detail = result.stderr.decode("utf-8", "replace").strip()[-2000:]
        raise ThreatModelAuditError("threat_model_git_failed", f"git {args[0]} exited {result.returncode}: {detail}")
    return result


def _git_bytes(repo: Path, *args: str, extra_env: Mapping[str, str] | None = None) -> bytes:
    return _run_git(repo, *args, extra_env=extra_env).stdout


def _git_text(repo: Path, *args: str, extra_env: Mapping[str, str] | None = None) -> str:
    return _git_bytes(repo, *args, extra_env=extra_env).decode("utf-8", "surrogateescape").removesuffix("\n")


def _resolve_commit(repo: Path, rev: str, extra_env: Mapping[str, str] | None = None) -> str:
    return _git_text(repo, "rev-parse", "--verify", "--end-of-options", f"{rev}^{{commit}}", extra_env=extra_env)


def resolve_git_common_dir(repo: Path) -> Path:
    """Absolute common Git directory, shared by the primary checkout and its linked worktrees."""
    repo = Path(repo).resolve()
    common = Path(_git_text(repo, "rev-parse", "--git-common-dir"))
    return (common if common.is_absolute() else repo / common).resolve()


def repo_common_dir_sha256(repo: Path) -> str:
    return hashlib.sha256(str(resolve_git_common_dir(repo)).encode("utf-8")).hexdigest()


def approvals_dir_for_repo(repo: Path) -> Path:
    """The only approvals location: ``<git-common-dir>/workbay/threat_model_approvals``."""
    return resolve_git_common_dir(repo) / "workbay" / "threat_model_approvals"


def _parse_ls_tree(raw: bytes) -> list[tuple[str, str, str, str]]:
    """Parse ``git ls-tree -z`` rows into ``(path, mode, object_type, oid)``."""
    rows = []
    for record in raw.split(b"\0"):
        if not record:
            continue
        meta, sep, name = record.partition(b"\t")
        fields = meta.split(b" ")
        if not sep or len(fields) != 3:
            raise ThreatModelAuditError("threat_model_git_failed", "unexpected git ls-tree output")
        mode, object_type, oid = (field.decode("ascii") for field in fields)
        rows.append((os.fsdecode(name), mode, object_type, oid))
    return rows


def _ls_tree(
    repo: Path, treeish: str, *paths: str, recursive: bool, extra_env: Mapping[str, str] | None = None
) -> list[tuple[str, str, str, str]]:
    args = ["ls-tree", "-z", "--full-tree"]
    if recursive:
        args.append("-r")
    raw = _git_bytes(repo, *args, treeish, "--", *paths, extra_env=extra_env)
    return _parse_ls_tree(raw)


def _tree_entry(
    repo: Path, treeish: str, path: str, extra_env: Mapping[str, str] | None = None
) -> tuple[str, str, str] | None:
    """The ``(mode, object_type, oid)`` of ``path`` itself; ``None`` when absent."""
    for name, mode, object_type, oid in _ls_tree(repo, treeish, path, recursive=False, extra_env=extra_env):
        if name == path:
            return mode, object_type, oid
    return None


def _tracked_paths(repo: Path, treeish: str, extra_env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    raw = _git_bytes(repo, "ls-tree", "-r", "-z", "--full-tree", "--name-only", treeish, extra_env=extra_env)
    return tuple(sorted(os.fsdecode(name) for name in raw.split(b"\0") if name))


def _regular_blob(entry: tuple[str, str, str] | None, path: str) -> str:
    if entry is None:
        raise ThreatModelAuditError("threat_model_source_missing", path)
    mode, object_type, oid = entry
    if object_type != "blob" or mode not in _REGULAR_BLOB_MODES:
        raise ThreatModelAuditError("threat_model_source_unsafe", f"{path} is {mode} {object_type}")
    return oid


def _registry_slot(
    repo: Path, treeish: str, rel_path: str, extra_env: Mapping[str, str] | None
) -> tuple[str, str, str] | None:
    """The registry entry at ``rel_path``; a symlink or file at any ancestor is refused, not absent."""
    parts = rel_path.split("/")
    for depth in range(1, len(parts)):
        ancestor = "/".join(parts[:depth])
        entry = _tree_entry(repo, treeish, ancestor, extra_env)
        if entry is None:
            return None
        if entry[1] != "tree":
            raise ThreatModelAuditError("threat_model_registry_unsafe", f"{ancestor} is {entry[0]} {entry[1]}")
    return _tree_entry(repo, treeish, rel_path, extra_env)


def _registry_entry(
    repo: Path, treeish: str, extra_env: Mapping[str, str] | None = None
) -> tuple[str, tuple[str, str, str]] | None:
    present = []
    for rel_path in (DEFAULT_THREAT_MODEL_REGISTRY_PATH, _FALLBACK_REGISTRY_PATH):
        entry = _registry_slot(repo, treeish, rel_path, extra_env)
        if entry is not None:
            present.append((rel_path, entry))
    if len(present) > 1:
        raise ThreatModelAuditError(
            "threat_model_dual_registry",
            f"both {DEFAULT_THREAT_MODEL_REGISTRY_PATH} and {_FALLBACK_REGISTRY_PATH} exist in {treeish}",
        )
    return present[0] if present else None


def _registry_from_tree(repo: Path, treeish: str, extra_env: Mapping[str, str] | None = None) -> LoadedRegistry | None:
    found = _registry_entry(repo, treeish, extra_env)
    if found is None:
        return None
    rel_path, entry = found
    try:
        oid = _regular_blob(entry, rel_path)
    except ThreatModelAuditError as exc:
        raise ThreatModelAuditError("threat_model_registry_unsafe", exc.detail) from exc
    size = int(_git_text(repo, "cat-file", "-s", oid, extra_env=extra_env))
    if size > _MAX_REGISTRY_BYTES:
        raise ThreatModelAuditError("threat_model_registry_invalid", f"{rel_path} exceeds {_MAX_REGISTRY_BYTES} bytes")
    raw = _git_bytes(repo, "cat-file", "blob", oid, extra_env=extra_env)
    try:
        registry, digest = parse_threat_model_registry_bytes(raw)
    except ValueError as exc:
        raise ThreatModelAuditError("threat_model_registry_invalid", f"{rel_path}: {exc}") from exc
    return rel_path, registry, digest


def _governance_entries(
    repo: Path, treeish: str, patterns: Sequence[str], extra_env: Mapping[str, str] | None
) -> dict[str, tuple[str, str, str]]:
    """Governed leaves plus every non-glob ancestor directory entry of ``patterns`` in ``treeish``."""
    entries = {}
    for path, mode, object_type, oid in _ls_tree(repo, treeish, recursive=True, extra_env=extra_env):
        parts = tuple(path.split("/"))
        if any(_matches(parts, pattern) for pattern in patterns):
            entries[path] = (mode, object_type, oid)
    for prefix in governance_ancestor_prefixes(patterns):
        # Without a trailing slash, ls-tree reports the prefix entry itself: a tree, or a
        # symlink blob when the directory was swapped for a link.
        entry = _tree_entry(repo, treeish, prefix, extra_env)
        if entry is not None:
            mode, object_type, oid = entry
            entries[prefix] = (mode, object_type, _ANCESTOR_TREE_OID if object_type == "tree" else oid)
    return entries


# --- Approvals, consumption ledger, and lock ------------------------------------------


def _open_directory(path: Path) -> int | None:
    try:
        return os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{path}: {exc}") from exc


def _read_regular(dir_fd: int, name: str, limit: int) -> bytes | None:
    """Read a regular file without following links or blocking on FIFOs; ``None`` when absent."""
    try:
        descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{name}: {exc}") from exc
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode):
            raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{name} is not a regular file")
        if info.st_size > limit:
            raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{name} exceeds {limit} bytes")
        chunks = []
        remaining = limit + 1
        while remaining > 0 and (chunk := os.read(descriptor, min(remaining, 65_536))):
            chunks.append(chunk)
            remaining -= len(chunk)
    finally:
        os.close(descriptor)
    data = b"".join(chunks)
    if len(data) > limit:
        raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{name} exceeds {limit} bytes")
    return data


def _consumed_records(dir_fd: int) -> list[dict[str, Any]]:
    raw = _read_regular(dir_fd, CONSUMED_FILE, _MAX_CONSUMED_BYTES)
    if raw is None:
        return []
    try:
        payload = _strict_json_object(raw, _MAX_CONSUMED_BYTES, CONSUMED_FILE)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ThreatModelAuditError("threat_model_consumed_invalid", str(exc)) from exc
    records = payload.get("consumed")
    if payload.get("schema") != CONSUMED_SCHEMA or not isinstance(records, list):
        raise ThreatModelAuditError("threat_model_consumed_invalid", f"{CONSUMED_FILE} has an unexpected shape")
    for record in records:
        if not isinstance(record, dict) or not isinstance(record.get("approval_id"), str):
            raise ThreatModelAuditError("threat_model_consumed_invalid", "every record needs a string approval_id")
    return records


def read_threat_model_approvals(approvals_dir: Path) -> tuple[tuple[ThreatModelApproval, ...], frozenset[str]]:
    """Return every approval and the consumed approval IDs; any unsafe or invalid file fails closed."""
    dir_fd = _open_directory(approvals_dir)
    if dir_fd is None:
        return (), frozenset()
    try:
        names = sorted(name for name in os.listdir(dir_fd) if name.endswith(".json") and name != CONSUMED_FILE)
        if len(names) > _MAX_APPROVAL_FILES:
            raise ThreatModelAuditError("threat_model_approvals_unsafe", f"more than {_MAX_APPROVAL_FILES} approvals")
        approvals = []
        for name in names:
            raw = _read_regular(dir_fd, name, _MAX_APPROVAL_BYTES)
            if raw is None:
                continue
            try:
                approval = parse_threat_model_approval_bytes(raw)
            except (ValueError, UnicodeDecodeError) as exc:
                raise ThreatModelAuditError("threat_model_approval_invalid", f"{name}: {exc}") from exc
            if f"{approval.approval_id}.json" != name:
                raise ThreatModelAuditError("threat_model_approval_invalid", f"{name} does not match its approval_id")
            approvals.append(approval)
        consumed = frozenset(record["approval_id"] for record in _consumed_records(dir_fd))
    finally:
        os.close(dir_fd)
    return tuple(approvals), consumed


def _ensure_private_directory(path: Path) -> None:
    for directory in (path.parent, path):
        with suppress(FileExistsError):
            os.mkdir(directory, 0o700)
        info = os.lstat(directory)
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{directory} is not a real directory")


@contextmanager
def hold_approvals_lock(approvals_dir: Path) -> Iterator[Path]:
    """Hold ``fcntl.LOCK_EX`` on ``<approvals_dir>/.lock`` (created ``0o600``) for the block.

    Hold it across verify → merge/push → ``consume_approval_record`` so an approval is used once.
    Child audit processes must not take the lock while a parent holds it (``consume=False``).
    """
    approvals_dir = Path(approvals_dir)
    _ensure_private_directory(approvals_dir)
    dir_fd = _open_directory(approvals_dir)
    if dir_fd is None:
        raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{approvals_dir} vanished")
    lock_fd = -1
    try:
        flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
        try:
            lock_fd = os.open(LOCK_FILE, flags, 0o600, dir_fd=dir_fd)
        except OSError as exc:
            raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{LOCK_FILE}: {exc}") from exc
        if not stat.S_ISREG(os.fstat(lock_fd).st_mode):
            raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{LOCK_FILE} is not a regular file")
        deadline = time.monotonic() + _LOCK_TIMEOUT_SECONDS
        while True:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise ThreatModelAuditError("threat_model_approvals_lock_timeout", str(approvals_dir)) from None
                time.sleep(0.05)
        try:
            yield approvals_dir
        finally:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
    finally:
        if lock_fd >= 0:
            os.close(lock_fd)
        os.close(dir_fd)


def _require_sha(value: str | None, label: str) -> str:
    if not isinstance(value, str) or not _SHA_PATTERN.fullmatch(value):
        raise ThreatModelAuditError("threat_model_usage", f"{label} must be a full commit SHA")
    return value


def consume_approval_record(
    approvals_dir: Path,
    approval_id: str,
    *,
    landed_tip_sha: str,
    merge_sha: str,
    now: datetime | None = None,
) -> bool:
    """Append ``approval_id`` to ``consumed.json`` atomically; ``False`` when it was already consumed.

    The caller must hold ``hold_approvals_lock(approvals_dir)``. The write is ``0o600``,
    ``fsync``-ed, ``os.replace``-d, and followed by a directory ``fsync``.
    """
    _require_sha(landed_tip_sha, "landed_tip_sha")
    _require_sha(merge_sha, "merge_sha")
    if not isinstance(approval_id, str) or not approval_id.strip():
        raise ThreatModelAuditError("threat_model_usage", "approval_id must be a non-blank string")
    dir_fd = _open_directory(Path(approvals_dir))
    if dir_fd is None:
        raise ThreatModelAuditError("threat_model_approvals_unsafe", f"{approvals_dir} does not exist")
    try:
        records = _consumed_records(dir_fd)
        if any(record["approval_id"] == approval_id for record in records):
            return False
        moment = datetime.now(UTC) if now is None else now
        records.append(
            {
                "approval_id": approval_id,
                "landed_tip_sha": landed_tip_sha,
                "merge_sha": merge_sha,
                "consumed_at": moment.astimezone(UTC).isoformat(),
            }
        )
        data = json.dumps({"schema": CONSUMED_SCHEMA, "consumed": records}, indent=2, sort_keys=True).encode()
        temp_name = f".{CONSUMED_FILE}.{os.getpid()}.{os.urandom(6).hex()}.tmp"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        descriptor = os.open(temp_name, flags, 0o600, dir_fd=dir_fd)
        try:
            try:
                view = memoryview(data)
                while view:
                    view = view[os.write(descriptor, view) :]
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            os.replace(temp_name, CONSUMED_FILE, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        except BaseException:
            with suppress(FileNotFoundError):
                os.unlink(temp_name, dir_fd=dir_fd)
            raise
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
    return True


# --- Isolated audit core --------------------------------------------------------------


def _scratch_git_env(repo: Path, scratch: Path) -> dict[str, str]:
    """Route every object Git writes during the audit into ``scratch`` (read-only on the repo)."""
    objects = Path(_git_text(repo, "rev-parse", "--git-path", "objects"))
    objects = (objects if objects.is_absolute() else repo / objects).resolve()
    scratch_objects = scratch / "objects"
    scratch_objects.mkdir(mode=0o700)
    return {
        "GIT_OBJECT_DIRECTORY": str(scratch_objects),
        "GIT_ALTERNATE_OBJECT_DIRECTORIES": str(objects),
        "GIT_INDEX_FILE": str(scratch / "index"),
    }


def _worktree_snapshot(repo: Path, scratch: Path, extra_env: Mapping[str, str]) -> str:
    """Commit the working tree (tracked edits, staged edits, untracked non-ignored files) as a child of HEAD."""
    head = _resolve_commit(repo, "HEAD", extra_env)
    index = Path(_git_text(repo, "rev-parse", "--git-path", "index"))
    index = index if index.is_absolute() else repo / index
    try:
        shutil.copyfile(index, extra_env["GIT_INDEX_FILE"])
        _run_git(repo, "add", "-A", "--", ".", extra_env=extra_env)
    except (OSError, ThreatModelAuditError):
        # A missing or split index: rebuild from HEAD (slower, same result).
        Path(extra_env["GIT_INDEX_FILE"]).unlink(missing_ok=True)
        _run_git(repo, "read-tree", head, extra_env=extra_env)
        _run_git(repo, "add", "-A", "--", ".", extra_env=extra_env)
    tree = _git_text(repo, "write-tree", extra_env=extra_env)
    snapshot_env = {**extra_env, **_SNAPSHOT_IDENTITY}
    return _git_text(
        repo,
        "commit-tree",
        "--no-gpg-sign",
        tree,
        "-p",
        head,
        "-m",
        "workbay threat-model worktree",
        extra_env=snapshot_env,
    )


def _merged_tree(
    repo: Path, integration_tip_sha: str, candidate_commit: str, use_merge_tree: bool, extra_env: Mapping[str, str]
) -> str:
    if not use_merge_tree:
        return _git_text(
            repo, "rev-parse", "--verify", "--end-of-options", f"{candidate_commit}^{{tree}}", extra_env=extra_env
        )
    result = _run_git(
        repo,
        "merge-tree",
        "--write-tree",
        "--no-messages",
        integration_tip_sha,
        candidate_commit,
        extra_env=extra_env,
        accept=frozenset({0, 1}),
    )
    if result.returncode:
        raise ThreatModelAuditError(
            "threat_model_merge_conflict", f"{candidate_commit} conflicts with {integration_tip_sha}"
        )
    return result.stdout.decode("ascii").split("\n", 1)[0].strip()


def _audit_with_approvals(
    repo: Path,
    approvals_dir: Path,
    base_loaded: LoadedRegistry,
    candidate_loaded: LoadedRegistry | None,
    audit_kwargs: dict[str, Any],
) -> Any:
    approvals, consumed_ids = read_threat_model_approvals(approvals_dir)
    return audit_threat_model_changed_paths(
        base_loaded,
        candidate_loaded,
        repo_common_dir_sha256=repo_common_dir_sha256(repo),
        approvals=approvals,
        consumed_ids=consumed_ids,
        **audit_kwargs,
    )


def _execute_isolated_audit(config: Mapping[str, Any]) -> dict[str, Any]:
    """Compare the integration-tip registry with the merge result and return a JSON-ready report.

    ``config`` keys: ``repo``, ``integration_tip_sha``, ``candidate`` (commit-ish or ``"WORKTREE"``),
    ``use_merge_tree``, ``subject_branch``, ``consume``, ``landed_tip_sha``, and ``merge_sha``.
    The integration tip's registry is always loaded when present; there is no way to discard it.
    """
    repo = Path(config["repo"]).resolve()
    integration_tip_sha = _require_sha(config["integration_tip_sha"], "integration_tip_sha")
    candidate = str(config["candidate"])
    subject_branch = config.get("subject_branch")
    consume = bool(config.get("consume", False))
    with tempfile.TemporaryDirectory(prefix="wb-tm-objects-") as scratch_name:
        scratch = Path(scratch_name)
        os.chmod(scratch, 0o700)
        env = _scratch_git_env(repo, scratch)
        if candidate == WORKTREE:
            candidate_commit = _worktree_snapshot(repo, scratch, env)
        else:
            candidate_commit = _resolve_commit(repo, candidate, env)
        merged_tree = _merged_tree(
            repo, integration_tip_sha, candidate_commit, bool(config.get("use_merge_tree", True)), env
        )
        base_loaded = _registry_from_tree(repo, integration_tip_sha, env)
        candidate_loaded = _registry_from_tree(repo, merged_tree, env)
        base_paths = _tracked_paths(repo, integration_tip_sha, env)
        merged_paths = _tracked_paths(repo, merged_tree, env)
        audit_kwargs: dict[str, Any] = {
            "base_tracked_paths": base_paths,
            "merged_tracked_paths": merged_paths,
            "subject_branch": subject_branch,
            "integration_tip_sha": integration_tip_sha,
        }
        governance = None
        if base_loaded is not None:
            # The trigger set comes solely from the integration tip, never from the candidate.
            governance = next((s for s in base_loaded[1].surfaces if s.id == GOVERNANCE_SURFACE_ID), None)
        if governance is not None:
            patterns = tuple(governance.authority_paths)
            audit_kwargs["base_governance_entries"] = _governance_entries(repo, integration_tip_sha, patterns, env)
            audit_kwargs["merged_governance_entries"] = _governance_entries(repo, merged_tree, patterns, env)
        consumed = False
        if base_loaded is None:
            report = audit_threat_model_changed_paths(None, candidate_loaded, **audit_kwargs)
        elif consume:
            landed_tip_sha = _require_sha(config.get("landed_tip_sha"), "landed_tip_sha")
            merge_sha = _require_sha(config.get("merge_sha"), "merge_sha")
            approvals_dir = approvals_dir_for_repo(repo)
            with hold_approvals_lock(approvals_dir):
                report = _audit_with_approvals(repo, approvals_dir, base_loaded, candidate_loaded, audit_kwargs)
                if report.status == "pass" and report.approval_id is not None:
                    consumed = consume_approval_record(
                        approvals_dir, report.approval_id, landed_tip_sha=landed_tip_sha, merge_sha=merge_sha
                    )
        else:
            report = _audit_with_approvals(
                repo, approvals_dir_for_repo(repo), base_loaded, candidate_loaded, audit_kwargs
            )
    result = report.model_dump(mode="json")
    result.update(
        {
            "integration_tip_sha": integration_tip_sha,
            "candidate_sha": candidate_commit,
            "merged_tree": merged_tree,
            "subject_branch": subject_branch,
            "consumed": consumed,
        }
    )
    return result


# --- Isolated interpreter launcher ----------------------------------------------------


def resolve_isolated_audit_python(repo: Path, *, python_executable: Path | None = None) -> Path:
    """``<git-common-dir>/../.venv/bin/python``, else the Studio wheel Python; no ambient fallback."""
    if python_executable is not None:
        candidates = [Path(python_executable)]
    else:
        common = resolve_git_common_dir(repo)
        candidates = [
            common.parent / ".venv" / "bin" / "python",
            Path.home() / ".local" / "share" / "uv" / "tools" / "workbay" / "bin" / "python",
        ]
    for candidate in candidates:
        if candidate.is_file() and os.access(candidate, os.X_OK):
            # Keep the venv-relative path (no resolve) so site-packages is found beside it.
            return Path(os.path.abspath(candidate))
    raise ThreatModelAuditError("threat_model_audit_python_unavailable", ", ".join(map(str, candidates)))


def _python_version(python_exe: Path) -> str:
    probe = "import sys; print('%d.%d' % sys.version_info[:2])"
    try:
        result = subprocess.run(  # noqa: S603 - resolved interpreter, fixed argv
            [str(python_exe), "-I", "-B", "-S", "-c", probe],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            timeout=_GIT_TIMEOUT,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise ThreatModelAuditError("threat_model_audit_python_unavailable", str(exc)) from exc
    version = result.stdout.decode("ascii", "replace").strip()
    if result.returncode or not re.fullmatch(r"\d+\.\d+", version):
        raise ThreatModelAuditError("threat_model_audit_python_unavailable", f"{python_exe} version probe failed")
    return version


def _venv_site_packages(python_exe: Path, *, version: str | None = None) -> list[str]:
    """``<venv>/lib{,64}/pythonX.Y/site-packages`` computed without running ``site.py``.

    ``pydantic`` and ``pydantic_core`` live directly in ``site-packages``; editable workspace
    packages only appear through ``.pth`` files, which ``-S`` never processes.
    """
    version = version or _python_version(python_exe)
    root = Path(os.path.abspath(python_exe)).parent.parent
    found: list[str] = []
    seen: set[str] = set()
    for lib in ("lib", "lib64"):
        candidate = root / lib / f"python{version}" / "site-packages"
        if candidate.is_dir() and (real := os.path.realpath(candidate)) not in seen:
            seen.add(real)
            found.append(str(candidate))
    if not found:
        raise ThreatModelAuditError("threat_model_audit_python_unavailable", f"no site-packages beside {python_exe}")
    return found


def _write_private_file(root: Path, rel_path: str, data: bytes) -> None:
    parts = rel_path.split("/")
    if not parts or any(part in {"", ".", ".."} for part in parts):
        raise ThreatModelAuditError("threat_model_source_unsafe", rel_path)
    directory = root
    for part in parts[:-1]:
        directory = directory / part
        try:
            os.mkdir(directory, 0o700)
        except FileExistsError:
            if not stat.S_ISDIR(os.lstat(directory).st_mode):
                raise ThreatModelAuditError("threat_model_source_unsafe", rel_path) from None
    descriptor = os.open(directory / parts[-1], os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(data)


def _materialize_base_sources(repo: Path, commit: str, destination: Path) -> None:
    """Write ``workbay_protocol/**/*.py`` and ``workbay/threat_model_audit.py`` from ``commit`` only."""
    prefix = PROTOCOL_SOURCE_PREFIX.rstrip("/")
    written = 0
    for path, mode, object_type, oid in _ls_tree(repo, commit, prefix, recursive=True):
        if not path.endswith(".py"):
            continue
        _regular_blob((mode, object_type, oid), path)
        rel_path = "workbay_protocol/" + path.removeprefix(PROTOCOL_SOURCE_PREFIX)
        _write_private_file(destination, rel_path, _git_bytes(repo, "cat-file", "blob", oid))
        written += 1
    if not written or not (destination / "workbay_protocol" / "__init__.py").is_file():
        raise ThreatModelAuditError("threat_model_source_missing", f"{prefix} at {commit}")
    oid = _regular_blob(_tree_entry(repo, commit, AUDIT_DRIVER_SOURCE_PATH), AUDIT_DRIVER_SOURCE_PATH)
    _write_private_file(destination, "workbay/__init__.py", b"")
    _write_private_file(destination, "workbay/threat_model_audit.py", _git_bytes(repo, "cat-file", "blob", oid))


def _spawn_isolated(
    python_exe: Path, root: Path, site_packages: list[str], config: Mapping[str, Any], timeout: int
) -> dict[str, Any]:
    payload = json.dumps({"root": str(root), "site_packages": site_packages, "config": dict(config)}).encode()
    env = {key: value for key, value in _git_env().items() if not key.startswith("PYTHON")}
    try:
        result = subprocess.run(  # noqa: S603 - resolved interpreter, fixed argv, no shell
            [str(python_exe), "-I", "-B", "-S", "-c", _TRAMPOLINE],
            input=payload,
            capture_output=True,
            check=False,
            timeout=timeout,
            cwd=root,
            env=env,
        )
    except subprocess.TimeoutExpired as exc:
        raise ThreatModelAuditError("threat_model_audit_timeout", f"isolated audit exceeded {timeout}s") from exc
    except OSError as exc:
        raise ThreatModelAuditError("threat_model_audit_python_unavailable", str(exc)) from exc
    if len(result.stdout) > _MAX_CHILD_OUTPUT_BYTES:
        raise ThreatModelAuditError("threat_model_audit_failed", "isolated audit output is oversized")
    try:
        parsed = json.loads(result.stdout.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        parsed = None
    if not isinstance(parsed, dict):
        detail = result.stderr.decode("utf-8", "replace").strip()[-2000:]
        raise ThreatModelAuditError("threat_model_audit_failed", f"exit {result.returncode}, no JSON report: {detail}")
    error = parsed.get("error")
    if result.returncode or isinstance(error, dict):
        error = error if isinstance(error, dict) else {}
        raise ThreatModelAuditError(
            str(error.get("kind", "threat_model_audit_failed")), str(error.get("message", f"exit {result.returncode}"))
        )
    if parsed.get("status") not in {"pass", "fail", "bootstrap"}:
        raise ThreatModelAuditError("threat_model_audit_failed", "isolated audit returned no valid status")
    return parsed


def _run_in_process(config: Mapping[str, Any]) -> dict[str, Any]:
    """Enforce the integration tip's registry with this copy of the driver (no base audit code)."""
    result = _execute_isolated_audit(config)
    result["mode"] = "in_process"
    return result


def _run_base_commit(
    repo: Path,
    base_commit: str,
    candidate: str,
    *,
    subject_branch: str | None,
    use_merge_tree: bool,
    consume: bool,
    landed_tip_sha: str | None,
    merge_sha: str | None,
    python_executable: Path | None,
    timeout: int,
) -> dict[str, Any]:
    repo = Path(repo).resolve()
    integration_tip_sha = _resolve_commit(repo, base_commit)
    config: dict[str, Any] = {
        "repo": str(repo),
        "integration_tip_sha": integration_tip_sha,
        "candidate": candidate,
        "use_merge_tree": use_merge_tree,
        "subject_branch": subject_branch,
        "consume": consume,
        "landed_tip_sha": landed_tip_sha,
        "merge_sha": merge_sha,
    }
    if _registry_entry(repo, integration_tip_sha) is None:
        # No registry at the tip: "absent" when the merge result has none either, otherwise
        # initial adoption, where only the newly introduced registry is validated.
        result = _execute_isolated_audit({**config, "consume": False})
        result["mode"] = "absent" if result.get("candidate_registry_sha256") is None else "bootstrap"
        return result
    if any(_tree_entry(repo, integration_tip_sha, path) is None for path in _BASE_AUDIT_SOURCES):
        # A consumer repository, or a tip predating the driver: the tip's registry is still
        # enforced (with the installed audit code); it is never discarded as "bootstrap".
        return _run_in_process(config)
    python_exe = resolve_isolated_audit_python(repo, python_executable=python_executable)
    site_packages = _venv_site_packages(python_exe)
    with tempfile.TemporaryDirectory(prefix="wb-tm-audit-") as temp_name:
        os.chmod(temp_name, 0o700)
        root = Path(temp_name)
        _materialize_base_sources(repo, integration_tip_sha, root)
        result = _spawn_isolated(python_exe, root, site_packages, config, timeout)
    result["mode"] = "isolated"
    result["integration_tip_sha"] = integration_tip_sha
    return result


def fault_report(exc: ThreatModelAuditError) -> dict[str, Any]:
    """A fail-closed report for a probe fault."""
    return {
        "status": "fail",
        "mode": "fault",
        "error": {"kind": exc.kind, "message": str(exc)},
        "findings": [],
        "covered_surface_ids": [],
        "scanned_paths": [],
    }


def run_base_commit_threat_model_audit(
    repo: Path,
    base_commit: str,
    candidate: str,
    *,
    subject_branch: str | None = None,
    use_merge_tree: bool = True,
    consume: bool = False,
    landed_tip_sha: str | None = None,
    merge_sha: str | None = None,
    strict: bool = True,
    python_executable: Path | None = None,
    timeout: int = 60,
) -> dict[str, Any]:
    """Audit ``candidate`` against ``<base_commit>^{commit}`` using the base commit's own audit code.

    ``mode`` is ``"absent"`` (no registry on either side), ``"bootstrap"`` (the tip has no
    registry and the candidate adds one; only the candidate registry is validated),
    ``"in_process"`` (the tip has a registry but does not track the audit code; the tip registry is
    enforced by this copy), or ``"isolated"`` (the tip's own audit code runs under ``-I -B -S``).
    With ``strict`` a probe fault raises ``ThreatModelAuditError``; otherwise it becomes a
    ``fail`` report carrying ``error``. Either way nothing passes on a fault.
    """
    try:
        return _run_base_commit(
            repo,
            base_commit,
            candidate,
            subject_branch=subject_branch,
            use_merge_tree=use_merge_tree,
            consume=consume,
            landed_tip_sha=landed_tip_sha,
            merge_sha=merge_sha,
            python_executable=python_executable,
            timeout=timeout,
        )
    except ThreatModelAuditError as exc:
        if strict:
            raise
        return fault_report(exc)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        wrapped = ThreatModelAuditError("threat_model_audit_failed", f"{type(exc).__name__}: {exc}")
        if strict:
            raise wrapped from exc
        return fault_report(wrapped)


# --- Command line ---------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m workbay.threat_model_audit",
        description="Audit a candidate against the integration tip's threat-model registry.",
        allow_abbrev=False,
    )
    parser.add_argument("--repo", type=Path, default=Path("."), help="Repository path (default: cwd).")
    parser.add_argument("--base-sha", required=True, help="Integration tip commit-ish.")
    parser.add_argument("--candidate", default="HEAD", help=f"Candidate commit-ish or {WORKTREE} (default: HEAD).")
    parser.add_argument("--subject-branch", help="Branch the approval must name.")
    parser.add_argument("--no-merge-tree", action="store_true", help="Audit the candidate tree without merging.")
    parser.add_argument("--consume", action="store_true", help="Consume a matching approval under the lock.")
    parser.add_argument("--landed-tip-sha", help="Landed tip recorded in consumed.json (with --consume).")
    parser.add_argument("--merge-sha", help="Merge or pushed commit recorded in consumed.json (with --consume).")
    parser.add_argument("--strict", action=argparse.BooleanOptionalAction, default=True, help="Exit 1 on fail.")
    parser.add_argument("--json", action="store_true", help="Emit the report as JSON.")
    parser.add_argument(
        "--isolated",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Materialize the base audit code and run it under -I -B -S (default). "
        "--no-isolated runs this copy in-process, for callers already running base-materialized code.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else _EXIT_USAGE
    if args.consume and not (args.landed_tip_sha and args.merge_sha):
        print("--consume requires --landed-tip-sha and --merge-sha", file=sys.stderr)
        return _EXIT_USAGE
    try:
        if args.isolated:
            result = run_base_commit_threat_model_audit(
                args.repo,
                args.base_sha,
                args.candidate,
                subject_branch=args.subject_branch,
                use_merge_tree=not args.no_merge_tree,
                consume=args.consume,
                landed_tip_sha=args.landed_tip_sha,
                merge_sha=args.merge_sha,
            )
        else:
            repo = Path(args.repo).resolve()
            result = _execute_isolated_audit(
                {
                    "repo": str(repo),
                    "integration_tip_sha": _resolve_commit(repo, args.base_sha),
                    "candidate": args.candidate,
                    "use_merge_tree": not args.no_merge_tree,
                    "subject_branch": args.subject_branch,
                    "consume": args.consume,
                    "landed_tip_sha": args.landed_tip_sha,
                    "merge_sha": args.merge_sha,
                }
            )
            result["mode"] = "in_process"
    except ThreatModelAuditError as exc:
        result = fault_report(exc)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        result = fault_report(ThreatModelAuditError("threat_model_audit_failed", f"{type(exc).__name__}: {exc}"))
    if args.json:
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    else:
        print(f"Threat-model audit {result['status']} ({result.get('mode')}).")
        for finding in result.get("findings", ()):
            print(f"  {finding.get('kind')} {finding.get('path') or finding.get('surface_id') or ''}".rstrip())
        if "error" in result:
            print(f"  error: {result['error']['message']}")
    faulted = "error" in result
    refused = faulted or (args.strict and result["status"] == "fail")
    return _EXIT_REFUSED if refused else _EXIT_OK


if __name__ == "__main__":  # pragma: no cover - exercised via ``python -m``
    raise SystemExit(main())
