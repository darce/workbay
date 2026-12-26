"""Read-only repository groups for the Fleet snapshot."""

from __future__ import annotations

import fcntl
import itertools
import json
import math
import os
import re
import sqlite3
import stat
import sys
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import FIRST_COMPLETED, CancelledError, Future, wait
from contextlib import closing, contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from queue import Empty, SimpleQueue
from tempfile import TemporaryDirectory, gettempdir
from urllib.parse import quote

from workbay_handoff_mcp.shared_schema import bounded_handoff_read
from workbay_protocol.state_layout import resolve_state_layout

from ..lanes_support import TERMINAL_LANE_STATUSES
from .fleet_lineage import _id as _node_id

REPO_SECONDS = 8.0
MAX_REPOS = 16
_MAX_CONFIG_BYTES = 64 * 1024
_MAX_LEDGER_BYTES = 128 * 1024**2
_MAX_SIBLING_WORKERS = 4
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
_DB_NAME = "handoff.db"
# Stalled workers retain their slots across refreshes until their I/O returns.
_SIBLING_WORKER_SLOTS = threading.BoundedSemaphore(_MAX_SIBLING_WORKERS)
# The bounded handoff reader has a single worker slot. Copies can run in parallel.
_SCRATCH_QUERY_LOCK = threading.Lock()
# Each copy holds an flock on its owner file. The file appears only once locked.
_SCRATCH_PREFIX = "workbay-fleet-read-"
_SCRATCH_OWNER = ".owner"
# Only directories holding nothing but these regular files are removed. Owner file last.
_SCRATCH_FILES = (
    _DB_NAME,
    _DB_NAME + "-wal",
    _DB_NAME + "-shm",
    _DB_NAME + "-journal",
    _SCRATCH_OWNER + ".new",
    _SCRATCH_OWNER,
)
# Copies without an owner file (older releases) are removed past this age.
_UNOWNED_SCRATCH_SECONDS = 3600.0
_SCRATCH_SWEEP_LIMIT = 8
_SCRATCH_SWEEP_TRIES = 32
# The sweep has its own budget and runs only when the read has ample time left.
_SCRATCH_SWEEP_SECONDS = 0.05
_SCRATCH_SWEEP_RESERVE = 1.0
# Root identity and the number of kept copies the next sweep passes over first.
_scratch_sweep_cursor = (None, 0)
# True for families accepted by the frozen v1 decoder's model enum.
_MODEL_FAMILIES = {
    "sol": True,
    "astra": True,
    "terra": True,
    "opus": True,
    "fable": True,
    "gemini": False,
    "haiku": False,
    "grok": False,
}
_STAGES = {
    "planned": "planned",
    "active": "running",
    "review": "gate",
    "validated": "merge_train",
    "gated": "merge_train",
    "merged": "landed",
    "blocked": "blocked",
    "failed": "failed",
}
_LANDABLE_STAGES = {
    "closed": "landed",
    "closed_stale": "landed",
}
_HEALTH_BY_STATUS = {
    "active": "healthy",
    "review": "healthy",
    "validated": "healthy",
    "gated": "healthy",
    "merged": "healthy",
    "closed": "healthy",
    "closed_stale": "healthy",
    "blocked": "blocked",
    "failed": "degraded",
}
_FAILED_PASS = {
    "failed",
    "error",
    "errored",
    "timeout",
    "transport_failure",
    "self_verify_failed",
    "verification_failed",
    "verification_harness_error",
    "ceremony_failed",
}


@dataclass(frozen=True)
class _Repo:
    root: Path
    project_id: str
    name: str


def _text(value):
    return value.strip() if isinstance(value, str) and value.strip() else None


def _project_id_for_root(root):
    return _project_id(root.name) or "repo"


def _project_id(value):
    return re.sub(r"[^a-zA-Z0-9._-]+", "-", value).strip("._-")


def _unique_id(candidate, used, *, separator=":"):
    value = candidate
    suffix = 2
    while value in used:
        value = f"{candidate}{separator}{suffix}"
        suffix += 1
    used.add(value)
    return value


def read_display_lanes(conn, cutoff, limit):
    """Keep nonterminal lanes and terminal lanes within the display window."""
    terminals = tuple(sorted(TERMINAL_LANE_STATUSES))
    placeholders = ", ".join("?" for _ in terminals)
    return [
        dict(row)
        for row in conn.execute(
            f"SELECT * FROM worktree_lanes WHERE status NOT IN ({placeholders}) "
            "OR julianday(updated_at) >= julianday(?) ORDER BY id LIMIT ?",
            (*terminals, cutoff, limit),
        )
    ]


def _check_deadline(deadline):
    if time.monotonic() >= deadline:
        raise TimeoutError("repos_deadline")


def _before_deadline(rows, deadline):
    if deadline is None:
        yield from rows
        return
    for row in rows:
        _check_deadline(deadline)
        yield row


@contextmanager
def _directory(path, deadline, *, parent_fd=None):
    """Open directory components without following symlinks."""
    if ".." in path.parts or (parent_fd is None and path.anchor != "/"):
        raise ValueError("invalid repository path")
    fd = os.open("/", _DIR_FLAGS) if parent_fd is None else os.dup(parent_fd)
    try:
        parts = path.parts[1:] if path.is_absolute() else path.parts
        for part in parts:
            _check_deadline(deadline)
            child = os.open(part, _DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


@contextmanager
def _regular_file(directory_fd, name):
    info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("not a regular file")
    with os.fdopen(os.open(name, _FILE_FLAGS, dir_fd=directory_fd), "rb") as source:
        if not os.path.samestat(info, os.fstat(source.fileno())):
            raise ValueError("file changed during open")
        yield source


def _file_config(deadline):
    config = Path.home() / ".config/workbay/fleet-repos.json"
    try:
        with _directory(config.parent, deadline) as fd, _regular_file(fd, config.name) as source:
            raw = source.read(_MAX_CONFIG_BYTES + 1)
        data = json.loads(raw) if len(raw) <= _MAX_CONFIG_BYTES else None
    except TimeoutError:
        raise
    except (OSError, ValueError, RecursionError):
        return []
    if not isinstance(data, dict):
        return []
    if type(data.get("schema_version")) is int and data["schema_version"] == 1 and "repos" in data:
        rows = data["repos"]
        return rows if isinstance(rows, list) else []
    if "repos" not in data and (type(data.get("schema_version", 1)) is int and data.get("schema_version", 1) == 1):
        roots = data.get("roots")
        return [{"path": path} for path in roots] if isinstance(roots, list) else []
    return []


def _configured_repos(primary, deadline):
    explicit = os.environ.get("WORKBAY_FLEET_REPOS")
    if explicit == "":
        return [], True
    entries = (
        [{"path": path} for path in explicit.split(os.pathsep)] if explicit is not None else _file_config(deadline)
    )
    if not entries:
        return [], True
    observed = primary.root.resolve()
    registered = {}
    for row in entries:
        _check_deadline(deadline)
        raw = row.get("path") if isinstance(row, dict) else None
        if isinstance(raw, str) and raw and "\0" not in raw:
            path = Path(raw)
            if path.anchor == "/" and ".." not in path.parts:
                registered.setdefault(path, row)
    if explicit is None and observed not in registered:
        return [], True
    registered.pop(observed, None)
    # Reserve IDs in registry order before opening any sibling ledger.
    used_project_ids = {primary.project_id}
    repos = []
    for path, row in itertools.islice(registered.items(), MAX_REPOS - 1):
        candidate = _project_id(_text(row.get("project_id")) or "") or _project_id_for_root(path)
        project_id = _unique_id(candidate, used_project_ids, separator="-")
        repos.append(_Repo(path, project_id, _text(row.get("name")) or path.name or str(path)))
    return repos, len(registered) < MAX_REPOS


def _file_version(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _stat_optional(directory_fd, name):
    with suppress(FileNotFoundError):
        return os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
    return None


def _ledger_version(directory_fd):
    """Record the database and committed WAL source identities and sizes."""
    if _stat_optional(directory_fd, _DB_NAME + "-journal") is not None:
        raise ValueError("rollback journal present")
    main = os.stat(_DB_NAME, dir_fd=directory_fd, follow_symlinks=False)
    wal = _stat_optional(directory_fd, _DB_NAME + "-wal")
    version = {}
    for name, info in ((_DB_NAME, main), (_DB_NAME + "-wal", wal)):
        if info is None:
            continue
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("unsafe ledger entry")
        version[name] = _file_version(info)
    if sum(info[2] for info in version.values()) > _MAX_LEDGER_BYTES:
        raise ValueError("sibling ledger too large")
    return version


def _read_immutable_sibling(fd, db_path, version, read, deadline):
    def connect(target):
        _check_deadline(deadline)
        # Explicit mode=ro also prevents creation if the filename disappears at open.
        uri = f"file:{quote(str(target), safe='/')}?immutable=1&mode=ro"
        return sqlite3.connect(uri, uri=True, timeout=0)

    with _regular_file(fd, _DB_NAME) as source:
        source_fd = source.fileno()
        info = os.fstat(source_fd)
        if version[_DB_NAME] != _file_version(info):
            raise ValueError("ledger changed during open")
        fd_path = f"{'/proc/self/fd' if sys.platform == 'linux' else '/dev/fd'}/{source_fd}"
        try:
            conn = connect(fd_path)
        except sqlite3.OperationalError:
            if not os.path.samestat(info, os.stat(db_path, follow_symlinks=False)):
                raise ValueError("ledger path changed during open") from None
            conn = connect(db_path)

        with closing(conn):
            conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA query_only = ON")
            # SQLite may canonicalize the descriptor alias to a pathname at open.
            opened = conn.execute("PRAGMA database_list").fetchone()["file"]
            if opened != fd_path and not os.path.samestat(info, os.stat(opened, follow_symlinks=False)):
                raise ValueError("SQLite opened a different ledger")
            result = read(conn)
        if version != _ledger_version(fd) or version[_DB_NAME] != _file_version(os.fstat(source_fd)):
            raise ValueError("ledger changed during read")
        _check_deadline(deadline)
        return result


def _scratch_tag(info):
    return f"{info.st_dev}:{info.st_ino}".encode()


def _remove_scratch(root_fd, name, deadline):
    """Remove one abandoned copy of ours, proven by its free owner lock or by age."""
    info = os.stat(name, dir_fd=root_fd, follow_symlinks=False)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
        return False
    directory = os.open(name, _DIR_FLAGS, dir_fd=root_fd)
    owner = None
    try:
        if not os.path.samestat(info, os.fstat(directory)):
            return False
        try:
            # A separate open file description, so a live copy in this process also conflicts.
            owner = os.open(_SCRATCH_OWNER, _FILE_FLAGS, dir_fd=directory)
        except FileNotFoundError:
            if time.time() - info.st_mtime < _UNOWNED_SCRATCH_SECONDS:
                return False
        else:
            if not stat.S_ISREG(os.fstat(owner).st_mode):
                return False
            try:
                fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
            # A copied owner file names the original directory.
            if os.read(owner, 64) != _scratch_tag(info):
                return False
        names = set()
        with os.scandir(directory) as entries:
            for entry in entries:
                if entry.name not in _SCRATCH_FILES or not entry.is_file(follow_symlinks=False):
                    return False
                names.add(entry.name)
        for entry in (name for name in _SCRATCH_FILES if name in names):
            if time.monotonic() >= deadline:
                return False
            with suppress(FileNotFoundError):
                os.unlink(entry, dir_fd=directory)
        if not os.path.samestat(info, os.stat(name, dir_fd=root_fd, follow_symlinks=False)):
            return False
        os.rmdir(name, dir_fd=root_fd)
        return True
    finally:
        if owner is not None:
            os.close(owner)
        os.close(directory)


def _sweep_scratch(root, deadline):
    """Best effort: never raises, stops at the deadline and after bounded counts.

    Each call resumes after the copies the previous call kept, so copies that
    can never be removed do not hide the ones after them.
    """
    global _scratch_sweep_cursor
    removed = tried = passed = 0
    try:
        root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return
    try:
        root_info = os.fstat(root_fd)
        identity = root_info.st_dev, root_info.st_ino
        skip = _scratch_sweep_cursor[1] if _scratch_sweep_cursor[0] == identity else 0
        _scratch_sweep_cursor = identity, skip
        with os.scandir(root_fd) as entries:
            for entry in entries:
                if removed >= _SCRATCH_SWEEP_LIMIT or tried >= _SCRATCH_SWEEP_TRIES or time.monotonic() >= deadline:
                    _scratch_sweep_cursor = identity, max(skip, passed)
                    return
                if not entry.name.startswith(_SCRATCH_PREFIX):
                    continue
                if passed < skip:
                    passed += 1
                    continue
                tried += 1
                try:
                    gone = _remove_scratch(root_fd, entry.name, deadline)
                except Exception:
                    gone = False
                removed += gone
                passed += not gone
        _scratch_sweep_cursor = identity, 0
    except Exception:
        return
    finally:
        os.close(root_fd)


def _own_scratch(scratch):
    """Lock a new owner file, then publish it, so a visible owner is always held."""
    pending = os.path.join(scratch, _SCRATCH_OWNER + ".new")
    try:
        owner = os.open(pending, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    except OSError:
        return None
    try:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.write(owner, _scratch_tag(os.stat(scratch, follow_symlinks=False)))
        os.rename(pending, os.path.join(scratch, _SCRATCH_OWNER))
    except OSError:
        os.close(owner)
        return None
    return owner


@contextmanager
def _scratch_directory(deadline):
    root = gettempdir()
    now = time.monotonic()
    if deadline - now >= _SCRATCH_SWEEP_RESERVE:
        _sweep_scratch(root, now + _SCRATCH_SWEEP_SECONDS)
    owner = None
    try:
        with TemporaryDirectory(prefix=_SCRATCH_PREFIX, dir=root) as scratch:
            owner = _own_scratch(scratch)
            yield Path(scratch)
    finally:
        # Released only after the directory is gone.
        if owner is not None:
            os.close(owner)


def _read_sibling_copy(fd, version, read, deadline):
    # A WAL-aware SQLite connection can modify shared memory even in mode=ro.
    with _scratch_directory(deadline) as target:
        for name, info in version.items():
            with _regular_file(fd, name) as source, (target / name).open("wb") as output:
                if info != _file_version(os.fstat(source.fileno())):
                    raise ValueError("ledger changed during open")
                remaining = info[2]
                while remaining:
                    _check_deadline(deadline)
                    chunk = source.read(min(1024**2, remaining))
                    if not chunk:
                        raise ValueError("ledger shrank during read")
                    output.write(chunk)
                    remaining -= len(chunk)
                if info != _file_version(os.fstat(source.fileno())):
                    raise ValueError("ledger changed during read")
        if version != _ledger_version(fd):
            raise ValueError("ledger changed during read")
        if not _SCRATCH_QUERY_LOCK.acquire(timeout=max(0.0, deadline - time.monotonic())):
            raise TimeoutError("repos_deadline")
        try:
            return bounded_handoff_read(target / _DB_NAME, read, deadline=deadline)
        finally:
            _SCRATCH_QUERY_LOCK.release()


def _read_sibling_lanes(repo, cutoff, max_rows, deadline):
    def read(conn):
        lanes = read_display_lanes(conn, cutoff, max_rows + 1)
        identities = [
            tuple(row)
            for row in conn.execute("SELECT task_ref, lane_id FROM worktree_lanes ORDER BY id LIMIT ?", (max_rows + 1,))
        ]
        return lanes, identities

    # Resolve the default layout lexically. The primary process's state
    # override and sibling Git configuration are outside this read authority.
    _check_deadline(deadline)
    state = resolve_state_layout(repo.root, environ={}).state_dir
    with _directory(state, deadline) as fd:
        version = _ledger_version(fd)
        wal_info = version.get(_DB_NAME + "-wal")
        if wal_info is None or wal_info[2] == 0:
            try:
                return _read_immutable_sibling(fd, state / _DB_NAME, version, read, deadline)
            except TimeoutError:
                raise
            except (OSError, ValueError, sqlite3.Error):
                _check_deadline(deadline)
                version = _ledger_version(fd)
        return _read_sibling_copy(fd, version, read, deadline)


def _start_sibling_reads(configured, cutoff, max_rows, deadline):
    """Start a bounded pool whose workers cannot block interpreter shutdown."""
    pending: SimpleQueue[tuple[_Repo, Future[tuple]]] = SimpleQueue()
    futures: dict[_Repo, Future[tuple]] = {repo: Future() for repo in configured}
    for job in futures.items():
        pending.put(job)

    def run():
        try:
            while time.monotonic() < deadline:
                try:
                    repo, future = pending.get_nowait()
                except Empty:
                    return
                if future.set_running_or_notify_cancel():
                    try:
                        result = _read_sibling_lanes(repo, cutoff, max_rows, deadline)
                    except BaseException as error:
                        future.set_exception(error)
                    else:
                        future.set_result(result)
        finally:
            _SIBLING_WORKER_SLOTS.release()

    for _ in range(min(_MAX_SIBLING_WORKERS, len(configured))):
        if not _SIBLING_WORKER_SLOTS.acquire(blocking=False):
            break
        try:
            threading.Thread(target=run, name="workbay-fleet-sibling", daemon=True).start()
        except BaseException:
            _SIBLING_WORKER_SLOTS.release()
            raise
    return futures


def _lane_key(row):
    return row.get("task_ref"), row.get("lane_id")


def _model(value):
    model = (_text(value) or "").lower()
    if model.startswith("gpt-"):
        family = model.rsplit("-", 1)[-1]
        return family if family in ("sol", "astra", "terra") else None
    if model.startswith("claude-"):
        family = model.removeprefix("claude-").partition("-")[0]
        return family if family in ("opus", "fable", "haiku") else None
    family = model.partition("-")[0]
    return family if family in _MODEL_FAMILIES else None


def _count(value):
    return value if type(value) is int and 0 <= value <= (1 << 63) - 1 else None


def _phase_seconds(linked_pass):
    phases = linked_pass.get("phases") or {}
    totals = phases.get("totals")
    if phases.get("state") != "fresh" or phases.get("quantity") != "exact" or not totals:
        return None
    values = totals.values()
    if any(type(value) not in (int, float) or not 0 <= value < math.inf for value in values):
        return None
    try:
        return math.fsum(values)
    except OverflowError:
        return None


def _plan_edges(plan, lane_ids):
    dependencies, conflicts = {}, {}
    for task in plan.get("tasks", ()):
        if task["graph_state"] != "available":
            continue
        ids = {node["id"]: lane_ids.get((task["task_ref"], node["lane_id"])) for node in task["nodes"]}
        if len(ids) != len(task["nodes"]):
            continue
        dependencies.update((key, []) for key in ids.values() if key is not None)
        conflicts.update((key, []) for key in ids.values() if key is not None)
        unresolved = set()
        for edge in task["edges"]:
            source, target = ids[edge["source"]], ids[edge["target"]]
            if target is None:
                continue
            if source is None:
                unresolved.add(target)
            else:
                dependencies[target].append(source)
        for target in unresolved:
            dependencies.pop(target, None)
        for edge in task["conflict_edges"]:
            left, right = ids[edge["source"]], ids[edge["target"]]
            if left is not None and right is not None:
                conflicts[left].append(right)
                conflicts[right].append(left)
    return dependencies, conflicts


def _project_lane(row, repo, lane_id, linked_pass, *, pass_ids):
    status = row["status"]
    landing_sha = _text(row.get("landing_commit_sha"))
    hold = _text(row.get("hold_reason"))
    if hold is None and _text(row.get("reclaim_fence")) is not None:
        hold = "reclaim_fence"
    stage = _STAGES.get(status)
    if landing_sha:
        stage = _LANDABLE_STAGES.get(status, stage)
    tokens = row.get("tokens") or {}
    result = dict(
        id=lane_id,
        project_id=repo.project_id,
        task_ref=row["task_ref"],
        lane_id=row["lane_id"],
        status=status,
        landing_commit_sha=landing_sha,
        hold_reason=hold,
        phase_seconds=_phase_seconds(linked_pass),
        tokens_total=_count(tokens.get("total_tokens")) if tokens.get("quantity") == "exact" else None,
    )
    if pass_ids is not None:
        result["pass_ids"] = pass_ids
        if pass_ids:
            result["pass_id"] = pass_ids[-1]
    if (family := _model(row.get("model"))) is not None:
        result["model_family"] = family
        if _MODEL_FAMILIES[family]:
            result["model"] = family
    effort = (_text(row.get("reasoning_effort")) or "").lower()
    if effort in ("low", "medium", "high", "xhigh", "max"):
        result["effort"] = effort
    if stage is not None:
        outcome = (linked_pass.get("outcome") or {}).get("outcome")
        health = _HEALTH_BY_STATUS.get(status, "unknown")
        if hold is not None:
            health = "held"
        elif health != "blocked" and (
            _text(linked_pass.get("status")) in _FAILED_PASS or _text(outcome) in _FAILED_PASS
        ):
            health = "degraded"
        result.update(stage=stage, health=health)
    return result


def _repo_group(repo, lanes, *, complete, used_ids, primary_passes=None, deadline=None):
    keys = Counter(map(_lane_key, _before_deadline(lanes, deadline)))
    latest = {}
    if primary_passes is not None:
        # Pass mtimes are the observation timestamps used by the pass display window.
        for row in primary_passes:
            key = _lane_key(row)
            old = latest.get(key, {})
            if (row.get("observed_at") or "") >= (old.get("observed_at") or ""):
                latest[key] = row
    scope = (repo.project_id,) if primary_passes is None else ()
    rows = []
    statuses, health = Counter(), Counter()
    for row in _before_deadline(lanes, deadline):
        key = _lane_key(row)
        candidate = _node_id("lane", *scope, *key)
        if keys[key] != 1 or candidate in used_ids:
            candidate += f":row-{row['id']}"
        lane_id = _unique_id(candidate, used_ids)
        pass_ids = row.get("pass_ids", []) if primary_passes is not None else None
        lane = _project_lane(row, repo, lane_id, latest.get(key, {}), pass_ids=pass_ids)
        rows.append(lane)
        if complete:
            statuses[lane["status"]] += 1
            # The legacy decoder still renders a hold when an unlanded row has no stage.
            health[lane.get("health", "held" if lane["hold_reason"] else "unknown")] += 1
    return dict(
        project_id=repo.project_id,
        name=repo.name,
        lanes=rows,
        active_count=statuses["active"] if complete else None,
        blocked_count=statuses["blocked"] if complete else None,
        held_count=health["held"] if complete and not health["unknown"] else None,
        disk_bytes=None,
    )


def _primary(root):
    return _Repo(root, _project_id_for_root(root), root.name or str(root))


def primary_group(root, *, lanes=(), passes=(), complete=False):
    return _repo_group(_primary(root), lanes, complete=complete, used_ids=set(), primary_passes=passes)


def _disk_bytes(vm, primary, sources, sibling_identities, *, primary_complete, siblings_complete, source_index):
    if vm.get("state") not in ("fresh", "partial") or vm.get("quantity") != "exact":
        return {}
    roots = {str(repo.root): repo.project_id for repo in sources}
    observations = []
    for row in vm["sandboxes"]:
        source = (row.get("repository_provenance") or {}).get("source")
        label = row.get("repository")
        producer_label = label if source in (None, "producer") and label != "unknown" else None
        observations.append((row, producer_label))
    inferred_labels = {label for _, label in observations if label and label not in roots}
    needs_primary_keys = any(not label for _, label in observations)
    labels = defaultdict(set)
    primary_keys = ()
    for repo, rows in sources.items():
        for label in (repo.root.name, repo.project_id):
            labels[label].add(repo.project_id)
        # A source's rows are assigned once. Index only paths the VM reported.
        if rows and repo not in source_index:
            paths = {path for row in rows if (path := _text(row.get("worktree_path"))) in inferred_labels}
            keys = set(map(_lane_key, rows)) if repo == primary and needs_primary_keys else ()
            source_index[repo] = paths, keys
        paths, keys = source_index.get(repo, ((), ()))
        for path in paths:
            labels[path].add(repo.project_id)
        if repo == primary:
            primary_keys = keys
    totals = {}
    seen = Counter(row["path"] for row in vm["sandboxes"])
    for row, producer_label in observations:
        project_id = roots.get(producer_label)
        if project_id is None:
            key = _lane_key(row)
            valid_key = all(isinstance(part, str) for part in key)
            sibling_matches = [
                project for project, identities in sibling_identities.items() if valid_key and key in identities
            ]
            if producer_label:
                matches = labels.get(producer_label, ())
            else:
                matches = (primary.project_id,) if valid_key and key in primary_keys else ()
            if not primary_complete or sibling_matches or not siblings_complete:
                # A partial sum would hide the ambiguous sandbox from a possible owner.
                if not primary_complete:
                    totals[primary.project_id] = None
                totals.update(dict.fromkeys(itertools.chain(matches, sibling_matches)))
                continue
            if len(matches) != 1:
                continue
            project_id = next(iter(matches))
        current = totals.get(project_id, 0)
        size = _count(row.get("bytes")) if row.get("bytes_state") == "known" and seen[row["path"]] == 1 else None
        totals[project_id] = _count(current + size) if current is not None and size is not None else None
    return totals


def collect_repo_groups(root, snapshot, *, cutoff, max_rows, deadline, publish):
    """Publish the primary and every completed sibling within the shared bound."""
    primary = _primary(root)
    source = snapshot["ledger"]
    group = snapshot["repos"][0]
    rows = group["lanes"]
    keys = Counter(map(_lane_key, rows))
    ids = {_lane_key(row): row["id"] for row in rows if keys[_lane_key(row)] == 1}
    dependencies, conflicts = _plan_edges(snapshot["plan"], ids)
    primary_projection = dict(
        group,
        lanes=[
            dict(row, depends_on=dependencies.get(row["id"]), conflict_edges=conflicts.get(row["id"])) for row in rows
        ],
    )
    publish(repos=[primary_projection])
    base_used_ids = {row["id"] for row in rows}
    base_used_ids.update(node["id"] for node in snapshot["nodes"])
    sources = {primary: source.get("worktree_roots", snapshot["lanes"])}
    source_index = {}
    configured: list[_Repo] = []
    pending: set[Future[tuple]] = set()
    projected: dict[_Repo, dict] = {}
    sibling_identities = {}
    siblings_complete = False

    def publish_groups():
        disk = _disk_bytes(
            snapshot["vm"],
            primary,
            sources,
            sibling_identities,
            primary_complete=bool(source.get("complete")),
            siblings_complete=siblings_complete,
            source_index=source_index,
        )
        sibling_groups = [projected[repo] for repo in configured if repo in projected]
        groups = {"repos": [dict(primary_projection, disk_bytes=disk.get(primary.project_id))]}
        if sibling_groups:
            groups["sibling_repos"] = [
                dict(group, disk_bytes=disk.get(group["project_id"])) for group in sibling_groups
            ]
        publish(**groups)

    try:
        configured, coverage_complete = _configured_repos(primary, deadline)
        sources.update(dict.fromkeys(configured, ()))
        # Leave time under the watchdog to publish the final disk attribution.
        remaining = max(0.0, deadline - time.monotonic())
        read_deadline = deadline - min(0.25, remaining / 4)
        futures = _start_sibling_reads(configured, cutoff, max_rows, read_deadline)
        pending = set(futures.values())
        repo_by_future = {future: repo for repo, future in futures.items()}
        timed_out = False
        while pending and time.monotonic() < read_deadline:
            done, pending = wait(
                pending, timeout=max(0.0, read_deadline - time.monotonic()), return_when=FIRST_COMPLETED
            )
            if not done:
                break
            for future, repo in repo_by_future.items():
                if future not in done:
                    continue
                try:
                    rows, identities = future.result()
                except (CancelledError, TimeoutError):
                    timed_out = True
                    continue
                except (OSError, ValueError, sqlite3.Error):
                    coverage_complete = False
                    continue
                _check_deadline(read_deadline)
                lanes = [
                    row
                    for row in _before_deadline(rows[:max_rows], read_deadline)
                    if all(isinstance(part, str) for part in _lane_key(row))
                ]
                display_complete = len(lanes) == len(rows)
                coverage_complete = coverage_complete and display_complete and len(identities) <= max_rows
                # Registry-assigned project IDs give each sibling a disjoint lane ID prefix.
                group = _repo_group(
                    repo, lanes, complete=display_complete, used_ids=base_used_ids.copy(), deadline=read_deadline
                )
                sibling_identities[repo.project_id] = set(_before_deadline(identities[:max_rows], read_deadline))
                sources[repo] = lanes
                projected[repo] = group
                publish_groups()
        if pending or timed_out:
            raise TimeoutError("repos_deadline")
        _check_deadline(deadline)
        siblings_complete = coverage_complete
    finally:
        for future in pending:
            future.cancel()
        publish_groups()
