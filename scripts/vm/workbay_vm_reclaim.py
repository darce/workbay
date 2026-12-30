#!/usr/bin/env python3
"""Release and reclaim owner-finished VM job directories using local facts only.

Scan is read-only. Apply archives bounded evidence before deleting released jobs.
Unmarked WorkBay scratch must pass age, activity, dependency and custody checks.
An opt-in unit lease may mark a release after verified termination and grace.
Producers use allocate; owners mark legacy dirs with allocate --adopt.
Custody gate: a lane job whose own source repo holds a commit is never released,
lease-marked or reclaimed until CUSTODY.json names a bundle or repo outside every
job dir in which `git cat-file -e <sha>^{commit}` succeeds; otherwise it holds.
"""

from __future__ import annotations

import argparse
import ast
import errno
import fcntl
import hashlib
import inspect
import io
import json
import os
import pwd
import re
import secrets
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import zlib
from collections import Counter, deque
from contextlib import ExitStack, closing
from fnmatch import fnmatchcase
from itertools import chain
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

JOB_NAME = re.compile(r"workbay-.+-[0-9]{8}\Z")
IDLE_SECONDS = 21_600
DEFAULT_UNMARKED_STALE_HOURS = 48
DEFAULT_CODEMAP_CACHE_IDLE_SECONDS = 48 * 3600
DEFAULT_CODEMAP_CACHE_MAX_FILES = 20
CODEMAP_ORPHAN_MAX_PROJECT_ROWS = 64
CODEMAP_EPHEMERAL_DB = re.compile(
    r"(?:tmp|lane|fix|wb)-.+\.db"
    r"|home-[A-Za-z0-9._]+-(?:workbay-(?:sandbox|wave[A-Za-z0-9._-]*|g[0-9][A-Za-z0-9._-]*"
    r"|durable[A-Za-z0-9._-]*|urgent[A-Za-z0-9._-]*|train[A-Za-z0-9._-]*)|tmp)-.+\.db"
    r"|workbay-[A-Za-z0-9._-]+-(?:202[0-9]{5}|[0-9]{8}|retry|witness|adj|wave|durable|urgent|train)[A-Za-z0-9._-]*\.db"
    r"|(?:acx-(?:train|uxfir|admrev|assembled|boot|role|upgrade)|feature|vmci|w[0-9]+[a-z]?|v02w[0-9]+[a-z]?)-.+\.db"
)
CODEMAP_STAGE = re.compile(r"(?P<outer>.+\.db\.stage\.[A-Za-z0-9]+)(?:\.stage\.[A-Za-z0-9]+)*")
CODEMAP_COMPANION = re.compile(r"(?:-wal|-shm|-journal|\.lock)\Z")
CODEMAP_DB_SUFFIXES = ("", "-wal", "-shm", "-journal")
DEFAULT_FREE_BYTES = 24 * 1024**3
DEFAULT_FREE_PCT = 15
IDLE_VM_NAME = re.compile(r"(?:workbay-[A-Za-z0-9._-]+-202[A-Za-z0-9._-]*|acx-train-[A-Za-z0-9._-]+)\Z")
IDLE_GATE_NAME = re.compile(r"[A-Za-z0-9._-]+-gate-[A-Za-z0-9._-]+\Z")
VENV_PREFIX = ".venv-lane-"
SANDBOX_BASE_PREFIX = ".workbay-sandbox-base-"
SANDBOX_BASE_SIDECAR = re.compile(r"\.workbay-sandbox-base-([A-Za-z0-9-]+-[0-9a-f]{8})(?:\.tmp\..*)?\Z")
ANALYSIS_TOMBSTONE = re.compile(r"\.reclaiming-[A-Za-z0-9-]+-[0-9a-f]{8}-[0-9]+-[0-9a-f]{16}\Z")
# remote_agent.sh renames a lane cache .venv-lane-<key> to this rollback-only
# staging name before its post-rename reference recheck. It is never a deletion
# tombstone: recover() never deletes it, the census still reads it as a venv, and
# crash recovery only renames it back (recover_cache_recheck_orphans). The key
# is the producer's lane key, exactly as SANDBOX_BASE_SIDECAR and
# ANALYSIS_TOMBSTONE require; any other shape fails closed (never renamed).
CACHE_RECHECK_PREFIX = ".cache-recheck-"
CACHE_RECHECK_TOMBSTONE = re.compile(r"\.cache-recheck-(?P<key>[A-Za-z0-9-]+-[0-9a-f]{8})-(?P<nonce>[0-9a-f]{16,64})\Z")
# remote_agent.sh promotes a .cache-recheck-<key>-<nonce> staging dir to this
# delete tombstone only after its post-rename recheck passed, then rmtree()s it
# without a pending intent. recover_venv_reclaiming_tombstones finishes one a
# crash left behind; it is never rolled back to the live name.
VENV_RECLAIMING_TOMBSTONE = re.compile(
    r"\.reclaiming-venv-lane-(?P<key>[A-Za-z0-9-]+-[0-9a-f]{8})-(?P<nonce>[0-9a-f]{16,64})\Z")
CACHE_KEY_LOCKS = (".reap.lock", ".reap-sweep.lock", ".lane-lock-{key}", ".queue-publication.lock",
                   ".lane-lease-{key}.lock")
# last-run.json keeps a bounded sample of cache recovery rollbacks and holds.
CACHE_RECHECK_REPORT_CAP = 32
# *_held rows alarm in status; *_busy rows are routine lock contention with a
# live owner and are reported without an alarm.
CACHE_RECHECK_REPORT_KEYS = ("cache_recheck_rolled_back", "cache_recheck_held", "venv_tombstones_held",
                             "cache_recheck_busy", "venv_tombstones_busy")
IDLE_HOST_CATEGORIES = {"wbfix-": "host_wbfix", "wbscratch-": "host_wbscratch"}
EXCLUDED = {"workbay-sandbox", "workbay-control-reviews"}
FILE_CAP = 2 * 1024 * 1024
# du walks a whole job tree and is slowest exactly when IO is contended.
MEASURE_TIMEOUT_SECONDS = 300
# One pass spends at most three full du timeouts measuring; later entries are
# reclaimed unmeasured, so a starved du cannot hold apply.lock past the timer.
PASS_MEASURE_BUDGET_SECONDS = 900
# The doctor kills status at 60 s: df, the scan and every du share 30 s. The scan
# checks the deadline before each entry and caps each systemctl call at what is
# left of it. The dependency census also checks it between bounded local probes.
STATUS_MEASURE_TIMEOUT_SECONDS = 20
STATUS_MEASURE_BUDGET_SECONDS = 30
# The base probe cap covers up to 64 lane venvs, then scales proportionally
# with live and staged venv names directly under the sandbox root. Exhausting
# either the probe cap or the 60 s timeout (status uses its scan deadline) holds reclamation.
CENSUS_TIMEOUT_SECONDS = 60
CENSUS_MAX_PROBES = 131072
CENSUS_VENVS_PER_CAP = 64
CENSUS_MAX_LINKS = 40
SOURCE_PATHS = ("repo", "source", "src")
# Native producers: lane kits use sibling repo/venv; remote_gate and the
# handoff Makefile use .venv-handoff; root Makefile uses .venv-overlay-eval.
RUNTIME_PATHS = ("venv", ".venv", ".venv-handoff", ".venv-overlay-eval", "node_modules")
WORKSPACE_CONTAINERS = ("apps", "packages")
# setuptools' finder module; its .pth is read like every other .pth.
EDITABLE_FINDER = re.compile(r"__editable__.*finder.*\.py\Z")
DEPENDENCY_ERROR_SAMPLE_CAP = 10
DEPENDENCY_ERROR_TEXT_CAP = 1024
# Three consecutive failures over at least two passes rule out a transient race;
# after that an undeletable tombstone is retried at most once per six hours. It
# stays in recover_failed meanwhile, so the alarm and exit 3 persist.
RECOVER_RETRY_FAILURES = 3
RECOVER_BACKOFF_SECONDS = 6 * 3600
# A pass killed mid archive_evidence (TimeoutStartSec=50min in both units) leaves
# its mkstemp temp behind; the next pass sweeps exactly that shape once it is older.
EVIDENCE_TEMP = re.compile(r"\.workbay-.+-[0-9]{8}-[a-z0-9_]{8}\.tgz\Z")
EVIDENCE_TEMP_STALE_SECONDS = 50 * 60
UNIT_QUERY_TIMEOUT_SECONDS = 10
# Lane-kit producer files: their presence makes the job's source repo commits
# candidates whose only copy may be this VM dir (custody gate, P1).
CUSTODY_MARKERS = ("LANE.json", "CUSTODY.json", "out/candidate.json", "out/receipt.json")
IDLE_RETENTION_MARKERS = {"RETENTION.json", "RELEASE.json", ".workbay-lane-sandbox"}
GIT_LOOSE_OBJECT_NAME = re.compile(r"[0-9a-f]{38}|[0-9a-f]{40}|[0-9a-f]{62}|[0-9a-f]{64}")
GIT_LOOSE_OBJECT_HEADER = re.compile(rb"(?:blob|tree|commit|tag) [0-9]+\x00")
CUSTODY_GIT_TIMEOUT_SECONDS = 120
# Digest-bound bundle verifications (location identity, sha256, commits) within this
# process; apply rechecks reuse them. A directory store has no digest: it is fetched
# afresh on every check, the final pre-rename recheck included (REF-09, CON-11).
_CUSTODY_VERIFIED = set()
# Repository variables that would redirect a custody probe away from the git dir it names.
CUSTODY_GIT_ENV_DROP = ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_OBJECT_DIRECTORY",
                        "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_INDEX_FILE", "GIT_NAMESPACE")
# A partial (promisor) clone reads missing objects from its remote, usually the job repo.
CUSTODY_PARTIAL_CONFIG = r"^(extensions\.partialclone|remote\..*\.(promisor|partialclonefilter))$"
# Keys of every counts object (scan, status, last-run). A status scan that reaches
# its deadline also counts "unclassified" (never reclaimable), present only when
# nonzero; apply scans without a deadline and never writes it.
VERDICTS = (
    "skip_not_a_dir",
    "hold_unmarked",
    "hold_unit_active",
    "hold_locked",
    "hold_cwd",
    "hold_lender",
    "hold_not_released",
    "reclaimable",
)


class ScanDeadline(Exception):
    """The status deadline left no time for a unit query or cut one short."""


class Refusal(Exception):
    def __init__(self, kind, message):
        super().__init__(message)
        self.kind = kind


class ForeignOwner(Refusal):
    def __init__(self, path, uid):
        super().__init__("recover_blocked_foreign_owner", str(path))
        self.diagnostic = {"path": str(path), "owner_uid": uid}


class ResourcePermissionError(PermissionError):
    """Permission denial at a resource operation, never a custody/state write."""

    def __init__(self, stage, error):
        super().__init__(*error.args)
        if error.filename is not None:
            self.filename = error.filename
        if error.filename2 is not None:
            self.filename2 = error.filename2
        self.stage = stage


class LaneReleaseSyncError(OSError):
    """The release directory could not be synced after a record was unlinked."""


def resource_operation(stage, function, *args, **kwargs):
    try:
        return function(*args, **kwargs)
    except PermissionError as exc:
        raise ResourcePermissionError(stage, exc) from exc


def utc_now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def run(command, timeout=30):
    return subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=False)


def state_root():
    return Path.home() / ".local/state/workbay/vm-reclaim"


def fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_json(path, data):
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(data, stream, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        fsync_dir(path.parent)
    finally:
        if os.path.lexists(temporary):
            os.unlink(temporary)


def read_regular(path):
    """Read a bounded regular file without following its final symlink."""
    return read_regular_snapshot(path)[0]


def read_regular_snapshot(path, *, dir_fd=None):
    """Return the bytes and revision of the same open regular file."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > FILE_CAP:
            raise ValueError("not a regular file of at most 2 MB")
        data = stream.read(FILE_CAP + 1)
        if len(data) > FILE_CAP:
            raise ValueError("file exceeds 2 MB")
        return data, info


def open_bundle_candidate(path, *, dir_fd=None):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    return os.fdopen(fd, "rb", buffering=0)


def git_bundle_header(stream):
    """VM custody and idle reclaim recognize the same regular bundle files."""
    return (stat.S_ISREG(os.fstat(stream.fileno()).st_mode)
            and stream.read(32).startswith((b"# v2 git bundle\n", b"# v3 git bundle\n")))


def same_file_revision(left, right):
    return (os.path.samestat(left, right) and left.st_mtime_ns == right.st_mtime_ns
            and left.st_ctime_ns == right.st_ctime_ns)


def git_loose_object_header(name, entry, dir_fd):
    with open_bundle_candidate(name, dir_fd=dir_fd) as stream:
        opened = os.fstat(stream.fileno())
        if not stat.S_ISREG(opened.st_mode) or not same_file_revision(entry, opened):
            raise Refusal("hold", "directory_changed")
        try:
            header = zlib.decompressobj().decompress(stream.read(64), 32)
        except zlib.error:
            return False
    return GIT_LOOSE_OBJECT_HEADER.match(header) is not None


def git_store_markers(directory):
    return os.path.lexists(directory / "HEAD") and os.path.lexists(directory / "objects")


def path_constants(tree):
    """Absolute string constants of parsed consumer code, which is never run."""
    return [node.value for node in ast.walk(tree)
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value.startswith("/")]


def imported_modules(tree):
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            yield node.module


def manifest(path):
    value = json.loads(read_regular(path))
    if not isinstance(value, dict) or not isinstance(value.get("owner"), str) or not value["owner"].strip():
        raise ValueError("manifest needs a nonempty owner string")
    return value


LEASE_DEFAULT_GRACE = {"lane": 21600, "gate": 21600, "qa": 21600, "scratch": 3600}


def allocate(directory, owner, retention_class, task_ref=None, note=None, adopt=False,
             release_on_unit_exit=False, grace_seconds=None):
    if release_on_unit_exit:
        if retention_class not in LEASE_DEFAULT_GRACE:
            raise Refusal("lease_class_refused", "unit leases require lane, gate, qa or scratch retention")
        grace_seconds = LEASE_DEFAULT_GRACE[retention_class] if grace_seconds is None else grace_seconds
        if type(grace_seconds) is not int or not 600 <= grace_seconds <= 604800:
            raise Refusal("lease_grace_invalid", "grace_seconds must be between 600 and 604800")
    elif grace_seconds is not None:
        raise Refusal("lease_required", "--grace-seconds requires --release-on-unit-exit")
    directory = Path(os.path.abspath(os.path.expanduser(directory)))
    if directory.name in EXCLUDED or not JOB_NAME.fullmatch(directory.name):
        raise Refusal("bad_name", "allocate target must have a VM job basename")
    if not owner.strip():
        raise Refusal("owner_missing", "owner must not be empty")
    try:
        parent_fd = os.open(directory.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError as exc:
        raise Refusal("bad_parent", "parent must be an existing real directory") from exc
    try:
        # Serialize allocators without adding a lock file to legacy directories.
        fcntl.flock(parent_fd, fcntl.LOCK_EX)
        if adopt:
            try:
                mode = directory.lstat().st_mode
            except OSError as exc:
                raise Refusal("not_a_dir", "adopt target must be an existing real directory") from exc
            if not stat.S_ISDIR(mode):
                raise Refusal("not_a_dir", "adopt target must be an existing real directory")
            if os.path.lexists(directory / "RETENTION.json"):
                raise Refusal("already_marked", "existing RETENTION.json wins")
        else:
            try:
                os.mkdir(directory, 0o755)
            except FileExistsError as exc:
                raise Refusal("exists", "allocate target already exists") from exc
        data = dict(
            schema=1,
            owner=owner,
            retention_class=retention_class,
            task_ref=task_ref,
            note=note,
            created_at=utc_now(),
            host=socket.gethostname(),
            adopted=adopt,
        )
        if release_on_unit_exit:
            data["lease"] = {"unit": directory.name, "grace_seconds": grace_seconds, "token": secrets.token_hex(32)}
        # A crash between mkdir and publication leaves an empty unmarked dir;
        # scan safely holds it as hold_unmarked.
        try:
            atomic_json(directory / "RETENTION.json", data)
        except Exception as exc:
            if not adopt:
                try:
                    directory.rmdir()  # Only remove our new directory if still empty.
                except OSError:
                    pass
            raise Refusal("retention_write_failed", str(exc)) from exc
    finally:
        os.close(parent_fd)
    return {"outcome": "adopted" if adopt else "allocated", "basename": directory.name, "path": str(directory), **data}


def release(directory, owner, reason, evidence_copied_to=None):
    directory = Path(directory).expanduser().absolute()
    if not stat.S_ISDIR(directory.lstat().st_mode):
        raise Refusal("not_a_dir", "release target must be a real directory")
    try:
        retention = manifest(directory / "RETENTION.json")
    except FileNotFoundError as exc:
        raise Refusal("retention_missing", "RETENTION.json is required") from exc
    except (OSError, ValueError) as exc:
        raise Refusal("retention_invalid", str(exc)) from exc
    if "no_reap" in retention and not isinstance(retention["no_reap"], bool):
        raise Refusal("retention_invalid", "no_reap must be boolean")
    if retention.get("no_reap") is True:
        raise Refusal("retention_pinned", "RETENTION.json pins this directory")
    if retention["owner"] != owner:
        raise Refusal("owner_mismatch", "--owner differs from RETENTION.json owner")
    if not reason.strip():
        raise Refusal("reason_missing", "release reason must not be empty")
    custody = custody_status(directory, directory.parent, retention)
    if custody["state"] not in {"verified", "not_required"}:
        raise Refusal(custody["reason"], json.dumps(custody, sort_keys=True))
    data = dict(
        schema=1,
        owner=owner,
        reason=reason,
        released_at=utc_now(),
        evidence_copied_to=evidence_copied_to,
        host=socket.gethostname(),
    )
    atomic_json(directory / "RELEASE.json", data)
    return {"outcome": "released", "basename": directory.name, **data}


def inside(path, directory):
    return path == directory or directory in path.parents


def lock_contended(exc):
    """A busy lock means a live owner holds it: routine, never an alarm."""
    return isinstance(exc, Refusal) and not isinstance(exc, ForeignOwner) and str(exc) == "lock_busy"


def observed_lock_busy(info):
    """Observe flock holders through procfs without acquiring a job lock."""
    for line in Path("/proc/locks").read_text(encoding="utf-8").splitlines():
        fields = line.split()
        # Waiting lock requests are not holders.
        if len(fields) < 6 or fields[1] != "FLOCK":
            continue
        major, minor, inode = fields[5].split(":")
        if (int(major, 16), int(minor, 16), int(inode)) == (os.major(info.st_dev), os.minor(info.st_dev), info.st_ino):
            return True
    return False


def terminal_unit_state(directory, deadline=None):
    """Only manager-verified terminal states authorize a lease observation."""
    def unit_query(*arguments):
        # Only status passes a deadline: each call gets at most what is left of it.
        timeout = UNIT_QUERY_TIMEOUT_SECONDS
        if deadline is not None:
            timeout = min(timeout, deadline - time.monotonic())
            if timeout <= 0:
                raise ScanDeadline
        try:
            return run(["systemctl", "--user", *arguments, directory.name], timeout=timeout)
        except subprocess.TimeoutExpired:
            if timeout < UNIT_QUERY_TIMEOUT_SECONDS:
                raise ScanDeadline from None
            raise

    result = unit_query("is-active")
    unit_state = result.stdout.strip()
    if result.returncode == 0:
        return None
    if result.returncode == 3:
        if unit_state not in {"inactive", "failed"}:
            return None
        return unit_state
    else:
        # --collect removes finished transient units. Verify absence with a
        # successful manager query; an unavailable bus still denies.
        shown = unit_query("show", "-p", "LoadState", "-p", "ActiveState")
        lines = shown.stdout.splitlines()
        properties = dict(line.split("=", 1) for line in lines)
        if (
            shown.returncode != 0
            or len(lines) != 2
            or properties.get("LoadState") != "not-found"
            or properties.get("ActiveState") not in {"inactive", ""}
        ):
            return None
        return "not-found"


def activity(directory, read_only=False, deadline=None):
    """Return the first unit, lock or procfs hold, in the required order."""
    try:
        if terminal_unit_state(directory, deadline) is None:
            return "hold_unit_active", "unit_active_or_unknown"
    except ScanDeadline:
        return "unclassified", "scan_deadline"
    except (OSError, subprocess.TimeoutExpired, ValueError):
        return "hold_unit_active", "unit_check_failed"
    try:
        fd = os.open(directory / "job.lock", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        pass
    except OSError:
        return "hold_locked", "lock_unreadable"
    else:
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                return "hold_locked", "lock_not_regular"
            if read_only:
                try:
                    if observed_lock_busy(os.fstat(fd)):
                        return "hold_locked", "lock_busy"
                except (OSError, ValueError):
                    return "hold_locked", "lock_unreadable"
            else:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    return "hold_locked", "lock_busy"
        finally:
            os.close(fd)
    try:
        processes = list(Path("/proc").iterdir())
    except OSError:
        return "hold_cwd", "proc_unreadable"
    for process in processes:
        if not process.name.isdigit():
            continue
        try:
            cwd = (process / "cwd").resolve(strict=True)
        except (OSError, RuntimeError):
            continue
        if inside(cwd, directory):
            return "hold_cwd", "process_cwd_inside"
    return None


class DependencyError(ValueError):
    """Bounded diagnostic only: never include exception messages or file bytes."""

    def __init__(self, diagnostic, census=None):
        super().__init__("dependency census unknown")
        self.diagnostic = diagnostic
        self.exhaustion = census.exhaustion() if census else None


class CensusLimit(ValueError):
    """No complete observation can be made within the census budget."""


class DependencyCensus:
    """Bounded local observations; errors deliberately escape to the hold path."""

    def __init__(self, deadline: float | None = None, sandbox_root=None):
        self.sandbox_root = Path(sandbox_root).expanduser().absolute() if sandbox_root is not None else None
        self.deadline = None
        self.scan_deadline = deadline
        self.probes = 0
        self.probe_cap = CENSUS_MAX_PROBES
        self.consumer_path = self.probe_path = Path("/")
        self.phase = "census"
        self.observations = None
        self.incomplete = None
        self.started = self.finished = None
        self.cap_hit = None
        self.walks = {}
        self.enumerations = {}
        # Per-generation facts, like walks and enumerations: the lstat mode and
        # link text of each resolved component, and each enumerated entry's
        # d_type. Absence and errors are never remembered.
        self.components = {}
        self.entry_types = {}
        self.excluded_opaque = []
        self.ended_processes = 0
        self.resolved_absent = False

    def start(self):
        self.started = time.monotonic()
        self.deadline = (self.scan_deadline if self.scan_deadline is not None
                         else self.started + CENSUS_TIMEOUT_SECONDS)

    def exhaustion(self):
        if self.cap_hit is None:
            return None
        finished = self.finished if self.finished is not None else time.monotonic()
        return {"probes": self.probes, "elapsed_seconds": round(max(0, finished - self.started), 6),
                "cap_hit": self.cap_hit, "probe_cap": self.probe_cap}

    def locate(self, path, phase):
        self.probe_path, self.phase = path, phase

    def diagnostic(self, error):
        return {key: str(value)[:DEPENDENCY_ERROR_TEXT_CAP] for key, value in {
            "consumer_path": self.consumer_path,
            "probe_path": self.probe_path,
            "phase": self.phase,
            "error_type": type(error).__name__,
        }.items()}

    def check(self) -> None:
        now = time.monotonic()
        if self.scan_deadline is not None and now >= self.scan_deadline:
            self.cap_hit = "scan_deadline"
            raise ScanDeadline
        self.probes += 1
        if self.probes > self.probe_cap:
            self.cap_hit = "probes"
        elif now >= self.deadline:
            self.cap_hit = "time"
        if self.cap_hit:
            raise CensusLimit("dependency census limit exhausted")

    def resolve(self, path: Path, absent=False) -> tuple[Path, set[Path]]:
        """Strict component resolution with a hop cap, including intermediate edges.

        Never enumerate link targets. Remember each component actually visited,
        including real directories before '..': removing one breaks the literal
        consumer path even when its final target is outside the provider. Expand
        symlinks before processing '..'; lexical normalization changes that order.

        With absent, a missing component is observed absence, not UNKNOWN: site
        skips such an entry. The lexical rest still names where the reference
        points, so an absent path inside a released tree still holds it.
        resolved_absent records whether this call observed that absence (True)
        or returned a target every component of which existed (False).

        Shared parents (the sandbox root, HOME, /usr) are observed once per
        generation: a remembered existing component replays its mode and link
        text, still records its edge and still counts toward the link cap, but
        costs no new probe. The requested path itself is always observed
        afresh, and absence or an error is never remembered: either is
        re-observed, so a missing or opaque component can never turn into a
        remembered directory.
        """
        self.resolved_absent = False
        requested = path.absolute()
        pending = deque(requested.parts[1:])
        # This Linux reclaimer has one filesystem namespace: // and / agree.
        current = Path("/")
        traversed = set()
        links = 0
        while pending:
            part = pending.popleft()
            self.locate(current / part, "resolve_component")
            if part in ("..", "."):
                self.check()
                if part == "..":
                    current = current.parent
                continue
            candidate = current / part
            component = None if candidate == requested else self.components.get(candidate)
            if component is None:
                self.check()
                try:
                    info = candidate.lstat()
                except (FileNotFoundError, NotADirectoryError):
                    if not absent:
                        raise
                    self.resolved_absent = True
                    return Path(os.path.normpath(candidate.joinpath(*pending))), traversed
                component = self.components[candidate] = info.st_mode, None
            mode, link = component
            if stat.S_ISLNK(mode):
                traversed.add(candidate)
                links += 1
                if links > CENSUS_MAX_LINKS:
                    raise ValueError("dependency symlink cycle or excessive chain")
                if link is None:
                    self.check()
                    link = os.readlink(candidate)
                    self.components[candidate] = mode, link
                target = Path(link)
                if target.is_absolute():
                    current = Path("/")
                    pending.extendleft(reversed(target.parts[1:]))
                else:
                    pending.extendleft(reversed(target.parts))
            else:
                if pending and not stat.S_ISDIR(mode):
                    raise ValueError("dependency path crosses a non-directory")
                traversed.add(candidate)
                current = candidate
        return current, traversed

    def directory(self, path: Path, targets: set[Path], *, absent_link=False) -> Path | None:
        """Resolve one fixed slot, recording links, and require a readable directory.

        Resolution permits the caller's next *named slot*, never enumeration of
        a foreign tree. Missing optional slots and dangling runtime links are
        absent; opaque links, wrong types and denied opens remain UNKNOWN.
        Git metadata and source slots keep strict link resolution.
        """
        self.locate(path, "directory_slot")
        self.check()
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        if stat.S_ISLNK(info.st_mode):
            target, traversed = self.resolve(path, absent=absent_link)
            targets.update(traversed)
            targets.add(target)
            path = target
            self.check()
            try:
                info = path.lstat()
            except FileNotFoundError:
                if not absent_link:
                    raise
                # Absence still observes the lexical target and every link edge.
                return None
        self.locate(path, "directory_slot")
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("dependency slot is not a directory")
        self.check()
        self.locate(path, "open_directory")
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NONBLOCK)
        os.close(fd)
        return path

    def alternates(self, repo: Path, targets: set[Path]) -> None:
        self.walk("alternates", repo, targets)

    def walk(self, kind, directory, targets):
        """Reuse a resolved walk's facts, including partial facts and errors.

        Link edges belong to each caller's directory() observation. These facts
        belong to the real directory and are replayed for every consumer alias.
        A fresh DependencyCensus under the locks always starts a new generation.
        """
        self.check()
        key = kind, directory
        if key not in self.walks:
            observed, error, result = set(), None, None
            try:
                result = getattr(self, "_" + kind)(directory, observed)
            except (CensusLimit, ScanDeadline):
                targets.update(observed)
                raise
            except (OSError, ValueError, RuntimeError) as exc:
                error = exc, self.probe_path, self.phase
            self.walks[key] = frozenset(observed), error, result
        observed, error, result = self.walks[key]
        targets.update(observed)
        if error:
            exc, self.probe_path, self.phase = error
            raise exc
        return result

    def git_reference(self, path, targets, *, gitfile=False, base=None):
        """Read one bounded Git path and preserve its literal traversal edges.

        Gitfile paths are relative to the file's directory; commondir paths are
        relative to the worktree gitdir. Neither permits inferred absence.
        """
        self.locate(path, "read_gitfile" if gitfile else "read_commondir")
        self.check()
        value = read_regular(path).decode("utf-8").rstrip("\r\n")
        if gitfile:
            if not value.startswith("gitdir: "):
                raise ValueError("invalid Git gitdir reference")
            value = value[len("gitdir: "):]
        if not value or any(char in value for char in "\x00\r\n"):
            raise ValueError("invalid Git directory reference")
        target = Path(value)
        if not target.is_absolute():
            target = (path.parent if base is None else base) / target
        resolved, traversed = self.resolve(target)
        targets.update(traversed)
        targets.add(resolved)
        directory = self.directory(resolved, targets)
        if directory is None:
            raise ValueError("Git directory reference disappeared")
        return directory

    def git_objects(self, repo, targets):
        """Observe .git, optional commondir, then the one named objects slot.

        Resolving metadata never grants permission to enumerate a foreign tree.
        All reads and component/link traversals share the census's existing caps.
        """
        metadata = repo / ".git"
        self.locate(metadata, "git_metadata_slot")
        self.check()
        try:
            info = metadata.lstat()
        except FileNotFoundError:
            return None
        if stat.S_ISLNK(info.st_mode):
            metadata, traversed = self.resolve(metadata)
            targets.update(traversed)
            targets.add(metadata)
            self.check()
            info = metadata.lstat()
        gitfile = stat.S_ISREG(info.st_mode)
        # A symlinked gitfile still interprets its text relative to repo/.git,
        # as native Git does, rather than relative to the symlink destination.
        gitdir = (self.git_reference(metadata, targets, gitfile=True, base=repo) if gitfile
                  else self.directory(metadata, targets))
        if gitdir is None:
            raise ValueError("Git metadata disappeared")
        common = gitdir / "commondir"
        self.locate(common, "commondir_slot")
        self.check()
        try:
            common.lstat()
        except FileNotFoundError:
            has_common = False
        else:
            has_common = True
            gitdir = self.git_reference(common, targets)
            # Git uses one commondir indirection. A nested reference is not an
            # invitation to follow a chain and miss the actual objects slot;
            # ambiguous chains and cycles remain UNKNOWN.
            nested = gitdir / "commondir"
            self.locate(nested, "commondir_slot")
            self.check()
            try:
                nested.lstat()
            except FileNotFoundError:
                pass
            else:
                raise ValueError("nested Git common directory or cycle")
        objects = self.directory(gitdir / "objects", targets)
        if objects is None and (gitfile or has_common):
            raise ValueError("referenced Git objects directory missing")
        return objects

    def _alternates(self, repo, targets):
        objects = self.git_objects(repo, targets)
        if objects is None:
            return
        # Git alternate stores can themselves borrow from other stores. Follow
        # only their info/alternates slot, with the same global time/probe cap.
        # An explicit stack avoids recursion; active vs completed distinguishes
        # cycles (UNKNOWN) from a shared store reached along multiple edges.
        pending = [(objects, False)]
        active, completed = set(), set()
        while pending:
            self.check()
            store, leaving = pending.pop()
            if leaving:
                active.remove(store)
                completed.add(store)
                continue
            if store in active:
                raise ValueError("dependency alternate cycle")
            if store in completed:
                continue
            active.add(store)
            pending.append((store, True))
            pending.extend((target, False) for target in self.object_alternates(store, targets))

    def object_alternates(self, objects: Path, targets: set[Path]) -> list[Path]:
        return self.walk("object_alternates", objects, targets)

    def _object_alternates(self, objects, targets):
        info = self.directory(objects / "info", targets)
        if info is None:
            return []
        alternate = info / "alternates"
        self.locate(alternate, "alternates_slot")
        self.check()
        try:
            alternate.lstat()
        except FileNotFoundError:
            return []
        # Bounded regular reads also refuse FIFO, symlink, oversized and invalid
        # UTF-8 inputs rather than silently treating them as no dependencies.
        self.check()
        self.locate(alternate, "read_alternates")
        lines = read_regular(alternate).decode("utf-8").splitlines()
        stores = []
        for line in lines:
            self.check()
            if not line:
                continue
            if "\x00" in line or line.startswith('"'):
                raise ValueError("ambiguous Git alternate")
            target = Path(line)
            if not target.is_absolute():
                # info may resolve elsewhere; Git's base remains objects.
                target = objects / target
            resolved, traversed = self.resolve(target)
            targets.update(traversed)
            targets.add(resolved)
            store = self.directory(resolved, targets)
            if store is None:
                raise ValueError("dependency alternate disappeared")
            stores.append(store)
        return stores


    def children(self, parent):
        """Enumerate only an explicitly authorized namespace/container, with caps."""
        self.locate(parent, "enumerate_container")
        self.check()
        if parent in self.enumerations:
            yield from self.enumerations[parent]
            return
        children = []
        with os.scandir(parent) as entries:
            while True:
                self.locate(parent, "enumerate_container")
                self.check()
                entry = next(entries, None)
                if entry is None:
                    break
                child = parent / entry.name
                self.entry_types[child] = self.readdir_type(entry)
                children.append(child)
                yield child
        self.enumerations[parent] = tuple(children)

    @staticmethod
    def readdir_type(entry):
        """The type readdir reported for one entry, never following it; 0 when unknown."""
        try:
            if entry.is_symlink():
                return stat.S_IFLNK
            if entry.is_dir(follow_symlinks=False):
                return stat.S_IFDIR
            if entry.is_file(follow_symlinks=False):
                return stat.S_IFREG
        except OSError:
            pass
        return 0

    def entry_mode(self, child):
        """File type of one enumerated entry: its d_type, else one lstat.

        As Path.is_symlink() did, an entry that vanished or cannot be observed
        has no type (0): classification then takes the strict path, so a
        reference or metadata slot is still read, and still fails closed.
        """
        mode = self.entry_types.get(child)
        if mode:
            return mode
        try:
            return child.lstat().st_mode
        except OSError:
            return 0

    def distribution(self, metadata, mode, targets):
        """Observe one .dist-info's optional direct_url.json slot.

        A real directory (per d_type) is opened O_NOFOLLOW|O_DIRECTORY and only
        its one named slot is checked relative to that descriptor: one probe,
        not a component resolution. A directory renamed or retyped since readdir
        fails that open and stays UNKNOWN. A link or untyped entry keeps strict
        directory() resolution, recording every edge.
        """
        if stat.S_ISDIR(mode):
            self.locate(metadata, "open_distribution")
            self.check()
            try:
                fd = os.open(metadata, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NONBLOCK)
            except FileNotFoundError:
                raise ValueError("metadata disappeared") from None
            try:
                os.stat("direct_url.json", dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError:
                return
            finally:
                os.close(fd)
            self.reference(metadata / "direct_url.json", targets)
            return
        directory = self.directory(metadata, targets)
        if directory is None:
            raise ValueError("metadata disappeared")
        reference = directory / "direct_url.json"
        self.check()
        try:
            reference.lstat()
        except FileNotFoundError:
            return
        self.reference(reference, targets)

    def reference(self, path, targets):
        try:
            self.read_reference(path, targets)
        except (KeyError, TypeError, SyntaxError) as exc:
            raise ValueError("invalid installed source reference") from exc

    def read_reference(self, path, targets):
        self.locate(path, "read_installed_source")
        self.check()
        data = read_regular(path)
        self.check()
        # Dispatch by file type, never by name: setuptools also names a plain
        # path-only .pth __editable__.<name>-<version>.pth.
        if path.name == "direct_url.json":
            url = urlsplit(json.loads(data.decode("utf-8"))["url"])
            if url.scheme != "file":
                return
            if url.netloc not in {"", "localhost"} or not url.path.startswith("/"):
                raise ValueError("unsupported installed source URL")
            values = [unquote(url.path)]
        elif path.suffix == ".pth":
            values = self.site_lines(path, data)
        elif path.suffix == ".py":
            values = path_constants(ast.parse(data.decode("utf-8")))
        else:
            # .egg-link: the project path, then its setup path.
            values = [line.strip() for line in data.decode("utf-8").splitlines() if line.strip()]
        for value in values:
            self.check()
            target = Path(value)
            if not target.is_absolute():
                target = path.parent / target
            resolved, traversed = self.resolve(target, absent=True)
            targets.update(traversed)
            targets.add(resolved)

    def site_lines(self, path, data):
        """Read one .pth as site.addpackage does, without executing any of it.

        '#' and blank lines are skipped. An import line is parsed for path
        constants and for the site-packages modules it names (e.g. a setuptools
        or editables finder), which are parsed in turn. Any other line is a path
        entry, joined to the site directory and normalized as site.makepath does.
        """
        sitedir, values = path.parent, []
        for line in data.decode("utf-8-sig").splitlines():
            self.locate(path, "read_installed_source")
            self.check()
            if line.startswith("#") or not line.strip():
                continue
            if not line.startswith(("import ", "import\t")):
                values.append(os.path.abspath(os.path.join(sitedir, line.rstrip())))
                continue
            statements = ast.parse(line)
            values.extend(path_constants(statements))
            for name in imported_modules(statements):
                parts = name.split(".")
                for depth in range(1, len(parts) + 1):
                    base = sitedir.joinpath(*parts[:depth])
                    for module in (base.with_name(base.name + ".py"), base / "__init__.py"):
                        self.locate(module, "read_installed_module")
                        self.check()
                        try:
                            module.lstat()
                        except (FileNotFoundError, NotADirectoryError):
                            # Not in this site directory: stdlib, builtin, or a
                            # path entry that its own .pth line already reports.
                            continue
                        values.extend(path_constants(ast.parse(read_regular(module).decode("utf-8"))))
        return values

    def installed_sources(self, venv, targets):
        self.walk("installed_sources", venv, targets)

    def _installed_sources(self, venv, targets):
        """Only named venv slots and one site-packages level, under shared caps.

        Every enumerated entry is still charged one classification probe, taken
        from its d_type instead of a second lstat.
        """
        binary = self.directory(venv / "bin", targets)
        if binary is not None:
            for child in self.children(binary):
                self.check()
                if stat.S_ISLNK(self.entry_mode(child)):
                    resolved, traversed = self.resolve(child)
                    targets.update(traversed)
                    targets.add(resolved)
        sites, libraries = set(), set()
        for name in ("lib", "lib64"):
            # lib64 -> lib records its link edges, then is not walked twice.
            library = self.directory(venv / name, targets)
            if library is None or library in libraries:
                continue
            libraries.add(library)
            for child in self.children(library):
                if not re.fullmatch(r"python[0-9]+\.[0-9]+[a-z]*", child.name):
                    continue
                python = self.directory(child, targets)
                if python is None:
                    raise ValueError("venv disappeared")
                packages = self.directory(python / "site-packages", targets)
                if packages is not None:
                    sites.add(packages)
        for packages in sorted(sites):
            for child in self.children(packages):
                self.check()
                mode = self.entry_mode(child)
                if stat.S_ISLNK(mode):
                    resolved, traversed = self.resolve(child)
                    targets.update(traversed)
                    targets.add(resolved)
                if child.suffix in {".pth", ".egg-link"} or EDITABLE_FINDER.fullmatch(child.name):
                    self.reference(child, targets)
                elif child.name.endswith(".dist-info"):
                    self.distribution(child, mode, targets)

    def workspace(self, source, targets):
        self.walk("workspace", source, targets)

    def _workspace(self, source, targets):
        # Direct checkouts as well as repo/source/src aliases are native roots.
        # Only named container levels authorize enumeration, including when a
        # source/container link resolves outside root/home. Never recurse into
        # a member, its runtime, or any arbitrary symlink target.
        self.alternates(source, targets)
        for runtime in RUNTIME_PATHS:
            runtime_path = self.directory(source / runtime, targets, absent_link=True)
            if runtime_path is not None and self.sandbox_root is not None:
                self.installed_sources(runtime_path, targets)
        for name in WORKSPACE_CONTAINERS:
            container = self.directory(source / name, targets)
            if container is None:
                continue
            for member in self.children(container):
                local = self.directory(member, targets)
                if local is None:
                    raise ValueError("workspace member disappeared")
                self.alternates(local, targets)
                for runtime in RUNTIME_PATHS:
                    runtime_path = self.directory(local / runtime, targets, absent_link=True)
                    if runtime_path is not None and self.sandbox_root is not None:
                        self.installed_sources(runtime_path, targets)

    def link_identity(self, entry, disappeared):
        """Observe one symlink entry (inode revision and link text); a vanished or retyped entry is a race."""
        try:
            return entry.lstat(), os.readlink(entry)
        except FileNotFoundError:
            raise ValueError(disappeared) from None
        except OSError as exc:
            if exc.errno == errno.EINVAL:
                raise ValueError(disappeared) from None
            raise

    def consumer(self, entry, targets, mode, disappeared):
        """Resolve one enumerated top-level consumer entry first observed with mode.

        A real directory that later disappears stays UNKNOWN. A symlink entry
        resolves with absent=True, recording every link edge and the lexical
        target exactly as an inner runtime slot does. Its destination being
        observed absent by resolve itself proves only this entry borrows nothing
        beyond those recorded targets (None), and only while the same link
        (inode revision and text) still exists afterwards: a consumer renamed,
        removed or replaced mid-observation is a race, never absence. So is a
        destination resolve observed existing that then vanishes before it is
        opened. Denied, looping, non-directory or wrong-type resolution still
        raises: UNKNOWN.
        """
        if not stat.S_ISLNK(mode):
            local = self.directory(entry, targets)
            if local is None:
                raise ValueError(disappeared)
            return local
        self.locate(entry, "directory_slot")
        self.check()
        before = self.link_identity(entry, disappeared)
        if not stat.S_ISLNK(before[0].st_mode):
            raise ValueError(disappeared)
        target, traversed = self.resolve(entry, absent=True)
        absent = self.resolved_absent
        targets.update(traversed)
        targets.add(target)
        local = self.directory(target, targets, absent_link=absent)
        if local is not None:
            return local
        if not absent:
            # resolve saw this destination exist: its later absence is a
            # removal or rename mid-observation, exactly as for a real directory.
            raise ValueError(disappeared)
        # Absence counts only for the very link observed above: a removed,
        # renamed or replaced entry (inode reuse included) is a race.
        self.locate(entry, "directory_slot")
        self.check()
        after = self.link_identity(entry, disappeared)
        if (not stat.S_ISLNK(after[0].st_mode) or not same_file_revision(before[0], after[0])
                or before[1] != after[1]):
            raise ValueError(disappeared)
        return None

    def collect(self, root):
        # One bounded observation generation per scan. Rechecks call lenders
        # without this object, creating a fresh generation under apply.lock.
        if self.observations is not None:
            if self.cap_hit == "scan_deadline":
                raise ScanDeadline
            return
        self.start()
        candidate = self.sandbox_root or Path.home() / "workbay-sandbox"
        records, _ = sandbox_records(candidate)
        self.sandbox_root = candidate if records else None
        self.observations = []
        try:
            parents = {self.resolve(Path(parent))[0] for parent in (root, Path.home())}
            for parent in sorted(parents):
                self.consumer_path = parent
                for child in self.children(parent):
                    self.consumer_path = child
                    self.locate(child, "consumer_type")
                    self.check()
                    targets, error = set(), None
                    try:
                        mode = child.lstat().st_mode
                        if not (stat.S_ISDIR(mode) or stat.S_ISLNK(mode)):
                            continue
                        local = self.consumer(child, targets, mode, "consumer disappeared")
                        if local is None:
                            # Provably dangling top-level link: its link edges and
                            # lexical target stay recorded; there is no tree to walk.
                            self.observations.append((child, targets, None))
                            continue
                        self.workspace(local, targets)
                        for name in SOURCE_PATHS:
                            source = self.directory(local / name, targets)
                            if source is not None:
                                self.workspace(source, targets)
                        # remote_gate's default is HOME/src/<repo-slug>. This
                        # single named source container is not a foreign walk.
                        if parent == Path.home() and child.name == "src":
                            for member in self.children(local):
                                self.locate(member, "consumer_type")
                                self.check()
                                # Namespace metadata is not a source slot. Only
                                # an observed regular file is safely excluded;
                                # symlinks and other types still need validation.
                                member_mode = member.lstat().st_mode
                                if stat.S_ISREG(member_mode):
                                    continue
                                source = self.consumer(member, targets, member_mode, "source member disappeared")
                                if source is None:
                                    continue
                                self.workspace(source, targets)
                    except CensusLimit:
                        raise
                    except (OSError, ValueError, RuntimeError) as exc:
                        error = self.diagnostic(exc)
                    self.observations.append((child, targets, error))
                self.consumer_path = parent
            if self.sandbox_root is not None:
                # Count before inspecting any one cache so readdir order cannot set the budget.
                children = tuple(self.children(self.sandbox_root))
                venvs = sum(child.name.startswith((VENV_PREFIX, CACHE_RECHECK_PREFIX)) for child in children)
                self.probe_cap = max(CENSUS_MAX_PROBES, CENSUS_MAX_PROBES * venvs // CENSUS_VENVS_PER_CAP)
                for child in children:
                    self.consumer_path = child
                    targets, error = set(), None
                    try:
                        self.check()
                        mode = child.lstat().st_mode
                        if child.name == ".workbay-release" or stat.S_ISREG(mode):
                            continue
                        local = self.consumer(child, targets, mode, "sandbox consumer disappeared")
                        if local is None:
                            self.observations.append((child, targets, None))
                            continue
                        self.workspace(local, targets)
                        for name in SOURCE_PATHS:
                            source = self.directory(local / name, targets)
                            if source is not None:
                                self.workspace(source, targets)
                        # A cache staged for remote_agent.sh's post-rename recheck,
                        # or orphaned there by a crash, is still a live venv.
                        if child.name.startswith((VENV_PREFIX, CACHE_RECHECK_PREFIX)):
                            self.installed_sources(local, targets)
                    except CensusLimit:
                        raise
                    except (OSError, ValueError, RuntimeError) as exc:
                        error = self.diagnostic(exc)
                    self.observations.append((child, targets, error))
            self.check()
        except ScanDeadline:
            raise
        except (OSError, ValueError, RuntimeError) as exc:
            self.incomplete = self.diagnostic(exc)
        finally:
            self.finished = time.monotonic()

    def errors(self, directory, excluding=()):
        errors = [error for child, _, error in self.observations or []
                  if child != directory and child not in excluding and error]
        if self.incomplete:
            errors.append(self.incomplete)
        return errors


def lenders(directory, root, deadline=None, census=None, excluding=()):
    """Observe ordinary and terminal consumers; hardlinks are independent entries.

    An unreadable/unsupported slot remains UNKNOWN, regardless of consumer UID.
    No manifest-authored empty dependency list replaces native observations.
    """
    census = census if census is not None else DependencyCensus(deadline)
    census.consumer_path = Path(directory)
    try:
        resolver = DependencyCensus(deadline)
        resolver.consumer_path = Path(directory)
        resolver.start()
        try:
            directory, _ = resolver.resolve(Path(directory))
        except (OSError, ValueError, RuntimeError) as exc:
            raise DependencyError(resolver.diagnostic(exc), resolver) from None
        census.collect(root)
    except ScanDeadline:
        raise
    except DependencyError:
        raise
    except (OSError, ValueError, RuntimeError) as exc:
        raise DependencyError(census.diagnostic(exc), census) from None
    errors = census.errors(directory, excluding)
    borrowers = sorted({child.name for child, targets, _ in census.observations
                        if child != directory and child not in excluding and any(inside(target, directory) for target in targets)})
    # A completed observation of a borrower remains proof even if later probes
    # exhaust the census. Missing observations never prove absence of borrowers.
    unknowns = [error for error in errors if error["error_type"] != "CensusLimit"]
    if unknowns or (errors and not borrowers):
        raise DependencyError((unknowns or errors)[0], census)
    return borrowers


def dependency_diagnostics(rows, census=None):
    """Deduplicate a bounded sample; duplicates alone do not mean truncation."""
    sample, seen, truncated = [], set(), False
    errors = (error for _, _, error in census.observations or [] if error) if census else ()
    if census and census.incomplete:
        errors = chain(errors, (census.incomplete,))
    for error in chain(errors, (row["dependency_error"] for row in rows if "dependency_error" in row)):
        key = tuple(sorted(error.items()))
        if key in seen:
            continue
        if len(sample) >= DEPENDENCY_ERROR_SAMPLE_CAP:
            truncated = True
            break
        seen.add(key)
        sample.append(error)
    exhaustion = census.exhaustion() if census else None
    exhaustion = exhaustion or next((row["dependency_census"] for row in rows if "dependency_census" in row), None)
    return {"dependency_errors": sample, "dependency_errors_truncated": truncated,
            **({"dependency_census": exhaustion} if exhaustion else {})}


def released_time(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("released_at must include a UTC offset")
    return parsed.timestamp()


def valid_lease(directory, retention):
    lease = retention.get("lease")
    if (not isinstance(lease, dict) or not isinstance(retention.get("retention_class"), str)
            or retention["retention_class"] not in LEASE_DEFAULT_GRACE
            or lease.get("unit") != directory.name
            or type(lease.get("grace_seconds")) is not int or not 600 <= lease["grace_seconds"] <= 604800
            or not isinstance(lease.get("token"), str) or not re.fullmatch(r"[0-9a-f]+", lease["token"])):
        return None
    return lease


def valid_release(directory, retention):
    try:
        released = manifest(directory / "RELEASE.json")
        if released["owner"] != retention["owner"] or released.get("schema") != 1:
            return None
        released_time(released["released_at"])
        return released
    except (OSError, ValueError, KeyError, TypeError, OverflowError, AttributeError):
        return None


def clear_lease_stamp(directory):
    path = state_root() / "leases" / f"{directory.name}.json"
    if path.exists():
        path.unlink()
        fsync_dir(path.parent)


def exclusive_lease_release(directory, retention, data):
    """Fenced publication: a newer lease or any existing owner release wins."""
    destination = directory / "RELEASE.json"
    fd, temporary = tempfile.mkstemp(prefix=".RELEASE.json-", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(data, stream, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        current = manifest(directory / "RETENTION.json")
        lease = valid_lease(directory, current)
        if (lease != retention["lease"] or current["owner"] != retention["owner"]
                or current.get("no_reap", False) is not False):
            clear_lease_stamp(directory)
            return False
        try:
            os.link(temporary, destination)
        except FileExistsError:
            return False
        fsync_dir(directory)
        return True
    finally:
        os.unlink(temporary)


def observe_lease(directory, retention, journal):
    """Apply-only mark step. Suspicion is local, provisional and token-bound."""
    lease = valid_lease(directory, retention)
    if lease is None:
        clear_lease_stamp(directory)
        return False
    if os.path.lexists(directory / "RELEASE.json"):
        return False
    try:
        terminal = terminal_unit_state(directory)
    except (OSError, subprocess.TimeoutExpired, ValueError):
        terminal = None
    if terminal is None:
        clear_lease_stamp(directory)
        return False
    path = state_root() / "leases" / f"{directory.name}.json"
    now = time.time()
    try:
        observation = json.loads(read_regular(path))
        first = released_time(observation["first_terminal_at"])
        if observation["token"] != lease["token"]:
            raise ValueError("new lease generation")
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        path.parent.mkdir(parents=True, exist_ok=True)
        atomic_json(path, {"token": lease["token"],
                           "first_terminal_at": datetime.fromtimestamp(now, timezone.utc).isoformat()})
        return False
    if now - first < lease["grace_seconds"]:
        return False
    # Re-observe immediately before publication; an unavailable bus restarts grace.
    try:
        terminal = terminal_unit_state(directory)
    except (OSError, subprocess.TimeoutExpired, ValueError):
        terminal = None
    if terminal is None:
        clear_lease_stamp(directory)
        return False
    data = {"schema": 1, "owner": retention["owner"], "reason": "lease_unit_terminal",
            "released_at": utc_now(), "lease_token": lease["token"], "unit_state": terminal,
            "first_terminal_at": observation["first_terminal_at"], "host": socket.gethostname()}
    if exclusive_lease_release(directory, retention, data):
        journal.append({"basename": directory.name, **data})
        return True
    # An owner release that won the publication race is also left for a fresh pass.
    return os.path.lexists(directory / "RELEASE.json")


def lender_details(directory, root, retention, row, census, deadline, explain):
    row["lender_released"] = valid_release(directory, retention) is not None
    row["blocking_borrowers"] = []
    if not explain:
        return
    borrowers = {child.name: child for child, targets, _ in census.observations or []
                 if child != directory and any(inside(target, directory) for target in targets)}
    for name in sorted(borrowers)[:10]:
        borrower = classify(borrowers[name], root, read_only=True, deadline=deadline,
                            dependency_census=census, explain_borrowers=False)
        row["blocking_borrowers"].append({key: borrower[key] for key in ("basename", "verdict", "reason")})


class CustodyUnknown(ValueError):
    """A custody fact could not be read; the gate holds (never a proof of custody)."""


def _custody_git(arguments, deadline=None, stdin=None):
    timeout = CUSTODY_GIT_TIMEOUT_SECONDS
    if deadline is not None:
        timeout = min(timeout, deadline - time.monotonic())
        if timeout <= 0:
            raise ScanDeadline
    env = {key: value for key, value in os.environ.items() if key not in CUSTODY_GIT_ENV_DROP}
    try:
        return subprocess.run(["git", *arguments], capture_output=True, text=True, errors="replace",
                              timeout=timeout, check=False, input=stdin,
                              env={**env, "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0",
                                   "GIT_NO_LAZY_FETCH": "1"})
    except subprocess.TimeoutExpired:
        if deadline is not None and timeout < CUSTODY_GIT_TIMEOUT_SECONDS:
            raise ScanDeadline from None
        raise CustodyUnknown("git_timeout") from None
    except OSError as exc:
        raise CustodyUnknown("git_unavailable") from exc


def _json_object(path):
    try:
        value = json.loads(read_regular(path))
    except (OSError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _commit_name(value):
    return value if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", value) else None


def _read_git_path(path, *, gitfile=False, base=None):
    """Read a bounded gitfile or commondir pointer and resolve it to a real directory."""
    try:
        raw = read_regular(path).decode("utf-8").rstrip("\r\n")
    except (OSError, ValueError) as exc:
        raise CustodyUnknown("source_gitdir_unreadable") from exc
    if gitfile:
        if not raw.startswith("gitdir: "):
            raise CustodyUnknown("source_gitdir_unreadable")
        raw = raw[len("gitdir: "):]
    if not raw or any(ch in raw for ch in "\x00\r\n"):
        raise CustodyUnknown("source_gitdir_unreadable")
    target = Path(raw)
    if not target.is_absolute():
        target = (path.parent if base is None else base) / target
    resolved = Path(os.path.realpath(target))
    if not resolved.is_dir():
        raise CustodyUnknown("source_gitdir_unreadable")
    return resolved


def _own_git_dir(slot, job_root=None):
    """Resolve slot, .git symlink, gitfile, and commondir; return git dir if it lives inside job_root.

    Git dirs resolving outside job_root (e.g. a sibling lender job) are left to the lender census.
    """
    if not os.path.lexists(slot):
        return None
    job_real = Path(os.path.realpath(job_root if job_root is not None else slot.parent))
    slot_real = Path(os.path.realpath(slot))
    if not slot_real.is_dir():
        return None
    dot_git = slot_real / ".git"
    git_dir = None
    if os.path.lexists(dot_git):
        dot_git_real = Path(os.path.realpath(dot_git))
        if dot_git_real.is_file():
            # A symlinked gitfile still interprets its path relative to slot_real, matching git.
            try:
                git_dir = _read_git_path(dot_git_real, gitfile=True, base=slot_real)
            except CustodyUnknown:
                if inside(slot_real, job_real):
                    raise
                return None
        elif dot_git_real.is_dir():
            git_dir = dot_git_real
        else:
            if inside(slot_real, job_real):
                raise CustodyUnknown("source_gitdir_unreadable")
            return None
    elif (slot_real / "HEAD").is_file() and (slot_real / "objects").is_dir():
        git_dir = slot_real
    else:
        return None
    common = git_dir / "commondir"
    if os.path.lexists(common):
        try:
            common_dir = _read_git_path(Path(os.path.realpath(common)), gitfile=False, base=git_dir)
        except CustodyUnknown:
            if inside(git_dir, job_real) or inside(slot_real, job_real):
                raise
            return None
        if not inside(common_dir, job_real):
            return None
        return common_dir
    if not inside(git_dir, job_real):
        return None
    return git_dir


def custody_candidates(directory, deadline=None):
    """Every commit a lane job dir may hold alone: every ref peeled to a commit (branches,
    tags, remote-tracking and any other namespace), HEAD, linked worktree HEADs, and declared candidates.

    Commits that are ancestors of the receipt's recorded base came from the host
    and need no custody. Non-lane dirs (no producer marker) keep owner-release rules.
    A declared candidate not held by any enumerated in-job store raises CustodyUnknown [CAL-02][SECD-05].
    """
    if not any(os.path.lexists(directory / marker) for marker in CUSTODY_MARKERS):
        return []
    receipt = _json_object(directory / "out/receipt.json")
    declared = {_commit_name(_json_object(directory / "out/candidate.json").get("commit")),
                _commit_name(receipt.get("candidate_commit"))} - {None}
    base = _commit_name(receipt.get("base"))
    candidates = set()
    held_declared = set()
    seen_git_dirs = set()
    for name in SOURCE_PATHS:
        git_dir = _own_git_dir(directory / name, job_root=directory)
        if git_dir is None or git_dir in seen_git_dirs:
            continue
        seen_git_dirs.add(git_dir)
        prefix = [f"--git-dir={git_dir}"]
        refs = _custody_git([*prefix, "for-each-ref", "--format=%(objectname)"], deadline)
        if refs.returncode != 0:
            raise CustodyUnknown("source_refs_unreadable")
        commits = set()
        if refs.stdout.split():
            # Peel every ref (annotated tags included); refs naming trees or blobs hold no commit.
            peeled = _custody_git([*prefix, "cat-file", "--batch-check=%(objectname) %(objecttype)"], deadline,
                                  stdin="".join(f"{oid}^{{commit}}\n" for oid in sorted(set(refs.stdout.split()))))
            if peeled.returncode != 0:
                raise CustodyUnknown("source_refs_unreadable")
            commits.update(line.split()[0] for line in peeled.stdout.splitlines() if line.endswith(" commit"))
        head = _custody_git([*prefix, "rev-parse", "-q", "--verify", "HEAD^{commit}"], deadline)
        commits.update(head.stdout.split() if head.returncode == 0 else ())
        worktrees = _custody_git([*prefix, "worktree", "list", "--porcelain"], deadline)
        if worktrees.returncode != 0:
            raise CustodyUnknown("source_worktrees_unreadable")
        for line in worktrees.stdout.splitlines():
            if line.startswith("HEAD "):
                wt_sha = _commit_name(line[len("HEAD "):].strip())
                if wt_sha and set(wt_sha) != {"0"}:
                    commits.add(wt_sha)
        for sha in declared:
            if _custody_git([*prefix, "cat-file", "-e", f"{sha}^{{commit}}"], deadline).returncode == 0:
                commits.add(sha)
                held_declared.add(sha)
        for sha in commits:
            if base and _custody_git([*prefix, "merge-base", "--is-ancestor", sha, base], deadline).returncode == 0:
                continue
            candidates.add(sha)
    if declared - held_declared:
        raise CustodyUnknown("declared_candidate_unheld")
    return sorted(candidates)


def custody_location_forbidden(location, directory, root=None, *, jobs_root=None, sandbox_root=None):
    """A store inside this job dir, any VM job dir, a reclaimer-managed sandbox dir, or a tombstone dies with a reclaim."""
    loc = Path(os.path.realpath(location))
    job = Path(os.path.realpath(directory))
    if inside(loc, job):
        return True
    candidate_roots = {job.parent}
    for candidate_root in (root, jobs_root):
        if candidate_root is not None:
            candidate_roots.add(Path(os.path.realpath(candidate_root)))
    for base_root in candidate_roots:
        if loc != base_root and inside(loc, base_root):
            first = loc.relative_to(base_root).parts[0]
            if JOB_NAME.fullmatch(first) or first.startswith(".reclaiming-") or first == "workbay-sandbox":
                return True
    sandbox_roots = {Path(os.path.realpath(Path.home() / "workbay-sandbox"))}
    if sandbox_root is not None:
        sandbox_roots.add(Path(os.path.realpath(sandbox_root)))
    for sb in sandbox_roots:
        if inside(loc, sb):
            return True
    return False


def custody_object_paths(objects, deadline):
    yield objects
    for bucket in objects.iterdir():
        if deadline is not None and time.monotonic() >= deadline:
            raise ScanDeadline
        yield bucket
        if (bucket.name == "pack" or re.fullmatch(r"[0-9a-f]{2}", bucket.name)) and bucket.is_dir():
            with os.scandir(bucket) as entries:
                for entry in entries:
                    if deadline is not None and time.monotonic() >= deadline:
                        raise ScanDeadline
                    if entry.is_symlink():
                        yield Path(entry.path)


def custody_store_refusal(git_dir, directory, root, deadline=None):
    """Why a directory store is not storage of its own, or None.

    The fresh fetch reads through whatever the store reads; every object it serves
    must therefore live in the store itself, outside every job dir and tombstone.
    """
    objects = git_dir / "objects"
    if not (git_store_markers(git_dir) and (git_dir / "HEAD").is_file() and objects.is_dir()):
        return "custody_store_invalid"
    for path in chain((git_dir,), custody_object_paths(objects, deadline)):
        resolved = Path(os.path.realpath(path, strict=True))
        if custody_location_forbidden(resolved, directory, root):
            return "custody_inside_job_dir"
        if not inside(resolved, git_dir):
            # The repo markers protect its own tree. A separate scratch tree
            # backing it can still be selected by a future extra scratch glob.
            return "custody_store_borrows_objects"
    if any(os.path.lexists(path) for path in (objects / "info/alternates", objects / "info/http-alternates",
                                               git_dir / "commondir")):
        return "custody_store_borrows_objects"
    if any((objects / "pack").glob("*.promisor")):
        return "custody_store_partial"
    if (git_dir / "config").exists():
        partial = _custody_git(["config", "--file", str(git_dir / "config"), "--includes", "--get-regexp",
                                CUSTODY_PARTIAL_CONFIG], deadline)
        if partial.returncode == 0:
            return "custody_store_partial"
        if partial.returncode != 1:
            raise CustodyUnknown("custody_store_config_unreadable")
    return None


def custody_verified(directory, root=None, retention=None, candidates=None, deadline=None):
    """Return (True, None) only when a fresh repo, fetched from the claimed independent store,
    holds every candidate's commit and its whole object closure."""
    directory = Path(directory)
    if candidates is None and retention is None and isinstance(root, (list, tuple, set)):
        candidates = list(root)
        root = directory.absolute().parent
        try:
            retention = manifest(directory / "RETENTION.json")
        except (OSError, ValueError):
            retention = None
    try:
        claim = manifest(directory / "CUSTODY.json")
    except FileNotFoundError:
        return False, "custody_claim_missing"
    except (OSError, ValueError):
        return False, "custody_claim_invalid"
    store = claim.get("bundle")
    if claim.get("schema") != 1 or not isinstance(store, str) or not os.path.isabs(store):
        return False, "custody_claim_invalid"
    if retention is not None:
        if claim.get("owner") != retention["owner"]:
            return False, "custody_claim_invalid"
    elif not isinstance(claim.get("owner"), str) or not claim.get("owner"):
        return False, "custody_claim_invalid"
    location = Path(os.path.realpath(store))
    if custody_location_forbidden(location, directory, root):
        return False, "custody_inside_job_dir"
    try:
        info = location.stat()
    except OSError:
        return False, "custody_store_missing"
    key = None
    if stat.S_ISDIR(info.st_mode):
        dot_git = location / ".git"
        source = Path(os.path.realpath(dot_git)) if os.path.lexists(dot_git) else location
        refusal = custody_store_refusal(source, directory, root, deadline)
        if refusal:
            return False, refusal
        unfetchable = "custody_store_unfetchable"
    elif stat.S_ISREG(info.st_mode):
        with open_bundle_candidate(location) as stream:
            if not git_bundle_header(stream):
                return False, "custody_bundle_unfetchable"
            opened = os.fstat(stream.fileno())
            key = (str(location), opened.st_dev, opened.st_ino, opened.st_size, opened.st_mtime_ns,
                   opened.st_ctime_ns, claim.get("bundle_sha256"), tuple(candidates))
            if key in _CUSTODY_VERIFIED:
                return True, None
            digest = hashlib.sha256()
            stream.seek(0)
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != claim.get("bundle_sha256"):
            return False, "custody_bundle_digest_mismatch"
        source, unfetchable = location, "custody_bundle_unfetchable"
    else:
        return False, "custody_store_invalid"
    with tempfile.TemporaryDirectory(prefix="workbay-custody-") as scratch:
        if _custody_git(["init", "-q", "--bare", scratch], deadline).returncode != 0:
            raise CustodyUnknown("custody_scratch_failed")
        if _custody_git([f"--git-dir={scratch}", "fetch", "-q", "--no-write-fetch-head", str(source),
                         "+refs/*:refs/*"], deadline).returncode != 0:
            return False, unfetchable
        for sha in candidates:
            if _custody_git([f"--git-dir={scratch}", "cat-file", "-e", f"{sha}^{{commit}}"],
                            deadline).returncode != 0:
                return False, "custody_commit_absent"
            if _custody_git([f"--git-dir={scratch}", "rev-list", "--objects", "--quiet", sha],
                            deadline).returncode != 0:
                return False, "custody_content_absent"
    if key is not None:
        _CUSTODY_VERIFIED.add(key)
    return True, None


def custody_status(directory, root, retention, deadline=None):
    """Structured custody verdict; anything but verified/not_required holds release and reclaim."""
    candidates = []
    try:
        candidates = custody_candidates(directory, deadline)
        if not candidates:
            return {"state": "not_required", "reason": "custody_not_required", "candidates": []}
        ok, detail = custody_verified(directory, root, retention, candidates, deadline)
    except CustodyUnknown as exc:
        ok, detail = False, str(exc)
    except OSError:
        ok, detail = False, "custody_check_failed"
    if ok:
        return {"state": "verified", "reason": "custody_verified", "candidates": candidates}
    status = {"state": "unverified", "reason": "custody_unverified", "detail": detail, "candidates": candidates}
    error = _json_object(directory / "out/receipt.json").get("candidate_custody_error")
    if isinstance(error, str) and error:
        # The VM copy is the quarantine: typed, held, never moved or deleted (P3).
        status.update(state="quarantine", reason="custody_quarantine",
                      classification="owned_paths_violation" if "scope:" in error else "candidate_custody_error",
                      candidate_custody_error=error[:DEPENDENCY_ERROR_TEXT_CAP])
    return status


def classify(directory, root, read_only=False, deadline=None, dependency_census=None, sandbox_root=None,
             lease_released=None, explain_borrowers=True):
    row = {"basename": directory.name, "path": str(directory), "lends_to": []}

    def verdict(kind, reason):
        if kind == "hold_lender":
            lender_details(directory, root, retention, row, dependency_census, deadline, explain_borrowers)
        return {**row, "verdict": kind, "reason": reason}

    try:
        if not stat.S_ISDIR(directory.lstat().st_mode):
            return verdict("skip_not_a_dir", "not_a_real_directory")
    except OSError:
        return verdict("skip_not_a_dir", "directory_unavailable")
    try:
        retention = manifest(directory / "RETENTION.json")
    except FileNotFoundError:
        return verdict("hold_unmarked", "retention_missing")
    except (OSError, ValueError):
        return verdict("hold_unmarked", "retention_invalid")
    row.update(owner=retention["owner"], created_at=retention.get("created_at"),
               retention_class=retention.get("retention_class"), leased=valid_lease(directory, retention) is not None)
    if "no_reap" in retention and not isinstance(retention["no_reap"], bool):
        return verdict("hold_unmarked", "retention_invalid")
    if retention.get("no_reap") is True:
        return verdict("hold_not_released", "retention_pinned")
    hold = activity(directory, read_only=True, deadline=deadline) if read_only else activity(directory)
    if hold and hold[0] in {"hold_unit_active", "unclassified"}:
        if lease_released is not None and not read_only:
            clear_lease_stamp(directory)
        return verdict(*hold)
    # Custody before any lease publication or reclaimable verdict (P1). Without a
    # release, or a lease this pass may publish, the job holds without git probes.
    if os.path.lexists(directory / "RELEASE.json") or (row["leased"] and lease_released is not None
                                                        and not read_only):
        try:
            custody = custody_status(directory, root, retention, deadline)
        except ScanDeadline:
            return verdict("unclassified", "scan_deadline")
        if custody["state"] not in {"verified", "not_required"}:
            row["custody"] = custody
            return verdict(*hold) if hold else verdict("hold_not_released", custody["reason"])
    # Finish activity's unit observation before the lease's final verification
    # and publication. Locks/cwds still hold deletion even when a lease marks.
    auto_released = (observe_lease(directory, retention, lease_released)
                     if lease_released is not None and not read_only else False)
    if hold:
        return verdict(*hold)
    dependency_census = dependency_census if dependency_census is not None else DependencyCensus(deadline, sandbox_root)
    try:
        row["lends_to"] = lenders(directory, root, deadline=deadline, census=dependency_census)
    except ScanDeadline:
        if dependency_census.exhaustion():
            row["dependency_census"] = dependency_census.exhaustion()
        return verdict("unclassified", "scan_deadline")
    except DependencyError as exc:
        row["dependency_error"] = exc.diagnostic
        if exc.exhaustion:
            row["dependency_census"] = exc.exhaustion
        return verdict("hold_lender", "dependency_census_exhausted"
                       if exc.diagnostic["error_type"] == "CensusLimit" else "dependency_census_unknown")
    except (OSError, ValueError, RuntimeError) as exc:
        row["dependency_error"] = {"consumer_path": str(directory)[:DEPENDENCY_ERROR_TEXT_CAP],
                                   "probe_path": str(directory)[:DEPENDENCY_ERROR_TEXT_CAP],
                                   "phase": "lenders", "error_type": type(exc).__name__}
        return verdict("hold_lender", "dependency_census_unknown")
    if dependency_census.exhaustion():
        row["dependency_census"] = dependency_census.exhaustion()
    if row["lends_to"]:
        return verdict("hold_lender", "native_dependency_borrowed")
    if auto_released:
        return verdict("hold_not_released", "lease_released")
    try:
        released = manifest(directory / "RELEASE.json")
    except FileNotFoundError:
        return verdict("hold_not_released", "release_missing")
    except (OSError, ValueError):
        return verdict("hold_not_released", "release_invalid")
    if released["owner"] != retention["owner"]:
        return verdict("hold_not_released", "release_owner_mismatch")
    try:
        if released.get("schema") != 1:
            raise ValueError("invalid release schema")
        released_time(released["released_at"])
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        return verdict("hold_not_released", "release_invalid")
    row["released_at"] = released["released_at"]
    return verdict("reclaimable", "owner_released")


def sandbox_records(root):
    """Discover records only; an absent release namespace enables no new walk."""
    namespace = root / ".workbay-release"
    try:
        if not stat.S_ISDIR(root.lstat().st_mode):
            raise ValueError("sandbox root is not a real directory")
        info = namespace.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_mode & 0o077:
            raise ValueError("release namespace is not a private real directory")
        return sorted(namespace.glob("*.json")), None
    except FileNotFoundError:
        return [], None
    except (OSError, ValueError) as exc:
        return [], str(exc)


def lane_fields(summary):
    summary.setdefault("lane_sandbox_released", 0)
    summary.setdefault("lane_sandbox_release_retired", 0)
    summary.setdefault("lane_sandbox_reclaimed", {"count": 0, "bytes": 0})
    summary.setdefault("lane_sandbox_holds", {})
    summary.setdefault("lane_sandbox_assessments", [])


def lane_hold(summary, key, kind, reason, **detail):
    lane_fields(summary)
    summary["lane_sandbox_holds"].setdefault(kind, []).append({
        "key": key, "owner": "workbay-sandbox-reap", "reason": reason, **detail,
    })


# BEGIN SANDBOX_RESCUE_CUSTODY
# Shipped verbatim to the host's remote proof probe and the rescue transport.
# This check runs under the dispatch lock. Atime is excluded because observation
# itself can change it. Ctime plus inode, size and mode exposes any later write
# or metadata change, including an index or ref replacement.
def rescue_fingerprint(directory, deadline=None):
    digest = hashlib.sha256()
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(directory, flags)
    try:
        def record(name, info):
            digest.update(os.fsencode(name))
            digest.update(b"\0")
            digest.update(repr((info.st_dev, info.st_ino, info.st_mode, info.st_size,
                                info.st_mtime_ns, info.st_ctime_ns)).encode() + b"\0")

        for relative, dirs, files, child in os.fwalk(".", dir_fd=fd, onerror=_rescue_walk_error):
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("rescue verification deadline")
            dirs.sort()
            for name in sorted(dirs + files):
                record(os.path.join(relative, name), os.stat(name, dir_fd=child, follow_symlinks=False))
    finally:
        os.close(fd)
    return digest.hexdigest()


def _rescue_walk_error(error):
    raise error


def _rescue_regular(path, limit, *, digest=False, dir_fd=None):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dir_fd)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise ValueError("invalid rescue file")
        data = stream.read(limit + 1)
        if len(data) != info.st_size or os.fstat(stream.fileno()).st_ctime_ns != info.st_ctime_ns:
            raise ValueError("rescue file changed")
    return hashlib.sha256(data).hexdigest() if digest else data


# Minted by snapshot() after the bounded stash walk, inside the archive's
# receipt and the fingerprinted capture confirmed by its host.
_RESCUE_SCOPES = frozenset({"named-stash-stack-v1", "named-stash-stack-v2"})
_RESCUE_SCOPE = "named-stash-stack-v2"


def _rescue_stash_covered(directory, receipt):
    if "capture_scope" in receipt:
        return receipt["capture_scope"] in _RESCUE_SCOPES
    # Earlier captures measured ref tips only. They remain usable where
    # there is no named stack. Inspect literal paths without running Git.
    import contextlib
    import io

    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with contextlib.ExitStack() as stack:
        def open_dir(path, parent=None):
            fd = os.open(path, flags, dir_fd=parent)
            stack.callback(os.close, fd)
            return fd

        git = open_dir(".git", open_dir(directory))
        for parents in (("refs",), ("logs", "refs")):
            fd = git
            try:
                for part in parents:
                    fd = open_dir(part, fd)
                os.stat("stash", dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError:
                continue
            return False
        try:
            packed = _rescue_regular("packed-refs", 16 * 1024 * 1024, dir_fd=git)
        except FileNotFoundError:
            return True
        for line in io.BytesIO(packed):
            if line.startswith((b"#", b"^")):
                continue
            match = re.fullmatch(rb"[0-9a-f]{40} (refs/[^\x00\s]+)\n?", line)
            if match is None or match[1] == b"refs/stash":
                return False
        return True


def _rescue_artifact(work, receipt):
    stem = receipt["job_id"]
    if "supersedes_capture" in receipt:
        previous = receipt["supersedes_capture"]
        if receipt.get("capture_scope") not in _RESCUE_SCOPES or not re.fullmatch(r"[0-9a-f]{64}", previous):
            raise ValueError("invalid replacement capture")
        stem += "." + previous
    return work / (stem + ".tar")


def _rescue_ordinary_exit(job):
    try:
        done = json.loads(_rescue_regular(job / "done.json", 8192))
    except FileNotFoundError:
        return False
    return (isinstance(done, dict) and done.get("job_id") == job.name and type(done.get("rc")) is int
            and "reason" in done and done["reason"] is None)


def _rescue_unbound_job_required(root, key, job):
    if _rescue_ordinary_exit(job):
        return False
    # A retired capture and a new synchronous sandbox can coexist until
    # the native retention sweep visits the old job.
    saved = root / ".workbay-rescue" / (job.name + ".json")
    try:
        capture = json.loads(_rescue_regular(saved, 4096))
    except FileNotFoundError:
        return True
    if not isinstance(capture, dict) or capture.get("job_id") != job.name or capture.get("lane_key") != key:
        raise ValueError("rescue generation unavailable")
    return _rescue_generation_matches(root / key, capture)


def _rescue_check_unbound(root, key, deadline, starting_job):
    """Pre-binding jobs still own their source through their native unit identity."""
    jobs = root / ".jobs"
    if not os.path.lexists(jobs):
        return
    if jobs.is_symlink():
        raise ValueError("invalid rescue job directory")
    for job in jobs.iterdir():
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("rescue verification deadline")
        if not re.fullmatch(r"j[0-9a-f]{20}", job.name) or job == starting_job:
            continue
        if job.is_symlink():
            raise ValueError("invalid rescue job directory")
        if not os.path.lexists(job / "started"):
            continue
        state = json.loads(_rescue_regular(job / "state.json", 8192))
        units = (f"workbay-lane-{key}-job-{job.name}.service", f"grok-lane-{key}-job-{job.name}.service")
        if not isinstance(state, dict) or not isinstance(state.get("unit"), str):
            raise ValueError("rescue job identity unavailable")
        if state["unit"] in units and _rescue_unbound_job_required(root, key, job):
            raise ValueError("rescue pending")


def rescue_custody(root, key, deadline=None, *, retiring_job=None, starting_job=None):
    """Return a verified rescue or None for a lane using ordinary custody."""
    bound_path = root / (".workbay-rescue-binding-" + key)
    proof_path = root / (".workbay-rescue-custody-" + key + ".json")
    directory = root / key
    if retiring_job is not None and not os.path.lexists(directory):
        return None
    try:
        bound = json.loads(_rescue_regular(bound_path, 4096))
        if not isinstance(bound, dict):
            raise ValueError("invalid rescue binding")
    except FileNotFoundError:
        bound = None
    if bound is not None:
        job_id = bound["job_id"]
        if not re.fullmatch(r"j[0-9a-f]{20}", job_id):
            raise ValueError("invalid rescue job")
        if not _rescue_generation_matches(directory, bound):
            raise ValueError("rescue generation changed")
    if retiring_job is not None:
        # The generation still uses the native record for ordinary receipt
        # verification or for capture/confirmation replay after a crash.
        if bound is None:
            if _rescue_unbound_job_required(root, key, root / ".jobs" / retiring_job):
                raise ValueError("rescue pending")
        elif bound["job_id"] == retiring_job:
            raise ValueError("rescue pending")
        return None
    try:
        raw = _rescue_regular(proof_path, 4096)
    except FileNotFoundError:
        if bound is None:
            _rescue_check_unbound(root, key, deadline, starting_job)
            return None
        # Successful or failed normal exits use the pre-existing artifact and
        # source checks. A missing or supervisor receipt keeps the new hold.
        job = root / ".jobs" / job_id
        if (root / ".jobs").is_symlink() or job.is_symlink():
            raise ValueError("invalid rescue job directory")
        if _rescue_ordinary_exit(job):
            return None
        raise ValueError("rescue pending") from None
    receipt = json.loads(raw)
    if (receipt["schema_version"] != 1 or receipt["lane_key"] != key
            or receipt.get("confirmed") is not True or receipt["partial"] is not False
            or type(receipt["skipped_files_count"]) is not int or receipt["skipped_files_count"] != 0
            or type(receipt["work_found"]) is not bool or type(receipt["attempt"]) is not int
            or not re.fullmatch(r"j[0-9a-f]{20}", receipt["job_id"])
            or not re.fullmatch(r"[0-9a-f]{40}", receipt["head"])
            or not re.fullmatch(r"[0-9a-f]{40}", receipt["tree"])
            or not _rescue_generation_matches(directory, receipt)
            or not _rescue_stash_covered(directory, receipt)):
        raise ValueError("rescue pending or stale")
    if bound is not None and any(bound[k] != receipt[k] for k in ("job_id", "attempt", "base")):
        raise ValueError("rescue job changed")
    artifacts = root / ".workbay-rescue"
    if artifacts.is_symlink():
        raise ValueError("invalid rescue directory")
    if receipt.get("capture_scope") in _RESCUE_SCOPES:
        # Resolve the active native capture and host acknowledgment together.
        # An old lane witness cannot designate a replacement by itself.
        job_id = receipt["job_id"]
        capture = _rescue_regular(artifacts / (job_id + ".json"), 4096)
        acknowledged = json.loads(_rescue_regular(artifacts / (job_id + ".confirmed"), 4096))
        if receipt != {**json.loads(capture), "confirmed": True} or acknowledged != {
            "job_id": job_id, "lane_key": key, "attempt": receipt["attempt"],
            "capture_sha256": hashlib.sha256(capture).hexdigest(),
        }:
            raise ValueError("rescue capture not confirmed")
    if receipt["work_found"]:
        artifact = _rescue_artifact(artifacts, receipt)
        if _rescue_regular(artifact, 24 * 1024 * 1024, digest=True) != receipt["artifact_sha256"]:
            raise ValueError("rescue artifact changed")
    if rescue_fingerprint(directory, deadline) != receipt["fingerprint"]:
        raise ValueError("sandbox changed since rescue")
    return {"digest": hashlib.sha256(raw).hexdigest(), "head": receipt["head"], "tree": receipt["tree"]}


def _rescue_generation_matches(directory, receipt):
    locations = (("sandbox", directory, stat.S_ISDIR),
                 ("marker", directory / ".workbay-lane-sandbox", stat.S_ISREG))
    for field, path, expected in locations:
        info = path.lstat()
        if not expected(info.st_mode) or [info.st_dev, info.st_ino] != receipt[field]:
            return False
    return True
# END SANDBOX_RESCUE_CUSTODY


def lane_target_names(key):
    return key, f"{VENV_PREFIX}{key}", f".venv-sync-stamp-{key}", f"{SANDBOX_BASE_PREFIX}{key}"


def lane_record(path, root, release_fd):
    raw, revision = read_regular_snapshot(path.name, dir_fd=release_fd)
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("release is not an object")
    key = data["key"]
    if (type(data.get("schema")) is not int or data["schema"] != 1
            or data.get("kind") != "lane_sandbox_release"
            or data.get("owner") != "workbay-sandbox-reap"
            or data.get("reason") != "completion_proven"
            or not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9._-]+", key)
            or key in {".", ".."} or path.name != key + ".json"):
        raise ValueError("release identity invalid")
    for field in ("proven_tip", "proven_tree"):
        if not isinstance(data.get(field), str) or not re.fullmatch(r"[0-9a-f]{40}", data[field]):
            raise ValueError("release git proof invalid")
    for field in ("proven_generation", "proven_artifacts", "host", "sweep_run_id"):
        if not isinstance(data.get(field), str) or not data[field]:
            raise ValueError("release proof missing")
    if not isinstance(data.get("proven_delta"), str):
        raise ValueError("release delta proof missing")
    if not isinstance(data.get("released_at"), str):
        raise ValueError("release time missing")
    released_time(data["released_at"])
    if not re.fullmatch(r"(?:[0-9a-f]{64})?", data.get("proven_rescue", "")):
        raise ValueError("release rescue proof invalid")
    paths = data["paths"]
    allowed = {str(root / name) for name in lane_target_names(key)}
    if (not isinstance(paths, list) or not paths or any(not isinstance(p, str) for p in paths)
            or len(paths) != len(set(paths)) or not set(paths) <= allowed or str(root / key) not in paths):
        raise ValueError("release paths invalid")
    return data, raw, revision


def lane_targets_absent(record, root_fd):
    """Validate target types and distinguish complete absence from partial cleanup."""
    key, venv, stamp, base = lane_target_names(record["key"])
    paths = [Path(value).name for value in record["paths"]]
    # Check the listed paths and legacy base first. Schema 1 can omit companions
    # that were absent at publication, so check those too once the sandbox is absent.
    names = dict.fromkeys([*paths, base, venv, stamp])
    missing = {}
    for name in names:
        if name not in paths and name != base and key not in missing:
            continue
        try:
            info = os.lstat(name, dir_fd=root_fd)
        except FileNotFoundError as exc:
            missing[name] = exc
            continue
        expected = stat.S_ISDIR if name in (key, venv) else stat.S_ISREG
        if not expected(info.st_mode):
            raise ValueError("release path is not a real allowed child")
    if key in missing:
        if len(missing) != len(names):
            raise Refusal("hold_release_invalid", "release_target_partially_absent")
        return True
    for name in paths:
        if name in missing:
            raise missing[name]
    return False


def lane_locks(root, key, stack, read_only, *, root_fd: int | None = None):
    """Take the lane locks, borrowing the caller's root descriptor if supplied."""
    if root_fd is None:
        root_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, root_fd)
    for name in (f".lane-lock-{key}", f".lane-lease-{key}.lock"):
        try:
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
                         | (0 if read_only else os.O_CREAT), 0o600, dir_fd=root_fd)
        except FileNotFoundError:
            if read_only:
                continue
            raise
        except OSError:
            raise Refusal("hold_lane_locked", "lane_lock_unreadable") from None
        stack.callback(os.close, fd)
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode):
            raise Refusal("hold_lane_locked", "lane_lock_not_regular")
        if read_only:
            if observed_lock_busy(opened):
                raise Refusal("hold_lane_locked", "lane_lock_busy")
        else:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                raise Refusal("hold_lane_locked", "lane_lock_busy") from None
            # Lease cleanup can unlink a lock after we open it but before we flock it.
            locked = os.fstat(fd)
            try:
                current = os.lstat(name, dir_fd=root_fd)
            except FileNotFoundError as exc:
                raise Refusal("hold_lane_locked", "lane_lock_replaced") from exc
            if (not stat.S_ISREG(locked.st_mode) or not stat.S_ISREG(current.st_mode)
                    or not os.path.samestat(locked, current)):
                raise Refusal("hold_lane_locked", "lane_lock_replaced")


def lane_revalidate(record, root, deadline=None):
    directory = root / record["key"]
    try:
        rescue = rescue_custody(root, record["key"], deadline)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise Refusal("hold_release_unknown", "rescue_pending") from exc
    if rescue is not None:
        if (rescue["digest"], rescue["head"], rescue["tree"]) != (
            record.get("proven_rescue"), record["proven_tip"], record["proven_tree"]
        ):
            raise Refusal("hold_release_stale", "rescue_changed")
        return
    if record.get("proven_rescue"):
        raise Refusal("hold_release_unknown", "rescue_missing")

    def probe(*args):
        left = 30 if deadline is None else min(30, deadline - time.monotonic())
        if left <= 0:
            raise Refusal("hold_lender", "dependency_census_unknown")
        result = run(["git", "--no-optional-locks", "-C", str(directory), *args], timeout=left)
        if result.returncode:
            raise Refusal("hold_release_unknown", "git_proof_unavailable")
        return result.stdout.strip()
    try:
        if probe("rev-parse", "HEAD") != record["proven_tip"]:
            raise Refusal("hold_release_stale", "head_mismatch")
        if probe("rev-parse", "HEAD^{tree}") != record["proven_tree"]:
            raise Refusal("hold_release_stale", "tree_mismatch")
        if probe("status", "--porcelain", "--untracked-files=all", "--ignore-submodules=none"):
            raise Refusal("hold_release_stale", "worktree_dirty")
    except subprocess.TimeoutExpired:
        # An observation that timed out is not a stale proof.
        raise Refusal("hold_lender", "dependency_census_unknown") from None


def excluded_opaque_task(process, census):
    """Contract v1.3: exact cgroup-v2 authority, narrowed by UID and argv."""
    def read(name):
        census.locate(process / name, "opaque_process_identity")
        census.check()
        return read_regular(process / name)

    try:
        uid = os.geteuid()
        status = read("status").decode("utf-8").splitlines()
        uids = [line.split()[1:] for line in status if line.startswith("Uid:")]
        if len(uids) != 1 or len(uids[0]) != 4 or any(not value.isdecimal() for value in uids[0]):
            return None
        if [int(value) for value in uids[0][:2]] != [uid, uid]:
            return None
        groups = read("cgroup").decode("utf-8").splitlines()
        if len(groups) != 1 or not groups[0].startswith("0::"):
            return None
        group = groups[0][3:]
        comm = read("comm").decode("utf-8").removesuffix("\n")
        argv = read("cmdline").split(b"\0")
        prefix = f"/user.slice/user-{uid}.slice/"
        if group == prefix + f"user@{uid}.service/init.scope":
            kind = "user_manager"
        elif group == prefix + f"user@{uid}.service/app.slice/gpg-agent.service":
            if any(arg == b"--homedir" or arg.startswith(b"--homedir=") for arg in argv):
                return None
            kind = "gpg_agent"
        elif re.fullmatch(re.escape(prefix) + r"session-[A-Za-z0-9]+\.scope", group):
            # tailscaled execs its SSH session child by absolute path (/usr/sbin/tailscaled);
            # only the final path component is compared, and only for equality.
            if not ((comm == "tailscaled" and argv[0].rsplit(b"/", 1)[-1] == b"tailscaled"
                     and argv[1:3] == [b"be-child", b"ssh"])
                    or (comm == "sshd" and argv[0].startswith(b"sshd:"))):
                return None
            kind = "ssh_session_daemon"
        else:
            return None
        return {"pid": int(process.name), "comm": comm, "class": kind}
    except (CensusLimit, ScanDeadline):
        raise
    except (OSError, ValueError, RuntimeError):
        return None


def process_stat(path):
    # comm may contain spaces, newlines and ')'. Fields after it start at 3.
    fields = read_regular(path / "stat").rpartition(b") ")[2].split()
    if len(fields) < 20 or not fields[19].isdigit():
        raise ValueError("invalid process stat")
    return fields[0], int(fields[19])


def process_identity(process, census):
    census.check()
    info = process.stat()
    start = None
    if info.st_uid == os.geteuid():
        try:
            _, start = process_stat(process)
        except (FileNotFoundError, PermissionError):
            # A partial proc view can still supply readable references.
            process.stat()
    return info.st_uid, info.st_ino, start


def all_tasks_ended(process, census):
    """A zombie leader can still have live siblings sharing the sandbox."""
    tasks = process / "task"
    census.enumerations.pop(tasks, None)
    seen = False
    ended = True
    try:
        for task in census.children(tasks):
            if not task.name.isdigit() or process_stat(task)[0] not in (b"Z", b"X"):
                ended = False
            seen = True
    except (CensusLimit, ScanDeadline):
        raise
    except (OSError, ValueError):
        return False
    return seen and ended


class VanishedProcessLink(ProcessLookupError):
    """Link ESRCH means the process vanished, but maps can return ESRCH with live siblings."""


def read_process_link(path):
    try:
        return os.readlink(path)
    except ProcessLookupError as exc:
        raise VanishedProcessLink from exc


def process_references(process, census, ignored_fds, identity):
    missing = 0
    for slot in ("cwd", "exe"):
        census.locate(process / slot, "read_process_link")
        census.check()
        try:
            yield read_process_link(process / slot)
        except FileNotFoundError:
            missing += 1
    fds = process / "fd"
    census.enumerations.pop(fds, None)
    saw_fd = False
    for fd in census.children(fds):
        saw_fd = True
        if process.name == str(os.getpid()) and fd.name in ignored_fds:
            continue
        try:
            yield read_process_link(fd)
        except FileNotFoundError:
            continue
    census.locate(process / "maps", "read_process_maps")
    census.check()
    for line in read_regular(process / "maps").decode("utf-8").splitlines():
        census.check()
        fields = line.split(None, 5)
        if len(fields) == 6:
            yield re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), fields[5])
    if missing == 2 and (identity[2] is not None or not saw_fd):
        # Some kernels expose empty fd/maps after the leader exits.
        census.locate(process, "missing_process_links")
        raise PermissionError(errno.EACCES, "missing cwd and exe")


def process_holders(census, ignored_fds, match, *, first=False):
    """Match one lane or collect all scratch names from the same procfs sweep."""
    holders = {}
    remaining = 2.0
    try:
        for process in census.children(Path("/proc")):
            if not process.name.isdigit():
                continue
            borrower = f"pid:{process.name}"
            previous = None
            while True:
                owned = None
                matches = set()
                try:
                    identity = process_identity(process, census)
                    owned = identity[0] == os.geteuid()
                    if identity != previous:
                        previous = identity
                        retry_until = None
                    try:
                        for value in process_references(process, census, ignored_fds, identity):
                            key = match(value.removesuffix(" (deleted)"))
                            if key:
                                matches.add(key)
                                if first:
                                    break
                    except VanishedProcessLink:
                        break
                    except (PermissionError, FileNotFoundError, ProcessLookupError) as exc:
                        if not owned:
                            raise
                        if isinstance(exc, PermissionError) and exc.errno not in (errno.EACCES, errno.EPERM):
                            raise
                        diagnostic = census.diagnostic(exc)
                        ended = all_tasks_ended(process, census)
                        excluded = None
                        if not ended and isinstance(exc, PermissionError):
                            excluded = excluded_opaque_task(process, census)
                        if process_identity(process, census) != identity:
                            continue
                        if ended:
                            census.ended_processes += 1
                            break
                        if excluded:
                            census.excluded_opaque.append(excluded)
                            # The exemption covers unreadable facets only.
                            for key in matches:
                                holders.setdefault(key, borrower)
                            break
                        now = time.monotonic()
                        if retry_until is None:
                            retry_until = min(now + 1.0, census.deadline)
                        delay = min(0.025, retry_until - now, remaining)
                        if delay <= 0:
                            return None, {"reason": "process_census_unknown", "borrower": borrower,
                                          "dependency_error": diagnostic}
                        time.sleep(delay)
                        remaining -= time.monotonic() - now
                        continue
                    if process_identity(process, census) != identity:
                        continue
                except (FileNotFoundError, ProcessLookupError):
                    break
                except (CensusLimit, ScanDeadline):
                    raise
                except (OSError, ValueError, RuntimeError) as exc:
                    if owned is not False:
                        return None, {"reason": "process_census_unknown", "borrower": borrower,
                                      "dependency_error": census.diagnostic(exc)}
                if first and matches:
                    return None, {"reason": "process_reference_inside", "borrower": borrower}
                for key in matches:
                    holders.setdefault(key, borrower)
                break
    except (OSError, ValueError, RuntimeError, ScanDeadline) as exc:
        return None, {"reason": "process_census_unknown", "dependency_error": census.diagnostic(exc)}
    return holders, None


def lane_live(paths, census, ignored_fds=()):
    def referenced(value):
        return value.startswith("/") and any(inside(Path(value), path) for path in paths)

    _, live = process_holders(census, ignored_fds, referenced, first=True)
    return live


def idle_lock(path, stack, apply, *, directory=False, create=False):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    if create:
        flags |= os.O_CREAT
    try:
        fd = os.open(path, flags, 0o600)
    except FileNotFoundError:
        if directory:
            raise
        return None
    stack.callback(os.close, fd)
    info = os.fstat(fd)
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if not expected(info.st_mode):
        raise Refusal("hold", "lock_not_regular")
    if sys.platform.startswith("linux"):
        if observed_lock_busy(info):
            raise Refusal("hold", "lock_busy")
        if not apply:
            return fd
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise Refusal("hold", "lock_busy") from None
    return fd


def idle_locks(directory, lane_key, stack, apply, *, ancestors=()):
    directory_locks = {directory, *ancestors}
    paths = [*reversed(ancestors), directory, directory / "job.lock", directory / ".lock"]
    if lane_key is not None:
        paths = [
            *(directory.parent / name for name in (
                ".reap.lock", ".reap-sweep.lock", f".lane-lock-{lane_key}", ".queue-publication.lock",
                f".lane-lease-{lane_key}.lock",
            )),
            *paths,
        ]
    held = set()
    for path in paths:
        # Coordinate with the lane producer before rechecking the sibling.
        fd = idle_lock(path, stack, apply, directory=path in directory_locks,
                       create=apply and path.parent == directory.parent and path != directory)
        if fd is not None:
            held.add(str(fd))
    return held


def idle_lane_lease(root, key):
    try:
        raw = read_regular(root / f".lane-live-{key}")
    except FileNotFoundError:
        return
    try:
        fields = dict(line.split("=", 1) for line in raw.decode("utf-8").splitlines())
        issued, expiry, pid = (int(fields[name]) for name in ("issued", "expiry", "pid"))
        released = fields.get("released", "0")
        if not (0 <= issued <= expiry and pid > 0 and released in {"0", "1"}):
            raise ValueError("invalid lease fields")
    except (KeyError, ValueError):
        raise Refusal("hold", "lane_lease_unknown") from None
    if Path(f"/proc/{pid}").exists() or (released == "0" and time.time() < expiry):
        raise Refusal("hold", "lane_lease_active")


def unlink_sandbox_base_sidecar(path):
    try:
        info = path.lstat()
        if stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid():
            path.unlink()
    except FileNotFoundError:
        pass


def remove_sandbox_base_sidecars(root, key):
    base = root / f"{SANDBOX_BASE_PREFIX}{key}"
    unlink_sandbox_base_sidecar(base)
    for path in root.glob(base.name + ".tmp.*"):
        unlink_sandbox_base_sidecar(path)


def reap_orphan_sandbox_base_sidecar(path, key):
    root = path.parent
    live_paths = (root / key, root / ".workbay-release" / f"{key}.json",
                  root / f".workbay-rescue-binding-{key}", root / f".workbay-rescue-custody-{key}.json")
    if any(os.path.lexists(live) for live in live_paths):
        return
    lock = root / f".lane-lock-{key}"
    with ExitStack() as stack:
        fd = idle_lock(lock, stack, True)
        if fd is None:
            return  # A base record is only published under an existing lane lock.
        held = os.fstat(fd)
        if held.st_uid != os.geteuid() or not os.path.samestat(held, lock.lstat()):
            return
        idle_lane_lease(root, key)
        if not any(os.path.lexists(live) for live in live_paths):
            unlink_sandbox_base_sidecar(path)


def idle_tree_size(directory, identity, cutoff, host, deadline):
    """Measure allocated bytes while checking age, ownership, custody and deletion boundaries."""
    root_stat = directory.lstat()
    if (root_stat.st_dev, root_stat.st_ino) != identity or not stat.S_ISDIR(root_stat.st_mode):
        raise Refusal("hold", "directory_changed")
    if root_stat.st_uid != os.geteuid():
        raise Refusal("hold", "foreign_owner")
    if root_stat.st_mtime >= cutoff:
        raise Refusal("hold", "fresh")
    mounts = set()
    if sys.platform.startswith("linux"):
        for line in Path("/proc/self/mountinfo").read_text(encoding="utf-8").splitlines():
            value = line.split()[4]
            mounts.add(re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), value))
    allocated, links = root_stat.st_blocks * 512, set()
    for parent_name, dirs, files, fd in os.fwalk(directory, follow_symlinks=False, onerror=_rescue_walk_error):
        if time.monotonic() >= deadline:
            raise Refusal("hold", "scan_deadline")
        parent = Path(parent_name)
        if parent == directory:
            opened = os.fstat(fd)
            if (opened.st_dev, opened.st_ino) != identity:
                raise Refusal("hold", "directory_changed")
        if parent_name in mounts or os.path.ismount(parent):
            raise Refusal("hold", "mount_boundary")
        object_fanout = re.fullmatch(r"[0-9a-f]{2}", parent.name)
        for name in chain(dirs, files):
            if time.monotonic() >= deadline:
                raise Refusal("hold", "scan_deadline")
            entry = os.stat(name, dir_fd=fd, follow_symlinks=False)
            path = parent / name
            if entry.st_dev != root_stat.st_dev or str(path) in mounts:
                raise Refusal("hold", "mount_boundary")
            if entry.st_uid != os.geteuid():
                raise Refusal("hold", "foreign_owner")
            marker = path.relative_to(directory).as_posix() if host else f"{parent.name}/{name}"
            if (name in IDLE_RETENTION_MARKERS or marker in CUSTODY_MARKERS
                    or (not host and (name in CUSTODY_MARKERS or name in {
                        ".workbay-release", ".workbay-source-provenance.json",
                    }))):
                raise Refusal("hold", "managed_retention_or_custody")
            if name == ".git" and (not host or not stat.S_ISDIR(entry.st_mode)):
                raise Refusal("hold", "source_custody_unknown")
            if not host and (name.endswith(".git") or (name == "HEAD" and git_store_markers(parent))):
                raise Refusal("hold", "source_custody_unknown")
            # Legacy mirrors may hold their only object copy outside the Git directory.
            loose_object_name = GIT_LOOSE_OBJECT_NAME.fullmatch(name)
            if not stat.S_ISDIR(entry.st_mode) and (
                name.endswith((".pack", ".idx", ".rev", ".bitmap")) or name == "multi-pack-index"
                or (parent.name == "info" and name in {"packs", "alternates"})
                or (loose_object_name and (
                    (object_fanout and len(name) in {38, 62})
                    or (stat.S_ISREG(entry.st_mode) and git_loose_object_header(name, entry, fd))
                ))
            ):
                raise Refusal("hold", "git_object_storage_present")
            if not host and name.lower().endswith((".patch", ".diff", ".bundle")):
                raise Refusal("hold", "unharvested_evidence")
            if parent.name == ".git" and name == "worktrees":
                raise Refusal("hold", "linked_worktrees")
            if entry.st_mtime >= cutoff:
                raise Refusal("hold", "fresh")
            if stat.S_ISREG(entry.st_mode):
                with open_bundle_candidate(name, dir_fd=fd) as stream:
                    if git_bundle_header(stream):
                        raise Refusal("hold", "unharvested_evidence")
            if not stat.S_ISDIR(entry.st_mode) and entry.st_nlink > 1:
                if entry.st_ino in links:
                    continue
                links.add(entry.st_ino)
            allocated += entry.st_blocks * 512
    return allocated


def idle_live(directory, deadline, ignored_fds, host):
    if sys.platform.startswith("linux"):
        # The shared sweep retries only the opaque PID within one wait budget.
        census = DependencyCensus(deadline)
        census.start()
        return lane_live([directory], census, ignored_fds)
    if host and sys.platform == "darwin":
        if inside(Path.cwd(), directory):
            return {"reason": "process_reference_inside"}
        # Exclude the reaper's own temporary lock descriptors.
        result = run(["lsof", "-nP", "-a", "-p", f"^{os.getpid()}", "+D", str(directory)],
                     timeout=max(0, deadline - time.monotonic()))
        if result.stderr or result.returncode not in (0, 1):
            return {"reason": "process_census_unknown"}
        return {"reason": "process_reference_inside"} if result.returncode == 0 else None
    return {"reason": "process_census_unknown"}


def extra_scratch_ancestors(directory, protected_roots, deadline, delete_stack=None):
    """Check enclosing owners and return the directories to lock during apply."""
    resolved = directory.resolve(strict=True)
    if resolved != directory:
        raise Refusal("hold", "unsafe_scan_root")
    jobs, *excluded = (path.resolve() for path in protected_roots)
    if any(inside(root, resolved) for root in (jobs, *excluded)) or any(inside(resolved, root) for root in excluded):
        raise Refusal("hold", "extra_scratch_managed_root")
    ancestors = []
    for ancestor in resolved.parents:
        if ancestor == ancestor.parent:
            break
        name = ancestor.name
        if (JOB_NAME.fullmatch(name) or IDLE_VM_NAME.fullmatch(name) or name == "workbay-sandbox"
                or name.startswith((".reclaiming-", VENV_PREFIX, CACHE_RECHECK_PREFIX))):
            raise Refusal("hold", "extra_scratch_managed_root")
        if terminal_unit_state(ancestor, deadline) is None:
            raise Refusal("hold", "enclosing_unit_active_or_unknown")
        ancestors.append(ancestor)
    # Check metadata after the unit queries so a published hold during a query
    # is visible. Keep existing enclosing locks through the destructive call.
    with ExitStack() as observations:
        for ancestor in ancestors:
            if any(os.path.lexists(ancestor / marker) for marker in IDLE_RETENTION_MARKERS | {".workbay-release"}):
                raise Refusal("hold", "enclosing_retention")
            if os.path.lexists(ancestor / "job.lock"):
                raise Refusal("hold", "enclosing_lock")
            if ancestor.name.endswith(".git") or git_store_markers(ancestor):
                raise Refusal("hold", "source_custody_unknown")
            idle_lock(ancestor / ".lock", delete_stack or observations, delete_stack is not None)
    return ancestors


def idle_retention(roots, category_for, *, apply=False, limit=10, deadline=None, jobs_root=None, sandbox_root=None,
                   idle_seconds=IDLE_SECONDS, extra_scratch_protected_roots=()):
    """Inventory and reclaim local legacy scratch using the same checks in both modes."""
    deadline = deadline if deadline is not None else time.monotonic() + CENSUS_TIMEOUT_SECONDS
    now = time.time()
    result = {"idle_seconds": idle_seconds, "categories": {}, "entries": [], "errors": []}
    for root in roots:
        try:
            if root.resolve() != root:
                raise Refusal("hold", "unsafe_scan_root")
            parent = root.lstat()
            directories = sorted(root.iterdir())
        except FileNotFoundError:
            continue
        except (OSError, Refusal, RuntimeError) as exc:
            result["errors"].append({"path": str(root), "reason": str(exc)})
            continue
        dependency_census = DependencyCensus(deadline, sandbox_root)
        for directory in directories:
            if root == sandbox_root and apply and limit > 0 and time.monotonic() < deadline:
                sidecar = SANDBOX_BASE_SIDECAR.fullmatch(directory.name)
                if sidecar:
                    try:
                        reap_orphan_sandbox_base_sidecar(directory, sidecar[1])
                    except (FileNotFoundError, Refusal):
                        continue
                    except OSError as exc:
                        result["errors"].append({"path": str(directory), "reason": str(exc)})
                    continue
            category = category_for(directory)
            if not category or directory.name.endswith(".git"):
                continue
            host = category in IDLE_HOST_CATEGORIES.values()
            row = {"path": str(directory), "category": category, "verdict": "held", "bytes": None}
            result["entries"].append(row)
            totals = result["categories"].setdefault(category, {
                "candidate_count": 0, "candidate_bytes": 0, "reclaimed_count": 0, "reclaimed_bytes": 0,
            })
            orphan = category == "orphan_venv"
            cutoff = now - (min(idle_seconds, IDLE_SECONDS) if orphan else idle_seconds)
            extra = category == "vm_extra_scratch"
            lane_key = directory.name.removeprefix(VENV_PREFIX).partition(".tmp.")[0] if orphan else directory.name
            fenced = orphan or root == sandbox_root
            unit_job = not host and not orphan
            sibling = root / lane_key
            release_record = root / ".workbay-release" / f"{lane_key}.json"
            try:
                initial = directory.lstat()
                if not stat.S_ISDIR(initial.st_mode):
                    raise Refusal("hold", "not_a_real_directory")
                if not host and (os.path.lexists(release_record) or any(
                    os.path.lexists(directory / name) for name in ("RETENTION.json", "RELEASE.json")
                )):
                    raise Refusal("hold", "managed_retention_or_custody")
                identity = initial.st_dev, initial.st_ino
                if initial.st_mtime >= cutoff:
                    raise Refusal("hold", "fresh")
                if time.monotonic() >= deadline:
                    raise Refusal("hold", "scan_deadline")
                ancestors = extra_scratch_ancestors(directory, extra_scratch_protected_roots, deadline) if extra else ()
                if unit_job and terminal_unit_state(directory, deadline) is None:
                    raise Refusal("hold", "unit_active_or_unknown")
                if orphan and os.path.lexists(sibling):
                    raise Refusal("hold", "lane_sibling_exists")
                row["bytes"] = idle_tree_size(directory, identity, cutoff, host, deadline)
                with ExitStack() as stack:
                    delete = apply and limit > 0
                    held = idle_locks(directory, lane_key if fenced else None, stack, delete, ancestors=ancestors)
                    if fenced:
                        idle_lane_lease(root, lane_key)
                    if orphan and os.path.lexists(sibling):
                        raise Refusal("hold", "lane_sibling_exists")
                    if not host and os.path.lexists(release_record):
                        raise Refusal("hold", "managed_retention_or_custody")
                    if jobs_root is not None and lenders(directory, jobs_root, deadline, dependency_census):
                        raise Refusal("hold", "native_dependency_borrowed")
                    live = idle_live(directory, deadline, held, host)
                    if live:
                        row.update(live)
                        continue
                    if delete:
                        if unit_job and terminal_unit_state(directory, deadline) is None:
                            raise Refusal("hold", "unit_active_or_unknown")
                        live = idle_live(directory, deadline, held, host)
                        if live:
                            row.update(live)
                            continue
                        if not shutil.rmtree.avoids_symlink_attacks:
                            raise Refusal("hold", "safe_delete_unavailable")
                        if extra:
                            # Hold the enclosing directory locks through deletion,
                            # including the parent locks used by allocate/adopt.
                            extra_scratch_ancestors(directory, extra_scratch_protected_roots, deadline, stack)
                        # Activity probes can outlast writes below the candidate root.
                        # Recheck custody under lock after every final probe.
                        size = idle_tree_size(directory, identity, cutoff, host, deadline)
                        if (size != row["bytes"] or (orphan and os.path.lexists(sibling))
                                or (not host and os.path.lexists(release_record))):
                            raise Refusal("hold", "directory_changed")
                        if not same_file_revision(directory.lstat(), initial):
                            raise Refusal("hold", "directory_changed")
                        current_parent = root.lstat()
                        if root.resolve() != root or (parent.st_dev, parent.st_ino) != (
                            current_parent.st_dev, current_parent.st_ino
                        ):
                            raise Refusal("hold", "unsafe_scan_root")
                    totals["candidate_count"] += 1
                    totals["candidate_bytes"] += row["bytes"]
                    row["verdict"] = "reclaimable"
                    if delete:
                        limit -= 1
                        try:
                            if host:
                                shutil.rmtree(directory)
                            else:
                                delete_tree(directory)
                        except (OSError, ForeignOwner) as exc:
                            result["errors"].append({"path": str(directory), "reason": str(exc)})
                            row.update(verdict="error", reason="delete_failed")
                            continue
                        totals["reclaimed_count"] += 1
                        totals["reclaimed_bytes"] += size
                        row["verdict"] = "reclaimed"
                        dependency_census = DependencyCensus(deadline, sandbox_root)
                        if root == sandbox_root and not orphan:
                            try:
                                remove_sandbox_base_sidecars(root, lane_key)
                            except OSError as exc:
                                result["errors"].append({"path": str(directory), "reason": str(exc)})
            except ScanDeadline:
                row["reason"] = "scan_deadline"
            except (OSError, Refusal, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
                row.update(verdict="held", reason=str(exc) or type(exc).__name__)
    return result


def extra_scratch_glob(value):
    try:
        pattern = Path(value).expanduser()
    except RuntimeError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from exc
    if (not pattern.is_absolute() or ".." in pattern.parts or any(c in str(pattern.parent) for c in "*?[]")
            or not pattern.name.startswith("workbay-") or "**" in pattern.name):
        raise argparse.ArgumentTypeError("expected an absolute WorkBay path with wildcards only in its workbay-* basename")
    return pattern


def idle_vm_retention(root, sandbox_root, *, unmarked_stale_hours=DEFAULT_UNMARKED_STALE_HOURS,
                      extra_scratch_globs=(), archive_root=None, **options):
    if unmarked_stale_hours < 1:
        raise Refusal("invalid_stale_hours", "unmarked scratch must be at least one hour old")
    sandbox = Path(sandbox_root or Path.home() / "workbay-sandbox").expanduser().absolute()
    state = state_root().resolve()
    archive = Path(archive_root or state / "archive").resolve()
    protected = (root, sandbox, state, archive)
    patterns = {}
    for value in extra_scratch_globs:
        pattern = extra_scratch_glob(value)
        patterns.setdefault(pattern.parent, []).append(pattern.name)

    def job_category(name):
        if IDLE_VM_NAME.fullmatch(name):
            return "vm_acx_train" if name.startswith("acx-train-") else "vm_workbay"
        if name.startswith(VENV_PREFIX) and len(name) > len(VENV_PREFIX):
            return "orphan_venv"
        return None

    def category_for(directory):
        parent, name = directory.parent, directory.name
        if any(inside(path, directory) for path in protected) or inside(directory, state) or inside(directory, archive):
            return None
        if name.startswith(CACHE_RECHECK_PREFIX):
            # Rollback-only cache staging (e.g. a lane key matching IDLE_GATE_NAME)
            # is never idle scratch; only recover_cache_recheck_orphans touches it.
            return None
        if parent in (root, sandbox):
            category = job_category(name)
            if category:
                return category
            if parent == sandbox and IDLE_GATE_NAME.fullmatch(name):
                return "vm_gate"
        if name != "workbay-" and any(fnmatchcase(name, pattern) for pattern in patterns.get(parent, ())):
            return "vm_extra_scratch"
        return None

    roots = dict.fromkeys((root, sandbox, *patterns))
    return idle_retention(roots, category_for, jobs_root=root, sandbox_root=sandbox,
                          idle_seconds=unmarked_stale_hours * 3600, extra_scratch_protected_roots=protected, **options)


def report_idle_candidates(scanned, idle):
    """Reflect idle eligibility for unmarked jobs also present in the job inventory."""
    eligible = {row["path"] for row in idle["entries"] if row["verdict"] in {"reclaimable", "reclaimed"}}
    for row in scanned["entries"]:
        if row["reason"] == "retention_missing" and row["path"] in eligible:
            row.update(verdict="reclaimable", reason="unmarked_stale")
            scanned["counts"]["hold_unmarked"] -= 1
            scanned["counts"]["reclaimable"] += 1


def idle_host_retention(root, *, apply=False):
    def category(directory):
        name = directory.name
        return next((value for prefix, value in IDLE_HOST_CATEGORIES.items()
                     if name.startswith(prefix) and len(name) > len(prefix)), None)

    return idle_retention([Path(root).resolve()], category, apply=apply)


# ---------------------------------------------------------------------------
# Ephemeral /tmp scratch (state machine ephemeral_tmp_scratch)
# ---------------------------------------------------------------------------
# docs/specs/tla/EphemeralTmpScratchReclaim.tla models one candidate:
#   absent -> active_unit | foreign_or_held | exited_eligible -> reclaiming -> reclaimed
# Candidates come from a strict allowlist, never a bare /tmp glob: a workbay-run-*
# directory (the per-lane TMPDIR remote_agent.sh creates) or an owned directory
# whose producer stamped .workbay-scratch. No other /tmp entry is opened,
# measured or deleted [SECD-05]. The receipt never folds "did not look" into
# "nothing eligible" [OBS-08].
TMP_SCRATCH_ROOT = Path("/tmp")  # noqa: S108 - fixed host scratch root; this arm creates no temp files
TMP_SCRATCH_PREFIX = "workbay-run-"
TMP_SCRATCH_MARKER = ".workbay-scratch"
# Other daemons' private /tmp state is never opened, not even to look for a marker.
TMP_SCRATCH_NEVER = ("systemd-private-", ".s.PGSQL", "swifttc", "acm-tools")
TMP_SCRATCH_LANE_KEY = re.compile(r"[A-Za-z0-9._-]+")
# Exactly the names this arm mints when it moves a candidate out of the live namespace.
TMP_SCRATCH_TOMBSTONE = re.compile(r"\.workbay-tmp-reclaim-(?P<pid>[0-9]{1,10})-[0-9a-f]{16}\Z")
# A stamped tree opted in to reclaim; an unmarked workbay-run-* waits the unmarked window.
TMP_SCRATCH_MARKED_IDLE_SECONDS = IDLE_SECONDS
TMP_SCRATCH_MAX_SCAN = 8192
TMP_SCRATCH_MARKER_CAP = 4096
TMP_SCRATCH_SAMPLE_CAP = 32
# status() gives this arm (and, separately, the unit probe) an allowance after its
# shared 30 s budget, so both stay inside the doctor's 60 s kill.
TMP_SCRATCH_STATUS_SECONDS = 10
# Typed holds. hold_active_unit is the model's active_unit state; every other
# hold is foreign_or_held.
TMP_SCRATCH_HOLDS = (
    "hold_active_unit", "hold_foreign_owner", "hold_open_fd", "hold_symlink", "hold_recent_unmarked",
    "hold_recent", "hold_probe_degraded", "hold_unsafe_entry", "hold_deadline",
)
LANE_UNIT_PREFIXES = ("workbay-lane-", "grok-lane-")
QUEUE_PATH_UNIT = "workbay-lane-queue.path"
_TMP_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


class TmpScratchHold(Exception):
    """A candidate failed a proof; ``reason`` is one of TMP_SCRATCH_HOLDS."""

    def __init__(self, reason, detail=None):
        super().__init__(detail or reason)
        self.reason, self.detail = reason, detail


def host_tmp_scratch_root(root):
    """TMP_SCRATCH_ROOT and the user manager are host-global: only a pass over the invoking
    user's own home reaches them, so a pass rooted anywhere else (every fixture) never does."""
    try:
        home = Path(pwd.getpwuid(os.geteuid()).pw_dir).resolve()
        return TMP_SCRATCH_ROOT if Path(root).expanduser().resolve() == home else None
    except (KeyError, OSError, RuntimeError):
        return None


def tmp_scratch_scope(root, tmp_scratch_root):
    """``auto`` follows host_tmp_scratch_root; None is off; a path is explicit."""
    if tmp_scratch_root == "auto":
        return host_tmp_scratch_root(root)
    return None if tmp_scratch_root is None else Path(tmp_scratch_root)


def tmp_scratch_root_arg(value):
    if value in {"auto", "off"}:
        return None if value == "off" else value
    path = Path(value).expanduser()
    if not path.is_absolute():
        raise argparse.ArgumentTypeError("expected auto, off or an absolute directory")
    return path


def list_active_units(deadline=None):
    """Live user-manager units, or None when the manager cannot prove the set."""
    timeout = UNIT_QUERY_TIMEOUT_SECONDS
    if deadline is not None:
        timeout = min(timeout, deadline - time.monotonic())
    if timeout <= 0:
        return None
    try:
        result = run(["systemctl", "--user", "list-units", "--all", "--plain", "--no-legend", "--no-pager"],
                     timeout=timeout)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    units = set()
    for line in result.stdout.splitlines():
        fields = line.split(None, 4)
        if not fields:
            continue
        if len(fields) < 4:
            return None  # A row this parser cannot read proves nothing.
        if fields[2] not in {"inactive", "failed"}:
            units.add(fields[0])
    return frozenset(units)


def lane_unit_live(key, units):
    """The first live unit a lane key names: its scope, -sv scope or -job-* service."""
    for unit in sorted(units):
        stem = unit.rpartition(".")[0] or unit
        for prefix in LANE_UNIT_PREFIXES:
            rest = stem[len(prefix):] if stem.startswith(prefix) else None
            if rest is not None and (rest == key or rest.startswith(f"{key}-")):
                return unit
    return None


def pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def check_queue_path_health(deadline=None, unit=QUEUE_PATH_UNIT):
    """Observe the lane queue path unit. A failed unit (for example
    unit-start-limit-hit) alarms; an unreadable manager is reported, never read as healthy."""
    health = {"unit": unit, "load_state": None, "active_state": None, "sub_state": None, "result": None,
              "alarm": None}
    timeout = UNIT_QUERY_TIMEOUT_SECONDS
    if deadline is not None:
        timeout = min(timeout, deadline - time.monotonic())
    if timeout <= 0:
        return {**health, "reason": "deadline"}
    try:
        result = run(["systemctl", "--user", "show", "-p", "LoadState", "-p", "ActiveState", "-p", "SubState",
                      "-p", "Result", unit], timeout=timeout)
    except FileNotFoundError:
        return {**health, "reason": "systemctl_unavailable"}
    except (OSError, subprocess.TimeoutExpired):
        return {**health, "reason": "systemctl_failed"}
    if result.returncode != 0:
        return {**health, "reason": "manager_unavailable"}
    properties = dict(line.split("=", 1) for line in result.stdout.splitlines() if "=" in line)
    if "LoadState" not in properties or "ActiveState" not in properties:
        return {**health, "reason": "unparseable"}
    health.update(load_state=properties["LoadState"], active_state=properties["ActiveState"],
                  sub_state=properties.get("SubState"), result=properties.get("Result"))
    if health["active_state"] == "failed":
        health["alarm"] = "queue_path_failed"
    return health


def tmp_scratch_marker(dfd, uid):
    """Fields of a stamped .workbay-scratch, None when absent; any other shape holds."""
    try:
        fd = os.open(TMP_SCRATCH_MARKER, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=dfd)
    except FileNotFoundError:
        return None
    except OSError as exc:
        reason = "hold_symlink" if exc.errno == errno.ELOOP else "hold_unsafe_entry"
        raise TmpScratchHold(reason, "marker_unsafe") from None
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise TmpScratchHold("hold_unsafe_entry", "marker_not_regular")
        if info.st_uid != uid:
            raise TmpScratchHold("hold_foreign_owner", "marker_foreign_owner")
        data = stream.read(TMP_SCRATCH_MARKER_CAP + 1)
    if len(data) > TMP_SCRATCH_MARKER_CAP:
        raise TmpScratchHold("hold_unsafe_entry", "marker_too_large")
    fields = {}
    for line in data.decode("utf-8", "replace").splitlines():
        key, separator, value = line.partition("=")
        if separator:
            fields.setdefault(key.strip(), value.strip())
    return fields


def _tmp_walk_error(error):
    raise error


def tmp_scratch_tree(dfd, uid, deadline, *, skip=()):
    """(allocated bytes, newest content mtime, root mtime) of an owned tree, walked by
    descriptor without following a symlink. ``skip`` names top-level entries this
    arm itself touched (the .lock it takes before a delete)."""
    top = os.fstat(dfd)
    allocated, newest, links = top.st_blocks * 512, 0.0, set()
    for parent, dirs, files, fd in os.fwalk(".", dir_fd=dfd, follow_symlinks=False, onerror=_tmp_walk_error):
        for name in chain(dirs, files):
            if time.monotonic() >= deadline:
                raise TmpScratchHold("hold_deadline", "scan_deadline")
            if parent == "." and name in skip:
                continue
            entry = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if entry.st_dev != top.st_dev:
                raise TmpScratchHold("hold_unsafe_entry", "mount_boundary")
            if entry.st_uid != uid:
                raise TmpScratchHold("hold_foreign_owner", "foreign_entry_inside")
            newest = max(newest, entry.st_mtime)
            if not stat.S_ISDIR(entry.st_mode) and entry.st_nlink > 1:
                if entry.st_ino in links:
                    continue
                links.add(entry.st_ino)
            allocated += entry.st_blocks * 512
    return allocated, newest, top.st_mtime


def tmp_scratch_foreign_bytes(path, deadline):
    """Visible allocated bytes of a foreign tree; False when part of it stayed unread."""
    complete, total, links = True, 0, set()

    def unreadable(_error):
        nonlocal complete
        complete = False

    try:
        total = path.lstat().st_blocks * 512
        for _parent, dirs, files, fd in os.fwalk(path, follow_symlinks=False, onerror=unreadable):
            for name in chain(dirs, files):
                if time.monotonic() >= deadline:
                    return total, False
                try:
                    entry = os.stat(name, dir_fd=fd, follow_symlinks=False)
                except OSError:
                    complete = False
                    continue
                if not stat.S_ISDIR(entry.st_mode) and entry.st_nlink > 1:
                    if entry.st_ino in links:
                        continue
                    links.add(entry.st_ino)
                total += entry.st_blocks * 512
    except OSError:
        return total, False
    return total, complete


def tmp_scratch_mounts(tmp_root):
    """Mount points strictly inside tmp_root; None when Linux cannot prove the set."""
    if not sys.platform.startswith("linux"):
        return frozenset()  # st_dev still refuses a crossing inside each walk.
    try:
        lines = Path("/proc/self/mountinfo").read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    points = set()
    for line in lines:
        fields = line.split()
        if len(fields) < 5:
            return None
        point = Path(re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), fields[4]))
        if tmp_root in point.parents:
            points.add(point)
    return frozenset(points)


def tmp_scratch_holders(tmp_root, census, ignored_fds=()):
    """One /proc sweep: {top-level name under tmp_root: borrower} for every name a live
    process references, or (None, diagnostic) when the census cannot prove the set.

    Same facets (cwd, exe, fds, maps) and opaque-task contract as lane_live, so one
    sweep classifies every candidate; a delete still rechecks its own tree afresh.
    """
    prefix = f"{tmp_root}/"

    def scratch_name(value):
        if value.startswith(prefix):
            return value[len(prefix):].split("/", 1)[0]
        return None

    holders, live = process_holders(census, ignored_fds, scratch_name)
    return holders, live["dependency_error"] if live else None


def tmp_scratch_lock(dfd, stack, *, acquire):
    """Probe (or, before a delete, take) the tree's own .lock, which the lane launcher
    holds for the whole agent run: contention is a live owner, never waited on [RES-21]."""
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | (os.O_CREAT if acquire else 0)
    try:
        fd = os.open(".lock", flags, 0o600, dir_fd=dfd)
    except FileNotFoundError:
        return None
    except OSError as exc:
        reason = "hold_symlink" if exc.errno == errno.ELOOP else "hold_unsafe_entry"
        raise TmpScratchHold(reason, "lock_unsafe") from None
    stack.callback(os.close, fd)
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode):
        raise TmpScratchHold("hold_unsafe_entry", "lock_not_regular")
    if not acquire and sys.platform.startswith("linux"):
        try:
            busy = observed_lock_busy(info)
        except (OSError, ValueError):
            raise TmpScratchHold("hold_probe_degraded", "lock_census_unknown") from None
        if busy:
            raise TmpScratchHold("hold_open_fd", "lock_busy")
        return fd
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise TmpScratchHold("hold_open_fd", "lock_busy") from None
    return fd


class TmpScratchPass:
    """One bounded inventory or reclaim pass over the allowlisted entries of a tmp root."""

    def __init__(self, root, root_fd, uid, units, *, apply, limit, deadline, unmarked_idle, marked_idle,
                 fixed_units):
        self.root, self.root_fd, self.uid, self.units = root, root_fd, uid, units
        self.apply, self.limit, self.deadline = apply, limit, deadline
        self.idle = {True: marked_idle, False: unmarked_idle}
        self.fixed_units = fixed_units
        self.mounts = tmp_scratch_mounts(root)
        self.degraded = set()
        if units is None:
            self.degraded.add("unit_probe_unknown")
        if self.mounts is None:
            self.degraded.add("mountinfo_unreadable")
        self.holds = Counter()
        self.foreign = []
        self._holders = self._census_diagnostic = None
        self._census_ran = False
        self.receipt = {
            "examined_entries": 0, "examined_candidates": 0, "eligible_count": 0, "eligible_bytes": 0,
            "reclaimed_count": 0, "reclaimed_bytes": 0, "remaining_eligible": 0, "tombstones_finished": 0,
            "tombstones_pending": 0, "entries": [], "entries_truncated": False, "errors": [],
        }

    def sample(self, row):
        if len(self.receipt["entries"]) < TMP_SCRATCH_SAMPLE_CAP:
            self.receipt["entries"].append(row)
        else:
            self.receipt["entries_truncated"] = True

    def holders(self, ignored):
        if not self._census_ran:
            self._census_ran = True
            census = DependencyCensus(self.deadline)
            census.start()
            self._holders, self._census_diagnostic = tmp_scratch_holders(self.root, census, ignored)
            if self._holders is None:
                self.degraded.add("process_census_unknown")
        return self._holders

    @staticmethod
    def lane_keys(name, marker):
        """Every lane a candidate names. The marker sits in the agent-writable TMPDIR, so its
        lane_key adds to a workbay-run-<key> name and never replaces it: a rewritten marker
        cannot steer the active-unit guard to another lane [SECD-05]."""
        keys = []
        if name.startswith(TMP_SCRATCH_PREFIX) and len(name) > len(TMP_SCRATCH_PREFIX):
            keys.append(name[len(TMP_SCRATCH_PREFIX):])
        stamped = (marker or {}).get("lane_key")
        if stamped and stamped not in keys:
            keys.append(stamped)
        if not keys or not all(TMP_SCRATCH_LANE_KEY.fullmatch(key) for key in keys):
            raise TmpScratchHold("hold_active_unit", "lane_key_unknown")
        return tuple(keys)

    def require_unit_exited(self, keys, marker, units):
        if units is None:
            raise TmpScratchHold("hold_active_unit", "unit_probe_unknown")
        for key in keys:
            unit = lane_unit_live(key, units)
            if unit is not None:
                raise TmpScratchHold("hold_active_unit", unit)
        pid = (marker or {}).get("pid", "")
        if pid:
            if not pid.isdecimal() or not 0 < int(pid) < 2**31:
                raise TmpScratchHold("hold_unsafe_entry", "marker_pid_invalid")
            if pid_alive(int(pid)):
                raise TmpScratchHold("hold_active_unit", "owner_pid_live")

    def classify(self, name, info, named, row, stack):
        """Return the open tree fd and its marker once every proof holds, None off the allowlist."""
        if named:
            self.receipt["examined_candidates"] += 1
            if stat.S_ISLNK(info.st_mode):
                raise TmpScratchHold("hold_symlink", "candidate_symlink")
            if not stat.S_ISDIR(info.st_mode):
                raise TmpScratchHold("hold_unsafe_entry", "not_a_directory")
            if info.st_uid != self.uid:
                self.foreign.append(name)
                raise TmpScratchHold("hold_foreign_owner", f"uid:{info.st_uid}")
        try:
            dfd = os.open(name, _TMP_DIR_FLAGS, dir_fd=self.root_fd)
        except OSError as exc:
            if not named:
                return None
            reason = "hold_symlink" if exc.errno == errno.ELOOP else "hold_unsafe_entry"
            raise TmpScratchHold(reason, "candidate_unopenable") from None
        stack.callback(os.close, dfd)
        opened = os.fstat(dfd)
        try:
            if (opened.st_dev, opened.st_ino) != (info.st_dev, info.st_ino):
                raise TmpScratchHold("hold_unsafe_entry", "directory_changed")
            marker = tmp_scratch_marker(dfd, self.uid)
        except TmpScratchHold:
            if not named:
                self.receipt["examined_candidates"] += 1
            raise
        if not named:
            if marker is None:
                return None
            self.receipt["examined_candidates"] += 1
        row["lane_key"] = (marker or {}).get("lane_key") or (name[len(TMP_SCRATCH_PREFIX):] if named else "")
        keys = self.lane_keys(name, marker)
        self.require_unit_exited(keys, marker, self.units)
        if self.mounts is None:
            raise TmpScratchHold("hold_probe_degraded", "mountinfo_unreadable")
        if any(inside(point, self.root / name) for point in self.mounts):
            raise TmpScratchHold("hold_unsafe_entry", "mount_boundary")
        size, newest, top_mtime = tmp_scratch_tree(dfd, self.uid, self.deadline)
        row["bytes"] = size
        if max(newest, top_mtime) >= time.time() - self.idle[marker is not None]:
            raise TmpScratchHold("hold_recent" if marker is not None else "hold_recent_unmarked")
        found = self.holders({str(dfd)})
        if found is None:
            raise TmpScratchHold("hold_probe_degraded", "process_census_unknown")
        if name in found:
            raise TmpScratchHold("hold_open_fd", found[name])
        with ExitStack() as probe:
            tmp_scratch_lock(dfd, probe, acquire=False)
        row["state"] = "exited_eligible"
        return dfd, marker, keys

    def reclaim(self, name, row, dfd, marker, keys, initial):
        """Re-take every proof under the tree's own lock, move the tree out of the live
        namespace, then delete it: check and act share one lock [CON-11]."""
        with ExitStack() as stack:
            lock = tmp_scratch_lock(dfd, stack, acquire=True)
            fresh = tmp_scratch_marker(dfd, self.uid)
            if (fresh is None) != (marker is None):
                raise TmpScratchHold("hold_unsafe_entry", "marker_changed")
            units = self.fixed_units if self.fixed_units is not None else list_active_units(self.deadline)
            # A marker rewritten since classification adds its lane; it never drops one.
            keys = tuple(dict.fromkeys((*keys, *self.lane_keys(name, fresh))))
            self.require_unit_exited(keys, fresh, units)
            live = idle_live(self.root / name, self.deadline, {str(dfd), str(lock)}, True)
            if live and live.get("reason") == "process_reference_inside":
                raise TmpScratchHold("hold_open_fd", live.get("borrower"))
            if live:
                raise TmpScratchHold("hold_probe_degraded", "process_census_unknown")
            size, newest, _ = tmp_scratch_tree(dfd, self.uid, self.deadline, skip={".lock"})
            if newest >= time.time() - self.idle[marker is not None]:
                raise TmpScratchHold("hold_recent" if marker is not None else "hold_recent_unmarked",
                                     "changed_under_lock")
            if not shutil.rmtree.avoids_symlink_attacks:
                raise TmpScratchHold("hold_unsafe_entry", "safe_delete_unavailable")
            current = os.stat(name, dir_fd=self.root_fd, follow_symlinks=False)
            if (current.st_dev, current.st_ino) != (initial.st_dev, initial.st_ino):
                raise TmpScratchHold("hold_unsafe_entry", "directory_changed")
            tombstone = f".workbay-tmp-reclaim-{os.getpid()}-{secrets.token_hex(8)}"
            os.rename(name, tombstone, src_dir_fd=self.root_fd, dst_dir_fd=self.root_fd)
            row["state"] = "reclaiming"
            moved = os.stat(tombstone, dir_fd=self.root_fd, follow_symlinks=False)
            if (moved.st_dev, moved.st_ino) != (initial.st_dev, initial.st_ino):
                # Whatever was swapped in is put back if its name is still free; never deleted here.
                try:
                    os.stat(name, dir_fd=self.root_fd, follow_symlinks=False)
                except FileNotFoundError:
                    os.rename(tombstone, name, src_dir_fd=self.root_fd, dst_dir_fd=self.root_fd)
                    row["state"] = "foreign_or_held"
                raise TmpScratchHold("hold_unsafe_entry", "directory_changed")
        delete_tree(self.root / tombstone)
        row.update(state="reclaimed", bytes=size)
        return size

    def tombstone(self, name, match):
        """Finish a tree an earlier pass moved out of the live namespace but did not delete."""
        try:
            info = os.stat(name, dir_fd=self.root_fd, follow_symlinks=False)
        except FileNotFoundError:
            return
        pid = int(match["pid"])
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != self.uid or not 0 < pid < 2**31:
            return  # Not a tree this arm minted.
        if pid == os.getpid() or pid_alive(pid) or not (self.apply and self.limit > 0):
            self.receipt["tombstones_pending"] += 1
            return
        self.limit -= 1
        try:
            delete_tree(self.root / name)
        except (OSError, Refusal) as exc:
            self.receipt["errors"].append({"name": name, "reason": str(exc) or type(exc).__name__})
            self.degraded.add("tombstone_incomplete")
            self.receipt["tombstones_pending"] += 1
            return
        self.receipt["tombstones_finished"] += 1

    def entry(self, name):
        if name.startswith(TMP_SCRATCH_NEVER):
            return
        match = TMP_SCRATCH_TOMBSTONE.fullmatch(name)
        if match:
            self.tombstone(name, match)
            return
        try:
            info = os.stat(name, dir_fd=self.root_fd, follow_symlinks=False)
        except FileNotFoundError:
            return
        named = name.startswith(TMP_SCRATCH_PREFIX) and len(name) > len(TMP_SCRATCH_PREFIX)
        if not named and not (stat.S_ISDIR(info.st_mode) and info.st_uid == self.uid):
            return  # Off the allowlist: only an owned real directory may opt in with a marker.
        row = {"name": name, "state": "foreign_or_held", "reason": None, "detail": None, "bytes": None}
        try:
            with ExitStack() as stack:
                proven = self.classify(name, info, named, row, stack)
                if proven is None:
                    return
                if not (self.apply and self.limit > 0):
                    self.receipt["eligible_count"] += 1
                    self.receipt["eligible_bytes"] += row["bytes"]
                    self.receipt["remaining_eligible"] += bool(self.apply)
                    self.sample(row)
                    return
                self.limit -= 1
                size = self.reclaim(name, row, *proven, info)
            self.receipt["eligible_count"] += 1
            self.receipt["eligible_bytes"] += size
            self.receipt["reclaimed_count"] += 1
            self.receipt["reclaimed_bytes"] += size
        except TmpScratchHold as hold:
            row.update(reason=hold.reason, detail=hold.detail)
            if row["state"] == "reclaiming":
                self.degraded.add("tombstone_restore_failed")
            else:
                row["state"] = "active_unit" if hold.reason == "hold_active_unit" else "foreign_or_held"
            self.holds[hold.reason] += 1
            if hold.reason in {"hold_probe_degraded", "hold_deadline"} or hold.detail == "unit_probe_unknown":
                self.degraded.add(hold.detail or hold.reason)
        except (OSError, Refusal, ScanDeadline, ValueError, RuntimeError) as exc:
            if row["state"] == "reclaiming":
                self.degraded.add("delete_failed")
                row["reason"] = "delete_failed"
                self.receipt["errors"].append({"name": name, "reason": str(exc) or type(exc).__name__})
            else:
                row.update(state="foreign_or_held", reason="hold_unsafe_entry", detail=type(exc).__name__)
                self.holds["hold_unsafe_entry"] += 1
        self.sample(row)

    def finish(self):
        foreign_bytes, unmeasured = 0, 0
        for name in self.foreign:
            measured, complete = tmp_scratch_foreign_bytes(self.root / name, self.deadline)
            foreign_bytes += measured
            unmeasured += not complete
        receipt = self.receipt
        receipt.update(
            held_counts=dict(sorted(self.holds.items())),
            unexamined_foreign_count=len(self.foreign),
            unexamined_foreign_bytes=foreign_bytes,
            unexamined_foreign_unmeasured=unmeasured,
            degraded_reasons=sorted(self.degraded),
        )
        if self._census_diagnostic:
            receipt["process_census"] = self._census_diagnostic
        receipt["status"] = ("degraded" if self.degraded
                             else "ok" if receipt["eligible_count"] else "examined_nothing_eligible")
        return receipt


def tmp_scratch_scan_names(root_fd):
    """Prioritize recovery and named scratch before directories that might carry a marker."""
    tombstones, runs, others = [], [], []
    with os.scandir(root_fd) as entries:
        for entry in entries:
            name = entry.name
            if name.startswith(TMP_SCRATCH_NEVER):
                continue
            if TMP_SCRATCH_TOMBSTONE.fullmatch(name):
                tombstones.append(name)
            elif name.startswith(TMP_SCRATCH_PREFIX):
                runs.append(name)
            else:
                try:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                except FileNotFoundError:
                    continue
                except OSError:
                    pass  # Unknown type: leave the decision to TmpScratchPass.entry.
                others.append(name)
    return sorted(tombstones) + sorted(runs) + sorted(others)


def reclaim_ephemeral_tmp_scratch(tmp_root=TMP_SCRATCH_ROOT, active_units=None, current_uid=None, apply=False,
                                  deadline=None, *, limit=10, unmarked_stale_hours=DEFAULT_UNMARKED_STALE_HOURS,
                                  marked_idle_seconds=TMP_SCRATCH_MARKED_IDLE_SECONDS,
                                  max_scan=TMP_SCRATCH_MAX_SCAN):
    """Inventory (default) or reclaim dead WorkBay scratch directly under ``tmp_root``.

    Candidates are allowlisted ``workbay-run-*`` trees and owned trees stamped
    ``.workbay-scratch``. A candidate is held while its lane's unit or stamped
    owner pid lives, while any process references it, while it or anything in it
    is younger than its idle window, or when it, its marker or anything inside is
    foreign or a symlink. ``active_units`` (a set of unit names) fixes the
    manager snapshot; None probes ``systemctl --user`` before classification and
    again under the lock before every delete. Each pass inspects at most
    ``max_scan`` names, deletes at most ``limit`` trees and stops at ``deadline``.

    ``status`` is ``ok`` (something eligible), ``examined_nothing_eligible`` (a
    complete pass found nothing) or ``degraded`` (a probe could not prove its
    answer, the pass stopped early or a delete failed; ``degraded_reasons`` says
    which): a pass that could not look is never reported as a clean zero [OBS-08].
    """
    deadline = deadline if deadline is not None else time.monotonic() + CENSUS_TIMEOUT_SECONDS
    uid = os.geteuid() if current_uid is None else current_uid
    head = {"schema": "workbay/ephemeral-tmp-scratch@1", "root": str(tmp_root), "apply": bool(apply),
            "limit": limit}
    try:
        resolved = Path(tmp_root).resolve(strict=True)
        root_fd = os.open(resolved, _TMP_DIR_FLAGS)
    except (OSError, RuntimeError) as exc:
        return {**head, "status": "degraded", "degraded_reasons": ["root_unreadable"], "examined_entries": 0,
                "examined_candidates": 0, "eligible_count": 0, "eligible_bytes": 0, "reclaimed_count": 0,
                "reclaimed_bytes": 0, "held_counts": {}, "unexamined_foreign_count": 0,
                "unexamined_foreign_bytes": 0, "unexamined_foreign_unmeasured": 0,
                "errors": [{"name": str(tmp_root), "reason": type(exc).__name__}]}
    try:
        units = frozenset(active_units) if active_units is not None else list_active_units(deadline)
        scan = TmpScratchPass(resolved, root_fd, uid, units, apply=apply, limit=limit, deadline=deadline,
                              unmarked_idle=unmarked_stale_hours * 3600, marked_idle=marked_idle_seconds,
                              fixed_units=None if active_units is None else units)
        names = tmp_scratch_scan_names(root_fd)
        if len(names) > max_scan:
            scan.degraded.add("scan_truncated")
            names = names[:max_scan]
        for name in names:
            if time.monotonic() >= deadline:
                scan.degraded.add("scan_deadline")
                break
            scan.receipt["examined_entries"] += 1
            scan.entry(name)
        return {**head, "root": str(resolved), **scan.finish()}
    finally:
        os.close(root_fd)


def codemap_cache_groups(cache_fd, census):
    """Group SQLite sidecars and nested staging copies with their owner."""
    groups = {}
    with os.scandir(cache_fd) as entries:
        for entry in entries:
            census.check()
            name = entry.name
            if name.startswith("_config.db"):
                continue
            base = CODEMAP_COMPANION.sub("", name)
            stage = CODEMAP_STAGE.fullmatch(base)
            if stage:
                outer = stage["outer"]
                names = groups.setdefault(outer, set())
                names.update(stem + suffix for stem in (outer, base) for suffix in (*CODEMAP_DB_SUFFIXES, ".lock"))
            elif not name.endswith(".lock") and base.endswith(".db") and (
                ".stage." not in base or CODEMAP_EPHEMERAL_DB.fullmatch(base)
            ):
                groups.setdefault(base, {base + suffix for suffix in CODEMAP_DB_SUFFIXES})
    return groups


def codemap_cache_snapshot(cache_fd, names, census):
    snapshot = {}
    for name in names:
        census.check()
        try:
            snapshot[name] = os.lstat(name, dir_fd=cache_fd)
        except FileNotFoundError:
            continue
    return snapshot


def codemap_root_missing(root):
    if not isinstance(root, str) or not root.startswith("/"):
        return False
    try:
        os.lstat(root)
    except (FileNotFoundError, NotADirectoryError):
        return True
    except (OSError, ValueError):
        return False
    return False


def codemap_orphan_roots(cache_fd, base, snapshot, census):
    """Return absent project roots only when the main DB gives conclusive evidence."""
    try:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(base, flags, dir_fd=cache_fd), "rb") as stream:
            fd = stream.fileno()
            expected = snapshot[base]
            opened = os.fstat(fd)
            if not stat.S_ISREG(opened.st_mode) or not same_file_revision(opened, expected):
                return ()
            header = stream.read(20)
            if header[:16] != b"SQLite format 3\x00" or header[18:20] not in (b"\x01\x01", b"\x02\x02"):
                return ()
            # Immutable reads omit recovery journals and uncheckpointed WAL pages.
            journal = snapshot.get(base + "-journal")
            wal = snapshot.get(base + "-wal")
            if (journal and journal.st_size) or (wal and wal.st_size and header[18:20] == b"\x02\x02"):
                return ()

            cache_revision = os.fstat(cache_fd)
            uri = f"file:/proc/self/fd/{fd}?mode=ro&immutable=1"
            with closing(sqlite3.connect(uri, uri=True, timeout=0.1)) as db:
                # SQLite canonicalizes the procfs path before reopening the file.
                sqlite_path = db.execute("PRAGMA database_list").fetchone()[2]
                if not same_file_revision(os.lstat(sqlite_path), expected):
                    return ()
                if not db.execute("SELECT 1 FROM pragma_table_list('projects') WHERE type = 'table'").fetchone():
                    return ()
                # Reject oversized tables before spending probes from the shared census budget.
                rows = db.execute(
                    "SELECT name, root_path FROM projects LIMIT ?", (CODEMAP_ORPHAN_MAX_PROJECT_ROWS + 1,)
                ).fetchall()
                if len(rows) > CODEMAP_ORPHAN_MAX_PROJECT_ROWS:
                    return ()
                real_roots = {}
                missed_prefixes = set()
                missed_suffix = "::missed"
                for name, root_path in rows:
                    census.check()
                    if not isinstance(name, str) or not name:
                        return ()
                    if name.endswith(missed_suffix) and root_path == "":
                        missed_prefixes.add(name[:-len(missed_suffix)])
                        continue
                    if not codemap_root_missing(root_path):
                        return ()
                    # A conflicting name would hide a root from the final recheck.
                    if name in real_roots and real_roots[name] != root_path:
                        return ()
                    real_roots[name] = root_path
                if not real_roots or not missed_prefixes.issubset(real_roots):
                    return ()
                if (same_file_revision(os.fstat(fd), expected)
                        and same_file_revision(os.lstat(sqlite_path), expected)
                        and same_file_revision(os.fstat(cache_fd), cache_revision)):
                    return list(real_roots.values())
    except (OSError, sqlite3.Error):
        return ()
    return ()


def codemap_cache_open_files(identities, census):
    """Match visible procfs handles by inode, including alternate path spellings."""
    opened = set()
    opaque = False
    for process in census.children(Path("/proc")):
        if not process.name.isdigit():
            continue
        try:
            for fd in census.children(process / "fd"):
                census.check()
                try:
                    info = fd.stat()
                except (FileNotFoundError, ProcessLookupError):
                    continue
                identity = info.st_dev, info.st_ino
                if identity in identities:
                    opened.add(identity)
        except (FileNotFoundError, ProcessLookupError):
            continue
        except PermissionError:
            # A kernel write lease will check handles hidden by procfs permissions.
            opaque = True
    return opened, opaque


def codemap_cache_lease(cache_fd, name, expected, stack):
    """Exclude SQLite opens, including those from unreadable or newly started PIDs."""
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=cache_fd)
    stack.callback(os.close, fd)
    opened = os.fstat(fd)
    if not stat.S_ISREG(opened.st_mode) or not same_file_revision(opened, expected):
        raise Refusal("hold", "entry_changed")
    # Use a per-file notification with an ignored default and observe pending
    # lease breaks with F_GETLEASE before unlinking.
    try:
        fcntl.fcntl(fd, fcntl.F_SETSIG, signal.SIGURG)
        fcntl.fcntl(fd, fcntl.F_SETLEASE, fcntl.F_WRLCK)
    except BlockingIOError:
        raise Refusal("hold", "open_fd") from None
    except OSError:
        raise Refusal("hold", "file_lease_unavailable") from None
    return fd


def codemap_cache_recheck(cache, cache_info, cache_fd, names, expected, leases, census):
    census.check()
    current_cache = cache.lstat()
    if (current_cache.st_uid != os.geteuid() or not os.path.samestat(current_cache, cache_info)
            or cache.resolve(strict=True) != cache):
        raise Refusal("hold", "unsafe_cache_directory")
    if any(fcntl.fcntl(fd, fcntl.F_GETLEASE) != fcntl.F_WRLCK for fd in leases):
        raise Refusal("hold", "open_fd")
    current = codemap_cache_snapshot(cache_fd, names, census)
    if current.keys() != expected.keys() or any(
        not same_file_revision(current[name], info) for name, info in expected.items()
    ):
        raise Refusal("hold", "entry_changed")


def reclaim_codemap_cache(home, *, apply=False, idle_seconds=DEFAULT_CODEMAP_CACHE_IDLE_SECONDS,
                          max_files=DEFAULT_CODEMAP_CACHE_MAX_FILES):
    """Reclaim only stale, rebuildable CBM files under the specified home."""
    if idle_seconds < 1 or max_files < 0:
        raise Refusal("invalid_codemap_cache_options", "cache idle seconds must be positive and max files nonnegative")
    home = Path(home).expanduser().absolute()
    cache = home / ".cache" / "codebase-memory-mcp"
    result = {
        "path": str(cache), "idle_seconds": idle_seconds, "max_files": max_files,
        "candidate_count": 0, "candidate_bytes": 0, "reclaimed_count": 0, "reclaimed_bytes": 0,
        "entries": [], "errors": [],
    }
    if not sys.platform.startswith("linux"):
        return {**result, "reason": "procfs_unavailable"}
    cutoff = time.time() - idle_seconds
    census = DependencyCensus()
    census.start()
    uid = os.geteuid()
    with ExitStack() as stack:
        try:
            if home.resolve(strict=True) != home:
                raise Refusal("hold", "unsafe_cache_directory")
            flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            parent_fd = None
            for name in (home, ".cache", "codebase-memory-mcp"):
                parent_fd = os.open(name, flags, dir_fd=parent_fd)
                stack.callback(os.close, parent_fd)
            cache_fd = parent_fd
            cache_info = os.fstat(cache_fd)
            if cache_info.st_uid != uid:
                raise Refusal("hold", "foreign_cache_owner")
            if apply and max_files:
                fcntl.flock(cache_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            groups = codemap_cache_groups(cache_fd, census)
        except FileNotFoundError:
            return result
        except BlockingIOError:
            return {**result, "reason": "cache_busy"}
        except CensusLimit:
            return {**result, "reason": "scan_deadline" if census.cap_hit != "probes" else "scan_probe_limit"}
        except (OSError, Refusal, RuntimeError) as exc:
            return {**result, "reason": str(exc) if isinstance(exc, Refusal) else "unsafe_cache_directory"}

        eligible = []
        identities = set()
        for group, names in sorted(groups.items()):
            named = CODEMAP_EPHEMERAL_DB.fullmatch(group) or CODEMAP_STAGE.fullmatch(group)
            try:
                # Remove the DB before its sidecars and keep producer locks until last.
                ordered = sorted(names, key=lambda name: (name.endswith(".lock"), name))
                snapshot = codemap_cache_snapshot(cache_fd, ordered, census)
            except CensusLimit:
                return {**result, "reason": "scan_deadline" if census.cap_hit != "probes" else "scan_probe_limit"}
            except OSError:
                if named:
                    result["entries"].append({"name": group, "verdict": "held", "reason": "stat_failed"})
                continue
            if not snapshot:
                continue
            if any(not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_dev != cache_info.st_dev
                   for info in snapshot.values()):
                reason = "unsafe_file"
            elif any(info.st_uid != uid for info in snapshot.values()):
                reason = "foreign_owner"
            elif any(info.st_mtime >= cutoff for name, info in snapshot.items() if CODEMAP_COMPANION.search(name)):
                reason = "fresh_companion"
            elif any(info.st_mtime >= cutoff for info in snapshot.values()):
                reason = "fresh"
            else:
                reason = None
            roots = ()
            if not named:
                if reason or group not in snapshot:
                    continue
                try:
                    roots = codemap_orphan_roots(cache_fd, group, snapshot, census)
                except CensusLimit:
                    return {**result, "reason": "scan_deadline" if census.cap_hit != "probes" else "scan_probe_limit"}
                if not roots:
                    continue
            rows = {
                name: {"name": name, "verdict": "held", "bytes": info.st_blocks * 512}
                for name, info in snapshot.items()
            }
            result["entries"].extend(rows.values())
            if reason is None:
                eligible.append((names, snapshot, rows, roots))
                identities.update((info.st_dev, info.st_ino) for info in snapshot.values())
                continue
            for row in rows.values():
                row["reason"] = reason

        if not eligible:
            return result
        try:
            opened, opaque = codemap_cache_open_files(identities, census)
        except (CensusLimit, OSError):
            for _, _, rows, _ in eligible:
                for row in rows.values():
                    row["reason"] = "process_census_unknown"
            return {**result, "reason": "process_census_unknown"}

        remaining = max_files
        for names, snapshot, rows, roots in eligible:
            try:
                if any((info.st_dev, info.st_ino) in opened for info in snapshot.values()):
                    raise Refusal("hold", "open_fd")
                delete = apply and len(rows) <= remaining
                with ExitStack() as custody:
                    leases = []
                    if delete or opaque:
                        for name, info in snapshot.items():
                            census.check()
                            leases.append(codemap_cache_lease(cache_fd, name, info, custody))
                    codemap_cache_recheck(cache, cache_info, cache_fd, names, snapshot, leases, census)
                    for root in roots:
                        census.check()
                        if not codemap_root_missing(root):
                            raise Refusal("hold", "orphan_root_unverified")
                    result["candidate_count"] += len(rows)
                    result["candidate_bytes"] += sum(row["bytes"] for row in rows.values())
                    for row in rows.values():
                        row["verdict"] = "reclaimable"
                        if not delete and len(rows) > remaining:
                            row["reason"] = "file_budget"
                    if not delete:
                        continue
                    remaining -= len(rows)
                    expected = snapshot.copy()
                    for name, row in rows.items():
                        codemap_cache_recheck(cache, cache_info, cache_fd, names, expected, leases, census)
                        try:
                            os.unlink(name, dir_fd=cache_fd)
                        except OSError as exc:
                            row.update(verdict="error", reason="unlink_failed")
                            result["errors"].append({"name": name, "reason": exc.strerror})
                            raise Refusal("hold", "family_unlink_failed") from None
                        del expected[name]
                        row["verdict"] = "reclaimed"
                        result["reclaimed_count"] += 1
                        result["reclaimed_bytes"] += row["bytes"]
            except (OSError, Refusal, RuntimeError, CensusLimit) as exc:
                if isinstance(exc, CensusLimit):
                    reason = "scan_probe_limit" if census.cap_hit == "probes" else "scan_deadline"
                else:
                    reason = str(exc) if isinstance(exc, Refusal) else "entry_changed"
                for row in rows.values():
                    if row["verdict"] in {"held", "reclaimable"}:
                        row.update(verdict="held", reason=reason)
    return result


def lane_assess(record, root, jobs_root, deadline=None, assessment=None):
    census = DependencyCensus(deadline, sandbox_root=root)
    dependency_probes = None
    try:
        lane_revalidate(record, root, deadline)
        paths = [Path(p) for p in record["paths"]]
        borrowers = set()
        try:
            for path in paths:
                borrowers.update(lenders(path, jobs_root, deadline, census, excluding=paths))
        except (DependencyError, ScanDeadline) as exc:
            return "hold_lender", {"reason": "dependency_census_unknown",
                                   "dependency_error": getattr(exc, "diagnostic", census.diagnostic(exc))}
        dependency_probes = census.probes
        if borrowers:
            return "hold_lender", {"reason": "native_dependency_borrowed", "lends_to": sorted(borrowers),
                                   "borrower": ", ".join(sorted(borrowers))}
        live = lane_live(paths, census)
        if live:
            return "hold_live", {**live, "excluded_opaque": census.excluded_opaque,
                                 "ended_processes": census.ended_processes}
        return None
    finally:
        if assessment is not None:
            assessment.update(excluded_opaque=census.excluded_opaque, ended_processes=census.ended_processes,
                              probes=census.probes,
                              dependency_probes=census.probes if dependency_probes is None else dependency_probes,
                              cap_hit=census.cap_hit, probe_cap=census.probe_cap)


def lane_pending_release_paths(*, completing_intent=None, deadline=None):
    def check_deadline():
        if deadline is not None and time.monotonic() >= deadline:
            raise Refusal("hold_recovery", "scan_deadline")

    check_deadline()
    try:
        intents = os.scandir(state_root())
    except FileNotFoundError:
        check_deadline()
        return
    with intents:
        for entry in intents:
            check_deadline()
            if not fnmatchcase(entry.name, "pending-*.json"):
                continue
            intent = Path(entry.path)
            if intent == completing_intent:
                continue
            try:
                data = json.loads(read_regular(intent))
            except FileNotFoundError:
                continue
            if not isinstance(data, dict):
                raise ValueError("invalid pending reclaim intent")
            release = data.get("lane_release_record")
            if isinstance(release, str):
                yield release
    check_deadline()


def lane_release_pending(record, *, completing_intent=None):
    with closing(lane_pending_release_paths(completing_intent=completing_intent)) as paths:
        return str(record) in paths


def lane_cleanup_record(receipt, completing_intent):
    # All names were validated before their durable intents were published.
    # The record is the last thing removed, including during recovery.
    if receipt.get("lane_sandbox_key") and not any(os.path.lexists(p) for p in receipt["lane_release_paths"]):
        record = Path(receipt["lane_release_record"])
        # A failed deletion can leave other tombstones whose live names are gone.
        if lane_release_pending(record, completing_intent=completing_intent):
            return
        try:
            if json.loads(read_regular(record)) != receipt["lane_release_proof"]:
                return  # A writer has published a newer release for the same key.
        except FileNotFoundError:
            return
        root = record.parent.parent
        remove_sandbox_base_sidecars(root, receipt["lane_sandbox_key"])
        fsync_dir(root)
        record.unlink()
        fsync_dir(record.parent)


def recover_cache_recheck_orphans(sandbox_root, summary=None):
    """Roll an orphaned rollback-only cache staging dir back to its live name.

    remote_agent.sh stages .venv-lane-<key> as .cache-recheck-<key>-<nonce>
    before its post-rename reference recheck and always renames it back unless
    that recheck passes. A crash between leaves the staging name behind. Under
    the canonical sandbox locks, taken non-blocking (a busy lock means a live
    cache pass or lane owns it), the only action is the rollback rename, and
    only when the live name is absent. Nothing here ever deletes either name.
    """
    sandbox_root = Path(sandbox_root)
    rolled_back, held, busy = [], [], []
    try:
        entries = sorted(sandbox_root.iterdir())
    except FileNotFoundError:
        entries = []
    except OSError as exc:
        # Unreadable root: nothing is touched; the hold is reported, not raised.
        entries = []
        held.append({"tombstone": None, "key": None, "reason": str(exc) or type(exc).__name__})
    for staging in entries:
        match = CACHE_RECHECK_TOMBSTONE.fullmatch(staging.name)
        if not match:
            continue
        key = match["key"]
        if "/" in key or key in {".", ".."} or staging.parent != sandbox_root:
            continue
        try:
            info = staging.lstat()
            if not stat.S_ISDIR(info.st_mode):
                continue  # Never follow a symlink or touch a non-directory.
            if info.st_uid != os.geteuid():
                # The same owner fence as every other cache path: a foreign
                # staging dir is never renamed into this user's live name.
                held.append({"tombstone": staging.name, "key": key, "reason": "staging_owner_unknown"})
                continue
            with ExitStack() as stack:
                for name in CACHE_KEY_LOCKS:
                    idle_lock(sandbox_root / name.format(key=key), stack, True, create=True)
                current = staging.lstat()
                if not stat.S_ISDIR(current.st_mode):
                    held.append({"tombstone": staging.name, "key": key, "reason": "staging_not_directory"})
                    continue
                if current.st_uid != os.geteuid():
                    held.append({"tombstone": staging.name, "key": key, "reason": "staging_owner_unknown"})
                    continue
                live = sandbox_root / f"{VENV_PREFIX}{key}"
                if os.path.lexists(live):
                    # Two candidate caches: only an owner can decide; delete neither.
                    held.append({"tombstone": staging.name, "key": key,
                                 "reason": "ambiguous_cache_recheck_orphan"})
                    if summary is not None:
                        lane_hold(summary, key, "hold_recovery", "ambiguous_cache_recheck_orphan",
                                  tombstone=staging.name)
                    continue
                # Producers create .venv-lane-<key> only under .lane-lock-<key>,
                # held here, so the live name cannot appear before this rename.
                os.rename(staging, live)
                fsync_dir(sandbox_root)
                rolled_back.append(staging.name)
        except FileNotFoundError:
            continue  # A concurrent owner already restored or consumed it.
        except Refusal as exc:
            # A busy lock is a live cache pass or lane: retry next pass, no
            # alarm. An irregular lock path is an anomaly and is held.
            row = {"tombstone": staging.name, "key": key, "reason": str(exc) or exc.kind}
            (busy if lock_contended(exc) else held).append(row)
        except (OSError, ValueError) as exc:
            # ValueError: an unparseable /proc/locks line in observed_lock_busy.
            held.append({"tombstone": staging.name, "key": key, "reason": str(exc) or type(exc).__name__})
    if summary is not None:
        if rolled_back:
            summary.setdefault("cache_recheck_rolled_back", []).extend(rolled_back)
        if held:
            summary.setdefault("cache_recheck_held", []).extend(held)
        if busy:
            summary.setdefault("cache_recheck_busy", []).extend(busy)
    return rolled_back


def recover_venv_reclaiming_tombstones(sandbox_root, state, summary, limit, budget, retry_failed=False):
    """Finish remote_agent.sh cache delete tombstones under the sandbox root.

    remote_agent.sh renames .cache-recheck-<key>-<nonce> to
    .reclaiming-venv-lane-<key>-<nonce> only after its post-rename reference
    recheck passed, then deletes it without writing a pending-*.json intent. A
    crash inside that rmtree leaves the tombstone, which recover() never visits
    under the sandbox root. Under the canonical key locks, taken non-blocking (a
    busy lock means a live reaper or lane owns it), finish the delete. Only an
    owned real directory is removed; .cache-recheck-* is never touched here.
    There is no intent-backed retry backoff, so retry_failed changes nothing.
    """
    del retry_failed  # every pass retries; nothing is deferred
    sandbox_root = Path(sandbox_root)
    held, busy, remaining = [], [], []
    try:
        entries = sorted(sandbox_root.iterdir())
    except FileNotFoundError:
        entries = []
    except OSError as exc:
        entries = []
        held.append({"tombstone": None, "key": None, "reason": str(exc) or type(exc).__name__})
    for tomb in entries:
        match = VENV_RECLAIMING_TOMBSTONE.fullmatch(tomb.name)
        if not match:
            continue
        key = match["key"]
        if summary["recovered"] >= limit:
            remaining.append(tomb.name)
            continue
        deleting = False
        try:
            info = tomb.lstat()
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
                continue  # Never follow a symlink or touch a foreign or non-directory entry.
            with ExitStack() as stack:
                for name in CACHE_KEY_LOCKS:
                    idle_lock(sandbox_root / name.format(key=key), stack, True, create=True)
                current = tomb.lstat()
                if (current.st_dev, current.st_ino) != (info.st_dev, info.st_ino) or not stat.S_ISDIR(current.st_mode):
                    held.append({"tombstone": tomb.name, "key": key, "reason": "tombstone_changed"})
                    continue
                allocated, measurement_error = budget.size(tomb)
                receipt = {
                    "root": str(sandbox_root),
                    "tombstone": tomb.name,
                    "basename": f"{VENV_PREFIX}{key}",
                    "owner": None,
                    "released_at": None,
                    "bytes_freed": allocated,
                    "archive": None,
                    "sha256": None,
                    "skipped_evidence": [],
                    "reclaim_id": f"{sandbox_root}/{tomb.name}",
                    **({"measurement_error": measurement_error} if measurement_error else {}),
                }
                deleting = True
                delete_tree(tomb)
                fsync_dir(sandbox_root)
                append_receipt(state, receipt)
        except FileNotFoundError:
            continue  # A concurrent reaper already finished it.
        except ForeignOwner as exc:
            summary.setdefault("recover_failed", []).append(tomb.name)
            summary.setdefault("recover_blocked_foreign_owner", []).append(exc.diagnostic)
            lane_hold(summary, key, "hold_recovery", "delete_failed", tombstone=tomb.name)
            continue
        except Refusal as exc:
            # A busy lock: a live owner decides; retry next pass without an
            # alarm. An irregular lock path is an anomaly and is held.
            row = {"tombstone": tomb.name, "key": key, "reason": str(exc) or exc.kind}
            (busy if lock_contended(exc) else held).append(row)
            continue
        except (OSError, ValueError) as exc:
            # Only a failure inside the delete itself is a recover_failed
            # tombstone; a lock or /proc/locks probe failure is a hold.
            if deleting and os.path.lexists(tomb):
                summary.setdefault("recover_failed", []).append(tomb.name)
                lane_hold(summary, key, "hold_recovery", "delete_failed", tombstone=tomb.name)
            held.append({"tombstone": tomb.name, "key": key, "reason": str(exc) or type(exc).__name__})
            continue
        summary["recovered"] += 1
        summary.setdefault("venv_tombstones_recovered", []).append(tomb.name)
        count_freed(summary, receipt)
    if held:
        summary.setdefault("venv_tombstones_held", []).extend(held)
    if busy:
        summary.setdefault("venv_tombstones_busy", []).extend(busy)
    return remaining


def cache_recovery_census(sandbox_root):
    """Read-only count of rollback-only staging dirs and unfinished cache tombstones."""
    counts = {"cache_recheck_orphans": 0, "venv_reclaiming_tombstones": 0}
    try:
        with os.scandir(sandbox_root) as stream:
            for entry in stream:
                if CACHE_RECHECK_TOMBSTONE.fullmatch(entry.name):
                    counts["cache_recheck_orphans"] += 1
                elif VENV_RECLAIMING_TOMBSTONE.fullmatch(entry.name):
                    counts["venv_reclaiming_tombstones"] += 1
    except OSError:
        pass  # An absent or unreadable root reports nothing here; status never raises.
    return counts


def recover_lane_sandboxes(root, state, summary, limit, budget, retry_failed):
    recover_cache_recheck_orphans(root, summary)
    # After the rollback pass, which never deletes: then finish verified tombstones.
    remaining = recover_venv_reclaiming_tombstones(root, state, summary, limit, budget, retry_failed)
    groups = {}
    for intent in state.glob("pending-*.json"):
        receipt = json.loads(read_regular(intent))
        if receipt.get("root") == str(root) and receipt.get("lane_sandbox_key"):
            groups.setdefault(receipt["lane_sandbox_key"], []).append((intent, receipt))
    for key, group in sorted(groups.items()):
        try:
            with ExitStack() as stack:
                lane_locks(root, key, stack, False)
                proof = group[0][1]
                # A crash can interrupt the batch of renames. Before deletion has
                # begun every path still exists under one of its two names. Put
                # those names back, then perform the full validation/census again.
                if any(os.path.lexists(path) for path in proof["lane_release_paths"]):
                    if json.loads(read_regular(Path(proof["lane_release_record"]))) != proof["lane_release_proof"]:
                        raise Refusal("hold_recovery", "release_changed_during_recovery")
                    for _, receipt in group:
                        live, tomb = root / receipt["basename"], root / receipt["tombstone"]
                        if os.path.lexists(live) == os.path.lexists(tomb):
                            raise Refusal("hold_recovery", "ambiguous_partial_rename")
                        found = live if os.path.lexists(live) else tomb
                        info = found.lstat()
                        if [info.st_dev, info.st_ino] != receipt["source_identity"]:
                            raise Refusal("hold_recovery", "recovery_path_changed")
                    for _, receipt in group:
                        live, tomb = root / receipt["basename"], root / receipt["tombstone"]
                        if os.path.lexists(tomb):
                            os.rename(tomb, live)
                            fsync_dir(root)
                    for intent, _ in group:
                        intent.unlink()
                    fsync_dir(state)
                else:
                    remaining += recover(root, state, summary, limit, budget, retry_failed,
                                         intents_only=True, only_key=key)
        except (OSError, Refusal) as exc:
            lane_hold(summary, key, getattr(exc, "kind", "hold_recovery"), str(exc))
    return remaining


def lane_sandboxes(root, jobs_root, summary, *, read_only=False, deadline=None, budget=None, limit=10):
    records, error = sandbox_records(root)
    if not records and error is None:
        return
    lane_fields(summary)
    summary["lane_sandbox_released"] = max(summary["lane_sandbox_released"], len(records))
    reclaimed_before = summary["lane_sandbox_reclaimed"]["count"]
    if error:
        lane_hold(summary, ".workbay-release", "hold_release_invalid", error)
        return
    pending_releases = None
    pending_census_hold = None
    for record_path in records:
        key = record_path.stem
        assessment = {"key": key, "excluded_opaque": [], "ended_processes": 0,
                      "probes": 0, "dependency_probes": 0, "cap_hit": None}
        summary["lane_sandbox_assessments"].append(assessment)
        try:
            if read_only and deadline is not None and time.monotonic() >= deadline:
                raise Refusal("hold_recovery", "scan_deadline")
            with ExitStack() as stack:
                flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
                root_fd = os.open(root, flags)
                stack.callback(os.close, root_fd)
                release_dir = record_path.parent.name
                release_fd = os.open(release_dir, flags, dir_fd=root_fd)
                stack.callback(os.close, release_fd)
                if os.fstat(release_fd).st_mode & 0o077:
                    raise ValueError("release namespace is not private")
                record, raw, revision = lane_record(record_path, root, release_fd)
                absent = lane_targets_absent(record, root_fd)
                lane_locks(root, key, stack, read_only, root_fd=root_fd)
                # The writer uses these locks too. Do not act on a replaced record.
                locked_raw, locked_revision = read_regular_snapshot(record_path.name, dir_fd=release_fd)
                if locked_raw != raw or not same_file_revision(revision, locked_revision):
                    raise Refusal("hold_release_invalid", "release_changed")
                if not absent and lane_targets_absent(record, root_fd):
                    raise Refusal("hold_release_invalid", "release_path_changed")
                # A pending deletion can leave every live name absent while its
                # tombstone still needs the release for recovery.
                if absent and read_only:
                    if pending_releases is None and pending_census_hold is None:
                        try:
                            pending_releases = set(lane_pending_release_paths(deadline=deadline))
                        except Refusal as exc:
                            pending_census_hold = (exc.kind, str(exc))
                        except (OSError, ValueError) as exc:
                            pending_census_hold = ("hold_release_invalid", type(exc).__name__)
                    if pending_census_hold is not None:
                        raise Refusal(*pending_census_hold)
                    pending = str(record_path) in pending_releases
                else:
                    pending = absent and lane_release_pending(record_path)
                if pending:
                    raise Refusal("hold_recovery", "release_recovery_pending")
                namespace = os.lstat(release_dir, dir_fd=root_fd)
                if (not os.path.samestat(root.lstat(), os.fstat(root_fd))
                        or not os.path.samestat(namespace, os.fstat(release_fd)) or namespace.st_mode & 0o077):
                    raise Refusal("hold_release_invalid", "release_namespace_changed")
                current = os.lstat(record_path.name, dir_fd=release_fd)
                if not stat.S_ISREG(current.st_mode) or not same_file_revision(current, locked_revision):
                    raise Refusal("hold_release_invalid", "release_changed")
                if absent:
                    # Recheck companions under the lane locks after the pending-intent census.
                    if not lane_targets_absent(record, root_fd):
                        raise Refusal("hold_release_invalid", "release_path_changed")
                    if read_only:
                        assessment.update(decision="absent_target_retirable", reason="release_target_absent")
                    else:
                        os.unlink(record_path.name, dir_fd=release_fd)
                        try:
                            os.fsync(release_fd)
                        except OSError as exc:
                            raise LaneReleaseSyncError(
                                exc.errno,
                                f"release directory fsync failed after unlink, durability uncertain ({exc.strerror})",
                                str(record_path),
                            ) from exc
                        assessment.update(decision="retired_absent_target", reason="release_target_absent")
                        summary["lane_sandbox_release_retired"] += 1
                    continue
                hold = lane_assess(record, root, jobs_root, deadline, assessment)
                if hold:
                    kind, detail = hold
                    assessment.update(decision=kind, **detail)
                    lane_hold(summary, key, kind, **detail)
                    continue
                assessment.update(decision="reclaimable", reason="release_revalidated")
                if read_only:
                    continue
                if summary["lane_sandbox_reclaimed"]["count"] - reclaimed_before >= limit:
                    summary["remaining"].append(key)
                    continue
                paths = [Path(value) for value in record["paths"]]
                identities = [path.lstat() for path in paths]
                sizes = [budget.size(path) for path in paths]
                hold = lane_assess(record, root, jobs_root, deadline, assessment)
                if hold:
                    kind, detail = hold
                    assessment.update(decision=kind, **detail)
                    lane_hold(summary, key, kind, **detail)
                    continue
                for path, identity in zip(paths, identities):
                    current = path.lstat()
                    if (current.st_dev, current.st_ino) != (identity.st_dev, identity.st_ino):
                        raise Refusal("hold_release_invalid", "release_path_changed")
                pending = []
                for path, identity, (allocated, measurement_error) in zip(paths, identities, sizes):
                    tomb = root / f".reclaiming-{path.name}-{os.getpid()}"
                    if os.path.lexists(tomb):
                        raise Refusal("hold_release_invalid", "tombstone_exists")
                    reclaim_id = f"{root}/{tomb.name}/{utc_now()}"
                    receipt = {
                        "root": str(root), "tombstone": tomb.name, "basename": path.name,
                        "owner": record["owner"], "released_at": record["released_at"],
                        "bytes_freed": allocated, "reclaim_id": reclaim_id,
                        "lane_sandbox_key": key, "lane_sandbox_count": int(path.name == key),
                        "lane_release_record": str(record_path), "lane_release_paths": record["paths"],
                        "lane_release_proof": record,
                        "source_identity": [identity.st_dev, identity.st_ino],
                        "excluded_opaque": assessment["excluded_opaque"],
                        "ended_processes": assessment["ended_processes"],
                    }
                    if measurement_error:
                        receipt["measurement_error"] = measurement_error
                    intent = state_root() / f"pending-{hashlib.sha256(reclaim_id.encode()).hexdigest()}.json"
                    atomic_json(intent, receipt)
                    pending.append((path, tomb, intent, receipt))
                # All paths disappear from their live names before any deletion.
                for path, tomb, _, _ in pending:
                    resource_operation("rename", os.rename, path, tomb)
                    fsync_dir(root)
                for _, tomb, intent, receipt in pending:
                    try:
                        finish_delete(tomb, state_root(), intent, receipt)
                    except ForeignOwner as exc:
                        request_owner_repair(tomb, intent, receipt, exc, summary)
                        continue
                    except OSError:
                        summary["recover_failed"].append(tomb.name)
                        lane_hold(summary, key, "hold_recovery", "delete_failed", tombstone=tomb.name)
                        continue
                    count_freed(summary, receipt)
        except Refusal as exc:
            assessment.update(decision=exc.kind, reason=str(exc))
            lane_hold(summary, key, exc.kind, str(exc))
            if exc.kind == "hold_release_stale" and not read_only:
                record_path.unlink(missing_ok=True)
                fsync_dir(record_path.parent)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            # Post-unlink sync failures must reach the pass error handler.
            # Unexpected termination during deletion must leave intents for recovery.
            if isinstance(exc, (LaneReleaseSyncError, RuntimeError)):
                raise
            lane_hold(summary, key, "hold_release_invalid", type(exc).__name__)
            assessment.update(decision="hold_release_invalid", reason=type(exc).__name__)


def scan(root=None, read_only=False, deadline=None, sandbox_root=None, lease_released=None):
    """Classify every job dir; past a monotonic deadline, report the rest unclassified."""
    root = Path(root or Path.home()).expanduser().resolve()
    rows = []
    census = DependencyCensus(deadline, sandbox_root)
    for child in sorted(root.iterdir()):
        if child.name in EXCLUDED or child.name.endswith(".git") or not JOB_NAME.fullmatch(child.name):
            continue
        if deadline is not None and time.monotonic() >= deadline:
            # Unclassified is never reclaimable; apply scans without a deadline.
            rows.append(
                {
                    "basename": child.name,
                    "path": str(child),
                    "lends_to": [],
                    "verdict": "unclassified",
                    "reason": "scan_deadline",
                }
            )
            continue
        rows.append(classify(child, root, read_only=read_only, deadline=deadline, dependency_census=census,
                             lease_released=lease_released))
    counts = dict.fromkeys(VERDICTS, 0)
    counts.update(Counter(row["verdict"] for row in rows))
    blocked = blocked_foreign_owners(root)
    diagnostics = dependency_diagnostics(rows, census)
    return {"root": str(root), "entries": rows, "counts": counts,
            "health": "degraded" if blocked or diagnostics.get("dependency_census") else "ok",
            "recover_blocked_foreign_owner": blocked, **diagnostics}


def inventory_held_jobs(root=None, *, deadline, limit=100):
    """Bounded, read-only held-job census for Fleet, using our own classifier.

    Keep only the oldest N rows in memory. Count completeness is independent of
    row truncation: a complete census may have an exact total and a short list.
    Neither unclassified entries nor failed discovery prove an empty job root.
    No lease observation, release, lock acquisition, measurement walk or apply.
    """
    root = Path(root or Path.home())
    limit = min(100, max(1, limit))
    count, scanned = 0, 0
    quality, reason = "exact", None
    census = DependencyCensus(deadline)

    def incomplete(why):
        nonlocal quality, reason
        quality = "lower_bound"
        reason = why

    selected = []
    try:
        if time.monotonic() >= deadline:
            raise ScanDeadline
        with os.scandir(root) as entries:
            for entry in entries:
                if time.monotonic() >= deadline:
                    raise ScanDeadline
                if entry.name in EXCLUDED or not JOB_NAME.fullmatch(entry.name):
                    continue
                try:
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                    info = entry.stat(follow_symlinks=False)
                except OSError:
                    incomplete("job_scan")
                    continue
                path = Path(entry.path)
                row = classify(
                    path, root, read_only=True, deadline=deadline, dependency_census=census, explain_borrowers=False
                )
                scanned += 1
                if row["verdict"] == "unclassified":
                    incomplete(row["reason"])
                    continue
                if not row["verdict"].startswith("hold_"):
                    continue
                count += 1
                # Identity is producer metadata, never guessed from a basename.
                row["identity_sources"] = {}
                for name in ("RETENTION.json", "spec.json"):
                    try:
                        value = json.loads(read_regular(path / name))
                        if not isinstance(value, dict):
                            continue
                    except (OSError, ValueError):
                        continue
                    for key in (
                        "job_id",
                        "task_ref",
                        "lane_id",
                        "branch",
                        "repository",
                        "repository_path",
                        "repository_root",
                        "repository_identity",
                        "repo_root",
                    ):
                        if key not in row and isinstance(value.get(key), str) and value[key].strip():
                            row[key] = value[key]
                            row["identity_sources"][key] = name + ":" + key
                try:
                    stamp = released_time(row.get("created_at"))
                    source = "RETENTION.json:created_at"
                except (TypeError, ValueError, AttributeError, OverflowError):
                    stamp, source = info.st_mtime, "directory:mtime"
                row.update(
                    age_seconds=max(0, time.time() - stamp),
                    age_source=source,
                    bytes=None,
                    bytes_state="unknown",
                    observed_at=utc_now(),
                )
                selected.append(((stamp, row["basename"]), row))
                selected.sort(key=lambda item: item[0])
                if len(selected) > limit:
                    selected.pop()
    except ScanDeadline:
        incomplete("deadline")
    except OSError:
        quality, reason = ("lower_bound" if scanned else "unknown"), "job_scan"
    rows = [row for _, row in selected]
    truncated = quality != "exact" or count > len(rows)
    return dict(
        held_job_dirs=rows,
        held_job_dirs_count=count if quality != "unknown" else None,
        held_job_dirs_emitted=len(rows),
        held_job_dirs_count_quality=quality,
        held_job_dirs_state="known" if quality == "exact" else "unknown",
        held_job_dirs_truncated=truncated,
        held_job_dirs_truncation_reason=reason or ("limit" if truncated else None),
    )


def starvation(rows):
    held = [row for row in rows if row["verdict"] == "hold_not_released"]
    if not held:
        return None

    def age(row):
        try:
            return released_time(row["created_at"]), row["basename"]
        except (ValueError, TypeError, AttributeError, OverflowError):
            return float("inf"), row["basename"]

    return {"hold_not_released": len(held),
            "release_missing": sum(row["reason"] == "release_missing" for row in held),
            "leased_waiting": sum(row.get("leased", False) for row in held),
            "oldest": [{key: row.get(key) for key in
                        ("basename", "owner", "created_at", "retention_class", "leased")}
                       for row in sorted(held, key=age)[:10]]}


def measure(command, timeout=30, *, columns=1):
    try:
        result = run(command, timeout=timeout)
        if result.returncode:
            raise ValueError(result.stderr.strip())
        fields = result.stdout.strip().splitlines()[-1].split()
        return tuple(int(fields[index]) for index in range(columns))
    except (OSError, subprocess.TimeoutExpired, ValueError, IndexError) as exc:
        raise Refusal("measurement_failed", f"{command[0]}: {exc}") from exc


def disk_free(root, timeout=30):
    return measure(["df", "-B1", "--output=avail", "--", str(root)], timeout=timeout)[0]


def headroom(root, floor_bytes, floor_pct, timeout=30):
    if floor_pct is None:
        free = disk_free(root, timeout=timeout)
        percentage = {}
        below_pct = False
    else:
        # Both measurements come from the same df snapshot. Use the space
        # available to the service account, including the effect of reserved blocks.
        free, total = measure(["df", "-B1", "--output=avail,size", "--", str(root)], timeout=timeout, columns=2)
        if total <= 0 or free > total:
            raise Refusal("measurement_failed", "df: invalid filesystem capacity")
        percentage = {"df_free_pct": free * 100 / total, "floor_pct": floor_pct}
        below_pct = free * 100 < floor_pct * total
    floor_bytes = floor_bytes or 0
    return free < floor_bytes or below_pct, {"df_free_bytes": free, "floor_bytes": floor_bytes, **percentage}


def size_bytes(directory, timeout=MEASURE_TIMEOUT_SECONDS):
    return measure(["du", "-s", "-B1", "--", str(directory)], timeout=timeout)[0]


class MeasureBudget:
    """Wall-clock accounting for measurement and census; past it, du is skipped."""

    def __init__(self, seconds, timeout):
        self.seconds, self.timeout, self.spent = seconds, timeout, 0.0

    def charge(self, started):
        self.spent += time.monotonic() - started

    def size(self, directory):
        """Size is accounting, not authority: a failed or skipped du never decides a reclaim."""
        left = self.seconds - self.spent
        if left <= 0:
            return None, f"measurement_skipped: the {self.seconds} s measure budget (--measure-budget-seconds) is spent"
        started = time.monotonic()
        try:
            return size_bytes(directory, min(self.timeout, left)), None
        except Refusal as exc:
            return None, f"{exc.kind}: {exc}"
        finally:
            self.charge(started)


def count_freed(summary, receipt):
    if receipt.get("lane_sandbox_key"):
        lane_fields(summary)
        summary["lane_sandbox_reclaimed"]["count"] += receipt["lane_sandbox_count"]
        if receipt["bytes_freed"] is not None:
            summary["lane_sandbox_reclaimed"]["bytes"] += receipt["bytes_freed"]
    if receipt["bytes_freed"] is None:
        summary["unmeasured"] += 1
        summary["unmeasured_basenames"].append(receipt["basename"])
    else:
        summary["bytes_freed"] += receipt["bytes_freed"]


def status(
    root=None,
    stale_after_seconds=5400,
    floor_bytes=None,
    measure_timeout_seconds=STATUS_MEASURE_TIMEOUT_SECONDS,
    measure_budget_seconds=STATUS_MEASURE_BUDGET_SECONDS,
    sandbox_root=None,
    *,
    floor_pct=None,
    unmarked_stale_hours=DEFAULT_UNMARKED_STALE_HOURS,
    extra_scratch_globs=(),
    tmp_scratch_root="auto",
):
    """Report observed state only; never create state, acquire locks or reclaim.

    ``tmp_scratch_root`` scopes the host-global observations (the /tmp scratch
    inventory and the lane queue path unit): ``auto`` reaches them only when
    ``root`` is the invoking user's home, None skips them, a path is explicit.
    In scope they add ``ephemeral_tmp_scratch`` and ``queue_path_health``.
    """
    started = time.monotonic()
    root = Path(root or Path.home()).expanduser().resolve()
    sandbox_options = {} if sandbox_root is None else {"sandbox_root": sandbox_root}
    # A hung user bus costs each marked dir up to 20 s, so the scan shares the
    # deadline too; a 0 budget skips du only, and the scan keeps the default.
    deadline = started + (measure_budget_seconds or STATUS_MEASURE_BUDGET_SECONDS)
    if floor_bytes is None and floor_pct is None:
        floor_bytes, floor_pct = DEFAULT_FREE_BYTES, DEFAULT_FREE_PCT
    low, capacity = headroom(root, floor_bytes, floor_pct, timeout=max(0, min(30, deadline - time.monotonic())))
    scanned = scan(root, read_only=True, deadline=deadline, **sandbox_options)
    alarms = []
    last_run, age = None, None
    try:
        value = json.loads(read_regular(state_root() / "last-run.json"))
        if (
            not isinstance(value, dict)
            or value.get("schema") != 1
            or value.get("outcome") not in {"ok", "degraded", "error"}
            or value.get("trigger") not in {"timer", "headroom", "manual"}
            or not isinstance(value.get("counts"), dict)
            or any(not isinstance(value.get(key), int) for key in ("reclaimed", "recovered", "bytes_freed"))
            or not isinstance(value.get("recover_failed", []), list)
            or any(not isinstance(name, str) for name in value.get("recover_failed", []))
            or any(
                key not in value or (value[key] is not None and not isinstance(value[key], int))
                for key in ("df_free_before", "df_free_after")
            )
            or (value.get("outcome") in {"ok", "degraded"} and value.get("error", True) is not None)
            or (
                value.get("outcome") == "error"
                and (
                    not isinstance(value.get("error"), dict)
                    or not isinstance(value["error"].get("type"), str)
                    or not isinstance(value["error"].get("message"), str)
                )
            )
        ):
            raise ValueError("invalid last-run receipt")
        released_time(value["started_at"])
        age = max(0, released_time(utc_now()) - released_time(value["finished_at"]))
        last_run = value
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
        alarms.append("last_run_missing")
    if last_run is not None:
        if age > stale_after_seconds:
            alarms.append("reaper_stale")
        if last_run["outcome"] == "error":
            alarms.append("last_run_error")
        if last_run.get("recover_failed"):
            alarms.append("recover_failed")
    if scanned["recover_blocked_foreign_owner"]:
        alarms.append("recover_blocked_foreign_owner")
    exhaustion = scanned.get("dependency_census") or (last_run or {}).get("dependency_census")
    if exhaustion:
        alarms.append("census_exhausted")
    if low:
        alarms.append("free_below_floor")
    if scanned["counts"].get("unclassified"):
        alarms.append("scan_incomplete")
    lanes = {}
    sandbox_path = Path(sandbox_root or Path.home() / "workbay-sandbox").expanduser().absolute()
    lane_sandboxes(sandbox_path, root, lanes, read_only=True, deadline=deadline)
    # Rollback-only staging and unfinished cache tombstones are never silent:
    # a failed or ambiguous rollback, or a delete that keeps failing, alarms.
    cache_recovery = cache_recovery_census(sandbox_path)
    if cache_recovery["cache_recheck_orphans"]:
        alarms.append("cache_recheck_orphans")
    if cache_recovery["venv_reclaiming_tombstones"]:
        alarms.append("venv_tombstones_pending")
    if any((last_run or {}).get(key) for key in ("cache_recheck_held", "venv_tombstones_held")):
        alarms.append("cache_recovery_held")
    idle = idle_vm_retention(root, sandbox_root, deadline=deadline, unmarked_stale_hours=unmarked_stale_hours,
                             extra_scratch_globs=extra_scratch_globs)
    report_idle_candidates(scanned, idle)
    # All observations spend the shared du budget.
    budget = MeasureBudget(measure_budget_seconds, measure_timeout_seconds)
    budget.charge(started)
    unmarked = [row for row in scanned["entries"] if row["verdict"] == "hold_unmarked"]
    if unmarked:
        alarms.append("unmarked_present")
    unmarked_bytes, unmeasured_reason = 0, None
    for row in unmarked:
        size, _ = budget.size(Path(row["path"]))
        if size is None:
            unmarked_bytes = None
            # A du the shared budget skipped or cut short is "budget"; any other failure is du's own.
            unmeasured_reason = "budget" if budget.spent >= budget.seconds else "du_error"
            alarms.append("unmarked_size_unmeasured")
            break
        unmarked_bytes += size
    if idle["errors"] or any(row.get("reason") == "scan_deadline" for row in idle["entries"]):
        alarms.append("idle_retention_scan_incomplete")
    # Host-global observations run after the shared budget, each on its own allowance.
    # Out of scope they are absent, exactly as before this arm existed; in scope
    # every outcome, degraded included, is reported.
    host_global = {}
    tmp_root = tmp_scratch_scope(root, tmp_scratch_root)
    if tmp_root is not None:
        host_global["ephemeral_tmp_scratch"] = reclaim_ephemeral_tmp_scratch(
            tmp_root, deadline=time.monotonic() + TMP_SCRATCH_STATUS_SECONDS,
            unmarked_stale_hours=unmarked_stale_hours,
        )
        host_global["queue_path_health"] = check_queue_path_health(time.monotonic() + UNIT_QUERY_TIMEOUT_SECONDS)
        if host_global["ephemeral_tmp_scratch"]["status"] == "degraded":
            alarms.append("tmp_scratch_incomplete")
        if host_global["queue_path_health"]["alarm"]:
            alarms.append(host_global["queue_path_health"]["alarm"])
    if (last_run or {}).get("lane_sandbox_reclaimed"):
        lane_fields(lanes)
        lanes["lane_sandbox_reclaimed"] = last_run["lane_sandbox_reclaimed"]
    # Starvation describes a completed pass, never an unattempted scan.
    starved = (last_run or {}).get("starved")
    if not isinstance(starved, dict):
        starved = None
    if starved:
        alarms.append("reclaim_starved")
    return {
        **lanes,
        **cache_recovery,
        "idle_retention": idle,
        **host_global,
        "schema": 1,
        "root": str(root),
        **capacity,
        "last_run": last_run,
        "last_run_age_seconds": age,
        "counts": scanned["counts"],
        "dependency_errors": scanned["dependency_errors"],
        "dependency_errors_truncated": scanned["dependency_errors_truncated"],
        "unmarked": {
            "count": len(unmarked),
            "bytes": unmarked_bytes,
            "sample": [row["basename"] for row in unmarked[:10]],
            # Optional: present only when bytes is null.
            **({"reason": unmeasured_reason} if unmeasured_reason else {}),
        },
        **({"health": "degraded", "recover_blocked_foreign_owner": scanned["recover_blocked_foreign_owner"]}
           if scanned["recover_blocked_foreign_owner"] else {}),
        **({"health": "degraded", "dependency_census": exhaustion} if exhaustion else {}),
        **({"health": "starved", "starved": starved} if starved else {}),
        "alarms": alarms,
    }


def archive_evidence(directory, archive_root, cap):
    if inside(archive_root.resolve(), directory):
        raise Refusal("archive_inside_job", "archive root must be outside the directory being reclaimed")
    archive_root.mkdir(parents=True, exist_ok=True)
    destination = archive_root / f"{directory.name}.tgz"
    skipped, total = [], 0
    candidates = [directory / "RETENTION.json", directory / "RELEASE.json"]
    out = directory / "out"
    try:
        mode = resource_operation("archive", out.lstat).st_mode
    except FileNotFoundError:
        mode = 0
    if stat.S_ISDIR(mode):
        children = resource_operation("archive", lambda: sorted(out.iterdir()))
        candidates.extend(p for p in children if p.suffix in {".json", ".md", ".log"})
    elif mode:
        skipped.append({"path": "out", "reason": "not_a_real_directory"})
    fd, temporary = tempfile.mkstemp(prefix=f".{directory.name}-", suffix=".tgz", dir=archive_root)
    os.close(fd)
    try:
        with tarfile.open(temporary, "w:gz", dereference=False) as archive:
            for path in candidates:
                relative = str(path.relative_to(directory))
                required = path.parent == directory
                try:
                    data = read_regular(path)
                except (OSError, ValueError) as exc:
                    if required:
                        if isinstance(exc, PermissionError):
                            raise ResourcePermissionError("archive", exc) from exc
                        raise Refusal("evidence_required_unreadable", relative) from exc
                    skipped.append({"path": relative, "reason": "oversize_or_not_regular_or_unreadable"})
                    continue
                if total + len(data) > cap:
                    if required:
                        raise Refusal("evidence_cap_too_small", "cap cannot hold required manifests")
                    skipped.append({"path": relative, "reason": "total_cap"})
                    continue
                info = tarfile.TarInfo(relative)
                info.size = len(data)
                info.mode = 0o600
                archive.addfile(info, io.BytesIO(data))
                total += len(data)
        with open(temporary, "rb") as stream:
            digest = (
                hashlib.file_digest(stream, "sha256").hexdigest()
                if hasattr(hashlib, "file_digest")
                else hashlib.sha256(stream.read()).hexdigest()
            )
            os.fsync(stream.fileno())
        os.replace(temporary, destination)
        fsync_dir(archive_root)
    finally:
        if os.path.lexists(temporary):
            os.unlink(temporary)
    return {"archive": str(destination), "sha256": digest, "skipped_evidence": skipped}


def sweep_evidence_temps(archive_root, now):
    """Delete archive_evidence temps a killed pass left; never a finished archive."""
    swept = []
    try:
        children = sorted(archive_root.iterdir())
    except (FileNotFoundError, NotADirectoryError):
        return swept
    for path in children:
        if not EVIDENCE_TEMP.fullmatch(path.name):
            continue
        try:
            info = path.lstat()
            # Younger than the unit timeout could still belong to a running pass's tar.
            if not stat.S_ISREG(info.st_mode) or now - info.st_mtime <= EVIDENCE_TEMP_STALE_SECONDS:
                continue
            path.unlink()
        except OSError:
            continue  # A temp left in place is only swept by a later pass.
        swept.append(path.name)
    return swept


def append_receipt(state, receipt):
    path = state / "receipts.jsonl"
    # Pending intents are replayed after a crash, including a crash after append.
    if path.exists():
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                try:
                    if json.loads(line).get("reclaim_id") == receipt["reclaim_id"]:
                        return
                except ValueError:
                    continue
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps({**receipt, "reclaimed_at": utc_now()}, sort_keys=True) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def blocked_foreign_owners(root):
    """Read current pending diagnostics; vanished tombstones no longer degrade scan."""
    blocked = []
    for intent in state_root().glob("pending-*.json"):
        try:
            data = json.loads(read_regular(intent))
            diagnostic = data.get("recover_blocked_foreign_owner")
            tomb = data.get("tombstone", "")
            if (data.get("root") == str(root) and Path(tomb).name == tomb
                    and tomb.startswith(".reclaiming-workbay-")
                    and (root / tomb).is_dir() and not (root / tomb).is_symlink()
                    and isinstance(diagnostic, dict) and isinstance(diagnostic.get("path"), str)
                    and type(diagnostic.get("owner_uid")) is int):
                blocked.append(diagnostic)
        except (OSError, ValueError, TypeError, AttributeError):
            continue
    return blocked


def request_owner_repair(target, intent, receipt, error, summary):
    if receipt.get("lane_sandbox_key"):
        atomic_json(intent, {**receipt, "recover_blocked_foreign_owner": error.diagnostic})
        summary["recover_blocked_foreign_owner"].append(error.diagnostic)
        lane_hold(summary, receipt["lane_sandbox_key"], "hold_recovery", "foreign_owner",
                  **error.diagnostic)
        return
    queue = Path.home() / ".local/state/workbay-reclaim/owner-repair"
    queue.mkdir(parents=True, exist_ok=True)
    atomic_json(queue / f"{target.name}.json", {"schema": 1, "tombstone": target.name})
    atomic_json(intent, {**receipt, "recover_blocked_foreign_owner": error.diagnostic})
    summary["recover_blocked_foreign_owner"].append(error.diagnostic)


def delete_tree(target):
    """Remove an authorized tree, repairing only same-owner directory modes."""
    retry_failed = False

    def retry_permission(function, path, error):
        nonlocal retry_failed
        path = Path(os.path.abspath(path))
        if retry_failed or not isinstance(error, PermissionError) or not inside(path, target):
            raise error
        # Some rmtree versions report callback errors through onexc again.
        retry_failed = True
        parts = path.relative_to(target).parts
        flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        def check_owner(info, entry):
            if info.st_uid != os.geteuid():
                raise ForeignOwner(entry, info.st_uid)

        check_owner(target.lstat(), target)
        fd = os.open(target, flags)
        try:
            # Walk from the tombstone by directory fd, never through a symlink.
            # Only the failed operation's parent and directory itself get u+wx.
            traversed = target
            for part in parts[:-1]:
                traversed = traversed / part
                info = os.lstat(part, dir_fd=fd)
                check_owner(info, traversed)
                if not stat.S_ISDIR(info.st_mode):
                    raise error
                child = os.open(part, flags, dir_fd=fd)
                os.close(fd)
                fd = child
            if parts:
                check_owner(os.lstat(parts[-1], dir_fd=fd), path)
            check_owner(os.fstat(fd), path.parent if parts else target)
            os.fchmod(fd, os.fstat(fd).st_mode | stat.S_IWUSR | stat.S_IXUSR)
            if parts and stat.S_ISDIR(os.lstat(parts[-1], dir_fd=fd).st_mode):
                child = os.open(parts[-1], flags, dir_fd=fd)
                try:
                    os.fchmod(child, os.fstat(child).st_mode | stat.S_IWUSR | stat.S_IXUSR)
                finally:
                    os.close(child)
        finally:
            os.close(fd)
        # Retry once, outside rmtree's callback machinery: another failure escapes.
        function(str(path))
        retry_failed = False

    if "onexc" in inspect.signature(shutil.rmtree).parameters:
        resource_operation("delete", shutil.rmtree, target, onexc=retry_permission)
    else:
        resource_operation(
            "delete",
            shutil.rmtree,
            target,
            onerror=lambda function, path, info: retry_permission(function, path, info[1]),
        )


def finish_delete(target, state, intent, receipt):
    if receipt.get("lane_sandbox_key") and target.is_file() and not target.is_symlink():
        resource_operation("delete", target.unlink)
        fsync_dir(target.parent)
    if target.exists():
        if not stat.S_ISDIR(target.lstat().st_mode):
            raise Refusal("recovery_not_a_dir", str(target))
        delete_tree(target)
        fsync_dir(target.parent)
    append_receipt(state, receipt)
    if receipt.get("lane_sandbox_key"):
        lane_cleanup_record(receipt, intent)
    intent.unlink(missing_ok=True)
    fsync_dir(state)


def recover_backoff(receipt, now):
    """True while a repeatedly undeletable tombstone waits out its retry window."""
    failures = receipt.get("recover_failures")
    if type(failures) is not int or failures < RECOVER_RETRY_FAILURES:
        return False
    try:
        # A failure stamped in the future (clock stepped back) is retried at once.
        return 0 <= now - released_time(receipt["recover_failed_at"]) < RECOVER_BACKOFF_SECONDS
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        return False


def recover(root, state, summary, limit, budget, retry_failed=False, intents_only=False, only_key=None):
    """Finish tombstones before scanning jobs; durable intents preserve receipts."""
    intents = {}
    for intent in state.glob("pending-*.json"):
        data = json.loads(intent.read_text(encoding="utf-8"))
        if (data["root"] == str(root) and (not intents_only or data.get("lane_sandbox_key"))
                and (only_key is None or data.get("lane_sandbox_key") == only_key)):
            intents[root / data["tombstone"]] = (intent, data)
    targets = sorted((set() if intents_only else set(root.glob(".reclaiming-*"))) | set(intents))
    remaining = []
    for target in targets:
        # These tombstones are retried by the dispatch reaper under a lane lock.
        if ANALYSIS_TOMBSTONE.fullmatch(target.name):
            continue
        # Rollback-only cache staging has passed no recheck; never delete it or
        # anything below it, even when a malformed intent names it or a path
        # inside it (recover_cache_recheck_orphans).
        try:
            parts = target.relative_to(root).parts
        except ValueError:
            parts = target.parts
        if any(part.startswith(CACHE_RECHECK_PREFIX) for part in parts):
            continue
        if summary["recovered"] >= limit:
            remaining.append(target.name)
            continue
        if target.is_symlink():
            continue
        pending = intents.get(target)
        if pending:
            intent, receipt = pending
            if not os.path.lexists(target) and (root / receipt["basename"]).exists():
                # Intent persisted but rename never happened; scan the live job.
                intent.unlink()
                continue
            if (os.path.lexists(target) and not retry_failed
                    and not receipt.get("recover_blocked_foreign_owner") and recover_backoff(receipt, time.time())):
                # Still not deleted, so still reported; only the rmtree retry waits.
                summary["recover_failed"].append(target.name)
                summary["recover_deferred"].append(target.name)
                if receipt.get("lane_sandbox_key"):
                    lane_hold(summary, receipt["lane_sandbox_key"], "hold_recovery", "retry_deferred",
                              tombstone=target.name)
                continue
        else:
            if not target.is_dir():
                continue
            allocated, measurement_error = budget.size(target)
            receipt = {
                "root": str(root),
                "tombstone": target.name,
                "basename": target.name.removeprefix(".reclaiming-").rsplit("-", 1)[0],
                "owner": None,
                "released_at": None,
                "bytes_freed": allocated,
                "archive": None,
                "sha256": None,
                "skipped_evidence": [],
                "reclaim_id": f"{root}/{target.name}",
            }
            if measurement_error:
                receipt["measurement_error"] = measurement_error
            intent = state / f"pending-{hashlib.sha256(receipt['reclaim_id'].encode()).hexdigest()}.json"
            atomic_json(intent, receipt)
        try:
            finish_delete(target, state, intent, receipt)
        except ForeignOwner as exc:
            request_owner_repair(target, intent, receipt, exc, summary)
            continue
        except (Refusal, OSError):
            if not os.path.lexists(target):
                raise
            # An undeletable tombstone keeps its intent for the next pass; later
            # tombstones and the scan still run, and the pass outcome reports it.
            summary["recover_failed"].append(target.name)
            if receipt.get("lane_sandbox_key"):
                lane_hold(summary, receipt["lane_sandbox_key"], "hold_recovery", "delete_failed",
                          tombstone=target.name)
            # This attempt failed for a different reason; restore ordinary
            # recovery backoff instead of retaining a stale foreign-owner hold.
            receipt.pop("recover_blocked_foreign_owner", None)
            failures = receipt.get("recover_failures")
            failures = failures if type(failures) is int and failures > 0 else 0
            try:
                # New keys only: older reclaimers still read this intent.
                atomic_json(intent, {**receipt, "recover_failures": failures + 1, "recover_failed_at": utc_now()})
            except OSError:
                pass  # An uncounted failure is only retried sooner.
            continue
        summary["recovered"] += 1
        # A pending intent may carry an unmeasured apply receipt.
        count_freed(summary, receipt)
        clear_lease_stamp(root / receipt["basename"])
    return remaining


def write_last_run(state, summary, trigger, started_at, error=None):
    codemap = summary.get("codemap_cache", {})
    atomic_json(
        state / "last-run.json",
        {
            "schema": 1,
            "trigger": trigger,
            "started_at": started_at,
            "finished_at": utc_now(),
            **{
                key: summary[key]
                for key in (
                    "outcome",
                    "df_free_before",
                    "df_free_after",
                    "counts",
                    "reclaimed",
                    "recovered",
                    "bytes_freed",
                    "unmeasured",
                    "unmeasured_basenames",
                    "recover_failed",
                    "recover_deferred",
                    "dependency_errors",
                    "dependency_errors_truncated",
                )
            },
            **{key: summary[key] for key in
               ("lane_sandbox_released", "lane_sandbox_release_retired", "lane_sandbox_reclaimed", "lane_sandbox_holds",
                "lane_sandbox_assessments", "idle_retention", "ephemeral_tmp_scratch", "queue_path_health")
               if key in summary},
            **({"codemap_cache": codemap} if codemap.get("entries") else {}),
            **{key: summary[key] for key in ("starved", "lease_released") if summary.get(key)},
            "error": error,
            **({"resource_failed": summary["resource_failed"]} if summary.get("resource_failed") else {}),
            **({"recover_blocked_foreign_owner": summary["recover_blocked_foreign_owner"]}
               if summary.get("recover_blocked_foreign_owner") else {}),
            **({"dependency_census": summary["dependency_census"]} if summary.get("dependency_census") else {}),
            **{key: summary[key][:CACHE_RECHECK_REPORT_CAP]
               for key in (*CACHE_RECHECK_REPORT_KEYS, "venv_tombstones_recovered") if summary.get(key)},
            **({"cache_recheck_truncated": True}
               if any(len(summary.get(key) or ()) > CACHE_RECHECK_REPORT_CAP
                      for key in (*CACHE_RECHECK_REPORT_KEYS, "venv_tombstones_recovered")) else {}),
        },
    )


def apply(
    root=None,
    max_dirs=10,
    archive_root=None,
    evidence_cap_mb=20,
    trigger="timer",
    measure_timeout_seconds=MEASURE_TIMEOUT_SECONDS,
    measure_budget_seconds=PASS_MEASURE_BUDGET_SECONDS,
    retry_recover_failed=False,
    sandbox_root=None,
    *,
    unmarked_stale_hours=DEFAULT_UNMARKED_STALE_HOURS,
    extra_scratch_globs=(),
    codemap_cache_idle_seconds=DEFAULT_CODEMAP_CACHE_IDLE_SECONDS,
    codemap_cache_max_files=DEFAULT_CODEMAP_CACHE_MAX_FILES,
    tmp_scratch_root="auto",
):
    home = Path(root or Path.home()).expanduser().absolute()
    root = home.resolve()
    sandbox_options = {} if sandbox_root is None else {"sandbox_root": sandbox_root}
    sandbox_root = Path(sandbox_root or Path.home() / "workbay-sandbox").expanduser().absolute()
    archive_root = Path(archive_root or state_root() / "archive").expanduser().absolute()
    state = state_root()
    state.mkdir(parents=True, exist_ok=True)
    summary = {
        "outcome": "ok",
        "counts": dict.fromkeys(VERDICTS, 0),
        "reclaimed": 0,
        "recovered": 0,
        "bytes_freed": 0,
        "unmeasured": 0,
        "unmeasured_basenames": [],
        "recover_failed": [],
        "recover_deferred": [],
        "recover_blocked_foreign_owner": [],
        "resource_failed": [],
        "df_free_before": None,
        "df_free_after": None,
        "df_delta_bytes": None,
        "remaining": [],
        "held_on_recheck": [],
        "lease_released": [],
        "swept_evidence_temps": [],
        "dependency_errors": [],
        "dependency_errors_truncated": False,
    }
    with (state / "apply.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {**summary, "outcome": "busy"}
        started_at = utc_now()
        budget = MeasureBudget(measure_budget_seconds, measure_timeout_seconds)
        try:
            # Under apply.lock: no other pass is writing a temp while this one sweeps.
            summary["swept_evidence_temps"] = sweep_evidence_temps(archive_root, time.time())
            summary["df_free_before"] = disk_free(root)
            released_records, namespace_error = sandbox_records(sandbox_root)
            if released_records or namespace_error:
                lane_fields(summary)
                summary["lane_sandbox_released"] = len(released_records)
            recovery_remaining = recover(root, state, summary, max_dirs, budget, retry_recover_failed)
            if sandbox_root.is_dir() and not sandbox_root.is_symlink():
                recovery_remaining += recover_lane_sandboxes(sandbox_root, state, summary, max_dirs,
                                                              budget, retry_recover_failed)
            census_started = time.monotonic()
            scanned = scan(root, False, None, sandbox_options.get("sandbox_root"), summary["lease_released"])
            budget.charge(census_started)
            summary["counts"] = scanned["counts"]
            summary.update({key: scanned[key] for key in
                            ("dependency_errors", "dependency_errors_truncated", "dependency_census") if key in scanned})
            eligible = sorted(
                (r for r in scanned["entries"] if r["verdict"] == "reclaimable"),
                key=lambda r: (released_time(r["released_at"]), r["basename"]),
            )
            available = max(0, max_dirs - summary["recovered"])
            summary["remaining"] = recovery_remaining + [r["basename"] for r in eligible[available:]]
            references = {}
            for lender in scanned["entries"]:
                if lender["verdict"] == "hold_lender":
                    for borrower in lender["lends_to"]:
                        references.setdefault(borrower, set()).add(lender["basename"])
            pending = eligible[:available]
            while pending:
                deleted = []
                for row in pending:
                    try:
                        directory = root / row["basename"]
                        identity = directory.lstat()
                        census_started = time.monotonic()
                        checked = classify(directory, root, **sandbox_options)
                        budget.charge(census_started)
                        if checked["verdict"] != "reclaimable":
                            summary["held_on_recheck"].append(checked)
                            diagnostic = dependency_diagnostics([{"dependency_error": e} for e in summary["dependency_errors"]] + [checked])
                            summary["dependency_errors"] = diagnostic["dependency_errors"]
                            summary["dependency_errors_truncated"] |= diagnostic["dependency_errors_truncated"]
                            if "dependency_census" in diagnostic:
                                summary["dependency_census"] = diagnostic["dependency_census"]
                            continue
                        evidence = archive_evidence(directory, archive_root, int(evidence_cap_mb * 1024 * 1024))
                        allocated, measurement_error = budget.size(directory)
                        # Archive/du can take time: recheck local activity and owner authority
                        # again immediately before making the job disappear from its live name.
                        census_started = time.monotonic()
                        checked = classify(directory, root, **sandbox_options)
                        budget.charge(census_started)
                        current = directory.lstat()
                        if checked["verdict"] != "reclaimable" or (identity.st_dev, identity.st_ino) != (
                            current.st_dev,
                            current.st_ino,
                        ):
                            summary["held_on_recheck"].append(checked)
                            diagnostic = dependency_diagnostics([{"dependency_error": e} for e in summary["dependency_errors"]] + [checked])
                            summary["dependency_errors"] = diagnostic["dependency_errors"]
                            summary["dependency_errors_truncated"] |= diagnostic["dependency_errors_truncated"]
                            if "dependency_census" in diagnostic:
                                summary["dependency_census"] = diagnostic["dependency_census"]
                            continue
                        tomb = root / f".reclaiming-{directory.name}-{os.getpid()}"
                        if os.path.lexists(tomb):
                            raise Refusal("tombstone_exists", str(tomb))
                        reclaim_id = f"{root}/{tomb.name}/{utc_now()}"
                        receipt = {
                            "root": str(root),
                            "tombstone": tomb.name,
                            "basename": directory.name,
                            "owner": checked["owner"],
                            "released_at": checked["released_at"],
                            "bytes_freed": allocated,
                            "reclaim_id": reclaim_id,
                            **evidence,
                        }
                        if measurement_error:
                            receipt["measurement_error"] = measurement_error
                        intent = state / f"pending-{hashlib.sha256(reclaim_id.encode()).hexdigest()}.json"
                        atomic_json(intent, receipt)
                        resource_operation("rename", os.rename, directory, tomb)
                        fsync_dir(root)
                        try:
                            finish_delete(tomb, state, intent, receipt)
                        except OSError as exc:
                            if isinstance(exc, PermissionError) or not os.path.lexists(tomb):
                                raise
                            atomic_json(intent, {**receipt, "recover_failures": 1, "recover_failed_at": utc_now()})
                            summary["recover_failed"].append(tomb.name)
                            continue
                        summary["reclaimed"] += 1
                        count_freed(summary, receipt)
                        clear_lease_stamp(directory)
                        deleted.append(row["basename"])
                    except ForeignOwner as exc:
                        request_owner_repair(tomb, intent, receipt, exc, summary)
                        continue
                    except ResourcePermissionError as exc:
                        # Only source access, rename and rmtree denials reach here.
                        # Archive publication/fsync and every state write still end
                        # the pass. No success accounting occurs for this resource.
                        if exc.stage == "delete":
                            if not os.path.lexists(tomb):
                                raise
                            # Keep the original authority, archive and reclaim_id;
                            # recovery owns subsequent retries and its existing backoff.
                            atomic_json(intent, {**receipt, "recover_failures": 1, "recover_failed_at": utc_now()})
                            summary["recover_failed"].append(tomb.name)
                        summary["resource_failed"].append(
                            {
                                "basename": row["basename"],
                                "stage": exc.stage,
                                "type": "permission_denied",
                                "errno": exc.errno,
                                "message": str(exc),
                            }
                        )
                        continue
                affected = sorted({name for borrower in deleted for name in references.get(borrower, ())})
                if not affected:
                    break
                available = max_dirs - summary["reclaimed"] - summary["recovered"]
                if available <= 0:
                    summary["remaining"].extend(name for name in affected if name not in summary["remaining"])
                    break
                # Only lenders of a borrower just deleted are revisited. Each
                # batch and every destructive recheck use fresh native facts.
                census_started = time.monotonic()
                census = DependencyCensus(sandbox_root=sandbox_root)
                marked = {row["basename"] for row in summary["lease_released"]}
                candidates = [classify(root / name, root, dependency_census=census, **sandbox_options)
                              for name in affected if name not in marked]
                budget.charge(census_started)
                pending = sorted((row for row in candidates if row["verdict"] == "reclaimable"),
                                 key=lambda row: (released_time(row["released_at"]), row["basename"]))
                summary["remaining"].extend(row["basename"] for row in pending[available:]
                                            if row["basename"] not in summary["remaining"])
                pending = pending[:available]
            lane_sandboxes(sandbox_root, root, summary, budget=budget,
                           limit=max(0, max_dirs - summary["reclaimed"] - summary["recovered"]))
            idle_limit = max(0, max_dirs - summary["reclaimed"] - summary["recovered"]
                             - summary.get("lane_sandbox_reclaimed", {}).get("count", 0))
            idle = summary["idle_retention"] = idle_vm_retention(
                root, sandbox_root, apply=True, limit=idle_limit, unmarked_stale_hours=unmarked_stale_hours,
                extra_scratch_globs=extra_scratch_globs, archive_root=archive_root,
            )
            report_idle_candidates(scanned, idle)
            for totals in idle["categories"].values():
                summary["reclaimed"] += totals["reclaimed_count"]
                summary["bytes_freed"] += totals["reclaimed_bytes"]
            tmp_root = tmp_scratch_scope(home, tmp_scratch_root)
            if tmp_root is not None:
                tmp_scratch = summary["ephemeral_tmp_scratch"] = reclaim_ephemeral_tmp_scratch(
                    tmp_root, apply=True, unmarked_stale_hours=unmarked_stale_hours,
                    limit=max(0, max_dirs - summary["reclaimed"] - summary["recovered"]
                              - summary.get("lane_sandbox_reclaimed", {}).get("count", 0)),
                )
                summary["reclaimed"] += tmp_scratch["reclaimed_count"]
                summary["bytes_freed"] += tmp_scratch["reclaimed_bytes"]
                queue_path = summary["queue_path_health"] = check_queue_path_health()
                if queue_path["alarm"]:
                    print("QUEUE_PATH_FAILED " + json.dumps(queue_path, sort_keys=True), file=sys.stderr)
            codemap = summary["codemap_cache"] = reclaim_codemap_cache(
                home, apply=max_dirs > 0, idle_seconds=codemap_cache_idle_seconds, max_files=codemap_cache_max_files,
            )
            summary["bytes_freed"] += codemap["reclaimed_bytes"]
            if (summary["reclaimed"] + summary["recovered"] == 0
                    and not summary.get("lane_sandbox_reclaimed", {}).get("count")
                    and not codemap["reclaimed_count"]):
                starved = starvation(scanned["entries"])
                if starved:
                    summary["starved"] = starved
                    print("RECLAIM_STARVED " + json.dumps(starved, sort_keys=True), file=sys.stderr)
            summary["df_free_after"] = disk_free(root)
            summary["df_delta_bytes"] = summary["df_free_after"] - summary["df_free_before"]
            error = None
            if summary["recover_blocked_foreign_owner"] or summary.get("dependency_census"):
                summary["outcome"] = "degraded"
            if summary["recover_failed"]:
                # The pass still reclaimed what it could; "error" keeps the stuck
                # tombstone loud for every status reader, including older ones.
                summary["outcome"] = "error"
                message = "tombstones not deleted: " + ", ".join(summary["recover_failed"])
                if summary["recover_deferred"]:
                    message += "; retry deferred by backoff: " + ", ".join(summary["recover_deferred"])
                error = summary["error"] = {"type": "recover_failed", "message": message}
            if summary["resource_failed"]:
                message = "resources not reclaimed: " + ", ".join(
                    f"{failure['basename']} ({failure['stage']}: {failure['message']})"
                    for failure in summary["resource_failed"]
                )
                summary["outcome"] = "error"
                if error is None:
                    error = {"type": "resource_failed", "message": message}
                else:
                    error["message"] += "; " + message
                summary["error"] = error
            if idle["errors"]:
                summary["outcome"] = "error"
                message = "; ".join(f"{row['path']}: {row['reason']}" for row in idle["errors"])
                if error is None:
                    error = {"type": "idle_retention_failed", "message": message}
                else:
                    error["message"] += "; " + message
                summary["error"] = error
            tmp_scratch = summary.get("ephemeral_tmp_scratch", {})
            if tmp_scratch.get("status") == "degraded" and summary["outcome"] == "ok":
                summary["outcome"] = "degraded"
            if tmp_scratch.get("errors"):
                summary["outcome"] = "error"
                message = "; ".join(f"{row['name']}: {row['reason']}" for row in tmp_scratch["errors"])
                if error is None:
                    error = {"type": "tmp_scratch_failed", "message": message}
                else:
                    error["message"] += "; " + message
                summary["error"] = error
            if codemap["errors"]:
                summary["outcome"] = "error"
                message = "; ".join(f"{row['name']}: {row['reason']}" for row in codemap["errors"])
                if error is None:
                    error = {"type": "codemap_cache_unlink_failed", "message": message}
                else:
                    error["message"] += "; " + message
                summary["error"] = error
            write_last_run(state, summary, trigger, started_at, error)
        except (Refusal, OSError, ValueError) as exc:
            summary["outcome"] = "error"
            error = {"type": getattr(exc, "kind", "io_error"), "message": str(exc)}
            try:
                write_last_run(state, summary, trigger, started_at, error)
            except OSError:
                # A full/unwritable state filesystem must not mask the pass error.
                pass
            raise
    return summary


def nonnegative(value):
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be nonnegative")
    return number


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return number


def percentage(value):
    number = nonnegative(value)
    if number > 100:
        raise argparse.ArgumentTypeError("must be at most 100")
    return number


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    allocate_parser = commands.add_parser("allocate", help="create an owned job or adopt an unmarked legacy directory")
    allocate_parser.add_argument("directory")
    allocate_parser.add_argument("--owner", required=True)
    allocate_parser.add_argument(
        "--retention-class", required=True, choices=["lane", "gate", "qa", "recovery", "release", "scratch"]
    )
    allocate_parser.add_argument("--task-ref")
    allocate_parser.add_argument("--note")
    allocate_parser.add_argument("--adopt", action="store_true")
    allocate_parser.add_argument("--release-on-unit-exit", action="store_true",
                                 help="authorize release after verified unit termination plus grace")
    allocate_parser.add_argument("--grace-seconds", type=int,
                                 help="lease grace: 600..604800 seconds (lane/gate/qa: 21600; scratch: 3600)")
    release_parser = commands.add_parser("release", help="publish an owner release; deletes nothing")
    release_parser.add_argument("directory")
    release_parser.add_argument("--owner", required=True)
    release_parser.add_argument("--reason", required=True)
    release_parser.add_argument("--evidence-copied-to")
    scan_parser = commands.add_parser("scan", help="read-only classification")
    scan_parser.add_argument("--root", default=str(Path.home()))
    scan_parser.add_argument("--json", action="store_true")
    scan_parser.add_argument("--sandbox-root", help="lane sandbox root (default: ~/workbay-sandbox)")
    host_parser = commands.add_parser("idle-host", help="inventory or reclaim local diagnostic scratch")
    host_parser.add_argument("--root", default="/tmp")  # noqa: S108 - fixed inventory root, no temp files
    host_parser.add_argument("--apply", action="store_true")
    tmp_parser = commands.add_parser("tmp-scratch", help="inventory or reclaim dead WorkBay /tmp scratch")
    tmp_parser.add_argument("--root", type=Path, default=TMP_SCRATCH_ROOT, help="scratch root (default /tmp)")
    tmp_parser.add_argument("--apply", action="store_true", help="reclaim eligible trees (default: inventory only)")
    tmp_parser.add_argument("--max", type=nonnegative, default=10, help="maximum trees to reclaim per pass")
    tmp_parser.add_argument("--unmarked-stale-hours", type=positive, default=DEFAULT_UNMARKED_STALE_HOURS,
                            help="minimum age of an unmarked workbay-run-* tree and its contents (default 48 hours)")
    codemap_parser = commands.add_parser("codemap-cache", help="inventory or reclaim stale codebase-memory cache files")
    codemap_parser.add_argument("--root", default=str(Path.home()), help="home directory containing the cache")
    codemap_mode = codemap_parser.add_mutually_exclusive_group()
    codemap_mode.add_argument("--dry-run", action="store_true", help="report candidates without unlinking (default)")
    codemap_mode.add_argument("--apply", action="store_true", help="unlink eligible files up to the file budget")
    status_parser = commands.add_parser("status", help="read-only reclaim health and headroom gauge")
    status_parser.add_argument("--root", default=str(Path.home()))
    status_parser.add_argument("--stale-after-seconds", type=nonnegative, default=5400)
    status_parser.add_argument("--floor-bytes", type=nonnegative, help="free-byte floor (default 24 GiB)")
    status_parser.add_argument("--floor-pct", type=percentage, help="percent-free floor (default 15 percent)")
    status_parser.add_argument(
        "--measure-timeout-seconds",
        type=positive,
        default=STATUS_MEASURE_TIMEOUT_SECONDS,
        help=f"seconds one du may take (default {STATUS_MEASURE_TIMEOUT_SECONDS}, at least 1); "
        "capped by what is left of --measure-budget-seconds, so raise both for a longer du",
    )
    status_parser.add_argument(
        "--measure-budget-seconds",
        type=nonnegative,
        default=STATUS_MEASURE_BUDGET_SECONDS,
        help=f"seconds df, the scan and every du may take together (default {STATUS_MEASURE_BUDGET_SECONDS}); "
        "dirs not classified by then are counted unclassified and raise scan_incomplete; "
        "unmarked dirs left unmeasured raise unmarked_size_unmeasured; "
        f"0 skips du (the scan keeps the {STATUS_MEASURE_BUDGET_SECONDS} s deadline)",
    )
    status_parser.add_argument("--json", action="store_true")
    status_parser.add_argument("--sandbox-root", help="lane sandbox root (default: ~/workbay-sandbox)")
    apply_parser = commands.add_parser(
        "apply",
        help="reclaim released jobs, stale WorkBay scratch and idle codebase-memory cache files",
        epilog="exit 0: ok, busy or skipped; 2: error; 3: the pass left recover_failed tombstones or resource permission failures, or a manual/headroom pass was reclaim_starved. Timer starvation exits 0 and logs RECLAIM_STARVED. "
        f"After {RECOVER_RETRY_FAILURES} consecutive failures a tombstone is retried at most once per "
        f"{RECOVER_BACKOFF_SECONDS // 3600} h; it stays in recover_failed (and exit 3) meanwhile.",
    )
    apply_parser.add_argument("--trigger", choices=["timer", "headroom", "manual"],
                              help="invocation source; headroom defaults to 24 GiB and 15 percent free. "
                              "Timer starvation exits 0. Without this option, "
                              "systemd INVOCATION_ID identifies the installed timer service; "
                              "other calls use manual starvation exit 3. Legacy receipts default to timer.")
    apply_parser.add_argument("--root", default=str(Path.home()))
    apply_parser.add_argument("--max", type=nonnegative, default=10,
                              help="maximum job and scratch directories to reclaim (0 also previews the cache)")
    apply_parser.add_argument("--sandbox-root", help="lane sandbox root (default: ~/workbay-sandbox)")
    apply_parser.add_argument("--archive-root")
    apply_parser.add_argument("--evidence-cap-mb", type=nonnegative, default=20)
    apply_parser.add_argument("--if-free-below", type=nonnegative, help="reclaim below this many free bytes")
    apply_parser.add_argument("--if-free-pct-below", type=percentage, help="reclaim below this percent free")
    apply_parser.add_argument(
        "--measure-timeout-seconds",
        type=positive,
        default=MEASURE_TIMEOUT_SECONDS,
        help=f"seconds one du may take (default {MEASURE_TIMEOUT_SECONDS}, at least 1); "
        "capped by what is left of --measure-budget-seconds; an entry whose du fails is reclaimed unmeasured",
    )
    apply_parser.add_argument(
        "--measure-budget-seconds",
        type=nonnegative,
        default=PASS_MEASURE_BUDGET_SECONDS,
        help=f"seconds one pass may spend in du, recover included (default {PASS_MEASURE_BUDGET_SECONDS}); "
        "native scan and rechecks also spend this budget; "
        "later entries are reclaimed unmeasured; 0 skips measurement",
    )
    apply_parser.add_argument(
        "--retry-recover-failed",
        action="store_true",
        help="retry recover_failed tombstones now instead of after their backoff (after fixing owner or mode)",
    )
    for command in (scan_parser, status_parser, apply_parser):
        command.add_argument("--unmarked-stale-hours", type=positive, default=DEFAULT_UNMARKED_STALE_HOURS,
                             help="minimum age of unmarked VM scratch and its contents (default 48 hours); "
                                  "orphan lane venvs use the shorter of this age and 6 hours")
        command.add_argument("--extra-scratch-glob", action="append", type=extra_scratch_glob, default=[],
                             help="optional WorkBay scratch path to scan, such as '~/workbay-closeout-authority.*'; "
                             "quote wildcards and repeat for multiple paths")
    for command in (status_parser, apply_parser):
        command.add_argument("--tmp-scratch-root", type=tmp_scratch_root_arg, default="auto",
                             help="root of the /tmp scratch arm and lane queue unit probe: auto (default) "
                             "reaches /tmp only when --root is the invoking user's home; off skips both")
    for command in (scan_parser, apply_parser, codemap_parser):
        command.add_argument("--codemap-cache-idle-seconds", type=positive, default=DEFAULT_CODEMAP_CACHE_IDLE_SECONDS,
                             help="minimum age for codebase-memory cache files (default 48 hours)")
        command.add_argument("--codemap-cache-max-files", type=nonnegative, default=DEFAULT_CODEMAP_CACHE_MAX_FILES,
                             help=f"maximum cache files to unlink per apply (default {DEFAULT_CODEMAP_CACHE_MAX_FILES}, "
                             "0 inventories only)")
    args = parser.parse_args(argv)
    try:
        if args.command == "allocate":
            output = allocate(args.directory, args.owner, args.retention_class, args.task_ref, args.note, args.adopt,
                              args.release_on_unit_exit, args.grace_seconds)
        elif args.command == "release":
            output = release(args.directory, args.owner, args.reason, args.evidence_copied_to)
        elif args.command == "scan":
            output = scan(args.root, read_only=True, sandbox_root=args.sandbox_root)
            idle = output["idle_retention"] = idle_vm_retention(
                Path(output["root"]), args.sandbox_root, unmarked_stale_hours=args.unmarked_stale_hours,
                extra_scratch_globs=args.extra_scratch_glob,
            )
            report_idle_candidates(output, idle)
            output["codemap_cache"] = reclaim_codemap_cache(
                args.root, idle_seconds=args.codemap_cache_idle_seconds, max_files=args.codemap_cache_max_files,
            )
            if not args.json:
                for row in output["entries"]:
                    print(f"{row['basename']}: {row['verdict']} ({row['reason']})")
                for row in output["idle_retention"]["entries"]:
                    print(f"{row['path']}: {row['verdict']} ({row.get('reason', row['category'])})")
                for row in output["codemap_cache"]["entries"]:
                    print(f"{row['name']}: {row['verdict']} ({row.get('reason', 'codemap_cache')})")
                for blocked in output["recover_blocked_foreign_owner"]:
                    print(f"{blocked['path']}: degraded (recover_blocked_foreign_owner uid={blocked['owner_uid']})")
                print(json.dumps(output["counts"], sort_keys=True))
                return 0
        elif args.command == "idle-host":
            output = idle_host_retention(args.root, apply=args.apply)
        elif args.command == "tmp-scratch":
            output = reclaim_ephemeral_tmp_scratch(args.root, apply=args.apply, limit=args.max,
                                                   unmarked_stale_hours=args.unmarked_stale_hours)
            if output["errors"]:
                print(json.dumps(output, sort_keys=True))
                return 3
        elif args.command == "codemap-cache":
            output = reclaim_codemap_cache(
                args.root, apply=args.apply, idle_seconds=args.codemap_cache_idle_seconds,
                max_files=args.codemap_cache_max_files,
            )
            if output["errors"]:
                print(json.dumps(output, sort_keys=True))
                return 3
        elif args.command == "status":
            output = status(
                args.root,
                args.stale_after_seconds,
                args.floor_bytes,
                args.measure_timeout_seconds,
                args.measure_budget_seconds,
                sandbox_root=args.sandbox_root,
                floor_pct=args.floor_pct,
                unmarked_stale_hours=args.unmarked_stale_hours,
                extra_scratch_globs=args.extra_scratch_glob,
                tmp_scratch_root=args.tmp_scratch_root,
            )
            if not args.json:
                for alarm in output["alarms"]:
                    print(alarm)
                pct_text = (
                    f"free_pct={output['df_free_pct']:.2f} floor_pct={output['floor_pct']} "
                    if "df_free_pct" in output else ""
                )
                print(
                    f"{output['root']}: free_bytes={output['df_free_bytes']} "
                    f"floor_bytes={output['floor_bytes']} {pct_text}unmarked={output['unmarked']['count']} "
                    f"last_run_age_seconds={output['last_run_age_seconds']}"
                )
                return 0
        else:
            trigger = args.trigger or "timer"
            timer_invocation = args.trigger == "timer" or (args.trigger is None and bool(os.environ.get("INVOCATION_ID")))
            floor_bytes, floor_pct = args.if_free_below, args.if_free_pct_below
            capacity = {}
            if trigger == "headroom":
                floor_bytes = DEFAULT_FREE_BYTES if floor_bytes is None else floor_bytes
                floor_pct = DEFAULT_FREE_PCT if floor_pct is None else floor_pct
            if floor_bytes is not None or floor_pct is not None:
                low, capacity = headroom(Path(args.root).expanduser().resolve(), floor_bytes, floor_pct)
                if not low:
                    print(json.dumps({"outcome": "skipped_headroom_ok", **capacity}, sort_keys=True))
                    return 0
                trigger = "headroom"
            output = apply(
                args.root,
                args.max,
                args.archive_root,
                args.evidence_cap_mb,
                trigger=trigger,
                measure_timeout_seconds=args.measure_timeout_seconds,
                measure_budget_seconds=args.measure_budget_seconds,
                retry_recover_failed=args.retry_recover_failed,
                sandbox_root=args.sandbox_root,
                unmarked_stale_hours=args.unmarked_stale_hours,
                extra_scratch_globs=args.extra_scratch_glob,
                codemap_cache_idle_seconds=args.codemap_cache_idle_seconds,
                codemap_cache_max_files=args.codemap_cache_max_files,
                tmp_scratch_root=args.tmp_scratch_root,
            )
            output.update(capacity)
            if output["outcome"] == "error" or (output.get("starved") and (trigger == "headroom" or not timer_invocation)):
                print(json.dumps(output, sort_keys=True))
                return 3
    except (Refusal, OSError, ValueError) as exc:
        print(
            json.dumps(
                {"outcome": "error", "error": {"type": getattr(exc, "kind", "io_error"), "message": str(exc)}},
                sort_keys=True,
            )
        )
        return 2
    print(json.dumps(output, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
