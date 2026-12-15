"""Fleet's single writer: a timer and one bounded, disposable collector child.

A process and JSON round trip per tick buy collection that shutdown can kill.
HTTP handlers remain readers; only this parent publishes collection results.
"""

from __future__ import annotations

import errno
import fcntl
import json
import logging
import math
import os
import signal
import site
import stat
import subprocess
import sys
import threading
import time
from contextlib import ExitStack, suppress
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import workbay_handoff_mcp
import workbay_orchestrator_mcp
import workbay_protocol
from workbay_handoff_mcp.config import RuntimeConfig
from workbay_orchestrator_mcp.orchestration.fleet_snapshot import (
    LEDGER_DEV_INO_ENV,
    LEDGER_FD_ENV,
    NATIVE_RETIRE_FAILED_EXIT,
    SnapshotWriterBusy,
)
from workbay_protocol.state_layout import resolve_state_layout

import workbay_canvas_mcp
from workbay_canvas_mcp.fleet_http import (
    _open_verified_ledger,
    _read_ledger_file,
    _verified_directory,
    _verified_ledger,
)

logger = logging.getLogger(__name__)
# SIGKILL cannot be handled, so the collector first gets SIGTERM and this long
# to SIGKILL the native groups it started in their own sessions (fleet_cli
# retires them in milliseconds). It fits stop()'s 10 s and a timed-out tick's
# bound; a collector that ignores SIGTERM is still SIGKILLed after it.
STOP_GRACE_S = 2.0
# Leave time for subprocess startup and JSON output beyond the snapshot budget.
_DEFAULT_TIMEOUT_CAP_S = 45.0
_SNAPSHOT_FILE = Path("snapshot.json")

_COLLECTOR_MAIN = """\
import json
import runpy
import sys

sys.path[:0] = json.loads(sys.argv.pop(1))
runpy.run_module("workbay_orchestrator_mcp.orchestration.fleet_cli", run_name="__main__", alter_sys=True)
"""


def _default_collector(root):
    # Keep the interpreter's installation and the WorkBay sources already
    # loaded by the server. A checkout can require these imports via PYTHONPATH.
    modules = (workbay_orchestrator_mcp, workbay_canvas_mcp, workbay_handoff_mcp, workbay_protocol)
    installed_roots = {Path(directory).resolve() for directory in site.getsitepackages()}
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTHON")}
    flags = ["-P", "-E"]  # No implicit cwd or Python startup environment.
    user_site = site.getusersitepackages()
    if site.ENABLE_USER_SITE and user_site and os.path.abspath(user_site) in sys.path:
        user_path = Path(user_site).resolve()
        installed_roots.add(user_path)
        user_base = Path(site.getuserbase())
        if user_base.is_absolute():
            # site reads its user base separately from Python's startup flags.
            # Reuse the parent's active installation, even if observing its home.
            env["PYTHONUSERBASE"] = str(user_base)
    if "PYTHONUSERBASE" not in env:
        flags.append("-s")

    source_roots = dict.fromkeys(Path(module.__file__).resolve().parent.parent for module in modules)
    source_paths = [str(path) for path in source_roots if path not in installed_roots]
    argv = [
        sys.executable, *flags, "-c", _COLLECTOR_MAIN, json.dumps(source_paths),
        "--json", "--no-cache", "--root", str(root),
    ]
    return argv, env


def _document(data):
    def invalid_constant(value):
        raise ValueError(f"non-finite JSON number: {value}")

    document = json.loads(data, parse_constant=invalid_constant)
    if (
        not isinstance(document, dict)
        or type(document.get("schema_version")) is not int
        or document["schema_version"] != 1
    ):
        raise ValueError("expected a schema_version 1 JSON object")
    return document


def _signal_group(child, signum):
    # Even an exited leader can have descendants still holding its output pipes.
    # Only ESRCH means the group is gone; any other failure reaches the caller.
    try:
        os.killpg(child.pid, signum)
    except ProcessLookupError:
        pass


def _stop_failed(child):
    return child.returncode == NATIVE_RETIRE_FAILED_EXIT


def _open_or_create_directory(parent_fd, name):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        return os.open(name, flags, dir_fd=parent_fd)
    except FileNotFoundError:
        with suppress(FileExistsError):
            os.mkdir(name, 0o700, dir_fd=parent_fd)
        return os.open(name, flags, dir_fd=parent_fd)


def _create_ledger(configured_path, state_dir):
    for ancestor in configured_path.parents:
        suffix = configured_path.relative_to(ancestor)
        if ".." in suffix.parts:
            raise PermissionError("Fleet ledger path traverses a missing directory")
        try:
            directory, identity = _verified_directory(ancestor)
        except FileNotFoundError:
            continue
        if directory / suffix != state_dir:
            raise PermissionError("configured Fleet ledger changed")
        with _open_verified_ledger(directory, identity) as ancestor_fd, ExitStack() as directories:
            parent_fd = ancestor_fd
            for part in suffix.parts:
                parent_fd = _open_or_create_directory(parent_fd, part)
                directories.callback(os.close, parent_fd)
        return
    raise FileNotFoundError(f"Fleet ledger has no existing ancestor: {configured_path}")


class LedgerChanged(PermissionError):
    """The configured ledger path no longer names the leased ledger."""


@dataclass(frozen=True)
class _WriterLease:
    fleet_fd: int
    descriptors: ExitStack
    configured_path: Path
    state_dir: Path
    identity: tuple[int, int]
    # The pinned ledger directory; collectors inherit it so they read this inode.
    ledger_fd: int

    def require_configured(self):
        """Collection and publication stay bound to the leased ledger inode."""
        try:
            current = _verified_ledger(self.configured_path, self.state_dir)
        except (OSError, RuntimeError) as exc:
            raise LedgerChanged(f"configured Fleet ledger changed: {self.configured_path}") from exc
        if (current.st_dev, current.st_ino) != self.identity:
            raise LedgerChanged(f"configured Fleet ledger changed: {self.configured_path}")


def _state_dir_env_value(path):
    value = str(path)
    # RuntimeConfig strips the environment value before interpreting it as a path.
    return value if value == value.rstrip() else f"{value}{os.sep}."


def _acquire_writer(root):
    runtime = RuntimeConfig.for_repo(root)
    state_dir = runtime.state_dir
    configured_path = resolve_state_layout(runtime.workspace_root).state_dir
    try:
        identity = _verified_ledger(configured_path, state_dir)
    except FileNotFoundError:
        _create_ledger(configured_path, state_dir)
        identity = _verified_ledger(configured_path, state_dir)

    with ExitStack() as descriptors:
        state_fd = descriptors.enter_context(_open_verified_ledger(state_dir, identity))
        pinned = os.fstat(state_fd)
        try:
            fleet_fd = _open_or_create_directory(state_fd, "fleet")
        except OSError as exc:
            if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                raise PermissionError("Fleet cache path requires a directory without symlinks") from exc
            raise
        descriptors.callback(os.close, fleet_fd)
        lock_fd = os.open(
            "snapshot.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=fleet_fd,
        )
        descriptors.callback(os.close, lock_fd)
        if not stat.S_ISREG(os.fstat(lock_fd).st_mode):
            raise PermissionError("Fleet writer lock must be a regular file")
        try:
            # Existing Orchestrator publishers coordinate on the directory inode.
            fcntl.flock(fleet_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                raise SnapshotWriterBusy(f"writer-busy: {state_dir / 'fleet' / _SNAPSHOT_FILE}") from exc
            raise
        return _WriterLease(
            fleet_fd, descriptors.pop_all(), configured_path, state_dir, (pinned.st_dev, pinned.st_ino), state_fd,
        )


def _write_snapshot(fleet_fd, snapshot):
    temporary = f".snapshot-{uuid4().hex}.tmp"
    fd = os.open(
        temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600, dir_fd=fleet_fd,
    )
    try:
        try:
            with os.fdopen(fd, "w", encoding="utf-8", closefd=False) as stream:
                json.dump(snapshot, stream, sort_keys=True, allow_nan=False)
                stream.write("\n")
                stream.flush()
                os.fsync(fd)
        finally:
            os.close(fd)
        with suppress(FileNotFoundError):
            if not stat.S_ISREG(os.lstat(_SNAPSHOT_FILE, dir_fd=fleet_fd).st_mode):
                raise PermissionError("Fleet snapshot must be a regular file")
        os.replace(temporary, _SNAPSHOT_FILE, src_dir_fd=fleet_fd, dst_dir_fd=fleet_fd)
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temporary, dir_fd=fleet_fd)


class FleetRefresher:
    def __init__(self, root, *, interval_s=60.0, timeout_s=None, collector_argv=None):
        self.root = Path(root).absolute()
        self.interval_s = float(interval_s)
        self.timeout_s = min(_DEFAULT_TIMEOUT_CAP_S, self.interval_s * 0.8) if timeout_s is None else float(timeout_s)
        if not math.isfinite(self.interval_s) or self.interval_s <= 0:
            raise ValueError("interval_s must be finite and positive")
        if not math.isfinite(self.timeout_s) or self.timeout_s <= 0:
            raise ValueError("timeout_s must be finite and positive")
        if collector_argv is None:
            self.collector_argv, self._collector_env = _default_collector(self.root)
            self._collector_cwd = "/"
        else:
            self.collector_argv = list(collector_argv)
            self._collector_env = self._collector_cwd = None
        self._tick_lock = threading.Lock()
        self._publish_lock = threading.RLock()
        self._stop = threading.Event()
        self._closed = False
        self._thread = None
        self._child = None
        self._lease = None

    def start(self):
        """Hold the writer lease and schedule ticks; collection never blocks start."""
        with self._publish_lock:
            if self._closed:
                raise RuntimeError("Fleet refresher is stopped")
            if self._thread is not None:
                return
            if self._lease is None:
                self._lease = _acquire_writer(self.root)
            self._thread = threading.Thread(target=self._run_timer, name="fleet-refresher", daemon=True)
            try:
                self._thread.start()
            except BaseException:
                self._thread = None
                self._release_lease()
                raise

    def _run_timer(self):
        next_tick = time.monotonic() + self.interval_s
        while not self._stop.wait(max(0.0, next_tick - time.monotonic())):
            try:
                self.tick()
            except Exception:
                # Publication/storage faults must be visible too, not a silent
                # death of the server's freshness mechanism.
                logger.exception("Fleet refresh failed to publish")
            next_tick += self.interval_s
            now = time.monotonic()
            if next_tick < now:
                # Skip elapsed slots instead of bursting after a slow tick.
                next_tick += (int((now - next_tick) / self.interval_s) + 1) * self.interval_s

    def stop(self):
        """Close publication first, retire collection, then release the lease.

        The collector gets SIGTERM and STOP_GRACE_S to retire what it started,
        then its group is SIGKILLed and reaped. A failed kill, or a collector
        reporting a failed retirement, is raised after the lease is released.
        """
        failure = None
        with self._publish_lock:
            self._closed = True
            self._stop.set()
            child, thread = self._child, self._thread
        try:
            if child is not None:
                try:
                    _signal_group(child, signal.SIGTERM)
                    child.wait(timeout=STOP_GRACE_S)
                except subprocess.TimeoutExpired:
                    pass
                except OSError as exc:
                    failure = exc
                _signal_group(child, signal.SIGKILL)
                child.wait(timeout=3)
                if failure is None and _stop_failed(child):
                    failure = RuntimeError(
                        f"Fleet collector stop failed: exit {child.returncode}; see its refresh error"
                    )
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=4)
        finally:
            with self._publish_lock:
                self._release_lease()
        if failure is not None:
            raise failure

    def _release_lease(self):
        if self._lease is not None:
            lease = self._lease
            self._lease = None
            lease.descriptors.close()

    def _prior_observation(self):
        try:
            return _document(_read_ledger_file(self._lease.fleet_fd, _SNAPSHOT_FILE))
        except (OSError, ValueError, RuntimeError):
            return {"schema_version": 1, "observed_at": None, "state": "unknown"}

    def _publish(self, observation, refresh):
        with self._publish_lock:
            if self._closed:
                return False
            self._lease.require_configured()
            _write_snapshot(self._lease.fleet_fd, {**observation, "refresh": refresh})
            return True

    def _collector_environment(self):
        # The child resolves no ledger of its own: it reads the leased one. The
        # default collector reads through the inherited descriptor, never the
        # path; the path remains for display and for collectors without fd support.
        dev, ino = self._lease.identity
        env = dict(os.environ if self._collector_env is None else self._collector_env)
        env["WORKBAY_HANDOFF_STATE_DIR"] = _state_dir_env_value(self._lease.state_dir)
        env[LEDGER_FD_ENV] = str(self._lease.ledger_fd)
        env[LEDGER_DEV_INO_ENV] = f"{dev}:{ino}"
        return env

    def tick(self):
        """Collect synchronously once; overlapping calls do no work."""
        if not self._tick_lock.acquire(blocking=False):
            return "skipped"
        try:
            with self._publish_lock:
                if self._closed:
                    return "skipped"
                if self._lease is None:
                    self._lease = _acquire_writer(self.root)
                try:
                    self._lease.require_configured()
                except LedgerChanged as exc:
                    # Publish nothing: the leased ledger is no longer the configured one.
                    logger.error("Fleet refresh failed: %s; retained the prior observation", exc)
                    return "error"
                prior = self._prior_observation()
                started = datetime.now(timezone.utc)
                refresh = {
                    "state": "running",
                    "interval_s": self.interval_s,
                    "started_at": started.isoformat(),
                    "ended_at": None,
                    "error": None,
                }
                try:
                    self._publish(prior, refresh)
                except LedgerChanged as exc:
                    # The ledger moved after the entry check: start no collector
                    # and leave every cache, including the prior one, untouched.
                    logger.error("Fleet refresh failed: %s; retained the prior observation", exc)
                    return "error"
                try:
                    # Only the read-only ledger directory is inherited, never a
                    # lock descriptor, and no arguments are appended to a
                    # supplied argv. The default collector uses --no-cache
                    # and loads Python modules away from the observed workspace.
                    child = subprocess.Popen(
                        self.collector_argv,
                        cwd=self._collector_cwd,
                        env=self._collector_environment(),
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        start_new_session=True,
                        pass_fds=(self._lease.ledger_fd,),
                    )
                    self._child = child
                except (OSError, ValueError) as exc:
                    child = None
                    error = f"collector_failed: {exc}"
            document = prior
            kill_failure = None
            if child is not None:
                try:
                    stdout, stderr = child.communicate(timeout=self.timeout_s)
                    if child.returncode:
                        error = f"collector_failed: exit {child.returncode}: {stderr.decode('utf-8', errors='replace').strip()}"
                    else:
                        try:
                            document = _document(stdout)
                            error = None
                        except (ValueError, UnicodeError, RecursionError) as exc:
                            error = f"invalid_document: {exc}"
                except subprocess.TimeoutExpired:
                    error = f"timeout: collector exceeded {self.timeout_s:g}s"
                    try:
                        # Bounded: the finally SIGKILLs without reading again.
                        _signal_group(child, signal.SIGTERM)
                        _, stderr = child.communicate(timeout=STOP_GRACE_S)
                        if _stop_failed(child):
                            error += (
                                f"; stop: exit {child.returncode}: {stderr.decode('utf-8', errors='replace').strip()}"
                            )
                    except subprocess.TimeoutExpired:
                        pass
                    except OSError as exc:
                        kill_failure = exc
                        error += f"; stop: {type(exc).__name__}: {exc}"
                except OSError as exc:
                    error = f"collector_failed: {exc}"
                finally:
                    try:
                        # Retire descendants even if the leader exited normally.
                        _signal_group(child, signal.SIGKILL)
                    except OSError as exc:
                        kill_failure = exc
                        error = f"{error or 'collector_failed'}; kill: {type(exc).__name__}: {exc}"
                    try:
                        child.wait(timeout=2)
                    finally:
                        # Never wait again for EOF after a timeout: an escaped
                        # descendant could retain a copy of an output pipe.
                        child.stdout.close()
                        child.stderr.close()
                        with self._publish_lock:
                            self._child = None
            state = "error" if error else "partial" if document.get("partial") is True else "ok"
            try:
                published = self._publish(
                    prior if error else document,
                    {
                        **refresh,
                        "state": state,
                        "ended_at": max(started, datetime.now(timezone.utc)).isoformat(),
                        "error": error,
                    },
                )
            except LedgerChanged as exc:
                # The collection may describe another ledger; the leased cache keeps its prior observation.
                logger.error("Fleet refresh failed: %s; did not publish the collected snapshot", exc)
                if kill_failure is not None:
                    raise kill_failure from exc
                return "error"
            if kill_failure is not None and not published:
                raise kill_failure  # stop() closed publication; never swallow it
            return state
        finally:
            try:
                with self._publish_lock:
                    # A standalone tick owns a lease only for its duration.
                    if self._thread is None:
                        self._release_lease()
            finally:
                self._tick_lock.release()
