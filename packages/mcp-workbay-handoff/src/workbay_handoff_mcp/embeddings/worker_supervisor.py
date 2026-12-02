"""Supervise the inference process without importing the model runtime."""

from __future__ import annotations

import ctypes as ctypes  # Retain the supervisor's prctl test seam.
import fcntl
import json
import math
import os
import re
import secrets
import select
import signal
import stat
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

from . import _platform
from ._platform import BOOT_MARKER_ENV as BOOT_MARKER_ENV
from ._platform import boot_id as boot_id

if TYPE_CHECKING:
    from .sidecar import EmbeddingSidecar

HEALTH_FILENAME = "sidecar.health.json"
LOCK_FILENAME = "sidecar.lock"
ADMISSION_LOCK_FILENAME = "sidecar.admission.lock"
HANDOFF_FILENAME = "sidecar.handoff.json"
LOCK_BUSY_EXIT_STATUS = 75  # EX_TEMPFAIL
TERMINATION_GRACE_SECONDS = 1.0
_HANDOFF_TTL_SECONDS = 5.0
_POLL_SECONDS = 0.05
_RECEIPT_BYTES = 4096
_PIPE_RECORD_BYTES = 512  # POSIX guarantees atomic writes of at least this size.
_WAITER_NATIVE_SIGKILL_STATUS = 128 + signal.SIGKILL
_REASON = re.compile(r"[a-z][a-z0-9_]{0,127}")
_NONCE = re.compile(r"[0-9a-f]{32}")
_REVISION = re.compile(r"[0-9a-f]{64}")


class LockBusy(Exception):
    """Another process owns the permit or a pending handoff has reserved it."""


def valid_nonce(value: object) -> bool:
    return isinstance(value, str) and _NONCE.fullmatch(value) is not None


def valid_revision(value: object) -> bool:
    return isinstance(value, str) and _REVISION.fullmatch(value) is not None


def open_control_file(path: str | Path, flags: int, *, dir_fd: int | None = None) -> int:
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=dir_fd)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o022:
            raise OSError("unsafe_sidecar_control_file")
    except BaseException:
        os.close(fd)
        raise
    return fd


@contextmanager
def exclusive_lock(name: str, dir_fd: int, *, deadline: float | None = None) -> Iterator[int]:
    fd = open_control_file(name, os.O_RDWR | os.O_CREAT, dir_fd=dir_fd)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError as exc:
                if deadline is None or (remaining := deadline - time.monotonic()) <= 0:
                    raise LockBusy from exc
                time.sleep(min(_POLL_SECONDS, remaining))
        # The worker inherits this open file description. Closing one copy
        # must never unlock the permit while another copy is still alive.
        yield fd
    finally:
        os.close(fd)


def lock_available(path: str | Path, *, dir_fd: int | None = None) -> bool:
    """Observe lock release without changing the lock or socket."""
    try:
        fd = open_control_file(path, os.O_RDONLY, dir_fd=dir_fd)
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        finally:
            os.close(fd)
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return True


def _read_control_json(name: str, dir_fd: int) -> dict[str, object] | None:
    try:
        fd = open_control_file(name, os.O_RDONLY, dir_fd=dir_fd)
        with os.fdopen(fd, "rb") as stream:
            raw = stream.read(_RECEIPT_BYTES + 1)
        if len(raw) > _RECEIPT_BYTES:
            return None
        value = json.loads(raw)
    except (OSError, ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) and value.get("schema_version") == 1 else None


def read_health(dir_fd: int) -> dict[str, object] | None:
    """Read one bounded receipt. Receipts are diagnostics, never signal authority."""
    value = _read_control_json(HEALTH_FILENAME, dir_fd)
    if (
        value is not None
        and valid_nonce(value.get("startup_nonce"))
        and isinstance(reason := value.get("reason"), str)
        and _REASON.fullmatch(reason)
    ):
        return value
    return None


def _write_control_json(name: str, dir_fd: int, fields: dict[str, object]) -> None:
    temporary = f".{name}-{secrets.token_hex(8)}"
    fd = open_control_file(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, dir_fd=dir_fd)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump({"schema_version": 1, **fields}, stream)
        os.replace(temporary, name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
    except BaseException:
        os.unlink(temporary, dir_fd=dir_fd)
        raise


def _write_health(dir_fd: int, fields: dict[str, object]) -> None:
    probe = _platform.probe_boot_id()
    _write_control_json(
        HEALTH_FILENAME,
        dir_fd,
        {
            "boot_id": probe.value,
            "boot_id_degraded": probe.degraded,
            "updated_monotonic": time.monotonic(),
            **fields,
        },
    )


def read_handoff(dir_fd: int) -> tuple[str, str] | None:
    value = _read_control_json(HANDOFF_FILENAME, dir_fd)
    if value is None:
        return None
    revision, nonce = value.get("target_revision"), value.get("requester_nonce")
    expiry, boot = value.get("expires_monotonic"), value.get("boot_id")
    current_boot = boot_id()
    # If there is no system boot marker, the monotonic TTL still bounds a
    # reservation shared by clients with different process-local markers.
    if boot != current_boot and not (
        isinstance(boot, str) and boot.startswith("process:") and current_boot.startswith("process:")
    ):
        return None
    now = time.monotonic()
    if (
        isinstance(revision, str)
        and valid_revision(revision)
        and isinstance(nonce, str)
        and valid_nonce(nonce)
        and isinstance(expiry, (float, int))
        and now < expiry <= now + _HANDOFF_TTL_SECONDS
    ):
        return revision, nonce
    return None


def reserve_handoff(dir_fd: int, revision: str, nonce: str) -> None:
    with exclusive_lock(ADMISSION_LOCK_FILENAME, dir_fd):
        pending = read_handoff(dir_fd)
        if pending == (revision, nonce):
            return  # Keep the original expiry on retries.
        if pending is not None:
            raise LockBusy
        _write_control_json(
            HANDOFF_FILENAME,
            dir_fd,
            {
                "boot_id": boot_id(),
                "target_revision": revision,
                "requester_nonce": nonce,
                "expires_monotonic": time.monotonic() + _HANDOFF_TTL_SECONDS,
            },
        )


@dataclass(frozen=True)
class WorkerIdentity:
    pid: int
    nonce: str

    def fields(self) -> dict[str, object]:
        return {"pid": self.pid, "startup_nonce": self.nonce}


@dataclass(frozen=True)
class OwnedWorker:
    process: subprocess.Popen[bytes]
    identity: WorkerIdentity

    def _signal(self, expected: WorkerIdentity, signum: signal.Signals) -> None:
        if expected != self.identity or self.process.pid != expected.pid or not valid_nonce(expected.nonce):
            raise ValueError("worker_ownership_mismatch")
        # This watchdog alone waits on this direct child. An exited child
        # keeps its PID until we reap it, and Popen skips signals after reaping.
        if self.process.poll() is None:
            self.process.send_signal(signum)

    def stop(self, expected: WorkerIdentity) -> int | None:
        """Return the confirmed exit code, or None if death is still unconfirmed."""
        self._signal(expected, signal.SIGTERM)
        try:
            return self.process.wait(timeout=TERMINATION_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            self._signal(expected, signal.SIGKILL)
        try:
            return self.process.wait(timeout=TERMINATION_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            return None


@contextmanager
def _pipe() -> Iterator[tuple[BinaryIO, BinaryIO]]:
    read_fd, write_fd = os.pipe()
    with os.fdopen(read_fd, "rb", buffering=0) as reader, os.fdopen(write_fd, "wb", buffering=0) as writer:
        yield reader, writer


def _send(fd: int, message: dict[str, object]) -> None:
    data = json.dumps(message, separators=(",", ":")).encode("ascii")
    if len(data) > _PIPE_RECORD_BYTES:
        raise ValueError("worker_event_too_large")
    os.write(fd, data.ljust(_PIPE_RECORD_BYTES))


def _receive(fd: int) -> dict[str, object]:
    data = os.read(fd, _PIPE_RECORD_BYTES)
    if not data:
        raise EOFError("worker_channel_closed")
    result = json.loads(data)
    if len(data) != _PIPE_RECORD_BYTES or not isinstance(result, dict):
        raise ValueError("invalid_worker_event")
    return result


def _worker_event(
    server: EmbeddingSidecar,
    worker: OwnedWorker,
    fd: int,
    deadline: float | None = None,
    *,
    waiter_exit: select.poll | None = None,
) -> dict[str, object]:
    while not server._stop_event.is_set():
        timeout = _POLL_SECONDS if deadline is None else max(0.0, min(_POLL_SECONDS, deadline - time.monotonic()))
        if select.select([fd], [], [], timeout)[0]:
            event = _receive(fd)
            if any(event.get(key) != value for key, value in worker.identity.fields().items()):
                raise ValueError("worker_ownership_mismatch")
            return event
        if waiter_exit is not None and waiter_exit.poll(0):
            raise EOFError("fallback_waiter_exited")
        if timeout == 0:
            raise TimeoutError("worker_deadline")
    raise InterruptedError("stopped")


def _expect_event(event: dict[str, object], *states: str) -> str:
    reason = event.get("reason")
    if event.get("state") not in states or not isinstance(reason, str) or not _REASON.fullmatch(reason):
        raise ValueError("invalid_worker_event")
    return reason


def _watch_requests(
    server: EmbeddingSidecar, worker: OwnedWorker, event_fd: int, *, waiter_exit: select.poll | None = None
) -> dict[str, object]:
    deadline = None
    while True:
        event = _worker_event(server, worker, event_fd, deadline, waiter_exit=waiter_exit)
        state = event.get("state")
        if state == "serving" and deadline is None:
            request_deadline = event.get("request_deadline_monotonic")
            if not isinstance(request_deadline, (int, float)) or not math.isfinite(request_deadline):
                raise ValueError("invalid_worker_deadline")
            deadline = request_deadline
        elif state == "idle" and deadline is not None:
            deadline = None
        else:
            return event


def _wait_for_event_eof(fd: int, deadline: float) -> bool:
    poller = select.poll()
    poller.register(fd, select.POLLIN)
    while (remaining := deadline - time.monotonic()) > 0:
        if not any(mask & (select.POLLIN | select.POLLHUP) for _, mask in poller.poll(math.ceil(1000 * remaining))):
            break
        # The supervisor is the sole reader. Discard buffered events and
        # require EOF to establish that the last writer has closed.
        if not os.read(fd, _PIPE_RECORD_BYTES):
            return True
    return False


def _stop_fallback(
    worker: OwnedWorker,
    lifeline: BinaryIO,
    waiter_exit: select.poll,
    event_fd: int,
    dir_fd: int,
    permit: ExitStack,
    *,
    orderly: bool,
) -> int | None:
    try:
        if not orderly:
            # Give the waiter a chance to kill and reap its own child.
            with suppress(BrokenPipeError):
                os.write(lifeline.fileno(), b"\0")
        waiter_exit.poll(round(1000 * TERMINATION_GRACE_SECONDS))

        # The dedicated group is anchored by our unreaped direct child.
        # A dead waiter may have left the native worker running in that group.
        deadline = time.monotonic() + TERMINATION_GRACE_SECONDS
        # Reaping, pipe EOF and permit reacquisition still confirm termination.
        _platform.terminate_process_group(worker.process.pid, signal.SIGKILL)
        returncode = worker.process.wait(timeout=max(0.0, deadline - time.monotonic()))

        # The native child keeps the event writer and permit until exit.
        if not _wait_for_event_eof(event_fd, deadline):
            return None

        # Exclude a successor while we drop our inherited permit copy and
        # verify its release by taking a fresh exclusive lock for cleanup.
        with exclusive_lock(ADMISSION_LOCK_FILENAME, dir_fd, deadline=deadline):
            permit.close()
            permit.enter_context(exclusive_lock(LOCK_FILENAME, dir_fd, deadline=deadline))
    except (LockBusy, OSError, subprocess.TimeoutExpired):
        return None
    if returncode == _WAITER_NATIVE_SIGKILL_STATUS:
        return -signal.SIGKILL
    return returncode


def _watch_worker(
    server: EmbeddingSidecar,
    worker: OwnedWorker,
    gate: BinaryIO,
    lifeline: BinaryIO,
    event_fd: int,
    dir_fd: int,
    permit: ExitStack,
    deadline: float,
    revision: str | None,
) -> int:
    fields = {**worker.identity.fields(), "supervisor_pid": os.getpid(), "deadline_monotonic": deadline}
    orderly = False
    waiter_exit = None
    timeout_reason = "load_timeout"
    try:
        _write_health(dir_fd, {**fields, "state": "starting", "reason": "loading", "exit_confirmed": False})
        _send(
            gate.fileno(),
            {**fields, "model_revision": revision, "handoff_successor": server._handoff_successor},
        )
        event = _worker_event(server, worker, event_fd, deadline)
        guard_reason = _expect_event(event, "guarded", "failed")
        if event["state"] == "guarded":
            if guard_reason not in ("parent_signal", "parent_pipe"):
                raise ValueError("invalid_worker_guard")
            if guard_reason == "parent_pipe":
                # Only the waiter keeps the lifeline reader after the fork.
                waiter_exit = select.poll()
                waiter_exit.register(lifeline.fileno(), select.POLLHUP)
            # A fallback may fork only after this acknowledgment.
            _send(gate.fileno(), worker.identity.fields())
            event = _worker_event(server, worker, event_fd, deadline, waiter_exit=waiter_exit)
        reason = _expect_event(event, "ready", "failed")
        state = "failed"
        if event.get("state") == "ready":
            fields.update(protocol_version=event.get("protocol_version"), model_revision=event.get("model_revision"))
            _write_health(dir_fd, {**fields, "state": "ready", "reason": "ready", "exit_confirmed": False})
            _send(gate.fileno(), worker.identity.fields())
            gate.close()
            timeout_reason = "request_timeout"
            event = _watch_requests(server, worker, event_fd, waiter_exit=waiter_exit)
            reason = _expect_event(event, "stopped", "failed")
            if event.get("state") == "stopped":
                state = "stopped"
        orderly = True
    except TimeoutError:
        state, reason = "failed", timeout_reason
    except InterruptedError:
        state, reason = "stopped", "stopped"
    except EOFError:
        state, reason = "failed", "worker_exited"
    except (OSError, ValueError):
        state, reason = "failed", "startup_failed"
    finally:
        gate.close()

    if waiter_exit is not None:
        returncode = _stop_fallback(worker, lifeline, waiter_exit, event_fd, dir_fd, permit, orderly=orderly)
        lifeline.close()
    else:
        returncode = None
        if orderly:
            try:
                returncode = worker.process.wait(timeout=TERMINATION_GRACE_SECONDS)
            except subprocess.TimeoutExpired:
                pass  # Escalate through the same ownership-checked shutdown below.
        lifeline.close()
        if returncode is None:
            returncode = worker.stop(worker.identity)
    if returncode is None:
        state = "failed"
        if reason == "stopped":
            reason = "termination_unconfirmed"
    else:
        server._cleanup_socket()
    _write_health(
        dir_fd,
        {
            **fields,
            "state": state,
            "reason": reason,
            "exit_confirmed": returncode is not None,
            "returncode": returncode,
        },
    )
    if state == "failed":
        print(f"embedding sidecar failed: {reason}", file=sys.stderr, flush=True)
        return 1
    return 0


def supervise(
    server: EmbeddingSidecar, load_timeout_seconds: float, *, nonce: str | None = None, revision: str | None = None
) -> int:
    """Own the lock, startup deadline and reaping of one inference process."""
    from .sidecar import _install_signal_handlers, _restore_signal_handlers

    installed, previous = _install_signal_handlers(server)
    try:
        # Explicit SIG_IGN survives exec and would let the kernel reap the
        # worker before the ownership-checked wait/signal path could observe it.
        previous[signal.SIGCHLD] = signal.signal(signal.SIGCHLD, signal.SIG_DFL)
        with server._socket_directories() as dir_fd, ExitStack() as permit:
            lock_fd = permit.enter_context(server._lifetime_lock(revision, nonce))
            server._unlink_socket()
            deadline = time.monotonic() + load_timeout_seconds
            nonce = nonce or secrets.token_hex(16)
            with (
                _pipe() as (gate_read, gate_write),
                _pipe() as (event_read, event_write),
                _pipe() as (parent_read, parent_write),
            ):
                fds = (lock_fd, gate_read.fileno(), event_write.fileno(), parent_read.fileno())
                command = [
                    sys.executable,
                    "-m",
                    "workbay_handoff_mcp.embeddings.sidecar",
                    "--state-dir",
                    str(server.state_dir),
                    "--load-timeout-seconds",
                    str(load_timeout_seconds),
                    "--worker-fds",
                    *(str(fd) for fd in fds),
                ]
                try:
                    process = subprocess.Popen(command, pass_fds=fds, stdin=subprocess.DEVNULL, start_new_session=True)
                except OSError:
                    _write_health(
                        dir_fd,
                        {
                            "pid": None,
                            "startup_nonce": nonce,
                            "supervisor_pid": os.getpid(),
                            "deadline_monotonic": deadline,
                            "state": "failed",
                            "reason": "spawn_failed",
                            "exit_confirmed": True,
                        },
                    )
                    print("embedding sidecar failed: spawn_failed", file=sys.stderr, flush=True)
                    return 1
                gate_read.close()
                event_write.close()
                parent_read.close()
                worker = OwnedWorker(process, WorkerIdentity(process.pid, nonce))
                return _watch_worker(
                    server, worker, gate_write, parent_write, event_read.fileno(), dir_fd, permit, deadline, revision
                )
    finally:
        _restore_signal_handlers(installed, previous)


def _gate_message(fd: int, deadline: float) -> dict[str, object]:
    if not select.select([fd], [], [], max(0.0, deadline - time.monotonic()))[0]:
        raise TimeoutError("load_timeout")
    return _receive(fd)


def _arm_parent_death_signal(expected_ppid: int) -> bool:
    return _platform.arm_parent_death_signal(expected_ppid)


def _watch_parent(parent_fd: int, child_pid: int) -> int:
    """Watch independently of the native worker, even when it holds the GIL."""
    while True:
        waited, status = os.waitpid(child_pid, os.WNOHANG)
        if waited:
            break
        if select.select([parent_fd], [], [], _POLL_SECONDS)[0]:
            requested_stop = os.read(parent_fd, 1)
            # This process alone reaps the native child, so its PID is still
            # reserved even if it exits between waitpid and the signal.
            with suppress(ProcessLookupError):
                os.kill(child_pid, signal.SIGKILL)
            _, status = os.waitpid(child_pid, 0)
            if not requested_stop:
                return 1  # The supervisor disappeared.
            break
    if os.waitstatus_to_exitcode(status) == -signal.SIGKILL:
        # A normal exit status carries the native SIGKILL through the waiter
        # to the supervisor, which reaps the waiter rather than the native child.
        return _WAITER_NATIVE_SIGKILL_STATUS
    return int(status != 0)


def run_worker(state_dir: str, timeout: float, lock_fd: int, gate_fd: int, event_fd: int, parent_fd: int) -> int:
    """Proceed to model load only after the watchdog registers this child."""
    from .sidecar import EmbeddingSidecar, SidecarStartupError, _install_signal_handlers

    fds = (lock_fd, gate_fd, event_fd, parent_fd)
    if len(set(fds)) != len(fds) or min(fds) < 3:
        return 1
    try:
        for fd in fds:
            os.set_inheritable(fd, False)
        grant = _gate_message(gate_fd, time.monotonic() + timeout)
    except (OSError, EOFError, ValueError):
        return 1
    nonce = grant.get("startup_nonce")
    deadline = grant.get("deadline_monotonic")
    expected_ppid = grant.get("supervisor_pid")
    if grant.get("pid") != os.getpid() or not isinstance(nonce, str) or not valid_nonce(nonce):
        return 1
    if not isinstance(deadline, (int, float)) or not math.isfinite(deadline) or not isinstance(expected_ppid, int):
        return 1
    identity = WorkerIdentity(os.getpid(), nonce).fields()

    def report(state: str, reason: str, **extra: object) -> None:
        _send(event_fd, {**identity, "state": state, "reason": reason, **extra})

    try:
        if time.monotonic() >= deadline:
            raise TimeoutError("load_timeout")
        guarded = _arm_parent_death_signal(expected_ppid)
        report("guarded", "parent_signal" if guarded else "parent_pipe")
        if _gate_message(gate_fd, deadline) != identity:
            raise SidecarStartupError("worker_ownership_mismatch")
        if not guarded:
            child_pid = os.fork()
            if child_pid:
                os.close(gate_fd)
                os.close(event_fd)
                return _watch_parent(parent_fd, child_pid)
        os.close(parent_fd)
        server = EmbeddingSidecar(state_dir)
        server._startup_nonce = nonce
        server._handoff_successor = grant.get("handoff_successor") is True
        _install_signal_handlers(server)

        def ready() -> None:
            metadata = server._metadata()
            expected_revision = grant.get("model_revision")
            if expected_revision is not None and metadata["model_revision"] != expected_revision:
                raise SidecarStartupError("revision_mismatch")
            report(
                "ready",
                "ready",
                protocol_version=metadata["protocol_version"],
                model_revision=metadata["model_revision"],
            )
            if _gate_message(gate_fd, deadline) != identity:
                raise SidecarStartupError("worker_ownership_mismatch")
            os.close(gate_fd)

        def request_changed(deadline: float | None) -> None:
            if deadline is None:
                report("idle", "idle")
            else:
                report("serving", "serving", request_deadline_monotonic=deadline)

        with server._socket_directories() as dir_fd:
            current_lock = os.stat(LOCK_FILENAME, dir_fd=dir_fd, follow_symlinks=False)
            if not os.path.samestat(os.fstat(lock_fd), current_lock):
                raise SidecarStartupError("worker_ownership_mismatch")
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            server._serve_owned(on_ready=ready, on_request=request_changed)
        report("stopped", server._exit_reason)
    except (OSError, RuntimeError, EOFError, ValueError) as exc:
        if isinstance(exc, SidecarStartupError):
            reason = exc.reason
        else:
            reason = "load_timeout" if isinstance(exc, TimeoutError) else "startup_failed"
        try:
            report("failed", reason)
        except BrokenPipeError:
            print(f"embedding worker failed: {reason}", file=sys.stderr, flush=True)
        return 1
    return 0
