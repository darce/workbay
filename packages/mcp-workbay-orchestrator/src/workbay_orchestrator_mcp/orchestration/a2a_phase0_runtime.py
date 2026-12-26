"""Variant B execution and transport for a prepared Phase 0 attempt.

The launcher controls the slot, cgroup, and capture mount. The lane controls
its turn output and has only private stdio, a workspace view, and a scoped
Unix gateway connection. A persisted reservation, empty cgroup observation,
and read-only capture mount guard distinct steps of this boundary.
"""

from __future__ import annotations

import base64
import hashlib
import os
import re
import selectors
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, replace
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from threading import Thread
from typing import IO, Any, Literal, Protocol

from .a2a_backend_adapter import (
    _ACTIVE,
    _MAX_BODY,
    A2ATask,
    GateProof,
    SandboxTurn,
    _decode,
    _encode,
    _object,
    _Phase0HTTPServer,
)
from .a2a_egress_gateway import AttemptScope, EgressGateway, GatewayRefusal
from .a2a_phase0_launcher import (
    _MOUNTINFO,
    _PROBE_ENV,
    CgroupFenceReceipt,
    CgroupObservation,
    MountObservation,
    Phase0Refusal,
    SlotAllocator,
    SlotLease,
    _require_protected,
    _state_database,
    slot_uids,
)

_CGROUP_ROOT = Path("/sys/fs/cgroup/workbay.slice")
_FRAME_HEADERS = frozenset({"host", "content-length", "accept", "accept-encoding", "connection", "user-agent"})
_GATEWAY_PATH = "/v1/model-call"
_CANCEL_INTENT = b"cancel"

# Popen never runs a Python preexec_fn in the threaded launcher. This trusted
# helper cannot reach bwrap until the parent has moved it into the pinned leaf.
_ENTER_SANDBOX = """
import os
import sys

input_fd = int(sys.argv[1])
uid = sys.argv[2]
if os.read(0, 1) != b"1":
    sys.exit(125)
os.dup2(input_fd, 0)
os.close(input_fd)
setpriv = "/usr/bin/setpriv"
os.execv(setpriv, (setpriv, "--reuid", uid, "--regid", uid, "--clear-groups",
                  "--no-new-privs", "--bounding-set=-all", "--inh-caps=-all",
                  "--ambient-caps=-all", "--", *sys.argv[3:]))
"""


@dataclass(frozen=True, slots=True)
class _Mount:
    id: int
    device: str
    root: Path | None
    target: Path
    options: frozenset[str]
    optional: tuple[str, ...]
    filesystem: str

    @property
    def read_only(self) -> bool:
        return "ro" in self.options and "rw" not in self.options

    @classmethod
    def parse(cls, line: str) -> _Mount:
        def decode_path(value: str) -> Path:
            path = Path(re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), value))
            if path.anchor != "/" or ".." in path.parts:
                raise ValueError("invalid mount path")
            return path

        fields, details = line.split(" - ", 1)
        raw_id, _, device, root, target, options, *optional = fields.split()
        filesystem, _, _ = details.split()
        mount_id = int(raw_id)
        modes = frozenset(options.split(","))
        if mount_id <= 0 or not re.fullmatch(r"[0-9]+:[0-9]+", device) or len(modes & {"ro", "rw"}) != 1:
            raise ValueError("invalid mount identity or access mode")
        # Kernel namespace dentries can have a raw token for the mount root.
        mount_root: Path | None
        if filesystem == "nsfs" and not root.startswith("/"):
            if not re.fullmatch(r"(?:cgroup|ipc|mnt|net|pid|time|user|uts):\[[0-9]+\]", root):
                raise ValueError("invalid mount path")
            mount_root = None
        else:
            mount_root = decode_path(root)
        return cls(
            mount_id,
            device,
            mount_root,
            decode_path(target),
            modes,
            tuple(optional),
            filesystem,
        )


class RunningSandbox(Protocol):
    def read_result(self, timeout: float) -> bytes: ...


class SandboxRunner(Protocol):
    def start(self, launch: SandboxTurn) -> RunningSandbox: ...

    def kill_and_wait(self, lease: SlotLease) -> CgroupObservation: ...

    def remove_writable_views(self, lease: SlotLease) -> MountObservation: ...


@dataclass(frozen=True, slots=True)
class _SubprocessSandbox:
    process: subprocess.Popen[bytes]
    egress_bearer: str | None

    def read_result(self, timeout: float) -> bytes:
        stream = self.process.stdout
        if stream is None:
            raise Phase0Refusal("sandbox output is unavailable")
        deadline = time.monotonic() + timeout
        with stream, selectors.DefaultSelector() as selector:
            selector.register(stream, selectors.EVENT_READ)
            body = bytearray()
            while len(body) <= _MAX_BODY:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not selector.select(remaining):
                    raise Phase0Refusal("sandbox output deadline exceeded")
                chunk = os.read(stream.fileno(), min(65536, _MAX_BODY + 1 - len(body)))
                if not chunk:
                    break
                body.extend(chunk)
            if len(body) > _MAX_BODY:
                raise Phase0Refusal("sandbox output exceeds the limit")
        if self.process.wait(timeout=max(0, deadline - time.monotonic())) != 0:
            raise Phase0Refusal("sandbox failed")
        if time.monotonic() >= deadline:
            raise Phase0Refusal("sandbox output deadline exceeded")
        if self.egress_bearer is not None and self.egress_bearer.encode("ascii") in _encode(_decode(bytes(body))):
            raise Phase0Refusal("sandbox output contains a gateway credential")
        return bytes(body)


class SubprocessRunner:
    """Run pinned bwrap commands using a prepared cgroup and private capture mount.

    The child profile reads one JSON input packet from stdin. Its fields are
    prompt, schema, and the scoped egress_bearer when configured. The profile
    writes a single JSON result to stdout. Gate profiles return verdict text,
    verdict_request_id, and an optional result for launcher attestation.
    """

    def __init__(
        self,
        cgroup_path: Path,
        workspace: Path,
        *,
        cgroup_root: Path = _CGROUP_ROOT,
        egress_bearer: str | None = None,
        fence_timeout: float = 5.0,
        popen: Callable[..., subprocess.Popen[bytes]] = subprocess.Popen,
        mountinfo: Path = _MOUNTINFO,
        remount: Callable[[Path], None] | None = None,
    ) -> None:
        self._cgroup_path = cgroup_path.absolute()
        self._cgroup_root = cgroup_root.absolute()
        self._workspace = workspace.absolute()
        if (
            self._cgroup_path == self._cgroup_root
            or not self._cgroup_path.is_relative_to(self._cgroup_root)
            or not 0 < fence_timeout < float("inf")
        ):
            raise Phase0Refusal("sandbox requires a per-attempt cgroup and finite fence deadline")
        if egress_bearer is not None and not re.fullmatch(r"[A-Za-z0-9_-]{43}", egress_bearer):
            raise Phase0Refusal("invalid scoped gateway credential")
        self._egress_bearer = egress_bearer
        self._fence_timeout = fence_timeout
        self._popen = popen
        self._mountinfo = mountinfo
        self._remount = remount or self._remount_read_only

    def _mounts(self) -> list[_Mount]:
        try:
            mounts = [_Mount.parse(line) for line in self._mountinfo.read_text(errors="surrogateescape").splitlines()]
            if not mounts or len({mount.id for mount in mounts}) != len(mounts):
                raise ValueError("ambiguous mount inventory")
            return mounts
        except (OSError, ValueError, IndexError) as exc:
            raise Phase0Refusal("kernel mount inventory unavailable") from exc

    @staticmethod
    @contextmanager
    def _control_file(group: int, name: str, mode: Literal["r", "w"]) -> Iterator[IO[str]]:
        flags = os.O_RDONLY if mode == "r" else os.O_WRONLY
        fd = os.open(name, flags | os.O_NOFOLLOW, dir_fd=group)
        with os.fdopen(fd, mode, encoding="ascii") as stream:
            info = os.fstat(fd)
            _require_protected(info)
            if not stat.S_ISREG(info.st_mode):
                raise Phase0Refusal("invalid cgroup control file")
            yield stream

    @contextmanager
    def _group(self, lease: SlotLease | None = None) -> Iterator[tuple[int, tuple[int, int]]]:
        path = self._cgroup_path
        try:
            if path.resolve(strict=True) != path:
                raise Phase0Refusal("attempt cgroup path must be canonical")
            covering = max(
                (mount for mount in self._mounts() if path.is_relative_to(mount.target)),
                key=lambda mount: len(mount.target.parts),
                default=None,
            )
            if covering is None or covering.filesystem != "cgroup2" or covering.root is None:
                raise Phase0Refusal("attempt cgroup is outside cgroup v2")
            relative = covering.root / path.relative_to(covering.target)
            own = Path(Path("/proc/self/cgroup").read_text().strip().removeprefix("0::"))
            if not own.is_absolute() or own.is_relative_to(relative):
                raise Phase0Refusal("attempt cgroup would include the launcher")
            group = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                info = os.fstat(group)
                _require_protected(info)
                identity = (info.st_dev, info.st_ino)
                if lease is not None and lease.cgroup_identity != identity:
                    raise Phase0Refusal("fence cgroup identity mismatch")
                with self._control_file(group, "cgroup.type", "r") as stream:
                    if stream.read().strip() != "domain":
                        raise Phase0Refusal("attempt requires a non-threaded cgroup")
                yield group, identity
            finally:
                os.close(group)
        except (OSError, UnicodeError) as exc:
            raise Phase0Refusal("attempt cgroup is unavailable") from exc

    def _events(self, group: int, identity: tuple[int, int]) -> CgroupObservation:
        with self._control_file(group, "cgroup.events", "r") as stream:
            return CgroupObservation(identity, stream.read())

    def _capture_mount(self) -> tuple[_Mount, list[_Mount]]:
        workspace = self._workspace
        try:
            if workspace.resolve(strict=True) != workspace or not workspace.is_dir():
                raise Phase0Refusal("capture mount path must be a canonical directory")
            _require_protected(workspace.parent.stat())
        except OSError as exc:
            raise Phase0Refusal("workspace capture mount is unavailable") from exc
        mounts = self._mounts()
        views = [mount for mount in mounts if mount.target.is_relative_to(workspace)]
        if (
            len(views) != 1
            or views[0].target != workspace
            or any(option.startswith("shared:") for option in views[0].optional)
        ):
            raise Phase0Refusal("workspace requires one private capture mount")
        return views[0], mounts

    def resource_identities(self) -> tuple[tuple[int, int], int]:
        """Observe the resources to bind before the allocator issues a lease."""
        with self._group() as (group, identity):
            self._events(group, identity).require_empty()
        mount, _ = self._capture_mount()
        return identity, mount.id

    def start(self, launch: SandboxTurn) -> RunningSandbox:
        expected = slot_uids(launch.lease.uids.slot)
        uid = expected.writer_uid if launch.scope.role == "writer" else expected.reviewer_uid
        if (
            launch.lease.uids != expected
            or launch.uid != uid
            or not launch.argv
            or not Path(launch.argv[0]).is_absolute()
        ):
            raise Phase0Refusal("sandbox requires its assigned UID and pinned executable path")
        turn = asdict(launch.turn)
        if self._egress_bearer is not None:
            turn["egress_bearer"] = self._egress_bearer
        payload = _encode(turn)
        if len(payload) > _MAX_BODY:
            raise Phase0Refusal("sandbox input exceeds the limit")

        with self._group(launch.lease) as (group, identity), tempfile.TemporaryFile() as input_file:
            self._events(group, identity).require_empty()
            mount, _ = self._capture_mount()
            if mount.id != launch.lease.workspace_mount_id or (launch.scope.role == "writer" and mount.read_only):
                raise Phase0Refusal("sandbox workspace mount does not match its lease")
            input_file.write(payload)
            input_file.seek(0)
            input_fd = input_file.fileno()
            process = self._popen(
                (sys.executable, "-I", "-S", "-c", _ENTER_SANDBOX, str(input_fd), str(uid), *launch.argv),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                pass_fds=(input_fd,),
                cwd="/",
                env=_PROBE_ENV,
                start_new_session=True,
                umask=0o077,
            )
            try:
                if process.stdin is None:
                    raise Phase0Refusal("sandbox release pipe is unavailable")
                with process.stdin as release:
                    with self._control_file(group, "cgroup.procs", "w") as stream:
                        stream.write(f"{process.pid}\n")
                    with self._control_file(group, "cgroup.procs", "r") as stream:
                        if str(process.pid) not in stream.read().split():
                            raise Phase0Refusal("sandbox did not enter its attempt cgroup")
                    if time.time() >= launch.scope.expires_at:
                        raise Phase0Refusal("sandbox admission expired before release")
                    release.write(b"1")
            except BaseException:
                for pipe in (process.stdout, process.stdin):
                    if pipe is not None:
                        with suppress(OSError):
                            pipe.close()
                with suppress(OSError, subprocess.TimeoutExpired):
                    process.kill()
                    process.wait(timeout=self._fence_timeout)
                raise
        return _SubprocessSandbox(process, self._egress_bearer)

    def kill_and_wait(self, lease: SlotLease) -> CgroupObservation:
        with self._group(lease) as (group, identity):
            with self._control_file(group, "cgroup.kill", "w") as stream:
                stream.write("1")
            deadline = time.monotonic() + self._fence_timeout
            while True:
                observation = self._events(group, identity)
                populated = [
                    line.split() for line in observation.events.splitlines() if line.split()[:1] == ["populated"]
                ]
                if populated != [["populated", "1"]]:
                    observation.require_empty()
                    return observation
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise Phase0Refusal("cgroup.events did not reach populated 0 before the fence deadline")
                time.sleep(min(0.01, remaining))

    def _remount_read_only(self, workspace: Path) -> None:
        try:
            subprocess.run(
                ("/usr/bin/mount", "-o", "remount,bind,ro", "--", str(workspace)),
                check=True,
                close_fds=True,
                timeout=self._fence_timeout,
                env=_PROBE_ENV,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            raise Phase0Refusal("read-only workspace remount failed") from exc

    def remove_writable_views(self, lease: SlotLease) -> MountObservation:
        with self._group(lease) as (group, identity):
            self._events(group, identity).require_empty()
            mount, mounts = self._capture_mount()
            if mount.root is None:
                raise Phase0Refusal("workspace capture mount is unavailable")
            if mount.id != lease.workspace_mount_id:
                raise Phase0Refusal("workspace mount identity mismatch")
            if not mount.read_only:
                self._remount(self._workspace)
                mount, mounts = self._capture_mount()
            capture_root = mount.root
            if capture_root is None:
                raise Phase0Refusal("workspace capture mount is unavailable")
            if mount.id != lease.workspace_mount_id or not mount.read_only:
                raise Phase0Refusal("workspace read-only remount could not be observed")
            # A parent bind can expose the entire capture. An unknown root
            # on a writable view of the same device also requires refusal.
            if any(
                view.id != mount.id
                and view.device == mount.device
                and not view.read_only
                and (
                    view.root is None
                    or view.root.is_relative_to(capture_root)
                    or capture_root.is_relative_to(view.root)
                )
                for view in mounts
            ):
                raise Phase0Refusal("a writable workspace bind view remains")
            return MountObservation(mount.id, read_only=True, writable_views_removed=True)


def _digest(value: object) -> str:
    return hashlib.sha256(_encode(value)).hexdigest()


class VariantBLauncherRuntime:
    """Consume one reservation per job before allowing a subprocess to start."""

    def __init__(
        self,
        *,
        runtime_state_path: Path,
        allocator: SlotAllocator,
        runner: SandboxRunner,
        lease: SlotLease | None = None,
        attest: Callable[[bytes, str], GateProof | None] | None = None,
    ) -> None:
        self._path = runtime_state_path.absolute()
        self._allocator = allocator
        self._runner = runner
        self._lease = lease
        self._attest = attest
        with _state_database(self._path) as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS a2a_runtime_tasks (
                repo TEXT NOT NULL,
                job_id TEXT NOT NULL,
                lease_sha256 TEXT NOT NULL,
                launch_sha256 TEXT NOT NULL,
                task BLOB NOT NULL,
                cancellation_fence_sha256 TEXT,
                pending_intent BLOB,
                PRIMARY KEY (repo, job_id)
            )""")
            if not any(column[1] == "pending_intent" for column in db.execute("PRAGMA table_info(a2a_runtime_tasks)")):
                db.execute("ALTER TABLE a2a_runtime_tasks ADD COLUMN pending_intent BLOB")

    @staticmethod
    def _binding(scope: AttemptScope) -> tuple[str, str]:
        return scope.repo, scope.job_id

    def _read_task(self, scope: AttemptScope, payload: bytes, lease_sha256: str) -> A2ATask:
        if self._lease is not None and lease_sha256 != _digest(asdict(self._lease)):
            raise Phase0Refusal("recorded task belongs to another slot lease")
        try:
            return A2ATask.from_wire(_decode(payload), scope, None)
        except (KeyError, TypeError, ValueError, RecursionError) as exc:
            raise Phase0Refusal("recorded task binding mismatch") from exc

    def recorded_task(self, scope: AttemptScope) -> A2ATask | None:
        with _state_database(self._path) as db:
            row = db.execute(
                "SELECT task, lease_sha256 FROM a2a_runtime_tasks WHERE repo = ? AND job_id = ?", self._binding(scope)
            ).fetchone()
        return self._read_task(scope, *row) if row is not None else None

    def _task_and_intent(
        self, db: sqlite3.Connection, scope: AttemptScope, lease: SlotLease
    ) -> tuple[A2ATask, bytes | None] | None:
        row = db.execute(
            """SELECT task, lease_sha256, pending_intent FROM a2a_runtime_tasks
            WHERE repo = ? AND job_id = ?""",
            self._binding(scope),
        ).fetchone()
        if row is None:
            return None
        payload, lease_sha256, intent = row
        if lease_sha256 != _digest(asdict(lease)):
            raise Phase0Refusal("runtime operation is outside its consumed reservation")
        return self._read_task(scope, payload, lease_sha256), intent

    def _require_current_lease(self, lease: SlotLease) -> None:
        current = self._allocator.active_lease(lease.uids.slot)
        if current is None or not current.same_custody(lease):
            raise Phase0Refusal("runtime intent requires the current slot lease")

    def _journal_intent(self, task: A2ATask, lease: SlotLease, intent: bytes) -> None:
        # The task row binds the intent to the original task ID and full lease.
        with _state_database(self._path) as db:
            db.execute("BEGIN IMMEDIATE")
            row = self._task_and_intent(db, task.scope, lease)
            if row is None or row[0].id != task.id or row[0].state not in _ACTIVE:
                raise Phase0Refusal("runtime intent requires the recorded active task")
            if row[1] not in (None, intent):
                raise Phase0Refusal("runtime task already has a different pending intent")
            db.execute(
                "UPDATE a2a_runtime_tasks SET pending_intent = ? WHERE repo = ? AND job_id = ?",
                (intent, *self._binding(task.scope)),
            )

    def journal_cancellation(self, task: A2ATask, lease: SlotLease) -> None:
        with self._allocator.custody(lease):
            self._require_current_lease(lease)
            self._journal_intent(task, lease, _CANCEL_INTENT)

    def recover_pending(
        self, scope: AttemptScope, lease: SlotLease, *, cancel: Callable[[], A2ATask]
    ) -> A2ATask | None:
        """Resume a launcher-authorized intent under its original slot custody."""
        with self._allocator.custody(lease):
            with _state_database(self._path) as db:
                row = self._task_and_intent(db, scope, lease)
            if row is None or (intent := row[1]) is None:
                return None
            task = row[0]
            if task.state not in _ACTIVE:
                raise Phase0Refusal("terminal task retains a pending intent")
            self._require_current_lease(lease)
            if intent == _CANCEL_INTENT:
                return cancel()
            return self._complete_gate(task, lease, intent)

    def start_once(self, launch: SandboxTurn) -> A2ATask:
        scope, lease = launch.scope, launch.lease
        if (
            lease.attempt_id != scope.job_id
            or lease.generation != scope.generation
            or not lease.lease_token
            or (self._lease is not None and not self._lease.same_custody(lease))
        ):
            raise Phase0Refusal("runtime launch is outside its attempt lease")

        def start() -> A2ATask:
            lease_sha256 = _digest(asdict(lease))
            launch_sha256 = _digest((launch.turn.sha256, launch.argv, launch.uid))
            binding = self._binding(scope)
            with _state_database(self._path) as db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute(
                    "SELECT task, lease_sha256, launch_sha256 FROM a2a_runtime_tasks WHERE repo = ? AND job_id = ?",
                    binding,
                ).fetchone()
                if row is not None:
                    if row[1:] != (lease_sha256, launch_sha256):
                        raise Phase0Refusal("runtime launch differs from the consumed reservation")
                    return self._read_task(scope, row[0], row[1])
                if time.time() >= scope.expires_at:
                    raise Phase0Refusal("runtime launch admission expired")
                task = A2ATask(scope, f"task-{_digest(binding)}", "working")
                db.execute(
                    """INSERT INTO a2a_runtime_tasks (repo, job_id, lease_sha256, launch_sha256, task)
                    VALUES (?, ?, ?, ?, ?)""",
                    (*binding, lease_sha256, launch_sha256, _encode(task.to_wire())),
                )

            # A crash or ambiguous spawn leaves this binding for reconciliation.
            # Every subsequent submission observes consumption before reaching spawn.
            if time.time() >= scope.expires_at:
                raise Phase0Refusal("runtime reservation expired before spawn")
            child = self._runner.start(launch)
            Thread(target=self._finish, args=(lease, task, child), daemon=True, name="workbay-phase0-child").start()
            return task

        return self._allocator.start(lease, start)

    def _finish(self, lease: SlotLease, task: A2ATask, child: RunningSandbox) -> None:
        try:
            body = child.read_result(max(0.0, task.scope.expires_at - time.time()))
            result = _object(_decode(body))
        except (OSError, ValueError, TypeError, RecursionError, subprocess.SubprocessError):
            result = None

        def publish() -> None:
            # Even a successful leader can leave background processes. Keep the
            # lease held if the subtree cannot be proved empty.
            observation = self.kill_and_wait(lease)
            if observation.identity != lease.cgroup_identity:
                raise Phase0Refusal("terminal task cgroup identity mismatch")
            observation.require_empty()
            if result is None:
                self._settle(replace(task, state="failed"), lease)
            elif self._attest is None:
                self._settle(replace(task, state="completed", result=result), lease)
            else:
                try:
                    handoff = _object(result["result"]) if "result" in result else None
                    verdict, request_id = result["verdict"], result["verdict_request_id"]
                    if not isinstance(verdict, str) or not isinstance(request_id, str):
                        raise Phase0Refusal("gate requires a typed verdict and provider request ID")
                    intent = _encode(
                        {
                            "verdict": base64.b64encode(verdict.encode("utf-8")).decode("ascii"),
                            "request_id": request_id,
                            "handoff": handoff,
                        }
                    )
                except (KeyError, TypeError, ValueError, RecursionError):
                    self._settle(replace(task, state="failed"), lease)
                    return
                self._journal_intent(task, lease, intent)
                self._complete_gate(task, lease, intent)

        try:
            self._allocator.start(lease, publish)
        except (GatewayRefusal, Phase0Refusal, OSError, subprocess.SubprocessError):
            # Closed admission or inconclusive observations leave custody for
            # the cancellation path or restart reconciliation.
            pass

    def _complete_gate(self, task: A2ATask, lease: SlotLease, intent: bytes) -> A2ATask:
        if self._attest is None:
            raise Phase0Refusal("pending gate intent requires its attestation policy")
        try:
            packet = _object(_decode(intent))
            verdict = base64.b64decode(packet["verdict"], validate=True)
            request_id = packet["request_id"]
            handoff = packet["handoff"]
            if not isinstance(request_id, str) or (handoff is not None and not isinstance(handoff, dict)):
                raise ValueError("invalid pending gate fields")
        except (KeyError, TypeError, ValueError, RecursionError) as exc:
            raise Phase0Refusal("invalid pending gate intent") from exc
        gate = self._attest(verdict, request_id)
        if gate is None:
            return self._settle(replace(task, state="failed"), lease, intent=intent)
        completed = replace(task, state="completed", result=handoff, gate=gate)
        return self._settle(completed, lease, intent=intent)

    def _settle(
        self, task: A2ATask, lease: SlotLease, fence_sha256: str | None = None, *, intent: bytes | None = None
    ) -> A2ATask:
        with _state_database(self._path) as db:
            db.execute("BEGIN IMMEDIATE")
            row = self._task_and_intent(db, task.scope, lease)
            if row is None:
                raise Phase0Refusal("terminal task is outside its consumed reservation")
            recorded, pending = row
            if recorded.id != task.id:
                raise Phase0Refusal("terminal task ID differs from the recorded binding")
            if recorded.state not in _ACTIVE:
                return recorded
            if pending != intent and not (pending is None and intent == _CANCEL_INTENT):
                raise Phase0Refusal("terminal task conflicts with a pending runtime intent")
            db.execute(
                """UPDATE a2a_runtime_tasks SET task = ?, cancellation_fence_sha256 = ?, pending_intent = NULL
                WHERE repo = ? AND job_id = ?""",
                (_encode(task.to_wire()), fence_sha256, *self._binding(task.scope)),
            )
            return task

    def kill_and_wait(self, lease: SlotLease) -> CgroupObservation:
        return self._runner.kill_and_wait(lease)

    def remove_writable_views(self, lease: SlotLease) -> MountObservation:
        return self._runner.remove_writable_views(lease)

    def record_cancellation(self, scope: AttemptScope, fence: CgroupFenceReceipt) -> A2ATask:
        def cancel() -> A2ATask:
            task = self.recorded_task(scope)
            if task is None:
                raise Phase0Refusal("cancellation requires a recorded task")
            return self._settle(
                A2ATask(scope, task.id, "canceled"), fence.lease, fence.receipt_sha256, intent=_CANCEL_INTENT
            )

        return self._allocator.export(fence.lease, fence, cancel)


class EgressGatewayUnixServer(_Phase0HTTPServer):
    """Serve a single attempt's HTTP model-call shim via its Unix socket."""

    def __init__(
        self, gateway: EgressGateway, scope: AttemptScope, socket_path: Path, *, socket_mode: int = 0o666
    ) -> None:
        self.gateway = gateway
        self.scope = scope
        super().__init__(_EgressRequestHandler, socket_path=socket_path, socket_mode=socket_mode)


class _EgressRequestHandler(BaseHTTPRequestHandler):
    timeout = 5
    server: EgressGatewayUnixServer

    def log_message(self, format: str, *args: Any) -> None:
        pass

    def _reply(self, status: HTTPStatus, body: bytes, *, extra_headers: Sequence[tuple[str, str]] = ()) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        for name, value in extra_headers:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:
        if self.path != _GATEWAY_PATH:
            self._reply(HTTPStatus.NOT_FOUND, b'{"error":"unknown gateway operation"}')
            return
        lengths = self.headers.get_all("Content-Length", [])
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,16}", lengths[0]) or "Transfer-Encoding" in self.headers:
            self._reply(HTTPStatus.BAD_REQUEST, b'{"error":"invalid HTTP framing"}')
            return
        credentials = self.headers.get_all("Authorization", [])
        if len(credentials) != 1 or not credentials[0].startswith("Bearer "):
            self._reply(HTTPStatus.UNAUTHORIZED, b'{"error":"gateway refused request"}')
            return
        try:
            gateway, scope = self.server.gateway, self.server.scope
            peer = self.server.connection_peer(self.connection)
            if peer is None:
                raise GatewayRefusal("gateway requires Unix peer credentials")
            size = int(lengths[0])
            limit = gateway.authorize_egress(scope, peer=peer, bearer=credentials[0][7:])
            if size > limit:
                self._reply(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, b'{"error":"request exceeds admitted limit"}')
                return
            headers = [(name, value) for name, value in self.headers.items() if name.lower() not in _FRAME_HEADERS]
            body = self.rfile.read(size)
            if len(body) != size:
                raise GatewayRefusal("incomplete HTTP body")
            extra_headers: Sequence[tuple[str, str]] = ()
            if hasattr(gateway, "model_call_reply"):
                reply = gateway.model_call_reply(
                    scope, peer=peer, method="POST", path=self.path, headers=headers, body=body
                )
                request_id = reply.provider_request_id
                # Header parsing must preserve the exact ID used to sign the verdict.
                if (
                    not isinstance(request_id, str)
                    or not request_id
                    or not request_id.isascii()
                    or not request_id.isprintable()
                    or request_id != request_id.strip()
                ):
                    raise GatewayRefusal("invalid provider request ID for HTTP response")
                response = reply.body
                extra_headers = (("X-WorkBay-Request-Id", request_id),)
            else:
                response = gateway.model_call(
                    scope, peer=peer, method="POST", path=self.path, headers=headers, body=body
                )
        except (GatewayRefusal, TimeoutError):
            self._reply(HTTPStatus.UNAUTHORIZED, b'{"error":"gateway refused request"}')
        else:
            self._reply(HTTPStatus.OK, response, extra_headers=extra_headers)
