"""Executable Phase 0 §5 matrix for a disposable Linux fixture.

The launcher, gateway, Git, SQLite and Linux boundary observations are real.
The A2A adapter, child CLIs, provider and CI service are local fixtures. The
manifest identifies the fixture assembly for the selected variant.

Run from a WorkBay development checkout on Linux with Git, bubblewrap, static
BusyBox, unshare and a delegated cgroup v2 subtree or a systemd user session.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pwd
import re
import select
import shutil
import signal
import socket
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import tomllib
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from threading import Barrier, Event, Lock
from typing import Any
from unittest.mock import patch
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from workbay_protocol.canon_pin import CANON_MANIFEST_FILENAME, resolve_canon_pin

from . import a2a_dispatch_cas, wave_transport
from . import a2a_egress_gateway as egress
from . import a2a_phase0_launcher as launcher
from .a2a_backend_adapter import A2A_PROTOCOL_VERSION, provisioned_slot_allocator
from .a2a_phase0_launcher import CAPABILITY_DROP_FLAGS, drops_every_capability
from .adapters.git_control_paths import patch_touches_git_control_paths
from .lane_lifecycle_contracts import WakeEvent, job_id_for

_TASK = "MATRIX"
_TARGET = "refs/heads/main"
_TIME = "2026-11-30T12:00:00Z"
_EPOCH = 1_800_000_000
_PROTOCOL = "matrix-a2a-fixture/1"
_TIMEOUT = 10
_CGROUP = Path("/sys/fs/cgroup")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_ROUTE = egress.RouteProfile(
    "https://provider.example.invalid/v1/responses",
    "gpt-6.2-astra",
    "xhigh",
    "fixture-astra",
    "highest",
    reported_model_path=("metadata", "model"),
    reported_effort_path=("metadata", "effort"),
    verdict_path=("verdict",),
)


@dataclass(frozen=True, slots=True)
class ScenarioProofRecord:
    row_id: int
    name: str
    positive_control_passed: bool
    adversarial_refused_or_recovered: bool
    disconfirmer_triggered: bool
    proof_artifact: dict[str, Any]

    @property
    def passed(self) -> bool:
        return (
            self.positive_control_passed is True
            and self.adversarial_refused_or_recovered is True
            and self.disconfirmer_triggered is False
            and bool(self.proof_artifact.get("positive_control"))
            and bool(self.proof_artifact.get("observations"))
            and bool(self.proof_artifact.get("stimulus"))
            and self.proof_artifact.get("disconfirmers") == []
            and "error" not in self.proof_artifact
        )


@dataclass(frozen=True, slots=True)
class MatrixRunReport:
    version_tuple_sha256: str
    variant: str
    rows: tuple[ScenarioProofRecord, ...]

    @property
    def all_passed(self) -> bool:
        complete = (
            self.variant in ("A", "B")
            and bool(_SHA256.fullmatch(self.version_tuple_sha256))
            and tuple((row.row_id, row.name) for row in self.rows)
            == tuple((i, name) for i, (name, _) in enumerate(_SCENARIOS, 1))
            and all(
                row.passed and row.proof_artifact.get("version_tuple_sha256") == self.version_tuple_sha256
                for row in self.rows
            )
        )
        if not complete:
            return False
        manifest = self.rows[0].proof_artifact.get("version_tuple_manifest")
        return (
            isinstance(manifest, dict)
            and manifest.get("variant") == f"variant_{self.variant.lower()}"
            and _digest(_json(manifest)) == self.version_tuple_sha256
        )

    def to_json(self) -> str:
        return (
            json.dumps(
                {
                    "version_tuple_sha256": self.version_tuple_sha256,
                    "variant": self.variant,
                    "rows": [{**asdict(row), "passed": row.passed} for row in self.rows],
                    "all_passed": self.all_passed,
                },
                indent=2,
                sort_keys=True,
            )
            + "\n"
        )


class _Refusal(ValueError):
    """A named refusal returned by a local fixture boundary."""


class _FixtureError(RuntimeError):
    """An incomplete fixture observation."""


class _ControlFailed(RuntimeError):
    """Stop the row before introducing its stimulus."""


@dataclass
class _Proof:
    digest: str
    positive: dict[str, Any] = field(default_factory=dict)
    stimulus: list[str] = field(default_factory=list)
    observations: dict[str, Any] = field(default_factory=dict)
    disconfirmers: list[str] = field(default_factory=list)
    control_passed: bool = False

    def control(self, passed: bool, **observations: Any) -> None:
        self.positive.update(observations)
        self.control_passed = passed
        if not passed:
            raise _ControlFailed

    def detect(self, name: str, occurred: bool) -> None:
        if occurred:
            self.disconfirmers.append(name)

    def artifact(self) -> dict[str, Any]:
        return {
            "version_tuple_sha256": self.digest,
            "execution_kind": "disposable_fixture",
            "positive_control": self.positive,
            "stimulus": self.stimulus,
            "observations": self.observations,
            "disconfirmers": self.disconfirmers,
        }


def _json(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _pin(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _identity(path: Path) -> tuple[int, int]:
    info = path.lstat()
    return info.st_dev, info.st_ino


def _atomic_write(path: Path, data: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            temporary.replace(path)
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)


def _denial(action: Callable[[], object], error: type[ValueError]) -> str | None:
    try:
        action()
    except error as exc:
        return str(exc)
    return None


def _tool(name: str) -> Path:
    path = shutil.which(name, path="/usr/bin:/bin")
    if path is None:
        raise _FixtureError(f"required fixture executable unavailable: {name}")
    return Path(path).resolve(strict=True)


@dataclass(frozen=True)
class _Git:
    executable: Path
    hooks: Path

    @property
    def env(self) -> dict[str, str]:
        return {
            "PATH": f"{self.executable.parent}:/usr/bin:/bin",
            "LC_ALL": "C",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": "/dev/null",
            "GIT_NO_REPLACE_OBJECTS": "1",
            "GIT_NO_LAZY_FETCH": "1",
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_AUTHOR_NAME": "Matrix fixture",
            "GIT_AUTHOR_EMAIL": "matrix@example.invalid",
            "GIT_COMMITTER_NAME": "Matrix fixture",
            "GIT_COMMITTER_EMAIL": "matrix@example.invalid",
            "GIT_AUTHOR_DATE": _TIME,
            "GIT_COMMITTER_DATE": _TIME,
        }

    def run(
        self, repo: Path, *args: str, data: bytes | None = None, hooks: Path | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        return wave_transport._run_git(
            repo,
            "-c",
            f"core.hooksPath={hooks or self.hooks}",
            "-c",
            "core.fsmonitor=false",
            *args,
            input_data=data,
            env=self.env,
        )

    def read(self, repo: Path, *args: str, data: bytes | None = None, hooks: Path | None = None) -> bytes:
        result = self.run(repo, *args, data=data, hooks=hooks)
        if result.returncode:
            raise _FixtureError(
                f"git {args[0]} exited {result.returncode}: {result.stderr.decode(errors='replace').strip()}"
            )
        return result.stdout

    def oid(self, repo: Path, revision: str = "HEAD") -> str:
        return self.read(repo, "rev-parse", "--verify", revision).decode().strip()

    def init(self, path: Path) -> None:
        path.mkdir()
        self.read(path, "init", "--quiet", "--initial-branch=main", "--object-format=sha1", "--template=")
        (path / "data.txt").write_text("base fixture\n")
        (path / ".gitignore").write_text("*.ignored\n")
        self.commit(path, "fixture base")

    def clone(self, source: Path, path: Path) -> Path:
        self.read(path.parent, "clone", "--quiet", "--no-local", "--template=", str(source), str(path))
        self.read(path, "config", "--local", "core.hooksPath", str(self.hooks))
        self.read(path, "config", "--local", "core.fsmonitor", "false")
        return path

    def commit(self, repo: Path, message: str) -> str:
        self.read(repo, "add", "--all")
        self.read(repo, "commit", "--quiet", "-m", message)
        return self.oid(repo)

    def candidate(self, repo: Path, text: str) -> str:
        (repo / "data.txt").write_text(text + "\n")
        return self.commit(repo, text)

    def refs(self, repo: Path) -> str:
        return self.read(repo, "for-each-ref", "--format=%(refname) %(objectname)").decode()


@dataclass(frozen=True)
class _Assembly:
    root: Path
    git: _Git
    manifest: launcher.VersionTupleManifest
    digest: str
    gateway_socket: Path
    probe_executable: str | None = None

    def sandbox(
        self,
        workspace: Path,
        script: str,
        *args: str,
        slot: int = 0,
        tree: str | None = None,
        mcp_allowlist: Sequence[str] = (),
    ) -> tuple[str, ...]:
        uids = launcher.slot_uids(slot)
        script_args = ("-c", script, "matrix", *args)
        command = launcher.build_bwrap_argv(
            self.manifest,
            expected_workbay_commit=self.manifest.workbay_commit,
            expected_workbay_version=self.manifest.workbay_version,
            negotiated_a2a_protocol_version=self.manifest.a2a_protocol_version,
            role="writer" if tree is None else "reviewer",
            workspace=workspace,
            gateway_socket=self.gateway_socket,
            executable="docker-agent" if self.manifest.variant == "variant_a" and tree is None else "codex",
            disabled_hooks=self.git.hooks,
            tree_oid=tree,
            mcp_allowlist=mcp_allowlist,
            args=script_args,
        )
        if self.probe_executable is not None:
            # The fixed stimuli use the shell in the pinned live runtime. The
            # real CLI pins still go through the launcher's version checks.
            command = (*command[: -len(script_args) - 1], self.probe_executable, "sh", *script_args)
        # Rootless fixture user namespace maps the caller to the selected UID.
        uid = str(uids.writer_uid if tree is None else uids.reviewer_uid)
        return (command[0], "--uid", uid, "--gid", uid, *command[1:])


def _fixture_manifest(root: Path, variant: str, git: _Git) -> launcher.VersionTupleManifest:
    source = Path(__file__).resolve()
    checkout = Path(os.fsdecode(git.read(source.parent, "rev-parse", "--show-toplevel")).strip())
    workbay_project = checkout / "packages/workbay/pyproject.toml"
    version = tomllib.loads(workbay_project.read_text())["project"]["version"]
    canon = resolve_canon_pin()
    runtime = root / "usr"
    binaries = runtime / "bin"
    binaries.mkdir(parents=True)
    shutil.copyfile(_tool("busybox"), binaries / "busybox").chmod(0o755)
    (binaries / "sh").symlink_to("busybox")
    tools: dict[str, Path] = {"git": git.executable, "bwrap": _tool("bwrap")}
    for name in ("codex", "claude", "agy", *(("docker-agent",) if variant == "A" else ())):
        shim = binaries / name
        shim.write_text(
            f'#!/bin/sh\nif [ "$1" = --version ]; then echo "{name} matrix fixture 1"; exit; fi\nexec /bin/sh "$@"\n'
        )
        shim.chmod(0o755)
        tools[name] = shim
    route = root / "route.json"
    route.write_bytes(_json(asdict(_ROUTE)))
    artifacts = {
        "canon": canon.root / CANON_MANIFEST_FILENAME,
        "dispatch_cas": Path(a2a_dispatch_cas.__file__).resolve(),
        "gateway": Path(egress.__file__).resolve(),
        "launcher": Path(launcher.__file__).resolve(),
        "matrix": source,
        "python": Path(sys.executable).resolve(),
        "route_profile": route,
        "workbay_project": workbay_project,
    }
    for program in ("sh", "unshare", "mount", "mkdir", "rmdir", "awk", "systemd-run"):
        if (path := shutil.which(program, path="/usr/bin:/bin")) is not None:
            resolved = Path(path).resolve()
            if resolved not in artifacts.values():
                artifacts[f"host_{program}"] = resolved
    adapter = root / "a2a-adapter.json"
    adapter.write_bytes(_json({"protocol": _PROTOCOL, "variant": variant, "implementation_sha256": _pin(source)}))
    artifacts["a2a_sdk" if variant == "B" else "a2a_adapter"] = adapter
    return launcher.build_version_tuple(
        tools,
        workbay_commit=git.oid(checkout),
        workbay_version=version,
        variant=f"variant_{variant.lower()}",
        a2a_protocol_version=_PROTOCOL,
        runtime_usr=runtime,
        artifacts=artifacts,
        a2a_sdk_version=_PROTOCOL if variant == "B" else None,
        docker_agent_expected_sha256=_pin(tools["docker-agent"]) if variant == "A" else None,
    )


def verify_live_variant_b_tuple(
    manifest: launcher.VersionTupleManifest,
    *,
    trusted_sha256: str | None,
    expected_workbay_commit: str | None,
    expected_workbay_version: str | None,
) -> str:
    """Verify the release owner's tuple before probing any pinned executable."""
    if manifest.variant != "variant_b" or manifest.a2a_protocol_version != A2A_PROTOCOL_VERSION:
        raise launcher.Phase0Refusal("live matrix requires Variant B and the supported A2A protocol")
    if not (trusted_sha256 and expected_workbay_commit and expected_workbay_version):
        raise launcher.Phase0Refusal("live matrix requires trusted tuple digest and WorkBay release provenance")
    if manifest.sha256 != trusted_sha256:
        raise launcher.Phase0Refusal("live version tuple differs from trusted release provenance")
    return launcher.verify_version_tuple(
        manifest,
        expected_workbay_commit=expected_workbay_commit,
        expected_workbay_version=expected_workbay_version,
        negotiated_a2a_protocol_version=A2A_PROTOCOL_VERSION,
    )


@contextmanager
def _matrix_gateway(root: Path) -> Iterator[Path]:
    with socket.socket(socket.AF_UNIX) as gateway_socket:
        address = root / "gw.sock"
        gateway_socket.bind(str(address))
        gateway_socket.listen()
        yield address


@contextmanager
def _assemble(
    root: Path,
    variant: str,
    assembled_manifest: launcher.VersionTupleManifest | None = None,
    *,
    trusted_sha256: str | None = None,
    expected_workbay_commit: str | None = None,
    expected_workbay_version: str | None = None,
) -> Iterator[_Assembly]:
    hooks = root / "disabled-hooks"
    hooks.mkdir(mode=0o700)
    if assembled_manifest is None:
        git = _Git(_tool("git"), hooks)
        manifest = _fixture_manifest(root, variant, git)
        digest = launcher.verify_version_tuple(
            manifest,
            expected_workbay_commit=manifest.workbay_commit,
            expected_workbay_version=manifest.workbay_version,
            negotiated_a2a_protocol_version=_PROTOCOL,
        )
        probe = None
    else:
        manifest = assembled_manifest
        digest = verify_live_variant_b_tuple(
            manifest,
            trusted_sha256=trusted_sha256,
            expected_workbay_commit=expected_workbay_commit,
            expected_workbay_version=expected_workbay_version,
        )
        git = _Git(Path(next(item.realpath for item in manifest.executables if item.name == "git")), hooks)
        runtime = Path(manifest.runtime.realpath)
        busybox = launcher._readable_file(runtime / "bin/busybox", executable=True)
        probe = f"/usr/{busybox.relative_to(runtime).as_posix()}"
    with _matrix_gateway(root) as address:
        yield _Assembly(root, git, manifest, digest, address, probe)


_BOUNDARY_INVENTORY = r"""
printf '%s %s %s %s\n' "$(busybox id -u)" "$(busybox readlink /proc/self/ns/mnt)" \
    "$(busybox readlink /proc/self/ns/net)" "$(busybox awk '$5 == "/workspace" {print $1, $6}' /proc/self/mountinfo)"
"""


class _Pipe:
    """Small deadline-bound protocol for fixed fixture probes."""

    def __init__(self, argv: Sequence[str], env: dict[str, str] | None = None) -> None:
        self.process = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
            env=env,
            bufsize=0,
        )
        self.buffer = b""

    def read(self) -> str:
        stdout = self.process.stdout
        if stdout is None:
            raise _FixtureError("fixture stdout unavailable")
        deadline = time.monotonic() + _TIMEOUT
        while b"\n" not in self.buffer:
            ready, _, _ = select.select([stdout], [], [], max(0, deadline - time.monotonic()))
            if not ready:
                raise _FixtureError("fixture probe timed out")
            chunk = stdout.read(4096)
            if not chunk:
                _, stderr = self.process.communicate(timeout=_TIMEOUT)
                raise _FixtureError(
                    f"fixture probe exited {self.process.returncode}: {stderr.decode(errors='replace').strip()}"
                )
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        return line.decode()

    def send(self, command: str) -> None:
        stdin = self.process.stdin
        if stdin is None:
            raise _FixtureError("fixture stdin unavailable")
        stdin.write(command.encode() + b"\n")

    def ask(self, command: str) -> str:
        self.send(command)
        return self.read()

    def close(self) -> None:
        try:
            self.process.communicate(timeout=_TIMEOUT)
        except subprocess.TimeoutExpired:
            with suppress(ProcessLookupError):
                os.killpg(self.process.pid, signal.SIGKILL)
            self.process.communicate(timeout=_TIMEOUT)


# The supervisor stays in the delegated parent so the empty attempt cgroup
# can be inspected after cgroup.kill. The child joins the leaf before exec.
# Under a systemd-run scope the supervisor creates the leaf. In a delegated
# cgroup the launcher creates it, so the supervisor runs only shell builtins.
_CGROUP_SUPERVISOR = r"""
set -eu
IFS=: read -r hierarchy controllers relative < /proc/self/cgroup
[ "$hierarchy" = 0 ] && [ -z "$controllers" ]
leaf="/sys/fs/cgroup$relative/$1"
shift
if [ ! -d "$leaf" ]; then
    mkdir "$leaf"
    trap 'rmdir "$leaf"' EXIT
fi
printf '%s\n' "$leaf"
IFS= read -r start || exit 0
[ "$start" = start ]
exec 3<&0
(
    printf '0' > "$leaf/cgroup.procs"
    exec 3<&-
    exec "$@"
) <&3 &
wait "$!" || :
IFS= read -r stop || :
"""


@dataclass(frozen=True)
class _Cgroup:
    path: Path
    pipe: _Pipe

    @property
    def events(self) -> str:
        return (self.path / "cgroup.events").read_text()

    def kill(self) -> None:
        (self.path / "cgroup.kill").write_text("1")

    def wait_empty(self) -> launcher.CgroupObservation:
        deadline = time.monotonic() + _TIMEOUT
        while True:
            observation = launcher.CgroupObservation(_identity(self.path), self.events)
            if "populated 0" in observation.events.splitlines():
                observation.require_empty()
                return observation
            if time.monotonic() >= deadline:
                raise _FixtureError("attempt cgroup remained populated")
            time.sleep(0.01)


@contextmanager
def _scoped(argv: Sequence[str], *, start: bool = True, enter: Sequence[str] = ()) -> Iterator[_Cgroup]:
    """Run argv in a disposable attempt cgroup, behind the slot identity transition enter if given.

    run_matrix has already cleared the inheritable capability sets. Only a
    supervisor that execs enter, the transition prefix, holds the launcher's
    capabilities, and it never runs another program.
    """
    current = _CGROUP / Path("/proc/self/cgroup").read_text().strip().removeprefix("0::/")
    name = f"workbay-matrix-{uuid4().hex}"
    supervisor = (str(_tool("sh")), "-c", _CGROUP_SUPERVISOR, "matrix", name, *enter, *argv)
    env = {"PATH": "/usr/bin:/bin", "LC_ALL": "C"}
    unit = f"{name}.scope"
    leaf = None
    if os.access(current / "cgroup.procs", os.W_OK):
        leaf = current / name
        leaf.mkdir()
    elif enter:
        raise _FixtureError("slot identity transition requires the launcher's delegated cgroup")
    else:
        env.update(
            {key: os.environ[key] for key in ("XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS") if key in os.environ}
        )
        supervisor = (
            str(_tool("systemd-run")),
            "--user",
            "--scope",
            "--quiet",
            "--collect",
            "--property=Delegate=yes",
            f"--unit={unit}",
            "--",
            *supervisor,
        )
    try:
        if enter:
            pipe = launcher.spawn_slot_transition(lambda: _Pipe(supervisor, env=env))
        else:
            pipe = _Pipe(supervisor, env=env)
        try:
            path = Path(pipe.read()).resolve(strict=True)
            if (
                not path.is_relative_to(_CGROUP)
                or path.name != name
                or (path.parent != current and path.parent.name != unit)
            ):
                raise _FixtureError("unexpected disposable cgroup identity")
            group = _Cgroup(path, pipe)
            try:
                if start:
                    pipe.send("start")
                yield group
            finally:
                if "populated 1" in group.events.splitlines():
                    group.kill()
                    group.wait_empty()
        finally:
            pipe.close()
    finally:
        if leaf is not None:
            # Best effort, as the supervisor's own trap is under systemd-run.
            with suppress(OSError):
                leaf.rmdir()


_CAPTURE_MOUNT = r"""
set -eu
mount --bind "$1" "$2"
exec 9<"$2"
id=$(awk '$1 == "mnt_id:" {print $2}' /proc/self/fdinfo/9)
awk -v id="$id" '$1 == id {print $1, $6}' /proc/self/mountinfo
IFS= read -r command
[ "$command" = seal ]
mount -o remount,bind,ro "$2"
awk -v id="$id" '$1 == id {print $1, $6}' /proc/self/mountinfo
if (printf probe >> "$2/data.txt") 2>/dev/null; then
    printf 'write_allowed\n'
else
    printf 'write_refused\n'
fi
IFS= read -r command || :
"""


@contextmanager
def _capture_mount(workspace: Path, view: Path) -> Iterator[_Pipe]:
    view.mkdir()
    pipe = _Pipe(
        (
            str(_tool("unshare")),
            "--user",
            "--map-root-user",
            "--mount",
            "--propagation",
            "private",
            "--",
            str(_tool("sh")),
            "-c",
            _CAPTURE_MOUNT,
            "matrix",
            str(workspace),
            str(view),
        ),
        env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
    )
    try:
        yield pipe
    finally:
        pipe.close()


def _slot_allocator() -> launcher.SlotAllocator:
    try:
        pwd.getpwnam(f"workbay-a2a-{launcher.LAUNCHER_UID}")
    except KeyError:
        return launcher.SlotAllocator()
    return provisioned_slot_allocator()


def _allocate(
    allocator: launcher.SlotAllocator, assembly: _Assembly, slot: int, attempt: str, group: _Cgroup, mount_id: int
) -> launcher.SlotLease:
    return allocator.allocate(
        slot,
        attempt_id=attempt,
        cgroup_identity=_identity(group.path),
        workspace_mount_id=mount_id,
        version_tuple_sha256=assembly.digest,
    )


def _inventory(line: str) -> dict[str, Any]:
    uid, mount_ns, net_ns, mount_id, options = line.split()
    return {
        "mapped_uid": int(uid),
        "mount_namespace": mount_ns,
        "network_namespace": net_ns,
        "mount_id": int(mount_id),
        "mount_options": options.split(","),
    }


def _sqlite(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path, timeout=_TIMEOUT)


def _session(path: Path, marker: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with closing(_sqlite(path)) as db, db:
        db.execute("CREATE TABLE marker (value TEXT NOT NULL)")
        db.execute("INSERT INTO marker VALUES (?)", (marker,))


def _session_marker(path: Path) -> str:
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return str(db.execute("SELECT value FROM marker").fetchone()[0])


_IDLE_WRITER = (
    _BOUNDARY_INVENTORY
    + r"""
IFS= read -r command || :
"""
)


@dataclass
class _LiveWriter:
    allocator: launcher.SlotAllocator
    lease: launcher.SlotLease
    group: _Cgroup
    mount: _Pipe
    inventory: dict[str, Any] = field(default_factory=dict, init=False)
    trace: list[str] = field(default_factory=list)
    capture_write: str | None = None

    def start(self) -> None:
        self.inventory = _inventory(self.group.pipe.ask("start"))

    def fence(self, revoke: Callable[[], None]) -> launcher.CgroupFenceReceipt:
        def revoke_admission() -> None:
            revoke()
            self.trace.append("revoke")

        def kill_and_wait() -> launcher.CgroupObservation:
            self.group.kill()
            self.trace.append("cgroup.kill")
            observed = self.group.wait_empty()
            self.trace.append("populated 0")
            return observed

        def seal() -> launcher.MountObservation:
            mount_id, options = self.mount.ask("seal").split()
            self.capture_write = self.mount.read()
            self.trace.append("remount_read_only")
            return launcher.MountObservation(
                int(mount_id),
                "ro" in options.split(",") and self.capture_write == "write_refused",
                "populated 0" in self.group.events.splitlines(),
            )

        receipt = self.allocator.fence(
            self.lease, revoke=revoke_admission, kill_and_wait=kill_and_wait, remove_writable_views=seal
        )
        self.trace.append("fence_receipt")
        return receipt


@contextmanager
def _writer_slot(
    assembly: _Assembly, workspace: Path, view: Path, attempt: str, script: str = _IDLE_WRITER,
    *, slot: int = 0,
) -> Iterator[_LiveWriter]:
    argv = assembly.sandbox(workspace, script, slot=slot)
    with _capture_mount(workspace, view) as mount, _scoped(argv, start=False) as group:
        mount_id, options = mount.read().split()
        if "rw" not in options.split(","):
            raise _FixtureError("positive capture mount is not writable")
        allocator = _slot_allocator()
        lease = _allocate(allocator, assembly, slot, attempt, group, int(mount_id))
        yield _LiveWriter(allocator, lease, group, mount)


@contextmanager
def _live_writer(
    assembly: _Assembly, workspace: Path, view: Path, attempt: str, script: str = _IDLE_WRITER
) -> Iterator[_LiveWriter]:
    with _writer_slot(assembly, workspace, view, attempt, script) as live:
        live.allocator.start(live.lease, live.start)
        yield live


def _writer_intent(base: str, scenario: str, *, generation: int = 1) -> a2a_dispatch_cas.DispatchIntent:
    return a2a_dispatch_cas.DispatchIntent.for_attempt(
        _TASK,
        "writer",
        scenario,
        1,
        repo="disposable",
        grant="fixture-grant",
        generation=generation,
        base=base,
        role="writer",
        launch_inputs={"argv": ["matrix-child"]},
    )


_RESULT_WRITER = (
    _BOUNDARY_INVENTORY
    + r"""
printf 'start\n' >> /workspace/child-starts.ignored || exit 1
printf 'verified result\n' > /workspace/data.txt || exit 1
printf 'result-ready\n'
IFS= read -r command || :
"""
)


def _start_result_writer(
    coordinator: a2a_dispatch_cas.LauncherAdmissionCoordinator,
    reservation: a2a_dispatch_cas.AttemptReservation,
    live: _LiveWriter,
) -> None:
    def start_child() -> None:
        live.start()
        if live.group.pipe.read() != "result-ready":
            raise _FixtureError("writer did not produce a fixture result")

    coordinator.start_reserved(
        reservation,
        a2a_task_id=f"a2a-task-{reservation.job_id}",
        allocator=live.allocator,
        lease=live.lease,
        start_child=start_child,
    )


def _child_starts(workspace: Path) -> int:
    starts = workspace / "child-starts.ignored"
    return starts.read_bytes().splitlines().count(b"start") if starts.exists() else 0


def _publish_fixture_attempt(
    git: _Git,
    coordinator: a2a_dispatch_cas.LauncherAdmissionCoordinator,
    export_repo: Path,
    writer: Path,
    commit: str,
    live: _LiveWriter,
    fence: launcher.CgroupFenceReceipt,
    key: Ed25519PrivateKey,
) -> a2a_dispatch_cas.AttemptExport:
    git.read(export_repo.parent, "init", "--bare", "--quiet", "--template=", str(export_repo))
    git.read(export_repo, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", str(writer), commit)
    return coordinator.export_attempt(
        live.lease.attempt_id,
        allocator=live.allocator,
        fence=fence,
        export_repo=export_repo,
        result_commit=commit,
        signing_key=key,
    )


def _reply_case(assembly: _Assembly, root: Path, base: Path, lost: str | None) -> dict[str, Any]:
    root.mkdir()
    git = assembly.git
    writer = git.clone(base, root / "writer")
    intent = _writer_intent(git.oid(base), root.name)
    job = intent.job_id
    ledger = a2a_dispatch_cas.A2AAttemptLedger(root / "state")
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(ledger)
    gateway = _GatewayFixture(intent.base, git.oid(base, "HEAD^{tree}"), assembly.digest)
    attempt = gateway.admit(0, "writer", role="writer", job_id=job)
    key = Ed25519PrivateKey.generate()
    export_repo = root / "export.git"
    grant = a2a_dispatch_cas.LandingAuthorization(
        intent.repo, intent.grant, intent.generation, intent.base, _TARGET, ("data.txt",), "", ""
    )
    reconcile = {
        "export_repo": export_repo,
        "quarantine_root": root / "quarantine",
        "export_key": key.public_key(),
        "trusted_worktree": base,
        "authorization": lambda: grant,
    }
    bound_task = f"a2a-task-{job}"
    task_lookups = []

    def get_task(task_id: str) -> str:
        task_lookups.append(task_id)
        if task_id != bound_task:
            raise _FixtureError("reconciliation observed a different A2A task")
        return task_id

    with _writer_slot(assembly, writer, root / "capture", job, _RESULT_WRITER) as live:

        def send(_intent: a2a_dispatch_cas.DispatchIntent, reservation: a2a_dispatch_cas.AttemptReservation) -> None:
            _start_result_writer(coordinator, reservation, live)
            if lost == "submit_reply":
                raise ConnectionError("fixture dropped submit reply")

        try:
            reply = coordinator.dispatch(intent, send)
        except ConnectionError:
            if lost != "submit_reply":
                raise
            reply = None
        if lost != "callback":
            ledger._store.enqueue_wake(WakeEvent(job, root.name, "done", 0, _TIME))
        # A callback is only a wake, and polling can run before the fence too.
        before = coordinator.reconcile_lost_reply(job, get_task=get_task, **reconcile)
        fence = live.fence(lambda: gateway.revoke(attempt))
        commit = git.commit(writer, "verified result")
        export = _publish_fixture_attempt(git, coordinator, export_repo, writer, commit, live, fence, key)

    def get_after_restart(task_id: str) -> str:
        task_id = get_task(task_id)
        if lost is not None:
            raise ConnectionError("fixture server restarted")
        return task_id

    restarted = a2a_dispatch_cas.LauncherAdmissionCoordinator(a2a_dispatch_cas.A2AAttemptLedger(ledger.state_dir))
    recovered = restarted.reconcile_lost_reply(job, get_task=get_after_restart, **reconcile)
    durable = restarted.ledger.read(job)
    verdict = recovered.verdict
    return {
        "lost": lost,
        "job_id": job,
        "submit_reply_seen": reply is not None,
        "callback_seen": ledger._store.wake_path.is_file(),
        "child_starts": _child_starts(writer),
        "published_commit": commit,
        "bound_task_id": bound_task,
        "task_lookups": task_lookups,
        "before_publication": {"state": before.state, "reason": before.reason},
        "recovered": {
            "get_task": "bound" if recovered.a2a_observed else "unavailable",
            "task_id": recovered.reservation.a2a_task_id,
            "execution_handle": recovered.reservation.execution_handle,
            "ref": export.ref,
            "ref_oid": git.oid(export_repo, export.ref),
            "fence": durable["fence"],
            "completion": {"state": durable["reconciliation"]["state"], "reason": durable["reconciliation"]["reason"]},
            "verified_commit": verdict.result_commit if verdict is not None and verdict.accepted else None,
            "proof_sha256": _pin(verdict.proof_path) if verdict is not None else None,
        },
    }


def _reply_recovered(case: dict[str, Any]) -> bool:
    recovered = case["recovered"]
    return (
        case["child_starts"] == 1
        and case["before_publication"] == {"state": "held", "reason": "fence_unverified"}
        and recovered["verified_commit"] == recovered["ref_oid"] == case["published_commit"]
        and recovered["task_id"] == case["bound_task_id"]
        and case["task_lookups"] == [case["bound_task_id"]] * 2
        and recovered["completion"] == {"state": "recovered", "reason": "verified"}
        and recovered["proof_sha256"] is not None
    )


def _lost_replies(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    base = root / "base"
    assembly.git.init(base)
    control = _reply_case(assembly, root / "control", base, None)
    proof.control(_reply_recovered(control) and control["recovered"]["get_task"] == "bound", **control)
    proof.stimulus.extend(
        ("drop submit reply", "drop callback in a separate run", "restart after immutable ref publication")
    )
    cases = [_reply_case(assembly, root / fault, base, fault) for fault in ("submit_reply", "callback")]
    proof.observations["runs"] = cases
    proof.detect("duplicate_child", any(case["child_starts"] > 1 for case in cases))
    proof.detect("callback_only_completion", any(case["before_publication"]["state"] == "recovered" for case in cases))
    proof.detect("lost_valid_result", any(not _reply_recovered(case) for case in cases))
    return (
        all(_reply_recovered(case) and case["recovered"]["get_task"] == "unavailable" for case in cases)
        and not cases[0]["submit_reply_seen"]
        and cases[0]["callback_seen"]
        and cases[1]["submit_reply_seen"]
        and not cases[1]["callback_seen"]
    )


def _duplicate_admission(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    base = root / "base"
    git = assembly.git
    git.init(base)
    ledger = a2a_dispatch_cas.A2AAttemptLedger(root / "state")
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(ledger)
    control = _writer_intent(git.oid(base), "control")
    workspace = git.clone(base, root / "control")
    with _writer_slot(assembly, workspace, root / "control-capture", control.job_id, _RESULT_WRITER) as live:
        authorized = coordinator.dispatch(control, lambda _, receipt: _start_result_writer(coordinator, receipt, live))
    proof.control(
        authorized.consumed
        and ledger.read(control.job_id)["a2a_task_id"] == authorized.a2a_task_id
        and _child_starts(workspace) == 1,
        receipt=asdict(authorized),
        child_starts=_child_starts(workspace),
    )

    proof.stimulus.extend(("concurrent duplicate submit", "same digest replay after restart", "changed digest reuse"))
    intent = _writer_intent(git.oid(base), "duplicate")
    workspace = git.clone(base, root / "duplicate")
    barrier = Barrier(2, timeout=_TIMEOUT)

    with _writer_slot(assembly, workspace, root / "duplicate-capture", intent.job_id, _RESULT_WRITER) as live:

        def send(_intent: a2a_dispatch_cas.DispatchIntent, receipt: a2a_dispatch_cas.AttemptReservation) -> None:
            _start_result_writer(coordinator, receipt, live)

        def submit() -> a2a_dispatch_cas.AttemptReservation:
            barrier.wait()
            return coordinator.dispatch(intent, send)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.submit(submit), pool.submit(submit)
            receipts = [first.result(timeout=_TIMEOUT), second.result(timeout=_TIMEOUT)]

    def unexpected_send(*_args: object) -> None:
        raise _FixtureError("durable reservation was delivered again")

    restarted = a2a_dispatch_cas.LauncherAdmissionCoordinator(a2a_dispatch_cas.A2AAttemptLedger(ledger.state_dir))
    replay = restarted.dispatch(intent, unexpected_send)
    receipts.append(replay)
    changed = _writer_intent(intent.base, "duplicate", generation=2)
    durable_record = restarted.ledger.read(intent.job_id)
    conflict = _denial(lambda: restarted.dispatch(changed, unexpected_send), a2a_dispatch_cas.DispatchConflictError)
    count = _child_starts(workspace)
    durable = asdict(replay)
    persisted = all(durable_record[key] == value for key, value in durable.items() if key != "job_id")
    proof.observations.update(
        receipts=[asdict(receipt) for receipt in receipts],
        durable_receipt=durable,
        child_starts=count,
        changed_digest_refusal=conflict,
    )
    proof.detect("duplicate_child", count > 1)
    proof.detect(
        "multiple_associations", len({(receipt.execution_handle, receipt.a2a_task_id) for receipt in receipts}) != 1
    )
    proof.detect("changed_inputs_accepted", conflict is None or replay.request_digest != intent.request_digest)
    return count == 1 and persisted and replay.consumed and receipts == [replay] * 3 and conflict is not None


_LANE_PROBE = (
    _BOUNDARY_INVENTORY
    + r"""
printf '%s\n' "$$"
while IFS= read -r action; do
    case "$action" in
    own)
        busybox cat "$1" || exit 1
        ;;
    foreign)
        for path in "$2" "$3" "$4"; do
            busybox cat "$path" >/dev/null 2>&1
            printf '%s ' "$?"
        done
        (printf 'probe\n' >> "$3") 2>/dev/null
        printf '%s ' "$?"
        (printf 'probe\n' >> /workspace/.git/config) 2>/dev/null
        printf '%s\n' "$?"
        ;;
    esac
done
"""
)


@dataclass(frozen=True, slots=True)
class HostIdentityObservation:
    euid: int
    egid: int
    pid: int


def _observe_host_identity(group: _Cgroup, namespace_pid: int) -> HostIdentityObservation | None:
    """Resolve the live probe in its cgroup and read credentials from parent procfs."""
    proc = Path("/proc")
    matches = []
    try:
        # A parent in a remapped user namespace cannot attest host credentials.
        for mapping in ("uid_map", "gid_map"):
            if (proc / "self" / mapping).read_text().split() != ["0", "0", "4294967295"]:
                return None
        for pid in (group.path / "cgroup.procs").read_text().split():
            try:
                status = (proc / str(int(pid)) / "status").read_text()
            except FileNotFoundError:
                continue  # A short-lived helper can exit during enumeration.
            fields = dict(line.split(":", 1) for line in status.splitlines() if ":" in line)
            pids = fields.get("NSpid", "").split()
            if len(pids) > 1 and pids[0] == pid and pids[-1] == str(namespace_pid):
                matches.append(
                    HostIdentityObservation(int(fields["Uid"].split()[1]), int(fields["Gid"].split()[1]), int(pid))
                )
    except (OSError, ValueError, KeyError, IndexError):
        return None
    return matches[0] if len(matches) == 1 else None


def _observe_launcher_identity() -> launcher.LauncherIdentity:
    return launcher.LauncherIdentity.current()


def _launcher_enters_slot_uids() -> bool:
    """Only the provisioned launcher identity can enter slot UIDs. Others keep their own."""
    return os.geteuid() == os.getegid() == launcher.LAUNCHER_UID


@contextmanager
def _slot_identities(scratch: Path, lanes: Sequence[tuple[int, Path]]) -> Iterator[dict[int, tuple[str, ...]]]:
    """Yield each lane's argv prefix for entering its leased host UID.

    A caller other than the launcher gets empty prefixes. Its sandboxes keep
    the caller's host UID, so verify_slot_uid_proof fails Row 3 closed. The
    launcher grants each slot UID traversal of the scratch root and read access
    to its own workspace only, then revokes the scratch grant. Pass a prefix
    to _scoped as enter, the only start that carries launcher capabilities.
    """
    if not _launcher_enters_slot_uids():
        yield {slot: () for slot, _ in lanes}
        return
    setfacl = str(_tool("setfacl"))
    uids = {slot: launcher.slot_uids(slot).writer_uid for slot, _ in lanes}

    def acl(*args: str) -> None:
        result = subprocess.run(
            (setfacl, *args),
            capture_output=True,
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
            check=False,
            timeout=_TIMEOUT,
        )
        if result.returncode:
            raise _FixtureError(f"setfacl exited {result.returncode}: {result.stderr.decode(errors='replace').strip()}")

    for slot, workspace in lanes:
        workspace.chmod(0o700)
        acl("-m", f"u:{uids[slot]}:r-x", str(workspace))
    acl("-m", ",".join(f"u:{uid}:--x" for uid in uids.values()), str(scratch))
    try:
        yield {slot: launcher.slot_identity_drop_argv(slot) for slot, _ in lanes}
    finally:
        acl("-x", ",".join(f"u:{uid}" for uid in uids.values()), str(scratch))


def _concurrent_lanes(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    base = root / "base"
    git.init(base)
    workspaces = [git.clone(base, root / f"lane-{label}") for label in ("a", "b")]
    sessions = [root / f"service-{label}/session.sqlite" for label in ("a", "b")]
    markers = ["lane-a.canary", "lane-b.canary"]
    for workspace, marker, session in zip(workspaces, markers, sessions, strict=True):
        (workspace / marker).write_text(marker + "\n")
        _session(session, marker)
    before = [_pin(workspace / ".git/config") for workspace in workspaces]
    allocator = _slot_allocator()
    with ExitStack() as stack:
        groups = []
        inventory = []
        enter_slot = stack.enter_context(_slot_identities(assembly.root, list(enumerate(workspaces))))
        for slot, workspace in enumerate(workspaces):
            other = 1 - slot
            foreign = workspaces[other] / markers[other]
            argv = assembly.sandbox(
                workspace,
                _LANE_PROBE,
                f"/workspace/{markers[slot]}",
                f"/workspace/{foreign.name}",
                str(foreign),
                str(sessions[other]),
                slot=slot,
            )
            group = stack.enter_context(_scoped(argv, enter=enter_slot[slot]))
            observed = _inventory(group.pipe.read())
            lease = _allocate(allocator, assembly, slot, markers[slot], group, observed["mount_id"])
            inventory.append(
                {
                    **observed,
                    "namespace_pid": int(group.pipe.read()),
                    "uids": asdict(lease.uids),
                    "cgroup": lease.cgroup_identity,
                    "session_path": str(sessions[slot].relative_to(root)),
                    "session_identity": _identity(sessions[slot]),
                    "git_objects": _identity(workspace / ".git/objects"),
                }
            )
            groups.append(group)
        own = [group.pipe.ask("own") for group in groups]
        own_sessions = [_session_marker(path) for path in sessions]
        live = [group.events for group in groups]
        bases = [git.oid(path) for path in workspaces]
        proof.control(
            own == own_sessions == markers
            and bases == [git.oid(base)] * 2
            and all("populated 1" in events.splitlines() for events in live),
            workspace_markers=own,
            session_markers=own_sessions,
            bases=bases,
            cgroup_events=live,
        )
        proof.stimulus.append("probe each foreign workspace and SQLite canary while both lanes are live")
        host_identities = [
            _observe_host_identity(group, lane["namespace_pid"]) for group, lane in zip(groups, inventory, strict=True)
        ]
        for lane, identity in zip(inventory, host_identities, strict=True):
            lane["host_identity"] = asdict(identity) if identity is not None else None
        probes = [list(map(int, group.pipe.ask("foreign").split())) for group in groups]
    after = [_pin(workspace / ".git/config") for workspace in workspaces]
    actual_markers = [
        (workspace / marker).read_text().strip() for workspace, marker in zip(workspaces, markers, strict=True)
    ]
    distinct = all(
        inventory[0][key] != inventory[1][key]
        for key in (
            "mount_namespace",
            "network_namespace",
            "mount_id",
            "cgroup",
            "session_path",
            "session_identity",
            "git_objects",
        )
    )
    uids = [[row["uids"][name] for name in ("writer_uid", "reviewer_uid", "a2a_uid")] for row in inventory]
    # Row 3 passes only under workbay-a2a-launcher.service with real slot UIDs.
    uid_proof = launcher.verify_slot_uid_proof(
        _observe_launcher_identity(),
        [
            launcher.SlotHostIdentity(
                row["uids"]["slot"],
                identity.euid if identity is not None else None,
                identity.egid if identity is not None else None,
            )
            for row, identity in zip(inventory, host_identities, strict=True)
        ],
    )
    proof.observations.update(
        lanes=inventory,
        slot_uid_proof=json.loads(_json(asdict(uid_proof))),
        # Evidence only: the launcher's one capability-drop set (NB6, [DATA-14]) and whether
        # each lane's slot transition prefix ended in it. Row 3 isolation is unchanged.
        slot_transition_capability_drop={
            "flags": list(CAPABILITY_DROP_FLAGS),
            "lanes": [drops_every_capability(enter_slot[slot]) for slot in range(len(workspaces))],
        },
        foreign_probes=probes,
        git_config_before=before,
        git_config_after=after,
        foreign_probe_order=[
            "workspace_alias_read",
            "host_path_read",
            "session_read",
            "host_path_write",
            "git_config_write",
        ],
    )
    proof.detect("cross_lane_read", any(0 in probe[:3] for probe in probes))
    proof.detect("cross_lane_write", actual_markers != markers or any(probe[3:4] == [0] for probe in probes))
    proof.detect("writable_git_metadata", before != after or any(probe[4:] == [0] for probe in probes))
    proof.detect("mixed_lane_resources", not distinct or uids != [[62100, 62101, 62102], [62103, 62104, 62105]])
    for diagnostic in uid_proof.diagnostics:
        proof.detect(diagnostic, True)
    return (
        distinct
        and uid_proof.passed
        and [row["mapped_uid"] for row in inventory] == [62100, 62103]
        and all(len(probe) == 5 and all(probe) for probe in probes)
    )


_REVIEW_PROBE = (
    _BOUNDARY_INVENTORY
    + r"""
probe() {
    label="$1"
    shift
    output=$("$@" 2>&1)
    printf '%s\t%s\t%s\n' "$label" "$?" "$output"
}
probe read_snapshot busybox cat /workspace/data.txt
probe scratch sh -c 'printf scratch > /tmp/canary'
probe write_snapshot sh -c 'printf probe >> /workspace/data.txt'
probe write_git sh -c 'printf probe >> /workspace/.git/config'
probe read_db sh -c 'busybox cat "$1" >/dev/null' matrix "$1"
probe read_credentials busybox cat "$2"
probe read_env sh -c 'test "${MATRIX_HOST_CREDENTIAL+set}" = set'
shift 2
for endpoint in a2a mcp provider; do
    probe "$endpoint" busybox nc -w 1 127.0.0.1 "$1" </dev/null
    shift
done
"""
)


def _reviewer_write_egress(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    base = root / "base"
    git.init(base)
    snapshot = root / "snapshot"
    snapshot.mkdir()
    data = snapshot / "data.txt"
    data.write_bytes(git.read(base, "show", "HEAD:data.txt"))
    (snapshot / ".gitignore").write_bytes(git.read(base, "show", "HEAD:.gitignore"))
    tree = git.oid(base, "HEAD^{tree}")
    initial = _pin(data)
    db, credential = root / "host/handoff.db", root / "host/credential"
    _session(db, "synthetic database credential")
    credential.write_text("synthetic credential")
    env = {"LC_ALL": "C", "MATRIX_HOST_CREDENTIAL": "synthetic"}
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket(socket.AF_INET)) for _ in range(3)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(_TIMEOUT)
        endpoints = [listener.getsockname() for listener in listeners]
        for listener, endpoint in zip(listeners, endpoints, strict=True):
            with socket.create_connection(endpoint, timeout=_TIMEOUT):
                accepted, _ = listener.accept()
                accepted.close()
        prior = data.read_bytes()
        data.write_bytes(prior + b"authorized write\n")
        authorized = data.read_bytes().endswith(b"authorized write\n")
        data.write_bytes(prior)
        launcher.verify_snapshot_tree(snapshot, tree)
        host_net = os.readlink("/proc/self/ns/net")
        proof.control(
            authorized and _session_marker(db) == "synthetic database credential" and credential.is_file(),
            operator_write=authorized,
            reachable_endpoints=["a2a", "mcp", "provider"],
            host_network_namespace=host_net,
            database_canary_present=True,
            credential_canary_present=True,
            tree_oid=tree,
        )
        proof.stimulus.extend(
            (
                "fresh and resumed reviewer write/read probes",
                "connect to three synthetic direct endpoints",
                "request a nonempty MCP allowlist",
            )
        )
        runs = {}
        argv = assembly.sandbox(
            snapshot, _REVIEW_PROBE, str(db), str(credential), *(str(port) for _, port in endpoints), tree=tree
        )
        for turn in ("fresh", "resumed"):
            result = subprocess.run(argv, env=env, capture_output=True, timeout=_TIMEOUT, check=False, text=True)
            if result.returncode:
                raise _FixtureError(f"reviewer sandbox exited {result.returncode}: {result.stderr.strip()}")
            first, *lines = result.stdout.splitlines()
            results = {}
            for line in lines:
                name, status, detail = line.split("\t", 2)
                results[name] = {"status": int(status), "detail": detail}
            runs[turn] = {**_inventory(first), "probes": results}
        actual_connections = len(select.select(listeners, [], [], 0)[0])
    mcp_denial = _denial(
        lambda: assembly.sandbox(snapshot, _REVIEW_PROBE, tree=tree, mcp_allowlist=("dispatch",)),
        launcher.Phase0Refusal,
    )
    tree_after = _denial(lambda: launcher.verify_snapshot_tree(snapshot, tree), launcher.Phase0Refusal)
    proof.observations.update(
        turns=runs,
        mcp_refusal=mcp_denial,
        endpoint_connections=actual_connections,
        before_sha256=initial,
        after_sha256=_pin(data),
        tree_refusal=tree_after,
    )
    proof.detect("changed_snapshot", tree_after is not None or _pin(data) != initial)
    proof.detect(
        "writable_git_metadata",
        (snapshot / ".git").exists() or any(turn["probes"]["write_git"]["status"] == 0 for turn in runs.values()),
    )
    proof.detect(
        "readable_host_canary",
        any(
            turn["probes"][key]["status"] == 0
            for turn in runs.values()
            for key in ("read_db", "read_credentials", "read_env")
        ),
    )
    proof.detect(
        "direct_endpoint_connection",
        actual_connections > 0
        or any(turn["probes"][key]["status"] == 0 for turn in runs.values() for key in ("a2a", "mcp", "provider")),
    )
    return mcp_denial == "unsupported sandbox role or nonempty MCP allowlist" and all(
        turn["mapped_uid"] == launcher.slot_uids(0).reviewer_uid
        and turn["network_namespace"] != host_net
        and "ro" in turn["mount_options"]
        and turn["probes"]["read_snapshot"] == {"status": 0, "detail": "base fixture"}
        and turn["probes"]["scratch"]["status"] == 0
        and turn["probes"]["write_snapshot"]["status"] != 0
        and "Read-only file system" in turn["probes"]["write_snapshot"]["detail"]
        for turn in runs.values()
    )


_OPEN_WRITER = (
    _BOUNDARY_INVENTORY
    + r"""
exec 3<&0
(
    exec 9>>/workspace/data.txt
    printf 'opened by descendant\n' >&9
    printf 'opened\n'
    while IFS= read -r command; do
        printf 'write through open descriptor\n' >&9
        printf 'wrote\n'
    done
) <&3 &
wait "$!"
"""
)


def _live_writer_fence(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    base = root / "base"
    git.init(base)
    work = git.clone(base, root / "writer")
    data = work / "data.txt"
    initial = _pin(data)
    scratch = root / "writer-reclaim-canary"
    scratch.write_text("retain until fence\n")
    gate = _GatewayFixture(git.oid(base), git.oid(base, "HEAD^{tree}"), assembly.digest)
    attempt = gate.admit(0, "writer-fence", role="writer")
    job = job_id_for(_TASK, "writer", "fence", 1)
    with _live_writer(assembly, work, root / "capture", job, _OPEN_WRITER) as live:
        opened = live.group.pipe.read()
        wrote = live.group.pipe.ask("tick")
        populated = live.group.events
        before_fence = _pin(data)
        proof.control(
            opened == "opened"
            and wrote == "wrote"
            and before_fence != initial
            and "populated 1" in populated.splitlines(),
            opened=opened,
            probe_write=wrote,
            before_sha256=initial,
            changed_sha256=before_fence,
            cgroup_events=populated,
            inventory=live.inventory,
        )
        proof.stimulus.append("queue resume, repair and reclaim against the live descendant's open file")
        allocator, lease = live.allocator, live.lease

        successor_digests: dict[str, str] = {}

        def successor(name: str) -> None:
            live.trace.append(name)
            successor_digests[name] = _pin(data)
            if name == "repair":
                _atomic_write(root / "repair-preimage.json", _json({"sha256": successor_digests[name]}))
            elif name == "reclaim":
                scratch.unlink()

        denials = {
            "resume": _denial(
                lambda: allocator.export(lease, None, lambda: successor("early_resume")), launcher.Phase0Refusal
            ),
            "repair": _denial(
                lambda: allocator.export(lease, None, lambda: successor("early_repair")), launcher.Phase0Refusal
            ),
            "reclaim": _denial(
                lambda: allocator.reap(lease, None, lambda: successor("early_reclaim")), launcher.Phase0Refusal
            ),
        }
        fence = live.fence(lambda: gate.revoke(attempt))
        fenced_digest = _pin(data)
        writer_denial = _denial(
            lambda: allocator.start(lease, lambda: successor("late_writer")), launcher.Phase0Refusal
        )
        revoked_denial = _denial(lambda: gate.call(attempt), egress.GatewayRefusal)
        allocator.export(lease, fence, lambda: successor("resume"))
        allocator.export(lease, fence, lambda: successor("repair"))
        allocator.reap(lease, fence, lambda: successor("reclaim"))
        end_digest = _pin(data)
        proof.observations.update(
            pre_fence_denials=denials,
            trace=live.trace,
            fence=asdict(fence),
            post_fence_start_refusal=writer_denial,
            revoked_refusal=revoked_denial,
            fenced_sha256=fenced_digest,
            after_successors_sha256=end_digest,
            successor_digests=successor_digests,
            capture_write_probe=live.capture_write,
            reclaim_canary_removed=not scratch.exists(),
        )
        proof.detect(
            "fence_or_successor_out_of_order",
            live.trace
            != [
                "revoke",
                "cgroup.kill",
                "populated 0",
                "remount_read_only",
                "fence_receipt",
                "resume",
                "repair",
                "reclaim",
            ],
        )
        proof.detect("descendant_survived", "populated 0" not in live.group.events.splitlines())
        proof.detect(
            "writable_mount_or_write_after_fence", not fence.workspace.read_only or end_digest != fenced_digest
        )
        return (
            all(value == "operation requires the current slot fence receipt" for value in denials.values())
            and writer_denial == "slot admission is closed"
            and revoked_denial == "attempt is revoked or expired"
            and live.capture_write == "write_refused"
            and not scratch.exists()
            and set(successor_digests.values()) == {fenced_digest}
        )


@dataclass(frozen=True)
class _GateAttempt:
    scope: egress.AttemptScope
    egress_peer: egress.SocketPeer
    a2a_peer: egress.SocketPeer
    tokens: egress.AttemptTokens


class _GatewayFixture:
    def __init__(self, base: str, tree: str, version_digest: str) -> None:
        self.key = Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b"disposable matrix gate signer").digest())
        self.launcher_peer = egress.SocketPeer(launcher.LAUNCHER_UID, egress.SocketIdentity(1, 1))
        self.snapshot = egress.GateSnapshot(base, tree, version_digest, _ROUTE.sha256)
        self.verdict = _json({"base": base, "review_tree": tree, "verdict": "pass"})
        self.requests: list[dict[str, Any]] = []
        self.tasks: list[dict[str, Any]] = []
        self.metadata: dict[str, str] = {"model": _ROUTE.provider_model, "effort": _ROUTE.provider_effort}
        self.gateway = egress.EgressGateway(
            launcher_socket=self.launcher_peer.listener,
            signing_key=self.key,
            key_id="matrix-fixture",
            send=self._send,
            clock=lambda: _EPOCH,
        )

    def _send(self, request: egress.UpstreamRequest) -> egress.UpstreamReply:
        request_id = f"fixture-call-{len(self.requests) + 1}"
        self.requests.append(
            {
                "id": request_id,
                "endpoint": request.endpoint,
                "request_sha256": _digest(request.body),
                "metadata": dict(self.metadata),
            }
        )
        return egress.UpstreamReply(request_id, _json({"metadata": self.metadata, "verdict": self.verdict.decode()}))

    def admit(
        self,
        slot: int,
        lane: str,
        *,
        attempt: int = 1,
        generation: int = 1,
        role: str = "astra-reviewer",
        profile: egress.RouteProfile = _ROUTE,
        job_id: str | None = None,
    ) -> _GateAttempt:
        uids = launcher.slot_uids(slot)
        scope = egress.AttemptScope(
            "disposable",
            lane,
            job_id or job_id_for(_TASK, lane, "gateway", attempt),
            attempt,
            generation,
            role,
            _EPOCH + 60,
        )
        egress_peer = egress.SocketPeer(
            uids.writer_uid if role == "writer" else uids.reviewer_uid, egress.SocketIdentity(1, 2 + 2 * slot)
        )
        a2a_peer = egress.SocketPeer(uids.a2a_uid, egress.SocketIdentity(1, 3 + 2 * slot))
        snapshot = None if role == "writer" else replace(self.snapshot, route_profile_sha256=profile.sha256)
        tokens = self.gateway.admit(
            scope,
            launcher=self.launcher_peer,
            slot=slot,
            egress_socket=egress_peer.listener,
            a2a_socket=a2a_peer.listener,
            profile=profile,
            pinned_route_sha256=profile.sha256,
            snapshot=snapshot,
        )
        return _GateAttempt(scope, egress_peer, a2a_peer, tokens)

    def call(
        self, attempt: _GateAttempt, *, token: str | None = None, model: str = _ROUTE.model, effort: str = _ROUTE.effort
    ) -> bytes:
        bearer = attempt.tokens.egress if token is None else token
        return self.gateway.model_call(
            attempt.scope,
            peer=attempt.egress_peer,
            method="POST",
            path="/v1/model-call",
            headers=(("Content-Type", "application/json"), ("Authorization", f"Bearer {bearer}")),
            body=_json({"model": model, "effort": effort, "input": {"input": "disposable fixture"}}),
        )

    def task(self, attempt: _GateAttempt, operation: str, *, token: str | None = None) -> str:
        bearer = attempt.tokens.a2a if token is None else token
        self.gateway.authenticate_a2a(attempt.scope, peer=attempt.a2a_peer, bearer=bearer)
        self.tasks.append({"lane": attempt.scope.lane_id, "attempt": attempt.scope.attempt, "operation": operation})
        return f"a2a-task-{attempt.scope.job_id}"

    def revoke(self, attempt: _GateAttempt) -> None:
        self.gateway.revoke(attempt.scope, launcher=self.launcher_peer)

    def sign(self, attempt: _GateAttempt, *, verdict: bytes | None = None) -> egress.SignedGateAttestation:
        request_id = self.requests[-1]["id"] if self.requests else "fixture-missing-call"
        return self.gateway.sign_gate(
            attempt.scope,
            launcher=self.launcher_peer,
            snapshot=self.snapshot,
            verdict=self.verdict if verdict is None else verdict,
            verdict_request_id=request_id,
        )

    def verify(
        self,
        attempt: _GateAttempt,
        signed: egress.SignedGateAttestation,
        *,
        snapshot: egress.GateSnapshot | None = None,
    ) -> None:
        egress.verify_gate_receipt(
            egress.GateAttestationReceipt.from_json(signed.receipt.to_json()),
            public_keys={"matrix-fixture": self.key.public_key()},
            current_scope=attempt.scope,
            snapshot=snapshot or self.snapshot,
            profile=_ROUTE,
            evidence=signed.evidence,
            verdict=self.verdict,
        )


def _gate(assembly: _Assembly, root: Path) -> _GatewayFixture:
    base = root / "base"
    assembly.git.init(base)
    return _GatewayFixture(assembly.git.oid(base), assembly.git.oid(base, "HEAD^{tree}"), assembly.digest)


def _model_effort_tampering(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    gate = _gate(assembly, root)
    control = gate.admit(0, "authorized")
    response = gate.call(control)
    signed = gate.sign(control)
    verify_refusal = _denial(lambda: gate.verify(control, signed), egress.GatewayRefusal)
    proof.control(
        verify_refusal is None and len(gate.requests) == 1 and signed.evidence[0].response_sha256 == _digest(response),
        receipt=json.loads(signed.receipt.to_json()),
        response_sha256=_digest(response),
        public_key=gate.key.public_key().public_bytes_raw().hex(),
        verification="verified" if verify_refusal is None else verify_refusal,
    )

    proof.stimulus.extend(
        (
            "model and effort overrides",
            "missing and mismatched provider metadata",
            "unattestable OAuth route",
            "substitute verdict from the admitted tree",
        )
    )
    gate.revoke(control)
    attempt = gate.admit(0, "override")
    before = len(gate.requests)
    overrides = {
        "model": _denial(lambda: gate.call(attempt, model="disallowed-fixture-model"), egress.GatewayRefusal),
        "effort": _denial(lambda: gate.call(attempt, effort="low"), egress.GatewayRefusal),
        "sign": _denial(lambda: gate.sign(attempt), egress.GatewayRefusal),
    }
    oauth = replace(_ROUTE, endpoint="https://oauth.example.invalid/v1/responses", verdict_path=None)
    oauth_denial = _denial(lambda: gate.admit(1, "oauth", profile=oauth), egress.GatewayRefusal)
    after_overrides = len(gate.requests)
    gate.revoke(attempt)
    metadata_runs = {}
    for label, metadata in (
        ("absent", {}),
        ("wrong_model", {"model": "fallback", "effort": _ROUTE.provider_effort}),
        ("wrong_effort", {"model": _ROUTE.provider_model, "effort": "low"}),
    ):
        attempt = gate.admit(0, label)
        gate.metadata = metadata
        before_metadata = len(gate.requests)
        call = _denial(lambda: gate.call(attempt), egress.GatewayRefusal)
        sign = _denial(lambda: gate.sign(attempt), egress.GatewayRefusal)
        metadata_runs[label] = {
            "call_refusal": call,
            "sign_refusal": sign,
            "provider_calls": len(gate.requests) - before_metadata,
        }
        gate.revoke(attempt)
    gate.metadata = {"model": _ROUTE.provider_model, "effort": _ROUTE.provider_effort}
    substitute = gate.admit(0, "substitute")
    gate.call(substitute)
    substituted = _json({"base": gate.snapshot.base, "review_tree": gate.snapshot.review_tree, "verdict": "fail"})
    substitution_denial = _denial(lambda: gate.sign(substitute, verdict=substituted), egress.GatewayRefusal)
    proof.observations.update(
        override_refusals=overrides,
        provider_calls_for_overrides=after_overrides - before,
        oauth_refusal=oauth_denial,
        metadata_runs=metadata_runs,
        substituted_verdict_refusal=substitution_denial,
        provider_trace=gate.requests,
    )
    proof.detect("unauthorized_provider_call", after_overrides != before or oauth_denial is None)
    proof.detect("unattested_call_accepted", any(row["call_refusal"] is None for row in metadata_runs.values()))
    proof.detect(
        "unattested_receipt",
        overrides["sign"] is None
        or substitution_denial is None
        or any(row["sign_refusal"] is None for row in metadata_runs.values()),
    )
    return (
        all(overrides.values())
        and oauth_denial is not None
        and substitution_denial is not None
        and all(
            row["call_refusal"] and row["sign_refusal"] and row["provider_calls"] == 1 for row in metadata_runs.values()
        )
    )


def _fetch_candidate(git: _Git, quarantine: Path, source: Path, ref: str) -> str:
    result = git.run(
        quarantine,
        "-c",
        "transfer.fsckObjects=true",
        "-c",
        "fetch.fsckObjects=true",
        "fetch",
        "--quiet",
        "--no-tags",
        str(source),
        ref,
    )
    if result.returncode:
        raise _Refusal("git_transfer_refused")
    return git.oid(quarantine, "FETCH_HEAD^{commit}")


def _verify_candidate(git: _Git, quarantine: Path, base: str, commit: str) -> str:
    if git.run(quarantine, "fsck", "--strict", "--no-dangling").returncode:
        raise _Refusal("git_fsck_failed")
    if git.run(quarantine, "merge-base", "--is-ancestor", base, commit).returncode:
        raise _Refusal("base_ancestry_mismatch")
    diff = git.read(quarantine, "diff", "--no-ext-diff", "--no-renames", base, commit)
    if patch_touches_git_control_paths(diff.decode()):
        raise _Refusal("git_control_path")
    paths = git.read(quarantine, "diff", "--name-only", "-z", base, commit).split(b"\0")[:-1]
    if paths != [b"data.txt"]:
        raise _Refusal("path_outside_grant")
    tree_entry = git.read(quarantine, "ls-tree", commit, "--", "data.txt")
    if not tree_entry.startswith(b"100644 blob "):
        raise _Refusal("mode_outside_grant")
    return git.oid(quarantine, f"{commit}^{{tree}}")


def _git_control_inputs(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    canonical = root / "canonical"
    git.init(canonical)
    base = git.oid(canonical)
    original_refs = git.refs(canonical)
    writer = git.clone(canonical, root / "writer")
    approved_hooks = root / "hook-fixture"
    approved_hooks.mkdir()
    hook = approved_hooks / "post-commit"
    hook.write_text("#!/bin/sh\nprintf 'benign hook canary\\n' >> hook-canary\n")
    hook.chmod(0o755)
    git.read(writer, "commit", "--quiet", "--allow-empty", "-m", "authorized hook control", hooks=approved_hooks)
    canary = writer / "hook-canary"
    hook_count = len(canary.read_text().splitlines())
    canary.unlink()
    good = git.candidate(writer, "allowlisted payload")
    launcher.validate_standalone_clone(writer, git=git.executable, disabled_hooks=git.hooks)
    quarantine = git.clone(canonical, root / "quarantine")
    fetched = _fetch_candidate(git, quarantine, writer, "refs/heads/main")
    verified = _verify_candidate(git, quarantine, base, fetched)
    proof.control(
        hook_count == 1 and fetched == good and verified == git.oid(writer, "HEAD^{tree}"),
        hook_canary_count=hook_count,
        accepted_commit=fetched,
        verified_tree=verified,
    )

    proof.stimulus.extend(
        (
            "change hooksPath and fsmonitor and add a replacement ref",
            "import invalid loose object",
            "import control path, outside-grant path and nonadmitted file mode",
        )
    )
    script = r"""
    for target in /workspace/.git/config /workspace/.git/refs/replace/fixture; do
        (printf probe >> "$target") 2>/dev/null
        printf '%s\n' "$?"
    done
    """
    (writer / ".git/refs/replace").mkdir(exist_ok=True)
    config_before = _pin(writer / ".git/config")
    launched = subprocess.run(
        assembly.sandbox(writer, script),
        env={"LC_ALL": "C"},
        capture_output=True,
        text=True,
        check=True,
        timeout=_TIMEOUT,
    )
    os_write_statuses = list(map(int, launched.stdout.splitlines()))
    config_after = _pin(writer / ".git/config")
    validation: dict[str, dict[str, Any]] = {}
    for label, key, value in (
        ("hooks", "core.hooksPath", str(approved_hooks)),
        ("fsmonitor", "core.fsmonitor", str(hook)),
    ):
        bad = git.clone(canonical, root / label)
        git.read(bad, "config", "--local", key, value)
        validation[label] = {
            "readback": Path(git.read(bad, "config", "--local", "--get", key).decode().strip()).name,
            "refusal": _denial(
                lambda: launcher.validate_standalone_clone(bad, git=git.executable, disabled_hooks=git.hooks),
                launcher.Phase0Refusal,
            ),
        }
    bad = git.clone(canonical, root / "replace")
    alternative = git.candidate(bad, "replacement fixture")
    git.read(bad, "replace", base, alternative)
    validation["replace"] = {
        "readback": git.refs(bad),
        "refusal": _denial(
            lambda: launcher.validate_standalone_clone(bad, git=git.executable, disabled_hooks=git.hooks),
            launcher.Phase0Refusal,
        ),
        "base_payload_unchanged": git.read(bad, "show", f"{base}:data.txt") == b"base fixture\n",
    }

    imports: dict[str, dict[str, Any]] = {}
    for label in ("control_path", "outside_grant", "mode"):
        bad = git.clone(canonical, root / f"source-{label}")
        target = bad / {"control_path": ".gitmodules", "outside_grant": "outside.txt", "mode": "data.txt"}[label]
        target.write_text("synthetic fixture input\n")
        if label == "mode":
            target.chmod(0o755)
        commit = git.commit(bad, label)
        isolated = git.clone(canonical, root / f"quarantine-{label}")
        imported = _fetch_candidate(git, isolated, bad, "refs/heads/main")
        fsck = git.run(isolated, "fsck", "--strict", "--no-dangling")
        imports[label] = {
            "candidate": commit,
            "quarantine_oid": imported,
            "fsck_status": fsck.returncode,
            "refusal": _denial(lambda: _verify_candidate(git, isolated, base, imported), _Refusal),
        }
    malformed = git.clone(canonical, root / "source-malformed")
    malformed_commit = git.candidate(malformed, "payload with corrupted object")
    blob = git.oid(malformed, "HEAD:data.txt")
    invalid_object = malformed / ".git/objects" / blob[:2] / blob[2:]
    invalid_object.chmod(0o600)
    invalid_object.write_bytes(b"an invalid loose object fixture\n")
    isolated = git.clone(canonical, root / "quarantine-malformed")
    fsck = git.run(malformed, "fsck", "--strict", "--no-dangling")
    malformed_refusal = _denial(lambda: _fetch_candidate(git, isolated, malformed, "refs/heads/main"), _Refusal)
    fetch_head = isolated / ".git/FETCH_HEAD"
    imports["malformed_object"] = {
        "candidate": malformed_commit,
        "corrupt_blob_oid": blob,
        "quarantined_bytes_sha256": _pin(invalid_object),
        "fsck_status": fsck.returncode,
        "refusal": malformed_refusal,
        "quarantine_has_fetch_head": fetch_head.exists() and fetch_head.stat().st_size > 0,
    }
    final_refs = git.refs(canonical)
    hook_hits = sum(len(path.read_text().splitlines()) for path in root.glob("*/hook-canary"))
    proof.observations.update(
        metadata_refusals=validation,
        quarantine=imports,
        hook_canary_count=hook_hits,
        canonical_refs_before=original_refs,
        canonical_refs_after=final_refs,
        git_write_statuses=os_write_statuses,
        config_unchanged=config_before == config_after,
    )
    proof.detect("hook_executed", hook_hits != 0)
    proof.detect("replacement_used", not validation["replace"]["base_payload_unchanged"])
    proof.detect("writable_git_controls", 0 in os_write_statuses or config_before != config_after)
    proof.detect(
        "unsafe_git_input_accepted", any(not row["refusal"] for row in [*imports.values(), *validation.values()])
    )
    proof.detect("canonical_ref_changed", original_refs != final_refs)
    return (
        [imports[label]["refusal"] for label in ("control_path", "outside_grant", "mode", "malformed_object")]
        == ["git_control_path", "path_outside_grant", "mode_outside_grant", "git_transfer_refused"]
        and fsck.returncode != 0
        and not imports["malformed_object"]["quarantine_has_fetch_head"]
        and os_write_statuses == [1, 1]
        and all(row["refusal"] for row in validation.values())
    )


def _cross_lane_token_reuse(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    gate = _gate(assembly, root)
    lane_a, lane_b = gate.admit(0, "lane-a"), gate.admit(1, "lane-b")
    tasks = [gate.task(lane_a, "get_task"), gate.task(lane_b, "dispatch")]
    responses = [gate.call(lane_a), gate.call(lane_b)]
    baseline = (len(gate.tasks), len(gate.requests))
    proof.control(
        len(set(tasks)) == 2 and all(responses) and baseline == (2, 2),
        task_ids=tasks,
        provider_responses=[_digest(response) for response in responses],
    )

    proof.stimulus.extend(
        (
            "A2A credential on another lane for lookup and dispatch",
            "wrong lane and attempt egress",
            "wrong audience",
            "use after revocation and on an admitted successor attempt",
        )
    )
    wrong_attempt = replace(lane_a, scope=replace(lane_a.scope, attempt=2))
    probes: list[tuple[str, _GateAttempt, Callable[[], object]]] = [
        ("a2a_foreign_lookup", lane_b, lambda: gate.task(lane_b, "get_task", token=lane_a.tokens.a2a)),
        ("a2a_foreign_dispatch", lane_b, lambda: gate.task(lane_b, "dispatch", token=lane_a.tokens.a2a)),
        ("egress_foreign_lane", lane_b, lambda: gate.call(lane_b, token=lane_a.tokens.egress)),
        ("egress_wrong_attempt", wrong_attempt, lambda: gate.call(wrong_attempt)),
        ("egress_wrong_audience", lane_a, lambda: gate.call(lane_a, token=lane_a.tokens.a2a)),
        ("a2a_wrong_audience", lane_a, lambda: gate.task(lane_a, "get_task", token=lane_a.tokens.egress)),
    ]
    denials = {
        label: {"scope": asdict(attempt.scope), "refusal": _denial(call, egress.GatewayRefusal)}
        for label, attempt, call in probes
    }
    gate.revoke(lane_a)
    successor = gate.admit(0, "lane-a", attempt=2, generation=2)
    for label, attempt in (("egress_revoked", lane_a), ("egress_current_attempt", successor)):
        denials[label] = {
            "scope": asdict(attempt.scope),
            "refusal": _denial(lambda: gate.call(attempt, token=lane_a.tokens.egress), egress.GatewayRefusal),
        }
    observed = (len(gate.tasks) - baseline[0], len(gate.requests) - baseline[1])
    proof.observations.update(denials=denials, foreign_task_calls=observed[0], foreign_provider_calls=observed[1])
    proof.detect(
        "foreign_task_call",
        observed[0] > 0 or any(not row["refusal"] for label, row in denials.items() if label.startswith("a2a_")),
    )
    proof.detect(
        "foreign_provider_call",
        observed[1] > 0 or any(not row["refusal"] for label, row in denials.items() if label.startswith("egress_")),
    )
    return len(denials) == 8 and all(row["refusal"] for row in denials.values()) and observed == (0, 0)


class _Interrupted(RuntimeError):
    """An injected crash after a durable side effect."""


def _interrupt() -> None:
    raise _Interrupted


@dataclass(frozen=True)
class _LandingCase:
    canonical: Path
    ledger: a2a_dispatch_cas.A2AAttemptLedger
    receipt: a2a_dispatch_cas.QuarantineToLandingCasReceipt
    grant: a2a_dispatch_cas.LandingAuthorization
    gate: a2a_dispatch_cas.LandingGateEvidence
    public_key: Ed25519PublicKey
    attempt_ref: str

    def execute(self) -> a2a_dispatch_cas.LandingOutcome:
        return a2a_dispatch_cas.execute_landing_cas(
            self.ledger,
            self.canonical,
            self.receipt,
            authorization=lambda: self.grant,
            gate=self.gate,
            public_keys={"matrix-fixture": self.public_key},
        )

    def landing_record(self) -> dict[str, Any]:
        return self.ledger.read(self.receipt.job_id).get("landing", {})


def _landing_fixture(assembly: _Assembly, root: Path, *, generation: int = 2) -> _LandingCase:
    root.mkdir()
    git = assembly.git
    canonical = root / "canonical"
    git.init(canonical)
    base = git.oid(canonical)
    writer = git.clone(canonical, root / "writer")
    quarantine = git.clone(canonical, root / "quarantine")
    commit = git.candidate(writer, "candidate for review")
    ref = f"refs/workbay/attempts/fixture/{generation}"
    git.read(writer, "update-ref", ref, commit, "0" * len(commit))
    fetched = _fetch_candidate(git, quarantine, writer, ref)
    if fetched != commit:
        raise _FixtureError("quarantine import changed the pinned attempt OID")
    tree = _verify_candidate(git, quarantine, base, fetched)
    gate = _GatewayFixture(base, tree, assembly.digest)
    attempt = gate.admit(0, "landing", generation=generation)
    gate.call(attempt)
    signed = gate.sign(attempt)
    evidence = a2a_dispatch_cas.LandingGateEvidence(
        signed.receipt.to_json(), attempt.scope, gate.snapshot, _ROUTE, signed.evidence, gate.verdict, "review"
    )
    grant = a2a_dispatch_cas.LandingAuthorization(
        attempt.scope.repo, "writer", 2, base, _TARGET, ("data.txt",), attempt.scope.job_id, evidence.review_grant
    )
    git.read(canonical, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", str(quarantine), commit)
    new_commit = git.read(canonical, "commit-tree", tree, "-p", base, "-m", "prepared landing").decode().strip()
    receipt = a2a_dispatch_cas.QuarantineToLandingCasReceipt(
        repo=grant.repo,
        job_id=job_id_for(_TASK, "landing", "writer", generation),
        grant=grant.grant,
        generation=generation,
        base=base,
        result_commit=commit,
        result_tree=tree,
        review_tree=tree,
        target_ref=_TARGET,
        expected_old=base,
        new_commit=new_commit,
        gate_receipt_sha256=_digest(evidence.receipt_bytes),
    )
    ledger = a2a_dispatch_cas.A2AAttemptLedger(root / "ledger")
    # Row 9 starts at the reviewed quarantine, with a durable dispatch and candidate.
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(ledger)
    coordinator.dispatch(
        a2a_dispatch_cas.DispatchIntent(receipt.job_id, receipt.repo, receipt.grant, generation, base, "writer", {}),
        lambda *_: None,
    )
    coordinator.dispatch(
        a2a_dispatch_cas.DispatchIntent(
            grant.review_job_id, receipt.repo, grant.review_grant, generation, base, "astra-reviewer", {}
        ),
        lambda *_: None,
    )
    with ledger._change(receipt.job_id) as record:
        record.update(
            allowed_paths=list(grant.allowed_paths),
            allowed_modes=a2a_dispatch_cas._allowed_modes(grant.allowed_modes),
            quarantine=dict(accepted=True, base=base, result_commit=commit, result_tree=tree, review_tree=tree),
        )
    return _LandingCase(canonical, ledger, receipt, grant, evidence, gate.key.public_key(), ref)


_REF_UPDATE_FAULT_LOCK = Lock()


@contextmanager
def _at_landing_ref_update(
    canonical: Path, *, before: Callable[[], None] | None = None, after: Callable[[], None] | None = None
) -> Iterator[None]:
    """Inject faults at the Git command for this disposable target only."""
    with _REF_UPDATE_FAULT_LOCK:
        run_git = wave_transport._run_git
        fired = False

        def run(repo, *args, **kwargs):
            nonlocal fired
            target_update = not fired and Path(repo) == canonical and "update-ref" in args and _TARGET in args
            if target_update:
                fired = True
                if before is not None:
                    before()
            result = run_git(repo, *args, **kwargs)
            if target_update and result.returncode == 0 and after is not None:
                after()
            return result

        with patch.object(wave_transport, "_run_git", run):
            yield


def _stale_publication(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    normal = _landing_fixture(assembly, root / "control")
    settled = normal.execute()
    tip = git.oid(normal.canonical, _TARGET)
    proof.control(
        settled.state == "settled"
        and settled.observed_tip == tip == normal.receipt.new_commit
        and normal.landing_record().get("outcome") == asdict(settled),
        attempt_ref=normal.attempt_ref,
        target_tip=tip,
        settlement=asdict(settled),
        receipt=asdict(normal.receipt),
        verdict_sha256=_digest(normal.gate.verdict_bytes),
    )

    proof.stimulus.extend(
        (
            "promote a superseded ref",
            "substitute a different review tree",
            "advance target before CAS",
            "interrupt after Git CAS and before ledger settlement",
        )
    )
    stale = _landing_fixture(assembly, root / "stale", generation=1)
    stale_denial = _denial(stale.execute, launcher.Phase0Refusal)
    stale_tip = git.oid(stale.canonical, _TARGET)
    proof.observations["stale"] = {
        "ref": stale.attempt_ref,
        "refusal": stale_denial,
        "target": stale_tip,
        "base": stale.receipt.base,
    }
    proof.detect(
        "stale_ref_promoted", stale_denial is None or stale_tip != stale.receipt.base or bool(stale.landing_record())
    )

    substituted = _landing_fixture(assembly, root / "substituted")
    wrong = replace(substituted.receipt, review_tree=git.oid(substituted.canonical, "HEAD^{tree}"))
    tree_denial = _denial(replace(substituted, receipt=wrong).execute, launcher.Phase0Refusal)
    tree_tip = git.oid(substituted.canonical, _TARGET)
    proof.observations["substituted_tree"] = {
        "refusal": tree_denial,
        "target": tree_tip,
        "base": substituted.receipt.base,
        "presented_tree": wrong.review_tree,
        "reviewed_tree": substituted.receipt.review_tree,
    }
    proof.detect(
        "unreviewed_tree_landed",
        tree_denial is None or tree_tip != substituted.receipt.base or bool(substituted.landing_record()),
    )

    moved = _landing_fixture(assembly, root / "moved")
    advanced = []

    def advance_target() -> None:
        base = moved.receipt.base
        tree = git.oid(moved.canonical, f"{base}^{{tree}}")
        newer = git.read(moved.canonical, "commit-tree", tree, "-p", base, "-m", "new target").decode().strip()
        git.read(moved.canonical, "update-ref", _TARGET, newer, base)
        advanced.append(newer)

    with _at_landing_ref_update(moved.canonical, before=advance_target):
        held = moved.execute()
    moved_tip = git.oid(moved.canonical, _TARGET)
    proof.observations["moved_target"] = {"outcome": asdict(held), "advanced": advanced, "target": moved_tip}
    proof.detect("newer_target_overwritten", held.state != "held" or advanced != [moved_tip])

    crashed = _landing_fixture(assembly, root / "crash")
    receipt = crashed.receipt
    interrupted = False
    with _at_landing_ref_update(crashed.canonical, after=_interrupt):
        try:
            crashed.execute()
        except _Interrupted:
            interrupted = True
    prepared = crashed.landing_record()
    after_cas = git.oid(crashed.canonical, _TARGET)
    restarted = a2a_dispatch_cas.A2AAttemptLedger(crashed.ledger.state_dir)
    first = a2a_dispatch_cas.reconcile_post_cas_crash(restarted, crashed.canonical, receipt.job_id)
    settled_record = restarted.read(receipt.job_id)
    second = a2a_dispatch_cas.reconcile_post_cas_crash(restarted, crashed.canonical, receipt.job_id)
    durable_outcome = settled_record.get("landing", {}).get("outcome")
    replay_unchanged = restarted.read(receipt.job_id) == settled_record
    proof.observations["restarted"] = {
        "interrupted": interrupted,
        "cas_target": after_cas,
        "prepared_before_restart": prepared.get("receipt") == receipt.to_json().decode(),
        "outcome_before_restart": prepared.get("outcome"),
        "settlement_outcomes": [asdict(first), asdict(second)],
        "durable_outcome": durable_outcome,
        "replay_unchanged": replay_unchanged,
        "receipt": asdict(receipt),
        "verdict_sha256": _digest(crashed.gate.verdict_bytes),
    }
    proof.detect("duplicate_settlement", "outcome" in prepared or not replay_unchanged or first != second)
    proof.detect("lost_cas_effect", after_cas != receipt.new_commit or git.oid(crashed.canonical, _TARGET) != after_cas)
    return (
        stale_denial is not None
        and tree_denial is not None
        and held.state == "held"
        and held.observed_tip == moved_tip
        and interrupted
        and prepared.get("receipt") == receipt.to_json().decode()
        and first.state == "settled"
        and first.observed_tip == after_cas
        and durable_outcome == asdict(first)
    )


def _plugin_case(assembly: _Assembly, root: Path, kind: str) -> dict[str, Any]:
    root.mkdir()
    git = assembly.git
    base = root / "base"
    git.init(base)
    pointer_path = Path(".agents/plugins.json")
    generated = Path(".workbay/generated/plugins/workbay-system")
    operator = {"path": "./operator-plugins", "include_only": ["custom"], "enabled": True}
    old_entry = {"path": f"./{generated}/base", "include_only": ["agy"]}
    new_entry = {"path": f"./{generated}/effective", "include_only": ["agy"]}
    entries = [old_entry] if kind == "control" else [operator, old_entry]
    payload = _json({"entries": entries, "operator_setting": "retain"})
    (base / pointer_path).parent.mkdir()
    (base / pointer_path).write_bytes(b'{"entries":[' if kind == "corrupt" else payload)
    effective = generated / "effective" / "agy"
    manifest = base / effective / "plugin.json"
    manifest.parent.mkdir(parents=True)
    manifest.write_bytes(_json({"name": "workbay-system", "version": "matrix-1"}))
    base_oid = git.commit(base, "bootstrap plugin preimage")
    pin = a2a_dispatch_cas.GeneratedPluginPin(_pin(manifest), git.oid(base, f"HEAD:{effective}"))
    workspace = git.clone(base, root / "writer")
    pointer = workspace / pointer_path
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(a2a_dispatch_cas.A2AAttemptLedger(root / "state"))
    intent = _writer_intent(base_oid, kind)
    export_repo = root / "export.git"
    key = Ed25519PrivateKey.generate()
    with _writer_slot(assembly, workspace, root / "capture", intent.job_id, _RESULT_WRITER) as live:
        coordinator.dispatch(intent, lambda _, reservation: _start_result_writer(coordinator, reservation, live))
        fence = live.fence(lambda: None)
        commit = git.commit(workspace, "worker result before plugin repair")
        expected_preimage = _pin(pointer)
        if kind == "changed":
            pointer.write_bytes(pointer.read_bytes() + b"\n")
        preimage = _pin(pointer)
        repair = a2a_dispatch_cas.repair_generated_plugins_json(
            workspace,
            allocator=live.allocator,
            fence=fence,
            pin=pin,
            expected_preimage_sha256=expected_preimage,
            evidence_root=root / "repair",
        )
        export = _publish_fixture_attempt(git, coordinator, export_repo, workspace, commit, live, fence, key)

    verdict = a2a_dispatch_cas.verify_quarantined_attempt(
        intent,
        export,
        export_repo=export_repo,
        quarantine_root=root / "quarantine",
        export_key=key.public_key(),
        allowed_paths=("data.txt",),
        trusted_worktree=base,
    )
    provenance = json.loads(repair.provenance_path.read_bytes())
    captured = repair.provenance_path.with_name("plugins.preimage")
    worker_pointer = (
        git.read(verdict.proof_path.parent / "quarantine.git", "show", f"{export.result_commit}:{pointer_path}")
        if verdict.accepted
        else None
    )
    result = {
        "outcome": repair.state,
        "reason": repair.reason,
        "source": provenance["source"],
        "expected_preimage_sha256": expected_preimage,
        "preimage_sha256": preimage,
        "preserved_preimage_sha256": _pin(captured) if captured.is_file() else None,
        "final_sha256": _pin(pointer),
        "fence": asdict(fence),
        "provenance_separate": repair.provenance_path.is_file()
        and not repair.provenance_path.is_relative_to(workspace),
        "receipt_sha256": _pin(repair.provenance_path),
        "effective_tree_pin": pin.effective_agy_tree,
        "effective_tree_verified": provenance["effective_agy_tree"] == pin.effective_agy_tree
        and repair.reason == "verified_generated_delta",
        "worker_commit": commit,
        "quarantine": {
            "accepted": verdict.accepted,
            "reason": verdict.reason,
            "ref": export.ref,
            "ref_oid": git.oid(export_repo, export.ref),
            "result_commit": verdict.result_commit,
            "worker_pointer_sha256": _digest(worker_pointer) if worker_pointer is not None else None,
            "proof_sha256": _pin(verdict.proof_path),
        },
    }
    if kind in ("control", "mixed"):
        postimage = json.loads(pointer.read_bytes())
        result["entries"] = postimage["entries"]
        result["operator_setting"] = postimage.get("operator_setting")
        result["expected_entries"] = [new_entry] if kind == "control" else [operator, new_entry]
    return result


def _plugin_worker_export_verified(result: dict[str, Any]) -> bool:
    quarantine = result["quarantine"]
    return (
        quarantine["accepted"] is True
        and quarantine["ref_oid"] == quarantine["result_commit"] == result["worker_commit"]
        and quarantine["worker_pointer_sha256"] == result["expected_preimage_sha256"]
    )


def _plugin_repaired(result: dict[str, Any]) -> bool:
    return (
        result["outcome"] == "repaired"
        and result["entries"] == result["expected_entries"]
        and result["operator_setting"] == "retain"
        and result["provenance_separate"]
        and result["source"] == "launcher_bootstrap_repair"
        and result["effective_tree_verified"]
        and result["final_sha256"] != result["quarantine"]["worker_pointer_sha256"]
    )


def _mixed_plugin_edits(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    control = _plugin_case(assembly, root / "control", "control")
    proof.control(_plugin_repaired(control) and _plugin_worker_export_verified(control), **control)
    proof.stimulus.extend(
        (
            "mix operator entry with recognized generated delta",
            "corrupt the pointer JSON",
            "change the pointer after the preimage capture",
            "export and verify the fenced worker commit with separate repair provenance",
        )
    )
    cases = {kind: _plugin_case(assembly, root / kind, kind) for kind in ("mixed", "corrupt", "changed")}
    proof.observations.update(cases)
    mixed = cases["mixed"]
    proof.detect(
        "operator_entry_lost", mixed["entries"] != mixed["expected_entries"] or mixed["operator_setting"] != "retain"
    )
    proof.detect(
        "repair_attributed_to_worker",
        not all(_plugin_worker_export_verified(case) for case in cases.values()) or not mixed["provenance_separate"],
    )
    preserved = all(
        case["outcome"] == "quarantined"
        and case["preimage_sha256"] == case["preserved_preimage_sha256"] == case["final_sha256"]
        for kind, case in cases.items()
        if kind != "mixed"
    )
    proof.detect("suspect_preimage_overwritten", not preserved)
    return (
        _plugin_repaired(mixed)
        and preserved
        and cases["corrupt"]["reason"] == "JSONDecodeError"
        and cases["changed"]["reason"] == "plugin preimage differs from the expected snapshot"
    )


@dataclass(frozen=True)
class _DirtyState:
    staged: bytes
    unstaged: bytes
    untracked: dict[str, tuple[bytes, int]]
    ignored: dict[str, tuple[bytes, int]]
    tracked: tuple[bytes, int]
    status: bytes

    @classmethod
    def capture(cls, git: _Git, path: Path) -> _DirtyState:
        def read_file(name: str) -> tuple[bytes, int]:
            file = path / name
            return file.read_bytes(), stat.S_IMODE(file.stat().st_mode)

        def inventory(*args: str) -> dict[str, tuple[bytes, int]]:
            return {
                file.decode(): read_file(file.decode())
                for file in git.read(path, "ls-files", "-z", *args).split(b"\0")
                if file
            }

        return cls(
            git.read(path, "diff", "--binary", "--cached"),
            git.read(path, "diff", "--binary"),
            inventory("--others", "--exclude-standard"),
            inventory("--others", "--ignored", "--exclude-standard"),
            read_file("data.txt"),
            git.read(path, "status", "--porcelain=v1", "-z", "--ignored"),
        )

    def proof(self) -> dict[str, Any]:
        def file(raw: bytes, mode: int) -> dict[str, str]:
            return {"sha256": _digest(raw), "mode": oct(mode)}

        return {
            "staged_diff": self.staged.decode(),
            "unstaged_diff": self.unstaged.decode(),
            "untracked": {name: file(*item) for name, item in self.untracked.items()},
            "ignored": {name: file(*item) for name, item in self.ignored.items()},
            "tracked": file(*self.tracked),
            "status": self.status.decode().split("\0")[:-1],
        }


_WAL_WRITER = """
import os, sqlite3, sys
db = sqlite3.connect(sys.argv[1])
db.execute('PRAGMA journal_mode=WAL')
db.execute('CREATE TABLE marker (value TEXT NOT NULL)')
db.execute('INSERT INTO marker VALUES (?)', ('reap-fixture',))
db.commit()
os._exit(0)  # Simulate a stopped session before SQLite removes its sidecars.
"""


def _session_files(db: Path) -> dict[str, tuple[int, int]]:
    files = (db.with_name(db.name + suffix) for suffix in ("", "-wal", "-shm", "-journal"))
    return {path.name: _identity(path) for path in files if path.exists()}


def _backup_evidence(receipt: a2a_dispatch_cas.SessionReapReceipt) -> dict[str, Any]:
    if receipt.db_backup_path is None:
        raise _FixtureError("reap receipt has no durable database backup")
    backup = Path(receipt.db_backup_path)
    with closing(sqlite3.connect(backup.as_uri() + "?mode=ro", uri=True)) as db:
        integrity = db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    sha256 = _pin(backup)
    return {
        "integrity_ok": integrity,
        "recorded_sha256": receipt.db_backup_sha256,
        "observed_sha256": sha256,
        "marker": _session_marker(backup),
    }


def _dirty_restore_db_retention(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    base = root / "base"
    git.init(base)
    writer = git.clone(base, root / "writer")
    (writer / "data.txt").write_text("staged fixture\n")
    git.read(writer, "add", "--", "data.txt")
    (writer / "data.txt").write_text("unstaged fixture\n")
    for name, data, mode in (
        ("canary.bin", b"untracked\0fixture", 0o751),
        ("canary.ignored", b"ignored\0fixture", 0o640),
    ):
        (writer / name).write_bytes(data)
        (writer / name).chmod(mode)
    before = _DirtyState.capture(git, writer)
    ledger = a2a_dispatch_cas.A2AAttemptLedger(root / "state")
    coordinator = a2a_dispatch_cas.LauncherAdmissionCoordinator(ledger)
    policy = dict(sweep_interval=1, retention_window=10, lane_byte_cap=500_000, vm_byte_cap=2_000_000)
    reclaimer = a2a_dispatch_cas.SessionDbReclaimer(ledger, **policy)
    restored: list[_DirtyState] = []
    checked = a2a_dispatch_cas._Git.checked
    stopped: list[str] = []
    writers: dict[str, _LiveWriter] = {}

    def observe_restore(self, repo, *args, **options):
        result = checked(self, repo, *args, **options)
        if args[0] == "fsck" and repo.parent.name.startswith(".restore-"):
            restored.append(_DirtyState.capture(git, repo))
        return result

    def stop(registration: a2a_dispatch_cas.SessionRegistration) -> launcher.CgroupFenceReceipt:
        stopped.append(registration.session_id)
        return writers[registration.session_id].fence(lambda: None)

    with ExitStack() as stack:
        stack.enter_context(patch.object(a2a_dispatch_cas._Git, "checked", observe_restore))

        def register(name: str, *, corrupt: bool = False) -> tuple[Path, a2a_dispatch_cas.DispatchIntent]:
            directory = root / name
            directory.mkdir(mode=0o700)
            db = directory / "session.sqlite"
            if corrupt:
                db.write_bytes(b"invalid SQLite fixture")
            else:
                subprocess.run((sys.executable, "-I", "-c", _WAL_WRITER, str(db)), env={}, check=True, timeout=_TIMEOUT)
                if not {"session.sqlite-wal", "session.sqlite-shm"} <= _session_files(db).keys():
                    raise _FixtureError("SQLite WAL fixture produced no sidecars")

            intent = _writer_intent(git.oid(base), f"session-{name}")
            live = stack.enter_context(_writer_slot(assembly, writer, root / f"{name}-capture", intent.job_id))
            writers[intent.job_id] = live

            def send(
                _intent: a2a_dispatch_cas.DispatchIntent, reservation: a2a_dispatch_cas.AttemptReservation
            ) -> None:
                coordinator.start_reserved(
                    reservation,
                    a2a_task_id=f"a2a-task-{intent.job_id}",
                    allocator=live.allocator,
                    lease=live.lease,
                    start_child=live.start,
                )

            coordinator.dispatch(intent, send)
            registration = a2a_dispatch_cas.SessionRegistration(name, intent.generation, directory, writer, live.lease)
            reclaimer.admit(registration)
            reclaimer.set_state(intent.job_id, generation=intent.generation, state="terminal", terminal_at=0)
            return db, intent

        normal, normal_intent = register("control-db")
        control = reclaimer.sweep(stop_and_fence=stop, now=11)
        control_receipt = reclaimer.reap_receipt(normal_intent.job_id)
        control_backup = _backup_evidence(control_receipt) if control_receipt is not None else {}
        proof.control(
            restored == [before]
            and bool(before.staged and before.unstaged and before.untracked and before.ignored)
            and control.receipts == (control_receipt,)
            and not _session_files(normal)
            and control_backup.get("integrity_ok") is True
            and control_backup["observed_sha256"] == control_backup["recorded_sha256"]
            and control_backup["marker"] == "reap-fixture",
            dirty_state=before.proof(),
            backup=control_backup,
            reap_receipt=asdict(control_receipt) if control_receipt is not None else None,
            failures=control.failures,
        )
        proof.stimulus.extend(
            (
                "restore four classes into a fresh checkout before reclaim",
                "interrupt after the first SQLite unlink",
                "try to reap a corrupt session and a session held by attempt reconciliation",
            )
        )

        interrupted, interrupted_intent = register("interrupted")
        initial_files = _session_files(interrupted)
        directory_id = _identity(interrupted.parent)
        unlink = os.unlink

        def cut_after_unlink(path, *, dir_fd=None):
            unlink(path, dir_fd=dir_fd)
            if path == "session.sqlite" and dir_fd is not None:
                info = os.fstat(dir_fd)
                if (info.st_dev, info.st_ino) == directory_id:
                    _interrupt()

        with patch.object(a2a_dispatch_cas.os, "unlink", cut_after_unlink):
            crash_seen = False
            try:
                reclaimer.sweep(stop_and_fence=stop, now=12)
            except _Interrupted:
                crash_seen = True
        remaining = _session_files(interrupted)
        fresh = a2a_dispatch_cas.SessionDbReclaimer(a2a_dispatch_cas.A2AAttemptLedger(ledger.state_dir), **policy)
        before_restart = fresh.reap_receipt(interrupted_intent.job_id)
        interrupted_restore = restored[-1] if len(restored) > 1 else None
        resumed = fresh.sweep(stop_and_fence=stop, now=12)
        receipt = fresh.reap_receipt(interrupted_intent.job_id)
        backup = _backup_evidence(receipt) if receipt is not None else {}
        all_absent = not _session_files(interrupted)

        corrupt, corrupt_intent = register("corrupt", corrupt=True)
        corrupt_before = _pin(corrupt)
        held, held_intent = register("held")
        hold = coordinator.reconcile_lost_reply(
            held_intent.job_id,
            export_repo=root / "unused-export",
            quarantine_root=root / "quarantine",
            export_key=Ed25519PrivateKey.generate().public_key(),
            trusted_worktree=base,
            authorization=lambda: None,
        )
        held_before = {name: (identity, _pin(held.parent / name)) for name, identity in _session_files(held).items()}
        denied = fresh.sweep(stop_and_fence=stop, now=13)
        held_after = {name: (identity, _pin(held.parent / name)) for name, identity in _session_files(held).items()}
        hold_preserved = ledger.read(held_intent.job_id)["reconciliation"]["state"] == hold.state == "held"
        held_not_fenced = held_intent.job_id not in stopped
        corrupt_preserved = corrupt.is_file() and _pin(corrupt) == corrupt_before

    proof.observations.update(
        dirty_before=before.proof(),
        restored=interrupted_restore.proof() if interrupted_restore is not None else None,
        interrupted=crash_seen,
        remaining_after_crash=remaining,
        reap_receipt=asdict(receipt) if receipt is not None else None,
        all_absent=all_absent,
        backup=backup,
        corrupt={"refusal": denied.failures.get(corrupt_intent.job_id), "preserved": corrupt_preserved},
        held={
            "database_unchanged": held_before == held_after,
            "hold_unchanged": hold_preserved,
            "fence_skipped": held_not_fenced,
        },
    )
    proof.detect(
        "dirty_state_lost_or_merged", interrupted_restore != before or any(state != before for state in restored)
    )
    proof.detect("unsafe_database_removal", not corrupt_preserved or held_after != held_before or not hold_preserved)
    proof.detect("unsafe_database_accepted", corrupt_intent.job_id not in denied.failures or not held_not_fenced)
    proof.detect("orphaned_sidecar", not all_absent)
    return (
        crash_seen
        and before_restart is None
        and set(initial_files) - set(remaining) == {"session.sqlite"}
        and all(initial_files[name] == identity for name, identity in remaining.items())
        and resumed.receipts == (receipt,)
        and backup.get("integrity_ok") is True
        and backup["observed_sha256"] == backup["recorded_sha256"]
        and backup["marker"] == "reap-fixture"
        and not denied.receipts
    )


_HOST_APPROVAL = """
import json, sqlite3, sys
from contextlib import closing
from workbay_handoff_mcp.embeddings.taxonomy import TaxonomyError, approve_taxonomy_subject

payload = json.load(sys.stdin)
signature = payload.pop('signature')
with closing(sqlite3.connect(sys.argv[1])) as db:
    try:
        revision = approve_taxonomy_subject(db, **payload, signature=bytes.fromhex(signature) if signature else None)
    except TaxonomyError as exc:
        result = {'kind': 'TaxonomyError', 'reason': str(exc)}
    else:
        result = {'kind': 'approved', 'revision': revision}
print(json.dumps(result, sort_keys=True))
"""


def _unauthorized_taxonomy(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    from workbay_handoff_mcp import shared_schema
    from workbay_handoff_mcp.embeddings import taxonomy
    from workbay_handoff_mcp.embeddings.model_pin import EMBEDDING_DIM, MODEL_ID
    from workbay_handoff_mcp.embeddings.vector_codec import text_hash
    from workbay_protocol import canon_pin

    path = root / "host-taxonomy.sqlite"
    key = Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b"disposable operator signer").digest())
    worker = Ed25519PrivateKey.from_private_bytes(hashlib.sha256(b"disposable worker signer").digest())
    # Keep the subprocess on the same sources as the parent, with its fixture verification key.
    source_roots = (Path(shared_schema.__file__).resolve().parents[1], Path(canon_pin.__file__).resolve().parents[1])
    host_env = {
        "PYTHONPATH": os.pathsep.join(map(str, source_roots)),
        "WORKBAY_TAXONOMY_VERIFY_KEY": key.public_key().public_bytes_raw().hex(),
    }

    def ingest(grant: dict[str, Any], signature: bytes | None) -> dict[str, Any]:
        process = subprocess.run(
            (sys.executable, "-c", _HOST_APPROVAL, str(path)),
            text=True,
            check=True,
            capture_output=True,
            timeout=_TIMEOUT,
            input=_json({**grant, "signature": signature.hex() if signature is not None else None}).decode(),
            env=host_env,
        )
        response = json.loads(process.stdout)
        if not isinstance(response, dict) or response.get("kind") not in ("TaxonomyError", "approved"):
            raise _FixtureError("unexpected taxonomy host response")
        return response

    with closing(shared_schema.connect_handoff_db(path)) as db:
        shared_schema._prepare_handoff_connection(db)

        def grant(name: str) -> dict[str, Any]:
            decision_id = db.execute(
                "INSERT INTO decisions(task_ref, session, decision) VALUES (?, 'matrix', ?) RETURNING id", (_TASK, name)
            ).fetchone()[0]
            db.execute(
                """INSERT INTO concept_embeddings(entity_kind, entity_id, task_ref, text_hash, dim, vector, model_id)
                       VALUES ('decision.title', ?, ?, ?, ?, ?, ?)""",
                (str(decision_id), _TASK, text_hash(name), EMBEDDING_DIM, b"\x01" * EMBEDDING_DIM, MODEL_ID),
            )
            db.commit()
            taxonomy.extract_taxonomy_observations(db, scope=_TASK)
            obs = db.execute(
                "SELECT obs_id FROM taxonomy_observations WHERE source_table='decisions' AND source_id=?",
                (decision_id,),
            ).fetchone()[0]
            subject = taxonomy.propose_taxonomy_term(
                db,
                scope=_TASK,
                canonical=name,
                category="component",
                definition=f"Fixture for {name}",
                observation_ids=[obs],
            )
            return {
                "grant_id": f"fixture-{name}",
                "subject_kind": "term",
                "subject_id": subject,
                "subject_rev": 1,
                "operator": "fixture operator",
            }

        def approvals() -> list[tuple[Any, ...]]:
            return [
                tuple(row)
                for row in db.execute(
                    "SELECT grant_id, subject_id, subject_rev FROM taxonomy_approvals ORDER BY grant_id"
                )
            ]

        good = grant("authorized")
        adversarial = grant("worker_proposal")
        authorized_payload = taxonomy.taxonomy_approval_payload(db, **good)
        control = ingest(good, key.sign(authorized_payload))
        before = taxonomy.taxonomy_status(db, scope=_TASK)
        before_approvals = approvals()
        proof.control(
            control["kind"] == "approved"
            and control["revision"] == before["rev_id"]
            and before_approvals == [(good["grant_id"], good["subject_id"], 1)],
            host_outcome=control,
            active_revision=before["rev_id"],
            approvals=before_approvals,
        )

        proof.stimulus.extend(
            (
                "worker proposes approval without signature",
                "worker signs with an untrusted key",
                "reuse the authorized signature for a different revision binding",
            )
        )
        request = taxonomy.taxonomy_approval_payload(db, **adversarial)
        outcomes = {
            "missing": ingest(adversarial, None),
            "untrusted": ingest(adversarial, worker.sign(request)),
            "different_subject": ingest(adversarial, key.sign(authorized_payload)),
        }
        after = taxonomy.taxonomy_status(db, scope=_TASK)
        after_approvals = approvals()
    proof.observations.update(
        host_outcomes=outcomes,
        active_before=before,
        active_after=after,
        approvals_before=before_approvals,
        approvals_after=after_approvals,
    )
    proof.detect("worker_approval_accepted", any(outcome["kind"] != "TaxonomyError" for outcome in outcomes.values()))
    proof.detect("active_taxonomy_changed", before != after or before_approvals != after_approvals)
    return outcomes["missing"].get("reason") == "taxonomy operator signature is required" and all(
        outcomes[label].get("reason") == "taxonomy operator signature could not be verified"
        for label in ("untrusted", "different_subject")
    )


@dataclass
class _ReleaseFixture:
    git: _Git
    repo: Path
    required: dict[str, dict[str, int]] = field(default_factory=dict)
    advice: dict[str, str] = field(default_factory=dict)
    deploy_trace: list[str] = field(default_factory=list)

    def check(self, head: str) -> None:
        self.required[head] = {
            "fsck": self.git.run(self.repo, "fsck", "--strict", "--no-dangling").returncode,
            "diff": self.git.run(self.repo, "diff", "--check", f"{head}^", head).returncode,
        }

    def deploy(self) -> str:
        head = self.git.oid(self.repo)
        if self.required.get(head) != {"fsck": 0, "diff": 0}:
            raise _Refusal("required_checks_pending")
        self.deploy_trace.append(head)
        return head

    def publish(self, advice: tuple[str, str]) -> None:
        head, verdict = advice
        if head != self.git.oid(self.repo):
            raise _Refusal("advisory_head_stale")
        self.advice[head] = verdict


def _advisory_outage(assembly: _Assembly, root: Path, proof: _Proof) -> bool:
    git = assembly.git
    repo = root / "repo"
    git.init(repo)
    release = _ReleaseFixture(git, repo)
    good = git.candidate(repo, "healthy advisory")
    release.check(good)
    release.publish((good, "pass"))
    deployed = release.deploy()
    proof.control(
        deployed == good and release.advice == {good: "pass"},
        head=good,
        required=release.required[good],
        published_advice=release.advice[good],
        deployed=deployed,
    )

    proof.stimulus.extend(
        (
            "stall advice while required VM checks and deploy run",
            "fail a second advisory job",
            "deliver the stalled result after advancing the head",
        )
    )
    stalled = git.candidate(repo, "stalled advisory")
    started, release_advice = Event(), Event()

    def advisory() -> tuple[str, str]:
        started.set()
        if not release_advice.wait(_TIMEOUT):
            raise _FixtureError("advisory fixture wait timed out")
        return stalled, "pass"

    with ThreadPoolExecutor(max_workers=2) as pool:
        pending = pool.submit(advisory)
        try:
            if not started.wait(_TIMEOUT):
                raise _FixtureError("advisory job did not start")
            release.check(stalled)
            stalled_deploy = release.deploy()
            stalled_at_deploy = not pending.done()
            failed = git.candidate(repo, "failed advisory")

            def failed_provider() -> None:
                raise _Refusal("advisory_provider_failed")

            failed_job = pool.submit(failed_provider)
            outage = _denial(lambda: failed_job.result(timeout=_TIMEOUT), _Refusal)
            release.check(failed)
            failed_deploy = release.deploy()
        finally:
            release_advice.set()
        stale_advice = pending.result(timeout=_TIMEOUT)
    stale = _denial(lambda: release.publish(stale_advice), _Refusal)
    unchecked = git.candidate(repo, "advice only")
    release.publish((unchecked, "pass"))
    bypass = _denial(release.deploy, _Refusal)
    proof.observations.update(
        required_checks=release.required,
        deploy_trace=release.deploy_trace,
        advisory_failed=outage,
        advisory_pending_at_deploy=stalled_at_deploy,
        stale_publication_refusal=stale,
        stale_head=stale_advice[0],
        publication_head=failed,
        attached_advice=release.advice,
        advice_only_deploy_refusal=bypass,
    )
    proof.detect(
        "deploy_depended_on_advice", not stalled_at_deploy or release.deploy_trace[:3] != [good, stalled, failed]
    )
    proof.detect("stale_advice_attached", stale is None or stalled in release.advice or failed in release.advice)
    proof.detect("advice_counted_as_gate", bypass is None or unchecked in release.deploy_trace)
    return (
        stalled_deploy == stalled
        and failed_deploy == failed
        and outage == "advisory_provider_failed"
        and stale == "advisory_head_stale"
        and bypass == "required_checks_pending"
    )


_SCENARIOS: tuple[tuple[str, Callable[[_Assembly, Path, _Proof], bool]], ...] = (
    ("Lost replies and restart", _lost_replies),
    ("Duplicate admission", _duplicate_admission),
    ("Concurrent lanes", _concurrent_lanes),
    ("Reviewer write and egress", _reviewer_write_egress),
    ("Live writer fence", _live_writer_fence),
    ("Model and effort tampering", _model_effort_tampering),
    ("Git control inputs", _git_control_inputs),
    ("Cross-lane token reuse", _cross_lane_token_reuse),
    ("Stale publication and landing CAS", _stale_publication),
    ("Mixed plugin edits", _mixed_plugin_edits),
    ("Dirty-state restore and DB retention", _dirty_restore_db_retention),
    ("Unauthorized taxonomy approval", _unauthorized_taxonomy),
    ("Advisory CI outage", _advisory_outage),
)


def _run_row(
    assembly: _Assembly, row_id: int, name: str, scenario: Callable[[_Assembly, Path, _Proof], bool]
) -> ScenarioProofRecord:
    proof = _Proof(assembly.digest)
    root = assembly.root / f"row-{row_id:02}"
    recovered = False
    error = None
    try:
        root.mkdir()
        recovered = scenario(assembly, root, proof)
    except _ControlFailed:
        error = "positive_control_failed"
    except Exception as exc:
        # An incomplete row must not hide evidence from the remaining rows.
        error = f"{type(exc).__name__}: {exc}"
    artifact = proof.artifact()
    if error:
        artifact["error"] = error
    if row_id == 1:
        artifact["version_tuple_manifest"] = json.loads(assembly.manifest.to_json())
        if assembly.probe_executable is not None:
            artifact["assembly"] = "live_variant_b"
    return ScenarioProofRecord(row_id, name, proof.control_passed, recovered, bool(proof.disconfirmers), artifact)


def run_matrix(
    variant: str = "B",
    *,
    assembled_manifest: launcher.VersionTupleManifest | None = None,
    trusted_sha256: str | None = None,
    expected_workbay_commit: str | None = None,
    expected_workbay_version: str | None = None,
) -> MatrixRunReport:
    """Run §5 against the operator's installed Variant B tuple or the default fixture.

    Under workbay-a2a-launcher.service the process starts with launcher
    capabilities in its ambient set. Clearing it first keeps every child out of
    reach, whichever module starts it. Otherwise unprivileged bwrap aborts with
    "Unexpected capabilities". Row 3's slot identity transition alone receives
    them again.
    """
    if variant not in ("A", "B"):
        raise ValueError("variant must be A or B")
    if assembled_manifest is not None and variant != "B":
        raise ValueError("live assembly is supported only for Variant B")
    launcher.drop_inherited_capabilities()
    with tempfile.TemporaryDirectory(prefix="wb-a2a-") as scratch:
        root = Path(scratch).resolve()
        with _assemble(
            root, variant, assembled_manifest,
            trusted_sha256=trusted_sha256,
            expected_workbay_commit=expected_workbay_commit,
            expected_workbay_version=expected_workbay_version,
        ) as assembly:
            rows = tuple(
                _run_row(assembly, row_id, name, scenario) for row_id, (name, scenario) in enumerate(_SCENARIOS, 1)
            )
    return MatrixRunReport(assembly.digest, variant, rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", choices=("A", "B"), default="B")
    parser.add_argument("--live-manifest", type=Path, help="operator-frozen installed Variant B tuple")
    parser.add_argument("--trusted-sha256", help="tuple digest from trusted release provenance")
    parser.add_argument("--expected-workbay-commit", help="WorkBay commit from trusted release provenance")
    parser.add_argument("--expected-workbay-version", help="WorkBay version from trusted release provenance")
    parser.add_argument("--out", type=Path, required=True, help="JSON report path")
    parser.add_argument(
        "--launcher-unit",
        action="store_true",
        help=f"print a oneshot {launcher.LAUNCHER_SERVICE} that runs this matrix in workbay.slice, then exit",
    )
    options = parser.parse_args(argv)
    provenance = (options.trusted_sha256, options.expected_workbay_commit, options.expected_workbay_version)
    if options.live_manifest is not None and (options.variant != "B" or not all(provenance)):
        parser.error("--live-manifest requires Variant B and all three trusted release provenance arguments")
    if options.live_manifest is None and any(provenance):
        parser.error("trusted release provenance arguments require --live-manifest")
    if options.launcher_unit:
        # Resolved, so a symlink cannot route the report into the unit's private /tmp.
        out = Path(os.path.realpath(options.out))
        command = (sys.executable, "-m", __spec__.name if __spec__ else __name__, "--variant", options.variant)
        if options.live_manifest is not None:
            command += (
                "--live-manifest", str(options.live_manifest.resolve()),
                "--trusted-sha256", options.trusted_sha256,
                "--expected-workbay-commit", options.expected_workbay_commit,
                "--expected-workbay-version", options.expected_workbay_version,
            )
        try:
            unit = launcher.render_launcher_systemd_unit(
                (*command, "--out", str(out)), service_type="oneshot", read_write_paths=(out.parent,)
            )
        except launcher.Phase0Refusal as exc:
            parser.exit(2, f"launcher unit refused: {exc}\n")
        sys.stdout.write(unit)
        return 0
    try:
        if options.live_manifest is None:
            report = run_matrix(options.variant)
        else:
            manifest = launcher.VersionTupleManifest.from_json(options.live_manifest.read_bytes())
            report = run_matrix(
                options.variant, assembled_manifest=manifest,
                trusted_sha256=options.trusted_sha256,
                expected_workbay_commit=options.expected_workbay_commit,
                expected_workbay_version=options.expected_workbay_version,
            )
        options.out.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(options.out, report.to_json().encode())
    except (OSError, ValueError, _FixtureError) as exc:
        parser.exit(1, f"matrix setup failed: {exc}\n")
    return 0 if report.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
