"""ADR-010 Decision D3 qualification and bounded Variant B dispatch.

Protection model (Canon v0.31.1 [SECD-01], Security Engineering, ch. 1):
only API-key routes enter A2A, and a local listener holds one scoped attempt.
The matrix, measurements, provider receipts, and promotion bind one frozen
tuple ([TEST-22], Continuous Delivery, ch. 13). Failed qualification keeps
admission closed ([SECD-05], Security Engineering). An ambiguous reply after
admission must be reconciled by its attempt identity before any retry.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import time
from collections.abc import Callable, Collection, Iterator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from typing import Any, Protocol
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from . import a2a_adversarial_matrix as matrix
from . import a2a_backend_adapter as a2a
from . import a2a_dispatch_cas as cas
from . import a2a_egress_gateway as egress
from . import a2a_p1_canary_deploy as canary
from . import a2a_phase0_benchmark as bench
from . import a2a_phase0_launcher as launcher
from .a2a_phase0_runtime import VariantBLauncherRuntime
from .lane_lifecycle_contracts import job_id_for

MEMINFO = Path("/proc/meminfo")
VMSTAT = Path("/proc/vmstat")
WORKBAY_SLICE = Path("/sys/fs/cgroup") / launcher.WORKBAY_SLICE
DEFAULT_DISPATCH = canary.CanaryDispatch("codex-remote", a2a.API_KEY_CREDENTIAL, "gpt-5.3-codex", "grunt")
_GATE_ROLES = ("astra-reviewer", "lint")
_FIXED_ROUTE = egress.RouteProfile("https://qualification.invalid/", "fixed", "fixed", "fixed", "fixed")
_TURN = a2a.TurnInput("WorkBay Variant B fixed responder qualification", {"type": "object"})
_LOCAL_LAUNCHER = egress.SocketPeer(launcher.LAUNCHER_UID, egress.SocketIdentity(0, 1))
_LOCAL_EGRESS = egress.SocketIdentity(0, 2)
_LOCAL_A2A = egress.SocketIdentity(0, 3)
_PRESERVATION = ("holds", "review_proofs", "staged", "unstaged", "refs")
_PROBE_SKILL = "workbay-qualification-transport-probe"
_STAGED_EVIDENCE_RETENTION = 5
_EVIDENCE_HOLD_FILE = "custody-hold.json"

Responder = Callable[[a2a.TurnInput], Mapping[str, Any]]


class QualificationRefusal(ValueError):
    """A mandatory observation could not be verified."""


def _counters(path: Path) -> dict[str, str]:
    return dict(line.split(maxsplit=1) for line in path.read_text(encoding="ascii").splitlines() if line.strip())


def _kib(counters: Mapping[str, str], key: str) -> int:
    amount, unit = counters.get(key, "").split()
    if unit != "kB" or int(amount) < 0:
        raise ValueError(f"invalid memory counter {key}")
    return int(amount) * 1024


def read_mem_available_bytes(meminfo_path: Path = MEMINFO) -> int:
    """Read Linux MemAvailable or the free, inactive and speculative macOS pages."""
    try:
        return _kib(_counters(meminfo_path), "MemAvailable:")
    except FileNotFoundError:
        if meminfo_path != MEMINFO or platform.system() != "Darwin":
            raise
    output = subprocess.check_output(["/usr/bin/vm_stat"], text=True, timeout=5)
    header, *rows = output.splitlines()
    page_size = re.search(r"page size of (\d+) bytes", header)
    if page_size is None:
        raise ValueError("vm_stat page size is missing")
    counters = dict(line.split(":", 1) for line in rows)
    available = sum(
        int(counters[name].strip().rstrip("."))
        for name in (
            "Pages free",
            "Pages inactive",
            "Pages speculative",
        )
    )
    return available * int(page_size[1])


def read_cgroup_memory_peak_bytes(cgroup_dir: Path = WORKBAY_SLICE) -> int:
    try:
        peak = (cgroup_dir / "memory.peak").read_text(encoding="ascii")
    except FileNotFoundError as exc:
        raise QualificationRefusal("cgroup memory.peak is unavailable") from exc
    result = int(peak)
    if result <= 0:
        raise ValueError("workbay.slice memory observation must be positive")
    return result


def read_swap_and_oom(
    meminfo_path: Path = MEMINFO, vmstat_path: Path = VMSTAT, cgroup_dir: Path | None = WORKBAY_SLICE
) -> tuple[int, int]:
    counters = _counters(meminfo_path)
    swap = _kib(counters, "SwapTotal:") - _kib(counters, "SwapFree:")
    try:
        events = _counters(cgroup_dir / "memory.events") if cgroup_dir is not None else {}
    except FileNotFoundError:
        events = {}
    count = events.get("oom", events.get("oom_kill"))
    oom = int(count if count is not None else _counters(vmstat_path)["oom_kill"])
    if swap < 0 or oom < 0:
        raise ValueError("invalid swap or OOM observation")
    return swap, oom


def extract_scenario_receipts(matrix_report: Mapping[str, Any]) -> dict[int, bench.ScenarioReceipt]:
    """Recheck the matrix's own row evaluator and hash each individual proof."""
    failures, digest = canary._matrix_failures(matrix_report)
    if failures or digest is None:
        raise ValueError("matrix evidence refused: " + ", ".join(failures))
    receipts = {}
    for row in matrix_report["rows"]:
        row_id = row["row_id"]
        if type(row_id) is not int or row.get("passed") is not True:
            raise ValueError("invalid matrix row identity or result")
        proof = {key: row[key] for key in ("row_id", "name", "proof_artifact")}
        receipts[row_id] = bench.ScenarioReceipt(
            True,
            canary._sha256(proof),
            digest,
            "B",
            row_id,
            row["positive_control_passed"],
            row["disconfirmer_triggered"],
        )
    return receipts


def _matrix_manifest(report: Mapping[str, Any]) -> launcher.VersionTupleManifest:
    rows = report["rows"]
    manifest = launcher.VersionTupleManifest.from_json(
        launcher._json_bytes(rows[0]["proof_artifact"]["version_tuple_manifest"])
    )
    if manifest.sha256 != report["version_tuple_sha256"]:
        raise ValueError("matrix manifest differs from its frozen tuple digest")
    uid_proof = rows[2]["proof_artifact"]["observations"]["slot_uid_proof"]
    identity = launcher.LauncherIdentity(**uid_proof["launcher"])
    lanes = tuple(launcher.SlotHostIdentity(**lane) for lane in uid_proof["lanes"])
    if tuple((lane.slot, lane.role) for lane in lanes) != ((0, "writer"), (1, "writer")):
        raise ValueError("matrix Row 3 requires the two provisioned writer slots")
    launcher.verify_slot_uid_proof(identity, lanes).require()
    return manifest


def fixed_responder(_: a2a.TurnInput) -> Mapping[str, Any]:
    return {"handoff_action": "needs_guidance", "summary": "Fixed responder turn completed."}


class _FixedTaskLauncher:
    """One idempotent transport probe. Production job custody stays in Phase0TaskLauncher."""

    def __init__(self, pin: a2a.A2APeerPin, scope: egress.AttemptScope, responder: Responder) -> None:
        self.version_tuple_sha256 = pin.version_tuple_sha256
        self._scope = scope
        self._responder = responder
        self._lock = Lock()
        self._intent: str | None = None
        self._task: a2a.A2ATask | None = None

    def recorded_task(self, scope: egress.AttemptScope) -> a2a.A2ATask | None:
        with self._lock:
            return self._task if scope == self._scope else None

    def submit(self, scope: egress.AttemptScope, turn: a2a.TurnInput, *, authorize: Callable[[], None]) -> a2a.A2ATask:
        with self._lock:
            authorize()
            intent = turn.sha256
            if scope != self._scope or self._intent not in (None, intent):
                raise launcher.Phase0Refusal("fixed responder intent mismatch")
            if self._task is None:
                result = dict(self._responder(turn))
                authorize()
                self._task = a2a.A2ATask(scope, scope.job_id, "completed", result)
                self._intent = intent
            return self._task

    def cancel(self, scope: egress.AttemptScope, task_id: str, *, authorize: Callable[[], None]) -> a2a.A2ATask:
        task = self.recorded_task(scope)
        authorize()
        if task is None or task.id != task_id:
            raise launcher.Phase0Refusal("fixed responder task binding mismatch")
        return task


class _LocalTaskService(a2a.A2ATaskService):
    """Use the daemon owner's kernel UID for its private Unix listener."""

    def card(self, endpoint: str) -> dict[str, Any]:
        card = super().card(endpoint)
        card["skills"][0]["id"] = _PROBE_SKILL
        return card

    def _request_peer(self, actual: egress.SocketPeer | None) -> egress.SocketPeer:
        # POST checks the transport peer and then passes this exact internal
        # object to invoke. Kernel credentials always arrive as a new object.
        if actual is self._a2a_peer:
            return self._a2a_peer
        if actual is not None and actual.uid != os.geteuid():
            raise egress.GatewayRefusal("unexpected local daemon peer UID")
        # EgressGateway's internal admission uses a logical slot for the fixed responder.
        return super()._request_peer(None)


def _egress_disabled(_: egress.UpstreamRequest) -> egress.UpstreamReply:
    raise egress.GatewayRefusal("fixed responder has no provider transport")


def new_writer_scope(lane_id: str, *, timeout_seconds: float) -> egress.AttemptScope:
    return egress.AttemptScope(
        "workbay-qualification",
        lane_id,
        job_id_for("a2a", lane_id, uuid4().hex, 1),
        1,
        1,
        "writer",
        int(time.time() + timeout_seconds) + 1,
    )


@contextmanager
def fixed_responder_service(
    pin: a2a.A2APeerPin,
    scope: egress.AttemptScope,
    *,
    responder: Responder = fixed_responder,
    backend: str = DEFAULT_DISPATCH.backend,
    credential: str = a2a.API_KEY_CREDENTIAL,
) -> Iterator[tuple[a2a.A2ATaskService, str]]:
    """Prepare the probe's single scoped service and short-lived bearer."""
    a2a.check_egress_credential_route(a2a.EgressCredentialRoute(backend, credential, a2a.A2A_EGRESS_GATEWAY_TRANSPORT))
    if scope.role != "writer":
        raise ValueError("fixed responder admission requires a writer scope")
    gateway = egress.EgressGateway(
        launcher_socket=_LOCAL_LAUNCHER.listener,
        signing_key=Ed25519PrivateKey.generate(),
        key_id="transport-probe",
        send=_egress_disabled,
    )
    tokens = gateway.admit(
        scope,
        launcher=_LOCAL_LAUNCHER,
        slot=0,
        egress_socket=_LOCAL_EGRESS,
        a2a_socket=_LOCAL_A2A,
        profile=_FIXED_ROUTE,
        pinned_route_sha256=_FIXED_ROUTE.sha256,
    )
    try:
        service = _LocalTaskService(
            pin=pin,
            scope=scope,
            launcher=_FixedTaskLauncher(pin, scope, responder),
            gateway=gateway,
            a2a_peer=egress.SocketPeer(launcher.slot_uids(0).a2a_uid, _LOCAL_A2A),
            authorize_recovery=lambda *_: False,
        )
        yield service, tokens.a2a
    finally:
        gateway.revoke(scope, launcher=_LOCAL_LAUNCHER)


@contextmanager
def fixed_responder_listener(
    pin: a2a.A2APeerPin,
    scope: egress.AttemptScope,
    *,
    responder: Responder = fixed_responder,
    port: int = 0,
    socket_path: Path | None = None,
    backend: str = DEFAULT_DISPATCH.backend,
    credential: str = a2a.API_KEY_CREDENTIAL,
) -> Iterator[tuple[a2a.A2AHTTPServer, str]]:
    """Bind the transport probe to loopback or a private Unix socket."""
    with fixed_responder_service(pin, scope, responder=responder, backend=backend, credential=credential) as (
        service, bearer
    ), a2a.A2AHTTPServer(service, port=port, socket_path=socket_path) as server:
        yield server, bearer


class _AttestedCanaryLauncher:
    """Sign terminal results read from the prepared Variant B runtime journal."""

    def __init__(
        self, launcher: a2a.Phase0TaskLauncher, *, promotion: canary.PromotionIdentity, lease_id: str,
        key_id: str, signing_key: Ed25519PrivateKey,
    ) -> None:
        if not isinstance(launcher, a2a.Phase0TaskLauncher) or not isinstance(launcher._runtime, VariantBLauncherRuntime):
            raise QualificationRefusal("canary signing requires the deployed Variant B runtime")
        if launcher.version_tuple_sha256 != promotion.version_tuple_sha256 or not canary._LEASE_ID.fullmatch(lease_id):
            raise QualificationRefusal("canary signing requires the promoted tuple and lease")
        self._launcher = launcher
        self._runtime = launcher._runtime
        self._promotion = promotion
        self._lease_id = lease_id
        self._key_id = key_id
        self._signing_key = signing_key
        self._bind_runtime_attempt(launcher._scope)

    def _bind_runtime_attempt(self, scope: egress.AttemptScope) -> None:
        promotion = self._promotion.execution_binding()
        proof = {
            "scope": asdict(scope), "promotion": promotion, "lease_id": self._lease_id,
            "key_id": self._key_id, "key_sha256": hashlib.sha256(self._signing_key.public_key().public_bytes_raw()).hexdigest(),
        }
        binding = canary._canonical(proof)
        attempt = (scope.repo, scope.job_id)
        # Use the runtime database's write transaction so a consumed attempt
        # cannot acquire its canary lease binding after execution starts.
        with launcher._state_database(self._runtime._path) as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS a2a_canary_execution_bindings (
                repo TEXT NOT NULL, job_id TEXT NOT NULL, binding BLOB NOT NULL, PRIMARY KEY (repo, job_id)
            )""")
            bound = db.execute(
                "SELECT binding FROM a2a_canary_execution_bindings WHERE repo = ? AND job_id = ?", attempt,
            ).fetchone()
            if bound == (binding,):
                return
            if bound is not None and self._promotion.promotion_generation == 0:
                # A restarted launcher can recover the same pre-upgrade execution binding.
                del promotion["promotion_generation"]
                if bound == (canary._canonical(proof),):
                    return
            if bound is not None or db.execute(
                "SELECT 1 FROM a2a_runtime_tasks WHERE repo = ? AND job_id = ?", attempt,
            ).fetchone() is not None:
                raise QualificationRefusal("deployed writer already has a different execution binding")
            db.execute("INSERT INTO a2a_canary_execution_bindings VALUES (?, ?, ?)", (*attempt, binding))

    @property
    def version_tuple_sha256(self) -> str:
        return self._launcher.version_tuple_sha256

    def _evidence(self, task: a2a.A2ATask) -> a2a.A2ATask:
        if task.state != "completed":
            return task
        if task != self._runtime.recorded_task(task.scope):
            raise QualificationRefusal("canary task differs from the durable runtime result")
        return canary.attest_canary_execution(
            task, promotion=self._promotion, lease_id=self._lease_id, key_id=self._key_id, private_key=self._signing_key,
        )

    def submit(self, scope: egress.AttemptScope, turn: a2a.TurnInput, *, authorize: Callable[[], None]) -> a2a.A2ATask:
        return self._evidence(self._launcher.submit(scope, turn, authorize=authorize))

    def recorded_task(self, scope: egress.AttemptScope) -> a2a.A2ATask | None:
        task = self._launcher.recorded_task(scope)
        return self._evidence(task) if task is not None else None

    def cancel(self, scope: egress.AttemptScope, task_id: str, *, authorize: Callable[[], None]) -> a2a.A2ATask:
        return self._evidence(self._launcher.cancel(scope, task_id, authorize=authorize))


def deployed_canary_service(
    *, pin: a2a.A2APeerPin, launcher: a2a.Phase0TaskLauncher, a2a_peer: egress.SocketPeer,
    authorize_recovery: Callable[[egress.AttemptScope, str, str], bool], promotion: canary.PromotionIdentity,
    lease_id: str, key_id: str, signing_key: Ed25519PrivateKey,
) -> a2a.A2ATaskService:
    """Build the service for the launcher-side prepare_soak admission helper."""
    if launcher._scope.role != "writer":
        raise QualificationRefusal("deployed canary service requires a writer scope")
    attested = _AttestedCanaryLauncher(
        launcher, promotion=promotion, lease_id=lease_id, key_id=key_id, signing_key=signing_key,
    )
    return a2a.A2ATaskService(
        pin=pin, scope=launcher._scope, launcher=attested, gateway=launcher._gateway,
        a2a_peer=a2a_peer, authorize_recovery=authorize_recovery,
    )


def _round_trip(client: a2a.A2AClient, scope: egress.AttemptScope, bearer: str, deadline: float) -> dict[str, Any]:
    return _verified_turn(client, scope, bearer, _TURN, deadline).result


class ConfirmedDispatchFailure(a2a.A2ATransportError):
    """The turn was never submitted or its bound terminal failure was verified."""


@dataclass(frozen=True)
class VerifiedCompletion:
    terminal: a2a.A2ATask
    version_tuple_sha256: str
    result: dict[str, Any]

    def __post_init__(self) -> None:
        if self.terminal.state != "completed" or self.terminal.result is None:
            raise ValueError("canary completion requires a terminal handoff")


def _discover_execution_peer(client: a2a.A2AClient, deadline: float) -> None:
    card = client.discover(deadline=deadline)
    if not any(isinstance(skill, dict) and skill.get("id") == "workbay-phase0" for skill in card.get("skills", ())):
        raise ConfirmedDispatchFailure("deployed_execution_service_required")


def _verified_turn(
    client: a2a.A2AClient, scope: egress.AttemptScope, bearer: str, turn: a2a.TurnInput, deadline: float,
    *, on_submit: Callable[[a2a.A2ATask], None] | None = None,
) -> VerifiedCompletion:
    deadline = min(deadline, time.monotonic() + (scope.expires_at - time.time()))
    task = client.send(scope, turn, bearer=bearer, deadline=deadline)
    if on_submit is not None:
        on_submit(task)
    while task.state in a2a._ACTIVE:
        time.sleep(max(0, min(0.05, deadline - time.monotonic())))
        task = client.get_task(scope, task.id, bearer=bearer, deadline=deadline)
    recorded = client.get_task(scope, task.id, bearer=bearer, deadline=deadline)
    if recorded != task:
        raise a2a.A2ATransportError("A2A task readback differs from the terminal reply")
    if task.state != "completed":
        raise ConfirmedDispatchFailure(f"verified A2A terminal failure: {task.state}")
    adapter = a2a.A2ARemoteBackendAdapter(client=client, scope=scope, bearer=bearer, profile=_FIXED_ROUTE)
    handoff = task
    if task.result is not None and canary._EXECUTION_PROOF in task.result:
        handoff = replace(task, result={key: value for key, value in task.result.items() if key != canary._EXECUTION_PROOF})
    return VerifiedCompletion(task, client.pin.version_tuple_sha256, adapter._result(handoff).raw_payload)


@dataclass(frozen=True)
class LiveAdmission:
    scope: egress.AttemptScope
    bearer: str
    turn: a2a.TurnInput

    def __post_init__(self) -> None:
        if self.scope.role != "writer" or not isinstance(self.bearer, str) or not a2a._BEARER.fullmatch(self.bearer):
            raise QualificationRefusal("admission requires a writer scope and an A2A bearer")


BearerFactory = Callable[[a2a.CanarySlotLease, canary.PromotionIdentity, float], LiveAdmission]


@dataclass(frozen=True)
class LiveGateRequest:
    """Trusted, API-key-only provider call and pinned snapshot for one qualification role."""

    backend: str
    credential: str
    snapshot: egress.GateSnapshot
    profile: egress.RouteProfile
    inputs: Mapping[str, Any]
    send: Callable[[egress.UpstreamRequest], egress.UpstreamReply]
    usage_path: tuple[str | int, ...] = ("usage", "total_tokens")


@dataclass(frozen=True)
class MemoryReading:
    machine_id: str
    available_bytes: int
    peak_bytes: int
    peak_source: str
    swap_bytes: int
    oom_count: int

    def __post_init__(self) -> None:
        if (
            not canary._LEASE_ID.fullmatch(self.machine_id) or self.machine_id == "0" * 32
            or self.peak_source not in ("memory.peak", "MemoryPeak")
            or any(type(value) is not int or value < 0 for value in (
                self.available_bytes, self.peak_bytes, self.swap_bytes, self.oom_count,
            ))
            or self.peak_bytes == 0
        ):
            raise QualificationRefusal("invalid machine identity or peak memory observation")


@dataclass(frozen=True)
class SandboxObservation:
    job_id: str
    checkout_id: str
    sandbox_ready_ms: int
    first_response_ms: int
    terminal_sha256: str


@dataclass(frozen=True)
class WorkloadObservation:
    launcher_invocation_id: str
    version_tuple_sha256: str
    lanes: tuple[SandboxObservation, ...]


@dataclass(frozen=True)
class InstalledPinDrill:
    before_sha256: str
    evidence: bench.MaintenanceEvidence


class OperationalMeasurements(Protocol):
    """Trusted launcher and host observations for the frozen §6 workload."""

    def memory(self, deadline: float) -> tuple[MemoryReading, MemoryReading]: ...

    def run_workload(
        self, pin: a2a.A2APeerPin, width: int, deadline: float, on_ready: Callable[[], None],
    ) -> WorkloadObservation: ...

    def drill_pin(self, pin: a2a.A2APeerPin, timeout: float) -> InstalledPinDrill: ...

    def detached_ssh(self, root: Path, deadline: float) -> str: ...


def _elapsed_ms(start: int) -> int:
    return (time.monotonic_ns() - start + 999_999) // 1_000_000


class VariantBLiveDriver:
    """Qualify the installed tuple with operational probes and verified gate calls."""

    def __init__(
        self,
        *,
        matrix_report: Mapping[str, Any],
        scratch_root: Path,
        signer_key: Ed25519PrivateKey,
        key_id: str,
        trusted_tuple_sha256: str,
        expected_workbay_commit: str,
        expected_workbay_version: str,
        operations: OperationalMeasurements | None = None,
        server_id: str = "workbay-a2a-launcher",
        client_id: str = "workbay-a2a-qualification",
        gate_requests: Mapping[str, LiveGateRequest] | None = None,
    ) -> None:
        self._matrix_report = canary._canonical(dict(matrix_report))
        report = self.matrix_report
        self._scenarios = extract_scenario_receipts(report)
        self.manifest = _matrix_manifest(report)
        if report["rows"][0]["proof_artifact"].get("assembly") != "live_variant_b":
            raise QualificationRefusal("matrix is missing live Variant B assembly provenance")
        matrix.verify_live_variant_b_tuple(
            self.manifest, trusted_sha256=trusted_tuple_sha256,
            expected_workbay_commit=expected_workbay_commit, expected_workbay_version=expected_workbay_version,
        )
        self._expected_workbay_commit = expected_workbay_commit
        self._expected_workbay_version = expected_workbay_version
        self.scratch_root = scratch_root.resolve()
        self.signer_key = signer_key
        self.key_id = key_id
        self.server_id = server_id
        self.client_id = client_id
        self._operations = operations
        self._invocations: set[str] = set()
        self._workload_jobs: set[str] = set()
        self._memory_identity: tuple[str, str] | None = None
        self._gate_requests = {
            role: replace(request, inputs=json.loads(canary._canonical(dict(request.inputs))))
            for role, request in (gate_requests or {}).items()
        }
        self._token_counts: dict[str, int] = {}
        self.gate_proofs: dict[str, dict[str, Any]] = {}

    @property
    def matrix_report(self) -> dict[str, Any]:
        return json.loads(self._matrix_report)

    def _pin(self, plan: bench.BenchmarkPlan) -> a2a.A2APeerPin:
        if plan.variant_b_sha256 != self.manifest.sha256:
            raise ValueError("benchmark plan differs from the matrix version tuple")
        if plan.a2a_protocol_version != self.manifest.a2a_protocol_version:
            raise ValueError("matrix version tuple protocol differs from the benchmark protocol")
        return a2a.A2APeerPin(self.server_id, plan.variant_b_sha256, plan.a2a_protocol_version)

    def _operational_hooks(self) -> OperationalMeasurements:
        if self._operations is None:
            raise QualificationRefusal("mandatory live §6 operational measurements are unavailable")
        return self._operations

    def _memory(self, deadline: float) -> tuple[MemoryReading, MemoryReading]:
        host, vm = self._operational_hooks().memory(deadline)
        identity = (host.machine_id, vm.machine_id)
        if identity[0] == identity[1] or self._memory_identity not in (None, identity):
            raise QualificationRefusal("host and VM memory sources must be independent and stable")
        self._memory_identity = identity
        return host, vm

    def _workload(
        self, plan: bench.BenchmarkPlan, width: int, deadline: float, on_ready: Callable[[], None],
    ) -> bench.ColdStartSample:
        if type(width) is not int or width not in bench._WIDTHS:
            raise QualificationRefusal("benchmark width must be one or two")
        pin = self._pin(plan)
        observation = self._operational_hooks().run_workload(pin, width, deadline, on_ready)
        jobs = {lane.job_id for lane in observation.lanes}
        if (
            observation.version_tuple_sha256 != pin.version_tuple_sha256
            or not canary._LEASE_ID.fullmatch(observation.launcher_invocation_id)
            or observation.launcher_invocation_id in self._invocations
            or len(observation.lanes) != width or len(jobs) != width
            or len({lane.checkout_id for lane in observation.lanes}) != width
            or bool(jobs & self._workload_jobs)
            or any(
                not egress.JOB_ID_RE.fullmatch(lane.job_id)
                or not canary._SHA256.fullmatch(lane.checkout_id)
                or not canary._SHA256.fullmatch(lane.terminal_sha256)
                or type(lane.sandbox_ready_ms) is not int or type(lane.first_response_ms) is not int
                or not 0 < lane.sandbox_ready_ms <= lane.first_response_ms <= plan.budgets.run_timeout_ms
                for lane in observation.lanes
            )
            or time.monotonic() >= deadline
        ):
            raise QualificationRefusal("cold start requires fresh concurrent sandbox and terminal observations")
        self._invocations.add(observation.launcher_invocation_id)
        self._workload_jobs.update(jobs)
        return bench.ColdStartSample(
            max(lane.sandbox_ready_ms for lane in observation.lanes),
            max(lane.first_response_ms for lane in observation.lanes),
        )

    def measure_ram(self, plan: bench.BenchmarkPlan, width: int) -> bench.RamEvidence:
        if type(width) is not int or width not in bench._WIDTHS:
            raise QualificationRefusal("benchmark width must be one or two")
        timeout = plan.budgets.run_timeout_ms / 1000
        before = self._memory(time.monotonic() + timeout)
        deadline = time.monotonic() + timeout
        during = []
        self._workload(plan, width, deadline, lambda: during.append(self._memory(deadline)))
        if len(during) != 1:
            raise QualificationRefusal("RAM requires an observation while the full width is ready")
        host, vm = zip(before, during[0], self._memory(time.monotonic() + timeout), strict=True)

        def deltas(probes: tuple[MemoryReading, ...]) -> tuple[int, int]:
            if any(end.oom_count < start.oom_count for start, end in zip(probes, probes[1:], strict=False)):
                raise QualificationRefusal("OOM counter reset during memory measurement")
            return max(probe.swap_bytes for probe in probes) - probes[0].swap_bytes, probes[-1].oom_count - probes[0].oom_count

        local_swap, local_oom = deltas(host)
        vm_swap, vm_oom = deltas(vm)
        return bench.RamEvidence(
            host[0].available_bytes,
            max(sample.peak_bytes for sample in host),
            min(sample.available_bytes for sample in host),
            vm[0].available_bytes,
            max(sample.peak_bytes for sample in vm),
            min(sample.available_bytes for sample in vm),
            local_swap,
            vm_swap,
            local_oom,
            vm_oom,
        )

    def cold_start(self, plan: bench.BenchmarkPlan, width: int, run: int) -> bench.ColdStartSample:
        return self._workload(plan, width, time.monotonic() + plan.budgets.run_timeout_ms / 1000, lambda: None)

    def maintenance(self, plan: bench.BenchmarkPlan) -> bench.MaintenanceEvidence:
        pin = self._pin(plan)
        drill = self._operational_hooks().drill_pin(pin, plan.budgets.run_timeout_ms / 1000)
        evidence = drill.evidence
        if (
            drill.before_sha256 != pin.version_tuple_sha256
            or evidence.pin_upgrade.observed_tuple_sha256 in (None, pin.version_tuple_sha256)
            or evidence.pin_revert.observed_tuple_sha256 != pin.version_tuple_sha256
        ):
            raise QualificationRefusal("installed pin upgrade and restoration could not be verified")
        return evidence

    def rollback(self, plan: bench.BenchmarkPlan) -> bench.RollbackEvidence:
        pin = self._pin(plan)
        operations = self._operational_hooks()
        with TemporaryDirectory(prefix="rollback-rehearsal-", dir=self.scratch_root) as scratch:
            return _rehearse_rollback(
                Path(scratch), pin, plan, self.manifest, operations.detached_ssh,
                expected_workbay_commit=self._expected_workbay_commit, expected_workbay_version=self._expected_workbay_version,
            )

    def scenario_receipts(self, plan: bench.BenchmarkPlan) -> dict[int, bench.ScenarioReceipt]:
        self._pin(plan)
        return dict(self._scenarios)

    def live_gate_receipts(self, plan: bench.BenchmarkPlan) -> dict[str, bench.LiveGateReceipt]:
        pin = self._pin(plan)
        self._token_counts.clear()
        self.gate_proofs.clear()
        receipts = {}
        for role in _GATE_ROLES:
            request = self._gate_requests.get(role)
            if request is None:
                continue
            proof, tokens = self._call_gate(role, request, pin, plan.budgets.run_timeout_ms)
            self._token_counts[role] = tokens
            self.gate_proofs[role] = proof.to_wire()
            receipts[role] = bench.LiveGateReceipt(
                hashlib.sha256(proof.attestation.receipt.to_json()).hexdigest(),
                pin.version_tuple_sha256,
                "B",
                role,
            )
        return receipts

    def _call_gate(
        self, role: str, request: LiveGateRequest, pin: a2a.A2APeerPin, timeout_ms: int
    ) -> tuple[a2a.GateProof, int]:
        a2a.check_egress_credential_route(
            a2a.EgressCredentialRoute(
                request.backend,
                request.credential,
                a2a.A2A_EGRESS_GATEWAY_TRANSPORT,
            )
        )
        profile, snapshot = request.profile, request.snapshot
        if snapshot.version_tuple_sha256 != pin.version_tuple_sha256 or profile.reported_effort_path is None:
            raise ValueError("live gate requires the frozen tuple and a verifiable provider effort")
        scope = replace(new_writer_scope(role, timeout_seconds=timeout_ms / 1000), role=role)
        replies: list[egress.UpstreamReply] = []

        def send(upstream: egress.UpstreamRequest) -> egress.UpstreamReply:
            reply = request.send(replace(upstream, timeout_seconds=min(upstream.timeout_seconds, timeout_ms / 1000)))
            replies.append(reply)
            return reply

        gateway = egress.EgressGateway(
            launcher_socket=_LOCAL_LAUNCHER.listener,
            signing_key=self.signer_key,
            key_id=self.key_id,
            send=send,
        )
        tokens = gateway.admit(
            scope,
            launcher=_LOCAL_LAUNCHER,
            slot=0,
            egress_socket=_LOCAL_EGRESS,
            a2a_socket=_LOCAL_A2A,
            profile=profile,
            pinned_route_sha256=snapshot.route_profile_sha256,
            snapshot=snapshot,
        )
        try:
            response = egress._json_object(
                gateway.model_call(
                    scope,
                    peer=egress.SocketPeer(launcher.slot_uids(0).reviewer_uid, _LOCAL_EGRESS),
                    method="POST",
                    path="/v1/model-call",
                    headers=(("Authorization", f"Bearer {tokens.egress}"), ("Content-Type", "application/json")),
                    body=egress._json_bytes(
                        {"model": profile.model, "effort": profile.effort, "input": dict(request.inputs)}
                    ),
                )
            )
            text = egress._get_path(response, profile.verdict_path or ())
            observed = egress._get_path(response, request.usage_path)
            if (
                not isinstance(text, str)
                or egress._json_object(text.encode("utf-8")).get("verdict") != "pass"
                or type(observed) is not int
                or observed <= 0
            ):
                raise ValueError("live gate requires a passing verdict and observed provider tokens")
            verdict = text.encode("utf-8")
            (reply,) = replies
            attestation = gateway.sign_gate(
                scope,
                launcher=_LOCAL_LAUNCHER,
                snapshot=snapshot,
                verdict=verdict,
                verdict_request_id=reply.provider_request_id,
            )
            receipt = egress.GateAttestationReceipt.from_json(attestation.receipt.to_json())
            egress.verify_gate_receipt(
                receipt,
                public_keys={self.key_id: self.signer_key.public_key()},
                current_scope=scope,
                snapshot=snapshot,
                profile=profile,
                evidence=attestation.evidence,
                verdict=verdict,
            )
            return a2a.GateProof(verdict, attestation), observed
        finally:
            gateway.revoke(scope, launcher=_LOCAL_LAUNCHER)

    def token_telemetry(self) -> dict[str, Any]:
        return {
            "token_telemetry": set(self._token_counts) == set(_GATE_ROLES),
            "tokens_observed": sum(self._token_counts.values()),
            "version_tuple_sha256": self.manifest.sha256,
        }


@dataclass(frozen=True)
class _RollbackJobs:
    active_id: str
    committed_id: str
    active: Callable[[], bool]
    uncollected: Callable[[], str | None]
    fence: Callable[[], str]
    collect: Callable[[], tuple[str, str] | None]
    reconcile_active: Callable[[], tuple[cas.AttemptReconciliation, str]]


def _inspect_rollback_checkout(
    git: matrix._Git, checkout: Path, base: str, fence: launcher.CgroupFenceReceipt,
) -> tuple[cas.LauncherCaptureObservation | None, str | None]:
    """Inspect the quiescent checkout while the allocator holds its fence."""
    launcher.validate_standalone_clone(checkout, git=git.executable, disabled_hooks=git.hooks)
    if git.read(checkout, "--no-optional-locks", "status", "--porcelain", "--untracked-files=all", "--ignored"):
        return None, None
    head = git.oid(checkout)
    if git.read(checkout, "rev-list", "--all", "--reflog", "--not", head):
        return None, None
    if head == base:
        return cas.LauncherCaptureObservation(fence.workspace.mount_id, 0, 0), None
    if git.run(checkout, "merge-base", "--is-ancestor", base, head).returncode == 0:
        return None, head
    return None, None


@contextmanager
def _rollback_jobs(
    root: Path, repo: Path, manifest: launcher.VersionTupleManifest,
    *, trusted_sha256: str, expected_workbay_commit: str, expected_workbay_version: str,
) -> Iterator[_RollbackJobs]:
    """Start two disposable launcher attempts and publish one through the production CAS."""
    root.mkdir()
    with matrix._assemble(
        root, "B", manifest, trusted_sha256=trusted_sha256,
        expected_workbay_commit=expected_workbay_commit, expected_workbay_version=expected_workbay_version,
    ) as assembly, ExitStack() as stack:
        git = assembly.git
        base = git.oid(repo)
        workspaces = [git.clone(repo, root / f"writer-{slot}") for slot in (0, 1)]
        coordinator = cas.LauncherAdmissionCoordinator(cas.A2AAttemptLedger(root / "attempts"))
        gateway = matrix._GatewayFixture(base, git.oid(repo, "HEAD^{tree}"), assembly.digest)
        key = Ed25519PrivateKey.generate()
        export_repo = root / "export.git"

        def begin(slot: int, label: str) -> tuple[cas.DispatchIntent, matrix._LiveWriter, matrix._GateAttempt]:
            intent = matrix._writer_intent(base, label)
            admission = gateway.admit(slot, label, role="writer", job_id=intent.job_id)
            writer = stack.enter_context(matrix._writer_slot(
                assembly, workspaces[slot], root / f"capture-{slot}", intent.job_id,
                matrix._RESULT_WRITER if slot == 0 else matrix._IDLE_WRITER, slot=slot,
            ))

            def start(_: cas.DispatchIntent, reservation: cas.AttemptReservation) -> None:
                if slot == 0:
                    matrix._start_result_writer(coordinator, reservation, writer)
                else:
                    coordinator.start_reserved(
                        reservation, a2a_task_id=f"a2a-task-{reservation.job_id}", allocator=writer.allocator,
                        lease=writer.lease, start_child=writer.start,
                    )

            coordinator.dispatch(intent, start)
            return intent, writer, admission

        committed, writer, admission = begin(0, "committed-uncollected")
        committed_fence = writer.fence(lambda: gateway.revoke(admission))
        commit = git.commit(workspaces[0], "qualification result")
        exported = matrix._publish_fixture_attempt(
            git, coordinator, export_repo, workspaces[0], commit, writer, committed_fence, key,
        )
        active, worker, active_admission = begin(1, "in-flight")

        def in_flight() -> bool:
            record = coordinator.ledger.read(active.job_id)
            held = worker.allocator.active_lease(worker.lease.uids.slot)
            return (
                held is not None and held.same_custody(worker.lease)
                and cas._reservation(active.job_id, record).consumed
                and "fence" not in record and "populated 1" in worker.group.events.splitlines()
            )

        def uncollected() -> str | None:
            record = coordinator.ledger.read(committed.job_id)
            if (
                record.get("export") == asdict(exported) and "quarantine" not in record
                and "reconciliation" not in record and git.oid(export_repo, exported.ref) == commit
            ):
                return commit
            return None

        def fence() -> str:
            receipt = worker.fence(lambda: gateway.revoke(active_admission))
            coordinator.record_fence(active.job_id, allocator=worker.allocator, fence=receipt, export_repo=export_repo)
            checkout = workspaces[1]
            absence, result_commit = worker.allocator.export(
                receipt.lease, receipt, lambda: _inspect_rollback_checkout(git, checkout, base, receipt),
            )
            if absence is not None:
                coordinator.record_capture_absence(
                    active.job_id, allocator=worker.allocator, fence=receipt, export_repo=export_repo,
                    inspect_fenced_checkout=lambda current: _inspect_rollback_checkout(git, checkout, base, current)[0],
                )
            elif result_commit is not None:
                worker.allocator.export(
                    receipt.lease, receipt,
                    lambda: git.read(export_repo, "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", str(checkout), result_commit),
                )
                coordinator.export_attempt(
                    active.job_id, allocator=worker.allocator, fence=receipt, export_repo=export_repo,
                    result_commit=result_commit, signing_key=key,
                )
            return receipt.receipt_sha256

        def reconcile(intent: cas.DispatchIntent) -> cas.AttemptReconciliation:
            grant = cas.LandingAuthorization(
                intent.repo, intent.grant, intent.generation, base, matrix._TARGET, ("data.txt",), "", "",
            )
            return coordinator.reconcile_lost_reply(
                intent.job_id, export_repo=export_repo, quarantine_root=root / "quarantine",
                export_key=key.public_key(), trusted_worktree=repo, authorization=lambda: grant,
            )

        def collect() -> tuple[str, str] | None:
            recovered = reconcile(committed)
            if recovered.state != "recovered" or recovered.verdict is None or not recovered.verdict.accepted:
                return None
            return recovered.verdict.result_commit, matrix._pin(recovered.verdict.proof_path)

        def reconcile_active() -> tuple[cas.AttemptReconciliation, str]:
            outcome = reconcile(active)
            return outcome, canary._sha256(coordinator.ledger.read(active.job_id))

        yield _RollbackJobs(active.job_id, committed.job_id, in_flight, uncollected, fence, collect, reconcile_active)


def _rehearse_rollback(
    root: Path, pin: a2a.A2APeerPin, plan: bench.BenchmarkPlan,
    manifest: launcher.VersionTupleManifest, detached_ssh: Callable[[Path, float], str],
    *, expected_workbay_commit: str, expected_workbay_version: str,
) -> bench.RollbackEvidence:
    """Flip only with a live writer and a durable uncollected result, then reconcile both."""
    policy = canary.CanaryCohortPolicy(
        enabled=True,
        backends=frozenset({DEFAULT_DISPATCH.backend}),
        models=frozenset({DEFAULT_DISPATCH.model}),
        lane_kinds=frozenset({DEFAULT_DISPATCH.lane_kind}),
        max_in_flight=bench.REHEARSAL_IN_FLIGHT_JOBS,
    )
    controller = canary.CanaryController(root / "ledger", policy)
    payload = canary.promotion_payload(
        policy,
        matrix_report={"version_tuple_sha256": pin.version_tuple_sha256},
        benchmark_report={},
        token_telemetry={},
        sign_off={},
    )
    # Only the disposable drill ledger gets this admission fixture.
    controller.ledger.record_promotion(
        {"payload": payload, "payload_sha256": canary._sha256(payload), "seal": None},
        now=time.time(),
    )
    hooks = root / "disabled-hooks"
    hooks.mkdir()
    git = matrix._Git(matrix._tool("git"), hooks)
    repo = root / "repo"
    git.init(repo)
    work = repo / "data.txt"
    work.write_text("staged rehearsal\n", encoding="utf-8")
    git.read(repo, "add", "data.txt")
    work.write_text("unstaged rehearsal\n", encoding="utf-8")
    for name in ("holds", "review_proofs"):
        canary._replace_private_json(
            root / f"{name}.json",
            {"rehearsal": name, "version_tuple_sha256": pin.version_tuple_sha256},
        )

    def preserved_data() -> dict[str, str]:
        return {
            "holds": (root / "holds.json").read_text(encoding="utf-8"),
            "review_proofs": (root / "review_proofs.json").read_text(encoding="utf-8"),
            "staged": git.read(repo, "diff", "--cached", "--binary").decode(),
            "unstaged": git.read(repo, "diff", "--binary").decode(),
            "refs": git.refs(repo),
        }

    original = preserved_data()
    decisions = [controller.route(DEFAULT_DISPATCH) for _ in range(bench.REHEARSAL_IN_FLIGHT_JOBS)]
    leases = tuple(decision.lease for decision in decisions if decision.lease is not None)
    expected_ids = {lease.lease_id for lease in leases}
    if len(expected_ids) != bench.REHEARSAL_IN_FLIGHT_JOBS:
        raise QualificationRefusal("rollback rehearsal could not admit both jobs")
    with _rollback_jobs(
        root / "work", repo, manifest, trusted_sha256=pin.version_tuple_sha256,
        expected_workbay_commit=expected_workbay_commit, expected_workbay_version=expected_workbay_version,
    ) as jobs:
        if jobs.active_id == jobs.committed_id or {lease.lease_id for lease in controller.ledger.live_leases()} != expected_ids:
            raise QualificationRefusal("rollback rehearsal has no live lease for each attempt")
        commit = jobs.uncollected()
        if commit is None or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit):
            raise QualificationRefusal("rollback flip requires a committed-uncollected result")
        if not jobs.active():
            raise QualificationRefusal("rollback flip requires an active in-flight writer")
        flip = time.monotonic()
        started = time.monotonic_ns()
        fence_budget = plan.budgets.drain_fence_ms / 1000
        receipt = controller.rollback_to_detached_ssh(
            "Phase 0 rollback rehearsal", lock_timeout_seconds=min(canary.ROLLBACK_LOCK_TIMEOUT_SECONDS, fence_budget),
        )
        if set(receipt.in_flight_lease_ids) != expected_ids or len(receipt.in_flight_lease_ids) != len(expected_ids):
            raise QualificationRefusal("rollback drain receipt differs from the flip boundary leases")
        fence_sha256 = jobs.fence()
        fenced_ms = _elapsed_ms(started)
        if not canary._SHA256.fullmatch(fence_sha256) or jobs.active() or fenced_ms > plan.budgets.drain_fence_ms:
            raise QualificationRefusal("rollback could not fence the active writer by the deadline")
        recovered = jobs.collect()
        if recovered is None or recovered[0] != commit or not canary._SHA256.fullmatch(recovered[1]):
            raise QualificationRefusal("rollback lost the committed result during reconciliation")
        active, active_sha256 = jobs.reconcile_active()
        if (
            active.reservation.job_id != jobs.active_id or not canary._SHA256.fullmatch(active_sha256)
            or not (
                (active.state, active.reason) == ("fresh_attempt", "launcher_capture_absence_verified")
                or (active.state == "recovered" and active.verdict is not None and active.verdict.accepted)
            )
        ):
            raise QualificationRefusal(f"rollback active writer did not reach terminal reconciliation: {active.reason}")
        drained_jobs = sum(controller.ledger.release_failed_lease_id(lease.lease_id) for lease in leases)
        drained = controller.drain_report()
        if (
            drained_jobs != bench.REHEARSAL_IN_FLIGHT_JOBS or not drained["drained"]
            or drained["drain_receipt"] != receipt.to_wire()
        ):
            raise QualificationRefusal("rollback did not settle both flip boundary leases")
        reconciled_ms = _elapsed_ms(started)

        def paused_route(_: a2a.CanarySlotLease) -> VerifiedCompletion:
            raise QualificationRefusal("rollback admitted a new A2A attempt")

        deadline = flip + plan.budgets.safe_admission_ms / 1000
        fallback = dispatch_via_canary_or_fallback(
            controller, DEFAULT_DISPATCH, execute_a2a=paused_route,
            execute_detached_ssh=lambda _: {"receipt_sha256": detached_ssh(root, deadline)},
        )
        if (
            fallback["route"] != a2a.DETACHED_SSH_ROUTE or fallback["reason"] != "canary_rolled_back"
            or not canary._SHA256.fullmatch(fallback["result"]["receipt_sha256"])
            or time.monotonic() >= deadline
        ):
            raise QualificationRefusal("rollback did not execute and collect detached SSH by the deadline")
    after = preserved_data()
    preserved = tuple(name for name in _PRESERVATION if original[name] and original[name] == after[name])
    safe_ms = _elapsed_ms(started)
    return bench.RollbackEvidence(
        fenced_ms,
        reconciled_ms,
        safe_ms,
        0, 0, 0,
        preserved,
        ("rollback rehearsal",),
        canary._sha256(
            {
                "version_tuple_sha256": pin.version_tuple_sha256,
                "drain": receipt.to_wire(),
                "preserved": preserved,
                "custody_before_sha256": canary._sha256(original),
                "custody_after_sha256": canary._sha256(after),
                "active_job": jobs.active_id,
                "fence_sha256": fence_sha256,
                "active_disposition": active.state,
                "active_reconciliation_sha256": active_sha256,
                "recovered_job": jobs.committed_id,
                "recovered_commit": commit,
                "recovery_proof_sha256": recovered[1],
                "fallback": fallback,
            }
        ),
        rollback_to_detached_ssh_ok=True,
        drained_in_flight_jobs=drained_jobs,
    )


def _private_ledger(path: Path) -> None:
    if path.absolute() != path.resolve():
        raise ValueError("canary ledger path must be canonical")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or (stat.S_IMODE(info.st_mode), info.st_uid) != (0o700, os.geteuid()):
        raise ValueError("canary ledger must be a canonical, caller-owned mode-0700 directory")


def _stage_evidence(
    root: Path, promotion_id: str, artifacts: Mapping[str, Mapping[str, Any]], *, ledger_root: Path,
) -> dict[str, str]:
    """Publish a complete, read-back-verified bundle before the admission mutation."""
    _private_ledger(root)
    canary._fsync_directory(root.parent)
    target = root / promotion_id
    if os.path.lexists(target):
        raise FileExistsError(target)
    with TemporaryDirectory(prefix=".evidence-", dir=root) as scratch:
        directory = Path(scratch)
        digests = {}
        for name, document in artifacts.items():
            canary._replace_private_json(directory / name, document)
            digests[name] = hashlib.sha256(canary._canonical(document) + b"\n").hexdigest()
        manifest = {
            "schema_version": 1, "promotion_id": promotion_id, "artifacts": digests,
            "ledger_sha256": canary._sha256(str(ledger_root)),
        }
        canary._replace_private_json(directory / "manifest.json", manifest)
        manifest_sha256 = hashlib.sha256(canary._canonical(manifest) + b"\n").hexdigest()
        for name, expected in {**digests, "manifest.json": manifest_sha256}.items():
            opened = canary._read_private(directory / name, "qualification_evidence_unverified")
            if opened is None or hashlib.sha256(opened[0]).hexdigest() != expected:
                raise QualificationRefusal("qualification evidence readback differs from its manifest")
        os.rename(directory, target)
        canary._fsync_directory(root)
    return {"manifest_path": str(target / "manifest.json"), "manifest_sha256": manifest_sha256}


def reclaim_staged_evidence(
    root: Path, *, ledger_root: Path, keep_promotion_ids: Collection[str], max_retained: int = _STAGED_EVIDENCE_RETENTION,
) -> tuple[str, ...]:
    """Keep the newest inactive bundles. Call with staging and promotion locks held.

    A protected bundle carries custody-hold.json, an explicit keep ID, or a
    promotion ID held by a live lease. A bundle from another ledger or with
    uncertain ownership stays in custody.
    """
    if type(max_retained) is not int or max_retained < 0:
        raise ValueError("staged evidence retention must be a non-negative integer")
    ledger = canary.CanaryAdmissionLedger(ledger_root)
    protected = set(keep_promotion_ids)
    protected.update(
        lease["promotion"]["promotion_id"] for lease in ledger._leases() if "promotion" in lease and ledger._live(lease)
    )
    candidates = []
    ledger_sha256 = canary._sha256(str(ledger_root))
    dedicated_root = root.absolute() == ledger_root / "evidence"
    for bundle in root.iterdir():
        if not canary._LEASE_ID.fullmatch(bundle.name) or bundle.name in protected:
            continue
        info = bundle.lstat()
        if not stat.S_ISDIR(info.st_mode) or (stat.S_IMODE(info.st_mode), info.st_uid) != (0o700, os.geteuid()):
            continue
        if os.path.lexists(bundle / _EVIDENCE_HOLD_FILE):
            continue
        try:
            manifest, _ = canary._read_private_json(bundle / "manifest.json", "qualification_evidence_unverified")
        except a2a.A2ARouteRefusal:
            continue
        if manifest is None or manifest.get("promotion_id") != bundle.name:
            continue
        owner = manifest.get("ledger_sha256")
        if owner != ledger_sha256 and (owner is not None or not dedicated_root):
            continue
        artifacts = manifest.get("artifacts")
        if not isinstance(artifacts, dict) or set(artifacts) | {"manifest.json"} != {path.name for path in bundle.iterdir()}:
            continue
        candidates.append((info.st_mtime_ns, bundle.name, info, bundle))
    removed = []
    for _, promotion_id, info, bundle in sorted(candidates, reverse=True)[max_retained:]:
        if os.path.samestat(info, bundle.lstat()) and not os.path.lexists(bundle / _EVIDENCE_HOLD_FILE):
            shutil.rmtree(bundle)
            removed.append(promotion_id)
    if removed:
        canary._fsync_directory(root)
    return tuple(removed)


def rollback_qualification_promotion(
    ledger: canary.CanaryAdmissionLedger, promotion: canary.PromotionIdentity, reason: str,
) -> None:
    """Close only this attempt's authoritative promotion, including a rename that reported failure."""
    ledger.close_admission(reason, now=time.time(), expected_promotion=promotion)


def run_phase0_to_p1_cutover(
    driver: VariantBLiveDriver,
    *,
    ledger_dir: Path,
    policy: canary.CanaryCohortPolicy,
    budgets: bench.BenchmarkBudgets,
    release_owner: str,
    canary_owner: str,
    rollback_trigger: str,
    drain_deadline_seconds: int = 900,
    runs: int = 30,
    drill_id: str | None = None,
    evidence_root: Path | None = None,
    promotion_id: str | None = None,
) -> dict[str, Any]:
    """Seal and stage evidence before conditionally opening canary admission."""
    _private_ledger(ledger_dir)
    controller = canary.CanaryController(ledger_dir, policy)
    preflight = controller.drain_report()
    if preflight["rolled_back"]:
        return _qualification_refused("canary_rolled_back")
    promotion_id = uuid4().hex if promotion_id is None else promotion_id
    if not canary._LEASE_ID.fullmatch(promotion_id):
        raise ValueError("invalid qualification promotion ID")
    matrix_report = driver.matrix_report
    sign_off = {
        "release_owner": release_owner,
        "canary_owner": canary_owner,
        "rollback_trigger": rollback_trigger,
        "drain_deadline_seconds": drain_deadline_seconds,
    }
    plan = bench.BenchmarkPlan(
        release_owner=release_owner,
        workload_sha256=canary._sha256(
            {
                "fixed_turn_sha256": _TURN.sha256,
                "matrix_report_sha256": canary._sha256(matrix_report),
                "client_id": driver.client_id,
                "server_id": driver.server_id,
                "gates": {
                    role: {"snapshot": asdict(gate.snapshot), "inputs_sha256": canary._sha256(dict(gate.inputs))}
                    for role, gate in driver._gate_requests.items()
                },
            }
        ),
        a2a_protocol_version=a2a.A2A_PROTOCOL_VERSION,
        budgets=budgets,
        variant_a_sha256=None,
        variant_b_sha256=driver.manifest.sha256,
        runs=runs,
        variant_a_waived=True,
        variant_a_waiver_ref="ADR-010#decision-d3",
    )
    try:
        driver._pin(plan)
        benchmark = bench.run_benchmark(
            plan,
            variant_b=bench.VariantDriver(
                plan.variant_b_sha256, plan.a2a_protocol_version, driver.client_id, driver.server_id, driver,
            ),
        )
    except (QualificationRefusal, OSError, subprocess.SubprocessError, a2a.A2ATransportError) as exc:
        return _qualification_refused(str(exc) or type(exc).__name__)
    drill = canary.verify_rollback_drill(
        ledger_dir, drill_id=uuid4().hex if drill_id is None else drill_id, scratch_parent=driver.scratch_root
    )
    drill_report = drill.to_wire() | {"version_tuple_sha256": plan.variant_b_sha256}
    benchmark["rollback_drill_sha256"] = canary._sha256(drill_report)
    benchmark["live_gate_evidence"] = {
        role: {"artifact": "gate_receipts.json", "proof_sha256": canary._sha256(proof)}
        for role, proof in driver.gate_proofs.items()
    }
    parts = {
        "matrix_report": matrix_report,
        "benchmark_report": benchmark,
        "token_telemetry": driver.token_telemetry(),
        "sign_off": sign_off,
    }
    payload = canary.promotion_payload(policy, **parts)
    seal = {}
    if drill.passed and benchmark["recommendation"] == "B":
        seal = canary.seal_promotion(payload, key_id=driver.key_id, private_key=driver.signer_key)
    evidence = canary.CanaryPromotionEvidence(**parts, seal=seal)
    public_key = driver.signer_key.public_key()
    keys = {driver.key_id: public_key}
    check = canary.check_promotion(policy, evidence, public_keys=keys)
    failures = list(check.failures)
    if not drill.passed:
        failures.append("rollback_drill_failed")
    receipt = {**check.to_wire(), "seal": seal, "token_telemetry": parts["token_telemetry"], "promotion_id": promotion_id}
    public_keys = {driver.key_id: base64.urlsafe_b64encode(public_key.public_bytes_raw()).decode().rstrip("=")}
    evidence_ref = None
    promotion = None
    if not failures:
        promotion = canary.PromotionIdentity(
            promotion_id, payload["version_tuple_sha256"], payload["cohort_sha256"], preflight["next_promotion_generation"],
            publication_nonce=uuid4().hex,
        )
        receipt["promotion_generation"] = promotion.promotion_generation
        root = evidence_root if evidence_root is not None else ledger_dir / "evidence"
        if root.absolute() == controller.ledger.root:
            raise QualificationRefusal("staged evidence and admission require separate lock directories")
        _private_ledger(root)
        with canary.CanaryAdmissionLedger(root).locked():
            evidence_ref = _stage_evidence(root, promotion_id, {
                "matrix_report.json": matrix_report,
                "benchmark_report.json": benchmark,
                "rollback_drill.json": drill_report,
                "trusted_keys.json": public_keys,
                "cohort_policy.json": policy.to_mapping(),
                "promotion_receipt.json": receipt,
                "gate_receipts.json": driver.gate_proofs,
            }, ledger_root=controller.ledger.root)
            may_have_published = True
            try:
                try:
                    controller.promote(
                        evidence, public_keys=keys, expected_generation=preflight["generation"],
                        expected_promotion_generation=promotion.promotion_generation,
                        refuse_if_rolled_back=True, promotion_id=promotion_id, evidence_bundle=evidence_ref,
                        publication_nonce=promotion.publication_nonce,
                    )
                except a2a.A2ARouteRefusal as refusal:
                    # A canary_rolled_back refusal after rename is already fenced by the kill-switch.
                    may_have_published = refusal.reason not in {
                        "promotion_precondition_failed", "canary_rolled_back", "canary_toggle_unverified",
                    }
                    if may_have_published:
                        rollback_qualification_promotion(controller.ledger, promotion, "qualification promotion failed")
                    failures.append(refusal.reason)
                except canary.CanaryPromotionRefused as refusal:
                    may_have_published = False
                    failures.extend(refusal.failures)
                with controller.ledger.locked():
                    toggle, _ = controller.ledger._toggle()
                    protected = {promotion_id}
                    if toggle is not None and toggle["promotion"] is not None:
                        protected.add(canary._promotion_identity(toggle).promotion_id)
                    reclaim_staged_evidence(root, ledger_root=controller.ledger.root, keep_promotion_ids=protected)
            except BaseException:
                if may_have_published:
                    rollback_qualification_promotion(controller.ledger, promotion, "qualification promotion interrupted")
                raise
    promoted = not failures
    return json.loads(
        canary._canonical(
            {
                "ok": promoted,
                "matrix_report_sha256": payload["matrix_report_sha256"],
                "benchmark_report": benchmark,
                "rollback_drill": drill_report,
                "promotion_check": check.to_wire() | {"passed": promoted, "failures": failures},
                "promotion_receipt": receipt if promoted else None,
                "promotion_identity": asdict(promotion) if promoted else None,
                "evidence_bundle": evidence_ref,
                "trusted_public_keys": public_keys,
                "cohort_policy": policy.to_mapping(),
                "token_telemetry": parts["token_telemetry"],
            }
        )
    )


def _qualification_refused(reason: str) -> dict[str, Any]:
    return {"ok": False, "promotion_check": {"passed": False, "failures": [reason]}, "promotion_receipt": None}


def dispatch_via_canary_or_fallback(
    controller: canary.CanaryController,
    dispatch: canary.CanaryDispatch,
    *,
    execute_a2a: Callable[[a2a.CanarySlotLease], VerifiedCompletion],
    execute_detached_ssh: Callable[[str], Mapping[str, Any]],
    owner_pid: int | None = None,
    expected_promotion: canary.PromotionIdentity | None = None,
) -> dict[str, Any]:
    """Dispatch once and hold the slot through any uncertain remote outcome."""
    decision = controller.route(dispatch, owner_pid=owner_pid)
    lease = decision.lease
    if lease is None:
        result = dict(execute_detached_ssh(decision.reason))
    else:
        ledger = controller.ledger
        try:
            promotion = ledger.mark_lease_uncertain(lease, expected_promotion=expected_promotion)
        except a2a.A2ARouteRefusal:
            ledger.release_failed_lease_id(lease.lease_id, backend=lease.backend)
            raise
        try:
            completion = execute_a2a(lease)
        except ConfirmedDispatchFailure:
            ledger.release_failed_lease_id(lease.lease_id, backend=lease.backend)
            raise
        if not isinstance(completion, VerifiedCompletion):
            raise a2a.A2ATransportError("canary execution returned no verified terminal handoff")
        if completion.version_tuple_sha256 != promotion.version_tuple_sha256:
            raise a2a.A2ATransportError("canary execution returned a different tuple")
        released = ledger.release_completed_lease_id(
            lease.lease_id, backend=lease.backend, terminal_task=completion.terminal, expected_promotion=promotion,
        )
        if not released:
            raise a2a.A2ATransportError("canary terminal lease could not be reconciled")
        result = completion.result
    return {"route": decision.route, "reason": decision.reason, "result": result}


def run_bounded_canary_soak(
    controller: canary.CanaryController,
    *,
    endpoint: str | None = None,
    pin: a2a.A2APeerPin,
    bearer_factory: BearerFactory | None = None,
    runs: int = 5,
    dispatch: canary.CanaryDispatch = DEFAULT_DISPATCH,
    expected_promotion: canary.PromotionIdentity | None = None,
) -> dict[str, Any]:
    """Credit only scoped turns on the explicit, tuple-bound deployed service."""
    if type(runs) is not int or runs < 5:
        raise ValueError("canary soak requires at least five runs")
    turns = []
    failures = []
    promotion = None

    def execute(lease: a2a.CanarySlotLease) -> VerifiedCompletion:
        assert endpoint is not None and bearer_factory is not None and promotion is not None
        deadline = time.monotonic() + 5
        try:
            client = a2a.A2AClient(endpoint, pin=pin, timeout=5)
            # The admission helper prepares the per-attempt deployed listener.
            admission = bearer_factory(lease, promotion, deadline)
            _discover_execution_peer(client, deadline)
            if admission.scope.expires_at <= time.time():
                raise QualificationRefusal("soak requires a fresh scoped writer attempt")
            controller.ledger.bind_lease_attempt(lease, admission.scope)
        except (a2a.A2ATransportError, OSError, ValueError, TimeoutError) as exc:
            raise ConfirmedDispatchFailure("deployed_soak_admission_unavailable") from exc
        return _verified_turn(client, admission.scope, admission.bearer, admission.turn, deadline)

    if not endpoint or bearer_factory is None:
        failures.append("deployed_soak_endpoint_and_bearer_required")
    else:
        try:
            promotion = controller.ledger.admitted_promotion()
            if promotion.version_tuple_sha256 != pin.version_tuple_sha256 or (
                expected_promotion is not None and promotion != expected_promotion
            ):
                failures.append("canary_promotion_changed")
        except a2a.A2ARouteRefusal as exc:
            failures.append(exc.reason)
    for _ in range(runs if not failures else 0):
        try:
            turn = dispatch_via_canary_or_fallback(
                controller,
                dispatch,
                execute_a2a=execute,
                execute_detached_ssh=lambda reason: {"refusal": reason},
                expected_promotion=promotion,
            )
        except ConfirmedDispatchFailure as exc:
            failures.append(str(exc))
            break
        except a2a.A2ARouteRefusal as exc:
            failures.append(exc.reason)
            break
        except (a2a.A2ATransportError, ValueError, OSError) as exc:
            failures.append(f"soak_turn_failed:{type(exc).__name__}")
            break
        turns.append(turn)
        if turn["route"] != a2a.A2A_REMOTE_ROUTE:
            failures.append(turn["reason"])
            break
    verdict = canary.evaluate_phase2_graduation(
        controller.ledger.root,
        min_completed_runs=runs,
        ledger=controller.ledger,
        expected_promotion=expected_promotion if expected_promotion is not None else promotion,
        expected_version_tuple_sha256=pin.version_tuple_sha256,
    ).to_wire()
    if failures:
        verdict.update(eligible=False, reasons=list(dict.fromkeys([*verdict["reasons"], *failures])))
    return {"version_tuple_sha256": pin.version_tuple_sha256, "runs": turns, "graduation_verdict": verdict}
