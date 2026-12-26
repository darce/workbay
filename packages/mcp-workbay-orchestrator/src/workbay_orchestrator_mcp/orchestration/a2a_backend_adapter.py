"""WorkBay Phase 0 A2A JSON-RPC transport over local HTTP.

The launcher supplies the attempt, listener identity, durable task operations,
and admission pins. Attempt state and Git custody live with the launcher and
the coordinator. The HTTP service holds no task database.

Phase 1 (Decision #54685) adds a typed task envelope, the AGY ToS guard and a
bounded canary cohort. Every refusal or degradation keeps the detached SSH
transport. Canary admission reserves its slot atomically through a
CanarySlotLedger, never on a caller-supplied in-flight count (w1-a2a Gate R2
NB5). a2a_p1_canary_deploy.CanaryAdmissionLedger implements that port.

Canon v0.27.1 [REF-15] Ports & adapters (Modern Software Engineering, ch. 12).
"""

from __future__ import annotations

import base64
import errno
import fcntl
import grp
import hashlib
import hmac
import http.client
import json
import math
import os
import pwd
import re
import socket
import stat
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from functools import partial
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, BinaryIO, Protocol, cast
from urllib.parse import quote, unquote, urlsplit
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from . import a2a_phase0_launcher as _launcher_module
from .a2a_egress_gateway import (
    AttemptScope,
    CallEvidence,
    EgressGateway,
    GateAttestationReceipt,
    GateSnapshot,
    GatewayRefusal,
    RouteProfile,
    SignedGateAttestation,
    SocketIdentity,
    SocketPeer,
    verify_gate_receipt,
)
from .a2a_phase0_launcher import (
    GATEWAY_UID,
    LAUNCHER_UID,
    SLOT_COUNT,
    CgroupFenceReceipt,
    CgroupObservation,
    MountObservation,
    Phase0Refusal,
    SlotAllocator,
    SlotLease,
    VersionTupleManifest,
    _prepare_state_file,
    _require_protected,
    build_bwrap_argv,
    verify_version_tuple,
)
from .backend_adapter import BackendAdapter, BackendResult

if TYPE_CHECKING:
    from .a2a_phase0_runtime import SandboxRunner

A2A_PROTOCOL_VERSION = "0.3.0"
_VERSION_HEADER = "X-WorkBay-A2A-Protocol-Version"
_CARD_PATH = "/.well-known/agent.json"
_RPC_PATH = "/a2a"
_EXTENSION_URI = "urn:workbay:a2a:phase0"
_MAX_BODY = 4 * 1024 * 1024
_SHA256 = re.compile(r"[0-9a-f]{64}")
_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_BEARER = re.compile(r"[A-Za-z0-9_-]{43}")
_ACTIVE = frozenset({"submitted", "working"})
_TERMINAL = frozenset({"completed", "canceled", "failed", "rejected"})
_GATE_ROLES = frozenset({"astra-reviewer", "lint"})
_RESULT_FIELDS = frozenset(
    {"handoff_action", "summary", "details", "tests_run", "blockers", "changed_files", "merge_ready"}
)
# A conservative subset of git check-ref-format for bare branch names.
_BRANCH_COMPONENT = re.compile(r"[A-Za-z0-9_][A-Za-z0-9._-]*")
_BACKEND_NAME = re.compile(r"[a-z0-9][a-z0-9._-]{0,63}")
_MAX_BRIEF_CHARS = 32_000
_MAX_OWNED_PATHS = 128
_MAX_PATH_CHARS = 1024

AGY_REMOTE_BACKEND = "agy-remote"
A2A_REMOTE_ROUTE = "a2a-remote"
DETACHED_SSH_ROUTE = "detached-ssh"
A2A_EGRESS_GATEWAY_TRANSPORT = "a2a_egress_gateway"
OFFICIAL_BINARY_TRANSPORT = "official_binary"
API_KEY_CREDENTIAL = "api_key"
OAUTH_SUBSCRIPTION_CREDENTIAL = "oauth_subscription"


class A2ATransportError(RuntimeError):
    """The selected peer or reply cannot be verified."""


class A2ARPCError(A2ATransportError):
    def __init__(self, code: int) -> None:
        self.code = code
        super().__init__(f"A2A operation refused (JSON-RPC {code})")


class A2AAuthorizationExpired(GatewayRefusal):
    """The attempt deadline elapsed before the authorized operation began."""


class A2ARouteRefusal(Phase0Refusal):
    """A fail-closed routing refusal whose reason names the violated rule."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def _encode(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _decode(body: bytes) -> object:
    def finite_number(text: str) -> float:
        number = float(text)
        if not math.isfinite(number):
            raise ValueError("invalid JSON number")
        return number

    return json.loads(
        body.decode("utf-8"), object_pairs_hook=_unique_fields, parse_constant=finite_number, parse_float=finite_number
    )


def _object(value: object) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    return value


def _task_id(value: object) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ValueError("invalid A2A task ID")
    return value


@dataclass(frozen=True, slots=True)
class A2APeerPin:
    server_id: str
    version_tuple_sha256: str
    a2a_protocol_version: str = A2A_PROTOCOL_VERSION

    def __post_init__(self) -> None:
        if (
            not _ID.fullmatch(self.server_id)
            or not _SHA256.fullmatch(self.version_tuple_sha256)
            or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", self.a2a_protocol_version)
        ):
            raise ValueError("invalid A2A peer pin")


@dataclass(frozen=True, slots=True)
class TurnInput:
    prompt: str
    schema: dict[str, Any]

    @property
    def sha256(self) -> str:
        """Digest to bind to the coordinator's durable intent before delivery."""
        return hashlib.sha256(_encode(asdict(self))).hexdigest()


@dataclass(frozen=True, slots=True)
class GateProof:
    verdict: bytes
    attestation: SignedGateAttestation

    def to_wire(self) -> dict[str, Any]:
        return {
            "verdict": base64.b64encode(self.verdict).decode("ascii"),
            "receipt": self.attestation.receipt.to_wire(),
            "calls": [asdict(call) for call in self.attestation.evidence],
        }

    @classmethod
    def from_wire(cls, data: dict[str, Any]) -> GateProof:
        calls = []
        for entry in data["calls"]:
            fields = dict(_object(entry))
            fields["scope"] = AttemptScope(**_object(fields["scope"]))
            calls.append(CallEvidence(**fields))
        receipt = GateAttestationReceipt.from_json(_encode(_object(data["receipt"])))
        verdict = base64.b64decode(data["verdict"], validate=True)
        return cls(verdict, SignedGateAttestation(receipt, tuple(calls)))


@dataclass(frozen=True, slots=True)
class A2ATask:
    scope: AttemptScope
    id: str
    state: str
    result: dict[str, Any] | None = None
    gate: GateProof | None = None

    def __post_init__(self) -> None:
        _task_id(self.id)
        if self.state not in _ACTIVE | _TERMINAL:
            raise ValueError("unsupported Phase 0 task state")
        if self.gate is not None and (self.state != "completed" or self.scope.role not in _GATE_ROLES):
            raise ValueError("gate proof is outside a completed gate task")

    def to_wire(self) -> dict[str, Any]:
        task: dict[str, Any] = {
            "kind": "task",
            "id": self.id,
            "contextId": self.scope.lane_id,
            "status": {"state": self.state},
            "metadata": {_EXTENSION_URI: asdict(self.scope)},
        }
        artifacts = []
        if self.result is not None:
            artifacts.append({"artifactId": "workbay.handoff", "parts": [{"kind": "data", "data": self.result}]})
        if self.gate is not None:
            artifacts.append({"artifactId": "workbay.gate", "parts": [{"kind": "data", "data": self.gate.to_wire()}]})
        if artifacts:
            task["artifacts"] = artifacts
        return task

    @classmethod
    def from_wire(cls, data: object, scope: AttemptScope, expected_id: str | None) -> A2ATask:
        task = _object(data)
        task_id = _task_id(task.get("id"))
        binding = AttemptScope(**_object(_object(task["metadata"])[_EXTENSION_URI]))
        if (
            task.get("kind") != "task"
            or task.get("contextId") != scope.lane_id
            or binding != scope
            or expected_id not in (None, task_id)
        ):
            raise ValueError("A2A task binding mismatch")
        artifacts = {}
        for item in task.get("artifacts", ()):
            artifact = _object(item)
            name = artifact["artifactId"]
            (part,) = artifact["parts"]
            if name in artifacts or _object(part).get("kind") != "data":
                raise ValueError("invalid A2A task artifact")
            artifacts[name] = _object(part["data"])
        gate = GateProof.from_wire(artifacts["workbay.gate"]) if "workbay.gate" in artifacts else None
        return cls(scope, task_id, task["status"]["state"], artifacts.get("workbay.handoff"), gate)


def _branch_name(value: object, field: str) -> str:
    if not isinstance(value, str) or not value:
        # Never substitute "main" for a missing branch.
        raise ValueError(f"A2A task envelope requires an explicit {field}")
    components = value.split("/")
    if (
        len(value) > 255
        or value.startswith("refs/")
        or value == "HEAD"
        or any(not _BRANCH_COMPONENT.fullmatch(part) or part.endswith((".", ".lock")) for part in components)
        or ".." in value
    ):
        raise ValueError(f"invalid A2A task envelope {field}: expected a bare branch name")
    return value


def _owned_paths(values: object) -> tuple[str, ...]:
    if isinstance(values, str) or not isinstance(values, (tuple, list)) or not 0 < len(values) <= _MAX_OWNED_PATHS:
        raise ValueError(f"A2A task envelope requires 1 to {_MAX_OWNED_PATHS} owned paths")
    paths = set()
    for value in values:
        if (
            not isinstance(value, str)
            or not value
            or len(value) > _MAX_PATH_CHARS
            or any(ord(character) < 0x20 or character in "\\\x7f" for character in value)
        ):
            raise ValueError("invalid A2A task envelope owned path")
        path = PurePosixPath(value)
        if (
            path.is_absolute()
            or path.as_posix() != value
            or any(part in (".", "..") or part.casefold() == ".git" for part in path.parts)
            or value in paths
        ):
            raise ValueError(f"A2A task envelope owned path must be a unique repo-relative path: {value!r}")
        paths.add(value)
    return tuple(sorted(paths))


def _json_container(text: str) -> bool:
    # json.loads refuses the leading BOM that utf-8-sig readers strip, so look past it.
    text = text.lstrip().removeprefix("\ufeff").lstrip()
    if not text.startswith(("{", "[")):
        return False
    try:
        return isinstance(json.loads(text), (dict, list))
    except (ValueError, RecursionError):
        return False


@dataclass(frozen=True, slots=True)
class A2ABriefArtifact:
    """One lane brief, delivered whole so the peer never pages an MCP list envelope."""

    brief_id: str
    body: str

    def __post_init__(self) -> None:
        if not isinstance(self.brief_id, str) or not _ID.fullmatch(self.brief_id):
            raise ValueError("invalid A2A brief artifact id")
        if not isinstance(self.body, str) or not self.body.strip() or len(self.body) > _MAX_BRIEF_CHARS:
            raise ValueError(f"A2A brief artifact body must be nonempty and at most {_MAX_BRIEF_CHARS} characters")
        try:
            self.body.encode("utf-8")
        except UnicodeError as exc:
            raise ValueError("A2A brief artifact body must be valid UTF-8 text") from exc
        if "\x00" in self.body or _json_container(self.body):
            raise ValueError("A2A brief artifact must be one brief body, not an MCP list envelope")

    @property
    def sha256(self) -> str:
        return hashlib.sha256(self.body.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class A2ATaskEnvelope:
    """Typed Phase 1 dispatch input for one lane (Decision #54685).

    integration_branch is explicit. It may be main or a parent feature branch,
    and the envelope never defaults it. A lane cannot integrate into its own
    subject branch. Owned paths are unique repo-relative paths, stored sorted
    so the digest is canonical.
    """

    task_ref: str
    lane_id: str
    subject_branch: str
    integration_branch: str
    owned_paths: tuple[str, ...]
    brief_artifact: A2ABriefArtifact

    def __post_init__(self) -> None:
        for field_name in ("task_ref", "lane_id"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not _ID.fullmatch(value):
                raise ValueError(f"invalid A2A task envelope {field_name}")
        subject = _branch_name(self.subject_branch, "subject_branch")
        if _branch_name(self.integration_branch, "integration_branch") == subject:
            raise ValueError("A2A task envelope refuses a self-integrating lane (integration_branch == subject_branch)")
        object.__setattr__(self, "owned_paths", _owned_paths(self.owned_paths))
        if not isinstance(self.brief_artifact, A2ABriefArtifact):
            raise ValueError("A2A task envelope requires a typed brief artifact")

    @property
    def sha256(self) -> str:
        return hashlib.sha256(_encode(self.to_wire())).hexdigest()

    def to_wire(self) -> dict[str, Any]:
        return {
            "task_ref": self.task_ref,
            "lane_id": self.lane_id,
            "subject_branch": self.subject_branch,
            "integration_branch": self.integration_branch,
            "owned_paths": list(self.owned_paths),
            "brief_artifact": {
                "brief_id": self.brief_artifact.brief_id,
                "body": self.brief_artifact.body,
                "sha256": self.brief_artifact.sha256,
            },
        }

    @classmethod
    def from_wire(cls, data: object) -> A2ATaskEnvelope:
        envelope = _object(data)
        if set(envelope) != {
            "task_ref",
            "lane_id",
            "subject_branch",
            "integration_branch",
            "owned_paths",
            "brief_artifact",
        }:
            raise ValueError("unexpected A2A task envelope fields")
        brief = _object(envelope["brief_artifact"])
        if set(brief) != {"brief_id", "body", "sha256"}:
            raise ValueError("unexpected A2A brief artifact fields")
        artifact = A2ABriefArtifact(brief["brief_id"], brief["body"])
        if brief["sha256"] != artifact.sha256:
            raise ValueError("A2A brief artifact digest mismatch")
        if not isinstance(envelope["owned_paths"], list):
            raise ValueError("A2A task envelope owned paths must be a list")
        return cls(
            envelope["task_ref"],
            envelope["lane_id"],
            envelope["subject_branch"],
            envelope["integration_branch"],
            tuple(envelope["owned_paths"]),
            artifact,
        )


@dataclass(frozen=True, slots=True)
class EgressCredentialRoute:
    """How a backend's provider credential would leave the execution host."""

    backend: str
    credential: str
    transport: str
    binary_sha256: str | None = None
    pinned_binary_sha256: str | None = None


def check_egress_credential_route(route: EgressCredentialRoute) -> EgressCredentialRoute:
    """Enforce ADR-010's provider credential boundary before routing.

    The gateway serves API-key-backed provider endpoints. Official binaries
    use OAuth subscriptions. Antigravity always requires a matching binary
    pin, and every official binary requires one for canary admission. Canon v0.31.1
    [SECD-01] State the protection model first (Security Engineering, ch. 1).
    """
    if (
        not isinstance(route.backend, str)
        or not _BACKEND_NAME.fullmatch(route.backend)
        or not isinstance(route.transport, str)
        or route.transport not in {A2A_EGRESS_GATEWAY_TRANSPORT, OFFICIAL_BINARY_TRANSPORT}
    ):
        raise A2ARouteRefusal("egress_route_invalid")
    if route.transport == A2A_EGRESS_GATEWAY_TRANSPORT:
        if not isinstance(route.credential, str) or route.credential not in {
            API_KEY_CREDENTIAL,
            OAUTH_SUBSCRIPTION_CREDENTIAL,
        }:
            raise A2ARouteRefusal("egress_route_invalid")
        if route.backend == AGY_REMOTE_BACKEND:
            raise A2ARouteRefusal("agy_oauth_egress_gateway_forbidden")
        if route.credential != API_KEY_CREDENTIAL:
            raise A2ARouteRefusal("oauth_egress_gateway_forbidden")
        return route

    if not isinstance(route.credential, str) or route.credential != OAUTH_SUBSCRIPTION_CREDENTIAL:
        raise A2ARouteRefusal("official_binary_requires_oauth_subscription")
    observed, pinned = route.binary_sha256, route.pinned_binary_sha256
    if route.backend == AGY_REMOTE_BACKEND or observed is not None or pinned is not None:
        if (
            not isinstance(observed, str)
            or not isinstance(pinned, str)
            or not _SHA256.fullmatch(observed)
            or not _SHA256.fullmatch(pinned)
            or observed != pinned
        ):
            reason = "agy_binary_not_official" if route.backend == AGY_REMOTE_BACKEND else "official_binary_not_pinned"
            raise A2ARouteRefusal(reason)
    return route


@dataclass(frozen=True, slots=True)
class A2ACanaryPolicy:
    """The bounded Phase 1 cohort. Every other dispatch keeps detached SSH."""

    canary_allowed_backends: frozenset[str]
    canary_max_concurrency: int
    execution_transport: str = A2A_EGRESS_GATEWAY_TRANSPORT

    def __post_init__(self) -> None:
        backends = self.canary_allowed_backends
        if not isinstance(backends, (frozenset, set, tuple, list)) or not backends:
            raise ValueError("A2A canary requires a nonempty backend cohort")
        cohort = frozenset(backends)
        if any(not isinstance(backend, str) or not _BACKEND_NAME.fullmatch(backend) for backend in cohort):
            raise ValueError("invalid A2A canary backend")
        if self.execution_transport not in (A2A_EGRESS_GATEWAY_TRANSPORT, OFFICIAL_BINARY_TRANSPORT):
            raise ValueError("invalid A2A canary execution transport")
        if self.execution_transport == A2A_EGRESS_GATEWAY_TRANSPORT and AGY_REMOTE_BACKEND in cohort:
            raise A2ARouteRefusal("agy_oauth_egress_gateway_forbidden")
        if type(self.canary_max_concurrency) is not int or not 0 < self.canary_max_concurrency <= SLOT_COUNT:
            raise ValueError(f"A2A canary concurrency must be between 1 and {SLOT_COUNT} slots")
        object.__setattr__(self, "canary_allowed_backends", cohort)


@dataclass(frozen=True, slots=True)
class CanarySlotLease:
    """One reserved in-flight canary slot. Release it when the dispatch reaches a terminal result."""

    lease_id: str
    backend: str
    pid: int
    expires_at: float


class CanarySlotLedger(Protocol):
    """Atomic check-and-reserve over the canary's in-flight slots (w1-a2a Gate R2 NB5).

    reserve counts the live leases and records a new one inside one critical
    section, so racing callers can never exceed max_in_flight. It raises
    A2ARouteRefusal naming the reason when it admits nothing. Canon v0.31.1
    [CON-11] Atomicity violation (check-then-act).
    """

    def reserve(self, backend: str, *, max_in_flight: int) -> CanarySlotLease: ...

    def release(self, lease: CanarySlotLease) -> bool: ...


@dataclass(frozen=True, slots=True)
class A2ACanaryDecision:
    backend: str
    route: str
    reason: str
    lease: CanarySlotLease | None = None

    def __post_init__(self) -> None:
        if (self.route == A2A_REMOTE_ROUTE) != (self.lease is not None):
            raise ValueError("an a2a-remote canary decision holds exactly one reserved slot")

    @property
    def uses_a2a(self) -> bool:
        return self.route == A2A_REMOTE_ROUTE


def canary_policy_refusal(
    policy: A2ACanaryPolicy,
    *,
    backend: str,
    credential: str,
    degraded: bool,
    binary_sha256: str | None = None,
    pinned_binary_sha256: str | None = None,
) -> str | None:
    """Name the first static cohort rule a dispatch breaks, or None. Reserves nothing."""
    if degraded is not False:
        return "a2a_degraded"
    try:
        check_egress_credential_route(
            EgressCredentialRoute(backend, credential, policy.execution_transport, binary_sha256, pinned_binary_sha256)
        )
    except A2ARouteRefusal as refusal:
        return refusal.reason
    # Standalone route validation allows non-AGY callers to omit both pins.
    if (
        policy.execution_transport == OFFICIAL_BINARY_TRANSPORT
        and binary_sha256 is None
        and pinned_binary_sha256 is None
    ):
        return "official_binary_not_pinned"
    if backend not in policy.canary_allowed_backends:
        return "backend_outside_canary_cohort"
    return None


def select_canary_route(
    policy: A2ACanaryPolicy,
    *,
    backend: str,
    credential: str,
    slots: CanarySlotLedger,
    degraded: bool = False,
    binary_sha256: str | None = None,
    pinned_binary_sha256: str | None = None,
) -> A2ACanaryDecision:
    """Admit a dispatch to a2a-remote only inside the bounded, healthy canary.

    Admission reserves its slot atomically through slots. A caller-supplied
    in-flight count cannot admit, since another caller can act on the same
    count (NB5). An admitted decision carries the lease to release on terminal
    completion. Refusal, degradation, an exhausted cohort or an unavailable
    ledger falls back to detached SSH with a named reason. There, agy runs as
    its official binary. Canon v0.31.1 [SECD-05] Fail-safe defaults; [AGT-10]
    Degrade loudly; [CON-11] Atomicity violation (check-then-act).
    """

    def fallback(reason: str) -> A2ACanaryDecision:
        return A2ACanaryDecision(backend, DETACHED_SSH_ROUTE, reason)

    refusal = canary_policy_refusal(
        policy,
        backend=backend,
        credential=credential,
        degraded=degraded,
        binary_sha256=binary_sha256,
        pinned_binary_sha256=pinned_binary_sha256,
    )
    if refusal is not None:
        return fallback(refusal)
    try:
        lease = slots.reserve(backend, max_in_flight=policy.canary_max_concurrency)
    except A2ARouteRefusal as refused:
        return fallback(refused.reason)
    # Includes Phase0Refusal. An unavailable or corrupt ledger, or a PID os.kill cannot take, admits nothing.
    except (OSError, ValueError, OverflowError, RecursionError):
        return fallback("canary_ledger_unavailable")
    if type(lease) is not CanarySlotLease or lease.backend != backend:
        return fallback("canary_load_unverified")
    return A2ACanaryDecision(backend, A2A_REMOTE_ROUTE, "canary_admitted", lease)


class TaskLauncher(Protocol):
    """Operations over the launcher's authorized attempt and durable task binding."""

    @property
    def version_tuple_sha256(self) -> str: ...

    def submit(self, scope: AttemptScope, turn: TurnInput, *, authorize: Callable[[], None]) -> A2ATask: ...

    def recorded_task(self, scope: AttemptScope) -> A2ATask | None: ...

    def cancel(self, scope: AttemptScope, task_id: str, *, authorize: Callable[[], None]) -> A2ATask: ...


@dataclass(frozen=True, slots=True)
class SandboxTurn:
    scope: AttemptScope
    turn: TurnInput
    argv: tuple[str, ...]
    lease: SlotLease
    uid: int


class LauncherRuntime(Protocol):
    """Trusted VM process and custody operations.

    Persist the binding and consume the durable reservation before spawning.
    A consumed reservation survives restart. Start only with the supplied
    argv, in the lease's cgroup before exec, using uid as UID and primary GID,
    clearing supplementary groups and exposing only private stdio. The turn
    input can enter the sandbox as data. Workspace, argv and routes are pins.
    Cancellation records preserve an already completed result and its custody.
    """

    def recorded_task(self, scope: AttemptScope) -> A2ATask | None: ...

    def start_once(self, launch: SandboxTurn) -> A2ATask: ...

    def kill_and_wait(self, lease: SlotLease) -> CgroupObservation: ...

    def remove_writable_views(self, lease: SlotLease) -> MountObservation: ...

    def journal_cancellation(self, task: A2ATask, lease: SlotLease) -> None: ...

    def recover_pending(
        self, scope: AttemptScope, lease: SlotLease, *, cancel: Callable[[], A2ATask]
    ) -> A2ATask | None: ...

    def record_cancellation(self, scope: AttemptScope, fence: CgroupFenceReceipt) -> A2ATask: ...


@dataclass(frozen=True, slots=True)
class SandboxPlan:
    manifest: VersionTupleManifest
    expected_workbay_commit: str
    expected_workbay_version: str
    workspace: Path
    gateway_socket: Path | None
    executable: str
    args: tuple[str, ...] = ()
    disabled_hooks: Path | None = None
    tree_oid: str | None = None
    transport: str = A2A_EGRESS_GATEWAY_TRANSPORT
    auth_mounts: tuple[Any, ...] = ()
    env_vars: tuple[tuple[str, str], ...] | Mapping[str, str] = ()
    ca_certs_path: Path | None = None
    resolv_conf_path: Path | None = None
    argv_builder: Callable[..., tuple[str, ...]] | None = None

    def __post_init__(self) -> None:
        if self.transport not in (A2A_EGRESS_GATEWAY_TRANSPORT, OFFICIAL_BINARY_TRANSPORT):
            raise Phase0Refusal("unsupported sandbox transport")
        if not isinstance(self.auth_mounts, (tuple, list)):
            raise Phase0Refusal("sandbox auth mounts must be a tuple or list")
        pairs = tuple(self.env_vars.items()) if isinstance(self.env_vars, Mapping) else self.env_vars
        if not isinstance(pairs, (tuple, list)):
            raise Phase0Refusal("invalid sandbox environment variables")
        env: dict[str, str] = {}
        for pair in pairs:
            if (
                not isinstance(pair, tuple)
                or len(pair) != 2
                or not isinstance(pair[0], str)
                or not isinstance(pair[1], str)
                or pair[0] in env
            ):
                raise Phase0Refusal("invalid sandbox environment variable entry")
            key, value = pair
            env[key] = value
        if self.transport == A2A_EGRESS_GATEWAY_TRANSPORT:
            if (
                not isinstance(self.gateway_socket, Path)
                or self.auth_mounts
                or env
                or self.ca_certs_path is not None
                or self.resolv_conf_path is not None
                or self.argv_builder is not None
            ):
                raise Phase0Refusal("gateway sandbox requires a socket and gateway-only options")
        elif self.gateway_socket is not None:
            raise A2ARouteRefusal("official_binary_egress_gateway_forbidden")
        object.__setattr__(self, "auth_mounts", tuple(self.auth_mounts))
        object.__setattr__(self, "env_vars", tuple(sorted(env.items())))


class Phase0TaskLauncher:
    """Connect the transport to a prepared Variant B lease.

    Official binary revocation bindings must be idempotent across cancellation and replay.
    """

    def __init__(
        self,
        *,
        scope: AttemptScope,
        launch_input_sha256: str,
        plan: SandboxPlan,
        allocator: SlotAllocator,
        lease: SlotLease,
        gateway: EgressGateway | None = None,
        launcher_peer: SocketPeer | None = None,
        runtime: LauncherRuntime,
        revoke_hook: Callable[[], None] | None = None,
    ) -> None:
        if (
            plan.manifest.variant != "variant_b"
            or plan.manifest.a2a_protocol_version != A2A_PROTOCOL_VERSION
            or lease.version_tuple_sha256 != plan.manifest.sha256
            or lease.attempt_id != scope.job_id
            or not _SHA256.fullmatch(launch_input_sha256)
        ):
            raise Phase0Refusal("A2A launch must match its admitted Variant B lease and pins")
        if plan.transport == A2A_EGRESS_GATEWAY_TRANSPORT:
            if gateway is None or launcher_peer is None or revoke_hook is not None:
                raise Phase0Refusal(
                    "gateway sandbox requires a gateway and launcher peer with gateway-owned revocation"
                )
            if plan.executable == "agy":
                # The sandbox's only egress is the gateway socket. agy would need its OAuth there.
                raise A2ARouteRefusal("agy_oauth_egress_gateway_forbidden")
        else:
            if gateway is not None:
                raise A2ARouteRefusal("official_binary_egress_gateway_forbidden")
            if scope.role in _GATE_ROLES:
                raise A2ARouteRefusal("official_binary_gate_attestation_unsupported")
            if not any(
                pin.name == plan.executable and isinstance(pin.sha256, str) and _SHA256.fullmatch(pin.sha256)
                for pin in plan.manifest.executables
            ):
                raise Phase0Refusal("official_binary executable lacks a version tuple pin")
            if not callable(revoke_hook):
                raise Phase0Refusal("official_binary requires a revocation binding")
        self._scope = scope
        self._launch_input_sha256 = launch_input_sha256
        self._plan = plan
        self._allocator = allocator
        self._lease = lease
        self._gateway = gateway
        self._launcher_peer = launcher_peer
        self._runtime = runtime
        self._revoke_hook = revoke_hook
        self.reconcile_revocation()

    @property
    def version_tuple_sha256(self) -> str:
        return self._lease.version_tuple_sha256

    def verified_peer_pin(self, server_id: str) -> A2APeerPin:
        plan = self._plan
        digest = verify_version_tuple(
            plan.manifest,
            expected_workbay_commit=plan.expected_workbay_commit,
            expected_workbay_version=plan.expected_workbay_version,
            negotiated_a2a_protocol_version=A2A_PROTOCOL_VERSION,
        )
        return A2APeerPin(server_id, digest)

    def recorded_task(self, scope: AttemptScope) -> A2ATask | None:
        if scope != self._scope:
            raise Phase0Refusal("A2A launcher attempt mismatch")
        return self._runtime.recorded_task(scope)

    def submit(self, scope: AttemptScope, turn: TurnInput, *, authorize: Callable[[], None]) -> A2ATask:
        if scope != self._scope or turn.sha256 != self._launch_input_sha256:
            raise Phase0Refusal("A2A request differs from the admitted intent")

        def start() -> A2ATask:
            recorded = self.recorded_task(scope)
            if recorded is not None:
                authorize()
                return recorded
            plan = self._plan
            if plan.transport == A2A_EGRESS_GATEWAY_TRANSPORT:
                assert plan.gateway_socket is not None
                argv = build_bwrap_argv(
                    plan.manifest,
                    expected_workbay_commit=plan.expected_workbay_commit,
                    expected_workbay_version=plan.expected_workbay_version,
                    negotiated_a2a_protocol_version=A2A_PROTOCOL_VERSION,
                    role=scope.role,
                    workspace=plan.workspace,
                    gateway_socket=plan.gateway_socket,
                    executable=plan.executable,
                    args=plan.args,
                    disabled_hooks=plan.disabled_hooks,
                    tree_oid=plan.tree_oid,
                )
            else:
                builder = plan.argv_builder or getattr(_launcher_module, "build_official_binary_bwrap_argv", None)
                if builder is None:
                    raise Phase0Refusal("official_binary argv builder is unavailable")
                argv = builder(
                    plan.manifest,
                    expected_workbay_commit=plan.expected_workbay_commit,
                    expected_workbay_version=plan.expected_workbay_version,
                    negotiated_a2a_protocol_version=A2A_PROTOCOL_VERSION,
                    role=scope.role,
                    workspace=plan.workspace,
                    executable=plan.executable,
                    args=plan.args,
                    disabled_hooks=plan.disabled_hooks,
                    tree_oid=plan.tree_oid,
                    auth_mounts=plan.auth_mounts,
                    env_vars=dict(plan.env_vars),
                    ca_certs_path=plan.ca_certs_path,
                    resolv_conf_path=plan.resolv_conf_path,
                )
                if not isinstance(argv, tuple) or not argv or not all(isinstance(arg, str) for arg in argv):
                    raise Phase0Refusal("invalid official_binary argv")
            uids = self._lease.uids
            uid = uids.writer_uid if scope.role == "writer" else uids.reviewer_uid
            authorize()
            return self._runtime.start_once(SandboxTurn(scope, turn, argv, self._lease, uid))

        return self._allocator.start(self._lease, start)

    def cancel(self, scope: AttemptScope, task_id: str, *, authorize: Callable[[], None]) -> A2ATask:
        # [CON-11] Atomicity violation (check-then-act), Operating Systems:
        # Three Easy Pieces, ch. 32. Hold custody through authorization and
        # cancellation. The allocator's fence closes admission on entry.
        with self._allocator.custody(self._lease):
            task = self.recorded_task(scope)
            authorize()
            if task is None or task.scope != scope or task.id != task_id:
                raise Phase0Refusal("A2A cancellation task binding mismatch")
            if task.state in _TERMINAL:
                return task
            recovered = self.recover_pending()
            if recovered is not None:
                return recovered
            self._runtime.journal_cancellation(task, self._lease)
            return self._finish_cancellation()

    def reconcile_revocation(self) -> None:
        """Restore revocation from durable task and slot state."""
        revoke = self._revoke_hook
        if self._plan.transport != OFFICIAL_BINARY_TRANSPORT or revoke is None:
            return
        with self._allocator.custody(self._lease):
            recorded = self.recorded_task(self._scope)
            try:
                # Probe admission under custody without starting a child.
                self._allocator.start(self._lease, lambda: None)
            except Phase0Refusal:
                admission_closed_or_gone = True
            else:
                admission_closed_or_gone = False
            if (recorded is not None and recorded.state == "canceled") or admission_closed_or_gone:
                revoke()

    def recover_pending(self) -> A2ATask | None:
        """Resume a task transition previously authorized by the launcher."""
        recovered = self._runtime.recover_pending(self._scope, self._lease, cancel=self._finish_cancellation)
        self.reconcile_revocation()
        return recovered

    def _finish_cancellation(self) -> A2ATask:
        scope, lease = self._scope, self._lease
        revoke = self._revoke_hook
        if self._gateway is not None:
            assert self._launcher_peer is not None
            revoke = partial(self._gateway.revoke, scope, launcher=self._launcher_peer)
        elif revoke is None:
            raise Phase0Refusal("official_binary requires a revocation binding")
        receipt = self._allocator.fence(
            lease,
            revoke=revoke,
            kill_and_wait=lambda: self._runtime.kill_and_wait(lease),
            remove_writable_views=lambda: self._runtime.remove_writable_views(lease),
        )
        if self._gateway is None:
            # A cached receipt can bypass the fence callback on replay.
            revoke()
        return self._runtime.record_cancellation(scope, receipt)


class _ProvisionedSlotAllocator(SlotAllocator):
    def _require_free_uids(self, *uids: int) -> None:
        # Recheck the shared principals when the allocator reserves each slot.
        users, groups = pwd.getpwall(), grp.getgrall()
        for uid in dict.fromkeys((LAUNCHER_UID, GATEWAY_UID, *uids)):
            if self._collision(uid, users, groups):
                raise Phase0Refusal(f"UID or GID collision at {uid}")

    @staticmethod
    def _collision(uid: int, users: list[pwd.struct_passwd], groups: list[grp.struct_group]) -> bool:
        name = f"workbay-a2a-{uid}"
        try:
            user = pwd.getpwuid(uid)
            group = grp.getgrgid(uid)
            if user != pwd.getpwnam(name) or group != grp.getgrnam(name):
                return True
        except KeyError:
            return True
        return (
            [account for account in users if account.pw_uid == uid] != [user]
            or (user.pw_name, user.pw_gid, user.pw_dir, user.pw_shell)
            != (name, uid, "/nonexistent", "/usr/sbin/nologin")
            or group.gr_name != name
            or bool(group.gr_mem)
            or any(other.pw_gid == uid and other != user for other in users)
            or any((other.gr_gid == uid and other != group) or name in other.gr_mem for other in groups)
        )


def provisioned_slot_allocator(*, state_path: Path | None = None) -> SlotAllocator:
    """Use the reserved account pairs installed by provision_a2a_phase0_host.sh."""
    return _ProvisionedSlotAllocator(state_path=state_path)


def build_variant_b_runtime(
    *,
    scope: AttemptScope,
    launch_input_sha256: str,
    plan: SandboxPlan,
    allocator: SlotAllocator,
    lease: SlotLease,
    gateway: EgressGateway | None = None,
    launcher_peer: SocketPeer | None = None,
    runtime_state_path: Path,
    cgroup_path: Path,
    egress_bearer: str | None = None,
    gate_snapshot: GateSnapshot | None = None,
    runner: SandboxRunner | None = None,
    revoke_hook: Callable[[], None] | None = None,
) -> Phase0TaskLauncher:
    """Wire the concrete runtime to a prepared cgroup and slot for the plan's transport."""
    from .a2a_phase0_runtime import SubprocessRunner, VariantBLauncherRuntime

    if plan.transport == OFFICIAL_BINARY_TRANSPORT:
        if gateway is not None or egress_bearer is not None:
            raise A2ARouteRefusal("official_binary_egress_gateway_forbidden")
        if gate_snapshot is not None or scope.role in _GATE_ROLES:
            raise A2ARouteRefusal("official_binary_gate_attestation_unsupported")
        if not callable(revoke_hook):
            raise Phase0Refusal("official_binary requires a revocation binding")
    elif gateway is None or launcher_peer is None or revoke_hook is not None:
        raise Phase0Refusal("gateway sandbox requires a gateway and launcher peer with gateway-owned revocation")
    if lease.generation != scope.generation or not lease.lease_token:
        raise Phase0Refusal("Variant B runtime requires the current attempt generation and lease token")
    if gate_snapshot is not None and (
        gate_snapshot.version_tuple_sha256 != lease.version_tuple_sha256 or gate_snapshot.review_tree != plan.tree_oid
    ):
        raise Phase0Refusal("Variant B gate snapshot differs from the launch plan")
    if (scope.role in _GATE_ROLES) != (gate_snapshot is not None):
        raise Phase0Refusal("Variant B gate requires a pinned snapshot")

    def attest(verdict: bytes, request_id: str) -> GateProof | None:
        assert gate_snapshot is not None and gateway is not None and launcher_peer is not None
        snapshot = gate_snapshot

        def recover_seal() -> SignedGateAttestation | None:
            return gateway.recover_gate(
                scope, launcher=launcher_peer, snapshot=snapshot, verdict=verdict, verdict_request_id=request_id
            )

        attestation = recover_seal()
        if attestation is None:
            try:
                attestation = gateway.sign_gate(
                    scope, launcher=launcher_peer, snapshot=snapshot, verdict=verdict, verdict_request_id=request_id
                )
            except GatewayRefusal:
                # Read the authority again before treating a failed sign as terminal.
                attestation = recover_seal()
        return GateProof(verdict, attestation) if attestation is not None else None

    runtime = VariantBLauncherRuntime(
        runtime_state_path=runtime_state_path,
        allocator=allocator,
        runner=runner
        if runner is not None
        else SubprocessRunner(cgroup_path, plan.workspace, egress_bearer=egress_bearer),
        lease=lease,
        attest=attest if gate_snapshot is not None else None,
    )
    launcher = Phase0TaskLauncher(
        scope=scope,
        launch_input_sha256=launch_input_sha256,
        plan=plan,
        allocator=allocator,
        lease=lease,
        gateway=gateway,
        launcher_peer=launcher_peer,
        runtime=runtime,
        revoke_hook=revoke_hook,
    )
    launcher.recover_pending()
    return launcher


class LauncherA2ATokenAuthorizer:
    """Bind a launcher-owned A2A bearer digest to one attempt and socket peer."""

    __slots__ = ("_scope", "_a2a_peer", "_clock", "_digest", "_revoked", "_lock")

    def __init__(
        self,
        *,
        scope: AttemptScope,
        a2a_peer: SocketPeer,
        bearer: str,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not isinstance(bearer, str) or not _BEARER.fullmatch(bearer):
            raise Phase0Refusal("invalid A2A bearer token")
        self._digest = hashlib.sha256(bearer.encode("ascii")).digest()
        self._scope = scope
        self._a2a_peer = a2a_peer
        self._clock = clock
        self._revoked = False
        self._lock = threading.Lock()

    def __call__(self, scope: AttemptScope, peer: SocketPeer, bearer: str) -> None:
        self.authenticate_a2a(scope, peer=peer, bearer=bearer)

    def authenticate_a2a(self, scope: AttemptScope, *, peer: SocketPeer, bearer: str) -> None:
        with self._lock:
            if (
                self._revoked
                or scope != self._scope
                or peer != self._a2a_peer
                or self._clock() >= self._scope.expires_at
                or not isinstance(bearer, str)
                or not _BEARER.fullmatch(bearer)
                or not hmac.compare_digest(hashlib.sha256(bearer.encode("ascii")).digest(), self._digest)
            ):
                raise GatewayRefusal("invalid or expired A2A attempt credential")

    def revoke(self) -> None:
        with self._lock:
            self._revoked = True


class A2ATaskService:
    """Serve one admitted scope through a launcher-owned listener.

    Unix callers must connect as the admitted A2A UID. The coordinator's
    recovery authorizer separately verifies the credential for expired reads.
    """

    def __init__(
        self,
        *,
        pin: A2APeerPin,
        scope: AttemptScope,
        launcher: TaskLauncher,
        gateway: EgressGateway | None = None,
        authorize_a2a: Callable[[AttemptScope, SocketPeer, str], None] | None = None,
        a2a_peer: SocketPeer,
        authorize_recovery: Callable[[AttemptScope, str, str], bool],
        clock: Callable[[], float] = time.time,
    ) -> None:
        if (gateway is None) == (authorize_a2a is None):
            raise Phase0Refusal("A2ATaskService requires exactly one of gateway or authorize_a2a")
        if pin.a2a_protocol_version != A2A_PROTOCOL_VERSION:
            raise A2ATransportError("unsupported server A2A protocol version")
        if pin.version_tuple_sha256 != launcher.version_tuple_sha256:
            raise A2ATransportError("A2A peer pin and launcher version tuple mismatch")
        self.pin = pin
        self.scope = scope
        self._launcher = launcher
        self._gateway = gateway
        self._authorize_a2a = authorize_a2a
        self._a2a_peer = a2a_peer
        self._authorize_recovery = authorize_recovery
        self._clock = clock

    def card(self, endpoint: str) -> dict[str, Any]:
        return {
            "name": self.pin.server_id,
            "description": "WorkBay Phase 0 execution plane",
            "version": self.pin.version_tuple_sha256,
            "protocolVersion": self.pin.a2a_protocol_version,
            "url": endpoint,
            "preferredTransport": "JSONRPC",
            "capabilities": {"extensions": [{"uri": _EXTENSION_URI, "required": True}]},
            "defaultInputModes": ["text/plain"],
            "defaultOutputModes": ["application/json"],
            "skills": [
                {
                    "id": "workbay-phase0",
                    "name": "WorkBay Phase 0",
                    "description": "Run an admitted WorkBay attempt",
                    "tags": ["workbay"],
                }
            ],
            "securitySchemes": {"attemptBearer": {"type": "http", "scheme": "bearer"}},
            "security": [{"attemptBearer": []}],
        }

    def _request_peer(self, actual: SocketPeer | None) -> SocketPeer:
        if actual is None:
            # The legacy TCP endpoint sits behind the launcher's trusted forward.
            return self._a2a_peer
        if actual.uid != self._a2a_peer.uid:
            raise GatewayRefusal("unexpected A2A peer UID")
        return actual

    def invoke(self, method: str, params: object, bearer: str, *, peer: SocketPeer | None = None) -> A2ATask:
        peer = self._request_peer(peer)
        if method not in ("message/send", "tasks/get", "tasks/cancel"):
            raise A2ARPCError(-32601)
        try:
            request = _object(params)
            meta = _object(request["metadata"])
            scope = AttemptScope(**_object(meta[_EXTENSION_URI]))
            task_id = None if method == "message/send" else _task_id(request.get("id"))
        except (KeyError, TypeError, ValueError):
            raise A2ARPCError(-32602) from None
        if scope != self.scope:
            raise GatewayRefusal("attempt binding mismatch")

        def authorize_live() -> None:
            if self._clock() >= scope.expires_at:
                raise A2AAuthorizationExpired("expired attempt")
            if self._gateway is not None:
                self._gateway.authenticate_a2a(scope, peer=peer, bearer=bearer)
            else:
                assert self._authorize_a2a is not None
                self._authorize_a2a(scope, peer, bearer)

        # [SEC-01] Validate at every trust boundary (The Developer's Playbook
        # for LLM Security, ch. 3). Recovery checks coordinator authority and
        # requires the launcher's durable task binding.
        expired = self._clock() >= scope.expires_at
        if expired:
            if method != "tasks/get" or task_id is None or not self._authorize_recovery(scope, task_id, bearer):
                raise A2AAuthorizationExpired("expired attempt")
        else:
            authorize_live()

        if method == "message/send":
            task = self._launcher.submit(scope, self._turn(request), authorize=authorize_live)
        else:
            recorded = self._launcher.recorded_task(scope)
            if recorded is None or recorded.scope != scope or recorded.id != task_id:
                raise A2ARPCError(-32001)
            if method == "tasks/cancel":
                task = self._launcher.cancel(scope, recorded.id, authorize=authorize_live)
            else:
                if not expired:
                    authorize_live()
                task = recorded
        if task.scope != scope or task_id not in (None, task.id):
            raise Phase0Refusal("launcher returned an unrelated task")
        return task

    @staticmethod
    def _turn(request: dict[str, Any]) -> TurnInput:
        try:
            message = _object(request["message"])
            if (
                set(request) != {"metadata", "message"}
                or set(message) != {"kind", "role", "messageId", "parts"}
                or message["kind"] != "message"
                or message["role"] != "user"
                or not _ID.fullmatch(message["messageId"])
            ):
                raise ValueError("invalid task message")
            text, schema = message["parts"]
            if (
                set(_object(text)) != {"kind", "text"}
                or text["kind"] != "text"
                or not isinstance(text["text"], str)
                or set(_object(schema)) != {"kind", "data"}
                or schema["kind"] != "data"
            ):
                raise ValueError("invalid task input")
            return TurnInput(text["text"], _object(schema["data"]))
        except (KeyError, TypeError, ValueError):
            raise A2ARPCError(-32602) from None


class _Phase0HTTPServer(ThreadingHTTPServer):
    """Bind local HTTP, retaining custody of the pathname for a Unix listener."""

    def __init__(
        self,
        handler: type[BaseHTTPRequestHandler],
        *,
        port: int = 0,
        socket_path: Path | None = None,
        socket_mode: int = 0o600,
    ) -> None:
        self._socket_lock: BinaryIO | None = None
        self._bound_socket: os.stat_result | None = None
        self.socket_path = socket_path.absolute() if socket_path is not None else None
        if self.socket_path is None:
            super().__init__(("127.0.0.1", port), handler)
            return

        path = self.socket_path
        self.address_family = socket.AF_UNIX
        super().__init__(cast(tuple[str, int], str(path)), handler, bind_and_activate=False)
        try:
            _require_protected(path.parent.stat())
            lock = path.with_name(f".{path.name}.lock")
            _prepare_state_file(lock)
            self._socket_lock = lock.open("rb")
            fcntl.flock(self._socket_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._remove_stale_socket(path)
            self.socket.bind(str(path))
            self._bound_socket = path.lstat()
            path.chmod(socket_mode)
            self.server_activate()
        except BaseException:
            self.server_close()
            raise

    @staticmethod
    def _remove_stale_socket(path: Path) -> None:
        try:
            info = path.lstat()
        except FileNotFoundError:
            return
        if not stat.S_ISSOCK(info.st_mode) or info.st_uid != os.geteuid():
            raise Phase0Refusal("Unix listener path is outside server custody")
        with socket.socket(socket.AF_UNIX) as probe:
            probe.settimeout(1)
            try:
                probe.connect(str(path))
            except OSError as exc:
                if exc.errno != errno.ECONNREFUSED:
                    raise
            else:
                raise Phase0Refusal("Unix listener is already active")
        if not os.path.samestat(info, path.lstat()):
            raise Phase0Refusal("Unix listener path changed")
        path.unlink()

    @property
    def listener_identity(self) -> SocketIdentity:
        return SocketIdentity.from_listener(self.socket)

    def connection_peer(self, connection: socket.socket) -> SocketPeer | None:
        if self.socket_path is None:
            return None
        return SocketPeer.from_connection(connection, self.socket)

    def handle_error(self, request: object, client_address: object) -> None:
        # Socket failures carry no request payload into service logs.
        pass

    def server_close(self) -> None:
        try:
            super().server_close()
            if self.socket_path is not None and self._bound_socket is not None:
                try:
                    if os.path.samestat(self._bound_socket, self.socket_path.lstat()):
                        self.socket_path.unlink()
                except FileNotFoundError:
                    pass
        finally:
            if self._socket_lock is not None:
                self._socket_lock.close()
                self._socket_lock = None


class A2AHTTPServer(_Phase0HTTPServer):
    """A Unix endpoint or a loopback endpoint for an authenticated forward."""

    def __init__(
        self, service: A2ATaskService, *, port: int = 0, socket_path: Path | None = None, socket_mode: int = 0o600
    ) -> None:
        self.service = service
        super().__init__(_A2ARequestHandler, port=port, socket_path=socket_path, socket_mode=socket_mode)
        self.endpoint = (
            f"http://127.0.0.1:{self.server_port}{_RPC_PATH}"
            if self.socket_path is None
            else f"http+unix://{quote(str(self.socket_path), safe='')}{_RPC_PATH}"
        )


class _A2ARequestHandler(BaseHTTPRequestHandler):
    timeout = 5
    server: A2AHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        # Request targets and malformed request lines can contain credentials.
        pass

    def _reply(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
        try:
            body = _encode(payload)
        except (ValueError, TypeError, RecursionError):
            self.send_error(HTTPStatus.INTERNAL_SERVER_ERROR, "Invalid A2A response")
            return
        if len(body) > _MAX_BODY:
            self.send_error(HTTPStatus.INTERNAL_SERVER_ERROR, "A2A response exceeds limit")
            return
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.send_header(_VERSION_HEADER, self.server.service.pin.a2a_protocol_version)
        if status == HTTPStatus.UNAUTHORIZED:
            self.send_header("WWW-Authenticate", "Bearer")
        self.end_headers()
        self.wfile.write(body)

    def _error(self, code: int, message: str, request_id: object = None, status: HTTPStatus = HTTPStatus.OK) -> None:
        self._reply(status, {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}})

    def do_GET(self) -> None:
        try:
            self.server.service._request_peer(self.server.connection_peer(self.connection))
        except GatewayRefusal:
            self._error(-32010, "A2A credential refused", status=HTTPStatus.UNAUTHORIZED)
            return
        if self.path not in (_CARD_PATH, "/.well-known/agent-card.json"):
            self.send_error(HTTPStatus.NOT_FOUND, "Unknown A2A endpoint")
            return
        self._reply(HTTPStatus.OK, self.server.service.card(self.server.endpoint))

    def do_POST(self) -> None:
        try:
            peer = self.server.service._request_peer(self.server.connection_peer(self.connection))
        except GatewayRefusal:
            self._error(-32010, "A2A credential refused", status=HTTPStatus.UNAUTHORIZED)
            return
        if self.path != _RPC_PATH:
            self.send_error(HTTPStatus.NOT_FOUND, "Unknown A2A endpoint")
            return
        lengths = self.headers.get_all("Content-Length", [])
        if (
            len(lengths) != 1
            or not re.fullmatch(r"[0-9]{1,8}", lengths[0])
            or int(lengths[0]) > _MAX_BODY
            or "Transfer-Encoding" in self.headers
            or self.headers.get_all("Content-Type") != ["application/json"]
        ):
            self._error(-32600, "Invalid HTTP framing", status=HTTPStatus.BAD_REQUEST)
            return
        try:
            body = self.rfile.read(int(lengths[0]))
            if len(body) != int(lengths[0]):
                raise ValueError("incomplete request")
            decoded = _decode(body)
        except (ValueError, RecursionError, TimeoutError):
            self._error(-32700, "Invalid JSON")
            return
        if (
            not isinstance(decoded, dict)
            or decoded.get("jsonrpc") != "2.0"
            or not isinstance(decoded.get("method"), str)
            or not (type(decoded.get("id")) is int or isinstance(decoded.get("id"), str))
        ):
            self._error(-32600, "Invalid JSON-RPC request")
            return
        request_id = decoded["id"]
        if self.headers.get_all(_VERSION_HEADER) != [self.server.service.pin.a2a_protocol_version]:
            self._error(-32011, "A2A version mismatch", request_id)
            return
        credentials = self.headers.get_all("Authorization", [])
        if (
            len(credentials) != 1
            or not credentials[0].startswith("Bearer ")
            or not _BEARER.fullmatch(credentials[0][7:])
        ):
            self._error(-32010, "A2A credential refused", request_id, HTTPStatus.UNAUTHORIZED)
            return
        try:
            task = self.server.service.invoke(decoded["method"], decoded.get("params"), credentials[0][7:], peer=peer)
        except GatewayRefusal:
            self._error(-32010, "A2A credential refused", request_id, HTTPStatus.UNAUTHORIZED)
        except A2ARPCError as exc:
            message = {-32601: "Method not found", -32602: "Invalid params", -32001: "Task not found"}[exc.code]
            self._error(exc.code, message, request_id)
        except Phase0Refusal:
            self._error(-32012, "Launcher refused the task", request_id)
        except Exception:  # Boundary errors may carry sensitive launcher, provider or request data.
            self._error(-32603, "Launcher operation failed", request_id)
        else:
            self._reply(HTTPStatus.OK, {"jsonrpc": "2.0", "id": request_id, "result": task.to_wire()})


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path: Path, *, timeout: float) -> None:
        super().__init__("localhost", timeout=timeout)
        self._path = path

    def connect(self) -> None:
        connection = socket.socket(socket.AF_UNIX)
        try:
            connection.settimeout(self.timeout)
            connection.connect(str(self._path))
        except OSError:
            connection.close()
            raise
        self.sock = connection


class A2AClient:
    """A coordinator client pinned to a launcher-controlled local endpoint."""

    def __init__(self, endpoint: str, *, pin: A2APeerPin, timeout: float = 5.0) -> None:
        parsed = urlsplit(endpoint)
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("A2A requires a positive timeout")
        socket_path = None
        port = None
        if parsed.scheme == "http+unix":
            path = Path(unquote(parsed.netloc))
            if not path.is_absolute() or endpoint != f"http+unix://{quote(str(path), safe='')}{_RPC_PATH}":
                raise ValueError("A2A requires a pinned Unix /a2a endpoint")
            socket_path = path
        else:
            port = parsed.port
            if not port or endpoint != f"http://127.0.0.1:{port}{_RPC_PATH}":
                raise ValueError("A2A requires a pinned loopback HTTP /a2a endpoint")
        self.endpoint = endpoint
        self.pin = pin
        self.timeout = timeout
        self._port = port
        self._socket_path = socket_path

    def _request(
        self, method: str, path: str, deadline: float, *, bearer: str | None = None, body: bytes | None = None
    ) -> tuple[dict[str, Any], int]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise A2ATransportError("A2A request deadline exceeded")
        timeout = min(self.timeout, remaining)
        conn = (
            http.client.HTTPConnection("127.0.0.1", self._port, timeout=timeout)
            if self._socket_path is None
            else _UnixHTTPConnection(self._socket_path, timeout=timeout)
        )
        headers = {"Accept": "application/json"}
        if bearer is not None:
            if not _BEARER.fullmatch(bearer) or body is None or len(body) > _MAX_BODY:
                raise A2ATransportError("invalid credential or A2A request size")
            headers.update(
                {
                    _VERSION_HEADER: self.pin.a2a_protocol_version,
                    "Authorization": f"Bearer {bearer}",
                    "Content-Type": "application/json",
                }
            )
        try:
            conn.request(method, path, body=body, headers=headers)
            with conn.getresponse() as response:
                if response.headers.get_all(_VERSION_HEADER) != [self.pin.a2a_protocol_version]:
                    raise A2ATransportError("A2A HTTP protocol version mismatch")
                if response.status not in (HTTPStatus.OK, HTTPStatus.UNAUTHORIZED) or response.headers.get_all(
                    "Content-Type"
                ) != ["application/json"]:
                    raise A2ATransportError("unexpected A2A HTTP status or content type")
                payload = response.read(_MAX_BODY + 1)
                if len(payload) > _MAX_BODY:
                    raise A2ATransportError("A2A response exceeds limit")
                if time.monotonic() >= deadline:
                    raise A2ATransportError("A2A request deadline exceeded")
                return _object(_decode(payload)), response.status
        except (ValueError, RecursionError, OSError, http.client.HTTPException):
            raise A2ATransportError("A2A HTTP request or response failed") from None
        finally:
            conn.close()

    def discover(self, *, deadline: float | None = None) -> dict[str, Any]:
        card, status = self._request(
            "GET", _CARD_PATH, deadline if deadline is not None else time.monotonic() + self.timeout
        )
        # [TEST-22] Test the assembled version tuple (Continuous Delivery,
        # ch. 13). Pin the endpoint, identity and tuple before sending a bearer.
        if status == HTTPStatus.UNAUTHORIZED:
            raise A2ATransportError("A2A agent card peer refused")
        if status != HTTPStatus.OK or card.get("protocolVersion") != self.pin.a2a_protocol_version:
            raise A2ATransportError("A2A agent card protocol version mismatch")
        if (card.get("name"), card.get("version"), card.get("url"), card.get("preferredTransport")) != (
            self.pin.server_id,
            self.pin.version_tuple_sha256,
            self.endpoint,
            "JSONRPC",
        ):
            raise A2ATransportError("A2A agent card identity, tuple or endpoint mismatch")
        return card

    def _rpc(
        self,
        method: str,
        scope: AttemptScope,
        params: dict[str, Any],
        *,
        bearer: str,
        deadline: float | None,
        task_id: str | None = None,
    ) -> A2ATask:
        deadline = deadline if deadline is not None else time.monotonic() + self.timeout
        self.discover(deadline=deadline)
        request_id = uuid4().hex
        request = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": {**params, "metadata": {_EXTENSION_URI: asdict(scope)}},
        }
        response, status = self._request("POST", _RPC_PATH, deadline, bearer=bearer, body=_encode(request))
        if response.get("jsonrpc") != "2.0" or response.get("id") != request_id:
            raise A2ATransportError("A2A JSON-RPC response binding mismatch")
        error = response.get("error")
        if "result" not in response and isinstance(error, dict) and type(error.get("code")) is int:
            raise A2ARPCError(error["code"])
        if status != HTTPStatus.OK or "error" in response:
            raise A2ATransportError("invalid A2A JSON-RPC response")
        try:
            return A2ATask.from_wire(response["result"], scope, task_id)
        except (KeyError, TypeError, ValueError, RecursionError):
            raise A2ATransportError("invalid or unrelated A2A task response") from None

    def send(self, scope: AttemptScope, turn: TurnInput, *, bearer: str, deadline: float | None = None) -> A2ATask:
        message = {
            "kind": "message",
            "role": "user",
            "messageId": scope.job_id,
            "parts": [{"kind": "text", "text": turn.prompt}, {"kind": "data", "data": turn.schema}],
        }
        return self._rpc("message/send", scope, {"message": message}, bearer=bearer, deadline=deadline)

    def get_task(self, scope: AttemptScope, task_id: str, *, bearer: str, deadline: float | None = None) -> A2ATask:
        return self._rpc("tasks/get", scope, {"id": task_id}, bearer=bearer, deadline=deadline, task_id=task_id)

    def cancel_task(self, scope: AttemptScope, task_id: str, *, bearer: str, deadline: float | None = None) -> A2ATask:
        return self._rpc("tasks/cancel", scope, {"id": task_id}, bearer=bearer, deadline=deadline, task_id=task_id)


@dataclass(frozen=True, slots=True)
class GateVerification:
    snapshot: GateSnapshot
    public_keys: Mapping[str, Ed25519PublicKey]


class A2ARemoteBackendAdapter(BackendAdapter):
    """Execute an already-admitted attempt through the coordinator's A2A client."""

    def __init__(
        self,
        *,
        client: A2AClient,
        scope: AttemptScope,
        bearer: str,
        profile: RouteProfile,
        gate: GateVerification | None = None,
        timeout: float | None = None,
        poll_interval: float = 0.2,
        envelope: A2ATaskEnvelope | None = None,
        execution_transport: str = A2A_EGRESS_GATEWAY_TRANSPORT,
    ) -> None:
        if not math.isfinite(poll_interval) or poll_interval <= 0:
            raise ValueError("A2A polling requires a positive interval")
        if envelope is not None and (not isinstance(envelope, A2ATaskEnvelope) or envelope.lane_id != scope.lane_id):
            raise ValueError("A2A task envelope differs from the admitted lane")
        if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
            raise ValueError("A2A execution requires a positive timeout")
        if execution_transport not in (A2A_EGRESS_GATEWAY_TRANSPORT, OFFICIAL_BINARY_TRANSPORT):
            raise ValueError("invalid A2A execution transport")
        if execution_transport == OFFICIAL_BINARY_TRANSPORT and (scope.role in _GATE_ROLES or gate is not None):
            raise A2ARouteRefusal("official_binary_gate_attestation_unsupported")
        if scope.role in _GATE_ROLES and (
            gate is None or gate.snapshot.version_tuple_sha256 != client.pin.version_tuple_sha256
        ):
            raise ValueError("A2A gate requires the pinned tuple and coordinator verification inputs")
        self._client = client
        self._scope = scope
        self._bearer = bearer
        self._profile = profile
        self._gate = gate
        self._timeout = timeout
        self._poll_interval = poll_interval
        self._envelope = envelope
        self._execution_transport = execution_transport

    def resolve_reasoning_effort(
        self,
        *,
        orchestrator_root: Path,
        task_ref: str,
        lane_id: str,
        requested: str,
        cycle: int,
        prompt_override: str | None,
        previous_run_exhausted: bool = False,
    ) -> tuple[str | None, list[str]]:
        if lane_id != self._scope.lane_id or requested not in ("", "auto", "inherit", self._profile.effort):
            raise A2ATransportError("A2A lane or reasoning effort differs from the admitted route")
        if self._envelope is not None and task_ref != self._envelope.task_ref:
            raise A2ATransportError("A2A task differs from the admitted envelope")
        return self._profile.effort, ["Pinned A2A route profile"]

    def execute(
        self,
        prompt: str,
        schema: dict[str, Any],
        worktree_path: Path,
        model: str | None = None,
        reasoning_effort: str | None = None,
        session_mode: str | None = None,
        env: dict[str, str] | None = None,
        progress_callback: Callable[..., None] | None = None,
        **kwargs: Any,
    ) -> BackendResult:
        if (
            model not in (None, self._profile.model)
            or reasoning_effort not in (None, self._profile.effort)
            or kwargs.get("lane_id", self._scope.lane_id) != self._scope.lane_id
        ):
            raise A2ATransportError("A2A execution differs from the admitted lane or route")
        remaining = self._scope.expires_at - time.time()
        deadline = time.monotonic() + (min(remaining, self._timeout) if self._timeout is not None else remaining)
        task = self._client.send(self._scope, TurnInput(prompt, schema), bearer=self._bearer, deadline=deadline)
        if progress_callback is not None:
            progress_callback("a2a_task_bound", task_id=task.id)
        while task.state in _ACTIVE:
            time.sleep(max(0, min(self._poll_interval, deadline - time.monotonic())))
            task = self._client.get_task(self._scope, task.id, bearer=self._bearer, deadline=deadline)
        if task.state != "completed":
            raise A2ATransportError(f"A2A task ended in state {task.state}")
        return self._result(task)

    def _result(self, task: A2ATask) -> BackendResult:
        if task.result is None and self._scope.role not in _GATE_ROLES:
            raise A2ATransportError("completed A2A task is missing its handoff artifact")
        result = BackendResult.from_dict(
            {key: value for key, value in (task.result or {}).items() if key in _RESULT_FIELDS}
        )
        evidence: dict[str, Any] = {
            **result.raw_payload,
            "a2a_task_id": task.id,
            "version_tuple_sha256": self._client.pin.version_tuple_sha256,
        }
        if self._execution_transport == OFFICIAL_BINARY_TRANSPORT:
            evidence["a2a_execution_transport"] = OFFICIAL_BINARY_TRANSPORT
            evidence["egress_gateway_attested"] = False
        if self._envelope is not None:
            evidence["a2a_task_envelope_sha256"] = self._envelope.sha256
        if task.result is not None:
            evidence["a2a_handoff"] = task.result
        if self._scope.role in _GATE_ROLES:
            if task.gate is None:
                raise A2ATransportError("completed A2A gate is missing its signed receipt")
            verification = cast(GateVerification, self._gate)
            try:
                verify_gate_receipt(
                    task.gate.attestation.receipt,
                    public_keys=verification.public_keys,
                    current_scope=self._scope,
                    snapshot=verification.snapshot,
                    profile=self._profile,
                    evidence=task.gate.attestation.evidence,
                    verdict=task.gate.verdict,
                )
            except GatewayRefusal:
                raise A2ATransportError("A2A gate receipt verification failed") from None
            evidence["a2a_gate"] = task.gate.to_wire()
        return result.with_fields(raw_payload=evidence)
