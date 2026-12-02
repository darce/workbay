"""Phase 0 gateway policy, with kernel peer identity supplied by the listener.

The transport and the launcher control socket are trusted. The sandbox supplies
HTTP call bytes and a bearer. Socket routing, admission, provider credentials,
upstream transport, and signing stay outside the sandbox.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import socket
import struct
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from enum import StrEnum
from threading import Lock
from typing import Any
from urllib.parse import urlsplit

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from .a2a_phase0_launcher import LAUNCHER_UID, slot_uids
from .lane_lifecycle_contracts import JOB_ID_RE

_SIGNATURE_DOMAIN = b"workbay.gate.v1\n"
_SHA256 = re.compile(r"[0-9a-f]{64}")
_OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_BEARER = re.compile(r"[A-Za-z0-9_-]{43}")
_EMBEDDED_BEARER = re.compile(r"(?=([A-Za-z0-9_-]{43}))")
_SIGNATURE = re.compile(r"[A-Za-z0-9_-]{86}")
_MAX_SAFE_INT = 2**53 - 1
_GATE_ROUTES = {"astra-reviewer": ("gpt-6.2-astra", "xhigh"), "lint": ("gpt-6.1-terra", "medium")}
_VERDICTS = frozenset({"pass", "pass_with_findings", "conditional_pass", "fail"})
_OVERRIDE_FIELDS = frozenset(
    {
        "model",
        "modelid",
        "modelname",
        "effort",
        "reasoning",
        "reasoningeffort",
        "modelreasoningeffort",
        "destination",
        "endpoint",
        "url",
        "baseurl",
        "apiurl",
        "apiendpoint",
        "provider",
        "upstream",
        "headers",
        "authorization",
        "apikey",
        "stream",
        "tools",
        "toolchoice",
        "mcpservers",
    }
)


class GatewayRefusal(ValueError):
    """A redacted denial at the gateway trust boundary."""


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _json_bytes(data: object) -> bytes:
    # Attestation structures have fixed ASCII property names and safe integers.
    # For that subset, these settings produce RFC 8785 canonical JSON.
    try:
        return json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode(
            "utf-8"
        )
    except (TypeError, ValueError, UnicodeError, RecursionError):
        raise GatewayRefusal("invalid JSON evidence") from None


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise GatewayRefusal("duplicate JSON field")
        result[key] = value
    return result


def _reject_constant(_: str) -> None:
    raise GatewayRefusal("invalid JSON number")


def _json_object(data: bytes) -> dict[str, Any]:
    try:
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_unique_fields, parse_constant=_reject_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise GatewayRefusal("invalid JSON object") from None
    if not isinstance(value, dict):
        raise GatewayRefusal("expected a JSON object")
    return value


def _valid_id(value: object) -> bool:
    return (
        isinstance(value, str)
        and bool(value.strip())
        and not any(ord(ch) < 32 or 0xD800 <= ord(ch) <= 0xDFFF for ch in value)
    )


def _matches(value: object, pattern: re.Pattern[str]) -> bool:
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _safe_int(value: object, *, minimum: int = 1) -> bool:
    return type(value) is int and minimum <= value <= _MAX_SAFE_INT


def _override_key(value: str) -> bool:
    return re.sub(r"[^a-z0-9]", "", value.casefold()) in _OVERRIDE_FIELDS


class Audience(StrEnum):
    EGRESS = "egress"
    A2A = "a2a"


@dataclass(frozen=True, slots=True)
class AttemptScope:
    repo: str
    lane_id: str
    job_id: str
    attempt: int
    generation: int
    role: str
    expires_at: int

    def __post_init__(self) -> None:
        if (
            not _valid_id(self.repo)
            or not _valid_id(self.lane_id)
            or not _matches(self.job_id, JOB_ID_RE)
            or not _safe_int(self.attempt, minimum=0)
            or not _safe_int(self.generation)
            or not _safe_int(self.expires_at)
            or not isinstance(self.role, str)
            or self.role not in {"writer", "reviewer", *_GATE_ROUTES}
        ):
            raise GatewayRefusal("invalid attempt binding")

    @property
    def identity(self) -> tuple[str, str, str, int, int]:
        return self.repo, self.lane_id, self.job_id, self.attempt, self.generation


@dataclass(frozen=True, slots=True)
class SocketIdentity:
    device: int
    inode: int

    @classmethod
    def from_listener(cls, listener: socket.socket) -> SocketIdentity:
        if listener.family != socket.AF_UNIX or not listener.getsockopt(socket.SOL_SOCKET, socket.SO_ACCEPTCONN):
            raise GatewayRefusal("expected a Unix listener")
        info = os.fstat(listener.fileno())
        return cls(info.st_dev, info.st_ino)


@dataclass(frozen=True, slots=True)
class SocketPeer:
    uid: int
    listener: SocketIdentity

    @classmethod
    def from_connection(cls, connection: socket.socket, listener: socket.socket) -> SocketPeer:
        """Read credentials on the connection returned by this listener's accept."""
        try:
            identity = SocketIdentity.from_listener(listener)
            if connection.family != socket.AF_UNIX or connection.getsockname() != listener.getsockname():
                raise GatewayRefusal("connection listener mismatch")
            credentials = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
            _, uid, _ = struct.unpack("3i", credentials)
        except (OSError, struct.error):
            raise GatewayRefusal("peer credentials unavailable") from None
        if uid < 0:
            raise GatewayRefusal("peer UID unavailable")
        return cls(uid, identity)


@dataclass(frozen=True, slots=True)
class RouteProfile:
    endpoint: str
    model: str
    effort: str
    provider_model: str
    provider_effort: str
    input_fields: tuple[str, ...] = ("input",)
    model_field: str = "model"
    effort_path: tuple[str, ...] = ("reasoning", "effort")
    reported_model_path: tuple[str | int, ...] = ("model",)
    reported_effort_path: tuple[str | int, ...] | None = None
    verdict_path: tuple[str | int, ...] | None = None
    max_request_bytes: int = 1024 * 1024
    max_response_bytes: int = 1024 * 1024
    max_calls: int = 16
    timeout_ms: int = 60_000

    def __post_init__(self) -> None:
        if not all(
            _valid_id(value)
            for value in (
                self.endpoint,
                self.model,
                self.effort,
                self.provider_model,
                self.provider_effort,
                self.model_field,
            )
        ):
            raise GatewayRefusal("incomplete route profile")
        try:
            endpoint = urlsplit(self.endpoint)
            if (
                endpoint.scheme != "https"
                or not endpoint.hostname
                or endpoint.username is not None
                or endpoint.query
                or endpoint.fragment
            ):
                raise GatewayRefusal("route requires a fixed HTTPS provider endpoint")
            _ = endpoint.port
        except ValueError:
            raise GatewayRefusal("invalid provider endpoint") from None
        paths = (self.reported_model_path, self.reported_effort_path, self.verdict_path)
        if (
            any(
                type(path) is not tuple or not path or not all(_valid_id(part) for part in path)
                for path in (self.input_fields, self.effort_path)
            )
            or not self.reported_model_path
            or any(
                type(path) is not tuple
                or not path
                or not all(_valid_id(part) or _safe_int(part, minimum=0) for part in path)
                for path in paths
                if path is not None
            )
        ):
            raise GatewayRefusal("invalid route field mapping")
        if (
            len(set(self.input_fields)) != len(self.input_fields)
            or self.model_field == self.effort_path[0]
            or set(self.input_fields) & {self.model_field, self.effort_path[0]}
            or any(_override_key(key) for key in self.input_fields)
            or self.reported_effort_path == self.reported_model_path
        ):
            raise GatewayRefusal("overlapping route field mapping")
        if not all(
            _safe_int(limit)
            for limit in (self.max_request_bytes, self.max_response_bytes, self.max_calls, self.timeout_ms)
        ):
            raise GatewayRefusal("route requires positive limits")

    @property
    def sha256(self) -> str:
        return _sha256(_json_bytes(asdict(self)))


@dataclass(frozen=True, slots=True)
class GateSnapshot:
    base: str
    review_tree: str
    version_tuple_sha256: str
    route_profile_sha256: str

    def __post_init__(self) -> None:
        if (
            not _matches(self.base, _OID)
            or not _matches(self.review_tree, _OID)
            or len(self.base) != len(self.review_tree)
            or not _matches(self.version_tuple_sha256, _SHA256)
            or not _matches(self.route_profile_sha256, _SHA256)
        ):
            raise GatewayRefusal("invalid gate snapshot binding")


@dataclass(frozen=True, slots=True)
class AttemptTokens:
    egress: str = field(repr=False)
    a2a: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class UpstreamRequest:
    endpoint: str
    body: bytes = field(repr=False)
    timeout_seconds: float
    max_response_bytes: int


@dataclass(frozen=True, slots=True)
class UpstreamReply:
    """The trusted transport supplies the provider request ID and exact body."""

    provider_request_id: str = field(repr=False)
    body: bytes = field(repr=False)


@dataclass(frozen=True, slots=True)
class CallEvidence:
    scope: AttemptScope
    tree_oid: str | None
    route_profile_sha256: str
    endpoint: str
    provider_request_id: str
    provider_sent_model: str
    provider_sent_effort: str
    provider_reported_model: str
    provider_reported_effort: str | None
    request_sha256: str
    response_sha256: str
    timestamp: int
    verdict_sha256: str | None

    @property
    def sha256(self) -> str:
        return _sha256(_json_bytes(asdict(self)))


@dataclass(frozen=True, slots=True)
class GateCall:
    provider_request_id: str
    provider_reported_model: str
    effort: str
    evidence_sha256: str


@dataclass(frozen=True, slots=True)
class GateAttestationReceipt:
    """The v1 wire fields, with attempt and upstream bytes bound by call digests."""

    key_id: str
    repo: str
    job_id: str
    generation: int
    role: str
    base: str
    review_tree: str
    version_tuple_sha256: str
    verdict_sha256: str
    verdict_request_id: str
    calls: tuple[GateCall, ...]
    signature: str
    schema_version: int = 1

    def to_json(self) -> bytes:
        return _json_bytes(asdict(self))

    @classmethod
    def from_json(cls, data: bytes) -> GateAttestationReceipt:
        payload = _json_object(data)
        calls = payload.pop("calls", None)
        if not isinstance(calls, list) or set(payload) != set(cls.__dataclass_fields__) - {"calls"}:
            raise GatewayRefusal("invalid receipt fields")
        try:
            return cls(**payload, calls=tuple(GateCall(**call) for call in calls))
        except TypeError:
            raise GatewayRefusal("invalid receipt fields") from None

    def _signed_bytes(self) -> bytes:
        payload = asdict(self)
        del payload["signature"]
        return _SIGNATURE_DOMAIN + _json_bytes(payload)


@dataclass(frozen=True, slots=True)
class SignedGateAttestation:
    receipt: GateAttestationReceipt
    evidence: tuple[CallEvidence, ...]


def _check_gate_profile(scope: AttemptScope, snapshot: GateSnapshot, profile: RouteProfile) -> None:
    if (
        _GATE_ROUTES.get(scope.role) != (profile.model, profile.effort)
        or profile.verdict_path is None
        or snapshot.route_profile_sha256 != profile.sha256
    ):
        raise GatewayRefusal("unattestable gate route")


def _check_verdict(body: bytes, snapshot: GateSnapshot) -> None:
    verdict = _json_object(body)
    result = verdict.get("verdict")
    if (
        not isinstance(result, str)
        or result not in _VERDICTS
        or verdict.get("base") != snapshot.base
        or verdict.get("review_tree") != snapshot.review_tree
    ):
        raise GatewayRefusal("verdict is outside the admitted snapshot")


def _receipt_for(
    scope: AttemptScope,
    snapshot: GateSnapshot,
    profile: RouteProfile,
    evidence: Sequence[CallEvidence],
    verdict: bytes,
    verdict_request_id: str,
    key_id: str,
) -> GateAttestationReceipt:
    _check_gate_profile(scope, snapshot, profile)
    if not isinstance(verdict, bytes) or len(verdict) > profile.max_response_bytes:
        raise GatewayRefusal("invalid collected verdict size")
    _check_verdict(verdict, snapshot)
    verdict_sha256 = _sha256(verdict)
    seen: set[str] = set()
    calls = []
    designated = False
    for call in evidence:
        expected_effort = profile.provider_effort if profile.reported_effort_path is not None else None
        if (
            call.scope != scope
            or call.tree_oid != snapshot.review_tree
            or call.route_profile_sha256 != snapshot.route_profile_sha256
            or call.endpoint != profile.endpoint
            or call.provider_sent_model != profile.provider_model
            or call.provider_reported_model != profile.provider_model
            or call.provider_sent_effort != profile.provider_effort
            or call.provider_reported_effort != expected_effort
            or not _valid_id(call.provider_request_id)
            or call.provider_request_id in seen
            or not _matches(call.request_sha256, _SHA256)
            or not _matches(call.response_sha256, _SHA256)
            or not _safe_int(call.timestamp)
            or call.timestamp >= scope.expires_at
        ):
            raise GatewayRefusal("call evidence binding mismatch")
        seen.add(call.provider_request_id)
        calls.append(GateCall(call.provider_request_id, call.provider_reported_model, profile.effort, call.sha256))
        if call.provider_request_id == verdict_request_id:
            designated = call.verdict_sha256 == verdict_sha256
    if not designated or len(calls) > profile.max_calls:
        raise GatewayRefusal("designated call does not evidence the collected verdict")
    return GateAttestationReceipt(
        key_id=key_id,
        repo=scope.repo,
        job_id=scope.job_id,
        generation=scope.generation,
        role=scope.role,
        base=snapshot.base,
        review_tree=snapshot.review_tree,
        version_tuple_sha256=snapshot.version_tuple_sha256,
        verdict_sha256=verdict_sha256,
        verdict_request_id=verdict_request_id,
        calls=tuple(calls),
        signature="",
    )


def verify_gate_receipt(
    receipt: GateAttestationReceipt,
    *,
    public_keys: Mapping[str, Ed25519PublicKey],
    current_scope: AttemptScope,
    snapshot: GateSnapshot,
    profile: RouteProfile,
    evidence: Sequence[CallEvidence],
    verdict: bytes,
) -> None:
    """Verify the wire signature and rebind evidence to the coordinator's admission."""
    if type(receipt.schema_version) is not int or receipt.schema_version != 1 or not _valid_id(receipt.key_id):
        raise GatewayRefusal("invalid receipt schema or signing key ID")
    key = public_keys.get(receipt.key_id)
    if key is None or not _matches(receipt.signature, _SIGNATURE):
        raise GatewayRefusal("invalid receipt signature or signing key")
    try:
        signature = base64.urlsafe_b64decode(receipt.signature + "==")
        if _base64url(signature) != receipt.signature:
            raise GatewayRefusal("invalid receipt signature encoding")
        key.verify(signature, receipt._signed_bytes())
    except InvalidSignature:
        raise GatewayRefusal("invalid receipt signature") from None
    expected = _receipt_for(
        current_scope, snapshot, profile, evidence, verdict, receipt.verdict_request_id, receipt.key_id
    )
    if type(receipt.generation) is not int or replace(receipt, signature="") != expected:
        raise GatewayRefusal("gate receipt binding mismatch")


def _base64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


@dataclass(frozen=True, slots=True)
class _Credential:
    peer: SocketPeer
    token_sha256: str


@dataclass(slots=True)
class _Admission:
    scope: AttemptScope
    credentials: dict[Audience, _Credential]
    profile: RouteProfile
    profile_sha256: str
    snapshot: GateSnapshot | None
    revoked: bool = False
    sealed: bool = False
    started_calls: int = 0
    evidence: dict[int, CallEvidence] = field(default_factory=dict)


def _get_path(value: object, path: tuple[str | int, ...]) -> object:
    for part in path:
        if isinstance(part, str) and isinstance(value, dict):
            value = value.get(part)
        elif isinstance(part, int) and isinstance(value, list) and 0 <= part < len(value):
            value = value[part]
        else:
            return None
    return value


def _upstream_body(body: bytes, profile: RouteProfile) -> bytes:
    if not isinstance(body, bytes) or len(body) > profile.max_request_bytes:
        raise GatewayRefusal("request exceeds the pinned body limit")
    request = _json_object(body)
    if set(request) != {"model", "effort", "input"} or (request["model"], request["effort"]) != (
        profile.model,
        profile.effort,
    ):
        raise GatewayRefusal("request does not match the pinned route")
    provided = request["input"]
    if not isinstance(provided, dict) or not set(provided) <= set(profile.input_fields):
        raise GatewayRefusal("request does not match the pinned input schema")
    pending = list(provided.values())
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            if any(_override_key(key) for key in value):
                raise GatewayRefusal("request contains route or tool overrides")
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
        elif isinstance(value, float) and not math.isfinite(value):
            raise GatewayRefusal("invalid JSON number")
    effort: object = profile.provider_effort
    for part in reversed(profile.effort_path[1:]):
        effort = {part: effort}
    upstream = _json_bytes({**provided, profile.model_field: profile.provider_model, profile.effort_path[0]: effort})
    if len(upstream) > profile.max_request_bytes:
        raise GatewayRefusal("upstream request exceeds the pinned body limit")
    return upstream


def _call_evidence(state: _Admission, request: UpstreamRequest, reply: UpstreamReply, timestamp: int) -> CallEvidence:
    profile = state.profile
    if (
        not isinstance(reply, UpstreamReply)
        or not isinstance(reply.body, bytes)
        or len(reply.body) > profile.max_response_bytes
    ):
        raise GatewayRefusal("invalid provider response size")
    request_id = reply.provider_request_id
    if not _valid_id(request_id) or len(request_id) > 256:
        raise GatewayRefusal("missing provider request ID")
    sent = _json_object(request.body)
    sent_model = sent.get(profile.model_field)
    sent_effort = _get_path(sent, profile.effort_path)
    if (
        not isinstance(sent_model, str)
        or sent_model != profile.provider_model
        or not isinstance(sent_effort, str)
        or sent_effort != profile.provider_effort
    ):
        raise GatewayRefusal("actual upstream request does not prove the pinned model and effort")
    response = _json_object(reply.body)
    reported_model = _get_path(response, profile.reported_model_path)
    if not isinstance(reported_model, str) or reported_model != sent_model:
        raise GatewayRefusal("provider model evidence mismatch")
    reported_effort = None
    if profile.reported_effort_path is not None:
        observed_effort = _get_path(response, profile.reported_effort_path)
        if not isinstance(observed_effort, str) or observed_effort != sent_effort:
            raise GatewayRefusal("provider effort evidence mismatch")
        reported_effort = observed_effort
    verdict_sha256 = None
    if state.snapshot is not None and profile.verdict_path is not None:
        # A profile designates a JSON text field so artifact bytes remain exact.
        verdict = _get_path(response, profile.verdict_path)
        if isinstance(verdict, str):
            try:
                raw = verdict.encode("utf-8")
                _check_verdict(raw, state.snapshot)
            except (GatewayRefusal, UnicodeError):
                pass  # Intermediate calls may have no usable verdict.
            else:
                verdict_sha256 = _sha256(raw)
    return CallEvidence(
        scope=state.scope,
        tree_oid=state.snapshot.review_tree if state.snapshot else None,
        route_profile_sha256=state.profile_sha256,
        endpoint=request.endpoint,
        provider_request_id=request_id,
        provider_sent_model=sent_model,
        provider_sent_effort=sent_effort,
        provider_reported_model=reported_model,
        provider_reported_effort=reported_effort,
        request_sha256=_sha256(request.body),
        response_sha256=_sha256(reply.body),
        timestamp=timestamp,
        verdict_sha256=verdict_sha256,
    )


class EgressGateway:
    """The launcher's per-attempt admission and attestation authority.

    Accept adapters construct peers with SO_PEERCRED and select the admitted
    scope from listener state. The configured transport sends the exact body
    to the pinned endpoint with redirects disabled and enforces both limits.
    """

    def __init__(
        self,
        *,
        launcher_socket: SocketIdentity,
        signing_key: Ed25519PrivateKey,
        key_id: str,
        send: Callable[[UpstreamRequest], UpstreamReply],
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not _valid_id(key_id):
            raise GatewayRefusal("invalid signing key ID")
        self._launcher = SocketPeer(LAUNCHER_UID, launcher_socket)
        self._signing_key = signing_key
        self._key_id = key_id
        self._send = send
        self._clock = clock
        self._lock = Lock()
        self._admissions: dict[tuple[str, str, str, int, int], _Admission] = {}

    def _require_launcher(self, peer: SocketPeer) -> None:
        if peer != self._launcher:
            raise GatewayRefusal("launcher authority required")

    def _credential_hashes(self) -> set[str]:
        return {
            credential.token_sha256 for state in self._admissions.values() for credential in state.credentials.values()
        }

    def admit(
        self,
        scope: AttemptScope,
        *,
        launcher: SocketPeer,
        slot: int,
        egress_socket: SocketIdentity,
        a2a_socket: SocketIdentity,
        profile: RouteProfile,
        pinned_route_sha256: str,
        snapshot: GateSnapshot | None = None,
    ) -> AttemptTokens:
        self._require_launcher(launcher)
        uids = slot_uids(slot)
        sockets = {egress_socket, a2a_socket}
        if len(sockets) != 2 or self._launcher.listener in sockets:
            raise GatewayRefusal("attempt requires separate listeners for each audience")
        if profile.sha256 != pinned_route_sha256:
            raise GatewayRefusal("route profile pin mismatch")
        if scope.role in _GATE_ROUTES:
            if snapshot is None:
                raise GatewayRefusal("gate requires an admitted snapshot")
            _check_gate_profile(scope, snapshot, profile)
        elif snapshot is not None:
            raise GatewayRefusal("role is outside the gate allowlist")
        with self._lock:
            if self._clock() >= scope.expires_at or scope.identity in self._admissions:
                raise GatewayRefusal("expired or previously admitted attempt")
            for state in self._admissions.values():
                if not state.revoked and (
                    state.credentials[Audience.A2A].peer.uid == uids.a2a_uid
                    or (state.scope.repo, state.scope.lane_id) == (scope.repo, scope.lane_id)
                    or any(credential.peer.listener in sockets for credential in state.credentials.values())
                ):
                    raise GatewayRefusal("attempt listeners or lane already admitted")
            egress = secrets.token_urlsafe(32)
            a2a = secrets.token_urlsafe(32)
            egress_hash, a2a_hash = (_sha256(bearer.encode("ascii")) for bearer in (egress, a2a))
            if egress_hash == a2a_hash or {egress_hash, a2a_hash} & self._credential_hashes():
                raise GatewayRefusal("credential generation collision")
            uid = uids.writer_uid if scope.role == "writer" else uids.reviewer_uid
            credentials = {
                Audience.EGRESS: _Credential(SocketPeer(uid, egress_socket), egress_hash),
                Audience.A2A: _Credential(SocketPeer(uids.a2a_uid, a2a_socket), a2a_hash),
            }
            self._admissions[scope.identity] = _Admission(scope, credentials, profile, pinned_route_sha256, snapshot)
            return AttemptTokens(egress, a2a)

    def _lookup(self, scope: AttemptScope) -> _Admission:
        state = self._admissions.get(scope.identity)
        if state is None or state.scope != scope:
            raise GatewayRefusal("attempt binding mismatch")
        return state

    def _require_live(self, state: _Admission) -> None:
        if state.revoked or self._clock() >= state.scope.expires_at:
            raise GatewayRefusal("attempt is revoked or expired")

    def _authenticate(self, scope: AttemptScope, peer: SocketPeer, bearer: str, audience: Audience) -> _Admission:
        state = self._lookup(scope)
        self._require_live(state)
        if audience is Audience.EGRESS and state.sealed:
            raise GatewayRefusal("gate result is sealed")
        required = state.credentials[audience]
        if not _matches(bearer, _BEARER):
            raise GatewayRefusal("invalid attempt credential")
        hash_matches = hmac.compare_digest(_sha256(bearer.encode("ascii")), required.token_sha256)
        if not hash_matches or peer != required.peer:
            raise GatewayRefusal("invalid attempt credential or peer")
        return state

    def authenticate_a2a(self, scope: AttemptScope, *, peer: SocketPeer, bearer: str) -> None:
        """Check the requested attempt before the launcher dispatches or serves GetTask."""
        with self._lock:
            self._authenticate(scope, peer, bearer, Audience.A2A)

    def revoke(self, scope: AttemptScope, *, launcher: SocketPeer) -> None:
        self._require_launcher(launcher)
        with self._lock:
            self._lookup(scope).revoked = True

    def model_call(
        self,
        scope: AttemptScope,
        *,
        peer: SocketPeer,
        method: str,
        path: str,
        headers: Sequence[tuple[str, str]],
        body: bytes,
    ) -> bytes:
        """Handle the shim's operation after the listener parses HTTP framing."""
        if (method, path) != ("POST", "/v1/model-call"):
            raise GatewayRefusal("gateway operation is outside the allowlist")
        parsed: dict[str, str] = {}
        for name, value in headers:
            key = name.lower()
            if key not in {"authorization", "content-type"} or key in parsed:
                raise GatewayRefusal("unexpected or duplicate gateway header")
            parsed[key] = value
        authorization = parsed.get("authorization", "")
        if not authorization.startswith("Bearer ") or parsed.get("content-type") != "application/json":
            raise GatewayRefusal("gateway requires a bearer and JSON content type")
        with self._lock:
            state = self._authenticate(scope, peer, authorization.removeprefix("Bearer "), Audience.EGRESS)
            profile = state.profile
            if state.started_calls >= profile.max_calls:
                raise GatewayRefusal("attempt call limit reached")
            upstream = _upstream_body(body, profile)
            timeout = min(profile.timeout_ms / 1000, scope.expires_at - self._clock())
            if timeout <= 0:
                raise GatewayRefusal("attempt expired before upstream call")
            state.started_calls += 1
            sequence = state.started_calls
            request = UpstreamRequest(profile.endpoint, upstream, timeout, profile.max_response_bytes)
            deadline = time.monotonic() + timeout
        try:
            reply = self._send(request)
        except Exception:
            raise GatewayRefusal("provider transport failed") from None
        evidence = _call_evidence(state, request, reply, int(self._clock()))
        with self._lock:
            # Call admission and result publication each linearize against revoke.
            self._require_live(state)
            if time.monotonic() >= deadline:
                raise GatewayRefusal("provider deadline exceeded")
            # The provider ID is the only upstream string stored verbatim
            # without comparing it to a frozen profile value.
            hashes = self._credential_hashes()
            if any(
                _sha256(match[1].encode("ascii")) in hashes
                for match in _EMBEDDED_BEARER.finditer(evidence.provider_request_id)
            ):
                raise GatewayRefusal("provider request ID contains a bearer")
            if any(call.provider_request_id == evidence.provider_request_id for call in state.evidence.values()):
                raise GatewayRefusal("duplicate provider request ID")
            state.evidence[sequence] = evidence
            return reply.body

    def sign_gate(
        self,
        scope: AttemptScope,
        *,
        launcher: SocketPeer,
        snapshot: GateSnapshot,
        verdict: bytes,
        verdict_request_id: str,
    ) -> SignedGateAttestation:
        """After the launcher checks the mounted snapshot, seal exactly one gate result."""
        self._require_launcher(launcher)
        with self._lock:
            state = self._lookup(scope)
            self._require_live(state)
            if state.sealed:
                raise GatewayRefusal("gate result is sealed")
            if state.snapshot != snapshot or state.started_calls != len(state.evidence):
                raise GatewayRefusal("gate snapshot or complete call evidence is unavailable")
            evidence = tuple(state.evidence[index] for index in sorted(state.evidence))
            receipt = _receipt_for(scope, snapshot, state.profile, evidence, verdict, verdict_request_id, self._key_id)
            signature = _base64url(self._signing_key.sign(receipt._signed_bytes()))
            state.sealed = True
            return SignedGateAttestation(replace(receipt, signature=signature), evidence)

    def state_json(self) -> bytes:
        """Serialize the protected registry and call digests from a consistent view."""
        with self._lock:
            return _json_bytes(
                {
                    "attempts": [
                        {
                            "scope": asdict(state.scope),
                            "credentials": {audience: asdict(record) for audience, record in state.credentials.items()},
                            "route_profile_sha256": state.profile_sha256,
                            "revoked": state.revoked,
                            "sealed": state.sealed,
                            "started_calls": state.started_calls,
                            "evidence": [asdict(state.evidence[index]) for index in sorted(state.evidence)],
                        }
                        for _, state in sorted(self._admissions.items())
                    ],
                }
            )
