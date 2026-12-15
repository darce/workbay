"""Read the Variant B peer and canary ledger for readiness and Phase 2 eligibility."""

from __future__ import annotations

import fcntl
import http.client
import os
import socket
import stat
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .a2a_backend_adapter import (
    _MAX_BODY,
    _VERSION_HEADER,
    A2A_PROTOCOL_VERSION,
    A2AClient,
    A2APeerPin,
    A2ARouteRefusal,
    A2ATransportError,
    _decode,
    _object,
)
from .a2a_p1_canary_deploy import (
    _LOCK_POLL_SECONDS,
    CANARY_LOCK_FILE,
    DEFAULT_LOCK_TIMEOUT_SECONDS,
    DEFAULT_MIN_COMPLETED_RUNS,
    MAX_LOCK_TIMEOUT_SECONDS,
    CanaryAdmissionLedger,
    GraduationVerdict,
    PromotionIdentity,
    _positive_seconds,
    evaluate_phase2_graduation,
)
from .a2a_phase0_launcher import Phase0Refusal, _require_protected

if TYPE_CHECKING:
    from _typeshed import ReadableBuffer, WriteableBuffer

_MAX_TIMEOUT_SECONDS = 60.0


@dataclass(frozen=True, slots=True)
class A2AReadinessSnapshot:
    """Peer availability, promotion identity, and the ledger's graduation verdict."""

    status: str
    a2a_available: bool
    peer_verified: bool
    peer_error: str | None
    promotion: dict[str, str | int] | None
    soak_progress: dict[str, int]
    graduation_eligible: bool
    reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {"reasons": list(self.reasons)}


def _require_active_lock(fd: int, lock_path: Path) -> None:
    fd_stat = os.fstat(fd)
    path_stat = lock_path.lstat()
    owner = os.geteuid()
    if not os.path.samestat(fd_stat, path_stat) or any(
        not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != owner or info.st_mode & 0o077
        for info in (fd_stat, path_stat)
    ):
        raise A2ARouteRefusal("canary_ledger_unavailable")


class _ReadOnlyCanaryLedger(CanaryAdmissionLedger):
    """Give the existing evaluator its locked snapshot without provisioning or repairing files."""

    def __init__(self, root: str | os.PathLike[str], *, deadline: float, lock_timeout_seconds: float) -> None:
        super().__init__(root, lock_timeout_seconds=lock_timeout_seconds)
        self._deadline = deadline

    @contextmanager
    def locked(self, timeout_seconds: float | None = None) -> Iterator[None]:
        limit = (
            self._lock_timeout
            if timeout_seconds is None
            else _positive_seconds(timeout_seconds, MAX_LOCK_TIMEOUT_SECONDS, "lock timeout")
        )
        deadline = min(self._deadline, time.monotonic() + limit)
        lock_path = self.root / CANARY_LOCK_FILE
        try:
            if self.root.resolve(strict=True) != self.root:
                raise Phase0Refusal("state directory must be canonical")
            _require_protected(self.root.stat())
            fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
        except (OSError, RuntimeError, ValueError) as exc:
            raise A2ARouteRefusal("canary_ledger_unavailable") from exc
        try:
            _require_active_lock(fd, lock_path)
            while time.monotonic() < deadline:
                try:
                    fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    remaining = deadline - time.monotonic()
                    if remaining > 0:
                        time.sleep(min(_LOCK_POLL_SECONDS, remaining))
            else:
                _require_active_lock(fd, lock_path)
                raise A2ARouteRefusal("canary_ledger_lock_timeout")
            # flock follows the opened inode even when the ledger path changes.
            _require_active_lock(fd, lock_path)
            try:
                yield
            finally:
                _require_active_lock(fd, lock_path)
        except OSError as exc:
            raise A2ARouteRefusal("canary_ledger_unavailable") from exc
        finally:
            os.close(fd)

    def _flip_toggle(self, rollback: Mapping[str, Any], promotion: Any, generation: int) -> None:
        # The ledger already projects a pending close into its effective toggle
        # when publication is unavailable. Keep that projection in memory.
        raise A2ARouteRefusal("canary_toggle_unavailable")


class _DeadlineSocket(socket.socket):
    def __init__(self, family: socket.AddressFamily, *, deadline: float) -> None:
        super().__init__(family)
        self._deadline = deadline

    def set_remaining_timeout(self) -> None:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("A2A discovery deadline exceeded")
        self.settimeout(remaining)

    def sendall(self, data: ReadableBuffer, flags: int = 0, /) -> None:
        self.set_remaining_timeout()
        super().sendall(data, flags)

    def recv(self, bufsize: int, flags: int = 0, /) -> bytes:
        self.set_remaining_timeout()
        return super().recv(bufsize, flags)

    def recv_into(self, buffer: WriteableBuffer, nbytes: int = 0, flags: int = 0, /) -> int:
        # The socket's makefile() reads headers and bodies through recv_into().
        self.set_remaining_timeout()
        return super().recv_into(buffer, nbytes, flags)


class _DeadlineHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: Path | None, port: int | None, *, deadline: float) -> None:
        super().__init__("127.0.0.1" if socket_path is None else "localhost", port)
        self._address = (self.host, self.port) if socket_path is None else str(socket_path)
        self._deadline = deadline

    def connect(self) -> None:
        family = socket.AF_UNIX if isinstance(self._address, str) else socket.AF_INET
        sock = _DeadlineSocket(family, deadline=self._deadline)
        self.sock = sock
        sock.set_remaining_timeout()
        sock.connect(self._address)


class _DiscoveryClient(A2AClient):
    """Bound discovery I/O while retaining the client's endpoint and Agent Card checks."""

    def _request(
        self, method: str, path: str, deadline: float, *, bearer: str | None = None, body: bytes | None = None
    ) -> tuple[dict[str, Any], int]:
        if method != "GET" or bearer is not None or body is not None:
            raise A2ATransportError("A2A readiness supports discovery only")
        conn = _DeadlineHTTPConnection(self._socket_path, self._port, deadline=deadline)
        try:
            conn.request(method, path, headers={"Accept": "application/json"})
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
                return _object(_decode(payload)), response.status
        except (ValueError, RecursionError, OSError, http.client.HTTPException):
            raise A2ATransportError("A2A HTTP request or response failed") from None
        finally:
            conn.close()


def _discover_peer(
    endpoint: str | None, pin: A2APeerPin | None, timeout_seconds: float, *, deadline: float
) -> str | None:
    if not endpoint or pin is None:
        return "A2A endpoint and peer pin are required"
    if pin.a2a_protocol_version != A2A_PROTOCOL_VERSION:
        return "A2A peer pin uses an unsupported protocol version"
    if timeout_seconds <= 0:
        return "A2A discovery deadline exceeded"
    try:
        client = _DiscoveryClient(endpoint, pin=pin, timeout=timeout_seconds)
        client.discover(deadline=deadline)
    except A2ATransportError as exc:
        return str(exc)
    except ValueError:
        return "Invalid A2A endpoint. Expected a pinned loopback or Unix /a2a URL."
    if time.monotonic() >= deadline:
        return "A2A discovery deadline exceeded"
    return None


def _promotion_fields(verdict: GraduationVerdict) -> dict[str, str | int] | None:
    if (
        verdict.promotion_id is None
        or verdict.promotion_generation is None
        or verdict.version_tuple_sha256 is None
        or verdict.cohort_sha256 is None
    ):
        return None
    return PromotionIdentity(
        promotion_id=verdict.promotion_id,
        promotion_generation=verdict.promotion_generation,
        version_tuple_sha256=verdict.version_tuple_sha256,
        cohort_sha256=verdict.cohort_sha256,
    ).execution_binding()


def _readiness_status(verdict: GraduationVerdict, peer_verified: bool) -> str:
    if verdict.killswitch_active or "canary_rolled_back" in verdict.reasons:
        return "rolled_back"
    if "canary_ledger_missing" in verdict.reasons or "canary_not_promoted" in verdict.reasons:
        return "not_promoted"
    if not peer_verified or verdict.promotion_id is None:
        return "degraded"
    return "ready_for_phase2" if verdict.eligible else "canary_active"


def _probe(
    ledger_dir: str | os.PathLike[str] | None,
    *,
    endpoint: str | None,
    pin: A2APeerPin | None,
    min_completed_runs: int,
    max_rollback_events: int,
    timeout_seconds: float,
    peer_config_error: str | None = None,
) -> A2AReadinessSnapshot:
    deadline = time.monotonic() + _positive_seconds(timeout_seconds, _MAX_TIMEOUT_SECONDS, "readiness timeout")
    soak_progress = {
        "completed_runs": 0,
        "min_completed_runs": min_completed_runs,
        "active_leases": 0,
        "rollback_events": 0,
        "max_rollback_events": max_rollback_events,
    }
    if ledger_dir is None:
        return A2AReadinessSnapshot(
            status="unconfigured",
            a2a_available=False,
            peer_verified=False,
            peer_error=None,
            promotion=None,
            soak_progress=soak_progress,
            graduation_eligible=False,
            reasons=("a2a_canary_not_configured",),
        )

    # Discover before reading admission so that a rollback during the GET is
    # reflected in the report. No network wait holds the ledger lock.
    peer_error = peer_config_error or _discover_peer(
        endpoint, pin, max(0.0, deadline - time.monotonic()), deadline=deadline
    )
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        reasons = ("canary_ledger_unavailable", "a2a_probe_budget_exhausted")
        return A2AReadinessSnapshot(
            status="degraded",
            a2a_available=False,
            peer_verified=peer_error is None,
            peer_error=peer_error,
            promotion=None,
            soak_progress=soak_progress,
            graduation_eligible=False,
            reasons=reasons + (("a2a_peer_unverified",) if peer_error is not None else ()),
        )
    ledger = _ReadOnlyCanaryLedger(
        ledger_dir, deadline=deadline, lock_timeout_seconds=min(DEFAULT_LOCK_TIMEOUT_SECONDS, remaining)
    )
    verdict = evaluate_phase2_graduation(
        ledger_dir,
        ledger=ledger,
        min_completed_runs=min_completed_runs,
        max_rollback_events=max_rollback_events,
    )
    if (
        peer_error is None
        and pin is not None
        and verdict.version_tuple_sha256 is not None
        and pin.version_tuple_sha256 != verdict.version_tuple_sha256
    ):
        peer_error = "A2A peer pin does not match the promoted version tuple"
    peer_verified = peer_error is None
    status = _readiness_status(verdict, peer_verified)
    soak_progress.update(
        completed_runs=verdict.completed_runs,
        active_leases=verdict.active_leases,
        rollback_events=verdict.rollback_events,
    )
    return A2AReadinessSnapshot(
        status=status,
        a2a_available=status in ("ready_for_phase2", "canary_active"),
        peer_verified=peer_verified,
        peer_error=peer_error,
        promotion=_promotion_fields(verdict),
        soak_progress=soak_progress,
        graduation_eligible=verdict.eligible,
        reasons=verdict.reasons + (("a2a_peer_unverified",) if peer_error is not None else ()),
    )


def probe_a2a_canary_readiness(
    ledger_dir: str | os.PathLike[str] | None = None,
    *,
    endpoint: str | None = None,
    pin: A2APeerPin | None = None,
    min_completed_runs: int = DEFAULT_MIN_COMPLETED_RUNS,
    max_rollback_events: int = 0,
    timeout_seconds: float = 3.0,
) -> A2AReadinessSnapshot:
    """Check the pinned peer with discovery only and report the current ledger snapshot."""
    return _probe(
        ledger_dir,
        endpoint=endpoint,
        pin=pin,
        min_completed_runs=min_completed_runs,
        max_rollback_events=max_rollback_events,
        timeout_seconds=timeout_seconds,
    )


def probe_a2a_from_env(
    env: Mapping[str, str] = os.environ,
    *,
    min_completed_runs: int = DEFAULT_MIN_COMPLETED_RUNS,
    max_rollback_events: int = 0,
    timeout_seconds: float = 3.0,
) -> A2AReadinessSnapshot:
    """Read WORKBAY_A2A_CANARY_LEDGER_DIR and the WORKBAY_A2A_* peer settings.

    Set WORKBAY_A2A_ENDPOINT, WORKBAY_A2A_SERVER_ID and
    WORKBAY_A2A_VERSION_TUPLE_SHA256 to verify the peer. The optional
    WORKBAY_A2A_PROTOCOL_VERSION defaults to the adapter's protocol version.
    """
    ledger_dir = env.get("WORKBAY_A2A_CANARY_LEDGER_DIR") or None
    endpoint = env.get("WORKBAY_A2A_ENDPOINT")
    server_id = env.get("WORKBAY_A2A_SERVER_ID")
    tuple_sha256 = env.get("WORKBAY_A2A_VERSION_TUPLE_SHA256")
    protocol_version = env.get("WORKBAY_A2A_PROTOCOL_VERSION", A2A_PROTOCOL_VERSION)
    pin = None
    peer_config_error = None
    if ledger_dir is not None and server_id and tuple_sha256:
        try:
            pin = A2APeerPin(server_id, tuple_sha256, protocol_version)
        except ValueError as exc:
            peer_config_error = str(exc)
    return _probe(
        ledger_dir,
        endpoint=endpoint,
        pin=pin,
        min_completed_runs=min_completed_runs,
        max_rollback_events=max_rollback_events,
        timeout_seconds=timeout_seconds,
        peer_config_error=peer_config_error,
    )
