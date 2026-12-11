"""A2A Phase 1 bounded canary cohort and instant rollback to detached SSH.

ADR-010 Decision D3 gate 5 (Decision #54709) admits a bounded cohort to the
a2a-remote route only after the release owner seals the Phase 0 evidence.
Every other dispatch, and every dispatch after a rollback, keeps detached SSH.

- CanaryCohortPolicy is opt-in. Its default (enabled=False) admits nothing
  ([API-09] Don't change it, add it). An enabled cohort names explicit
  backend, model and lane-kind allowlists and a hard max_in_flight cap.
- The AGY ToS red line is structural. A cohort naming agy-remote cannot be
  built, and every dispatch passes check_egress_credential_route for the
  egress gateway transport first ([SECD-01] State the protection model first).
- check_promotion verifies every Phase 0 prerequisite before promotion: the
  13/13 matrix receipt with Row 3's slot UID proof, the qualified Variant B
  benchmark or waiver report, active observed token telemetry and the release
  owner's Ed25519 seal over the bound digests and sign-off ([RLSE-07] Scale
  rollouts gradually).
- The sealed cohort includes the lease TTL, which must cover the signed drain
  deadline. Relaxing the TTL, like widening the cohort, needs a new seal.
- CanaryAdmissionLedger closes w1-a2a Gate R2 NB5. It counts live leases and
  records a new one inside one fcntl.flock critical section with a bounded
  lock deadline, so racing threads and processes never exceed max_in_flight
  ([CON-11] Atomicity violation (check-then-act), [RES-02] Timeout on every
  blocking call). It enforces the sealed cohort recorded at promotion: its
  backends, its TTL and the lower of the caller's and the sealed cap (NB-4).
- A lease holds its slot until it is released, its owner exits or the host
  reboots. An expired lease whose owner is alive is overdue: it keeps its
  slot and the drain report names it. Admission refuses an owner PID that is
  out of range or not alive.
- rollback_to_detached_ssh flips the canary toggle file to rolled_back with
  its reason, timestamp and a digest-bound drain receipt. The same lock
  serializes it with admission, so no dispatch is admitted after it returns.
  If a wedged holder keeps the lock past a bounded wait, it publishes a
  separate kill-switch file, then flips the toggle anyway. The receipt
  records lock_acquired false. Active slots keep running and drain by
  release ([RLSE-08] Rollback written before ship).
- Admission checks the kill-switch and the toggle. A kill-switch closes
  admission whatever a wedged promotion later writes to the toggle. Only a
  fresh promotion that observed that exact kill-switch clears it ([CON-05]
  Lost update).

The canary toggle is binary (rolled_back true or false). It adds no state
machine beyond the declared A2A contracts. Every refusal names its reason and
routes to detached SSH ([SECD-05] Fail-safe defaults; [AGT-10] Degrade loudly).

Run ``python -m workbay_orchestrator_mcp.orchestration.a2a_p1_canary_deploy``
for the operator CLI.
"""

from __future__ import annotations

import argparse
import base64
import binascii
import fcntl
import hashlib
import json
import math
import os
import re
import stat
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from . import a2a_adversarial_matrix as matrix
from . import a2a_phase0_benchmark as bench
from .a2a_backend_adapter import (
    _BACKEND_NAME,
    AGY_REMOTE_BACKEND,
    API_KEY_CREDENTIAL,
    DETACHED_SSH_ROUTE,
    A2ACanaryDecision,
    A2ACanaryPolicy,
    A2ARouteRefusal,
    CanarySlotLease,
    canary_policy_refusal,
    select_canary_route,
)
from .a2a_phase0_launcher import SLOT_COUNT, Phase0Refusal, _prepare_state_file

CANARY_TOGGLE_FILE = "canary-state.json"
CANARY_LEDGER_FILE = "canary-ledger.json"
CANARY_LOCK_FILE = "canary.lock"
CANARY_KILLSWITCH_FILE = "canary-rollback-killswitch.json"
DEFAULT_LOCK_TIMEOUT_SECONDS = 2.0
DEFAULT_LEASE_TTL_SECONDS = 4 * 3600.0
MAX_LEASE_TTL_SECONDS = 24 * 3600.0
MAX_LOCK_TIMEOUT_SECONDS = 60.0
# Rollback waits longer than admission for the lock, then flips regardless.
ROLLBACK_LOCK_TIMEOUT_SECONDS = 10.0
MAX_DRAIN_DEADLINE_SECONDS = 24 * 3600
# os.kill takes a C pid_t. A larger PID would raise OverflowError instead of naming a process.
MAX_OWNER_PID = 2**31 - 1
ROW3_NAME = "Concurrent lanes"
SCENARIO_COUNT = 13

_SCHEMA = 1
_LOCK_POLL_SECONDS = 0.002
_MAX_FILE_BYTES = 1024 * 1024
_PROMOTION_DOMAIN = b"workbay.a2a.p1.canary.promotion.v1\n"
_BOOT_ID = Path("/proc/sys/kernel/random/boot_id")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_LEASE_ID = re.compile(r"[0-9a-f]{32}")
_KEY_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_SIGNATURE = re.compile(r"[A-Za-z0-9_-]{86}")
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}")
_LANE_KIND = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_LEASE_FIELDS = frozenset({"lease_id", "backend", "pid", "boot_id", "acquired_at", "expires_at"})
_TOGGLE_FIELDS = frozenset({"schema_version", "rolled_back", "promotion", "rollback"})
_KILLSWITCH_FIELDS = frozenset({"schema_version", "killswitch_id", "rolled_back", "rollback"})
_COHORT_FIELDS = frozenset({"backends", "models", "lane_kinds", "max_in_flight", "lease_ttl_seconds"})
# Every way reading launcher-custody state can fail. Rollback records these as unverified, never raises them.
_UNVERIFIED = (A2ARouteRefusal, OSError, ValueError, OverflowError, RecursionError)
# A locked flip that could not complete. Rollback then publishes the kill-switch without the lock.
_LOCK_FAILURES = frozenset({"canary_ledger_lock_timeout", "canary_ledger_unavailable", "canary_toggle_unavailable"})
_POLICY_FIELDS = frozenset(
    {"enabled", "backends", "models", "lane_kinds", "max_in_flight", "lease_ttl_seconds", "lock_timeout_seconds"}
)
_SIGN_OFF_FIELDS = frozenset({"release_owner", "canary_owner", "drain_deadline_seconds", "rollback_trigger"})
_TELEMETRY_FIELDS = frozenset({"token_telemetry", "tokens_observed", "version_tuple_sha256"})
_EVIDENCE_FIELDS = frozenset({"matrix_report", "benchmark_report", "token_telemetry", "sign_off", "seal"})
_ROW_FIELDS = (
    "row_id",
    "name",
    "positive_control_passed",
    "adversarial_refused_or_recovered",
    "disconfirmer_triggered",
    "proof_artifact",
)


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha256(value: object) -> str:
    return hashlib.sha256(_canonical(value)).hexdigest()


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def _reject_constant(_: str) -> None:
    raise ValueError("non-finite JSON number")


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("non-finite JSON number")
    return value


def _loads(data: bytes, refusal: str = "canary_ledger_unverified") -> object:
    """Strict JSON: unique fields and finite numbers only (1e400 is refused). Any failure is a named refusal."""
    try:
        return json.loads(
            data, object_pairs_hook=_unique_fields, parse_constant=_reject_constant, parse_float=_finite_float
        )
    except (ValueError, OverflowError, RecursionError) as exc:
        raise A2ARouteRefusal(refusal) from exc


def _names(value: object, pattern: re.Pattern[str], what: str) -> frozenset[str]:
    if isinstance(value, str) or not isinstance(value, (frozenset, set, tuple, list)):
        raise ValueError(f"canary {what} must be a collection of names")
    names = frozenset(value)
    if any(not isinstance(name, str) or not pattern.fullmatch(name) for name in names):
        raise ValueError(f"invalid canary {what}")
    return names


def _positive_seconds(value: object, maximum: float, what: str) -> float:
    try:
        finite = not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)
    except OverflowError:  # An int too large for a float.
        finite = False
    if not finite:
        raise ValueError(f"canary {what} must be a finite number of seconds")
    if not 0 < value <= maximum:
        raise ValueError(f"canary {what} must be within (0, {maximum}] seconds")
    return float(value)


def _text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip()) and len(value) <= 512 and value.isprintable()


def _valid_pid(pid: object) -> bool:
    return type(pid) is int and 0 < pid <= MAX_OWNER_PID


def _pid_alive(pid: int) -> bool:
    """Whether pid names a live process. A process owned by another user is alive.

    Total: a PID out of range, or one the kernel cannot check, raises the
    canary_load_unverified refusal, never OverflowError ([SECD-05]).
    """
    if not _valid_pid(pid):
        raise A2ARouteRefusal("canary_load_unverified")
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (OverflowError, ValueError, OSError) as exc:
        raise A2ARouteRefusal("canary_load_unverified") from exc
    return True


def _current_boot_id() -> str:
    try:
        return _BOOT_ID.read_text(encoding="ascii").strip()
    except OSError:
        return ""


# --- Cohort policy ----------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CanaryCohortPolicy:
    """The bounded Phase 1 cohort. Disabled by default, so every dispatch keeps detached SSH."""

    enabled: bool = False
    backends: frozenset[str] = frozenset()
    models: frozenset[str] = frozenset()
    lane_kinds: frozenset[str] = frozenset()
    max_in_flight: int = 1
    lease_ttl_seconds: float = DEFAULT_LEASE_TTL_SECONDS
    lock_timeout_seconds: float = DEFAULT_LOCK_TIMEOUT_SECONDS

    def __post_init__(self) -> None:
        if type(self.enabled) is not bool:
            raise ValueError("canary enabled must be a boolean")
        backends = _names(self.backends, _BACKEND_NAME, "backends")
        if AGY_REMOTE_BACKEND in backends:
            # ADR-010 Decision D3 gate 6: agy OAuth traffic never enters the egress gateway.
            raise A2ARouteRefusal("agy_oauth_egress_gateway_forbidden")
        object.__setattr__(self, "backends", backends)
        object.__setattr__(self, "models", _names(self.models, _MODEL, "models"))
        object.__setattr__(self, "lane_kinds", _names(self.lane_kinds, _LANE_KIND, "lane kinds"))
        if type(self.max_in_flight) is not int or not 0 < self.max_in_flight <= SLOT_COUNT:
            raise ValueError(f"canary max_in_flight must be between 1 and {SLOT_COUNT} slots")
        ttl = _positive_seconds(self.lease_ttl_seconds, MAX_LEASE_TTL_SECONDS, "lease TTL")
        lock = _positive_seconds(self.lock_timeout_seconds, MAX_LOCK_TIMEOUT_SECONDS, "lock timeout")
        object.__setattr__(self, "lease_ttl_seconds", ttl)
        object.__setattr__(self, "lock_timeout_seconds", lock)
        if self.enabled and not (self.backends and self.models and self.lane_kinds):
            raise ValueError("an enabled canary names explicit backend, model and lane-kind allowlists")

    @classmethod
    def from_mapping(cls, data: object) -> CanaryCohortPolicy:
        if not isinstance(data, Mapping) or not set(data) <= _POLICY_FIELDS:
            raise ValueError("unexpected canary policy fields")
        values = dict(data)
        for key in ("backends", "models", "lane_kinds"):
            if key in values:
                if not isinstance(values[key], list):
                    raise ValueError(f"canary {key} must be a JSON list")
                values[key] = frozenset(values[key])
        return cls(**values)

    def to_mapping(self) -> dict[str, Any]:
        """The JSON config form that from_mapping reads back."""
        return {"enabled": self.enabled, **self.cohort(), "lock_timeout_seconds": self.lock_timeout_seconds}

    @property
    def adapter_policy(self) -> A2ACanaryPolicy:
        """The adapter's cohort view. Only an enabled policy has one."""
        if not self.enabled:
            raise A2ARouteRefusal("canary_disabled")
        return A2ACanaryPolicy(self.backends, self.max_in_flight)

    def cohort(self) -> dict[str, Any]:
        """The fields the release owner signs off on. Widening or relaxing any of them needs a new seal.

        The ledger enforces the sealed backends, max_in_flight and lease TTL
        recorded at promotion, not the caller's copy.
        """
        return {
            "backends": sorted(self.backends),
            "models": sorted(self.models),
            "lane_kinds": sorted(self.lane_kinds),
            "max_in_flight": self.max_in_flight,
            "lease_ttl_seconds": self.lease_ttl_seconds,
        }

    @property
    def cohort_sha256(self) -> str:
        return _sha256(self.cohort())


@dataclass(frozen=True, slots=True)
class CanaryDispatch:
    backend: str
    credential: str
    model: str
    lane_kind: str
    degraded: bool = False


# --- Atomic admission ledger (NB5) ------------------------------------------------------------


def _read_bounded(fd: int) -> bytes:
    chunks: list[bytes] = []
    size = 0
    while size <= _MAX_FILE_BYTES:
        chunk = os.read(fd, _MAX_FILE_BYTES + 1 - size)
        if not chunk:
            break
        chunks.append(chunk)
        size += len(chunk)
    return b"".join(chunks)


def _read_private(path: Path, refusal: str, *, single_link: bool = True) -> tuple[bytes, os.stat_result] | None:
    """Read a launcher-custody file without following links or blocking on a FIFO. Absent is None."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise A2ARouteRefusal(refusal) from exc
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or (single_link and info.st_nlink != 1)
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
        ):
            raise A2ARouteRefusal(refusal)
        data = _read_bounded(fd)
    except OSError as exc:
        raise A2ARouteRefusal(refusal) from exc
    finally:
        os.close(fd)
    if len(data) > _MAX_FILE_BYTES:
        raise A2ARouteRefusal(refusal)
    return data, info


def _read_private_json(path: Path, refusal: str) -> tuple[dict[str, Any] | None, bytes | None]:
    """Read a launcher-custody JSON object without following links. Absent is (None, None)."""
    opened = _read_private(path, refusal)
    if opened is None:
        return None, None
    data = opened[0]
    payload = _loads(data, refusal)
    if not isinstance(payload, dict) or payload.get("schema_version") != _SCHEMA:
        raise A2ARouteRefusal(refusal)
    return payload, data


def _fsync_directory(path: Path) -> None:
    directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def _write_temporary(path: Path, payload: Mapping[str, Any]) -> Path:
    """Write payload to a new private sibling of path (O_CREAT | O_EXCL) and fsync it."""
    data = _canonical(payload) + b"\n"
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
    except BaseException:
        with suppress(FileNotFoundError):
            temporary.unlink()
        raise
    return temporary


def _replace_private_json(
    path: Path, payload: Mapping[str, Any], *, before_replace: Callable[[], None] | None = None
) -> None:
    """Replace path with payload by rename, so readers see the old or the new file whole.

    before_replace runs after the new content is durable and immediately
    before the rename. If it raises, path is left untouched.
    """
    temporary = _write_temporary(path, payload)
    try:
        if before_replace is not None:
            before_replace()
        os.replace(temporary, path)
    except BaseException:
        with suppress(FileNotFoundError):
            temporary.unlink()
        raise
    _fsync_directory(path.parent)


def _publish_private_json(path: Path, payload: Mapping[str, Any]) -> None:
    """Publish payload at path under a fresh inode, complete and durable before its name appears.

    The first publication is an exclusive hard link, which never clobbers.
    If a prior file exists, an atomic rename supersedes it. Either way the
    name moves to a new inode with new content, which a promotion that
    observed the prior file can tell apart.
    """
    temporary = _write_temporary(path, payload)
    try:
        try:
            os.link(temporary, path)
        except FileExistsError:
            os.replace(temporary, path)
    finally:
        with suppress(FileNotFoundError):
            temporary.unlink()
    _fsync_directory(path.parent)


def _lease_record(value: object) -> dict[str, Any]:
    if (
        not isinstance(value, dict)
        or set(value) != _LEASE_FIELDS
        or not isinstance(value["lease_id"], str)
        or not _LEASE_ID.fullmatch(value["lease_id"])
        or not isinstance(value["backend"], str)
        or not _BACKEND_NAME.fullmatch(value["backend"])
        or not _valid_pid(value["pid"])
        or not isinstance(value["boot_id"], str)
        or any(type(value[key]) is not float or not math.isfinite(value[key]) for key in ("acquired_at", "expires_at"))
    ):
        raise A2ARouteRefusal("canary_ledger_unverified")
    return value


def _lease(record: Mapping[str, Any]) -> CanarySlotLease:
    return CanarySlotLease(record["lease_id"], record["backend"], record["pid"], record["expires_at"])


def _sealed_cohort(payload: Mapping[str, Any]) -> CanaryCohortPolicy:
    """Rebuild the cohort a recorded promotion payload sealed, checked against its bound digest."""
    cohort = payload.get("cohort")
    try:
        if (
            not isinstance(cohort, dict)
            or set(cohort) != _COHORT_FIELDS
            or payload.get("cohort_sha256") != _sha256(cohort)
        ):
            raise ValueError("sealed cohort does not match its digest")
        sealed = CanaryCohortPolicy.from_mapping({**cohort, "enabled": True})
        if sealed.cohort() != cohort:
            raise ValueError("sealed cohort is not canonical")
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise A2ARouteRefusal("canary_toggle_unverified") from exc
    return sealed


_KillSwitchIdentity = tuple[int, int, str]


def _acknowledged(toggle: Mapping[str, Any] | None, identity: _KillSwitchIdentity) -> bool:
    """Whether the toggle's open promotion observed, and so cleared, exactly this kill-switch."""
    promotion = toggle.get("promotion") if toggle is not None and toggle.get("rolled_back") is False else None
    return isinstance(promotion, dict) and promotion.get("cleared_killswitch_sha256") == identity[2]


class CanaryAdmissionLedger:
    """fcntl.flock-guarded canary slot ledger: atomic check-and-reserve (w1-a2a Gate R2 NB5).

    One exclusive lock on a dedicated lock file serializes reserve, release,
    promotion and rollback across threads and processes. Each holder opens its
    own descriptor, so threads of one process contend as processes do.
    Acquisition polls LOCK_NB until a bounded deadline, then refuses. Data
    files are replaced by rename, never rewritten in place.

    Reservations require an unrolled-back promotion of this ledger's cohort
    (cohort_sha256) and no live kill-switch. The ledger enforces the sealed
    cohort recorded in the toggle: its backends, its lease TTL and the lower
    of the caller's and the sealed max_in_flight (NB-4). The owner PID must be
    in range and alive at admission.

    A lease records its owner PID, the boot ID and a CLOCK_MONOTONIC expiry,
    which every process on the host shares. A lease holds its slot until it is
    released, its owner exits or the host reboots. Expiry never evicts a live
    owner. It only marks the lease overdue, and the drain report names it.
    """

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        cohort_sha256: str | None = None,
        lock_timeout_seconds: float = DEFAULT_LOCK_TIMEOUT_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        pid_alive: Callable[[int], bool] = _pid_alive,
        boot_id: str | None = None,
    ) -> None:
        if cohort_sha256 is not None and (not isinstance(cohort_sha256, str) or not _SHA256.fullmatch(cohort_sha256)):
            raise ValueError("canary cohort digest must be a SHA-256 hex digest")
        self.root = Path(os.path.abspath(root))
        self._cohort_sha256 = cohort_sha256
        self._lock_timeout = _positive_seconds(lock_timeout_seconds, MAX_LOCK_TIMEOUT_SECONDS, "lock timeout")
        self._clock = clock
        self._pid_alive = pid_alive
        self._boot_id = _current_boot_id() if boot_id is None else boot_id

    @property
    def toggle_path(self) -> Path:
        return self.root / CANARY_TOGGLE_FILE

    @property
    def ledger_path(self) -> Path:
        return self.root / CANARY_LEDGER_FILE

    @property
    def killswitch_path(self) -> Path:
        return self.root / CANARY_KILLSWITCH_FILE

    @contextmanager
    def locked(self, timeout_seconds: float | None = None) -> Iterator[None]:
        """Hold the exclusive ledger lock, or raise A2ARouteRefusal at the deadline [RES-02]."""
        limit = (
            self._lock_timeout
            if timeout_seconds is None
            else _positive_seconds(timeout_seconds, MAX_LOCK_TIMEOUT_SECONDS, "lock timeout")
        )
        path = self.root / CANARY_LOCK_FILE
        try:
            _prepare_state_file(path)
            fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC)
        except (OSError, Phase0Refusal) as exc:
            raise A2ARouteRefusal("canary_ledger_unavailable") from exc
        try:
            deadline = time.monotonic() + limit
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise A2ARouteRefusal("canary_ledger_lock_timeout") from None
                    time.sleep(_LOCK_POLL_SECONDS)
            try:
                yield
            finally:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def _toggle(self) -> tuple[dict[str, Any] | None, bytes | None]:
        payload, raw = _read_private_json(self.toggle_path, "canary_toggle_unverified")
        if payload is None:
            return None, None
        if (
            set(payload) != _TOGGLE_FIELDS
            or type(payload["rolled_back"]) is not bool
            or not isinstance(payload["promotion"], (dict, type(None)))
            or not isinstance(payload["rollback"], (dict, type(None)))
            or (payload["rolled_back"] and payload["rollback"] is None)
        ):
            raise A2ARouteRefusal("canary_toggle_unverified")
        return payload, raw

    def _killswitch(self) -> tuple[dict[str, Any] | None, _KillSwitchIdentity | None]:
        """The forced-rollback kill-switch and its (device, inode, content digest) identity, or (None, None).

        An entry that is a link, not a private regular file, unreadable or not
        a verified drain receipt raises canary_ledger_unverified, so it closes
        admission too ([SECD-05]).
        """
        opened = _read_private(self.killswitch_path, "canary_ledger_unverified", single_link=False)
        if opened is None:
            return None, None
        data, info = opened
        payload = _loads(data, "canary_ledger_unverified")
        if (
            not isinstance(payload, dict)
            or set(payload) != _KILLSWITCH_FIELDS
            or payload["schema_version"] != _SCHEMA
            or not isinstance(payload["killswitch_id"], str)
            or not _LEASE_ID.fullmatch(payload["killswitch_id"])
        ):
            raise A2ARouteRefusal("canary_ledger_unverified")
        try:
            verify_drain_receipt(payload)
        except A2ARouteRefusal as exc:
            raise A2ARouteRefusal("canary_ledger_unverified") from exc
        return payload, (info.st_dev, info.st_ino, hashlib.sha256(data).hexdigest())

    def _killswitch_identity(self) -> _KillSwitchIdentity | None:
        return self._killswitch()[1]

    def _admission(self) -> CanaryCohortPolicy:
        """The sealed cohort admission enforces, or raise naming why admission is closed. Hold the lock.

        Checks the kill-switch file and the toggle file. Either one closes
        admission on its own, so a toggle a wedged promotion rewrote cannot
        reopen it while a kill-switch it never observed exists.
        """
        killswitch, identity = self._killswitch()
        toggle, _ = self._toggle()
        if toggle is not None and toggle["rolled_back"]:
            raise A2ARouteRefusal("canary_rolled_back")
        if killswitch is not None and identity is not None and not _acknowledged(toggle, identity):
            raise A2ARouteRefusal("canary_rolled_back")
        if toggle is None or toggle["promotion"] is None:
            raise A2ARouteRefusal("canary_not_promoted")
        promotion = toggle["promotion"]
        payload = promotion.get("payload")
        if not isinstance(payload, dict) or promotion.get("payload_sha256") != _sha256(payload):
            raise A2ARouteRefusal("canary_toggle_unverified")
        if self._cohort_sha256 is None or payload.get("cohort_sha256") != self._cohort_sha256:
            raise A2ARouteRefusal("canary_cohort_not_promoted")
        return _sealed_cohort(payload)

    def _leases(self) -> list[dict[str, Any]]:
        payload, _ = _read_private_json(self.ledger_path, "canary_ledger_unverified")
        if payload is None:
            return []
        if set(payload) != {"schema_version", "leases"} or not isinstance(payload["leases"], list):
            raise A2ARouteRefusal("canary_ledger_unverified")
        leases = [_lease_record(item) for item in payload["leases"]]
        if len({lease["lease_id"] for lease in leases}) != len(leases):
            raise A2ARouteRefusal("canary_ledger_unverified")
        return leases

    def _live(self, lease: Mapping[str, Any]) -> bool:
        """A lease holds its slot until release, owner exit or reboot. Expiry alone never evicts it."""
        return lease["boot_id"] == self._boot_id and bool(self._pid_alive(lease["pid"]))

    def _store(self, leases: Sequence[Mapping[str, Any]]) -> None:
        try:
            _replace_private_json(self.ledger_path, {"schema_version": _SCHEMA, "leases": list(leases)})
        except OSError as exc:
            raise A2ARouteRefusal("canary_ledger_unavailable") from exc

    def reserve(self, backend: str, *, max_in_flight: int, owner_pid: int | None = None) -> CanarySlotLease:
        """Atomically count live leases and reserve one more below the sealed cap, or refuse.

        The cap is the lower of max_in_flight and the sealed cohort's (NB-4).
        The backend must be in the sealed cohort, the lease expires after the
        sealed TTL, and the owner PID must be in range and alive.
        """
        pid = os.getpid() if owner_pid is None else owner_pid
        if (
            not isinstance(backend, str)
            or not _BACKEND_NAME.fullmatch(backend)
            or type(max_in_flight) is not int
            or not 0 < max_in_flight <= SLOT_COUNT
            or not _valid_pid(pid)
        ):
            raise A2ARouteRefusal("canary_load_unverified")
        with self.locked():
            sealed = self._admission()
            if backend not in sealed.backends:
                raise A2ARouteRefusal("backend_outside_canary_cohort")
            if self._pid_alive(pid) is not True:
                # A dead owner could never release, and its lease would be reclaimed at once.
                raise A2ARouteRefusal("canary_load_unverified")
            now = self._clock()
            leases = [lease for lease in self._leases() if self._live(lease)]
            if len(leases) >= min(max_in_flight, sealed.max_in_flight):
                raise A2ARouteRefusal("canary_concurrency_exhausted")
            record = {
                "lease_id": uuid4().hex,
                "backend": backend,
                "pid": pid,
                "boot_id": self._boot_id,
                "acquired_at": float(now),
                "expires_at": float(now + sealed.lease_ttl_seconds),
            }
            self._store([*leases, record])
        return _lease(record)

    def release(self, lease: CanarySlotLease) -> bool:
        """Release a slot on terminal completion. False if it was already released or reclaimed."""
        if type(lease) is not CanarySlotLease:
            raise A2ARouteRefusal("canary_load_unverified")
        return self.release_lease_id(lease.lease_id, backend=lease.backend)

    def release_lease_id(self, lease_id: str, *, backend: str | None = None) -> bool:
        if not isinstance(lease_id, str) or not _LEASE_ID.fullmatch(lease_id):
            raise A2ARouteRefusal("canary_load_unverified")
        with self.locked():
            leases = self._leases()
            live = [lease for lease in leases if self._live(lease)]
            kept = [
                lease for lease in live if not (lease["lease_id"] == lease_id and backend in (None, lease["backend"]))
            ]
            released = len(kept) != len(live)
            if kept != leases:
                self._store(kept)
        return released

    def live_leases(self) -> tuple[CanarySlotLease, ...]:
        """The leases that currently hold slots. Reads under the lock and changes nothing."""
        with self.locked():
            return tuple(_lease(lease) for lease in self._leases() if self._live(lease))

    def toggle(self) -> dict[str, Any] | None:
        with self.locked():
            return self._toggle()[0]

    def drain_report(self) -> dict[str, Any]:
        """Whether admission is open, and which leases still hold slots after a rollback.

        Once rolled back, by the toggle or by a kill-switch, every live lease
        remains in flight, including one that landed after the flip. Overdue
        leases are live. drained is never true while any lease is live.
        """
        with self.locked():
            killswitch, identity = self._killswitch()
            toggle, _ = self._toggle()
            now = self._clock()
            live = [lease for lease in self._leases() if self._live(lease)]
        toggle_rolled_back = toggle is not None and toggle["rolled_back"]
        active = killswitch if identity is not None and not _acknowledged(toggle, identity) else None
        rolled_back = toggle_rolled_back or active is not None
        receipt = verify_drain_receipt(toggle if toggle_rolled_back else active) if rolled_back else None
        killswitch_receipt = verify_drain_receipt(active) if active is not None else None
        overdue = [lease["lease_id"] for lease in live if now >= lease["expires_at"]]
        held = [asdict(_lease(lease)) for lease in live]
        promoted = toggle is not None and toggle["promotion"] is not None
        return {
            "rolled_back": rolled_back,
            "promoted": promoted,
            "admission_open": promoted and not rolled_back,
            "live_leases": held,
            "overdue_lease_ids": overdue,
            "overdue_count": len(overdue),
            "drain_receipt": receipt.to_wire() if receipt is not None else None,
            "killswitch_receipt": killswitch_receipt.to_wire() if killswitch_receipt is not None else None,
            "remaining_in_flight": held if rolled_back else [],
            "drained": rolled_back and not live,
        }

    def record_promotion(self, promotion: Mapping[str, Any], *, now: float) -> dict[str, Any]:
        """Open admission for a verified promotion. Use CanaryController.promote, which verifies it.

        A forced rollback always wins. The promotion clears only the kill-switch
        it observed on taking the lock, by recording that kill-switch's digest.
        It never unlinks it, so no interleaving can remove a newer one. A
        kill-switch that appears or changes before or after the toggle rename
        refuses the promotion and keeps admission closed.
        """
        payload = promotion.get("payload") if isinstance(promotion, Mapping) else None
        if not isinstance(payload, dict) or promotion.get("payload_sha256") != _sha256(payload):
            raise A2ARouteRefusal("canary_toggle_unverified")
        _sealed_cohort(payload)
        with self.locked():
            observed = self._killswitch_identity()
            try:
                toggle, _ = self._toggle()
            except A2ARouteRefusal:
                toggle = None
            record = {
                "schema_version": _SCHEMA,
                "rolled_back": False,
                "promotion": {
                    **promotion,
                    "promoted_at": float(now),
                    "cleared_killswitch_sha256": observed[2] if observed is not None else None,
                },
                "rollback": toggle["rollback"] if toggle is not None else None,
            }

            def no_new_killswitch() -> None:
                if self._killswitch_identity() != observed:
                    raise A2ARouteRefusal("canary_rolled_back")

            try:
                _replace_private_json(self.toggle_path, record, before_replace=no_new_killswitch)
            except OSError as exc:
                raise A2ARouteRefusal("canary_toggle_unavailable") from exc
            # A kill-switch published during the rename was never observed, so admission stays closed.
            no_new_killswitch()
        return record

    def _drain_receipt(self, reason: str, now: float, *, lock_acquired: bool) -> tuple[dict[str, Any], Any]:
        """The rollback receipt and the promotion it closes. Never fails on corrupt or unverifiable state.

        An unreadable toggle or ledger is recorded (previous_toggle_sha256,
        ledger_verified false) and the rollback still flips ([RLSE-08]).
        """
        try:
            toggle, raw = self._toggle()
        except _UNVERIFIED:
            toggle, raw = None, _raw_bytes(self.toggle_path)
        try:
            in_flight = [asdict(_lease(lease)) for lease in self._leases() if self._live(lease)]
            ledger_verified = True
        except _UNVERIFIED:
            in_flight, ledger_verified = [], False
        promotion = toggle.get("promotion") if toggle is not None else None
        try:
            promotion_sha256 = promotion.get("payload_sha256") if isinstance(promotion, dict) else None
            _sha256(promotion)
        except (TypeError, ValueError, RecursionError):
            promotion, promotion_sha256 = None, None
        receipt = {
            "schema_version": _SCHEMA,
            "reason": reason,
            "rolled_back_at": float(now),
            "route": DETACHED_SSH_ROUTE,
            "admission_closed": True,
            "lock_acquired": lock_acquired,
            "ledger_verified": ledger_verified,
            "in_flight_at_rollback": in_flight,
            "terminated_slots": 0,
            "previous_toggle_sha256": hashlib.sha256(raw).hexdigest() if raw is not None else None,
            "promotion_payload_sha256": promotion_sha256 if isinstance(promotion_sha256, str) else None,
        }
        return receipt, promotion

    def _flip_toggle(self, rollback: Mapping[str, Any], promotion: Any) -> None:
        record = {"schema_version": _SCHEMA, "rolled_back": True, "promotion": promotion, "rollback": dict(rollback)}
        try:
            _replace_private_json(self.toggle_path, record)
        except OSError as exc:
            raise A2ARouteRefusal("canary_toggle_unavailable") from exc

    def _force_close(self, reason: str, now: float) -> CanaryDrainReceipt:
        """Close admission without the lock: publish the kill-switch, then flip the toggle too.

        A wedged promotion may still rename its toggle over this flip. It cannot
        remove the kill-switch, which it never observed, so admission stays
        closed ([CON-05] Lost update).
        """
        receipt, promotion = self._drain_receipt(reason, now, lock_acquired=False)
        rollback = {"receipt": receipt, "receipt_sha256": _sha256(receipt)}
        killswitch = {
            "schema_version": _SCHEMA,
            "killswitch_id": uuid4().hex,
            "rolled_back": True,
            "rollback": rollback,
        }
        try:
            _publish_private_json(self.killswitch_path, killswitch)
            published = True
        except OSError:
            published = False
        try:
            self._flip_toggle(rollback, promotion)
        except A2ARouteRefusal:
            if not published:
                raise
        return CanaryDrainReceipt(receipt, rollback["receipt_sha256"])

    def close_admission(
        self, reason: str, *, now: float, lock_timeout_seconds: float = ROLLBACK_LOCK_TIMEOUT_SECONDS
    ) -> CanaryDrainReceipt:
        """Flip the toggle file to rolled_back under the lock. A wedged lock delays, never blocks, the flip."""
        if not _text(reason):
            raise ValueError("a rollback names its reason")
        limit = _positive_seconds(lock_timeout_seconds, MAX_LOCK_TIMEOUT_SECONDS, "lock timeout")
        try:
            with self.locked(limit):
                receipt, promotion = self._drain_receipt(reason, now, lock_acquired=True)
                receipt_sha256 = _sha256(receipt)
                self._flip_toggle({"receipt": receipt, "receipt_sha256": receipt_sha256}, promotion)
                return CanaryDrainReceipt(receipt, receipt_sha256)
        except A2ARouteRefusal as refusal:
            if refusal.reason not in _LOCK_FAILURES:
                raise
        # Without the lock, a reservation or promotion already inside it can still land. The separate
        # kill-switch closes admission whatever a wedged promotion later writes to the toggle, and the
        # drain report counts every live lease, including one reserved after this flip.
        return self._force_close(reason, now)


def _raw_bytes(path: Path) -> bytes | None:
    """The bytes at path, for a receipt digest. Unreadable is None, never an error."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError:
        return None
    try:
        return _read_bounded(fd)[:_MAX_FILE_BYTES]
    except OSError:
        return None
    finally:
        os.close(fd)


# --- Rollback and drain receipt ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CanaryDrainReceipt:
    """What a rollback left running. Nothing is killed: in-flight slots drain by release."""

    receipt: dict[str, Any]
    receipt_sha256: str

    @property
    def in_flight_lease_ids(self) -> tuple[str, ...]:
        return tuple(lease["lease_id"] for lease in self.receipt["in_flight_at_rollback"])

    def to_wire(self) -> dict[str, Any]:
        return {"receipt": self.receipt, "receipt_sha256": self.receipt_sha256}


def verify_drain_receipt(toggle: object) -> CanaryDrainReceipt:
    """Verify a rolled-back toggle file's drain receipt against its bound digest, or raise."""
    if not isinstance(toggle, Mapping) or toggle.get("rolled_back") is not True:
        raise A2ARouteRefusal("canary_drain_receipt_unverified")
    rollback = toggle.get("rollback")
    receipt = rollback.get("receipt") if isinstance(rollback, Mapping) else None
    if (
        not isinstance(receipt, dict)
        or rollback.get("receipt_sha256") != _sha256(receipt)
        or receipt.get("schema_version") != _SCHEMA
        or receipt.get("route") != DETACHED_SSH_ROUTE
        or receipt.get("admission_closed") is not True
        or receipt.get("terminated_slots") != 0
        or not _text(receipt.get("reason"))
        or type(receipt.get("rolled_back_at")) is not float
        or not isinstance(receipt.get("in_flight_at_rollback"), list)
        or not all(
            isinstance(lease, dict) and isinstance(lease.get("lease_id"), str)
            for lease in receipt["in_flight_at_rollback"]
        )
    ):
        raise A2ARouteRefusal("canary_drain_receipt_unverified")
    return CanaryDrainReceipt(receipt, rollback["receipt_sha256"])


def rollback_to_detached_ssh(
    root: str | os.PathLike[str],
    reason: str,
    *,
    wall_clock: Callable[[], float] = time.time,
    lock_timeout_seconds: float = ROLLBACK_LOCK_TIMEOUT_SECONDS,
    ledger: CanaryAdmissionLedger | None = None,
) -> CanaryDrainReceipt:
    """Route every later dispatch to detached SSH now, leaving active slots to drain [RLSE-08].

    Needs no cohort config, so an operator can always roll back. The toggle
    file flips to rolled_back by atomic rename, with the reason, timestamp and
    a drain receipt listing the in-flight leases left running.
    """
    target = ledger if ledger is not None else CanaryAdmissionLedger(root)
    return target.close_admission(reason, now=wall_clock(), lock_timeout_seconds=lock_timeout_seconds)


# --- Promotion gate (RLSE-07) -----------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CanaryPromotionEvidence:
    """The Phase 0 receipts a promotion binds, plus the release owner's sign-off and seal."""

    matrix_report: Mapping[str, Any]
    benchmark_report: Mapping[str, Any]
    token_telemetry: Mapping[str, Any]
    sign_off: Mapping[str, Any]
    seal: Mapping[str, Any]

    @classmethod
    def from_mapping(cls, data: object) -> CanaryPromotionEvidence:
        if not isinstance(data, Mapping) or set(data) != _EVIDENCE_FIELDS:
            raise ValueError("unexpected canary promotion evidence fields")
        return cls(**{key: data[key] for key in _EVIDENCE_FIELDS})


@dataclass(frozen=True, slots=True)
class CanaryPromotionCheck:
    passed: bool
    failures: tuple[str, ...]
    payload: dict[str, Any]
    payload_sha256: str

    def to_wire(self) -> dict[str, Any]:
        return asdict(self) | {"failures": list(self.failures)}


class CanaryPromotionRefused(Phase0Refusal):
    def __init__(self, failures: Sequence[str]) -> None:
        super().__init__("canary promotion refused: " + ", ".join(failures))
        self.failures = tuple(failures)


def _matrix_failures(report: object) -> tuple[list[str], str | None]:
    """Rebuild the matrix report and reuse its own 13/13 evaluator ([DATA-14])."""
    if not isinstance(report, Mapping) or not isinstance(report.get("rows"), list):
        return ["matrix_report_invalid"], None
    try:
        rows = tuple(matrix.ScenarioProofRecord(**{key: row[key] for key in _ROW_FIELDS}) for row in report["rows"])
        run = matrix.MatrixRunReport(report["version_tuple_sha256"], report["variant"], rows)
        complete = run.all_passed
    except (KeyError, TypeError, AttributeError):
        return ["matrix_report_invalid"], None
    failures = []
    if run.variant != "B":
        failures.append("matrix_not_variant_b")
    if not complete or len(rows) != SCENARIO_COUNT or report.get("all_passed") is not True:
        failures.append("matrix_not_13_of_13")
    row3 = rows[2] if len(rows) >= 3 else None
    artifact = row3.proof_artifact if row3 is not None else None
    observations = artifact.get("observations") if isinstance(artifact, Mapping) else None
    uid_proof = observations.get("slot_uid_proof") if isinstance(observations, Mapping) else None
    if (
        row3 is None
        or not isinstance(artifact, Mapping)
        or row3.name != ROW3_NAME
        or not row3.passed
        or not isinstance(uid_proof, Mapping)
        or uid_proof.get("diagnostics") != []
    ):
        failures.append("matrix_row3_slot_uid_unproven")
    digest = run.version_tuple_sha256 if isinstance(run.version_tuple_sha256, str) else None
    return failures, digest if digest is not None and _SHA256.fullmatch(digest) else None


def _benchmark_failures(report: object, version_tuple: str | None) -> list[str]:
    """Require the Variant B benchmark, or its ADR-010 waiver report, to qualify B on the frozen tuple."""
    if not isinstance(report, Mapping) or report.get("schema_version") != 1:
        return ["benchmark_report_invalid"]
    raw_plan = report.get("plan")
    try:
        plan = bench.BenchmarkPlan(**{**raw_plan, "budgets": bench.BenchmarkBudgets(**raw_plan["budgets"])})
    except (KeyError, TypeError, ValueError):
        return ["benchmark_plan_invalid"]
    failures = []
    eligibility = report.get("eligibility")
    if report.get("recommendation") != "B" or not isinstance(eligibility, Mapping) or eligibility.get("B") is not True:
        failures.append("benchmark_variant_b_not_qualified")
    if version_tuple is None or plan.variant_b_sha256 != version_tuple:
        failures.append("benchmark_version_tuple_mismatch")
    if plan.variant_a_waived:
        gates = report.get("gates")
        rollback = gates.get("rollback") if isinstance(gates, Mapping) else None
        if report.get("variant_a_waived") is not True or report.get("version_tuple_sha256") != plan.variant_b_sha256:
            failures.append("benchmark_waiver_unbound")
        if report.get("failed_gates") != [] or not isinstance(rollback, Mapping) or rollback.get("passed") is not True:
            failures.append("benchmark_waived_gate_failed")
    return failures


def _telemetry_failures(telemetry: object, version_tuple: str | None) -> list[str]:
    if not isinstance(telemetry, Mapping) or set(telemetry) != _TELEMETRY_FIELDS:
        return ["token_telemetry_invalid"]
    failures = []
    observed = telemetry["tokens_observed"]
    if telemetry["token_telemetry"] is not True or type(observed) is not int or observed <= 0:
        failures.append("token_telemetry_inactive")
    if version_tuple is None or telemetry["version_tuple_sha256"] != version_tuple:
        failures.append("token_telemetry_version_tuple_mismatch")
    return failures


def _sign_off_failures(sign_off: object) -> list[str]:
    """ADR-010 Decision D3 gate 5: the release owner names canary owner, drain deadline and trigger."""
    if (
        not isinstance(sign_off, Mapping)
        or set(sign_off) != _SIGN_OFF_FIELDS
        or not all(_text(sign_off[key]) for key in ("release_owner", "canary_owner", "rollback_trigger"))
        or type(sign_off["drain_deadline_seconds"]) is not int
        or not 0 < sign_off["drain_deadline_seconds"] <= MAX_DRAIN_DEADLINE_SECONDS
    ):
        return ["sign_off_incomplete"]
    return []


def promotion_payload(
    policy: CanaryCohortPolicy,
    *,
    matrix_report: Mapping[str, Any],
    benchmark_report: Mapping[str, Any],
    token_telemetry: Mapping[str, Any],
    sign_off: Mapping[str, Any],
) -> dict[str, Any]:
    """The canonical bytes the release owner seals: every receipt digest, the cohort and the sign-off."""
    version_tuple = matrix_report.get("version_tuple_sha256") if isinstance(matrix_report, Mapping) else None
    return {
        "schema_version": _SCHEMA,
        "cohort": policy.cohort(),
        "cohort_sha256": policy.cohort_sha256,
        "version_tuple_sha256": version_tuple if isinstance(version_tuple, str) else None,
        "matrix_report_sha256": _sha256(matrix_report),
        "benchmark_report_sha256": _sha256(benchmark_report),
        "token_telemetry_sha256": _sha256(token_telemetry),
        "sign_off": dict(sign_off) if isinstance(sign_off, Mapping) else None,
    }


def _base64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def seal_promotion(payload: Mapping[str, Any], *, key_id: str, private_key: Ed25519PrivateKey) -> dict[str, str]:
    """Release-owner tooling: Ed25519-sign a promotion payload under the canary domain."""
    if not isinstance(key_id, str) or not _KEY_ID.fullmatch(key_id):
        raise ValueError("invalid promotion seal key ID")
    signature = private_key.sign(_PROMOTION_DOMAIN + _canonical(payload))
    return {"key_id": key_id, "signature": _base64url(signature)}


def _seal_failures(seal: object, payload: Mapping[str, Any], public_keys: Mapping[str, Ed25519PublicKey]) -> list[str]:
    if (
        not isinstance(seal, Mapping)
        or set(seal) != {"key_id", "signature"}
        or not isinstance(seal["key_id"], str)
        or not isinstance(seal["signature"], str)
        or not _SIGNATURE.fullmatch(seal["signature"])
    ):
        return ["gate_seal_invalid"]
    key = public_keys.get(seal["key_id"])
    if not isinstance(key, Ed25519PublicKey):
        return ["gate_seal_untrusted_key"]
    try:
        signature = base64.urlsafe_b64decode(seal["signature"] + "==")
        if _base64url(signature) != seal["signature"]:
            return ["gate_seal_invalid"]
        key.verify(signature, _PROMOTION_DOMAIN + _canonical(payload))
    except (binascii.Error, ValueError, InvalidSignature):
        return ["gate_seal_invalid"]
    return []


def check_promotion(
    policy: CanaryCohortPolicy,
    evidence: CanaryPromotionEvidence,
    *,
    public_keys: Mapping[str, Ed25519PublicKey],
) -> CanaryPromotionCheck:
    """Verify every Phase 0 prerequisite for promoting this cohort, listing each failure [RLSE-07]."""
    failures: list[str] = [] if policy.enabled else ["canary_disabled"]
    matrix_failures, version_tuple = _matrix_failures(evidence.matrix_report)
    failures += matrix_failures
    failures += _benchmark_failures(evidence.benchmark_report, version_tuple)
    failures += _telemetry_failures(evidence.token_telemetry, version_tuple)
    sign_off_failures = _sign_off_failures(evidence.sign_off)
    failures += sign_off_failures
    if not sign_off_failures and policy.lease_ttl_seconds < evidence.sign_off["drain_deadline_seconds"]:
        # A lease must outlast the signed drain deadline, or it turns overdue while still draining.
        failures.append("lease_ttl_below_drain_deadline")
    try:
        payload = promotion_payload(
            policy,
            matrix_report=evidence.matrix_report,
            benchmark_report=evidence.benchmark_report,
            token_telemetry=evidence.token_telemetry,
            sign_off=evidence.sign_off,
        )
        digest = _sha256(payload)
    except (TypeError, ValueError):
        payload, digest = {}, ""
        failures.append("promotion_evidence_unserializable")
    else:
        failures += _seal_failures(evidence.seal, payload, public_keys)
    return CanaryPromotionCheck(not failures, tuple(failures), payload, digest)


# --- Controller -------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _OwnedSlots:
    """The ledger port for one dispatch, recording its owner PID on the lease."""

    ledger: CanaryAdmissionLedger
    owner_pid: int | None

    def reserve(self, backend: str, *, max_in_flight: int) -> CanarySlotLease:
        return self.ledger.reserve(backend, max_in_flight=max_in_flight, owner_pid=self.owner_pid)

    def release(self, lease: CanarySlotLease) -> bool:
        return self.ledger.release(lease)


class CanaryController:
    """Route, promote and roll back one bounded cohort over one ledger directory."""

    def __init__(
        self,
        root: str | os.PathLike[str],
        policy: CanaryCohortPolicy | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        pid_alive: Callable[[int], bool] = _pid_alive,
        boot_id: str | None = None,
    ) -> None:
        self.policy = policy if policy is not None else CanaryCohortPolicy()
        if not isinstance(self.policy, CanaryCohortPolicy):
            raise TypeError("canary controller requires a CanaryCohortPolicy")
        self._wall_clock = wall_clock
        # The ledger takes the lease TTL and cap from the sealed promotion, not from this policy.
        self.ledger = CanaryAdmissionLedger(
            root,
            cohort_sha256=self.policy.cohort_sha256 if self.policy.enabled else None,
            lock_timeout_seconds=self.policy.lock_timeout_seconds,
            clock=clock,
            pid_alive=pid_alive,
            boot_id=boot_id,
        )

    def route(self, dispatch: CanaryDispatch, *, owner_pid: int | None = None) -> A2ACanaryDecision:
        """Admit dispatch to a2a-remote with a reserved slot, or name why it keeps detached SSH."""

        def fallback(reason: str) -> A2ACanaryDecision:
            return A2ACanaryDecision(dispatch.backend, DETACHED_SSH_ROUTE, reason)

        if not self.policy.enabled:
            return fallback("canary_disabled")
        adapter_policy = self.policy.adapter_policy
        refusal = canary_policy_refusal(
            adapter_policy, backend=dispatch.backend, credential=dispatch.credential, degraded=dispatch.degraded
        )
        if refusal is not None:
            return fallback(refusal)
        if dispatch.model not in self.policy.models:
            return fallback("model_outside_canary_cohort")
        if dispatch.lane_kind not in self.policy.lane_kinds:
            return fallback("lane_kind_outside_canary_cohort")
        return select_canary_route(
            adapter_policy,
            backend=dispatch.backend,
            credential=dispatch.credential,
            slots=_OwnedSlots(self.ledger, owner_pid),
            degraded=dispatch.degraded,
        )

    def release(self, decision_or_lease: A2ACanaryDecision | CanarySlotLease) -> bool:
        """Release an admitted dispatch's slot on terminal completion. Detached SSH holds none."""
        lease = decision_or_lease.lease if isinstance(decision_or_lease, A2ACanaryDecision) else decision_or_lease
        return False if lease is None else self.ledger.release(lease)

    def check_promotion(
        self, evidence: CanaryPromotionEvidence, *, public_keys: Mapping[str, Ed25519PublicKey]
    ) -> CanaryPromotionCheck:
        return check_promotion(self.policy, evidence, public_keys=public_keys)

    def promote(
        self, evidence: CanaryPromotionEvidence, *, public_keys: Mapping[str, Ed25519PublicKey]
    ) -> CanaryPromotionCheck:
        """Open admission for this cohort only if every Phase 0 prerequisite verifies."""
        check = self.check_promotion(evidence, public_keys=public_keys)
        if not check.passed:
            raise CanaryPromotionRefused(check.failures)
        self.ledger.record_promotion(
            {"payload": check.payload, "payload_sha256": check.payload_sha256, "seal": dict(evidence.seal)},
            now=self._wall_clock(),
        )
        return check

    def rollback_to_detached_ssh(
        self, reason: str, *, lock_timeout_seconds: float = ROLLBACK_LOCK_TIMEOUT_SECONDS
    ) -> CanaryDrainReceipt:
        return rollback_to_detached_ssh(
            self.ledger.root,
            reason,
            wall_clock=self._wall_clock,
            lock_timeout_seconds=lock_timeout_seconds,
            ledger=self.ledger,
        )

    def drain_report(self) -> dict[str, Any]:
        """Which in-flight leases from the last rollback still hold slots."""
        return self.ledger.drain_report()


# --- CLI ----------------------------------------------------------------------------------------


def _load_json_file(path: Path) -> object:
    try:
        return _loads(path.read_bytes(), "canary_input_invalid")
    except A2ARouteRefusal as refusal:
        raise ValueError(f"{path} is not strict JSON") from refusal


def _load_policy(path: Path | None) -> CanaryCohortPolicy:
    return CanaryCohortPolicy() if path is None else CanaryCohortPolicy.from_mapping(_load_json_file(path))


def load_trusted_keys(path: Path) -> dict[str, Ed25519PublicKey]:
    """Read {key_id: base64url raw Ed25519 public key} pinned by the release owner."""
    data = _load_json_file(path)
    if not isinstance(data, Mapping) or not data:
        raise ValueError("trusted keys must be a nonempty JSON object")
    keys = {}
    for key_id, encoded in data.items():
        if not _KEY_ID.fullmatch(key_id) or not isinstance(encoded, str):
            raise ValueError("invalid trusted key entry")
        try:
            raw = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
            keys[key_id] = Ed25519PublicKey.from_public_bytes(raw)
        except (binascii.Error, ValueError) as exc:
            raise ValueError("invalid trusted Ed25519 public key") from exc
    return keys


def _owner_pid(text: str) -> int:
    try:
        pid = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError("owner PID must be an integer") from None
    if not _valid_pid(pid):
        raise argparse.ArgumentTypeError(f"owner PID must be within 1..{MAX_OWNER_PID}")
    return pid


def _emit(payload: object) -> None:
    sys.stdout.write(json.dumps(payload, sort_keys=True, allow_nan=False) + "\n")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m workbay_orchestrator_mcp.orchestration.a2a_p1_canary_deploy",
        description="Operate the A2A Phase 1 bounded canary: promote, route, release, inspect and roll back.",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    def command(name: str, help_text: str, *, root: bool = True, config: bool = False) -> argparse.ArgumentParser:
        sub = commands.add_parser(name, help=help_text)
        if root:
            sub.add_argument("--root", type=Path, required=True, help="canary ledger directory (launcher custody)")
        if config:
            sub.add_argument("--config", type=Path, help="cohort policy JSON (default: disabled cohort)")
        return sub

    for name, help_text, root in (
        ("check-promotion", "verify every Phase 0 prerequisite without promoting", False),
        ("promote", "verify the prerequisites, then open admission for the cohort", True),
    ):
        sub = command(name, help_text, root=root, config=True)
        sub.add_argument("--evidence", type=Path, required=True, help="promotion evidence JSON")
        sub.add_argument("--trusted-keys", type=Path, required=True, help="pinned release-owner keys JSON")
    route = command("route", "admit one dispatch, reserving its slot, or name its detached SSH reason", config=True)
    route.add_argument("--backend", required=True)
    route.add_argument("--credential", default=API_KEY_CREDENTIAL)
    route.add_argument("--model", required=True)
    route.add_argument("--lane-kind", required=True)
    route.add_argument("--degraded", action="store_true")
    route.add_argument("--owner-pid", type=_owner_pid, default=os.getppid(), help="process that holds the slot")
    release = command("release", "release a slot on terminal completion")
    release.add_argument("--lease-id", required=True)
    command("show", "print the toggle file, live leases and drain progress")
    rollback = command("rollback", "route every later dispatch to detached SSH now; active slots drain")
    rollback.add_argument("--reason", required=True)
    options = parser.parse_args(argv)

    try:
        if options.command in ("check-promotion", "promote"):
            policy = _load_policy(options.config)
            evidence = CanaryPromotionEvidence.from_mapping(_load_json_file(options.evidence))
            keys = load_trusted_keys(options.trusted_keys)
            check = check_promotion(policy, evidence, public_keys=keys)
            if check.passed and options.command == "promote":
                check = CanaryController(options.root, policy).promote(evidence, public_keys=keys)
            _emit(check.to_wire())
            return 0 if check.passed else 1
        if options.command == "route":
            controller = CanaryController(options.root, _load_policy(options.config))
            dispatch = CanaryDispatch(
                options.backend, options.credential, options.model, options.lane_kind, options.degraded
            )
            decision = controller.route(dispatch, owner_pid=options.owner_pid)
            _emit(asdict(decision) | {"uses_a2a": decision.uses_a2a})
            return 0
        ledger = CanaryAdmissionLedger(options.root)
        if options.command == "release":
            _emit({"lease_id": options.lease_id, "released": ledger.release_lease_id(options.lease_id)})
            return 0
        if options.command == "show":
            _emit(ledger.drain_report() | {"toggle": ledger.toggle()})
            return 0
        _emit(rollback_to_detached_ssh(options.root, options.reason, ledger=ledger).to_wire())
        return 0
    except A2ARouteRefusal as refusal:
        parser.exit(1, f"canary refused: {refusal.reason}\n")
    except (OSError, TypeError, ValueError, OverflowError, RecursionError) as exc:
        parser.exit(2, f"invalid canary input ({type(exc).__name__}: {exc})\n")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
