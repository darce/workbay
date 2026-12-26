"""A2A Phase 1 bounded canary cohort and instant rollback to detached SSH.

ADR-010 Decision D3 gate 5 (Decision #54709) admits a bounded cohort to the
a2a-remote route only after the release owner seals the Phase 0 evidence.
Every other dispatch, and every dispatch after a rollback, keeps detached SSH.

- CanaryCohortPolicy is opt-in. Its default (enabled=False) admits nothing
  ([API-09] Don't change it, add it). An enabled cohort names explicit
  backend, model and lane-kind allowlists and a hard max_in_flight cap.
- The default egress gateway cohort excludes agy-remote and requires API keys.
  ADR-010 Decision D4 allows an explicitly sealed official-binary cohort with
  OAuth subscription credentials and matching binary pins ([SECD-01] State
  the protection model first).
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
  Lost update). Conditional cleanup publishes a private close marker for its
  promotion. Locked readers reconcile it with the matching toggle.

- evaluate_phase2_graduation judges Phase 2 graduation on one locked snapshot.
  Reservations bind a promotion ID and generation, tuple and cohort. Only
  completion verified against a deployed launcher key can settle a lease and
  credit that promotion in the same durable ledger write ([SECD-05], [DATA-14]).
  The ledger bounds execution history while preserving the active promotion's
  total ([RES-07]). The rollback journal counts ended rollback episodes.
- verify_rollback_drill rehearses the forced rollback in an isolated scratch
  ledger through the production paths. It proves zero a2a admissions while
  the kill-switch is armed and that only a promotion that observed its exact
  digest clears it. The live ledger is only read ([TEST-15] Prove the green
  can go red).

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
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from typing import Any
from uuid import uuid4

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from . import a2a_adversarial_matrix as matrix
from . import a2a_phase0_benchmark as bench
from . import a2a_phase0_launcher as launcher
from .a2a_backend_adapter import (
    _BACKEND_NAME,
    A2A_EGRESS_GATEWAY_TRANSPORT,
    AGY_REMOTE_BACKEND,
    API_KEY_CREDENTIAL,
    DETACHED_SSH_ROUTE,
    OAUTH_SUBSCRIPTION_CREDENTIAL,
    OFFICIAL_BINARY_TRANSPORT,
    A2ACanaryDecision,
    A2ACanaryPolicy,
    A2ARouteRefusal,
    A2ATask,
    CanarySlotLease,
    canary_policy_refusal,
    select_canary_route,
)
from .a2a_egress_gateway import _MAX_SAFE_INT, AttemptScope
from .a2a_phase0_launcher import SLOT_COUNT, Phase0Refusal, _prepare_state_file
from .lane_lifecycle_contracts import JOB_ID_RE

CANARY_TOGGLE_FILE = "canary-state.json"
CANARY_LEDGER_FILE = "canary-ledger.json"
CANARY_LOCK_FILE = "canary.lock"
CANARY_KILLSWITCH_FILE = "canary-rollback-killswitch.json"
CANARY_GRADUATION_JOURNAL_FILE = "canary-graduation-journal.json"
GRADUATION_SCHEMA = "workbay.a2a.p1.graduation.v1"
ROLLBACK_DRILL_SCHEMA = "workbay.a2a.p1.rollback-drill.v1"
DEFAULT_MIN_COMPLETED_RUNS = 5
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
_MAX_RETAINED_COMPLETIONS = 256
_MAX_RETAINED_FAILED_ATTEMPTS = 256
_MAX_ATTEMPT_EVIDENCE_BYTES = 1024
_MAX_INLINE_ATTEMPT_BYTES = 1024
# Allow one bounded attempt and its completion metadata per reserved slot.
_LEASE_HEADROOM_BYTES = _MAX_INLINE_ATTEMPT_BYTES + 1024
_PROMOTION_DOMAIN = b"workbay.a2a.p1.canary.promotion.v1\n"
_EXECUTION_DOMAIN = b"workbay.a2a.p1.canary.execution.v1\n"
_EXECUTION_PROOF = "workbay.canary_execution"
_BOOT_ID = Path("/proc/sys/kernel/random/boot_id")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_LEASE_ID = re.compile(r"[0-9a-f]{32}")
_KEY_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_SIGNATURE = re.compile(r"[A-Za-z0-9_-]{86}")
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}")
_LANE_KIND = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_LEASE_FIELDS = frozenset({"lease_id", "backend", "pid", "boot_id", "acquired_at", "expires_at"})
_ATTEMPT_EVIDENCE_DETAILS = frozenset({"a2a_task_id", "a2a_outcome", "reason"})
_ATTEMPT_EVIDENCE_FIELDS = _ATTEMPT_EVIDENCE_DETAILS | {
    "a2a_execution_transport", "egress_gateway_attested", "a2a_version_tuple_sha256", "a2a_lease_id",
}
_TOGGLE_FIELDS = frozenset({"schema_version", "rolled_back", "promotion", "rollback"})
_KILLSWITCH_FIELDS = frozenset({"schema_version", "killswitch_id", "rolled_back", "rollback"})
_JOURNAL_FIELDS = frozenset({"schema_version", "completed_runs", "rollback_episodes", "lease_cohorts"})
# A journal written before leases were bound to their admitting cohort has no lease_cohorts map.
_UNBOUND_JOURNAL_FIELDS = _JOURNAL_FIELDS - {"lease_cohorts"}
_JOURNAL_UNVERIFIED = "canary_graduation_journal_unverified"
_LEDGER_UNVERIFIED = "canary_ledger_unverified"
_REQUIRED_COHORT_FIELDS = frozenset({"backends", "models", "lane_kinds", "max_in_flight", "lease_ttl_seconds"})
_COHORT_FIELDS = _REQUIRED_COHORT_FIELDS | {"execution_transport"}
# Every way reading launcher-custody state can fail. Rollback records these as unverified, never raises them.
_UNVERIFIED = (A2ARouteRefusal, OSError, ValueError, OverflowError, RecursionError)
# A locked flip that could not complete. Rollback then publishes the kill-switch without the lock.
_LOCK_FAILURES = frozenset({"canary_ledger_lock_timeout", "canary_ledger_unavailable", "canary_toggle_unavailable"})
_POLICY_FIELDS = _COHORT_FIELDS | {"enabled", "lock_timeout_seconds"}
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
    execution_transport: str = A2A_EGRESS_GATEWAY_TRANSPORT

    def __post_init__(self) -> None:
        if type(self.enabled) is not bool:
            raise ValueError("canary enabled must be a boolean")
        if not isinstance(self.execution_transport, str) or self.execution_transport not in (
            A2A_EGRESS_GATEWAY_TRANSPORT,
            OFFICIAL_BINARY_TRANSPORT,
        ):
            raise ValueError("invalid canary execution transport")
        backends = _names(self.backends, _BACKEND_NAME, "backends")
        if self.execution_transport == A2A_EGRESS_GATEWAY_TRANSPORT and AGY_REMOTE_BACKEND in backends:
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
        return A2ACanaryPolicy(self.backends, self.max_in_flight, execution_transport=self.execution_transport)

    def cohort(self) -> dict[str, Any]:
        """The fields the release owner signs off on. Widening or relaxing any of them needs a new seal.

        The ledger enforces the sealed backends, max_in_flight and lease TTL
        recorded at promotion, not the caller's copy.
        """
        cohort: dict[str, Any] = {
            "backends": sorted(self.backends),
            "models": sorted(self.models),
            "lane_kinds": sorted(self.lane_kinds),
            "max_in_flight": self.max_in_flight,
            "lease_ttl_seconds": self.lease_ttl_seconds,
        }
        # The default gateway representation preserves existing promotion seals.
        if self.execution_transport == OFFICIAL_BINARY_TRANSPORT:
            cohort["execution_transport"] = self.execution_transport
        return cohort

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
    binary_sha256: str | None = None
    pinned_binary_sha256: str | None = None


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
        or set(value) - {"unresolved", "promotion", "attempt", "attempt_evidence"} != _LEASE_FIELDS
        or type(value.get("unresolved", False)) is not bool
        or not isinstance(value["lease_id"], str)
        or not _LEASE_ID.fullmatch(value["lease_id"])
        or not isinstance(value["backend"], str)
        or not _BACKEND_NAME.fullmatch(value["backend"])
        or not _valid_pid(value["pid"])
        or not isinstance(value["boot_id"], str)
        or any(type(value[key]) is not float or not math.isfinite(value[key]) for key in ("acquired_at", "expires_at"))
    ):
        raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
    if "promotion" in value:
        value["promotion"] = _parse_promotion_identity(value["promotion"], _LEDGER_UNVERIFIED).execution_binding()
    if "attempt" in value:
        if "promotion" not in value or value.get("unresolved") is not True:
            raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
        value["attempt"] = _read_attempt_binding(value["attempt"])
    if "attempt_evidence" in value:
        _read_attempt_evidence(
            value["attempt_evidence"], lease_id=value["lease_id"],
            version_tuple_sha256=value.get("promotion", {}).get("version_tuple_sha256"),
        )
    return value


def _lease(record: Mapping[str, Any]) -> CanarySlotLease:
    return CanarySlotLease(record["lease_id"], record["backend"], record["pid"], record["expires_at"])


def _transport_evidence(
    lease_id: str, execution_transport: str, version_tuple_sha256: str | None = None,
    *, egress_gateway_attested: bool | None = None,
) -> dict[str, Any]:
    """Record transport and attestation status. Pass True only for a verified gateway receipt."""
    evidence: dict[str, Any] = {
        "a2a_execution_transport": execution_transport,
        "a2a_lease_id": lease_id,
    }
    if execution_transport == OFFICIAL_BINARY_TRANSPORT:
        if egress_gateway_attested is True:
            raise ValueError("official binary transport cannot carry gateway attestation")
        evidence["egress_gateway_attested"] = False
    elif execution_transport == A2A_EGRESS_GATEWAY_TRANSPORT and egress_gateway_attested is not None:
        evidence["egress_gateway_attested"] = egress_gateway_attested
    if version_tuple_sha256 is not None:
        evidence["a2a_version_tuple_sha256"] = version_tuple_sha256
    return evidence


def _read_attempt_evidence(
    value: object, *, lease_id: str | None = None, version_tuple_sha256: str | None = None,
) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
    evidence = dict(value)
    evidence_lease_id = evidence.get("a2a_lease_id")
    transport = evidence.get("a2a_execution_transport")
    attested = evidence.get("egress_gateway_attested")
    digest = evidence.get("a2a_version_tuple_sha256")
    if (
        evidence.keys() - _ATTEMPT_EVIDENCE_FIELDS
        or not isinstance(evidence_lease_id, str) or not _LEASE_ID.fullmatch(evidence_lease_id)
        or not isinstance(transport, str)
        or transport not in (A2A_EGRESS_GATEWAY_TRANSPORT, OFFICIAL_BINARY_TRANSPORT)
        or (transport == OFFICIAL_BINARY_TRANSPORT and attested is not False)
        or ("egress_gateway_attested" in evidence and type(attested) is not bool)
        or not isinstance(digest, str) or not _SHA256.fullmatch(digest)
        or (lease_id is not None and (evidence_lease_id != lease_id or digest != version_tuple_sha256))
        or any(not _text(evidence[key]) for key in evidence.keys() & _ATTEMPT_EVIDENCE_DETAILS)
        or len(_canonical(evidence)) > _MAX_ATTEMPT_EVIDENCE_BYTES
    ):
        raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
    return evidence


def _merge_attempt_evidence(lease: Mapping[str, Any], update: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(update, Mapping):
        raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
    existing = lease.get("attempt_evidence", {})
    evidence = _read_attempt_evidence(
        existing | dict(update), lease_id=lease["lease_id"],
        version_tuple_sha256=lease.get("promotion", {}).get("version_tuple_sha256"),
    )
    if existing and evidence["a2a_execution_transport"] != existing["a2a_execution_transport"]:
        raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
    return evidence


def _sealed_cohort(payload: Mapping[str, Any]) -> CanaryCohortPolicy:
    """Rebuild the cohort a recorded promotion payload sealed, checked against its bound digest."""
    cohort = payload.get("cohort")
    try:
        if (
            not isinstance(cohort, dict)
            or not _REQUIRED_COHORT_FIELDS <= cohort.keys() <= _COHORT_FIELDS
            or payload.get("cohort_sha256") != _sha256(cohort)
        ):
            raise ValueError("sealed cohort does not match its digest")
        sealed = CanaryCohortPolicy.from_mapping({**cohort, "enabled": True})
        if sealed.cohort_sha256 != payload["cohort_sha256"]:
            raise ValueError("sealed cohort is not canonical")
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise A2ARouteRefusal("canary_toggle_unverified") from exc
    return sealed


def _promoted_cohort(toggle: Mapping[str, Any] | None) -> CanaryCohortPolicy | None:
    """The cohort the toggle's recorded promotion sealed, or None if none was recorded. Tampering raises."""
    promotion = toggle["promotion"] if toggle is not None else None
    if promotion is None:
        return None
    payload = promotion.get("payload")
    if not isinstance(payload, dict) or promotion.get("payload_sha256") != _sha256(payload):
        raise A2ARouteRefusal("canary_toggle_unverified")
    return _sealed_cohort(payload)


@dataclass(frozen=True, slots=True)
class PromotionIdentity:
    promotion_id: str
    version_tuple_sha256: str
    cohort_sha256: str
    promotion_generation: int = 0  # Pre-upgrade bindings share the reserved generation zero.
    publication_nonce: str | None = None

    def __post_init__(self) -> None:
        if not _valid_counter(self.promotion_generation) or any(
            not isinstance(value, str) or not pattern.fullmatch(value)
            for value, pattern in (
                (self.promotion_id, _LEASE_ID),
                (self.version_tuple_sha256, _SHA256),
                (self.cohort_sha256, _SHA256),
            )
        ):
            raise ValueError("invalid canary promotion identity")
        if self.publication_nonce is not None and (
            not isinstance(self.publication_nonce, str) or not _LEASE_ID.fullmatch(self.publication_nonce)
        ):
            raise ValueError("invalid canary publication nonce")

    def execution_binding(self) -> dict[str, str | int]:
        """Return the promotion fields used to bind leases and launcher proofs."""
        return {
            "promotion_id": self.promotion_id,
            "version_tuple_sha256": self.version_tuple_sha256,
            "cohort_sha256": self.cohort_sha256,
            "promotion_generation": self.promotion_generation,
        }


def _parse_promotion_identity(value: object, refusal: str) -> PromotionIdentity:
    try:
        if not isinstance(value, dict):
            raise ValueError("promotion identity must be an object")
        return PromotionIdentity(**value)
    except (TypeError, ValueError) as exc:
        raise A2ARouteRefusal(refusal) from exc


def _promotion_identity(toggle: Mapping[str, Any]) -> PromotionIdentity:
    promotion = toggle["promotion"]
    payload = promotion["payload"]
    if "promotion_id" in promotion:
        promotion_id = promotion["promotion_id"]
    else:
        # Pre-upgrade promotions keep a stable identity for new reservations.
        promotion_id = _sha256(promotion)[:32]
    return _parse_promotion_identity(
        {
            "promotion_id": promotion_id,
            "version_tuple_sha256": payload.get("version_tuple_sha256"),
            "cohort_sha256": payload.get("cohort_sha256"),
            "promotion_generation": promotion.get("promotion_generation", 0),
            "publication_nonce": promotion.get("publication_nonce"),
        },
        "canary_toggle_unverified",
    )


def _attempt(value: object) -> AttemptScope:
    try:
        if not isinstance(value, dict):
            raise ValueError("attempt binding must be an object")
        scope = AttemptScope(**value)
    except (TypeError, ValueError) as exc:
        raise A2ARouteRefusal(_LEDGER_UNVERIFIED) from exc
    if scope.role != "writer":
        raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
    return scope


def _valid_counter(value: object) -> bool:
    return type(value) is int and 0 <= value <= _MAX_SAFE_INT


def _attempt_key(binding: Mapping[str, Any]) -> str:
    if "key_sha256" in binding:
        return binding["key_sha256"]
    return _sha256((binding["repo"], binding["job_id"], binding["generation"]))


def _attempt_binding(scope: AttemptScope) -> dict[str, Any]:
    """Keep ordinary scopes inline and bound the storage of arbitrarily long repo or lane IDs."""
    binding = asdict(scope)
    if len(_canonical(binding)) <= _MAX_INLINE_ATTEMPT_BYTES:
        return binding
    return {
        "job_id": scope.job_id, "generation": scope.generation,
        "scope_sha256": _sha256(binding), "key_sha256": _attempt_key(binding),
    }


def _read_attempt_binding(value: object) -> dict[str, Any]:
    if not isinstance(value, dict) or "scope_sha256" not in value:
        return _attempt_binding(_attempt(value))
    if (
        set(value) != {"job_id", "generation", "scope_sha256", "key_sha256"}
        or not isinstance(value["job_id"], str) or not JOB_ID_RE.fullmatch(value["job_id"])
        or not _valid_counter(value["generation"]) or value["generation"] == 0
        or any(not isinstance(value[key], str) or not _SHA256.fullmatch(value[key]) for key in ("scope_sha256", "key_sha256"))
    ):
        raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
    return value


def _execution_payload(
    task: A2ATask, promotion: PromotionIdentity, lease_id: str, key_id: str, *, legacy: bool = False,
) -> bytes:
    identity = promotion.execution_binding()
    if legacy:
        del identity["promotion_generation"]
    return _EXECUTION_DOMAIN + _canonical({
        "key_id": key_id,
        **identity,
        "lease_id": lease_id,
        "terminal_sha256": _sha256(task.to_wire()),
    })


def attest_canary_execution(
    task: A2ATask, *, promotion: PromotionIdentity, lease_id: str, key_id: str, private_key: Ed25519PrivateKey,
) -> A2ATask:
    """Attach the launcher's signature to its durable writer result."""
    if (
        task.state != "completed" or task.scope.role != "writer" or task.result is None
        or _EXECUTION_PROOF in task.result or not _KEY_ID.fullmatch(key_id) or not _LEASE_ID.fullmatch(lease_id)
    ):
        raise Phase0Refusal("canary execution attestation requires a completed writer task")
    signature = private_key.sign(_execution_payload(task, promotion, lease_id, key_id))
    proof = {"key_id": key_id, "signature": _base64url(signature)}
    return replace(task, result={**task.result, _EXECUTION_PROOF: proof})


def _verified_execution_digest(
    task: A2ATask, promotion: PromotionIdentity, lease_id: str, public_keys: Mapping[str, Ed25519PublicKey],
) -> str:
    try:
        if task.state != "completed" or task.scope.role != "writer" or task.result is None:
            raise ValueError("terminal writer result required")
        result = dict(task.result)
        proof = result.pop(_EXECUTION_PROOF)
        if not isinstance(proof, dict) or set(proof) != {"key_id", "signature"}:
            raise ValueError("malformed launcher signature")
        key_id, signature = proof["key_id"], proof["signature"]
        if not _KEY_ID.fullmatch(key_id) or not _SIGNATURE.fullmatch(signature):
            raise ValueError("malformed launcher key ID or signature encoding")
        unsigned = replace(task, result=result)
        payload = _execution_payload(unsigned, promotion, lease_id, key_id)
        decoded = base64.urlsafe_b64decode(signature + "==")
        if _base64url(decoded) != signature:
            raise ValueError("noncanonical launcher signature encoding")
        key = public_keys[key_id]
        try:
            key.verify(decoded, payload)
        except InvalidSignature:
            if promotion.promotion_generation != 0:
                raise
            # A legacy unresolved execution can still settle its own original lease.
            payload = _execution_payload(unsigned, promotion, lease_id, key_id, legacy=True)
            key.verify(decoded, payload)
        return _sha256({"payload_sha256": hashlib.sha256(payload).hexdigest(), "proof": proof})
    except (KeyError, TypeError, ValueError, InvalidSignature, RecursionError) as exc:
        raise A2ARouteRefusal("canary_terminal_evidence_unverified") from exc


_KillSwitchIdentity = tuple[int, int, str]


def _acknowledged(toggle: Mapping[str, Any] | None, identity: _KillSwitchIdentity) -> bool:
    """Whether the toggle's open promotion observed, and so cleared, exactly this kill-switch."""
    promotion = toggle.get("promotion") if toggle is not None and toggle.get("rolled_back") is False else None
    return isinstance(promotion, dict) and promotion.get("cleared_killswitch_sha256") == identity[2]


def _generation(record: Mapping[str, Any] | None) -> int:
    return record.get("generation", 0) if record is not None else 0


@dataclass(slots=True)
class _LedgerState:
    leases: list[dict[str, Any]]
    completions: dict[str, dict[str, Any]]
    promotion_generation: int = 0
    compacted_completion: dict[str, Any] | None = None
    failed_attempts: list[dict[str, Any]] = field(default_factory=list)

    def compacted_runs(self, promotion: dict[str, Any] | None) -> int:
        summary = self.compacted_completion
        return summary["completed_runs"] if summary is not None and summary["promotion"] == promotion else 0

    def next_promotion_generation(self, current: PromotionIdentity | None) -> int:
        return max(self.promotion_generation, current.promotion_generation if current is not None else 0) + 1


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
        launcher_public_keys: Mapping[str, Ed25519PublicKey] | None = None,
    ) -> None:
        if cohort_sha256 is not None and (not isinstance(cohort_sha256, str) or not _SHA256.fullmatch(cohort_sha256)):
            raise ValueError("canary cohort digest must be a SHA-256 hex digest")
        self.root = Path(os.path.abspath(root))
        self._cohort_sha256 = cohort_sha256
        self._lock_timeout = _positive_seconds(lock_timeout_seconds, MAX_LOCK_TIMEOUT_SECONDS, "lock timeout")
        self._clock = clock
        self._pid_alive = pid_alive
        self._boot_id = _current_boot_id() if boot_id is None else boot_id
        self._launcher_public_keys = dict(launcher_public_keys or {})

    @property
    def toggle_path(self) -> Path:
        return self.root / CANARY_TOGGLE_FILE

    @property
    def ledger_path(self) -> Path:
        return self.root / CANARY_LEDGER_FILE

    @property
    def killswitch_path(self) -> Path:
        return self.root / CANARY_KILLSWITCH_FILE

    @property
    def journal_path(self) -> Path:
        return self.root / CANARY_GRADUATION_JOURNAL_FILE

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
                except OSError as exc:
                    raise A2ARouteRefusal("canary_ledger_unavailable") from exc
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
            set(payload) not in (_TOGGLE_FIELDS, _TOGGLE_FIELDS | {"generation"})
            or type(_generation(payload)) is not int
            or _generation(payload) < 0
            or type(payload["rolled_back"]) is not bool
            or not isinstance(payload["promotion"], (dict, type(None)))
            or not isinstance(payload["rollback"], (dict, type(None)))
            or (payload["rolled_back"] and payload["rollback"] is None)
        ):
            raise A2ARouteRefusal("canary_toggle_unverified")
        return payload, raw

    def _close_marker_path(self, promotion: PromotionIdentity) -> Path:
        suffix = f"-{promotion.promotion_generation}" if promotion.promotion_generation else ""
        if promotion.publication_nonce is not None:
            suffix += f"-{promotion.publication_nonce}"
        return self.root / f"canary-close-{promotion.promotion_id}{suffix}.json"

    def _pending_close(self, promotion: PromotionIdentity) -> dict[str, Any] | None:
        refusal = "canary_rollback_pending"
        marker, _ = _read_private_json(self._close_marker_path(promotion), refusal)
        if marker is not None and (
            set(marker) - {"promotion_generation", "publication_nonce"} != {"schema_version", "promotion_id", "reason", "requested_at"}
            or marker["promotion_id"] != promotion.promotion_id or not _text(marker["reason"])
            or not _valid_counter(marker.get("promotion_generation", 0))
            or marker.get("promotion_generation", 0) != promotion.promotion_generation
            or marker.get("publication_nonce") != promotion.publication_nonce
            or type(marker["requested_at"]) is not float or not math.isfinite(marker["requested_at"])
        ):
            raise A2ARouteRefusal(refusal)
        return marker

    def _publish_pending_close(self, promotion: PromotionIdentity, reason: str, now: float) -> None:
        marker = {
            "schema_version": _SCHEMA, "promotion_id": promotion.promotion_id,
            "promotion_generation": promotion.promotion_generation, "reason": reason, "requested_at": float(now),
        }
        if promotion.publication_nonce is not None:
            marker["publication_nonce"] = promotion.publication_nonce
        _publish_private_json(self._close_marker_path(promotion), marker)

    def _require_no_pending_close(self, promotion: PromotionIdentity) -> None:
        if self._pending_close(promotion) is not None:
            raise A2ARouteRefusal("canary_rollback_pending")

    def _discard_pending_close(self, promotion: PromotionIdentity) -> None:
        # The durable toggle already closes this promotion if cleanup fails.
        with suppress(OSError):
            self._close_marker_path(promotion).unlink(missing_ok=True)
            _fsync_directory(self.root)

    def _effective_toggle(self) -> dict[str, Any] | None:
        """Observe and fold a close marker for this promotion only. Hold the lock."""
        toggle, _ = self._toggle()
        if toggle is None or toggle["promotion"] is None or toggle["rolled_back"]:
            return toggle
        _promoted_cohort(toggle)
        binding = _promotion_identity(toggle)
        marker = self._pending_close(binding)
        if marker is None:
            return toggle
        receipt, promotion = self._drain_receipt(marker["reason"], marker["requested_at"], lock_acquired=False)
        rollback = {"receipt": receipt, "receipt_sha256": _sha256(receipt)}
        generation = self._rollback_generation()
        try:
            self._flip_toggle(rollback, promotion, generation)
        except A2ARouteRefusal as exc:
            if exc.reason != "canary_toggle_unavailable":
                raise
            # Even with a persistently unwritable toggle, readers see the close.
            pass
        else:
            self._discard_pending_close(binding)
        return {**toggle, "generation": generation, "rolled_back": True, "rollback": rollback}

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
            or set(payload) not in (_KILLSWITCH_FIELDS, _KILLSWITCH_FIELDS | {"generation"})
            or type(_generation(payload)) is not int
            or _generation(payload) < 0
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

    def _admission(self) -> tuple[CanaryCohortPolicy, PromotionIdentity]:
        """The sealed cohort admission enforces, or raise naming why admission is closed. Hold the lock.

        Checks the kill-switch file and the toggle file. Either one closes
        admission on its own, so a toggle a wedged promotion rewrote cannot
        reopen it while a kill-switch it never observed exists.
        """
        killswitch, identity = self._killswitch()
        toggle = self._effective_toggle()
        if toggle is not None and toggle["rolled_back"]:
            raise A2ARouteRefusal("canary_rolled_back")
        if killswitch is not None and identity is not None and not _acknowledged(toggle, identity):
            raise A2ARouteRefusal("canary_rolled_back")
        if toggle is None or toggle["promotion"] is None:
            raise A2ARouteRefusal("canary_not_promoted")
        sealed = _promoted_cohort(toggle)
        binding = _promotion_identity(toggle)
        # The verified cohort digest also binds which execution transport can reserve a slot.
        if sealed is None or binding.cohort_sha256 != self._cohort_sha256:
            raise A2ARouteRefusal("canary_cohort_not_promoted")
        return sealed, binding

    def admitted_promotion(self) -> PromotionIdentity:
        with self.locked():
            return self._admission()[1]

    def _ledger_state(self) -> _LedgerState:
        payload, _ = _read_private_json(self.ledger_path, _LEDGER_UNVERIFIED)
        if payload is None:
            return _LedgerState([], {})
        optional = {"completed_executions", "compacted_completion", "promotion_generation", "failed_attempts"}
        generation = payload.get("promotion_generation", 0)
        if (
            set(payload) - optional != {"schema_version", "leases"}
            or not isinstance(payload["leases"], list) or not _valid_counter(generation)
        ):
            raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
        leases = [_lease_record(item) for item in payload["leases"]]
        held_ids = {lease["lease_id"] for lease in leases}
        completions = payload.get("completed_executions", {})
        if len(held_ids) != len(leases) or not isinstance(completions, dict) or held_ids.intersection(completions):
            raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
        attempts = set()
        for lease_id, item in completions.items():
            if (
                not _LEASE_ID.fullmatch(lease_id) or not isinstance(item, dict)
                or set(item) - {"sequence", "attempt_evidence"} != {"promotion", "attempt", "terminal_evidence_sha256"}
                or not _valid_counter(item.get("sequence", 0))
                or not isinstance(item["terminal_evidence_sha256"], str)
                or not _SHA256.fullmatch(item["terminal_evidence_sha256"])
            ):
                raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
            item["promotion"] = _parse_promotion_identity(item["promotion"], _LEDGER_UNVERIFIED).execution_binding()
            item["attempt"] = _read_attempt_binding(item["attempt"])
            if "attempt_evidence" in item:
                _read_attempt_evidence(
                    item["attempt_evidence"], lease_id=lease_id,
                    version_tuple_sha256=item["promotion"]["version_tuple_sha256"],
                )
            attempt = _attempt_key(item["attempt"])
            if attempt in attempts:
                raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
            attempts.add(attempt)
        summary = payload.get("compacted_completion")
        if summary is not None:
            if (
                not isinstance(summary, dict) or set(summary) != {"promotion", "completed_runs"}
                or not _valid_counter(summary["completed_runs"]) or summary["completed_runs"] == 0
            ):
                raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
            summary["promotion"] = _parse_promotion_identity(summary["promotion"], _LEDGER_UNVERIFIED).execution_binding()
        failed_attempts = payload.get("failed_attempts", [])
        if not isinstance(failed_attempts, list):
            raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
        failed_attempts = [_read_attempt_evidence(item) for item in failed_attempts]
        failed_ids = {item["a2a_lease_id"] for item in failed_attempts}
        if len(failed_ids) != len(failed_attempts) or failed_ids.intersection(held_ids) or failed_ids.intersection(completions):
            raise A2ARouteRefusal(_LEDGER_UNVERIFIED)
        return _LedgerState(leases, completions, generation, summary, failed_attempts)

    def _leases(self) -> list[dict[str, Any]]:
        return self._ledger_state().leases

    def _live(self, lease: Mapping[str, Any]) -> bool:
        """A remote outcome hold survives owner exit and local reboot until reconciliation."""
        return lease.get("unresolved", False) or (
            lease["boot_id"] == self._boot_id and bool(self._pid_alive(lease["pid"]))
        )

    def _compact_completions(self, state: _LedgerState, promotion: PromotionIdentity | None) -> None:
        """Keep recent dedup records and fold older active credits into a promotion-scoped total. Hold the lock."""
        active = promotion.execution_binding() if promotion is not None else None
        linked = [lease["promotion"] for lease in state.leases if "promotion" in lease and self._live(lease)]
        relevant = [
            (lease_id, item) for lease_id, item in state.completions.items()
            if item["promotion"] == active or item["promotion"] in linked
        ]
        relevant.sort(
            key=lambda entry: (
                entry[1]["promotion"] == active, entry[1].get("sequence", 0), entry[1]["attempt"].get("expires_at", 0),
            ),
            reverse=True,
        )
        evicted = sum(item["promotion"] == active for _, item in relevant[_MAX_RETAINED_COMPLETIONS:])
        total = state.compacted_runs(active) + evicted
        state.compacted_completion = {"promotion": active, "completed_runs": total} if total else None
        state.completions = dict(relevant[:_MAX_RETAINED_COMPLETIONS])

    def _journal(self) -> dict[str, Any]:
        """Read rollback history and validate any legacy journal fields. Hold the lock."""
        payload, _ = _read_private_json(self.journal_path, _JOURNAL_UNVERIFIED)
        if payload is None:
            return {"schema_version": _SCHEMA, "rollback_episodes": 0}
        runs = payload.get("completed_runs", {})
        episodes = payload.get("rollback_episodes")
        bindings = payload.get("lease_cohorts", {})
        if (
            set(payload) not in (_JOURNAL_FIELDS, _UNBOUND_JOURNAL_FIELDS, {"schema_version", "rollback_episodes"})
            or not isinstance(runs, dict)
            or not all(_SHA256.fullmatch(cohort) and type(count) is int and count > 0 for cohort, count in runs.items())
            or type(episodes) is not int
            or episodes < 0
            or not isinstance(bindings, dict)
            or not all(
                _LEASE_ID.fullmatch(lease_id) and isinstance(cohort, str) and _SHA256.fullmatch(cohort)
                for lease_id, cohort in bindings.items()
            )
        ):
            raise A2ARouteRefusal(_JOURNAL_UNVERIFIED)
        return payload

    def _journal_update(self) -> None:
        """Count an ended rollback. Legacy cohort counters never authorize graduation."""
        record = {"schema_version": _SCHEMA, "rollback_episodes": self._journal()["rollback_episodes"] + 1}
        _replace_private_json(self.journal_path, record)

    def _graduation_snapshot(
        self,
    ) -> tuple[_KillSwitchIdentity | None, dict[str, Any] | None, PromotionIdentity | None, int, int, int]:
        """Read and count only the active promotion's executions under one lock."""
        with self.locked():
            identity = self._killswitch_identity()
            toggle = self._effective_toggle()
            state = self._ledger_state()
            binding = _promotion_identity(toggle) if toggle is not None and _promoted_cohort(toggle) else None
            expected = binding.execution_binding() if binding is not None else None
            completed = state.compacted_runs(expected) + sum(item["promotion"] == expected for item in state.completions.values())
            live = sum(self._live(lease) for lease in state.leases)
            return identity, toggle, binding, live, completed, self._journal()["rollback_episodes"]

    def _store(
        self, state: _LedgerState, *, headroom: int = 0, before_replace: Callable[[], None] | None = None,
    ) -> None:
        data = {
            "schema_version": _SCHEMA, "leases": state.leases, "completed_executions": state.completions,
            "promotion_generation": state.promotion_generation, "compacted_completion": state.compacted_completion,
        }
        spare = _MAX_FILE_BYTES - (len(_canonical(data)) + 1 + headroom)
        if spare < 0:
            raise A2ARouteRefusal("canary_ledger_capacity_exceeded")
        if state.failed_attempts:
            # Choose the newest records that fit without consuming reserved lease headroom.
            spare -= len(b',"failed_attempts":[]')
            retained = []
            for evidence in reversed(state.failed_attempts[-_MAX_RETAINED_FAILED_ATTEMPTS:]):
                size = len(_canonical(evidence))
                if size > spare:
                    break
                retained.append(evidence)
                spare -= size + 1  # Allow for the comma before the next record.
            if not retained:
                raise A2ARouteRefusal("canary_ledger_capacity_exceeded")
            state.failed_attempts = retained[::-1]
            data["failed_attempts"] = state.failed_attempts
        try:
            _replace_private_json(self.ledger_path, data, before_replace=before_replace)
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
            sealed, binding = self._admission()
            if backend not in sealed.backends:
                raise A2ARouteRefusal("backend_outside_canary_cohort")
            if self._pid_alive(pid) is not True:
                # A dead owner could never release, and its lease would be reclaimed at once.
                raise A2ARouteRefusal("canary_load_unverified")
            now = self._clock()
            state = self._ledger_state()
            state.leases = [lease for lease in state.leases if self._live(lease)]
            if len(state.leases) >= min(max_in_flight, sealed.max_in_flight):
                raise A2ARouteRefusal("canary_concurrency_exhausted")
            record = {
                "lease_id": uuid4().hex,
                "backend": backend,
                "pid": pid,
                "boot_id": self._boot_id,
                "acquired_at": float(now),
                "expires_at": float(now + sealed.lease_ttl_seconds),
                "promotion": binding.execution_binding(),
            }
            if sealed.execution_transport == OFFICIAL_BINARY_TRANSPORT:
                record["attempt_evidence"] = _transport_evidence(
                    record["lease_id"], sealed.execution_transport, binding.version_tuple_sha256,
                )
            self._compact_completions(state, binding)
            state.leases.append(record)
            self._store(
                state, headroom=len(state.leases) * _LEASE_HEADROOM_BYTES,
                before_replace=lambda: self._require_no_pending_close(binding),
            )
            try:
                self._require_no_pending_close(binding)
            except A2ARouteRefusal:
                state.leases.pop()
                self._store(state)
                raise
        return _lease(record)

    def release(self, lease: CanarySlotLease) -> bool:
        """Release capacity for a lease without an unresolved remote outcome."""
        if type(lease) is not CanarySlotLease:
            raise A2ARouteRefusal("canary_load_unverified")
        return self.release_lease_id(lease.lease_id, backend=lease.backend)

    def release_lease_id(self, lease_id: str, *, backend: str | None = None) -> bool:
        """Compatibility release for leases that have no unresolved remote outcome."""
        return self._release_lease_id(lease_id, backend=backend, reconciled=False)

    def release_completed_lease_id(
        self, lease_id: str, *, terminal_task: A2ATask, expected_promotion: PromotionIdentity, backend: str | None = None,
    ) -> bool:
        """Verify, release and credit the bound execution with one durable ledger replacement."""
        if not isinstance(terminal_task, A2ATask) or not isinstance(lease_id, str) or not _LEASE_ID.fullmatch(lease_id):
            raise A2ARouteRefusal("canary_terminal_evidence_required")
        with self.locked():
            _, promotion = self._admission()
            if promotion != expected_promotion:
                raise A2ARouteRefusal("canary_promotion_changed")
            state = self._ledger_state()
            for lease in state.leases:
                if lease["lease_id"] == lease_id and backend in (None, lease["backend"]) and self._live(lease):
                    break
            else:
                return False
            attempt = _attempt_binding(terminal_task.scope)
            binding = promotion.execution_binding()
            if lease.get("promotion") != binding or lease.get("attempt") != attempt:
                raise A2ARouteRefusal("canary_terminal_attempt_mismatch")
            digest = _verified_execution_digest(terminal_task, promotion, lease_id, self._launcher_public_keys)
            key = _attempt_key(attempt)
            if any(_attempt_key(item["attempt"]) == key for item in state.completions.values()):
                raise A2ARouteRefusal("canary_execution_already_credited")
            sequence = max((item.get("sequence", 0) for item in state.completions.values()), default=0) + 1
            completion = {
                "promotion": binding,
                "attempt": attempt,
                "terminal_evidence_sha256": digest,
                "sequence": sequence,
            }
            if "attempt_evidence" in lease:
                completion["attempt_evidence"] = _transport_evidence(
                    lease_id, lease["attempt_evidence"]["a2a_execution_transport"], promotion.version_tuple_sha256,
                ) | {"a2a_task_id": terminal_task.id, "a2a_outcome": "completed"}
            state.completions[lease_id] = completion
            state.leases.remove(lease)
            self._compact_completions(state, promotion)
            self._store(state, before_replace=lambda: self._admission())
            return True

    def release_failed_lease_id(
        self, lease_id: str, *, backend: str | None = None, attempt_evidence: Mapping[str, Any] | None = None,
    ) -> bool:
        """Release a reconciled lease and retain its failure evidence in the same write."""
        return self._release_lease_id(lease_id, backend=backend, reconciled=True, attempt_evidence=attempt_evidence)

    def mark_lease_uncertain(
        self, lease: CanarySlotLease, *, expected_promotion: PromotionIdentity | None = None,
    ) -> PromotionIdentity:
        """Persist the hold before contacting the peer, including across a caller crash."""
        with self.locked():
            _, promotion = self._admission()
            if expected_promotion is not None and promotion != expected_promotion:
                raise A2ARouteRefusal("canary_promotion_changed")
            state = self._ledger_state()
            for record in state.leases:
                if _lease(record) == lease and self._live(record) and not record.get("unresolved"):
                    if record.get("promotion") != promotion.execution_binding():
                        raise A2ARouteRefusal("canary_promotion_changed")
                    record["unresolved"] = True
                    self._compact_completions(state, promotion)
                    self._store(state, before_replace=lambda: self._require_no_pending_close(promotion))
                    return promotion
        raise A2ARouteRefusal("canary_lease_unresolved_or_missing")

    def bind_lease_attempt(self, lease: CanarySlotLease, scope: AttemptScope) -> None:
        """Bind the prepared attempt before its first executable request."""
        if scope.role != "writer":
            raise A2ARouteRefusal("canary_terminal_attempt_mismatch")
        with self.locked():
            _, promotion = self._admission()
            state = self._ledger_state()
            for record in state.leases:
                if _lease(record) == lease and record.get("unresolved") is True:
                    break
            else:
                raise A2ARouteRefusal("canary_lease_unresolved_or_missing")
            if record.get("promotion") != promotion.execution_binding():
                raise A2ARouteRefusal("canary_promotion_changed")
            attempt = _attempt_binding(scope)
            if record.get("attempt", attempt) != attempt:
                raise A2ARouteRefusal("canary_terminal_attempt_mismatch")
            key = _attempt_key(attempt)
            occupied = [
                item["attempt"] for item in [*state.leases, *state.completions.values()] if item is not record and "attempt" in item
            ]
            if any(_attempt_key(item) == key for item in occupied):
                raise A2ARouteRefusal("canary_attempt_already_bound")
            record["attempt"] = attempt
            self._compact_completions(state, promotion)
            self._store(state, before_replace=lambda: self._require_no_pending_close(promotion))

    def record_attempt_failure(self, lease_id: str, *, attempt_evidence: Mapping[str, Any]) -> None:
        """Record the known outcome of a held attempt for later reconciliation."""
        with self.locked():
            state = self._ledger_state()
            for lease in state.leases:
                if lease["lease_id"] == lease_id and lease.get("unresolved") is True:
                    lease["attempt_evidence"] = _merge_attempt_evidence(lease, attempt_evidence)
                    self._store(state)
                    return
        raise A2ARouteRefusal("canary_lease_unresolved_or_missing")

    def _release_lease_id(
        self, lease_id: str, *, backend: str | None, reconciled: bool, attempt_evidence: Mapping[str, Any] | None = None,
    ) -> bool:
        if not isinstance(lease_id, str) or not _LEASE_ID.fullmatch(lease_id):
            raise A2ARouteRefusal("canary_load_unverified")
        with self.locked():
            state = self._ledger_state()
            kept = []
            released = False
            for lease in state.leases:
                if not self._live(lease):
                    continue
                if (
                    lease["lease_id"] != lease_id or backend not in (None, lease["backend"])
                    or (lease.get("unresolved") and not reconciled)
                ):
                    kept.append(lease)
                    continue
                if reconciled and (attempt_evidence is not None or "attempt_evidence" in lease):
                    evidence = _merge_attempt_evidence(lease, {} if attempt_evidence is None else attempt_evidence)
                    evidence.setdefault("a2a_outcome", "released")
                    evidence.setdefault("reason", "canary_failed_lease_released")
                    state.failed_attempts.append(_read_attempt_evidence(evidence))
                released = True
            if kept != state.leases:
                state.leases = kept
                with suppress(*_UNVERIFIED, KeyError, TypeError):
                    toggle, _ = self._toggle()
                    if _promoted_cohort(toggle) is not None:
                        self._compact_completions(state, _promotion_identity(toggle))
                self._store(state)
        return released

    def attempt_evidence(self, lease_id: str) -> dict[str, Any] | None:
        """Read transport evidence for a held or retained attempt."""
        with self.locked():
            state = self._ledger_state()
            for lease in state.leases:
                if lease["lease_id"] == lease_id:
                    return lease.get("attempt_evidence")
            if lease_id in state.completions:
                return state.completions[lease_id].get("attempt_evidence")
            return next((item for item in state.failed_attempts if item["a2a_lease_id"] == lease_id), None)

    def live_leases(self) -> tuple[CanarySlotLease, ...]:
        """The leases that currently hold slots. Reads under the lock and changes nothing."""
        with self.locked():
            return tuple(_lease(lease) for lease in self._leases() if self._live(lease))

    def toggle(self) -> dict[str, Any] | None:
        with self.locked():
            return self._effective_toggle()

    def drain_report(self) -> dict[str, Any]:
        """Whether admission is open, and which leases still hold slots after a rollback.

        Once rolled back, by the toggle or by a kill-switch, every live lease
        remains in flight, including one that landed after the flip. Overdue
        leases are live. drained is never true while any lease is live.
        """
        with self.locked():
            killswitch, identity = self._killswitch()
            toggle = self._effective_toggle()
            now = self._clock()
            state = self._ledger_state()
            live = [lease for lease in state.leases if self._live(lease)]
            binding = None
            with suppress(*_UNVERIFIED, KeyError, TypeError):
                if toggle is not None and toggle["promotion"] is not None:
                    binding = _promotion_identity(toggle)
        toggle_rolled_back = toggle is not None and toggle["rolled_back"]
        active = killswitch if identity is not None and not _acknowledged(toggle, identity) else None
        rolled_back = toggle_rolled_back or active is not None
        receipt = verify_drain_receipt(toggle if toggle_rolled_back else active) if rolled_back else None
        killswitch_receipt = verify_drain_receipt(active) if active is not None else None
        overdue = [lease["lease_id"] for lease in live if now >= lease["expires_at"]]
        held = [asdict(_lease(lease)) for lease in live]
        promoted = toggle is not None and toggle["promotion"] is not None
        return {
            "generation": max(_generation(toggle), _generation(killswitch)),
            "next_promotion_generation": state.next_promotion_generation(binding),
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

    def record_promotion(
        self, promotion: Mapping[str, Any], *, now: float,
        expected_generation: int | None = None, refuse_if_rolled_back: bool = False,
        expected_promotion_generation: int | None = None,
    ) -> dict[str, Any]:
        """Open admission for a verified promotion. Use CanaryController.promote, which verifies it.

        A forced rollback always wins. The promotion clears only the kill-switch
        it observed on taking the lock, by recording that kill-switch's digest.
        It never unlinks it, so no interleaving can remove a newer one. A
        kill-switch that appears or changes before or after the toggle rename
        refuses the promotion and keeps admission closed.

        A promotion that reopens a rolled-back toggle, clears a kill-switch or
        replaces an unverifiable toggle ends a rollback episode. The graduation
        journal counts it just before the rename, so a crash can only overcount.
        A journal write that fails refuses the promotion. An unverifiable journal
        is left as found, which the graduation evaluator refuses.
        """
        payload = promotion.get("payload") if isinstance(promotion, Mapping) else None
        if not isinstance(payload, dict) or promotion.get("payload_sha256") != _sha256(payload):
            raise A2ARouteRefusal("canary_toggle_unverified")
        if expected_generation is not None and (type(expected_generation) is not int or expected_generation < 0):
            raise A2ARouteRefusal("promotion_precondition_failed")
        if expected_promotion_generation is not None and not _valid_counter(expected_promotion_generation):
            raise A2ARouteRefusal("promotion_precondition_failed")
        _sealed_cohort(payload)
        with self.locked():
            killswitch, observed = self._killswitch()
            try:
                toggle = self._effective_toggle()
                toggle_verified = True
            except A2ARouteRefusal as exc:
                if exc.reason == "canary_rollback_pending":
                    raise
                toggle, toggle_verified = None, False
            current = _promotion_identity(toggle) if toggle is not None and toggle["promotion"] is not None else None
            ends_rollback = (
                not toggle_verified
                or (toggle is not None and toggle["rolled_back"])
                or (observed is not None and not _acknowledged(toggle, observed))
            )
            generation = max(_generation(toggle), _generation(killswitch))
            if refuse_if_rolled_back and ends_rollback:
                raise A2ARouteRefusal("canary_rolled_back")
            if expected_generation is not None and (not toggle_verified or generation != expected_generation):
                raise A2ARouteRefusal("promotion_precondition_failed")
            state = self._ledger_state()
            promotion_generation = state.next_promotion_generation(current)
            if expected_promotion_generation is not None and promotion_generation != expected_promotion_generation:
                raise A2ARouteRefusal("promotion_precondition_failed")
            record = {
                "schema_version": _SCHEMA,
                "generation": generation + 1,
                "rolled_back": False,
                "promotion": {
                    "promotion_id": uuid4().hex,
                    **promotion,
                    "promotion_generation": promotion_generation,
                    "promoted_at": float(now),
                    "cleared_killswitch_sha256": observed[2] if observed is not None else None,
                },
                "rollback": toggle["rollback"] if toggle is not None else None,
            }
            binding = _promotion_identity(record)
            if current is not None and current.promotion_id == binding.promotion_id:
                raise A2ARouteRefusal("promotion_precondition_failed")

            # Allocate durably before publishing the toggle. A failed rename or
            # a lockless forced rollback can consume a generation but cannot reuse it.
            self._compact_completions(state, current)
            state.promotion_generation = promotion_generation
            self._store(state)

            def check_close_requests() -> None:
                if self._killswitch_identity() != observed:
                    raise A2ARouteRefusal("canary_rolled_back")
                self._require_no_pending_close(binding)

            def before_rename() -> None:
                check_close_requests()
                if ends_rollback:
                    with suppress(A2ARouteRefusal):
                        self._journal_update()

            try:
                _replace_private_json(self.toggle_path, record, before_replace=before_rename)
            except OSError as exc:
                raise A2ARouteRefusal("canary_toggle_unavailable") from exc
            # A kill-switch published during the rename was never observed, so admission stays closed.
            check_close_requests()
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

    def _rollback_generation(self) -> int:
        generation = 0
        with suppress(*_UNVERIFIED):
            generation = _generation(self._toggle()[0])
        with suppress(*_UNVERIFIED):
            generation = max(generation, _generation(self._killswitch()[0]))
        return generation + 1

    def _flip_toggle(self, rollback: Mapping[str, Any], promotion: Any, generation: int) -> None:
        record = {
            "schema_version": _SCHEMA, "generation": generation,
            "rolled_back": True, "promotion": promotion, "rollback": dict(rollback),
        }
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
        generation = self._rollback_generation()
        killswitch = {
            "schema_version": _SCHEMA,
            "generation": generation,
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
            self._flip_toggle(rollback, promotion, generation)
        except A2ARouteRefusal:
            if not published:
                raise
        return CanaryDrainReceipt(receipt, rollback["receipt_sha256"])

    def close_admission(
        self, reason: str, *, now: float, lock_timeout_seconds: float = ROLLBACK_LOCK_TIMEOUT_SECONDS,
        expected_promotion: PromotionIdentity | None = None,
    ) -> CanaryDrainReceipt | None:
        """Flip the toggle file to rolled_back under the lock. A wedged lock delays, never blocks, the flip."""
        if not _text(reason):
            raise ValueError("a rollback names its reason")
        if expected_promotion is not None and not isinstance(expected_promotion, PromotionIdentity):
            raise ValueError("invalid rollback promotion identity")
        limit = _positive_seconds(lock_timeout_seconds, MAX_LOCK_TIMEOUT_SECONDS, "lock timeout")
        marker_published = False
        try:
            with self.locked(limit):
                if expected_promotion is not None:
                    toggle, _ = self._toggle()
                    if (
                        toggle is None or toggle["promotion"] is None or toggle["rolled_back"]
                        or _promotion_identity(toggle) != expected_promotion
                    ):
                        return None
                    with suppress(OSError):
                        self._publish_pending_close(expected_promotion, reason, now)
                        marker_published = True
                receipt, promotion = self._drain_receipt(reason, now, lock_acquired=True)
                receipt_sha256 = _sha256(receipt)
                self._flip_toggle(
                    {"receipt": receipt, "receipt_sha256": receipt_sha256}, promotion, self._rollback_generation()
                )
                if expected_promotion is not None:
                    self._discard_pending_close(expected_promotion)
                return CanaryDrainReceipt(receipt, receipt_sha256)
        except A2ARouteRefusal as refusal:
            if refusal.reason not in _LOCK_FAILURES:
                raise
            if expected_promotion is not None:
                if not marker_published:
                    self._publish_pending_close(expected_promotion, reason, now)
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
    receipt = target.close_admission(reason, now=wall_clock(), lock_timeout_seconds=lock_timeout_seconds)
    assert receipt is not None
    return receipt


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


def _manifest_matches_transport(manifest: object, digest: str | None, execution_transport: str) -> bool:
    if execution_transport == A2A_EGRESS_GATEWAY_TRANSPORT:
        if not isinstance(manifest, Mapping):
            return True  # The matrix evaluator already requires an object.
        if (
            manifest.get("execution_mode") not in (None, launcher.EXECUTION_MODE_GATEWAY)
            or manifest.get("schema_version") == 3
            or manifest.get("schema") == 3
        ):
            return False
        if "schema_version" not in manifest:
            return True  # Legacy gateway matrix manifests still use the original matrix digest check.
        mode = launcher.EXECUTION_MODE_GATEWAY
    else:
        if not isinstance(manifest, Mapping) or manifest.get("schema_version") != 3:
            return False
        mode = launcher.EXECUTION_MODE_OFFICIAL_BINARY
    try:
        parsed = launcher.VersionTupleManifest.from_json(_canonical(dict(manifest)), allowed_execution_modes=(mode,))
    except (TypeError, ValueError, OverflowError, RecursionError):
        return False
    return parsed.execution_mode == mode and parsed.sha256 == digest


def _matrix_failures(
    report: object, *, execution_transport: str = A2A_EGRESS_GATEWAY_TRANSPORT,
) -> tuple[list[str], str | None]:
    """Rebuild the matrix report and reuse its own 13/13 evaluator ([DATA-14])."""
    if not isinstance(report, Mapping) or not isinstance(report.get("rows"), list):
        return ["matrix_report_invalid"], None
    try:
        rows = tuple(matrix.ScenarioProofRecord(**{key: row[key] for key in _ROW_FIELDS}) for row in report["rows"])
        run = matrix.MatrixRunReport(report["version_tuple_sha256"], report["variant"], rows)
    except (KeyError, TypeError, AttributeError):
        return ["matrix_report_invalid"], None
    failures = []
    first_artifact = rows[0].proof_artifact if rows else None
    manifest = first_artifact.get("version_tuple_manifest") if isinstance(first_artifact, Mapping) else None
    if not _manifest_matches_transport(manifest, run.version_tuple_sha256, execution_transport):
        failures.append("matrix_manifest_transport_mismatch")
    try:
        complete = run.all_passed
    except (TypeError, AttributeError, ValueError, OverflowError, RecursionError):
        return [*failures, "matrix_report_invalid"], None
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
    matrix_failures, version_tuple = _matrix_failures(evidence.matrix_report, execution_transport=policy.execution_transport)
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
    except (TypeError, ValueError, OverflowError, RecursionError):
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
        launcher_public_keys: Mapping[str, Ed25519PublicKey] | None = None,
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
            launcher_public_keys=launcher_public_keys,
        )

    def route(self, dispatch: CanaryDispatch, *, owner_pid: int | None = None) -> A2ACanaryDecision:
        """Admit dispatch to a2a-remote with a reserved slot, or name why it keeps detached SSH."""

        def fallback(reason: str) -> A2ACanaryDecision:
            return A2ACanaryDecision(dispatch.backend, DETACHED_SSH_ROUTE, reason)

        if not self.policy.enabled:
            return fallback("canary_disabled")
        adapter_policy = self.policy.adapter_policy
        refusal = canary_policy_refusal(
            adapter_policy,
            backend=dispatch.backend,
            credential=dispatch.credential,
            degraded=dispatch.degraded,
            binary_sha256=dispatch.binary_sha256,
            pinned_binary_sha256=dispatch.pinned_binary_sha256,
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
            binary_sha256=dispatch.binary_sha256,
            pinned_binary_sha256=dispatch.pinned_binary_sha256,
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
        self, evidence: CanaryPromotionEvidence, *, public_keys: Mapping[str, Ed25519PublicKey],
        expected_generation: int | None = None, refuse_if_rolled_back: bool = False,
        expected_promotion_generation: int | None = None,
        promotion_id: str | None = None, evidence_bundle: Mapping[str, str] | None = None,
        publication_nonce: str | None = None,
    ) -> CanaryPromotionCheck:
        """Open admission for this cohort only if every Phase 0 prerequisite verifies."""
        check = self.check_promotion(evidence, public_keys=public_keys)
        if not check.passed:
            raise CanaryPromotionRefused(check.failures)
        promotion = {"payload": check.payload, "payload_sha256": check.payload_sha256, "seal": dict(evidence.seal)}
        if promotion_id is not None:
            promotion["promotion_id"] = promotion_id
        if publication_nonce is not None:
            promotion["publication_nonce"] = publication_nonce
        if evidence_bundle is not None:
            promotion["evidence_bundle"] = dict(evidence_bundle)
        self.ledger.record_promotion(
            promotion,
            now=self._wall_clock(),
            expected_generation=expected_generation,
            expected_promotion_generation=expected_promotion_generation,
            refuse_if_rolled_back=refuse_if_rolled_back,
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


# --- Phase 2 graduation and rollback drill ----------------------------------------------------


@dataclass(frozen=True, slots=True)
class GraduationVerdict:
    """Whether the Phase 1 canary may graduate to Phase 2, with every reason it may not.

    rollback_events counts ended rollback episodes plus one for a rollback
    still in force. Ended episodes are the journal's count, and at least one
    when an open toggle still carries a rollback receipt. cohort_sha256 names
    the promoted cohort, and completed_runs counts only leases it admitted.
    """

    eligible: bool
    reasons: tuple[str, ...]
    completed_runs: int
    active_leases: int
    killswitch_active: bool
    schema: str
    rollback_events: int = 0
    cohort_sha256: str | None = None
    promotion_id: str | None = None
    promotion_generation: int | None = None
    version_tuple_sha256: str | None = None

    def to_wire(self) -> dict[str, Any]:
        return asdict(self) | {"reasons": list(self.reasons)}


def _graduation_refused(reason: str) -> GraduationVerdict:
    return GraduationVerdict(False, (reason,), 0, 0, False, GRADUATION_SCHEMA)


def _ended_rollback(toggle: Mapping[str, Any] | None) -> bool:
    """Whether an open toggle still carries the receipt of a rollback a promotion ended. Tampering raises.

    record_promotion keeps the last rollback receipt, so it outlives a deleted
    graduation journal and predates any journal on an upgraded ledger.
    """
    if toggle is None or toggle["rolled_back"] or toggle["rollback"] is None:
        return False
    try:
        verify_drain_receipt({"rolled_back": True, "rollback": toggle["rollback"]})
    except A2ARouteRefusal as exc:
        raise A2ARouteRefusal("canary_toggle_unverified") from exc
    return True


def evaluate_phase2_graduation(
    ledger_dir: str | os.PathLike[str],
    *,
    min_completed_runs: int = DEFAULT_MIN_COMPLETED_RUNS,
    max_rollback_events: int = 0,
    require_zero_active_leases: bool = True,
    ledger: CanaryAdmissionLedger | None = None,
    expected_promotion: PromotionIdentity | None = None,
    expected_version_tuple_sha256: str | None = None,
) -> GraduationVerdict:
    """Judge Phase 1 -> Phase 2 graduation on one locked snapshot. Fails closed ([SECD-05]).

    Reads the kill-switch, toggle, lease ledger and graduation journal under
    one lock acquisition and applies drain_report's rules: a kill-switch the
    toggle's promotion did not acknowledge is armed, and every live lease,
    overdue or not, is undrained. Eligibility needs a verified promotion, no
    armed kill-switch, no rollback in force, at least min_completed_runs
    verified executions credited to the promoted tuple, at most
    max_rollback_events rollback episodes and, by default, no live lease. An
    open toggle's rollback receipt counts at least one ended episode, and a
    tampered one refuses as canary_toggle_unverified.

    A missing ledger directory or lock file is never provisioned. Existing
    state can fold a pending rollback marker into the toggle while locked.
    """
    if type(min_completed_runs) is not int or min_completed_runs < 1:
        raise ValueError("graduation needs a positive whole number of completed canary runs")
    if type(max_rollback_events) is not int or max_rollback_events < 0:
        raise ValueError("the rollback event cap must be a non-negative whole number")
    if type(require_zero_active_leases) is not bool:
        raise ValueError("require_zero_active_leases must be a boolean")
    if expected_promotion is not None and not isinstance(expected_promotion, PromotionIdentity):
        raise ValueError("invalid expected promotion identity")
    if expected_version_tuple_sha256 is not None and (
        not isinstance(expected_version_tuple_sha256, str) or not _SHA256.fullmatch(expected_version_tuple_sha256)
    ):
        raise ValueError("invalid expected version tuple digest")
    target = ledger if ledger is not None else CanaryAdmissionLedger(ledger_dir)
    if not os.path.lexists(target.root):
        return _graduation_refused("canary_ledger_missing")
    if not os.path.lexists(target.root / CANARY_LOCK_FILE):
        return _graduation_refused("canary_not_promoted")
    try:
        identity, toggle, binding, live, completed, journal_episodes = target._graduation_snapshot()
        ended_rollback = _ended_rollback(toggle)
    except A2ARouteRefusal as refusal:
        return _graduation_refused(refusal.reason)
    killswitch_active = identity is not None and not _acknowledged(toggle, identity)
    rolled_back = toggle is not None and toggle["rolled_back"]
    # A deleted or pre-journal journal cannot erase the ended episode the open toggle still records (NB-1).
    ended_episodes = max(journal_episodes, int(ended_rollback))
    rollback_events = ended_episodes + int(rolled_back or killswitch_active)
    reasons = []
    if killswitch_active:
        reasons.append("canary_killswitch_active")
    if rolled_back:
        reasons.append("canary_rolled_back")
    if binding is None:
        reasons.append("canary_not_promoted")
    if (
        expected_promotion is not None and binding != expected_promotion
        or expected_version_tuple_sha256 is not None
        and (binding is None or binding.version_tuple_sha256 != expected_version_tuple_sha256)
    ):
        reasons.append("canary_promotion_changed")
        completed = 0
    if completed < min_completed_runs:
        reasons.append("insufficient_completed_runs")
    if rollback_events > max_rollback_events:
        reasons.append("rollback_events_above_cap")
    if require_zero_active_leases and live:
        reasons.append("canary_leases_active")
    return GraduationVerdict(
        eligible=not reasons,
        reasons=tuple(reasons),
        completed_runs=completed,
        active_leases=live,
        killswitch_active=killswitch_active,
        schema=GRADUATION_SCHEMA,
        rollback_events=rollback_events,
        cohort_sha256=binding.cohort_sha256 if binding is not None else None,
        promotion_id=binding.promotion_id if binding is not None else None,
        promotion_generation=binding.promotion_generation if binding is not None else None,
        version_tuple_sha256=binding.version_tuple_sha256 if binding is not None else None,
    )


# A drill against a ledger with no verified promotion rehearses this cohort.
_DRILL_POLICY = CanaryCohortPolicy(
    enabled=True,
    backends=frozenset({"codex-remote"}),
    models=frozenset({"rollback-drill"}),
    lane_kinds=frozenset({"rollback-drill"}),
    max_in_flight=1,
)


@dataclass(frozen=True, slots=True)
class RollbackDrillReport:
    """What a rollback drill proved in its isolated scratch ledger. passed needs every check."""

    passed: bool
    drill_id: str
    reasons: tuple[str, ...]
    cohort_sha256: str
    admitted_before_arm: int
    admitted_while_armed: int
    armed_refusals: tuple[str, ...]
    stale_digest_admitted: int
    cleared_by_exact_digest: bool
    killswitch_sha256: str | None
    live_ledger_unchanged: bool
    schema: str = ROLLBACK_DRILL_SCHEMA

    def to_wire(self) -> dict[str, Any]:
        return asdict(self) | {"reasons": list(self.reasons), "armed_refusals": list(self.armed_refusals)}


def _ledger_fingerprint(root: Path) -> dict[str, str | None]:
    """A read-only digest of every entry in a ledger directory, to prove a drill never wrote there."""
    try:
        names = sorted(os.listdir(root))
    except OSError as exc:
        return {"": type(exc).__name__}
    fingerprint: dict[str, str | None] = {}
    for name in names:
        data = _raw_bytes(root / name)
        fingerprint[name] = hashlib.sha256(data).hexdigest() if data is not None else None
    return fingerprint


def _drill_policy(live_root: Path) -> CanaryCohortPolicy:
    """The live sealed cohort, read without the lock or any write, else the synthetic drill cohort."""
    with suppress(*_UNVERIFIED, TypeError):
        sealed = _promoted_cohort(CanaryAdmissionLedger(live_root)._toggle()[0])
        if sealed is not None:
            return sealed
    return _DRILL_POLICY


def _run_drill(root: Path, policy: CanaryCohortPolicy, drill_id: str) -> dict[str, Any]:
    """Arm and clear the kill-switch in a scratch ledger, counting a2a admissions at each step."""
    controller = CanaryController(root, policy)
    ledger = controller.ledger
    official_binary = policy.execution_transport == OFFICIAL_BINARY_TRANSPORT
    # The drill reserves scratch leases without starting a binary.
    binary_pin = _sha256({"rollback_drill_binary": drill_id}) if official_binary else None
    dispatch = CanaryDispatch(
        min(policy.backends),
        OAUTH_SUBSCRIPTION_CREDENTIAL if official_binary else API_KEY_CREDENTIAL,
        min(policy.models),
        min(policy.lane_kinds),
        binary_sha256=binary_pin,
        pinned_binary_sha256=binary_pin,
    )
    payload = {
        "schema_version": _SCHEMA,
        "cohort": policy.cohort(),
        "cohort_sha256": policy.cohort_sha256,
        "version_tuple_sha256": _sha256({"rollback_drill_id": drill_id}),
        "rollback_drill_id": drill_id,
    }
    promotion = {"payload": payload, "payload_sha256": _sha256(payload), "seal": None}

    def admissions() -> tuple[int, list[str]]:
        """Try every slot of the cohort at once, then release whatever was admitted."""
        decisions = [controller.route(dispatch) for _ in range(policy.max_in_flight)]
        for decision in decisions:
            controller.release(decision)
        return sum(decision.uses_a2a for decision in decisions), [d.reason for d in decisions if not d.uses_a2a]

    promoted = ledger.record_promotion(promotion, now=time.time())
    admitted_before, _ = admissions()
    ledger._force_close(f"rollback drill {drill_id}", time.time())
    killswitch = _raw_bytes(ledger.killswitch_path)
    killswitch_sha256 = hashlib.sha256(killswitch).hexdigest() if killswitch is not None else None
    # Replay the lost update: a wedged promotion renames its promoted toggle over the forced flip.
    _replace_private_json(ledger.toggle_path, promoted)
    admitted_armed, armed_refusals = admissions()
    # A promotion that acknowledged any other kill-switch digest must leave this one armed.
    stale_digest = hashlib.sha256(b"stale:" + (killswitch or b"")).hexdigest()
    stale = promoted | {"promotion": promoted["promotion"] | {"cleared_killswitch_sha256": stale_digest}}
    _replace_private_json(ledger.toggle_path, stale)
    admitted_stale, _ = admissions()
    # A fresh promotion that observed this exact kill-switch clears it by digest, never by unlink.
    cleared = ledger.record_promotion(promotion, now=time.time())
    admitted_after, _ = admissions()
    return {
        "admitted_before_arm": admitted_before,
        "admitted_while_armed": admitted_armed,
        "armed_refusals": tuple(armed_refusals),
        "stale_digest_admitted": admitted_stale,
        "cleared_by_exact_digest": killswitch_sha256 is not None
        and cleared["promotion"]["cleared_killswitch_sha256"] == killswitch_sha256
        and _raw_bytes(ledger.killswitch_path) == killswitch
        and admitted_after == policy.max_in_flight,
        "killswitch_sha256": killswitch_sha256,
    }


def verify_rollback_drill(
    ledger_dir: str | os.PathLike[str],
    *,
    drill_id: str,
    scratch_parent: str | os.PathLike[str] | None = None,
) -> RollbackDrillReport:
    """Rehearse the forced rollback in an isolated scratch ledger. The live ledger is only read.

    The drill records the live sealed cohort (or a synthetic cohort when the
    live ledger has no verified promotion) as promoted in a fresh temporary
    ledger, then proves through the production admission path that:

    1. admission is open and fills the cohort's cap (the green control);
    2. the kill-switch, published with O_CREAT | O_EXCL and an exclusive link,
       closes admission on its own: zero a2a admissions while it is armed, all
       refused as canary_rolled_back, even after a promoted toggle is renamed
       back over the flip;
    3. a promotion that acknowledged any other digest leaves it armed;
    4. a fresh promotion that observed its exact digest clears it, leaves the
       file in place and reopens admission.

    The live ledger directory is fingerprinted before and after, so the report
    also proves the drill wrote nothing there ([TEST-15] Prove the green can go
    red; [RLSE-08] Rollback written before ship). Live canary traffic during
    the drill also changes the fingerprint and fails the drill closed, so run
    it while the live cohort is quiet.
    """
    if not isinstance(drill_id, str) or not _KEY_ID.fullmatch(drill_id):
        raise ValueError("invalid rollback drill ID")
    live_root = Path(os.path.abspath(ledger_dir))
    scratch_base = Path(tempfile.gettempdir() if scratch_parent is None else os.path.abspath(scratch_parent))
    if scratch_base.resolve().is_relative_to(live_root.resolve()):
        raise ValueError("a rollback drill never runs inside the live ledger directory")
    before = _ledger_fingerprint(live_root)
    policy = _drill_policy(live_root)
    reasons: list[str] = []
    observed: dict[str, Any] = {
        "admitted_before_arm": 0,
        "admitted_while_armed": 0,
        "armed_refusals": (),
        "stale_digest_admitted": 0,
        "cleared_by_exact_digest": False,
        "killswitch_sha256": None,
    }
    with tempfile.TemporaryDirectory(prefix="workbay-canary-drill-", dir=scratch_base) as scratch:
        try:
            observed = _run_drill(Path(scratch).resolve() / "ledger", policy, drill_id)
        except _UNVERIFIED as exc:
            reasons.append(f"drill_aborted:{exc.reason if isinstance(exc, A2ARouteRefusal) else type(exc).__name__}")
    live_unchanged = _ledger_fingerprint(live_root) == before
    if observed["admitted_before_arm"] != policy.max_in_flight:
        reasons.append("drill_green_control_failed")
    if observed["killswitch_sha256"] is None:
        reasons.append("drill_killswitch_not_published")
    if observed["admitted_while_armed"] != 0:
        reasons.append("drill_admitted_while_armed")
    if any(reason != "canary_rolled_back" for reason in observed["armed_refusals"]):
        reasons.append("drill_armed_refusal_not_killswitch")
    if observed["stale_digest_admitted"] != 0:
        reasons.append("drill_stale_digest_cleared_killswitch")
    if not observed["cleared_by_exact_digest"]:
        reasons.append("drill_exact_digest_did_not_clear")
    if not live_unchanged:
        reasons.append("drill_touched_live_ledger")
    return RollbackDrillReport(
        passed=not reasons,
        drill_id=drill_id,
        reasons=tuple(reasons),
        cohort_sha256=policy.cohort_sha256,
        live_ledger_unchanged=live_unchanged,
        **observed,
    )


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
    route.add_argument("--binary-sha256", help="observed official binary SHA-256")
    route.add_argument("--pinned-binary-sha256", help="pinned official binary SHA-256")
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
                options.backend,
                options.credential,
                options.model,
                options.lane_kind,
                options.degraded,
                binary_sha256=options.binary_sha256,
                pinned_binary_sha256=options.pinned_binary_sha256,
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
