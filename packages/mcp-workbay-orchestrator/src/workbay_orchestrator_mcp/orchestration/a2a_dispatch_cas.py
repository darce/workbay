"""Phase 0 custody operations for the trusted launcher and coordinator.

The transport supplies a launcher-owned bare export repository. The coordinator
supplies current grant and gate admission state under the publication lock.
The lane supplies Git objects and verdict bytes through those boundaries.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import secrets
import shutil
import sqlite3
import stat
import subprocess
import tempfile
import time
from collections import deque
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, ExitStack, closing, contextmanager
from dataclasses import asdict, dataclass, field
from decimal import Decimal
from pathlib import Path, PureWindowsPath
from typing import Any, Literal, cast

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey

from . import wave_transport
from .a2a_egress_gateway import (
    AttemptScope,
    CallEvidence,
    GateAttestationReceipt,
    GateSnapshot,
    GatewayRefusal,
    RouteProfile,
    verify_gate_receipt,
)
from .a2a_phase0_launcher import (
    CgroupFenceReceipt,
    CgroupObservation,
    Phase0Refusal,
    SlotAllocator,
    SlotLease,
    slot_uids,
    verify_snapshot_tree,
)
from .adapters.git_control_paths import (
    _GIT_CONTROL_EXACT_FOLD,
    _GIT_CONTROL_ROOT_GLOBS_FOLD,
    _is_git_control_path,
    classify_patch_reach,
)
from .lane_lifecycle_contracts import JOB_ID_RE, job_id_for
from .remote_job_ledger import RemoteJobLedger, RemoteJobLedgerError, _fsync_directory, _mkdir_durable
from .remote_job_reconcile import RemoteJobReconcileError, _locked

# These Git commands run while a publication or slot lock is held.
_LOCAL_GIT_TIMEOUT_SECONDS = 15
_OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_TARGET_REF = re.compile(r"refs/heads/.+")
_MAX_SAFE_INT = 2**53 - 1
_REF_PREFIX = "refs/workbay/attempts/"
_LANDING_PIN_PREFIX = "refs/workbay/landing-pins/"
_DEFAULT_TREE_MODES = frozenset({"100644", "120000", "040000"})
_GRANT_TREE_MODES = _DEFAULT_TREE_MODES | {"100755"}
_SERVICE_DB_FILES = ("session.sqlite", "session.sqlite-wal", "session.sqlite-shm", "session.sqlite-journal")
_GENERATED_ROOT = ".workbay/generated/plugins/workbay-system"
_PLUGIN_POINTER = ".agents/plugins.json"
_GIT_HOOK_NAMES = frozenset(
    {
        "applypatch-msg",
        "commit-msg",
        "fsmonitor-watchman",
        "post-applypatch",
        "post-checkout",
        "post-commit",
        "post-index-change",
        "post-merge",
        "post-receive",
        "post-rewrite",
        "post-update",
        "pre-applypatch",
        "pre-auto-gc",
        "pre-commit",
        "pre-merge-commit",
        "pre-push",
        "pre-rebase",
        "pre-receive",
        "prepare-commit-msg",
        "proc-receive",
        "push-to-checkout",
        "reference-transaction",
        "sendemail-validate",
    }
)


class DispatchConflictError(Phase0Refusal):
    """The job key is already bound to different immutable inputs."""


class DispatchRefusal(Phase0Refusal):
    """The durable reservation or custody evidence does not authorize the operation."""


class LandingRefusal(Phase0Refusal):
    """The prepared candidate, gate, or grant cannot authorize landing."""


class SessionAdmissionRefusal(Phase0Refusal):
    """The session registration or storage budget cannot admit a new incarnation."""


def _matches(value: object, pattern: re.Pattern[str]) -> bool:
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _id(value: object) -> bool:
    return isinstance(value, str) and bool(value)


def _generation(value: object) -> bool:
    return type(value) is int and 1 <= value <= _MAX_SAFE_INT


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _json_object(data: bytes, *, binary64: bool = False) -> dict[str, Any]:
    def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON property")
            result[key] = value
        return result

    def invalid_number(value: str) -> None:
        raise ValueError(f"invalid JSON number {value}")

    def parse_int(token: str) -> int | float:
        number = int(token)
        return float(token) if binary64 and abs(number) > _MAX_SAFE_INT else number

    value = json.loads(
        data.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_number, parse_int=parse_int
    )
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    return value


def _number(value: int | float) -> str:
    if type(value) is int and abs(value) <= _MAX_SAFE_INT:
        return str(value)
    binary64 = float(value)
    if not math.isfinite(binary64) or binary64 != value:
        raise ValueError("JSON number is outside the binary64 domain")
    if binary64 == 0:
        return "0"
    # Python's shortest round-tripping significand, with ECMAScript's fixed
    # and scientific notation boundaries (RFC 8785 §3.2.2.3).
    sign, coefficients, exponent = Decimal(repr(binary64)).as_tuple()
    digits = "".join(map(str, coefficients)).rstrip("0")
    point = len(coefficients) + int(exponent)
    prefix = "-" if sign else ""
    if -5 <= point <= 21:
        if point <= 0:
            return prefix + "0." + "0" * -point + digits
        return prefix + digits[:point].ljust(point, "0") + ("." + digits[point:] if len(digits) > point else "")
    significand = digits[0] + ("." + digits[1:] if len(digits) > 1 else "")
    return f"{prefix}{significand}e{point - 1:+d}"


def _canonical_json(value: object) -> bytes:
    def render(item: object) -> str:
        if item is None or isinstance(item, (str, bool)):
            return json.dumps(item, ensure_ascii=False)
        if isinstance(item, (int, float)):
            return _number(item)
        if isinstance(item, (list, tuple)):
            return "[" + ",".join(map(render, item)) + "]"
        if isinstance(item, Mapping) and all(isinstance(key, str) for key in item):
            keys = sorted(item, key=lambda key: key.encode("utf-16-be"))
            return "{" + ",".join(render(key) + ":" + render(item[key]) for key in keys) + "}"
        raise ValueError("invalid RFC 8785 JSON value")

    return render(value).encode("utf-8")


def _protected_directory(path: Path) -> Path:
    path = path.absolute()
    if path.resolve() != path:
        raise Phase0Refusal("protected directory path contains an alias")
    _mkdir_durable(path)
    info = path.stat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o022:
        raise Phase0Refusal("directory is outside trusted custody")
    return path


def _artifact_directory(root: Path, prefix: str) -> Path:
    artifact = Path(tempfile.mkdtemp(prefix=prefix, dir=_protected_directory(root)))
    _fsync_directory(root)
    return artifact


class _Git:
    def __init__(self, hooks: Path) -> None:
        self.hooks = _protected_directory(hooks)
        if any(self.hooks.iterdir()):
            raise Phase0Refusal("disabled hooks directory must be empty")

    def run(self, repo: Path, *args: str, input_data: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
        env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        env.update(
            GIT_CONFIG_NOSYSTEM="1",
            GIT_CONFIG_GLOBAL=os.devnull,
            GIT_TERMINAL_PROMPT="0",
            GIT_OPTIONAL_LOCKS="0",
            LC_ALL="C",
        )
        return wave_transport._run_git(
            repo,
            "--no-replace-objects",
            "-c",
            "transfer.fsckObjects=true",
            "-c",
            "fetch.fsckObjects=true",
            "-c",
            f"core.hooksPath={self.hooks}",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.fsync=committed",
            "-c",
            "gc.auto=0",
            *args,
            env=env,
            input_data=input_data,
            timeout=_LOCAL_GIT_TIMEOUT_SECONDS,
        )

    def checked(self, repo: Path, *args: str, input_data: bytes | None = None) -> bytes:
        result = self.run(repo, *args, input_data=input_data)
        if result.returncode != 0:
            raise wave_transport._GitError("git_command_failed", os.fsdecode(result.stderr))
        return result.stdout

    def text(self, repo: Path, *args: str) -> str:
        return os.fsdecode(self.checked(repo, *args)).rstrip("\n")

    def tip(self, repo: Path, ref: str) -> str | None:
        symbolic = self.run(repo, "symbolic-ref", "--quiet", ref)
        if symbolic.returncode != 1:
            raise Phase0Refusal("ref is not a direct object reference")
        inspection = self.run(repo, "for-each-ref", "--format=%(refname)%00%(objectname)%00%(symref)", ref)
        if inspection.returncode != 0 or inspection.stderr:
            raise Phase0Refusal("ref inspection is unavailable")
        records = inspection.stdout
        for line in records.split(b"\n"):
            name, _, fields = line.partition(b"\0")
            if name == os.fsencode(ref):
                oid, _, symref = fields.partition(b"\0")
                if symref or not _matches(os.fsdecode(oid), _OID):
                    raise Phase0Refusal("ref is not a direct object reference")
                return os.fsdecode(oid)
        return None

    def is_ancestor(self, repo: Path, base: str, tip: str) -> bool:
        result = self.run(repo, "merge-base", "--is-ancestor", base, tip)
        if result.returncode not in (0, 1):
            raise wave_transport._GitError("git_ancestry_unavailable", os.fsdecode(result.stderr))
        return result.returncode == 0

    def object_format(self, repo: Path) -> str:
        fmt = self.text(repo, "rev-parse", "--show-object-format")
        if fmt not in {"sha1", "sha256"}:
            raise Phase0Refusal("unsupported Git object format")
        return fmt

    def check_graph(self, repo: Path) -> None:
        if self.checked(repo, "for-each-ref", "--format=%(refname)", "refs/replace/"):
            raise Phase0Refusal("replace_ref")
        if self.text(repo, "rev-parse", "--is-shallow-repository") != "false":
            raise Phase0Refusal("shallow_repository")
        grafts = Path(self.text(repo, "rev-parse", "--path-format=absolute", "--git-path", "info/grafts"))
        if os.path.lexists(grafts):
            raise Phase0Refusal("git_grafts")


def _oid_length(object_format: str) -> int:
    return 40 if object_format == "sha1" else 64


@dataclass(frozen=True, slots=True, init=False)
class DispatchIntent:
    job_id: str
    repo: str
    grant: str
    generation: int
    base: str
    role: str
    request_digest: str
    _request_json: bytes = field(repr=False)

    def __init__(
        self,
        job_id: str,
        repo: str,
        grant: str,
        generation: int,
        base: str,
        role: str,
        launch_inputs: Mapping[str, object],
    ) -> None:
        if (
            not _matches(job_id, JOB_ID_RE)
            or not all(map(_id, (repo, grant, role)))
            or not _generation(generation)
            or not _matches(base, _OID)
            or not isinstance(launch_inputs, Mapping)
        ):
            raise DispatchRefusal("invalid dispatch intent")
        request = dict(repo=repo, grant=grant, generation=generation, base=base, role=role, launch_inputs=launch_inputs)
        try:
            payload = _canonical_json(request)
        except (ValueError, OverflowError, RecursionError) as exc:
            raise DispatchRefusal("invalid launch inputs") from exc
        for name in ("repo", "grant", "generation", "base", "role"):
            object.__setattr__(self, name, request[name])
        object.__setattr__(self, "job_id", job_id)
        object.__setattr__(self, "_request_json", payload)
        object.__setattr__(self, "request_digest", _sha256(payload))

    @classmethod
    def for_attempt(cls, task_ref: str, lane_id: str, pass_id: str, attempt: int, **request: Any) -> DispatchIntent:
        return cls(job_id_for(task_ref, lane_id, pass_id, attempt), **request)

    @property
    def launch_inputs(self) -> dict[str, Any]:
        return cast(dict[str, Any], self.request["launch_inputs"])

    @property
    def request(self) -> dict[str, Any]:
        return _json_object(self._request_json, binary64=True)


@dataclass(frozen=True, slots=True)
class AttemptReservation:
    job_id: str
    request_digest: str
    execution_handle: str
    a2a_task_id: str | None
    consumed: bool


def _reservation(job_id: str, record: dict) -> AttemptReservation:
    return AttemptReservation(
        job_id, record["request_digest"], record["execution_handle"], record["a2a_task_id"], record["consumed"]
    )


def _lease_record(lease: SlotLease) -> dict[str, Any]:
    return {**asdict(lease), "cgroup_identity": list(lease.cgroup_identity)}


def _fence_record(fence: CgroupFenceReceipt) -> dict[str, Any]:
    """Preserve the issued receipt in the shape loaded from JSON."""
    return json.loads(json.dumps(asdict(fence)))


class A2AAttemptLedger:
    """A2A extensions of the atomic remote-job store, under its transport namespace.

    Each job has one authoritative record for intent, reservation, fence,
    quarantine and landing. The legacy SSH reconciler uses its own transport
    namespace. Configure one publication lock for all actors that can change
    the grants, holds, workspace custody or canonical refs for these jobs.
    """

    def __init__(self, state_dir: Path, *, publication_lock: Path | None = None) -> None:
        self.state_dir = _protected_directory(state_dir)
        self._store = RemoteJobLedger(_protected_directory(self.state_dir / "a2a"))
        self._publication_lock = (publication_lock or self.state_dir / "publication.lock").absolute()
        self._git = _Git(self.state_dir / "disabled-git-hooks")

    def publication(self, *, timeout_seconds: float | None = None) -> AbstractContextManager[None]:
        """Serialize final authorization with grant, hold and custody changes."""
        return _locked(self._publication_lock, timeout_seconds=timeout_seconds)

    def read(self, job_id: str) -> dict[str, Any]:
        return self._store.read_job(job_id)

    def _read_if_present(self, job_id: str) -> dict[str, Any] | None:
        try:
            return self.read(job_id)
        except RemoteJobLedgerError as exc:
            if exc.reason == "job_not_found":
                return None
            raise

    @contextmanager
    def _change(self, job_id: str) -> Iterator[dict[str, Any]]:
        self._store._validate_job_id(job_id)
        path = self._store._job_path(job_id)
        with self._store._locked(self._store.ledger_dir / ".ledger.lock", deadline=time.monotonic() + 10):
            try:
                record = self._store._read_json(path)
            except FileNotFoundError:
                record = {}
            before = self._store._copy_record(record)
            yield record
            if record != before:
                self._store._write_json_atomic(path, record)

    def _reserve(self, intent: DispatchIntent) -> None:
        with self._change(intent.job_id) as record:
            if record:
                if record["request_digest"] != intent.request_digest:
                    raise DispatchConflictError("job_id is bound to a different request_digest")
                return
            material = f"workbay.a2a.execution.v1:{intent.job_id}:{intent.request_digest}".encode("ascii")
            record.update(
                request_json=intent._request_json.decode("utf-8"),
                request_digest=intent.request_digest,
                execution_handle=_sha256(material),
                a2a_task_id=None,
                sent=False,
                consumed=False,
            )

    def _intent(self, job_id: str, *, record: dict[str, Any] | None = None) -> DispatchIntent:
        if record is None:
            record = self.read(job_id)
        request_json = record["request_json"].encode("utf-8")
        intent = DispatchIntent(job_id, **_json_object(request_json, binary64=True))
        if intent._request_json != request_json or intent.request_digest != record["request_digest"]:
            raise DispatchRefusal("durable dispatch digest mismatch")
        return intent


@dataclass(frozen=True, slots=True)
class AttemptExport:
    repo: str
    job_id: str
    grant: str
    generation: int
    base: str
    result_commit: str
    request_digest: str
    signature: str = field(repr=False)

    @property
    def ref(self) -> str:
        return _REF_PREFIX + self.job_id

    def _signed_bytes(self) -> bytes:
        fields = asdict(self)
        del fields["signature"]
        return b"workbay.a2a.attempt-export.v1\n" + _canonical_json({**fields, "ref": self.ref})

    @classmethod
    def _issue(cls, intent: DispatchIntent, commit: str, key: Ed25519PrivateKey) -> AttemptExport:
        fields = (
            intent.repo,
            intent.job_id,
            intent.grant,
            intent.generation,
            intent.base,
            commit,
            intent.request_digest,
        )
        unsigned = cls(*fields, "")
        return cls(*fields, key.sign(unsigned._signed_bytes()).hex())

    def _verify(self, intent: DispatchIntent, public_key: Ed25519PublicKey) -> None:
        if (
            (self.repo, self.job_id, self.grant, self.generation, self.base, self.request_digest)
            != (intent.repo, intent.job_id, intent.grant, intent.generation, intent.base, intent.request_digest)
            or not _generation(self.generation)
            or not _matches(self.result_commit, _OID)
            or len(self.result_commit) != len(self.base)
        ):
            raise Phase0Refusal("attempt_binding_mismatch")
        try:
            public_key.verify(bytes.fromhex(self.signature), self._signed_bytes())
        except (InvalidSignature, TypeError, ValueError):
            raise Phase0Refusal("invalid_attempt_signature") from None


def _allowed_paths(paths: Collection[str]) -> tuple[str, ...]:
    if isinstance(paths, (str, bytes)) or any(
        not isinstance(path, str)
        or "\\" in path
        or "\x00" in path
        or any(part in {"", ".", ".."} for part in path.split("/"))
        for path in paths
    ):
        raise Phase0Refusal("invalid allowed_paths")
    return tuple(sorted(set(paths)))


def _allowed_modes(policy: Mapping[str, Collection[str]] | None) -> dict[str, list[str]]:
    if policy is not None and not isinstance(policy, Mapping):
        raise Phase0Refusal("invalid allowed_modes")
    allowed = {"*": sorted(_DEFAULT_TREE_MODES)}
    for path, modes in (policy or {}).items():
        if path != "*":
            _allowed_paths((path,))
        if (
            not isinstance(modes, Collection)
            or isinstance(modes, (str, bytes))
            or any(not isinstance(mode, str) or mode not in _GRANT_TREE_MODES for mode in modes)
        ):
            raise Phase0Refusal("invalid allowed_modes")
        allowed[path] = sorted(set(modes))
    return allowed


@dataclass(frozen=True, slots=True)
class LandingAuthorization:
    """Current authority from the trusted grant and hold owner.

    Mode rules use exact repository paths and an optional "*" default.
    """

    repo: str
    grant: str
    generation: int
    base: str
    target_ref: str
    allowed_paths: tuple[str, ...]
    review_job_id: str
    review_grant: str
    active: bool = True
    holds: tuple[str, ...] = ()
    allowed_modes: Mapping[str, Collection[str]] | None = None

    def permits(self, intent: DispatchIntent) -> bool:
        return (
            self.active is True
            and _generation(self.generation)
            and not self.holds
            and (self.repo, self.grant, self.generation, self.base)
            == (intent.repo, intent.grant, intent.generation, intent.base)
        )


@dataclass(frozen=True, slots=True)
class QuarantineVerdict:
    accepted: bool
    reason: str
    proof_retained: bool
    proof_path: Path
    base: str
    result_commit: str
    result_tree: str | None
    review_tree: str | None


@dataclass(frozen=True, slots=True)
class AttemptReconciliation:
    state: Literal["held", "recovered", "fresh_attempt"]
    reason: str
    reservation: AttemptReservation
    a2a_observed: bool
    verdict: QuarantineVerdict | None = None


@dataclass(frozen=True, slots=True)
class LauncherCaptureObservation:
    """Completed launcher inspection of recoverable commits and results on the fenced mount."""

    workspace_mount_id: int
    recoverable_commits: int
    recoverable_results: int


class LauncherAdmissionCoordinator:
    """The adapter receives reservations and starts children through the launcher."""

    def __init__(self, ledger: A2AAttemptLedger) -> None:
        self.ledger = ledger

    def dispatch(
        self,
        intent: DispatchIntent,
        send: Callable[[DispatchIntent, AttemptReservation], None],
    ) -> AttemptReservation:
        # The delivery lock is separate from the ledger lock used by the
        # receiving adapter to bind and consume the reservation.
        with _locked(self.ledger.state_dir / "deliveries" / f"{intent.job_id}.lock"):
            self.ledger._reserve(intent)
            record = self.ledger.read(intent.job_id)
            reservation = _reservation(intent.job_id, record)
            # Legacy records cannot distinguish a pre-send crash from uncertain delivery.
            if record.get("sent") is not False or reservation.consumed or "fence" in record:
                return reservation
            try:
                send(intent, reservation)
            except Exception:
                # An observed transport error leaves delivery uncertain. If the
                # process dies before recording it, consumption still deduplicates.
                self._record_sent(intent.job_id)
                raise
            return self._record_sent(intent.job_id)

    def _record_sent(self, job_id: str) -> AttemptReservation:
        with self.ledger._change(job_id) as record:
            record["sent"] = True
        return _reservation(job_id, record)

    def start_reserved(
        self,
        reservation: AttemptReservation,
        *,
        a2a_task_id: str,
        allocator: SlotAllocator,
        lease: SlotLease,
        start_child: Callable[[], object],
    ) -> AttemptReservation:
        job_id = reservation.job_id
        if not _id(a2a_task_id) or lease.attempt_id != job_id:
            raise DispatchRefusal("invalid reservation task or lease binding")
        existing = self.ledger.read(job_id)
        self._check_reservation(reservation, existing)
        if existing["consumed"]:
            return _reservation(job_id, existing)

        def consume_and_start() -> AttemptReservation:
            with self.ledger._change(job_id) as record:
                self._check_reservation(reservation, record)
                if record["consumed"]:
                    return _reservation(job_id, record)
                if "fence" in record:
                    raise DispatchRefusal("reservation is fenced")
                record.update(a2a_task_id=a2a_task_id, lease=_lease_record(lease), sent=True, consumed=True)
            start_child()
            return _reservation(job_id, record)

        return allocator.start(lease, consume_and_start)

    @staticmethod
    def _check_reservation(reservation: AttemptReservation, record: dict) -> None:
        if (reservation.execution_handle, reservation.request_digest) != (
            record.get("execution_handle"),
            record.get("request_digest"),
        ):
            raise DispatchConflictError("reservation identity mismatch")

    def _save_fence(
        self,
        job_id: str,
        fence: CgroupFenceReceipt,
        repository: dict[str, object],
        export: AttemptExport | None = None,
    ) -> None:
        lease = _lease_record(fence.lease)
        receipt = _fence_record(fence)
        with self.ledger._change(job_id) as record:
            if not record or fence.lease.attempt_id != job_id or record.get("lease", lease) != lease:
                raise DispatchRefusal("fence is outside the reserved attempt")
            if record.setdefault("fence", receipt) != receipt:
                raise DispatchRefusal("attempt fence is immutable")
            if record.setdefault("export_repository", repository) != repository:
                raise DispatchRefusal("attempt export repository is immutable")
            if export is not None:
                if "capture_absence" in record:
                    raise DispatchRefusal("attempt export has closed with verified absence")
                binding = asdict(export)
                existing = record.get("export", record.get("export_intent"))
                if existing is not None and existing != binding:
                    raise DispatchConflictError("attempt export is immutable")
                if "export" not in record:
                    record["export_intent"] = binding

    def _publish_export(self, export_repo: Path, export: AttemptExport, current: str | None) -> None:
        if current is None:
            self.ledger._git.checked(
                export_repo,
                "update-ref",
                "--no-deref",
                export.ref,
                export.result_commit,
                "0" * len(export.result_commit),
            )
        elif current != export.result_commit:
            raise DispatchConflictError("attempt ref already binds a different commit")
        with self.ledger._change(export.job_id) as record:
            record["export"] = asdict(export)
            record.pop("export_intent", None)
            record.pop("absence_proven", None)

    def record_fence(
        self,
        job_id: str,
        *,
        allocator: SlotAllocator,
        fence: CgroupFenceReceipt,
        export_repo: Path,
    ) -> None:
        with self.ledger.publication():
            repository = _export_repository(self.ledger._git, export_repo)
            allocator.export(fence.lease, fence, lambda: self._save_fence(job_id, fence, repository))

    def record_capture_absence(
        self,
        job_id: str,
        *,
        allocator: SlotAllocator,
        fence: CgroupFenceReceipt,
        export_repo: Path,
        inspect_fenced_checkout: Callable[[CgroupFenceReceipt], LauncherCaptureObservation | None],
    ) -> None:
        """Persist a trusted launcher's completed inspection under the current fence.

        The launcher inspects the checkout for recoverable commits and results.
        An incomplete inspection must return None or raise.
        """
        git = self.ledger._git

        def capture() -> None:
            repository = _export_repository(git, export_repo)
            self._save_fence(job_id, fence, repository)
            record = self.ledger.read(job_id)
            if "capture_absence" in record:
                return
            if (
                "export" in record
                or "export_intent" in record
                or git.tip(export_repo, _REF_PREFIX + job_id) is not None
            ):
                raise DispatchRefusal("attempt export already exists")
            inspection = inspect_fenced_checkout(fence)
            if (
                not isinstance(inspection, LauncherCaptureObservation)
                or type(inspection.workspace_mount_id) is not int
                or inspection.workspace_mount_id != fence.workspace.mount_id
                or type(inspection.recoverable_commits) is not int
                or type(inspection.recoverable_results) is not int
                or inspection.recoverable_commits != 0
                or inspection.recoverable_results != 0
            ):
                raise DispatchRefusal("launcher capture did not prove absence")
            with self.ledger._change(job_id) as latest:
                latest["capture_absence"] = asdict(inspection)

        with self.ledger.publication():
            allocator.export(fence.lease, fence, capture)

    def export_attempt(
        self,
        job_id: str,
        *,
        allocator: SlotAllocator,
        fence: CgroupFenceReceipt,
        export_repo: Path,
        result_commit: str,
        signing_key: Ed25519PrivateKey,
    ) -> AttemptExport:
        intent = self.ledger._intent(job_id)
        git = self.ledger._git

        def publish() -> AttemptExport:
            repository = _export_repository(git, export_repo)
            if (
                intent.role != "writer"
                or not _matches(result_commit, _OID)
                or len(result_commit) != len(intent.base)
                or git.text(export_repo, "cat-file", "-t", result_commit) != "commit"
            ):
                raise DispatchRefusal("invalid result commit")
            export = AttemptExport._issue(intent, result_commit, signing_key)
            # Journal the signed candidate first so restart can finish either
            # side of ref publication. Publish the final binding after Git CAS.
            self._save_fence(job_id, fence, repository, export)
            self._publish_export(export_repo, export, git.tip(export_repo, export.ref))
            return export

        with self.ledger.publication():
            return allocator.export(fence.lease, fence, publish)

    def reconcile_lost_reply(
        self,
        job_id: str,
        *,
        export_repo: Path,
        quarantine_root: Path,
        export_key: Ed25519PublicKey,
        trusted_worktree: Path,
        authorization: Callable[[], LandingAuthorization | None],
        get_task: Callable[[str], object] | None = None,
    ) -> AttemptReconciliation:
        record = self.ledger.read(job_id)
        reservation = _reservation(job_id, record)
        a2a_observed = False
        if get_task is not None and reservation.a2a_task_id is not None:
            try:
                get_task(reservation.a2a_task_id)
                a2a_observed = True
            except Exception:
                # A transport error conveys no custody or completion evidence.
                a2a_observed = False

        def outcome(
            state: Literal["held", "recovered", "fresh_attempt"],
            reason: str,
            verdict: QuarantineVerdict | None = None,
        ) -> AttemptReconciliation:
            with self.ledger._change(job_id) as latest:
                if state == "fresh_attempt":
                    latest["absence_proven"] = latest["export_repository"]
                elif "capture_absence" not in latest:
                    latest.pop("absence_proven", None)
                latest["reconciliation"] = {
                    "state": state,
                    "reason": reason,
                    "proof_path": str(verdict.proof_path) if verdict is not None else None,
                }
            return AttemptReconciliation(state, reason, reservation, a2a_observed, verdict)

        with self.ledger.publication():
            record = self.ledger.read(job_id)
            reservation = _reservation(job_id, record)
            if "fence" not in record:
                if record.get("sent") is False and not reservation.consumed:
                    return outcome("held", "dispatch_retry_required")
                return outcome("held", "fence_unverified")
            intent = self.ledger._intent(job_id)
            grant = authorization()
            if grant is None or not grant.permits(intent):
                return outcome("held", "grant_or_hold_refused")
            try:
                paths = _allowed_paths(grant.allowed_paths)
                modes = _allowed_modes(grant.allowed_modes)
            except Phase0Refusal as exc:
                return outcome("held", str(exc))
            policy = {"allowed_paths": list(paths), "allowed_modes": modes}
            if "quarantine" in record and "allowed_modes" in record:
                if any(record.get(key) != value for key, value in policy.items()):
                    return outcome("held", "quarantine_grant_changed")
                return outcome("recovered", "verified", _verdict_from_record(record["quarantine"]))
            git = self.ledger._git
            try:
                repository = _export_repository(git, export_repo)
                if record["export_repository"] != repository:
                    return outcome("held", "export_repository_mismatch")
            except (OSError, Phase0Refusal, wave_transport._GitError):
                return outcome("held", "export_repository_unverified")
            try:
                tip = git.tip(export_repo, _REF_PREFIX + job_id)
            except (Phase0Refusal, wave_transport._GitError):
                return outcome("held", "attempt_ref_unverified")
            binding = record.get("export", record.get("export_intent"))
            if binding is None:
                if tip is not None:
                    return outcome("held", "unbound_attempt_ref")
                if "capture_absence" not in record:
                    return outcome("held", "pending_export")
                return outcome("fresh_attempt", "launcher_capture_absence_verified")

            try:
                export = AttemptExport(**binding)
            except TypeError:
                return outcome("held", "attempt_export_binding_unverified")
            if tip is None or "export_intent" in record:
                try:
                    _verify_export_fence(job_id, record)
                    export._verify(intent, export_key)
                    if git.text(export_repo, "cat-file", "-t", export.result_commit) != "commit":
                        raise DispatchRefusal("invalid result commit")
                    self._publish_export(export_repo, export, tip)
                except Phase0Refusal as exc:
                    return outcome("held", str(exc))
                except (OSError, wave_transport._GitError):
                    return outcome("held", "attempt_ref_publication_unverified")
            verdict = verify_quarantined_attempt(
                intent,
                export,
                export_repo=export_repo,
                quarantine_root=quarantine_root,
                export_key=export_key,
                allowed_paths=paths,
                trusted_worktree=trusted_worktree,
                allowed_modes=modes,
            )
            if verdict.accepted:
                with self.ledger._change(job_id) as latest:
                    latest["quarantine"] = {**asdict(verdict), "proof_path": os.fspath(verdict.proof_path)}
                    latest.update(policy)
                return outcome("recovered", "verified", verdict)
            return outcome("held", verdict.reason, verdict)


def _verify_export_fence(job_id: str, record: dict[str, Any]) -> None:
    try:
        fence = record["fence"]
        lease, cgroup, mount = fence["lease"], fence["cgroup"], fence["workspace"]
        if (
            lease["attempt_id"] == job_id
            and record.get("lease", lease) == lease
            and cgroup["identity"] == lease["cgroup_identity"]
            and mount["mount_id"] == lease["workspace_mount_id"]
            and mount["read_only"] is True
            and mount["writable_views_removed"] is True
            and "capture_absence" not in record
        ):
            CgroupObservation(tuple(cgroup["identity"]), cgroup["events"]).require_empty()
            return
    except (KeyError, TypeError, AttributeError, Phase0Refusal) as exc:
        raise DispatchRefusal("export_fence_unverified") from exc
    raise DispatchRefusal("export_fence_unverified")


def _export_repository(git: _Git, path: Path) -> dict[str, object]:
    if path.resolve(strict=True) != path.absolute() or git.text(path, "rev-parse", "--is-bare-repository") != "true":
        raise Phase0Refusal("untrusted_export_repository")
    git.check_graph(path)
    return _repository_identity(git, path)


def _verdict_from_record(record: dict[str, Any]) -> QuarantineVerdict:
    proof = Path(record["proof_path"])
    return QuarantineVerdict(**{**record, "proof_path": proof, "proof_retained": proof.is_file()})


def _attempt_is_held(record: dict[str, Any]) -> bool:
    return bool(
        record.get("held")
        or record.get("holds")
        or record.get("state") == "held"
        or record.get("reconciliation", {}).get("state") == "held"
        or record.get("landing", {}).get("outcome", {}).get("state") == "held"
    )


def _tree(git: _Git, repo: Path, oid: str) -> dict[str, tuple[str, str, str]]:
    entries = git.checked(repo, "ls-tree", "-r", "-t", "-z", "--full-tree", oid)
    tree = {}
    parents = set()
    for entry in entries.split(b"\0")[:-1]:
        meta, path = entry.split(b"\t", 1)
        mode, kind, object_id = meta.decode("ascii").split(" ")
        name = os.fsdecode(path)
        tree[name] = (mode, kind, object_id)
        parents.add(name.rpartition("/")[0])
    return {name: entry for name, entry in tree.items() if name not in parents}


def _verify_symlinks(links: dict[str, str]) -> None:
    for name, target in links.items():
        parts = name.split("/")[:-1]
        pending = deque(target.split("/"))
        expansions = 0
        while pending:
            part = pending.popleft()
            if part == "..":
                if not parts:
                    raise Phase0Refusal("escaping_symlink")
                parts.pop()
            elif part and part != ".":
                parts.append(part)
                destination = links.get("/".join(parts))
                if destination is not None:
                    expansions += 1
                    if expansions > 40:
                        raise Phase0Refusal("symlink_cycle")
                    parts.pop()
                    pending.extendleft(reversed(destination.split("/")))
            if any(part.casefold() == ".git" for part in parts):
                raise Phase0Refusal("symlink_into_git_metadata")


def _check_hook_reach(git: _Git, worktree: Path, base: str, changed: Mapping[str, bool]) -> None:
    if not changed:
        return
    root = worktree.resolve(strict=True)
    if git.text(root, "rev-parse", "--show-toplevel") != str(root) or git.text(root, "rev-parse", "HEAD") != base:
        raise Phase0Refusal("trusted_hook_worktree_unverified")
    # Only path and mode headers are needed for reach classification. Quote
    # the raw Git path bytes so a filename cannot inject its own patch header.
    headers = []
    for path, symlink in changed.items():
        quoted = "".join(
            chr(byte) if 33 <= byte <= 126 and byte not in b'"\\' else f"\\{byte:03o}" for byte in os.fsencode(path)
        )
        headers.append(f'diff --git "a/{quoted}" "b/{quoted}"')
        if symlink:
            headers.append("index 0..0 120000")
    if classify_patch_reach("\n".join(headers), root).quarantined:
        raise Phase0Refusal("git_control_path")


def _check_tree(
    git: _Git,
    repo: Path,
    base: str,
    result_tree: str,
    allowed_paths: tuple[str, ...],
    allowed_modes: Mapping[str, Collection[str]],
    trusted_worktree: Path,
) -> None:
    before = _tree(git, repo, base)
    after = _tree(git, repo, result_tree)
    links = {}
    for path, (mode, kind, oid) in after.items():
        if mode == "040000" and kind == "tree":
            continue
        if mode == "160000" or kind != "blob":
            raise Phase0Refusal("gitlink_or_non_blob")
        if mode == "120000":
            target = os.fsdecode(git.checked(repo, "cat-file", "blob", oid))
            if (
                not target
                or "\x00" in target
                or "\\" in target
                or target.startswith("/")
                or PureWindowsPath(target).drive
            ):
                raise Phase0Refusal("escaping_symlink")
            links[path] = target
        elif mode not in {"100644", "100755"}:
            raise Phase0Refusal("unrecognized_mode")
    _verify_symlinks(links)
    changed = {}
    for path in sorted(before.keys() | after.keys()):
        previous, current = before.get(path), after.get(path)
        if previous == current:
            continue
        if _is_git_control_path(path) or (current is not None and _is_hook_or_control_alias(path, current[0])):
            raise Phase0Refusal("git_control_path")
        if not any(path == root or path.startswith(root + "/") for root in allowed_paths):
            raise Phase0Refusal("outside_allowed_paths")
        changed[path] = path in links or (previous is not None and previous[0] == "120000")
    _check_hook_reach(git, trusted_worktree, base, changed)
    for path in changed.keys() & after.keys():
        if after[path][0] not in allowed_modes.get(path, allowed_modes["*"]):
            raise Phase0Refusal("mode_outside_grant")


def _is_hook_or_control_alias(path: str, mode: str) -> bool:
    folded = path.casefold()
    if mode == "120000" and any(
        name.startswith(folded + "/") for name in _GIT_CONTROL_EXACT_FOLD | set(_GIT_CONTROL_ROOT_GLOBS_FOLD)
    ):
        return True
    if mode not in {"100755", "120000"}:
        return False
    parents, _, name = folded.rpartition("/")
    return name in _GIT_HOOK_NAMES or any(
        part.lstrip(".").replace("-", "").replace("_", "") in {"hooks", "githooks"} for part in parents.split("/")
    )


def verify_quarantined_attempt(
    intent: DispatchIntent,
    export: AttemptExport,
    *,
    export_repo: Path,
    quarantine_root: Path,
    export_key: Ed25519PublicKey,
    allowed_paths: Collection[str],
    trusted_worktree: Path,
    allowed_modes: Mapping[str, Collection[str]] | None = None,
) -> QuarantineVerdict:
    """Import the attempt privately and check hook reach in the trusted base checkout."""
    proof = _artifact_directory(quarantine_root, f"{intent.job_id}-")
    git = _Git(proof / "disabled-git-hooks")
    quarantine = proof / "quarantine.git"
    accepted = False
    tree = None
    observed_reason = "verified"
    detail = None
    try:
        if intent.role != "writer":
            raise Phase0Refusal("attempt_role_cannot_publish")
        export._verify(intent, export_key)
        allowed = _allowed_paths(allowed_paths)
        modes = _allowed_modes(allowed_modes)
        _export_repository(git, export_repo)
        source = export_repo.absolute()
        fmt = git.object_format(source)
        if len(intent.base) != _oid_length(fmt):
            raise Phase0Refusal("object_format_mismatch")
        if git.tip(source, export.ref) != export.result_commit:
            raise Phase0Refusal("attempt_ref_mismatch")
        git.checked(proof, "init", "--bare", "--template=", f"--object-format={fmt}", os.fspath(quarantine))
        git.checked(
            quarantine,
            "fetch",
            "--no-tags",
            "--no-write-fetch-head",
            "--no-auto-maintenance",
            "--",
            os.fspath(source),
            f"{export.ref}:{export.ref}",
            intent.base,
        )
        git.check_graph(quarantine)
        if git.tip(quarantine, export.ref) != export.result_commit:
            raise Phase0Refusal("attempt_ref_mismatch")
        if git.text(quarantine, "cat-file", "-t", export.result_commit) != "commit":
            raise Phase0Refusal("non_commit")
        base_type = git.run(quarantine, "cat-file", "-t", intent.base)
        if base_type.returncode or base_type.stdout != b"commit\n":
            raise Phase0Refusal("base_missing_or_not_commit")
        if not git.is_ancestor(quarantine, intent.base, export.result_commit):
            raise Phase0Refusal("base_not_ancestor")
        tree = git.text(quarantine, "rev-parse", f"{export.result_commit}^{{tree}}")
        if len(tree) != _oid_length(fmt) or git.text(quarantine, "cat-file", "-t", tree) != "tree":
            raise Phase0Refusal("invalid_result_tree")
        _check_tree(git, quarantine, intent.base, tree, allowed, modes, trusted_worktree)
        accepted = True
    except Phase0Refusal as exc:
        observed_reason = str(exc)
    except wave_transport._GitError as exc:
        observed_reason, detail = exc.reason, exc.stderr[:8192]
    except (OSError, ValueError) as exc:
        observed_reason, detail = "quarantine_unavailable", type(exc).__name__

    proof_path = proof / "verdict.json"
    verdict = QuarantineVerdict(
        accepted, observed_reason, True, proof_path, intent.base, export.result_commit, tree, tree if accepted else None
    )
    body = {**asdict(verdict), "proof_path": os.fspath(proof_path), "export": asdict(export), "detail": detail}
    RemoteJobLedger(proof)._write_json_atomic(proof_path, body)
    return verdict


def prune_expired_quarantine_proofs(
    ledger: A2AAttemptLedger,
    quarantine_root: Path,
    *,
    retention_window: float,
    max_proofs: int = 32,
    now: float | None = None,
) -> tuple[Path, ...]:
    """Remove at most max_proofs expired proof directories on a scheduler tick."""
    now = time.time() if now is None else now
    if (
        not math.isfinite(now)
        or not math.isfinite(retention_window)
        or retention_window <= 0
        or type(max_proofs) is not int
        or max_proofs <= 0
    ):
        raise ValueError("quarantine retention requires a positive window and batch size")
    removed = []
    with ledger.publication():
        if not os.path.lexists(quarantine_root):
            return ()
        root = _protected_directory(quarantine_root)
        with os.scandir(root) as entries:
            for entry in entries:
                job_id, _, suffix = entry.name.partition("-")
                if not _matches(job_id, JOB_ID_RE) or re.fullmatch(r"[a-z0-9_]+", suffix) is None:
                    continue
                info = entry.stat(follow_symlinks=False)
                if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                    continue
                if now - info.st_mtime < retention_window:
                    continue
                path = root / entry.name
                record = ledger._read_if_present(job_id) or {}
                current = record.get("quarantine", {}).get("proof_path") == str(path / "verdict.json")
                settled = record.get("landing", {}).get("outcome", {}).get("state") == "settled"
                if _attempt_is_held(record) or (current and not settled):
                    continue
                shutil.rmtree(path)
                _fsync_directory(root)
                removed.append(path)
                if len(removed) == max_proofs:
                    break
    return tuple(removed)


@dataclass(frozen=True, slots=True)
class QuarantineToLandingCasReceipt:
    """The exact Phase 0 quarantine-to-landing v1 wire fields."""

    repo: str
    job_id: str
    grant: str
    generation: int
    base: str
    result_commit: str
    result_tree: str
    review_tree: str
    target_ref: str
    expected_old: str
    new_commit: str
    gate_receipt_sha256: str
    schema_version: int = 1

    def __post_init__(self) -> None:
        if (
            type(self.schema_version) is not int
            or self.schema_version != 1
            or not _id(self.repo)
            or not _id(self.grant)
            or not _matches(self.job_id, JOB_ID_RE)
            or not _generation(self.generation)
            or not _matches(self.target_ref, _TARGET_REF)
            or not _matches(self.gate_receipt_sha256, _SHA256)
            or any(
                not _matches(getattr(self, name), _OID)
                for name in (
                    "base",
                    "result_commit",
                    "result_tree",
                    "review_tree",
                    "expected_old",
                    "new_commit",
                )
            )
        ):
            raise LandingRefusal("invalid landing receipt schema")

    def to_json(self) -> bytes:
        return _canonical_json(asdict(self))

    @classmethod
    def from_json(cls, data: bytes) -> QuarantineToLandingCasReceipt:
        try:
            payload = _json_object(data)
            if set(payload) != set(cls.__dataclass_fields__):
                raise ValueError("invalid landing receipt fields")
            return cls(**payload)
        except (ValueError, UnicodeError, RecursionError) as exc:
            raise LandingRefusal("invalid landing receipt schema") from exc


@dataclass(frozen=True, slots=True)
class LandingGateEvidence:
    """Exact gateway artifacts and the trusted admission that produced them."""

    receipt_bytes: bytes
    current_scope: AttemptScope
    snapshot: GateSnapshot
    profile: RouteProfile
    calls: tuple[CallEvidence, ...]
    verdict_bytes: bytes
    review_grant: str


@dataclass(frozen=True, slots=True)
class LandingOutcome:
    state: Literal["settled", "retry", "held", "pending"]
    reason: str
    observed_tip: str | None = None


def _directory_identity(path: Path) -> list[int]:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise Phase0Refusal("directory identity unavailable")
    return [info.st_dev, info.st_ino]


def _repository_identity(git: _Git, repo: Path) -> dict[str, object]:
    common = Path(git.text(repo, "rev-parse", "--path-format=absolute", "--git-common-dir")).resolve(strict=True)
    return {"path": os.fspath(common), "identity": _directory_identity(common)}


def _verify_gate(
    receipt: QuarantineToLandingCasReceipt,
    grant: LandingAuthorization,
    gate: LandingGateEvidence,
    public_keys: Mapping[str, Ed25519PublicKey],
    *,
    ledger: A2AAttemptLedger | None = None,
) -> None:
    if _sha256(gate.receipt_bytes) != receipt.gate_receipt_sha256:
        raise LandingRefusal("gate receipt digest mismatch")
    try:
        signed = GateAttestationReceipt.from_json(gate.receipt_bytes)
        verify_gate_receipt(
            signed,
            public_keys=public_keys,
            current_scope=gate.current_scope,
            snapshot=gate.snapshot,
            profile=gate.profile,
            evidence=gate.calls,
            verdict=gate.verdict_bytes,
        )
        verdict = _json_object(gate.verdict_bytes)
    except (GatewayRefusal, ValueError, TypeError) as exc:
        raise LandingRefusal("gate receipt verification failed") from exc
    if (
        not _matches(grant.review_job_id, JOB_ID_RE)
        or not _id(grant.review_grant)
        or (signed.repo, signed.job_id, signed.generation, signed.role, gate.review_grant)
        != (receipt.repo, grant.review_job_id, receipt.generation, "astra-reviewer", grant.review_grant)
        or verdict["verdict"] not in {"pass", "pass_with_findings"}
        or not receipt.expected_old == verdict["base"] == receipt.base
        or receipt.review_tree != verdict["review_tree"]
    ):
        raise LandingRefusal("passing verdict or review grant does not bind this candidate")
    if ledger is not None:
        try:
            record = ledger._read_if_present(grant.review_job_id)
            if record is None:
                # Legacy reviews predate coordinator-side review reservations.
                return
            review = ledger._intent(grant.review_job_id, record=record)
        except (KeyError, AttributeError, OSError, TypeError, ValueError, RemoteJobLedgerError) as exc:
            raise LandingRefusal("review admission is unverified") from exc
        if (review.repo, review.grant, review.generation, review.base, review.role) != (
            receipt.repo,
            grant.review_grant,
            receipt.generation,
            receipt.base,
            "astra-reviewer",
        ):
            raise LandingRefusal("review grant does not match the admitted review job")


def _verify_candidate(
    ledger: A2AAttemptLedger,
    repo: Path,
    receipt: QuarantineToLandingCasReceipt,
    record: dict[str, Any],
    grant: LandingAuthorization,
) -> None:
    git = ledger._git
    intent = ledger._intent(receipt.job_id)
    if not grant.permits(intent) or (
        receipt.repo,
        receipt.grant,
        receipt.generation,
        receipt.base,
        receipt.target_ref,
    ) != (
        grant.repo,
        grant.grant,
        grant.generation,
        grant.base,
        grant.target_ref,
    ):
        raise LandingRefusal("current grant, generation or hold refused landing")
    proof = record.get("quarantine")
    if (
        not proof
        or record.get("allowed_paths") != list(_allowed_paths(grant.allowed_paths))
        or record.get("allowed_modes") != _allowed_modes(grant.allowed_modes)
    ):
        raise LandingRefusal("candidate requires quarantine under the current grant")
    if not proof["accepted"] or (
        proof["base"],
        proof["result_commit"],
        proof["result_tree"],
        proof["review_tree"],
    ) != (receipt.base, receipt.result_commit, receipt.result_tree, receipt.review_tree):
        raise LandingRefusal("quarantine receipt binding mismatch")
    if receipt.expected_old != receipt.base or receipt.review_tree != receipt.result_tree:
        raise LandingRefusal("landing base or integration tree mismatch")
    git.check_graph(repo)
    width = _oid_length(git.object_format(repo))
    if any(
        len(oid) != width
        for oid in (
            receipt.base,
            receipt.expected_old,
            receipt.result_commit,
            receipt.result_tree,
            receipt.review_tree,
            receipt.new_commit,
        )
    ):
        raise LandingRefusal("landing OID does not match the repository object format")
    if git.run(repo, "check-ref-format", receipt.target_ref).returncode:
        raise LandingRefusal("invalid landing target ref")
    if git.text(repo, "cat-file", "-t", receipt.new_commit) != "commit":
        raise LandingRefusal("prepared candidate is not a commit")
    # The Phase 0 candidate is a single-writer integration commit. Keeping a
    # single target parent prevents unreviewed attempt history from landing.
    if git.text(repo, "rev-list", "--parents", "-n", "1", receipt.new_commit).split() != [
        receipt.new_commit,
        receipt.base,
    ]:
        raise LandingRefusal("prepared candidate does not directly extend the reviewed base")
    if git.text(repo, "rev-parse", f"{receipt.new_commit}^{{tree}}") != receipt.review_tree:
        raise LandingRefusal("prepared candidate tree differs from the reviewed tree")


def _pin_landing_candidate(
    git: _Git, repo: Path, receipt: QuarantineToLandingCasReceipt, *, replace_orphan: bool
) -> str:
    pin = f"{_LANDING_PIN_PREFIX}{receipt.job_id}/{receipt.generation}"
    current = git.tip(repo, pin)
    if current is None or (replace_orphan and current != receipt.new_commit):
        git.checked(repo, "update-ref", "--no-deref", pin, receipt.new_commit, current or "0" * len(receipt.new_commit))
    if git.tip(repo, pin) != receipt.new_commit or git.text(repo, "cat-file", "-t", pin) != "commit":
        raise LandingRefusal("landing pin does not reach the prepared commit")
    return pin


def _reconcile_landing(
    ledger: A2AAttemptLedger,
    repo: Path,
    job_id: str,
    prepared: dict[str, Any],
) -> LandingOutcome:
    git = ledger._git
    if prepared["repository"] != _repository_identity(git, repo):
        raise LandingRefusal("prepared landing belongs to a different canonical repository")
    receipt = QuarantineToLandingCasReceipt.from_json(prepared["receipt"].encode("utf-8"))
    if "outcome" in prepared:
        outcome = LandingOutcome(**prepared["outcome"])
    else:
        git.check_graph(repo)
        tip = git.tip(repo, receipt.target_ref)
        if tip == receipt.expected_old:
            return LandingOutcome("retry", "fresh_authorization_required", tip)
        if tip is not None and (tip == receipt.new_commit or git.is_ancestor(repo, receipt.new_commit, tip)):
            outcome = LandingOutcome("settled", "candidate_reachable", tip)
        else:
            outcome = LandingOutcome("held", "target_moved_requires_review", tip)
        with ledger._change(job_id) as record:
            record["landing"]["outcome"] = asdict(outcome)
    if outcome.state == "settled" and (pin := prepared.get("pin_ref")) is not None and git.tip(repo, pin) is not None:
        git.checked(repo, "update-ref", "--no-deref", "-d", pin, receipt.new_commit)
    return outcome


def execute_landing_cas(
    ledger: A2AAttemptLedger,
    canonical_repo: Path,
    receipt: QuarantineToLandingCasReceipt,
    *,
    authorization: Callable[[], LandingAuthorization | None],
    gate: LandingGateEvidence,
    public_keys: Mapping[str, Ed25519PublicKey],
    publication_timeout: float | None = None,
) -> LandingOutcome:
    """Publish an already-prepared commit with final authorization and exact CAS.

    The trusted integration builder supplies the object in the canonical object
    store. Ref writers and the reclaim custodian share ledger.publication().
    """
    git = ledger._git
    wire = receipt.to_json().decode("utf-8")
    with ExitStack() as locks:
        try:
            locks.enter_context(ledger.publication(timeout_seconds=publication_timeout))
        except RemoteJobReconcileError:
            return LandingOutcome("pending", "publication_busy")
        record = ledger.read(receipt.job_id)
        prepared = record.get("landing")
        if prepared is not None:
            if prepared["receipt"] != wire:
                raise LandingRefusal("a different candidate is already prepared for this job")
            observed = _reconcile_landing(ledger, canonical_repo, receipt.job_id, prepared)
            if observed.state != "retry":
                return observed
        grant = authorization()
        if grant is None:
            raise LandingRefusal("landing authorization unavailable")
        _verify_gate(receipt, grant, gate, public_keys, ledger=ledger)
        _verify_candidate(ledger, canonical_repo, receipt, record, grant)
        new_preparation = prepared is None
        if prepared is None:
            tip = git.tip(canonical_repo, receipt.target_ref)
            if tip != receipt.expected_old:
                return LandingOutcome("held", "target_moved_requires_review", tip)
            prepared = {"receipt": wire, "repository": _repository_identity(git, canonical_repo)}
        # The pin precedes the durable journal to keep the object reachable.
        # Under fresh authorization an unjournaled pin may be replaced by CAS.
        pin = _pin_landing_candidate(git, canonical_repo, receipt, replace_orphan=new_preparation)
        if "pin_ref" not in prepared:
            prepared["pin_ref"] = pin
            with ledger._change(receipt.job_id) as latest:
                latest["landing"] = prepared
        try:
            result = git.run(
                canonical_repo, "update-ref", "--no-deref", receipt.target_ref, receipt.new_commit, receipt.expected_old
            )
        except wave_transport._GitError as exc:
            if exc.reason == "git_timeout":
                return LandingOutcome("pending", "ref_update_unproven")
            raise
        observed = _reconcile_landing(ledger, canonical_repo, receipt.job_id, prepared)
        if observed.state == "retry":
            reason = "ref_update_refused" if result.returncode else "ref_update_unproven"
            return LandingOutcome("pending", reason, observed.observed_tip)
        return observed


def reconcile_post_cas_crash(ledger: A2AAttemptLedger, canonical_repo: Path, job_id: str) -> LandingOutcome:
    """Settle a persisted CAS from authoritative Git evidence, or request fresh authorization."""
    with ledger.publication():
        prepared = ledger.read(job_id).get("landing")
        if prepared is None:
            raise LandingRefusal("no durable landing candidate")
        return _reconcile_landing(ledger, canonical_repo, job_id, prepared)


def _file_identity(info: os.stat_result) -> list[int]:
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns, info.st_mode]


@contextmanager
def _open_directory(path: Path) -> Iterator[int]:
    if path.resolve(strict=True) != path.absolute():
        raise Phase0Refusal("directory path contains an alias")
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        yield fd
    finally:
        os.close(fd)


def _entry_info(directory_fd: int, name: str) -> os.stat_result | None:
    try:
        info = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise Phase0Refusal("custody entry must be a single-link regular file")
    return info


def _read_entry(directory_fd: int, name: str) -> tuple[bytes | None, list[int] | None]:
    info = _entry_info(directory_fd, name)
    if info is None:
        return None, None
    identity = _file_identity(info)
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory_fd)
    with os.fdopen(fd, "rb") as stream:
        if _file_identity(os.fstat(stream.fileno())) != identity:
            raise Phase0Refusal("custody entry changed before read")
        content = stream.read()
        current = _entry_info(directory_fd, name)
        if current is None or _file_identity(current) != identity:
            raise Phase0Refusal("custody entry changed during read")
    return content, identity


def _tree_fingerprints(root: Path, *, skip_git: bool = False) -> dict[str, tuple[int, str]]:
    """Record exact filesystem bytes and modes, with no symlink traversal."""
    observed = {}
    pending = [root]
    while pending:
        path = pending.pop()
        info = path.lstat()
        relative = path.relative_to(root).as_posix()
        if stat.S_ISDIR(info.st_mode):
            digest = ""
            pending.extend(
                entry for entry in path.iterdir() if not (skip_git and path == root and entry.name == ".git")
            )
        elif stat.S_ISREG(info.st_mode):
            digest = _file_sha256(path)
        elif stat.S_ISLNK(info.st_mode):
            digest = _sha256(os.fsencode(os.readlink(path)))
        else:
            raise Phase0Refusal("workspace contains an unsupported file type")
        if path != root:
            observed[relative] = (info.st_mode, digest)
    return observed


def _tree_sha256(root: Path) -> str:
    # Git and the filesystem can represent path bytes outside Unicode.
    manifest = json.dumps(_tree_fingerprints(root), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return _sha256(manifest.encode("ascii"))


def _sync_tree(root: Path) -> None:
    for directory, _, files in os.walk(root, topdown=False):
        for name in files:
            path = Path(directory) / name
            if not path.is_symlink():
                with path.open("rb") as stream:
                    os.fsync(stream.fileno())
        _fsync_directory(Path(directory))


def _capture_workspace(workspace: Path, destination: Path, git: _Git) -> dict[str, Any]:
    """Capture the index, referenced objects and all files in the fenced workspace."""
    if workspace.resolve(strict=True) != workspace.absolute() or git.text(
        workspace, "rev-parse", "--show-toplevel"
    ) != str(workspace):
        raise Phase0Refusal("workspace is not the registered Git root")
    destination.mkdir(mode=0o700)
    files = destination / "worktree"
    expected = _tree_fingerprints(workspace, skip_git=True)
    index = Path(git.text(workspace, "rev-parse", "--path-format=absolute", "--git-path", "index"))
    index_bytes = index.read_bytes() if index.exists() else None
    stages = git.checked(workspace, "ls-files", "--stage", "-z")
    head = git.text(workspace, "rev-parse", "--verify", "HEAD")
    object_format = git.object_format(workspace)
    if not _matches(head, _OID) or len(head) != _oid_length(object_format):
        raise Phase0Refusal("workspace has no committed base")
    shutil.copytree(
        workspace,
        files,
        symlinks=True,
        ignore=lambda directory, names: {".git"} if Path(directory) == workspace else set(),
    )
    if expected != _tree_fingerprints(files) or expected != _tree_fingerprints(workspace, skip_git=True):
        raise Phase0Refusal("workspace changed during capture")
    if index_bytes is not None:
        (destination / "index").write_bytes(index_bytes)
    shared = git.text(workspace, "rev-parse", "--shared-index-path")
    if shared:
        shared_path = workspace / shared
        if re.fullmatch(r"sharedindex\.[0-9a-f]{40,64}", shared_path.name) is None:
            raise Phase0Refusal("invalid split index path")
        shutil.copyfile(shared_path, destination / shared_path.name)
    exclude = Path(git.text(workspace, "rev-parse", "--path-format=absolute", "--git-path", "info/exclude"))
    if exclude.is_file():
        shutil.copyfile(exclude, destination / "exclude")
    objects = {head.encode("ascii")}
    for entry in stages.split(b"\0")[:-1]:
        mode, oid, _ = entry.split(b"\t", 1)[0].split(b" ")
        if mode != b"160000":
            objects.add(oid)
    pack_dir = destination / "pack"
    pack_dir.mkdir()
    git.checked(
        workspace,
        "pack-objects",
        "--revs",
        os.fspath(pack_dir / "pack"),
        input_data=b"\n".join(sorted(objects)) + b"\n",
    )
    if git.checked(workspace, "ls-files", "--stage", "-z") != stages or (
        (index.read_bytes() if index.exists() else None) != index_bytes
    ):
        raise Phase0Refusal("workspace index changed during capture")
    return {
        "object_format": object_format,
        "head": head,
        "index_sha256": _sha256(index_bytes) if index_bytes is not None else None,
        "stages_sha256": _sha256(stages),
    }


def _verify_workspace_restore(artifact: Path, snapshot: dict[str, Any], git: _Git) -> None:
    with tempfile.TemporaryDirectory(prefix=".restore-", dir=artifact.parent) as temp:
        restored = Path(temp) / "repo"
        shutil.copytree(artifact / "worktree", restored, symlinks=True)
        if _tree_fingerprints(restored) != _tree_fingerprints(artifact / "worktree"):
            raise Phase0Refusal("restored worktree digest or mode mismatch")
        git.checked(restored, "init", "--template=", f"--object-format={snapshot['object_format']}")
        gitdir = restored / ".git"
        for entry in (artifact / "pack").iterdir():
            shutil.copyfile(entry, gitdir / "objects" / "pack" / entry.name)
        git.checked(restored, "update-ref", "--no-deref", "HEAD", snapshot["head"])
        for index in [*artifact.glob("sharedindex.*"), artifact / "index"]:
            if index.exists():
                shutil.copyfile(index, gitdir / index.name)
        if (artifact / "exclude").exists():
            (gitdir / "info").mkdir(exist_ok=True)
            shutil.copyfile(artifact / "exclude", gitdir / "info" / "exclude")
        restored_index = gitdir / "index"
        restored_digest = _file_sha256(restored_index) if restored_index.exists() else None
        if (
            restored_digest != snapshot["index_sha256"]
            or _sha256(git.checked(restored, "ls-files", "--stage", "-z")) != snapshot["stages_sha256"]
            or git.text(restored, "rev-parse", "--verify", "HEAD") != snapshot["head"]
        ):
            raise Phase0Refusal("restored Git index or base mismatch")
        git.checked(restored, "fsck", "--strict", "--no-reflogs")


@dataclass(frozen=True, slots=True)
class GeneratedPluginPin:
    """The bootstrap manifest revision and expected effective agy tree."""

    manifest_revision: str
    effective_agy_tree: str

    def __post_init__(self) -> None:
        if not _id(self.manifest_revision) or not _matches(self.effective_agy_tree, _OID):
            raise Phase0Refusal("invalid bootstrap plugin pin")


@dataclass(frozen=True, slots=True)
class PluginRepairResult:
    state: Literal["repaired", "unchanged", "quarantined"]
    reason: str
    provenance_path: Path


def _generated_pointer(preimage: bytes | None) -> bytes:
    payload = _json_object(preimage) if preimage is not None else {}
    entries = payload.get("entries", [])
    if not isinstance(entries, list):
        raise Phase0Refusal("invalid plugin entries")
    effective = {"path": f"./{_GENERATED_ROOT}/effective", "include_only": ["agy"]}
    managed_indices = []
    for index, entry in enumerate(entries):
        path = entry.get("path") if isinstance(entry, dict) else None
        if not isinstance(path, str):
            continue
        relative = path.removeprefix("./").rstrip("/")
        if relative not in {f"{_GENERATED_ROOT}/base", f"{_GENERATED_ROOT}/effective"}:
            continue
        if set(entry) != {"path", "include_only"} or entry["include_only"] != ["agy"]:
            raise Phase0Refusal("unrecognized mixed generated entry")
        managed_indices.append(index)
    if len(managed_indices) > 1:
        raise Phase0Refusal("duplicate generated entries")
    if managed_indices:
        index = managed_indices[0]
        if entries[index] == effective:
            assert preimage is not None
            return preimage
        entries[index] = effective
    else:
        entries.append(effective)
    return (json.dumps({**payload, "entries": entries}, ensure_ascii=True, indent=2, allow_nan=False) + "\n").encode()


def _replace_pointer(
    pointer: Path,
    parent_fd: int,
    preimage: bytes | None,
    identity: list[int] | None,
    updated: bytes,
) -> None:
    temporary = ".plugins-" + secrets.token_hex(16)
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
        0o600,
        dir_fd=parent_fd,
    )
    changed = False
    try:
        with os.fdopen(descriptor, "wb") as stream:
            os.fchmod(stream.fileno(), stat.S_IMODE(identity[-1]) if identity is not None else 0o644)
            stream.write(updated)
            stream.flush()
            os.fsync(stream.fileno())
        parent = os.fstat(parent_fd)
        if [parent.st_dev, parent.st_ino] != _directory_identity(pointer.parent):
            raise Phase0Refusal("plugin parent changed")
        if _read_entry(parent_fd, pointer.name) != (preimage, identity):
            raise Phase0Refusal("plugin preimage changed")
        os.replace(temporary, pointer.name, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
        changed = True
        os.fsync(parent_fd)
    finally:
        if not changed:
            os.unlink(temporary, dir_fd=parent_fd)


def repair_generated_plugins_json(
    workspace: Path,
    *,
    allocator: SlotAllocator,
    fence: CgroupFenceReceipt,
    pin: GeneratedPluginPin,
    expected_preimage_sha256: str | None,
    evidence_root: Path,
) -> PluginRepairResult:
    """Repair a bootstrap-owned delta after the launcher has fenced the workspace."""

    def repair() -> PluginRepairResult:
        root = workspace.resolve(strict=True)
        if evidence_root.resolve().is_relative_to(root):
            raise Phase0Refusal("repair evidence must be outside the workspace")
        proof = _artifact_directory(evidence_root, "plugin-repair-")
        store = RemoteJobLedger(proof)
        pointer = root / _PLUGIN_POINTER
        provenance_path = proof / "provenance.json"
        preimage = None
        updated = None
        snapshot = None
        state: Literal["repaired", "unchanged", "quarantined"] = "quarantined"
        provenance: dict[str, Any] = {
            "source": "launcher_bootstrap_repair",
            "attempt_id": fence.lease.attempt_id,
            "manifest_revision": pin.manifest_revision,
            "effective_agy_tree": pin.effective_agy_tree,
            "expected_preimage_sha256": expected_preimage_sha256,
        }
        try:
            if pointer.parent.exists() or pointer.parent.is_symlink():
                with _open_directory(pointer.parent) as parent_fd:
                    preimage, identity = _read_entry(parent_fd, pointer.name)
            else:
                identity = None
            if preimage is not None:
                store._write_bytes_atomic(proof / "plugins.preimage", preimage)
            snapshot = _capture_workspace(root, proof / "workspace", _Git(proof / "disabled-git-hooks"))
            _sync_tree(proof / "workspace")
            actual = _sha256(preimage) if preimage is not None else None
            if actual != expected_preimage_sha256:
                raise Phase0Refusal("plugin preimage differs from the expected snapshot")
            updated = _generated_pointer(preimage)
            effective = root / _GENERATED_ROOT / "effective" / "agy"
            if effective.resolve(strict=True) != effective or any(path.is_symlink() for path in effective.rglob("*")):
                raise Phase0Refusal("effective agy plugin tree is outside its contained path")
            verify_snapshot_tree(effective, pin.effective_agy_tree)
            provenance.update(preimage_sha256=actual, workspace_snapshot=snapshot)
            store._write_json_atomic(
                provenance_path,
                {**provenance, "state": "prepared", "output_sha256": _sha256(updated)},
            )
            if identity is None and not os.path.lexists(pointer.parent):
                pointer.parent.mkdir()
                _fsync_directory(root)
            with _open_directory(pointer.parent) as parent_fd:
                if _read_entry(parent_fd, pointer.name) != (preimage, identity):
                    raise Phase0Refusal("plugin preimage changed")
                if updated != preimage:
                    _replace_pointer(pointer, parent_fd, preimage, identity, updated)
                    state = "repaired"
                else:
                    state = "unchanged"
            reason = "verified_generated_delta"
        except (OSError, ValueError, wave_transport._GitError) as exc:
            reason = str(exc) if isinstance(exc, Phase0Refusal) else type(exc).__name__
            if pointer.parent.is_dir() and not pointer.parent.is_symlink():
                try:
                    with _open_directory(pointer.parent) as parent_fd:
                        current, _ = _read_entry(parent_fd, pointer.name)
                    if current is not None and current != preimage:
                        store._write_bytes_atomic(proof / "plugins.changed", current)
                except (OSError, Phase0Refusal) as evidence_error:
                    reason += f"; current preimage unavailable ({type(evidence_error).__name__})"
        store._write_json_atomic(
            provenance_path,
            {
                **provenance,
                "state": state,
                "reason": reason,
                "preimage_sha256": _sha256(preimage) if preimage is not None else None,
                "output_sha256": _sha256(updated) if state != "quarantined" and updated is not None else None,
                "workspace_snapshot": snapshot,
            },
        )
        return PluginRepairResult(state, reason, provenance_path)

    return allocator.export(fence.lease, fence, repair)


@dataclass(frozen=True, slots=True)
class SessionRegistration:
    """Trusted lane-incarnation paths and the lease required to stop their users."""

    lane_id: str
    generation: int
    directory: Path
    workspace: Path
    lease: SlotLease

    @property
    def session_id(self) -> str:
        return self.lease.attempt_id


@dataclass(frozen=True, slots=True)
class SessionReapReceipt:
    session_id: str
    generation: int
    released_bytes: int
    db_backup_sha256: str
    workspace_proof: str
    db_backup_path: str | None = None


@dataclass(frozen=True, slots=True)
class SessionSweep:
    performed: bool
    remaining_bytes: int | None
    oldest_eligible_age: float | None
    failures: dict[str, str]
    receipts: tuple[SessionReapReceipt, ...]
    expired_proofs: tuple[str, ...] = ()


def _session_files(directory_fd: int) -> dict[str, list[int] | None]:
    return {
        name: _file_identity(info) if (info := _entry_info(directory_fd, name)) is not None else None
        for name in _SERVICE_DB_FILES
    }


def _session_file_bytes(files: Mapping[str, list[int] | None]) -> int:
    return sum(identity[2] for identity in files.values() if identity is not None)


def _session_backup_name(session_id: str) -> str:
    return f".workbay-reap-{session_id}.sqlite"


def _check_sqlite(connection: sqlite3.Connection) -> None:
    connection.execute("PRAGMA trusted_schema=OFF")
    if connection.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise Phase0Refusal("session SQLite integrity check failed")


def _verify_sqlite_backup(directory: Path, files: Mapping[str, list[int] | None], scratch: Path) -> str:
    """Verify a stopped database including its WAL or hot journal on a private copy.

    SQLite rebuilds its transient shared-memory index in the copy. Opening
    the copy keeps open/close recovery from altering the files in custody.
    """
    primary = files["session.sqlite"]
    if primary is None or primary[2] == 0:
        raise Phase0Refusal("session database is missing or empty")
    for name in ("session.sqlite", "session.sqlite-wal", "session.sqlite-journal"):
        if files[name] is not None:
            shutil.copyfile(directory / name, scratch / name)
    source = scratch / "session.sqlite"
    backup = scratch / "backup.sqlite"
    with closing(sqlite3.connect(source.as_uri() + "?mode=rw", uri=True, timeout=2)) as connection:
        _check_sqlite(connection)
        with closing(sqlite3.connect(backup, timeout=2)) as copy:
            connection.backup(copy)
            if copy.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
                raise Phase0Refusal("session backup is not a standalone database")
    with closing(sqlite3.connect(backup.as_uri() + "?mode=ro", uri=True, timeout=2)) as reopened:
        _check_sqlite(reopened)
    return _file_sha256(backup)


class SessionDbReclaimer:
    """Sweep terminal session databases under the lane custody adapter.

    The adapter stops the lane service and every DB user and returns its
    launcher-observed fence. Service start, hold and generation changes use
    the same publication lock. Call the sweep on scheduler ticks.
    """

    def __init__(
        self,
        ledger: A2AAttemptLedger,
        *,
        sweep_interval: float,
        retention_window: float,
        lane_byte_cap: int,
        vm_byte_cap: int,
    ) -> None:
        policy = dict(
            sweep_interval=sweep_interval,
            retention_window=retention_window,
            lane_byte_cap=lane_byte_cap,
            vm_byte_cap=vm_byte_cap,
        )
        if any(
            type(value) not in (int, float) or not math.isfinite(value) or value <= 0
            for value in (sweep_interval, retention_window)
        ) or any(type(value) is not int or value <= 0 for value in (lane_byte_cap, vm_byte_cap)):
            raise ValueError("session retention policy requires positive intervals and byte caps")
        self.ledger = ledger
        self._root = _protected_directory(ledger.state_dir / "session-reclamation")
        self._records = _protected_directory(self._root / "sessions")
        self._proofs = _protected_directory(self._root / "proofs")
        self._policy_path = self._root / "policy.json"
        self._clock_path = self._root / "last-sweep.json"
        with ledger.publication():
            if not self._policy_path.exists():
                self._write(self._policy_path, policy)
            elif self._read(self._policy_path) != policy:
                raise SessionAdmissionRefusal("session storage policy differs from the durable pin")
        self._policy = policy

    def _write(self, path: Path, record: dict[str, Any]) -> None:
        self.ledger._store._write_json_atomic(path, record)

    def _read(self, path: Path) -> dict[str, Any]:
        return self.ledger._store._read_json(path)

    def _path(self, session_id: str) -> Path:
        if not _matches(session_id, JOB_ID_RE):
            raise SessionAdmissionRefusal("invalid session ID")
        return self._records / f"{session_id}.json"

    def _inventory(self) -> dict[str, dict[str, Any]]:
        return {
            entry.stem: self._read(entry)
            for entry in self._records.iterdir()
            if entry.suffix == ".json" and _matches(entry.stem, JOB_ID_RE)
        }

    def _proof_path(self, session_id: str, generation: int) -> Path:
        return self._proofs / f"{session_id}-gen{generation}"

    def _proof_bytes(self) -> int:
        # Include copies left before the reaping intent was published, plus
        # the legacy randomly named copies until their retention expires.
        pending = [self._proofs, *(path for path in self._root.iterdir() if path.name.startswith("workspace-"))]
        size = 0
        while pending:
            path = pending.pop()
            info = path.lstat()
            if stat.S_ISDIR(info.st_mode):
                pending.extend(path.iterdir())
            elif stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
                size += info.st_size
            else:
                raise Phase0Refusal("unsupported file in session proof accounting")
        return size

    @staticmethod
    def _remove_proof(proof: Path) -> None:
        if os.path.lexists(proof):
            if not stat.S_ISDIR(proof.lstat().st_mode):
                raise Phase0Refusal("session proof path is not a directory")
            # The snapshot preserves directory modes, including read-only
            # directories. Restore owner write access in the private copy.
            for directory, _, _ in os.walk(proof):
                mode = stat.S_IMODE(os.stat(directory, follow_symlinks=False).st_mode)
                if not mode & stat.S_IWUSR:
                    os.chmod(directory, mode | stat.S_IWUSR, follow_symlinks=False)
            shutil.rmtree(proof)
        _fsync_directory(proof.parent)

    def _expire_proofs(self, session_id: str, record: dict[str, Any], now: float) -> tuple[str, ...]:
        if "proof_expired_at" in record or self._held(session_id, record):
            return ()
        self._registration(record)
        registered = self._path(session_id)
        if "proof_expires_at" not in record:
            # Give legacy receipts a full retention window on first sweep.
            record["proof_expires_at"] = now + self._policy["retention_window"]
            self._write(registered, record)
            return ()
        if now < record["proof_expires_at"]:
            return ()
        proof = Path(record["receipt"]["workspace_proof"])
        legacy_prefix = f"workspace-{session_id}-"
        if proof != self._proof_path(session_id, record["generation"]) and (
            proof.parent != self._root or not proof.name.startswith(legacy_prefix)
        ):
            raise Phase0Refusal("session proof is outside its registered path")
        expired = sorted({proof, *self._root.glob(legacy_prefix + "*")})
        for directory in expired:
            self._remove_proof(directory)
        if "db_backup_identity" in record.get("reaping", {}):
            directory = Path(record["directory"])
            name = _session_backup_name(session_id)
            with self._registered_directory(record) as (fd, _):
                info = _entry_info(fd, name)
                if info is not None:
                    if _file_identity(info) != record["reaping"]["db_backup_identity"]:
                        raise Phase0Refusal("retained session DB backup identity changed")
                    os.unlink(name, dir_fd=fd)
                    os.fsync(fd)
            expired.append(directory / name)
        record["proof_expired_at"] = now
        self._write(registered, record)
        return tuple(map(str, expired))

    @staticmethod
    @contextmanager
    def _registered_directory(record: dict[str, Any]) -> Iterator[tuple[int, os.stat_result]]:
        directory = Path(record["directory"])
        with _open_directory(directory) as fd:
            opened = os.fstat(fd)
            if [opened.st_dev, opened.st_ino] != record["directory_identity"]:
                raise Phase0Refusal("registered session directory changed")
            yield fd, opened

    def _directory_size(self, session_id: str, record: dict[str, Any]) -> int:
        reaped = record["state"] == "reaped"
        if reaped and ("proof_expired_at" in record or not record["receipt"].get("db_backup_path")):
            return 0
        with self._registered_directory(record) as (fd, _):
            backup = _entry_info(fd, _session_backup_name(session_id))
            return (backup.st_size if backup is not None else 0) + (
                0 if reaped else _session_file_bytes(_session_files(fd))
            )

    @staticmethod
    def _registration(record: dict[str, Any]) -> SessionRegistration:
        held = "session held: persisted lease custody identity is missing or invalid"
        try:
            raw = record["lease"]
            lease = SlotLease(
                slot_uids(raw["uids"]["slot"]),
                raw["attempt_id"],
                tuple(raw["cgroup_identity"]),
                raw["workspace_mount_id"],
                raw["version_tuple_sha256"],
                generation=raw["generation"],
                lease_token=raw["lease_token"],
            )
        except (KeyError, TypeError, Phase0Refusal) as exc:
            raise Phase0Refusal(held) from exc
        if (
            type(lease.generation) is not int
            or lease.generation <= 0
            or not _matches(lease.lease_token, _SHA256)
            or _lease_record(lease) != raw
        ):
            raise Phase0Refusal(held)
        return SessionRegistration(
            record["lane_id"], record["generation"], Path(record["directory"]), Path(record["workspace"]), lease
        )

    def admit(self, session: SessionRegistration, *, reserve_bytes: int = 0) -> None:
        """Register a session and reserve initial capacity under the custody lock."""
        path = self._path(session.session_id)
        if (
            not _id(session.lane_id)
            or not _generation(session.generation)
            or type(reserve_bytes) is not int
            or reserve_bytes < 0
        ):
            raise SessionAdmissionRefusal("invalid session registration")
        with self.ledger.publication():
            directory = session.directory.absolute()
            workspace = session.workspace.absolute()
            if directory.is_relative_to(workspace) or self._root.is_relative_to(workspace):
                raise SessionAdmissionRefusal("session and evidence must be outside the lane workspace")
            with _open_directory(directory) as fd:
                info = os.fstat(fd)
                if info.st_uid not in {os.geteuid(), session.lease.uids.a2a_uid} or info.st_mode & 0o077:
                    raise SessionAdmissionRefusal("session directory is outside service custody")
                identity = [info.st_dev, info.st_ino]
                actual = _session_file_bytes(_session_files(fd))
            row = dict(
                lane_id=session.lane_id,
                generation=session.generation,
                directory=os.fspath(directory),
                directory_identity=identity,
                workspace=os.fspath(workspace),
                workspace_identity=_directory_identity(workspace),
                lease=_lease_record(session.lease),
                reserve_bytes=reserve_bytes,
            )
            inventory = self._inventory()
            if path.stem in inventory:
                existing = inventory[path.stem]
                if existing["state"] == "active" and all(existing.get(name) == value for name, value in row.items()):
                    return
                raise SessionAdmissionRefusal("session ID already has a different registration or state")
            lane_bytes = 0
            try:
                vm_bytes = self._proof_bytes()
            except (OSError, Phase0Refusal) as exc:
                raise SessionAdmissionRefusal("session proof storage accounting unavailable") from exc
            for existing_id, existing in inventory.items():
                if existing["state"] != "reaped" and (
                    existing["directory_identity"] == identity or existing["directory"] == str(directory)
                ):
                    raise SessionAdmissionRefusal("session directory is already registered")
                try:
                    size = max(self._directory_size(existing_id, existing), existing["reserve_bytes"])
                except (OSError, Phase0Refusal) as exc:
                    raise SessionAdmissionRefusal("session storage accounting unavailable") from exc
                vm_bytes += size
                if existing["lane_id"] == session.lane_id:
                    lane_bytes += size
            projected = max(actual, reserve_bytes)
            for used, cap, kind in (
                (lane_bytes, self._policy["lane_byte_cap"], "lane"),
                (vm_bytes, self._policy["vm_byte_cap"], "vm"),
            ):
                if used >= cap or used + projected > cap:
                    raise SessionAdmissionRefusal(f"{kind} session byte cap reached")
            self._write(path, {**row, "state": "active", "holds": [], "terminal_at": None})

    def set_state(
        self,
        session_id: str,
        *,
        generation: int,
        state: Literal["active", "terminal", "reconciling"],
        holds: Sequence[str] | None = None,
        clear_holds: bool = False,
        terminal_at: float | None = None,
    ) -> None:
        """Change the lifecycle state, with explicit authorization to release holds."""
        if (
            not _generation(generation)
            or state not in {"active", "terminal", "reconciling"}
            or type(clear_holds) is not bool
            or (holds is not None and (isinstance(holds, (str, bytes)) or not all(map(_id, holds))))
            or (
                state == "terminal"
                and (terminal_at is None or type(terminal_at) not in (int, float) or not math.isfinite(terminal_at))
            )
        ):
            raise Phase0Refusal("invalid session lifecycle state")
        with self.ledger.publication():
            path = self._path(session_id)
            record = self._read(path)
            if record["generation"] != generation or record["state"] == "reaped":
                raise Phase0Refusal("session generation or state changed")
            if "reaping" in record and state == "active":
                raise Phase0Refusal("partially reaped session cannot be restarted")
            if clear_holds:
                record["holds"] = []
            if holds is not None:
                if not set(record["holds"]).issubset(holds):
                    raise Phase0Refusal("session holds require explicit release")
                record["holds"] = list(holds)
            record.update(
                state=state,
                terminal_at=terminal_at,
                reserve_bytes=(record["reserve_bytes"] if state == "active" else 0),
            )
            self._write(path, record)

    def reap_receipt(self, session_id: str) -> SessionReapReceipt | None:
        receipt = self._read(self._path(session_id)).get("receipt")
        return SessionReapReceipt(**receipt) if receipt is not None else None

    def _held(self, session_id: str, record: dict[str, Any]) -> bool:
        return bool(record["holds"]) or _attempt_is_held(self.ledger._read_if_present(session_id) or {})

    def _eligible(self, record: dict[str, Any], now: float) -> bool:
        if record["state"] == "terminal" and now - record["terminal_at"] >= self._policy["retention_window"]:
            return not self._held(self._registration(record).session_id, record)
        return False

    def _prepare_reap(self, session: SessionRegistration, fd: int) -> dict[str, Any]:
        files = _session_files(fd)
        proof = self._proof_path(session.session_id, session.generation)
        self._remove_proof(proof)
        proof.mkdir(mode=0o700)
        _fsync_directory(proof.parent)
        try:
            snapshot = _capture_workspace(session.workspace, proof / "snapshot", self.ledger._git)
            _verify_workspace_restore(proof / "snapshot", snapshot, self.ledger._git)
            self._write(proof / "restore.json", snapshot)
            _sync_tree(proof)
            # Keep both SQLite recovery scratch and the durable backup on the
            # registered service storage. Publish the verified backup before unlink intent.
            name = _session_backup_name(session.session_id)
            with tempfile.TemporaryDirectory(prefix=".db-check-", dir=session.directory) as temp:
                backup_sha256 = _verify_sqlite_backup(session.directory, files, Path(temp))
                if _session_files(fd) != files:
                    raise Phase0Refusal("session DB identities changed during preservation")
                backup = Path(temp) / "backup.sqlite"
                backup.chmod(0o600)
                with backup.open("rb") as stream:
                    os.fsync(stream.fileno())
                _entry_info(fd, name)
                os.replace(backup, name, dst_dir_fd=fd)
                os.fsync(fd)
            info = _entry_info(fd, name)
            if info is None:
                raise Phase0Refusal("verified session DB backup is unavailable")
            return dict(
                files=files,
                db_backup_sha256=backup_sha256,
                db_backup_path=str(session.directory / name),
                db_backup_identity=_file_identity(info),
                workspace_proof=str(proof),
                workspace_sha256=_tree_sha256(proof),
            )
        except Exception:
            self._remove_proof(proof)
            raise

    def _reap(
        self,
        session_id: str,
        record: dict[str, Any],
        now: float,
        stop_and_fence: Callable[[SessionRegistration], CgroupFenceReceipt],
    ) -> SessionReapReceipt:
        session = self._registration(record)
        registered = self._path(session_id)
        try:
            fence = stop_and_fence(session)
        except Exception as exc:
            raise Phase0Refusal(f"lane service stop or fence unavailable ({type(exc).__name__})") from exc
        if (
            not isinstance(fence, CgroupFenceReceipt)
            or not session.lease.same_custody(fence.lease)
            or (
                fence.cgroup.identity != session.lease.cgroup_identity
                or fence.workspace.mount_id != session.lease.workspace_mount_id
                or fence.workspace.read_only is not True
                or fence.workspace.writable_views_removed is not True
            )
        ):
            raise Phase0Refusal("session fence does not prove registered custody")
        fence.cgroup.require_empty()
        if self._read(registered) != record or not self._eligible(record, now):
            raise Phase0Refusal("session changed after acquiring custody")
        with self._registered_directory(record) as (fd, opened):
            if opened.st_uid not in {os.geteuid(), session.lease.uids.a2a_uid} or opened.st_mode & 0o077:
                raise Phase0Refusal("session directory is outside service custody")
            intent = record.get("reaping")
            if intent is not None and "db_backup_identity" not in intent:
                if _session_files(fd) != intent["files"]:
                    raise Phase0Refusal("legacy reap has no retained DB backup and original files are incomplete")
                intent = None
            if intent is None:
                if _directory_identity(session.workspace) != record["workspace_identity"]:
                    raise Phase0Refusal("registered workspace identity changed")
                intent = self._prepare_reap(session, fd)
            else:
                if _tree_sha256(Path(intent["workspace_proof"])) != intent["workspace_sha256"]:
                    raise Phase0Refusal("restored workspace evidence changed")
                name = _session_backup_name(session_id)
                info = _entry_info(fd, name)
                if (
                    info is None
                    or _file_identity(info) != intent["db_backup_identity"]
                    or _file_sha256(session.directory / name) != intent["db_backup_sha256"]
                ):
                    raise Phase0Refusal("verified session DB backup changed")

            # Journal the verified fence with the unlink intent before removing files.
            fence_record = _fence_record(fence)
            if intent.get("fence") != fence_record:
                intent["fence"] = fence_record
                record["reaping"] = intent
                self._write(registered, record)

            remaining = _session_files(fd)
            if any(identity is not None and identity != intent["files"][name] for name, identity in remaining.items()):
                raise Phase0Refusal("session file identity changed after the reaping intent")
            if _directory_identity(session.directory) != record["directory_identity"]:
                raise Phase0Refusal("registered session directory changed")
            for name, identity in remaining.items():
                if identity is not None:
                    current = _entry_info(fd, name)
                    if current is None or _file_identity(current) != identity:
                        raise Phase0Refusal("session file identity changed before unlink")
                    os.unlink(name, dir_fd=fd)
            os.fsync(fd)
            if (
                any(_session_files(fd).values())
                or _directory_identity(session.directory) != record["directory_identity"]
            ):
                raise Phase0Refusal("session DB absence is unverified")
        receipt = SessionReapReceipt(
            session_id,
            session.generation,
            _session_file_bytes(intent["files"]),
            intent["db_backup_sha256"],
            intent["workspace_proof"],
            intent["db_backup_path"],
        )
        record.update(state="reaped", receipt=asdict(receipt), proof_expires_at=now + self._policy["retention_window"])
        self._write(registered, record)
        return receipt

    def sweep(
        self,
        *,
        stop_and_fence: Callable[[SessionRegistration], CgroupFenceReceipt],
        now: float | None = None,
    ) -> SessionSweep:
        """Run a due sweep and report custody failures, backlog age and remaining bytes."""
        now = time.time() if now is None else now
        if not math.isfinite(now):
            raise ValueError("invalid session sweep time")
        with self.ledger.publication():
            last = self._read(self._clock_path)["time"] if self._clock_path.exists() else None
            due = last is None or now - last >= self._policy["sweep_interval"]
            receipts = []
            expired_proofs = []
            failures = {}
            rows = self._inventory()
            if due:
                for session_id, record in rows.items():
                    try:
                        if record["state"] == "reaped":
                            expired_proofs.extend(self._expire_proofs(session_id, record, now))
                        elif self._eligible(record, now):
                            receipts.append(self._reap(session_id, record, now, stop_and_fence))
                    except (OSError, ValueError, sqlite3.Error, RemoteJobLedgerError, wave_transport._GitError) as exc:
                        failures[session_id] = str(exc)
                self._write(self._clock_path, {"time": now})
            remaining: int | None
            try:
                remaining = self._proof_bytes()
            except (OSError, Phase0Refusal) as exc:
                failures["proofs"] = str(exc)
                remaining = None
            eligible_ages = []
            for session_id, record in rows.items():
                try:
                    if self._eligible(record, now):
                        eligible_ages.append(now - record["terminal_at"])
                except (OSError, ValueError, RemoteJobLedgerError) as exc:
                    failures.setdefault(session_id, str(exc))
                try:
                    size = self._directory_size(session_id, record)
                except (OSError, Phase0Refusal) as exc:
                    failures.setdefault(session_id, str(exc))
                    remaining = None
                else:
                    if remaining is not None:
                        remaining += size
            return SessionSweep(
                due, remaining, max(eligible_ages, default=None), failures, tuple(receipts), tuple(expired_proofs)
            )
