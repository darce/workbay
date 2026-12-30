"""Per-dispatch Variant B control preparer and writer collector factory.

Loads bounded, owner-protected control settings from ``WORKBAY_A2A_CONTROL_CONFIG``,
validates all pre-slot dispatch invariants up front, reserves at most one slot per
dispatch, and binds ``VariantBControlPreparer`` and ``QuarantineWriterArtifactCollector``
to that single attempt.

Canon references:
- CON-11: single owner of a reserved slot at a time.
- SEC-05 / SECD-05: verify file, route, manifest, worktree, and lease custody before use.
- AGT-10: retain slot custody when prepare or fence outcome is uncertain.
- RES-02: bound subprocess and slot reservation waits.
- RES-19: repeated prepare or release calls are safe and never double-release a slot.
"""

from __future__ import annotations

import base64
import binascii
import json
import logging
import os
import re
import stat
import subprocess
import time
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field, fields
from inspect import getattr_static, signature
from pathlib import Path
from threading import Lock
from types import MappingProxyType
from typing import Any, Protocol, Self, cast

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from . import a2a_backend_adapter as a2a
from . import a2a_dispatch_cas as cas
from . import review_ratchet
from .a2a_backend_adapter import A2AClient, A2APeerPin, A2ARouteRefusal, TurnInput
from .a2a_dispatch_router import (
    A2ADispatchConfig,
    A2ADispatchUncertainOrFailed,
    CollectedA2AWriterResult,
    ExpectedA2AIdentity,
    PreparedA2AAttempt,
)
from .a2a_egress_gateway import GatewayRefusal, RouteProfile, _matches
from .a2a_live_preparer import (
    QuarantineWriterArtifactCollector,
    VariantBControlConfig,
    VariantBControlPreparer,
)
from .a2a_p1_canary_deploy import CanaryDispatch, PromotionIdentity
from .a2a_phase0_launcher import SLOT_COUNT, SlotLease, SlotUIDs, slot_uids

_LOG = logging.getLogger(__name__)

_CONTROL_CONFIG_ENV = "WORKBAY_A2A_CONTROL_CONFIG"
_FILE_REFUSAL = f"a2a_control_config_invalid:{_CONTROL_CONFIG_ENV}"
_MAX_CONFIG_BYTES = 64 * 1024
_MAX_MANIFEST_BYTES = 8 * 1024 * 1024
_SCHEMA_VERSION = 1
_DEFAULT_ATTEMPT_TTL_SECONDS = 300.0
_DEFAULT_CONTROL_TIMEOUT_SECONDS = 5.0
_MAX_TIMEOUT_SECONDS = {
    "control_timeout_seconds": 3600,
    "attempt_ttl_seconds": 86400,
}
_SLOT_RESERVE_REFUSAL_CODES = frozenset(
    {
        "a2a_no_free_slot",
        "a2a_slot_lease_unavailable",
        "a2a_slot_lease_failed",
    }
)
_BASE64URL_ED25519 = re.compile(r"[A-Za-z0-9_-]{43}=?")
_CONFIG_FIELDS = frozenset(
    {
        "schema_version",
        "control_socket",
        "export_repo",
        "quarantine_root",
        "repo",
        "export_public_key",
        "routes",
        "attempt_ttl_seconds",
        "control_timeout_seconds",
    }
)
_ROUTE_PROFILE_FIELDS = frozenset(item.name for item in fields(RouteProfile))
_ROUTE_TUPLE_FIELDS = (
    "input_fields",
    "effort_path",
    "reported_model_path",
    "reported_effort_path",
    "verdict_path",
)
_GATE_OR_REVIEW_ROLES = a2a._GATE_ROLES | frozenset({"reviewer", "gate"})


def _read_bounded(fd: int, limit: int) -> bytes:
    chunks: list[bytes] = []
    size = 0
    while size <= limit:
        chunk = os.read(fd, limit + 1 - size)
        if not chunk:
            break
        chunks.append(chunk)
        size += len(chunk)
    return b"".join(chunks)


def _read_control_config_json(raw_path: object) -> dict[str, Any]:
    if not isinstance(raw_path, str) or "\x00" in raw_path:
        raise A2ARouteRefusal(_FILE_REFUSAL)
    path = Path(raw_path)
    if not path.is_absolute():
        raise A2ARouteRefusal(_FILE_REFUSAL)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    except OSError:
        raise A2ARouteRefusal(_FILE_REFUSAL) from None
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.geteuid()
            or bool(info.st_mode & 0o022)
            or info.st_size > _MAX_CONFIG_BYTES
        ):
            raise A2ARouteRefusal(_FILE_REFUSAL)
        raw = _read_bounded(fd, _MAX_CONFIG_BYTES)
    except A2ARouteRefusal:
        raise
    except OSError:
        raise A2ARouteRefusal(_FILE_REFUSAL) from None
    finally:
        os.close(fd)
    if len(raw) > _MAX_CONFIG_BYTES:
        raise A2ARouteRefusal(_FILE_REFUSAL)
    try:
        return a2a._object(a2a._decode(raw))
    except (UnicodeError, ValueError, RecursionError):
        raise A2ARouteRefusal(_FILE_REFUSAL) from None


def _read_manifest_lane(
    orchestrator_root: object, task_ref: str, lane_id: str
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    if (
        not isinstance(orchestrator_root, Path)
        or not isinstance(task_ref, str)
        or not task_ref
        or "/" in task_ref
        or task_ref.startswith(".")
        or "\x00" in task_ref
    ):
        return None
    path = orchestrator_root / "config" / "lane-orchestration" / f"{task_ref}.json"
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    except (OSError, ValueError):
        return None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or not 0 <= info.st_size <= _MAX_MANIFEST_BYTES:
            return None
        raw = _read_bounded(fd, _MAX_MANIFEST_BYTES)
    except OSError:
        return None
    finally:
        os.close(fd)
    if len(raw) > _MAX_MANIFEST_BYTES:
        return None
    try:
        manifest = json.loads(raw.decode("utf-8"))
    except (UnicodeError, ValueError, RecursionError):
        return None
    if not isinstance(manifest, dict) or manifest.get("task_ref") != task_ref:
        return None
    lanes = manifest.get("lanes")
    lane = lanes.get(lane_id) if isinstance(lanes, dict) else None
    if not isinstance(lane, dict):
        return None
    return manifest, lane


def _slot_reserve_refusal_reason(exc: A2ARouteRefusal) -> str:
    try:
        reason: object = exc.reason
    except Exception:  # noqa: BLE001 - hostile reason property counts as unknown
        return "a2a_slot_lease_failed"
    if type(reason) is str and reason in _SLOT_RESERVE_REFUSAL_CODES:
        return reason
    return "a2a_slot_lease_failed"


def _parse_control_socket(value: object) -> Path:
    if isinstance(value, Path):
        text = str(value)
        path = value
    elif isinstance(value, str):
        text = value
        path = Path(value)
    else:
        raise A2ARouteRefusal("a2a_control_config_invalid:control_socket")
    if not text or "\x00" in text:
        raise A2ARouteRefusal("a2a_control_config_invalid:control_socket")
    try:
        canonical = path.is_absolute() and len(str(path).encode("utf-8")) <= 107 and path.resolve() == path
    except (OSError, ValueError, RuntimeError):
        canonical = False
    if not canonical:
        raise A2ARouteRefusal("a2a_control_config_invalid:control_socket")
    return path


def _parse_abs_path(value: object, field_name: str) -> Path:
    if isinstance(value, Path):
        text = str(value)
        path = value
    elif isinstance(value, str):
        text = value
        path = Path(value)
    else:
        raise A2ARouteRefusal(f"a2a_control_config_invalid:{field_name}")
    if not text or "\x00" in text or not path.is_absolute() or ".." in path.parts:
        raise A2ARouteRefusal(f"a2a_control_config_invalid:{field_name}")
    return path


def _parse_public_key(value: object) -> Ed25519PublicKey:
    if isinstance(value, Ed25519PublicKey):
        return value
    if not isinstance(value, str) or not _BASE64URL_ED25519.fullmatch(value):
        raise A2ARouteRefusal("a2a_control_config_invalid:export_public_key")
    padded = value if len(value) == 44 else value + "="
    try:
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        if len(raw) != 32 or base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=") != value.rstrip("="):
            raise ValueError("non-canonical base64url Ed25519 public key")
        return Ed25519PublicKey.from_public_bytes(raw)
    except (binascii.Error, ValueError):
        raise A2ARouteRefusal("a2a_control_config_invalid:export_public_key") from None


def _parse_timeout(value: object, field_name: str) -> float:
    if (
        not isinstance(value, (int, float))
        or type(value) not in (int, float)
        or not 0 < value <= _MAX_TIMEOUT_SECONDS[field_name]
    ):
        raise A2ARouteRefusal(f"a2a_control_config_invalid:{field_name}")
    return float(value)


def _parse_route_profile(model_key: object, raw_profile: object) -> RouteProfile:
    if not isinstance(model_key, str) or not model_key:
        raise A2ARouteRefusal("a2a_control_config_invalid:routes")
    if isinstance(raw_profile, RouteProfile):
        if raw_profile.model != model_key:
            raise A2ARouteRefusal("a2a_control_config_invalid:routes")
        return raw_profile
    if not isinstance(raw_profile, Mapping) or set(raw_profile) - _ROUTE_PROFILE_FIELDS:
        raise A2ARouteRefusal("a2a_control_config_invalid:routes")
    converted = dict(raw_profile)
    for field_name in _ROUTE_TUPLE_FIELDS:
        if field_name in converted and converted[field_name] is not None:
            entry = converted[field_name]
            if not isinstance(entry, (list, tuple)):
                raise A2ARouteRefusal("a2a_control_config_invalid:routes")
            converted[field_name] = tuple(entry)
    try:
        profile = RouteProfile(**converted)
    except (TypeError, ValueError, GatewayRefusal):
        raise A2ARouteRefusal("a2a_control_config_invalid:routes") from None
    if profile.model != model_key:
        raise A2ARouteRefusal("a2a_control_config_invalid:routes")
    return profile


def _parse_routes(value: object) -> Mapping[str, Mapping[str, RouteProfile]]:
    if not isinstance(value, Mapping) or not value:
        raise A2ARouteRefusal("a2a_control_config_invalid:routes")
    parsed: dict[str, Mapping[str, RouteProfile]] = {}
    for backend, raw_models in value.items():
        if not isinstance(backend, str) or not a2a._BACKEND_NAME.fullmatch(backend):
            raise A2ARouteRefusal("a2a_control_config_invalid:routes")
        if not isinstance(raw_models, Mapping) or not raw_models:
            raise A2ARouteRefusal("a2a_control_config_invalid:routes")
        models = {model: _parse_route_profile(model, raw_profile) for model, raw_profile in raw_models.items()}
        parsed[backend] = MappingProxyType(models)
    return MappingProxyType(parsed)


@dataclass(frozen=True, slots=True, repr=False)
class A2AControlSettings:
    """Validated Variant B control configuration loaded from ``WORKBAY_A2A_CONTROL_CONFIG``."""

    schema_version: int
    control_socket: Path
    export_repo: Path
    quarantine_root: Path
    repo: str
    export_public_key: Ed25519PublicKey
    routes: Mapping[str, Mapping[str, RouteProfile]]
    attempt_ttl_seconds: float = _DEFAULT_ATTEMPT_TTL_SECONDS
    control_timeout_seconds: float = _DEFAULT_CONTROL_TIMEOUT_SECONDS

    def __post_init__(self) -> None:
        if type(self.schema_version) is not int or self.schema_version != _SCHEMA_VERSION:
            raise A2ARouteRefusal("a2a_control_config_invalid:schema_version")
        object.__setattr__(self, "control_socket", _parse_control_socket(self.control_socket))
        object.__setattr__(self, "export_repo", _parse_abs_path(self.export_repo, "export_repo"))
        object.__setattr__(self, "quarantine_root", _parse_abs_path(self.quarantine_root, "quarantine_root"))
        if not isinstance(self.repo, str) or not a2a._ID.fullmatch(self.repo):
            raise A2ARouteRefusal("a2a_control_config_invalid:repo")
        object.__setattr__(self, "export_public_key", _parse_public_key(self.export_public_key))
        object.__setattr__(self, "routes", _parse_routes(self.routes))
        object.__setattr__(self, "attempt_ttl_seconds", _parse_timeout(self.attempt_ttl_seconds, "attempt_ttl_seconds"))
        object.__setattr__(
            self, "control_timeout_seconds", _parse_timeout(self.control_timeout_seconds, "control_timeout_seconds")
        )

    def __repr__(self) -> str:
        # Never expose values loaded from the control configuration file.
        return f"{type(self).__name__}(...)"

    def route_for(self, backend: object, model: object) -> RouteProfile | None:
        if not isinstance(backend, str) or not isinstance(model, str):
            return None
        models = self.routes.get(backend)
        return None if models is None else models.get(model)

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> Self | None:
        raw_path = env.get(_CONTROL_CONFIG_ENV)
        if raw_path in (None, ""):
            return None
        data = _read_control_config_json(raw_path)
        schema_version = data.get("schema_version")
        if type(schema_version) is not int or schema_version != _SCHEMA_VERSION:
            raise A2ARouteRefusal("a2a_control_config_invalid:schema_version")
        if set(data) - _CONFIG_FIELDS:
            raise A2ARouteRefusal("a2a_control_config_invalid:unknown_field")
        control_socket = _parse_control_socket(data.get("control_socket"))
        export_repo = _parse_abs_path(data.get("export_repo"), "export_repo")
        quarantine_root = _parse_abs_path(data.get("quarantine_root"), "quarantine_root")
        repo = data.get("repo")
        if not isinstance(repo, str) or not a2a._ID.fullmatch(repo):
            raise A2ARouteRefusal("a2a_control_config_invalid:repo")
        export_public_key = _parse_public_key(data.get("export_public_key"))
        if "routes" not in data:
            raise A2ARouteRefusal("a2a_control_config_invalid:routes")
        routes = _parse_routes(data["routes"])
        attempt_ttl_seconds = (
            _parse_timeout(data["attempt_ttl_seconds"], "attempt_ttl_seconds")
            if "attempt_ttl_seconds" in data
            else _DEFAULT_ATTEMPT_TTL_SECONDS
        )
        control_timeout_seconds = (
            _parse_timeout(data["control_timeout_seconds"], "control_timeout_seconds")
            if "control_timeout_seconds" in data
            else _DEFAULT_CONTROL_TIMEOUT_SECONDS
        )
        return cls(
            schema_version=schema_version,
            control_socket=control_socket,
            export_repo=export_repo,
            quarantine_root=quarantine_root,
            repo=repo,
            export_public_key=export_public_key,
            routes=routes,
            attempt_ttl_seconds=attempt_ttl_seconds,
            control_timeout_seconds=control_timeout_seconds,
        )


@dataclass(frozen=True, slots=True)
class A2ASlotGrant:
    """One reserved execution slot and its isolated workspace and cgroup paths."""

    lease: SlotLease
    workspace: Path
    cgroup: Path
    disabled_hooks: Path | None = None
    client_factory: Callable[..., A2AClient] | None = field(default=None, repr=False)


class A2ASlotSource(Protocol):
    """Reserve and release one Variant B execution slot for a single attempt."""

    def reserve(
        self,
        *,
        attempt_id: str,
        base_commit: str,
        version_tuple_sha256: str,
        deadline: float,
    ) -> A2ASlotGrant: ...

    def release(self, grant: A2ASlotGrant) -> None: ...


def _git_env() -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(
        GIT_CONFIG_NOSYSTEM="1",
        GIT_CONFIG_GLOBAL=os.devnull,
        GIT_OPTIONAL_LOCKS="0",
        GIT_NO_REPLACE_OBJECTS="1",
        GIT_TERMINAL_PROMPT="0",
        LC_ALL="C",
    )
    return env


def _run_git(worktree: Path, *args: str, deadline: float) -> subprocess.CompletedProcess[bytes]:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise A2ARouteRefusal("a2a_worktree_unreadable")
    try:
        return subprocess.run(  # noqa: S603, S607 - fixed git invocation without shell
            ["git", "-C", str(worktree), "-c", "core.fsmonitor=false", *args],
            env=_git_env(),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
            timeout=remaining,
        )
    except (OSError, subprocess.SubprocessError, OverflowError, ValueError):
        raise A2ARouteRefusal("a2a_worktree_unreadable") from None


def _inspect_clean_worktree(worktree: Path, *, timeout_seconds: float) -> str:
    if not isinstance(worktree, Path) or not worktree.is_dir():
        raise A2ARouteRefusal("a2a_worktree_unreadable")
    deadline = time.monotonic() + timeout_seconds
    head_proc = _run_git(worktree, "rev-parse", "--verify", "HEAD^{commit}", deadline=deadline)
    if head_proc.returncode != 0:
        raise A2ARouteRefusal("a2a_worktree_unreadable")
    try:
        base_commit = head_proc.stdout.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise A2ARouteRefusal("a2a_worktree_unreadable") from None
    if not _matches(base_commit, cas._OID):
        raise A2ARouteRefusal("a2a_worktree_unreadable")
    status_proc = _run_git(
        worktree,
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        "--ignore-submodules=none",
        deadline=deadline,
    )
    if status_proc.returncode != 0:
        raise A2ARouteRefusal("a2a_worktree_unreadable")
    if status_proc.stdout:
        raise A2ARouteRefusal("a2a_worktree_not_clean")
    return base_commit


class _SlotClient:
    """Keep foreign property failures out of pre-send dispatch evidence."""

    def __init__(self, client: A2AClient) -> None:
        self._client = client

    @property
    def endpoint(self) -> str:
        try:
            return self._client.endpoint
        except Exception:
            raise A2ARouteRefusal("a2a_slot_client_failed") from None

    @property
    def pin(self) -> A2APeerPin:
        try:
            return self._client.pin
        except Exception:
            raise A2ARouteRefusal("a2a_slot_client_failed") from None

    @property
    def timeout(self) -> float:
        try:
            return self._client.timeout
        except Exception:
            raise A2ARouteRefusal("a2a_slot_client_failed") from None

    @timeout.setter
    def timeout(self, value: float) -> None:
        try:
            self._client.timeout = value
        except Exception:
            raise A2ARouteRefusal("a2a_slot_client_failed") from None

    @property
    def send(self):
        return self._client.send

    @property
    def get_task(self):
        return self._client.get_task

    @property
    def close(self):
        return self._client.close


def _slot_client_factory(
    factory: Callable[..., A2AClient] | None,
) -> Callable[[int, str, A2APeerPin], A2AClient] | None:
    if factory is None:
        return None
    if not callable(factory):
        raise A2ARouteRefusal("a2a_slot_lease_mismatch")
    accepts_slot = True
    try:
        signature(factory).bind(0, "", None)
    except (TypeError, ValueError):
        try:
            signature(factory).bind("", None)
        except (TypeError, ValueError):
            pass  # Preserve the three-argument default for opaque callables.
        else:
            accepts_slot = False

    def create(slot: int, endpoint: str, pin: A2APeerPin) -> A2AClient:
        client = None
        try:
            client = factory(slot, endpoint, pin) if accepts_slot else factory(endpoint, pin)
            if client is None:
                return client
            # Distinguish an absent peer field from a failing descriptor on the first probe.
            missing = object()
            for name in ("endpoint", "pin"):
                try:
                    getattr(client, name)
                except AttributeError:
                    if getattr_static(client, name, missing) is not missing:
                        raise
                    break
            else:
                return cast(A2AClient, _SlotClient(client))
        except Exception:
            reason = "a2a_slot_client_failed"
        else:
            reason = "a2a_prepared_peer_mismatch"

        if client is not None:
            with suppress(Exception):
                close = getattr(client, "close", None)
                if callable(close):
                    close()
        raise A2ARouteRefusal(reason) from None

    return create


class LeasedControlPreparer:
    """Single-dispatch Variant B preparer and verified writer artifact collector."""

    def __init__(
        self,
        *,
        settings: A2AControlSettings,
        slot_source: A2ASlotSource,
        backend: str,
        model: str,
        profile: RouteProfile,
        turn_sha256: str,
        identity: ExpectedA2AIdentity,
        job_id: str,
        dispatch_config: A2ADispatchConfig,
        envelope: a2a.A2ATaskEnvelope,
        base_commit: str,
    ) -> None:
        self._settings = settings
        self._slot_source = slot_source
        self._backend = backend
        self._model = model
        self._profile = profile
        self._turn_sha256 = turn_sha256
        self._identity = identity
        self._job_id = job_id
        self._dispatch_config = dispatch_config
        self._envelope = envelope
        self._base_commit = base_commit
        self._lock = Lock()
        self._prepare_started = False
        self._grant: A2ASlotGrant | None = None
        self._slot_released = False
        self._control_preparer: VariantBControlPreparer | None = None
        self._prepared: PreparedA2AAttempt | None = None

    @classmethod
    def for_dispatch(
        cls,
        settings: A2AControlSettings,
        slot_source: A2ASlotSource,
        *,
        backend: str,
        model: str,
        turn: TurnInput,
        worktree: Path,
        orchestrator_root: Path,
        identity: ExpectedA2AIdentity,
        dispatch_config: A2ADispatchConfig,
    ) -> Self:
        if isinstance(identity, ExpectedA2AIdentity) and identity.role in _GATE_OR_REVIEW_ROLES:
            raise A2ARouteRefusal("a2a_gate_route_unavailable")
        if (
            not isinstance(identity, ExpectedA2AIdentity)
            or not isinstance(identity.job_id, str)
            or not identity.job_id.strip()
            or not isinstance(identity.task_ref, str)
            or not identity.task_ref.strip()
            or not isinstance(identity.lane_id, str)
            or not identity.lane_id.strip()
            or not isinstance(identity.subject_branch, str)
            or not identity.subject_branch.strip()
            or not isinstance(identity.role, str)
            or identity.role != "writer"
            or type(identity.attempt) is not int
            or identity.attempt < 0
        ):
            raise A2ARouteRefusal("a2a_expected_identity_required")

        profile = settings.route_for(backend, model)
        if profile is None:
            raise A2ARouteRefusal("a2a_control_route_missing")

        located = _read_manifest_lane(orchestrator_root, identity.task_ref, identity.lane_id)
        if located is None:
            raise A2ARouteRefusal("a2a_lane_manifest_missing")
        manifest, lane = located

        owned = review_ratchet._owned_roots(lane.get("owned_paths"))
        if owned is None:
            raise A2ARouteRefusal("a2a_lane_owned_paths_invalid")

        integration_branch = review_ratchet._manifest_integration(manifest)
        try:
            if not isinstance(turn, TurnInput):
                raise ValueError("turn must be TurnInput")
            turn_sha256 = turn.sha256
            brief = a2a.A2ABriefArtifact(identity.job_id, turn.prompt)
            envelope = a2a.A2ATaskEnvelope(
                task_ref=identity.task_ref,
                lane_id=identity.lane_id,
                subject_branch=identity.subject_branch,
                integration_branch=integration_branch,
                owned_paths=tuple(owned),
                brief_artifact=brief,
            )
        except (TypeError, ValueError, RecursionError):
            raise A2ARouteRefusal("a2a_dispatch_envelope_invalid") from None

        if not isinstance(worktree, Path):
            raise A2ARouteRefusal("a2a_worktree_unreadable")
        try:
            quarantine_resolved = settings.quarantine_root.resolve()
            worktree_resolved = worktree.resolve()
        except (OSError, RuntimeError, ValueError):
            raise A2ARouteRefusal("a2a_worktree_unreadable") from None
        if quarantine_resolved.is_relative_to(worktree_resolved):
            raise A2ARouteRefusal("a2a_quarantine_overlaps_worktree")

        base_commit = _inspect_clean_worktree(
            worktree,
            timeout_seconds=settings.control_timeout_seconds,
        )

        return cls(
            settings=settings,
            slot_source=slot_source,
            backend=backend,
            model=model,
            profile=profile,
            turn_sha256=turn_sha256,
            identity=identity,
            job_id=identity.job_id,
            dispatch_config=dispatch_config,
            envelope=envelope,
            base_commit=base_commit,
        )

    def _lease_matches(self, lease: object) -> bool:
        if not isinstance(lease, SlotLease):
            return False
        uids: object = lease.uids
        if not isinstance(uids, SlotUIDs):
            return False
        slot = uids.slot
        if type(slot) is not int or not 0 <= slot < SLOT_COUNT:
            return False
        return (
            uids == slot_uids(slot)
            and lease.attempt_id == self._job_id
            and lease.version_tuple_sha256 == self._dispatch_config.pin.version_tuple_sha256
            and type(lease.generation) is int
            and lease.generation >= 1
        )

    def _release_slot_once(self, *, after_refusal: str | None) -> None:
        with self._lock:
            if self._slot_released or self._grant is None:
                return
            # Never retry a failed release because the slot may already have been returned.
            self._slot_released = True
            grant = self._grant
        try:
            self._slot_source.release(grant)
        except Exception as exc:  # noqa: BLE001 - slot cleanup must preserve original refusal without leaking text
            if after_refusal is not None:
                _LOG.warning("A2A slot release failed after %s (%s)", after_refusal, type(exc).__name__)
                return
            _LOG.warning("A2A slot release failed after fence (%s)", type(exc).__name__)
            raise

    def prepare(
        self,
        dispatch: CanaryDispatch,
        lease: a2a.CanarySlotLease,
        promotion: PromotionIdentity,
        *,
        expected_identity: ExpectedA2AIdentity | None = None,
    ) -> PreparedA2AAttempt:
        if expected_identity != self._identity or dispatch.backend != self._backend or dispatch.model != self._model:
            raise A2ARouteRefusal("a2a_control_identity_mismatch")
        with self._lock:
            if self._prepare_started:
                raise A2ARouteRefusal("a2a_control_plan_already_prepared")
            self._prepare_started = True

        deadline = time.monotonic() + self._settings.control_timeout_seconds
        try:
            grant = self._slot_source.reserve(
                attempt_id=self._job_id,
                base_commit=self._base_commit,
                version_tuple_sha256=self._dispatch_config.pin.version_tuple_sha256,
                deadline=deadline,
            )
        except A2ARouteRefusal as exc:
            raise A2ARouteRefusal(_slot_reserve_refusal_reason(exc)) from None
        except Exception:
            raise A2ARouteRefusal("a2a_slot_lease_failed") from None

        if not isinstance(grant, A2ASlotGrant):
            raise A2ARouteRefusal("a2a_slot_lease_mismatch")
        with self._lock:
            self._grant = grant

        if not self._lease_matches(grant.lease):
            self._release_slot_once(after_refusal="a2a_slot_lease_mismatch")
            raise A2ARouteRefusal("a2a_slot_lease_mismatch")

        try:
            client_factory = _slot_client_factory(grant.client_factory)
            config = VariantBControlConfig(
                control_socket=self._settings.control_socket,
                endpoint=self._dispatch_config.endpoint,
                pin=self._dispatch_config.pin,
                profile=self._profile,
                slot=grant.lease.uids.slot,
                workspace=grant.workspace,
                cgroup=grant.cgroup,
                disabled_hooks=grant.disabled_hooks,
                attempt_ttl_seconds=self._settings.attempt_ttl_seconds,
                control_timeout_seconds=self._settings.control_timeout_seconds,
                owned_paths=self._envelope.owned_paths,
                base_commit=self._base_commit,
                backend=self._backend,
                credential=dispatch.credential,
                execution_transport=self._dispatch_config.policy.execution_transport,
                binary_sha256=dispatch.binary_sha256,
                pinned_binary_sha256=dispatch.pinned_binary_sha256,
                native_lease=grant.lease,
                repo=self._settings.repo,
                launch_input_sha256=self._turn_sha256,
                envelope=self._envelope,
                export_repo=self._settings.export_repo,
                export_base=self._base_commit,
            )
            control_preparer = VariantBControlPreparer(config, slot_client_factory=client_factory)
        except A2ARouteRefusal as exc:
            self._release_slot_once(after_refusal=exc.reason)
            raise
        except Exception as exc:
            self._release_slot_once(after_refusal=type(exc).__name__)
            raise

        try:
            prepared = control_preparer.prepare(
                dispatch,
                lease,
                promotion,
                expected_identity=expected_identity,
            )
        except A2ARouteRefusal as exc:
            self._release_slot_once(after_refusal=exc.reason)
            raise
        except A2ADispatchUncertainOrFailed as exc:
            if not exc.uncertain:
                self._release_slot_once(after_refusal=exc.reason)
            raise
        # Any other exception from control_preparer.prepare may happen after the
        # request has left the process; retain the slot (AGT-10, CON-11).

        with self._lock:
            self._control_preparer = control_preparer
            self._prepared = prepared
        return prepared

    def collect(
        self,
        prepared: PreparedA2AAttempt,
        terminal_task: a2a.A2ATask,
        worktree_path: Path,
    ) -> CollectedA2AWriterResult:
        with self._lock:
            control_preparer = self._control_preparer
            grant = self._grant
            expected = self._prepared
        if control_preparer is None or grant is None or expected is None:
            raise A2ARouteRefusal("a2a_control_plan_missing")
        collector = QuarantineWriterArtifactCollector(
            self._settings.export_repo,
            self._settings.quarantine_root,
            self._settings.export_public_key,
            self._base_commit,
            grant.lease.generation,
            preparer=control_preparer,
        )
        return collector.collect(prepared, terminal_task, worktree_path)

    def release(self, prepared: PreparedA2AAttempt, *, collected: bool) -> dict[str, Any]:
        with self._lock:
            control_preparer = self._control_preparer
            expected = self._prepared
        if control_preparer is None or expected is None or prepared.scope != expected.scope:
            raise A2ARouteRefusal("a2a_control_plan_missing")
        reply_obj: object = control_preparer.release(prepared, collected=collected)
        if not isinstance(reply_obj, Mapping) or not _matches(reply_obj.get("fence_sha256"), a2a._SHA256):
            raise A2ARouteRefusal("a2a_control_fence_invalid")
        reply = dict(reply_obj)
        with self._lock:
            self._prepared = None
        self._release_slot_once(after_refusal=None)
        return reply
