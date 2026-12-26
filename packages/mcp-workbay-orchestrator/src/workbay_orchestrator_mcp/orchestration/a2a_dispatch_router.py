"""Route an opt-in canary turn over its sealed transport through the pinned Variant B peer.

The ledger owns admission and completion credit. SSH fallback requires caller
budget and resolved preparation custody, and stops when the adapter invokes send.
After that, only terminal evidence can settle the lease and ambiguous outcomes
belong to reconciliation.
"""

from __future__ import annotations

import logging
import math
import os
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
from inspect import signature
from pathlib import Path
from types import MappingProxyType
from typing import Any, NoReturn, Protocol, Self, cast

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .a2a_backend_adapter import (
    _GATE_ROLES,
    _TERMINAL,
    A2A_EGRESS_GATEWAY_TRANSPORT,
    A2A_REMOTE_ROUTE,
    AGY_REMOTE_BACKEND,
    API_KEY_CREDENTIAL,
    DETACHED_SSH_ROUTE,
    OAUTH_SUBSCRIPTION_CREDENTIAL,
    OFFICIAL_BINARY_TRANSPORT,
    A2AClient,
    A2APeerPin,
    A2ARemoteBackendAdapter,
    A2ARouteRefusal,
    A2ATask,
    A2ATaskEnvelope,
    CanarySlotLease,
    GateVerification,
    TurnInput,
)
from .a2a_egress_gateway import AttemptScope, RouteProfile
from .a2a_p1_canary_deploy import (
    CanaryAdmissionLedger,
    CanaryCohortPolicy,
    CanaryController,
    CanaryDispatch,
    PromotionIdentity,
    _load_policy,
    _transport_evidence,
    _verified_execution_digest,
    load_trusted_keys,
)
from .backend_adapter import BackendResult

_LOG = logging.getLogger(__name__)
_MISSING = object()
_BUDGET_EXPIRED = "a2a_budget_expired"
_NOT_CONFIGURED = "a2a_canary_not_configured"
_LEDGER_DIR = "WORKBAY_A2A_CANARY_LEDGER_DIR"
_COHORT_CONFIG = "WORKBAY_A2A_COHORT_CONFIG"
_ENDPOINT = "WORKBAY_A2A_ENDPOINT"
_SERVER_ID = "WORKBAY_A2A_SERVER_ID"
_VERSION_TUPLE = "WORKBAY_A2A_VERSION_TUPLE_SHA256"
_LAUNCHER_KEYS = "WORKBAY_A2A_LAUNCHER_KEYS_FILE"
_CONFIG_ERRORS = (OSError, ValueError, TypeError, OverflowError, RecursionError)


def _required_setting(env: Mapping[str, str], name: str) -> str:
    value = env.get(name)
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        raise A2ARouteRefusal(f"a2a_canary_config_invalid:{name}")
    return value


@dataclass(frozen=True, slots=True)
class A2ADispatchConfig:
    ledger_dir: Path
    policy: CanaryCohortPolicy
    endpoint: str
    pin: A2APeerPin
    launcher_public_keys: Mapping[str, Ed25519PublicKey]

    @classmethod
    def from_env(cls, env: Mapping[str, str] = os.environ) -> Self | None:
        """Load the opt-in and raise a typed refusal for incomplete configuration."""
        if env.get(_LEDGER_DIR) in (None, ""):
            return None
        ledger_dir = Path(_required_setting(env, _LEDGER_DIR))
        endpoint = _required_setting(env, _ENDPOINT)
        server_id = _required_setting(env, _SERVER_ID)
        version_tuple = _required_setting(env, _VERSION_TUPLE)
        policy_path = Path(_required_setting(env, _COHORT_CONFIG))
        keys_path = Path(_required_setting(env, _LAUNCHER_KEYS))
        try:
            pin = A2APeerPin(server_id, version_tuple)
        except ValueError:
            raise A2ARouteRefusal(f"a2a_canary_config_invalid:{_SERVER_ID},{_VERSION_TUPLE}") from None
        try:
            policy = _load_policy(policy_path)
        except _CONFIG_ERRORS:
            raise A2ARouteRefusal(f"a2a_canary_config_invalid:{_COHORT_CONFIG}") from None
        try:
            keys = load_trusted_keys(keys_path)
        except _CONFIG_ERRORS:
            raise A2ARouteRefusal(f"a2a_canary_config_invalid:{_LAUNCHER_KEYS}") from None
        return cls(ledger_dir, policy, endpoint, pin, keys)


@dataclass(frozen=True, slots=True)
class ExpectedA2AIdentity:
    """The dispatch caller's authoritative attempt identity."""

    job_id: str | None = None
    task_ref: str | None = None
    lane_id: str | None = None
    attempt: int | None = None
    subject_branch: str | None = None
    role: str | None = None


@dataclass(frozen=True, slots=True)
class PreparedA2AAttempt:
    """A validated grant candidate with an optional slot-principal client factory."""

    scope: AttemptScope
    bearer: str = field(repr=False)
    endpoint: str
    pin: A2APeerPin
    profile: RouteProfile
    envelope: A2ATaskEnvelope | None
    gate: GateVerification | None = None
    client_factory: Callable[[str, A2APeerPin], A2AClient] | None = field(default=None, repr=False, kw_only=True)
    execution_transport: str = field(default=A2A_EGRESS_GATEWAY_TRANSPORT, kw_only=True)


class A2AAttemptPreparer(Protocol):
    """Provision a fresh scoped grant for this lease without submitting a turn.

    Preparers can accept the expected_identity keyword for caller-supplied
    identity. The preparer owns partial-grant cleanup if prepare raises and
    can provide release(prepared, *, collected) for definitive outcomes.
    The router calls that hook after durable credit when collected is true.
    """

    def prepare(
        self, dispatch: CanaryDispatch, lease: CanarySlotLease, promotion: PromotionIdentity
    ) -> PreparedA2AAttempt: ...


@dataclass(frozen=True, slots=True)
class CollectedA2AWriterResult:
    changed_files: tuple[str, ...]
    commit_sha: str | None = None
    evidence: Mapping[str, Any] = field(default_factory=dict)


class A2AWriterArtifactCollector(Protocol):
    """Verify the writer export for this attempt and apply it to the local worktree."""

    def collect(
        self, prepared: PreparedA2AAttempt, terminal_task: A2ATask, worktree_path: Path
    ) -> CollectedA2AWriterResult: ...


@dataclass(frozen=True, slots=True)
class A2ADispatchOutcome:
    route: str
    reason: str
    fallback_allowed: bool
    result: BackendResult | None = None


class A2ADispatchUncertainOrFailed(RuntimeError):
    """A dispatch failure or uncertain outcome that stops SSH fallback.

    ``pre_send`` records proof that dispatch stopped before send started.
    ``task_id`` carries a peer task identifier when one is available.
    """

    fallback_allowed = False

    def __init__(
        self,
        reason: str,
        *,
        lease_id: str = "",
        uncertain: bool,
        task_id: str | None = None,
        pre_send: bool = False,
        execution_transport: str | None = None,
        egress_gateway_attested: bool | None = None,
        version_tuple_sha256: str | None = None,
        attempt_evidence: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(f"{reason} (canary lease {lease_id})" if lease_id else reason)
        self.reason = reason
        self.lease_id = lease_id
        self.uncertain = uncertain
        self.task_id = task_id if isinstance(task_id, str) and task_id else None
        self.pre_send = bool(pre_send)
        self.attempt_evidence: dict[str, Any] = {} if attempt_evidence is None else dict(attempt_evidence)
        for key, value in (
            ("a2a_execution_transport", execution_transport),
            ("egress_gateway_attested", egress_gateway_attested),
            ("a2a_version_tuple_sha256", version_tuple_sha256),
        ):
            if value is not None:
                self.attempt_evidence[key] = value
        self.execution_transport = self.attempt_evidence.get("a2a_execution_transport")
        self.egress_gateway_attested = self.attempt_evidence.get("egress_gateway_attested")
        self.version_tuple_sha256 = self.attempt_evidence.get("a2a_version_tuple_sha256")
        if self.attempt_evidence:
            if lease_id:
                self.attempt_evidence.setdefault("a2a_lease_id", lease_id)
            if self.task_id is not None:
                self.attempt_evidence["a2a_task_id"] = self.task_id
            self.attempt_evidence.setdefault("a2a_outcome", "uncertain" if uncertain else "failed")
            self.attempt_evidence["reason"] = reason


def _release_failed_lease(
    ledger: CanaryAdmissionLedger, lease: CanarySlotLease, failure: A2ADispatchUncertainOrFailed,
) -> bool:
    # Gateway ledgers must remain readable by the v0.2.9 rollback reader.
    if failure.execution_transport == OFFICIAL_BINARY_TRANSPORT and failure.version_tuple_sha256 is not None:
        return ledger.release_failed_lease_id(lease.lease_id, backend=lease.backend, attempt_evidence=failure.attempt_evidence)
    return ledger.release_failed_lease_id(lease.lease_id, backend=lease.backend)


def _uncertain_dispatch_failure(
    ledger: CanaryAdmissionLedger,
    reason: str,
    *,
    lease_id: str,
    task_id: str | None,
    attempt_evidence: Mapping[str, Any],
    pre_send: bool = False,
) -> A2ADispatchUncertainOrFailed:
    failure = A2ADispatchUncertainOrFailed(
        reason, lease_id=lease_id, uncertain=True, task_id=task_id, pre_send=pre_send, attempt_evidence=attempt_evidence,
    )
    if failure.execution_transport != OFFICIAL_BINARY_TRANSPORT:
        return failure
    try:
        ledger.record_attempt_failure(lease_id, attempt_evidence=failure.attempt_evidence)
    except _CONFIG_ERRORS:
        _LOG.warning("A2A could not record outcome metadata for held lease %s", lease_id)
    return failure


class _TrackedDispatchClient:
    """Observe the adapter's first send and the last reply from the pinned peer."""

    def __init__(self, client: A2AClient, *, endpoint: str, pin: A2APeerPin) -> None:
        self._client = client
        self.endpoint = endpoint
        self.pin = pin
        self.send_started = False
        self.last_task: A2ATask | None = None

    @property
    def timeout(self) -> float:
        return self._client.timeout

    @timeout.setter
    def timeout(self, timeout: float) -> None:
        self._client.timeout = timeout

    def send(self, scope: AttemptScope, turn: TurnInput, *, bearer: str, deadline: float | None = None) -> A2ATask:
        self.send_started = True
        task = self._client.send(scope, turn, bearer=bearer, deadline=deadline)
        self.last_task = task
        return task

    def get_task(self, scope: AttemptScope, task_id: str, *, bearer: str, deadline: float | None = None) -> A2ATask:
        task = self._client.get_task(scope, task_id, bearer=bearer, deadline=deadline)
        self.last_task = task
        return task


class _DispatchClient(_TrackedDispatchClient):
    def __init__(self, endpoint: str, *, pin: A2APeerPin) -> None:
        client = A2AClient(endpoint, pin=pin)
        if client._socket_path is not None:
            path = str(client._socket_path)
            if "\x00" in path:
                raise ValueError("invalid A2A Unix socket path")
            # Linux sun_path has 108 bytes including the terminating NUL.
            if len(path.encode("utf-8")) > 107:
                raise A2ARouteRefusal("a2a_endpoint_unix_path_too_long")
        super().__init__(client, endpoint=endpoint, pin=pin)


def _reason(exc: Exception, default: str) -> str:
    return exc.reason if isinstance(exc, A2ARouteRefusal) else default


def _matches_identity(prepared: PreparedA2AAttempt, expected: ExpectedA2AIdentity) -> bool:
    scope, envelope = prepared.scope, prepared.envelope
    if envelope is not None and expected.lane_id not in (None, envelope.lane_id):
        return False
    pairs = (
        (expected.job_id, scope.job_id),
        (expected.lane_id, scope.lane_id),
        (expected.attempt, scope.attempt),
        (expected.role, scope.role),
        (expected.task_ref, None if envelope is None else envelope.task_ref),
        (expected.subject_branch, None if envelope is None else envelope.subject_branch),
    )
    return all(required is None or required == actual for required, actual in pairs)


class A2ACanaryDispatchRouter:
    """Admit, submit and settle one canary attempt, or report a safe SSH route."""

    def __init__(
        self,
        config: A2ADispatchConfig | None,
        preparer: A2AAttemptPreparer,
        *,
        disabled_reason: str = _NOT_CONFIGURED,
        writer_collector: A2AWriterArtifactCollector | None = None,
        require_writer_collection: bool = False,
        client_factory: Callable[[str, A2APeerPin, PreparedA2AAttempt], A2AClient] | None = None,
    ) -> None:
        self._config = config
        self._preparer = preparer
        self._disabled_reason = disabled_reason
        self._writer_collector = writer_collector
        self._require_writer_collection = require_writer_collection
        self._client_factory = client_factory

    @classmethod
    def from_env(
        cls,
        preparer: A2AAttemptPreparer,
        *,
        env: Mapping[str, str] = os.environ,
        writer_collector: A2AWriterArtifactCollector | None = None,
        require_writer_collection: bool = False,
        client_factory: Callable[[str, A2APeerPin, PreparedA2AAttempt], A2AClient] | None = None,
    ) -> Self:
        """Keep malformed opt-ins on SSH with a diagnostic that omits input values."""
        disabled_reason = _NOT_CONFIGURED
        try:
            config = A2ADispatchConfig.from_env(env)
        except A2ARouteRefusal as exc:
            config, disabled_reason = None, exc.reason
        return cls(
            config,
            preparer,
            disabled_reason=disabled_reason,
            writer_collector=writer_collector,
            require_writer_collection=require_writer_collection,
            client_factory=client_factory,
        )

    def try_dispatch(
        self,
        dispatch: CanaryDispatch,
        prompt: str,
        schema: dict[str, Any],
        worktree_path: Path,
        *,
        owner_pid: int | None = None,
        reasoning_effort: str | None = None,
        expected_identity: ExpectedA2AIdentity | None = None,
        timeout: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        writer_collector: A2AWriterArtifactCollector | None = None,
        require_writer_collection: bool = False,
    ) -> A2ADispatchOutcome:
        if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
            raise A2ARouteRefusal(_BUDGET_EXPIRED)
        deadline = clock() + timeout if timeout is not None else None
        attempt_evidence: Mapping[str, Any] | None = None

        def fallback(reason: str, *, lease: CanarySlotLease | None = None) -> A2ADispatchOutcome:
            if deadline is not None and (reason == _BUDGET_EXPIRED or clock() >= deadline):
                if lease is None:
                    raise A2ARouteRefusal(_BUDGET_EXPIRED) from None
                raise A2ADispatchUncertainOrFailed(
                    _BUDGET_EXPIRED, lease_id=lease.lease_id, uncertain=False, pre_send=True, attempt_evidence=attempt_evidence,
                ) from None
            return A2ADispatchOutcome(DETACHED_SSH_ROUTE, reason, fallback_allowed=True)

        config = self._config
        if config is None:
            return fallback(self._disabled_reason)
        execution_transport = config.policy.execution_transport
        if execution_transport == OFFICIAL_BINARY_TRANSPORT:
            if dispatch.credential != OAUTH_SUBSCRIPTION_CREDENTIAL:
                return fallback("official_binary_requires_oauth_subscription")
            if expected_identity is not None and expected_identity.role in _GATE_ROLES:
                return fallback("official_binary_gate_attestation_unsupported")
        elif dispatch.backend == AGY_REMOTE_BACKEND or dispatch.credential != API_KEY_CREDENTIAL:
            return fallback("agy_oauth_egress_gateway_forbidden")

        # Constructing the client is a local syntax check before any ledger I/O.
        try:
            client: _TrackedDispatchClient = _DispatchClient(config.endpoint, pin=config.pin)
        except ValueError as exc:
            return fallback(_reason(exc, f"a2a_canary_config_invalid:{_ENDPOINT}"))

        try:
            controller = CanaryController(
                config.ledger_dir, config.policy, launcher_public_keys=config.launcher_public_keys
            )
            decision = controller.route(dispatch, owner_pid=owner_pid)
        except _CONFIG_ERRORS as exc:
            return fallback(_reason(exc, "a2a_canary_admission_unavailable"))
        lease = decision.lease
        if decision.route != A2A_REMOTE_ROUTE or lease is None:
            return fallback(decision.reason)

        ledger = controller.ledger
        try:
            promotion = ledger.mark_lease_uncertain(lease)
        except Exception as exc:
            reason = _reason(exc, "a2a_lease_mark_failed")
            snapshot = _transport_evidence(lease.lease_id, execution_transport)
            if execution_transport == OFFICIAL_BINARY_TRANSPORT:
                with suppress(*_CONFIG_ERRORS):
                    snapshot = ledger.attempt_evidence(lease.lease_id) or snapshot
            attempt_evidence = MappingProxyType(snapshot)
            failure = A2ADispatchUncertainOrFailed(
                reason, lease_id=lease.lease_id, uncertain=False, pre_send=True, attempt_evidence=attempt_evidence,
            )
            try:
                # Before preparation, even a published hold can be released as unsent.
                released = _release_failed_lease(ledger, lease, failure)
            except Exception as cleanup_exc:
                release_failure = _reason(cleanup_exc, type(cleanup_exc).__name__)
            else:
                if released is True:
                    return fallback(reason, lease=lease)
                release_failure = "release_not_confirmed"
            _LOG.warning(
                "A2A could not release unprepared lease %s after %s (%s)", lease.lease_id, reason, release_failure
            )
            raise A2ADispatchUncertainOrFailed(
                "a2a_unprepared_lease_release_failed", lease_id=lease.lease_id, uncertain=False, pre_send=True,
                attempt_evidence=attempt_evidence,
            ) from None

        # Gateway attestation requires a verified gateway receipt.
        attempt_evidence = MappingProxyType(
            _transport_evidence(lease.lease_id, execution_transport, promotion.version_tuple_sha256)
        )
        if writer_collector is None:
            writer_collector = self._writer_collector
        require_writer_collection = require_writer_collection or self._require_writer_collection
        prepared = None
        try:
            if promotion.version_tuple_sha256 != config.pin.version_tuple_sha256:
                raise A2ARouteRefusal("canary_promotion_tuple_mismatch")
            prepared = self._prepare(dispatch, lease, promotion, expected_identity)
            if not isinstance(prepared.execution_transport, str) or prepared.execution_transport != execution_transport:
                raise A2ARouteRefusal("a2a_prepared_transport_mismatch")
            if execution_transport == OFFICIAL_BINARY_TRANSPORT and (
                prepared.scope.role in _GATE_ROLES or prepared.gate is not None
            ):
                raise A2ARouteRefusal("official_binary_gate_attestation_unsupported")
            if expected_identity is not None and not _matches_identity(prepared, expected_identity):
                raise A2ARouteRefusal("a2a_prepared_identity_mismatch")
            if (prepared.endpoint, prepared.pin) != (config.endpoint, config.pin):
                raise A2ARouteRefusal("a2a_prepared_peer_mismatch")
            if prepared.scope.expires_at <= time.time():
                raise A2ARouteRefusal("a2a_prepared_attempt_expired")
            if prepared.scope.role == "writer" and require_writer_collection and writer_collector is None:
                raise A2ARouteRefusal("a2a_writer_collector_required")
            ledger.bind_lease_attempt(lease, prepared.scope)

            remaining = deadline - clock() if deadline is not None else None
            if remaining is not None and remaining <= 0:
                raise A2ARouteRefusal(_BUDGET_EXPIRED)
            with self._client_for_attempt(prepared, client, config=config) as client:
                remaining = deadline - clock() if deadline is not None else None
                if remaining is not None:
                    if remaining <= 0:
                        raise A2ARouteRefusal(_BUDGET_EXPIRED)
                    client.timeout = min(client.timeout, remaining)
                adapter = A2ARemoteBackendAdapter(
                    client=cast(A2AClient, client),
                    scope=prepared.scope,
                    bearer=prepared.bearer,
                    profile=prepared.profile,
                    envelope=prepared.envelope,
                    gate=prepared.gate,
                    timeout=remaining,
                    execution_transport=execution_transport,
                )
                result = adapter.execute(
                    prompt, schema, worktree_path, model=dispatch.model, reasoning_effort=reasoning_effort
                )
        except A2ADispatchUncertainOrFailed as exc:
            observed_task_id = client.last_task.id if client.last_task is not None else None
            compatible_lease = not exc.lease_id or exc.lease_id == lease.lease_id
            if not compatible_lease:
                _LOG.warning(
                    "A2A %s dispatch reported lease %r for admitted lease %s",
                    "uncertain" if exc.uncertain else "failed",
                    exc.lease_id,
                    lease.lease_id,
                )
            if observed_task_id is not None:
                task_id = observed_task_id
                if exc.task_id is not None and exc.task_id != observed_task_id:
                    _LOG.warning(
                        "A2A dispatch ignored conflicting reported task ID for admitted lease %s", lease.lease_id
                    )
            else:
                task_id = exc.task_id if compatible_lease else None

            if exc.uncertain:
                raise _uncertain_dispatch_failure(
                    ledger,
                    exc.reason,
                    lease_id=lease.lease_id,
                    task_id=task_id,
                    pre_send=bool(exc.pre_send and not client.send_started),
                    attempt_evidence=attempt_evidence,
                ) from None
            if client.send_started:
                self._fail_after_send(ledger, lease, prepared, client.last_task, attempt_evidence=attempt_evidence)
            failure = A2ADispatchUncertainOrFailed(
                exc.reason, lease_id=exc.lease_id or lease.lease_id, uncertain=False, task_id=task_id, pre_send=True,
                attempt_evidence=attempt_evidence,
            )
            self._release_unsent(ledger, lease, prepared, failure)
            raise failure from None
        except Exception as exc:
            if client.send_started:
                self._fail_after_send(ledger, lease, prepared, client.last_task, attempt_evidence=attempt_evidence)
            reason = _reason(exc, "a2a_prepare_failed" if prepared is None else "a2a_pre_send_failed")
            failure = A2ADispatchUncertainOrFailed(
                reason, lease_id=lease.lease_id, uncertain=False, pre_send=True, attempt_evidence=attempt_evidence,
            )
            self._release_unsent(ledger, lease, prepared, failure)
            return fallback(reason, lease=lease)

        terminal = client.last_task
        try:
            if terminal is None or terminal.state != "completed":
                raise A2ARouteRefusal("a2a_completed_task_missing")
            if writer_collector is not None and prepared.scope.role == "writer":
                if terminal.scope != prepared.scope:
                    raise A2ARouteRefusal("canary_terminal_attempt_mismatch")
                _verified_execution_digest(terminal, promotion, lease.lease_id, config.launcher_public_keys)
                try:
                    collected = writer_collector.collect(prepared, terminal, worktree_path)
                    changed_files = list(collected.changed_files)
                    result = result.with_fields(
                        changed_files=changed_files,
                        raw_payload={
                            **result.raw_payload,
                            "changed_files": changed_files,
                            "a2a_collected_commit_sha": collected.commit_sha,
                            "a2a_collection_evidence": dict(collected.evidence),
                        },
                    )
                except Exception:
                    raise A2ARouteRefusal("a2a_writer_collection_failed") from None
            if not ledger.release_completed_lease_id(
                lease.lease_id, terminal_task=terminal, expected_promotion=promotion, backend=lease.backend
            ):
                raise A2ARouteRefusal("a2a_completed_lease_missing")
        except Exception as exc:
            raise _uncertain_dispatch_failure(
                ledger,
                _reason(exc, "a2a_completion_credit_failed"),
                lease_id=lease.lease_id,
                task_id=None if terminal is None else terminal.id,
                attempt_evidence=attempt_evidence,
            ) from None
        self._release_prepared(prepared, collected=True)
        return A2ADispatchOutcome(A2A_REMOTE_ROUTE, "a2a_completed", fallback_allowed=False, result=result)

    @contextmanager
    def _client_for_attempt(
        self, prepared: PreparedA2AAttempt, default_client: _TrackedDispatchClient, *, config: A2ADispatchConfig
    ) -> Iterator[_TrackedDispatchClient]:
        factory = prepared.client_factory
        if factory is not None:
            slot_client = factory(prepared.endpoint, prepared.pin)
        elif self._client_factory is not None:
            slot_client = self._client_factory(prepared.endpoint, prepared.pin, prepared)
        else:
            yield default_client
            return
        if slot_client is None:
            raise A2ARouteRefusal("a2a_client_factory_returned_no_client")

        try:
            endpoint = getattr(slot_client, "endpoint", _MISSING)
            pin = getattr(slot_client, "pin", _MISSING)
            if not (endpoint is not _MISSING and pin is not _MISSING and (endpoint, pin) == (config.endpoint, config.pin)):
                raise A2ARouteRefusal("a2a_prepared_peer_mismatch")
            yield _TrackedDispatchClient(slot_client, endpoint=config.endpoint, pin=config.pin)
        finally:
            try:
                close = getattr(slot_client, "close", None)
                if callable(close):
                    close()
            except Exception:
                _LOG.warning("A2A slot client cleanup failed")

    def _prepare(
        self,
        dispatch: CanaryDispatch,
        lease: CanarySlotLease,
        promotion: PromotionIdentity,
        expected_identity: ExpectedA2AIdentity | None,
    ) -> PreparedA2AAttempt:
        prepare = self._preparer.prepare
        args = (dispatch, lease, promotion)
        try:
            signature(prepare).bind(*args, expected_identity=expected_identity)
        except (TypeError, ValueError):
            return prepare(*args)
        return cast(Callable[..., PreparedA2AAttempt], prepare)(*args, expected_identity=expected_identity)

    def _release_unsent(
        self,
        ledger: CanaryAdmissionLedger,
        lease: CanarySlotLease,
        prepared: PreparedA2AAttempt | None,
        failure: A2ADispatchUncertainOrFailed,
    ) -> None:
        try:
            released = _release_failed_lease(ledger, lease, failure)
        except Exception as exc:
            release_failure = _reason(exc, type(exc).__name__)
        else:
            if released is True:
                return
            release_failure = "release_not_confirmed"
        finally:
            self._release_prepared(prepared, collected=False)
        _LOG.warning("A2A could not release unsent lease %s (%s)", lease.lease_id, release_failure)
        raise A2ADispatchUncertainOrFailed(
            "a2a_unsent_lease_release_failed", lease_id=lease.lease_id, uncertain=False, task_id=failure.task_id,
            pre_send=True, attempt_evidence=failure.attempt_evidence,
        ) from None

    def _fail_after_send(
        self,
        ledger: CanaryAdmissionLedger,
        lease: CanarySlotLease,
        prepared: PreparedA2AAttempt | None,
        task: A2ATask | None,
        *,
        attempt_evidence: Mapping[str, Any],
    ) -> NoReturn:
        if task is None or task.state not in _TERMINAL or task.state == "completed":
            raise _uncertain_dispatch_failure(
                ledger,
                "a2a_execution_uncertain",
                lease_id=lease.lease_id,
                task_id=None if task is None else task.id,
                attempt_evidence=attempt_evidence,
            ) from None
        failure = A2ADispatchUncertainOrFailed(
            f"a2a_task_{task.state}", lease_id=lease.lease_id, uncertain=False, task_id=task.id, pre_send=False,
            attempt_evidence={**attempt_evidence, "a2a_outcome": task.state},
        )
        try:
            if not _release_failed_lease(ledger, lease, failure):
                raise A2ARouteRefusal("a2a_failed_lease_missing")
        except Exception as exc:
            raise _uncertain_dispatch_failure(
                ledger,
                _reason(exc, "a2a_failed_lease_release_failed"),
                lease_id=lease.lease_id,
                task_id=task.id,
                attempt_evidence=attempt_evidence,
            ) from None
        self._release_prepared(prepared, collected=False)
        raise failure from None

    def _release_prepared(self, prepared: PreparedA2AAttempt | None, *, collected: bool) -> None:
        if prepared is None:
            return
        try:
            release = getattr(self._preparer, "release", None)
            if release is not None:
                release(prepared, collected=collected)
        except Exception:
            _LOG.warning("A2A launcher attempt cleanup failed (collected=%s)", collected)
