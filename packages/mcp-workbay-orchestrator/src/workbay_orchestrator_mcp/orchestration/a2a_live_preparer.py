"""Variant B control and verified writer import for the canary router."""

from __future__ import annotations

import fcntl
import os
import time
from collections.abc import Callable, Collection, Iterator, Mapping
from contextlib import closing, contextmanager
from dataclasses import KW_ONLY, asdict, dataclass, field
from http import HTTPStatus
from http.client import HTTPException
from pathlib import Path, PurePosixPath
from sys import float_info
from threading import Lock
from typing import Any, NoReturn

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from . import a2a_backend_adapter as a2a
from . import a2a_dispatch_cas as cas
from .a2a_backend_adapter import A2AClient, A2APeerPin, A2ARouteRefusal
from .a2a_dispatch_router import (
    A2ADispatchUncertainOrFailed,
    CollectedA2AWriterResult,
    ExpectedA2AIdentity,
    PreparedA2AAttempt,
)
from .a2a_egress_gateway import AttemptScope, RouteProfile, _matches
from .a2a_p1_canary_deploy import CanaryDispatch, PromotionIdentity
from .a2a_phase0_launcher import SLOT_COUNT, SlotLease
from .a2a_readiness_probe import _DeadlineHTTPConnection
from .adapters.control_path_release import _branch_cas
from .wave_transport import _GitError

_FORBIDDEN_BACKENDS = {a2a.AGY_REMOTE_BACKEND, "agy"}
_CONTROL_HTTP_REFUSED = "a2a_control_http_refused"
_UNADMITTED_HTTP_CODES = frozenset({int(HTTPStatus.FORBIDDEN), int(HTTPStatus.NOT_FOUND)})


@dataclass(frozen=True, slots=True)
class VariantBControlConfig:
    """Control settings and the caller's already reserved native launch inputs.

    Supply the configured backend, native lease, repository, exact TurnInput
    digest, and validated envelope for the particular dispatch. Writer export
    defaults to the canary lease grant and binds the lane and attempt in the
    request digest. Supply the digest explicitly for additional launch inputs.

    The gateway uses API-key credentials. Official binaries use OAuth
    subscriptions and require matching observed and pinned SHA-256 digests
    from the dispatch or this config. Gate attestations require the gateway.
    """

    control_socket: Path
    endpoint: str
    pin: a2a.A2APeerPin
    profile: RouteProfile
    slot: int
    workspace: Path
    cgroup: Path
    disabled_hooks: Path | None = None
    attempt_ttl_seconds: float = 300.0
    control_timeout_seconds: float = 5.0
    owned_paths: tuple[str, ...] = ()
    base_commit: str | None = None
    _: KW_ONLY
    backend: str | None = None
    credential: str = a2a.API_KEY_CREDENTIAL
    execution_transport: str = a2a.A2A_EGRESS_GATEWAY_TRANSPORT
    binary_sha256: str | None = None
    pinned_binary_sha256: str | None = None
    native_lease: SlotLease | None = None
    repo: str | None = None
    launch_input_sha256: str | None = None
    envelope: a2a.A2ATaskEnvelope | None = None
    tree_oid: str | None = None
    gate: a2a.GateVerification | None = None
    export_repo: Path | None = None
    export_base: str | None = None
    export_request_digest: str | None = None
    export_grant: str | None = None

    def __post_init__(self) -> None:
        path = self.control_socket
        try:
            name = str(path)
            canonical = (
                isinstance(path, Path)
                and path.is_absolute()
                and "\x00" not in name
                and len(name.encode("utf-8")) <= 107
            )
            canonical = canonical and path.resolve() == path
        except (OSError, ValueError, RuntimeError):
            canonical = False
        if not canonical:
            raise A2ARouteRefusal("a2a_invalid_control_socket")
        if type(self.slot) is not int or not 0 <= self.slot < SLOT_COUNT:
            raise A2ARouteRefusal("a2a_invalid_control_slot")
        paths = [self.workspace, self.cgroup, *(p for p in (self.disabled_hooks, self.export_repo) if p is not None)]
        if any(not isinstance(path, Path) or not path.is_absolute() or "\x00" in str(path) for path in paths):
            raise A2ARouteRefusal("a2a_invalid_control_paths")
        for seconds in (self.attempt_ttl_seconds, self.control_timeout_seconds):
            if type(seconds) not in (int, float) or not 0 < seconds <= float_info.max:
                raise A2ARouteRefusal("a2a_invalid_control_timeout")
        if not isinstance(self.execution_transport, str) or self.execution_transport not in (
            a2a.A2A_EGRESS_GATEWAY_TRANSPORT,
            a2a.OFFICIAL_BINARY_TRANSPORT,
        ):
            raise A2ARouteRefusal("a2a_invalid_control_transport")
        if self.execution_transport == a2a.A2A_EGRESS_GATEWAY_TRANSPORT:
            if self.credential != a2a.API_KEY_CREDENTIAL or any(
                value in _FORBIDDEN_BACKENDS for value in (self.backend, self.profile.model, self.profile.provider_model)
            ):
                raise A2ARouteRefusal("agy_oauth_egress_gateway_forbidden")
        else:
            if self.credential != a2a.OAUTH_SUBSCRIPTION_CREDENTIAL:
                raise A2ARouteRefusal("official_binary_requires_oauth_subscription")
            if self.gate is not None:
                raise A2ARouteRefusal("official_binary_gate_attestation_unsupported")
            if not isinstance(self.backend, str) or not a2a._BACKEND_NAME.fullmatch(self.backend):
                raise A2ARouteRefusal("a2a_invalid_control_backend")
            if self.binary_sha256 is not None or self.pinned_binary_sha256 is not None:
                a2a.check_egress_credential_route(
                    a2a.EgressCredentialRoute(
                        self.backend,
                        self.credential,
                        self.execution_transport,
                        self.binary_sha256,
                        self.pinned_binary_sha256,
                    )
                )
        git_pins = (self.base_commit, self.tree_oid, self.export_base)
        if any(value is not None and not _matches(value, cas._OID) for value in git_pins):
            raise A2ARouteRefusal("a2a_invalid_control_git_pin")
        if self.launch_input_sha256 is not None and not _matches(self.launch_input_sha256, a2a._SHA256):
            raise A2ARouteRefusal("a2a_invalid_control_launch_digest")
        if self.export_request_digest is not None and not _matches(self.export_request_digest, a2a._SHA256):
            raise A2ARouteRefusal("a2a_invalid_control_export_digest")
        grant = self.export_grant
        if grant is not None and (not isinstance(grant, str) or not grant.strip() or not grant.isprintable()):
            raise A2ARouteRefusal("a2a_invalid_control_export_grant")
        if self.export_repo is None:
            if any(value is not None for value in (self.export_base, self.export_request_digest, self.export_grant)):
                raise A2ARouteRefusal("a2a_control_export_repo_required")
        elif not (self.export_base or self.base_commit) or (
            self.export_base is not None and self.base_commit not in (None, self.export_base)
        ):
            raise A2ARouteRefusal("a2a_control_export_base_required")


class _UnadmittedControlRequest(A2ARouteRefusal):
    """The request failed before transmission or the launcher rejected it before dispatch."""


@dataclass(frozen=True, slots=True)
class _ControlPlan:
    scope: AttemptScope
    lease_id: str
    packet: bytes
    export_request_digest: str | None


def _writer_intent(
    scope: AttemptScope, grant: str, base: str, launch_inputs: Mapping[str, object]
) -> cas.DispatchIntent:
    inputs = {**launch_inputs, "lane_id": scope.lane_id, "attempt": scope.attempt}
    return cas.DispatchIntent(scope.job_id, scope.repo, grant, scope.generation, base, scope.role, inputs)


class VariantBControlPreparer:
    """Prepare, export and release one scoped grant through the launcher control socket.

    When supplied, the slot client factory must perform public A2A calls as
    the selected slot's A2A UID. Control exchanges use the launcher principal.
    """

    def __init__(
        self,
        config: VariantBControlConfig,
        *,
        slot_client_factory: Callable[[int, str, A2APeerPin], A2AClient] | None = None,
    ) -> None:
        self._config = config
        self._slot_client_factory = slot_client_factory
        self._lock = Lock()
        self._plan: _ControlPlan | None = None

    @contextmanager
    def _control(self) -> Iterator[float]:
        deadline = time.monotonic() + self._config.control_timeout_seconds
        if not self._lock.acquire(blocking=False):
            raise A2ARouteRefusal("a2a_control_busy")
        try:
            yield deadline
        finally:
            self._lock.release()

    def _post(self, path: str, plan: bytes, deadline: float) -> dict[str, Any]:
        try:
            with closing(_DeadlineHTTPConnection(self._config.control_socket, None, deadline=deadline)) as conn:
                try:
                    conn.connect()
                    if time.monotonic() >= deadline:
                        raise TimeoutError
                except TimeoutError:
                    raise _UnadmittedControlRequest("a2a_control_deadline_exceeded") from None
                except (OSError, ValueError, OverflowError):
                    raise _UnadmittedControlRequest("a2a_control_exchange_failed") from None
                conn.request(
                    "POST", path, body=plan, headers={"Content-Type": "application/json", "Connection": "close"}
                )
                with conn.getresponse() as response:
                    code = int(response.status)
                    if (
                        response.headers.get_all("Content-Type") != ["application/json"]
                        or "Transfer-Encoding" in response.headers
                        or len(response.headers.get_all("Content-Length", [])) != 1
                        or response.length is None
                        or not 0 < response.length <= a2a._MAX_BODY
                    ):
                        raise A2ARouteRefusal("a2a_control_reply_framing_invalid")
                    reply = a2a._object(a2a._decode(response.read()))
            if time.monotonic() >= deadline:
                raise TimeoutError
            if code != int(HTTPStatus.OK):
                # The launcher checks peer UID and path before dispatching the request.
                if code in _UNADMITTED_HTTP_CODES and reply.get("ok") is False:
                    raise _UnadmittedControlRequest(_CONTROL_HTTP_REFUSED)
                raise A2ARouteRefusal(_CONTROL_HTTP_REFUSED)
        except A2ARouteRefusal:
            raise
        except TimeoutError:
            raise A2ARouteRefusal("a2a_control_deadline_exceeded") from None
        except (OSError, ValueError, OverflowError, RecursionError, HTTPException):
            raise A2ARouteRefusal("a2a_control_exchange_failed") from None
        if reply.get("ok") is not True:
            raise A2ARouteRefusal("a2a_control_reply_refused")
        return reply

    def prepare(
        self,
        dispatch: CanaryDispatch,
        lease: a2a.CanarySlotLease,
        promotion: PromotionIdentity,
        *,
        expected_identity: ExpectedA2AIdentity | None = None,
    ) -> PreparedA2AAttempt:
        config = self._config
        if expected_identity is None:
            raise A2ARouteRefusal("a2a_expected_identity_required")
        official_binary = config.execution_transport == a2a.OFFICIAL_BINARY_TRANSPORT
        if not official_binary:
            if dispatch.backend in _FORBIDDEN_BACKENDS or dispatch.credential != a2a.API_KEY_CREDENTIAL:
                raise A2ARouteRefusal("agy_oauth_egress_gateway_forbidden")
        elif dispatch.credential != a2a.OAUTH_SUBSCRIPTION_CREDENTIAL:
            raise A2ARouteRefusal("official_binary_requires_oauth_subscription")
        if (
            dispatch.backend != lease.backend
            or dispatch.backend != config.backend
            or dispatch.model != config.profile.model
            or promotion.version_tuple_sha256 != config.pin.version_tuple_sha256
        ):
            raise A2ARouteRefusal("a2a_control_route_mismatch")
        if official_binary:
            dispatch_binary = getattr(dispatch, "binary_sha256", None)
            dispatch_pinned = getattr(dispatch, "pinned_binary_sha256", None)
            if (
                dispatch_binary is not None
                and config.binary_sha256 is not None
                and dispatch_binary != config.binary_sha256
            ) or (
                dispatch_pinned is not None
                and config.pinned_binary_sha256 is not None
                and dispatch_pinned != config.pinned_binary_sha256
            ):
                raise A2ARouteRefusal("official_binary_pin_mismatch")
            binary_sha256 = config.binary_sha256 if dispatch_binary is None else dispatch_binary
            pinned_binary_sha256 = config.pinned_binary_sha256 if dispatch_pinned is None else dispatch_pinned
            a2a.check_egress_credential_route(
                a2a.EgressCredentialRoute(
                    dispatch.backend,
                    dispatch.credential,
                    a2a.OFFICIAL_BINARY_TRANSPORT,
                    binary_sha256,
                    pinned_binary_sha256,
                )
            )
            # The shared route check permits some unpinned routes. Canary preparation always requires a pin.
            if binary_sha256 is None or pinned_binary_sha256 is None:
                raise A2ARouteRefusal("official_binary_not_pinned")

        identity, native, envelope = expected_identity, config.native_lease, config.envelope
        if native is None or envelope is None or config.repo is None or config.launch_input_sha256 is None:
            raise A2ARouteRefusal("a2a_native_launch_inputs_required")
        if (
            (identity.task_ref, identity.lane_id, identity.subject_branch)
            != (envelope.task_ref, envelope.lane_id, envelope.subject_branch)
            or (config.owned_paths and tuple(sorted(config.owned_paths)) != envelope.owned_paths)
            or identity.job_id != native.attempt_id
            or identity.attempt is None
            or identity.role is None
            or native.uids.slot != config.slot
            or native.version_tuple_sha256 != promotion.version_tuple_sha256
        ):
            raise A2ARouteRefusal("a2a_control_identity_mismatch")

        now = time.time()
        try:
            expires_at = int(now + config.attempt_ttl_seconds)
            scope = AttemptScope(
                config.repo,
                envelope.lane_id,
                native.attempt_id,
                identity.attempt,
                native.generation,
                identity.role,
                expires_at,
            )
        except (ValueError, OverflowError):
            raise A2ARouteRefusal("a2a_invalid_expected_identity_or_ttl") from None
        if scope.expires_at <= now:
            raise A2ARouteRefusal("a2a_prepared_attempt_expired")

        gate, route_sha256 = config.gate, config.profile.sha256
        if official_binary and scope.role in a2a._GATE_ROLES:
            raise A2ARouteRefusal("official_binary_gate_attestation_unsupported")
        if (scope.role in a2a._GATE_ROLES) != (gate is not None):
            raise A2ARouteRefusal("a2a_control_gate_binding_required")
        tree_oid, gate_base = config.tree_oid, None
        if gate is not None:
            snapshot = gate.snapshot
            if (
                snapshot.version_tuple_sha256 != config.pin.version_tuple_sha256
                or snapshot.route_profile_sha256 != route_sha256
                or config.base_commit not in (None, snapshot.base)
                or tree_oid not in (None, snapshot.review_tree)
            ):
                raise A2ARouteRefusal("a2a_control_gate_binding_mismatch")
            tree_oid, gate_base = snapshot.review_tree, snapshot.base
        if (scope.role == "writer" and config.disabled_hooks is None) or (scope.role != "writer" and tree_oid is None):
            raise A2ARouteRefusal("a2a_control_role_inputs_required")

        # Keep the exact deployed PreparedAttempt packet for export and release.
        wire = dict(
            scope=asdict(scope),
            slot=config.slot,
            launch_input_sha256=config.launch_input_sha256,
            route_profile_sha256=route_sha256,
            workspace=str(config.workspace),
            cgroup=str(config.cgroup),
            disabled_hooks=None if config.disabled_hooks is None else str(config.disabled_hooks),
            tree_oid=tree_oid,
            gate_base=gate_base,
            canary_lease_id=lease.lease_id,
            canary_promotion=asdict(promotion),
        )
        if official_binary:
            wire["execution_transport"] = a2a.OFFICIAL_BINARY_TRANSPORT
            wire["backend"] = config.backend
        export_digest = None
        export_base = config.export_base or config.base_commit
        if scope.role == "writer" and config.export_repo is not None and export_base is not None:
            grant = config.export_grant or lease.lease_id
            export_digest = config.export_request_digest or _writer_intent(scope, grant, export_base, {}).request_digest
            wire.update(
                export_repo=str(config.export_repo), export_base=export_base, export_request_digest=export_digest
            )
            if grant != lease.lease_id:
                wire["export_grant"] = grant

        plan = _ControlPlan(scope, lease.lease_id, a2a._encode(wire), export_digest)
        with self._control() as deadline:
            if self._plan is not None:
                raise A2ARouteRefusal("a2a_control_plan_already_prepared")
            self._plan = plan
            try:
                reply = self._post("/prepare", plan.packet, deadline)
            except _UnadmittedControlRequest:
                self._plan = None
                raise
            except Exception as exc:  # noqa: BLE001 - any failure after possible admission requires reconciliation
                reason = (
                    "a2a_prepare_conflict_released"
                    if isinstance(exc, A2ARouteRefusal) and exc.reason == _CONTROL_HTTP_REFUSED
                    else "a2a_prepare_reply_invalid_released"
                )
                self._reconcile_ambiguous_prepare(plan, reason)

            bearer = reply.get("bearer")
            task_id, recovery_bearer = reply.get("task_id"), reply.get("recovery_bearer")
            if (
                bearer is None
                and isinstance(task_id, str)
                and task_id
                and isinstance(recovery_bearer, str)
                and recovery_bearer
            ):
                raise A2ADispatchUncertainOrFailed(
                    "a2a_prepare_recovery_only_reply", lease_id=lease.lease_id, uncertain=True, task_id=task_id
                )
            if (
                not isinstance(bearer, str)
                or not a2a._BEARER.fullmatch(bearer)
                or reply.get("endpoint") != config.endpoint
                or ("recovery_bearer" in reply and not _matches(recovery_bearer, a2a._BEARER))
                or scope.expires_at <= time.time()
            ):
                self._reconcile_ambiguous_prepare(plan, "a2a_prepare_reply_invalid_released")

            factory = self._slot_client_factory
            client_factory = None if factory is None else lambda endpoint, pin: factory(config.slot, endpoint, pin)
            prepared_kwargs: dict[str, Any] = {"client_factory": client_factory}
            if "execution_transport" in PreparedA2AAttempt.__dataclass_fields__:
                prepared_kwargs["execution_transport"] = config.execution_transport
            return PreparedA2AAttempt(
                scope,
                bearer,
                config.endpoint,
                config.pin,
                config.profile,
                envelope,
                gate,
                **prepared_kwargs,
            )

    def _reconcile_ambiguous_prepare(self, plan: _ControlPlan, released_reason: str) -> NoReturn:
        # A prepare timeout still leaves a separate bounded fence attempt.
        try:
            self._release(plan.packet, time.monotonic() + self._config.control_timeout_seconds)
        except Exception:  # noqa: BLE001 - all unconfirmed fences retain custody
            raise A2ADispatchUncertainOrFailed(
                "a2a_prepare_custody_uncertain", lease_id=plan.lease_id, uncertain=True
            ) from None
        self._plan = None
        raise A2ARouteRefusal(released_reason) from None

    def _release(self, plan: bytes, deadline: float) -> dict[str, Any]:
        reply = self._post("/release", plan, deadline)
        if not _matches(reply.get("fence_sha256"), a2a._SHA256):
            raise A2ARouteRefusal("a2a_control_fence_invalid")
        return reply

    def release(self, prepared: PreparedA2AAttempt, *, collected: bool) -> dict[str, Any]:
        """Acknowledge a definitive router outcome using the original wire plan."""
        with self._control() as deadline:
            plan = self._require_plan(prepared)
            reply = self._release(plan.packet, deadline)
            self._plan = None
            return reply

    def _require_plan(self, prepared: PreparedA2AAttempt) -> _ControlPlan:
        if self._plan is None or self._plan.scope != prepared.scope:
            raise A2ARouteRefusal("a2a_control_plan_missing")
        return self._plan

    def export_writer_attempt(
        self,
        prepared: PreparedA2AAttempt,
        *,
        export_repo: Path,
        base_commit: str,
        grant_id: str | None,
        launch_inputs: Mapping[str, object],
    ) -> tuple[cas.DispatchIntent, cas.AttemptExport]:
        """Ask the launcher to fence and export the saved writer attempt."""
        config = self._config
        with self._control() as deadline:
            plan = self._require_plan(prepared)
            grant = config.export_grant or plan.lease_id
            intent = _writer_intent(plan.scope, grant if grant_id is None else grant_id, base_commit, launch_inputs)
            if (
                plan.scope.role != "writer"
                or prepared.envelope != config.envelope
                or plan.export_request_digest is None
                or (export_repo, intent.base, intent.grant, intent.request_digest)
                != (config.export_repo, config.export_base or config.base_commit, grant, plan.export_request_digest)
            ):
                raise A2ARouteRefusal("a2a_control_export_binding_mismatch")
            reply = self._post("/export", plan.packet, deadline)
            export = _attempt_export(reply.get("export"))
            if reply.get("fence_verified") is not True or (
                reply.get("ref"),
                reply.get("result_commit"),
                reply.get("export_repo"),
                reply.get("grant"),
            ) != (export.ref, export.result_commit, str(export_repo), intent.grant):
                raise A2ARouteRefusal("a2a_control_export_reply_invalid")
            return intent, export


def _attempt_export(value: object) -> cas.AttemptExport:
    if value is None:
        raise A2ARouteRefusal("a2a_attempt_export_missing")
    try:
        wire = a2a._object(value)
        fields = {key: value for key, value in wire.items() if key != "ref"}
        export = cas.AttemptExport(**fields)
        if (
            type(export.generation) is not int
            or any(not isinstance(value, str) for key, value in fields.items() if key != "generation")
            or len(export.signature) != 128
            or wire.get("ref", export.ref) != export.ref
        ):
            raise ValueError
        return export
    except (TypeError, ValueError):
        raise A2ARouteRefusal("a2a_attempt_export_malformed") from None


def _import_verified(verdict: cas.QuarantineVerdict, worktree_path: Path, subject_branch: str) -> tuple[str, ...]:
    git = cas._Git(verdict.proof_path.parent / "disabled-git-hooks")
    worktree = worktree_path.resolve(strict=True)
    base, commit = verdict.base, verdict.result_commit
    ref = f"refs/heads/{subject_branch}"
    fd = os.open(worktree, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        # Serialize collectors for this checkout without creating a lock file in it.
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise A2ARouteRefusal("a2a_writer_worktree_busy") from None
        git.check_graph(worktree)
        if git.text(worktree, "rev-parse", "--show-toplevel") != str(worktree):
            raise A2ARouteRefusal("a2a_writer_worktree_invalid")
        _require_clean_base(git, worktree, ref, base)
        source = str(verdict.proof_path.parent / "quarantine.git")
        git.checked(
            worktree,
            "fetch",
            "--no-tags",
            "--no-auto-maintenance",
            "--no-write-fetch-head",
            "--no-recurse-submodules",
            "--",
            source,
            commit,
        )
        path_bytes = git.checked(worktree, "diff", "--name-only", "-z", "--no-renames", f"{base}..{commit}", "--")
        paths = tuple(os.fsdecode(path) for path in path_bytes.split(b"\x00")[:-1])
        changed = {PurePosixPath(path) for path in paths}
        checkout_mutated = False

        def recheck() -> str:
            nonlocal checkout_mutated
            _require_clean_base(git, worktree, ref, base)
            _require_no_ignored_overlap(git, worktree, changed)
            git.checked(worktree, "read-tree", "-m", "-u", "--dry-run", base, commit)
            try:
                git.checked(worktree, "read-tree", "-m", "-u", base, commit)
            except _GitError:
                # Keep local edits and verify the index still matches the base.
                try:
                    git.checked(worktree, "diff-index", "--cached", "--quiet", "--ignore-submodules=none", base, "--")
                except _GitError:
                    raise A2ARouteRefusal("a2a_writer_import_custody_uncertain") from None
                raise
            checkout_mutated = True
            return ""

        def restore_checkout() -> str:
            _require_head(git, worktree, ref, base)
            git.checked(worktree, "read-tree", "-m", "-u", commit, base)
            _require_clean_base(git, worktree, ref, base)
            return ""

        env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        env.update(
            GIT_CONFIG_NOSYSTEM="1",
            GIT_CONFIG_GLOBAL=os.devnull,
            GIT_OPTIONAL_LOCKS="0",
            GIT_NO_REPLACE_OBJECTS="1",
            GIT_TERMINAL_PROMPT="0",
            LC_ALL="C",
        )
        # Keep HEAD and its referent locked from validation through checkout and ref commit.
        committed = False
        try:
            update = _branch_cas(worktree, "HEAD", commit, base, env=env, recheck=recheck)
            committed = update.status == "committed"
        finally:
            if checkout_mutated and not committed:
                # Reacquire the same locks so checkout recovery is bound to the base ref.
                try:
                    restored = _branch_cas(worktree, "HEAD", base, base, env=env, recheck=restore_checkout)
                except (A2ARouteRefusal, OSError, _GitError):
                    raise A2ARouteRefusal("a2a_writer_import_custody_uncertain") from None
                if restored.status != "committed":
                    raise A2ARouteRefusal("a2a_writer_import_custody_uncertain") from None
        if not committed:
            raise A2ARouteRefusal(f"a2a_writer_{update.reason}")
        _require_clean_base(git, worktree, ref, commit)
        return paths
    finally:
        os.close(fd)


def _require_head(git: cas._Git, worktree: Path, ref: str, commit: str) -> None:
    symbolic = git.run(worktree, "symbolic-ref", "-q", "--no-recurse", "HEAD")
    if (
        symbolic.returncode != 0
        or symbolic.stdout != os.fsencode(ref + "\n")
        or git.run(worktree, "symbolic-ref", "-q", "--no-recurse", ref).returncode != 1
    ):
        raise A2ARouteRefusal("a2a_writer_subject_branch_mismatch")
    if git.text(worktree, "rev-parse", "--verify", "HEAD") != commit:
        raise A2ARouteRefusal("a2a_writer_worktree_diverged")


def _require_clean_base(git: cas._Git, worktree: Path, ref: str, base: str) -> None:
    _require_head(git, worktree, ref, base)
    if git.checked(worktree, "status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignore-submodules=none"):
        raise A2ARouteRefusal("a2a_writer_worktree_dirty")


def _require_no_ignored_overlap(git: cas._Git, worktree: Path, changed: set[PurePosixPath]) -> None:
    # read-tree can replace ignored files, including on file/directory changes.
    entries = git.checked(worktree, "ls-files", "--others", "--ignored", "--exclude-standard", "-z")
    ignored = {PurePosixPath(os.fsdecode(path)) for path in entries.split(b"\x00")[:-1]}
    if (
        changed & ignored
        or any(changed.intersection(path.parents) for path in ignored)
        or any(ignored.intersection(path.parents) for path in changed)
    ):
        raise A2ARouteRefusal("a2a_writer_ignored_path_overlap")


@dataclass(frozen=True, slots=True)
class QuarantineWriterArtifactCollector:
    """Import a signed export using the publisher's trusted dispatch inputs.

    The signed intent includes the scope's lane_id and attempt in launch_inputs.
    """

    export_repo: Path
    quarantine_root: Path
    export_public_key: Ed25519PublicKey
    base_commit: str
    generation: int
    _: KW_ONLY
    preparer: VariantBControlPreparer
    grant_id: str | None = None
    allowed_paths: tuple[str, ...] | None = None
    allowed_modes: Mapping[str, Collection[str]] | None = None
    launch_inputs: Mapping[str, object] = field(default_factory=dict)

    def collect(
        self, prepared: PreparedA2AAttempt, terminal_task: a2a.A2ATask, worktree_path: Path
    ) -> CollectedA2AWriterResult:
        scope = prepared.scope
        if (
            (terminal_task.state, terminal_task.scope, scope.role) != ("completed", scope, "writer")
            or type(self.generation) is not int
            or self.generation != scope.generation
        ):
            raise A2ARouteRefusal("a2a_writer_attempt_mismatch")
        envelope = prepared.envelope
        if envelope is None:
            raise A2ARouteRefusal("a2a_writer_envelope_required")
        try:
            subject_branch = a2a._branch_name(envelope.subject_branch, "subject_branch")
        except ValueError:
            raise A2ARouteRefusal("a2a_writer_subject_branch_invalid") from None
        allowed_paths = envelope.owned_paths
        if self.allowed_paths is not None:
            try:
                allowed_paths = cas._allowed_paths(self.allowed_paths)
            except (TypeError, ValueError):
                raise A2ARouteRefusal("a2a_allowed_paths_exceed_envelope") from None
            if any(
                not any(path == owner or path.startswith(owner + "/") for owner in envelope.owned_paths)
                for path in allowed_paths
            ):
                raise A2ARouteRefusal("a2a_allowed_paths_exceed_envelope")
        try:
            if self.quarantine_root.resolve().is_relative_to(worktree_path.resolve()):
                raise A2ARouteRefusal("a2a_quarantine_overlaps_worktree")
            intent, export = self.preparer.export_writer_attempt(
                prepared,
                export_repo=self.export_repo,
                base_commit=self.base_commit,
                grant_id=self.grant_id,
                launch_inputs=self.launch_inputs,
            )
            verdict = cas.verify_quarantined_attempt(
                intent,
                export,
                export_repo=self.export_repo,
                quarantine_root=self.quarantine_root,
                export_key=self.export_public_key,
                allowed_paths=allowed_paths,
                trusted_worktree=worktree_path,
                allowed_modes=self.allowed_modes,
            )
        except A2ARouteRefusal:
            raise
        except (OSError, ValueError, TypeError, RuntimeError):
            raise A2ARouteRefusal("a2a_writer_quarantine_unavailable") from None
        if not verdict.accepted:
            raise A2ARouteRefusal(f"quarantine_rejected:{verdict.reason}")
        try:
            changed_files = _import_verified(verdict, worktree_path, subject_branch)
        except A2ARouteRefusal:
            raise
        except (OSError, ValueError, _GitError):
            raise A2ARouteRefusal("a2a_writer_import_failed") from None
        evidence = {"verdict_proof": str(verdict.proof_path), "result_tree": verdict.result_tree}
        return CollectedA2AWriterResult(changed_files, verdict.result_commit, evidence)
