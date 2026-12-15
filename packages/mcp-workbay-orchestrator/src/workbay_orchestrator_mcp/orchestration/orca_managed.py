"""Bind one Orca Dispatch to one durable WorkBay offload pass.

WorkBay's registered lane, Git checkout and pass ledger authorize execution
and product acceptance. The binding records Orca's correlation and intent.
Retain active, ambiguous and unharvested bindings. Archive completed bindings
only after native evidence and the settlement are durably harvested, and keep
the replay record for as long as that Dispatch can be delivered again.

Submit checks the registered checkout's HEAD against source_sha. A native
receipt with a different start_head_ref blocks settlement. Queue-consumer
HEAD pinning is a follow-up in offload_queue_intent.py and api.py.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import math
import os
import re
import sqlite3
import stat
import subprocess
import time
import unicodedata
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import asdict, dataclass, fields, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath
from sys import float_info
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, TypeGuard
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from workbay_handoff_mcp.config import RuntimeConfig

_VERSION = 1
_CARRIER = "custom_argv_unsupervised"
_PREPARED = "prepared"
_SUBMIT_UNKNOWN = "submit_unknown"
_NATIVE_PENDING = "native_pending"
_NATIVE_TERMINAL = "native_terminal"
_SETTLEMENT_UNKNOWN = "settlement_unknown"
_SETTLED = "settled"
_HELD = "held"

ALLOWED_TRANSITIONS: Mapping[str, frozenset[str]] = MappingProxyType(
    {
        _PREPARED: frozenset({_SUBMIT_UNKNOWN, _NATIVE_PENDING, _NATIVE_TERMINAL, _HELD}),
        _SUBMIT_UNKNOWN: frozenset({_SUBMIT_UNKNOWN, _NATIVE_PENDING, _NATIVE_TERMINAL, _HELD}),
        _NATIVE_PENDING: frozenset({_SUBMIT_UNKNOWN, _NATIVE_PENDING, _NATIVE_TERMINAL, _HELD}),
        _NATIVE_TERMINAL: frozenset({_SETTLEMENT_UNKNOWN, _SETTLED}),
        _SETTLEMENT_UNKNOWN: frozenset({_SETTLED}),
        _SETTLED: frozenset(),
        _HELD: frozenset(),
    }
)
_RECONCILABLE = frozenset({_PREPARED, _SUBMIT_UNKNOWN, _NATIVE_PENDING})
_SETTLEABLE = frozenset({_NATIVE_TERMINAL, _SETTLEMENT_UNKNOWN, _SETTLED})
_PENDING_OUTCOMES = frozenset(
    {"pending", "still_running", "remote_job_pending", "submitted", "working", "queued", "worktree_claim_held"}
)
_COMPLETE_OUTCOMES = frozenset({"handoff_ready", "review_complete"})
_DONE_STATUSES = ("done", "completed")
_UNREADABLE = "pass_state_unreadable"
_NATIVE_SETTINGS_MISMATCH = "native_settings_mismatch"
_NATIVE_CONCRETE_EFFORT = "_orca_concrete_effort"
_ABSENT_OUTCOMES = frozenset({"not_found", "unknown_pass"})
_BACKEND_NAME = re.compile(r"[a-z0-9][a-z0-9-]*")
_GIT_OID = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_AUTHORITY_TIMEOUT_SECONDS = 5.0
_RUNTIME_SCOPE_FIELDS = ("workspace_root", "state_dir", "db_path")
_NATIVE_ROUTE_FIELDS = ("backend", "model", "speed")
_NATIVE_SETTING_FIELDS = (*_NATIVE_ROUTE_FIELDS, "token_budget", "timeout_seconds", "turn_timeout_seconds")
_FILE_FLAGS = os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK
_DIR_FLAGS = os.O_RDONLY | os.O_CLOEXEC | os.O_DIRECTORY

NativeCall = Callable[..., dict[str, Any]]
Clock = Callable[[], datetime | str]


class OrcaBindingRefusal(RuntimeError):
    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason = reason
        self.detail = detail


def _safe_text(value: object) -> TypeGuard[str]:
    return (
        isinstance(value, str)
        and bool(value)
        and value == value.strip()
        and not any(unicodedata.category(char) in {"Cc", "Cf", "Cs"} for char in value)
        and not {".", ".."}.intersection(value.replace("\\", "/").split("/"))
    )


@dataclass(frozen=True, slots=True)
class DispatchIdentity:
    orca_host_id: str
    run_id: str
    orca_task_id: str
    dispatch_id: str
    assignee_handle: str
    repository_id: str
    workspace_root: str
    task_ref: str
    lane_id: str
    attempt_id: str
    base_sha: str
    source_sha: str
    source_tree: str
    settings_hash: str
    transport_sha256: str
    context_packet_sha256: str
    budget_ref: str

    def __post_init__(self) -> None:
        for name in _IDENTITY_FIELDS:
            if not _safe_text(getattr(self, name)):
                raise OrcaBindingRefusal("invalid_dispatch_identity", f"{name} must be a safe, nonempty string")
        root = self.workspace_root
        if not root.startswith("/") or root.startswith("//") or "\\" in root or str(PurePosixPath(root)) != root:
            raise OrcaBindingRefusal("invalid_dispatch_identity", "workspace_root must be a canonical absolute path")
        for component in (self.task_ref, self.lane_id):
            if "/" in component or "\\" in component:
                raise OrcaBindingRefusal("invalid_dispatch_identity", "task_ref and lane_id must be path components")


_IDENTITY_FIELDS = tuple(field.name for field in fields(DispatchIdentity))


def _identity_fields(identity: DispatchIdentity) -> dict[str, str]:
    return {name: getattr(identity, name) for name in _IDENTITY_FIELDS}


def _canonical_json(value: object) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False)


def derive_pass_id(identity: DispatchIdentity) -> str:
    encoded = _canonical_json({"schema_version": _VERSION, **_identity_fields(identity)}).encode("utf-8")
    return f"orca-{hashlib.sha256(encoded).hexdigest()[:24]}"


@dataclass(frozen=True, slots=True)
class ExecutionSettings:
    """The exact native request, with timeouts encoded as finite JSON floats."""

    backend: str
    model: str
    reasoning_effort: str
    token_budget: int
    timeout_seconds: float
    turn_timeout_seconds: float | None = None
    speed: str | None = None
    canon_proposal_path: str | None = None

    def __post_init__(self) -> None:
        _require_budgets(self.token_budget, self.timeout_seconds, self.turn_timeout_seconds)
        object.__setattr__(self, "timeout_seconds", float(self.timeout_seconds))
        if self.turn_timeout_seconds is not None:
            object.__setattr__(self, "turn_timeout_seconds", float(self.turn_timeout_seconds))
        if not isinstance(self.backend, str) or not _BACKEND_NAME.fullmatch(self.backend):
            raise OrcaBindingRefusal("remote_backend_required", "managed dispatch requires an admitted remote backend")
        if not all(_safe_text(value) for value in (self.model, self.reasoning_effort)) or (
            self.speed is not None and not _safe_text(self.speed)
        ):
            raise OrcaBindingRefusal(
                "invalid_execution_settings", "expected explicit model and effort and a valid speed"
            )
        if self.canon_proposal_path is not None and (
            not _safe_text(self.canon_proposal_path) or not Path(self.canon_proposal_path).is_absolute()
        ):
            raise OrcaBindingRefusal("invalid_execution_settings", "canon_proposal_path must be absolute")

    @property
    def digest(self) -> str:
        payload = asdict(self)
        # Bind the optional proposal location separately from the routing/budget hash.
        del payload["canon_proposal_path"]
        return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class NativeLaneAuthority:
    task_ref: str
    lane_id: str
    workspace_root: str
    repository_id: str
    base_sha: str
    source_sha: str
    source_tree: str
    runtime_scope: dict[str, str] | None = None


LaneAuthorityResolver = Callable[[str, str], NativeLaneAuthority | None]


def _authority_git(root: Path, deadline: float, *args: str) -> str:
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env.update(GIT_NO_REPLACE_OBJECTS="1", GIT_NO_LAZY_FETCH="1", GIT_TERMINAL_PROMPT="0")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise OrcaBindingRefusal("native_lane_authority_unavailable", "lane Git proof deadline elapsed")
    try:
        result = subprocess.run(
            ["git", "--no-optional-locks", "-C", str(root), *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=True,
            timeout=remaining,
            env=env,
        )
    except (OSError, subprocess.SubprocessError, UnicodeError) as exc:
        raise OrcaBindingRefusal("native_lane_authority_unavailable", "could not verify lane Git metadata") from exc
    return result.stdout.rstrip("\n")


def _repository_id(root: Path, deadline: float) -> str:
    # Same owner namespace as the WorkBay resource lifecycle producer. Origin
    # credentials and transport syntax are never part of the durable identity.
    origin = _authority_git(root, deadline, "config", "--local", "--get", "remote.origin.url")
    host: str | None = None
    path = ""
    if "://" in origin:
        try:
            parsed = urlsplit(origin)
            host, path = parsed.hostname, parsed.path
        except ValueError:
            pass
    elif match := re.fullmatch(r"(?:[^/@:]+@)?([^/:]+):(.+)", origin):
        host, path = match.groups()
    slug = path.strip("/").removesuffix(".git")
    if not host or not slug or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", f"{host}/{slug}"):
        raise OrcaBindingRefusal("native_lane_authority_unavailable", "lane origin has no repository owner")
    return f"repo:{host.lower()}/{slug}"


def require_native_workspace(config: RuntimeConfig, workspace_root: str) -> None:
    """Refuse an invocation from a sibling checkout in the same repository."""
    checkout = Path(workspace_root)
    root = config.workspace_root
    git_root = config.git_workspace_root or root
    if git_root not in (root, checkout):
        raise OrcaBindingRefusal("native_lane_identity_mismatch", "runtime workspace differs from the lane checkout")


def _require_shared_repository(config: RuntimeConfig, checkout: Path, deadline: float) -> None:
    require_native_workspace(config, str(checkout))
    root = config.workspace_root
    for path in {root, checkout}:
        if _authority_git(path, deadline, "rev-parse", "--show-toplevel") != str(path):
            raise OrcaBindingRefusal("native_lane_identity_mismatch", "expected a canonical Git checkout root")
    if root != checkout:
        common_dir_args = ("rev-parse", "--path-format=absolute", "--git-common-dir")
        if _authority_git(root, deadline, *common_dir_args) != _authority_git(checkout, deadline, *common_dir_args):
            raise OrcaBindingRefusal(
                "native_lane_identity_mismatch", "runtime and lane designate different repositories"
            )


def _runtime_scope(config: RuntimeConfig) -> dict[str, str]:
    return {name: str(getattr(config, name).resolve()) for name in _RUNTIME_SCOPE_FIELDS}


def _require_bound_runtime(binding: DispatchBinding, config: RuntimeConfig) -> None:
    require_native_workspace(config, binding.workspace_root)
    if binding.native_runtime_scope is None:
        # R1 and custom resolvers may lack a pinned ledger. Prove the checkout
        # belongs to this repo when inspecting those bindings.
        _require_shared_repository(config, Path(binding.workspace_root), time.monotonic() + _AUTHORITY_TIMEOUT_SECONDS)
    elif binding.native_runtime_scope != _runtime_scope(config):
        raise OrcaBindingRefusal("native_lane_identity_mismatch", "configured runtime differs from the bound ledger")


def resolve_native_lane_authority(task_ref: str, lane_id: str) -> NativeLaneAuthority:
    """Read the configured handoff registry and Git without bootstrapping state."""
    from workbay_handoff_mcp.lanes_recording import _get_lane_row
    from workbay_handoff_mcp.shared_schema import bounded_handoff_read

    from workbay_orchestrator_mcp import api

    from .lane_manifest import load_manifest

    deadline = time.monotonic() + _AUTHORITY_TIMEOUT_SECONDS
    try:
        config = api.get_runtime_config()
        row = bounded_handoff_read(
            config.db_path, lambda conn: _get_lane_row(conn, task_ref, lane_id), deadline=deadline
        )
        if row is None or not _safe_text(row["worktree_path"]) or not Path(row["worktree_path"]).is_absolute():
            raise OrcaBindingRefusal("native_lane_authority_unavailable", "no registered lane checkout")
        checkout = Path(row["worktree_path"]).resolve(strict=True)
        _require_shared_repository(config, checkout, deadline)
        manifest = load_manifest(task_ref, orchestrator_root=str(config.workspace_root))
        base = manifest["lanes"].get(lane_id, {}).get("base_sha")
        if not isinstance(base, str) or not _GIT_OID.fullmatch(base):
            raise OrcaBindingRefusal("native_lane_authority_unavailable", "lane manifest has no pinned base commit")
        source = _authority_git(checkout, deadline, "rev-parse", "--verify", "HEAD^{commit}")
        tree = _authority_git(checkout, deadline, "rev-parse", "--verify", f"{source}^{{tree}}")
        _authority_git(checkout, deadline, "rev-parse", "--verify", f"{base}^{{commit}}")
        return NativeLaneAuthority(
            row["task_ref"],
            row["lane_id"],
            str(checkout),
            _repository_id(checkout, deadline),
            base,
            source,
            tree,
            _runtime_scope(config),
        )
    except OrcaBindingRefusal:
        raise
    except (RuntimeError, OSError, sqlite3.Error, ValueError) as exc:
        raise OrcaBindingRefusal("native_lane_authority_unavailable", "could not read the registered lane") from exc


def _require_lane_authority(identity: DispatchIdentity, resolve: LaneAuthorityResolver) -> NativeLaneAuthority:
    authority = resolve(identity.task_ref, identity.lane_id)
    if not isinstance(authority, NativeLaneAuthority):
        raise OrcaBindingRefusal("native_lane_authority_unavailable", "no evidence for the registered lane")
    for field in fields(authority):
        if field.name != "runtime_scope" and getattr(authority, field.name) != getattr(identity, field.name):
            raise OrcaBindingRefusal("native_lane_identity_mismatch", f"{field.name} differs from the registered lane")
    return authority


def _unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _finite_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("nonfinite JSON value")
    return value


def decode_json_object(document: str | bytes) -> dict[str, Any]:
    payload = json.loads(
        document, object_pairs_hook=_unique_keys, parse_constant=_finite_float, parse_float=_finite_float
    )
    if not isinstance(payload, dict):
        raise ValueError("expected a JSON object")
    return payload


def _is_utc_timestamp(value: object) -> bool:
    if not isinstance(value, str) or "T" not in value:
        return False
    try:
        return datetime.fromisoformat(value).utcoffset() == timedelta(0)
    except ValueError:
        return False


def _observed_at(now_fn: Clock | None) -> str:
    observed = now_fn() if now_fn is not None else datetime.now(UTC)
    return observed.isoformat() if isinstance(observed, datetime) else observed


def _pending(receipt: dict[str, Any]) -> bool:
    outcome = receipt.get("outcome")
    if outcome is None:
        # The immediate native queue acknowledgement carries status alone.
        return receipt.get("ok") is True and receipt.get("status") == "running"
    return isinstance(outcome, str) and outcome in _PENDING_OUTCOMES


def _unreadable(receipt: dict[str, Any]) -> bool:
    # The native hold with a known job uses remote_job_pending as its outcome.
    return receipt.get("outcome") == _UNREADABLE or receipt.get("reason") == _UNREADABLE


def _terminal_complete(receipt: dict[str, Any]) -> bool:
    outcome = receipt.get("outcome")
    status = receipt.get("status")
    terminal = receipt.get("terminal")
    return (
        isinstance(outcome, str)
        and outcome in _COMPLETE_OUTCOMES
        and receipt.get("ok") is True
        and (terminal is True or ("terminal" not in receipt and status in _DONE_STATUSES))
        and (status is None or status in _DONE_STATUSES)
        and receipt.get("state") in (None, *_DONE_STATUSES)
        and receipt.get("failed", False) is False
        and receipt.get("failed_stage") is None
        and receipt.get("ceremony_status") != "failed"
        and receipt.get("reason") != _UNREADABLE
        and not _object(receipt.get("custody")).get("hold")
    )


def _object(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _closure_degradation(receipt: dict[str, Any]) -> dict[str, Any]:
    for key in ("slice_closure", "close_slice"):
        closure = _object(receipt.get(key))
        for data in (closure, _object(closure.get("data"))):
            if data.get("partial") is True or data.get("degraded") is True or data.get("side_effect_failures"):
                return {"degraded": True, "degradation_reason": "slice_closure_partial"}
    return {}


def _native_candidate(receipt: dict[str, Any]) -> str | None:
    # Offload's normal terminal payload names the result in tip_sha and the
    # slice closure. A completion envelope may also carry commit_sha.
    candidates = (
        receipt.get("commit_sha"),
        receipt.get("tip_sha"),
        _object(receipt.get("slice_closure")).get("commit_sha"),
    )
    candidate = None
    for value in candidates:
        if value is None:
            continue
        if not isinstance(value, str) or not _GIT_OID.fullmatch(value) or candidate not in (None, value):
            raise OrcaBindingRefusal("native_identity_mismatch", "native candidate commit is invalid or contradictory")
        candidate = value
    return candidate


def _verified_candidate(receipt: object, binding: DispatchBinding, candidate: str) -> bool:
    evidence = _object(receipt)
    return (
        evidence.get("verified") is True
        and evidence.get("commit_sha", evidence.get("source_sha")) == candidate
        and evidence.get("source_sha", binding.source_sha) in (binding.source_sha, candidate)
        and all(
            evidence.get(key, getattr(binding, key)) == getattr(binding, key)
            for key in ("pass_id", "task_ref", "lane_id")
        )
    )


def _validated_candidate(receipt: dict[str, Any], candidate: str) -> bool:
    validation = _object(receipt.get("validation_receipt"))
    operation = _object(receipt.get("review_dispatch_payload"))
    operation_id = receipt.get("validation_operation_id")
    freeze_sha = validation.get("oracle_freeze_sha256")
    if (
        receipt.get("validation_gate_passed") is not True
        or not _safe_text(freeze_sha)
        or not _safe_text(operation_id)
        or operation.get("operation_id") != operation_id
        or operation.get("commit_sha") != candidate
        or operation.get("validation_receipt") != validation
    ):
        return False
    from workbay_protocol.validation_contract import verify_validation_receipt

    return verify_validation_receipt(validation, candidate, freeze_sha).overall_status == "pass"


def _reviewed_candidate(receipt: dict[str, Any], binding: DispatchBinding, candidate: str) -> bool:
    harvest = _object(receipt.get("findings_harvest"))
    judgment = _object(harvest.get("judgment_receipt"))
    actor = _object(judgment.get("actor"))
    branch = receipt.get("branch") or actor.get("branch")
    return (
        receipt.get("harvest_verdict") in ("reviewed_clean", "recorded")
        and _object(harvest.get("review_run_receipt")).get("status") == "recorded"
        and not harvest.get("blocking_findings")
        and not harvest.get("unrecorded_ids")
        and judgment.get("status") == "published"
        and judgment.get("run_id") == binding.pass_id == harvest.get("review_run_id")
        and judgment.get("verdict") in ("pass", "pass_with_findings")
        and actor.get("commit_sha") == candidate
        and actor.get("lane_id") == binding.lane_id
        and actor.get("branch") in (None, branch)
        and judgment.get("subject_path") in (None, branch)
    )


def _accepted_candidate(binding: DispatchBinding) -> bool:
    receipt = binding.native_receipt or {}
    if binding.execution_settings is None or not _terminal_complete(receipt):
        return False
    if any(receipt.get(key) != getattr(binding, key) for key in ("pass_id", "task_ref", "lane_id")):
        return False
    candidate = _native_candidate(receipt)
    if candidate is None:
        return False
    closure = _object(receipt.get("slice_closure"))
    if (
        closure.get("merge_ready") is False
        or _closure_degradation(receipt)
        or _native_settings_mismatch(binding)
        or receipt.get("validation_gate_passed") is False
        or receipt.get("validation_review_disposition") not in (None, "converged")
        or receipt.get("review") in ("pending", "refused", "skipped_self_review", "skipped_unparseable")
    ):
        return False
    if receipt["outcome"] == "review_complete":
        lane_kind = receipt.get("lane_kind")
        review_lane = lane_kind == "review" or (lane_kind is None and receipt.get("self_verify_gate") == "skipped")
        # The review lane's product is the recorded judgment of its unchanged source.
        return review_lane and candidate == binding.source_sha and _reviewed_candidate(receipt, binding, candidate)
    if receipt.get("merge_status") != "merge_ready":
        return False
    validated = _validated_candidate(receipt, candidate)
    gate = _object(receipt.get("verified_gate_evidence"))
    verified = (
        (validated and bool(_object(receipt.get("validation_receipt")).get("tier_results")))
        or _verified_candidate(receipt.get("verification_receipt"), binding, candidate)
        or (
            gate.get("ok") is True
            and gate.get("persisted") is True
            and gate.get("tip") == candidate
            and all(gate.get(key) == getattr(binding, key) for key in ("pass_id", "task_ref", "lane_id"))
        )
    )
    return verified and (
        (validated and receipt.get("validation_review_disposition") == "converged")
        or _reviewed_candidate(receipt, binding, candidate)
        or _verified_candidate(receipt.get("review_receipt"), binding, candidate)
    )


def _observe_id(value: object, prior: str | None, label: str) -> str | None:
    if value is None:
        return prior
    if not _safe_text(value) or (prior is not None and value != prior):
        raise OrcaBindingRefusal("native_identity_mismatch", f"native {label} disagrees with the binding")
    return value


def _native_correlation(receipt: dict[str, Any], binding: DispatchBinding) -> tuple[str | None, str | None]:
    """Validate native-issued correlation without crossing dispatch ID namespaces."""
    expected = {
        "pass_id": binding.pass_id,
        "task_ref": binding.task_ref,
        "lane_id": binding.lane_id,
        "worktree_path": binding.workspace_root,
        "source_sha": binding.source_sha,
    }
    job = binding.native_job_id
    inbox_dispatch = binding.native_dispatch_id
    for scope in (receipt, _object(receipt.get("progress"))):
        for name in expected.keys() & scope.keys():
            if scope[name] != expected[name]:
                raise OrcaBindingRefusal("native_identity_mismatch", f"native {name} disagrees with the binding")
        # Offload names its pass baseline base_sha. That is the lane's
        # starting HEAD, which can be ahead of the manifest base.
        for start in (
            scope.get("base_sha"),
            scope.get("start_head_ref"),
            _object(scope.get("completion_config")).get("start_head_ref"),
        ):
            if start not in (None, binding.source_sha):
                raise OrcaBindingRefusal("native_identity_mismatch", "native start HEAD disagrees with the binding")
        _native_candidate(scope)
        job = _observe_id(scope.get("job_id"), job, "job ID")
        job = _observe_id(scope.get("native_job_id"), job, "job ID")
        inbox_dispatch = _observe_id(scope.get("dispatch_id"), inbox_dispatch, "inbox dispatch ID")
    return job, inbox_dispatch


def _matches_native_setting(backend: str, field: str, value: object, expected: object) -> bool:
    if field == "token_budget":
        return type(value) is int and value == expected
    if field != "speed":
        return value == expected and not isinstance(value, bool)
    if value is not None and not isinstance(value, str):
        return False
    from .lane_routing import InvalidSpeed, normalize_speed

    with suppress(InvalidSpeed):
        return normalize_speed(backend, value) == normalize_speed(backend, expected)
    return False


def _require_native_fields(backend: str, path: str, observed: dict[str, Any], expected: Mapping[str, object]) -> None:
    for field, value in expected.items():
        if field in observed and not _matches_native_setting(backend, field, observed[field], value):
            raise OrcaBindingRefusal(
                _NATIVE_SETTINGS_MISMATCH, f"{path}.{field} disagrees with the bound execution settings"
            )


def _is_concrete_effort(value: object) -> TypeGuard[str]:
    from workbay_protocol.reasoning_effort import CONCRETE_EFFORTS

    return isinstance(value, str) and value in CONCRETE_EFFORTS


def _native_settings_object(value: object, path: str) -> dict[str, Any]:
    if value is not None and not isinstance(value, dict):
        raise OrcaBindingRefusal(_NATIVE_SETTINGS_MISMATCH, f"{path} is not an object")
    return _object(value)


def _native_execution_routes(scope: dict[str, Any], label: str, pass_id: str) -> Iterator[tuple[str, dict[str, Any]]]:
    cycle = _object(scope.get("review_cycle"))
    # Running state carries the decision directly, while the result wraps it.
    for path, reservation in (("review_cycle", cycle), ("review_cycle.reservation", _object(cycle.get("reservation")))):
        route_path = f"{label}.{path}.row.required_route"
        route = _native_settings_object(_object(reservation.get("row")).get("required_route"), route_path)
        if route:
            yield route_path, route

    dispatch_path = f"{label}.dispatch_receipt"
    dispatch = _native_settings_object(scope.get("dispatch_receipt"), dispatch_path)
    effective_path = f"{dispatch_path}.routing_effective"
    effective = _native_settings_object(dispatch.get("routing_effective"), effective_path)
    if effective:
        yield effective_path, effective

    local = dispatch.get("pass_history", {})
    if not isinstance(local, dict):
        raise OrcaBindingRefusal(_NATIVE_SETTINGS_MISMATCH, f"{dispatch_path}.pass_history is not an object")
    if "routing_history" in local:
        path = f"{dispatch_path}.pass_history.routing_history"
        history = local["routing_history"]
        if not isinstance(history, list):
            raise OrcaBindingRefusal(_NATIVE_SETTINGS_MISMATCH, f"{path} is not a list")
        current_pass_only = True
    else:
        # Older receipts may contain routes for several passes. Untagged
        # segments cannot establish the route of this dispatch.
        path = f"{dispatch_path}.routing_history"
        history = dispatch.get("routing_history")
        if not isinstance(history, list):
            return
        current_pass_only = False
    for index, segment in enumerate(history):
        if not current_pass_only and _object(segment).get("pass_id") != pass_id:
            continue
        route_path = f"{path}[{index}].routing_effective"
        route = _object(_object(segment).get("routing_effective"))
        if not route.keys() & {*_NATIVE_ROUTE_FIELDS, "effort"}:
            raise OrcaBindingRefusal(_NATIVE_SETTINGS_MISMATCH, f"{route_path} is missing or malformed")
        yield route_path, route


def _canonical_execution_route(settings: ExecutionSettings, effort: str | None) -> dict[str, Any]:
    from .review_cycle_ledger import canonical_route

    try:
        route = canonical_route({"backend": settings.backend, "model": settings.model, "effort": effort})
    except ValueError as exc:
        raise OrcaBindingRefusal(
            _NATIVE_SETTINGS_MISMATCH, "the bound request has no provable canonical execution route"
        ) from exc
    return {**route, "speed": settings.speed}


def _reconcile_native_settings(
    receipt: dict[str, Any], binding: DispatchBinding, prior_effort: str | None
) -> str | None:
    """Return the first verified concrete effort after checking all native evidence."""
    settings = binding.execution_settings
    if settings is None or not receipt:
        return prior_effort
    from workbay_protocol.reasoning_effort import EFFORT_MODES

    requested_effort = settings.reasoning_effort
    policy_request = requested_effort in EFFORT_MODES
    required_effort = None if policy_request else requested_effort
    if requested_effort == "inherit":
        from .effort_policy import default_effort_for_model

        required_effort = default_effort_for_model(settings.backend, settings.model)
        if not _is_concrete_effort(required_effort):
            raise OrcaBindingRefusal(_NATIVE_SETTINGS_MISMATCH, "the bound model has no curated effort default")

    expected_settings = {field: getattr(settings, field) for field in _NATIVE_SETTING_FIELDS}
    expected_request = {field: expected_settings[field] for field in _NATIVE_ROUTE_FIELDS}
    expected_request["effort"] = requested_effort
    policy_provenance = prior_effort is not None
    efforts: list[tuple[str, object]] = []
    if prior_effort is not None:
        efforts.append((f"receipt.{_NATIVE_CONCRETE_EFFORT}", prior_effort))
    routes: list[tuple[str, dict[str, Any]]] = []
    progress = _object(receipt.get("progress"))
    # The native poll projects the first completion identity into running progress.
    running_policy_snapshot = (
        policy_request
        and receipt.get("outcome") == "still_running"
        and receipt.get("terminal") is False
        and progress.get("status") == "running"
    )
    for label, scope in (("receipt", receipt), ("progress", progress)):
        requested = _native_settings_object(scope.get("routing_requested"), f"{label}.routing_requested")
        policy = _native_settings_object(scope.get("routing_effort_policy"), f"{label}.routing_effort_policy")
        for field, value in expected_request.items():
            if field in requested and requested[field] != value:
                raise OrcaBindingRefusal(
                    _NATIVE_SETTINGS_MISMATCH, f"{label}.routing_requested.{field} disagrees with the bound request"
                )
        if "requested" in policy and policy["requested"] != requested_effort:
            raise OrcaBindingRefusal(
                _NATIVE_SETTINGS_MISMATCH, f"{label}.routing_effort_policy.requested disagrees with the bound request"
            )
        if "concrete" in policy:
            efforts.append((f"{label}.routing_effort_policy.concrete", policy["concrete"]))
        policy_provenance |= requested.get("effort") == requested_effort or (
            policy.get("requested") == requested_effort and "concrete" in policy
        )

        completion_path = f"{label}.completion_config"
        completion = _native_settings_object(scope.get("completion_config"), completion_path)
        for path, observed in ((completion_path, completion), (label, scope)):
            _require_native_fields(settings.backend, path, observed, expected_settings)
            if "reasoning_effort" in observed:
                effort = observed["reasoning_effort"]
                if running_policy_snapshot and label == "progress" and effort == requested_effort:
                    continue
                efforts.append((f"{path}.reasoning_effort", effort))
        routes.extend(_native_execution_routes(scope, label, binding.pass_id))

    efforts.extend((f"{path}.effort", route["effort"]) for path, route in routes if "effort" in route)

    for path, value in efforts:
        if not _is_concrete_effort(value):
            raise OrcaBindingRefusal(_NATIVE_SETTINGS_MISMATCH, f"{path} is not a concrete effort")
        if required_effort is not None and value != required_effort:
            raise OrcaBindingRefusal(
                _NATIVE_SETTINGS_MISMATCH, f"{path} disagrees with the bound effort {required_effort}"
            )
        if policy_request and not policy_provenance:
            raise OrcaBindingRefusal(_NATIVE_SETTINGS_MISMATCH, f"{path} lacks corroborating native effort policy")
        if prior_effort is not None and value != prior_effort:
            raise OrcaBindingRefusal(
                _NATIVE_SETTINGS_MISMATCH, f"{path} disagrees with the verified concrete effort {prior_effort}"
            )
        prior_effort = value

    if routes:
        route_effort = prior_effort if policy_request else requested_effort
        expected_route = _canonical_execution_route(settings, route_effort)
        for path, route in routes:
            _require_native_fields(settings.backend, path, route, expected_route)
    return prior_effort


def _recorded_native_effort(binding: DispatchBinding) -> str | None:
    receipt = binding.native_receipt or {}
    return _reconcile_native_settings(receipt, binding, receipt.get(_NATIVE_CONCRETE_EFFORT))


def _native_settings_mismatch(binding: DispatchBinding) -> str | None:
    if binding.uncertainty_reason == _NATIVE_SETTINGS_MISMATCH:
        return binding.uncertainty_detail
    try:
        _recorded_native_effort(binding)
    except OrcaBindingRefusal as exc:
        return exc.detail
    return None


@dataclass(frozen=True, slots=True)
class DispatchBinding(DispatchIdentity):
    pass_id: str
    lifecycle_phase: str
    observed_at: str
    generation: int = 1
    schema_version: int = _VERSION
    native_job_id: str | None = None
    native_outcome: str | None = None
    native_receipt: dict[str, Any] | None = None
    settlement_payload: dict[str, Any] | None = None
    carrier_kind: str = _CARRIER
    execution_settings: ExecutionSettings | None = None
    native_runtime_scope: dict[str, str] | None = None
    native_dispatch_id: str | None = None
    uncertainty_reason: str | None = None
    uncertainty_detail: str | None = None

    def __post_init__(self) -> None:
        DispatchIdentity.__post_init__(self)
        if type(self.schema_version) is not int or self.schema_version != _VERSION:
            raise OrcaBindingRefusal("invalid_binding", "unsupported binding schema version")
        if self.pass_id != derive_pass_id(self) or self.carrier_kind != _CARRIER:
            raise OrcaBindingRefusal("invalid_binding", "pass ID or carrier does not match the binding contract")
        if type(self.generation) is not int or self.generation < 1 or not _is_utc_timestamp(self.observed_at):
            raise OrcaBindingRefusal("invalid_binding", "expected a positive generation and a UTC observation time")
        if not isinstance(self.lifecycle_phase, str) or self.lifecycle_phase not in ALLOWED_TRANSITIONS:
            raise OrcaBindingRefusal("invalid_binding", "unknown binding phase")
        if self.execution_settings is not None and (
            not isinstance(self.execution_settings, ExecutionSettings)
            or self.execution_settings.digest != self.settings_hash
        ):
            raise OrcaBindingRefusal("invalid_binding", "execution settings do not match the binding hash")
        if self.native_runtime_scope is not None and (
            not isinstance(self.native_runtime_scope, dict)
            or self.native_runtime_scope.keys() != set(_RUNTIME_SCOPE_FIELDS)
            or not all(_safe_text(path) and Path(path).is_absolute() for path in self.native_runtime_scope.values())
        ):
            raise OrcaBindingRefusal("invalid_binding", "expected an absolute runtime workspace and ledger scope")
        if self.lifecycle_phase == _SUBMIT_UNKNOWN:
            if not _safe_text(self.uncertainty_reason) or not _safe_text(self.uncertainty_detail):
                raise OrcaBindingRefusal("invalid_binding", "uncertain binding must carry a reason and detail")
        elif self.uncertainty_reason is not None or self.uncertainty_detail is not None:
            raise OrcaBindingRefusal("invalid_binding", "uncertainty exists outside the uncertain phase")
        if self.native_receipt is not None and not isinstance(self.native_receipt, dict):
            raise OrcaBindingRefusal("invalid_binding", "native receipt must be an object")
        receipt = self.native_receipt or {}
        if _NATIVE_CONCRETE_EFFORT in receipt and (
            self.execution_settings is None or not _is_concrete_effort(receipt[_NATIVE_CONCRETE_EFFORT])
        ):
            raise OrcaBindingRefusal("invalid_binding", "expected a verified concrete effort for the bound request")
        if self.native_outcome != receipt.get("outcome") or (
            self.native_outcome is not None and not isinstance(self.native_outcome, str)
        ):
            raise OrcaBindingRefusal("invalid_binding", "native outcome does not match the receipt")
        if self.native_job_id is not None and not _safe_text(self.native_job_id):
            raise OrcaBindingRefusal("invalid_binding", "native job ID must be a safe, nonempty string")
        if self.native_dispatch_id is not None and not _safe_text(self.native_dispatch_id):
            raise OrcaBindingRefusal("invalid_binding", "native inbox dispatch ID must be a safe, nonempty string")
        if _native_correlation(receipt, self) != (self.native_job_id, self.native_dispatch_id):
            raise OrcaBindingRefusal("invalid_binding", "native correlation is missing from the binding")
        if self.lifecycle_phase == _PREPARED and any(
            value is not None for value in (self.native_receipt, self.native_job_id, self.native_dispatch_id)
        ):
            raise OrcaBindingRefusal("invalid_binding", "prepared binding already contains native evidence")
        if self.lifecycle_phase == _NATIVE_PENDING and not _pending(receipt):
            raise OrcaBindingRefusal("invalid_binding", "pending binding has no native pending receipt")
        if (
            self.execution_settings is not None
            and self.lifecycle_phase in _SETTLEABLE
            and not _terminal_complete(receipt)
        ):
            raise OrcaBindingRefusal("invalid_binding", "terminal binding has no eligible native terminal receipt")
        if self.lifecycle_phase == _SETTLED:
            # Check the saved payload's identity. Replay checks current eligibility.
            if not isinstance(self.settlement_payload, dict) or (
                self.execution_settings is not None
                and (
                    self.settlement_payload.get("product_accepted") is not True
                    or _canonical_json(self.settlement_payload) != _canonical_json(_settlement_payload(self))
                )
            ):
                raise OrcaBindingRefusal("invalid_binding", "settled payload does not match the binding")
        elif self.settlement_payload is not None:
            raise OrcaBindingRefusal("invalid_binding", "settlement payload exists before settlement")

    @property
    def identity(self) -> DispatchIdentity:
        return DispatchIdentity(**_identity_fields(self))


_BINDING_FIELDS = frozenset(field.name for field in fields(DispatchBinding))
_R4_BINDING_FIELDS = _BINDING_FIELDS | {"native_concrete_effort"}
_LEGACY_BINDING_FIELDS = _BINDING_FIELDS - {
    "execution_settings",
    "native_runtime_scope",
    "native_dispatch_id",
    "uncertainty_reason",
    "uncertainty_detail",
}


def _decode_binding(payload: dict[str, Any]) -> DispatchBinding:
    if payload.keys() == _LEGACY_BINDING_FIELDS:
        # Preserve R1 evidence and its pass ID. No request settings can be
        # reconstructed from an old binding, so it can only be inspected.
        receipt = _object(payload.get("native_receipt"))
        progress = _object(receipt.get("progress"))
        payload["native_dispatch_id"] = _observe_id(progress.get("dispatch_id"), receipt.get("dispatch_id"), "inbox ID")
        if payload["lifecycle_phase"] in (_HELD, _NATIVE_PENDING) and _unreadable(receipt):
            payload.update(
                lifecycle_phase=_SUBMIT_UNKNOWN, uncertainty_reason=_UNREADABLE, uncertainty_detail=_UNREADABLE
            )
        elif payload["lifecycle_phase"] == _SUBMIT_UNKNOWN:
            payload.update(
                uncertainty_reason="native_reconciliation_uncertain",
                uncertainty_detail="legacy binding did not record the uncertainty reason",
            )
    elif payload.keys() in (_BINDING_FIELDS, _R4_BINDING_FIELDS):
        if payload["execution_settings"] is not None:
            payload["execution_settings"] = ExecutionSettings(**payload["execution_settings"])
        if "native_concrete_effort" in payload:
            # Restore R4 custody in memory. Every saved record uses the base schema.
            concrete_effort = payload.pop("native_concrete_effort")
            receipt = payload["native_receipt"]
            if isinstance(receipt, dict):
                receipt.pop(_NATIVE_CONCRETE_EFFORT, None)
                if concrete_effort is not None:
                    receipt[_NATIVE_CONCRETE_EFFORT] = concrete_effort
            elif concrete_effort is not None:
                raise ValueError("R4 concrete effort requires a native receipt")
    else:
        raise ValueError("unexpected binding fields")
    return DispatchBinding(**payload)


def _settlement_payload(binding: DispatchBinding, *, degradation: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "carrier_kind": binding.carrier_kind,
        "dispatch_id": binding.dispatch_id,
        "generation": binding.generation,
        "native_dispatch_id": binding.native_dispatch_id,
        "native_job_id": binding.native_job_id,
        "native_outcome": binding.native_outcome,
        "observed_at": binding.observed_at,
        "orca_task_id": binding.orca_task_id,
        "pass_id": binding.pass_id,
        "product_accepted": not degradation,
        "run_id": binding.run_id,
        "schema_version": _VERSION,
        **(degradation or {}),
    }


@dataclass(frozen=True, slots=True)
class ManagedDispatchResult:
    binding: DispatchBinding
    reason: str | None = None
    detail: str | None = None

    def __post_init__(self) -> None:
        if self.reason is None:
            reason = self.binding.uncertainty_reason
            detail = self.binding.uncertainty_detail
            if mismatch := _native_settings_mismatch(self.binding):
                reason, detail = _NATIVE_SETTINGS_MISMATCH, mismatch
            elif reason is None:
                reason = _closure_degradation(self.binding.native_receipt or {}).get("degradation_reason")
            object.__setattr__(self, "reason", reason)
            object.__setattr__(self, "detail", detail)

    @property
    def accepted_for_settlement(self) -> bool:
        return self.binding.lifecycle_phase in _SETTLEABLE and _accepted_candidate(self.binding)

    @property
    def product_accepted(self) -> bool:
        return self.accepted_for_settlement

    def as_dict(self) -> dict[str, Any]:
        accepted = self.accepted_for_settlement
        return {
            **asdict(self.binding),
            "accepted_for_settlement": accepted,
            "product_accepted": accepted,
            "reason": self.reason,
            "detail": self.detail,
            **_closure_degradation(self.binding.native_receipt or {}),
        }


@dataclass(frozen=True, slots=True)
class ManagedSettlementResult:
    binding: DispatchBinding
    settlement_payload: dict[str, Any]


def _require_private(fd: int, name: str, *, directory: bool = False) -> None:
    info = os.fstat(fd)
    expected_mode = 0o700 if directory else 0o600
    valid_kind = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode) and info.st_nlink == 1
    if not valid_kind or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != expected_mode:
        raise OrcaBindingRefusal("unsafe_binding_path", f"{name} must have a private owner, type and mode")


@dataclass(frozen=True, slots=True)
class _LockedDispatch:
    directory_fd: int
    dispatch_id: str
    digest: str

    @property
    def filename(self) -> str:
        return f"{self.digest}.json"

    def load(self) -> DispatchBinding | None:
        try:
            fd = os.open(self.filename, os.O_RDONLY | _FILE_FLAGS, dir_fd=self.directory_fd)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, encoding="utf-8") as stream:
            _require_private(stream.fileno(), self.filename)
            try:
                binding = _decode_binding(decode_json_object(stream.read()))
                if binding.dispatch_id != self.dispatch_id:
                    raise ValueError("binding belongs to a different dispatch")
                return binding
            except (TypeError, ValueError, RecursionError, OrcaBindingRefusal) as exc:
                raise OrcaBindingRefusal("binding_corrupt", f"invalid record for {self.filename}") from exc

    def save(self, binding: DispatchBinding) -> None:
        if binding.dispatch_id != self.dispatch_id:
            raise OrcaBindingRefusal("dispatch_identity_mismatch", "cannot write another dispatch's binding")
        payload = _canonical_json(asdict(binding))
        temp = f".{self.digest}.{uuid.uuid4().hex}.tmp"
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _FILE_FLAGS, 0o600, dir_fd=self.directory_fd)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                os.fchmod(stream.fileno(), 0o600)
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temp, self.filename, src_dir_fd=self.directory_fd, dst_dir_fd=self.directory_fd)
            os.fsync(self.directory_fd)
        finally:
            with suppress(FileNotFoundError):
                os.unlink(temp, dir_fd=self.directory_fd)


class DispatchBindingStore:
    """Private binding directory under an existing parent on the owning host."""

    def __init__(self, directory: str | Path, *, lock_timeout_seconds: float = 5.0) -> None:
        if (
            isinstance(lock_timeout_seconds, bool)
            or not isinstance(lock_timeout_seconds, (int, float))
            or not 0 <= lock_timeout_seconds <= 60
        ):
            raise OrcaBindingRefusal("invalid_binding_lock_timeout", "lock timeout must be between 0 and 60 seconds")
        self.directory = Path(directory).absolute()
        self.lock_timeout_seconds = lock_timeout_seconds

    @contextmanager
    def locked(self, dispatch_id: str) -> Iterator[_LockedDispatch]:
        if not _safe_text(dispatch_id):
            raise OrcaBindingRefusal("invalid_dispatch_identity", "dispatch_id must be a safe, nonempty string")
        digest = hashlib.sha256(dispatch_id.encode("utf-8")).hexdigest()
        lock_name = f"{digest}.lock"
        try:
            with ExitStack() as stack:
                parent_fd = os.open(self.directory.parent, _DIR_FLAGS)
                stack.callback(os.close, parent_fd)
                with suppress(FileExistsError):
                    os.mkdir(self.directory.name, 0o700, dir_fd=parent_fd)
                directory_fd = os.open(self.directory.name, _DIR_FLAGS | os.O_NOFOLLOW, dir_fd=parent_fd)
                stack.callback(os.close, directory_fd)
                _require_private(directory_fd, "binding directory", directory=True)
                lock_fd = os.open(lock_name, os.O_RDWR | os.O_CREAT | _FILE_FLAGS, 0o600, dir_fd=directory_fd)
                stack.callback(os.close, lock_fd)
                _require_private(lock_fd, lock_name)
                self._acquire(lock_fd)
                # Another dispatch could have just created the directory.
                os.fsync(parent_fd)
                yield _LockedDispatch(directory_fd, dispatch_id, digest)
        except OSError as exc:
            if exc.errno in {errno.ELOOP, errno.ENOTDIR, errno.EISDIR}:
                raise OrcaBindingRefusal(
                    "unsafe_binding_path", "binding paths must be directories or regular files"
                ) from exc
            raise OrcaBindingRefusal(
                "binding_storage_error", f"binding filesystem operation failed (errno {exc.errno})"
            ) from exc

    def _acquire(self, fd: int) -> None:
        deadline = time.monotonic() + self.lock_timeout_seconds
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except BlockingIOError as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise OrcaBindingRefusal("binding_lock_timeout", "dispatch binding lock is busy") from exc
                time.sleep(min(0.05, remaining))


def _match_identity(
    dispatch_id: str, identity: DispatchIdentity | None, binding: DispatchBinding | None = None
) -> None:
    if identity is None:
        return
    if not isinstance(identity, DispatchIdentity):
        raise OrcaBindingRefusal("invalid_dispatch_identity", "expected a DispatchIdentity")
    if dispatch_id != identity.dispatch_id:
        raise OrcaBindingRefusal("dispatch_identity_mismatch", "dispatch_id differs from the expected identity")
    if binding is not None:
        for name in _IDENTITY_FIELDS:
            if getattr(identity, name) != getattr(binding, name):
                raise OrcaBindingRefusal("dispatch_identity_mismatch", f"{name} differs from the stored binding")


def _load_binding(record: _LockedDispatch, expected: DispatchIdentity | None) -> DispatchBinding:
    binding = record.load()
    if binding is None:
        raise OrcaBindingRefusal("binding_not_found", "dispatch has no recorded binding")
    _match_identity(record.dispatch_id, expected, binding)
    return binding


def _can_reconcile(binding: DispatchBinding) -> bool:
    # A sparse poll cannot clear a contradiction in this pass's fixed settings.
    return binding.lifecycle_phase in _RECONCILABLE and binding.uncertainty_reason != _NATIVE_SETTINGS_MISMATCH


def _transition_fields(binding: DispatchBinding, phase: str, now_fn: Clock | None) -> dict[str, Any]:
    if phase not in ALLOWED_TRANSITIONS[binding.lifecycle_phase]:
        raise OrcaBindingRefusal(
            "invalid_binding_transition", f"{binding.lifecycle_phase} cannot transition to {phase}"
        )
    return {"lifecycle_phase": phase, "observed_at": _observed_at(now_fn), "generation": binding.generation + 1}


def _update(
    record: _LockedDispatch, binding: DispatchBinding, phase: str, now_fn: Clock | None, **changes: Any
) -> DispatchBinding:
    updated = replace(binding, **_transition_fields(binding, phase, now_fn), **changes)
    record.save(updated)
    return updated


def _uncertain(
    record: _LockedDispatch, binding: DispatchBinding, reason: str, detail: str, now_fn: Clock | None, **changes: Any
) -> ManagedDispatchResult:
    updated = _update(
        record, binding, _SUBMIT_UNKNOWN, now_fn, uncertainty_reason=reason, uncertainty_detail=detail, **changes
    )
    return ManagedDispatchResult(updated)


def _native_observation(
    record: _LockedDispatch,
    binding: DispatchBinding,
    native: NativeCall,
    *,
    query: bool,
    now_fn: Clock | None,
    **kwargs: Any,
) -> ManagedDispatchResult:
    try:
        # Old records can still carry verified effort in their latest receipt.
        prior_effort = _recorded_native_effort(binding)
    except OrcaBindingRefusal as exc:
        return _uncertain(record, binding, exc.reason, exc.detail, now_fn)
    reason = "native_reconciliation_uncertain" if query else "native_submit_uncertain"
    try:
        value = native(pass_id=binding.pass_id, task_ref=binding.task_ref, lane_id=binding.lane_id, **kwargs)
        if not isinstance(value, dict) or not value:
            raise ValueError("expected a nonempty native receipt")
        receipt = decode_json_object(_canonical_json(value).encode("utf-8"))
        outcome = receipt.get("outcome")
        if outcome is not None and not isinstance(outcome, str):
            raise ValueError("native outcome must be a string")
    except Exception as exc:
        return _uncertain(record, binding, reason, type(exc).__name__, now_fn)

    try:
        job, inbox_dispatch = _native_correlation(receipt, binding)
        if outcome == "task_mismatch":
            raise OrcaBindingRefusal("native_identity_mismatch", "native pass belongs to another task")
    except OrcaBindingRefusal as exc:
        # A malformed correlation receipt cannot prove the submission had no effect.
        _uncertain(record, binding, exc.reason, exc.detail, now_fn)
        raise

    # This receipt key is coordinator-owned. Only prior or newly verified
    # effort can occupy it, including when the new observation is sparse.
    receipt.pop(_NATIVE_CONCRETE_EFFORT, None)
    if prior_effort is not None:
        receipt[_NATIVE_CONCRETE_EFFORT] = prior_effort
    observation = {
        "native_receipt": receipt,
        "native_outcome": outcome,
        "native_job_id": job,
        "native_dispatch_id": inbox_dispatch,
    }
    try:
        concrete_effort = _reconcile_native_settings(receipt, binding, prior_effort)
    except OrcaBindingRefusal as exc:
        return _uncertain(record, binding, exc.reason, exc.detail, now_fn, **observation)
    if concrete_effort is not None:
        receipt[_NATIVE_CONCRETE_EFFORT] = concrete_effort
        settings = binding.execution_settings
        if settings is not None and settings.reasoning_effort != concrete_effort:
            # Keep the verified resolution in the standard field rollback readers use.
            prior_policy = _object(_object(binding.native_receipt).get("routing_effort_policy"))
            receipt["routing_effort_policy"] = {
                **prior_policy,
                **_object(receipt.get("routing_effort_policy")),
                "requested": settings.reasoning_effort,
                "concrete": concrete_effort,
            }
    if _unreadable(receipt):
        return _uncertain(record, binding, _UNREADABLE, "native pass ledger could not be read", now_fn, **observation)
    if receipt.get("terminal") is False and receipt.get("ok") is False:
        return _uncertain(
            record, binding, reason, "native observation failed before terminal state", now_fn, **observation
        )

    absent = outcome if outcome is not None else receipt.get("status")
    if (
        query
        and isinstance(absent, str)
        and absent in _ABSENT_OUTCOMES
        and receipt.get("ok") is False
        and receipt.get("terminal", True) is True
        and receipt.get("status") in (None, *_DONE_STATUSES, *_ABSENT_OUTCOMES)
        and receipt.get("state") in (None, *_DONE_STATUSES, *_ABSENT_OUTCOMES)
    ):
        reason = "native_pass_not_found"
        if binding.lifecycle_phase == _PREPARED:
            if (
                job is None
                and inbox_dispatch is None
                and concrete_effort is None
                and receipt.get("pass_id") == binding.pass_id
            ):
                return ManagedDispatchResult(binding, reason, absent)
            return _uncertain(
                record,
                binding,
                "native_reconciliation_uncertain",
                "absence reply lacks proof for the prepared pass",
                now_fn,
                **observation,
            )
        if concrete_effort != prior_effort:
            return _uncertain(record, binding, reason, absent, now_fn, **observation)
        return _uncertain(record, binding, reason, absent, now_fn)

    if _pending(receipt):
        phase = _NATIVE_PENDING
    elif _terminal_complete(receipt):
        phase = _NATIVE_TERMINAL
    elif receipt.get("terminal") is False or receipt.get("status") in ("admitted", "pending", "running", "queued"):
        return _uncertain(record, binding, reason, "native receipt is nonterminal", now_fn, **observation)
    elif outcome is None and not _safe_text(receipt.get("reason")):
        # The native API can return an untyped error after attempting queue publication.
        return _uncertain(record, binding, reason, "native reply has no typed outcome", now_fn, **observation)
    else:
        phase = _HELD
    updated = _update(record, binding, phase, now_fn, uncertainty_reason=None, uncertainty_detail=None, **observation)
    return ManagedDispatchResult(updated)


def await_native_pass(*, pass_id: str, task_ref: str, lane_id: str) -> dict[str, Any]:
    """Take one public native snapshot. The adapter checks any returned lane ID."""
    from workbay_orchestrator_mcp import api

    return api.await_offload_pass(pass_id=pass_id, task_ref=task_ref, wait_seconds=0)


def _run_native_pass(**kwargs: Any) -> dict[str, Any]:
    from workbay_orchestrator_mcp import api

    # A zero wait uses durable queue submission in this native API version.
    return api.run_offload_pass(**kwargs)


def _require_remote(backend: str) -> None:
    if isinstance(backend, str) and _BACKEND_NAME.fullmatch(backend) and not backend.startswith("local-"):
        from .offload_profiles import derive_remote_offload_backends

        if backend.endswith("-remote") or backend in derive_remote_offload_backends():
            return
    raise OrcaBindingRefusal("remote_backend_required", "managed dispatch requires an admitted remote backend")


def _require_budgets(token_budget: int, timeout_seconds: float, turn_timeout_seconds: float | None) -> None:
    if type(token_budget) is not int or token_budget <= 0:
        raise OrcaBindingRefusal("invalid_dispatch_budget", "token_budget must be a positive integer")
    for value in (timeout_seconds,) if turn_timeout_seconds is None else (timeout_seconds, turn_timeout_seconds):
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value <= float_info.max:
            raise OrcaBindingRefusal("invalid_dispatch_budget", "timeouts must be positive finite numbers")
    if turn_timeout_seconds is not None and turn_timeout_seconds > timeout_seconds:
        raise OrcaBindingRefusal("invalid_dispatch_budget", "turn_timeout_seconds exceeds timeout_seconds")


def submit_managed_dispatch(
    store: DispatchBindingStore,
    identity: DispatchIdentity,
    *,
    backend: str,
    model: str,
    reasoning_effort: str,
    token_budget: int,
    timeout_seconds: float,
    turn_timeout_seconds: float | None = None,
    speed: str | None = None,
    canon_proposal_path: str | None = None,
    run_pass_fn: NativeCall | None = None,
    await_pass_fn: NativeCall | None = None,
    resolve_lane_fn: LaneAuthorityResolver | None = None,
    now_fn: Clock | None = None,
) -> ManagedDispatchResult:
    if not isinstance(identity, DispatchIdentity):
        raise OrcaBindingRefusal("invalid_dispatch_identity", "expected a DispatchIdentity")
    settings = ExecutionSettings(
        backend=backend,
        model=model,
        reasoning_effort=reasoning_effort,
        token_budget=token_budget,
        timeout_seconds=timeout_seconds,
        turn_timeout_seconds=turn_timeout_seconds,
        speed=speed,
        canon_proposal_path=canon_proposal_path,
    )
    with store.locked(identity.dispatch_id) as record:
        binding = record.load()
        if binding is not None:
            _match_identity(identity.dispatch_id, identity, binding)
            if binding.execution_settings != settings:
                raise OrcaBindingRefusal(
                    "execution_settings_mismatch",
                    "request settings differ from the prepared settings or are unrecorded",
                )
            if not _can_reconcile(binding):
                return ManagedDispatchResult(binding)
            if await_pass_fn is None:
                from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError

                from workbay_orchestrator_mcp import api

                try:
                    config = api.get_runtime_config()
                except RuntimeNotConfiguredError as exc:
                    raise OrcaBindingRefusal(
                        "native_lane_authority_unavailable", "native runtime is unavailable"
                    ) from exc
                _require_bound_runtime(binding, config)
            result = _native_observation(record, binding, await_pass_fn or await_native_pass, query=True, now_fn=now_fn)
            if binding.lifecycle_phase != _PREPARED or result.reason != "native_pass_not_found":
                return result

        _require_remote(settings.backend)
        if settings.digest != identity.settings_hash:
            raise OrcaBindingRefusal("execution_settings_mismatch", "settings_hash differs from the execution request")
        authority = _require_lane_authority(identity, resolve_lane_fn or resolve_native_lane_authority)
        if binding is None:
            binding = DispatchBinding(
                **_identity_fields(identity),
                pass_id=derive_pass_id(identity),
                lifecycle_phase=_PREPARED,
                observed_at=_observed_at(now_fn),
                execution_settings=settings,
                native_runtime_scope=authority.runtime_scope,
            )
            record.save(binding)
        elif authority.runtime_scope != binding.native_runtime_scope:
            raise OrcaBindingRefusal("native_lane_identity_mismatch", "authority differs from the prepared ledger")

        return _native_observation(
            record,
            binding,
            run_pass_fn or _run_native_pass,
            query=False,
            now_fn=now_fn,
            wait_seconds=0,
            **asdict(settings),
        )


def read_managed_dispatch(
    store: DispatchBindingStore,
    dispatch_id: str,
    *,
    expected_identity: DispatchIdentity | None = None,
    await_pass_fn: NativeCall | None = None,
    now_fn: Clock | None = None,
) -> ManagedDispatchResult:
    """Reconcile live phases when a native runtime or query is available."""
    _match_identity(dispatch_id, expected_identity)
    with store.locked(dispatch_id) as record:
        binding = _load_binding(record, expected_identity)
        if not _can_reconcile(binding):
            return ManagedDispatchResult(binding)
        if await_pass_fn is None:
            from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError

            from workbay_orchestrator_mcp import api

            try:
                config = api.get_runtime_config()
            except RuntimeNotConfiguredError:
                return ManagedDispatchResult(binding)
            _require_bound_runtime(binding, config)
            await_pass_fn = await_native_pass
        return _native_observation(record, binding, await_pass_fn, query=True, now_fn=now_fn)


def settle_managed_dispatch(
    store: DispatchBindingStore,
    dispatch_id: str,
    *,
    expected_identity: DispatchIdentity,
    require_review_receipt: bool = False,
    review_receipt: dict[str, Any] | None = None,
    now_fn: Clock | None = None,
) -> ManagedSettlementResult:
    if not isinstance(expected_identity, DispatchIdentity):
        raise OrcaBindingRefusal("invalid_dispatch_identity", "settlement requires the expected dispatch identity")
    if type(require_review_receipt) is not bool:
        raise OrcaBindingRefusal("invalid_review_receipt_policy", "require_review_receipt must be a boolean")
    _match_identity(dispatch_id, expected_identity)
    with store.locked(dispatch_id) as record:
        binding = _load_binding(record, expected_identity)
        receipt = binding.native_receipt or {}
        if mismatch := _native_settings_mismatch(binding):
            raise OrcaBindingRefusal(_NATIVE_SETTINGS_MISMATCH, mismatch)
        if degradation := _closure_degradation(receipt):
            return ManagedSettlementResult(binding, _settlement_payload(binding, degradation=degradation))
        if binding.execution_settings is None:
            raise OrcaBindingRefusal("execution_settings_mismatch", "the original execution settings are unrecorded")
        if binding.lifecycle_phase not in _SETTLEABLE or not _accepted_candidate(binding):
            raise OrcaBindingRefusal(
                "dispatch_not_terminal_for_settlement", "binding has no verified and reviewed terminal native candidate"
            )
        if binding.settlement_payload is not None:
            return ManagedSettlementResult(binding, binding.settlement_payload)
        candidate = _native_candidate(receipt)
        if require_review_receipt and (
            candidate is None or not _verified_candidate(review_receipt, binding, candidate)
        ):
            raise OrcaBindingRefusal(
                "review_receipt_required", "settlement requires a verified review of the native candidate"
            )

        updates = _transition_fields(binding, _SETTLED, now_fn)
        payload = {
            **_settlement_payload(binding),
            "observed_at": updates["observed_at"],
            "generation": updates["generation"],
        }
        settled = replace(binding, **updates, settlement_payload=payload)
        record.save(settled)
        return ManagedSettlementResult(settled, payload)
