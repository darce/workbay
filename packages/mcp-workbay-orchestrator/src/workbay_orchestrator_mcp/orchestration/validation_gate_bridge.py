"""Persist review loop transitions and gate review dispatch on local validation."""

from __future__ import annotations

import os
import subprocess
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal, TypedDict

from pydantic import BaseModel, ConfigDict, TypeAdapter
from workbay_protocol.validation_contract import (
    CommitSha,
    OracleFreezeManifest,
    ValidationManifest,
    ValidationReceipt,
    ValidationTierResult,
    compute_oracle_freeze,
    discover_validation_manifest,
    load_validation_manifest,
    select_triggered_tiers,
)

from .learned_wave_cap import FLOCK_DEADLINE_S, bounded_file_lock
from .review_loop_fsm import (
    ExecutableCounterexample,
    ReviewLoopDispatch,
    ReviewLoopEffect,
    ReviewLoopEvent,
    ReviewLoopState,
    ReviewLoopTransition,
    transition_review_loop,
)
from .validation_runner import _git_output, _has_git_metadata, _remaining_seconds, run_validation_tiers

_COMMIT_SHA = TypeAdapter(CommitSha)


class ValidationGateError(ValueError):
    """A refusal to start or verify a validation gate operation."""

    def __init__(self, code: Literal["base_commit_unavailable", "changed_paths_mismatch"], message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code


class ReviewDispatchPayload(TypedDict):
    operation_id: str
    commit_sha: str
    changed_paths: tuple[str, ...]
    validation_receipt: dict[str, object]


@dataclass(frozen=True, slots=True)
class _PendingReviewAuthorization:
    dispatch_id: str
    execution_operation_id: str
    operation_id: str
    commit_sha: CommitSha
    receipt_sha256: str


@dataclass(frozen=True, slots=True)
class ReviewSettlementReceipt:
    """Evidence that a specific review converged, possibly with an advisory."""

    operation_id: str
    commit_sha: CommitSha
    verdict: Literal["pass", "block"]
    disposition: Literal["converged", "advisory_unreproduced"]


@dataclass(frozen=True, slots=True)
class BridgeStepResult:
    state: ReviewLoopState
    effects: tuple[ReviewLoopEffect, ...]
    receipt: ValidationReceipt | None
    review_dispatch_payload: ReviewDispatchPayload | None = None
    review_settlement: ReviewSettlementReceipt | None = None


class _Snapshot(BaseModel):
    model_config = ConfigDict(strict=True, frozen=True, extra="forbid")

    schema_version: Literal[1] = 1
    repo_root: str
    state: ReviewLoopState
    base_commit_sha: CommitSha | None = None
    oracle_freeze: OracleFreezeManifest | None = None
    receipt: ValidationReceipt | None = None
    changed_paths: tuple[str, ...] = ()
    pending_review: _PendingReviewAuthorization | None = None
    review_settlement: ReviewSettlementReceipt | None = None


def _result(snapshot: _Snapshot, effects: tuple[ReviewLoopEffect, ...] = ()) -> BridgeStepResult:
    payload = None
    for effect in effects:
        if isinstance(effect, ReviewLoopDispatch) and effect.kind == "review":
            if snapshot.base_commit_sha is None:
                raise ValidationGateError("base_commit_unavailable", "Review dispatch requires a pinned base commit")
            receipt = snapshot.receipt
            if receipt is None or receipt.overall_status != "pass":
                msg = "Review dispatch requires a passing validation receipt"
                raise ValueError(msg)
            payload = ReviewDispatchPayload(
                operation_id=effect.operation_id,
                commit_sha=receipt.commit_sha,
                changed_paths=snapshot.changed_paths,
                validation_receipt=receipt.model_dump(mode="json", by_alias=True),
            )
    return BridgeStepResult(snapshot.state, effects, snapshot.receipt, payload)


def _git_env() -> dict[str, str]:
    return {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}


def _git_changed_paths(
    repo_root: Path, base: str, tip: str, *, env: dict[str, str], deadline_monotonic: float | None
) -> tuple[str, ...]:
    raw = _git_output(
        repo_root,
        "diff",
        "--name-only",
        "--no-ext-diff",
        # Include both paths when a file moves across tier globs.
        "--no-renames",
        "--no-relative",
        "--ignore-submodules=none",
        "-z",
        f"{base}..{tip}",
        "--",
        env=env,
        deadline_monotonic=deadline_monotonic,
    )
    return tuple(path.decode("utf-8") for path in raw.split(b"\0") if path)


def _require_changed_paths(required: Sequence[str], reported: Sequence[str]) -> None:
    missing = sorted(set(required).difference(reported))
    if missing:
        raise ValidationGateError("changed_paths_mismatch", f"Candidate paths omit {missing!r}")


class ValidationReviewController:
    """Drive one loop per state path using a trusted checkout and validation manifest.

    The caller applies the returned dispatch effects and echoes each operation ID.
    The controller runs validation synchronously while holding the state lock.
    """

    def __init__(self, state_path: Path, repo_root: Path, contract: ValidationManifest) -> None:
        self._state_path = state_path.resolve()
        self._lock_target = self._state_path.with_name(f".{self._state_path.name}.state")
        self._repo_root = repo_root.resolve()
        self._contract = contract

    def _load(self) -> _Snapshot:
        try:
            raw = self._state_path.read_bytes()
        except FileNotFoundError:
            return _Snapshot(repo_root=str(self._repo_root), state=ReviewLoopState(policy=self._contract.policy))
        snapshot = _Snapshot.model_validate_json(raw)
        if (
            snapshot.repo_root != str(self._repo_root)
            or snapshot.state.policy != self._contract.policy
            or snapshot.oracle_freeze is None
            or snapshot.oracle_freeze.tiers != self._contract.tiers
        ):
            msg = "Validation gate state belongs to a different checkout or contract"
            raise ValueError(msg)
        return snapshot

    def _store(self, snapshot: _Snapshot) -> None:
        # Canon v0.27.1 [DATA-14], No dual writes (Designing Data-Intensive Applications, ch. 11).
        # Commit the transition, validation receipt, and dispatch authorization together.
        path = self._state_path
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{path.name}.", delete=False) as handle:
                temporary = Path(handle.name)
                handle.write(snapshot.model_dump_json(by_alias=True).encode("utf-8"))
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _apply(self, snapshot: _Snapshot, transition: ReviewLoopTransition) -> BridgeStepResult:
        if transition.state != snapshot.state:
            snapshot = snapshot.model_copy(update={"state": transition.state})
            if transition.state.phase != "reviewing" and snapshot.pending_review is not None:
                snapshot = snapshot.model_copy(update={"pending_review": None})
            self._store(snapshot)
        return _result(snapshot, transition.effects)

    def pending_step(self) -> BridgeStepResult:
        """Recover an outstanding execute or review dispatch after a restart."""
        snapshot = self._load()
        phase, operation_id = snapshot.state.phase, snapshot.state.active_operation_id
        if operation_id is not None and phase in ("executing", "reviewing"):
            kind = "execute" if phase == "executing" else "review"
            return _result(snapshot, (ReviewLoopDispatch(kind, operation_id),))
        return _result(snapshot)

    def start_execution(self, *, base_commit_sha: str | None = None) -> BridgeStepResult:
        """Pin the Git base and declared oracles before dispatching execution."""
        with bounded_file_lock(self._lock_target):
            snapshot = self._load()
            transition = transition_review_loop(snapshot.state, ReviewLoopEvent("start"))
            if transition.state != snapshot.state:
                base_ref = (
                    "HEAD" if base_commit_sha is None else _COMMIT_SHA.validate_python(base_commit_sha, strict=True)
                )
                try:
                    base = _git_output(
                        self._repo_root, "rev-parse", "--verify", f"{base_ref}^{{commit}}", env=_git_env()
                    )
                except (OSError, subprocess.SubprocessError) as exc:
                    raise ValidationGateError(
                        "base_commit_unavailable", "Could not resolve the Git base commit"
                    ) from exc
                base = _COMMIT_SHA.validate_python(base.decode("ascii").strip(), strict=True)
                freeze = compute_oracle_freeze(self._repo_root, self._contract.tiers)
                snapshot = snapshot.model_copy(update={"base_commit_sha": base, "oracle_freeze": freeze})
            return self._apply(snapshot, transition)

    def _validate(
        self, commit_sha: str, freeze: OracleFreezeManifest, deadline_monotonic: float | None
    ) -> ValidationReceipt:
        if _has_git_metadata(self._repo_root):
            return run_validation_tiers(
                self._repo_root, freeze, commit_sha=commit_sha, deadline_monotonic=deadline_monotonic
            )
        # The stand-alone runner also supports plain directories. A candidate needs Git.
        results = tuple(ValidationTierResult(name=tier.name, issue="worktree_check_failed") for tier in freeze.tiers)
        return ValidationReceipt.from_results(
            commit_sha=commit_sha,
            freeze=freeze,
            tier_results=results,
            worktree_issue=None if results else "worktree_check_failed",
        )

    def _verify_candidate(
        self,
        snapshot: _Snapshot,
        commit_sha: str,
        changed_paths: Sequence[str] | None,
        *,
        cycle_start_sha: str | None,
        deadline_monotonic: float | None,
    ) -> tuple[ValidationReceipt, tuple[str, ...]]:
        pinned = snapshot.oracle_freeze
        if pinned is None:
            msg = "Candidate submission requires oracles pinned at execution start"
            raise ValueError(msg)
        base = snapshot.base_commit_sha
        if base is None:
            raise ValidationGateError("base_commit_unavailable", "Candidate submission requires a pinned base commit")
        commit_sha = _COMMIT_SHA.validate_python(commit_sha, strict=True)
        prior_receipt = snapshot.receipt
        if cycle_start_sha is None and prior_receipt is not None and prior_receipt.overall_status == "pass":
            cycle_start_sha = prior_receipt.commit_sha
        if cycle_start_sha is not None:
            try:
                cycle_start_sha = _COMMIT_SHA.validate_python(cycle_start_sha, strict=True)
            except ValueError as exc:
                raise ValidationGateError(
                    "base_commit_unavailable", "Could not resolve the cycle start commit"
                ) from exc
        env = _git_env()
        try:
            git_paths = _git_changed_paths(
                self._repo_root, base, commit_sha, env=env, deadline_monotonic=deadline_monotonic
            )
            cycle_paths = (
                git_paths
                if cycle_start_sha is None or cycle_start_sha == base
                else _git_changed_paths(
                    self._repo_root, cycle_start_sha, commit_sha, env=env, deadline_monotonic=deadline_monotonic
                )
            )
        except (OSError, subprocess.SubprocessError, UnicodeError):
            if _remaining_seconds(deadline_monotonic) <= 0:
                # Without the Git diff, report the deadline for the pinned tiers.
                return self._validate(commit_sha, pinned, deadline_monotonic), ()
            receipt = ValidationReceipt.from_results(
                commit_sha=commit_sha,
                freeze=OracleFreezeManifest(tiers=(), files=()),
                tier_results=(),
                worktree_issue="worktree_check_failed",
            )
            return receipt, ()

        reported = cycle_paths if changed_paths is None else tuple(changed_paths)
        _require_changed_paths(cycle_paths, reported)
        paths = reported
        if cycle_start_sha is not None:
            # Check this cycle before adding paths verified in earlier cycles.
            paths = tuple(sorted(set(snapshot.changed_paths).union(cycle_paths)))
            _require_changed_paths(git_paths, paths)

        tiers = select_triggered_tiers(self._contract, paths)
        oracle_paths = {path for tier in tiers for path in tier.oracle_files}
        freeze = OracleFreezeManifest(
            tiers=tiers, files=tuple(file for file in pinned.files if file.path in oracle_paths)
        )
        return self._validate(commit_sha, freeze, deadline_monotonic), paths

    def submit_candidate(
        self,
        commit_sha: str,
        changed_paths: Sequence[str] | None = None,
        *,
        operation_id: str,
        cycle_start_sha: str | None = None,
        dispatch_id: str | None = None,
        deadline_monotonic: float | None = None,
    ) -> BridgeStepResult:
        """Validate a candidate or resume the same ledger dispatch authorization."""
        lock_budget = min(FLOCK_DEADLINE_S, _remaining_seconds(deadline_monotonic))
        with bounded_file_lock(self._lock_target, deadline_s=lock_budget):
            snapshot = self._load()
            if dispatch_id is not None and snapshot.state.phase == "reviewing":
                pending, receipt = snapshot.pending_review, snapshot.receipt
                if (
                    pending is not None
                    and receipt is not None
                    and pending.dispatch_id == dispatch_id
                    and pending.execution_operation_id == operation_id
                    and pending.operation_id == snapshot.state.active_operation_id
                    and pending.commit_sha == receipt.commit_sha == commit_sha
                    and pending.receipt_sha256 == receipt.receipt_sha256
                ):
                    return _result(snapshot, (ReviewLoopDispatch("review", pending.operation_id),))
                return _result(snapshot, ("ignored_stale_event",))
            validating = transition_review_loop(
                snapshot.state, ReviewLoopEvent("execution_completed", operation_id=operation_id)
            )
            if validating.state == snapshot.state:
                return _result(snapshot, validating.effects)
            receipt, paths = self._verify_candidate(
                snapshot,
                commit_sha,
                changed_paths,
                cycle_start_sha=cycle_start_sha,
                deadline_monotonic=deadline_monotonic,
            )
            transition = transition_review_loop(
                validating.state,
                ReviewLoopEvent(
                    "validation_completed",
                    validation_status=receipt.overall_status,
                    operation_id=validating.state.active_operation_id,
                ),
            )
            pending = None
            if dispatch_id is not None and transition.state.phase == "reviewing":
                review_id = transition.state.active_operation_id
                assert review_id is not None
                pending = _PendingReviewAuthorization(
                    dispatch_id, operation_id, review_id, receipt.commit_sha, receipt.receipt_sha256
                )
            snapshot = snapshot.model_copy(
                update={"receipt": receipt, "changed_paths": paths, "pending_review": pending}
            )
            return self._apply(snapshot, transition)

    def record_review_outcome(
        self,
        verdict: Literal["pass", "block"],
        *,
        operation_id: str,
        commit_sha: str | None = None,
        finding_ids: Sequence[str] = (),
        counterexample: ExecutableCounterexample | None = None,
    ) -> BridgeStepResult:
        """Apply a review outcome or recover its convergence receipt for an exact commit."""
        if verdict not in ("pass", "block"):
            msg = "Review verdict must be pass or block"
            raise ValueError(msg)
        event = ReviewLoopEvent(
            "review_completed",
            verdict="pass" if verdict == "pass" else "hold",
            counterexample=counterexample,
            finding_fingerprints=frozenset(finding_ids),
            operation_id=operation_id,
        )
        with bounded_file_lock(self._lock_target):
            snapshot = self._load()
            if snapshot.state.phase == "converged":
                settled = snapshot.review_settlement
                if (
                    settled is not None
                    and operation_id == settled.operation_id
                    and commit_sha == settled.commit_sha
                    and verdict == settled.verdict
                ):
                    return replace(_result(snapshot), review_settlement=settled)
                return _result(snapshot, ("ignored_stale_event",))
            receipt = snapshot.receipt
            if commit_sha is not None and (receipt is None or receipt.commit_sha != commit_sha):
                return _result(snapshot, ("ignored_stale_event",))
            if snapshot.state.phase == "reviewing" and (
                snapshot.state.active_operation_id != operation_id
                or receipt is None
                or receipt.overall_status != "pass"
            ):
                return _result(snapshot, ("ignored_stale_event",))
            transition = transition_review_loop(snapshot.state, event)
            if "converged" not in transition.effects:
                return self._apply(snapshot, transition)
            assert receipt is not None
            settled = ReviewSettlementReceipt(
                operation_id=operation_id,
                commit_sha=receipt.commit_sha,
                verdict=verdict,
                disposition="advisory_unreproduced" if "advisory_unreproduced" in transition.effects else "converged",
            )
            snapshot = snapshot.model_copy(update={"review_settlement": settled})
            return replace(self._apply(snapshot, transition), review_settlement=settled)

    def pause_by_operator(self) -> BridgeStepResult:
        """Fence completions while an operator decides how to proceed."""
        with bounded_file_lock(self._lock_target):
            snapshot = self._load()
            if snapshot.state.phase not in ("executing", "reviewing", "verifier_blocked"):
                return _result(snapshot)
            return self._apply(snapshot, transition_review_loop(snapshot.state, ReviewLoopEvent("operator_pause")))

    def resume_from_operator(self, decision: Literal["retry", "abort"]) -> BridgeStepResult:
        """Retry with a fresh execution ID or terminate the paused loop."""
        if decision not in ("retry", "abort"):
            msg = "Operator decision must be retry or abort"
            raise ValueError(msg)
        with bounded_file_lock(self._lock_target):
            snapshot = self._load()
            if snapshot.state.phase not in ("paused_by_operator", "verifier_blocked"):
                return _result(snapshot)
            state = transition_review_loop(snapshot.state, ReviewLoopEvent("operator_resume")).state
            if decision == "abort":
                # The Wave 2A FSM represents terminal holds with escalation.
                state = replace(state, phase="escalated", active_operation_id=None)
                return self._apply(snapshot, ReviewLoopTransition(state, ("escalated",)))
            if state.active_operation_id is not None:
                # Retire the interrupted operation before consuming a retry.
                state = transition_review_loop(
                    state, ReviewLoopEvent("timeout", operation_id=state.active_operation_id)
                ).state
            return self._apply(snapshot, transition_review_loop(state, ReviewLoopEvent("retry")))


def load_repo_validation_controller(
    repo_root: Path, *, state_path: Path | None = None, manifest_path: Path | None = None
) -> ValidationReviewController | None:
    """Load validation for a trusted checkout. Only an absent default manifest opts out."""
    repo_root = repo_root.resolve()
    if manifest_path is None:
        manifest_path = discover_validation_manifest(repo_root)
        if manifest_path is None:
            return None
        contract = load_validation_manifest(manifest_path, repo_root=repo_root)
    else:
        contract = load_validation_manifest(manifest_path)

    if state_path is None:
        raw_git_dir = _git_output(repo_root, "rev-parse", "--absolute-git-dir", env=_git_env())
        git_dir = Path(os.fsdecode(raw_git_dir).removesuffix("\n"))
        if not git_dir.is_absolute():
            msg = "Validation state requires an absolute Git directory"
            raise ValueError(msg)
        state_path = git_dir / "validation-review.json"
        if state_path.is_symlink():
            msg = "Default validation state must reside in the Git directory"
            raise ValueError(msg)
    return ValidationReviewController(state_path, repo_root, contract)
