"""Host-owned nonexecution receipts and bounded historical recovery.

No key is created by a reader. Historical labels never authorize exclusion.
The operator attestation uses the existing Git-common-dir/OS-owner/TTY trust
boundary of review_cycle_approval, and is deliberately absent from the SDK's
write operations. Original pass bytes remain in place and in append-only custody.

Canon v0.26.2: ARCH-13 Architecture hoisting (Just Enough Software Architecture,
ch. 2); DATA-14 No dual writes (Designing Data-Intensive Applications, ch. 11);
CON-11 Atomicity violation (Operating Systems: Three Easy Pieces, ch. 32).
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import logging
import math
import os
import pwd
import re
import sqlite3
import stat
import subprocess
import sys
import tempfile
from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from .invocation_disposition import (
    _LIMIT,
    DispositionHold,
    _directory,
    _identity,
    _json,
    _pass_path,
    _private,
    administrative_view,
    ensure_state_directory,
    regular_bytes,
)
from .offload_preflight import _canonical_branch_ref
from .review_cycle_dispatch import _subject_probe, authority, registered_lane

logger = logging.getLogger(__name__)


# WorkBay release floor for removing the compatibility path. Check history
# scans for remaining hits after retained records are migrated and rollback
# no longer depends on this reader.
LEGACY_PRE_BINDING_COMPAT_SUNSET_VERSION = "0.2.2"


class NonexecutionHold(ValueError):
    """Typed uncertainty; never interpreted as permission to omit history."""


_SUPERSEDED_UNKNOWN = "nonexecution_superseded_execution_unknown"
_ATTESTATION_REQUIRED = "trusted_attestation_required"
_ADMITTED_CRASH = "admitted_crash"
_ENGINE_REFUSAL_UNPROVEN = "nonexecution_engine_refusal_unproven"
# Issue #63 / Blocker #121: a terminal settled pass whose superseded
# predecessors never recorded a request. Non-execution of those predecessors
# is unprovable, so the disposition is an operator-attested abandonment that
# charges each of them as executed (conservative) and keeps the terminal pass
# in history; it never proves non-execution and never erases history.
LEGACY_SUPERSEDED_ABANDONABLE = "legacy_superseded_abandonable"
_LEGACY_ABANDONMENT_SCHEMA = "workbay/offload-legacy-superseded-abandonment@1"


def _require(value, reason):
    if not value:
        raise NonexecutionHold(reason)


def _encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True, timeout=10
    ).stdout.strip()


@dataclass(frozen=True)
class _ScanAuthority:
    """Opaque scan-scoped trust root minted exclusively by ``scan_authority``."""

    root: Path


def scan_authority(repo) -> _ScanAuthority:
    """Mint a scan-scoped handle so multi-pass scans resolve ``authority(repo)`` once ([RES-05])."""
    return _ScanAuthority(root=authority(repo))


def _root(repo, scan_auth: _ScanAuthority | None = None):
    if scan_auth is not None:
        if not isinstance(scan_auth, _ScanAuthority):
            raise TypeError("scan_auth must be minted by nonexecution_history.scan_authority")
        return scan_auth.root / "offload-nonexecution"
    return authority(repo) / "offload-nonexecution"


def _entry_exists(path):
    """Probe only through real directories, with no link following at the leaf."""
    try:
        with _directory(path.parent) as parent:
            os.stat(path.name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return False
    return True


# Receipts retain the original pass record base64-encoded (4/3 of it) beside an
# identity whose strings are copied from that record; JSON re-encoding can
# escape each one at most a few times over. One bound, used by the publisher
# and by every receipt reader, keeps any record admitted at the pass bound
# readable as retained custody (T2-08, [RES-19]).
_RECEIPT_OVERHEAD_BYTES = 64 * 1024
_RECEIPT_STAGING_PREFIX = ".receipt-"


def receipt_limit() -> int:
    """The custody-receipt byte bound, read at call time from the pass bound."""
    from . import invocation_disposition

    return 4 * int(invocation_disposition._LIMIT) + _RECEIPT_OVERHEAD_BYTES


def _private_bytes(path):
    # Same owner-only canonical host custody as approval/dispatch authority.
    from .custody_disposition import _reconcile_staging_links

    # A staging name an interrupted publisher left on the committed inode is
    # dropped first; any unrelated extra link still fails the strict reader.
    _reconcile_staging_links(Path(path), prefix=_RECEIPT_STAGING_PREFIX)
    raw = regular_bytes(path, limit=receipt_limit())
    for p in (path, path.parent):
        info = p.stat()
        _require(info.st_uid == os.getuid() and not info.st_mode & 0o077, "nonexecution_custody_invalid")
    return raw


def _append(path, raw):
    """Publish complete bytes once, crash-recoverably, never replacing an identity.

    Bytes the strict reader would refuse are never published. The fully
    synced staging file is linked to the final name and its staging name is
    unlinked before the directory sync; a crash between the two leaves a
    same-inode staging link that :func:`_private_bytes` reconciles on the next
    read or retry (T2-09, [RES-19]).
    """
    _require(len(raw) <= receipt_limit(), "nonexecution_receipt_too_large")
    ensure_state_directory(path.parent)
    if os.path.lexists(path):
        _require(_private_bytes(path) == raw, "nonexecution_identity_conflict")
        return
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=_RECEIPT_STAGING_PREFIX, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
            try:
                os.link(temporary, path)
            except FileExistsError:
                temporary.unlink(missing_ok=True)
                _require(_private_bytes(path) == raw, "nonexecution_identity_conflict")
            temporary.unlink(missing_ok=True)
            fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        finally:
            temporary.unlink(missing_ok=True)


def _binding(repo, task_ref, lane_id, branch, worktree, *, incarnation=False):
    registered = registered_lane(repo, branch)
    _require(registered is not None, "nonexecution_lane_unavailable")
    config, lane = registered
    _require(
        (lane["task_ref"], lane["lane_id"], lane["branch"]) == (task_ref, lane_id, branch)
        and Path(lane["worktree_path"]).resolve() == Path(worktree).resolve(),
        "nonexecution_subject_mismatch",
    )
    binding = {k: lane.get(k) for k in ("id", "task_ref", "lane_id", "branch", "worktree_path", "cycle_epoch")}
    if incarnation:
        from .lane_postmerge import _try_authoritative_lane_base_sha

        # Storage owns this cursor: inserts and path/branch changes advance it;
        # status changes only advance cycle_epoch. Never infer an old cursor
        # from today's row ID, epoch, timestamp or global counter arithmetic.
        binding["identity_seq"] = lane.get("identity_seq")
        base, detail = _try_authoritative_lane_base_sha(
            row=lane,
            task_ref=task_ref,
            lane_id=lane_id,
            repo=config.workspace_root,
        )
        _require(detail is None, "nonexecution_constructor_source_unavailable")
        binding["source_base_sha"] = base
    return config, binding


def preview_pass(*, orchestrator_root, task_ref, lane_id, worktree_path, pass_id, request, state_dir):
    """A preview cannot call setup, reserve, settle, sweep, or publish a pass."""
    from .codex_lane_config import CODEX_MODEL_TIERS
    from .lane_routing import normalize_speed, resolve_routing_quad
    from .worker_daemon_ctl import (
        WorktreeCapabilityReceiptRefusal,
        is_remote_worker_backend,
        mint_worktree_capability_receipt,
    )

    repo = Path(worktree_path).resolve()
    _pass_path(Path(state_dir), pass_id)  # validate identity, without creating state
    branch = _git(repo, "symbolic-ref", "--short", "HEAD")
    _, binding = _binding(repo, task_ref, lane_id, branch, repo)
    head = _git(repo, "rev-parse", "HEAD")
    tree = _git(repo, "rev-parse", "HEAD^{tree}")
    quad = resolve_routing_quad(
        caller={k: request.get(k) for k in ("backend", "model", "speed", "tier")}
        | {"effort": request.get("reasoning_effort")},
        row=registered_lane(repo, branch)[1],
        tier_table=CODEX_MODEL_TIERS,
        allow_partial_caller=True,
    )
    backend = quad.backend or request["backend"]
    speed = normalize_speed(backend, quad.speed)
    proposal = request.get("canon_proposal_path")
    proposal_sha = _sha(regular_bytes(Path(proposal).resolve())) if proposal else None
    identity = dict(
        mode="preview",
        pass_id=pass_id,
        task_ref=task_ref,
        lane_id=lane_id,
        branch=branch,
        worktree_path=str(repo),
        source_head=head,
        source_tree=tree,
        binding=binding,
        request={**request, "canon_proposal_sha256": proposal_sha},
    )
    path = _root(repo) / "previews" / (_sha(pass_id.encode()) + ".json")

    def replay():
        saved = _json(_private_bytes(path))
        _require(
            saved.get("schema") == "workbay/offload-nonexecution@1"
            and saved.get("producer") == "public_preview"
            and saved.get("identity") == identity,
            "nonexecution_identity_conflict",
        )
        result = saved.get("result")
        _require(
            isinstance(result, dict)
            and result.get("mode") == "preview"
            and result.get("model_dispatched") is False
            and result.get("execution_admitted") is False,
            "nonexecution_preview_receipt_invalid",
        )
        return {**result, "nonexecution_receipt": str(path), "request_sha256": _sha(_encoded(identity))}

    if os.path.lexists(path):
        return replay()
    # No creation of an execution-state constructor, even for an existing pass
    # ID. Distinct namespace; immutable full identity handles same-ID retries.
    result = dict(
        ok=True,
        terminal=True,
        outcome="preview_complete",
        mode="preview",
        pass_id=pass_id,
        task_ref=task_ref,
        lane_id=lane_id,
        branch=branch,
        model_dispatched=False,
        execution_admitted=False,
        commit_landed=False,
        summary="Offload preview; execution was not admitted.",
    )
    if is_remote_worker_backend(backend):
        receipt = mint_worktree_capability_receipt(
            orchestrator_root=Path(orchestrator_root),
            backend=backend,
            model=quad.model,
            speed=speed,
            reasoning_effort=quad.effort or "inherit",
            worktree_path=repo,
            grok_max_turns=request.get("grok_max_turns"),
            grok_timeout=None,
            adapter_timeout=request.get("turn_timeout_seconds") or request["timeout_seconds"],
            token_budget=request["token_budget"],
            lane_id=lane_id,
            task_ref=task_ref,
            pass_id=pass_id,
            dispatch_id=f"offload-preview:{task_ref}:{lane_id}:{pass_id}",
            persist=False,
        )
        if isinstance(receipt, WorktreeCapabilityReceiptRefusal):
            result.update(
                ok=False, outcome="preview_refused", reason=receipt.reason, error=receipt.error, summary=receipt.error
            )
    record = dict(schema="workbay/offload-nonexecution@1", producer="public_preview", identity=identity, result=result)
    try:
        _append(path, _encoded(record))
    except NonexecutionHold:
        # A concurrent, identical request may have observed a different remote
        # readiness result. Its first complete receipt owns the retry outcome.
        if not os.path.lexists(path):
            raise
    return replay()


def _constructor_source_tree(repo, source_head: str, base: str | None) -> str:
    """Ground the source tree and lane pin in the same immutable Git graph."""
    reason = "nonexecution_constructor_source_mismatch"
    try:
        tree_ref = f"{source_head}^{{tree}}"
        tree = _git(repo, "--no-replace-objects", "rev-parse", tree_ref)
        # A replacement must not change the source tree the lane sees.
        _require(_git(repo, "rev-parse", tree_ref) == tree, reason)
        if base is not None:
            _git(repo, "--no-replace-objects", "cat-file", "-e", f"{base}^{{commit}}")
            # A rebase can remove direct ancestry while retaining common history.
            common = _git(repo, "--no-replace-objects", "merge-base", base, source_head)
            _require(re.fullmatch(r"[0-9a-f]{40}", common), reason)
    except (OSError, subprocess.SubprocessError) as exc:
        raise NonexecutionHold(reason) from exc
    return tree


def constructor_result(repo, *, pass_id, task_ref, lane_id, request, result, invocation_token):
    """Called only on the engine's positive pre-exposure control-flow arm."""
    branch = _git(repo, "symbolic-ref", "--short", "HEAD")
    config, binding = _binding(repo, task_ref, lane_id, branch, repo, incarnation=True)
    retained = _json(regular_bytes(_pass_path(config.state_dir, pass_id)))
    frozen = retained.get("lane_cycle_binding")
    if isinstance(frozen, dict):
        _require(
            frozen.get("source_base_sha") == binding["source_base_sha"],
            "nonexecution_constructor_source_mismatch",
        )
    _require(
        retained.get("invocation_token") == invocation_token
        and (retained.get("task_ref"), retained.get("lane_id")) == (task_ref, lane_id),
        "nonexecution_constructor_identity_mismatch",
    )
    source_head = _git(repo, "rev-parse", "HEAD")
    identity = dict(
        mode="admission_refusal",
        pass_id=pass_id,
        task_ref=task_ref,
        lane_id=lane_id,
        branch=branch,
        source_head=source_head,
        source_tree=_constructor_source_tree(repo, source_head, binding["source_base_sha"]),
        binding=binding,
        request=request,
        invocation_token=invocation_token,
        pass_state={k: v for k, v in retained.items() if k not in ("status", "result")},
    )
    record = dict(
        schema="workbay/offload-nonexecution@2", producer="engine_before_admission", identity=identity, result=result
    )
    # One immutable receipt per exact attempt/result; never rewrites execution.
    path = _root(repo) / "refusals" / (_sha(_encoded(record)) + ".json")
    _append(path, _encoded(record))
    return {
        **result,
        "mode": "admission_refusal",
        "nonexecution_receipt": str(path),
        "model_dispatched": False,
        "execution_admitted": False,
    }


def _require_no_execution(state, result, completion, *, execution_receipt_fields: tuple[str, ...] = ()):
    # These are disconfirmers. Affirmative proof comes from the producer's
    # publication or a trusted operator attestation.
    for obj in (state, result, completion):
        _require(
            not any(
                obj.get(k)
                for k in (
                    "job_id",
                    "attempt",
                    "agent_stream_path",
                    "review_cycle_dispatch_id",
                    "review_cycle",
                    "checkpoint_commits",
                    "commit_landed",
                    "source_provenance",
                    "consumed_source",
                    "changed_files",
                    "findings",
                    "model_process_started",
                    "model_started",
                    "model_call_in_flight",
                )
            ),
            "nonexecution_execution_or_unknown_evidence",
        )
        _require(
            all(
                key not in obj or obj[key] is False
                for key in ("model_started", "model_process_started", "model_dispatched", "execution_admitted")
            ),
            "nonexecution_execution_or_unknown_evidence",
        )
        receipt = obj.get("dispatch_receipt") or {}
        _require(isinstance(receipt, dict), "nonexecution_execution_or_unknown_evidence")
        _require(
            not receipt.get("process_ran")
            and not receipt.get("routing_effective")
            and not any(receipt.get(k) for k in ("turns", "rounds", "observed_tokens", "routing_history")),
            "nonexecution_execution_or_unknown_evidence",
        )
        _require(
            ("process_ran" not in receipt or receipt["process_ran"] is False)
            and receipt.get("tier") is None
            and all(receipt.get(key) is None for key in execution_receipt_fields)
            and (receipt.get("originating_tier") is None or receipt.get("escalated_from") is not None)
            and receipt.get("tokens_complete", True) is True
            and not any(receipt.get(k) for k in ("served_model", "observed_backend", "tokens_incomplete_reason")),
            "nonexecution_execution_or_unknown_evidence",
        )
        tokens = obj.get("tokens") or {}
        _require(
            isinstance(tokens, dict)
            and tokens.get("tokens_complete", True) is True
            and not any(
                tokens.get(k) for k in ("cumulative_total", "observed_tokens_lower_bound", "tokens_incomplete_reason")
            ),
            "nonexecution_execution_or_unknown_evidence",
        )
    progress = state.get("progress") or {}
    _require(
        isinstance(progress, dict)
        and progress.get("model_call_in_flight") is None
        and not progress.get("observed_tokens"),
        "nonexecution_execution_or_unknown_evidence",
    )


_REFUSAL_REQUEST_FIELDS = {
    "backend",
    "model",
    "reasoning_effort",
    "speed",
    "tier",
    "token_budget",
    "timeout_seconds",
    "max_review_cycles",
    "turn_timeout_seconds",
    "session_mode",
    "dry_run",
    "pass_id",
    "grok_max_turns",
    "test_cmd",
    "capability_receipt_id",
    "capability_config_digest",
    "dispatch_id",
    "start_head_ref",
    "native_validation_config",
    "native_validation_digest",
}
_WORKTREE_REFUSAL_FIELDS = {
    "outcome",
    "pass_id",
    "task_ref",
    "lane_id",
    "backend",
    "model",
    "reasoning_effort",
    "tier",
    "commit_landed",
    "failed_stage",
    "findings",
    "error",
    "failure_kind",
}
_REGISTRY_REFUSAL_FIELDS = (_WORKTREE_REFUSAL_FIELDS - {"tier", "failure_kind"}) | {
    "remote_exec_selection",
    "orchestrator_root",
    "started_at",
    "dispatch_id",
    "agent_stream_path",
    "worktree_path",
    "completion_config",
    "guidance_snapshot",
    "routing_requested",
    "routing_resolved",
    "lane_spec",
    "summary",
    "tokens",
    "token_governance",
    "checkpoint_commits",
    "production_history",
    "slice_closure",
    "wall_seconds",
    "retry_policy",
    "work_status",
    "ceremony_status",
    "ok",
    "merge_status",
    "producer_question_count",
    "history_complete",
    "doubtful_pass_ids",
    "abandoned_pass_ids",
    "style_debt",
    "style_debt_reported",
    "style_advisories",
    "next_wave_style_debt",
    "next_wave_style_debt_section",
    "dispatch_receipt",
    "resolved_model",
    "reason",
    "self_verify_gate",
    "review_cycle_refusal",
    "nonexecution_evidence_error",
}
_BARE_INVOCATION_FIELDS = {"status", "task_ref", "lane_id", "lane_cycle_binding", "invocation_token", "started_at"}
_LEGACY_SHARED_PATH_STATE_REQUIRED = {"status", "task_ref", "lane_id", "result"}
_LEGACY_SHARED_PATH_STATE_ALLOWED = _LEGACY_SHARED_PATH_STATE_REQUIRED | {"started_at"}
_LEGACY_SHARED_PATH_RESULT_REQUIRED = {
    "outcome",
    "pass_id",
    "task_ref",
    "lane_id",
    "commit_landed",
    "failed_stage",
    "findings",
    "error",
    "failure_kind",
}
_LEGACY_SHARED_PATH_RESULT_ALLOWED = _WORKTREE_REFUSAL_FIELDS | {"model_dispatched", "execution_admitted"}


def _is_legacy_pre_binding_shared_path_refusal(state, pass_id) -> bool:
    """Return True iff ``state`` is a well-formed pre-v0.1.109 4/5-key
    ``shared_path_owned`` refusal written before ``lane_cycle_binding`` existed.

    Canon v0.27.1 [DATA-03] (Schema evolution compat) / [DATA-04]
    (Expand->migrate->contract): pre-v0.1.109 shared-path refusals were written
    before ``lane_cycle_binding`` / ``invocation_token`` existed and must not
    deadlock dispatches with ``nonexecution_engine_refusal_unproven``. Any extra
    field, execution marker, mismatched identity, or binding field returns False
    so the record still fails closed ([SECD-05]).
    """
    if not isinstance(state, dict):
        return False
    if not (_LEGACY_SHARED_PATH_STATE_REQUIRED <= state.keys() <= _LEGACY_SHARED_PATH_STATE_ALLOWED):
        return False
    if state.get("status") != "done":
        return False
    if not (isinstance(state.get("task_ref"), str) and bool(state["task_ref"].strip())):
        return False
    if not (isinstance(state.get("lane_id"), str) and bool(state["lane_id"].strip())):
        return False
    if "started_at" in state and not (isinstance(state["started_at"], str) and bool(state["started_at"].strip())):
        return False
    result = state.get("result")
    if not isinstance(result, dict):
        return False
    if not (_LEGACY_SHARED_PATH_RESULT_REQUIRED <= result.keys() <= _LEGACY_SHARED_PATH_RESULT_ALLOWED):
        return False
    return (
        result.get("outcome") == "worktree_unrecoverable"
        and result.get("failure_kind") == "shared_path_owned"
        and result.get("pass_id") == pass_id
        and result.get("task_ref") == state["task_ref"]
        and result.get("lane_id") == state["lane_id"]
        and result.get("commit_landed") is False
        and "failed_stage" in result
        and result["failed_stage"] is None
        and result.get("findings") == []
        and isinstance(result.get("error"), str)
        and bool(result["error"].strip())
        and all(key not in result or result[key] is False for key in ("model_dispatched", "execution_admitted"))
    )


def _thin_invocation_binding(state, reason):
    binding = state.get("lane_cycle_binding")
    token = state.get("invocation_token")
    _require(
        isinstance(token, str)
        and re.fullmatch("[0-9a-f]{32}", token)
        and isinstance(state.get("started_at"), str)
        and bool(state["started_at"])
        and isinstance(binding, dict)
        and type(binding.get("v")) is int
        and binding["v"] == 1
        and all(
            isinstance(state.get(key), str) and state[key] and state[key] == binding.get(key)
            for key in ("task_ref", "lane_id")
        )
        and all(isinstance(binding.get(key), str) and binding[key] for key in ("branch", "worktree_path")),
        reason,
    )
    return binding


def _engine_refusal_candidate(state, pass_id):
    """Check eligibility for attesting the two thin pre-admission publications."""
    result = state.get("result")
    if not isinstance(result, dict):
        return False
    registry_error = "review_cycle_registry_ambiguous"
    registry = result.get("outcome") == "dispatch_refused" and (
        result.get("nonexecution_evidence_error") == registry_error or result.get("error") == registry_error
    )
    shared_path = (
        result.get("outcome") == "worktree_unrecoverable" and result.get("failure_kind") == "shared_path_owned"
    )
    if not (registry or shared_path):
        return False
    if shared_path and _is_legacy_pre_binding_shared_path_refusal(state, pass_id):
        logger.info(
            "Legacy shared-path refusal %r used compatibility path (sunset %s)",
            pass_id,
            LEGACY_PRE_BINDING_COMPAT_SUNSET_VERSION,
            extra={
                "event": "legacy_pre_binding_shared_path_refusal",
                "pass_id": pass_id,
                "sunset_version": LEGACY_PRE_BINDING_COMPAT_SUNSET_VERSION,
            },
        )
        return False

    reason = _ENGINE_REFUSAL_UNPROVEN
    binding = _thin_invocation_binding(state, reason)
    flags = {"model_dispatched", "execution_admitted"}
    _require(
        state.get("status") == "done"
        and set(state) == _BARE_INVOCATION_FIELDS | {"result"}
        and all(state[key] == result.get(key) for key in ("task_ref", "lane_id"))
        and result.get("pass_id") == pass_id
        and result.get("commit_landed") is False
        and "failed_stage" in result
        and result["failed_stage"] is None
        and result.get("findings") == []
        and all(key not in result or result[key] is False for key in flags),
        reason,
    )

    if shared_path:
        # api.run_offload_pass publishes this typed worktree guard outcome
        # directly, before calling the engine. Execution-bearing rewrites keep
        # outer invocation fields or superseded_invocations, rejected above.
        _require(
            _WORKTREE_REFUSAL_FIELDS <= result.keys() <= _WORKTREE_REFUSAL_FIELDS | flags
            and isinstance(result["error"], str)
            and bool(result["error"]),
            reason,
        )
    else:
        # prepare refused before reserving a review cycle. The engine could
        # publish that decision, but constructor_result could not seal it
        # because the same registry lookup was ambiguous.
        completion = result.get("completion_config")
        receipt = result.get("dispatch_receipt")
        tokens = result.get("tokens")
        _require(
            result.keys() <= _REGISTRY_REFUSAL_FIELDS | flags
            and result.get("review_cycle_refusal") == dict(status="ledger_hold", reason=registry_error, row=None)
            and result.get("reason") == "ledger_hold"
            and result.get("error") == result.get("nonexecution_evidence_error") == registry_error
            and result.get("self_verify_gate") == "not_reached"
            and result.get("ok") is False
            and result.get("checkpoint_commits") == []
            and result.get("work_status") == "not_landed"
            and result.get("ceremony_status") == "not_attempted"
            and type(result.get("producer_question_count")) is int
            and result["producer_question_count"] == 0
            and result.get("worktree_path") == binding["worktree_path"]
            and result.get("slice_closure") == {"recorded": False}
            and isinstance(completion, dict)
            and completion.keys() <= _REFUSAL_REQUEST_FIELDS
            and completion.get("pass_id") == pass_id
            and completion.get("dry_run") is False
            and isinstance(completion.get("start_head_ref"), str)
            and re.fullmatch("[0-9a-f]{40}", completion["start_head_ref"])
            and all(completion.get(key) == result.get(key) for key in ("backend", "model", "reasoning_effort"))
            and all(
                completion.get(key) is None
                for key in ("dispatch_id", "capability_receipt_id", "capability_config_digest")
            )
            and all(
                key in result and result[key] is None for key in ("dispatch_id", "agent_stream_path", "resolved_model")
            )
            and isinstance(receipt, dict)
            and receipt.keys()
            <= {
                "backend_id",
                "resolved_model",
                "served_model",
                "tracked_pin",
                "pin_source",
                "gate_host",
                "observed_backend",
                "tier",
                "originating_tier",
                "routing_effective",
                "turns",
                "rounds",
                "escalated_from",
                "cost_per_accepted_output",
                "high_finding_count",
                "observed_tokens",
                "routing_history",
                "tokens_complete",
                "pass_history",
                "remote_exec_selection",
                "process_ran",
            }
            and receipt.get("tokens_complete") is True
            and all(receipt.get(key) is None for key in ("resolved_model", "gate_host", "escalated_from"))
            and all(
                type(receipt.get(key)) is int and receipt[key] == 0
                for key in ("turns", "rounds", "observed_tokens", "high_finding_count")
            )
            and receipt.get("routing_history") == []
            and receipt.get("pass_history") == dict(turns=0, rounds=0, high_finding_count=0, routing_history=[])
            and isinstance(tokens, dict)
            and tokens.get("usage_source") == "unavailable"
            and tokens.get("token_telemetry") is False
            and tokens.get("cumulative_total") is None
            and isinstance(tokens.get("summary"), dict)
            and tokens["summary"].get("observed_total") == 0,
            reason,
        )
        _require_no_execution(state, result, completion)
        production = result.get("production_history")
        _require(
            isinstance(production, dict)
            and production.keys() == {"state", "production", "reason", "detail"}
            and production.get("state") == "unrecorded"
            and production.get("production") == "unavailable"
            and production.get("reason") == "production_admission_absent"
            and isinstance(production.get("detail"), dict)
            and production["detail"].get("task_ref") == state["task_ref"]
            and production["detail"].get("refusal_code") == "admission_absent",
            reason,
        )

    return True


def _require_clear_disposition(state_dir, pass_id, state, raw):
    _require(administrative_view(state_dir, pass_id, state, raw) is None, "nonexecution_closed_unknown")
    _require(not os.path.lexists(state_dir / f"review-receipt-{pass_id}.json"), "nonexecution_review_evidence_present")


def _historical(repo, state_dir, pass_id, state):
    completion = state.get("completion_config") or {}
    result = state.get("result") or {}
    binding = state.get("lane_cycle_binding") or {}
    _require(
        all(isinstance(value, dict) for value in (completion, result, binding)),
        "nonexecution_historical_shape_unproven",
    )
    _require(
        state.get("status") == "done" and completion.get("pass_id") == pass_id, "nonexecution_not_terminal_constructor"
    )
    _require(
        state.get("pass_id", pass_id) == result.get("pass_id", pass_id) == pass_id,
        "nonexecution_result_contradiction",
    )
    refusal_shape = (
        completion.get("dry_run") is False
        and result.get("outcome") == "dispatch_refused"
        and result.get("reason") == "ledger_hold"
        and str(result.get("error", "")).startswith("review_ratchet_legacy_source_")
    )
    # Affected versions refused before assigning the outer branch. Retain that
    # absence in the original bytes; the registered binding is only a candidate
    # identity for the operator's exact-record attestation, never proof by itself.
    branch = state.get("branch")
    if branch is None and refusal_shape:
        branch = binding.get("branch")
    config, live = _binding(repo, state.get("task_ref"), state.get("lane_id"), branch, state.get("worktree_path"))
    _require(config.state_dir.resolve() == state_dir.resolve(), "nonexecution_state_directory_mismatch")
    for k in ("task_ref", "lane_id", "branch", "worktree_path"):
        _require(binding.get(k) == (branch if k == "branch" else state.get(k)), "nonexecution_binding_mismatch")
    for k in (
        "task_ref",
        "lane_id",
        "branch",
        "worktree_path",
        "backend",
        "model",
        "reasoning_effort",
        "completion_config",
        "lane_cycle_binding",
    ):
        _require(k not in result or _encoded(result[k]) == _encoded(state.get(k)), "nonexecution_result_contradiction")
    for key, current in (("row_id", "id"), ("cycle_epoch", "cycle_epoch")):
        _require(
            binding.get(key) is None or _encoded(binding[key]) == _encoded(live[current]),
            "nonexecution_binding_mismatch",
        )
    head = completion.get("start_head_ref")
    _require(isinstance(head, str) and re.fullmatch("[0-9a-f]{40}", head), "nonexecution_source_unavailable")
    _require(_git(repo, "rev-parse", head + "^{commit}") == head, "nonexecution_source_mismatch")
    _git(repo, "merge-base", "--is-ancestor", head, "refs/heads/" + branch)
    base = binding.get("source_base_sha")
    if base is not None:
        _require(isinstance(base, str) and re.fullmatch("[0-9a-f]{40}", base), "nonexecution_source_unavailable")
        _git(repo, "merge-base", "--is-ancestor", base, head)
    # The engine also copies the receipt's resolved model onto the result.
    _require(result.get("resolved_model") is None, "nonexecution_execution_or_unknown_evidence")
    _require_no_execution(state, result, completion, execution_receipt_fields=("resolved_model", "gate_host"))
    _require(state.get("tip_sha") in (None, head), "nonexecution_source_changed")
    _require(not completion.get("dispatch_id"), "nonexecution_execution_identity_present")
    if completion.get("dry_run") is True and result.get("outcome") == "needs_guidance":
        classification = "preview"
    elif refusal_shape:
        classification = "pre_model_refusal"
    else:
        raise NonexecutionHold("nonexecution_historical_shape_unproven")
    _require_no_host_execution_artifacts(
        repo, state_dir, pass_id, "nonexecution_historical_execution_unproven", subject_branch=branch
    )
    identity = dict(
        pass_id=pass_id,
        task_ref=state["task_ref"],
        lane_id=state["lane_id"],
        branch=branch,
        worktree_path=state["worktree_path"],
        source_head=head,
        source_tree=_git(repo, "rev-parse", head + "^{tree}"),
        binding=binding,
        completion_config=completion,
        started_at=state.get("started_at"),
    )
    return identity, classification


def _paths(repo, pass_id, scan_auth: _ScanAuthority | None = None):
    key = _sha(pass_id.encode())
    root = _root(repo, scan_auth=scan_auth)
    return (root / "attestations" / (key + ".json"), root / "recoveries" / (key + ".json"))


def _attestation_path(path, raw, classification):
    # An admitted record can be superseded between attesting and applying.
    # Keep its original proof without blocking a new exact-record attestation.
    if classification == _ADMITTED_CRASH:
        return path.with_name(f"{path.stem}-{_sha(raw)}.json")
    return path


def _host_record_bytes(dir_fd, name, reason):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_NOATIME", 0)
    with os.fdopen(os.open(name, flags, dir_fd=dir_fd), "rb") as stream:
        before = os.fstat(stream.fileno())
        _require(
            stat.S_ISREG(before.st_mode)
            and before.st_uid == os.getuid()
            and before.st_nlink == 1
            and before.st_mode & 0o444
            and not before.st_mode & 0o022
            and before.st_size <= _LIMIT,
            reason,
        )
        raw = stream.read(before.st_size + 1)
        _require(
            len(raw) == before.st_size
            and _identity(before)
            == _identity(os.fstat(stream.fileno()))
            == _identity(os.stat(name, dir_fd=dir_fd, follow_symlinks=False)),
            reason,
        )
        return raw


def _history_ledger_bytes(path, reason="ledger_custody_invalid"):
    with _directory(path.parent) as dir_fd:
        return _host_record_bytes(dir_fd, path.name, reason)


def _host_json_records(directory, reason, *, include_locks=False):
    """Read a pinned directory, yielding None for any requested lock entries."""
    with ExitStack() as stack:
        try:
            parent_fd = stack.enter_context(_directory(directory.parent))
            dir_fd = os.open(directory.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
        except FileNotFoundError:
            return
        stack.callback(os.close, dir_fd)
        before = os.fstat(dir_fd)
        _require(
            all(info.st_uid == os.getuid() and not info.st_mode & 0o022 for info in (before, os.fstat(parent_fd))),
            reason,
        )
        for name in os.listdir(dir_fd):
            if name.endswith(".json"):
                yield name, _json(_host_record_bytes(dir_fd, name, reason))
            elif include_locks and name.endswith(".lock"):
                yield name, None
        _require(_identity(before) == _identity(os.fstat(dir_fd)), reason)
        # Verify that the protected path still names the directory we scanned.
        with _directory(directory) as current:
            _require(_identity(before) == _identity(os.fstat(current)), reason)


def _decode_history_ledger(ledger, raw, *, project_corrections=True):
    """Authenticate the same ledger envelope for recovery and charged history."""
    from .review_cycle_ledger import _Hold

    # The checksum covers decoded data. Reject duplicate keys before decoding it.
    _json(raw)
    data = ledger._decode(raw, project_corrections=project_corrections)
    # The decoder already enforces unique issuance values in range. Each native
    # producer increment is committed with its row, so a gap is damaged custody.
    if sum("issued_sequence" in row for row in data["rows"].values()) != data.get("issuance_sequence", 0):
        raise _Hold("ledger_issuance_integrity")
    return data


def _subject_ref(branch: object) -> str | None:
    """Normalize retained short and fully qualified branch names for scoping."""
    if not isinstance(branch, str):
        return None
    return _canonical_branch_ref(branch.removeprefix("refs/heads/"))[0]


def _valid_provider_error_value(value, *, depth: int) -> bool:
    if value is None or isinstance(value, bool):
        return True
    if isinstance(value, int):
        return True
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, str):
        return True
    if depth >= 4:
        return False
    if isinstance(value, list):
        return all(_valid_provider_error_value(item, depth=depth + 1) for item in value)
    if isinstance(value, dict):
        return bool(value) and all(
            isinstance(key, str) and bool(key) and _valid_provider_error_value(item, depth=depth + 1)
            for key, item in value.items()
        )
    return False


def _valid_provider_error_code(value) -> bool:
    """Validate historical string or structured Codex provider error_code diagnostics."""
    if value is None:
        return True
    if isinstance(value, str):
        return bool(value)
    if isinstance(value, dict):
        return _valid_provider_error_value(value, depth=0)
    return False


def _valid_unjudged_gate_evidence(
    evidence: object, dispatch_id: object, *, pass_id: str | None = None
) -> bool:
    """Validate ``workbay/attached-unjudged-gate@1`` evidence emitted by ``_attached_unjudged``."""
    from .review_cycle_ledger import _SHA256

    if not isinstance(evidence, dict) or not isinstance(dispatch_id, str) or not dispatch_id:
        return False
    expected_keys = {
        "schema",
        "dispatch_id",
        "invocation_token",
        "managed_identity",
        "transfer_token_sha256",
        "pass_sha256",
        "receipt_sha256",
        "stream_sha256",
        "spec_sha256",
    }
    if evidence.keys() != expected_keys or evidence.get("schema") != "workbay/attached-unjudged-gate@1":
        return False
    if evidence.get("dispatch_id") != dispatch_id:
        return False
    inv_token = evidence.get("invocation_token")
    if not isinstance(inv_token, str) or re.fullmatch(r"[0-9a-f]{32}", inv_token) is None:
        return False
    managed = evidence.get("managed_identity")
    if (
        not isinstance(managed, dict)
        or managed.keys() != {"task_ref", "lane_id", "pass_id", "worktree_path"}
        or not all(isinstance(managed[key], str) and managed[key] for key in managed)
        or re.fullmatch(r"[A-Za-z0-9_.-]+", managed["pass_id"]) is None
        or (pass_id is not None and managed["pass_id"] == pass_id)
    ):
        return False
    return all(
        isinstance(evidence.get(key), str) and _SHA256.fullmatch(evidence[key]) is not None
        for key in ("transfer_token_sha256", "pass_sha256", "receipt_sha256", "stream_sha256", "spec_sha256")
    )


def _valid_abandoned_gate_evidence(evidence: object) -> bool:
    """Validate ``workbay/gate-abandoned-no-verdict@1`` evidence emitted by ``_unharvested_gate``."""
    from workbay_handoff_mcp.enums import TERMINAL_LANE_STATUSES

    from .offload_pass import _TERMINAL_NON_DONE_PASS_STATUSES
    from .review_cycle_ledger import _SHA256
    from .review_cycle_terminal_recovery import _GATE_ABANDON_SCHEMA

    if (
        not isinstance(evidence, dict)
        or evidence.keys() != {"schema", "receipt_sha256", "pass_evidence"}
        or evidence.get("schema") != _GATE_ABANDON_SCHEMA
        or not isinstance(evidence.get("receipt_sha256"), str)
        or _SHA256.fullmatch(evidence["receipt_sha256"]) is None
    ):
        return False
    pass_ev = evidence.get("pass_evidence")
    if not isinstance(pass_ev, dict):
        return False
    lane = pass_ev.get("issuing_lane")
    if not isinstance(lane, dict):
        return False
    base_lane_keys = {"id", "identity_seq", "task_ref", "lane_id", "branch", "worktree_path"}
    id_seq = lane.get("identity_seq")
    base_lane_ok = (
        type(lane.get("id")) is int
        and lane["id"] > 0
        and (id_seq is None or (type(id_seq) is int and id_seq >= 0))
        and all(
            isinstance(lane.get(key), str) and lane[key]
            for key in ("task_ref", "lane_id", "branch", "worktree_path")
        )
    )
    if not base_lane_ok:
        return False
    state = pass_ev.get("state")
    if state == "terminal":
        status = pass_ev.get("status")
        return (
            pass_ev.keys() == {"state", "status", "sha256", "issuing_lane"}
            and lane.keys() == base_lane_keys
            and isinstance(status, str)
            and (status == "done" or status in _TERMINAL_NON_DONE_PASS_STATUSES)
            and isinstance(pass_ev.get("sha256"), str)
            and _SHA256.fullmatch(pass_ev["sha256"]) is not None
        )
    if state == "absent":
        lane_status = lane.get("status")
        return (
            pass_ev.keys() == {"state", "issuing_lane"}
            and lane.keys() == (base_lane_keys | {"status", "cycle_epoch"})
            and isinstance(lane_status, str)
            and lane_status in TERMINAL_LANE_STATUSES
            and type(lane.get("cycle_epoch")) is int
            and lane["cycle_epoch"] >= 0
        )
    return False


def _valid_ledger_settlement_row(row: dict, sequence: int, *, pass_id: str | None = None) -> bool:
    """Verify one reserved ledger row's terminal settlement matches a shipped producer.

    Covers ReviewCycleLedger.settle, import_legacy_sources, settle_unjudged,
    and review_cycle_terminal_recovery (terminal/source/stranded/gate_abandon).
    """
    from .pass_outcome_class import PassOutcomeClass
    from .review_cycle_ledger import KINDS, LEGACY_PRODUCER, _legacy_order

    kind = row.get("kind")
    if row.get("decision") != "reserved" or not isinstance(kind, str) or kind not in KINDS:
        return False
    settled = row.get("settled_sequence")
    completion = row.get("completion")
    if type(settled) is not int or not 0 < settled <= sequence or not isinstance(completion, dict):
        return False
    if "legacy_source" in row:
        legacy = row["legacy_source"]
        record = legacy.get("record") if isinstance(legacy, dict) else None
        return (
            kind == "implement"
            and row.get("settlement_status") == "settled"
            and row.get("outcome_class") == PassOutcomeClass.VERDICT.value
            and "provider_refusal" not in row
            and "round_charged" not in row
            and isinstance(legacy, dict)
            and legacy.get("producer") == LEGACY_PRODUCER
            and _legacy_order(record, row.get("subject_branch")) is not None
            and record["dispatch_id"] == row.get("dispatch_id")
            and (pass_id is None or record["pass_id"] != pass_id)
            and completion
            == {
                "outcome": record["outcome"],
                "refusal_reason": record.get("refusal_reason"),
                "blocking_ids": [],
                "blocking_fingerprints": [],
            }
        )
    if _settled_review_row(
        row,
        sequence,
        allow_gate_evidence=(kind == "gate"),
        check_chronology=False,
    ):
        return True
    if (
        kind != "gate"
        or row.get("settlement_status") != "settled"
        or row.get("outcome_class") != PassOutcomeClass.VERDICT.value
        or "provider_refusal" in row
        or "round_charged" in row
    ):
        return False
    base_unjudged = (
        completion.get("refusal_reason") is None
        and completion.get("blocking_ids") == []
        and completion.get("blocking_fingerprints") == []
        and completion.get("judgment") == "incomplete"
        and completion.get("usage") == "UNKNOWN"
    )
    if not base_unjudged:
        return False
    unjudged_keys = {
        "outcome", "refusal_reason", "blocking_ids", "blocking_fingerprints", "judgment", "usage", "evidence",
    }
    if completion.keys() == unjudged_keys and completion.get("outcome") == "review_incomplete":
        return _valid_unjudged_gate_evidence(completion.get("evidence"), row.get("dispatch_id"), pass_id=pass_id)
    return (
        completion.keys() == (unjudged_keys | {"merge_approval"})
        and completion.get("outcome") == "gate_abandoned_no_verdict"
        and completion.get("merge_approval") is False
        and _valid_abandoned_gate_evidence(completion.get("evidence"))
    )


def _valid_ledger_chronology(data: dict | None, *, pass_id: str | None = None) -> bool:
    """Verify ledger-wide settlement chronology and every judged gate status in one pass.

    Phase 1 validates every row's structural terminal/pending state, every holder release,
    every correction, and exact bijection across sequences 1..sequence.
    Phase 2 replays events in ascending sequence order per subject (matching
    ReviewCycleLedger.settle), enforcing ``settlement_status == ("cycle_budget_stop" if
    repeated else "settled")`` on every judged gate across every subject without recursion
    (ARCH-13 / SECD-03 / SECD-05).
    """
    from collections import defaultdict

    from .pass_outcome_class import PassOutcomeClass
    from .review_cycle_ledger import _gate_overlap, _valid_correction, _valid_holder_release

    if not isinstance(data, dict) or not isinstance(data.get("rows"), dict):
        return False
    rows = data["rows"]
    sequence = data.get("sequence")
    if type(sequence) is not int or sequence < 0:
        return False

    # Phase 1: structural validation of every row, release, and correction + exact sequence bijection.
    events_by_seq: dict[int, tuple[str, dict]] = {}
    for other_id, other in rows.items():
        if not isinstance(other, dict) or not isinstance(other_id, str) or other.get("dispatch_id") != other_id:
            return False
        has_settlement = (
            other.get("settled_sequence") is not None
            or other.get("completion") is not None
            or other.get("settlement_status") is not None
        )
        if other.get("decision") != "reserved":
            if has_settlement or other.get("outcome_class") != PassOutcomeClass.PENDING.value:
                return False
            continue
        if not has_settlement:
            if other.get("outcome_class") != PassOutcomeClass.PENDING.value:
                return False
            continue
        if not _valid_ledger_settlement_row(other, sequence, pass_id=pass_id):
            return False
        other_seq = other["settled_sequence"]
        if other_seq in events_by_seq:
            return False
        events_by_seq[other_seq] = ("row", other)

    if "holder_releases" in data:
        releases = data["holder_releases"]
        if not isinstance(releases, list):
            return False
        prev_rel = 0
        released_ids: set[str] = set()
        for rel in releases:
            if not _valid_holder_release(rel, data) or released_ids.intersection(rel["dispatch_ids"]):
                return False
            rel_seq = rel["recorded_sequence"]
            if not prev_rel < rel_seq <= sequence or rel_seq in events_by_seq:
                return False
            events_by_seq[rel_seq] = ("release", rel)
            released_ids.update(rel["dispatch_ids"])
            prev_rel = rel_seq

    if "corrections" in data:
        corrections = data["corrections"]
        if not isinstance(corrections, list):
            return False
        prev_corr = 0
        seen_corr_targets: set[str] = set()
        for event in corrections:
            if not isinstance(event, dict):
                return False
            rec_seq = event.get("recorded_sequence")
            target_id = event.get("dispatch_id")
            if (
                type(rec_seq) is not int
                or not prev_corr < rec_seq <= sequence
                or rec_seq in events_by_seq
                or not isinstance(target_id, str)
                or target_id in seen_corr_targets
                or target_id not in rows
                or not _valid_correction(event, rows[target_id])
            ):
                return False
            target_settled = rows[target_id].get("settled_sequence")
            if type(target_settled) is not int or not 0 < target_settled < rec_seq:
                return False
            events_by_seq[rec_seq] = ("correction", event)
            seen_corr_targets.add(target_id)
            prev_corr = rec_seq

    if len(events_by_seq) != sequence:
        return False

    # Phase 2: single-pass chronological replay across all subjects in sequence order.
    active_fixes: dict[str, set[str]] = defaultdict(set)
    last_gate: dict[str, tuple[dict, int]] = {}
    for seq in range(1, sequence + 1):
        event_kind, item = events_by_seq[seq]
        if event_kind == "correction":
            active_fixes[item["subject_branch"]].discard(item["dispatch_id"])
            continue
        if event_kind != "row" or item["outcome_class"] != PassOutcomeClass.VERDICT.value:
            continue
        subj = item["subject_branch"]
        if item["kind"] == "implement":
            active_fixes[subj].add(item["dispatch_id"])
        elif (
            item["kind"] == "gate"
            and "provider_refusal" not in item
            and item["completion"].get("judgment") != "incomplete"
        ):
            fix_count = len(active_fixes[subj])
            previous = last_gate.get(subj)
            repeated = (
                previous is not None
                and fix_count > previous[1]
                and _gate_overlap(previous[0], item["completion"])[0] > 0
            )
            expected_status = "cycle_budget_stop" if repeated else "settled"
            if item["settlement_status"] != expected_status:
                return False
            last_gate[subj] = (item["completion"], fix_count)
    return True


def _settled_review_row(
    row,
    sequence,
    *,
    allow_gate_evidence: bool = False,
    expected_reviewed_head: str | None = None,
    data: dict | None = None,
    check_chronology: bool = True,
    pass_id: str | None = None,
) -> bool:
    from .pass_outcome_class import PassOutcomeClass, classify_pass_outcome
    from .review_cycle_ledger import _GIT_ID, PROVIDER_REFUSAL_FREE_ATTEMPTS

    settlement_status = row.get("settlement_status")
    allowed_statuses = ("settled", "cycle_budget_stop") if allow_gate_evidence else ("settled",)
    settled = row.get("settled_sequence")
    completion = row.get("completion")
    # The ledger tracks settlement and issuance order with independent counters.
    if (
        not isinstance(settlement_status, str)
        or settlement_status not in allowed_statuses
        or type(sequence) is not int
        or type(settled) is not int
        or not 0 < settled <= sequence
        or not isinstance(completion, dict)
    ):
        return False

    required = {"outcome", "refusal_reason", "blocking_ids", "blocking_fingerprints"}
    gate_fp_keys = (
        "in_remediation_hunk_fingerprints",
        "escape_hatch_fingerprints",
        "unanchored_fingerprints",
    )
    optional = {"legacy_blocking_fingerprints"}
    if allow_gate_evidence:
        optional |= set(gate_fp_keys) | {"reviewed_head"}
    if completion.keys() - optional != required:
        return False
    outcome, refusal_reason = completion["outcome"], completion["refusal_reason"]
    if not isinstance(outcome, str) or not outcome or (
        refusal_reason is not None and (not isinstance(refusal_reason, str) or not refusal_reason)
    ):
        return False
    blocking_ids, fingerprints = completion["blocking_ids"], completion["blocking_fingerprints"]
    if bool(blocking_ids) != bool(fingerprints) or not all(
        isinstance(values, list) and all(isinstance(value, str) and value for value in values)
        for values in (blocking_ids, fingerprints)
    ):
        return False
    if "legacy_blocking_fingerprints" in completion:
        legacy = completion["legacy_blocking_fingerprints"]
        # The ledger deduplicates the two fingerprint lists independently.
        if (
            not isinstance(legacy, list)
            or bool(legacy) != bool(fingerprints)
            or not all(isinstance(value, str) and value for value in legacy)
        ):
            return False
    if allow_gate_evidence:
        blocking_set = set(fingerprints)
        for key in gate_fp_keys:
            if key not in completion:
                continue
            values = completion[key]
            if (
                not isinstance(values, list)
                or not values
                or not all(isinstance(value, str) and value in blocking_set for value in values)
                or values != sorted(set(values))
            ):
                return False
        if "reviewed_head" in completion:
            reviewed_head = completion["reviewed_head"]
            if (
                not isinstance(reviewed_head, str)
                or _GIT_ID.fullmatch(reviewed_head) is None
                or (expected_reviewed_head is not None and reviewed_head != expected_reviewed_head)
            ):
                return False
        elif outcome == "completed" and expected_reviewed_head is not None:
            return False

    # The ledger persists a charged error when the proven provider refusal bound is exhausted.
    if "provider_refusal" in row:
        provider = row["provider_refusal"]
        if not isinstance(provider, dict) or provider.keys() != {
            "attempt", "free_attempts", "free_remaining", "bound_exhausted", "retry_after_seconds",
            "message", "stream_sha256", "http_status", "error_code", "request_id", "note",
        }:
            return False
        attempt = provider["attempt"]
        free_attempts = provider["free_attempts"]
        if (
            type(attempt) is not int or attempt < 1
            or type(free_attempts) is not int or free_attempts != PROVIDER_REFUSAL_FREE_ATTEMPTS
        ):
            return False

        free_remaining = provider["free_remaining"]
        exhausted = provider["bound_exhausted"]
        retry_after = provider["retry_after_seconds"]
        # The delay reaches its cap at attempt four. Bound the exponent before computing it.
        expected_retry_after = min(120 * 2 ** min(attempt - 1, 3), 900)
        if (
            type(free_remaining) is not int or free_remaining != max(0, free_attempts - attempt)
            or exhausted is not (attempt > free_attempts)
            or row.get("round_charged") is not exhausted
            or type(retry_after) is not int or retry_after != expected_retry_after
        ):
            return False

        stream_sha256 = provider["stream_sha256"]
        http_status = provider["http_status"]
        request_id = provider["request_id"]
        if (
            not all(isinstance(value, str) and value for value in (provider["message"], provider["note"]))
            or not isinstance(stream_sha256, str)
            or re.fullmatch("[0-9a-f]{64}", stream_sha256) is None
            or (http_status is not None and (type(http_status) is not int or not 100 <= http_status <= 599))
            or not _valid_provider_error_code(provider["error_code"])
            or (request_id is not None and (not isinstance(request_id, str) or not request_id))
        ):
            return False
        expected = ("error", None) if exhausted else ("dispatch_refused", "provider_model_refused")
        if (outcome, refusal_reason) != expected:
            return False
    elif refusal_reason == "provider_model_refused" or "round_charged" in row:
        return False

    # Attribution requires a terminal outcome even when a refusal reason overrides its class.
    classification = classify_pass_outcome(outcome, refusal_reason=refusal_reason)
    if (
        classification is PassOutcomeClass.PENDING
        or classify_pass_outcome(outcome) is PassOutcomeClass.PENDING
        or row.get("outcome_class") != classification.value
    ):
        return False
    if settlement_status == "cycle_budget_stop":
        # ReviewCycleLedger.settle emits cycle_budget_stop solely for repeated-blocker gate verdicts
        # after an intervening fix pass.
        if not (
            row.get("kind") == "gate"
            and "provider_refusal" not in row
            and bool(blocking_ids)
            and classification is PassOutcomeClass.VERDICT
        ):
            return False
    if check_chronology and (allow_gate_evidence or settlement_status == "cycle_budget_stop"):
        if data is None or not _valid_ledger_chronology(data, pass_id=pass_id):
            return False
    return True


def _attributed_shell_review(
    receipt, row, data, ref, *, check_chronology: bool = True, pass_id: str | None = None
) -> bool:
    """Attribute a settled raw-shell gate/analysis review on the same subject.

    Raw shell reviews (``shell_reserve`` without an engine transfer token) stamp
    ``settlement_owner="shell"`` and never carry ``managed_identity``. Only
    settled ``transport_started`` ``gate`` or ``analysis`` reviews with
    authenticated source/scope metadata (and, whenever an exit-7 or non-provider
    ``dispatch_refused`` observation is present, an authoritative
    ``execution_preflight`` refusal proof matching the terminal infra_stop row)
    qualify here; ``implement``, unsettled rows, and engine/adapter/caller
    receipts without ``managed_identity`` stay fail-closed (SECD-05).
    """
    from .pass_outcome_class import PassOutcomeClass
    from .review_cycle_dispatch import _native_pre_model_reason
    from .review_cycle_ledger import _GIT_ID
    from .transport_ref import is_transport_ref

    sequence = data.get("sequence")
    if (
        receipt is None
        or receipt.get("settlement_owner") != "shell"
        or not isinstance(row.get("kind"), str)
        or row["kind"] not in ("gate", "analysis")
        or receipt.get("state") != "transport_started"
        or any(
            key in receipt
            for key in (
                "managed_identity",
                "managed_source",
                "adapter_pre_dispatch_refusal",
            )
        )
    ):
        return False
    source_branch = receipt.get("source_branch")
    source_head = receipt.get("source_head")
    source_tree = receipt.get("source_tree")
    if (
        _subject_ref(source_branch) is None
        or not isinstance(source_head, str)
        or _GIT_ID.fullmatch(source_head) is None
        or not isinstance(source_tree, str)
        or _GIT_ID.fullmatch(source_tree) is None
    ):
        return False
    if "native_dispatch" in receipt:
        native = receipt["native_dispatch"]
        if not isinstance(native, dict) or set(native) != {"dispatch_nonce", "dispatch_ref"}:
            return False
        nonce, dispatch_ref = native["dispatch_nonce"], native["dispatch_ref"]
        if (
            not isinstance(nonce, str)
            or re.fullmatch(r"[0-9]+-[0-9a-f]{16}", nonce) is None
            or not isinstance(dispatch_ref, str)
            or not is_transport_ref(dispatch_ref, nonce)
        ):
            return False
    native_completion = receipt.get("native_completion")
    completion = row.get("completion")
    requires_preflight_proof = (
        "native_pre_model_refusal" in receipt
        or (
            isinstance(native_completion, dict)
            and native_completion.get("rc") == "7"
            and native_completion.get("outcome") == "dispatch_refused"
        )
        or (
            isinstance(completion, dict)
            and completion.get("outcome") == "dispatch_refused"
            and "provider_refusal" not in row
        )
    )
    if requires_preflight_proof:
        proof = receipt.get("native_pre_model_refusal")
        if (
            not isinstance(proof, dict)
            or proof.get("phase") != "execution_preflight"
            or _native_pre_model_reason(receipt, proof) != "native_execution_preflight_refused"
            or row.get("settlement_status") != "settled"
            or row.get("outcome_class") != PassOutcomeClass.INFRA_STOP.value
            or "provider_refusal" in row
            or completion
            != {
                "outcome": "dispatch_refused",
                "refusal_reason": None,
                "blocking_ids": [],
                "blocking_fingerprints": [],
            }
        ):
            return False
    if row.get("kind") == "gate":
        scope = receipt.get("source_review_scope")
        expected_scope_keys = {
            "schema_version",
            "task_ref",
            "lane_id",
            "source_branch",
            "review_cycle_subject_branch",
            "integration_branch",
            "base_sha",
            "tip_sha",
            "source_tree",
        }
        if (
            not isinstance(scope, dict)
            or set(scope) != expected_scope_keys
            or type(scope.get("schema_version")) is not int
            or scope["schema_version"] != 1
            or not all(
                isinstance(scope.get(key), str) and scope[key].strip()
                for key in ("task_ref", "lane_id", "integration_branch")
            )
            or not isinstance(scope.get("base_sha"), str)
            or _GIT_ID.fullmatch(scope["base_sha"]) is None
            or _subject_ref(scope.get("review_cycle_subject_branch")) != ref
            or scope.get("source_branch") != source_branch
            or scope.get("tip_sha") != source_head
            or scope.get("source_tree") != source_tree
        ):
            return False
        return _settled_review_row(
            row,
            sequence,
            allow_gate_evidence=True,
            expected_reviewed_head=source_head,
            data=data,
            check_chronology=check_chronology,
            pass_id=pass_id,
        )
    return "source_review_scope" not in receipt and _settled_review_row(
        row, sequence, data=data, check_chronology=False, pass_id=pass_id
    )


def _require_attributed_reservations(data, dispatches, pass_id, reason, *, subject_refs):
    from .pass_outcome_class import PassOutcomeClass
    from .review_cycle_ledger import KINDS, LEGACY_PRODUCER, _legacy_order

    rows = data["rows"]
    _require(dispatches.keys() <= rows.keys(), reason)
    shell_gate_attributed = False
    for dispatch_id, row in rows.items():
        branch = row.get("subject_branch")
        ref = _subject_ref(branch)
        kind = row.get("kind")
        _require(
            dispatch_id
            and dispatch_id != pass_id
            and row.get("dispatch_id") == dispatch_id
            and ref is not None
            and isinstance(kind, str)
            and kind in KINDS
            and row.get("activated_at") == data["activated_at"],
            reason,
        )
        # Attached-unjudged gate evidence embeds managed_identity.pass_id even when
        # the separate dispatch receipt is absent; exclude the candidate pass unconditionally.
        completion = row.get("completion")
        if isinstance(completion, dict):
            ev = completion.get("evidence")
            ev_managed = ev.get("managed_identity") if isinstance(ev, dict) else None
            if isinstance(ev_managed, dict):
                _require(ev_managed.get("pass_id") != pass_id, reason)
        receipt = dispatches.get(dispatch_id)
        legacy = row.get("legacy_source")
        decision_val = row.get("decision")
        if decision_val != "reserved":
            _require(
                isinstance(decision_val, str)
                and decision_val in ("approval_required", "ledger_hold", "cycle_budget_stop", "review_budget_exhausted")
                and row.get("completion") is None
                and row.get("settled_sequence") is None
                and row.get("settlement_status") is None
                and row.get("outcome_class") == PassOutcomeClass.PENDING.value
                and legacy is None
                and receipt is None,
                reason,
            )
            continue
        if legacy is not None:
            record = legacy.get("record") if isinstance(legacy, dict) else None
            _require(
                receipt is None
                and isinstance(legacy, dict)
                and legacy.get("producer") == LEGACY_PRODUCER
                and _legacy_order(record, branch) is not None
                and record["dispatch_id"] == dispatch_id
                and record["pass_id"] != pass_id,
                reason,
            )
            continue

        # The engine can commit a reservation before publishing its pass binding.
        # That gap is ambiguous for every subject this pass could have charged,
        # except a settled raw-shell gate/analysis review which never carries
        # managed_identity.
        if ref in subject_refs:
            if receipt is None:
                raise NonexecutionHold(reason)
            if "managed_identity" not in receipt:
                _require(
                    _attributed_shell_review(receipt, row, data, ref, check_chronology=False, pass_id=pass_id),
                    reason,
                )
                if kind == "gate":
                    shell_gate_attributed = True
        if receipt is None:
            continue

        decision = receipt.get("decision")
        reserved = decision.get("row") if isinstance(decision, dict) else None
        identity_keys = ("dispatch_id", "subject_branch", "kind")
        stable_keys = (*identity_keys, "decision", "activated_at", "issued_sequence")
        token = receipt.get("token")
        # Only attribute completed, unrelated caller-settled analysis here.
        # This is read-only and grants no authority to settle or dispatch.
        unrelated_analysis = (
            receipt.get("settlement_owner") == "caller"
            and kind == "analysis"
            and ref not in subject_refs
            and receipt.get("state") == "prepared"
            and set(receipt) == {"decision", "identity", "settlement_owner", "state", "threat_model_pin", "token"}
            and _settled_review_row(row, data.get("sequence"), check_chronology=False, pass_id=pass_id)
        )
        state_val = receipt.get("state")
        owner_val = receipt.get("settlement_owner")
        _require(
            receipt["identity"] == {key: row[key] for key in identity_keys}
            and isinstance(state_val, str)
            and state_val in ("prepared", "transport_started")
            and (unrelated_analysis or (isinstance(owner_val, str) and owner_val in ("engine", "adapter", "shell")))
            and isinstance(token, str)
            and re.fullmatch("[0-9a-f]{48}", token)
            and isinstance(reserved, dict)
            and decision.get("status") == "reserved"
            and _encoded({key: reserved[key] for key in stable_keys if key in reserved})
            == _encoded({key: row[key] for key in stable_keys if key in row}),
            reason,
        )
    if shell_gate_attributed:
        _require(_valid_ledger_chronology(data, pass_id=pass_id), reason)


def _require_no_host_execution_artifacts(repo, state_dir, pass_id, reason, *, subject_branch=None):
    """A host reservation, dispatch or job disconfirms pass-level recovery.

    Returns a digest of every record validated here. Producers only add records
    and fields, so two equal digests mean no record changed between the reads.
    """
    from .lane_lifecycle_contracts import job_id_for
    from .remote_job_ledger import RemoteJobLedgerError, plan_review_failure
    from .review_cycle_dispatch import trusted_policy
    from .review_cycle_ledger import ReviewCycleLedger, _Hold

    target_ref = _subject_ref(subject_branch)
    _require(target_ref is not None, reason)
    subject_refs = {target_ref}
    host = authority(repo)
    dispatches = {}
    dispatch_locks = set()
    jobs = {}
    for name, dispatch in _host_json_records(host / "review_cycle_dispatch", reason, include_locks=True):
        if dispatch is None:
            dispatch_locks.add(name)
            continue
        identity = dispatch.get("identity")
        _require(isinstance(identity, dict), reason)
        dispatch_id = identity.get("dispatch_id")
        ref = _subject_ref(identity.get("subject_branch"))
        _require(
            isinstance(dispatch_id, str)
            and dispatch_id.strip()
            and name == _sha(dispatch_id.encode()) + ".json"
            and dispatch_id != pass_id
            and ref is not None,
            reason,
        )
        managed = dispatch.get("managed_identity")
        if "managed_identity" in dispatch:
            _require(
                isinstance(managed, dict)
                and all(
                    isinstance(managed.get(key), str) and managed[key].strip()
                    for key in ("task_ref", "lane_id", "pass_id", "worktree_path")
                )
                and Path(managed["worktree_path"]).is_absolute()
                and managed["pass_id"] != pass_id,
                reason,
            )
        # Protected source bindings identify review accounts this worktree branch
        # could have charged. They can only extend the subjects requiring attribution.
        source = dispatch.get("managed_source")
        if _subject_ref(dispatch.get("source_branch")) == target_ref or (
            isinstance(source, dict) and _subject_ref(source.get("branch")) == target_ref
        ):
            subject_refs.add(ref)
        # The producer binds refusal evidence to the original managed pass.
        # Contradictory copies cannot establish that a reservation belongs elsewhere.
        for key in ("native_pre_model_refusal", "adapter_pre_dispatch_refusal"):
            if key not in dispatch:
                continue
            proof = dispatch[key]
            _require(
                (managed is not None or dispatch.get("settlement_owner") != "engine")
                and isinstance(proof, dict)
                and "managed_identity" in proof
                and _encoded(proof["managed_identity"]) == _encoded(managed),
                reason,
            )
            if key == "native_pre_model_refusal":
                _require(
                    _encoded(proof.get("identity")) == _encoded(identity)
                    and _encoded(proof.get("reservation")) == _encoded(dispatch.get("decision")),
                    reason,
                )
                continue
            envelope = proof.get("envelope_json")
            _require(isinstance(envelope, str), reason)
            try:
                raw = envelope.encode()
                payload = _json(raw).get("raw_payload")
            except (DispositionHold, UnicodeEncodeError) as exc:
                raise NonexecutionHold(reason) from exc
            _require(
                proof.get("schema") == "workbay/adapter-pre-dispatch-refusal@1"
                and proof.get("envelope_sha256") == _sha(raw)
                and isinstance(payload, dict)
                and _encoded(payload.get("review_cycle")) == _encoded(dispatch.get("decision")),
                reason,
            )
        dispatches[dispatch_id] = dispatch

    # The pass's dispatch lock is durable evidence even if its ledger row and receipt are absent.
    _require(f"{_sha(pass_id.encode())}.lock" not in dispatch_locks, reason)

    for name, job in _host_json_records(state_dir / "remote-jobs" / "ledger", reason):
        spec = job.get("spec")
        _require(
            isinstance(spec, dict)
            and all(isinstance(spec.get(key), str) and spec[key].strip() for key in ("task_ref", "lane_id", "pass_id"))
            and type(spec.get("attempt")) is int
            and spec["attempt"] >= 0
            and spec.get("job_id")
            == name.removesuffix(".json")
            == job_id_for(spec["task_ref"], spec["lane_id"], spec["pass_id"], spec["attempt"])
            and spec["pass_id"] != pass_id,
            reason,
        )
        if "plan_review_binding" in spec:
            binding = spec["plan_review_binding"]
            _require(
                isinstance(binding, dict)
                and binding.get("review_run_id") == spec["pass_id"]
                and binding.get("job_id") == spec["job_id"],
                "nonexecution_identity_conflict",
            )
        try:
            plan_review_failure(job)
        except (RemoteJobLedgerError, KeyError, TypeError) as exc:
            raise NonexecutionHold("nonexecution_identity_conflict") from exc
        jobs[name] = job

    def revision(ledger_raw):
        return _sha(_encoded([dispatches, sorted(dispatch_locks), jobs, ledger_raw and _sha(ledger_raw)]))

    # Prepare can commit the reservation before publishing the dispatch receipt.
    # Durable producer locks distinguish that interrupted state from fresh absence.
    ledger = host / "review_cycle_ledger.json"
    if not _entry_exists(ledger):
        _require(
            not dispatches and not dispatch_locks and not _entry_exists(ledger.with_name(ledger.name + ".lock")),
            reason,
        )
        return revision(None)
    ledger_raw = _history_ledger_bytes(ledger, reason)
    try:
        data = _decode_history_ledger(
            ReviewCycleLedger(ledger, trusted_policy()), ledger_raw, project_corrections=False
        )
    except (DispositionHold, _Hold, RecursionError) as exc:
        raise NonexecutionHold(reason) from exc
    _require_attributed_reservations(data, dispatches, pass_id, reason, subject_refs=subject_refs)
    return revision(ledger_raw)


def _validate_superseded_invocations(prior, pass_id, current_token, reason):
    _require(isinstance(prior, list), reason)
    tokens = {current_token}
    for invocation in prior:
        _require(isinstance(invocation, dict) and set(invocation) == {"invocation_token", "completion_config"}, reason)
        token, request = invocation["invocation_token"], invocation["completion_config"]
        _require(
            isinstance(token, str)
            and re.fullmatch("[0-9a-f]{32}", token)
            and token not in tokens
            and (request is None or isinstance(request, dict) and request.get("pass_id") == pass_id),
            reason,
        )
        tokens.add(token)


def _legacy_superseded_candidate(state) -> bool:
    """A terminal settled pass carrying at least one request-less predecessor."""
    prior = state.get("superseded_invocations")
    return (
        state.get("status") == "done"
        and isinstance(state.get("result"), dict)
        and isinstance(prior, list)
        and bool(prior)
        and any(isinstance(item, dict) and item.get("completion_config") is None for item in prior)
    )


def _legacy_superseded_subject(repo, state_dir, pass_id, state, raw):
    """Exact-record identity for the conservative legacy abandonment (Issue #63).

    Binds the original bytes (``record_sha256``), the complete ordered
    predecessor lineage and the current invocation. The charge counts every
    request-less predecessor as executed with UNKNOWN usage; nothing is
    excluded from history and no non-execution conclusion follows.
    """
    reason = _SUPERSEDED_UNKNOWN
    _require(administrative_view(state_dir, pass_id, state, raw) is None, "nonexecution_closed_unknown")
    token = state.get("invocation_token")
    _require(isinstance(token, str) and re.fullmatch("[0-9a-f]{32}", token), reason)
    prior = state["superseded_invocations"]
    _validate_superseded_invocations(prior, pass_id, token, reason)
    result = state["result"]
    binding = state.get("lane_cycle_binding")
    _require(binding is None or isinstance(binding, dict), reason)
    branch = state.get("branch")
    bound = (binding or {}).get("branch")
    _require(branch is None or bound is None or branch == bound, "nonexecution_binding_mismatch")
    task_ref, lane_id = state.get("task_ref"), state.get("lane_id")
    _require(
        all(isinstance(value, str) and value for value in (task_ref, lane_id))
        and result.get("pass_id", pass_id) == pass_id
        and result.get("task_ref", task_ref) == task_ref
        and result.get("lane_id", lane_id) == lane_id,
        "nonexecution_result_contradiction",
    )
    unknown = [item["invocation_token"] for item in prior if item["completion_config"] is None]
    identity = dict(
        repository=str(authority(repo)),
        pass_id=pass_id,
        task_ref=task_ref,
        lane_id=lane_id,
        branch=branch if branch is not None else bound,
        invocation_token=token,
        superseded_invocations=prior,
        record_sha256=_sha(raw),
        charge=dict(
            policy="conservative",
            execution="UNKNOWN",
            charged_invocations=unknown,
            charged_rounds=len(unknown),
            excluded_from_history=False,
        ),
    )
    return identity, LEGACY_SUPERSEDED_ABANDONABLE


def legacy_hold_token(identity):
    """The CustodyDisposition hold token an operator attests for this record."""
    from .custody_disposition import legacy_superseded_token

    return legacy_superseded_token(identity)


def _legacy_attestation_bytes(repo, identity, expected_sha256=None):
    from .custody_disposition import DispositionRefused, operator_attestation_bytes

    try:
        return operator_attestation_bytes(
            repo, legacy_hold_token(identity), "abandon_conservative_charge", expected_sha256=expected_sha256
        )
    except DispositionRefused as exc:
        raise NonexecutionHold(str(exc)) from exc


def _sealed_wave_source(repo, state_dir, state, worktree, head, sealed_branch):
    """Corroborate a committed recovery whose lane worktree has been retired.

    The branch was observed when the operator signed, and only the protected
    recovery receipt still names it. Retained registration history and the
    immutable Git objects must agree with it independently. Every other identity
    field is rebuilt from the pass record, so a receipt never proves itself.
    New attestations never reach this: they need the live worktree.

    Returns the source tree and the registry revision that proved it. The
    identity counter only grows: every insert and every path or branch change
    advances it, and the lane's epoch advances on every status change. Two
    equal revisions therefore mean ownership held at every moment between them,
    even against a change that was undone.
    """
    from workbay_handoff_mcp import RuntimeConfig
    from workbay_handoff_mcp.enums import TERMINAL_LANE_STATUSES
    from workbay_handoff_mcp.import_export import registration_history
    from workbay_handoff_mcp.lanes_recording import _lanes_naming_branch, _normalize_branch_lookup_name
    from workbay_handoff_mcp.shared_schema import connect_handoff_db

    reason = "nonexecution_sealed_source_unproven"
    # The registry's own spelling rule: heads, remotes and short names agree.
    branch_name = _normalize_branch_lookup_name(sealed_branch)
    try:
        config = RuntimeConfig.for_repo(repo)
        _require(config.state_dir.resolve(strict=True) == state_dir.resolve(strict=True), reason)
        if branch_name is None:
            raise NonexecutionHold(reason)
        # A record without a task would read every task's registrations.
        owner = (state["task_ref"], state["lane_id"])
        _require(all(isinstance(value, str) and value for value in owner), reason)
        # One read transaction: history and every task's current rows are the
        # same committed state, so a lane cannot move between the two reads.
        with closing(connect_handoff_db(config.db_path, read_only=True)) as conn:
            conn.execute("BEGIN")
            history = registration_history(conn, state["task_ref"])
            current = _lanes_naming_branch(conn, branch_name)
            counter = conn.execute("SELECT value FROM worktree_lanes_identity_seq_counter WHERE id = 1").fetchone()
        _require(counter is not None, reason)
        # Any other registration of this lane or branch leaves ownership open.
        rows = [
            row
            for row in history
            if row["lane_id"] == state["lane_id"] or _normalize_branch_lookup_name(row["branch"]) == branch_name
        ]
        _require(len(rows) == 1, reason)
        row = rows[0]
        _require(
            (row["task_ref"], row["lane_id"], row["branch"]) == (*owner, sealed_branch)
            and row["status"] in TERMINAL_LANE_STATUSES
            and Path(row["worktree_path"]).resolve() == Path(worktree),
            reason,
        )
        # No other task may name the branch, even through a registry correction.
        _require([item["id"] for item in current] == ([] if row.get("_archived") else [row["id"]]), reason)
        commit = _subject_probe(
            repo, "--no-replace-objects", "rev-parse", "--verify", f"{head}^{{commit}}", check=True
        ).stdout.strip()
        _require(commit == head, reason)
    except NonexecutionHold:
        raise
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error, subprocess.SubprocessError) as exc:
        raise NonexecutionHold(reason) from exc
    return _constructor_source_tree(repo, head, None), (row["id"], row.get("cycle_epoch"), counter[0])


def _wave_source_retired(worktree):
    """True only for a proven absence; live validation reports anything else."""
    if not (isinstance(worktree, str) and "\0" not in worktree and Path(worktree).is_absolute()):
        return False
    try:
        return not _entry_exists(Path(worktree))
    except OSError:
        return False


def _unbound_wave_subject(repo, state_dir, pass_id, state, raw, *, sealed_branch=None):
    """Candidate for independent operator evidence only, never proof by itself.

    ``sealed_branch`` comes only from a committed recovery receipt. It is used
    only when the lane worktree no longer exists; a present path stays live-only.
    """
    reason = _ENGINE_REFUSAL_UNPROVEN
    result = state["result"]
    frozen = state.get("lane_cycle_binding")
    request = result.get("completion_config")
    refusal = result.get("review_cycle_refusal")
    _require(
        set(state) == {"status", "task_ref", "lane_id", "started_at", "lane_cycle_binding", "result"}
        and state["status"] == "done"
        and isinstance(state["started_at"], str)
        and isinstance(frozen, dict)
        and frozen.get("v") == 1
        and all(k in frozen and frozen[k] is None for k in (
            "row_id", "cycle_epoch", "source_base_sha", "branch", "worktree_path"
        ))
        and all(state[k] == frozen.get(k) == result.get(k) for k in ("task_ref", "lane_id"))
        and isinstance(request, dict)
        and request.get("pass_id") == result.get("pass_id") == pass_id
        and request.get("dry_run") is False
        and result.get("outcome") == "dispatch_refused"
        and result.get("reason") == "dispatch_retry"
        and result.get("error") == "review_cycle_subject_hold_timeout"
        and result.get("commit_landed") is False
        and result.get("branch") is None
        and result.get("resolved_model") is None
        and isinstance(refusal, dict)
        and refusal.get("status") == result["reason"]
        and refusal.get("reason") == result["error"]
        and isinstance(refusal.get("row"), dict)
        and refusal["row"].get("retryable") is True,
        reason,
    )
    _require_no_execution(state, result, request)
    _private(state_dir, directory=True)
    _private(_pass_path(state_dir, pass_id))
    worktree = result.get("worktree_path")
    sealed = sealed_branch is not None and _wave_source_retired(worktree)
    branch = sealed_branch
    if not sealed:
        _constructor_source(repo, state_dir, worktree)
        branch = _git(Path(worktree), "symbolic-ref", "--short", "HEAD")
        # Verify today's checkout for scoping only. Preserve the missing
        # historical cursor and token in the identity the operator must sign.
        _binding(repo, state["task_ref"], state["lane_id"], branch, worktree)
    head = request.get("start_head_ref")
    _require(isinstance(head, str) and re.fullmatch("[0-9a-f]{40}", head), reason)
    if sealed:
        proof = _sealed_wave_source(repo, state_dir, state, worktree, head, branch)
    else:
        _require(_git(repo, "rev-parse", head + "^{commit}") == head, reason)
    evidence = _require_no_host_execution_artifacts(repo, state_dir, pass_id, reason, subject_branch=branch)
    if sealed:
        # Path, registry and host evidence share no transaction, and a path has no
        # revision. Each validation therefore runs on both sides of one path check
        # and reports a revision of everything it read: unchanged, they make all
        # three facts true at that moment. Unrelated registrations or dispatches
        # also hold; the caller may ask again.
        mismatch = "nonexecution_constructor_source_mismatch"
        _require(_wave_source_retired(worktree), mismatch)
        _require(_sealed_wave_source(repo, state_dir, state, worktree, head, branch) == proof, mismatch)
        _require(
            _require_no_host_execution_artifacts(repo, state_dir, pass_id, reason, subject_branch=branch) == evidence,
            mismatch,
        )
    _require(regular_bytes(_pass_path(state_dir, pass_id)) == raw, "nonexecution_record_changed")
    return dict(
        repository=str(authority(repo)), pass_id=pass_id, task_ref=state["task_ref"], lane_id=state["lane_id"],
        candidate_branch=branch, worktree_path=worktree, invocation_token=None, source_head=head,
        source_tree=proof[0] if sealed else _git(repo, "rev-parse", head + "^{tree}"), binding=frozen, completion_config=request,
        started_at=state["started_at"],
    ), "pre_model_refusal"


def _attestation_subject(repo, state_dir, pass_id, state, raw, constructor, *, sealed_branch=None):
    if constructor is None and _legacy_superseded_candidate(state):
        return _legacy_superseded_subject(repo, state_dir, pass_id, state, raw)
    if constructor is None:
        _require_clear_disposition(state_dir, pass_id, state, raw)
        result = state.get("result")
        if (
            isinstance(result, dict)
            and result.get("nonexecution_evidence_error") == "nonexecution_constructor_source_mismatch"
            and result.get("error") == "review_cycle_subject_hold_timeout"
        ):
            return _unbound_wave_subject(repo, state_dir, pass_id, state, raw, sealed_branch=sealed_branch)
    prior = state.get("superseded_invocations", [])
    if constructor is not None:
        _require(prior, "nonexecution_already_authenticated")
        _require(all(item["completion_config"] is None for item in prior), _SUPERSEDED_UNKNOWN)
        _require_no_host_execution_artifacts(
            repo, state_dir, pass_id, _SUPERSEDED_UNKNOWN, subject_branch=constructor.get("branch")
        )
        return {**constructor, "repository": str(authority(repo)), "superseded_invocations": prior}, _ADMITTED_CRASH

    if state.get("status") == "admitted":
        has_lineage = "superseded_invocations" in state
        reason = _SUPERSEDED_UNKNOWN if has_lineage else "nonexecution_admitted_crash_unproven"
        _require(
            _BARE_INVOCATION_FIELDS
            <= state.keys()
            <= _BARE_INVOCATION_FIELDS | {"completion_config", "superseded_invocations"}
            and state.get("completion_config") is None,
            reason,
        )
        binding = _thin_invocation_binding(state, reason)
        if has_lineage:
            _validate_superseded_invocations(prior, pass_id, state["invocation_token"], reason)
            _require(prior and all(item["completion_config"] is None for item in prior), reason)
        _require_no_host_execution_artifacts(repo, state_dir, pass_id, reason, subject_branch=binding["branch"])
        classification = _ADMITTED_CRASH
        completion = None
    elif prior:
        raise NonexecutionHold(_SUPERSEDED_UNKNOWN)
    elif _engine_refusal_candidate(state, pass_id):
        binding = state["lane_cycle_binding"]
        _require_no_host_execution_artifacts(
            repo, state_dir, pass_id, _ENGINE_REFUSAL_UNPROVEN, subject_branch=binding["branch"]
        )
        classification = "pre_model_refusal"
        completion = state["result"].get("completion_config")
    else:
        return _historical(repo, state_dir, pass_id, state)

    # The two thin refusal producers and the initial admission record have no
    # outer source identity. Bind to the retained worktree and Git common dir
    # without borrowing a request or source head from today's lane.
    _private(state_dir, directory=True)
    _private(_pass_path(state_dir, pass_id))
    worktree = binding["worktree_path"]
    _constructor_source(repo, state_dir, worktree)
    head = completion["start_head_ref"] if completion is not None else None
    base = binding.get("source_base_sha")
    if base is not None:
        _require(isinstance(base, str) and re.fullmatch("[0-9a-f]{40}", base), "nonexecution_source_unavailable")
        _require(_git(repo, "rev-parse", base + "^{commit}") == base, "nonexecution_source_mismatch")
        if head is not None:
            _git(repo, "merge-base", "--is-ancestor", base, head)
    identity = dict(
        repository=str(authority(repo)),
        pass_id=pass_id,
        task_ref=state["task_ref"],
        lane_id=state["lane_id"],
        branch=binding["branch"],
        worktree_path=worktree,
        invocation_token=state["invocation_token"],
        source_head=head,
        source_tree=_git(repo, "rev-parse", head + "^{tree}") if head is not None else None,
        binding=binding,
        completion_config=completion,
        started_at=state["started_at"],
    )
    if prior:
        identity["superseded_invocations"] = prior
    return identity, classification


def _validate_attestation(raw, identity, record_raw, classification):
    value = _json(raw)
    # Canonical encoding preserves JSON types, including true versus 1.
    declared_identity = _encoded(value.get("identity"))
    _require(
        value.get("schema") == "workbay/offload-nonexecution-attestation@1"
        and declared_identity == _encoded(identity)
        and value.get("classification") == classification
        and value.get("record_sha256") == _sha(record_raw)
        and value.get("request_sha256") == _sha(declared_identity)
        and type(value.get("operator_uid")) is int
        and value.get("operator_uid") == os.getuid()
        and value.get("approved_by") == pwd.getpwuid(os.getuid()).pw_name
        and isinstance(value.get("reason"), str)
        and value["reason"].strip()
        and isinstance(value.get("created_at"), str),
        "nonexecution_attestation_mismatch",
    )
    evidence = base64.b64decode(value["evidence_base64"], validate=True)
    _require(
        bool(evidence) and evidence != record_raw and value["evidence_sha256"] == _sha(evidence),
        "nonexecution_attestation_evidence_mismatch",
    )
    return value


def _recovery_record(raw, identity, classification, attestation):
    if classification == LEGACY_SUPERSEDED_ABANDONABLE:
        # The authenticated 'abandonment' custody receipt: same exact-record
        # custody contract, distinct schema, explicit conservative charge.
        return dict(
            schema=_LEGACY_ABANDONMENT_SCHEMA,
            identity=identity,
            classification=classification,
            record_sha256=_sha(raw),
            original_base64=base64.b64encode(raw).decode(),
            attestation_sha256=_sha(attestation),
            charge=identity["charge"],
        )
    return dict(
        schema="workbay/offload-nonexecution-recovery@1",
        identity=identity,
        classification=classification,
        record_sha256=_sha(raw),
        original_base64=base64.b64encode(raw).decode(),
        attestation_sha256=_sha(attestation),
    )


def _authenticated_recovery(repo, state_dir, pass_id, state, raw, paths):
    """Verify committed custody, or return None if the commit marker is absent."""
    attestation_path, custody_path = paths
    try:
        if not _entry_exists(custody_path):
            return None
        custody_raw = _private_bytes(custody_path)
    except OSError as exc:
        raise NonexecutionHold("nonexecution_custody_invalid") from exc
    custody = _json(custody_raw)
    _require(custody.get("record_sha256") == _sha(raw), "nonexecution_custody_mismatch")
    constructor = _authenticated_constructor(repo, state_dir, pass_id, state, raw)
    # A hint only: the rebuilt identity and the exact receipt bytes are compared below.
    sealed = custody.get("identity")
    identity, classification = _attestation_subject(
        repo, state_dir, pass_id, state, raw, constructor,
        sealed_branch=sealed.get("candidate_branch") if isinstance(sealed, dict) else None,
    )
    if classification == LEGACY_SUPERSEDED_ABANDONABLE:
        attestation = _legacy_attestation_bytes(repo, identity, expected_sha256=custody.get("attestation_sha256"))
    else:
        attestation = _private_bytes(_attestation_path(attestation_path, raw, classification))
        _validate_attestation(attestation, identity, raw, classification)
    _require(
        custody_raw == _encoded(_recovery_record(raw, identity, classification, attestation)),
        "nonexecution_custody_mismatch",
    )
    _require(regular_bytes(_pass_path(state_dir, pass_id)) == raw, "nonexecution_record_changed")
    return identity, classification


def _authenticated_abandonment(state_dir, pass_id, state, raw) -> bool:
    from .offload_pass import _authenticated_abandoned_nonexecution

    if not _authenticated_abandoned_nonexecution(Path(state_dir), pass_id, state):
        result = state.get("result")
        if state.get("status") == "abandoned" and isinstance(result, dict) and "abandonment_evidence" in result:
            raise NonexecutionHold("nonexecution_abandonment_unproven")
        return False
    _require_clear_disposition(state_dir, pass_id, state, raw)
    _require(regular_bytes(_pass_path(state_dir, pass_id)) == raw, "nonexecution_record_changed")
    return True


def _authenticated_disposition(repo, state_dir, pass_id, raw, *, _scan_authority: _ScanAuthority | None = None):
    """Return ``(publication_fenced, nonexecution)`` for these exact bytes.

    The two answers are distinct (RES-19). Every authenticated exact-record
    disposition fences the original bytes against ordinary publication, while
    only a non-execution disposition removes the pass from executed history.
    A legacy abandonment is fenced yet remains executed history.
    """
    state = _json(raw)
    recovered = _authenticated_recovery(
        repo, state_dir, pass_id, state, raw, _paths(repo, pass_id, scan_auth=_scan_authority)
    )
    if recovered is not None:
        # A legacy abandonment settles the predecessor hold only; the
        # terminal pass remains executed history (conservative charge).
        return True, recovered[1] != LEGACY_SUPERSEDED_ABANDONABLE
    if _authenticated_abandonment(state_dir, pass_id, state, raw):
        return True, True
    constructor = _authenticated_constructor(repo, state_dir, pass_id, state, raw, scan_auth=_scan_authority)
    prior = state.get("superseded_invocations", [])
    if constructor is not None:
        _require(not prior, _SUPERSEDED_UNKNOWN)
        return True, True
    if state.get("status") == "done" and isinstance(prior, list):
        _require(
            not any(isinstance(item, dict) and item.get("completion_config") is None for item in prior),
            _SUPERSEDED_UNKNOWN,
        )
    if _engine_refusal_candidate(state, pass_id):
        _require_clear_disposition(state_dir, pass_id, state, raw)
        _require_no_host_execution_artifacts(
            repo, state_dir, pass_id, _ENGINE_REFUSAL_UNPROVEN, subject_branch=state["lane_cycle_binding"]["branch"]
        )
        raise NonexecutionHold(_ATTESTATION_REQUIRED)
    return False, False


def authenticated_nonexecution(repo, state_dir, pass_id, raw, *, _scan_authority: _ScanAuthority | None = None):
    """Read-only, exact bytes + current subject + retained authority. No labels."""
    return _authenticated_disposition(repo, state_dir, pass_id, raw, _scan_authority=_scan_authority)[1]


def authenticated_publication_fence(repo, state_dir, pass_id, raw) -> bool:
    """Whether committed exact-record custody makes these original bytes immutable.

    Ordinary publishers (``write_pass_state``) consult this, never the
    execution classification: a legacy abandonment keeps the pass executed but
    its receipt binds ``record_sha256``, so a same-invocation rewrite would make
    every later authentication fail closed. Invalid custody raises.
    """
    return _authenticated_disposition(repo, state_dir, pass_id, raw)[0]


def authenticated_current_invocation(repo, state_dir, pass_id, raw) -> bool:
    """Authenticate the current invocation through committed recovery or a constructor.

    A constructor proof covers the current invocation alone. Use
    ``authenticated_nonexecution`` for whole-pass classification.
    """
    scope = _authenticated_invocation_scope(repo, state_dir, pass_id, _json(raw), raw)
    return scope is not None and scope != "legacy_abandonment"


def _authenticated_invocation_scope(
    repo, state_dir, pass_id, state, raw
) -> Literal["recovery", "abandonment", "legacy_abandonment", "constructor"] | None:
    """Resolve committed whole-pass custody before current-only proof.

    ``legacy_abandonment`` authenticates only the conservative charge of
    request-less predecessors; it proves nothing about the current invocation.
    """
    recovered = _authenticated_recovery(repo, state_dir, pass_id, state, raw, _paths(repo, pass_id))
    if recovered is not None:
        return "legacy_abandonment" if recovered[1] == LEGACY_SUPERSEDED_ABANDONABLE else "recovery"
    if _authenticated_abandonment(state_dir, pass_id, state, raw):
        return "abandonment"
    constructor = _authenticated_constructor(repo, state_dir, pass_id, state, raw)
    if constructor is None:
        return None
    # The native history join consumes complete predecessor requests.
    # Whole-pass operator recovery uses its own proof for null requests.
    _require(
        not any(item["completion_config"] is None for item in state.get("superseded_invocations", [])),
        _SUPERSEDED_UNKNOWN,
    )
    return "constructor"


def _constructor_source(repo, state_dir, worktree, *, expected_branch=None):
    """Prove a retained lane is a live worktree of this host authority.

    A receipt's source path is not itself authority. Same objects in a clone,
    a Git-directory redirect or a retired path do not prove this relationship.
    No authenticated source archive contract is available here.
    """
    from workbay_handoff_mcp import RuntimeConfig

    reason = "nonexecution_constructor_source_mismatch"
    _require(isinstance(worktree, str) and "\0" not in worktree and Path(worktree).is_absolute(), reason)
    source = Path(worktree)
    try:
        _require(not source.is_symlink() and source == source.resolve(strict=True) and source.is_dir(), reason)
        marker = source / ".git"
        _require(not marker.is_symlink(), reason)
        marker_raw = regular_bytes(marker) if marker.is_file() else None
        common = authority(repo).parent.resolve(strict=True)
        _require(authority(source).parent.resolve(strict=True) == common, reason)
        _require(_git(source, "rev-parse", "--show-toplevel") == str(source), reason)
        git_dir = Path(_git(source, "rev-parse", "--absolute-git-dir"))
        _require(git_dir == git_dir.resolve(strict=True), reason)
        if git_dir == common:
            _require(marker_raw is None and marker.resolve(strict=True) == common, reason)
        else:
            _require(git_dir.parent == common / "worktrees" and marker_raw is not None, reason)
            # Check both ends of Git's linked-worktree relationship. Merely
            # pointing .git at another lane's Git directory is not membership.
            backlink = regular_bytes(git_dir / "gitdir")
            _require(backlink.decode().strip() == str(marker), reason)
            _require(regular_bytes(marker) == marker_raw, reason)
        _require(
            "worktree " + str(source) in _git(repo, "worktree", "list", "--porcelain", "-z").split("\0")
            and RuntimeConfig.for_repo(source).state_dir.resolve(strict=True) == state_dir.resolve(strict=True),
            reason,
        )
        if expected_branch is not None:
            _require(_git(source, "symbolic-ref", "--quiet", "HEAD") == expected_branch, reason)
        if marker_raw is not None:
            _require(regular_bytes(marker) == marker_raw, reason)
            _require(regular_bytes(git_dir / "gitdir") == backlink, reason)
    except (DispositionHold, OSError, RuntimeError, UnicodeError, subprocess.SubprocessError) as exc:
        raise NonexecutionHold("nonexecution_constructor_source_unavailable") from exc


def _authenticate_constructor_source(repo, state_dir, db_path, original, source_head, *, v2):
    mismatch = "nonexecution_constructor_source_mismatch"
    unavailable = "nonexecution_constructor_source_unavailable"
    worktree = original.get("worktree_path")
    _require(isinstance(worktree, str) and Path(worktree).is_absolute(), mismatch)
    old = Path(worktree)
    try:
        present = _entry_exists(old)
    except (OSError, ValueError) as exc:
        raise NonexecutionHold(unavailable) from exc
    if present:
        _constructor_source(repo, state_dir, worktree)
        return

    from workbay_handoff_mcp.shared_schema import connect_handoff_db

    try:
        with closing(connect_handoff_db(db_path, read_only=True)) as conn:
            row = conn.execute(
                "SELECT * FROM worktree_lanes WHERE id=? AND task_ref=? AND lane_id=? AND branch=?",
                (original["id"], original["task_ref"], original["lane_id"], original["branch"]),
            ).fetchone()
    except (OSError, sqlite3.Error) as exc:
        raise NonexecutionHold(unavailable) from exc
    _require(row is not None and row["worktree_path"] != worktree, unavailable)
    if v2 and "identity_seq" in row.keys():
        # The AUTOINCREMENT row ID pins the registration. Its identity cursor
        # advances on path changes, so require it to have stayed the same or
        # advanced while retaining the original cursor in the receipt.
        seq = row["identity_seq"]
        _require(type(seq) is int and seq >= original["identity_seq"], mismatch)

    expected_branch, _ = _canonical_branch_ref(original["branch"])
    _require(expected_branch is not None, mismatch)
    _constructor_source(repo, state_dir, row["worktree_path"], expected_branch=expected_branch)
    try:
        _subject_probe(repo, "--no-replace-objects", "cat-file", "-e", f"{source_head}^{{commit}}", check=True)
        present = _entry_exists(old)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise NonexecutionHold(unavailable) from exc
    _require(not present, mismatch)


def _is_pre_admission_refusal(actual) -> bool:
    """The engine's typed ``dispatch_refused`` shapes that precede any reservation.

    Each shape is published by ``run_offload_pass`` before a review cycle is
    reserved or a model is dispatched: a tier/model route disagreement, a
    subject-resolution hold (which carries no ``failure_class``), and a
    review-cycle ``ledger_hold`` decision. The label alone never proves
    non-execution; callers still require the sealed v2 receipt and clear host
    execution artifacts (SECD-05).
    """
    reason = actual.get("reason")
    if reason == "tier_model_disagreement":
        return actual.get("failure_class") == "routing"
    if reason == "subject_resolution_hold":
        return isinstance(actual.get("subject_resolution"), dict)
    if reason == "ledger_hold":
        refusal = actual.get("review_cycle_refusal")
        return isinstance(refusal, dict) and refusal.get("status") == "ledger_hold"
    return False


def _authenticated_constructor(repo, state_dir, pass_id, state, raw, *, scan_auth: _ScanAuthority | None = None):
    """Positive host producer receipt for one invocation before admission.

    This mode can never be acquired by a historical execution. The producer
    seals the original invocation token, request, source, binding and result;
    the pass writer fences that terminal identity against subsequent reuse.
    """
    result = state.get("result")
    if not isinstance(result, dict) or "nonexecution_receipt" not in result:
        return None
    path = Path(result["nonexecution_receipt"])
    root = _root(repo, scan_auth=scan_auth) / "refusals"
    _require(
        path.parent == root and re.fullmatch("[0-9a-f]{64}\\.json", path.name),
        "nonexecution_constructor_locator_invalid",
    )
    proof_raw = _private_bytes(path)
    _require(path.stem == _sha(proof_raw), "nonexecution_constructor_digest_mismatch")
    proof = _json(proof_raw)
    identity = proof["identity"]
    v2 = proof["schema"] == "workbay/offload-nonexecution@2"
    allowed_state_keys = {
        "status",
        "task_ref",
        "lane_id",
        "result",
        "lane_cycle_binding",
        "invocation_token",
        "started_at",
        "superseded_invocations",
    }
    if v2:
        allowed_state_keys |= {"queue_intent", "queue_intent_committed", "queue_claim", "wave_submission"}
    _require(
        proof["schema"] in {"workbay/offload-nonexecution@1", "workbay/offload-nonexecution@2"}
        and proof["producer"] == "engine_before_admission"
        and identity["mode"] == result.get("mode") == "admission_refusal"
        and (identity["pass_id"], identity["task_ref"], identity["lane_id"])
        == (pass_id, state.get("task_ref"), state.get("lane_id"))
        and identity["invocation_token"] == state.get("invocation_token")
        and result.get("model_dispatched") is False
        and result.get("execution_admitted") is False
        and state.get("status") == "done"
        and ("wave_submission" not in state or state["wave_submission"] is True)
        and not set(state) - allowed_state_keys,
        "nonexecution_constructor_identity_mismatch",
    )
    actual = {
        k: v
        for k, v in result.items()
        if k not in ("mode", "nonexecution_receipt", "model_dispatched", "execution_admitted")
    }
    _require(_encoded(actual) == _encoded(proof["result"]), "nonexecution_constructor_result_mismatch")
    # Authenticate the original invocation, not permission for a new one.
    # v2 additionally sealed the retained state and incarnation cursor. v1
    # sealed the token/request/result/source and original lane binding; never
    # manufacture a missing historical cursor from today's registry.
    superseded = state.get("superseded_invocations", [])
    _require(
        isinstance(superseded, list) and (v2 or "superseded_invocations" not in state),
        "nonexecution_constructor_history_unproven",
    )
    if v2:
        _require(
            _encoded({k: v for k, v in state.items() if k not in ("status", "result")})
            == _encoded(identity["pass_state"]),
            "nonexecution_constructor_record_mismatch",
        )
    _validate_superseded_invocations(
        superseded, pass_id, identity["invocation_token"], "nonexecution_constructor_history_unproven"
    )
    # Old wave submissions had no token. Only the v2 host seal over the
    # entire single-attempt record can distinguish these from missing data.
    # Never infer a source, mint a token, or accept an unsealed retry.
    token = identity["invocation_token"]
    legacy_wave = (
        v2
        and token is None
        and set(state) == {"status", "task_ref", "lane_id", "started_at", "lane_cycle_binding", "result"}
        and isinstance(state["started_at"], str)
        and actual.get("outcome") == "dispatch_refused"
        and (
            (actual.get("reason") == "dispatch_retry" and actual.get("error") == "review_cycle_subject_hold_timeout")
            or (actual.get("reason") == "ledger_hold" and _is_pre_admission_refusal(actual))
        )
    )
    _require(
        isinstance(identity["request"], dict)
        and (legacy_wave or isinstance(token, str) and re.fullmatch("[0-9a-f]{32}", token))
        and _encoded(identity["request"]) == _encoded(actual.get("completion_config"))
        and identity["request"].get("pass_id") == pass_id,
        "nonexecution_constructor_request_mismatch",
    )
    _require_no_execution(state, result, identity["request"])
    from workbay_handoff_mcp import RuntimeConfig

    config = RuntimeConfig.for_repo(repo)
    original = identity["binding"]
    frozen = state.get("lane_cycle_binding") or {}
    source_head = identity["source_head"]
    _require(isinstance(original, dict) and isinstance(frozen, dict), "nonexecution_constructor_source_mismatch")
    binding_fields = dict(
        row_id="id",
        cycle_epoch="cycle_epoch",
        task_ref="task_ref",
        lane_id="lane_id",
        branch="branch",
        worktree_path="worktree_path",
    )
    if v2:
        binding_fields["source_base_sha"] = "source_base_sha"
    _require(
        config.state_dir.resolve() == state_dir.resolve()
        and all(original.get(k) == identity[k] for k in ("task_ref", "lane_id", "branch"))
        and all(type(original.get(k)) is int and original[k] > 0 for k in ("id", "cycle_epoch"))
        and (not v2 or type(original.get("identity_seq")) is int and original["identity_seq"] > 0)
        and _encoded({key: frozen.get(key) for key in binding_fields})
        == _encoded({key: original.get(field) for key, field in binding_fields.items()})
        and isinstance(source_head, str)
        and re.fullmatch("[0-9a-f]{40}", source_head)
        and source_head == identity["request"]["start_head_ref"],
        "nonexecution_constructor_source_mismatch",
    )
    _authenticate_constructor_source(repo, state_dir, config.db_path, original, source_head, v2=v2)
    base = original["source_base_sha"] if v2 else frozen.get("source_base_sha")
    # A pre-admission dispatch refusal stops before reserving or executing. A
    # v2 receipt can prove that fact even when the fresh lane had no pinned
    # base, provided the absent base and source head are sealed and
    # independent host records agree (checked below for every such case).
    pre_admission_refusal_without_base = (
        v2
        and base is None
        and "source_base_sha" in frozen
        and actual.get("outcome") == "dispatch_refused"
        and _is_pre_admission_refusal(actual)
    )
    _require(
        pre_admission_refusal_without_base or isinstance(base, str) and re.fullmatch("[0-9a-f]{40}", base),
        "nonexecution_constructor_source_unavailable",
    )
    # Validate immutable Git objects from the original invocation. Today's
    # branch, base, cadence and incarnation are mutable execution eligibility,
    # not disconfirmers of a protected past fact (DATA-14, DDIA ch. 11).
    # Fresh admission and the terminal pass publication fence still own their
    # checks at the effect boundary (CON-11, OSTEP ch. 32).
    _require(
        _constructor_source_tree(repo, source_head, base) == identity["source_tree"],
        "nonexecution_constructor_source_mismatch",
    )
    _require_clear_disposition(state_dir, pass_id, state, raw)
    if pre_admission_refusal_without_base or legacy_wave:
        _require_no_host_execution_artifacts(
            repo, state_dir, pass_id, _ENGINE_REFUSAL_UNPROVEN, subject_branch=identity["branch"]
        )
    _require(regular_bytes(_pass_path(state_dir, pass_id)) == raw, "nonexecution_record_changed")
    return identity


@contextmanager
def _recovery_lock(state_dir, pass_id):
    from workbay_protocol.lifecycle_coordination import LifecycleLeaseTimeout, LifecycleOwnershipError

    from .lane_publication_fence import LanePassPublicationRefused
    from .offload_pass import _pass_publication_lock
    from .wave_dispatch import pass_invocation_lease

    path = _pass_path(state_dir, pass_id)
    try:
        # Same lock order as synchronous admission. A bare acceptance held by
        # a live invocation can still proceed into execution.
        with pass_invocation_lease(state_dir, pass_id) as lease:
            _require(not lease.borrowed, "nonexecution_invocation_active")
            with _pass_publication_lock(path):
                yield
    except (LifecycleLeaseTimeout, LifecycleOwnershipError) as exc:
        raise NonexecutionHold("nonexecution_invocation_active") from exc
    except LanePassPublicationRefused as exc:
        raise NonexecutionHold(exc.reason) from exc


# CustodyDisposition actions that commit through ``reconcile('apply')`` and the
# classifications each may commit or acknowledge (API-04).
_ACTION_CLASSIFICATIONS = {
    "abandon_conservative_charge": frozenset({LEGACY_SUPERSEDED_ABANDONABLE}),
    "proven_nonexec_recovery": frozenset({"preview", "pre_model_refusal", _ADMITTED_CRASH}),
}


class _ApplyMismatch(ValueError):
    """A typed apply refusal: the request is not the committed/committable identity."""

    def __init__(self, status, reason):
        super().__init__(reason)
        self.status = status


def _require_exact_apply(
    raw, classification, attestation_sha256, *, action, expected_classification, expected_record, expected_attestation
):
    """Match every apply, including replay, to one exact authenticated identity.

    A stale record digest is ``stale``; any other disagreement (action,
    classification, operator attestation) is ``conflict``. Neither result
    acknowledges the request, and neither writes.
    """
    if action is not None and classification not in _ACTION_CLASSIFICATIONS.get(action, ()):
        raise _ApplyMismatch("conflict", "nonexecution_apply_action_conflict")
    if expected_classification is not None and expected_classification != classification:
        raise _ApplyMismatch("conflict", "nonexecution_apply_classification_conflict")
    if expected_record != _sha(raw):
        raise _ApplyMismatch("stale", "nonexecution_apply_stale_record")
    if expected_attestation != attestation_sha256:
        raise _ApplyMismatch("conflict", "nonexecution_apply_attestation_conflict")


def reconcile(
    repo,
    state_dir,
    pass_id,
    *,
    operation="inspect",
    expected_record_sha256=None,
    expected_attestation_sha256=None,
    action=None,
    expected_classification=None,
):
    """SDK inspect/apply consumes authority; it cannot create an attestation.

    ``apply`` (first commit and every replay) succeeds only for the exact
    authenticated identity: action, classification, record digest and
    operator attestation digest. Mismatches return typed ``stale`` or
    ``conflict`` results.
    """
    result = dict(ok=False, status="hold", pass_id=pass_id, outcome="nonexecution_hold")
    try:
        # "preview" is the CustodyDisposition spelling of the read-only inspect.
        _require(operation in ("inspect", "preview", "apply"), "nonexecution_invalid_operation")
        _require(action is None or action in _ACTION_CLASSIFICATIONS, "nonexecution_invalid_action")
        path = _pass_path(state_dir, pass_id)
        lock = _recovery_lock(state_dir, pass_id) if operation == "apply" else nullcontext()
        with lock:
            raw = regular_bytes(path)
            state = _json(raw)
            paths = _paths(repo, pass_id)
            recovered = _authenticated_recovery(repo, state_dir, pass_id, state, raw, paths)
            if recovered is None:
                constructor = _authenticated_constructor(repo, state_dir, pass_id, state, raw)
                if constructor is not None and not state.get("superseded_invocations"):
                    if operation == "apply" and expected_record_sha256 != _sha(raw):
                        raise _ApplyMismatch("stale", "nonexecution_apply_stale_record")
                    return {
                        **result,
                        "ok": True,
                        "status": "nonexecution",
                        "outcome": "nonexecution_classified",
                        "classification": "admission_refusal",
                        "record_sha256": _sha(raw),
                    }
                identity, classification = _attestation_subject(repo, state_dir, pass_id, state, raw, constructor)
            else:
                identity, classification = recovered
            result.update(
                record_sha256=_sha(raw), request_sha256=_sha(_encoded(identity)), classification=classification
            )
            attestation_path, custody_path = paths
            legacy = classification == LEGACY_SUPERSEDED_ABANDONABLE
            if legacy:
                token = legacy_hold_token(identity)
                result.update(hold_token=token.as_dict(), hold_token_sha256=token.sha256, charge=identity["charge"])
            if recovered is None:
                hold = _SUPERSEDED_UNKNOWN if state.get("superseded_invocations") else _ATTESTATION_REQUIRED
                if legacy:
                    # One operator signature: the CustodyDisposition attestation
                    # for abandon_conservative_charge bound to this exact record.
                    from .custody_disposition import attestation_path as disposition_attestation_path

                    _require(
                        os.path.lexists(disposition_attestation_path(repo, token, "abandon_conservative_charge")), hold
                    )
                    attestation = _legacy_attestation_bytes(repo, identity)
                else:
                    attestation_path = _attestation_path(attestation_path, raw, classification)
                    _require(os.path.lexists(attestation_path), hold)
                    attestation = _private_bytes(attestation_path)
                    _validate_attestation(attestation, identity, raw, classification)
                _require(regular_bytes(path) == raw, "nonexecution_record_changed")
                result["attestation_sha256"] = _sha(attestation)
                if operation in ("inspect", "preview"):
                    return {**result, "ok": True, "status": "ready", "outcome": "nonexecution_recovery_ready"}
                _require_exact_apply(
                    raw,
                    classification,
                    _sha(attestation),
                    action=action,
                    expected_classification=expected_classification,
                    expected_record=expected_record_sha256,
                    expected_attestation=expected_attestation_sha256,
                )
                _append(custody_path, _encoded(_recovery_record(raw, identity, classification, attestation)))
            else:
                # Replay: the committed receipt was authenticated above; its
                # attestation digest is the only one this apply may echo.
                committed = _json(_private_bytes(custody_path)).get("attestation_sha256")
                result["attestation_sha256"] = committed
                if operation == "apply":
                    _require_exact_apply(
                        raw,
                        classification,
                        committed,
                        action=action,
                        expected_classification=expected_classification,
                        expected_record=expected_record_sha256,
                        expected_attestation=expected_attestation_sha256,
                    )
            return {
                **result,
                "ok": True,
                "status": "reconciled",
                "outcome": "nonexecution_reconciled",
                "custody_path": str(custody_path),
            }
    except _ApplyMismatch as exc:
        return {**result, "status": exc.status, "outcome": f"nonexecution_apply_{exc.status}", "reason": str(exc)}
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        return {**result, "reason": str(exc)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["attest"])
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--pass-id", required=True)
    parser.add_argument("--record-sha256", required=True)
    parser.add_argument("--request-sha256", required=True)
    parser.add_argument("--classification", choices=["preview", "pre_model_refusal", _ADMITTED_CRASH], required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--evidence-sha256", required=True)
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    # Same operator authority as exact-round approvals. No SDK, stdin JSON or
    # worker-selected file can grant this authority. No new secret generation.
    if not sys.stdin.isatty():
        parser.error("operator recovery attestation requires a TTY on stdin")
    try:
        from workbay_handoff_mcp import RuntimeConfig

        config = RuntimeConfig.for_repo(args.repo)
        with _recovery_lock(config.state_dir, args.pass_id):
            pass_path = _pass_path(config.state_dir, args.pass_id)
            raw = regular_bytes(pass_path)
            state = _json(raw)
            paths = _paths(args.repo, args.pass_id)
            recovered = _authenticated_recovery(args.repo, config.state_dir, args.pass_id, state, raw, paths)
            if recovered is None:
                constructor = _authenticated_constructor(args.repo, config.state_dir, args.pass_id, state, raw)
                identity, classification = _attestation_subject(
                    args.repo, config.state_dir, args.pass_id, state, raw, constructor
                )
            else:
                identity, classification = recovered
            _require(
                (args.record_sha256, args.request_sha256, args.classification)
                == (_sha(raw), _sha(_encoded(identity)), classification),
                "nonexecution_expected_digest_mismatch",
            )
            evidence_path = args.evidence.absolute()
            _require(
                ".." not in evidence_path.parts
                and evidence_path.is_relative_to(authority(args.repo) / "nonexecution-evidence"),
                "nonexecution_evidence_not_in_operator_custody",
            )
            evidence = _private_bytes(evidence_path)
            _require(
                bool(evidence) and evidence != raw and _sha(evidence) == args.evidence_sha256 and args.reason.strip(),
                "nonexecution_evidence_digest_mismatch",
            )
            if classification == _ADMITTED_CRASH:
                attempts = list(identity.get("superseded_invocations", []))
                if state.get("status") == "admitted":
                    attempts.append(identity)
                tokens = ", ".join(attempt["invocation_token"] for attempt in attempts)
                print(
                    f"Verify the complete ordered invocation history and that each listed invocation stopped before "
                    f"dispatch, job creation or model execution ({tokens}).",
                    file=sys.stderr,
                )
            print("Confirm no source/model access for this exact record by entering its SHA-256.", file=sys.stderr)
            _require(sys.stdin.readline().strip() == args.record_sha256, "nonexecution_operator_confirmation_mismatch")
            _require(regular_bytes(pass_path) == raw, "nonexecution_record_changed")
            value = dict(
                schema="workbay/offload-nonexecution-attestation@1",
                identity=identity,
                classification=classification,
                record_sha256=_sha(raw),
                request_sha256=_sha(_encoded(identity)),
                evidence_locator=str(evidence_path),
                evidence_sha256=_sha(evidence),
                evidence_base64=base64.b64encode(evidence).decode(),
                operator_uid=os.getuid(),
                approved_by=pwd.getpwuid(os.getuid()).pw_name,
                reason=args.reason.strip(),
                created_at=datetime.now(timezone.utc).isoformat(),
            )
            path = _attestation_path(paths[0], raw, classification)
            if os.path.lexists(path):
                _validate_attestation(_private_bytes(path), identity, raw, classification)
            else:
                _append(path, _encoded(value))
        print(json.dumps(dict(status="attested", pass_id=args.pass_id)))
        return 0
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        print(json.dumps(dict(status="hold", reason=str(exc))))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
