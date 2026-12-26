"""CustodyDisposition: one exit from every absorbing custody hold.

Four live deadlocks shared one shape: a fail-closed hold whose only release was
evidence that can no longer exist (a harvest of a gate that never produced a
receipt, a request that was never recorded, a process that is gone, a registry
row nobody may delete). Each hold stayed correct and stayed forever.

This module is the single, typed state machine for leaving such a hold::

    held --(operator attests the exact HoldToken)--> attested
         --(apply: exact-SHA-256 CAS on the held bytes)--> disposed (terminal)

* :class:`HoldToken` names the hold (``hold_kind``), the subject branch, the
  exact SHA-256 of the bytes it fences (``target_sha256``), every blocking
  entity, and the dispositions that may release it. Its own SHA-256 is what an
  operator signs, so an attestation cannot be replayed against changed bytes.
* An attestation is written only by :func:`main` (``attest``) from a TTY, by
  the OS owner of the Git common dir, after the operator re-types the token
  SHA-256. SDK callers can read, never create, one ([SECD-04]).
* Every action is idempotent: a replay over the already-disposed state answers
  from the append-only custody it wrote, and never writes again ([CON-05]).
* No action weakens a check or mints judgment. The charge is always the
  conservative one, an unharvested gate settles as ``gate_abandoned_no_verdict``
  (never a merge approval), and a tampered token, attestation or target refuses
  ([SECD-05]).

The four actions:

(a) :func:`supersede_duplicate_lanes` -> ``lanes_api.consolidate_branch_lanes``
    (|Current(b)| == 1 for a branch with N >= 1 closed duplicate rows).
(b) :func:`abandon_conservative_charge` -> Issue #63 legacy request-less
    superseded invocations (``nonexecution_history.reconcile``) and Finding
    #32578 crashed ``admitted``/``running`` passes or abandoned passes that
    lack ``producer_question_count`` (exact-bytes CAS transition here).
(c) :func:`settle_unharvested_gate` -> ``review_cycle_reconciliation`` op
    ``gate_abandon_apply`` (Consumer Blocker #2).
(d) :func:`proven_nonexec_recovery` -> the existing cryptographic
    non-execution proof (``nonexecution_history.reconcile``).

Canon v0.31.1: [ARCH-13] Architecture hoisting (Just Enough Software
Architecture, ch. 2); [SECD-04] / [SECD-05] Complete mediation and fail-safe
defaults (Security Engineering, ch. 6); [RES-19] Idempotent recovery redo
(Operating Systems: Three Easy Pieces, ch. 42); [CON-05] Idempotent effects / [CON-11] Atomicity
violation (Operating Systems: Three Easy Pieces, ch. 32); [SERVE-03] One typed
operator seam (Building Microservices, ch. 4).
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import json
import os
import pwd
import re
import stat
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCHEMA_HOLD_TOKEN = "workbay/custody-hold-token@1"
SCHEMA_ATTESTATION = "workbay/custody-disposition-attestation@1"
SCHEMA_RECEIPT = "workbay/custody-disposition-receipt@1"

SUPERSEDE_DUPLICATE_LANES = "supersede_duplicate_lanes"
ABANDON_CONSERVATIVE_CHARGE = "abandon_conservative_charge"
SETTLE_UNHARVESTED_GATE = "settle_unharvested_gate"
PROVEN_NONEXEC_RECOVERY = "proven_nonexec_recovery"
ACTIONS = (SUPERSEDE_DUPLICATE_LANES, ABANDON_CONSERVATIVE_CHARGE, SETTLE_UNHARVESTED_GATE, PROVEN_NONEXEC_RECOVERY)

HOLD_DUPLICATE_LANES = "duplicate_branch_lanes"
HOLD_LEGACY_SUPERSEDED = "legacy_superseded_completion_config_null"
HOLD_CRASHED_PASS = "crashed_pass_unsettled"
HOLD_UNHARVESTED_GATE = "unharvested_gate"
HOLD_NONEXEC = "nonexecution_unproven"
HOLD_KINDS = {
    HOLD_DUPLICATE_LANES: (SUPERSEDE_DUPLICATE_LANES,),
    HOLD_LEGACY_SUPERSEDED: (ABANDON_CONSERVATIVE_CHARGE,),
    HOLD_CRASHED_PASS: (ABANDON_CONSERVATIVE_CHARGE,),
    HOLD_UNHARVESTED_GATE: (SETTLE_UNHARVESTED_GATE,),
    HOLD_NONEXEC: (PROVEN_NONEXEC_RECOVERY,),
}

# lane_escalation fires PRODUCER_ASKED_QUESTION_TWICE at two questions. A pass
# whose count is unknowable is charged at that trigger: escalation can only
# come sooner, never later (conservative; budgets never weaken).
CONSERVATIVE_PRODUCER_QUESTION_CHARGE = 2
# Unsettled producer statuses a dead invocation can leave behind: the
# sessionless "submitted" acceptance (Decision #49503) and the admitted or
# running pass (Finding #32578).
_CRASHED_STATUSES = frozenset({"submitted", "admitted", "running"})
# Terminal outcomes admitted to the conservative charge when their history is
# incomplete: what a preflight/refusal writer published without history facts
# (Finding #32535 SSHG-HD-03, agent_error #2525, the live 0.3.66 deadlock #5),
# the historical wave ``run_pass_error`` terminal (R2-13) and transport failures
# (Decision #56974: a pre-submit stage=intent failure can be lost). Membership
# answers "may this be settled by a charge"; whether a missing question count
# makes the pass doubtful is :func:`_terminal_question_count_unknown`.
_INCOMPLETE_TERMINAL_OUTCOMES = frozenset({"error", "dispatch_refused", "run_pass_error", "transport_failure"})
_SHA = re.compile(r"[0-9a-f]{64}")


class DispositionRefused(ValueError):
    """Typed fail-closed refusal; the hold stays exactly as it was."""


def _require(value: object, reason: str) -> None:
    if not value:
        raise DispositionRefused(reason)


def _encoded(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


@dataclass(frozen=True)
class HoldToken:
    """The exact, signable identity of one absorbing hold."""

    hold_kind: str
    subject_branch: str | None
    target_sha256: str
    blocking_entities: tuple[str, ...]
    allowed_dispositions: tuple[str, ...]

    def __post_init__(self) -> None:
        _require(self.hold_kind in HOLD_KINDS, "custody_hold_kind_unknown")
        _require(self.subject_branch is None or isinstance(self.subject_branch, str), "custody_hold_token_invalid")
        _require(
            isinstance(self.target_sha256, str) and _SHA.fullmatch(self.target_sha256), "custody_hold_target_invalid"
        )
        _require(
            isinstance(self.blocking_entities, tuple)
            and bool(self.blocking_entities)
            and all(isinstance(item, str) and item for item in self.blocking_entities),
            "custody_hold_token_invalid",
        )
        _require(
            isinstance(self.allowed_dispositions, tuple)
            and bool(self.allowed_dispositions)
            and set(self.allowed_dispositions) <= set(HOLD_KINDS[self.hold_kind]),
            "custody_hold_disposition_not_allowed",
        )

    def as_dict(self) -> dict[str, Any]:
        return dict(
            schema=SCHEMA_HOLD_TOKEN,
            hold_kind=self.hold_kind,
            subject_branch=self.subject_branch,
            target_sha256=self.target_sha256,
            blocking_entities=list(self.blocking_entities),
            allowed_dispositions=list(self.allowed_dispositions),
        )

    @property
    def sha256(self) -> str:
        return _sha(_encoded(self.as_dict()))

    @classmethod
    def from_dict(cls, value: object) -> HoldToken:
        _require(
            isinstance(value, dict)
            and value.get("schema") == SCHEMA_HOLD_TOKEN
            and set(value)
            == {"schema", "hold_kind", "subject_branch", "target_sha256", "blocking_entities", "allowed_dispositions"}
            and isinstance(value["blocking_entities"], list)
            and isinstance(value["allowed_dispositions"], list),
            "custody_hold_token_invalid",
        )
        return cls(
            hold_kind=value["hold_kind"],
            subject_branch=value["subject_branch"],
            target_sha256=value["target_sha256"],
            blocking_entities=tuple(value["blocking_entities"]),
            allowed_dispositions=tuple(value["allowed_dispositions"]),
        )


# --- Hold token constructors (one per absorbing hold kind) -----------------


def legacy_superseded_token(identity: dict) -> HoldToken:
    """Issue #63: a settled pass with request-less superseded predecessors."""
    charge = identity["charge"]
    return HoldToken(
        hold_kind=HOLD_LEGACY_SUPERSEDED,
        subject_branch=identity.get("branch"),
        target_sha256=identity["record_sha256"],
        blocking_entities=(
            f"pass:{identity['pass_id']}",
            f"identity:{_sha(_encoded(identity))}",
            *(f"invocation:{token}" for token in charge["charged_invocations"]),
        ),
        allowed_dispositions=(ABANDON_CONSERVATIVE_CHARGE,),
    )


def unharvested_gate_token(proof: dict) -> HoldToken:
    """Consumer Blocker #2: bound to the exact protected receipt and evidence."""
    return HoldToken(
        hold_kind=HOLD_UNHARVESTED_GATE,
        subject_branch=proof["charged_subject"],
        target_sha256=proof["receipt_sha256"],
        blocking_entities=(f"dispatch:{proof['dispatch_id']}", f"observation:{_sha(_encoded(proof))}"),
        allowed_dispositions=(SETTLE_UNHARVESTED_GATE,),
    )


def duplicate_lanes_token(
    *,
    branch: str,
    task_ref: str,
    canonical_lane_id: str,
    canonical_row_id: int,
    canonical_identity_seq: int | None,
    current_row_ids: list[int],
    superseded: dict[int, int | None],
    superseded_cycle_epochs: dict[int, int | None],
    task_revision: int,
    handoff_db: str,
) -> HoldToken:
    """Issue #62: the whole observed branch state the operator attests.

    Binds the handoff authority (resolved DB path), the normalized branch, the
    canonical row's immutable id and ``identity_seq``, the complete current-row
    set, every superseded row (id + ``identity_seq`` + observed ``cycle_epoch``)
    and the task revision, so a changed canonical row, an added current row, a
    reopened superseded row (R2-08: ``cycle_epoch`` moves even when
    ``identity_seq`` does not) or another repository's registry is a different
    token ([API-04], [SECD-03]).
    """
    _require(set(superseded_cycle_epochs) == set(superseded), "custody_disposition_invalid")
    fence = dict(
        handoff_db=handoff_db,
        branch=branch,
        task_ref=task_ref,
        canonical_lane_id=canonical_lane_id,
        canonical=[canonical_row_id, canonical_identity_seq],
        current_row_ids=sorted(current_row_ids),
        superseded=[[row_id, superseded[row_id], superseded_cycle_epochs[row_id]] for row_id in sorted(superseded)],
        task_revision=task_revision,
    )
    return HoldToken(
        hold_kind=HOLD_DUPLICATE_LANES,
        subject_branch=branch,
        target_sha256=_sha(_encoded(fence)),
        blocking_entities=(
            f"task:{task_ref}",
            f"lane:{canonical_lane_id}",
            f"canonical_row:{canonical_row_id}",
            *(f"row:{i}" for i in sorted(superseded)),
        ),
        allowed_dispositions=(SUPERSEDE_DUPLICATE_LANES,),
    )


def _pass_branch(state: dict) -> str | None:
    binding = state.get("lane_cycle_binding")
    if isinstance(binding, dict) and isinstance(binding.get("branch"), str):
        return binding["branch"]
    branch = state.get("branch")
    return branch if isinstance(branch, str) else None


def crashed_pass_token(pass_id: str, state: dict, raw: bytes) -> HoldToken:
    """Finding #32578: a crashed pass bound to its exact record bytes."""
    return HoldToken(
        hold_kind=HOLD_CRASHED_PASS,
        subject_branch=_pass_branch(state),
        target_sha256=_sha(raw),
        blocking_entities=(f"pass:{pass_id}", f"task:{state.get('task_ref')}", f"lane:{state.get('lane_id')}"),
        allowed_dispositions=(ABANDON_CONSERVATIVE_CHARGE,),
    )


# --- Operator attestation custody ------------------------------------------


def _authority(repo: Path) -> Path:
    from .review_cycle_dispatch import authority

    return authority(Path(repo))


def _custody_root(repo: Path) -> Path:
    return _authority(repo) / "custody-disposition"


def attestation_path(repo: Path, token: HoldToken, action: str) -> Path:
    _require(action in ACTIONS, "custody_disposition_action_unknown")
    return _custody_root(repo) / "attestations" / f"{action}-{token.sha256}.json"


def receipt_path(repo: Path, token: HoldToken, action: str) -> Path:
    _require(action in ACTIONS, "custody_disposition_action_unknown")
    return _custody_root(repo) / "receipts" / f"{action}-{token.sha256}.json"


_STAGING_PREFIX = ".custody-"


def _pass_record_limit() -> int:
    """The strict pass-record bound, read at call time from the shared reader."""
    from . import invocation_disposition

    return int(invocation_disposition._LIMIT)


def _custody_limit() -> int:
    """Covers every custody record built from an admitted pass record.

    A receipt retains the original record base64-encoded (4/3 of it) next to a
    hold token whose branch, task and lane strings are copied from that record
    (at most one more record's worth each). Anything admitted at the pass
    bound therefore stays readable at this bound ([RES-19]). It is the one
    receipt bound shared with the non-execution history publisher and readers.
    """
    from .nonexecution_history import receipt_limit

    return receipt_limit()


def _reconcile_staging_links(path: Path, *, prefix: str = _STAGING_PREFIX) -> None:
    """Drop a staging name left on the committed inode by an interrupted ``_append``.

    ``_append`` links its fully-synced staging file to the final name and then
    unlinks the staging name; a crash between the two leaves two names for one
    inode, which the strict reader refuses. Only a ``prefix`` staging name in the
    same owner-only directory that is the *same inode* is removed, so the
    committed bytes are untouched; any other extra link stays and the strict
    reader keeps refusing ([RES-19], fail-closed).
    """
    try:
        info = os.lstat(path)
        parent = os.lstat(path.parent)
    except FileNotFoundError:
        return
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink <= 1
        or info.st_uid != os.getuid()
        or not stat.S_ISDIR(parent.st_mode)
        or parent.st_uid != os.getuid()
        or parent.st_mode & 0o077
    ):
        return
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        removed = False
        for name in os.listdir(fd):
            if not name.startswith(prefix):
                continue
            try:
                other = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if (
                    stat.S_ISREG(other.st_mode)
                    and other.st_uid == os.getuid()
                    and (other.st_dev, other.st_ino) == (info.st_dev, info.st_ino)
                ):
                    os.unlink(name, dir_fd=fd)
                    removed = True
            except FileNotFoundError:
                continue
        if removed:
            os.fsync(fd)
    finally:
        os.close(fd)


def _private_bytes(path: Path, *, limit: int | None = None) -> bytes:
    """Owner-only regular file under an owner-only directory; links refused."""
    from .invocation_disposition import DispositionHold, regular_bytes

    try:
        _reconcile_staging_links(path)
        raw = regular_bytes(path, limit=_custody_limit() if limit is None else limit)
        for entry in (path, path.parent):
            info = os.lstat(entry)
            _require(
                not stat.S_ISLNK(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077,
                "custody_disposition_custody_invalid",
            )
    except (OSError, DispositionHold) as exc:
        raise DispositionRefused("custody_disposition_custody_invalid") from exc
    return raw


def _append(path: Path, raw: bytes) -> None:
    """Publish complete bytes once; an existing identity must be byte-equal.

    Crash-recoverable create-once: the staging name is unlinked before the
    directory sync, and a staging name left on the committed inode by an
    interrupted publisher is reconciled by :func:`_private_bytes` on the next
    read or retry. Bytes the strict reader would refuse are never published.
    """
    from .invocation_disposition import ensure_state_directory

    _require(len(raw) <= _custody_limit(), "custody_disposition_record_too_large")
    ensure_state_directory(path.parent)
    os.chmod(path.parent, 0o700)
    if os.path.lexists(path):
        _require(_private_bytes(path) == raw, "custody_disposition_identity_conflict")
        return
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=_STAGING_PREFIX, delete=False) as stream:
        temporary = Path(stream.name)
    try:
        os.chmod(temporary, 0o600)
        with open(temporary, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            temporary.unlink(missing_ok=True)
            _require(_private_bytes(path) == raw, "custody_disposition_identity_conflict")
        temporary.unlink(missing_ok=True)
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)


def _validate_attestation(raw: bytes, token: HoldToken, action: str) -> dict:
    from .invocation_disposition import DispositionHold, _json

    try:
        value = _json(raw)
    except DispositionHold as exc:
        raise DispositionRefused("custody_disposition_attestation_mismatch") from exc
    _require(
        value.get("schema") == SCHEMA_ATTESTATION
        and value.get("action") == action
        and action in token.allowed_dispositions
        and _encoded(value.get("hold_token")) == _encoded(token.as_dict())
        and value.get("hold_token_sha256") == token.sha256
        and type(value.get("operator_uid")) is int
        and value["operator_uid"] == os.getuid()
        and value.get("approved_by") == pwd.getpwuid(os.getuid()).pw_name
        and isinstance(value.get("reason"), str)
        and bool(value["reason"].strip())
        and isinstance(value.get("created_at"), str),
        "custody_disposition_attestation_mismatch",
    )
    return value


def operator_attestation_bytes(
    repo: Path, token: HoldToken, action: str, *, expected_sha256: str | None = None
) -> bytes:
    """Exact attestation bytes for ``token``/``action``; refuses any mismatch."""
    path = attestation_path(repo, token, action)
    _require(os.path.lexists(path), "custody_disposition_attestation_required")
    raw = _private_bytes(path)
    _validate_attestation(raw, token, action)
    if expected_sha256 is not None:
        _require(_sha(raw) == expected_sha256, "custody_disposition_attestation_digest_mismatch")
    return raw


def verify_operator_attestation(repo: Path, token: HoldToken, action: str, expected_sha256: str) -> dict:
    """Apply-time check: the attestation exists, matches and is the one previewed."""
    _require(isinstance(expected_sha256, str) and _SHA.fullmatch(expected_sha256), "custody_disposition_invalid")
    raw = operator_attestation_bytes(repo, token, action, expected_sha256=expected_sha256)
    return _validate_attestation(raw, token, action)


def attestation_status(repo: Path, token: HoldToken, action: str) -> dict:
    """Read-only state of the machine for one token: ``held`` or ``attested``."""
    try:
        raw = operator_attestation_bytes(repo, token, action)
    except DispositionRefused as exc:
        return dict(state="held", reason=str(exc))
    return dict(state="attested", operator_attestation_sha256=_sha(raw))


def _write_receipt(repo: Path, token: HoldToken, action: str, attestation_sha256: str, **facts: Any) -> Path:
    path = receipt_path(repo, token, action)
    record = dict(
        schema=SCHEMA_RECEIPT,
        action=action,
        hold_token=token.as_dict(),
        hold_token_sha256=token.sha256,
        operator_attestation_sha256=attestation_sha256,
        merge_approval=False,
        **facts,
    )
    _append(path, _encoded(record))
    return path


def _refusal(action: str, reason: str, **extra: Any) -> dict:
    return dict(ok=False, status="hold", action=action, reason=reason, **extra)


# --- (a) supersede_duplicate_lanes -----------------------------------------


def _handoff_authority(repo: Path) -> str:
    """The handoff registry ``repo`` resolves to; the active runtime must be it.

    Lane rows are read and written through the handoff runtime ContextVar,
    while attestations and receipts live under ``repo``. Refusing a runtime
    configured for another repository keeps both halves on one authority
    before any registry access ([SECD-03]).
    """
    from workbay_handoff_mcp import RuntimeConfig
    from workbay_handoff_mcp.lanes_custody import handoff_authority
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError

    expected = os.path.realpath(RuntimeConfig.for_repo(Path(repo)).db_path)
    try:
        active = handoff_authority()
    except RuntimeNotConfiguredError as exc:
        raise DispositionRefused("custody_disposition_authority_mismatch") from exc
    _require(active == expected, "custody_disposition_authority_mismatch")
    return expected


def _normalized_branch(branch: object) -> str:
    from workbay_handoff_mcp.lanes_recording import _normalize_branch_lookup_name

    short_name = _normalize_branch_lookup_name(branch)
    _require(short_name is not None, "custody_disposition_invalid")
    return short_name


def preview_duplicate_lanes(repo: Path, branch: str, *, task_ref: str, canonical_lane_id: str) -> dict:
    """Read-only: the exact consolidation fence for a branch that is ambiguous."""
    from workbay_handoff_mcp.lanes_api import branch_lane_consolidation_preview

    action = SUPERSEDE_DUPLICATE_LANES
    try:
        authority = _handoff_authority(repo)
    except DispositionRefused as exc:
        return _refusal(action, str(exc))
    preview = branch_lane_consolidation_preview(
        branch=branch, task_ref=task_ref, canonical_lane_id=canonical_lane_id, expected_db_path=authority
    )
    if not preview.get("ok"):
        return _refusal(action, (preview.get("data") or {}).get("error_kind", "preview_refused"))
    data = preview["data"]
    if not data["superseded"]:
        return dict(ok=True, status="clear", action=action, branch=data["branch"])
    seqs = {item["row_id"]: item["identity_seq"] for item in data["superseded"]}
    epochs = {item["row_id"]: item["cycle_epoch"] for item in data["superseded"]}
    canonical = data["canonical"]
    token = duplicate_lanes_token(
        branch=data["branch"],
        task_ref=task_ref,
        canonical_lane_id=canonical_lane_id,
        canonical_row_id=canonical["row_id"],
        canonical_identity_seq=canonical["identity_seq"],
        current_row_ids=data["current_row_ids"],
        superseded=seqs,
        superseded_cycle_epochs=epochs,
        task_revision=data["task_revision"],
        handoff_db=authority,
    )
    return dict(
        ok=True,
        status="preview",
        action=action,
        branch=data["branch"],
        canonical_row_id=canonical["row_id"],
        canonical_identity_seq=canonical["identity_seq"],
        current_row_ids=data["current_row_ids"],
        superseded_row_ids=sorted(seqs),
        expected_identity_seqs=[seqs[row_id] for row_id in sorted(seqs)],
        expected_cycle_epochs=[epochs[row_id] for row_id in sorted(seqs)],
        expected_task_revision=data["task_revision"],
        hold_token=token.as_dict(),
        hold_token_sha256=token.sha256,
        **attestation_status(Path(repo), token, action),
    )


def supersede_duplicate_lanes(
    repo: Path,
    *,
    branch: str,
    task_ref: str,
    canonical_lane_id: str,
    canonical_row_id: int,
    canonical_identity_seq: int | None,
    current_row_ids: list[int],
    superseded_row_ids: list[int],
    expected_identity_seqs: list[int | None],
    expected_cycle_epochs: list[int | None],
    expected_task_revision: int,
    operator_attestation_sha256: str,
    reason: str,
    actor: str | None = None,
) -> dict:
    """(a) Supersede N >= 1 closed duplicate rows so |Current(branch)| == 1.

    The handoff transaction compares every attested fact (authority, branch,
    canonical row identity, complete current-row set, superseded identities,
    task revision) and commits the disposition's immutable receipt facts with
    the supersession. The receipt is then published from those committed
    facts, so a crash between the two, or a replay after unrelated task or
    lane changes, reproduces the same receipt bytes ([DATA-14], [RES-19]).
    """
    from workbay_handoff_mcp.lanes_api import consolidate_branch_lanes

    action = SUPERSEDE_DUPLICATE_LANES
    try:
        _require(
            isinstance(superseded_row_ids, list)
            and isinstance(expected_identity_seqs, list)
            and isinstance(expected_cycle_epochs, list)
            and isinstance(current_row_ids, list)
            and len(superseded_row_ids) == len(expected_identity_seqs) == len(expected_cycle_epochs)
            and all(epoch is None or type(epoch) is int for epoch in expected_cycle_epochs)
            and all(type(item) is int for item in (*superseded_row_ids, *current_row_ids, canonical_row_id))
            and len(set(superseded_row_ids)) == len(superseded_row_ids)
            and len(set(current_row_ids)) == len(current_row_ids)
            and (canonical_identity_seq is None or type(canonical_identity_seq) is int),
            "custody_disposition_invalid",
        )
        short_name = _normalized_branch(branch)
        authority = _handoff_authority(repo)
        token = duplicate_lanes_token(
            branch=short_name,
            task_ref=task_ref,
            canonical_lane_id=canonical_lane_id,
            canonical_row_id=canonical_row_id,
            canonical_identity_seq=canonical_identity_seq,
            current_row_ids=current_row_ids,
            superseded=dict(zip(superseded_row_ids, expected_identity_seqs, strict=True)),
            superseded_cycle_epochs=dict(zip(superseded_row_ids, expected_cycle_epochs, strict=True)),
            task_revision=expected_task_revision,
            handoff_db=authority,
        )
        verify_operator_attestation(repo, token, action, operator_attestation_sha256)
    except DispositionRefused as exc:
        return _refusal(action, str(exc))
    result = consolidate_branch_lanes(
        task_ref=task_ref,
        canonical_lane_id=canonical_lane_id,
        superseded_row_ids=superseded_row_ids,
        expected_identity_seqs=expected_identity_seqs,
        expected_cycle_epochs=expected_cycle_epochs,
        expected_task_revision=expected_task_revision,
        reason=reason,
        actor=actor,
        expected_branch=short_name,
        expected_canonical_row_id=canonical_row_id,
        expected_canonical_identity_seq=canonical_identity_seq,
        expected_current_row_ids=current_row_ids,
        expected_db_path=authority,
        disposition_id=token.sha256,
    )
    data = result.get("data") or {}
    if not result.get("ok"):
        return _refusal(action, data.get("error_kind", "lane_consolidation_refused"), detail=data.get("error"))
    facts = data.get("disposition")
    if not isinstance(facts, dict) or facts.get("disposition_id") != token.sha256:
        return _refusal(action, "custody_disposition_receipt_mismatch")
    try:
        path = _write_receipt(repo, token, action, operator_attestation_sha256, consolidation=facts)
    except DispositionRefused as exc:
        return _refusal(action, str(exc))
    return dict(
        ok=True,
        status="already_disposed" if data.get("replayed") else "disposed",
        action=action,
        current_row_ids=facts["current_row_ids"],
        receipt_path=str(path),
        hold_token_sha256=token.sha256,
    )


# --- (b) abandon_conservative_charge ---------------------------------------

# A recovered pass may have run a review round before it crashed. History
# charges it at least one round, never zero; a larger known charge is kept
# (conservative; budgets never weaken, [SECD-05]).
CONSERVATIVE_ROUND_CHARGE = 1
# Remote-job ledger stages after which no collector can still harvest a result.
_JOB_SETTLED_STAGES = frozenset({"completed", "dead_letter"})


def _state_dir(repo: Path) -> Path:
    from workbay_handoff_mcp import RuntimeConfig

    return Path(RuntimeConfig.for_repo(Path(repo)).state_dir)


def _valid_pass_locator(pass_id: object) -> bool:
    """The strict native locator, checked before any path or lease exists."""
    from .invocation_disposition import _ID

    return isinstance(pass_id, str) and bool(_ID.fullmatch(pass_id))


def _count(value: object) -> int:
    """A known non-negative count as the history fold parses it; otherwise 0."""
    from .offload_pass import _receipt_count_known

    return int(value) if _receipt_count_known(value) else 0  # type: ignore[arg-type]


def _question_count_unknown(state: dict) -> bool:
    result = state.get("result")
    if not isinstance(result, dict):
        return False
    count = result.get("producer_question_count")
    return isinstance(count, bool) or not isinstance(count, int) or count < 0


def _terminal_error_or_refusal(state: dict) -> bool:
    result = state.get("result")
    outcome = result.get("outcome") if isinstance(result, dict) else None
    return state.get("status") == "done" and isinstance(outcome, str) and outcome in _INCOMPLETE_TERMINAL_OUTCOMES


def _history_verifies_interrupted_turn(state: dict) -> bool:
    """A transport failure whose interrupted turn the history fold re-verifies.

    The pass claims authenticated ``terminal_evidence`` and its pass-local
    history is marked incomplete, so the fold counts it complete only when
    ``offload_pass._authenticated_interrupted_turn_count`` re-authenticates the
    evidence; a forged or broken claim stays doubtful there and is still
    admitted to the conservative charge by :func:`_incomplete_terminal`.
    """
    result = state["result"]
    evidence = result.get("terminal_evidence")
    receipt = result.get("dispatch_receipt")
    local = receipt.get("pass_history") if isinstance(receipt, dict) else None
    return (
        result.get("outcome") == "transport_failure"
        and isinstance(evidence, dict)
        and evidence.get("status") == "authenticated"
        and isinstance(local, dict)
        and local.get("counts_complete") is False
    )


def _terminal_question_count_unknown(state: dict) -> bool:
    """Question doubt that the terminal custody or legacy guidance path can settle."""
    if _terminal_error_or_refusal(state):
        return _question_count_unknown(state) and not _history_verifies_interrupted_turn(state)
    return (
        state.get("status") == "abandoned"
        and _question_count_unknown(state)
        and state["result"].get("question_count_escalation_emitted") is not True
    )


def _incomplete_terminal(repo: Path, state_dir: Path, pass_id: str, state: dict, *, replay: bool) -> bool:
    """A terminal error/refusal with history that needs a conservative charge."""
    from .offload_pass import (
        _RECEIPT_COUNT_KEYS,
        _legacy_terminal_receipt_incomplete,
        _pass_history_facts,
        _receipt_count_known,
    )

    if not _terminal_error_or_refusal(state):
        return False
    result = state["result"]
    receipt = result.get("dispatch_receipt")
    if (
        not isinstance(receipt, dict)
        or not isinstance(result.get("tokens"), dict)
        or result.get("history_complete") is False
        or _question_count_unknown(state)
    ):
        return True
    if "pass_history" in receipt:
        facts = _pass_history_facts(receipt["pass_history"])
        return facts is None or not facts[2]
    if _legacy_cumulative(receipt):
        # A retained, attested disposition remains binding if fresh evidence
        # later resolves the original attribution gap.
        return replay or _legacy_terminal_receipt_incomplete(repo, state_dir, pass_id, state)
    return any(key in receipt and not _receipt_count_known(receipt[key]) for key in _RECEIPT_COUNT_KEYS)


def _crashed_candidate(repo: Path, state_dir: Path, pass_id: str, state: dict, *, replay: bool = False) -> bool:
    from .offload_pass import _has_custody_disposition_marker

    if _has_custody_disposition_marker(state) or not all(
        isinstance(state.get(key), str) and state[key] for key in ("task_ref", "lane_id")
    ):
        return False
    status = state.get("status")
    return (
        status in _CRASHED_STATUSES
        or (status == "abandoned" and _terminal_question_count_unknown(state))
        or _incomplete_terminal(repo, state_dir, pass_id, state, replay=replay)
    )


def _read_pass(state_dir: Path, pass_id: str) -> tuple[bytes, dict]:
    from .invocation_disposition import DispositionHold, _json, _pass_path, regular_bytes

    try:
        raw = regular_bytes(_pass_path(state_dir, pass_id), limit=_pass_record_limit())
        return raw, _json(raw)
    except (OSError, DispositionHold) as exc:
        raise DispositionRefused("custody_disposition_pass_unreadable") from exc


def _job_id(state: dict) -> str | None:
    job_id = state.get("job_id")
    if job_id is None:
        return None
    from .lane_lifecycle_contracts import JOB_ID_RE

    _require(isinstance(job_id, str) and JOB_ID_RE.fullmatch(job_id), "custody_disposition_job_invalid")
    return job_id


def _require_job_settled(state_dir: Path, state: dict) -> None:
    """A detached collector owns a job that is live or still harvestable.

    The collector keeps the pass ``running`` while its job runs and while the
    retained result awaits collection. Only a ledger stage no collector can
    advance (``completed``/``dead_letter``), or no job at all, is crashed.
    """
    from .remote_job_ledger import RemoteJobLedger, RemoteJobLedgerError

    job_id = _job_id(state)
    record = None
    if job_id is not None:
        try:
            record = RemoteJobLedger(Path(state_dir) / "remote-jobs").read_job(job_id)
        except RemoteJobLedgerError as exc:
            _require(exc.reason == "job_not_found", "custody_disposition_job_unreadable")
        except (OSError, ValueError) as exc:
            raise DispositionRefused("custody_disposition_job_unreadable") from exc
    if record is None:
        # No collector can complete an unknown job, but retained artifacts can
        # still be harvested from the pass's collection custody.
        _require(state.get("detached_collection") is None, "custody_disposition_harvest_available")
        return
    _require(record.get("stage") in _JOB_SETTLED_STAGES, "custody_disposition_job_active")


@contextlib.contextmanager
def _producer_fences(state_dir: Path, state: dict):
    """Hold the detached collector's per-job completion lock through publication.

    The collector completes and reharvests a job only under this lock, so the
    job cannot advance between the settled check and the CAS publication.
    Busy means a collector owns the pass now: refuse, never wait.
    """
    job_id = _job_id(state)
    with contextlib.ExitStack() as stack:
        if job_id is not None:
            from .remote_job_reconcile import RemoteJobReconcileError, _completion_lock_path, _locked

            try:
                stack.enter_context(_locked(_completion_lock_path(Path(state_dir), job_id), timeout_seconds=0.0))
            except RemoteJobReconcileError as exc:
                raise DispositionRefused("custody_disposition_collection_active") from exc
        _require_job_settled(state_dir, state)
        yield


def _require_no_pending_harvest(state_dir: Path, pass_id: str, state: dict) -> None:
    from .offload_queue_intent import claimable

    # A durable queue intent is still claimable by a worker: not crashed.
    _require(not claimable(state), "custody_disposition_queue_claimable")
    review = Path(state_dir) / f"review-receipt-{pass_id}.json"
    _require(not os.path.lexists(review), "custody_disposition_harvest_available")


def _crashed_observation(repo: Path, state_dir: Path, pass_id: str) -> tuple[bytes, dict, HoldToken]:
    raw, state = _read_pass(state_dir, pass_id)
    _require(_crashed_candidate(repo, state_dir, pass_id, state), "custody_disposition_not_applicable")
    _require_no_pending_harvest(state_dir, pass_id, state)
    _require_job_settled(state_dir, state)
    return raw, state, crashed_pass_token(pass_id, state, raw)


def _abandoned_result(state: dict) -> tuple[Any, dict]:
    from .offload_pass import _build_abandoned_pass_result

    if state.get("status") == "abandoned":
        return state.get("terminal_at"), dict(state["result"])
    abandoned_at, result = _build_abandoned_pass_result(state)
    if state.get("status") == "done" and state.get("terminal_at") is not None:
        # A terminal record keeps its place in completion order.
        return state["terminal_at"], result
    return abandoned_at, result


def _legacy_cumulative(receipt: object) -> bool:
    """A legacy cumulative receipt: ``routing_history`` without ``pass_history``.

    ``outcome_dispatch_receipt`` has always emitted ``routing_history``; before
    ``pass_history`` existed its ``rounds``/``turns``/``high_finding_count``
    were the session totals. Only a receipt *without* ``routing_history`` (the
    sparse abandoned-progress schema) is pass-local (R2-12).
    """
    return isinstance(receipt, dict) and "routing_history" in receipt and "pass_history" not in receipt


def _receipt_rounds(receipt: object, prior: dict | None = None) -> int:
    """The rounds this pass itself ran, as the history fold reads them.

    A cumulative receipt (``pass_history`` present) carries the session total
    in ``rounds`` and this pass's own rounds in ``pass_history.rounds``; the
    fold sums the pass-local value, so only that one may charge the pass
    (T2-10: charging the cumulative total re-adds earlier passes). A sparse
    receipt's ``rounds`` is already pass-local. A legacy cumulative receipt's
    own contribution is its total less the rounds already folded for passes
    that completed before it started (``prior``, R2-12); unknown priors
    subtract nothing (conservative).
    """
    if not isinstance(receipt, dict):
        return 0
    local = receipt.get("pass_history")
    if isinstance(local, dict):
        return _count(local.get("rounds"))
    if _legacy_cumulative(receipt):
        return max(_count(receipt.get("rounds")) - (prior or {}).get("rounds", 0), 0)
    return _count(receipt.get("rounds"))


_PRIOR_FOLD_KEYS = (("rounds", "rounds"), ("turns", "turns"), ("high_finding_count", "high_findings"))


def _prior_folded_counts(repo: Path, state_dir: Path, pass_id: str, state: dict) -> dict:
    """Counts the history fold already attributes to passes completed before ``state`` started.

    Read-only, through the fold the next dispatch uses. Any missing identity
    or read failure yields zeros: subtracting nothing keeps the charge
    conservative (budgets never weaken).
    """
    import sqlite3

    from .offload_pass import (
        _fold_terminal_receipt_records,
        _history_timestamp,
        _matching_terminal_passes,
        _MatchingTerminalPasses,
    )

    zeros = dict.fromkeys((key for key, _ in _PRIOR_FOLD_KEYS), 0)
    task_ref, lane_id, session = state.get("task_ref"), state.get("lane_id"), state.get("session")
    started = _history_timestamp(state.get("started_at"))
    if started is None or not all(isinstance(value, str) and value for value in (task_ref, lane_id, session)):
        return zeros
    try:
        records = _matching_terminal_passes(
            Path(state_dir),
            task_ref=task_ref,
            lane_id=lane_id,
            session=session,
            current_pass_id=pass_id,
            orchestrator_root=Path(repo),
        )
        earlier = _MatchingTerminalPasses(
            [record for record in records if record[1] != pass_id and record[0] < started],
            complete=records.complete,
            orchestrator_root=records.orchestrator_root,
        )
        folded = _fold_terminal_receipt_records(
            earlier, task_ref=task_ref, lane_id=lane_id, session=session, excluded_pass_ids=set(), state_dir=state_dir
        )
        return {key: max(0, int(folded[source])) for key, source in _PRIOR_FOLD_KEYS}
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, sqlite3.Error):
        return zeros


def _receipt_cumulative_rounds(receipt: object) -> int:
    """The cumulative session rounds a receipt reports, kept only as evidence."""
    return _count(receipt.get("rounds")) if isinstance(receipt, dict) else 0


def _conservative_charge(repo: Path, state_dir: Path, pass_id: str, state: dict) -> dict:
    """The effective terminal charge of one original record: only ever raised."""
    _terminal_at, built = _abandoned_result(state)
    stored = state.get("result") if isinstance(state.get("result"), dict) else {}
    legacy = any(_legacy_cumulative(result.get("dispatch_receipt")) for result in (built, stored))
    prior = _prior_folded_counts(repo, state_dir, pass_id, state) if legacy else None
    return _charge_from(state, prior)


def _charge_from(state: dict, prior: dict | None) -> dict:
    """The charge for ``state`` given the earlier folded counts a legacy receipt includes."""
    _terminal_at, result = _abandoned_result(state)
    folded = prior
    prior_result = state.get("result") if isinstance(state.get("result"), dict) else {}
    progress = state.get("progress") if isinstance(state.get("progress"), dict) else {}
    questions = max(
        _count(result.get("producer_question_count")),
        _count(prior_result.get("producer_question_count")),
        _count(progress.get("producer_question_count")),
    )
    receipts = (result.get("dispatch_receipt"), prior_result.get("dispatch_receipt"))
    rounds = max(_receipt_rounds(receipt, folded) for receipt in receipts)
    charge = dict(
        policy="conservative",
        execution="UNKNOWN",
        producer_question_count=max(questions, CONSERVATIVE_PRODUCER_QUESTION_CHARGE),
        # Pass-local, floored only for this pass; never the cumulative total.
        rounds=max(rounds, CONSERVATIVE_ROUND_CHARGE),
        cumulative_receipt_rounds=max(_receipt_cumulative_rounds(receipt) for receipt in receipts),
    )
    if folded is not None:
        charge["prior_folded"] = dict(folded)
    return charge


def _charge_matches(repo: Path, state_dir: Path, pass_id: str, state: dict, recorded: object) -> bool:
    """A retained charge is exactly the one derived from ``state``.

    A legacy cumulative charge is re-derived from its recorded earlier counts,
    which may never exceed what the fold reads now (earlier passes are only
    ever charged up, so an inflated prior that would shrink the local charge
    is refused, [SECD-03]).
    """
    fresh = _conservative_charge(repo, state_dir, pass_id, state)
    if "prior_folded" not in fresh:
        return _encoded(recorded) == _encoded(fresh)
    prior = recorded.get("prior_folded") if isinstance(recorded, dict) else None
    return (
        isinstance(prior, dict)
        and set(prior) == set(fresh["prior_folded"])
        and all(type(value) is int and 0 <= value <= fresh["prior_folded"][key] for key, value in prior.items())
        and _encoded(recorded) == _encoded(_charge_from(state, prior))
    )


def _disposition_marker(state: dict, *, raw: bytes, token: HoldToken, attestation_sha256: str, charge: dict) -> dict:
    return dict(
        action=ABANDON_CONSERVATIVE_CHARGE,
        hold_token_sha256=token.sha256,
        operator_attestation_sha256=attestation_sha256,
        record_sha256=_sha(raw),
        prior_status=state.get("status"),
        charge=charge,
    )


def _crashed_marker_fields_valid(marker: dict) -> bool:
    """Check the fields a newly published marker must carry for receipt authentication."""
    digests = ("hold_token_sha256", "operator_attestation_sha256", "record_sha256")
    if set(marker) != {"action", "prior_status", "charge", *digests} or not all(
        isinstance(marker[key], str) and _SHA.fullmatch(marker[key]) for key in digests
    ):
        return False
    prior_status = marker["prior_status"]
    if not isinstance(prior_status, str) or prior_status not in _CRASHED_STATUSES | {"abandoned", "done"}:
        return False

    # The publication fence has already checked the charge's question and round floors.
    charge = marker["charge"]
    cumulative_rounds = charge.get("cumulative_receipt_rounds")
    if (
        set(charge) - {"prior_folded"}
        != {"policy", "execution", "producer_question_count", "rounds", "cumulative_receipt_rounds"}
        or charge["policy"] != "conservative"
        or charge["execution"] != "UNKNOWN"
        or type(cumulative_rounds) is not int
        or cumulative_rounds < 0
    ):
        return False
    prior = charge.get("prior_folded")
    return "prior_folded" not in charge or (
        isinstance(prior, dict)
        and set(prior) == {key for key, _ in _PRIOR_FOLD_KEYS}
        and all(type(value) is int and value >= 0 for value in prior.values())
    )


def _conservative_pass_history(value: object, rounds: int) -> dict:
    """Retain known local counts and reconcile them with usable route segments."""
    from .offload_pass import _RECEIPT_COUNT_KEYS, _route_turn_count

    local = value if isinstance(value, dict) else {}
    routes = local.get("routing_history")
    routing_history = []
    if isinstance(routes, list):
        routing_history = [
            route for route in routes if isinstance(route, dict) and _route_turn_count([route]) is not None
        ]
    route_turns = _route_turn_count(routing_history) or 0
    counts = {key: _count(local.get(key)) for key in _RECEIPT_COUNT_KEYS}
    counts["turns"] = max(counts["turns"], route_turns)
    counts["rounds"] = max(counts["rounds"], rounds)
    if routing_history and counts["turns"] > route_turns:
        # Keep both observations. The excess turns have no route attribution.
        routing_history.append({"turns": counts["turns"] - route_turns})
    return {**local, **counts, "routing_history": routing_history, "counts_complete": True}


def _conservative_dispatch_receipt(receipt_value: object, charge: dict) -> dict:
    """Normalize the receipt for both an abandoned record and an immutable recovery."""
    from .offload_pass import _RECEIPT_COUNT_KEYS

    # Without a receipt the history fold cannot count the pass; give it one
    # that charges the round and keeps its token accounting unknown.
    receipt = dict(receipt_value) if isinstance(receipt_value, dict) else {}
    receipt["tokens_complete"] = False
    # The history fold reads the pass-local round in ``pass_history``
    # (cumulative receipts) or in ``rounds`` (sparse receipts). The charge is
    # pass-local, so the cumulative ``rounds`` of a cumulative receipt only
    # ever rises to cover it; a cumulative total is never written into
    # ``pass_history``. A legacy cumulative receipt (R2-12) gains the derived
    # pass-local ``pass_history`` (its totals less the earlier folded counts),
    # so the fold sums this pass's own contribution exactly once.
    folded = charge.get("prior_folded")
    if _legacy_cumulative(receipt) and isinstance(folded, dict):
        receipt["pass_history"] = dict(
            turns=max(_count(receipt.get("turns")) - folded["turns"], 0),
            rounds=charge["rounds"],
            high_finding_count=max(_count(receipt.get("high_finding_count")) - folded["high_finding_count"], 0),
            routing_history=[],
        )
    receipt["rounds"] = max(_count(receipt.get("rounds")), charge["rounds"])
    if "pass_history" in receipt:
        receipt["pass_history"] = _conservative_pass_history(receipt["pass_history"], charge["rounds"])
    elif "routing_history" not in receipt:
        for key in _RECEIPT_COUNT_KEYS:
            if key in receipt:
                receipt[key] = _count(receipt[key])
    return receipt


def _conservative_abandoned_record(
    state: dict, *, raw: bytes, token: HoldToken, attestation_sha256: str, charge: dict
) -> dict:
    terminal_at, result = _abandoned_result(state)
    receipt = _conservative_dispatch_receipt(result.get("dispatch_receipt"), charge)
    if not isinstance(result.get("tokens"), dict):
        result["tokens"] = {}
    if result.get("history_complete") is False:
        # This flag described the unresolved history. The receipt retains the
        # original bytes, and the next history fold checks the whole lineage.
        result.pop("history_complete")
    result.update(
        outcome="abandoned",
        producer_question_count=max(_count(result.get("producer_question_count")), charge["producer_question_count"]),
        dispatch_receipt=receipt,
        custody_disposition=_disposition_marker(
            state, raw=raw, token=token, attestation_sha256=attestation_sha256, charge=charge
        ),
    )
    result.pop("question_count_escalation_emitted", None)
    return {**state, "status": "abandoned", "terminal_at": terminal_at, "result": result}


def _effective_charge_holds(result: dict, charge: dict) -> bool:
    """The disposed record still carries at least the charge its receipt names."""
    count = result.get("producer_question_count")
    receipt = result.get("dispatch_receipt")
    if not isinstance(receipt, dict) or isinstance(count, bool) or not isinstance(count, int):
        return False
    rounds = receipt.get("rounds")
    local = receipt.get("pass_history")
    return (
        count >= charge["producer_question_count"]
        and type(rounds) is int
        and rounds >= charge["rounds"]
        and (not isinstance(local, dict) or (type(local.get("rounds")) is int and local["rounds"] >= charge["rounds"]))
    )


# --- R2-14: composed predecessor + current-invocation disposition -----------
#
# A ``done`` error pass can carry BOTH a request-less superseded predecessor
# (Issue #63) AND a current result without ``dispatch_receipt``/``tokens``.
# The predecessor abandonment binds the pass's exact bytes and fences them
# against every rewrite, so the current invocation cannot be CAS-rewritten
# afterwards. Its conservative charge is committed instead as an append-only,
# operator-attested receipt bound to those same exact bytes; the history fold
# authenticates it (:func:`authenticated_current_invocation_charge`). Each
# invocation is charged once: predecessors by the legacy custody, the current
# invocation by this receipt.

_CURRENT_INVOCATION_SCOPE = "current_invocation"
_CURRENT_RECEIPT_FIELDS = frozenset(
    {
        "schema",
        "action",
        "hold_token",
        "hold_token_sha256",
        "operator_attestation_sha256",
        "merge_approval",
        "pass_id",
        "record_sha256",
        "scope",
        "charge",
    }
)


def _legacy_committed(legacy: dict) -> bool:
    from . import nonexecution_history as nonexec

    return (
        legacy.get("ok") is True
        and legacy.get("status") == "reconciled"
        and legacy.get("classification") == nonexec.LEGACY_SUPERSEDED_ABANDONABLE
    )


def _has_retained_current_invocation_receipt(repo: Path, pass_id: str, state: dict, raw: bytes) -> bool:
    token = crashed_pass_token(pass_id, state, raw)
    try:
        receipt_path(repo, token, ABANDON_CONSERVATIVE_CHARGE).lstat()
    except FileNotFoundError:
        return False
    return True


def _current_invocation_candidate(repo: Path, state_dir: Path, pass_id: str, state: dict, raw: bytes) -> bool:
    if not _terminal_error_or_refusal(state):
        return False
    replay = _has_retained_current_invocation_receipt(repo, pass_id, state, raw)
    return _crashed_candidate(repo, state_dir, pass_id, state, replay=replay)


def _current_invocation_observation(repo: Path, state_dir: Path, pass_id: str) -> tuple[bytes, dict, HoldToken]:
    raw, state = _read_pass(state_dir, pass_id)
    _require(_current_invocation_candidate(repo, state_dir, pass_id, state, raw), "custody_disposition_not_applicable")
    review = Path(state_dir) / f"review-receipt-{pass_id}.json"
    _require(not os.path.lexists(review), "custody_disposition_harvest_available")
    _require_job_settled(state_dir, state)
    return raw, state, crashed_pass_token(pass_id, state, raw)


def authenticated_current_invocation_charge(repo: Path, state_dir: Path, pass_id: str, raw: bytes) -> dict | None:
    """The committed current-invocation charge for these exact bytes, else ``None``.

    Reopens the append-only receipt, its hold token, the retained operator
    attestation and the charge derivation; any disagreement raises
    :class:`DispositionRefused` (tamper is never ordinary absence).
    """
    from .invocation_disposition import DispositionHold, _json

    action = ABANDON_CONSERVATIVE_CHARGE
    try:
        state = _json(raw)
        if not isinstance(state, dict) or not _terminal_error_or_refusal(state):
            return None
        if not _crashed_candidate(repo, state_dir, pass_id, state, replay=True):
            return None
        token = crashed_pass_token(pass_id, state, raw)
        path = receipt_path(repo, token, action)
        if not os.path.lexists(path):
            return None
        record = _json(_private_bytes(path))
        _require(
            isinstance(record, dict)
            and set(record) == _CURRENT_RECEIPT_FIELDS
            and record["schema"] == SCHEMA_RECEIPT
            and record["action"] == action
            and record["scope"] == _CURRENT_INVOCATION_SCOPE
            and record["pass_id"] == pass_id
            and record["merge_approval"] is False
            and record["record_sha256"] == _sha(raw)
            and record["hold_token"] == token.as_dict()
            and record["hold_token_sha256"] == token.sha256,
            "custody_disposition_receipt_mismatch",
        )
        verify_operator_attestation(repo, token, action, record["operator_attestation_sha256"])
        _require(
            _charge_matches(repo, state_dir, pass_id, state, record["charge"]), "custody_disposition_charge_mismatch"
        )
    except DispositionRefused:
        raise
    except (DispositionHold, KeyError, TypeError, ValueError) as exc:
        raise DispositionRefused("custody_disposition_receipt_mismatch") from exc
    return dict(
        record["charge"], receipt_path=str(path), operator_attestation_sha256=record["operator_attestation_sha256"]
    )


def _current_invocation_preview(repo: Path, state_dir: Path, pass_id: str, legacy: dict) -> dict:
    action = ABANDON_CONSERVATIVE_CHARGE
    try:
        raw, state = _read_pass(state_dir, pass_id)
        if not _current_invocation_candidate(repo, state_dir, pass_id, state, raw):
            return {**legacy, "action": action, "hold_kind": HOLD_LEGACY_SUPERSEDED}
        if authenticated_current_invocation_charge(repo, state_dir, pass_id, raw) is not None:
            return {**legacy, "action": action, "hold_kind": HOLD_LEGACY_SUPERSEDED, "current_invocation": "disposed"}
        raw, state, token = _current_invocation_observation(repo, state_dir, pass_id)
        charge = _conservative_charge(repo, state_dir, pass_id, state)
    except (DispositionRefused, OSError) as exc:
        return _refusal(action, str(exc), pass_id=pass_id)
    return dict(
        ok=True,
        status="preview",
        action=action,
        pass_id=pass_id,
        hold_kind=HOLD_CRASHED_PASS,
        scope=_CURRENT_INVOCATION_SCOPE,
        predecessors="disposed",
        prior_status=state.get("status"),
        record_sha256=_sha(raw),
        hold_token=token.as_dict(),
        hold_token_sha256=token.sha256,
        charge=charge,
        **attestation_status(repo, token, action),
    )


def _apply_current_invocation(
    repo: Path, state_dir: Path, pass_id: str, expected_record_sha256: str, attestation_sha256: str
) -> dict:
    from workbay_protocol.lifecycle_coordination import LifecycleLeaseTimeout, LifecycleOwnershipError

    from .invocation_disposition import DispositionHold, regular_bytes
    from .wave_dispatch import pass_invocation_lease

    action = ABANDON_CONSERVATIVE_CHARGE
    try:
        with pass_invocation_lease(state_dir, pass_id, timeout=0.0) as lease:
            _require(not lease.borrowed, "custody_disposition_invocation_active")
            raw, state, token = _current_invocation_observation(repo, state_dir, pass_id)
            _require(_sha(raw) == expected_record_sha256, "custody_disposition_stale_record")
            verify_operator_attestation(repo, token, action, attestation_sha256)
            committed = authenticated_current_invocation_charge(repo, state_dir, pass_id, raw)
            if committed is not None:
                _require(committed["operator_attestation_sha256"] == attestation_sha256, "custody_disposition_conflict")
                return dict(
                    ok=True,
                    status="already_disposed",
                    action=action,
                    pass_id=pass_id,
                    hold_kind=HOLD_CRASHED_PASS,
                    scope=_CURRENT_INVOCATION_SCOPE,
                    receipt_path=committed["receipt_path"],
                )
            with _producer_fences(state_dir, state):
                charge = _conservative_charge(repo, state_dir, pass_id, state)
                path = _write_receipt(
                    repo,
                    token,
                    action,
                    attestation_sha256,
                    pass_id=pass_id,
                    record_sha256=_sha(raw),
                    scope=_CURRENT_INVOCATION_SCOPE,
                    charge=charge,
                )
                # The receipt binds bytes the predecessor custody keeps immutable.
                _require(regular_bytes(_pass_path_for(state_dir, pass_id)) == raw, "custody_disposition_stale_record")
    except DispositionRefused as exc:
        return _refusal(action, str(exc), pass_id=pass_id)
    except (LifecycleLeaseTimeout, LifecycleOwnershipError):
        return _refusal(action, "custody_disposition_invocation_active", pass_id=pass_id)
    except (OSError, DispositionHold) as exc:
        return _refusal(action, getattr(exc, "reason", None) or type(exc).__name__, pass_id=pass_id)
    return dict(
        ok=True,
        status="disposed",
        action=action,
        pass_id=pass_id,
        hold_kind=HOLD_CRASHED_PASS,
        scope=_CURRENT_INVOCATION_SCOPE,
        receipt_path=str(path),
        producer_question_count=charge["producer_question_count"],
        rounds=charge["rounds"],
    )


def _pass_path_for(state_dir: Path, pass_id: str) -> Path:
    from .invocation_disposition import _pass_path

    return _pass_path(state_dir, pass_id)


def preview_abandon_conservative_charge(repo: Path, pass_id: str) -> dict:
    """Read-only classification of a pass held by an unknowable charge.

    A pass with request-less predecessors previews their legacy abandonment
    first; once that is committed, a still-incomplete current invocation
    previews its own conservative recovery (R2-14).
    """
    from . import nonexecution_history as nonexec

    action = ABANDON_CONSERVATIVE_CHARGE
    if not _valid_pass_locator(pass_id):
        return _refusal(action, "custody_disposition_invalid_pass_locator")
    repo, state_dir = Path(repo), _state_dir(repo)
    legacy = nonexec.reconcile(repo, state_dir, pass_id, operation="preview")
    if legacy.get("classification") == nonexec.LEGACY_SUPERSEDED_ABANDONABLE:
        if _legacy_committed(legacy):
            return _current_invocation_preview(repo, state_dir, pass_id, legacy)
        return {**legacy, "action": action, "hold_kind": HOLD_LEGACY_SUPERSEDED}
    try:
        raw, state, token = _crashed_observation(repo, state_dir, pass_id)
        charge = _conservative_charge(repo, state_dir, pass_id, state)
    except DispositionRefused as exc:
        return _refusal(action, str(exc), pass_id=pass_id)
    return dict(
        ok=True,
        status="preview",
        action=action,
        pass_id=pass_id,
        hold_kind=HOLD_CRASHED_PASS,
        prior_status=state.get("status"),
        record_sha256=_sha(raw),
        hold_token=token.as_dict(),
        hold_token_sha256=token.sha256,
        charge=charge,
        **attestation_status(repo, token, action),
    )


_CRASHED_RECEIPT_FIELDS = frozenset(
    {
        "schema",
        "action",
        "hold_token",
        "hold_token_sha256",
        "operator_attestation_sha256",
        "merge_approval",
        "pass_id",
        "record_sha256",
        "original_base64",
        "charge",
    }
)


def _authenticate_crashed_receipt(
    repo: Path,
    state_dir: Path,
    pass_id: str,
    receipt: Path,
    expected_record_sha256: str,
    attestation_sha256: str,
    *,
    expected_original: bytes | None = None,
) -> tuple[bytes, dict, HoldToken, dict]:
    """Authenticate the durable intent shared by interrupted and completed publications."""
    from .invocation_disposition import DispositionHold, _json

    action = ABANDON_CONSERVATIVE_CHARGE
    try:
        _require(os.path.lexists(receipt), "custody_disposition_receipt_missing")
        record = _json(_private_bytes(receipt))
        _require(set(record) == _CRASHED_RECEIPT_FIELDS, "custody_disposition_receipt_mismatch")
        original = base64.b64decode(record["original_base64"], validate=True)
        original_state = _json(original)
        token = HoldToken.from_dict(record["hold_token"])
        _require(
            record["schema"] == SCHEMA_RECEIPT
            and record["action"] == action
            and record["pass_id"] == pass_id
            and record["merge_approval"] is False
            and record["record_sha256"] == expected_record_sha256 == _sha(original)
            and (expected_original is None or original == expected_original)
            and record["operator_attestation_sha256"] == attestation_sha256
            and record["hold_token_sha256"] == token.sha256
            and receipt_path(repo, token, action) == receipt
            and _crashed_candidate(repo, state_dir, pass_id, original_state, replay=True)
            and token == crashed_pass_token(pass_id, original_state, original),
            "custody_disposition_receipt_mismatch",
        )
        # The retained operator attestation is reopened, never trusted by digest.
        verify_operator_attestation(repo, token, action, attestation_sha256)
        charge = record["charge"]
        _require(
            _charge_matches(repo, state_dir, pass_id, original_state, charge),
            "custody_disposition_charge_mismatch",
        )
    except DispositionRefused:
        raise
    except (DispositionHold, KeyError, TypeError, ValueError) as exc:
        raise DispositionRefused("custody_disposition_receipt_mismatch") from exc
    return original, original_state, token, charge


def _applied_crashed(
    repo: Path,
    pass_id: str,
    state: dict,
    expected_record_sha256: str,
    attestation_sha256: str,
    *,
    state_dir: Path | None = None,
) -> dict | None:
    """Authenticate the disposition and its effective charge before acknowledging replay."""
    result = state.get("result")
    marker = result.get("custody_disposition") if isinstance(result, dict) else None
    if not isinstance(marker, dict) or marker.get("record_sha256") != expected_record_sha256:
        return None
    token_sha = marker.get("hold_token_sha256")
    _require(isinstance(token_sha, str) and _SHA.fullmatch(token_sha), "custody_disposition_conflict")
    action = ABANDON_CONSERVATIVE_CHARGE
    receipt = _custody_root(repo) / "receipts" / f"{action}-{token_sha}.json"
    state_dir = _state_dir(repo) if state_dir is None else state_dir
    original, original_state, token, charge = _authenticate_crashed_receipt(
        repo, state_dir, pass_id, receipt, expected_record_sha256, attestation_sha256
    )
    try:
        expected_marker = _disposition_marker(
            original_state, raw=original, token=token, attestation_sha256=attestation_sha256, charge=charge
        )
        _require(
            state.get("status") == "abandoned" and _encoded(marker) == _encoded(expected_marker),
            "custody_disposition_conflict",
        )
        _require(_effective_charge_holds(result, charge), "custody_disposition_charge_mismatch")
    except DispositionRefused:
        raise
    except (KeyError, TypeError, ValueError) as exc:
        raise DispositionRefused("custody_disposition_receipt_mismatch") from exc
    return dict(ok=True, status="already_disposed", receipt_path=str(receipt))


def abandon_conservative_charge(
    repo: Path, *, pass_id: str, expected_record_sha256: str, operator_attestation_sha256: str
) -> dict:
    """(b) Abandon an unknowable pass while charging it conservatively.

    Legacy request-less predecessors (Issue #63) commit through
    ``nonexecution_history.reconcile('apply')``: an authenticated abandonment
    receipt that keeps the pass as executed history. A crashed
    (``submitted``/``admitted``/``running``) or count-less pass (Finding
    #32578, Decision #49503), or a ``done`` error/refusal record published
    without history facts (T2-13, SSHG-HD-03), is CAS-transitioned from its exact bytes
    to ``abandoned`` with ``producer_question_count`` charged at the escalation
    trigger and at least one review round, after an append-only receipt
    retains the original bytes. The API invocation lease and the detached
    collector's per-job completion lock are held through publication, and the
    exact-bytes CAS is re-checked under the pass publication lock. When a
    predecessor disposition already fences those bytes, the current invocation
    gets its own attested charge in an append-only receipt bound to them.
    These charges preserve execution uncertainty, round accounting and source custody.
    """
    from . import nonexecution_history as nonexec

    action = ABANDON_CONSERVATIVE_CHARGE
    # The locator is validated before any path, lease or lock is derived.
    if not _valid_pass_locator(pass_id):
        return _refusal(action, "custody_disposition_invalid_pass_locator")
    repo = Path(repo)
    if not (isinstance(expected_record_sha256, str) and _SHA.fullmatch(expected_record_sha256)):
        return _refusal(action, "custody_disposition_invalid")
    state_dir = _state_dir(repo)
    legacy = nonexec.reconcile(repo, state_dir, pass_id, operation="preview")
    if legacy.get("classification") == nonexec.LEGACY_SUPERSEDED_ABANDONABLE:
        if _legacy_committed(legacy) and legacy.get("attestation_sha256") != operator_attestation_sha256:
            # R2-14: predecessors are committed; this attestation names the
            # current invocation's own hold (any other digest is refused there).
            try:
                raw, current = _read_pass(state_dir, pass_id)
                if _current_invocation_candidate(repo, state_dir, pass_id, current, raw):
                    return _apply_current_invocation(
                        repo, state_dir, pass_id, expected_record_sha256, operator_attestation_sha256
                    )
            except (DispositionRefused, OSError) as exc:
                return _refusal(action, str(exc), pass_id=pass_id)
        applied = nonexec.reconcile(
            repo,
            state_dir,
            pass_id,
            operation="apply",
            expected_record_sha256=expected_record_sha256,
            expected_attestation_sha256=operator_attestation_sha256,
        )
        return {**applied, "action": action, "hold_kind": HOLD_LEGACY_SUPERSEDED}
    from workbay_protocol.lifecycle_coordination import LifecycleLeaseTimeout, LifecycleOwnershipError

    from .invocation_disposition import DispositionHold
    from .lane_publication_fence import LanePassPublicationRefused
    from .offload_pass import write_pass_state
    from .wave_dispatch import pass_invocation_lease

    try:
        # A live invocation still owns the pass: never abandon under it.
        with pass_invocation_lease(state_dir, pass_id, timeout=0.0) as lease:
            _require(not lease.borrowed, "custody_disposition_invocation_active")
            raw, current = _read_pass(state_dir, pass_id)
            replay = _applied_crashed(
                repo, pass_id, current, expected_record_sha256, operator_attestation_sha256, state_dir=state_dir
            )
            if replay is not None:
                return {**replay, "action": action, "pass_id": pass_id}
            _require(_sha(raw) == expected_record_sha256, "custody_disposition_stale_record")
            token = crashed_pass_token(pass_id, current, raw)
            path = receipt_path(repo, token, action)
            retained = os.path.lexists(path)
            if retained:
                _require_no_pending_harvest(state_dir, pass_id, current)
            else:
                raw, current, token = _crashed_observation(repo, state_dir, pass_id)
                _require(_sha(raw) == expected_record_sha256, "custody_disposition_stale_record")
                verify_operator_attestation(repo, token, action, operator_attestation_sha256)
            # A detached collector owns its job under the per-job lock.
            with _producer_fences(state_dir, current):
                if retained:
                    # The receipt is the durable intent. History may have advanced since it was written.
                    _, _, _, charge = _authenticate_crashed_receipt(
                        repo,
                        state_dir,
                        pass_id,
                        path,
                        expected_record_sha256,
                        operator_attestation_sha256,
                        expected_original=raw,
                    )
                else:
                    charge = _conservative_charge(repo, state_dir, pass_id, current)
                record = _conservative_abandoned_record(
                    current, raw=raw, token=token, attestation_sha256=operator_attestation_sha256, charge=charge
                )
                # Both representations must stay readable at their strict
                # bounds; refuse before any mutation, never after.
                _require(
                    len(json.dumps(record, allow_nan=False).encode()) <= _pass_record_limit(),
                    "custody_disposition_record_too_large",
                )
                if not retained:
                    path = _write_receipt(
                        repo,
                        token,
                        action,
                        operator_attestation_sha256,
                        pass_id=pass_id,
                        record_sha256=expected_record_sha256,
                        original_base64=base64.b64encode(raw).decode(),
                        charge=charge,
                    )
                _require(
                    write_pass_state(
                        state_dir,
                        pass_id,
                        record,
                        expected_record=current,
                        expected_record_sha256=expected_record_sha256,
                    ),
                    "custody_disposition_stale_record",
                )
    except DispositionRefused as exc:
        return _refusal(action, str(exc), pass_id=pass_id)
    except (LifecycleLeaseTimeout, LifecycleOwnershipError):
        return _refusal(action, "custody_disposition_invocation_active", pass_id=pass_id)
    except (OSError, DispositionHold, LanePassPublicationRefused) as exc:
        return _refusal(action, getattr(exc, "reason", None) or type(exc).__name__, pass_id=pass_id)
    return dict(
        ok=True,
        status="disposed",
        action=action,
        pass_id=pass_id,
        hold_kind=HOLD_CRASHED_PASS,
        receipt_path=str(path),
        producer_question_count=record["result"]["producer_question_count"],
        rounds=charge["rounds"],
        cumulative_receipt_rounds=record["result"]["dispatch_receipt"]["rounds"],
    )


# --- (c) settle_unharvested_gate -------------------------------------------


def _gate_request(operation: str, dispatch_id: str, **fields: Any) -> dict:
    return dict(operation=operation, dispatch_id=dispatch_id, **fields)


def preview_unharvested_gate(repo: Path, dispatch_id: str) -> dict:
    from .review_cycle_reconciliation import reconcile

    decision = reconcile(_gate_request("gate_abandon_preview", dispatch_id), repo=Path(repo))
    if decision.status != "preview":
        return _refusal(SETTLE_UNHARVESTED_GATE, decision.reason or decision.status, dispatch_id=dispatch_id)
    token = HoldToken.from_dict(decision.row["hold_token"])
    return dict(
        ok=True,
        status="preview",
        action=SETTLE_UNHARVESTED_GATE,
        dispatch_id=dispatch_id,
        **{
            k: decision.row[k]
            for k in (
                "expected_ledger_sha256",
                "expected_observation_sha256",
                "expected_receipt_sha256",
                "hold_token",
                "hold_token_sha256",
            )
        },
        merge_approval=False,
        **attestation_status(repo, token, SETTLE_UNHARVESTED_GATE),
    )


def settle_unharvested_gate(
    repo: Path,
    *,
    dispatch_id: str,
    expected_ledger_sha256: str,
    expected_observation_sha256: str,
    expected_receipt_sha256: str,
    operator_attestation_sha256: str,
) -> dict:
    """(c) Settle a stranded gate as ``gate_abandoned_no_verdict``; never approves."""
    from .review_cycle_reconciliation import reconcile

    decision = reconcile(
        _gate_request(
            "gate_abandon_apply",
            dispatch_id,
            expected_ledger_sha256=expected_ledger_sha256,
            expected_observation_sha256=expected_observation_sha256,
            expected_receipt_sha256=expected_receipt_sha256,
            operator_attestation_sha256=operator_attestation_sha256,
        ),
        repo=Path(repo),
    )
    if decision.status not in {"gate_abandoned", "already_abandoned"}:
        return _refusal(SETTLE_UNHARVESTED_GATE, decision.reason or decision.status, dispatch_id=dispatch_id)
    return dict(
        ok=True,
        status="disposed" if decision.status == "gate_abandoned" else "already_disposed",
        action=SETTLE_UNHARVESTED_GATE,
        dispatch_id=dispatch_id,
        **decision.row,
    )


# --- (d) proven_nonexec_recovery -------------------------------------------


def proven_nonexec_recovery(
    repo: Path, *, pass_id: str, expected_record_sha256: str, expected_attestation_sha256: str
) -> dict:
    """(d) Delegate to the existing cryptographic non-execution proof.

    The legacy conservative abandonment is not a non-execution proof and is
    refused here; it belongs to :func:`abandon_conservative_charge`.
    """
    from . import nonexecution_history as nonexec

    action = PROVEN_NONEXEC_RECOVERY
    repo, state_dir = Path(repo), _state_dir(repo)
    preview = nonexec.reconcile(repo, state_dir, pass_id, operation="preview")
    if preview.get("classification") == nonexec.LEGACY_SUPERSEDED_ABANDONABLE:
        return _refusal(action, "custody_disposition_not_nonexecution", pass_id=pass_id)
    applied = nonexec.reconcile(
        repo,
        state_dir,
        pass_id,
        operation="apply",
        expected_record_sha256=expected_record_sha256,
        expected_attestation_sha256=expected_attestation_sha256,
    )
    return {**applied, "action": action}


# --- Operator CLI ----------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Operator attestation for one exact custody hold token.")
    parser.add_argument("operation", choices=["attest"])
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--action", choices=ACTIONS, required=True)
    parser.add_argument("--hold-token", required=True, help="hold_token JSON from the preview")
    parser.add_argument("--hold-token-sha256", required=True)
    parser.add_argument("--reason", required=True)
    args = parser.parse_args(argv)
    # Same operator authority as nonexecution attestation: an interactive TTY
    # of the Git-common-dir owner. No SDK, stdin JSON or worker file grants it.
    if not sys.stdin.isatty():
        parser.error("custody disposition attestation requires a TTY on stdin")
    try:
        try:
            token = HoldToken.from_dict(json.loads(args.hold_token))
        except json.JSONDecodeError as exc:
            raise DispositionRefused("custody_hold_token_invalid") from exc
        _require(token.sha256 == args.hold_token_sha256, "custody_hold_token_digest_mismatch")
        _require(args.action in token.allowed_dispositions, "custody_hold_disposition_not_allowed")
        _require(args.reason.strip(), "custody_disposition_reason_required")
        owner = os.stat(_authority(args.repo).parent).st_uid
        _require(owner == os.getuid(), "custody_disposition_operator_not_owner")
        entities = ", ".join(token.blocking_entities)
        print(
            f"{args.action} for {token.hold_kind} on {token.subject_branch} over {token.target_sha256} ({entities}). "
            "Confirm by entering the hold token SHA-256.",
            file=sys.stderr,
        )
        _require(sys.stdin.readline().strip() == token.sha256, "custody_disposition_operator_confirmation_mismatch")
        path = attestation_path(args.repo, token, args.action)
        if os.path.lexists(path):
            _validate_attestation(_private_bytes(path), token, args.action)
        else:
            _append(
                path,
                _encoded(
                    dict(
                        schema=SCHEMA_ATTESTATION,
                        action=args.action,
                        hold_token=token.as_dict(),
                        hold_token_sha256=token.sha256,
                        operator_uid=os.getuid(),
                        approved_by=pwd.getpwuid(os.getuid()).pw_name,
                        reason=args.reason.strip(),
                        created_at=datetime.now(timezone.utc).isoformat(),
                    )
                ),
            )
        print(json.dumps(dict(status="attested", operator_attestation_sha256=_sha(_private_bytes(path)))))
        return 0
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(json.dumps(dict(status="hold", reason=str(exc))))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
