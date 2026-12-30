"""Recover a shell gate held after a proven pre-model admission deferral."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
import subprocess
from dataclasses import asdict, dataclass
from pathlib import Path

from . import review_cycle_dispatch as cycle
from .adapters.remote_exec import _source_provenance_from_json
from .review_cycle_ledger import LedgerDecision, ReviewCycleLedger, _digest, _encoded, _Hold
from .review_cycle_reconciliation import _dispatch_lock, _read, _regular
from .review_cycle_terminal_recovery import _ledger

_DIGESTS = {"expected_ledger_sha256", "expected_receipt_sha256", "expected_observation_sha256"}


@dataclass(frozen=True)
class _Snapshot:
    """Path reader interface for the two existing validators, pinned to one read."""

    raw: bytes

    def read_bytes(self):
        return self.raw

    def read_text(self, encoding):
        text = self.raw.decode(encoding)
        # The provenance validator uses the standard last-key-wins JSON decoder.
        json.loads(text, object_pairs_hook=cycle._unique_fields)
        return text

    @property
    def st_size(self):
        return len(self.raw)

    def stat(self):
        return self


def _snapshot(path: Path, limit: int = 65536) -> _Snapshot:
    if ".." in path.parts:
        raise _Hold("invalid_path")
    with _regular(path) as fd, open(fd, "rb", closefd=False) as stream:
        info = os.fstat(fd)
        if info.st_size > limit or not info.st_mode & 0o444:
            raise _Hold("invalid_file")
        return _Snapshot(stream.read(info.st_size))


def _pre_model(raw: bytes) -> bool:
    return cycle._pre_model_phases(_Snapshot(raw))


def _empty(locator: str) -> bool:
    if locator == "":  # The shell passes an empty string for disabled stream capture.
        return True
    path = Path(locator)
    if not path.is_absolute():
        return False
    try:
        info = path.lstat()
    except FileNotFoundError:
        return True
    return stat.S_ISREG(info.st_mode) and info.st_size == 0


def _observe(receipt: dict, phases: Path) -> dict:
    artifacts = receipt["producer_artifacts"]
    if not all(_empty(artifacts[name]) for name in ("result", "patch", "stream")):
        raise _Hold("output_present")
    provenance = Path(artifacts["provenance"])
    if phases.absolute().parent != provenance.absolute().parent:
        raise _Hold("wrong_folder")
    source = _snapshot(provenance)
    proof, reason = _source_provenance_from_json(
        source, branch=receipt["source_branch"], head_sha=receipt["source_head"], head_tree=receipt["source_tree"]
    )
    native = receipt["native_dispatch"]
    if (
        reason
        or not proof
        or type(proof["schema_version"]) is not int
        or not re.fullmatch(r"[0-9]+-[0-9a-f]{16}", native["dispatch_nonce"])
        or proof["dispatch_nonce"] != native["dispatch_nonce"]
        or proof["dispatch_ref"] != native["dispatch_ref"]
        or cycle._model_or_unknown_evidence(proof) is not None
    ):
        raise _Hold("invalid_provenance")
    raw = _snapshot(phases).raw
    if not _pre_model(raw):
        raise _Hold("invalid_phases")
    return dict(
        identity=receipt["identity"],
        native_completion=receipt["native_completion"],
        phases_sha256=_digest(raw),
        provenance_sha256=_digest(source.raw),
    )


class _GateLedger(ReviewCycleLedger):
    """Check the preview digest inside settle's own nonblocking transaction."""

    def __init__(self, repo, receipt, expected):
        ledger = _ledger(repo)
        super().__init__(ledger.path, ledger.policy, repo=repo)
        self.receipt = receipt
        self.expected = expected

    def _read(self, *, project_corrections=True):
        raw = _snapshot(self.path, 32 * 1024 * 1024).raw
        data = self._decode(raw, project_corrections=project_corrections)
        self.digest = _digest(raw)
        dispatch_id = self.receipt["identity"]["dispatch_id"]
        row = data["rows"][dispatch_id]
        original = self.receipt["decision"]["row"]
        mutable = {"completion", "outcome_class", "settled_sequence", "settlement_status"}
        if (
            self.receipt["decision"]["status"] != "reserved"
            or {k: v for k, v in row.items() if k not in mutable}
            != {k: v for k, v in original.items() if k not in mutable}
            or original["decision"] != "reserved"
            or original["completion"] is not None
            or original["outcome_class"] != "pending"
            or any(original[key] != value for key, value in self.receipt["identity"].items())
        ):
            raise _Hold("invalid_reservation")
        if row["completion"] is None:
            if row != original or "shell_defer" in self.receipt or self.expected not in (None, self.digest):
                raise _Hold("stale_ledger")
        elif self.expected is None:
            raise _Hold("already_completed")
        elif "shell_defer" in self.receipt:
            if row != self.receipt["settlement"]["row"]:
                raise _Hold("changed_settlement")
        else:
            # Crash after settle. Authenticate the exact predecessor using the
            # immutable reservation. settle itself checks the completion on replay.
            before = json.loads(raw)["data"]
            before["rows"][dispatch_id] = original
            before["sequence"] -= 1
            prior = _encoded(dict(data=before, sha256=_digest(_encoded(before))))
            if row["settled_sequence"] != data["sequence"] or _digest(prior) != self.expected:
                raise _Hold("stale_replay")
        return data


def recover(request: dict, *, repo: Path) -> LedgerDecision:
    try:
        apply = request["operation"] == "shell_defer_apply"
        keys = {"operation", "dispatch_id", "phases_path"}
        dispatch_id = request["dispatch_id"]
        if (
            set(request) != (keys | _DIGESTS if apply else keys)
            or not isinstance(dispatch_id, str)
            or not dispatch_id
            or not isinstance(request["phases_path"], str)
            or (apply and not all(re.fullmatch("[0-9a-f]{64}", request[k]) for k in _DIGESTS))
        ):
            return LedgerDecision("ledger_hold", "invalid_protocol")
        root = cycle.authority(repo)
        path = root / "review_cycle_dispatch" / (_digest(dispatch_id.encode()) + ".json")
        with _dispatch_lock(path):
            receipt, digest = _read(path, root)
            identity = receipt["identity"]
            if (
                identity != dict(dispatch_id=dispatch_id, subject_branch=identity["subject_branch"], kind="gate")
                or receipt["settlement_owner"] != "shell"
                or receipt["state"] != "transport_started"
                or receipt["native_completion"] != {"rc": "75", "outcome": "error"}
            ):
                return LedgerDecision("ledger_hold", "ineligible_shell_gate")
            observation = _observe(receipt, Path(request["phases_path"]))
            observed = _digest(_encoded(observation))
            ledger = _GateLedger(repo, receipt, request.get("expected_ledger_sha256"))
            if "shell_defer" in receipt:
                if not apply or receipt["settlement"]["status"] != "settled":
                    return LedgerDecision("ledger_hold", "already_completed")
                digest = receipt["shell_defer"]["expected_receipt_sha256"]
            elif receipt["settlement"] != asdict(LedgerDecision("ledger_hold", "gate_harvest_required")):
                return LedgerDecision("ledger_hold", "wrong_hold")
            if not apply:
                ledger._read()
                return LedgerDecision(
                    "preview",
                    row=dict(
                        expected_ledger_sha256=ledger.digest,
                        expected_receipt_sha256=digest,
                        expected_observation_sha256=observed,
                    ),
                )
            if digest != request["expected_receipt_sha256"] or observed != request["expected_observation_sha256"]:
                return LedgerDecision("ledger_hold", "stale_evidence")
            audit = dict(observation=observation, **{k: request[k] for k in _DIGESTS})
            if receipt.get("shell_defer", audit) != audit:
                return LedgerDecision("ledger_hold", "changed_replay")
            decision = ledger.settle(**identity, outcome="admission_deferred")
            if decision.status != "settled" or decision.round_charged:
                return LedgerDecision("ledger_hold", "settlement_refused")
            if "shell_defer" not in receipt:
                if not cycle._record_settlement(receipt, asdict(decision)):
                    return LedgerDecision("ledger_hold", "settlement_conflict")
                receipt["shell_defer"] = audit
                cycle._save(path, receipt)
            return decision
    except (
        _Hold,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        RuntimeError,
        sqlite3.Error,
        subprocess.SubprocessError,
    ):
        return LedgerDecision("ledger_hold", "shell_defer_unavailable")
