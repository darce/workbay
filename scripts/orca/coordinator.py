"""Coordinate one Orca Run using the existing WorkBay managed-pass authority.

Managed tasks carry a JSON spec with a ``workbay`` object. It supplies
``terminal_handle`` (an owned, pre-provisioned Orca terminal), ``owned_paths``,
``execution_settings`` (the ExecutionSettings fields), and ``identity`` (the
native fields of DispatchIdentity, excluding the runtime-issued IDs and the
computed settings_hash). Readiness and dispatch IDs come from Orca itself.
"""

from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import json
import math
import os
import re
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import ExitStack, contextmanager, redirect_stdout, suppress
from dataclasses import asdict, fields
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from typing import Any

from workbay_orchestrator_mcp import api
from workbay_orchestrator_mcp.orchestration.lane_lifecycle_contracts import JOB_ID_RE, job_id_for, lane_key_for_branch
from workbay_orchestrator_mcp.orchestration.lane_manifest import _normalize_owned_path, load_manifest
from workbay_orchestrator_mcp.orchestration.offload_profiles import derive_remote_offload_backends
from workbay_orchestrator_mcp.orchestration.orca_managed import (
    DispatchBinding,
    DispatchBindingStore,
    DispatchIdentity,
    ExecutionSettings,
    LaneAuthorityResolver,
    NativeCall,
    NativeLaneAuthority,
    OrcaBindingRefusal,
    decode_json_object,
    read_managed_dispatch,
    resolve_native_lane_authority,
    settle_managed_dispatch,
    submit_managed_dispatch,
)
from workbay_orchestrator_mcp.orchestration.orca_remote_host import (
    DISK_OBSERVATION_INVALID,
    evaluate_disk_headroom_preflight,
    validate_single_writer_handoff,
)
from workbay_orchestrator_mcp.orchestration.remote_job_ledger import RemoteJobLedger, RemoteJobLedgerError
from workbay_protocol.bootstrap import load_execution_mode

if __package__:
    from .runtime_client import OrcaRuntimeClient, OrcaRuntimeError, identifier, request_id
else:
    from runtime_client import OrcaRuntimeClient, OrcaRuntimeError, identifier, request_id

_FILE_FLAGS = os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_ACKNOWLEDGED_DELIVERY_LIMIT = 500
_QUESTION_REPLY_EVICTIONS = "question-reply-evictions.json"
_NATIVE_IDENTITY_FIELDS = {field.name for field in fields(DispatchIdentity)} - {
    "orca_host_id", "run_id", "orca_task_id", "dispatch_id", "assignee_handle", "settings_hash",
}
_EXPECTED_ERRORS = (OrcaBindingRefusal, OrcaRuntimeError, OSError)


def _path_roots(paths: Iterable[str]) -> tuple[str, ...]:
    if isinstance(paths, (str, bytes, Mapping)):
        raise OrcaBindingRefusal("invalid_owned_paths", "expected a collection of repository-relative paths")
    roots = set()
    for path in paths:
        if not isinstance(path, str) or not path.strip() or any(ord(char) < 32 for char in path):
            raise OrcaBindingRefusal("invalid_owned_paths", "owned paths must be nonempty, printable strings")
        root = _normalize_owned_path(path)
        if any(char in root for char in "*?["):
            raise OrcaBindingRefusal("invalid_owned_paths", "use paths or trailing directory wildcards")
        roots.add(root or ".")
    return tuple(sorted(roots))


def has_path_conflict(candidate_paths: Iterable[str], active_path_sets: Iterable[Iterable[str]]) -> bool:
    """Compare canonical POSIX roots on directory component boundaries."""
    candidate = _path_roots(candidate_paths)
    for active_paths in active_path_sets:
        for active in _path_roots(active_paths):
            if any(
                active == path or "." in (active, path)
                or active.startswith(f"{path}/") or path.startswith(f"{active}/")
                for path in candidate
            ):
                return True
    return False


def _private(fd: int, *, directory: bool = False) -> None:
    info = os.fstat(fd)
    kind = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode) and info.st_nlink == 1
    if not kind or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != (0o700 if directory else 0o600):
        raise OrcaBindingRefusal("unsafe_coordinator_state", "expected private, owner-only coordinator state")


def _read_private_json(directory_fd: int, filename: str) -> dict[str, Any]:
    fd = os.open(filename, os.O_RDONLY | _FILE_FLAGS, dir_fd=directory_fd)
    with os.fdopen(fd, encoding="utf-8") as stream:
        _private(stream.fileno())
        try:
            return decode_json_object(stream.read())
        except (ValueError, RecursionError) as exc:
            raise OrcaBindingRefusal("invalid_coordinator_state", f"invalid JSON in {filename}") from exc


class _Journal:
    def __init__(self, directory_fd: int) -> None:
        self.fd = directory_fd

    def read(self, filename: str) -> dict[str, Any]:
        try:
            return _read_private_json(self.fd, filename)
        except FileNotFoundError:
            return {}

    def write(self, filename: str, payload: dict[str, Any]) -> None:
        temporary = f".{uuid.uuid4().hex}.tmp"
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | _FILE_FLAGS, 0o600, dir_fd=self.fd)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                os.fchmod(stream.fileno(), 0o600)
                json.dump(payload, stream, sort_keys=True, allow_nan=False)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, filename, src_dir_fd=self.fd, dst_dir_fd=self.fd)
            os.fsync(self.fd)
        finally:
            with suppress(FileNotFoundError):
                os.unlink(temporary, dir_fd=self.fd)


def _owned_paths(task_ref: str, lane_id: str) -> Iterable[str]:
    manifest = load_manifest(task_ref, orchestrator_root=str(api.get_runtime_config().workspace_root))
    return manifest["lanes"][lane_id]["owned_paths"]


def _problem(exc: OrcaBindingRefusal | OrcaRuntimeError | OSError) -> dict[str, Any]:
    if isinstance(exc, OrcaBindingRefusal):
        return {"reason": exc.reason, "detail": exc.detail}
    if isinstance(exc, OrcaRuntimeError):
        return {"reason": exc.code, "detail": exc.detail, "transient": exc.transient}
    return {"reason": "coordinator_io_error", "detail": type(exc).__name__, "errno": exc.errno}


def _message_ids(message: Mapping[str, Any], payload: Mapping[str, Any], *keys: str) -> list[Any]:
    return [value for source in (message, payload) for key in keys if (value := source.get(key)) is not None]


def _indexed_messages(messages: object) -> dict[str, dict[str, Any]]:
    if not isinstance(messages, list) or not all(isinstance(message, dict) for message in messages):
        raise OrcaRuntimeError("invalid_delivery", "expected all messages of the delivery batch")
    indexed = {identifier(message.get("id")): message for message in messages}
    if len(indexed) != len(messages):
        raise OrcaRuntimeError("invalid_delivery", "duplicate message IDs in one delivery batch")
    return indexed


def _delivery_results(effects: Mapping[str, Any], message_ids: Iterable[str]) -> list[dict[str, Any]]:
    return [
        {key: value for key, value in effects[message_id]["result"].items() if key not in {"message", "answer"}}
        for message_id in message_ids
    ]


def _has_resolved_answer_conflict(message: Mapping[str, Any], effect: Mapping[str, Any]) -> bool:
    return (
        message.get("type") == "question"
        and effect.get("answer_conflict_observed") is True
        and effect.get("result", {}).get("action") in ("resolved_dispatch_settled", "resolved_external_answer")
    )


def _created_at_utc(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        created_at = datetime.fromisoformat(value)
        if created_at.tzinfo is not None:
            return created_at.astimezone(UTC).isoformat(timespec="microseconds")
    except (ValueError, OverflowError):
        return None
    return None


def _compact_deliveries(ledger: dict[str, Any], journal: _Journal) -> bool:
    acknowledged = [
        (batch.get("acknowledged_at", 0), delivery_id) for delivery_id, batch in ledger.items()
        if batch.get("acknowledged") is True
    ]
    excess = len(acknowledged) - _ACKNOWLEDGED_DELIVERY_LIMIT
    if excess <= 0:
        return False
    # Pre-upgrade digests have no timestamp. Break ties by delivery ID.
    evicted = [delivery_id for _, delivery_id in sorted(acknowledged)[:excess]]
    evicted_batches = (ledger[delivery_id] for delivery_id in evicted)
    reply_times = [
        batch.get("latest_reply_created_at") if batch.get("replied_ids") is not None else None
        for batch in evicted_batches if batch.get("replied_ids") != []
    ]
    if reply_times:
        horizon = journal.read(_QUESTION_REPLY_EVICTIONS)
        if horizon.get("unknown") is False:
            if None in reply_times:
                horizon = {"unknown": True}
            else:
                horizon["created_at"] = max(horizon.get("created_at", ""), *reply_times)
            # Persist replay coverage before dropping any acknowledgement that contributes to it.
            journal.write(_QUESTION_REPLY_EVICTIONS, horizon)
    for delivery_id in evicted:
        del ledger[delivery_id]
    return True


def _read_delivery_ledger(journal: _Journal) -> dict[str, Any]:
    ledger = journal.read("deliveries.json")
    horizon = journal.read(_QUESTION_REPLY_EVICTIONS)
    if horizon.get("unknown") is not True and any(
        batch.get("acknowledged") is True and batch.get("replied_ids") is None for batch in ledger.values()
    ):
        # Legacy digests provide unknown reply coverage even while they remain in the window.
        journal.write(_QUESTION_REPLY_EVICTIONS, {"unknown": True})
    elif not horizon:
        # A full pre-upgrade ledger may have evicted replies before tracking began.
        journal.write(_QUESTION_REPLY_EVICTIONS, {
            "unknown": sum(batch.get("acknowledged") is True for batch in ledger.values()) >= _ACKNOWLEDGED_DELIVERY_LIMIT,
        })
    if _compact_deliveries(ledger, journal):
        journal.write("deliveries.json", ledger)
    return ledger


def _possible_question_replay(message: Mapping[str, Any], ledger: Mapping[str, Any], journal: _Journal) -> bool:
    horizon = journal.read(_QUESTION_REPLY_EVICTIONS)
    if horizon.get("unknown") is not False:
        return True
    cutoff = horizon.get("created_at")
    if cutoff is not None:
        created_at = _created_at_utc(message.get("created_at"))
        if created_at is None or created_at <= cutoff:
            return True
    # The same question can arrive in a different delivery batch.
    return any(message["id"] in (batch.get("replied_ids") or ()) for batch in ledger.values())


def _publication_file(dispatch_id: str) -> str:
    return f"settled-{hashlib.sha256(dispatch_id.encode()).hexdigest()}.json"


def _has_settlement_receipt(binding: DispatchBinding, journal: _Journal, legacy: Mapping[str, Any]) -> bool:
    return (
        legacy.get(binding.dispatch_id) == binding.pass_id
        or journal.read(_publication_file(binding.dispatch_id)).get("pass_id") == binding.pass_id
    )


def _host_exit_file(dispatch_id: str) -> str:
    return f"host-exit-{hashlib.sha256(dispatch_id.encode()).hexdigest()}.json"


def _reclaim_published_host_exits(
    journal: _Journal, bindings: Mapping[str, DispatchBinding], published: set[str],
) -> None:
    unresolved = {_host_exit_file(dispatch_id) for dispatch_id in bindings.keys() - published}
    files = set(os.listdir(journal.fd))
    reclaimed = False
    for filename in files:
        if filename in unresolved or not filename.startswith("host-exit-") or not filename.endswith(".json"):
            continue
        publication = filename.replace("host-exit-", "settled-", 1)
        if publication not in files:
            continue
        # The receipt can outlive the binding. Match the archived cache's exact pass too.
        cached = journal.read(filename)
        dispatch_id, pass_id = cached.get("dispatch_id"), cached.get("pass_id")
        if (
            isinstance(dispatch_id, str) and filename == _host_exit_file(dispatch_id)
            and isinstance(pass_id, str) and journal.read(publication).get("pass_id") == pass_id
        ):
            os.unlink(filename, dir_fd=journal.fd)
            reclaimed = True
    if reclaimed:
        os.fsync(journal.fd)


def _release_admissions(operations: dict[str, Any], published: set[str]) -> bool:
    admissions = operations.get("admissions", {})
    released = [operation for operation, ticket in admissions.items() if ticket.get("dispatch_id") in published]
    for operation in released:
        del admissions[operation]
    return bool(released)


class Coordinator:
    def __init__(
        self,
        client: OrcaRuntimeClient,
        store: DispatchBindingStore | None = None,
        *,
        state_dir: str | Path | None = None,
        disk_probe: Callable[[], tuple[int, int]] | None = None,
        admission_check: Callable[[Mapping[str, Any]], bool] | None = None,
        run_pass_fn: NativeCall | None = None,
        await_pass_fn: NativeCall | None = None,
        resolve_lane_fn: LaneAuthorityResolver = resolve_native_lane_authority,
        owned_paths_fn: Callable[[str, str], Iterable[str]] = _owned_paths,
        host_probe: Callable[[str], str] | None = None,
        answer_question: Callable[[Mapping[str, Any], DispatchBinding], str | None] | None = None,
        stop_requested: Callable[[], bool] = lambda: False,
    ) -> None:
        if state_dir is None and store is None:
            raise OrcaBindingRefusal("missing_state_dir", "state_dir or a DispatchBindingStore is required")
        self.state_dir = Path(state_dir).absolute() if state_dir is not None else store.directory.parent
        self.store = store if store is not None else DispatchBindingStore(self.state_dir / "bindings")
        if self.store.directory.parent != self.state_dir:
            raise OrcaBindingRefusal("invalid_state_dir", "the coordinator lock and binding store must share a parent")
        self.client = client
        self.disk_probe = disk_probe
        self.admission_check = admission_check
        self.run_pass_fn = run_pass_fn
        self.await_pass_fn = await_pass_fn
        self.resolve_lane_fn = resolve_lane_fn
        self.owned_paths_fn = owned_paths_fn
        self.host_probe = host_probe
        self.answer_question = answer_question
        self.stop_requested = stop_requested

    @contextmanager
    def _locked(self) -> Iterator[_Journal]:
        self.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(self.state_dir, _DIRECTORY_FLAGS)
        try:
            _private(fd, directory=True)
            lock = os.open("coordinator.lock", os.O_RDWR | os.O_CREAT | _FILE_FLAGS, 0o600, dir_fd=fd)
            try:
                _private(lock)
                deadline = time.monotonic() + self.store.lock_timeout_seconds
                while True:
                    try:
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError as exc:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise OrcaBindingRefusal("coordinator_lock_timeout", "another coordinator holds the state lock") from exc
                        time.sleep(min(0.05, remaining))
                parent = os.open(self.state_dir.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
                try:
                    os.fsync(parent)
                finally:
                    os.close(parent)
                os.fsync(fd)
                yield _Journal(fd)
            finally:
                os.close(lock)
        finally:
            os.close(fd)

    def _bindings(self) -> dict[str, DispatchBinding]:
        """Enumerate the store's hashed files and load through its binding contract."""
        try:
            fd = os.open(self.store.directory, _DIRECTORY_FLAGS)
        except FileNotFoundError:
            return {}
        try:
            _private(fd, directory=True)
            bindings = {}
            for filename in sorted(os.listdir(fd)):
                if not filename.endswith(".json"):
                    continue
                dispatch_id = identifier(_read_private_json(fd, filename).get("dispatch_id"))
                digest = hashlib.sha256(dispatch_id.encode()).hexdigest()
                if filename != f"{digest}.json":
                    raise OrcaBindingRefusal("binding_corrupt", "dispatch binding filename disagrees with its identity")
                with self.store.locked(dispatch_id) as record:
                    binding = record.load()
                if binding is None:
                    raise OrcaBindingRefusal("binding_disappeared", "binding disappeared during inventory")
                bindings[dispatch_id] = binding
            return bindings
        finally:
            os.close(fd)

    def _message_effect(
        self, message: Mapping[str, Any], run_id: str, host: str, bindings: Mapping[str, DispatchBinding],
        *, allow_auto_reply: bool = True,
    ) -> dict[str, Any]:
        payload = message.get("payload")
        if isinstance(payload, str):
            try:
                payload = decode_json_object(payload)
            except (ValueError, RecursionError):
                return {"action": "refused", "reason": "invalid_message_payload"}
        if payload is None:
            payload = {}
        if not isinstance(payload, dict):
            return {"action": "refused", "reason": "invalid_message_payload"}
        dispatch_ids = _message_ids(message, payload, "dispatch_id", "dispatchId", "sender_dispatch_id")
        sender = message.get("from_handle")
        if isinstance(sender, str) and sender.startswith("dispatch:"):
            dispatch_ids.append(sender.removeprefix("dispatch:"))
        dispatch_id = dispatch_ids[0] if dispatch_ids else None
        binding = bindings.get(dispatch_id) if isinstance(dispatch_id, str) else None
        if (
            binding is None or binding.run_id != run_id or binding.orca_host_id != host
            or any(value != dispatch_id for value in dispatch_ids)
            or any(value != run_id for value in _message_ids(message, payload, "run_id", "runId"))
            or sender not in (binding.assignee_handle, f"dispatch:{dispatch_id}")
        ):
            return {"action": "refused", "reason": "foreign_dispatch"}

        kind = message.get("type")
        completion = kind in ("worker_done", "merge_ready")
        task_ids = _message_ids(message, payload, "orca_task_id", "orcaTaskId", "task_id", "taskId")
        pass_ids = _message_ids(message, payload, "pass_id", "passId")
        if (
            binding.lifecycle_phase == "settled" or any(task != binding.orca_task_id for task in task_ids)
            or any(value != binding.pass_id for value in pass_ids) or (completion and (not task_ids or not pass_ids))
            or any(value != binding.attempt_id for value in _message_ids(message, payload, "attempt_id", "attemptId"))
            or any(value != binding.native_job_id for value in _message_ids(message, payload, "native_job_id", "nativeJobId"))
        ):
            return {"action": "refused", "reason": "stale_dispatch", "dispatch_id": dispatch_id}
        effect = {"action": "recorded", "dispatch_id": dispatch_id, "pass_id": binding.pass_id, "message": dict(message)}
        if kind == "question":
            managed_status = payload.get("kind") == "managed_pass_status"
            if not allow_auto_reply:
                effect["action"] = "needs_guidance"
                if self.answer_question is not None or managed_status:
                    effect["reason"] = "atomic_reply_unavailable"
                return effect
            if self.answer_question is not None:
                answer = self.answer_question(message, binding)
            elif managed_status:
                answer = f"WorkBay pass {binding.pass_id} reports {binding.native_outcome or 'no native outcome yet'}."
            else:
                answer = None
            if not isinstance(answer, str) or not answer.strip():
                return {**effect, "action": "needs_guidance"}
            effect["answer"] = answer
        return effect

    def process_delivery(self, delivery: Mapping[str, Any]) -> dict[str, Any]:
        with self._locked() as journal:
            return self._process_delivery(delivery, identifier(delivery.get("run_id")), self._bindings(), journal)

    def _process_delivery(
        self, delivery: Mapping[str, Any], run_id: str, bindings: Mapping[str, DispatchBinding], journal: _Journal,
        *, ledger: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        delivery_id = identifier(delivery.get("delivery_id"))
        if delivery.get("run_id") != run_id:
            return {"delivery_id": delivery_id, "action": "refused", "reason": "foreign_run"}
        host = identifier(delivery.get("orca_host_id"))
        ack_mode = delivery.get("ack_mode", "explicit_ack")
        if ack_mode not in ("explicit_ack", "consume_retry"):
            raise OrcaRuntimeError("invalid_delivery", "unknown delivery acknowledgement mode")
        messages = delivery.get("messages", [{"id": delivery_id, **delivery}])
        indexed = _indexed_messages(messages)
        fingerprint = request_id("delivery", run_id, host, messages)
        if ledger is None:
            ledger = _read_delivery_ledger(journal)
        batch = ledger.setdefault(delivery_id, {"fingerprint": fingerprint, "effects": {}})
        if batch["fingerprint"] != fingerprint:
            raise OrcaRuntimeError("delivery_identity_mismatch", "the delivery ID was replayed with different mail")
        if batch.get("acknowledged") is True:
            return {"delivery_id": delivery_id, "action": "replayed"}

        batch.setdefault("observed_delivery", {
            "delivery_id": delivery_id, "run_id": run_id, "orca_host_id": host, "ack_mode": ack_mode,
            "messages": messages,
        })
        ack_request = {"run_id": run_id, "orca_host_id": host, "ack_mode": ack_mode, "message_ids": list(indexed)}
        if "ack_request" not in batch:
            self._record_delivery_effects(delivery_id, indexed, run_id, host, bindings, ledger, journal)
            effects = batch["effects"]
            results = _delivery_results(effects, indexed)
            if any(result["action"] == "needs_guidance" for result in results):
                return {"delivery_id": delivery_id, "action": "held_for_guidance", "effects": results}
            # Once this intent is durable, recover it even if the next peek is empty.
            batch["ack_request"] = ack_request
            if ack_mode == "consume_retry" and all(
                effects[mid].get("reply_enqueued") is True or _has_resolved_answer_conflict(message, effects[mid])
                for mid, message in indexed.items()
            ):
                # Orca already marked these questions read, so a consume could take unrelated mail.
                batch["consume_skipped"] = True
            journal.write("deliveries.json", ledger)
        elif batch["ack_request"] != ack_request:
            raise OrcaRuntimeError("delivery_identity_mismatch", "the delivery acknowledgement request changed")
        return self._finish_delivery_ack(delivery_id, indexed, bindings, ledger, journal)

    def _external_question_reply(
        self, message_id: str, message: Mapping[str, Any], run_id: str, host: str,
    ) -> dict[str, Any] | None:
        try:
            recipient = identifier(message.get("from_handle"))
        except OrcaRuntimeError:
            return None
        answer = self.client.find_question_answer(run_id, message_id, expected_host=host, recipient_handle=recipient)
        if answer is None:
            return None
        return {"result": {"action": "resolved_external_answer", "answer_message_id": answer["id"]}, "reply_enqueued": True}

    def _resolve_held_question(
        self, message_id: str, held: Mapping[str, Any], run_id: str, host: str, bindings: Mapping[str, DispatchBinding],
        journal: _Journal,
    ) -> dict[str, Any] | None:
        dispatch_id = held["dispatch_id"]
        binding = bindings.get(dispatch_id)
        if binding is None or (binding.run_id, binding.orca_host_id, binding.pass_id) != (run_id, host, held["pass_id"]):
            return None
        resolution = self._external_question_reply(message_id, held["message"], run_id, host)
        if resolution is not None:
            return resolution
        if binding.lifecycle_phase == "settled" and (
            _has_settlement_receipt(binding, journal, journal.read("operations.json").get("published", {}))
            or self.client.is_dispatch_completed(
                run_id, task_id=binding.orca_task_id, dispatch_id=dispatch_id,
                assignee_handle=binding.assignee_handle, orca_host_id=host,
            )
        ):
            return {"result": {"action": "resolved_dispatch_settled", "dispatch_id": dispatch_id}}
        return None

    def _record_delivery_effects(
        self, delivery_id: str, messages: Mapping[str, dict[str, Any]], run_id: str, host: str,
        bindings: Mapping[str, DispatchBinding], ledger: dict[str, Any], journal: _Journal,
        *, recover_replies: bool = False, allow_capped_absence: bool = False, require_atomic_reply: bool = False,
    ) -> None:
        effects = ledger[delivery_id]["effects"]
        allow_auto_reply = not require_atomic_reply or self.client.atomic_question_replies
        for message_id, message in messages.items():
            previous = effects.get(message_id)
            if previous is not None:
                result = previous["result"]
                if not allow_auto_reply and previous.get("reply_enqueued") is not True and result.get("answer") is not None:
                    # A journal from an earlier coordinator may already contain an unsatisfied reply intent.
                    del result["answer"]
                    result.update(action="needs_guidance", reason="atomic_reply_unavailable")
                if result["action"] != "needs_guidance":
                    continue
                resolution = self._resolve_held_question(message_id, result, run_id, host, bindings, journal)
                if resolution is not None:
                    if previous.get("answer_conflict_observed") is True or result.get("reason") == "answer_conflict":
                        resolution["answer_conflict_observed"] = True
                    effects[message_id] = resolution
                    continue
                if result.get("reason") == "answer_conflict":
                    # Preserve the hold until an authoritative resolution is available.
                    continue
            effect = self._message_effect(message, run_id, host, bindings, allow_auto_reply=allow_auto_reply)
            if previous is None or effect["action"] == "recorded":
                effects[message_id] = {"result": effect}
            elif effect.get("reason") == "atomic_reply_unavailable":
                previous["result"]["reason"] = effect["reason"]

        journal.write("deliveries.json", ledger)
        for message_id in messages:
            effect = effects[message_id]
            result = effect["result"]
            answer = result.get("answer")
            if answer is not None and effect.get("reply_enqueued") is not True:
                recovering = (
                    recover_replies or effect.get("reply_requested") is True
                    or _possible_question_replay(messages[message_id], ledger, journal)
                )
                effect["reply_requested"] = True
                journal.write("deliveries.json", ledger)
                operation = request_id("reply", run_id, host, result["dispatch_id"], message_id)
                try:
                    self.client.reply_to_question(
                        run_id, message_id=message_id, body=answer, operation_id=operation,
                        recovering=recovering, orca_host_id=host, recipient_handle=result["message"]["from_handle"],
                        allow_capped_absence=allow_capped_absence, require_atomic_reply=require_atomic_reply,
                        question_message=messages[message_id],
                    )
                except OrcaRuntimeError as exc:
                    if exc.code == "answer_conflict":
                        result.pop("answer", None)
                        result.update(action="needs_guidance", reason=exc.code)
                        effect["answer_conflict_observed"] = True
                        journal.write("deliveries.json", ledger)
                    raise
                effect["reply_enqueued"] = True
                journal.write("deliveries.json", ledger)

    def _finish_delivery_ack(
        self, delivery_id: str, messages: Mapping[str, dict[str, Any]], bindings: Mapping[str, DispatchBinding],
        ledger: dict[str, Any], journal: _Journal,
    ) -> dict[str, Any]:
        batch = ledger[delivery_id]
        ack = batch["ack_request"]
        message_ids = ack["message_ids"]
        expected_ids = set(message_ids)
        effects = batch["effects"]
        replied_ids = {mid for mid, effect in effects.items() if effect.get("reply_enqueued") is True}
        conflict_settled_ids = {
            mid for mid, effect in effects.items() if _has_resolved_answer_conflict(messages.get(mid, {}), effect)
        }
        covered_ids = replied_ids | conflict_settled_ids
        consume = ack["ack_mode"] == "consume_retry"
        freshly_consumed = False
        # An older ack intent may already have consumed concurrent mail even when all peeked messages were read.
        if "consumed_messages" not in batch and (not consume or batch.get("consume_skipped") is not True):
            # A late reply can leave an empty consume receipt. Validate message coverage below.
            reply = self.client.ack_delivery(
                delivery_id, run_id=ack["run_id"], orca_host_id=ack["orca_host_id"], ack_mode=ack["ack_mode"],
            )
            if consume:
                # Preserve newly consumed mail before attempting any effect or reply for it.
                batch["consumed_messages"] = reply["consumed_messages"]
                journal.write("deliveries.json", ledger)
                freshly_consumed = reply.get("freshly_consumed") is True

        consumed = _indexed_messages(batch.get("consumed_messages", [])) if consume else {}
        missing_ids = expected_ids - consumed.keys() - covered_ids
        if consume and missing_ids:
            for message_id, message in messages.items():
                if message_id not in missing_ids or message.get("type") != "question":
                    continue
                resolution = self._external_question_reply(message_id, message, ack["run_id"], ack["orca_host_id"])
                if resolution is not None:
                    effects[message_id] = resolution
                    replied_ids.add(message_id)
                    covered_ids.add(message_id)
                    journal.write("deliveries.json", ledger)

        extra = {message_id: message for message_id, message in consumed.items() if message_id not in expected_ids}
        if extra:
            self._record_delivery_effects(
                delivery_id, extra, ack["run_id"], ack["orca_host_id"], bindings, ledger, journal,
                recover_replies=True, allow_capped_absence=freshly_consumed, require_atomic_reply=True,
            )
            replied_ids.update(mid for mid in extra if effects[mid].get("reply_enqueued") is True)
        results = _delivery_results(effects, [*message_ids, *extra])
        if consume:
            if any(result["action"] == "needs_guidance" for result in results):
                batch["consumed_held_for_guidance"] = True
                journal.write("deliveries.json", ledger)
                return {"delivery_id": delivery_id, "action": "held_for_guidance", "effects": results}
            if missing_ids - covered_ids:
                raise OrcaRuntimeError("delivery_ack_unconfirmed", "consuming check omitted unread messages observed in the peek")

        digest = {
            "fingerprint": batch["fingerprint"], "acknowledged": True, "effect_count": len(effects),
            "acknowledged_at": time.time_ns(), "replied_ids": sorted(replied_ids),
        }
        reply_times = [
            created_at for mid in replied_ids
            if (created_at := _created_at_utc(messages.get(mid, consumed.get(mid, {})).get("created_at"))) is not None
        ]
        if reply_times and len(reply_times) == len(replied_ids):
            digest["latest_reply_created_at"] = max(reply_times)
        ledger[delivery_id] = digest
        _compact_deliveries(ledger, journal)
        journal.write("deliveries.json", ledger)
        return {"delivery_id": delivery_id, "action": "processed", "effects": results}

    def reconcile_dispatch(self, binding: DispatchBinding) -> dict[str, Any]:
        with self._locked() as journal:
            operations = journal.read("operations.json")
            return self._reconcile_dispatch(binding, operations, journal, admission_blocked=self._disk_preflight() is not None)

    def _recover_prepared_submission(
        self, binding: DispatchBinding, operations: dict[str, Any], *, admission_blocked: bool,
    ) -> dict[str, Any]:
        trace = {"dispatch_id": binding.dispatch_id, "pass_id": binding.pass_id}
        if admission_blocked:
            return {**trace, "action": "prepared_admission_deferred", "reason": "admission_blocked"}
        operation = request_id("dispatch", binding.run_id, binding.orca_task_id, binding.attempt_id)
        ticket = operations.get("admissions", {}).get(operation)
        settings = binding.execution_settings
        native = {key: getattr(binding, key) for key in _NATIVE_IDENTITY_FIELDS}
        if settings is None or settings.backend not in derive_remote_offload_backends():
            raise OrcaBindingRefusal("remote_backend_required", "prepared binding requires its recorded off-box settings")
        if ticket is None or any(ticket.get(key) != value for key, value in {
            "dispatch_id": binding.dispatch_id, "run_id": binding.run_id, "task_id": binding.orca_task_id,
            "terminal_handle": binding.assignee_handle, "identity": native, "settings": asdict(settings),
        }.items()):
            return {**trace, "action": "prepared_admission_deferred", "reason": "admission_ticket_unverifiable"}
        if self.admission_check is not None and self.admission_check(ticket) is not True:
            return {**trace, "action": "prepared_admission_deferred", "reason": "admission_check_refused"}
        self.client.require_active_dispatch(
            binding.run_id, task_id=binding.orca_task_id, dispatch_id=binding.dispatch_id,
            assignee_handle=binding.assignee_handle, orca_host_id=binding.orca_host_id,
        )
        self._validate_native_request(native, ticket["owned_paths"])
        recovered = submit_managed_dispatch(
            self.store, binding.identity, **asdict(settings), run_pass_fn=self.run_pass_fn, await_pass_fn=self.await_pass_fn,
            resolve_lane_fn=self.resolve_lane_fn,
        )
        return {**trace, "action": "recovered_prepared_submission", "native_outcome": recovered.binding.native_outcome}

    def _reconcile_dispatch(
        self, binding: DispatchBinding, operations: dict[str, Any], journal: _Journal, *, admission_blocked: bool = False,
    ) -> dict[str, Any]:
        trace = {"dispatch_id": binding.dispatch_id, "pass_id": binding.pass_id}
        publication = _publication_file(binding.dispatch_id)
        if binding.lifecycle_phase == "settled" and _has_settlement_receipt(binding, journal, operations.get("published", {})):
            if _release_admissions(operations, {binding.dispatch_id}):
                journal.write("operations.json", operations)
            return {**trace, "action": "settled"}
        result = read_managed_dispatch(
            self.store, binding.dispatch_id, expected_identity=binding.identity, await_pass_fn=self.await_pass_fn,
        )
        binding = result.binding
        if binding.lifecycle_phase == "prepared" and result.reason == "native_pass_not_found":
            return self._recover_prepared_submission(binding, operations, admission_blocked=admission_blocked)

        observation = self.client.observe_dispatch(binding.dispatch_id, host_probe=self.host_probe)
        if observation["liveness"] == "unverifiable":
            return {**trace, **observation, "action": "held_unverifiable", "reason": result.reason}
        if observation["liveness"] != "exited" or not result.accepted_for_settlement:
            return {**trace, **observation, "action": "awaiting_native_acceptance", "reason": result.reason}

        settlement = settle_managed_dispatch(self.store, binding.dispatch_id, expected_identity=binding.identity)
        if settlement.settlement_payload.get("product_accepted") is not True:
            return {**trace, **observation, "action": "awaiting_native_acceptance"}
        self.client.send_settlement(
            binding.run_id, task_id=binding.orca_task_id, dispatch_id=binding.dispatch_id,
            payload=settlement.settlement_payload, assignee_handle=binding.assignee_handle, orca_host_id=binding.orca_host_id,
        )
        journal.write(publication, {"pass_id": binding.pass_id})
        if _release_admissions(operations, {binding.dispatch_id}):
            journal.write("operations.json", operations)
        return {**trace, **observation, "action": "settled"}

    def _validate_native_request(self, native: dict[str, Any], paths: Iterable[str]) -> None:
        task_ref = identifier(native["task_ref"])
        lane_id = identifier(native["lane_id"])
        authority = self.resolve_lane_fn(task_ref, lane_id)
        if not isinstance(authority, NativeLaneAuthority) or any(
            native.get(field.name) != getattr(authority, field.name)
            for field in fields(NativeLaneAuthority) if field.name != "runtime_scope"
        ):
            raise OrcaBindingRefusal("native_lane_identity_mismatch", "the packet differs from the registered native lane")
        try:
            registered = _path_roots(self.owned_paths_fn(task_ref, lane_id))
        except (KeyError, ValueError, RuntimeError) as exc:
            raise OrcaBindingRefusal("owned_paths_unavailable", "could not prove native lane ownership") from exc
        if _path_roots(paths) != registered:
            raise OrcaBindingRefusal("owned_paths_mismatch", "the Orca declaration differs from the native lane manifest")

    def _prepare(self, task: dict[str, Any], run_id: str) -> dict[str, Any]:
        # Orca's --ready result is authoritative. Dependency-ready rows may still have a stored pending status.
        if task.get("run_id", run_id) != run_id or task.get("status", "ready") not in ("ready", "pending"):
            raise OrcaBindingRefusal("invalid_managed_task", "expected a ready task from the selected run")
        try:
            packet = decode_json_object(task["spec"])["workbay"]
            identity = packet["identity"]
            if not isinstance(identity, dict) or identity.keys() != _NATIVE_IDENTITY_FIELDS:
                raise OrcaBindingRefusal("invalid_managed_task", "managed spec must supply the native identity fields")
            identifier(identity["attempt_id"])
            identifier(identity["budget_ref"])
            for key in ("context_packet_sha256", "transport_sha256"):
                if not isinstance(identity[key], str) or not re.fullmatch(r"[0-9a-f]{64}", identity[key]):
                    raise OrcaBindingRefusal("invalid_managed_task", "expected SHA-256 digests for packet and transport")
            settings = ExecutionSettings(**packet["execution_settings"])
            if settings.backend not in derive_remote_offload_backends():
                raise OrcaBindingRefusal("remote_backend_required", "managed execution requires an off-box backend")
            paths = _path_roots(packet["owned_paths"])
            terminal_handle = identifier(packet["terminal_handle"])
        except (TypeError, ValueError, KeyError, RecursionError) as exc:
            raise OrcaBindingRefusal("invalid_managed_task", "ready task has no valid WorkBay managed spec") from exc
        self._validate_native_request(identity, paths)
        return {"task_id": identifier(task.get("id")), "run_id": run_id, "terminal_handle": terminal_handle,
                "owned_paths": paths, "identity": identity, "settings": asdict(settings)}

    def _admit(
        self, operation: str, ticket: dict[str, Any], operations: dict[str, Any], journal: _Journal,
    ) -> DispatchBinding:
        native = ticket["identity"]
        self._validate_native_request(native, ticket["owned_paths"])
        settings = ExecutionSettings(**ticket["settings"])
        if settings.backend not in derive_remote_offload_backends():
            raise OrcaBindingRefusal("remote_backend_required", "managed execution requires an off-box backend")
        recovering = ticket.get("dispatch_requested") is True
        ticket["dispatch_requested"] = True
        journal.write("operations.json", operations)
        receipt = self.client.dispatch_command(
            ticket["task_id"], terminal_handle=ticket["terminal_handle"], run_id=ticket["run_id"],
            operation_id=operation, recovering=recovering, expected_dispatch_id=ticket.get("dispatch_id"),
            orca_host_id=ticket.get("orca_host_id"),
        )
        dispatch = receipt["dispatch"]
        identity = DispatchIdentity(
            **native, orca_host_id=receipt["orca_host_id"], run_id=dispatch["run_id"], orca_task_id=dispatch["task_id"],
            dispatch_id=identifier(dispatch["id"]), assignee_handle=dispatch["assignee_handle"], settings_hash=settings.digest,
        )
        if ticket.get("dispatch_id", identity.dispatch_id) != identity.dispatch_id:
            raise OrcaRuntimeError("dispatch_request_mismatch", "the Orca request returned a different dispatch")
        ticket["dispatch_id"] = identity.dispatch_id
        ticket["orca_host_id"] = identity.orca_host_id
        journal.write("operations.json", operations)
        self.client.require_active_dispatch(
            identity.run_id, task_id=identity.orca_task_id, dispatch_id=identity.dispatch_id,
            assignee_handle=identity.assignee_handle, orca_host_id=identity.orca_host_id,
        )
        return submit_managed_dispatch(
            self.store, identity, **asdict(settings), run_pass_fn=self.run_pass_fn, await_pass_fn=self.await_pass_fn,
            resolve_lane_fn=self.resolve_lane_fn,
        ).binding

    def _disk_preflight(self) -> dict[str, Any] | None:
        if self.disk_probe is None:
            return None
        try:
            free, scratch = self.disk_probe()
            decision = evaluate_disk_headroom_preflight(vm_free_bytes=free, tmp_scratch_bytes=scratch)
        except (OrcaBindingRefusal, OSError, ValueError, TypeError, RecursionError, subprocess.SubprocessError) as exc:
            return {"reason": "disk_observation_unavailable", "detail": type(exc).__name__}
        if decision.reason == DISK_OBSERVATION_INVALID:
            return {"reason": "disk_observation_unavailable", "detail": decision.detail}
        return None if decision.admitted else {"reason": decision.reason, "detail": decision.detail}

    def run_once(self, run_id: str) -> dict[str, Any]:
        run_id = identifier(run_id)
        summary: dict[str, Any] = {
            "run_id": run_id, "reconciled": [], "deliveries": [], "admissions": [], "errors": [], "admission_blockers": [],
        }
        try:
            with self._locked() as journal:
                self._run_cycle(run_id, summary, journal)
        except _EXPECTED_ERRORS as exc:
            summary["errors"].append(_problem(exc))
        return {"ok": not summary["errors"], **summary}

    def _run_cycle(self, run_id: str, summary: dict[str, Any], journal: _Journal) -> None:
        errors = summary["errors"]
        blockers = summary["admission_blockers"]
        disk_hold = self._disk_preflight()
        if disk_hold is not None:
            blockers.append(disk_hold)
            if disk_hold["reason"] == "disk_observation_unavailable":
                errors.append(disk_hold)
        operations = journal.read("operations.json")
        bindings = self._bindings()
        tickets = operations.setdefault("admissions", {})
        # Keep durable publication receipts with their individual dispatches.
        # Migrate the old map before dropping it so restarts retain replay proof.
        legacy = operations.pop("published", {})
        published = set()
        for binding in bindings.values():
            if binding.lifecycle_phase != "settled":
                continue
            publication = _publication_file(binding.dispatch_id)
            if legacy.get(binding.dispatch_id) == binding.pass_id:
                journal.write(publication, {"pass_id": binding.pass_id})
                published.add(binding.dispatch_id)
            elif journal.read(publication).get("pass_id") == binding.pass_id:
                published.add(binding.dispatch_id)
        if _release_admissions(operations, published) or legacy:
            journal.write("operations.json", operations)
        _reclaim_published_host_exits(journal, bindings, published)
        for binding in bindings.values():
            if self.stop_requested():
                return
            if binding.run_id != run_id or binding.dispatch_id in published:
                continue
            try:
                result = self._reconcile_dispatch(binding, operations, journal, admission_blocked=disk_hold is not None)
                summary["reconciled"].append(result)
                if result["action"] == "settled":
                    published.add(binding.dispatch_id)
            except _EXPECTED_ERRORS as exc:
                errors.append({"dispatch_id": binding.dispatch_id, **_problem(exc)})

        if self.stop_requested():
            return
        # Reload native facts before validating mail. A completion message never
        # supplies evidence to the WorkBay pass or triggers a new pass.
        bindings = self._bindings()
        if not self._process_inbox(run_id, bindings, summary, journal) or blockers or self.stop_requested():
            return

        tracked = {ticket.get("dispatch_id") for ticket in tickets.values()}
        active = [ticket["owned_paths"] for ticket in tickets.values()]
        # An imported unsettled binding without a persisted ownership snapshot
        # conservatively reserves the repository until its settlement is proven.
        if any(binding.dispatch_id not in tracked and binding.dispatch_id not in published
               for binding in bindings.values()):
            active.append((".",))

        for operation, ticket in tickets.items():
            if self.stop_requested():
                return
            if ticket["run_id"] == run_id and ticket.get("dispatch_id") not in bindings:
                self._record_admission(operation, ticket, operations, journal, summary)

        for task in self.client.list_ready_tasks(run_id):
            if self.stop_requested():
                return
            try:
                ticket = self._prepare(task, run_id)
            except _EXPECTED_ERRORS as exc:
                summary["admissions"].append({"task_id": task.get("id"), "action": "refused", **_problem(exc)})
                continue
            task_id = ticket["task_id"]
            operation = request_id("dispatch", run_id, task_id, ticket["identity"]["attempt_id"])
            if any(other["run_id"] == run_id and other["task_id"] == task_id for other in tickets.values()) or any(
                binding.run_id == run_id and binding.orca_task_id == task_id
                and (binding.attempt_id == ticket["identity"]["attempt_id"] or binding.dispatch_id not in published)
                for binding in bindings.values()
            ):
                summary["admissions"].append({"task_id": task_id, "action": "already_bound"})
                continue
            if has_path_conflict(ticket["owned_paths"], active):
                summary["admissions"].append({"task_id": task_id, "action": "path_conflict"})
                continue
            if any(other["terminal_handle"] == ticket["terminal_handle"] for other in tickets.values()):
                summary["admissions"].append({"task_id": task_id, "action": "terminal_in_use"})
                continue
            if self._record_admission(operation, ticket, operations, journal, summary):
                active.append(ticket["owned_paths"])

    def _process_inbox(
        self, run_id: str, bindings: Mapping[str, DispatchBinding], summary: dict[str, Any], journal: _Journal,
    ) -> bool:
        ledger = _read_delivery_ledger(journal)

        def record(delivery: Mapping[str, Any]) -> bool:
            if self.stop_requested():
                return False
            try:
                result = self._process_delivery(delivery, run_id, bindings, journal, ledger=ledger)
            except _EXPECTED_ERRORS as exc:
                summary["errors"].append({"delivery_id": delivery.get("delivery_id"), **_problem(exc)})
                return False
            summary["deliveries"].append(result)
            if result["action"] in ("processed", "replayed"):
                return True
            summary["admission_blockers"].append({"reason": "delivery_held", "delivery_id": result["delivery_id"]})
            return False

        # Retry persisted reads before a new peek. A consumed batch may be absent
        # from that peek, and concurrent arrivals can change a synthetic batch ID.
        for batch in list(ledger.values()):
            pending = batch.get("observed_delivery")
            if pending is not None and pending["run_id"] == run_id and not record(pending):
                return False
        return all(record(delivery) for delivery in self.client.check_deliveries(run_id))

    def _record_admission(
        self, operation: str, ticket: dict[str, Any], operations: dict[str, Any], journal: _Journal, summary: dict[str, Any],
    ) -> bool:
        if self.admission_check is not None and self.admission_check(ticket) is not True:
            summary["admissions"].append({"task_id": ticket["task_id"], "action": "admission_deferred"})
            return False
        operations["admissions"][operation] = ticket
        try:
            binding = self._admit(operation, ticket, operations, journal)
        except _EXPECTED_ERRORS as exc:
            summary["errors"].append({"task_id": ticket["task_id"], "request_id": operation, **_problem(exc)})
        else:
            summary["admissions"].append({
                "task_id": ticket["task_id"], "action": "bound", "dispatch_id": binding.dispatch_id,
                "pass_id": binding.pass_id, "native_outcome": binding.native_outcome, "carrier_kind": binding.carrier_kind,
            })
        return True


def _disk_snapshot(workspace: Path, scratch: Path, *, timeout_s: float = 5.0, create_private: bool = False) -> tuple[int, int]:
    if isinstance(timeout_s, bool) or not math.isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError("disk observation timeout must be positive and finite")  # noqa: TRY003
    deadline = time.monotonic() + timeout_s
    hardlinks = set()

    def check_deadline() -> None:
        if time.monotonic() >= deadline:
            raise TimeoutError(errno.ETIMEDOUT, "scratch scan exceeded its deadline")

    def allocated_blocks(directory_fd: int) -> int:
        check_deadline()
        blocks = os.fstat(directory_fd).st_blocks
        with os.scandir(directory_fd) as entries:
            for entry in entries:
                check_deadline()
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode):
                    child = os.open(entry.name, _DIRECTORY_FLAGS, dir_fd=directory_fd)
                    try:
                        blocks += allocated_blocks(child)
                    finally:
                        os.close(child)
                elif info.st_nlink == 1 or (info.st_dev, info.st_ino) not in hardlinks:
                    blocks += info.st_blocks
                    if info.st_nlink > 1:
                        hardlinks.add((info.st_dev, info.st_ino))
        check_deadline()
        return blocks

    with ExitStack() as stack:
        parent_fd = None
        if create_private:
            parent_fd = os.open(scratch.parent, _DIRECTORY_FLAGS)
            stack.callback(os.close, parent_fd)
            _private(parent_fd, directory=True)
            with suppress(FileExistsError):
                os.mkdir(scratch.name, mode=0o700, dir_fd=parent_fd)
        root_fd = os.open(scratch.name if create_private else scratch, _DIRECTORY_FLAGS, dir_fd=parent_fd)
        stack.callback(os.close, root_fd)
        if create_private:
            _private(root_fd, directory=True)
        elif os.fstat(root_fd).st_uid != os.geteuid():
            raise PermissionError(errno.EACCES, "scratch directory must belong to the service user")
        blocks = allocated_blocks(root_fd)
        free = shutil.disk_usage(workspace).free
        check_deadline()
        return free, blocks * 512  # st_blocks counts 512-byte sectors.


def _read_host_job_record(directory: int, name: str) -> dict[str, Any]:
    fd = os.open(name, os.O_RDONLY | _FILE_FLAGS, dir_fd=directory)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        limit = 16384
        # Native receipts inherit their writer's umask inside the private job directory.
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid() or info.st_size > limit:
            raise PermissionError(errno.EACCES, "expected an owner-controlled execution-host job record")
        return decode_json_object(stream.read(limit + 1).decode("utf-8"))


def _job_unit_matches(unit: object, job_id: str) -> bool:
    return isinstance(unit, str) and re.fullmatch(rf"(?:workbay|grok)-lane-[A-Za-z0-9_.-]+-job-{job_id}\.service", unit) is not None


def _job_attempt_matches(binding: DispatchBinding, job_id: str, attempt: object) -> bool:
    return (
        type(attempt) is int and attempt >= 0
        and job_id == job_id_for(binding.task_ref, binding.lane_id, binding.pass_id, attempt)
    )


def _has_exit_code(rc: object) -> bool:
    return type(rc) is int and 0 <= rc <= 255


def _observe_host_job(agent_root: Path, binding: DispatchBinding, job_id: str) -> tuple[str, str | None]:
    with ExitStack() as stack:
        directory = None
        for path in (agent_root, ".jobs"):
            directory = os.open(path, _DIRECTORY_FLAGS, dir_fd=directory)
            stack.callback(os.close, directory)
            info = os.fstat(directory)
            if info.st_uid != os.geteuid() or info.st_mode & 0o022:
                return "unverifiable", None
        directory = os.open(job_id, _DIRECTORY_FLAGS, dir_fd=directory)
        stack.callback(os.close, directory)
        _private(directory, directory=True)
        try:
            state = _read_host_job_record(directory, "state.json")
            unit = state.get("unit")
            if not _job_attempt_matches(binding, job_id, state.get("attempt")) or not _job_unit_matches(unit, job_id):
                return "unverifiable", None
            liveness = _observe_job_unit(unit)
            if liveness == "exited":
                receipt = _read_host_job_record(directory, "done.json")
                if receipt.get("job_id") != job_id or not _has_exit_code(receipt.get("rc")):
                    return "unverifiable", None
        except FileNotFoundError:
            return "unverifiable", None
        return liveness, unit


def _no_live_job_units(job_id: str) -> bool:
    result = subprocess.run(  # noqa: S603 - Fixed read-only command and a validated native job ID.
        ["/usr/bin/systemctl", "--user", "list-units", "--no-pager", "--plain", "--no-legend",
         "--state=active,activating,reloading,deactivating", "--", f"*job-{job_id}.service"],
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=5, check=False,
    )
    return result.returncode == 0 and not result.stdout.strip()


def _terminal_ledger_unit(binding: DispatchBinding, job_id: str) -> tuple[str, bool] | None:
    native_dir = api.get_runtime_config().state_dir
    record = RemoteJobLedger(native_dir / "remote-jobs").read_job(job_id)
    spec, stage = record.get("spec"), record.get("stage")
    if (
        not isinstance(spec, dict)
        or (spec.get("job_id"), spec.get("task_ref"), spec.get("lane_id"), spec.get("pass_id"))
        != (job_id, binding.task_ref, binding.lane_id, binding.pass_id)
        or not _job_attempt_matches(binding, job_id, spec.get("attempt"))
        or stage not in ("done", "completed") or not _has_exit_code(record.get("rc"))
        or record.get("remote_state") == "lost"
        or record.get("submit_state") in ("before_send", "admission_refused", "refused")
        or RemoteJobLedger.before_send_reclaimed(record) or RemoteJobLedger.before_send_owner_closed(record)
    ):
        return None
    unit = record.get("unit")
    if _job_unit_matches(unit, job_id):
        return unit, False
    branch = spec.get("branch")
    if unit is not None or stage != "completed" or not isinstance(branch, str) or not branch:
        return None
    # A lost submit response can leave a completed ledger entry without a unit.
    # Check all matching live units before using the native cleanup unit name.
    if not _no_live_job_units(job_id):
        return None
    return f"workbay-lane-{lane_key_for_branch(branch)}-job-{job_id}.service", True


def _make_native_host_probe(store: DispatchBindingStore, *, state_dir: Path | None = None) -> Callable[[str], str]:
    """Observe the exact detached job under the VM agent root and user manager."""
    agent_root = Path.home() / os.getenv("WORKBAY_REMOTE_AGENT_ROOT", "workbay-sandbox")
    receipt_dir = state_dir if state_dir is not None else store.directory.parent

    def observe(dispatch_id: str) -> str:
        try:
            with store.locked(dispatch_id) as record:
                binding = record.load()
            job_id = binding.native_job_id if binding is not None else None
            if binding is None or job_id is None or not JOB_ID_RE.fullmatch(job_id):
                return "unverifiable"
            directory = os.open(receipt_dir, _DIRECTORY_FLAGS)
            try:
                _private(directory, directory=True)
                journal = _Journal(directory)
                filename = _host_exit_file(dispatch_id)
                identity = {"dispatch_id": dispatch_id, "job_id": job_id, "task_ref": binding.task_ref,
                            "lane_id": binding.lane_id, "pass_id": binding.pass_id}
                cached = journal.read(filename)
                # Older entries do not prove whether the unit name was inferred.
                unit_inferred = cached.pop("unit_inferred", True)
                unit = cached.get("unit")
                if cached == {**identity, "unit": unit} and _job_unit_matches(unit, job_id) and type(unit_inferred) is bool:
                    if unit_inferred and not _no_live_job_units(job_id):
                        return "unverifiable"
                    liveness = _observe_job_unit(unit)
                    if liveness in ("exited", "live"):
                        return liveness

                unit_inferred = False
                try:
                    liveness, unit = _observe_host_job(agent_root, binding, job_id)
                except FileNotFoundError:
                    terminal_unit = _terminal_ledger_unit(binding, job_id)
                    if terminal_unit is None:
                        return "unverifiable"
                    unit, unit_inferred = terminal_unit
                    liveness = _observe_job_unit(unit)
                if liveness == "exited":
                    journal.write(filename, {**identity, "unit": unit, "unit_inferred": unit_inferred})
                return liveness
            finally:
                os.close(directory)
        except (OrcaBindingRefusal, RemoteJobLedgerError, OSError, ValueError, RecursionError, subprocess.SubprocessError):
            return "unverifiable"

    return observe


def _observe_job_unit(unit: str) -> str:
    properties = "Id,LoadState,ActiveState,SubState,MainPID,ControlPID,ControlGroup"
    result = subprocess.run(  # noqa: S603 - Fixed read-only command and a checked exact native unit name.
        ["/usr/bin/systemctl", "--user", "show", "--no-pager", "--all", f"--property={properties}", "--", unit],
        stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=5, check=False,
    )
    if result.returncode not in (0, 4):
        return "unverifiable"
    lines = result.stdout.splitlines()
    observed = dict(line.split("=", 1) for line in lines)
    if observed.keys() != set(properties.split(",")) or len(observed) != len(lines) or observed["Id"] != unit:
        return "unverifiable"
    load, active, sub = observed["LoadState"], observed["ActiveState"], observed["SubState"]
    if result.returncode == 0 and load == "loaded" and active in ("active", "activating", "reloading", "deactivating"):
        return "live"
    if (
        (result.returncode == 0 or load == "not-found")
        and load in ("loaded", "not-found") and (active, sub) in (("inactive", "dead"), ("failed", "failed"))
        and observed["MainPID"] == observed["ControlPID"] == "0" and not observed["ControlGroup"]
    ):
        return "exited"
    return "unverifiable"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    for mode in ("run-once", "daemon"):
        command = modes.add_parser(mode)
        command.add_argument("--run-id", required=True)
        command.add_argument("--state-dir", required=True, type=Path)
        command.add_argument("--workspace-root", type=Path, default=Path(__file__).resolve().parents[2])
        command.add_argument("--environment", default=os.getenv("ORCA_ENVIRONMENT"))
        command.add_argument("--orca-bin", default=os.getenv("ORCA_CLI_COMMAND", "orca"))
        command.add_argument("--authority-host-id", default=os.getenv("WORKBAY_HANDOFF_AUTHORITY_HOST_ID"))
        command.add_argument("--scratch-dir", type=Path, default=os.getenv("WORKBAY_ORCA_SCRATCH_DIR") or None)
    daemon = modes.choices["daemon"]
    daemon.add_argument("--poll-seconds", type=float, default=10.0)
    daemon.add_argument("--max-cycles", type=int)
    args = parser.parse_args(argv)
    if args.mode == "daemon" and (
        not math.isfinite(args.poll_seconds) or args.poll_seconds <= 0
        or (args.max_cycles is not None and args.max_cycles <= 0)
    ):
        parser.error("poll interval and max cycles must be positive and finite")

    stop = Event()
    prior_handlers = {}

    def request_stop(signum: int, frame: Any) -> None:
        stop.set()

    try:
        host = socket.gethostname().split(".", 1)[0]
        writer = validate_single_writer_handoff(
            host_role="handoff_authority", writable_handoff_db=True, host_id=host, authority_host_id=args.authority_host_id,
        )
        if not writer.may_write_handoff_db:
            raise OrcaBindingRefusal(writer.reason or "handoff_authority_unidentified", writer.detail)
        config = api.RuntimeConfig.for_repo(args.workspace_root)
        if load_execution_mode(config.workspace_root) != "remote_only":
            raise OrcaBindingRefusal("remote_only_required", "the coordinator requires the remote_only WorkBay profile")
        with redirect_stdout(sys.stderr):
            api.configure_runtime(config)
        run_id = identifier(args.run_id)
        client = OrcaRuntimeClient(args.orca_bin, args.environment, coordinator_handle=os.getenv("ORCA_TERMINAL_HANDLE"))
        state_dir = args.state_dir.absolute()
        scratch_dir = args.scratch_dir if args.scratch_dir is not None else state_dir / "scratch"
        store = DispatchBindingStore(state_dir / "bindings")
        coordinator = Coordinator(
            client, store=store, state_dir=state_dir, stop_requested=stop.is_set,
            host_probe=_make_native_host_probe(store, state_dir=state_dir),
            disk_probe=lambda: _disk_snapshot(config.workspace_root, scratch_dir, create_private=args.scratch_dir is None),
        )
        if args.mode == "daemon":
            for sig in (signal.SIGTERM, signal.SIGINT):
                prior_handlers[sig] = signal.signal(sig, request_stop)
        cycles = 0
        while not stop.is_set():
            with redirect_stdout(sys.stderr):
                report = coordinator.run_once(run_id)
            print(json.dumps(report, sort_keys=True, allow_nan=False), flush=True)
            if args.mode == "run-once":
                return 0 if report["ok"] else 1
            cycles += 1
            if cycles == args.max_cycles or stop.wait(args.poll_seconds):
                break
    except _EXPECTED_ERRORS as exc:
        print(json.dumps({"ok": False, **_problem(exc)}, sort_keys=True), flush=True)
        return 1
    finally:
        for sig, handler in prior_handlers.items():
            signal.signal(sig, handler)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
