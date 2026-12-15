"""Bounded, non-interactive Orca CLI calls for the managed coordinator."""

from __future__ import annotations

import json
import math
import os
import re
import shutil
import subprocess
import sys
import uuid
from collections.abc import Callable, Iterable, Mapping
from datetime import UTC, datetime
from typing import Any

from workbay_orchestrator_mcp.orchestration.orca_managed import decode_json_object

CARRIER_KIND = "custom_argv_unsupervised"
_ORCA_ID = re.compile(r"[A-Za-z0-9_@][A-Za-z0-9_.:@+-]*")
_REPLY_RECOVERY_LIMIT = 200
_REPLY_TARGET_FIELDS = ("in_reply_to", "reply_to", "replyTo", "parent_id")
_REPLY_LINK_FIELDS = (*_REPLY_TARGET_FIELDS, "thread_id")
_REPLY_SENDER_FIELDS = ("from_handle", "sender_handle")
_REPLY_RECIPIENT_FIELDS = ("to_handle", "recipient_handle")
_DISPATCH_CREATOR_FIELDS = (
    "creator_handle", "creatorHandle", "from_handle", "fromHandle", "sender_handle", "senderHandle",
    "created_by_handle", "createdByHandle", "created_by_terminal_handle", "createdByTerminalHandle",
)
_TRANSIENT = {
    "runtime_timeout", "runtime_unavailable", "remote_runtime_unavailable",
    "runtime_not_ready", "check_connection_closed", "operation_unknown", "outcome_unknown",
}


class OrcaRuntimeError(RuntimeError):
    def __init__(self, code: str, detail: str, *, transient: bool = False) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail
        self.transient = transient


def identifier(value: object) -> str:
    if not isinstance(value, str) or not _ORCA_ID.fullmatch(value):
        raise OrcaRuntimeError("invalid_orca_id", "expected an Orca ID or handle")
    return value


def request_id(kind: str, *parts: Any) -> str:
    document = json.dumps(["workbay-orca", kind, *parts], sort_keys=True, allow_nan=False)
    return str(uuid.uuid5(uuid.NAMESPACE_URL, document))


def _rows(result: dict[str, Any], key: str) -> list[dict[str, Any]]:
    rows = result.get(key)
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise OrcaRuntimeError("invalid_orca_reply", f"expected a {key} array of objects")
    return rows


def _reply_targets_question(message: Mapping[str, Any], question_id: str, *, allow_thread_match: bool) -> bool:
    thread = message.get("thread_id")
    if thread is not None and (not isinstance(thread, str) or not _ORCA_ID.fullmatch(thread)):
        return False
    targets = [message[field] for field in _REPLY_TARGET_FIELDS if field in message]
    if targets:
        return all(target == question_id for target in targets)
    return allow_thread_match and thread == question_id


def _matches_handle_fields(
    row: Mapping[str, Any], fields: tuple[str, ...], expected: tuple[str, ...], *, required: bool,
) -> bool:
    handles = [row[field] for field in fields if field in row]
    if not handles:
        return not required
    return handles[0] in expected and all(handle == handles[0] for handle in handles)


def _is_inbound_status(row: Mapping[str, Any], coordinator_handles: tuple[str, ...]) -> bool:
    sender = row.get("from_handle")
    message_types = [row[field] for field in ("type", "kind") if field in row]
    # Ordinary worker traffic can share a root question's thread ID.
    return (
        bool(message_types) and all(kind == "status" for kind in message_types)
        and isinstance(sender, str) and _ORCA_ID.fullmatch(sender) is not None and sender not in coordinator_handles
        and _matches_handle_fields(row, _REPLY_SENDER_FIELDS, (sender,), required=True)
        and _matches_handle_fields(row, _REPLY_RECIPIENT_FIELDS, coordinator_handles, required=True)
        and row.keys().isdisjoint(_REPLY_TARGET_FIELDS)
    )


def _possibly_targets_question(
    row: Mapping[str, Any], question_id: str, thread_links: tuple[str, ...],
    recipient_handle: str, body: str, senders: tuple[str, ...], *, known_threads: frozenset[str] | None = None,
) -> bool:
    if _is_inbound_status(row, senders):
        return False
    targets = [row[field] for field in _REPLY_TARGET_FIELDS if field in row]
    if targets:
        target = targets[0]
        if isinstance(target, str) and _ORCA_ID.fullmatch(target) and all(value == target for value in targets):
            # Consistent explicit targets take precedence over thread or body matches.
            return target == question_id
    else:
        row_thread = row.get("thread_id")
        if (
            known_threads is not None and isinstance(row_thread, str)
            and _ORCA_ID.fullmatch(row_thread) is not None and row_thread not in known_threads
        ):
            # The public inbox can omit explicit targets. A distinct thread rules out this candidate.
            return False

    row_links = [row[field] for field in _REPLY_LINK_FIELDS if row.get(field) is not None]
    matches_recipient = any(row.get(field) == recipient_handle for field in _REPLY_RECIPIENT_FIELDS)
    if question_id in row_links or (matches_recipient and row.get("body") == body):
        return True
    # An ancestor link is shared by ordinary thread mail. Look for reply participants too.
    if not matches_recipient and not any(row.get(field) in senders for field in _REPLY_SENDER_FIELDS):
        return False
    return any(link in thread_links for link in row_links) or (
        matches_recipient and any(not isinstance(link, str) or not _ORCA_ID.fullmatch(link) for link in row_links)
    )


class OrcaRuntimeClient:
    def __init__(
        self,
        orca_bin: str,
        environment: str | None = None,
        timeout_s: float = 15.0,
        runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
        *,
        coordinator_handle: str | None = None,
        atomic_question_replies: bool = False,
    ) -> None:
        resolved = shutil.which(orca_bin) or orca_bin
        if sys.platform.startswith("linux") and "/usr/bin/orca" in (resolved, os.path.realpath(resolved)):
            raise OrcaRuntimeError("wrong_orca_executable", "/usr/bin/orca is the GNOME screen reader")
        if isinstance(timeout_s, bool) or not math.isfinite(timeout_s) or timeout_s <= 0:
            raise OrcaRuntimeError("invalid_orca_timeout", "Orca timeout must be positive and finite")
        if environment is not None and (not environment.strip() or environment.startswith("-")):
            raise OrcaRuntimeError("invalid_orca_environment", "Orca environment must name a saved runtime")
        self.orca_bin = resolved
        self.environment = environment
        self.timeout_s = timeout_s
        self.runner = runner
        self.coordinator_handle = identifier(coordinator_handle) if coordinator_handle is not None else None
        # Opt in only when the runtime enforces atomic replies for the targeted questions.
        self.atomic_question_replies = atomic_question_replies

    def _caller(self, flag: str) -> list[str]:
        return [flag, self.coordinator_handle] if self.coordinator_handle else []

    def _call(
        self, *args: str, input_text: str | None = None, expected_host: str | None = None,
    ) -> tuple[dict[str, Any], str | None]:
        argv = [self.orca_bin, *args, "--json"]
        if self.environment is not None:
            argv.extend(("--environment", self.environment))
        try:
            result = self.runner(
                argv, text=True, capture_output=True, timeout=self.timeout_s, check=False,
                **({"input": input_text} if input_text is not None else {"stdin": subprocess.DEVNULL}),
            )
        except subprocess.TimeoutExpired as exc:
            raise OrcaRuntimeError("orca_timeout", "Orca CLI call exceeded its deadline", transient=True) from exc
        except (OSError, UnicodeError) as exc:
            raise OrcaRuntimeError("orca_unavailable", "could not execute Orca", transient=True) from exc
        try:
            envelope = decode_json_object(result.stdout)
        except (TypeError, ValueError, RecursionError) as exc:
            raise OrcaRuntimeError("invalid_orca_reply", "expected one Orca JSON envelope", transient=True) from exc
        if result.returncode or envelope.get("ok") is not True:
            error = envelope.get("error")
            code = error.get("code") if isinstance(error, dict) else None
            if not isinstance(code, str) or not re.fullmatch(r"[a-z][a-z0-9_]*", code):
                code = "orca_command_failed"
            raise OrcaRuntimeError(code, "Orca did not confirm the command", transient=code in _TRANSIENT)
        reply = envelope.get("result")
        if not isinstance(reply, dict):
            raise OrcaRuntimeError("invalid_orca_reply", "expected an Orca result object")
        metadata = envelope.get("_meta")
        host = metadata.get("runtimeId") if isinstance(metadata, dict) else None
        if host is not None:
            host = identifier(host)
        if expected_host is not None and host != expected_host:
            raise OrcaRuntimeError("orca_host_mismatch", "reply is outside the dispatch's issuing runtime")
        return reply, host

    def list_ready_tasks(self, run_id: str, *, expected_host: str | None = None) -> list[dict[str, Any]]:
        reply, _ = self._call(
            "orchestration", "task-list", "--ready", "--run", identifier(run_id), "--full", expected_host=expected_host,
        )
        if reply.get("runId") != run_id:
            raise OrcaRuntimeError("orca_run_mismatch", "ready tasks belong to another run")
        return _rows(reply, "tasks")

    def check_deliveries(self, run_id: str) -> list[dict[str, Any]]:
        reply, host = self._call(
            "orchestration", "check", "--run", identifier(run_id), "--peek", "--full", *self._caller("--terminal"),
        )
        if reply.get("runId") != run_id:
            raise OrcaRuntimeError("orca_run_mismatch", "inbox belongs to another run")
        if reply.get("deliveryAcknowledged"):
            raise OrcaRuntimeError("explicit_delivery_unavailable", "Orca acknowledged mail during a read-only peek")
        if reply.get("cancelled") or reply.get("connectionLost") or reply.get("timedOut"):
            raise OrcaRuntimeError("orca_inbox_unavailable", "inbox observation was interrupted", transient=True)
        messages = _rows(reply, "messages")
        if not messages:
            return []
        host = identifier(host)
        delivery = reply.get("deliveryId")
        if delivery is None:
            delivery_id = request_id("peek-batch", host, run_id, [identifier(message.get("id")) for message in messages])
            ack_mode = "consume_retry"
        else:
            delivery_id = identifier(delivery)
            ack_mode = "explicit_ack"
        return [{"delivery_id": delivery_id, "ack_mode": ack_mode, "run_id": run_id,
                 "orca_host_id": host, "messages": messages}]

    def ack_delivery(
        self, delivery_id: str, *, run_id: str, orca_host_id: str, ack_mode: str = "explicit_ack",
        expected_message_ids: Iterable[str] = (),
    ) -> dict[str, Any]:
        delivery_id = identifier(delivery_id)
        operation = request_id("ack", orca_host_id, run_id, delivery_id)
        if ack_mode == "consume_retry":
            expected_ids = {identifier(message_id) for message_id in expected_message_ids}
            reply, _ = self._call(
                "orchestration", "check", "--run", identifier(run_id), "--retry-request", operation, "--full",
                *self._caller("--terminal"), expected_host=orca_host_id,
            )
            if (
                reply.get("runId") != run_id
                or reply.get("cancelled") or reply.get("connectionLost") or reply.get("timedOut")
            ):
                raise OrcaRuntimeError("delivery_ack_unconfirmed", "Orca did not confirm the consuming check")
            consumed_messages = _rows(reply, "messages")
            if expected_ids or consumed_messages:
                if reply.get("deliveryAcknowledged") is not True:
                    raise OrcaRuntimeError("delivery_ack_unconfirmed", "Orca did not confirm the consuming check")
                try:
                    identifier(reply.get("deliveryId"))
                except OrcaRuntimeError as exc:
                    raise OrcaRuntimeError("delivery_ack_unconfirmed", "Orca did not identify the consumed delivery") from exc
            mutation = reply.get("mutation")
            freshly_consumed = (
                bool(consumed_messages) and isinstance(mutation, dict) and mutation.get("requestId") == operation
                # The mutation receipt and the mailbox claim report replay independently.
                and mutation.get("replayed") is False and reply.get("replayed", False) is False
            )
            return {**reply, "consumed_messages": consumed_messages, "freshly_consumed": freshly_consumed}
        if ack_mode != "explicit_ack":
            raise OrcaRuntimeError("invalid_delivery", "unknown delivery acknowledgement mode")
        reply, _ = self._call(
            "orchestration", "check", "--run", identifier(run_id), "--ack", delivery_id,
            "--peek", "--retry-request", operation, "--full", *self._caller("--terminal"), expected_host=orca_host_id,
        )
        # The same call can also peek subsequent mail. It has its own delivery ID and is processed on the next cycle.
        if reply.get("acknowledged") != delivery_id or reply.get("runId") != run_id:
            raise OrcaRuntimeError("delivery_ack_unconfirmed", "Orca did not confirm the exact delivery ack")
        return reply

    def dispatch_command(
        self, task_id: str, *, terminal_handle: str, run_id: str | None = None, operation_id: str | None = None,
        recovering: bool = False, expected_dispatch_id: str | None = None, orca_host_id: str | None = None,
    ) -> dict[str, Any]:
        args = [
            "orchestration", "dispatch", "--task", identifier(task_id), "--to", identifier(terminal_handle),
            "--return-preamble", "--full", *self._caller("--from"),
        ]
        if run_id is not None:
            args.extend(("--run", identifier(run_id)))
        if operation_id is not None:
            if recovering and self._mutation_receipt(
                operation_id, "orchestration.dispatch", allow_absent=True, expected_host=orca_host_id,
            ) == "absent":
                recovered = self._recover_dispatch(task_id, run_id, terminal_handle, expected_dispatch_id, orca_host_id)
                if recovered is not None:
                    return recovered
            args.extend(("--retry-request", identifier(operation_id)))
        reply, host = self._call(*args, expected_host=orca_host_id)
        dispatch = reply.get("dispatch")
        if (
            not isinstance(dispatch, dict) or host is None or dispatch.get("task_id") != task_id
            or dispatch.get("assignee_handle") != terminal_handle or reply.get("injected") is not False
            or (run_id is not None and dispatch.get("run_id") != run_id)
        ):
            raise OrcaRuntimeError("dispatch_unconfirmed", "Orca did not prove the exact uninjected dispatch")
        if expected_dispatch_id is not None and dispatch.get("id") != expected_dispatch_id:
            raise OrcaRuntimeError("mutation_unverifiable", "Orca returned a different dispatch for the recorded request")
        return {**reply, "orca_host_id": host}

    def _recover_dispatch(
        self, task_id: str, run_id: str | None, terminal_handle: str,
        expected_dispatch_id: str | None, orca_host_id: str | None,
    ) -> dict[str, Any] | None:
        error = OrcaRuntimeError("mutation_unverifiable", "Orca could not prove the dispatch or that the task is still ready")
        if run_id is None:
            raise error
        try:
            try:
                reply, host = self._call(
                    "orchestration", "dispatch-show", "--task", task_id, "--full", expected_host=orca_host_id,
                )
            except OrcaRuntimeError as exc:
                if exc.code not in ("not_found", "dispatch_not_found"):
                    raise
                reply, host = {"dispatch": None}, None
            dispatch = reply.get("dispatch")
            if "dispatch" in reply and dispatch is None and expected_dispatch_id is None:
                candidates = [row for row in self.list_ready_tasks(run_id, expected_host=orca_host_id or host)
                              if row.get("id") == task_id]
                if len(candidates) == 1 and candidates[0].get("status") == "ready" and candidates[0].get("run_id", run_id) == run_id:
                    return None
            if isinstance(dispatch, dict) and (
                dispatch.get("run_id"), dispatch.get("task_id"), dispatch.get("assignee_handle"), dispatch.get("status"),
            ) == (run_id, task_id, terminal_handle, "dispatched"):
                dispatch_id = identifier(dispatch.get("id"))
                creator = self.coordinator_handle
                creator_handles = [
                    dispatch[field] for field in _DISPATCH_CREATOR_FIELDS if dispatch.get(field) not in (None, "")
                ]
                injection = (reply.get("injected"), dispatch.get("injected"))
                if expected_dispatch_id == dispatch_id or (
                    expected_dispatch_id is None and creator is not None and creator_handles
                    and all(handle == creator for handle in creator_handles)
                    and any(value is False for value in injection) and all(value is not True for value in injection)
                ):
                    return {**reply, "orca_host_id": identifier(host)}
        except OrcaRuntimeError as exc:
            raise error from exc
        raise error

    def require_active_dispatch(
        self, run_id: str, *, task_id: str, dispatch_id: str, assignee_handle: str, orca_host_id: str,
    ) -> None:
        if not self._dispatch_matches(run_id, task_id, dispatch_id, assignee_handle, orca_host_id, "dispatched"):
            raise OrcaRuntimeError("active_dispatch_unverifiable", "the exact active dispatch could not be proved")

    def is_dispatch_completed(
        self, run_id: str, *, task_id: str, dispatch_id: str, assignee_handle: str, orca_host_id: str,
    ) -> bool:
        return self._dispatch_matches(run_id, task_id, dispatch_id, assignee_handle, orca_host_id, "completed")

    def _dispatch_matches(
        self, run_id: str, task_id: str, dispatch_id: str, assignee_handle: str, orca_host_id: str, status: str,
    ) -> bool:
        reply, _ = self._call(
            "orchestration", "dispatch-show", "--task", identifier(task_id), "--full", expected_host=orca_host_id,
        )
        dispatch = reply.get("dispatch")
        expected = {"id": dispatch_id, "task_id": task_id, "run_id": run_id,
                    "assignee_handle": assignee_handle, "status": status}
        return isinstance(dispatch, dict) and all(dispatch.get(key) == value for key, value in expected.items())

    def _mutation_receipt(
        self, operation_id: str, method: str, *, allow_absent: bool, expected_host: str | None = None,
    ) -> str:
        reply, _ = self._call(
            "orchestration", "request-show", "--request", identifier(operation_id), "--full", expected_host=expected_host,
        )
        outcome = reply.get("state")
        if reply.get("requestId") != operation_id:
            raise OrcaRuntimeError("mutation_receipt_mismatch", "Orca returned a different mutation request")
        if allow_absent and outcome == "absent":
            return outcome
        if outcome not in ("pending", "completed") or reply.get("method") != method:
            raise OrcaRuntimeError("mutation_unverifiable", "Orca could not prove the recorded mutation request")
        return outcome

    def reply_to_question(
        self, run_id: str, *, message_id: str, body: str, operation_id: str,
        recovering: bool = False, orca_host_id: str | None = None, recipient_handle: str | None = None,
        allow_capped_absence: bool = False, require_atomic_reply: bool = False,
        question_message: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        atomic_reply_required = require_atomic_reply or allow_capped_absence
        if atomic_reply_required and not self.atomic_question_replies:
            raise OrcaRuntimeError(
                "atomic_reply_unavailable", "Orca ordinary-message reply cannot enforce an atomic unanswered-question check",
            )
        run_id = identifier(run_id)
        message_id = identifier(message_id)
        if recovering or allow_capped_absence:
            receipt = self._mutation_receipt(
                operation_id, "orchestration.reply", allow_absent=True, expected_host=orca_host_id,
            )
            if receipt == "absent" or allow_capped_absence:
                existing = self._recover_question_reply(
                    run_id, message_id, body, orca_host_id, recipient_handle=recipient_handle,
                    allow_capped_absence=allow_capped_absence, question_message=question_message,
                )
                # A registered reply must still return its authoritative receipt on a replay.
                if existing is not None and not atomic_reply_required:
                    return {"message": existing, "recovered": True}
        reply, host = self._call(
            "orchestration", "reply", "--run", run_id, "--id", message_id,
            "--body-file", "-", "--retry-request", identifier(operation_id), "--full", *self._caller("--from"),
            input_text=body, expected_host=orca_host_id,
        )
        message = reply.get("message")
        recipients = (recipient_handle,) if recipient_handle is not None else ()
        unconfirmed = OrcaRuntimeError("question_reply_unconfirmed", "Orca did not confirm a reply to the exact question")
        # The successful reply command is scoped to the exact question ID.
        if (
            not isinstance(message, dict) or not _reply_targets_question(message, message_id, allow_thread_match=True)
            or message.get("id") == message_id
            or message.get("run_id", run_id) != run_id or message.get("runId", run_id) != run_id
            or not _matches_handle_fields(message, _REPLY_RECIPIENT_FIELDS, recipients, required=False)
            or not _matches_handle_fields(message, _REPLY_SENDER_FIELDS, self._reply_senders(run_id), required=False)
            or ("body" in message and message["body"] != body)
        ):
            raise unconfirmed
        question = reply.get("question")
        if atomic_reply_required and (
            not isinstance(question, dict) or question.get("message_id") != message_id
            or question.get("status") != "answered" or question.get("answer_message_id") != message.get("id")
            or question.get("run_id", run_id) != run_id or question.get("answer_body", body) != body
            or not isinstance(reply.get("duplicate"), bool)
        ):
            raise unconfirmed
        try:
            answer_id = identifier(message.get("id"))
            if (
                message.get("body") == body
                and not message.keys().isdisjoint(_REPLY_SENDER_FIELDS)
                and not message.keys().isdisjoint(_REPLY_RECIPIENT_FIELDS)
            ):
                return reply
            # Corroborate omitted fields on the same message in the issuing runtime's inbox.
            if host is not None and recipient_handle is not None:
                answer = self.find_question_answer(
                    run_id, message_id, expected_host=host, recipient_handle=recipient_handle, answer_id=answer_id,
                )
                if answer is not None and answer["body"] == body:
                    return {**reply, "message": answer}
        except OrcaRuntimeError as exc:
            raise unconfirmed from exc
        raise unconfirmed

    def _run_inbox(self, run_id: str, *, expected_host: str) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        inbox, _ = self._call(
            "orchestration", "inbox", "--run", identifier(run_id), "--limit", str(_REPLY_RECOVERY_LIMIT), "--full",
            expected_host=expected_host,
        )
        messages = _rows(inbox, "messages")
        if inbox.get("runId", run_id) != run_id or any(
            row.get("run_id") != run_id or row.get("runId", run_id) != run_id for row in messages
        ):
            raise OrcaRuntimeError("orca_run_mismatch", "inbox contains mail outside the requested run")
        if len({identifier(row.get("id")) for row in messages}) != len(messages):
            raise OrcaRuntimeError("invalid_orca_reply", "run inbox contains duplicate message IDs")
        return inbox, messages

    def _reply_senders(self, run_id: str) -> tuple[str, ...]:
        run_handle = f"run:{run_id}"
        return (run_handle, self.coordinator_handle) if self.coordinator_handle is not None else (run_handle,)

    def _question_answers(
        self, messages: list[dict[str, Any]], run_id: str, message_id: str, recipient_handle: str,
        original: Mapping[str, Any],
    ) -> list[dict[str, Any]]:
        if original.get("read") in (False, 0) or original.get("from_handle", recipient_handle) != recipient_handle:
            return []
        # The inbox can project ordinary status messages and replies onto the same thread.
        # Reading the question can also result from consumption. Require an exact link.
        answer_id = original.get("answer_message_id")
        senders = self._reply_senders(run_id)
        return [
            row for row in messages if row["id"] != message_id
            and _matches_handle_fields(row, _REPLY_SENDER_FIELDS, senders, required=True)
            and _matches_handle_fields(row, _REPLY_RECIPIENT_FIELDS, (recipient_handle,), required=True)
            and (answer_id is None or answer_id == row["id"])
            and _reply_targets_question(row, message_id, allow_thread_match=answer_id == row["id"])
            and isinstance(row.get("body"), str) and row["body"].strip()
        ]

    def find_question_answer(
        self, run_id: str, message_id: str, *, expected_host: str, recipient_handle: str, answer_id: str | None = None,
    ) -> dict[str, Any] | None:
        message_id, recipient_handle = identifier(message_id), identifier(recipient_handle)
        _, messages = self._run_inbox(run_id, expected_host=identifier(expected_host))
        original = next((row for row in messages if row["id"] == message_id), {})
        answers = self._question_answers(messages, run_id, message_id, recipient_handle, original)
        return next((row for row in answers if answer_id is None or row["id"] == answer_id), None)

    def _recover_question_reply(
        self, run_id: str, message_id: str, body: str, orca_host_id: str | None, *, recipient_handle: str | None = None,
        allow_capped_absence: bool = False, question_message: Mapping[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        error = OrcaRuntimeError("mutation_unverifiable", "Orca could not prove the reply or its absence in the inbox")
        if orca_host_id is None:
            raise error
        # The run-wide inbox includes replies delivered to workers as well as questions.
        try:
            inbox, messages = self._run_inbox(run_id, expected_host=orca_host_id)
            original = next((row for row in messages if row["id"] == message_id), None)
            if recipient_handle is None and original is not None:
                recipient_handle = original.get("from_handle")
            recipient = identifier(recipient_handle)
        except OrcaRuntimeError as exc:
            raise error from exc
        question = original or {}
        question_source = original if original is not None else question_message
        thread_links = tuple(
            question_source[field] for field in _REPLY_LINK_FIELDS
            if question_source is not None and isinstance(question_source.get(field), str)
        )
        known_threads = None
        if question_source is not None and all(
            (link := question_source.get(field)) is None
            or (isinstance(link, str) and _ORCA_ID.fullmatch(link) is not None)
            for field in _REPLY_LINK_FIELDS
        ):
            known_threads = frozenset((message_id, *thread_links))
        senders = self._reply_senders(run_id)
        # A candidate with conflicting evidence still prevents retry on apparent absence.
        candidates = [
            row for row in messages if row["id"] != message_id
            and (
                row["id"] == question.get("answer_message_id")
                or _possibly_targets_question(row, message_id, thread_links, recipient, body, senders, known_threads=known_threads)
            )
        ]
        if candidates:
            replies = self._question_answers(candidates, run_id, message_id, recipient, question)
            if len(candidates) == len(replies) == 1 and replies[0]["body"] == body:
                return replies[0]
            raise error
        if original is not None and (
            original.get("from_handle") != recipient or original.get("answer_message_id") is not None
        ):
            raise error
        if allow_capped_absence and len(messages) == _REPLY_RECOVERY_LIMIT:
            # A fresh consume can cover a truncated inbox only after checking visible reply evidence.
            return None
        if self.coordinator_handle is not None and original is not None:
            # Orca marks the question read in the same transaction that records its reply.
            # An explicit unread row can prove absence even when the run inbox is truncated.
            read = original.get("read")
            if (
                (read is False or (type(read) is int and read == 0)) and original.get("type") == "question"
                and _matches_handle_fields(original, _REPLY_RECIPIENT_FIELDS, senders, required=False)
            ):
                return None
            if len(messages) < _REPLY_RECOVERY_LIMIT and not any(
                inbox.get(key) for key in ("truncated", "hasMore", "nextCursor", "has_more", "next_cursor")
            ):
                return None
        raise error

    def send_settlement(
        self, run_id: str, *, task_id: str, dispatch_id: str, payload: Mapping[str, Any],
        assignee_handle: str, orca_host_id: str,
    ) -> dict[str, Any]:
        expected = {"run_id": run_id, "orca_task_id": task_id, "dispatch_id": dispatch_id, "carrier_kind": CARRIER_KIND}
        if any(payload.get(key) != value for key, value in expected.items()) or payload.get("product_accepted") is not True:
            raise OrcaRuntimeError("invalid_settlement", "settlement must name the exact accepted native dispatch")
        identifier(payload.get("pass_id"))
        identifier(payload.get("native_outcome"))
        if "native_job_id" not in payload:
            raise OrcaRuntimeError("invalid_settlement", "settlement requires the native job reference")

        operation = request_id("settle", orca_host_id, dict(payload))
        outcome = self._mutation_receipt(operation, "orchestration.send", allow_absent=True, expected_host=orca_host_id)
        if outcome == "absent":
            # A pruned receipt also looks absent. Verify that this exact dispatch
            # still owns the task before allowing the first mutation or replay.
            self.require_active_dispatch(
                run_id, task_id=task_id, dispatch_id=dispatch_id,
                assignee_handle=assignee_handle, orca_host_id=orca_host_id,
            )
        wire_payload = {**payload, "taskId": task_id, "dispatchId": dispatch_id, "outcome": "succeeded"}
        reply, _ = self._call(
            "orchestration", "send", "--run", identifier(run_id), "--from", identifier(assignee_handle),
            "--type", "worker_done", "--subject", "Verified WorkBay managed pass",
            "--body", "WorkBay verified the native pass and accepted its result.",
            "--payload", json.dumps(wire_payload, sort_keys=True, allow_nan=False),
            "--retry-request", operation, "--full", expected_host=orca_host_id,
        )
        lifecycle = reply.get("lifecycle")
        expected = {"taskId": task_id, "dispatchId": dispatch_id}
        if (
            not isinstance(lifecycle, dict)
            or any(lifecycle.get(key, value) != value for key, value in expected.items())
            or (lifecycle.get("action"), lifecycle.get("outcome"))
            not in (("completed", None), ("completed", "succeeded"), ("settled", "succeeded"))
        ):
            raise OrcaRuntimeError("settlement_unconfirmed", "Orca did not confirm completion for the exact dispatch")
        # Some native success receipts carry a verdict without the lifecycle IDs.
        if expected.keys() - lifecycle.keys() and not self.is_dispatch_completed(
            run_id, task_id=task_id, dispatch_id=dispatch_id, assignee_handle=assignee_handle, orca_host_id=orca_host_id,
        ):
            raise OrcaRuntimeError("settlement_unconfirmed", "the runtime did not prove which dispatch completed")
        return reply

    def observe_dispatch(
        self, dispatch_id: str, *, host_probe: Callable[[str], str] | None = None,
    ) -> dict[str, Any]:
        dispatch_id = identifier(dispatch_id)
        observation = "unverifiable"
        if host_probe is not None:
            try:
                observation = host_probe(dispatch_id)
            except Exception:  # noqa: BLE001 - A probe failure supplies no execution-host evidence.
                observation = "unverifiable"
        return {
            "dispatch_id": dispatch_id,
            "liveness": observation if observation in ("live", "exited") else "unverifiable",
            "observed_at": datetime.now(UTC).isoformat(),
            "carrier_kind": CARRIER_KIND,
        }
