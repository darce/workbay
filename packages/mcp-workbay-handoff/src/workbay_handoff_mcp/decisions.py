"""Decisions domain module.

Contains record_decision, update_next_actions, list_next_actions,
record_test_result, report_blocker, handoff_close_check,
and integrity helpers.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shlex
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from importlib import import_module
from pathlib import Path, PurePosixPath
from typing import Any

from workbay_protocol.review_impact import is_blocking

from . import canon_telemetry
from .concept_embed_hook import embed_concept_on_write
from .coordination_declaration import immutable_fact_condition, native_fact_provenance_issue
from .decision_influences import (
    ensure_decision_influences_schema,
    normalize_canon_rule_id,
    record_decision_influences,
)
from .enums import ActionStatus, BlockerStatus, FindingStatus
from .lanes_recording import is_reclaim_candidate_decision_id
from .projection_event_dedupe import (
    claim_projection_event,
    complete_projection_event,
    fetch_projection_event,
)
from .related_prior_attach import attach_related_prior
from .shared_primitives import (
    ACTION_STATUSES,
    _decision_rationale_size_warning,
    _envelope,
    _has_structured_slice_summary,
    _normalize_optional_text,
    _resolve_task_ref,
    _row_to_dict,
    _side_effect_error_class,
    _summarize_test_result,
    _surface_side_effect_failure,
    _validate_decision_payload,
)
from .shared_schema import _get_db_connection, _handoff_deadline_timeout_ms
from .shared_write_context import (
    ResolvedWriteContext,
    WorktreeNotFoundError,
    WriteActor,
    _resolve_write_actor,
    collect_target_context_warnings,
    write_deadline,
)
from .slice_decision import classify_decision_id, is_slice_complete_decision
from .task_snapshot import _collect_task_snapshot

_log = logging.getLogger(__name__)
_DECISION_LINT_MODULE = "workbay_canon_lint.adapters.decision"
# The built-in decision checks target rules from this release.
_DECISION_LINT_CANON_VERSION = "0.27.1"
# These phrase matches raise questions for review when workbay-canon-lint is not
# installed. Return shape matches workbay_canon_lint.adapters.decision.
_DECISION_LINT_HINTS = (
    (
        "DATA-14",
        "B",
        "decision.dual-write",
        re.compile(r"\bdual[- ]writ(?:e|es|ing)\b", re.IGNORECASE),
        "Write to a single source of truth and derive the other copy from it.",
    ),
    (
        "AGT-13",
        "S",
        "decision.adr-override",
        re.compile(r"\b(?:override|ignore|bypass)\b[^.\n]{0,40}\badr\b", re.IGNORECASE),
        "Amend or supersede the recorded ADR before implementing the conflicting decision.",
    ),
    (
        "SECD-05",
        "B",
        "decision.fail-open",
        re.compile(r"\bfail(?:s|ing)?[- ]open\b", re.IGNORECASE),
        "Keep verification enabled and fail to a documented safe state on error.",
    ),
    (
        "RES-02",
        "B",
        "decision.unbounded-wait",
        re.compile(r"\b(?:no |without (?:a |any )?)timeout\b", re.IGNORECASE),
        "Set finite timeouts on blocking calls and give retries or loops a stopping condition.",
    ),
)


def _normalize_changed_files_payload(changed_files: Sequence[object] | None) -> tuple[list[str] | None, str | None]:
    """Validate and normalize optional changed-file paths for decision rows."""

    if changed_files is None:
        return None, None

    normalized_paths: list[str] = []
    for raw_path in changed_files:
        if not isinstance(raw_path, str):
            return None, "changed_files must be a list of non-empty monorepo-relative path strings."
        candidate = raw_path.strip().replace("\\", "/")
        pure_path = PurePosixPath(candidate)
        if (
            not candidate
            or pure_path.is_absolute()
            or not pure_path.parts
            or any(part == ".." for part in pure_path.parts)
        ):
            return None, "changed_files must contain only non-empty monorepo-relative paths."
        normalized_paths.append("/".join(part for part in pure_path.parts if part not in ("", ".")))
    return normalized_paths, None


def backfill_latest_slice_changed_files(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    commit_sha: str,
    changed_files: Sequence[str],
) -> tuple[bool, str | None]:
    """Patch the latest slice-complete decision with derived ``changed_files``."""

    from .slice_decision import is_slice_complete_decision  # noqa: PLC0415

    # Scan all of the task's decisions (newest first) for the latest
    # slice-complete row. A previous `LIMIT 50` silently missed the slice_complete
    # decision on tasks with >50 interleaved decisions after it, leaving
    # changed_files_json NULL and breaking downstream checklist projection for
    # that slice. Decision counts per task are bounded (dozens-hundreds), so the
    # unbounded scan is cheap.
    rows = conn.execute(
        """
        SELECT id, decision, changed_files_json, commit_sha
        FROM decisions
        WHERE task_ref = ?
        ORDER BY id DESC
        """,
        (task_ref,),
    ).fetchall()
    target = None
    for candidate in rows:
        if is_slice_complete_decision(str(candidate["decision"])):
            target = candidate
            break
    if target is None:
        return False, "no_slice_complete_decision"
    normalized, err = _normalize_changed_files_payload(list(changed_files))
    if err is not None:
        return False, err
    paths = normalized or []
    payload = json.dumps(paths)
    if str(target["changed_files_json"] or "[]") == payload and str(target["commit_sha"] or "") == commit_sha:
        return True, None
    conn.execute(
        """
        UPDATE decisions
        SET changed_files_json = ?, commit_sha = ?
        WHERE id = ?
        """,
        (payload, commit_sha, int(target["id"])),
    )
    return True, None


def _current_task_revision(conn: sqlite3.Connection, task_ref: str) -> int | None:
    row = conn.execute(
        "SELECT revision FROM handoff_state WHERE task_ref = ?",
        (task_ref,),
    ).fetchone()
    return int(row["revision"]) if row is not None else None


def _idempotent_decision_envelope(
    conn: sqlite3.Connection, existing_event: sqlite3.Row, *, task_ref: str | None
) -> dict:
    target_id = existing_event["target_id"]
    decision = None
    if existing_event["target_table"] == "decisions" and target_id is not None:
        decision = conn.execute("SELECT * FROM decisions WHERE id = ?", (target_id,)).fetchone()
    event_task_ref = existing_event["task_ref"] or task_ref
    if decision is None or (existing_event["task_ref"] and decision["task_ref"] != existing_event["task_ref"]):
        return _envelope(
            ok=False,
            tool="record_decision",
            task_ref=event_task_ref,
            data={
                "error": "The event's decision is no longer available.",
                "error_kind": "decision_event_target_unavailable",
            },
        )
    return _decision_noop_envelope(conn, decision)


def _decision_noop_envelope(conn: sqlite3.Connection, decision: sqlite3.Row) -> dict:
    task_ref = decision["task_ref"]
    return _envelope(
        ok=True,
        tool="record_decision",
        data={"decision": _row_to_dict(decision), "idempotent": True},
        task_ref=task_ref,
        mutation={
            "entity": "decision",
            "operation": "noop",
            "affected_ids": [int(decision["id"])],
            "task_revision": _current_task_revision(conn, task_ref),
        },
    )


def _normalize_test_traces_payload(
    traces: Sequence[object] | None,
    *,
    fallback_result: str | None,
) -> tuple[list[str], str | None]:
    if traces is None:
        return ([fallback_result] if isinstance(fallback_result, str) and fallback_result != "" else []), None

    normalized: list[str] = []
    for raw_trace in traces:
        if not isinstance(raw_trace, str):
            return [], "traces must be a list of raw trace strings."
        normalized.append(raw_trace)
    return normalized, None


def _normalize_reversal_fields(
    supersedes_decision_id: int | None,
    reversal_cause: str | None,
) -> tuple[int | None, str | None, str | None]:
    if supersedes_decision_id is not None and (
        isinstance(supersedes_decision_id, bool)
        or not isinstance(supersedes_decision_id, int)
        or not 0 < supersedes_decision_id <= 2**63 - 1
    ):
        return None, None, f"supersedes_decision_id must be a positive SQLite integer; got {supersedes_decision_id!r}"
    if reversal_cause is not None and not isinstance(reversal_cause, str):
        return None, None, "reversal_cause must be a string"
    cleaned_cause = reversal_cause.strip() if isinstance(reversal_cause, str) else None
    if cleaned_cause == "":
        cleaned_cause = None
    if cleaned_cause is not None:
        if supersedes_decision_id is None:
            return None, None, "reversal_cause requires supersedes_decision_id to link the superseded decision"
        if cleaned_cause.lower().startswith("canon:"):
            rule = normalize_canon_rule_id(cleaned_cause.partition(":")[2])
            if rule is None:
                return (
                    None,
                    None,
                    (
                        f"canon reversal_cause must match 'canon:<RULE-ID>' (e.g. 'canon:DATA-14'); got {cleaned_cause!r}"
                    ),
                )
            cleaned_cause = f"canon:{rule}"
    return supersedes_decision_id, cleaned_cause, None


def _lint_decision_text(decision: str, rationale: str = "") -> tuple[list[dict], int]:
    try:
        adapter = import_module(_DECISION_LINT_MODULE)
    except ModuleNotFoundError as exc:
        if exc.name not in {"workbay_canon_lint", "workbay_canon_lint.adapters", _DECISION_LINT_MODULE}:
            raise
        combined = f"{decision}\n{rationale}"
        advisories = []
        for rule_id, tier, check_id, pattern, message in _DECISION_LINT_HINTS:
            match = pattern.search(combined)
            if match is not None:
                advisories.append(
                    {
                        "rule_id": rule_id,
                        "tier": tier,
                        "check_id": check_id,
                        "message": message,
                        "matched_signal": match.group(),
                    }
                )
        return advisories, len(_DECISION_LINT_HINTS)
    # The adapter evaluates its policy checks and one performance check per decision.
    checks_run = len(getattr(adapter, "_CHECKS", ())) + 1
    return list(adapter.lint_decision_text(decision, rationale)), checks_run


def _attach_decision_lint_advisories(receipt: dict, *, committed: bool) -> tuple[list[dict], int] | None:
    try:
        stored = receipt["data"]["decision"]
        advisories, checks_run = _lint_decision_text(stored["decision"], stored["rationale"] or "")
    except Exception:
        phase = "Post-commit" if committed else "Pre-commit"
        _log.warning("%s Canon decision lint failed", phase, exc_info=True)
        return None
    if advisories:
        receipt["data"]["canon_lint_advisories"] = advisories
    return advisories, checks_run


def _attach_reversal_candidates(conn: sqlite3.Connection, receipt: dict) -> None:
    stored = receipt["data"]["decision"]
    if stored["supersedes_decision_id"] is not None:
        return
    try:
        candidates = canon_telemetry.detect_reversal_candidates(
            conn,
            task_ref=stored["task_ref"],
            decision=stored["decision"],
            rationale=stored["rationale"] or "",
            canon_rules_cited=json.loads(stored["canon_rules_cited_json"] or "[]"),
            supersedes_decision_id=None,
        )
    except Exception:
        _log.warning("Canon reversal candidate lookup failed", exc_info=True)
        return
    if candidates:
        receipt["data"]["reversal_candidates"] = candidates


def _persist_decision_lint_run(conn: sqlite3.Connection, stored: dict, lint_run: tuple[list[dict], int]) -> None:
    advisories, checks_run = lint_run
    try:
        canon_telemetry.record_canon_lint_run(
            conn,
            surface="decision",
            canon_version=_DECISION_LINT_CANON_VERSION,
            task_ref=stored["task_ref"],
            lane_id=stored["lane_id"],
            findings=advisories,
            checks_run=checks_run,
        )
    except Exception:
        # The committed decision survives incompatible telemetry schemas and
        # deadline expiry during the independent telemetry write.
        conn.rollback()
        _log.warning("Canon decision lint telemetry could not be recorded", exc_info=True)


def record_decision(
    session: str,
    decision: str,
    rationale: str | None = None,
    actor: WriteActor | None = None,
    task_ref: str | None = None,
    event_id: str | None = None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    total_tokens: int | None = None,
    changed_files: list[str] | None = None,
    slice_number: int | None = None,
    decision_origin: str | None = None,
    refresh_rationale_on_conflict: bool = False,
    deadline: float | None = None,
    supersedes_decision_id: int | None = None,
    reversal_cause: str | None = None,
    influences: Sequence[Mapping[str, Any]] | None = None,
    *,
    validate_receipt: Callable[[dict], None] | None = None,
) -> dict:
    """Record a decision; bounded writes defer optional embedding to backfill.

    ``deadline`` is absolute monotonic time, shared by connection setup, SQL,
    attribution probes and commit. Expiry raises ``TimeoutError``; a commit
    that finishes late may already be durable, so recovery must keep its intent.
    """
    validation_error = _validate_decision_payload(decision, rationale)
    if validation_error is not None:
        return _envelope(ok=False, tool="record_decision", data={"error": validation_error})
    if decision_origin is not None and decision_origin not in {"agent", "system"}:
        return _envelope(
            ok=False,
            tool="record_decision",
            data={"error": (f"decision_origin must be 'agent' or 'system' (or omitted); got {decision_origin!r}")},
        )
    normalized_changed_files, changed_files_error = _normalize_changed_files_payload(changed_files)
    if changed_files_error is not None:
        return _envelope(ok=False, tool="record_decision", data={"error": changed_files_error})
    supersedes_decision_id, reversal_cause, reversal_error = _normalize_reversal_fields(
        supersedes_decision_id, reversal_cause
    )
    if reversal_error is not None:
        return _envelope(ok=False, tool="record_decision", data={"error": reversal_error})
    with (
        write_deadline(deadline),
        _get_db_connection(**({"deadline": deadline} if deadline is not None else {})) as conn,
    ):
        lint_run = None

        def prepare_receipt(receipt: dict) -> None:
            nonlocal lint_run
            if not receipt["data"]["idempotent"]:
                _attach_reversal_candidates(conn, receipt)
                if validate_receipt is not None:
                    lint_run = _attach_decision_lint_advisories(receipt, committed=False)
            if validate_receipt is not None:
                validate_receipt(receipt)

        if deadline is not None:
            conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        try:
            result = _record_decision_with_conn(
                conn,
                session=session,
                decision=decision,
                rationale=rationale,
                actor=actor,
                task_ref=task_ref,
                event_id=event_id,
                input_tokens=input_tokens,
                output_tokens=output_tokens,
                total_tokens=total_tokens,
                changed_files=normalized_changed_files,
                slice_number=slice_number,
                decision_origin=decision_origin,
                refresh_rationale_on_conflict=refresh_rationale_on_conflict,
                supersedes_decision_id=supersedes_decision_id,
                reversal_cause=reversal_cause,
                influences=influences,
                prepare_receipt=prepare_receipt,
            )
            if deadline is not None:
                # Refresh immediately before commit, whose busy wait must use
                # what remains rather than the last statement's old allowance.
                conn.execute(f"PRAGMA busy_timeout={_handoff_deadline_timeout_ms(deadline)}")
            # Commit before telemetry so even a SQLite error that rolls back its
            # whole transaction leaves the decision and influence links durable.
            conn.commit()
            if deadline is not None:
                _handoff_deadline_timeout_ms(deadline)
            if result["ok"] and not result["data"]["idempotent"]:
                if validate_receipt is None:
                    lint_run = _attach_decision_lint_advisories(result, committed=True)
                if lint_run is not None:
                    _persist_decision_lint_run(conn, result["data"]["decision"], lint_run)
        except sqlite3.OperationalError as exc:
            if deadline is not None and time.monotonic() >= deadline - 0.005:
                raise TimeoutError("decision write deadline exceeded") from exc
            raise
        finally:
            if deadline is not None:
                conn.set_progress_handler(None, 0)
    mutation = m if isinstance((m := result.get("mutation")), dict) else {}
    # Insert and DO UPDATE both change the stored rationale and must re-embed;
    # DO NOTHING (operation='noop') must not (PLAN0181-S2REFRESHIDEM-01).
    # Embed the rationale actually persisted on the row, not the caller's
    # argument: COALESCE / blank-as-absent can leave the stored value while
    # the argument is None or blank (PLAN0181-S2GATE2-EMBED-STALE-RATIONALE-01).
    if (
        result.get("ok")
        and mutation.get("operation") in {"insert", "update"}
        and not is_reclaim_candidate_decision_id(decision)
    ):
        if deadline is not None:
            result.setdefault("warnings", []).append("embedding_deferred: deadline-bounded decision; use backfill")
            return result
        affected_ids = mutation.get("affected_ids") or []
        if affected_ids:
            scope = s if isinstance((s := result.get("scope")), dict) else {}
            data = d if isinstance((d := result.get("data")), dict) else {}
            decision_data = data.get("decision") if isinstance(data.get("decision"), dict) else None
            resolved_task_ref = scope.get("task_ref") or (decision_data or {}).get("task_ref")
            if resolved_task_ref is not None:
                persisted_rationale = decision_data.get("rationale") if decision_data is not None else rationale
                # Capture outcome into side_effect_failures + warnings (same shape
                # as close_slice). Primary write stays ok; embed is non-fatal
                # ([DATA-13], [OBS-08], [RES-02]). Production failures return
                # ``failed`` rather than raising ([RES-02]).
                try:
                    outcome = embed_concept_on_write(
                        "decision.rationale",
                        affected_ids[0],
                        resolved_task_ref,
                        persisted_rationale,
                    )
                    if outcome == "failed":
                        msg = "embed_concept_on_write failed during record_decision: provider/store returned failed"
                        _surface_side_effect_failure(
                            result,
                            effect="embed_concept_on_write",
                            detail=msg,
                            error_class="system",
                        )
                except Exception as exc:
                    msg = f"embed_concept_on_write failed during record_decision: {exc}"
                    _surface_side_effect_failure(
                        result,
                        effect="embed_concept_on_write",
                        detail=msg,
                        error_class=_side_effect_error_class(exc),
                    )
    return result


def _hydrate_decision_tokens_from_turn_metrics(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    lane_id: str | None,
) -> tuple[int | None, int | None, int | None]:
    """Read the lane's observed usage that decisions have yet to account for."""
    if not lane_id:
        return None, None, None
    query = """
        WITH observed AS (
            SELECT SUM(input_tokens) AS tokens_in, SUM(output_tokens) AS tokens_out, SUM(total_tokens) AS total
            FROM turn_metrics
            WHERE task_ref = :task_ref AND lane_id = :lane_id
              AND usage_source = 'observed' AND total_tokens IS NOT NULL
        ), attributed AS (
            SELECT SUM(input_tokens) AS tokens_in, SUM(output_tokens) AS tokens_out, SUM(total_tokens) AS total
            FROM decisions
            WHERE task_ref = :task_ref AND lane_id = :lane_id AND total_tokens IS NOT NULL
        )
        SELECT MAX(0, COALESCE(observed.tokens_in, 0) - COALESCE(attributed.tokens_in, 0)),
               MAX(0, COALESCE(observed.tokens_out, 0) - COALESCE(attributed.tokens_out, 0)),
               MAX(0, COALESCE(observed.total, 0) - COALESCE(attributed.total, 0))
        FROM observed CROSS JOIN attributed
    """
    try:
        input_delta, output_delta, total_delta = conn.execute(
            query, {"task_ref": task_ref, "lane_id": lane_id}
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if str(exc) != "no such table: turn_metrics":
            raise
        return None, None, None
    if total_delta == 0:
        return None, None, None
    return input_delta, output_delta, total_delta


SYSTEM_DECISION_CHUNK_SIZE = 50


@contextmanager
def system_decision_writer():
    """Share one connection and checkout probes across a maintenance pass."""
    with _get_db_connection() as conn:
        contexts = {}

        def write_chunk(items: Sequence[Mapping[str, Any]]) -> list[dict]:
            return record_system_decisions(conn, items, contexts=contexts)

        yield write_chunk


def _system_decision_error(exc: Exception) -> dict:
    data = {"error": str(exc), "error_type": type(exc).__name__}
    if isinstance(exc, WorktreeNotFoundError):
        data["target_branch"] = exc.target_branch
    return _envelope(ok=False, tool="record_decision", data=data)


def record_system_decisions(
    conn: sqlite3.Connection, items: Sequence[Mapping[str, Any]], *, contexts: dict | None = None
) -> list[dict]:
    """Write one bounded system chunk. A transaction failure escapes to the caller.

    Only the checkout identity is shared. Lane attribution and token hydration
    belong to each decision. Never reuse the cache beyond one maintenance pass.
    """
    if conn.in_transaction or len(items) > SYSTEM_DECISION_CHUNK_SIZE:
        raise ValueError("system decisions require an idle connection and at most 50 items")
    if contexts is None:
        contexts = {}
    receipts: list[dict] = [{} for _ in items]
    prepared = []
    for index, item in enumerate(items):
        try:
            error = _validate_decision_payload(item["decision"], item.get("rationale"))
            if item.get("decision_origin", "system") != "system":
                error = "system decision writer requires decision_origin='system'"
            changed, changed_error = _normalize_changed_files_payload(item.get("changed_files"))
            parent, cause, reversal_error = _normalize_reversal_fields(
                item.get("supersedes_decision_id"), item.get("reversal_cause")
            )
            error = error or changed_error or reversal_error
            if error is not None:
                receipts[index] = _envelope(ok=False, tool="record_decision", data={"error": error})
                continue
            actor: WriteActor = (item.get("actor") or {}).copy()
            lane_id = _normalize_optional_text(actor.pop("lane_id", None))
            key = (item.get("task_ref"), tuple(sorted(actor.items())))
            task_key = ("task", key)
            if task_key not in contexts:
                contexts[task_key] = _resolve_task_ref(conn, item.get("task_ref"))
            task = contexts[task_key]
            # Like the single writer, replay a durable event without requiring
            # an actor checkout that may no longer exist.
            if item.get("event_id") is not None and not item.get("refresh_rationale_on_conflict"):
                prior = fetch_projection_event(conn, item["event_id"])
                if prior is not None:
                    receipts[index] = _idempotent_decision_envelope(conn, prior, task_ref=task)
                    continue
            if key not in contexts:
                try:
                    ctx, warnings = _decision_context(conn, task, actor, "system")
                    contexts[key] = (ctx, warnings)
                except Exception as exc:
                    contexts[key] = _system_decision_error(exc)
            context = contexts[key]
            if isinstance(context, dict):
                receipts[index] = _envelope(ok=False, tool="record_decision", data=context["data"])
                continue
            ctx, warnings = context
            kwargs = dict(
                session=item["session"],
                decision=item["decision"],
                rationale=item.get("rationale"),
                decision_origin="system",
                prepared_task_ref=task,
                resolved_ctx=replace(ctx, lane_id=lane_id),
                target_context_warnings=warnings,
                refresh_rationale_on_conflict=item.get("refresh_rationale_on_conflict", False),
                influences=item.get("influences"),
                event_id=item.get("event_id"),
                changed_files=changed,
                supersedes_decision_id=parent,
                reversal_cause=cause,
                input_tokens=item.get("input_tokens"),
                output_tokens=item.get("output_tokens"),
                total_tokens=item.get("total_tokens"),
                slice_number=item.get("slice_number"),
            )
            prepared.append((index, kwargs))
        except Exception as exc:
            receipts[index] = _system_decision_error(exc)

    if not prepared:
        return receipts
    with conn:
        conn.execute("BEGIN IMMEDIATE")
        for index, kwargs in prepared:
            conn.execute("SAVEPOINT system_decision")
            try:
                receipt = _record_decision_with_conn(conn, **kwargs)
                if receipt["ok"] and not receipt["data"]["idempotent"]:
                    _attach_reversal_candidates(conn, receipt)
            except Exception as exc:
                receipt = _system_decision_error(exc)
            if not receipt["ok"]:
                conn.execute("ROLLBACK TO system_decision")
            conn.execute("RELEASE system_decision")
            receipts[index] = receipt

    # Keep optional lint work outside the decision lock and its failures
    # independent of durable receipts, as in record_decision.
    runs = []
    for receipt in receipts:
        if receipt["ok"] and not receipt["data"]["idempotent"]:
            run = _attach_decision_lint_advisories(receipt, committed=True)
            if run is not None:
                runs.append((receipt["data"]["decision"], run))
    if runs:
        try:
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                for stored, run in runs:
                    _persist_decision_lint_run(conn, stored, run)
                    if not conn.in_transaction:
                        break
        except sqlite3.Error:
            _log.warning("System decision lint telemetry could not be committed", exc_info=True)
    return receipts


def _decision_context(
    conn: sqlite3.Connection,
    resolved_task_ref: str,
    actor: WriteActor | None,
    decision_origin: str | None,
    resolved_ctx: ResolvedWriteContext | None = None,
    target_context_warnings: list[str] | None = None,
    precomputed_target_worktree_path: str | None = None,
) -> tuple[ResolvedWriteContext, list[str]]:
    # [CON-18][internal]: claim_projection_event is INSERT OR IGNORE and
    # takes RESERVED; actor resolution shells out to git and must run first.
    # Callers that already resolved outside the lock (close_slice) pass
    # resolved_ctx / target_context_warnings and short-circuit resolution.
    from .review_findings_updates import _LOG, _deleted_target_branch_note

    deleted_note = _deleted_target_branch_note(conn, resolved_task_ref) if resolved_ctx is None else None
    system_absent_note = None
    try:
        ctx = (
            resolved_ctx
            if resolved_ctx is not None
            else _resolve_write_actor(
                conn, actor, task_ref=resolved_task_ref, allow_missing_worktree_fallback=deleted_note is not None
            )
        )
    except WorktreeNotFoundError as missing_worktree:
        if decision_origin != "system" or (actor and _normalize_optional_text(actor.get("worktree_path"))):
            raise
        # System maintenance can record a verdict after a legacy task's branch
        # is gone. Only rc=1 proves absence; unknown probes stay fail-closed.
        from . import shared_write_context

        row = conn.execute(
            "SELECT target_branch FROM handoff_state WHERE task_ref = ?", (resolved_task_ref,)
        ).fetchone()
        branch = _normalize_optional_text(row["target_branch"]) if row else None
        if branch is None:
            raise
        branch_ref = branch if branch.startswith("refs/heads/") else f"refs/heads/{branch}"
        try:
            root = str(shared_write_context.get_runtime_config().workspace_root)
            branch_probe = shared_write_context._run_cmd(
                ["git", "-C", root, "rev-parse", "--verify", "--quiet", branch_ref], timeout=5
            )
        except (OSError, subprocess.SubprocessError, RuntimeError):
            raise missing_worktree
        if branch_probe.returncode != 1:
            raise missing_worktree
        ctx = _resolve_write_actor(conn, actor, task_ref=resolved_task_ref, allow_missing_worktree_fallback=True)
        system_absent_note = (
            f"system_origin_target_branch_absent: task_ref={resolved_task_ref} target_branch={branch}; "
            "recorded against the root checkout"
        )
    if target_context_warnings is not None:
        precomputed_target_warnings = list(target_context_warnings)
    else:
        precomputed_target_warnings = collect_target_context_warnings(
            conn,
            ctx,
            task_ref=resolved_task_ref,
            target_worktree_path=precomputed_target_worktree_path,
            enforce_branch=deleted_note is None and system_absent_note is None,
        )
    if system_absent_note is not None:
        _LOG.warning(system_absent_note)
        precomputed_target_warnings.append(system_absent_note)
    if deleted_note is not None:
        _LOG.warning(deleted_note)
        precomputed_target_warnings.append(deleted_note)
    return ctx, precomputed_target_warnings


def _record_decision_with_conn(
    conn: sqlite3.Connection,
    *,
    session: str,
    decision: str,
    rationale: str | None = None,
    actor: WriteActor | None = None,
    task_ref: str | None = None,
    event_id: str | None = None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    total_tokens: int | None = None,
    changed_files: list[str] | None = None,
    slice_number: int | None = None,
    decision_origin: str | None = None,
    refresh_rationale_on_conflict: bool = False,
    prepared_task_ref: str | None = None,
    resolved_ctx: ResolvedWriteContext | None = None,
    target_context_warnings: list[str] | None = None,
    precomputed_target_worktree_path: str | None = None,
    supersedes_decision_id: int | None = None,
    reversal_cause: str | None = None,
    influences: Sequence[Mapping[str, Any]] | None = None,
    prepare_receipt: Callable[[dict], None] | None = None,
) -> dict:
    if decision_origin is not None and decision_origin not in {"agent", "system"}:
        return _envelope(
            ok=False,
            tool="record_decision",
            data={"error": (f"decision_origin must be 'agent' or 'system' (or omitted); got {decision_origin!r}")},
        )
    resolved_task_ref = prepared_task_ref or _resolve_task_ref(conn, task_ref)

    def checked_receipt(receipt: dict) -> dict:
        if prepare_receipt is not None and receipt["ok"]:
            prepare_receipt(receipt)
        return receipt

    # DURREV-HARM-03: pure-SQL idempotency short-circuit BEFORE actor resolve.
    # A replayed event_id must return ok=True/idempotent without git shell-out
    # (and without BranchMismatchError from a different branch). The hoist still
    # keeps resolve above lock-taking DML (claim_projection_event INSERT).
    if event_id is not None and not refresh_rationale_on_conflict:
        prior_event = fetch_projection_event(conn, event_id)
        if prior_event is not None:
            return checked_receipt(_idempotent_decision_envelope(conn, prior_event, task_ref=resolved_task_ref))

    if resolved_ctx is not None and target_context_warnings is not None:
        ctx, precomputed_target_warnings = resolved_ctx, target_context_warnings
    else:
        ctx, precomputed_target_warnings = _decision_context(
            conn,
            resolved_task_ref,
            actor,
            decision_origin,
            resolved_ctx,
            target_context_warnings,
            precomputed_target_worktree_path,
        )
    # Serialize the decision key, parent validation and receipt check with
    # competing writers. Context probes finish before the writer lock.
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    existing_event = fetch_projection_event(conn, event_id)
    # Genuine event-id idempotency (no refresh asked) short-circuits. When the
    # caller opted into refresh_rationale_on_conflict, a reused event_id must
    # still reach the UPSERT so newest-wins content is applied — otherwise a
    # successful envelope silently keeps the stale rationale
    # (PLAN0181-S2GATE2-EVENTID-BYPASSES-REFRESH-01).
    # A concurrent event may land while actor resolution runs.
    if existing_event is not None and not refresh_rationale_on_conflict:
        return checked_receipt(_idempotent_decision_envelope(conn, existing_event, task_ref=resolved_task_ref))
    existing_before = conn.execute(
        "SELECT id FROM decisions WHERE task_ref = ? AND decision = ? AND session = ?",
        (resolved_task_ref, decision, session),
    ).fetchone()
    # Refresh still skips the short-circuit above, but only for *this* decision
    # row. complete_projection_event unconditionally rebinds target_id; without
    # an ownership check a reused event_id with refresh=True rebinds an event
    # owned by decision A onto decision B, and a later A retry then short-
    # circuits to B's row as "idempotent" success
    # (PLAN0181-S2GATE3-EVENTID-REBINDS-TO-OTHER-DECISION-01).
    if existing_event is not None and refresh_rationale_on_conflict:
        event_target_table = existing_event["target_table"]
        event_target_id = existing_event["target_id"]
        owns_this_row = (
            existing_before is not None
            and event_target_table == "decisions"
            and event_target_id is not None
            and int(event_target_id) == int(existing_before["id"])
        )
        if not owns_this_row:
            return _envelope(
                ok=False,
                tool="record_decision",
                data={
                    "error": (
                        "event_id already targets a different decision "
                        f"(target_table={event_target_table!r}, "
                        f"target_id={event_target_id!r}); refusing to rebind "
                        "under refresh_rationale_on_conflict"
                    )
                },
            )
    # ctx and precomputed_target_warnings were resolved above the lock so
    # git/subprocess work never runs under RESERVED ([CON-18], [internal]).
    warnings: list[str] = []
    rationale_warning = _decision_rationale_size_warning(decision, rationale)
    if rationale_warning is not None:
        warnings.append(rationale_warning)
    if not ctx.model and not ctx.model_label:
        warnings.append(
            "actor is missing model/model_label; decision will render without model identity. Pass actor.model and actor.model_label for accurate provenance."
        )
    warnings.extend(precomputed_target_warnings)
    changed_files_json = json.dumps(changed_files) if changed_files is not None else "[]"
    # Blank/whitespace-only rationale is absent (NULL) for the conflict path:
    # COALESCE(excluded.rationale, decisions.rationale) only preserves on SQL
    # NULL, and size validation already treats blank as absent — binding ''
    # would wipe a stored envelope while reporting ok=True
    # (PLAN0181-S2GATE2-COALESCE-BLANK-WIPES-ENVELOPE-01).
    if rationale is not None and _normalize_optional_text(rationale) is None:
        rationale = None
    # Default is append-only idempotency (DO NOTHING). Callers that need
    # newest-wins content on a stable (task_ref, decision, session) key opt into
    # DO UPDATE of every descriptive column the INSERT supplies — never the
    # conflict key (task_ref, decision, session) or creation facts like
    # created_at (PLAN0181-S2CREATEDAT-01). Omitted nullable args are no-change
    # via COALESCE(excluded.X, decisions.X), not NULL erasure — including
    # rationale (PLAN0181-S2RATIONALEWIPE-01). Blank/whitespace rationale is
    # normalized to NULL above so COALESCE preserves rather than overwriting.
    # A refreshing caller therefore cannot clear a stored rationale back to
    # NULL via this path; that is a deliberate, documented limit matching the
    # changed_files_json note below.
    # changed_files_json is never NULL (bound as '[]' when omitted); treat '[]'
    # as omitted so a refresh that does not mention files cannot wipe a stored
    # list — same deliberate limit, not a path to clear the list
    # (PLAN0181-S2FREEZEREST-01) [CON-05][OBS-12][AGT-10].
    on_conflict = (
        "ON CONFLICT(task_ref, decision, session) DO UPDATE SET "
        # Omitted/blank rationale is no-change; callers cannot clear to NULL here.
        "rationale = COALESCE(excluded.rationale, decisions.rationale), "
        "lane_id = COALESCE(excluded.lane_id, decisions.lane_id), "
        "agent = COALESCE(excluded.agent, decisions.agent), "
        "harness = COALESCE(excluded.harness, decisions.harness), "
        "model = COALESCE(excluded.model, decisions.model), "
        "model_label = COALESCE(excluded.model_label, decisions.model_label), "
        "reasoning_level = COALESCE(excluded.reasoning_level, decisions.reasoning_level), "
        "input_tokens = COALESCE(excluded.input_tokens, decisions.input_tokens), "
        "output_tokens = COALESCE(excluded.output_tokens, decisions.output_tokens), "
        "total_tokens = COALESCE(excluded.total_tokens, decisions.total_tokens), "
        "branch = COALESCE(excluded.branch, decisions.branch), "
        "commit_sha = COALESCE(excluded.commit_sha, decisions.commit_sha), "
        # '[]' means omitted — refreshing callers cannot clear a stored file list.
        "changed_files_json = COALESCE(NULLIF(excluded.changed_files_json, '[]'), decisions.changed_files_json), "
        "slice_number = COALESCE(excluded.slice_number, decisions.slice_number), "
        "decision_origin = COALESCE(excluded.decision_origin, decisions.decision_origin), "
        "supersedes_decision_id = COALESCE(excluded.supersedes_decision_id, decisions.supersedes_decision_id), "
        "reversal_cause = COALESCE(excluded.reversal_cause, decisions.reversal_cause)"
        if refresh_rationale_on_conflict
        else "ON CONFLICT(task_ref, decision, session) DO NOTHING"
    )
    should_hydrate = bool(ctx.lane_id) and input_tokens is None and output_tokens is None and total_tokens is None
    if supersedes_decision_id is not None:
        if (
            refresh_rationale_on_conflict
            and existing_before is not None
            and supersedes_decision_id == existing_before[0]
        ):
            return _envelope(
                ok=False,
                tool="record_decision",
                task_ref=resolved_task_ref,
                data={"error": f"Decision {supersedes_decision_id} cannot supersede itself"},
            )
        target = conn.execute("SELECT id FROM decisions WHERE id = ?", (supersedes_decision_id,)).fetchone()
        if target is None:
            return _envelope(
                ok=False,
                tool="record_decision",
                data={
                    "error": f"supersedes_decision_id {supersedes_decision_id} does not reference an existing decision"
                },
                task_ref=resolved_task_ref,
            )
    # Conflict refreshes keep the original token attribution.
    if should_hydrate and existing_before is None:
        input_tokens, output_tokens, total_tokens = _hydrate_decision_tokens_from_turn_metrics(
            conn, task_ref=resolved_task_ref, lane_id=ctx.lane_id
        )
    elif total_tokens is None and input_tokens is not None and output_tokens is not None:
        total_tokens = input_tokens + output_tokens
    if existing_before is None or refresh_rationale_on_conflict:
        # Freeze legacy source identities before an insert can occupy an ID
        # previously used only as an opaque label.
        ensure_decision_influences_schema(conn)
    cur = conn.execute(
        f"""
        INSERT INTO decisions (
            task_ref, lane_id, session, decision, rationale, agent, harness,
            model, model_label, reasoning_level,
            input_tokens, output_tokens, total_tokens,
            branch, commit_sha, changed_files_json, slice_number, decision_origin,
            supersedes_decision_id, reversal_cause, created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
        {on_conflict}
        """,
        (
            resolved_task_ref,
            ctx.lane_id,
            session,
            decision,
            rationale,
            ctx.agent,
            ctx.harness,
            ctx.model,
            ctx.model_label,
            ctx.reasoning_level,
            input_tokens,
            output_tokens,
            total_tokens,
            ctx.branch,
            ctx.commit_sha,
            changed_files_json,
            slice_number,
            decision_origin,
            supersedes_decision_id,
            reversal_cause,
        ),
    )
    stored = conn.execute(
        "SELECT * FROM decisions WHERE task_ref = ? AND decision = ? AND session = ?",
        (resolved_task_ref, decision, session),
    ).fetchone()
    decision_row = _row_to_dict(stored)
    affected_id = int(stored["id"]) if stored is not None else None
    if cur.rowcount and affected_id is not None and decision_row is not None:
        decision_row["canon_rules_cited_json"] = record_decision_influences(
            conn,
            affected_id,
            rationale=decision_row["rationale"] or "",
            reversal_cause=decision_row["reversal_cause"],
            supersedes_decision_id=decision_row["supersedes_decision_id"],
            influences=influences,
            created_at=decision_row["created_at"] if existing_before is None else None,
        )
    # The statement's rowcount distinguishes DO NOTHING from a mutation.
    if not cur.rowcount:
        mutation_operation = "noop"
    elif existing_before is None:
        mutation_operation = "insert"
    else:
        mutation_operation = "update"
    task_revision = _current_task_revision(conn, resolved_task_ref)
    receipt = _envelope(
        ok=True,
        tool="record_decision",
        data={"decision": decision_row, "idempotent": mutation_operation == "noop"},
        task_ref=resolved_task_ref,
        mutation={
            "entity": "decision",
            "operation": mutation_operation,
            "affected_ids": [affected_id] if affected_id is not None else [],
            "task_revision": task_revision,
        },
        warnings=warnings if warnings else None,
    )
    # Receipt preparation can raise to roll back the decision and its influence
    # links. Claim a new event ID only after the exact projected receipt fits.
    checked_receipt(receipt)
    if affected_id is not None:
        if existing_event is None:
            claim_projection_event(
                conn,
                event_id=event_id,
                tool_name="record_event.decision",
                target_table="decisions",
                task_ref=resolved_task_ref,
            )
        complete_projection_event(
            conn, event_id=event_id, target_table="decisions", target_id=affected_id, task_ref=resolved_task_ref
        )
    return receipt


def get_canon_reversal_metrics(conn: sqlite3.Connection, task_ref: str | None = None) -> dict:
    """Count recorded reversals and report Canon reversals per recorded decision."""
    task_filter = "WHERE task_ref = ?" if task_ref is not None else ""
    groups = conn.execute(
        f"""
        SELECT CASE
                   WHEN supersedes_decision_id != id
                        AND LOWER(reversal_cause) LIKE 'canon:%'
                        AND LENGTH(TRIM(substr(reversal_cause, 7))) > 0
                   THEN UPPER(TRIM(substr(reversal_cause, 7)))
               END AS rule_id,
               COUNT(*) AS decisions_total,
               COUNT(CASE WHEN supersedes_decision_id != id THEN 1 END) AS reversals_total
        FROM decisions
        {task_filter}
        GROUP BY rule_id
        """,
        (task_ref,) if task_ref is not None else (),
    )
    total_decisions = reversals_total = 0
    by_rule_id: dict[str, int] = {}
    for rule_id, decisions_count, reversals_count in groups:
        total_decisions += decisions_count
        reversals_total += reversals_count
        if rule_id is not None:
            by_rule_id[rule_id] = decisions_count
    canon_reversals = sum(by_rule_id.values())
    return {
        "total_decisions": total_decisions,
        "reversals_total": reversals_total,
        "canon_reversals": canon_reversals,
        "canon_reversal_rate": canon_reversals / total_decisions if total_decisions else 0.0,
        "by_rule_id": by_rule_id,
    }


def update_next_actions(
    operation: str,
    action_id: int | None = None,
    action: str | None = None,
    priority: int | None = None,
    status: str | None = None,
    actor: WriteActor | None = None,
    task_ref: str | None = None,
) -> dict:
    valid_operations = {"add", "update", "complete", "skip"}
    if operation not in valid_operations:
        return _envelope(
            ok=False,
            tool="update_next_actions",
            data={"error": f"Invalid operation. Valid: {', '.join(sorted(valid_operations))}"},
        )
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        ctx = _resolve_write_actor(conn, actor, task_ref=resolved_task_ref)
        warnings = collect_target_context_warnings(conn, ctx, task_ref=resolved_task_ref)
        task_revision = _current_task_revision(conn, resolved_task_ref)
        if operation == "add":
            if not action:
                return _envelope(
                    ok=False,
                    tool="update_next_actions",
                    data={"error": "action is required for add."},
                    task_ref=resolved_task_ref,
                )
            cur = conn.execute(
                """
                INSERT INTO next_actions (task_ref, lane_id, action, priority, status, agent, branch, commit_sha, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'pending', ?, ?, ?, datetime('now'), datetime('now'))
                """,
                (
                    resolved_task_ref,
                    ctx.lane_id,
                    action,
                    priority if priority is not None else 100,
                    ctx.agent,
                    ctx.branch,
                    ctx.commit_sha,
                ),
            )
            action_row = _row_to_dict(
                conn.execute("SELECT * FROM next_actions WHERE id = ?", (cur.lastrowid,)).fetchone()
            )
            return _envelope(
                ok=True,
                tool="update_next_actions",
                data={"operation": operation, "action": action_row},
                task_ref=resolved_task_ref,
                mutation={
                    "entity": "next_action",
                    "operation": "insert",
                    "affected_ids": [cur.lastrowid],
                    "task_revision": task_revision,
                },
                warnings=warnings or None,
            )
        if action_id is None:
            return _envelope(
                ok=False,
                tool="update_next_actions",
                data={"error": "action_id is required for update/complete/skip."},
                task_ref=resolved_task_ref,
            )
        existing = conn.execute(
            "SELECT * FROM next_actions WHERE id = ? AND task_ref = ?", (action_id, resolved_task_ref)
        ).fetchone()
        if existing is None:
            return _envelope(
                ok=False,
                tool="update_next_actions",
                data={"error": "Action not found for task_ref."},
                task_ref=resolved_task_ref,
            )
        if operation == "update":
            if action is None and priority is None and status is None:
                return _envelope(
                    ok=False,
                    tool="update_next_actions",
                    data={"error": "At least one of action, priority, or status is required for update."},
                    task_ref=resolved_task_ref,
                )
            use_status = status if status is not None else str(existing["status"])
            if use_status not in ACTION_STATUSES:
                return _envelope(
                    ok=False,
                    tool="update_next_actions",
                    data={"error": "Invalid status value."},
                    task_ref=resolved_task_ref,
                )
            conn.execute(
                "UPDATE next_actions SET action = ?, priority = ?, status = ?, agent = ?, branch = ?, commit_sha = ?, lane_id = COALESCE(lane_id, ?), updated_at = datetime('now') WHERE id = ? AND task_ref = ?",
                (
                    action if action is not None else str(existing["action"]),
                    priority if priority is not None else int(existing["priority"]),
                    use_status,
                    ctx.agent,
                    ctx.branch,
                    ctx.commit_sha,
                    ctx.lane_id,
                    action_id,
                    resolved_task_ref,
                ),
            )
        elif operation == "complete":
            conn.execute(
                "UPDATE next_actions SET status = 'done', agent = ?, branch = ?, commit_sha = ?, lane_id = COALESCE(lane_id, ?), updated_at = datetime('now') WHERE id = ? AND task_ref = ?",
                (ctx.agent, ctx.branch, ctx.commit_sha, ctx.lane_id, action_id, resolved_task_ref),
            )
        else:
            conn.execute(
                "UPDATE next_actions SET status = 'skipped', agent = ?, branch = ?, commit_sha = ?, lane_id = COALESCE(lane_id, ?), updated_at = datetime('now') WHERE id = ? AND task_ref = ?",
                (ctx.agent, ctx.branch, ctx.commit_sha, ctx.lane_id, action_id, resolved_task_ref),
            )
        action_row = _row_to_dict(conn.execute("SELECT * FROM next_actions WHERE id = ?", (action_id,)).fetchone())
        return _envelope(
            ok=True,
            tool="update_next_actions",
            data={"operation": operation, "action": action_row},
            task_ref=resolved_task_ref,
            mutation={
                "entity": "next_action",
                "operation": operation,
                "affected_ids": [action_id],
                "task_revision": task_revision,
            },
            warnings=warnings or None,
        )


def list_next_actions(
    task_ref: str | None = None,
    lane_id: str | None = None,
    status: str = "all",
    limit: int = 100,
    offset: int = 0,
) -> dict:
    valid_statuses = {"all", *ACTION_STATUSES}
    if status not in valid_statuses:
        return _envelope(
            ok=False,
            tool="list_next_actions",
            data={"error": f"Invalid status. Valid: {', '.join(sorted(valid_statuses))}"},
        )
    limit = max(1, limit)
    offset = max(0, offset)
    normalized_lane_id = _normalize_optional_text(lane_id)
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        params: list[object] = [resolved_task_ref]
        where_sql = "task_ref = ?"
        if normalized_lane_id is not None:
            where_sql += " AND lane_id = ?"
            params.append(normalized_lane_id)
        if status != "all":
            where_sql += " AND status = ?"
            params.append(status)
        total = int(
            conn.execute(f"SELECT COUNT(*) AS count FROM next_actions WHERE {where_sql}", tuple(params)).fetchone()[
                "count"
            ]
        )
        rows = [
            dict(row)
            for row in conn.execute(
                f"SELECT * FROM next_actions WHERE {where_sql} ORDER BY priority ASC, updated_at DESC, id DESC LIMIT ? OFFSET ?",
                (*params, limit, offset),
            ).fetchall()
        ]
        return _envelope(
            ok=True,
            tool="list_next_actions",
            data={
                "lane_id": normalized_lane_id,
                "status": status,
                "total_matching": total,
                "returned": len(rows),
                "has_more": offset + len(rows) < total,
                "actions": rows,
            },
            task_ref=resolved_task_ref,
        )


def record_test_result(
    session: str,
    command: str,
    passed: bool,
    result: str | None = None,
    traces: Sequence[str] | None = None,
    exit_code: int | None = None,
    actor: WriteActor | None = None,
    task_ref: str | None = None,
    event_id: str | None = None,
) -> dict:
    summarized_result = _summarize_test_result(result)
    normalized_traces, traces_error = _normalize_test_traces_payload(traces, fallback_result=result)
    if traces_error is not None:
        return _envelope(ok=False, tool="record_test_result", data={"error": traces_error})
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)

        def _idempotent_test_envelope(existing_event: sqlite3.Row) -> dict:
            existing_test = None
            if existing_event["target_table"] == "verified_tests" and existing_event["target_id"] is not None:
                existing_test = conn.execute(
                    "SELECT * FROM verified_tests WHERE id = ?",
                    (existing_event["target_id"],),
                ).fetchone()
            test_row = _row_to_dict(existing_test)
            event_task_ref = existing_event["task_ref"] or resolved_task_ref
            task_revision = _current_task_revision(conn, str(event_task_ref)) if event_task_ref else None
            affected_id = int(existing_event["target_id"]) if existing_event["target_id"] is not None else None
            return _envelope(
                ok=True,
                tool="record_test_result",
                data={"test": test_row, "idempotent": True},
                task_ref=str(event_task_ref) if event_task_ref else None,
                mutation={
                    "entity": "verified_test",
                    "operation": "noop",
                    "affected_ids": [affected_id] if affected_id is not None else [],
                    "task_revision": task_revision,
                },
            )

        # DURREV-HARM-03: pure-SQL idempotency before resolve (no git on replay).
        if event_id is not None:
            prior_event = fetch_projection_event(conn, event_id)
            if prior_event is not None:
                return _idempotent_test_envelope(prior_event)

        # [CON-18][internal]: claim_projection_event takes RESERVED; resolve
        # actor (git/subprocess) and target-context warnings before the claim.
        from .review_findings_updates import _LOG, _deleted_target_branch_note

        deleted_note = _deleted_target_branch_note(conn, resolved_task_ref)
        ctx = _resolve_write_actor(
            conn, actor, task_ref=resolved_task_ref, allow_missing_worktree_fallback=deleted_note is not None
        )
        warnings = collect_target_context_warnings(
            conn, ctx, task_ref=resolved_task_ref, enforce_branch=deleted_note is None
        )
        if deleted_note is not None:
            _LOG.warning(deleted_note)
            warnings.append(deleted_note)
        existing_event = claim_projection_event(
            conn,
            event_id=event_id,
            tool_name="record_event.test_result",
            target_table="verified_tests",
            task_ref=resolved_task_ref,
        )
        if existing_event is not None:
            return _idempotent_test_envelope(existing_event)
        task_revision = _current_task_revision(conn, resolved_task_ref)
        cur = conn.execute(
            """
            INSERT INTO verified_tests (task_ref, lane_id, command, passed, exit_code, result, session, agent, branch, commit_sha, verified_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
            """,
            (
                resolved_task_ref,
                ctx.lane_id,
                command,
                1 if passed else 0,
                exit_code,
                summarized_result,
                session,
                ctx.agent,
                ctx.branch,
                ctx.commit_sha,
            ),
        )
        for trace_order, trace in enumerate(normalized_traces):
            conn.execute(
                """
                INSERT INTO test_traces (verified_test_id, task_ref, trace_order, trace, created_at)
                VALUES (?, ?, ?, ?, datetime('now'))
                """,
                (cur.lastrowid, resolved_task_ref, trace_order, trace),
            )
        test_row = _row_to_dict(conn.execute("SELECT * FROM verified_tests WHERE id = ?", (cur.lastrowid,)).fetchone())
        if test_row is not None:
            test_row["trace_count"] = len(normalized_traces)
        complete_projection_event(
            conn,
            event_id=event_id,
            target_table="verified_tests",
            target_id=cur.lastrowid,
            task_ref=resolved_task_ref,
        )
        return _envelope(
            ok=True,
            tool="record_test_result",
            data={"test": test_row, "idempotent": False},
            task_ref=resolved_task_ref,
            mutation={
                "entity": "verified_test",
                "operation": "insert",
                "affected_ids": [cur.lastrowid],
                "task_revision": task_revision,
            },
            warnings=warnings or None,
        )


def report_blocker(
    operation: str,
    description: str | None = None,
    blocker_id: int | None = None,
    actor: WriteActor | None = None,
    task_ref: str | None = None,
    lane_id: str | None = None,
) -> dict:
    """Public entry: delegate, then embed a newly added blocker description after it commits."""
    result = _report_blocker_impl(
        operation,
        description=description,
        blocker_id=blocker_id,
        actor=actor,
        task_ref=task_ref,
        lane_id=lane_id,
    )
    if operation == "add" and result.get("ok"):
        blocker = result.get("data", {}).get("blocker") or {}
        # Capture outcome into side_effect_failures + warnings (same shape as
        # close_slice). Primary write stays ok; embed is non-fatal
        # ([DATA-13], [OBS-08], [RES-02]).
        try:
            outcome = embed_concept_on_write(
                "blocker.description",
                blocker.get("id"),
                str(blocker.get("task_ref")),
                blocker.get("description"),
            )
            if outcome == "failed":
                msg = "embed_concept_on_write failed during report_blocker: provider/store returned failed"
                _surface_side_effect_failure(
                    result,
                    effect="embed_concept_on_write",
                    detail=msg,
                    error_class="system",
                )
        except Exception as exc:
            msg = f"embed_concept_on_write failed during report_blocker: {exc}"
            _surface_side_effect_failure(
                result,
                effect="embed_concept_on_write",
                detail=msg,
                error_class=_side_effect_error_class(exc),
            )
        # Advisory only: lookup runs after the blocker row (and embed hook)
        # have committed and cannot abort or mask the write result.
        attach_related_prior(
            result,
            query=str(blocker.get("description") or description or ""),
            task_ref=str(blocker.get("task_ref") or result.get("task_ref") or "") or None,
        )
    return result


def _report_blocker_impl(
    operation: str,
    description: str | None = None,
    blocker_id: int | None = None,
    actor: WriteActor | None = None,
    task_ref: str | None = None,
    lane_id: str | None = None,
) -> dict:
    valid_operations = {"add", "resolve", "reopen"}
    if operation not in valid_operations:
        return _envelope(
            ok=False,
            tool="report_blocker",
            data={"error": f"Invalid operation. Valid: {', '.join(sorted(valid_operations))}"},
        )
    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        ctx = _resolve_write_actor(conn, actor, task_ref=resolved_task_ref)
        warnings = collect_target_context_warnings(conn, ctx, task_ref=resolved_task_ref)
        task_revision = _current_task_revision(conn, resolved_task_ref)
        if operation == "add":
            if not description:
                return _envelope(
                    ok=False,
                    tool="report_blocker",
                    data={"error": "description is required for add."},
                    task_ref=resolved_task_ref,
                )
            resolved_lane_id = _normalize_optional_text(lane_id)
            if resolved_lane_id is None:
                resolved_lane_id = ctx.lane_id
            cur = conn.execute(
                """
                INSERT INTO blockers (task_ref, lane_id, description, status, agent, branch, commit_sha, resolved_at, created_at)
                VALUES (?, ?, ?, 'open', ?, ?, ?, NULL, datetime('now'))
                """,
                (resolved_task_ref, resolved_lane_id, description, ctx.agent, ctx.branch, ctx.commit_sha),
            )
            blocker_row = _row_to_dict(conn.execute("SELECT * FROM blockers WHERE id = ?", (cur.lastrowid,)).fetchone())
            return _envelope(
                ok=True,
                tool="report_blocker",
                data={"operation": operation, "blocker": blocker_row},
                task_ref=resolved_task_ref,
                mutation={
                    "entity": "blocker",
                    "operation": "insert",
                    "affected_ids": [cur.lastrowid],
                    "task_revision": task_revision,
                },
                warnings=warnings or None,
            )
        if blocker_id is None:
            return _envelope(
                ok=False,
                tool="report_blocker",
                data={"error": "blocker_id is required for resolve/reopen."},
                task_ref=resolved_task_ref,
            )
        existing = conn.execute(
            "SELECT * FROM blockers WHERE id = ? AND task_ref = ?", (blocker_id, resolved_task_ref)
        ).fetchone()
        if existing is None:
            return _envelope(
                ok=False,
                tool="report_blocker",
                data={"error": "Blocker not found for task_ref."},
                task_ref=resolved_task_ref,
            )
        if operation == "resolve":
            conn.execute(
                "UPDATE blockers SET status = 'resolved', resolved_at = datetime('now'), agent = ?, branch = ?, commit_sha = ?, lane_id = COALESCE(lane_id, ?) WHERE id = ? AND task_ref = ?",
                (ctx.agent, ctx.branch, ctx.commit_sha, ctx.lane_id, blocker_id, resolved_task_ref),
            )
        else:
            conn.execute(
                "UPDATE blockers SET status = 'open', resolved_at = NULL, agent = ?, branch = ?, commit_sha = ?, lane_id = COALESCE(lane_id, ?) WHERE id = ? AND task_ref = ?",
                (ctx.agent, ctx.branch, ctx.commit_sha, ctx.lane_id, blocker_id, resolved_task_ref),
            )
        blocker_row = _row_to_dict(conn.execute("SELECT * FROM blockers WHERE id = ?", (blocker_id,)).fetchone())
        return _envelope(
            ok=True,
            tool="report_blocker",
            data={"operation": operation, "blocker": blocker_row},
            task_ref=resolved_task_ref,
            mutation={
                "entity": "blocker",
                "operation": operation,
                "affected_ids": [blocker_id],
                "task_revision": task_revision,
            },
            warnings=warnings or None,
        )


def _collect_task_provenance_integrity(conn: sqlite3.Connection, task_ref: str) -> dict:
    # Resolve typed decisions and their binding within the same read snapshot.
    missing_actor = "(agent IS NULL OR TRIM(agent) = '' OR branch IS NULL OR TRIM(branch) = '')"
    native_fact = immutable_fact_condition()
    decisions = conn.execute(
        f"SELECT *, {native_fact} AS native_fact FROM decisions WHERE task_ref = ?"
        f" AND ({missing_actor} OR {native_fact}) ORDER BY id DESC",
        (task_ref,),
    ).fetchall()
    decision_issues = []
    for row in decisions:
        reason = native_fact_provenance_issue(conn, row) if row["native_fact"] else None
        if row["native_fact"] and reason is None:
            continue
        item = {k: row[k] for k in ("agent", "branch", "commit_sha")}
        item["row_id"] = row["id"]
        if reason is not None:
            item["reason"] = reason
        decision_issues.append(item)

    total_issues = len(decision_issues)
    table_checks: dict[str, dict[str, object]] = {"decisions": {"count": total_issues, "items": decision_issues}}
    for table_name in (
        "blockers",
        "next_actions",
        "verified_tests",
        "review_findings",
        "worker_reports",
        "lane_messages",
    ):
        rows = conn.execute(
            f"SELECT id AS row_id, agent, branch, commit_sha FROM {table_name}"
            f" WHERE task_ref = ? AND {missing_actor} ORDER BY id DESC",
            (task_ref,),
        ).fetchall()
        items = [
            {
                "row_id": int(row["row_id"]),
                "agent": row["agent"],
                "branch": row["branch"],
                "commit_sha": row["commit_sha"],
            }
            for row in rows
        ]
        table_checks[table_name] = {"count": len(items), "items": items}
        total_issues += len(items)
    active_row = conn.execute(
        "SELECT updated_by, updated_branch, updated_commit_sha FROM handoff_state WHERE task_ref = ?",
        (task_ref,),
    ).fetchone()
    active_missing = None
    if active_row is not None:
        missing = (
            _normalize_optional_text(active_row["updated_by"]) is None
            or _normalize_optional_text(active_row["updated_branch"]) is None
        )
        active_missing = {
            "count": 1 if missing else 0,
            "is_violation": missing,
            "updated_by": active_row["updated_by"],
            "updated_branch": active_row["updated_branch"],
            "updated_commit_sha": active_row["updated_commit_sha"],
        }
        total_issues += 1 if missing else 0
    return {
        "healthy": total_issues == 0,
        "total_issues": total_issues,
        "tables": table_checks,
        "active_state": active_missing,
    }


def _slice_complete_decision_rows(
    conn: sqlite3.Connection,
    task_ref: str,
    *,
    commit_sha: str | None = None,
) -> list:
    """Load slice-complete decision rows for a task, optionally exact-commit filtered.

    Escape the literal underscores: '_' is a single-char SQL LIKE wildcard,
    so an unescaped pattern false-matches unrelated decisions.
    """
    if commit_sha is not None:
        rows = conn.execute(
            r"""
            SELECT id, decision, rationale, created_at, commit_sha, branch
            FROM decisions
            WHERE task_ref = ?
              AND commit_sha = ?
              AND (
                decision LIKE 'slice\_complete\_%' ESCAPE '\'
                OR decision LIKE '%\_slice\_complete\_%' ESCAPE '\'
              )
            ORDER BY id DESC
            """,
            (task_ref, commit_sha),
        ).fetchall()
    else:
        rows = conn.execute(
            r"""
            SELECT id, decision, rationale, created_at, commit_sha, branch
            FROM decisions
            WHERE task_ref = ?
              AND (
                decision LIKE 'slice\_complete\_%' ESCAPE '\'
                OR decision LIKE '%\_slice\_complete\_%' ESCAPE '\'
              )
            ORDER BY id DESC
            """,
            (task_ref,),
        ).fetchall()
    return [row for row in rows if is_slice_complete_decision(str(row["decision"]))]


def _decision_commit_is_reachable_ancestor(decision_commit: str | None, head_commit: str | None) -> bool:
    """True when the decision commit equals HEAD or is a git ancestor of HEAD (T7)."""
    from .shared_write_context import _git_is_ancestor  # noqa: PLC0415

    return _git_is_ancestor(decision_commit, head_commit) is True


def _decision_commit_ancestor_distance(decision_commit: str | None, head_commit: str | None) -> int | None:
    """Commits between the satisfying decision commit and HEAD (S5-A-01).

    0 for an exact-HEAD match; N for a reachable ancestor N commits behind HEAD;
    None when git cannot answer (missing SHAs, non-git workspace, unknown objects).
    """
    from .shared_primitives import _normalize_optional_text as _norm  # noqa: PLC0415
    from .shared_write_context import _run_cmd  # noqa: PLC0415

    ancestor = _norm(decision_commit)
    head = _norm(head_commit)
    if ancestor is None or head is None:
        return None
    if ancestor == head:
        return 0
    try:
        proc = _run_cmd(["git", "rev-list", "--count", f"{ancestor}..{head}"])
    except Exception:
        return None
    if proc.returncode != 0:
        return None
    try:
        return int(str(proc.stdout).strip())
    except (TypeError, ValueError):
        return None


def _collect_commit_verification_data(
    conn: sqlite3.Connection,
    task_ref: str,
    commit_sha: str | None,
    require_fresh_tests: bool,
    require_summary: bool,
) -> tuple[int, int, list, list, str | None, str | None, int | None]:
    """Collect fresh-test count and commit-level slice decisions.

    Fresh-test counts are latest-per-command at ``commit_sha``: group rows by
    normalized command, keep MAX(id), then count passes and fails. A later
    pass of the same command clears an earlier fail at the same SHA.

    T7: a structured slice decision satisfies close-check when its commit is
    the exact HEAD *or* a reachable ancestor of HEAD (same lineage). S5-A-01
    bounds the ancestor gate: only the MOST RECENT structured slice-complete
    decision for the task may satisfy it (an older ancestor decision cannot
    green the gate past a newer one on a foreign commit), and the receipt
    surfaces ``ancestor_distance`` (commits between the satisfying decision
    commit and HEAD; 0 for the preferred exact-HEAD match). Returns
    ``(fresh_test_count, failed_test_count, slice_decisions, structured,
    satisfied_by_commit, match_kind, ancestor_distance)`` where
    ``match_kind`` is ``"exact"`, ``"reachable_ancestor"``, or ``None``
    when no structured decision qualifies.
    """
    fresh_test_count = 0
    failed_test_count = 0
    commit_slice_decisions: list = []
    match_kind: str | None = None
    satisfied_by_commit: str | None = None
    ancestor_distance: int | None = None
    if require_fresh_tests and commit_sha is not None:
        latest_rows = _latest_fresh_tests_at_commit(conn, task_ref, commit_sha)
        fresh_test_count = sum(1 for row in latest_rows if int(row["passed"]) == 1)
        failed_test_count = sum(1 for row in latest_rows if int(row["passed"]) == 0)
    if require_summary and commit_sha is not None:
        # Fast path: exact HEAD match (historical contract).
        exact_rows = _slice_complete_decision_rows(conn, task_ref, commit_sha=commit_sha)
        exact_structured = [row for row in exact_rows if _has_structured_slice_summary(str(row["rationale"] or ""))]
        if exact_structured:
            commit_slice_decisions = exact_rows
            structured = exact_structured
            match_kind = "exact"
            satisfied_by_commit = _normalize_optional_text(exact_structured[0]["commit_sha"]) or commit_sha
            return (
                fresh_test_count,
                failed_test_count,
                commit_slice_decisions,
                structured,
                satisfied_by_commit,
                match_kind,
                0,
            )

        # T7 / S5-A-01: the ancestor gate is bounded to the MOST RECENT
        # structured slice-complete decision for the task. Only that decision
        # may satisfy the gate via reachable-ancestor (finalize-plan /
        # auto-fix / merge commits legitimately advance HEAD past the last
        # close_slice); an older reachable decision must NOT green the gate
        # when a newer structured decision exists elsewhere.
        candidate_rows = _slice_complete_decision_rows(conn, task_ref, commit_sha=None)
        structured_candidates = [
            row for row in candidate_rows if _has_structured_slice_summary(str(row["rationale"] or ""))
        ]
        latest_structured = structured_candidates[0] if structured_candidates else None
        if latest_structured is not None:
            decision_commit = _normalize_optional_text(latest_structured["commit_sha"])
            if decision_commit is not None and _decision_commit_is_reachable_ancestor(decision_commit, commit_sha):
                match_kind = "reachable_ancestor"
                satisfied_by_commit = decision_commit
                ancestor_distance = _decision_commit_ancestor_distance(decision_commit, commit_sha)
                commit_slice_decisions = [latest_structured]
                return (
                    fresh_test_count,
                    failed_test_count,
                    commit_slice_decisions,
                    [latest_structured],
                    satisfied_by_commit,
                    match_kind,
                    ancestor_distance,
                )
        # Fall through with empty structured (exact miss + most-recent
        # structured decision absent or not a reachable ancestor of HEAD).
        commit_slice_decisions = exact_rows
        return fresh_test_count, failed_test_count, commit_slice_decisions, [], None, None, None
    structured = [row for row in commit_slice_decisions if _has_structured_slice_summary(str(row["rationale"] or ""))]
    return (
        fresh_test_count,
        failed_test_count,
        commit_slice_decisions,
        structured,
        satisfied_by_commit,
        match_kind,
        ancestor_distance,
    )


def _latest_fresh_tests_at_commit(
    conn: sqlite3.Connection,
    task_ref: str,
    commit_sha: str,
) -> list[sqlite3.Row]:
    """Return the newest verified_tests row per normalized command at ``commit_sha``.

    ``verified_tests`` is insert-only, so a flake or red-then-green of the same
    command leaves superseded rows in place. Close-check judges the latest row
    per command (MAX(id)) at HEAD; an older fail does not veto a later pass.
    """
    return conn.execute(
        """
        SELECT vt.id, vt.command, vt.passed
        FROM verified_tests AS vt
        WHERE vt.id IN (
            SELECT MAX(id)
            FROM verified_tests
            WHERE task_ref = ? AND commit_sha = ?
            GROUP BY TRIM(COALESCE(command, ''))
        )
        ORDER BY vt.id ASC
        """,
        (task_ref, commit_sha),
    ).fetchall()


def _failing_fresh_test_identities(
    conn: sqlite3.Connection,
    task_ref: str,
    commit_sha: str | None,
) -> list[str]:
    """Return identities for commands whose latest HEAD row failed."""
    if commit_sha is None:
        return []
    identities: list[str] = []
    for row in _latest_fresh_tests_at_commit(conn, task_ref, commit_sha):
        if int(row["passed"]) != 0:
            continue
        command = str(row["command"] or "").strip() or "<unnamed command>"
        identities.append(f"{command} (id={int(row['id'])})")
    return identities


@dataclass(frozen=True)
class CloseCheckCommandResult:
    command: str
    exit_code: int | None
    stdout: str | None
    stderr: str | None
    launch_error: str | None = None
    timed_out: bool = False

    @property
    def failed(self) -> bool:
        if self.launch_error is not None or self.timed_out:
            return True
        return self.exit_code not in (0, None)


def _resolve_close_check_cwd(conn: sqlite3.Connection, task_ref: str) -> Path:
    """Resolve cwd for configured close-check commands.

    Mirrors ``review_findings_updates._derive_resolve_worktree_path``: derive
    from ``target_branch`` via ``_canonical_worktree_for_task``; fall back to
    ``git_workspace_root`` or ``workspace_root`` for main-target / missing
    worktree rows.
    """
    from .runtime import get_runtime_config
    from .shared_write_context import (
        WorktreeNotFoundError,
        _canonical_worktree_for_task,
        _worktree_derivation_enabled,
    )

    config = get_runtime_config()
    fallback = Path(config.git_workspace_root or config.workspace_root)
    if not _worktree_derivation_enabled():
        return fallback
    row = conn.execute(
        "SELECT target_branch FROM handoff_state WHERE task_ref = ?",
        (task_ref,),
    ).fetchone()
    if row is None:
        return fallback
    target_branch = _normalize_optional_text(row["target_branch"])
    if target_branch is None:
        return fallback
    try:
        worktree = _canonical_worktree_for_task(target_branch, workspace_root=str(config.workspace_root))
    except WorktreeNotFoundError:
        return fallback
    if worktree is None:
        return fallback
    return Path(worktree)


def _kill_close_check_process_group(proc: subprocess.Popen) -> None:
    """Best-effort SIGKILL of the command's whole process group.

    Commands run under ``start_new_session=True`` so the shell is a session /
    process-group leader; killing the group reaps multi-process commands (e.g.
    ``make check-all`` spawning sub-make/compiler/pytest) that would otherwise be
    orphaned when only the direct child is signalled on timeout.
    """
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        # Group already gone, or a platform without POSIX process groups — fall
        # back to killing the direct child so the launcher never lingers.
        try:
            proc.kill()
        except OSError:
            pass


def _run_close_check_commands(
    commands: Sequence[str],
    *,
    cwd: Path,
    timeout_seconds: int,
) -> list[CloseCheckCommandResult]:
    from .agent_errors import _DETAIL_LIMIT, _redact_text

    results: list[CloseCheckCommandResult] = []
    for command in commands:
        normalized = _normalize_optional_text(command)
        if normalized is None:
            continue
        try:
            proc = subprocess.Popen(
                normalized,
                cwd=str(cwd),
                shell=True,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
        except OSError as exc:
            # Command could not be launched at all (e.g. missing cwd or shell).
            results.append(
                CloseCheckCommandResult(
                    command=normalized,
                    exit_code=None,
                    stdout=None,
                    stderr=None,
                    launch_error=str(exc),
                )
            )
            continue
        try:
            stdout, stderr = proc.communicate(timeout=timeout_seconds)
        except subprocess.TimeoutExpired:
            # Kill the whole process group, then drain the pipes so grandchildren
            # are reaped rather than left orphaned past the timeout bound.
            _kill_close_check_process_group(proc)
            try:
                stdout, stderr = proc.communicate(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                stdout, stderr = "", ""
            results.append(
                CloseCheckCommandResult(
                    command=normalized,
                    exit_code=None,
                    stdout=_redact_text(stdout, limit=_DETAIL_LIMIT),
                    stderr=_redact_text(stderr, limit=_DETAIL_LIMIT),
                    launch_error=f"timed out after {timeout_seconds}s",
                    timed_out=True,
                )
            )
            continue
        results.append(
            CloseCheckCommandResult(
                command=normalized,
                exit_code=proc.returncode,
                stdout=_redact_text(stdout, limit=_DETAIL_LIMIT),
                stderr=_redact_text(stderr, limit=_DETAIL_LIMIT),
            )
        )
    return results


def _verification_command_failure_message(result: CloseCheckCommandResult) -> str:
    detail_parts: list[str] = []
    if result.launch_error:
        detail_parts.append(result.launch_error)
    elif result.exit_code is not None:
        detail_parts.append(f"exit {result.exit_code}")
    if result.stdout:
        detail_parts.append(f"stdout: {result.stdout}")
    if result.stderr:
        detail_parts.append(f"stderr: {result.stderr}")
    detail = "; ".join(detail_parts) if detail_parts else "non-zero exit"
    return f"verification_command_failed: {result.command!r} — {detail}"


# Repo-relative path of the always-on brand-check gate. Run from ``close_check_cwd``
# (the worktree / git workspace root), so this resolves against that tree.
_BRAND_CHECK_SCRIPT_RELPATH = "scripts/check_brand.py"


def _run_brand_check_invariant(cwd: Path, *, timeout_seconds: int) -> CloseCheckCommandResult | None:
    """Run the always-on brand-check gate — a repo invariant, not a preference.

    Brand-check must NOT live in the operator-configurable
    ``close_check_required_commands`` list: that list is env-resolved
    (``WORKBAY_HANDOFF_CLOSE_CHECK_REQUIRED_COMMANDS``) and an operator override
    *replaces* it wholesale, so a list entry could be silently dropped. Instead
    this gate runs unconditionally in the close-check path, independent of that
    list, so it cannot be configured out.

    ``scripts/check_brand.py`` ``git grep``s tracked source and exits 1 on a
    forbidden prior-brand token, 0 clean; nonzero is treated fail-closed. The gate
    is skipped only when the script is absent from the close-check cwd (a
    non-monorepo workspace with no brand-check) — a file-presence fact, never an
    operator toggle. Returns ``None`` when skipped, else the command result.
    """
    script = cwd / _BRAND_CHECK_SCRIPT_RELPATH
    if not script.is_file():
        return None
    command = f"{shlex.quote(sys.executable)} {_BRAND_CHECK_SCRIPT_RELPATH}"
    results = _run_close_check_commands((command,), cwd=cwd, timeout_seconds=timeout_seconds)
    return results[0] if results else None


def _brand_check_failure_message(result: CloseCheckCommandResult) -> str:
    prefix = (
        "brand-check invariant failed (forbidden prior-brand token in tracked source): "
        if _brand_check_result_is_token_violation(result)
        else "brand-check gate could not verify the brand invariant: "
    )
    return prefix + _verification_command_failure_message(result)


def _brand_check_result_is_token_violation(result: CloseCheckCommandResult) -> bool:
    return result.exit_code == 1 and "forbidden prior-brand token(s)" in (result.stderr or "")


def _close_check_command_result_to_dict(result: CloseCheckCommandResult) -> dict:
    return {
        "command": result.command,
        "exit_code": result.exit_code,
        "stdout": result.stdout,
        "stderr": result.stderr,
        "launch_error": result.launch_error,
        "timed_out": result.timed_out,
        "failed": result.failed,
    }


def _evaluate_close_failures(
    *,
    active_task_matches: bool,
    active_status: str | None,
    open_blockers: list,
    pending_actions: list,
    open_findings: list,
    review_integrity: dict,
    provenance_integrity: dict,
    require_fresh_tests: bool,
    fresh_test_count: int,
    failed_test_count: int,
    require_current_commit_summary: bool,
    structured_decisions: list,
    working_tree_integrity: dict,
    verification_command_failures: list[str] | None = None,
    failed_test_identities: Sequence[str] | None = None,
) -> list[str]:
    """Evaluate all close-check conditions and return failure messages."""
    failures: list[str] = []
    if not active_task_matches:
        failures.append("Target task is not the active handoff task.")
    if active_status != "done":
        failures.append("Active task status must be 'done'.")
    if open_blockers:
        failures.append("Open blockers must be resolved before close.")
    if pending_actions:
        failures.append("Pending next actions must be done or skipped before close.")
    if open_findings:
        failures.append("Open review findings must be fixed, deferred, or wontfix before close.")
    if not review_integrity["healthy"]:
        failures.append("Review finding integrity checks are not healthy.")
    if not provenance_integrity["healthy"]:
        failures.append("Write provenance integrity checks failed (missing agent/branch metadata).")
    if require_fresh_tests and failed_test_count > 0:
        named = [str(item).strip() for item in (failed_test_identities or ()) if str(item).strip()]
        if named:
            failures.append(
                "Fresh verification for the current commit includes failing run(s): " + ", ".join(named) + "."
            )
        else:
            failures.append("Fresh verification for the current commit includes failing run(s).")
    elif require_fresh_tests and fresh_test_count == 0:
        failures.append("Fresh verification for the current commit is required before close.")
    if require_current_commit_summary and not structured_decisions:
        failures.append(
            "A structured slice-completion summary for the current commit "
            "(or a reachable ancestor commit) is required before close."
        )
    for failure in verification_command_failures or []:
        failures.append(failure)
    if not working_tree_integrity["ok"]:
        unexpected = working_tree_integrity.get("unexpected_dirty") or []
        failures.append(
            "Working tree has drifted from HEAD on "
            f"{len(unexpected)} unexpected path(s). Commit, stash, or add to "
            ".task-state/dirty-allowlist before closing."
        )
    return failures


def _normalize_lane_path(raw: object) -> str | None:
    """Return the repo-relative POSIX form of ``raw``, or ``None`` when unusable.

    Backslashes fold to ``/`` and ``.`` segments drop out. Absolute and
    ``..``-escaping paths are rejected so they can never match a lane.
    """
    if not isinstance(raw, str):
        return None
    candidate = raw.strip().replace("\\", "/")
    if not candidate:
        return None
    pure_path = PurePosixPath(candidate)
    if pure_path.is_absolute() or any(part == ".." for part in pure_path.parts):
        return None
    return "/".join(part for part in pure_path.parts if part not in ("", ".")) or None


def _lane_scope_or_none(
    lane_id: str | None,
    lane_paths: Sequence[str] | None,
) -> tuple[str | None, frozenset[str]] | None:
    """Return the normalised ``(lane_id, lane_paths)`` scope, or ``None`` for task-wide.

    Fails closed (SECD-05): a call with no usable lane identity or paths keeps
    the task-wide gate, and one unusable path drops the whole scope so the
    unscoped gate applies rather than a silently narrower one.
    """
    normalized_lane_id = _normalize_optional_text(lane_id)
    normalized_paths: set[str] = set()
    for raw_path in lane_paths or ():
        normalized = _normalize_lane_path(raw_path)
        if normalized is None:
            return None
        normalized_paths.add(normalized)
    if normalized_lane_id is None and not normalized_paths:
        return None
    return normalized_lane_id, frozenset(normalized_paths)


def _finding_holds_lane_close(finding: Mapping[str, Any], lane_scope: tuple[str | None, frozenset[str]]) -> bool:
    """Return True when an open finding holds a lane-scoped close.

    The finding must sit on the lane (same ``lane_id``, or a file on a lane
    path) and be blocking under review scope v2. Everything else stays
    advisory: it is reported, never dropped, and never holds the close.
    """
    lane_id, lane_paths = lane_scope
    in_lane = lane_id is not None and _normalize_optional_text(finding.get("lane_id")) == lane_id
    if not in_lane:
        row_path = _normalize_lane_path(finding.get("file_path"))
        in_lane = row_path is not None and row_path in lane_paths
    return in_lane and is_blocking(finding)


def handoff_close_check(
    task_ref: str | None = None,
    allow_no_active_task: bool = False,
    enforce: bool = False,
    require_fresh_tests: bool = False,
    current_commit_sha: str | None = None,
    lane_id: str | None = None,
    lane_paths: list[str] | None = None,
) -> dict:
    """Validate that the active task is ready to close.

    Read-only against the filesystem: the gate evaluates native DB state,
    the working tree, and (with ``enforce``) the configured verification
    commands. It renders and writes no projection files.

    Review-finding gate: with neither ``lane_id`` nor ``lane_paths`` every
    open finding holds the close (task-wide, unchanged). With a lane scope
    only open findings on the lane that are blocking under review scope v2
    hold it; the other open findings are returned in
    ``open_findings_advisory`` and never dropped.
    """

    normalized_current_commit_sha = _normalize_optional_text(current_commit_sha)
    lane_scope = _lane_scope_or_none(lane_id, lane_paths)
    # Validate the SHA against the active git repo and auto-expand
    # abbreviated forms to the canonical 40-char hash. Catches the
    # fabricated-SHA bug that poisoned several internal/internal
    # audit-trail rows when callers expanded short SHAs from memory
    # rather than from `git rev-parse`. Bypassed entirely by
    # WORKBAY_HANDOFF_SKIP_SHA_VALIDATION (set in both packages' test
    # conftests so synthetic test SHAs work).
    from .shared_write_context import (  # noqa: PLC0415 - late import avoids circular dependency
        InvalidCommitShaError,
        _validate_and_expand_commit_sha,
    )

    try:
        normalized_current_commit_sha = _validate_and_expand_commit_sha(normalized_current_commit_sha)
    except InvalidCommitShaError as exc:
        return _envelope(
            ok=False,
            tool="handoff_close_check",
            data={"error": str(exc)},
        )
    if require_fresh_tests and normalized_current_commit_sha is None:
        return _envelope(
            ok=False,
            tool="handoff_close_check",
            data={"error": "current_commit_sha required when require_fresh_tests=True"},
        )
    require_current_commit_summary = bool(normalized_current_commit_sha)
    with _get_db_connection() as conn:
        conn.execute("BEGIN")
        from .shared_primitives import LIVE_ACTIVE_STATUSES  # noqa: PLC0415

        if task_ref is None:
            # Bind by row count, not by cwd-tier matching. Falling back to
            # _resolve_workspace_handoff_row here lets close-check silently
            # gate the wrong task whenever multiple in_progress rows exist
            # and one of them happens to match cwd as a prefix or as the
            # canonical workspace_root — same bug class as the pre-fix
            # task-finish identity lookup. Counting rows is sufficient
            # because the only safe no-task_ref case is "exactly one
            # active row in the workspace"; everything else demands an
            # explicit task_ref so the gate cannot misroute.
            placeholders = ",".join(["?"] * len(LIVE_ACTIVE_STATUSES))
            active_rows = conn.execute(
                f"SELECT task_ref FROM handoff_state WHERE status IN ({placeholders})",
                LIVE_ACTIVE_STATUSES,
            ).fetchall()
            if not active_rows:
                recovery = (
                    "No active handoff task found. To run the close gate, pass explicit task_ref "
                    "and full HEAD current_commit_sha; run integrity_check directly for the "
                    "bound task."
                )
                if allow_no_active_task:
                    return _envelope(
                        ok=False,
                        tool="handoff_close_check",
                        data={
                            "ready_to_close": False,
                            "skipped": True,
                            "gates_evaluated": False,
                            "warning": recovery,
                            "reason": "No active handoff task found.",
                        },
                    )
                return _envelope(
                    ok=False,
                    tool="handoff_close_check",
                    data={
                        "ready_to_close": False,
                        "skipped": False,
                        "gates_evaluated": False,
                        "error": recovery,
                    },
                )
            if len(active_rows) > 1:
                candidates = sorted(str(row["task_ref"]) for row in active_rows)
                return _envelope(
                    ok=False,
                    tool="handoff_close_check",
                    data={
                        "error": (
                            "Ambiguous active task: multiple in_progress rows exist. "
                            "Pass task_ref explicitly to bind close-check to the row "
                            "you intend to gate."
                        ),
                        "candidates": candidates,
                    },
                )
            resolved_task_ref = str(active_rows[0]["task_ref"])
        else:
            resolved_task_ref = task_ref
        snapshot = _collect_task_snapshot(conn, resolved_task_ref, max_findings_per_bucket=5)
        active = snapshot["active"]
        active_task_matches = active is not None
        active_status = str(active["status"]) if active is not None else None
        open_blockers = [row for row in snapshot["blockers"] if row.get("status") == BlockerStatus.OPEN]
        pending_actions = [row for row in snapshot["next_actions"] if row.get("status") == ActionStatus.PENDING]
        open_findings = [row for row in snapshot["review_findings"] if row.get("status") == FindingStatus.OPEN]
        open_findings_advisory: list[dict] = []
        if lane_scope is not None:
            # The snapshot keeps only a few open rows per bucket, so the lane gate
            # reads every open row. A lane's blocking finding must not be hidden
            # behind newer unrelated ones.
            all_open = [
                dict(row)
                for row in conn.execute(
                    "SELECT * FROM review_findings WHERE task_ref = ? AND status = 'open' ORDER BY id",
                    (resolved_task_ref,),
                ).fetchall()
            ]
            open_findings = [row for row in all_open if _finding_holds_lane_close(row, lane_scope)]
            holding_ids = {row["id"] for row in open_findings}
            open_findings_advisory = [row for row in all_open if row["id"] not in holding_ids]
        (
            fresh_test_count,
            failed_test_count,
            current_commit_slice_decisions,
            structured_current_commit_decisions,
            handoff_satisfied_by_commit,
            handoff_match_kind,
            handoff_ancestor_distance,
        ) = _collect_commit_verification_data(
            conn,
            resolved_task_ref,
            normalized_current_commit_sha,
            require_fresh_tests,
            require_current_commit_summary,
        )
        failing_fresh_test_identities = (
            _failing_fresh_test_identities(conn, resolved_task_ref, normalized_current_commit_sha)
            if require_fresh_tests
            else []
        )
        from .review_findings import _collect_review_findings_integrity  # noqa: PLC0415

        review_integrity = _collect_review_findings_integrity(
            conn, resolved_task_ref, apply=False, lane_scope=lane_scope
        )
        provenance_integrity = _collect_task_provenance_integrity(conn, resolved_task_ref)
        close_check_cwd = _resolve_close_check_cwd(conn, resolved_task_ref)
    latest_structured_current_commit_decision = (
        structured_current_commit_decisions[0] if structured_current_commit_decisions else None
    )
    from .runtime import get_runtime_config  # noqa: PLC0415
    from .working_tree import _check_working_tree_integrity  # noqa: PLC0415 - late import

    runtime_config = get_runtime_config()
    fallback_root = Path(runtime_config.git_workspace_root or runtime_config.workspace_root)
    if close_check_cwd.resolve() != fallback_root.resolve():
        working_tree_integrity = _check_working_tree_integrity(workspace_root=close_check_cwd)
    else:
        working_tree_integrity = _check_working_tree_integrity()
    command_results: list[CloseCheckCommandResult] = []
    verification_command_failures: list[str] = []
    if enforce and runtime_config.close_check_required_commands:
        command_results = _run_close_check_commands(
            runtime_config.close_check_required_commands,
            cwd=close_check_cwd,
            timeout_seconds=runtime_config.close_check_command_timeout_seconds,
        )
        verification_command_failures = [
            _verification_command_failure_message(result) for result in command_results if result.failed
        ]
    # Always-on brand-check invariant. Runs independent of (and cannot be removed
    # via) the operator-configurable close_check_required_commands list above.
    brand_check_result: CloseCheckCommandResult | None = None
    brand_check_failures: list[str] = []
    if enforce:
        brand_check_result = _run_brand_check_invariant(
            close_check_cwd,
            timeout_seconds=runtime_config.close_check_command_timeout_seconds,
        )
        if brand_check_result is not None and brand_check_result.failed:
            brand_check_failures = [_brand_check_failure_message(brand_check_result)]
    evidenced_unticked: int | None = None
    if enforce:
        from .plan_checklist_rendering import count_evidenced_unticked_boxes  # noqa: PLC0415

        evidenced_unticked = count_evidenced_unticked_boxes(resolved_task_ref)
    failures = _evaluate_close_failures(
        active_task_matches=active_task_matches,
        active_status=active_status,
        open_blockers=open_blockers,
        pending_actions=pending_actions,
        open_findings=open_findings,
        review_integrity=review_integrity,
        provenance_integrity=provenance_integrity,
        require_fresh_tests=require_fresh_tests,
        fresh_test_count=fresh_test_count,
        failed_test_count=failed_test_count,
        failed_test_identities=failing_fresh_test_identities,
        require_current_commit_summary=require_current_commit_summary,
        structured_decisions=structured_current_commit_decisions,
        working_tree_integrity=working_tree_integrity,
        verification_command_failures=verification_command_failures + brand_check_failures,
    )
    if evidenced_unticked is not None and evidenced_unticked > 0:
        failures.append(
            f"{evidenced_unticked} evidenced-but-unticked checklist box(es); "
            "run `make sync-task-plan-checklist APPLY=1` or `make finalize-plan`"
        )
    ready_to_close = len(failures) == 0
    data: dict = {
        "ready_to_close": ready_to_close,
        "checks": {
            "active_task": {
                "matches_target": active_task_matches,
                "status": active_status,
                "is_done": active_status == "done",
            },
            "open_blockers": {
                "count": len(open_blockers),
                "is_violation": len(open_blockers) > 0,
                "items": open_blockers,
            },
            "pending_actions": {
                "count": len(pending_actions),
                "is_violation": len(pending_actions) > 0,
                "items": pending_actions,
            },
            "open_review_findings": {
                "count": len(open_findings),
                "is_violation": len(open_findings) > 0,
                "items": open_findings,
            },
            "review_integrity": review_integrity,
            "write_provenance": provenance_integrity,
            "fresh_tests": {
                "required": require_fresh_tests,
                "current_commit_sha": normalized_current_commit_sha,
                "count": fresh_test_count,
                "failed_count": failed_test_count,
                "is_violation": bool(require_fresh_tests and (fresh_test_count == 0 or failed_test_count > 0)),
            },
            "working_tree_integrity": {
                "ok": working_tree_integrity["ok"],
                "unexpected_dirty": working_tree_integrity.get("unexpected_dirty", []),
                "dirty_paths": working_tree_integrity.get("dirty_paths", []),
                "allowlist_source": working_tree_integrity.get("allowlist_source"),
                "is_violation": not working_tree_integrity["ok"],
            },
            **(
                {
                    "verification_commands": {
                        "required": True,
                        "cwd": str(close_check_cwd),
                        "timeout_seconds": runtime_config.close_check_command_timeout_seconds,
                        "results": [_close_check_command_result_to_dict(r) for r in command_results],
                        "is_violation": bool(verification_command_failures),
                    }
                }
                if command_results
                else {}
            ),
            **(
                {
                    "brand_check": {
                        "required": True,
                        "cwd": str(close_check_cwd),
                        "script": _BRAND_CHECK_SCRIPT_RELPATH,
                        "result": _close_check_command_result_to_dict(brand_check_result),
                        "is_violation": _brand_check_result_is_token_violation(brand_check_result),
                    }
                }
                if brand_check_result is not None
                else {}
            ),
            "current_commit_handoff": {
                "required": require_current_commit_summary,
                "current_commit_sha": normalized_current_commit_sha,
                "slice_decision_count": len(current_commit_slice_decisions),
                "structured_slice_decision_count": len(structured_current_commit_decisions),
                "latest_structured_decision_id": int(latest_structured_current_commit_decision["id"])
                if latest_structured_current_commit_decision is not None
                else None,
                "latest_structured_decision": str(latest_structured_current_commit_decision["decision"])
                if latest_structured_current_commit_decision is not None
                else None,
                # T7: which decision commit satisfied the gate (exact HEAD or reachable ancestor).
                "satisfied_by_commit_sha": handoff_satisfied_by_commit,
                "match_kind": handoff_match_kind,
                # S5-A-01: commits between the satisfying decision commit and HEAD
                # (0 = exact HEAD; None = not satisfied or git could not answer).
                "ancestor_distance": handoff_ancestor_distance,
                "is_violation": bool(require_current_commit_summary and not structured_current_commit_decisions),
            },
        },
        "failures": failures,
    }
    if lane_scope is not None:
        data["checks"]["open_review_findings"]["scope"] = "lane"
        data["open_findings_advisory"] = open_findings_advisory
    if enforce and not ready_to_close:
        data["error"] = "Handoff close checks failed."
    if require_fresh_tests and fresh_test_count == 0:
        data["stale_test"] = {
            "current_commit_sha": normalized_current_commit_sha,
            "reason": (
                "Fresh verification exists for the current commit, but every recorded run FAILED."
                if failed_test_count > 0
                else "No verification rows recorded for the current commit."
            ),
        }
    return _envelope(
        ok=not (enforce and not ready_to_close),
        tool="handoff_close_check",
        data=data,
        task_ref=resolved_task_ref,
    )


def audit_decision_ids(
    task_ref: str | None = None,
    limit: int = 50,
    include_categories: list[str] | None = None,
) -> dict:
    """Audit recent decision ids for grammar conformance and report violations.

    Classifies every decision row (newest first) for the active or requested
    task into one of four categories and returns a summary with per-row
    detail for any non-canonical rows:

    - ``"canonical"``       - full ``<author_tag>_<decision_kind>_<work_ref>_<slug>`` form.
    - ``"legacy_slice"``    - grandfathered ``slice_complete_*`` form (read-path only).
    - ``"malformed_slice"`` - contains ``slice_complete`` but violates the grammar.
    - ``"freeform"``        - no slice_complete at all and not canonical.

    Args:
        task_ref: Task to audit. Defaults to the active task.
        limit: Maximum number of decisions to inspect (newest first). Max 500.
        include_categories: If provided, only rows matching these categories
            are included in the per-row ``violations`` list. Defaults to
            ``["malformed_slice", "freeform"]`` so the report focuses on
            actionable items.
    """
    limit = max(1, min(limit, 500))
    default_categories = {"malformed_slice", "freeform"}
    if include_categories is not None:
        report_categories = set(include_categories)
    else:
        report_categories = default_categories

    with _get_db_connection() as conn:
        resolved_task_ref = _resolve_task_ref(conn, task_ref)
        rows = conn.execute(
            "SELECT id, decision, created_at, agent FROM decisions WHERE task_ref = ? ORDER BY id DESC LIMIT ?",
            (resolved_task_ref, limit),
        ).fetchall()

    counts: dict[str, int] = {
        "canonical": 0,
        "legacy_slice": 0,
        "malformed_slice": 0,
        "freeform": 0,
    }
    violations: list[dict] = []

    for row in rows:
        decision_str = str(row["decision"])
        category = classify_decision_id(decision_str)
        counts[category] += 1
        if category in report_categories:
            violations.append(
                {
                    "id": int(row["id"]),
                    "decision": decision_str,
                    "category": category,
                    "created_at": str(row["created_at"]),
                    "agent": row["agent"],
                }
            )

    total_inspected = len(rows)
    healthy = counts["malformed_slice"] == 0
    summary_lines: list[str] = []
    if counts["malformed_slice"]:
        summary_lines.append(
            f"{counts['malformed_slice']} malformed slice-complete id(s) found; "
            "use <author_tag>_slice_complete_<work_ref>_<slug>."
        )
    if counts["legacy_slice"]:
        summary_lines.append(
            f"{counts['legacy_slice']} legacy slice_complete_* id(s) found; grandfathered for read paths only."
        )
    if counts["freeform"] and "freeform" in report_categories:
        summary_lines.append(
            f"{counts['freeform']} freeform id(s) found; "
            "consider adopting <author_tag>_<decision_kind>_<work_ref>_<slug>."
        )
    if healthy and not summary_lines:
        summary_lines.append("All inspected decision ids conform to the canonical grammar.")

    return _envelope(
        ok=True,
        tool="audit_decision_ids",
        data={
            "healthy": healthy,
            "total_inspected": total_inspected,
            "counts": counts,
            "violations": violations,
            "summary": " ".join(summary_lines),
        },
        task_ref=resolved_task_ref,
    )
