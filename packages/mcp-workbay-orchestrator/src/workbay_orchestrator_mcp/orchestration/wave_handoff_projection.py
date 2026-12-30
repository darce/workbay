"""Project an imported wave journal into host Handoff state.

Canon v0.27.1 [DATA-14], No dual writes, and [FLOW-06], Derived stores
bootstrap and heal from the log (Designing Data-Intensive Applications,
ch. 11). Each pull reads the complete wave from the separate journal store.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from contextvars import copy_context
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from workbay_handoff_mcp import api as handoff
from workbay_handoff_mcp.config import RuntimeConfig
from workbay_handoff_mcp.lanes_api import get_lane, list_lanes

from workbay_orchestrator_mcp import lanes

from . import wave_journal

_LANE_STATUSES = {
    "lane.submitted": "active",  # Handoff's lane status for work in progress.
    "lane.collected": "review",
    "lane.gated": "review",
    "lane.integrated": "review",
    "lane.parked": "blocked",
    "lane.failed": "blocked",
}
_EVIDENCE_EVENTS = {"lane.collected", "lane.gated"}


@dataclass(slots=True)
class ProjectionResult:
    wave: str
    task_ref: str
    ok: bool = True
    events_scanned: int = 0
    lanes_projected: int = 0
    tests_projected: int = 0
    findings_projected: int = 0
    decisions_projected: int = 0
    duplicates_skipped: int = 0
    errors: list[str] = field(default_factory=list)


@dataclass(slots=True)
class _LaneState:
    lane_id: str
    branch: str
    tip: str | None
    status: str
    event_id: str
    wave_tip: str | None


@dataclass(slots=True)
class _Evidence:
    event_id: str
    lane: _LaneState
    tests: list[dict[str, Any]]
    findings: list[dict[str, Any]]


def _text(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    return value.strip() or None


def _items(evidence: dict[str, Any], key: str) -> list[dict[str, Any]]:
    items = evidence.get(key, [])
    if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
        raise ValueError(f"invalid evidence.{key}")
    return items


def _read_evidence(event: wave_journal.JournalEvent, state: _LaneState) -> _Evidence:
    evidence = event.fields["evidence"]
    if not isinstance(evidence, dict) or type(evidence.get("schema_version")) is not int:
        raise ValueError("invalid evidence.schema_version")
    if evidence["schema_version"] != 1:
        raise ValueError("unsupported evidence.schema_version")

    tests = _items(evidence, "test_results")
    for index, test in enumerate(tests):
        exit_code = test.get("exit_code")
        summary = test.get("summary")
        if (
            _text(test.get("command")) is None
            or type(test.get("passed")) is not bool
            or (exit_code is not None and type(exit_code) is not int)
            or (summary is not None and not isinstance(summary, str))
        ):
            raise ValueError(f"invalid evidence.test_results[{index}]")

    findings = []
    for index, finding in enumerate(_items(evidence, "review_findings")):
        if any(_text(finding.get(key)) is None for key in ("finding_id", "file_path", "description")) or finding.get(
            "severity"
        ) not in ("high", "medium", "low"):
            raise ValueError(f"invalid evidence.review_findings[{index}]")
        item = {key: finding[key] for key in ("finding_id", "file_path", "description", "severity")}
        if (fix := finding.get("fix")) is not None:
            if not isinstance(fix, str):
                raise ValueError(f"invalid evidence.review_findings[{index}].fix")
            item["details"] = {"fix": fix}
        findings.append(item)
    return _Evidence(event.event_id, state, tests, findings)


def _read_wave(conn: sqlite3.Connection, result: ProjectionResult) -> tuple[dict[str, _LaneState], list[_Evidence]]:
    states: dict[str, _LaneState] = {}
    evidence: list[_Evidence] = []
    # The importer inserts in Git append order. Neither event timestamps nor
    # producer sequences provide a global ordering across producers.
    for event_id, kind, payload, checksum in conn.execute(
        "SELECT event_id, kind, payload, payload_sha256 FROM journal_events WHERE wave = ? ORDER BY rowid",
        (result.wave,),
    ):
        result.events_scanned += 1
        if kind not in _LANE_STATUSES:
            continue
        try:
            event = wave_journal.JournalEvent.from_json(payload)
            if hashlib.sha256(payload.encode("utf-8")).hexdigest() != checksum:
                raise ValueError("journal payload checksum mismatch")
            if (event.event_id, event.wave, event.kind) != (event_id, result.wave, kind):
                raise ValueError("journal row identity differs from payload")
            fields = event.fields
            if kind == "lane.collected" and fields.get("lost") is True:
                continue
            lane = _text(fields.get("lane_id", fields.get("lane")))
            if lane is None:
                raise ValueError("missing lane_id")
            previous = states.get(lane)
            status = _LANE_STATUSES[kind]
            if kind in _EVIDENCE_EVENTS and fields.get("ok") is not True:
                status = "blocked"
            branch = _text(fields.get("branch")) or (previous.branch if previous else f"lane/{lane}")
            tip = _text(fields.get("tip")) or (previous.tip if previous else None)
            wave_tip = _text(fields.get("wave_tip")) if kind == "lane.integrated" else None
            if kind == "lane.integrated" and wave_tip is None:
                raise ValueError("missing wave_tip")
            state = _LaneState(f"wave:{result.wave}:{lane}", branch, tip, status, event_id, wave_tip)
            if kind in _EVIDENCE_EVENTS and "evidence" in fields:
                evidence.append(_read_evidence(event, state))
            states[lane] = state
        except ValueError as exc:
            result.errors.append(f"{event_id}: {exc}")
    return states, evidence


def _write(
    result: ProjectionResult, event_id: str, writer: Callable[..., dict[str, Any]], /, **kwargs: Any
) -> dict[str, Any] | None:
    try:
        receipt = writer(event_id=event_id, **kwargs)
    except (OSError, sqlite3.Error, ValueError) as exc:
        result.errors.append(f"{event_id}: {exc}")
        return None
    data = receipt.get("data", receipt)
    if not receipt.get("ok"):
        result.errors.append(f"{event_id}: {data.get('error_kind') or data.get('error') or 'handoff_write_failed'}")
        return None
    if data.get("idempotent"):
        result.duplicates_skipped += 1
        return None
    return data


def _project_evidence(result: ProjectionResult, evidence: _Evidence, session: str) -> None:
    prefix = f"wave-proj:{result.wave}:{evidence.event_id}"
    actor = handoff.WriteActorInput(
        agent="wave-journal-projection",
        lane_id=evidence.lane.lane_id,
        branch=evidence.lane.branch,
        commit_sha=evidence.lane.tip,
    )
    for index, test in enumerate(evidence.tests):
        data = _write(
            result,
            f"{prefix}:test:{index}",
            handoff.record_test_result,
            session=session,
            task_ref=result.task_ref,
            actor=actor,
            command=test["command"],
            passed=test["passed"],
            exit_code=test.get("exit_code"),
            result=test.get("summary"),
        )
        if data is not None:
            result.tests_projected += 1
    if evidence.findings:
        data = _write(
            result,
            f"{prefix}:findings",
            handoff.batch_record_review_findings,
            session=session,
            task_ref=result.task_ref,
            actor=actor.model_dump(exclude_none=True),
            findings=evidence.findings,
        )
        if data is not None:
            result.findings_projected += data["written"]


def _duplicate_rows(task_ref: str, ids: object) -> list[dict[str, Any]]:
    if not isinstance(ids, list) or not ids or any(type(i) is not int for i in ids):
        return []
    missing = set(ids)
    rows = []
    after_id = None
    for _ in range(100):
        try:
            page = list_lanes(task_ref=task_ref, after_id=after_id)
        except (OSError, sqlite3.Error, ValueError):
            return []
        if not page.get("ok"):
            break
        data = page["data"]
        for row in data["lanes"]:
            row_id = row.get("id")
            if type(row_id) is int and row_id in missing:
                missing.remove(row_id)
                rows.append(row)
        if not missing:
            return rows
        cursor = data.get("next_after_id")
        if not data.get("has_more") or type(cursor) is not int or (after_id is not None and cursor >= after_id):
            break
        after_id = cursor
    return []


def _unstarted(row: dict[str, Any], result: ProjectionResult, state: _LaneState, repo: Path) -> bool:
    lane_id = _text(row.get("lane_id"))
    status = row.get("status")
    if (
        row.get("task_ref") != result.task_ref
        or row.get("branch") != state.branch
        or not lane_id
        or lane_id == state.lane_id
        or lane_id.startswith(f"wave:{result.wave}:")
        or status not in ("planned", "blocked")
        or any(str(row.get(key) or "").strip() for key in ("branch_tip_sha", "landing_commit_sha"))
    ):
        return False

    wt = row.get("worktree_path")
    try:
        if wt and Path(wt).exists():
            return False
        try:
            notes = json.loads(row.get("notes") or "{}")
        except ValueError:
            notes = {}  # Local planned lanes may carry free-form notes.
        projection = notes.get("wave_projection") if isinstance(notes, dict) else None
        if isinstance(projection, str) and projection.startswith(f"wave-proj:{result.wave}:"):
            return False
        if status == "planned":
            return True
        if not wt or not lane_id.startswith("wave:"):
            return False
        if not isinstance(projection, str) or not projection.startswith("wave-proj:"):
            return False
        root = (repo / ".git" / "workbay-wave-projections").resolve()
        path = Path(wt).resolve()
        return path != root and path.is_relative_to(root)
    except (OSError, RuntimeError, TypeError, ValueError):
        return False


def _upsert_lane_with_unstarted_retry(
    result: ProjectionResult, state: _LaneState, repo: Path, event_id: str, **fields: Any
) -> dict[str, Any] | None:
    def upsert(**kwargs: Any) -> dict[str, Any]:
        receipt = lanes.upsert_worktree_lane(**kwargs)
        data = receipt.get("data", receipt)
        if receipt.get("ok") or data.get("error_kind") != "lane_branch_duplicate_live":
            return receipt
        # Validate the entire set before closing any row. Bind each close to
        # the observation so a concurrent change invalidates the decision.
        rows = _duplicate_rows(result.task_ref, data.get("duplicate_row_ids"))
        if not rows or not all(_unstarted(row, result, state, repo) for row in rows):
            return receipt
        for row in rows:
            closed = lanes.close_worktree_lane(
                lane_id=row["lane_id"],
                task_ref=result.task_ref,
                status="closed",
                notes=f"Superseded by {state.lane_id} in wave {result.wave}",
                _expected_row=row,
            )
            if not closed.get("ok"):
                return closed
        return lanes.upsert_worktree_lane(**kwargs)

    return _write(result, event_id, upsert, **fields)


def _project_lane(result: ProjectionResult, state: _LaneState, repo: Path) -> None:
    # Canon v0.27.1 [DATA-13], End-to-end request ID (Designing Data-Intensive
    # Applications, ch. 12). Keep the receipt on the row for wave lanes whose
    # checkout exists only off host and cannot supply a local resource receipt.
    event_id = f"wave-proj:{result.wave}:{state.event_id}:lane:{state.lane_id}"
    observed = get_lane(lane_id=state.lane_id, task_ref=result.task_ref)
    previous = observed["data"].get("lane") if observed.get("ok") else None
    notes: dict[str, Any] = {}
    previous_status = None
    if previous is not None:
        try:
            notes = json.loads(previous.get("notes") or "{}")
        except ValueError:
            notes = {}
        prior_event = notes.get("wave_projection") if isinstance(notes, dict) else None
        if not isinstance(prior_event, str) or not prior_event.startswith(f"wave-proj:{result.wave}:"):
            result.errors.append(f"{event_id}: lane_projection_identity_conflict")
            return
        previous_status = previous["status"]
        if prior_event == event_id and previous_status == state.status:
            result.duplicates_skipped += 1
            return

    # Use a reserved location for the projection row, never the VM checkout
    # path or an unrelated live worktree on this host.
    path_key = hashlib.sha256(state.lane_id.encode()).hexdigest()
    lane_fields = {
        "lane_id": state.lane_id,
        "task_ref": result.task_ref,
        "worktree_path": str(repo / ".git" / "workbay-wave-projections" / path_key),
        "branch": state.branch,
        "branch_tip_sha": state.tip,
        "branch_tip_source": "manifest" if state.tip else None,
    }
    # The registry's transition graph routes review <-> blocked through active.
    if {previous_status, state.status} == {"review", "blocked"}:
        if (
            _upsert_lane_with_unstarted_retry(result, state, repo, f"{event_id}:active", status="active", **lane_fields)
            is None
        ):
            return

    notes.update(wave_projection=event_id, wave_branch=f"wave/{result.wave}")
    data = _upsert_lane_with_unstarted_retry(
        result,
        state,
        repo,
        event_id,
        status=state.status,
        notes=json.dumps(notes, sort_keys=True),
        **lane_fields,
    )
    if data is not None:
        result.lanes_projected += 1


def _apply_projection(
    config: RuntimeConfig,
    result: ProjectionResult,
    states: dict[str, _LaneState],
    evidence: list[_Evidence],
    session: str,
) -> None:
    handoff.configure_runtime(config)
    for lane_id, state in states.items():
        _project_lane(result, state, config.workspace_root)
        if state.wave_tip is not None:
            # Decision 23701 leaves the landing commit to the host. The wave
            # integration receipt is independently replayable after a partial pull.
            decision = _write(
                result,
                f"wave-proj:{result.wave}:{state.event_id}:integrated",
                handoff.record_decision,
                session=session,
                task_ref=result.task_ref,
                decision=f"wave_lane_integrated_{result.wave}_{lane_id}",
                rationale=f"Integrated lane {lane_id} into refs/heads/wave/{result.wave} at {state.wave_tip}.",
                actor=handoff.WriteActorInput(
                    agent="wave-journal-projection", lane_id=state.lane_id, commit_sha=state.wave_tip
                ),
                deadline=time.monotonic() + 15,
            )
            if decision is not None:
                result.decisions_projected += 1
    for item in evidence:
        _project_evidence(result, item, session)


@contextmanager
def _projection_lock(state_dir: Path) -> Iterator[None]:
    """Serialize journal snapshots and lane updates for one Handoff store."""
    state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / "wave-handoff-projection.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("wave_projection_in_progress") from exc
        yield


def project_wave_journal_to_handoff(
    *,
    repo: str | Path,
    wave: str,
    store_path: str | Path,
    task_ref: str,
    session: str | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Replay the requested wave into the repo's Handoff store on the host.

    The destination follows the repo and Handoff state-directory configuration.
    A dry run reads and validates the journal. Projection counts report actual
    writes, and replayed requests are counted in ``duplicates_skipped``.
    """
    result = ProjectionResult(wave=wave, task_ref=task_ref)
    try:
        wave_journal.validate_wave_id(wave)
        normalized_task_ref = _text(task_ref)
        if normalized_task_ref is None:
            raise ValueError("task_ref_required")
        result.task_ref = normalized_task_ref
        config = None
        with ExitStack() as locks:
            with wave_journal.open_journal_store(store_path, repo=repo, read_only=True) as conn:
                if not dry_run:
                    config = RuntimeConfig.for_repo(repo)
                    locks.enter_context(_projection_lock(config.state_dir))
                states, evidence = _read_wave(conn, result)
            if config is not None and not result.errors and states:
                copy_context().run(_apply_projection, config, result, states, evidence, session or f"wave-proj:{wave}")
    except wave_journal.JournalError as exc:
        result.errors.append(exc.reason)
    except (OSError, sqlite3.Error, ValueError) as exc:
        result.errors.append(str(exc))
    result.ok = not result.errors
    return asdict(result)
