"""Publish branch review judgments and collect host-bound native evidence.

Canon 0.26.2: SECD-03 complete mediation (Security Engineering), DATA-14
No dual writes (Designing Data-Intensive Applications, ch. 11), GRPH-14
walkable lineage (Building Knowledge Graphs, ch. 8). Raw artifacts are retained
inputs; findings and typed reviews are projections through the existing APIs.
This consumer neither reserves nor settles a review-cycle attempt.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import re
import sqlite3
import subprocess
from collections import defaultdict
from pathlib import Path
from typing import Any

from .review_hunk_scope import (
    classify_rereview_blocking_findings,
    compute_remediation_hunk_scope,
    finding_content_description,
    finding_scope_keys,
    is_resolvable_commit,
)


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


# v2 carrier metadata only ``run_review`` mints; a native model must never supply it.
_ENGINE_CARRIER_KEYS = frozenset({"carrier_schema", "ratchet_context_identity"})
_HUNK_SCOPE_SOURCE_KEY = "_hunk_scope"


def _native_review_carrier(result: dict[str, Any]) -> dict[str, Any]:
    """The canonical-parser carrier for a native structured review result.

    Retained raw evidence is never rewritten or elided. Raw
    ``threat_model_escalations`` travel beside the findings (even when there are
    no findings) and the harvest pipeline converts each exactly once.
    Canon v0.31.1 [SECD-03]: model-supplied ``carrier_schema`` /
    ``ratchet_context_identity`` keys are stripped so a non-strict model cannot
    spoof v2 carrier metadata on the native route.
    """
    result = {key: value for key, value in result.items() if key not in _ENGINE_CARRIER_KEYS}
    if not isinstance(result.get("findings"), list) or result.get("result_parse") == "degraded":
        return result
    payload: dict[str, Any] = {"findings": result["findings"]}
    if isinstance(result.get("threat_model_escalations"), list):
        payload["threat_model_escalations"] = result["threat_model_escalations"]
    return {**result, "details": "GROK_REVIEW_FINDINGS_JSON\n" + _json(payload)}


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, text=True, capture_output=True, timeout=5
    ).stdout.strip()


def _issuer(repo: Path, host: dict) -> dict:
    from . import review_cycle_dispatch as cycle

    if "source_issuer" not in host:
        registered = cycle.registered_lane(repo, host.get("source_branch") or "")
        if registered is None:
            raise ValueError("native_review_registry_unavailable")
        return registered[1]
    # A child review can be charged to the task's original branch. Only
    # a same-branch subject can independently establish the issuing lane.
    subject = host.get("source_task_subject")
    scope = host.get("source_review_scope") or {}
    if subject is not None and subject.get("subject_branch") == host.get("source_branch"):
        task = subject.get("task_ref", scope.get("task_ref"))
        lane = subject.get("lane_id", scope.get("lane_id"))
    else:
        task = scope.get("task_ref")
        lane = scope.get("lane_id")
    issuer = host["source_issuer"]
    if not (
        isinstance(task, str)
        and task.strip()
        and isinstance(lane, str)
        and lane.strip()
        and (subject is None or subject.get("task_ref") == task)
        and cycle._matches_issuer_binding(issuer, task, lane)
    ):
        raise ValueError("native_review_issuer_mismatch")
    return issuer


def _scope(repo: Path, host: dict, lane: dict) -> dict:
    from . import review_cycle_dispatch as cycle

    scope = host.get("source_review_scope")
    if scope is None:
        raise ValueError("native_review_scope_unavailable")
    if not isinstance(scope, dict) or type(scope.get("schema_version")) is not int or scope["schema_version"] != 1:
        raise ValueError("native_review_scope_invalid")
    expected = dict(
        task_ref=lane["task_ref"],
        lane_id=lane["lane_id"],
        source_branch=host["source_branch"],
        review_cycle_subject_branch=host["identity"]["subject_branch"],
        tip_sha=host["source_head"],
        source_tree=host["source_tree"],
    )
    if any(not isinstance(value, str) or not value.strip() or scope.get(key) != value for key, value in expected.items()):
        raise ValueError("native_review_scope_binding_mismatch")
    integration = scope.get("integration_branch")
    subject = host.get("source_task_subject")
    if not isinstance(integration, str) or not integration.strip() or (
        subject is not None and subject.get("integration_branch", integration) != integration
    ):
        raise ValueError("native_review_context_mismatch")
    for key in ("base_sha", "tip_sha", "source_tree"):
        if not isinstance(scope.get(key), str) or not re.fullmatch(r"[0-9a-f]{40}", scope[key]):
            raise ValueError("native_review_git_identity_invalid")
    base, tip = scope["base_sha"], scope["tip_sha"]
    if any(_git(repo, "rev-parse", "--verify", sha + "^{commit}") != sha for sha in (base, tip)):
        raise ValueError("native_review_commit_mismatch")
    if _git(repo, "rev-parse", tip + "^{tree}") != scope["source_tree"]:
        raise ValueError("native_review_source_mismatch")
    _git(repo, "merge-base", "--is-ancestor", base, tip)
    if base == tip or not _git(repo, "diff", "--name-only", base + "..." + tip):
        raise ValueError("native_review_range_empty")
    reserved = cycle.reserved_row(repo, host["identity"])
    frozen = host["decision"]["row"]
    for key in ("dispatch_id", "subject_branch", "kind", "required_route", "round", "epoch"):
        if reserved.get(key) != frozen.get(key):
            raise ValueError("native_review_reservation_mismatch")
    absent = object()
    if reserved.get("previous_gate_dispatch_id", absent) != frozen.get("previous_gate_dispatch_id", absent):
        raise ValueError("native_review_reservation_mismatch")
    return scope


def _judgment(result: dict) -> dict:
    from .offload_pass import _review_completion

    completion = _review_completion(result)
    if not isinstance(result, dict):
        return completion
    declared = result.get("verdict")
    if declared is not None:
        if not isinstance(declared, str) or declared not in {"pass", "pass_with_findings", "fail"}:
            return dict(complete=False, verdict=declared, reason="native_review_judgment_invalid")
        if completion["verdict"] is not None and completion["verdict"] != declared:
            return dict(complete=False, verdict=declared, reason="native_review_judgment_mismatch")
        return dict(complete=True, verdict=declared, reason="native_review_judgment_declared")
    return completion


class _ReviewConflict(ValueError):
    """Two producers supplied different known values for the same judgment."""


def _merge_known(previous: dict, observed: dict) -> dict:
    merged = dict(previous)
    for key, value in observed.items():
        if value is not None and merged.get(key) is not None and value != merged[key]:
            raise _ReviewConflict(f"review_run_identity_mismatch:{key}")
        if value is not None or key not in merged:
            merged[key] = value
    return merged


def publish_branch_judgment(
    run_id: str,
    *,
    task_ref: str,
    session: str,
    subject_path: str,
    actor: dict,
    verdict: str | None,
    producer: str,
    judge_pin: dict,
    receipt: dict | None = None,
    cycle_n: int | None = None,
    parent_run_id: str | None = None,
) -> dict:
    """Commit the producer's observation before writing findings or projecting the run.

    The host receipt already binds the managed pass to its reserved dispatch.
    The dispatch and its native collection therefore share the managed pass ID,
    even if native collection happens first. Neither a session label nor the
    number of rows in the database is a run identity.
    """
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    receipt = receipt or {}
    reservation = (receipt.get("decision") or {}).get("row") or {}
    dispatch_id = reservation.get("dispatch_id")
    run_id = (receipt.get("managed_identity") or {}).get("pass_id") or dispatch_id or run_id
    cycle_n = reservation.get("round", cycle_n)
    previous = reservation.get("previous_gate_dispatch_id")
    branch, commit_sha = actor["branch"], actor["commit_sha"]
    observation = dict(session=session, subject_path=subject_path)
    pin = {key: None if value in ("", "unknown") else value for key, value in judge_pin.items()}
    pin["dispatch_id"] = dispatch_id
    try:
        with _get_db_connection(begin_immediate=True) as conn:
            from workbay_handoff_mcp.review_findings_support import _canonical_task_ref_from_handoff

            canonical_task = _canonical_task_ref_from_handoff(conn, task_ref)
            if canonical_task is None:
                return dict(status="refused", reason="unknown_task_ref", run_id=run_id)
            task_ref = canonical_task
            if previous:
                parent = conn.execute(
                    """SELECT run_id FROM branch_review_judgments WHERE dispatch_id = ? AND task_ref = ?
                       UNION SELECT review_run_id FROM review_runs WHERE task_ref = ?
                       AND (review_run_id = ? OR CASE WHEN json_valid(judge_pin_json)
                            THEN json_extract(judge_pin_json, '$.dispatch_id') END = ?)""",
                    (previous, task_ref, task_ref, previous, previous),
                ).fetchall()
                if len(parent) == 1:
                    parent_run_id = parent[0][0]
            # A BASE native collector may have used the dispatch ID for this
            # managed pass. Retain the actual row and its foreign dependents.
            aliases = conn.execute(
                """SELECT run_id FROM branch_review_judgments WHERE run_id=? OR dispatch_id=?
                   UNION SELECT review_run_id FROM review_runs WHERE review_run_id IN (?, ?)""",
                (run_id, dispatch_id, run_id, dispatch_id),
            ).fetchall()
            if len(aliases) == 1:
                run_id = aliases[0][0]
            journal_key = (run_id, task_ref, branch, commit_sha)
            old = conn.execute(
                """SELECT * FROM branch_review_judgments
                   WHERE run_id=? AND task_ref=? AND branch=? AND commit_sha=?""",
                journal_key,
            ).fetchone()
            metadata = dict(verdict=verdict, cycle_n=cycle_n, parent_run_id=parent_run_id, dispatch_id=dispatch_id)
            sources = {producer: observation}
            try:
                if len(aliases) > 1:
                    raise _ReviewConflict("review_run_alias_conflict")
                if old:
                    metadata = _merge_known({key: old[key] for key in metadata}, metadata)
                    previous_pin = json.loads(old["judge_pin_json"])
                    previous_pin.pop("unavailable_fields", None)
                    pin = _merge_known(previous_pin, pin)
                    sources = json.loads(old["sources_json"])
                    sources[producer] = _merge_known(sources.get(producer, {}), observation)
                state, error = "pending", None
            except _ReviewConflict as exc:
                state, error = "identity_mismatch", str(exc)
                conn.execute(
                    """UPDATE branch_review_judgments SET projection_status=?, projection_error=?
                       WHERE run_id=? AND task_ref=? AND branch=? AND commit_sha=?""",
                    (state, error, *journal_key),
                )
            pin["unavailable_fields"] = [
                key
                for key, value in (
                    ("model", pin.get("model")),
                    ("effort", pin.get("effort")),
                    ("cycle_n", metadata["cycle_n"]),
                    ("parent_run_id", metadata["parent_run_id"]),
                )
                if value is None
            ]
            conn.execute(
                """INSERT INTO branch_review_judgments
                   (run_id, task_ref, branch, commit_sha, dispatch_id, verdict, cycle_n, parent_run_id,
                    judge_pin_json, sources_json, projection_status, projection_error)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT (run_id, task_ref, branch, commit_sha) DO UPDATE SET
                       dispatch_id=excluded.dispatch_id, verdict=coalesce(branch_review_judgments.verdict, excluded.verdict),
                       cycle_n=excluded.cycle_n, parent_run_id=excluded.parent_run_id,
                       judge_pin_json=excluded.judge_pin_json, sources_json=excluded.sources_json
                   WHERE branch_review_judgments.projection_status <> 'identity_mismatch'""",
                (
                    *journal_key,
                    metadata["dispatch_id"],
                    metadata["verdict"],
                    metadata["cycle_n"],
                    metadata["parent_run_id"],
                    _json(pin),
                    _json(sources),
                    state,
                    error,
                ),
            )
            if error or (old and old["projection_status"] == "identity_mismatch"):
                return dict(status="identity_mismatch", reason=error or old["projection_error"], run_id=run_id)
        return dict(
            status="published",
            run_id=run_id,
            task_ref=task_ref,
            session=session,
            subject_path=subject_path,
            actor=actor,
            verdict=metadata["verdict"],
        )
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        return dict(
            status="failed", reason="review_judgment_unavailable", error=f"{type(exc).__name__}: {exc}", run_id=run_id
        )


def project_branch_judgment(
    publication: dict,
    *,
    finding_ids: list[str],
    blocking_ids: list[str],
    blocking_paths: set[str] | None = None,
    scope_downgraded_ids: set[str] | None = None,
) -> dict:
    """Project a committed judgment. The existing writer retains its branch review guards."""
    from workbay_handoff_mcp import core
    from workbay_handoff_mcp.api import link_review_run_findings
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    if publication["status"] != "published":
        return publication
    run_id = publication["run_id"]
    actor = publication.get("actor") or {}
    identity = (run_id, publication.get("task_ref"), actor.get("branch"), actor.get("commit_sha"))
    journal_key = None
    select_journal = """SELECT * FROM branch_review_judgments
                        WHERE run_id=? AND task_ref=? AND branch=? AND commit_sha=?"""
    try:
        with _get_db_connection(begin_immediate=True) as conn:
            if None in identity[1:]:
                # Legacy publications can use a run ID only if it identifies one row.
                candidates = conn.execute(
                    "SELECT task_ref, branch, commit_sha FROM branch_review_judgments WHERE run_id=? LIMIT 2", (run_id,),
                ).fetchall()
                if len(candidates) != 1:
                    raise _ReviewConflict("review_run_identity_mismatch:journal")
                candidate = (run_id, *candidates[0])
                if any(given is not None and given != actual for given, actual in zip(identity, candidate, strict=True)):
                    raise _ReviewConflict("review_run_identity_mismatch:journal")
                identity = candidate
            journal = conn.execute(select_journal, identity).fetchone()
            if journal is None:
                raise _ReviewConflict("review_run_identity_mismatch:journal")
            journal_key = identity
            if journal["projection_status"] == "identity_mismatch":
                raise _ReviewConflict(journal["projection_error"])
            sources = json.loads(journal["sources_json"])
            downgraded = set(sources.get(_HUNK_SCOPE_SOURCE_KEY, {}).get("downgraded_ids", []))
            downgraded.update(scope_downgraded_ids or ())
            if downgraded:
                sources[_HUNK_SCOPE_SOURCE_KEY] = {"downgraded_ids": sorted(downgraded)}
            ids = set(json.loads(journal["blocking_ids"] or "[]")) | set(blocking_ids)
            if blocking_paths and finding_ids:
                # Standalone finding IDs are assigned (and sometimes re-keyed)
                # by the findings writer. Use its confirmed rows in the reviewed scope.
                from workbay_protocol.review_impact import is_blocking

                recorded = conn.execute(
                    """SELECT finding_id, severity, impact, origin, file_path FROM review_findings
                       WHERE task_ref=? AND session=? AND status='open'
                       AND finding_id IN (SELECT value FROM json_each(?))""",
                    (journal["task_ref"], publication["session"], _json(finding_ids)),
                )
                ids.update(
                    row["finding_id"]
                    for row in recorded
                    if row["file_path"] in blocking_paths and is_blocking(dict(row))
                )
            # All producers reconcile against the same exclusions, even after a retry.
            ids.difference_update(downgraded)
            conn.execute(
                """UPDATE branch_review_judgments SET blocking_ids=?, sources_json=?
                   WHERE run_id=? AND task_ref=? AND branch=? AND commit_sha=?""",
                (_json(sorted(ids)), _json(sources), *journal_key),
            )
            existing = conn.execute("SELECT 1 FROM review_runs WHERE review_run_id=?", (run_id,)).fetchone()
        response = None
        if existing is None:
            response = core.record_review_run(
                review_run_id=run_id,
                task_ref=journal["task_ref"],
                subject_kind="branch",
                review_mode="branch",
                session=publication["session"],
                subject_path=publication["subject_path"],
                actor={**actor, "branch": journal["branch"], "commit_sha": journal["commit_sha"]},
                verdict=journal["verdict"],
                cycle_n=journal["cycle_n"],
                parent_run_id=journal["parent_run_id"],
                judge_pin_json=journal["judge_pin_json"],
            )
        # The writer uses its own transaction. Re-read after it returns: a
        # concurrent collector can win the insert and still be the same run.
        with _get_db_connection(begin_immediate=True) as conn:
            journal = conn.execute(select_journal, journal_key).fetchone()
            if journal is None:
                raise _ReviewConflict("review_run_identity_mismatch:journal")
            row = conn.execute("SELECT * FROM review_runs WHERE review_run_id=?", (run_id,)).fetchone()
            if journal["projection_status"] == "identity_mismatch":
                raise _ReviewConflict(journal["projection_error"])
            if row is None:
                data = (response or {}).get("data") or {}
                result = dict(status="refused", reason=data.get("error") or "review_run_refused", response=response)
            else:
                fields = ("task_ref", "branch", "commit_sha", "verdict", "cycle_n", "parent_run_id")
                _merge_known(
                    dict(subject_kind=row["subject_kind"], review_mode=row["review_mode"]),
                    dict(subject_kind="branch", review_mode="branch"),
                )
                merged = _merge_known({key: row[key] for key in fields}, {key: journal[key] for key in fields})
                sources = json.loads(journal["sources_json"])
                sources.pop(_HUNK_SCOPE_SOURCE_KEY, None)
                known_sessions = {source["session"] for source in sources.values()}
                known_subjects = {source["subject_path"] for source in sources.values()}
                if journal["dispatch_id"]:
                    known_sessions.add("review-cycle:" + journal["dispatch_id"])
                    known_subjects.add(journal["branch"])
                if row["session"] and row["session"] not in known_sessions:
                    raise _ReviewConflict("review_run_identity_mismatch:session")
                if row["subject_path"] not in known_subjects:
                    raise _ReviewConflict("review_run_identity_mismatch:subject_path")
                prior_pin = json.loads(row["judge_pin_json"] or "{}")
                prior_pin.pop("unavailable_fields", None)
                # Older producer pins used a sentinel or nested the executed route.
                for key in ("backend", "model", "effort"):
                    value = prior_pin.get(key) or (prior_pin.get("route") or {}).get(key)
                    prior_pin[key] = None if value in ("", "unknown") else value
                pin = _merge_known(prior_pin, json.loads(journal["judge_pin_json"]))
                model = _merge_known({"model": row["model"]}, {"model": pin.get("model")})["model"]
                conn.execute(
                    """UPDATE review_runs SET task_ref=:task_ref, branch=:branch, commit_sha=:commit_sha,
                       verdict=:verdict, cycle_n=:cycle_n, parent_run_id=:parent_run_id, judge_pin_json=:pin, model=:model
                       WHERE review_run_id=:run""",
                    {**merged, "pin": _json(pin), "run": run_id, "model": model},
                )
                result = dict(status="recorded", review_run_id=run_id)
                link_review_run_findings(conn, run_id, finding_ids, session=publication["session"])
            conn.execute(
                """UPDATE branch_review_judgments SET projection_status=?, projection_error=?
                   WHERE run_id=? AND task_ref=? AND branch=? AND commit_sha=?""",
                (result["status"], result.get("reason"), *journal_key),
            )
            return {**result, "run_id": run_id}
    except _ReviewConflict as exc:
        result = dict(status="identity_mismatch", reason=str(exc))
    except (sqlite3.Error, OSError, RuntimeError, ValueError, TypeError) as exc:
        result = dict(status="failed", reason="review_projection_failed", error=f"{type(exc).__name__}: {exc}")
    if journal_key is None:
        return {**result, "run_id": run_id}
    try:
        with _get_db_connection(begin_immediate=True) as conn:
            conn.execute(
                """UPDATE branch_review_judgments SET projection_status=?, projection_error=?
                   WHERE run_id=? AND task_ref=? AND branch=? AND commit_sha=?
                     AND projection_status <> 'identity_mismatch'
                     AND (projection_status <> 'recorded' OR ? = 'identity_mismatch')""",
                (result["status"], result.get("error") or result.get("reason"), *journal_key, result["status"]),
            )
    except (sqlite3.Error, RuntimeError, OSError) as exc:
        return dict(status="failed", reason="review_projection_receipt_unavailable", error=str(exc), run_id=run_id)
    return {**result, "run_id": run_id}


def clean_judgment_with_projection_fault(dispatch_id: str, harvest: dict) -> bool:
    """A failed SQLite projection leaves a durable clean gate eligible to settle."""
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    receipt = harvest.get("judgment_receipt") or {}
    if receipt.get("status") != "published":
        return False
    try:
        with _get_db_connection() as conn:
            return (
                conn.execute(
                    """SELECT 1 FROM branch_review_judgments WHERE run_id=? AND dispatch_id=?
                   AND verdict IN ('pass', 'pass_with_findings') AND blocking_ids='[]'
                   AND projection_status IN ('failed', 'refused', 'recorded')""",
                    (receipt["run_id"], dispatch_id),
                ).fetchone()
                is not None
            )
    except (KeyError, sqlite3.Error, OSError, RuntimeError):
        return False


def _previous_gate_blockers(task_ref: str, dispatch_id: str) -> tuple[str, set[str]] | str:
    """Read the head and blocker keys from one task-scoped snapshot, or give the hold reason."""
    from workbay_handoff_mcp.review_findings_support import _canonical_task_ref_from_handoff
    from workbay_handoff_mcp.shared_schema import _get_db_connection
    from workbay_protocol.review_impact import is_blocking

    try:
        with _get_db_connection() as conn:
            conn.execute("BEGIN")
            canonical_task_ref = _canonical_task_ref_from_handoff(conn, task_ref)
            judgments = conn.execute(
                """SELECT run_id, branch, commit_sha, blocking_ids, projection_status FROM branch_review_judgments
                   WHERE dispatch_id=? AND task_ref=?""",
                (dispatch_id, canonical_task_ref),
            ).fetchall()
            journal_ids = {row["run_id"] for row in judgments}
            runs = conn.execute(
                """SELECT review_run_id, branch, commit_sha, subject_kind, review_mode, verdict,
                          CASE WHEN json_valid(judge_pin_json)
                               THEN json_extract(judge_pin_json, '$.dispatch_id') END AS pin_dispatch
                   FROM review_runs WHERE task_ref=?
                   AND (review_run_id=? OR pin_dispatch=?
                        OR review_run_id IN (SELECT value FROM json_each(?)))""",
                (canonical_task_ref, dispatch_id, dispatch_id, _json(sorted(journal_ids))),
            ).fetchall()
            run_ids = journal_ids | {row["review_run_id"] for row in runs}
            if len(judgments) > 1 or len(run_ids) > 1 or any(
                row["subject_kind"] != "branch" or row["review_mode"] != "branch"
                or row["pin_dispatch"] not in (None, dispatch_id)
                for row in runs
            ):
                return "previous_gate_authority_conflict"
            matches = (*judgments, *runs)
            heads = {row["commit_sha"] for row in matches}
            if not heads or any(not isinstance(head, str) or re.fullmatch("[0-9a-f]{40}", head) is None for head in heads):
                return "previous_gate_head_unavailable"
            branches = {row["branch"] for row in matches}
            if len(heads) != 1 or len(branches) != 1:
                return "previous_gate_authority_conflict"
            head, branch = next(iter(heads)), next(iter(branches))
            if not isinstance(branch, str) or not branch.strip():
                return "previous_gate_authority_conflict"
            claims = conn.execute(
                """SELECT dispatch_id, branch, commit_sha FROM branch_review_judgments
                   WHERE task_ref=? AND run_id=?""",
                (canonical_task_ref, next(iter(run_ids))),
            )
            if any(tuple(claim) != (dispatch_id, branch, head) for claim in claims):
                return "previous_gate_authority_conflict"
            if judgments:
                judgment = judgments[0]
                if judgment["projection_status"] == "identity_mismatch":
                    return "previous_gate_authority_conflict"
                try:
                    ids = json.loads(judgment["blocking_ids"] or "null")
                except json.JSONDecodeError:
                    return "previous_gate_findings_incomplete"
                if not isinstance(ids, list) or not all(isinstance(fid, str) and fid.strip() for fid in ids):
                    return "previous_gate_findings_incomplete"
                keys = set(ids)
                rows = conn.execute(
                    """SELECT * FROM review_findings WHERE task_ref=?
                       AND finding_id IN (SELECT value FROM json_each(?))""",
                    (canonical_task_ref, _json(ids)),
                ).fetchall()
                if {row["finding_id"] for row in rows} != keys:
                    return "previous_gate_findings_incomplete"
            else:
                # Pre-journal runs use their task-scoped findings as the snapshot.
                run = runs[0]
                if run["verdict"] is None:
                    return "previous_gate_authority_conflict"
                keys = set()
                rows = (
                    row for row in conn.execute(
                        """SELECT * FROM review_findings WHERE task_ref=? AND review_run_id=? AND status='open'""",
                        (canonical_task_ref, run["review_run_id"]),
                    ) if is_blocking(dict(row))
                )
            for row in rows:
                keys.update(finding_scope_keys(dict(row)))
            return head, keys
    except (sqlite3.Error, OSError, RuntimeError, ValueError, TypeError):
        return "previous_gate_head_unavailable"


def _blocker_observations(carrier: dict, harvest: dict, root: Path) -> dict[str, list[dict]]:
    """Match source fields to persisted blockers by the content the writer records."""
    from workbay_handoff_mcp.review_findings_recording import _finding_content_fingerprint
    from workbay_handoff_mcp.review_findings_support import _canonicalize_finding_path

    from .offload_pass import _extract_findings_json, _rematerialize_details_artifact, _tolerant_harvest_items

    carrier_name = harvest.get("carrier")
    if carrier_name == "schema":
        # The harvest already validated the schema. Read the original observations.
        payload = carrier
    else:
        if carrier_name == "artifact":
            text = _rematerialize_details_artifact(int(carrier["details_artifact_ref"]), root)
        elif carrier_name == "raw_payload":
            text = (carrier.get("raw_payload") or {}).get("details")
        else:
            text = carrier.get(carrier_name)
        payload, _ = _extract_findings_json(text)
    items = payload.get("findings") if isinstance(payload, dict) else payload
    if not isinstance(items, list):
        return {}

    by_content: dict[tuple[str | None, str], list[tuple[dict, tuple]]] = defaultdict(list)
    by_fingerprint: dict[str, list[tuple[dict, tuple]]] = defaultdict(list)
    for item in items:
        normalized, _ = _tolerant_harvest_items([item])
        if not normalized:
            continue
        finding = normalized[0]
        description = f"[{finding['category']}] {finding['description']}"
        if finding.get("severity_coerced"):
            description += f" [severity coerced from {finding.get('severity_raw')!r}]"
        lines = (finding.get("line_start"), finding.get("line_end"))
        path = finding["file_path"]
        by_content[_canonicalize_finding_path(path), description].append((item, lines))
        by_fingerprint[_finding_content_fingerprint(path, description)].append((item, lines))

    # A native finding ID can be rewritten by the writer. Multiple observations
    # at the same persisted location can only make the classifier keep a blocker.
    observations = {}
    for row in harvest.get("blocking_findings") or []:
        path, description = row.get("file_path"), finding_content_description(row)
        matches = by_content.get((path, description), [])
        if not matches and isinstance(path, str) and isinstance(description, str):
            matches = by_fingerprint.get(_finding_content_fingerprint(path, description), [])
        location = (row.get("line_start"), row.get("line_end"))
        if row.get("finding_id") and matches:
            anchored = [item for item, lines in matches if lines == location]
            observations[row["finding_id"]] = anchored or [item for item, _ in matches]
    return observations


def _apply_rereview_hunk_scope(
    repo: Path, harvest: dict, carrier: dict, scope: dict, reservation: dict, root: Path
) -> dict:
    if harvest.get("hunk_scope_summary", {}).get("applied") is True:
        # The recorded native receipt already carries the classification for this dispatch.
        return {}
    round_number = reservation.get("round")
    if type(round_number) is not int or round_number < 2:
        return dict(scope_downgraded_findings=[], hunk_scope_summary=dict(applied=False, reason="initial_gate_round"))
    previous = reservation.get("previous_gate_dispatch_id")
    prior = (
        _previous_gate_blockers(scope["task_ref"], previous)
        if isinstance(previous, str) and previous.strip()
        else "previous_gate_dispatch_id_unavailable"
    )
    previous_head, previous_keys = (None, set()) if isinstance(prior, str) else prior
    tip_sha = scope["tip_sha"]
    hunk_scope = compute_remediation_hunk_scope(repo, previous_head, tip_sha) if previous_head is not None else None
    blockers = harvest.get("blocking_findings") or []
    classification = classify_rereview_blocking_findings(
        blockers, previous_keys, hunk_scope,
        source_findings=_blocker_observations(carrier, harvest, root) if blockers else None,
        listed_open_ids=set(harvest.get("unverified_listed_finding_ids") or []),
    )
    summary = classification.summary
    if hunk_scope is None:
        summary.update(previous_gate_head=previous_head, tip_sha=tip_sha)
        if isinstance(prior, str):
            summary["reason"] = prior
        elif not is_resolvable_commit(repo, previous_head):
            summary["reason"] = "previous_gate_head_unavailable"
    summary["all_blockers_scope_downgraded"] = bool(classification.downgraded_findings) and not (
        classification.blocking_findings
    )
    return dict(
        blocking_findings=classification.blocking_findings,
        scope_downgraded_findings=classification.downgraded_findings,
        hunk_scope_summary=summary,
    )


def _retain_structured_test_result(receipt: dict, *, event_id: str, session: str, tip_sha: str, result: str) -> dict:
    """Retain the exact JSON on the row already authorized by the test writer."""
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    if receipt.get("ok") is not True:
        return receipt
    test = (receipt.get("data") or {}).get("test") or {}
    if type(test.get("id")) is not int or test.get("session") != session or test.get("commit_sha") != tip_sha:
        return {**receipt, "ok": False}
    if test.get("result") != result:
        # The general writer stores a short display summary. Bind the full
        # projection to its committed event so a retry can also finish this update.
        with _get_db_connection(begin_immediate=True) as conn:
            updated = conn.execute(
                """UPDATE verified_tests SET result=? WHERE id=? AND session=? AND commit_sha=?
                   AND id=(SELECT target_id FROM projection_event_dedupe
                           WHERE event_id=? AND target_table='verified_tests' AND task_ref=verified_tests.task_ref
                           AND tool_name='record_event.test_result')""",
                (result, test["id"], session, tip_sha, event_id),
            )
            if updated.rowcount != 1:
                return {**receipt, "ok": False}
        test["result"] = result
    return receipt


def harvest_native_review(repo: Path, receipt: dict, result: dict) -> dict:
    """Re-read host authority; retain raw evidence even if projection is held.

    Native return code, declared judgment, findings harvest and typed recording
    are separate fields. Missing legacy scope never falls back to HEAD or the
    original source_task_subject baseline. No new gate is created for repair.
    """
    from . import review_cycle_dispatch as cycle

    output: dict[str, Any] = dict(
        status="unavailable",
        reason="native_review_receipt_unavailable",
        raw_result=result,
        native_rc=None,
        judgment=_judgment(result),
        review_run_receipt={"status": "unavailable"},
        scope_downgraded_findings=[],
        hunk_scope_summary=dict(applied=False, reason="native_review_receipt_unavailable"),
    )
    try:
        job = receipt["identity"]["dispatch_id"]
        if not isinstance(job, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", job):
            raise ValueError("native_review_job_invalid")
        path = cycle.authority(repo) / "review_cycle_dispatch" / (hashlib.sha256(job.encode()).hexdigest() + ".json")
        if not path.is_file():
            return output
        with path.with_suffix(".lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            host = json.loads(path.read_text())
            from workbay_handoff_mcp.config import RuntimeConfig
            from workbay_handoff_mcp.core import record_artifact
            from workbay_handoff_mcp.runtime import configure_runtime

            config = RuntimeConfig.for_repo(repo)
            if not config.db_path.is_file():
                raise ValueError("native_review_registry_unavailable")
            repo = config.workspace_root
            lane = _issuer(repo, host)
            configure_runtime(config)
            digest = hashlib.sha256(_json(result).encode()).hexdigest()
            native = host.get("native_completion") or {}
            rc = native.get("rc")
            if type(rc) is int or (isinstance(rc, str) and re.fullmatch(r"-?[0-9]+", rc)):
                output["native_rc"] = int(rc)
            evidence = dict(
                result=result,
                identity=host.get("identity"),
                source_review_scope=host.get("source_review_scope"),
                source_task_subject=host.get("source_task_subject"),
                source_branch=host.get("source_branch"),
                source_head=host.get("source_head"),
                source_tree=host.get("source_tree"),
                decision=host.get("decision"),
                native_completion=native,
            )
            evidence_digest = hashlib.sha256(_json(evidence).encode()).hexdigest()
            # Each observation has its own immutable label. A later collection
            # cannot overwrite an earlier judgment or native completion state.
            artifact = record_artifact(
                source_kind="review_evidence",
                source_label=f"native-review:{job}:{evidence_digest}",
                content=_json(evidence),
                content_type="application/json",
                task_ref=lane["task_ref"],
                lane_id=lane["lane_id"],
                metadata=dict(native_job_id=job, result_sha256=digest),
            )
            output["raw_evidence"] = artifact
            if artifact.get("ok") is not True:
                raise ValueError("native_review_artifact_record_failed")
            if (
                host.get("identity", {}).get("kind") != "gate"
                or host.get("identity", {}).get("dispatch_id") != job
                or host.get("state") != "transport_started"
                or not isinstance(host.get("token"), str)
                or not host["token"]
                or host.get("decision", {}).get("status") != "reserved"
            ):
                raise ValueError("native_review_receipt_invalid")
            for key in (
                "identity",
                "token",
                "source_branch",
                "source_head",
                "source_tree",
                "source_review_scope",
                "source_issuer",
                "decision",
            ):
                if receipt.get(key) != host.get(key):
                    raise ValueError("native_review_receipt_binding_mismatch")
            scope = _scope(repo, host, lane)
            output.pop("reason", None)
            output["source_review_scope"] = scope
            review_path = config.state_dir / f"review-receipt-{job}.json"
            worktree_path = str(repo)
            saved = None
            if review_path.exists():
                saved = json.loads(review_path.read_text())
                if saved.get("identity", {}).get("native_result_sha256") != digest:
                    raise ValueError("native_review_result_conflict")
                # Recorded receipts replay verbatim. Pending legacy receipts must
                # read Git from the primary checkout, keeping their operation token.
                prior_path = saved["identity"]["worktree_path"]
                if not isinstance(prior_path, str) or not prior_path.strip():
                    raise ValueError("native_review_worktree_path_invalid")
                if saved.get("status") == "recorded":
                    worktree_path = prior_path
            observed_route = host.get("executed_route") or {}
            from workbay_handoff_mcp.shared_write_context import build_write_actor

            actor = build_write_actor(
                agent="native-reviewer",
                lane_id=lane["lane_id"],
                branch=scope["source_branch"],
                commit_sha=scope["tip_sha"],
                model=observed_route.get("model"),
                reasoning_level=observed_route.get("effort"),
            )
            session = "review-cycle:" + job
            publication = None
            if output["judgment"]["complete"] and output["judgment"]["verdict"] in {"pass", "pass_with_findings", "fail"}:
                publication = publish_branch_judgment(
                    job, task_ref=scope["task_ref"], session=session, subject_path=scope["base_sha"] + "..." + scope["tip_sha"],
                    actor=actor, verdict=output["judgment"]["verdict"], producer="native", receipt=host,
                    judge_pin={key: observed_route.get(key) for key in ("backend", "model", "effort")},
                )
                output["judgment_receipt"] = publication
            route = host.get("executed_route") or host["decision"]["row"]["required_route"]
            if not isinstance(route, dict) or not route.get("model") or not route.get("effort"):
                raise ValueError("native_review_route_unavailable")
            identity = dict(
                pass_id=job,
                dispatch_id=job,
                task_ref=lane["task_ref"],
                lane_id=lane["lane_id"],
                branch=scope["source_branch"],
                base_sha=scope["base_sha"],
                tip_sha=scope["tip_sha"],
                backend=route.get("backend") or (
                    "codex-remote" if route["model"].startswith("gpt-") else "claude-remote"),
                model=route["model"],
                reasoning_effort=route["effort"],
                worktree_path=worktree_path,
                agent_stream_path=None,
                review_cycle_subject_branch=host["identity"]["subject_branch"],
                review_cycle=host["decision"],
                native_result_sha256=digest,
                started_at=host["decision"]["row"]["activated_at"],
                source_task_subject=host.get("source_task_subject"),
            )
            from .offload_pass import (
                _PASSING_HARVEST_VERDICTS,
                _harvest_review_findings,
                _harvest_verdict,
                _threat_model_identity,
            )
            from .review_ratchet import at_review_source

            # internal: the gate's pre-reservation pin scopes this harvest.
            identity.update(_threat_model_identity(host))
            if saved and saved.get("status") == "record_pending" and prior_path != worktree_path:
                from .pass_rescue import _atomic_write

                candidate = {**saved["identity"], "worktree_path": worktree_path}
                if _json(candidate) != _json(identity) or any(
                    saved["kwargs"].get(key) != identity[key] for key in ("task_ref", "lane_id")
                ):
                    raise ValueError("review_receipt_identity_mismatch")
                saved["identity"] = candidate
                _atomic_write(review_path, _json(saved))
            carrier = _native_review_carrier(result)

            with at_review_source(repo, scope["tip_sha"], actor=actor):
                harvest = _harvest_review_findings(
                    carrier,
                    None,
                    task_ref=lane["task_ref"],
                    lane_id=lane["lane_id"],
                    session=session,
                    orchestrator_root=config.workspace_root,
                    receipt_path=review_path,
                    receipt_identity=identity,
                )
            reservation = host["decision"]["row"]
            scope_projection = _apply_rereview_hunk_scope(
                repo, harvest, carrier, scope, reservation, config.workspace_root,
            )
            effective_harvest = {**harvest, **scope_projection}
            output.update(effective_harvest, findings_harvest=effective_harvest)
            applied = scope_projection and effective_harvest["hunk_scope_summary"]["applied"]
            if applied and review_path.is_file():
                from .pass_rescue import _atomic_write

                saved = json.loads(review_path.read_text())
                if saved["status"] == "recorded":
                    if _json(saved["harvest"]) != _json(harvest):
                        raise ValueError("native_review_hunk_scope_receipt_mismatch")
                    # The next ratchet round reads this receipt's blocker snapshots.
                    saved["harvest"] = effective_harvest
                    _atomic_write(review_path, _json(saved))

            from workbay_handoff_mcp.core import record_test_result

            if output["native_rc"] is not None:
                test_result = _json(dict(judgment=output["judgment"], harvest=effective_harvest))
                event_id = "native-review:" + job
                rereview = type(reservation.get("round")) is int and reservation["round"] >= 2
                if rereview:
                    event_id += ":" + hashlib.sha256(f"{evidence_digest}:{test_result}".encode()).hexdigest()
                test_receipt = record_test_result(
                    task_ref=lane["task_ref"],
                    session=session,
                    command=f"Native review collection {job} {scope['base_sha']}...{scope['tip_sha']}",
                    passed=output["native_rc"] == 0
                    and output["judgment"]["complete"]
                    and output["judgment"]["verdict"] in {"pass", "pass_with_findings"},
                    exit_code=output["native_rc"],
                    result=test_result,
                    traces=[_json(evidence)],
                    actor=actor,
                    event_id=event_id,
                )
                if rereview:
                    test_receipt = _retain_structured_test_result(
                        test_receipt, event_id=event_id, session=session, tip_sha=scope["tip_sha"], result=test_result,
                    )
                output["test_receipt"] = test_receipt
            else:
                output["test_receipt"] = dict(status="unavailable", reason="native_review_rc_unavailable")
            if (
                _harvest_verdict(effective_harvest) in _PASSING_HARVEST_VERDICTS
                and not effective_harvest.get("unrecorded_ids")
                and output["judgment"]["complete"]
                and output["judgment"]["verdict"] in {"pass", "pass_with_findings", "fail"}
            ):
                output["review_run_receipt"] = project_branch_judgment(
                    publication,
                    finding_ids=effective_harvest.get("recorded_ids") or effective_harvest.get("finding_ids") or [],
                    blocking_ids=[
                        row["finding_id"] for row in effective_harvest.get("blocking_findings", []) if row.get("finding_id")
                    ],
                    scope_downgraded_ids={
                        row["finding_id"] for row in effective_harvest["scope_downgraded_findings"] if row.get("finding_id")
                    },
                )
                if output["review_run_receipt"]["status"] == "identity_mismatch":
                    output["review_run_receipt"].update(status="refused", reason="native_review_run_identity_mismatch")
                if output["review_run_receipt"]["status"] == "recorded":
                    output["review_run_id"] = output["review_run_receipt"]["review_run_id"]
                    output["status"] = "recorded"
                    output.pop("reason", None)
                    output.setdefault("blocking_findings", [])
                else:
                    output.update(status="record_pending", reason="native_review_run_refused")
            else:
                output.update(status="record_pending", reason="native_review_projection_incomplete")
            if output["native_rc"] is not None and output["test_receipt"].get("ok") is not True:
                output.update(status="record_pending", reason="native_review_test_record_failed")
            return output
    except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error, subprocess.SubprocessError) as exc:
        output.update(status="unavailable", reason=str(exc))
        output["repair"] = (
            "Recover and verify the original producer scope through supported reconciliation; "
            "retain custody and counters. Do not infer a base or reserve another automatic gate."
        )
        return output
