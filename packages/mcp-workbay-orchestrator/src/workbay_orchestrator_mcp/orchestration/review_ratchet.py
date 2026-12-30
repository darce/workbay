"""D1 attribution on canonical re-review receipts, using the existing impact bar.

No reviewer-provided listed IDs, source tips or execution booleans are authority.
The host engine loads its preceding harvest and executes both reproduction arms.
"""

from __future__ import annotations

import fcntl
import hashlib
import io
import json
import os
import re
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from workbay_handoff_mcp.shared_write_context import WriteActor, assert_no_write_lock_held
from workbay_protocol.review_impact import (
    THREAT_MODEL_ESCALATION_EXECUTED_PREFIX,
    THREAT_MODEL_ESCALATION_PREFIX,
    THREAT_MODEL_OUT_OF_SCOPE_PREFIX,
    is_blocking,
    is_threat_model_reason,
)

from . import worktree_root
from .pass_branch_index import passes_to_read

# Receipt, registry and terminal-recovery predicates may call back into this
# module. During one dispatch they all ask ancestry of the same immutable tip.
# Other worktrees and other requests continue to resolve their own source.
_review_source: ContextVar[tuple[Path, str, WriteActor] | None] = ContextVar("review_source", default=None)


@contextmanager
def at_review_source(repo: Path, head: str, *, actor: WriteActor | None = None):
    token = _review_source.set((repo, head, actor.copy() if actor else {}))
    try:
        yield
    finally:
        _review_source.reset(token)


def review_source_actor() -> WriteActor:
    source = _review_source.get()
    return source[2].copy() if source else {}


def review_source_ref(repo: Path) -> str:
    source = _review_source.get()
    return source[1] if source is not None and source[0] == repo else "HEAD"


class RatchetRefused(ValueError):
    """Named infrastructure failure; never an empty diff or a clean review."""

    def __init__(self, reason: str, detail: str | None = None):
        super().__init__(reason)
        self.detail = detail


def _native_review_state(repo: Path, receipt: dict, receipt_path: Path) -> dict:
    """Authenticate frozen native evidence without creating a second pass record.

    Canon v0.26.2 DATA-14 (Designing Data-Intensive Applications, ch. 11),
    SECD-05 (Security Engineering): retained authority or a typed hold.
    Historical scope is bound to immutable commits at collection and replay.
    """
    from workbay_handoff_mcp.core import get_artifact, search_artifacts

    from .review_cycle_dispatch import authority

    identity = receipt["identity"]
    job = identity["pass_id"]
    missing = "review_ratchet_previous_native_evidence_missing"
    mismatch = "review_ratchet_previous_receipt_mismatch"
    if not isinstance(job, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", job):
        raise RatchetRefused(mismatch, str(receipt_path))
    path = authority(repo) / "review_cycle_dispatch" / (hashlib.sha256(job.encode()).hexdigest() + ".json")
    try:
        host = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise RatchetRefused(missing, str(receipt_path)) from exc
    try:
        scope = host["source_review_scope"]
        expected = dict(
            pass_id=job,
            task_ref=scope["task_ref"],
            lane_id=scope["lane_id"],
            branch=scope["source_branch"],
            base_sha=scope["base_sha"],
            tip_sha=scope["tip_sha"],
            review_cycle_subject_branch=host["identity"]["subject_branch"],
            review_cycle=host["decision"],
        )
        if (
            host["identity"]["kind"] != "gate"
            or host["identity"]["dispatch_id"] != job
            or host["decision"]["status"] != "reserved"
            or not isinstance(host.get("token"), str)
            or not host["token"]
            or type(scope.get("schema_version")) is not int
            or scope["schema_version"] != 1
            or scope["source_branch"] != host["source_branch"]
            or scope["tip_sha"] != host["source_head"]
            or scope["source_tree"] != host["source_tree"]
            or scope["review_cycle_subject_branch"] != host["identity"]["subject_branch"]
            or any(identity.get(key) != value for key, value in expected.items())
        ):
            raise RatchetRefused(mismatch, str(receipt_path))
    except (KeyError, TypeError, AttributeError) as exc:
        raise RatchetRefused(mismatch, str(receipt_path)) from exc

    # The producer retains one lossless JSON chunk per top-level evidence key.
    # List through the existing runtime, including all pages and observations.
    try:
        sources = []
        offset = 0
        while True:
            response = search_artifacts(
                task_ref=expected["task_ref"], source_kind="review_evidence", limit=100, offset=offset
            )
            if response.get("ok") is not True:
                raise RatchetRefused(missing, str(receipt_path))
            page = response["data"]["sources"]
            sources.extend(item for item in page if item["source_label"].startswith(f"native-review:{job}:"))
            if len(page) < 100:
                break
            offset += len(page)
        if not sources:
            raise RatchetRefused(missing, str(receipt_path))
        matched = False
        for item in sources:
            response = get_artifact(source_id=item["id"])
            if response.get("ok") is not True:
                raise RatchetRefused(missing, str(receipt_path))
            source = response["data"]["source"]
            metadata = source.get("metadata") or {}
            label = item["source_label"]
            evidence = {
                chunk["title"][len(label) + 1 :]: json.loads(chunk["body"])
                for chunk in source["chunks"]
                if chunk["title"].startswith(label + ".")
            }
            if metadata.get("native_job_id") != job or not metadata.get("result_sha256"):
                raise RatchetRefused(mismatch, str(receipt_path))
            digest = hashlib.sha256(
                json.dumps(evidence["result"], sort_keys=True, ensure_ascii=False).encode()
            ).hexdigest()
            if digest != metadata["result_sha256"]:
                raise RatchetRefused(mismatch, str(receipt_path))
            # Other immutable observations of this job may have different results.
            if digest != identity.get("native_result_sha256"):
                continue
            # Same binding keys as collection, except token: the raw artifact
            # deliberately omits that capability; validate its host presence above.
            if any(
                evidence.get(key) != host.get(key)
                for key in (
                    "identity",
                    "source_branch",
                    "source_head",
                    "source_tree",
                    "source_review_scope",
                    "decision",
                )
            ):
                raise RatchetRefused(mismatch, str(receipt_path))
            matched = True
        if not matched:
            raise RatchetRefused(mismatch, str(receipt_path))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error) as exc:
        if isinstance(exc, RatchetRefused):
            raise
        raise RatchetRefused(missing, str(receipt_path)) from exc
    return {
        **expected,
        "started_at": host["decision"]["row"].get("activated_at"),
        "findings_harvest": receipt.get("harvest"),
    }


def _git(repo: Path, *args: str) -> str:
    # Refuse before spawning Git while this thread holds a SQLite write lock.
    assert_no_write_lock_held("subprocess")
    result = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=False)
    if result.returncode:
        raise RatchetRefused("review_ratchet_source_unresolvable")
    return result.stdout.strip()


def _native_review_order(state: dict) -> tuple[str, str, int]:
    """Read a logical clock only after authenticating its native host evidence.

    Canon v0.26.2 DATA-15, Logical clocks for ordering (Designing
    Data-Intensive Applications, ch. 8): activated_at identifies an epoch,
    never an event's position within it.
    """
    row = (state.get("review_cycle") or {}).get("row")
    if (
        not isinstance(row, dict)
        or not isinstance(row.get("activated_at"), str)
        or not row["activated_at"]
        or not isinstance(row.get("subject_branch"), str)
        or not row["subject_branch"]
        or row["subject_branch"] != state.get("review_cycle_subject_branch")
        or row.get("dispatch_id") != state.get("pass_id")
        or type(row.get("issued_sequence")) is not int
        or row["issued_sequence"] < 1
    ):
        raise RatchetRefused("review_ratchet_previous_order_ambiguous")
    return row["activated_at"], row["subject_branch"], row["issued_sequence"]


def _read_native_history_ledger(repo: Path) -> dict:
    from .nonexecution_history import _decode_history_ledger, _history_ledger_bytes
    from .review_cycle_dispatch import authority, trusted_policy
    from .review_cycle_ledger import ReviewCycleLedger

    path = authority(repo) / "review_cycle_ledger.json"
    return _decode_history_ledger(ReviewCycleLedger(path, trusted_policy()), _history_ledger_bytes(path))


def _offload_review_order(repo: Path, state: dict) -> tuple[str, str, int]:
    """Bind an offload clock to its protected managed dispatch and ledger.

    Canon v0.26.2 DATA-15, Logical clocks for ordering (Designing
    Data-Intensive Applications, ch. 8); SECD-05, Fail-safe defaults
    (Security Engineering): unbindable history holds instead of disappearing.
    SECD-03, Check every access at the reference monitor (Security Engineering),
    and WEB-08, Authorize the object, not just the route (The Web Application
    Hacker's Handbook): a real dispatch ID alone cannot authorize its clock.
    """
    from .offload_pass_recovery import EvidenceHold, read_dispatch_receipt
    from .review_cycle_ledger import _Hold

    try:
        dispatch_id = state.get("review_cycle_dispatch_id")
        if not isinstance(dispatch_id, str) or not dispatch_id:
            raise ValueError("dispatch_id_missing")
        row = _read_native_history_ledger(repo)["rows"].get(dispatch_id)
        order = _native_review_order(
            {
                "pass_id": dispatch_id,
                "review_cycle_subject_branch": state.get("review_cycle_subject_branch") or state.get("branch"),
                "review_cycle": {"row": row},
            }
        )
    except (_Hold, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        raise RatchetRefused("review_ratchet_previous_order_ambiguous") from exc

    # Reuse native recovery's bounded, read-only protected receipt reader.
    # Never authenticate historical source against today's worktree HEAD.
    try:
        path, protected, _ = read_dispatch_receipt(repo, dispatch_id)
    except (EvidenceHold, OSError, ValueError, subprocess.SubprocessError) as exc:
        raise RatchetRefused("review_ratchet_previous_dispatch_receipt_missing") from exc
    try:
        keys = ("task_ref", "lane_id", "pass_id", "worktree_path")
        if (
            any(not isinstance(state.get(key), str) or not state[key] for key in (*keys, "branch", "tip_sha"))
            or protected["managed_identity"] != {key: state[key] for key in keys}
            or protected["managed_source"]["branch"] != state["branch"]
            or protected["managed_source"]["head_sha"] != state["tip_sha"]
            or protected["identity"] != dict(dispatch_id=dispatch_id, subject_branch=order[1], kind="gate")
            or protected.get("settlement_owner") != "engine"
            or not isinstance(protected.get("token"), str)
            or not protected["token"]
            or protected["decision"]["status"] != "reserved"
            or _native_review_order(
                {
                    "pass_id": dispatch_id,
                    "review_cycle_subject_branch": order[1],
                    "review_cycle": protected["decision"],
                }
            )
            != order
        ):
            raise ValueError
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise RatchetRefused("review_ratchet_previous_receipt_mismatch", str(path)) from exc
    return order


@dataclass(frozen=True)
class ReviewContext:
    listed_findings: tuple[dict[str, Any], ...]
    prior_reviewed_tip: str
    reviewed_tip: str
    baseline_tip: str
    fix_delta: str
    changed_files: tuple[str, ...]
    diff_ranges: dict[str, list[tuple[int, int]]]
    preceding_pass_id: str
    task_ref: str = ""

    @property
    def listed_finding_ids(self) -> list[str]:
        return [str(item["finding_id"]) for item in self.listed_findings]


# Identity fields an engine pass envelope may carry at both levels.
_ENVELOPE_IDENTITY = ("task_ref", "lane_id", "branch", "base_sha", "tip_sha", "worktree_path")
# The only fields a completed envelope keeps solely in ``result``.
_ENVELOPE_PROJECTED = ("pass_id", "findings_harvest")


def review_pass_view(state: object) -> dict:
    """Decode one retained engine pass record for review-history readers.

    The single native decoder for ``context_from_receipt`` and ``load_context``,
    so the engine and the shell bridge (``review_cycle_dispatch.canonical_subject``)
    read the same view. A flat legacy record is returned unchanged. A completed
    (``status == "done"``) envelope whose top level lacks ``pass_id`` or
    ``findings_harvest`` projects exactly those fields from ``result`` when every
    identity field present at both levels agrees. Any outer/inner contradiction
    refuses; nothing is inferred and no bytes are written (DATA-14, SECD-05).
    """
    if not isinstance(state, dict):
        return {}
    inner = state.get("result")
    if not isinstance(inner, dict):
        return dict(state)
    for key in _ENVELOPE_PROJECTED:
        if key in state and key in inner and state[key] != inner[key]:
            raise RatchetRefused("review_ratchet_previous_envelope_contradiction")
    missing = [key for key in _ENVELOPE_PROJECTED if key not in state and key in inner]
    if not missing or state.get("status") != "done":
        return dict(state)
    if any(key in state and key in inner and state[key] != inner[key] for key in _ENVELOPE_IDENTITY):
        raise RatchetRefused("review_ratchet_previous_envelope_contradiction")
    return {**state, **{key: inner[key] for key in missing}}


def context_from_receipt(
    repo: Path, receipt: dict, state: dict, rows: list[dict], *, task_ref: str, branch: str
) -> ReviewContext:
    """Check a host receipt against its independently retained engine pass state."""
    from .offload_pass import _review_identity_complete

    state = review_pass_view(state)
    identity = receipt.get("identity") or {}
    if not _review_identity_complete(identity):
        raise RatchetRefused("review_ratchet_previous_identity_incomplete")
    for key in ("pass_id", "task_ref", "lane_id", "tip_sha", "base_sha", "branch"):
        if not identity.get(key) or state.get(key) != identity[key]:
            raise RatchetRefused("review_ratchet_previous_receipt_mismatch")
    harvest = receipt.get("harvest") or {}
    if (
        identity["task_ref"] != task_ref
        or identity["branch"] != branch
        or receipt.get("status") != "recorded"
        or not isinstance(state.get("findings_harvest"), dict)
        or any(state["findings_harvest"].get(key) != value for key, value in harvest.items())
    ):
        raise RatchetRefused("review_ratchet_previous_receipt_mismatch")
    ids = harvest.get("finding_ids", [])
    if not isinstance(ids, list) or harvest.get("unrecorded_ids"):
        raise RatchetRefused("review_ratchet_previous_harvest_incomplete")
    indexed = {row["finding_id"]: row for row in rows if row.get("task_ref") == task_ref}
    if any(fid not in indexed for fid in ids):
        raise RatchetRefused("review_ratchet_previous_findings_missing")
    # Snapshot classification, rather than later coordinator status, supplies the named list.
    snapshots = harvest.get("blocking_findings")
    if snapshots is None:
        snapshots = [indexed[fid] for fid in ids if is_blocking(indexed[fid])]
    if not isinstance(snapshots, list) or any(item.get("finding_id") not in ids for item in snapshots):
        raise RatchetRefused("review_ratchet_previous_receipt_mismatch")
    prior = identity["tip_sha"]
    if not re.fullmatch("[0-9a-f]{40}", prior) or _git(repo, "rev-parse", f"{prior}^{{commit}}") != prior:
        raise RatchetRefused("review_ratchet_previous_host_tip_unresolvable")
    tip = _git(repo, "rev-parse", review_source_ref(repo))
    # Exact current baseline, not a reviewer-declared pass boolean or stale merge base.
    baseline = _git(repo, "rev-parse", "main^{commit}")
    delta = _git(repo, "diff", "--no-ext-diff", "--no-renames", "--unified=0", prior, tip, "--")
    changed = tuple(_git(repo, "diff", "--name-only", "--no-renames", prior, tip, "--").splitlines())
    ranges: dict[str, list[tuple[int, int]]] = {}
    path = None
    for line in delta.splitlines():
        if line.startswith("+++ b/"):
            path = line[6:]
        match = re.match(r"@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@", line)
        if match and path:
            start, count = int(match[1]), int(match[2] or 1)
            ranges.setdefault(path, []).append((start, start + max(count, 1) - 1))
    return ReviewContext(
        tuple(dict(item) for item in snapshots),
        prior,
        tip,
        baseline,
        delta,
        changed,
        ranges,
        identity["pass_id"],
        task_ref,
    )


# Engine-owned lane projection keys; public lane writers may never author them.
ENGINE_LANE_FIELDS = ("listed_finding_ids", "prior_reviewed_tip")


def _resolve_local_branch(repo: Path, branch: str) -> str | None:
    ref = branch if branch.startswith("refs/heads/") else f"refs/heads/{branch}"
    assert_no_write_lock_held("subprocess")
    result = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    return result.stdout.strip() if result.returncode == 0 else None


def _review_subject_lanes(task_ref: str, branch: str) -> list[dict]:
    """Read review lanes through the task/branch-scoped durable port."""
    from workbay_handoff_mcp.lanes_api import list_lanes_by_branch

    result = list_lanes_by_branch(branch, task_ref=task_ref)
    lanes = (result.get("data") or {}).get("lanes") if isinstance(result, dict) else None
    if not isinstance(result, dict) or result.get("ok") is not True or not isinstance(lanes, list):
        raise RatchetRefused("review_ratchet_subject_lookup_failed")
    return [row for row in lanes if row.get("lane_kind") == "review"]


def _durable_review_subject(task_ref: str, branch: str) -> tuple[str, str] | None:
    """Read the validated review subject a public upsert pinned for this review branch."""
    from .secure_sandbox import review_subject_from_lane_row

    subjects = {review_subject_from_lane_row(row) for row in _review_subject_lanes(task_ref, branch)} - {None}
    if len(subjects) > 1:
        raise RatchetRefused("review_ratchet_subject_binding_ambiguous")
    return subjects.pop() if subjects else None


def _subject_has_engine_history(task_ref: str, branch: str, subject: tuple[str, str]) -> bool:
    """A previous public projection is evidence of history, never a named-list source."""
    from .secure_sandbox import review_subject_from_lane_row

    for row in _review_subject_lanes(task_ref, branch):
        if review_subject_from_lane_row(row) != subject:
            continue
        try:
            notes = json.loads(row.get("notes") or "{}")
        except (ValueError, TypeError):
            continue
        if isinstance(notes, dict) and any(key in notes for key in ENGINE_LANE_FIELDS):
            return True
    return False


def _subject_is_ancestor(repo: Path, older: str, newer: str) -> bool:
    assert_no_write_lock_held("subprocess")
    result = subprocess.run(
        ["git", "-C", str(repo), "merge-base", "--is-ancestor", older, newer],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode not in (0, 1):
        raise RatchetRefused("review_ratchet_subject_unverified")
    return result.returncode == 0


def _bind_original_subject(
    repo: Path, subject: tuple[str, str] | None, history: dict[str, tuple[str | int, str, dict]], *, branch: str
) -> str | None:
    """Bind a separate review branch to the original subject branch it reviews.

    Proof is the validated ``review_subject`` plus an immutable engine tip or
    its lineage on the original local branch, with the last engine base.
    Branch names, notes prose and caller-listed IDs never participate.
    """
    if subject is None:
        return None
    base, tip = subject
    if not re.fullmatch("[0-9a-f]{40}", base) or not re.fullmatch("[0-9a-f]{40}", tip):
        raise RatchetRefused("review_ratchet_subject_unverified")
    matches = []
    # A canonical author reviewing its own source keeps its own history. An
    # unused foreign review branch cannot make it inherit that branch's receipt.
    own = history.get(branch)
    if own is not None:
        tasks = {item[2]["task_ref"] for item in history.values()}
        owners = [task_record(task) for task in tasks]
        if any(task and _short_branch(task.get("target_branch")) == branch for task in owners):
            original_tip = own[2].get("tip_sha")
            if own[1] != base:
                raise RatchetRefused("review_ratchet_subject_base_mismatch")
            if _resolve_local_branch(repo, branch) != tip or _git(repo, "rev-parse", review_source_ref(repo)) != tip:
                raise RatchetRefused("review_ratchet_subject_tip_mismatch")
            if (
                not isinstance(original_tip, str)
                or not re.fullmatch("[0-9a-f]{40}", original_tip)
                or not _subject_is_ancestor(repo, base, original_tip)
                or not _subject_is_ancestor(repo, original_tip, tip)
            ):
                raise RatchetRefused("review_ratchet_subject_history_mismatch")
            return branch
    for name, (_, item_base, identity) in history.items():
        if name == branch:
            continue
        head = _resolve_local_branch(repo, name)
        if identity.get("tip_sha") == tip or (head is not None and _subject_is_ancestor(repo, tip, head)):
            matches.append((name, item_base, identity.get("tip_sha")))
    if not matches:
        tasks = {item[2]["task_ref"] for item in history.values()}
        if any(_subject_has_engine_history(task, branch, subject) for task in tasks):
            raise RatchetRefused("review_ratchet_subject_history_missing")
        return None
    if len(matches) > 1:
        raise RatchetRefused("review_ratchet_subject_binding_ambiguous")
    name, original_base, original_tip = matches[0]
    if original_base != base:
        raise RatchetRefused("review_ratchet_subject_base_mismatch")
    if _git(repo, "rev-parse", review_source_ref(repo)) != tip:
        raise RatchetRefused("review_ratchet_subject_tip_mismatch")
    if not isinstance(original_tip, str) or not re.fullmatch("[0-9a-f]{40}", original_tip):
        raise RatchetRefused("review_ratchet_subject_unverified")
    if not _subject_is_ancestor(repo, base, tip) or not _subject_is_ancestor(repo, original_tip, tip):
        raise RatchetRefused("review_ratchet_subject_history_mismatch")
    return name


TASK_SUBJECT_FIELD = "task_subject"
# Producer-owned lane notes keys: written only by the registry producer, carried
# across public upserts, and never authored by a public lane writer.
PRODUCER_LANE_FIELDS = (TASK_SUBJECT_FIELD, "registry_correction")
_MAX_TASK_LANES = 500
_SCOPE_SCHEMA = "workbay/task-subject-scope@1"


def _commit(repo: Path, ref: str) -> str | None:
    """Resolve a commit; absence is ``None``, any other Git failure refuses."""
    assert_no_write_lock_held("subprocess")
    result = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode == 1:
        return None
    if result.returncode:
        raise RatchetRefused("review_ratchet_subject_unverified")
    return result.stdout.strip()


def _short_branch(value: object) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    return value.strip().removeprefix("refs/heads/")


def task_record(task_ref: str) -> dict | None:
    """The canonical durable task record (status, target branch/worktree, revision).

    A live ``handoff_state`` row wins (``source: "live"``). Archiving moves the
    row, not the facts it records, so without one the newest ``task_archives``
    snapshot reports the task's final record (``source: "archive"``). ``None``
    means neither store knows the task: unknown, never "unfinished".
    """
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    fields = ("status", "target_branch", "target_worktree_path", "revision")
    with _get_db_connection() as conn:
        row = conn.execute(
            "SELECT task_ref, status, target_branch, target_worktree_path, revision FROM handoff_state "
            "WHERE task_ref = ?",
            (task_ref,),
        ).fetchone()
        if row is not None:
            return {**dict(row), "source": "live"}
        archived = conn.execute(
            "SELECT snapshot_json FROM task_archives WHERE task_ref = ? ORDER BY archived_at DESC LIMIT 1",
            (task_ref,),
        ).fetchone()
    if archived is None:
        return None
    try:
        snapshot = json.loads(archived["snapshot_json"])
    except (TypeError, ValueError):
        snapshot = None
    active = snapshot.get("active") if isinstance(snapshot, dict) else None
    active = active if isinstance(active, dict) else {}
    return {"task_ref": task_ref, **{key: active.get(key) for key in fields}, "source": "archive"}


def archived_lane_row(task_ref: str, lane_id: str) -> dict | None:
    """The lane registration in the same newest ``task_archives`` snapshot ``task_record`` reads.

    ``None`` when the task has no archive, the snapshot is unreadable or it
    does not record exactly one row for the lane.
    """
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    with _get_db_connection() as conn:
        archived = conn.execute(
            "SELECT snapshot_json FROM task_archives WHERE task_ref = ? ORDER BY archived_at DESC LIMIT 1",
            (task_ref,),
        ).fetchone()
    try:
        snapshot = json.loads(archived["snapshot_json"]) if archived is not None else None
    except (TypeError, ValueError):
        return None
    rows = snapshot.get("worktree_lanes") if isinstance(snapshot, dict) else None
    matches = (
        [
            row
            for row in rows
            if isinstance(row, dict) and row.get("task_ref") == task_ref and row.get("lane_id") == lane_id
        ]
        if isinstance(rows, list)
        else []
    )
    return matches[0] if len(matches) == 1 else None


def _task_manifest(orchestrator_root: Path, task_ref: str) -> dict | None:
    """The task's own lane-orchestration manifest; ``None`` when absent or naming another task."""
    if "/" in task_ref or task_ref.startswith("."):
        return None
    try:
        manifest = json.loads((orchestrator_root / "config/lane-orchestration" / f"{task_ref}.json").read_text())
    except (OSError, ValueError):
        return None
    return manifest if isinstance(manifest, dict) and manifest.get("task_ref") == task_ref else None


def _manifest_lane(orchestrator_root: Path, task_ref: str, lane_id: str) -> tuple[dict, dict] | None:
    manifest = _task_manifest(orchestrator_root, task_ref)
    lanes = manifest.get("lanes") if manifest is not None else None
    lane = lanes.get(lane_id) if isinstance(lanes, dict) else None
    return (manifest, lane) if isinstance(lane, dict) else None


def _owned_roots(entries: object) -> list[str] | None:
    """Normalized owned roots; whole-tree ownership cannot separate a task's source."""
    from .lane_manifest import _normalize_owned_path

    if not isinstance(entries, list) or not entries or not all(isinstance(item, str) for item in entries):
        return None
    try:
        roots = {_normalize_owned_path(item) for item in entries}
    except ValueError:
        return None
    return None if "" in roots else sorted(roots)


def _task_source(
    repo: Path,
    orchestrator_root: Path,
    *,
    task_ref: str,
    lane_id: str,
    branch: str,
    tip: str | None,
    historical_baseline: bool = False,
) -> dict | None:
    """Evidence that an unfinished canonical task owns ``base..tip`` on a landed baseline.

    Only the durable task record, its manifest lane (owned scope and base) and
    immutable commits participate. Absent or contradictory evidence is ``None``.
    """
    task = task_record(task_ref)
    located = _manifest_lane(orchestrator_root, task_ref, lane_id)
    # An archived snapshot reports a final status; it never authorizes a source.
    if task is None or task.get("source") == "archive" or task["status"] == "done" or located is None:
        return None
    manifest, lane = located
    parent = _integration_parent(task, manifest)
    if _short_branch(task["target_branch"]) != branch and not parent:
        return None
    roots = _owned_roots(lane.get("owned_paths"))
    base = lane.get("base_sha")
    integration = _manifest_integration(manifest)
    if (
        _short_branch(lane.get("branch")) != branch
        # The integration parent's own branch is never one of its work units.
        or (parent and branch == integration)
        or roots is None
        or not isinstance(base, str)
        or not re.fullmatch("[0-9a-f]{40}", base)
        or tip is None
        or _commit(repo, base) != base
    ):
        return None
    landed = _commit(repo, f"refs/heads/{integration}")
    if landed is None or not _subject_is_ancestor(repo, base, landed) or not _subject_is_ancestor(repo, base, tip):
        return None
    # The first implementation source starts before it has a code commit.
    # An integration-parent work unit can start on a landed ancestor baseline: its
    # manifest authenticates the unit's own branch, worktree and owned scope.
    # Keep the existing exact-tip rule for a leaf task's older zero-ahead source.
    if tip == base and landed != base and not historical_baseline and not parent:
        return None
    # Keep the work unit's original identity base. A legacy source may have
    # merged newer integration history; those already-landed files do not
    # become its owned implementation delta (nor a new work-unit baseline).
    source_base = _git(repo, "merge-base", landed, tip)
    changed = sorted(_git(repo, "diff", "--name-only", "--no-renames", source_base, tip, "--").splitlines())
    if (not changed and tip != base) or any(
        not any(path == root or path.startswith(f"{root}/") for root in roots) for path in changed
    ):
        return None
    return {
        "task_ref": task_ref,
        "lane_id": lane_id,
        "subject_branch": branch,
        "base_sha": base,
        "tip_sha": tip,
        "integration_branch": integration,
        "owned_paths": roots,
        "changed_files": changed,
    }


def _declared_integration(record: dict) -> str | None:
    """The record's declared ``integration_branch`` when it is one valid Git branch name.

    ``record`` is a manifest, a pinned binding or a proof. Names are checked with
    the manifest writer's own ``check-ref-format --branch`` rules
    (``lane_postmerge._is_valid_integration_branch_name``): revision syntax such as
    ``<branch>~0``, ``^``, ``:``, ``..`` or ``@{`` names a commit, not a branch, and
    would slip past every ``integration == branch`` guard while Git still resolves it
    to the branch itself ([SECD-05], A3). Absent, blank, non-string or invalid
    declarations are ``None``.
    """
    from .lane_postmerge import _is_valid_integration_branch_name

    name = _short_branch(record.get("integration_branch"))
    return name if name is not None and _is_valid_integration_branch_name(name) else None


def _manifest_integration(manifest: dict) -> str:
    """The record's declared integration branch; ``main`` when it declares none or no valid branch.

    The one fallback every integration resolver shares ([ARCH-13], [REF-19]): an
    invalid ref name fails closed to ``main``, which evaluates every unlanded
    feature-parent commit too, so holds are never weakened ([SECD-05]).
    """
    return _declared_integration(manifest) or "main"


def resolve_manifest_integration(
    orchestrator_root: Path, task_ref: str | None, lane_id: str | None, *, incoming_branch: str | None = None
) -> str:
    """The integration branch a registered manifest lane lands on; the single fail-closed authority.

    ``main`` when the task has no manifest lane ``lane_id`` (including an
    absent or non-string identity, such as a malformed registry row). With
    ``incoming_branch`` (the branch whose integration is being resolved), also
    ``main`` when the manifest lane's declared ``branch`` is not that branch (as
    ``_task_source`` requires) or when the declared integration branch is that
    branch: a branch never integrates into itself ([SECD-05], [ARCH-13]). Invalid
    ref syntax already resolved to ``main`` in ``_manifest_integration``.
    """
    if not isinstance(task_ref, str) or not task_ref or not isinstance(lane_id, str) or not lane_id:
        return "main"
    located = _manifest_lane(orchestrator_root, task_ref, lane_id)
    if located is None:
        return "main"
    manifest, lane = located
    incoming = _short_branch(incoming_branch)
    if incoming_branch is not None and (incoming is None or _short_branch(lane.get("branch")) != incoming):
        return "main"
    candidate = _manifest_integration(manifest)
    return "main" if incoming_branch is not None and candidate == incoming else candidate


def _targets_integration(task: dict, manifest: dict) -> bool:
    """The task lands on its manifest's integration branch: it parents work units (#1462).

    The single structural parent rule ([ARCH-13], [REF-19]), whether the
    integration branch is ``main`` or a feature parent branch. A leaf task's
    target differs from the integration branch and is never a parent ([SECD-05]).
    """
    target = _short_branch(task.get("target_branch"))
    return target is not None and target == _manifest_integration(manifest)


def _integration_parent(task: dict, manifest: dict) -> bool:
    """An unfinished task whose work units are its manifest lanes, not its own branch."""
    return task.get("status") == "in_progress" and _targets_integration(task, manifest)


# Historical name: the parent rule once covered only ``main``.
_main_parent = _integration_parent


def _subject_worktree(orchestrator_root: Path, task: dict, task_ref: str, lane_id: str) -> object:
    located = _manifest_lane(orchestrator_root, task_ref, lane_id)
    if located and _integration_parent(task, located[0]):
        value = located[1].get("worktree_path")
        return (
            worktree_root.expand_lane_path(value, orchestrator_root=orchestrator_root)
            if isinstance(value, str)
            else None
        )
    return task.get("target_worktree_path")


def _same_worktree(left: object, right: object) -> bool:
    if not isinstance(left, str) or not left or not isinstance(right, str) or not right:
        return False
    try:
        return Path(left).expanduser().resolve() == Path(right).expanduser().resolve()
    except (OSError, RuntimeError):
        return False


def _scope_worktree_holds(repo: Path, recorded: object, target: object, *, branch: str, tip: str) -> bool:
    """Revalidate a relocated scope against the repository that sealed it."""
    from .invocation_disposition import regular_bytes
    from .review_cycle_dispatch import _subject_probe, authority

    if not isinstance(recorded, str) or "\0" in recorded or not Path(recorded).is_absolute():
        return False
    if not isinstance(target, str) or not target:
        return False
    try:
        live = Path(target).expanduser().resolve(strict=True)
        if not live.is_dir():
            return False
        # Publication stores the canonical path. Keep the historical proof
        # for an unchanged checkout, whose branch can have advanced since.
        if live == Path(recorded):
            return True

        assert_no_write_lock_held("subprocess")
        common = authority(repo).parent.resolve(strict=True)
        live_common, git_dir, top_level = _subject_probe(
            live,
            "rev-parse",
            "--path-format=absolute",
            "--git-common-dir",
            "--absolute-git-dir",
            "--show-toplevel",
            check=True,
        ).stdout.splitlines()
        if Path(live_common).resolve(strict=True) != common or Path(top_level).resolve(strict=True) != live:
            return False
        admin = Path(git_dir).resolve(strict=True)
        if admin != common:
            # The backlink ties this checkout's Git directory to its registry entry.
            if admin.parent != common / "worktrees":
                return False
            backlink = os.fsdecode(regular_bytes(admin / "gitdir")).removesuffix("\n")
            if (admin / backlink).resolve(strict=True) != live / ".git":
                return False

        listing = _subject_probe(repo, "worktree", "list", "--porcelain", "-z", check=True).stdout
        entries = [entry.split("\0")[1:] for entry in listing.split("\0\0") if entry.startswith(f"worktree {live}\0")]
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        return False
    if len(entries) != 1:
        return False
    fields = entries[0]
    return (
        f"branch refs/heads/{branch}" in fields
        and f"HEAD {tip}" in fields
        and not any(field.partition(" ")[0] == "prunable" for field in fields)
    )


def _scope_path(repo: Path, binding: dict) -> Path:
    from .review_cycle_dispatch import authority

    digest = hashlib.sha256(json.dumps(binding, sort_keys=True).encode()).hexdigest()
    return authority(repo) / "task_subject_scopes" / (digest + ".json")


def _scope_record(repo: Path, binding: dict) -> dict | None:
    """Private producer metadata, never a path/annotation accepted from notes."""
    from .review_cycle_dispatch import authority
    from .review_cycle_reconciliation import EvidenceHold, _read

    try:
        record, _ = _read(_scope_path(repo, binding), authority(repo), private_mode=True)
        return record if _monotonic_scopes(record, binding) is not None else None
    except (EvidenceHold, OSError, ValueError, TypeError, KeyError):
        return None


def _monotonic_scopes(record: object, binding: dict) -> list[list[str]] | None:
    """The authorization history of a protected scope record, if it is monotonic widening.

    The caller supplies the record read from private producer custody, which
    only the registry producer's public upsert (``_publish_scope``) writes.
    Its first entry is the immutable original binding's roots and each later
    entry a strict superset of its predecessor. A shrink, gap, replacement,
    non-canonical entry or another binding's record is unauthenticated
    (``None``). SECD-01, SECD-05, SECD-07 (Security Engineering).
    """
    if not isinstance(record, dict) or record.get("schema") != _SCOPE_SCHEMA or record.get("original") != binding:
        return None
    scopes = record.get("authorized_scopes")
    if (
        not isinstance(scopes, list)
        or not scopes
        or scopes[0] != binding.get("owned_paths")
        or any(not isinstance(scope, list) or _owned_roots(scope) != scope for scope in scopes)
        or any(not set(left) < set(right) for left, right in zip(scopes, scopes[1:]))
    ):
        return None
    return scopes


def _publish_scope(repo: Path, binding: dict, worktree_path: str, roots: list[str]) -> bool:
    """Called only by the registry producer on a public, validated upsert.

    One original snapshot plus monotonic authorizations; contraction and path
    replacement cannot erase a resource already owned by this work unit.
    """
    from .review_cycle_dispatch import _save

    path = _scope_path(repo, binding)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.with_suffix(".lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            record = (
                _scope_record(repo, binding)
                if path.exists()
                else {
                    "schema": _SCOPE_SCHEMA,
                    "original": binding,
                    "worktree_path": str(Path(worktree_path).resolve()),
                    "authorized_scopes": [binding["owned_paths"]],
                }
            )
            if record is None or not _same_worktree(record["worktree_path"], worktree_path):
                return False
            previous = record["authorized_scopes"][-1]
            if roots != previous:
                if not set(previous) < set(roots):
                    return False
                record["authorized_scopes"].append(roots)
            _save(path, record)
            # pass_rescue's atomic writer uses a private temporary by default.
            path.chmod(0o600)
            return True
    except (OSError, ValueError):
        raise RatchetRefused("review_ratchet_scope_publication_unavailable")


def _binding_holds(repo: Path, orchestrator_root: Path, binding: dict, *, historical_baseline: bool = False) -> bool:
    tip = binding.get("tip_sha")
    if not isinstance(tip, str) or not re.fullmatch("[0-9a-f]{40}", tip) or _commit(repo, tip) != tip:
        return False
    current = _task_source(
        repo,
        orchestrator_root,
        task_ref=str(binding.get("task_ref") or ""),
        lane_id=str(binding.get("lane_id") or ""),
        branch=str(binding.get("subject_branch") or ""),
        tip=tip,
        historical_baseline=historical_baseline,
    )
    record = _scope_record(repo, binding)
    if record is None and _scope_path(repo, binding).exists():
        return False
    if record is not None:
        # Even a reversion to the original scope is a contraction after an
        # authorized expansion. The original remains immutable, current scope
        # must equal the last producer authorization.
        roots = record["authorized_scopes"][-1]
        if current != {**binding, "owned_paths": roots} or not set(binding["owned_paths"]) <= set(roots):
            return False
        task = task_record(binding["task_ref"]) or {}
        target = _subject_worktree(orchestrator_root, task, binding["task_ref"], binding["lane_id"])
        return _scope_worktree_holds(
            repo, record.get("worktree_path"), target, branch=binding["subject_branch"], tip=tip
        )
    return current == binding


def derive_task_subject(
    repo: Path, orchestrator_root: Path, *, task_ref: str, lane_id: str, branch: str, worktree_path: str
) -> dict | None:
    """Producer proof that a canonical task or main-parent lane owns its source.

    The registered lane must be the task's own target branch and worktree, its
    manifest lane must name the owned scope and a base already on the
    integration branch, and every change in ``base..tip`` must be owned. The
    subject is the task's own branch, never a newer row, timestamp or label.
    """
    task = task_record(task_ref)
    target = _subject_worktree(orchestrator_root, task or {}, task_ref, lane_id)
    if not _same_worktree(target, worktree_path):
        return None
    return _task_source(
        repo,
        orchestrator_root,
        task_ref=task_ref,
        lane_id=lane_id,
        branch=branch,
        tip=_commit(repo, f"refs/heads/{branch}"),
    )


TASK_SUBJECT_CORRECTION_SCHEMA = "workbay/task-subject-correction@1"
REANCHOR_REASON = "empty_delta_first_parent_reanchor"


def _first_parent_descendant(repo: Path, older: str, newer: str) -> bool:
    """``older`` lies on ``newer``'s first-parent chain, not only on a merged side branch."""
    if not _subject_is_ancestor(repo, older, newer):
        return False
    chain = _git(repo, "rev-list", "--first-parent", "--parents", f"{older}..{newer}").splitlines()
    return bool(chain) and chain[-1].split()[1:2] == [older]


REANCHOR_RECEIPT_MODEL_STARTED = "dispatch_receipt_model_started"
REANCHOR_RECEIPT_UNVERIFIED = "dispatch_receipt_unverified"
# The fields a still-prepared reservation may carry before any shell consumes
# its transfer (mirrors lane_close_observation._prepared_engine_receipt). Any
# other key is transport, completion, settlement or adapter evidence.
_PREPARED_RECEIPT_KEYS = frozenset({
    "state", "settlement_owner", "token", "identity", "decision", "managed_identity", "managed_source",
    "source_issuer", "source_review_scope", "threat_model_pin", "recovered_missing_receipt",
})
# Positive execution facts: any truthy value means a model process ran.
_MODEL_RAN_FACTS = ("process_ran", "served_model", "observed_model", "turns", "rounds", "observed_tokens", "tokens")


def _receipt_names_binding(receipt: object, binding: dict) -> bool:
    """The receipt was issued for ``binding`` or its subject branch; an unshaped receipt cannot prove otherwise."""
    identity = receipt.get("identity") if isinstance(receipt, dict) else None
    branch = binding.get("subject_branch")
    return (
        not isinstance(identity, dict)
        or receipt.get("source_task_subject") == binding
        or branch in (identity.get("subject_branch"), receipt.get("source_branch"))
    )


def _charged_row(row: object) -> bool:
    """A settled ledger row the producer charged: its own evidence that a model turn ran.

    Same rule as the ledger's ``_settled_decision``: every settled class other
    than ``infra_stop`` charges the round (a provider refusal row also records it).
    """
    return (
        isinstance(row, dict)
        and row.get("completion") is not None
        and (row.get("round_charged") is True or row.get("outcome_class") != "infra_stop")
    )


def _uncharged_refusal_row(row: object) -> bool:
    """A ledger row settled as a free pre-model ``dispatch_refused`` (no provider-side model call)."""
    completion = row.get("completion") if isinstance(row, dict) else None
    return (
        isinstance(completion, dict)
        and completion.get("outcome") == "dispatch_refused"
        and row.get("outcome_class") == "infra_stop"
        and row.get("round_charged", False) is False
        and row.get("provider_refusal") is None
    )


def _receipt_model_started(receipt: dict, row: dict | None) -> bool:
    """Orchestrator-owned positive evidence that this dispatch reached a model."""
    records = [receipt]
    if isinstance(receipt.get("dispatch_receipt"), dict):
        records.append(receipt["dispatch_receipt"])
    for record in records:
        if record.get("model_started") is True or record.get("model_process_started") is True:
            return True
        if any(record.get(key) for key in _MODEL_RAN_FACTS):
            return True
    settlement = receipt.get("settlement")
    if isinstance(settlement, dict) and (settlement.get("round_charged") is True or _charged_row(settlement.get("row"))):
        return True
    return _charged_row(row)


def _classify_dispatch_receipt(repo: Path, path: Path, receipt: object, pinned: dict) -> str | None:
    """``None`` only when orchestrator evidence proves this receipt's dispatch never reached a model.

    Proof is fail-closed (SECD-05) and never reads agent-claimed text: the
    receipt sits at its own dispatch id's path, froze the pinned base as its
    managed source, carries no model-start fact, and either holds a native
    pre-model refusal that settlement's own predicate accepts (with an
    uncharged or still-pending ledger row) or is a bare prepared reservation
    the ledger settled as an uncharged ``dispatch_refused``. A prepared engine
    receipt whose row is still pending is NOT proof: local backends run the
    model without ever moving the receipt past ``prepared``.
    """
    from .review_cycle_dispatch import _native_pre_model_reason, reserved_row

    if not isinstance(receipt, dict) or not isinstance(receipt.get("identity"), dict):
        return REANCHOR_RECEIPT_UNVERIFIED
    identity = receipt["identity"]
    dispatch_id = identity.get("dispatch_id")
    if not isinstance(dispatch_id, str) or path.name != hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json":
        return REANCHOR_RECEIPT_UNVERIFIED
    try:
        row = reserved_row(repo, identity)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
        row = None
    if _receipt_model_started(receipt, row):
        return REANCHOR_RECEIPT_MODEL_STARTED
    base = pinned.get("base_sha")
    managed = receipt.get("managed_source")
    decision = receipt.get("decision")
    if (
        row is None
        or not isinstance(managed, dict)
        or managed.get("head_sha") != base
        or receipt.get("source_head", base) != base
        or not isinstance(decision, dict)
        or decision.get("status") != "reserved"
    ):
        return REANCHOR_RECEIPT_UNVERIFIED
    native = receipt.get("native_pre_model_refusal")
    if native is not None:
        if _native_pre_model_reason(receipt, native) is None:
            return REANCHOR_RECEIPT_UNVERIFIED
        return None if row.get("completion") is None or _uncharged_refusal_row(row) else REANCHOR_RECEIPT_UNVERIFIED
    if receipt.get("state") == "prepared" and set(receipt) <= _PREPARED_RECEIPT_KEYS and _uncharged_refusal_row(row):
        return None
    return REANCHOR_RECEIPT_UNVERIFIED


@contextmanager
def _dispatch_receipt_custody(repo: Path, binding: dict):
    """Yield ``(blocker, superseded_dispatch_ids)`` while holding every matching receipt's lock.

    CON-11: the classification and the re-anchor that relies on it happen
    under the same per-receipt locks the dispatch producers take, so a
    prepared reservation cannot be consumed or settled in between. Locks are
    taken non-blocking; contention is live custody and fails closed. Any
    unreadable directory or receipt cannot prove absence and is unverified.
    """
    from contextlib import ExitStack

    from .review_cycle_dispatch import authority

    root = authority(repo) / "review_cycle_dispatch"
    with ExitStack() as stack:
        try:
            paths = sorted(root.iterdir())
        except FileNotFoundError:
            yield None, []
            return
        except OSError:
            yield REANCHOR_RECEIPT_UNVERIFIED, []
            return
        verdicts: list[str | None] = []
        superseded: list[str] = []
        for path in paths:
            if path.suffix != ".json":
                continue
            try:
                receipt = json.loads(path.read_bytes())
            except (OSError, ValueError):
                verdicts.append(REANCHOR_RECEIPT_UNVERIFIED)
                continue
            if not _receipt_names_binding(receipt, binding):
                continue
            try:
                lock = stack.enter_context(path.with_suffix(".lock").open("a+b"))
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                receipt = json.loads(path.read_bytes())
            except (OSError, ValueError):
                verdicts.append(REANCHOR_RECEIPT_UNVERIFIED)
                continue
            verdict = _classify_dispatch_receipt(repo, path, receipt, binding)
            verdicts.append(verdict)
            if verdict is None:
                superseded.append(receipt["identity"]["dispatch_id"])
        if REANCHOR_RECEIPT_MODEL_STARTED in verdicts:
            yield REANCHOR_RECEIPT_MODEL_STARTED, []
        elif REANCHOR_RECEIPT_UNVERIFIED in verdicts:
            yield REANCHOR_RECEIPT_UNVERIFIED, []
        else:
            yield None, sorted(superseded)


def _binding_dispatch_reanchor_blocker(repo: Path, binding: dict) -> tuple[str | None, list[str]]:
    """Why the binding's dispatch receipts forbid a re-anchor, and the proven no-model ones it would supersede.

    ``dispatch_receipt_model_started`` when any matching receipt reached a
    model, ``dispatch_receipt_unverified`` when any cannot be proven pre-model,
    else ``None`` with the superseded dispatch ids (empty when receiptless).
    """
    with _dispatch_receipt_custody(repo, binding) as verdict:
        return verdict


def task_subject_reanchor_blocker(
    repo: Path, orchestrator_root: Path, *, pinned: dict, fresh: dict | None, worktree_path: str
) -> str | None:
    """The first unmet empty-delta re-anchor condition, or ``None`` when every one holds.

    A binding that never produced code (tip == base, no changed files) has no
    work a forward re-anchor could misattribute. It moves only to the
    integration branch's current tip, reached from the pinned base along that
    branch's first parent, with the lane branch and manifest base at exactly
    that commit, the producer's fresh source otherwise identical (task, lane,
    branch, integration, authorized scope, worktree) and no dispatch receipt
    for the old binding unless every such receipt is proven never to have
    reached a model (``_classify_dispatch_receipt``).
    """
    base = pinned.get("base_sha")
    if (
        not isinstance(base, str)
        or not re.fullmatch("[0-9a-f]{40}", base)
        or pinned.get("tip_sha") != base
        or pinned.get("changed_files") != []
    ):
        return "pinned_delta_not_empty"
    landed = _commit(repo, f"refs/heads/{_manifest_integration(pinned)}")
    if landed is None:
        return "integration_branch_unresolved"
    if landed == base:
        return "integration_not_moved"
    if _commit(repo, base) != base or not _first_parent_descendant(repo, base, landed):
        return "new_base_not_first_parent_descendant"
    if _commit(repo, f"refs/heads/{pinned.get('subject_branch')}") != landed:
        return "branch_tip_not_new_base"
    located = _manifest_lane(orchestrator_root, str(pinned.get("task_ref") or ""), str(pinned.get("lane_id") or ""))
    if located is None or located[1].get("base_sha") != landed:
        return "manifest_base_not_new_base"
    if fresh is None:
        return "fresh_source_unproven"
    record = _scope_record(repo, pinned)
    if record is None:
        return "scope_record_unverified"
    authorized = record["authorized_scopes"][-1]
    if fresh != {**pinned, "base_sha": landed, "tip_sha": landed, "owned_paths": authorized}:
        return "identity_or_scope_changed"
    if record is not None and not _same_worktree(record["worktree_path"], worktree_path):
        return "worktree_changed"
    # The returned code stays ``dispatch_receipt_exists`` for compatibility;
    # _reanchor_diagnosis names the distinct receipt verdict.
    if _binding_dispatch_reanchor_blocker(repo, pinned)[0] is not None:
        return "dispatch_receipt_exists"
    return None


def _correction_path(repo: Path, binding: dict) -> Path:
    from .review_cycle_dispatch import authority

    digest = hashlib.sha256(json.dumps(binding, sort_keys=True).encode()).hexdigest()
    return authority(repo) / "task_subject_corrections" / (digest + ".json")


def task_subject_correction(repo: Path, binding: dict) -> dict | None:
    """The audited correction that re-anchored to ``binding``, if the producer recorded one."""
    path = _correction_path(repo, binding)
    try:
        if path.resolve() != path or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o077:
            return None
        record = json.loads(path.read_bytes())
    except (OSError, ValueError):
        return None
    if not isinstance(record, dict) or record.get("schema") != TASK_SUBJECT_CORRECTION_SCHEMA:
        return None
    return record if record.get("binding") == binding else None


def _record_task_subject_correction(
    repo: Path, pinned: dict, binding: dict, superseded_no_model_receipts: list[str] | None = None
) -> None:
    """Producer-private audit of a re-anchor, shaped like the registry's ``registry_correction``.

    Reuse rebind_lane's supersedes, reason, actor and corrected_at audit
    convention. Its writer requires different tasks, so this same-task
    correction uses the existing private atomic _save writer. Written before the
    new binding is published. Replaying the identical correction is a no-op.
    Proven no-model dispatch receipts of the old binding are recorded in the
    additive ``superseded_no_model_receipts`` field (absent when receiptless).
    """
    from datetime import UTC, datetime

    from .review_cycle_dispatch import _save

    path = _correction_path(repo, binding)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.with_suffix(".lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if path.exists():
                existing = task_subject_correction(repo, binding)
                if existing is None or existing.get("supersedes") != pinned:
                    raise RatchetRefused("review_ratchet_task_subject_correction_conflict")
                return
            record = {
                "schema": TASK_SUBJECT_CORRECTION_SCHEMA,
                "task_ref": binding["task_ref"],
                "lane_id": binding["lane_id"],
                "supersedes": pinned,
                "binding": binding,
                "reason": REANCHOR_REASON,
                "actor": "registry_producer",
                "corrected_at": datetime.now(UTC).isoformat(timespec="seconds"),
            }
            if superseded_no_model_receipts:
                record["superseded_no_model_receipts"] = sorted(superseded_no_model_receipts)
            _save(path, record)
            path.chmod(0o600)
    except RatchetRefused:
        raise
    except (OSError, ValueError):
        raise RatchetRefused("review_ratchet_task_subject_correction_unavailable")


def pin_task_subject(
    repo: Path, orchestrator_root: Path, *, task_ref: str, lane_id: str, branch: str, worktree_path: str, pinned: object
) -> dict | None:
    """Keep an established binding; only a no-longer-valid one for the same subject is re-anchored."""
    fresh = derive_task_subject(
        repo, orchestrator_root, task_ref=task_ref, lane_id=lane_id, branch=branch, worktree_path=worktree_path
    )
    if not isinstance(pinned, dict):
        if fresh is not None:
            _publish_scope(repo, fresh, worktree_path, fresh["owned_paths"])
        return fresh
    if fresh is None:
        return pinned
    record = _scope_record(repo, pinned)
    if fresh == pinned:
        if record is None:
            _publish_scope(repo, pinned, worktree_path, pinned["owned_paths"])
        return pinned
    # Recompute the original tip, not the branch's later implementation tip.
    # Only owned scope may evolve. Public upsert is the authorization point;
    # merely editing the manifest never authorizes new scope.
    current = _task_source(
        repo,
        orchestrator_root,
        task_ref=task_ref,
        lane_id=lane_id,
        branch=branch,
        tip=pinned.get("tip_sha"),
        historical_baseline=True,
    )
    if current is not None and current == {**pinned, "owned_paths": current["owned_paths"]}:
        previous = record["authorized_scopes"][-1] if record else pinned["owned_paths"]
        if set(previous) <= set(current["owned_paths"]) and (
            record is None or _same_worktree(record["worktree_path"], worktree_path)
        ):
            _publish_scope(repo, pinned, worktree_path, current["owned_paths"])
        return pinned
    # Do not turn mutation of base/branch/worktree/history into a fresh source.
    # The one exception is an empty-delta binding whose integration moved: it is
    # re-anchored only under every audited condition, with a recorded correction.
    if (
        task_subject_reanchor_blocker(repo, orchestrator_root, pinned=pinned, fresh=fresh, worktree_path=worktree_path)
        is None
    ):
        # Re-verify the old binding's receipts under their locks and act while
        # still holding them, so no reservation advances in between (CON-11).
        with _dispatch_receipt_custody(repo, pinned) as (receipt_blocker, superseded):
            if receipt_blocker is None:
                _record_task_subject_correction(repo, pinned, fresh, superseded)
                _publish_scope(repo, fresh, worktree_path, fresh["owned_paths"])
                return fresh
    return pinned


def task_subject_binding(row: dict) -> dict | None:
    notes = row.get("notes")
    try:
        envelope = json.loads(notes) if isinstance(notes, str) and notes.strip().startswith("{") else None
    except ValueError:
        return None
    binding = envelope.get(TASK_SUBJECT_FIELD) if isinstance(envelope, dict) else None
    return binding if isinstance(binding, dict) else None


def _branch_key(value: object) -> str | None:
    """Group rows by the same branch name ``resolve_lane_by_branch`` looks up.

    Lane custody normalizes ``refs/heads/x`` and ``refs/remotes/origin/x``;
    grouping must agree with it or one branch splits into several groups. A
    name custody rejects keeps its short form, and custody then refuses it.
    """
    from workbay_handoff_mcp.lanes_recording import _normalize_branch_lookup_name

    return _normalize_branch_lookup_name(value) or _short_branch(value)


def _authenticated_supersession(branch: str) -> tuple[frozenset[int], frozenset[int]] | None:
    """``(current row ids, consolidated-away row ids)`` for ``branch``; ``None`` when unproven.

    ``lanes_custody.resolve_lane_by_branch`` is the one authority for which
    registration of a branch is current ([DATA-14]): it re-validates every
    append-only consolidation record against exact row identity and
    incarnation. A lookup error, refusal, ambiguity or unexpected shape proves
    nothing. Only consolidation links whose canonical endpoint is a current
    row count; a registry-correction (rebind) link carries no canonical
    endpoint and moves a row to another task, so it is never accepted here.
    """
    from workbay_handoff_mcp.lanes_custody import PROVENANCE_CONSOLIDATION, resolve_lane_by_branch

    try:
        result = resolve_lane_by_branch(branch)
    except (sqlite3.Error, OSError, RuntimeError, ValueError, TypeError, KeyError):
        return None
    data = result.get("data") if isinstance(result, dict) else None
    if not isinstance(data, dict) or result.get("ok") is not True or data.get("ambiguous") is not False:
        return None
    current_rows, superseded_rows = data.get("current"), data.get("superseded")
    if not isinstance(current_rows, list) or not isinstance(superseded_rows, list):
        return None
    current = frozenset(r["id"] for r in current_rows if isinstance(r, dict) and type(r.get("id")) is int)
    if not current or len(current) != len(current_rows):
        return None
    superseded: set[int] = set()
    for entry in superseded_rows:
        if not isinstance(entry, dict) or type(entry.get("row_id")) is not int:
            return None
        if (
            entry.get("provenance") == PROVENANCE_CONSOLIDATION
            and type(entry.get("superseded_by")) is int
            # Exact int first: ``True``/``1.0`` must not match row 1, and an
            # unhashable value must not raise out of the membership test.
            and type(entry.get("canonical_row_id")) is int
            and entry["canonical_row_id"] in current
            and entry["row_id"] not in current
        ):
            superseded.add(entry["row_id"])
    return current, frozenset(superseded)


def _exclude_authenticated_superseded_bindings(bindings: list[tuple[dict, dict]]) -> list[tuple[dict, dict]]:
    """Drop only rows lane custody authenticates as consolidated away ([GRPH-27]).

    ``worktree_lanes`` keeps every historical row, so a task whose terminal
    lane was superseded on its branch still lists that row's binding next to
    the canonical one. A row is set aside only when custody resolves its
    branch unambiguously, names it in a consolidation link whose canonical
    endpoint is current, and the row is itself terminal (consolidation only
    ever supersedes terminal rows). Status or notes alone set nothing aside.
    The survivors on such a branch must all be current rows; otherwise the
    original list is returned and the caller still refuses the conflict
    ([SECD-05]).
    """
    from workbay_handoff_mcp.lanes_custody import TERMINAL_LANE_STATUSES

    by_branch: dict[str, list[tuple[dict, dict]]] = {}
    for row, binding in bindings:
        name = _branch_key(row.get("branch"))
        if name is None or type(row.get("id")) is not int:
            return bindings
        by_branch.setdefault(name, []).append((row, binding))
    kept: list[tuple[dict, dict]] = []
    for name, members in by_branch.items():
        if len(members) < 2:
            kept.extend(members)
            continue
        proof = _authenticated_supersession(name)
        if proof is None:
            return bindings
        current, superseded = proof
        survivors = [
            (row, binding)
            for row, binding in members
            if not (
                row["id"] in superseded and row["id"] not in current and row.get("status") in TERMINAL_LANE_STATUSES
            )
        ]
        if len(survivors) < len(members) and any(row["id"] not in current for row, _ in survivors):
            return bindings
        kept.extend(survivors)
    return kept


def _custody_current_on_branch(row: dict, task_rows: list) -> bool:
    """Whether ``row`` may stand for its branch among the task's other rows ([SECD-05]).

    A row without a ``task_subject`` never reaches the binding conflict check,
    so a bindingless canonical row would otherwise leave a superseded row's
    binding as the sole candidate. Whenever any other same-task row (bound or
    not) names the same branch, only lane custody may say which one is
    current; an unproven or contrary answer proves nothing ([DATA-14]).
    """
    key = _branch_key(row.get("branch"))
    row_id = row.get("id")
    if key is None or type(row_id) is not int:
        return False
    if not any(
        isinstance(other, dict) and other.get("id") != row_id and _branch_key(other.get("branch")) == key
        for other in task_rows
    ):
        return True
    proof = _authenticated_supersession(key)
    return proof is not None and row_id in proof[0]


def _proven_task_subject(
    repo: Path, orchestrator_root: Path, task_ref: str, *, branch: str | None = None, historical_baseline: bool = False
) -> dict | None:
    """The task's producer-pinned original subject, re-verified against canonical evidence.

    Absent, forged or stale bindings are unproven (``None``), so dispatch keeps
    its ancestry hold; two different bindings for one task refuse. The
    dispatching source must descend from the proven baseline.
    """
    from workbay_handoff_mcp.lanes_api import list_lanes

    result = list_lanes(task_ref=task_ref, limit=_MAX_TASK_LANES)
    data = result.get("data") if isinstance(result, dict) else None
    if not isinstance(data, dict) or result.get("ok") is not True or data.get("has_more"):
        raise RatchetRefused("review_ratchet_subject_lookup_failed")
    task_rows = data.get("lanes") or []
    bindings = [(row, binding) for row in task_rows if (binding := task_subject_binding(row))]
    task = task_record(task_ref) or {}
    # A task targeting its integration branch (``main`` or a feature parent,
    # #1462) is a parent of work units, not itself one feature. Leaf tasks
    # still have one original subject shared by all their children. One
    # structural rule (N2): without a manifest the integration branch is ``main``.
    parent = _targets_integration(task, _task_manifest(orchestrator_root, task_ref) or {})
    if parent and branch is not None:
        bindings = [(row, binding) for row, binding in bindings if binding.get("subject_branch") == branch]
    if not bindings:
        return None
    if len({json.dumps(binding, sort_keys=True) for _, binding in bindings}) > 1:
        # Only lane custody may set a historical row aside; whatever it cannot
        # authenticate stays in and still refuses as a conflict ([SECD-05]).
        bindings = _exclude_authenticated_superseded_bindings(bindings)
        if not bindings:
            return None
        if len({json.dumps(binding, sort_keys=True) for _, binding in bindings}) > 1:
            raise RatchetRefused("review_ratchet_task_subject_conflict")
    row, binding = bindings[0]
    if not _custody_current_on_branch(row, task_rows):
        # Never fall back to a row custody does not prove current, even when
        # the current row carries no binding of its own.
        return None
    target = _subject_worktree(orchestrator_root, task, task_ref, str(row.get("lane_id") or ""))
    if (
        binding.get("task_ref") != task_ref
        or row.get("task_ref") != task_ref
        or binding.get("lane_id") != row.get("lane_id")
        or binding.get("subject_branch") != _short_branch(row.get("branch"))
        or not _same_worktree(target, row.get("worktree_path"))
        # Review ranges advance independently; this is the original identity
        # proof, not source_review_scope's current integration-to-tip range.
        or not _binding_holds(repo, orchestrator_root, binding, historical_baseline=historical_baseline)
        or not _subject_is_ancestor(repo, binding["tip_sha"], review_source_ref(repo))
    ):
        return None
    return binding


def proven_task_subject(
    repo: Path, orchestrator_root: Path, task_ref: str, *, branch: str | None = None
) -> dict | None:
    return _proven_task_subject(repo, orchestrator_root, task_ref, branch=branch)


def _landed_source_time_scope(repo: Path, private: Path, binding: dict, lane: dict, member: dict) -> bool:
    """Check the scope of a custody-verified original receipt for a done task.

    The protected producer record fixes the original scope and baseline. The
    manifest and native lane can corroborate that identity, but cannot supply
    it. The original base remains usable after integration absorbs the delta.
    A scope widened through the public upsert keeps this proof only as an
    authenticated monotonic history, and the manifest must name exactly its
    latest authorization; a manifest edit alone authorizes nothing.
    """
    from .review_cycle_reconciliation import _read

    if task_subject_binding(lane) != binding or binding.get("base_sha") != member.get("base_sha"):
        return False
    record, _ = _read(_scope_path(repo, binding), private, private_mode=True)
    roots = _owned_roots(binding.get("owned_paths"))
    scopes = _monotonic_scopes(record, binding)
    if (
        roots is None
        or binding["owned_paths"] != roots
        or scopes is None
        or _owned_roots(member.get("owned_paths")) != scopes[-1]
        or not _same_worktree(record.get("worktree_path"), lane.get("worktree_path"))
    ):
        return False
    base, tip = binding.get("base_sha"), binding.get("tip_sha")
    if not all(
        isinstance(sha, str) and re.fullmatch("[0-9a-f]{40}", sha) and _commit(repo, sha) == sha for sha in (base, tip)
    ) or not _subject_is_ancestor(repo, base, tip):
        return False
    # At source time the merge base could already have moved beyond the lane's
    # pinned base. The protected publication records that delta as observed.
    changed = binding.get("changed_files")
    return (
        isinstance(changed, list)
        and bool(changed) == (tip != base)
        and all(
            isinstance(path, str) and any(path == root or path.startswith(root + "/") for root in roots)
            for path in changed
        )
        and changed == sorted(set(changed))
    )


def source_task_subject_scope(repo: Path, orchestrator_root: Path, snapshot: dict) -> list[str] | None:
    """Authenticate source-time scope separately from current authorization.

    New registrations keep their original binding. For pre-fix producers that
    already re-anchored on expansion, the original protected dispatch and its
    first-publication lane-cycle join are required. A current notes snapshot
    alone cannot retroactively supply source-time scope or worktree identity.
    """
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get("task_ref"), str):
        return None
    current = _proven_task_subject(
        repo, orchestrator_root, snapshot["task_ref"], branch=snapshot.get("subject_branch"), historical_baseline=True
    )
    if current is None:
        return None
    record = _scope_record(repo, current)
    if current == snapshot:
        return record["authorized_scopes"][-1] if record else current["owned_paths"]
    # Legacy expansion is accepted only after the current public producer has
    # durably authorized scope. A manually edited manifest/notes pair is inert.
    if record is None or any(
        current.get(k) != snapshot.get(k)
        for k in ("task_ref", "lane_id", "subject_branch", "base_sha", "integration_branch")
    ):
        return None
    roots = record["authorized_scopes"][-1]
    original_roots = _owned_roots(snapshot.get("owned_paths"))
    if original_roots is None or not set(original_roots) < set(roots):
        return None
    original = _task_source(
        repo,
        orchestrator_root,
        task_ref=snapshot["task_ref"],
        lane_id=snapshot["lane_id"],
        branch=snapshot["subject_branch"],
        tip=snapshot.get("tip_sha"),
        historical_baseline=True,
    )
    if original != {**snapshot, "owned_paths": roots}:
        return None
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    from .review_cycle_dispatch import authority
    from .review_cycle_reconciliation import EvidenceHold, _read

    private = authority(repo)
    from workbay_handoff_mcp import RuntimeConfig

    state_dir = RuntimeConfig.for_repo(orchestrator_root).state_dir
    try:
        # Stream bounded records rather than making unrelated lifetime history
        # an authorization limit. Only matching source receipts need a pass join.
        authenticated = False
        for path in (private / "review_cycle_dispatch").glob("*.json"):
            receipt, _ = _read(path, private)
            identity = receipt.get("identity") or {}
            if (
                receipt.get("source_task_subject") != snapshot
                or identity.get("kind") != "implement"
                or identity.get("subject_branch") != snapshot["subject_branch"]
                or receipt.get("source_branch") != snapshot["subject_branch"]
                or receipt.get("source_head") != snapshot["tip_sha"]
                or receipt.get("source_tree") != _git(repo, "rev-parse", snapshot["tip_sha"] + "^{tree}")
                or path.stem != hashlib.sha256(identity.get("dispatch_id", "").encode()).hexdigest()
            ):
                continue
            linked = False
            for pass_path in passes_to_read(Path(state_dir), dispatch_id=identity["dispatch_id"]):
                try:
                    state, _ = _read(pass_path, state_dir)
                except EvidenceHold as exc:
                    import stat

                    from .invocation_disposition import legacy_pass_identity

                    info = pass_path.lstat()
                    # Preserve this protected reader's path/owner/mode checks;
                    # only its size limit may use the foreign identity fallback.
                    if (
                        str(exc) != "authority_custody_invalid"
                        or not stat.S_ISREG(info.st_mode)
                        or info.st_uid != os.getuid()
                        or info.st_mode & 0o022
                        or info.st_size <= 32 * 1024 * 1024
                    ):
                        raise
                    legacy_identity = legacy_pass_identity(pass_path, include_bindings=True)
                    if (
                        legacy_identity["task_ref"] != snapshot["task_ref"]
                        and legacy_identity.get("review_cycle_dispatch_id") != identity["dispatch_id"]
                    ):
                        continue
                    raise
                if state.get("review_cycle_dispatch_id") != identity["dispatch_id"]:
                    continue
                if linked:
                    return None
                linked = True
                binding = state.get("lane_cycle_binding") or {}
                if (
                    any(binding.get(k) != snapshot.get(k) for k in ("task_ref", "lane_id"))
                    or binding.get("branch") != snapshot["subject_branch"]
                    or binding.get("source_base_sha") != snapshot["base_sha"]
                    or not _same_worktree(binding.get("worktree_path"), record["worktree_path"])
                ):
                    return None
                with _get_db_connection() as conn:
                    row = conn.execute("SELECT * FROM worktree_lanes WHERE id=?", (binding.get("row_id"),)).fetchone()
                if row is not None and all(
                    dict(row).get(k) == binding.get(k)
                    for k in ("task_ref", "lane_id", "branch", "worktree_path", "cycle_epoch")
                ):
                    authenticated = True
    except (EvidenceHold, OSError, ValueError, TypeError, KeyError):
        return None
    # Do not accept the first valid join before checking for duplicate links.
    return roots if authenticated else None


def source_task_subject_holds(repo: Path, orchestrator_root: Path, snapshot: dict) -> bool:
    return source_task_subject_scope(repo, orchestrator_root, snapshot) is not None


def authenticated_superseded_native_history(repo: Path, state_dir: Path, pass_id: str, raw: bytes) -> list[dict]:
    """Read charged implementation history sealed by a current refusal.

    The current producer seals the old token/config sequence, not an old
    terminal result. Independently join each request to exactly one protected
    native reservation/source and the still-charged settled ledger row. No
    execution conclusion, source-scope release or current permission follows.
    Canon v0.27.1 DATA-14 No dual writes (Designing Data-Intensive Applications, ch. 11).
    """
    _, records = _authenticated_superseded_history(repo, state_dir, pass_id, raw)
    return records


def _validate_settlement_sequences(data: dict) -> None:
    """Verify the ledger-wide settlement clock used by the charged join."""
    sequence = data.get("sequence")
    if type(sequence) is not int or sequence < 0:
        raise ValueError("native_settlement_order_invalid")
    seen = set()
    for row in data["rows"].values():
        if "settled_sequence" not in row:
            continue
        settled = row["settled_sequence"]
        if type(settled) is not int or not 1 <= settled <= sequence or settled in seen:
            raise ValueError("native_settlement_order_invalid")
        seen.add(settled)


def _authenticated_superseded_history(
    repo: Path, state_dir: Path, pass_id: str, raw: bytes, *, _ledger: dict | None = None
) -> tuple[bool, list[dict]]:
    """Return committed recovery status and any authenticated charged predecessors.

    ``_ledger`` is the decoded native ledger a caller already holds under the
    ledger's transaction lock (``ReviewCycleLedger.reserve``). It is used
    verbatim instead of re-reading the ledger file, so the charge is computed
    on exactly the state the caller is about to commit against ([CON-05]).
    """
    import hashlib

    from .invocation_disposition import _json, regular_bytes
    from .nonexecution_history import (
        _authenticated_invocation_scope,
        _decode_history_ledger,
        _encoded,
        _history_ledger_bytes,
    )
    from .offload_pass_recovery import EvidenceHold, regular_file_bytes
    from .review_cycle_dispatch import _matches_issuer_binding, _model_or_unknown_evidence, authority, trusted_policy
    from .review_cycle_ledger import ReviewCycleLedger, _Hold, effective_outcome_class, subject_accounting

    unavailable = "review_ratchet_superseded_native_history_unavailable"
    ambiguous = "review_ratchet_superseded_native_history_ambiguous"
    try:
        state = _json(raw)
        prior = state.get("superseded_invocations", [])
        if prior == []:
            return False, []
        scope = _authenticated_invocation_scope(repo, state_dir, pass_id, state, raw)
        # Issue #63 (SECD-05): the operator-attested legacy abandonment keeps the
        # terminal pass as executed history and charges every predecessor. Each
        # one is carried below under its own invocation token: a known request
        # keeps the exact native join, and a request-less one is reconciled with
        # any remaining native charge before the conservative charge applies.
        legacy = scope == "legacy_abandonment"
        if scope in {"recovery", "abandonment"}:
            return True, []
        if scope is None:
            raise ValueError("current_invocation_unproven")
        if not prior or (not legacy and (state_dir / f"review-receipt-{pass_id}.json").exists()):
            raise ValueError("superseded_history_unproven")
        # R2-03: an omitted binding is the same legacy shape as an explicit None.
        binding = state.get("lane_cycle_binding")
        if legacy and binding is None:
            # Records written before lane_cycle_binding keep their outer identity.
            binding = dict(branch=state["branch"], worktree_path=state["worktree_path"])
        managed = dict(
            task_ref=state["task_ref"],
            lane_id=state["lane_id"],
            pass_id=pass_id,
            worktree_path=binding["worktree_path"],
        )
        own_dispatches = _current_invocation_dispatch_ids(state) if legacy else set()
        ledger_kind = _pass_ledger_kind(state)
        policy = trusted_policy()
        ledger_path = authority(repo) / "review_cycle_ledger.json"
        ledger_raw = data = None
        if _ledger is not None:
            data = _ledger
            _validate_settlement_sequences(data)
        elif not legacy or any(item["completion_config"] is not None for item in prior) or os.path.lexists(ledger_path):
            ledger_raw = _history_ledger_bytes(ledger_path)
            data = _decode_history_ledger(ReviewCycleLedger(ledger_path, policy), ledger_raw)
            _validate_settlement_sequences(data)
        candidates = []
        directory = authority(repo) / "review_cycle_dispatch"
        for path in sorted(directory.glob("*.json")):
            # Native prepare uses its existing producer-owned custody contract,
            # not the separate owner-only nonexecution receipt namespace.
            try:
                content = regular_file_bytes(path, root=directory)
            except FileNotFoundError:
                continue  # each sealed predecessor still needs an exact native join below
            receipt = _json(content)
            if receipt.get("managed_identity") != managed:
                continue
            if regular_bytes(path) != content:
                raise ValueError("native_history_changed")
            if legacy and receipt["identity"]["dispatch_id"] in own_dispatches:
                continue  # the terminal invocation's own charge stays in executed history
            candidates.append((path, receipt, content))
        if candidates and data is None:
            raise ValueError("native_ledger_missing")
        used, records, previous_sequence = set(), [], 0
        for invocation in prior:
            request = invocation["completion_config"]
            if legacy and request is None:
                continue  # reconciled against any remaining native charge below
            head = request.get("start_head_ref")
            if (
                request.get("dry_run") is not False
                or _model_or_unknown_evidence(request) is not None
                or not isinstance(head, str)
                or not re.fullmatch("[0-9a-f]{40}", head)
            ):
                raise ValueError("superseded_request_unproven")
            matches = [(p, r, b) for p, r, b in candidates if r.get("managed_source", {}).get("head_sha") == head]
            expected_dispatch = request.get("dispatch_id")
            if expected_dispatch is not None and matches:
                matches = [(p, r, b) for p, r, b in matches if r["identity"]["dispatch_id"] == expected_dispatch]
                if not matches:
                    raise ValueError("native_dispatch_id_mismatch")
            if len(matches) > 1:
                raise RatchetRefused(ambiguous)
            if not matches:
                raise ValueError("native_source_missing")
            path, protected, content = matches[0]
            identity, decision = protected["identity"], protected["decision"]
            dispatch_id = identity["dispatch_id"]
            row = data["rows"][dispatch_id]
            settled, issued = row.get("settled_sequence"), row.get("issued_sequence")
            # Pending reservations advance issuance without advancing settlement.
            if type(settled) is not int or type(issued) is not int:
                raise ValueError("native_settlement_order_invalid")
            reserved = decision["row"]
            # A prepared producer is evidence of reserved source, not evidence
            # that execution did or did not occur. Other native producer shapes
            # retain their existing recovery protocol rather than being skipped.
            if (
                set(protected) - {"source_issuer"}
                != {"identity", "decision", "token", "state", "settlement_owner", "managed_identity", "managed_source"}
                or (
                    "source_issuer" in protected
                    and not _matches_issuer_binding(protected["source_issuer"], managed["task_ref"], managed["lane_id"])
                )
                or protected["state"] != "prepared"
                or protected["settlement_owner"] != "engine"
                or not isinstance(protected["token"], str)
                or not re.fullmatch("[0-9a-f]{48}", protected["token"])
                or path.name != hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json"
                or identity != dict(dispatch_id=dispatch_id, subject_branch=binding["branch"], kind=ledger_kind)
                or protected["managed_source"]
                != dict(
                    branch=binding["branch"],
                    head_sha=head,
                    head_tree=_git(repo, "--no-replace-objects", "rev-parse", head + "^{tree}"),
                )
                or decision["status"] != "reserved"
                or reserved["decision"] != "reserved"
                or reserved["outcome_class"] != "pending"
                or reserved["completion"] is not None
                or reserved["dispatch_id"] != dispatch_id
                or reserved["kind"] != ledger_kind
                or reserved["subject_branch"] != binding["branch"]
                or _encoded(row)
                != _encoded(
                    {
                        **reserved,
                        "completion": row.get("completion"),
                        "outcome_class": "verdict",
                        "settled_sequence": settled,
                        "settlement_status": "settled",
                    }
                )
                or not isinstance(row["completion"], dict)
                or row["completion"].get("outcome") != "error"
                or effective_outcome_class(data, row) != "verdict"
                or issued <= previous_sequence
                or dispatch_id in used
            ):
                raise ValueError("native_reservation_source_mismatch")
            route = reserved.get("required_route")
            if route is not None and route != dict(
                backend=request.get("backend"), model=request.get("model"), effort=request.get("reasoning_effort")
            ):
                raise ValueError("native_route_mismatch")
            if _commit(repo, head) != head:
                raise ValueError("native_source_missing")
            _git(repo, "--no-replace-objects", "merge-base", "--is-ancestor", binding["source_base_sha"], head)
            account = subject_accounting(data, binding["branch"], policy)
            if data["subjects"][binding["branch"]]["fixes"] != account["fixes"] or account["fixes"] < 1:
                raise ValueError("native_accounting_mismatch")
            previous_sequence = issued
            used.add(dispatch_id)
            records.append(
                dict(
                    dispatch_id=dispatch_id,
                    invocation_token=invocation["invocation_token"],
                    completion_config=request,
                    source_head=head,
                    source_tree=protected["managed_source"]["head_tree"],
                    charged=True,
                    execution="UNKNOWN",
                    reservation=row,
                    producer=dict(path=str(path), sha256=hashlib.sha256(content).hexdigest()),
                )
            )
        if legacy:
            records = _legacy_predecessor_charges(
                repo, pass_id, prior, records, [c for c in candidates if c[1]["identity"]["dispatch_id"] not in used],
                data, binding["branch"], ambiguous, kind=ledger_kind,
            )
        elif len(used) != len(candidates):
            raise RatchetRefused(ambiguous)
        if (
            regular_bytes(state_dir / f"offload-pass-{pass_id}.json") != raw
            or (
                _ledger is None
                and (
                    os.path.lexists(ledger_path)
                    if ledger_raw is None
                    else _history_ledger_bytes(ledger_path) != ledger_raw
                )
            )
            or any(
                regular_file_bytes(path, root=directory) != content or regular_bytes(path) != content
                for path, _, content in candidates
            )
        ):
            raise ValueError("native_history_changed")
        return False, records
    except RatchetRefused:
        raise
    except (
        EvidenceHold,
        _Hold,
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
        subprocess.SubprocessError,
    ) as exc:
        if isinstance(exc, ValueError) and str(exc).startswith("trusted_canon_"):
            raise _nonexecution_proof_refusal(pass_id, exc) from exc
        raise RatchetRefused(unavailable, str(exc)) from exc


_LEGACY_SCOPE = "legacy_abandonment"


def _pass_ledger_kind(state: dict) -> str:
    """The native ledger kind the pass producer reserves for this pass (R2-04).

    ``run_offload_pass`` reserves ``kind="gate"`` for a ``review`` lane and
    ``kind="implement"`` otherwise; ``lane_spec.lane_kind`` keeps the lane's
    own vocabulary. Every predecessor join and aggregation uses this one
    canonical mapping. Anything else is unproven and refuses (ARCH-13).
    """
    spec = state.get("lane_spec")
    if spec is None:
        spec = {}
    if not isinstance(spec, dict):
        raise ValueError("lane_kind")
    lane_kind = spec.get("lane_kind")
    if lane_kind in (None, "implement"):
        return "implement"
    if lane_kind == "review":
        return "gate"
    raise ValueError("lane_kind")


def _legacy_charged(records: list[dict]) -> bool:
    return any(record.get("scope") == _LEGACY_SCOPE for record in records)


def _current_invocation_dispatch_ids(state: dict) -> set[str]:
    """Native dispatch ids the current (terminal) invocation itself reserved."""
    result = state.get("result") if isinstance(state.get("result"), dict) else {}
    final = result.get("review_cycle") if isinstance(result.get("review_cycle"), dict) else {}
    values = [state.get("review_cycle_dispatch_id")]
    for decision in (state.get("review_cycle"), final.get("reservation")):
        if isinstance(decision, dict) and isinstance(decision.get("row"), dict):
            values.append(decision["row"].get("dispatch_id"))
    return {value for value in values if isinstance(value, str) and value}


def _legacy_predecessor_charges(
    repo: Path,
    pass_id: str,
    prior: list[dict],
    joined: list[dict],
    leftover: list[tuple],
    data: dict | None,
    subject_branch: str,
    ambiguous: str,
    *,
    kind: str = "implement",
) -> list[dict]:
    """Every authenticated legacy predecessor, in lineage order, under its own token.

    ``joined`` already holds the exact native join for each known request. A
    remaining native reservation of this pass can only belong to a request-less
    predecessor; while the ledger still charges it, that predecessor is not
    charged a second time (``native_charge``). Every other request-less
    predecessor carries the conservative charge from the committed receipt.
    The mapping among request-less predecessors is ordinal; the total is exact.
    """
    from .nonexecution_history import _paths, _private_bytes, _sha
    from .pass_outcome_class import PassOutcomeClass
    from .review_cycle_ledger import effective_outcome_class

    custody_path = _paths(repo, pass_id)[1]
    custody_raw = _private_bytes(custody_path)
    custody = json.loads(custody_raw)
    requestless = [item["invocation_token"] for item in prior if item["completion_config"] is None]
    if custody["charge"]["charged_invocations"] != requestless:
        raise ValueError("legacy_charge_mismatch")
    if len(leftover) > len(requestless):
        raise RatchetRefused(ambiguous)
    natives = []
    for path, protected, content in leftover:
        dispatch_id = protected["identity"]["dispatch_id"]
        row = data["rows"][dispatch_id]
        if (
            path.name != hashlib.sha256(dispatch_id.encode()).hexdigest() + ".json"
            or protected["identity"] != dict(dispatch_id=dispatch_id, subject_branch=subject_branch, kind=kind)
            or protected.get("settlement_owner") != "engine"
            or row["dispatch_id"] != dispatch_id
            or row["subject_branch"] != subject_branch
            or row["kind"] != kind
            or type(row.get("issued_sequence")) is not int
        ):
            raise ValueError("native_reservation_source_mismatch")
        charged = row["decision"] == "reserved" and effective_outcome_class(data, row) != PassOutcomeClass.INFRA_STOP.value
        natives.append((row["issued_sequence"], dispatch_id, charged, row, path, content))
    natives.sort(key=lambda item: item[0])
    provenance = dict(path=str(custody_path), sha256=_sha(custody_raw), schema=custody["schema"])
    by_token = {record["invocation_token"]: record for record in joined}
    attributed = dict(zip(requestless, natives, strict=False))
    records = []
    for item in prior:
        token = item["invocation_token"]
        if item["completion_config"] is not None:
            records.append({**by_token[token], "native_charge": True, "charge_source": "native_reservation",
                            "scope": _LEGACY_SCOPE, "custody": provenance})
            continue
        native = attributed.get(token)
        native_charge = native is not None and native[2]
        records.append(
            dict(
                dispatch_id=native[1] if native is not None else None,
                invocation_token=token,
                completion_config=None,
                charged=True,
                execution="UNKNOWN",
                native_charge=native_charge,
                charge_source="native_reservation" if native_charge else "legacy_conservative",
                attribution="ordinal" if native is not None else None,
                reservation=native[3] if native is not None else None,
                producer=(
                    dict(path=str(native[4]), sha256=hashlib.sha256(native[5]).hexdigest())
                    if native is not None
                    else None
                ),
                scope=_LEGACY_SCOPE,
                custody=provenance,
            )
        )
    return records


def authenticated_legacy_predecessor_charges(
    repo: Path, state_dir: Path, subject_branch: str, *, ledger: dict | None = None
) -> tuple[dict[str, int], list[dict]]:
    """Request-less authenticated legacy predecessor charges of ``subject_branch``.

    Issue #63 (SECD-05): a committed legacy abandonment charges each
    request-less predecessor as an executed round. The native ledger has no
    row for it, so exactly the predecessors that no native reservation still
    charges are returned as ``extra[kind]`` plus one invocation entry each.

    ``ledger`` is the decoded native ledger the caller already holds (e.g.
    ``ReviewCycleLedger.reserve`` under its transaction lock). It is used
    verbatim, never re-read, so the charge and the reservation see one state
    (no TOCTOU). ``ledger is None`` reads and re-verifies the ledger file per
    pass as before. Unproven or damaged history raises ``RatchetRefused``.
    """
    from .invocation_disposition import regular_bytes
    from .nonexecution_history import _legacy_superseded_candidate
    from .review_cycle_ledger import KINDS

    if ledger is not None and (not isinstance(ledger, dict) or not isinstance(ledger.get("rows"), dict)):
        raise RatchetRefused("review_ratchet_superseded_native_history_unavailable", "ledger")
    extra = dict.fromkeys(sorted(KINDS), 0)
    invocations: list[dict] = []
    for path in passes_to_read(Path(state_dir), subject_branch=subject_branch):
        pass_id = path.name.removeprefix("offload-pass-").removesuffix(".json")
        try:
            raw = regular_bytes(path)
            state = _pass_for_subject(raw, subject_branch)
        except (OSError, ValueError) as exc:
            if _provably_foreign_oversized_pass(path, exc, subject_branch):
                continue
            raise RatchetRefused("review_ratchet_superseded_native_history_unavailable", str(exc)) from exc
        if not isinstance(state, dict) or _historical_pass_branch(state) != subject_branch:
            continue
        if not _legacy_superseded_candidate(state):
            continue
        _, records = _authenticated_superseded_history(repo, state_dir, pass_id, raw, _ledger=ledger)
        try:
            kind = _pass_ledger_kind(state)
        except ValueError as exc:
            raise RatchetRefused("review_ratchet_superseded_native_history_unavailable", "lane_kind") from exc
        if kind not in KINDS:
            raise RatchetRefused("review_ratchet_superseded_native_history_unavailable", "lane_kind")
        for record in records:
            if record.get("scope") == _LEGACY_SCOPE and not record.get("native_charge"):
                extra[kind] += 1
                invocations.append(dict(pass_id=pass_id, invocation_token=record["invocation_token"], kind=kind))
    return extra, invocations


def _provably_foreign_oversized_pass(path: Path, exc: Exception, subject_branch: str) -> bool:
    """R2-02 (DATA-03): skip an oversized pass only on a provably foreign branch.

    The bounded identity reader never loads the record in full. A record whose
    retained branch is missing, contradictory, unreadable or this subject's own
    is not provably foreign and still fails closed.
    """
    from .invocation_disposition import DispositionHold, legacy_pass_identity

    if not (isinstance(exc, DispositionHold) and str(exc) == "record_too_large"):
        return False
    try:
        branch = _historical_pass_branch(legacy_pass_identity(path, include_bindings=True))
    except (OSError, ValueError, RatchetRefused):
        return False
    return branch is not None and branch != subject_branch


def effective_subject_accounting(repo: Path, state_dir: Path, subject_branch: str) -> dict:
    """Native subject accounting plus authenticated legacy predecessor charges.

    Charges only ever increase the native view (see
    :func:`authenticated_legacy_predecessor_charges`); unproven or damaged
    history holds (RatchetRefused), never reads as zero.
    """
    from .review_cycle_dispatch import trusted_policy
    from .review_cycle_ledger import _Hold, _required_route, subject_accounting

    policy = trusted_policy()
    try:
        ledger = _read_native_history_ledger(repo)
    except FileNotFoundError:
        ledger = {"rows": {}, "subjects": {}}
    except (_Hold, OSError, ValueError, KeyError, TypeError) as exc:
        raise RatchetRefused("review_ratchet_superseded_native_history_unavailable", str(exc)) from exc
    account = subject_accounting(ledger, subject_branch, policy)
    extra, invocations = authenticated_legacy_predecessor_charges(repo, state_dir, subject_branch)
    charged = {kind: account["charged_rows"][kind] + extra[kind] for kind in account["charged_rows"]}
    number = charged["implement"] + 1
    threshold = policy.threshold("implement")
    terminal = bool(account.get("terminal"))
    return {
        **account,
        "charged_rows": charged,
        "native_charged_rows": account["charged_rows"],
        "superseded_conservative_rounds": extra,
        "superseded_conservative_invocations": invocations,
        "next_implement_round": number,
        "remaining_implement_rounds": max(0, threshold - charged["implement"]),
        "next_implement_needs_operator_approval": terminal or number > threshold,
        "next_implement_route": _required_route(policy, "implement", number),
        "next_implement_needs_canon_correction": number >= threshold or bool(account.get("repeated")),
    }


def _nonexecution_proof_refusal(pass_id: str, exc: Exception) -> RatchetRefused:
    detail = f"pass_id={pass_id!r}, {type(exc).__name__}: {exc}"
    if isinstance(exc, ValueError) and str(exc).startswith("trusted_canon_"):
        return RatchetRefused(str(exc), detail)
    return RatchetRefused(f"review_ratchet_nonexecution_proof_unavailable: {detail}", detail)


def _pass_nonexecution_proven(
    repo: Path, state_dir: Path, pass_id: str, raw: bytes, *, _scan_cache: list | None = None
) -> bool:
    from .nonexecution_history import authenticated_nonexecution, scan_authority

    try:
        recovered, charged = _authenticated_superseded_history(repo, state_dir, pass_id, raw)
        if recovered or (charged and not _legacy_charged(charged)):
            return True  # charged native rows remain in their accounting authority
        # A legacy abandonment keeps the terminal pass as executed history; its
        # predecessors are charged through effective_subject_accounting.
        scan_auth = None
        if _scan_cache is not None:
            if not _scan_cache:
                _scan_cache.append(scan_authority(repo))
            scan_auth = _scan_cache[0]
        return authenticated_nonexecution(repo, state_dir, pass_id, raw, _scan_authority=scan_auth)
    except RatchetRefused:
        raise
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        raise _nonexecution_proof_refusal(pass_id, exc) from exc


# Exact-byte, per-reservation exclusions only. Both scans re-open and
# authenticate every candidate returned by the branch index. Retain neither
# pass payloads nor positive accounting decisions across those snapshots.
_foreign_passes: ContextVar[tuple[str, set[bytes]] | None] = ContextVar("foreign_passes", default=None)
_FOREIGN_PASS_LIMIT = 16384


@contextmanager
def reservation_history(subject: str):
    token = _foreign_passes.set((subject, set()))
    try:
        yield
    finally:
        _foreign_passes.reset(token)


def _pass_for_subject(raw: bytes, subject: str) -> dict | None:
    from .invocation_disposition import _json

    scope = _foreign_passes.get()
    excluded = scope[1] if scope is not None and scope[0] == subject else None
    digest = hashlib.sha256(raw).digest() if excluded is not None else None
    if excluded is not None and digest in excluded:
        return None
    state = _json(raw)
    branch = _historical_pass_branch(state)
    if branch is None or branch == subject:
        return state
    # Busy publications need a lane identity check even when the recorded
    # branch differs. Never cache them as unrelated on branch alone.
    from .offload_pass import _PUBLICATION_BUSY_REASON

    result = state.get("result")
    if isinstance(result, dict) and result.get("error") == _PUBLICATION_BUSY_REASON:
        return state
    if excluded is not None and digest is not None and len(excluded) < _FOREIGN_PASS_LIMIT:
        excluded.add(digest)
    return None


def _historical_pass_branch(state: dict) -> str | None:
    """Scope a scan from retained identity, without granting history authority.

    Constructors may retain the branch only in lane_cycle_binding. Neither a
    missing identity nor a contradictory outer/bound branch proves that a
    record is foreign. Applicable records still require their original proof.
    """
    branch = state.get("branch")
    binding = state.get("lane_cycle_binding")
    if binding is not None and not isinstance(binding, dict):
        raise RatchetRefused("review_ratchet_pass_subject_unavailable")
    bound = (binding or {}).get("branch")
    if any(value is not None and (not isinstance(value, str) or not value) for value in (branch, bound)) or (
        branch is not None and bound is not None and branch != bound
    ):
        raise RatchetRefused("review_ratchet_pass_subject_unavailable")
    return branch if branch is not None else bound


def _verify_busy_spool(spool: Path, directory: int, receipt: dict) -> None:
    from .adapters.remote_exec import _source_provenance_from_json
    from .invocation_disposition import _json, _regular
    from .nonexecution_history import _host_record_bytes
    from .review_cycle_dispatch import enforce_route, executed_route

    reason = "busy_pass_stream_unproven"
    stream = spool / "agent-stream.jsonl"
    # The stream may be large. Its contents are worker output. Identity comes
    # from the shell's spec and its dispatch nonce/ref in the source receipt.
    with _regular(stream):
        artifacts = receipt.get("producer_artifacts", {})
        if not isinstance(artifacts, dict):
            raise ValueError(reason)
        for key, name in (("stream", stream.name), ("provenance", "source-provenance.json"),
                          ("result", "result.json"), ("patch", "turn.patch")):
            if key in artifacts and artifacts[key] != str(spool / name):
                raise ValueError(reason)
        spec = _json(_host_record_bytes(directory, "spec.json", reason))
        argv = spec["argv"]
        if (spec["branch"] != receipt["source_branch"] or spec["head_sha"] != receipt["source_head"]
                or not isinstance(argv, list) or not all(isinstance(arg, str) and "\0" not in arg for arg in argv)
                or _host_record_bytes(directory, "spec.argv", reason) != b"".join(arg.encode() + b"\0" for arg in argv)
                or executed_route(spec) != receipt["executed_route"]):
            raise ValueError(reason)
        enforce_route(spec, receipt["decision"]["row"])

        retained = _json(_host_record_bytes(directory, "source-provenance.json", reason))
        proof, failure = _source_provenance_from_json(
            spool / "source-provenance.json", branch=receipt["source_branch"],
            head_sha=receipt["source_head"], head_tree=receipt["source_tree"],
        )
        if (failure or proof != retained or type(retained["schema_version"]) is not int
                or retained.get("model_process_started") is not True
                or not re.fullmatch(r"[0-9]+-[0-9a-f]{16}", retained["dispatch_nonce"])
                or receipt["native_dispatch"] != {key: retained[key] for key in ("dispatch_nonce", "dispatch_ref")}):
            raise ValueError(reason)


def _authenticate_busy_streams(state_dir: Path, claims: dict) -> None:
    """Join claimed stream locators to unique adapter spools under the host state root."""
    from .invocation_disposition import _directory, _identity, _json, _private
    from .nonexecution_history import _host_record_bytes

    matched = set()
    reason = "busy_pass_stream_unproven"
    with _directory(state_dir) as root, os.scandir(root) as entries:
        before = os.fstat(root)
        for entry in entries:
            if not entry.name.startswith("remote-exec-") or not entry.is_dir(follow_symlinks=False):
                continue
            spool = state_dir / entry.name
            # Reuse the pinned parent across all spools instead of resolving
            # every ancestor again for each unrelated pass.
            directory = os.open(entry.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=root)
            try:
                try:
                    marker = _json(_host_record_bytes(directory, "pass-identity.json", reason))
                except FileNotFoundError:
                    continue  # Older spools carry no managed pass identity.
                pass_id = marker["pass_id"]
                if pass_id not in claims:
                    continue
                locator, receipt = claims[pass_id]
                managed = receipt["managed_identity"]
                stream = spool / "agent-stream.jsonl"
                if (pass_id in matched or locator != str(stream)
                        or type(marker["schema_version"]) is not int or marker["schema_version"] != 1
                        or any(marker[key] != managed[key] for key in ("pass_id", "task_ref", "lane_id"))):
                    raise ValueError(reason)
                _private(spool, directory=True)
                _verify_busy_spool(spool, directory, receipt)
                matched.add(pass_id)
            finally:
                os.close(directory)
        if matched != claims.keys() or _identity(before) != _identity(os.fstat(root)):
            raise ValueError(reason)


def _authenticate_busy_passes(
    repo: Path, state_dir: Path, passes: dict[str, tuple[Path, bytes]], branch: str, lane: dict
) -> None:
    """Scan protected receipts and the settlement clock once for this history read."""
    from .invocation_disposition import _json, regular_bytes
    from .nonexecution_history import _host_json_records, _subject_ref
    from .review_cycle_dispatch import authority
    from .review_cycle_holds import receipt_name
    from .review_cycle_ledger import KINDS, _Hold

    unavailable = "review_ratchet_legacy_source_proof_unavailable"
    try:
        ledger = _read_native_history_ledger(repo)
        _validate_settlement_sequences(ledger)
        matched = set()
        streams = {}
        for name, receipt in _host_json_records(authority(repo) / "review_cycle_dispatch", unavailable):
            identity = receipt["identity"]
            dispatch_id = identity["dispatch_id"]
            if (not isinstance(dispatch_id, str) or not dispatch_id.strip() or name != receipt_name(dispatch_id)
                    or _subject_ref(identity["subject_branch"]) is None or identity["kind"] not in KINDS):
                raise ValueError("busy_pass_receipt_identity_unproven")
            if "managed_identity" in receipt:
                managed_id = receipt["managed_identity"]["pass_id"]
                if not isinstance(managed_id, str) or not managed_id.strip():
                    raise ValueError("busy_pass_managed_identity_unproven")
                if managed_id in passes and managed_id != dispatch_id:
                    raise ValueError("busy_pass_receipt_ambiguous")
            if dispatch_id in passes:
                path, digest = passes[dispatch_id]
                raw = regular_bytes(path)
                if hashlib.sha256(raw).digest() != digest:
                    raise ValueError("busy_pass_state_changed")
                state = _json(raw)
                _authenticate_synchronous_busy_history(repo, state, path, dispatch_id, branch, lane, receipt, ledger["rows"])
                if state.get("agent_stream_path") is not None:
                    streams[dispatch_id] = (state["agent_stream_path"], receipt)
                matched.add(dispatch_id)
        if matched != passes.keys():
            raise ValueError("busy_pass_receipt_missing")
        if streams:
            _authenticate_busy_streams(state_dir, streams)
    except RatchetRefused:
        raise
    except (_Hold, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        raise RatchetRefused(unavailable, str(exc)) from exc


def _authenticate_synchronous_busy_history(
    repo: Path, state: dict, path: Path, pass_id: str, branch: str, lane: dict, protected: dict, rows: dict
) -> None:
    """Join an implementation publication failure to its original native reservation."""
    from .invocation_disposition import _pass_path
    from .review_cycle_holds import _settled_child_reservation, receipt_name
    from .review_cycle_ledger import _encoded

    unavailable = "review_ratchet_legacy_source_proof_unavailable"
    try:
        result = state["result"]
        request = state["completion_config"]
        binding = state["lane_cycle_binding"]
        copies = (state, result, request)
        managed = dict(
            task_ref=lane["task_ref"], lane_id=lane["lane_id"], worktree_path=lane["worktree_path"], pass_id=pass_id
        )
        issuer = dict(row_id=lane["id"], task_ref=managed["task_ref"], lane_id=managed["lane_id"])
        request_id = f"offload-pass:{managed['task_ref']}:{managed['lane_id']}:{pass_id}"
        engine_id, head = state.get("dispatch_id"), request["start_head_ref"]
        token = state.get("invocation_token")
        lane_spec = state.get("lane_spec")
        if (
            state["status"] != "done"
            or result["outcome"] != "error"
            or any(record.get("dry_run", False) is not False for record in copies)
            or any(record.get(key) is not None for record in copies for key in ("job_id", "attempt"))
            or any(record.get("agent_stream_path") is not None for record in (result, request))
            or (state.get("agent_stream_path") is not None and token is None)
            or any(record["remote_exec_selection"].get("mode") != "attached" for record in copies
                   if record.get("remote_exec_selection") is not None)
            or any(state.get(key) is not None for key in ("detached_checkpoint", "detached_collection", "custody_hold"))
            or state.get("superseded_invocations", []) != []
            or any(key in state for key in ("queue_intent", "queue_claim", "queue_intent_committed"))
            or (token is not None and (not isinstance(token, str) or not re.fullmatch("[0-9a-f]{32}", token)))
            or (lane_spec is not None and lane_spec.get("lane_kind", "implement") != "implement")
            or path != _pass_path(path.parent, pass_id)
            or (engine_id is not None and (
                not isinstance(engine_id, str) or not engine_id.strip() or engine_id in (pass_id, request_id)
            ))
            or request["dispatch_id"] != request_id
            or any(state.get(key) != issuer[key] for key in ("task_ref", "lane_id"))
            or type(binding["v"]) is not int or binding["v"] != 1
            or type(binding["row_id"]) is not int or binding["row_id"] < 1
            or any(binding.get(key) != value for key, value in issuer.items())
            or binding["branch"] != branch or binding["worktree_path"] != managed["worktree_path"]
            or not isinstance(managed["worktree_path"], str) or not Path(managed["worktree_path"]).is_absolute()
            or result["pass_id"] != pass_id or request["pass_id"] != pass_id
            or any(record.get(key, value) != value for record in copies for key, value in
                   {**managed, "branch": branch, "invocation_token": token, "start_head_ref": head}.items())
            or result.get("dispatch_id", engine_id) != engine_id
            or not isinstance(head, str) or not re.fullmatch("[0-9a-f]{40}", head)
        ):
            raise ValueError("busy_pass_identity_mismatch")

        subject = protected["identity"]["subject_branch"]
        identity = dict(dispatch_id=pass_id, subject_branch=subject, kind="implement")
        tree = _git(repo, "--no-replace-objects", "rev-parse", head + "^{tree}")
        if _git(repo, "--no-replace-objects", "rev-parse", head + "^{commit}") != head:
            raise ValueError("busy_pass_source_not_commit")
        _git(repo, "--no-replace-objects", "merge-base", "--is-ancestor", head, f"refs/heads/{branch}")
        decision = protected["decision"]
        reserved = decision["row"]
        if (
            protected["identity"] != identity or protected["managed_identity"] != managed
            or protected["source_issuer"] != issuer or type(protected["source_issuer"]["row_id"]) is not int
            or protected["managed_source"] != dict(branch=branch, head_sha=head, head_tree=tree)
            or (protected["source_branch"], protected["source_head"], protected["source_tree"]) != (branch, head, tree)
            or protected["state"] != "transport_started" or protected["settlement_owner"] != "engine"
            or not isinstance(protected.get("token"), str) or not re.fullmatch("[0-9a-f]{48}", protected["token"])
            or any(protected.get(key) is not None for key in ("native_pre_model_refusal", "adapter_pre_dispatch_refusal"))
            or decision["status"] != "reserved" or reserved["decision"] != "reserved"
            or reserved["outcome_class"] != "pending" or reserved["completion"] is not None
            or any(key in reserved for key in ("settled_sequence", "settlement_status", "provider_refusal", "round_charged"))
            or any(reserved.get(key) != value for key, value in identity.items())
        ):
            raise ValueError("busy_pass_receipt_mismatch")

        if subject != branch or "source_task_subject" in protected:
            charged = protected["source_task_subject"]
            if charged["subject_branch"] != subject or charged["task_ref"] != issuer["task_ref"]:
                raise ValueError("busy_pass_charged_subject_mismatch")
        if subject != branch:
            # The charged account and the issuing lane are distinct. Use the
            # scope frozen at transfer, even after either branch advances.
            scope = protected["source_issuer_scope"]
            source = scope["binding"]
            record = _scope_record(repo, source)
            if ((scope["head"], scope["tree"]) != (head, tree) or source["subject_branch"] != branch
                    or any(source[key] != issuer[key] for key in ("task_ref", "lane_id"))
                    or record is None or not _same_worktree(record["worktree_path"], managed["worktree_path"])
                    or scope["owned_paths"] not in record["authorized_scopes"]):
                raise ValueError("busy_pass_retained_subject_mismatch")

        row = rows[pass_id]
        settled = protected.get("settlement")
        if (
            not _settled_child_reservation(receipt_name(pass_id), protected, rows)
            or not isinstance(row["completion"]["outcome"], str)
            or (settled is not None and (settled["status"] != "settled" or _encoded(settled["row"]) != _encoded(row)))
        ):
            raise ValueError("busy_pass_ledger_mismatch")

        # A newer fallback can retain the running state's reservation. Its
        # copy must agree in full and still goes through the protected join.
        expected = dict(review_cycle_dispatch_id=pass_id, review_cycle_subject_branch=subject, review_cycle=decision)
        if (any(state.get(key) is not None for key in expected)
            and any(_encoded(state.get(key)) != _encoded(value) for key, value in expected.items())) or any(
            record.get(key) is not None for record in (result, request) for key in expected
        ):
            raise ValueError("busy_pass_reservation_copy_mismatch")
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError) as exc:
        raise RatchetRefused(unavailable, str(path)) from exc


def _ledger_predates_reviewed_branch(
    repo: Path, branch: str, bound_attempts: list[tuple[object, object]]
) -> bool:
    """Only strict host UTC order can exclude pre-activation history."""
    from datetime import UTC, datetime
    from itertools import chain

    from workbay_handoff_mcp.import_export import registration_history
    from workbay_handoff_mcp.lanes_recording import _normalize_branch_lookup_name
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    from .review_cycle_ledger import _Hold

    subject = _normalize_branch_lookup_name(branch)
    if subject is None:
        return False
    utc_time = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)")
    try:
        with _get_db_connection() as conn:
            conn.execute("BEGIN")
            lanes = [
                row.get("created_at") for row in registration_history(conn)
                if _normalize_branch_lookup_name(row["branch"]) == subject
            ]
            reviews = [
                (reviewed_at, created_at)
                for name, reviewed_at, created_at in conn.execute(
                    "SELECT branch, reviewed_at, created_at FROM review_runs"
                )
                if _normalize_branch_lookup_name(name) == subject
            ]
        if not lanes or not reviews:
            return False
        stamp = _read_native_history_ledger(repo)["activated_at"]
        if not utc_time.fullmatch(stamp):
            return False
        activated = datetime.fromisoformat(stamp)
        # A pre-launch refusal can leave only the binding and start time.
        for started_at, job_id in bound_attempts:
            if job_id is not None or not isinstance(started_at, str) or not utc_time.fullmatch(started_at):
                return False
            if datetime.fromisoformat(started_at) <= activated:
                return False
        # SQLite stores UTC to whole seconds. Reject partial dates and
        # ties, including events in the activation second.
        for value in chain(lanes, chain.from_iterable(reviews)):
            if not re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", value):
                return False
            if datetime.fromisoformat(value).replace(tzinfo=UTC) <= activated:
                return False
    except (_Hold, OSError, ValueError, KeyError, TypeError, sqlite3.Error, subprocess.SubprocessError):
        return False
    return True


def verified_legacy_source_history(repo: Path, subject_branch: str) -> list[dict]:
    """Authenticate original synchronous and detached sources, never a count.

    The original dispatch_id is authority; a later detached representation is
    not another author. Known history without proof holds. Imported records
    retain the stored route, outcome and byte-level lineage (Canon v0.26.2:
    DATA-14 No dual writes, Designing Data-Intensive Applications, ch. 11;
    GRPH-14 Record provenance as a walkable lineage graph, Building Knowledge
    Graphs, ch. 8 + Mental Models, ch. 8; CARD-02, Principles 9/12).
    """
    import hashlib

    from workbay_handoff_mcp.shared_schema import _get_db_connection

    from .adapters.remote_exec import _source_provenance_from_json
    from .offload_pass import _PUBLICATION_BUSY_REASON, _detached_artifact_paths
    from .remote_job_ledger import RemoteJobLedger, RemoteJobLedgerError, read_state_bytes
    from .review_cycle_dispatch import enforce_route, registered_lane
    from .review_cycle_ledger import _Hold

    unavailable = "review_ratchet_legacy_source_proof_unavailable"
    mismatch = "review_ratchet_legacy_source_identity_mismatch"
    review_detail = (
        f"A review is recorded for branch {subject_branch}, but neither a ledger row nor a provable pass exists. "
        "The ledger does not prove that the lane is newer than activation. "
        "Operator reconciliation of the original pass is required."
    )
    registered = registered_lane(repo, subject_branch)
    if registered is None:
        from workbay_handoff_mcp import RuntimeConfig, configure_runtime

        config = RuntimeConfig.for_repo(repo)
        if config.db_path.exists():
            configure_runtime(config)
            with _get_db_connection() as conn:
                if conn.execute("SELECT 1 FROM review_runs WHERE branch = ? LIMIT 1", (subject_branch,)).fetchone():
                    raise RatchetRefused(unavailable, review_detail)
        return []
    config, lane = registered
    with _get_db_connection() as conn:
        reviewed = (
            conn.execute("SELECT 1 FROM review_runs WHERE branch = ? LIMIT 1", (subject_branch,)).fetchone() is not None
        )
    known = False
    if lane.get("lane_kind") != "implement":
        return []

    def read(path):
        content = read_state_bytes(path)
        value = json.loads(content)
        if not isinstance(value, dict):
            raise RatchetRefused(unavailable)
        return value, hashlib.sha256(content).hexdigest()

    def original_spool(state):
        # Relocate an intact host spool only through its recorded root-relative
        # locator. No basename search across arbitrary remote-exec directories.
        stream = Path(state["agent_stream_path"])
        relative = stream.relative_to(Path(state["orchestrator_root"]) / ".task-state")
        if len(relative.parts) != 2 or not relative.parts[0].startswith("remote-exec-") or ".." in relative.parts:
            raise RatchetRefused(unavailable)
        return config.state_dir / relative.parent

    def native_history(state):
        # A synchronous state whose reservation is a trusted-ledger row is
        # native history, not a mis-stamped legacy pass: the ledger is the
        # system of record and the state carries its copy (Canon v0.26.2
        # DATA-14). Read only, as review_history_type does: no mkdir, lock or
        # activation. A missing row, a contradicting copy or an unreadable
        # ledger holds (SECD-05).
        dispatch_id = state["review_cycle_dispatch_id"]
        try:
            row = _read_native_history_ledger(repo)["rows"][dispatch_id]
            reservation = state["review_cycle"]["row"]
            if (
                row["kind"] != "implement"
                or row["dispatch_id"] != dispatch_id
                or (reservation["dispatch_id"], reservation["subject_branch"]) != (dispatch_id, row["subject_branch"])
            ):
                raise ValueError("review_cycle_reservation_mismatch")
        except (_Hold, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            raise RatchetRefused(unavailable) from exc

    def authenticate(
        state, state_path, state_hash, *, pass_id, dispatch_id, agent, provenance_path, started_at, job_path=None
    ):
        completion = state.get("completion_config") or {}
        if (state.get("task_ref"), state.get("lane_id"), state.get("branch")) != (
            lane["task_ref"],
            lane["lane_id"],
            subject_branch,
        ):
            raise RatchetRefused(mismatch)
        head = completion.get("start_head_ref")
        tip = _commit(repo, f"refs/heads/{subject_branch}")
        if (
            not isinstance(head, str)
            or not re.fullmatch("[0-9a-f]{40}", head)
            or _commit(repo, head) != head
            or tip is None
            or not _subject_is_ancestor(repo, head, tip)
        ):
            raise RatchetRefused("review_ratchet_legacy_source_git_mismatch")
        tree = _git(repo, "rev-parse", head + "^{tree}")
        provenance_bytes = read_state_bytes(provenance_path)
        provenance, failure = _source_provenance_from_json(
            provenance_path, branch=subject_branch, head_sha=head, head_tree=tree
        )
        if failure or not provenance or provenance.get("model_process_started") is not True:
            raise RatchetRefused(unavailable)
        executed, spec_hash = read(agent)
        argv_path = agent.with_suffix(".argv")
        argv_bytes = read_state_bytes(argv_path)
        argv = executed.get("argv")
        if (
            not isinstance(argv, list)
            or not all(isinstance(arg, str) and "\0" not in arg for arg in argv)
            or argv_bytes != b"".join(arg.encode() + b"\0" for arg in argv)
        ):
            raise RatchetRefused("review_ratchet_legacy_source_route_unavailable")
        route = dict(model=state["model"], effort=state["reasoning_effort"])
        enforce_route(executed, {"required_route": route})
        if (executed.get("branch"), executed.get("head_sha"), executed.get("backend_id")) != (
            subject_branch,
            head,
            state["backend"],
        ):
            raise RatchetRefused(mismatch)
        for key, value in (
            ("backend", state["backend"]),
            ("model", route["model"]),
            ("reasoning_effort", route["effort"]),
        ):
            if key in completion and completion[key] != value:
                raise RatchetRefused(mismatch)
        # Requested routing describes intent, which can differ from execution.
        # State + argv + provenance authenticate the charged route; an effective
        # receipt, when present, must still agree with that execution.
        if "routing_requested" in executed:
            requested = executed["routing_requested"]
            if not isinstance(requested, dict) or any(
                requested.get(k) is not None and not isinstance(requested[k], str)
                for k in ("backend", "model", "effort")
            ):
                raise RatchetRefused(mismatch)
        if "routing_effective" in executed:
            effective = executed["routing_effective"]
            if not isinstance(effective, dict) or any(
                effective.get(k) != v
                for k, v in (("backend", state["backend"]), ("model", route["model"]), ("effort", route["effort"]))
            ):
                raise RatchetRefused(mismatch)
        lane_spec = state.get("lane_spec") or {}
        for key, expected in (("backend", state["backend"]), ("model", route["model"]), ("effort", route["effort"])):
            if key in lane_spec and lane_spec[key] != expected:
                raise RatchetRefused(mismatch)
        binding = state.get("lane_cycle_binding")
        if binding is not None:
            if any(binding.get(k) != state.get(k) for k in ("task_ref", "lane_id", "branch", "worktree_path")):
                raise RatchetRefused(mismatch)
            base = binding["source_base_sha"]
            if _commit(repo, base) != base or not _subject_is_ancestor(repo, base, head):
                raise RatchetRefused("review_ratchet_legacy_source_git_mismatch")
        result = state.get("result") or {}
        for key, expected in (
            ("dispatch_id", dispatch_id),
            ("pass_id", pass_id),
            ("task_ref", lane["task_ref"]),
            ("lane_id", lane["lane_id"]),
            ("branch", subject_branch),
            ("backend", state["backend"]),
            ("model", route["model"]),
            ("reasoning_effort", route["effort"]),
        ):
            if key in result and result[key] != expected:
                raise RatchetRefused(mismatch)
        checkpoint = state.get("tip_sha")
        if checkpoint and (
            _commit(repo, checkpoint) != checkpoint
            or not _subject_is_ancestor(repo, head, checkpoint)
            or not _subject_is_ancestor(repo, checkpoint, tip)
        ):
            raise RatchetRefused("review_ratchet_legacy_source_git_mismatch")
        if not all(isinstance(x, str) and x for x in (pass_id, dispatch_id, started_at)):
            raise RatchetRefused(mismatch)
        producer = dict(
            pass_state=str(state_path),
            pass_state_sha256=state_hash,
            provenance=str(provenance_path),
            provenance_sha256=hashlib.sha256(provenance_bytes).hexdigest(),
            dispatch_nonce=provenance["dispatch_nonce"],
            agent_spec=str(agent),
            agent_spec_sha256=spec_hash,
            agent_argv=str(argv_path),
            agent_argv_sha256=hashlib.sha256(argv_bytes).hexdigest(),
        )
        if job_path is not None:
            producer["job"] = str(job_path)
            producer["job_sha256"] = hashlib.sha256(read_state_bytes(job_path)).hexdigest()
        if state.get("agent_stream_path"):
            producer["original_agent_stream"] = state["agent_stream_path"]
        return dict(
            dispatch_id=dispatch_id,
            pass_id=pass_id,
            kind="implement",
            subject_branch=subject_branch,
            task_ref=lane["task_ref"],
            lane_id=lane["lane_id"],
            backend=state["backend"],
            required_route=route,
            charged=True,
            outcome=result.get("outcome", "remote_job_pending"),
            source_head=head,
            source_tree=tree,
            started_at=started_at,
            checkpoint_tip=checkpoint,
            producer=producer,
        )

    records = []
    detached_states = set()
    detached_pass_ids = set()
    try:
        ledger = RemoteJobLedger(config.state_dir / "remote-jobs")
        for path in sorted(ledger.ledger_dir.glob("j*.json")):
            job = ledger.read_job(path.stem)
            spec = job["spec"]
            if isinstance(spec.get("pass_id"), str):
                detached_pass_ids.add(spec["pass_id"])
            if spec.get("branch") != subject_branch or job.get("stage") == "intent":
                continue
            state_path = config.state_dir / f"offload-pass-{spec['pass_id']}.json"
            state, state_hash = read(state_path)
            if (state.get("lane_spec") or {}).get("lane_kind", "implement") != "implement":
                continue
            known = True
            if any(state.get(key) != spec.get(key) for key in ("task_ref", "lane_id", "branch", "backend")):
                raise RatchetRefused(mismatch)
            for key in ("job_id", "pass_id", "attempt"):
                if key in state and state[key] != spec[key]:
                    raise RatchetRefused(mismatch)
            completion = state.get("completion_config") or {}
            if "pass_id" in completion and completion["pass_id"] != spec["pass_id"]:
                raise RatchetRefused(mismatch)
            argv = spec["argv"]
            positions = [i + 1 for i, arg in enumerate(argv[:-1]) if arg == "--agent-spec"]
            if len(positions) != 1:
                raise RatchetRefused("review_ratchet_legacy_source_route_unavailable")
            agent = Path(argv[positions[0]])
            if not agent.is_absolute():
                agent = Path(state["worktree_path"]) / agent
            paths = _detached_artifact_paths(argv, Path(state["worktree_path"]))
            records.append(
                authenticate(
                    state,
                    state_path,
                    state_hash,
                    pass_id=spec["pass_id"],
                    dispatch_id=state.get("dispatch_id") or spec["job_id"],
                    agent=agent,
                    provenance_path=paths["provenance"],
                    started_at=state.get("started_at") or spec["created_at"],
                    job_path=path,
                )
            )
            detached_states.add(state_path)
        scan_cache: list = []
        busy_passes = {}
        bound_attempts = []
        for path in passes_to_read(Path(config.state_dir), subject_branch=subject_branch):
            from .invocation_disposition import regular_bytes

            try:
                raw = regular_bytes(path)
                state = _pass_for_subject(raw, subject_branch)
            except RatchetRefused:
                raise
            except (OSError, ValueError) as exc:
                _exclude_unreadable_foreign_pass(path, lane["task_ref"], exc, subject_branch=subject_branch)
                continue
            if state is None:
                continue
            record_branch = _historical_pass_branch(state)
            result = state.get("result")
            busy = isinstance(result, dict) and result.get("error") == _PUBLICATION_BUSY_REASON
            if record_branch is not None and record_branch != subject_branch:
                if busy and any(
                    (record.get("task_ref"), record.get("lane_id")) == (lane["task_ref"], lane["lane_id"])
                    for record in (state, state.get("lane_cycle_binding") or {})
                ):
                    raise RatchetRefused(mismatch)
                continue
            # Exact-record host recovery authority, never an untrusted label,
            # absent dispatch or inferred outcome. Invalid custody holds.
            recovered_pass_id = path.name.removeprefix("offload-pass-").removesuffix(".json")
            if _pass_nonexecution_proven(repo, config.state_dir, recovered_pass_id, raw, _scan_cache=scan_cache):
                continue
            if busy:
                if recovered_pass_id in detached_pass_ids:
                    raise RatchetRefused(unavailable)
                busy_passes[recovered_pass_id] = (path, hashlib.sha256(raw).digest())
                continue  # verify together against the same protected namespace and ledger
            if state.get("branch") != subject_branch:
                if record_branch == subject_branch:
                    bound_attempts.append((state.get("started_at"), state.get("job_id")))
                continue
            if (state.get("completion_config") or {}).get("dry_run") is True:
                raise RatchetRefused(mismatch)  # a label never erases execution or proves a preview
            kind = (state.get("lane_spec") or {}).get("lane_kind")
            if kind not in {None, "implement"}:
                continue
            if not state.get("job_id") and state.get("review_cycle_dispatch_id") is not None:
                native_history(state)  # the native ledger accounts for it; no record, not known
                continue
            known = True
            if state.get("job_id"):
                if path not in detached_states:
                    raise RatchetRefused(unavailable)  # an orphan is known history, not a fresh source1
                continue
            if kind is None:
                raise RatchetRefused(unavailable)
            completion = state.get("completion_config") or {}
            pass_id = completion["pass_id"]
            if (
                path.name != f"offload-pass-{pass_id}.json"
                or not state.get("lane_cycle_binding")
                or completion.get("dispatch_id") != f"offload-pass:{state['task_ref']}:{state['lane_id']}:{pass_id}"
            ):
                raise RatchetRefused(mismatch)
            spool = original_spool(state)
            records.append(
                authenticate(
                    state,
                    path,
                    hashlib.sha256(raw).hexdigest(),
                    pass_id=pass_id,
                    dispatch_id=state["dispatch_id"],
                    agent=spool / "spec.json",
                    provenance_path=spool / "source-provenance.json",
                    started_at=state["started_at"],
                )
            )
        if busy_passes:
            _authenticate_busy_passes(repo, config.state_dir, busy_passes, subject_branch, lane)
    except RatchetRefused:
        raise
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RemoteJobLedgerError) as exc:
        raise RatchetRefused(unavailable) from exc
    if not records and (
        known or (reviewed and not _ledger_predates_reviewed_branch(repo, subject_branch, bound_attempts))
    ):
        raise RatchetRefused(unavailable, review_detail if reviewed else None)
    return _deduplicate_legacy_sources(records)


def _deduplicate_legacy_sources(records: list[dict]) -> list[dict]:
    # All three identities must agree to collapse two representations. A reused
    # nonce, dispatch ID or pass ID with different source facts is a hold.
    unique = []
    for record in sorted(records, key=lambda row: (row["started_at"], row["dispatch_id"])):
        for prior in unique:
            if (
                record["dispatch_id"] == prior["dispatch_id"]
                or record["pass_id"] == prior["pass_id"]
                or record["producer"]["dispatch_nonce"] == prior["producer"]["dispatch_nonce"]
            ):
                facts = {k: v for k, v in record.items() if k != "producer"}
                if (
                    facts != {k: v for k, v in prior.items() if k != "producer"}
                    or record["producer"]["dispatch_nonce"] != prior["producer"]["dispatch_nonce"]
                    or any(
                        record["producer"][k] != prior["producer"][k]
                        for k in ("provenance_sha256", "agent_spec_sha256", "agent_argv_sha256")
                    )
                ):
                    raise RatchetRefused("review_ratchet_legacy_source_identity_mismatch")
                prior["producer"].setdefault("representations", []).append(record["producer"])
                break
        else:
            unique.append(record)
    return unique


def _exclude_unreadable_foreign_pass(
    path: Path,
    task_ref: str,
    exc: OSError | ValueError,
    *,
    subject_branch: str | None = None,
) -> None:
    """Only a complete bounded foreign identity may exclude an oversized pass."""
    import errno

    from .invocation_disposition import DispositionHold, legacy_pass_identity, legacy_pass_task_ref

    # An unreadable identity cannot be safely assigned to another task or
    # omitted before its charged history is authenticated.
    reason = "malformed"
    if isinstance(exc, OSError):
        reason = "symlink" if exc.errno == errno.ELOOP else "unreadable"
    elif isinstance(exc, DispositionHold) and str(exc) == "record_too_large":
        try:
            if subject_branch is None:
                proven_task = legacy_pass_task_ref(path)
                record_branch = None
            else:
                legacy_identity = legacy_pass_identity(path, include_bindings=True)
                proven_task = legacy_identity["task_ref"]
                record_branch = _historical_pass_branch(legacy_identity)
        except (OSError, ValueError) as identity_exc:
            reason = "too_large_identity_unproven"
            if isinstance(identity_exc, OSError) and identity_exc.errno == errno.ELOOP:
                reason = "symlink"
            elif isinstance(identity_exc, DispositionHold) and str(identity_exc) == "malformed":
                reason = "malformed"
        else:
            if proven_task != task_ref:
                if subject_branch is None or (record_branch is not None and record_branch != subject_branch):
                    return None  # Exclude only outside this reader's binding.
                reason = "too_large_identity_unproven"
            else:
                reason = "too_large_same_task"
    detail = f"{path}: {reason}. Move the receipt to operator custody; copy first and verify sha256 before moving it."
    # Existing callers render str(exc), so detail must travel in that text.
    refusal = RatchetRefused(f"review_ratchet_retained_pass_unreadable: {detail}", detail)
    refusal.reason_class = reason
    raise refusal from exc


def load_context(repo: Path, state_dir: Path, **kwargs) -> ReviewContext | None:
    """:func:`_load_context` with each repository's authority directory resolved once per scan.

    Every prior pass is authenticated on each call; without the memo each check
    re-ran ``git rev-parse --git-common-dir`` (O(N^2) processes over N
    sequential prepares on a large canonical history).
    """
    from .review_cycle_dispatch import authority_memo

    with authority_memo():
        return _load_context(repo, state_dir, **kwargs)


def _load_context(
    repo: Path,
    state_dir: Path,
    *,
    task_ref: str,
    branch: str,
    current_pass_id: str | None = None,
    before: str | None = None,
    before_native: dict | None = None,
    orchestrator_root: Path | None = None,
    review_subject: tuple[str, str] | None = None,
    configure: bool = True,
    initial_context: bool = True,
) -> ReviewContext | None:
    """Discover only existing canonical engine receipts for this host subject.

    A separate review branch inherits its original subject's receipts only through
    the durable validated review subject (or ``review_subject`` supplied by the
    public upsert validating it). ``configure=False`` keeps the caller's runtime.
    ``before_native`` is the current native identity, reauthenticated against
    host evidence here before its issuance sequence can supply a cutoff.
    """
    from workbay_handoff_mcp import RuntimeConfig, configure_runtime
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    from .invocation_disposition import _json, read_record, regular_bytes
    from .nonexecution_history import _encoded
    from .offload_pass import read_pass_state
    from .offload_pass_recovery import EvidenceHold
    from .review_cycle_dispatch import NONREVIEW_HISTORY, ReviewHistoryReader, _attached_unjudged
    from .review_cycle_ledger import _Hold

    configured = False
    cutoff = None
    if before_native is not None:
        if (
            before_native.get("pass_id") != current_pass_id
            or before_native.get("task_ref") != task_ref
            or before_native.get("branch") != branch
        ):
            raise RatchetRefused("review_ratchet_previous_receipt_mismatch")
        if configure:
            configure_runtime(RuntimeConfig.for_repo(orchestrator_root or repo))
            configured = True
        current = _native_review_state(
            repo, {"identity": before_native}, state_dir / f"review-receipt-{current_pass_id}.json"
        )
        cutoff = current

    def eligible(identity: dict) -> bool:
        return (
            identity.get("task_ref") == task_ref
            and identity.get("pass_id") != current_pass_id
            and (cutoff is not None or before is None or str(identity.get("started_at") or "") < before)
        )

    unavailable = "review_ratchet_nonreview_proof_unavailable"

    class ContextHistoryReader(ReviewHistoryReader):
        _ledger: dict | None = None

        def native_row(self, state: dict, *, for_order: bool = False) -> dict | None:
            result = state.get("result")
            final = result.get("review_cycle") if isinstance(result, dict) else None
            decisions = [
                decision
                for decision in (
                    state.get("review_cycle"),
                    final.get("reservation") if isinstance(final, dict) else None,
                )
                if decision is not None
            ]
            dispatch_id = state.get("review_cycle_dispatch_id")
            try:
                if dispatch_id is None:
                    if not decisions:
                        return None
                    dispatch_id = decisions[0]["row"]["dispatch_id"]
                if not isinstance(dispatch_id, str) or not dispatch_id:
                    raise ValueError("dispatch_id_missing")
                if self._ledger is None:
                    self._ledger = _read_native_history_ledger(self.repo)
                row = self._ledger["rows"].get(dispatch_id)
                if row is None:
                    reason = "review_ratchet_previous_order_ambiguous" if for_order else unavailable
                    raise RatchetRefused(reason)
                subject = state.get("review_cycle_subject_branch")
                if (
                    row["dispatch_id"] != dispatch_id
                    or row["decision"] != "reserved"
                    or (subject is not None and row["subject_branch"] != subject)
                ):
                    raise ValueError("review_cycle_reservation_mismatch")
                for decision in decisions:
                    if decision["status"] != "reserved" or any(
                        decision["row"][key] != row[key] for key in ("dispatch_id", "subject_branch", "kind")
                    ):
                        raise ValueError("review_cycle_reservation_mismatch")
                return row
            except RatchetRefused:
                raise
            except (_Hold, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
                raise RatchetRefused(unavailable) from exc

        def classify(self, record: dict, *, source: str) -> str:
            if source != "pass":
                # The receipt classifier re-enters this reader with its retained pass.
                return super().classify(record, source=source)
            row = self.native_row(record)
            completion = row.get("completion") if isinstance(row, dict) else None
            if isinstance(completion, dict) and completion.get("outcome") == "gate_abandoned_no_verdict":
                return self._classify_abandoned_gate(record, row)
            result, harvest = record.get("result"), record.get("findings_harvest")
            if (
                isinstance(result, dict)
                and result.get("provider_error_code") == "turn_failed"
                and isinstance(harvest, dict)
                and harvest.get("status") == "skipped"
                and harvest.get("reason") == "no_review_turn"
                and harvest.get("salvage_suppressed") == "dispatch_refusal"
            ):
                return self._classify_unjudged(record, result, row)
            return super().classify(record, source=source)

        def _classify_abandoned_gate(self, record: dict, row: dict) -> str:
            """A charged ``gate_abandoned_no_verdict`` gate: history with no review verdict.

            Only the committed settlement authenticated against its immutable
            intent, attestation, protected receipt and retained pass bytes
            qualifies; an unauthenticated marker refuses (ARCH-13, SECD-05).
            """
            from .review_cycle_terminal_recovery import authenticated_gate_abandonment

            try:
                authenticated_gate_abandonment(self.repo, self.state_dir, row, record)
            except (
                _Hold,
                EvidenceHold,
                OSError,
                ValueError,
                KeyError,
                TypeError,
                AttributeError,
                subprocess.SubprocessError,
            ) as exc:
                raise RatchetRefused(unavailable) from exc
            return NONREVIEW_HISTORY

        def _classify_unjudged(self, record: dict, result: dict, row: dict | None) -> str:
            verdict = result.get("harvest_verdict", record.get("harvest_verdict"))
            if verdict == "not_attempted" or (
                "harvest_verdict" in record and "harvest_verdict" in result and record["harvest_verdict"] != verdict
            ):
                raise RatchetRefused("review_ratchet_history_type_contradiction")
            if row is None:
                raise RatchetRefused(unavailable)
            try:
                proof = _attached_unjudged(self.repo, self.state_dir, row["dispatch_id"], row)
                pass_id = proof["managed_identity"]["pass_id"]
                if pass_id != record.get("pass_id"):
                    raise ValueError("unjudged_pass_identity")
                state, raw = read_record(self.state_dir / f"offload-pass-{pass_id}.json")
                if hashlib.sha256(raw).hexdigest() != proof["pass_sha256"] or _encoded(
                    review_pass_view(state)
                ) != _encoded(record):
                    raise ValueError("unjudged_pass_changed")
                completion = row.get("completion")
                if (
                    not isinstance(completion, dict)
                    or completion.get("outcome") != "review_incomplete"
                    or completion.get("judgment") != "incomplete"
                    or completion.get("usage") != "UNKNOWN"
                    or completion.get("evidence") != proof
                ):
                    raise ValueError("unjudged_settlement_required")
                return NONREVIEW_HISTORY
            except (
                EvidenceHold,
                OSError,
                ValueError,
                KeyError,
                TypeError,
                AttributeError,
                subprocess.SubprocessError,
            ) as exc:
                raise RatchetRefused(unavailable) from exc

    history_reader = ContextHistoryReader(repo, state_dir)

    deferred_refusals: dict[str, RatchetRefused] = {}
    receipts = []
    for path in state_dir.glob("review-receipt-*.json"):
        try:
            receipt = json.loads(path.read_text())
            identity = receipt.get("identity") or {}
        except (OSError, ValueError, AttributeError) as exc:
            raise RatchetRefused("review_ratchet_receipt_unreadable") from exc
        if eligible(identity) and isinstance(identity.get("branch"), str):
            try:
                if history_reader.classify(receipt, source="receipt") == NONREVIEW_HISTORY:
                    continue
            except RatchetRefused as exc:
                if identity["branch"] == branch:
                    raise
                deferred_refusals.setdefault(identity["branch"], exc)
            # Keep unprovable foreign history available for subject binding.
            receipts.append((str(identity.get("started_at") or ""), path, receipt))
    retained = []
    foreign_passes = []
    context_scan_cache: list = []
    for path in state_dir.glob("offload-pass-*.json"):
        try:
            raw = regular_bytes(path)
            prior = _json(raw)
        except (OSError, ValueError) as exc:
            _exclude_unreadable_foreign_pass(path, task_ref, exc)
            continue
        if isinstance(prior, dict) and prior.get("task_ref") == task_ref:
            record_branch = _historical_pass_branch(prior)
            prior_pass_id = path.name.removeprefix("offload-pass-").removesuffix(".json")
            if record_branch is None or record_branch == branch:
                if _pass_nonexecution_proven(repo, state_dir, prior_pass_id, raw, _scan_cache=context_scan_cache):
                    continue
                if prior_pass_id != current_pass_id:
                    history_reader.native_row(prior, for_order=cutoff is not None)
            else:
                # A separate review branch can inherit this subject below.
                # Keep its identity for binding; open protected proof only if
                # binding makes it applicable to the requested review.
                foreign_passes.append((record_branch, prior_pass_id, raw, prior))
            try:
                # Decode exactly as the receipt join does, retaining the raw
                # record if decoding itself refuses on a foreign branch.
                prior = review_pass_view(prior)
                if (
                    record_branch in (None, branch)
                    and eligible(prior)
                    and history_reader.classify(prior, source="pass") == NONREVIEW_HISTORY
                ):
                    continue
            except RatchetRefused as exc:
                if not isinstance(record_branch, str) or record_branch == branch:
                    raise
                deferred_refusals.setdefault(record_branch, exc)
        if (
            isinstance(prior, dict)
            and eligible(prior)
            and prior.get("findings_harvest")
            and isinstance(prior.get("branch"), str)
        ):
            retained.append(prior)
    states: dict[Path, dict] = {}
    native_states: dict[Path, dict] = {}

    def native_state(path: Path, receipt: dict) -> dict:
        if path not in native_states:
            native_states[path] = _native_review_state(repo, receipt, path)
        return native_states[path]

    def authenticated_state(path: Path, receipt: dict) -> dict:
        if path not in states:
            identity = receipt["identity"]
            pass_id = identity.get("pass_id", "")
            state = read_pass_state(state_dir, pass_id)
            pass_path = state_dir / f"offload-pass-{pass_id}.json"
            if state is None and not pass_path.exists() and not pass_path.is_symlink():
                if identity.get("native_result_sha256") and identity.get("dispatch_id") == pass_id:
                    state = {**native_state(path, receipt), "findings_harvest": receipt.get("harvest")}
                else:
                    raise RatchetRefused("review_ratchet_previous_pass_state_missing", str(path))
            # An existing state, including an unreadable one, never takes the
            # native path and cannot hide a contradiction behind provenance.
            states[path] = review_pass_view(state or {})
        return states[path]

    def prior_order(path: Path, receipt: dict) -> tuple[str, str, int]:
        if receipt["identity"].get("native_result_sha256"):
            return _native_review_order(native_state(path, receipt))
        return _offload_review_order(repo, authenticated_state(path, receipt))

    # Latest engine base per history branch, from receipts and retained pass state.
    history: dict[str, tuple[str | int, str, dict]] = {}
    for started, identity in [(item[0], item[2]["identity"]) for item in receipts] + [
        (str(item.get("started_at") or ""), item) for item in retained
    ]:
        name = identity["branch"]
        if cutoff is not None:
            try:
                started = prior_order(
                    state_dir / f"review-receipt-{identity.get('pass_id')}.json",
                    {"identity": identity},
                )[2]
            except RatchetRefused as exc:
                if name == branch:
                    raise
                deferred_refusals.setdefault(name, exc)
                # Keep the subject identity available for binding. If it is
                # this review's subject, the deferred refusal must still hold.
                started = -1
        if name not in history or started >= history[name][0]:
            history[name] = (started, str(identity.get("base_sha") or ""), identity)
    subject_branches = {branch}
    if any(name != branch for name in history):
        if review_subject is None:
            if configure:
                configure_runtime(RuntimeConfig.for_repo(orchestrator_root or repo))
                configured = True
            review_subject = _durable_review_subject(task_ref, branch)
        bound = _bind_original_subject(repo, review_subject, history, branch=branch)
        if bound is not None:
            subject_branches.add(bound)
    for name, refusal in deferred_refusals.items():
        if name in subject_branches:
            raise refusal
    for name, pass_id, raw, prior in foreign_passes:
        if name not in subject_branches:
            continue
        if _pass_nonexecution_proven(repo, state_dir, pass_id, raw):
            retained = [item for item in retained if item.get("pass_id") != pass_id]
            continue
        if pass_id != current_pass_id:
            history_reader.native_row(prior, for_order=cutoff is not None)
        prior = review_pass_view(prior)
        if eligible(prior) and history_reader.classify(prior, source="pass") == NONREVIEW_HISTORY:
            retained = [item for item in retained if item.get("pass_id") != pass_id]
    candidates = [item for item in receipts if item[2]["identity"]["branch"] in subject_branches]

    def empty_context() -> ReviewContext | None:
        if any(prior["branch"] in subject_branches for prior in retained):
            raise RatchetRefused("review_ratchet_previous_receipt_missing")
        # A subject lookup only needs to know whether a prior review exists.
        # Building a first review's diff context also requires an integration tip.
        if current_pass_id is not None and initial_context:
            tip = _git(repo, "rev-parse", review_source_ref(repo))
            baseline = _git(repo, "rev-parse", "main^{commit}")
            return ReviewContext((), baseline, tip, baseline, "", (), {}, "", task_ref)
        return None

    if not candidates and cutoff is None:
        return empty_context()
    if configure and not configured:
        configure_runtime(RuntimeConfig.for_repo(orchestrator_root or repo))
    with _get_db_connection() as conn:
        rows = [dict(row) for row in conn.execute("SELECT * FROM review_findings WHERE task_ref = ?", (task_ref,))]

    if cutoff is not None:
        # Authenticate every kind before filtering. Receipt/pass-state clocks
        # cannot make a real preceding review look like an initial review.
        def earlier(path: Path, receipt: dict) -> bool:
            order = prior_order(path, receipt)
            before_order = _native_review_order(cutoff)
            if order[:2] != before_order[:2] or order[2] == before_order[2]:
                raise RatchetRefused("review_ratchet_previous_order_ambiguous")
            return order[2] < before_order[2]

        candidates = [item for item in candidates if earlier(item[1], item[2])]
        retained = [
            prior
            for prior in retained
            if prior["branch"] in subject_branches
            and earlier(
                state_dir / f"review-receipt-{prior.get('pass_id')}.json",
                {"identity": prior, "harvest": prior.get("findings_harvest")},
            )
        ]
        if not candidates:
            return empty_context()
        ordered = []
        for _, path, candidate in candidates:
            state = authenticated_state(path, candidate)
            context = context_from_receipt(
                repo, candidate, state, rows, task_ref=task_ref, branch=candidate["identity"]["branch"]
            )
            ordered.append((prior_order(path, candidate)[2], context))
        if len({order for order, _ in ordered}) != len(ordered):
            raise RatchetRefused("review_ratchet_previous_order_ambiguous")
        latest, context = max(ordered, key=lambda item: item[0])
        for prior in retained:
            path = state_dir / f"review-receipt-{prior.get('pass_id')}.json"
            if prior_order(path, {"identity": prior})[2] < latest:
                continue
            if not any(
                all(
                    candidate[2]["identity"].get(key) == prior.get(key)
                    for key in ("pass_id", "task_ref", "lane_id", "tip_sha", "base_sha", "branch")
                )
                for candidate in candidates
            ):
                if any(candidate[2]["identity"].get("pass_id") == prior.get("pass_id") for candidate in candidates):
                    raise RatchetRefused("review_ratchet_previous_receipt_mismatch")
                raise RatchetRefused("review_ratchet_previous_receipt_missing")
        return context
    if not candidates:
        return empty_context()

    # Reduce native history by its one order authority before comparing it
    # with legacy offload history. No native/native pair uses started_at.
    native_candidates = [item for item in candidates if item[2]["identity"].get("native_result_sha256")]
    orders = []
    for _, path, candidate in native_candidates:
        state = authenticated_state(path, candidate)
        context_from_receipt(repo, candidate, state, rows, task_ref=task_ref, branch=candidate["identity"]["branch"])
        orders.append(_native_review_order(native_state(path, candidate)))
    if len({order[:2] for order in orders}) > 1 or len({order[2] for order in orders}) != len(orders):
        raise RatchetRefused("review_ratchet_previous_order_ambiguous")
    selection = [item for item in candidates if item not in native_candidates]
    if native_candidates:
        selection.append(max(zip(orders, native_candidates), key=lambda item: item[0][2])[1])
    starts = [item[0] for item in selection]
    if not all(starts) or len(set(starts)) != len(starts):
        resolved = []
        for _, path, candidate in selection:
            state = authenticated_state(path, candidate)
            context_from_receipt(
                repo, candidate, state, rows, task_ref=task_ref, branch=candidate["identity"]["branch"]
            )
            resolved.append((str(state.get("started_at") or ""), path, candidate))
        starts = [item[0] for item in resolved]
        if len(resolved) > 1 and (not all(starts) or len(set(starts)) != len(starts)):
            raise RatchetRefused("review_ratchet_previous_order_ambiguous")
        selection = resolved
    latest_started, receipt_path, receipt = max(selection, key=lambda item: item[0])
    # Publication can fail after independent state is saved. An older receipt
    # must not hide that latest review when a worker loses its in-memory pointer.
    for prior in retained:
        if prior["branch"] not in subject_branches or str(prior.get("started_at") or "") < latest_started:
            continue
        if not any(
            all(
                candidate[2]["identity"].get(key) == prior.get(key)
                for key in ("pass_id", "task_ref", "lane_id", "tip_sha", "base_sha", "branch")
            )
            for candidate in candidates
        ):
            # A receipt for this very pass that disagrees is a contradiction,
            # not an absence; either way the history refuses.
            if any(candidate[2]["identity"].get("pass_id") == prior.get("pass_id") for candidate in candidates):
                raise RatchetRefused("review_ratchet_previous_receipt_mismatch")
            raise RatchetRefused("review_ratchet_previous_receipt_missing")
    state = authenticated_state(receipt_path, receipt)
    return context_from_receipt(repo, receipt, state, rows, task_ref=task_ref, branch=receipt["identity"]["branch"])


def render_brief(context: ReviewContext, *, questions: bool = True) -> str:
    if not context.preceding_pass_id:
        return (
            "\nINITIAL REVIEW\nNew findings require engine-executed assertion damage on the current tip "
            "and a passing exact baseline. Model labels and changed lines alone are follow-ups.\n"
        )
    prompt = "\nD1 NAMED RE-REVIEW\n" + json.dumps(
        {"listed_finding_ids": context.listed_finding_ids, "prior_reviewed_tip": context.prior_reviewed_tip},
        sort_keys=True,
    )
    if questions:
        prompt += (
            "\nDamage questions (yes/no):\n"
            "1. Is each named finding still open after executing its correction?\n"
            "2. Did the fix delta introduce realistic damage?\n"
            "3. Does new outside-delta damage execute on the merge tree and pass exact main?\n"
        )
    prompt += (
        "Not your problem: unrelated refinements, formatting, and reasoning-only outside-delta candidates. "
        "Keep original finding text and tags. Never claim execution from a written command alone.\n"
        "ACTUAL FIX DELTA\n" + context.fix_delta
    )
    return prompt


@dataclass(frozen=True)
class ExecutedDamage:
    """Created by the engine after actual both-arm execution; never decoded from JSON."""

    tip: str
    baseline: str
    node_id: str
    merge_exit: int
    baseline_exit: int
    merge_output: str
    baseline_output: str
    _authority: object = field(default=None, init=False, repr=False, compare=False)
    _finding: tuple = field(default=(), init=False, repr=False, compare=False)


_DAMAGE_AUTHORITY = object()


@dataclass(frozen=True)
class DamageUnavailable:
    reason: str
    status: str = "unavailable"


def _damage_key(finding: dict) -> tuple:
    return tuple(str(finding.get(key) or "") for key in ("file_path", "description", "failure_scenario")) + (
        str((finding.get("evidence") or {}).get("test_node_id")),
    )


def execute_damage(repo: Path, context: ReviewContext, finding: dict) -> ExecutedDamage | DamageUnavailable | None:
    """Execute an existing pytest scenario on the lane merge tree and exact baseline.

    The reviewer may nominate a test, never supply its result. A test absent from
    baseline is not comparable evidence. Collection/environment errors are not damage.
    """
    from workbay_protocol.bootstrap import load_execution_mode

    if load_execution_mode(repo) == "remote_only":
        return DamageUnavailable("remote_damage_executor_unavailable")
    try:
        if (
            _git(repo, "rev-parse", review_source_ref(repo)) != context.reviewed_tip
            or _git(repo, "rev-parse", "main^{commit}") != context.baseline_tip
        ):
            return DamageUnavailable("damage_source_changed")
    except RatchetRefused:
        return DamageUnavailable("damage_source_unavailable")
    evidence = finding.get("evidence")
    node = evidence.get("test_node_id") if isinstance(evidence, dict) else None
    scenario = finding.get("failure_scenario")
    if not isinstance(scenario, str) or not scenario.strip() or not isinstance(node, str):
        return None
    test_file = node.split("::", 1)[0]
    if (
        not re.fullmatch(r"[A-Za-z0-9_./-]+\.py(?:::[A-Za-z0-9_\[\].-]+)+", node)
        or ".." in Path(test_file).parts
        or node.startswith("/")
    ):
        return None
    # The scenario must be the same code on both arms; a newly written failing test
    # may accompany a report, but is not itself a sealed comparative reproduction.
    try:
        baseline_blob = _git(repo, "rev-parse", f"{context.baseline_tip}:{test_file}")
        merge_tree = _git(repo, "merge-tree", "--write-tree", context.baseline_tip, context.reviewed_tip).splitlines()[
            0
        ]
        if _git(repo, "rev-parse", f"{merge_tree}:{test_file}") != baseline_blob:
            return None
    except RatchetRefused:
        return None
    # Both arms spawn git archive and pytest; neither may run under a held write lock.
    assert_no_write_lock_held("subprocess")
    results = []
    for tree in (merge_tree, context.baseline_tip):
        root = Path(tempfile.mkdtemp(prefix="workbay-d1-repro-"))
        archive = subprocess.run(["git", "-C", str(repo), "archive", tree], capture_output=True, check=False)
        if archive.returncode:
            return None
        with tarfile.open(fileobj=io.BytesIO(archive.stdout)) as bundle:
            bundle.extractall(root, filter="data")
        env = os.environ.copy()
        env["CUDA_VISIBLE_DEVICES"] = ""
        env["PYTHONPATH"] = os.pathsep.join([str(root), *(str(p) for p in sorted((root / "packages").glob("*/src")))])
        command = [
            sys.executable,
            "-m",
            "pytest",
            "-n0",
            "-q",
            "-p",
            "no:cacheprovider",
            "--junitxml=" + str(root / ".damage-junit.xml"),
            "--basetemp=" + tempfile.mkdtemp(prefix="workbay-d1-pytest-"),
            node,
        ]
        try:
            result = subprocess.run(command, cwd=root, env=env, capture_output=True, text=True, timeout=60, check=False)
        except (OSError, subprocess.TimeoutExpired):
            return None
        output = result.stdout + result.stderr
        # pytest exit 1 means a test failed; other codes are infrastructure/collection.
        if result.returncode not in (0, 1) or (result.returncode == 1 and "FAILED " not in output):
            return None
        # JUnit distinguishes assertion failures in the test call from fixture
        # setup/teardown errors. Exit 1 and a FAILED substring alone do not.
        import xml.etree.ElementTree as ET

        try:
            report = ET.parse(root / ".damage-junit.xml")
            cases = report.findall(".//testcase")
            failures = report.findall(".//failure")
            if (
                len(cases) != 1
                or report.findall(".//error")
                or report.findall(".//skipped")
                or (
                    result.returncode == 1
                    and (
                        len(failures) != 1
                        or not re.search(r"(?:\bassert\s|AssertionError)", failures[0].get("message", ""))
                    )
                )
            ):
                return None
        except (OSError, ET.ParseError):
            return None
        results.append((result.returncode, output))
    if (
        _git(repo, "rev-parse", review_source_ref(repo)) != context.reviewed_tip
        or _git(repo, "rev-parse", "main^{commit}") != context.baseline_tip
    ):
        return DamageUnavailable("damage_source_changed")
    proof = ExecutedDamage(
        context.reviewed_tip, context.baseline_tip, node, results[0][0], results[1][0], results[0][1], results[1][1]
    )
    object.__setattr__(proof, "_authority", _DAMAGE_AUTHORITY)
    object.__setattr__(proof, "_finding", _damage_key(finding))
    return proof


# Human dispositions stay authoritative whatever the finding's threat-model reason.
_HUMAN_DISPOSITIONS = frozenset({"deferred", "wontfix"})


def _valid_damage(proof: object, item: dict, context: ReviewContext) -> bool:
    """True only for engine-minted, finding-bound proof at this exact tip and baseline."""
    return (
        isinstance(proof, ExecutedDamage)
        and proof._authority is _DAMAGE_AUTHORITY
        and proof._finding == _damage_key(item)
        and proof.tip == context.reviewed_tip
        and proof.baseline == context.baseline_tip
        and proof.merge_exit == 1
    )


def _attribute_threat_model(item: dict, proof: object, context: ReviewContext) -> None:
    """D1 for an engine-minted ``threat_model_*`` row (internal).

    Canon v0.31.1 [OBS-09] Independent watcher the optimizer cannot tune: only
    executed both-arm proof promotes. Real lane damage always overrides an
    out-of-scope downgrade; a ``high`` escalation promotes to its own reason; a
    ``medium`` escalation stays a tracked follow-up. Without proof the original
    engine reason is kept, never overwritten with ``round_n_candidate``.
    """
    reason = str(item.get("impact_reason") or "").strip()
    folded = reason.casefold()
    valid = _valid_damage(proof, item, context)
    if valid and proof.baseline_exit == 0:
        severity = str(item.get("severity") or "").strip().casefold()
        if folded.startswith(THREAT_MODEL_OUT_OF_SCOPE_PREFIX):
            item.update(origin="introduced", impact="blocking", impact_reason="executed_lane_damage")
            return
        surface = None
        if folded.startswith(THREAT_MODEL_ESCALATION_EXECUTED_PREFIX):
            surface = reason[len(THREAT_MODEL_ESCALATION_EXECUTED_PREFIX) :]
        elif folded.startswith(THREAT_MODEL_ESCALATION_PREFIX):
            surface = reason[len(THREAT_MODEL_ESCALATION_PREFIX) :]
        if surface and severity == "high":
            item.update(
                origin="introduced",
                impact="blocking",
                impact_reason=f"{THREAT_MODEL_ESCALATION_EXECUTED_PREFIX}{surface}",
            )
            return
        item["impact"] = "follow_up"
        return
    if valid and proof.baseline_exit == 1:
        item.update(origin="pre_existing", impact="follow_up", impact_reason="baseline_damage")
        return
    item["impact"] = "follow_up"


def _precedent_applies(item: dict, row: dict) -> bool:
    """A prior follow-up row overrides this finding unless engine threat-model state must survive.

    Human ``deferred``/``wontfix`` rows always apply (symmetric with or without a
    registry). A prior open non-human follow-up never masks an engine-minted
    threat-model row, so ``attribute`` can still evaluate its executed proof.
    ``apply`` decides this once, before attribution, and the post-attribution
    restore honours the same decision, so an engine promotion is never reverted.
    """
    return row.get("status") in _HUMAN_DISPOSITIONS or not is_threat_model_reason(item.get("impact_reason"))


def attribute(
    findings: list[dict], context: ReviewContext, *, executed: dict[int, ExecutedDamage] | None = None
) -> list[dict]:
    """Apply D1 without altering severity, original tags, or listed judgments."""
    from workbay_handoff_mcp.review_findings_recording import _finding_content_fingerprint

    listed = {
        _finding_content_fingerprint(item["file_path"], item["description"]): item["finding_id"]
        for item in context.listed_findings
    }
    out = []
    for index, finding in enumerate(findings):
        item = dict(finding)
        fingerprint = _finding_content_fingerprint(
            item.get("file_path", ""), f"[{item.get('category') or 'GAP'}] {item.get('description') or ''}"
        )
        if fingerprint in listed:
            item["origin"] = "listed_open"
        elif is_threat_model_reason(item.get("impact_reason")):
            _attribute_threat_model(item, (executed or {}).get(index), context)
        elif is_blocking({**item, "origin": "introduced"}):
            proof = (executed or {}).get(index)
            valid = (
                isinstance(proof, ExecutedDamage)
                and proof._authority is _DAMAGE_AUTHORITY
                and proof._finding == _damage_key(item)
                and proof.tip == context.reviewed_tip
                and proof.baseline == context.baseline_tip
                and proof.merge_exit == 1
            )
            if valid and proof.baseline_exit == 0 and item.get("impact") != "follow_up":
                item["origin"] = "introduced"
                item["impact"] = "blocking"
                item["impact_reason"] = "executed_lane_damage"
            elif valid and proof.baseline_exit == 1:
                item["origin"] = "pre_existing"
                item["impact"] = "follow_up"
                item["impact_reason"] = "baseline_damage"
            else:
                item["impact"] = "follow_up"
                item["impact_reason"] = "round_n_candidate"
        out.append(item)
    return out


def apply(
    repo: Path, findings: list[dict], context: ReviewContext | None, *, evidence_log: list[dict] | None = None
) -> list[dict]:
    if context is None:
        # Explicit first-review policy: model claims alone never create blockers.
        # Engine-minted threat-model reasons survive as the follow-up's reason.
        return [
            {
                **item,
                "impact": "follow_up",
                "impact_reason": (
                    item["impact_reason"]
                    if is_threat_model_reason(item.get("impact_reason"))
                    else "execution_unavailable"
                ),
            }
            for item in findings
        ]
    from workbay_handoff_mcp.review_findings_recording import _finding_content_fingerprint
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    with _get_db_connection() as conn:
        known = [
            dict(row) for row in conn.execute("SELECT * FROM review_findings WHERE task_ref = ?", (context.task_ref,))
        ]
    # Only *open* threat-model rows are engine state; human ``deferred``/``wontfix``
    # rows stay precedents whatever their reason, matching ``_reusable_review_finding``
    # (review_findings_recording.py) so dispositions are symmetric with or without a registry.
    followups = {
        _finding_content_fingerprint(row["file_path"], row["description"]): row
        for row in known
        if row["impact"] == "follow_up"
        and (row["status"] in _HUMAN_DISPOSITIONS or not is_threat_model_reason(row.get("impact_reason")))
    }
    findings = [dict(item) for item in findings]
    engine_owned: set[int] = set()
    for index, item in enumerate(findings):
        key = _finding_content_fingerprint(
            item.get("file_path", ""), f"[{item.get('category') or 'GAP'}] {item.get('description') or ''}"
        )
        if key in followups and not _precedent_applies(item, followups[key]):
            engine_owned.add(index)
        elif key in followups:
            row = followups[key]
            item.update(impact="follow_up", origin=row["origin"], impact_reason=row["impact_reason"])
    executed = {}
    for index, item in enumerate(findings):
        proof = execute_damage(repo, context, item)
        if isinstance(proof, ExecutedDamage):
            executed[index] = proof
            if evidence_log is not None:
                evidence_log.append(
                    {
                        "finding_index": index,
                        **{key: value for key, value in asdict(proof).items() if not key.startswith("_")},
                    }
                )
        elif isinstance(proof, DamageUnavailable) and evidence_log is not None:
            evidence_log.append({"finding_index": index, **asdict(proof)})
    attributed = attribute(findings, context, executed=executed)
    for index, item in enumerate(attributed):
        key = _finding_content_fingerprint(
            item.get("file_path", ""), f"[{item.get('category') or 'GAP'}] {item.get('description') or ''}"
        )
        if key in followups and index not in engine_owned:
            row = followups[key]
            item.update(impact="follow_up", origin=row["origin"], impact_reason=row["impact_reason"])
    return attributed


def reopen_new_damage(root: Path, findings: list[dict], context: ReviewContext, *, task_ref: str) -> None:
    """Use controlled lifecycle writes before D5's durable disposition lookup.

    Only engine-attributed fresh facts enter this function. Repeated reports at
    the same tip keep their old disposition; the reopen reason retains provenance.
    """
    from workbay_handoff_mcp import RuntimeConfig, configure_runtime, review_findings
    from workbay_handoff_mcp.review_findings_recording import _reusable_review_finding
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    configure_runtime(RuntimeConfig.for_repo(root))
    for item in findings:
        reason = str(item.get("impact_reason") or "")
        engine_fact = reason in ("fix_delta", "executed_lane_damage") or reason.startswith(
            THREAT_MODEL_ESCALATION_EXECUTED_PREFIX
        )
        if not engine_fact or not is_blocking(item):
            continue
        with _get_db_connection() as conn:
            row = _reusable_review_finding(
                conn, task_ref, item["file_path"], f"[{item.get('category') or 'GAP'}] {item['description']}"
            )
        if row is None:
            continue
        reason = f"D1 {item['impact_reason']}: {context.prior_reviewed_tip}..{context.reviewed_tip} baseline={context.baseline_tip}"
        if row["last_reopen_reason"] == reason or (
            context.reviewed_tip in str(row["last_reopen_reason"] or "")
            and row["impact_reason"] == item["impact_reason"]
        ):
            continue
        result = review_findings(
            review={
                "operation": "update",
                **({"actor": actor} if (actor := review_source_actor()) else {}),
                "status": "open",
                "finding_id": row["finding_id"],
                "task_ref": task_ref,
                # The handoff accepts a reopen reason only on a transition back to open;
                # a still-open follow-up row is promoted in place.
                **({} if row["status"] == "open" else {"reopen_reason": reason}),
                "impact": "blocking",
                "origin": "introduced",
                "impact_reason": item["impact_reason"],
                "failure_scenario": item.get("failure_scenario"),
            }
        )
        if not result.get("ok"):
            raise RatchetRefused("review_ratchet_controlled_reopen_failed")


def unresolved_listed(root: Path, context: ReviewContext, *, task_ref: str) -> list[str]:
    """A silent/empty review cannot close a previously named blocker."""
    from workbay_handoff_mcp import RuntimeConfig, configure_runtime
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    configure_runtime(RuntimeConfig.for_repo(root))
    with _get_db_connection() as conn:
        rows = {
            row["finding_id"]: dict(row)
            for row in conn.execute("SELECT * FROM review_findings WHERE task_ref = ?", (task_ref,))
        }
    return [
        fid
        for fid in context.listed_finding_ids
        if fid not in rows
        or (rows[fid]["status"] == "open" and is_blocking(rows[fid]))
        or (
            rows[fid]["status"] in ("fixed", "resolved_on_branch", "integrated")
            and not rows[fid].get("verification_evidence")
        )
    ]
