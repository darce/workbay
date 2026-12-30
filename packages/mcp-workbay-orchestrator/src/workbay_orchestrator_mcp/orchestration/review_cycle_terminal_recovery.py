"""Native terminal recovery and authenticated correction of empty source authority.

Public via review_cycle_reconciliation: terminal_preview / terminal_apply take
only dispatch_id and (for apply) the preview's ledger/observation SHA256s.
source_preview / source_apply additionally join an original empty native source
(synchronous or detached) to its authenticated current scope and registry
correction, with native historical custody for a retired original epoch.
No worker result, scope, route, outcome or authority path is an input.
stranded_preview / stranded_apply (same key sets) settle a reservation whose
pass is provably dead, from native death evidence instead of a terminal result,
with the started-model charge (VERDICT, never an INFRA_STOP refund).
gate_abandon_preview / gate_abandon_apply (apply adds expected_receipt_sha256 and
operator_attestation_sha256) settle a stranded, unharvestable kind=='gate' row
as terminal ``gate_abandoned_no_verdict``: charged, judgment-free, never a merge
approval, so the next gate pass is fresh (CustodyDisposition
settle_unharvested_gate, Consumer Blocker #2).

The immutable recovery record is an intent, not another accounting ledger. It
becomes usable only when the canonical ledger has its charged terminal fact.
A crash before ledger commit leaves an inert, replayable intent. Existing
settled rows and their ledger bytes are preserved; pending settlement reuses
ReviewCycleLedger.settle inside the one native ledger transaction. No source
receipt, pass, grant, route, ordinal or approval threshold is rewritten.

Canon v0.26.2: SECD-03 Check every access at the reference monitor / SECD-05
Fail-safe defaults (Security Engineering); DATA-14 No dual writes (Designing
Data-Intensive Applications, ch. 11); GRPH-14 Record provenance as a walkable
lineage graph (Building Knowledge Graphs, ch. 8 + Mental Models, ch. 8).
"""

from __future__ import annotations

import json
import re
import sqlite3
import subprocess
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote

from . import review_cycle_dispatch as cycle
from . import review_ratchet as ratchet
from .review_cycle_ledger import LedgerDecision, ReviewCycleLedger, _digest, _encoded, _Hold, _Unchanged
from .review_cycle_reconciliation import _SHA, EvidenceHold, _dispatch_lock, _host, _read, _require

_ID = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")
_OID = re.compile(r"[0-9a-f]{40}")
_MUTABLE = {"completion", "outcome_class", "settled_sequence", "settlement_status"}
_SCHEMA = "workbay/original-terminal-recovery@1"
_SOURCE_SCHEMA = "workbay/native-source-authority@1"


def _ledger(repo: Path) -> ReviewCycleLedger:
    """Read the deployed policy without activation, migration or cache writes."""
    config = cycle._configured_review_cycle(repo)
    policy = replace(
        cycle.trusted_policy(),
        routes=config.get("routes", {}),
        approval_thresholds=config.get("approval_thresholds", {}),
    )
    return ReviewCycleLedger(cycle.authority(repo) / "review_cycle_ledger.json", policy, repo=repo)


def _recovery_path(repo: Path, dispatch_id: str) -> Path:
    return cycle.authority(repo) / "review_cycle_terminal_recovery" / (_digest(dispatch_id.encode()) + ".json")


@dataclass(frozen=True)
class _Observed:
    proof: dict
    receipt: dict
    pass_path: Path
    scope_path: Path
    state_dir: Path
    lane: dict


def _original_scope(repo: Path, private: Path, managed: dict, binding: dict, source: dict) -> tuple[dict, Path, str]:
    """Recover only an existing protected original, never current notes as proof.

    The first-publication native binding supplies the original row/base and
    worktree. The registry producer's own validator authenticates the scope
    file name, original binding and monotonic authorizations. Current notes
    may locate or describe work but cannot supply this missing edge.
    """
    matches = []
    for path in (private / "task_subject_scopes").glob("*.json"):
        record, digest = _read(path, private)
        original = record.get("original")
        if not isinstance(original, dict) or any(
            original.get(k) != v
            for k, v in {
                "task_ref": managed["task_ref"],
                "lane_id": managed["lane_id"],
                "subject_branch": source["branch"],
                "base_sha": binding["source_base_sha"],
            }.items()
        ):
            continue
        _require(
            ratchet._scope_path(repo, original) == path
            and ratchet._scope_record(repo, original) == record
            and record.get("worktree_path") == managed["worktree_path"],
            "source_scope_custody_invalid",
            "original protected scope publication and exact native worktree",
        )
        roots = ratchet._owned_roots(original.get("owned_paths"))
        head, base, tip = source["head_sha"], original.get("base_sha"), original.get("tip_sha")
        _require(
            roots is not None
            and all(isinstance(x, str) and _OID.fullmatch(x) for x in (base, tip))
            and ratchet._commit(repo, base) == base
            and ratchet._commit(repo, tip) == tip
            and ratchet._subject_is_ancestor(repo, base, tip)
            and ratchet._subject_is_ancestor(repo, tip, head)
            and isinstance(original.get("integration_branch"), str)
            and bool(original["integration_branch"]),
            "source_scope_git_mismatch",
            "original protected scope base/tip ancestral to the immutable native source",
        )
        changed = cycle._git(repo, "diff", "--name-only", "--no-renames", base, tip, "--").splitlines()
        source_changes = cycle._git(repo, "diff", "--name-only", "--no-renames", base, head, "--").splitlines()
        _require(
            sorted(changed) == original.get("changed_files")
            and all(any(p == root or p.startswith(root + "/") for root in roots) for p in source_changes),
            "source_scope_git_mismatch",
            "source Git delta inside original source-time owned roots",
        )
        matches.append((original, path, digest))
    _require(
        len(matches) == 1,
        "source_scope_original_join_unproven",
        "one original protected task_subject_scopes record matching native task/lane/base/branch/worktree; current notes are insufficient",
    )
    return matches[0]


def _historical_source_lane(runtime, binding: dict, source: dict, registered: dict) -> dict:
    """An original epoch needs the native lane producer's retained SQLite witness.

    A status, a current notes marker, or a copied pass binding cannot establish
    historical custody. Verify the atomic lane-mutation snapshot and its R3
    event/registration/evidence digests before selecting the exact source.
    A lane identity can observe multiple commits within one epoch.
    Canon v0.26.2 grounds the custody checks in GRPH-14 (Building Knowledge
    Graphs, ch. 8 + Mental Models, ch. 8) and SECD-03/SECD-05 (Security
    Engineering). Derive the witness from the native log (DATA-14, Designing
    Data-Intensive Applications, ch. 11) and preserve typed holds (API-05,
    RESTful Web API Patterns and Practices Cookbook, ch. 5).
    """
    from workbay_protocol.resource_lifecycle import (
        GitSource,
        LifecycleEvent,
        Registration,
        canonical_digest,
        event_identity,
    )

    try:
        with closing(
            sqlite3.connect("file:" + quote(str(runtime.db_path)) + "?mode=ro", uri=True, timeout=0.05)
        ) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT e.*, p.payload_json AS snapshot_json, p.digest AS snapshot_digest, p.ref AS snapshot_ref "
                "FROM resource_events e JOIN lane_resource_producer_evidence p USING(operation_id) "
                "WHERE e.wb_task=? AND e.wb_lane=? ORDER BY e.id",
                (binding["task_ref"], binding["lane_id"]),
            ).fetchall()
    except sqlite3.Error as exc:
        raise EvidenceHold(
            "historical_lane_join_unavailable", "original native lane-mutation snapshot and R3 receipt"
        ) from exc
    matches = []
    keys = ("task_ref", "lane_id", "branch", "worktree_path", "cycle_epoch")
    for row in rows:
        snapshot = json.loads(row["snapshot_json"])
        lane = snapshot.get("lane") or {}
        if lane.get("id") != binding["row_id"] or any(lane.get(k) != binding.get(k) for k in keys):
            continue
        event = LifecycleEvent.model_validate_json(row["payload_json"])
        registration = Registration.model_validate_json(row["registration_json"])
        evidence = [dict(ref=row["snapshot_ref"], digest=row["snapshot_digest"])]
        _require(
            snapshot.get("task_ref") == binding["task_ref"]
            and snapshot.get("lane_id") == binding["lane_id"]
            and snapshot.get("operation") in {"open_lane", "update_lane"}
            and lane.get("identity_seq") == registered.get("identity_seq")
            and row["snapshot_digest"] == "sha256:" + _digest(row["snapshot_json"].encode())
            and row["payload_digest"] == canonical_digest(event)
            and row["registration_digest"] == canonical_digest(registration)
            and event.event_id == row["event_id"] == event_identity(event.resource, event.operation_id, event.phase)
            and event.operation_id == row["operation_id"]
            and event.operation_id.startswith("lane:")
            and event.transaction_ref
            == row["snapshot_ref"]
            == "sqlite:lane-mutation/" + event.operation_id.split(":", 1)[1]
            and event.synthetic_tag is None
            and event.phase == "registered"
            and event.correlation.workbay is not None
            and event.correlation.workbay.task == binding["task_ref"]
            and event.correlation.workbay.lane == binding["lane_id"]
            and event.resource.resource_kind == "git_worktree"
            and event.resource.identity == binding["worktree_path"]
            and isinstance(event.source, GitSource)
            and event.model_dump(mode="json")["evidence"] == evidence
            and registration.model_dump(mode="json")["evidence"] == evidence
            and all(
                getattr(event, k) == getattr(registration, k)
                for k in ("resource", "source", "policy_version", "correlation")
            ),
            "historical_lane_custody_invalid",
            "unchanged lane producer snapshot, identity and R3 receipt",
        )
        if event.source.revision != source["head_sha"]:
            continue
        _require(
            event.source.tree == source["head_tree"],
            "historical_lane_custody_invalid",
            "original source commit agrees with its authenticated Git tree",
        )
        matches.append(
            dict(
                sequence=row["id"],
                operation_id=row["operation_id"],
                snapshot_sha256=_digest(row["snapshot_json"].encode()),
                event_sha256=_digest(row["payload_json"].encode()),
                registration_sha256=_digest(row["registration_json"].encode()),
            )
        )
    _require(
        bool(matches),
        "historical_lane_join_unavailable",
        "original source commit and tree witnessed in its epoch by native lane producer",
    )
    return matches[0]


def _preexisting_canonical_task(runtime, corrected: dict, started_at: object) -> dict:
    """A present registry rebind cannot manufacture a task before its source.

    Authenticate the original canonical task state through its native
    handoff-mutation evidence and atomic R3 receipt. Native producer timestamps
    bound to the original pass establish that this is a pre-existing task,
    never a replacement identity used to shed an old charge.
    """
    from workbay_protocol.resource_lifecycle import LifecycleEvent, Registration, canonical_digest, event_identity

    _require(isinstance(started_at, str), "original_canonical_task_unproven", "original native invocation start")
    start = datetime.fromisoformat(started_at.replace("Z", "+00:00"))
    _require(
        start.tzinfo is not None, "original_canonical_task_unproven", "timezone-aware original native invocation start"
    )
    try:
        with closing(
            sqlite3.connect("file:" + quote(str(runtime.db_path)) + "?mode=ro", uri=True, timeout=0.05)
        ) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT e.*, p.payload_json AS snapshot_json, p.digest AS snapshot_digest, p.ref AS snapshot_ref "
                "FROM resource_events e JOIN lifecycle_resource_producer_evidence p "
                "ON json_extract(e.payload_json, '$.transaction_ref')=p.ref "
                "WHERE e.wb_task=? ORDER BY e.id",
                (corrected["task_ref"],),
            ).fetchall()
    except sqlite3.Error as exc:
        raise EvidenceHold(
            "original_canonical_task_unproven", "original canonical task state producer and R3 receipt"
        ) from exc
    observed = []
    for row in rows:
        snapshot = json.loads(row["snapshot_json"])
        _require(
            snapshot.get("task_ref") == corrected["task_ref"]
            and type(snapshot.get("revision")) is int
            and snapshot["revision"] >= 0,
            "original_canonical_task_unproven",
            "native canonical task state identity",
        )
        event = LifecycleEvent.model_validate_json(row["payload_json"])
        registration = Registration.model_validate_json(row["registration_json"])
        if event.durable_committed_at > start:
            continue
        evidence = [dict(ref=row["snapshot_ref"], digest=row["snapshot_digest"])]
        _require(
            row["snapshot_digest"] == "sha256:" + _digest(row["snapshot_json"].encode())
            and row["payload_digest"] == canonical_digest(event)
            and row["registration_digest"] == canonical_digest(registration)
            and event.event_id == row["event_id"] == event_identity(event.resource, event.operation_id, event.phase)
            and event.operation_id == row["operation_id"]
            and event.operation_id.startswith("handoff:")
            and row["snapshot_ref"] == "sqlite:handoff-mutation/" + event.operation_id.split(":", 1)[1]
            and event.synthetic_tag is None
            and event.phase == "registered"
            and event.transaction_ref == row["snapshot_ref"]
            and event.correlation.workbay is not None
            and event.correlation.workbay.task == corrected["task_ref"]
            and event.resource.resource_kind == "git_worktree"
            and event.resource.identity == corrected["worktree_path"]
            and event.durable_committed_at <= start
            and event.model_dump(mode="json")["evidence"] == evidence
            and registration.model_dump(mode="json")["evidence"] == evidence
            and all(
                getattr(event, k) == getattr(registration, k)
                for k in ("resource", "source", "policy_version", "correlation")
            ),
            "original_canonical_task_unproven",
            "native creation of this same canonical branch/worktree before the original source attempt",
        )
        observed.append((row, snapshot))
    _require(
        bool(observed),
        "original_canonical_task_unproven",
        "canonical task producer state predating the original native source",
    )
    row, snapshot = observed[-1]  # native SQLite sequence, not a caller-selected older favorable state
    _require(
        snapshot.get("target_branch") == corrected["branch"]
        and snapshot.get("target_worktree_path") == corrected["worktree_path"]
        and snapshot.get("status") != "done",
        "original_canonical_task_unproven",
        "last native canonical task state before source owns this branch/worktree",
    )
    return dict(
        sequence=row["id"],
        snapshot_sha256=_digest(row["snapshot_json"].encode()),
        event_sha256=_digest(row["payload_json"].encode()),
        registration_sha256=_digest(row["registration_json"].encode()),
    )


_REBIND_IDENTITY = (("row_id", "id"), ("task_ref", "task_ref"), ("lane_id", "lane_id"),
                    ("branch", "branch"), ("worktree_path", "worktree_path"), ("identity_seq", "identity_seq"))


def _authenticated_rebind(registered: dict, corrected: dict, links: list) -> dict:
    """The producer rebind marker proving ``registered -> corrected``, else hold.

    Only an edge in the exact legacy rebind shape counts, and the corrected
    row's own producer-written ``registry_correction`` must name the original
    row's exact identity. A same-task consolidation link (which carries its
    canonical endpoint and ``lane_consolidation`` provenance) is ordinary
    registry custody, never authority to release an original source ([DATA-03]).
    """
    from workbay_handoff_mcp.lane_notes import REGISTRY_CORRECTION_KEY, notes_envelope

    edges = [link for link in links if isinstance(link, dict) and link.get("row_id") == registered["id"]]
    marker = (notes_envelope(corrected.get("notes")) or {}).get(REGISTRY_CORRECTION_KEY)
    supersedes = marker.get("supersedes") if isinstance(marker, dict) else None
    _require(
        edges == [dict(row_id=registered["id"], superseded_by=corrected["id"])]
        and isinstance(supersedes, dict)
        and (marker.get("task_ref"), marker.get("lane_id")) == (corrected.get("task_ref"), corrected.get("lane_id"))
        and set(supersedes) == {key for key, _ in _REBIND_IDENTITY}
        and all(supersedes[key] == registered.get(field) for key, field in _REBIND_IDENTITY)
        and corrected.get("task_ref") != registered.get("task_ref"),
        "source_registry_correction_unproven",
        "validated producer rebind of the original native row identity",
    )
    return marker


def _corrected_source_scope(
    repo: Path,
    primary: Path,
    private: Path,
    runtime,
    managed: dict,
    binding: dict,
    source: dict,
    registered: dict,
    started_at: object,
) -> tuple[dict, Path, str, dict]:
    """Authenticate a correction of an empty original source, never re-stamp it.

    Rebind is a producer-authenticated relation to an exact historical row.
    Protected scope publication plus the native empty base/head make the
    resource claim checkable; arbitrary current notes cannot fill either edge.
    This is present correction authority, explicitly distinct from a source-time
    task_subject snapshot. Accounting remains with the original reservation.
    """
    from workbay_handoff_mcp.lanes_api import resolve_lane_by_branch

    response = resolve_lane_by_branch(source["branch"])
    current = (response.get("data") or {}).get("current")
    _require(
        response.get("ok") and isinstance(current, list) and len(current) == 1,
        "source_registry_correction_unproven",
        "one native validated registration of the original source branch",
    )
    corrected = current[0]
    links = response["data"].get("superseded") or []
    same = corrected["id"] == registered["id"]
    correction = None if same else _authenticated_rebind(registered, corrected, links)
    canonical_task = None if same else _preexisting_canonical_task(runtime, corrected, started_at)
    original = ratchet.task_subject_binding(corrected)
    _require(
        isinstance(original, dict)
        and all(original.get(k) == corrected.get(k) for k in ("task_ref", "lane_id"))
        and original.get("subject_branch") == source["branch"]
        and corrected.get("worktree_path") == managed["worktree_path"]
        and original.get("base_sha") == original.get("tip_sha") == binding["source_base_sha"] == source["head_sha"]
        and original.get("changed_files") == []
        and ratchet.source_task_subject_scope(repo, primary, original) is not None,
        "source_scope_original_join_unproven",
        "protected producer scope for this corrected identity and native empty source base/head",
    )
    path = ratchet._scope_path(repo, original)
    record, digest = _read(path, private)
    _require(
        ratchet._scope_record(repo, original) == record and record.get("worktree_path") == managed["worktree_path"],
        "source_scope_custody_invalid",
        "protected scope publication belonging to the exact native worktree",
    )
    authority = dict(
        kind="original_empty_source" if same else "registry_corrected_empty_source",
        original_registry_identity={
            k: registered.get(k) for k in ("id", "identity_seq", "task_ref", "lane_id", "branch", "worktree_path")
        },
        corrected_registry_identity={
            k: corrected.get(k) for k in ("id", "identity_seq", "task_ref", "lane_id", "branch", "worktree_path")
        },
        registry_correction=correction,
        canonical_task_witness=canonical_task,
    )
    return original, path, digest, authority


def _detached_source(
    runtime, repo: Path, dispatch_id: str, managed: dict, state: dict, receipt: dict, config: dict, result: dict
) -> tuple[dict, dict]:
    """Consume the existing native detached evidence derivation, with no collection."""
    from .lane_lifecycle_contracts import RemoteJobIdentity
    from .offload_pass import _detached_artifact_paths
    from .offload_pass_recovery import EvidenceHold as NativeHold
    from .offload_pass_recovery import derive_native_terminal_evidence
    from .remote_job_ledger import RemoteJobLedger

    path = RemoteJobLedger(runtime.state_dir / "remote-jobs")._job_path(dispatch_id)
    job, digest = _read(path, runtime.state_dir)
    spec = job.get("spec") or {}
    attempt = spec.get("attempt")
    _require(
        type(attempt) is int
        and attempt >= 0
        and all(spec.get(k) == managed.get(k) for k in ("task_ref", "lane_id", "pass_id"))
        and RemoteJobIdentity(
            task_ref=managed["task_ref"], lane_id=managed["lane_id"], pass_id=managed["pass_id"], attempt=attempt
        ).job_id
        == dispatch_id
        and spec.get("job_id") == state.get("job_id") == result.get("job_id") == dispatch_id
        and state.get("attempt") == attempt
        and result.get("attempt") == attempt
        and job.get("stage") == "completed"
        and job.get("remote_state") != "lost"
        and type(job.get("rc")) is int
        and job["rc"] != 75
        and isinstance(spec.get("argv"), list)
        and spec["argv"][1:2] == ["build"],
        "detached_source_identity_mismatch",
        "original terminal native job/spec/pass/attempt relation",
    )
    try:
        evidence = derive_native_terminal_evidence(
            job_id=dispatch_id,
            rc=job["rc"],
            spec=spec,
            receipt=receipt,
            artifact_paths=_detached_artifact_paths(spec["argv"], Path(managed["worktree_path"])),
            evidence_root=runtime.state_dir,
            completion_config=config,
            resolve_tree=lambda head: cycle._git(repo, "rev-parse", head + "^{tree}"),
        )
    except NativeHold as exc:
        raise EvidenceHold(exc.reason, exc.needed or "original retained detached source evidence") from exc
    patch = evidence.artifacts.get("patch")
    remainder = evidence.artifacts.get("uncommitted")
    # Native builds retain dirty work separately from the committed mbox. A
    # legacy result's absent/false flag cannot override that authenticated file.
    # The native fetch removes the output when no remainder is retained.
    _require(
        isinstance(patch, dict)
        and patch.get("bytes") == 0
        and (remainder is None or (isinstance(remainder, dict) and remainder.get("bytes") == 0)),
        "source_authority_not_empty",
        "retained empty native patch and any declared uncommitted remainder for the original source",
    )
    records = {str(path): digest}
    records.update({item["path"]: item["sha256"] for item in evidence.artifacts.values() if item is not None})
    return dict(
        job_id=dispatch_id, job_sha256=digest, attempt=attempt, rc=job["rc"], evidence=asdict(evidence)
    ), records


def _reservation(repo: Path, data: dict, dispatch_id: str, *, allow_gate: bool = False) -> SimpleNamespace:
    """The protected engine-owned reservation receipt joined to its native ledger row.

    ``allow_gate`` is used only by the unharvested-gate abandonment, which
    settles a gate row without any verdict; every other recovery keeps the
    ``gate_harvest_required`` hold.
    """
    from workbay_handoff_mcp import RuntimeConfig, configure_runtime

    primary, private = _host(repo)
    runtime = RuntimeConfig.for_repo(primary)
    configure_runtime(runtime)
    path = private / "review_cycle_dispatch" / (_digest(dispatch_id.encode()) + ".json")
    receipt, receipt_sha = _read(path, private)
    row = data["rows"].get(dispatch_id)
    _require(isinstance(row, dict), "no_ledger_row", "original native reservation")
    identity = {key: row.get(key) for key in ("dispatch_id", "subject_branch", "kind")}
    decision = receipt.get("decision") or {}
    reserved = decision.get("row") or {}
    _require(
        receipt.get("identity") == identity
        and receipt.get("settlement_owner") == "engine"
        and receipt.get("state") == "transport_started"
        and decision.get("status") == "reserved"
        and reserved.get("decision") == "reserved"
        and reserved.get("outcome_class") == "pending"
        and reserved.get("completion") is None
        and all(row.get(k) == v for k, v in reserved.items() if k not in _MUTABLE)
        and all(reserved.get(k) == v for k, v in identity.items())
        and isinstance(receipt.get("token"), str)
        and re.fullmatch(r"[0-9a-f]{48}", receipt["token"]) is not None,
        "dispatch_authority_mismatch",
        "original engine transfer and immutable native reservation",
    )
    _require(
        row["kind"] in ({"implement", "analysis", "gate"} if allow_gate else {"implement", "analysis"}),
        "gate_harvest_required",
        "canonical review/gate harvest; synchronous source recovery cannot establish a review verdict",
    )
    _require(
        not any(e.get("dispatch_id") == dispatch_id for e in data.get("corrections", [])),
        "terminal_correction_conflict",
        "uncorrected full-charge original native row",
    )
    managed, source = receipt.get("managed_identity"), receipt.get("managed_source")
    _require(
        isinstance(managed, dict) and isinstance(source, dict),
        "managed_source_missing",
        "original protected managed_identity and managed_source",
    )
    pass_id = managed.get("pass_id")
    _require(
        isinstance(pass_id, str) and _ID.fullmatch(pass_id) is not None,
        "pass_identity_mismatch",
        "original native managed pass locator",
    )
    return SimpleNamespace(
        primary=primary, private=private, runtime=runtime, path=path, receipt=receipt, receipt_sha=receipt_sha,
        row=row, decision=decision, managed=managed, source=source, pass_id=pass_id,
    )


def _authenticate(
    repo: Path, data: dict, dispatch_id: str, *, historical: dict | None = None, source_authority: bool = False
) -> _Observed:
    from .review_cycle_bootstrap import _lane
    from .terminal_history_repair import _expected_completion

    held = _reservation(repo, data, dispatch_id)
    primary, private, runtime, path = held.primary, held.private, held.runtime, held.path
    receipt, receipt_sha, row, decision = held.receipt, held.receipt_sha, held.row, held.decision
    managed, source, pass_id = held.managed, held.source, held.pass_id
    pass_path = runtime.state_dir / f"offload-pass-{pass_id}.json"
    state, pass_sha = _read(pass_path, runtime.state_dir)
    binding, config, result = state.get("lane_cycle_binding"), state.get("completion_config"), state.get("result")
    detached = source_authority and bool(state.get("job_id"))
    _require(
        all(isinstance(x, dict) for x in (binding, config, result)),
        "pass_identity_mismatch",
        "native first-publication lane binding, frozen completion config and terminal result",
    )
    _require(
        all(isinstance(managed.get(k), str) and managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
        and all(state.get(k) == managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
        and (config.get("pass_id", pass_id) == pass_id if detached else config.get("pass_id") == pass_id)
        and state.get("review_cycle_dispatch_id") == dispatch_id
        and state.get("review_cycle_subject_branch") == row["subject_branch"]
        and state.get("review_cycle") == decision
        and state.get("orchestrator_root") == str(primary)
        and state.get("status") == "done"
        and (bool(state.get("terminal_at")) or detached)
        and not state.get("superseded_invocations")
        and (not state.get("job_id") or detached)
        and isinstance(state.get("invocation_token"), str)
        and re.fullmatch(r"[0-9a-f]{32}", state["invocation_token"]) is not None
        and all(
            (result.get(k, v) == v if detached else result.get(k) == v)
            for k, v in {"task_ref": managed["task_ref"], "lane_id": managed["lane_id"], "pass_id": pass_id}.items()
        )
        and (
            (result.get("review_cycle") or {}).get("reservation", decision) == decision
            if detached
            else (result.get("review_cycle") or {}).get("reservation") == decision
        ),
        "pass_identity_mismatch",
        "unchanged original synchronous invocation, reservation and native terminal producer",
    )
    # Optional echoed producer identities may not contradict their native owner.
    _require(
        all(
            result[k] == state.get(k)
            for k in (
                "branch",
                "base_sha",
                "tip_sha",
                "worktree_path",
                "review_cycle_dispatch_id",
                "review_cycle_subject_branch",
            )
            if k in result
        ),
        "terminal_identity_mismatch",
        "terminal producer and first-publication identity agree",
    )
    _require(
        source
        == dict(
            branch=receipt.get("source_branch"),
            head_sha=receipt.get("source_head"),
            head_tree=receipt.get("source_tree"),
        )
        and all(isinstance(source.get(k), str) and _OID.fullmatch(source[k]) for k in ("head_sha", "head_tree"))
        and ratchet._commit(repo, source["head_sha"]) == source["head_sha"]
        and cycle._git(repo, "rev-parse", source["head_sha"] + "^{tree}") == source["head_tree"]
        and config.get("start_head_ref") == source["head_sha"]
        and (
            state.get("base_sha", source["head_sha"]) == source["head_sha"]
            if detached
            else state.get("base_sha") == source["head_sha"]
        )
        and state.get("branch") == source["branch"],
        "source_git_mismatch",
        "original native commit/tree/branch and frozen start_head_ref",
    )
    _require(
        binding.get("v") == 1
        and type(binding.get("row_id")) is int
        and type(binding.get("cycle_epoch")) is int
        and all(binding.get(k) == state.get(k) for k in ("task_ref", "lane_id", "branch", "worktree_path"))
        and isinstance(binding.get("source_base_sha"), str)
        and _OID.fullmatch(binding["source_base_sha"]),
        "lane_cycle_unavailable",
        "original native first-publication row/base/cycle binding",
    )
    registered = _lane(runtime, binding["row_id"])
    native_identity = (
        None
        if registered is None
        else {k: registered.get(k) for k in ("id", "identity_seq", "task_ref", "lane_id", "branch", "worktree_path")}
    )
    # A recovery authored while the original epoch was current can survive
    # closure of the same registry identity. A fresh recovery of a retired
    # epoch must join the original lane producer evidence.
    historical_join = (
        historical is not None
        and historical.get("historical_lane_witness") is None
        and historical.get("lane_cycle_binding") == binding
        and historical.get("native_registry_identity") == native_identity
        and registered is not None
        and registered.get("status") in {"closed", "merged"}
    )
    stamp = receipt.get("source_task_subject")
    witness = None
    if (
        (source_authority or (stamp is not None and not historical_join))
        and registered is not None
        and registered.get("status") in {"closed", "merged"}
        and registered.get("cycle_epoch") != binding["cycle_epoch"]
    ):
        witness = _historical_source_lane(runtime, binding, source, registered)
    _require(
        registered is not None
        and all(registered.get(k) == binding.get(k) for k in ("task_ref", "lane_id", "branch", "worktree_path"))
        and (registered.get("cycle_epoch") == binding["cycle_epoch"] or historical_join or witness is not None),
        "historical_lane_join_unavailable",
        "authenticated original row id="
        + str(binding["row_id"])
        + " cycle_epoch="
        + str(binding["cycle_epoch"])
        + "; advanced/retired rows require an authenticated historical join, never today's epoch",
    )
    lane_spec = state.get("lane_spec")
    route = dict(backend=state.get("backend"), model=state.get("model"), effort=state.get("reasoning_effort"))
    _require(
        isinstance(lane_spec, dict)
        and lane_spec.get("lane_id") == managed["lane_id"]
        and lane_spec.get("lane_kind") == "implement"
        and all(lane_spec.get(k) == v for k, v in route.items())
        and all(config.get(k) == state.get(k) for k in ("backend", "model", "reasoning_effort"))
        and all(isinstance(v, str) and v for v in route.values())
        and (
            row.get("required_route") is None
            or all(
                (cycle.normalized_model(route[k]) == cycle.normalized_model(v) if k == "model" else route.get(k) == v)
                for k, v in row["required_route"].items()
            )
        )
        and (
            receipt.get("executed_route") is None
            or all(
                (cycle.normalized_model(route[k]) == cycle.normalized_model(v) if k == "model" else route.get(k) == v)
                for k, v in receipt["executed_route"].items()
            )
        ),
        "route_or_spec_mismatch",
        "original native lane spec, completion config and reserved/executed route",
    )
    correction = None
    if source_authority:
        _require(
            stamp is None
            and (
                state.get("tip_sha", source["head_sha"]) == source["head_sha"]
                if detached
                else state.get("tip_sha") == source["head_sha"]
            )
            and result.get("commit_landed") is False
            and not any(
                item.get(k)
                for item in (state, result)
                for k in ("changed_files", "checkpoint_commits", "patch", "uncommitted_remainder_present")
            ),
            "source_authority_not_empty",
            "unstamped original native source with no product commit, delta or remainder",
        )
        original, scope_path, scope_sha, correction = _corrected_source_scope(
            repo, primary, private, runtime, managed, binding, source, registered, state.get("started_at")
        )
    else:
        original, scope_path, scope_sha = _original_scope(repo, private, managed, binding, source)
        if witness is not None:
            _require(
                stamp == original,
                "source_scope_custody_invalid",
                "original transport stamp matches the protected source-time scope",
            )
    outcome = result.get("outcome")
    from .pass_outcome_class import PassOutcomeClass, classify_pass_outcome

    _require(
        isinstance(outcome, str) and bool(outcome) and classify_pass_outcome(outcome) != PassOutcomeClass.PENDING,
        "not_terminal",
        "authoritative synchronous terminal producer outcome",
    )
    telemetry = result.get("dispatch_receipt")
    telemetry = telemetry if isinstance(telemetry, dict) else {}
    actual = any(type(telemetry.get(k)) is int and telemetry[k] > 0 for k in ("turns", "observed_tokens"))
    actual |= result.get("model_started") is True or result.get("model_process_started") is True
    contradictory = any(result.get(k) is False for k in ("model_started", "model_process_started"))
    detached_proof, detached_records = None, {}
    if detached:
        detached_proof, detached_records = _detached_source(
            runtime, repo, dispatch_id, managed, state, receipt, config, result
        )
        actual = True
    expected = _expected_completion(outcome)
    if row.get("completion") is not None:
        _require(
            row.get("outcome_class") == "verdict",
            "existing_nonverdict_settlement",
            "full-charge original settlement; this recovery never refunds or rewrites existing outcomes",
        )
        contradictory |= row["completion"] != expected
    execution = "actual" if actual and not contradictory else "UNKNOWN"
    records = {str(path): receipt_sha, str(pass_path): pass_sha, str(scope_path): scope_sha}
    records.update(detached_records)
    proof = dict(
        schema=_SOURCE_SCHEMA if source_authority else "workbay/original-synchronous-terminal@1",
        dispatch_id=dispatch_id,
        charged_subject=row["subject_branch"],
        native_round=row["round"],
        kind=row["kind"],
        managed_identity=managed,
        source=source,
        source_scope=original,
        lane_cycle_binding=binding,
        native_registry_identity=native_identity,
        invocation_sha256=_digest(state["invocation_token"].encode()),
        transfer_sha256=_digest(receipt["token"].encode()),
        terminal_outcome=outcome,
        settlement_completion=expected,
        outcome_class="verdict",
        execution=execution,
        required_route=row["required_route"],
        requested_route=route,
        dispatch_receipt={
            k: telemetry[k]
            for k in (
                "turns",
                "rounds",
                "observed_tokens",
                "served_model",
                "resolved_model",
                "tokens_complete",
                "routing_history",
                "routing_effective",
                "pass_history",
            )
            if k in telemetry
        },
        producer_records=records,
    )
    if source_authority:
        proof.update(source_authority=correction, historical_lane_witness=witness, detached_source=detached_proof)
    elif witness is not None:
        proof["historical_lane_witness"] = witness
    _require(
        all(_digest(Path(p).read_bytes()) == sha for p, sha in records.items()),
        "stale_observation",
        "unchanged original native producer bytes",
    )
    lane = dict(
        row_id=binding["row_id"],
        # The publication fence checks the current row. The proof above
        # retains the original epoch and the native event that witnessed it.
        **{k: registered[k] for k in ("task_ref", "lane_id", "branch", "worktree_path", "cycle_epoch")},
    )
    return _Observed(proof, receipt, pass_path, scope_path, runtime.state_dir, lane)


class _SettlementInTransaction(ReviewCycleLedger):
    """Reuse the native settlement transition in its caller's locked transaction.

    This adapter has no independent I/O or accounting rules. The outer native
    transaction is the sole writer and commits its state once.
    """

    def __init__(self, ledger: ReviewCycleLedger, data: dict):
        super().__init__(ledger.path, ledger.policy, repo=ledger.repo)
        self.data = data

    def _transaction(self, operation, *, activation=False):
        if activation:
            raise _Hold("recovery_activation_forbidden")
        return operation(self.data)


def _event(repo: Path, dispatch_id: str) -> dict | None:
    path = _recovery_path(repo, dispatch_id)
    if not path.exists() and not path.is_symlink():
        return None
    record, _ = _read(path, cycle.authority(repo))
    _require(
        record.get("schema") == _SCHEMA
        and record.get("dispatch_id") == dispatch_id
        and record.get("observation_sha256") == _digest(_encoded(record.get("observation"))),
        "terminal_recovery_integrity",
        "immutable original terminal recovery intent",
    )
    return record


_STRANDED_SCHEMA = "workbay/stranded-reservation@1"
# Registry facts that survive settlement and archiving; re-observed on every use.
_ISSUING_LANE = ("id", "identity_seq", "task_ref", "lane_id", "branch", "worktree_path", "status", "cycle_epoch")


def _stranded_path(repo: Path, dispatch_id: str) -> Path:
    return cycle.authority(repo) / "review_cycle_stranded_settlement" / (_digest(dispatch_id.encode()) + ".json")


def _pass_identity(state: dict, held: SimpleNamespace, dispatch_id: str) -> bool:
    """The native pass record belongs to this reservation (the stranded identity checks)."""
    managed = held.managed
    return (
        all(state.get(k) == managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
        and state.get("review_cycle_dispatch_id") == dispatch_id
        and state.get("review_cycle_subject_branch") == held.row["subject_branch"]
        and state.get("review_cycle") == held.decision
        and state.get("orchestrator_root") == str(held.primary)
    )


# Work a pass can leave behind; any of them present (in the record or its result) is not "no model ran".
_REFUSED_WORK_KEYS = (
    "changed_files",
    "checkpoint_commits",
    "patch",
    "patch_path",
    "patch_bytes",
    "uncommitted_remainder_present",
    "uncommitted_remainder_bytes",
    "uncommitted_remainder_path",
    "uncommitted_remainder_read_error",
)
_MODEL_STARTED_KEYS = ("model_started", "model_process_started")


def _model_started_anywhere(value: object) -> bool:
    if isinstance(value, dict):
        return any(
            (key in _MODEL_STARTED_KEYS and item is not False and item is not None) or _model_started_anywhere(item)
            for key, item in value.items()
        )
    if isinstance(value, list):
        return any(_model_started_anywhere(item) for item in value)
    return False


def _refused_before_model(repo: Path, held: SimpleNamespace, dispatch_id: str) -> dict | None:
    """Positive proof, from the pass record alone, that the pass was refused before any model ran.

    An alternative to an on-main source head (SECD-05, ARCH-13): the
    reservation's own terminal pass record (DATA-14: it owns what happened),
    whose result is terminal, admission_deferred, model_dispatched False,
    commit_landed False, of this job/pass/task/lane, with zero turns and zero
    observed tokens, no started model and no left-behind work; and the source
    branch still containing the source head, so no lost work is covered up.
    Anything missing, unreadable or contradictory answers None.
    """
    from .offload_pass import _terminal_pass_terminal_at

    managed, source = held.managed, held.source
    pass_path = held.runtime.state_dir / f"offload-pass-{held.pass_id}.json"
    try:
        if not pass_path.exists() and not pass_path.is_symlink():
            return None
        state, pass_sha = _read(pass_path, held.runtime.state_dir)
        result = state.get("result")
        receipt = result.get("dispatch_receipt") if isinstance(result, dict) else None
        job_id = state.get("job_id")
        if not (
            _pass_identity(state, held, dispatch_id)
            and _terminal_pass_terminal_at(state) is not None
            and isinstance(result, dict)
            and isinstance(receipt, dict)
            and result.get("terminal") is True
            and result.get("model_dispatched") is False
            and result.get("commit_landed") is False
            and result.get("outcome") == "admission_deferred"
            and isinstance(job_id, str)
            and bool(job_id)
            and result.get("job_id") == job_id
            and result.get("pass_id") == held.pass_id
            and state.get("pass_id", held.pass_id) == held.pass_id
            and result.get("task_ref") == state.get("task_ref") == managed["task_ref"]
            and result.get("lane_id") == state.get("lane_id") == managed["lane_id"]
            and type(receipt.get("turns")) is int
            and receipt["turns"] == 0
            and type(receipt.get("observed_tokens")) is int
            and receipt["observed_tokens"] == 0
            and not _model_started_anywhere(state)
            and not any(bool(record.get(key)) for record in (state, result) for key in _REFUSED_WORK_KEYS)
        ):
            return None
        branch = ratchet._commit(repo, "refs/heads/" + source["branch"])
        if branch is None or cycle._ancestry(repo, source["head_sha"], branch) != "ancestor":
            return None
    except (EvidenceHold, _Hold, OSError, ValueError, KeyError, TypeError, AttributeError,
            subprocess.SubprocessError, ratchet.RatchetRefused):
        return None
    return dict(
        pass_sha256=pass_sha,
        job_id=job_id,
        outcome="admission_deferred",
        reason=result.get("reason"),
        terminal_at=state.get("terminal_at"),
        source_branch=source["branch"],
    )


def _require_no_live_peer(pass_path: Path, managed: dict) -> None:
    """Only a custody-checked owner can exclude a pass from this lane."""
    from .offload_pass import _terminal_pass_terminal_at

    # iterdir propagates directory read failures instead of treating them as an empty glob.
    for path in pass_path.parent.iterdir():
        if path == pass_path or not path.match("offload-pass-*.json"):
            continue
        peer, _ = _read(path, pass_path.parent)
        keys = ("task_ref", "lane_id")
        _require(
            all(isinstance(peer.get(k), str) and peer[k].strip() for k in keys),
            "stranded_pass_owner_unproven",
            f"native task and lane identity for {path.name}",
        )
        if all(peer[k] == managed[k] for k in keys):
            _require(
                _terminal_pass_terminal_at(peer) is not None,
                "stranded_other_pass_live",
                f"terminal same-lane pass record for {path.name}",
            )


def _expired_attached_intent(job: dict, now: datetime) -> bool:
    """Allow a full local timeout, a full VM timeout and 15 minutes for shutdown."""
    from .remote_job_ledger import is_synchronous_adapter_custody_job

    spec = job["spec"]
    extras = spec.get("extras")
    transport = spec.get("transport", extras.get("transport") if isinstance(extras, dict) else None)
    bound = spec.get("bound_seconds")
    if (
        job.get("stage") != "intent" or job.get("unit") is not None
        or not is_synchronous_adapter_custody_job(job) or transport != "attached-ssh"
        or type(bound) is not int or bound <= 0
    ):
        return False
    try:
        started = datetime.fromisoformat(job.get("intent_at"))
    except (TypeError, ValueError, OverflowError):
        return False
    return started.tzinfo is not None and (now - started).total_seconds() >= 2 * bound + 900


def _remote_job_proof(job: dict, now: datetime) -> str | None:
    from .remote_job_ledger import RemoteJobLedger

    hold = job.get("custody_hold")
    if "custody_hold" in job and not (isinstance(hold, dict) and hold.get("active") is False):
        return None
    if isinstance(job.get("stage"), str) and RemoteJobLedger.refused_without_unit(job):
        return "refused_without_unit"
    if job.get("stage") == "completed" and job.get("remote_state") in (None, "done") and job.get("loss_cause") is None:
        return "completed"
    if _expired_attached_intent(job, now):
        return "expired_intent"
    return None


def _stranded_remote_jobs(state_dir: Path, managed: dict, pass_id: str) -> list[dict]:
    """Bind every relevant job to the observation, including other passes of this lane."""
    from .lane_lifecycle_contracts import JOB_ID_RE

    ledger = state_dir / "remote-jobs" / "ledger"
    try:
        _require(ledger.resolve() == ledger, "stranded_remote_job_unreadable", str(ledger))
        paths = sorted(path for path in ledger.iterdir() if path.match("j*.json"))
    except FileNotFoundError:
        paths = []
    except (OSError, RuntimeError) as exc:
        raise EvidenceHold("stranded_remote_job_unreadable", str(ledger)) from exc

    now = datetime.now(timezone.utc)
    proofs = []
    recorded = False
    for path in paths:
        try:
            job, digest = _read(path, state_dir)
        except (EvidenceHold, OSError, RuntimeError, ValueError) as exc:
            raise EvidenceHold("stranded_remote_job_unreadable", str(path)) from exc
        spec = job.get("spec")
        _require(
            isinstance(spec, dict) and JOB_ID_RE.fullmatch(path.stem) and spec.get("job_id") == path.stem,
            "stranded_remote_job_unreadable", str(path),
        )
        same_pass = spec.get("pass_id") == pass_id
        if not same_pass and any(spec.get(key) != managed[key] for key in ("task_ref", "lane_id")):
            continue
        recorded |= same_pass
        proof = _remote_job_proof(job, now)
        _require(proof is not None, "stranded_remote_job_open", str(path))
        proofs.append(dict(job_id=path.stem, proof=proof, sha256=digest))
    _require(recorded, "stranded_remote_job_unrecorded", f"{ledger}/j*.json naming pass {pass_id}")
    return proofs


def _stranded(repo: Path, data: dict, dispatch_id: str) -> SimpleNamespace:
    """Death proof for an engine-owned reservation whose own pass can no longer settle it.

    A terminal lane (including an archived snapshot) accepts an absent or
    terminal pass, including an abandoned one, if the source is on main or
    refusal before model execution is proven. Otherwise the pass must be
    abandoned in both status and outcome, with no explicit job link. The
    branch must retain the source head and same-lane peers must be terminal.
    The remote ledger must name this pass and prove every matching pass or
    lane job completed without loss, refused without a unit, or past both
    attached execution bounds and the shutdown margin.
    All paths retain the issuing row and epoch checks and the full charge.
    """
    from workbay_handoff_mcp.enums import TERMINAL_LANE_STATUSES

    from .offload_pass import _terminal_pass_terminal_at
    from .review_cycle_bootstrap import _lane
    from .terminal_history_repair import _expected_completion

    held = _reservation(repo, data, dispatch_id)
    receipt, row, managed, source = held.receipt, held.row, held.managed, held.source
    recovery = _recovery_path(repo, dispatch_id)
    _require(
        not recovery.exists() and not recovery.is_symlink(),
        "terminal_recovery_present",
        "no original terminal recovery intent for this reservation",
    )
    _require(
        all(isinstance(managed.get(k), str) and managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
        and source
        == dict(branch=receipt.get("source_branch"), head_sha=receipt.get("source_head"),
                head_tree=receipt.get("source_tree"))
        and isinstance(source.get("branch"), str)
        and all(isinstance(source.get(k), str) and _OID.fullmatch(source[k]) for k in ("head_sha", "head_tree"))
        and ratchet._commit(repo, source["head_sha"]) == source["head_sha"]
        and cycle._git(repo, "rev-parse", source["head_sha"] + "^{tree}") == source["head_tree"],
        "source_git_mismatch",
        "original native managed identity and source commit/tree/branch",
    )
    main = ratchet._commit(repo, "refs/heads/main")
    on_main = main is not None and cycle._ancestry(repo, source["head_sha"], main) == "ancestor"
    refused = None if on_main or main is None else _refused_before_model(repo, held, dispatch_id)
    pass_path = held.runtime.state_dir / f"offload-pass-{held.pass_id}.json"
    state = None
    try:
        if pass_path.exists() or pass_path.is_symlink():
            state, pass_sha = _read(pass_path, held.runtime.state_dir)
    except EvidenceHold:
        if on_main or refused is not None:
            raise
        # Preserve the off-main refusal when no alternative proof can be read.
    result = state.get("result") if state is not None else None
    abandoned = (
        state is not None and state.get("status") == "abandoned"
        and isinstance(result, dict) and result.get("outcome") == "abandoned"
    )
    _require(
        on_main or refused is not None or abandoned,
        "stranded_source_not_on_main",
        "source head on main, a refusal before model execution, or a local abandonment",
    )
    row_ids, epoch = set(), None
    if "source_issuer" in receipt:
        issuer = receipt["source_issuer"]
        _require(
            cycle._matches_issuer_binding(issuer, managed["task_ref"], managed["lane_id"]),
            "stranded_lane_identity_mismatch",
            "protected source issuer of the managed lane",
        )
        row_ids.add(issuer["row_id"])
    if state is None:
        pass_evidence = dict(state="absent")
    else:
        binding = state.get("lane_cycle_binding")
        _require(
            _pass_identity(state, held, dispatch_id),
            "pass_identity_mismatch",
            "native pass record of this reservation",
        )
        _require(
            _terminal_pass_terminal_at(state) is not None,
            "stranded_pass_live",
            "absent or terminal native pass record",
        )
        _require(
            isinstance(binding, dict)
            and binding.get("v") == 1
            and type(binding.get("row_id")) is int
            and type(binding.get("cycle_epoch")) is int
            and all(binding.get(k) == managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
            and binding.get("branch") == source["branch"],
            "lane_cycle_unavailable",
            "native first-publication row/cycle binding",
        )
        row_ids.add(binding["row_id"])
        epoch = binding["cycle_epoch"]
        pass_evidence = dict(state="terminal", status=state["status"], sha256=pass_sha, lane_cycle_binding=binding)
    _require(len(row_ids) == 1, "stranded_lane_identity_unproven", "one native issuing registry row id")
    row_id = row_ids.pop()
    lane, fence = _lane(held.runtime, row_id), None
    if lane is None:
        task = ratchet.task_record(managed["task_ref"])
        archived = task is not None and task.get("source") == "archive"
        lane = ratchet.archived_lane_row(managed["task_ref"], managed["lane_id"]) if archived else None
        _require(
            lane is not None,
            "stranded_lane_unavailable",
            "issuing registry row, or the archived task's archived lane snapshot",
        )
    else:
        fence = dict(row_id=row_id, **{k: lane.get(k) for k in ("task_ref", "lane_id", "branch", "worktree_path",
                                                               "cycle_epoch")})
    _require(
        lane.get("id") == row_id
        and all(lane.get(k) == managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
        and lane.get("branch") == source["branch"],
        "stranded_lane_identity_mismatch",
        "issuing registry row of the managed lane",
    )
    terminal_lane = lane.get("status") in TERMINAL_LANE_STATUSES
    _require(
        (terminal_lane or abandoned)
        and type(lane.get("cycle_epoch")) is int
        and (epoch is None or lane["cycle_epoch"] >= epoch),
        "stranded_lane_live",
        "issuing lane at or after the pass binding epoch and terminal unless locally abandoned",
    )
    if abandoned and not (terminal_lane and (on_main or refused is not None)):
        _require(
            all(record.get(key) in (None, "") for record in (state, result) for key in ("job_id", "remote_job_id")),
            "stranded_remote_job",
            "local abandoned pass without a remote job in the record or result",
        )
        branch = ratchet._commit(repo, "refs/heads/" + source["branch"])
        _require(
            branch is not None and cycle._ancestry(repo, source["head_sha"], branch) == "ancestor",
            "stranded_source_not_on_main" if not on_main else "stranded_source_branch_mismatch",
            "existing source branch containing the abandoned pass head",
        )
        _require_no_live_peer(pass_path, managed)
        pass_evidence["remote_jobs"] = _stranded_remote_jobs(held.runtime.state_dir, managed, held.pass_id)
        pass_evidence["abandoned_local"] = True
    # A started transport dominates infrastructure forgiveness: the native
    # charged settlement of a non-verdict outcome (never INFRA_STOP, no refund).
    completion = _expected_completion("transport_failure")
    if row.get("completion") is not None:
        _require(
            row["completion"] == completion and row.get("outcome_class") == "verdict",
            "existing_settlement",
            "pending reservation or its own charged stranded settlement",
        )
    if refused is not None:
        # Off main only by the refused-before-model alternative: the unlanded
        # source commits stay held by git; this settles only the reservation.
        _require(
            pass_evidence.get("sha256") == refused["pass_sha256"],
            "stranded_source_not_on_main",
            "one unchanged terminal pass record for the refused-before-model proof",
        )
        pass_evidence = dict(pass_evidence, refused_before_model=refused)
    proof = dict(
        schema=_STRANDED_SCHEMA,
        dispatch_id=dispatch_id,
        charged_subject=row["subject_branch"],
        native_round=row["round"],
        kind=row["kind"],
        issued_sequence=row.get("issued_sequence"),
        managed_identity=managed,
        source=source,
        integration_ref="refs/heads/main",
        receipt_sha256=held.receipt_sha,
        transfer_sha256=_digest(receipt["token"].encode()),
        pass_evidence=pass_evidence,
        issuing_lane={k: lane.get(k) for k in _ISSUING_LANE},
        settlement_completion=completion,
        outcome_class="verdict",
    )
    return SimpleNamespace(proof=proof, receipt=receipt, lane=lane, fence=fence, pass_path=pass_path,
                           state_dir=held.runtime.state_dir, receipt_path=held.path)


def _stranded_event(repo: Path, dispatch_id: str) -> dict | None:
    path = _stranded_path(repo, dispatch_id)
    if not path.exists() and not path.is_symlink():
        return None
    record, _ = _read(path, cycle.authority(repo))
    _require(
        record.get("schema") == _STRANDED_SCHEMA
        and record.get("dispatch_id") == dispatch_id
        and record.get("observation_sha256") == _digest(_encoded(record.get("observation"))),
        "stranded_settlement_integrity",
        "immutable stranded reservation settlement intent",
    )
    return record


def _stranded_recover(request: dict, ledger: ReviewCycleLedger, repo: Path) -> LedgerDecision:
    """Preview, or settle once under the terminal-recovery locks and epoch fence (DATA-05).

    A later completion for the same dispatch meets ReviewCycleLedger.settle's
    completion fence and is refused with ledger bytes unchanged (RES-10).
    """
    dispatch_id = request["dispatch_id"]
    receipt_path = cycle.authority(repo) / "review_cycle_dispatch" / (_digest(dispatch_id.encode()) + ".json")
    if request["operation"] == "stranded_preview":
        raw = ledger.path.read_bytes()
        with _dispatch_lock(receipt_path):
            observed = _stranded(repo, ledger._decode(raw), dispatch_id)
        _require(ledger.path.read_bytes() == raw, "stale_ledger", "unchanged canonical ledger")
        return LedgerDecision(
            "preview",
            "",
            dict(
                expected_ledger_sha256=_digest(raw),
                expected_observation_sha256=_digest(_encoded(observed.proof)),
                observation=observed.proof,
                native_admission=False,
            ),
        )
    for field in ("expected_ledger_sha256", "expected_observation_sha256"):
        _require(isinstance(request.get(field), str) and _SHA.fullmatch(request[field]), "invalid_protocol", field)
    from .offload_pass_recovery import EvidenceHold as NativeHold
    from .terminal_history_repair import _epoch_fence, _lane_publication, _pass_publication

    with ExitStack() as locks:

        def apply(data):
            locks.enter_context(_dispatch_lock(receipt_path))
            hint = _stranded(repo, data, dispatch_id)
            managed = hint.proof["managed_identity"]
            locks.enter_context(_lane_publication(hint.state_dir, managed["task_ref"], managed["lane_id"]))
            locks.enter_context(_pass_publication(hint.pass_path))
            if hint.fence is not None:
                locks.enter_context(_epoch_fence(repo, SimpleNamespace(lane=hint.fence)))
            observed = _stranded(repo, data, dispatch_id)
            digest = _digest(_encoded(observed.proof))
            record = _stranded_event(repo, dispatch_id)
            row = data["rows"][dispatch_id]
            pending = row.get("completion") is None
            if record is not None:
                _require(
                    record["observation_sha256"] == digest == request["expected_observation_sha256"]
                    and record.get("ledger_sha256_before") == request["expected_ledger_sha256"],
                    "stranded_settlement_conflict",
                    "same native death evidence and intent CAS",
                )
                if pending:
                    _require(
                        _digest(ledger.path.read_bytes()) == record["ledger_sha256_before"],
                        "stale_ledger",
                        "uncommitted stranded intent's unchanged canonical ledger",
                    )
            else:
                _require(
                    _digest(ledger.path.read_bytes()) == request["expected_ledger_sha256"],
                    "stale_ledger",
                    "canonical ledger bytes from preview",
                )
                _require(digest == request["expected_observation_sha256"], "stale_observation",
                         "native death evidence from preview")
                _require(pending, "existing_settlement", "pending reservation")
                record = dict(
                    schema=_STRANDED_SCHEMA,
                    dispatch_id=dispatch_id,
                    observation=observed.proof,
                    observation_sha256=digest,
                    ledger_sha256_before=request["expected_ledger_sha256"],
                    native_admission=False,
                )
                destination = _stranded_path(repo, dispatch_id)
                destination.parent.mkdir(parents=True, exist_ok=True)
                cycle._save(destination, record)
            if pending:
                result = _SettlementInTransaction(ledger, data).settle(
                    dispatch_id, row["subject_branch"], row["kind"], observed.proof["settlement_completion"]["outcome"]
                )
                _require(result.status == "settled", "native_settlement_refused",
                         "existing charged native settlement transition")
            decision = LedgerDecision(
                "stranded_settled" if pending else "already_settled",
                "",
                dict(
                    stranded_path=str(_stranded_path(repo, dispatch_id)),
                    observation_sha256=digest,
                    charged_subject=row["subject_branch"],
                    native_round=row["round"],
                    native_admission=False,
                ),
            )
            if not pending:
                raise _Unchanged(decision)  # Preserve settled ledger bytes exactly.
            return decision

        try:
            return ledger._transaction(apply)
        except NativeHold as exc:
            raise EvidenceHold(exc.reason, getattr(exc, "needed", None) or "native publication/cycle fence") from exc


_GATE_ABANDON_SCHEMA = "workbay/gate-abandoned-no-verdict@1"
GATE_ABANDONED_OUTCOME = "gate_abandoned_no_verdict"


def _gate_abandon_path(repo: Path, dispatch_id: str) -> Path:
    return cycle.authority(repo) / "review_cycle_gate_abandonment" / (_digest(dispatch_id.encode()) + ".json")


def gate_abandon_completion(evidence: dict) -> dict:
    """The terminal completion of an abandoned, unharvested gate (Consumer Blocker #2).

    Mirrors ``ReviewCycleLedger.settle_unjudged``: ``judgment="incomplete"``
    excludes the row from completed gates, empty blockers never become a clear
    verdict, ``last_gate`` is untouched, and the VERDICT class keeps the round
    charged. No receipt, harvest or approval is minted, so a fresh gate pass is
    the only way to obtain merge judgment.
    """
    return dict(
        outcome=GATE_ABANDONED_OUTCOME,
        refusal_reason=None,
        blocking_ids=[],
        blocking_fingerprints=[],
        judgment="incomplete",
        usage="UNKNOWN",
        merge_approval=False,
        evidence=evidence,
    )


def _unharvested_gate(repo: Path, data: dict, dispatch_id: str) -> SimpleNamespace:
    """Evidence that an engine-owned gate reservation can never be harvested.

    The protected reservation (terminal-recovery identity checks) whose own pass
    record is readable under custody and terminal, or absent while its issuing
    lane is terminal; no canonical review receipt exists (that one must be
    harvested instead) and no other recovery intent claims the row. The issuer
    is the exact registry row recorded at dispatch (protected ``source_issuer``
    and/or the pass's first-publication ``lane_cycle_binding``), never a lane
    that merely shares its task and lane names (CON-11, SECD-03).
    """
    from workbay_handoff_mcp.enums import TERMINAL_LANE_STATUSES

    from .offload_pass import _terminal_pass_terminal_at
    from .review_cycle_bootstrap import _lane

    held = _reservation(repo, data, dispatch_id, allow_gate=True)
    receipt, row, managed, source = held.receipt, held.row, held.managed, held.source
    _require(row["kind"] == "gate", "gate_abandon_not_gate", "an unharvested gate reservation")
    for path, reason in (
        (_recovery_path(repo, dispatch_id), "terminal_recovery_present"),
        (_stranded_path(repo, dispatch_id), "stranded_settlement_present"),
    ):
        _require(not path.exists() and not path.is_symlink(), reason, "no other recovery intent for this gate")
    _require(
        all(isinstance(managed.get(k), str) and managed[k] for k in ("task_ref", "lane_id", "worktree_path")),
        "pass_identity_mismatch",
        "original native managed gate identity",
    )
    state_dir = held.runtime.state_dir
    review_receipt = state_dir / f"review-receipt-{held.pass_id}.json"
    _require(
        not review_receipt.exists() and not review_receipt.is_symlink(),
        "gate_harvest_available",
        "harvest the canonical review receipt instead of abandoning the gate",
    )
    row_ids, epoch = set(), None
    if "source_issuer" in receipt:
        _require(
            cycle._matches_issuer_binding(receipt["source_issuer"], managed["task_ref"], managed["lane_id"]),
            "gate_issuer_mismatch",
            "protected source issuer of the managed gate lane",
        )
        row_ids.add(receipt["source_issuer"]["row_id"])
    pass_path = state_dir / f"offload-pass-{held.pass_id}.json"
    if pass_path.exists() or pass_path.is_symlink():
        state, pass_sha = _read(pass_path, state_dir)
        _require(
            all(state.get(k) == managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
            and state.get("review_cycle_dispatch_id") == dispatch_id
            and state.get("review_cycle_subject_branch") == row["subject_branch"]
            and state.get("review_cycle") == held.decision,
            "pass_identity_mismatch",
            "native pass record of this gate reservation",
        )
        _require(_terminal_pass_terminal_at(state) is not None, "gate_pass_live", "terminal native gate pass record")
        binding = state.get("lane_cycle_binding")
        if binding is not None:
            _require(
                isinstance(binding, dict)
                and binding.get("v") == 1
                and type(binding.get("row_id")) is int
                and type(binding.get("cycle_epoch")) is int
                and all(binding.get(k) == managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
                and binding.get("branch") == source.get("branch"),
                "gate_issuer_mismatch",
                "native first-publication row/cycle binding of the gate pass",
            )
            row_ids.add(binding["row_id"])
            epoch = binding["cycle_epoch"]
        pass_evidence = dict(state="terminal", status=state.get("status"), sha256=pass_sha)
    else:
        pass_evidence = dict(state="absent")
    _require(len(row_ids) == 1, "gate_issuer_unproven", "one native issuing registry row id recorded at dispatch")
    row_id = row_ids.pop()
    lane, fence = _lane(held.runtime, row_id), None
    if lane is None:
        task = ratchet.task_record(managed["task_ref"])
        archived = task is not None and task.get("source") == "archive"
        lane = ratchet.archived_lane_row(managed["task_ref"], managed["lane_id"]) if archived else None
        _require(
            lane is not None,
            "gate_issuer_unavailable",
            "the exact issuing registry row, or the archived task's archived lane snapshot",
        )
    else:
        fence = dict(row_id=row_id, **{k: lane.get(k) for k in ("task_ref", "lane_id", "branch", "worktree_path",
                                                               "cycle_epoch")})
    _require(
        lane.get("id") == row_id
        and all(lane.get(k) == managed[k] for k in ("task_ref", "lane_id", "worktree_path"))
        and lane.get("branch") == source.get("branch"),
        "gate_issuer_mismatch",
        "exact issuing registry row identity of the managed gate lane",
    )
    # identity_seq advances on every insert or path/branch change of the row.
    issuing_lane = {k: lane.get(k) for k in ("id", "identity_seq", "task_ref", "lane_id", "branch", "worktree_path")}
    if pass_evidence["state"] == "absent":
        _require(
            lane.get("status") in TERMINAL_LANE_STATUSES
            and type(lane.get("cycle_epoch")) is int
            and (epoch is None or lane["cycle_epoch"] >= epoch),
            "gate_pass_unproven",
            "terminal gate pass record, or an absent record with its exact issuing lane terminal",
        )
        issuing_lane.update(status=lane["status"], cycle_epoch=lane["cycle_epoch"])
    pass_evidence["issuing_lane"] = issuing_lane
    evidence = dict(schema=_GATE_ABANDON_SCHEMA, receipt_sha256=held.receipt_sha, pass_evidence=pass_evidence)
    completion = gate_abandon_completion(evidence)
    if row.get("completion") is not None:
        _require(
            row["completion"] == completion and row.get("outcome_class") == "verdict",
            "existing_settlement",
            "pending gate reservation or its own abandoned settlement",
        )
    proof = dict(
        schema=_GATE_ABANDON_SCHEMA,
        dispatch_id=dispatch_id,
        charged_subject=row["subject_branch"],
        native_round=row["round"],
        kind="gate",
        issued_sequence=row.get("issued_sequence"),
        managed_identity=managed,
        receipt_sha256=held.receipt_sha,
        transfer_sha256=_digest(receipt["token"].encode()),
        pass_evidence=pass_evidence,
        settlement_completion=completion,
        outcome_class="verdict",
        merge_approval=False,
    )
    return SimpleNamespace(
        proof=proof, receipt_path=held.path, pass_path=pass_path, state_dir=state_dir, fence=fence
    )


def _gate_abandon_event(repo: Path, dispatch_id: str) -> dict | None:
    path = _gate_abandon_path(repo, dispatch_id)
    if not path.exists() and not path.is_symlink():
        return None
    record, _ = _read(path, cycle.authority(repo))
    _require(
        record.get("schema") == _GATE_ABANDON_SCHEMA
        and record.get("dispatch_id") == dispatch_id
        and record.get("observation_sha256") == _digest(_encoded(record.get("observation"))),
        "gate_abandon_integrity",
        "immutable gate abandonment intent",
    )
    return record


def _gate_token(proof: dict):
    from .custody_disposition import unharvested_gate_token

    return unharvested_gate_token(proof)


def authenticated_gate_abandonment(repo: Path, state_dir: Path, row: dict, record: dict) -> dict:
    """History authority: ``record`` is the pass of the committed, charged abandoned gate ``row``.

    A gate settled as ``gate_abandoned_no_verdict`` is history with no review
    verdict (ARCH-13). The ledger marker alone is never trusted: the immutable
    intent, its operator attestation, the committed charged completion, the
    protected reservation receipt bytes and the retained terminal pass bytes
    are all re-read, and no canonical review receipt may exist. Read-only;
    raises ``EvidenceHold`` on any gap or mismatch (SECD-03, SECD-05).
    """
    from .custody_disposition import DispositionRefused, verify_operator_attestation

    dispatch_id = row["dispatch_id"]
    intent = _gate_abandon_event(repo, dispatch_id)
    _require(intent is not None, "gate_abandon_uncommitted", "immutable gate abandonment intent")
    observation = intent["observation"]
    completion = observation.get("settlement_completion")
    evidence = completion.get("evidence") if isinstance(completion, dict) else None
    pass_evidence = observation.get("pass_evidence")
    managed = observation.get("managed_identity")
    _require(
        observation.get("schema") == _GATE_ABANDON_SCHEMA
        and observation.get("dispatch_id") == dispatch_id
        and observation.get("kind") == "gate" == row.get("kind")
        and observation.get("charged_subject") == row.get("subject_branch")
        and observation.get("native_round") == row.get("round")
        and observation.get("issued_sequence") == row.get("issued_sequence")
        and observation.get("outcome_class") == "verdict"
        and observation.get("merge_approval") is False
        and intent.get("merge_approval") is False
        and isinstance(pass_evidence, dict)
        and evidence
        == dict(schema=_GATE_ABANDON_SCHEMA, receipt_sha256=observation.get("receipt_sha256"),
                pass_evidence=pass_evidence)
        and completion == gate_abandon_completion(evidence)
        and row.get("completion") == completion
        and row.get("outcome_class") == "verdict"
        and row.get("settlement_status") == "settled",
        "gate_abandon_uncommitted",
        "canonical charged gate_abandoned_no_verdict settlement of the committed intent",
    )
    pass_id = managed.get("pass_id") if isinstance(managed, dict) else None
    _require(
        isinstance(pass_id, str)
        and _ID.fullmatch(pass_id) is not None
        and record.get("pass_id") == pass_id
        and pass_evidence.get("state") == "terminal",
        "gate_abandon_pass_mismatch",
        "the terminal pass record the abandonment settled",
    )
    _, private = _host(repo)
    _, receipt_sha = _read(private / "review_cycle_dispatch" / (_digest(dispatch_id.encode()) + ".json"), private)
    _require(receipt_sha == observation["receipt_sha256"], "gate_abandon_receipt_changed",
             "exact protected gate reservation receipt of the settlement")
    root = Path(state_dir).resolve()
    review = root / f"review-receipt-{pass_id}.json"
    _require(not review.exists() and not review.is_symlink(), "gate_harvest_available",
             "no canonical review receipt for an abandoned gate")
    state, pass_sha = _read(root / f"offload-pass-{pass_id}.json", root)
    _require(
        pass_sha == pass_evidence.get("sha256") and ratchet.review_pass_view(state) == record,
        "gate_abandon_pass_changed",
        "unchanged terminal pass bytes of the settlement",
    )
    try:
        verify_operator_attestation(
            repo, _gate_token(observation), "settle_unharvested_gate", intent["operator_attestation_sha256"]
        )
    except DispositionRefused as exc:
        raise EvidenceHold(str(exc), "operator attestation of the committed gate abandonment") from exc
    return intent


def _gate_abandon_recover(request: dict, ledger: ReviewCycleLedger, repo: Path) -> LedgerDecision:
    """settle_unharvested_gate: preview, or settle once as ``gate_abandoned_no_verdict``.

    Apply CAS-fences the canonical ledger bytes, the observation, the exact
    protected receipt SHA-256 and an operator attestation bound to the hold
    token. The evidence is re-read under the dispatch lock, the detached per-job
    completion lock, lane publication SH, pass publication EX and the exact
    issuing row's epoch fence, all held until the settled ledger is durable
    (CON-11). The intent is written before settlement. A pending intent replays
    against the exact still-pending reservation it was written for, by its
    original request or a fresh preview, even after unrelated ledger progress
    (RES-19); changed evidence or attestation conflicts. A settled replay
    preserves ledger bytes exactly. A late harvest for the same dispatch meets
    the settle completion fence and is refused (RES-10).
    """
    dispatch_id = request["dispatch_id"]
    receipt_path = cycle.authority(repo) / "review_cycle_dispatch" / (_digest(dispatch_id.encode()) + ".json")
    if request["operation"] == "gate_abandon_preview":
        raw = ledger.path.read_bytes()
        with _dispatch_lock(receipt_path):
            observed = _unharvested_gate(repo, ledger._decode(raw), dispatch_id)
        _require(ledger.path.read_bytes() == raw, "stale_ledger", "unchanged canonical ledger")
        token = _gate_token(observed.proof)
        return LedgerDecision(
            "preview",
            "",
            dict(
                expected_ledger_sha256=_digest(raw),
                expected_observation_sha256=_digest(_encoded(observed.proof)),
                expected_receipt_sha256=observed.proof["receipt_sha256"],
                hold_token=token.as_dict(),
                hold_token_sha256=token.sha256,
                observation=observed.proof,
                native_admission=False,
                merge_approval=False,
            ),
        )
    for field in (
        "expected_ledger_sha256",
        "expected_observation_sha256",
        "expected_receipt_sha256",
        "operator_attestation_sha256",
    ):
        _require(isinstance(request.get(field), str) and _SHA.fullmatch(request[field]), "invalid_protocol", field)
    from .custody_disposition import DispositionRefused, verify_operator_attestation
    from .offload_pass_recovery import EvidenceHold as NativeHold
    from .remote_job_reconcile import RemoteJobReconcileError, _locked
    from .terminal_history_repair import _epoch_fence, _lane_publication, _pass_publication

    def verify(data: dict, observed: SimpleNamespace) -> tuple[str, dict | None, dict, bool]:
        """Every request and intent CAS for one observation; writes nothing."""
        digest = _digest(_encoded(observed.proof))
        _require(
            observed.proof["receipt_sha256"] == request["expected_receipt_sha256"],
            "stale_receipt",
            "exact protected gate receipt SHA-256 from preview",
        )
        try:
            verify_operator_attestation(
                repo, _gate_token(observed.proof), "settle_unharvested_gate", request["operator_attestation_sha256"]
            )
        except DispositionRefused as exc:
            raise EvidenceHold(str(exc), "operator attestation for this exact gate hold token") from exc
        record = _gate_abandon_event(repo, dispatch_id)
        row = data["rows"][dispatch_id]
        pending = row.get("completion") is None
        current = _digest(ledger.path.read_bytes())
        if record is None:
            _require(current == request["expected_ledger_sha256"], "stale_ledger", "canonical ledger bytes from preview")
            _require(digest == request["expected_observation_sha256"], "stale_observation",
                     "gate evidence from preview")
            _require(pending, "existing_settlement", "pending gate reservation")
            return digest, None, row, pending
        # A committed intent is replayable by its original request or by a fresh
        # preview of the same gate, evidence and attestation (RES-19). Once
        # settled a replay writes nothing, so its ledger digest is only the
        # idempotency key of whichever request committed the settlement.
        _require(
            record["observation_sha256"] == digest == request["expected_observation_sha256"]
            and record.get("operator_attestation_sha256") == request["operator_attestation_sha256"]
            and (not pending or request["expected_ledger_sha256"] in {record.get("ledger_sha256_before"), current}),
            "gate_abandon_conflict",
            "same gate evidence, operator attestation and intent or current ledger CAS",
        )
        if pending:
            # Unrelated ledger progress cannot strand the intent; the target
            # reservation itself must be exactly the one the intent was written for.
            exact = (
                record["row_sha256_before"] == _digest(_encoded(row))
                if "row_sha256_before" in record
                else current == record.get("ledger_sha256_before")
            )
            _require(exact, "gate_abandon_conflict", "the exact still-pending reservation of the committed intent")
        return digest, record, row, pending

    with ExitStack() as locks:

        def apply(data):
            # Keep every producer fence until the settled ledger is durable (CON-11).
            locks.enter_context(_dispatch_lock(receipt_path))
            hint = _unharvested_gate(repo, data, dispatch_id)
            # A stale or unattested request refuses before any fence is named.
            verify(data, hint)
            managed = hint.proof["managed_identity"]
            try:
                # The detached collector's per-job completion publication lock.
                locks.enter_context(
                    _locked(hint.state_dir / "remote-jobs" / f".{dispatch_id}.completion.lock", timeout_seconds=0.0)
                )
            except RemoteJobReconcileError as exc:
                raise EvidenceHold("completion_busy", "gate detached completion publication fence") from exc
            locks.enter_context(_lane_publication(hint.state_dir, managed["task_ref"], managed["lane_id"]))
            locks.enter_context(_pass_publication(hint.pass_path))
            if hint.fence is not None:
                locks.enter_context(_epoch_fence(repo, SimpleNamespace(lane=hint.fence)))
            # Re-read pass, receipt, harvest and issuer under the fences.
            observed = _unharvested_gate(repo, data, dispatch_id)
            digest, record, row, pending = verify(data, observed)
            if record is None:
                record = dict(
                    schema=_GATE_ABANDON_SCHEMA,
                    dispatch_id=dispatch_id,
                    observation=observed.proof,
                    observation_sha256=digest,
                    ledger_sha256_before=request["expected_ledger_sha256"],
                    row_sha256_before=_digest(_encoded(row)),
                    operator_attestation_sha256=request["operator_attestation_sha256"],
                    native_admission=False,
                    merge_approval=False,
                )
                destination = _gate_abandon_path(repo, dispatch_id)
                destination.parent.mkdir(parents=True, exist_ok=True)
                cycle._save(destination, record)
            decision = LedgerDecision(
                "gate_abandoned" if pending else "already_abandoned",
                "",
                dict(
                    gate_abandon_path=str(_gate_abandon_path(repo, dispatch_id)),
                    observation_sha256=digest,
                    charged_subject=row["subject_branch"],
                    native_round=row["round"],
                    outcome=GATE_ABANDONED_OUTCOME,
                    merge_approval=False,
                    native_admission=False,
                ),
            )
            if not pending:
                raise _Unchanged(decision)  # Preserve settled ledger bytes exactly.
            # The settle_unjudged transition, with the abandonment completion.
            row.update(
                completion=observed.proof["settlement_completion"],
                outcome_class="verdict",
                settlement_status="settled",
            )
            data["sequence"] += 1
            row["settled_sequence"] = data["sequence"]
            return decision

        try:
            return ledger._transaction(apply)
        except NativeHold as exc:
            raise EvidenceHold(exc.reason, getattr(exc, "needed", None) or "native publication/cycle fence") from exc


def recover(request: dict, *, repo: Path) -> LedgerDecision:
    """Bounded local preview or CAS apply; no transport, model or admission."""
    try:
        operation, dispatch_id = request.get("operation"), request.get("dispatch_id")
        expected = {"operation", "dispatch_id"}
        source_authority = operation in {"source_preview", "source_apply"}
        if operation in {"terminal_apply", "source_apply", "stranded_apply", "gate_abandon_apply"}:
            expected |= {"expected_ledger_sha256", "expected_observation_sha256"}
        if operation == "gate_abandon_apply":
            expected |= {"expected_receipt_sha256", "operator_attestation_sha256"}
        _require(
            operation
            in {"terminal_preview", "terminal_apply", "source_preview", "source_apply", "stranded_preview",
                "stranded_apply", "gate_abandon_preview", "gate_abandon_apply"}
            and set(request) == expected
            and isinstance(dispatch_id, str)
            and bool(dispatch_id)
            and len(dispatch_id) <= 4096,
            "invalid_protocol",
            "dispatch locator and exact CAS digests only",
        )
        ledger = _ledger(repo)
        if operation in {"stranded_preview", "stranded_apply"}:
            return _stranded_recover(request, ledger, repo)
        if operation in {"gate_abandon_preview", "gate_abandon_apply"}:
            return _gate_abandon_recover(request, ledger, repo)
        if operation in {"terminal_preview", "source_preview"}:
            raw = ledger.path.read_bytes()
            with _dispatch_lock(
                cycle.authority(repo) / "review_cycle_dispatch" / (_digest(dispatch_id.encode()) + ".json")
            ):
                observed = _authenticate(repo, ledger._decode(raw), dispatch_id, source_authority=source_authority)
            _require(ledger.path.read_bytes() == raw, "stale_ledger", "unchanged canonical ledger")
            return LedgerDecision(
                "preview",
                "",
                dict(
                    expected_ledger_sha256=_digest(raw),
                    expected_observation_sha256=_digest(_encoded(observed.proof)),
                    observation=observed.proof,
                    native_admission=False,
                    OrcaDispatch=None,
                ),
            )
        for field in ("expected_ledger_sha256", "expected_observation_sha256"):
            _require(isinstance(request.get(field), str) and _SHA.fullmatch(request[field]), "invalid_protocol", field)
        from .offload_pass_recovery import EvidenceHold as NativeHold
        from .terminal_history_repair import _epoch_fence, _lane_publication, _pass_publication

        with ExitStack() as locks:

            def apply(data):
                path = cycle.authority(repo) / "review_cycle_dispatch" / (_digest(dispatch_id.encode()) + ".json")
                locks.enter_context(_dispatch_lock(path))
                hint = _authenticate(repo, data, dispatch_id, source_authority=source_authority)
                if source_authority and hint.proof.get("detached_source") is not None:
                    from .remote_job_reconcile import RemoteJobReconcileError, _locked

                    try:
                        locks.enter_context(
                            _locked(
                                hint.state_dir / "remote-jobs" / f".{dispatch_id}.completion.lock", timeout_seconds=0.0
                            )
                        )
                    except RemoteJobReconcileError as exc:
                        raise EvidenceHold("completion_busy", "original detached completion publication fence") from exc
                locks.enter_context(_lane_publication(hint.state_dir, hint.lane["task_ref"], hint.lane["lane_id"]))
                locks.enter_context(_pass_publication(hint.pass_path))
                locks.enter_context(_dispatch_lock(hint.scope_path))
                locks.enter_context(_epoch_fence(repo, SimpleNamespace(lane=hint.lane)))
                observed = _authenticate(repo, data, dispatch_id, source_authority=source_authority)
                digest = _digest(_encoded(observed.proof))
                record = _event(repo, dispatch_id)
                existed = record is not None
                if record is not None:
                    _require(
                        record["observation_sha256"] == digest == request["expected_observation_sha256"]
                        and record.get("ledger_sha256_before") == request["expected_ledger_sha256"],
                        "terminal_recovery_conflict",
                        "same original native producer observation and intent CAS",
                    )
                else:
                    _require(
                        _digest(ledger.path.read_bytes()) == request["expected_ledger_sha256"],
                        "stale_ledger",
                        "canonical ledger bytes from preview",
                    )
                    _require(
                        digest == request["expected_observation_sha256"],
                        "stale_observation",
                        "original producer bytes from preview",
                    )
                row = data["rows"][dispatch_id]
                pending = row.get("completion") is None
                if record is not None and pending:
                    _require(
                        _digest(ledger.path.read_bytes()) == record["ledger_sha256_before"],
                        "stale_ledger",
                        "uncommitted recovery intent's unchanged canonical ledger",
                    )
                if record is None:
                    record = dict(
                        schema=_SCHEMA,
                        dispatch_id=dispatch_id,
                        observation=observed.proof,
                        observation_sha256=digest,
                        ledger_sha256_before=request["expected_ledger_sha256"],
                        pending_before=pending,
                        native_admission=False,
                        OrcaDispatch=None,
                    )
                    destination = _recovery_path(repo, dispatch_id)
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    cycle._save(destination, record)
                if pending:
                    result = _SettlementInTransaction(ledger, data).settle(
                        dispatch_id,
                        row["subject_branch"],
                        row["kind"],
                        observed.proof["settlement_completion"]["outcome"],
                    )
                    _require(
                        result.status == "settled",
                        "native_settlement_refused",
                        "existing charged native settlement transition",
                    )
                response = dict(
                    recovery_path=str(_recovery_path(repo, dispatch_id)),
                    observation_sha256=digest,
                    charged_subject=row["subject_branch"],
                    native_round=row["round"],
                    native_admission=False,
                )
                status = "already_recovered" if existed and not pending else "terminal_recovered"
                decision = LedgerDecision(status, "", response)
                if not pending:
                    raise _Unchanged(decision)  # Preserve settled ledger bytes exactly.
                return decision

            try:
                return ledger._transaction(apply)
            except NativeHold as exc:
                raise EvidenceHold(
                    exc.reason, getattr(exc, "needed", None) or "native publication/cycle fence"
                ) from exc
    except EvidenceHold as exc:
        return LedgerDecision("ledger_hold", str(exc), {"required_host_evidence": exc.needed})
    except (_Hold, OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError) as exc:
        return LedgerDecision("ledger_hold", str(exc) if isinstance(exc, _Hold) else type(exc).__name__)


def validated_record(repo: Path, receipt: dict, data: dict | None = None) -> dict | None:
    """Every native consumer reopens original evidence; intent alone releases nothing."""
    dispatch_id = receipt["identity"]["dispatch_id"]
    record = _event(repo, dispatch_id)
    if record is None:
        return None
    ledger = _ledger(repo)
    data = ledger._read() if data is None else data
    observed = _authenticate(
        repo,
        data,
        dispatch_id,
        historical=record["observation"],
        source_authority=record["observation"].get("schema") == _SOURCE_SCHEMA,
    )
    _require(
        observed.receipt == receipt
        and record["observation"] == observed.proof
        and record["observation_sha256"] == _digest(_encoded(observed.proof)),
        "terminal_recovery_conflict",
        "unchanged native producer evidence referenced by original recovery",
    )
    row = data["rows"][dispatch_id]
    _require(
        row.get("completion") is not None and row.get("outcome_class") == "verdict",
        "terminal_recovery_uncommitted",
        "canonical full-charge native terminal settlement; intent alone is inert",
    )
    return record

