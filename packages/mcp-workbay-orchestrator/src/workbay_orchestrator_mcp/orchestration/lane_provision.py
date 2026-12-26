"""Provision a dispatchable lane from one manifest lane specification.

The manifest remains the source of truth. Provisioning registers the new lane,
materializes or defers its checkout, opens its row, pins routing, and publishes
a receipt. Deferred receipts are revalidated against manifest and row state.
"""

from __future__ import annotations

import copy
import errno
import fcntl
import hashlib
import json
import logging
import os
import re
import subprocess
import tempfile
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, NoReturn

from workbay_handoff_mcp.shared_write_context import assert_no_write_lock_held

from workbay_orchestrator_mcp.orchestration import worktree_root
from workbay_orchestrator_mcp.orchestration.lane_lifecycle_contracts import ContractError, ProvisionReceipt

_GIT_TIMEOUT_SECONDS = 30
_RESERVATION_TIMEOUT_SECONDS = 300.0
_RESERVATION_POLL_SECONDS = 0.05
_FULL_SHA_RE = re.compile(r"^[0-9a-f]{40}$")
_LOGGER = logging.getLogger(__name__)


class ProvisionRefused(RuntimeError):
    """Typed provision refusal with an optional durable receipt."""

    def __init__(self, *, reason: str, detail: Any, receipt: ProvisionReceipt | None = None) -> None:
        self.reason = reason
        self.detail = detail
        self.receipt = receipt
        rendered = detail if isinstance(detail, str) else repr(detail)
        super().__init__(f"{reason}: {rendered}")


@dataclass(slots=True)
class ProvisionDeps:
    """Optional call seams; omitted operations bind to production functions lazily."""

    release_row: Callable[..., bool] | None = None
    update_manifest: Callable[..., Any] | None = None
    materialize: Callable[..., Any] | None = None
    upsert_row: Callable[..., Any] | None = None
    run_git: Callable[..., subprocess.CompletedProcess[str]] | None = None
    now: Callable[[], datetime] | None = None
    check_held: Callable[..., Any] | None = None
    list_rows: Callable[[], Iterable[Mapping[str, Any]]] | None = None
    pin_routing: Callable[..., Mapping[str, Any]] | None = None
    reservation_timeout: float | None = None
    product_status: Callable[..., Mapping[str, Any]] | None = None


def _timestamp(now: Callable[[], datetime] | None) -> str:
    value = now() if now is not None else datetime.now(timezone.utc)
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    return str(value)


def _run_git_default(args: Sequence[str], *, cwd: Path | str) -> subprocess.CompletedProcess[str]:
    assert_no_write_lock_held("subprocess")
    return subprocess.run(
        ["git", *[str(arg) for arg in args]],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
        timeout=_GIT_TIMEOUT_SECONDS,
    )


def _default_rows() -> list[Mapping[str, Any]]:
    """Read every row, across task refs, for lane-id and worktree ownership checks."""
    from workbay_orchestrator_mcp.orchestration.lane_worktree import _collect_all_lanes_for_path_guard

    rows, error = _collect_all_lanes_for_path_guard()
    if rows is None or error is not None:
        raise RuntimeError(error or "cross-task worktree_lanes census failed")
    if any(not isinstance(row, Mapping) for row in rows):
        raise RuntimeError("cross-task worktree_lanes census returned a malformed row")
    return rows


def _default_upsert_row(**kwargs: Any) -> Any:
    # Deliberately local: importing lanes pulls in the database and handoff API.
    from workbay_orchestrator_mcp.lanes import upsert_worktree_lane

    return upsert_worktree_lane(**kwargs, _insert_only=True)


def _default_materialize(
    *,
    task_ref: str,
    lane_id: str,
    root: Path,
    apply: bool,
    entry: Mapping[str, Any],
    manifest: Mapping[str, Any],
    run_git: Callable[..., subprocess.CompletedProcess[str]],
) -> Any:
    from workbay_orchestrator_mcp.orchestration.lane_materialize import materialize_lane

    def get_prospective_row(_task_ref: str, _lane_id: str) -> Mapping[str, Any]:
        return {"task_ref": task_ref, "lane_id": lane_id, "worktree_path": entry["worktree_path"]}

    return materialize_lane(
        task_ref,
        lane_id,
        root=root,
        apply=apply,
        load_manifest=lambda _task_ref: manifest,
        get_row=get_prospective_row,
        run_git=run_git,
    )


def _default_pin_routing(*, root: Path, task_ref: str, lane_id: str, entry: Mapping[str, Any]) -> Mapping[str, Any]:
    from workbay_orchestrator_mcp.orchestration.lane_manifest import load_manifest
    from workbay_orchestrator_mcp.orchestration.offload_preflight import materialize_offload_lane_manifest

    routing_keys = {
        "preferred_backend": "preferred_backend",
        "preferred_model": "preferred_model",
        "preferred_reasoning_effort": "preferred_reasoning_effort",
        "preferred_speed": "preferred_speed",
        "preferred_tier": "preferred_tier",
    }
    call: dict[str, Any] = {
        "orchestrator_root": root,
        "task_ref": task_ref,
        "lane_id": lane_id,
        "worktree_path": str(entry["worktree_path"]),
        "branch": str(entry["branch"]),
    }
    for name in routing_keys:
        if name in entry:
            call[name] = entry[name]
    materialize_offload_lane_manifest(**call)
    manifest = load_manifest(task_ref, orchestrator_root=str(root))
    lane = manifest["lanes"][lane_id]
    return {
        "backend": lane.get("preferred_backend"),
        "model": lane.get("preferred_model"),
        "reasoning_effort": lane.get("preferred_reasoning_effort"),
    }


def _manifest_path(root: Path, task_ref: str) -> Path:
    return root / "config" / "lane-orchestration" / f"{task_ref}.json"


def _receipt_path(root: Path, task_ref: str, lane_id: str) -> Path:
    if (
        not task_ref.strip()
        or not lane_id.strip()
        or Path(task_ref).name != task_ref
        or Path(lane_id).name != lane_id
        or task_ref in {".", ".."}
        or lane_id in {".", ".."}
    ):
        raise ProvisionRefused(reason="invalid_identity", detail="task_ref and lane_id must be path components")
    return root / ".task-state" / "lane-provision" / task_ref / f"{lane_id}.json"


def _branch_exists_on_disk(root: Path, branch: str) -> bool:
    try:
        proc = _run_git_default(["show-ref", "--verify", "--quiet", f"refs/heads/{branch}"], cwd=root)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0


def _worktree_exists(path: str) -> bool:
    worktree = Path(path).expanduser()
    if not worktree.is_dir():
        return False
    git_marker = worktree / ".git"
    if git_marker.is_dir():
        return True
    if not git_marker.is_file():
        return False
    try:
        line = git_marker.read_text(encoding="utf-8").strip()
    except OSError:
        return False
    if not line.startswith("gitdir:"):
        return False
    admin = Path(line.partition(":")[2].strip()).expanduser()
    if not admin.is_absolute():
        admin = worktree / admin
    return admin.is_dir()


def _registered_worktree_branch(root: Path, path: str) -> str | None:
    """Return the checked-out branch for this registered worktree path."""
    try:
        target = Path(path).expanduser().resolve()
        listing = _run_git_default(["worktree", "list", "--porcelain"], cwd=root)
    except (OSError, RuntimeError, subprocess.TimeoutExpired):
        return None
    if listing.returncode != 0:
        return None
    for block in listing.stdout.split("\n\n"):
        fields = block.splitlines()
        worktree = next((line.removeprefix("worktree ") for line in fields if line.startswith("worktree ")), None)
        if worktree is None:
            continue
        try:
            if Path(worktree).expanduser().resolve() != target:
                continue
        except (OSError, RuntimeError):
            continue
        branch = next((line.removeprefix("branch refs/heads/") for line in fields if line.startswith("branch ")), None)
        return branch if branch and not branch.startswith("refs/") else None
    return None


def _deferred_checkout_is_compatible(root: Path, worktree_path: str, branch: str) -> bool:
    from workbay_orchestrator_mcp.orchestration.lane_worktree import _is_empty_directory

    target = Path(worktree_path).expanduser()
    try:
        target.lstat()
        return _is_empty_directory(target) or (
            _worktree_exists(worktree_path) and _registered_worktree_branch(root, worktree_path) == branch
        )
    except FileNotFoundError:
        return True
    except OSError:
        return False


def _read_provisioned_receipt(path: Path) -> ProvisionReceipt | None:
    try:
        receipt = ProvisionReceipt.from_json(path.read_text(encoding="utf-8"))
    except (ContractError, json.JSONDecodeError, UnicodeDecodeError, TypeError, ValueError) as exc:
        _LOGGER.warning("ignoring malformed lane provision receipt at %s: %s", path, exc)
        return None
    except (OSError, KeyError, RuntimeError):
        return None
    return receipt if receipt.stage == "provisioned" else None


def _existing_receipt(path: Path, *, root: Path) -> ProvisionReceipt | None:
    receipt = _read_provisioned_receipt(path)
    if (
        receipt is not None
        and receipt.extras.get("deferred_worktree") is not True
        and _worktree_exists(receipt.worktree_path)
        and _branch_exists_on_disk(root, receipt.branch)
        and _registered_worktree_branch(root, receipt.worktree_path) == receipt.branch
    ):
        return receipt
    return None


@contextmanager
def _reserve_task_manifest(root: Path, manifest_file: Path, *, timeout: float | None = None):
    """Serialize applying provisions on one task manifest, registration through compensation.

    Acquire this reservation before ``_reserve_worktree_path`` and any transient
    ``manifest_write_lock``. The manifest lock covers each publication and the
    snapshots needed to compensate a failed publication.
    """
    from workbay_orchestrator_mcp.orchestration.lane_manifest import _manifest_lock_depths

    held = sorted(key for key, depth in _manifest_lock_depths().items() if depth > 0)
    if held:
        raise RuntimeError(f"lane provision manifest reservation must precede manifest_write_lock; held: {held}")
    resolved = str(manifest_file.expanduser().resolve())
    lock_name = hashlib.sha256(resolved.encode("utf-8")).hexdigest() + ".lock"
    lock_path = root / ".task-state" / "lane-provision" / "manifest-locks" / lock_name
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    assert_no_write_lock_held("lane provision manifest reservation")
    timeout_seconds = _RESERVATION_TIMEOUT_SECONDS if timeout is None else max(0.0, float(timeout))
    deadline = time.monotonic() + timeout_seconds
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError as exc:
                if exc.errno not in (errno.EAGAIN, errno.EWOULDBLOCK):
                    raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ProvisionRefused(
                    reason="provision_reservation_timeout",
                    detail={"manifest": resolved, "lock_path": str(lock_path), "timeout_seconds": timeout_seconds},
                )
            time.sleep(min(_RESERVATION_POLL_SECONDS, remaining))
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


@contextmanager
def _reserve_worktree_path(root: Path, worktree_path: str):
    """Serialize owner checks through row upsert for one resolved path."""
    resolved = str(Path(worktree_path).expanduser().resolve())
    lock_name = hashlib.sha256(resolved.encode("utf-8")).hexdigest() + ".lock"
    lock_path = root / ".task-state" / "lane-provision" / "path-locks" / lock_name
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    assert_no_write_lock_held("lane provision path lock")
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def _load_manifest(path: Path, *, validate: bool = True) -> dict[str, Any]:
    from workbay_orchestrator_mcp.orchestration.lane_manifest import validate_manifest

    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ProvisionRefused(reason="manifest_missing", detail=str(exc)) from exc
    except (OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ProvisionRefused(reason="manifest_read_failed", detail=str(exc)) from exc
    if not isinstance(value, dict):
        raise ProvisionRefused(reason="manifest_invalid", detail="lane manifest must be a JSON object")
    if not validate:
        return value
    try:
        return validate_manifest(value, path)
    except Exception as exc:  # noqa: BLE001 — malformed manifest errors are always typed
        raise ProvisionRefused(reason="manifest_invalid", detail=str(exc)) from exc


def _full_sha(proc: subprocess.CompletedProcess[str]) -> str | None:
    if proc.returncode != 0:
        return None
    value = (proc.stdout or "").strip().splitlines()
    candidate = value[0].strip() if value else ""
    return candidate if _FULL_SHA_RE.fullmatch(candidate) else None


def _invoke_git(
    run_git: Callable[..., subprocess.CompletedProcess[str]], args: Sequence[str], *, root: Path, reason: str
) -> subprocess.CompletedProcess[str]:
    try:
        return run_git(args, cwd=root)
    except subprocess.TimeoutExpired as exc:
        raise ProvisionRefused(reason=f"{reason}_timeout", detail=str(exc)) from exc
    except OSError as exc:
        raise ProvisionRefused(reason=f"{reason}_failed", detail=str(exc)) from exc


def _expand_worktree_path(raw: str, *, root: Path) -> str:
    expanded = worktree_root.expand_lane_path(raw, orchestrator_root=root).strip()
    path = Path(expanded).expanduser()
    if not path.is_absolute():
        path = root / path
    return str(path.resolve())


def _declared_lineage(lane_spec: Mapping[str, Any], task_ref: str, manifest: Mapping[str, Any]) -> list[dict[str, Any]]:
    lineage = []
    lanes = manifest.get("lanes", {})
    for relation in ("reviews", "fixes"):
        targets = lane_spec.get(relation, [])
        if not isinstance(targets, list):
            raise ProvisionRefused(reason="invalid_lane_spec", detail=f"{relation} must be a list of lane IDs")
        for target in targets:
            if not isinstance(target, str) or not target or not isinstance(lanes, Mapping) or target not in lanes:
                raise ProvisionRefused(
                    reason="invalid_lane_spec", detail=f"{relation} target {target!r} is absent from task {task_ref}"
                )
            edge = {"relation": relation, "target": {"kind": "lane", "task_ref": task_ref, "lane_id": target}}
            if edge not in lineage:
                lineage.append(edge)
    return lineage


def _prepare_entry(
    *,
    lane_spec: Mapping[str, Any],
    lane_id: str,
    task_ref: str,
    root: Path,
    lane_kind: str,
    base_sha: str,
    review_of: str | None,
    review_subject: dict[str, str] | None,
    manifest: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    entry = copy.deepcopy(dict(lane_spec))
    entry["lineage"] = _declared_lineage(entry, task_ref, manifest or {})
    entry["branch"] = str(entry.get("branch") or f"codex/{task_ref}-{lane_id}").strip()
    if not entry["branch"]:
        raise ProvisionRefused(reason="invalid_branch", detail="lane spec branch must be non-empty")
    entry["worktree_path"] = _expand_worktree_path(
        str(entry.get("worktree_path") or f"{{orchestrator_root}}-{task_ref}-{lane_id}"), root=root
    )
    for field_name in ("owned_paths", "test_commands"):
        values = entry.get(field_name)
        if values is None:
            entry[field_name] = []
        elif not isinstance(values, list):
            raise ProvisionRefused(reason="invalid_lane_spec", detail=f"{field_name} must be a list")
    _validate_test_command(entry)
    entry["base_sha"] = base_sha
    entry["lane_kind"] = lane_kind
    if lane_kind == "review":
        if review_subject is None:
            raise ProvisionRefused(reason="review_subject_underivable", detail="review subject could not be derived")
        entry["review_subject"] = dict(review_subject)
        entry["review_of"] = review_of
    else:
        entry.pop("review_subject", None)
        entry.pop("review_of", None)
    return entry


def _replace_values(values: Any, old: str, new: str) -> Any:
    if isinstance(values, list):
        return [new if item == old else item for item in values]
    return values


def _rewrite_relation(mapping: dict[str, Any], *, old: str, new: str) -> None:
    rebuilt: dict[str, Any] = {}
    for key, values in mapping.items():
        target = new if key == old else key
        rewritten = _replace_values(values, old, new)
        if target in rebuilt and isinstance(rebuilt[target], list) and isinstance(rewritten, list):
            rebuilt[target].extend(item for item in rewritten if item not in rebuilt[target])
        else:
            rebuilt[target] = rewritten
    mapping.clear()
    mapping.update(rebuilt)


def _record_supersedes_declaration(
    entry: dict[str, Any],
    *,
    predecessor: str,
    predecessor_entry: Mapping[str, Any],
    root: Path | None,
    run_git: Callable[..., subprocess.CompletedProcess[str]] | None,
) -> None:
    """Write the predecessor identity and its declaration-time branch tip."""
    entry["supersedes"] = [predecessor]
    branch = predecessor_entry.get("branch")
    if not isinstance(branch, str) or not branch.strip():
        entry.pop("supersedes_tips", None)
        entry["supersedes_unbound"] = {predecessor: "predecessor_branch_missing"}
        return
    if root is None:
        entry.pop("supersedes_tips", None)
        entry["supersedes_unbound"] = {predecessor: "declaration_root_missing"}
        return

    branch_name = branch.removeprefix("refs/heads/")
    ref = f"refs/heads/{branch_name}"
    command = ["for-each-ref", "--format=%(refname) %(objectname)", ref]
    proc = _invoke_git(run_git or _run_git_default, command, root=root, reason="superseded_branch")
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "predecessor branch tip could not be read").strip()
        raise ProvisionRefused(reason="superseded_branch_unreadable", detail=detail)

    exact_refs = [line.split() for line in proc.stdout.splitlines() if line.split() and line.split()[0] == ref]
    if not exact_refs:
        entry.pop("supersedes_tips", None)
        entry["supersedes_unbound"] = {predecessor: "predecessor_ref_absent"}
        return
    if len(exact_refs) != 1 or len(exact_refs[0]) != 2 or not _FULL_SHA_RE.fullmatch(exact_refs[0][1]):
        raise ProvisionRefused(
            reason="superseded_branch_unreadable", detail="predecessor branch did not resolve to a full SHA"
        )
    entry["supersedes_tips"] = {predecessor: exact_refs[0][1]}
    entry.pop("supersedes_unbound", None)


@dataclass(slots=True)
class _ConflictDelta:
    # Original position/pair and the replacement, or None for a dropped pair.
    edge_changes: list[tuple[int, Any, list[str] | None]] = field(default_factory=list)
    colour_written: bool = False
    colour_added: bool = False
    colour_value: Any = None


def _rewrite_conflicts(manifest: dict[str, Any], *, old: str, new: str) -> _ConflictDelta:
    """Transfer conflict declarations, preserving order and undirected uniqueness."""
    delta = _ConflictDelta()
    edges = manifest.get("conflict_edges")
    if isinstance(edges, list):
        rewritten: list[Any] = []
        seen: set[frozenset[str]] = set()
        for index, edge in enumerate(edges):
            if (
                not isinstance(edge, (list, tuple))
                or len(edge) != 2
                or not all(isinstance(endpoint, str) and endpoint for endpoint in edge)
            ):
                # Leave malformed declarations for manifest validation to refuse.
                rewritten.append(edge)
                continue
            pair = [new if endpoint == old else endpoint for endpoint in edge]
            key = frozenset(pair)
            if len(key) == 1 or key in seen:
                delta.edge_changes.append((index, copy.deepcopy(edge), None))
                continue
            seen.add(key)
            rewritten.append(pair)
            if pair != edge:
                delta.edge_changes.append((index, copy.deepcopy(edge), list(pair)))
        manifest["conflict_edges"] = rewritten
    colours = manifest.get("colour_classes")
    if isinstance(colours, dict) and old in colours:
        delta.colour_written = True
        delta.colour_added = new not in colours
        delta.colour_value = copy.deepcopy(colours[old])
        colours[new] = colours[old]
    return delta


def _restore_conflicts(
    manifest: dict[str, Any], *, snapshot: Mapping[str, Any], lane_id: str, delta: _ConflictDelta
) -> None:
    """Compensate only this insertion's edits against the current graph."""
    edges = manifest.get("conflict_edges")
    original_edges = snapshot.get("conflict_edges")
    if "conflict_edges" not in manifest and isinstance(original_edges, list) and delta.edge_changes:
        edges = manifest["conflict_edges"] = []
    if isinstance(edges, list) and isinstance(original_edges, list):
        for _, _, added in delta.edge_changes:
            if added is not None and added in edges:
                edges.remove(added)
        for index, removed, _ in delta.edge_changes:
            # Restore multiplicity as well as order when normalization dropped
            # duplicate declarations, without duplicating a restored pair.
            occurrences = original_edges[: index + 1].count(removed)
            if edges.count(removed) < occurrences:
                edges.insert(min(index, len(edges)), copy.deepcopy(removed))

    colours = manifest.get("colour_classes")
    if (
        delta.colour_written
        and isinstance(colours, dict)
        and lane_id in colours
        and colours[lane_id] == delta.colour_value
    ):
        if delta.colour_added:
            colours.pop(lane_id)
        else:
            colours[lane_id] = copy.deepcopy(snapshot["colour_classes"][lane_id])


def _insert_lane(
    manifest: dict[str, Any],
    *,
    lane_id: str,
    entry: dict[str, Any],
    supersedes: str | None,
    stamp: str,
    root: Path | None = None,
    run_git: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> _ConflictDelta:
    lanes = manifest.get("lanes")
    if not isinstance(lanes, dict):
        raise ProvisionRefused(reason="manifest_invalid", detail="lane manifest lanes must be an object")
    if lane_id in lanes:
        raise ProvisionRefused(reason="lane_id_reused", detail=f"lane id {lane_id!r} already exists in manifest")
    # Recheck under the manifest's atomic update, before any materialization.
    _declared_lineage(entry, str(manifest.get("task_ref") or ""), manifest)
    if supersedes is not None:
        previous = lanes.get(supersedes)
        if not isinstance(previous, dict):
            raise ProvisionRefused(reason="superseded_lane_missing", detail=f"lane {supersedes!r} is missing")
        _record_supersedes_declaration(
            entry,
            predecessor=supersedes,
            predecessor_entry=previous,
            root=root,
            run_git=run_git,
        )
        previous["owned_paths"] = []
        previous["commit_paths"] = []
        previous["retired"] = {"reason": f"superseded_by:{lane_id}", "at": stamp}
    lanes[lane_id] = entry

    merge_order = manifest.setdefault("merge_order", [])
    if not isinstance(merge_order, list):
        raise ProvisionRefused(reason="manifest_invalid", detail="lane manifest merge_order must be a list")
    if supersedes is not None and supersedes in merge_order:
        manifest["merge_order"] = [lane_id if value == supersedes else value for value in merge_order]
    elif lane_id not in merge_order:
        merge_order.append(lane_id)

    downstream = manifest.setdefault("downstream", {})
    if not isinstance(downstream, dict):
        raise ProvisionRefused(reason="manifest_invalid", detail="lane manifest downstream must be an object")
    depends_on = manifest.setdefault("depends_on", {})
    if not isinstance(depends_on, dict):
        raise ProvisionRefused(reason="manifest_invalid", detail="lane manifest depends_on must be an object")
    conflict_delta = _ConflictDelta()
    if supersedes is not None:
        _rewrite_relation(downstream, old=supersedes, new=lane_id)
        _rewrite_relation(depends_on, old=supersedes, new=lane_id)
        conflict_delta = _rewrite_conflicts(manifest, old=supersedes, new=lane_id)
    downstream.setdefault(lane_id, [])
    depends_on.setdefault(lane_id, [])
    return conflict_delta


def _restore_relation(current: dict[str, Any], original: Mapping[str, Any], *, old: str | None, new: str) -> None:
    """Reverse this call's relation edits while retaining unrelated current entries."""
    original_keys = list(original)
    restored: dict[str, Any] = {}
    for original_key in original_keys:
        current_key = new if old is not None and original_key == old else original_key
        if current_key not in current:
            restored[original_key] = copy.deepcopy(original[original_key])
            continue
        values = copy.deepcopy(current[current_key])
        if old is not None and isinstance(values, list) and isinstance(original[original_key], list):
            remaining = original[original_key].count(old)
            for index, value in enumerate(values):
                if value == new and remaining:
                    values[index] = old
                    remaining -= 1
        restored[original_key] = values
    for key, values in current.items():
        if key == new:
            continue
        if key not in restored:
            restored[key] = copy.deepcopy(values)
    current.clear()
    current.update(restored)


def _rollback_manifest(
    manifest: dict[str, Any],
    *,
    lane_id: str,
    supersedes: str | None,
    snapshot: Mapping[str, Any],
    inserted: Mapping[str, Any],
    conflict_delta: _ConflictDelta,
) -> None:
    lanes = manifest.get("lanes")
    if not isinstance(lanes, dict):
        raise RuntimeError("cannot roll back lane provisioning: manifest lanes is not an object")
    current_lane = lanes.get(lane_id)
    if (
        not isinstance(current_lane, Mapping)
        or current_lane.get("branch") != inserted.get("branch")
        or current_lane.get("worktree_path") != inserted.get("worktree_path")
    ):
        raise RuntimeError(f"cannot roll back lane provisioning: inserted lane {lane_id!r} changed")
    lanes.pop(lane_id)
    if supersedes is not None:
        original_lanes = snapshot.get("lanes")
        old_before = original_lanes.get(supersedes) if isinstance(original_lanes, Mapping) else None
        old_after = lanes.get(supersedes)
        if isinstance(old_before, Mapping) and isinstance(old_after, dict):
            for field_name in ("owned_paths", "commit_paths", "retired"):
                if field_name in old_before:
                    old_after[field_name] = copy.deepcopy(old_before[field_name])
                else:
                    old_after.pop(field_name, None)

    original_order = snapshot.get("merge_order")
    order = manifest.get("merge_order")
    if isinstance(original_order, list) and isinstance(order, list):
        if supersedes is not None and supersedes in original_order:
            result = list(order)
            replaced = False
            for index, value in enumerate(result):
                if value == lane_id and not replaced:
                    result[index] = supersedes
                    replaced = True
            manifest["merge_order"] = result
        else:
            manifest["merge_order"] = [value for value in order if value != lane_id]

    for relation_name in ("downstream", "depends_on"):
        current = manifest.get(relation_name)
        original = snapshot.get(relation_name)
        if isinstance(current, dict) and isinstance(original, Mapping):
            _restore_relation(current, original, old=supersedes, new=lane_id)
        elif isinstance(current, dict):
            current.pop(lane_id, None)

    _restore_conflicts(manifest, snapshot=snapshot, lane_id=lane_id, delta=conflict_delta)


def _row_id(row: Mapping[str, Any]) -> Any:
    return row.get("id", row.get("row_id", row.get("lane_row_id")))


def _path_equal(left: str, right: str, *, root: Path) -> bool:
    try:
        left_path = Path(left).expanduser()
        if not left_path.is_absolute():
            left_path = root / left_path
        return left_path.resolve() == Path(right).expanduser().resolve()
    except (OSError, RuntimeError, ValueError):
        return False


def _row_payload(
    *, task_ref: str, lane_id: str, entry: Mapping[str, Any], lane_kind: str, review_subject: Mapping[str, str] | None
) -> dict[str, Any]:
    test_commands = entry.get("test_commands")
    test_cmd = entry.get("test_cmd")
    if test_cmd is None and isinstance(test_commands, list) and test_commands:
        test_cmd = test_commands[0]
    payload: dict[str, Any] = {
        "task_ref": task_ref,
        "lane_id": lane_id,
        "worktree_path": entry["worktree_path"],
        "branch": entry["branch"],
        "title": entry.get("title"),
        "objective": entry.get("objective"),
        "owner_agent": entry.get("owner_agent"),
        "model": entry.get("model", entry.get("preferred_model")),
        "backend": entry.get("backend", entry.get("preferred_backend")),
        "reasoning_effort": entry.get("reasoning_effort", entry.get("preferred_reasoning_effort")),
        "speed": entry.get("speed", entry.get("preferred_speed")),
        "tier": entry.get("tier", entry.get("preferred_tier")),
        "test_cmd": test_cmd,
        "lane_kind": lane_kind,
        "status": "planned",
    }
    if review_subject is not None:
        payload["review_base_ref"] = review_subject["base_ref"]
        payload["review_tip_ref"] = review_subject["tip_ref"]
        payload["update_review_subject"] = True
        notes = entry.get("notes")
        if isinstance(notes, str):
            try:
                decoded = json.loads(notes)
            except json.JSONDecodeError:
                decoded = None
            envelope = dict(decoded) if isinstance(decoded, dict) else {"prose": notes}
        elif isinstance(notes, Mapping):
            envelope = dict(notes)
        else:
            envelope = {}
        envelope["review_subject"] = dict(review_subject)
        payload["notes"] = json.dumps(envelope, sort_keys=True)
    return payload


def _receipt(
    *,
    task_ref: str,
    lane_id: str,
    branch: str,
    worktree_path: str,
    base_ref: str,
    base_sha: str,
    lane_kind: str,
    review_subject: dict[str, str] | None,
    supersedes: str | None,
    routing: Mapping[str, Any] | None,
    manifest_sha: str,
    stage: str,
    refusal_reason: str | None,
    actions: list[str],
    now: Callable[[], datetime] | None,
    extras: Mapping[str, Any] | None = None,
) -> ProvisionReceipt:
    return ProvisionReceipt(
        task_ref=task_ref,
        lane_id=lane_id,
        branch=branch,
        worktree_path=worktree_path,
        base_ref=base_ref,
        base_sha=base_sha,
        lane_kind=lane_kind,
        review_subject=dict(review_subject) if review_subject is not None else None,
        supersedes=supersedes,
        routing=dict(routing or {}),
        manifest_sha256_after=manifest_sha,
        stage=stage,
        refusal_reason=refusal_reason,
        actions=actions,
        created_at=_timestamp(now),
        extras=dict(extras or {}),
    )


def _write_receipt(path: Path, receipt: ProvisionReceipt) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(receipt.to_json())
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_name, path)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise


def _manifest_digest(path: Path) -> str:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return ""


def _collision_reason(exc: BaseException) -> str:
    return "owned_path_collision" if "owned_paths collision" in str(exc).lower() else "manifest_update_failed"


def _materialization_actions(actions: list[str], materialized: Any) -> list[str]:
    result = list(actions)
    if "defer_branch_and_worktree" in result:
        return result
    branch_outcome = str(getattr(materialized, "branch_outcome", "planned"))
    worktree_outcome = str(getattr(materialized, "worktree_outcome", "planned"))
    if branch_outcome not in {"planned", "created"}:
        result[result.index("materialize_branch")] = "verify_branch"
    if worktree_outcome not in {"planned", "created"}:
        result[result.index("ensure_worktree")] = "verify_worktree"
    return result


@dataclass(slots=True)
class _ProvisionPlan:
    task_ref: str
    lane_id: str
    root: Path
    manifest_file: Path
    receipt_file: Path
    base_ref: str
    base_sha: str
    lane_kind: str
    review_subject: dict[str, str] | None
    supersedes: str | None
    entry: dict[str, Any]
    requested_entry: dict[str, Any]
    manifest_before: dict[str, Any]
    actions: list[str]
    now: Callable[[], datetime] | None
    defer_worktree: bool = False
    simulated_manifest: dict[str, Any] | None = None
    rollback_snapshot: dict[str, Any] | None = None
    rollback_before_bytes: bytes = b""
    rollback_published_bytes: bytes = b""
    rollback_inserted_entry: dict[str, Any] = field(default_factory=dict)
    conflict_delta: _ConflictDelta = field(default_factory=_ConflictDelta)
    registered: bool = False
    resuming: bool = False
    # Superseding an unlanded predecessor: the branch starts here, base_sha is its merge-base with integration.
    creation_sha: str | None = None
    row_exists: bool = False
    row_inserted_by_attempt: bool = False
    inserted_row_snapshot: Mapping[str, Any] | None = None

    @property
    def branch(self) -> str:
        return str(self.entry["branch"])

    @property
    def worktree_path(self) -> str:
        return str(self.entry["worktree_path"])


def _validate_request(lane_spec: Mapping[str, Any], lane_kind: str) -> None:
    if not isinstance(lane_spec, Mapping):
        raise ProvisionRefused(reason="invalid_lane_spec", detail="lane_spec must be a mapping")
    if lane_kind not in {"implement", "review"}:
        raise ProvisionRefused(reason="invalid_lane_kind", detail=f"unsupported lane_kind {lane_kind!r}")


def _validate_test_command(entry: Mapping[str, Any]) -> None:
    test_cmd = entry.get("test_cmd")
    test_commands = entry.get("test_commands")
    if test_cmd is None and isinstance(test_commands, list) and test_commands:
        test_cmd = test_commands[0]
    try:
        from workbay_orchestrator_mcp.orchestration.lane_test_cmd import classify_test_cmd

        classify_test_cmd(test_cmd)
    except (TypeError, ValueError) as exc:
        raise ProvisionRefused(reason="invalid_test_cmd", detail=str(exc)) from exc


def _check_provision_hold(task_ref: str, root: Path, deps: ProvisionDeps, *, apply: bool) -> None:
    checker = deps.check_held
    if checker is None and apply:
        # Resolve the real coordination store lazily to keep provision imports
        # independent of the coordination CLI and to bind holds to the primary
        # checkout resolved by provision_lane.
        from workbay_orchestrator_mcp.orchestration.coordination import check_held as coordination_check_held

        def checker(*, resource: str) -> Any:
            return coordination_check_held(root, resource=resource)

    if checker is None:
        # Preview must not create the coordination directory or lock, recover a
        # journal in place, or persist expiry events. Read the durable snapshot
        # directly and treat expired records as inactive without changing them.
        from workbay_orchestrator_mcp.orchestration import coordination

        def checker(*, resource: str) -> Any:
            state_dir = root / coordination._STATE_PATH
            journal = coordination._load_journal(state_dir)
            state = journal["state"] if journal is not None else coordination._load_state(state_dir)
            record = coordination._active_record(state, resource, time.time())
            return None if record is None else coordination._held_view(record)

    try:
        held = checker(resource=f"lane.provision:{task_ref}")
    except Exception as exc:  # noqa: BLE001 — hold lookup must fail closed before any writes
        reason = "hold_state_unreadable" if deps.check_held is None else "hold_check_failed"
        raise ProvisionRefused(reason=reason, detail=str(exc)) from exc
    if held is not None:
        raise ProvisionRefused(reason="held_by", detail=held)


def _resolve_base_sha(root: Path, base_ref: str, run_git: Callable[..., Any]) -> str:
    base_proc = _invoke_git(run_git, ["rev-parse", "--verify", f"{base_ref}^{{commit}}"], root=root, reason="base_ref")
    base_sha = _full_sha(base_proc)
    if base_sha is None:
        detail = (base_proc.stderr or base_proc.stdout or "base_ref did not resolve to a full commit SHA").strip()
        raise ProvisionRefused(reason="base_ref_unresolvable", detail=detail)
    return base_sha


def _superseding_base(
    root: Path, base_sha: str, manifest: Mapping[str, Any], run_git: Callable[..., Any]
) -> str:
    """The recorded base of a successor cut from ``base_sha``: itself on integration, else its one merge-base.

    No merge-base, several merge-bases or a Git failure refuse with a typed reason; nothing is guessed.
    """
    from workbay_orchestrator_mcp.orchestration.review_ratchet import _manifest_integration

    integration = f"refs/heads/{_manifest_integration(dict(manifest))}"
    probe = _invoke_git(run_git, ["merge-base", "--is-ancestor", base_sha, integration], root=root,
                        reason="superseding_base")
    if probe.returncode == 0:
        return base_sha
    if probe.returncode != 1:
        detail = (probe.stderr or probe.stdout or f"ancestry of {base_sha} on {integration} unknown").strip()
        raise ProvisionRefused(reason="superseding_base_unresolvable", detail=detail)
    merge_proc = _invoke_git(run_git, ["merge-base", "--all", base_sha, integration], root=root,
                             reason="superseding_base")
    bases = (merge_proc.stdout or "").split()
    if merge_proc.returncode == 1 and not bases:
        raise ProvisionRefused(
            reason="superseding_base_no_merge_base", detail=f"{base_sha} shares no history with {integration}"
        )
    if merge_proc.returncode != 0:
        detail = (merge_proc.stderr or merge_proc.stdout or "merge-base failed").strip()
        raise ProvisionRefused(reason="superseding_base_unresolvable", detail=detail)
    if len(bases) != 1:
        raise ProvisionRefused(
            reason="superseding_base_ambiguous", detail=f"{base_sha} has {len(bases)} merge-bases with {integration}"
        )
    if not re.fullmatch(r"[0-9a-f]{40}", bases[0]):
        raise ProvisionRefused(reason="superseding_base_unresolvable", detail=f"merge-base {bases[0]!r} is not a SHA")
    return bases[0]


def _derive_review_subject(
    root: Path, base_ref: str, review_of: str | None, lane_kind: str, run_git: Callable[..., Any]
) -> dict[str, str] | None:
    if lane_kind != "review":
        return None
    if not review_of:
        raise ProvisionRefused(reason="review_subject_underivable", detail="review lane requires review_of")
    merge_proc = _invoke_git(run_git, ["merge-base", review_of, base_ref], root=root, reason="review_subject")
    tip_proc = _invoke_git(
        run_git, ["rev-parse", "--verify", f"{review_of}^{{commit}}"], root=root, reason="review_subject"
    )
    merge_sha = _full_sha(merge_proc)
    tip_sha = _full_sha(tip_proc)
    if merge_sha is None or tip_sha is None:
        detail = (
            merge_proc.stderr or tip_proc.stderr or "review base or tip did not resolve to a full commit SHA"
        ).strip()
        raise ProvisionRefused(reason="review_subject_underivable", detail=detail)
    return {"base_ref": merge_sha, "tip_ref": tip_sha}


def _build_plan(
    *,
    task_ref: str,
    lane_id: str,
    lane_spec: Mapping[str, Any],
    base_ref: str,
    root: Path,
    receipt_file: Path,
    supersedes: str | None,
    lane_kind: str,
    review_of: str | None,
    deps: ProvisionDeps,
    apply: bool,
    defer_worktree: bool = False,
) -> _ProvisionPlan:
    _validate_test_command(lane_spec)
    _check_provision_hold(task_ref, root, deps, apply=apply)
    manifest_file = _manifest_path(root, task_ref)
    manifest_before = _load_manifest(manifest_file, validate=supersedes is None)
    run_git = deps.run_git or _run_git_default
    base_sha = _resolve_base_sha(root, base_ref, run_git)
    creation_sha = None
    if supersedes is not None and lane_kind == "implement":
        recorded = _superseding_base(root, base_sha, manifest_before, run_git)
        if recorded != base_sha:
            if defer_worktree:
                # A deferred checkout is created later from the manifest base_sha alone.
                raise ProvisionRefused(
                    reason="superseding_base_not_deferrable",
                    detail=f"{base_ref} is not on integration; the successor branch must be created now",
                )
            creation_sha, base_sha = base_sha, recorded
    review_subject = _derive_review_subject(root, base_ref, review_of, lane_kind, run_git)
    entry = _prepare_entry(
        lane_spec=lane_spec,
        lane_id=lane_id,
        task_ref=task_ref,
        root=root,
        lane_kind=lane_kind,
        base_sha=base_sha,
        review_of=review_of,
        review_subject=review_subject,
        manifest=manifest_before,
    )
    worktree_actions = ["defer_branch_and_worktree"] if defer_worktree else ["materialize_branch", "ensure_worktree"]
    actions = [
        "register_manifest_lane",
        *worktree_actions,
        "upsert_worktree_lane",
        "pin_routing",
        "write_receipt",
    ]
    if supersedes is not None:
        actions.insert(1, f"retire_and_repoint:{supersedes}")
    return _ProvisionPlan(
        task_ref=task_ref,
        lane_id=lane_id,
        root=root,
        manifest_file=manifest_file,
        receipt_file=receipt_file,
        base_ref=base_ref,
        base_sha=base_sha,
        lane_kind=lane_kind,
        review_subject=review_subject,
        supersedes=supersedes,
        entry=entry,
        requested_entry=copy.deepcopy(entry),
        manifest_before=manifest_before,
        actions=actions,
        now=deps.now,
        defer_worktree=defer_worktree,
        creation_sha=creation_sha,
    )


def _read_owner_rows(deps: ProvisionDeps, plan: _ProvisionPlan) -> list[Mapping[str, Any]]:
    try:
        rows = list((deps.list_rows or _default_rows)())
    except Exception as exc:  # noqa: BLE001 — ownership census must fail closed
        raise ProvisionRefused(reason="worktree_owner_lookup_failed", detail=str(exc)) from exc
    if any(not isinstance(row, Mapping) for row in rows):
        raise ProvisionRefused(
            reason="worktree_owner_lookup_failed", detail="worktree_lanes census has a malformed row"
        )
    if any(not _same_row_identity(row, plan) and _incomplete_owner_row(row) for row in rows):
        raise ProvisionRefused(
            reason="worktree_owner_lookup_failed", detail="worktree_lanes census has an incomplete row"
        )
    return rows


def _release_planned_row(
    *, task_ref: str, lane_id: str, row: Mapping[str, Any], replacement: str, relation: str = "replaced_by"
) -> bool:
    """Commit the release against the exact identity observed by the census."""
    from workbay_handoff_mcp.lane_status_edges import LANE_STATUS_EDGES
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    if not {"id", "identity_seq", "cycle_epoch", "branch_tip_sha"} <= row.keys():
        return False
    with _get_db_connection(begin_immediate=True) as conn:
        if ("planned", "closed") not in LANE_STATUS_EDGES:
            return False
        cursor = conn.execute(
            "UPDATE worktree_lanes SET status='closed', notes=?, updated_at=datetime('now') "
            "WHERE task_ref=? AND lane_id=? AND status='planned' "
            "AND id = ? AND identity_seq IS ? AND cycle_epoch IS ? "
            "AND branch IS ? AND worktree_path IS ? AND branch_tip_sha IS ?",
            (
                f"released_no_work:{relation}={replacement}",
                task_ref,
                lane_id,
                row["id"],
                row["identity_seq"],
                row["cycle_epoch"],
                row.get("branch"),
                row.get("worktree_path"),
                row.get("branch_tip_sha"),
            ),
        )
        return cursor.rowcount == 1


def _index_release_rows(rows: list[Mapping[str, Any]], task_ref: str) -> tuple[dict[str, Mapping[str, Any]], set[str]]:
    indexed: dict[str, Mapping[str, Any]] = {}
    duplicates: set[str] = set()
    for row in rows:
        lane_id = row.get("lane_id")
        if row.get("task_ref") != task_ref or not isinstance(lane_id, str):
            continue
        if lane_id in indexed:
            duplicates.add(lane_id)
        else:
            indexed[lane_id] = row
    return indexed, duplicates


def _fresh_release_rows(plan: _ProvisionPlan, deps: ProvisionDeps) -> tuple[dict[str, Mapping[str, Any]], set[str]]:
    try:
        return _index_release_rows(_read_owner_rows(deps, plan), plan.task_ref)
    except Exception:  # noqa: BLE001 -- an unreadable census cannot authorize release
        return {}, set()


def _release_sha_matches(lane: Any, row: Mapping[str, Any]) -> bool:
    # worktree_lanes has no base_sha; compare the manifest base to its observed tip only.
    base_sha = lane.get("base_sha") if isinstance(lane, dict) else None
    tip = row.get("branch_tip_sha")
    return isinstance(base_sha, str) and (
        tip is None or isinstance(tip, str) and tip.strip().casefold() == base_sha.strip().casefold()
    )


def _release_product_status(plan: _ProvisionPlan, deps: ProvisionDeps, lane_id: str) -> Any:
    try:
        reader = deps.product_status
        if reader is None:
            from workbay_orchestrator_mcp.orchestration.landing_log import product_status

            reader = product_status
        # The fresh census, this read and the CAS share the manifest lock for
        # provision writers. Quarantine writers do not take that lock, so a
        # concurrently arriving patch remains a residual race.
        proof = reader(plan.root, lane_id)
        if not isinstance(proof, Mapping):
            return "product_status_error"
        return proof.get("status")
    except Exception:  # noqa: BLE001 -- unreadable product evidence cannot authorize release
        return "product_status_error"


def _append_release_action(plan: _ProvisionPlan, action: str) -> None:
    if action not in plan.actions:
        plan.actions.append(action)


def _release_projection(
    plan: _ProvisionPlan,
    deps: ProvisionDeps,
    lane_id: str,
    lane: Any,
    row: Mapping[str, Any],
    candidate: bool,
    apply: bool,
) -> Any:
    from workbay_orchestrator_mcp.orchestration.offload_preflight import _is_released_no_work_lane

    status = row.get("status")
    if not isinstance(status, str):
        return {"status": None}
    if status != "planned":
        return status
    released = (
        candidate
        and _release_sha_matches(lane, row)
        and _is_released_no_work_lane(lane=lane, row=dict(row), repo_root=plan.root)
    )
    if released:
        product_status = _release_product_status(plan, deps, lane_id)
        released = product_status == "none"
        if not released:
            _append_release_action(plan, f"kept_planned:{lane_id}:{product_status}")
    if released and apply:
        released = (deps.release_row or _release_planned_row)(
            task_ref=plan.task_ref,
            lane_id=lane_id,
            row=row,
            replacement=plan.lane_id,
            relation="replaced_by" if lane_id == plan.supersedes else "swept_by",
        )
        if not released:
            raise ProvisionRefused(
                reason="owned_path_collision",
                detail={
                    "error_kind": "lane_status_conflict",
                    "lane_id": lane_id,
                },
            )
    if released:
        outcome = "released_no_work" if apply else "would_release_no_work"
        _append_release_action(plan, f"{outcome}:{lane_id}")
    # A subsequent manifest write failure leaves the committed row closed: safe direction.
    return {"status": status, "released": released}


def _locked_release_states(
    plan: _ProvisionPlan,
    deps: ProvisionDeps,
    lanes: Mapping[str, Any],
    snapshot: dict[str, Mapping[str, Any]],
    duplicates: set[str],
    apply: bool,
) -> dict[str, Any]:
    candidates = {
        lane_id
        for lane_id in lanes
        if lane_id != plan.lane_id
        and lane_id not in duplicates
        and snapshot.get(lane_id, {}).get("status") == "planned"
    }
    fresh, fresh_duplicates = _fresh_release_rows(plan, deps) if candidates else ({}, set())
    states: dict[str, Any] = {}
    for lane_id in sorted(lanes):
        if lane_id in duplicates or lane_id in fresh_duplicates:
            states[lane_id] = {"status": None}
            continue
        row = fresh.get(lane_id) if lane_id in candidates else snapshot.get(lane_id)
        if row is not None:
            states[lane_id] = _release_projection(
                plan, deps, lane_id, lanes[lane_id], row, lane_id in candidates, apply
            )
    return states


def _reconcile_manifest_lifecycle(
    plan: _ProvisionPlan,
    rows: list[Mapping[str, Any]],
    deps: ProvisionDeps,
    *,
    manifest_path: Path,
    apply: bool = True,
) -> None:
    """Release by row CAS under the manifest lock, then project ownership."""
    from workbay_orchestrator_mcp.orchestration.lane_manifest import reconcile_terminal_lanes

    snapshot, duplicates = _index_release_rows(rows, plan.task_ref)
    try:
        result = reconcile_terminal_lanes(
            manifest_path,
            row_status_of_locked_lanes=lambda lanes: _locked_release_states(
                plan,
                deps,
                lanes,
                snapshot,
                duplicates,
                apply,
            ),
        )
    except ProvisionRefused:
        raise
    except Exception as exc:  # noqa: BLE001 -- stale lifecycle state cannot exempt ownership
        raise ProvisionRefused(reason=_collision_reason(exc), detail=str(exc)) from exc
    for blocked in result["blocked"]:
        pair = blocked.get("pair")
        if isinstance(pair, list) and len(pair) == 2 and all(isinstance(item, str) for item in pair):
            raise ProvisionRefused(
                reason="owned_path_collision",
                detail=(
                    f"lane manifest owned_paths collision between lanes '{pair[0]}' and '{pair[1]}'; "
                    "live row state prevents clearing the ownership marker"
                    + "".join(
                        f"; {action}"
                        for action in plan.actions
                        if any(action.startswith(f"kept_planned:{lane_id}:") for lane_id in pair)
                    )
                ),
            )
        raise ProvisionRefused(reason="manifest_reconciliation_failed", detail=blocked)


def _incomplete_owner_row(row: Mapping[str, Any]) -> bool:
    return (
        not isinstance(row.get("worktree_path"), str)
        or not str(row.get("worktree_path") or "").strip()
        or not isinstance(row.get("status"), str)
    )


def _same_row_identity(row: Mapping[str, Any], plan: _ProvisionPlan) -> bool:
    return row.get("task_ref") == plan.task_ref and row.get("lane_id") == plan.lane_id


def _row_for_plan(rows: Iterable[Mapping[str, Any]], plan: _ProvisionPlan) -> Mapping[str, Any] | None:
    return next((row for row in rows if _same_row_identity(row, plan)), None)


def _is_terminal_owner(row: Mapping[str, Any]) -> bool:
    from workbay_orchestrator_mcp.orchestration.lane_worktree import _TERMINAL_LANE_STATUSES

    return str(row.get("status") or "").strip().lower() in _TERMINAL_LANE_STATUSES


def _matches_requested_lane(
    persisted: Mapping[str, Any], requested: Mapping[str, Any], *, root: Path, lane_id: str
) -> bool:
    if persisted.get("branch") != requested.get("branch"):
        return False
    if not _path_equal(str(persisted.get("worktree_path") or ""), str(requested.get("worktree_path") or ""), root=root):
        return False
    if (
        persisted.get("test_commands", []) != requested.get("test_commands", [])
        or persisted.get("lane_kind") != requested.get("lane_kind")
        or persisted.get("review_subject") != requested.get("review_subject")
    ):
        return False
    persisted_paths = persisted.get("owned_paths", [])
    if persisted_paths == requested.get("owned_paths", []):
        return True

    # Routing pinning can persist canonical paths such as "src" for "src/**".
    # A retry must prove that the stored scope matches the requested declaration.
    from workbay_orchestrator_mcp.orchestration import lane_manifest
    from workbay_orchestrator_mcp.orchestration.offload_preflight import _derive_explicit_owned_paths

    paths, note = _derive_explicit_owned_paths(lane_id, dict(requested), lane_manifest=lane_manifest)
    return note is None and paths == persisted_paths


def _restore_resumable_lane(plan: _ProvisionPlan, manifest: Mapping[str, Any], rows: list[Mapping[str, Any]]) -> bool:
    lanes = manifest.get("lanes")
    persisted = lanes.get(plan.lane_id) if isinstance(lanes, Mapping) else None
    row = _row_for_plan(rows, plan)
    if not isinstance(persisted, Mapping):
        if row is not None:
            raise ProvisionRefused(
                reason="lane_id_reused", detail=f"worktree_lanes row already uses {plan.task_ref}/{plan.lane_id}"
            )
        return False
    if not _matches_requested_lane(persisted, plan.requested_entry, root=plan.root, lane_id=plan.lane_id):
        raise ProvisionRefused(reason="lane_id_reused", detail=f"lane id {plan.lane_id!r} already exists")
    if plan.defer_worktree:
        if persisted.get("base_sha") != plan.base_sha:
            raise ProvisionRefused(reason="lane_id_reused", detail=f"creation base for lane {plan.lane_id!r} changed")
        normalized_fields = {"worktree_path", "owned_paths", "lineage"}
        for key, requested in plan.requested_entry.items():
            if key not in normalized_fields and persisted.get(key) != requested:
                raise ProvisionRefused(reason="lane_id_reused", detail=f"lane {plan.lane_id!r} changed {key}")
        if any(edge not in persisted.get("lineage", []) for edge in plan.requested_entry["lineage"]):
            raise ProvisionRefused(reason="lane_id_reused", detail=f"lane {plan.lane_id!r} changed lineage")
    if row is not None:
        if _is_terminal_owner(row) or (plan.defer_worktree and row.get("status") != "planned"):
            raise ProvisionRefused(
                reason="lane_id_reused", detail=f"worktree_lanes row for {plan.lane_id!r} is {row.get('status')!r}"
            )
        if not _path_equal(
            str(row.get("worktree_path") or ""), str(persisted.get("worktree_path") or ""), root=plan.root
        ):
            raise ProvisionRefused(reason="lane_id_reused", detail=f"worktree row for {plan.lane_id!r} changed path")
        if row.get("branch") != persisted.get("branch") and (plan.defer_worktree or row.get("branch") is not None):
            raise ProvisionRefused(reason="lane_id_reused", detail=f"worktree row for {plan.lane_id!r} changed branch")
    plan.entry = copy.deepcopy(dict(persisted))
    plan.base_sha = str(plan.entry.get("base_sha") or plan.base_sha)
    plan.lane_kind = str(plan.entry.get("lane_kind") or plan.lane_kind)
    subject = plan.entry.get("review_subject")
    plan.review_subject = dict(subject) if isinstance(subject, Mapping) else None
    plan.row_exists = row is not None
    plan.resuming = True
    return True


def _revalidated_deferred_receipt(
    plan: _ProvisionPlan, deps: ProvisionDeps, observed_row: Mapping[str, Any] | None
) -> ProvisionReceipt | None:
    if not plan.resuming:
        return None
    # The probes can outlast a hold or ownership change even if the receipt
    # needs replacing. Revalidate before using the receipt or proceeding.
    _check_provision_hold(plan.task_ref, plan.root, deps, apply=True)
    rows = _read_owner_rows(deps, plan)
    _check_worktree_owner(plan, deps, rows)
    row = _row_for_plan(rows, plan)
    if observed_row is None and row is None:
        return None
    if (
        observed_row is None
        or row is None
        or row.get("status") != "planned"
        or any(
            row.get(key) != observed_row.get(key)
            for key in ("id", "identity_seq", "cycle_epoch", "branch", "worktree_path")
        )
    ):
        raise ProvisionRefused(reason="lane_id_reused", detail=f"worktree row for lane {plan.lane_id!r} changed")

    receipt = _read_provisioned_receipt(plan.receipt_file)
    if (
        receipt is not None
        and receipt.extras.get("deferred_worktree") is True
        and receipt.lane_id == plan.lane_id
        and receipt.task_ref == plan.task_ref
        and receipt.branch == plan.branch
        and _path_equal(receipt.worktree_path, plan.worktree_path, root=plan.root)
        and receipt.base_sha == plan.base_sha
        and receipt.base_ref == plan.base_ref
        and receipt.lane_kind == plan.lane_kind
        and receipt.review_subject == plan.review_subject
        and receipt.supersedes == plan.supersedes
        and receipt.manifest_sha256_after == _manifest_digest(plan.manifest_file)
    ):
        return receipt
    return None


def _owner_for_path(rows: Iterable[Mapping[str, Any]], plan: _ProvisionPlan) -> Mapping[str, Any] | None:
    for row in rows:
        if _is_terminal_owner(row) or (plan.resuming and _same_row_identity(row, plan)):
            continue
        path = row.get("worktree_path")
        if isinstance(path, str) and _path_equal(path, plan.worktree_path, root=plan.root):
            return row
    return None


def _check_worktree_owner(plan: _ProvisionPlan, deps: ProvisionDeps, rows: list[Mapping[str, Any]]) -> None:
    owner = _owner_for_path(rows, plan)
    if owner is not None:
        detail = {"row_id": _row_id(owner), "lane_id": owner.get("lane_id"), "task_ref": owner.get("task_ref")}
        _refuse_after_insert(plan, deps, "worktree_owned", detail, rollback=False, extras={"worktree_owner": detail})


def _update_manifest(
    path: Path, mutation: Callable[[dict[str, Any]], None], *, pre_validate: bool, deps: ProvisionDeps
) -> Any:
    if deps.update_manifest is not None:
        return deps.update_manifest(path, mutation, pre_validate=pre_validate)
    from workbay_orchestrator_mcp.orchestration.lane_manifest import atomic_update_manifest

    return atomic_update_manifest(path, mutation, pre_validate=pre_validate)


def _register_manifest_lane(plan: _ProvisionPlan, deps: ProvisionDeps) -> None:
    snapshot: dict[str, Any] = {}

    def mutate(manifest: dict[str, Any]) -> None:
        snapshot["manifest"] = copy.deepcopy(manifest)
        plan.conflict_delta = _insert_lane(
            manifest,
            lane_id=plan.lane_id,
            entry=copy.deepcopy(plan.entry),
            supersedes=plan.supersedes,
            stamp=_timestamp(deps.now),
            root=plan.root,
            run_git=deps.run_git or _run_git_default,
        )

    try:
        if deps.update_manifest is not None:
            _update_manifest(plan.manifest_file, mutate, pre_validate=plan.supersedes is None, deps=deps)
        else:
            from workbay_orchestrator_mcp.orchestration.lane_manifest import manifest_write_lock

            # Capture this publication under the same sidecar lock as the write.
            with manifest_write_lock(plan.manifest_file):
                plan.rollback_before_bytes = plan.manifest_file.read_bytes()
                _update_manifest(plan.manifest_file, mutate, pre_validate=plan.supersedes is None, deps=deps)
                plan.rollback_published_bytes = plan.manifest_file.read_bytes()
                plan.rollback_inserted_entry = json.loads(plan.rollback_published_bytes)["lanes"][plan.lane_id]
    except ProvisionRefused:
        raise
    except Exception as exc:  # noqa: BLE001 — failed validation leaves the manifest unchanged
        raise ProvisionRefused(reason=_collision_reason(exc), detail=str(exc)) from exc
    plan.rollback_snapshot = snapshot.get("manifest", plan.manifest_before)
    plan.simulated_manifest = _load_manifest(plan.manifest_file)
    plan.registered = True


def _rollback_manifest_lane(plan: _ProvisionPlan, deps: ProvisionDeps) -> None:
    if not plan.registered:
        return

    def mutate(current: dict[str, Any]) -> None:
        _rollback_manifest(
            current,
            lane_id=plan.lane_id,
            supersedes=plan.supersedes,
            snapshot=plan.rollback_snapshot or plan.manifest_before,
            inserted=plan.entry,
            conflict_delta=plan.conflict_delta,
        )

    if deps.update_manifest is not None:
        _update_manifest(plan.manifest_file, mutate, pre_validate=plan.supersedes is None, deps=deps)
        return

    from workbay_orchestrator_mcp.orchestration.lane_manifest import _atomic_publish_manifest, manifest_write_lock

    with manifest_write_lock(plan.manifest_file):
        current_bytes = plan.manifest_file.read_bytes()
        if current_bytes == plan.rollback_published_bytes:
            # Restore the original encoding only while our publication is current.
            _atomic_publish_manifest(plan.manifest_file, plan.rollback_before_bytes)
            return
        current = json.loads(current_bytes)
        lanes = current.get("lanes") if isinstance(current, dict) else None
        current_lane = lanes.get(plan.lane_id) if isinstance(lanes, dict) else None
        if current_lane != plan.rollback_inserted_entry:
            raise RuntimeError(f"cannot roll back lane provisioning: inserted lane {plan.lane_id!r} changed")
        # Another publisher changed the manifest. Compensate only our own edits,
        # retaining validation and the shared lock through the semantic update.
        _update_manifest(plan.manifest_file, mutate, pre_validate=plan.supersedes is None, deps=deps)


def _refuse_after_insert(
    plan: _ProvisionPlan,
    deps: ProvisionDeps,
    reason: str,
    detail: Any,
    *,
    rollback: bool,
    extras: Mapping[str, Any] | None = None,
) -> NoReturn:
    rollback_error: str | None = None
    if rollback:
        try:
            if plan.defer_worktree and plan.row_inserted_by_attempt:
                _delete_inserted_planned_row(plan)
            if plan.registered:
                _rollback_manifest_lane(plan, deps)
        except Exception as exc:  # noqa: BLE001 — preserve the original cause
            rollback_error = str(exc) or type(exc).__name__
    actual_reason = "rollback_failed" if rollback_error else reason
    all_extras = dict(extras or {})
    all_extras["cause"] = {"reason": reason, "detail": detail}
    if rollback_error:
        all_extras["rollback_error"] = rollback_error
    refused = _receipt(
        task_ref=plan.task_ref,
        lane_id=plan.lane_id,
        branch=plan.branch,
        worktree_path=plan.worktree_path,
        base_ref=plan.base_ref,
        base_sha=plan.base_sha,
        lane_kind=plan.lane_kind,
        review_subject=plan.review_subject,
        supersedes=plan.supersedes,
        routing={},
        manifest_sha=_manifest_digest(plan.manifest_file),
        stage="refused",
        refusal_reason=actual_reason,
        actions=plan.actions,
        now=deps.now,
        extras=all_extras,
    )
    try:
        _write_receipt(plan.receipt_file, refused)
    except Exception as exc:  # noqa: BLE001 — a failed refusal receipt cannot hide the original error
        all_extras["refused_receipt_write_error"] = str(exc)
    raise ProvisionRefused(reason=actual_reason, detail=detail, receipt=refused)


def _materialize_plan(plan: _ProvisionPlan, deps: ProvisionDeps, *, apply: bool) -> Any:
    if plan.defer_worktree and not _deferred_checkout_is_compatible(plan.root, plan.worktree_path, plan.branch):
        raise ProvisionRefused(reason="worktree_occupied", detail=plan.worktree_path)
    materialize = deps.materialize
    if materialize is None:

        def materialize(task_ref: str, lane_id: str, *, root: Path, apply: bool) -> Any:
            manifest = plan.simulated_manifest or plan.manifest_before
            if plan.creation_sha is not None:
                # Create the branch at the predecessor commit; the manifest keeps the merge-base.
                lanes = dict(manifest.get("lanes") or {})
                if isinstance(lanes.get(lane_id), Mapping):
                    lanes[lane_id] = {**lanes[lane_id], "base_sha": plan.creation_sha}
                manifest = {**manifest, "lanes": lanes}
            return _default_materialize(
                task_ref=task_ref,
                lane_id=lane_id,
                root=root,
                apply=apply,
                entry=plan.entry,
                manifest=manifest,
                run_git=deps.run_git or _run_git_default,
            )

    try:
        result = materialize(plan.task_ref, plan.lane_id, root=plan.root, apply=apply)
    except Exception as exc:  # noqa: BLE001 — materialization must be reported as a typed refusal
        if apply:
            _refuse_after_insert(plan, deps, "materialize_failed", str(exc), rollback=plan.registered)
        raise ProvisionRefused(reason="materialize_failed", detail=str(exc)) from exc
    reason = getattr(result, "refusal_kind", None)
    detail = getattr(result, "detail", str(reason)) if reason else ""
    if isinstance(result, Mapping) and result.get("ok") is False:
        reason = str(result.get("reason") or result.get("error_kind") or "materialize_refused")
        detail = result.get("detail", result.get("error", reason))
    if reason:
        if apply:
            _refuse_after_insert(plan, deps, str(reason), detail, rollback=plan.registered)
        raise ProvisionRefused(reason=str(reason), detail=detail)
    return result


def _upsert_lane_row(plan: _ProvisionPlan, deps: ProvisionDeps) -> None:
    if plan.row_exists:
        return
    try:
        result = (deps.upsert_row or _default_upsert_row)(
            **_row_payload(
                task_ref=plan.task_ref,
                lane_id=plan.lane_id,
                entry=plan.entry,
                lane_kind=plan.lane_kind,
                review_subject=plan.review_subject,
            )
        )
    except Exception as exc:  # noqa: BLE001 — row failures trigger manifest compensation
        _refuse_after_insert(plan, deps, "row_upsert_failed", str(exc), rollback=plan.registered)
    if isinstance(result, Mapping) and result.get("ok") is False:
        reason = str(result.get("reason") or result.get("error_kind") or "row_upsert_refused")
        _refuse_after_insert(
            plan, deps, reason, result.get("detail", result.get("error", reason)), rollback=plan.registered
        )
    plan.row_exists = True
    plan.row_inserted_by_attempt = True
    inserted = result.get("lane") if isinstance(result, Mapping) else None
    if isinstance(inserted, Mapping):
        plan.inserted_row_snapshot = dict(inserted)


def _delete_inserted_planned_row(plan: _ProvisionPlan) -> None:
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    row = plan.inserted_row_snapshot
    columns = ("id", "identity_seq", "cycle_epoch", "branch", "worktree_path", "branch_tip_sha")
    if row is None or not set(columns) <= row.keys() or row["identity_seq"] is None:
        raise RuntimeError("inserted planned lane identity was not returned")
    with _get_db_connection(begin_immediate=True) as conn:
        cursor = conn.execute(
            "DELETE FROM worktree_lanes WHERE task_ref=? AND lane_id=? AND status='planned' "
            "AND id IS ? AND identity_seq IS ? AND cycle_epoch IS ? "
            "AND branch IS ? AND worktree_path IS ? AND branch_tip_sha IS ?",
            (plan.task_ref, plan.lane_id, *(row[column] for column in columns)),
        )
        if cursor.rowcount != 1:
            raise RuntimeError("inserted planned lane identity changed before compensation")
    plan.row_exists = False
    plan.row_inserted_by_attempt = False
    plan.inserted_row_snapshot = None


def _apply_locked_phases(plan: _ProvisionPlan, deps: ProvisionDeps) -> ProvisionReceipt:
    _load_manifest(plan.manifest_file, validate=plan.supersedes is None)
    rows = _read_owner_rows(deps, plan)
    _reconcile_manifest_lifecycle(plan, rows, deps, manifest_path=plan.manifest_file)
    manifest = _load_manifest(plan.manifest_file, validate=plan.supersedes is None)
    resumed = _restore_resumable_lane(plan, manifest, rows)
    plan.simulated_manifest = dict(manifest)
    _check_worktree_owner(plan, deps, rows)
    if not resumed:
        _register_manifest_lane(plan, deps)
    if plan.defer_worktree:
        row = _row_for_plan(rows, plan) if resumed else None
        observed_row = dict(row) if row is not None else None
        try:
            materialized = _materialize_plan(plan, deps, apply=False)
        except ProvisionRefused as exc:
            _refuse_after_insert(plan, deps, exc.reason, exc.detail, rollback=plan.registered)
        existing = _revalidated_deferred_receipt(plan, deps, observed_row)
        if existing is not None:
            return existing
    else:
        materialized = _materialize_plan(plan, deps, apply=True)
    _upsert_lane_row(plan, deps)

    compensate = plan.defer_worktree and (plan.row_inserted_by_attempt or plan.registered)
    try:
        routing = _pin_plan_routing(plan, deps)
    except Exception as exc:  # noqa: BLE001 — deferred registration needs compensation on pin failure
        _refuse_after_insert(plan, deps, "routing_pin_failed", str(exc), rollback=compensate)
    try:
        return _publish_provisioned_receipt(plan, deps, materialized, routing)
    except Exception as exc:  # noqa: BLE001 — deferred registration needs compensation on publication failure
        if compensate:
            detail = exc.detail if isinstance(exc, ProvisionRefused) else str(exc)
            _refuse_after_insert(plan, deps, "receipt_write_failed", detail, rollback=True)
        raise


def _pin_plan_routing(plan: _ProvisionPlan, deps: ProvisionDeps) -> Mapping[str, Any]:
    from workbay_orchestrator_mcp.orchestration.lane_manifest import manifest_write_lock

    pin = deps.pin_routing or _default_pin_routing
    options = dict(root=plan.root, task_ref=plan.task_ref, lane_id=plan.lane_id, entry=plan.entry)
    if plan.defer_worktree and plan.registered and plan.rollback_published_bytes:
        # Track updates the pin makes even if it fails after publication.
        # The manifest lock excludes other publishers from this snapshot.
        with manifest_write_lock(plan.manifest_file):
            before = plan.manifest_file.read_bytes()
            if json.loads(before)["lanes"].get(plan.lane_id) != plan.rollback_inserted_entry:
                raise RuntimeError(f"inserted lane {plan.lane_id!r} changed before routing pin")
            try:
                result = pin(**options)
            finally:
                after = plan.manifest_file.read_bytes()
                plan.rollback_inserted_entry = json.loads(after)["lanes"][plan.lane_id]
                if before == plan.rollback_published_bytes:
                    plan.rollback_published_bytes = after
    else:
        result = pin(**options)
    if not isinstance(result, Mapping):
        raise RuntimeError("routing pin returned a non-mapping result")
    if result.get("ok") is False:
        raise RuntimeError(result.get("error") or result.get("reason") or "routing pin refused")
    return result


def _publish_provisioned_receipt(
    plan: _ProvisionPlan, deps: ProvisionDeps, materialized: Any, routing: Mapping[str, Any]
) -> ProvisionReceipt:
    resolved_routing = {
        "backend": routing.get("backend", routing.get("preferred_backend")),
        "model": routing.get("model", routing.get("preferred_model")),
        "reasoning_effort": routing.get("reasoning_effort", routing.get("preferred_reasoning_effort")),
    }
    receipt = None
    try:
        receipt = _receipt(
            task_ref=plan.task_ref,
            lane_id=plan.lane_id,
            branch=plan.branch,
            worktree_path=str(getattr(materialized, "worktree_path", plan.worktree_path)),
            base_ref=plan.base_ref,
            base_sha=plan.base_sha,
            lane_kind=plan.lane_kind,
            review_subject=plan.review_subject,
            supersedes=plan.supersedes,
            routing=resolved_routing,
            manifest_sha=_manifest_digest(plan.manifest_file),
            stage="provisioned",
            refusal_reason=None,
            actions=_materialization_actions(plan.actions, materialized),
            now=deps.now,
            extras={"deferred_worktree": True} if plan.defer_worktree else None,
        )
        _write_receipt(plan.receipt_file, receipt)
    except Exception as exc:  # noqa: BLE001 — publication failure triggers deferred compensation
        raise ProvisionRefused(reason="receipt_write_failed", detail=str(exc), receipt=receipt) from exc
    return receipt


def _apply_plan(plan: _ProvisionPlan, deps: ProvisionDeps) -> ProvisionReceipt:
    # Lock order: task-manifest reservation, worktree-path lock, then the
    # transient manifest_write_lock inside each manifest update. Every manifest
    # write of this provision, each compensation and the routing pin included,
    # runs under the reservation, so no other provision on this manifest can
    # write between a registration and its rollback.
    with _reserve_task_manifest(plan.root, plan.manifest_file, timeout=deps.reservation_timeout):
        with _reserve_worktree_path(plan.root, plan.worktree_path):
            # Holds placed while waiting on either reservation still apply.
            _check_provision_hold(plan.task_ref, plan.root, deps, apply=True)
            return _apply_locked_phases(plan, deps)


def _plan_without_writes(plan: _ProvisionPlan, deps: ProvisionDeps) -> ProvisionReceipt:
    rows = _read_owner_rows(deps, plan)
    with tempfile.TemporaryDirectory(
        prefix="lane-provision-preview-",
        dir=plan.manifest_file.parent,
    ) as temporary_directory:
        preview_manifest_path = Path(temporary_directory) / plan.manifest_file.name
        preview_manifest_path.write_bytes(plan.manifest_file.read_bytes())
        _reconcile_manifest_lifecycle(plan, rows, deps, manifest_path=preview_manifest_path, apply=False)
        plan.manifest_before = _load_manifest(preview_manifest_path, validate=plan.supersedes is None)
    lanes = plan.manifest_before.get("lanes")
    if isinstance(lanes, Mapping) and plan.lane_id in lanes:
        raise ProvisionRefused(reason="lane_id_reused", detail=f"lane id {plan.lane_id!r} already exists in manifest")
    if _row_for_plan(rows, plan) is not None:
        raise ProvisionRefused(
            reason="lane_id_reused", detail=f"worktree_lanes row already uses {plan.task_ref}/{plan.lane_id}"
        )
    owner = _owner_for_path(rows, plan)
    if owner is not None:
        detail = {"row_id": _row_id(owner), "lane_id": owner.get("lane_id"), "task_ref": owner.get("task_ref")}
        raise ProvisionRefused(reason="worktree_owned", detail=detail)
    from workbay_orchestrator_mcp.orchestration.lane_manifest import validate_manifest

    preview = copy.deepcopy(plan.manifest_before)
    _insert_lane(
        preview,
        lane_id=plan.lane_id,
        entry=copy.deepcopy(plan.entry),
        supersedes=plan.supersedes,
        stamp=_timestamp(deps.now),
        root=plan.root,
        run_git=deps.run_git or _run_git_default,
    )
    try:
        plan.simulated_manifest = validate_manifest(preview, plan.manifest_file)
    except Exception as exc:  # noqa: BLE001 — malformed previews receive a stable refusal
        raise ProvisionRefused(reason=_collision_reason(exc), detail=str(exc)) from exc
    materialized = _materialize_plan(plan, deps, apply=False)
    preview_bytes = (json.dumps(plan.simulated_manifest, indent=2) + "\n").encode("utf-8")
    return _receipt(
        task_ref=plan.task_ref,
        lane_id=plan.lane_id,
        branch=plan.branch,
        worktree_path=plan.worktree_path,
        base_ref=plan.base_ref,
        base_sha=plan.base_sha,
        lane_kind=plan.lane_kind,
        review_subject=plan.review_subject,
        supersedes=plan.supersedes,
        routing={
            "backend": plan.entry.get("preferred_backend"),
            "model": plan.entry.get("preferred_model"),
            "reasoning_effort": plan.entry.get("preferred_reasoning_effort"),
        },
        manifest_sha=hashlib.sha256(preview_bytes).hexdigest(),
        stage="planned",
        refusal_reason=None,
        actions=_materialization_actions(plan.actions, materialized),
        now=deps.now,
        extras={"deferred_worktree": True} if plan.defer_worktree else None,
    )


def provision_lane(
    *,
    task_ref: str,
    lane_id: str,
    lane_spec: Mapping[str, Any],
    base_ref: str,
    root: Path,
    apply: bool = False,
    defer_worktree: bool = False,
    supersedes: str | None = None,
    lane_kind: str = "implement",
    review_of: str | None = None,
    deps: ProvisionDeps | None = None,
) -> ProvisionReceipt:
    """Register one lane and resume incomplete apply phases from persisted state.

    With defer_worktree, validate the Git inputs and leave checkout creation to dispatch.
    """
    _validate_request(lane_spec, lane_kind)
    primary = Path(root).expanduser().resolve()
    receipt_file = _receipt_path(primary, task_ref, lane_id)
    existing = _existing_receipt(receipt_file, root=primary) if not defer_worktree else None
    if existing is not None:
        return existing
    dependencies = deps or ProvisionDeps()
    plan = _build_plan(
        task_ref=task_ref,
        lane_id=lane_id,
        lane_spec=lane_spec,
        base_ref=base_ref,
        root=primary,
        receipt_file=receipt_file,
        supersedes=supersedes,
        lane_kind=lane_kind,
        review_of=review_of,
        deps=dependencies,
        apply=apply,
        defer_worktree=defer_worktree,
    )
    return _apply_plan(plan, dependencies) if apply else _plan_without_writes(plan, dependencies)
