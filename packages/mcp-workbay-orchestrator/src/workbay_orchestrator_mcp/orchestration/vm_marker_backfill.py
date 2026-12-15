"""Completion-keyed VM marker recovery, bounded to one batch per lane close.

The ledger is only a cache of remote confirmations. Losing it causes safe redo;
it is never evidence that an unconfirmed marker was delivered.
"""

from __future__ import annotations

import fcntl
import json
import logging
import os
import re
import sqlite3
import tempfile
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .lane_census import _default_sandbox_ssh_runner
from .remote_sandbox_reap import (
    SSH_TIMEOUT_S,
    TERMINAL_ROW_STATUSES,
    SshRunner,
    _coerce_ssh_result,
    _derive_lane_key,
    _list_remote_sandboxes,
    _ListedSandbox,
    _remote_lane_product_preserved,
    _resolve_sandbox_root,
    _sh_single_quote,
    _tip_is_ancestor,
)

MAX_MARKERS = 50
LEDGER_NAME = "vm-marker-backfill-confirmed.json"
_logger = logging.getLogger(__name__)


@dataclass(slots=True)
class _KeyAggregate:
    open_veto: bool = False
    lookup_error: bool = False
    all_review: bool = True
    base_tip: bool = False
    proof_row: Mapping[str, Any] | None = None
    proof_sha: str | None = None
    proof_landing: str | None = None

    def observe_history(self, row: Mapping[str, Any], *, ancestors: set[str], first_parent: set[str]) -> None:
        self.all_review &= row.get("lane_kind") == "review"
        landing = str(row.get("landing_commit_sha") or "").strip().lower()
        tip = str(row.get("branch_tip_sha") or "").strip().lower()
        landing_proven = re.fullmatch(r"[0-9a-f]{40}", landing) and landing in ancestors
        tip_on_main = re.fullmatch(r"[0-9a-f]{40}", tip) and tip in ancestors
        tip_is_base = bool(tip_on_main and tip in first_parent)
        self.base_tip |= tip_is_base
        if self.proof_row is None:
            proof_landing = landing if landing_proven else None
            proof_sha = proof_landing or (tip if tip_on_main and not tip_is_base else None)
            if proof_sha is not None:
                self.proof_row = row
                self.proof_sha = proof_sha
                self.proof_landing = proof_landing

    def missing_proof_reason(self) -> str:
        if self.base_tip:
            return "retained_base_tip"
        if self.all_review:
            return "retained_review_lane"
        return "retained_not_on_main"


def _result() -> dict[str, Any]:
    return {
        "marked": 0,
        "already_marked": 0,
        "failed": 0,
        "retained": {
            "retained_not_on_main": 0,
            "retained_open_row": 0,
            "retained_no_row": 0,
            "retained_review_lane": 0,
            "retained_base_tip": 0,
            "retained_lookup_failed": 0,
            "retained_sandbox_live": 0,
            "retained_unproven_harvest": 0,
            "retained_unharvested": 0,
            "retained_sandbox_moved": 0,
        },
    }


def _iter_lane_rows(state_dir: Path, *, page_size: int = 500) -> Iterator[Mapping[str, Any]]:
    if page_size <= 0:
        raise ValueError("page_size must be positive")
    with closing(sqlite3.connect((state_dir / "handoff.db").resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        # Keep one read snapshot across pages so concurrent lane writes cannot change sibling evidence mid-scan.
        conn.execute("BEGIN")
        columns = {row["name"] for row in conn.execute("PRAGMA table_info('worktree_lanes')")}
        optional = ("lane_kind", "landing_commit_sha", "branch_tip_sha", "task_ref")
        projection = ", ".join(col if col in columns else f"NULL AS {col}" for col in optional)
        query = f"SELECT rowid AS lane_rowid, branch, status, {projection} FROM worktree_lanes"
        # The first page includes zero and negative rowids in older registries.
        page = conn.execute(f"{query} ORDER BY rowid LIMIT ?", (page_size,))
        while True:
            last_rowid = None
            for row in page:
                lane = dict(row)
                last_rowid = lane.pop("lane_rowid")
                yield lane
            if last_rowid is None:
                break
            page = conn.execute(f"{query} WHERE rowid > ? ORDER BY rowid LIMIT ?", (last_rowid, page_size))


def _lane_row_is_open(row: Mapping[str, Any]) -> bool:
    return str(row.get("status") or "").strip().lower() not in TERMINAL_ROW_STATUSES


def _lane_rows(state_dir: Path) -> list[Mapping[str, Any]]:
    return list(_iter_lane_rows(state_dir))


def _sibling_veto(
    key: str, *, state_dir: Path, rows: Iterable[Mapping[str, Any]] | None = None,
) -> str | None:
    """All tasks own the key together; an unreadable registry never grants release."""
    found = False
    open_veto = False
    try:
        for row in _iter_lane_rows(state_dir) if rows is None else rows:
            if (branch := str(row.get("branch") or "").strip()) and _derive_lane_key(branch) == key:
                found = True
                open_veto = open_veto or _lane_row_is_open(row)
    except Exception:  # noqa: BLE001 — a lookup miss cannot authorize evidence removal
        return "retained_lookup_failed"
    if open_veto:
        return "retained_open_row"
    return None if found else "retained_no_row"


def _main_history(repo: Path) -> tuple[str, set[str], set[str]]:
    from .lane_disposition import collect_vm_marker_main_history

    return collect_vm_marker_main_history(repo)


def _marker_eligibility(
    siblings: Sequence[Mapping[str, Any]], *, ancestors: set[str], first_parent: set[str],
    repo: Path, main_sha: str, sandbox: _ListedSandbox | None = None,
) -> tuple[tuple[Mapping[str, Any], str] | None, str | None]:
    """Shared host and VM proof for immediate delivery and bounded backfill."""
    aggregate = _KeyAggregate(all_review=bool(siblings))
    for row in siblings:
        aggregate.observe_history(row, ancestors=ancestors, first_parent=first_parent)
        if aggregate.proof_row is not None:
            break
    if aggregate.proof_row is None or aggregate.proof_sha is None:
        return None, aggregate.missing_proof_reason()
    proof = (aggregate.proof_row, aggregate.proof_sha)
    if sandbox is not None:
        if sandbox.occupant_live or sandbox.lock_held:
            return None, "retained_sandbox_live"
        if sandbox.tip_sha is None:
            return None, "retained_unproven_harvest"
        if not _tip_is_ancestor(repo, sandbox.tip_sha, main_sha):
            preserved, _ = _remote_lane_product_preserved(
                sandbox, repo, expected_tip=aggregate.proof_sha, landing_commit=aggregate.proof_landing or main_sha,
            )
            if not preserved:
                return None, "retained_unharvested"
    return proof, None


def _marker_ssh_runner(repo: Path) -> SshRunner:
    def runner(script: str, *, timeout: float | None = SSH_TIMEOUT_S):
        if os.environ.get("PYTEST_CURRENT_TEST"):
            raise RuntimeError("default marker backfill SSH is forbidden under pytest")
        return _default_sandbox_ssh_runner(script, timeout=timeout, workspace_root=repo)

    return runner


def _sandbox_inventory(ssh_runner: SshRunner, root: str, keys: Sequence[str]) -> dict[str, _ListedSandbox]:
    """Validate one targeted inventory completely before any marker can be written."""
    listed, error = _list_remote_sandboxes(ssh_runner, root, target_keys=keys)
    if error or getattr(listed, "invalid_keys", ()):
        raise ValueError(error or "invalid sandbox keys in inventory")
    inventory: dict[str, _ListedSandbox] = {}
    for item in listed:
        if not isinstance(item, _ListedSandbox) or item.key not in keys or item.key in inventory:
            raise ValueError("unexpected or duplicate sandbox in targeted inventory")
        inventory[item.key] = item
    return inventory


def _marker_script(
    root: str, markers: Sequence[tuple[str, dict[str, str]]], sandbox_tips: Mapping[str, str] | None = None,
) -> str:
    """Use the remote_sandbox_reap producer's branch/receipt_sha/landed_at shape.

    mv -n also protects concurrent backfill calls between the -s test and rename.
    The existing postmerge writer does not take this fence and remains unchanged.
    """
    lines = [
        "# WORKBAY_REMOTE_MERGED_MARKER op=backfill",
        f"ROOT={_sh_single_quote(root)}",
        'case "$ROOT" in /*) ;; *) ROOT="$HOME/$ROOT" ;; esac',
        "set -eu",
        "umask 077",
        "_tmp=",
        'trap \'if [ -n "$_tmp" ]; then rm -f -- "$_tmp"; fi\' EXIT HUP INT TERM',
        'mkdir -p -- "$ROOT/.merged"',
    ]
    for index, (key, body) in enumerate(markers):
        delimiter = f"WORKBAY_BACKFILL_JSON_{index}"
        if sandbox_tips and key in sandbox_tips:
            lines.extend([
                f"k={_sh_single_quote(key)}",
                f"_expected={_sh_single_quote(sandbox_tips[key])}",
                'if ! _head=$(git -C "$ROOT/$k" --work-tree="$ROOT/$k" --git-dir="$ROOT/$k/.git" rev-parse HEAD 2>/dev/null) || [ "$_head" != "$_expected" ]; then',
                '  printf "MOVED %s\\n" "$k"',
                "else",
            ])
        lines.extend(
            [
                f"k={_sh_single_quote(key)}",
                'if [ -s "$ROOT/.merged/$k.json" ]; then',
                '  printf "ALREADY %s\\n" "$k"',
                "else",
                '  _tmp=$(mktemp "$ROOT/.merged/$k.json.tmp.XXXXXX")',
                f"  cat > \"$_tmp\" <<'{delimiter}'",
                json.dumps(body, separators=(",", ":"), ensure_ascii=True),
                delimiter,
                '  mv -n -- "$_tmp" "$ROOT/.merged/$k.json"',
                '  if [ -e "$_tmp" ]; then',
                '    rm -f -- "$_tmp"',
                '    [ -s "$ROOT/.merged/$k.json" ] || exit 1',
                '    printf "ALREADY %s\\n" "$k"',
                "  else",
                '    printf "MARKED %s\\n" "$k"',
                "  fi",
                "  _tmp=",
                "fi",
            ]
        )
        if sandbox_tips and key in sandbox_tips:
            lines.append("fi")
    # Read-only inventory allows reporting keys with no registry row. No age
    # threshold, release operation, or VM-side ancestry decision is involved.
    lines.extend(
        [
            'for _f in "$ROOT"/*/.workbay-lane-sandbox; do',
            '  [ -f "$_f" ] || continue',
            "  _d=${_f%/.workbay-lane-sandbox}",
            '  printf "PRESENT %s\\n" "${_d##*/}"',
            "done",
            'for _d in "$ROOT"/attempt-evidence-*/; do',
            '  [ -d "$_d" ] || continue',
            "  _d=${_d%/}; _n=${_d##*/}",
            '  _k=$(printf "%s\\n" "$_n" | sed -nE "s/^attempt-evidence-(.+-[0-9a-f]{8})-[0-9]+-[0-9a-f]{16}$/\\1/p")',
            '  [ -z "$_k" ] || printf "PRESENT %s\\n" "$_k"',
            "done",
        ]
    )
    return "\n".join(lines)


def _save_ledger(path: Path, keys: set[str]) -> None:
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, prefix=path.name + ".", delete=False) as out:
            temporary = out.name
            json.dump(sorted(keys), out)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def backfill_vm_merged_markers(
    *,
    repo: Path,
    state_dir: Path,
    rows: Iterable[Mapping[str, Any]] | None = None,
    runner: SshRunner | None = None,
    focus_branch: str | None = None,
) -> dict[str, Any]:
    """Inventory at most 50 keys, then deliver their markers in one SSH session.

    Every registry row participates in the open-sibling veto. The state-dir
    lock serializes only this backfill's ledger writers, not lane row writers.
    """
    result = _result()
    selected: list[tuple[str, dict[str, str]]] = []
    focus_key = _derive_lane_key(focus_branch) if focus_branch else None

    def retain(key: str, reason: str) -> None:
        result["retained"][reason] += 1
        if key == focus_key:
            result["focus_marker"] = {"ok": False, "reason": reason}

    try:
        state_dir.mkdir(parents=True, exist_ok=True)
        with (state_dir / "vm-marker-backfill.lock").open("a") as lock:
            # Never wait behind another close's remote I/O; its batch will drain.
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return {**result, "reason": "backfill_in_progress"}
            ledger = state_dir / LEDGER_NAME
            loaded = json.loads(ledger.read_text()) if ledger.exists() else []
            if not isinstance(loaded, list) or not all(isinstance(key, str) for key in loaded):
                raise ValueError("invalid VM marker confirmation ledger")
            confirmed = set(loaded)
            main_sha, ancestors, first_parent = _main_history(repo)
            aggregates: dict[str, _KeyAggregate] = {}
            try:
                for row in _iter_lane_rows(state_dir) if rows is None else rows:
                    branch = str(row.get("branch") or "").strip()
                    if not branch:
                        continue
                    key = _derive_lane_key(branch)
                    if key not in aggregates:
                        aggregates[key] = _KeyAggregate()
                    aggregate = aggregates[key]
                    if not (aggregate.open_veto or aggregate.lookup_error):
                        try:
                            aggregate.open_veto = _lane_row_is_open(row)
                        except Exception:  # noqa: BLE001 — unreadable sibling status cannot authorize release
                            aggregate.lookup_error = True
                    aggregate.observe_history(row, ancestors=ancestors, first_parent=first_parent)
            except Exception:  # noqa: BLE001 — retain on failed ownership lookup
                if rows is None:
                    result["retained"]["retained_lookup_failed"] += 1
                    result["reason"] = "retained_lookup_failed"
                raise
            landed_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
            candidates: dict[str, Mapping[str, Any]] = {}
            task_refs: dict[str, str] = {}
            for key, aggregate in sorted(aggregates.items()):
                if aggregate.lookup_error:
                    retain(key, "retained_lookup_failed")
                    continue
                if aggregate.open_veto:
                    retain(key, "retained_open_row")
                    continue
                if aggregate.proof_row is None:
                    retain(key, aggregate.missing_proof_reason())
                    continue
                task_refs[key] = str(aggregate.proof_row.get("task_ref") or "").strip()
                if key in confirmed:
                    result["already_marked"] += 1
                    if key == focus_key:
                        result["focus_marker"] = {"ok": True}
                elif len(candidates) < MAX_MARKERS:
                    candidates[key] = aggregate.proof_row
            root = _resolve_sandbox_root(None)
            if root is None:
                raise ValueError("sandbox_root is empty or unsafe")

            ssh_runner = runner if runner is not None else _marker_ssh_runner(repo)

            # The real producer rejects unexpected lines. Also reject malformed,
            # duplicate, or out-of-selection entries instead of treating them as
            # an evidence-only key. Nothing has been written or ledgered yet.
            try:
                inventory = (
                    _sandbox_inventory(ssh_runner, root, list(candidates)) if (candidates or runner is not None) else {}
                )
            except Exception as exc:  # noqa: BLE001 — inventory is an all-or-nothing preflight
                _logger.warning("VM marker backfill inventory failed: %s: %s", type(exc).__name__, exc)
                return {**result, "ok": False, "reason": "inventory_failed", "failed": 1,
                        "error": f"{type(exc).__name__}: {exc}"}
            sandbox_tips: dict[str, str] = {}
            for key, proof_row in candidates.items():
                proof, reason = _marker_eligibility(
                    [proof_row], ancestors=ancestors, first_parent=first_parent, repo=repo,
                    main_sha=main_sha, sandbox=inventory.get(key),
                )
                if proof is None:
                    retain(key, reason)
                    continue
                row, sha = proof
                selected.append((key, {"branch": str(row["branch"]).strip(), "receipt_sha": sha, "landed_at": landed_at}))
                if key in inventory:
                    sandbox_tips[key] = inventory[key].tip_sha
            stdout = ""
            # An explicit runner or opt-in still collects PRESENT telemetry on empty batches.
            if candidates or runner is not None or os.environ.get("WORKBAY_VM_MARKER_BACKFILL_SKIP_EMPTY_SSH") == "0":
                raw = ssh_runner(_marker_script(root, selected, sandbox_tips), timeout=SSH_TIMEOUT_S)
                stdout, stderr, code = _coerce_ssh_result(raw)
                if code not in (0, None):
                    raise RuntimeError(f"ssh exited {code}: {(stderr or stdout)[:300]}")
            expected = {key for key, _ in selected}
            receipts: dict[str, str] = {}
            moved: set[str] = set()
            present: set[str] = set()
            for line in stdout.splitlines():
                kind, _, key = line.partition(" ")
                if kind in {"MARKED", "ALREADY"} and key in expected:
                    receipts[key] = kind
                elif kind == "MOVED" and key in expected:
                    moved.add(key)
                elif kind == "PRESENT" and key:
                    present.add(key)
            result["retained"]["retained_no_row"] = len(present - aggregates.keys())
            for key in moved:
                receipts.pop(key, None)
                retain(key, "retained_sandbox_moved")
            result["marked"] = sum(kind == "MARKED" for kind in receipts.values())
            result["already_marked"] += sum(kind == "ALREADY" for kind in receipts.values())
            result["failed"] = len(expected - receipts.keys() - moved)
            if focus_key in receipts:
                result["focus_marker"] = {"ok": True}
            if result["failed"]:
                result["error"] = "marker confirmation missing"
            if receipts:
                _save_ledger(ledger, confirmed | receipts.keys())
            if result["marked"] or result["already_marked"]:
                from .lane_census import request_remote_sandbox_reap  # noqa: PLC0415

                request_remote_sandbox_reap(state_dir)
                try:
                    from .remote_reap_kick import kick_remote_sandbox_reap  # noqa: PLC0415

                    # Attribute the repo-wide sweep to a proven backfilled row,
                    # including ledger hits. Authorization still reads all tasks.
                    task_ref = next(
                        (task_refs[key] for key in sorted(receipts.keys() | confirmed) if task_refs.get(key)), ""
                    )
                    kick = kick_remote_sandbox_reap(
                        root=repo,
                        state_dir=state_dir,
                        task_ref=task_ref,
                        reason="vm_marker_backfill",
                    )
                    if kick.get("outcome") == "skipped_no_task":
                        result["remote_reap_kick"] = kick
                    if kick.get("error"):
                        result.setdefault("errors", []).append(f"remote reap kick: {kick['error']}")
                except Exception as exc:  # noqa: BLE001 — a kick cannot change backfill success
                    result.setdefault("errors", []).append(f"remote reap kick: {type(exc).__name__}: {exc}")
                if result.get("errors"):
                    _logger.warning("VM marker backfill reap kick degraded: %s", result["errors"])
    except Exception as exc:  # noqa: BLE001 — close has already committed
        result["failed"] = max(1, result["failed"], len(selected) - result["marked"])
        result["error"] = f"{type(exc).__name__}: {exc}"
    if result["failed"]:
        _logger.warning("VM marker backfill degraded: %s", result.get("error"))
    result["ok"] = not bool(result["failed"])
    return result
