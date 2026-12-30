"""Lane operations: dispatch, poll, intake, refresh, and cross-lane verification."""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import math
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Mapping, Sequence
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from uuid import uuid4

from workbay_handoff_mcp.shared_write_context import WorktreeNotFoundError
from workbay_protocol import resolve_env_alias

from workbay_orchestrator_mcp.orchestration import worktree_root

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from _env import pythonpath_env, resolve_lane_python
from git_lock import classify_git_failure
from orchestrator_helpers import _require_dict_payload

# Full 40-char hex SHA only. Short/partial/garbage stdout must never become
# landing evidence (implementation note review H9).
_FULL_COMMIT_SHA_RE = re.compile(r"^[0-9a-f]{40}$", re.IGNORECASE)

logger = logging.getLogger(__name__)

# Prospective landing topology is deliberately opt-in.  This constant and the
# strict ``is True`` loader below make malformed/missing policy fail toward the
# established patch-landing path (*Release It!* safe-direction fallback).
DEFAULT_NO_FF_LANDING = False

# Committer stamps and lane-row creation stamps are second-resolution values
# written by different clocks. Treat small differences as insufficient proof.
LANE_TIMESTAMP_SKEW_TOLERANCE_S = 300

# Named outcomes of the optional no-ff topology step. The helper returns bool
# (and raises on ownership refusal); the caller names all three cases before
# applying the fail-closed intake policy from implementation note L6.
NO_FF_TOPOLOGY_LANDED = "landed"
NO_FF_TOPOLOGY_DECLINED = "declined"
NO_FF_TOPOLOGY_REFUSED = "refused"
NO_FF_TOPOLOGY_SUPERSEDED = "superseded_by_integration"


class NoFfLandingOwnershipError(Exception):
    """Prospective no-ff merge would import a tree delta intake refused."""

    def __init__(self, lane_id: str, offending_paths: list[str] | tuple[str, ...]):
        self.lane_id = lane_id
        self.offending_paths = tuple(offending_paths)
        paths = ", ".join(self.offending_paths) or "(none)"
        super().__init__(
            f"no-ff landing refused for lane {lane_id}: prospective merge tree imports paths intake excluded: {paths}"
        )


def _safe_log(log: Any | None, level: str, event: str, **fields: Any) -> None:
    """Call a reclaim/landing log sink without letting it escape [AGT-10][OBS-06].

    Single owner for the no-throw log contract shared by reclaim scan/nudge
    and the landing/candidate writers (PLAN0181-S2GATE-LOGRAISE-01)
    [REF-19][REF-13]. Swallows only exceptions raised by the sink itself;
    a healthy sink is invoked exactly as written.
    """
    if not callable(log):
        return
    try:
        log(level, event, **fields)
    except Exception:  # noqa: BLE001 — raising log must not escape
        pass


# Machine success terminals for the moment-1 vacuous arm (CS-6). NULL/absent
# outcomes are never coerced into this set.
_SUCCESS_WORKER_REPORT_OUTCOMES = frozenset({"finished", "no_actionable_work", "no_work"})

# Refusal reasons returned by lane_dependency_satisfied / dispatch gates.
REASON_UNRESOLVED_UPSTREAM = "unresolved_upstream_dependencies"
REASON_LANDING_RECORD_MISSING = "landing_record_missing"
REASON_LANE_TIP_UNAVAILABLE = "lane_tip_unavailable"
REASON_LANDING_SHA_NOT_ANCESTOR = "landing_sha_not_ancestor"
REASON_DEPENDENCY_CHECK_FAILED = "dependency_check_failed"
REASON_RUNTIME_NOT_CONFIGURED = "runtime_not_configured"

# Read once at process start (plan Objective 5). A running daemon must restart
# to pick up a change; callers may re-read via allow_empty_dependency_graph().
_ALLOW_EMPTY_DEPENDENCY_GRAPH = os.environ.get("WORKBAY_ALLOW_EMPTY_DEPENDENCY_GRAPH", "").strip() == "1"

# Observability: refusal counts keyed by reason (plan: every refusal counted).
# Bare daemon import (`orchestrator_lanes`) and packaged API import
# (`workbay_orchestrator_mcp.orchestration.orchestrator_lanes`) are distinct
# module objects; counters must be the same dict or cycle-end reset and
# worker_start_all increment different surfaces. Alias to the twin's dict
# when that identity is already loaded. reset must clear() in place, never rebind.
_REFUSAL_COUNT_MODULE_NAMES = (
    "orchestrator_lanes",
    "workbay_orchestrator_mcp.orchestration.orchestrator_lanes",
)


def _shared_dependency_refusal_counts() -> dict[str, int]:
    for name in _REFUSAL_COUNT_MODULE_NAMES:
        if name == __name__:
            continue
        twin = sys.modules.get(name)
        if twin is None:
            continue
        counts = getattr(twin, "_DEPENDENCY_REFUSAL_COUNTS", None)
        if isinstance(counts, dict):
            return counts
    return {}


_DEPENDENCY_REFUSAL_COUNTS: dict[str, int] = _shared_dependency_refusal_counts()


def allow_empty_dependency_graph() -> bool:
    """True when WORKBAY_ALLOW_EMPTY_DEPENDENCY_GRAPH=1 was set at process start."""
    return _ALLOW_EMPTY_DEPENDENCY_GRAPH


def dependency_refusal_counts() -> dict[str, int]:
    """Snapshot of in-process refusal counts by reason (test / observability)."""
    return dict(_DEPENDENCY_REFUSAL_COUNTS)


def _count_dependency_refusal(reason: str) -> None:
    _DEPENDENCY_REFUSAL_COUNTS[reason] = _DEPENDENCY_REFUSAL_COUNTS.get(reason, 0) + 1


def reset_dependency_refusal_counts() -> None:
    """Test hook: clear the in-process refusal counter (in-place; never rebind)."""
    _DEPENDENCY_REFUSAL_COUNTS.clear()


def log_dependency_refusal_summary(
    log: Any | None = None,
    *,
    reset: bool = False,
    **extra: Any,
) -> dict[str, int]:
    """Emit a summary of non-zero refusal counts when *log* is callable.

    Returns the snapshot that was (or would be) logged. When *reset* is True,
    clears counters after the snapshot (daemon per-cycle hygiene).
    """
    counts = dependency_refusal_counts()
    # PLAN0181-S2GATE-LOGRAISE-RESIDUAL-01 [AGT-10][RES-13][OBS-06]:
    # try/finally (not reset-before-log): return must still be the pre-reset
    # snapshot that was/would-have-been logged, while reset remains
    # unconditional w.r.t. sink health so a dead sink cannot leave cycle
    # counters accumulating monotonically.
    try:
        if counts and any(int(v) > 0 for v in counts.values()):
            _safe_log(log, "INFO", "dependency_refusal_summary", counts=counts, **extra)
    finally:
        if reset:
            reset_dependency_refusal_counts()
    return counts


def parse_collect_unsatisfied_result(
    collected: Any,
) -> tuple[list[str], str | None] | None:
    """Validate ``collect_unsatisfied_dependencies`` return shape.

    Returns ``(blocked_by, reason)`` on a conforming ``(list, str|None)``
    2-tuple; ``None`` when the shape is invalid (caller must fail closed).
    """
    if not isinstance(collected, tuple) or len(collected) != 2:
        return None
    raw_blocked, reason = collected
    if not isinstance(raw_blocked, list):
        return None
    if reason is not None and not isinstance(reason, str):
        return None
    blocked = [b for b in raw_blocked if isinstance(b, str)]
    parsed_reason: str | None = reason if isinstance(reason, str) and reason else None
    return blocked, parsed_reason


# ---------------------------------------------------------------------------
# Dispatch, poll, intake
# ---------------------------------------------------------------------------


def _run_handoff_dispatch(
    orchestrator_root: Path,
    task_ref: str,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Run ``review_dispatch.py`` and return its JSON output."""
    cmd = [
        resolve_lane_python(orchestrator_root),
        str(SCRIPT_DIR / "review_dispatch.py"),
        "--orchestrator-root",
        str(orchestrator_root),
        "--task-ref",
        task_ref,
    ]
    if dry_run:
        cmd.append("--dry-run")
    env = pythonpath_env(orchestrator_root)
    result = subprocess.run(cmd, capture_output=True, text=True, check=False, env=env)
    if result.returncode != 0:
        raise RuntimeError(f"review_dispatch.py failed (exit {result.returncode}):\n{result.stderr.strip()}")
    data = json.loads(result.stdout)
    if not isinstance(data, dict):
        raise TypeError("review_dispatch.py stdout returned non-object JSON payload.")
    return data


def _lane_has_unmerged_commits(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
) -> bool | None:
    """Tri-state: True = unmerged commits, False = none, None = unknown.

    Missing lane/branch config or a non-zero git exit returns None so each
    consumer can choose its safe direction (REF-37). The noop/cursor-complete
    path must treat None like work remaining (skip completion). The merge-ready
    poll must treat None as not-ready (exclude the lane from a real merge).
    Do not collapse uncertainty into a bool: fail-closed at the predicate is
    fail-open at the merge-ready consumer when both share a single True.
    """
    if str(SCRIPT_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPT_DIR))
    from lane_manifest import get_lane_config

    config = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root))
    if not config or not config.get("branch"):
        return None
    branch = config["branch"]
    result = subprocess.run(
        ["git", "log", "--oneline", f"HEAD..{branch}"],
        cwd=orchestrator_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return None
    return bool(result.stdout.strip())


def _sort_by_manifest_merge_order(ready: list[str], manifest_order: list[str]) -> list[str]:
    """Sort *ready* lanes by the manifest merge order, unknown lanes last."""
    order_map = {lane: i for i, lane in enumerate(manifest_order)}
    return sorted(ready, key=lambda lane: order_map.get(lane, len(manifest_order)))


def _git_stdout(repo: Path, *args: str) -> str | None:
    """Run a git command in *repo*; return stripped stdout, or None on failure."""
    try:
        result = subprocess.run(
            ["git", "-C", str(repo), *args],
            capture_output=True,
            text=True,
            check=False,
            timeout=_CONTAINMENT_GIT_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    return result.stdout.strip() or None


def _is_full_commit_sha(value: str | None) -> bool:
    """True when *value* is a full 40-char hex commit SHA."""
    if not value:
        return False
    return _FULL_COMMIT_SHA_RE.fullmatch(value.strip()) is not None


_CONTAINMENT_GIT_TIMEOUT_SECONDS = 30


def _git_is_ancestor(repo: Path, commit: str, tip: str) -> bool | str:
    """Return True when *commit* is an ancestor of *tip* (or equal) in *repo*.

    ``merge-base --is-ancestor`` reports success via exit code with empty
    stdout, so it cannot reuse ``_git_stdout`` (which maps empty stdout to
    None).
    """
    try:
        result = subprocess.run(
            ["git", "-C", str(repo), "merge-base", "--is-ancestor", commit, tip],
            capture_output=True,
            text=True,
            check=False,
            timeout=_CONTAINMENT_GIT_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        return "timeout"
    except OSError:
        return False
    return result.returncode == 0


def _resolve_lane_branch(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    *,
    branch_hint: str | None = None,
) -> str | None:
    """Resolve the lane branch name from *branch_hint* or the lane manifest."""
    if isinstance(branch_hint, str):
        hint = branch_hint.strip()
        if hint and hint != "HEAD":
            return hint
    if str(SCRIPT_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPT_DIR))
    from lane_manifest import get_lane_config

    config = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root))
    if not config:
        return None
    branch = config.get("branch")
    if isinstance(branch, str):
        cleaned = branch.strip()
        if cleaned and cleaned != "HEAD":
            return cleaned
    return None


def _durable_lane_landing_sha(task_ref: str, lane_id: str) -> tuple[str | None, str | None]:
    """Read an identity-matched lane-row landing SHA as legacy proof input.

    The row SHA is only a projection. The caller still has to prove its exact
    ancestry against the task tip and dependent base before discharging an edge.
    Returns ``(None, None)`` for a valid row without a recorded SHA and a named
    reason when row identity or storage evidence is unknown.
    """
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError  # noqa: PLC0415

    try:
        from workbay_handoff_mcp.lanes_api import get_lane  # noqa: PLC0415

        env: Any = get_lane(lane_id=lane_id, task_ref=task_ref)
        if isinstance(env, str):
            env = json.loads(env)
    except RuntimeNotConfiguredError:
        return None, REASON_RUNTIME_NOT_CONFIGURED
    except Exception:  # noqa: BLE001 — storage state is unknown, never evidence of absence
        return None, REASON_DEPENDENCY_CHECK_FAILED

    if not isinstance(env, dict):
        return None, REASON_DEPENDENCY_CHECK_FAILED
    data = env.get("data") if isinstance(env.get("data"), dict) else env
    if env.get("ok") is not True:
        # The handoff reader has one explicit, complete absence response. It
        # is distinct from malformed/failed reads, which remain fail-closed.
        error = data.get("error") if isinstance(data, dict) else None
        expected_absence = f"Lane '{lane_id}' not found for task '{task_ref}'."
        if env.get("ok") is False and error == expected_absence:
            return None, None
        return None, REASON_DEPENDENCY_CHECK_FAILED
    row = data.get("lane") if isinstance(data, dict) and isinstance(data.get("lane"), dict) else data
    if not isinstance(row, dict):
        return None, REASON_DEPENDENCY_CHECK_FAILED
    if str(row.get("task_ref") or "") != task_ref or str(row.get("lane_id") or "") != lane_id:
        return None, REASON_DEPENDENCY_CHECK_FAILED

    raw_sha = row.get("landing_commit_sha")
    if raw_sha is None or (isinstance(raw_sha, str) and not raw_sha.strip()):
        return None, None
    landing_sha = _coerce_full_commit_sha(raw_sha)
    if landing_sha is None:
        return None, REASON_DEPENDENCY_CHECK_FAILED
    return landing_sha, None


def _rev_list_count(repo: Path, rev_range: str) -> int | str | None:
    """Return ``git rev-list --count`` for *rev_range*, or None on failure.

    ``rev-list --count`` always prints a decimal (including ``0``) on success,
    so empty stdout is failure, not zero. Prefer this over ``git log``: a
    path-limited log is known to lie in both directions in this repo.
    """
    try:
        result = subprocess.run(
            ["git", "-C", str(repo), "rev-list", "--count", rev_range, "--"],
            capture_output=True,
            text=True,
            check=False,
            timeout=_CONTAINMENT_GIT_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        return "timeout"
    except OSError:
        return None
    if result.returncode != 0:
        return None
    raw = result.stdout.strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _lane_branch_contained_in(
    orchestrator_root: Path,
    candidate_sha: str,
    lane_branch: str,
    *,
    base_sha: str | None = None,
    task_ref: str | None = None,
    lane_id: str | None = None,
    own_commits_evidence: bool = False,
    allow_candidate_tip: bool = False,
    target_tip_before_landing: str | None = None,
    data_loss_safety: bool = False,
) -> bool | str | None:
    """Return whether *lane_branch* is fully contained in *candidate_sha*.

    Uses ``git rev-list --count <candidate_sha>..<lane_branch>``:
    - count > 0 → not contained (False)
    - count == 0 and the lane branch has own commits vs its recorded base
      → contained (True)
    - count == 0 and the lane branch has no own commits → ``"empty"``
      (terminal non-landing disposition)
    - count == 0 and the base cannot be resolved → None (absence of
      evidence; caller must not record)
    - non-zero exit / unresolvable refs → None

    ``data_loss_safety`` asks the narrower reclaim question: whether any commit
    on the lane branch remains outside the candidate.  For that question an
    empty candidate-to-lane range is conclusive even when the lane never
    authored a commit; reclaim has nothing on the branch to lose.

    An empty range is not evidence of landing. The dominant lane shape here
    is a branch that never received a commit; ``candidate..branch`` is then
    empty for the same reason a never-started cut is empty. True is reserved
    for the case where the branch had commits that could have appeared in
    the range and none of them remain outside *candidate_sha*.

    Own-commit evidence is ``rev-list --count <base>..<lane_branch>`` against
    *base_sha* or the lane's recorded manifest ``base_sha``. Missing base
    fails closed to None. This is scoped to an explicit candidate tip rather
    than ``HEAD``; ``_lane_has_unmerged_commits`` answers the different
    question "are there commits outside HEAD?" and empty is a valid False
    there, not a landing claim.
    """
    if not candidate_sha or not lane_branch:
        return None
    ahead = _rev_list_count(orchestrator_root, f"{candidate_sha}..{lane_branch}")
    if ahead == "timeout":
        return "timeout"
    if ahead is None:
        return None
    if ahead > 0:
        try:
            cherry = subprocess.run(
                ["git", "-C", str(orchestrator_root), "cherry", candidate_sha, lane_branch],
                capture_output=True,
                text=True,
                check=False,
                timeout=_CONTAINMENT_GIT_TIMEOUT_SECONDS,
            )
        except subprocess.TimeoutExpired:
            return "timeout"
        except OSError:
            return None
        if cherry.returncode != 0:
            return None
        lines = [line.strip() for line in cherry.stdout.splitlines() if line.strip()]
        return bool(lines) and all(line.startswith("-") for line in lines)

    if data_loss_safety:
        return True

    # A subject can fast-forward its branch to the task tip without having
    # authored anything. In that shape base..branch counts inherited task
    # commits, so it is not valid own-commit evidence. Fail closed; a genuine
    # no-ff landing keeps the lane tip distinct from the candidate merge tip.
    branch_tip = _rev_parse_sha(orchestrator_root, lane_branch)
    if branch_tip == "timeout":
        return "timeout"
    candidate_tip = _rev_parse_sha(orchestrator_root, candidate_sha)
    if candidate_tip == "timeout":
        return "timeout"
    if branch_tip is None or candidate_tip is None:
        return None
    if allow_candidate_tip:
        if not target_tip_before_landing:
            return None
        authored = _rev_list_count(
            orchestrator_root,
            f"{target_tip_before_landing}..{lane_branch}",
        )
        if authored == "timeout":
            return "timeout"
        if authored is None:
            return None
        return True if authored > 0 else "empty"

    resolved_base: str | None = None
    if isinstance(base_sha, str) and _is_full_commit_sha(base_sha):
        resolved_base = base_sha.strip().lower()
    elif task_ref and lane_id:
        try:
            resolved_base = _lane_manifest_base_sha(orchestrator_root, task_ref, lane_id)
        except ValueError:
            return None
    if resolved_base is None:
        return None

    own = _rev_list_count(orchestrator_root, f"{resolved_base}..{lane_branch}")
    if own == "timeout":
        return "timeout"
    if own is None:
        return None
    if own == 0:
        return "empty"
    if own_commits_evidence:
        return True if branch_tip != candidate_tip else None
    if branch_tip == candidate_tip:
        return None
    return True


def _rev_parse_sha(orchestrator_root: Path, ref: str) -> str | None:
    """Resolve *ref* to a full commit SHA, or None when git cannot.

    Always peels to a commit (``^{commit}``) so annotated tags yield the
    pointed-to commit rather than the tag object id. Lineage membership and
    committer-epoch lookup must see the same object; an unpeeled tag object
    can never appear in a first-parent listing and would falsely fall through
    to the timestamp arm.
    """
    if not ref:
        return None
    # Peel annotated tags (and any other non-commit tip) to a commit before
    # shape-checking. A bare rev-parse of an annotated tag returns the tag
    # object id — 40 hex that passes _is_full_commit_sha but is not a commit.
    peeled_ref = f"{ref}^{{commit}}"
    try:
        result = subprocess.run(
            ["git", "-C", str(orchestrator_root), "rev-parse", peeled_ref],
            capture_output=True,
            text=True,
            check=False,
            timeout=_CONTAINMENT_GIT_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        return "timeout"
    except OSError:
        return None
    if result.returncode != 0:
        return None
    sha = result.stdout.strip()
    return sha if _is_full_commit_sha(sha) else None


def _lane_manifest_base_sha(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
) -> str | None:
    """Return a valid provisioned ``base_sha``; fail closed on present corruption."""
    if str(SCRIPT_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPT_DIR))
    try:
        from lane_manifest import load_manifest
    except ImportError as exc:
        raise ValueError("lane manifest loader is unavailable") from exc
    try:
        manifest = load_manifest(task_ref, orchestrator_root=str(orchestrator_root))
    except FileNotFoundError:
        return None
    except Exception as exc:  # noqa: BLE001 — present corruption must not become absence
        raise ValueError(f"lane manifest could not be resolved: {exc}") from exc
    lanes = manifest.get("lanes") if isinstance(manifest, Mapping) else None
    if not isinstance(lanes, Mapping):
        raise ValueError("lane manifest lanes container is malformed")
    if lane_id not in lanes:
        return None
    spec = lanes[lane_id]
    if not isinstance(spec, Mapping):
        raise ValueError(f"lane manifest lane {lane_id} spec is malformed")
    if "base_sha" not in spec:
        return None
    raw = spec["base_sha"]
    if isinstance(raw, str) and _is_full_commit_sha(raw.strip()):
        return raw.strip().lower()
    raise ValueError(f"lane manifest lane {lane_id} base_sha is malformed")


def _lane_branch_on_first_parent_lineage(
    orchestrator_root: Path,
    integration_tip: str,
    branch_tip: str,
) -> bool | None:
    """True when *branch_tip* sits on *integration_tip*'s first-parent history.

    A no-ff merge leaves the lane tip as the merge's second parent — off this
    lineage. A never-started cut (and a fast-forward landing) sits on it.

    Containment is already established before this runs, so *branch_tip* is an
    ancestor of *integration_tip*. The exclusive range ``branch_tip..tip`` has
    size N; if the branch tip is on the first-parent chain at all, it lies at
    most N steps back. Two git calls (count + capped first-parent listing)
    answer membership without walking repository history.
    """
    tip = integration_tip.strip().lower()
    commit = branch_tip.strip().lower()
    if not tip or not commit:
        return None
    if tip == commit:
        return True

    count_out = _git_stdout(orchestrator_root, "rev-list", "--count", f"{commit}..{tip}")
    if count_out is None:
        return None
    try:
        exclusive = int(count_out)
    except ValueError:
        return None
    if exclusive < 0:
        return None

    listing = _git_stdout(
        orchestrator_root,
        "rev-list",
        "--first-parent",
        f"-n{exclusive + 1}",
        tip,
    )
    if listing is None:
        return None
    lineage = {line.strip().lower() for line in listing.splitlines() if line.strip()}
    return commit in lineage


def _commit_committer_epoch(orchestrator_root: Path, commit_sha: str) -> int | None:
    """Return the committer unix timestamp for *commit_sha*, or None."""
    raw = _git_stdout(orchestrator_root, "log", "-1", "--format=%ct", commit_sha)
    if raw is None:
        return None
    try:
        return int(raw.strip())
    except ValueError:
        return None


def _coerce_full_commit_sha(value: object | None) -> str | None:
    """Return a lowercase 40-hex SHA, or None when *value* is not one."""
    if not isinstance(value, str):
        return None
    stripped = value.strip().lower()
    return stripped if _is_full_commit_sha(stripped) else None


def _recorded_projection_sha(value: object | None) -> str | None:
    """Normalize a recorded projection, treating malformed values as unknown."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise _AbsentBranchEvidenceReadFailed()
    if not value.strip():
        return None
    recorded = _coerce_full_commit_sha(value)
    if recorded is None:
        raise _AbsentBranchEvidenceReadFailed()
    return recorded


def _lookup_recorded_landing_sha(*, task_ref: str, lane_id: str) -> str | None:
    """Read a recorded landing SHA from the lane row or landing ledger.

    Consults the worktree lane row first (``landing_commit_sha``), then the
    newest ``latest_lane_landing`` record. These SHAs are projections, not
    landing proof; callers may use them only to locate a matching verified
    receipt. A successful read with no SHA returns None. A failed or malformed
    read raises ``_AbsentBranchEvidenceReadFailed``. A missing handoff runtime
    is a configuration fault and propagates instead of becoming absence.
    """
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError  # noqa: PLC0415

    try:
        from workbay_handoff_mcp.lanes_api import get_lane  # noqa: PLC0415

        env: Any = get_lane(lane_id=lane_id, task_ref=task_ref)
        if isinstance(env, str):
            env = json.loads(env)
    except RuntimeNotConfiguredError:
        raise
    except Exception as exc:  # noqa: BLE001 — failed reads are unknown, never absence
        raise _AbsentBranchEvidenceReadFailed() from exc
    if not isinstance(env, dict) or env.get("ok") is not True:
        raise _AbsentBranchEvidenceReadFailed()
    data = env.get("data") if isinstance(env.get("data"), dict) else env
    lane = data.get("lane") if isinstance(data, dict) else None
    row = lane if isinstance(lane, dict) else data
    if not isinstance(row, dict):
        raise _AbsentBranchEvidenceReadFailed()
    recorded = _recorded_projection_sha(row.get("landing_commit_sha"))
    if recorded is not None:
        return recorded

    try:
        from workbay_handoff_mcp import latest_lane_landing  # noqa: PLC0415

        env = latest_lane_landing(lane_id=lane_id, task_ref=task_ref)
        if isinstance(env, str):
            env = json.loads(env)
    except RuntimeNotConfiguredError:
        raise
    except Exception as exc:  # noqa: BLE001 — failed reads are unknown, never absence
        raise _AbsentBranchEvidenceReadFailed() from exc
    if not isinstance(env, dict) or env.get("ok") is not True:
        raise _AbsentBranchEvidenceReadFailed()
    data = env.get("data") if isinstance(env.get("data"), dict) else env
    if not isinstance(data, dict):
        raise _AbsentBranchEvidenceReadFailed()
    landing = data.get("landing")
    if landing is not None and not isinstance(landing, dict):
        raise _AbsentBranchEvidenceReadFailed()
    if isinstance(landing, dict):
        return _recorded_projection_sha(landing.get("commit_sha"))
    return None


# Distinct tagged results for an absent branch. Callers must branch on these
# tokens; they are never the refuse bit (True) and never the produced-work
# bit (False). Unrecoverable is terminal: a deleted branch does not return.
ABSENT_LANE_BRANCH_WORK_LANDED = "work_landed"
ABSENT_LANE_BRANCH_UNRECOVERABLE = "unrecoverable"
REASON_ABSENT_BRANCH_EVIDENCE_NEVER_CAPTURED = "empty_lane_absent_branch_evidence_never_captured"
REASON_ABSENT_BRANCH_EVIDENCE_READ_FAILED = "absent_branch_evidence_read_failed"


class _AbsentBranchEvidenceReadFailed(Exception):
    """A lane, receipt, or integration-ref read could not be completed."""

    def __init__(self, reason: str = REASON_ABSENT_BRANCH_EVIDENCE_READ_FAILED):
        self.reason = reason
        super().__init__(reason)


def _resolve_commit_ref_for_absent_branch(orchestrator_root: Path, ref: object) -> tuple[str | None, str]:
    """Resolve a commit ref and distinguish an absent lane ref from a failed read."""
    if not isinstance(ref, str) or not ref.strip():
        return None, "failed"
    try:
        result = subprocess.run(
            [
                "git",
                "-C",
                str(orchestrator_root),
                "rev-parse",
                "--verify",
                "--quiet",
                "--end-of-options",
                f"{ref}^{{commit}}",
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=_CONTAINMENT_GIT_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None, "failed"
    if result.returncode == 1:
        return None, "absent"
    if result.returncode != 0:
        return None, "failed"
    resolved = result.stdout.strip().lower()
    if not _is_full_commit_sha(resolved):
        return None, "failed"
    return resolved, "resolved"


def _lookup_wave_projection_landed_revision(
    orchestrator_root: Path, *, task_ref: str, lane_id: str, integration_tip: str
) -> str | None:
    """Verify a projected VM lane and its supervisor integration decision against Git."""
    from workbay_handoff_mcp.lanes_api import get_lane  # noqa: PLC0415
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError, get_runtime_config  # noqa: PLC0415

    parts = lane_id.split(":", 2)
    if len(parts) != 3 or parts[0] != "wave" or not parts[1].strip() or not parts[2].strip():
        return None
    wave_id, slug = parts[1].strip(), parts[2].strip()
    try:
        env = get_lane(lane_id=lane_id, task_ref=task_ref)
    except Exception as exc:  # noqa: BLE001 — failed lane reads are unknown
        raise _AbsentBranchEvidenceReadFailed() from exc
    if env is None:
        return None
    if not isinstance(env, dict) or env.get("ok") is not True or not isinstance(env.get("data"), dict):
        raise _AbsentBranchEvidenceReadFailed()
    row = env["data"].get("lane")
    if row is None:
        return None
    if not isinstance(row, dict):
        raise _AbsentBranchEvidenceReadFailed()

    if not row.get("worktree_path"):
        return None
    path_key = hashlib.sha256(lane_id.encode("utf-8")).hexdigest()
    projection = Path("workbay-wave-projections") / path_key
    try:
        root = orchestrator_root.resolve()
        path = Path(row["worktree_path"]).resolve()
        if path != root / ".git" / projection:
            if not (root / ".git").is_file():
                return None
            common = _git_stdout(root, "rev-parse", "--git-common-dir")
            if not common:
                raise _AbsentBranchEvidenceReadFailed()
            if path != (root / common).resolve() / projection:
                return None
    except (OSError, RuntimeError) as exc:
        raise _AbsentBranchEvidenceReadFailed() from exc
    except (TypeError, ValueError):
        return None

    try:
        notes = json.loads(row.get("notes") or "")
    except (TypeError, ValueError) as exc:
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified") from exc
    marker = notes.get("wave_projection") if isinstance(notes, dict) else None
    if (
        not isinstance(marker, str)
        or notes.get("wave_branch") != f"wave/{wave_id}"
        or not marker.startswith(f"wave-proj:{wave_id}:")
        or not marker.endswith(f":lane:{lane_id}")
    ):
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified")
    raw_tip = row.get("branch_tip_sha")
    if raw_tip is None or (isinstance(raw_tip, str) and not raw_tip.strip()):
        return None
    branch_tip = _coerce_full_commit_sha(raw_tip)
    if branch_tip is None:
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified")

    try:
        db_path = Path(get_runtime_config().db_path)
        if not db_path.is_file():
            raise _AbsentBranchEvidenceReadFailed()
        uri = f"{db_path.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5.0)) as conn:
            conn.execute("PRAGMA query_only = ON")
            conn.row_factory = sqlite3.Row
            decision = conn.execute(
                """SELECT lane_id, commit_sha FROM decisions
                   WHERE task_ref = ? AND decision = ?
                   ORDER BY created_at DESC, id DESC LIMIT 1""",
                (task_ref, f"wave_lane_integrated_{wave_id}_{slug}"),
            ).fetchone()
    except (RuntimeNotConfiguredError, sqlite3.Error, OSError) as exc:
        raise _AbsentBranchEvidenceReadFailed() from exc
    if decision is None:
        return None
    wave_tip = _coerce_full_commit_sha(decision["commit_sha"])
    if str(decision["lane_id"] or "").strip() != lane_id or wave_tip is None:
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified")

    tip_anc = _git_is_ancestor(orchestrator_root, branch_tip, integration_tip)
    wave_anc = _git_is_ancestor(orchestrator_root, wave_tip, integration_tip)
    if "timeout" in (tip_anc, wave_anc):
        raise _AbsentBranchEvidenceReadFailed()
    if tip_anc is True and wave_anc is True:
        return wave_tip
    raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_not_contained")


def _lookup_integration_receipt_landed_revision(
    orchestrator_root: Path,
    *,
    task_ref: str,
    lane_id: str,
    integration_tip: str = "main",
) -> str | None:
    """Return a verified landing revision for this exact task and lane.

    Git trailer receipts are scanned and fully verified. Durable integration
    receipts remain supported when their identity, commit fields, and landed
    revision containment are valid. Failed or incomplete reads raise
    ``_AbsentBranchEvidenceReadFailed``; successful empty reads return None.
    Malformed trailer receipts refuse this lookup only when newer than every
    parsed receipt for the same task and lane.
    """
    try:
        from workbay_orchestrator_mcp.orchestration import landing_log  # noqa: PLC0415

        scan = landing_log.scan_first_parent(orchestrator_root, main_ref=integration_tip)
    except Exception as exc:  # noqa: BLE001 — failed receipt reads are unknown
        raise _AbsentBranchEvidenceReadFailed() from exc
    if not scan.complete:
        raise _AbsentBranchEvidenceReadFailed()
    ordered_receipts = scan.ordered_receipts or tuple(
        [(candidate.commit, candidate) for candidate in scan.unverified_receipts] + list(scan.receipts)
    )
    for _commit, candidate in ordered_receipts:
        if isinstance(candidate, landing_log.UnverifiedReceipt):
            if candidate.task_ref == task_ref and candidate.lane_id == lane_id:
                raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified")
        elif candidate.task_ref == task_ref and candidate.lane_id == lane_id:
            break

    matching = [
        commit for commit, receipt in scan.receipts if receipt.task_ref == task_ref and receipt.lane_id == lane_id
    ]
    saw_unverified = False
    for commit in matching:
        try:
            verdict = landing_log.verify_receipt(orchestrator_root, commit, main_ref=integration_tip)
        except Exception as exc:  # noqa: BLE001 — verifier failures are unknown
            raise _AbsentBranchEvidenceReadFailed() from exc
        if verdict.verified:
            return commit
        saw_unverified = True
    if saw_unverified:
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified")

    try:
        from workbay_orchestrator_mcp.orchestration.offload_pass import (  # noqa: PLC0415
            _integration_receipt_dir,
            _receipt_filename,
        )

        receipt_path = _integration_receipt_dir(orchestrator_root) / _receipt_filename(task_ref, lane_id)
    except Exception as exc:  # noqa: BLE001 — receipt reader is unavailable
        raise _AbsentBranchEvidenceReadFailed() from exc
    try:
        raw = receipt_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        if isinstance(lane_id, str) and lane_id.startswith("wave:"):
            return _lookup_wave_projection_landed_revision(
                orchestrator_root, task_ref=task_ref, lane_id=lane_id, integration_tip=integration_tip
            )
        return None
    except (OSError, UnicodeError) as exc:
        raise _AbsentBranchEvidenceReadFailed() from exc
    try:
        receipt = json.loads(raw)
    except (json.JSONDecodeError, UnicodeError) as exc:
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified") from exc
    if not isinstance(receipt, dict):
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified")
    if str(receipt.get("lane_id") or "") != str(lane_id) or str(receipt.get("task_ref") or "") != str(task_ref):
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified")
    landed = _coerce_full_commit_sha(receipt.get("integration_rev"))
    branch_tip = _coerce_full_commit_sha(receipt.get("branch_tip"))
    if landed is None or branch_tip is None or not isinstance(receipt.get("branch"), str):
        raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_unverified")
    contained = _git_is_ancestor(orchestrator_root, landed, integration_tip)
    if contained is True:
        return landed
    if contained == "timeout":
        raise _AbsentBranchEvidenceReadFailed()
    raise _AbsentBranchEvidenceReadFailed("absent_branch_receipt_not_contained")


def _absent_lane_branch_never_produced_answer(
    orchestrator_root: Path,
    integration_tip: str,
    *,
    task_ref: str,
    lane_id: str,
    landing_sha: object | None = None,
) -> tuple[bool | None | str, str]:
    """Answer only from a verified landing receipt when the lane ref is gone.

    Lane-row and ``latest_lane_landing`` SHAs are projections: without a
    verified receipt they refuse the close and keep the lane for recovery.
    Failed or incomplete store, receipt, or integration-ref reads are an
    explicit refuse result. ``unrecoverable`` is reserved for complete reads
    that found no projection and no matching receipt.
    """
    try:
        if landing_sha is not None:
            recorded = _recorded_projection_sha(landing_sha)
        else:
            recorded = _lookup_recorded_landing_sha(task_ref=task_ref, lane_id=lane_id)
    except _AbsentBranchEvidenceReadFailed as exc:
        return True, exc.reason

    tip_sha, tip_state = _resolve_commit_ref_for_absent_branch(orchestrator_root, integration_tip)
    if tip_state != "resolved" or tip_sha is None:
        return True, REASON_ABSENT_BRANCH_EVIDENCE_READ_FAILED
    try:
        receipt_sha = _lookup_integration_receipt_landed_revision(
            orchestrator_root,
            task_ref=task_ref,
            lane_id=lane_id,
            integration_tip=tip_sha,
        )
    except _AbsentBranchEvidenceReadFailed as exc:
        return True, exc.reason
    if receipt_sha is not None:
        return ABSENT_LANE_BRANCH_WORK_LANDED, "empty_lane_absent_branch_work_landed"
    if recorded is not None:
        return True, "absent_branch_landing_projection_unverified"
    return ABSENT_LANE_BRANCH_UNRECOVERABLE, REASON_ABSENT_BRANCH_EVIDENCE_NEVER_CAPTURED


def _lane_created_at_epoch(created_at: object) -> int | None:
    """Normalise a lane-row ``created_at`` stamp to a unix epoch seconds value.

    SQLite ``datetime('now')`` strings are treated as UTC when timezone-naive,
    matching git ``%ct`` (UTC-based unix time) so the two can be compared in
    one reference frame. Missing or unparseable values yield None — callers
    must not guess.
    """
    if not isinstance(created_at, str) or not created_at.strip():
        return None
    raw = created_at.strip().replace("T", " ")
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                dt = datetime.strptime(raw[:19] if len(raw) >= 19 else raw, fmt)
                break
            except ValueError:
                continue
        else:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return int(dt.timestamp())


def _registered_lane_worktree_path(orchestrator_root: Path, lane_branch: str) -> str | None:
    """Return the registered linked worktree attached to ``lane_branch``."""
    listing = _git_stdout(orchestrator_root, "worktree", "list", "--porcelain")
    if not listing:
        return None
    branch_ref = lane_branch.strip()
    if not branch_ref.startswith("refs/heads/"):
        branch_ref = f"refs/heads/{branch_ref}"
    for block in re.split(r"\n\s*\n", listing):
        worktree_path: str | None = None
        worktree_branch: str | None = None
        for line in block.splitlines():
            if line.startswith("worktree "):
                worktree_path = line[len("worktree ") :]
            elif line.startswith("branch "):
                worktree_branch = line[len("branch ") :].strip()
        if worktree_path and worktree_branch == branch_ref:
            return worktree_path
    return None


def _worktree_reflog_tip_evidence(
    worktree_path: str | Path | None,
    lane_branch: str | None,
    tip_sha: str,
    *,
    lane_created_at: object | None,
) -> str | None:
    """Classify a lane tip only from its linked-worktree HEAD reflog identity.

    The initial HEAD reflog entry records the exact commit checked out when the
    lane worktree was registered. A still-current initial SHA with no commit
    event proves the lane has not advanced; a current tip recorded by a commit
    event proves work even when commit and row timestamps share a second. The
    registration stamp is used only to reject a worktree unrelated to a row
    whose creation time is known. Missing or malformed reflog evidence leaves
    the timestamp fallback responsible for a fail-closed answer.
    """
    if not worktree_path or not isinstance(lane_branch, str) or not lane_branch.strip():
        return None
    marker = Path(worktree_path) / ".git"
    try:
        marker_lines = marker.read_text(encoding="utf-8").splitlines()
        if not marker_lines or not marker_lines[0].strip().lower().startswith("gitdir:"):
            return None
        pointer = marker_lines[0].split(":", 1)[1].strip()
        if not pointer:
            return None
        admin = Path(pointer)
        if not admin.is_absolute():
            admin = marker.parent / admin
        admin = admin.resolve()
        head = (admin / "HEAD").read_text(encoding="utf-8").strip()
        expected_ref = lane_branch.strip()
        if not expected_ref.startswith("refs/heads/"):
            expected_ref = f"refs/heads/{expected_ref}"
        if head != f"ref: {expected_ref}":
            return None
        registered_epoch = int((admin / "gitdir").stat().st_mtime)
        log_lines = (admin / "logs" / "HEAD").read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError, ValueError):
        return None

    created_epoch = _lane_created_at_epoch(lane_created_at)
    if lane_created_at is not None and created_epoch is None:
        return None
    if created_epoch is not None and abs(registered_epoch - created_epoch) > LANE_TIMESTAMP_SKEW_TOLERANCE_S:
        return None
    if not log_lines:
        return None

    first = log_lines[0].split(maxsplit=2)
    if len(first) < 2 or first[0] != "0" * 40 or not _is_full_commit_sha(first[1]):
        return None
    initial_sha = first[1].lower()
    tip = tip_sha.lower()
    commit_shas: set[str] = set()
    for line in log_lines[1:]:
        fields = line.split(maxsplit=2)
        if len(fields) < 2 or not _is_full_commit_sha(fields[1]):
            continue
        message = line.partition("\t")[2].lower()
        if message.startswith("commit"):
            commit_shas.add(fields[1].lower())

    if tip == initial_sha and not commit_shas:
        return "empty"
    if tip in commit_shas:
        return "own"
    return None


def _lane_branch_never_produced_commits(
    orchestrator_root: Path,
    integration_tip: str,
    lane_branch: str,
    *,
    task_ref: str,
    lane_id: str,
    lane_created_at: object | None = None,
    landing_sha: object | None = None,
) -> tuple[bool | None | str, str]:
    """Detect a lane cut that never diverged from the integration line.

    Containment alone cannot separate a real landing from a branch that was
    cut from the tip and never received a commit — both yield an empty
    ``tip..branch`` range. The manifest ``base_sha`` arm is refusal-only:
    tip equals base refuses; tip differs does not authorise a close — lineage
    (and tip-vs-created) still run. First-parent reachability refuses empty
    cuts that sit on the integration line. Off that line, a tip whose
    committer date predates the lane row cannot have been authored by the
    lane, so the close is refused; when either stamp is missing the result
    is undecidable (leave the lane open) rather than "produced work".

    An absent lane-branch ref is terminal, not a retry. Only a verified
    receipt naming this task and lane can produce the tagged
    ``ABSENT_LANE_BRANCH_WORK_LANDED`` result. A recorded landing SHA without
    that receipt is a projection and returns the refuse bit. Failed store,
    receipt, or ref reads also return the refuse bit; ``unrecoverable`` is
    reserved for complete reads with neither a projection nor a receipt.
    This function never writes or deletes a lane row.

    Returns ``(True, reason)`` to refuse close, ``(False, "")`` when the
    branch produced work, ``(None, reason)`` when the check cannot decide,
    ``(ABSENT_LANE_BRANCH_WORK_LANDED, reason)`` when an absent branch has a
    verified landing receipt in the integration tip, and
    ``(ABSENT_LANE_BRANCH_UNRECOVERABLE, reason)`` when all reads succeeded
    and neither a projection nor a receipt was found. Callers must branch on
    those tags; the refuse bit is never True for the landed or unrecoverable
    cases.
    """
    branch_tip, branch_state = _resolve_commit_ref_for_absent_branch(orchestrator_root, lane_branch)
    if branch_state == "failed":
        return True, REASON_ABSENT_BRANCH_EVIDENCE_READ_FAILED
    if branch_state == "absent":
        return _absent_lane_branch_never_produced_answer(
            orchestrator_root,
            integration_tip,
            task_ref=task_ref,
            lane_id=lane_id,
            landing_sha=landing_sha,
        )
    tip_sha, tip_state = _resolve_commit_ref_for_absent_branch(orchestrator_root, integration_tip)
    if tip_state != "resolved" or tip_sha is None:
        return None, "empty_lane_integration_tip_unresolvable"
    branch_tip = branch_tip.lower()

    try:
        base_sha = _lane_manifest_base_sha(orchestrator_root, task_ref, lane_id)
    except ValueError:
        return None, "empty_lane_manifest_base_sha_unresolvable"
    if base_sha is not None and branch_tip == base_sha:
        return True, "empty_lane_branch_equals_manifest_base_sha"
    # Manifest inequality is not proof of work — fall through.

    on_lineage = _lane_branch_on_first_parent_lineage(orchestrator_root, tip_sha, branch_tip)
    if on_lineage is None:
        return None, "empty_lane_first_parent_lineage_unresolvable"
    if on_lineage:
        return True, "empty_lane_branch_on_first_parent_lineage"

    created_epoch = _lane_created_at_epoch(lane_created_at)
    # The worktree HEAD reflog can distinguish a never-advanced checkout from
    # a real lane commit without comparing clocks. Only use it when its
    # registration belongs to this row; an unrelated/stale worktree is not
    # lane evidence.
    reflog_evidence = None
    if created_epoch is not None:
        worktree_path = _registered_lane_worktree_path(orchestrator_root, lane_branch)
        reflog_evidence = _worktree_reflog_tip_evidence(
            worktree_path,
            lane_branch,
            branch_tip,
            lane_created_at=lane_created_at,
        )
    if reflog_evidence == "empty":
        return True, "empty_lane_branch_equals_worktree_start_sha"
    if reflog_evidence == "own":
        return False, ""

    # Off the first-parent chain: empty cut from a merged feature tip, or a
    # real no-ff landing. Without stronger identity evidence, use the lane row.
    tip_epoch = _commit_committer_epoch(orchestrator_root, branch_tip)
    if tip_epoch is None:
        return None, "empty_lane_branch_tip_committer_unresolvable"
    if created_epoch is None:
        return None, "empty_lane_created_at_unresolvable"
    if tip_epoch < created_epoch - LANE_TIMESTAMP_SKEW_TOLERANCE_S:
        return True, "empty_lane_branch_tip_predates_lane_created_at"
    if tip_epoch > created_epoch + LANE_TIMESTAMP_SKEW_TOLERANCE_S:
        return False, ""
    return None, "empty_lane_timestamp_inconclusive"


def no_ff_landing_enabled(orchestrator_root: Path, task_ref: str) -> bool:
    """Read the manifest landing policy; absence or any error means OFF."""
    try:
        if str(SCRIPT_DIR) not in sys.path:
            sys.path.insert(0, str(SCRIPT_DIR))
        from lane_manifest import load_manifest  # noqa: PLC0415

        manifest = load_manifest(task_ref, orchestrator_root=str(orchestrator_root))
        policy = manifest.get("landing_policy")
        return isinstance(policy, dict) and policy.get("no_ff_merge") is True
    except Exception as exc:  # noqa: BLE001 -- policy errors preserve current behavior
        logger.warning(
            "lane_no_ff_policy_fallback task=%s error=%s",
            task_ref,
            exc,
        )
        return DEFAULT_NO_FF_LANDING


def _no_ff_prospective_tree(repo: Path, ours: str, theirs: str) -> str | None:
    """Return the clean merge-tree OID, or None if conflicted/unavailable."""
    try:
        result = subprocess.run(
            ["git", "-C", str(repo), "merge-tree", "--write-tree", ours, theirs],
            capture_output=True,
            text=True,
            check=False,
            timeout=_CONTAINMENT_GIT_TIMEOUT_SECONDS,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    lines = result.stdout.strip().splitlines()
    sha = lines[0].strip() if lines else ""
    return sha if _FULL_COMMIT_SHA_RE.fullmatch(sha) else None


def _pure_ancestry_binder_receipt(
    repo: Path,
    integration_ref: str,
    lane_branch: str,
) -> dict[str, Any] | None:
    """Return a typed outcome when a no-ff merge can change ancestry only.

    ``merge-tree --write-tree`` is deliberately an observation-only probe. A
    missing ref, unsupported Git, non-zero merge-tree exit, malformed output,
    or any other probe failure returns ``None`` so the caller retains the
    ordinary content-gated path. Tree identity, rather than commit counts,
    is the only positive binder evidence.
    """
    if not integration_ref or not lane_branch:
        return None
    integration_tip = _rev_parse_sha(repo, integration_ref)
    lane_tip = _rev_parse_sha(repo, lane_branch)
    integration_tree = _git_stdout(repo, "rev-parse", f"{integration_ref}^{{tree}}")
    if (
        not _is_full_commit_sha(integration_tip)
        or not _is_full_commit_sha(lane_tip)
        or not integration_tree
        or not _FULL_COMMIT_SHA_RE.fullmatch(integration_tree)
    ):
        return None
    prospective_tree = _no_ff_prospective_tree(repo, integration_ref, lane_branch)
    if prospective_tree != integration_tree:
        return None
    return {
        "outcome": NO_FF_TOPOLOGY_SUPERSEDED,
        "reason": "prospective_tree_equals_integration_tree",
        "integration_ref": integration_ref,
        "integration_tip": integration_tip,
        "integration_tree": integration_tree,
        "lane_branch": lane_branch,
        "lane_tip": lane_tip,
        "prospective_tree": prospective_tree,
        "gate_skipped": True,
    }


def _emit_landing_outcome(
    log: Any | None,
    *,
    task_ref: str,
    lane_id: str,
    receipt: dict[str, Any],
) -> None:
    """Emit one structured landing receipt without making logging a gate."""
    payload: dict[str, Any] = {
        "task_ref": task_ref,
        "lane_id": lane_id,
        **receipt,
        "gate_skipped": receipt.get("gate_skipped") is True,
    }
    _safe_log(
        log,
        "INFO",
        "lane_landing_outcome",
        receipt=payload,
        landing_outcome=payload,
        **payload,
    )
    logger.info("lane_landing_outcome %s", json.dumps(payload, sort_keys=True))


def _no_ff_tree_delta(repo: Path, intake_tree: str, prospective_tree: str) -> list[str]:
    """Paths that differ between the post-intake tree and a prospective merge tree.

    Compare trees, not owned-path names. An empty list means byte-identical
    trees. Unresolvable operands fail closed with a sentinel path so a
    comparison outage cannot look like identity.
    """
    if not intake_tree or not prospective_tree:
        return ["<unresolved-tree>"]
    if intake_tree == prospective_tree:
        return []
    raw = _git_stdout(repo, "diff", "--name-only", intake_tree, prospective_tree)
    if raw is None:
        return ["<unresolved-tree-delta>"]
    paths = [line for line in raw.splitlines() if line.strip()]
    if not paths:
        return ["<tree-identity-mismatch>"]
    return paths


def _refuse_no_ff_ownership(
    log: Any | None,
    *,
    lane_id: str,
    branch: str,
    offending_paths: list[str],
    intake_tree: str,
    prospective_tree: str,
) -> None:
    _safe_log(
        log,
        "WARNING",
        "lane_no_ff_ownership_refused",
        lane=lane_id,
        branch=branch,
        offending_paths=offending_paths,
        intake_tree=intake_tree,
        prospective_tree=prospective_tree,
    )
    logger.warning(
        "lane_no_ff_ownership_refused lane=%s paths=%s",
        lane_id,
        offending_paths,
    )


def _run_no_ff_git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """Run one actuator git command under the landing/recovery time bound."""
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
        timeout=_CONTAINMENT_GIT_TIMEOUT_SECONDS,
    )


_DEFAULT_LANDING_LOCK_WAIT_SECONDS = 120.0
_LANDING_LOCK_POLL_INTERVAL_SECONDS = 0.1


def _landing_lock_wait_bound(wait_seconds: float | None) -> float:
    """Resolve a finite landing-lock wait bound from the call or environment."""
    source = "WORKBAY_LANDING_LOCK_WAIT_SECONDS" if wait_seconds is None else "argument"
    value = os.environ.get(source) if wait_seconds is None else wait_seconds
    if value is None:
        return _DEFAULT_LANDING_LOCK_WAIT_SECONDS
    try:
        parsed = float(value)
        if not math.isfinite(parsed) or parsed < 0:
            raise ValueError("wait must be finite and nonnegative")
    except (TypeError, ValueError, OverflowError) as exc:
        if wait_seconds is not None:
            raise ValueError(f"landing_lock_wait_invalid source=argument value={value!r}") from exc
        logger.warning(
            "landing_lock_wait_invalid source=%s value=%r fallback=%s",
            source,
            value,
            _DEFAULT_LANDING_LOCK_WAIT_SECONDS,
        )
        return _DEFAULT_LANDING_LOCK_WAIT_SECONDS
    return parsed


def _landing_lock_holder(path: Path) -> tuple[dict[str, Any] | None, str | None]:
    """Read attributable lock metadata, failing closed when an older writer left none."""
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None, "holder_unknown"
    if not isinstance(raw, dict):
        return None, "holder_unknown"
    pid = raw.get("pid")
    operation = raw.get("operation")
    lane = raw.get("lane")
    started_at = raw.get("started_at")
    if (
        not isinstance(pid, int)
        or isinstance(pid, bool)
        or pid <= 0
        or not isinstance(operation, str)
        or not operation
        or not isinstance(lane, str)
        or not isinstance(started_at, str)
    ):
        return None, "holder_unknown"
    try:
        parsed_started_at = datetime.fromisoformat(started_at.replace("Z", "+00:00"))
        if parsed_started_at.tzinfo is None:
            parsed_started_at = parsed_started_at.replace(tzinfo=timezone.utc)
    except ValueError:
        return None, "holder_unknown"
    holder: dict[str, Any] = {
        "pid": pid,
        "operation": operation,
        "lane": lane,
        "started_at": started_at,
        "age_seconds": max(0.0, (datetime.now(timezone.utc) - parsed_started_at).total_seconds()),
    }
    thread_id = raw.get("thread_id")
    if isinstance(thread_id, int) and not isinstance(thread_id, bool) and thread_id > 0:
        holder["thread_id"] = thread_id
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        holder["stale"] = True
    except PermissionError:
        pass
    except OverflowError:
        return None, "holder_unknown"
    except OSError:
        return None, "holder_unknown"
    return holder, None


@contextmanager
def _landing_mutation_lock(
    repo: Path,
    *,
    wait_seconds: float | None = None,
    operation: str = "land",
    lane: str | None = None,
    lock_details: dict[str, Any] | None = None,
    inherit_for_reclaim: bool = False,
):
    """Coordinate actuators with a nonblocking lock by default.

    Attached retirement can extend the shared Handoff reservation to Git children.
    """
    wait_bound = 0.0 if wait_seconds is None else _landing_lock_wait_bound(wait_seconds)
    try:
        git_dir = repo / ".git"
        if git_dir.is_file():
            pointer = git_dir.read_text().strip()
            if not pointer.startswith("gitdir: "):
                raise ValueError("invalid gitdir pointer")
            git_dir = repo / pointer.removeprefix("gitdir: ").strip()
        common_dir = git_dir
        if (git_dir / "commondir").is_file():
            common = (git_dir / "commondir").read_text().strip()
            if not common:
                raise ValueError("empty commondir")
            common_dir = git_dir / common
        if not common_dir.is_dir():
            common = _git_stdout(repo, "rev-parse", "--git-common-dir")
            candidate = repo / common if isinstance(common, str) and common else None
            common_dir = candidate if candidate is not None and candidate.is_dir() else repo / ".git"
        if not common_dir.is_dir():
            raise ValueError("common git directory unavailable")
        handle = (common_dir / "workbay-landing.lock").open("a")
    except (OSError, ValueError):
        logger.warning("landing_lock_unavailable repo=%s", repo)
        yield None
        return
    with handle:
        started = time.monotonic()
        deadline = started + wait_bound
        first_attempt = True
        while True:
            if not first_attempt and time.monotonic() >= deadline:
                acquired = False
                break
            first_attempt = False
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
                break
            except BlockingIOError:
                acquired = False
            except OSError:
                logger.warning("landing_lock_unavailable repo=%s", repo)
                if lock_details is not None:
                    lock_details.update(waited_seconds=time.monotonic() - started)
                yield None
                return

            holder, holder_reason = _landing_lock_holder(Path(handle.name))
            if (
                holder is not None
                and holder.get("pid") == os.getpid()
                and holder.get("thread_id") == threading.get_ident()
            ):
                # Only this thread's synchronous re-entry cannot release its
                # outer lock while waiting. Other threads can release theirs.
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(_LANDING_LOCK_POLL_INTERVAL_SECONDS, remaining))

        waited_seconds = max(0.0, time.monotonic() - started)
        if lock_details is not None:
            lock_details.update(
                waited_seconds=waited_seconds,
                lock_holder=holder if not acquired else None,
                lock_holder_reason=holder_reason if not acquired else None,
            )
        if not acquired:
            yield False
            return

        metadata = {
            "pid": os.getpid(),
            "thread_id": threading.get_ident(),
            "operation": operation,
            "lane": lane or "unknown",
            "started_at": datetime.now(timezone.utc).isoformat(),
        }
        try:
            handle.seek(0)
            handle.truncate()
            handle.write(json.dumps(metadata, sort_keys=True, separators=(",", ":")))
            handle.flush()
            os.fsync(handle.fileno())
        except OSError:
            logger.warning("landing_lock_metadata_unavailable repo=%s", repo)
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            yield None
            return
        if inherit_for_reclaim:
            from workbay_orchestrator_mcp.lane_reaping import _inherit_reclaim_lock  # noqa: PLC0415

            # Close our descriptor on exit. LOCK_UN would also unlock the
            # inherited description while a Git child could still use it.
            with _inherit_reclaim_lock(handle.fileno()):
                yield True
        else:
            try:
                yield True
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _no_ff_merge_heads(repo: Path) -> list[str]:
    """Read all pending parents, including malformed/octopus metadata."""
    path = _run_no_ff_git(repo, "rev-parse", "--git-path", "MERGE_HEAD")
    if path.returncode != 0 or not path.stdout.strip():
        raise OSError("unresolved merge metadata path")
    metadata = repo / path.stdout.strip()
    try:
        return metadata.read_text().splitlines() or [""]
    except FileNotFoundError:
        return []


def _finalize_no_ff_merge(repo: Path, receipt: str, lane_tip: str) -> bool:
    """Quit only a proven published transaction with an unchanged clean tree."""
    try:
        tree = _git_stdout(repo, "rev-parse", f"{receipt}^{{tree}}")

        def unchanged() -> bool:
            status = _run_no_ff_git(repo, "status", "--porcelain", "--untracked-files=no")
            index = _run_no_ff_git(repo, "write-tree")
            return bool(
                tree
                and _rev_parse_sha(repo, "HEAD") == receipt
                and status.returncode == 0
                and not status.stdout.strip()
                and index.returncode == 0
                and index.stdout.strip() == tree
            )

        heads = _no_ff_merge_heads(repo)
        if heads not in ([], [lane_tip]) or not unchanged():
            return False
        if heads:
            quit_merge = _run_no_ff_git(repo, "merge", "--quit")
            if quit_merge.returncode != 0:
                return False
        return not _no_ff_merge_heads(repo) and unchanged()
    except (OSError, subprocess.TimeoutExpired, UnicodeError):
        return False


def _restore_no_ff_landing(
    repo: Path,
    *,
    lane_id: str,
    tip_before: str,
    tree_before: str,
    merge_receipt: str | None = None,
    lane_tip: str | None = None,
) -> tuple[str, str]:
    """Bound and verify recovery after an incomplete or rejected merge."""
    try:
        if not _rev_parse_sha(repo, "HEAD") or not _git_stdout(repo, "rev-parse", "HEAD^{tree}"):
            raise RuntimeError(f"unresolved recovery fingerprint for lane {lane_id}")
        merge_head = _run_no_ff_git(repo, "rev-parse", "-q", "--verify", "MERGE_HEAD")
        if merge_head.returncode == 0:
            if not lane_tip or _no_ff_merge_heads(repo) != [lane_tip] or _rev_parse_sha(repo, "HEAD") != tip_before:
                raise RuntimeError(f"unproven merge recovery state for lane {lane_id}")
            abort = _run_no_ff_git(repo, "merge", "--abort")
            if abort.returncode != 0:
                raise RuntimeError(
                    f"git merge --abort failed for lane {lane_id}: {abort.stderr.strip() or 'no stderr'}"
                )

        restored_tip = _rev_parse_sha(repo, "HEAD")
        restored_tree = _git_stdout(repo, "rev-parse", "HEAD^{tree}")
        if not restored_tip or not restored_tree:
            raise RuntimeError(f"unresolved recovery fingerprint for lane {lane_id}")
        if restored_tip != tip_before or restored_tree != tree_before:
            status = _run_no_ff_git(repo, "status", "--porcelain", "--untracked-files=no")
            if (
                not merge_receipt
                or restored_tip != merge_receipt
                or status.returncode != 0
                or status.stdout.strip()
                or _rev_parse_sha(repo, "HEAD^1") != tip_before
            ):
                raise RuntimeError(f"unproven merge recovery state for lane {lane_id}")
            # The status probe is evidence, not exclusion against later writers.
            # Checkout refuses tracked edits and untracked obstructions at the
            # tree update. Explicitly protect ignored files too; reset --keep
            # and read-tree both allow those to be overwritten.
            branch = _run_no_ff_git(repo, "symbolic-ref", "-q", "HEAD")
            if branch.returncode not in (0, 1):
                raise RuntimeError(f"unresolved recovery branch for lane {lane_id}")
            reset = _run_no_ff_git(repo, "checkout", "--no-overwrite-ignore", "--detach", tip_before)
            if reset.returncode != 0:
                raise RuntimeError(
                    f"git recovery tree update failed for lane {lane_id}: {reset.stderr.strip() or 'no stderr'}"
                )
            if branch.returncode == 0:
                branch_ref = branch.stdout.strip()
                publish = _run_no_ff_git(repo, "update-ref", branch_ref, tip_before, merge_receipt)
                if publish.returncode != 0:
                    raise RuntimeError(
                        f"git recovery publication failed for lane {lane_id}: {publish.stderr.strip() or 'no stderr'}"
                    )
                attach = _run_no_ff_git(repo, "symbolic-ref", "HEAD", branch_ref)
                if attach.returncode != 0:
                    raise RuntimeError(f"git recovery branch attachment failed for lane {lane_id}")
            restored_tip = _rev_parse_sha(repo, "HEAD")
            restored_tree = _git_stdout(repo, "rev-parse", "HEAD^{tree}")
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"bounded git recovery failed for lane {lane_id}: {exc}") from exc

    if restored_tip != tip_before or restored_tree != tree_before:
        raise RuntimeError(f"git merge recovery did not restore integration tip/tree for lane {lane_id}")
    return restored_tip, restored_tree


def _no_ff_containment_failure_reason(contained: bool | str | None) -> str:
    """Map the containment probe's typed non-success arms to telemetry."""
    if contained is None:
        return "absence_of_evidence"
    if contained == "timeout":
        return "containment_probe_timeout"
    if contained == "empty":
        return "empty_lane"
    return "commits_outside_candidate"


def _merge_lane_no_ff(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    *,
    path_restricted_intake: bool = False,
    tested_sha: str | None = None,
    trailers: Sequence[str] | None = None,
    run_id: str | None = None,
    _lock_held: bool = False,
    log: Any | None = None,
) -> bool:
    """Land a whole branch, restoring the original tip/tree on failure.

    Whole-branch success requires verified parents and commit containment,
    allowing main-side supersession (implementation note L6.3). Tree identity is not a
    landing fact: a legitimate merge can differ from both parent trees.

    After path-restricted intake, callers must set ``path_restricted_intake``:
    this additionally refuses any tree delta that imports excluded content.
    ``False`` means topology declined and the caller must fail closed, even
    when the product remains landed through that prior intake. Merge and
    recovery commands are bounded; recovery verifies the original tip/tree.
    """
    if trailers is not None:
        if any(not isinstance(line, str) for line in trailers):
            raise ValueError("trailers must contain only strings")
        if not isinstance(run_id, str) or re.fullmatch(r"[0-9a-f]{32}", run_id) is None:
            raise ValueError("run_id must be 32 lowercase hexadecimal characters when trailers are supplied")
        run_marker = f"Workbay-Landing-Run: {run_id}"
        if sum(line == run_marker for line in trailers) != 1:
            raise ValueError("trailers must contain exactly one matching Workbay-Landing-Run line")
    if not _lock_held:
        with _landing_mutation_lock(orchestrator_root, operation="merge_lane_no_ff", lane=lane_id) as acquired:
            if not acquired:
                _safe_log(
                    log,
                    "WARNING",
                    "lane_no_ff_merge_fallback",
                    lane=lane_id,
                    reason="landing_lock_unavailable" if acquired is None else "mutation_lock_held",
                )
                return False
            return _merge_lane_no_ff(
                orchestrator_root,
                task_ref,
                lane_id,
                path_restricted_intake=path_restricted_intake,
                tested_sha=tested_sha,
                trailers=trailers,
                run_id=run_id,
                log=log,
                _lock_held=True,
            )
    lane_branch = tested_sha or _resolve_lane_branch(orchestrator_root, task_ref, lane_id)
    if not lane_branch:
        _safe_log(
            log,
            "WARNING",
            "lane_no_ff_merge_fallback",
            lane=lane_id,
            reason="branch_unresolved",
            conflicting_paths=[],
        )
        logger.warning("lane_no_ff_merge_fallback lane=%s reason=branch_unresolved conflicting_paths=[]", lane_id)
        return False

    lane_tip = _rev_parse_sha(orchestrator_root, lane_branch)
    if not _is_full_commit_sha(lane_tip):
        return False
    lane_branch = lane_tip
    merge_marker = f"Workbay-Landing-Run: {run_id or uuid4().hex}"
    merge_message = f"Land {lane_id}\n\n" + ("\n".join(trailers) if trailers is not None else merge_marker)
    merge_receipt = None
    tip_before = _rev_parse_sha(orchestrator_root, "HEAD")
    tree_before = _git_stdout(orchestrator_root, "rev-parse", "HEAD^{tree}")
    if not _is_full_commit_sha(tip_before) or not tree_before:
        _safe_log(
            log,
            "WARNING",
            "lane_no_ff_merge_fallback",
            lane=lane_id,
            reason="integration_tip_unresolved",
            conflicting_paths=[],
        )
        return False

    # Existing state belongs to this retry only if durable identity and exact
    # topology prove publication. Never abort a pre-existing unfinished merge.
    recovering = False
    try:
        pending_heads = _no_ff_merge_heads(orchestrator_root)
        if pending_heads:
            proof = _git_stdout(orchestrator_root, "show", "-s", "--format=%P%n%B", "HEAD") or ""
            lines = proof.splitlines()
            parents = lines[0].split() if lines else []
            if (
                not run_id
                or not tested_sha
                or pending_heads != [lane_tip]
                or len(parents) != 2
                or parents[1] != lane_tip
                or merge_marker not in lines[1:]
                or (trailers is not None and lines[-len(trailers) :] != list(trailers))
                or path_restricted_intake
            ):
                _safe_log(log, "WARNING", "lane_no_ff_merge_fallback", lane=lane_id, reason="merge_in_progress")
                return False
            tip_before = parents[0]
            tree_before = _git_stdout(orchestrator_root, "rev-parse", f"{tip_before}^{{tree}}")
            if not tree_before:
                return False
            recovering = True
    except (OSError, subprocess.TimeoutExpired, UnicodeError):
        return False

    # Fail closed before mutation: recovery must never discard prior edits.
    try:
        status = _run_no_ff_git(orchestrator_root, "status", "--porcelain", "--untracked-files=no")
    except (OSError, subprocess.TimeoutExpired):
        status = None
    if status is None or status.returncode != 0 or status.stdout.strip():
        _safe_log(log, "WARNING", "lane_no_ff_merge_fallback", lane=lane_id, reason="integration_dirty_or_unresolved")
        return False

    prospective = _no_ff_prospective_tree(orchestrator_root, "HEAD", lane_branch) if path_restricted_intake else None
    if prospective is not None:
        offending = _no_ff_tree_delta(orchestrator_root, tree_before, prospective)
        if offending:
            _refuse_no_ff_ownership(
                log,
                lane_id=lane_id,
                branch=lane_branch,
                offending_paths=offending,
                intake_tree=tree_before,
                prospective_tree=prospective,
            )
            raise NoFfLandingOwnershipError(lane_id, offending)

    try:
        merge_args = ["merge", "--no-ff", "--no-edit"]
        if trailers is not None:
            merge_args.append("--no-log")
        merge = (
            subprocess.CompletedProcess(merge_args, 0, "", "")
            if recovering
            else _run_no_ff_git(orchestrator_root, *merge_args, "-m", merge_message, lane_branch)
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        merge = None
        merge_error = str(exc)
    else:
        merge_error = merge.stderr.strip()

    if (merge is not None and merge.returncode == 0) or _rev_parse_sha(orchestrator_root, "HEAD") != tip_before:
        new_head = _rev_parse_sha(orchestrator_root, "HEAD")
        proof = _git_stdout(orchestrator_root, "show", "-s", "--format=%P%n%B", new_head or "HEAD") or ""
        proof_lines = proof.splitlines()
        proof_message_lines = proof_lines[1:] if proof_lines else []
        trailers_match = trailers is None or proof_message_lines[-len(trailers) :] == list(trailers)
        if (
            new_head
            and new_head != tip_before
            and proof_lines[:1] == [f"{tip_before} {lane_tip}"]
            and merge_marker in proof_lines
            and trailers_match
        ):
            merge_receipt = new_head
            if not _finalize_no_ff_merge(orchestrator_root, merge_receipt, lane_tip):
                _safe_log(
                    log, "WARNING", "lane_no_ff_merge_fallback", lane=lane_id, reason="merge_finalization_unverified"
                )
                return False
        else:
            _safe_log(log, "WARNING", "lane_no_ff_merge_fallback", lane=lane_id, reason="merge_refused")
            return False
        tree_after = _git_stdout(orchestrator_root, "rev-parse", "HEAD^{tree}") or ""
        drifted = _no_ff_tree_delta(orchestrator_root, tree_before, tree_after) if path_restricted_intake else []
        if drifted:
            _restore_no_ff_landing(
                orchestrator_root,
                lane_id=lane_id,
                tip_before=tip_before,
                tree_before=tree_before,
                merge_receipt=merge_receipt,
            )
            _refuse_no_ff_ownership(
                log,
                lane_id=lane_id,
                branch=lane_branch,
                offending_paths=drifted,
                intake_tree=tree_before,
                prospective_tree=tree_after,
            )
            raise NoFfLandingOwnershipError(lane_id, drifted)

        lane_tip = _rev_parse_sha(orchestrator_root, lane_branch)
        landing_sha = _rev_parse_sha(orchestrator_root, "HEAD")
        first_parent = _rev_parse_sha(orchestrator_root, "HEAD^1")
        second_parent = _rev_parse_sha(orchestrator_root, "HEAD^2")
        contained = (
            _lane_branch_contained_in(
                orchestrator_root,
                landing_sha,
                lane_branch,
                allow_candidate_tip=True,
                target_tip_before_landing=tip_before,
            )
            if _is_full_commit_sha(landing_sha)
            else None
        )
        refusal_reason = ""
        if not _is_full_commit_sha(landing_sha):
            refusal_reason = "landing_sha_unresolved"
        elif landing_sha != merge_receipt or first_parent != tip_before or second_parent != lane_tip:
            refusal_reason = "landing_topology_unverified"
        elif contained is not True:
            refusal_reason = _no_ff_containment_failure_reason(contained)

        if refusal_reason:
            restored_tip, restored_tree = _restore_no_ff_landing(
                orchestrator_root,
                lane_id=lane_id,
                tip_before=tip_before,
                tree_before=tree_before,
                merge_receipt=merge_receipt,
            )
            fields = {
                "lane": lane_id,
                "branch": lane_branch,
                "reason": refusal_reason,
                "contained": contained,
                "merge_receipt": merge_receipt,
                "tip_before": tip_before,
                "tree_before": tree_before,
                "restored_tip": restored_tip,
                "restored_tree": restored_tree,
            }
            _safe_log(log, "WARNING", "lane_no_ff_merge_fallback", **fields)
            logger.warning("lane_no_ff_merge_fallback %s", json.dumps(fields, sort_keys=True))
            return False

        _safe_log(
            log,
            "INFO",
            "lane_no_ff_merge_landed",
            lane=lane_id,
            branch=lane_branch,
            verified_sha=landing_sha,
            merge_receipt=merge_receipt,
        )
        return True

    if classify_git_failure(merge_error) == "git_index_lock_held":
        tip_after = _git_stdout(orchestrator_root, "rev-parse", "HEAD")
        tree_after = _git_stdout(orchestrator_root, "rev-parse", "HEAD^{tree}")
        reason = "merge_blocked_git_index_lock_held"
        fields = {
            "lane": lane_id,
            "branch": lane_branch,
            "reason": reason,
            "message": reason,
            "conflicting_paths": [],
            "error": merge_error[-512:],
            "tip_before": tip_before,
            "tree_before": tree_before,
            "restored_tip": tip_after,
            "restored_tree": tree_after,
        }
        _safe_log(log, "WARNING", "lane_no_ff_merge_fallback", **fields)
        logger.warning("lane_no_ff_merge_fallback %s", json.dumps(fields, sort_keys=True))
        return False

    # A refused merge owns no new commit. Never reset an unrelated writer's HEAD.
    if _rev_parse_sha(orchestrator_root, "HEAD") != tip_before:
        _safe_log(log, "WARNING", "lane_no_ff_merge_fallback", lane=lane_id, reason="merge_refused")
        return False
    conflicts = _git_stdout(orchestrator_root, "diff", "--name-only", "--diff-filter=U") or ""
    conflicting_paths = [line for line in conflicts.splitlines() if line.strip()]
    tip_after, tree_after = _restore_no_ff_landing(
        orchestrator_root,
        lane_id=lane_id,
        tip_before=tip_before,
        tree_before=tree_before,
        lane_tip=lane_tip,
    )
    reason = "merge_conflict" if conflicting_paths else "merge_refused"
    if not conflicting_paths and classify_git_failure(merge_error) == "git_index_lock_held":
        reason = "merge_blocked_git_index_lock_held"
    fields = {
        "lane": lane_id,
        "branch": lane_branch,
        "reason": reason,
        "message": reason,
        "conflicting_paths": conflicting_paths,
        "error": merge_error[-512:],
        "tip_before": tip_before,
        "tree_before": tree_before,
        "restored_tip": tip_after,
        "restored_tree": tree_after,
    }
    _safe_log(log, "WARNING", "lane_no_ff_merge_fallback", **fields)
    logger.warning("lane_no_ff_merge_fallback %s", json.dumps(fields, sort_keys=True))
    return False


def _intake_lane(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    *,
    dry_run: bool = False,
    log: Any | None = None,
    _lock_held: bool = False,
) -> bool:
    """Run ``make lane-intake`` for a single lane.  Returns True on success."""
    if not dry_run and not _lock_held:
        with _landing_mutation_lock(orchestrator_root, operation="intake", lane=lane_id) as acquired:
            if not acquired:
                _safe_log(
                    log,
                    "WARNING",
                    "lane_content_gate_refused",
                    reason="landing_lock_unavailable" if acquired is None else "mutation_lock_held",
                )
                return False
            return _intake_lane(orchestrator_root, task_ref, lane_id, log=log, _lock_held=True)
    landing_envelope: dict[str, Any] | None = None
    binder_receipt: dict[str, Any] | None = None
    no_ff_enabled = False
    config: dict[str, Any] = {}
    if not dry_run:
        from workbay_orchestrator_mcp.orchestration.lane_ready_set import inspect_landing_ready_set

        if str(SCRIPT_DIR) not in sys.path:
            sys.path.insert(0, str(SCRIPT_DIR))
        from lane_manifest import get_lane_config

        try:
            loaded_config = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root)) or {}
            if isinstance(loaded_config, dict):
                config = loaded_config
        except Exception:  # noqa: BLE001 -- absent/corrupt evidence refuses before mutation
            config = {}

        # Probe the prospective no-ff tree before the content gate. A tree
        # match proves the lane contributes no new integration bytes, so the
        # expensive gate is unnecessary. Any unavailable/ambiguous probe keeps
        # the established gated path (fail closed per the canon).
        no_ff_enabled = no_ff_landing_enabled(orchestrator_root, task_ref)
        if no_ff_enabled:
            lane_branch = _resolve_lane_branch(
                orchestrator_root,
                task_ref,
                lane_id,
                branch_hint=config.get("branch") if isinstance(config.get("branch"), str) else None,
            )
            if lane_branch:
                binder_receipt = _pure_ancestry_binder_receipt(
                    orchestrator_root,
                    "HEAD",
                    lane_branch,
                )
                if binder_receipt is not None:
                    _emit_landing_outcome(
                        log,
                        task_ref=task_ref,
                        lane_id=lane_id,
                        receipt=binder_receipt,
                    )

        if binder_receipt is None:
            landing_envelope = inspect_landing_ready_set(
                orchestrator_root,
                [{"lane_id": lane_id, "branch": config.get("branch"), "content_gate": config.get("content_gate")}],
            )
            if landing_envelope["refused"]:
                _safe_log(log, "WARNING", "lane_content_gate_refused", landing_envelope=landing_envelope)
                logger.warning("lane_content_gate_refused %s", json.dumps(landing_envelope, sort_keys=True))
                return False
    cmd = [
        "make",
        "lane-intake",
        f"TASK={task_ref}",
        f"LANE={lane_id}",
    ]
    if dry_run:
        cmd.append("DRY_RUN=1")
    else:
        if binder_receipt is not None:
            validated_base = binder_receipt.get("integration_tip")
            tested_sha = binder_receipt.get("lane_tip")
        else:
            assert landing_envelope is not None
            validated_base = landing_envelope.get("base_sha")
            tested_sha = landing_envelope["ready"][0]["candidate_sha"]
        if not _is_full_commit_sha(validated_base) or _rev_parse_sha(orchestrator_root, "HEAD") != validated_base:
            _safe_log(log, "WARNING", "lane_content_gate_refused", reason="base_moved", validated_base=validated_base)
            return False
        if not _is_full_commit_sha(tested_sha):
            _safe_log(log, "WARNING", "lane_content_gate_refused", reason="lane_tip_unresolved")
            return False
        cmd.append(f"LANE_TESTED_SHA={tested_sha}")
        cmd.append(f"LANE_BASE_SHA={validated_base}")
    result = subprocess.run(
        cmd,
        cwd=orchestrator_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0 or dry_run:
        return result.returncode == 0
    if no_ff_enabled:
        assert tested_sha is not None
        try:
            produced = _merge_lane_no_ff(
                orchestrator_root,
                task_ref,
                lane_id,
                path_restricted_intake=True,
                tested_sha=tested_sha,
                _lock_held=True,
                log=log,
            )
        except NoFfLandingOwnershipError:
            topology_outcome = NO_FF_TOPOLOGY_REFUSED
        else:
            if produced:
                topology_outcome = NO_FF_TOPOLOGY_SUPERSEDED if binder_receipt is not None else NO_FF_TOPOLOGY_LANDED
            elif binder_receipt is not None:
                # A strictly-behind lane has no merge commit for Git to make,
                # but the proven tree identity still makes it a successful
                # superseded binder. Re-check the unchanged integration tree
                # and ancestry before accepting that no-op outcome.
                current_tip = _rev_parse_sha(orchestrator_root, "HEAD")
                current_tree = _git_stdout(orchestrator_root, "rev-parse", "HEAD^{tree}")
                already_integrated = (
                    _is_full_commit_sha(current_tip)
                    and current_tree == binder_receipt.get("integration_tree")
                    and _git_is_ancestor(orchestrator_root, tested_sha, current_tip) is True
                )
                topology_outcome = NO_FF_TOPOLOGY_SUPERSEDED if already_integrated else NO_FF_TOPOLOGY_DECLINED
            else:
                topology_outcome = NO_FF_TOPOLOGY_DECLINED
        if topology_outcome == NO_FF_TOPOLOGY_REFUSED:
            return False
        if topology_outcome == NO_FF_TOPOLOGY_DECLINED:
            return False
    return True


def _task_branch_landing(
    orchestrator_root: Path,
    *,
    fallback_branch: str = "main",
) -> tuple[str | None, str]:
    """Return (landing SHA, task branch name) for the orchestrator root's HEAD.

    The task branch is the branch checked out at *orchestrator_root* — the same
    reference ``_lane_has_unmerged_commits`` measures lane branches against — so
    its post-intake tip is exactly the SHA at which the lane's work landed.

    Detached HEAD yields the literal string ``\"HEAD\"`` from
    ``rev-parse --abbrev-ref``; treat that as unresolved and fall back to
    *fallback_branch* so ``actor.branch`` is never stamped as ``\"HEAD\"``.

    Non-full SHA stdout (not 40 hex chars) is rejected as unusable evidence.
    """
    sha = _git_stdout(orchestrator_root, "rev-parse", "HEAD")
    if sha is not None and not _is_full_commit_sha(sha):
        sha = None
    branch = _git_stdout(orchestrator_root, "rev-parse", "--abbrev-ref", "HEAD")
    if not branch or branch == "HEAD":
        branch = fallback_branch
    return sha, branch


def record_lane_landing(
    task_ref: str,
    lane_id: str,
    sha: str,
    task_branch: str,
    *,
    log: Any | None = None,
    expected_row: Mapping[str, object] | None = None,
    observed_tip: str | None = None,
    tip_source: str | None = None,
) -> bool:
    """Record ``sha`` as the landing commit for ``lane_id``.

    Returns True when the ledger holds a landing row for this exact SHA
    (freshly inserted or already present), False when the write could not
    be trusted. Tip projection belongs to the guarded close, which commits
    the tip, provenance and merged status together against the original row.
    """
    from workbay_handoff_mcp import record_decision  # noqa: PLC0415

    try:
        session = f"lane-intake-{lane_id}-{sha[:12]}"
        decision = f"lane_landed_{task_ref}_{lane_id}"
        actor = {"commit_sha": sha, "branch": task_branch, "agent": "orchestrator-daemon", "lane_id": lane_id}
        if expected_row is not None:
            from workbay_handoff_mcp.decisions import _record_decision_with_conn  # noqa: PLC0415
            from workbay_handoff_mcp.lanes_recording import (  # noqa: PLC0415
                _get_lane_row,
                _matches_lane_observation,
            )
            from workbay_handoff_mcp.shared_schema import _get_db_connection  # noqa: PLC0415
            from workbay_handoff_mcp.shared_write_context import (  # noqa: PLC0415
                _resolve_write_actor,
                collect_target_context_warnings,
            )

            if not _is_full_commit_sha(observed_tip) or not tip_source:
                return False
            if not all(type(expected_row.get(field)) is int for field in ("id", "identity_seq", "cycle_epoch")):
                return False
            session += f"-{expected_row['identity_seq']}-{expected_row['cycle_epoch']}"
            rationale = json.dumps(
                {"expected_row": dict(expected_row), "tip": observed_tip, "tip_source": tip_source}, sort_keys=True
            )
            # Resolve Git attribution before taking the write lock.
            with _get_db_connection() as conn:
                ctx = _resolve_write_actor(conn, actor, task_ref=task_ref)
                actor_warnings = collect_target_context_warnings(conn, ctx, task_ref=task_ref)
            with _get_db_connection(begin_immediate=True) as conn:
                row = _get_lane_row(conn, task_ref, lane_id)
                if not _matches_lane_observation(row, expected_row):
                    return False
                raw = _record_decision_with_conn(
                    conn,
                    session=session,
                    decision=decision,
                    rationale=rationale,
                    actor=actor,
                    task_ref=task_ref,
                    resolved_ctx=ctx,
                    target_context_warnings=actor_warnings,
                )
        else:
            raw = record_decision(session=session, decision=decision, actor=actor, task_ref=task_ref)
        if isinstance(raw, str):
            raw = json.loads(raw)
        payload = _require_dict_payload(
            raw,
            source=f"record_decision(lane_landed:{lane_id})",
        )
    except Exception as exc:  # noqa: BLE001 — never raise out of intake
        # Catch-all (sqlite OperationalError/IntegrityError, OSError, typed
        # actor-validation faults, JSON/type errors, unexpected RuntimeError):
        # propagating would abort the ordered_ready loop and leave the lane
        # without a ledger row or MERGED. Fail closed → False; recovery heals.
        # Named log so operators can see record faults that are not envelope
        # rejections. Never retry without `actor`: the resolver would fall
        # back to the daemon's own cwd HEAD and persist a WRONG landed_sha.
        # Defensive log: a broken log callable must not convert a handled
        # ledger failure into an escaping exception [RLSE-05]
        # (PLAN0181-S2LOGRAISETWIN-01) — via shared _safe_log [REF-19].
        tb_tail = ""
        try:
            import traceback  # noqa: PLC0415

            tb_tail = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-2000:]
        except Exception:  # noqa: BLE001 — traceback is diagnostic only
            pass
        _safe_log(
            log,
            "ERROR",
            "lane_landing_record_failed",
            lane=lane_id,
            sha=sha,
            error=str(exc),
            error_type=type(exc).__name__,
            traceback_tail=tb_tail,
        )
        return False

    mutation = m if isinstance((m := payload.get("mutation")), dict) else {}
    operation = mutation.get("operation")
    # Match record_reclaim_candidate / record_decision's three-valued operation
    # [AGT-10] (PLAN0181-S2ALLOWDRIFT-01): insert, update, and true noop.
    if not payload.get("ok") or operation not in {"insert", "update", "noop"}:
        # PLAN0181-S2GATE-LOGRAISE-01: sink faults must not escape [AGT-10].
        _safe_log(
            log,
            "ERROR",
            "lane_landing_record_rejected",
            lane=lane_id,
            sha=sha,
            payload=payload,
        )
        return False
    if operation == "noop":
        # Same (task_ref, decision, session) triple: this exact SHA is already
        # on the ledger (decisions.py:302-309). Idempotent replay, not failure.
        # PLAN0181-S2GATE-LOGRAISE-01: INFO sink must not escape either.
        _safe_log(log, "INFO", "lane_landing_already_recorded", lane=lane_id, sha=sha)
    if expected_row is None:
        from workbay_orchestrator_mcp.lanes import _read_landing_receipt_tip  # noqa: PLC0415

        if _read_landing_receipt_tip(lane_id, task_ref, sha) is None:
            logger.warning(
                "lane_landing_tip_projection_pending task_ref=%s lane=%s sha=%s reason=receipt_unavailable",
                task_ref,
                lane_id,
                sha,
            )
    return True


def _canonical_for_digest(
    obj: Any,
    *,
    _depth: int = 0,
    _stack: list[Any] | None = None,
) -> Any:
    """Type-aware, cycle-safe form for observed_digest only [DATA-03][MODEL-03].

    Tags non-str keys and distinguishes list from tuple so JSON key/value
    normalisation cannot collapse distinct maps
    (PLAN0181-S2GATE2-JSON-KEYNORM-COLLIDE-01). Cycles are path-indexed via
    identity (``is``) without calling ``id()`` or ``hash()``
    (PLAN0181-S2GATE2-DIGEST-UNSERIALISABLE-COLLIDE-01). Bounded depth keeps
    the payload finite.
    """
    if _stack is None:
        _stack = []
    if _depth > 64:
        return {"__t": "maxdepth"}
    for i, seen in enumerate(_stack):
        if obj is seen:
            return {"__t": "cycle", "i": i}

    if obj is None or isinstance(obj, bool):
        return obj
    if isinstance(obj, int) and not isinstance(obj, bool):
        return obj
    if isinstance(obj, float):
        # NaN/Inf are not JSON numbers; tag them so dumps never fails open.
        if obj != obj or obj in (float("inf"), float("-inf")):
            return {"__t": "float", "s": str(obj)}
        return obj
    if isinstance(obj, str):
        return obj
    if isinstance(obj, bytes):
        return {"__t": "bytes", "hex": obj.hex()}
    if isinstance(obj, bytearray):
        return {"__t": "bytearray", "hex": bytes(obj).hex()}
    if isinstance(obj, tuple):
        _stack = _stack + [obj]
        return {
            "__t": "tuple",
            "v": [_canonical_for_digest(x, _depth=_depth + 1, _stack=_stack) for x in obj],
        }
    if isinstance(obj, list):
        _stack = _stack + [obj]
        return {
            "__t": "list",
            "v": [_canonical_for_digest(x, _depth=_depth + 1, _stack=_stack) for x in obj],
        }
    if isinstance(obj, dict):
        _stack = _stack + [obj]

        def _key_sort(k: Any) -> tuple[str, str]:
            return (type(k).__name__, repr(k))

        items: list[Any] = []
        for k in sorted(obj.keys(), key=_key_sort):
            key_tag = {
                "__t": type(k).__name__,
                "k": k if isinstance(k, (str, int, float, bool)) or k is None else repr(k)[:200],
            }
            items.append(
                [
                    key_tag,
                    _canonical_for_digest(obj[k], _depth=_depth + 1, _stack=_stack),
                ]
            )
        return {"__t": "dict", "items": items}
    # Non-JSON types: stable type name + bounded str, no process-local ids.
    try:
        text = str(obj)
    except Exception:  # noqa: BLE001 — str() must not escape digest
        text = "<unprintable>"
    return {"__t": type(obj).__name__, "s": text[:500]}


def _digest_hex(canonical_text: str, *, mode: str = "") -> str:
    """Fixed-width digest; optional mode prefix separates failure families."""
    digest = hashlib.sha256(canonical_text.encode("utf-8")).hexdigest()
    if mode:
        # Distinct failure modes must not share a single sentinel
        # (PLAN0181-S2GATE2-ENCODE-OUTSIDE-GUARD-01 composed with
        # PLAN0181-S2GATE2-DIGEST-UNSERIALISABLE-COLLIDE-01).
        return f"{mode}:{digest[:12]}"
    return digest[:16]


def _observed_map_digest(observed: dict[str, Any]) -> str:
    """Stable fixed-width digest of a full observed map [DATA-03][MODEL-03].

    Built from a type-aware canonical form so list/tuple and non-str keys stay
    distinct (PLAN0181-S2GATE2-JSON-KEYNORM-COLLIDE-01). Serialisation and
    UTF-8 encode stay inside one guard; failures fall back to a structural
    digest that still separates shape and keys rather than one constant
    (PLAN0181-S2GATE2-DIGEST-UNSERIALISABLE-COLLIDE-01 /
    PLAN0181-S2GATE2-ENCODE-OUTSIDE-GUARD-01). Survives the key-dropping loop
    because callers compute it once against the pre-drop map
    (PLAN0181-S2GATE-OBSERVED-COLLIDE-01).
    """
    try:
        tagged = _canonical_for_digest(observed)
        # ensure_ascii=True keeps the dumps result ASCII so .encode("utf-8")
        # cannot raise on lone surrogates from os.fsdecode surrogateescape
        # (PLAN0181-S2GATE2-ENCODE-OUTSIDE-GUARD-01).
        canonical = json.dumps(
            tagged,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
        )
        return _digest_hex(canonical)
    except (TypeError, ValueError, UnicodeEncodeError):
        # Structural fallback: sorted key names + type names, bounded.
        try:
            shape_parts: list[str] = []
            for k in sorted(observed.keys(), key=lambda x: (type(x).__name__, repr(x))):
                try:
                    v = observed[k]
                    vty = type(v).__name__
                except Exception:  # noqa: BLE001
                    vty = "?"
                shape_parts.append(f"{type(k).__name__}:{k!r}->{vty}")
            shape = "{" + ",".join(shape_parts) + "}"
            return _digest_hex(shape, mode="s")
        except Exception:  # noqa: BLE001 — absolute floor, still distinct
            return _digest_hex(f"keys={len(observed)}", mode="s")


def _reclaim_candidate_rationale(verdict: Any) -> str:
    """Build a size-bounded reclaim rationale as a total JSON envelope.

    Format (PLAN0181-S2TRUNCSHAPE-01 / S2TRUNCKEY-01 / S2RATNL-01 /
    PLAN0181-S2GATE-RECLAIMABLE-LOST-01 / PLAN0181-S2GATE-TRUNCATED-NAME-01 /
    PLAN0181-S2GATE-OBSERVED-COLLIDE-01 / PLAN0181-S2GATE2-*):
      <reason-prefix>\\n
      {
        "reason": <str>,
        "observed": <dict>,
        "truncated": <int>,           # observed keys dropped only
        "reclaimable": <bool>,
        "reason_derived": <bool>,     # synthetic default vs operator reason
        "observed_digest": <str>,     # digest of full pre-drop observed map
        "prefix_dropped": <bool>,     # reason-prefix omitted to fit budget
        "reason_truncated": <bool>,   # reason string itself was sliced
        "coerced": <bool>,            # default=str fired on a non-JSON value
        "reason_stripped": <bool>,    # operator reason lost edge whitespace
        "evaluated_at": <str>         # UTC evaluation stamp (not in digest)
      }

    Every outcome carries the same structured key set — complete, truncated,
    empty-observed, serialisation-failure, and budget-exhausted alike. The
    reason is a field in that object (not only a positionally-parsed line) so a
    newline inside it cannot be confused with the delimiter, and so decoding is
    total. Observed keys nest under ``observed`` so they cannot collide with
    envelope markers. ``truncated`` is present and zero on complete outcomes
    (absent-means-zero is the fail-open reading this class closes) and means
    **only** the count of observed keys dropped — never other loss modes
    [MODEL-03][API-09].

    Additive fields (``reclaimable``, ``reason_derived``, ``observed_digest``,
    ``prefix_dropped``, ``reason_truncated``, ``coerced``, ``reason_stripped``,
    ``evaluated_at``) keep the encoding injective over the verdict while
    remaining optional for older readers that only know
    {reason, observed, truncated} [DATA-03][API-09].

    A single-token reason prefix is retained ahead of the envelope so existing
    first-line / substring operator reads and suite premises keep working; the
    structured body is authoritative. Serialisation failure degrades to a valid
    envelope with an empty observed map (never raises). The whole string stays
    within the decisions hard limit so the write is not rejected for size.
    """
    reason = getattr(verdict, "reason", None)
    reclaimable = bool(getattr(verdict, "reclaimable", False))
    # Reason must survive the round trip for operator diagnostics [OBS-06].
    # Reclaimable (no reason) still needs a non-empty rationale so the row is
    # readable; the landing twin uses rationale=None because its evidence is
    # the SHA in actor — here the evidence *is* the reason string.
    # reason_derived marks synthetic defaults so an operator-supplied reason of
    # exactly "reclaimable"/"not_reclaimable" is distinguishable [DATA-03]
    # (PLAN0181-S2GATE-RECLAIMABLE-LOST-01).
    # reason_stripped names edge-whitespace loss from strip()
    # (PLAN0181-S2GATE2-REASON-STRIP-UNFLAGGED-01).
    reason_stripped = False
    if isinstance(reason, str) and reason.strip():
        first = reason.strip()
        reason_stripped = first != reason
        reason_derived = False
    elif reclaimable:
        first = "reclaimable"
        reason_derived = True
    else:
        first = "not_reclaimable"
        reason_derived = True

    # Operator-facing first line: single-token reasons stay one line so
    # ``splitlines()[0]`` premises and greps keep working. Multi-line reasons
    # are still recovered verbatim from the envelope's ``reason`` field.
    prefix = first.split("\n", 1)[0].strip() or first

    observed = getattr(verdict, "observed", None)
    if not isinstance(observed, dict):
        observed = {}

    # Digest the FULL observed map once, before any key dropping, so two maps
    # that share a kept prefix remain distinguishable in the ledger
    # [DATA-03] (PLAN0181-S2GATE-OBSERVED-COLLIDE-01). Digest covers observed
    # only — evaluated_at must not enter it.
    observed_digest = _observed_map_digest(observed)

    # Evaluation stamp: frozen created_at cannot express freshness; this is
    # additive and independent of observed_digest.
    evaluated_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    try:
        from workbay_handoff_mcp.shared_primitives import (  # noqa: PLC0415
            RATIONALE_HARD_LIMIT_CHARS,
        )
    except Exception:  # noqa: BLE001 — degrade to a known-safe ceiling
        RATIONALE_HARD_LIMIT_CHARS = 3000

    # Track default=str coercion so a lossy dump is never presented as
    # full-fidelity (PLAN0181-S2GATE2-DEFAULTSTR-LOSSY-UNFLAGGED-01).
    coerced = False

    def _default_str(obj: Any) -> str:
        nonlocal coerced
        coerced = True
        return str(obj)

    def _dumps(payload: dict[str, Any]) -> str | None:
        try:
            return json.dumps(
                payload,
                ensure_ascii=False,
                default=_default_str,
                separators=(",", ":"),
            )
        except (TypeError, ValueError, UnicodeEncodeError):
            return None

    def _envelope_payload(
        obs: dict[str, Any],
        dropped: int,
        *,
        prefix_dropped: bool = False,
        reason_truncated: bool = False,
        reason_text: str | None = None,
    ) -> dict[str, Any]:
        return {
            "reason": first if reason_text is None else reason_text,
            "observed": obs,
            "truncated": dropped,
            "reclaimable": reclaimable,
            "reason_derived": reason_derived,
            "observed_digest": observed_digest,
            "prefix_dropped": prefix_dropped,
            "reason_truncated": reason_truncated,
            "coerced": coerced,
            "reason_stripped": reason_stripped,
            "evaluated_at": evaluated_at,
        }

    def _envelope(
        obs: dict[str, Any],
        dropped: int,
        *,
        prefix_dropped: bool = False,
        reason_truncated: bool = False,
        reason_text: str | None = None,
    ) -> str | None:
        # Single total envelope. Nesting makes marker/data collision
        # structurally impossible [CON-05] (PLAN0181-S2TRUNCKEY-01);
        # always-present keys close three-shape asymmetry
        # (PLAN0181-S2TRUNCSHAPE-01) and reclaimable/reason_derived keep the
        # encoding injective [DATA-03][MODEL-03]
        # (PLAN0181-S2GATE-RECLAIMABLE-LOST-01).
        # ``truncated`` = observed keys dropped only
        # (PLAN0181-S2GATE-TRUNCATED-NAME-01); other losses use named flags.
        # First dump may flip coerced; re-dump once so the flag is accurate
        # inside the same payload (PLAN0181-S2GATE2-DEFAULTSTR-LOSSY-UNFLAGGED-01).
        before = coerced
        blob = _dumps(
            _envelope_payload(
                obs,
                dropped,
                prefix_dropped=prefix_dropped,
                reason_truncated=reason_truncated,
                reason_text=reason_text,
            )
        )
        if blob is None:
            return None
        if coerced and not before:
            blob = _dumps(
                _envelope_payload(
                    obs,
                    dropped,
                    prefix_dropped=prefix_dropped,
                    reason_truncated=reason_truncated,
                    reason_text=reason_text,
                )
            )
        return blob

    def _render(obs: dict[str, Any], dropped: int) -> str | None:
        blob = _envelope(obs, dropped, prefix_dropped=False)
        if blob is None:
            return None
        # Prefer reason-prefix + envelope when it fits; fall back to envelope
        # alone if the prefix would blow the hard limit, and name that loss
        # [MODEL-03][DATA-03] (PLAN0181-S2GATE-TRUNCATED-NAME-01).
        with_prefix = f"{prefix}\n{blob}"
        if len(with_prefix) <= RATIONALE_HARD_LIMIT_CHARS:
            return with_prefix
        bare = _envelope(obs, dropped, prefix_dropped=True)
        if bare is not None and len(bare) <= RATIONALE_HARD_LIMIT_CHARS:
            return bare
        return None

    original_count = len(observed)
    items = list(observed.items())

    # Complete path: drop count is present and zero, not absent [OBS-06].
    rendered = _render(dict(items), 0)
    if rendered is not None:
        return rendered

    # Serialisation of the full observed map failed, or the complete envelope
    # exceeded the hard limit. Drop keys from the end until the envelope fits.
    # Silent amputation is forbidden [CON-05][OBS-06][RL-04] (S2RATBUDGET-01):
    # a partial map without a marker is indistinguishable from a full one.
    # observed_digest stays the pre-drop digest (unchanged by this loop).
    while items:
        items.pop()
        dropped = original_count - len(items)
        rendered = _render(dict(items), dropped)
        if rendered is not None:
            return rendered

    # Nothing of the original map fits (or serialisation only succeeds empty).
    # Still report how many keys were dropped; degrade rather than bare-string.
    rendered = _render({}, original_count)
    if rendered is not None:
        return rendered

    # Absolute last resort: reason may itself push past the limit, but the
    # writer still needs a structured, self-describing payload rather than a
    # bare string (PLAN0181-S2TRUNCSHAPE-01). Never return an oversize string
    # (PLAN0181-S2GATE-RATIONALEOVERSIZE-01) [DATA-03][CON-05]: hard-slice the
    # reason until json.dumps fits, and mark reason_truncated so readers know
    # the reason itself was cut (``truncated`` counts only dropped observed keys).
    # reclaimable and the other injective fields stay on this path too
    # (PLAN0181-S2GATE-RECLAIMABLE-LOST-01).
    # Shrink is measured in source-character units that match the slice
    # (PLAN0181-S2GATE2-NONASCII-OVERTRUNCATE-01). Floor is always a valid
    # JSON envelope, never a raw character slice
    # (PLAN0181-S2GATE2-LASTRESORT-NONJSON-01).
    cut_reason = str(first)
    reason_was_cut = False

    def _last_resort_payload(
        reason_text: str,
        *,
        prefix_dropped: bool,
        reason_truncated: bool,
    ) -> dict[str, Any]:
        return {
            "reason": reason_text,
            "observed": {},
            "truncated": original_count,
            "reclaimable": reclaimable,
            "reason_derived": reason_derived,
            "observed_digest": observed_digest,
            "prefix_dropped": prefix_dropped,
            "reason_truncated": reason_truncated,
            "coerced": coerced,
            "reason_stripped": reason_stripped,
            "evaluated_at": evaluated_at,
        }

    def _last_resort_dumps(payload: dict[str, Any]) -> str:
        try:
            return json.dumps(
                payload,
                ensure_ascii=True,
                separators=(",", ":"),
                default=_default_str,
            )
        except (TypeError, ValueError, UnicodeEncodeError):
            # Drop non-JSON values from reason only; keep envelope total.
            return json.dumps(
                _last_resort_payload(
                    "",
                    prefix_dropped=bool(payload.get("prefix_dropped")),
                    reason_truncated=True,
                ),
                ensure_ascii=True,
                separators=(",", ":"),
            )

    def _minimal_envelope() -> str:
        return json.dumps(
            _last_resort_payload(
                "",
                prefix_dropped=True,
                reason_truncated=True,
            ),
            ensure_ascii=True,
            separators=(",", ":"),
        )

    while True:
        payload = _last_resort_payload(
            cut_reason,
            prefix_dropped=False,
            reason_truncated=reason_was_cut,
        )
        fallback = _last_resort_dumps(payload)
        with_prefix = f"{prefix}\n{fallback}"
        if len(with_prefix) <= RATIONALE_HARD_LIMIT_CHARS:
            return with_prefix
        # Prefix does not fit: rebuild with prefix_dropped named
        # (PLAN0181-S2GATE-TRUNCATED-NAME-01).
        payload["prefix_dropped"] = True
        bare_fallback = _last_resort_dumps(payload)
        if len(bare_fallback) <= RATIONALE_HARD_LIMIT_CHARS:
            return bare_fallback
        if len(cut_reason) == 0:
            # Empty-reason envelope still oversize — emit the minimal valid
            # JSON floor or raise (programming error: limit below envelope).
            # Never return a raw character slice that fails json.loads
            # (PLAN0181-S2GATE2-LASTRESORT-NONJSON-01).
            minimal = _minimal_envelope()
            if len(minimal) <= RATIONALE_HARD_LIMIT_CHARS:
                return minimal
            raise RuntimeError(
                "RATIONALE_HARD_LIMIT_CHARS="
                f"{RATIONALE_HARD_LIMIT_CHARS} cannot fit the minimal "
                f"reclaim rationale envelope ({len(minimal)} chars); "
                "raising rather than storing a non-decodable slice "
                "(PLAN0181-S2GATE2-LASTRESORT-NONJSON-01)"
            )
        # Binary-search the longest prefix of cut_reason whose encoded
        # envelope fits. Shrink is measured in the same source-character
        # units it is applied in (PLAN0181-S2GATE2-NONASCII-OVERTRUNCATE-01).
        lo, hi = 0, len(cut_reason)
        best = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            candidate = cut_reason[:mid]
            trial = _last_resort_dumps(
                _last_resort_payload(
                    candidate,
                    prefix_dropped=True,
                    reason_truncated=True,
                )
            )
            if len(trial) <= RATIONALE_HARD_LIMIT_CHARS:
                best = mid
                lo = mid + 1
            else:
                hi = mid - 1
        if best >= len(cut_reason):
            # Should not happen (bare_fallback was oversize); force progress.
            cut_reason = cut_reason[: max(0, len(cut_reason) - 1)]
        else:
            cut_reason = cut_reason[:best]
        reason_was_cut = True


def record_reclaim_candidate(
    *,
    task_ref: str,
    lane_id: str,
    verdict: Any,
    log: Any | None = None,
    _branch_verdict: bool = False,
) -> bool:
    """Record a reclaim-candidate verdict for ``lane_id``.

    Writes the decision id from :func:`reclaim_candidate_decision_id` (shared
    with the handoff reader; components are stripped then percent-encoded so
    distinct ``(task_ref, lane_id)`` pairs cannot collide).

    ``task_ref`` and ``lane_id`` are keyword-only so the two opaque strings
    cannot be swapped at a call site (PLAN0181-S2NUDGEARG-01) [CON-05][AGT-10].

    Persistence contract (PLAN0181-S2OBS/S2GROW/S2ORIGIN/S2CREATEDAT):
    - ``verdict.observed`` is folded into ``rationale`` as a total JSON envelope
      with ``reason`` / ``observed`` / ``truncated`` (observed-key drop count)
      plus additive injective fields ``reclaimable``, ``reason_derived``,
      ``observed_digest``, ``prefix_dropped``, ``reason_truncated``,
      ``coerced``, ``reason_stripped``, ``evaluated_at``
      (PLAN0181-S2TRUNCSHAPE-01 / PLAN0181-S2GATE-RECLAIMABLE-LOST-01 /
      PLAN0181-S2GATE2-*).
    - Session is stable per lane so the ledger does not grow unbounded; the
      write refreshes rationale on conflict (``created_at`` is preserved) so
      a later verdict still wins under newest-wins readers.
    - Rows are stamped ``decision_origin='system'`` so ``gc_system_decisions``
      can reap them (the origin trigger has no ``lane_reclaim_candidate_*`` arm).

    Returns True when the ledger holds the row (insert, update, or true noop),
    False when the write cannot be trusted. Never raises — mirrors
    ``record_lane_landing``.
    """
    item = _reclaim_decision(task_ref, lane_id, verdict, log, _branch_verdict)
    if item is None:
        return False
    try:
        from workbay_handoff_mcp import record_decision  # noqa: PLC0415

        raw = record_decision(**item)
    except Exception as exc:
        return _reclaim_record_failure(log, item["task_ref"], item["actor"]["lane_id"], exc)
    return _reclaim_receipt(item, raw, log)


def _reclaim_decision(task_ref: str, lane_id: str, verdict: Any, log: Any, branch: bool) -> dict | None:
    # Match latest_reclaim_candidate's strip normalisation so the writer and
    # reader compose the same decision id (PLAN0181-S2WSTRIP-01) [CON-05][OBS-12].
    # Refusals must log: callers ignore the False return (PLAN0181-S2RECFALSE-01)
    # so a silent exit leaves no operator signal [OBS-06] (PLAN0181-S2WSTRIPQUIET-01).
    # Guard log: never-raise contract covers ID refusal paths too
    # (PLAN0181-S2LOGRAISETWIN-01) [AGT-10].
    if not isinstance(task_ref, str) or not isinstance(lane_id, str):
        _safe_log(
            log,
            "ERROR",
            "lane_reclaim_candidate_id_invalid",
            task_ref=task_ref,
            lane=lane_id,
            reason="non_string",
        )
        return None
    task_ref = task_ref.strip()
    lane_id = lane_id.strip()
    if not task_ref or not lane_id:
        _safe_log(
            log,
            "ERROR",
            "lane_reclaim_candidate_id_invalid",
            task_ref=task_ref,
            lane=lane_id,
            reason="empty_after_strip",
        )
        return None

    try:
        from workbay_handoff_mcp.lanes_recording import (  # noqa: PLC0415
            branch_reclaim_candidate_decision_id,
            reclaim_candidate_decision_id,
        )

        rationale = _reclaim_candidate_rationale(verdict)
        decision_id_builder = branch_reclaim_candidate_decision_id if branch else reclaim_candidate_decision_id
        decision_id = decision_id_builder(task_ref=task_ref, lane_id=lane_id)
        # One stable session per lane lets conflict updates refresh the
        # rationale in place while preserving the original created_at.
        session = f"lane-{'branch-' if branch else ''}reclaim-{lane_id}"
        return dict(
            session=session,
            decision=decision_id,
            rationale=rationale,
            actor={
                "agent": "orchestrator-daemon",
                "lane_id": lane_id,
            },
            task_ref=task_ref,
            decision_origin="system",
            refresh_rationale_on_conflict=True,
        )
    except Exception as exc:
        _reclaim_record_failure(log, task_ref, lane_id, exc)
        return None


def _reclaim_record_failure(log: Any, task_ref: str, lane_id: str, exc: Exception) -> bool:
    if isinstance(exc, WorktreeNotFoundError):
        _safe_log(
            log,
            "ERROR",
            "lane_reclaim_candidate_record_failed",
            lane=lane_id,
            task_ref=task_ref,
            error_type=WorktreeNotFoundError.__name__,
            target_branch=exc.target_branch,
        )
        return False
    else:
        # Defensive log: a broken log callable must not convert a handled
        # ledger failure into an escaping exception [RLSE-05]
        # (PLAN0181-S2LOGRAISE-01 / S2LOGRAISETWIN-01). Capture a traceback
        # tail so the sink is not limited to str(exc) + type name.
        # Shared _safe_log owns the sink no-throw contract [REF-19].
        tb_tail = ""
        try:
            import traceback  # noqa: PLC0415

            tb_tail = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-2000:]
        except Exception:  # noqa: BLE001 — traceback is diagnostic only
            pass
        _safe_log(
            log,
            "ERROR",
            "lane_reclaim_candidate_record_failed",
            lane=lane_id,
            task_ref=task_ref,
            error=str(exc),
            error_type=type(exc).__name__,
            traceback_tail=tb_tail,
        )
        return False


def _reclaim_receipt(item: dict, raw: Any, log: Any, *, batch: bool = False) -> bool:
    lane_id = item["actor"]["lane_id"]
    task_ref = item["task_ref"]
    try:
        if isinstance(raw, str):
            raw = json.loads(raw)
        payload = _require_dict_payload(
            raw,
            source=f"record_decision(lane_reclaim_candidate:{lane_id})",
        )
    except Exception as exc:
        return _reclaim_record_failure(log, task_ref, lane_id, exc)
    data = payload.get("data")
    if batch and not payload.get("ok") and isinstance(data, dict) and data.get("error_type"):
        _safe_log(log, "ERROR", "lane_reclaim_candidate_record_failed", lane=lane_id, task_ref=task_ref, **data)
        return False

    mutation = m if isinstance((m := payload.get("mutation")), dict) else {}
    operation = mutation.get("operation")
    # Accept insert, DO UPDATE ("update"), and "noop". Under
    # refresh_rationale_on_conflict=True the conflict clause is DO UPDATE, so
    # "noop" is not producible from this call site and is accepted only
    # defensively (PLAN0181-S2NOOP-01). Classifying refresh as "update"
    # (PLAN0181-S2REFRESHIDEM-01) must not reject re-evaluations that rewrote
    # the ledger row.
    if not payload.get("ok") or operation not in {"insert", "update", "noop"}:
        # PLAN0181-S2GATE-LOGRAISE-01 [AGT-10].
        _safe_log(
            log,
            "ERROR",
            "lane_reclaim_candidate_record_rejected",
            lane=lane_id,
            task_ref=task_ref,
            payload=payload,
        )
        return False

    # Refresh log keys on the real DO UPDATE outcome, not the old misclassified
    # "noop" (PLAN0181-S2REFRESHIDEM-01). PLAN0181-S2GATE-LOGRAISE-01: INFO
    # sink must not escape either.
    if operation == "update":
        _safe_log(
            log,
            "INFO",
            "lane_reclaim_candidate_refreshed",
            lane=lane_id,
            task_ref=task_ref,
        )
    elif operation == "noop":
        # Under refresh_rationale_on_conflict=True a true noop is not expected
        # from this call site. Still accept it (callers treat False as "not
        # recorded") but name the assumption break so it cannot pass in silence
        # [AGT-10][OBS-08][RLSE-05] (PLAN0181-S2GATE-NOOP-ACCEPT-01).
        _safe_log(
            log,
            "WARNING",
            "lane_reclaim_candidate_noop",
            lane=lane_id,
            task_ref=task_ref,
        )
    return True


def record_reclaim_candidates(chunk: Sequence[Any], *, write_chunk: Any, logs: Sequence[Any]) -> list[bool]:
    """Submit both verdict families in order, retaining each lane's log sink."""
    results = [False] * len(chunk)
    items = []
    indices = []
    for index, pending in enumerate(chunk):
        item = _reclaim_decision(pending.task_ref, pending.lane_id, pending.verdict, logs[index], pending.branch)
        if item is not None:
            indices.append(index)
            items.append(item)
    if items:
        receipts = write_chunk(items)
        for index, item, receipt in zip(indices, items, receipts, strict=True):
            results[index] = _reclaim_receipt(item, receipt, logs[index], batch=True)
    return results


def record_branch_reclaim_candidate(
    *,
    task_ref: str,
    lane_id: str,
    verdict: Any,
    log: Any | None = None,
) -> bool:
    """Record the reporting-only branch verdict without replacing the worktree verdict."""
    return record_reclaim_candidate(
        task_ref=task_ref,
        lane_id=lane_id,
        verdict=verdict,
        log=log,
        _branch_verdict=True,
    )


# Bundling is the only reclaim work that scales with *repository history* rather
# than with the branch, so it needs its own bounds rather than the reaper's
# 20s probe budget: `git bundle create` for a branch sharing main's history
# measures ~14s on this repo today and grows with every landed commit. Bounded
# explicitly so a stalled pack or a slow state directory degrades typed instead
# of hanging the reaper's never-raise sweep [RES-02][RES-07][RES-13].
_BUNDLE_PROBE_TIMEOUT_S = 20.0
_BUNDLE_VERIFY_TIMEOUT_S = 120.0
_BUNDLE_CREATE_TIMEOUT_S = 300.0


def _fsync_path(path: Path, *, directory: bool = False) -> None:
    """Best-effort durability barrier; never raises into the caller's contract."""
    try:
        flags = os.O_RDONLY | (getattr(os, "O_DIRECTORY", 0) if directory else 0)
        descriptor = os.open(str(path), flags)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    except OSError:
        return


def bundle_lane_branch(
    orchestrator_root: Path,
    branch: str,
    *,
    state_dir: Path | None = None,
) -> dict[str, Any]:
    """Create and verify a durable rollback bundle for a local branch tip.

    This helper enforces the destructive-operation ordering contract:
    **bundle → repoint ledger → delete ref**, never any other order.  It
    grants no deletion authority itself.  All failures are returned as typed
    ``ok=False`` envelopes so a future reaper can safely choose not to act
    [RLSE-05][CON-05].
    """
    root = Path(orchestrator_root)
    cleaned_branch = branch.strip() if isinstance(branch, str) else ""

    def finish(ok: bool, **data: Any) -> dict[str, Any]:
        return {"ok": ok, "tool": "bundle_lane_branch", "data": data}

    if not cleaned_branch:
        return finish(False, error="branch is required.", branch=cleaned_branch)
    ref = f"refs/heads/{cleaned_branch}"
    try:
        resolved = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--verify", f"{ref}^{{commit}}"],
            capture_output=True,
            text=True,
            check=False,
            timeout=_BUNDLE_PROBE_TIMEOUT_S,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return finish(False, error="git invocation failed", branch=cleaned_branch, detail=str(exc))
    tip_sha = resolved.stdout.strip()
    if resolved.returncode != 0 or not _is_full_commit_sha(tip_sha):
        return finish(False, error="branch tip is unavailable", branch=cleaned_branch)

    bundle_dir = Path(state_dir) if state_dir is not None else root / ".task-state"
    bundle_dir = bundle_dir / "branch-reclaim-bundles"
    branch_key = hashlib.sha256(cleaned_branch.encode("utf-8")).hexdigest()[:16]
    bundle_path = bundle_dir / f"{branch_key}-{tip_sha}.bundle"

    def verify(path: Path) -> bool:
        try:
            listed = subprocess.run(
                ["git", "-C", str(root), "bundle", "list-heads", str(path)],
                capture_output=True,
                text=True,
                check=False,
                timeout=_BUNDLE_PROBE_TIMEOUT_S,
            )
            checked = subprocess.run(
                ["git", "-C", str(root), "bundle", "verify", str(path)],
                capture_output=True,
                text=True,
                check=False,
                timeout=_BUNDLE_VERIFY_TIMEOUT_S,
            )
        except (OSError, subprocess.TimeoutExpired):
            # An unverifiable bundle is an unusable bundle: refuse, never assume.
            return False
        listed_shas = {line.split(maxsplit=1)[0] for line in listed.stdout.splitlines() if line.strip()}
        return listed.returncode == 0 and checked.returncode == 0 and tip_sha in listed_shas

    try:
        bundle_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        return finish(
            False,
            error="bundle destination is unavailable",
            branch=cleaned_branch,
            tip_sha=tip_sha,
            detail=str(exc),
        )

    if bundle_path.exists() and verify(bundle_path):
        return finish(
            True,
            branch=cleaned_branch,
            bundle_path=str(bundle_path),
            tip_sha=tip_sha,
            verified_sha=tip_sha,
            reused=True,
        )

    temporary_path: Path | None = None
    try:
        descriptor, temporary_name = tempfile.mkstemp(prefix=".branch-bundle-", suffix=".tmp", dir=bundle_dir)
        os.close(descriptor)
        temporary_path = Path(temporary_name)
        temporary_path.unlink()
        created = subprocess.run(
            ["git", "-C", str(root), "bundle", "create", str(temporary_path), ref],
            capture_output=True,
            text=True,
            check=False,
            timeout=_BUNDLE_CREATE_TIMEOUT_S,
        )
        if created.returncode != 0:
            return finish(
                False,
                error="git bundle create failed",
                branch=cleaned_branch,
                tip_sha=tip_sha,
                detail=created.stderr.strip(),
            )
        if not verify(temporary_path):
            return finish(False, error="git bundle verification failed", branch=cleaned_branch, tip_sha=tip_sha)
        # ``os.replace`` orders the rename, not the bytes. Without both fsyncs a
        # crash can leave a published name pointing at unflushed content -- a
        # valid-looking rollback handle for garbage, with the ref already gone
        # [DATA-16][RES-18].
        _fsync_path(temporary_path)
        os.replace(temporary_path, bundle_path)
        _fsync_path(bundle_dir, directory=True)
        temporary_path = None
    except (OSError, subprocess.TimeoutExpired) as exc:
        return finish(
            False,
            error="bundle write failed",
            branch=cleaned_branch,
            tip_sha=tip_sha,
            detail=str(exc),
        )
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink(missing_ok=True)
            except OSError:
                pass

    return finish(
        True,
        branch=cleaned_branch,
        bundle_path=str(bundle_path),
        tip_sha=tip_sha,
        verified_sha=tip_sha,
        reused=False,
    )


# ---------------------------------------------------------------------------
# Downstream refresh and cross-lane verification
# ---------------------------------------------------------------------------


def _refresh_downstream(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    downstream: list[str],
    *,
    dry_run: bool = False,
) -> list[tuple[str, bool]]:
    """Refresh each downstream lane.  Returns list of (lane, success) pairs."""
    results: list[tuple[str, bool]] = []
    for dep in downstream:
        cmd = [
            "make",
            "lane-refresh",
            f"TASK={task_ref}",
            f"LANE={dep}",
        ]
        if dry_run:
            cmd.append("DRY_RUN=1")
        r = subprocess.run(
            cmd,
            cwd=orchestrator_root,
            capture_output=True,
            text=True,
            check=False,
        )
        results.append((dep, r.returncode == 0))
    return results


def _resolve_lane_worktree(orchestrator_root: Path, task_ref: str, lane_id: str) -> Optional[Path]:
    """Resolve the worktree path for a lane from the manifest."""
    if str(SCRIPT_DIR) not in sys.path:
        sys.path.insert(0, str(SCRIPT_DIR))
    from lane_manifest import get_lane_config

    config = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root))
    if config and config.get("worktree_path"):
        return Path(config["worktree_path"])
    return None


def _lane_has_capacity(task_ref: str, lane_id: str) -> bool:
    """Backpressure probe: True when the lane has no open dispatch, pending action, or open plan cursor.

    internal re-scopes this to pure backpressure / idleness. Dependency
    readiness is decided by ``lane_dependency_satisfied`` over ``depends_on``
    (or legacy merge-order prefix gating when the declared edge set is empty).
    """
    from workbay_orchestrator_mcp.lanes import get_lane_activity, lane_communication, plan_cursor  # noqa: PLC0415

    messages_payload = _require_dict_payload(
        lane_communication(
            kind="message",
            operation="list",
            task_ref=task_ref,
            lane_id=lane_id,
            status="open",
            limit=200,
            fields="direction",
        ),
        source=f"lane_communication(list capacity messages:{lane_id})",
    )
    if messages_payload.get("ok") is not True:
        raise RuntimeError(f"Failed to list lane messages for {lane_id}.")
    for row in messages_payload.get("messages", []):
        if isinstance(row, dict) and row.get("direction") == "orchestrator_to_worker":
            return False

    activity_payload = _require_dict_payload(
        get_lane_activity(
            task_ref=task_ref,
            lane_id=lane_id,
            sections="actions",
            fields="status",
            limit_actions=50,
        ),
        source=f"get_lane_activity(capacity:{lane_id})",
    )
    if activity_payload.get("ok") is not True:
        raise RuntimeError(f"Failed to fetch lane activity for {lane_id}.")
    for row in activity_payload.get("actions", []):
        if isinstance(row, dict) and row.get("status") == "pending":
            return False

    cursor_payload = _require_dict_payload(
        plan_cursor(
            operation="list",
            task_ref=task_ref,
            state="dispatched",
            lane_id=lane_id,
            limit=20,
            fields="plan_item_id",
        ),
        source=f"plan_cursor(list capacity:{lane_id})",
    )
    if cursor_payload.get("ok") is not True:
        raise RuntimeError(f"Failed to list plan cursors for {lane_id}.")
    return not bool(cursor_payload.get("cursors"))


# ---------------------------------------------------------------------------
# internal — completion predicate + depends_on edge source
# ---------------------------------------------------------------------------


def _latest_worker_report_outcome(task_ref: str, lane_id: str) -> str | None:
    """Return the latest worker_report outcome for *lane_id*, or None.

    Report rows survive consumption (intake ACKs, does not delete), so this reads
    the newest row by created_at/id regardless of status. NULL/absent outcomes
    are returned as None and never coerced to ``failed`` (CS-6 / C8).
    """
    from workbay_orchestrator_mcp.lanes import worker_reports  # noqa: PLC0415

    try:
        payload = worker_reports(
            operation="list",
            task_ref=task_ref,
            lane_id=lane_id,
            limit=1,
            fields="outcome",
        )
    except Exception:  # noqa: BLE001 — predicate fails closed without raising
        return None
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except (TypeError, json.JSONDecodeError):
            return None
    if not isinstance(payload, dict) or payload.get("ok") is not True:
        return None
    reports = payload.get("reports")
    if not isinstance(reports, list) or not reports:
        return None
    report = reports[0]
    if not isinstance(report, dict):
        return None
    outcome = report.get("outcome")
    if outcome is None:
        return None
    text = str(outcome).strip()
    return text or None


def _depends_on_map(manifest: dict[str, Any] | None) -> dict[str, list[str]]:
    """Extract a clean depends_on adjacency from a manifest (or empty)."""
    if not isinstance(manifest, dict):
        return {}
    raw = manifest.get("depends_on")
    if not isinstance(raw, dict):
        return {}
    out: dict[str, list[str]] = {}
    for lane, prereqs in raw.items():
        if not isinstance(lane, str) or not isinstance(prereqs, list):
            continue
        cleaned = [p for p in prereqs if isinstance(p, str) and p.strip()]
        out[lane] = cleaned
    return out


def depends_on_ancestors(depends_on: dict[str, list[str]], lane_id: str) -> list[str]:
    """Return the transitive ``depends_on`` ancestors of *lane_id* (prerequisites).

    DFS reachability over the lane→prereq adjacency ([GRPH-03]/[GRPH-04]).
    Cycle-safe via a visited set (validation rejects cycles, but dispatch must
    not hang if handed a cyclic map anyway). Order is preorder discovery order
    excluding *lane_id* itself (including under cycles / self-loops).
    """
    if not isinstance(depends_on, dict) or not lane_id:
        return []
    ancestors: list[str] = []
    # Pre-seed with lane_id so self-loops and cycles never re-introduce it.
    seen: set[str] = {lane_id}
    stack: list[str] = list(depends_on.get(lane_id, []) or [])
    while stack:
        node = stack.pop()
        if not isinstance(node, str) or not node or node in seen:
            continue
        seen.add(node)
        ancestors.append(node)
        for prereq in depends_on.get(node, []) or []:
            if isinstance(prereq, str) and prereq and prereq not in seen:
                stack.append(prereq)
    return ancestors


def declared_edge_count(metrics: Any) -> int:
    """Safe density-metric edge count from ``manifest_metrics`` (Mock-safe).

    This is the *density* metric (edges beyond merge-order closure). It is NOT
    the activation gate — use :func:`total_depends_on_edge_count` for that.
    """
    if not isinstance(metrics, dict):
        return 0
    count = metrics.get("depends_on_declared_count")
    if isinstance(count, int) and count >= 0:
        return count
    edges = metrics.get("declared_edges")
    if isinstance(edges, (list, tuple, set)):
        return len(edges)
    return 0


def total_depends_on_edge_count(depends_on: dict[str, list[str]] | Any) -> int:
    """Count every declared ``depends_on`` edge, including merge-order-aligned ones.

    Activation gate for depends_on scheduling uses this total (edge_set non-empty),
    not the density metric ``depends_on_declared_count`` which deliberately drops
    edges that mirror merge-order precedence.
    """
    if not isinstance(depends_on, dict):
        return 0
    total = 0
    for prereqs in depends_on.values():
        if not isinstance(prereqs, list):
            continue
        total += sum(1 for p in prereqs if isinstance(p, str) and p.strip())
    return total


def depends_on_scheduling_active(
    *,
    declared_edges: int,
    allow_empty: bool | None = None,
) -> bool:
    """True when dispatch should use depends_on (vs legacy merge-order / health-only).

    ``declared_edges`` here means the *total* depends_on edge count (edge_set size),
    not the density metric ``depends_on_declared_count``.

    - ``declared_edges > 0`` → always active.
    - ``declared_edges == 0`` + ``WORKBAY_ALLOW_EMPTY_DEPENDENCY_GRAPH=1`` →
      active as unconstrained (empty ancestor sets for every lane).
    - else → legacy surfaces (operator: merge-order prefix; daemon: health only).
    """
    if declared_edges > 0:
        return True
    if allow_empty is None:
        allow_empty = allow_empty_dependency_graph()
    return bool(allow_empty)


def load_manifest_scheduling_state(
    task_ref: str,
    *,
    orchestrator_root: Path | str | None,
    lane_manifest_module: Any | None = None,
) -> tuple[dict[str, list[str]], int, bool]:
    """Return ``(depends_on, total_edge_count, scheduling_active)``.

    Scheduling activates when the total declared ``depends_on`` edge set is
    non-empty (or the empty-graph env override is set). The density metric
    ``depends_on_declared_count`` is intentionally *not* used as the gate —
    merge-order-aligned chains and diamonds still have real edges.

    Manifest missing/unparseable degrades to total=0 (legacy), never raises.
    """
    root_str = str(orchestrator_root) if orchestrator_root is not None else None
    depends: dict[str, list[str]] = {}
    total_edges = 0
    try:
        if lane_manifest_module is None:
            if str(SCRIPT_DIR) not in sys.path:
                sys.path.insert(0, str(SCRIPT_DIR))
            from lane_manifest import load_manifest  # noqa: PLC0415
        else:
            load_manifest = getattr(lane_manifest_module, "load_manifest", None)
            if not callable(load_manifest):
                return {}, 0, depends_on_scheduling_active(declared_edges=0)

        manifest = load_manifest(task_ref, orchestrator_root=root_str)
        if not isinstance(manifest, dict):
            return {}, 0, depends_on_scheduling_active(declared_edges=0)
        depends = _depends_on_map(manifest)
        total_edges = total_depends_on_edge_count(depends)
    except (FileNotFoundError, OSError, RuntimeError, TypeError, ValueError, json.JSONDecodeError, KeyError):
        depends = {}
        total_edges = 0
    return depends, total_edges, depends_on_scheduling_active(declared_edges=total_edges)


def lane_dependency_satisfied(
    orchestrator_root: Path,
    task_ref: str,
    upstream_id: str,
    dependent_id: str,
    *,
    log: Any | None = None,
    _memo: dict[str, Any] | None = None,
) -> tuple[bool, str | None]:
    """Return whether *upstream_id* has completed enough for *dependent_id* to start.

    Algorithm (git cwd = *orchestrator_root*; internal):

    1. ``r = latest_lane_landing`` for upstream (keyword-only reader).
       Reader raise, ``ok is not True``, non-dict envelope, or landing present
       but unusable (non-dict / missing-empty-nonstring ``commit_sha``) → fail
       closed (``dependency_check_failed``); never treat corrupt evidence as
       absent landing (cs0166-r04-06). When there is no landing decision, an
       identity-matched durable row SHA may supply a legacy candidate; malformed
       rows or unreadable storage fail closed.
    2. Require the decision/row SHA is an ancestor of the task-branch tip
       (moment 1) and, when the dependent worktree exists, of
       ``merge-base(dependent.branch, task_branch)`` (moment 3). Failure reason:
       ``landing_sha_not_ancestor``. Detached HEAD (abbrev-ref == ``HEAD``) is
       unresolved in both moment arms.
    3. Without a proven landing SHA, read the latest worker_report outcome for upstream.
    4. If outcome ∉ {finished, no_actionable_work, no_work}: refuse
       (``unresolved_upstream_dependencies``). NULL is never coerced.
    5–6. Resolve the upstream lane branch tip; missing ref → ``lane_tip_unavailable``.
    7. Tip ancestor of task tip → vacuous discharge (True); else
       ``landing_record_missing`` (success terminal with unmerged work / no record).

    Uses ``_git_is_ancestor`` (``git merge-base --is-ancestor``) rather than
    ``_lane_branch_contained_in``: the latter answers "is every commit on branch
    B contained in SHA S" (landing writer guard); the predicate needs the dual
    "is SHA S an ancestor of tip T" which ``merge-base --is-ancestor`` answers
    directly with exit-code semantics.

    When *_memo* is provided (one collect invocation), predicate results keyed by
    upstream id and git ancestry queries are reused; never retain across calls.
    """
    # Memo key includes the dependent: moment 3 depends on the dependent's
    # worktree/base, so a shared memo must never leak one dependent's verdict
    # to another (collect uses one dependent per call; this guards other callers).
    _memo_key = (upstream_id, dependent_id)
    if _memo is not None:
        pred_cache = _memo.setdefault("predicate", {})
        cached = pred_cache.get(_memo_key)
        if isinstance(cached, tuple) and len(cached) == 2:
            return cached  # type: ignore[return-value]

    def _finish(ok: bool, reason: str | None) -> tuple[bool, str | None]:
        if _memo is not None:
            _memo.setdefault("predicate", {})[_memo_key] = (ok, reason)
        return ok, reason

    def _is_ancestor(commit: str, tip: str) -> bool:
        if _memo is not None:
            git_cache = _memo.setdefault("git_ancestor", {})
            key = (commit, tip)
            if key in git_cache:
                return git_cache[key] is True
            val = _git_is_ancestor(root, commit, tip)
            git_cache[key] = val
            return val is True
        return _git_is_ancestor(root, commit, tip) is True

    root = Path(orchestrator_root)
    # --- step 1: landing record ---
    # (a) ok=True + landing absent/null → genuine absence, fall through to outcomes.
    # (b) raise OR ok is not True → fail closed (never vacuous discharge).
    # (c) ok=True with non-dict envelope, or landing present but unusable
    #     (non-dict / missing-empty-nonstring commit_sha) → fail closed
    #     (cs0166-r04-06); never treat corrupt evidence as absence.
    landing_sha: str | None = None
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError  # noqa: PLC0415

    try:
        from workbay_handoff_mcp import latest_lane_landing  # noqa: PLC0415

        env = latest_lane_landing(lane_id=upstream_id, task_ref=task_ref)
        if isinstance(env, str):
            env = json.loads(env)
        if not isinstance(env, dict):
            # Non-dict envelope cannot be scored as "no landing" — fail closed.
            if callable(log):
                try:
                    log(
                        "ERROR",
                        "lane_landing_reader_failed",
                        upstream_id=upstream_id,
                        task_ref=task_ref,
                        error="non_dict_envelope",
                        error_type=type(env).__name__,
                    )
                except Exception:  # noqa: BLE001 — never raise out of intake
                    pass
            return _finish(False, REASON_DEPENDENCY_CHECK_FAILED)
        if env.get("ok") is not True:
            # No exception object is in scope on this arm (envelope ok-false,
            # not a raised fault); do not invent traceback_tail. Guard the
            # sink so a raising log cannot be re-caught by the reader
            # handler below and escape (PLAN0181-S2LOGRAISEDEP-01).
            if callable(log):
                try:
                    log(
                        "ERROR",
                        "lane_landing_reader_failed",
                        upstream_id=upstream_id,
                        task_ref=task_ref,
                        ok=env.get("ok"),
                    )
                except Exception:  # noqa: BLE001 — never raise out of intake
                    pass
            return _finish(False, REASON_DEPENDENCY_CHECK_FAILED)
        # Envelope: data.landing; tolerate a flat shape from mocks/tests.
        data = env.get("data") if isinstance(env.get("data"), dict) else env
        landing_present = isinstance(data, dict) and "landing" in data
        landing = data.get("landing") if landing_present else None
        if landing_present and landing is not None:
            # Landing key present and non-null: must yield a usable SHA or
            # refuse — never fall through to the vacuous worker-report arm.
            if not isinstance(landing, dict):
                if callable(log):
                    try:
                        log(
                            "ERROR",
                            "lane_landing_reader_failed",
                            upstream_id=upstream_id,
                            task_ref=task_ref,
                            error="landing_not_dict",
                            error_type=type(landing).__name__,
                        )
                    except Exception:  # noqa: BLE001 — never raise out of intake
                        pass
                return _finish(False, REASON_DEPENDENCY_CHECK_FAILED)
            raw_sha = landing.get("commit_sha")
            if not isinstance(raw_sha, str) or not raw_sha.strip():
                if callable(log):
                    try:
                        log(
                            "ERROR",
                            "lane_landing_reader_failed",
                            upstream_id=upstream_id,
                            task_ref=task_ref,
                            error="landing_commit_sha_unusable",
                            commit_sha_type=type(raw_sha).__name__,
                        )
                    except Exception:  # noqa: BLE001 — never raise out of intake
                        pass
                return _finish(False, REASON_DEPENDENCY_CHECK_FAILED)
            landing_sha = raw_sha.strip()
    except RuntimeNotConfiguredError as exc:
        # A missing handoff runtime is an operator configuration fault, not a
        # missing landing record; preserve its named reason at the dependency
        # boundary so it cannot be laundered into routine absence.
        if callable(log):
            try:
                log(
                    "ERROR",
                    "lane_landing_reader_failed",
                    upstream_id=upstream_id,
                    task_ref=task_ref,
                    error=REASON_RUNTIME_NOT_CONFIGURED,
                    error_type=type(exc).__name__,
                )
            except Exception:  # noqa: BLE001 — never raise out of intake
                pass
        return _finish(False, REASON_RUNTIME_NOT_CONFIGURED)
    except (ImportError, OSError, RuntimeError, TypeError, ValueError, sqlite3.Error) as exc:  # noqa: BLE001 — POLICY: known reader/storage faults fail closed; only ok=True with landing=None is absence, and the runtime sentinel is named above
        # Defensive log: a broken log callable must not convert a handled
        # reader fault into an escaping exception [RLSE-05]
        # (PLAN0181-S2LOGRAISEDEP-01). Capture a traceback tail so the sink is
        # not limited to str(exc) + type name. Always _finish so the caller's
        # memo still records the refusal.
        if callable(log):
            try:
                import traceback  # noqa: PLC0415

                tb_tail = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-2000:]
                log(
                    "ERROR",
                    "lane_landing_reader_failed",
                    upstream_id=upstream_id,
                    task_ref=task_ref,
                    error=str(exc),
                    error_type=type(exc).__name__,
                    traceback_tail=tb_tail,
                )
            except Exception:  # noqa: BLE001 — never raise out of intake
                pass
        return _finish(False, REASON_DEPENDENCY_CHECK_FAILED)

    if landing_sha is None:
        # Legacy closed lanes may predate latest_lane_landing decisions while
        # retaining a durable landing SHA on their exact task/lane row. This
        # SHA is a candidate only; the existing ancestry checks below prove it
        # against the task tip and, when present, this dependent's own base.
        landing_sha, row_error = _durable_lane_landing_sha(task_ref, upstream_id)
        if row_error is not None:
            return _finish(False, row_error)

    # Task branch + tip resolved once for both moment arms (detached HEAD =
    # literal "HEAD" from --abbrev-ref is unresolved, not a branch name).
    task_branch = _git_stdout(root, "rev-parse", "--abbrev-ref", "HEAD")
    task_tip = _git_stdout(root, "rev-parse", "HEAD")

    if landing_sha:
        # Detached / unresolved task branch: refuse moment 1 and moment 3 alike.
        if not task_branch or task_branch == "HEAD":
            return _finish(False, REASON_LANDING_SHA_NOT_ANCESTOR)
        # Moment 1: landing SHA must be ancestor of the task-branch tip.
        if not task_tip or not _is_ancestor(landing_sha, task_tip):
            return _finish(False, REASON_LANDING_SHA_NOT_ANCESTOR)
        # Moment 3: when dependent worktree exists, landing must be ancestor of base(B).
        worktree = _resolve_lane_worktree(root, task_ref, dependent_id)
        if worktree is not None and worktree.exists():
            dep_branch = _resolve_lane_branch(root, task_ref, dependent_id)
            if not dep_branch:
                return _finish(False, REASON_LANDING_SHA_NOT_ANCESTOR)
            base = _git_stdout(root, "merge-base", dep_branch, task_branch)
            if not base or not _is_ancestor(landing_sha, base):
                return _finish(False, REASON_LANDING_SHA_NOT_ANCESTOR)
        return _finish(True, None)

    # --- steps 3–4: success-terminal outcome required for vacuous arm ---
    outcome = _latest_worker_report_outcome(task_ref, upstream_id)
    if outcome not in _SUCCESS_WORKER_REPORT_OUTCOMES:
        return _finish(False, REASON_UNRESOLVED_UPSTREAM)

    # --- steps 5–6: lane tip ---
    upstream_branch = _resolve_lane_branch(root, task_ref, upstream_id)
    if not upstream_branch:
        return _finish(False, REASON_LANE_TIP_UNAVAILABLE)
    tip = _git_stdout(root, "rev-parse", f"refs/heads/{upstream_branch}")
    if not tip:
        # Bare name fallback (some fixtures use un-namespaced refs).
        tip = _git_stdout(root, "rev-parse", upstream_branch)
    if not tip:
        return _finish(False, REASON_LANE_TIP_UNAVAILABLE)

    # --- step 7: vacuous discharge vs unmerged work ---
    if not task_tip or not _is_ancestor(tip, task_tip):
        return _finish(False, REASON_LANDING_RECORD_MISSING)
    return _finish(True, None)


def collect_unsatisfied_dependencies(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    depends_on: dict[str, list[str]],
    *,
    log: Any | None = None,
) -> tuple[list[str], str | None]:
    """Return ``(blocked_by, reason)`` for transitive unsatisfied ancestors.

    Empty ``blocked_by`` means the lane may dispatch under depends_on scheduling.
    Stops at the first unsatisfied ancestor (dispatch only needs one blocker).
    Predicate and git-ancestry results are memoized for this call only.
    """
    blocked: list[str] = []
    first_reason: str | None = None
    # Per-invocation only — never retained across calls (staleness).
    memo: dict[str, Any] = {"predicate": {}, "git_ancestor": {}}
    for ancestor in depends_on_ancestors(depends_on, lane_id):
        ok, reason = lane_dependency_satisfied(
            orchestrator_root,
            task_ref,
            ancestor,
            lane_id,
            log=log,
            _memo=memo,
        )
        if ok:
            continue
        blocked.append(ancestor)
        reason = reason or REASON_UNRESOLVED_UPSTREAM
        if first_reason is None:
            first_reason = reason
        _count_dependency_refusal(reason)
        # PLAN0181-S2GATE-LOGRAISE-DEPGATE-01 [AGT-10][RES-13][OBS-08]:
        # blocked/first_reason already assigned — diagnostic enrichment must
        # never abort the gate. Protect the DB read (outcome=None on fault)
        # and route the sink through _safe_log; event/field names unchanged.
        outcome: str | None = None
        try:
            outcome = _latest_worker_report_outcome(task_ref, ancestor)
        except Exception:  # noqa: BLE001 — diagnostic-only; fall back to None
            outcome = None
        _safe_log(
            log,
            "INFO",
            "lane_dependency_refused",
            lane_id=lane_id,
            blocked_by=ancestor,
            reason=reason,
            outcome=outcome,
            ancestry="unsatisfied",
        )
        # First blocker short-circuit: remaining ancestors are not evaluated.
        break
    return blocked, first_reason


def _complete_lane_plan_cursor(
    task_ref: str, lane_id: str, *, worker_message_id: Optional[int] = None
) -> Optional[dict[str, Any]]:
    """Mark the newest dispatched plan cursor for a lane complete."""
    from workbay_orchestrator_mcp.lanes import plan_cursor  # noqa: PLC0415

    payload = _require_dict_payload(
        plan_cursor(
            operation="list",
            task_ref=task_ref,
            state="dispatched",
            lane_id=lane_id,
            limit=20,
            fields="plan_item_id,summary,source_heading",
        ),
        source=f"plan_cursor(list complete:{lane_id})",
    )
    if payload.get("ok") is not True:
        raise RuntimeError(f"Failed to list plan cursors for {lane_id}.")
    rows = payload.get("cursors", [])
    if not isinstance(rows, list) or not rows:
        return None
    row = rows[0]
    if not isinstance(row, dict):
        return None
    update = _require_dict_payload(
        plan_cursor(
            operation="upsert",
            task_ref=task_ref,
            plan_item_id=str(row.get("plan_item_id") or ""),
            state="completed",
            lane_id=lane_id,
            worker_message_id=worker_message_id,
            summary=str(row.get("summary") or ""),
            source_heading=str(row.get("source_heading") or "") or None,
        ),
        source=f"plan_cursor(upsert complete:{lane_id})",
    )
    if update.get("ok") is not True:
        raise RuntimeError(f"Failed to complete plan cursor for {lane_id}.")
    cursor = update.get("cursor")
    return cursor if isinstance(cursor, dict) else None


# ---------------------------------------------------------------------------
# fresh_worktree provisioning (redispatch_mode: fresh_worktree)
# ---------------------------------------------------------------------------


# A fresh worktree created outside ``make task-start`` still wants a
# worktree-root ``.venv`` so a bare ``pytest`` resolves locally. The lifecycle
# ``provision-env`` entry point is located via ``WORKBAY_LIFECYCLE_DIR``, else
# ``scripts/workbay_lifecycle`` under the orchestrator repo root.
WORKBAY_LIFECYCLE_DIR_ENV = "WORKBAY_LIFECYCLE_DIR"


def _lifecycle_dir(orchestrator_root: Path) -> Optional[Path]:
    """Resolve the lifecycle scripts dir via the shared discovery rule."""
    override = resolve_env_alias(WORKBAY_LIFECYCLE_DIR_ENV)
    candidate = Path(override) if override else orchestrator_root / "scripts" / "workbay_lifecycle"
    return candidate if candidate.is_dir() else None


def _provision_root_venv(orchestrator_root: Path, worktree: Path) -> dict[str, Any]:
    """Provision the new worktree's root ``.venv`` via ``provision-env``.

    Returns a status dict (``invoked`` / ``absent`` / ``failed``) so callers
    and tests can distinguish "ran provisioning" from "silently did nothing".
    Never raises and never aborts fresh-lane creation.
    """
    lifecycle_dir = _lifecycle_dir(orchestrator_root)
    if lifecycle_dir is None:
        sys.stderr.write(
            "orchestrator: lifecycle provisioning entry point not found "
            f"(set {WORKBAY_LIFECYCLE_DIR_ENV} or add scripts/workbay_lifecycle "
            f"under {orchestrator_root}); run manually before tests: "
            f"python <lifecycle> provision-env --worktree {worktree}\n"
        )
        return {"status": "absent", "worktree": str(worktree)}
    proc = subprocess.run(
        [
            sys.executable,
            str(lifecycle_dir),
            "provision-env",
            "--worktree",
            str(worktree),
            "--json",
        ],
        cwd=str(orchestrator_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        sys.stderr.write(
            f"orchestrator: provision-env failed (exit {proc.returncode}) for "
            f"{worktree}; run manually: python {lifecycle_dir} provision-env "
            f"--worktree {worktree}\n"
        )
        return {
            "status": "failed",
            "worktree": str(worktree),
            "returncode": proc.returncode,
        }
    return {"status": "invoked", "worktree": str(worktree)}


def _provision_fresh_worktree(
    orchestrator_root: Path,
    task_ref: str,
    lane_id: str,
    *,
    dry_run: bool = False,
) -> Optional[Path]:
    """Create a clean worktree for a lane branched from the orchestrator HEAD.

    Returns the new worktree path, or ``None`` if provisioning failed or was skipped.
    The new worktree uses the configured root or sibling default, with a
    timestamped suffix so concurrent lanes never collide.
    """
    import datetime as _dt

    from lane_manifest import get_lane_config

    config = get_lane_config(task_ref, lane_id, orchestrator_root=str(orchestrator_root))
    if not config:
        return None

    # The manifest is a projection that can outlive a lane's terminal row.
    # Read the durable row before probing HEAD or creating a branch/worktree;
    # unreadable or mismatched row identity fails closed for apply mode.
    from workbay_orchestrator_mcp.orchestration.lane_materialize import (
        _default_get_row,
        _row_is_terminal_or_landed,
    )

    try:
        lane_row = _default_get_row(task_ref, lane_id)
    except Exception:  # noqa: BLE001 — an unreadable row cannot authorize provisioning
        lane_row = None
    if lane_row is not None:
        if (
            not isinstance(lane_row, Mapping)
            or str(lane_row.get("task_ref") or "") != task_ref
            or str(lane_row.get("lane_id") or "") != lane_id
            or _row_is_terminal_or_landed(lane_row)
        ):
            return None
    elif not dry_run:
        # Applying without a durable row could recreate a lane whose identity
        # or terminal disposition is unknown. Dry-run remains side-effect free.
        return None

    # Resolve the base branch (current HEAD of the orchestrator root)
    head_result = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
        cwd=orchestrator_root,
        capture_output=True,
        text=True,
        check=False,
    )
    base_branch = head_result.stdout.strip() or "main"

    timestamp = _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%d-%H%M%S")
    fresh_branch = f"codex/{task_ref}-{lane_id}-fresh-{timestamp}"
    fresh_wt = worktree_root.lane_dir(orchestrator_root, f"{lane_id}-fresh-{timestamp}")

    if dry_run:
        return fresh_wt

    result = subprocess.run(
        ["git", "worktree", "add", "-b", fresh_branch, str(fresh_wt), base_branch],
        cwd=orchestrator_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        return None

    # internal: provision the new worktree's root ``.venv`` so lane
    # workers get worktree-local pytest resolution. Best-effort: an absent or
    # failing entry point warns but does not unwind the created worktree.
    _provision_root_venv(orchestrator_root, fresh_wt)

    return fresh_wt


def __getattr__(name: str) -> Any:
    """Lazy re-export for the shared decision-id constructor.

    The import is function-local in :func:`record_reclaim_candidate` so a
    skewed handoff install cannot fail this module at import time
    (PLAN0181-S2GATE2-MODULE-LEVEL-XPKG-IMPORT-01). Attribute access still
    resolves the same object for identity pins and external callers.
    """
    if name in {"reclaim_candidate_decision_id", "branch_reclaim_candidate_decision_id"}:
        from workbay_handoff_mcp.lanes_recording import (  # noqa: PLC0415
            branch_reclaim_candidate_decision_id as _branch_fn,
        )
        from workbay_handoff_mcp.lanes_recording import (
            reclaim_candidate_decision_id as _fn,
        )

        return _branch_fn if name == "branch_reclaim_candidate_decision_id" else _fn
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
