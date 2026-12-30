"""Read-only next-step projection for WorkBay lanes.

Computes a single deterministic, JSON-serializable next operation for a lane
from existing authority records (lane row, remote job ledger, Git tips, review
runs, passing gate receipt, and review-cycle round accounting). This module is
a projection (DATA-14): it stores no lane state, never mutates the Git index,
and performs no actions. The one file a call may refresh is the derived index of
pass records (``offload-pass-index/branches.jsonl``), which the shared history
reader rebuilds from those records.

``holds`` intentionally stays ``omitted`` in :func:`read_lane_facts`: the full
cross-lane hold walk in ``review_cycle_holds`` takes roughly half a minute,
which would blow past the bounded snapshot deadline of ``lane_status`` (RES-02).
Because ``holds`` is explicitly reported as ``omitted`` in ``evidence`` and
listed in ``not_checked``, callers see that holds were not checked while
round-starting flows remain usable and explicit hold facts passed into
:func:`next_step` still gate cleanly.
"""

from __future__ import annotations

import json
import os
import re
import stat
import subprocess
import time
from collections.abc import Mapping, Sequence
from contextvars import copy_context
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from typing import Any

from workbay_handoff_mcp.enums import TERMINAL_LANE_STATUSES, LaneStatus
from workbay_handoff_mcp.shared_write_context import assert_no_write_lock_held

SCHEMA = "workbay-lane-next-step/1"

FACT_STATES: frozenset[str] = frozenset({"known", "stale", "unavailable", "empty", "omitted"})
FACT_NAMES: tuple[str, ...] = ("row", "job", "tips", "review", "gate", "holds", "rounds")

OPERATIONS: frozenset[str] = frozenset(
    {
        "wait_job",
        "collect_job",
        "reconcile_job",
        "provision",
        "start_round",
        "request_review",
        "run_gate",
        "land",
        "retire",
        "resolve_hold",
        "ask_operator",
        "repair_evidence",
        "none",
    }
)

KNOWN_LANE_STATUSES: frozenset[str] = frozenset(status.value for status in LaneStatus)

MAX_FACT_AGE_SECONDS = 600
MAX_REVIEW_RUNS = 1000
REVIEW_RUNS_PAGE_SIZE = 100
GIT_TIMEOUT_S = 10.0

MAX_JOB_ENTRY_BYTES = 4 * 1024 * 1024
MAX_ROUND_LEDGER_BYTES = 64 * 1024 * 1024
MAX_GRANT_FILE_BYTES = 64 * 1024
MAX_JOB_LEDGER_ENTRIES = 20_000
JOB_LEDGER_SCAN_TIMEOUT_S = 10.0
_READ_CHUNK_BYTES = 65_536

_TERMINAL_JOB_STAGES: frozenset[str] = frozenset({"completed", "dead_letter"})
_PASSING_VERDICTS: frozenset[str] = frozenset({"pass", "pass_with_findings"})
_REWORK_VERDICTS: frozenset[str] = frozenset({"fail", "conditional_pass"})
_VERDICT_SEVERITY: dict[str, int] = {
    "pass": 0,
    "pass_with_findings": 1,
    "conditional_pass": 2,
    "fail": 3,
}
_UNKNOWN_VERDICT_SEVERITY = 4
_GIT_SHA_RE = re.compile(r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")
_MAX_FACT_AGE = timedelta(seconds=MAX_FACT_AGE_SECONDS)


@dataclass(frozen=True)
class Fact:
    """One observed (or unobserved) fact handed to :func:`next_step`."""

    state: str
    value: Any = None
    observed_at: str | None = None
    detail: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.state, str) or self.state not in FACT_STATES:
            raise ValueError(f"Invalid fact state: {self.state!r}")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_aware_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value or value != value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


def _resolve_now(now: datetime | str | None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    if isinstance(now, str):
        parsed = _parse_aware_timestamp(now)
        if parsed is None:
            raise ValueError(f"now must be an ISO-8601 timezone-aware timestamp: {now!r}")
        return parsed
    if isinstance(now, datetime):
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        return now
    raise TypeError(f"now must be a datetime, ISO-8601 str, or None, got {type(now).__name__}")


def _owner_for(operation: str) -> str:
    if operation == "wait_job":
        return "vm"
    if operation == "ask_operator":
        return "operator"
    if operation == "none":
        return "nobody"
    return "coordinator"


def _is_json_safe(value: Any) -> bool:
    if value is None or isinstance(value, (bool, int, float, str)):
        return True
    if isinstance(value, list):
        return all(_is_json_safe(item) for item in value)
    if isinstance(value, dict):
        return all(isinstance(k, str) and _is_json_safe(v) for k, v in value.items())
    return False


def _optional_nonempty_str(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped if stripped else None


def _short_branch(value: Any) -> str | None:
    branch = _optional_nonempty_str(value)
    if branch is None:
        return None
    return branch.removeprefix("refs/heads/")


def _verdict_rank(verdict: Any) -> int:
    if isinstance(verdict, str) and verdict in _VERDICT_SEVERITY:
        return _VERDICT_SEVERITY[verdict]
    return _UNKNOWN_VERDICT_SEVERITY


def _open_job_count(open_jobs: Any) -> int | None:
    if open_jobs is None:
        return 1
    if isinstance(open_jobs, bool):
        return None
    if isinstance(open_jobs, int):
        return open_jobs if open_jobs >= 0 else None
    if isinstance(open_jobs, Sequence) and not isinstance(open_jobs, (str, bytes)):
        return len(open_jobs)
    return None


def next_step(facts: Mapping[str, Fact], *, now: datetime | str | None = None) -> dict[str, Any]:
    """Pure projection from observed facts to a single next-step decision.

    Performs no I/O. Every missing fact counts as ``omitted``; every ``known``
    fact older than ten minutes, or with a missing, unreadable, or zone-less
    timestamp, counts as ``stale``. Only facts required to reach the first
    applicable answer can block it (AGT-10, SECD-05).
    """
    if not isinstance(facts, Mapping):
        raise TypeError(f"facts must be a mapping, got {type(facts).__name__}")

    now_dt = _resolve_now(now)

    ordered_names: list[str] = list(FACT_NAMES)
    for key in sorted(facts):
        if key not in FACT_NAMES:
            ordered_names.append(key)

    effective: dict[str, Fact] = {}
    evidence: dict[str, dict[str, str | None]] = {}
    not_checked: list[str] = []
    oldest_known_dt: datetime | None = None
    oldest_known_raw: str | None = None

    for name in ordered_names:
        if name in facts:
            raw_fact = facts[name]
            if not isinstance(raw_fact, Fact):
                raise TypeError(f"facts[{name!r}] must be a Fact, got {type(raw_fact).__name__}")
        else:
            raw_fact = Fact("omitted")

        obs_raw = raw_fact.observed_at if isinstance(raw_fact.observed_at, str) else None
        eff_state = raw_fact.state

        if raw_fact.state == "known":
            parsed_dt = _parse_aware_timestamp(raw_fact.observed_at)
            if parsed_dt is None or (now_dt - parsed_dt) > _MAX_FACT_AGE:
                eff_state = "stale"
            else:
                if oldest_known_dt is None or parsed_dt < oldest_known_dt:
                    oldest_known_dt = parsed_dt
                    oldest_known_raw = obs_raw

        eff_fact = (
            raw_fact
            if eff_state == raw_fact.state
            else Fact(eff_state, value=raw_fact.value, observed_at=obs_raw, detail=raw_fact.detail)
        )
        effective[name] = eff_fact
        evidence[name] = {"state": eff_state, "observed_at": obs_raw}
        if eff_state == "omitted":
            not_checked.append(name)

    not_checked.sort()

    expected_head: str | None = None
    tips_fact = effective["tips"]
    if tips_fact.state == "known" and isinstance(tips_fact.value, Mapping):
        raw_head = tips_fact.value.get("head")
        if isinstance(raw_head, str) and raw_head.strip():
            expected_head = raw_head

    def _result(
        operation: str,
        reason: str,
        *,
        needs: Sequence[Any] = (),
        retry_when: str | None = None,
    ) -> dict[str, Any]:
        return {
            "schema": SCHEMA,
            "operation": operation,
            "owner": _owner_for(operation),
            "reason": reason,
            "needs": list(needs),
            "expected_head": expected_head,
            "observed_at": oldest_known_raw,
            "evidence": evidence,
            "not_checked": not_checked,
            "retry_when": retry_when,
        }

    def _repair(reason: str, fact_name: str) -> dict[str, Any]:
        return _result("repair_evidence", reason, needs=[fact_name], retry_when="after_evidence")

    def _decide_round(round_reason: str) -> dict[str, Any]:
        holds_fact = effective["holds"]
        if holds_fact.state in {"stale", "unavailable"}:
            return _repair(f"holds_{holds_fact.state}", "holds")
        if holds_fact.state == "known":
            if (
                not isinstance(holds_fact.value, Sequence)
                or isinstance(holds_fact.value, (str, bytes))
                or not _is_json_safe(list(holds_fact.value))
            ):
                return _repair("holds_unavailable", "holds")
            if len(holds_fact.value) > 0:
                return _result(
                    "resolve_hold",
                    "held_by_other_lane",
                    needs=list(holds_fact.value),
                    retry_when="after_release",
                )
        # holds_fact.state in {"omitted", "empty"} or empty list proceeds to rounds.

        rounds_fact = effective["rounds"]
        if rounds_fact.state != "known":
            return _repair(f"rounds_{rounds_fact.state}", "rounds")
        if not isinstance(rounds_fact.value, Mapping):
            return _repair("rounds_unavailable", "rounds")
        needs_approval = rounds_fact.value.get("needs_approval")
        if not isinstance(needs_approval, bool):
            return _repair("rounds_unavailable", "rounds")
        remaining = rounds_fact.value.get("remaining")
        if remaining is not None and (isinstance(remaining, bool) or not isinstance(remaining, int) or remaining < 0):
            return _repair("rounds_unavailable", "rounds")
        if needs_approval:
            return _result(
                "ask_operator",
                "round_approval_needed",
                needs=["round_grant"],
                retry_when="after_grant",
            )
        return _result("start_round", round_reason)

    # 1. row {status, worktree_present}
    row_fact = effective["row"]
    if row_fact.state != "known":
        return _repair(f"row_{row_fact.state}", "row")
    if not isinstance(row_fact.value, Mapping):
        return _repair("row_unavailable", "row")
    status = row_fact.value.get("status")
    worktree_present = row_fact.value.get("worktree_present")
    if not isinstance(status, str) or status not in KNOWN_LANE_STATUSES:
        return _repair("status_unknown", "row")
    if status in TERMINAL_LANE_STATUSES:
        if worktree_present is True:
            return _result("retire", "terminal_with_worktree")
        if worktree_present is False:
            return _result("none", "terminal")
        return _repair("row_unavailable", "row")

    # 2. job {job_id, stage, submit_state, process_live, open_jobs}
    job_fact = effective["job"]
    if job_fact.state in {"unavailable", "stale", "omitted"}:
        return _repair(f"job_{job_fact.state}", "job")
    if job_fact.state == "known":
        if not isinstance(job_fact.value, Mapping):
            return _repair("job_unavailable", "job")
        open_count = _open_job_count(job_fact.value.get("open_jobs"))
        if open_count is None:
            return _repair("job_unavailable", "job")
        if open_count > 1:
            return _result("reconcile_job", "several_open_jobs")
        stage = job_fact.value.get("stage")
        if stage == "done":
            return _result("collect_job", "job_done")
        if stage == "intent":
            submit_state = job_fact.value.get("submit_state")
            if submit_state == "ambiguous":
                return _result("reconcile_job", "submit_ambiguous")
            return _result("reconcile_job", "submit_not_confirmed")
        if stage == "submitted":
            process_live = job_fact.value.get("process_live")
            if process_live is False:
                return _result("collect_job", "job_process_ended")
            return _result("wait_job", "job_running", retry_when="job_done")
        return _result("reconcile_job", "job_stage_unknown")

    # 3. blocked / planned without worktree
    if status == "blocked":
        return _result("resolve_hold", "lane_blocked", retry_when="after_unblock")
    if status == "planned":
        if worktree_present is False:
            return _result("provision", "planned_without_worktree")
        if worktree_present is not True:
            return _repair("row_unavailable", "row")

    # 4. tips {head, ahead, dirty}
    if tips_fact.state != "known":
        return _repair(f"tips_{tips_fact.state}", "tips")
    if not isinstance(tips_fact.value, Mapping):
        return _repair("tips_unavailable", "tips")
    dirty = tips_fact.value.get("dirty")
    if dirty is True:
        return _repair("worktree_dirty", "tips")
    if dirty is not False:
        return _repair("worktree_unread", "tips")
    ahead = tips_fact.value.get("ahead")
    if isinstance(ahead, bool) or not isinstance(ahead, int) or ahead < 0:
        return _repair("tips_unavailable", "tips")
    if ahead == 0:
        return _decide_round("no_work_yet")
    if expected_head is None:
        return _repair("tips_unavailable", "tips")

    # 5. review {verdict, commit_sha}
    review_fact = effective["review"]
    if review_fact.state in {"unavailable", "stale", "omitted"}:
        return _repair(f"review_{review_fact.state}", "review")
    if review_fact.state == "empty":
        return _result("request_review", "head_not_reviewed")
    if not isinstance(review_fact.value, Mapping):
        return _repair("review_unavailable", "review")
    review_commit = review_fact.value.get("commit_sha")
    if not isinstance(review_commit, str) or review_commit != expected_head:
        return _result("request_review", "head_not_reviewed")
    verdict = review_fact.value.get("verdict")
    if isinstance(verdict, str) and verdict in _REWORK_VERDICTS:
        return _decide_round("changes_requested")
    if not isinstance(verdict, str) or verdict not in _PASSING_VERDICTS:
        return _repair("review_verdict_unknown", "review")

    # 6. gate {test_id, commit_sha}
    gate_fact = effective["gate"]
    if gate_fact.state in {"unavailable", "stale", "omitted"}:
        return _repair(f"gate_{gate_fact.state}", "gate")
    if gate_fact.state == "empty":
        return _result("run_gate", "head_not_tested")
    if not isinstance(gate_fact.value, Mapping):
        return _repair("gate_unavailable", "gate")
    gate_commit = gate_fact.value.get("commit_sha")
    if not isinstance(gate_commit, str) or gate_commit != expected_head:
        return _result("run_gate", "head_not_tested")
    test_id = gate_fact.value.get("test_id")
    valid_test_id = (isinstance(test_id, int) and not isinstance(test_id, bool) and test_id > 0) or (
        isinstance(test_id, str) and bool(test_id.strip())
    )
    if not valid_test_id:
        return _repair("gate_unavailable", "gate")

    return _result("land", "reviewed_and_tested")


# ---------------------------------------------------------------------------
# Handoff-store / accounting fetchers (looked up on this module at call time)
# ---------------------------------------------------------------------------


def fetch_review_runs(task_ref: str, *, limit: int, offset: int) -> dict[str, Any]:
    """Read one page of review runs for ``task_ref`` without creating a DB."""
    from workbay_handoff_mcp import review_findings_queries
    from workbay_handoff_mcp.runtime import get_runtime_config

    db_path = Path(get_runtime_config().db_path)
    if not db_path.is_file():
        raise FileNotFoundError(str(db_path))
    envelope = review_findings_queries.list_review_runs(
        task_ref=task_ref,
        limit=limit,
        offset=offset,
    )
    if not isinstance(envelope, Mapping) or envelope.get("ok") is not True:
        raise RuntimeError("list_review_runs_failed")
    data = envelope.get("data")
    if not isinstance(data, Mapping) or not isinstance(data.get("runs"), list):
        raise ValueError("list_review_runs_unreadable")
    return {
        "runs": list(data["runs"]),
        "has_more": bool(data.get("has_more", False)),
    }


def fetch_gate(task_ref: str, head: str) -> tuple[int | None, str | None]:
    """Read the passing gate receipt at ``head`` without creating a DB."""
    from workbay_handoff_mcp.runtime import get_runtime_config

    from . import lane_landing_drain

    db_path = Path(get_runtime_config().db_path)
    if not db_path.is_file():
        return None, "verified_tests_read_failed:FileNotFoundError"
    return lane_landing_drain._passing_gate_id(task_ref, head)


def _read_bounded_file(path: Path | str, *, max_bytes: int, dir_fd: int | None = None) -> bytes:
    """Open and read a regular, non-symlink file without blocking, up to ``max_bytes``."""
    if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 0:
        raise ValueError("invalid_max_bytes")
    flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC
    fd = os.open(path, flags, dir_fd=dir_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError("not_regular_file")
        if not (st.st_mode & 0o444):
            raise PermissionError("file_unreadable")
        if st.st_size > max_bytes:
            raise ValueError("file_too_large")
        chunks: list[bytes] = []
        total = 0
        limit = max_bytes + 1
        while total < limit:
            chunk = os.read(fd, min(_READ_CHUNK_BYTES, limit - total))
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        if total > max_bytes:
            raise ValueError("file_too_large")
        return b"".join(chunks)
    finally:
        os.close(fd)


def _check_dir_exists_or_absent(directory: Path) -> bool:
    """Return True if ``directory`` is an accessible directory, False if absent.

    Dangling symlinks and non-directories raise rather than looking absent.
    """
    try:
        st = os.lstat(directory)
    except FileNotFoundError:
        return False
    if stat.S_ISLNK(st.st_mode):
        try:
            target_st = os.stat(directory)
        except FileNotFoundError as exc:
            raise OSError("dangling_directory_symlink") from exc
        if not stat.S_ISDIR(target_st.st_mode):
            raise NotADirectoryError("not_a_directory")
        return True
    if not stat.S_ISDIR(st.st_mode):
        raise NotADirectoryError("not_a_directory")
    return True


def _validate_grant_files(ledger_dir: Path) -> bool:
    """Pre-check every ``*.json`` grant file bounded before handing over to ``read_approvals``."""
    if not _check_dir_exists_or_absent(ledger_dir):
        return False
    approvals_dir = ledger_dir / "review_cycle_approvals"
    dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    try:
        dir_fd = os.open(approvals_dir, dir_flags)
    except FileNotFoundError:
        return False
    try:
        deadline = time.monotonic() + JOB_LEDGER_SCAN_TIMEOUT_S
        names: list[str] = []
        entry_count = 0
        with os.scandir(dir_fd) as entries:
            for entry in entries:
                if time.monotonic() > deadline:
                    raise TimeoutError("grant_scan_timeout")
                entry_count += 1
                if entry_count > MAX_JOB_LEDGER_ENTRIES:
                    raise ValueError("grant_entry_limit_exceeded")
                if entry.name.endswith(".json"):
                    names.append(entry.name)
        names.sort()
        for name in names:
            if time.monotonic() > deadline:
                raise TimeoutError("grant_scan_timeout")
            _read_bounded_file(name, max_bytes=MAX_GRANT_FILE_BYTES, dir_fd=dir_fd)
    finally:
        os.close(dir_fd)
    return True


def fetch_round_accounting(branch: str, *, root: Path | str) -> Mapping[str, Any]:
    """Read ``subject_accounting`` and usable grants for ``branch`` without writes or locks."""
    assert_no_write_lock_held("subprocess")
    from .pass_outcome_class import PassOutcomeClass
    from .review_cycle_approval import _next_round
    from .review_cycle_dispatch import _configured_review_cycle, authority, trusted_policy
    from .review_cycle_grant_policy import select_usable_grant
    from .review_cycle_ledger import (
        ReviewCycleLedger,
        effective_outcome_class,
        read_approvals,
        subject_accounting,
    )

    repo = Path(root)
    config = _configured_review_cycle(repo)
    policy = replace(
        trusted_policy(),
        routes=config.get("routes", {}),
        approval_thresholds=config.get("approval_thresholds", {}),
    )
    ledger_path = authority(repo) / "review_cycle_ledger.json"
    ledger = ReviewCycleLedger(ledger_path, policy, repo=repo)
    if not _check_dir_exists_or_absent(ledger_path.parent):
        data: dict[str, Any] = {"rows": {}, "subjects": {}}
    else:
        try:
            raw_ledger = _read_bounded_file(ledger_path, max_bytes=MAX_ROUND_LEDGER_BYTES)
        except FileNotFoundError:
            data = {"rows": {}, "subjects": {}}
        else:
            data = ledger._decode(raw_ledger)

    approvals = read_approvals(ledger_path.parent) if _validate_grant_files(ledger_path.parent) else []
    account = dict(subject_accounting(data, branch, policy))
    # Legacy verification may bind the handoff runtime ContextVar. Discard
    # that binding on both success and refusal without touching the caller.
    next_round = copy_context().run(_next_round, ledger, data, branch, "implement")
    threshold = policy.threshold("implement")
    account["next_implement_round"] = next_round
    account["remaining_implement_rounds"] = max(0, threshold - (next_round - 1))
    needs_approval = account["terminal"] or next_round > threshold
    if needs_approval:
        usable_grant = select_usable_grant(
            approvals,
            data["rows"].values(),
            subject=branch,
            kind="implement",
            number=next_round,
            effective_outcome_fn=partial(effective_outcome_class, data),
            infra_stop_value=PassOutcomeClass.INFRA_STOP.value,
            pending_value=PassOutcomeClass.PENDING.value,
        )
        needs_approval = usable_grant is None
    account["next_implement_needs_operator_approval"] = needs_approval
    return account


# ---------------------------------------------------------------------------
# Read-only fact readers
# ---------------------------------------------------------------------------


def _git_env() -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in {"GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"}
    }
    env["GIT_OPTIONAL_LOCKS"] = "0"
    env["GIT_NO_LAZY_FETCH"] = "1"
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    return env


def _run_git(cwd: Path, *args: str, timeout: float = GIT_TIMEOUT_S) -> subprocess.CompletedProcess[str]:
    assert_no_write_lock_held("subprocess")
    return subprocess.run(
        [
            "git",
            "-C",
            str(cwd),
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.hooksPath=/dev/null",
            *args,
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
        env=_git_env(),
    )


def _check_worktree_present(worktree_path: str | None, root: Path) -> bool | None:
    if worktree_path is None:
        return None
    wt = Path(worktree_path)
    if not wt.is_absolute():
        wt = root / wt
    try:
        st = os.stat(wt)
    except (FileNotFoundError, NotADirectoryError):
        return False
    except OSError:
        return None
    return stat.S_ISDIR(st.st_mode)


def _read_row_fact(row: Any, root: Path, observed_at: str) -> tuple[Fact, dict[str, Any]]:
    try:
        if not isinstance(row, Mapping):
            raise TypeError("row must be a mapping")
        task_ref = _optional_nonempty_str(row.get("task_ref"))
        lane_id = _optional_nonempty_str(row.get("lane_id"))
        status = _optional_nonempty_str(row.get("status"))
        branch = _optional_nonempty_str(row.get("branch"))
        worktree_path = _optional_nonempty_str(row.get("worktree_path"))
        target_branch = _optional_nonempty_str(row.get("target_branch"))
        worktree_present = _check_worktree_present(worktree_path, root)
        parsed = {
            "task_ref": task_ref,
            "lane_id": lane_id,
            "status": status,
            "branch": branch,
            "worktree_path": worktree_path,
            "target_branch": target_branch,
            "worktree_present": worktree_present,
        }
        return Fact("known", parsed, observed_at=observed_at), parsed
    except Exception as exc:  # noqa: BLE001 - reader never raises
        return Fact("unavailable", observed_at=observed_at, detail=type(exc).__name__), {}


def _normalize_optional_path(value: Any, *, name: str) -> Path:
    if isinstance(value, Path):
        raw = str(value)
    elif isinstance(value, str):
        raw = value
    else:
        raise TypeError(f"{name} must be a Path or str")
    if not raw.strip() or "\x00" in raw:
        raise ValueError(f"invalid {name}")
    return Path(raw).expanduser()


def _runtime_matches_workspace(config: Any, resolved_root: Path) -> bool:
    ws_root = getattr(config, "workspace_root", None)
    if ws_root is None:
        raise ValueError("runtime_workspace_root_missing")
    candidates = [_normalize_optional_path(ws_root, name="workspace_root").resolve()]
    for attr in ("state_workspace_root", "git_workspace_root"):
        extra = getattr(config, attr, None)
        if extra is not None:
            candidates.append(_normalize_optional_path(extra, name=attr).resolve())
    if resolved_root in candidates:
        return True
    git_marker = resolved_root / ".git"
    try:
        marker_st = os.lstat(git_marker)
    except FileNotFoundError:
        return False
    if stat.S_ISREG(marker_st.st_mode):
        proc = _run_git(resolved_root, "rev-parse", "--path-format=absolute", "--git-common-dir")
        if proc.returncode != 0:
            raise ValueError("workspace_common_dir_unresolvable")
        common_raw = proc.stdout.strip()
        if not common_raw:
            raise ValueError("workspace_common_dir_empty")
        common_path = Path(common_raw).resolve()
        primary = common_path.parent if common_path.name == ".git" else common_path
        return primary in candidates
    return False


def _resolve_state_dir(root: Path, state_dir: Path | str | None = None) -> Path:
    if state_dir is not None:
        candidate = _normalize_optional_path(state_dir, name="state_dir")
        if not candidate.is_absolute():
            candidate = root / candidate
        return candidate

    resolved_root = root.expanduser().resolve()
    from workbay_handoff_mcp.runtime import RuntimeNotConfiguredError, get_runtime_config

    try:
        config = get_runtime_config()
    except RuntimeNotConfiguredError:
        return root / ".task-state"

    if _runtime_matches_workspace(config, resolved_root):
        raw_state = getattr(config, "state_dir", None)
        if raw_state is None:
            raise ValueError("runtime_state_dir_missing")
        candidate = _normalize_optional_path(raw_state, name="state_dir")
        if not candidate.is_absolute():
            candidate = resolved_root / candidate
        return candidate

    return root / ".task-state"


def _scan_job_ledger(
    resolved_state_dir: Path, task_ref: str | None = None, lane_id: str | None = None
) -> list[tuple[Path, dict[str, Any]]]:
    """Validate every job record, retaining only open jobs for the requested lane."""
    if not _check_dir_exists_or_absent(resolved_state_dir):
        return []
    remote_jobs_dir = resolved_state_dir / "remote-jobs"
    try:
        rj_st = os.lstat(remote_jobs_dir)
    except FileNotFoundError:
        return []
    if stat.S_ISLNK(rj_st.st_mode) or not stat.S_ISDIR(rj_st.st_mode):
        raise NotADirectoryError("remote_jobs_not_directory")

    ledger_dir = remote_jobs_dir / "ledger"
    dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC
    try:
        dir_fd = os.open(ledger_dir, dir_flags)
    except FileNotFoundError:
        return []

    open_records: list[tuple[Path, dict[str, Any]]] = []
    try:
        deadline = time.monotonic() + JOB_LEDGER_SCAN_TIMEOUT_S
        matching_names: list[str] = []
        entry_count = 0
        with os.scandir(dir_fd) as entries:
            for entry in entries:
                if time.monotonic() > deadline:
                    raise TimeoutError("job_ledger_scan_timeout")
                entry_count += 1
                if entry_count > MAX_JOB_LEDGER_ENTRIES:
                    raise ValueError("job_ledger_entry_limit_exceeded")
                name = entry.name
                if name.startswith("j") and name.endswith(".json"):
                    matching_names.append(name)

        matching_names.sort()
        for name in matching_names:
            if time.monotonic() > deadline:
                raise TimeoutError("job_ledger_scan_timeout")
            raw_bytes = _read_bounded_file(name, max_bytes=MAX_JOB_ENTRY_BYTES, dir_fd=dir_fd)
            record = json.loads(raw_bytes.decode("utf-8"))
            if not isinstance(record, dict):
                raise ValueError("ledger record is not an object")
            spec = record.get("spec")
            if not isinstance(spec, dict):
                raise ValueError("ledger record missing spec")
            rec_task = spec.get("task_ref")
            rec_lane = spec.get("lane_id")
            if not isinstance(rec_task, str) or not rec_task or not isinstance(rec_lane, str) or not rec_lane:
                raise ValueError("ledger record missing task_ref or lane_id")
            if rec_task != task_ref or rec_lane != lane_id:
                continue
            if record.get("stage") in _TERMINAL_JOB_STAGES:
                continue
            open_records.append((ledger_dir / name, record))
    finally:
        os.close(dir_fd)
    return open_records


def _read_job_fact(
    task_ref: str | None,
    lane_id: str | None,
    state_dir: Path,
    observation: Mapping[str, Any] | None,
    observed_at: str,
) -> Fact:
    if task_ref is None or lane_id is None:
        raise ValueError("missing task_ref or lane_id")
    open_records = _scan_job_ledger(state_dir, task_ref, lane_id)
    if not open_records:
        return Fact("empty", observed_at=observed_at)

    process_live: bool | None = None
    if isinstance(observation, Mapping) and isinstance(observation.get("live_process"), bool):
        process_live = observation["live_process"]

    job_ids = [
        str(rec["spec"].get("job_id")) if isinstance(rec["spec"].get("job_id"), str) else path.stem
        for path, rec in open_records
    ]
    primary = open_records[0][1]
    return Fact(
        "known",
        {
            "job_id": job_ids[0],
            "stage": primary.get("stage"),
            "submit_state": primary.get("submit_state"),
            "process_live": process_live,
            "open_jobs": job_ids,
        },
        observed_at=observed_at,
    )


def _read_tips_fact(
    *,
    root: Path,
    branch: str | None,
    target_branch: str | None,
    worktree_path: str | None,
    worktree_present: bool | None,
    observed_at: str,
) -> tuple[Fact, str | None]:
    try:
        short = _short_branch(branch)
        if short is None or "\x00" in short:
            raise ValueError("missing branch")
        base_raw = (target_branch or "main").strip()
        if not base_raw or "\x00" in base_raw:
            raise ValueError("invalid target_branch")
        branch_ref = f"refs/heads/{short}"
        base_ref = base_raw if base_raw.startswith("refs/") else f"refs/heads/{base_raw}"

        head_proc = _run_git(root, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{branch_ref}^{{commit}}")
        if head_proc.returncode != 0:
            raise ValueError("branch_unresolvable")
        head = head_proc.stdout.strip()
        if _GIT_SHA_RE.fullmatch(head) is None:
            raise ValueError("invalid_head_sha")

        base_proc = _run_git(root, "rev-parse", "--verify", "--quiet", "--end-of-options", f"{base_ref}^{{commit}}")
        if base_proc.returncode != 0:
            raise ValueError("base_unresolvable")
        base_sha = base_proc.stdout.strip()
        if _GIT_SHA_RE.fullmatch(base_sha) is None:
            raise ValueError("invalid_base_sha")

        ahead_proc = _run_git(root, "rev-list", "--count", f"{base_sha}..{head}")
        if ahead_proc.returncode != 0:
            raise ValueError("ahead_count_failed")
        ahead = int(ahead_proc.stdout.strip())
        if ahead < 0:
            raise ValueError("negative_ahead_count")

        dirty: bool | None = None
        if worktree_present is True and worktree_path is not None:
            wt = Path(worktree_path)
            if not wt.is_absolute():
                wt = root / wt
            status_proc = _run_git(wt, "status", "--porcelain=v1", "--untracked-files=normal")
            if status_proc.returncode == 0:
                dirty = bool(status_proc.stdout)
            else:
                dirty = None

        return Fact("known", {"head": head, "ahead": ahead, "dirty": dirty}, observed_at=observed_at), head
    except Exception as exc:  # noqa: BLE001 - reader never raises
        return Fact("unavailable", observed_at=observed_at, detail=type(exc).__name__), None


def _is_branch_review_run(run: Mapping[str, Any]) -> bool:
    """Count only branch-code review runs, accepting absent/None fields on legacy rows."""
    review_mode = run.get("review_mode")
    subject_kind = run.get("subject_kind")
    return (review_mode is None or review_mode == "branch") and (subject_kind is None or subject_kind == "branch")


def _read_review_fact(
    *,
    task_ref: str | None,
    branch: str | None,
    head: str | None,
    observed_at: str,
) -> Fact:
    try:
        short = _short_branch(branch)
        if task_ref is None or short is None or head is None:
            raise ValueError("missing review lookup identity")

        offset = 0
        seen = 0
        matching: list[Mapping[str, Any]] = []

        while True:
            page = fetch_review_runs(task_ref, limit=REVIEW_RUNS_PAGE_SIZE, offset=offset)
            if not isinstance(page, Mapping):
                raise ValueError("review_runs_page_not_mapping")
            runs = page.get("runs")
            has_more = page.get("has_more")
            if not isinstance(runs, Sequence) or isinstance(runs, (str, bytes)) or not isinstance(has_more, bool):
                raise ValueError("review_runs_page_invalid")
            if not runs:
                if has_more:
                    raise ValueError("review_runs_pagination_stalled")
                break
            seen += len(runs)
            if seen > MAX_REVIEW_RUNS or (seen == MAX_REVIEW_RUNS and has_more):
                raise ValueError("review_runs_limit_exceeded")
            for run in runs:
                if not isinstance(run, Mapping):
                    raise ValueError("review_run_not_mapping")
                if (
                    _short_branch(run.get("branch")) == short
                    and run.get("commit_sha") == head
                    and _is_branch_review_run(run)
                ):
                    matching.append(run)
            if not has_more:
                break
            offset += len(runs)

        if not matching:
            return Fact("empty", observed_at=observed_at)

        worst_run = max(matching, key=lambda run: _verdict_rank(run.get("verdict")))
        return Fact(
            "known",
            {"verdict": worst_run.get("verdict"), "commit_sha": head},
            observed_at=observed_at,
        )
    except Exception as exc:  # noqa: BLE001 - reader never raises
        return Fact("unavailable", observed_at=observed_at, detail=type(exc).__name__)


def _read_gate_fact(*, task_ref: str | None, head: str | None, observed_at: str) -> Fact:
    try:
        if task_ref is None or head is None:
            raise ValueError("missing gate lookup identity")
        result: Any = fetch_gate(task_ref, head)
        if not isinstance(result, Sequence) or isinstance(result, (str, bytes)) or len(result) != 2:
            raise ValueError("gate_result_invalid")
        test_id, error = result
        if error is not None:
            raise RuntimeError("gate_read_error")
        if test_id is None:
            return Fact("empty", observed_at=observed_at)
        valid_id = (isinstance(test_id, int) and not isinstance(test_id, bool) and test_id > 0) or (
            isinstance(test_id, str) and bool(test_id.strip())
        )
        if not valid_id:
            raise ValueError("gate_test_id_invalid")
        return Fact("known", {"test_id": test_id, "commit_sha": head}, observed_at=observed_at)
    except Exception as exc:  # noqa: BLE001 - reader never raises
        return Fact("unavailable", observed_at=observed_at, detail=type(exc).__name__)


def _read_rounds_fact(*, branch: str | None, root: Path, job_state: Path, observed_at: str) -> Fact:
    from workbay_handoff_mcp.config import RuntimeConfig

    try:
        short = _short_branch(branch)
        if short is None:
            raise ValueError("missing branch")
        # for_repo asks Git for the repository root.
        assert_no_write_lock_held("subprocess")
        # Every shared reader behind this call takes only plain files of bounded size (RES-02),
        # so a record that changes after the scan is refused there and never waited for.
        history_state = RuntimeConfig.for_repo(root).state_dir
        if history_state.resolve() != job_state.resolve():
            _scan_job_ledger(history_state)
        account = fetch_round_accounting(short, root=root)
        if not isinstance(account, Mapping):
            raise ValueError("round_accounting_not_mapping")
        remaining = account.get("remaining_implement_rounds")
        needs_approval = account.get("next_implement_needs_operator_approval")
        terminal = account.get("terminal", False)
        if isinstance(remaining, bool) or not isinstance(remaining, int) or remaining < 0:
            raise ValueError("invalid remaining_implement_rounds")
        if not isinstance(needs_approval, bool):
            raise ValueError("invalid next_implement_needs_operator_approval")
        if not isinstance(terminal, bool):
            raise ValueError("invalid terminal")
        return Fact(
            "known",
            {"remaining": remaining, "needs_approval": needs_approval},
            observed_at=observed_at,
        )
    except Exception as exc:  # noqa: BLE001 - reader never raises
        return Fact("unavailable", observed_at=observed_at, detail=type(exc).__name__)


def read_lane_facts(
    row: Mapping[str, Any],
    *,
    root: Path | str,
    observation: Mapping[str, Any] | None = None,
    state_dir: Path | str | None = None,
    target_available: bool = True,
) -> dict[str, Fact]:
    """Read all bounded facts for one lane without writing or raising.

    ``holds`` stays ``omitted`` because the hold walk takes roughly half a
    minute and does not fit inside the bounded snapshot budget.
    """
    observed_at = _utc_now()
    try:
        workspace = Path(root)
    except Exception as exc:  # noqa: BLE001 - reader never raises
        err_name = type(exc).__name__
        return {
            "row": Fact("unavailable", observed_at=observed_at, detail=err_name),
            "job": Fact("unavailable", observed_at=observed_at, detail=err_name),
            "tips": Fact("unavailable", observed_at=observed_at, detail=err_name),
            "review": Fact("unavailable", observed_at=observed_at, detail=err_name),
            "gate": Fact("unavailable", observed_at=observed_at, detail=err_name),
            "holds": Fact("omitted", observed_at=None),
            "rounds": Fact("unavailable", observed_at=observed_at, detail=err_name),
        }

    row_fact, parsed = _read_row_fact(row, workspace, observed_at)
    task_ref = parsed.get("task_ref")
    lane_id = parsed.get("lane_id")
    branch = parsed.get("branch")
    worktree_path = parsed.get("worktree_path")
    target_branch = parsed.get("target_branch")
    worktree_present = parsed.get("worktree_present")

    try:
        job_state = _resolve_state_dir(workspace, state_dir=state_dir)
        job_fact = _read_job_fact(task_ref, lane_id, job_state, observation, _utc_now())
    except Exception as exc:  # noqa: BLE001 - never re-open an unreadable ledger through legacy history
        job_fact = Fact("unavailable", observed_at=_utc_now(), detail=type(exc).__name__)
        rounds_fact = Fact("unavailable", observed_at=_utc_now(), detail=job_fact.detail)
    else:
        rounds_fact = _read_rounds_fact(branch=branch, root=workspace, job_state=job_state, observed_at=_utc_now())
    if target_available:
        tips_fact, head = _read_tips_fact(
            root=workspace,
            branch=branch,
            target_branch=target_branch,
            worktree_path=worktree_path,
            worktree_present=worktree_present,
            observed_at=_utc_now(),
        )
    else:
        tips_fact, head = Fact("unavailable", observed_at=_utc_now()), None
    review_fact = _read_review_fact(task_ref=task_ref, branch=branch, head=head, observed_at=_utc_now())
    gate_fact = _read_gate_fact(task_ref=task_ref, head=head, observed_at=_utc_now())

    return {
        "row": row_fact,
        "job": job_fact,
        "tips": tips_fact,
        "review": review_fact,
        "gate": gate_fact,
        "holds": Fact("omitted", observed_at=None),
        "rounds": rounds_fact,
    }


__all__ = [
    "FACT_NAMES",
    "FACT_STATES",
    "GIT_TIMEOUT_S",
    "JOB_LEDGER_SCAN_TIMEOUT_S",
    "KNOWN_LANE_STATUSES",
    "MAX_FACT_AGE_SECONDS",
    "MAX_GRANT_FILE_BYTES",
    "MAX_JOB_ENTRY_BYTES",
    "MAX_JOB_LEDGER_ENTRIES",
    "MAX_REVIEW_RUNS",
    "MAX_ROUND_LEDGER_BYTES",
    "OPERATIONS",
    "SCHEMA",
    "Fact",
    "fetch_gate",
    "fetch_review_runs",
    "fetch_round_accounting",
    "next_step",
    "read_lane_facts",
]
