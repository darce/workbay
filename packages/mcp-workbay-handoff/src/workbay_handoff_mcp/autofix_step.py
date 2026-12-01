"""Commit, test, and record one bounded auto-fix iteration."""

from __future__ import annotations

import fcntl
import math
import os
import selectors
import shutil
import signal
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal, NotRequired, Protocol, TypedDict

from .turn_timing import TurnTimingRecorder, TurnTimingSummary

_TAIL_BYTES = 4096
_MARKER_BYTES = 512
_GIT_TIMEOUT_SECONDS = 30
_GIT_ERRORS = (OSError, subprocess.SubprocessError)
_PROTECTED_BRANCHES = {"main", "master", ""}
_GIT_OPERATIONS = ("MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-apply", "rebase-merge", "sequencer")

AutofixStepStatus = Literal[
    "passed", "failed", "timeout", "worktree_changed", "budget_exhausted", "precondition_refused", "ledger_error"
]


class RollbackReason(TypedDict):
    kind: Literal[
        "invalid_input",
        "iteration_limit",
        "branch_refused",
        "clean_tree",
        "worktree_busy",
        "worktree_changed",
        "git_error",
        "test_failed",
        "test_error",
        "timeout",
    ]
    detail: NotRequired[str]
    exit_code: NotRequired[int]
    timeout_seconds: NotRequired[float]


class RecordTestResult(Protocol):
    def __call__(
        self, *, commit_sha: str, passed: bool, rollback_reason: RollbackReason | None, hypothesis: str
    ) -> Mapping[str, object] | bool | None: ...


@dataclass(frozen=True, slots=True)
class AutofixStepResult:
    status: AutofixStepStatus
    commit_sha: str | None = None
    exit_code: int | None = None
    rollback_reason: RollbackReason | None = None
    tail_output: str = ""
    timing: TurnTimingSummary | None = None
    ledger_error: str | None = None
    rollback_commit_sha: str | None = None
    rollback_error: str | None = None


class _TestOutput:
    """Keep a bounded failure tail and parse complete lines from both streams."""

    def __init__(self) -> None:
        self.timing = TurnTimingRecorder()
        self.tail = b""
        self._pending = b""

    def _observe(self, line: bytes, at_ms: int) -> None:
        if len(line) > _MARKER_BYTES:
            # Keep an oversized marker invalid even if its prefix looks valid.
            line = line[:_MARKER_BYTES] + b" [truncated]"
        self.timing.observe_line(line.decode("utf-8", errors="replace"), observed_unix_ms=at_ms)

    def feed(self, chunk: bytes, at_ms: int) -> None:
        self.tail = (self.tail + chunk)[-_TAIL_BYTES:]
        *lines, remainder = chunk.split(b"\n")
        if not lines:
            self._pending = (self._pending + remainder)[: _MARKER_BYTES + 1]
            return
        self._observe(self._pending + lines[0], at_ms)
        for line in lines[1:]:
            self._observe(line, at_ms)
        self._pending = remainder[: _MARKER_BYTES + 1]

    def finish(self, at_ms: int) -> None:
        if self._pending:
            self._observe(self._pending, at_ms)


def _wait_for_test(
    proc: subprocess.Popen[bytes],
    output: _TestOutput,
    started_at: float,
    started_unix_ms: int,
    *,
    timeout: float,
) -> int:
    deadline = started_at + timeout
    assert proc.stdout is not None
    with selectors.DefaultSelector() as selector:
        selector.register(proc.stdout, selectors.EVENT_READ)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not selector.select(timeout=remaining):
                raise subprocess.TimeoutExpired(proc.args, timeout)
            chunk = os.read(proc.stdout.fileno(), 65536)
            if not chunk:
                break
            output.feed(chunk, started_unix_ms + int((time.monotonic() - started_at) * 1000))
    return proc.wait(timeout=max(0.0, deadline - time.monotonic()))


def _stop_test(proc: subprocess.Popen[bytes]) -> str | None:
    """Stop the shell and its children together and bound the reap wait."""
    try:
        with suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=5)
    except _GIT_ERRORS as exc:
        return f"Unable to stop test command ({type(exc).__name__})"
    return None


def _run_test(
    root: Path,
    env: Mapping[str, str],
    command: str | Sequence[str],
    commit_sha: str,
    *,
    timeout_seconds: float,
) -> AutofixStepResult:
    output = _TestOutput()
    started_at = time.monotonic()
    started_unix_ms = time.time_ns() // 1_000_000
    proc = None
    exit_code = None
    rollback_error = None
    status: AutofixStepStatus = "failed"
    reason: RollbackReason | None
    try:
        proc = subprocess.Popen(
            command,
            shell=isinstance(command, str),
            cwd=root,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        exit_code = _wait_for_test(proc, output, started_at, started_unix_ms, timeout=timeout_seconds)
    except subprocess.TimeoutExpired:
        status = "timeout"
        reason = {"kind": "timeout", "timeout_seconds": timeout_seconds}
    except OSError as exc:
        reason = {"kind": "test_error", "detail": f"Test process error ({type(exc).__name__})"}
    else:
        if exit_code == 0:
            status = "passed"
            reason = None
        else:
            reason = {"kind": "test_failed", "exit_code": exit_code}
    finally:
        elapsed_ms = int((time.monotonic() - started_at) * 1000)
        if proc is not None:
            if exit_code is None:
                rollback_error = _stop_test(proc)
            if proc.stdout is not None:
                proc.stdout.close()

    output.finish(started_unix_ms + elapsed_ms)
    return AutofixStepResult(
        status,
        commit_sha=commit_sha,
        exit_code=exit_code,
        rollback_reason=reason,
        tail_output=output.tail.decode("utf-8", errors="replace") if status != "passed" else "",
        timing=output.timing.summary(elapsed_ms),
        rollback_error=rollback_error,
    )


def _git(root: Path, env: Mapping[str, str], *args: str) -> str:
    return subprocess.run(
        ["git", "--no-optional-locks", *args],
        cwd=root,
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        timeout=_GIT_TIMEOUT_SECONDS,
        check=True,
    ).stdout.rstrip("\n")


def _git_error(exc: OSError | subprocess.SubprocessError) -> RollbackReason:
    detail = f"Git operation failed ({type(exc).__name__})"
    if isinstance(exc, subprocess.CalledProcessError):
        detail = f"{detail}: {(exc.stderr or '').strip()[-_TAIL_BYTES:]}"
    return {"kind": "git_error", "detail": detail}


def _record(recorder: RecordTestResult, commit_sha: str, result: AutofixStepResult, hypothesis: str) -> str | None:
    try:
        receipt = recorder(
            commit_sha=commit_sha,
            passed=result.status == "passed",
            rollback_reason=result.rollback_reason.copy() if result.rollback_reason else None,
            hypothesis=hypothesis,
        )
    except Exception as exc:
        return f"Test result recording raised {type(exc).__name__}"

    if receipt is None or receipt is True or (isinstance(receipt, Mapping) and receipt.get("ok") is True):
        return None
    return "Test result recorder did not confirm the write"


def _rollback(git: Callable[..., str], branch: str, commit_sha: str, result: AutofixStepResult) -> AutofixStepResult:
    try:
        if (
            git("branch", "--show-current") != branch
            or git("rev-parse", "--verify", "HEAD") != commit_sha
            or git("status", "--porcelain=v1", "--untracked-files=no")
        ):
            return replace(result, rollback_error="Rollback requires the tested branch tip and clean tracked files")
        git("revert", "--no-edit", commit_sha)
        return replace(result, rollback_commit_sha=git("rev-parse", "--verify", "HEAD"))
    except _GIT_ERRORS as exc:
        return replace(result, rollback_error=_git_error(exc)["detail"])


def _execute_locked(
    root: Path,
    git_dir: Path,
    git: Callable[..., str],
    env: Mapping[str, str],
    branch: str,
    message: str,
    command: str | Sequence[str],
    hypothesis: str,
    timeout_seconds: float,
    recorder: RecordTestResult | None,
    rollback_on_fail: bool,
) -> AutofixStepResult:
    changed: RollbackReason = {"kind": "worktree_changed", "detail": "The worktree changed during auto-fix"}
    if git("branch", "--show-current") != branch:
        return AutofixStepResult("precondition_refused", rollback_reason=changed)
    if any((git_dir / name).exists() for name in _GIT_OPERATIONS):
        return AutofixStepResult(
            "precondition_refused",
            rollback_reason={"kind": "worktree_busy", "detail": "A Git operation is in progress"},
        )
    if not git("status", "--porcelain=v1", "--untracked-files=all"):
        return AutofixStepResult("precondition_refused", rollback_reason={"kind": "clean_tree"})

    parent_sha = git("rev-parse", "--verify", "HEAD")
    index = git_dir / "index"
    index_lock = git_dir / "index.lock"
    try:
        index_lock.touch(exist_ok=False)
    except FileExistsError:
        return AutofixStepResult(
            "precondition_refused",
            rollback_reason={"kind": "worktree_busy", "detail": "The Git index is locked"},
        )
    try:
        # Git's index lock protects publication of the candidate index after commit.
        with TemporaryDirectory(dir=git_dir, prefix="workbay-autofix-") as scratch:
            candidate_index = Path(scratch) / "index"
            with suppress(FileNotFoundError):
                shutil.copy2(index, candidate_index)
            candidate_env = {**env, "GIT_INDEX_FILE": str(candidate_index)}
            _git(root, candidate_env, "add", "--all")
            candidate_tree = _git(root, candidate_env, "write-tree")
            if candidate_tree == git("rev-parse", "--verify", f"{parent_sha}^{{tree}}"):
                return AutofixStepResult(
                    "precondition_refused",
                    rollback_reason={"kind": "clean_tree", "detail": "The prepared candidate matches HEAD"},
                )
            if git("branch", "--show-current") != branch or git("rev-parse", "--verify", "HEAD") != parent_sha:
                return AutofixStepResult("precondition_refused", rollback_reason=changed)
            _git(root, candidate_env, "commit", "-m", message)
            candidate_index.replace(index)
    finally:
        index_lock.unlink()

    commit_sha = git("rev-parse", "--verify", "HEAD")
    try:
        if (
            git("branch", "--show-current") != branch
            or git("show", "--no-patch", "--format=%P", commit_sha) != parent_sha
            or git("status", "--porcelain=v1", "--untracked-files=all")
        ):
            return AutofixStepResult("precondition_refused", commit_sha=commit_sha, rollback_reason=changed)
    except _GIT_ERRORS as exc:
        return AutofixStepResult("precondition_refused", commit_sha=commit_sha, rollback_reason=_git_error(exc))

    result = _run_test(root, env, command, commit_sha, timeout_seconds=timeout_seconds)
    try:
        if git("branch", "--show-current") != branch or git("rev-parse", "--verify", "HEAD") != commit_sha:
            return replace(result, status="precondition_refused", rollback_reason=changed)
        if git("status", "--porcelain=v1", "--untracked-files=no"):
            result = replace(result, status="worktree_changed", rollback_reason=changed)
    except _GIT_ERRORS as exc:
        return replace(result, status="precondition_refused", rollback_reason=_git_error(exc))

    if recorder is not None:
        ledger_error = _record(recorder, commit_sha, result, hypothesis)
        if ledger_error is not None:
            return replace(result, status="ledger_error", ledger_error=ledger_error)
    if rollback_on_fail and result.status in {"failed", "timeout"} and result.rollback_error is None:
        return _rollback(git, branch, commit_sha, result)
    return result


def execute_autofix_step(
    repo_root: str | Path,
    task_ref: str,
    failing_test_cmd: str | Sequence[str],
    iteration: int,
    max_iterations: int,
    hypothesis: str,
    *,
    timeout_seconds: float = 300,
    record_test_result_fn: RecordTestResult | None = None,
    rollback_on_fail: bool = False,
) -> AutofixStepResult:
    """Run one test against a commit of the worktree's candidate edits.

    Use a dedicated feature worktree. All staged and non-ignored working tree
    changes belong to the candidate. The Git-directory lock serializes callers
    of this function. The caller coordinates other writers to the worktree.
    Strings run as shell commands and sequences run directly. Timing covers the
    test subprocess. A recorder can bind the task and command at its adapter.
    For failed tests with a clean tracked worktree and confirmed recording
    (when requested), rollback makes a revert commit so the tested SHA remains
    reachable. Test changes to tracked files or the index stay available for
    inspection and yield a worktree_changed result.
    """
    if iteration > max_iterations:
        return AutofixStepResult("budget_exhausted", rollback_reason={"kind": "iteration_limit"})
    argv = [failing_test_cmd] if isinstance(failing_test_cmd, str) else failing_test_cmd
    if (
        iteration < 1
        or not math.isfinite(timeout_seconds)
        or timeout_seconds <= 0
        or not task_ref.strip()
        or "\x00" in task_ref
        or not argv
        or not argv[0].strip()
        or any("\x00" in arg for arg in argv)
    ):
        return AutofixStepResult("precondition_refused", rollback_reason={"kind": "invalid_input"})

    # A caller launched by Git may have inherited a different checkout's target.
    env = os.environ.copy()
    for key in (
        "GIT_DIR",
        "GIT_COMMON_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
    ):
        env.pop(key, None)
    try:
        root = Path(repo_root).resolve()

        def git(*args: str) -> str:
            return _git(root, env, *args)

        if Path(git("rev-parse", "--show-toplevel")).resolve() != root:
            return AutofixStepResult(
                "precondition_refused",
                rollback_reason={"kind": "invalid_input", "detail": "repo_root must be the worktree root"},
            )
        branch = git("branch", "--show-current")
        if branch in _PROTECTED_BRANCHES:
            return AutofixStepResult(
                "precondition_refused",
                rollback_reason={"kind": "branch_refused", "detail": "Auto-fix requires a feature branch"},
            )
        git_dir = Path(git("rev-parse", "--absolute-git-dir"))
        with (git_dir / "workbay-autofix-step.lock").open("ab") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return AutofixStepResult("precondition_refused", rollback_reason={"kind": "worktree_busy"})
            return _execute_locked(
                root,
                git_dir,
                git,
                env,
                branch,
                f"wip(auto-fix): iter {iteration} ({task_ref})",
                failing_test_cmd,
                hypothesis,
                timeout_seconds,
                record_test_result_fn,
                rollback_on_fail,
            )
    except _GIT_ERRORS as exc:
        return AutofixStepResult("precondition_refused", rollback_reason=_git_error(exc))
