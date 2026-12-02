"""Run the validation tiers pinned by an independently supplied oracle freeze."""

from __future__ import annotations

import math
import os
import shlex
import subprocess
import time
from contextlib import suppress
from pathlib import Path
from typing import Literal

from pydantic import TypeAdapter
from workbay_protocol.validation_contract import (
    CommitSha,
    OracleFreezeManifest,
    TierIssue,
    ValidationReceipt,
    ValidationTier,
    ValidationTierResult,
    WorktreeIssue,
    verify_oracle_integrity,
)

from .adapters._proc import terminate_process_group

_COMMIT_SHA = TypeAdapter(CommitSha)
_GIT_WORKTREE = ("git", "--no-optional-locks", "--git-dir=.git", "--work-tree=.")


def _remaining_seconds(deadline_monotonic: float | None) -> float:
    return math.inf if deadline_monotonic is None else deadline_monotonic - time.monotonic()


def _git_output(repo_root: Path, *args: str, env: dict[str, str], deadline_monotonic: float | None = None) -> bytes:
    argv = [*_GIT_WORKTREE, "--no-replace-objects", *args]
    timeout = min(10, _remaining_seconds(deadline_monotonic))
    if timeout <= 0:
        raise subprocess.TimeoutExpired(argv, timeout)
    return subprocess.run(argv, cwd=repo_root, env=env, capture_output=True, check=True, timeout=timeout).stdout


def run_bounded(
    argv: list[str], *, cwd: str, env: dict[str, str], timeout: float
) -> subprocess.CompletedProcess[str]:
    """Execute a tier and bound cleanup by its remaining time budget."""
    deadline = time.monotonic() + timeout
    proc = subprocess.Popen(
        argv, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True
    )
    try:
        stdout, stderr = proc.communicate(timeout=max(0.0, _remaining_seconds(deadline)))
    except subprocess.TimeoutExpired:
        terminate_process_group(proc)
        # A detached descendant can retain these pipes after the group is killed.
        assert proc.stdout is not None and proc.stderr is not None
        proc.stdout.close()
        proc.stderr.close()
        cleanup_timeout = min(0.05, max(0.0, _remaining_seconds(deadline)))
        with suppress(subprocess.TimeoutExpired):
            proc.wait(timeout=cleanup_timeout)
        raise
    return subprocess.CompletedProcess(argv, proc.returncode, stdout, stderr)


def _run_tier(
    tier: ValidationTier, cwd: Path, env: dict[str, str], deadline_monotonic: float | None
) -> ValidationTierResult:
    try:
        argv = shlex.split(tier.cmd)
    except ValueError:
        return ValidationTierResult(name=tier.name, issue="invalid_command")
    if not argv or not argv[0]:
        return ValidationTierResult(name=tier.name, issue="invalid_command")
    timeout = min(tier.budget_seconds, _remaining_seconds(deadline_monotonic))
    if timeout <= 0:
        return ValidationTierResult(name=tier.name, issue="timeout")
    try:
        completed = run_bounded(argv, cwd=os.fspath(cwd), env=env, timeout=timeout)
    except subprocess.TimeoutExpired:
        return ValidationTierResult(name=tier.name, issue="timeout")
    except (OSError, ValueError, OverflowError):
        return ValidationTierResult(name=tier.name, issue="launch_failed")
    return ValidationTierResult(name=tier.name, exit_code=completed.returncode)


def _has_git_metadata(repo_root: Path) -> bool:
    try:
        (repo_root / ".git").lstat()
    except FileNotFoundError:
        return False
    except OSError:
        # Let Git verify the checkout if the metadata cannot be inspected here.
        pass
    return True


def _check_worktree(
    repo_root: Path, commit_sha: str, git_env: dict[str, str] | None, deadline_monotonic: float | None
) -> WorktreeIssue | None:
    if git_env is None:
        return None
    try:
        head = _git_output(
            repo_root, "rev-parse", "--verify", "HEAD", env=git_env, deadline_monotonic=deadline_monotonic
        )
        if head.strip() != commit_sha.encode("ascii"):
            return "commit_mismatch"
        status = _git_output(
            repo_root,
            "status",
            "--porcelain",
            "--untracked-files=no",
            "--ignore-submodules=untracked",
            env=git_env,
            deadline_monotonic=deadline_monotonic,
        )
    except (OSError, subprocess.SubprocessError):
        return "worktree_check_failed"
    return "worktree_changed" if status else None


def _oracle_issue(repo_root: Path, freeze: OracleFreezeManifest) -> Literal["oracle_missing", "oracle_tampered"] | None:
    status = verify_oracle_integrity(repo_root, freeze).status
    if status == "ok":
        return None
    return "oracle_missing" if status == "missing" else "oracle_tampered"


def run_validation_tiers(
    repo_root: Path,
    freeze: OracleFreezeManifest,
    *,
    commit_sha: str,
    deadline_monotonic: float | None = None,
) -> ValidationReceipt:
    """Run the selected tiers serially in the supplied candidate checkout.

    Commands use POSIX argv quoting. A command reports 0 for success, 1 for
    an executed check that failed, and other exits for a blocked verifier.
    Git checkouts must match the caller's candidate commit and have a clean
    tracked tree and index before the first tier and after every tier. The
    optional absolute deadline bounds Git checks and tier execution.
    """
    commit_sha = _COMMIT_SHA.validate_python(commit_sha, strict=True)
    # Bind both checks and tiers to this checkout and its real index.
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    git_env = None
    worktree_issue: WorktreeIssue | None = "worktree_check_failed"
    if repo_root.is_dir():
        git_env = env if _has_git_metadata(repo_root) else None
        worktree_issue = _check_worktree(repo_root, commit_sha, git_env, deadline_monotonic)
    if not freeze.tiers:
        if _remaining_seconds(deadline_monotonic) <= 0:
            worktree_issue = "worktree_check_failed"
        return ValidationReceipt.from_results(
            commit_sha=commit_sha, freeze=freeze, tier_results=(), worktree_issue=worktree_issue
        )

    results: list[ValidationTierResult] = []
    issue: TierIssue | None = (
        "timeout" if _remaining_seconds(deadline_monotonic) <= 0 else worktree_issue or _oracle_issue(repo_root, freeze)
    )
    for tier in freeze.tiers:
        if issue is not None:
            break
        if _remaining_seconds(deadline_monotonic) <= 0:
            issue = "timeout"
            break
        result = _run_tier(tier, repo_root, env, deadline_monotonic)
        if _remaining_seconds(deadline_monotonic) <= 0:
            issue = "timeout"
            break
        # Each result needs a fresh check, including after a failed command or timeout.
        issue = _check_worktree(repo_root, commit_sha, git_env, deadline_monotonic) or _oracle_issue(repo_root, freeze)
        if _remaining_seconds(deadline_monotonic) <= 0:
            issue = "timeout"
        if issue is None:
            results.append(result)
    if issue is not None:
        for tier in freeze.tiers[len(results) :]:
            results.append(ValidationTierResult(name=tier.name, issue=issue))
    return ValidationReceipt.from_results(commit_sha=commit_sha, freeze=freeze, tier_results=tuple(results))
