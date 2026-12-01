"""Run the validation tiers pinned by an independently supplied oracle freeze."""

from __future__ import annotations

import os
import shlex
import subprocess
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

from .adapters._proc import run_bounded

_COMMIT_SHA = TypeAdapter(CommitSha)
_GIT_WORKTREE = ("git", "--no-optional-locks", "--git-dir=.git", "--work-tree=.")


def _run_tier(tier: ValidationTier, cwd: Path, env: dict[str, str]) -> ValidationTierResult:
    try:
        argv = shlex.split(tier.cmd)
    except ValueError:
        return ValidationTierResult(name=tier.name, issue="invalid_command")
    if not argv or not argv[0]:
        return ValidationTierResult(name=tier.name, issue="invalid_command")
    try:
        completed = run_bounded(argv, cwd=os.fspath(cwd), env=env, timeout=tier.budget_seconds)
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


def _check_worktree(repo_root: Path, commit_sha: str, git_env: dict[str, str] | None) -> WorktreeIssue | None:
    if git_env is None:
        return None
    try:
        head = subprocess.run(
            [*_GIT_WORKTREE, "rev-parse", "--verify", "HEAD"],
            cwd=repo_root,
            env=git_env,
            capture_output=True,
            check=True,
            timeout=10,
        )
        if head.stdout.strip() != commit_sha.encode("ascii"):
            return "commit_mismatch"
        status = subprocess.run(
            [*_GIT_WORKTREE, "status", "--porcelain", "--untracked-files=no", "--ignore-submodules=untracked"],
            cwd=repo_root,
            env=git_env,
            capture_output=True,
            check=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return "worktree_check_failed"
    return "worktree_changed" if status.stdout else None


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
) -> ValidationReceipt:
    """Run the selected tiers serially in the supplied candidate checkout.

    Commands use POSIX argv quoting. A command reports 0 for success, 1 for
    an executed check that failed, and other exits for a blocked verifier.
    Git checkouts must match the caller's candidate commit and have a clean
    tracked tree and index before the first tier and after every tier.
    """
    commit_sha = _COMMIT_SHA.validate_python(commit_sha, strict=True)
    # Bind both checks and tiers to this checkout and its real index.
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    git_env = None
    worktree_issue: WorktreeIssue | None = "worktree_check_failed"
    if repo_root.is_dir():
        git_env = env if _has_git_metadata(repo_root) else None
        worktree_issue = _check_worktree(repo_root, commit_sha, git_env)
    if not freeze.tiers:
        return ValidationReceipt.from_results(
            commit_sha=commit_sha, freeze=freeze, tier_results=(), worktree_issue=worktree_issue
        )

    results: list[ValidationTierResult] = []
    issue: TierIssue | None = worktree_issue or _oracle_issue(repo_root, freeze)
    for tier in freeze.tiers:
        if issue is not None:
            break
        result = _run_tier(tier, repo_root, env)
        # Each result needs a fresh check, including after a failed command or timeout.
        issue = _check_worktree(repo_root, commit_sha, git_env) or _oracle_issue(repo_root, freeze)
        if issue is None:
            results.append(result)
    if issue is not None:
        for tier in freeze.tiers[len(results) :]:
            results.append(ValidationTierResult(name=tier.name, issue=issue))
    return ValidationReceipt.from_results(commit_sha=commit_sha, freeze=freeze, tier_results=tuple(results))
