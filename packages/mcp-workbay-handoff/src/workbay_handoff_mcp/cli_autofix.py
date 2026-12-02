"""Apply a patch and run one auto-fix step in a dedicated feature worktree."""

from __future__ import annotations

import argparse
import fcntl
import os
import shlex
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import asdict
from functools import partial
from pathlib import Path

from workbay_protocol.cli_contract import ExitCode, JsonArgumentParser, run_json_command

from .autofix_step import (
    _GIT_ERRORS,
    _GIT_OPERATIONS,
    _GIT_TIMEOUT_SECONDS,
    _PROTECTED_BRANCHES,
    AutofixStepResult,
    RollbackReason,
    _execute_locked,
    _git,
    _git_error,
)

# The executor's selector can use a signed millisecond poll timeout.
_MAX_TIMEOUT_SECONDS = (2**31 - 1) // 1000
_STEP_SOURCE = "workbay auto-fix step"
_POLICY_ERROR_KINDS = {
    "branch_refused": "guard_refused",
    "worktree_busy": "policy_refused",
    "worktree_changed": "policy_refused",
}


def _positive_seconds(raw: str) -> float:
    value = float(raw)
    if not 0 < value <= _MAX_TIMEOUT_SECONDS:
        msg = f"must be greater than zero and at most {_MAX_TIMEOUT_SECONDS} seconds"
        raise argparse.ArgumentTypeError(msg)
    return value


def build_autofix_parser() -> JsonArgumentParser:
    """Build the parser for ``workbay auto-fix``."""
    parser = JsonArgumentParser(prog="workbay auto-fix", allow_abbrev=False)
    step = parser.add_subparsers(dest="command", required=True).add_parser(
        "step", help="Apply, commit, and test one candidate patch", allow_abbrev=False
    )
    step.add_argument("--repo-root", type=Path, required=True, help="Root of a clean feature worktree")
    patch_source = step.add_mutually_exclusive_group(required=True)
    patch_source.add_argument("--patch-file", type=Path, help="Read a Git patch from a file outside the worktree")
    patch_source.add_argument("--patch-stdin", action="store_true", help="Read a Git patch from stdin")
    step.add_argument(
        "--test-cmd",
        action="append",
        required=True,
        help="One shell-quoted argv string or one flag per literal argv token",
    )
    step.add_argument(
        "--timeout-seconds", type=_positive_seconds, default=300.0, help="Test process timeout (default: 300)"
    )
    step.add_argument("--base-commit", help="Require HEAD to match this commit before applying the patch")
    step.add_argument("--json", action="store_true", help="Emit one JSON result (the default)")
    return parser


def _refused(reason: RollbackReason) -> AutofixStepResult:
    return AutofixStepResult("precondition_refused", rollback_reason=reason)


def _apply_and_test(
    root: Path, patch: bytes, command: Sequence[str], *, base_commit: str | None, timeout_seconds: float
) -> AutofixStepResult:
    # Ignore checkout overrides inherited from callers such as Git hooks.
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
    git = partial(_git, root, env)
    try:
        if Path(git("rev-parse", "--show-toplevel")).resolve() != root:
            return _refused({"kind": "invalid_input", "detail": "repo_root must be the worktree root"})
        git_dir = Path(git("rev-parse", "--absolute-git-dir"))
        # Hold the executor's lock across patch application and testing.
        with (git_dir / "workbay-autofix-step.lock").open("ab") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return _refused({"kind": "worktree_busy", "detail": "Another auto-fix step holds the worktree lock"})

            branch = git("branch", "--show-current")
            if branch in _PROTECTED_BRANCHES:
                return _refused({"kind": "branch_refused", "detail": "Auto-fix requires a feature branch"})
            if any((git_dir / name).exists() for name in (*_GIT_OPERATIONS, "index.lock")):
                return _refused({"kind": "worktree_busy", "detail": "A Git operation is in progress"})
            head = git("rev-parse", "--verify", "HEAD")
            if (
                base_commit is not None
                and git("rev-parse", "--verify", "--end-of-options", f"{base_commit}^{{commit}}") != head
            ):
                return _refused({"kind": "invalid_input", "detail": "HEAD does not match --base-commit"})
            if git("status", "--porcelain=v1", "--untracked-files=all"):
                return _refused({"kind": "worktree_busy", "detail": "Auto-fix requires a clean worktree"})

            # The executor stages in a temporary index and publishes it after commit.
            subprocess.run(  # noqa: S603
                ["git", "--no-optional-locks", "apply", "--whitespace=nowarn", "-"],
                cwd=root,
                env=env,
                input=patch,
                capture_output=True,
                timeout=_GIT_TIMEOUT_SECONDS,
                check=True,
            )
            return _execute_locked(
                root,
                git_dir,
                git,
                env,
                branch,
                "wip(auto-fix): test supplied patch",
                command,
                "The supplied patch passes the test command.",
                timeout_seconds,
                recorder=None,
                rollback_on_fail=True,
            )
    except _GIT_ERRORS as exc:
        if isinstance(exc, subprocess.CalledProcessError) and isinstance(exc.stderr, bytes):
            exc.stderr = exc.stderr.decode("utf-8", errors="replace")
        return _refused(_git_error(exc))


def _step_payload(args: argparse.Namespace) -> dict[str, object]:
    try:
        command = shlex.split(args.test_cmd[0]) if len(args.test_cmd) == 1 else args.test_cmd
        if not command or not command[0].strip() or any("\x00" in token for token in command):
            msg = "--test-cmd must specify a nonempty argv"
            raise ValueError(msg)
        if args.base_commit is not None and (not args.base_commit.strip() or "\x00" in args.base_commit):
            msg = "--base-commit must name a Git commit"
            raise ValueError(msg)
        root = args.repo_root.resolve()
        patch = (
            args.patch_file.read_bytes()
            if args.patch_file is not None
            else getattr(sys.stdin, "buffer", sys.stdin).read()
        )
        if isinstance(patch, str):
            patch = patch.encode("utf-8")
        if not patch:
            msg = "Expected a nonempty Git patch"
            raise ValueError(msg)
    except (OSError, ValueError) as exc:
        return {"ok": False, "source": _STEP_SOURCE, "error": {"kind": "usage", "message": str(exc)}}

    result = _apply_and_test(root, patch, command, base_commit=args.base_commit, timeout_seconds=args.timeout_seconds)
    passed = result.status == "passed"
    data = asdict(result)
    data["passed"] = passed
    payload: dict[str, object] = {"ok": passed, "tool": "auto_fix_step", "data": data}
    if not passed:
        reason = result.rollback_reason
        kind = _POLICY_ERROR_KINDS.get(reason["kind"], "refused") if reason is not None else "refused"
        payload["error"] = {"kind": kind}
    return payload


def run_autofix_cli(argv: Sequence[str] | None = None) -> int:
    """Run the auto-fix CLI and return its process exit code."""
    try:
        args = build_autofix_parser().parse_args(argv)
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else int(ExitCode.USAGE)

    return run_json_command(partial(_step_payload, args), source=_STEP_SOURCE)


if __name__ == "__main__":  # pragma: no cover - callable entry point also serves the front door
    raise SystemExit(run_autofix_cli())
