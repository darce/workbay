"""``wb <verb>`` dispatcher — idempotent lifecycle one-shots ([RES-01]).

Collapses married multi-step segments into a single human/LLM Bash call
with JSON receipts and named-cause non-zero exits ([OBS-08]).

Delegates to the existing ``workbay_lifecycle`` runner; does not reimplement
handler bodies. ``wb ship`` encodes the merge-before-finish ordering trap
(branch-lifecycle skill step 9 before step 11).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

try:
    import fcntl
except ImportError:  # Non-POSIX platforms
    fcntl = None

# ---------------------------------------------------------------------------
# Paths / constants
# ---------------------------------------------------------------------------

_PKG_DIR = Path(__file__).resolve().parent
# .../scripts/workbay/wb → parents: wb, workbay, scripts
_PAYLOAD_SCRIPTS = _PKG_DIR.parent.parent
_DEFAULT_LIFECYCLE = _PAYLOAD_SCRIPTS / "workbay_lifecycle"

# Idempotency stamp root (per-repo). [RES-01] re-run of a completed verb → noop.
_STAMP_REL = Path(".task-state") / "wb-receipts"

VERBS: tuple[str, ...] = (
    "start",
    "status",
    "slice",
    "close",
    "gate",
    "ship",
    "stop",
    "accept",
    "doctor",
)

# Named-cause → suggested next verb (runbook "when things refuse" column).
CAUSE_NEXT_VERB: dict[str, str] = {
    "unknown_verb": "doctor",
    "missing_arg": "status",
    "not_in_git_repo": "doctor",
    "merge_failed": "gate",
    "finish_failed": "ship",
    "cleanup_pending": "ship",
    "close_check_failed": "gate",
    "candidate_moved_after_gate": "ship",
    "candidate_moved_after_integration": "ship",
    "candidate_not_checked_out": "status",
    "integration_moved_after_gate": "ship",
    "step_failed": "status",
    "lifecycle_failed": "doctor",
    "task_required": "start",
    "slice_n_required": "slice",
    "doc_required": "accept",
    "test_cmd_required": "slice",
}

# Exit codes: 0 ok/noop; 2 named-cause refusal; 130 interrupt (lifecycle parity).
_EXIT_OK = 0
_EXIT_REFUSE = 2


# ---------------------------------------------------------------------------
# Receipt helpers
# ---------------------------------------------------------------------------


def _emit(receipt: dict[str, Any]) -> None:
    json.dump(receipt, sys.stdout, sort_keys=False)
    sys.stdout.write("\n")


def _receipt(
    *,
    verb: str,
    ok: bool,
    status: str,
    cause: str | None = None,
    steps: list[dict[str, Any]] | None = None,
    next_verb: str | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "ok": ok,
        "command": "wb",
        "verb": verb,
        "status": status,
        "cause": cause,
        "steps": list(steps or []),
        "next_verb": next_verb if next_verb is not None else (CAUSE_NEXT_VERB.get(cause) if cause else None),
    }
    if extra:
        body.update(extra)
    return body


def _fail(
    verb: str,
    cause: str,
    *,
    code: int = _EXIT_REFUSE,
    steps: list[dict[str, Any]] | None = None,
    extra: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], int]:
    return (
        _receipt(
            verb=verb,
            ok=False,
            status="error",
            cause=cause,
            steps=steps,
            extra=extra,
        ),
        code,
    )


def _ok(
    verb: str,
    *,
    status: str = "ok",
    steps: list[dict[str, Any]] | None = None,
    extra: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], int]:
    return (
        _receipt(verb=verb, ok=True, status=status, steps=steps, extra=extra),
        _EXIT_OK,
    )


# ---------------------------------------------------------------------------
# Idempotency stamps ([RES-01])
# ---------------------------------------------------------------------------


def _stamp_path(repo: Path, verb: str, key: str) -> Path:
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in key) or "default"
    return repo / _STAMP_REL / f"{verb}__{safe}.json"


def _read_stamp(repo: Path, verb: str, key: str) -> dict[str, Any] | None:
    path = _stamp_path(repo, verb, key)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def _write_stamp(repo: Path, verb: str, key: str, payload: Mapping[str, Any]) -> None:
    path = _stamp_path(repo, verb, key)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(dict(payload), sort_keys=True) + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# Lifecycle + git step runners (injectable for tests)
# ---------------------------------------------------------------------------


def lifecycle_runner() -> Path:
    override = os.environ.get("WORKBAY_LIFECYCLE_RUNNER", "").strip()
    if override:
        return Path(override)
    return _DEFAULT_LIFECYCLE


def _run_lifecycle(
    subcommand: str,
    args: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Invoke one lifecycle subcommand; returns the completed process."""
    runner = lifecycle_runner()
    # Directory package (workbay_lifecycle) or a shim script/binary.
    cmd = [sys.executable, str(runner), subcommand, *args]
    child_env = os.environ.copy()
    if env:
        child_env.update(env)
    # Optional test hook: append step name to a log file (ordering probes).
    step_log = child_env.get("WB_STEP_LOG", "").strip()
    if step_log:
        try:
            with open(step_log, "a", encoding="utf-8") as fh:
                fh.write(f"lifecycle:{subcommand}\n")
        except OSError:
            pass
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        capture_output=True,
        text=True,
        check=False,
        env=child_env,
    )


def _parse_lifecycle_stdout(stdout: str) -> dict[str, Any] | None:
    text = (stdout or "").strip()
    if not text:
        return None
    # Lifecycle emits one JSON receipt line (possibly with leading noise).
    for line in reversed(text.splitlines()):
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            data = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict):
            return data
    return None


def _redact_paths(text: str, repo: Path | None = None) -> str:
    """Redact absolute-path prefixes in receipt text ([OBS-08] hygiene).

    Maps the repo root to ``<repo>`` and ``$HOME`` to ``~`` so receipts do
    not leak operator filesystem layout into logs/transcripts.
    """
    if not text:
        return text
    if repo is not None:
        for candidate in {str(repo), str(repo.resolve())}:
            if candidate and candidate != "/":
                text = text.replace(candidate, "<repo>")
    home = str(Path.home())
    if home and home != "/":
        text = text.replace(home, "~")
    return text


def _step_from_proc(
    name: str,
    proc: subprocess.CompletedProcess[str],
    repo: Path | None = None,
) -> dict[str, Any]:
    receipt = _parse_lifecycle_stdout(proc.stdout)
    return {
        "name": name,
        "ok": proc.returncode == 0 and (receipt is None or receipt.get("ok", True) is not False),
        "exit_code": proc.returncode,
        "receipt": receipt,
        "stderr_tail": _redact_paths((proc.stderr or "")[-400:], repo),
    }


def _repo_root(cwd: Path | None = None) -> Path | None:
    start = cwd or Path.cwd()
    proc = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"],
        cwd=str(start),
        capture_output=True,
        text=True,
        check=False,
        timeout=_git_timeout(),
    )
    if proc.returncode != 0:
        return None
    return Path(proc.stdout.strip())


def _ship_timeout(name: str, default: float) -> float:
    try:
        value = float(os.environ.get(name, ""))
    except ValueError:
        return default
    return value if math.isfinite(value) and value > 0 else default


def _git_timeout() -> float:
    return _ship_timeout("WB_SHIP_GIT_TIMEOUT_S", 60.0)


def _primary_root(repo: Path) -> Path | None:
    """Resolve the primary (non-linked) worktree root for ``repo``.

    ``git rev-parse --git-common-dir`` points at ``<primary>/.git`` from any
    linked worktree; from the primary itself it is the local ``.git``. Returns
    ``None`` when git errors (callers fall back to ``repo``).
    """
    proc = subprocess.run(
        ["git", "rev-parse", "--git-common-dir"],
        cwd=str(repo),
        capture_output=True,
        text=True,
        check=False,
        timeout=_git_timeout(),
    )
    if proc.returncode != 0:
        return None
    common = Path((proc.stdout or "").strip())
    if not common.is_absolute():
        common = (repo / common).resolve()
    if common.name == ".git":
        return common.parent
    return None


def _current_branch(repo: Path) -> str:
    proc = subprocess.run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"],
        cwd=str(repo),
        capture_output=True,
        text=True,
        check=False,
        timeout=_git_timeout(),
    )
    return (proc.stdout or "").strip() if proc.returncode == 0 else ""


def _run_merge_ff(
    repo: Path,
    *,
    branch: str,
    candidate_sha: str,
    expected_integration_sha: str,
    into: str = "main",
    merge_strategy: str = "ff-only",
) -> dict[str, Any]:
    """Merge the reviewed candidate SHA into the gated integration branch.

    When ``WB_MERGE_CMD`` is set it is run via the shell with env
    ``WB_MERGE_BRANCH`` / ``WB_MERGE_CANDIDATE_SHA`` /
    ``WB_MERGE_EXPECTED_INTEGRATION_SHA`` / ``WB_MERGE_INTO`` /
    ``WB_MERGE_STRATEGY`` / ``WB_REPO``.
    The branch remains identity metadata; merge sinks must use the pinned SHA.
    Exit non-zero means merge failed (finish must not run).
    """
    step_log = os.environ.get("WB_STEP_LOG", "").strip()
    if step_log:
        try:
            with open(step_log, "a", encoding="utf-8") as fh:
                fh.write("merge\n")
        except OSError:
            pass

    override = os.environ.get("WB_MERGE_CMD", "").strip()
    if override:
        env = os.environ.copy()
        env["WB_MERGE_BRANCH"] = branch
        env["WB_MERGE_CANDIDATE_SHA"] = candidate_sha
        env["WB_MERGE_EXPECTED_INTEGRATION_SHA"] = expected_integration_sha
        env["WB_MERGE_INTO"] = into
        env["WB_MERGE_STRATEGY"] = merge_strategy
        env["WB_REPO"] = str(repo)
        proc = subprocess.run(
            override,
            cwd=str(repo),
            shell=True,
            capture_output=True,
            text=True,
            check=False,
            env=env,
        )
        return {
            "name": "merge",
            "ok": proc.returncode == 0,
            "exit_code": proc.returncode,
            "receipt": {
                "ok": proc.returncode == 0,
                "branch": branch,
                "candidate_sha": candidate_sha,
                "expected_integration_sha": expected_integration_sha,
                "into": into,
                "mode": "override",
            },
            "stderr_tail": _redact_paths((proc.stderr or "")[-400:], repo),
        }

    # Real path: resolve the PRIMARY checkout explicitly and operate on it
    # with ``git -C <primary-root>`` (S11-A-01). ``wb ship`` is routinely run
    # from a feature worktree; a bare ``git switch <into>`` there would either
    # fail (branch checked out elsewhere) or, worse, flip the feature worktree
    # itself. When the primary root cannot be resolved, refuse with a named
    # cause rather than guessing.
    primary: Path | None = None
    receipt: dict[str, Any] = {
        "branch": branch,
        "candidate_sha": candidate_sha,
        "expected_integration_sha": expected_integration_sha,
        "into": into,
    }

    def failure(error: str, code: int = 2) -> dict[str, Any]:
        error = _redact_paths(_redact_paths(error, primary), repo)[:400]
        return {
            "name": "merge",
            "ok": False,
            "exit_code": code,
            "receipt": {**receipt, "ok": False, "error": error},
            "stderr_tail": error,
        }

    detached_at_merge = False
    merge_sha = ""
    with ExitStack() as stack:
        try:
            primary = _primary_root(repo)
            if primary is None:
                return failure("primary_worktree_unresolved: git rev-parse --git-common-dir failed")

            def git(*args: str) -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    ["git", "-C", str(primary), *args],
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=_git_timeout(),
                )

            common = git("rev-parse", "--git-common-dir")
            if common.returncode or not common.stdout.strip():
                return failure("git_common_dir_unresolved")

            if fcntl is None:
                return failure("merge_lock_failed")
            lock_path = primary / common.stdout.strip() / "workbay-landing.lock"
            deadline = time.monotonic() + _ship_timeout("WB_SHIP_MERGE_LOCK_TIMEOUT_S", 30.0)
            try:
                lock = stack.enter_context(lock_path.open("a", encoding="utf-8"))
                while (remaining := deadline - time.monotonic()) > 0:
                    try:
                        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        time.sleep(min(0.05, remaining))
                else:
                    return failure("merge_lock_timeout: landing lock unavailable")
                stack.callback(fcntl.flock, lock.fileno(), fcntl.LOCK_UN)
                holder = {
                    "lane": branch or "unknown",
                    "operation": "wb_ship_merge",
                    "pid": os.getpid(),
                    "started_at": datetime.now(UTC).isoformat(),
                    "thread_id": threading.get_ident(),
                }
                lock.seek(0)
                lock.truncate()
                lock.write(json.dumps(holder, sort_keys=True, separators=(",", ":")))
                lock.flush()
                os.fsync(lock.fileno())
            except OSError:
                return failure("merge_lock_failed")

            target = f"refs/heads/{into}"
            current_integration_sha = _git_ref_sha(primary, target)
            if current_integration_sha != expected_integration_sha.lower():
                receipt["integration_sha"] = current_integration_sha
                return failure(
                    "integration_moved_before_merge: expected "
                    f"{expected_integration_sha}, found {current_integration_sha or 'unavailable'}"
                )

            # Decide once against the gated pair. Never retry a raced FF as a merge commit.
            mode = merge_strategy
            if mode == "auto":
                mode = "ff-only" if _is_ancestor(primary, expected_integration_sha, candidate_sha) else "no-ff"
            if mode == "no-ff":
                pending = git("rev-parse", "-q", "--verify", "MERGE_HEAD")
                if pending.returncode == 0:
                    return failure("unowned_merge_in_progress: primary checkout already has MERGE_HEAD")
                if pending.returncode != 1:
                    return failure("merge_head_check_failed")
                status = git("status", "--porcelain", "--untracked-files=no")
                if status.returncode or status.stdout:
                    return failure("primary_worktree_dirty")

                tree = git("merge-tree", "--write-tree", expected_integration_sha, candidate_sha)
                if tree.returncode:
                    cause = "merge_tree_conflict" if tree.returncode == 1 else "merge_tree_failed"
                    return failure(f"{cause}: {tree.stderr or tree.stdout}", tree.returncode)
                tree_oid = tree.stdout.partition("\n")[0]
                if not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", tree_oid):
                    return failure("merge_tree_failed: invalid tree OID")

                commit = git(
                    "commit-tree",
                    tree_oid,
                    "-p",
                    expected_integration_sha,
                    "-p",
                    candidate_sha,
                    "-m",
                    f"Merge branch '{branch}' into {into}",
                )
                if commit.returncode:
                    return failure(f"commit_tree_failed: {commit.stderr or commit.stdout}", commit.returncode)
                merge_sha = commit.stdout.strip()
                if not re.fullmatch(r"[0-9a-fA-F]{40}|[0-9a-fA-F]{64}", merge_sha):
                    return failure("commit_tree_failed: invalid commit OID")

            elif mode != "ff-only":
                return failure("invalid_merge_strategy")

            proc = git("switch", into)
            if proc.returncode:
                return failure(f"git switch {into}: {proc.stderr or proc.stdout}", proc.returncode)

            if mode == "ff-only":
                proc = git("merge", "--ff-only", candidate_sha)
                if proc.returncode:
                    return failure(f"git merge --ff-only: {proc.stderr or proc.stdout}", proc.returncode)
                receipt["integration_sha"] = _git_ref_sha(primary, target)
            else:
                if _git_ref_sha(primary, target) != expected_integration_sha.lower():
                    return failure("integration_moved_before_merge: target changed during switch")

                # Prepare the worktree while the integration ref still names the gated commit.
                # A timed-out checkout may already have detached HEAD.
                detached_at_merge = True
                sync = git("checkout", "--no-overwrite-ignore", "--detach", merge_sha)
                if sync.returncode:
                    return failure(f"worktree_sync_failed: {sync.stderr or sync.stdout}", sync.returncode)
                advance = git("update-ref", target, merge_sha, expected_integration_sha)
                if advance.returncode:
                    restore = git("checkout", "--no-overwrite-ignore", into)
                    if restore.returncode:
                        return failure(
                            f"integration_moved_before_merge_restore_failed: {advance.stderr or advance.stdout}"
                            f"; restore: {restore.stderr or restore.stdout}",
                            advance.returncode,
                        )
                    return failure(
                        f"integration_moved_before_merge: {advance.stderr or advance.stdout}", advance.returncode
                    )
                attach = git("symbolic-ref", "HEAD", target)
                if attach.returncode:
                    revert = git("update-ref", target, expected_integration_sha, merge_sha)
                    if revert.returncode:
                        return failure(
                            "head_attach_failed_rollback_failed: "
                            f"attach={attach.returncode}; revert={revert.returncode}; "
                            f"{attach.stderr or attach.stdout}; {revert.stderr or revert.stdout}",
                            attach.returncode,
                        )
                    restore = git("checkout", "--no-overwrite-ignore", into)
                    if restore.returncode:
                        return failure(
                            "head_attach_failed_rollback_failed: "
                            f"attach={attach.returncode}; revert=0; restore={restore.returncode}; "
                            f"{attach.stderr or attach.stdout}; {restore.stderr or restore.stdout}",
                            attach.returncode,
                        )
                    return failure(f"head_attach_failed: {attach.stderr or attach.stdout}", attach.returncode)
                detached_at_merge = False
                receipt["parent1_sha"] = _git_ref_sha(primary, f"{target}^1")
                if receipt["parent1_sha"] != expected_integration_sha.lower():
                    return failure("integration_parent_mismatch")
                receipt["integration_sha"] = merge_sha
        except subprocess.TimeoutExpired:
            if primary is not None and detached_at_merge:
                try:
                    current_target = _git_ref_sha(primary, target)
                    if merge_sha and current_target == merge_sha.lower():
                        revert = git("update-ref", target, expected_integration_sha, merge_sha)
                        if revert.returncode:
                            return failure(
                                f"git_timeout_rollback_failed: revert={revert.returncode}: {revert.stderr or revert.stdout}",
                                124,
                            )
                    elif current_target != expected_integration_sha.lower():
                        return failure(f"git_timeout_rollback_failed: unexpected target {current_target}", 124)
                    head_ref = git("symbolic-ref", "-q", "HEAD")
                    if head_ref.returncode == 0 and (head_ref.stdout or "").strip() == target:
                        # Attachment may have completed before the timeout, leaving the merge index in place.
                        restore = git("checkout", "--no-overwrite-ignore", "-f", into)
                    else:
                        restore = git("checkout", "--no-overwrite-ignore", into)
                    if restore.returncode:
                        return failure(
                            f"git_timeout_rollback_failed: restore={restore.returncode}: {restore.stderr or restore.stdout}",
                            124,
                        )
                    post_head = git("symbolic-ref", "-q", "HEAD")
                    if post_head.returncode != 0 or (post_head.stdout or "").strip() != target:
                        return failure("git_timeout_rollback_failed: HEAD not attached to target", 124)
                    if _git_ref_sha(primary, "HEAD") != expected_integration_sha.lower():
                        return failure("git_timeout_rollback_failed: unexpected HEAD commit", 124)
                    post_status = git("status", "--porcelain", "--untracked-files=no")
                    if post_status.returncode != 0 or post_status.stdout != "":
                        return failure("git_timeout_rollback_failed: tracked worktree not verified clean", 124)
                except (OSError, subprocess.SubprocessError) as exc:
                    return failure(f"git_timeout_rollback_failed: {type(exc).__name__}: {exc}", 124)
            return failure("git_timeout: merge operation exceeded deadline", 124)

    receipt.update(ok=True, mode=mode, primary_root_resolved=True)
    return {
        "name": "merge",
        "ok": True,
        "exit_code": 0,
        "receipt": receipt,
        "stderr_tail": "",
    }


def _run_doc_restore(repo: Path) -> dict[str, Any]:
    """Best-effort post-ship doc restore hook (noop when nothing to restore).

    Injectable via ``WB_DOC_RESTORE_CMD``. Default is a no-op success so ship
    composition stays ordered without inventing destructive checkout logic.
    """
    step_log = os.environ.get("WB_STEP_LOG", "").strip()
    if step_log:
        try:
            with open(step_log, "a", encoding="utf-8") as fh:
                fh.write("doc_restore\n")
        except OSError:
            pass

    override = os.environ.get("WB_DOC_RESTORE_CMD", "").strip()
    if override:
        proc = subprocess.run(
            override,
            cwd=str(repo),
            shell=True,
            capture_output=True,
            text=True,
            check=False,
        )
        return {
            "name": "doc_restore",
            "ok": proc.returncode == 0,
            "exit_code": proc.returncode,
            "receipt": {"ok": proc.returncode == 0, "mode": "override"},
            "stderr_tail": _redact_paths((proc.stderr or "")[-400:], repo),
        }
    return {
        "name": "doc_restore",
        "ok": True,
        "exit_code": 0,
        "receipt": {"ok": True, "status": "noop", "mode": "default"},
        "stderr_tail": "",
    }


# ---------------------------------------------------------------------------
# Verb handlers
# ---------------------------------------------------------------------------


def _verb_start(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    parser = argparse.ArgumentParser(prog="wb start", add_help=True)
    parser.add_argument("task", nargs="?", default="")
    parser.add_argument("--task", dest="task_flag", default="")
    parser.add_argument("--objective", default=os.environ.get("OBJECTIVE", ""))
    parser.add_argument("--plan", default=os.environ.get("PLAN", ""))
    parser.add_argument("--mode", default=os.environ.get("MODE", ""))
    parser.add_argument("--slug", default=os.environ.get("SLUG", ""))
    args, rest = parser.parse_known_args(argv)
    task = (args.task_flag or args.task or os.environ.get("TASK", "")).strip()
    if not task:
        return _fail("start", "task_required")

    stamp_key = task.upper()
    prior = _read_stamp(repo, "start", stamp_key)
    if prior and prior.get("status") == "ok":
        return _ok(
            "start",
            status="noop",
            steps=[{"name": "task-start", "ok": True, "status": "noop"}],
            extra={"task_ref": stamp_key, "prior": prior},
        )

    lc_args = ["--task", task, "--json"]
    if args.objective:
        lc_args.extend(["--objective", args.objective])
    if args.plan:
        lc_args.extend(["--plan", args.plan])
    if args.mode:
        lc_args.extend(["--mode", args.mode])
    if args.slug:
        lc_args.extend(["--slug", args.slug])
    lc_args.extend(rest)

    proc = _run_lifecycle("task-start", lc_args, cwd=repo)
    step = _step_from_proc("task-start", proc, repo)
    if not step["ok"]:
        return _fail("start", "lifecycle_failed", steps=[step], extra={"task_ref": task})
    _write_stamp(
        repo,
        "start",
        stamp_key,
        {"status": "ok", "task_ref": stamp_key, "verb": "start"},
    )
    return _ok("start", steps=[step], extra={"task_ref": task})


def _verb_status(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    # Bounded read: context + status (both lifecycle handlers).
    steps: list[dict[str, Any]] = []
    for name in ("context", "status"):
        proc = _run_lifecycle(name, ["--json", *argv], cwd=repo)
        steps.append(_step_from_proc(name, proc, repo))
    # status is best-effort orientation; ok if either step succeeded.
    ok = any(s["ok"] for s in steps)
    if not ok:
        return _fail("status", "lifecycle_failed", steps=steps)
    return _ok("status", steps=steps)


def _verb_slice(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    parser = argparse.ArgumentParser(prog="wb slice", add_help=True)
    parser.add_argument("n", nargs="?", default="")
    parser.add_argument("--task", default=os.environ.get("TASK", ""))
    parser.add_argument(
        "--test-cmd",
        default=os.environ.get("TEST_CMD", ""),
        dest="test_cmd",
    )
    parser.add_argument("--slug", default=os.environ.get("SLUG", ""))
    args, rest = parser.parse_known_args(argv)
    n = (args.n or "").strip()
    if not n:
        return _fail("slice", "slice_n_required")
    test_cmd = (args.test_cmd or "").strip()
    if not test_cmd:
        return _fail("slice", "test_cmd_required", extra={"slice": n})

    stamp_key = f"{(args.task or 'active').upper()}__{n}"
    prior = _read_stamp(repo, "slice", stamp_key)
    if prior and prior.get("status") == "ok":
        return _ok(
            "slice",
            status="noop",
            steps=[{"name": "slice-start", "ok": True, "status": "noop"}],
            extra={"slice": n, "prior": prior},
        )

    lc_args = ["--test-cmd", test_cmd, "--json"]
    if args.task:
        lc_args.extend(["--task", args.task])
    if args.slug:
        lc_args.extend(["--slug", args.slug])
    else:
        lc_args.extend(["--slug", f"slice-{n}"])
    lc_args.extend(rest)

    proc = _run_lifecycle("slice-start", lc_args, cwd=repo)
    step = _step_from_proc("slice-start", proc, repo)
    # slice-start records RED evidence; a failing TEST_CMD is expected (ok
    # receipt with test_passed=false, possibly exit 1). Success therefore
    # requires a structured receipt that AFFIRMS ok — an absent or non-True
    # ``ok`` key is a failure, never a silent pass (S11-A-02).
    receipt = step.get("receipt")
    if proc.returncode not in (0, 1):
        return _fail("slice", "lifecycle_failed", steps=[step], extra={"slice": n})
    if isinstance(receipt, dict):
        if receipt.get("ok") is not True:
            # ok:false OR missing/unknown ok → failure.
            return _fail("slice", "lifecycle_failed", steps=[step], extra={"slice": n})
    elif proc.returncode != 0:
        # exit 1 without a structured receipt: cannot be verified as RED
        # evidence — treat as failure rather than assuming success.
        return _fail("slice", "lifecycle_failed", steps=[step], extra={"slice": n})
    _write_stamp(
        repo,
        "slice",
        stamp_key,
        {"status": "ok", "slice": n, "verb": "slice"},
    )
    return _ok("slice", steps=[step], extra={"slice": n})


def _verb_close(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    """close_slice mechanics + checklist tick.

    Server-side revision retry (slice-5) lives in handoff; here we compose:
    1. optional handoff close-slice when session/decision flags provided
    2. ``sync-task-plan-checklist --apply`` (checklist tick)
    """
    parser = argparse.ArgumentParser(prog="wb close", add_help=True)
    parser.add_argument("n", nargs="?", default="")
    parser.add_argument("--task", default=os.environ.get("TASK", ""))
    parser.add_argument("--session", default=os.environ.get("WB_CLOSE_SESSION", ""))
    parser.add_argument("--decision", default=os.environ.get("WB_CLOSE_DECISION", ""))
    args, rest = parser.parse_known_args(argv)
    n = (args.n or "").strip()
    if not n:
        return _fail("close", "slice_n_required")

    stamp_key = f"{(args.task or 'active').upper()}__{n}"
    prior = _read_stamp(repo, "close", stamp_key)
    if prior and prior.get("status") == "ok":
        return _ok(
            "close",
            status="noop",
            steps=[{"name": "close", "ok": True, "status": "noop"}],
            extra={"slice": n, "prior": prior},
        )

    steps: list[dict[str, Any]] = []
    # Checklist tick via lifecycle (close_slice itself is MCP; revision retry is server-side).
    lc_args = ["--apply", "--json", "--quiet"]
    if args.task:
        lc_args.extend(["--task", args.task])
    lc_args.extend(rest)
    proc = _run_lifecycle("sync-task-plan-checklist", lc_args, cwd=repo)
    steps.append(_step_from_proc("sync-task-plan-checklist", proc, repo))
    # sync may warn without failing; only hard process failure refuses.
    if proc.returncode not in (0, 1) and not steps[-1]["ok"]:
        return _fail("close", "step_failed", steps=steps, extra={"slice": n})

    _write_stamp(
        repo,
        "close",
        stamp_key,
        {"status": "ok", "slice": n, "verb": "close"},
    )
    return _ok(
        "close",
        steps=steps,
        extra={
            "slice": n,
            "note": "close_slice MCP write remains agent-owned; revision retry is server-side (T8)",
        },
    )


def _verb_gate(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    """Mechanics bracket only — prints steps for the LLM to run review content."""
    del argv, repo  # bracket is pure receipt; no side effects.
    bracket = [
        {
            "name": "review-parallel",
            "role": "llm",
            "command": "make review-run  # or /wb-review-slice for multi-reviewer",
            "note": "review content is model-owned; mechanics only here",
        },
        {
            "name": "auto-fix",
            "role": "llm",
            "command": "bounded auto-fix on open findings / failing tests",
            "note": "model-owned fix loop",
        },
        {
            "name": "close-check",
            "role": "mechanics",
            "command": "make handoff-close-check",
            "lifecycle": "handoff-close-check",
        },
    ]
    # Optionally run the mechanics close-check when WB_GATE_RUN_CLOSE_CHECK=1.
    steps: list[dict[str, Any]] = list(bracket)
    if os.environ.get("WB_GATE_RUN_CLOSE_CHECK", "").strip() in {"1", "true", "yes"}:
        proc = _run_lifecycle("handoff-close-check", ["--json"], cwd=Path.cwd())
        steps.append(_step_from_proc("handoff-close-check", proc, Path.cwd()))
    return _ok(
        "gate",
        steps=steps,
        extra={
            "bracket": ["review-parallel", "auto-fix", "close-check"],
            "model_needed": True,
        },
    )


def _git_ref_sha(repo: Path, ref: str) -> str | None:
    proc = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", f"{ref}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
        timeout=_git_timeout(),
    )
    sha = (proc.stdout or "").strip().lower()
    if proc.returncode != 0 or len(sha) not in {40, 64}:
        return None
    if any(char not in "0123456789abcdef" for char in sha):
        return None
    return sha


def _is_ancestor(repo: Path, ancestor: str, descendant: str) -> bool:
    if not ancestor or not descendant:
        return False
    proc = subprocess.run(
        ["git", "-C", str(repo), "merge-base", "--is-ancestor", ancestor, descendant],
        capture_output=True,
        text=True,
        check=False,
        timeout=_git_timeout(),
    )
    return proc.returncode == 0


def _branch_has_worktree(repo: Path, branch: str) -> bool | None:
    proc = subprocess.run(
        ["git", "-C", str(repo), "worktree", "list", "--porcelain"],
        capture_output=True,
        text=True,
        check=False,
        timeout=_git_timeout(),
    )
    if proc.returncode != 0:
        return None
    return any(line.strip() == f"branch refs/heads/{branch}" for line in (proc.stdout or "").splitlines())


def _task_finish_cleanup_complete(receipt: object, primary: Path, branch: str) -> bool:
    """Require task-finish's typed status or legacy teardown evidence.

    The current producer emits ``ok`` plus worktree/branch outcome fields;
    the lifecycle contract may also emit ``status=pending|complete``. A
    successful process or ``ok:true`` alone is not proof that teardown ended.
    """
    if not isinstance(receipt, Mapping) or receipt.get("ok") is not True:
        return False
    status = receipt.get("status")
    if status not in (None, "ok", "complete"):
        return False
    if receipt.get("worktree_status") not in {
        "removed",
        "removed_force",
        "skipped_missing",
    }:
        return False
    if receipt.get("branch_status") not in {"deleted", "skipped_missing"}:
        return False
    # Validate the reported teardown against Git's current state. This catches
    # stale receipts and legacy ok:true results that skipped live cleanup.
    if _git_ref_sha(primary, f"refs/heads/{branch}") is not None:
        return False
    if _branch_has_worktree(primary, branch) is not False:
        return False
    target_worktree = receipt.get("target_worktree_path")
    if isinstance(target_worktree, str) and target_worktree and Path(target_worktree).exists():
        return False
    return True


def _ship_integration_record_valid(
    record: Mapping[str, Any],
    *,
    primary: Path,
    branch: str,
    into: str,
    task: str,
) -> bool:
    if record.get("status") not in {"integration_complete", "complete"}:
        return False
    if record.get("branch") != branch or record.get("integration_ref") != into:
        return False
    recorded_task = str(record.get("task_ref") or "").upper()
    if task and recorded_task and recorded_task != task.upper():
        return False
    candidate_sha = record.get("candidate_sha")
    integration_sha = record.get("integration_sha")
    if not isinstance(candidate_sha, str) or not isinstance(integration_sha, str):
        return False
    if _git_ref_sha(primary, candidate_sha) != candidate_sha.lower():
        return False
    if _git_ref_sha(primary, integration_sha) != integration_sha.lower():
        return False
    current_integration = _git_ref_sha(primary, f"refs/heads/{into}")
    if current_integration is None:
        return False
    if not _is_ancestor(primary, candidate_sha, integration_sha):
        return False
    if not _is_ancestor(primary, integration_sha, current_integration):
        return False
    current_candidate = _git_ref_sha(primary, f"refs/heads/{branch}")
    return current_candidate is None or current_candidate == candidate_sha.lower()


def _close_check_policy(
    proc: subprocess.CompletedProcess[str],
    step: dict[str, Any],
    candidate_sha: str,
) -> tuple[bool, str | None]:
    receipt = step.get("receipt")
    if not isinstance(receipt, Mapping):
        return False, None
    nested = receipt.get("close_check")
    nested_receipt = nested if isinstance(nested, Mapping) else {}
    gate_head = receipt.get("head") or nested_receipt.get("head")
    if gate_head != candidate_sha:
        return False, None
    if proc.returncode == 0 and receipt.get("ok") is True and receipt.get("ready") is True:
        return True, "ready"

    # The harmonizing main gate blocks unresolved HIGH findings and any
    # non-finding close-check failure. MEDIUM/LOW findings follow their
    # default disposition without adding a serial operator prompt.
    reasons = receipt.get("reasons")
    counts = receipt.get("findings_open")
    if (
        proc.returncode == 1
        and receipt.get("ok") is False
        and receipt.get("ready") is False
        and isinstance(reasons, list)
        and reasons
        and set(reasons) <= {"open_medium_finding", "open_low_finding"}
        and isinstance(counts, Mapping)
        and type(counts.get("high")) is int
        and type(counts.get("medium")) is int
        and type(counts.get("low")) is int
        and counts.get("high") == 0
        and counts.get("medium", 0) + counts.get("low", 0) > 0
    ):
        return True, "medium_low_default_disposition"
    return False, None


def _verb_ship(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    """Gate a pinned candidate, integrate it, then finish task teardown."""
    try:
        return _ship(argv, repo)
    except subprocess.TimeoutExpired:
        return _fail("ship", "git_timeout: ship verification exceeded deadline", code=124, extra={"exit_code": 124})


def _ship(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    parser = argparse.ArgumentParser(prog="wb ship", add_help=True)
    parser.add_argument("--task", default=os.environ.get("TASK", ""))
    parser.add_argument(
        "--branch",
        default=os.environ.get("WB_SHIP_BRANCH", ""),
        help="Feature branch to merge (default: current branch)",
    )
    parser.add_argument(
        "--into",
        default=os.environ.get("WB_SHIP_INTO", "main"),
        help="Integration branch (default: main)",
    )
    parser.add_argument(
        "--merge-strategy",
        metavar="{auto,ff-only,no-ff}",
        default=os.environ.get("WB_SHIP_MERGE_STRATEGY") or "auto",
        help="Default WB_SHIP_MERGE_STRATEGY or auto (fast-forward when possible). "
        "Use ff-only to refuse divergence or no-ff to force a merge commit.",
    )
    parser.add_argument(
        "--no-ff",
        action="store_true",
        help="Force a merge commit, overriding --merge-strategy and WB_SHIP_MERGE_STRATEGY.",
    )
    args, rest = parser.parse_known_args(argv)
    if args.merge_strategy not in {"auto", "ff-only", "no-ff"}:
        return _fail("ship", "invalid_merge_strategy", extra={"finish_invoked": False})
    merge_strategy = "no-ff" if args.no_ff else args.merge_strategy
    requested_branch = (args.branch or "").strip()
    current_branch = (_current_branch(repo) or "").strip()
    task = (args.task or "").strip()
    primary = _primary_root(repo) or repo
    branch = requested_branch or current_branch
    stamp_key = (task or branch).upper() if (task or branch) else None
    prior = _read_stamp(primary, "ship", stamp_key) if stamp_key else None
    if (
        not requested_branch
        and current_branch in {"main", "master"}
        and prior
        and isinstance(prior.get("branch"), str)
        and prior.get("branch")
    ):
        branch = str(prior["branch"])

    if not branch or branch in {"main", "master"}:
        return _fail(
            "ship",
            "branch_required",
            extra={"task_ref": task or None, "branch": branch or None},
        )
    if not stamp_key:
        stamp_key = branch.upper()

    # Old receipts without pinned SHAs or teardown evidence are deliberately
    # not considered a success. A present feature ref can be gated afresh; if
    # task-finish already removed it, fail closed with the unverifiable state.
    resume_cleanup = bool(
        prior
        and _ship_integration_record_valid(
            prior,
            primary=primary,
            branch=branch,
            into=args.into,
            task=task,
        )
    )
    if resume_cleanup and prior:
        prior_cleanup = prior.get("finish_receipt")
        if (
            prior.get("status") == "complete"
            and prior.get("cleanup_complete") is True
            and _task_finish_cleanup_complete(prior_cleanup, primary, branch)
        ):
            return _ok(
                "ship",
                status="noop",
                steps=[{"name": "ship", "ok": True, "status": "noop"}],
                extra={
                    "prior": prior,
                    "task_ref": task or None,
                    "branch": branch,
                    "candidate_sha": prior.get("candidate_sha"),
                    "integration_sha": prior.get("integration_sha"),
                    "cleanup_complete": True,
                },
            )

    steps: list[dict[str, Any]] = []
    if resume_cleanup and prior:
        candidate_sha = str(prior["candidate_sha"]).lower()
        integration_sha = str(prior["integration_sha"]).lower()
        gate_policy = str(prior.get("close_gate_policy") or "previously_gated")
        steps.append(
            {
                "name": "integration",
                "ok": True,
                "status": "already_integrated",
                "candidate_sha": candidate_sha,
                "integration_sha": integration_sha,
            }
        )
    else:
        candidate_sha = _git_ref_sha(primary, f"refs/heads/{branch}") or ""
        if not candidate_sha:
            return _fail(
                "ship",
                "candidate_unavailable",
                extra={"task_ref": task or None, "branch": branch},
            )
        head_sha = _git_ref_sha(repo, "HEAD")
        if current_branch != branch or head_sha != candidate_sha:
            return _fail(
                "ship",
                "candidate_not_checked_out",
                extra={
                    "task_ref": task or None,
                    "branch": branch,
                    "candidate_sha": candidate_sha,
                    "head_sha": head_sha,
                },
            )
        integration_before = _git_ref_sha(primary, f"refs/heads/{args.into}")
        if integration_before is None:
            return _fail(
                "ship",
                "integration_ref_unavailable",
                extra={"task_ref": task or None, "branch": branch, "into": args.into},
            )

        gate_args = ["--json"]
        if task:
            gate_args.extend(["--task-ref", task])
        gate_proc = _run_lifecycle("handoff-close-check", gate_args, cwd=repo)
        gate_step = _step_from_proc("handoff-close-check", gate_proc, repo)
        steps.append(gate_step)

        # Detect a moving branch before inspecting the gate receipt so the
        # retry cause names the race that invalidated the candidate.
        current_candidate = _git_ref_sha(primary, f"refs/heads/{branch}")
        current_head = _git_ref_sha(repo, "HEAD")
        if current_candidate != candidate_sha or current_head != candidate_sha or _current_branch(repo) != branch:
            return _fail(
                "ship",
                "candidate_moved_after_gate",
                steps=steps,
                extra={
                    "task_ref": task or None,
                    "branch": branch,
                    "candidate_sha": candidate_sha,
                    "current_candidate_sha": current_candidate,
                },
            )

        close_receipt = gate_step.get("receipt")
        nested_close = close_receipt.get("close_check") if isinstance(close_receipt, Mapping) else None
        gate_head = (close_receipt.get("head") if isinstance(close_receipt, Mapping) else None) or (
            nested_close.get("head") if isinstance(nested_close, Mapping) else None
        )
        if gate_head != candidate_sha:
            return _fail(
                "ship",
                "close_check_candidate_mismatch",
                steps=steps,
                extra={
                    "task_ref": task or None,
                    "branch": branch,
                    "candidate_sha": candidate_sha,
                    "gate_head": gate_head,
                },
            )
        gate_ok, gate_policy = _close_check_policy(gate_proc, gate_step, candidate_sha)
        if not gate_ok:
            return _fail(
                "ship",
                "close_check_failed",
                steps=steps,
                extra={
                    "task_ref": task or None,
                    "branch": branch,
                    "candidate_sha": candidate_sha,
                    "finish_invoked": False,
                },
            )
        gate_step["ok"] = True
        gate_step["policy"] = gate_policy

        if _git_ref_sha(primary, f"refs/heads/{args.into}") != integration_before:
            return _fail(
                "ship",
                "integration_moved_after_gate",
                steps=steps,
                extra={
                    "task_ref": task or None,
                    "branch": branch,
                    "candidate_sha": candidate_sha,
                    "into": args.into,
                },
            )

        if _is_ancestor(primary, candidate_sha, integration_before):
            integration_sha = integration_before
            merge_step = {
                "name": "merge",
                "ok": True,
                "status": "already_integrated",
                "exit_code": 0,
                "receipt": {
                    "ok": True,
                    "branch": branch,
                    "into": args.into,
                    "candidate_sha": candidate_sha,
                    "integration_sha": integration_sha,
                    "status": "already_integrated",
                },
                "stderr_tail": "",
            }
        else:
            merge_step = _run_merge_ff(
                repo,
                branch=branch,
                candidate_sha=candidate_sha,
                expected_integration_sha=integration_before,
                into=args.into,
                merge_strategy=merge_strategy,
            )
            if not merge_step["ok"]:
                steps.append(merge_step)
                return _fail(
                    "ship",
                    "merge_failed",
                    steps=steps,
                    extra={
                        "task_ref": task or None,
                        "branch": branch,
                        "candidate_sha": candidate_sha,
                        "finish_invoked": False,
                    },
                )
            integration_sha = _git_ref_sha(primary, f"refs/heads/{args.into}") or ""
        steps.append(merge_step)
        if not integration_sha or not _is_ancestor(primary, candidate_sha, integration_sha):
            return _fail(
                "ship",
                "merge_verification_failed",
                steps=steps,
                extra={
                    "task_ref": task or None,
                    "branch": branch,
                    "candidate_sha": candidate_sha,
                    "integration_sha": integration_sha or None,
                    "finish_invoked": False,
                },
            )

        current_candidate = _git_ref_sha(primary, f"refs/heads/{branch}")
        if current_candidate != candidate_sha:
            return _fail(
                "ship",
                "candidate_moved_after_integration",
                steps=steps,
                extra={
                    "task_ref": task or None,
                    "branch": branch,
                    "candidate_sha": candidate_sha,
                    "current_candidate_sha": current_candidate,
                    "integration_sha": integration_sha,
                    "finish_invoked": False,
                },
            )

    # Persist integration progress before cleanup. A later invocation can
    # resume task-finish without rerunning the gate or attempting the merge.
    progress_stamp: dict[str, Any] = {
        "status": "integration_complete",
        "verb": "ship",
        "task_ref": task or (prior or {}).get("task_ref"),
        "branch": branch,
        "candidate_sha": candidate_sha,
        "integration_ref": args.into,
        "integration_sha": integration_sha,
        "cleanup_complete": False,
        "finish_receipt": (prior or {}).get("finish_receipt") if resume_cleanup else None,
        "close_gate_policy": gate_policy,
    }
    _write_stamp(primary, "ship", stamp_key, progress_stamp)

    # task-finish also owns the canonical lane reap and worktree/branch
    # teardown. Its zero exit alone is not completion evidence.
    lc_args = ["--json", *rest]
    if task:
        lc_args = ["--task", task, *lc_args]
    proc = _run_lifecycle("task-finish", lc_args, cwd=repo)
    finish_step = _step_from_proc("task-finish", proc, repo)
    steps.append(finish_step)
    finish_receipt = finish_step.get("receipt")
    cleanup_complete = finish_step["ok"] and _task_finish_cleanup_complete(finish_receipt, primary, branch)
    if not cleanup_complete:
        finish_step["ok"] = False
        finish_step["status"] = "pending"
        progress_stamp["finish_receipt"] = finish_receipt
        _write_stamp(primary, "ship", stamp_key, progress_stamp)
        return _fail(
            "ship",
            "cleanup_pending",
            steps=steps,
            extra={
                "task_ref": task or None,
                "branch": branch,
                "candidate_sha": candidate_sha,
                "integration_sha": integration_sha,
                "finish_invoked": True,
                "merge_ok": True,
                "cleanup_complete": False,
                "retryable": True,
            },
        )

    # task-finish may have removed the caller's linked worktree, so doc
    # restore and the final receipt are anchored in the primary checkout.
    restore_step = _run_doc_restore(primary)
    steps.append(restore_step)
    warnings: list[str] = []
    if not restore_step["ok"]:
        warnings.append(
            "doc_restore_failed: post-ship doc restore exited "
            f"{restore_step.get('exit_code')} (advisory step; merge and "
            "task-finish already completed)"
        )

    final_stamp = {
        **progress_stamp,
        "status": "complete",
        "cleanup_complete": True,
        "finish_receipt": finish_receipt,
        "doc_restore_receipt": restore_step.get("receipt"),
    }
    _write_stamp(primary, "ship", stamp_key, final_stamp)
    extra: dict[str, Any] = {
        "task_ref": task or None,
        "branch": branch,
        "candidate_sha": candidate_sha,
        "integration_sha": integration_sha,
        "cleanup_complete": True,
        "close_gate_policy": gate_policy,
        "finish_invoked": True,
        "merge_ok": True,
        "order": ["handoff-close-check", "merge", "task-finish", "doc_restore"],
    }
    if warnings:
        extra["warnings"] = warnings
    return _ok("ship", steps=steps, extra=extra)


def _verb_stop(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    """Pause/abandon + teardown, no merge."""
    parser = argparse.ArgumentParser(prog="wb stop", add_help=True)
    parser.add_argument("--task", default=os.environ.get("TASK", ""))
    parser.add_argument(
        "--status",
        default=os.environ.get("WB_STOP_STATUS", "paused"),
        choices=("paused", "abandoned"),
    )
    args, rest = parser.parse_known_args(argv)
    task = (args.task or "").strip()
    stamp_key = (task or "active").upper()
    prior = _read_stamp(repo, "stop", stamp_key)
    if prior and prior.get("status") == "ok":
        return _ok(
            "stop",
            status="noop",
            steps=[{"name": "stop", "ok": True, "status": "noop"}],
            extra={"prior": prior},
        )

    steps: list[dict[str, Any]] = []
    # Status flip routed through the shared lifecycle runner (S11-A-03) so
    # WORKBAY_LIFECYCLE_RUNNER injection / WB_STEP_LOG probes cover it like
    # every other step; the ``handoff-set`` subcommand shells to the handoff
    # CLI on the real path.
    if task:
        step_log = os.environ.get("WB_STEP_LOG", "").strip()
        if step_log:
            try:
                with open(step_log, "a", encoding="utf-8") as fh:
                    fh.write("set_status\n")
            except OSError:
                pass
        # Allow tests to skip real handoff via WB_STOP_SKIP_SET=1
        if os.environ.get("WB_STOP_SKIP_SET", "").strip() in {"1", "true", "yes"}:
            steps.append(
                {
                    "name": "set_status",
                    "ok": True,
                    "exit_code": 0,
                    "receipt": {"ok": True, "status": args.status, "skipped": True},
                }
            )
        else:
            proc = _run_lifecycle(
                "handoff-set",
                ["--task-ref", task, "--status", args.status, "--json"],
                cwd=repo,
            )
            set_step = _step_from_proc("set_status", proc, repo)
            set_step["receipt"] = set_step.get("receipt") or {
                "ok": proc.returncode == 0,
                "status": args.status,
            }
            steps.append(set_step)

    # Teardown helper: task-reap (no merge).
    lc_args = ["--json", *rest]
    if task:
        lc_args = ["--task", task, *lc_args]
    proc = _run_lifecycle("task-reap", lc_args, cwd=repo)
    steps.append(_step_from_proc("task-reap", proc, repo))

    _write_stamp(
        repo,
        "stop",
        stamp_key,
        {"status": "ok", "verb": "stop", "task_ref": task or None},
    )
    return _ok(
        "stop",
        steps=steps,
        extra={"task_ref": task or None, "stop_status": args.status, "merged": False},
    )


def _verb_accept(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    parser = argparse.ArgumentParser(prog="wb accept", add_help=True)
    parser.add_argument("doc", nargs="?", default="")
    parser.add_argument("--task", default=os.environ.get("TASK", ""))
    parser.add_argument("--plan", default=os.environ.get("PLAN", ""))
    parser.add_argument(
        "--local",
        action="store_true",
        default=os.environ.get("WB_ACCEPT_LOCAL", "").strip() in {"1", "true", "yes"},
    )
    args, rest = parser.parse_known_args(argv)
    doc = (args.doc or args.plan or "").strip()
    if not doc and not args.task:
        return _fail("accept", "doc_required")

    stamp_key = (doc or args.task or "accept").replace("/", "_")
    prior = _read_stamp(repo, "accept", stamp_key)
    if prior and prior.get("status") == "ok":
        return _ok(
            "accept",
            status="noop",
            steps=[{"name": "plan-accept", "ok": True, "status": "noop"}],
            extra={"prior": prior, "doc": doc or None},
        )

    lc_args = ["--json"]
    if args.task:
        lc_args.extend(["--task", args.task])
    if doc:
        lc_args.extend(["--plan", doc])
    if args.local:
        lc_args.append("--local")
    lc_args.extend(rest)

    proc = _run_lifecycle("plan-accept", lc_args, cwd=repo)
    step = _step_from_proc("plan-accept", proc, repo)
    if not step["ok"]:
        return _fail("accept", "lifecycle_failed", steps=[step], extra={"doc": doc or None})
    _write_stamp(
        repo,
        "accept",
        stamp_key,
        {"status": "ok", "verb": "accept", "doc": doc or None},
    )
    return _ok("accept", steps=[step], extra={"doc": doc or None})


def _verb_doctor(argv: list[str], repo: Path) -> tuple[dict[str, Any], int]:
    proc = _run_lifecycle("doctor", ["--json", *argv], cwd=repo)
    step = _step_from_proc("doctor", proc, repo)
    if not step["ok"]:
        return _fail("doctor", "lifecycle_failed", steps=[step])
    return _ok("doctor", steps=[step])


_HANDLERS: dict[str, Callable[[list[str], Path], tuple[dict[str, Any], int]]] = {
    "start": _verb_start,
    "status": _verb_status,
    "slice": _verb_slice,
    "close": _verb_close,
    "gate": _verb_gate,
    "ship": _verb_ship,
    "stop": _verb_stop,
    "accept": _verb_accept,
    "doctor": _verb_doctor,
}


# ---------------------------------------------------------------------------
# Public entry
# ---------------------------------------------------------------------------


def run(argv: Sequence[str] | None = None) -> int:
    """Dispatch one ``wb`` verb; print a single JSON receipt line."""
    raw = list(argv) if argv is not None else sys.argv[1:]
    if not raw:
        receipt, code = _fail(
            "",
            "missing_arg",
            extra={"usage": "wb <verb> [args]", "verbs": list(VERBS)},
        )
        # empty verb key for schema consistency
        receipt["verb"] = ""
        _emit(receipt)
        return code

    verb = raw[0].strip().lower()
    rest = raw[1:]
    if verb in {"-h", "--help", "help"}:
        _emit(
            _receipt(
                verb="help",
                ok=True,
                status="ok",
                extra={"verbs": list(VERBS), "usage": "wb <verb> [args]"},
            )
        )
        return _EXIT_OK

    if verb not in _HANDLERS:
        receipt, code = _fail(
            verb,
            "unknown_verb",
            extra={"verbs": list(VERBS)},
        )
        _emit(receipt)
        return code

    try:
        repo = _repo_root()
    except subprocess.TimeoutExpired:
        receipt, _ = _fail(verb, "git_timeout: repository discovery exceeded deadline")
        _emit(receipt)
        return 124
    if repo is None:
        receipt, code = _fail(verb, "not_in_git_repo")
        _emit(receipt)
        return code

    try:
        receipt, code = _HANDLERS[verb](rest, repo)
    except KeyboardInterrupt:
        sys.stderr.write("\nwb: interrupted (exit 130); verify task/handoff state before retrying.\n")
        return 130
    _emit(receipt)
    return code


def main(argv: Sequence[str] | None = None) -> int:
    return run(argv)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
