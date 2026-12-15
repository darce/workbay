#!/usr/bin/env python3
"""Best-effort auto-reap of closeable tasks after a merge into an integration branch.

Invoked by ``scripts/hooks/git/post-merge`` when the current branch is ``main``,
``master``, an ``integration_branch`` registered in
``config/lane-orchestration/*.json``, or a live task's ``target_branch``. Runs
the lane ancestry binder in a bounded child interpreter, then splits a shared
watchdog budget between the review-stage and registry sweeps. It finds task
rows whose ``target_branch`` tip matches the commit just merged into the
integration branch and runs a scoped ``reap_tasks(apply=True, task_ref=...)``. Rows that
are active or ambiguous are left untouched — the reaper is conservative by
construction. Failures are recorded to the shared hook-failure sink and the
process still exits 0: a git hook must never break a merge.
"""

from __future__ import annotations

import inspect
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterable
from contextlib import closing
from contextvars import ContextVar
from functools import partial
from pathlib import Path
from unicodedata import category

_INTEGRATION_BRANCHES = frozenset({"main", "master"})
_GIT_COMMON_DIR_PROBE = ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"]
_LIVE_TARGET_AUTHORITIES: ContextVar[list[tuple[Path, Path]] | None] = ContextVar(
    "_LIVE_TARGET_AUTHORITIES", default=None
)
_SOURCE = "post-merge-reap"
_ROWLESS_REAP_TIMEOUT_S = 40.0
_REVIEW_WAKE_LAUNCH_TIMEOUT_S = 0.5
_RUN_FAILURES: list[dict[str, str | None]] | None = None
# Signals whose Python handlers can unwind the hook; defer them while mutating
# or restoring process-global signal state, including the default SIGINT handler.
_DEFERRED_SIGNALS = frozenset({signal.SIGALRM, signal.SIGTERM, signal.SIGINT})
# Phase the run is in, and the first termination signal with the phase it hit.
_RUN_STATE: dict[str, object] = {"phase": "idle", "signal": None, "interrupted": None}


def _accepts_kwarg(sig: inspect.Signature, name: str) -> bool:
    param = sig.parameters.get(name)
    if param is not None:
        return param.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    return any(param.kind is inspect.Parameter.VAR_KEYWORD for param in sig.parameters.values())


def _on_main_thread() -> bool:
    """Signal handlers and ITIMER_REAL belong to the main thread only."""
    return threading.current_thread() is threading.main_thread()


def _consume_pending(signum: int) -> bool:
    """Discard one pending ``signum`` without running its handler; True if one was pending.

    darwin CPython has no ``signal.sigtimedwait``. There, setting a signal's disposition
    to SIG_IGN discards a pending instance (POSIX), so the handler is swapped out and
    straight back. Callers hold ``signum`` blocked, so nothing runs in between, and the
    signal mask is never touched.
    """
    if hasattr(signal, "sigtimedwait"):
        return signal.sigtimedwait({signum}, 0.0) is not None
    if signum not in signal.sigpending():
        return False
    previous = signal.getsignal(signum)
    try:
        signal.signal(signum, signal.SIG_IGN)
    finally:
        signal.signal(signum, previous)
    return True


def _hooks_dir() -> str:
    return str(Path(__file__).resolve().parent)


def _ensure_hooks_dir_on_path() -> None:
    hook_dir = _hooks_dir()
    if hook_dir not in sys.path:
        sys.path.insert(0, hook_dir)


def _record_failure(*, kind: str, detail: str, task_ref: str | None = None) -> None:
    """Append one durable failure record; never raise into the hook.

    When ``task_ref`` is known it is emitted as a structured ``task_ref=`` token
    inside ``detail=`` so a later successful pass can purge *only* that task's
    own records (never a foreign source, never an unrelated soft-failure).
    """
    if isinstance(_RUN_FAILURES, list):
        _RUN_FAILURES.append({"kind": kind, "detail": detail, "task_ref": task_ref})
        return
    try:
        _ensure_hooks_dir_on_path()
        from _hook_failure_sink import record_hook_failure

        if task_ref:
            # Structured token first so selective purge can match without
            # substring-matching free-text detail from other writers.
            detail = f"task_ref={task_ref} {detail}"
        record_hook_failure(source=_SOURCE, kind=kind, detail=detail)
    except Exception:  # noqa: BLE001 -- sink must never break the merge
        pass


def _flush_failure_sink() -> None:
    """Write this run's failures as one bounded record, if any."""
    records = _RUN_FAILURES
    if not records:
        return
    try:
        refs = sorted({entry["task_ref"] for entry in records if entry.get("task_ref")})
        unscoped = sum(1 for entry in records if not entry.get("task_ref"))
        exceptions = sum(1 for entry in records if entry.get("kind") == "exception")
        kind = "exception" if exceptions else "returncode"
        first = str(records[0].get("detail") or "").replace("task_ref=", "task_ref:")
        visible_refs = list(refs)
        dropped = 0
        scope = f"task_ref={refs[0]} " if len(refs) == 1 and unscoped == 0 else ""

        def _header() -> str:
            items = list(visible_refs)
            if dropped:
                items.append(f"+{dropped}")
            refs_text = ",".join(items) if items else "-"
            return f"{scope}failures={len(records)} exceptions={exceptions} unscoped={unscoped} task_refs={refs_text}"

        while len(_header()) > 400 and visible_refs:
            visible_refs.pop()
            dropped += 1
        detail = f"{_header()} first={first}"

        _ensure_hooks_dir_on_path()
        from _hook_failure_sink import record_hook_failure

        record_hook_failure(source=_SOURCE, kind=kind, detail=detail)
    except Exception:  # noqa: BLE001 -- failure reporting must never break the merge
        pass


def _is_own_record(line: str) -> bool:
    """True when ``line`` is one of THIS hook's sink records.

    Matches on field POSITION, not substring. The record shape is
    ``ts=<iso> source=<name> kind=<kind> detail=<one line>`` and ``detail`` is
    free text, so an unanchored ``" source=post-merge-reap "`` test would also
    match another writer's record whose detail happens to quote ours — deleting
    a foreign record inside the very function written to stop cross-source
    deletion.
    """
    fields = line.split()
    return len(fields) > 1 and fields[1] == f"source={_SOURCE}"


def _task_ref_from_own_record(line: str) -> str | None:
    """Extract the structured ``task_ref=`` token from an own-source record."""
    if not _is_own_record(line):
        return None
    for tok in line.split():
        if tok.startswith("task_ref="):
            value = tok[len("task_ref=") :]
            return value or None
        # detail= may glue the token: detail=task_ref=TASK-X
        if tok.startswith("detail=task_ref="):
            value = tok[len("detail=task_ref=") :]
            return value or None
    return None


def _aggregate_is_resolved(line: str, resolved_task_refs: set[str]) -> bool | None:
    """Return whether an aggregate is safely purged; None means legacy row."""
    fields = line.split()
    unscoped_shape = len(fields) > 3 and fields[3].startswith("detail=failures=")
    scoped_shape = len(fields) > 4 and fields[3].startswith("detail=task_ref=") and fields[4].startswith("failures=")
    if not (unscoped_shape or scoped_shape):
        return None

    header: list[str] = []
    for field in fields[3:]:
        if field.startswith("first="):
            break
        header.append(field)

    parsed: dict[str, str] = {}
    for field in header:
        if field.startswith("detail=task_ref=") or field.startswith("detail=failures="):
            continue
        key, separator, value = field.partition("=")
        if separator and key in {"unscoped", "task_refs"}:
            if key in parsed:
                return False
            parsed[key] = value
    refs_value = parsed.get("task_refs")
    unscoped_value = parsed.get("unscoped")
    if refs_value is None or unscoped_value is None:
        return False
    try:
        unscoped = int(unscoped_value)
    except ValueError:
        return False
    refs = refs_value.split(",")
    if any(not ref for ref in refs):
        return False
    complete = not any(ref.startswith("+") for ref in refs)
    if not complete or not refs or refs == ["-"] or unscoped != 0:
        return False
    return all(ref in resolved_task_refs for ref in refs)


def _purge_resolved_hook_failures_safe(resolved_task_refs: set[str]) -> None:
    """Drop own-source records only for task_refs this pass proved resolved.

    Never purges when ``resolved_task_refs`` is empty (a pass that reaped
    nothing is not evidence that any prior failure is fixed). Never drops
    foreign sources' rows or own rows for task_refs not in the resolved set.
    Rewrite is flock-serialized with the sink's append/compaction path.
    """
    if not resolved_task_refs:
        return
    try:
        _ensure_hooks_dir_on_path()
        from _hook_failure_sink import (
            resolve_hook_failures_log_path,
            rewrite_hook_failures_under_lock,
        )

        path = resolve_hook_failures_log_path()
        if not path or not os.path.isfile(path):
            return

        def keep(line: str) -> bool:
            if not _is_own_record(line):
                return True
            aggregate_resolved = _aggregate_is_resolved(line, resolved_task_refs)
            if aggregate_resolved is not None:
                return not aggregate_resolved
            tr = _task_ref_from_own_record(line)
            # Own record without a parseable task_ref: leave it (conservative).
            if tr is None:
                return True
            # Drop only when this pass successfully reaped that task_ref.
            return tr not in resolved_task_refs

        rewrite_hook_failures_under_lock(path, keep)
    except Exception:  # noqa: BLE001 -- purge must never break the merge
        pass


def _run(cmd: list[str], cwd: Path) -> subprocess.CompletedProcess[str]:
    try:
        # The common-dir parser must see carriage returns before newline translation.
        proc = subprocess.run(cmd, capture_output=True, text=cmd != _GIT_COMMON_DIR_PROBE, timeout=10, check=False, cwd=cwd)
    except (subprocess.TimeoutExpired, OSError):
        # A hung or unspawnable git call must never break the merge; surface it
        # to callers as a non-zero result they already treat as "unknown".
        return subprocess.CompletedProcess(cmd, returncode=1, stdout="", stderr="")
    if isinstance(proc.stdout, bytes):
        return subprocess.CompletedProcess(cmd, proc.returncode, os.fsdecode(proc.stdout), os.fsdecode(proc.stderr))
    return proc


def _verified_primary_root(checkout: Path) -> Path | None:
    """Verify the primary checkout against Git's common directory."""
    try:
        proc = _run(_GIT_COMMON_DIR_PROBE, checkout)
        if proc.returncode != 0:
            return None
        common_raw = proc.stdout
        if common_raw.endswith("\r\n"):
            common_raw = common_raw[:-2]
        elif common_raw.endswith("\n"):
            common_raw = common_raw[:-1]
        if not common_raw or common_raw != common_raw.strip() or any(char in common_raw for char in "\n\r\x00"):
            return None
        common_path = Path(common_raw)
        if not common_path.is_absolute():
            return None
        common = common_path.resolve(strict=True)
        if common.name != ".git" or not common.is_dir():
            return None

        primary = common.parent.resolve(strict=True)
        git_entry = primary / ".git"
        if not git_entry.is_dir() or git_entry.is_symlink() or git_entry.resolve(strict=True) != common:
            return None

        if (checkout / ".git").is_file():
            _ensure_hooks_dir_on_path()
            from _worktree_identity import primary_workspace_root  # noqa: PLC0415

            recorded_primary = primary_workspace_root(checkout)
            if recorded_primary is not None and Path(recorded_primary).resolve(strict=True) != primary:
                return None
    except (ImportError, OSError, RuntimeError, ValueError):
        return None
    return primary


def _require_runtime_authority(
    workspace_root: Path,
    db_path: Path,
    expected: tuple[Path, Path],
    *,
    resolve_expected: bool = False,
) -> None:
    try:
        actual = workspace_root.resolve(strict=True), db_path.resolve(strict=True)
        if resolve_expected:
            primary, db = expected
            expected = primary.resolve(strict=True), db.resolve(strict=True)
    except (OSError, RuntimeError, ValueError) as exc:
        raise RuntimeError(f"runtime_authority_mismatch: could not resolve runtime authority: {exc}") from exc
    if actual != expected:
        raise RuntimeError("runtime_authority_mismatch: workspace root or handoff database differs from live target")


def _repo_root() -> Path:
    proc = _run(["git", "rev-parse", "--show-toplevel"], Path.cwd())
    if proc.returncode != 0 or not proc.stdout.strip():
        return Path.cwd()
    return Path(proc.stdout.strip())


def _current_branch(repo: Path) -> str:
    proc = _run(["git", "branch", "--show-current"], repo)
    if proc.returncode != 0:
        return ""
    return proc.stdout.strip()


def _normalize_local_branch_name(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    branch = value.strip().removeprefix("refs/heads/")
    if (
        not branch
        or branch == "@"
        or branch.startswith(("refs/", "-"))
        or branch.endswith(".")
        or ".." in branch
        or "@{" in branch
        or any(char.isspace() or category(char) == "Cc" or char in "~^:?*[\\" for char in branch)
        or any(not part or part.startswith(".") or part.endswith(".lock") for part in branch.split("/"))
    ):
        return None
    return branch


def _add_integration_branch_values(collected: set[str], value: object) -> None:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped:
            collected.add(stripped)
        return
    if isinstance(value, list):
        for item in value:
            if isinstance(item, str):
                stripped = item.strip()
                if stripped:
                    collected.add(stripped)


def _registered_integration_branches(repo: Path) -> set[str]:
    """Collect ``integration_branch`` values from lane-orchestration manifests.

    Unreadable files are skipped and logged so a corrupt sibling cannot block
    the hook or the merge.
    """
    collected: set[str] = set()
    config_dir = repo / "config" / "lane-orchestration"
    try:
        paths = sorted(config_dir.glob("*.json"))
    except Exception as exc:  # noqa: BLE001 -- never break the merge
        print(
            f"post-merge-reap: skip unreadable lane-orchestration dir: {exc}",
            file=sys.stderr,
        )
        return collected
    for path in paths:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:  # noqa: BLE001 -- skip and log
            print(
                f"post-merge-reap: skip unreadable lane-orchestration file {path.name}: {exc}",
                file=sys.stderr,
            )
            continue
        if not isinstance(payload, dict):
            continue
        _add_integration_branch_values(collected, payload.get("integration_branch"))
    return collected


def _is_live_task_target_branch(repo: Path, branch: str) -> bool:
    """Check for an unarchived live task targeting this local branch."""
    normalized = _normalize_local_branch_name(branch)
    if normalized is None:
        return False
    try:
        primary = _verified_primary_root(repo)
        if primary is None:
            return False

        from workbay_protocol.state_layout import resolve_state_layout  # noqa: PLC0415

        db = (resolve_state_layout(primary).state_dir / "handoff.db").resolve(strict=True)
        if not db.is_file():
            return False

        try:
            from workbay_handoff_mcp import RuntimeConfig  # noqa: PLC0415
        except ImportError:
            pass  # The read-only probe can run without the execution runtime.
        else:
            runtime = RuntimeConfig.for_repo(repo)
            _require_runtime_authority(runtime.workspace_root, runtime.db_path, (primary, db))

        import sqlite3  # noqa: PLC0415

        with closing(sqlite3.connect(f"{db.as_uri()}?mode=ro", uri=True, timeout=1.0)) as conn:
            matched = conn.execute(
                """
                SELECT 1
                FROM handoff_state hs
                WHERE hs.status IN ('in_progress', 'review')
                  AND (trim(hs.target_branch) = ? OR trim(hs.target_branch) = ?)
                  AND NOT EXISTS (SELECT 1 FROM task_archives ta WHERE ta.task_ref = hs.task_ref)
                LIMIT 1
                """,
                (normalized, f"refs/heads/{normalized}"),
            ).fetchone() is not None
    except Exception:  # noqa: BLE001 -- legacy and unavailable DBs leave manifest and static eligibility intact
        return False
    authorities = _LIVE_TARGET_AUTHORITIES.get()
    if matched and authorities is not None:
        authorities.append((primary, db))
    return matched


def _is_eligible_integration_branch(repo: Path, branch: str) -> bool:
    normalized = _normalize_local_branch_name(branch)
    if normalized is None:
        return False
    if normalized in _INTEGRATION_BRANCHES:
        return True
    return normalized in _registered_integration_branches(repo) or _is_live_task_target_branch(repo, normalized)


def _commit_sha(repo: Path, ref: str) -> str:
    proc = _run(["git", "rev-parse", ref], repo)
    if proc.returncode != 0:
        return ""
    return proc.stdout.strip()


def _parents(repo: Path, ref: str = "HEAD") -> list[str]:
    """Return the parent SHAs of ``ref`` in order (first parent first)."""
    proc = _run(["git", "cat-file", "-p", ref], repo)
    if proc.returncode != 0:
        return []
    parents: list[str] = []
    for line in proc.stdout.splitlines():
        if line.startswith("parent "):
            parents.append(line.split(" ", 1)[1].strip())
        elif not line.strip():
            break  # blank line terminates the commit header
    return parents


def _merged_tips(repo: Path) -> list[str]:
    """Return SHAs for branch tips that were just merged into HEAD.

    A real merge commit records the pre-merge tip as its *first* parent and sets
    ``ORIG_HEAD`` to that same commit; the merged branch tips are therefore the
    remaining parents (``HEAD^2..HEAD^N`` for an octopus merge). Discriminating
    on ``first_parent == ORIG_HEAD`` rather than raw parent count matters when
    the merged branch's own tip is itself a merge commit and the integration
    branch is fast-forwarded onto it: there HEAD has two parents but the whole
    tip (HEAD) was merged, not its second parent.
    """
    orig = _commit_sha(repo, "ORIG_HEAD")
    head = _commit_sha(repo, "HEAD")
    if not head:
        return []
    parents = _parents(repo)
    if orig and parents and parents[0] == orig and len(parents) > 1:
        # True merge commit (incl. octopus): every non-first parent is a tip.
        return parents[1:]
    if orig and orig != head:
        # Fast-forward: HEAD advanced to the merged tip; no new commit created.
        return [head]
    return []


def _resolve_branch_tip(repo: Path, branch: str) -> str:
    for ref in (f"refs/heads/{branch}", f"refs/remotes/origin/{branch}"):
        proc = _run(["git", "rev-parse", ref], repo)
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    proc = _run(["git", "rev-parse", branch], repo)
    if proc.returncode == 0 and proc.stdout.strip():
        return proc.stdout.strip()
    return ""


_BRANCH_REF_PREFIXES = ("refs/heads/", "refs/remotes/origin/")
_GIT_BATCH_TIMEOUT_S = 10


def _batch_branch_tips(repo: Path) -> dict[str, str] | None:
    """Snapshot local and ``origin`` branch tips with ONE bounded git call.

    Returns ``{branch: sha}`` where ``refs/heads/<branch>`` wins over
    ``refs/remotes/origin/<branch>`` — the same precedence as
    ``_resolve_branch_tip``. ``None`` means the snapshot is unavailable
    (non-zero exit, timeout, unspawnable git, malformed output); callers
    then fall back to per-branch resolution rather than read a partial map
    as "branch absent".
    """
    cmd = [
        "git",
        "for-each-ref",
        "--format=%(refname)%00%(objectname)",
        "refs/heads",
        "refs/remotes/origin",
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=_GIT_BATCH_TIMEOUT_S, check=False, cwd=repo)
    except (subprocess.TimeoutExpired, OSError):
        return None
    if proc.returncode != 0:
        return None
    heads: dict[str, str] = {}
    remotes: dict[str, str] = {}
    for line in proc.stdout.splitlines():
        if not line:
            continue
        refname, sep, sha = line.partition("\0")
        sha = sha.strip()
        if not sep or not sha:
            return None
        if refname.startswith(_BRANCH_REF_PREFIXES[0]):
            name, bucket = refname[len(_BRANCH_REF_PREFIXES[0]) :], heads
        elif refname.startswith(_BRANCH_REF_PREFIXES[1]):
            name, bucket = refname[len(_BRANCH_REF_PREFIXES[1]) :], remotes
        else:
            continue
        if name:
            bucket[name] = sha
    tips = dict(remotes)
    tips.update(heads)
    return tips


def _batch_resolve_names(repo: Path, names: list[str]) -> dict[str, str] | None:
    """Resolve non-standard spellings (``git rev-parse <name>`` DWIM) in one call.

    ``git cat-file --batch-check`` applies the same object-name resolution as
    ``rev-parse`` to each stdin line. ``None`` means the batch is unavailable
    and the caller must fall back to ``_resolve_branch_tip`` per name.
    """
    if not names:
        return {}
    if any("\n" in name or "\r" in name for name in names):
        return None
    cmd = ["git", "cat-file", "--batch-check=%(objectname)"]
    try:
        proc = subprocess.run(
            cmd,
            input="".join(f"{name}\n" for name in names),
            capture_output=True,
            text=True,
            timeout=_GIT_BATCH_TIMEOUT_S,
            check=False,
            cwd=repo,
        )
    except (subprocess.TimeoutExpired, OSError):
        return None
    if proc.returncode != 0:
        return None
    lines = proc.stdout.splitlines()
    if len(lines) != len(names):
        return None
    resolved: dict[str, str] = {}
    for index, name in enumerate(names):
        token = lines[index].strip()
        # Unresolvable names print "<name> missing" / "<name> ambiguous".
        if token and " " not in token and all(ch in "0123456789abcdef" for ch in token):
            resolved[name] = token
    return resolved


def _resolve_branch_tips(repo: Path, branches: Iterable[str]) -> dict[str, str]:
    """Resolve many target branches in O(1) git subprocesses (two at most).

    One ``for-each-ref`` snapshot answers standard spellings; one batched
    ``cat-file`` answers the rest. Each degraded step falls back to the
    per-branch ``_resolve_branch_tip`` so a git hiccup costs speed, never
    correctness.
    """
    wanted = list(dict.fromkeys(branches))
    snapshot = _batch_branch_tips(repo)
    if snapshot is None:
        return {branch: _resolve_branch_tip(repo, branch) for branch in wanted}
    tips = {branch: snapshot[branch] for branch in wanted if branch in snapshot}
    missing = [branch for branch in wanted if branch not in tips]
    if not missing:
        return tips
    resolved = _batch_resolve_names(repo, missing)
    if resolved is None:
        tips.update({branch: _resolve_branch_tip(repo, branch) for branch in missing})
        return tips
    tips.update({branch: resolved.get(branch, "") for branch in missing})
    return tips


def _live_task_refs_for_merged_tips(repo: Path, tips: set[str]) -> list[str]:
    from workbay_handoff_mcp.api import list_handoff_rows
    from workbay_handoff_mcp.shared_primitives import LIVE_ACTIVE_STATUSES

    if not tips:
        return []

    refs: list[str] = []
    rows = list_handoff_rows(status_filter=list(LIVE_ACTIVE_STATUSES))
    candidates: list[tuple[dict, str]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        target_branch = row.get("target_branch")
        if not isinstance(target_branch, str) or not target_branch:
            continue
        candidates.append((row, target_branch))
    # One ref snapshot for every active task instead of up to three
    # ``git rev-parse`` calls per task [PERF-05].
    branch_tips = _resolve_branch_tips(repo, (branch for _row, branch in candidates)) if candidates else {}
    for row, target_branch in candidates:
        tip = branch_tips.get(target_branch, "")
        if tip not in tips:
            continue
        ref = row.get("task_ref")
        if isinstance(ref, str) and ref and ref not in refs:
            refs.append(ref)
    return refs


def _reap_scoped(task_ref: str, integration_ref: str) -> bool:
    """Reap one task. Return True when the call reported a soft failure.

    ``reap_tasks`` reports per-stage problems in a ``failed`` list rather than
    by raising, so an exception-only guard treats them as success. Printing them
    to stderr is not durable — git discards hook output — so each one is also
    written to the shared sink ([AGT-10]: a swallowed error that keeps the
    session alive must still land in a log). The boolean is what stops a pass
    with soft failures from being treated as clean by the caller's purge.
    """
    from workbay_handoff_mcp.api import reap_tasks

    result = reap_tasks(apply=True, task_ref=task_ref, integration_ref=integration_ref)
    failed = []
    if isinstance(result, dict):
        data = result.get("data")
        if isinstance(data, dict):
            failed = data.get("failed") or []
        else:
            failed = result.get("failed") or []
    saw_failure = False
    for entry in failed:
        if not isinstance(entry, dict):
            continue
        saw_failure = True
        entry_ref = entry.get("task_ref", task_ref) or task_ref
        detail = f"stage={entry.get('stage', '?')}: {entry.get('error', '')}"
        print(
            f"post-merge-reap: failed task_ref={entry_ref} {detail}",
            file=sys.stderr,
        )
        _record_failure(
            kind="returncode",
            detail=detail,
            task_ref=str(entry_ref) if entry_ref else task_ref,
        )
    return saw_failure


#: argv flag that turns this file into the ancestry-binder child.
_LANE_CLOSE_CHILD_FLAG = "--lane-merge-close-child"
#: Wall-clock bound on the binder child. A binder stuck on git or SQLite is
#: killed and recorded; it can never wedge the merge [RES-02].
_LANE_CLOSE_TIMEOUT_S = 60.0
#: Relayed child stderr is bounded so a chatty binder cannot flood the console.
_LANE_CLOSE_STDERR_TAIL = 4000


def _lane_close_child_argv() -> list[str]:
    """Re-invoke this same hook copy under the interpreter already running it."""
    return [sys.executable, str(Path(__file__).resolve()), _LANE_CLOSE_CHILD_FLAG]


def _lane_close_failure(kind: str, detail: str) -> None:
    message = f"lane_merge_close {detail}"
    _record_failure(kind=kind, detail=message)
    print(f"post-merge-reap: {message}", file=sys.stderr)


def _relay_child_stderr(text: object) -> str:
    """Pass the child's diagnostics through to the hook's stderr; return the last line."""
    if isinstance(text, bytes):
        text = text.decode("utf-8", errors="replace")
    if not isinstance(text, str) or not text.strip():
        return ""
    tail = text[-_LANE_CLOSE_STDERR_TAIL:]
    sys.stderr.write(tail if tail.endswith("\n") else f"{tail}\n")
    return tail.strip().splitlines()[-1][:200]


def _run_lane_close_child(repo: Path, request: dict[str, object]) -> dict | None:
    """Run the binder child once; return its envelope, or record why there is none."""
    try:
        proc = subprocess.run(
            _lane_close_child_argv(),
            input=json.dumps(request),
            capture_output=True,
            text=True,
            timeout=_LANE_CLOSE_TIMEOUT_S,
            check=False,
            cwd=repo,
        )
    except subprocess.TimeoutExpired as exc:
        # run() has already killed the child; nothing it owned keeps running here.
        _relay_child_stderr(exc.stderr)
        _lane_close_failure("exception", f"TimeoutExpired: binder child exceeded {_LANE_CLOSE_TIMEOUT_S:g}s")
        return None
    except (OSError, ValueError) as exc:
        _lane_close_failure("exception", f"{type(exc).__name__}: {exc}")
        return None
    last_line = _relay_child_stderr(proc.stderr)
    if proc.returncode != 0:
        _lane_close_failure("returncode", f"child exited rc={proc.returncode}: {last_line or '-'}")
        return None
    try:
        envelope = json.loads(proc.stdout)
    except ValueError:
        envelope = None
    if not isinstance(envelope, dict) or not isinstance(envelope.get("status"), str):
        _lane_close_failure("returncode", "child returned a malformed envelope")
        return None
    return envelope


def _close_merged_lanes_safe(
    repo: Path,
    merged_tips: Iterable[str] | None = None,
    *,
    expected_workspace_root: Path | str | None = None,
    expected_db_path: Path | str | None = None,
) -> None:
    """Bind merge → worktree_lanes terminal via close_offload_lane_merged.

    The binder runs in a child interpreter (``_lane_close_child``), never in
    the hook process: the orchestrator import graph and its process-global
    state stay out of the hook, and the child is killed at
    ``_LANE_CLOSE_TIMEOUT_S``. The request goes in on stdin and one JSON
    envelope comes back on stdout; the child's stderr is relayed as
    diagnostics [AGT-15]. Every failure is recorded and swallowed so the merge
    never fails. Does not delete worktrees or branches.
    """
    try:
        branch = _current_branch(repo)
        request: dict[str, object] = {
            "orchestrator_root": str(repo),
            "integration_refs": [branch] if branch else None,
            "merged_tips": sorted(set(merged_tips)) if merged_tips is not None else None,
        }
        for key, path in (("expected_workspace_root", expected_workspace_root), ("expected_db_path", expected_db_path)):
            if path is not None:
                value = os.fspath(path)
                if not isinstance(value, str) or not value:
                    raise ValueError(f"{key} must be a non-empty string")  # noqa: TRY301
                request[key] = value
        envelope = _run_lane_close_child(repo, request)
        if envelope is None:
            return
        if envelope["status"] != "ok":
            _lane_close_failure("exception", f"{envelope.get('error_type') or 'Error'}: {envelope.get('error')}")
            return
        _report_lane_close_result(envelope.get("result"))
    except Exception as exc:  # noqa: BLE001 -- never break the merge, even on a malformed result
        _lane_close_failure("exception", f"{type(exc).__name__}: {exc}")


def _report_lane_close_result(result: object) -> None:
    """Record and print one binder result exactly as the in-process caller did."""
    if not isinstance(result, dict):
        detail = "lane_merge_close: non-dict result"
        _record_failure(kind="returncode", detail=detail)
        print(f"post-merge-reap: {detail}", file=sys.stderr)
        return
    if result.get("ok") is not True:
        detail = f"lane_merge_close: {result.get('error') or 'ok!=True'}"
        _record_failure(kind="returncode", detail=detail)
        # Print whenever the sweep is not successful — not only when failed[]
        # is non-empty. Structured list failures return ok=False with failed=[]
        # and used to look identical to a clean no-op on the console [OBS-08].
        print(
            f"post-merge-reap: lane merge-close reported failure: {result.get('error') or 'ok!=True'}",
            file=sys.stderr,
        )
    failed_entries = result.get("failed") or []
    for entry in failed_entries:
        if not isinstance(entry, dict):
            continue
        entry_ref = entry.get("task_ref")
        _record_failure(
            kind="returncode",
            detail=f"lane_merge_close lane={entry.get('lane_id')}: {entry.get('error')}",
            task_ref=str(entry_ref) if entry_ref else None,
        )
    closed = result.get("closed") or []
    if closed:
        print(
            f"post-merge-reap: closed {len(closed)} lane(s) via ancestry binder",
            file=sys.stderr,
        )
    # Surface per-lane binder failures on the console even when nothing closed.
    if failed_entries:
        print(
            f"post-merge-reap: lane merge-close reported {len(failed_entries)} failure(s)",
            file=sys.stderr,
        )

    skipped = result.get("skipped") or []
    if skipped:
        reason_counts: dict[str, int] = {}
        for entry in skipped:
            if not isinstance(entry, dict):
                reason = "unknown"
            else:
                reason = str(entry.get("reason") or "unknown")
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
        # Stable order for the histogram so sessions are comparable.
        parts = [f"{reason}={reason_counts[reason]}" for reason in sorted(reason_counts)]
        histogram = ", ".join(parts)
        # Console only. A held lane is the binder working as designed, not a
        # failure: routing routine holds into the failure sink would append an
        # unpurgeable record on essentially every integration merge and bury
        # the real failures it exists to preserve.
        print(
            f"post-merge-reap: held {len(skipped)} lane(s): {histogram}",
            file=sys.stderr,
        )


def _string_list(value: object) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def _lane_close_child(request_text: str) -> dict[str, object]:
    """Child half: configure the runtime, call the installed binder once, describe the outcome.

    ``active_only=True`` (and ``merged_tips`` when supplied) are forwarded only
    when the installed binder names those parameters, so a skewed orchestrator
    install keeps the legacy full-table call instead of raising TypeError.
    """
    try:
        request = json.loads(request_text)
        root = request["orchestrator_root"]
        integration_refs = request["integration_refs"]
        merged_tips = request["merged_tips"]
        if not isinstance(root, str) or not root:
            raise ValueError("orchestrator_root must be a non-empty string")  # noqa: TRY301
        if integration_refs is not None and not _string_list(integration_refs):
            raise ValueError("integration_refs must be a list of strings")  # noqa: TRY301
        if merged_tips is not None and not _string_list(merged_tips):
            raise ValueError("merged_tips must be a list of strings")  # noqa: TRY301
        expected_workspace_root = request.get("expected_workspace_root")
        expected_db_path = request.get("expected_db_path")
        authority = None
        if expected_workspace_root is not None or expected_db_path is not None:
            if not isinstance(expected_workspace_root, str) or not expected_workspace_root:
                raise ValueError("expected_workspace_root must be a non-empty string")  # noqa: TRY301
            if not isinstance(expected_db_path, str) or not expected_db_path:
                raise ValueError("expected_db_path must be a non-empty string")  # noqa: TRY301
            authority = Path(expected_workspace_root), Path(expected_db_path)
    except (ValueError, KeyError, TypeError) as exc:
        return {"status": "protocol_error", "error_type": type(exc).__name__, "error": f"invalid request: {exc}"}
    try:
        from workbay_handoff_mcp import RuntimeConfig, configure_runtime  # noqa: PLC0415
        from workbay_orchestrator_mcp.orchestration.offload_pass import (  # noqa: PLC0415
            close_lanes_merged_into_integration,
        )
    except ImportError as exc:
        return {"status": "import_error", "error_type": "ImportError", "error": str(exc)}
    try:
        child_runtime = RuntimeConfig.for_repo(Path(root))
        if authority is not None:
            _require_runtime_authority(
                child_runtime.workspace_root, child_runtime.db_path, authority, resolve_expected=True
            )
        configure_runtime(child_runtime)
        kwargs: dict[str, object] = {}
        try:
            parameters = inspect.signature(close_lanes_merged_into_integration).parameters
        except (TypeError, ValueError):
            parameters = {}
        if "active_only" in parameters:
            kwargs["active_only"] = True
        if merged_tips is not None and "merged_tips" in parameters:
            kwargs["merged_tips"] = merged_tips
        result = close_lanes_merged_into_integration(
            orchestrator_root=Path(root),
            integration_refs=integration_refs,
            **kwargs,
        )
    except Exception as exc:  # noqa: BLE001 -- reported to the parent, which never breaks the merge
        return {"status": "exception", "error_type": type(exc).__name__, "error": str(exc)}
    return {"status": "ok", "result": result}


def _lane_close_child_main() -> int:
    """Entry for ``_LANE_CLOSE_CHILD_FLAG``: stdout carries only the envelope [AGT-15].

    Anything else written to file descriptor 1, by the binder or its own
    subprocesses, is diverted to stderr so it cannot corrupt the envelope.
    """
    sys.stdout.flush()
    with os.fdopen(os.dup(sys.stdout.fileno()), "w", encoding="utf-8") as envelope_out:
        os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
        envelope = _lane_close_child(sys.stdin.read())
        sys.stdout.flush()
        envelope_out.write(json.dumps(envelope, default=str) + "\n")
    return 0


class _RowlessReapWatchdog(BaseException):
    """Escape best-effort Exception handlers as soon as the watchdog fires."""


def _report_sweep_failure(phase: str, detail: str, *, kind: str = "returncode") -> None:
    message = f"{phase}: {detail}"
    _record_failure(kind=kind, detail=message)
    print(f"post-merge-reap: {message}", file=sys.stderr)


def _reap_review_stage_safe(
    repo: Path, *, deadline: float, current_worktree: Path, current_branch: str
) -> tuple[bool, dict | None]:
    """Return whether publication succeeded, with the foreground scan result."""
    phase = "review_stage_reap"

    def run_native(
        deadline: float, watchdog_available: bool, schedule: Callable[[Iterable[str]], Iterable[str]]
    ) -> dict | None:
        from workbay_orchestrator_mcp.orchestration.review_stage_reap import (  # noqa: PLC0415
            reap_review_stage_worktrees,
        )

        parameters = inspect.signature(reap_review_stage_worktrees).parameters
        if "deadline" not in parameters and not watchdog_available:
            _report_sweep_failure(phase, "watchdog unavailable while SIGALRM is blocked")
            return None
        kwargs = {}
        if "deadline" in parameters:
            kwargs["deadline"] = deadline
        if "max_batch" in parameters:
            from workbay_orchestrator_mcp.orchestration.review_stage_reap import (  # noqa: PLC0415
                REVIEW_STAGE_DEFAULT_MAX_BATCH,
            )

            # Bound actuations explicitly; the rest defers to the wake worker [RES-02].
            kwargs["max_batch"] = REVIEW_STAGE_DEFAULT_MAX_BATCH
        if "schedule_candidates" in parameters:
            kwargs["schedule_candidates"] = schedule
        elif current_worktree != repo:
            from workbay_orchestrator_mcp.orchestration.review_stage_reap import _review_branch_parts  # noqa: PLC0415

            # The older consumer protects its root only. A linked integration
            # named like a review branch needs candidate selection to stay protected.
            if _review_branch_parts(current_branch) is not None:
                _report_sweep_failure(phase, "cannot protect invoking review worktree with this reaper")
                return None
        return reap_review_stage_worktrees(repo, apply=True, **kwargs)

    try:
        from workbay_orchestrator_mcp.orchestration.post_merge_reap import (  # noqa: PLC0415
            consume_review_sweep,
            request_review_sweep,
        )

        # Commit the request under the original budget before entering native probes.
        _run_sweep_watchdog(
            lambda until, _: request_review_sweep(
                repo, worktree=current_worktree, branch=current_branch, deadline=until
            ),
            deadline=deadline,
            phase="review_stage_reap_request",
        )
    except (Exception, _RowlessReapWatchdog) as exc:  # noqa: BLE001 -- never break the merge
        _report_sweep_failure(phase, f"request: {type(exc).__name__}: {exc}", kind="exception")
        return False, None

    try:
        result = consume_review_sweep(
            repo,
            deadline=deadline,
            run=lambda schedule: _run_sweep_watchdog(
                lambda until, armed: run_native(until, armed, schedule), deadline=deadline, phase=phase
            ),
        )
    except (Exception, _RowlessReapWatchdog) as exc:  # noqa: BLE001 -- never break the merge
        _report_sweep_failure(phase, f"{type(exc).__name__}: {exc}", kind="exception")
        return True, None
    if result is None:
        return True, None
    if not isinstance(result, dict):
        _report_sweep_failure(phase, "non-dict result")
        return True, None
    if result.get("error") == "main_ref_unavailable" and not result.get("kept"):
        # Other integration branches can exist in repositories with no main
        # and no review stages. The native reaper still requires main as proof.
        return True, result
    if result.get("ok") is not True:
        failures = result.get("failures") or []
        first = failures[0] if failures else {}
        reason = result.get("error") or first.get("reason") or "ok!=True"
        detail = result.get("detail") or first.get("detail") or ""
        _report_sweep_failure(phase, f"{reason} failures={len(failures)} branch={first.get('branch', '-')} {detail}")
    if (
        result.get("ok") is True
        and result.get("cleanup_pending") == "review_stage_backlog"
        and not result.get("fence_release")
    ):
        # A bounded deferral is routine backlog, not a failure: console only [SECD-05].
        print(f"post-merge-reap: {phase}: deferred {result.get('deferred')}", file=sys.stderr)
    elif result.get("cleanup_pending"):
        _report_sweep_failure(
            phase, f"cleanup_pending={result['cleanup_pending']} fence_release={result.get('fence_release')}"
        )
    return True, result


def _wake_review_sweep_safe(repo: Path, *, result: dict | None, deadline: float) -> None:
    def dispatch(_deadline: float, watchdog_available: bool) -> None:
        from workbay_orchestrator_mcp.orchestration.post_merge_reap import review_sweep_complete  # noqa: PLC0415

        if result is not None and review_sweep_complete(result):
            return
        if not watchdog_available:
            raise RuntimeError("watchdog unavailable for review wake")
        from workbay_orchestrator_mcp.orchestration.post_merge_review_worker import (  # noqa: PLC0415
            dispatch_review_sweep,
        )

        dispatch_review_sweep(repo)

    try:
        _run_sweep_watchdog(
            dispatch,
            deadline=min(deadline, time.monotonic() + _REVIEW_WAKE_LAUNCH_TIMEOUT_S),
            phase="review_stage_reap_wake",
        )
    except (Exception, _RowlessReapWatchdog) as exc:  # noqa: BLE001 -- the request remains durable
        _report_sweep_failure("review_stage_reap_wake", f"{type(exc).__name__}: {exc}", kind="exception")


def _run_sweep_watchdog(run: Callable[[float, bool], dict | None], *, deadline: float, phase: str) -> dict | None:
    """Run one sweep while preserving the caller's alarm, timer, and mask."""
    timeout_s = deadline - time.monotonic()
    if timeout_s <= 0:
        raise _RowlessReapWatchdog(f"{phase} exceeded its budget before starting")
    if not _on_main_thread():
        # Signal handlers and timers belong to the main thread.
        detail = (
            f"{phase} degraded_watchdog: off main thread, SIGALRM watchdog not armed; "
            f"bounded by the {timeout_s:g}s deadline only"
        )
        _record_failure(kind="returncode", detail=detail)
        print(f"post-merge-reap: {detail}", file=sys.stderr)
        return run(deadline, False)

    # Capture every piece of the caller's state before changing any of it.
    # An interrupt during capture has nothing to restore.
    previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
    previous_handler = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.getitimer(signal.ITIMER_REAL)
    previous_alarm_pending = signal.SIGALRM in signal.sigpending()
    started = time.monotonic()
    watchdog_fired = alarm_pending = alarm_replayed = restored = False
    restore_error: BaseException | None = None
    # Mark before mutate: each flag is set before its call, because an
    # interrupt can land inside the call after it took effect or right
    # after it returns. Restoring an unchanged piece is a no-op.
    mask_changed = handler_changed = timer_changed = watchdog_armed = False

    def _timeout(_signum: int, _frame: object) -> None:
        nonlocal watchdog_fired
        watchdog_fired = True
        # Another thread can receive SIGALRM and schedule this Python callback
        # even while this thread blocks it. Honor the mask during restoration.
        if signal.SIGALRM not in signal.pthread_sigmask(signal.SIG_BLOCK, set()):
            raise _RowlessReapWatchdog(f"{phase} exceeded {timeout_s:g}s")

    def _restore() -> None:
        """One pass back to the captured state; every step runs even when an earlier one fails."""
        nonlocal alarm_pending, alarm_replayed, restore_error, restored
        error: BaseException | None = None
        drained = False
        try:
            if mask_changed:
                signal.pthread_sigmask(signal.SIG_BLOCK, _DEFERRED_SIGNALS)
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            error = exc
        try:
            if timer_changed:
                signal.setitimer(signal.ITIMER_REAL, 0.0)
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            error = error or exc
        try:
            # Drain both thread- and process-pending alarms before restoring
            # ownership. Replay a caller's pre-existing notification below.
            # Before the watchdog is armed a pending alarm is the caller's.
            while watchdog_armed and _consume_pending(signal.SIGALRM):
                alarm_pending = drained = True
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            error = error or exc
        try:
            if handler_changed:
                signal.signal(signal.SIGALRM, previous_handler)
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            error = error or exc
        try:
            if timer_changed and previous_timer[0] > 0:
                remaining = max(0.001, previous_timer[0] - (time.monotonic() - started))
                signal.setitimer(signal.ITIMER_REAL, remaining, previous_timer[1])
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            error = error or exc
        try:
            # Replay the caller's alarm once; a later pass repeats it only
            # when it drained the earlier replay back out.
            if watchdog_armed and previous_alarm_pending and (drained or not alarm_replayed):
                alarm_replayed = True
                signal.raise_signal(signal.SIGALRM)
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            error = error or exc
        try:
            if mask_changed:
                signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            error = error or exc
        restore_error = restore_error or error
        restored = error is None

    # Restoration covers installation: a timer that fires while the handler is being
    # installed or armed still gets the previous handler and periodic timer back.
    try:
        try:
            try:
                mask_changed = True
                signal.pthread_sigmask(signal.SIG_BLOCK, _DEFERRED_SIGNALS)
                timer_changed = True
                signal.setitimer(signal.ITIMER_REAL, 0.0, 0.0)
                # The caller's timer can expire between the read-only snapshot
                # and disarm. Preserve that notification before owning SIGALRM.
                previous_alarm_pending = previous_alarm_pending or signal.SIGALRM in signal.sigpending()
                handler_changed = True
                signal.signal(signal.SIGALRM, _timeout)
                watchdog_armed = True
                signal.setitimer(signal.ITIMER_REAL, max(0.001, deadline - time.monotonic()))
                # A caller alarm already pending stays blocked for the caller;
                # expiry is then measured by elapsed time below.
                reap_mask = previous_mask | {signal.SIGALRM} if previous_alarm_pending else previous_mask
                signal.pthread_sigmask(signal.SIG_SETMASK, reap_mask)
                result = run(deadline, signal.SIGALRM not in reap_mask)
            finally:
                # Keep restoration in the outer finally: if the one-shot watchdog
                # interrupts entry to this mask, restoration must still run.
                if mask_changed:
                    signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
        finally:
            _restore()
    finally:
        # An interrupt can cut the pass above short, even between its guarded
        # steps (a SIGINT taken by another thread still raises on this one).
        # Every step converges on the captured state, so it simply runs again.
        # The first error is raised only after the mask is back.
        if not restored:
            _restore()
        if restore_error is not None:
            raise restore_error
    expired = watchdog_armed and (
        watchdog_fired or (time.monotonic() >= deadline if previous_alarm_pending else alarm_pending)
    )
    if expired:
        raise _RowlessReapWatchdog(f"{phase} exceeded {timeout_s:g}s")
    return result


def _is_primary_checkout(repo: Path, current_worktree: Path | None) -> bool:
    """Prove the invocation and runtime roots identify the primary checkout."""
    if current_worktree is None:
        return False
    try:
        git_entry = current_worktree / ".git"
        if not git_entry.is_dir() or git_entry.is_symlink():
            return False

        primary = _verified_primary_root(current_worktree)
        return primary is not None and primary == current_worktree.resolve(strict=True) == repo.resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return False


def _reap_rowless_registry_safe(
    repo: Path,
    *,
    deadline: float | None = None,
    current_worktree: Path | None = None,
    current_branch: str | None = None,
) -> dict | None:
    """Run guarded registry cleanup with its native deadline."""
    phase = "rowless_registry_reap"

    def run(deadline: float, _watchdog_available: bool) -> dict:
        from workbay_orchestrator_mcp.lane_reaping import (  # noqa: PLC0415
            reap_merged_registry_worktrees,
        )

        sig = inspect.signature(reap_merged_registry_worktrees)
        kwargs = {"apply": True, "repo_root": repo, "rowless_only": True, "deadline": deadline}
        branch = _normalize_local_branch_name(current_branch)
        if branch is not None and _accepts_kwarg(sig, "integration_ref"):
            kwargs["integration_ref"] = branch
        if _accepts_kwarg(sig, "include_terminal_rows"):
            kwargs["include_terminal_rows"] = True
        if _accepts_kwarg(sig, "current_worktree"):
            if current_worktree is not None:
                kwargs["current_worktree"] = current_worktree
        elif not _is_primary_checkout(repo, current_worktree):
            return {"ok": False, "error": "current_worktree_guard_unsupported"}

        if current_worktree is not None and _accepts_kwarg(sig, "schedule_candidates"):
            from workbay_orchestrator_mcp.orchestration.post_merge_reap import schedule_candidates  # noqa: PLC0415

            kwargs["schedule_candidates"] = partial(schedule_candidates, root=repo, phase=phase, deadline=deadline)

        # Some callables take the core sweep arguments positionally.
        positional_only = [param for param in sig.parameters.values() if param.kind is inspect.Parameter.POSITIONAL_ONLY]
        last_positional = max(
            (index for index, param in enumerate(positional_only) if param.name in kwargs),
            default=-1,
        )
        args = []
        for param in positional_only[: last_positional + 1]:
            value = kwargs.pop(param.name, param.default)
            if value is inspect.Parameter.empty:
                raise TypeError(f"missing required positional argument: {param.name}")
            args.append(value)
        return reap_merged_registry_worktrees(*args, **kwargs)

    try:
        if deadline is None:
            deadline = time.monotonic() + _ROWLESS_REAP_TIMEOUT_S
        result = _run_sweep_watchdog(run, deadline=deadline, phase=phase)
    except (Exception, _RowlessReapWatchdog) as exc:  # noqa: BLE001 -- never break the merge
        _report_sweep_failure(phase, f"{type(exc).__name__}: {exc}", kind="exception")
        return

    if not isinstance(result, dict):
        _report_sweep_failure(phase, "non-dict result")
        return
    if result.get("ok") is not True:
        _report_sweep_failure(phase, str(result.get("error") or "ok!=True"))
    for entry in result.get("failed") or []:
        if not isinstance(entry, dict):
            continue
        detail = f"rowless_registry_reap stage={entry.get('stage', '?')}: {entry.get('detail', '')}"
        _record_failure(kind="returncode", detail=detail)
        print(f"post-merge-reap: {detail}", file=sys.stderr)
    return result


def _note_termination(signum: int) -> None:
    if _RUN_STATE["signal"] is None:
        _RUN_STATE["signal"] = signum
        _RUN_STATE["interrupted"] = _RUN_STATE["phase"]


def _handle_sigterm(signum: int, _frame: object) -> None:
    """Note the signal and the phase it hit; the unwinding path reports it."""
    _note_termination(signum)
    if signum in signal.pthread_sigmask(signal.SIG_BLOCK, set()):
        # Another thread took it while this thread defers it: re-pend it here so
        # unblocking raises once the deferred section has finished.
        signal.pthread_kill(threading.get_ident(), signum)
        return
    raise SystemExit(128 + signum)


def _finish_run(saved: dict[str, object]) -> None:
    """Consume owned SIGTERM and report the run exactly once.

    Runs with the owned signals blocked. main() owns their restoration, including
    when an interrupt prevents this function from starting or finishing.
    """
    global _RUN_FAILURES
    first_error: BaseException | None = None
    if "handlers" in saved:
        try:
            # Ownership ends here. A SIGTERM still pending arrived while this run
            # deferred it; one the caller itself blocks stays the caller's.
            mask = saved["mask"]
            if isinstance(mask, set) and signal.SIGTERM not in mask:
                if _consume_pending(signal.SIGTERM):
                    _note_termination(signal.SIGTERM)
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            first_error = first_error or exc
    signum = _RUN_STATE["signal"]
    try:
        if isinstance(signum, int) and isinstance(_RUN_FAILURES, list):
            name = signal.Signals(signum).name
            detail = f"terminated signal={name} phase={_RUN_STATE['interrupted']}"
            _RUN_FAILURES.insert(0, {"kind": "exception", "detail": detail, "task_ref": None})
        _flush_failure_sink()
    except BaseException as exc:  # noqa: BLE001 -- keep restoring
        first_error = first_error or exc
    _RUN_FAILURES = None
    if isinstance(signum, int):
        raise SystemExit(128 + signum) from first_error
    if first_error is not None:
        raise first_error


def _main_body(argv: list[str] | None = None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    if args and args[0] == "1":
        # Squash merges do not preserve a second parent; identifying the
        # source branch/task is unreliable — skip auto-reap.
        return 0

    repo = _repo_root()
    branch = _current_branch(repo)
    # Collect authority only for live-target eligibility in this invocation.
    authorities: list[tuple[Path, Path]] = []
    token = _LIVE_TARGET_AUTHORITIES.set(authorities)
    try:
        if not _is_eligible_integration_branch(repo, branch):
            return 0
    finally:
        _LIVE_TARGET_AUTHORITIES.reset(token)
    authority = authorities[0] if authorities else None

    try:
        from workbay_handoff_mcp import RuntimeConfig, configure_runtime
    except ImportError as exc:
        _record_failure(kind="exception", detail=f"ImportError: {exc}")
        return 0

    try:
        runtime = RuntimeConfig.for_repo(repo)
        if authority is not None:
            _require_runtime_authority(runtime.workspace_root, runtime.db_path, authority)
        configure_runtime(runtime)
    except Exception as exc:  # noqa: BLE001 -- degrade loudly, never break merge
        _record_failure(
            kind="exception",
            detail=f"configure_runtime: {type(exc).__name__}: {exc}",
        )
        return 0

    # MERGECLOSE-01: ancestry binder runs on every integration post-merge,
    # independent of tip discovery. Squash is already short-circuited above.
    _RUN_STATE["phase"] = "lane_merge_close"
    close_kwargs: dict[str, Path] = {}
    if authority is not None:
        try:
            close_sig = inspect.signature(_close_merged_lanes_safe)
        except (TypeError, ValueError):
            pass
        else:
            if _accepts_kwarg(close_sig, "expected_workspace_root") and _accepts_kwarg(close_sig, "expected_db_path"):
                expected_primary, expected_db = authority
                close_kwargs = {"expected_workspace_root": expected_primary, "expected_db_path": expected_db}
    _close_merged_lanes_safe(repo, **close_kwargs)
    # The native CLI uses the same primary workspace for dispatcher evidence.
    # Keep merge discovery and registry cwd protection anchored at the invocation.
    started = time.monotonic()
    if _on_main_thread():
        _RUN_STATE["phase"] = "review_stage_reap"
        review = _reap_review_stage_safe(
            runtime.workspace_root,
            deadline=started + _ROWLESS_REAP_TIMEOUT_S / 2,
            current_worktree=repo,
            current_branch=branch,
        )
        # Only the installed hook entry owns a detached continuation.
        if __name__ == "__main__" and review[0]:
            _RUN_STATE["phase"] = "review_stage_reap_wake"
            _wake_review_sweep_safe(
                runtime.workspace_root, result=review[1], deadline=started + _ROWLESS_REAP_TIMEOUT_S
            )
    _RUN_STATE["phase"] = "rowless_registry_reap"
    rowless_deadline = started + _ROWLESS_REAP_TIMEOUT_S
    rowless_kwargs = {}
    try:
        if _accepts_kwarg(inspect.signature(_reap_rowless_registry_safe), "current_branch"):
            rowless_kwargs["current_branch"] = branch
    except (TypeError, ValueError):
        pass
    _reap_rowless_registry_safe(
        runtime.workspace_root, deadline=rowless_deadline, current_worktree=repo, **rowless_kwargs
    )
    _RUN_STATE["phase"] = "task_reap"

    # Discovery (list_handoff_rows import/query) and reap run under one broad
    # guard: a DB, import, or git error here must never escape and break the
    # merge — the shell ``|| true`` is a backstop, not the contract. Failures
    # are recorded to the shared sink ([AGT-10]).
    # Track only task_refs this pass *successfully* reaped; purge is scoped
    # to those refs alone (never "all own records" on a clean-looking pass).
    resolved_task_refs: set[str] = set()
    try:
        tips = set(_merged_tips(repo))
        if not tips:
            # No-op pass: nothing was reaped, so this is NOT evidence that any
            # previously recorded failure is resolved. Do not purge here.
            return 0
        for task_ref in _live_task_refs_for_merged_tips(repo, tips):
            try:
                if _reap_scoped(task_ref, integration_ref=branch):
                    # Soft failure recorded; do not mark resolved.
                    continue
                resolved_task_refs.add(task_ref)
            except Exception as exc:  # noqa: BLE001 -- per-task; continue others
                _record_failure(
                    kind="exception",
                    detail=f"{type(exc).__name__}: {exc}",
                    task_ref=task_ref,
                )
                continue
    except Exception as exc:  # noqa: BLE001 -- degrade loudly, never break merge
        _record_failure(kind="exception", detail=f"{type(exc).__name__}: {exc}")
        return 0

    # Purge only records this pass proved resolved. Empty set → no-op
    # (covers zero matching task rows and all-failed passes).
    _RUN_STATE["phase"] = "purge"
    _purge_resolved_hook_failures_safe(resolved_task_refs)
    return 0


def main(argv: list[str] | None = None) -> int:
    # Harness-agnostic interpreter self-heal: re-exec under project .venv so
    # bare ``python3`` (no workbay_handoff_mcp) does not silent-no-op. Non-fatal
    # if the sibling ``_interp`` helper is unavailable. See scripts/hooks/_interp.py.
    try:
        _ensure_hooks_dir_on_path()
        from _interp import ensure_deps_interpreter

        ensure_deps_interpreter()
    except Exception:  # noqa: BLE001 -- fail open if _interp missing
        pass

    global _RUN_FAILURES
    _RUN_FAILURES = []
    _RUN_STATE.update(phase="startup", signal=None, interrupted=None)
    owner = _on_main_thread()
    saved: dict[str, object] = {}
    restore_needed = restored = False
    first_error: BaseException | None = None

    def _restore_signals() -> None:
        """Converge on the caller's state, even if an earlier step failed."""
        nonlocal restored, first_error
        error: BaseException | None = None
        for signum, handler in saved["handlers"].items():
            try:
                signal.signal(signum, handler)
            except BaseException as exc:  # noqa: BLE001 -- keep restoring
                error = error or exc
        try:
            signal.pthread_sigmask(signal.SIG_SETMASK, saved["mask"])
        except BaseException as exc:  # noqa: BLE001 -- keep restoring
            error = error or exc
        first_error = first_error or error
        restored = error is None

    def _finalize() -> None:
        _RUN_STATE["phase"] = "finalize"
        try:
            if restore_needed:
                signal.pthread_sigmask(signal.SIG_BLOCK, _DEFERRED_SIGNALS)
        finally:
            _finish_run(saved)

    try:
        try:
            if owner:
                # Capture everything before mutating anything; restoring an
                # unchanged piece is safe if a call is interrupted before acting.
                saved["mask"] = signal.pthread_sigmask(signal.SIG_BLOCK, set())
                saved["handlers"] = {sig: signal.getsignal(sig) for sig in _DEFERRED_SIGNALS}
                restore_needed = True
                signal.pthread_sigmask(signal.SIG_BLOCK, _DEFERRED_SIGNALS)
                signal.signal(signal.SIGTERM, _handle_sigterm)
                signal.pthread_sigmask(signal.SIG_SETMASK, saved["mask"])
            else:
                detail = "post_merge_reap degraded_watchdog: off main thread, SIGTERM handler not installed"
                _record_failure(kind="returncode", detail=detail)
                print(f"post-merge-reap: {detail}", file=sys.stderr)
            result = _main_body(argv)
        finally:
            _finalize()
            if restore_needed:
                _restore_signals()
    except BaseException as exc:  # noqa: BLE001 -- re-raise after restoring
        first_error = first_error or exc
    finally:
        # This scope owns both blocks and the entire _finish_run call. A worker
        # can schedule a Python interrupt despite this thread's mask, even at
        # helper entry or between restoration steps. Repeat the idempotent pass
        # if it was interrupted; never delegate our restoration to _finish_run.
        if restore_needed and not restored:
            _restore_signals()
        if first_error is not None:
            raise first_error
    return result


if __name__ == "__main__":
    # Git exports GIT_EXEC_PATH to hooks, and fenced mutations refuse inherited overrides [SECD-05].
    os.environ.pop("GIT_EXEC_PATH", None)
    # Scrub the hook process before interpreter discovery and shared Git probes.
    # Keep this in sync with review_pipeline.checkout_git_env so the hook can
    # bootstrap with a Python that does not yet have the WorkBay package.
    for name in (
        "GIT_DIR",
        "GIT_COMMON_DIR",
        "GIT_WORK_TREE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_INDEX_FILE",
        "GIT_NAMESPACE",
        "GIT_CEILING_DIRECTORIES",
        "GIT_GRAFT_FILE",
        "GIT_IMPLICIT_WORK_TREE",
        "GIT_PREFIX",
        "GIT_QUARANTINE_PATH",
        "GIT_REPLACE_REF_BASE",
        "GIT_SHALLOW_FILE",
    ):
        os.environ.pop(name, None)
    if sys.argv[1:] == [_LANE_CLOSE_CHILD_FLAG]:
        # The parent hook already chose this interpreter; skip its re-exec and signal setup.
        sys.exit(_lane_close_child_main())
    sys.exit(main())
