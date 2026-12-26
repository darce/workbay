"""Singleton codemap reindex runner (implementation note S2).

Acquires the handoff.db reindex lease (fcntl.flock mutual exclusion + generation
fencing [RES-10]), coalesces queued SHAs to the newest, runs
``codebase-memory-mcp cli index_repository`` once against the **live worktree**
(the SHA is a watermark/coalesce key, not a git checkout), and generation-
matched releases with ``lock_fd`` cleanup.

A second concurrent caller exits cleanly when the lease is held
(``status="held"``). That is not an error for coordination — the live holder
owns the work — but CLI callers map it to a distinct nonzero exit so
automation does not treat "deferred" as "indexed now" ([AGT-21]).

After a successful index or a deterministic failure, drains newer requests. The
no-progress budget (``MAX_DRAIN_ITERATIONS``) resets when an iteration shrinks
the queue; a queue that only grows or stalls under sustained traffic surfaces
as ``status="pending_remaining"`` (not ``ok``) so operators can tell full
drain from giving up with work left ([AGT-10], [OBS-08]).
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import shutil
import signal
import sqlite3
import stat
import subprocess
import time
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryFile
from typing import Any, Callable, Iterator, Sequence

from workbay_handoff_mcp.codemap_freshness_receipt import (
    RECEIPT_NAME,
    _git_directory,
    head_fingerprint,
    is_deterministic_reason,
    read_receipt,
    read_retry_suppression,
    write_receipt,
)
from workbay_handoff_mcp.codemap_lease import (
    RUNNER_TIMEOUT_SECONDS,
    LeaseUnavailable,
    ReindexRequest,
    acquire_reindex_lease,
    read_reindex_requests,
    release_reindex_lease,
)
from workbay_handoff_mcp.host_resources import has_at_most_8_gib
from workbay_handoff_mcp.shared_schema import connect_handoff_db
from workbay_handoff_mcp.shared_write_context import acquire_flock, blocking_sleep

CODEMAP_CLI_NAME = "codebase-memory-mcp"
# Consecutive drain iterations that do not shrink the queue.
MAX_DRAIN_ITERATIONS = 3
# Absolute safety cap so a thrashing grow/shrink pattern cannot pin the process.
MAX_DRAIN_ABSOLUTE = 32
_LOCK_TIMEOUT_SECONDS = 1.0
_LOCK_POLL_SECONDS = 0.05
_EXECUTION_LOCK_NAME = "workbay-codemap-index.lock"
_JSON_OBJECT_START = re.compile(r"(?m)^[ \t]*(?=\{)")
_REASON_TOKEN = re.compile(r"[a-zA-Z][a-zA-Z0-9_-]{0,127}")

RunFn = Callable[..., subprocess.CompletedProcess[str]]
NowFn = Callable[[], float]
ReleaseFn = Callable[..., bool]
AcquireFn = Callable[..., Any]


@dataclass(frozen=True)
class ReindexRunResult:
    """Typed outcome of one ``run_reindex_once`` attempt. Never raised as an error."""

    status: str
    """One of: ok, held, busy, empty, failed, timeout, fenced, cli_missing, unverified, pending_remaining, retry_suppressed."""

    target_sha: str = ""
    generation: int | None = None
    detail: str = ""
    released: bool | None = None
    remaining_count: int | None = None
    reason: str | None = None
    request_watermark: int | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "status": self.status,
            "target_sha": self.target_sha,
            "generation": self.generation,
            "detail": self.detail,
            "released": self.released,
            "reason": self.reason,
        }
        if self.remaining_count is not None:
            payload["remaining_count"] = self.remaining_count
        return payload


def _resolve_codemap_cli() -> str | None:
    override = (os.environ.get("CODEBASE_MEMORY_MCP") or "").strip()
    if override:
        candidate = Path(override).expanduser()
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate.resolve())
        return None
    found = shutil.which(CODEMAP_CLI_NAME)
    if found:
        return found
    local = Path.home() / ".local" / "bin" / CODEMAP_CLI_NAME
    if local.is_file() and os.access(local, os.X_OK):
        return str(local.resolve())
    return None


def _default_run(
    argv: Sequence[str],
    *,
    timeout: float,
    execution_fd: int | None = None,
) -> subprocess.CompletedProcess[str]:
    # Files keep the child's output usable if the runner dies. The child owns
    # its process group and inherits the execution lock across exec.
    with (
        TemporaryFile(mode="w+t", encoding="utf-8", errors="replace") as out,
        TemporaryFile(mode="w+t", encoding="utf-8", errors="replace") as err,
    ):
        proc = subprocess.Popen(
            list(argv),
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=err,
            start_new_session=True,
            pass_fds=(execution_fd,) if execution_fd is not None else (),
        )
        try:
            proc.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            try:
                proc.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                pass
            raise
        out.seek(0)
        err.seek(0)
        return subprocess.CompletedProcess(list(argv), proc.returncode, out.read(), err.read())


def _index_mode() -> str | None:
    """Select an explicit profile, or leave the indexer's default in effect."""
    override = os.environ.get("WORKBAY_CODEMAP_INDEX_MODE")
    if override in ("full", "moderate"):
        return override
    return "moderate" if has_at_most_8_gib() else None


def _index_argv(repo_path: Path | str, *, cli_path: str | None = None) -> list[str] | None:
    """Build argv for live-tree index_repository.

    Note: the target SHA is never passed to the CLI. Indexing always walks the
    current worktree contents; queued SHAs are watermarks / coalesce keys only.
    """
    resolved = cli_path if cli_path is not None else _resolve_codemap_cli()
    if not resolved:
        return None
    params = {"repo_path": str(repo_path)}
    mode = _index_mode()
    if mode is not None:
        params["mode"] = mode
    body = json.dumps(params, sort_keys=True, separators=(",", ":"))
    return [resolved, "cli", "index_repository", body]


def _read_lease_generation(conn: sqlite3.Connection, repo_instance_id: str) -> int | None:
    """Return the live lease generation, or None if no row."""
    row = conn.execute(
        "SELECT generation FROM codemap_reindex_lease WHERE repo_instance_id = ?",
        (repo_instance_id,),
    ).fetchone()
    return int(row[0]) if row is not None else None


class _ReceiptFenced(Exception):
    """The caller's lease generation has lost publication authority."""


class _LockBusy(Exception):
    """A receipt or graph execution lock outlasted its acquisition deadline."""


@contextmanager
def _exclusive_lock(path: Path) -> Iterator[int]:
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NONBLOCK | os.O_NOFOLLOW, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError(f"expected a regular lock file: {path}")
        deadline = time.monotonic() + _LOCK_TIMEOUT_SECONDS
        while True:
            try:
                acquire_flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise _LockBusy(f"{path.name} busy") from None
                blocking_sleep(min(remaining, _LOCK_POLL_SECONDS))
        yield fd
    finally:
        # Close only. A graph-writing child inherits the same open file
        # description and keeps the flock until it exits.
        os.close(fd)


@contextmanager
def _leased_receipt(
    db_path: Path | str, path: Path, repo_instance_id: str, generation: int
) -> Iterator[dict[str, Any]]:
    """Read and publish under one receipt lock and one SQLite write reservation."""
    with _exclusive_lock(path.with_name(f"{path.name}.lock")):
        with closing(connect_handoff_db(db_path, existing_only=True)) as conn:
            conn.execute("BEGIN IMMEDIATE")
            if _read_lease_generation(conn, repo_instance_id) != generation:
                raise _ReceiptFenced
            # Closing the connection releases the reservation after replacement.
            yield read_receipt(path, strict_io=True)


def _index_error(*streams: str | None) -> tuple[bool, str | None]:
    """Find a CLI error envelope among diagnostic lines on either stream."""
    decoder = json.JSONDecoder()
    found_error = False
    for stream in streams:
        if not stream:
            continue
        end = 0
        for match in _JSON_OBJECT_START.finditer(stream):
            if match.end() < end:
                continue
            try:
                data, end = decoder.raw_decode(stream, match.end())
            except (ValueError, RecursionError):
                continue
            if isinstance(data, dict) and data.get("status") == "error":
                found_error = True
                reason = data.get("reason")
                if isinstance(reason, str) and _REASON_TOKEN.fullmatch(reason):
                    return True, reason
    return found_error, None


def _run_index_subprocess(
    run_fn: RunFn,
    argv: Sequence[str],
    *,
    repo_path: Path,
    target_sha: str,
    generation: int,
    timeout_seconds: float,
    execution_fd: int | None,
) -> tuple[ReindexRunResult, str | None]:
    result = ReindexRunResult(status="failed", target_sha=target_sha, generation=generation)
    before = head_fingerprint(repo_path)
    kwargs = {"execution_fd": execution_fd} if execution_fd is not None else {}
    try:
        completed = run_fn(list(argv), timeout=timeout_seconds, **kwargs)
    except subprocess.TimeoutExpired as exc:
        detail = f"index_repository timed out after {timeout_seconds}s: {exc}"
        return replace(result, status="timeout", detail=detail), None
    except FileNotFoundError as exc:
        return replace(result, status="cli_missing", detail=f"cli disappeared: {exc}"), None
    except OSError as exc:
        return replace(result, detail=f"os_error: {type(exc).__name__}: {exc}"), None
    except Exception as exc:  # noqa: BLE001 — never raise into lifecycle callers
        return replace(result, detail=f"reindex_error: {type(exc).__name__}: {exc}"), None

    returncode = getattr(completed, "returncode", 1)
    cli_error, reason = _index_error(getattr(completed, "stderr", None), getattr(completed, "stdout", None))
    if cli_error or returncode is None or int(returncode) != 0:
        stderr = (getattr(completed, "stderr", None) or "")[:300]
        return replace(result, detail=f"index_repository exit={returncode}: {stderr}", reason=reason), None
    indexed_sha = before[0] if before == head_fingerprint(repo_path) else None
    if indexed_sha is None:
        detail = "index completed with an unreadable or changed worktree HEAD"
        return replace(result, status="unverified", reason="head_unverified", detail=detail), None
    return replace(result, status="ok", detail="reindex complete"), indexed_sha


def _finalize_result(
    result: ReindexRunResult,
    *,
    released: bool | None,
    queue_unreadable: bool = False,
) -> ReindexRunResult:
    """Apply the finally-block release outcome onto the provisional result."""
    if released is None:
        return result
    if released is False:
        # Fenced out: report it. Queue must remain for the reclaiming holder.
        # An unreadable queue is refused by release too; that is not a fence.
        why = "unreadable queue left untouched" if queue_unreadable else "stale generation"
        return replace(
            result,
            status="fenced" if result.status == "ok" else result.status,
            detail=(result.detail + "; " if result.detail else "") + f"release rejected ({why})",
            released=False,
        )
    return replace(result, released=True)


def _with_drain_detail(
    result: ReindexRunResult,
    *,
    drain_iterations: int,
    remaining_count: int | None = None,
) -> ReindexRunResult:
    parts = [result.detail] if result.detail else []
    parts.append(f"drain_iterations={drain_iterations}")
    if remaining_count is not None:
        parts.append(f"remaining_count={remaining_count}")
    detail = "; ".join(p for p in parts if p)
    return replace(
        result,
        detail=detail,
        remaining_count=remaining_count if remaining_count is not None else result.remaining_count,
    )


def eligible_reindex_requests(db_path: Path | str, *, repo_instance_id: str) -> list[ReindexRequest]:
    """Pending requests that remain eligible after deterministic suppression.

    Raises ``LeaseUnavailable`` for an unreadable queue: "nothing eligible"
    must not stand in for "cannot tell" ([SECD-05]).
    """
    pending = read_reindex_requests(db_path, repo_instance_id=repo_instance_id, strict=True)
    if not pending:
        return []
    path = Path(db_path).parent / RECEIPT_NAME
    failures = read_retry_suppression(path, read_receipt(path, strict_io=True))
    return [req for req in pending if req.sha and (repo_instance_id, req.sha) not in failures]


def _index_leased_target(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    repo_path: Path,
    targets: list[str],
    generation: int,
    run_fn: RunFn,
    cli_path: str | None,
    timeout_seconds: float,
) -> ReindexRunResult:
    receipt_path = Path(db_path).parent / RECEIPT_NAME
    target_sha = targets[0]
    result = ReindexRunResult(status="in_progress", target_sha=target_sha, generation=generation)
    try:
        argv = _index_argv(repo_path, cli_path=cli_path)

        with ExitStack() as locks:
            execution_fd = None
            if argv is None:
                result = replace(result, status="cli_missing", detail=f"{CODEMAP_CLI_NAME} not on PATH")
            elif run_fn is _default_run:
                try:
                    git_dir = _git_directory(repo_path)
                except (OSError, ValueError):
                    result = replace(
                        result, status="unverified", reason="head_unverified", detail="worktree Git directory unavailable"
                    )
                else:
                    # Anchor graph writes to the indexed worktree, even with
                    # different lease DBs. The CLI inherits this lock across exec.
                    execution_fd = locks.enter_context(_exclusive_lock(git_dir / _EXECUTION_LOCK_NAME))

            # Discovery may outlive the lease. Fence each replacement under the
            # same SQLite reservation that protects the generation check.
            with _leased_receipt(db_path, receipt_path, repo_instance_id, generation) as previous:
                failures = read_retry_suppression(receipt_path, previous)
                target_sha = next((sha for sha in targets if (repo_instance_id, sha) not in failures), target_sha)
                result = replace(result, target_sha=target_sha)
                reason = failures.get((repo_instance_id, target_sha))
                if reason is not None:
                    return replace(
                        result, status="retry_suppressed", detail="same target already failed deterministically",
                        reason=reason,
                    )
                write_receipt(
                    receipt_path,
                    repo_instance_id=repo_instance_id,
                    repo_root=repo_path,
                    status=result.status,
                    target_sha=target_sha,
                    indexed_sha=None,
                    reason=result.reason,
                    generation=generation,
                    previous=previous,
                    failures=failures,
                )
            if argv is None or result.status != "in_progress":
                return result

            result, indexed_sha = _run_index_subprocess(
                run_fn,
                argv,
                repo_path=repo_path,
                target_sha=target_sha,
                generation=generation,
                timeout_seconds=timeout_seconds,
                execution_fd=execution_fd,
            )

            with _leased_receipt(db_path, receipt_path, repo_instance_id, generation) as previous:
                write_receipt(
                    receipt_path,
                    repo_instance_id=repo_instance_id,
                    repo_root=repo_path,
                    status=result.status,
                    target_sha=target_sha,
                    indexed_sha=indexed_sha,
                    reason=result.reason,
                    generation=generation,
                    previous=previous,
                    failures=read_retry_suppression(receipt_path, previous),
                )
    except _ReceiptFenced:
        return replace(result, status="fenced", detail="lease generation no longer held for receipt")
    except _LockBusy as exc:
        return replace(result, status="busy", reason="lock_busy", detail=str(exc))
    except Exception as exc:  # noqa: BLE001 — retain the queue when receipt publication fails
        detail = "; ".join(filter(None, (result.detail, f"receipt publication failed: {type(exc).__name__}: {exc}")))
        return replace(result, status="failed", detail=detail, reason="receipt_error")
    return result


def _run_reindex_attempt(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    repo_path: Path,
    run_fn: RunFn,
    now_ts: float | None,
    timeout_seconds: float,
    acquire_fn: AcquireFn,
    release_fn: ReleaseFn,
    cli_path: str | None,
    lock_dir: Path | None,
) -> ReindexRunResult:
    """One acquire → index → release cycle. Never raises.

    Calls the frozen lease contract:
    ``acquire_reindex_lease(db_path, *, repo_instance_id, lock_dir=, now_ts=)``
    → ``ReindexLease | None`` with ``lock_fd``;
    ``release_reindex_lease(..., lock_fd=)``.
    """
    hint_sha = ""
    try:
        pending_before = read_reindex_requests(db_path, repo_instance_id=repo_instance_id)
        hint_sha = pending_before[-1].sha if pending_before else ""
        lease = acquire_fn(
            db_path,
            repo_instance_id=repo_instance_id,
            lock_dir=lock_dir,
            now_ts=now_ts,
        )
    except Exception as exc:  # noqa: BLE001
        return ReindexRunResult(
            status="failed",
            target_sha=hint_sha,
            detail=f"acquire_failed: {type(exc).__name__}: {exc}",
            released=False,
        )

    if lease is None:
        return ReindexRunResult(
            status="held",
            target_sha=hint_sha,
            detail="another holder is active",
            released=False,
            request_watermark=pending_before[-1].seq if pending_before else 0,
        )

    # Coercion of lease fields MUST sit inside the try/finally below. A corrupt
    # generation (or lock_fd) that raised between acquire and try used to
    # escape with the flock held and violate "Never raises" ([AGT-10]).
    generation: int | None = None
    lock_fd: int | None = None
    provisional = ReindexRunResult(
        status="failed",
        detail="runner aborted before completion",
    )
    released: bool | None = None
    # Captured after acquire so release can consume exactly what this run saw.
    # Non-ok outcomes pass consumed_shas=None so the queue is fully retained.
    consumed: list[str] | None = None
    watermark: int | None = None
    queue_unreadable = False

    try:
        # Capture raw lock_fd *before* int() so a non-integral value still
        # reaches finally for unlock. Failed ``lock_fd = int(...)`` leaves the
        # prior (raw) binding in place; release then attempts unlock rather
        # than silently passing lock_fd=None ([AGT-10] residual leak).
        lock_fd = lease.lock_fd
        # Prefer lock_fd first so finally can unlock even if generation is bad.
        lock_fd = int(lock_fd) if lock_fd is not None else None
        generation = int(lease.generation)
        provisional = ReindexRunResult(
            status="failed",
            generation=generation,
            detail="runner aborted before completion",
        )
        try:
            pending = read_reindex_requests(db_path, repo_instance_id=repo_instance_id, strict=True)
        except LeaseUnavailable:
            # Unreadable is not empty ([SECD-05]); release leaves the row as is.
            queue_unreadable = True
            raise
        watermark = pending[-1].seq if pending else 0
        # Newest wins. The pre-acquire hint is diagnostic only.
        targets = list(dict.fromkeys(req.sha for req in reversed(pending) if req.sha))

        if not targets:
            provisional = ReindexRunResult(
                status="empty",
                target_sha="",
                generation=generation,
                detail="no eligible queued shas",
            )
            # Release re-reads the queue so pending failures and arrivals after
            # this snapshot remain queued.
            consumed = []
        else:
            provisional = _index_leased_target(
                db_path,
                repo_instance_id=repo_instance_id,
                repo_path=repo_path,
                targets=targets,
                generation=generation,
                cli_path=cli_path,
                run_fn=run_fn,
                timeout_seconds=timeout_seconds,
            )
            if provisional.status == "ok":
                consumed = [req.sha for req in pending]
    except Exception as exc:  # noqa: BLE001 — never raise into lifecycle callers
        provisional = ReindexRunResult(
            status="failed",
            target_sha=provisional.target_sha or hint_sha,
            generation=generation,
            detail=(
                "stored request queue cannot be read; queue left untouched"
                if queue_unreadable
                else f"runner_error: {type(exc).__name__}: {exc}"
            ),
        )
        # Do not claim consumption when the attempt aborted mid-flight.
        consumed = None
    finally:
        # Always release with our generation ([RES-10]). False means fenced —
        # leave the queue alone. consumed_shas=None means "consumed nothing".
        # generation=-1 when coercion failed: release fences the row but still
        # unlocks lock_fd so the flock is not leaked for process lifetime.
        try:
            settlement = {"consumed_through": watermark} if consumed else {}
            released = bool(
                release_fn(
                    db_path,
                    repo_instance_id=repo_instance_id,
                    generation=generation if generation is not None else -1,
                    consumed_shas=consumed,
                    lock_fd=lock_fd,
                    **settlement,
                )
            )
        except Exception as exc:  # noqa: BLE001
            released = False
            provisional = replace(
                provisional,
                detail=(provisional.detail + "; " if provisional.detail else "")
                + f"release_failed: {type(exc).__name__}: {exc}",
            )

    return replace(
        _finalize_result(provisional, released=released, queue_unreadable=queue_unreadable),
        request_watermark=watermark,
    )


def run_reindex_once(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    repo_path: Path | str,
    run: RunFn | None = None,
    now: NowFn | None = None,
    timeout_seconds: float = RUNNER_TIMEOUT_SECONDS,
    acquire: AcquireFn | None = None,
    release: ReleaseFn | None = None,
    cli_path: str | None = None,
    lock_dir: Path | None = None,
) -> ReindexRunResult:
    """Acquire the lease, reindex the newest queued SHA, release, and drain.

    Never raises into the caller. A live holder yields ``status="held"``
    without running the reindex or touching the other holder's lease.
    A fenced release (``release`` returns False) is reported and does
    **not** clear the queue — the reclaiming holder owns it ([RES-10]).

    After a successful index or deterministic failure and a matching lease
    release, re-reads the queue. The no-progress budget (``MAX_DRAIN_ITERATIONS``)
    resets when an iteration shrinks the queue. Exhausting the budget (or
    ``MAX_DRAIN_ABSOLUTE``) with SHAs still queued returns
    ``status="pending_remaining"`` — never ``ok`` — so callers cannot mistake
    a partial drain for full success ([AGT-10], [AGT-21]).

    Indexing is always against the live worktree; the queued SHA is a
    watermark only (see ``_index_argv``).

    The receipt suspends enforcement before indexing and records the outcome
    under the lease. Suppressed retries preserve that receipt.
    """
    run_fn = run or _default_run
    acquire_fn = acquire or acquire_reindex_lease
    release_fn = release or release_reindex_lease
    try:
        repo_path = Path(repo_path).resolve()
        db_path = Path(db_path).resolve()
        now_ts = float(now()) if now is not None else None
        timeout_seconds = float(timeout_seconds)
    except Exception as exc:  # noqa: BLE001 — never raise into lifecycle callers
        return ReindexRunResult(status="failed", detail=f"runner inputs: {type(exc).__name__}: {exc}")

    final: ReindexRunResult | None = None
    last_ok: ReindexRunResult | None = None
    drain_iterations = 0
    no_progress_left = MAX_DRAIN_ITERATIONS
    prev_remaining_len: int | None = None

    while drain_iterations < MAX_DRAIN_ABSOLUTE and no_progress_left > 0:
        drain_iterations += 1
        final = _run_reindex_attempt(
            db_path,
            repo_instance_id=repo_instance_id,
            repo_path=repo_path,
            run_fn=run_fn,
            now_ts=now_ts,
            timeout_seconds=timeout_seconds,
            acquire_fn=acquire_fn,
            release_fn=release_fn,
            cli_path=cli_path,
            lock_dir=lock_dir,
        )
        complete = final.status == "ok" and final.released is True
        deterministic_failure = (
            final.status == "failed" and final.released is True and is_deterministic_reason(final.reason)
        )
        if final.status == "retry_suppressed" or (not complete and not deterministic_failure and last_ok is None):
            return _with_drain_detail(final, drain_iterations=drain_iterations)

        try:
            remaining = eligible_reindex_requests(db_path, repo_instance_id=repo_instance_id)
            remaining_count = len(remaining)
            if not complete and last_ok is not None:
                # Report retained requests after partial success, including
                # suppressed work. Eligibility controls whether we retry.
                remaining_count = len(read_reindex_requests(db_path, repo_instance_id=repo_instance_id, strict=True))
        except Exception as exc:  # noqa: BLE001 — a queue read failure is a typed outcome
            return replace(final, status="failed", detail=f"{final.detail}; queue read failed: {type(exc).__name__}: {exc}")
        if complete:
            last_ok = final
            if not remaining:
                return _with_drain_detail(final, drain_iterations=drain_iterations)
        elif not (deterministic_failure and remaining):
            if last_ok is not None and remaining_count:
                return _with_drain_detail(
                    replace(
                        final,
                        status="pending_remaining",
                        detail=f"deferred_after_success={final.status}; {final.detail}",
                    ),
                    drain_iterations=drain_iterations,
                    remaining_count=remaining_count,
                )
            if last_ok is not None and final.status in {"held", "empty"}:
                final = last_ok
            return _with_drain_detail(final, drain_iterations=drain_iterations)

        cur_len = len(remaining)
        if prev_remaining_len is not None and cur_len < prev_remaining_len:
            # Queue shrank: real progress — reset the no-progress budget.
            no_progress_left = MAX_DRAIN_ITERATIONS
        else:
            no_progress_left -= 1
        prev_remaining_len = cur_len

    assert final is not None
    # A peer can acquire and consume the queue after the last iteration.
    try:
        remaining = eligible_reindex_requests(db_path, repo_instance_id=repo_instance_id)
    except Exception as exc:  # noqa: BLE001 — a queue read failure is a typed outcome
        return replace(final, status="failed", detail=f"{final.detail}; queue read failed: {type(exc).__name__}: {exc}")
    if remaining:
        return _with_drain_detail(
            replace(final, status="pending_remaining"), drain_iterations=drain_iterations, remaining_count=len(remaining)
        )
    return _with_drain_detail(final, drain_iterations=drain_iterations)


__all__ = [
    "CODEMAP_CLI_NAME",
    "MAX_DRAIN_ABSOLUTE",
    "MAX_DRAIN_ITERATIONS",
    "ReindexRunResult",
    "eligible_reindex_requests",
    "run_reindex_once",
]
