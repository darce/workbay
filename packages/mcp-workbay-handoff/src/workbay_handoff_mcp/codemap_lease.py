"""Singleton codemap reindex lease (implementation note S1) — flock mutual exclusion.

Coordinates exactly one reindex in flight per repo via an OS advisory lock
(``fcntl.flock`` on a per-``repo_instance_id`` lock file) plus a durable queue
row in ``codemap_reindex_lease``. Generation fencing ([RES-10]) ensures a
paused-then-resumed holder cannot release or complete a lease that a newer
holder owns — an advisory lock does not stop that write race on its own.

Mutual exclusion is single-node only ([DATA-06]): all participants share one
local filesystem. The kernel releases the flock when the holder process dies,
so there is no dead-holder detection, no pid liveness probe, no TTL-based
reclaim for the crash case, and no SIGTERM path. Returning ``None`` from
``acquire_reindex_lease`` means "someone else is indexing" — it is not an error.

On matching release, requests at or below the attempt's sequence watermark
can be consumed. An empty remainder deletes the row, otherwise the row is
rewritten to a holder_pid=0 placeholder so mid-run requests survive.

``LEASE_TTL_SECONDS`` is retained only as a staleness *annotation* for
observability (``expires_at``), never as a correctness mechanism.

``repo_instance_id`` is resolved by callers via
``resolve_repo_instance_id(db_path, repo_path=...)``, which keys on the git
common dir of the explicit ``repo_path``. Resolution fails closed when git
cannot provide a common dir — a workspace-path fallback would split the
singleton across worktrees under load.
"""

from __future__ import annotations

import fcntl
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import NamedTuple

LEASE_TTL_SECONDS = 900
RUNNER_TIMEOUT_SECONDS = 600

_GIT_TIMEOUT_SECONDS = 5
_CORRUPT_SHA_LOG_LIMIT = 200
_MAX_REQUESTED_SHAS = 128
_LOCK_DIR_NAME = ".codemap_reindex_locks"
_SAFE_ID_RE = re.compile(r"[^A-Za-z0-9._-]+")

# Sidecar watermark: generation must stay monotonic after a matching release
# DELETEs the lease row, otherwise a delayed release(gen=N) could clear a later
# holder that re-acquired at gen=N ([RES-10]). One int per repo; does not grow.
_GEN_WATERMARK_DDL = """
CREATE TABLE IF NOT EXISTS codemap_reindex_generation (
    repo_instance_id TEXT PRIMARY KEY,
    last_generation INTEGER NOT NULL
)
"""

_REQUEST_WATERMARK_DDL = """
CREATE TABLE IF NOT EXISTS codemap_reindex_request_sequence (
    repo_instance_id TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL
)
"""


class LeaseUnavailable(Exception):
    """Raised when a lease-related operation cannot proceed safely.

    Contention ("someone else is indexing") is *not* this error — acquire
    returns ``None`` for that case. Use this for fail-closed conditions such as
    unresolved git common dir or unusable lock path.
    """


@dataclass(frozen=True)
class ReindexLease:
    """Handle returned by a successful ``acquire_reindex_lease``."""

    generation: int  # RES-10 fencing token; monotonic, never reused
    repo_instance_id: str
    lock_fd: int  # OS-owned; released by the kernel on process death


class ReindexRequest(NamedTuple):
    sha: str
    seq: int


def _connect(db_path: Path | str) -> sqlite3.Connection:
    # Single owner for authorizer, busy timeout, and statement-cache policy
    # (internal / [ARCH-13]). Factory already sets row_factory=Row and
    # a 30s busy timeout equivalent to the prior bare connect.
    from .shared_schema import _connect_handoff_sqlite

    return _connect_handoff_sqlite(db_path)


def _ensure_gen_watermark(conn: sqlite3.Connection) -> None:
    conn.execute(_GEN_WATERMARK_DDL)


def _next_generation(conn: sqlite3.Connection, repo_instance_id: str) -> int:
    """Allocate the next monotonic generation for ``repo_instance_id`` ([RES-10])."""
    _ensure_gen_watermark(conn)
    row = conn.execute(
        "SELECT last_generation FROM codemap_reindex_generation WHERE repo_instance_id = ?",
        (repo_instance_id,),
    ).fetchone()
    nxt = (int(row["last_generation"]) if row is not None else 0) + 1
    conn.execute(
        """
        INSERT INTO codemap_reindex_generation (repo_instance_id, last_generation)
        VALUES (?, ?)
        ON CONFLICT(repo_instance_id) DO UPDATE SET last_generation = excluded.last_generation
        """,
        (repo_instance_id, nxt),
    )
    return nxt


def _warn_corrupt_requested_shas(repo_instance_id: str, raw: str) -> None:
    truncated = raw if len(raw) <= _CORRUPT_SHA_LOG_LIMIT else raw[:_CORRUPT_SHA_LOG_LIMIT] + "..."
    print(
        "workbay_handoff_mcp.codemap_lease: corrupt requested_shas for "
        f"repo_instance_id={repo_instance_id!r} raw={truncated!r}",
        file=sys.stderr,
    )


def _parse_requested_shas(
    raw: str | None,
    *,
    repo_instance_id: str = "?",
    fail_closed: bool = False,
) -> list[ReindexRequest] | None:
    """Parse the queue JSON.

    When ``fail_closed`` is False (read path), corrupt input yields ``[]`` after
    a stderr warning. When True (release settlement), corrupt input yields
    ``None`` so the caller leaves the row untouched ([AGT-10], ra_04).
    """
    if not raw:
        return []
    try:
        data = json.loads(raw)
        if not isinstance(data, list):
            raise ValueError("expected a queue")
        # A v1 queue was a list of bare SHAs. Its positions are stable until
        # the first write upgrades it, including when a runner has a snapshot.
        if all(isinstance(item, str) for item in data):
            return [ReindexRequest(sha.strip().lower(), seq) for seq, sha in enumerate(data, 1)]
        requests = []
        last_seq = 0
        for item in data:
            if (
                not isinstance(item, list)
                or len(item) != 2
                or not isinstance(item[0], str)
                or type(item[1]) is not int
                or item[1] <= last_seq
            ):
                raise ValueError("invalid queue entry")
            sha, last_seq = item
            requests.append(ReindexRequest(sha.strip().lower(), last_seq))
        return requests
    except (ValueError, RecursionError):
        _warn_corrupt_requested_shas(repo_instance_id, raw)
        return None if fail_closed else []


def _next_request_seq(conn: sqlite3.Connection, repo_instance_id: str, queued_seq: int) -> int:
    conn.execute(_REQUEST_WATERMARK_DDL)
    row = conn.execute(
        "SELECT last_seq FROM codemap_reindex_request_sequence WHERE repo_instance_id = ?",
        (repo_instance_id,),
    ).fetchone()
    seq = max(queued_seq, int(row["last_seq"]) if row is not None else 0) + 1
    conn.execute(
        """
        INSERT INTO codemap_reindex_request_sequence (repo_instance_id, last_seq)
        VALUES (?, ?)
        ON CONFLICT(repo_instance_id) DO UPDATE SET last_seq = excluded.last_seq
        """,
        (repo_instance_id, seq),
    )
    return seq


def _placeholder_update_sql() -> str:
    return """
        UPDATE codemap_reindex_lease
        SET holder_pid = 0,
            generation = 0,
            acquired_at = '0',
            expires_at = '0',
            target_sha = '',
            requested_shas = ?
        WHERE repo_instance_id = ? AND generation = ?
        """


def _default_lock_dir(db_path: Path | str) -> Path:
    return Path(db_path).resolve().parent / _LOCK_DIR_NAME


def _lock_file_path(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    lock_dir: Path | None,
) -> Path:
    base = Path(lock_dir) if lock_dir is not None else _default_lock_dir(db_path)
    safe = _SAFE_ID_RE.sub("_", repo_instance_id).strip("._") or "repo"
    # Cap length so path stays well under common FS limits.
    if len(safe) > 120:
        safe = safe[:120]
    return base / f"{safe}.lock"


def _try_acquire_flock(lock_path: Path) -> int | None:
    """Open ``lock_path`` and take LOCK_EX|LOCK_NB. Return fd, or None if held.

    Raises ``LeaseUnavailable`` when the lock file cannot be created/opened.
    """
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o644)
    except OSError as exc:
        raise LeaseUnavailable(f"cannot open codemap reindex lock file {lock_path}: {exc}") from exc
    try:
        # Barrier first: never flock-acquire while SQLite RESERVED is held.
        from .shared_write_context import acquire_flock  # noqa: PLC0415

        acquire_flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    except OSError as exc:
        os.close(fd)
        raise LeaseUnavailable(f"fcntl.flock failed on {lock_path}: {exc}") from exc
    return fd


def _unlock_and_close(lock_fd: int | None) -> None:
    if lock_fd is None:
        return
    try:
        from .shared_write_context import acquire_flock  # noqa: PLC0415

        acquire_flock(lock_fd, fcntl.LOCK_UN)
    except OSError:
        pass
    try:
        os.close(lock_fd)
    except OSError:
        pass


def _grant_lease_row(
    conn: sqlite3.Connection,
    *,
    repo_instance_id: str,
    now_ts: float,
    preserved_requested: str,
) -> int:
    """Write the durable grant row; return the new generation."""
    generation = _next_generation(conn, repo_instance_id)
    acquired_at = str(now_ts)
    # expires_at is a staleness annotation only — never used for mutual exclusion.
    expires_at = str(now_ts + LEASE_TTL_SECONDS)
    holder_pid = os.getpid()  # diagnostic only; not a liveness input
    conn.execute(
        """
        INSERT INTO codemap_reindex_lease (
            repo_instance_id, holder_pid, generation,
            acquired_at, expires_at, target_sha, requested_shas
        ) VALUES (?, ?, ?, ?, ?, '', ?)
        ON CONFLICT(repo_instance_id) DO UPDATE SET
            holder_pid = excluded.holder_pid,
            generation = excluded.generation,
            acquired_at = excluded.acquired_at,
            expires_at = excluded.expires_at,
            target_sha = excluded.target_sha,
            requested_shas = excluded.requested_shas
        """,
        (
            repo_instance_id,
            holder_pid,
            generation,
            acquired_at,
            expires_at,
            preserved_requested,
        ),
    )
    return generation


def acquire_reindex_lease(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    lock_dir: Path | None = None,
    now_ts: float | None = None,
) -> ReindexLease | None:
    """Return a lease, or None when another live process holds it.

    Mutual exclusion is ``fcntl.flock(fd, LOCK_EX | LOCK_NB)`` on a lock file.
    NOT the flock(1) CLI — that is absent on macOS; ``fcntl.flock`` is stdlib and
    works on both macOS and Linux. The kernel releases the lock when the holder
    process dies, so there is NO dead-holder detection, NO pid liveness probe,
    NO TTL-based reclaim for the crash case, and NO SIGTERM path.
    Returning None means 'someone else is indexing' — it is NOT an error.
    """
    ts = float(time.time() if now_ts is None else now_ts)
    lock_path = _lock_file_path(db_path, repo_instance_id=repo_instance_id, lock_dir=lock_dir)
    lock_fd = _try_acquire_flock(lock_path)
    if lock_fd is None:
        return None

    # Release the flock if connect fails; otherwise the exclusive lock is
    # stranded for the life of this process and later acquires return None.
    try:
        conn = _connect(db_path)
    except BaseException:
        _unlock_and_close(lock_fd)
        raise

    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT requested_shas FROM codemap_reindex_lease WHERE repo_instance_id = ?",
            (repo_instance_id,),
        ).fetchone()
        preserved = str(row["requested_shas"] or "[]") if row is not None else "[]"
        generation = _grant_lease_row(
            conn,
            repo_instance_id=repo_instance_id,
            now_ts=ts,
            preserved_requested=preserved,
        )
        conn.execute("COMMIT")
        return ReindexLease(
            generation=generation,
            repo_instance_id=repo_instance_id,
            lock_fd=lock_fd,
        )
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        _unlock_and_close(lock_fd)
        raise
    finally:
        conn.close()


def release_reindex_lease(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    generation: int,
    consumed_shas: Sequence[str] | None = None,
    consumed_through: int | None = None,
    lock_fd: int | None = None,
) -> bool:
    """Release the lease when ``generation`` matches; unlock ``lock_fd``.

    Remove matching ``consumed_shas`` through ``consumed_through`` when supplied.
    An empty remainder deletes the row. Otherwise rewrite to the holder_pid=0
    placeholder so mid-run requests survive. ``consumed_shas=None`` consumes nothing.

    Returns False when fenced (generation mismatch) — caller must then leave
    the queue alone. Also returns False (and leaves the row untouched) when
    ``requested_shas`` is corrupt so settlement cannot silently drop the queue
    ([AGT-10]). Always closes/unlocks ``lock_fd`` when provided.
    """
    try:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT generation, requested_shas FROM codemap_reindex_lease WHERE repo_instance_id = ?",
                (repo_instance_id,),
            ).fetchone()
            if row is None or int(row["generation"]) != int(generation):
                conn.execute("COMMIT")
                return False
            requested = _parse_requested_shas(
                row["requested_shas"],
                repo_instance_id=repo_instance_id,
                fail_closed=True,
            )
            if requested is None:
                # Corrupt queue — leave the row untouched; unlock still happens
                # in finally so a stuck holder process does not wedge forever.
                conn.execute("COMMIT")
                return False
            consumed = {sha.strip().lower() for sha in consumed_shas or ()}
            remaining = [
                req for req in requested
                if req.sha not in consumed or (consumed_through is not None and req.seq > consumed_through)
            ]
            if not remaining:
                conn.execute(
                    "DELETE FROM codemap_reindex_lease WHERE repo_instance_id = ? AND generation = ?",
                    (repo_instance_id, generation),
                )
            else:
                conn.execute(
                    _placeholder_update_sql(),
                    (json.dumps(remaining), repo_instance_id, generation),
                )
            conn.execute("COMMIT")
            return True
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
    finally:
        _unlock_and_close(lock_fd)


def request_reindex(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    sha: str,
) -> None:
    """Queue ``sha`` as the newest request without acquiring the lease.

    Coalesces earlier requests for the same SHA. Works while another process
    holds the lease and uses ``BEGIN IMMEDIATE`` to serialize queue updates.
    """
    sha = sha.strip().lower()
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT requested_shas FROM codemap_reindex_lease WHERE repo_instance_id = ?",
            (repo_instance_id,),
        ).fetchone()
        raw = row["requested_shas"] if row is not None else None
        pending = _parse_requested_shas(raw, repo_instance_id=repo_instance_id) or []
        seq = _next_request_seq(conn, repo_instance_id, pending[-1].seq if pending else 0)
        pending = [request for request in pending if request.sha != sha]
        pending.append(ReindexRequest(sha, seq))
        # Keep the newest requests when arrivals outpace the singleton.
        payload = json.dumps(pending[-_MAX_REQUESTED_SHAS:])
        if row is None:
            # Placeholder row: holder_pid=0 is never a live holder; the flock is
            # the mutual-exclusion gate. generation=0 is not a real fencing token.
            conn.execute(
                """
                INSERT INTO codemap_reindex_lease (
                    repo_instance_id, holder_pid, generation,
                    acquired_at, expires_at, target_sha, requested_shas
                ) VALUES (?, 0, 0, '0', '0', '', ?)
                """,
                (repo_instance_id, payload),
            )
        else:
            conn.execute(
                """
                UPDATE codemap_reindex_lease
                SET requested_shas = ?
                WHERE repo_instance_id = ?
                """,
                (payload, repo_instance_id),
            )
        conn.execute("COMMIT")
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


def read_requested_shas(db_path: Path | str, *, repo_instance_id: str) -> list[str]:
    """Return the pending SHA queue, oldest first. [] when no row / empty / corrupt."""
    return [req.sha for req in read_reindex_requests(db_path, repo_instance_id=repo_instance_id)]


def read_reindex_requests(db_path: Path | str, *, repo_instance_id: str) -> list[ReindexRequest]:
    """Return one snapshot of the pending requests in sequence order."""
    conn = _connect(db_path)
    try:
        row = conn.execute(
            "SELECT requested_shas FROM codemap_reindex_lease WHERE repo_instance_id = ?",
            (repo_instance_id,),
        ).fetchone()
        if row is None:
            return []
        parsed = _parse_requested_shas(row["requested_shas"], repo_instance_id=repo_instance_id)
        return parsed if parsed is not None else []
    finally:
        conn.close()


def _resolve_git_path(repo_path: Path, arg: str) -> Path | None:
    env = dict(os.environ)
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR"):
        env.pop(key, None)
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_path), "rev-parse", arg],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_GIT_TIMEOUT_SECONDS,
            check=False,
            env=env,
        )
    except (FileNotFoundError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0:
        return None
    raw = proc.stdout.strip()
    if not raw:
        return None
    return (repo_path / raw).resolve()


def resolve_reindex_root(path: Path) -> Path | None:
    """Resolve a selected directory to the root of its indexed Git worktree."""
    return _resolve_git_path(path, "--show-toplevel")


def _resolve_git_common_dir(repo_path: Path) -> str | None:
    path = _resolve_git_path(repo_path, "--git-common-dir")
    return str(path) if path is not None else None


def resolve_repo_instance_id(db_path: Path | str, *, repo_path: Path | str) -> str:
    """Resolve (or create) a ``repo_instances`` id for the given ``repo_path``.

    Derives the git common dir from ``repo_path`` via
    ``git rev-parse --git-common-dir``. Fails closed with ``LeaseUnavailable``
    when that resolution fails — never invents a workspace-path instance id
    that would split the singleton across worktrees (ra_02 / [RES-13]).

    SELECTs an existing row for that common dir and INSERTs only if absent,
    all inside a single ``BEGIN IMMEDIATE`` so concurrent first-seen resolvers
    cannot create two ids for one repo.
    """
    root = Path(repo_path).resolve()
    git_common_dir = _resolve_git_common_dir(root)
    if not git_common_dir:
        raise LeaseUnavailable(
            "cannot resolve git common dir for repo_path="
            f"{root}; refusing to invent a workspace-path repo_instance_id "
            "(would split the codemap singleton across worktrees)"
        )
    workspace_root = str(root)
    seen_at = datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")

    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT repo_instance_id FROM repo_instances WHERE git_common_dir = ? "
            "ORDER BY created_at ASC, repo_instance_id ASC LIMIT 1",
            (git_common_dir,),
        ).fetchone()
        if row is None:
            row = conn.execute(
                "SELECT repo_instance_id FROM repo_instances WHERE workspace_root = ? "
                "ORDER BY created_at ASC, repo_instance_id ASC LIMIT 1",
                (workspace_root,),
            ).fetchone()
        if row is not None:
            repo_instance_id = str(row["repo_instance_id"])
            conn.execute(
                """
                UPDATE repo_instances
                SET workspace_root = ?, git_common_dir = ?, last_seen_at = ?
                WHERE repo_instance_id = ?
                """,
                (workspace_root, git_common_dir, seen_at, repo_instance_id),
            )
            conn.execute("COMMIT")
            return repo_instance_id

        repo_instance_id = str(uuid.uuid4())
        conn.execute(
            """
            INSERT INTO repo_instances (
                repo_instance_id, workspace_root, git_common_dir, created_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (repo_instance_id, workspace_root, git_common_dir, seen_at, seen_at),
        )
        conn.execute("COMMIT")
        return repo_instance_id
    except Exception:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


__all__ = [
    "LEASE_TTL_SECONDS",
    "RUNNER_TIMEOUT_SECONDS",
    "ReindexLease",
    "LeaseUnavailable",
    "acquire_reindex_lease",
    "release_reindex_lease",
    "request_reindex",
    "read_requested_shas",
    "read_reindex_requests",
    "resolve_repo_instance_id",
    "resolve_reindex_root",
]
