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
_CORRUPT_SHA_LOG_BYTE_LIMIT = (_CORRUPT_SHA_LOG_LIMIT + 1) * 4
_MAX_REQUESTED_SHAS = 128
_MAX_SQLITE_INT64 = (1 << 63) - 1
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


def _warn_corrupt_requested_shas(repo_instance_id: str, raw: object) -> None:
    if isinstance(raw, str):
        truncated = (
            raw if len(raw) <= _CORRUPT_SHA_LOG_LIMIT else raw[:_CORRUPT_SHA_LOG_LIMIT] + "..."
        )
    elif isinstance(raw, (bytes, bytearray, memoryview)):
        raw_len = len(raw)
        was_byte_truncated = raw_len > _CORRUPT_SHA_LOG_BYTE_LIMIT
        sample = (
            bytes(raw[:_CORRUPT_SHA_LOG_BYTE_LIMIT])
            if isinstance(raw, memoryview)
            else raw[:_CORRUPT_SHA_LOG_BYTE_LIMIT]
        )
        text = sample.decode("utf-8", errors="replace")
        if len(text) > _CORRUPT_SHA_LOG_LIMIT:
            truncated = text[:_CORRUPT_SHA_LOG_LIMIT] + "..."
        elif was_byte_truncated:
            truncated = text + "..."
        else:
            truncated = text
    else:
        text = repr(raw)
        truncated = (
            text if len(text) <= _CORRUPT_SHA_LOG_LIMIT else text[:_CORRUPT_SHA_LOG_LIMIT] + "..."
        )
    try:
        print(
            "workbay_handoff_mcp.codemap_lease: corrupt requested_shas for "
            f"repo_instance_id={repo_instance_id!r} raw={truncated!r}",
            file=sys.stderr,
        )
    except OSError:
        pass


def _emit_corrupt_warnings(warnings: Sequence[tuple[str, object]]) -> None:
    for repo_instance_id, raw in warnings:
        _warn_corrupt_requested_shas(repo_instance_id, raw)


def _record_or_warn_corrupt(
    repo_instance_id: str,
    raw: object,
    warnings_out: list[tuple[str, object]] | None,
) -> None:
    if warnings_out is not None:
        warnings_out.append((repo_instance_id, raw))
    else:
        _warn_corrupt_requested_shas(repo_instance_id, raw)


def _decode_requested_shas_column(sha_type: object, sha_blob: object) -> object:
    """Decode ``(typeof(requested_shas), CAST(requested_shas AS BLOB))``.

    Only genuine SQLite ``text`` values that decode strictly as UTF-8 become
    ``str``; ``null`` stays ``None``; invalid-UTF-8 ``text`` and non-text
    storage classes remain non-``str`` bytes so ``_parse_requested_shas`` fails
    closed instead of raising ``sqlite3.OperationalError``.
    """
    if sha_type == "null" or sha_blob is None:
        return None
    if sha_type == "text":
        if isinstance(sha_blob, (bytes, bytearray)):
            try:
                return sha_blob.decode("utf-8")
            except UnicodeDecodeError:
                return sha_blob
        if isinstance(sha_blob, memoryview):
            try:
                return bytes(sha_blob).decode("utf-8")
            except UnicodeDecodeError:
                return sha_blob
    return sha_blob


def _parse_requested_shas(
    raw: object,
    *,
    repo_instance_id: str = "?",
    fail_closed: bool = False,
    warnings_out: list[tuple[str, object]] | None = None,
    high_seq_out: list[int] | None = None,
) -> list[ReindexRequest] | None:
    """Parse the queue JSON.

    An entry whose sha is blank names no work: it is skipped, the others keep
    their positions and sequence numbers, and its number still counts toward
    the highest stored sequence appended to ``high_seq_out``. The next write
    drops it. Released versions stored such blanks.

    When ``fail_closed`` is False (read path), corrupt input yields ``[]`` after
    recording/emitting a stderr warning. When True (mutation paths: release
    settlement and request enqueue), corrupt input yields ``None`` so the caller
    leaves the row untouched ([AGT-10], [SECD-05], ra_04).

    Callers holding a SQLite writer lock pass ``warnings_out`` and flush via
    ``_emit_corrupt_warnings`` only after the transaction and connection close
    ([CON-18]).
    """
    if raw is None or (isinstance(raw, str) and raw == ""):
        if fail_closed:
            _record_or_warn_corrupt(repo_instance_id, raw, warnings_out)
            return None
        return []
    try:
        if not isinstance(raw, str):
            raise ValueError("expected JSON string")
        data = json.loads(raw)
        if not isinstance(data, list):
            raise ValueError("expected a queue")
        # A v1 queue was a list of bare SHAs. Its positions are stable until
        # the first write upgrades it, including when a runner has a snapshot.
        if all(isinstance(item, str) for item in data):
            requests: list[ReindexRequest] = []
            for seq, sha in enumerate(data, 1):
                normalized = sha.strip().lower()
                if seq >= _MAX_SQLITE_INT64:
                    raise ValueError("sequence out of range")
                if normalized:
                    requests.append(ReindexRequest(normalized, seq))
            if high_seq_out is not None:
                high_seq_out.append(len(data))
            return requests
        requests = []
        last_seq = 0
        for item in data:
            if (
                not isinstance(item, list)
                or len(item) != 2
                or not isinstance(item[0], str)
                or type(item[1]) is not int
                or item[1] <= last_seq
                or item[1] >= _MAX_SQLITE_INT64
            ):
                raise ValueError("invalid queue entry")
            sha, last_seq = item
            normalized = sha.strip().lower()
            if normalized:
                requests.append(ReindexRequest(normalized, last_seq))
        if high_seq_out is not None:
            high_seq_out.append(last_seq)
        return requests
    except (TypeError, ValueError, RecursionError):
        _record_or_warn_corrupt(repo_instance_id, raw, warnings_out)
        return None if fail_closed else []


def _next_request_seq(conn: sqlite3.Connection, repo_instance_id: str, queued_seq: int) -> int:
    conn.execute(_REQUEST_WATERMARK_DDL)
    row = conn.execute(
        "SELECT last_seq FROM codemap_reindex_request_sequence WHERE repo_instance_id = ?",
        (repo_instance_id,),
    ).fetchone()
    seq = max(queued_seq, int(row["last_seq"]) if row is not None else 0) + 1
    if seq > _MAX_SQLITE_INT64:
        raise LeaseUnavailable(
            f"request sequence overflow for {repo_instance_id}; refusing to exceed SQLite int64"
        )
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


def _safe_close_fd(fd: int) -> None:
    try:
        os.close(fd)
    except OSError:
        pass


def _acquire_flock_into(lock_path: Path, fd_box: list[int | None]) -> bool:
    """Open ``lock_path`` into ``fd_box[0]`` and take LOCK_EX|LOCK_NB.

    Caller must run inside a ``try / except BaseException`` that unwinds
    ``fd_box[0]``. Storing the opened fd directly into ``fd_box[0]`` closes any
    raw-fd return/transfer window between opening/flocking and the caller's
    cleanup handler ([RES-02], [RES-20]).

    Returns True if the exclusive lock was acquired, False if contended.
    Raises ``LeaseUnavailable`` when the lock file cannot be opened or flocked.
    """
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd_box[0] = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o644)
    except OSError as exc:
        raise LeaseUnavailable(f"cannot open codemap reindex lock file {lock_path}: {exc}") from exc
    fd = fd_box[0]
    assert fd is not None
    try:
        # Barrier first: never flock-acquire while SQLite RESERVED is held.
        from .shared_write_context import acquire_flock  # noqa: PLC0415

        acquire_flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        _safe_close_fd(fd)
        fd_box[0] = None
        return False
    except OSError as exc:
        _safe_close_fd(fd)
        fd_box[0] = None
        raise LeaseUnavailable(f"fcntl.flock failed on {lock_path}: {exc}") from exc
    return True


def _unlock_and_close(lock_fd: int | None, *, suppress_errors: bool = False) -> None:
    if lock_fd is None:
        return
    try:
        try:
            from .shared_write_context import acquire_flock  # noqa: PLC0415

            acquire_flock(lock_fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            _safe_close_fd(lock_fd)
    except BaseException:
        if not suppress_errors:
            raise


def _grant_lease_row(
    conn: sqlite3.Connection,
    *,
    repo_instance_id: str,
    now_ts: float,
) -> int:
    """Write the durable grant row; return the new generation.

    On conflict, ``requested_shas`` is intentionally not updated so an existing
    row preserves its exact SQLite storage class and raw bytes (including empty
    TEXT, empty BLOB, non-empty BLOB, or invalid-UTF-8 TEXT).
    """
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
        ) VALUES (?, ?, ?, ?, ?, '', '[]')
        ON CONFLICT(repo_instance_id) DO UPDATE SET
            holder_pid = excluded.holder_pid,
            generation = excluded.generation,
            acquired_at = excluded.acquired_at,
            expires_at = excluded.expires_at,
            target_sha = excluded.target_sha
        """,
        (
            repo_instance_id,
            holder_pid,
            generation,
            acquired_at,
            expires_at,
        ),
    )
    return generation


def _grant_lease_in_db(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    now_ts: float,
) -> int:
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        generation = _grant_lease_row(
            conn,
            repo_instance_id=repo_instance_id,
            now_ts=now_ts,
        )
        conn.execute("COMMIT")
        return generation
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    finally:
        conn.close()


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
    fd_box: list[int | None] = [None]

    # Single flat try/except BaseException scope from _acquire_flock_into
    # through return ReindexLease(...) with no nested try blocks (avoiding
    # CPython 3.12's uncovered inner-try NOP boundary): releases the flock on
    # every non-return exit path including KeyboardInterrupt / CancelledError /
    # SystemExit without any raw-fd transfer window ([RES-02], [RES-20]).
    try:
        if not _acquire_flock_into(lock_path, fd_box):
            return None
        lock_fd = fd_box[0]
        if lock_fd is None:
            return None
        generation = _grant_lease_in_db(
            db_path,
            repo_instance_id=repo_instance_id,
            now_ts=ts,
        )
        return ReindexLease(
            generation=generation,
            repo_instance_id=repo_instance_id,
            lock_fd=lock_fd,
        )
    except BaseException:
        _unlock_and_close(fd_box[0], suppress_errors=True)
        raise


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
    corrupt_warnings: list[tuple[str, object]] = []
    unwinding = False
    try:
        try:
            conn = _connect(db_path)
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT generation, "
                    "typeof(requested_shas) AS sha_type, "
                    "CAST(requested_shas AS BLOB) AS sha_blob "
                    "FROM codemap_reindex_lease WHERE repo_instance_id = ?",
                    (repo_instance_id,),
                ).fetchone()
                if row is None or int(row["generation"]) != int(generation):
                    conn.execute("COMMIT")
                    return False
                raw_requested = _decode_requested_shas_column(row["sha_type"], row["sha_blob"])
                requested = _parse_requested_shas(
                    raw_requested,
                    repo_instance_id=repo_instance_id,
                    fail_closed=True,
                    warnings_out=corrupt_warnings,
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
            except BaseException:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            finally:
                conn.close()
        except BaseException:
            unwinding = True
            raise
        finally:
            _unlock_and_close(lock_fd, suppress_errors=unwinding)
    finally:
        _emit_corrupt_warnings(corrupt_warnings)


def request_reindex(
    db_path: Path | str,
    *,
    repo_instance_id: str,
    sha: str,
) -> None:
    """Queue ``sha`` as the newest request without acquiring the lease.

    Coalesces earlier requests for the same SHA. Works while another process
    holds the lease and uses ``BEGIN IMMEDIATE`` to serialize queue updates.
    Raises ``LeaseUnavailable`` (and leaves the row untouched) when an existing
    row has corrupt ``requested_shas`` ([SECD-05]). Raises ``ValueError`` for a
    blank ``sha`` before the database is opened or the sequence moves ([DATA-14]).
    """
    sha = sha.strip().lower()
    if not sha:
        raise ValueError("request_reindex requires a non-blank sha")
    corrupt_warnings: list[tuple[str, object]] = []
    try:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT typeof(requested_shas) AS sha_type, "
                "CAST(requested_shas AS BLOB) AS sha_blob "
                "FROM codemap_reindex_lease WHERE repo_instance_id = ?",
                (repo_instance_id,),
            ).fetchone()
            high_seq: list[int] = []
            if row is None:
                pending: list[ReindexRequest] = []
            else:
                raw_requested = _decode_requested_shas_column(row["sha_type"], row["sha_blob"])
                parsed = _parse_requested_shas(
                    raw_requested,
                    repo_instance_id=repo_instance_id,
                    fail_closed=True,
                    warnings_out=corrupt_warnings,
                    high_seq_out=high_seq,
                )
                if parsed is None:
                    raise LeaseUnavailable(
                        f"corrupt requested_shas for {repo_instance_id}; refusing to overwrite queue"
                    )
                pending = parsed
            seq = _next_request_seq(conn, repo_instance_id, high_seq[-1] if high_seq else 0)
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
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()
    finally:
        _emit_corrupt_warnings(corrupt_warnings)


def read_requested_shas(db_path: Path | str, *, repo_instance_id: str) -> list[str]:
    """Return the pending SHA queue, oldest first. [] when no row / empty / corrupt."""
    return [req.sha for req in read_reindex_requests(db_path, repo_instance_id=repo_instance_id)]


def read_reindex_requests(
    db_path: Path | str, *, repo_instance_id: str, strict: bool = False
) -> list[ReindexRequest]:
    """Return one snapshot of the pending requests in sequence order.

    A corrupt queue reads as ``[]`` unless ``strict``; then it raises
    ``LeaseUnavailable`` for exactly the rows release refuses to settle, so a
    caller can tell "empty" from "unreadable" ([SECD-05]).
    """
    corrupt_warnings: list[tuple[str, object]] = []
    try:
        conn = _connect(db_path)
        try:
            row = conn.execute(
                "SELECT typeof(requested_shas) AS sha_type, "
                "CAST(requested_shas AS BLOB) AS sha_blob "
                "FROM codemap_reindex_lease WHERE repo_instance_id = ?",
                (repo_instance_id,),
            ).fetchone()
            if row is None:
                return []
            raw_requested = _decode_requested_shas_column(row["sha_type"], row["sha_blob"])
            parsed = _parse_requested_shas(
                raw_requested,
                repo_instance_id=repo_instance_id,
                fail_closed=strict,
                warnings_out=corrupt_warnings,
            )
            if parsed is None:
                raise LeaseUnavailable(
                    f"corrupt requested_shas for {repo_instance_id}; the stored request queue cannot be read"
                )
            return parsed
        finally:
            conn.close()
    finally:
        _emit_corrupt_warnings(corrupt_warnings)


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
    except BaseException:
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
