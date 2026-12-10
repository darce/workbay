"""Sidecar artifact indexing for mcp-workbay-handoff.

Maintains a separate SQLite/FTS5 database (.task-state/mcp-artifacts.db) so
large evidence blobs can be stored and later retrieved by scoped full-text
search without polluting the handoff snapshot or prompt context.
"""

from __future__ import annotations

import hashlib
import json as _json
import re
import sqlite3
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Literal, TypedDict, cast

_FTS5_AVAILABLE: bool | None = None

# RES-06 bounded retry for PRAGMA journal_mode=WAL only (artifact factory).
# Same exclusive-access SQLITE_BUSY class as the handoff factory: busy_timeout
# cannot protect journal_mode conversion (FACTORY-JOURNALMODE-RACE-01). Probe
# cold waits were 8-23ms; delays escalate 5..40ms over 6 attempts (PERF-16).
# RES-01 licenses retry (converges to WAL). RES-02: lock errors only. CARD-07:
# re-raise after ceiling. No read-then-write guard (CON-11 / CON-05).
_ARTIFACT_JOURNAL_MODE_WAL_MAX_ATTEMPTS = 6
_ARTIFACT_JOURNAL_MODE_WAL_RETRY_DELAYS_MS: tuple[int, ...] = (5, 10, 20, 40, 40)
_ARTIFACT_JOURNAL_MODE_RETRYABLE_CODES = frozenset(
    {
        getattr(sqlite3, "SQLITE_BUSY", 5),
        getattr(sqlite3, "SQLITE_LOCKED", 6),
    }
)
_ARTIFACT_SQLITE_BUSY_TIMEOUT_MS = 5000


def _is_artifact_journal_mode_lock_error(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    code = getattr(exc, "sqlite_errorcode", None)
    if code is not None:
        return int(code) in _ARTIFACT_JOURNAL_MODE_RETRYABLE_CODES
    message = str(exc).lower()
    return "database is locked" in message or "database is busy" in message


def _apply_artifact_journal_mode_wal(conn: sqlite3.Connection) -> None:
    """Issue ``PRAGMA journal_mode=WAL`` with RES-06 bounded lock retry.

    Single enforcement point for the artifact factory ([ARCH-13]).
    """
    last_exc: BaseException | None = None
    for attempt in range(_ARTIFACT_JOURNAL_MODE_WAL_MAX_ATTEMPTS):
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            return
        except sqlite3.OperationalError as exc:
            if not _is_artifact_journal_mode_lock_error(exc):
                raise
            last_exc = exc
            if attempt + 1 >= _ARTIFACT_JOURNAL_MODE_WAL_MAX_ATTEMPTS:
                break
            delay_ms = _ARTIFACT_JOURNAL_MODE_WAL_RETRY_DELAYS_MS[
                min(attempt, len(_ARTIFACT_JOURNAL_MODE_WAL_RETRY_DELAYS_MS) - 1)
            ]
            delay = delay_ms / 1000.0
            if isinstance(conn, _DeadlineConnection):
                delay = min(delay, conn.remaining_ms() / 1000)
            time.sleep(delay)
    assert last_exc is not None
    raise last_exc


class ArtifactChunk(TypedDict):
    chunk_order: int
    title: str
    body: str


class ArtifactSource(TypedDict, total=False):
    """Typed shape of an artifact source record (returned by get_artifact_source / list_artifact_sources)."""

    id: int
    task_ref: str
    lane_id: str | None
    app_root: str | None
    source_kind: str
    source_label: str
    content_type: str
    content_hash: str
    metadata_json: str | None
    summary: str | None
    created_at: str
    updated_at: str
    # Fields added by get_artifact_source (not present in list_artifact_sources rows)
    metadata: dict | None
    chunk_count: int
    chunks: list[ArtifactChunk]


class ArtifactSearchResult(TypedDict):
    """Typed shape of a single FTS search hit (returned by search_artifacts)."""

    source_id: int
    source_label: str
    source_summary: str
    task_ref: str
    lane_id: str | None
    app_root: str | None
    source_kind: str
    content_type: str
    title: str
    snippet: str
    rank: float


ArtifactSearchEmptyReason = Literal[
    "no_match",
    "no_query",
    "corpus_empty",
    "scope_excluded_all",
    "query_over_constrained",
]


class ArtifactSearchOutcome(TypedDict):
    """Typed result of an artifact search, including diagnostics for misses."""

    hits: list[ArtifactSearchResult]
    match_query: str | None
    empty_reason: ArtifactSearchEmptyReason | None
    corpus_chunks: int
    scoped_chunks: int


class ArtifactUpsertResult(TypedDict):
    """Typed shape of the result returned by upsert_source."""

    source_id: int
    source_label: str
    was_updated: bool
    chunk_count: int


ARTIFACT_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS artifact_sources (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    task_ref      TEXT NOT NULL,
    lane_id       TEXT,
    app_root      TEXT,
    source_kind   TEXT NOT NULL,
    source_label  TEXT NOT NULL,
    content_type  TEXT NOT NULL,
    content_hash  TEXT NOT NULL,
    metadata_json TEXT,
    summary       TEXT,
    created_at    TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at    TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(task_ref, lane_id, source_kind, source_label)
);

CREATE VIRTUAL TABLE IF NOT EXISTS artifact_chunks_fts USING fts5(
    title,
    body,
    source_id    UNINDEXED,
    task_ref     UNINDEXED,
    lane_id      UNINDEXED,
    app_root     UNINDEXED,
    source_kind  UNINDEXED,
    content_type UNINDEXED,
    tokenize='porter unicode61'
);

-- source_id is UNINDEXED in the FTS5 table, so ``WHERE source_id = ?`` walks
-- every chunk in the sidecar. Each source records the FTS rowid span its
-- chunks were inserted into; FTS5 honours rowid range bounds, so chunk
-- lookups/deletes stay proportional to the source, not the corpus.
-- first_rowid/last_rowid are NULL when the source has no chunks. content_hash
-- is the source hash the span was written for: writers that predate the span
-- index rewrite chunks and content_hash without touching this table, so a
-- span is trusted only while it matches artifact_sources.content_hash and its
-- end rows still belong to the source. Otherwise the source is "legacy".
CREATE TABLE IF NOT EXISTS artifact_chunk_spans (
    source_id    INTEGER PRIMARY KEY,
    first_rowid  INTEGER,
    last_rowid   INTEGER,
    content_hash TEXT
);

-- Sources whose superseded chunks could not be located without a corpus scan
-- (legacy or stale span) inside a deadline-bound write. Their chunks outside
-- the source's valid span (all of them once the source is deleted) are
-- garbage, hidden from search and deleted by the unbounded reclaimer.
CREATE TABLE IF NOT EXISTS artifact_chunk_reclaims (
    source_id INTEGER PRIMARY KEY
);

-- Sources whose span may be missing or stale ([PERF-06] steady-state exit).
-- Triggers run for every writer, including builds that predate spans, so a
-- source row inserted or re-hashed without a matching span write stays
-- listed here until a span is recorded for it or the unbounded reclaimer
-- backfills it. An empty table plus an empty reclaim queue lets the
-- reclaimer return after two EXISTS probes instead of scanning sources.
CREATE TABLE IF NOT EXISTS artifact_chunk_span_dirty (
    source_id INTEGER PRIMARY KEY
);

-- NOT EXISTS guards instead of OR IGNORE: a conflict clause on the statement
-- that fires a trigger overrides the trigger's own clause.
CREATE TRIGGER IF NOT EXISTS artifact_sources_span_dirty_insert
AFTER INSERT ON artifact_sources
BEGIN
    INSERT INTO artifact_chunk_span_dirty (source_id)
    SELECT NEW.id WHERE NOT EXISTS (SELECT 1 FROM artifact_chunk_span_dirty WHERE source_id = NEW.id);
END;

CREATE TRIGGER IF NOT EXISTS artifact_sources_span_dirty_rehash
AFTER UPDATE OF content_hash ON artifact_sources
BEGIN
    INSERT INTO artifact_chunk_span_dirty (source_id)
    SELECT NEW.id WHERE NOT EXISTS (SELECT 1 FROM artifact_chunk_span_dirty WHERE source_id = NEW.id);
END;

CREATE TRIGGER IF NOT EXISTS artifact_sources_span_dirty_delete
AFTER DELETE ON artifact_sources
BEGIN
    DELETE FROM artifact_chunk_span_dirty WHERE source_id = OLD.id;
    DELETE FROM artifact_chunk_spans WHERE source_id = OLD.id;
END;
"""

_ARTIFACT_SCHEMA_TABLES: tuple[str, ...] = (
    "artifact_sources",
    "artifact_chunks_fts",
    "artifact_chunk_spans",
    "artifact_chunk_reclaims",
    "artifact_chunk_span_dirty",
)

_ARTIFACT_SCHEMA_TRIGGERS: tuple[str, ...] = (
    "artifact_sources_span_dirty_insert",
    "artifact_sources_span_dirty_rehash",
    "artifact_sources_span_dirty_delete",
)


def check_fts5_available(conn: sqlite3.Connection) -> bool:
    """Return True if the connected SQLite build supports FTS5."""
    global _FTS5_AVAILABLE
    if _FTS5_AVAILABLE is not None:
        return _FTS5_AVAILABLE
    try:
        conn.execute("CREATE VIRTUAL TABLE IF NOT EXISTS _fts5_probe USING fts5(body)")
        conn.execute("DROP TABLE IF EXISTS _fts5_probe")
        _FTS5_AVAILABLE = True
    except sqlite3.OperationalError:
        _FTS5_AVAILABLE = False
    return _FTS5_AVAILABLE


def _artifact_schema_bootstrapped(conn: sqlite3.Connection) -> bool:
    expected = (*_ARTIFACT_SCHEMA_TABLES, *_ARTIFACT_SCHEMA_TRIGGERS)
    placeholders = ",".join("?" * len(expected))
    rows = conn.execute(
        f"SELECT name FROM sqlite_master WHERE type IN ('table', 'trigger') AND name IN ({placeholders})",
        expected,
    ).fetchall()
    if {str(row["name"]) for row in rows} != set(expected):
        return False
    return _span_hash_column_present(conn)


def _span_hash_column_present(conn: sqlite3.Connection) -> bool:
    return (
        conn.execute("SELECT 1 FROM pragma_table_info('artifact_chunk_spans') WHERE name = 'content_hash'").fetchone()
        is not None
    )


def _bootstrap_artifact_schema(conn: sqlite3.Connection, *, immediate: bool) -> None:
    """Create missing tables and add span columns missing from an earlier span table.

    ``executescript`` commits any open transaction first, so an ``immediate``
    bootstrap opens its write transaction inside the script (the caller
    commits it); otherwise the seeding statements are committed here.
    """
    conn.executescript(("BEGIN IMMEDIATE;\n" if immediate else "") + ARTIFACT_SCHEMA_SQL)
    if not _span_hash_column_present(conn):
        # Spans without a hash can never validate, so they read as legacy.
        try:
            conn.execute("ALTER TABLE artifact_chunk_spans ADD COLUMN content_hash TEXT")
        except sqlite3.OperationalError as exc:
            if "duplicate column" not in str(exc):  # a concurrent bootstrap added it
                raise
    # Seed the dirty set with sources whose span was already missing or stale
    # before the triggers existed. The triggers are created first, so every
    # later span-less write is caught by them and every earlier one by this
    # snapshot. Idempotent; re-running only re-lists sources that need work.
    conn.execute("DELETE FROM artifact_chunk_spans WHERE source_id NOT IN (SELECT id FROM artifact_sources)")
    conn.execute(
        """
        INSERT INTO artifact_chunk_span_dirty (source_id)
        SELECT s.id FROM artifact_sources s
        LEFT JOIN artifact_chunk_spans p ON p.source_id = s.id
        WHERE (p.source_id IS NULL OR p.content_hash IS NOT s.content_hash)
          AND NOT EXISTS (SELECT 1 FROM artifact_chunk_span_dirty d WHERE d.source_id = s.id)
        """
    )
    if not immediate:
        conn.commit()


class _DeadlineConnection(sqlite3.Connection):
    """Give each statement only the remaining lock and query budget."""

    deadline: float

    def remaining_ms(self) -> int:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("artifact database deadline exceeded")  # noqa: TRY003
        return min(_ARTIFACT_SQLITE_BUSY_TIMEOUT_MS, int(remaining * 1000))

    def _refresh_timeout(self) -> None:
        super().execute(f"PRAGMA busy_timeout={self.remaining_ms()}")

    def execute(self, sql, parameters=()):
        self._refresh_timeout()
        return super().execute(sql, parameters)

    def executemany(self, sql, parameters):
        self._refresh_timeout()
        return super().executemany(sql, parameters)

    def executescript(self, sql_script):
        self._refresh_timeout()
        return super().executescript(sql_script)

    def commit(self):
        self._refresh_timeout()
        return super().commit()


def get_artifact_db_connection(
    artifact_db_path: Path, *, deadline: float | None = None, read_only: bool = False
) -> sqlite3.Connection:
    """Open (or create) the sidecar artifact database, apply the schema, and return the connection.

    The default opener checks FTS5 support and bootstraps the schema. With
    ``read_only``, the sidecar and schema must already exist. A monotonic
    ``deadline`` limits lock waits and interrupts long-running statements.
    """
    if read_only:
        target = artifact_db_path.absolute().as_uri() + "?mode=ro"
    else:
        artifact_db_path.parent.mkdir(parents=True, exist_ok=True)
        target = str(artifact_db_path)
    if deadline is None:
        conn = sqlite3.connect(target, uri=read_only)
    else:
        bounded = sqlite3.connect(target, uri=read_only, timeout=0, factory=_DeadlineConnection)
        bounded.deadline = deadline
        bounded.set_progress_handler(lambda: time.monotonic() >= deadline, 1000)
        conn = bounded
    conn.row_factory = sqlite3.Row
    try:
        if read_only:
            return conn
        # busy_timeout before journal_mode so patience is set early. Ordering
        # does NOT fix the journal_mode race (exclusive-access bypasses the
        # busy handler); RES-06 retry below is the remedy.
        conn.execute(f"PRAGMA busy_timeout={_ARTIFACT_SQLITE_BUSY_TIMEOUT_MS};")
        _apply_artifact_journal_mode_wal(conn)
        # The bounded writer uses the installed schema or lets CREATE
        # VIRTUAL TABLE test FTS5 in the cold-start transaction.
        if deadline is None and not check_fts5_available(conn):
            raise RuntimeError(
                "SQLite FTS5 extension is not available on this system. "
                "mcp-workbay-handoff artifact indexing requires FTS5. "
                "Rebuild SQLite with SQLITE_ENABLE_FTS5 or use a Python distribution "
                "that bundles FTS5 (e.g. system Python on macOS 10.15+ or major Linux distros)."
            )
        if not _artifact_schema_bootstrapped(conn):
            _bootstrap_artifact_schema(conn, immediate=deadline is not None)
            if deadline is not None:
                conn.commit()
    except Exception:
        conn.close()
        raise
    return conn


@contextmanager
def _immediate_write(artifact_db_path: Path, *, deadline: float | None = None) -> Iterator[sqlite3.Connection]:
    """Yield a connection holding the artifact write lock until commit or rollback."""
    conn = get_artifact_db_connection(artifact_db_path, deadline=deadline)
    try:
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            if deadline is not None:
                conn.commit()
    finally:
        conn.close()


@contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """Hold one read snapshot across a span check and the reads it licenses ([CON-11]).

    A span is validated (span row, source hash, end-row owners) in one
    statement and used to bound a chunk read in another. In autocommit each
    statement sees its own snapshot, so a writer committing in between turns a
    validated span into a stale one. A deferred ``BEGIN`` pins the WAL
    snapshot at the first read for every statement until it ends. A caller
    that already holds a transaction (read or write) supplies the snapshot.
    """
    if conn.in_transaction:
        yield conn
        return
    conn.execute("BEGIN")
    try:
        yield conn
    finally:
        if conn.in_transaction:
            conn.rollback()  # read-only: nothing to commit


# ---------------------------------------------------------------------------
# Chunkers
# ---------------------------------------------------------------------------

_FTS5_SPECIAL_RE = re.compile(r"[^\w\s]|[\x00-\x1f\x7f]", re.UNICODE)


def _fts5_query_terms(query: str) -> list[str]:
    cleaned = _FTS5_SPECIAL_RE.sub(" ", query).strip()
    return ['"' + term.replace('"', '""') + '"' for term in cleaned.split() if term]


def _build_fts5_match_query(queries: list[str]) -> str | None:
    """Turn a list of query strings into a single FTS5 MATCH expression.

    Each query string is sanitised and treated as an AND of its individual
    words. Multiple queries are OR-joined so any match wins.
    Words within a single query must all appear in the same chunk (FTS5 AND).
    """
    groups: list[str] = []
    for q in queries:
        # Strip FTS5 metacharacters so callers don't need FTS5 syntax knowledge
        terms = _fts5_query_terms(q)
        if terms:
            groups.append(" ".join(terms))
    if not groups:
        return None
    if len(groups) == 1:
        return groups[0]
    return " OR ".join(f"({group})" for group in groups)


def _build_relaxed_fts5_match_query(queries: list[str]) -> str | None:
    """OR the words of multi-word queries for the empty-result diagnostic probe."""
    terms = [term for query in queries if len(_fts5_query_terms(query)) >= 2 for term in _fts5_query_terms(query)]
    return " OR ".join(dict.fromkeys(terms)) or None


_HEADING_RE = re.compile(r"^(#{1,3})\s+(.+)$", re.MULTILINE)


def chunk_markdown(content: str, source_label: str) -> list[tuple[str, str]]:
    """Split markdown text into (title, body) tuples on H1-H3 headings."""
    positions = [(m.start(), m.group(2).strip()) for m in _HEADING_RE.finditer(content)]
    if not positions:
        stripped = content.strip()
        return [(source_label, stripped)] if stripped else []

    chunks: list[tuple[str, str]] = []

    # Content before the first heading
    first_start = positions[0][0]
    if first_start > 0:
        preamble = content[:first_start].strip()
        if preamble:
            chunks.append((source_label, preamble))

    for i, (start, title) in enumerate(positions):
        end = positions[i + 1][0] if i + 1 < len(positions) else len(content)
        body = content[start:end].strip()
        if body:
            chunks.append((title, body))

    return chunks if chunks else [(source_label, content.strip())]


def chunk_plaintext(content: str, source_label: str, lines_per_chunk: int = 50) -> list[tuple[str, str]]:
    """Split plaintext into (title, body) chunks of up to *lines_per_chunk* lines."""
    lines = content.splitlines()
    if not lines:
        return []

    total_parts = max(1, (len(lines) + lines_per_chunk - 1) // lines_per_chunk)
    chunks: list[tuple[str, str]] = []
    for idx in range(0, len(lines), lines_per_chunk):
        group = lines[idx : idx + lines_per_chunk]
        body = "\n".join(group).strip()
        if not body:
            continue
        part_num = idx // lines_per_chunk + 1
        title = f"{source_label} (part {part_num}/{total_parts})" if total_parts > 1 else source_label
        chunks.append((title, body))

    return chunks


def chunk_json(content: str, source_label: str) -> list[tuple[str, str]]:
    """Split JSON into chunks: one per top-level dict key or list item."""
    try:
        data = _json.loads(content)
    except (ValueError, TypeError):
        return chunk_plaintext(content, source_label)

    chunks: list[tuple[str, str]] = []
    if isinstance(data, dict):
        for key, value in data.items():
            body = _json.dumps(value, indent=2, ensure_ascii=False)
            if body:
                chunks.append((f"{source_label}.{key}", body))
    elif isinstance(data, list):
        for i, item in enumerate(data):
            body = _json.dumps(item, indent=2, ensure_ascii=False)
            if body:
                chunks.append((f"{source_label}[{i}]", body))
    else:
        stripped = content.strip()
        if stripped:
            chunks.append((source_label, stripped))

    return chunks if chunks else chunk_plaintext(content, source_label)


def chunk_content(content: str, content_type: str, source_label: str) -> list[tuple[str, str]]:
    """Dispatch to the appropriate chunker based on *content_type*."""
    ct = (content_type or "").lower()
    if "markdown" in ct or ct in ("text/md", "md", "text/markdown"):
        return chunk_markdown(content, source_label)
    if "json" in ct:
        return chunk_json(content, source_label)
    return chunk_plaintext(content, source_label)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _content_hash(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()[:32]


# ---------------------------------------------------------------------------
# Chunk span index (bounded FTS lookups by source)
# ---------------------------------------------------------------------------

_LEGACY_SPAN: Literal["legacy"] = "legacy"


def _chunk_span(conn: sqlite3.Connection, source_id: int) -> tuple[int, int] | None | Literal["legacy"]:
    """Return the validated FTS rowid span of a source's chunks.

    ``None`` means the source is known to have no chunks. ``"legacy"`` means
    no trustworthy span exists and callers must not bound by one: the source
    predates the span index, the sidecar has not been upgraded (read-only),
    or a writer that does not maintain spans rewrote the source after the
    span was recorded (its ``content_hash`` no longer matches, or the span's
    end rows no longer belong to the source).
    """
    try:
        row = conn.execute(
            """
            SELECT p.first_rowid, p.last_rowid, p.content_hash, s.content_hash
            FROM artifact_chunk_spans p JOIN artifact_sources s ON s.id = p.source_id
            WHERE p.source_id = ?
            """,
            [int(source_id)],
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc) and "no such column" not in str(exc):
            raise
        return _LEGACY_SPAN
    if row is None or row[2] is None or row[2] != row[3]:
        return _LEGACY_SPAN
    if row[0] is None or row[1] is None:
        return None
    first, last = int(row[0]), int(row[1])
    # A span is written for one contiguous insert. If an old-version writer
    # re-inserted identical content (same hash), its rows only satisfy both
    # end checks when they landed on exactly this span. Two rowid lookups.
    for rowid in dict.fromkeys((first, last)):
        owner = conn.execute("SELECT source_id FROM artifact_chunks_fts WHERE rowid = ?", [rowid]).fetchone()
        if owner is None or str(owner[0]) != str(source_id):
            return _LEGACY_SPAN
    return first, last


def _chunk_scope(conn: sqlite3.Connection, source_id: int) -> tuple[str, list[object]] | None:
    """Return a WHERE clause + params selecting exactly one source's FTS chunks.

    Returns ``None`` when the source has no chunks. The ``source_id``
    predicate is always kept so a span can never match another source's rows.
    """
    span = _chunk_span(conn, source_id)
    if span is None:
        return None
    if isinstance(span, str):  # _LEGACY_SPAN
        return "source_id = ?", [str(source_id)]
    first, last = span
    return "rowid BETWEEN ? AND ? AND source_id = ?", [first, last, str(source_id)]


def _record_chunk_span(conn: sqlite3.Connection, source_id: int, rowids: list[int], content_hash: str) -> None:
    conn.execute(
        """
        INSERT OR REPLACE INTO artifact_chunk_spans (source_id, first_rowid, last_rowid, content_hash)
        VALUES (?, ?, ?, ?)
        """,
        [int(source_id), min(rowids) if rowids else None, max(rowids) if rowids else None, content_hash],
    )
    # The span now matches the source: undo the trigger's dirty mark.
    conn.execute("DELETE FROM artifact_chunk_span_dirty WHERE source_id = ?", [int(source_id)])


def _delete_chunks_for_sources(conn: sqlite3.Connection, source_ids: list[int]) -> None:
    """Retire the FTS chunks and span rows of ``source_ids`` (caller owns the transaction).

    Must run before the caller changes the sources' ``content_hash``. Chunks
    inside a valid span are deleted by rowid range. A source without a valid
    span is never scanned here: it is queued in ``artifact_chunk_reclaims`` so
    a deadline-bound write stays proportional to the source, and the unbounded
    reclaimer (``reclaim_artifact_chunks``) deletes its superseded chunks.
    """
    for source_id in source_ids:
        span = _chunk_span(conn, source_id)
        if span is None:
            continue
        if isinstance(span, str):  # _LEGACY_SPAN
            conn.execute("INSERT OR IGNORE INTO artifact_chunk_reclaims (source_id) VALUES (?)", [int(source_id)])
            continue
        first, last = span
        conn.execute(
            "DELETE FROM artifact_chunks_fts WHERE rowid BETWEEN ? AND ? AND source_id = ?",
            [first, last, str(source_id)],
        )
    if source_ids:
        placeholders = ",".join("?" * len(source_ids))
        conn.execute(
            f"DELETE FROM artifact_chunk_spans WHERE source_id IN ({placeholders})",
            [int(source_id) for source_id in source_ids],
        )


# Hides chunks queued for reclaim from search: a queued source's chunks are
# live only inside its valid span (a deleted source has none).
_RECLAIMED_CHUNK_FILTER = """NOT EXISTS (
    SELECT 1 FROM artifact_chunk_reclaims r
    WHERE r.source_id = CAST(artifact_chunks_fts.source_id AS INTEGER)
      AND NOT EXISTS (
        SELECT 1 FROM artifact_chunk_spans p JOIN artifact_sources s ON s.id = p.source_id
        WHERE p.source_id = r.source_id AND p.content_hash = s.content_hash
          AND artifact_chunks_fts.rowid BETWEEN p.first_rowid AND p.last_rowid
      )
)"""

_RECLAIM_BATCH = 500


class ArtifactReclaimResult(TypedDict):
    """Work done by one unbounded reclaim pass."""

    reclaimed_sources: int
    deleted_chunks: int
    backfilled_spans: int


def _reclaim_pending(conn: sqlite3.Connection) -> bool:
    """True when queued garbage or possibly missing/stale spans exist (two O(1) EXISTS probes)."""
    row = conn.execute(
        "SELECT EXISTS (SELECT 1 FROM artifact_chunk_reclaims) OR EXISTS (SELECT 1 FROM artifact_chunk_span_dirty)"
    ).fetchone()
    return bool(row[0])


def _reclaim_in(conn: sqlite3.Connection) -> ArtifactReclaimResult:
    """Backfill missing/stale spans and delete queued garbage chunks (caller owns the transaction).

    Returns at once when nothing is queued and no source is marked dirty, so
    the steady state of every unbounded write costs two EXISTS probes rather
    than a scan of ``artifact_sources`` ([PERF-06]). Otherwise unbounded: it
    may scan the FTS corpus, so a deadline-bound caller must own a separate
    transaction it can lose (``reclaim_artifact_chunks_bounded``). Idempotent
    and resumable: work is committed with the caller's transaction or rolled
    back as a whole.
    """
    result: ArtifactReclaimResult = {"reclaimed_sources": 0, "deleted_chunks": 0, "backfilled_spans": 0}
    if not _reclaim_pending(conn):
        return result
    conn.execute("DELETE FROM artifact_chunk_spans WHERE source_id NOT IN (SELECT id FROM artifact_sources)")
    pending = [int(row[0]) for row in conn.execute("SELECT source_id FROM artifact_chunk_reclaims ORDER BY source_id")]
    rebuild: dict[int, str] = {
        int(row[0]): str(row[1])
        for row in conn.execute(
            """
            SELECT s.id, s.content_hash FROM artifact_sources s
            LEFT JOIN artifact_chunk_spans p ON p.source_id = s.id
            WHERE p.source_id IS NULL OR p.content_hash IS NOT s.content_hash
            """
        )
    }
    if not pending and not rebuild:
        # Dirty marks for sources whose spans already validate by hash.
        conn.execute("DELETE FROM artifact_chunk_span_dirty")
        return result

    live_hashes: dict[int, str] = {}
    for start in range(0, len(pending), _RECLAIM_BATCH):
        batch = pending[start : start + _RECLAIM_BATCH]
        placeholders = ",".join("?" * len(batch))
        live_hashes.update(
            (int(row[0]), str(row[1]))
            for row in conn.execute(
                f"SELECT id, content_hash FROM artifact_sources WHERE id IN ({placeholders})", batch
            )
        )
    # Queued source -> span whose chunks stay live (None: none stay live).
    keep: dict[int, tuple[int, int] | None] = {}
    for source_id in pending:
        if source_id not in live_hashes:
            keep[source_id] = None  # deleted source: every chunk is garbage
            continue
        span = _chunk_span(conn, source_id)
        if isinstance(span, str):  # rewritten by a span-less writer since queuing: all chunks current
            rebuild[source_id] = live_hashes[source_id]
        else:
            keep[source_id] = span

    if rebuild:
        bounds = {
            str(row[0]): (int(row[1]), int(row[2]))
            for row in conn.execute(
                "SELECT source_id, min(rowid), max(rowid) FROM artifact_chunks_fts GROUP BY source_id"
            )
        }
        for source_id, content_hash in rebuild.items():
            found = bounds.get(str(source_id))
            _record_chunk_span(conn, source_id, list(found) if found else [], content_hash)
        result["backfilled_spans"] = len(rebuild)

    garbage: list[int] = []
    queued = list(keep)
    for start in range(0, len(queued), _RECLAIM_BATCH):
        batch = [str(source_id) for source_id in queued[start : start + _RECLAIM_BATCH]]
        placeholders = ",".join("?" * len(batch))
        for row in conn.execute(
            f"SELECT rowid, source_id FROM artifact_chunks_fts WHERE source_id IN ({placeholders})", batch
        ):
            live = keep[int(row[1])]
            if live is None or not live[0] <= int(row[0]) <= live[1]:
                garbage.append(int(row[0]))
    conn.executemany("DELETE FROM artifact_chunks_fts WHERE rowid = ?", [(rowid,) for rowid in garbage])
    for start in range(0, len(pending), _RECLAIM_BATCH):
        batch = pending[start : start + _RECLAIM_BATCH]
        placeholders = ",".join("?" * len(batch))
        conn.execute(f"DELETE FROM artifact_chunk_reclaims WHERE source_id IN ({placeholders})", batch)
    # Every source now has a span whose hash matches it (backfilled above or
    # already valid), so the dirty set is settled within this transaction.
    conn.execute("DELETE FROM artifact_chunk_span_dirty")
    result["reclaimed_sources"] = len(pending)
    result["deleted_chunks"] = len(garbage)
    return result


def reclaim_artifact_chunks(*, artifact_db_path: Path) -> ArtifactReclaimResult:
    """Run the unbounded span backfill and garbage-chunk reclaim in one write transaction.

    Unbounded artifact writers run this automatically; it is exposed for
    maintenance of sidecars written only by deadline-bound continuation saves.
    """
    with _immediate_write(artifact_db_path) as conn:
        return _reclaim_in(conn)


ArtifactBoundedReclaimStatus = Literal["idle", "complete", "deferred"]


class ArtifactBoundedReclaimResult(TypedDict):
    """Outcome of one deadline-bound maintenance reclaim attempt."""

    status: ArtifactBoundedReclaimStatus
    reclaimed_sources: int
    deleted_chunks: int
    backfilled_spans: int


def _is_deadline_abort(exc: BaseException) -> bool:
    """True for the ways a deadline-bound connection gives up: budget spent, interrupted, or lock wait expired."""
    if isinstance(exc, TimeoutError):
        return True
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    return "interrupted" in str(exc).lower() or _is_artifact_journal_mode_lock_error(exc)


def reclaim_artifact_chunks_bounded(*, artifact_db_path: Path, deadline: float) -> ArtifactBoundedReclaimResult:
    """Attempt the full reclaim pass within ``deadline`` in its own write transaction ([RES-07]).

    The steady-state reclaimer for sidecars that only deadline-bound writers
    touch (continuation saves queue superseded legacy chunks but never scan).
    The pass is atomic: it either commits completely or, when the deadline,
    an interrupt or a lock wait stops it, rolls back and reports ``deferred``
    so a later attempt (or ``reclaim_artifact_chunks``) resumes from the same
    queue. ``idle`` means nothing was pending (two EXISTS probes). Errors
    other than a deadline abort propagate ([AGT-10]).
    """
    status: ArtifactBoundedReclaimStatus = "idle"
    work: ArtifactReclaimResult = {"reclaimed_sources": 0, "deleted_chunks": 0, "backfilled_spans": 0}
    try:
        with _immediate_write(artifact_db_path, deadline=deadline) as conn:
            if _reclaim_pending(conn):
                work = _reclaim_in(conn)
                status = "complete"
    except Exception as exc:
        if not _is_deadline_abort(exc):
            raise
        status = "deferred"
        work = {"reclaimed_sources": 0, "deleted_chunks": 0, "backfilled_spans": 0}
    return {"status": status, **work}


# ---------------------------------------------------------------------------
# Term extraction
# ---------------------------------------------------------------------------

_STOPWORDS: frozenset[str] = frozenset(
    {
        "a",
        "an",
        "the",
        "and",
        "or",
        "but",
        "in",
        "on",
        "at",
        "to",
        "for",
        "of",
        "with",
        "by",
        "from",
        "up",
        "about",
        "into",
        "through",
        "during",
        "is",
        "are",
        "was",
        "were",
        "be",
        "been",
        "being",
        "have",
        "has",
        "had",
        "do",
        "does",
        "did",
        "will",
        "would",
        "could",
        "should",
        "may",
        "might",
        "must",
        "shall",
        "can",
        "this",
        "that",
        "these",
        "those",
        "its",
        "he",
        "she",
        "they",
        "we",
        "you",
        "me",
        "him",
        "her",
        "us",
        "them",
        "what",
        "which",
        "who",
        "when",
        "where",
        "why",
        "how",
        "all",
        "each",
        "every",
        "both",
        "few",
        "more",
        "most",
        "other",
        "some",
        "such",
        "not",
        "only",
        "same",
        "so",
        "than",
        "too",
        "very",
        "as",
        "if",
        "then",
        "else",
        "while",
        "after",
        "before",
        "since",
        "because",
        "return",
        "def",
        "class",
        "import",
        "none",
        "true",
        "false",
        "self",
        "test",
        "var",
        "let",
        "const",
        "get",
        "set",
    }
)

_WORD_RE: re.Pattern[str] = re.compile(r"\b[a-zA-Z][a-zA-Z0-9_-]{2,}\b")


def get_distinctive_terms(
    *,
    source_id: int,
    artifact_db_path: Path,
    top_n: int = 10,
) -> list[str]:
    """Return the most distinctive terms from an indexed artifact source.

    Extracts top-N words by frequency from the source's FTS5 chunks, after
    filtering stopwords and short tokens.  Useful as suggested retrieval
    queries for freshly indexed artifacts.
    """
    conn = get_artifact_db_connection(artifact_db_path)
    try:
        # One snapshot for the span check and the range read it bounds ([CON-11]).
        with _read_snapshot(conn):
            scope = _chunk_scope(conn, source_id)
            rows = (
                []
                if scope is None
                else conn.execute(
                    f"SELECT title, body FROM artifact_chunks_fts WHERE {scope[0]} ORDER BY rowid", scope[1]
                ).fetchall()
            )
    finally:
        conn.close()

    if not rows:
        return []

    combined = " ".join(f"{r['title']} {r['body']}" for r in rows)
    words = [w.lower() for w in _WORD_RE.findall(combined) if w.lower() not in _STOPWORDS]
    counts = Counter(words)
    return [term for term, _ in counts.most_common(top_n)]


# ---------------------------------------------------------------------------
# Core operations
# ---------------------------------------------------------------------------


def _upsert_source_in(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    lane_id: str | None,
    app_root: str | None,
    source_kind: str,
    source_label: str,
    content_type: str,
    summary: str | None,
    content: str,
    metadata: dict | None = None,
) -> ArtifactUpsertResult:
    """Run ``upsert_source``'s write on the caller's connection.

    The caller owns the transaction: this never begins, commits, rolls back or
    closes it.
    """
    new_hash = _content_hash(content)
    existing = conn.execute(
        """
        SELECT id, content_hash FROM artifact_sources
        WHERE task_ref = ? AND lane_id IS ? AND source_kind = ? AND source_label = ?
        """,
        [task_ref, lane_id, source_kind, source_label],
    ).fetchone()

    if existing and existing["content_hash"] == new_hash:
        scope = _chunk_scope(conn, int(existing["id"]))
        chunk_count = (
            0
            if scope is None
            else int(conn.execute(f"SELECT COUNT(*) FROM artifact_chunks_fts WHERE {scope[0]}", scope[1]).fetchone()[0])
        )
        result: ArtifactUpsertResult = {
            "source_id": existing["id"],
            "source_label": source_label,
            "was_updated": False,
            "chunk_count": chunk_count,
        }
    else:
        metadata_json = _json.dumps(metadata) if metadata else None
        if existing:
            # Retire the old chunks while the span still validates against
            # the old content_hash. A valid span deletes by rowid range; a
            # legacy or stale one is queued for the reclaimer, so this write
            # never scans the corpus (deadline-bound continuation saves).
            _delete_chunks_for_sources(conn, [int(existing["id"])])
            conn.execute(
                """
                UPDATE artifact_sources
                SET content_type = ?, content_hash = ?, metadata_json = ?,
                    summary = ?, updated_at = datetime('now')
                WHERE id = ?
                """,
                [
                    content_type,
                    new_hash,
                    metadata_json,
                    summary,
                    existing["id"],
                ],
            )
            source_id: int = existing["id"]
        else:
            source_id = cast(
                int,
                conn.execute(
                    """
                INSERT INTO artifact_sources
                    (task_ref, lane_id, app_root, source_kind, source_label,
                     content_type, content_hash, metadata_json, summary)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                    [
                        task_ref,
                        lane_id,
                        app_root,
                        source_kind,
                        source_label,
                        content_type,
                        new_hash,
                        metadata_json,
                        summary,
                    ],
                ).lastrowid,
            )

        # A freshly inserted row has a new AUTOINCREMENT id (never reused), so
        # it cannot own chunks yet and needs no delete.
        chunks = chunk_content(content, content_type, source_label)
        rowids: list[int] = []
        for title, body in chunks:
            cursor = conn.execute(
                """
                INSERT INTO artifact_chunks_fts
                    (title, body, source_id, task_ref, lane_id, app_root,
                     source_kind, content_type)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    title,
                    body,
                    str(source_id),
                    task_ref,
                    lane_id or "",
                    app_root or "",
                    source_kind,
                    content_type,
                ],
            )
            rowids.append(int(cast(int, cursor.lastrowid)))
        _record_chunk_span(conn, source_id, rowids, new_hash)
        result = {
            "source_id": source_id,
            "source_label": source_label,
            "was_updated": True,
            "chunk_count": len(chunks),
        }
    return result


def upsert_source(
    *,
    task_ref: str,
    lane_id: str | None,
    app_root: str | None,
    source_kind: str,
    source_label: str,
    content_type: str,
    summary: str | None,
    content: str,
    metadata: dict | None = None,
    artifact_db_path: Path,
) -> ArtifactUpsertResult:
    """Insert or replace an artifact source and re-index its FTS5 chunks.

    If the content hash matches an existing source, the source and its chunks
    are left unchanged (dedupe-on-reindex). Returns a result dict with
    ``source_id``, ``source_label``, ``was_updated``, and ``chunk_count``.
    """
    with _immediate_write(artifact_db_path) as conn:
        result = _upsert_source_in(
            conn,
            task_ref=task_ref,
            lane_id=lane_id,
            app_root=app_root,
            source_kind=source_kind,
            source_label=source_label,
            content_type=content_type,
            summary=summary,
            content=content,
            metadata=metadata,
        )
        # Unbounded writer: settle any deferred chunk work in the same commit.
        _reclaim_in(conn)
    return result


def search_artifacts_outcome(
    *,
    queries: list[str],
    task_ref: str | None = None,
    lane_id: str | None = None,
    app_root: str | None = None,
    source_kind: str | None = None,
    content_type: str | None = None,
    limit: int = 10,
    artifact_db_path: Path,
) -> ArtifactSearchOutcome:
    """Search artifact chunks and return hits plus typed empty diagnostics.

    The relaxed OR query is evaluated only when the compiled AND query has no
    hits, keeping the successful search path to counts plus the primary query.

    ``limit`` is clamped to at least 1 for the underlying fetch so that
    ``empty_reason`` always reflects whether the compiled query actually
    matched anything, never whether the caller asked for zero rows back
    (a non-positive ``limit`` degenerates to "matched, but zero requested"
    rather than corrupting the diagnosis into "no_match"). The caller's
    requested cardinality is still honored on the returned ``hits`` list.
    """
    match_query = _build_fts5_match_query(queries)
    conn = get_artifact_db_connection(artifact_db_path)
    try:
        # Counts, hits and the relaxed probe share one snapshot, so empty_reason
        # is derived from the same corpus the query ran against ([CON-11]).
        with _read_snapshot(conn):
            extra_filters: list[str] = []
            filter_params: list[object] = []

            if task_ref:
                extra_filters.append("task_ref = ?")
                filter_params.append(task_ref)
            if lane_id:
                extra_filters.append("lane_id = ?")
                filter_params.append(lane_id)
            if app_root:
                extra_filters.append("app_root = ?")
                filter_params.append(app_root)
            if source_kind:
                extra_filters.append("source_kind = ?")
                filter_params.append(source_kind)
            if content_type:
                extra_filters.append("content_type = ?")
                filter_params.append(content_type)

            # Chunks queued for reclaim are invisible to the match query, so the
            # diagnostic counts must not see them either: otherwise a corpus or
            # scope holding only superseded chunks reports no_match instead of
            # corpus_empty / scope_excluded_all ([AGT-10]).
            corpus_chunks = int(
                conn.execute(f"SELECT COUNT(*) FROM artifact_chunks_fts WHERE {_RECLAIMED_CHUNK_FILTER}").fetchone()[0]
            )
            scope_where = " AND ".join([*extra_filters, _RECLAIMED_CHUNK_FILTER])
            scoped_chunks = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM artifact_chunks_fts WHERE {scope_where}",
                    filter_params,
                ).fetchone()[0]
            )
            if match_query is None:
                # No usable search term survived sanitization (e.g. queries=[""] or
                # queries=["!!!"]) -- nothing was ever searched, so this is
                # distinct from a compiled query that ran and matched nothing.
                empty_reason: ArtifactSearchEmptyReason = (
                    "corpus_empty" if corpus_chunks == 0 else "scope_excluded_all" if scoped_chunks == 0 else "no_query"
                )
                return {
                    "hits": [],
                    "match_query": None,
                    "empty_reason": empty_reason,
                    "corpus_chunks": corpus_chunks,
                    "scoped_chunks": scoped_chunks,
                }

            where_parts = ["artifact_chunks_fts MATCH ?"]
            where_parts.extend(extra_filters)
            where_parts.append(_RECLAIMED_CHUNK_FILTER)
            where_clause = " AND ".join(where_parts)

            # Fetch with a floor of 1 row so a non-positive caller-requested
            # limit cannot masquerade as "nothing matched" (see docstring). The
            # requested cardinality is applied afterwards, to `results`.
            effective_limit = max(1, limit)
            params: list[object] = [match_query, *filter_params]
            params.append(effective_limit)
            fts_sql = f"""
                SELECT source_id, task_ref, lane_id, app_root, source_kind, content_type, title,
                       snippet(artifact_chunks_fts, 1, '**', '**', '...', 20) AS snippet,
                       rank
                FROM artifact_chunks_fts
                WHERE {where_clause}
                ORDER BY rank
                LIMIT ?
            """
            rows = conn.execute(fts_sql, params).fetchall()
            if not rows:
                if corpus_chunks == 0:
                    empty_reason = "corpus_empty"
                elif scoped_chunks == 0:
                    empty_reason = "scope_excluded_all"
                else:
                    relaxed_query = _build_relaxed_fts5_match_query(queries)
                    relaxed_match = False
                    if relaxed_query is not None:
                        relaxed_where = " AND ".join(
                            ["artifact_chunks_fts MATCH ?", *extra_filters, _RECLAIMED_CHUNK_FILTER]
                        )
                        relaxed_match = (
                            conn.execute(
                                f"SELECT 1 FROM artifact_chunks_fts WHERE {relaxed_where} LIMIT 1",
                                [relaxed_query, *filter_params],
                            ).fetchone()
                            is not None
                        )
                    empty_reason = "query_over_constrained" if relaxed_match else "no_match"
                return {
                    "hits": [],
                    "match_query": match_query,
                    "empty_reason": empty_reason,
                    "corpus_chunks": corpus_chunks,
                    "scoped_chunks": scoped_chunks,
                }

            # Enrich with source_label and summary from the metadata table
            source_ids = list({r["source_id"] for r in rows})
            placeholders = ",".join("?" * len(source_ids))
            source_map: dict[str, dict[str, str | None]] = {
                str(r["id"]): {"source_label": r["source_label"], "summary": r["summary"]}
                for r in conn.execute(
                    f"SELECT id, source_label, summary FROM artifact_sources WHERE id IN ({placeholders})",
                    [int(sid) for sid in source_ids],
                ).fetchall()
            }

            results: list[ArtifactSearchResult] = []
            for r in rows:
                meta = source_map.get(r["source_id"], {})
                results.append(
                    {
                        "source_id": int(r["source_id"]),
                        "source_label": meta.get("source_label") or "",
                        "source_summary": meta.get("summary") or "",
                        "task_ref": r["task_ref"],
                        "lane_id": r["lane_id"] or None,
                        "app_root": r["app_root"] or None,
                        "source_kind": r["source_kind"],
                        "content_type": r["content_type"],
                        "title": r["title"],
                        "snippet": r["snippet"],
                        "rank": r["rank"],
                    }
                )
            return {
                "hits": results[: max(0, limit)],
                "match_query": match_query,
                "empty_reason": None,
                "corpus_chunks": corpus_chunks,
                "scoped_chunks": scoped_chunks,
            }
    finally:
        conn.close()


def search_artifacts(
    *,
    queries: list[str],
    task_ref: str | None = None,
    lane_id: str | None = None,
    app_root: str | None = None,
    source_kind: str | None = None,
    content_type: str | None = None,
    limit: int = 10,
    artifact_db_path: Path,
) -> list[ArtifactSearchResult]:
    """Return artifact hits while preserving the legacy list-only API."""
    return search_artifacts_outcome(
        queries=queries,
        task_ref=task_ref,
        lane_id=lane_id,
        app_root=app_root,
        source_kind=source_kind,
        content_type=content_type,
        limit=limit,
        artifact_db_path=artifact_db_path,
    )["hits"]


def get_artifact_source(
    *,
    source_id: int | None = None,
    task_ref: str | None = None,
    source_label: str | None = None,
    artifact_db_path: Path,
) -> ArtifactSource | None:
    """Return the full artifact source record, or None if not found.

    Lookup priority: *source_id* > (*task_ref* + *source_label*).
    """
    if source_id is None and not (task_ref and source_label):
        return None
    conn = get_artifact_db_connection(artifact_db_path)
    try:
        # The source row, its span and its chunks come from one snapshot, so a
        # concurrent rewrite cannot pair this row with another version's chunks ([CON-11]).
        with _read_snapshot(conn):
            if source_id is not None:
                row = conn.execute("SELECT * FROM artifact_sources WHERE id = ?", [source_id]).fetchone()
            else:
                row = conn.execute(
                    """
                    SELECT * FROM artifact_sources
                    WHERE task_ref = ? AND source_label = ?
                    LIMIT 1
                    """,
                    [task_ref, source_label],
                ).fetchone()
            if row is None:
                return None
            return _source_with_chunks(conn, row)
    finally:
        conn.close()


def _source_with_chunks(conn: sqlite3.Connection, row: sqlite3.Row) -> ArtifactSource:
    result = cast(ArtifactSource, dict(row))
    metadata_json = result.get("metadata_json")
    if isinstance(metadata_json, str) and metadata_json:
        try:
            result["metadata"] = _json.loads(metadata_json)
        except (ValueError, TypeError):
            result["metadata"] = None
    else:
        result["metadata"] = None

    # No-op inside a caller's transaction; otherwise pins the span check and
    # the range read to one snapshot ([CON-11]).
    with _read_snapshot(conn):
        scope = _chunk_scope(conn, int(result["id"]))
        chunk_rows = (
            []
            if scope is None
            else conn.execute(
                f"SELECT rowid, title, body FROM artifact_chunks_fts WHERE {scope[0]} ORDER BY rowid", scope[1]
            ).fetchall()
        )
    result["chunk_count"] = len(chunk_rows)
    result["chunks"] = [
        {"chunk_order": i + 1, "title": row["title"], "body": row["body"]} for i, row in enumerate(chunk_rows)
    ]
    return result


def find_artifact_source(
    *,
    source_kind: str,
    source_label: str,
    artifact_db_path: Path,
) -> ArtifactSource | None:
    """Return the newest source of this kind and label, including its chunks."""
    conn = get_artifact_db_connection(artifact_db_path)
    try:
        row = conn.execute(
            """
            SELECT id FROM artifact_sources
            WHERE source_kind = ? AND source_label = ?
            ORDER BY updated_at DESC, id DESC LIMIT 1
            """,
            [source_kind, source_label],
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        return None
    return get_artifact_source(source_id=int(row["id"]), artifact_db_path=artifact_db_path)


def prune_artifact_sources(
    *,
    task_ref: str,
    lane_id: str | None,
    source_kind: str,
    keep: int,
    artifact_db_path: Path,
    deadline: float | None = None,
) -> int:
    """Keep the newest sources for exactly one task, lane and kind; return deletions.

    With a ``deadline`` the prune stays proportional to the pruned sources:
    chunks of sources without a valid span are queued for the reclaimer
    instead of scanned. Without one, the reclaimer runs in the same commit.
    """
    if keep < 0:
        raise ValueError("keep must be non-negative")
    with _immediate_write(artifact_db_path, deadline=deadline) as conn:
        ids = [
            int(row["id"])
            for row in conn.execute(
                """
                SELECT id FROM artifact_sources
                WHERE task_ref = ? AND lane_id IS ? AND source_kind = ?
                ORDER BY updated_at DESC, id DESC LIMIT -1 OFFSET ?
                """,
                [task_ref, lane_id, source_kind, keep],
            ).fetchall()
        ]
        if not ids:
            return 0
        placeholders = ",".join("?" * len(ids))
        _delete_chunks_for_sources(conn, ids)
        conn.execute(f"DELETE FROM artifact_sources WHERE id IN ({placeholders})", ids)
        if deadline is None:
            _reclaim_in(conn)
        return len(ids)


def list_artifact_sources(
    *,
    task_ref: str | None = None,
    lane_id: str | None = None,
    app_root: str | None = None,
    source_kind: str | None = None,
    limit: int = 50,
    offset: int = 0,
    artifact_db_path: Path,
) -> list[ArtifactSource]:
    """Return a paginated list of artifact sources matching the given filters."""
    conn = get_artifact_db_connection(artifact_db_path)
    try:
        conditions: list[str] = []
        params: list[object] = []
        if task_ref:
            conditions.append("task_ref = ?")
            params.append(task_ref)
        if lane_id:
            conditions.append("lane_id = ?")
            params.append(lane_id)
        if app_root:
            conditions.append("app_root = ?")
            params.append(app_root)
        if source_kind:
            conditions.append("source_kind = ?")
            params.append(source_kind)

        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        params += [limit, offset]
        rows = conn.execute(
            f"SELECT * FROM artifact_sources {where} ORDER BY updated_at DESC LIMIT ? OFFSET ?",
            params,
        ).fetchall()
        return [cast(ArtifactSource, dict(r)) for r in rows]
    finally:
        conn.close()


def purge_artifacts(
    *,
    task_ref: str | None = None,
    lane_id: str | None = None,
    app_root: str | None = None,
    older_than_days: int | None = None,
    artifact_db_path: Path,
) -> dict:
    """Delete artifact sources and their FTS chunks.

    *task_ref*: delete all sources for that task.
    *lane_id*: delete all sources for that lane (e.g. after lane closure).
    *app_root*: delete all sources for that app root.
    *older_than_days*: delete sources whose ``updated_at`` is older than N days.
    Conditions are ANDed when multiple are provided. At least one must be given.
    """
    conditions: list[str] = []
    params: list[object] = []
    if task_ref:
        conditions.append("task_ref = ?")
        params.append(task_ref)
    if lane_id:
        conditions.append("lane_id = ?")
        params.append(lane_id)
    if app_root:
        conditions.append("app_root = ?")
        params.append(app_root)
    if older_than_days is not None:
        conditions.append("updated_at < datetime('now', ?)")
        params.append(f"-{older_than_days} days")
    if not conditions:
        return {"purged_sources": 0, "ok": True}

    # BEGIN IMMEDIATE before reading ids and spans, so a concurrent upsert
    # cannot move a source's chunks between the span read and the delete.
    with _immediate_write(artifact_db_path) as conn:
        where = "WHERE " + " AND ".join(conditions)
        ids = [int(r[0]) for r in conn.execute(f"SELECT id FROM artifact_sources {where}", params).fetchall()]
        if not ids:
            return {"purged_sources": 0, "ok": True}

        id_placeholders = ",".join("?" * len(ids))
        _delete_chunks_for_sources(conn, ids)
        conn.execute(f"DELETE FROM artifact_sources WHERE id IN ({id_placeholders})", ids)
        _reclaim_in(conn)

    return {"purged_sources": len(ids), "ok": True}


def maybe_record_artifact(
    *,
    task_ref: str,
    lane_id: str | None,
    app_root: str | None,
    source_kind: str,
    source_label: str,
    content: str,
    content_type: str,
    summary: str | None,
    artifact_db_path: Path,
    min_bytes: int = 4096,
    min_lines: int = 80,
) -> ArtifactUpsertResult | None:
    """Index *content* only when it meets the configured size thresholds.

    Returns the upsert result dict if indexed, or None if below threshold.
    """
    if len(content.encode("utf-8")) < min_bytes and content.count("\n") < min_lines:
        return None

    return upsert_source(
        task_ref=task_ref,
        lane_id=lane_id,
        app_root=app_root,
        source_kind=source_kind,
        source_label=source_label,
        content_type=content_type,
        summary=summary,
        content=content,
        artifact_db_path=artifact_db_path,
    )
