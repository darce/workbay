"""Bounded serving reconciliation over durable dirty markers and source sweeps."""

from __future__ import annotations

import asyncio
import fcntl
import logging
import math
import os
import sqlite3
import threading
import time
from collections import Counter, deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack, asynccontextmanager, contextmanager
from contextvars import copy_context
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypedDict
from uuid import uuid4

from workbay_handoff_mcp.bounded_call import _mark_abandoned
from workbay_handoff_mcp.config import RuntimeConfig
from workbay_handoff_mcp.runtime import configure_runtime
from workbay_handoff_mcp.shared_schema import (
    _EMBED_DIRTY_PENDING_SQL,
    _get_db_connection,
    _refuse_forbidden_handoff_db_write,
)
from workbay_handoff_mcp.shared_write_context import acquire_flock

from . import health, store
from .provider import OpenAIEmbeddingProvider

if TYPE_CHECKING:
    import numpy as np

_log = logging.getLogger("workbay_handoff_mcp")

# Changed-text marks reach back this far: a write transaction may commit after
# the datetime('now') it stamped into updated_at.
_CHANGED_SINCE_SLACK = "-300 seconds"

PENDING_PROBE_TIMEOUT_SECONDS = 1.0
_HEARTBEAT_INTERVAL_SECONDS = 10.0
_HEARTBEAT_WRITE_SECONDS = 0.1
_ORPHAN_PAGE_ROWS = 512
_PROJECTION_TABLES: tuple[store.ProjectionTable, ...] = ("concept_embeddings", "embed_source_lexical")
_COLD_PROVIDER_REASONS = frozenset({"cold", "sidecar_cold", "loading", "starting", "handoff_busy"})
_PROVIDER_RETRY_REASONS = _COLD_PROVIDER_REASONS | {
    "load_deadline", "unavailable", "sidecar_unavailable", "not_running", "socket_missing", "connection_refused", "api_busy",
    "unresponsive",
}
_TRANSIENT_PROVIDER_REASONS = _PROVIDER_RETRY_REASONS | {"deadline", "embedding_deferred", "api_timeout"}

# Only reconciliation calls take this fence; embed-on-write/backfill and the
# other concept/source writers do not. It bounds inference, not publication.
# A timed-out worker owns its slot until it returns, across fresh cursors.
_INFERENCE_LIMIT = 2
_inflight_lock = threading.Lock()
_inflight: dict[tuple[str, str, str], threading.Thread] = {}


@dataclass
class _Marks:
    """Scan progress for one (kind, model_id), including budget deferrals."""

    created: float
    top: int | None = None  # newest key in the scanned range
    low: int | None = None  # None while top is set: scanned down to the first key
    changed_since: str | None = None


@dataclass
class _CoverageCheckpoint:
    model_id: str
    dim: int
    started_at_ms: int = field(default_factory=health.utc_now_ms)
    scan: store._CoverageScan = field(default_factory=store._CoverageScan)

    @classmethod
    def restore(cls, value: object, model_id: str, dim: int) -> _CoverageCheckpoint | None:
        if not isinstance(value, dict) or (value.get("model_id"), value.get("dim")) != (model_id, dim):
            return None
        started_at_ms, scan = value.get("started_at_ms"), value.get("scan")
        if type(started_at_ms) is not int or started_at_ms < 0 or not isinstance(scan, dict):
            return None
        table_index, after, total, current = (scan.get(key) for key in ("table_index", "after", "total", "current"))
        if not all(type(number) is int for number in (table_index, total, current)):
            return None
        if not 0 <= table_index <= len(store._COVERAGE_SOURCE_TABLES) or not 0 <= current <= total:
            return None
        if after is not None:
            if table_index == len(store._COVERAGE_SOURCE_TABLES):
                return None
            key = store._COVERAGE_SOURCE_TABLES[table_index][1]
            valid_key = type(after) is int and -(1 << 63) <= after < (1 << 63) if key == "id" else isinstance(after, str)
            if not valid_key:
                return None
        return cls(model_id, dim, started_at_ms, store._CoverageScan(table_index, after, total, current))


@dataclass
class ReconciliationCursor:
    """Worker memory for discovery; source rows and vectors decide coverage.

    ``source`` rotates the round-robin start. ``marks`` let a surviving worker
    skip previously scanned INTEGER keys and finding updates, until coverage
    reopens discovery or ``mark_ttl_seconds`` pass. A fresh cursor finds pending rows
    by scanning. ``coverage_checkpoint`` tracks fully measured pages, backed by
    ``embed_health`` when available. Live inference is bounded at process scope.
    """

    source: int = 0
    marks: dict[tuple[str, str], _Marks] = field(default_factory=dict, repr=False)
    mark_ttl_seconds: float = 900.0
    instance_nonce: str = field(default_factory=lambda: uuid4().hex)
    dirty_after: tuple[int, str, str] | None = None
    dirty_failures: set[tuple[str, str, int, int, str]] = field(default_factory=set, repr=False)
    reverse_after: dict[store.ProjectionTable, store.ProjectionKey | None] = field(default_factory=dict, repr=False)
    coverage_checkpoint: _CoverageCheckpoint | None = field(default=None, repr=False)


class ReconciliationCounts(TypedDict):
    status: str
    scanned: int
    stored: int
    failed: int


_Candidate = tuple[object, object, object]


@dataclass
class _Source:
    kind: str
    keyed: bool  # INTEGER recency key: marks apply
    lanes: dict[str, list[Any]]  # lane -> keys as returned, newest first
    queue: deque[_Candidate]
    newest: int | None = None
    since: str | None = None
    done: set[object] = field(default_factory=set)


def _interleave_candidates(lanes: Iterable[Iterable[_Candidate]]) -> deque[_Candidate]:
    pending = [deque(rows) for rows in lanes]
    seen: set[object] = set()
    queue: deque[_Candidate] = deque()
    while any(pending):
        for rows in pending:
            if rows:
                row = rows.popleft()
                if row[0] not in seen:
                    seen.add(row[0])
                    queue.append(row)
    return queue


def _discover(
    conn: sqlite3.Connection,
    target: store.SemanticTarget,
    cursor: ReconciliationCursor,
    limit: int,
    stopped: Callable[[], bool],
) -> list[_Source]:
    """Read every source's candidates, newest first, in one short read snapshot."""
    now = time.monotonic()
    since = conn.execute("SELECT datetime('now', ?)", (_CHANGED_SINCE_SLACK,)).fetchone()[0]
    model_id = target.model_id
    dim = target.dim
    sources: list[_Source] = []
    count = len(store.CONCEPT_BACKFILL_SOURCES)
    for offset in range(count):
        if stopped():
            break
        kind, table, key, _column = store.CONCEPT_BACKFILL_SOURCES[(cursor.source + offset) % count]
        mark = cursor.marks.get((kind, model_id))
        if mark is not None and now - mark.created >= cursor.mark_ttl_seconds:
            del cursor.marks[(kind, model_id)]
            mark = None
        src = _Source(kind, store.RECONCILIATION_RECENCY[table] == key, {}, deque(), since=since)
        found: dict[str, list[_Candidate]] = {}
        if table in store.CHANGED_TEXT_TABLES:
            changed_since = mark.changed_since if mark is not None and mark.changed_since else ""
            found["changed"] = store.reconciliation_candidates(
                conn, kind, model_id, limit=limit, expected_dim=dim, changed_since=changed_since
            )
        if src.keyed:
            src.newest = conn.execute(f"SELECT max({key}) FROM {table}").fetchone()[0]
        if src.keyed and mark is not None and mark.top is not None:
            found["above"] = store.reconciliation_candidates(
                conn, kind, model_id, limit=limit, expected_dim=dim, above=mark.top
            )
            if mark.low is not None:
                found["below"] = store.reconciliation_candidates(
                    conn, kind, model_id, limit=limit, expected_dim=dim, below=mark.low
                )
        else:
            found["all"] = store.reconciliation_candidates(conn, kind, model_id, limit=limit, expected_dim=dim)
        src.lanes = {lane: [row[0] for row in rows] for lane, rows in found.items()}
        # Reserve opportunities for new keys and changed fields before draining
        # either backlog. A candidate returned by both lanes is charged once.
        src.queue = _interleave_candidates(found[lane] for lane in ("above", "all", "changed", "below") if lane in found)
        sources.append(src)
    return sources


def _round_robin(sources: list[_Source]) -> Iterator[tuple[_Source, _Candidate]]:
    """One candidate per source per round, so no source's backlog starves another."""
    while any(src.queue for src in sources):
        for src in sources:
            if src.queue:
                yield src, src.queue.popleft()


def _done_prefix(keys: list[object], done: set[object]) -> int:
    count = 0
    for key in keys:
        if key not in done:
            break
        count += 1
    return count


def _record_marks(cursor: ReconciliationCursor, sources: list[_Source], model_id: str, limit: int) -> None:
    """Extend marks over current, ineligible, or budget-deferred keys."""
    for src in sources:
        mark = cursor.marks.get((src.kind, model_id)) or _Marks(created=time.monotonic())
        changed = src.lanes.get("changed")
        if changed is not None and _done_prefix(changed, src.done) == len(changed) < limit:
            mark.changed_since = src.since
        if src.keyed and "all" in src.lanes:
            keys = src.lanes["all"]
            prefix = _done_prefix(keys, src.done)
            if prefix or not keys:
                mark.top = src.newest
                mark.low = None if prefix == len(keys) < limit else keys[prefix - 1]
        elif src.keyed:
            above = src.lanes["above"]
            if _done_prefix(above, src.done) == len(above) < limit and src.newest is not None:
                mark.top = src.newest
            below = src.lanes.get("below")
            if below is not None:
                prefix = _done_prefix(below, src.done)
                if prefix == len(below) < limit:
                    mark.low = None
                elif prefix:
                    mark.low = below[prefix - 1]
        if mark.top is not None or mark.changed_since is not None:
            cursor.marks[(src.kind, model_id)] = mark


def _isolate_dirty_failure(
    conn: sqlite3.Connection,
    exc: Exception,
    kind: str,
    entity_id: str,
    stopped: Callable[[], bool],
    activity: Counter[str],
    errors: list[str],
) -> bool:
    """Charge one marker's unexpected failure to that marker, not to the pass.

    An exception that escapes the dirty phase aborts every visit at the same
    page, before the provider is attempted, and leaves the outbox stalled
    behind it. Cancellation, deadlines and write locks stay pass-wide: they
    are transient and apply to every marker alike.
    """
    if stopped() or isinstance(exc, TimeoutError) or store._is_sqlite_lock_error(exc):
        return False
    if conn.in_transaction:
        conn.rollback()
    activity["dirty_failed"] += 1
    if not errors:
        errors.append(type(exc).__name__)
        _log.warning("embedding reconciliation deferred dirty marker %s/%s", kind, entity_id, exc_info=exc)
    return True


def _prepare_dirty(
    conn: sqlite3.Connection,
    cursor: ReconciliationCursor,
    target: store.SemanticTarget | None,
    lexical_indexes: frozenset[str],
    limit: int,
    stopped: Callable[[], bool],
    activity: Counter[str],
    *,
    include_recent: bool,
    errors: list[str] | None = None,
) -> tuple[dict[str, list[tuple[int, _Candidate]]], bool]:
    """Do model-free work and collect inference candidates which sweeps can miss.

    A marker that raises is counted as ``dirty_failed`` and skipped, so the
    rest of the page still reaches publication and inference.
    """
    errors = [] if errors is None else errors
    markers = store.pending_dirty_markers(conn, limit=limit, after=cursor.dirty_after)
    if cursor.dirty_after is not None and not markers:
        cursor.dirty_after = None
        markers = store.pending_dirty_markers(conn, limit=limit)
    full = len(markers) == limit
    current_count = 0
    candidates: dict[str, list[tuple[int, _Candidate]]] = {}

    def pages() -> Iterator[tuple[store.DirtyMarker, bool]]:
        yield from ((marker, True) for marker in markers)
        if include_recent and full and not stopped():
            # The head page can be full of backlog by the time new writes
            # arrive. Give recent work a bounded lookup on the same index.
            head_keys = {(marker.kind, marker.entity_id) for marker in markers}
            for marker in store.pending_dirty_markers(conn, limit=limit, newest=True):
                if (marker.kind, marker.entity_id) not in head_keys:
                    yield marker, False

    for marker, from_head in pages():
        if stopped():
            return candidates, False
        if from_head:
            cursor.dirty_after = marker.order_key
        try:
            source = store.read_concept_source(conn, marker.kind, marker.entity_id)
            source_hash = store._concept_hash_or_none(source[1]) if source is not None else None
            current = (
                target is not None
                and source is not None
                and source_hash is not None
                and store.dirty_vector_is_current(conn, marker, source[0], source_hash, target)
            )
            if from_head and (marker.lexical_epoch < marker.epoch or source_hash is None or current):
                _, progressed = store.publish_dirty_concept(
                    conn,
                    marker,
                    source,
                    target=target,
                    lexical_indexes=lexical_indexes,
                    source_hash=source_hash,
                    should_stop=stopped,
                )
                activity["dirty_progress"] += int(progressed)
        except Exception as exc:
            if not _isolate_dirty_failure(conn, exc, marker.kind, marker.entity_id, stopped, activity, errors):
                raise
            continue
        current_count += int(from_head and current)
        if not current and source is not None and source_hash is not None:
            # Keep INTEGER source keys comparable to the ordinary scan lanes.
            _table, key, _column = store.CONCEPT_SOURCES[marker.kind]
            entity_key = store._source_key(key, marker.entity_id)
            candidates.setdefault(marker.kind, []).append((marker.changed_at_ms, (entity_key, *source)))
    if not full:
        cursor.dirty_after = None
    return candidates, full and current_count == limit


def _reusable_census(
    conn: sqlite3.Connection, counters: dict[str, Any], model_id: str, dim: int
) -> dict[str, object] | None:
    if "coverage_cursor" in counters:
        return None
    measured = store._validated_coverage_observation(counters, model_id, dim)
    if (
        not store._census_is_recent(measured.get("measured_at_ms"), health.utc_now_ms())
        or measured["pending"] != 0
        or "invalidated" in measured
        or store._has_dirty_work(conn)
    ):
        return None
    return measured


def _read_coverage(
    conn: sqlite3.Connection, model_id: str, dim: int, stopped: Callable[[], bool], scan: store._CoverageScan
) -> dict[str, object] | None:
    def before_page() -> None:
        if stopped():
            raise TimeoutError("embedding reconciliation coverage budget exhausted")

    conn.set_progress_handler(lambda: int(stopped()), 1000)
    try:
        return scan.measure(
            conn, model_id, expected_dim=dim, batch=store._RECONCILIATION_SOURCE_PAGE_ROWS, before_page=before_page
        )
    finally:
        conn.set_progress_handler(None, 0)


def reconcile_concept_embeddings(
    conn: sqlite3.Connection,
    provider: store.SupportsEmbed | None,
    *,
    max_rows: int = 32,
    max_seconds: float = 120.0,
    cancel: threading.Event | None = None,
    cursor: ReconciliationCursor | None = None,
    row_timeout_seconds: float | None = None,
    _idle: bool = False,
    _visit_dirty: bool = True,
    _warm_provider: Callable[[float], tuple[store.SupportsEmbed | None, str | None]] | None = None,
) -> ReconciliationCounts:
    """Embed at most max_rows pending source fields, publishing one per transaction.

    Dirty markers supply deletion and lexical work independently of inference.
    Ready dirty text gets an inference turn before the ordinary source sweep. Only rows sent to inference are charged
    against ``max_rows``; a row found current costs nothing. Publication reuses
    backfill's classification, truncation, budget isolation and source
    revalidation. The serving worker can warm a provider and use the same dirty
    page in this pass. Caller commits foreign work first. Budgets include discovery,
    warm-up, inference and SQL. Cancellation is checked between phases and before
    publishing a result. Each inference gets at most
    ``row_timeout_seconds`` (default min(30, max_seconds / 4)) and the remaining
    pass time. At most two reconciliation inferences may be live per process,
    including abandoned workers; none can publish from the background.
    """
    if max_rows < 0 or not math.isfinite(max_seconds) or max_seconds < 0:
        raise ValueError("reconciliation budgets must be finite and non-negative")
    if row_timeout_seconds is not None and (not math.isfinite(row_timeout_seconds) or row_timeout_seconds <= 0):
        raise ValueError("row_timeout_seconds must be finite and positive")
    row_timeout = min(30.0, max_seconds / 4) if row_timeout_seconds is None else row_timeout_seconds
    if conn.in_transaction:
        raise RuntimeError("reconciliation refused an open caller transaction")
    cursor = cursor if cursor is not None else ReconciliationCursor()
    heartbeat_deadline = time.monotonic() + max_seconds
    # Leave room to record the outcome of a pass that exhausts its work budget.
    deadline = heartbeat_deadline - min(_HEARTBEAT_WRITE_SECONDS, max_seconds / 10)
    result: ReconciliationCounts = {"status": "bounded", "scanned": 0, "stored": 0, "failed": 0}

    def stopped():
        if cancel is not None and cancel.is_set():
            result["status"] = "cancelled"
            return True
        if time.monotonic() >= deadline:
            result["status"] = "time_budget"
            return True
        return False

    if stopped() or max_rows == 0:
        return result
    disabled = health.embedding_policy_disabled(os.environ)
    desired_revision, configured_model = health.desired_embedding_identity(os.environ)
    # Preparing a dirty page only needs the index identity. The provider is
    # selected and checked after discovery if this pass needs inference.
    target = store.semantic_target(None)
    if target is None and not disabled and provider is not None:
        target = store.semantic_target(provider)
    runtime: health.RuntimeState = "unknown"
    artifact: health.ArtifactState = "unknown"
    served_revision: str | None = None
    provider_error: str | None = None
    model_id = target.model_id if target is not None else None
    dim = target.dim if target is not None else store.EMBEDDING_DIM
    # The configured identity can acknowledge existing vectors without loading a provider.
    if _idle and not disabled and model_id is None and provider is None:
        model_id = configured_model or store.resolve_embedding_model_id()
    outcomes: Counter[str] = Counter()
    coverage: health.CoverageState = "unknown"
    sweep_counts: dict[str, object] | None = None
    progress_at: int | None = None
    sweep_at: int | None = None
    latest_heartbeat = time.monotonic()
    previous_busy = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
    # The sanctioned factory's tracked handle refreshes busy_timeout on every
    # statement. Give this phase its own deadline/cap; the short open budget
    # must not expire while a legitimate long inference is running.
    tracked = hasattr(conn, "_handoff_deadline")
    previous_deadline = getattr(conn, "_handoff_deadline", None)
    previous_cap = getattr(conn, "_handoff_busy_timeout_cap_ms", None)
    if tracked:
        setattr(conn, "_handoff_deadline", deadline)
        setattr(conn, "_handoff_busy_timeout_cap_ms", 100)
    sources: list[_Source] = []
    # Live keys are skipped without using the row budget. Read enough extra
    # candidates to fill that budget even when both registry slots are occupied.
    discovery_limit = max_rows + _INFERENCE_LIMIT
    outbox = False
    durable_health = False
    reverse_complete = False
    coverage_attempted = False
    coverage_snapshot = False
    checkpoint_read = False
    lexical_indexes: frozenset[str] = frozenset()
    transient_reason: str | None = None
    dirty_errors: list[str] = []  # type of the first isolated dirty-marker failure
    unexpected_error: str | None = None  # type of an exception that ended the pass

    def pulse(*, final: bool = False) -> None:
        nonlocal latest_heartbeat, sweep_at
        if not durable_health or (not final and time.monotonic() - latest_heartbeat < _HEARTBEAT_INTERVAL_SECONDS):
            return
        now = health.utc_now_ms()
        policy_disabled = health.embedding_policy_disabled(os.environ)
        error = provider_error or transient_reason
        observed_runtime = runtime
        if runtime == "ready" and isinstance(provider, OpenAIEmbeddingProvider):
            observed_runtime = provider.runtime_observation_state(freshness_window_s=health.DEFAULT_STALE_AFTER_MS / 1000)
        if outcomes["failed"]:
            error = "embedding_failed"
            observed_runtime = "failed"
        elif transient_reason is not None:
            observed_runtime = "cold" if transient_reason in _COLD_PROVIDER_REASONS else "unavailable"
        elif outcomes["deferred"] or outcomes["embedding_deferred"]:
            error = error or ("deferred" if outcomes["deferred"] else "embedding_deferred")
        lexical_error = "lexical_fts_unavailable" if outbox and lexical_indexes != store.LEXICAL_INDEXES else None
        write_deadline = min(heartbeat_deadline if final else deadline, time.monotonic() + _HEARTBEAT_WRITE_SECONDS)
        if tracked:
            setattr(conn, "_handoff_deadline", write_deadline)
        conn.set_progress_handler(lambda: int(time.monotonic() >= write_deadline), 1000)
        try:
            if not tracked:
                conn.execute(f"PRAGMA busy_timeout={max(0, int((write_deadline - time.monotonic()) * 1000))}")
            pending = health.pending_dirty_count(conn) if outbox else None
            with conn:
                if not conn.in_transaction:
                    if coverage_snapshot:
                        raise sqlite3.OperationalError("coverage snapshot ended before its checkpoint")
                    conn.execute("BEGIN IMMEDIATE")
                if final and pending and result["status"] == "complete":
                    result["status"] = "bounded"  # Semantic coverage can finish before lexical acknowledgement.
                error = error or lexical_error
                if final and coverage_attempted and sweep_at is None and result["status"] != "cancelled":
                    error = error or "coverage_unknown"
                if result["status"] == "reconciliation_unavailable":
                    error = error or "reconciliation_unavailable"
                if outcomes["dirty_failed"]:
                    error = error or "dirty_marker_failed"
                if (
                    final and pending and _visit_dirty and progress_at is None
                    and not policy_disabled and result["status"] != "cancelled"
                ):
                    error = error or "dirty_reconciliation_stalled"
                    # Pending work with no provider attempt is not an unobserved runtime:
                    # this worker holds no warmed provider for it.
                    observed_runtime = "cold" if observed_runtime == "unknown" else observed_runtime
                counters: dict[str, object] = {
                    **result, **outcomes, "failed": outcomes["failed"], "model_id": model_id, "dim": dim,
                    "pending_dirty": pending,
                }
                if sweep_counts is not None:
                    counters["sweep_coverage"] = sweep_counts
                if lexical_error is not None:
                    counters["lexical_error"] = lexical_error
                if dirty_errors:
                    counters["dirty_error_type"] = dirty_errors[0]
                if unexpected_error is not None:
                    counters["error_type"] = unexpected_error
                if checkpoint_read:
                    if cursor.coverage_checkpoint is not None:
                        counters["coverage_cursor"] = asdict(cursor.coverage_checkpoint)
                else:
                    _, previous = store._reconcile_health_row(conn)
                    if "coverage_cursor" in previous:
                        counters["coverage_cursor"] = previous["coverage_cursor"]
                health.record_embed_health(
                    conn,
                    owner="reconcile",
                    instance_nonce=cursor.instance_nonce,
                    now_ms=now,
                    last_progress_at_ms=progress_at,
                    last_sweep_at_ms=sweep_at,
                    counters=counters,
                    artifact_state=artifact,
                    runtime_state=observed_runtime,
                    served_revision=served_revision,
                    coverage_state=coverage,
                    query_eligible=(
                        observed_runtime == "ready"
                        and artifact == "verified"
                        and served_revision == desired_revision
                        and coverage != "unknown"
                        and not error
                        and target is not None and target.is_current()
                    ),
                    health_state="disabled" if policy_disabled else None,
                    error_code=error,
                )
        except (sqlite3.Error, TimeoutError):
            if coverage_snapshot:
                cursor.coverage_checkpoint = None
                if sweep_at is not None and result["status"] in {"complete", "bounded"}:
                    result["status"] = "coverage_unknown"
                sweep_at = None
            _log.warning("embedding reconciliation could not record its heartbeat", exc_info=True)
        finally:
            conn.set_progress_handler(None, 0)
            if tracked:
                setattr(conn, "_handoff_deadline", deadline)
        latest_heartbeat = time.monotonic()

    def visit_reverse_page() -> None:
        nonlocal progress_at, reverse_complete
        for table in _PROJECTION_TABLES:
            if stopped():
                return
            if table == "embed_source_lexical" and "embed_source_fts" not in lexical_indexes:
                cursor.reverse_after[table] = None
                continue
            after = cursor.reverse_after.get(table)
            if after is None and table in cursor.reverse_after:
                continue
            cursor.reverse_after[table], deleted = store.clean_projection_orphans(
                conn, table, limit=_ORPHAN_PAGE_ROWS, after=after, should_stop=stopped,
            )
            if deleted:
                outcomes["orphan_deleted"] += deleted
                progress_at = health.utc_now_ms()
        reverse_complete = all(table in cursor.reverse_after for table in _PROJECTION_TABLES) and all(
            after is None for after in cursor.reverse_after.values()
        )

    def measure_coverage() -> None:
        nonlocal coverage, sweep_at, sweep_counts, coverage_attempted, coverage_snapshot, checkpoint_read
        if model_id is None or stopped():
            return
        coverage_attempted = True
        try:
            while outbox and not reverse_complete:
                visit_reverse_page()
                if stopped():
                    return
                pulse()
            # Publish the next key and the tally together. Upgrading this
            # snapshot to write the heartbeat fails if a writer interleaved.
            conn.execute("BEGIN")
            coverage_snapshot = True
            measured = None
            checkpoint = cursor.coverage_checkpoint
            if durable_health:
                _, counters = store._reconcile_health_row(conn)
                if _idle and outbox:
                    measured = _reusable_census(conn, counters, model_id, dim)
                checkpoint = _CoverageCheckpoint.restore(counters.get("coverage_cursor"), model_id, dim)
            if measured is None and (
                checkpoint is None or (checkpoint.model_id, checkpoint.dim) != (model_id, dim)
                or (outbox and store._has_dirty_work(conn, since_ms=checkpoint.started_at_ms))
            ):
                checkpoint = _CoverageCheckpoint(model_id, dim)
            cursor.coverage_checkpoint = checkpoint
            checkpoint_read = True
            if checkpoint is not None:
                measured = _read_coverage(conn, model_id, dim, stopped, checkpoint.scan)
            if measured is not None and not stopped() and (target is None or target.is_current()):
                coverage = health.coverage_state(measured)
                sweep_counts = {**measured, "dim": dim}
                sweep_at = health.utc_now_ms()
                if _idle and checkpoint is not None:
                    # The oldest page may predate this visit. Carried counts retain their age.
                    sweep_counts["measured_at_ms"] = checkpoint.started_at_ms
                cursor.coverage_checkpoint = None
                result["status"] = "pending" if coverage == "partial" else "complete"
        except (sqlite3.Error, TimeoutError):
            if not stopped():
                result["status"] = "coverage_unknown"
                _log.warning("embedding reconciliation could not verify coverage", exc_info=True)

    try:
        conn.execute(f"PRAGMA busy_timeout={max(1, min(100, int((deadline - time.monotonic()) * 1000)))}")
        names = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_schema WHERE type='table' AND name IN ('embed_dirty','embed_health')"
            )
        }
        outbox = "embed_dirty" in names
        durable_health = "embed_health" in names
        if outbox:
            lexical_indexes = store.available_lexical_indexes(conn)
        dirty, current_page_full = (
            _prepare_dirty(
                conn, cursor, target, lexical_indexes, max(64, max_rows * 4), stopped, outcomes,
                include_recent=not disabled and (_warm_provider is not None or (provider is not None and not _idle)),
                errors=dirty_errors,
            )
            if outbox and _visit_dirty else ({}, False)
        )
        if outcomes["dirty_progress"]:
            progress_at = health.utc_now_ms()
        if stopped():
            return result

        # A dirty candidate is direct evidence that this page needs inference.
        # Use it in this pass before visiting another page or doing a source census.
        drain = not _idle or (_warm_provider is not None and bool(dirty))
        model_free_page = current_page_full and not dirty
        if drain and not disabled and not model_free_page and _warm_provider is not None:
            pulse()
            provider, provider_error = _warm_provider(deadline - time.monotonic())
            warm = provider is not None and provider_error is None
        else:
            warm = not disabled and provider is not None and store._provider_is_warm(provider)
            # An idle caller already holding a warm provider drains ready dirty text
            # instead of only reporting it pending.
            drain = drain or (warm and bool(dirty))
        if warm:
            target = store.semantic_target(provider)
            if target is not None:
                model_id, dim = target.model_id, target.dim

        if disabled:
            result["status"] = "disabled"
        elif warm and target is not None:
            runtime = "ready"
            served_revision = target.revision or target.model_id
            if target.revision is not None:
                artifact = "verified"  # A verified local load or a full-revision warm ping.
        elif warm:
            runtime = "unavailable"
            result["status"] = "provider_unavailable"
            provider_error = "served_revision_mismatch"
        elif provider_error in _TRANSIENT_PROVIDER_REASONS or (provider is not None and provider_error is None):
            runtime = "unavailable" if provider_error and provider_error not in _COLD_PROVIDER_REASONS else "cold"
            if drain:
                result["status"] = "provider_cold"
        elif drain and not model_free_page:
            runtime = "failed" if provider_error else "unavailable"
            result["status"] = "provider_unavailable"
            provider_error = provider_error or "provider_unavailable"
        if provider_error in {"missing", "unreadable"}:
            artifact = "missing"
        elif provider_error in {"sha_mismatch", "invalid_artifact_pin", "corrupt"}:
            artifact = "invalid"
        if result["status"] == "provider_unavailable":
            outcomes["skipped_no_provider"] += 1
        elif result["status"] == "provider_cold":
            outcomes["embedding_deferred"] += 1

        if outbox and (not drain or not warm or target is None or model_free_page):
            visit_reverse_page()
        if model_free_page:
            # A page of current vectors needs no forward census to acknowledge it.
            return result
        if not drain:
            if result["status"] == "bounded" and dirty:
                result["status"] = "pending"
            elif not disabled and not dirty and (cursor.dirty_after is None or not _visit_dirty):
                measure_coverage()
            return result
        if not warm or provider is None or model_id is None or target is None:
            return result
        charged = 0
        source_count = len(store.CONCEPT_BACKFILL_SOURCES)

        def candidates(target: store.SemanticTarget) -> Iterator[tuple[_Source, _Candidate]]:
            nonlocal sources
            ready: dict[str, _Source] = {}
            for offset in range(source_count):
                kind, table, key, _ = store.CONCEPT_BACKFILL_SOURCES[(cursor.source + offset) % source_count]
                if kind in dirty:
                    keyed = store.RECONCILIATION_RECENCY[table] == key
                    by_recency = [row for _, row in sorted(dirty[kind], key=lambda item: item[0], reverse=True)]
                    lanes = [sorted(by_recency, key=lambda row: int(str(row[0])), reverse=True)] if keyed else [by_recency]
                    if table in store.CHANGED_TEXT_TABLES:
                        lanes.append(by_recency)
                    ready[kind] = _Source(kind, keyed, {}, _interleave_candidates(lanes))

            yield from _round_robin(list(ready.values()))

            if outbox:
                visit_reverse_page()
            if charged >= max_rows or stopped():
                return
            conn.set_progress_handler(lambda: int(stopped()), 1000)
            try:
                conn.execute("BEGIN")
                sources = _discover(conn, target, cursor, discovery_limit, stopped)
            except (sqlite3.Error, TimeoutError):
                if stopped():
                    return
                raise
            finally:
                conn.set_progress_handler(None, 0)
                # Never hold the discovery snapshot across inference.
                store._end_deferred_read_txn(conn)
            for src in sources:
                if src.kind in ready:
                    src.done.update(ready[src.kind].done)
                    attempted = {row[0] for _, row in dirty[src.kind]}
                    src.queue = deque(row for row in src.queue if row[0] not in attempted)
            yield from _round_robin(sources)

        exhausted = True
        for src, (key, task_ref, text) in candidates(target):
            if charged >= max_rows or stopped():
                exhausted = False
                break
            kind, entity_id = src.kind, str(key)
            pulse()
            conn.execute(f"PRAGMA busy_timeout={max(1, min(100, int((deadline - time.monotonic()) * 1000)))}")
            marker = None
            captured_source = None
            failure_key = None
            current_vector = False
            try:
                marker = store.read_dirty_marker(conn, kind, entity_id) if outbox else None
                if marker is not None:
                    failure_key = (kind, entity_id, marker.epoch, marker.changed_at_ms, model_id)
                    if failure_key in cursor.dirty_failures:
                        outcomes["retry_pending"] += 1
                        src.done.add(key)
                        continue
                    captured_source = store.read_concept_source(conn, kind, entity_id)
                    if captured_source is not None:
                        task_ref, text = captured_source
                    source_hash = store._concept_hash_or_none(captured_source[1]) if captured_source else None
                    if source_hash is None or store.dirty_vector_is_current(
                        conn, marker, str(task_ref), source_hash, target
                    ):
                        _, progressed = store.publish_dirty_concept(
                            conn,
                            marker,
                            captured_source,
                            target=target,
                            lexical_indexes=lexical_indexes,
                            source_hash=source_hash,
                            should_stop=stopped,
                        )
                        outcomes["dirty_progress"] += int(progressed)
                        if progressed:
                            progress_at = health.utc_now_ms()
                        src.done.add(key)
                        continue
                else:
                    source_hash = store._concept_hash_or_none(text)
                    current_vector = source_hash is not None and store._concept_vector_is_current(
                        conn, kind, entity_id, str(task_ref), source_hash, model_id, dim,
                    )
            except Exception as exc:
                if not _isolate_dirty_failure(conn, exc, kind, entity_id, stopped, outcomes, dirty_errors):
                    raise
                src.done.add(key)
                if failure_key is not None:
                    cursor.dirty_failures.add(failure_key)
                continue
            result["scanned"] += 1
            store._end_deferred_read_txn(conn)
            if current_vector or source_hash is None:
                # Became current since discovery (e.g. embed-on-write): free.
                src.done.add(key)
                continue
            if stopped():
                exhausted = False
                break
            to_store = [(kind, entity_id, str(task_ref), str(text), source_hash)]
            done = threading.Event()
            inference_key = (kind, entity_id, model_id)
            batches: list[tuple[list[tuple[int, np.ndarray]], list[int]]] = []
            errors: list[BaseException] = []

            # Capture immutable per-call inputs: a timed-out worker must never
            # see a later loop iteration's row or event.
            def infer(text=str(text), completed=done, outputs=batches, failures=errors, identity=inference_key):
                try:
                    outputs.append(
                        store._provider_embed_backfill_rows(
                            provider, [(0, store.truncate_embed_text(text))], timeout_seconds=None
                        )
                    )
                except BaseException as exc:
                    failures.append(exc)
                finally:
                    with _inflight_lock:
                        if _inflight.get(identity) is threading.current_thread():
                            del _inflight[identity]
                    completed.set()

            try:
                context = copy_context()
                inference = threading.Thread(
                    target=context.run, args=(infer,), name="workbay-embedding-inference", daemon=True
                )
                with _inflight_lock:
                    if inference_key in _inflight:
                        result["status"] = "inference_pending"
                        continue
                    if len(_inflight) >= _INFERENCE_LIMIT:
                        result["status"] = "inference_pending"
                        return result
                    _inflight[inference_key] = inference
                    try:
                        inference.start()
                    except BaseException:
                        del _inflight[inference_key]
                        done.set()
                        raise
                charged += 1
                row_deadline = min(deadline, time.monotonic() + row_timeout)
                timed_out = False
                while not done.wait(min(0.05, max(0.0, row_deadline - time.monotonic()))):
                    if stopped() or time.monotonic() >= row_deadline:
                        _mark_abandoned(inference)
                        result["failed"] += 1
                        if result["status"] == "cancelled":
                            return result
                        # A completed per-row timeout advances the scan like a
                        # budget refusal; the coverage census still reopens it.
                        src.done.add(key)
                        outcomes["deferred"] += 1
                        if failure_key is not None:
                            cursor.dirty_failures.add(failure_key)
                        result["status"] = "timeout"
                        timed_out = True
                        break
                    pulse()
                if timed_out:
                    continue
                if stopped():
                    exhausted = False
                    break
                if errors:
                    raise errors[0]
                embedded, over_budget = batches[0]
                if over_budget:
                    result["failed"] += 1
                    outcomes["embedding_deferred"] += 1
                    # The singleton was priced and refused. Let older keys run;
                    # the coverage census still sees this pending vector.
                    src.done.add(key)
                    if failure_key is not None:
                        cursor.dirty_failures.add(failure_key)
                    continue
                from numpy import isfinite

                vector = embedded[0][1]
                if vector.shape != (dim,) or not isfinite(vector).all():
                    raise ValueError("reconciliation received an invalid embedding vector")
                conn.execute(f"PRAGMA busy_timeout={max(1, min(100, int((deadline - time.monotonic()) * 1000)))}")
                if marker is not None:
                    try:
                        stored, progressed = store.publish_dirty_concept(
                            conn,
                            marker,
                            captured_source,
                            target=target,
                            lexical_indexes=lexical_indexes,
                            source_hash=source_hash,
                            vector=vector,
                            should_stop=stopped,
                        )
                    except Exception as exc:
                        # The provider answered; a publication failure belongs to this marker.
                        if not _isolate_dirty_failure(conn, exc, kind, entity_id, stopped, outcomes, dirty_errors):
                            raise
                        result["failed"] += 1
                        src.done.add(key)
                        if failure_key is not None:
                            cursor.dirty_failures.add(failure_key)
                        continue
                    outcomes["dirty_progress"] += int(progressed)
                    if progressed:
                        progress_at = health.utc_now_ms()
                else:
                    stored = store._write_backfill_rows(
                        conn, to_store, embedded, target=target, should_stop=stopped,
                    )
                result["stored"] += stored
                if stored:
                    progress_at = health.utc_now_ms()
                    src.done.add(key)
            except TimeoutError:
                result["status"] = "timeout"
                result["failed"] += 1
                outcomes["deferred"] += 1
                src.done.add(key)
                if failure_key is not None:
                    cursor.dirty_failures.add(failure_key)
                continue
            except Exception as exc:
                # A completed failure advances the scan so persistent failures
                # cannot starve older keys; the coverage census reopens it. A
                # lock is transient: leave it outside the prefix for the next pass.
                result["failed"] += 1
                _log.warning("embedding reconciliation deferred %s/%s", kind, key, exc_info=True)
                if not store._is_sqlite_lock_error(exc):
                    reason = getattr(exc, "reason", None) or getattr(exc, "kind", None)
                    if reason in _TRANSIENT_PROVIDER_REASONS:
                        transient_reason = transient_reason or reason
                        outcomes["deferred" if reason in {"deadline", "api_timeout"} else "embedding_deferred"] += 1
                        if reason in _PROVIDER_RETRY_REASONS:
                            result["status"] = "provider_cold"
                            break  # The same provider serves every row. Retry on the next scheduled visit.
                    else:
                        outcomes["failed"] += 1
                        if failure_key is not None:
                            cursor.dirty_failures.add(failure_key)
                    src.done.add(key)
                else:
                    outcomes["write_lock_deferred"] += 1
        cursor.source = (cursor.source + 1) % source_count
        if exhausted and result["status"] == "bounded" and charged < max_rows and not stopped():
            # Discovery marks guide repair. Coverage comes from source and
            # vector pages counted at committed checkpoint boundaries.
            measure_coverage()
    except (sqlite3.Error, TimeoutError):
        if not stopped():
            result["status"] = "reconciliation_unavailable"
        raise
    except Exception as exc:
        # Never record an aborted pass as an untouched ``bounded`` one.
        unexpected_error = type(exc).__name__
        if not stopped():
            result["status"] = "reconciliation_unavailable"
        raise
    finally:
        if progress_at is None and outcomes["dirty_progress"]:
            progress_at = health.utc_now_ms()
        try:
            if not coverage_snapshot:
                store._end_deferred_read_txn(conn)
            pulse(final=True)
        finally:
            store._end_deferred_read_txn(conn)
        if reverse_complete and (not coverage_attempted or sweep_at is not None):
            cursor.reverse_after.clear()
        if model_id is not None and result["status"] == "pending" and sweep_at is not None:
            # Reopen discovery for deferred or changed sources inside marked ranges.
            for src in sources:
                cursor.marks.pop((src.kind, model_id), None)
            cursor.dirty_failures.clear()
        elif model_id is not None:
            _record_marks(cursor, sources, model_id, discovery_limit)
        if coverage_attempted and sweep_at is None and outcomes["retry_pending"] and not result["failed"]:
            # An unfinished census cannot keep previously failed dirty epochs
            # suppressed once the worker has run out of other candidates.
            cursor.dirty_failures.clear()
        if len(cursor.dirty_failures) > 4096:
            cursor.dirty_failures.clear()
        # Cleanup must work even when either phase's deadline has expired.
        if tracked:
            setattr(conn, "_handoff_deadline", None)
        try:
            conn.execute(f"PRAGMA busy_timeout={previous_busy}")
        finally:
            if tracked:
                setattr(conn, "_handoff_deadline", previous_deadline)
                if previous_cap is None:
                    delattr(conn, "_handoff_busy_timeout_cap_ms")
                else:
                    setattr(conn, "_handoff_busy_timeout_cap_ms", previous_cap)
    return result


def has_pending_concept_embeddings(
    conn: sqlite3.Connection,
    *,
    deadline: float,
    cancel: threading.Event,
) -> bool:
    """Probe the partial dirty index. Source and vector checks belong to the drain."""
    def expired() -> bool:
        return cancel.is_set() or time.monotonic() >= deadline

    if expired():
        raise TimeoutError("embedding pending-row probe timed out")
    conn.set_progress_handler(lambda: int(expired()), 1000)
    try:
        exists = conn.execute("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'embed_dirty'").fetchone()
        pending = exists is not None and conn.execute(
            f"SELECT 1 FROM embed_dirty WHERE {_EMBED_DIRTY_PENDING_SQL} LIMIT 1"
        ).fetchone() is not None
        if expired():
            raise TimeoutError("embedding pending-row probe timed out")
        return pending
    finally:
        conn.set_progress_handler(None, 0)


def _resolve_drain_provider(max_seconds: float) -> tuple[store.SupportsEmbed | None, str | None]:
    # The shared loader or detached sidecar may continue after this worker's
    # wait. Give it several seconds per visit while keeping heartbeats fresh.
    deadline = time.monotonic() + min(max_seconds, _HEARTBEAT_INTERVAL_SECONDS)
    provider = None
    try:
        if max_seconds <= 0 or health.embedding_policy_disabled(os.environ):
            return None, None
        provider = store._resolve_provider()
        if provider is None:
            return None, health.configured_artifact_problem(os.environ)
        if store._provider_is_warm(provider):
            return provider, None
        loader = getattr(provider, "_ensure_loaded_with_timeout", None)
        if not callable(loader):
            return None, "cold"
        remaining = deadline - time.monotonic()
        if isinstance(provider, store.EmbeddingProvider):
            remaining = min(remaining, store.resolve_embed_load_timeout_seconds())
        if remaining <= 0:
            return None, "embedding_deferred"
        loader(timeout_seconds=remaining, timeout_message="reconciliation warm-up timed out")
        if not store._provider_is_warm(provider):
            return None, "cold"
    except TimeoutError:
        return None, _warmup_timeout_reason(provider)
    except Exception as exc:
        return None, getattr(exc, "reason", None) or getattr(exc, "kind", None) or "provider_failed"
    return provider, None


def _warmup_timeout_reason(provider: object) -> str:
    """Tell a cold start that is still loading from an owner that stopped answering.

    The in-process shared loader keeps loading after this bounded wait, so it
    is ``loading``. A sidecar client classifies its permit owner from the
    receipt and lock without contacting or signaling it.
    """
    client = getattr(provider, "_client", None)
    classify = getattr(client, "classify_startup_timeout", None)
    if not callable(classify):
        return "loading"
    try:
        observed = classify()
    except Exception:
        _log.debug("embedding sidecar warm-up timeout could not be classified", exc_info=True)
        return "embedding_deferred"
    reason = getattr(observed, "reason", None)
    return reason if isinstance(reason, str) and reason else "embedding_deferred"


@contextmanager
def _claim_automatic_visit(db_path: Path) -> Iterator[bool]:
    """Skip overlapping serving visits before opening SQLite [CON-11, RES-02]."""
    _refuse_forbidden_handoff_db_write(db_path, via="_claim_automatic_visit")
    with ExitStack() as cleanup:
        try:
            db_path = db_path.resolve()
            lock_path = db_path.with_name(f"{db_path.name}.embedding-reconcile.lock")
            flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW
            try:
                fd = os.open(lock_path, flags, 0o600)
            except FileNotFoundError:
                lock_path.parent.mkdir(parents=True, exist_ok=True)
                fd = os.open(lock_path, flags, 0o600)
            # Leave the empty inode in place so all owners arbitrate on the
            # same file. Close (including process exit) releases the claim.
            cleanup.callback(os.close, fd)
            acquire_flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        except OSError:
            # Coordination is advisory. Preserve recovery and health if the
            # filesystem cannot provide a claim.
            _log.debug("embedding reconciliation claim unavailable", exc_info=True)
        yield True


def embedding_reconciliation_lifespan(
    config: RuntimeConfig, *, interval_seconds: float = 20.0, max_rows: int = 32, max_seconds: float = 120.0
):
    """Create the serve-only startup/periodic worker and bound shutdown.

    Loading is off the serving/event-loop and script-write paths. The provider's
    shared loader bounds cold attempts; a drain itself always requires warmth.
    Optional extras/provider failures leave source rows pending for later cycles.
    """
    if not math.isfinite(interval_seconds) or interval_seconds <= 0:
        raise ValueError("interval_seconds must be finite and positive")
    if max_rows < 0 or not math.isfinite(max_seconds) or max_seconds <= 0:
        raise ValueError("lifespan budgets must be positive and finite")

    @asynccontextmanager
    async def lifespan(_server):
        cancel = threading.Event()
        cursor = ReconciliationCursor()

        def run() -> None:
            configure_runtime(config)  # ContextVars do not propagate to threads.
            provider: store.SupportsEmbed | None = None
            sweep_pending = False
            visit_rows = max_rows

            def warm_provider(remaining: float) -> tuple[store.SupportsEmbed | None, str | None]:
                nonlocal provider
                provider, error = _resolve_drain_provider(remaining)
                return provider, error

            while not cancel.is_set():
                try:
                    with _claim_automatic_visit(config.db_path) as acquired:
                        if acquired and not cancel.is_set():
                            disabled = health.embedding_policy_disabled(os.environ)
                            deadline = time.monotonic() + max_seconds
                            with _get_db_connection(deadline=deadline) as conn:
                                visit_dirty = True
                                if not disabled:
                                    try:
                                        visit_dirty = has_pending_concept_embeddings(
                                            conn,
                                            deadline=min(deadline, time.monotonic() + PENDING_PROBE_TIMEOUT_SECONDS),
                                            cancel=cancel,
                                        )
                                    except (sqlite3.Error, TimeoutError):
                                        # Use the same identity and try the bounded page directly.
                                        pass
                                if disabled or (provider is not None and store.semantic_target(provider) is None):
                                    provider = None

                                counts = reconcile_concept_embeddings(
                                    conn,
                                    provider,
                                    cursor=cursor,
                                    cancel=cancel,
                                    max_rows=visit_rows,
                                    max_seconds=max(0.0, deadline - time.monotonic()),
                                    row_timeout_seconds=60.0,
                                    _idle=disabled or not sweep_pending,
                                    _visit_dirty=visit_dirty,
                                    _warm_provider=warm_provider,
                                )
                                if counts["status"] in {"complete", "disabled"}:
                                    sweep_pending = False
                                elif counts["status"] == "pending":
                                    sweep_pending = True
                                # A failed page with no writes should not buy a full
                                # batch of inference on every timer tick. Keep polling
                                # and advancing the cursor until a write succeeds.
                                if counts["stored"] or counts["status"] in {"complete", "disabled"}:
                                    visit_rows = max_rows
                                elif counts["failed"]:
                                    visit_rows = min(1, max_rows)
                                _log.info("embedding reconciliation %s", counts)
                except Exception:
                    _log.warning("embedding reconciliation unavailable; source coverage remains pending", exc_info=True)
                cancel.wait(interval_seconds)

        worker = threading.Thread(target=run, name="workbay-embedding-reconciliation", daemon=True)
        worker.start()
        try:
            yield
        finally:
            cancel.set()
            shutdown_deadline = time.monotonic() + 1.1
            while worker.is_alive() and time.monotonic() < shutdown_deadline:
                await asyncio.sleep(0.01)

    return lifespan
