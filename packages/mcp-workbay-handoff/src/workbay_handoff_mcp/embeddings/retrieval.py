"""Shared semantic query resolution and bounded cosine retrieval for handoff memory."""

from __future__ import annotations

import contextlib
import contextvars
import heapq
import logging
import math
import os
import sqlite3
import threading
import time
from collections.abc import Callable, Collection, Iterator
from dataclasses import asdict, dataclass, replace
from typing import TYPE_CHECKING, Any, Literal, TypeGuard

from .sources import CONCEPT_SOURCES, SOURCE_ARCHIVES, read_source_row, source_key

if TYPE_CHECKING:
    import numpy as np

    from .reinjection import SkipReason
    from .store import SupportsEmbed

RetrievalMode = Literal["hits", "packet"]
RetrievalScope = Literal["prior", "task", "related"]
RetrievalStatus = Literal[
    "ok_with_results",
    "no_results_above_threshold",
    "provider_unavailable",
    "model_mismatch",
    "store_empty",
]
QueryMode = Literal["text", "finding_id", "task_ref"]
SemanticMode = Literal["warm_only", "allow_cold"]
# Where a task_ref query anchor came from, or why it is absent (C3 / #64).
# ``None`` for text and finding_id queries.
AnchorStatus = Literal[
    "persisted",
    "lazily_embedded",
    "embedding_pending",
    "no_compaction_row",
    "stale_or_corrupt",
]
VectorDecoder = Callable[[bytes, int | None], "np.ndarray"]
# Post-compaction fallback ([RES-02], [DATA-14]): when the latest compaction row has
# no anchor of its own, its stored prose-residual vector stands in. It is reported
# as this anchor_sources value; anchor_status stays "persisted" (no sixth state).
PROSE_RESIDUAL_ANCHOR_SOURCE = "compaction_prose_residual"
_PROSE_RESIDUAL_ENTITY_KIND = "compaction.prose_residual"

# Cosine is a ranking score. A floor of 0.35 drops weak neighbors. A
# ranking-only score can skip probability calibration ([CAL-03]).
DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE = 0.35
DEFAULT_RELATED_PRIOR_WORK_LIMIT = 5
COMPACTION_RESIDUAL_RANK_MAX_CHARS = 4000
RELATED_PRIOR_WORK_SCAN_CHUNK_ROWS = 1024
REFRESH_BUDGET_CHARS_MIN = 0
REFRESH_BUDGET_CHARS_MAX = 10000

_FINDING_QUERY_KINDS = (
    "finding.description",
    "finding.fix",
    "finding.resolution_notes",
)

# Share the bounded slot for public semantic reads. Refresh already bounds
# outstanding work separately and calls the ranker with its own connection.
DEFAULT_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS: float = 30.0
ENV_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS = "WORKBAY_HANDOFF_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS"
RELATED_PRIOR_WORK_BUSY_NOTE = "single_flight_wait_exhausted"
# Cancel-token poll interval while queued.
_QUEUE_POLL_SECONDS = 0.05

_SINGLE_FLIGHT = threading.Lock()

# Cancel token of the request this thread is serving (set by the MCP tool
# bridge in api.py; ``None`` for in-process callers). A ContextVar so it
# reaches find_related_prior_work_public through core's pass-through without
# widening every intermediate signature.
_ACTIVE_CANCEL: contextvars.ContextVar[threading.Event | None] = contextvars.ContextVar(
    "related_prior_work_cancel", default=None
)


@contextlib.contextmanager
def cancellation_scope(cancel: threading.Event | None) -> Iterator[None]:
    """Make ``cancel`` the token checked by prior-work queries in this context."""
    token = _ACTIVE_CANCEL.set(cancel)
    try:
        yield
    finally:
        _ACTIVE_CANCEL.reset(token)


def resolve_queue_timeout_seconds() -> float:
    """Bounded single-flight wait, rejecting unsafe environment values."""
    raw = os.environ.get(ENV_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS)
    if raw is None:
        return DEFAULT_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"{ENV_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS} must be a finite positive number, got {raw!r}"
        ) from exc
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(
            f"{ENV_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS} must be a finite positive number, got {raw!r}"
        )
    return value


def _acquire_single_flight(timeout_seconds: float, cancel: threading.Event | None) -> bool:
    """Queue for the scan slot; ``False`` once the bounded wait is exhausted.

    Raises :class:`ScanCancelled` if the caller's token is set while queued.
    """
    from .scan import check_cancelled

    deadline = time.monotonic() + timeout_seconds
    while True:
        check_cancelled(cancel)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        wait = remaining if cancel is None else min(remaining, _QUEUE_POLL_SECONDS)
        if _SINGLE_FLIGHT.acquire(timeout=wait):
            if cancel is not None and cancel.is_set():
                _SINGLE_FLIGHT.release()
                check_cancelled(cancel)
            return True


@contextlib.contextmanager
def retrieval_slot(cancel: threading.Event | None = None) -> Iterator[tuple[bool, threading.Event | None]]:
    token = cancel if cancel is not None else _ACTIVE_CANCEL.get()
    acquired = _acquire_single_flight(resolve_queue_timeout_seconds(), token)
    try:
        yield acquired, token
    finally:
        if acquired:
            _SINGLE_FLIGHT.release()


class RetrievalValidationError(ValueError):
    """An invalid retrieval request rejected before an embedding or scan."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


class RetrievalBusyError(RuntimeError):
    """The bounded semantic read queue did not admit this request."""


@dataclass(frozen=True)
class MemoryHit:
    """One projected concept with its cosine score."""

    entity_kind: str
    entity_id: str
    task_ref: str
    score: float
    snippet: str | None
    model_id: str


@dataclass(frozen=True)
class ResolvedConceptSource:
    entity_kind: str
    entity_id: str
    text: str
    label: str


@dataclass(frozen=True)
class MemoryQuery:
    mode: QueryMode
    min_score: float
    anchor: np.ndarray | None = None
    model_id: str | None = None
    exclude_finding_entity_id: str | None = None
    empty_status: RetrievalStatus = "no_results_above_threshold"
    note: str | None = None
    provider_unavailable_reason: SkipReason | None = None
    anchor_status: AnchorStatus | None = None
    # Provenance of an anchor served outside the persisted/lazy paths. It is
    # reported on ``anchor_sources``; ``anchor_status`` keeps its declared states.
    anchor_source: str | None = None


@dataclass(frozen=True, slots=True)
class RankedConcept:
    score: float
    entity_kind: str
    entity_id: str
    task_ref: str
    model_id: str
    vector: np.ndarray | None


@dataclass(frozen=True)
class MemoryRanking:
    query: MemoryQuery
    status: RetrievalStatus
    candidates: tuple[RankedConcept, ...] = ()
    note: str | None = None
    scorable: bool = False
    fallback_scope: str | None = None

    @property
    def anchor_status(self) -> AnchorStatus | None:
        """Anchor provenance of the query this ranking scored."""
        return self.query.anchor_status

    def hits(self, conn: sqlite3.Connection, *, cancel: threading.Event | None = None) -> tuple[MemoryHit, ...]:
        """Project threshold-passing candidates in their cosine order."""
        from .scan import check_cancelled

        hits: list[MemoryHit] = []
        for row in self.candidates:
            if row.score < self.query.min_score:
                break
            check_cancelled(cancel)
            source = resolve_memory_source(conn, row.entity_kind, row.entity_id, row.task_ref)
            snippet = None if source is None else _hit_snippet(source.text)
            hits.append(MemoryHit(row.entity_kind, row.entity_id, row.task_ref, row.score, snippet, row.model_id))
        return tuple(hits)


def _resolve_embedding_entity_id(conn: sqlite3.Connection, finding_id: str) -> str:
    """Map a caller finding key to the ``concept_embeddings.entity_id``.

    Embeddings are keyed by ``str(review_findings.id)`` (the integer PK). Callers
    may pass that PK string, or the stable ``review_findings.finding_id`` text;
    both resolve to the same embedding entity_id when present.
    """
    placeholders = ",".join("?" for _ in _FINDING_QUERY_KINDS)
    hit = conn.execute(
        f"""
        SELECT 1 FROM concept_embeddings
        WHERE entity_id = ? AND entity_kind IN ({placeholders})
        LIMIT 1
        """,
        (finding_id, *_FINDING_QUERY_KINDS),
    ).fetchone()
    if hit is not None:
        return finding_id
    row = conn.execute(
        "SELECT id FROM review_findings WHERE finding_id = ? ORDER BY id ASC LIMIT 1",
        (finding_id,),
    ).fetchone()
    if row is not None:
        return str(row[0])
    return finding_id


def _load_finding_query_vector(
    conn: sqlite3.Connection,
    finding_id: str,
    decode: VectorDecoder | None,
) -> tuple[np.ndarray, str, str, str] | None:
    """Return ``(vector, model_id, entity_kind, entity_id)`` for a finding's stored embed."""
    from .store import deserialize_vector, prefetch_owned_vector_blobs, resolve_vector_blob

    decoder = decode if decode is not None else deserialize_vector
    entity_id = _resolve_embedding_entity_id(conn, finding_id)
    placeholders = ",".join("?" for _ in _FINDING_QUERY_KINDS)
    rows = conn.execute(
        f"""
        SELECT entity_kind, entity_id, vector, model_id, text_hash, dim
        FROM concept_embeddings
        WHERE entity_id = ? AND entity_kind IN ({placeholders})
        """,
        (entity_id, *_FINDING_QUERY_KINDS),
    ).fetchall()
    if not rows:
        return None
    intern_keys = [(str(r[4]), str(r[3])) for r in rows if not bytes(r[2] or b"")]
    owned_cache = prefetch_owned_vector_blobs(conn, intern_keys)
    by_kind = {str(r[0]): r for r in rows}
    for kind in _FINDING_QUERY_KINDS:
        row = by_kind.get(kind)
        if row is None:
            continue
        blob = resolve_vector_blob(conn, row[2], str(row[4]), str(row[3]), owned_cache=owned_cache)
        if not blob:
            continue
        vec = decoder(blob, None if row[5] is None else int(row[5]))
        return vec, str(row[3]), str(row[0]), str(row[1])
    return None


def _include_token(value: object) -> str:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8")
    return str(value)


def _normalize_include(value: Collection[str] | None) -> frozenset[str] | None:
    """None = no membership filter; empty collection = include nothing.

    A lone ``str`` / ``bytes`` / ``bytearray`` is one token (BR-I6-01,
    BR-I7-02). ``str`` is a ``Collection[str]`` of characters, so iterating
    it would silently change membership. ``bytes`` must decode as utf-8,
    not ``str(b'OLD')`` → ``\"b'OLD'\"``.
    """
    if value is None:
        return None
    if isinstance(value, (str, bytes, bytearray)):
        return frozenset({_include_token(value)})
    return frozenset(_include_token(item) for item in value)


def resolve_related_task_ref_for_reinjection(conn: sqlite3.Connection, task_ref: str) -> str | None:
    """Deterministic related-task lookup for cold-start reinjection (PR-0105-03).

    Order:
      1. task's ``task_plan_path`` → planning ``review_runs`` for that
         ``subject_path`` (``reviewed_at DESC, id DESC`` — same as
         ``list_review_runs``) → first non-self ``task_ref``;
      2. else any other ``handoff_state`` row with the same ``task_plan_path``
         (``updated_at DESC, task_ref ASC``);
      3. else ``None`` (caller returns ``no_embeddings``).
    """
    row = conn.execute(
        "SELECT task_plan_path FROM handoff_state WHERE task_ref = ?",
        (task_ref,),
    ).fetchone()
    if row is None:
        return None
    raw_plan = row[0] if row[0] is not None else None
    plan_path = str(raw_plan).strip() if raw_plan is not None else ""
    if not plan_path:
        return None

    # (1) planning-review MAINT (or other) row for this plan document.
    for run in conn.execute(
        """
        SELECT task_ref FROM review_runs
        WHERE subject_path = ?
          AND review_mode = 'planning'
          AND task_ref IS NOT NULL
        ORDER BY reviewed_at DESC, id DESC
        """,
        (plan_path,),
    ):
        candidate = str(run[0]).strip() if run[0] is not None else ""
        if candidate and candidate != task_ref:
            return candidate

    # (2) sibling task sharing the same plan path.
    other = conn.execute(
        """
        SELECT task_ref FROM handoff_state
        WHERE task_plan_path = ? AND task_ref != ?
        ORDER BY updated_at DESC, task_ref ASC
        LIMIT 1
        """,
        (plan_path, task_ref),
    ).fetchone()
    if other is None or other[0] is None:
        return None
    sibling = str(other[0]).strip()
    return sibling or None


def _has_snippet_text(text: object) -> TypeGuard[str]:
    return isinstance(text, str) and bool(text.strip())


def resolve_memory_source(
    conn: sqlite3.Connection,
    entity_kind: str,
    entity_id: str,
    task_ref: str,
    *,
    require_fresh: bool = False,
) -> ResolvedConceptSource | None:
    """Join the ranked concept to its handoff source. Packets require a current hash."""
    from .vector_codec import text_hash

    # Decision titles are indexed neighbors. The hit surface has historically
    # projected prose only, and packet sources exclude these IDs.
    if entity_kind == "decision.title":
        return None
    spec = CONCEPT_SOURCES.get(entity_kind)
    if spec is None:
        return None
    table, id_col, text_col = spec
    bound = source_key(id_col, entity_id)
    if bound is None:
        return None
    label_col = {"decisions": "decision", "review_findings": "finding_id"}.get(table, id_col)
    columns = (text_col,) if label_col == id_col else (text_col, label_col)
    source = read_source_row(conn, table, id_col, bound, columns)
    if source is None or (require_fresh and source[0] != task_ref):
        return None
    text, *labels = source[1]
    if not _has_snippet_text(text):
        return None
    if require_fresh:
        embed_row = conn.execute(
            "SELECT text_hash FROM concept_embeddings WHERE entity_kind = ? AND entity_id = ?",
            (entity_kind, entity_id),
        ).fetchone()
        if embed_row is None or str(embed_row[0]) != text_hash(text):
            return None
    label = f"blocker-{entity_id}" if table == "blockers" else str(labels[0]) if labels else entity_id
    return ResolvedConceptSource(entity_kind, entity_id, text, label)


def _hit_snippet(text: str, max_chars: int = 240) -> str:
    text = text.strip()
    if len(text) <= max_chars:
        return text
    cut = text[:max_chars]
    if " " in cut:
        cut = cut.rsplit(" ", 1)[0]
    return cut.rstrip() + "…"


def load_compaction_anchor(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    provider: SupportsEmbed,
    compaction_id: str | None = None,
) -> np.ndarray | None:
    """Load an anchor in the serving revision, with compatibility for pre-v54 databases."""
    from ..shared_schema import _COMPACTION_ANCHOR_STAMP_SCHEMA_VERSION
    from .model_pin import canonical_anchor_model_id, is_production_anchor
    from .vector_codec import deserialize_compaction_anchor, text_hash

    try:
        expected_stamp = canonical_anchor_model_id(provider)
    except ValueError:
        return None
    if compaction_id is not None:
        source, order, key = "compaction_id = ?", "", compaction_id
    else:
        source, order, key = "task_ref = ?", "ORDER BY created_at DESC, compaction_id DESC LIMIT 1", task_ref
    columns = {column[1] for column in conn.execute("PRAGMA table_info(session_compactions)")}
    if "anchor_model_id" in columns:
        vector_sql = "anchor_vector"
        if "versioned_anchor_vector" in columns:
            vector_sql = "COALESCE(versioned_anchor_vector, anchor_vector)"
        provenance_sql = "anchor_source_hash, prose_residual" if "anchor_source_hash" in columns else "NULL, NULL"
        row = conn.execute(
            f"SELECT {vector_sql}, anchor_model_id, {provenance_sql} FROM session_compactions WHERE {source} {order}",
            (key,),
        ).fetchone()
        if row is None or row[1] != expected_stamp:
            return None
        blob, _, source_hash, prose = row
        if source_hash is not None and (
            not isinstance(prose, str) or not prose.strip() or text_hash(prose) != source_hash
        ):
            return None
        return deserialize_compaction_anchor(blob, provider.dim)
    if "anchor_vector" not in columns or not is_production_anchor(expected_stamp, provider.dim):
        return None
    # Read the layout, true schema version and vector in the same snapshot.
    try:
        row = conn.execute(
            f"""SELECT anchor_vector FROM session_compactions WHERE {source}
                AND NOT EXISTS (SELECT 1 FROM pragma_table_info('session_compactions') WHERE name = 'anchor_model_id')
                AND EXISTS (SELECT 1 FROM schema_meta WHERE key = 'schema_version'
                            AND typeof(value) = 'integer' AND value < ?)
                {order}""",
            (key, _COMPACTION_ANCHOR_STAMP_SCHEMA_VERSION),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if str(exc) == "no such table: schema_meta":
            return None
        raise
    return deserialize_compaction_anchor(row[0], provider.dim, legacy=True) if row else None


def _store_has_rows(conn: sqlite3.Connection) -> bool:
    return conn.execute("SELECT 1 FROM concept_embeddings LIMIT 1").fetchone() is not None


def _provider_index_model_id(provider: SupportsEmbed) -> str:
    from .model_pin import MODEL_ID, PRODUCTION_ANCHOR_MODEL_ID, canonical_anchor_model_id
    from .provider import EmbeddingProvider

    if isinstance(provider, EmbeddingProvider):
        return provider.index_model_id
    model_id = provider.model_id
    if model_id == MODEL_ID:
        # Callers can also supply a provider exposing the bare ONNX wire name.
        try:
            stamp = canonical_anchor_model_id(provider)
        except ValueError:
            return model_id
        if stamp != PRODUCTION_ANCHOR_MODEL_ID:
            return stamp
    return model_id


def _resolve_text_query(
    text: str,
    *,
    min_score: float,
    provider: SupportsEmbed,
    model_id: str,
    semantic_mode: SemanticMode,
    cancel: threading.Event | None,
) -> MemoryQuery:
    from .provider import (
        EmbeddingArtifactError,
        EmbeddingBudgetExceeded,
        EmbeddingProvider,
        embedding_unavailable_reason,
    )
    from .scan import check_cancelled
    from .sidecar_adapter import SidecarEmbeddingAdapter, SidecarEmbeddingError

    query = MemoryQuery("text", min_score)
    unavailable = replace(query, empty_status="provider_unavailable")
    if semantic_mode == "warm_only" and not bool(getattr(provider, "is_loaded", True)):
        if isinstance(provider, SidecarEmbeddingAdapter):
            return replace(unavailable, note="sidecar_cold")
        if isinstance(provider, EmbeddingProvider):
            return replace(unavailable, note="sidecar_disabled_cold")
        return replace(unavailable, note="provider_cold")

    check_cancelled(cancel)
    try:
        if semantic_mode == "warm_only" and isinstance(provider, SidecarEmbeddingAdapter):
            vectors = provider.embed([text], allow_cold=False)
        else:
            vectors = provider.embed([text])
    except EmbeddingBudgetExceeded as exc:
        return replace(unavailable, note=f"embedding_budget_exceeded: {exc}")
    except EmbeddingArtifactError as exc:
        if (
            semantic_mode == "warm_only"
            and isinstance(exc, SidecarEmbeddingError)
            and exc.reason in ("socket_missing", "connection_refused", "unavailable")
        ):
            return replace(unavailable, note="sidecar_cold")
        logging.getLogger("workbay_handoff_mcp").warning(
            "related_prior_work_degraded embedding_artifact_%s path=%s error=%s",
            exc.kind or "error",
            exc.path,
            exc,
        )
        reason: SkipReason | None = (
            "deps_or_model_missing"
            if (
                not isinstance(exc, SidecarEmbeddingError)
                and embedding_unavailable_reason(exc=exc) == "deps_or_model_missing"
            )
            else None
        )
        return replace(
            unavailable, note=f"embedding_artifact_{exc.kind or 'error'}", provider_unavailable_reason=reason
        )
    if vectors.shape[0] != 1:
        return replace(query, model_id=model_id, note="provider_returned_empty_batch")
    return replace(query, anchor=vectors[0], model_id=model_id)


# Prose that the production ``StructuredSummary`` (workbay_protocol.compaction)
# persists in structured_summary_json. Only ``prose_residual`` and each
# ``DecisionRef.slug`` (documented as human-readable) are prose. The other
# fields are bare identifiers, paths, or metadata: decision_id,
# findings_fixed, findings_opened, tests_verified, files_touched,
# compaction_id, session_id, harness, task_ref, turn_range, created_at.
# Embedding them alone would give an anchor with no meaning, so a row with no
# prose abstains as ``embedding_pending``.
_SUMMARY_PROSE_FIELD = "prose_residual"
_SUMMARY_DECISIONS_FIELD = "decisions"
_DECISION_PROSE_FIELD = "slug"


def _prose(value: object) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def compaction_summary_text(prose_residual: object, structured_summary_json: object) -> str:
    """Build the deterministic lazy-anchor query text for one compaction row.

    ``prose_residual`` comes first (it is what the backfill embeds). The
    summary's own ``prose_residual`` is used only when the column is blank.
    Decision slugs follow in recorded order. Identifier-only fields are never
    embedded. Malformed JSON contributes nothing rather than failing the read.
    Returns ``""`` when the row carries no prose.
    """
    import json

    summary: object = None
    if isinstance(structured_summary_json, str) and structured_summary_json.strip():
        try:
            summary = json.loads(structured_summary_json)
        except ValueError:
            summary = None
    if not isinstance(summary, dict):
        summary = {}
    parts: list[str] = []
    residual = _prose(prose_residual) or _prose(summary.get(_SUMMARY_PROSE_FIELD))
    if residual is not None:
        parts.append(residual)
    decisions = summary.get(_SUMMARY_DECISIONS_FIELD)
    for decision in decisions if isinstance(decisions, list) else ():
        slug = _prose(decision.get(_DECISION_PROSE_FIELD)) if isinstance(decision, dict) else None
        if slug is not None:
            parts.append(slug)
    seen: set[str] = set()
    unique = [part for part in parts if not (part in seen or seen.add(part))]
    return "\n".join(unique)


@dataclass(frozen=True)
class _CompactionAnchorInspection:
    # Never "lazily_embedded": that is decided later, by resolve_memory_query.
    state: AnchorStatus
    anchor: np.ndarray | None = None
    summary_text: str = ""
    # Identity and raw prose of the latest row, set for embedding_pending only.
    # A NULL compaction_id stays None (never "None") so the fallback refuses it.
    compaction_id: str | None = None
    prose_residual: str | None = None


def _inspect_compaction_anchor_state(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    provider: SupportsEmbed,
) -> _CompactionAnchorInspection:
    """Classify the latest compaction anchor for ``task_ref`` without writing.

    ``persisted`` is exactly :func:`load_compaction_anchor`. Otherwise a row
    carrying any anchor vector, stamp, or source hash failed verification and
    stays fail-closed (``stale_or_corrupt``); only a row with no anchor
    material at all is ``embedding_pending``.

    Both reads share one SQLite read snapshot ([CON-11]). A backfill that
    publishes between them therefore cannot make a valid anchor look like
    ``stale_or_corrupt``.
    """
    with _read_snapshot(conn):
        return _classify_compaction_anchor(conn, task_ref=task_ref, provider=provider)


@contextlib.contextmanager
def _read_snapshot(conn: sqlite3.Connection) -> Iterator[None]:
    """Hold one deferred read transaction across several SELECTs.

    A transaction the caller already opened is reused, because it already
    pins one snapshot. Otherwise a deferred ``BEGIN`` (which takes no write
    lock) is opened and then ended, leaving the connection's transaction
    state as it was.
    """
    if conn.in_transaction:
        yield
        return
    conn.execute("BEGIN")
    try:
        yield
    finally:
        if conn.in_transaction:
            conn.execute("COMMIT")


def _classify_compaction_anchor(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    provider: SupportsEmbed,
) -> _CompactionAnchorInspection:
    anchor = load_compaction_anchor(conn, task_ref=task_ref, provider=provider)
    if anchor is not None:
        return _CompactionAnchorInspection("persisted", anchor=anchor)
    columns = {column[1] for column in conn.execute("PRAGMA table_info(session_compactions)")}
    if not columns:
        return _CompactionAnchorInspection("no_compaction_row")
    anchor_material = [
        name
        for name in ("anchor_vector", "versioned_anchor_vector", "anchor_model_id", "anchor_source_hash")
        if name in columns
    ]
    text_columns = [name if name in columns else "NULL" for name in ("prose_residual", "structured_summary_json")]
    material_sql = ", ".join(f"{name} IS NOT NULL" for name in anchor_material) or "0"
    row = conn.execute(
        f"""SELECT compaction_id, {", ".join(text_columns)}, {material_sql}
            FROM session_compactions WHERE task_ref = ?
            ORDER BY created_at DESC, compaction_id DESC LIMIT 1""",
        (task_ref,),
    ).fetchone()
    if row is None:
        return _CompactionAnchorInspection("no_compaction_row")
    compaction_id, prose, summary_json, *material = tuple(row)
    if any(material):
        return _CompactionAnchorInspection("stale_or_corrupt")
    return _CompactionAnchorInspection(
        "embedding_pending",
        summary_text=compaction_summary_text(prose, summary_json),
        compaction_id=compaction_id,
        prose_residual=prose,
    )


def _stored_prose_residual_anchor(
    conn: sqlite3.Connection,
    *,
    inspection: _CompactionAnchorInspection,
    task_ref: str,
    provider: SupportsEmbed,
    model_id: str,
) -> np.ndarray | None:
    """Return the stored prose-residual vector of the latest compaction, or ``None`` (fail-closed).

    Only an ``embedding_pending`` row is eligible (``stale_or_corrupt`` never
    reaches here). The ``concept_embeddings`` row for that exact compaction_id
    is reused only when task_ref, model_id, dimension and the text hash of the
    current prose all match, and the vector is finite and non-zero. It is read
    through the caller's connection: no write and no provider call.
    """
    from .store import deserialize_vector, prefetch_owned_vector_blobs, resolve_vector_blob
    from .vector_codec import text_hash

    compaction_id = inspection.compaction_id
    prose = inspection.prose_residual
    if compaction_id is None or not isinstance(prose, str) or not prose.strip():
        return None
    row = conn.execute(
        """SELECT text_hash, dim, vector, model_id, task_ref FROM concept_embeddings
           WHERE entity_kind = ? AND entity_id = ?""",
        (_PROSE_RESIDUAL_ENTITY_KIND, compaction_id),
    ).fetchone()
    if row is None:
        return None
    stored_hash, stored_dim, blob, stored_model, stored_task = tuple(row)
    if (
        stored_model != model_id
        or stored_task != task_ref
        or stored_dim != provider.dim
        or stored_hash != text_hash(prose)
    ):
        return None
    payload = bytes(blob or b"")
    if not payload:
        owned_cache = prefetch_owned_vector_blobs(conn, [(stored_hash, stored_model)], expected_dim=stored_dim)
        payload = bytes(
            resolve_vector_blob(conn, blob, stored_hash, stored_model, owned_cache=owned_cache, expected_dim=stored_dim)
            or b""
        )
    if not payload:
        return None
    try:
        vector = deserialize_vector(payload, stored_dim)
    except ValueError:
        return None
    import numpy as np

    if vector.shape != (provider.dim,) or not np.isfinite(vector).all() or not np.any(vector):
        return None
    return vector


def _lazy_anchor_timeout_seconds(provider: SupportsEmbed) -> float:
    """Embed bound for a lazy anchor: the on-write bound, plus load when cold."""
    from .store import (
        DEFAULT_EMBED_LOAD_TIMEOUT_SECONDS,
        DEFAULT_ONWRITE_EMBED_TIMEOUT_SECONDS,
        _provider_is_warm,
        resolve_embed_load_timeout_seconds,
        resolve_onwrite_embed_timeout_seconds,
    )

    log = logging.getLogger("workbay_handoff_mcp")
    try:
        timeout = resolve_onwrite_embed_timeout_seconds()
    except ValueError as exc:
        log.warning("lazy_compaction_anchor invalid embed timeout, using default: %s", exc)
        timeout = DEFAULT_ONWRITE_EMBED_TIMEOUT_SECONDS
    if not _provider_is_warm(provider):
        try:
            timeout += resolve_embed_load_timeout_seconds()
        except ValueError as exc:
            log.warning("lazy_compaction_anchor invalid load timeout, using default: %s", exc)
            timeout += DEFAULT_EMBED_LOAD_TIMEOUT_SECONDS
    return timeout


def _lazy_embed_compaction_anchor(
    text: str,
    *,
    task_ref: str,
    min_score: float,
    provider: SupportsEmbed,
    model_id: str,
    semantic_mode: SemanticMode,
    cancel: threading.Event | None,
) -> np.ndarray | None:
    """Embed persisted compaction text as a read-only query anchor ([RES-02], [DATA-14]).

    Never writes the vector back. ``warm_only`` never cold-starts a provider.
    The wait is bounded by an abandonable daemon worker; a timeout, refusal,
    or provider failure returns ``None`` so the caller reports
    ``embedding_pending`` instead of stalling the hook or MCP call.
    """
    from ..bounded_call import run_with_daemon_timeout
    from .provider import truncate_embed_text
    from .scan import ScanCancelled, check_cancelled
    from .store import _provider_is_warm

    log = logging.getLogger("workbay_handoff_mcp")
    if semantic_mode == "warm_only" and not _provider_is_warm(provider):
        return None
    check_cancelled(cancel)
    timeout = _lazy_anchor_timeout_seconds(provider)
    capped = truncate_embed_text(text)
    context = contextvars.copy_context()
    try:
        resolved = run_with_daemon_timeout(
            lambda: context.run(
                _resolve_text_query,
                capped,
                min_score=min_score,
                provider=provider,
                model_id=model_id,
                semantic_mode=semantic_mode,
                cancel=cancel,
            ),
            timeout_seconds=timeout,
            timeout_message=f"lazy compaction anchor embed timed out after {timeout}s (task_ref={task_ref})",
        )
    except ScanCancelled:
        raise
    except TimeoutError as exc:
        log.warning("lazy_compaction_anchor_degraded task_ref=%s reason=timeout error=%s", task_ref, exc)
        return None
    except Exception as exc:  # provider failure degrades to embedding_pending ([AGT-10])
        log.warning(
            "lazy_compaction_anchor_degraded task_ref=%s reason=error error_type=%s", task_ref, type(exc).__name__
        )
        return None
    check_cancelled(cancel)
    if resolved.anchor is None:
        log.info("lazy_compaction_anchor_degraded task_ref=%s reason=%s", task_ref, resolved.note)
        return None
    import numpy as np

    vector = np.asarray(resolved.anchor, dtype="<f4").reshape(-1)
    if vector.size != provider.dim:
        log.warning(
            "lazy_compaction_anchor_degraded task_ref=%s reason=dim_mismatch dim=%s expected=%s",
            task_ref,
            vector.size,
            provider.dim,
        )
        return None
    return vector


def resolve_memory_query(
    conn: sqlite3.Connection,
    *,
    query_mode: QueryMode,
    value: str,
    min_score: float,
    provider: SupportsEmbed | None = None,
    semantic_mode: SemanticMode = "allow_cold",
    cancel: threading.Event | None = None,
    decode: VectorDecoder | None = None,
) -> MemoryQuery:
    from .provider import embedding_unavailable_reason
    from .scan import check_cancelled
    from .store import _resolve_provider

    check_cancelled(cancel)
    query = MemoryQuery(query_mode, min_score)
    if query_mode == "finding_id":
        loaded = _load_finding_query_vector(conn, value, decode)
        if loaded is None:
            if not _store_has_rows(conn):
                return replace(query, empty_status="store_empty", note="query_finding_not_embedded_and_store_empty")
            return replace(query, note="query_finding_not_embedded")
        stored_anchor, model_id, _, entity_id = loaded
        return replace(query, anchor=stored_anchor, model_id=model_id, exclude_finding_entity_id=entity_id)

    provider = provider if provider is not None else _resolve_provider()
    if provider is None:
        note = (
            "no_embedding_provider_for_free_text_query"
            if query_mode == "text"
            else "no_embedding_provider_for_task_anchor"
        )
        reason = embedding_unavailable_reason()
        return replace(
            query,
            empty_status="provider_unavailable",
            note=note,
            provider_unavailable_reason=(
                "disabled" if reason == "disabled" else "unconfigured" if reason == "unconfigured" else None
            ),
        )
    model_id = _provider_index_model_id(provider)
    if query_mode == "text":
        return _resolve_text_query(
            text=value,
            min_score=min_score,
            provider=provider,
            model_id=model_id,
            semantic_mode=semantic_mode,
            cancel=cancel,
        )

    inspection = _inspect_compaction_anchor_state(conn, task_ref=value, provider=provider)
    if inspection.anchor is not None:
        return replace(query, anchor=inspection.anchor, model_id=model_id, anchor_status="persisted")
    if inspection.state == "embedding_pending":
        # Stored residual vector first: it costs no provider call, so it wins over lazy embed.
        stored = _stored_prose_residual_anchor(
            conn, inspection=inspection, task_ref=value, provider=provider, model_id=model_id
        )
        if stored is not None:
            return replace(
                query,
                anchor=stored,
                model_id=model_id,
                anchor_status="persisted",
                anchor_source=PROSE_RESIDUAL_ANCHOR_SOURCE,
            )
    store_has_rows = _store_has_rows(conn)
    if inspection.state == "embedding_pending" and store_has_rows and inspection.summary_text:
        # A freshly recorded compaction skips synchronous embedding; rank
        # against its persisted summary text instead of reporting no anchor.
        lazy = _lazy_embed_compaction_anchor(
            inspection.summary_text,
            task_ref=value,
            min_score=min_score,
            provider=provider,
            model_id=model_id,
            semantic_mode=semantic_mode,
            cancel=cancel,
        )
        if lazy is not None:
            return replace(query, anchor=lazy, model_id=model_id, anchor_status="lazily_embedded")
    degraded = replace(query, model_id=model_id, note="anchor_unavailable", anchor_status=inspection.state)
    if not store_has_rows:
        return replace(degraded, empty_status="store_empty")
    return degraded


@dataclass
class _Membership:
    predicates: list[str]
    params: list[object]
    joins: str


def _finding_candidate_sql(conn: sqlite3.Connection) -> str:
    """Keep live findings and admit cold findings with renderable source text."""
    archive, key = SOURCE_ARCHIVES["review_findings"]
    kinds = ", ".join(f"'{kind}'" for kind in _FINDING_QUERY_KINDS)
    fields = " ".join(f"WHEN '{kind}' THEN f.{CONCEPT_SOURCES[kind][2]}" for kind in _FINDING_QUERY_KINDS)
    conn.create_function("workbay_has_snippet_text", 1, _has_snippet_text, deterministic=True)
    return f"""(c.entity_kind NOT IN ({kinds})
        OR EXISTS (SELECT 1 FROM review_findings WHERE id = c.entity_id)
        OR EXISTS (
            SELECT 1 FROM {archive} f WHERE f.{key} = c.entity_id AND CAST(f.{key} AS TEXT) = c.entity_id
              AND f.task_ref = c.task_ref AND workbay_has_snippet_text(CASE c.entity_kind {fields} END)
        ))"""


def _candidate_membership(
    tasks: frozenset[str] | None,
    plans: frozenset[str] | None,
    statuses: frozenset[str] | None,
    entity_kinds: tuple[str, ...],
) -> _Membership:
    predicates: list[str] = []
    params: list[object] = []
    for column, values in (
        ("c.task_ref", tasks),
        ("COALESCE(h.task_plan_path, json_extract(a.snapshot_json, '$.active.task_plan_path'))", plans),
        ("COALESCE(h.status, json_extract(a.snapshot_json, '$.active.status'))", statuses),
        ("c.entity_kind", entity_kinds or None),
    ):
        if values is not None:
            placeholders = ",".join("?" for _ in values)
            predicates.append(f"{column} IN ({placeholders})")
            params.extend(sorted(values))
    # A live field wins when present; NULL can still fall back to the archive.
    joins = (
        "LEFT JOIN handoff_state h ON h.task_ref = c.task_ref LEFT JOIN task_archives a ON a.task_ref = c.task_ref"
        if plans is not None or statuses is not None
        else ""
    )
    return _Membership(predicates, params, joins)


def _rank_scoped(
    conn: sqlite3.Connection,
    query: MemoryQuery,
    *,
    anchor: np.ndarray,
    model_id: str,
    membership: _Membership,
    task_ref: str | None,
    scope: RetrievalScope,
    limit: int,
    include_vectors: bool,
    residual_max_chars: int | None,
    cancel: threading.Event | None,
    decode: VectorDecoder | None,
) -> MemoryRanking:
    from .scan import concept_rows_exist, iter_concept_vector_chunks, reclaim_exclusion_sql, score_chunk

    predicates = [*membership.predicates, _finding_candidate_sql(conn)]
    params = list(membership.params)
    if query.exclude_finding_entity_id is not None:
        placeholders = ",".join("?" for _ in _FINDING_QUERY_KINDS)
        predicates.append(f"NOT (c.entity_id = ? AND c.entity_kind IN ({placeholders}))")
        params.extend((query.exclude_finding_entity_id, *_FINDING_QUERY_KINDS))
    if task_ref is not None:
        predicates.append("c.task_ref != ?" if scope == "prior" else "c.task_ref = ?")
        params.append(task_ref)

    # Only same-model vectors reach Python. A separate EXISTS probe can
    # distinguish foreign-model rows from a scope with no eligible candidates.
    model_match_count = 0
    scorable = False
    any_above = False
    top: list[RankedConcept] = []
    for chunk in iter_concept_vector_chunks(
        conn,
        model_id=model_id,
        dim=anchor.size,
        where_sql=predicates,
        params=params,
        joins_sql=membership.joins,
        chunk=RELATED_PRIOR_WORK_SCAN_CHUNK_ROWS,
        cancel=cancel,
        residual_max_chars=residual_max_chars,
        decode=decode,
    ):
        model_match_count += chunk.rows_seen
        scorable = scorable or bool(chunk.keys)
        candidates: list[RankedConcept] = []
        for index, (score, key) in enumerate(zip(score_chunk(chunk.matrix, anchor), chunk.keys, strict=True)):
            if not math.isfinite(score):
                continue
            above = score >= query.min_score
            any_above = any_above or above
            if above or include_vectors:
                vector = chunk.matrix[index].copy() if include_vectors else None
                candidates.append(RankedConcept(score, *key, vector))

        # Resident memory stays O(chunk + limit), including packet vectors.
        top = heapq.nsmallest(limit, [*top, *candidates], key=lambda row: (-row.score, row.entity_kind, row.entity_id))

    if any_above:
        return MemoryRanking(query, "ok_with_results", tuple(top), scorable=scorable)
    if model_match_count == 0:
        if membership.predicates and not concept_rows_exist(
            conn,
            predicates=membership.predicates,
            params=membership.params,
            joins_sql=membership.joins,
            cancel=cancel,
        ):
            return MemoryRanking(query, "no_results_above_threshold", note="no_candidates_after_include_filters")
        if concept_rows_exist(
            conn,
            predicates=["c.model_id != ?", reclaim_exclusion_sql(conn), *predicates],
            params=[model_id, *params],
            joins_sql=membership.joins,
            cancel=cancel,
        ):
            return MemoryRanking(query, "model_mismatch", note="no_candidates_share_query_model_id")
    note = None if scorable else "no_candidates_after_exclusions"
    return MemoryRanking(query, "no_results_above_threshold", tuple(top), note=note, scorable=scorable)


def rank_memory(
    conn: sqlite3.Connection,
    query: MemoryQuery,
    *,
    scope: RetrievalScope = "prior",
    task_ref: str | None = None,
    include_task_refs: Collection[str] | None = None,
    include_plan_paths: Collection[str] | None = None,
    include_statuses: Collection[str] | None = None,
    limit: int,
    include_vectors: bool = False,
    entity_kinds: tuple[str, ...] = (),
    residual_max_chars: int | None = COMPACTION_RESIDUAL_RANK_MAX_CHARS,
    cancel: threading.Event | None = None,
    decode: VectorDecoder | None = None,
) -> MemoryRanking:
    """Rank every query source through the same model check and cosine scan."""
    import numpy as np

    from .scan import check_cancelled

    check_cancelled(cancel)
    model_id = query.model_id
    if query.anchor is None or model_id is None:
        return MemoryRanking(query, query.empty_status, note=query.note)
    if not _store_has_rows(conn):
        return MemoryRanking(query, "store_empty")

    tasks = _normalize_include(include_task_refs)
    plans = _normalize_include(include_plan_paths)
    statuses = _normalize_include(include_statuses)
    if any(value is not None and not value for value in (tasks, plans, statuses)):
        return MemoryRanking(query, "no_results_above_threshold", note="no_candidates_after_exclusions")

    anchor = np.asarray(query.anchor, dtype="<f4").reshape(-1)
    if not np.isfinite(anchor).all() or not anchor.any():
        return MemoryRanking(query, "no_results_above_threshold", note="zero_query_vector")
    membership = _candidate_membership(tasks, plans, statuses, entity_kinds)

    def rank_for_task(ref: str | None) -> MemoryRanking:
        return _rank_scoped(
            conn,
            query,
            anchor=anchor,
            model_id=model_id,
            membership=membership,
            task_ref=ref,
            scope=scope,
            limit=limit,
            include_vectors=include_vectors,
            residual_max_chars=residual_max_chars,
            cancel=cancel,
            decode=decode,
        )

    primary = rank_for_task(task_ref)
    if scope == "related" and task_ref is not None and not primary.scorable:
        related = resolve_related_task_ref_for_reinjection(conn, task_ref)
        if related is not None:
            fallback = rank_for_task(related)
            if fallback.scorable:
                return replace(fallback, fallback_scope="related_tasks")
            if fallback.status == "model_mismatch":
                return fallback
    return primary


def _validate_request(
    mode: RetrievalMode,
    scope: RetrievalScope,
    text: str | None,
    finding_id: str | None,
    task_ref: str | None,
    limit: int,
    min_score: float,
    budget_chars: int | None,
) -> tuple[QueryMode, str]:
    if mode not in ("hits", "packet"):
        raise RetrievalValidationError("mode", "Choose hits or packet.")
    if scope not in ("prior", "task", "related"):
        raise RetrievalValidationError("scope", "Choose prior, task, or related.")
    if budget_chars is not None:
        if mode != "packet":
            raise RetrievalValidationError("budget_chars", "budget_chars requires mode='packet'.")
        if not REFRESH_BUDGET_CHARS_MIN <= budget_chars <= REFRESH_BUDGET_CHARS_MAX:
            raise RetrievalValidationError(
                "budget_chars",
                f"budget_chars must be between {REFRESH_BUDGET_CHARS_MIN} and {REFRESH_BUDGET_CHARS_MAX}.",
            )
    sources: tuple[tuple[QueryMode, str | None], ...] = (
        ("text", text),
        ("finding_id", finding_id),
        ("task_ref", task_ref),
    )
    supplied = [(name, value) for name, value in sources if value is not None]
    if len(supplied) != 1 or not supplied[0][1].strip():
        raise RetrievalValidationError("query", "Supply exactly one non-blank text, finding_id, or task_ref.")
    if limit < 1:
        raise RetrievalValidationError("limit", "limit must be >= 1.")
    if not math.isfinite(min_score):
        raise RetrievalValidationError("min_score", "min_score must be finite.")
    name, value = supplied[0]
    return name, value.strip()


def _task_anchor_sources(query: MemoryQuery) -> list[str]:
    if query.anchor is None:
        return []
    if query.anchor_source is not None:
        return [query.anchor_source]
    return ["compaction_summary_text"] if query.anchor_status == "lazily_embedded" else ["persisted_compaction"]


def is_optional_embeddings_import_error(exc: ImportError) -> bool:
    """Identify import failures from the optional embedding runtime."""
    return (exc.name or "").split(".", 1)[0] in {"numpy", "onnxruntime", "tokenizers"}


def is_optional_embeddings_entry_import_error(exc: ImportError, entry_module: str) -> bool:
    """Also allow the explicitly imported embeddings module to be absent."""
    return is_optional_embeddings_import_error(exc) or (
        isinstance(exc, ModuleNotFoundError) and exc.name in {__package__, f"{__package__}.{entry_module}"}
    )


def _memory_without_embeddings(
    exc: ImportError, *, request_data: dict[str, Any], task_ref: str | None
) -> dict[str, Any]:
    data = {
        **request_data,
        "task_ref": task_ref,
        "status": "provider_unavailable",
        "results": [],
        "query_model_id": None,
        "note": f"embeddings_extra_not_installed:{exc.name}",
        "fallback_scope": None,
    }
    if request_data["mode"] == "packet":
        from ..compaction import EMBEDDINGS_INSTALL_HINT

        data["semantic_reinjection"] = {
            "status": "degraded",
            "skip_reason": "deps_or_model_missing",
            "detail": str(exc),
            "remedy": EMBEDDINGS_INSTALL_HINT,
        }
        data["relevant_lines"] = []
    return data


def retrieve_memory(
    *,
    mode: RetrievalMode = "hits",
    scope: RetrievalScope = "prior",
    text: str | None = None,
    finding_id: str | None = None,
    task_ref: str | None = None,
    include_task_refs: Collection[str] | None = None,
    include_plan_paths: Collection[str] | None = None,
    include_statuses: Collection[str] | None = None,
    limit: int = DEFAULT_RELATED_PRIOR_WORK_LIMIT,
    min_score: float = DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE,
    budget_chars: int | None = None,
    cancel: threading.Event | None = None,
) -> dict[str, Any]:
    """Read advisory memory. Packet mode packs a subset of the same ranked hits."""
    query_mode, value = _validate_request(mode, scope, text, finding_id, task_ref, limit, min_score, budget_chars)
    from ..shared_primitives import _resolve_task_ref
    from ..shared_schema import _get_db_connection

    context_ref = value if query_mode == "task_ref" else None
    request_data = {
        "mode": mode,
        "scope": scope,
        "task_ref": context_ref,
        "query_mode": query_mode,
        "min_score": min_score,
    }
    try:
        from .scan import check_cancelled
    except ImportError as exc:
        if not is_optional_embeddings_entry_import_error(exc, "scan"):
            raise
        return _memory_without_embeddings(exc, request_data=request_data, task_ref=context_ref)

    try:
        with retrieval_slot(cancel) as (acquired, token):
            if not acquired:
                raise RetrievalBusyError(RELATED_PRIOR_WORK_BUSY_NOTE)
            with _get_db_connection() as conn:
                if context_ref is None and scope != "prior":
                    try:
                        context_ref = _resolve_task_ref(conn, None)
                    except ValueError as exc:
                        raise RetrievalValidationError(
                            "scope",
                            "Task and related scopes require an active task or a task_ref query.",
                        ) from exc
                query = resolve_memory_query(conn, query_mode=query_mode, value=value, min_score=min_score, cancel=token)
                ranking = rank_memory(
                    conn,
                    query,
                    scope=scope,
                    task_ref=context_ref,
                    include_task_refs=include_task_refs,
                    include_plan_paths=include_plan_paths,
                    include_statuses=include_statuses,
                    limit=limit,
                    include_vectors=mode == "packet",
                    cancel=token,
                )
                data: dict[str, Any] = {
                    **request_data,
                    "task_ref": context_ref,
                    "status": ranking.status,
                    "results": [asdict(hit) for hit in ranking.hits(conn, cancel=token)],
                    "query_model_id": query.model_id,
                    "note": ranking.note,
                    "fallback_scope": ranking.fallback_scope,
                }
                if query.anchor_status is not None:
                    data["anchor_status"] = query.anchor_status
                if mode == "packet":
                    from .reinjection import ReinjectionConfig, pack_ranked_memory, render_readable_relevant_lines

                    check_cancelled(token)
                    config = replace(ReinjectionConfig.from_env(), min_score=min_score)
                    budget = config.refresh_budget_chars if budget_chars is None else budget_chars
                    packet = pack_ranked_memory(
                        conn,
                        ranking,
                        config=config,
                        budget=budget,
                        anchor_sources=_task_anchor_sources(query) if query_mode == "task_ref" else [],
                        provider_unavailable_reason=query.provider_unavailable_reason,
                        cancel=token,
                    )
                    data["semantic_reinjection"] = packet.to_dict()
                    data["relevant_lines"] = render_readable_relevant_lines(
                        packet.selected, packet.skip_reason, budget_chars=budget, anchor_status=packet.anchor_status
                    )
    except ImportError as exc:
        if not is_optional_embeddings_import_error(exc):
            raise
        return _memory_without_embeddings(exc, request_data=request_data, task_ref=context_ref)
    return data
