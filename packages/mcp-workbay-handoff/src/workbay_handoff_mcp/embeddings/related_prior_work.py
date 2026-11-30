"""Compatibility adapter for advisory related prior work.

Retrieved hits are for human or agent reading. They never gate, filter,
auto-close, or auto-link handoff records. Read the typed status rather than
interpreting an empty results list as success ([OBS-08]).
"""

from __future__ import annotations

import sqlite3
import threading
from collections.abc import Collection
from dataclasses import asdict, dataclass
from typing import Any, Literal

from .retrieval import (
    COMPACTION_RESIDUAL_RANK_MAX_CHARS as COMPACTION_RESIDUAL_RANK_MAX_CHARS,
)
from .retrieval import (
    DEFAULT_RELATED_PRIOR_WORK_LIMIT as DEFAULT_RELATED_PRIOR_WORK_LIMIT,
)
from .retrieval import (
    DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE as DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE,
)
from .retrieval import (
    DEFAULT_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS as DEFAULT_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS,
)
from .retrieval import (
    ENV_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS as ENV_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS,
)
from .retrieval import (
    RELATED_PRIOR_WORK_BUSY_NOTE as RELATED_PRIOR_WORK_BUSY_NOTE,
)
from .retrieval import (
    RELATED_PRIOR_WORK_SCAN_CHUNK_ROWS as RELATED_PRIOR_WORK_SCAN_CHUNK_ROWS,
)
from .retrieval import (
    MemoryHit as RelatedPriorWorkHit,
)
from .retrieval import (
    RetrievalStatus,
    _normalize_include,
    rank_memory,
    resolve_memory_query,
    retrieval_slot,
)
from .retrieval import (
    SemanticMode as SemanticMode,
)
from .retrieval import (
    cancellation_scope as cancellation_scope,
)
from .retrieval import (
    resolve_queue_timeout_seconds as resolve_queue_timeout_seconds,
)
from .store import SupportsEmbed, concept_embedding_coverage, deserialize_vector

RelatedPriorWorkStatus = Literal[RetrievalStatus, "busy"]


@dataclass(frozen=True)
class RelatedPriorWorkResult:
    """Typed retrieval outcome — always inspect ``status`` before ``results``."""

    status: RelatedPriorWorkStatus
    results: tuple[RelatedPriorWorkHit, ...]
    min_score: float
    query_mode: Literal["finding_id", "text"] | None = None
    query_model_id: str | None = None
    note: str | None = None
    coverage: dict[str, object] | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "results": [asdict(h) for h in self.results],
            "min_score": self.min_score,
            "query_mode": self.query_mode,
            "query_model_id": self.query_model_id,
            "note": self.note,
            "coverage": self.coverage,
        }


def find_related_prior_work(
    conn: sqlite3.Connection,
    *,
    text: str | None = None,
    finding_id: str | None = None,
    task_ref: str | None = None,
    include_task_refs: Collection[str] | None = None,
    include_plan_paths: Collection[str] | None = None,
    include_statuses: Collection[str] | None = None,
    limit: int = DEFAULT_RELATED_PRIOR_WORK_LIMIT,
    min_score: float = DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE,
    provider: SupportsEmbed | None = None,
    cancel: threading.Event | None = None,
    semantic_mode: SemanticMode = "allow_cold",
) -> RelatedPriorWorkResult:
    """Retrieve advisory prior art and report source-derived global coverage.

    Exactly one of text or finding_id supplies the query. The legacy task_ref
    excludes that task's rows. Coverage counts every source concept regardless
    of the candidate membership filters and can be pending after successful
    ranking. Cancellation stops either the rank scan or the coverage census.
    """
    raw_text = str(text).strip() if text is not None else ""
    raw_finding = str(finding_id).strip() if finding_id is not None else ""
    if bool(raw_text) == bool(raw_finding):
        raise ValueError("exactly one of text= or finding_id= is required")
    if limit < 0:
        raise ValueError("limit must be >= 0")
    if semantic_mode not in ("warm_only", "allow_cold"):
        raise ValueError(f"semantic_mode must be 'warm_only' or 'allow_cold', got {semantic_mode!r}")

    query_mode: Literal["finding_id", "text"] = "finding_id" if raw_finding else "text"
    query = resolve_memory_query(
        conn,
        query_mode=query_mode,
        value=raw_finding or raw_text,
        min_score=min_score,
        provider=provider,
        cancel=cancel,
        semantic_mode=semantic_mode,
        decode=deserialize_vector,
    )
    ranking = rank_memory(
        conn,
        query,
        task_ref=(task_ref.strip() or None) if task_ref is not None else None,
        include_task_refs=include_task_refs,
        include_plan_paths=include_plan_paths,
        include_statuses=include_statuses,
        limit=limit,
        cancel=cancel,
        decode=deserialize_vector,
    )
    return RelatedPriorWorkResult(
        status=ranking.status,
        results=ranking.hits(conn, cancel=cancel),
        min_score=min_score,
        query_mode=query_mode,
        query_model_id=query.model_id,
        note=ranking.note,
        coverage=concept_embedding_coverage(conn, query.model_id, cancel=cancel),
    )


def _busy_payload(
    *,
    text: str | None,
    finding_id: str | None,
    min_score: float,
) -> dict[str, Any]:
    """Typed degrade when the bounded single-flight wait is exhausted.

    Nothing was ranked or counted, so coverage is ``unknown`` (not a claim).
    """
    has_text = text is not None and str(text).strip() != ""
    has_finding = finding_id is not None and str(finding_id).strip() != ""
    result = RelatedPriorWorkResult(
        status="busy",
        results=(),
        min_score=min_score,
        query_mode="finding_id" if has_finding else "text" if has_text else None,
        note=RELATED_PRIOR_WORK_BUSY_NOTE,
        coverage={
            "status": "unknown",
            "model_id": None,
            "total": None,
            "current": None,
            "pending": None,
            "scope": "all_source_concepts",
        },
    )
    return result.as_dict()


def find_related_prior_work_public(
    *,
    text: str | None = None,
    finding_id: str | None = None,
    task_ref: str | None = None,
    include_task_refs: Collection[str] | None = None,
    include_plan_paths: Collection[str] | None = None,
    include_statuses: Collection[str] | None = None,
    limit: int = DEFAULT_RELATED_PRIOR_WORK_LIMIT,
    min_score: float = DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE,
    provider: SupportsEmbed | None = None,
    cancel: threading.Event | None = None,
    semantic_mode: SemanticMode = "allow_cold",
) -> dict[str, Any]:
    """Package-level entry: open the handoff DB and return a JSON-friendly dict.

    Keyword-only. See :func:`find_related_prior_work` for semantics. Public
    callers receive ``empty_membership_filter`` for an explicitly empty include
    collection so it cannot be confused with exclusions removing candidates.

    Single-flight ([RES-04], [CAL-02]): embed + rank + coverage run under one
    process-wide lock, so N concurrent callers hold one scan working set, not
    N. A second caller is queued, not refused: it waits, then gets the same
    ranking. The wait is bounded by :func:`resolve_queue_timeout_seconds`
    (``WORKBAY_HANDOFF_RELATED_PRIOR_WORK_QUEUE_TIMEOUT_SECONDS``, default
    30 s); only exhausting it degrades, to the typed status ``busy`` with note
    ``single_flight_wait_exhausted`` and ``unknown`` coverage.

    ``cancel`` (default: the token installed by :func:`cancellation_scope`)
    is checked while queued and between scan chunks; once set the call raises
    :class:`~workbay_handoff_mcp.embeddings.scan.ScanCancelled`.
    """
    from workbay_handoff_mcp.shared_schema import _get_db_connection

    with retrieval_slot(cancel) as (acquired, token):
        if not acquired:
            return _busy_payload(text=text, finding_id=finding_id, min_score=min_score)
        with _get_db_connection() as conn:
            result = find_related_prior_work(
                conn,
                text=text,
                finding_id=finding_id,
                task_ref=task_ref,
                include_task_refs=include_task_refs,
                include_plan_paths=include_plan_paths,
                include_statuses=include_statuses,
                limit=limit,
                min_score=min_score,
                provider=provider,
                cancel=token,
                semantic_mode=semantic_mode,
            )
        payload = result.as_dict()
        if result.note == "no_candidates_after_exclusions" and any(
            (normalized := _normalize_include(value)) is not None and not normalized
            for value in (include_task_refs, include_plan_paths, include_statuses)
        ):
            payload["note"] = "empty_membership_filter"
        return payload
