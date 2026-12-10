"""Readable semantic reinjection: resolve, select, render, packet (internal)."""

from __future__ import annotations

import json
import os
import re
import sqlite3
from collections.abc import Collection, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from threading import Event
from typing import Literal, cast

import numpy as np

from .ranking import ScoredConceptVector, compose_anchor
from .retrieval import (
    DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE,
    AnchorStatus,
    MemoryQuery,
    MemoryRanking,
    rank_memory,
    resolve_memory_source,
)
from .retrieval import (
    REFRESH_BUDGET_CHARS_MAX as REFRESH_BUDGET_CHARS_MAX,
)
from .retrieval import (
    REFRESH_BUDGET_CHARS_MIN as REFRESH_BUDGET_CHARS_MIN,
)
from .retrieval import (
    ResolvedConceptSource as ResolvedConceptSource,
)
from .retrieval import (
    resolve_related_task_ref_for_reinjection as resolve_related_task_ref_for_reinjection,
)
from .scan import check_cancelled
from .store import SupportsEmbed
from .store import text_hash as text_hash

SkipReason = Literal[
    "disabled",
    "unconfigured",
    "deps_or_model_missing",
    "provider_unavailable",
    "anchor_unavailable",
    "no_embeddings",
    "below_threshold",
    "budget_exhausted",
    "reservation_capped",
    "redundancy_filtered",
    "source_unresolved",
    "dedupe_unavailable",
    "already_reinjected",
    "error",
]

# Rendered relevant-line shape: header, then "- " + LABEL + ": " + SNIPPET.
# Labels are unbounded in the live DB (finding ids max 155, decision ids max
# 3541), so the floor is exact only after this cap. Truncation uses the
# existing single-character ellipsis; the snippet still carries [kind:id].
RELEVANT_HEADER_LINE = "relevant:"
RENDERED_LABEL_CAP = 48
ELLIPSIS_MARKER = "…"


def render_concept_label(label: str, *, cap: int = RENDERED_LABEL_CAP) -> str:
    """Bound a concept label to ``cap`` characters, truncating with ellipsis."""
    text = str(label or "")
    if cap <= 0:
        return ""
    if len(text) <= cap:
        return text
    if cap == 1:
        return ELLIPSIS_MARKER
    return text[: cap - 1] + ELLIPSIS_MARKER


def one_result_floor_chars(snippet_chars: int) -> int:
    """Exact occupancy of the header plus one capped-label result line.

    Occupancy is header line length (including the joining newline) + 2
    (``'- '``) + label cap + 2 (``': '``) + the configured snippet budget.
    """
    header_line_length = len(RELEVANT_HEADER_LINE) + 1
    return header_line_length + 2 + RENDERED_LABEL_CAP + 2 + max(0, int(snippet_chars))


ResultStatus = Literal["selected", "skipped", "degraded"]

_REF_KINDS = {
    "decision.rationale": "decision",
    "finding.description": "finding",
    "finding.fix": "finding",
    "finding.resolution_notes": "finding",
    "blocker.description": "blocker",
    "compaction.prose_residual": "compaction",
}


def _clamp_int(value: str | None, *, default: int, lo: int, hi: int) -> int:
    if value is None or not str(value).strip():
        return default
    try:
        parsed = int(value)
    except ValueError:
        return default
    return parsed if lo <= parsed <= hi else default


def _clamp_float(value: str | None, *, default: float, lo: float, hi: float) -> float:
    if value is None or not str(value).strip():
        return default
    try:
        parsed = float(value)
    except ValueError:
        return default
    return parsed if lo <= parsed <= hi else default


@dataclass(frozen=True)
class ReinjectionConfig:
    max_concepts: int = 8
    candidate_pool: int = 32
    min_score: float = DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE
    max_score_drop: float = 0.20
    mmr_relevance_weight: float = 0.70
    max_redundancy: float = 0.92
    snippet_chars: int = 120
    notify_allowance_chars: int = 220
    refresh_budget_chars: int = 1500

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> ReinjectionConfig:
        source = env if env is not None else os.environ
        max_concepts = _clamp_int(source.get("WORKBAY_REINJECT_SEMANTIC_TOP_K"), default=8, lo=1, hi=32)
        candidate_pool = _clamp_int(source.get("WORKBAY_REINJECT_SEMANTIC_CANDIDATE_POOL"), default=32, lo=1, hi=256)
        if candidate_pool < max_concepts:
            candidate_pool = max_concepts
        return cls(
            max_concepts=max_concepts,
            candidate_pool=candidate_pool,
            min_score=_clamp_float(
                source.get("WORKBAY_REINJECT_SEMANTIC_MIN_SCORE"),
                default=DEFAULT_RELATED_PRIOR_WORK_MIN_SCORE,
                lo=-1.0,
                hi=1.0,
            ),
            max_score_drop=_clamp_float(
                source.get("WORKBAY_REINJECT_SEMANTIC_MAX_SCORE_DROP"), default=0.20, lo=0.0, hi=2.0
            ),
            mmr_relevance_weight=_clamp_float(
                source.get("WORKBAY_REINJECT_SEMANTIC_MMR_WEIGHT"), default=0.70, lo=0.0, hi=1.0
            ),
            max_redundancy=_clamp_float(
                source.get("WORKBAY_REINJECT_SEMANTIC_MAX_REDUNDANCY"), default=0.92, lo=-1.0, hi=1.0
            ),
            snippet_chars=_clamp_int(source.get("WORKBAY_REINJECT_SEMANTIC_SNIPPET_CHARS"), default=120, lo=40, hi=500),
            notify_allowance_chars=_clamp_int(
                source.get("WORKBAY_REINJECT_NOTIFY_ALLOWANCE_CHARS"), default=220, lo=80, hi=500
            ),
            refresh_budget_chars=_clamp_int(
                source.get("WORKBAY_REINJECT_SEMANTIC_REFRESH_BUDGET_CHARS"),
                default=1500,
                lo=REFRESH_BUDGET_CHARS_MIN,
                hi=REFRESH_BUDGET_CHARS_MAX,
            ),
        )


@dataclass(frozen=True)
class SelectedConcept:
    kind: str
    id: str
    label: str
    snippet: str
    score: float
    emitted_chars: int


@dataclass
class SemanticReinjectionResult:
    status: ResultStatus
    skip_reason: SkipReason | None
    model_id: str | None
    selected: list[SelectedConcept] = field(default_factory=list)
    chars_used: int = 0
    chars_budget: int = 0
    score_hi: float | None = None
    score_lo: float | None = None
    anchor_sources: list[str] = field(default_factory=list)
    effective_config: dict[str, object] = field(default_factory=dict)
    # Set when the packet was built from a linked/related task after the target
    # task had zero ranked candidates (cold-start fallback; PR-0105-03).
    fallback_scope: str | None = None
    # Provenance of a task_ref anchor (C3 / #64). Additive: omitted from
    # to_dict() while None so existing payloads keep their exact shape.
    anchor_status: AnchorStatus | None = None

    def to_dict(self) -> dict[str, object]:
        payload = asdict(self)
        if payload.get("anchor_status") is None:
            payload.pop("anchor_status", None)
        return cast(
            "dict[str, object]",
            json.loads(json.dumps(payload, sort_keys=True, separators=(",", ":"))),
        )


def _ref_kind(entity_kind: str) -> str:
    return _REF_KINDS.get(entity_kind, entity_kind.split(".", 1)[0])


def resolve_concept_sources(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    keys: Sequence[tuple[str, str]],
) -> list[ResolvedConceptSource]:
    return [
        source
        for entity_kind, entity_id in keys
        if entity_kind in _REF_KINDS
        and (source := resolve_memory_source(conn, entity_kind, entity_id, task_ref, require_fresh=True)) is not None
    ]


def sanitize_snippet(text: str) -> str:
    collapsed = re.sub(r"\s+", " ", text.strip())
    collapsed = collapsed.replace("```", "'''")
    collapsed = collapsed.replace("`", "'")
    collapsed = "".join(ch for ch in collapsed if ch >= " " or ch == " ")
    return collapsed.strip()


def render_snippet(text: str, *, ref_kind: str, ref_id: str, snippet_chars: int) -> str:
    clean = sanitize_snippet(text)
    suffix = f" [{ref_kind}:{ref_id}]"
    snippet_chars = max(0, snippet_chars)
    if len(suffix) > snippet_chars:
        # Keep the display reference within the same cap as the prose. The
        # complete provenance remains in SelectedConcept.id, not this preview.
        if snippet_chars < 2:
            return ELLIPSIS_MARKER[:snippet_chars]
        return render_concept_label(suffix[:-1], cap=snippet_chars - 1) + "]"
    body_budget = max(0, snippet_chars - len(suffix))
    if len(clean) <= body_budget:
        body = clean
    else:
        cut = clean[:body_budget]
        if " " in cut:
            cut = cut.rsplit(" ", 1)[0]
        body = cut.rstrip()
    return f"{body}{suffix}"


def _max_redundancy(candidate: np.ndarray, selected: list[np.ndarray], seeds: list[np.ndarray]) -> float:
    peers = selected + seeds
    if not peers:
        return 0.0
    sims = [float(np.dot(candidate, peer)) for peer in peers]
    return max(sims)


def select_concepts(
    candidates: Sequence[ScoredConceptVector],
    *,
    resolved: Mapping[tuple[str, str], ResolvedConceptSource],
    seed_vectors: Sequence[np.ndarray],
    config: ReinjectionConfig,
    chars_budget: int,
    provider: SupportsEmbed | None = None,
) -> list[SelectedConcept]:
    del provider  # reserved for future seed embedding in packet builder
    if not candidates:
        return []
    filtered = [c for c in candidates if c.score >= config.min_score]
    if not filtered:
        return []
    filtered.sort(key=lambda c: (-c.score, c.entity_kind, c.entity_id))
    top_score = filtered[0].score
    windowed = [c for c in filtered if c.score >= top_score - config.max_score_drop]
    remaining = list(windowed)
    selected_vectors: list[np.ndarray] = []
    seed_dim = candidates[0].vector.shape[0] if candidates else 0
    seeds = [
        np.asarray(v, dtype="<f4").reshape(-1)
        for v in seed_vectors
        if np.asarray(v, dtype="<f4").reshape(-1).shape[0] == seed_dim
    ]
    chosen: list[SelectedConcept] = []
    chars_used = 0
    lam = config.mmr_relevance_weight

    while remaining and len(chosen) < config.max_concepts:
        best_idx = -1
        best_mmr = float("-inf")
        for idx, candidate in enumerate(remaining):
            redundancy = _max_redundancy(candidate.vector, selected_vectors, seeds)
            if redundancy > config.max_redundancy and (selected_vectors or seeds):
                continue
            mmr = lam * candidate.score - (1.0 - lam) * redundancy
            if mmr > best_mmr:
                best_mmr = mmr
                best_idx = idx
        if best_idx < 0:
            break
        candidate = remaining.pop(best_idx)
        source = resolved.get((candidate.entity_kind, candidate.entity_id))
        if source is None:
            continue
        ref_kind = _ref_kind(candidate.entity_kind)
        snippet = render_snippet(
            source.text,
            ref_kind=ref_kind,
            ref_id=candidate.entity_id,
            snippet_chars=config.snippet_chars,
        )
        display_label = render_concept_label(source.label)
        line_chars = len(f"- {display_label}: {snippet}")
        if not chosen:
            needed = len(f"{RELEVANT_HEADER_LINE}\n") + line_chars
        else:
            needed = 1 + line_chars
        if chars_used + needed > chars_budget:
            continue
        emitted = needed
        chosen.append(
            SelectedConcept(
                kind=ref_kind,
                id=candidate.entity_id,
                label=display_label,
                snippet=snippet,
                score=candidate.score,
                emitted_chars=emitted,
            )
        )
        selected_vectors.append(candidate.vector)
        chars_used += emitted
    return chosen


def _infer_skip_reason(
    candidates: Sequence[ScoredConceptVector],
    resolved: Mapping[tuple[str, str], ResolvedConceptSource],
    *,
    config: ReinjectionConfig,
    chars_budget: int,
    seed_vectors: Sequence[np.ndarray],
) -> SkipReason:
    eligible = [c for c in candidates if c.score >= config.min_score and (c.entity_kind, c.entity_id) in resolved]
    if not eligible:
        if any(c.score >= config.min_score for c in candidates):
            return "source_unresolved"
        return "below_threshold"
    eligible.sort(key=lambda c: (-c.score, c.entity_kind, c.entity_id))
    top_score = eligible[0].score
    eligible = [c for c in eligible if c.score >= top_score - config.max_score_drop]
    header = len(f"{RELEVANT_HEADER_LINE}\n")
    fits_alone = False
    selectable = False
    seed_dim = eligible[0].vector.shape[0]
    seeds = [
        np.asarray(v, dtype="<f4").reshape(-1)
        for v in seed_vectors
        if np.asarray(v, dtype="<f4").reshape(-1).shape[0] == seed_dim
    ]
    for candidate in eligible:
        source = resolved[(candidate.entity_kind, candidate.entity_id)]
        ref_kind = _ref_kind(candidate.entity_kind)
        snippet = render_snippet(
            source.text,
            ref_kind=ref_kind,
            ref_id=candidate.entity_id,
            snippet_chars=config.snippet_chars,
        )
        display_label = render_concept_label(source.label)
        line_chars = len(f"- {display_label}: {snippet}")
        if header + line_chars <= chars_budget:
            fits_alone = True
            redundancy = _max_redundancy(candidate.vector, [], seeds)
            if redundancy <= config.max_redundancy or not seeds:
                selectable = True
    if not fits_alone:
        return "budget_exhausted"
    if not selectable:
        return "redundancy_filtered"
    return "budget_exhausted"


# Skip reasons that are a degrade, not "nothing relevant". Stated on the
# rendered surface so a dead provider cannot impersonate an empty selection.
_DEGRADE_SKIP_REASONS: frozenset[str] = frozenset(
    {
        "disabled",
        "unconfigured",
        "deps_or_model_missing",
        "provider_unavailable",
        "anchor_unavailable",
        "no_embeddings",
        "error",
    }
)


# Anchor states that explain an ``anchor_unavailable`` skip. Rendered next to
# the reason so a pending embed is distinguishable from a missing or rejected
# compaction anchor ([AGT-10]).
_ANCHOR_UNAVAILABLE_DETAILS: frozenset[str] = frozenset({"embedding_pending", "no_compaction_row", "stale_or_corrupt"})


def render_readable_relevant_lines(
    selected: Sequence[SelectedConcept],
    skip_reason: SkipReason | None = None,
    *,
    budget_chars: int | None = None,
    anchor_status: AnchorStatus | None = None,
) -> list[str]:
    """Render packed concepts, or a degradation line if it fits the budget.

    With ``anchor_status`` set on an ``anchor_unavailable`` skip, the line
    names the anchor state; it falls back to the bare reason when the detailed
    line does not fit the budget.
    """
    if selected:
        lines = [RELEVANT_HEADER_LINE]
        for item in selected:
            lines.append(f"- {render_concept_label(item.label)}: {item.snippet}")
        return lines
    if skip_reason in _DEGRADE_SKIP_REASONS:
        candidates = [f"{RELEVANT_HEADER_LINE} skipped ({skip_reason})"]
        if skip_reason == "anchor_unavailable" and anchor_status in _ANCHOR_UNAVAILABLE_DETAILS:
            candidates.insert(0, f"{RELEVANT_HEADER_LINE} skipped ({skip_reason}: {anchor_status})")
        for line in candidates:
            if budget_chars is None or len(line) <= budget_chars:
                return [line]
    return []


def build_semantic_reinjection_packet(
    conn: sqlite3.Connection,
    *,
    task_ref: str,
    provider: SupportsEmbed | None,
    persisted_anchor: np.ndarray | None,
    visible_texts: Sequence[str],
    semantic_content_budget_chars: int,
    config: ReinjectionConfig,
    entity_kinds: tuple[str, ...] | None = None,
    provider_unavailable_reason: SkipReason | None = None,
) -> SemanticReinjectionResult:
    """Adapt a legacy refresh anchor and its rendering preferences to shared retrieval."""
    anchor_sources: list[str] = []
    if provider is None:
        query = MemoryQuery("task_ref", config.min_score, empty_status="provider_unavailable")
    else:
        if persisted_anchor is not None and np.asarray(persisted_anchor).size == provider.dim:
            anchor_sources.append("persisted_compaction")
        if any(str(text).strip() for text in visible_texts):
            anchor_sources.append("visible_text")
        anchor = compose_anchor(provider, persisted_anchor=persisted_anchor, texts=list(visible_texts))
        query = MemoryQuery("task_ref", config.min_score, anchor, provider.model_id)
    fetch_pool = min(256, config.candidate_pool * 8)
    ranking = rank_memory(
        conn,
        query,
        scope="related",
        task_ref=task_ref,
        limit=fetch_pool,
        include_vectors=True,
        entity_kinds=entity_kinds or tuple(_REF_KINDS),
        residual_max_chars=None,
    )
    return pack_ranked_memory(
        conn,
        ranking,
        config=config,
        budget=max(0, int(semantic_content_budget_chars)),
        anchor_sources=anchor_sources,
        visible_texts=visible_texts,
        seed_provider=provider,
        provider_unavailable_reason=provider_unavailable_reason,
        renderable_kinds=_REF_KINDS,
    )


def pack_ranked_memory(
    conn: sqlite3.Connection,
    ranking: MemoryRanking,
    *,
    config: ReinjectionConfig,
    budget: int,
    anchor_sources: list[str],
    visible_texts: Sequence[str] = (),
    seed_provider: SupportsEmbed | None = None,
    provider_unavailable_reason: SkipReason | None = None,
    renderable_kinds: Collection[str] | None = None,
    cancel: Event | None = None,
) -> SemanticReinjectionResult:
    """Diversify and pack ranked concepts whose current source can be verified."""
    check_cancelled(cancel)
    result = SemanticReinjectionResult(
        status="skipped",
        skip_reason=None,
        model_id=ranking.query.model_id,
        chars_budget=budget,
        fallback_scope=ranking.fallback_scope,
        anchor_sources=anchor_sources,
        anchor_status=ranking.anchor_status,
        effective_config=asdict(config),
    )
    if ranking.status == "provider_unavailable":
        result.skip_reason = provider_unavailable_reason or "provider_unavailable"
        return result
    if ranking.query.anchor is None:
        result.skip_reason = "anchor_unavailable"
        return result
    if not ranking.candidates:
        result.skip_reason = "below_threshold" if ranking.scorable else "no_embeddings"
        return result

    ranked = [
        ScoredConceptVector(row.entity_kind, row.entity_id, row.score, row.vector)
        for row in ranking.candidates
        if row.vector is not None
    ]
    resolved: dict[tuple[str, str], ResolvedConceptSource] = {}
    for row in ranking.candidates:
        if renderable_kinds is not None and row.entity_kind not in renderable_kinds:
            continue
        check_cancelled(cancel)
        source = resolve_memory_source(conn, row.entity_kind, row.entity_id, row.task_ref, require_fresh=True)
        if source is not None:
            resolved[(row.entity_kind, row.entity_id)] = source
    check_cancelled(cancel)
    candidates = [item for item in ranked if (item.entity_kind, item.entity_id) in resolved][: config.candidate_pool]
    seed_vectors: list[np.ndarray] = []
    if seed_provider is not None:
        for text in visible_texts:
            if not text or not str(text).strip():
                continue
            try:
                vector = np.asarray(seed_provider.embed([str(text)])[0], dtype="<f4").reshape(-1)
            except Exception:
                continue
            if vector.size == seed_provider.dim:
                seed_vectors.append(vector)
    selected = select_concepts(
        candidates,
        resolved=resolved,
        seed_vectors=seed_vectors,
        config=config,
        chars_budget=budget,
    )
    if not selected:
        result.skip_reason = _infer_skip_reason(
            candidates or ranked,
            resolved,
            config=config,
            chars_budget=budget,
            seed_vectors=seed_vectors,
        )
        return result
    result.status = "selected"
    result.selected = selected
    result.chars_used = sum(item.emitted_chars for item in selected)
    result.score_hi = max(item.score for item in selected)
    result.score_lo = min(item.score for item in selected)
    return result
