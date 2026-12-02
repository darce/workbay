"""Decide whether a subtask boundary justifies rewriting the prompt cache."""

from __future__ import annotations

from fractions import Fraction
from math import inf

from pydantic import BaseModel, ConfigDict, Field


class CacheCostModel(BaseModel):
    """Provider input-price weights in a common cost unit."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    cached_read_weight: float = Field(default=0.1, gt=0, allow_inf_nan=False)
    cache_write_weight: float = Field(default=1.25, gt=0, allow_inf_nan=False)
    uncached_input_weight: float = Field(default=1.0, gt=0, allow_inf_nan=False)


_DEFAULT_CACHE_COST_MODEL = CacheCostModel()


class CompactionGateInput(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    current_context_tokens: int = Field(ge=0)
    projected_post_compact_tokens: int = Field(ge=0)
    expected_remaining_turns: int = Field(ge=0)
    subtask_boundary: bool
    hard_threshold_tokens: int = Field(default=75_000, ge=0)


class CompactionGateDecision(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    should_compact: bool
    reason: str
    estimated_savings_cost: float = 0.0
    cache_rewrite_cost: float = 0.0
    net_benefit: float = 0.0


def _float_cost(cost: Fraction) -> float:
    try:
        return float(cost)
    except OverflowError:
        return -inf if cost < 0 else inf


def evaluate_compaction_gate(
    inp: CompactionGateInput,
    cost_model: CacheCostModel = _DEFAULT_CACHE_COST_MODEL,
) -> CompactionGateDecision:
    """Apply the hard threshold or require a strictly profitable cache rewrite."""
    current = inp.current_context_tokens
    projected = inp.projected_post_compact_tokens
    if current >= inp.hard_threshold_tokens:
        return CompactionGateDecision(should_compact=True, reason="hard_threshold_exceeded")
    if not inp.subtask_boundary:
        return CompactionGateDecision(should_compact=False, reason="not_at_subtask_boundary")
    if projected >= current:
        return CompactionGateDecision(should_compact=False, reason="no_token_reduction")

    # Compare decimal price weights exactly so a rounded tie cannot trigger a rewrite.
    savings = (current - projected) * inp.expected_remaining_turns * Fraction(str(cost_model.cached_read_weight))
    rewrite = projected * Fraction(str(cost_model.cache_write_weight))
    net_benefit = savings - rewrite
    should_compact = net_benefit > 0
    return CompactionGateDecision(
        should_compact=should_compact,
        reason="economically_positive" if should_compact else "cache_rewrite_exceeds_savings",
        estimated_savings_cost=_float_cost(savings),
        cache_rewrite_cost=_float_cost(rewrite),
        net_benefit=_float_cost(net_benefit),
    )
