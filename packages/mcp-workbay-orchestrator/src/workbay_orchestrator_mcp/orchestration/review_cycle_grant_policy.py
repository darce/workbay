"""Select operator grants from validated grants and ledger rows.

The ledger records a grant only on a reservation for the grant's subject and
kind. If every use refunded, that reservation history proves the grant can
cover one charged verdict even when the next round number has shifted.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass
from typing import Any, Literal

GrantState = Literal["unused", "refunded_reusable", "pending_in_use", "spent", "tampered_mismatch"]


@dataclass(frozen=True)
class GrantEvaluation:
    approval_id: str
    subject_branch: str
    kind: str
    round: int
    state: GrantState
    use_count: int
    refunded_rounds: tuple[int, ...]
    record: dict


def classify_grant(
    record: Mapping[str, Any],
    rows: Iterable[Mapping[str, Any]],
    *,
    effective_outcome_fn: Callable[[Mapping[str, Any]], str],
    infra_stop_value: str = "infra_stop",
    pending_value: str = "pending",
) -> GrantEvaluation:
    """Evaluate every use of the ID against the grant, including its original-byte digest."""
    approval_id = record["approval_id"]
    uses = [row for row in rows if (row.get("operator_approval") or {}).get("approval_id") == approval_id]
    state: GrantState
    refunded_rounds: tuple[int, ...] = ()
    if not uses:
        state = "unused"
    elif any(row["operator_approval"] != record for row in uses):
        state = "tampered_mismatch"
    else:
        outcomes = [effective_outcome_fn(row) for row in uses]
        refunded_rounds = tuple(
            sorted(row["round"] for row, outcome in zip(uses, outcomes, strict=True) if outcome == infra_stop_value)
        )
        if pending_value in outcomes:
            state = "pending_in_use"
        elif any(outcome != infra_stop_value for outcome in outcomes):
            state = "spent"
        else:
            state = "refunded_reusable"
    return GrantEvaluation(
        approval_id=approval_id,
        subject_branch=record["subject_branch"],
        kind=record["kind"],
        round=record["round"],
        state=state,
        use_count=len(uses),
        refunded_rounds=refunded_rounds,
        record=dict(record),
    )


def _evaluate_subject_grants(
    approvals: Iterable[Mapping[str, Any]],
    rows: Iterable[Mapping[str, Any]],
    *,
    subject: str,
    kind: str,
    effective_outcome_fn: Callable[[Mapping[str, Any]], str],
    infra_stop_value: str = "infra_stop",
    pending_value: str = "pending",
) -> list[GrantEvaluation]:
    records = sorted(
        (record for record in approvals if (record["subject_branch"], record["kind"]) == (subject, kind)),
        key=lambda record: (record["round"], record["created_at"], record["approval_id"]),
    )
    uses: dict[str, list[Mapping[str, Any]]] = {record["approval_id"]: [] for record in records}
    for row in rows:
        approval_id = (row.get("operator_approval") or {}).get("approval_id")
        if approval_id in uses:
            uses[approval_id].append(row)
    return [
        classify_grant(
            record,
            uses[record["approval_id"]],
            effective_outcome_fn=effective_outcome_fn,
            infra_stop_value=infra_stop_value,
            pending_value=pending_value,
        )
        for record in records
    ]


def _rank_grants(
    evaluations: list[GrantEvaluation], number: int
) -> tuple[GrantEvaluation | None, list[GrantEvaluation], list[GrantEvaluation]]:
    exact = [grant for grant in evaluations if grant.round == number and grant.state in ("unused", "refunded_reusable")]
    # For a single round, the existing order is by creation time and ID.
    exact.sort(key=lambda grant: grant.state == "unused")
    refunded = [grant for grant in evaluations if grant.state == "refunded_reusable"]
    return next(iter(exact or refunded), None), exact, refunded


def select_usable_grant(
    approvals: Iterable[Mapping[str, Any]],
    rows: Iterable[Mapping[str, Any]],
    *,
    subject: str,
    kind: str,
    number: int,
    effective_outcome_fn: Callable[[Mapping[str, Any]], str],
    infra_stop_value: str = "infra_stop",
    pending_value: str = "pending",
) -> dict | None:
    """Prefer an exact-round grant. A refunded reservation can cover a shifted round."""
    evaluations = _evaluate_subject_grants(
        approvals,
        rows,
        subject=subject,
        kind=kind,
        effective_outcome_fn=effective_outcome_fn,
        infra_stop_value=infra_stop_value,
        pending_value=pending_value,
    )
    selected, _, _ = _rank_grants(evaluations, number)
    return selected.record if selected is not None else None


def summarize_subject_grants(
    approvals: Iterable[Mapping[str, Any]],
    rows: Iterable[Mapping[str, Any]],
    *,
    subject: str,
    kind: str,
    next_round: int,
    effective_outcome_fn: Callable[[Mapping[str, Any]], str],
) -> dict[str, Any]:
    """Describe which grants would cover this subject and kind's next round."""
    evaluations = _evaluate_subject_grants(
        approvals,
        rows,
        subject=subject,
        kind=kind,
        effective_outcome_fn=effective_outcome_fn,
    )
    selected, exact, refunded = _rank_grants(evaluations, next_round)
    return {
        "next_round": next_round,
        "covered_by_existing_grant": selected is not None,
        "selected_approval_id": selected.approval_id if selected is not None else None,
        "exact_round_available": [grant.approval_id for grant in exact],
        "refunded_reusable": [grant.approval_id for grant in refunded],
        "pending_in_use": [grant.approval_id for grant in evaluations if grant.state == "pending_in_use"],
        "spent": [grant.approval_id for grant in evaluations if grant.state == "spent"],
        "tampered": [grant.approval_id for grant in evaluations if grant.state == "tampered_mismatch"],
        "grants": [{**asdict(grant), "refunded_rounds": list(grant.refunded_rounds)} for grant in evaluations],
    }
