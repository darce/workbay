"""Version 1 lane terminal payload for the resource outbox."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import Field, StrictInt, model_validator

from .convergence import Sha40, Sha256Digest
from .resource_lifecycle import (
    ContractModel,
    Correlation,
    EvidenceRef,
    LifecycleEvent,
    Namespace,
    NonNegativeInt,
    Owner,
    PositiveInt,
    ResourceIdentity,
    Text,
    Timestamp,
    event_identity,
)

LANE_TERMINAL_OPERATION = "lane.terminal"
LaneTerminalStatus = Literal["merged", "closed", "closed_stale"]
LaneTerminalReason = Literal[
    "landed", "closed_preserved", "superseded", "abandoned_preserved", "never_materialized", "historical_source_unresolved"
]


class LaneTerminalOpening(ContractModel):
    """Stable across status changes, independent of branch and caller labels."""

    owner: Owner
    row_id: PositiveInt
    identity_seq: PositiveInt
    opening_epoch: PositiveInt

    @property
    def resource(self) -> ResourceIdentity:
        return ResourceIdentity(
            owner=self.owner,
            resource_kind="git_worktree",
            identity=f"lane-opening:{self.row_id}:{self.identity_seq}:{self.opening_epoch}",
        )

    @property
    def event_id(self) -> str:
        return event_identity(self.resource, LANE_TERMINAL_OPERATION, "terminal")

    @property
    def pin_ref(self) -> str:
        return "refs/workbay/lane-terminal/sha256-" + self.event_id.removeprefix("sha256:")


class LaneTerminalPinnedSource(ContractModel):
    kind: Literal["pinned"] = "pinned"
    final_tip: Sha40
    pin_ref: Text
    proof_kind: Text
    proof: EvidenceRef


class LaneTerminalNoSource(ContractModel):
    kind: Literal["never_materialized", "historical_source_unresolved"]
    final_tip: None = None
    pin_ref: None = None
    witness: EvidenceRef
    investigation: EvidenceRef | None = None


LaneTerminalSource = Annotated[LaneTerminalPinnedSource | LaneTerminalNoSource, Field(discriminator="kind")]


class LaneTerminalOutcome(ContractModel):
    status: LaneTerminalStatus
    reason: LaneTerminalReason
    integration_commit: Sha40 | None = None
    landing_proof: EvidenceRef | None = None

    @model_validator(mode="after")
    def _qualified_outcome(self) -> LaneTerminalOutcome:
        if self.reason == "landed":
            if self.status != "merged" or self.integration_commit in (None, "0" * 40) or self.landing_proof is None:
                message = "landed requires merged status, an integration commit and exact-tip proof"
                raise ValueError(message)
        elif (
            self.integration_commit is not None
            or self.landing_proof is not None
            or (self.status == "merged" and self.reason != "historical_source_unresolved")
        ):
            message = "merge proof is only valid for landed; unresolved history can report the prior status"
            raise ValueError(message)
        return self


class LaneTerminalPayload(ContractModel):
    """The host's terminal fact for one opening. Proofs are qualified by its producer."""

    kind: Literal["lane.terminal"] = "lane.terminal"
    schema_version: Annotated[StrictInt, Field(ge=1, le=1)] = 1
    operation_id: Literal["lane.terminal"] = LANE_TERMINAL_OPERATION
    phase: Literal["terminal"] = "terminal"
    event_id: Sha256Digest
    resource: ResourceIdentity
    opening: LaneTerminalOpening
    task_ref: Text
    lane_id: Text
    pre_cycle_epoch: PositiveInt
    correlation: Correlation
    branch: Text | None = None
    integration_ref: Text | None = None
    acquisition_ordinal: NonNegativeInt = 0
    outcome: LaneTerminalOutcome
    source: LaneTerminalSource
    durable_committed_at: Timestamp
    transaction_ref: Namespace
    synthetic_tag: Text | None = None

    @model_validator(mode="after")
    def _bound_opening(self) -> LaneTerminalPayload:
        if self.resource != self.opening.resource or self.event_id != self.opening.event_id:
            message = "terminal event identity must match its opening"
            raise ValueError(message)
        if self.pre_cycle_epoch < self.opening.opening_epoch:
            message = "pre-transition cycle epoch precedes the opening"
            raise ValueError(message)
        wb = self.correlation.workbay
        if wb is None or (wb.task, wb.lane) != (self.task_ref, self.lane_id):
            message = "terminal correlation must match its task and lane"
            raise ValueError(message)
        no_source = self.outcome.reason in ("never_materialized", "historical_source_unresolved")
        if isinstance(self.source, LaneTerminalPinnedSource):
            if no_source or self.source.final_tip == "0" * 40 or self.source.pin_ref != self.opening.pin_ref:
                message = "pinned custody requires a real tip and this opening's terminal pin"
                raise ValueError(message)
        elif (
            self.source.kind != self.outcome.reason
            or (self.source.investigation is not None) != (self.source.kind == "historical_source_unresolved")
        ):
            message = "no-source witness must match the outcome; unresolved history requires an investigation"
            raise ValueError(message)
        return self


ResourceEvent = Annotated[LifecycleEvent | LaneTerminalPayload, Field(discriminator="kind")]
