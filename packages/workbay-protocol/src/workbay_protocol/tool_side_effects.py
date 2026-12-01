"""Default execution and replay policy for WorkBay tool side effects."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType


class ToolSideEffectClass(StrEnum):
    READ_ONLY = "read_only"
    REVERSIBLE_WRITE = "reversible_write"
    IRREVERSIBLE_EXTERNAL = "irreversible_external"


@dataclass(frozen=True, slots=True)
class SideEffectPolicy:
    """Requirements for the caller's approval, idempotency, and replay gates."""

    auto_allow: bool = False
    requires_approval_receipt: bool = False
    requires_idempotency_key: bool = False
    workspace_scoped: bool = False
    audit_replay_allowed: bool = False

    def allows_audit_replay(self, *, idempotency_key: str | None = None, in_workspace: bool = False) -> bool:
        """Check replay admission using the scope and original key verified by the caller."""
        return (
            self.audit_replay_allowed
            and (not self.workspace_scoped or in_workspace)
            and (not self.requires_idempotency_key or bool(idempotency_key and idempotency_key.strip()))
        )


SIDE_EFFECT_POLICIES: Mapping[ToolSideEffectClass, SideEffectPolicy] = MappingProxyType(
    {
        ToolSideEffectClass.READ_ONLY: SideEffectPolicy(auto_allow=True, audit_replay_allowed=True),
        ToolSideEffectClass.REVERSIBLE_WRITE: SideEffectPolicy(
            requires_idempotency_key=True,
            workspace_scoped=True,
            audit_replay_allowed=True,
        ),
        ToolSideEffectClass.IRREVERSIBLE_EXTERNAL: SideEffectPolicy(requires_approval_receipt=True),
    }
)


def classify_surface_action(surface_class: str, irreversible: bool = False) -> ToolSideEffectClass:
    """Map a registered query or action to its side-effect class."""
    if surface_class not in {"query", "action"}:
        msg = f"Unknown surface class: {surface_class!r}"
        raise ValueError(msg)
    if irreversible:
        return ToolSideEffectClass.IRREVERSIBLE_EXTERNAL
    if surface_class == "query":
        return ToolSideEffectClass.READ_ONLY
    return ToolSideEffectClass.REVERSIBLE_WRITE
