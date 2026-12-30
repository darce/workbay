"""Shared terminality rules for pass outcomes."""

from __future__ import annotations

from collections.abc import Mapping

from .offload_pass import _TERMINAL_NON_DONE_PASS_STATUSES, PASS_OUTCOMES

NONTERMINAL_PASS_OUTCOMES = frozenset({"still_running", "remote_job_pending"})

assert NONTERMINAL_PASS_OUTCOMES <= PASS_OUTCOMES


def pass_outcome_is_terminal(outcome: object) -> bool:
    """Return whether an outcome can authorize work that requires a finished pass.

    ``still_running`` is not terminal because the pass is actively running.
    ``remote_job_pending`` is not terminal because the VM job was submitted and may still be running; a later pass with the same pass_id harvests it.
    """
    return isinstance(outcome, str) and bool(outcome) and outcome not in NONTERMINAL_PASS_OUTCOMES


def pass_has_ended(record: Mapping[str, object]) -> bool:
    """Check the published status and result independently of custody."""
    status = record.get("status")
    if not isinstance(status, str) or (status != "done" and status not in _TERMINAL_NON_DONE_PASS_STATUSES):
        return False
    result = record.get("result")
    if result is None:
        return True
    if not isinstance(result, Mapping) or result.get("terminal", True) is not True:
        return False
    return "outcome" not in result or pass_outcome_is_terminal(result["outcome"])
