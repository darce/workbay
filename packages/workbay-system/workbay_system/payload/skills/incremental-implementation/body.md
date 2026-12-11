# Incremental Implementation

Use for the next executable slice of an approved plan. Do not use when scope,
planning approval, or ownership is unresolved.

## Core Process

1. Select one behavior and plan item. Apply [frozen acceptance qualification](../../docs/workbay/rules/frozen-acceptance-qualification.md#required-order)
   before authoring. An independent coordinator holds original cases and
   baseline evidence. Use `search_handoff` for known IDs. On zero hits, call
   `find_related_prior_work(text=...)` with the original phrase. Do not invent
   synonyms. Use `retrieve_memory` for bounded recall and follow the
   [handoff response check](../handoff-lifecycle/body.md#core-process).
2. Advance with `plan_cursor(operation="upsert", require_clean_slice=true, ...)`.
   Anchor checklist items to an owned path, command, slice, or decision.
3. Run [TDD](../tdd/body.md) with `make slice-start TASK=<task-ref> TEST_CMD="<command>"`.
   Keep the smallest end-to-end change. Update shared boundaries using the
   [contract checklist](../../../docs/workbay/rules/contract-change-checklist.md).
   Under `remote_only`, use `/wb-offload` with an explicit preflight-admitted remote
   backend. Record `remote_required` or a failed probe as a blocker.
   Follow the [offload playbook](../../docs/workbay/rules/offload-remote-playbook.md).
4. Rerun targeted checks and use `record_event` to record actual results at
   the tested SHA. Use [refactor](../refactor/SKILL.md) to split a second
   responsibility before commit. Use
   `make slice-commit TASK=<task-ref> MSG="..."`. For merge review or repair,
   the independent owner supplies original evaluation evidence at that exact candidate.

**Refactoring cadence & scale cues**:

- **Preparatory refactoring first** — a kludge or special case is a cue to simplify before adding behavior.
- **Branch by abstraction** — introduce an abstraction before replacing a dependency.
- **Parallel change (expand/contract)** — keep rollback possible with a no-downtime schema or API migration.
- **Smaller batches are reversible** — bound each slice to one behavior.
- **Test at production scale** — check unbounded queries or collection API results (no limit, fetch-all, master/detail). Check remote per-item calls (N+1). Check index behavior at volume.
- **Out-of-spec failure harness** — exercise provider failures beyond ordinary mock responses.
- **Longevity / leak testing** — exercise long-lived state and pools under sustained load.

**Produce-first shape gate**:

- **Cohesion / "and"-test** — split objectives with independent outcomes.
- **Size / nesting budget** — extract when size or nesting hides responsibilities.
- **Extract on second responsibility** — split the diff before extending it.
- **Strategy-map / outcome enum** — prefer handler maps and explicit outcomes.

## Codebase-graph capability (optional)

If a codebase-graph MCP is connected, use `get_architecture` and `trace_path`
for sizing and `detect_changes` to verify the pre-commit footprint. Confirm
suspect graph claims in source.

## Recovery

Recover missing slice receipts before advancing.
