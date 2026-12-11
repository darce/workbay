# Rescue Lane

## Overview

Use this skill when a worker lane cannot be taken through the normal intake path and a targeted rescue branch is required to preserve good work.

## Trigger

Use this skill when a lane has one of these failure modes:

- merge-ready commits exist but lane intake or verification regressed
- the lane branch is broken by a bad cherry-pick or merge conflict
- a lane needs a targeted rescue branch to preserve good work without force-pushing or rewriting the broken lane in place
- repeated `self_verify_failed` outcomes or a corrupt worktree leave no clean re-dispatch path

Do **not** use this skill when a plain re-dispatch would resume correctly (see Decision rule below).

Follow [handoff lifecycle](../handoff-lifecycle/body.md) for records and
recovery decisions.

## Decision rule: rescue vs re-dispatch

Prefer the lighter path first. Cross-check [../offload/SKILL.md](../offload/SKILL.md) before opening a rescue branch:

| Situation | Action |
|---|---|
| Pass outcome is `checkpoint` with a `continuation_dispatch_id` | Re-dispatch with that same `dispatch_id` (idempotent resume). Do not rescue. |
| Outcome is `admission_deferred` / `admission_refused` | Re-dispatch once host pressure drops, using operator `admission_override` only for false positives. If still refused, record a typed blocker. Do not rescue. |
| Outcome is `vm_measured_saturation` | Re-probe `binding_gauge` headroom once and re-dispatch when it clears. If it is still saturated, re-probe at most 2 more times, re-dispatching when it clears; if it stays saturated after those, stop and hand back `needs_guidance` with the `binding_gauge` snapshot. Never raise a count to get past it. Do not rescue. |
| Outcome is `vm_admission_unmeasured` | Probe fault: inspect the VM slice files; redispatch after. Do not rescue. |
| Outcome is `self_verify_failed` once, tree still coherent | Fix the failing TEST_CMD evidence and re-dispatch; rescue only after repeated self-verify failures leave the branch unusable. |
| Bad cherry-pick / merge conflict / corrupt worktree / history rewrite risk | **Rescue**: new branch from last known-good commit, cherry-pick only clean fix commits. |
| Merge-ready commits exist but intake/verification regressed without history corruption | Prefer MCP handback repair (`worker_reports` / `lane_communication`) over rescue; rescue only if the branch itself is damaged. |

## Core Process

1. Confirm the failing lane state via registered MCP tools (not ad-hoc CLI):
   - `get_lane_activity(lane_id=..., task_ref=..., format="full")` for decisions, tests, blockers, findings, reports, and messages
   - `worker_reports(operation="list", lane_id=..., task_ref=...)` for recent handbacks
   - `lane_communication(kind="message", operation="list", lane_id=..., task_ref=...)` for open orchestrator/worker messages
   - if those tools are unavailable, read the same state with `workbay lane status --task-ref "<task-ref>" --json` and `workbay finding list --task-ref "<task-ref>" --status open --json`, and record the degraded read in the handoff
2. Apply the **Decision rule** above. If re-dispatch applies, hand back to offload/orchestrator with the typed outcome, end the rescue, and do not open a rescue branch.
3. Identify the last known-good commit on the lane branch.
4. Create a rescue branch from that known-good point:
   - `codex/rescue-<lane>-<timestamp>` (or the host's equivalent naming convention)
5. Cherry-pick only the fix commits needed for recovery onto the rescue branch.
6. Diff contract surfaces between the broken lane and the rescue branch:
   - contract docs
   - schema/type surfaces
   - lane-owned code paths
7. Run the lane-local verification pack plus any targeted regression test needed for the rescue.
8. Record the rescue outcome in MCP:
   - `record_event(event={"event_kind": "decision", ...})` with the rescue branch name, known-good base, verification command, and remaining follow-up
   - open a blocker via `record_event(event={"event_kind": "blocker", ...})` when rescue cannot complete cleanly
   - notify the orchestrator with `lane_communication(kind="message", operation="record", direction="worker_to_orchestrator", ...)` when intake should resume on the rescue branch
9. After state-changing writes, refresh the dashboard per step 4 of
   [Handoff Lifecycle](../handoff-lifecycle/body.md#core-process).

## Safety Constraints

- Never force-push the broken lane as part of rescue.
- Always create a new rescue branch instead of mutating the broken branch in place.
- Do not declare the rescue complete until the rescue branch passes the lane-local verification pack.
- Do not skip contract-diff checks when the rescued change touches a boundary.
- Do not hand-cherry-pick a commit that re-dispatch with a preserved `dispatch_id` would resume correctly.

## Recovery

- If cherry-pick conflicts cannot be resolved cleanly, record a blocker instead of guessing; do not invent a recovery path. Name what was left unrecovered, and write the blocker as observable symptoms and conditions, not a theory of the cause.
- If the rescue branch exposes a cross-lane dependency, record that explicitly in the MCP decision or blocker flow before asking for intake.
- If the rescue verification fails, keep the rescue branch as evidence and report the failing test/contract path instead of deleting it.
- If three recovery attempts fail in sequence, record the blocker with the attempts tried and return control to the orchestrator rather than widening the rescue scope.

## Convergence Criteria

- The rescue path was chosen only after the Decision rule ruled out re-dispatch.
- The rescue branch contains only the minimum recovery commits needed for the lane.
- Verification for the rescued slice is recorded and passing, or an explicit blocker documents why rescue could not complete.
- MCP state contains a clear decision trail that explains the rescue branch, verification, and remaining follow-up.

## See Also

- [../offload/SKILL.md](../offload/SKILL.md)
- [../worktree-orchestrator/SKILL.md](../worktree-orchestrator/SKILL.md)
- [../worktree-worker/SKILL.md](../worktree-worker/SKILL.md)
