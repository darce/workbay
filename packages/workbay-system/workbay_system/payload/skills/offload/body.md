# Offload

## Overview

Dispatch one self-contained implementation slice and run one synchronous
`single_pass` on its explicit backend. The coordinator owns the budget, brief,
outcome handling, and exact-tip landing. The lane owns implementation.

## Trigger

Use `/wb-offload --agent <backend> --effort <level> --token-budget <N> "<objective>"`
for a bounded feature-branch slice. Do not use when work needs multi-lane
fan-out, lacks a feature branch, or requires the unsupported `codex-cli` backend.

## Goal

Get an exact, self-verified lane tip or a typed blocker within the pass budget.
Land accepted tips on the feature ref. Main integration has its own gate.

## Canonical Policy

- [Frozen acceptance qualification](../../docs/workbay/rules/frozen-acceptance-qualification.md) governs original criteria, independent evidence, and repair admission.
- [Development workflow](../../../docs/workbay/rules/development-workflow.md) governs branch isolation and final integration.
- Heuristics: follow the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md) (one pinned, digest-verified release). Use the route of what that lane changes, keep only the rows whose trigger fires, apply the Verification of every card that lists a kept ID, and cite `[FAM-NN]` with the rule's bold name and Source cell. `B` blocks, `S` needs a named exemption, and a `J` rule you lack context for is escalated, not skipped.

## Explicit agent and effort

Require explicit `--agent`, `--effort`, and positive `--token-budget` on every
invocation. There is no `--agent auto` and no implicit backend default.

- **agent**: `grok-remote`, `grok-cli`, `codex-subagent`, `codex-remote`,
  `cursor-cli`, `cursor-remote`, or `openrouter-remote`. Validate against the
  installed registry and use its resolved model and profile bounds.
- **effort**: `low|medium|high|xhigh|auto|inherit`. Pin concrete efforts only.
  `auto` and `inherit` resolve at execution.
- **single-cycle bound**: use the adapter's profile timeout cap. Grok derives
  `max_turns` and timeout from `token_budget`. Codex subagents use the bridge
  timeout. The budget is a cross-cycle circuit-breaker checked at cycle
  boundaries. A single converged cycle is bounded by its adapter cap.

## Remote preference (`remote_only` installs)

Under `remote_only`, an omitted backend is refused with typed `remote_required` by
`resolve_offload_backend_for_execution_mode`. The explicit-agent requirement is
not satisfied by the engine's omitted-backend resolution. Pass an explicit
off-box backend admitted by the registry and reported available by
`list_available_backends(probe=true)`. The probe reports reachability only.
`grok-remote` is discontinued by the operator; never a default for dispatch.
Consider its retained registry row only when the probe reports `is_available`.

The engine returns the `remote_required` outcome only when a local or non-admitted backend is requested or pinned.
An unavailable admitted remote produces an `ok:false` preflight error with
`remote_probe_state`. Record either as a blocker, never local execution.
Policy changes require the operator's `repair --no-remote` action. Under
`local_ok` (or no ledger) nothing changes: explicit `--agent`/`--effort` required.

### Operator-authorised fallback (capacity only)

Fail fast; no implicit fallback to another backend. Only the operator-authorised,
capacity-only fallback in its subsection may apply. This is a coordinator
procedure. Engine-level enforcement and automatic provenance are tracked
separately and are not yet implemented.

1. A fallback exists only when the operator has authorised a named, ordered alternative
   for the dispatch role. The coordinator cites that authorisation (source and date).
2. A fallback may be taken only on a capacity signal: typed `rate_limited` or a
   quota-exhausted claim-time probe. Auth, config, validation, model-pin, and sandbox
   errors are never capacity exhaustion and never trigger a fallback. Normally
   wait for `rate_limit_reset` before re-dispatching. An authorised switch
   records the observed `rate_limit_reset` and that the wait was skipped.
3. The coordinator may select only an alternative that was explicitly permitted.
   Under `remote_only` it must stay remote. A local alternative is refused.
4. Write a handoff decision event for every transition with the requested backend,
   model, effort, and service tier, effective backend, model, effort, and service
   tier, execution location, and capacity evidence (outcome enum, timestamp, probe result).
5. Authorisation does not waive no-replay (`dispatch_id`), `token_budget`, host/VM
   admission, immutable-source rules, the review gate, or the circuit-breaker.
6. With no permitted alternative, stop with a typed blocker. Never run the
   implementation locally.

## Core Process

Before dispatch, the independent coordinator completes
[qualification steps 1–2](../../docs/workbay/rules/frozen-acceptance-qualification.md#required-order)
and includes the minimum packet. Before any repair, independently recompute the
original results on the exact candidate and classify the evidence. A third or
later author dispatch requires the rule's canon proposal, prior paths, semantic
context, and frozen results. Preserve original counters and custody.

1. Confirm identity with `get_handoff_state(sections="identity")`. Refuse
   `main`, `master`, and unset `target_branch`.
2. Resolve explicit agent, effort, and budget. If the operator requests an
   advisory choice, filter to available registry profiles that honor the
   model pin, effort and execution mode. Use low for docs/tests, medium for
   bounded implementation, high for cross-boundary or ambiguous work.
   Use `xhigh`, `auto`, or `inherit` only on explicit request. Rank by least
   recent burn using `turn_metrics(operation="summary", task_ref=<coordinator>)`
   and `by_backend_model_total_tokens[<backend>::<model-or-default>]`
   (missing = zero, ties = profile order). State the choice and rationale.
3. Call `offload_preflight(agent=..., reasoning_effort=..., model=..., token_budget=..., worktree_path=...)`.
   Require availability, a valid effort and honored model pin, a clean worktree,
   and positive budget. Keep the resolved backend, model, pin and single-cycle
   bounds. Stop before dispatch on any failed precondition.
4. Upsert the lane via `manage_worktree_lane(operation="upsert", backend=<agent>, ...)`.
5. Call `materialize_offload_manifest(task_ref, lane_id, worktree_path, branch, preferred_backend=<agent>, preferred_model=<selected model or None>, preferred_reasoning_effort=<concrete effort or None>)`.
   Pin `preferred_backend` so the review path uses the same selected backend.
6. Call `semantic_reinjection_packet(task_ref=<lane task_ref>, anchor_texts=<slice files + rationale excerpt>)`.
   Include only non-empty `relevant_lines`. Preserve a typed
   `offload_semantic_service_unconfigured` marker and reuse shared installed
   model assets. Keep model downloads out of remote sandboxes.
   Atomically publish `dispatch_lane_work(brief=<worker brief>, dispatch_id=<idempotency key>, backend=<agent>, model, reasoning_effort, start_worker=false, include_context_packet=true, context_targets=[<slice files>])`.
   Omit the context packet only for a trivial single-file slice. An unavailable
   codemap degrades with a typed receipt. Require `actionable`: `params_only`
   stays idle and a repeated `dispatch_id` gives `duplicate_dispatch`.
7. Save a packet with `continuation(operation="save", lane_id=..., next_actions="await pass_id <X> / re-dispatch dispatch_id <Y>")`
   before a long call or session exit. Supply and persist `pass_id` so recovery
   can reconnect after a disconnect. Run
   `run_offload_pass(lane_id, pass_id, backend=<agent>, model, reasoning_effort, token_budget=N, timeout_seconds=T, turn_timeout_seconds<=T)`.
   Input validation returns `ok:false` before spend. Otherwise branch on the **typed outcome**:

   | Outcome | Coordinator action |
   | --- | --- |
   | `handoff_ready` | Verify the landed receipt and proceed to feature landing. |
   | `review_complete` | Read harvested `findings` and `findings_harvest` from the read-only review lane. |
   | `checkpoint` | Preserve the self-verified tip and resume with `continuation_dispatch_id` without double-enqueuing. |
   | `composer_violation_quarantined` | Preserve the checkpoint and route its evidence to review. Do not auto-merge or discard it. |
   | `needs_guidance`, `timeout`, `error` | Record the blocker. If `commit_landed=true` and `failed_stage` is `review`, `handoff`, `attestation`, or null, inspect the verified tip at the gate and never re-dispatch it. |
   | `self_verify_failed`, `self_verify_inconclusive` | Inspect the scoped `TEST_CMD` evidence. Retry failed work only when `commit_landed=false` and recovery permits it. |
   | `rate_limited`, `transport_failure`, `remote_required` | Keep the typed refusal. Use the capacity-only procedure when its conditions hold. |
   | `admission_deferred`, `admission_refused`, `dispatch_refused`, `worktree_claim_held`, `worktree_unrecoverable`, `server_stale_restart_required` | Use [admission and recovery](../../docs/workbay/rules/offload-remote-playbook.md#scheduling-and-recovery-budget) before any retry. |
   | `token_budget_exceeded`, `escalated`, `completed_unreviewed`, `no_actionable_work`, `uncommitted_work`, `lane_not_found`, `ceremony_failed` | Preserve available evidence and report the typed incomplete outcome. |

8. On `still_running` or a mid-pass timeout/disconnect, use
   `await_offload_pass(pass_id, wait_seconds)` once per bounded wait window.
   Resume the saved packet via `load_session(read_profile="identity")`.
9. Land the durable self-verified tip on its feature ref before admitting work that depends on it. Run one `/wb-review-slice` off the landing critical path.
   Use the worker-verified SHA and canonical workspace root with
   [exact-tip landing](../../docs/workbay/rules/offload-remote-playbook.md#review-lanes).
   A moved, incomplete, or indeterminate receipt remains a typed retry/refusal.
10. Independently evaluate the assembled candidate's original cases before
    review and share the qualification packet. Adjudicate findings against
    source and follow the [fix-wave and gate policy](../../docs/workbay/rules/offload-remote-playbook.md#review-lanes).
11. Finalize candidate-changing work with `make finalize-plan TASK=<task-ref>`,
    then use `make wb VERB=ship TASK=<task-ref>` for the exact-tip main gate,
    integration, and cleanup. `cleanup_pending` stays incomplete and retryable.

**Prohibited**: no poll loops (`worker_reports`/`get_lane_activity` polling), no
`manage_worker` start step, no background monitors, and no detached daemons.

## Offload decision rule and slice sizing

- Offload deterministic mechanical slices only when they exceed the fixed
  overhead (~5–10 min). Otherwise batch related work, or work inline when
  policy permits. Size each brief to one `turn_timeout_seconds` within
  `timeout_seconds`. Default `max_review_cycles=2` permits one bounded self-fix
  round after review. More cycles require explicit approval.
- **Judgment work:** the coordinator decides golden recapture, normalizers,
  isolation, and hermeticity. A remote lane needs a human-verified expected
  value as an explicit artifact and recorded human sign-off. It writes that
  artifact verbatim and never regenerates a golden from its own run output.
  Without the artifact, keep the edit with the coordinator under `local_ok`.
  Under `remote_only`, record a blocker decision and ensure it is never
  implemented locally. Missing artifacts have no engine outcome.
- Use a bounded `read_profile` and `response_budget_bytes` for growing handoff
  reads. Follow the shared [allocation and gate policy](../../docs/workbay/rules/offload-remote-playbook.md#allocation-and-gate-policy)
  for ready-frontier width, fix eligibility, and deterministic mechanics.

## Brief contract

- **End-state**: a lane-branch commit and worker report after bounded self-fix
  or a typed blocker. The engine attributes closure to the verified commit,
  report and backend actor. Coordinator triage stays separate from lane edits.
- **Scoped `TEST_CMD`** and **known-red baseline** `test_result` ref. Use the
  [dispatch discipline](../../docs/workbay/rules/offload-remote-playbook.md#dispatch-discipline)
  for scoped commands, sandbox provisioning and verification warnings.
- **Heuristics link (T17)**: include repo-root `docs/workbay/rules/heuristics-canon.md`,
  the artifact route, and `[ID] **Rule name** (Source as printed)`. On a
  network-less lane, follow **Pin and verify**, then inline the fired rows and their cards
  tagged with the pinned release. On a digest mismatch, inline nothing and report it.
- **Grounding**: verify symbol/key anchors with the graph's exact source or a
  direct file read. Carry only verified literals and the qualification packet.

### Per-slice review (single-reviewer)

Run `/wb-review-code` followed by `/wb-auto-fix` in the lane as a non-authoritative
smoke test, with no subagent fan-out. The `grok-cli` adapter hardcodes
`--no-subagents`. The orchestrator owns `/wb-review-slice` after feature landing.
The exact-tip close-check is the sole merge gate on the main path.

### Implementation discipline (worker mandates)

Include these mandates in the brief.

- **Real-shape tests**: read the real producer and mirror its exact return shape.
- **Degrade-path coverage**: test failure for each optional import or I/O call.
- **Grounded branch conditions**: verify keys, values and indices at the producer.
- **Valid handoff JSON**: emit exactly one schema-valid object as the final turn.
- **Anchor override**: verify any wrong brief anchor, correct it and record why.

## Common Rationalizations

| Rationalization | Why it fails | Required action |
| --- | --- | --- |
| The mock shape is obvious. | Guessed fields hide integration bugs. | Build real-shape tests from the producer's exact return shape. |
| Optional calls only need happy-path tests. | Failures can surface first in production. | Test the degrade path for every optional import or I/O call. |
| The status key must exist. | A guessed key can select the wrong branch. | Verify grounded branch conditions against the producer's keys, values, and indices. |
| The report is close enough. | A parse error can strand a finished slice. | Emit exactly one schema-valid handoff JSON object as the final turn. |
| The brief anchor must be right. | A stale anchor can point at the wrong code. | Verify the source and record any anchor override with its reason. |

Use the scoped test result and exact-commit receipt to adjudicate a reported success.

## Red Flags

Never retry a landed green commit. Two consecutive re-dispatches with the same
`self_verify_failed` on one lane open the circuit. Stop there and investigate.

## Recovery

For recurring self-verification failures, run `offload_preflight` and restore
the lane environment via `uv sync --group dev && make dev-install` before any
further permitted attempt. Escalate persistent failure to rescue-lane. Retain
partial work at budget exhaustion and coalesce repeated blockers by task and
cause. Resume an existing pass via its saved IDs.

## Convergence Criteria

- Explicit preflight and manifest pins support the bounded pass and its typed outcome.
- Accepted exact tips are landed to the feature ref. One branch-complete
  `/wb-review-slice` and evidence-driven fix waves cover the final candidate.
- Blocking findings hold main integration. Tracked follow-ups retain their
  disposition. Ship completes only when its receipt proves canonical cleanup.

## See Also

- [Remote offload playbook](../../docs/workbay/rules/offload-remote-playbook.md)
- [Rescue lane](../rescue-lane/SKILL.md)
