# Offload

## Trigger

Use `/wb-offload --agent <backend> --effort <level> --token-budget <N> "<objective>"`
for one bounded slice on an active feature branch. The coordinator owns admission,
the brief, the synchronous `single_pass`, and exact-tip intake. The lane owns
implementation. Multi-lane fan-out and `codex-cli` are outside this route.

## Canonical Policy

Use [repository instructions](../../../docs/workbay/instructions.md) for CLI,
receipts, and host-only ingest. Follow the
[remote offload playbook](../../docs/workbay/rules/offload-remote-playbook.md)
for admission and landing, and
[frozen acceptance qualification](../../docs/workbay/rules/frozen-acceptance-qualification.md)
for independent evidence and repair admission.
- Heuristics: follow the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md) for the route of what that lane changes. For that route, keep only the rows whose trigger fires, apply the Verification of every card that lists a kept ID, and cite `[FAM-NN]` with the bold rule name and Source cell. `B` blocks, `S` needs a named exemption, and a `J` rule you lack context for is escalated, not skipped.

## Explicit agent and effort

Require explicit `--agent`, `--effort`, and positive `--token-budget` each time.
There is no `--agent auto` and no implicit backend default.

- **agent**: `grok-remote`, `grok-cli`, `codex-subagent`, `codex-remote`,
  `cursor-cli`, `cursor-remote`, or `openrouter-remote`. Resolve model and
  profile bounds from the installed registry.
- **Effort** `low|medium|high|xhigh|auto|inherit`. Pin only concrete effort.
  Resolve `auto` and `inherit` at execution.
- **Bound** Use the adapter's single-cycle cap. Grok derives `max_turns` and
  timeout from `token_budget`. Codex subagents use the bridge timeout. The
  cross-cycle budget check runs at cycle boundaries.

## Remote preference (`remote_only` installs)

Under `remote_only`, an omitted backend is refused with typed `remote_required` by
`resolve_offload_backend_for_execution_mode`. The explicit-agent requirement is
not satisfied by the engine's omitted-backend resolution. Require an explicit
off-box backend admitted by the registry and available from
`list_available_backends(probe=true)`. The probe checks reachability only.
`grok-remote` is discontinued by the operator; never a default for dispatch.
Consider its retained registry row only on `is_available`.

The engine returns the `remote_required` outcome only when a local or non-admitted backend is requested or pinned.
An unavailable admitted remote produces an `ok:false` preflight error with
`remote_probe_state`. Record either blocker, never local execution.
Only the operator's `repair --no-remote` changes policy. Under `local_ok`
(or no ledger) nothing changes: explicit `--agent`/`--effort` required.

### Operator-authorised fallback (capacity only)

Fail fast; no implicit fallback to another backend. Only the operator-authorised,
capacity-only fallback in its subsection may apply. Engine-level enforcement and
automatic provenance are tracked separately and are not yet implemented.

1. A fallback exists only when the operator has authorised a named, ordered alternative
   for the role. The coordinator cites that authorisation with source and date.
2. A fallback may be taken only on a capacity signal: typed `rate_limited` or
   quota exhaustion at claim time. Auth, config, validation, model-pin, and sandbox
   errors are never capacity exhaustion and never trigger a fallback. Normally
   wait for `rate_limit_reset` before re-dispatching. An authorised switch
   records the observed `rate_limit_reset` and skipped wait.
3. The coordinator may select only an alternative that was explicitly permitted.
   Under `remote_only` it stays remote. A local alternative is refused.
4. Write a handoff decision event for every transition with the requested backend,
   model, effort, and service tier, effective backend, model, effort, and service
   tier, execution location, and capacity evidence (outcome enum, timestamp, probe result).
5. Authorisation does not waive no-replay (`dispatch_id`), `token_budget`,
   host/VM admission, immutable-source rules, the review gate, or the circuit-breaker.
6. With no permitted alternative, stop with a typed blocker. Never run the
   implementation locally.

## Core Process

Complete [qualification steps 1–2](../../docs/workbay/rules/frozen-acceptance-qualification.md#required-order)
before authoring. Carry the minimum independent packet. Before repair, recompute
original results on the exact candidate and classify evidence. A third or later
author dispatch requires the rule's canon proposal, prior paths, semantic context,
and frozen results. Preserve counters and custody.

1. Read `workbay task state "<task-ref>" --read-profile identity --json`
   or `get_handoff_state(sections="identity")`. Refuse `main`, `master`, or an
   unset `target_branch`.
2. Resolve agent, effort, and budget. For an advisory choice, filter available
   profiles by model pin, effort, and execution mode. Use low for docs/tests,
   medium for bounded implementation, high for cross-boundary or ambiguous work.
   Use `xhigh`, `auto`, or `inherit` only on explicit request. Rank by least burn
   from `turn_metrics(operation="summary", task_ref=<coordinator>)` in
   `by_backend_model_total_tokens[<backend>::<model-or-default>]`. Missing is zero.
   Break ties by profile order. State the choice and rationale.
3. Run `offload_preflight(agent=..., reasoning_effort=..., model=..., token_budget=..., worktree_path=...)`.
   Require a clean worktree, availability, positive budget, valid effort, and
   honored pin. Preserve resolved backend, model, pin, and cycle bounds. Stop on
   a failed precondition.
4. Upsert with `manage_worktree_lane(operation="upsert", backend=<agent>, ...)`.
5. Call `materialize_offload_manifest(task_ref, lane_id, worktree_path, branch, preferred_backend=<agent>, preferred_model=<selected-or-None>, preferred_reasoning_effort=<concrete-or-None>)`.
   Keep `preferred_backend` pinned for review.
6. Combine the slice files and rationale excerpt into one text anchor in the
   aligned lane task. For interactive MCP, call
   `retrieve_memory(mode="packet", scope="related", text=<anchor>)`.
   Use `workbay search prior-work --json --text "<anchor>" --semantic warm-only`
   as the CLI-first fallback when an aligned MCP call is unavailable. Apply the
   [semantic response check](../handoff-lifecycle/body.md#core-process).
   Include only usable, non-empty `data.relevant_lines` or source-verified CLI
   `data.results` as advisory context. Report degraded, unavailable, or skipped
   retrieval with its typed reason and continue with direct source evidence
   ([AGT-10] **Degrade loudly** (The Art of UNIX Programming, ch. 1)). Preserve
   `offload_semantic_service_unconfigured` and reuse installed shared model assets.
   Keep model downloads out of remote sandboxes.
   Atomically publish `dispatch_lane_work(brief=<worker brief>, dispatch_id=<idempotency key>, backend=<agent>, model, reasoning_effort, start_worker=false, include_context_packet=true, context_targets=[<slice files>])`.
   Omit the context packet only for a trivial single-file slice. Report a typed
   codemap capability gap. Require `actionable`. `params_only` stays idle.
   Replaying the key returns `duplicate_dispatch`.
7. Save the lane continuation with `workbay continuation save --json` or
   `continuation(payload={"operation":"save", "task_ref":..., "lane_id":..., "next_actions":...})`.
   Persist the supplied `pass_id`, `dispatch_id`, and next action before the
   call or session exit. Run
   `run_offload_pass(lane_id, pass_id, backend=<agent>, model, reasoning_effort, token_budget=N, timeout_seconds=T, turn_timeout_seconds<=T)`.
   Invalid inputs return `ok:false` before spend. Act on the typed outcome.

   | Outcome | Action |
   | --- | --- |
   | `handoff_ready` | Verify the landed receipt before feature landing. |
   | `review_complete` | Read `findings` and `findings_harvest` from the read-only lane. |
   | `checkpoint` | Preserve the verified tip and resume with `continuation_dispatch_id` once. |
   | `composer_violation_quarantined` | Preserve the checkpoint and route evidence to review. Hold merge and cleanup. |
   | `needs_guidance`, `timeout`, `error` | Record the blocker. With `commit_landed=true` and `failed_stage` of `review`, `handoff`, `attestation`, or null, verify the tip at the gate. Never re-dispatch it. |
   | `self_verify_failed`, `self_verify_inconclusive` | Read scoped `TEST_CMD` evidence. Retry only with `commit_landed=false` and permitted recovery. |
   | `rate_limited`, `transport_failure`, `remote_required` | Retain the typed refusal. Apply the capacity-only procedure when eligible. |
   | `admission_deferred`, `admission_refused`, `dispatch_refused`, `worktree_claim_held`, `worktree_unrecoverable`, `server_stale_restart_required` | Follow [admission and recovery](../../docs/workbay/rules/offload-remote-playbook.md#scheduling-and-recovery-budget) before retrying. |
   | `token_budget_exceeded`, `escalated`, `completed_unreviewed`, `no_actionable_work`, `uncommitted_work`, `lane_not_found`, `ceremony_failed` | Retain evidence and report the incomplete outcome. |

8. On `still_running` or a mid-pass timeout/disconnect, call
   `await_offload_pass(pass_id, wait_seconds)` once per bounded wait window.
   Resume the saved packet with `workbay continuation load --json` or
   `load_session(read_profile="identity")`.
9. Land the durable, self-verified tip to its feature ref before dependent work. Run one branch-complete `/wb-review-slice` off the landing critical path.
   Use its worker-verified SHA and canonical root per the
   [exact-tip landing contract](../../docs/workbay/rules/offload-remote-playbook.md#review-lanes).
   Keep moved, incomplete, or indeterminate receipts in typed retry/refusal.
10. Independently evaluate the assembled candidate's original cases before
    review and pass the qualification packet. Adjudicate findings in source.
    Follow the playbook's fix-wave and exact-tip evidence requirements.
11. After candidate-changing work, run `make finalize-plan TASK=<task-ref>`
    then `make wb VERB=ship TASK=<task-ref>` for the main gate, integration,
    and cleanup. Keep `cleanup_pending` incomplete and retryable.

**Prohibited**: no poll loops (`worker_reports`/`get_lane_activity` polling), no
`manage_worker` start step, no background monitors, and no detached daemons.

## Offload decision rule and slice sizing

- Offload deterministic slices above fixed overhead (~5–10 min). Batch related
  work or work inline if policy permits. Fit one `turn_timeout_seconds` within
  `timeout_seconds`. Default `max_review_cycles=2` allows one bounded self-fix
  after review. Further cycles require explicit approval.
- **Judgment work:** the coordinator owns golden recapture, normalizers,
  isolation, and hermeticity. Require a human-verified expected value as an
  explicit artifact with recorded human sign-off. The lane writes it verbatim
  and never regenerates a golden from its own run output. Without the artifact,
  keep it with the coordinator under `local_ok`. Under `remote_only` record a
  blocker and ensure it is never implemented locally. Missing artifacts have no
  engine outcome.
- Bound reads with `read_profile` and `response_budget_bytes`. Use
  [allocation and gate policy](../../docs/workbay/rules/offload-remote-playbook.md#allocation-and-gate-policy)
  for ready width, fix eligibility, and mechanics.

## Brief contract

- **End-state** is a lane commit and worker report after bounded self-fix, or a
  typed blocker. Closure binds the verified commit, report, and backend actor.
  The coordinator handles triage.
- **Scoped `TEST_CMD`** and **known-red** `test_result` reference. Use
  [dispatch discipline](../../docs/workbay/rules/offload-remote-playbook.md#dispatch-discipline)
  for provisioning and checks.
- **Heuristics link (T17)** Include `docs/workbay/rules/heuristics-canon.md`, the
  artifact route, and `[ID] **Rule name** (Source as printed)`. In a network-less
  lane follow **Pin and verify** and inline the fired rows and their cards tagged
  with the pinned release. On digest mismatch report it and omit those rows.
- **Grounding** Verify symbol/key anchors through exact graph source or a direct
  file read. Carry verified literals and the qualification packet. Follow the
  [graph evidence checks](../investigate/body.md#codebase-graph-capability-optional)
  for coverage and freshness.

### Per-slice review (single-reviewer)

Run `/wb-review-code`, then `/wb-auto-fix`, as non-authoritative in-lane smoke.
The `grok-cli` adapter hardcodes `--no-subagents`. The orchestrator owns
`/wb-review-slice`. The main path's exact-tip close-check is the sole merge gate.

### Implementation discipline (worker mandates)

Put all five checks below in the brief. Require scoped test evidence and the
exact-commit receipt before accepting success.

## Common Rationalizations

| Rationalization | Why it fails | Required action |
| --- | --- | --- |
| Guessed mock shape | Producer contract can differ | **Real-shape tests** use the exact producer return shape. |
| Happy-path optional call | Its failure path is uncovered | **Degrade-path coverage** for every optional import or I/O call. |
| Assumed key or index | The wrong branch can run | **Grounded branch conditions** use producer keys, values, and indices. |
| Approximate report | Parse failure can strand work | **Valid handoff JSON** is one schema-valid final object. |
| Trusted brief anchor | It may be stale | **Anchor override** verifies source, corrects the anchor, and records why. |

## Red Flags

Never retry a landed green commit. Two consecutive re-dispatches with the same
`self_verify_failed` on one lane open the circuit. Stop and investigate.

## Recovery

On repeated self-verify failure, run `offload_preflight` and restore the lane
with `uv sync --group dev && make dev-install` before a permitted retry. Route
persistent failure to [rescue-lane](../rescue-lane/body.md). Retain partial work
at budget exhaustion and coalesce blockers by task and cause. Resume by saved IDs.

## Convergence Criteria

Feature landings have verified exact-tip receipts and one branch-complete
`/wb-review-slice` with evidence-driven fix waves. Blocking findings hold main
integration and follow-ups keep their disposition. Require a cleanup receipt.

## See Also

- [Remote offload playbook](../../docs/workbay/rules/offload-remote-playbook.md)
