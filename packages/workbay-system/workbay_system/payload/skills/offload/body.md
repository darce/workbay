# Offload

Use `/wb-offload --agent <backend> --effort <level> --token-budget <N> "<objective>"`
for a bounded `single_pass` on an active feature branch. Skip multi-lane work.
Require explicit flags and a named backend in every mode. List profiles with
`list_available_backends` and rank eligible routes by token spend with
`turn_metrics`. `grok-remote` is discontinued.

Under `remote_only`, require an explicit admitted off-box backend. An omitted,
local, or non-admitted backend gets `remote_required`. An unavailable admitted
remote gives `ok:false` with `remote_probe_state`. Record either blocker.
Follow the [offload playbook](../../docs/workbay/rules/offload-remote-playbook.md).

Use the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md#how-to-apply) for the route of what that lane changes.

## Recovery

### Operator-authorised fallback (capacity only)

No implicit fallback. The coordinator records approved switches manually and
enforces this policy outside the engine.

1. Cite operator approval for a named, ordered alternative.
2. Switch only for typed `rate_limited` or quota exhaustion at claim time.
   Wait for `rate_limit_reset` or record it and the approved skipped wait.
   Auth, config, validation, pin, and sandbox failures stop dispatch.
3. Under `remote_only` every alternative must be an approved remote.
4. Record requested and effective backend, model, effort, tier, execution
   location, and capacity evidence including outcome, timestamp, and probe.
5. Preserve dispatch identity, budget, admission, source custody, review, and
   circuit-breaker guards. With no permitted alternative, record a typed blocker.

## Core Process

1. Confirm feature-branch identity with `get_handoff_state(sections="identity")`.
   Freeze original acceptance evidence via
   [qualification](../../docs/workbay/rules/frozen-acceptance-qualification.md#required-order).
2. Run `offload_preflight`. Require clean worktree, honored pins, valid effort,
   positive `token_budget`, and preflight availability. Apply fixed overhead
   and adapter bounds. Fit `turn_timeout_seconds` within `timeout_seconds`.
3. Upsert with `manage_worktree_lane`. Pass the route and any model/effort pins to
   `materialize_offload_manifest(preferred_backend=..., ...)`.
4. Use `retrieve_memory` for bounded lane context and check status per
   [handoff](../handoff-lifecycle/body.md#core-process). Publish
   `dispatch_lane_work(brief=..., dispatch_id=..., start_worker=false, ...)`
   with pinned route and actionable scope. Keep `params_only` idle.
5. Save `pass_id` and `dispatch_id` via `continuation`. Call `run_offload_pass`
   and branch on its typed outcome. Resume `still_running` or a disconnect
   through bounded `await_offload_pass` after `load_session(read_profile="identity", ...)`.
   Do not poll or start background monitors.
6. For `checkpoint` resume with `continuation_dispatch_id`. For
   `composer_violation_quarantined` hold merge and preserve evidence. Verify post-commit failures at
   the [gate](../../docs/workbay/rules/offload-remote-playbook.md#verify-at-the-gate-never-re-dispatch)
   whenever `commit_landed=true`. Diagnose `self_verify_failed` or
   `self_verify_inconclusive` against the actual `TEST_CMD` before permitted retry.
   Stop after two consecutive redispatches with the same failure. Report
   refusals or incomplete outcomes and retain partial work.
7. Land the verified exact tip before dependent work. Apply
   [review and fix-wave gates](../../docs/workbay/rules/offload-remote-playbook.md#review-lanes)
   with independent evidence and a branch-complete `/wb-review-slice`.
   Follow [branch lifecycle](../branch-lifecycle/body.md) for ship and cleanup.

## Brief contract

- State the end-state, owned paths, known-red evidence, and scoped `TEST_CMD`.
  Require an exact-commit worker report or a typed blocker.
- **Heuristics link (T17)** Include `docs/workbay/rules/heuristics-canon.md`,
  route, and `[ID] **Rule name** (Source as printed)`. Follow **Pin and verify**.
  For network-less lanes, inline the fired rows and their cards with the version.
- Require real-shape tests, degrade-path coverage, grounded branch conditions,
  valid handoff JSON, and a recorded anchor override when source disagrees.
- **Judgment work:** Require a human-verified expected value as an explicit
  artifact with human sign-off. Never regenerate a golden from lane output.
  Without the artifact, the coordinator owns the work and `remote_only` blocks
  local execution.
- Single-reviewer smoke runs `/wb-review-code` and `/wb-auto-fix` as non-authoritative
  checks without subagent fan-out (`grok-cli` uses `--no-subagents`).
  `/wb-review-slice` owns branch review. The exact-tip close-check is the sole
  merge gate.
