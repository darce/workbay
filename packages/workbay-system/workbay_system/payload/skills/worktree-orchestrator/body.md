# Worktree Orchestrator

## Trigger

Coordinate multiple workers when the task has stable path, contract, or test
boundaries. The orchestrator owns the task, shared plan and checklist, merge order,
and all final task writes. Delegate a shared surface only with explicit ownership.

## Canonical Policy

Use [repository instructions](../../../docs/workbay/instructions.md) for CLI
discovery, typed receipts, and host-only ingest. Follow the
[inflight lifecycle](../../docs/workbay/rules/inflight-worktree-lifecycle.md),
[branch pipeline](../../docs/workbay/rules/branch-pipeline.md), and
[development workflow](../../docs/workbay/rules/development-workflow.md) for
dispatch, exact-tip review, integration, and cleanup.

## Preflight

1. Read task and lane identity from the host workspace.

   ```bash
   workbay commands --json
   workbay task state "<task-ref>" --read-profile identity --json
   workbay lane status --task-ref "<task-ref>" --json
   workbay lane list --task-ref "<task-ref>" --status all --json
   ```

   Require an active task and verify the target branch, worktree, and lane
   ownership before writing. Report an unavailable registry or ambiguous identity.
2. Derive disjoint owned paths, required contracts, verification, and integration
   dependencies from the task plan or lane manifest. Split again when ownership
   overlaps or is unclear, and record the overlap before fanout.
3. Before fanout, check the `make doctor LIFECYCLE_ARGS=--json` `host_memory`
   facet or the offload admission probe. Reduce local width under pressure, then re-probe.
   Retry `admission_deferred` once pressure drops. On `admission_refused`, lower
   the lane count and re-probe once; if it is still refused, record a typed
   blocker. Keep `admission_override=true` out of pressure recovery.
   Off-box width follows measured VM admission. On `vm_measured_saturation`, lower
   off-box width and re-probe once; never raise a count to get past saturation.
   On `vm_admission_unmeasured`, run the VM probe before dispatch.

## Core Process

1. **Register.** Use the host Git worktree flow and register the lane with the
   installed orchestrator's `mcp-workbay-orchestrator lane-upsert` CLI or
   interactive `manage_worktree_lane(operation="upsert", ...)`. Bind the
   explicit task, lane, branch, worktree, and objective. Record the test command
   in the brief. Use `planned` until the worker is about to start. The lane row
   carries inflight status.
2. **Brief.** Record a lane-scoped brief with non-overlapping owned paths,
   required docs, current contract anchors, exact base, test command, and
   completion criteria. Use the [worker brief template](../../docs/workbay/templates/WORKTREE_LANE_BRIEF.template.md).
   For boundary or dependency changes require the applicable
   `DECISION_CONTRACT_CHANGE`, `DECISION_BREAKING_CHANGE`, or `DECISION_CROSS_LANE` template.
3. **Dispatch and monitor.** Pass the brief and stable `dispatch_id` to
   `dispatch_lane_work` on the [offload path](../offload/body.md). The bounded
   `run_offload_pass` and its admission checks are owned by offload/daemon surfaces.
   For other workers deliver the recorded brief and open a lane message.
   Read bounded lane status or typed pass outcomes. Avoid polling loops.
   Route findings, blockers, and next actions to the affected lane with the
   contract path and a verification command. Reassign work outside the lane's
   scope to its owning lane.
4. **Advance the plan.** Inspect `plan_cursor(operation="get"|"list", ...)`
   before dispatch. Advance the explicit task/lane/item with
   `plan_cursor(operation="upsert", require_clean_slice=true, ...)`. Hold the next
   slice while the prior slice has open findings.
5. **Collect and ingest.** Remote workers return `OUTPUT/handoff.json` to the host
   with their report and transport receipt. From the authoritative host workspace,
   validate task, lane, branch, exact commit, and actor against the dispatch and
   preservation receipts. Run `workbay handoff ingest --from OUTPUT/handoff.json --json`
   and check actual accepted writes and errors before acknowledging the report.
   Preserve packets, source, and custody holds on partial or refused ingest.
   Reconcile recorded IDs before retrying. The host remains the single writer.
6. **Intake.** Review the exact worker tip and verify changed files, contracts,
   test counts and results, schema/runtime implications, and blockers. Reject
   out-of-scope edits and route them back to the owner. Accept only a verified,
   merge-ready report and acknowledge it. Use the normal intake or cherry-pick path
   in dependency order. Use selective file intake only for intentional scope
   trimming. Verify the resulting integration SHA if it differs from the tested
   worker tip.
7. **Close.** After reviewed intake, close using the proven landing and branch tip
   SHAs from the receipts.

   ```bash
   workbay lane close --task-ref "<task-ref>" --lane-id "<lane-id>" --status merged --landing-commit-sha "<landing-sha>" --branch-tip-sha "<verified-tip>" --json
   ```

   Keep the overall task `in_progress` as individual lanes enter review, merge,
   or close. The orchestrator updates task truth and regenerates the dashboard
   after successful writes. Task snapshots are on-demand exports.

## Optional Interactive MCP

Use [the orchestrator contract](../../docs/workbay/contracts/workbay-orchestrator-mcp.md)
for lane operations without a universal verb. `lane_communication` records briefs
and messages, `get_lane_activity` provides lane evidence (full or archival), and
`worker_reports` lists, records, or acknowledges handbacks. Scope every call to
the task and lane. Use host ingest for remote evidence even when MCP is connected.

## Recovery

- At session start and before `make task-finish`, list all task lanes. Flag
  `planned` or `blocked` and idle `active` or `review` lanes older than roughly 48
  hours. For a conclusively dead blocked lane, use the guarded close path or
  the reaper's CAS transition to `closed_stale`.
- Use `workbay lane reclaim-scan --task-ref "<task-ref>" --json` for reclaim
  candidates. Retain source, artifacts, and worktrees while custody or source
  preservation holds are active or a writer may still be live. Follow the owning
  lifecycle once durable landing and safe cleanup are proven.
- Route broken history or a corrupt worktree to [rescue-lane](../rescue-lane/body.md).
  Resume a `checkpoint` with its continuation identity and retry deferred admission
  only after its measured condition changes. Use a bounded wait under the pass
  and turn timeouts from offload.
- On state drift, correct the authoritative write path before regenerating views.
