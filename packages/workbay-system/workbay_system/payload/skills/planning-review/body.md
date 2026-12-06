# Planning Review

Run `make plan-review DOC=<path>` for a plan, epic, ADR, roadmap, or assessment
that needs a readiness verdict. Do not use when reviewing implementation
diffs. [Plan draft](../plan-draft/body.md) owns pre-review triage.

Use the [planning review guide](../../../docs/workbay/rules/planning-review-guide.md)
and route through the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md#how-to-apply)
as **architecture proposal or adr**, plus **estimate or forecast in a plan** as applicable.

## Core Process

1. Confirm task, branch, and worktree with `make status LIFECYCLE_ARGS=--json`.
   Supply explicit `task_ref` and use the owning worktree. For ad-hoc main review
   use a `MAINT-*` row with `set_handoff_state`. If stale rows cause ambiguity,
   dry-run `make task-reap`, apply only to closeable rows, then rerun `make context`.
   See [lifecycle recovery, Surface 5](../../../docs/workbay/rules/lifecycle-recovery.md#surface-5-ambiguous-active-task-raise).
   Verify the scope decision with `workbay handoff search --json` or `search_handoff`.
2. Run one explicit bounded remote round from the target worktree:

   `make plan-review DOC=<path> LIFECYCLE_ARGS="--task-ref <task> --base-sha <sha> --round 1 --scope-decision <id> --review-run-id <id> --session <session> --json"`

   Validate explicit route parameters against the live catalogue. Exit on
   unavailable route. Round 2 requires `--prior-adjudication <json-path>`.
   Later rounds also require `--round-justification <reason>`. The gateway
   binds the prior packet by digest to its task, round, and run ID.
3. Inspect frozen identity. NWI02 owns the pending snapshot. NWI01 qualifies
   that exact snapshot against the immutable source before submission. Use
   `--preflight-only` to inspect it. Resume with the same run ID and parameters.
   Conflicts or old unbound rows do not supply a valid receipt. Native job
   artifacts and pending rows are transport evidence.
4. Apply the guide's **Junior-Agent Implementability** check to every
   `path:symbol` claim. Verify scope, architecture ownership, interfaces,
   failure paths, and tests. Inspect prior planning `review_runs`. For
   `docs/tasks/` plans apply the task-plan template, including its consolidated
   checklist and implementation-readiness sections.
5. Inspect canonical effects. Every confirmed defect belongs in `findings[]`
   with provenance, including out-of-scope follow-ups. Notes carry non-defect
   observations. Expect linked `review_findings` batches, verdict `record_event`,
   completion CAS on the same pending row, and `render_handoff` refresh.
   Reconcile partial receipts before retrying and preserve the stable run ID.
   Check identity, source/tree, subject/packet digests, round, prior digest,
   scope, route, findings, verdict, and CAS. Hold acceptance if NWI02 cannot
   recheck the reviewed bytes at effect.
6. Exit zero means recording and refresh completed. Check the separate verdict
   and report stable finding IDs. Require `pass` and zero open planning
   findings for the same subject before `make plan-accept TASK=<ref>` from root
   main. For a new untracked plan use the receipt's
   `LIFECYCLE_ARGS="--json --local --plan <path> --source-branch main"`
   to commit the docs-only baseline before `make task-start`.
7. Close on-main maintenance with `make plan-done TASK=<maint-ref>`. Use
   `make task-finish` for feature worktrees.

## Recovery

Resume through the gateway with immutable parameters. Treat native return
codes and partial progress as evidence and reconcile unknown dashboard refreshes.
Keep independent qualification as production proof. Record missing dependencies
as findings and surface a blocker when recording cannot complete. If a
codebase-graph MCP is connected, apply the [graph evidence checks](../investigate/body.md#codebase-graph-capability-optional)
and verify suspect anchors in source.
