# Planning Review

## Trigger

Use `make plan-review DOC=<path>` for a plan, epic, ADR, roadmap, or assessment
that needs a durable readiness verdict. Route pre-review triage to
[plan-draft](../plan-draft/body.md) and implementation diffs to
[branch-review](../branch-review/body.md).

## Canonical Policy

Use [repository instructions](../../../docs/workbay/instructions.md) for task
identity and receipts. Apply the [planning review guide](../../docs/workbay/rules/planning-review-guide.md)
for checklist, severity, and [heuristics canon](../../../docs/workbay/rules/heuristics-canon.md)
procedure. Route the artifact as **architecture proposal or adr**, plus
**estimate or forecast in a plan** when it carries estimates.

## Core Process

0. Confirm task, branch, and worktree with `make status LIFECYCLE_ARGS=--json`
   and use `make tasks LIFECYCLE_ARGS=--json` if scope is ambiguous. Resume in
   the task's `target_worktree_path` with explicit `task_ref`. Before an ad-hoc
   main review, register `set_handoff_state(task_ref="MAINT-<slug>-<YYYYMMDD>", objective="...", status="in_progress", target_branch="main")`.
   For an implementation row without a linked worktree, use that MAINT row,
   run `make task-start` once the baseline exists, or wait for the worktree.
   On ambiguity, pass `task_ref` explicitly. If stale rows caused it, inspect
   `make task-reap` (dry-run) before `make task-reap REAP_ARGS=--apply` for
   closeable rows, then rerun `make context`.
   `make context` exits 2 on unresolved ambiguity. Verify the scoped decision
   with `workbay handoff search --task-ref "<task-ref>" --query "<decision-id>" --json`
   or interactive `search_handoff(task_ref=..., queries=[...], record_types=["decision"])`.
1. Run one bounded remote round through the installed gateway from the target worktree.

   ```sh
   make plan-review DOC=<path> LIFECYCLE_ARGS="--task-ref <task-ref> --base-sha <full-commit> --round 1 --scope-decision <decision-id> --review-run-id <stable-id> --session <session> --json"
   ```

   `workbay_orchestrator_mcp.orchestration.plan_review_driver` owns execution
   from both root and payload gateways. Its defaults are `codex-remote`,
   `gpt-6.1-sol`, `high`, `standard`. Explicit `--model` and `--effort` must
   validate with the remote catalogue. An unavailable route stops the pass.
   `--timeout` bounds native transport to 1–1800 seconds (default 900). Round 2
   requires `--prior-adjudication <json-path>`. Later rounds also require
   `--round-justification <reason>`. The prior JSON binds the task, preceding
   round and run ID by its exact byte digest. Invoke each round explicitly.
2. Check the gateway's frozen identity and qualification.

   - NWI02 produces the authoritative pending DTO once. NWI01 lint checks that
     snapshot and the immutable source tree before intent or model input.
     `invalid` exits 1. `unknown` exits 2, including unsupported evidence.
   - `--preflight-only` produces the pending DTO. Resume with the same
     `--review-run-id`, base, and immutable parameters. Completed retries
     return the canonical row without resubmitting. Changed parameters
     conflict. Old unbound rows cannot supply proof.
   - Native submit/status/collect carries the exact base64 bytes, digest,
     immutable source, round, prior adjudication and scope in a read-only
     AgentSpec. Archive transport uses `COPYFILE_DISABLE=1` and
     `COPYINGFILE_DISABLE=1`. A packet, intent, or spool leaves review pending.
   - Inspect prior planning history with
     `review_runs(review={"operation": "list", "review_mode": "planning", ...})`.
     Verify current-state accuracy, consistency, architecture ownership,
     contracts, interfaces, naming, pipeline readiness, and testability.
     Apply the guide's **Junior-Agent Implementability** check to `path:symbol`
     anchors and ground every code claim in source. For `docs/tasks/` plans
     check `docs/workbay/templates/TASK_PLAN.template.md`, including
     `## Consolidated Checklist`, required sections, and **Implementation
     Readiness — Junior-Agent Standard**.
3. Inspect canonical effects in the receipt. The gateway records them once.

   - Every confirmed defect goes in `findings[]`, including out-of-scope
     `follow_up` defects with origin and rationale. Notes carry only bounded
     non-defect observations. Independent qualification checks semantic
     completeness, including defects hidden in prose.
   - Expect `review_findings` batches of at most 100, committed event receipts,
     and linked prior finding reconciliation. On partial recording, resume
     from canonical receipts and never replay a terminal upsert. The stable verdict
     `record_event` precedes the digest CAS on the same pending row.
   - Confirm the job/run, source/tree, subject and packet digests, round, prior
     digest, scope, route, finding IDs, verdict, and CAS match the frozen
     subject. Completion and acceptance recheck the reviewed bytes at effect.
     If that NWI02 dependency is unavailable, hold acceptance.
   - Expect one `render_handoff(kind='dashboard')` refresh. On lost
     acknowledgment, reconcile its unknown outcome before retrying. Delivery
     artifacts and the native job ledger are resumable transport state.
   - Exit 0 attests completed recording and dashboard refresh. Check the
     separate verdict. Report stable `finding_id` values and remaining open
     findings. `review_completed` and `plan_accepted` are separate receipts.

   Gateway failure codes retain native return code and partial progress.

   | Code | Outcome |
   | --- | --- |
   | 20 / 21 / 22 | Parameters / identity conflict / route or catalogue |
   | 23 / 24 / 25 | Native transport or provenance / result or schema / incomplete recording |
   | 26 / 27 / 28 / 29 | Completion CAS / dashboard unknown / busy run / subject unavailable |

4. Require exactly `pass` and zero open planning findings for this subject.
   Direct the operator to `make plan-accept TASK=<ref>` from root main before
   `make task-start`. For a new untracked plan on root main use the receipt's
   `LIFECYCLE_ARGS="--json --local --plan <path> --source-branch main"` to
   commit only that plan. `task-start`, `review-ready`, and
   `handoff-close-check` report `plan_baseline_missing` until the docs-only
   baseline exists. `pass_with_findings`, `conditional_pass`, `fail`, or an
   absent run keep acceptance blocked.
5. Close an on-main MAINT row with `make plan-done TASK=<maint-ref>` from any
   checkout. That sets `done` and runs the MAINT sweep. Reserve
   `make task-finish` for feature worktrees.

## Recovery

- Resume through the normal gateway with the same stable run ID and immutable
  parameters. Keep independent remote qualification as the proof of
  production capability. Fixtures and in-session reasoning supply support only.
- Record a missing planning dependency as a finding. If the recording
  surface is unavailable, stop and record the blocker when access returns.
- For code anchor checks, when a codebase-graph MCP is connected use the
  [shared graph evidence checks](../investigate/body.md#codebase-graph-capability-optional).
  Verify missing or suspect symbols in source before recording an invented-API finding.
