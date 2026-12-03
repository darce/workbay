# Branch Review

## Trigger

Review a feature branch or implementation diff. Use `make review-run` for
lane/local working-tree review. Review a committed branch against its pinned diff.

## Canonical Policy

Use [repository instructions](../../../docs/workbay/instructions.md) for state
and receipts, the [branch review guide](../../docs/workbay/rules/branch-review-guide.md)
for the complete checklist, and the [development workflow](../../docs/workbay/rules/development-workflow.md)
for lifecycle gates.
- Heuristics: follow the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md) and route the diff by what it changes. For that route, keep only the rows whose trigger fires, apply the Verification of every card that lists a kept ID, and cite `[FAM-NN]` with the bold rule name and Source cell. `B` blocks, `S` needs a named exemption, and a `J` rule you lack context for is escalated, not skipped.

## Review contract and parallel frontiers

Give each slice, whole-branch, or integration reviewer the same exact base and
candidate SHAs, candidate tree, scoped diff, touched contracts, test commands
and receipts, prior findings and verdicts, graph anchors and freshness, semantic
retrieval status, applicable canon rows and sources, and the
[independent original-case packet](../../docs/workbay/rules/frozen-acceptance-qualification.md#minimum-independent-packet).
Report missing graph or semantic capability, and confirm claims in source.
Similarity and unavailable retrieval provide no proof of correctness.

Define a contract for each lane with its input commit, scope, output schema, and
provenance. Run independent read-only work with isolated finding writes. Order
shared ref mutations and integration by dependency. The coordinator adjudicates
deterministically, preserves reviewer lineage, and owns the complete branch
checklist, verdict, and recording. Use the selected installed capability and
native preflight receipts for remote execution and payload authorization.
Preserve resolved invocation values. Report typed refusals and keep the selected
backend pinned.

## Core Process

0. Confirm task, branch, and worktree with `make status LIFECYCLE_ARGS=--json`;
   use `make tasks LIFECYCLE_ARGS=--json` if more than one task may be active.
   Resume in the task's `target_worktree_path` and pass `task_ref` explicitly.
   For ad-hoc review on main, register
   `set_handoff_state(task_ref="MAINT-<slug>-<YYYYMMDD>", objective="...", status="in_progress", target_branch="main")`.
   On ambiguity use `task_ref=` / `TASK=` or follow
   [Surface 5](../../docs/workbay/rules/lifecycle-recovery.md#surface-5-ambiguous-active-task-raise)
   for `make task-reap` then `make context` (exit 2 on ambiguity).
1. Pin the base and candidate to full 40-hex SHAs. Use the latest `slice_packet`
   or inspect `git diff <base>...<candidate>`. `make review-run` inspects only
   local changed files. If the slice packet or orchestrator is unavailable,
   declare `branch_diff` context and use the guide's fallback:
   `load_session(task_ref=..., read_profile="review_packet", response_budget_bytes=16000)`,
   `search_handoff(queries=["slice_complete"], record_types=["decision"], limit=1)`,
   `get_verified_tests`, and `review_findings(list)`. Preserve the selected
   execution backend. Before model merge review, run the independent evaluations
   on the exact candidate in [qualification order](../../docs/workbay/rules/frozen-acceptance-qualification.md#required-order).
2. Pre-triage existing findings with `get_review_findings_summary` and
   `reconcile_review_findings`. Use `review_runs(review={"operation": "list", "task_ref": "<owner-task-ref>", "subject_path": ".", "review_mode": "branch", ...})`
   to read all rounds for the stable branch subject.
3. Run the full checklist against source and fresh candidate evidence. Before
   repair dispatch, classify each finding against an original case or a causal
   base/candidate demonstration of an introduced regression. Route original
   coverage gaps to harness/workflow repair and recomputation. Apply the
   qualification rule's third-dispatch and repetition checks across label or tip changes.
4. Record accepted defects with `review_findings` (`batch_record` for multiple)
   before reporting. Include scope, commit, source anchors, mechanism, and
   verification. Update or reopen matching IDs. Explain rejected hypotheses in
   the verdict or record a named evidence blocker. Uncertainty, nonreproduction,
   and prior similarity are insufficient grounds for a finding, a fix, or `wontfix`.
5. Choose `pass`, `pass_with_findings`, `conditional_pass`, or `fail` under the
   [blocking scope](../../docs/workbay/rules/review-blocking-scope.md). Hold merge
   for `[blocking]` `[listed-open]` or `[introduced]` findings, or high-severity
   `[blocking]` `[pre-existing]` findings. Only those findings can fail the
   verdict. Record and report every `[follow-up]` in full as tracked open work.
6. Record the verdict with `record_event(event={"event_kind": "decision", ...})`
   for the owner task. Put the exact base and candidate, candidate tree, scope,
   and evidence in the rationale. Set `actor.branch` and `actor.commit_sha`
   to the reviewed branch and candidate.
7. Link that decision to
   `review_runs(review={"operation": "record", "review_run_id": "<unique-run-id>", "session": "<session-id>", "task_ref": "<owner-task-ref>", "review_mode": "branch", "subject_kind": "branch", "subject_path": ".", "verdict": "<verdict>", "verdict_decision": "<decision-id>", "actor": {"branch": "<reviewed-branch>", "commit_sha": "<candidate-40hex>"}, "max_review_rounds": 5})`.
   Keep subject `.` and the round budget across changes of tip or run ID.
   Use `branch_diff` only as a scope label.
8. Recheck open findings, then apply the gates below if eligible. Close an
   on-main review's MAINT row with `make plan-done TASK=<maint-ref>`.

Use the [CLI-first contract](../../../docs/workbay/instructions.md#cli-first-universal-contract)
where a universal verb exists. The installed `mcp-workbay-handoff --workspace-root <repo>`
console supports `review-findings`, `review-runs`, and `event` for other operations.
Do not write directly to `.task-state/handoff.db`. An assigned remote lane returns
its adjudicated hypotheses, scope, exact SHA, evidence, and gaps in the required
report for coordinator recording. Report pending recording or a capability
blocker when receipts are unavailable.

### Author-side finding closure

Confirm the task/lane, original anchor, clean committed fix, and individual
source/diff proof and command results at the exact tested SHA. Ancestry and
automatic test evidence alone are insufficient. Resolve only those IDs:

```text
review_findings(review={"operation": "resolve", "task_ref": "<owner-task-ref>", "finding_ids": ["<verified-id>"], "resolution_notes": "<scope, fix, provenance>", "verification_evidence": "<finding-specific proof and command/result at this SHA>"})
```

Prefer one ID per call. Keep notes within 500 characters and evidence within
2,000. Inspect each receipt and match `verified_commit_sha` to the exact
40-hex SHA tested. Preserve the descendant, batch-close, and reopen guards.
Leave pending, missing, context-blocked, and unverified IDs open. A refusal
requires resolving its cause and fresh proof. Never force `update(status="fixed")`.

### Exact-candidate readiness

- For a ready claim with zero open findings, require an evaluated, unskipped
  ready receipt from `make handoff-close-check TASK=<task-ref>` on the verified
  active candidate. Preserve the HIGH/main gate and landing policy.
- [Branch lifecycle steps 9–11](../branch-lifecycle/body.md#core-process) own
  ship, owner transition to `done`, integration, and cleanup. After the ship
  receipt proves integration and cleanup, run the strict post-ship gate from
  the primary checkout:
  `integrity_check(payload={"kind":"close","task_ref":"<owner-task-ref>","enforce":true,"require_fresh_tests":true,"current_commit_sha":"<receipt.integration_sha>"})`.
- Require live owner status `done`, fresh tests and slice-complete evidence at
  that exact integration SHA, `ok: true`, `data.ready_to_close: true`, and
  evaluated, unskipped gates. On a changed SHA, rerun verification and the
  gate using fresh evidence. Keep cleanup-pending and raw-close-refused
  outcomes incomplete. Preserve lifecycle state and finding dispositions.

## Codebase-graph capability (optional)

If a codebase-graph MCP is connected, follow the
[shared graph evidence checks](../investigate/body.md#codebase-graph-capability-optional).
Use `get_architecture`, `trace_path`, and `detect_changes` to check call sites
and blast radius. Treat `query_graph` TESTS gaps as leads for source verification.

## Convergence Criteria

Report `slice_packet` or `branch_diff` scope and actual `MCP writes:` receipts
with finding, verdict decision, review-run IDs, and dashboard refresh outcome.
Continue bounded, scoped review/fix passes only with actionable evidence.
If progress or budget is exhausted, name unresolved IDs and blockers. Recheck
affected contracts and the exact final candidate after changes. Run a full
branch pass when scope or integration contracts change. Route a diff growing
a second responsibility to [refactor](../refactor/SKILL.md).
