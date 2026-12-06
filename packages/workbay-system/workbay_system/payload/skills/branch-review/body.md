# Branch Review

Use `make review-run` for lane/local changes and a pinned base/candidate diff
for committed feature branches. Do not use when reviewing plans.

Follow the [branch review guide](../../../docs/workbay/rules/branch-review-guide.md).
Route the diff by what it changes through the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md#how-to-apply).

## Review contract

Give reviewers the same exact base/candidate SHAs and tree, scoped diff,
touched contracts, test commands and results, prior findings and verdicts,
graph anchors and freshness, retrieval status, applicable canon material,
and [independent original cases](../../docs/workbay/rules/frozen-acceptance-qualification.md#minimum-independent-packet).
Verify claims in source when capability is missing. Record the selected
backend and preflight receipt. Keep invocation, scope, and provenance pinned.
Run independent read-only lanes with isolated finding writes and order ref
mutations by dependency. The coordinator owns adjudication and recording.

## Core Process

1. Confirm the owner task and worktree with `make status LIFECYCLE_ARGS=--json`
   and pass `task_ref`. For ad-hoc review on main, register an in-progress
   `MAINT-*` through `set_handoff_state`. If stale rows cause ambiguity, dry-run
   `make task-reap`, apply only to closeable rows, then rerun `make context`.
   See [lifecycle recovery, Surface 5](../../../docs/workbay/rules/lifecycle-recovery.md#surface-5-ambiguous-active-task-raise).
2. Pin full SHAs. Prefer the latest `slice_packet`. For `branch_diff` fallback,
   use `load_session(read_profile="review_packet", response_budget_bytes=16000, ...)`,
   `search_handoff` for the latest `slice_complete`, `get_verified_tests`, and
   `review_findings`. Run independent evaluations on the exact candidate in
   [qualification order](../../docs/workbay/rules/frozen-acceptance-qualification.md#required-order).
3. Triage with `get_review_findings_summary` and `reconcile_review_findings`.
   Use `review_runs` to read branch rounds for subject `.`. Before repair dispatch,
   classify each finding against an original case or a causal base/candidate
   regression. Route original coverage gaps to harness repair and recomputation.
   Keep dispatch repetition and round limits across label or tip changes.
4. Record accepted defects through `review_findings`, batching when appropriate.
   Include candidate SHA, scope, evidence, and mechanism. Update or reopen
   matching IDs. Explain adverse hypotheses or name the unresolved evidence.
5. Apply [blocking scope](../../docs/workbay/rules/review-blocking-scope.md).
   Hold merge for blocking listed-open or introduced defects and high-severity
   blocking pre-existing defects. Record follow-up defects as tracked open work.
   Select `pass`, `pass_with_findings`, `conditional_pass`, or `fail`.
6. Use `record_event` for the verdict decision with scope, evidence, exact base,
   candidate, and tree. Attribute branch and commit to the reviewed candidate.
   Link it with `review_runs(review={"operation": "record", "review_mode": "branch", "subject_kind": "branch", "subject_path": ".", ...})`.
   Use a unique run ID and `max_review_rounds=5`.
7. Recheck open findings. Report `slice_packet` or `branch_diff` scope, actual
   recording receipts, and any unresolved IDs. Reverify affected contracts and
   the exact final candidate after edits. Rerun the full branch pass when scope
   or integration contracts change. Route a second responsibility to
   [refactor](../refactor/SKILL.md). Close on-main review with
   `make plan-done TASK=<maint-ref>`.

### Finding closure

Use `review_findings` with operation `resolve` and individually verified IDs.
Include fix provenance in `resolution_notes` (up to 500 chars) and evidence
specific to each original case in `verification_evidence` (up to 2,000 chars).
Check `verified_commit_sha` against the exact tested SHA. Ancestry and automatic
tests alone are insufficient.

### Candidate readiness

For zero-open readiness, require evaluated, unskipped
`make handoff-close-check TASK=<task-ref>` evidence at the exact candidate.
[Branch lifecycle](../branch-lifecycle/body.md#core-process) owns ship and the
separate strict post-ship gate. If closing the task, run `integrity_check` at
the integration SHA as specified there. Keep incomplete outcomes open until
both receipts satisfy their gates.

## Recovery

Leave pending or unverified IDs open and resolve refusal causes with fresh proof.
Preserve the update and reopen guards.

## Evidence access

Follow the [CLI-first contract](../../../docs/workbay/instructions.md#cli-first-universal-contract).
For operations outside that surface, use the installed `mcp-workbay-handoff`
console or MCP.

### MCP writes:

Do not write directly to `.task-state/handoff.db`. Remote lanes return scope,
evidence, exact SHA, and adjudication for coordinator recording. Report pending
recording when a receipt is absent.

If a codebase-graph MCP is connected, follow the
[graph evidence checks](../investigate/body.md#codebase-graph-capability-optional).
Use `get_architecture`, `trace_path`, and `detect_changes` for impact. Verify
TESTS gaps in source.
