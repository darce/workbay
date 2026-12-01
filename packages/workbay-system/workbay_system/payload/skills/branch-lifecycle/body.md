# Branch Lifecycle

## Overview

Isolate implementation on its task branch, land each verified tip, and prove
canonical cleanup before the strict post-ship gate.

## Trigger

Use `/wb-land` for approved implementation or authorized maintenance, branch
review readiness, integration and `make task-finish`. Do not use when planning
on `main`, reviewing a plan, or running a within-slice RED → GREEN loop.

## Goal

Ship the verified candidate, confirm the owning task is closed, and return
the primary worktree to `main` with unrelated worktrees intact.

## Canonical Policy

- [Development workflow](../../../docs/workbay/rules/development-workflow.md), [lifecycle map](../../../docs/workbay/lifecycle-map.md), and [branch review guide](../../../docs/workbay/rules/branch-review-guide.md).
- `workbay <noun> <verb> --json` is the primary universal contract. Discover verbs with `workbay commands --json`. MCP is a thin optional interactive projection over the same authority. See [CLI-first rules](../../../docs/workbay/instructions.md#cli-first-universal-contract).
- Lane and task commands: `workbay lane status --json`, `workbay lane list --json`, `workbay lane close --json`, `workbay lane reclaim-scan --json`, `workbay task state --json`. Remote artifact ingest is host-only via `workbay handoff ingest --from OUTPUT/handoff.json --json`.
- Heuristics: follow the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md) (one pinned, digest-verified release). Route the diff by what it changes, keep only the rows whose trigger fires, apply the Verification of every card that lists a kept ID, and cite `[FAM-NN]` with the rule's bold name and Source cell. `B` blocks, `S` needs a named exemption, and a `J` rule you lack context for is escalated, not skipped.
- Use [allocation and gate policy](../../docs/workbay/rules/offload-remote-playbook.md#allocation-and-gate-policy) for deterministic mechanics, admission, and preflight receipts. In any mode (`remote_only`, `local_ok`, or no ledger), a backend refusal is surfaced as a recorded blocker, never silently downgraded to another backend, local or remote; the one exception is the `offload` skill's *Operator-authorised fallback (capacity only)*.
- For `remote_only`, go through `/wb-offload` with an **explicit** remote backend that its preflight probe reports available; `grok-remote` is discontinued and never a default for dispatch. Here a `remote_required` refusal (or a failed remote probe) is surfaced as a recorded blocker, never silently downgraded to a local backend. See the [remote playbook](../../docs/workbay/rules/offload-remote-playbook.md).

## Core Process

1. For plan-backed work, require a passing planning review with zero open findings and run `make plan-accept TASK=<task-ref>` on root `main` before task start. Open the isolated task with `make task-start TASK=<task-ref> PLAN=docs/plans/<NNNN>-*.md OBJECTIVE="..."` and run `make context`. The explicit `PLAN=` preserves the plan link and `-plan<NNNN>` branch/worktree suffix. Authorized maintenance without a plan skips acceptance and `PLAN=`. For a reviewed untracked draft use the receipt's `LIFECYCLE_ARGS="--json --local --plan <path> --source-branch main"`. Claim any net-new plan ID using [all refs](../../../docs/workbay/rules/planning-artifact-home.md#plan-id-allocation) and commit its plan doc to the feature branch immediately.
2. Confirm `target_branch` and `target_worktree_path` before edits or writes. For cold start use `load_session(task_ref=<task-ref>, read_profile="identity")` or `get_handoff_state(task_ref=<task-ref>, read_profile="identity")`, move into the owning worktree, and run `make context`. Use `switch_task` when the active task is wrong.
   For handoff metadata updates, call `set_handoff_state` from the owning worktree with the current task revision as `expected_revision`.
3. Run bounded `make slice-start` → edit → passing evidence → `make slice-commit` slices. Record closure with `close_slice`. In linked worktrees prefix the commit subject with the worktree name per [commit policy](../commit2git/body.md). Slice commit includes evidence-backed checklist ticks in the same commit.
   For verification the slice runner did not capture, use `record_event` with a `test_result` event. Include the command, pass/fail result, and exact tested SHA as `actor.commit_sha`.
4. Run `make format` after each slice and before lint/checks. In monorepo lanes prefer the owned package's formatter. Address remaining failures after the formatter runs.
5. Run `make review-ready` before handoff and clear missing verification or contract drift. Apply finding dispositions at the review gate. Mechanical lane reap uses durable ancestry and no-live-writer evidence.
6. Land each durable, self-verified worker tip on its named feature ref using [exact-tip landing](../../docs/workbay/rules/offload-remote-playbook.md#review-lanes). Pin the 40-hex verified SHA from the canonical workspace. Serialize shared-target mutations and refresh any dependent input revisions. Treat `moved`, incomplete, or indeterminate receipts as retry/blocker states. Admit independent frontiers within measured capacity.
7. Review the branch-complete exact candidate with branch-review's authority and context packet. Adjudicate findings against source, group fixes by actual dependencies, and verify and review affected contracts at each new tip. Expand scope if integration contracts change. Unresolved HIGH findings hold main integration. Give MEDIUM and LOW deferrals explicit rationales and dispositions. Close only individually verified IDs with exact commit, scope, provenance, and guard evidence. At budget exhaustion or nonprogress record unresolved IDs and a typed blocker.
8. Run `make finalize-plan TASK=<task-ref>` after candidate-changing work and before the final gate. It commits only evidence-backed plan ticks, so it can change the candidate SHA. `nothing_to_tick` and `skipped_no_plan` are valid no-ops.
9. Verify final SHA `S` with passing tests, branch review, structured slice evidence, and resolved task obligations. Amend, squash, rebase, landing, or a new commit requires renewed exact-candidate evidence. Run `make wb VERB=ship TASK=<task-ref>` for the task-bound local close check, pinned-SHA integration (default `--ff-only`), and canonical cleanup. Keep main/ref mutation ordered with revision guards. A standalone local `make handoff-close-check` needs explicit `TASK=`. Keep the candidate fixed after it passes.
10. Let ship's `task-finish` path own task `done`, lane close/reap, verify-only checklist sync, archive, dashboard, and guarded cleanup. The archive uses `--keep-live` to retain the `done` owner row. Require the final ship receipt to prove integration and cleanup, including root back on `main`. Preserve and retry `cleanup_pending`, even when a child receipt has `ok: true`. Use canonical cleanup without manual status, archive, or worktree surgery.
11. After successful ship, run the separate raw strict gate from the primary checkout:
    `integrity_check(payload={"kind":"close","task_ref":"<owner-task-ref>","enforce":true,"require_fresh_tests":true,"current_commit_sha":"<receipt.integration_sha>"})`.
    Require `ok: true`, `data.ready_to_close: true`, evaluated unskipped gates, and the live `done` owner. If the integration SHA differs from `S`, record fresh tests and structured slice evidence at that SHA, then run the gate. Ancestry and tree equivalence do not substitute for exact evidence. A missing owner row or refused gate leaves the task incomplete.

Admit lanes from a dependency DAG with declared inputs, owned writes, verification
SHA, output schema and target. Order shared ref, git index, root-main checkout,
plan ID allocation and overlapping writes by actual conflict or data dependency.
Use [GRPH-01] **Model the work as a DAG, then topological-sort** (The Algorithm Design Manual, ch. 7)
and [GRPH-33] **A node without a contract cannot be parallelised** and
[GRPH-32] **An edge exists only where data moves** (practice label bootstrap).

## Common Rationalizations

Keep both close receipts. Ship runs the local readiness check. The raw gate
requires post-ship integration, cleanup, and the live owner row.

## Red Flags

Stop on `plan_baseline_missing`, a missing numbered-plan suffix, or cwd drift.
Repair the baseline or branch claim from [lifecycle recovery](../../../docs/workbay/rules/lifecycle-recovery.md) before writes.

## Recovery

- `review_findings` and `review_runs` are covered by the rationale/shape hooks and worktree attribution. MCP writes from the wrong cwd can be attributed to the wrong task.
- For an implementation branch without a linked worktree, do **not** call `set_handoff_state`, `record_event`, `close_slice`, `review_findings`, or `review_runs` against that task. Follow the [pre-worktree MCP write recovery](../../docs/workbay/rules/development-workflow.md#pre-worktree-mcp-writes).
- If `pytest` resolves to a pyenv shim in the task worktree, restore its root `.venv`: rerun lifecycle provisioning or `source .venv/bin/activate`.
- If the implementation worktree is missing or the shell is misplaced, follow [worktree write recovery](../../../docs/workbay/rules/lifecycle-recovery.md#worktree-write-recovery). Move inherited dirty code to its owning feature branch before new edits.
- Match unticked checklist items to recorded test commands, exact changed files or decision IDs. Use [checklist sync](../../../docs/workbay/rules/development-workflow.md#checklist-sync) before the final gate. Finish only verifies ticks.

## Convergence Criteria

Ship and raw close both passed on their evidenced SHAs. The root is on
`main`, cleanup is complete, and the dashboard reflects the closed task.

## See Also

- [TDD](../tdd/body.md) and [incremental implementation](../incremental-implementation/body.md)
