# Branch Lifecycle

Use `/wb-land` for branch start, verification, landing, and cleanup of approved
plan-backed work or authorized maintenance. Do not use when drafting plans or
running the RED → GREEN loop within a slice.

Follow the [development workflow](../../../docs/workbay/rules/development-workflow.md)
and the [CLI-first contract](../../../docs/workbay/instructions.md#cli-first-universal-contract).

Main-branch protection is enforced at tool time. The
[`.github/hooks/guard-main-branch.py`](../../.github/hooks/guard-main-branch.py)
PreToolUse guard (the VS Code and Codex harness command) blocks protected edits on
`main` and `master`; the Claude, Cursor, and Grok harnesses run the shell variant
`scripts/hooks/guard-main-branch.sh`. Make edits on the task branch that
`make task-start` creates, not on root `main`.

## Core Process

1. From root `main`, require a passing planning review with zero open findings.
   Run `make plan-accept TASK=<task-ref>` before `make task-start TASK=<task-ref> PLAN=docs/plans/<NNNN>-*.md OBJECTIVE="..."`.
   Keep the explicit plan path and numbered branch suffix. For a reviewed
   untracked draft, use the receipt's
   `LIFECYCLE_ARGS="--json --local --plan <path> --source-branch main"`.
   Authorized planless maintenance can start without `PLAN=`. Allocate new IDs
   from [all refs](../../../docs/workbay/rules/planning-artifact-home.md#plan-id-allocation).
2. Confirm `target_branch` and `target_worktree_path` with
   `load_session(read_profile="identity", ...)` or
   `get_handoff_state(read_profile="identity", ...)`. Move to the owning worktree,
   run `make context`, and use `switch_task` if the active task is wrong.
   For `set_handoff_state` updates, pass the live `expected_revision`.
3. Run `make slice-start`, edit, verify, and run `make slice-commit`. Record
   closure with `close_slice` and include evidence-backed checklist ticks.
   Use `record_event` for uncaptured test results with the command, actual
   outcome and exit code, and exact tested SHA. Follow [commit policy](../commit2git/body.md).
4. Run the owning formatter before lint and checks.
5. Run `make review-ready` and clear verification and contract blockers.
6. Land each durable worker tip on its named feature ref. Pin the verified
   40-hex SHA and serialize mutations of shared targets. Refresh dependent
   revisions and resolve incomplete or indeterminate receipts before relying on them.
   Use `workbay lane status --json` or `workbay lane list --json` for inspection.
   Run `workbay lane reclaim-scan --json` to check reclaim eligibility before
   `workbay lane close --json`.
7. Apply [branch review](../branch-review/body.md) to the exact feature candidate.
   Adjudicate findings at source, verify affected contracts after each fix, hold
   main integration on unresolved HIGH findings, and record explicit dispositions
   for deferrals. Close findings individually with their evidence and exact SHA.
8. Run `make finalize-plan TASK=<task-ref>` before final verification. The
   command may commit evidence-backed checklist updates. `nothing_to_tick` and
   `skipped_no_plan` are valid outcomes.
9. Verify candidate SHA `S` with passing tests, branch review, structured slice
   evidence, and resolved task obligations. Any new HEAD needs fresh proof.
   Run `make wb VERB=ship TASK=<task-ref>` for task-bound close-check, pinned
   integration, and canonical cleanup. Pass `TASK=` to a standalone
   `make handoff-close-check`.
10. Let ship own `task-finish`, lane teardown, checklist verification, archive
    with `--keep-live`, and cleanup. Require a receipt proving integration and
    root back on `main`. Preserve and retry `cleanup_pending` even with `ok: true`.
11. From the primary checkout run the strict post-ship gate at
    `receipt.integration_sha` using
    `integrity_check(payload={"kind":"close","task_ref":"<owner-task-ref>","enforce":true,"require_fresh_tests":true,"current_commit_sha":"<integration-sha>"})`.
    Require `ok: true`, `data.ready_to_close: true`, evaluated unskipped gates,
    and the live `done` owner. If the integration SHA differs from `S`, record
    fresh tests and slice evidence there before the gate.

Admit independent lanes from their input, write ownership, verification, and
output contracts. Order shared refs, index writes, root-main switches, and
plan ID allocation by dependency.

## Remote execution

Apply the [offload playbook](../../docs/workbay/rules/offload-remote-playbook.md).
Under `remote_only`, use `/wb-offload` with an explicit preflight-admitted remote
backend. Record `remote_required` or a failed probe as a blocker. Keep the
backend pinned in every mode. The [offload capacity fallback](../offload/body.md#operator-authorised-fallback-capacity-only)
requires explicit operator approval. The host owns
`workbay handoff ingest --from OUTPUT/handoff.json --json`.

## Recovery

Read `workbay task state --json` for task identity. Stop on `plan_baseline_missing`,
a missing plan suffix, or cwd drift. Follow [lifecycle recovery](../../../docs/workbay/rules/lifecycle-recovery.md)
before targeting a task whose worktree is absent. Restore a task's root `.venv`
if `pytest` resolves to a pyenv shim. Rerun provisioning or `source .venv/bin/activate`.
