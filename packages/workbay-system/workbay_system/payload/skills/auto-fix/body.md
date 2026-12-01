# Auto-Fix

## Overview

Drive one failing test to green in a bounded feature-branch loop. Each
candidate commit gets its own test result.

## Trigger

Use `/wb-auto-fix` with a reproducible `failing_test_cmd` for a localized fix on
an active feature task. Do not use when planning, reviewing, working on
`main`/`master`, or implementing a structured feature slice.

## Goal

Stop on the first passing result tied to HEAD. Then record slice closure and
run the post-loop gate once. Exhaustion leaves a blocker and the commits.

## Canonical Policy

- [Development workflow](../../../docs/workbay/rules/development-workflow.md) governs verification and commit evidence.
- Heuristics: follow the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md) (one pinned, digest-verified release). Route this skill's artifact as **failing test or incident investigation**, keep only the rows whose trigger fires, apply the Verification of every card that lists a kept ID, and cite `[FAM-NN]` with the rule's bold name and Source cell. `B` blocks, `S` needs a named exemption, and a `J` rule you lack context for is escalated, not skipped.
- Use [allocation and gate policy](../../docs/workbay/rules/offload-remote-playbook.md#allocation-and-gate-policy) when considering re-offload. For eligible slices under `remote_only`, go through `/wb-offload` with an **explicit** remote backend that its preflight probe reports available; `grok-remote` is discontinued and never a default for dispatch. A `remote_required` refusal (or a failed remote probe) is surfaced as a recorded blocker, never silently downgraded to a local backend. See the [remote playbook](../../docs/workbay/rules/offload-remote-playbook.md).

## Precondition

Read `get_handoff_state(sections="identity")`. With no active task or
`target_branch` unset, `main`, or `master`, stop with zero MCP writes and
point to `make task-start TASK=<task-ref>`. Once valid, record the opening
with `record_event(event={"event_kind":"decision","decision":"<tag>_auto_fix_open_<task>_<slug>", ...})`
and state which test and `scope_hint` bound the work.

## Core Process

### Per iteration

1. Read `get_handoff_state(sections="identity")`. Never request `detail="full"` mid-loop.
2. Inspect only files implicated by `scope_hint` or the failure. Make the smallest fix and commit it on the feature branch with `make slice-commit TASK=<task-ref> MSG="wip(auto-fix): iter <N>"`.
3. Run `failing_test_cmd`, capture output, and persist
   `record_event(event={"event_kind":"test_result","command":failing_test_cmd,"passed":<bool>,"actor":{"commit_sha":<HEAD>}})`.
4. Exit on the first `passed=true` `test_result` / `verified_tests` row for HEAD. If red, continue to `max_iterations` (default 5), then record a typed blocker with `record_event(event={"event_kind":"blocker","operation":"add", ...})`, retain the WIP commits, and exit non-zero.

### Finalization

1. If squashing the WIP commits, re-run the scoped test and record a fresh passing result at the new HEAD.
2. Record the canonical `slice_complete` decision via `close_slice(task_ref=<active>, work_ref=<task>, author_tag=<tag>, slug="autofix", session=<session>, expected_revision=<rev>, actor={"commit_sha":<HEAD>}, rationale=<structured summary>)`. Use `## Changes`, `## Verification`, `## Schema / Contract Changes`, and `## Open Threads`.
3. Close or defer any review-tracked defects before the gate. Record them in branch mode and resolve via the commit-backed `review_findings(review={"operation":"resolve", ...})` path. The manual status update bypasses required evidence.
4. Set `set_handoff_state(task_ref=<active>, status="done", status_only=True)` if needed. Call `integrity_check(payload={"kind":"close","enforce":true,"require_fresh_tests":true,"current_commit_sha":<HEAD>})` exactly once after convergence. Surface named close failures without re-entering the fix loop.

### Cadence

Iterate inline on Codex and Copilot. On Claude Code, use `ScheduleWakeup`
only while waiting for an external signal. Use `delaySeconds<270` for a
warm-cache wait or `delaySeconds>=1200` for idle waits. Never wait 300 seconds.

## Common Rationalizations

Use the committed HEAD test row as the loop exit. The close gate belongs
after slice closure and task status.

## Red Flags

A regression outside the scoped test stops the loop. Record it with
`review_findings(review={"operation":"record","review_mode":"branch", ...})`
and exit non-zero for triage.

## Recovery

On cancellation, retain WIP commits without finalizing. For a refused close,
resolve only the named conditions, refresh affected evidence, and retry
the gate outside the iteration loop.

## Convergence Criteria

A passing row covers HEAD, canonical slice closure is recorded, and the
single post-loop gate is green. A bounded red run ends with its blocker.

## See Also

- [TDD](../tdd/body.md) and [root-cause investigation](../investigate/body.md)
