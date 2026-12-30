# Worktree Lane Brief

Task: `{{TASK_REF}}`
Lane: `{{LANE_ID}}`
Branch: `{{BRANCH}}`
Worktree: `{{WORKTREE_PATH}}`
Date: `{{DATE_EST}}`
Author: `{{MODEL_IDENTITY}}`

## Objective

{{OBJECTIVE}}

## Owned Paths

{{OWNED_PATHS}}

## Required Docs / Contracts

{{REQUIRED_DOCS}}

## Required Tests

Pass the explicit workspace Python interpreter (`.venv/bin/python`) in `--test-cmd`.

{{TEST_COMMANDS}}

## Forbidden Moves

- Do not edit outside Owned Paths or weaken tests.
- Do not return `handoff_action: "needs_guidance"` on turn 0 (first turn) before reading the brief and owned files.
- Always return a structured JSON handoff with `handoff_action`.

## Non-Goals

{{NON_GOALS}}

## Definition of Done

{{DONE_DEFINITION}}

## Per-Slice Review

After each slice, run `/wb-review-code` (single-reviewer, no subagent fan-out) followed by
`/wb-auto-fix` on your own findings. This in-lane pass is a **non-authoritative smoke test** — it
catches obvious regressions before the next slice but does not gate merge. The orchestrator's
`/wb-review-slice` at branch-complete is the **sole merge gate**.

## Shared MCP Commands

```bash
{{STATUS_COMMAND}}
```

```bash
{{REPORT_COMMAND}}
```
