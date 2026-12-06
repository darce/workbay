# Review

## Mode detection

For a generic review or audit request, honor an explicit mode first. Otherwise
route each requested target using the first matching row.

| Signal | Managed route and skill |
| --- | --- |
| Plan, epic, roadmap, ADR, or artifact under `docs/tasks/`, `docs/epics/`, `docs/roadmaps/`, or `docs/workbay/contracts/` | `/wb-review-plan` via [planning-review](../planning-review/body.md) |
| Implementation review with multiple reviewers, an explicit slice review, or a coverage target | `/wb-review-slice` via [review-parallel](../review-parallel/body.md) |
| Source under `apps/`, `packages/`, `scripts/`, or `mk/`, a code or workflow diff, feature branch, or PR | `/wb-review-code` via [branch-review](../branch-review/body.md) |

For a request covering both implementation and planning artifacts, run the
matching passes separately.

## Core Process

Use the [managed command map](../../../docs/workbay/instructions.md) to invoke
the selected route. Forward the branch, candidate, slice, or document scope as
applicable. Follow that skill for findings, verdict, run recording, and receipts.

## Recovery

Ask once which pass the user wants if the mode remains unclear after inspection.
