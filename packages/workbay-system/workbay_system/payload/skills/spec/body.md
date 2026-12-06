# Spec

## Overview

Use this skill to turn reviewed intent and code-verified assessment findings into a spec that is ready for ADR and task-plan work. The skill owns requirement shape, traceability, and deferral boundaries; it does not approve implementation.

## Trigger

Use this skill when:

- drafting or revising a repository spec under `docs/specs/`
- closing planning-review findings that require spec coverage
- converting assessment findings into RCL-style requirements
- deciding whether a concern belongs in a spec, ADR, or task plan

Do not use it to approve implementation or to skip ADR/task-plan/review gates.

## Goal

Produce a reviewed-intent spec with stable requirements, explicit traceability, ADR gates where needed, deferral boundaries, validation commands, and downstream guidance for ADR or task-plan ownership.

## Canonical Policy

- [../../../docs/workbay/instructions.md](../../../docs/workbay/instructions.md)
- [../../../docs/workbay/rules/planning-review-guide.md#planning-pipeline-and-lifecycle-compliance](../../../docs/workbay/rules/planning-review-guide.md#planning-pipeline-and-lifecycle-compliance)
- [../../../docs/workbay/rules/planning-review-guide.md](../../../docs/workbay/rules/planning-review-guide.md)
- [docs/workbay/templates/SPEC.template.md](docs/workbay/templates/SPEC.template.md)
- [docs/workbay/templates/ADR.template.md](docs/workbay/templates/ADR.template.md)
- [docs/workbay/templates/TASK_PLAN.template.md](docs/workbay/templates/TASK_PLAN.template.md)

This skill owns spec shape and traceability. It does not approve implementation or replace ADR/task-plan review gates.

## Core Process

1. Load the source artifact first: scope, assessment, prior spec, ADR finding, or planning-review finding.
2. Load only the code anchors needed to verify each requirement. Every major requirement should trace to current code, an assessment finding, or an explicit user decision.
3. Choose the spec path under `docs/specs/` and use existing local spec style before inventing a new format.
4. Write requirements as stable IDs with trace, priority, ADR gate, rationale, and done-when criteria.
5. Separate implementation tiers from implementation permission. Specs may say which requirements are lower-risk, but code still waits for the required ADR/task-plan/review gates.
6. Add an explicit Deferred or Rejected section for tempting alternatives that should not quietly re-enter implementation.
7. End with validation commands and downstream artifact guidance: whether an ADR is required, which task plan should own implementation, and which findings the spec closes.

## Spec Boundaries

- Put user-visible behavior, contracts, constraints, done-when criteria, and deferrals in the spec.
- Put design decisions with alternatives in an ADR when authority, ownership, event semantics, or cross-boundary data models are uncertain.
- Put slice order, branch, lane ownership, and command evidence in a task plan.
- Put observations and code-verified problems in an assessment before writing a broad new spec.

## Recovery

- If the source artifact is missing or too vague, stop and use `scope` or an assessment before drafting the spec.
- If a requirement cannot be verified against current code, mark the trace as pending and keep the spec out of planning review.
- If ADR ownership is unclear, write the spec requirement with `ADR gate: required` and name the blocked decision.
- If MCP is unavailable, draft only provisional text and treat durable finding/decision closure as blocked.

## Review Readiness

Require stable IDs, source traces, priorities, ADR gates, and observable
done-when checks. Map or defer each finding. Name contract owners and consumers,
regression fixtures, UI navigation and empty/error states where applicable,
and deterministic validation commands.

## See Also

- [../../../docs/workbay/rules/planning-review-guide.md#planning-pipeline-and-lifecycle-compliance](../../../docs/workbay/rules/planning-review-guide.md#planning-pipeline-and-lifecycle-compliance)
- [../../../docs/workbay/rules/planning-review-guide.md](../../../docs/workbay/rules/planning-review-guide.md)
- [docs/workbay/templates/ADR.template.md](docs/workbay/templates/ADR.template.md)
- [docs/workbay/templates/TASK_PLAN.template.md](docs/workbay/templates/TASK_PLAN.template.md)
