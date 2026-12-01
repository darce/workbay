# Refactor

## Overview

Evaluate design pressure in inspected code and sequence behavior-preserving
remediation. Use the target repository's language, architecture, and tests.

## Trigger

Use `/wb-refactor` for code-health, smell, or tech-debt assessments of a bounded
area. Include design-system or token analysis when UI is in scope. Do not use
when fixing a known bug, auditing security, reviewing a merge candidate, or
planning architecture without inspected code.

## Goal

Deliver prioritized, evidence-backed findings and a dependency-ordered
remediation plan with a verification gate per phase.

## Canonical Policy

- Follow [repository instructions](../../../docs/workbay/instructions.md) and the [development workflow](../../../docs/workbay/rules/development-workflow.md), as well as relevant local contracts and test policies.
- Use the Fowler/Beck vocabulary and relevant stack overlays in the [refactoring evaluation reference](../../../docs/workbay/rules/refactoring-evaluation.md).
- Verify the pinned release through the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md). Cite only triggered rows with their source locators and apply the corresponding card verifications.

## Core Process

1. **Scope.** If MCP is available, use `get_handoff_state(read_profile="identity")`.
   Use explicit `task_ref` after resolving scope. Identify primary source, callers,
   tests, public contracts, ownership, and prior evaluations. Use recent history
   when it explains churn or coupling.
2. **Inspect.** Prefer a connected codebase graph for caller and ownership checks.
   Verify the relevant source and tests before recommending a move. Fall back to
   direct reads when the graph is absent or incomplete. Rank prospective inspection
   with the optional [CRAP report](../../../docs/workbay/rules/refactoring-evaluation.md#optional-python-prioritization)
   where the consumer supports it.
3. **Evaluate.** Measure the concrete pressure at each site: nesting, parameters,
   mutation, duplicate logic, dependencies, fan-in/fan-out, or change scatter.
   Use language-appropriate thresholds. Give each finding one named smell,
   severity, file and lines, observable consequence, a refactoring direction,
   and the smallest behavior-preserving check. Merge overlapping evidence into
   one finding. Use the [severity criteria](../../../docs/workbay/rules/refactoring-evaluation.md#severity).
4. **Sequence.** Name strengths to preserve and the architecture causing repeated
   findings. Add characterization tests before moving weakly covered behavior.
   Prefer small rename/extract and encapsulation steps before cross-boundary
   moves or representation changes. Order by dependency and risk, and give each
   phase finding IDs, effort, prerequisites, concrete steps, and verification.
   Keep UI token changes separate where the dependencies allow it.
5. **Record.** Put the evaluation in the repository's established planning or
   tech-debt location. Record durable findings with
   `review_findings(review={"operation":"record","review_mode":"branch", ...})`
   (use `batch_record` for three or more). Supply actual session, task ref or
   `__repo__` for repo-scoped work, path, severity, description, fix, and
   `line_start`/`line_end` details. Use IDs `REFACTOR-H<n>`, `REFACTOR-M<n>`,
   or `REFACTOR-L<n>`.
6. **Hand off.** Use `record_event(event={"event_kind":"decision","decision":"refactoring_evaluation_<scope>_<date>", ...})`
   with the same task ref and actual session. Record the document path, finding
   counts by severity, validation, and open phases. Confirm the write receipts
   and refresh the operator view via [handoff lifecycle](../handoff-lifecycle/SKILL.md).

## Common Rationalizations

A finding is actionable when it has both a refactoring direction and a check
that would catch changed behavior.

## Red Flags

Split an overbroad target before sampling it. Escalate cross-owner changes as
dependencies and confirm caller contracts before recommending deletion.

## Recovery

Without MCP, save the evaluation in the established location and report the
pending recording. Reuse or update live findings before opening new ones.

## Convergence Criteria

The evaluation states scope, method, inspected evidence, strengths, findings
by impact, and sequenced phases with a checklist. The handoff reports the
durable recording status.

## See Also

- [Code health in branch review](../../../docs/workbay/rules/branch-review-guide.md#code-health-tech-debt-prevention)
- [Root-cause investigation](../investigate/SKILL.md)
