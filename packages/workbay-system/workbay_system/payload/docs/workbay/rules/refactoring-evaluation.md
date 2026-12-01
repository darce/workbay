# Refactoring Evaluation Reference

Use these lenses when assessing code health or justifying a behavior-preserving
refactor in [branch review](branch-review-guide.md#code-health-tech-debt-prevention).
Adapt the lens to the consumer's language, architecture, test style, and actual
code. Martin Fowler with Kent Beck, *Refactoring: Improving the Design of
Existing Code*, supplies the baseline vocabulary. Use `REFACTORING_TEXT` when
a local extract is available and cite short method names tied to evidence.

## Smell families

| Pressure | Evidence | Directions to consider |
| --- | --- | --- |
| Unclear names | Readers inspect implementation to learn domain meaning | Rename Variable or Field, Change Function Declaration |
| Duplication or long routines | Repeated validations, condition shapes, or mixed responsibilities | Extract Function or Class, Pull Up Method, Split Phase |
| Wide inputs or data clumps | Repeated groups, flag arguments, primitive domain values | Introduce Parameter Object, Preserve Whole Object, Remove Flag Argument |
| Mutable state | Shared writes, in-place updates, temporal coupling | Encapsulate Variable, Split Variable, Change Reference to Value |
| Change scatter | One concept spans many files or one file changes for many reasons | Move Function or Field, Split Phase |
| Repeated dispatch | Repeated switches, type codes, or role branching | Replace Conditional with Polymorphism, Introduce Special Case |
| Poor boundaries | Feature envy, insider trading, message chains, forwarding wrappers | Move Function, Hide Delegate, Remove Middle Man |
| Oversized or hollow types | Central object, lazy element, or speculative abstraction | Extract or Inline Class, Collapse Hierarchy, Remove Dead Code |
| Comment deodorant | Comments explain unclear flow or warn about fragility | Extract Function, Rename, Change Function Declaration |

Optional overlays apply when the evidence warrants them. Check null handling
and invalid representable states in typed code, dataflow and mutation in
pipelines, substitutability and delegation in objects, tokens and variants
in UI, transaction/retry boundaries and schema drift in persistence, and
fixture fragility or mock fidelity in tests. Look for consumer-specific rules
in contribution docs, contracts, schemas, ADRs and prior findings.

## Canon cues

Verify these citations and apply the fired rules through the
[heuristics canon pointer](heuristics-canon.md).

- Caller null-checks pile up on a boolean or nullable return. [REF-01] **Deceptive booleans** (Refactoring TypeScript, ch. 5).
- A dispatch chain grows a case per value. [REF-02] **Strategy-map over switch** (Refactoring TypeScript, ch. 5).
- Multiple handlers await the same precondition and map its failures. [REF-03] **Gate class** (Refactoring TypeScript, ch. 4).
- A condition stays hard to read after named booleans and domain methods. [REF-04] **Pipe / condition-object** (Refactoring TypeScript, ch. 3).
- A producer-consumer queue has no bound. Consider backpressure (workbay practice, no canon row).
- Parallelism is proposed for a fixed workload without a speedup estimate. [PERF-04] **Amdahl's law** (Latency: Reduce Delay in Software Systems, ch. 2).
- Inspect hot-path runtime-sized nested iteration and the specific algorithm before claiming scaling risk. [PERF-05] **Algorithmic complexity at scale** (The Algorithm Design Manual, ch. 2).

## Severity

| Severity | Code structure | UI or design system |
| --- | --- | --- |
| High | Broad scatter, central object with many jobs, pervasive primitive leakage, unsafe shared state | Missing token system where the UI relies on it, pervasive ad-hoc styling |
| Medium | Long routine, repeated conditionals, data clumps, misplaced behavior | Partial token coverage, inconsistent variants, recurring ad-hoc values |
| Low | Poor naming, speculative wrappers, localized cleanup | Isolated inconsistency or missing variant |

## Optional Python prioritization

Where the repository supports the targets, use the executable workspace
interpreter (`WORKSPACE_PYTHON`, normally `.venv/bin/python`). Generate missing
coverage with `make crap-coverage`, then use
`make crap-report COVERAGE=<path> PATHS=<src>` to rank complexity × coverage.
Use `INCLUDE_UNMEASURED=1` when investigating the classic coverage-zero ranking.
Use the ranking to prioritize inspection. Acceptance still depends on observed
behavior and the task's tests.
