# Scope

Skip when the request or approved spec sets scope.

## Core Process

Ask material questions. [Record answers](../handoff-lifecycle/body.md) via
`record_event`. Send MVP, success checks, and exclusions to planning. Use
[TDD](../tdd/body.md) for implementation.

## Non-Functional Intake

Follow the [canon pointer](../../../docs/workbay/rules/heuristics-canon.md).

| Trigger | Question | Canon row |
| --- | --- | --- |
| User-facing response-time expectation | Target **p95/p99**? | [PERF-01] **Percentiles, not averages** (Latency: Reduce Delay in Software Systems, ch. 2 + Designing Data-Intensive Applications, ch. 1) |
| Write triggered by network/client/queue | **Idempotency / retry semantics** — exactly-once required, or safe to re-run? | Only when the write is retried (a network or DB call retry, or hedging) or delivered by an at-least-once queue: [RES-01] **Retry without idempotency** (Designing Data-Intensive Applications, ch. 8). A single write that is never retried cites no row. |
| Reads of cached/replicated/derived data | **Acceptable staleness** — how fresh; must user see their own write? | Only when the plan adds a replica, read-replica, cache or multi-region copy: [DATA-01] **Consistency model must be stated** (Designing Data-Intensive Applications, ch. 5). Derived data alone cites no row; the staleness question still applies. |
| New feature/service with non-trivial traffic | **Scale / load** — req/sec, read:write, fan-out; what breaks at 10×? | [ARCH-12] **Quality attributes drive the skeleton** (Just Enough Software Architecture, ch. 2) |
| Dependency on external/back-end service | **Failure-mode / degraded behavior** — degrade, fail-fast, or queue when X is down/slow? | workbay practice (no canon row) |
| Launch / promo / email blast / public endpoint | **Spike / self-denial** — worst-case peak and where it lands? | workbay practice (no canon row) |
| Writes behind replication/async ack | **Durability / data-loss tolerance** — ok to lose last N seconds on crash? | workbay practice (no canon row) |

For intake, the `DATA-01` row applies only when the plan adds a replica, read-replica, cache or multi-region copy.
Exempt a single-node single-store design. At intake, cite `ARCH-12` when a non-trivial-traffic feature is accepted with the load risk named but no quality-attribute target recorded.

## Recovery

Send blockers to planning.
