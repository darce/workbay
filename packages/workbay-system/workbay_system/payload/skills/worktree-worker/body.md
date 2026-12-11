# Worktree Worker

## Trigger

Implement the delegated slice in its assigned worktree. The orchestrator owns
lane registration, shared plans and checklists, final task state, and intake.

## Canonical Policy

Use [repository instructions](../../../docs/workbay/instructions.md) for CLI and
handoff policy. Follow the [development workflow](../../docs/workbay/rules/development-workflow.md#cross-boundary-change-protocol)
for boundary changes and the [lane brief template](../../docs/workbay/templates/WORKTREE_LANE_BRIEF.template.md)
for scope and verification.

## Core Process

1. **Confirm scope before editing.** Check the brief's task, lane, branch,
   worktree, base SHA, owned paths, and test command. In a host-connected
   worktree, read bounded task and lane state through the JSON CLI.

   ```bash
   workbay task state "<task-ref>" --read-profile identity --json
   workbay lane status --task-ref "<task-ref>" --json
   workbay finding list --task-ref "<task-ref>" --status open --json
   workbay continuation load --task-ref "<task-ref>" --lane-id "<lane-id>" --json
   ```

   In a remote sandbox use the supplied immutable lane brief and context packet.
   Focus on findings, blockers, and next actions routed to this lane. If ownership
   is missing, ambiguous, or inconsistent, send the orchestrator a lane-local
   blocker before editing; read-only inspection of the owned paths may continue.
2. **Implement inside ownership.** Read the contracts touching the owned paths at
   the start. If a required contract is missing, record a named blocker, finish
   the parts that do not depend on it, and hand the blocker back.
   Match the changed-file budget. Shared plans, checklists, and sibling files
   require explicit delegation. Route cross-lane dependencies to the orchestrator.
   Record contract, breaking, or cross-lane changes using the appropriate
   `DECISION_CONTRACT_CHANGE`, `DECISION_BREAKING_CHANGE`, or `DECISION_CROSS_LANE`
   template. Cite a verification command and result for every changed boundary.
3. **Verify and commit.** Run the scoped `test_cmd` inside the turn budget.
   Preserve the command, actual outcome, and exit code. Review both
   `git diff --name-only` and `git diff --cached --name-only` for scope. Check
   `git status --short` for new files. Commit on the lane branch and tie evidence
   to its exact tip (`git rev-parse --verify 'HEAD^{commit}'`). Reverify if the tip changes.
4. **Hand back.** Include task and lane identity, changed files and contracts,
   schema/runtime implications, exact commit, test commands and results, decisions,
   findings, blockers, and next actions. Signal `handoff_ready` and
   `merge_ready=true` only for a verified committed slice. When blocked, set
   `merge_ready=false` and name the blockers. The orchestrator owns lane status
   (`active` while coding, `review` when ready, `merged` after intake, and
   `closed` after cleanup) and whole-task completion.

## Remote Handoff and Optional MCP

On a remote worker, emit one `workbay/handoff-ingest@1` packet at
`OUTPUT/handoff.json` with task scope and the supported `decisions`, `events`,
and `findings` entries. Preserve the
transport receipt and actor provenance (branch, commit, lane). Return the report,
continuation details, and artifacts for host
`workbay handoff ingest --from OUTPUT/handoff.json --json`. The host owns durable
recording. Retain source and artifacts through pending intake or any custody
hold, and claim ingestion only from the host receipt.

In a host-connected worktree use `workbay handoff decision record --json` and
`workbay continuation save --json` for authorized writes. Use the installed
`mcp-workbay-orchestrator lane-report` / `lane-message` console for handback when
MCP is unavailable. For interactive work, use `get_lane_activity`, `lane_communication` for
the brief and inbox, and `review_findings` for open lane findings. Submit
`worker_reports(operation="record", ...)` with the session, lane, task, and
evidence. Use `lane_communication(kind="message", operation="record", direction="worker_to_orchestrator", ...)`
to signal readiness or a blocker. `record_event` is the interactive decision
surface. Keep the orchestrator's shared state under its ownership.

## Bounded-turn and timeout discipline

- Keep `turn_timeout_seconds` at or below `timeout_seconds` and finish within one
  turn. Leave time to capture the scoped verification and handoff.

## Recovery

- On `checkpoint`, preserve `continuation_dispatch_id` and end the turn for
  orchestrator redispatch. On `admission_deferred`, `admission_refused`,
  `vm_measured_saturation`, or `vm_admission_unmeasured`, report the typed outcome
  once and end the turn; the orchestrator decides the retry. Avoid retry loops and
  unbounded sessions.
- On unexpected test failure report the concrete command and result. For corrupt
  history or a cherry-pick that cannot be safely unwound, escalate to
  [rescue-lane](../rescue-lane/body.md) and preserve the lane branch.
