# Handoff Lifecycle

Use when starting, resuming, switching, or closing a task session. Not for branch
review or a slice's TDD loop.

## Core Process

1. Follow the [CLI-first contract](../../../docs/workbay/instructions.md#cli-first-universal-contract).
   Orient with `workbay handoff load-session --json` (`load_session(read_profile="hot_summary", ...)`
   interactively) or `make context`. Before writes, confirm task, branch, worktree,
   and revision: `workbay task state --json`. Read `workbay finding list --json` for open work. Resume with `workbay continuation load --json`.
   Discover tasks with `list_handoff_rows`.
2. Select bounded [read profiles](../../../docs/workbay/contracts/workbay-handoff-mcp.md).
   Use `identity` for revision and limits, `hot_summary` for orientation,
   `open_items` for blockers, and `review_packet` for review. Check read-budget
   omissions first.
3. Search keywords with `workbay handoff search --query "<id>" --json`.
   Use the original phrase; invent no synonyms.
   Run `workbay search prior-work --json --text "<query>" --semantic warm-only`
   or `find_related_prior_work(text=...)`. Use `retrieve_memory(mode="hits", scope="prior", text=...)`
   for bounded recall. Check `ok`, status, degradation, `skip_reason`.
   Report `provider_unavailable` or `sidecar_cold`; empty degraded results prove nothing.
4. Record evidence with `workbay handoff decision record --json` and `workbay finding record --json`
   (MCP: `record_event`, `review_findings`). Use the
   [slice-complete template](../../../docs/workbay/templates/slice-complete-template.md)
   for branch, lane, paths, tests, and exact SHA. Before `close_slice` or
   `set_handoff_state`, call `get_handoff_state(sections="identity", ...)` and pass
   `expected_revision`. Call `validate` for decision IDs. Verify receipt IDs; refresh with `render_handoff`.
5. On `compaction_recommended: true`, find the transcript via
   `docs/workbay/contracts/harness-protocol.yaml`.
   Check `env_var`, then `fallback_glob` when unset. Honor
   `unknown_harness: warn_and_skip`. Call `compaction(payload={"operation": "record", ...})`
   with transcript path, task, harness, session; verify `compaction_id`, `db_row_id`.
6. `switch_task` changes focus. Mark `done` after join, test, and
   review gates pass, then archive. Move state across checkouts:
   `export_handoff_state`, `import_handoff_state`.
7. Use `next_actions` for pending work. Save in two steps: prepare, then save with
   `prepared_id`. CLI: `workbay continuation prepare --task-ref <TASK> --json`,
   then `workbay continuation save --task-ref <TASK> --prepared-id <prepared_id> --pointers-json '{...}' --json`.
   MCP: `continuation(payload={"operation":"prepare", "task_ref":"<TASK>"})`, then
   `continuation(payload={"operation":"save", "task_ref":"<TASK>", "prepared_id":"<prepared_id>", ...})`.
   Caller fields win; `workbay continuation save --json` works without a draft.
   Include completed work, next actions, verified anchors, gotchas, and lane ID.
   Verify `packet_id` and `source_id`. Remote workers return decisions, constraints,
   continuation, exact-commit evidence. Host ingest uses
   `workbay handoff ingest --from OUTPUT/handoff.json --json`.

## Recovery

### Typed error recovery

| Error class | Recovery |
| --- | --- |
| `mcp_write_rejected` | Recheck task, worktree, actor SHA and revision. Correct the payload before retrying. |
| `compaction_failed` | Preserve the transcript and continuation. Retry with verified identity and report missing receipts. |
| `embedding_failed` | Check `workbay embeddings status` and disclose degraded coverage. Continue with source or lexical evidence. |
| `install_drift` | Use the doctor receipt and [recovery guide](../../../docs/workbay/rules/lifecycle-recovery.md). |

Before a feature worktree exists, route planning writes through an authorized
main maintenance task or wait for the owning worktree. Report unresolved
recording gaps for coordinator intake.
