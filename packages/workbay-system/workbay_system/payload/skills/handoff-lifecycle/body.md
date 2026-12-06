# Handoff Lifecycle

Use when starting, resuming, switching, or closing a task session. Do not use
when executing branch review or a slice's TDD loop.

## Core Process

1. Follow the [CLI-first contract](../../../docs/workbay/instructions.md#cli-first-universal-contract).
   Orient with `workbay handoff load-session --json` (`load_session(read_profile="hot_summary", ...)`
   interactively) or `make context`. Before writes, confirm task, branch, worktree,
   and revision with `workbay task state --json`. Read `workbay finding list --json`
   for open work. Resume with `workbay continuation load --json`.
   Discover tasks with `list_handoff_rows`.
2. Select bounded [read profiles](../../../docs/workbay/contracts/workbay-handoff-mcp.md).
   Use `identity` for revision and limits, `hot_summary` for orientation,
   `open_items` for blockers, and `review_packet` for review. Check read-budget
   omissions before relying on completeness.
3. Search keywords with `workbay handoff search --query "<token-or-id>" --json`.
   For paraphrases or zero hits, use the original phrase. Do not invent synonyms.
   Run `workbay search prior-work --json --text "<query>" --semantic warm-only`
   or call `find_related_prior_work(text=...)`. Use `retrieve_memory(mode="hits", scope="prior", text=...)`
   for bounded recall or `retrieve_memory(mode="packet", scope="related", task_ref=...)`
   with one anchor for reinjection. Check `ok`, status, degradation, and `skip_reason`.
   Report `provider_unavailable` or `sidecar_cold` and verify matches in source.
   Empty degraded results give no evidence of absence.
4. Record evidence with `workbay handoff decision record --json` and `workbay finding record --json`
   (`record_event` and `review_findings` in MCP). Use the
   [slice-complete template](../../../docs/workbay/templates/slice-complete-template.md)
   for branch, lane, paths, test outcome, and exact verified SHA. Before
   `close_slice` or `set_handoff_state`, call `get_handoff_state(sections="identity", ...)`
   and pass the current `expected_revision`. Call `validate` for decision IDs.
   Refresh via `render_handoff(kind="dashboard")` as needed. Verify receipt IDs.
5. On `compaction_recommended: true`, find the transcript via
   `docs/workbay/contracts/harness-protocol.yaml`.
   Check `env_var` first and then `fallback_glob` when unset. Honor
   `unknown_harness: warn_and_skip`. Call `compaction(payload={"operation": "record", ...})`
   with the transcript path, task, harness, and session. Verify `compaction_id`
   and `db_row_id`.
6. Use `switch_task` to change focus. Mark `done` only after the owning join,
   test, and review gates pass, then archive. Use `export_handoff_state` and
   `import_handoff_state` to move state across checkouts.
7. Use `next_actions` for pending work. Save the handoff with
   `workbay continuation save --json` or `continuation(payload={"operation":"save", ...})`.
   Include completed work, next actions, verified anchors, gotchas, and any lane ID.
   Verify `packet_id` and `source_id`. Remote workers return decisions, constraints,
   continuation, and exact-commit test evidence. Host ingest uses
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
