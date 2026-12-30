# Handoff Lifecycle

Start, resume, switch or close tasks.
Do not use for branch review or TDD.

## Core Process

1. With task, revision and decision ID, close slices at step 4.
   Follow the [CLI-first contract](../../../docs/workbay/instructions.md#cli-first-universal-contract).
   Orient with `workbay handoff load-session --json` (`load_session(read_profile="hot_summary", ...)`) or `make context`.
   Discover tasks with `list_handoff_rows`.
   Confirm task, branch, worktree and revision with `workbay task state --json`.
   Check `workbay finding list --json` and `workbay continuation load --json`.
2. Check omissions. Use `read_profile="identity"` for revision and limits,
   `hot_summary` for orientation, `open_items` for blockers, `review_packet` for review.
3. Search the original phrase with `workbay handoff search --query "<id>" --json`
   or `workbay search prior-work --json --text "<query>" --semantic warm-only`.
   For MCP use `find_related_prior_work(text=...)` or
   `retrieve_memory(mode="hits", scope="prior", text=...)`. Keep original terms,
   do not invent synonyms. Check status and `skip_reason`. Report `provider_unavailable` or `sidecar_cold`.
   Degraded results cannot prove absence.
4. Record evidence with `workbay handoff decision record --json` and `workbay finding record --json`
   (MCP: `record_event`, `review_findings`). Include branch, lane, paths, tests and SHA. For `slice_complete_*`, use the
   [slice-complete template](../../../docs/workbay/templates/slice-complete-template.md).
   Give a rationale (<= 4000 chars) with non-empty sections `## Changes`,
   `## Verification`, `## Schema / Contract Changes`, and `## Open Threads`.
   `close_slice` requires `session`, `decision` (or `author_tag`/`work_ref`/`slug`),
   `rationale`, `task_ref`, and `expected_revision`. With `task_ref`, `expected_revision`
   and decision ID in context, call `close_slice` directly. Otherwise use `validate` for decision IDs and
   `get_handoff_state(sections="identity", ...)` for missing revisions.
   Pass `expected_revision` to `set_handoff_state`. Verify receipt IDs and refresh with `render_handoff`.
5. On `compaction_recommended: true`, find the transcript via
   `docs/workbay/contracts/harness-protocol.yaml`.
   Check `env_var`, then `fallback_glob` when unset. Honor
   `unknown_harness: warn_and_skip`. Call `compaction(payload={"operation": "record", ...})`
   with transcript path, task, harness, session; verify `compaction_id`, `db_row_id`.
6. `switch_task` changes focus. Mark `done` after join, test, and
   review gates pass, then archive. Move state across checkouts:
   `export_handoff_state`, `import_handoff_state`.
7. Check `next_actions`. Run `workbay continuation prepare --task-ref <TASK> --json`,
   then `workbay continuation save --json --task-ref <TASK> --prepared-id <prepared_id> --pointers-json '{...}'`.
   MCP: `continuation(payload={"operation":"save", ...})`. Draft optional. Caller fields win.
   Include lane ID. Pass strings, never JSON arrays:
   `done_do_not_redo`, `next_actions`, `verified_anchors`, and `gotchas`.
   Open `high` findings block archiving (`open_high_findings_block_archive`).
   Verify `packet_id` and `source_id`. Remote workers return decisions, constraints,
   continuation, exact-commit evidence. Host ingest uses
   `workbay handoff ingest --from OUTPUT/handoff.json --json`.

## Recovery

### Typed error recovery

| Error class | Recovery |
| --- | --- |
| `mcp_write_rejected` | Verify task, worktree, actor SHA and revision before retry. |
| `compaction_failed` | Keep transcript and continuation. Verify identity before retry. |
| `embedding_failed` | Check `workbay embeddings status`. Report degradation and use source. |
| `install_drift` | Use the doctor receipt and [recovery guide](../../../docs/workbay/rules/lifecycle-recovery.md). |

Use an authorized main maintenance task for planning until the feature
worktree exists. Report recording gaps to the coordinator.
