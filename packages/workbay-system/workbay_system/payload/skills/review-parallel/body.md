# Review Parallel

## Overview

Use the branch-review checklist on isolated slice refs. Harmonize once per branch.

## Trigger

Use for multi-pass branch review or explicit `/wb-review-slice` requests.
Exclude plans and single-pass reviews.
`dispatch_lane_work` with `start_worker=True` is the right tool for multi-hour operator pipelines, not bounded reviews.

## Goal

Produce one branch run and coordinator finding set with `merged_from` provenance.
Source rows are retired to terminal status after merge, retaining audit content.

## Canonical Policy

- [Frozen acceptance qualification](../../docs/workbay/rules/frozen-acceptance-qualification.md) governs original-case measurement and repair.
- Use the [branch review guide](../../../docs/workbay/rules/branch-review-guide.md) and [allocation and gate policy](../../docs/workbay/rules/offload-remote-playbook.md#allocation-and-gate-policy). The coordinator invokes all-slices-closed review. Record any skip decision.
- Heuristics: follow the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md) (one pinned, digest-verified release). Route the diff by what it changes, keep only the rows whose trigger fires, apply the Verification of every card that lists a kept ID, and cite `[FAM-NN]` with the rule's bold name and Source cell. `B` blocks, `S` needs a named exemption, and a `J` rule you lack context for is escalated, not skipped.

## Harness Routing

Choose the formal review route for the active harness and execution mode.
Reserve `ClaudeCodeAdapter` and the `BackendAdapter` registry for external
orchestration. Keep interactive coordination inside the active CLI.

<!-- BEGIN GENERATED: harness-routing-table -->
| Harness detected | Primitive the coordinator uses | Notes |
| --- | --- | --- |
| _routing table rendered from harness-protocol.yaml at plugin emission time_ | | |
<!-- END GENERATED: harness-routing-table -->

For AGY under `remote_only`, have the orchestrator use dispatch_wave or
run_offload_pass to send formal steps 5–7, including harmonization,
to an admitted remote reviewer.
Use `make review-run` to record a completed review. Under `local_ok`, the
coordinator can dispatch formal review with in-process `invoke_subagent`. Opt-in `[read-only]`
AGY `/swarm` is advisory exploration with zero writes in either mode.

### Capability detection & deterministic degradation contract

Probe `list_available_backends`. If unavailable, `declared_not_installed`, or missing `supports_sync_turn`, make one bounded `run_structured_turn` probe. An unreachable orchestrator MCP is a negative signal directly.
Under `local_ok`, any negative signal requires fallback to two sequential read-only reviewers in the coordinator's own process under `<task>-REV-<round>-<letter>` refs. It must not route through `run_structured_turn` or the orchestrator server. The separate handoff MCP can still merge and record.
Record a `routing_downgrade` decision with the failed backend or unreachable server in the rationale. Carry its ID in the combined run's `verdict_decision`.

**Remote-mode reviewer pin (`execution_mode=remote_only`).** Pin exactly one reviewer lane to `codex-remote` or `cursor-remote` via `materialize_offload_manifest(preferred_backend=codex-remote)`. Other remote backends get `backend_not_allowlisted`. On a failed probe, record typed `remote_required` in the `routing_downgrade` decision with **no** silent in-process substitution.

## Core Process

Before fan-out, an independent owner measures the exact assembled candidate against original cases and shares the [minimum packet](../../docs/workbay/rules/frozen-acceptance-qualification.md#minimum-independent-packet) with every reviewer. Follow [qualification order](../../docs/workbay/rules/frozen-acceptance-qualification.md#required-order) before repair or re-review. Distinguish original failures, introduced regressions, new scope, and UNKNOWN. Preserve history and custody. A third review requires new evidence.

0. If `task_ref` and workspace state are already supplied in context, reuse them and skip redundant reads. Otherwise, confirm the coordinator's active task via `get_handoff_state(sections="identity")`. On ambiguity, dry-run `make task-reap`, apply only to closeable rows, then rerun `make context`. For ad-hoc work on main, establish a `MAINT-<slug>-<YYYYMMDD>` task with `set_handoff_state(status="in_progress", target_branch="main", ...)`. With no active task, make zero MCP writes, report the missing task, and continue read-only scope analysis only.
1. Query `search_handoff(queries=["slice_complete"], record_types=["decision"], decision_fields=["decision","slice_number","created_at"], task_ref=<implementing-task-ref>, limit=50)`. Use the feature task ref for a post-merge MAINT round. Sort by `created_at` descending, retain one row per `slice_number` or label, and call `get_latest_slice_review_packet(task_ref=<implementing-task-ref>, slice_decision_id=<decision string>)` with the projected `decision` value. Zero completed slices means **whole-branch fallback** to the full `branch_diff` with `reviewers_count` (default 2).
2. Choose the round token and record it with scope, slice labels, and reviewer mappings via `record_event(event={"event_kind":"decision","decision":"<tag>_review_parallel_open_<coordinator>", ...})`. Use one reviewer per slice by default, or `reviewers_per_slice` (note deprecation when using legacy `reviewers_count` in slice mode). Assign `<coordinator-task-ref>-REV-<round>-S<n>-<letter>`, with 1-based slice index and A/B/… for reviewers. In whole-branch mode use `<coordinator-task-ref>-REV-<round>-<letter>`.
3. Preflight scratch refs with `review_findings(review={"operation":"list","task_ref":<scratch-ref>,"limit":1})` and require `total_matching == 0`. Probe only the first ref for a round token containing both date and commit prefix, otherwise probe every ref. Record the choice. On collision choose, record, and preflight a fresh token. Every reviewer still checks its own ref before its first write. Refresh a connected codemap for large or post-merge diffs (`index_status`, `index_repository`), or record the freshness limitation and use source.
4. Per slice, combine `changed_files` and `rationale_excerpt` or source anchors
   into one query (formerly `anchor_texts` for `semantic_reinjection_packet`).
   In the aligned coordinator task use `retrieve_memory(mode="packet", scope="related", text=<anchor>)`.
   If unavailable, use `workbay search prior-work --json --text "<anchor>" --semantic warm-only`.
   Apply the [semantic response check](../handoff-lifecycle/body.md#core-process).
   Use only usable `data.relevant_lines` or source-verified CLI `data.results`
   as advisory `{{semantic_context}}`. Report degraded or skipped retrieval
   with its typed reason (e.g. `provider_unavailable`) and verify in source
   ([AGT-10] **Degrade loudly** (The Art of UNIX Programming, ch. 1)).
   Omit the slot without usable results or in whole-branch fallback.
5. Send the scoped ref, qualification packet, and default record-only independent-verification prompt or chosen `reviewer_prompt_template` under `config/agent-workflows/prompts/wb-review-slice/`. Write slice verification and counterexample instructions in neutral software-verification phrasing, avoiding red-team or offensive-security terminology, so remote review dispatches are not refused by provider content classifiers. For a slice, include its packet, `git diff <commit_sha>~1..<commit_sha>` limited to `changed_files`, and its `test_commands`. Junior-produced work requires independent red-at-base and green-at-tip proof, a non-empty test-file patch, and a distinct reviewer model family. Whole-branch reviewers get the full diff.
6. Reviewers use `review_findings(review={"operation":"batch_record","task_ref":<scratch-ref>, ...})` on their empty refs only. Skip `merge` only for a confirmed zero-findings verdict. Verify or retry unexpected empty sources. The coordinator merges only non-empty source refs via `review_findings(review={"operation":"merge","source_task_refs":[...],"target_task_ref":<coordinator>,"retire_sources":true})`. This writes `merged_from` and retires sources as `superseded` atomically. Use `retire_sources=false` only on explicit legacy request.
7. **Harmonization pass** in slice mode after slice merges. Use one full-diff reviewer under `<coordinator-task-ref>-REV-<round>-HARM-A` for integration lenses only: cross-slice contract drift, duplication, dependencies, and consistency. Do not rerun the per-item checklist. Merge and retire as above.
8. Share a branch and worktree for identical-commit review where possible. After harvesting each reviewer with an isolated branch, confirm its tip is an ancestor of the harvest target, then `git worktree remove <path>` and `git branch -d <branch>`.
9. Use `review_runs(review={"operation":"record","task_ref":"<task_ref>","review_run_id":"<unique-id>","session":"<session>","review_mode":"branch","subject_kind":"branch","subject_path":"<path>","verdict":"pass"})` for exactly one combined run, with `subject_path` naming the reviewed branch. Always pass explicit `task_ref` and a valid `subject_kind` (never `file`). Do not record per-slice or per-reviewer runs under the coordinator. Record `pass`, `pass_with_findings`, `conditional_pass`, or `fail` against its exact SHA; state **fell back to branch_diff scope** when applicable. Apply the [blocking scope](../../../docs/workbay/rules/review-blocking-scope.md) and record and report all follow-ups.

## Common Rationalizations

One reviewer per completed slice still uses slice packets and harmonization.
A single whole-branch reviewer can use branch-review.

## Red Flags

A non-empty scratch ref before the first write indicates interleaving. End this
round and assign a fresh round. Reviewer writes belong only to their scoped task refs.

## Recovery

- On reviewer crash, record a scoped blocker, exclude the ref, and give its open findings `wontfix` dispositions with a reason.
- Skip `merge` only for confirmed zero-findings verdicts. On an unexpected empty merge source error, retry that reviewer or verify its findings before proceeding with non-empty source refs.
- For legacy open scratch rows, use `reconcile_review_findings(task_ref=<coordinator>, apply=false)` and inspect `checks.reviewer_scratch_drift`. Apply only eligible retirement where a terminal coordinator copy exists. Explicitly merge or close the rest.
- Before exiting mid-round, save round token, reported reviewers, completed merges, open refs, and next actions using the [continuation recipe](../../../docs/workbay/rules/lifecycle-recovery.md#sessionstart-cold-start-orientation-recipe). Resume from that packet to avoid duplicate merges.

## Convergence Criteria

One coordinator verdict and combined run cover the exact SHA, findings retain
source provenance, scratch refs have zero open rows, and reviewer worktrees are reclaimed.

## See Also

If a codebase-graph MCP is connected, use `get_architecture`, `trace_path`, and `detect_changes` for impact. Verify test gaps in source.

- [Branch review](../branch-review/SKILL.md)
