# mcp-workbay-handoff

Condensed public changelog — internal references removed, one headline
per change. Auto-generated from the project's release notes.

## [0.3.72] — 2026-12-30

### Added
- Added an owner mark for the database, so that only one host can write the state of a repository after the state has been moved to another host.

### Changed
- Reused the finished count of stored embeddings while nothing changed, and decoded stored vectors in small portions, so searches need less time and memory.
- Kept the answer for a checkout with several active tasks short enough to be shown whole, with the names of the tasks in it.
- Added a worked example and the possible next action to the refusals of review findings that were given wrong fields or a wrong commit, and named the required fields in the descriptions of the writing tools.
- Synchronized `mcp-workbay-orchestrator>=0.3.76` and `workbay-protocol>=0.3.46` floors for WorkBay `v0.2.11`.

## [0.3.71] — 2026-12-25

### Added
- Accepted optional `wall_ms` and `new_findings` values when a review run is recorded, and left them empty when they are not given.

### Changed
- Synchronized `mcp-workbay-orchestrator>=0.3.75` and `workbay-protocol>=0.3.46` floors for WorkBay `v0.2.10`.

### Fixed
- Used the default of 120 seconds, with a warning, when `WORKBAY_HANDOFF_LOCK_RETRY_SECONDS` is set to `inf` or `nan`, so the wait for a locked database always ends.
- Refused to restore a snapshot row that changed after it was read.
- Refused blank requests in the queue for code-index updates, reported an unreadable queue as failed, and always released the lock of the queue.

## [0.3.70] — 2026-12-15

### Changed
- Synchronized `mcp-workbay-orchestrator>=0.3.74` floor for WorkBay `v0.2.9`.

## [0.3.69] — 2026-12-15

### Changed
- Added fail-safe local embeddings degradation (`preferred` policy falls back cleanly when optional embedding dependencies are absent), deterministic continuation preparation, and environment-isolated embedding teardown guards.
- Hardened lane reaping hotpaths (`worktreeRoot` support, terminal-row and parent-integration cleanup, unlimited alias scanning with 4-state ownership classification, and hotpath latency reductions).
- Synchronized `workbay-protocol>=0.3.45` and `mcp-workbay-orchestrator>=0.3.73` dependency floors for WorkBay `v0.2.9`.

## [0.3.68] — 2026-12-11

### Changed
- Synchronized `mcp-workbay-orchestrator>=0.3.72` floor for WorkBay `v0.2.8`.

## [0.3.67] — 2026-12-11

### Changed
- Synchronized `mcp-workbay-orchestrator>=0.3.71` floor for WorkBay `v0.2.8`.

## [0.3.66] — 2026-12-11

### Changed
- Fixed semantic embedding dirty-stall recovery and aligned state-path resolution with `workbay-protocol>=0.3.44`.

## [0.3.65] — 2026-12-10

### Changed
- Raised internal dependency floors (`workbay-protocol>=0.3.43`, optional `mcp-workbay-orchestrator>=0.3.69`) for WorkBay v0.2.7.

## [0.3.64] — 2026-12-10

### Changed
- Added O(1) `worktree_lanes` historical archival (`opt1c`) and continuation / artifact-index lookup improvements to keep snapshot and hold queries fast on large repositories.
- Added Canon rule usage telemetry recording (`canon_telemetry`) and tightened review-findings / lane landing proof write contracts.
- Updated `workbay-protocol` and `mcp-workbay-orchestrator` dependency floors for WorkBay v0.2.6.

## [0.3.63] — 2026-12-07

### Changed
- Unified on-main task classification and integration-ref resolution, removed an unreachable close path, and gated stale close remedies on unlanded lanes.
- Hardened shell command rendering and added threat-model ingress sanitization and review precedent isolation.
- Added compare-and-swap fenced custody disposition transitions.

## [0.3.62] - 2026-12-05

### Fixed
- Resume embedding reconciliation after a `partial_reconcile` timeout using a keyset pagination cursor.
- Keep `decision_influences` and `canon_rules_cited_json` consistent (`DATA-14`).

### Changed
- Raise the `workbay-protocol` floor to `0.3.40` and the optional orchestrator lifecycle floor to `0.3.66`.

## [0.3.61] - 2026-12-04

### Changed
- Synchronize the package version and dependency floors with the WorkBay `v0.2.3` stack.

## [0.3.60] — 2026-12-03

### Changed
- Synchronize stack dependency pins for WorkBay `v0.2.2`.

## [0.3.59] — 2026-12-03

### Changed
- Select path-relevant rules from the verified Canon release for remote lane prompts.

### Fixed
- Honor each worktree's embedding settings in direct APIs and pass the resolved model pins to cold sidecar launches.
- Give embedding coverage reconciliation its own search budget and report partial coverage alongside available results.
- Bound oversized transcript compaction and verify the byte range and content digest before resuming from a saved cursor.

## [0.3.58] — 2026-12-02

### Changed
- Introduce `embeddings/_platform.py` OS-portability layer (observable `boot_id_degraded`, `/usr/sbin/sysctl` lookup on Darwin, XNU-safe process-group teardown, `peer_uid`, and explicit `home_dir` injection for host/repo Unix-socket isolation).
- Wire live SoL-Pi compaction reduction (`economic_gate`, T4 `wb-handle://` elision, hardened `verify_log_summary`) and live `canon_telemetry.py` persistence (`handoff_canon_lint_runs`, reversal candidate detection, empirical Canon brief rule selection).
- Harden `.workbay/state` consumer root guard (`config.py`) against direct and case-variant symlinks across ext4 and APFS, and cull verified dead private helpers.

## [0.3.57] — 2026-12-01

### Changed
- Add background `embed_dirty` drain support, bump pinned `workbay-protocol==0.3.35` and `mcp-workbay-orchestrator==0.3.61` dependencies, and align runtime state/GC compatibility.

## [0.3.56] — 2026-11-30

### Changed
- Coordinated release `v0.1.111` dependency pin alignment (`workbay-protocol>=0.3.34`, `mcp-workbay-orchestrator>=0.3.60`).

## [0.3.55] — 2026-11-30

### Fixed
- Quarantine corrupt continuation heads on save and align archive schema drift checks for `v0.1.110`.

## [0.3.54] — 2026-11-30

### Fixed
- Exclude `resolved_on_branch` from `TERMINAL_REVIEW_FINDING_STATUSES` so `archive_terminal_review_findings` never strands unmerged branch-resolved findings before integration (`SMPLAN-R1-12`, Finding `#18973`).
- Extend `integrate_review_findings` to also promote historically archived `resolved_on_branch` rows in `review_findings_archive` whose anchor commit is reachable from `integration_ref`, blocking premature latch advancement until archive rows are reconciled.

## [0.3.53] — 2026-11-30

### Added
- Add `embed_dirty` and `embed_health` SQLite schema (v53) with authoritative dirty triggers, O(1) pending probes, dirty-first inference, and WAL-safe doctor checks.
- Add versioned compaction anchor storage (`anchor_model_id`, `versioned_anchor_vector`, `anchor_source_hash`) with mixed-version fence triggers and `backfill-compaction-anchors` CLI (` S5d`, schema v54).
- Add `STRICT` handoff.db taxonomy tables, Ed25519 signed operator approval gates, lineage extraction, standalone `--judgments` evaluation support, and default-off snapshot-deterministic query expansion (` S7`, schema v55).

### Fixed
- Harden checkout-locked embedding writers with `flock`-before-publish synchronization and abandoned staging link/unlink recovery.
- Prevent default offline retrieval-eval CI gate reports from dirtying repository working trees.

## [0.3.49] — 2026-11-30

### Added
- Enforce SQLite storage-level lane status state-machine transition guards (`SM-1`/`SM-2`).
- Add durable `codemap_freshness_receipt` and `decision_influences` telemetry tracking with Canon citation and semantic-embedding attribution.

### Fixed
- Harden codemap reindex lease locking, HEAD verification, and stale-receipt suppression.

## [0.3.48] — 2026-11-27

### Added
- Add an OpenAI-compatible local `/v1/embeddings` provider with bounded requests (G15).

### Fixed
- Bound continuation saves and resume lookups, and report the failure phase when the store cannot complete the operation (G17).

## [0.3.47] - 2026-11-27

### Changed
- Hydrate decision token counts from observed remote turn metrics, refresh them on duplicate recording, and preserve token evidence through handoff export and import.
- Add advisory canon checks for recorded decisions and track later reversals.
- Bound compaction of transcripts over 50 MiB and recognize Antigravity CLI as a harness.

## [0.3.46] — 2026-11-26

### Changed
- Raise the optional lifecycle dependency floor to the orchestrator release that recovers sealed queued refusals.

## [0.3.45] — 2026-11-26

### Changed
- Wave 1 tech-debt train (`agyv105train`): Add `errors-report` harvest flags in `cli.py`, post-harvest deduplication guard, and legacy DB table-exists guard in `agent_errors` and `shared_schema`.
- Refresh the protocol and optional lifecycle orchestrator dependency floors for WorkBay v0.1.105.

## [0.3.44] — 2026-11-26

### Changed
- Add `handoff`, `task`, `finding`, `continuation`, and `search` CLI nouns over `_build_cli_registry()` with warm-only semantic search default, host-side `workbay handoff ingest --from OUTPUT/handoff.json`, and golden CLI-vs-MCP equivalence suites.
- Refresh the protocol and optional lifecycle orchestrator dependency floors for WorkBay v0.1.104.

## [0.3.43] — 2026-11-26

### Changed
- Add `embedding_backfill_doctor` diagnostics and Antigravity CLI (`agy`) compaction parity.
- Enforce landing drain undo epoch guard and import replace merged guard (`agyc03`).
- Refresh the protocol and optional lifecycle orchestrator dependency floors for WorkBay v0.1.103.

## [0.3.42] — 2026-11-26

### Fixed
- `find_related_prior_work` no longer loads the whole embedding store into memory for each query.
- A store with more than 32,766 distinct interned hashes no longer fails with "too many SQL variables".
- `backfill_concept_embeddings` now reads its source rows in pages of `commit_every` rows and checks existing embeddings with one query per chunk instead of one query per concept.
- When an MCP client cancels a `find_related_prior_work` call, the scan stops at its next chunk and the server no longer sends a late reply to the cancelled request.
- Enforce landing-ref close, done, archive, and reap guards with the `merged`-stays-terminal lane statechart invariant, holding `reap_done` until landing proof and findings scope are verified.

### Changed
- Only one `find_related_prior_work` query scans at a time in each server process.
- Refresh the protocol and optional lifecycle orchestrator dependency floors for WorkBay v0.1.102.

### Migration
- A caller that switches on `find_related_prior_work` statuses should handle `busy`: the query did not run, so retry it later.

## [0.3.41] — 2026-11-23

### Changed
- Refresh the protocol and optional lifecycle orchestrator dependency floors for WorkBay v0.1.101.

## [0.3.40] — 2026-11-23

### Changed
- Refresh the protocol and optional lifecycle orchestrator dependency floors for WorkBay v0.2.0.

## [0.3.39] — 2026-11-23

### Changed
- The lifecycle extra now requires orchestrator 0.3.45, which includes the stamped terminal recovery fix.

## [0.3.38] — 2026-11-23

### Changed
- Raise the protocol dependency floor and the optional lifecycle orchestrator floor for WorkBay v0.1.99.

## [0.3.37] — 2026-11-22

### Changed
- Add exact task supersession with shared custody and serialize task reopening against native cleanup intent.
- Deduplicate redacted remote-gate refusal telemetry by producer event key.

## [0.3.36] — 2026-11-21

### Changed
- Bind plan-scope decisions to the frozen review and require exact native resolution evidence for any applicable finding.

## [0.3.35] — 2026-11-21

### Changed
- Require workbay-protocol 0.3.19 and raise the lifecycle extra's orchestrator floor to 0.3.41.

### Migration
- Apply the supported handoff database schema migration before using the planned native write provenance changes.

## [0.3.34] — 2026-11-21

### Changed
- Require workbay-protocol 0.3.18 and raise the lifecycle extra's orchestrator floor to 0.3.40.

## [0.3.33] — 2026-11-21

### Changed
- Migrate the handoff database to schema 52 and enroll eligible historical closes for measured backfill.
- Preserve producer-owned lane notes when recording a close.
- Require orchestrator 0.3.39 when installing the lifecycle extra so it uses the matching close-evidence reader.

### Migration
- Start the upgraded handoff server against the existing state to apply schema 52 before running historical close backfill.

## [0.3.31] — 2026-11-20

### Fixed
- Review subjects are resolved before charging, lane releases identify their proven issuer, and lane registrations survive archive and import operations.
- Reimporting an exported review archive no longer duplicates occurrences, and blocking reviews use the cycle ledger.
- Empty validation passes require completed collection evidence; interrupted collection reports unknown, and base results are signed and published by the harness.
- On hosts with GNU timeout, remote routing and driver startup share one bounded deadline and return typed refusals; BusyBox timeout hosts are not covered by this bound.
- SQLite qualification honors the package path and avoids probing protected facts.
- Coordination history before observation coverage remains unknown, and lane close and planning custody use guarded evidence.

### Added
- Continuation lookup by exact packet ID distinguishes a missing packet (`not_found`) from an unreadable store (`continuation_load_failed`).
- Task start writes a digest-stamped lane manifest and supports proven zero-dispatch lanes.

## [0.3.30] — 2026-11-12

### Fixed
- Reclaim-candidate ledger decisions no longer count as task activity, so a reclaim sweep does not refresh an idle task's last-activity time on the dashboard.

### Changed
- Raise the protocol floor to 0.3.15 and the `lifecycle` extra's orchestrator floor to 0.3.37 for the WorkBay v0.1.92 tuple.

## [0.3.29] — 2026-11-11

### Fixed
- Handoff writes cost less: the compaction contract is cached per file identity, and reclaim-candidate bookkeeping stays out of the semantic index.
- The recall evaluation counts only eligible source rows.

### Changed
- Raise the protocol floor to 0.3.14 and the `lifecycle` extra's orchestrator floor to 0.3.35 for the WorkBay v0.1.91 tuple.

## [0.3.28] — 2026-11-11

### Changed
- Read the handoff ledger reader through the shared bootstrap-ledger view.
- Raise the protocol floor to 0.3.13 and the `lifecycle` extra's orchestrator floor to 0.3.34 for the WorkBay v0.1.90 tuple.

## [0.3.27] — 2026-11-09

### Changed
- Align the optional orchestrator dependency floor with the coupled WorkBay v0.1.89 release.

## [0.3.26] — 2026-11-09

### Changed
- Align the optional orchestrator dependency floor with the coupled WorkBay v0.1.89 release.

## [0.3.25] — 2026-11-09

- Bind plan-review outcomes to immutable subject bytes and retain migration 51 compatibility; upgrade the WorkBay components together.

### Added
- Bind planning reviews to a frozen byte subject and complete pending runs through a typed compare-and-swap operation, preserving the subject digest and recorded findings.

### Migration
- Handoff schema 51 adds native lane states and per-lane native automation policy, with minimum compatible reader 51 so older writers fail closed.

### Changed
- Raise the optional lifecycle dependency floor to orchestrator 0.3.30 for the matching planning-review driver.

## [0.3.23] — 2026-11-07

### Changed
- Lane production history: admission absence is discovered before contract validation, imported production reports are kept as claims, and import replay reconciles prepared reports before inserting.

## [0.3.22] — 2026-11-05

### Changed
- Add append-only lane production evidence storage with an admission lookup, a historical lineage read and current-binding resolution through verified identity transitions; appends on a stale root binding are refused.

## [0.3.18] — 2026-11-03

### Changed
- Route handoff-server embedding through the shared embedding sidecar runtime, so several handoff servers share one runtime that exits when idle.

## [0.3.17] — 2026-11-03

### Changed
- Preserve original invocation receipts and charge accounting across recovery; acknowledge evidence writes only after durable success.

## [0.3.16] — 2026-10-27

### Changed
- Resolve configured state locations through the shared lexical path resolver without changing path spelling.

## [0.3.15] — 2026-10-23

### Changed
- Finalize lane identity and schema registration required by bounded review-cycle completion.

## [0.3.14] — 2026-10-22

### Added
- **Review findings record impact and origin (schema 45).** `review_findings` and its archive twin gain nullable `impact` (`blocking` or `follow_up`) and `origin` (`introduced`, `listed_open` or `pre_existing`).
- **Review findings record a failure scenario and impact reason (schema 46).** The optional damage scenario and reason are stored in nullable `failure_scenario` and `impact_reason` columns.
- **Review applicability has a read-only Git proof.** `review_source_scope` checks source provenance for a review without holding a write lock.

### Fixed
- **The embedding sidecar socket is peer-authenticated.** Trust checks are unified on a held file descriptor, which is also used for unlink.
- **Read-budget responses recheck transport bytes after metadata reconciliation.** `load_session` attaches the continuation when the actual envelope fits the budget.
- **The dashboard bounds its WORKFLOW INTEGRITY section.**
- **The FTS filter trigger falls back when SQLite rejects shadow-table writes.**

### Migration
- Schemas 45 and 46 are additive, and the reader floor stays 37: older readers ignore the new columns.

## [0.3.12] — 2026-10-16

### Added
- **Schema 44 gives each worktree-lane cycle storage-owned authority.** Nullable `worktree_lanes.cycle_epoch` advances on every insert and actual status change, including writes from older packages.
- **Fenced native writes return a retryable refusal.** `open_lane`, `update_lane` and `close_lane` map the storage guard's `worktree_lane_reclaim_fenced` error to `ok:false`, `data.error_kind='lane_reclaim_fenced'` and `data.retryable=true`.

### Migration
- Schema 44 is additive; the reader floor remains 37.
- Fence claims must leave status unchanged.
- This component supplies storage authority, not complete H01/H02/H03 closure.

## [0.3.10] — 2026-10-15

### Added
- **Worktree lanes carry a durable reclaim fence (schema 42).** The migration from schema 41 to 42 adds a nullable `worktree_lanes.reclaim_fence` column and two `BEFORE` triggers, `RECLAIM_FENCE_GUARD_TRIGGERS`.
- **The fence guards can be proven.** `shared_schema.unproven_reclaim_fence_guards(conn)` returns the names of the guard triggers that are missing on `worktree_lanes` or whose stored SQL differs from the shipped statement.
- **Review findings support keyset paging.** `list_review_findings` accepts `after_id`.

### Migration
- Opening a schema 41 database migrates it to schema 42.
- `mcp-workbay-orchestrator` 0.3.12 requires `mcp-workbay-handoff>=0.3.10,<0.4.0`, because its worktree reclaim imports the guard proof.

## [0.3.8] — 2026-09-27

### Added
- **A resident embeddings sidecar serves bounded local requests.** `EmbeddingClient` can route work to one provider process over a local Unix socket, while serialized model loading, separate load and inference deadlines, and cached artifact verification keep opt-in embedding work bounded.

### Changed
- **Landing receipts can repair stored lane tips safely.** Handoff lane records retain receipt-backed branch identity and allow historical tip repair only through a full-row compare-and-set; terminal lanes also require an explicit reopen reason before a status change.
- **Archived tasks cannot be recreated by ordinary state writes.** `set_handoff_state` checks the archive table before creating a task row and directs intentional restoration through `switch_task`.
- **Handoff and finding lists support bounded paging.** `list_handoff_rows` and `review_findings` cap responses with byte-aware cursors, and the default tool roster keeps operational tools opt-in while `policy=all` exposes the complete registered tool set.
- **Prior-work CLI filters are optional.** `find-related-prior-work` treats an unset include filter as no filter and labels `--include-status` as a task-status filter, matching the query contract.

### Fixed
- **Finding fixes use the task worktree's commit context.** Update and resolve operations check the task worktree HEAD and return a typed `commit_context_ambiguous` refusal when its identity cannot be established.
- **Embedding health distinguishes recent failures from silence.** The doctor signal reports failures within a freshness window and uses bounded helper checks, so stale failures do not look like current provider health.
- **Agent-error telemetry records the WorkBay release.** `agent_errors` resolves the umbrella release once per process and stamps it onto captured records when available.

## [0.3.7] — 2026-09-23

### Added
- **Numpy-free vector codec for embeddings.** The new `embeddings.vector_codec` module now holds `text_hash`, `classify_coverage_row`, `serialize_vector` and `deserialize_vector`.
- **One canonical embedding-revision digest.** `model_pin.canonical_revision(...)` is a SHA-256 digest over a domain prefix and a sorted, compact JSON payload: schema version, model and tokenizer SHA-256s, source repo and revision, dimension, recipe version, and the sequence-token and character limits.
- **Typed embedding client contract.** The new `embeddings.client_port` module defines frozen `EmbeddingRequest`, `EmbeddingResult` and `EmbeddingClientError` records and an `EmbeddingClient` protocol at protocol version 1, where every result carries a typed status (`ok`, `unavailable`, `deferred`, `refused`, `deadline`, `revision_mismatch`) and a machine-readable reason token.
- **Typed worker supervision receipts.** The new `embeddings.worker_supervisor` module defines frozen registration and control receipts and the `WorkerRegistration` and `WorkerControl` protocols.

### Changed
- **Importing `workbay_handoff_mcp.embeddings` is now lightweight.** The package now eagerly imports only the stdlib model pin.

## [0.3.6] — 2026-09-21

### Changed
- Requires workbay-protocol 0.3.2.

## [0.3.5] — 2026-09-20

### Added
- **Unmerged-branch backlog detector in the dashboard's workflow-integrity section.** A branch that still carries commits and has never merged is now surfaced on the dashboard, so a lane whose worktree is gone but whose branch holds work stops being invisible.
- **Content-carrier gate at the stdio registration boundary**, with an explicit opt-out.

### Fixed
- **The branch-backlog detector asked `git for-each-ref` for a format field git does not support**, so it failed on every run and reported an empty backlog.

### Migration
- No field shapes changed.

## [0.3.4] — 2026-09-19

### Changed
- `bounded_call` tracks abandoned daemon threads and redirects their stdio; the atexit hook detaches stdio before any flush, so a wedged worker can no longer write into a closed stream at interpreter shutdown.
- Related-prior-work ranking selects the stored embedding dimension and threads it through the query, instead of assuming the default dimension.

## [0.3.3] — 2026-09-16

### Changed
- `review_findings` write contracts now reject unknown fields and require `finding_ids` and `all_open` to be mutually exclusive; adds the `integrate` operation and `status`/`severity` grammars.
- Added the `WORKBAY_TEST_TIER` pytest plugin and package conftest for deterministic fast/e2e test tiering.

## [0.3.2] — 2026-09-11

### Changed
- Bounded-call helper and an errors-record CLI added under `workbay_handoff_mcp`, so a hung dependency degrades typed instead of hanging a handoff write.
- Hold-scan no longer exceeds the global 30-second tool timeout.
- The lazy-export memo no longer shadows the handoff submodule, which had made `mock.patch` a silent no-op against it.

## [0.3.1] — 2026-09-11

### Fixed
- Shipped payload changes since 0.3.0 cover package initialization, bounded-call handling, embedding storage, the lanes API, and related-prior attachment.

## [0.3.0] — 2026-09-10

### Added
- The handoff surface now exposes direct `errors-record` CLI usage, lane `speed`/`tier` routing fields, and typed embedding outcomes (`deferred` and `failed`) so operators can distinguish unavailable retrieval from an empty result.

### Migration
- Schema 40 adds nullable lane routing columns for `speed` and `tier`; older readers may continue to ignore those fields.

## [0.2.27] — 2026-09-03

### Changed
- Re-pinned `workbay-protocol` to 0.2.7 so the handoff server ships against the shared `ok=false` response-envelope contract.

## [0.2.26] — 2026-09-02

### Changed
- Close-check now judges the latest HEAD row per command and names the failed latest-per-command receipt, so a stale earlier pass can no longer mask a current failure.
- Merged-close records `landing_commit_sha` and `branch_tip_sha`, and the branch tip is bound onto the lane row before teardown, so a reaped worktree still leaves provable landing evidence.
- Branch-reclaim records are readable and remain reachable after worktree removal.
- `related_prior` attach reworked: bounded 5s timeout and advisory attach after blocker and runtime agent-error writes, so prior-art lookup can no longer stall or fail a write.
- Bounded worker dormancy replaces unbounded waiting.

### Added
- Schema 37 adds nullable `worker_reports.delivery_id` with a unique receiver claim.

### Migration
- Already-stamped databases add the nullable column and unique index on the next open.
- The minimum compatible reader is deliberately raised to schema 37.

### Fixed
- Skill-roster source audits now validate the decoded YAML document and its `mcp_tools` field before consuming either, so malformed non-authoritative skill metadata emits `roster_audit_failed` without aborting server startup.
- The terminal-roster fallback now refuses an exhausted startup budget and uses SQLite progress interruption to bound ordinary query execution as well as lock contention.

## [0.2.21] — 2026-08-22

### Added
- Schema 34: non-unique ``idx_review_findings_finding_id`` (leading ``finding_id``) so finding_id-only ``UPDATE``s SEARCH a dedicated index instead of skip-scanning the unique ``(task_ref, finding_id)`` composite.
- **Doctor `mcp_protocol` facet.** `doctor` reports `{ok, sdk_version, latest_protocol_version, fastmcp_version, declared_fastmcp, note?}`.

### Migration
- Schema version 34.

### Fixed
- **Declared FastMCP pin is readable in a wheel.** The facet prefers `importlib.metadata.requires("mcp-workbay-handoff")` and only walks `pyproject.toml` when the dist is not installed.
- **`shared_primitives` no longer reimplements pin resolution (round-3 claude-04).** `_resolve_declared_fastmcp_requirement` duplicated the metadata-then-walk ordering that `_declared_fastmcp.resolve_declared_fastmcp_requirement` already owns (REF-09 — one fact, one owner).
- **An unresolvable pin comparison now flips the facet `ok` (round-3 claude-05).** `_version_satisfies` imported `packaging` inside a bare `except Exception -> None`, and `check_mcp_protocol` fed that `None` into an `unresolved` note without ever setting `ok=False` — a genuinely broken comparison read as `ok=True`, the same shape as a clean pass.
- **Doctor facet tests no longer only exercise self-injected values (round-3 claude-06).** Every prior test in `test_doctor_mcp_protocol_facet.py` monkeypatched `importlib.metadata.requires` to return the exact pyproject string it then asserted against, and the checkout-walk fallback was only ever exercised by patching it to `None`.
- **`check_mcp_protocol` no longer has dead degrade arms (round-3 claude-07).** Two `try/except` arms could never fire (`import importlib.metadata` under `requires-python>=3.12`; `getattr(obj, name, default)`, which cannot raise) and are removed.
- **`backfill_concept_embeddings` applied `.workbay/embedding.env` from the wrong worktree (CL0816-SEMRET-R3REV-claude-01).** `RuntimeConfig.from_args` collapses `workspace_root` to the primary git worktree; the CLI now applies the embedding env from `git_workspace_root` (the calling checkout) instead, matching the hooks and the bootstrap doctor.
- **The backfill CLI collapsed every non-`None` artifact probe reason to `artifact_unreadable` (CL0816-SEMRET-R3REV-claude-03).** `_resolve_backfill_provider` now preserves the typed probe reason (`artifact_missing:` / `artifact_sha_mismatch:` / `artifact_unreadable:`) so a missing file and a hash mismatch no longer read identically, and agree with the doctor's action note for the same probe.
- **`backfill_concept_embeddings --dry-run` reported a hash-only "success" even with no provider configured (CL0816-SEMRET-R3REV-claude-07a).** A no-op preview impersonated the same shape as a real preview instead of matching the write path's fail-closed behavior.

### Tests
- **`test_embedding_env.py`'s hermetic-env fixture could leak a direct `os.environ` write past teardown (CL0816-SEMRET-R3REV-claude-06).** `monkeypatch.delenv(key, raising=False)` on an absent key registers no undo action, so `apply_embedding_env`'s direct `os.environ` write survived teardown into the next test / the operator shell.

## [0.2.19] — 2026-08-20

### Added
- `review_findings_archive` cold table (schema v35) mirroring `review_findings` plus `archived_at`.
- Schema 35 is additive.

### Migration
- Already-stamped handoff DBs (operator host is at 33) re-enter bootstrap because `HANDOFF_SCHEMA_VERSION` is now 35 and `review_findings_archive` is in `_HANDOFF_REQUIRED_TABLES`.
- Archival DELETEs rely on `findings_fts_delete` for FTS consistency, then run FTS5 `optimize`.
- MCP `list_review_findings` / `get_review_findings_summary` / `search_handoff` / snapshot export/import remain hot-table-only.

### Fixed
- `archive_terminal_review_findings` no longer assigns `isolation_level` on a connection that already holds a transaction (Python 3.12 would commit it).
- Archive INSERT is abort-on-conflict (not `OR IGNORE`) and DELETE runs only after `changes()` equals the qualify list, so a PRIMARY KEY collision cannot drop a hot row that was not copied.
- `TERMINAL_REVIEW_FINDING_STATUSES` is derived from `FindingStatus` minus OPEN and FIXED in `shared_primitives`, then imported by the reaper.
- Qualification is "task is not live" (`handoff_state.status` outside `LIVE_ACTIVE_STATUSES`), not "a done/archive marker still exists".
- Hot and archive tables share one column list.
- `reap_tasks` / `archive_task_state` still return `ok=True` when the MOVE fails, but attach `data.side_effect_failures` (`effect=archive_terminal_review_findings`, `error_class=system`) plus a warning so the miss is MCP-visible.
- Schema v34 stays unused.

## [0.2.18] — 2026-08-17

### Added
- `find_related_prior_work` accepts `include_scopes`, so prior-work recall can be narrowed to chosen record scopes.

### Fixed
- `search_handoff` ranking is pinned to FTS5 `MATCH` and guarded at execute time, so a non-FTS5 fallback can no longer silently reorder results.
- Oversized compaction residuals are skipped in cosine ranking instead of being reported as `model_mismatch`, and a missing source fails closed on the residual rank bound.
- `include_scopes` reads archived snapshot state, so `include_plan_paths` survives a restore; a `str` or `bytes` scope is treated as one token rather than split per character.
- Embedding backfill CLI: `--kinds` and `--limit` route through the lock-free backfill path, and `--dry-run` shares the write path so a dry run reflects what a real run would do.

## [0.2.17] — 2026-08-10

### Fixed
- **The SQLite write-freeze remediation.** This is the bulk of the release.
- **Whole-call write-lock retry, with honest attribution.** The retry layer no longer reports a waiter as the holder; `write_retry` splits the two and names the real one.
- **Shared heartbeat replaces the per-open thread.** Writer-registry liveness used one thread per open connection plus a 20 Hz poll; it is now a single process-wide pulse.
- **Barrier reachability is established and the opt-in surface is gated.** A new gate pins which modules classify as write-lock-marker modules and what direct-blocking calls they contain, so a module that newly imports the shared connection factory cannot silently sweep pre-existing `subprocess.run` sites into the barrier's blind spot.
- **Operator surfaces are written atomically.** `DASHBOARD.txt`, the render fragments and `CURRENT_TASK.json` go through `mkstemp` + `os.replace`, so a reader never sees a half-written file.
- **Embed-on-write failures reach the caller.** A failed embedding side effect is surfaced on the write envelope with its error class instead of being swallowed; the raise arms are pinned.
- **The test suite no longer writes fixture rows into the operator database.** Hermetic handoff-DB isolation lands per test, which removes a class of cross-run contamination that made suite state depend on run order.
- **Scratch-finding retirement.** The retirement veto is widened to the module's terminal predicate, and `SUPERSEDED` coordinator copies carry a row-local `resolution_notes` discriminator so a merged copy is distinguishable from its source.

### Migration
- No field-shape changes.

## [0.2.16] — 2026-08-02

### Fixed
- **Repo-marker ascent now classifies `.git` the way git does.** The walk accepted any `.git` entry that existed, so litter between a checkout and a deeper probe silently anchored the wrong root.
- **A declared `workspace_root` is authoritative** and is no longer overridden by an enclosing `.git` further up the tree.
- **`set_handoff_state` flushes durably** (finding 10093).

### Migration
- No field-shape changes.

## [0.2.15] — 2026-07-28

### Added
- **Codemap reindex lease and singleton runner.** New `codemap_reindex_lease` table plus lease primitives, and a single coalescing reindex runner: concurrent reindex requests join the in-flight run instead of each spawning their own indexer.
- **Retrieval-eval harness (`make retrieval-eval`).** BM25 and RRF-hybrid arms scored at record level against 23 mined ground-truth cases spanning 8 `task_ref`s, with an operator-runnable eval path.

### Changed
- `verification_evidence` now advertises its length cap in the tool schema **and** enforces it before the call reaches the server, so an over-length value is rejected where the caller can see it.
- RRF fusion operates on the deeper per-arm candidate pools rather than each arm's already-truncated `top_k`.
- The lexical arm issues a tokenised FTS5 query instead of matching the whole query as one phrase, so the BM25 baseline is a fair comparison rather than a strawman.
- `row_factory` is set during bootstrap for bare connections.

### Fixed
- The package's own type gate was dead, not passing: `[tool.mypy] python_version` said `3.11` while `requires-python` says `>=3.12`, so every run aborted on a dependency stub using a PEP 695 `type` statement before checking a single line of our source.

## [0.2.14] — 2026-07-22

### Changed
- Default CURRENT_TASK and dashboard `turn_metrics` projections exclude `phase='lane_prep'` footprint-telemetry rows so agent-turn evidence is not crowded out of LIMIT windows.

## [0.2.10] — 2026-07-17

### Changed
- Release-cycle maintenance: dependency-floor + monorepo pin sync.

## [0.2.9] — 2026-07-16

### Changed
- Version bump alongside the 0144 `grok-remote` release train (formatter sweep and shared test fixtures only; no behavior change in this package).

## [0.2.8] — 2026-07-14

### Changed
- Write attribution: a live coordinator writing under a different harness now takes precedence over a stale last-writer identity on the same handoff row (fixing the case where the row's prior lane-worker identity silently won).

## [0.2.7] — 2026-07-13

### Changed
- Semantic reinjection reliability (0115): stop the silent embeddings-unavailable no-op — guard `semantic_reinjection_packet` imports and emit typed degrade/remedy hints instead of a hard tool error; dedupe now suppresses rather than duplicates.
- Cross-session continuation packets (0128).
- `agent_errors` pre-rebrand DB retrofit through the warm-start migrator; `backend_transient` error classification so a coordinator re-dispatches mechanically.
- Scope `resolve` pending-uncommitted to finding file paths; brand-token reword fixes.

## [0.2.6] — 2026-07-12

### Changed
- `agent_errors` pre-rebrand DB retrofit: register the `workbay_release` column in the warm-start net (schema v27→v28) so an already-stamped DB retrofits it and error telemetry stops going dark.
- Classify backend-internal faults (max-tokens truncation, rate-limit, 5xx, overloaded) as `backend_transient` on the error outcome so a coordinator can re-dispatch mechanically.
- Brand: inline-exempt the legacy release column-name references in `shared_schema`.
- Embeddings actionability: guard the `semantic_reinjection_packet` import and emit remedy hints; resolve `pending_uncommitted` scope to finding file paths.
- Fix stale `EXPECTED_HANDOFF_TOOL_COUNT` (25→26); `finalize-plan` now emits `untickable_acceptance_boxes` as a first-class receipt field.

## [0.2.5] — 2026-07-11

### Changed
- Version bump for the coordinated release; no tool contract or field-shape changes.

## [0.2.4] — 2026-07-10

### Changed
- Closure preflight: structured rejection envelopes, requirements-on-read, auto-evidence from verified tests, and a rejection-rate freshness metric.
- Finding-backlog GC: classify/triage/reanchor apply path plus a severity-aware archive gate and debt digest.
- Harness identity-marker write attribution (0107) as a fallback when no explicit actor is supplied.
- Hygiene-residue reaping, terminal-guard telemetry drain, and mypy fixes for sqlite3.Row/dict typing.

## [0.2.3] — 2026-07-08

### Changed
- Boot-time embedding availability probe + embeddings provisioning for semantic reinjection: typed availability signal so lane prompts degrade cleanly when the ONNX provider is absent instead of silently regressing.
- Register the `worktree_lanes.test_cmd` column (structured self-verify command for offload lanes) and bump `HANDOFF_SCHEMA_VERSION` 24 → 25 so the add-column migration re-runs on stamped-current DBs; `test_cmd` is also registered in `_HANDOFF_REQUIRED_COLUMNS` as the warm-start net (regression coverage in `test_schema_migrations.py`).

## [0.2.2] — 2026-07-07

### Changed
- Lane-message durability: fail-fast on empty inbox, `lane_messages` reclaimer, and atomic `dispatch_id` idempotency for offload sync.
- Register `lane_messages.dispatch_id`/`payload_json` columns and bump `HANDOFF_SCHEMA_VERSION` 23 → 24 so the migrator stays reachable on stamped-current DBs (with regression + drift-guard coverage).
- Full dashboard render now surfaces stale-task open findings.

## [0.2.1] — 2026-07-04

### Changed
- Bump the protocol dependency floor to `workbay-protocol>=0.2.1` and ship the accumulated handoff close-check, plan-checklist, and projection hardening.

### Added
- `semantic_reinjection_packet` MCP tool wrapping `build_semantic_reinjection_packet` — inputs `task_ref`, `anchor_texts` (slice changed files / rationale), optional budget override; returns bounded `relevant:` lines with `status` / `skip_reason` and clean `provider_unavailable` degradation so review-parallel never blocks on embeddings.
- Close-check verification commands: optional `close_check_required_commands` on `RuntimeConfig` (env: `WORKBAY_HANDOFF_CLOSE_CHECK_REQUIRED_COMMANDS` as JSON array or newline-separated list).

### Fixed
- Close-check verification commands now enforce timeouts.

### Changed
- Harness launch via `mcp_launch.py` shim (workspace `.venv` or bootstrap-provisioned `uv tool` binary); PyPI `uvx …@` retired.

## [0.2.0] — 2026-06-26

### Changed
- Idempotent decisions (dedup migration + unique index), CAS-guarded `review_findings` status transitions, atomic `close_slice` via a `BEGIN IMMEDIATE` compound txn, provenance attribution + worktree-repoint diagnostic, auto-reap of stale MAINT-on-main rows, case-insensitive `task_ref` lookup fallback, and a hermetic embedding-provider env (Plans 0062/0063/0066).

## [0.1.0] — 2026-06-22

### Changed
- First release under the WorkBay name; the version line was reset to `0.1.0` for the new PyPI project (greenfield, single-maintainer).

## [0.13.3] — 2026-06-19

### Fixed
- Same-version handoff DB schema skew self-heal: a DB stamped at the current `HANDOFF_SCHEMA_VERSION` (17, unchanged) but missing load-bearing migration columns (e.g.

## [0.13.2] — 2026-06-18

### Changed
- Optional `embeddings` extra for semantic reinjection (`numpy`, `onnxruntime`, `tokenizers`); test/dev groups now include `numpy` for embedding eval coverage.
- Bumped canonical MCP uvx pin to `0.13.2`.

## [0.13.1] — 2026-06-13

### Changed
- Maintenance: ruff/isort import-ordering sweep across `api`, `compaction`, `compaction_contract`, `shared_primitives`, and `shared_schema` (no behavior change).

## [0.13.0] — 2026-06-11

### Added
- Schema v14 (`HANDOFF_SCHEMA_VERSION` 13→14): `session_reinjections` table for durable reinject firing telemetry.
- Migration doctor deadline budget + uv-build timeout so a slow build fails fast instead of hanging bootstrap.

### Changed
- Atomic bootstrap transaction: a lock failure now leaves the DB unstamped so the next boot self-heals rather than half-applying schema state.
- `review_findings` merge preserves each finding's existing status instead of reopening fixed/deferred rows on re-record.
- `_detect_git_write_context()` short-circuits `git rev-parse` when both branch and commit hints are already resolved from `WORKBAY_HANDOFF_DEFAULT_*` or paired `GITHUB_*` / `CI_*` fallbacks.

## [0.12.9] — 2026-06-10

### Changed
- Build: migrate sdist build backend setuptools→hatchling with at-build privacy scrub (sdist-privacy sweep).
- Fix: v13 column-add migrations are now idempotent under concurrent/skewed ALTER.

## [0.12.8] — 2026-06-08

### Changed
- Privacy: internal project ids scrubbed from shipped source.

## [0.12.6] — 2026-06-07

### Changed
- Re-cut of the unpublished 0.12.5 with the runtime `__version__` string synced to the package version; `workbay-protocol` floor moved to 0.2.4.

## [0.12.5] — 2026-06-07

### Changed
- Compaction harness literals (`CompactionHarness`/`CompactionHarnessInput`/ CLI choices) gain `grok` for parity with the canonical harness list.
- `agent_errors`: bind-narrowed optional text normalization and hoisted harness normalization for dedup insert-or-bump (mypy parity, no behavior change).

## [0.12.4] — 2026-06-06

### Added
- Agent error telemetry: `agent_errors` ledger (schema v12), `record_event` error kind with redaction, MCP server self-capture of rejected writes, `capture-agent-errors` PostToolUse hook + `errors-record`/`errors-replay-spool` CLI, and `errors-report`/`errors-export` harvest clustering by (error_class, package_name) with version ranges.
- Compaction surfaces the latest compaction id for session-start reinjection.
- Grok harness parity via canonical plugin emission.

## [0.12.3] — 2026-06-04

### Changed
- Re-cut of the unreleased 0.12.2 with the runtime `__version__` string synced to the package version.

## [0.12.2] — 2026-06-04

### Changed
- Dependency-pin-only release: `workbay-protocol>=0.2.0,<0.3.0` so installs alongside `workbay-bootstrap 0.8.0` resolve.

## [0.12.0] — 2026-05-30

### Changed
- **MCP server identity cutover to `workbay-handoff-mcp` (Slice B).** The canonical registered server name is `workbay-handoff-mcp`; bootstrap collapses any duplicate registration so only one canonical entry survives (fixes the duplicate-`.mcp.json` "servers not loading" symptom).
- **Harness-contract path resolves through `workbay_protocol`.** `compaction_contract` now imports `HARNESS_CONTRACT_RELPATH` from `workbay-protocol` (>=0.1.6), so the contract is read from `docs/workbay/contracts/harness-protocol.yaml` after the path rename.

### Removed (Migration)
- **Tier-4 env-var alias shim retired.** `resolve_env_alias` is now keyword-only and reads the canonical `WORKBAY_*` names only.

### Added
- **Compaction receipt fields on operator-visible outputs.** Successful `compact-session` Stop-hook runs and `make compact-now` / `workbay_handoff_mcp.compaction_cli` output now preserve `compaction_id=<id>` as the stable first line, followed by `tokens_saved_estimate=<n>`, `input_chars=<n>`, `summary_chars=<n>`, and `prose_residual_chars=<n>` on separate lines.

## [0.11.5] — 2026-05-20

### Fixed
- **ACTIVE TASK PLANS rows now keep `task_plan_path` repo-relative.** `DASHBOARD.txt` once again renders the declared `task_plan_path` verbatim under `plan:` and moves the branch/readability cue into the read hint, so root-workspace task-plan discovery matches the published contract and the consumer acceptance test.

### Added
- **Adaptive read profiles + response budgeting.** `get_handoff_state` and `load_session` now accept three layered read controls:
- **Layer 1 — `read_profile`** selects a stable bundled shape under one of `identity` (active task + limits only), `hot_summary` (summary detail, `top_n_*=3/5/5/3/3`), `review_packet` (summary detail, `top_n_*=20/20/20/5/5`, additive add-ons capped at 20), `open_items` (full detail with `blockers_open`/`actions_pending`/`findings_open` required and never omitted by `auto_summary`), or `full_debug` (the legacy full shape; the only profile the budget planner may fully reshape).
- **Layer 2 — `response_budget_bytes` / `budget_policy`** drives the server-side budget planner.
- The compaction-style envelope advisory now names `read_profile=` and `response_budget_bytes=` as the bounded-read levers.
- **Migration:** routine consumers (orchestrator helpers, skills, hooks) should prefer `read_profile=` over hand-rolled `sections=`/`top_n_*`.
- **Compaction-vs-host explainer + cold-start hook test alignment.** New `docs/explainers/compaction-vs-default-harness-compaction.md` covers where each mechanism runs (in-conversation vs.
- **Typed compaction record receipt.** The `compact_session` implementation (now exposed only as the typed callable `workbay_handoff_mcp.compaction.compact_session`; the `api.py` bare-string wrapper was deleted after the caller audit confirmed no external caller depended on it) returns a Pydantic `CompactionRecordReceipt` with `{compaction_id, summary: StructuredSummary, input_chars, summary_chars, prose_residual_chars, tokens_saved_estimate, db_row_id}`.
- **Unified compaction runtime-disable surface.** A single resolver, `resolve_compaction_disabled(env, conn, task_ref)`, now silences both internal compaction surfaces with the same precedence chain: `AGENT_HANDOFF_COMPACTION_DISABLED` env (legacy `internal_COMPACTION_DISABLED` alias) → task-scoped row in `compaction_settings` → workspace-default row → enabled.

### Changed
- **Compaction advisory default thresholds lowered to 70,000 tokens / 280,000 chars** in `packages/workbay-system/docs/workbay/contracts/harness-protocol.yaml` (was 120,000 / 500,000).

### Added
- **Per-deployment compaction threshold overrides.** Operators can now tune the compaction advisory's token and char gates without editing `harness-protocol.yaml`.
- Env vars: `AGENT_HANDOFF_COMPACTION_THRESHOLD_TOKENS`, `AGENT_HANDOFF_COMPACTION_THRESHOLD_CHARS`.
- Overlay JSON: `.agentic-overlay.json -> compaction.thresholds.{tokens,chars}` (sibling of the existing `surfaces` key).
- Advisory envelope gains additive `thresholds_source: {tokens, chars}` field reporting which layer (`"env"` / `"overlay"` / `"contract"`) supplied each effective threshold.
- Invalid overrides (non-int, negative) append a `compaction_threshold_override_invalid: <source>=<key>=<value>` warning to the advisory `warnings` list and fall through to the next layer; no exception.
- **Canonical compaction advisory at `get_handoff_state(sections="identity")`.** A new `compute_compaction_advisory()` evaluator reads `docs/workbay/contracts/harness-protocol.yaml`, the configured transcript path (env var first, fallback glob second), and the running `turn_metrics` token total, and returns a stable 7-key envelope: `{recommended, thresholds, observed, harness, transcript, latest_compaction_id, warnings}`.

## [0.11.4] — 2026-05-13

### Changed
- **`handoff_close_check` materializes `CURRENT_TASK.json` on demand.** The close check is now the single materialization point for the workspace summary file: it calls `_write_workspace_summary_current_task_json(unconditional=True)` before reading the on-disk copy for its `current_task_sync` comparison.

## [0.11.3] — 2026-05-11

### Added
- **`docs/guides/production-readiness.md`**: new operator guide covering response-size controls (`HandoffReadLimits`, oversize warning), archive/GC behavior, artifact purge, subprocess timeouts, and failure modes for ambiguous workspace and task context.

### Changed
- **`HandoffReadLimits` read-limit policy**: `get_handoff_state` and `load_session` now route all `top_n_*` parameters through a typed `HandoffReadLimits` dataclass.
- **Named migration helpers**: `_apply_handoff_migrations` now delegates to four explicitly named, idempotent functions (`_migrate_add_audit_tables`, `_migrate_add_column_extensions`, `_migrate_handoff_state_schema`, `_migrate_add_turn_metrics`).
- **Named doctor-check helpers**: `run_doctor` delegates to `_check_state_dir_writable`, `_check_fts_index_health`, `_check_fts5_available`, `_check_cli_startup`, and `_check_stdio_startup`.
- **Typed request objects**: `_parse_import_snapshot` (returns `SnapshotImportData`) and `_parse_provenance_repair_request` (returns `ProvenanceRepairRequest`) extract validation from their callers.
- **Tool-registry group builders**: `_build_tool_registry` delegates to `_task_state_tool_entries`, `_review_tool_entries`, `_lifecycle_tool_entries`, and `_artifact_tool_entries`.

### Fixed
- **`write_contracts` grammar alignment**: `record_event.decision` regex relaxed from `^[A-Za-z][A-Za-z0-9_]*$` to `^[A-Za-z][A-Za-z0-9_-]*$` and `close_slice.work_ref` relaxed from `^[a-z0-9][a-z0-9_]*$` to `^[A-Za-z0-9][A-Za-z0-9_-]*$`.

## [0.11.2] — 2026-05-11

### Fixed
- **File-descriptor leak in `_get_db_connection`**: the prior factory returned a bare `sqlite3.Connection` that callers wrapped with `with ...

## [0.11.1] — 2026-05-10

### Fixed
- **BR-01/02/03 fixes** on the multi-active CURRENT_TASK projection landed in 0.11.0:
- **BR-01** — multi-active dashboard rendering no longer collapses distinct active tasks into one row when their `task_ref`s collide only by case.
- **BR-02** — `import_handoff_state` now rejects malformed v2 `single` and `workspace_ambiguous` payloads with a typed validation error instead of partially mutating the workspace.
- **BR-03** — `import_handoff_state` preserves `target_branch`, `target_worktree_path`, and `plan_path` on imported rows rather than silently zeroing them when the import payload omits the keys.
- **Compaction env-var consolidation**: the `compact-session` hook now resolves every compaction-tuning value through `CompactionSettings.from_env()` so the canonical `AGENT_HANDOFF_COMPACTION_*` prefix and its deprecated `internal_*` alias share one parse/validate/warn path.

### Added
- **`doctor` reports package `version`**: `run_doctor` now includes a `"version"` key at the **top level** of its returned dict, equal to `workbay_handoff_mcp.__version__`.
- **Package `__version__` and CLI `--version` flag**: `workbay_handoff_mcp.__version__` is now exposed at module load (sourced from `importlib.metadata.version("mcp-workbay-handoff")` with a source-checkout fallback that mirrors `pyproject.toml:[project].version`).

## [0.11.0] — 2026-05-08

### Changed
- **Tool-surface flattening: 30 → 21**: the workbay-handoff-mcp surface contracts via the discriminated-operation pattern established by ADR-005.
- `mcp-workbay-handoff validate-decision-id ...` / `mcp-workbay-handoff validate-write ...` → `mcp-workbay-handoff validate --kind decision_id|write ...`
- `mcp-workbay-handoff compact-session ...` / `mcp-workbay-handoff get-compaction ...` / `mcp-workbay-handoff get-latest-compaction ...` → `mcp-workbay-handoff compaction --operation record|get|get_latest ...`
- `mcp-workbay-handoff record-file-touch ...` / `mcp-workbay-handoff get-touched-files ...` → `mcp-workbay-handoff touched-files --operation record|list ...`
- `mcp-workbay-handoff working-tree-integrity-check ...` / `mcp-workbay-handoff post-merge-integrity-check ...` / `mcp-workbay-handoff handoff-close-check ...` → `mcp-workbay-handoff integrity-check --kind working_tree|post_merge|close ...`
- `mcp-workbay-handoff archive-task-state ...` / `mcp-workbay-handoff tasks-gc ...` / `mcp-workbay-handoff get-archived-task ...` → `mcp-workbay-handoff archive --operation archive|gc|get ...`
- `mcp-workbay-handoff task-status ...` → `mcp-workbay-handoff set --status-only --task-ref X --status Y [--expected-revision N] ...`

### Migration
- **In-process Python callers**: no action required.
- **MCP wire callers** (stdio/HTTP/CLI): switch to the consolidated tools per the table above.

## [0.10.0] — 2026-05-08

### Added
- **Side-effect-free preflight validators**: `validate_review_ready` and `validate_finding_resolution` let callers preflight gate-readiness and finding-resolution requests without bouncing off the mutating path.
- **Dashboard fragment renderer**: the production dashboard render path now splits rendered markdown into per-section fragment files under `.task-state/DASHBOARD.d/` with a manifest (`dashboard_fragments.manifest.json`) so prompt-cache invalidation is scoped to the section that actually changed.
- **Write-contract registry**: the registry that describes per-tool required fields and field grammars is now exported through `limits.write.tools`, and `validate_write` is registered as a side-effect-free MCP tool (peer of `validate_decision_id`) so callers can preflight an arbitrary write payload against the registry.
- **Distribution-name alias package** `workbay_handoff_mcp` re-exports the full `workbay_handoff_mcp` public surface (via `__all__` plus `__getattr__` submodule forwarding).

### Changed
- `EXPECTED_HANDOFF_TOOL_COUNT` bumped from 29 to 30 to cover the new `validate_write` tool.

## [0.9.1] — 2026-05-08

### Changed
- **Write-context attribution rollout completed**.

### Migration
- No migration needed.

## [0.9.0] — 2026-05-07

### Added
- **Commit-backed review-finding reconciliation**.
- **Working-tree integrity helpers.** New module `workbay_handoff_mcp.working_tree` exposes `working_tree_integrity_check` (wired into `handoff_close_check`) and `post_merge_integrity_check`.
- **Compaction CLI** (`workbay_handoff_mcp.compaction_cli`) — bounded read surface for compacting session state from the command line; `make compact-now` driver target wraps it.
- **Cascade archive + tasks-gc janitor**: archiving a handoff parent now cascades to its maintenance child rows.

### Changed
- `handoff_close_check` now consults `working_tree_integrity_check` so the pre-merge gate refuses to pass when the tree has drifted from HEAD on paths outside the effective allowlist.

### Migration
- Consumers reading the working-tree integrity envelope should expect the new `allowlist` and `allowlist_source` fields and a non-empty default allowlist of `{CURRENT_TASK.json, DASHBOARD.txt}`.
- Reconciliation callers that relied on silent provenance rewrites must now use `repair_provenance` with explicit `expected_branch` / `expected_commit_sha` guards.

## [0.8.0] — 2026-05-04

### Added
- **MCP-resolved task plan paths**.
- `workbay_handoff_mcp.PlanLocation`, `PlanPathNotRegistered`, `resolve_plan_location`, `list_active_task_locations`, `plan_show_command` — programmatic plan-path resolution.
- `workbay_handoff_mcp.plan_cli` — CLI driver with `{show, edit, list, register}` subcommands invoked by the `make plan-show / plan-edit / plans-list / plan-register` recipes.
- `workbay_handoff_mcp.scripts.backfill_plan_paths` — one-shot enumerator + writer that populates `task_plan_path` on existing in-progress tasks via frontmatter discovery.
- `set_handoff_state` now accepts and persists `task_plan_path`.

### Added (continued — pre-0.8 work that ships in this release)
- **Re-export `workbay_protocol.branch_naming` symbols.** `workbay_handoff_mcp.TASK_REF_RE`, `derive_task_ref_candidates`, and `format_suggested_branch_name` are now part of the public surface, re-exported by reference (not literal copy) from `workbay_protocol.branch_naming`.

### Changed
- **Raise `workbay-protocol` lower bound to `>=0.1.2,<0.2.0`** (implementation note BR-01 fix).

## [0.7.0] — 2026-05-02

### Breaking
- **Minimum Python is now 3.12.** `requires-python` is bumped from `>=3.11` to `>=3.12`.

### Changed
- **Active-task plan metadata is now a pinned consumer contract.** `set_handoff_state(..., task_plan_path=...)` is the explicit write path for task-plan discovery, and `get_handoff_state` now always returns the full task-plan field set on active rows: `task_plan_path`, `task_plan_abs_path`, `task_plan_exists`, and `task_plan_resolution`.
- **Routine writes keep `CURRENT_TASK.json` on-demand by default.** The default runtime remains `current_task_auto_regen=False`; routine mutation paths such as `close_slice`, review-finding record/update, and reconcile only rewrite `CURRENT_TASK.json` when legacy consumers opt back in with `AGENT_HANDOFF_CURRENT_TASK_AUTO_REGEN=1`.
- **`DASHBOARD.txt` now exposes a stable `ACTIVE TASK PLANS` operator section.** The section renders each active task's task ref, target branch, declared `task_plan_path`, resolved absolute path, and an existence marker (`✓` or `✗`), followed by a footer listing active tasks that have not set `task_plan_path`.
- **Review-run CLI subject-kind validation now mirrors the persisted contract.** `review-runs --subject-kind branch_diff` is rejected by argparse as an invalid choice; branch-diff reviews should persist as `subject_kind="branch"` with `subject_path="<base>...<head>"`.
- **Dashboard task-plan enrichment now validates against the full `ActiveTask` shape.** The renderer includes `objective` when enriching active rows for `ACTIVE TASK PLANS`, avoiding validation warnings during dashboard generation.
- **Review-run mutations now expose numeric row ids.** The `review_runs(record)` response returns `data.review_run.id` in `mutation.affected_ids` and keeps the human-stable `review_run_id` in `mutation.affected_keys`, so agents can print compact MCP write receipts for context compaction.
- **Dashboard recent-decision rows now preserve handoff ids for all active scopes.** Non-epic active tasks get their own `RECENT DECISIONS (<task_ref>)` section, and decision lines prefer `model_label reasoning_level` in the suffix when available.
- **`DASHBOARD.txt` is now server-owned and auto-regenerated on every state-mutating MCP call.** Each public write tool exported from `workbay_handoff_mcp/api.py` rewrites `DASHBOARD.txt` once per outer call after the underlying transaction commits.
- **`regenerate-task-views` harness hook contract removed.** The `regenerate-task-views` PostToolUse row has been dropped from `harness-protocol.yaml`, and bootstrap no longer materializes any Claude / VS Code / Codex hook wiring that invokes it.
- **Slice-complete decision-id grammar is now published in the identity envelope.** `get_handoff_state(sections="identity")` (and `load_session`) now expose `data.limits.write.slice_complete_decision_id` with `canonical_form`, `regex` (the validator constant by reference), per-segment `segment_rules`, `valid_examples`, and a legacy-write note.
- **New `validate_decision_id` preflight surface.** Exposed via the Python API, the MCP tool registry (`validate_decision_id`), and the CLI (`mcp-workbay-handoff validate-decision-id`).

### Migration
- Consumers that were running `make render-dashboard` or invoking `regenerate-task-views.sh` from a harness PostToolUse hook can remove that step; `DASHBOARD.txt` now refreshes inside the server.
- Cold-start agents should read the slice-complete decision-id grammar from `get_handoff_state(sections="identity")` rather than copying the regex; pass semantic `(author_tag, work_ref, slug)` to `close_slice` to let the server compose the id.
- Legacy `decision`-only callers of `close_slice` and direct callers of `record_decision` are unchanged.
- To expose a task plan from the repo root, set `task_plan_path="docs/plans/..."` on the active task and read the resolved fields from `get_handoff_state` or the `ACTIVE TASK PLANS` section in `DASHBOARD.txt`.
- Consumers that still expect routine writes to refresh `CURRENT_TASK.json` must opt in explicitly with `AGENT_HANDOFF_CURRENT_TASK_AUTO_REGEN=1`.
- No schema migration is required.

## [0.5.1] — 2026-04-28

### Changed
- **Package-local runtime and review-intake guidance is now explicit for distributed clients.** The package README/specs now tell operators and agents to prefer MCP review surfaces (`get_latest_slice_review_packet`, `get_review_findings_summary`, `load_session`, `search_handoff`, `get_verified_tests`) before inspecting `.task-state/handoff.db` directly, and they point package-local test runs at the package root / Makefile flow instead of assuming a workspace-level Python interpreter already has `pytest` installed.

### Migration
- No code changes required.

## [0.5.0] — 2026-04-26

### Breaking
- **Distribution published as `mcp-workbay-handoff`.** The console script (`mcp-workbay-handoff`) and importable Python module (`workbay_handoff_mcp`) align with it, following the broader MCP ecosystem convention (`mcp-server-*`).

### Packaging
- **Hoist WorkBay System MVP packaging metadata.** `pyproject.toml` declares a `[tool.hoisted]` table for harness scripts that need to resolve the install surface via `git+https://github.com/darce/workbay.git@mcp-workbay-handoff-v{version}#subdirectory=packages/mcp-workbay-handoff`.

## [0.4.3] — 2026-04-24

### Breaking
- **Console script is `mcp-workbay-handoff`**, matching the `mcp-*` prefix naming convention shared with sibling MCP servers (`mcp-workbay-orchestrator`, etc.).

### Migration
- Update the `command` field wherever the server is launched:

## [0.4.1] — 2026-04-22

### Fixed
- **`run_doctor` no longer hard-fails on transient stdio handshake errors in fresh consumer venvs.** The stdio + CLI startup probes are now best-effort by default: if either probe raises (e.g.

### Migration
- Consumer setup scripts that parsed `payload["ok"]` as the only health signal still work — `ok` now reflects whether at least one of the two probes succeeded.
- Programmatic readers of `checks.stdio_startup` and `checks.cli_fallback_startup` should expect an optional `error` key on each block, present only when that probe failed.

### Versioning realignment
- The standalone `darce/mcp-workbay-handoff` v0.1.0 tag (the original packaging cut) is retired in favour of the in-source `pyproject.toml` version line.

## [0.4.0] — 2026-04-07

### Added
- **Oversize-response advisory warning.** The response envelope built by `_envelope()` now appends an `oversize_response: ~<bytes> bytes (~<tokens> tokens) ...` warning to `payload["warnings"]` whenever the serialised payload exceeds `RESPONSE_OVERSIZE_WARN_BYTES` (default 20,000 bytes, ~5,000 tokens).
- `sections="identity"` for routine identity-only checks (returns just `active` + `limits`).
- `sections="<comma-separated>"` to fetch only the sections you need.
- `detail="summary"` to truncate long-form rationale, fix, and verification fields to 200 chars.
- Lower `top_n_blockers`, `top_n_actions`, `top_n_decisions`, `top_n_tests`, `top_n_findings` to reduce row counts.
- `fields=...` (where supported) to project specific columns.

### Migration — what callers must do
- **Nothing required.** This is an additive change.
- If you were already filtering `payload["warnings"]` for `context_drift:` prefixes, add `oversize_response:` to your filter list to surface the new advisory.
- Treat the advisory as a soft signal: **the next call** should be narrowed, not the current one.

## [0.3.0] — 2026-04-08

### Changed (BREAKING — wire format)
- **MCP tool responses are now native JSON objects, not JSON strings.** Every handoff-mcp tool handler is annotated `-> dict` and returns a real Python dict via `_envelope()` / `_json_response()`.

### Migration — what callers must do
- **Use the canonical access pattern** (this was always documented in the README and `docs/guides/token-efficient-usage.md`, but is now mandatory):
- **Stop wrapping handler results in `json.loads(...)`.** Pre-0.3.0 callers did `parsed = json.loads(handoff_tool(...))`.
- **External tools that read `result.content[0].text` and then `json.loads()` the inner string** must instead read `result.structured_content` directly.
- **Tests** that build a flat-access dict via a local helper like `_parse_response(raw)` should accept both `str` (CLI stdout capture) and `dict` (in-process handler call) input.

### Removed
- The `_make_dict_wrapper` shim in `packages/mcp-workbay-handoff/src/workbay_handoff_mcp/api.py` is gone.
- The `_flatten_v2` helper in `core.py` is gone.
- Every `data` field was once duplicated at the envelope root.
