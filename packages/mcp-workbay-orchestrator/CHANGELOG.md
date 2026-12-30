# mcp-workbay-orchestrator

Condensed public changelog — internal references removed, one headline
per change. Auto-generated from the project's release notes.

## [0.3.76] — 2026-12-30

### Added
- Added `workbay lane status --next-step`, which names the next step of each lane, or the fact that is missing when it cannot tell.
- Added `python -m workbay_orchestrator_mcp.orchestration.state_transfer`, which takes, verifies and restores a consistent copy of the state of a repository, and `python -m workbay_orchestrator_mcp.orchestration.state_backup`, which keeps a chosen number of verified copies.
- Added the command `python -m workbay_orchestrator_mcp.orchestration.orchestrator_service install`, which sets up the orchestrator of one repository on a Linux build host as a user service that only observes, with a timer that backs up its state, and whose counterpart `remove` takes both away and keeps the backups.
- Added the option `--timeout-seconds` to `mcp-workbay-orchestrator remote-sandbox-reap`.
- Removed old worker records, probe records and leftovers of finished passes from the state folder at the start of a pass, and kept everything whose owner is not proven to be finished.
- Added optional settings (`WORKBAY_A2A_CONTROL_CONFIG`) that reserve one worker slot for each remote start over the A2A protocol, which stay off until they are set.

### Changed
- Held each lane of a wave to its reviewers and its own files, gave Git up to five minutes to fetch a wave, and named the failing step with its output but without secrets.
- Prepared the start of a remote job outside the lock of the job ledger, with a time limit that fits the work, so several lanes can start at the same time.
- Read only the pass records of the lanes in question instead of every record in the state folder.
- Refused in `make lane-land` to land content that the control-path check holds for a trusted review, until its official release or a typed acceptance by the operator is recorded.
- Reported why a landed sandbox on the build host is kept, instead of only that it is kept.
- Refused pipes and oversized files at once when job, pass and review records are read, so one damaged record no longer hangs a command.
- Synchronized `workbay-system>=0.4.73`, `mcp-workbay-handoff>=0.3.72` and `workbay-protocol>=0.3.46` floors and `remote_agent.sh` boundary runtime `0.3.76` for WorkBay `v0.2.11`.

### Fixed
- Kept a wave running when a worker fails before its branch exists, and let a repeated wave take over a lane that was only planned.
- Published the branches of a wave all together or not at all, and reported why the build host refused them.
- Deleted clean checkouts of a wave once their work is kept in the repository of the wave.
- Accepted a reviewed branch whose commits were made by hand when the records prove that it is newer than the review ledger.
- Recorded a finished merge review from its frozen receipt when the branch has moved on, so its result is no longer lost.
- Allowed the reconciliation of the review ledger to give a review round back when its start was put off before the reviewer ran.
- Settled a remote job that was claimed but never reached the build host, which held its lane until now.
- Gave the round back when the build host put a start off or its start check ran out of time before the model ran, collected such a run instead of holding it, let the lane start again afterwards, and allowed the check 60 seconds instead of 20.
- Kept the returned patch when a collected result is refused for a change to a protected path.
- Kept a finished round when the checkout of the lane is busy, and collected it later.
- Closed lanes that a stopped worker had left blocked when they hold no work, and reported them once when they do.
- Stopped an unfinished clean-up on the build host from holding a lane without work or its checkout.
- Stopped a dry run of the orchestrator from taking up remote jobs, removing old quarantine entries, writing landing notes to lane records or a clean-up heartbeat, and ending by itself when it finds nothing to do.
- Kept the JSON notes of a lane readable when the orchestrator writes a landing tip or a refusal into them.
- Let the orchestrator find the only task manifest of a repository again when it starts without `--task-ref`.
- Kept a checkout that a hold or a live pass still needs when an interrupted clean-up is resumed.
- Stopped a background clean-up whose checkout was deleted, so it no longer creates the deleted folder again.
- Made the clean-up of merged lanes complete in large repositories, where its scan reached its time limit before.
- Kept the reason for holding a sandbox when the clean-up of the build host reaches its time limit.
- Saved the unfinished work of a failed or lost wave job in the bare repository of the build host when it is collected, and added `python -m workbay_orchestrator_mcp.orchestration.wave_salvage retire`, which deletes the checkouts of a finished wave only after their work is saved and written to disk.

### Known limits
- A branch still has three free rounds of each review kind by default, and a journal for interrupted clean-ups and stopping all lanes of one scope together are not part of this release.
- A review start that ends before the reviewer runs because the package cache of the build host was cleaned at that moment still uses one round.
- The check for held content runs in `make lane-land` only, and does not see an edited copy of held content on another lane.
- Records of finished clean-ups on the build host are ticked off only when the orchestrator daemon starts without `--dry-run`.
- While the orchestrator service is installed, every other run of the orchestrator daemon on the same state folder is refused, so use `remove` before a live run.
- Name the task with `--task` when the repository has several task manifests, because `install` does not check that the service finds one.

## [0.3.75] — 2026-12-25

### Added
- Added `workbay lane reap --merged-only --task-ref <task>`, which lists the merged lanes of one task and removes their checkouts only when `--apply` is given.
- Added the read-only command `workbay fleet oversee`, which compares lane, pass, remote-job and review records and names who must act on each contradiction, and how.
- Added the `official_binary` mode to the A2A canary, which runs an official vendor binary that the host provides; the gateway stays the default.

### Changed
- Collected finished detached remote jobs in `await_offload_passes` when `wait_seconds` is above 0, as `await_offload_pass` already did.
- Kept the integration branch of a task in its lane manifests, and started planned lanes from it.
- Reported a self-verify run that could not start as unavailable, not as a failed test.
- Allowed a pending round to be settled before its branch lands when its start was refused before any model ran; the round still counts.
- Raised the wait between restarts of the fleet service from 10 to 30 seconds, which takes effect after `workbay fleet daemon install` is run again.
- Showed the number of runs, the last exit code and a likely restart loop in `workbay fleet daemon status`.
- Synchronized `workbay-system>=0.4.72`, `mcp-workbay-handoff>=0.3.71` and `workbay-protocol>=0.3.46` floors and `remote_agent.sh` boundary runtime `0.3.75` for WorkBay `v0.2.10`.

### Fixed
- Kept the clean-up sweep away from lanes that a pass, a review or a landing still holds, and checked this again just before a checkout is removed.
- Stopped repeated refusals and damaged records from waking the sweep again and again.
- Finished an interrupted checkout removal later, but kept the folder when it holds files that Git does not know.
- Closed clean-up records whose branch or checkout is already gone.
- Removed the checkout of a discarded lane only with proof that it is still the same checkout.
- Stopped review files that WorkBay writes into a checkout from holding other lanes, once Git proves their origin.
- Finished a landing whose merge hook had already closed the lane, and found the lane manifest when the landing runs in a linked worktree.
- Allowed a pass that failed in transport before it was submitted to be settled.
- Removed the abandoned database copies of the fleet service within a fixed time.
- Checked for WorkBay Studio before `workbay fleet --serve` collects any data, so a missing Studio no longer costs a full collection at every restart.
- Named the exact repair step when a review receipt of another lane holds a lane without pinned paths.
- Released the lock of a review start that was refused or interrupted before it reached the build host, so later starts of the same lane are not refused.

### Known limits
- A gate review started with `remote_agent.sh` that ends without a result keeps further gate reviews of its branch refused, also with an approved round.
- The sweep does not see a hold that appears while it releases a lane without work, or while it resumes an interrupted removal.
- `make lane-land` can ask for the full threat-model audit when the branch is behind its integration branch, so merge the integration branch into it first.
- The first dispatch of a lane without owned paths is refused with `incoming_scope_unknown`, so give the owned paths with the first dispatch.
- On a machine without WorkBay Studio, the fleet service ends at every start and is started again every 30 seconds until Studio is installed or `workbay fleet daemon uninstall` is run.

## [0.3.74] — 2026-12-15

### Changed
- Synchronized `workbay-codex-bridge>=0.3.38`, `workbay-system>=0.4.71`, and `mcp-workbay-handoff>=0.3.70` floors and `remote_agent.sh` boundary runtime `0.3.74` for WorkBay `v0.2.9`.

## [0.3.73] — 2026-12-15

### Changed
- Completed Closed-Laptop Phases 1-2 and Variant B A2A execution, gateway, and launcher services, canary dispatch routing, graduation probes, and bwrap sandbox gateway shim.
- Shipped bounded review-cycle convergence ledger, paired verification gate, v2 review-cycle routes, explicit review routing sandbox trust derivation, refund grant conservation, and JIT worktree materialization.
- Completed 3-layer automatic worktree reaping (row-backed merged lanes, superseded review rounds, external worktree roots, and non-deadlocking `custody_disposition` incomplete-terminal recovery) plus collector budget and loopback timeout improvements.
- Synchronized `workbay-protocol>=0.3.45`, `mcp-workbay-handoff>=0.3.69`, and `workbay-system>=0.4.70` floors and `remote_agent.sh` boundary runtime `0.3.73` for WorkBay `v0.2.9`.

## [0.3.72] — 2026-12-11

### Changed
- Synchronized `workbay-system>=0.4.69` / `mcp-workbay-handoff>=0.3.68` floors and `remote_agent.sh` boundary runtime `0.3.72` for WorkBay `v0.2.8`.

## [0.3.71] — 2026-12-11

### Changed
- Synchronized `workbay-codex-bridge>=0.3.37` optional floor and `remote_agent.sh` boundary runtime `0.3.71` for WorkBay `v0.2.8`.

## [0.3.70] — 2026-12-11

### Changed
- Shipped `WorkBay v0.2.8` wave: `[ARCH-13]` single canonical `integration_branch` resolver + AST guard, Bounded Convergence Protocol (`ConvergencePolicy`), VM reclaim liveness + `state_reclaimer_n3` steady-state reclaimer, A2A Phase 0/1 bounded canary + killswitch, Error 288 `subject_resolution_hold` & consumer `.venv` `resolve_lane_python` unblock, and `CON-11` successor + owner `.ledger.lock` fence on `failed_before_send` (TLC 214/214).

## [0.3.69] — 2026-12-10

### Changed
- Fixed feature-branch parent task integration authority (`#1462`): generalized parent-task binding (`_manifest_integration`, `_targets_integration`, `_integration_parent`) and `_proven_task_subject` so multi-lane waves targeting a feature parent branch resolve sibling bindings and evaluate holds against the declared `integration_branch` instead of deadlocking on `main..feature` ancestor files.
- Fixed `hold_incoming` / `_incoming_integration_branch` to consult the incoming branch's registered manifest `integration_branch` when no own proof exists (failing closed to `main` on self-integrating, mismatched, conflicting, malformed, or unreadable registrations) and to align empty-branch identity with `hold_incoming` for `bootstrap_holder_report`.
- Harmonized main-parent detection so manifests omitting `integration_branch` default to `main` consistently across provisioning and ratchet binding.
- Fixed `wave_spec._collect_open_briefs` hitting the 8,192-byte `projection_budget_exceeded` cap with >=3 open briefs by requesting minimal summary fields, backing off page size adaptively, guarding omitted payloads, and failing loudly with `brief_lookup_failed` instead of coercing error envelopes to `no_brief`.

## [0.3.68] — 2026-12-10

### Changed
- Flipped all 5 remote OCI VM control-plane backends (including `claude-remote`) to detached execution by default (`VRE-06`), authenticated reserved detached completion receipts without self-hold, and settled non-zero detached exits cleanly (`ff-7`).
- Fixed O(N) serial `git merge-base` hold-walk fallback in `review_cycle_holds.py` (`#68`), same-task replacement-branch lineage deadlocks, and Issue #65 exit-78 / detached `rc=75` refusal attribution.
- Added VM CLI token telemetry sidecar parsing (`w1-d`), Stage-2 injected Canon rule usage telemetry hooks (`w2-c`), O(1) wave-scheduler conflict indexing, branch-reclaim deletion fixes (`w1-c`), and provider-safe review prompt wording (`#78`).
- Hardened remote boundary preflight probes (`#66`), staging reaper liveness, AGY remote backend discovery, and repaired stale detached two-phase test harness fixtures.

## [0.3.67] — 2026-12-07

### Changed
- Added compare-and-swap fenced custody disposition, fail-closed tiered gate routing, and stdio output isolation.
- Added elastic per-turn routing, catalogue-driven model admission, and stronger hook import analysis.
- Improved lineage and post-merge processing with bounded caching, batched probes, and active-set selection.
- Added opt-in threat-model landing enforcement, a four-condition fast path, operator approval, and review context binding.

## [0.3.66] - 2026-12-05

### Fixed
- Repair `_bounded_start` hook parsing in `_launch_python.sh` and verify `guard-bash-remote-agent-cli.py` against its SHA-256 pin.
- Persist `abandoned_pass_question_count_unknown` escalations and account for rounds before model invocation.
- Quarantine detached control-path patches and release worktree collection locks when a terminal `complete_remote_pass` is unclaimed.
- Prevent warm-sandbox custody deadlocks and harden task-state and VM reclamation with atomic `pass-identity.json` writes, a bounded native sandbox reaper inventory, and symlink proof pinning with `O_PATH|O_NOFOLLOW`.

### Changed
- Raise dependency floors to `mcp-workbay-handoff>=0.3.62`, `workbay-protocol>=0.3.40`, and `workbay-system>=0.4.64`.

## [0.3.65] - 2026-12-04

### Changed
- Formalize `remote_transport_outcome` in `RemoteTransportOutcome.tla` and classify pre-model exit 78 stops as non-charging `infra_stop` outcomes for missing `scripts/vm/*` companions (`config_missing`), `flock_unavailable`, `snapshot_refusal`, and `host_unconfigured`.
- Keep transport failures with evidence of model execution fail-closed and charge the round.
- Batch `review_cycle_holds` ancestry and diff checks to avoid per-lane Git scans.

### Fixed
- Preserve detached custody and fold history safely when a turn is interrupted.
- Preserve detached `job_id` and `attempt` fences across running-state writes.
- Allow VM sandbox release after successful salvage of jobs that exited with an ordinary non-zero status.

## [0.3.64] — 2026-12-03

### Added
- Add VM-resident wave execution with the `wave {launch,status,collect,land}` CLI, compiler, projection, and bounded evidence transport.
- Formally verify `WaveSupervisorLifecycle`.

### Fixed
- Add `orchestration/adapters/__init__.py` to fix consumer MCP stdio boot, with an isolated clean-wheel boot regression test.

## [0.3.63] — 2026-12-03

### Added
- Extend Fleet snapshots for desktop clients with lane stages, dependencies, resource pressure, and reclaim custody.

### Changed
- Include relevant rules from the live Canon release in remote lane prompts.
- Prefer the primary checkout's transport by default and use worktree-bound transport for managed detached lanes.

### Fixed
- Recover agent-to-agent launches, signed review verdicts, and fenced cancellations after a restart, preserving the original lease through session reclamation.
- Resume detached collection and VM cleanup from recorded results and preserve collection holds during worktree retirement.
- Protect live-task worktrees during reclaim and require exact final-tree entries, modes, and deletions for automatic lane supersession.
- Recognize verified retirement evidence when clearing stale holds, bound registry scans, and surface missing worktrees or failed ledger writes.
- Probe each remote backend's launcher and check Codex trust for the dispatch working directory.

## [0.3.62] — 2026-12-02

### Changed
- Ship A2A Phase 0/1 Variant B execution plane (`a2a_dispatch_cas.py`, `a2a_backend_adapter.py` `a2a-remote` adapter, `a2a_adversarial_matrix.py` 13-scenario executable matrix, and `a2a_phase0_benchmark.py`).
- Land terminal pub/sub commit-OID and symbolic-ref TOCTOU hardening, opt-in `ValidationReviewController` live review-gate wiring, and relocated-worktree `review_ratchet` binding normalization.
- Cull verified dead private helpers and sync `_BOUNDARY_RUNTIME_VERSION=0.3.62` for WorkBay `v0.2.0`.

## [0.3.61] — 2026-12-01

### Changed
- Fix worktree-relocation false `nonexecution_constructor_source_unavailable` via rebound live worktree + common Git object store validation; close P0 R2 `control_path_release` and `hook_reach` followups (under-lock reach recheck, safe scalar `|| var=0`, safe literal `NAME=val cmd` prefixes).
- Add `task_state_gc` (preserving `offload-pass-*.json` history, allowlisted orphaned locks, quarantine-rename unlink), `resource_events` `lane.terminal` S1 outbox, Wave 2A validation contract/runner/review-loop FSM, and turn timing breakdown + autofix step.

## [0.3.60] — 2026-11-30

### Changed
- Fix P0 `git_control_paths.py:446` false-positive quarantine of `git format-patch` mbox patches via explicit `(state, event)` DFA supporting SHA-1 (40-hex) and SHA-256 (64-hex) envelopes (`PatchQuarantineParser.tla`, 6/6 TLC verdicts).
- Add fail-closed `control_path_release.release_if_clean()` and CLI `release-clean` with strict `.task-state/control-path-quarantine` `O_NOFOLLOW` confinement, sidecar `lane_id`/digest provenance binding, and explicit patch-bound `accept_degraded_cause` + `expected_patch_sha256` policy (`ControlPathRelease.tla`, 7/7 TLC verdicts).
- Fix `hook_reach._paths_in_command()` to admit literal POSIX `exit [0..255]` so WorkBay's shipped `|| exit 2` hook fallback no longer degrades `hook_reach_set()` to `hook_config_invalid`.
- Align the `canon_vm_sync` and `lane_reaping` cache layout.

## [0.3.59] — 2026-11-30

### Fixed
- Fix `v0.1.109` cross-repo `legacy_source_history_unavailable` (`nonexecution_engine_refusal_unproven`) deadlock by recognizing exact pre-`v0.1.109` 4/5-key `shared_path_owned` refusals in `nonexecution_history.py`, hoisting opaque `scan_authority(repo)` once per legacy scan (`RES-05`), and adding TLC-verified `docs/specs/tla/NonexecutionHistory.tla`.
- Harden detached `rc=4` settlement and engine admission, serialize `review_cycle_dispatch` `.lock` across reserve/save, surface `unpinned_task_subject` upsert/reconciliation guidance, parse tab-delimited `agy models`, and cull dead modules (`review_cycle_terminal_source.py`, `lane_event_log.py`).

## [0.3.58] — 2026-11-30

### Changed
- Advance `mcp-workbay-handoff` (`>=0.3.54`) and `workbay-system` (`>=0.4.56`) floors and sync `remote_agent.sh` boundary runtime pin to `0.3.58` for WorkBay v0.1.109.

## [0.3.57] — 2026-11-30

### Fixed
- Bound VM inventory, batched host probes, SQLite harvest reads, and zero-floor Git proofs under a shared deadline with cursor pagination (`F32577`).
- Authenticate abandoned pass companion receipts with Linux `boot_id`, PID namespace, and free-flock verification, holding unauthenticated abandonment under custody (`F32578`).
- Exclude `INFRA_STOP` from duplicate-correction and grant deduplication, align `ReviewCycleHolder` dual-ancestry settlement, and enforce shared scan/apply owner proofs under lock (`F32571`, `F32573`, `F32576`).
- Resolve authoritative control-plane `config/review-cycle-routes.json` from committed `main` or verified primary worktree checkout before linked-worktree fallback, rejecting symlinks and FIFOs fail-closed.
- Preserve `tokens_complete=True` on ceiling-accounted abandoned passes when no doubtful/unaccounted passes exist while marking malformed non-dict `done` or terminal results as doubtful and incomplete.

## [0.3.56] — 2026-11-30

### Added
- Add `canon_vm_sync` portable read-only canon release publisher and wire `workbay_protocol.canon_pin` single-source-of-truth resolution across `lane_prompt` and `review_cycle_dispatch`.
- Authenticate host-owned pre-spawn refusals and `admitted_crash` operator recovery in `nonexecution_history`.

### Fixed
- Scope `nonexecution_history` host-artifact and reservation checks by `subject_branch` and allow historical `review_budget_exhausted` non-reserved refusal rows.
- Honor explicit `integration_ref`, union committed `.workbay-bootstrap.json`, and allow regenerable ignored files during landing retirement.
- Bound hook-reach probes across launcher scripts, console scripts, and in-repo virtualenvs.

## [0.3.55] — 2026-11-27

### Fixed
- Accept the `refs/workbay/remote-agent/` transport ref namespace in source-provenance validators.

## [0.3.54] — 2026-11-27

### Fixed
- Preserve the pass ID and underlying error when `review_ratchet` cannot establish nonexecution proof (G18).
- Drop foreign receipts from retained subject selection when Git proves their heads have landed and the task and branch lineage checks allow it (G18b).

## [0.3.53] - 2026-11-27

### Changed
- Record lane preparation and observed remote token metrics, including detached turn receipts and Antigravity runs.
- Accept verified forward canon releases when the review ledger remains compatible, and share the Codex CLI minimum-version probe across preflight and backend registration.
- Improve remote sandbox reaping, retain cleanup intents for refused and failed terminal outcomes, and accept structured guidance blockers without a prior write attempt.
- Refresh engine tiers, allow fallback on multiple failure classes, and pass configuration, JSON schema, and timeouts to local OpenAI-compatible models.

## [0.3.52] — 2026-11-26

### Changed
- Authenticate producer-sealed v2 queue metadata in retained pre-admission refusals so valid claims no longer block subsequent offload admission.

## [0.3.51] — 2026-11-26

### Changed
- Preserve in-flight submit-time mode immutability across host restart (`31412`), collect finished attached gates (`31449`), and support durable nonblocking detached review/gate submit and restart collection.
- `fleetwatch01`: Add stdlib-only lightweight terminal TUI `workbay fleet watch` (~20 MB RAM, `--interval`, `--once`, `--no-alt-screen`, `--json`) over `fleet_snapshot`.
- Wave 1 & Wave 2 tech-debt trains (`agyv105train` + `agyv105w2train`): Add `commit_subject` read-error/prose screening and dual transport prefix observation in `lane_close_observation`.
- Refresh the protocol, handoff, system, and optional Codex bridge dependency floors for WorkBay v0.1.105.

## [0.3.50] — 2026-11-26

### Changed
- Add the orchestrator `lane` CLI noun (`workbay lane <verb> --json` over `workbay_protocol.cli_contract`), hoist pure-core `lane_reclaim_scan.py`, and add golden CLI-vs-MCP equivalence suites.
- Refresh the protocol, handoff, system, and optional Codex bridge dependency floors for WorkBay v0.1.104.

## [0.3.49] — 2026-11-26

### Changed
- Add `agy-remote` backend registry/spec/config and gate fixes, plus Antigravity CLI (`agy`) orchestrator parity.
- Harden custody export-and-claim and enforce landing drain undo epoch guard, import replace merged guard, and `lane-gate.mk` `src_roots` (`agyc03`).
- Add VM capacity and reliability controls: `vm_compute_semaphore`, `wave_admission` CPU PSI gating, `remote_probe` capacity metrics, and `statechart_tla` host routing with `LandingDrain.tla` and `ReviewCycleHolder.tla`.
- Refresh the protocol, handoff, system, and optional Codex bridge dependency floors for WorkBay v0.1.103.

## [0.3.48] — 2026-11-26

### Changed
- Add Git-lineage holder proofs (`holder_blocks` in `review_cycle_holds.py`), pinned exact-tip supersede tombstones, native `MERGECLOSE` multi-sibling resolution, foreign task subject binding guard, authorized scope growth, linear snapshot git probes, and replacement-lane boundary enforcement.
- Enforce landing-ref close, done, archive, and reap guards with the `merged`-stays-terminal lane statechart invariant.
- Add the stdlib-only `candidate_custody.py` `export-and-claim` CLI covering all gate `custody_candidates` tips with pre-rename staged `custody_verified` verification and producer input/environment hardening.
- Add native stranded review-cycle settlement (`stranded_preview` and `stranded_apply`) for reservations whose pass is provably dead.
- Generate TLA+ specifications for lane and task statecharts and the land-reap protocol, with a pinned `tla2tools` runner.
- Refresh the protocol, handoff, system, and optional Codex bridge dependency floors for WorkBay v0.1.102.

## [0.3.47] — 2026-11-23

### Changed
- Persist zero-wait offload intent in the native pass store before acknowledging it, including the invocation identity, runtime scope, and completion inputs.
- A retry with the same pass ID and immutable intent joins the original invocation, even if the first reply was lost.
- A worker in a separate process can discover and claim a durably queued pass after the caller exits.
- When a matching retry can prove the original detached job was submitted, it polls and collects that existing job by its recorded ID.
- Legacy partial acceptance without protected predecessor evidence remains `UNKNOWN`.

## [0.3.46] — 2026-11-23

### Fixed
- Use authenticated producer evidence and source-time scope to decide whether a retained review holder blocks managed admission.
- Recover the original issuer and scope proof for legacy holders whose current registry binding has changed.
- Resolve short branch names and fully qualified local Git refs consistently when checking holder landing evidence.
- Return a bounded page of holder diagnostics and counts across the evaluated holders, with specific reasons for proven overlaps and unresolved evidence.

## [0.3.45] — 2026-11-23

### Fixed
- Stamped terminal recovery verifies the original lane event for the dispatch's Git commit and tree, even when a later observation shares the epoch.

## [0.3.44] — 2026-11-23

### Fixed
- Historical recovery authenticates same-epoch lane observations against retained resource custody and selects the witness for the original Git commit and tree, even when a later observation records a different commit.

## [0.3.43] — 2026-11-22

### Changed
- Bind review-stage cleanup to immutable Git evidence, preserve live task custody, and resume interrupted retirement.
- Retire reviewed supersessions through native cleanup while preserving independently managed nested Git checkouts.
- Validate the full trusted bridge lane manifest and bind malformed-manifest diagnostics to the exact worktree.

## [0.3.42] — 2026-11-21

### Changed
- Require the original receipt, issuer, integration cut, and landing evidence before releasing historical source holders.

## [0.3.41] — 2026-11-21

### Changed
- The planned native write provenance changes use a wrapper with lifecycle enforcement.

## [0.3.40] — 2026-11-21

### Fixed
- Preserve review-cycle admission for an existing lane with authenticated original source records after main advances.

## [0.3.39] — 2026-11-21

### Changed
- Reconcile legacy review-cycle receipts for landed or absent issuers against current lane evidence.
- Measure historical closes with `review_cycle_approval backfill-close`.
- Persist terminal attempt facts in pass files so closed lanes can still be measured after sandbox cleanup.
- Recover work from killed or vanished remote jobs, including commits, staged and unstaged changes, untracked files, and the full ordered stash stack.
- Use the shared verifier from `workbay-system` in standalone installs and refresh custody proofs before reclaim after an upgrade or interrupted confirmation.

## [0.3.38] — 2026-11-20

### Fixed
- Review cycles resolve subjects before charging, retain lane registrations, and identify the proven issuer on release; archive replay avoids duplicate occurrences.
- On hosts with GNU timeout, remote routing and driver startup share one bounded deadline (BusyBox timeout hosts are not covered by this bound); write dispatch requires a native boundary.
- Validation distinguishes completed empty collections from interruptions, and acceptance cases isolate their runs and report late completions as unknown.
- Detached passes defer unreadable results and consume only their observed input snapshot; startup collects terminal remote jobs once.
- Branch transactions recheck policy before updating, and snapshot reclaim holds when process visibility is incomplete.
- State transitions require declared events, and absorbed closes require descent proof.
- Admission bounds memory and deadlines and records its decisions; token-row write refusals identify the writer boundary.
- Coordination history before observation coverage remains unknown, and lane close uses the appropriate public and reaper vocabulary.
- Reaping treats ignored symlinks as pointers and preserves repository boundaries.

### Changed
- Pin Codex CLI 0.170.0 for remote sessions, including gpt-6.2-astra support.
- Remote execution uses a visible, stamped mode selection, and review and ACE remain on result collection.

### Added
- `lane_dag` can inspect advisory graphs and labels them as not executable.
- Fleet provides timed snapshot refresh, bounded VM inventory, and a rebuildable plan projection.
- Task start writes a digest-stamped lane manifest; terminal lane queues drain at the end of an engine pass.
- Offload guidance carries typed resolutions, and environment retries have durable records.

## [0.3.37] — 2026-11-12

### Fixed
- `lane-land` logs an absent task manifest as one warning line instead of a traceback, and still skips the advisory landed marker.

## [0.3.36] — 2026-11-12

### Fixed
- Managed codex-remote passes are no longer refused before the model starts when the VM sandbox probe can only answer unknown.
- Host admission admits on RAM pressure only.
- The sandbox release census converges over bounded delta rounds under PID churn, skips tasks that exit mid-scan, and retries race-held censuses within its deadline.
- The constructor receipt seals its source base from the primary-worktree authority.
- The provider probe pushes under the transport's guard authorization and renders the default spec against the probe's own root.

### Added
- `workbay fleet` reads a VM inventory census and a reclaimer facet.

## [0.3.34] — 2026-11-11

### Fixed
- Remote lane-sandbox reaping frees space again.
- The release census holds a sandbox while any live task references it through its cwd, root, executable, open files, environment, memory maps or argv.
- A provider model refusal from a remote lane is now the typed, retryable `provider_model_refused` (exit 18), not a generic failure.
- Reclaim-scan verdicts for system-origin lanes are recorded even when the task's target branch is gone, and scan errors reach stderr.
- The local reclaim scan no longer rewrites an unchanged non-reclaimable verdict on every sweep, and the scan budget bounds its write phase.
- Read the Codex model catalogue under the dispatching transport's originator, so admission no longer refuses a model that the remote host serves.
- Prove a foreign legacy pass identity before refusing a review ratchet.
- Pin the boundary interpreter in `remote_agent.sh` and name missing-runtime refusals.

### Added
- `python -m workbay_orchestrator_mcp.orchestration.provider_probe`: a one-command probe that compares a job dispatch with a direct provider call.
- The harness-checklist-v1 read model, a read-only checklist collector and `workbay fleet checklist`.

### Changed
- Read the orchestrator ledger reader through the shared bootstrap-ledger view.

## [0.3.33] — 2026-11-09

### Changed
- Scope retained pass history before authenticating protected records, so unrelated branches cannot block source-history import or review collection; preserve proof holds for applicable and ambiguous history.

## [0.3.32] — 2026-11-09

### Changed
- Scope retained pass history before authenticating protected records, so unrelated branches cannot block source-history import or review collection; preserve proof holds for applicable and ambiguous history.

## [0.3.31] — 2026-11-09

- Resume pending native plan reviews by observing and collecting the original job, with immutable intent, typed delivery, and no duplicate submission.

### Changed
- Resume a pending native plan review by observing and collecting the original job; reconnects preserve its intent and never submit a duplicate job or cancel it after an observation timeout.

### Changed
- Authenticate the current native refusal separately from superseded charged UNKNOWN history, while accepting genuine historical v1 evidence with its original provenance and accounting.
- Add a bounded planning-review round driver over the frozen subject and typed handoff findings/completion APIs.
- The advisor remains unimplemented and unqualified: its original UNKNOWN hold and two source charges are retained.

## [0.3.29] — 2026-11-07

### Changed
- Production history: offload passes, checkpoints, remote imports and releases are prepared and settled in the production journal, remote agents journal source intervals, and never-produced is derived from sealed history.

## [0.3.28] — 2026-11-05

### Changed
- Lane completion: a pure verdict evaluator, snapshot and receipt adapters, wave admission that requires the recorded completion contract, and a stale close that requires a completion assessment and journals unfinished work first.

## [0.3.27] — 2026-11-03

### Changed
- Report a git probe that times out or cannot start as the typed review_cycle_subject_probe_timeout instead of an unresolvable subject; read repository facts once per subject check and batch the missing-object probe, so probe cost no longer grows with the receipt count; report ledger contention on a shell reservation as the typed dispatch_transfer_contended without settling the reservation.

## [0.3.26] — 2026-11-03

### Changed
- Add the VM work-complete marker contract and a VM-side reaper for marked roots; bound retire-sweep pass-record loading by the sweep budget; revive the lifecycle statechart validator with a lane-status write guard and a generated diagram; harvest codex-remote stream token usage and promote detached results into execution turn metrics.

## [0.3.25] — 2026-11-03

### Changed
- Classify review-cycle receipts whose source head is absent from a complete repository as a typed non-holding diagnostic, and isolate retained subjects so a receipt at a main commit no longer captures fresh lanes cut from main.

## [0.3.24] — 2026-11-03

### Changed
- Ship native task admission, verification and reclamation changes with matching handoff and protocol dependency floors.

## [0.3.23] — 2026-10-28

### Changed
- Authenticate terminal-history artifact locators against the original native invocation, require executed evidence for new release blockers, and preserve charged incomplete review attempts.

## [0.3.22] — 2026-10-28

- Add authenticated same-job rc4 history materialization and CAS settlement while preserving original receipts, paid counts and unknown usage; admit canonical-owner gates and authenticated nonreview history.

## [0.3.21] — 2026-10-28

### Changed
- Fold receipt lineage once per observed segment and preserve uncertainty for incomplete counters or usage.
- Bound remote process and content probes, and retain remote evidence until completion, custody and ownership are proven.

## [0.3.20] — 2026-10-27

### Changed
- Refresh coordinated protocol and handoff dependency floors.

## [0.3.19] — 2026-10-27

### Changed
- Bind dispatch accounting and retained subject evidence to their original sources.
- Preserve supersede dependency edges and publish bounded native lane status and one-shot proof checks.
- Resolve configured lane roots consistently and retain merged markers during cleanup.

## [0.3.18] — 2026-10-23

### Changed
- Finalize genuine-task budget identity, authenticated completion, and guarded worktree reaping for v0.1.74.

## [0.3.17] — 2026-10-22

### Changed
- **The review cycle can now converge instead of looping indefinitely.** Each review pass is bounded and charged against a ledger, and only blocking findings hold a lane.
- **Close checks and the review-ready gate are scoped to the lane (D4).** Review-ready counts only the findings that hold the lane.
- **Formatting never holds a verdict (D6).** Formatting, lint and style findings become tracked follow-ups and keep their recorded severity.
- **Review converges on tracked follow-ups (D5).** Dispositions are retained across passes.
- **Every offload pass outcome is classified (D2).** Unknown outcomes fail closed as verdicts and consume review budget.
- **A durable review-cycle ledger bounds attempts (D3A).** Each attempt is reserved before spawn and settled with the actual outcome and the canonical blocking IDs.
- **Remote dispatch reserves budget before it reaches a model (D3B).** Budget is reserved before transport and before live model-catalogue discovery.
- **Re-review attribution is ratcheted to canonical receipts (D1).** Internal review produces a canonical receipt.
- **Review scope v2 blocks only on blocking-impact findings.** A LOW-only convergence override yields to any blocking finding, and blockers are scoped by validated, independent source provenance.
- **Host reservations are available.** A stateless client and the `host_reservation` MCP tool talk to the VM's sole host-reservation authority.
- **Lane reaping and reclaim are more careful.** Post-merge reclaim settles on the exact ref, verifies before it deletes, and keeps the disposition-check contract.
- **Other dispatch hardening.** A route fallback policy is added, and direct blocking call sites in the new lane modules have barrier guards.

### Migration
- This release requires `mcp-workbay-handoff>=0.3.14,<0.4.0` (schema 46 finding fields) and `workbay-protocol>=0.3.5,<0.4.0` (`review_impact`).

## [0.3.16] — 2026-10-19

### Changed
- Payload drift since 0.3.15 (landed main commits); no consumer-facing API change in this bump.

## [0.3.15] — 2026-10-18

### Changed
- Preserve admission failures instead of obscuring their errors.
- Enforce execution-mode refusal callback authority before publication.
- Keep detached submissions within the submission owner boundary.

## [0.3.14] — 2026-10-16

### Changed
- **Offload pass publication is bound to its accepted invocation.** Each admitted pass records a fresh invocation token, and every running-state write compares that token under the state lock.
- **Attached-process cleanup proves the kernel has no children before it reports zero.** On Linux, a private snapshot-consumer owner adopts orphaned descendants, including ones that escaped the process group, and reports zero only after a nonblocking kernel no-children proof.
- **Lane tombstone supersede applies only from a previewed plan.** An apply must carry the `plan_digest` returned by its supersede preview; an apply without it refuses with `plan_digest_required`.
- **Review-lane retirement keeps a lane whose review run receipt does not match its identity.** The retire sweep records `review_run_receipt_identity_mismatch` and leaves the lane in place instead of retiring it.

## [0.3.13] — 2026-10-16

### Changed
- **Requires `mcp-workbay-handoff>=0.3.12,<0.4.0` and `workbay-protocol>=0.3.4,<0.4.0`.** The handoff floor supplies schema 44 cycle epochs and their trigger proof; protocol 0.3.4 supplies the resource-scoped lifecycle lease ABI.

## [0.3.12] — 2026-10-15

### Changed
- **Requires `mcp-workbay-handoff>=0.3.10,<0.4.0`.** Handoff 0.3.10 is the first version with both the keyset finding paging the offload pass reads and the reclaim fence guard proof that worktree reclaim imports.
- **Worktree reclaim runs under the handoff reclaim fence.** Before it removes a lane's worktree, reclaim proves both handoff guard triggers and sets the row's `reclaim_fence` in one short transaction that commits before any git command runs.
- **The offload pass reads open findings by keyset cursor.** It pages a task's open findings by finding id, at most 20 pages of 500, before it scopes them to a lane.
- **The remote Codex CLI pin is now 0.159.2.** The lane VM binary (`~/.local/lib/node_modules/@openai/codex`) was upgraded at 22:49Z on 2026-09-30.

## [0.3.11] — 2026-09-27

### Added
- **Lane provisioning is idempotent and receipt-backed.** The provisioning path validates the manifest, base pin, branch name and active coordination holds before creating a lane; repeating a completed request returns its receipt while the branch and worktree still exist.
- **Wave scheduling and execution have durable coordination.** A conflict-aware DAG scheduler computes ready lanes and integration order, while the VM supervisor journals lane submissions and results and works through the remote job ledger and runner adapters.
- **Offload passes can submit and return before completion.** `run_offload_pass(wait_seconds=0)` returns a `pass_id` for later polling with `await_offload_pass`; multi-pass joins report every pass, including still-running and unknown results.
- **The orchestrator provides authority-scoped coordination claims.** `coordclaims` grants, renews, releases, and completes work-item claims within one trusted authority tuple and coordinator root; claim tokens do not fence external Git, shell, database, or remote work.
- **Review-lane base repair is plan-first and provenance-guarded.** It plans by default via `python -m workbay_orchestrator_mcp.orchestration.lane_base_repair --repo <repo> --task-ref <task> --lane-id <lane> --expected-old-base <old-sha> --expected-tip <tip-sha>`; `--apply` updates the recorded base only when the supplied full-SHA old-base/tip pair matches the recorded review subject, current lane tip, and creation provenance, then records a `review_lane_procurement_base_repaired` decision with the repair plan and outcome in its audit rationale.

### Changed
- **Lane landing verifies the registered integration ref and receipt.** `manage_worktree_lane(operation="land")` checks the expected lane tip and landing evidence before recording the result, then persists cleanup intent so interrupted cleanup can resume with the same `run_id`.
- **Retirement sweeps are bounded and automatic.** The daemon runs a single-flight sweep before admitting more work, and `make lane-retire-sweep` can reclaim eligible worktrees after checking process ownership, clean state and containment in the task's integration ref.
- **Model admission and dispatch failures carry typed evidence.** Remote capability receipts and refreshed catalogue data distinguish unsupported models from unknown capacity; bounded capacity deferrals remain neutral to the transport breaker.
- **Review lanes inspect the selected lane-base diff.** In-lane review prompts carry the committed slice diff, and lane landing refuses reviewer scratch changes so review artifacts cannot enter the product merge.
- **Lane management validates tool enums and bounds status reads.** `manage_worktree_lane` and `lane_communication` return typed refusals for invalid operations or statuses, while `lane_status` is a read-only, byte-bounded census snapshot.
- **Remote sandbox roots now default to `workbay-sandbox`.** The previous default was `grok-sandbox`; `WORKBAY_REMOTE_AGENT_ROOT` overrides it and accepts nested relative paths or absolute POSIX paths.
- **Stop or finish active waves before rolling back to v0.1.69.** That release cannot read or resume v1 executor jobs or wave-journal events; preserve `.git/workbay-waveexecutor/waves/` and `refs/workbay/journal/` for recovery after re-upgrading.

## [0.3.10] — 2026-09-23

### Added
- **`gpt-6-luna` on `codex-remote`.** It gets a tier row and joins `MAX_EFFORT_MODELS`.
- **Resolved role record in `offload_preflight`.** Preflight now builds one frozen, versioned role record from the request, the role manifest and the persisted lane row, and returns it as a new `resolved_role` block.
- **Catalogue-backed model admission.** Preflight admits the resolved model and effort against a catalogue snapshot no older than 300 seconds; a stale snapshot is refreshed and revalidated, and a snapshot with a future or invalid timestamp, a mismatched digest or a failed refresh is refused as `catalogue_unavailable`.
- **Native Grok model metadata.** For `grok-cli` and `grok-remote`, preflight asks the Grok agent's stdio protocol which models and efforts it offers and merges them into the catalogue snapshot.
- **`manage_worktree_lane(operation="retire")`.** Retires a terminal lane, dry-run by default (`would_retire`).

### Changed
- **The remote Codex CLI pin is now 0.155.1.** CLI 0.153.4 cannot use `gpt-6-luna`: the server refuses it with HTTP 400 ("not supported when using Codex with a ChatGPT account") and leaves it out of that client's model catalogue.
- **`review_complete` now requires a declared verdict.** A review lane completes only when its findings block parsed and the reviewer's last `REVIEW_VERDICT:` line says `pass`, `pass_with_findings` or `fail`.
- **One lane-timeout resolver.** Lane timeouts now resolve through a shared resolver that reads the neutral `WORKBAY_LANE_TIMEOUT_S` alongside the legacy `WORKBAY_CODEX_LANE_TIMEOUT_S`: whole seconds from 300 to 3600, default 1800.
- **Role identity is checked, not relabelled.** A conflicting explicit identity, or an unreadable lane row or manifest, is refused with `conflicting_role_identity`.
- **The Grok CLI adapter accepts an admitted role.** `GrokCliAdapter.execute` takes an optional `resolved_role`.
- **Remote admission reports measured VM capacity.** VM admission defers are now classified by the gauge that bound them: `vm_measured_saturation`, `vm_admission_unmeasured`, or the legacy `vm_pid_saturation` (gauge `vm_pids`).

### Fixed
- **Never-started lanes are no longer reclaimed as merged.** A lane is now kept as `keep:empty_lane`, instead of being reclaimed on ancestry alone, when its branch has no commits beyond its recorded base or, without a recorded base, when its tip is on the target branch's first-parent history or was committed before the lane was created.
- **Reap and drain previews no longer write.** `reap_merged_registry_worktrees(apply=False)`, the `reap_blocked_lanes` wrapper and the `drain_branch_reclaim_queue` preview no longer enqueue branch-reclaim rows or persist the drain cursor.
- **The cross-session reap probes instead of assuming.** Its dry run now runs the apply-time guard probes read-only and reports what apply would refuse (`would_refuse`, per-item `guard_outcome`).
- **Lane provisioning symlinks no longer block reclaim.** An ignored symlink that resolves outside the worktree, such as a linked `.venv`, now counts as regenerable.

## [0.3.9] — 2026-09-21

### Changed
- Requires workbay-protocol 0.3.2, whose tool-serving index now lists this package's `lane_dag` tool.

## [0.3.8] — 2026-09-20

### Added
- **Lane-terminal branch disposition.** New `orchestration/lane_terminal_dispose.py` introduces a `BranchDisposition` taxonomy and an enqueue-only disposer: a lane that reaches a terminal state is classified and queued for the branch reclaimer rather than deleted inline.
- **`lane-dispose` operator CLI** with `scan`, `backfill`, and `abandon` subcommands over the disposition queue, so an unclassified or stuck terminal lane can be inspected and resolved without hand-editing state.
- **Dispatch gate and review-complete-close test coverage** for the offload pass, plus a bash 3.2 portability gate over the shipped worktree-lane shell paths.

### Changed
- **Preflight attestation threads `task_ref`** through receipt minting end to end, and a merged-negative attestation is visible again instead of being dropped on the floor.
- **A semantic manifest failure no longer quarantines sibling lanes** (`RV-MANIFEST-H-01`) — the error is scoped to the lane that produced it.
- **Review lanes no longer commit their `.review` scratch as an implementation checkpoint** (`RV-REVIEW-CHECKPOINT-H-01`).
- **Self-verify is gated on `BRIEF_ACK` and skipped entirely for review lanes**, and `remote_exec` treats an unknown self-verify capability tolerantly instead of refusing the dispatch.
- **An absent-branch lane with no recoverable evidence closes as stale** instead of wedging: the caller's integration tip is recorded as landing proof, and a parked review lane keeps its tree as review evidence.
- **The branch reclaimer only reclaims branches that already merged** — the guard is now documented and covered by tests, so "reclaimed" can never mean "deleted unmerged work".

## [0.3.7] — 2026-09-19

### Changed
- Lane lifecycle contracts are frozen and given JSON codecs; `lane_manifest` gains `repair_manifest` and `missing_ok` retirement, owned-path backfill accepts doubles, and an invalid present `integration_branch` returns a typed refusal instead of being coerced.
- Post-merge reaping uses the tolerant retirement mode in the production path, closes lanes merged into the registered integration branch, and forwards `task_ref` through census and post-merge.
- Capability receipts hash the concrete `auto`/`inherit` effort token, so preflight, execute and `worker_daemon_ctl` agree on a per-cycle digest; `remint_capability_receipt` fails closed as `receipt_expired` on expired or partial write gates under a single lock, and never stores a transport verdict stronger than the locked current record.
- Dispatch refusals are typed rather than silent: a no-op `test_cmd`, a dirty worktree (now naming the dirty count), and `run_offload_pass` all return `dispatch_refused`, and `remote_exec` reports wall-clock expiry.

## [0.3.6] — 2026-09-18

### Changed
- Lane-check types a missing Ruff or mypy module as `system_error` with cause `unresolvable_style_module` instead of a behavioral `failed` or advisory style debt; style-chain fixtures no longer depend on host tool installs.

### Fixed
- Worker-daemon checkpoint writes preserve prior handoff failure/refusal states, and same-file baseline overlap refuses the checkpoint instead of mixing pre-dispatch edits into the salvage commit.
- grok-cli now passes the resolved lane `test_cmd` into sandbox `provision_env` and raises `SecureSandboxError` on `provision_failed_*` so grok never launches against an unprovisioned environment.
- Package-imported `lane_exec` binds sibling modules through the package (not a second `sys.path` copy) and restores the handoff runtime after reading the lane-row `test_cmd`.

## [0.3.5] — 2026-09-18

### Changed
- Capability receipts: per-lane attestation records so concurrent mints no longer stale each other; omitted codex-remote speed hashes canonically; stale receipts remint once at dispatch; same-pass remint keeps mint, bind and live-probe in one chain.
- Merge-gate tests are selected from the integration delta and wired into lane-check; hidden shell separators fail safe; the row's direct runner argv is kept.
- Lane-row `test_cmd` must pass `classify_remote_test_cmd` before dispatch; remote environment denylist replaced by provenance classes; `remote-gate.env` is literal KEY=VALUE data.
- Reaping: cross-session reap CAS-closes against the row's recorded base; post-merge reap retires merged-lane owned_paths; sibling scan skips the live primary.
- Daemon: replay-lock descriptor leak closed and handoff subprocesses bounded; mid-probe SIGTERM is a typed operator stop; first-turn degenerate model exits are non-latching per lane.
- Corrupt remote debug logs fail closed for every backend; review lanes pin the original subject tip so branch-as-tip retries no longer diff the previous payload into itself.
- Typed refusals: exit-3 invalid salvage patches, worktree-local pre-spawn attestation refusals, schema refusals keep string blockers whole; tolerant review harvest turns HIGH/MEDIUM blockers into findings.

## [0.3.4] — 2026-09-16

### Changed
- Capability receipts are enforced before every remote attempt; preflight receipts persist observed probe evidence, and admission fail-closes on model-scoped configuration latches.
- Dispatch breaker: half-open trials land correctly, admission-defer streaks no longer leak, and daemon configuration digest drift is rejected.
- Cross-session lane reaping (`lane-reap --cross-session`, daemon N-tick cadence) reclaims preserved, clean, unowned lanes with one under-claim guard and degraded reporting for failed passes.
- Review lanes: `review_subject` is derived and pinned at provisioning, review output preservation fail-closes, and finding-id collisions are re-keyed instead of dropped.
- grok-remote one-turn placeholder and empty-details stub exits now classify as typed failures instead of success.
- Terminal events without launch receipts are born complete, so redispatch no longer deadlocks on operator recovery.
- Salvage and rescue: retained-attempt rescue before redispatch, nonce-bound root-confined rescue evidence, harvest reserve, and host timeout refusal.
- Codex lanes default to a bounded 1800-second wall clock; lane-gate Git probes are bounded and identity-checked; force stop is fenced to verified descendant identities.
- Context packets fall back cleanly when the codemap index is missing, and prior-art injection is wired into lane briefs.
- Added the `WORKBAY_TEST_TIER` pytest plugin for deterministic fast/e2e test tiering.

## [0.3.3] — 2026-09-13

### Changed
- Remote preflight uses a READY/GRANT transport: stdin carries only the one-shot grant, the caller's deadline is carried through host bootstrap, a term-resistant model is killed at the deadline, and remote clock skew no longer refuses a valid probe.
- Probe cleanup binds each probe to its producer before it acts, and closes a race between cleanup and a concurrent rematerialize.
- Remote sandbox reaping and worker-daemon control are now their own modules (`remote_sandbox_reap`, `worker_daemon_ctl`).
- Lane routing fields are written as one tuple and roll back together if the SQL write fails.

### Known issues
- Finding G1C-01 (high) is still open.

## [0.3.2] — 2026-09-11

### Changed
- Structured-turn subprocess exit is now bounded, so a worker that overruns its body timeout cannot hold the wave open at interpreter exit.
- Probe reaping verifies process identity before signalling and no longer re-looks-up a pid in a way that defeated the escalation to SIGKILL.
- Lane-attribution reaping and preflight-drill coverage added.
- Census git failures preserve DAG provenance instead of dropping it.

## [0.3.1] — 2026-09-11

### Fixed
- Shipped payload changes since 0.3.0 cover the API, lane management, remote execution adapter, budget-floor, dispatch-breaker, offload-pass, offload-preflight, and wave-dispatch modules.

## [0.3.0] — 2026-09-10

### Added
- Lane orchestration now exposes bounded rescue, reclaim, and reaping operations with validated routing metadata and typed refusal outcomes, so callers can distinguish admitted work from deferred or unsafe cleanup.

### Changed
- Reaping now scans beyond permanently ambiguous rows under a progress-based batch budget, admits guarded cleanup of eligible terminal-lane worktrees, and classifies generated ignored content from bounded provisioning evidence.
- Terminal lane closeability is distinct from worktree reclaim eligibility; merged, closed, and closed-stale rows can shed landed worktrees without a second lifecycle transition, while archived rows remain excluded.

### Fixed
- Blocked-lane scans tolerate a missing decisions ledger and report typed cursor-persistence degradation while preserving other database errors.
- Blocked-lane sweeps resume budget-deferred rows before fresh priorities so repeated previews and CAS refusals cannot starve later eligible rows.
- Generated-content reclaim coverage supplies the required bootstrap ledger configs array while retaining ignored-secret safety assertions.
- Merged-registry sweeps persist and count typed checked-out-branch refusals without creating positive branch-reclaim candidates.
- Readable `.git` symlinks now resolve for collector roots and neighboring checkouts, preserving repository affinity and admission.
- Gitdir and commondir paths containing NUL now report unknown occupancy and refuse admission, preventing CR/LF-before-NUL paths from resolving to an unrelated repository (RVSIBA11-M-01).
- Surviving private gitdirs with missing common-directory metadata now make occupancy unknown unless standalone repository structure is valid.
- Every rejected sibling metadata parse now reports unknown occupancy and refuses admission at any ceiling.
- Worktree stock fails admission closed on oversized sibling common-directory metadata, resolves directory-form private gitdirs through their common directory, and accepts filesystem-byte paths and Git-compatible detached HEAD trailing whitespace (RVSIBA6-M-01 through RVSIBA6-M-04).
- Worktree stock accepts chained symbolic HEADs and validates bounded common-directory metadata before HEADs, without launching Git for sibling HEAD validation (RVSIBA5-M-01, RVSIBA5-M-02).
- Worktree stock counts genuine unregistered siblings with Git-created symbolic HEADs or readable common-directory symlinks, preserving admission accounting for relocated private gitdirs (RVSIBA4-M-01, RVSIBA4-M-02).
- Worktree stock resolves the collector's actual Git common directory, so relocated private gitdirs and symlinked worktree administration directories preserve sibling counts.

### Fixed
- Worktree stock sibling affinity now uses the checkout's resolved git common directory instead of a directory-name prefix, so an unrelated neighbour that shares a name prefix is not counted and a genuine worktree under a different name is.
- Worktree stock requires readable, valid HEAD metadata for existing private git directories and preserves Git's common-directory path semantics, so malformed sibling metadata cannot inflate stock or crash the scan.

### Fixed
- Updated the remote Codex CLI pin to 0.153.4.

## [0.2.25] — 2026-09-03

### Changed
- Raised the `mcp-workbay-handoff` floor to 0.2.27.

## [0.2.24] — 2026-09-03

### Added
- Declared-capability remote test-command classifier: structural command containment, a per-repository runner-declaration contract, and the two-gate grammar.
- Capability-matrix coverage, with graceful degradation when a backend does not declare a capability.

### Changed
- Remote test-command input gates admit HTTP(S) URL values on runner-selecting wrapper options, refuse `file:` URLs, and keep `python -m` module approval to the built-in runner set.
- Worktree stock probes bootstrap a cold runtime before counting, so a cold worktree is no longer misread as unstocked.

### Fixed
- Remote refusals name the backend that actually refused.
- Two remote test-runner trust-boundary bypasses are refused: attached-connector command forms (`&&`, leading-attached), and `PATH=` / `env PATH=` rebinding plus the `uv --python` selector.

### Known limitation
- The loader-override family (`PYTHONPATH=`, `LD_PRELOAD`, `DYLD_INSERT_LIBRARIES`) is still admitted by the remote test-command guard, which is a PATH-specific denylist rather than a trusted-loader boundary.

## [0.2.23] — 2026-09-02

### Changed
- Live admission can no longer allow without the stock gate (FIXADM-H-01); it now refuses with `namespace_unusable` instead of silently admitting.
- Merged-registry reap enqueues an authorized branch-reclaim candidate, and the branch-reclaim scan admits the post-teardown absent-and-free state, so a branch whose worktree is already gone stays reclaimable.
- Absent-branch with no landing evidence is now a tagged terminal state rather than an indefinite ambiguous row.
- Landing writes a durable integration receipt; no-ff merges whose tree is unchanged are refused (NOFFLANDING-B-01), and declined no-ff topology is named separately from an intake failure.
- Uncontained post-merge rows split into named content-landed classes instead of one undifferentiated bucket.
- Lane listings always state a named collection with a count.
- Findings persist publishes only ids covered by a claimed-ok receipt.

### Added
- Worker handoff recovery adds `manage_worker action="retry_handoff"`, the `api.worker_retry_handoff` entry point, and `lane-report --delivery-id` for stable exactly-once report claims across retries.

### Changed
- Malformed (non-list) and whitespace-only worker test evidence is now rejected with a worker end-state violation, so those reports no longer earn a slice closure.
- The `mcp-workbay-handoff` dependency floor is now `>=0.2.23,<0.3.0` because the orchestrator report INSERT requires schema 37's `delivery_id` column.

### Fixed
- Failed offload-pass prior-art lookup is wall-clock bounded and runs after the bare failure is persisted, so a hung embedding provider cannot leave the pass unpublished.
- Review structured output now satisfies strict schema rules, treats nullable clean parse status as harvestable, and validates every object node before dispatch.
- Exit-4 host salvage now applies only to execute/build product: a findings-only review turn no longer stages sandbox hunks onto the operator worktree.

## [0.2.21] — 2026-08-24

### Changed
- Offload timeout caps now have a single source of truth (`orchestration/offload_timeout_ssot.py`); `resolve_adapter_timeout_cap` reads the profile table for every backend and the cursor-only bypass is gone.
- `review_runner` salvages a review whose output cannot be parsed instead of dropping it, and no longer records findings from a degraded parse.
- `lanes` was split into `lanes_support`; the import-acyclicity guard resolves every relative and absolute import spelling.
- Plan-cursor updates are compare-and-set guarded; revival from an expired cursor keeps the reaper note as provenance.
- Restored reviewer and worker-gate pins (measured 20260727 snapshots, live off-box rank pin) and removed dead code from the registry split.

## [0.2.20] — 2026-08-23

### Added
- `AuthPort` credential ports declared on off-box backend rows; remote auth probes (status argv, transport-vs-credential states) are rendered from the declared port.
- `0xalpha-remote` backend row with a key-info credential probe, invocation recipe, offload profile, and lane `spend_bound`; only advertised efforts are shipped.
- Budget alert at the preflight seam, wired into the spawn edge; backend telemetry pin.

### Fixed
- codex-remote `status_argv`, narrowed `AuthPort.env_file` typing, hardened key-info probe with a pre-source health check and finite output.

## [0.2.19] — 2026-08-22

### Added
- **Doctor `mcp_protocol` facet.** Orchestrator `doctor` reports the same `{ok, sdk_version, latest_protocol_version, fastmcp_version, declared_fastmcp, note?}` shape as handoff.

### Fixed
- **Own-package fastmcp pin drift now surfaces in the doctor facet (CL0816-MCPSPEC-R3REV-claude-03).** `run_doctor` forwarded handoff's `mcp_protocol` facet verbatim; it never read orchestrator's own declared `fastmcp` pin, so a pin drift between the two packages' `pyproject.toml` files went undetected.
- **Doctor facet tests no longer only exercise self-injected values (round-3 claude-06).** Every prior test in `test_doctor_mcp_protocol_facet.py` monkeypatched `importlib.metadata.requires` to return the exact pyproject string it then asserted against, and the checkout-walk fallback was only ever exercised by patching it to `None`.

## [0.2.18] — 2026-08-17

### Added
- `REMOTE_OFFLOAD_BACKENDS` is derived from `dispatchable_off_box`, and `codex-remote` and `cursor-remote` are registered as offload profiles.
- Curated `cursor-remote` model allow-list covering kimi-k3 and grok-4.6, plus per-profile adapter-timeout ceilings.

### Fixed
- Remote-lane `token_usage` is populated from the agent debug log; harvested counts are bounded and harvest misses are observable rather than silent.
- Token harvest: a recoverable tail record is no longer discarded, `modelCalls` is pinned as the cumulative-usage discriminator, and the harvested record is legible to the promoter and hardened against an untrusted log.
- Lane sandbox quarantine: the hook-helper surface is quarantined, the harvest sanitizer is tightened, each lane gets distinct `writable_roots`, and the hunk latch no longer accepts a folded `.git` path.
- `.git` is allowed again for codex lanes, and the retired grok pin moves to 4.6.

## [0.2.17] — 2026-08-10

### Fixed
- **Exit-8 envelope honesty.** When a remote apply failed, the stderr that explained why did not reach the consumer.
- **Exit-3 stderr reaches `blockers[0]`.** The same class of defect on the apply-blocked path: the diagnosis existed and was dropped before the consumer.
- **Single-owner stop-reason registry with a fail-closed reject arm.** Worker stop reasons were spelled in several places; there is now one owner, pinned by import identity, and an unknown reason is rejected rather than silently admitted.
- **Dual-axis engine outcome.** A lane's *work* status and its *ceremony* status are now separate fields (`work_status` / `ceremony_status`, plus `ceremony_failed`), so a lane that did the work but failed a wrap-up step no longer reads as a failed lane.
- **Strict `.draining` claim grammar and `.checkpoint` sidecar liveness.** A leading-zero pid in a claim file could reach `os.kill`; the grammar now refuses it.
- **Lane `test_cmd` convergence routes through the shared connection factory.** `_converge_stored_lane_test_cmd` no longer opens its own bare `sqlite3` connection.
- **The extracted `remote_agent` fragments are runnable standalone**, and the VM/host phase-timing envelope reports two-sided completeness bounds rather than a single optimistic number.

### Migration
- Consumers reading a lane's outcome should read `work_status` and `ceremony_status`.

## [0.2.16] — 2026-08-02

### Added
- **Lane results spool durably under `.task-state`**, so a pass result survives a harness restart instead of living only in the returned payload.

### Fixed
- **`harvest_verdict` is honest about a failed harvest.** It is now gated on `review_product_harvest`, so a review lane that produced no parseable findings block reports that rather than reading as a clean pass.
- **Commit-subject byline screen: credit escapes closed.** A long series of bypasses in the authorship-trailer screen — wrapped and type-prefixed trailer objects, hyphen-prefixed `verb-By` forms, mid-line bare-object credit, trailing adjuncts and compound modifiers — no longer slip past the scan.

## [0.2.15] — 2026-07-28

### Fixed
- **`worktree-lane` no longer lets CLI stderr corrupt the JSON it parses.** `_run_cli_json` captured the command with `2>&1`, so any diagnostic line the CLI wrote to stderr was prepended to the payload, and the validator swallowed the resulting parse error as a success.
- A missing lane manifest no longer aborts the whole daemon cycle.
- The exit-75 producer enumerator no longer counts `exit 75` occurring inside a quoted shell string, which had misread two admission-refusal `exit 2` sites as unmapped exit-75 producers.

## [0.2.14] — 2026-07-28

### Added
- **Plan decomposition and wave scheduling.** `plan_decomposer` turns a plan into lanes; `lane_ready_set` computes the critical path over the resulting dependency graph; a flock-backed `conflict_gate` colours conflict edges so file-overlapping lanes cannot be dispatched into the same wave.
- **`self_verify_outcome` on the offload path.** The remote script stamps a real self-verify outcome enum onto `raw_payload` and the engine consumes it, replacing inference from exit codes.

### Changed
- **The codemap freshness gate now claims only what it measured.** Prior wording asserted agreement it had not established.
- Adapter timeouts reject non-positive and non-integral values, and the invariant is enforced past construction rather than only at the boundary — a remote turn can no longer be dispatched unbounded.
- `WORKBAY_DISABLE_PYTEST_PATH_GUARD` is single-sourced into the hermetic self-verify environment instead of being re-derived per call site.

### Fixed
- The package's own type gate was dead, not passing — same `python_version` / `requires-python` skew described in the `mcp-workbay-handoff` entry.

## [0.2.13] — 2026-07-22

### Added
- **`cursor-cli` execution backend.** Registers the Cursor CLI (`cursor-agent`) as a local parallel-lane dispatch target, driving the model named by `WORKBAY_CURSOR_MODEL` (default `cursor-grok-4.5-high-fast`).
- **No structured-output flag.** Unlike grok's `--json-schema` and codex's `--output-schema`, cursor has neither, so the schema rides in the prompt and the `BackendResult` is recovered by the shared prose extractor.
- **Binary-name collision.** Both the Cursor and grok CLIs install an `agent` binary with incompatible flags.
- **No turn bound.** `cursor-agent` has no `--max-turns`, so the cycle is bounded by wall-clock only, enforced by a process-group kill.

### Changed
- `offload_preflight` now resolves single-cycle bounds by the profile's declared bound **kind** (`derive_single_cycle_bounds`) rather than comparing against the `grok_derived` literal, so a backend bounded by wall-clock alone is recognised as governed instead of being refused as an ungoverned pass.
- **New capability `supports_adapter_timeout_bounds` + predicate `backend_derives_cycle_bounds`.** `supports_token_budget_cycle_bounds` was overloaded: it meant both "derive cycle bounds" and "construct with grok ctor kwargs".
- **Breaking (S1 semantics):** `WORKBAY_OFFLOAD_SEMANTIC_REINJECTION=1` no longer loads the in-process embedding model in `lane_prompt` / `slice_brief_packet`.
- Lane-prep footprint telemetry attribution field renamed to `offload_semantic_reinjection_flag` (records the env flag, not reinjection success).
- `list_turn_metrics` default listing excludes `phase='lane_prep'` rows; pass `phase='lane_prep'` to inspect prep telemetry.

### Added
- `record_turn_metric(..., replace_prior_same_phase=True)` deletes prior same-phase rows for the lane in the same connection/transaction as the insert, giving per-lane latest-wins prep telemetry with no DELETE/INSERT race.

## [0.2.12] — 2026-07-17

### Fixed
- Remote offload transport: `stdin=DEVNULL` on the remote runner so step-1 `git push` no longer inherits the never-EOF MCP stdio pipe and hangs (0149).
- Offload pass: stop the `ARTIFACT_INDEXED` log emit double-binding `lane_id`, which crashed the whole pass (`TypeError`) when a large review `details` was compressed to an artifact.

### Changed
- Host-memory admission: add a fully off-box `COST_REMOTE` cost class.

## [0.2.11] — 2026-07-16

### Added
- `grok-remote` backend: runs each grok worker turn in a hardened, history-stripped sandbox on the remote gate VM via `scripts/remote_agent.sh`, returning the work as a patch committed locally under the engine identity.

### Changed
- Grok cycle-governance sites are capability-gated (`backend_supports_token_budget_cycle_bounds`) instead of naming `grok-cli` literally; `remote_agent.sh` knob precedence is env-over-config-file for every `WORKBAY_*` knob.

## [0.2.10] — 2026-07-14

### Fixed
- Host-memory admission: `derive_width` now applies a **per-class OS reserve** instead of subtracting the full heavy `os_reserve_gib` for every cost class.

## [0.2.9] — 2026-07-14

### Changed
- Secure grok offload: grok now runs inside a shallow, history-stripped clone of the lane worktree (no git history to bundle), fail-closed and re-verified after the worker's turn, so an offloaded grok worker cannot export the repository's full object database; commits are replayed onto the lane branch.
- Host-memory admission gained a remote-API cost class (small-local-footprint CLI-driver backends) with its own elastic width, threaded through the preflight and worker-slot gates; the policy echo now flags the `WORKBAY_HOSTGOV_DISABLE` kill switch; the standalone probe accepts the new class.
- Lane hygiene: a reaper closes lanes orphaned by task archival (present in the archive, absent from live state), and reports when a sweep is truncated by its batch cap.

## [0.2.8] — 2026-07-13

### Changed
- Host-memory admission governance: `host_resources` probe + policy loader, admission gates on `offload_preflight` / worker-start / `run_offload_pass`, global heavy-suite bulkhead, pre-turn re-check park, post-crash breaker, admission telemetry, and the `workbay-hostgov` CLI.
- Engine self-integrity: new `server_stale_restart_required` typed outcome when the pass engine's on-disk source vanished since import (concurrent env flip) instead of crashing later.
- Close-time per-package smoke at slice closure; `backend_transient` fault classification on the error outcome payload.

## [0.2.7] — 2026-07-12

### Changed
- Offload guardrails (0127): `dispatch_lane_work` enforces a single-active-brief invariant (supersedes prior open dispatch briefs); a no-brief re-dispatch naming an open brief returns `continuation_armed` instead of a bare `params_only`.
- Engine self-integrity: per-pass source-integrity check refuses with typed `server_stale_restart_required` when the engine's own on-disk source vanished since import.
- Close-time package smoke: run each touched package's test dir at slice close (wall-clock-capped, degrades to `smoke_skipped_too_slow`) so a slice that breaks its own package fails at closure, not the merge gate.
- Preflight worktree-env readiness probe + pointer-drift co-signal; hermetic `build_lane_test_cmd` builder and brief-hygiene warnings (unscoped full-suite / full-rebaseline).

## [0.2.6] — 2026-07-11

### Changed
- Version bump for the coordinated release; no tool contract or field-shape changes.

## [0.2.5] — 2026-07-10

### Changed
- Grok session-token observability: session-token reader, per-turn context-delta token persistence, and a usage-source SSOT for the token summary.
- Grok-4.5 model pins with composer-attestation gating (green → handoff_ready).
- Offload orchestration hardening: typed-outcome fidelity, env-hygiene + model-pin verifier, and lane-branch payload-rules freshness preflight.
- Hybrid slice-brief packet (semantic + codemap structural) and blocked-lane aging.

## [0.2.4] — 2026-07-08

### Changed
- Grok offload review topology: two-tier review flow, per-slice dispatch guard, and malformed-handoff salvage.

## [0.2.3] — 2026-07-08

### Changed
- Offload worker self-verify gate, Composer quarantine, and max-turns checkpoint.
- Inject the semantic-reinjection packet into `lane_prompt` worker prompts and persist the reinjection cache across `lane_prompt` subprocesses.

## [0.2.2] — 2026-07-07

### Changed
- Capability-aware offload token governance: preflight now emits a token-governance decision and refuses silent caps.
- Offload dispatch/worker composition hardening: outcome honesty (`needs_guidance`, timeout contract, dry-run/enum), lane-message durability, and `dispatch_id` idempotency.
- Flush the exclude append before releasing the flock.

## [0.2.1] — 2026-07-04

### Changed
- Add cross-harness `/offload` dispatch support for explicit `--agent` and `--effort` selection, including codex-subagent profiles, token-budget preflight, reviewer pins, and preferred-model manifest handling.

### Added
- **Lane-data CLI subcommands.** `mcp-workbay-orchestrator` now exposes bash-callable `lane-upsert`, `lane-list`, `lane-activity`, `lane-message{,-list,-update}`, and `lane-report{,-list}` adapters over `lanes.py`.

### Changed
- Harness launch via `mcp_launch.py` shim; session serve uses workspace `.venv` or bootstrap `uv tool` binary — no per-session PyPI/`uvx` resolve.

## [0.2.0] — 2026-06-26

### Changed
- Projection-spool durability hardening: bounded/idempotent replay, flock-serialized drain, poison-entry dead-lettering past the retry budget, and breaker trips on signal-killed handoff CLI.

## [0.1.0] — 2026-06-22

### Changed
- First release under the WorkBay name; the version line was reset to `0.1.0` for the new PyPI project (greenfield, single-maintainer).

## [0.8.0] — 2026-06-19

### Added
- `workbay_orchestrator_mcp.orchestration.ace_reflect` owns ACE parser/apply, journal recovery, dry-run, and advisory curation helpers.
- Public CLI subcommands: `ace-reflect`, `ace-curation-report`, `ace-metrics`, and `ace-trends`.

### Changed
- `ace-metrics` requires repeatable `--playbook-file` declarations and shares the orchestrator playbook parser with reflection.

## [0.7.0] — 2026-06-11

### Changed
- Bump member pins to the 0.1.24 stack (protocol 0.3.0, handoff 0.13.0); raise the `[bridge]` extra floor to `workbay-codex-bridge>=0.2.0,<0.3.0` so the managed uvx pin resolves the current bridge wheel.

## [0.6.6] — 2026-06-10

### Changed
- Build: migrate sdist build backend setuptools→hatchling with at-build privacy scrub (sdist-privacy sweep).

## [0.6.5] — 2026-06-08

### Changed
- Privacy: internal project ids scrubbed from shipped source.

## [0.6.4] — 2026-06-07

### Changed
- Payload drift since 0.3.15 (landed main commits); no consumer-facing API change in this bump.

## [0.6.3] — 2026-06-07

### Changed
- Re-cut of the unpublished 0.6.2: dependency floors moved to `workbay-protocol>=0.2.4`, `mcp-workbay-handoff>=0.12.6`.

## [0.6.2] — 2026-06-07

### Changed
- Dependency floors raised: `workbay-protocol>=0.2.3`, `mcp-workbay-handoff>=0.12.5` (grok harness parity release).

## [0.6.1] — 2026-06-06

### Changed
- `run_structured_turn` kind-branched dispatch: in-process backends route via the adapter runner seam (verbatim schema pass-through, single timeout layer, recursion guard); `probe_availability` annotates downstream prerequisites and `list_available_backends` passes them through.

## [0.6.0] — 2026-06-04

### Changed
- **Breaking default:** `list_available_backends` now probes live availability by default (`probe=true`), so MCP callers and skills can distinguish "declared" from "actually reachable" before dispatching.
- Dependency floor: `workbay-protocol>=0.2.0`.

## [0.5.2] — 2026-06-03

### Changed
- Payload drift since 0.3.15 (landed main commits); no consumer-facing API change in this bump.

### Added
- **Probed availability for `list_available_backends`.** The tool now accepts an optional `probe: bool = True` argument (CLI: `list-backends --probe`).
- **Optional `bridge` extra.** `workbay-codex-bridge` is now an installable optional-dependency (`mcp-workbay-orchestrator[bridge]`), resolved locally from the sibling source.

## [0.5.1] — 2026-06-01

### Changed
- **Drop the stale `"duplicate altcontext"` orchestrator-guidance string.** Final cleanup of the purged legacy `altcontext-*` naming so generated guidance no longer references a name that no longer exists.

## [0.5.0] — 2026-05-30

### Changed
- **MCP server identity cutover — `workbay-orchestrator-mcp` → `workbay-orchestrator-mcp` (Slice B).** Canonical registered server name updated; bootstrap collapses any stale duplicate registration to the single canonical name.
- **Doc paths resolve through `workbay_protocol` (Slice D).** `api` now imports `HARNESS_CONTRACT_RELPATH` and `INSTRUCTIONS_RELPATH` from `workbay-protocol` (>=0.1.6), reading from the renamed `docs/workbay/` mirror.

### Notes
- Coordinated rebrand release with `workbay-protocol` 0.1.6, `mcp-workbay-handoff` 0.12.0, and `workbay-bootstrap` 0.6.0.

## [0.4.7] — 2026-05-13

### Changed
- **`evaluate_review_ready` trusts `current_task_sync.is_violation` explicitly.** Removed the `not current_task_in_sync` fallback that silently re-introduced `CURRENT_TASK.json is out of sync with handoff state` as a hard blocking reason whenever an older `mcp-workbay-handoff` envelope omitted the `is_violation` key.

## [0.4.6] — 2026-05-11

### Changed
- **Track `mcp-workbay-handoff` 0.11.2 contextmanager change**: the local re-exporter `lanes._get_db_connection` now declares its return type as `AbstractContextManager[sqlite3.Connection]` to match the upstream factory, which is now a generator-based context manager that closes the underlying connection on exit.

## [0.4.5] — 2026-05-10

### Changed
- **Bump `mcp-workbay-handoff` floor to `>=0.11.0,<0.12.0`** to pick up the multi-active dashboard fixes (projection, malformed import-payload rejection, target_branch/worktree_path/plan_path preservation) and the compaction env-var namespace consolidation.

## [0.4.4] — 2026-05-08

### Changed
- Bump `mcp-workbay-handoff` floor to `>=0.10.0,<0.11.0` so the orchestrator picks up side-effect-free preflight validators, dashboard fragment renderer in the production render path, write-contract registry exposed via `limits.write.tools` + `validate_write` tool, and the `mcp_agent_handoff` distribution- name alias.

## [0.4.3] — 2026-05-08

### Changed
- Refresh bundled `_assets/rules/branch-review-guide.md` asset to include the revision-history guidance block.

## [0.4.2] — 2026-05-07

### Changed
- Bump `mcp-workbay-handoff` floor to `>=0.9.0,<0.10.0` so the orchestrator picks up commit-backed review-finding reconciliation and the working-tree integrity helpers.
- `lane_exec` prefers bash for lane preflight invocations.

## [0.4.1] — 2026-05-04

### Changed
- Bump `mcp-workbay-handoff` floor to `>=0.8.0,<0.9.0` so the orchestrator picks up the new `plan_resolve` / `plan_cli` surface for plan-path resolution.
- Identity-response baseline rebaselined (1159 → 1551 bytes) after the docs reorganization.

## [0.4.0] — 2026-05-02

### Breaking
- **Minimum Python is now 3.12.** `requires-python` is bumped from `>=3.11` to `>=3.12`, mirroring the same bump in the sibling `mcp-workbay-handoff` package.

### Changed
- **Sibling dependency repinned to `mcp-workbay-handoff>=0.7.0,<0.8.0`.** Tracks the 0.7.0 release of `mcp-workbay-handoff`, which carries the matching `requires-python` floor.

## [0.2.0] — 2026-04-26

### Breaking
- **Distribution published as `mcp-workbay-orchestrator`.** An earlier PyPI name was squatted by an unrelated party; the canonical name aligns with the binary name (`mcp-workbay-orchestrator`) and the sibling `mcp-workbay-handoff`.

### Changed
- Sibling dependency repinned: the previous `workbay-handoff-mcp @ git+ssh://...@v0.4.3` line is replaced with `mcp-workbay-handoff>=0.5.0,<0.6.0` from PyPI.

## [0.1.4] — 2026-04-24

### Breaking
- **Console script is `mcp-workbay-orchestrator`**, matching the `mcp-*` prefix naming convention shared with sibling MCP servers (`mcp-workbay-handoff`, etc.).

### Changed
- `mcp-workbay-handoff` dependency advanced from `v0.4.2` to `v0.4.3` to pick up the paired console-script name (`mcp-workbay-handoff`).
- `run_doctor` and `run_tools_snapshot` now return `{"server": "mcp-workbay-orchestrator"}` to match the new CLI name.
- `argparse` `prog=` and the `doctor` fallback default were updated to `mcp-workbay-orchestrator`.

### Migration
- Update the `command` field wherever the server is launched:
- Consumers parsing the `server` field of `doctor` / `tools-snapshot` output should expect `mcp-workbay-orchestrator` instead of `workbay-orchestrator-mcp`.

## [0.1.1] — 2026-04-22

### Added
- `SliceReviewPacket.external_changed_files` field.

### Changed
- `workbay-handoff-mcp` dependency advanced from `v0.1.0` to `v0.4.1` to pick up the `run_doctor` soft-fail patch and align with the current published consumer install URL.

## [0.1.0 (pre-rename)] — 2026-04-19

### Added
- **Hoist Agentic System MVP packaging metadata.** `pyproject.toml` now declares a `[tool.hoisted]` table for the standalone install surface: `git+ssh://git@github.com/darce/mcp-workbay-orchestrator.git@v{version}`.
