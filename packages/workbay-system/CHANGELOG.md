# workbay-system

Condensed public changelog — internal references removed, one headline
per change. Auto-generated from the project's release notes.

## [0.4.73] — 2026-12-30

### Added
- Shared the disk space of files of 16 KB or more with the main checkout when a worktree is created on macOS with APFS and the files are identical.
- Added the targets `make wave-launch`, `wave-status`, `wave-collect` and `wave-land` to repositories that use WorkBay, where `wave-launch` needs `WAVE_ARGS` with `--manifest`, `--remote` and `--launcher`, the absolute path of a launcher on the build host.
- Let `CODEBASE_MEMORY_MCP` name the program that the launcher of the code graph server starts.

### Changed
- Made `make wb VERB=ship` land a branch with a merge commit when the integration branch has moved on, unless `WB_ARGS="--merge-strategy ff-only"` or `WB_SHIP_MERGE_STRATEGY=ff-only` asks for the earlier refusal.
- Made the instructions for branch reviews, parallel reviews, handoffs and lane briefs name the fields and commands that agents got wrong most often.
- Raised the time limits of the guard hooks, so a busy computer no longer refuses a harmless command.
- Made `make wb VERB=ship` and `make task-finish` safe to repeat after a time-out or after the worktree has already been removed.
- Synchronized `remote_agent.sh` boundary runtime (`0.3.76`) with `mcp-workbay-orchestrator` and the `workbay-protocol>=0.3.46` floor for WorkBay `v0.2.11`.

### Fixed
- Reported the final check of a remote job as not run instead of as failed when it could not start.
- Made `make vm-reap` work in consumer repositories, gave it a real time limit, and let it fail when it could not judge anything.
- Kept the clean-up of the build host going when `/tmp` holds very many files, and released sandboxes that were held only by processes that had already ended.
- Put `uv.lock` back when `remote_agent.sh` is cancelled, and created sandboxes on the build host with fixed file permissions.
- Accepted the branches of a wave in the push guard only when they are pushed to the configured build host.

## [0.4.72] — 2026-12-25

### Added
- Added `make task-start BASE=<ref>`, which starts the task branch at a named branch, tag or commit instead of the current commit of the primary checkout.
- Admitted the goals `review-stage`, `review-harvest`, `review-adjudicate`, `merge-gate` and `handoff-close-check`, with their documented arguments only, in the shell guard for remote-only testing.

### Changed
- Shortened the start of every hook that runs under the project's own `.venv` from about 173 to about 48 milliseconds.
- Raised the outer time limit of the guard hooks that must not fail open from 5 to 30 seconds for Claude Code, Codex and VS Code.
- Failed the close check when the state-machine audit finds composition errors.
- Synchronized `remote_agent.sh` boundary runtime (`0.3.75`) with `mcp-workbay-orchestrator` and the `workbay-protocol>=0.3.46` floor for WorkBay `v0.2.10`.

### Fixed
- Stopped the write guards from walking ignored folders: they ask Git for the protected files and walk a folder only when Git cannot list it.
- Repaired the hook launcher: it recognizes its warm cache again, gives a slow interpreter check 2 seconds instead of 1, and gives up after at most 4 seconds of hanging checks.
- Answered the active-task check from one ledger read, without a second process.
- Kept the host clean-up away from folders that contain a held checkout or lie inside one.
- Continued the host clean-up with the other roots when one root is damaged or retired.
- Ignored closed and merged lanes when `remote_agent.sh` looks up the lane of a branch, so a replacement lane on the same branch is found.
- Left out processes of other users when the session heartbeat looks for live sessions.

## [0.4.71] — 2026-12-15

### Changed
- Synchronized `remote_agent.sh` boundary runtime (`0.3.74`) with `mcp-workbay-orchestrator` for WorkBay `v0.2.9`.

## [0.4.70] — 2026-12-15

### Changed
- Updated hooks and lifecycle scripts for automatic post-merge worktree reaping (including `GIT_EXEC_PATH` scrubbing, decoupled hook budgets, and pre-intent custody checks), harness-neutral permission compilation, and 6-harness state-machine registry projection.
- Updated `remote_agent.sh` to boundary runtime `0.3.73` with seekable `bash -n` preflight, detached-mode teardown hardening, explicit review routing trust derivation, and VM `/tmp` scratch reclamation.
- Synchronized `workbay-protocol>=0.3.45` dependency floor for WorkBay `v0.2.9`.

## [0.4.69] — 2026-12-11

### Changed
- Synchronized `remote_agent.sh` boundary runtime (`0.3.72`) with `mcp-workbay-orchestrator` for WorkBay `v0.2.8`.

## [0.4.68] — 2026-12-11

### Changed
- Pruned ambient skills with `disable-model-invocation` metadata and T4 ablation evals, synced `remote_agent.sh` boundary runtime to `0.3.70` with VM reclaim liveness/N3 hooks, and aligned canon scope routing.

## [0.4.67] — 2026-12-10

### Changed
- Synchronized bundled `remote_agent.sh` `_BOUNDARY_RUNTIME_VERSION=0.3.69` and raised `workbay-protocol>=0.3.43` for WorkBay v0.2.7.

## [0.4.66] — 2026-12-10

### Changed
- Updated the remote agent boundary runtime to 0.3.68 and shipped rollback-safe VM venv cache fences (`.cache-recheck-*` / `.reclaiming-venv-lane-*`), `session_infra` analysis-sandbox reclaim exemptions, and Issue #66 doctor exit-code fixes.
- Fixed consumer package-mode hook Python fallback (`_interp.py` `uv`-tool resolution) and allowlisted `ssh://` / `git+ssh://` repository URLs in `guard-bash-remote-agent-cli.py`.
- Neutralized offensive-security trigger vocabulary in `/wb-review-slice` default reviewer prompts, `review-parallel`, and `review-blocking-scope.md` for remote provider content classifiers (#78).
- Wired bounded post-merge `review_stage_reap` backlog clearing, AGY hook adapter / self-check hardening, and `update.sh` monotonic downgrade guard + locking (#67).

## [0.4.65] — 2026-12-07

### Changed
- Updated the remote agent boundary runtime to 0.3.67, with major-version wire negotiation and version-keyed environment caching.
- Made the archived-plan checklist guard fail open with bounded timeouts when the handoff command is unavailable.
- Removed blocking local threat-model ceremony, added a four-condition fast path, and aligned plan completion with on-main classification.
- Batched post-merge ref checks and added threat-model permission policy rules.

## [0.4.64] - 2026-12-05

### Added
- Document `workbay fleet daemon`, `workbay lane inspect`, `workbay lane plan-dag`, and `workbay canon`, and update the state-machine registry.

### Changed
- Set the bundled and source `remote_agent.sh` boundary runtime to `0.3.66`.
- Prune over-budget skills, wire prose and skill lints, and hoist the structural AGY `remote_only` hook gate.

### Fixed
- Fix Bash 3.2 parsing in `remote_agent.sh` by correcting the `_reclaim_analysis_sandbox` case grammar and pairing a heredoc apostrophe.
- Correct consumer wording in `frozen-acceptance-qualification.md` and remove the internal package path from the shipped `ux-map` skill.
- Rename the duplicate `test_release_public.py` basename and align the generator round-trip assertion with the compaction payload contract.

## [0.4.63] - 2026-12-04

### Changed
- Align the remote agent boundary runtime pin with orchestrator `0.3.65`.
- Register the raw SSH shell-parser state machine for audits.

### Fixed
- Harden the fail-closed raw SSH agent CLI guard by accounting for command occurrences, allowlisting SSH options, and inspecting commands passed through standard input, shell `eval`, and wrappers.

## [0.4.62] — 2026-12-03

### Changed
- Align the bundled remote launcher with orchestrator `0.3.64` and synchronize wave stage launcher and systemd unit payloads.
- Ratchet the `close-check` state-machine audit against the merge base.

### Fixed
- Reclaim broader and orphaned codebase memory caches, including paired missed rows.

## [0.4.61] — 2026-12-03

### Added
- Add remote Linux arm64 Swift toolchain provisioning.

### Changed
- Consolidate handoff, implementation, and review workflows around `retrieve_memory` and host-side handoff ingest.
- Align the bundled remote launcher with orchestrator `0.3.63`.

### Fixed
- Restore MCP attachment for Antigravity sessions and route the update script through the `workbay` CLI.
- Cache verified Python launchers, bound hook startup checks, and defer review Python probes until needed.
- Verify installed maintenance recipes before allowing them under remote-only policy and restore the main-branch guard's shell syntax checks.
- Report ambiguous active-task selection in doctor and lifecycle projection.
- Reclaim expired unmarked VM directories while protecting held jobs, Git bundles, and detached Git objects.

## [0.4.60] — 2026-12-02

### Changed
- Add `ADR-010` documenting the A2A Phase 0 Variant B execution plane, normalize `TASK=` workflow facade validation, and sync bundled `remote_agent.sh` `_BOUNDARY_RUNTIME_VERSION=0.3.62` for WorkBay `v0.2.0`.

## [0.4.59] — 2026-12-01

### Changed
- Trim top-5 `/wb-*` skills, add negative triggers, hoist L3 rules, and update bundled `remote_agent.sh` `_BOUNDARY_RUNTIME_VERSION` pin to `0.3.61`.

## [0.4.58] — 2026-11-30

### Changed
- Sync boundary runtime pin (`0.3.60`) in `scripts/remote_agent.sh` and align `check_all_cache.py` with `.workbay/cache` (`v0.1.111`).

## [0.4.57] — 2026-11-30

### Changed
- Bump `remote_agent.sh` boundary runtime pin to `0.3.59` for `v0.1.110`.

## [0.4.56] — 2026-11-30

### Fixed
- Add `"validated"` and `"gated"` to `_LIVE_LANE_STATUSES` in `check_branch_naming.py` and `slice_commit.py` (root and payload twins) to align with the 6-state live lane contract (`SMPLAN-R1-06`).
- Sync the 5 missing exact `Bash(make check-*)` rules (`check-boundary-runtime-pin`, `check-canon-drift`, `check-canon-lint`, `check-shipped-privacy`, `check-tech-debt-index`) in shipped `claude-permissions/policy.json` and pin boundary runtime `0.3.58` for WorkBay v0.1.109.

## [0.4.55] — 2026-11-30

### Fixed
- Enforce `fail_mode: closed` across all `pre_tool_use` deny guards and ensure missing or non-executable `_launch_python.sh` fails closed with exit `2` across Claude, Codex, Grok, and VS Code hook configs (`F32570`, `[SECD-05]`).
- Eliminate all root/payload hook divergences (`F32572`) and ship matching cursor-paginated `workbay_vm_reap` and boundary runtime `0.3.57` pins for WorkBay v0.1.108.

## [0.4.54] — 2026-11-30

### Fixed
- Pin the bundled remote agent to orchestrator boundary runtime 0.3.56 for WorkBay v0.1.107.
- Ship derived inert Makefile targets, freshness-aware codemap hooks, bounded launcher probes, and root/payload hook parity.

## [0.4.53] — 2026-11-27

### Fixed
- Pin the bundled remote agent to orchestrator boundary runtime 0.3.55 for WorkBay v0.1.106.

## [0.4.52] — 2026-11-27

### Fixed
- Update the bundled remote agent to use orchestrator boundary runtime 0.3.54 for WorkBay v0.1.106.

## [0.4.51] — 2026-11-27

### Fixed
- Extend VM and host scratch reclamation to cover orphaned virtual environments and stale `wbfix` and `wbscratch` trees (G16).
- Report ambiguous workspace-to-task mappings in `doctor` and show how to select the intended task explicitly (G17).

## [0.4.50] - 2026-11-27

### Changed
- Generate Antigravity MCP lazy-loading settings from the shared harness configuration.
- Run canon lint on staged changes in the shipped pre-commit hook and block only on verified blocking findings.

## [0.4.49] — 2026-11-26

### Changed
- Update both remote-agent boundary runtime pins to the WorkBay v0.1.106 orchestrator version.

## [0.4.48] — 2026-11-26

### Changed
- `hygiene105` + Wave 1 & Wave 2 tech-debt trains (`agyv105train` + `agyv105w2train`): Sync all 4 hook twins and `_agy_hook_adapter.py` root mirror, and route `guard-bash-remote-gate-routing.py` telemetry to the canonical `terminal_guard.jsonl` spool.
- Refresh the protocol development dependency floor and align the shipped remote-agent boundary pin with the WorkBay v0.1.105 orchestrator (`0.3.51`).

## [0.4.47] — 2026-11-26

### Changed
- Update portable `body.md` skills and query-only Claude permission rules with `permission_audit` `workbay_action_grant` enforcement for the universal `workbay <noun> <verb> --json` CLI.
- Refresh the protocol development dependency floor and align the shipped remote-agent boundary pin with the WorkBay v0.1.104 orchestrator (`0.3.50`).

## [0.4.46] — 2026-11-26

### Changed
- Add native Antigravity CLI (`agy`) harness adapter, `.agents/plugins.json` and `effective/agy/mcp_config.json` projection, hook adapter, and `agy-cli` harness-protocol sync.
- Include `lane-gate.mk` `src_roots` (`agyc03`) and `render_tech_debt_index.py` maintenance tooling.
- Refresh the protocol development dependency floor and align the shipped remote-agent boundary pin with the WorkBay v0.1.103 orchestrator (`0.3.49`).

## [0.4.45] — 2026-11-26

### Changed
- Add independent fresh-fetch custody verification in `workbay_vm_reclaim.py`, non-HEAD ref enumeration, and `scope_unknown` quarantine classification.
- Enforce read-only maintenance across lifecycle dispatcher paths, harden the shell payload guard against unprovable writes, scope CPU straggler admission to the live sibling set, and handle non-dict doctor plain-MCP envelopes.
- Refresh the protocol development dependency floor and align the shipped remote-agent boundary pin with the WorkBay v0.1.102 orchestrator (`0.3.48`).

## [0.4.44] — 2026-11-23

### Changed
- Refresh the protocol development dependency floor and align the shipped remote-agent boundary pin with the WorkBay v0.1.101 orchestrator.

## [0.4.43] — 2026-11-23

### Changed
- Refresh the protocol development dependency floor and align the shipped remote-agent boundary pin with the WorkBay v0.2.0 orchestrator.

## [0.4.42] — 2026-11-23

### Changed
- The bundled remote agent pins boundary runtime 0.3.45 for stamped terminal recovery.

## [0.4.41] — 2026-11-23

### Changed
- Align the shipped remote-agent boundary pin with the WorkBay v0.1.99 orchestrator.

## [0.4.40] — 2026-11-22

### Changed
- Require durable publication completion before closing a release task, and coordinate reviewed task supersession with native retirement.
- Sweep staged reviews on integration merges and recover bounded cleanup across retries.
- Record redacted remote-gate refusal details and update the boundary runtime pin.

## [0.4.39] — 2026-11-21

### Changed
- Allow scoped acceptance for frozen plan reviews with authenticated findings evidence, and pin the updated remote boundary runtime.

## [0.4.38] — 2026-11-21

### Changed
- Pin the installed remote transport to mcp-workbay-orchestrator 0.3.41.
- Route `handoff-close-check --enforce` through the native close integrity gate and propagate its enforcement result.

## [0.4.36] — 2026-11-21

### Changed
- Pin the installed remote transport to mcp-workbay-orchestrator 0.3.40.

## [0.4.35] — 2026-11-21

### Changed
- Ship the remote-job rescue verifier used by both the installed transport and VM reclaim.
- Refresh rescue proof after an upgrade or an interrupted confirmation before reclaiming a sandbox.
- Keep edit guards within their deadline by checking dirty candidates from the index and bounding task probes.

## [0.4.34] — 2026-11-20

### Fixed
- The remote boundary runtime pin follows orchestrator 0.3.38.
- Lifecycle cleanup reaps only owned, released scratch, observes linked worktree dependencies, and accounts for native roots and external volumes.
- Doctor and lifecycle readers report unavailable or unqualified native handoff evidence, and the qualification probe respects its shared budget.
- Planning custody follows accepted evidence and reuses producer plan IDs, including receipt replay across relinking.
- Remote gate routing retains oversized input refusals while allowing quoted data words.
- Studio installs retain Canvas and the handoff embeddings extra.

### Changed
- Maintenance task start uses the lifecycle guard; doctor fails on embedding backfill gaps.
- Remote execution uses a visible, stamped mode selection, and Codex configuration and trust are managed in the VM layout.
- Temporary inventory continues through bounded portable cursors.

### Added
- Doctor reports a remote workspace nested inside another Git repository as `remote_enclosing_repo` and reports unknown when Git inspection fails.
- Fleet provides bounded VM inventory, a rebuildable plan projection, and a web view that polls and ages observations.
- Task start writes a digest-stamped lane manifest.

## [0.4.33] — 2026-11-12

### Fixed
- `remote_agent.sh` keeps the boundary runtime probe's 60 s bound on a host without GNU `timeout`: stock macOS no longer refuses a present runtime as `boundary_runtime_missing error_type=probe_exit_127`, which blocked the v0.1.92 release consumer rehearsal.
- `remote_agent.sh` declares boundary runtime 0.3.37, the orchestrator version it ships with.

### Added
- The offload-remote playbook documents how `doctor` reports the VM boundary runtime and how to install the gate user's orchestrator runtime at the release tag.
- ADR-005 (consolidation-loop rules from history) and ADR-006 (one capability authority and consumer-first contract retirement).

## [0.4.31] — 2026-11-11

### Added
- An owned macOS host disk-pressure reclaimer, `scripts/host/workbay_host_reclaim.py`, installed as a per-user LaunchAgent by `scripts/host/install_host_reclaim.sh`.

### Fixed
- `remote_agent.sh` resolves host-side WorkBay imports through the declared boundary runtime.
- `remote_agent.sh` bounds the proc census identity pass and its first UID batch by the sweep deadline.
- `remote_agent.sh` validates the host-expanded review kind and the idle clock before it builds the remote body.
- `remote_agent.sh` reports a VM inventory census for `workbay fleet`.
- The doctor's host-memory probe admits on RAM pressure only and reports low swap-volume disk as a warning.

## [0.4.30] — 2026-11-11

### Fixed
- The VM reclaimer frees lane sandboxes that the reap sweep releases.
- The reclaimer works on the real VM.
- A released sandbox is reclaimed under a unit-bound release lease, with an in-run lender cascade.
- The VM-reclaim dependency census is bounded by probes and the scan budget, and it reports exhaustion distinctly.
- `remote_agent.sh` classifies provider model refusals as typed and retryable (exit 18).
- `remote_agent.sh` parses again under macOS `/bin/bash` 3.2.57: no here-document ends its command substitution early, and a guard checks every here-document inside `$(...)`.
- The standalone workbay-system runtime stays importable when it reads the ledger view, and the system readers, including `update.sh`, read through the shared view.
- Pin the boundary interpreter in `remote_agent.sh`.

### Added
- `make vm-reap` runs the writer sweep, then the reclaimer, and reads their real receipts.

## [0.4.29] — 2026-11-09

### Changed
- Align protocol floors in the atomic WorkBay v0.1.89 member tuple.

## [0.4.28] — 2026-11-09

### Changed
- Align the protocol dependency floor and reissue the system member in the WorkBay v0.1.89 public snapshot.

## [0.4.27] — 2026-11-09

- Provision present standalone Canvas sources during remote bootstrap while preserving CLI workspace separation and isolated origin checks.

### Changed
- Provision present standalone Canvas sources during native remote bootstrap while preserving the separate CLI workspace and isolated source-origin checks.

### Added
- Ship deterministic plan anchor lint, including the distinction between semantic-version strings and source anchors, and the frozen-byte planning-review subject producer.

### Changed
- Deliver the matching linked planning-review workflow with the v0.1.88 SDK family; the full 92-review reduction remains disabled.

## [0.4.25] — 2026-11-07

### Changed
- Plugins: every adapter follows the effective skill composition, patch overrides merge in one link space, lock receipts record projected base/effective digests, and the legacy and stale prunes never walk through a skill slug link, keep consumer and unreadable links, and cover the untombstoned review slug.

## [0.4.24] — 2026-11-05

### Changed
- VM reclaim: an owner-manifest allocator with pin-respecting release, reclaim of owner-released job dirs whose collected unit is gone (including read-only trees), a last-run receipt, a read-only status gauge, a free-space headroom trigger, and doctor reclaim health with sanitized VM text.

## [0.4.23] — 2026-11-03

### Changed
- Classify the canvas-check make target as a gate target in the remote-gate routing hook after canvas left the WorkBay workspace.

## [0.4.22] — 2026-11-03

### Changed
- Cache positive run-guard interpreter verdicts with a bounded probe budget, drop the unsupported PIL launcher requirement, and qualify native MCP launchers once per install.

## [0.4.21] — 2026-11-03

### Changed
- Carry forward the qualified managed hook payload in the v0.1.80 consumer stack.

## [0.4.20] — 2026-11-03

### Changed
- Deliver the matching native lifecycle and MCP launcher payloads with the qualified bootstrap stack.

## [0.4.19] — 2026-10-28

- Preserve native refusal provenance and support authenticated terminal-history materialization in remote transport.

## [0.4.18] — 2026-10-27

### Changed
- Adopt linked package-consumer worktrees through installed bootstrap commands.
- Report missing bootstrap or lifecycle surfaces with typed failures while preserving the created worktree.

## [0.4.17] — 2026-10-27

### Changed
- Preserve verified supervised user-session GPG agents when their current directory cannot be read, allowing lane cleanup to continue.
- Preserve read-only analysis custody across remote dispatch and result collection.

## [0.4.16] — 2026-10-22

### Changed
- **The packaged `close_check` and `review_ready` lifecycle handlers apply lane scope.** Only findings that hold the lane block a close.
- **The packaged review rules and skills describe review scope v2.** `review-blocking-scope.md` and `branch-review-guide.md` explain impact and origin.
- **Shell hooks share one payload adapter.** Every Bash-matched hook reads its input through `_shell_tool_payload.py`.
- **VM lane admission charges real capacity.** `lane_queue.py` charges every live lane-producer unit, including independent live-unit cap claims, in the host-reservation inventory.
- **`remote_agent.sh` encodes status values across the remote shell boundary.** Bounded status enumeration resumes from its cursor.
- **New `evidence-artifacts.md` rule.** The offload remote playbook is updated.

### Migration
- This release requires `workbay-protocol>=0.3.5,<0.4.0`.

## [0.4.15] — 2026-10-18

### Changed
- Remove internal roadmap attribution from compact-event hook test documentation while preserving coverage.

## [0.4.14] — 2026-10-16

### Added
- **The packaged `remote_agent.sh status --list` enumerates remote jobs.** It emits status rows with `job_id`, `state`, `heartbeat_age_s`, `unit_active`, `rc`, `queue_stale`, `observed_at`, `schema_version`, and `observer_error`; typed error rows carry `error`, `job_id`, `job_dir`, `file`, `detail`, `schema_version`, and `observed_at`.

### Changed
- **Packaged skills and the default `wb-review-slice` prompt route through the pinned heuristics-canon pointer.** Applicable rule IDs are cited with their names and sources.

## [0.4.13] — 2026-09-27

### Changed
- **Corrected the packaged `offload-remote-playbook.md` guidance.** It now documents that `remote_agent.sh` stages lanes under `workbay-sandbox` by default and that `WORKBAY_REMOTE_AGENT_ROOT` overrides it.

## [0.4.12] — 2026-09-27

### Added
- **Project-event replay now serializes drains and respects state revisions.** A single drainer owns each spool, `state_sync` reads its compare-and-set revision from the active identity record, and rejected rows remain available for a later replay or dead-letter drain.
- **Archive replay requires canonical not-found evidence.** Replay creates an archive only from the expected archive-not-found response and writes a tombstone to prevent a later replay from recreating an archived task.
- **The packaged `coordclaims-v1` contract describes local claim authority.** Claims are exclusive within one coordinator root; copying the root does not preserve exclusivity, and claim tokens do not fence external Git, shell, database, or remote operations.
- **The packaged `wave-executor-v1` contract describes VM-local wave execution.** Executor state lives under the repository Git directory; the executor has no SSH, push, laptop-driver, or shared-database behavior, and it does not sandbox hostile commands running as the same Unix user.

### Changed
- **Lifecycle reads consume complete paged handoff-row results.** Tasks, doctor, plan-acceptance backfill, and shared live-task/resolver reads request a large response budget, follow pages to completion, and reject changing totals, duplicate task refs, or a final count mismatch.
- **Task finish records branch identity before cleanup.** The lifecycle handler proves the task lane and records its branch tip before deleting a branch, scopes teardown exemptions to that task, and reports incomplete cleanup as retryable.
- **Remote-agent maintenance handles portable process probes and pressure.** The packaged `remote_agent.sh` tolerates Bash 3.2 empty arrays and missing `flock`, bounds process cleanup, and shortens sandbox TTL under measured VM disk pressure.
- **The packaged `remote_agent.sh` defaults its sandbox parent to `workbay-sandbox`.** It previously defaulted to `grok-sandbox`.
- **Workflow checks can run from an installed system package.** `make check-agent-workflows` resolves the installed tooling when payload scripts are absent and checks generated router output for drift.
- **The review pipeline enforces the complete landing policy.** It validates the policy fields and blocks configured HIGH-and-above findings; malformed or unavailable policy uses the stricter legacy severity set with a warning.
- **Lifecycle guidance matches the shipped tool contracts.** The packaged skills and contracts now describe landing policy, verified lane identity, and the lifecycle and review operations agents can use.

## [0.4.11] — 2026-09-23

### Changed
- **Skills document measured remote VM admission.** The offload, rescue-lane, worktree-orchestrator and worktree-worker skills now describe the measured VM gauges (`vm_pids`, `vm_memory`, `vm_memory_psi`, `vm_cpu_psi`, `vm_disk`) and the exit-75 defer that names `defer_reason: vm_measured_saturation` and its `binding_gauge`.
- **The orchestrator contract documents `manage_worktree_lane` retire.** The contract now describes the `retire` operation: one terminal lane at a time (`lane_id` and `task_ref` required), dry-run by default, and a live lane refused.
- **`max_width` is documented as a local-only cap.** The harness-protocol contract now states that `max_width` caps concurrent local heavy slots only.

### Fixed
- **Remote dispatch cleans up its transient files even without a job id.** The dispatch cleanup in `remote_agent.sh` now defaults to on and reads the job id defensively.

## [0.4.10] — 2026-09-21

### Fixed
- **A standalone `remote_agent.sh reap` could return a stale all-zero result and call it an answer.** The dispatch-local sandbox sweep added in 0.4.8 debounces itself against the `.reap-last.json` receipt so that launching a lane does not re-scan the whole agent root every time.

## [0.4.9] — 2026-09-21

### Changed
- Requires workbay-protocol 0.3.2 and mcp-workbay-handoff 0.3.6.

## [0.4.8] — 2026-09-20

### Added
- **Dispatch-local sandbox sweep** in `remote_agent.sh`, with pacing knobs and bounded reaper steps, so reclamation happens on the dispatch path under an explicit budget instead of only in a standalone `reap` run.

### Fixed
- **`_finish_job` addresses its artifacts by explicit job directory.** A completing job no longer leaks a `.lock` or a `done.json` into whatever directory the caller happened to be standing in.
- **The path form of `flock` silently accepts a descriptor operand.** `flock -n 8 …` in path form locks a file literally named `8` and returns success without ever taking the intended lock; every fd-form `flock` call site now names its own cwd so the two forms cannot be confused.
- **`remote_agent.sh` runs under bash 3.2.** Every `mapfile` call is now a `read` loop, and the portability gate covers all three shipped scripts rather than one.
- **`declare -f` no longer mangles a heredoc terminator** in the json-helper and self-verify paths: their return codes are captured with `set +e` instead of a control operator after the heredoc, which `declare -f` re-emits *after* the terminator and thereby kills the remote body.

## [0.4.7] — 2026-09-19

### Changed
- Shipped `remote_agent.sh` submits detached systemd jobs under a per-job lock, reports a tri-state status instead of collapsing every nonzero `systemctl is-active` to inactive, confirms cancellation rather than discarding `systemctl stop` failures, batches status and collect, and keeps a single terminal writer for `done.json`.
- **Remote disk pressure degrades admission rather than refusing it.** When the agent root is at or above `WORKBAY_REMOTE_AGENT_DISK_PRESSURE_PCT` (default `85`) and no `.reap-last.json` sweep receipt is present, or the last pressured sweep freed nothing, `remote_agent.sh` warns `vm_disk_pressure_reap_unattested` / `vm_disk_pressure_reap_ineffective` and proceeds.
- Host EXIT cleanup of dispatch transients is serialized with the remote submit shell under the same per-job `.jobs/<id>/.lock` (bounded 5s wait).
- The sandbox reaper reaps the full process tree before removal, honours merged markers, pressure-orders candidates, and snapshots `/proc` cwd links once per sweep instead of per candidate, removing a per-pid fork storm on Linux.
- The remote disk probe resolves its root from the remote environment.
- The post-merge hook binds on registered integration branches, and slice-commit reuses the bound workspace instead of re-deriving it.

## [0.4.6] — 2026-09-18

### Changed
- Shipped `Makefile.d/lane-gate.mk` reports a missing Ruff or mypy module as `system_error` (exit 3, cause `unresolvable_style_module`) instead of a behavioral lane failure.

## [0.4.5] — 2026-09-18

### Changed
- Closed codemap-first hook: source-query classifier and policy-aware guard wrapper ship on every generated hook surface (five harnesses); closed-mode queries refuse when the codemap reader is missing or raises.
- Hook helpers load siblings by path and propagate closed enforcement; the isolated launcher keeps its workspace anchor.
- Lane-gate preflight resolves slash-containing relative paths; merge-gate delta selection ships in the payload; `slice_commit` stored-task retarget stays in the invoking repo; `remote-gate.env` is literal KEY=VALUE data.

## [0.4.4] — 2026-09-16

### Changed
- remote_agent.sh: the lease lock path and clear-nonce now expand on the host (fixes a `set -u` regression that killed every dispatch), and the packaged twin is synced.
- Origin guard hardening and VM helper-layout fix; lane-gate Git identity checks and a bounded Git probe timeout.
- Install and review-pipeline.mk share one ownership model; review-surface ownership probes are provenance-pinned and installed review-pipeline root discovery is fixed.
- Evidence retention and TTL reaping journal a reap only when the delete succeeded; maintenance and LRU treat released slots as unoccupied.
- Token-aware test-tier classification and the `WORKBAY_TEST_TIER` pytest plugin.

## [0.4.3] — 2026-09-13

### Changed
- `slice-commit` refuses to run outside a checkout registered for the requested task.
- The overlay `remote_agent.sh` mirrors the orchestrator's preflight repair: READY/GRANT delivery with stdin reserved for the grant, a timeout watchdog set up before READY, and process-group teardown that keeps the leader alive until the KILL escalation, so children that ignore TERM are still reaped.

## [0.4.2] — 2026-09-11

### Changed
- The bundled dev-temp reclaimer now carries its repo-local `.workbay/scratch` second root and the compatibility fallback for an older installed `workbay_bootstrap`.

## [0.4.1] — 2026-09-11

### Fixed
- Shipped payload changes since 0.4.0 cover the `payload/scripts/remote_agent.sh` overlay script.

## [0.4.0] — 2026-09-10

### Changed
- The shipped overlay now reports typed remote-lane admission and reclaim outcomes while preserving lifecycle evidence across bounded cleanup, so consumer harnesses can distinguish safe reuse from local divergence.

### Fixed
- Semantic reservation preserves the original base context when retrieval is empty, unavailable, or fails; it adopts the reduced preview only when semantic lines are emitted.
- Semantic reinjection reserves an exact one-result floor so the arm is not starved by leftover-after-fixed allocation.

## [0.3.27] — 2026-09-03

### Fixed
- Guard remedies no longer name a make target the shipped payload does not provide.

### Added
- A gate that extracts every make target cited in a guard remedy and requires the surrounding tree to ship it, exercised against a known-bad target in the payload twin so its detection power is demonstrable.

## [0.3.26] — 2026-09-02

### Added
- A bash lifecycle-primitives guard refuses raw `git commit`/`branch`/`worktree` lifecycle commands and names the make primitive to use instead; it is registered across all harness adapters.

### Changed
- The lifecycle guard splits segments on the raw command string rather than shlex tokens, closing glued-semicolon, newline, and unscanned export-led fail-opens.
- `worktree_stock_ceiling` raised to 48 against measured lane concurrency, with the stock-vs-flow rationale recorded and the payload contract twin synced.
- Branch deletion is fail-closed, with real-ref regression coverage.
- `advise-worktree-cd` resolves the active task from a snapshot only on `UserPromptSubmit`, removing a per-prompt resolution cost.
- Added a bounded fail-open reclaimer for per-dispatch state.

## [0.3.25] — 2026-08-23

### Added
- CI gate verdicts are published as GitHub commit statuses (status values delivered to the remote shell as real positionals).
- Doctor renders registry-derived auth lines per backend; 0xAlpha runbook subsection and backend/auth table row.
- `provision_remote_auth.sh`: registry-derived credential-port provisioning with probe smoke; `provision_cursor_remote_auth.sh` is now a shim over it.

### Fixed
- Budget-gate spawn-edge wiring, doctor rendering and alert-path hardening from the 0208 S5 review.

## [0.3.24] — 2026-08-22

### Fixed
- **Round-4 remediation on the wb-review-slice rail** (CL0816-VRMRAIL-R3REV claude-01/02/03/04/05/06/07): fixed the branch-caused red test (a substring assertion satisfied by the renamed `/wb-auto-fix` prompt text); added a discriminating test for `check_skill_by_command_map`'s bound-skill-mismatch arm; corrected a stale `prompts/review-parallel/` pointer, an `(skill, MAKE_VAR, schema)` allowlist docstring, and a C-07 assertion that a prose field satisfied instead of the command-id field; bounded `_discover_surface_root`'s ancestor walk at the git toplevel so a stray `CLAUDE.md` above the repo cannot redirect consumer sync, and added a red test for the tombstone-`replaces`-non-live-id guard; fixed `--check-codex-router-blocks` short-circuiting past `--check` when both flags are combined; made `check_mcp_pin_parity` fail closed with a named reason instead of a vacuous pass when `--pin-source` is missing; and made an oversized source in `check_workflow_facade.py` a hard error instead of a silent `continue` (the lane named the skip on stderr; main's concurrent fix refuses it outright, which subsumes announcing it); and (CL0816-VRMRAIL-R4REV-gateint-01) added a second oversize test bound to a `prompts/**/*.md` fixture that only `check_root`'s own scan loop reaches, so a regression at that site is no longer masked by the sibling `check_skill_handoff_read_profiles` check on the same `skills/*/body.md` fixture.**

## [0.3.23] — 2026-08-17

### Added
- `uv.lock` regeneration is wired into the release bump path.

### Changed
- `packages/*/docs` is deny-by-default in the public-export classifier, with explicit allow-lists for root directories and root files.
- Root `docs/tasks/` is accepted as a planning namespace, and the mirrors follow.

### Fixed
- `find_dirty_state_files` and `find_dirty_protected_paths`: tracked-and-clean state files are skipped, `-z` bytes-mode CR paths no longer corrupt, untracked and gitignored on-disk paths are excluded, suppress flags no longer fail open, and an ignored inventory degrades to `DirtyProtectedDegraded` instead of passing.
- `workspace_enabled` fails closed and is mapping-shaped, and `dev_install_missing` is gated on `[tool.uv.workspace]`.
- uv-lock failure propagation and `FLAGS` dry-run matching in the release bump.

## [0.3.22] — 2026-08-10

### Fixed
- **Generated-render write guard.** The guard could not tell an absent generated file from a drifted one and treated both the same; absence and drift are now separate outcomes with separate remedies.
- **Shared-path worktree teardown (sweepguard).** A teardown pass could delete a worktree whose path was shared with a live peer.
- **The path guard correlates the editable origin with the loaded file**, so a stale editable install is detected from what Python actually imported rather than from what the metadata claims.
- **The archive CLI clear-active contract is restored**, and the done-reap null-branch arm is non-destructive.
- **Reap cap paths bound their pre-slice work**, and the shared-path reap guard gains sibling-layout kill power plus nested-layout residue retirement.
- **The provisioner test environment is deny-by-default**, so a test cannot reach a real host by inheriting ambient configuration.
- **Both pre-existing `main` reds are fixed**, and `task_start` live-claim fixtures are repaired for the strict draining grammar.

### Changed
- **The public export excludes the internal lane, brief and review doc trees.** `docs/lanes/`, `docs/briefs/` and `docs/review/` join the internal-only prefixes; the release scrub gate was red on 155 internal-artifact references reachable from those trees.

## [0.3.21] — 2026-08-02

### Fixed
- **Repo-root ascent no longer resolves symlinks out of the invoked checkout.** The hardened `_ascend_to_repo_root` opened by resolving its start path, which repealed the lexical-anchoring contract its only caller performs one line above: a package symlinked into a checkout re-exec'd under the symlink target's repo instead.
- **Hook guards no longer fail open on litter and unreadable state.** A `.git` entry is classified the way git classifies it (directory, gitfile pointer, symlink) rather than by existence; an empty or undecodable gitfile, an unreachable `worktrees` dir, and a zero-length `commondir` all refuse instead of admitting a wrong root.
- **Main-branch switch parsing.** Six bypasses closed in the twin bash guards, plus the drift guard's ambiguity-fallback valve and archived-plan handling.

### Changed
- Payload hook test twin brought to parity with the root suite.

## [0.3.20] — 2026-07-28

### Added
- **CRAP-score reporting.** A radon-backed complexity × coverage report with a library, a CLI, and a `make` skill.
- **`/ux-map` skill.** Portable command, roster map, and a handoff critique emit path, with seeded dogfood gates.
- **Codemap reindex trigger in the lifecycle.** `task-finish` queues a reindex against the primary root (not the worktree it is standing in), behind a receipt barrier, and stays quiet about expected optional absences instead of warning on them.

### Changed
- **Every remote turn is bounded.** `remote_agent.sh` grew an agent-bound ladder: off-box self-verify is bounded off the ladder deadline, a failed `MemoryMax` probe degrades to `RuntimeMaxSec`-only rather than dropping the bound entirely, and a live-lease guard spares the `EXIT`-trap cleanup from reaping a lane that is still running.
- **Sandbox reaper is lock-aware.** Orphaned lane venvs are reclaimed, and outbox and dispatch refs are only reaped once the lane lock is free.
- **Heuristics-canon sync tolerates canon v0.17.x.** Anchored headings and an absent `Consumption` line are accepted, and the sync change report matches on normalised section titles instead of raw heading text.
- The `network-sourced-authority` guard is owned by the contract, registered as a Claude-only `pre_tool_use` guard with an explicit opt-out for the grok checker, and emits a `status_message`.

### Fixed
- **The gate no longer fails open on a findings query.** An exit-0 `{ok: false}` payload, a non-dict findings body, and an identity-query error each previously read as "no open findings" — a `ready: true` verdict with zero counts was indistinguishable from a crashed query.
- **Plan-accept and close-check self-heal hardening.** Draft loss and envelope drift are refused rather than absorbed; the pre-mutation recovery gate no longer runs inverted; destructive accept recipes are suppressed on a refusal; the flock TOCTOU and the `info/exclude` separator bug are fixed and that append is now an atomic replace; `plan_path` cleanliness is judged by content; an untracked plan-path clobber is refused.
- Release export: `docs/specs` is excluded, a private path token is scrubbed from the shipped `ux-map` skill, and extensionless shipped scripts (git hooks) are scrubbed by shebang rather than by extension.

## [0.3.19] — 2026-07-22

### Changed
- Version bump for the coordinated release; no payload or contract surface changes.

## [0.3.18] — 2026-07-17

### Added
- Reusable `payload/Makefile.d/check.mk` macro `workbay_checkall_cache` so consumers can wrap their own suites in the stamp-skip cache (0126); `check-protocol` routed through it.

### Changed
- Single-sourced the `check_all_cache` engine into the payload and hardened it: the wrapped command is folded into the digest, `read_stamp`/`write_stamp` are fail-open, `--key` is traversal-guarded, and a macro-load guard fails loudly if `check.mk` is not loaded.
- `remote_agent.sh`: RES-13 stdin defense (`exec </dev/null`) + BatchMode push + per-phase timing (0149 S2).

## [0.3.17] — 2026-07-16

### Changed
- Doctor gains an offline-safe `grok_remote` readiness facet (typed skip when unconfigured; reports host presence without printing the host and points at `scripts/remote_agent.sh doctor` for the live probe).

## [0.3.16] — 2026-07-14

### Changed
- `harness-protocol.yaml` contract: added `orchestrator.host_memory.os_reserve_remote_api_gib` (default `0.5`) — the smaller OS reserve applied to remote-API workers, whose inference runs off-box.

## [0.3.15] — 2026-07-14

### Changed
- Retired stale tool/command surfaces from the canonical skill bodies (security-audit, document-sync, daemon-lifecycle, investigate, auto-fix, branch-review, planning-review, review-parallel, plan-analyze, review, scope, tdd, incremental-implementation, refactor, rescue-lane) so agents no longer see references to removed tools/commands.

## [0.3.13] — 2026-07-14

### Changed
- `task-finish` self-heals lanes orphaned by archival even when re-invoked on an already-archived task, and reconciles its receipt so a lane is no longer reported as both open and reaped.
- Stop shipping a behavioral concision style preference in the workflow global instructions, so an installed overlay no longer injects a grammar/concision preference into consumer agent memory.

## [0.3.12] — 2026-07-13

### Changed
- Host-memory payload: `orchestrator.host_memory` contract block, offload-skill admission brief, doctor `host_memory` facet + stdlib mini-probe.
- Reinject hook: non-strict resolver tiebreak (mirrors compact-session), root-mirror re-materialize to clear pre-existing drift.
- Pushguard: degrade on git-status timeout and disable fsmonitor in guard scans.
- Continuation-packet context-receipt fixture sync (0128).

## [0.3.11] — 2026-07-12

### Changed
- Fix pushguard crash: degrade on git-status timeout and disable fsmonitor in guard scans.
- Offload skill body encoding: green-commit-despite-block routing (`commit_landed=true` + `needs_guidance`/`timeout`/`error` = verify at gate, never re-dispatch); document the `server_stale_restart_required` typed outcome.
- Heuristics-canon: live materialization + make target + SEC repoint; `finalize-plan` manual-tick contract for `untickable_acceptance_boxes`.

## [0.3.10] — 2026-07-11

### Changed
- Resync the stale root `scripts/workbay_lifecycle` mirror to the payload canon.
- Version floor-sync for the coordinated release.

## [0.3.9] — 2026-07-10

### Changed
- Harness identity-marker contract + resolver (0107) feeding write attribution.
- Self-heal hook delivery via the `scripts/hooks` seam.
- Refresh the context-receipt golden fixture for the 0095/0099 keys (agent_errors_replay, terminal_guard_replay, stale_dev_temp_reap).

## [0.3.8] — 2026-07-08

### Changed
- Grok offload review topology skill/workflow updates: two-tier review, per-slice dispatch guard, malformed-handoff salvage.

## [0.3.7] — 2026-07-08

### Changed
- check-all suite-speed work: split top-offender integration tests onto a separate gate and move real-uv build/install tests to a serial integration lane so the default check-system gate stays fast.
- task-start plan-suffix fix: `plan-accept` emits `PLAN=<plan_path>` in the accepted-baseline next command, and the branch-lifecycle skill now mandates `PLAN=` on task-start for plan-backed tasks.
- Offload skill cutover to the synchronous `run_offload_pass` engine with the schema/skill-enum + self-verify-timeout review fixes.

## [0.3.6] — 2026-07-08

### Changed
- Refreshed the lifecycle-recovery runbook to match git-write containment behaviour.

## [0.3.5] — 2026-07-07

### Changed
- Offload skill/docs/adapter cutover to the synchronous pass, with fail-fast empty-inbox handling and reclaimer alignment.
- Overlay SSOT: cwd-independent MCP shim launcher and surface-list consolidation onto `first_edit_protected_surfaces`.
- check-all hermeticity fixes: auto-reap, stale goldens, canon sync.

## [0.3.4] — 2026-07-04

### Changed
- Ship the cross-harness `/offload` skill/router update and the `version_of` metadata drift fail-fast checks in the packaged overlay payload.

## [0.3.3] — 2026-07-01

### Changed
- Compaction contract single-sourcing: the payload `docs/workbay/contracts/harness-protocol.yaml` `compaction.threshold_tokens` is the sole source for the Stop-hook token gate (root contract stays a byte-identical materialized mirror).

## [0.3.2] — 2026-06-30

### Fixed
- Git-only init-state regression: the `scripts/hooks/mcp_launch.py` `uv run --no-sync --project` fallback for a git_overlay clone now passes `--no-sources`, so the cloned package's `[tool.uv.sources] { workspace = true }` pins no longer abort `uv run` ("references a workspace ...

## [0.3.1] — 2026-06-30

### Changed
- Overlay tooling parameterization: uniform `--target` / `--packages-root` CLI across `check_harness_sync`, `check_skills`, and `lint_hoisted_paths`; added `ResolutionContext` and threaded `packages_root` through the fixture sites so the checks resolve against an explicit overlay root instead of an implicit cwd.

## [0.3.0] — 2026-06-29

### Changed
- git-only delivery — `mcp_servers.yaml` registers `scripts/hooks/mcp_launch.py` (no `uvx …@` pins); `release_public.py` exports/tags only; MCP harness contracts document shim resolution and bootstrap one-time `uv tool install`.

### Added
- Portable `/workbay` guide command and `workbay` skill (Claude `AskUserQuestion` embeddings menu; positional `/workbay embeddings <on|off|status>` elsewhere) delegating to `workbay-bootstrap embeddings`.
- `/review-parallel` slice-scoped redesign — default fan-out partitions by completed slice packets (one reviewer per slice under coordinator `…-REV-…-S<n>-…` refs), per-slice merge with source retirement, a whole-branch harmonization pass for cross-slice integration lenses, and an explicit whole-branch fallback when no `slice_complete_*` decisions exist; adversarial record-only reviewer contract; optional slice-anchored semantic context in the reviewer flow.
- `workbay_system.overlay_tooling` port module plus `workbay-overlay-tooling` CLI (`check-harness-sync`, `check-skills`, `lint-hoisted-paths`, `generate-agent-workflows`); legacy `scripts/*.py` paths are thin shims.
- Portable `/refactor` command materialized in `portable_commands.json` with regenerated router blocks (`CLAUDE.md`, `docs/workbay/instructions.md`).

### Changed
- Refactoring lens wiring across `incremental-implementation`, `branch-review`, `plan-analyze`, and `review-parallel/default.md` (produce-first shape gate, See Also cross-refs, lens definitions, and heuristics anchors).
- Rot-guard: `make check-heuristics-wiring` validates prompt/skill wiring.

## [0.2.1] — 2026-06-26

### Changed
- Packaging flatten: `make workbay-update` / `update.sh` now upgrade the `workbay` front-door anchor (which carries the exact member pins) instead of the deprecated `workbay-stack` shim.

## [0.2.0] — 2026-06-26

### Changed
- Lifecycle features: `--plan-intent` plan-id procurement + branch/worktree/row auto-relink, doctor interpreter-skew and stack-update probes, workspace `.venv` provisioning over a uv workspace, and a close-check ambiguous-`task_ref` guard (Plans 0064/0066/0067).

## [0.1.0] — 2026-06-22

### Changed
- First release under the WorkBay name; the version line was reset to `0.1.0` for the new PyPI project (greenfield, single-maintainer).

## [0.5.0] — 2026-06-19

### Added
- `Makefile.d/ace.mk` exposes `ace-reflect`, `ace-curation-report`, `ace-metrics`, `ace-metrics-json`, and `ace-trends` via the managed orchestrator launcher.

### Changed
- Reconcile ACE capture docs to PostToolUse hook semantics and require explicit playbook declarations at the Make surface.
- Bump the canonical orchestrator uvx pin to `mcp-workbay-orchestrator[bridge]@0.8.0`.
- MCP pin bump to `mcp-workbay-handoff@0.13.3` (handoff schema-skew self-heal).

## [0.4.2] — 2026-06-18

### Changed
- Lifecycle payload rollout: review-parallel workflow, plan-done archive gate, tasks GC/resolver coverage, hook/contract/guide updates, and MCP pin bump to `mcp-workbay-handoff@0.13.2`.

## [0.4.1] — 2026-06-13

### Changed
- Cursor plugin tree now emits a skills-only `.native-skills-only` marker instead of per-command markdown (`_CURSOR_COMMANDS_SKILLS_ONLY_MARKER`).
- Handoff/branch-review skill bodies teach export/import, `list_handoff_rows`, `next_actions`, and the `expected_revision`/commit-backed resolve recipes; added the in-session skills index and README session-start hydration.
- Restored the `ensure-agent-surfaces` SessionStart hook and fixed overlay drift in payload hook/contract surfaces.
- Bumped the canonical `mcp-workbay-handoff` uvx pin to `0.13.1`.

## [0.4.0] — 2026-06-12

### Added
- Cursor harness payload surfaces — workflow/MCP config emitted for the Cursor harness alongside Claude/Codex/Grok/VS Code.

## [0.3.0] — 2026-06-11

### Added
- Published-bytes release gate: A1-bit reproducible build with per-package SDE signoff + sha256 dispatch parity, fail-closed; `validate-gate` subcommand dispatches a `dry_run=true` gate-without-publish workflow.

### Changed
- Plan-id branch/worktree naming surfaced through the workflow payload; compaction reinject activation; `review_findings` merge status-preservation documented in contract + guide.
- Bump canonical MCP-server pins: `mcp-workbay-handoff@0.13.0`, `mcp-workbay-orchestrator[bridge]@0.7.0`.

## [0.2.11] — 2026-06-10

### Changed
- Build: migrate sdist build backend setuptools→hatchling with at-build privacy scrub (sdist-privacy sweep).
- Feature: wholesale ownership of `.claude/settings.json` with managed-hook reconciliation and migration (plans 0035/0036).
- Feature: compaction-feedback notify envelope plus tokens-saved telemetry.
- Fix: stop-hook compaction evaluation now proceeds past the 50k-token gate; advisory threshold aligned to the 50k/200k canonical default.
- MCP launch pins moved to `mcp-workbay-handoff@0.12.9` / `mcp-workbay-orchestrator[bridge]@0.6.6`.

### Removed
- Removed shared Claude opt-in hook adapters from `portable_commands.json` (`--install-claude-stop-hook`, `--install-claude-reinject-hook`, `--install-claude-error-hook[-local]`).

## [0.2.10] — 2026-06-08

### Changed
- Privacy: internal project ids scrubbed from the shipped payload.

## [0.2.9] — 2026-06-08

### Fixed
- Privacy: removed internal planning-artifact references from shipped payload surfaces; the public-export gate now fails closed on them.

## [0.2.8] — 2026-06-08

### Fixed
- Privacy: removed personal identifiers from shipped and exported surfaces; the public-export gate now fails closed on them.

## [0.2.7] — 2026-06-08

### Added
- `LIFECYCLE_WORKTREE_BOOTSTRAP` hook — after a worktree is provisioned and adopted, `make task-start` runs an optional consumer-declared shell command (e.g.

## [0.2.6] — 2026-06-07

### Added
- The `capture-agent-errors` hook family in `portable_commands.json` (claude-code PostToolUse bridge) plus dogfood install docs for `--install-claude-error-hook`.
- Add `grok_command` on `capture-agent-errors` contract entry; `check_harness_sync` contract-field gate; regression test that grok plugin `hooks.json` stays PreToolUse-only.
- `_resolve_harness` in `capture-agent-errors.py` / `compact-session.py` now attributes grok via `GROK_WORKSPACE_ROOT` when `WORKBAY_HANDOFF_HARNESS` is unset — the compat-loaded `.claude/settings.json` delivery path carries no inline env export, so grok-originated rows previously mislabeled as claude-code.

## [0.2.5] — 2026-06-07

### Fixed
- Re-cut of 0.2.4, whose published wheel was corrupted by the public-export scrub: the case-insensitive inline prefix regex matched `internal` inside `fnmatch.fnmatchcase` in the payload hooks `_harness_protocol.py` and `guard-task-plan-findings.py`, breaking surface-pattern matching at import time for consumers.

## [0.2.4] — 2026-06-07

### Changed
- Re-cut of the unpublished 0.2.3 with payload `mcp_servers.yaml` pins moved to `mcp-workbay-handoff@0.12.6` + `mcp-workbay-orchestrator[bridge]@0.6.3`.

## [0.2.3] — 2026-06-07

### Changed
- `mcp_servers.yaml` gains a per-harness `registration` ownership table (root vs plugin) as the single source for every MCP registration surface; `vscode` joins the canonical server `harnesses` lists.
- Plugin emission is registration-aware: `plugin.json` declares `mcpServers` (with a sibling `.mcp.json`) only under plugin ownership; `registration: plugin` is rejected for harnesses without an emitted plugin tree, and all-root composition refuses unconsumed `components.mcp_servers` overrides with a per-server consumption gate.

## [0.2.2] — 2026-06-06

### Added
- Ship referenced rules docs canonical in payload rules (planning-review-guide + 4 companion docs) with payload-wide link-resolution and byte-equality drift guards.

### Changed
- Payload `mcp_servers.yaml` pins bumped: `mcp-workbay-handoff@0.12.4`, `mcp-workbay-orchestrator[bridge]@0.6.1`.
- Render coherence + harness sync gates; reinject budget floor and fence sanitization (review fixes).

## [0.2.1] — 2026-06-04

### Fixed
- Bash main-branch guard (BR-17): separator-aware effective-cwd tracking (`cd` propagates through `&&`/`;` only — `|`/`||`/`&` degrade to unknown fail-closed), so the prescribed cd-into-worktree fallback pattern is no longer false-blocked; `git -C <dir>` global options parsed before subcommand detection (closes an invisible-stage bypass); Python `-c` inline write targets resolved against the stage's effective cwd.

### Changed
- Bypass env var renamed to `WORKBAY_ALLOW_BASH_MAIN_WRITE` (legacy `ALT_*` honored with a deprecation warning); inline leading-assignment bypass now parsed (first stage only); every bypass writes a jsonl audit record (env|inline source).

## [0.2.0] — 2026-06-04

### Added
- Payload `generate_agent_workflows.py` composes the always-effective plugin tree (`effective/{claude,codex}`) from base plus consumer overrides, and propagates manifest `global_instructions` to every harness surface (Claude, VS Code, Codex adapters).
- `plugins.mk` targets for effective-tree composition and pin checks.

### Changed
- Plugin distribution docs and managed MCP server pins updated (`mcp-workbay-handoff@0.12.3`, `mcp-workbay-orchestrator@0.6.0`); marketplace pins documented against the effective tree.

## [0.1.4] — 2026-06-03

### Fixed
- **Claude Stop-hook adapters now emit Claude-valid entries.** The claude-code compact-session adapters in `portable_commands.json` used a flat `{"_managed_by", "command"}` entry that Claude Code silently ignores; they now emit the required nested `{"matcher": "", "hooks": [{"type": "command", ...}]}` shape, and the canonical command is `python3 "$CLAUDE_PROJECT_DIR/scripts/hooks/compact-session.py"` so fresh installs match (and no longer report drift against) the form working consumers already carry.

## [0.1.3] — 2026-06-03

### Changed
- Preflight distinguishes unverifiable from missing artifacts, the publish gate locks the accepted release-state set, and `pypi_without_tag` reconciliation is provenance-verified with bidirectional byte-parity.
- Release publishing moved from local `twine upload` to `gh workflow run` (PyPI Trusted Publishing).
- `make dogfood` gained `DOGFOOD_SOURCE=package` to rehearse the package-source install path; managed MCP-server pins bumped for the coordinated release.

## [0.1.2] — 2026-06-02

### Added
- `task-start` now adopts the bootstrap overlay into a freshly created linked worktree (S3 durable self-heal trigger), and its gate walks upward for a *materialized* overlay so nested-source layouts self-heal; the monorepo self-host (tracked marker, no clone) still skips without spawning a doomed subprocess.

### Changed
- `lifecycle.mk tasks-gc` → `archive --operation gc`; `check-agent-workflows` now validates the Codex router block; git hooks resolve guards via `GUARD_DIR` rather than `$REPO_ROOT`.
- Regenerated the per-harness workflow adapters so the Claude/Codex/VS Code surfaces match the manifest (review-parallel prompt drift).

## [0.1.1] — 2026-06-02

### Fixed
- **Plugin-emission orchestrator pin realigned to `mcp-workbay-orchestrator@0.5.1`.** `config/agent-workflows/mcp_servers.yaml` — the hand-maintained source for the emitted Claude/Codex plugin `.mcp.json` server maps — still pinned `@0.5.0` after the coordinated release published orchestrator 0.5.1, so the emitted plugin trees launched the superseded wheel.

### Added
- **Feature-branch naming enforcement.** Four-layer gate uniformly classifies every branch as protected (`main`/`master`/`release/*`/`hotfix/*`), conforming (matches `workbay_protocol.branch_naming.TASK_REF_RE`), or non-conforming.

### Changed
- `$branch-review` now records branch-diff review runs with `subject_kind="branch"` and explicitly forbids direct writes to `.task-state/handoff.db`; when MCP tools are unavailable, agents should use the `mcp-workbay-handoff` CLI wrapper or stop with a blocker.
- Handoff and review skills now require final responses to print MCP write receipts with row ids (`decision id`, `test_result id`, `review_run id`, finding counts, and dashboard refresh status) so context compaction can recover exact handoff provenance.
- Public skill and review-rule guidance now uses repo-local manifests, placeholder paths, and stack-level commands instead of consumer installation paths or lane names.

### Removed
- Removed the final consumer-specific conflict/sync contract from the hoisted contract surface; the current packaged contract set is the six agent/agentic contracts only.

## [0.2.0] — 2026-04-22

### Added
- Eleven previously empty skill folders are now populated with their full `SKILL.md` (commit2git, daemon-lifecycle, document-sync, investigate, refactor, rescue-lane, review, security-audit, subfeature-committer, worktree-orchestrator, worktree-worker).
- `.claude/commands/` and `.github/prompts/` are now hoisted, providing the eleven managed portable-command adapters (`auto-fix`, `branch-lifecycle`, `branch-review`, `handoff-lifecycle`, `incremental-implementation`, `plan-analyze`, `planning-review`, `review-parallel`, `review`, `scope`, `tdd`).
- `config/lane-orchestration/` lane configuration surface.
- `docs/workbay/templates/` shared planning/review/decision templates.
- `scripts/lint_hoisted_paths.py` portability linter plus its `scripts/overlay_resolver.py` dependency.
- Root `.gitignore` excluding `__pycache__/`, `*.pyc`, and `.DS_Store`.

### Changed
- `scripts/hooks/filter-test-output.py` and its test refresh.
- `.claude/skills/plan-analyze/SKILL.md` and `.claude/skills/planning-review/SKILL.md` updated to reference `docs/workbay/templates/TASK_PLAN.template.md` (now hoisted).
- `docs/workbay/contracts/repo-intel-mcp-candidates.md` content refresh.

### Removed (contract split)
- Eight alt-context-monorepo-specific contracts moved out of the hoisted surface so `workbay-system` carries only agent/agentic contracts:
- `cluster-delta-api.md`
- `cluster-snapshot-api.md`
- `clustering-api.md`
- `curation-sync-api.md`
- `recognition-clustering.md`
- `recognition-media-xmp-mapping.md`
- `security.md`
- `suggestion-extensions-api.md`

### Verification
- `python3 scripts/lint_hoisted_paths.py --repo-root .` → `lint-hoisted-paths: PASS`.
- `find .claude/skills -maxdepth 2 -name SKILL.md | wc -l` → `21`.
- `ls docs/workbay/contracts | wc -l` → `7`.

## [0.1.0 (pre-rename)] — 2026-04-21

### Added
- Initial extraction from `upstream-harness-repo` HEAD `841b8fb2e080f54e5e47b99cd911c254fb61c248` on branch `feature/e17-10`.
