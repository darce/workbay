# workbay

Condensed public changelog — internal references removed, one headline
per change. Auto-generated from the project's release notes.

## [0.3.131] — 2026-12-30

### Changed
- Synchronized final WorkBay `v0.2.11` stack anchor pins (`workbay-protocol==0.3.47`, `mcp-workbay-handoff==0.3.72`, `mcp-workbay-orchestrator==0.3.76`, `workbay-bootstrap==0.4.68`, `workbay-system==0.4.73`).

## [0.3.129] — 2026-12-25

### Added
- Listed `mediated_safe_prefix` in `workbay commands --json` for commands that may be allowed with a fixed prefix.

### Changed
- Synchronized final WorkBay `v0.2.10` stack anchor pins (`workbay-protocol==0.3.46`, `mcp-workbay-handoff==0.3.71`, `mcp-workbay-orchestrator==0.3.75`, `workbay-bootstrap==0.4.67`, `workbay-system==0.4.72`).

## [0.3.128] — 2026-12-15

### Changed
- Synchronized final WorkBay `v0.2.9` stack anchor pins (`workbay-protocol==0.3.45`, `mcp-workbay-handoff==0.3.70`, `mcp-workbay-orchestrator==0.3.74`, `workbay-bootstrap==0.4.66`, `workbay-system==0.4.71`).

## [0.3.127] — 2026-12-15

### Changed
- Synchronized final WorkBay `v0.2.9` stack anchor pins (`workbay-bootstrap==0.4.65`).

## [0.3.126] — 2026-12-15

### Changed
- Synchronized WorkBay `v0.2.9` stack anchor pins (`workbay-protocol==0.3.45`, `mcp-workbay-handoff==0.3.69`, `mcp-workbay-orchestrator==0.3.73`, `workbay-bootstrap==0.4.64`, `workbay-system==0.4.70`).

## [0.3.125] — 2026-12-11

### Changed
- Synchronized final WorkBay `v0.2.8` stack anchor pins (`mcp-workbay-handoff==0.3.68`, `mcp-workbay-orchestrator==0.3.72`, `workbay-bootstrap==0.4.63`, `workbay-system==0.4.69`).

## [0.3.124] — 2026-12-11

### Changed
- Synchronized WorkBay `v0.2.8` stack pins (`mcp-workbay-handoff==0.3.67`, `mcp-workbay-orchestrator==0.3.71`).

## [0.3.123] — 2026-12-11

### Changed
- Synchronized WorkBay `v0.2.8` stack anchor pins (`workbay-protocol==0.3.44`, `mcp-workbay-handoff==0.3.66`, `mcp-workbay-orchestrator==0.3.70`, `workbay-bootstrap==0.4.62`, `workbay-system==0.4.68`, `workbay-canon-lint>=0.1.16`).

## [0.3.122] — 2026-12-10

### Changed
- Synchronized exact stack pins for WorkBay v0.2.7 (`workbay-protocol==0.3.43`, `mcp-workbay-handoff==0.3.65`, `mcp-workbay-orchestrator==0.3.69`, `workbay-bootstrap==0.4.61`, `workbay-system==0.4.67`) and raised the `canon` extra floor to `workbay-canon-lint>=0.1.15`.

## [0.3.121] — 2026-12-10

### Changed
- Synchronized exact stack pins for WorkBay v0.2.6 (`workbay-protocol==0.3.42`, `mcp-workbay-handoff==0.3.64`, `mcp-workbay-orchestrator==0.3.68`, `workbay-bootstrap==0.4.60`, `workbay-system==0.4.66`) and raised the `canon` extra floor to `workbay-canon-lint>=0.1.14`.
- Wired updated CLI fleet/lineage and Canon telemetry surfaces.

## [0.3.120] — 2026-12-07

### Changed
- Synchronized exact stack pins for WorkBay v0.2.5 and raised the canon extra minimum to 0.1.13.
- Added the audit-threat-models CLI for semantic weakening audits and registered the canon command plugin owner.

## [0.3.119] - 2026-12-05

### Changed
- Synchronize the WorkBay `v0.2.4` runtime pins to `workbay-protocol==0.3.40`, `mcp-workbay-handoff==0.3.62`, `mcp-workbay-orchestrator==0.3.66`, `workbay-bootstrap==0.4.58`, and `workbay-system==0.4.64`.
- Raise the `canon` extra floor to `workbay-canon-lint>=0.1.12,<1`.

## [0.3.118] - 2026-12-04

### Changed
- Synchronize the runtime package pins for WorkBay `v0.2.3`.

## [0.3.117] — 2026-12-03

### Added
- Automate state-machine audits with `make audit-state-machines`.

### Changed
- Synchronize stack pins for WorkBay `v0.2.2` and improve release publishing resilience to rate limits and offline rehearsals.

## [0.3.116] — 2026-12-03

### Added
- Add `workbay report-defect` to redact, queue, and deduplicate defect reports for a configured private GitHub issue tracker.

### Changed
- Align the core runtime pins and optional Canon lint dependency with WorkBay `v0.2.1`.

## [0.3.115] — 2026-12-02

### Changed
- Add read-only `workbay canon-telemetry` and `workbay sim-curate` CLI commands.
- Synchronize exact `v0.2.0` stack pins (`workbay-protocol==0.3.36`, `mcp-workbay-handoff==0.3.58`, `mcp-workbay-orchestrator==0.3.62`, `workbay-bootstrap==0.4.54`, `workbay-system==0.4.60`, `workbay-canon-lint==0.1.8`) shipping A2A Phase 0/1 Variant B execution plane, minimal-footprint `.workbay/state` layout, cross-platform semantic-embeddings hardening, and live Canon telemetry.

## [0.3.114] — 2026-12-01

### Changed
- Advance synchronized WorkBay stack pins (`workbay-protocol==0.3.35`, `mcp-workbay-handoff==0.3.57`, `mcp-workbay-orchestrator==0.3.61`, `workbay-bootstrap==0.4.53`, `workbay-system==0.4.59`, `workbay-canon-lint>=0.1.7,<1`) shipping Wave 1, consumer worktree-relocation fix, P0 R2 `control_path_release`/`hook_reach` followups, and Wave 2A canon-lint, skills trim, validation contract, and timing/autofix upgrades.

## [0.3.113] — 2026-11-30

### Changed
- Coordinated `v0.1.111` stack release pinning `mcp-workbay-orchestrator==0.3.60`, `mcp-workbay-handoff==0.3.56`, `workbay-bootstrap==0.4.52`, `workbay-system==0.4.58`, `workbay-protocol==0.3.34`, and `workbay-canon-lint>=0.1.6`.

## [0.3.112] — 2026-11-30

### Changed
- Update stack pins for `v0.1.110` (`mcp-workbay-handoff==0.3.55`, `mcp-workbay-orchestrator==0.3.59`, `workbay-bootstrap==0.4.51`, `workbay-system==0.4.57`).

## [0.3.111] — 2026-11-30

### Changed
- Pin the WorkBay v0.1.109 runtime to `workbay-protocol==0.3.32`, `mcp-workbay-handoff==0.3.54`, `mcp-workbay-orchestrator==0.3.58`, `workbay-bootstrap==0.4.50`, `workbay-system==0.4.56`, and `workbay-canon-lint>=0.1.4`.
- Ship the release-blocking consumer install fix for shipped query-only `Bash(workbay <query-verb> *)` Claude permission rules (`F32541`, `SSHG-HD-09`), `SMPLAN-R1-06` live lane status alignment (`validated`/`gated` in `check_branch_naming.py` and `slice_commit.py`), and `SMPLAN-R1-12` `resolved_on_branch` retention protection + historical archive promotion in `integrate_review_findings` (`F18973`).

## [0.3.110] — 2026-11-30

### Changed
- Pin the WorkBay v0.1.108 runtime to `workbay-protocol==0.3.31`, `mcp-workbay-handoff==0.3.53`, `mcp-workbay-orchestrator==0.3.57`, `workbay-bootstrap==0.4.49`, `workbay-system==0.4.55`, and `workbay-canon-lint>=0.1.3`.
- Ship fail-closed PreToolUse deny guards and launcher fallback (`F32570`, `F32572`), shared-deadline VM reaping and authenticated abandonment (`F32577`, `F32578`), control-plane review-cycle route and dual-ancestry hardening (`F32571`, `F32573`, `F32576`), configured-hooks AST/mode-drift repair, and the release plan S5b/S5d/S7 embeddings health, versioned compaction anchors, and signed taxonomy expansion.

## [0.3.109] — 2026-11-30

### Changed
- Pin the WorkBay v0.1.107 runtime to `workbay-protocol==0.3.30`, `mcp-workbay-handoff==0.3.49`, `mcp-workbay-orchestrator==0.3.56`, `workbay-bootstrap==0.4.48`, `workbay-system==0.4.54`, and `workbay-canon-lint>=0.1.2`.
- Ship canon-pin SSOT + VM canon sync, SQLite lane state-machine guards & landing retirement fixes, nonexecution recovery scoping, agy plugin/reclaim fixes, bounded hook reach & derived inert targets, codemap freshness receipts, and decision-influence telemetry.

## [0.3.108] — 2026-11-27

### Fixed
- Pin orchestrator 0.3.55 and workbay-system 0.4.53 to ship the transport ref fix and matching boundary runtime for WorkBay v0.1.106.

## [0.3.107] — 2026-11-27

### Fixed
- Pin workbay-system 0.4.52 to ship the corrected boundary runtime pin for WorkBay v0.1.106.

## [0.3.106] — 2026-11-27

### Changed
- Pin the WorkBay v0.1.106 runtime to Train 4 releases of handoff (0.3.48), orchestrator (0.3.54), and system (0.4.51).

## [0.3.105] - 2026-11-27

### Changed
- Refresh the v0.1.106 runtime pins and add the `workbay[canon]` extra with canon lint and v0.27.1 pinning support.
- Move release checks and publication to the vm-ci adapter, retire GitHub Actions, and harden publication hold and SSH handling.
- Ship token metrics updates and triage Trains 0–2, including canon and ledger compatibility, bounded compaction, lane cleanup, backend routing, and faster native hook startup.

## [0.3.104] — 2026-11-26

### Changed
- Pin the WorkBay v0.1.106 runtime stack, including the orchestrator fix for sealed queued refusal receipts.

## [0.3.103] — 2026-11-26

### Changed
- Refresh the exact runtime package pins for the WorkBay v0.1.105 Git release.
- `pubrate01`: Reduce unauthenticated GitHub API calls in `scripts/release_publication.py` (~22 -> 3 calls/pass for 9 absent tags) via per-pass `github_profile()` deduplication and bounded `matching-refs/tags/` with fail-closed `Link`-header rejection and exact 404 fallback.
- Preserve in-flight submit-time mode immutability across host restart (`31412`), collect finished attached gates (`31449`), add `scripts/verify_detached_acceptance.py` (PR330-08 exit codes `0..4`, strict `mode=ro` `turn_metrics`, unchanged `BARS`), and support durable nonblocking detached review/gate submit and restart collection.
- `fleetwatch01`: Add stdlib-only lightweight terminal TUI `workbay fleet watch` (~20 MB RAM, `--interval`, `--once`, `--no-alt-screen`, `--json`) over `fleet_snapshot`.
- `hygiene105` + Wave 1 & Wave 2 tech-debt trains (`agyv105train` + `agyv105w2train`): Sync all 4 hook twins + `_agy_hook_adapter.py` root mirror, add lifecycle-scoped `dev_temp` reaping, canonical `terminal_guard.jsonl` spool, `commit_subject` read-error/prose screening, and dual transport prefix observation.

## [0.3.102] — 2026-11-26

### Changed
- Refresh the exact runtime package pins for the WorkBay v0.1.104 Git release.
- Add the universal `workbay <noun> <verb> --json` CLI contract (`ExitCode` 0..6, `workbay_protocol.cli_contract`, lazy front-door router, `workbay commands --json` manifest) (Wave 1 + Wave 2A/2B/2C/2D, gate `clifirstg02rr` PASS).
- Include handoff/task/finding/continuation/search nouns over `_build_cli_registry()` (warm-only semantic search default, host-side `workbay handoff ingest --from OUTPUT/handoff.json`), orchestrator `lane` noun + pure-core `lane_reclaim_scan.py` hoist, golden CLI-vs-MCP equivalence suites, query-only Claude permission rules + `permission_audit` `workbay_action_grant` enforcement, and updated docs/portable `body.md` skills.
- Include private-repo `origin_tag` observation via authenticated `git ls-remote --symref` in `scripts/release_publication.py` (`origin_tag_ref_sha`) without weakening public-mirror publication authority (`origintagfix01`).

## [0.3.101] — 2026-11-26

### Changed
- Refresh the exact runtime package pins for the WorkBay v0.1.103 Git release (`agyv103train` `1b6c2481934d`).
- Include native Antigravity CLI (`agy`) harness adapter, `.agents/plugins.json` and `effective/agy/mcp_config.json` projection, hook adapter, compaction and orchestrator parity, plus `agy-remote` backend registry/spec/config and gate fixes (`AGY-GATE-01..04`).
- Include custody export-and-claim hardening and landing drain undo epoch guard, import replace merged guard, and `lane-gate.mk` `src_roots` (`agyc03`).
- Include VM capacity and reliability updates: `vm_compute_semaphore`, `wave_admission` CPU PSI gating, `remote_probe` capacity metrics, `statechart_tla` host routing with `LandingDrain.tla` / `ReviewCycleHolder.tla`, `embedding_backfill_doctor`, and `render_tech_debt_index.py`.

## [0.3.100] — 2026-11-26

### Changed
- Refresh the exact runtime package pins for the WorkBay v0.1.102 Git release.
- Include Git-lineage holder proofs, native multi-sibling `MERGECLOSE` resolution, landing-ref close/done/archive/reap guards, and the `merged`-stays-terminal lane statechart invariant.
- Include independent fresh-fetch VM custody verification, non-HEAD ref enumeration, `scope_unknown` quarantine classification, and the stdlib-only `candidate_custody.py` `export-and-claim` CLI.
- Include native stranded review-cycle settlement, chunked single-flight embedding scans in handoff, and TLA+ lane/task/land-reap statechart specifications with a pinned `tla2tools` runner.

## [0.3.99] — 2026-11-23

### Changed
- Refresh the exact runtime package pins for the WorkBay v0.1.101 Git release.
- Include durable zero-wait offload, retries that rejoin the original invocation, and collection of existing detached jobs.

## [0.3.98] — 2026-11-23

### Changed
- Refresh the exact runtime package pins for the WorkBay v0.2.0 Git release.

## [0.3.97] — 2026-11-23

### Changed
- Refresh the exact stack pins for the stamped terminal recovery release.

## [0.3.96] — 2026-11-23

### Changed
- Refresh the exact front-door runtime pins for the WorkBay v0.1.99 Git snapshot.
- The Git installer and documented manual recipes use uv copy mode.

## [0.3.95] — 2026-11-22

### Changed
- Refresh the front-door runtime pins for the WorkBay v0.1.98 Git snapshot.

## [0.3.94] — 2026-11-21

### Changed
- Ship the historical-holder custody and scoped plan acceptance fixes together with refreshed runtime pins.

## [0.3.93] — 2026-11-21

### Changed
- Update the five exact runtime member pins for WorkBay v0.1.96.

## [0.3.91] — 2026-11-21

### Changed
- Pin the runtime members shipped with WorkBay v0.1.95.

## [0.3.90] — 2026-11-21

### Changed
- Update the runtime pins to the schema 52 handoff, measured close release, and installed remote rescue stack shipped with v0.1.94.

## [0.3.89] — 2026-11-20

### Changed
- Pin the v0.1.93 member versions: protocol 0.3.16, handoff 0.3.31, orchestrator 0.3.38, bootstrap 0.4.33, and system 0.4.34.

## [0.3.88] — 2026-11-12

### Changed
- Pin the v0.1.92 member tuple: the boundary runtime pin follows the orchestrator release and releases refuse a stale pin, the boundary runtime probe stays bounded on macOS without GNU `timeout`, installs keep the handoff `[embeddings]` extra and skip bytecode, and the release smoke no longer reinstalls the shared uv tools.

## [0.3.86] — 2026-11-12

### Changed
- Pin the v0.1.91 member tuple: native-boundary write authority for managed codex-remote passes (FM-08), the owned macOS host disk-pressure reclaimer, host admission on RAM pressure only, and the Fleet VM inventory census.

## [0.3.84] — 2026-11-11

### Changed
- Pin the v0.1.90 member tuple: the remote lane-sandbox release-to-reclaim fix, the VM reclaimer on the real VM, the `make vm-reap` hook and its guard, and the macOS Bash 3.2 parse fix for `remote_agent.sh`.

## [0.3.83] — 2026-11-09

### Changed
- Pin the v0.1.89 member tuple, including the scoped source-history fix and preserved native execution accounting.

## [0.3.82] — 2026-11-09

### Changed
- Pin the v0.1.89 member tuple, including the scoped source-history fix and preserved native execution accounting.

## [0.3.81] — 2026-11-09

- Pin the assembled WorkBay components to the matching v0.1.88 package versions.

### Changed
- Pin protocol 0.3.9, handoff 0.3.24, orchestrator 0.3.30, bootstrap 0.4.26 and system 0.4.26 as the exact core stack for v0.1.88.
- Carry the integrated publication path that requires explicit approval of the exact retained remote-main subject, supports qualified HTTPS and SSH receivers, and checks destination alias closure.
- These release notes and author-side fixture checks do not establish independent installed-runtime qualification.

## [0.3.79] — 2026-11-07

### Changed
- Pin the updated protocol, handoff, orchestrator, bootstrap and system versions as one installable stack.

## [0.3.78] — 2026-11-05

### Changed
- Pin the updated handoff, orchestrator, bootstrap and system versions as one installable stack.

## [0.3.77] — 2026-11-03

### Changed
- Pin the updated orchestrator and bootstrap versions as one installable stack.

## [0.3.76] — 2026-11-03

### Changed
- Pin the updated handoff, orchestrator and system versions as one installable stack.

## [0.3.75] — 2026-11-03

### Changed
- Pin the updated orchestrator, bootstrap and system versions as one installable stack.

## [0.3.74] — 2026-11-03

### Changed
- Pin bootstrap and system 0.4.21 for the v0.1.80 consumer release; runtime source is unchanged from v0.1.79.

## [0.3.73] — 2026-11-03

### Changed
- Pin the qualified protocol, handoff, orchestrator, bootstrap and system versions as one installable stack.

## [0.3.72] — 2026-10-28

### Changed
- Refresh exact runtime stack pins for the coordinated release metadata update.

## [0.3.71] — 2026-10-28

- Pin the member versions for the native terminal-history recovery release.

## [0.3.70] — 2026-10-28

### Changed
- Refresh member pins for receipt folding and conservative remote cleanup.

## [0.3.69] — 2026-10-27

### Changed
- Refresh member pins for state-path resolution and package-consumer task-start support.

## [0.3.68] — 2026-10-27

### Changed
- Refresh coordinated stack pins for the release of lane status, proof, routing, and cleanup improvements.

## [0.3.67] — 2026-10-23

### Changed
- Pin the finalized MCP releases for v0.1.74, including bounded review and task identity fixes.

## [0.3.66] — 2026-10-22

### Changed
- **Regenerated stack pins for the v0.1.74 review-cycle release.** The anchor pins `workbay-protocol` 0.3.5, `mcp-workbay-handoff` 0.3.14, `mcp-workbay-orchestrator` 0.3.17, `workbay-bootstrap` 0.4.16 and `workbay-system` 0.4.16.
- `workbay-codex-bridge` 0.3.1 is outside the anchor and is released with this tag.

## [0.3.65] — 2026-10-19

### Changed
- Anchor re-pin for orchestrator 0.3.16 / canvas 0.1.9 drift bumps.

## [0.3.64] — 2026-10-18

### Changed
- Pin workbay-system and workbay-bootstrap 0.4.15 in the WorkBay stack.

## [0.3.63] — 2026-10-18

### Changed
- Pin mcp-workbay-orchestrator 0.3.15 in the WorkBay stack.

## [0.3.62] — 2026-10-16

### Changed
- **Regenerated stack pins.** The anchor pins `workbay-protocol` 0.3.4, `mcp-workbay-handoff` 0.3.12, `mcp-workbay-orchestrator` 0.3.14, `workbay-bootstrap` 0.4.14 and `workbay-system` 0.4.14.

## [0.3.61] — 2026-10-16

### Changed
- **Regenerated stack pins for the schema 44 family.** The anchor pins handoff 0.3.12, orchestrator 0.3.13 and protocol 0.3.4; bootstrap and system remain 0.4.13.

## [0.3.60] — 2026-10-15

### Changed
- **Re-synced the generated stack pins.** The pins now name `workbay-protocol` 0.3.4, `mcp-workbay-handoff` 0.3.10 and `mcp-workbay-orchestrator` 0.3.12.

## [0.3.59] — 2026-09-27

### Changed
- **Re-synced the generated stack pins.** The pins now require `workbay-system` and `workbay-bootstrap` 0.4.13.

## [0.3.58] — 2026-09-27

### Changed
- **The anchor pins the v0.1.70 member versions.** Its exact runtime pins are `workbay-protocol` 0.3.3, `mcp-workbay-handoff` 0.3.8, `mcp-workbay-orchestrator` 0.3.11, `workbay-bootstrap` 0.4.12 and `workbay-system` 0.4.12.

## [0.3.57] — 2026-09-23

### Added
- **Installed packages can add `workbay` subcommands.** `workbay <name>` now runs any command a package registers under the `workbay.commands` entry-point group, and `workbay --help` (or `workbay` with no arguments) lists the installed commands before the bootstrap help.

### Changed
- **Re-synced the generated stack pins.** The pins now name `mcp-workbay-handoff` 0.3.7, `mcp-workbay-orchestrator` 0.3.10, `workbay-bootstrap` 0.4.11 and `workbay-system` 0.4.11.

## [0.3.56] — 2026-09-21

### Changed
- Re-synced the generated stack pins for `workbay-system` 0.4.10 and `workbay-bootstrap` 0.4.10.

## [0.3.55] — 2026-09-21

### Changed
- Pins workbay-protocol 0.3.2, mcp-workbay-handoff 0.3.6, mcp-workbay-orchestrator 0.3.9, workbay-bootstrap 0.4.9, workbay-system 0.4.9.

## [0.3.54] — 2026-09-20

### Changed
- Pins mcp-workbay-handoff 0.3.5, mcp-workbay-orchestrator 0.3.8, workbay-bootstrap 0.4.8, workbay-system 0.4.8.

## [0.3.53] — 2026-09-19

### Changed
- Pins mcp-workbay-handoff 0.3.4, mcp-workbay-orchestrator 0.3.7, workbay-bootstrap 0.4.7, workbay-system 0.4.7.

## [0.3.52] — 2026-09-18

### Changed
- Pins mcp-workbay-orchestrator 0.3.6, workbay-bootstrap 0.4.6, workbay-system 0.4.6.

## [0.3.51] — 2026-09-18

### Changed
- Pins workbay-bootstrap 0.4.5.

## [0.3.50] — 2026-09-18

### Changed
- Pins mcp-workbay-orchestrator 0.3.5, workbay-bootstrap 0.4.4, workbay-system 0.4.5, workbay-protocol 0.3.1.

## [0.3.49] — 2026-09-16

### Changed
- Anchor pins synced to the v0.1.64 package family (handoff 0.3.3, orchestrator 0.3.4, system 0.4.4, bootstrap 0.4.3).

## [0.3.48] — 2026-09-13

### Changed
- Stack pin refresh following the workbay-bootstrap 0.4.2 pin bump.

## [0.3.47] — 2026-09-13

### Changed
- Anchor bump carrying mcp-workbay-orchestrator 0.3.3 and workbay-system 0.4.3 (the remote preflight transport repair, probe cleanup binding, and the task checkout guard for `slice-commit`).

## [0.3.46] — 2026-09-11

### Changed
- Stack pin refresh following the workbay-bootstrap pin bump.

## [0.3.45] — 2026-09-11

### Changed
- Anchor bump carrying the workbay-system payload fix for the dev-temp reclaimer's second root.

## [0.3.44] — 2026-09-11

### Changed
- Anchor bump carrying the handoff 0.3.2 and orchestrator 0.3.2 member pins.
- Release version-drift detection now refuses shallow, and the drift gate no longer accepts a replaced ref as evidence.

## [0.3.42] — 2026-09-10

### Changed
- Installing `workbay` now selects the corrected protocol, handoff, orchestrator, bootstrap, and system release lines as one exact-pin stack.

## [0.3.41] — 2026-09-03

### Changed
- Re-synced the `==` member pins after the orchestrator 0.2.25 bump.

## [0.3.40] — 2026-09-03

### Changed
- Re-synced the `==` member pins after the handoff 0.2.27 bump.

## [0.3.39] — 2026-09-03

### Changed
- Re-synced the `==` member pins across the stack after the protocol, orchestrator, bootstrap, and system bumps.

## [0.3.38] — 2026-09-02

### Changed
- Re-synced the `==` member pins across the stack after the protocol, handoff, orchestrator, bootstrap, and system bumps.

### Changed
- Re-synced the handoff member pin for the schema 37 delivery-claim release.

## [0.3.37] — 2026-08-24

### Changed
- Member pins: mcp-workbay-orchestrator 0.2.21, workbay-bootstrap 0.3.27.

## [0.3.36] — 2026-08-23

### Changed
- Anchor pin floor re-synced to workbay-bootstrap 0.3.26.

## [0.3.35] — 2026-08-23

### Changed
- Anchor pin floors re-synced to mcp-workbay-orchestrator 0.2.20 and workbay-system 0.3.25.

## [0.3.34] — 2026-08-22

### Changed
- Re-synced the exact member pins for this release.

## [0.3.33] — 2026-08-17

### Changed
- Exact `==` member pins re-synced to the bumped stack: mcp-workbay-handoff 0.2.18, mcp-workbay-orchestrator 0.2.18, workbay-bootstrap 0.3.24, workbay-system 0.3.23.
- `doctor`, `status` and `repair` default `--target` to cwd; `recorded` is repair-only on the install parser; CONSUMER.md matches the package default and v0.1.55.

## [0.3.32] — 2026-08-10

### Changed
- **README rewritten for humans.** The install surface documents `--with-remote` and `--with-embeddings`, the layout section is reflowed, and the private canvas member is described without naming its distribution (which the public-export scrub gate correctly refuses).
- **Pin sync** for the coordinated bump of the five drifted members.

## [0.3.31] — 2026-08-02

### Changed
- Anchor bump: sync member pins (workbay-protocol 0.2.3, mcp-workbay-handoff 0.2.16, mcp-workbay-orchestrator 0.2.16, workbay-bootstrap 0.3.22, workbay-system 0.3.21).

## [0.3.30] — 2026-07-28

### Changed
- Anchor bump: sync member pins (workbay-protocol 0.2.3, mcp-workbay-handoff 0.2.15, mcp-workbay-orchestrator 0.2.15, workbay-bootstrap 0.3.21, workbay-system 0.3.20).

## [0.3.29] — 2026-07-28

### Changed
- Anchor bump: sync member pins (workbay-protocol 0.2.3, mcp-workbay-handoff 0.2.15, mcp-workbay-orchestrator 0.2.14, workbay-bootstrap 0.3.21, workbay-system 0.3.20).

## [0.3.28] — 2026-07-22

### Changed
- Anchor bump: sync member pins (workbay-protocol 0.2.3, mcp-workbay-handoff 0.2.14, mcp-workbay-orchestrator 0.2.13, workbay-bootstrap 0.3.20, workbay-system 0.3.19).

## [0.3.26] — 2026-07-17

### Changed
- Anchor bump: sync member pins (mcp-workbay-orchestrator 0.2.12, mcp-workbay-handoff 0.2.10, workbay-bootstrap 0.3.19, workbay-system 0.3.18).

## [0.3.25] — 2026-07-16

### Changed
- Stack pins updated for workbay-bootstrap 0.3.18 (second-pass floor sync of the 0144 release train).

## [0.3.24] — 2026-07-16

### Changed
- Stack pins updated for the 0144 `grok-remote` release train (mcp-workbay-orchestrator 0.2.11, mcp-workbay-handoff 0.2.9, workbay-system 0.3.17).

## [0.3.23] — 2026-07-14

### Changed
- Anchor re-pin: `workbay-bootstrap` 0.3.17 (workbay-system 0.3.16 floor raise).

## [0.3.22] — 2026-07-14

### Changed
- Anchor re-pin: `mcp-workbay-orchestrator` 0.2.10 (per-class OS reserve so remote-API offload lanes admit on a low-RAM host) and `workbay-system` 0.3.16 (`os_reserve_remote_api_gib` contract knob).

## [0.3.21] — 2026-07-14

### Changed
- Pin bump for workbay-bootstrap 0.3.16 (raised workbay-system floor to 0.3.15).

## [0.3.20] — 2026-07-14

### Changed
- Pin bump for workbay-system 0.3.15 (stale tool/command surfaces retired from canonical skill bodies).

## [0.3.19] — 2026-07-14

### Changed
- Bump member pins: `mcp-workbay-handoff` 0.2.8, `mcp-workbay-orchestrator` 0.2.9, `workbay-bootstrap` 0.3.15, `workbay-system` 0.3.13.

## [0.3.18] — 2026-07-13

### Changed
- Bump member pins: `mcp-workbay-handoff` 0.2.7, `mcp-workbay-orchestrator` 0.2.8, `workbay-bootstrap` 0.3.14, `workbay-system` 0.3.12.

## [0.3.17] — 2026-07-12

### Changed
- Re-sync stack member pins for this release: `mcp-workbay-handoff` 0.2.6, `mcp-workbay-orchestrator` 0.2.7, `workbay-bootstrap` 0.3.13, `workbay-system` 0.3.11.

## [0.3.16] — 2026-07-11

### Changed
- Sync stack member pins for the coordinated release (bootstrap, system, protocol, MCP servers).

## [0.3.15] — 2026-07-10

### Changed
- Add an embeddings CLI facade over the `embedding_provision` gate and restore the SSOT operator docs for it.
- Roll up the semantic-reinjection heuristics fixes (sticky dedupe on selected status, delivery-proof, lane cache) and re-sync pins to the current handoff/orchestrator/bootstrap/system family.

## [0.3.14] — 2026-07-08

### Changed
- Re-sync anchor pin to workbay-bootstrap 0.3.10 (floor cascade).

## [0.3.13] — 2026-07-08

### Changed
- Re-sync anchor pins to mcp-workbay-orchestrator 0.2.4 and workbay-system 0.3.8 (coordinated bump).

## [0.3.12] — 2026-07-08

### Changed
- Re-synced anchor pins to workbay-bootstrap 0.3.9 for the coordinated release (handoff/orchestrator 0.2.3, system 0.3.7, bootstrap 0.3.9).

## [0.3.11] — 2026-07-08

### Changed
- Re-synced anchor pins to the coordinated release: mcp-workbay-handoff 0.2.3, mcp-workbay-orchestrator 0.2.3, workbay-system 0.3.7.

## [0.3.10] — 2026-07-08

### Changed
- Re-synced anchor pins to workbay-bootstrap 0.3.8 and workbay-system 0.3.6.

## [0.3.9] — 2026-07-07

### Changed
- Re-anchor pins to the coordinated release: mcp-workbay-handoff 0.2.2, mcp-workbay-orchestrator 0.2.2, workbay-bootstrap 0.3.7, workbay-system 0.3.5.

## [0.3.8] — 2026-07-04

### Changed
- Re-cut the front-door anchor after synchronizing the generated stack pins to the 2026-07-04 member versions (`workbay-protocol==0.2.1`, `mcp-workbay-handoff==0.2.1`, `mcp-workbay-orchestrator==0.2.1`, `workbay-bootstrap==0.3.6`, `workbay-system==0.3.4`).

## [0.3.7] — 2026-07-04

### Changed
- Re-pin the front-door stack to `workbay-bootstrap==0.3.6` and `workbay-system==0.3.4` for the refreshed git-only release.

## [0.3.6] — 2026-07-02

### Changed
- Re-cut the anchor release from current `main` to refresh the public mirror, shipping the release-tooling hardening (stale-tag audit/guard/prune + RELEASING playbook).

## [0.3.5] — 2026-07-01

### Changed
- Re-pin the anchor stack to `workbay-bootstrap==0.3.5` (dogfood self-target install fix).

## [0.3.4] — 2026-07-01

### Changed
- Re-pin the anchor stack to `workbay-system==0.3.3` and `workbay-bootstrap==0.3.4` (workbay-system 0.3.3 compaction single-source release).

## [0.3.3] — 2026-06-30

### Changed
- Bump anchor stack pins to `workbay-system==0.3.2` and `workbay-bootstrap==0.3.3`, shipping the git-only clone `--no-sources` fix.

## [0.3.2] — 2026-06-30

### Changed
- Bump anchor stack pins to `workbay-system==0.3.1` and `workbay-bootstrap==0.3.2`, shipping the overlay tooling parameterization.
