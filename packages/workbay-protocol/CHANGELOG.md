# workbay-protocol

Condensed public changelog — internal references removed, one headline
per change. Auto-generated from the project's release notes.

## [0.3.47] — 2026-12-30

### Changed
- Synchronized the package version with the WorkBay `v0.2.11` public release tag.

## [0.3.46] — 2026-12-25

### Changed
- Loaded the review exports on first use, so a hook that imports the package no longer loads them.

## [0.3.45] — 2026-12-15

### Changed
- Added SwiftSyntax state-machine audit adapter, exhaustive path coverage buckets, fail-closed `incomplete_coverage` verdicts, and SQLite lexer-based state-machine scanning.
- Added harness-neutral MCP permission policy contracts, `.workbay/` state consolidation contracts, bounded convergence policy contracts, and ephemeral VM scratch reclaim contracts.
- Retired legacy `DASHBOARD.txt`, `CURRENT_TASK.json`, `.task-state/current/`, and `.task-state/DASHBOARD.d/` projections.

## [0.3.44] — 2026-12-11

### Changed
- Hoisted canonical `canon_path_scope` security/hook path vocabulary SSOT and added `WorkspaceStatePaths` N1 state-path resolver.

## [0.3.43] — 2026-12-10

### Changed
- Synchronized release version bump for WorkBay v0.2.7.

## [0.3.42] — 2026-12-10

### Changed
- Hardened state-machine audit scanner atomic-writer detection and aligned canonical registry machine definitions.
- Aligned elastic reasoning-effort routing contracts for remote control-plane backends.

## [0.3.41] — 2026-12-07

### Changed
- Added a declarative threat-model registry schema, deployment presets, semantic weakening rules, and review-impact scoping.
- Added detached control-plane bootstrap policy and fail-closed schema compatibility reading.
- Added elastic model-routing defaults and custody disposition state-machine coverage.

## [0.3.40] - 2026-12-05

### Added
- Add contracts for digest-verified canon routing and telemetry, and for implementation note lane DAGs and overlap checks.

### Changed
- Align canon pin verification with heuristics-canon `v0.31.1`.

## [0.3.39] - 2026-12-04

### Added
- Add `build_host_receipt` and `host_receipt_matches` to bind host observations to tracked bootstrap declarations.

### Changed
- Read worktree `remote_sha` from a matching `.workbay/host-receipt.json` and retain support for legacy ledgers and local mirror URLs.

## [0.3.38] — 2026-12-03

### Added
- Register six proven TLA+ state machines and `wave_supervisor_lifecycle`, bringing the canonical registry to 17 machines.

## [0.3.37] — 2026-12-03

### Added
- Add Linux arm64 routing and remote toolchain probes for compatible SwiftPM builds and tests, honoring explicit SDK and target-triple flags.
- Route Swift targets with Apple-specific or unverified native dependencies to macOS.

### Fixed
- Distinguish SSH transport failures from a reachable host with no runnable backend launcher.
- Update tool discovery for workflows that now use `retrieve_memory`.

## [0.3.36] — 2026-12-02

### Changed
- Unify `.workbay/state` layout and consumer root boundary resolution in `state_layout.py` and `release_store.py` (Minimal Footprint P2).
- Regenerate `compaction-summary.json` schema artifact and update Canon loader pin resolution for WorkBay `v0.2.0`.

## [0.3.35] — 2026-12-01

### Changed
- Add `workbay_protocol.lane_terminal` typed v1 models while keeping frozen `resource_lifecycle.py` byte-identical, add A2A Phase-0 contract models, and add `ToolSideEffectClass`, `TurnTimingBreakdown`, and `ValidationContract` Wave 2A protocol models.

## [0.3.34] — 2026-11-30

### Changed
- Add `release_store.py` global release store and `.workbay/cache` layout consolidation.

## [0.3.33] — 2026-11-30

### Changed
- Synchronized family version bump for `v0.1.110`.

## [0.3.32] — 2026-11-30

### Changed
- Advance `workbay-protocol` version for the WorkBay v0.1.109 Git release.

## [0.3.31] — 2026-11-30

### Changed
- Enforce harness-bound tool-serving carrier clamping for unprobed and Antigravity harnesses and retire legacy over-64-character MCP tool identifiers from the serving index.

## [0.3.30] — 2026-11-30

### Added
- Add `workbay_protocol.canon_pin` single-source-of-truth resolver (`resolve_canon_pin`, `read_canon_pin`, `manifest_file_digests`, `release_folder_name`) enforcing read-only published canon release links, folder-version agreement, and indexed file digest verification.

## [0.3.29] - 2026-11-27

### Added
- Define shared canon lint contracts for adapter configuration, provenance, structured findings and errors, CLI exit codes, and decision advisories.

## [0.3.28] — 2026-11-26

### Changed
- Advance the protocol package version for the WorkBay v0.1.105 Git release.

## [0.3.27] — 2026-11-26

### Changed
- Add `workbay_protocol.cli_contract` (`ExitCode` 0..6 and universal `workbay <noun> <verb> --json` envelope contracts).
- Advance the protocol package version for the WorkBay v0.1.104 Git release.

## [0.3.26] — 2026-11-26

### Changed
- Add Antigravity CLI (`agy`) harness and `agy-remote` backend protocol contracts.
- Advance the protocol package version for the WorkBay v0.1.103 Git release.

## [0.3.25] — 2026-11-26

### Changed
- Advance the protocol package version for the WorkBay v0.1.102 Git release.

## [0.3.24] — 2026-11-23

### Changed
- Advance the protocol package version for the WorkBay v0.1.101 Git release.

## [0.3.23] — 2026-11-23

### Changed
- Advance the protocol package version for the WorkBay v0.2.0 Git release.

## [0.3.22] — 2026-11-23

### Changed
- Advance the protocol package version for the WorkBay v0.1.99 Git snapshot.

## [0.3.21] — 2026-11-22

### Changed
- Advance the protocol package tag for the WorkBay v0.1.98 Git snapshot.

## [0.3.20] — 2026-11-21

### Changed
- Align the protocol package tag with the v0.1.97 mirror snapshot.

## [0.3.19] — 2026-11-21

### Changed
- Prepare the protocol package for WorkBay v0.1.96.

## [0.3.18] — 2026-11-21

### Changed
- Reissue the protocol package for WorkBay v0.1.95.

## [0.3.17] — 2026-11-21

### Changed
- Reissue the protocol package at a new version for the WorkBay v0.1.94 release.

## [0.3.16] — 2026-11-20

### Changed
- Remote execution has one visible, stamped mode authority; review and ACE use result collection and null mode policies are refused.
- Reclaim decisions require explicit residue facts and generation confirmation, and ignored content requires per-request native cache proof.
- On hosts with GNU timeout, remote routing and driver startup share one bounded deadline with typed refusals; BusyBox timeout hosts are not covered by this bound.

## [0.3.15] — 2026-11-12

### Changed
- Reissue the protocol member in the immutable WorkBay v0.1.92 tuple; protocol behavior is unchanged.

## [0.3.14] — 2026-11-11

### Changed
- Reissue the protocol member in the immutable WorkBay v0.1.91 tuple; protocol behavior is unchanged.

## [0.3.13] — 2026-11-11

### Changed
- Add the shared bootstrap-ledger view and read the protocol readers through it, so every member reads one tracked ledger plus the host-fact receipt.

## [0.3.12] — 2026-11-09

### Changed
- Reissue the protocol member in the immutable WorkBay v0.1.89 snapshot; protocol behavior is unchanged.

## [0.3.11] — 2026-11-09

### Changed
- Reissue the protocol member in the immutable WorkBay v0.1.89 public snapshot; protocol behavior is unchanged.

## [0.3.10] — 2026-11-09

- Qualify the shared protocol with the assembled WorkBay v0.1.88 component set.

### Changed
- Metadata-only revision aligning the protocol package with the new v0.1.88 family tags; the protocol runtime and schemas are unchanged.

## [0.3.8] — 2026-11-07

### Added
- Plugin effective-lock entries gain the optional current_base_projected_digest and effective_projected_digest fields (schema regenerated), so overrides status and the stale-override warnings compare a recorded digest with the current base in the same projected link space (FU-153-5).

## [0.3.7] — 2026-11-03

### Changed
- Ship the shared lifecycle and ownership contracts used by the qualified native delivery stack.

## [0.3.6] — 2026-10-27

### Changed
- Add shared lexical resolution of WorkBay state, cache and temporary paths.

## [0.3.5] — 2026-10-22

### Added
- **`workbay_protocol.review_impact` holds the review scope v2 predicates.** It is re-exported as a submodule.
- **Formatting, lint and style findings are follow-ups.** A finding in a format-stage category is always a follow-up with reason `format_stage`, whatever its impact tag or severity.

### Changed
- The generated tool-serving index lists the new orchestrator `host_reservation` tool.

### Migration
- Consumers of `review_impact` need `workbay-protocol>=0.3.5`.

## [0.3.4] — 2026-10-13

### Added
- `workbay_protocol.lifecycle_coordination` provides shared writable lifetime leases and bounded exclusive check/delete fences on canonical resources.

### Migration
- Consumers that need `workbay_protocol.lifecycle_coordination` must require `workbay-protocol>=0.3.4`.

## [0.3.3] — 2026-09-27

### Changed
- **The generated tool-serving index reflects the current MCP surfaces.** `tool_serving_index.py` now includes the registered handoff and orchestrator tool names, including the bounded `lane_status` surface, so skills resolving tools through the index see the same names the servers expose.

## [0.3.2] — 2026-09-21

### Fixed
- **The generated tool-serving index omitted the registered `lane_dag` orchestrator tool.** `tool_serving_index.py` had never been synced after `lane_dag` was registered, so any skill resolving tools through the index saw the tool as absent while the server served it.

## [0.3.1] — 2026-09-18

### Changed
- Embeddings policy and migration: the operator embedding policy is persisted and migrated (E1).
- `ModeRead` / `load_codemap_mode` read the codemap mode with fail-loud typed errors (C1).

## [0.3.0] — 2026-09-10

### Added
- Canonical reasoning-effort constants and strict validation now expose the explicit `max` effort to downstream dispatchers without silently rewriting invalid input.

## [0.2.7] — 2026-09-03

### Added
- A shared `ok=false` response-envelope contract.

## [0.2.6] — 2026-09-02

### Changed
- Regenerated `tool_serving_index`: the header now names the real regeneration command (`python3 scripts/tool_serving_index.py sync`) instead of a make target that no longer exists, and `SHARED_TOOL_NAMES` is documented as the verified intersection of the two server tool-name sets.
- Expanded the tool-serving-index tests to pin the generated surface against both server tool-name sets rather than sampling it.

### Added
- **`tool_serving_index` — generated `SLUG_MCP_TOOLS`, `HANDOFF_TOOL_NAMES`, `ORCHESTRATOR_TOOL_NAMES`.**
- **`convergence` — terminal-convergence contracts.** `WorkerOutcomeV2`, `ReviewAttemptOutcomeV2`, `CandidateDisposition`, `CandidateControlState`, `CandidateEvent`, `MergeCapability`, `LaneContextPacket`, `ShipStage`, `ShipCleanupPostcondition`, `admit_candidate_transition`, `TransitionAdmission`, and `TransitionRefusedError` are the shared exact-SHA types and state-first transition function for terminal convergence.

### Changed
- **Tool-serving index readers fail closed.** Skill manifests must be top-level mappings with a valid `mcp_tools` list, and server entries must use a direct `ToolEntry("<literal>", ...)` call.
- **Tool-serving drift diagnostics are explicit.** `check` distinguishes `CORRUPT`, `ABSENT`, and `DRIFT` generated-index states, while generated `SHARED_TOOL_NAMES` records the verified overlap between both server rosters.
- **Convergence schema/runtime parity.** `MergeCapability.consumed_at` and `LaneContextPacket.server_started_at` share the aware RFC3339 contract with review-attempt timestamps.

## [0.2.4] — 2026-08-10

### Added
- **`branch_naming` — plan-segment branch and lane identity.** A new `workbay_protocol.branch_naming` module is the single owner of the `plan<NNNN>-<id>` mint and its already-prefixed guard, so a plan-bound task yields the same branch and lane id everywhere instead of each caller re-deriving it.

### Changed
- **Handoff-state paths refuse to mint a DB outside a git checkout.** `paths` now steers handoff state away from `.workbay` and warns when a database would be minted from a non-git location, which is the shape that produced the 0-byte decoy DB.

### Removed
- **`PYPI_URL` and the doctor public-index query path.** The public index is retired as a distribution channel; the constant and the code that queried it are gone rather than left dead.

## [0.2.3] — 2026-07-22

### Changed
- Version bump for the coordinated release; no contract surface changes.

## [0.2.2] — 2026-07-11

### Changed
- Version bump for the coordinated release; no contract surface changes.

## [0.2.1] — 2026-07-04

### Changed
- Refresh the git-only contract payload metadata for the current WorkBay stack and publish the distribution contract in the 0.2.1 tag.
- Delivery is git-only from `darce/workbay` tags; no PyPI publish path for stack members.

## [0.2.0] — 2026-06-26

### Changed
- Coordinated 0.2.0 stack release.

## [0.1.0] — 2026-06-22

### Changed
- First release under the WorkBay name; the version line was reset to `0.1.0` for the new PyPI project (greenfield, single-maintainer).

## [0.3.0] — 2026-06-11

### Changed
- Branch/worktree naming contract embeds the implementing plan id in feature branch and worktree names; lifecycle ref resolution recognizes the plan-id suffix.

## [0.2.8] — 2026-06-10

### Changed
- Build: migrate sdist build backend setuptools→hatchling with at-build privacy scrub (sdist-privacy sweep).

## [0.2.7] — 2026-06-08

### Changed
- Privacy: internal project ids scrubbed from shipped source.

## [0.2.5] — 2026-06-07

### Fixed
- Re-cut of 0.2.4, whose published wheel was corrupted by the public-export scrub: the case-insensitive inline prefix regex matched `internal` inside identifiers and renamed `BranchClassification` to `BranWORKSTATElassification` in `branch_naming`.

## [0.2.4] — 2026-06-07

### Changed
- Re-cut of the unpublished 0.2.3 with the runtime `__version__` string synced to the package version.

## [0.2.3] — 2026-06-07

### Changed
- `StructuredSummary.harness` literal gains `grok` (for parity with the canonical compaction-contract harness list).

## [0.2.2] — 2026-06-06

### Added
- `BootstrapManifest` stack provenance fields (`stack_distribution`, `stack_version`, `stack_members`) and a package-source update path with `--remote-ref` optional (validated post-manifest-load).

## [0.2.1] — 2026-06-04

### Changed
- Re-cut of the unreleased 0.2.0 with the runtime `__version__` string synced to the package version.

## [0.2.0] — 2026-06-04

### Added
- **Durable consumer recipe overrides:** new `plugin-override-manifest.json` and `plugin-override-lock.json` schemas plus expanded `bootstrap-manifest.json` fields covering the override root, effective plugin tree, and `global_instructions` propagation.
- `bootstrap.py` helpers for resolving and validating override manifests/locks used by `workbay-bootstrap` composition and `overrides` subcommands.

## [0.1.7] — 2026-06-01

### Added
- **`BootstrapManifest` gains a `source_kind` discriminator.** New `source_kind: "git_overlay" | "package"` field (default `"git_overlay"`) plus `package_version`, with `remote_url` / `remote_ref` / `remote_sha` now optional.

### Removed
- **Legacy runtime-path symbols retired (Slice D cutover complete).** `LEGACY_RUNTIME_ROOT_DIRNAME`, `LEGACY_DOCS_MIRROR_DIR`, and `RUNTIME_PATH_RENAMES` are removed from the public surface.

## [0.1.6] — 2026-05-30

### Added
- **`workbay_protocol.paths` — single source of truth for the runtime root and docs mirror (Slice D).** New module exporting `RUNTIME_ROOT_DIRNAME` (`.workbay`), `DOCS_MIRROR_DIR` (`docs/workbay`), their `LEGACY_*` counterparts (`.agentic` / `docs/workbay`), `RUNTIME_PATH_RENAMES`, `CONTRACTS_DIR`, `RULES_DIR`, `HARNESS_CONTRACT_RELPATH`, `INSTRUCTIONS_RELPATH`, and the `docs_mirror_path()` / `runtime_root_path()` helpers.

### Notes
- Coordinated rebrand release with `mcp-workbay-handoff` 0.12.0, `mcp-workbay-orchestrator` 0.5.0, and `workbay-bootstrap` 0.6.0.

## [0.1.5] — 2026-05-10

### Changed
- **Coordinated release with `mcp-workbay-handoff` 0.11.1, `mcp-workbay-orchestrator` 0.4.5, and `workbay-bootstrap` 0.4.2** to ship fixes for multi-active CURRENT_TASK projection, malformed import-payload rejection, target_branch/worktree_path/plan_path preservation, and compaction env-var namespace consolidation under `AGENT_HANDOFF_COMPACTION_*`, with `internal_*` retained as a deprecated alias.

## [0.1.4] — 2026-05-08

### Added
- **Branch-grammar registry** under `workbay_protocol.branch_naming`.

## [0.1.3] — 2026-05-04

### Changed
- Documentation refresh and minor packaging maintenance to support the coordinated release.

## [0.1.2] — 2026-05-03

### Added
- **`workbay_protocol.branch_naming` is now a documented public module**.
- `TASK_REF_RE` — canonical regex describing the conforming feature-branch grammar (`feature/<task-ref>-<slug>`, lowercase, must contain at least one digit).
- `derive_task_ref_candidates(branch_name)` — yields every digit-bearing prefix from longest to shortest (used by the "did you mean" suggestion in the post-checkout warn).
- `format_suggested_branch_name(task_ref)` — render a conforming branch name from a registered task ref.
- The README declares `branch_naming` as a ✅ v0.1.0 schema row so external consumers can pin against the published surface.
