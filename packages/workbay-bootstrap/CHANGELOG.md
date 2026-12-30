# workbay-bootstrap

Condensed public changelog — internal references removed, one headline
per change. Auto-generated from the project's release notes.

## [0.4.68] — 2026-12-30

### Added
- Added an optional connection to a code map on the build host (`workbay_bootstrap.remote_cbm`), which never builds an index on the local computer and refreshes the map after new commits on `main` when its setting `auto_refresh` is switched on.

### Changed
- Recognized the raised time limits and the current launch line of the guard hooks as released settings during an upgrade.
- Synchronized `workbay-system>=0.4.73` and `workbay-protocol>=0.3.46` floors for WorkBay `v0.2.11`.

## [0.4.67] — 2026-12-25

### Added
- Accepted a permission rule with a wildcard only for a command that `workbay commands --json` lists with a fixed safe prefix (`mediated_safe_prefix`), at first `workbay lane reap --merged-only`.

### Changed
- Wrote `remote_agent.sh` and its companion files as regular files during adoption, and refreshed only copies that were not edited when WorkBay is upgraded.
- Repaired the file modes of `remote_agent.sh` and its companion files during an upgrade.
- Left unchanged projected files in place during a repair.
- Synchronized `workbay-system>=0.4.72` and `workbay-protocol>=0.3.46` floors for WorkBay `v0.2.10`.

### Fixed
- Recognized WorkBay guard hooks under their older launcher spelling, so an upgrade removes the second registration and keeps the hooks of the consumer repository.
- Reported guard hooks that are registered twice in the coherence check.
- Followed symbolic links to the managed Git hooks, so all their guards run.
- Checked `core.hooksPath` in `workbay-bootstrap doctor`.

## [0.4.66] — 2026-12-15

### Changed
- Synchronized `workbay-system>=0.4.71` floor for WorkBay `v0.2.9`.

## [0.4.65] — 2026-12-15

### Changed
- Updated audited `executable-ast@2` hook catalogues in `configured_hooks` and `native_launcher_surfaces` for WorkBay `v0.2.9` consumer installs.

## [0.4.64] — 2026-12-15

### Changed
- Added deterministic embeddings closure synchronization across WorkBay runtimes, repair-path embedding projection, native operator permission SSOT compilation, and Closed-Laptop doctor checks.
- Hardened bootstrap install-marker gates, 6-harness state-machine registry projection, and hotpath performance.
- Synchronized `workbay-protocol>=0.3.45` and `workbay-system>=0.4.70` floors for WorkBay `v0.2.9`.

## [0.4.63] — 2026-12-11

### Changed
- Synchronized `workbay-system>=0.4.69` floor for WorkBay `v0.2.8`.

## [0.4.62] — 2026-12-11

### Changed
- Made `workbay adopt-worktree` `env_specs` ordering deterministic and aligned runtime floors with `workbay-protocol>=0.3.44` and `workbay-system>=0.4.68`.

## [0.4.61] — 2026-12-10

### Changed
- Raised internal dependency floors (`workbay-protocol>=0.3.43`, `workbay-system>=0.4.67`) for WorkBay v0.2.7.

## [0.4.60] — 2026-12-10

### Changed
- Automatically advance strict `gitonly_closure_ref` pins on unambiguous package-mode forward upgrades while preserving fail-closed downgrade refusals.
- Hardened MCP health lifecycle checks, `configured_hooks` AST pins for package-mode hook fallback and remote-CLI guard, and `adopt` worktree handling.
- Updated `workbay-protocol` and `workbay-system` dependency floors for WorkBay v0.2.6.

## [0.4.59] — 2026-12-07

### Changed
- Added detached control-plane defaults, lean server profile syncing, and read-only host footprint checks.
- Added an atomic release-tag guard to prevent accidental update downgrades.
- Aligned doctor remedies with on-main classification and integration-ref resolution, and added threat-model permission auditing.

## [0.4.58] - 2026-12-05

### Fixed
- Handle read-only `0555` directories during macOS heuristics-canon tar sync.
- Remove the empty `PYTHONPATH` element from the install rehearsal and stage `host_reservation.py` and `workbay-lane-queue.timer` in its fixture remote.

### Changed
- Raise dependency floors to `workbay-protocol>=0.3.40` and `workbay-system>=0.4.64`.

## [0.4.57] - 2026-12-04

### Changed
- Write host observations, including worktree `remote_sha`, only to the gitignored `.workbay/host-receipt.json` and keep shared declarations in `.workbay-bootstrap.json`.

### Fixed
- Preserve prior local observations when a partial update rebinds a stale receipt, and support installs that use local mirror URLs.

## [0.4.56] — 2026-12-03

### Fixed
- Include `packages/workbay` in consumer virtual environment closure skew detection and remedy output.

## [0.4.55] — 2026-12-03

### Fixed
- Preserve install opt-ins, explicit hook profiles, and operator-managed MCP settings across reinstalls and updates.
- Track optional code graph ownership per harness and preserve Codex configuration and installation receipts on unchanged syncs.
- Record the canonical MCP transport and launch spec while redacting secret arguments and literal URL query values in the install ledger.
- Preserve each client's environment settings and restrict HTTP header replay to its original origin, refusing legacy entries with unverifiable origins.

## [0.4.54] — 2026-12-02

### Changed
- Unify opt-in harness and minimal-footprint `.workbay/state` layout installation, cull verified dead private helpers, and bump pinned `workbay-protocol>=0.3.36` and `workbay-system>=0.4.60` floors for WorkBay `v0.2.0`.

## [0.4.53] — 2026-12-01

### Changed
- Align installer/minimal-footprint followups and bump pinned `workbay-protocol==0.3.35` and `workbay-system==0.4.59` dependencies.

## [0.4.52] — 2026-11-30

### Changed
- Add opt-in `--harnesses` support and consolidated `.workbay/cache` layout while preserving one-release `/.workbay-cache` gitignore compatibility.

## [0.4.51] — 2026-11-30

### Fixed
- Preflight `.claude/settings.json` permission validation in memory before install writes and fix `/dev/fd` optional MCP probe `PYTHONPATH`.

## [0.4.50] — 2026-11-30

### Fixed
- Share SSOT `is_allowed_workbay_query_wildcard_rule()` between `permission_audit.py` and `claude_settings._validate_command_executing_allow_rules()` so shipped query-only `Bash(workbay <noun> <verb> *)` rules pass consumer `workbay install` without crashing while all action verbs, shell metacharacters, `?`/`[`, and variable overrides continue failing closed (`F32541`, `SSHG-HD-09`,).

## [0.4.49] — 2026-11-30

### Fixed
- Align `--with-codebase-graph` ledger parity and explicit missing-flag diagnostics in `bootstrap_surfaces` (`F32574`).
- Refresh `configured_hooks` Python 3.12 AST and shell digests, accept rendered fail-closed guard bindings, detect executable mode drift (`0644` vs `0755`), and repair hardlinked hook files atomically without mutating external aliases.
- Refresh `workbay-protocol` (`>=0.3.31`) and `workbay-system` (`>=0.4.55`) floors for WorkBay v0.1.108.

## [0.4.48] — 2026-11-30

### Fixed
- Forward `--with-codebase-graph` to plugin workflow generation for agy installs and harden inode-verified `bootstrap-writer.lock` retirement under `flock`.
- Record canonical agy activation and local workflow prompts in the reclaim ledger and fix plugin-relative hook coherence checks.
- Refresh protocol (`>=0.3.30`) and system (`>=0.4.54`) floors for WorkBay v0.1.107.

## [0.4.47] — 2026-11-26

### Changed
- Set the overlay dependency floor to the WorkBay v0.1.106 payload.

## [0.4.46] — 2026-11-26

### Changed
- Wave 1 & Wave 2 tech-debt trains (`agyv105train` + `agyv105w2train`): Add lifecycle-scoped `dev_temp` reaping and bootstrap subcommand hardening.
- Refresh the protocol and system dependency floors for WorkBay v0.1.105 and align bootstrap install and profile handling with the v0.1.105 runtime.

## [0.4.45] — 2026-11-26

### Changed
- Align query-only Claude permission rules and `permission_audit` `workbay_action_grant` enforcement with the universal `workbay <noun> <verb> --json` CLI.
- Refresh the protocol and system dependency floors for WorkBay v0.1.104 and align bootstrap install and profile handling with the v0.1.104 runtime.

## [0.4.44] — 2026-11-26

### Changed
- Add native Antigravity CLI (`agy`) harness projection support (`.agents/plugins.json`, `effective/agy/mcp_config.json`, hook adapter).
- Refresh the protocol and system dependency floors for WorkBay v0.1.103 and align bootstrap install and profile handling with the v0.1.103 runtime.

## [0.4.43] — 2026-11-26

### Changed
- Refresh the protocol and system dependency floors for WorkBay v0.1.102 and align bootstrap install and profile handling with the v0.1.102 runtime.

## [0.4.42] — 2026-11-23

### Changed
- Refresh the protocol and system dependency floors for WorkBay v0.1.101.

## [0.4.41] — 2026-11-23

### Changed
- Refresh the protocol and system dependency floors for WorkBay v0.2.0.

## [0.4.40] — 2026-11-23

### Changed
- Require workbay-system 0.4.42 so the bundled remote agent uses the updated boundary runtime.

## [0.4.39] — 2026-11-23

### Fixed
- Use uv copy mode for managed Git installs and same-tag reinstalls, including an HTTPS-to-SSH source change.
- Report a legacy launcher file occupying the lifecycle directory path as a doctor hold.

## [0.4.38] — 2026-11-22

### Changed
- Raise the protocol and system dependency floors for the v0.1.98 runtime.

## [0.4.37] — 2026-11-21

### Changed
- Raise the WorkBay system dependency floor to the scoped acceptance and remote boundary update.

## [0.4.36] — 2026-11-21

### Changed
- Require workbay-protocol 0.3.19 and workbay-system 0.4.37.

## [0.4.35] — 2026-11-21

### Changed
- Require workbay-protocol 0.3.18 and workbay-system 0.4.36.

## [0.4.34] — 2026-11-21

### Changed
- Require workbay-system 0.4.35 so package-source installs materialize the shared rescue verifier and matching remote transport.

## [0.4.33] — 2026-11-20

### Fixed
- Doctor exits with failure when it reports an embedding backfill gap.
- Lifecycle temporary cleanup is confined to owned, released scratch.

### Changed
- Maintenance task start uses the lifecycle guard, and remote execution uses a visible, stamped mode selection.

## [0.4.32] — 2026-11-12

### Fixed
- Install never copies `__pycache__` directories or `.pyc` files into a consumer.
- A plain reinstall keeps an installed `mcp-workbay-handoff[embeddings]` extra, read from the handoff tool's uv receipt, instead of dropping it.

## [0.4.31] — 2026-11-11

### Fixed
- The embedding backfill doctor counts only eligible source rows.

## [0.4.30] — 2026-11-11

### Changed
- Add the shared bootstrap-ledger view, dual-write the host receipt, and move the plain, pinned and descriptor readers onto it.
- Report the run's tracked changes with a path-limited commit recipe.

### Fixed
- Persist bootstrap writers from the tracked document, classify malformed receipts, and serialize the tracked MCP ledger payload rather than the overlaid host-fact view.

## [0.4.29] — 2026-11-09

### Changed
- Align protocol and system floors in the atomic WorkBay v0.1.89 member tuple.

## [0.4.28] — 2026-11-09

### Changed
- Align protocol and system dependency floors for the WorkBay v0.1.89 public snapshot.

## [0.4.27] — 2026-11-09

- Align bootstrap dependency floors with the qualified WorkBay v0.1.88 component set.

### Changed
- Require workbay-system 0.4.26 so linked consumers receive the matching shipped planning-review and deterministic anchor-lint surfaces with the v0.1.88 SDK family.

### Added
- Add `workbay-bootstrap provision-configured-hooks --target ABS [--check] [--json]`, lazily delegating to `workbay_bootstrap.configured_hooks.provision_configured_hooks(*, target: Path, check: bool = False)`.
- Add `workbay-bootstrap provision-hook-helpers --target ABS --helper advise-worktree-cd [--check] [--json]` to provision only missing shipped helper files and their local Python dependencies from the installed `workbay-system` payload.

## [0.4.25] — 2026-11-07

### Changed
- install, status and update accept only a complete git-only source closure (never a leaf clone, --no-sources or a versioned WorkBay ref), validated only for real WorkBay workspaces; ref-only package ledgers record the closure URL; one uvx predicate covers install and status; presync tolerates a non-UTF-8 pyproject.

## [0.4.24] — 2026-11-05

### Changed
- install preserves an existing managed MCP registration and server subset like update; package install records the closure ref its MCP tools were grounded from, following only this run's installed tools; doctor probes the handoff MCP serving interpreter for the embeddings extra and labels an inconclusive probe; the launcher probe imports its sibling helpers and degrades loudly; update help is copyable.

## [0.4.23] — 2026-11-03

### Changed
- Fix `workbay install --with-embeddings` leaving the orchestrator MCP unable to launch: every MCP tool environment now carries the handoff [embeddings] extra, and the post-install check proves the embeddings modules in each MCP console interpreter.

## [0.4.22] — 2026-11-03

### Changed
- Compile bytecode in the front-door, git-only closure and repair installers, and carry the reviewed native launcher pins for the updated launcher payload.

## [0.4.21] — 2026-11-03

### Changed
- Carry forward the qualified native launcher delivery in the v0.1.80 consumer stack.

## [0.4.20] — 2026-11-03

### Changed
- Add bounded refresh-native-launchers delivery and owner-aware lifecycle refresh with installed-provider validation and guarded rollback.

## [0.4.19] — 2026-10-28

- Update runtime dependency floors for this recovery release.

## [0.4.18] — 2026-10-27

### Changed
- Refresh the system dependency floor for package-consumer task-start support.

## [0.4.17] — 2026-10-27

### Changed
- Allow package-backed consumers to adopt linked worktrees from the installed workbay-system payload without a remote clone.
- Refresh the WorkBay system dependency floor.

## [0.4.16] — 2026-10-22

### Changed
- **Hook coherence resolves `sh -c` / `bash -c` wrapped hook commands.** The command substitution and `cd` set only the execution context, and the inner script paths are checked.

### Migration
- This release requires `workbay-system>=0.4.16,<0.5.0` and `workbay-protocol>=0.3.5,<0.4.0`.

## [0.4.15] — 2026-10-18

### Changed
- Maintain compatibility with workbay-system 0.4.15.

## [0.4.14] — 2026-10-16

### Changed
- **Requires `workbay-system>=0.4.14,<0.5.0`.** The system floor moves from 0.4.13 to the system release prepared with this version.

## [0.4.13] — 2026-09-27

### Changed
- **Re-pinned to `workbay-system` 0.4.13.** This picks up the corrected remote sandbox guidance.

## [0.4.12] — 2026-09-27

### Changed
- **Doctor reconciles installed hooks against the install receipt.** `workbay-bootstrap doctor` checks hook commands and mounted surfaces against the recorded receipt and renderer, reporting stale clones, skewed mounts and orphaned hook configuration.
- **Package installs materialize the shared workflow surfaces they record.** Install and update paths now keep managed workflow surfaces and their ledger entries aligned, so checks in consumer repositories do not pass for files that were never written.
- **Reinstall preserves the configured embeddings choice and state ownership.** A persisted embeddings opt-out remains disabled on reinstall, while initialization refuses to claim an unrelated handoff database and verifies the front-door embedding setup.
- **Git-only handoff installs preserve the ledger source and embeddings extra.** When `--remote-ref` is supplied without `--remote-url`, package resolution uses the ledger's closure URL and keeps `mcp-workbay-handoff[embeddings]` in the install request.
- **Runtime checks resolve the installed `uv tool` interpreter.** The resolver handles uv's relocatable shell console wrappers and avoids probing an ephemeral `uvx` environment as the managed server runtime.

## [0.4.11] — 2026-09-23

### Changed
- **Re-pinned to `workbay-system` 0.4.11.** This picks up the remote-dispatch cleanup fix and the measured VM admission guidance in the skills.

## [0.4.10] — 2026-09-21

### Changed
- Re-pinned to `workbay-system` 0.4.10 for the standalone-reap debounce fix.

## [0.4.9] — 2026-09-21

### Changed
- Requires workbay-system 0.4.9.

## [0.4.8] — 2026-09-20

### Changed
- Requires workbay-system 0.4.8.

## [0.4.7] — 2026-09-19

### Changed
- Requires workbay-system 0.4.7.

## [0.4.6] — 2026-09-18

### Changed
- Requires workbay-system 0.4.6.

## [0.4.5] — 2026-09-18

### Changed
- Install, update and repair write `codemap_mode: "available"` when the ledger has no explicit value, so the closed codemap-first hook no longer refuses every source query with `policy_missing`; explicit values are preserved.

## [0.4.4] — 2026-09-18

### Changed
- Install/update refuses an invalid `.mcp.json` instead of overwriting it; on-policy `embedding.env` is fully projected and malformed files are refused.
- Embeddings policy migration (E1) and the Claude/Codex install-update-repair environment gap (IO-01) are closed.

## [0.4.3] — 2026-09-16

### Changed
- mcp-sync validates every surface before writing, pins the consumer root once (macOS `F_GETPATH` uses a MAXPATHLEN buffer), and the atomic writer refuses symlinked or swapped config parents.
- Repair skips a refused MCP sync instead of reporting success; package update forwards the persisted gitonly closure URL/ref.
- Self-host protection: dogfood remote-ref defaults, self-host refusal, and shared labels for identical self-host payload surfaces.
- Install and review-pipeline.mk share one ownership model; manifest Claude adapters route through the shared path.
- Added the `WORKBAY_TEST_TIER` pytest plugin and package conftest.

## [0.4.2] — 2026-09-13

### Changed
- Stack pin refresh only: the `workbay-system` floor moves to 0.4.3.

## [0.4.1] — 2026-09-11

### Changed
- Stack pin refresh only.

## [0.4.0] — 2026-09-10

### Added
- Doctor now reports MCP launcher version skew, while installs preserve configured MCP environments and safely recognize identical repository payloads during materialization.

## [0.3.29] — 2026-09-03

### Fixed
- Install no longer promotes `embeddings_mode` out of scope; the setting is left exactly as the operator configured it.
- The tracked install ledger no longer records the run-local `git_writes` log (wall-clock `duration_ms`, host cwd, clone-vs-fetch argv).

## [0.3.28] — 2026-09-02

### Changed
- `stack_source` is validated as a whole and refused cleanly in the CLI, with validation errors caught at the CLI boundary and attestation fields checked.
- Release tags are cut annotated with provenance and guarded on push; `check_release_tag_provenance` verifies the tag being cut.
- Doctor `gitonly_mcp_tool_source` audits live uv receipts with `source_kind` scoping; manifest drift is a refresh note, while missing or unreadable receipts keep error severity and never clobber a diverged sidecar.
- Payload `settings.hooks.json` is adopted into the managed surface; `hook_command_unresolved` downgrades to a warning only on true orphans.

## [0.3.27] — 2026-08-24

### Changed
- Release tags are annotated with provenance and guarded on push; `check_release_tag_provenance` audits them; installs record `stack_source` ref and sha.
- Payload `settings.hooks.json` is adopted into the managed surface; `hook_command_unresolved` downgrades to a warning only on true orphans.
- Doctor `gitonly_mcp_tool_source` audits live uv receipts with `source_kind` scoping; manifest drift is a refresh note; missing or unreadable receipts keep error severity and never clobber a diverged sidecar.

## [0.3.26] — 2026-08-23

### Changed
- Floor-sync: require workbay-system >= 0.3.25 and mcp-workbay-orchestrator >= 0.2.20 (synced MCP pins).

## [0.3.25] — 2026-08-22

### Fixed
- **Git-only MCP install carries the declared FastMCP pin on argv.** `uv tool install --no-sources` does not inherit the handoff `fastmcp` specifier, so the install command now adds `--with <declared-pin>`.
- **Pin resolution now reads git-sourced member specs too (round-3 claude-01).** `--source package --remote-url <git-url> --remote-ref <tag>` installs (and any other git-only install whose member specs are all `git+...` pins) have no local checkout and no installed handoff metadata yet, so the pin used to be unreadable and the install hard-aborted.
- **Pin-unreadable abort now lands a receipt row + abort snapshot (round-3 claude-02).** `_install_gitonly_mcp_tools` re-wraps `DeclaredFastmcpRequirementError` into `InstallExecutionError` before it reaches `_execute_gitonly_mcp_tools_step`, so the step's `except DeclaredFastmcpRequirementError` arm never fired — the abort raised straight past the receipt/snapshot writer, and `repair`/doctor had no failed step to retry.
- **`gitonly_closure` no longer reimplements pin resolution (round-3 claude-04).** `_require_declared_fastmcp_requirement` duplicated the exact member-spec / git-ref / metadata / checkout-walk ordering that `_declared_fastmcp.resolve_declared_fastmcp_requirement` already owns (REF-09 — a future new pin source only needed adding once, but the duplicate meant it had to be added twice, and drifted).
- **Added a static three-way fastmcp specifier parity test (CL0816-MCPSPEC-R4REV-fixint-01).** `mcp-workbay-handoff`, `mcp-workbay-orchestrator`, and the private canvas member each declare their own `fastmcp` dependency specifier; a test now parses all three pyprojects directly and fails, naming every value, if any of them drifts from the other two.
- **Embedding-backfill-gap facet no longer crashes doctor() when `workbay_handoff_mcp` is unimportable (CL0816-SEMRET-R3REV-claude-02).** `_doctor_embedding_env_map`'s `merge_embedding_env` import is now guarded; an unimportable `embedding_env` module routes to the existing `instrument_unavailable` warning finding instead of raising.
- **`_doctor_embedding_artifacts` no longer diverges from the backfill-gap facet on whether the embeddings gate is disabled (CL0816-SEMRET-R3REV-claude-04).** The artifacts facet's disable check now delegates to `embedding_backfill_doctor._doctor_embeddings_disabled` (the same nonempty-process-overlay rule the backfill facet uses via `workbay_handoff_mcp.embedding_env.merge_embedding_env`) instead of its own presence-OR, non-quote-stripping check (`embeddings_disabled() or embeddings_gate_disabled_from_file(target)`).
- **The backfill-gap facet collapsed a genuinely-missing store module and a present-but-incomplete one to the same `instrument_unavailable` warning (CL0816-SEMRET-R3REV-claude-07b).** `_load_store_backfill_contract` now distinguishes `ModuleNotFoundError` (the store module, or a hard dependency like numpy, is not installed — an absent probe instrument, still `instrument_unavailable:` / warning severity) from a plain `ImportError` on an importable module missing an expected name (a real API-drift contract failure between this doctor and the store it pins, now `error` severity, no longer downgraded to a warning).

### Tests
- **The `_doctor_embedding_backfill_gap` facet's `gather_concepts()` branch is now exercised by a facet-level test (CL0816-SEMRET-R3REV-claude-05).** Every prior facet test seeded only `decisions` + `concept_embeddings`, so `_collect_concepts` always took the present-tables fallback; a real handoff.db has all `CONCEPT_BACKFILL_SOURCES` tables and takes the `contract.gather(conn, None)` branch instead.
- **`test_doctor_embedding_backfill_gap.py`'s hermetic-env fixture could leak a direct `os.environ` write past teardown (CL0816-SEMRET-R3REV-claude-06).** `monkeypatch.delenv(key, raising=False)` on an absent key registers no undo action, so a facet under test writing directly to `os.environ` (mirroring `apply_embedding_env`) survived teardown into the next test.

## [0.3.24] — 2026-08-17

### Added
- `--hooks none|recorded|repo|all` install and repair profile, and an `apply-hooks` verb whose `--target` defaults to cwd (as do `doctor`, `status` and `repair`).
- Doctor facet `embedding_backfill_gap` plus an opt-in make target.

### Fixed
- `apply-hooks --hooks none` is a 0-adapter no-op and prints a receipt saying so; `hook_adapter_drift` is skipped for `repair --hooks none`; `recorded` is repair-only on the install parser.
- git-spec credential scrubbing fails closed: bare `file:` URLs, empty-authority file URLs, malformed IPv6 authorities, and path or control-character payloads no longer leak userinfo.
- git-only install: `resolve_tool_python` rejects `/usr/bin/env` and non-Python interpreters, ordinary uv failures soft-defer while a CPE hard-aborts, and repair receipt polarity and non-convergence are surfaced.
- Doctor remediations name the `workbay` front door and `workbay apply-hooks`, and CONSUMER install docs are unified on v0.1.55.

## [0.3.23] — 2026-08-10

### Added
- **Embeddings-runtime drift guard.** `mcp-workbay-handoff[embeddings]` is declared on the root sync path and a doctor facet reports when the installed runtime has drifted from the declaration.

### Fixed
- **The embeddings runtime probe is bounded and fails closed on timeout.** It previously ran through an unbounded external call whose timeout was treated as "probably fine".
- **Harness alias retirement no longer destroys content.** Skill-markdown aliases are unlinked by inode, which fixes the crash on case-insensitive filesystems and stops a retirement pass from clobbering a file it merely shares a name with.
- **Doctor predicates no longer pass vacuously.** A "clean" verdict now requires positive evidence, and the tracked-source ignore-leak check is gated on the file actually being tracked.
- **Git-only first-call offline behaviour defers like prewarm**, with a repair arm, instead of failing the first call outright.

### Removed
- **The doctor public-index query path and `PYPI_URL`**, matching the protocol change above.

## [0.3.22] — 2026-08-02

### Fixed
- **Reinstall preserves receipt extras.** A reinstall dropped extras recorded on the install receipt; a missing reader floor is now read as absence rather than as a downgrade signal.
- **Probe-unavailable is a channel, not silence.** Five sites that swallowed an unavailable probe now thread the unavailable state through, so a degraded probe is distinguishable from a negative result.

## [0.3.21] — 2026-07-28

### Added
- **Doctor facet: codemap index freshness.** A stdlib-only mini-probe reports whether the codemap index matches the tree it indexes.

### Changed
- **Doctor verifies the runtime interpreter, not the front door.** Bootstrap now probes the interpreter the uv-tool console script actually runs.
- The git-only handoff install spec attaches `[embeddings]` as a PEP 508 name-extra on the runtime `--from` spec (opt-in via `package_extras`), so the optional embedding libs are resolvable from a git-only install instead of silently absent.

## [0.3.20] — 2026-07-22

### Changed
- Version-floor + monorepo pin sync for the coordinated release; no behavior change in this package.

## [0.3.19] — 2026-07-17

### Changed
- Install-surface wiring for the check-all cache (0126): seed `/.workbay-cache` in the consumer `.gitignore`, exclude `__pycache__`/`.DS_Store` from carved-child surface enumeration, recapture install goldens, and add a consumer-sim eval gate for the cache macro.

## [0.3.18] — 2026-07-16

### Changed
- Version floor sync for the 0144 release train (stack pins raised to mcp-workbay-orchestrator 0.2.11 / mcp-workbay-handoff 0.2.9 / workbay-system 0.3.17; no behavior change in this package).

## [0.3.17] — 2026-07-14

### Changed
- Raise the `workbay-system` floor to 0.3.16 so a bootstrap install hoists the `harness-protocol.yaml` carrying `orchestrator.host_memory.os_reserve_remote_api_gib`.

## [0.3.16] — 2026-07-14

### Changed
- Raise the `workbay-system` pin floor to `>=0.3.15,<0.4.0` (stale tool/command surfaces retired from canonical skill bodies).

## [0.3.15] — 2026-07-14

### Changed
- `apply-hooks` no longer crashes on a removed dispatch argument.
- Embedding-provision diagnostic distinguishes a genuinely missing package or `[embeddings]` extra from a code/version regression (a renamed or removed export), so the remedy is actionable instead of pointing at a reinstall that never fixes it; the `[embeddings]`-extra remedy no longer cites a nonexistent recipe.
- Add a `check-bootstrap` make target for the bootstrap suite.

## [0.3.14] — 2026-07-13

### Changed
- Reinject provisioning-coverage: cause-specific doctor readiness remedies + operator doc for the opt-in `[embeddings]` extra.
- Fresh-install suite-health fixes (0113); `version_of` drift probe now leaves `sys.path` unchanged (snapshot/restore around `exec_module`).
- Drop an internal plan token from the README that rode into wheel METADATA (privacy packaging gate).

## [0.3.13] — 2026-07-12

### Changed
- Suite-health hardening (0113): contain the `version_of_drift` `sys.path` mutation in `_import_installed_drift` via snapshot/restore around `exec_module` so the doctor probe leaves `sys.path` unchanged (regression test asserts no mutation).
- conftest autouse guard re-binds `workbay_bootstrap` submodules onto the parent package to contain dual-package cross-file monkeypatch pollution (green-in-isolation / red-in-full-suite ordering leak).
- `release_prepare` rederive-install-state docstring refresh (handoff self-heals via sync-on-run; gate/pyenv retired); embeddings gate-status contract + env-leak hermeticity tests; golden recapture.

## [0.3.12] — 2026-07-11

### Changed
- Portable self-host `provenance_key` so bootstrap provenance no longer pins to an absolute checkout path.
- Decouple the telemetry gate from the full doctor run and de-mutate the coherence check.
- Regenerate `.workbay-bootstrap.json` with portable provenance.

## [0.3.11] — 2026-07-10

### Changed
- Overlay-fence reconciliation: the fence reads lifecycle provenance, self-heal hook delivery moves to the `scripts/hooks` seam, and doctor covers Claude settings + dual-register residuals.
- Wire `ensure-agent-surfaces` opt-ins and `{{consumer_root}}` coherence into InstallRequest defaults.
- De-advisory telemetry freshness gate.

## [0.3.10] — 2026-07-08

### Changed
- Re-sync workbay-system floor to 0.3.8 (coordinated bump).

## [0.3.9] — 2026-07-08

### Changed
- Bump the `workbay-system` dependency floor to `>=0.3.7,<0.4.0` for the coordinated release.

## [0.3.8] — 2026-07-08

### Changed
- Git-write containment: guarded git-write choke point, fail-closed guard, cwd binding, mv/timeout/multivar handling, and worktree-config migration hygiene.
- Generated-surface provenance: `SURFACE_PROVENANCE` table, ignore entries derived from provenance, and doctor verifying derived surfaces by kind.

## [0.3.7] — 2026-07-07

### Changed
- Git-only package-mode installs now provision the MCP tools and the codex bridge, with a cwd-independent shim launcher.
- Restore profile-all execution for `mcp_servers=None` installs.
- Derive the managed-link clone path; drop the legacy hidden-state-directory guard branch.

## [0.3.6] — 2026-07-04

### Changed
- Carry the `workbay-protocol>=0.2.1` and `workbay-system>=0.3.4` floors for the refreshed git-only stack and current bootstrap install metadata.

## [0.3.5] — 2026-07-01

### Fixed
- `make dogfood` self-target (dogfood into the monorepo) no longer corrupts the shared workspace `.venv` or crashes.

## [0.3.4] — 2026-07-01

### Changed
- Carry the updated `workbay-system>=0.3.3` dependency floor (workbay-system 0.3.3 compaction single-source release).

## [0.3.3] — 2026-06-30

### Fixed
- Git-only install regression: pass `--no-sources` on the remaining `git_overlay` clone `uv` calls — the generated serve launcher (`_local_mcp_spec`), the env presync (`_presync_local_mcp_envs`), and the handoff retry command (`_build_local_handoff_retry_cmd`) — so the clone's workspace-source pins no longer break MCP provisioning / init-state.

### Changed
- Raise the `workbay-system` dependency floor to `>=0.3.2`.

## [0.3.2] — 2026-06-30

### Changed
- Raise the `workbay-system` dependency floor to `>=0.3.1` to pick up the overlay tooling parameterization.

## [0.3.1] — 2026-06-30

### Fixed
- Git-only install regression: `build_uv_tool_install_argv` now passes `uv tool install --no-sources`.

## [0.3.0] — 2026-06-29

### Changed
- Widen `workbay-system` requirement to `>=0.3.0,<0.4.0` for the coordinated 0.3.0 anchor cut.

### Added
- install-time embeddings consent prompt (default yes; `--no-embeddings` / non-interactive opt-out); `embeddings` `--status|--enable|--disable` SSOT gate in `.workbay/embedding.env`.
- `gitonly_closure` builds tag-pinned `uv tool install --with …` argv for MCP members; `install` / `install_plan` run one-time git-sourced MCP tool provisioning and record `gitonly_mcp_tools` on the receipt; `mcp_launch.py` prefers `.venv` then `uv tool` bins (loud serve failure without either).
- Idempotent embedding model auto-provision on `install` / `repair` (SHA-256 verified HF fetch, shared `~/.cache/workbay/models/<digest>/` cache, per-worktree `.workbay/embedding.env`); `provision-embeddings` verb; `--no-embeddings` opt-out; `doctor` `embedding_artifact_*` / `embedding_extra_absent` delivery-state.
- Convergent overlay `install` / `repair` (receipt-driven re-materialization from `.workbay-bootstrap.json`); atomic clone↔package mode-switch; confirm-then-act `clean` / `gc` filesystem reclaimer; `rules` and `guides` `component_kind` on the plugin override seam; `overrides relock` digest refresh; generator ledger surfaces (`scripts/generate_agent_workflows.py`, `config/agent-workflows/portable_commands.json`, `skills/`) recorded in the install manifest; portable Stop-hook adapter forms accepted by `doctor` / `repair` (`{{consumer_root}}`, `$CLAUDE_PROJECT_DIR`); explicit tracked-vs-overlay boundary checks (`tracked_overlay_boundary` findings).

## [0.2.1] — 2026-06-26

### Changed
- Packaging flatten: the stack version anchor is now the `workbay` front door (not `workbay-stack`).

## [0.2.0] — 2026-06-26

### Changed
- Regenerated managed MCP-server uvx pins (`mcp-workbay-handoff@0.2.0`, `mcp-workbay-orchestrator[bridge]@0.2.0`) and workspace-aware interpreter selection in the hook launchers.

## [0.1.0] — 2026-06-22

### Changed
- First release under the WorkBay name; the version line was reset to `0.1.0` for the new PyPI project (greenfield, single-maintainer).

## [0.11.0] — 2026-06-19

### Changed
- Raise `workbay-system` dependency floor to `>=0.5.0,<0.6.0` for ACE overlay 0.5.0 compatibility (stack pin alignment).
- Bump the generated default MCP launch pin to `mcp-workbay-handoff@0.13.3`, ensuring the published bootstrap wheel carries the handoff schema-skew self-heal release.

## [0.10.0] — 2026-06-12

### Added
- Cursor harness adapter: pin-surface emission, adopt/install plumbing, and MCP sync for the Cursor harness.

## [0.9.0] — 2026-06-11

### Changed
- Compositional Claude settings hooks: per-install overrides aggregate over the managed base; obsolete shared Claude hook flags removed from install plumbing with canonical-key migration dedup.
- Bump managed MCP-server uvx pins: `mcp-workbay-handoff@0.13.0`, `mcp-workbay-orchestrator[bridge]@0.7.0`.

## [0.8.10] — 2026-06-10

### Changed
- Build: migrate sdist build backend setuptools→hatchling with at-build privacy scrub (sdist-privacy sweep).
- Fix: bound the `run_doctor` stdio probe with `asyncio.wait_for` so a hung MCP server no longer stalls doctor.
- MCP launch pins moved to `mcp-workbay-handoff@0.12.9` / `mcp-workbay-orchestrator[bridge]@0.6.6`.

### Removed
- Removed `--install-claude-stop-hook`, `--install-claude-reinject-hook`, `--install-claude-error-hook`, and `--install-claude-error-hook-local`.

## [0.8.9] — 2026-06-08

### Changed
- Privacy: internal project ids scrubbed from shipped source.
- MCP launch pins moved to `mcp-workbay-handoff@0.12.8` / `mcp-workbay-orchestrator[bridge]@0.6.5`.

## [0.8.8] — 2026-06-07

### Fixed
- Grok plugin activation is now idempotent: a re-run where `grok plugin install` exits non-zero with "already installed" (same content hash already registered) is treated as success and reports the distinct `already_present` action instead of `failed`, so repeated `make dogfood` deploys no longer report a spurious grok activation failure.

## [0.8.7] — 2026-06-07

### Added
- The `--install-claude-error-hook` and `--install-claude-error-hook-local` opt-in flags write the bootstrap-managed PostToolUse(Bash) `capture-agent-errors` adapter into `.claude/settings.json` / `.claude/settings.local.json`.

## [0.8.6] — 2026-06-07

### Changed
- Re-cut of the unpublished 0.8.5 with the runtime `__version__` string synced to the package version; managed MCP pins moved to `mcp-workbay-handoff@0.12.6` + `mcp-workbay-orchestrator[bridge]@0.6.3`.

## [0.8.5] — 2026-06-07

### Changed
- MCP registration ownership is single-sourced from the canonical `mcp_servers.yaml` `registration` table.
- Plugin-tree integrity is self-describing: `plugin.json` must declare `mcpServers` exactly when a sibling `.mcp.json` exists; doctor flags both the declares-but-missing and stray-`.mcp.json` (dual registration) cases.

## [0.8.4] — 2026-06-06

### Added
- Canonical `HARNESS_PLUGIN_DELIVERY` registry as the single source of truth for per-harness plugin delivery, with `.get`-guarded registry access and a harness-key namespace comment.

### Fixed
- Reconcile stale managed gitignore blocks instead of leaving drift behind (REV17A2E2E-B-01); `adopt --check` now detects drift via leak-based probing.
- Ignore the materialized grok plugin tree; CONSUMER.md fence cleanup plus sentinel note.

## [0.8.3] — 2026-06-06

### Added
- Hook coherence gating on install/update with fail-open `_run_guard.py` wrapper, render injection + coherence self-check, and self-host mount repoint to live payload.
- Reinject-context SessionStart adapters with `supported_harnesses` schema, `--install-claude-reinject-hook[-local]` opt-ins preserved across update, and per-family `hook_adapters` doctor facet.

### Changed
- MCP launch pins bumped: `mcp-workbay-handoff@0.12.4`, `mcp-workbay-orchestrator[bridge]@0.6.1`.

## [0.8.2] — 2026-06-04

### Added
- **Doctor visibility for `source=local` managed surfaces:** doctor now diffs local content against the payload and classifies `local_redundant` (identical to current payload), `local_stale` (identical to an older payload revision — the update-starvation signature), or `local_override` (consumer-authored, informational only).
- **Install/update skip reporting:** every surface kept under local precedence is named (`skipped (local precedence): <path>`) plus an aggregate count, so a receipt that bumps `remote_ref` while local copies starve updates can no longer report silently.
- **Opt-in adoption — `repair --adopt-stale-local SURFACE`:** backs the local copy up under `.workbay/backup/<ts>/`, re-materializes the managed surface per source kind (symlink for git overlay, copy for package source; carved surfaces rebuild install's per-child form so carve-excluded children stay absent), and flips the receipt back to `source=shared`.

### Fixed
- Carved surfaces (`Makefile.d`, `scripts/workbay`) classify correctly: carve-excluded children are stripped from both comparison sides instead of every carved surface falling through to `local_override`.

## [0.8.1] — 2026-06-04

### Changed
- Re-cut of the unreleased 0.8.0 with the runtime `__version__` string synced to the package version; managed MCP server pin moved to `mcp-workbay-handoff@0.12.3`.

## [0.8.0] — 2026-06-04

### Added
- **Durable consumer recipe overrides:** always-effective plugin composition — marketplace pins now always target the `.workbay/generated/plugins/<plugin>/effective/` tree (recomposed as a passthrough copy of base when no overrides exist); skill patch mode via `git merge-file` 3-way merge; new `overrides` CLI surface (`status` / `accept-upstream`) with override lock bookkeeping; consumer migration on `install`/`update`.
- Primary override root resolution from adopted linked worktrees.

### Changed
- Dependency floors: `workbay-protocol>=0.2.0`, `workbay-system>=0.2.0`; managed MCP server pins moved to `mcp-workbay-handoff@0.12.3` and `mcp-workbay-orchestrator@0.6.0`.

## [0.7.2] — 2026-06-02

### Added
- **Linked-worktree overlay self-heal:** `adopt-worktree` re-runs the install materializer against a linked worktree with `clone=<primary>/.workbay/remote`; worktree-aware `doctor`/`repair` short-circuit emits a single `unadopted_worktree` finding; a managed sentinel-delimited `.gitignore` block keeps an adopted worktree's `git status` clean.

### Changed
- **Apply and `--check` share one surface enumeration.** New `iter_expected_surface_targets` is the single source of the surface/carve/exclusion rule consumed by both the materializer and `adopt._compute_drift`, so the drift guard can no longer desync from apply; the `_materialize_surfaces_copy` (package-install) path is single-sourced through the same helper.
- **Overlay-root resolver prefers a materialized overlay.** The upward walk skips an unmaterialized stray ancestor marker, falling back to the nearest marker so a genuinely un-materialized primary still fails loudly.
- **Relocation repoint (S3b, `revB-relocation-dangling-symlink-no-repoint`):** a dangling bootstrap-owned surface link (e.g.

### Notes
- `.claude-plugin/marketplace.json` continues to resolve via the tracked file + the adopted `.workbay/generated` symlink; `adopt` does not materialize it (S2 locks this contract).

## [0.7.1] — 2026-06-02

### Fixed
- **Default managed orchestrator pin realigned to `mcp-workbay-orchestrator@0.5.1`.** The 0.7.0 coordinated release published orchestrator 0.5.1 but left `DEFAULT_MCP_SERVERS` pinned at `@0.5.0`, so package-source / default-server installs launched the superseded 0.5.0 wheel via `uvx`.

## [0.7.0] — 2026-06-01

### Added
- **Package-source overlay delivery.** `install` / `update` can resolve the harness overlay from an installed `workbay-system` distribution (`source_kind="package"`) instead of a git clone, writing a `package`-kind `BootstrapManifest`.

### Changed
- **MCP launch decoupled from resolution.** Generated serve commands now use `uv run --no-sync` and the server venvs are pre-built at install time (`_presync_local_mcp_envs`), eliminating the cold-start re-sync race that overran the harness's 30s MCP connection timeout and registered zero tools.

### Removed
- **Runtime-path migration shim retired (Slice D cutover complete).** The legacy-runtime-tree migration helpers (`migrate_runtime_paths()`, `plan_runtime_path_migration()`) and the `legacy_runtime_path` `doctor` check are removed.

## [0.6.0] — 2026-05-30

### Changed
- **MCP server identity cutover (Slice B).** Default managed servers register under the canonical `workbay-handoff-mcp` / `workbay-orchestrator-mcp` names.
- **Default managed server pins bumped** to `mcp-workbay-handoff@0.12.0` and `mcp-workbay-orchestrator@0.5.0`.

### Added
- **Runtime path migration `.workbay/` → `.workbay/` and `docs/workbay/` → `docs/workbay/` (Slice D).** `migrate_runtime_paths()` / `plan_runtime_path_migration()` run on `install`/`update`: idempotent, archive-backed (a both-present collision moves the legacy tree aside rather than overwriting), dry-run-capable, and routed through the shared `workbay_protocol.paths` constants.

## [0.5.2] — 2026-05-20

### Changed
- **Bump the default managed handoff server pin** to `mcp-workbay-handoff@0.11.5` so fresh `workbay-bootstrap install` dogfood installs pick up the `ACTIVE TASK PLANS` task-plan-path fix by default.

## [0.5.1] — 2026-05-11

### Fixed
- **Stale shared-surface symlinks now repointed on rerun.** When a consumer was installed pre-v0.2.0 (legacy root layout `<clone>/<surface>`) and the layout subsequently moved into `<clone>/packages/workbay-system/<surface>`, the target-side `scripts/hooks -> ../.workbay/remote/scripts/hooks` symlink survived every subsequent `workbay-bootstrap install` because the pre-fix `points_into_clone` check still passed lexically for the broken resolved path.

## [0.5.0] — 2026-05-10

### Changed
- **Cross-harness install manifest is now the single source of truth for hook adapter wiring.** `config/agent-workflows/portable_commands.json` schema v2 introduces a top-level `hooks[]` array; install dispatches adapter rows through a manifest-driven walker (closed-set operation table) instead of bespoke per-harness writers.
- **CLI default profile flips back to `all`** so a no-argument `workbay-bootstrap install` materializes the full surface set out of the box — per-agent generated surfaces (`.claude/skills`, `.claude/commands`, `.github/prompts`, `.codex/skills`), shared overlay symlinks (`scripts/hooks`, `Makefile.d`, `scripts/workbay`, …), and the lifecycle hoist (`Makefile.d/lifecycle.mk` plus the sentinel-bracketed `-include` block).
- **The install manifest (`.workbay-bootstrap.json`) now records the active profile** under `manifest["profile"]` so downstream tools (`sync`, `doctor`, rehearsals) can reason about what the consumer installed without re-inferring it from the surface set.
- **Stop-hook wiring is fully opt-in across every harness shipped by the manifest.** The legacy `--harness-hook-scope` flag is replaced by four boolean flags: `--install-claude-stop-hook` (shared, checked-in `.claude/settings.json`), `--install-claude-stop-hook-local` (user-owned, gitignored `.claude/settings.local.json`), `--install-codex-stop-hook` (`.codex/hooks/stop.json`), and `--install-vscode-stop-hook` (`.vscode/agentic-stop-hooks.json`).

## [0.4.2] — 2026-05-10

### Changed
- **Bump default managed MCP server pins** to `mcp-workbay-handoff@0.11.1` and `mcp-workbay-orchestrator@0.4.5` so consumer repos pick up the fixes for multi-active CURRENT_TASK projection, import/export malformed-payload rejection, target_branch/worktree_path/plan_path preservation, and compaction env-var namespace consolidation under `AGENT_HANDOFF_COMPACTION_*` with `internal_*` kept as a deprecated alias by default.

## [0.4.1] — 2026-05-09

### Fixed
- **`--profile all` now performs the lifecycle hoist**.

### Changed
- **Default managed MCP servers are now version-pinned.** The built-in `--mcp-servers default` map writes `uvx mcp-workbay-handoff@0.11.0` and `uvx mcp-workbay-orchestrator@0.4.4` (rather than unpinned `uvx mcp-workbay-handoff` / `uvx mcp-workbay-orchestrator`) so consumer repos do not silently drift when PyPI advances independently of the overlay tag they bootstrapped against.
- **Raise `workbay-protocol` lower bound to `>=0.1.4,<0.2.0`** to match the floor pinned by `mcp-workbay-handoff` 0.11.0 and `mcp-workbay-orchestrator` 0.4.4 — the two packages bootstrap launches via `uvx` — so the bootstrap venv cannot resolve a protocol release older than what those servers import at startup.

## [0.4.0] — 2026-05-04

### Added
- **Install profile contract: `--profile {minimal,lifecycle,all}`** (implementation note.5.a).
- **Hoist `Makefile.d/plans.mk` + `git-plan-cat.sh` stub.** Consumer repos installed via `workbay-bootstrap` pick up `make plan-show / plan-edit / plans-list / plan-register` out of the box; the targets shell out to `uvx mcp-workbay-handoff` under the hood.

### Changed
- Bootstrap installs and rehearsals are validated against `mcp-workbay-handoff>=0.8.0` (the version that ships the `plan_resolve` / `plan_cli` surface targeted by the new make recipes).

## [0.3.1] — 2026-05-03

- **Raise `workbay-protocol` lower bound to `>=0.1.2,<0.2.0`.** Bootstrap's default install path invokes `uvx mcp-workbay-handoff`, which imports `workbay_protocol.branch_naming` at startup; the previous `>=0.1.0` floor let `uvx` resolve a protocol release missing the module, crashing init-state on a fresh install.
- **Install rehearsal pins six-hook surface + helper materialization.** `SHARED_GIT_HOOK_NAMES` now includes `pre-commit` (in addition to `post-checkout`, `post-commit`, `post-merge`, `post-rewrite`, `pre-push`); the install rehearsal test asserts that `core.hooksPath` resolves to the directory carrying all six executable hook scripts AND that the Python helper `scripts/hooks/check_branch_naming.py` (the delegate the post-checkout / pre-commit / pre-push hooks `exec`) is materialized alongside them.
- **Manifest renamed: `.workbay-overlay.json` → `.workbay-bootstrap.json` (schema_version bumped to 2).** Resolves a name collision with consumer repos that also use `.workbay-overlay.json` for unrelated config.
- **Managed MCP defaults now launch stdio servers.** The built-in `--mcp-servers default` map writes `uvx mcp-workbay-handoff --workspace-root .
- **`regenerate-task-views` harness hook contract dropped.** Bootstrap no longer materializes any Claude / VS Code / Codex hook wiring that invokes `regenerate-task-views`; `DASHBOARD.txt` is now auto-regenerated server-side inside `mcp-workbay-handoff` on every state-mutating MCP call.

## 0.3.0 — 2026-04-28

- **Install-time state provisioning.** `install` now runs the handoff server's `init-state` after surface/config materialization but before `core.hooksPath` is set, so a fresh install ends with a schema-current `.task-state/handoff.db` and `.task-state/exports/` ready for the first MCP call.
- **Required-surfaces refusal runs before the generator and init-state.** A failing required-surface check now leaves no `.task-state/`, no generated artifacts, and no manifest behind on disk, so refused installs no longer half-write the target.
- **`status` reports handoff state.** When the install registered MCP servers, `status` invokes `init-state --check` and appends the resolved `state_dir` / `db_path` / `exports_dir` / `schema_version` / `initialized` to the summary.
- **`doctor` flags missing `.task-state/handoff.db` as `state_drift`,** gated on `.mcp.json` being present in the manifest's `configs` array so config-only installs (`--no-mcp-servers`) do not produce false-positive drift.
- **`switch_task` cold-start fix.** `mcp-workbay-handoff` 0.5.0+ drops `BranchMismatchError` from `switch_task`; the cold-start cycle (register task → `switch_task` → first content write) now completes from any branch.

## 0.2.1 — 2026-04-26

- Add `pyyaml>=6` to runtime dependencies.

## 0.2.0 — 2026-04-26

- Resolve shared overlay surfaces and the agent-workflow generator under `packages/workbay-system/` (the workbay monorepo layout) with fallback to the clone root for legacy hoisted overlays.
- Rehearsal fixture (`fake_remote_with_generator`) now mirrors the real monorepo layout so this regression cannot return silently.
