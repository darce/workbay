# Environment Variables Registry

Canonical catalog of every environment variable read by the monorepo's runtime
code. Tests-only and dev-tooling-only knobs are listed in their own section so
operators can tell production knobs apart from test scaffolding.

> **Prefix conventions**
>
> - `WORKBAY_HANDOFF_*` — `mcp-workbay-handoff` runtime config (state
>   dir, render paths, write-context overrides, hook knobs).
> - `WORKBAY_*` — cross-cutting knobs owned by `workbay-system` (hook
>   protocol, branch-naming overrides, lane plumbing, lifecycle tooling).
>
> The legacy `AGENT_HANDOFF_*` / `AGENT_ORCHESTRATOR_*` / `AGENTIC_*` /
> `internal_*` env-var names are **no longer read** — the one-release alias shim
> was retired in `internal`. Set the canonical `WORKBAY_*`
> names only.

## How to add a new variable

1. Pick the prefix from the package that owns the read site
   (`WORKBAY_HANDOFF_*` for `mcp-workbay-handoff`, `WORKBAY_*` for
   `workbay-system`). Do not invent a new prefix.
2. Add a row to the appropriate table below with: name, type, default,
   one-line description, source file.
3. If the var configures the compaction subsystem, add the field to
   `workbay_handoff_mcp.compaction.CompactionSettings` and read it through
   `CompactionSettings.from_env()` — never via a fresh `os.environ.get`.
4. If the var has a typo-prone parser (int, enum), prefer Pydantic
   validation at the boundary so bad values raise rather than fall back
   to defaults silently.

## `WORKBAY_HANDOFF_*` — handoff runtime

| Name | Type | Default | Description | Source |
|---|---|---|---|---|
| `WORKBAY_HANDOFF_ACE_GUIDANCE_USED` | bool | unset | Marks that a turn already consumed the in-prompt agent-context guidance so the next prompt can omit it. | `mcp-workbay-handoff/src/workbay_handoff_mcp/api.py` |
| `WORKBAY_HANDOFF_COMPACTION_DISABLED` | bool | `0` | When truthy, silences the unified disable resolver: the compact-session Stop hook short-circuits with `compaction skipped: disabled (source=env)` and `compute_compaction_advisory` returns a `disabled=true,disabled_source="env"` envelope with no threshold/floor evaluation. Host-harness compaction is unaffected. The same surface is also writable per-task or workspace-default via the `compaction(operation="disable"\|"enable"\|"status")` MCP op, `mcp-workbay-handoff compaction --operation <op>` CLI, and `make compaction-disable\|compaction-enable\|compaction-status [TASK=<ref>]` operator wrappers. | `workbay-system/scripts/hooks/compact-session.py`, `mcp-workbay-handoff/src/workbay_handoff_mcp/compaction.py` |
| `WORKBAY_HANDOFF_COMPACTION_MIN_NEW_TURNS` | int (≥0) | _(retired)_ | **Retired** as a compaction trigger (implementation note / D1). No longer read from the environment; the field remains on `CompactionSettings` defaulting to `0` for backward compat only and does not gate compaction. | `mcp-workbay-handoff/src/workbay_handoff_mcp/compaction.py` |
| `WORKBAY_HANDOFF_COMPACTION_MIN_NEW_TOKENS` | int (≥0) | contract `threshold_tokens` | Sole compaction trigger gate: a compaction row is written once the encoded new-turn token count reaches the threshold. When unset, default resolves env → overlay `compaction.thresholds.tokens` → `harness-protocol.yaml` `compaction.threshold_tokens` → code constant. `0` skips every turn; `1` is the documented no-gate idiom; use `WORKBAY_HANDOFF_COMPACTION_DISABLED` to silence compaction entirely. | `workbay-system/scripts/hooks/compact-session.py`, `mcp-workbay-handoff/src/workbay_handoff_mcp/compaction.py` |
| `WORKBAY_HANDOFF_COMPACTION_THRESHOLD_TOKENS` | int (≥0) | contract `threshold_tokens` | Advisory token-threshold override (env > overlay > contract). Does not set the Stop-hook gate — use `MIN_NEW_TOKENS` for that; overlay `compaction.thresholds.tokens` feeds both advisory and gate defaults when the respective env vars are unset. | `mcp-workbay-handoff/src/workbay_handoff_mcp/compaction_contract.py` |
| `WORKBAY_HANDOFF_COMPACTION_THRESHOLD_CHARS` | int (≥0) | contract `threshold_chars` | Advisory char-threshold override (env > overlay > contract). | `mcp-workbay-handoff/src/workbay_handoff_mcp/compaction_contract.py` |
| `WORKBAY_HANDOFF_ACTIVE_TASK` | task_ref | unset | Pin active task attribution for compaction/reinjection hooks when multiple live rows share the workspace. Must name an existing live-active row (`in_progress`, `review`, or `blocked`); a pin naming a task that is no longer live (for example `done`) fails closed with a `ValueError` (`... is not a live active task`) and never falls back to another live task. MCP write paths still raise on ambiguity unless `task_ref` is explicit. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_primitives.py`, `workbay-system/scripts/hooks/compact-session.py`, `workbay-system/scripts/hooks/reinject-context.py` |
| `WORKBAY_HANDOFF_COMPACTION_NOTIFY` | bool | `1` (on) | Emit a user-visible one-line console notification when a compaction fires (Stop hook) and when prior context is re-fed at session start (reinjection). For `claude-code` the notification rides a `systemMessage` JSON envelope; other harnesses keep the stderr line / raw block. Set falsy to suppress the notification only (compaction/reinjection still run). | `workbay-system/scripts/hooks/compact-session.py`, `workbay-system/scripts/hooks/reinject-context.py` |
| `WORKBAY_HANDOFF_CURRENT_TASK_AUTO_REGEN` | bool | unset | Opt-in to server-side auto-regeneration of `CURRENT_TASK.json` after handoff writes. See `docs/CONSUMER.md`. | `mcp-workbay-handoff/src/workbay_handoff_mcp/config.py` |
| `WORKBAY_HANDOFF_CURRENT_TASK_PATH` | path | derived | Override the rendered `CURRENT_TASK.json` location. | `mcp-workbay-handoff/src/workbay_handoff_mcp/config.py` |
| `WORKBAY_HANDOFF_DASHBOARD_PATH` | path | derived | Override the rendered `DASHBOARD.txt` location. | `mcp-workbay-handoff/src/workbay_handoff_mcp/config.py` |
| `WORKBAY_HANDOFF_DEFAULT_AGENT` | string | derived | Stable agent identity used when MCP write payloads omit `actor.agent`. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_write_context.py` |
| `WORKBAY_HANDOFF_DEFAULT_BRANCH` | string | derived | Branch hint for write-provenance. When **both** this and `WORKBAY_HANDOFF_DEFAULT_COMMIT_SHA` (or paired `GITHUB_*` / `CI_*` fallbacks) are non-empty, `_detect_git_write_context` returns immediately without `git rev-parse`. Otherwise live git may override a branch-only hint. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_write_context.py` |
| `WORKBAY_HANDOFF_DEFAULT_COMMIT_SHA` | sha | derived | Commit-SHA hint for write-provenance. Participates in the same all-or-nothing short-circuit as `WORKBAY_HANDOFF_DEFAULT_BRANCH`; when only commit is set, live git may still supply branch and can overwrite commit when `git rev-parse HEAD` succeeds. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_write_context.py` |
| `WORKBAY_HANDOFF_DOCTOR_STRICT` | bool | unset | When truthy, `run_doctor()` treats warnings as failures. | `mcp-workbay-handoff/src/workbay_handoff_mcp/...` |
| `WORKBAY_HANDOFF_ENFORCE_BRANCH` | bool | `0` | Reject writes whose payload branch does not match the workspace branch. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_write_context.py` |
| `WORKBAY_HANDOFF_EMBEDDINGS_DISABLED` | bool | unset | When truthy, skips embedding provider resolve / auto-provision (kill-switch). Also written as a **file gate** into `.workbay/embedding.env` by `workbay embeddings --disable` (SSOT; `workbay-bootstrap embeddings` is a deprecated alias). **Two overlay rules:** hooks (`scripts/hooks/_envfile.load_embedding_env`) are presence-wins set-if-unset (an empty process value is already present, so the file is not applied); CLI (`apply_embedding_env`) and doctor (`merge_embedding_env`) use nonempty-process-overlay (empty process values lose to the file pin). See `workbay_handoff_mcp.embedding_env`. Status JSON exposes `process_env_disabled` + `effective_enabled`. | `workbay-bootstrap/embedding_provision.py`, `mcp-workbay-handoff/embeddings/provider.py`, `mcp-workbay-handoff/embedding_env.py`, hooks `_envfile.py` |
| `WORKBAY_HANDOFF_EMBEDDING_MODEL` | path | unset | Local ONNX model path for offline embeddings (hash-pinned). Overlay rules match `WORKBAY_HANDOFF_EMBEDDINGS_DISABLED`: hooks = presence-wins set-if-unset; CLI/doctor = nonempty-process-overlay via `workbay_handoff_mcp.embedding_env`. | `mcp-workbay-handoff/embeddings/provider.py`, `mcp-workbay-handoff/embedding_env.py` |
| `WORKBAY_HANDOFF_EMBEDDING_TOKENIZER` | path | unset | Local `tokenizer.json` path. Same two overlay rules as `WORKBAY_HANDOFF_EMBEDDING_MODEL` (`workbay_handoff_mcp.embedding_env`). | `mcp-workbay-handoff/embeddings/provider.py`, `mcp-workbay-handoff/embedding_env.py` |
| `WORKBAY_HANDOFF_EMBEDDING_MODEL_SHA256` | sha256 | pin | Expected model digest; fail-closed on mismatch. Same two overlay rules as `WORKBAY_HANDOFF_EMBEDDING_MODEL` (`workbay_handoff_mcp.embedding_env`). | `mcp-workbay-handoff/embeddings/model_pin.py`, `mcp-workbay-handoff/embedding_env.py` |
| `WORKBAY_HANDOFF_EMBEDDING_TOKENIZER_SHA256` | sha256 | pin | Expected tokenizer digest; fail-closed on mismatch. Same two overlay rules as `WORKBAY_HANDOFF_EMBEDDING_MODEL` (`workbay_handoff_mcp.embedding_env`). | `mcp-workbay-handoff/embeddings/model_pin.py`, `mcp-workbay-handoff/embedding_env.py` |
| `WORKBAY_HANDOFF_EXPORTS_DIR` | path | `.task-state/exports` | Destination for `export_handoff_state()` artifacts. | `mcp-workbay-handoff/src/workbay_handoff_mcp/config.py` |
| `WORKBAY_HANDOFF_HARNESS` | enum (`claude-code`/`codex`/`cursor`/`manual`) | `claude-code` | Harness label for compaction rows. Unknown values coerce to `manual`. | `workbay-system/scripts/hooks/compact-session.py` |
| `WORKBAY_HANDOFF_SKIP_BRANCH_ENFORCEMENT` | bool | unset | Bypass `WORKBAY_HANDOFF_ENFORCE_BRANCH` for the current process. Tests + bootstrapping. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_write_context.py` |
| `WORKBAY_HANDOFF_SKIP_SHA_VALIDATION` | bool | unset | Bypass commit-sha existence checks. Tests + bootstrapping. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_write_context.py` |
| `WORKBAY_HANDOFF_SKIP_WORKTREE_DERIVATION` | bool | unset | Bypass git-worktree derivation in write-context resolution. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_write_context.py` |
| `WORKBAY_HANDOFF_STATE_DIR` | path | `<workspace>/.task-state` | Override the SQLite + projection file root. Tests use this for isolation. | `mcp-workbay-handoff/src/workbay_handoff_mcp/config.py` |
| `WORKBAY_HANDOFF_TOOL_PROFILE` | string | derived | Tool-profile selector for the MCP server's tool surface. | `mcp-workbay-handoff/src/workbay_handoff_mcp/config.py` |
| `WORKBAY_HANDOFF_WORKSPACE_ROOT` | path | derived | Override workspace-root resolution when the consumer-root probe is ambiguous. | `mcp-workbay-handoff/src/workbay_handoff_mcp/config.py` |

On a successful `compact-session` Stop hook run, stderr preserves
`compaction_id=<id>` as the first line and then appends
`tokens_saved_estimate`, `input_chars`, `summary_chars`, and
`prose_residual_chars` as one `key=value` line each. Those receipt fields
describe the internal `session_compactions` artifact only; host-harness
compaction remains outside these environment knobs.

None of the `WORKBAY_HANDOFF_COMPACTION_*` vars (nor the writable per-task /
workspace DB enable/disable rows behind `compaction(operation=...)`) install a
harness Stop adapter. They only gate whether the compaction surface evaluates
and records once an adapter is already wired. Installing the automatic recorder
is a separate, opt-in step (`workbay-bootstrap install --install-<harness>-stop-hook`);
`make doctor LIFECYCLE_ARGS=--json` reports per-harness adapter wiring as
installed / drifted (`stop_adapters_drifted`) / optional-not-installed. See the
"Enabled vs wired" subsection of
`packages/workbay-system/docs/workbay/rules/development-workflow.md`.

## `WORKBAY_*` — cross-cutting

| Name | Type | Default | Description | Source |
|---|---|---|---|---|
| `WORKBAY_ALLOW_NONCONFORMING_BRANCH` | bool | unset | Opt-out of the branch-naming pre-commit gate for the current commit. | `workbay-system/scripts/hooks/check_branch_naming.py` |
| `WORKBAY_ALLOW_NONCONFORMING_BRANCH_REASON` | string | unset | Required when `WORKBAY_ALLOW_NONCONFORMING_BRANCH=1`; recorded with the override. | `workbay-system/scripts/hooks/check_branch_naming.py` |
| `WORKBAY_ALLOW_NONCONFORMING_BRANCH_PUSH` | bool | unset | Same opt-out, scoped to the pre-push hook. | `workbay-system/scripts/hooks/check_branch_naming.py` |
| `WORKBAY_ALLOW_NONCONFORMING_BRANCH_PUSH_REASON` | string | unset | Reason payload for the pre-push override. | `workbay-system/scripts/hooks/check_branch_naming.py` |
| `WORKBAY_HOOK_PROTOCOL_STRICT` | bool | unset | When truthy, `_protocol.validate_event` raises `SystemExit(2)` instead of logging on schema drift. | `workbay-system/scripts/hooks/_protocol.py` |
| `WORKBAY_LANE_ID` | string | unset | Worktree-lane identifier surfaced in write provenance. | `mcp-workbay-handoff/src/workbay_handoff_mcp/import_export.py` |
| `WORKBAY_TERMINAL_DISPOSE_ENABLED` | bool | `1` (on) | Kill switch for every force-delete rule (`-D`, rules 4, 6, 7, and 8) for every caller. Unset is on; set to `0`, `false`, `no`, or `off` to make those rules report-only. Safe `-d` deletion (rules 2 and 5) is never gated. `held_unique_work` is a keep rule; `undecidable` is no longer produced. | `mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/branch_reclaim_delete.py` |
| `WORKBAY_TERMINAL_DISPOSE_APPLY` | comma-list | `review_persisted,review_unproduced,never_started,superseded_tombstone` | Allow-list for disposition kinds whose rule uses `-D`. Other tokens are inert. `content_landed` and `superseded_by_sibling` remain report-only until an operator arms them. An empty value makes every `-D` rule report-only. | `mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/branch_reclaim_delete.py` |
| `WORKBAY_TOOL_ROSTER_POLICY` | `all` \| `skill` | `all` | Session-start MCP serving policy. `all` preserves the full pinned server surfaces; `skill` derives each server's whitelist from the resolved task roster, status defaults, activated domains, catalog, and `ALWAYS_SERVE`. Unknown values coerce to `all`. This is not an alias of `WORKBAY_HANDOFF_TOOL_PROFILE`. | `mcp-workbay-handoff/src/workbay_handoff_mcp/config.py`, `mcp-workbay-handoff/src/workbay_handoff_mcp/tool_roster.py` |
| `WORKBAY_HANDOFF_MCP_CONTENT_CARRIER` | `both` \| `structured` | `both` | Handoff MCP result format, fixed at server startup. `both` sends the full JSON envelope as text and structured content. `structured` sends the envelope as structured content and leaves a short text pointer. The managed Codex launcher sets `WORKBAY_HARNESS=codex` and selects `structured` based on the probe matrix. All other harnesses and launches with no harness set fall back to `both` and log a warning when `structured` is requested. | `mcp-workbay-handoff/src/workbay_handoff_mcp/api.py` |
| `WORKBAY_LANE_ID_ENV` | string | `WORKBAY_LANE_ID` | Indirection knob: name of the env var that actually carries the lane id. Lets callers redirect lookups. | `mcp-workbay-handoff/src/workbay_handoff_mcp/shared_primitives.py` |
| `WORKBAY_LANE_JAIL` | bool (`1` enables) | unset (disabled) | Opt-in switch for the macOS Seatbelt lane write-jail (adoption C). When set to `1` and the lane manifest declares a `grants` block, the lane agent CLI runs under `sandbox-exec` with writes restricted to the lane worktree, primary `.git/` plumbing, TMPDIR, tool caches, agent CLI state dirs, and granted extra paths. The jail degrades to unjailed (with one warn line, never failing dispatch) when unset, off macOS, when `sandbox-exec` is absent, or when the manifest has no `grants`. | `mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/lane_jail.py` |
| `WORKBAY_MIN_REMOTE_TOKEN_BUDGET` | int (raiser-only) | `120000` implement / `80000` review | Token-budget floor override for remote offload lanes. Applied as `max(kind_default, override)` so a value below the kind default cannot drop the floor. Non-integer values raise rather than silently keeping 120000/80000. Non-positive integers are ignored. | `mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/budget_floor.py` |
| `WORKBAY_CURSOR_BIN` | path | derived (`which cursor-agent`) | Absolute path to the Cursor CLI entrypoint for the `cursor-cli` backend. Resolution order is explicit ctor arg → this var → PATH lookup of **`cursor-agent`**. A path whose basename is bare `agent` is **refused**: both the Cursor and grok CLIs install an `agent` binary and they take incompatible flags, so PATH order would otherwise decide which vendor receives a turn. | `mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/adapters/cursor_cli.py` |
| `WORKBAY_CURSOR_MODEL` | string | `cursor-grok-4.5-high-fast` | Model slug the `cursor-cli` backend drives, and the pinned model of its `/wb-offload` profile. Cursor takes the model as a parameter, so harness and model are separate axes here (unlike `grok-cli`, where they coincide). Must name a **published** slug from `cursor-agent --list-models` — the grok family is `cursor-grok-4.5-{low,medium,high}` each with a `-fast` twin; there is no bare `grok-4.5`, and an unknown id is rejected outright. Cursor bakes reasoning effort into the slug, so a resolved effort **selects a different published slug** (`…-high-fast` + effort `low` → `…-low-fast`, preserving `-fast`); the bracket parameterization advertised in `cursor-agent --help` is **rejected** for these ids and is never emitted. Selection is a table lookup, never string surgery, so no effort can synthesize an unpublished id: the grok family publishes only low/medium/high, and a request for `xhigh` (which the shared resolver can produce automatically by escalating `high` on a retry) keeps the pin, logs a warning, and reports the effort the slug actually encodes. Models outside a family with published effort variants (`composer-2.5`, `claude-opus-4-8-thinking-high`) are never rewritten. Applies to an explicitly pinned model too — the offload profile pins one on every dispatch, so skipping pinned models would make effort selection dead code. Read at import time; junk values fall back to the default rather than aborting the backend registry import. | `mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/cursor_lane_config.py` |
| `WORKBAY_CURSOR_TIMEOUT` | int (seconds) | `900` | Wall-clock **ceiling** for one `cursor-cli` cycle, enforced by a process-group kill. This is the **only** bound this backend has — `cursor-agent` exposes no `--max-turns` — so its `/wb-offload` profile declares `adapter_timeout` rather than grok's turn+time pair, and a breach is a terminal cycle failure. The ceiling clamps both a lane's token-budget-derived per-cycle timeout and the omitted remote-lane timeout. An empty, non-numeric, or non-positive value falls back to `900` rather than raising, because a parse error could abort backend registration. | `mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/cursor_lane_config.py` |
| `WORKBAY_CURSOR_SANDBOX` | `enabled` \| `disabled` | unset (vendor config decides) | Forwards `--sandbox` to `cursor-agent`. Unset leaves the choice to cursor's own config; any **other** non-empty spelling **refuses the dispatch** rather than being ignored — silently dropping it would leave a `--force --trust` agent running unsandboxed while the operator believed a sandbox was active. Independent of `WORKBAY_LANE_JAIL`, which wraps the CLI in Seatbelt from the outside. | `mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/adapters/cursor_cli.py` |
| `WORKBAY_LIFECYCLE_UV_BIN` | path | derived | Override the `uv` binary used by lifecycle scripts (`task-start`, `slice-start`, etc.). | `workbay-system/scripts/workbay/lifecycle/uv_provisioning.py` |
| `WORKBAY_PROVISION_WEB` | bool (`1` enables; every other spelling is off) | unset (off) | Opt-in for lane bootstrap to provision npm in an app marked `.workbay-parked-web`. Only the literal `1` after stripping whitespace enables it, case-sensitive; unset, empty and all other values are off. Other package.json roots still provision. The root Makefile does not read this switch. Installed browser assets are already built and need no npm bootstrap. | `mcp-workbay-orchestrator/.../bootstrap_lane.py` |
| `WORKBAY_WORKTREE_BOOTSTRAP_CMD` | shell string | unset | Post-provision bootstrap command for linked worktrees. Set by the `task-start` Make recipe from `LIFECYCLE_WORKTREE_BOOTSTRAP`; empty disables. Run as `sh -c` with cwd = worktree root; best-effort (never rolls back `task-start`). | `workbay-system/scripts/workbay/lifecycle/handlers/task_start.py` |
| `WORKBAY_WORKTREE_BOOTSTRAP_TIMEOUT` | int (seconds) | `600` | Timeout for the worktree bootstrap subprocess. Returncode `124` on expiry. | `workbay-system/scripts/workbay/lifecycle/handlers/task_start.py` |
| `WORKBAY_REINJECT_BUDGET_CHARS` | int (>0) | `1500` | Caps the total stdout size of the `reinject-context` SessionStart block. Invalid values fail open with `reinject skipped: invalid budget`. | `workbay-system/scripts/hooks/reinject-context.py` |
| `WORKBAY_REINJECT_SOURCES` | comma-list | `compact,resume` | SessionStart `source` allow-list for the **generic** re-injection block. Use to add sources such as `startup` without changing hook code. | `workbay-system/scripts/hooks/reinject-context.py` |
| `WORKBAY_REINJECT_SEMANTIC` | bool | off | Master selection switch for the **semantic** arm. When truthy, SessionStart may append `relevant:` concepts — but only on `source=compact` with a non-empty `compaction_id`, and not when a prior **selected** sticky row already exists for `(task_ref, compaction_id)`. Resume/startup still emit the generic block only. | `workbay-system/scripts/hooks/reinject-context.py` |
| `WORKBAY_REINJECT_SEMANTIC_TOP_K` | int | `8` | Top-K concept count for the semantic `relevant:` line when semantic selection runs. | `mcp-workbay-handoff` reinjection config / SessionStart hook |

## Harness-owned knobs (consumed by the agent harness, not this repo)

Not read by monorepo code — the agent harness consumes them — but they directly
affect WorkBay MCP behaviour, so they are catalogued here for operators.

| Name | Type | Default | Description | Consumed by |
|---|---|---|---|---|
| `MCP_TIMEOUT` | int (ms) | `30000` (~30 s) | Wall-clock budget for an MCP server's stdio `initialize` → `tools/list` handshake at session start. On overrun the harness abandons the server and registers **zero** of its tools — silently, for the whole session. **Keep the default:** the implementation note launcher shim removes `uv run`'s cold project-resolution tail, so the handshake (app-build-bound, ~7–9 s warm; ≈12 s contended p≤8) clears it with wide margin; raising it only masks a slow launcher or a missing venv. See `docs/workbay/runbook-mcp-server-launch.md`. | Claude Code harness |

## Test + dev-only knobs

Read only from test fixtures or developer tooling. Production deployments
do not set these.

| Name | Use |
|---|---|
| `WORKBAY_DISABLE_PYTEST_PATH_GUARD` | Test harness escape hatch for `test_pytest_path_guard.py`. |
| `WORKBAY_RUN_ACCEPTANCE_SUITE` | Set to `1` to run the internal nested-suite acceptance (`test_plan0040_acceptance.py`). Skipped by default. Legacy alias `WORKBAY_RUN_DESCRIPTION_SERVICE_ACCEPTANCE` is honored for one release. |
| `WORKBAY_ACCEPTANCE_PYTHON` | Interpreter the implementation note acceptance nested suite runs under. Defaults to the dedicated `.venv-handoff` python; override to exercise a different real interpreter under load. |

## See also

- `docs/CONSUMER.md` — externally documented runtime knobs.
- `docs/UPGRADING.md` — upgrade notes that mention env vars at version
  boundaries.
- `workbay_handoff_mcp.CompactionSettings` — typed surface for
   `WORKBAY_HANDOFF_COMPACTION_*`. Add new compaction knobs there, not as
  fresh `os.environ.get` calls.
