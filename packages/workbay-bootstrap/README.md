# workbay-bootstrap

Git-sourced CLI that hoists the shared workbay-system surface
(typed protocol, two MCP servers, hooks, skills, generated agent
workflows) into consumer repositories. Lives inside
[`darce/workbay`](https://github.com/darce/workbay).

Consumers run `workbay-bootstrap install --target /path/to/repo` once; it
clones the monorepo, materializes the overlay, and registers both
managed MCP servers (`mcp-workbay-handoff`, `mcp-workbay-orchestrator`)
across `.mcp.json`, `.vscode/mcp.json`, and `.codex/config.toml`. No
hand-edits required.

## Install

Git-only delivery from the public mirror
[`darce/workbay`](https://github.com/darce/workbay). Pin a released monorepo
tag for reproducibility.

**Preferred consumer path** is the front door (`workbay`) via
`scripts/install-workbay-cli.sh` — see the monorepo
[`README.md`](../../README.md) and [`docs/CONSUMER.md`](../../docs/CONSUMER.md).
That path installs the full runtime closure and exposes `workbay install`,
which delegates here.

### Bootstrap CLI only (narrower tool)

When you specifically want `workbay-bootstrap` on `$PATH` without the front
door, use the manual git closure (escape hatch; kept in
[`docs/CONSUMER.md`](../../docs/CONSUMER.md)):

```bash
REF=v0.1.55
R="git+https://github.com/darce/workbay.git@$REF"
uv tool install --no-sources --force --link-mode copy \
  --with "$R#subdirectory=packages/workbay-protocol" \
  --with "$R#subdirectory=packages/workbay-system" \
  --from "$R#subdirectory=packages/workbay-bootstrap" \
  workbay-bootstrap
workbay-bootstrap install --target /path/to/your/repo --remote-ref "$REF"
# From the consumer root, status/doctor/repair default to cwd.
workbay-bootstrap status
workbay-bootstrap doctor
# workbay install defaults --source package; --hooks none|repo|all (recorded is repair-only)
```

Use `--link-mode copy` for manual tool installs that supply the lifecycle
payload. The lifecycle check requires single-link installed files. Reinstall
with copy mode if the finding identifies a hardlinked provider file.

### From the monorepo source tree (development)

Use Python 3.12 or later and a validated full checkout with its `uv.lock`.
Run from the workspace root:

```bash
cd /path/to/workbay
uv sync --locked --all-packages --extra dev
source .venv/bin/activate
```

This keeps all eight WorkBay members editable from the same workspace using
`tool.uv.sources` and the lockfile. A leaf `pip install -e` does not honor those
source mappings and leaves sibling WorkBay requirements unbound. Third-party
dependencies may still use the package index or cache.

> **Hardlink warning on first install?** If you see
> `Failed to hardlink files; falling back to full copy`, your `uv`
> cache and tool dir live on different filesystems. The install still
> succeeds; silence the warning with `export UV_LINK_MODE=copy` in
> your shell profile.


### Embedding model auto-provision (C1)

By default, `install` and `repair` provision the pinned `gte-base-en-v1.5` int8
ONNX model: SHA-256 verified download into `~/.cache/workbay/models/<digest>/`,
then `.workbay/embedding.env` (artifact paths + digests +
`WORKBAY_REINJECT_SEMANTIC=1`). Hooks and the MCP launcher load that file
set-if-unset. Interactive `install` / `repair` prompt **Enable semantic embeddings? [Y/n]** (default yes); `--no-embeddings` or a **no** answer opts out. Non-interactive runs default to enabled unless `--no-embeddings` is set.

Post-install, use `workbay embeddings --status|--enable|--disable` from the worktree root as the SSOT toggle (implicit cwd; idempotent writes to `.workbay/embedding.env`). `workbay-bootstrap embeddings --target <path> …` remains a deprecated alias. Harnesses also ship `/workbay` (Claude -> `AskUserQuestion` menu; other harnesses -> `/workbay embeddings <on|off|status>`).

Pass `--no-embeddings` or set `WORKBAY_HANDOFF_EMBEDDINGS_DISABLED=1` to skip provisioning. `doctor` reports `embedding_artifact_*` delivery-state.

Semantic reinjection readiness has **two halves**: (1) model
artifacts — `workbay-bootstrap provision-embeddings --target <repo>` downloads
the pinned model into the shared cache and writes `.workbay/embedding.env` for
the exact `.venv` interpreter the SessionStart reinject hook heals into; and
(2) the runtime extra — from a validated full WorkBay checkout's workspace
root, run `uv sync --locked --all-packages --extra embeddings`. This selects
`mcp-workbay-handoff`'s extra with the complete local member closure in the
checkout's `.venv`; run the hook and MCP server with that same interpreter.
It does not modify a separate consumer or tool environment. For managed tool
runtimes, use native `install --with-embeddings` with the validated source ref
(see [Subcommands](#subcommands)); the installer supplies the same-source member
closure.
Model provisioning alone does NOT install runtime dependencies (deliberately
opt-in; never added to the hook's required deps).
With `WORKBAY_REINJECT_SEMANTIC=1` armed, `doctor` (embedding-state on) emits a
`reinject_readiness_unavailable` warning naming whichever half is missing, and
an info finding when semantic is armed but the hook is not wired.

## Subcommands

```text
workbay install --target /path/to/repo [--with-codebase-graph] [--with-remote] [--with-embeddings|--no-embeddings]   # front door (delegates here)
workbay-bootstrap install --target /path/to/repo [--remote-ref TAG] [--mcp-servers default|PATH] [--no-mcp-servers] [--with-codebase-graph] [--with-remote] [--with-embeddings|--no-embeddings]
workbay-bootstrap update  --target /path/to/repo --remote-ref TAG
workbay-bootstrap status  --target /path/to/repo
workbay-bootstrap clean     --target /path/to/repo [--dry-run] [--yes]
workbay-bootstrap gc        --target /path/to/repo [--dry-run] [--yes]
workbay-bootstrap doctor  --target /path/to/repo [--mcp-servers default|PATH]
workbay-bootstrap provision-embeddings --target /path/to/repo
workbay-bootstrap provision-hook-helpers --target /absolute/path/to/repo --helper advise-worktree-cd [--check] [--json]
workbay-bootstrap provision-configured-hooks --target /absolute/path/to/repo [--check] [--json]
workbay embeddings --status|--enable|--disable   # preferred (cwd = worktree root)
workbay-bootstrap embeddings --target /path/to/repo --status|--enable|--disable  # deprecated alias
workbay-bootstrap repair  --target /path/to/repo [--force-dirty] [--no-embeddings] [--with-remote|--no-remote] [--mcp-servers default|PATH]
workbay-bootstrap overrides status --target /path/to/repo [--plugin-overrides PATH] [--json]
workbay-bootstrap overrides relock  --target /path/to/repo [--plugin-overrides PATH] [--force]
workbay-bootstrap adopt-worktree [--target /path/to/worktree] [--primary /path/to/primary] [--check] [--json]
```

- `install`: Clone the monorepo, materialize SHARED + GENERATED
  surfaces, write the three MCP-config files, run `init-state` to
  provision `<target>/.task-state/handoff.db` (skipped under
  `--no-mcp-servers`), set `core.hooksPath`, and write the overlay
  manifest. Pass `--with-codebase-graph` (or `workbay install
  --with-codebase-graph`) to also materialize the optional
  `codebase-graph-mcp` server.
- `update`: Re-run install at a new `--remote-ref`; refresh GENERATED
  surfaces and, optionally, configs.
- `status`: Print a summary of the installed overlay manifest. When
  the install registered MCP servers, also reports the resolved
  `state_dir` / `db_path` / `exports_dir` / `schema_version` via
  `init-state --check`.
- `doctor`: Detect drift in SHARED, GENERATED, config, and
  initialized-state surfaces. Flags missing `.task-state/handoff.db`
  as `state_drift` only when the manifest recorded `.mcp.json`. Exit
  `1` when drift exists.
- `repair`: Restore drifted surfaces flagged by `doctor`. For an
  unadopted linked worktree this routes to `adopt-worktree` (below).
- `provision-hook-helpers`: Materialize only missing files for the selected
  shipped helper and its complete local Python import closure under
  `scripts/hooks`, including optional local helper imports. Currently only
  `--helper advise-worktree-cd` is supported. Source bytes come from the
  installed `workbay-system` payload; the command accepts no source override.
  Both `--target` and `--helper` are required. The target must be an existing
  actual Git repository root given as an absolute path. All source and target
  paths are checked before writing. Identical existing files are accepted;
  different files (tracked or untracked), symlinks, escaping paths, and special
  files are refused. Apply creates only missing helper files and the needed
  `scripts/hooks` directories. It does not change hook adapters, configuration,
  settings, authentication, permissions, profiles, bootstrap manifests, installed
  packages, or Git refs, and does not run the helper.
  `--check` creates nothing and reports `ready`, `missing`, or `refused`.
  Exit codes are `0` for `ready` (`ok: true`), `1` for `missing`, and `2` for
  `refused`. `--json` prints only the library receipt: `ok`, `status`, `target`,
  `helper`, `source` (payload origin and content digests), sorted `files` (relative
  path, SHA-256, and `created`/`identical`/`missing` action), and `reason`.
  A ready receipt establishes helper-file readiness; harness startup must be
  qualified separately. The advisory hook retains its quiet behavior when task
  context is missing.
- `provision-configured-hooks`: Provision the selected shipped native hook
  entrypoints and their complete local dependency closure from the installed
  `workbay-system` payload. Selection reads the target's actual
  `.claude/settings.json` and `.claude/settings.local.json` when present;
  configuration bytes and hashes are preserved and checked for changes.
  There is no caller-supplied source override. The current consumer shape has
  23 distinct scripts across 24 bindings, including SessionStart
  `ensure-agent-surfaces.sh`; shared local dependencies add files to that
  closure. Selection follows configuration rather than a fixed script count.
  The existing five-file `provision-hook-helpers` route remains available.
  An explicit absolute `--target` must name an existing actual Git repository
  root. The bounded shipped catalog and all source and destination paths are
  preflighted before writes. Unknown or unsafe commands, changing source or
  configuration, symlinks, escaping paths, special files, and existing different
  files are refused. Apply creates missing files and directories exclusively.
  It restores shipped execute bits on byte-identical shell executables that
  lack owner execute permission. Rollback removes unchanged files and
  directories created by this call, preserving concurrent writes.
  `--check` writes nothing, including cache directories. `--json` emits exactly
  one receipt with `ok`, `status` (`ready`, `missing`, or `refused`), `target`,
  `source` (installed payload origin, package version, file digests, and native
  runtime requirements/provenance), `config` (selected paths and SHA-256), sorted
  `files` (relative path, SHA-256, and `missing`, `identical`, `created`,
  `mode_drift`, or `mode_repaired` action), and `reason`. Exit codes are `0`
  for `ready`, `1` when files or execute bits are missing, and `2` for `refused`.
  This command does not run hooks, install Python packages, invoke generators,
  or change settings, manifests, harness/plugin registrations, authentication,
  trust, or Git refs. `ready` describes the configured
  file closure; it does not qualify Python dependency versions, Claude startup,
  source/model identity, or session readiness. Neutral-event and safe
  SessionStart subprocess qualification must be performed separately against the
  actual consumer runtime.

  Check readiness before applying changes.

  ```bash
  workbay-bootstrap provision-configured-hooks --target /absolute/path/to/repo --check --json
  workbay-bootstrap provision-configured-hooks --target /absolute/path/to/repo --json
  ```

  The library entrypoint is keyword-only, with `check=False` by default:

  ```python
  from pathlib import Path
  from workbay_bootstrap.configured_hooks import provision_configured_hooks

  receipt = provision_configured_hooks(target=Path("/absolute/path/to/repo"), check=True)
  ```

- `adopt-worktree`: Materialize the overlay into a **linked git
  worktree** by redirecting its surfaces at the primary's
  `.workbay/remote` clone (one hop, relative links). `--target`
  defaults to the current directory; the primary is resolved by the
  `.workbay-bootstrap.json` marker unless `--primary` is given.
  `--check` reports drift without writing and exits `1` when the
  worktree is unadopted. A no-op on the primary worktree.
- `clean` / `gc`: Confirm-then-act reclaim of **non-load-bearing**
  overlay debris (orphaned clone directories, stale package trees).
  Default is dry-run (`--dry-run`); pass `--yes` to apply removals.
  Paths still resolved through live overlay symlinks are refused.
  `gc` is an alias for `clean`.
- `overrides status`: Summarize plugin override components from
  `overrides.yaml` / `overrides.lock.json` (skills, MCP servers,
  portable commands, **rules**, **guides**).
- `overrides relock`: Recompute upstream digests in `overrides.yaml`
  from on-disk patch bases and the generated base tree, then refresh
  `overrides.lock.json`. Use after editing patch bases or upgrading
  the installed remote ref; `--force` bypasses a dirty override root.

### Plugin override component kinds

`overrides.yaml` declares digest-pinned passthrough components. Besides
`skill`, `mcp_server`, and `portable_command`, bootstrap accepts
`rules` and `guides` entries under `components.rules` /
`components.guides`. Tracked consumer enrichments live under
`workbay-overrides/workbay-system/rules/` and
`.../guides/` (or the manifest-recorded `--plugin-overrides` root).
Re-materialization via `install` / `update` / `repair` preserves those
files; `overrides relock` keeps lock digests aligned with the installed
base.

### Linked worktrees

A linked worktree (`git worktree add`, or an IDE/agent auto-worktree)
shares the primary's `.git` but **not** gitignored files, so the
overlay starts absent — the plugin is enabled (tracked
`.claude/settings.json`) but unresolvable. Self-heal works as follows:

- **`make task-start`** (the supported flow) adopts the overlay into the
  new worktree automatically, so it works out of the box. In source
  checkouts, the lifecycle uses the freshly provisioned worktree `.venv`
  `workbay-bootstrap` command when available, then falls back to the installed
  `workbay-bootstrap adopt-worktree` console on PATH.
  Set `WORKBAY_ADOPT_CMD=""` to disable auto-adopt, or set it to a custom
  command to override that default.
- **Post-provision bootstrap** — after adopt, `make task-start` can also run
  a consumer-declared shell command (for example `npm install`) via
  `LIFECYCLE_WORKTREE_BOOTSTRAP` in the root `Makefile`. Best-effort,
  worktree-rooted, `sh -c` semantics; see the development-workflow rule doc.
- **Raw `git worktree add` / auto-worktrees** are healed on demand:

  ```bash
  # adopt-worktree heals a raw `git worktree add` in a repo that already carries
  # the overlay, so `workbay-bootstrap` is already on PATH — call it directly
  # (a bare uvx of the dist name would omit the released git-only source).
  workbay-bootstrap adopt-worktree --target /path/to/worktree
  # or, as a steady-state guard (exit 1 on drift):
  workbay-bootstrap adopt-worktree --target /path/to/worktree --check
  ```

`.task-state/`, `DASHBOARD.txt`, and `CURRENT_TASK.json` are **never**
adopted — they stay per-worktree (the handoff DB is primary-rooted).

See [`docs/CONSUMER.md`](https://github.com/darce/workbay/blob/main/docs/CONSUMER.md)
for the consumer-facing walkthrough (upgrade, drift handling, skill
overrides, the `current_task_auto_regen` migration note).

## Surfaces written by `install`

The canonical source of truth for bootstrap-managed surfaces is the
installer implementation in
`src/workbay_bootstrap/install.py` (`SHARED_SURFACES` and
`GENERATED_SURFACES`). Keep this table aligned with those constants.

| Surface                              | Source     | Layer       |
| ------------------------------------ | ---------- | ----------- |
| `scripts/hooks/`                     | shared     | symlink     |
| `.github/hooks/`                     | shared     | symlink     |
| `docs/workbay/contracts/`            | shared     | symlink     |
| `docs/workbay/rules/`                | shared     | symlink     |
| `Makefile.d/` non-excluded children  | shared     | carved dir  |
| `scripts/workbay/` non-excluded children | shared | carved dir  |
| `.github/prompts/`                   | generated  | real dir    |
| `.workbay/generated/plugins/workbay-system/base/` | generated | real dir |
| `.workbay/generated/plugins/workbay-system/effective/` | generated | real dir |
| `.mcp.json`                          | generated  | real file   |
| `.vscode/mcp.json`                   | generated  | real file   |
| `.codex/config.toml`                 | generated  | real file   |
| `core.hooksPath` git config          | generated  | git config  |
| `.task-state/handoff.db`             | runtime    | sqlite      |
| `.task-state/exports/`               | runtime    | dir         |
| `.workbay/remote/`                   | bootstrap  | git clone   |
| `.workbay-bootstrap.json`            | bootstrap  | tracked declarations |
| `.workbay/host-receipt.json`         | runtime    | ignored install observations |

Status, doctor, and repair read the declarations with a matching local receipt.
Re-run `workbay install` to migrate observations from a legacy manifest.

`.task-state/` is provisioned by the handoff server's `init-state`
subcommand at install time and is gitignored — each fresh checkout
regenerates it through `workbay-bootstrap install`.

## Defaults

- `--profile` defaults to `all`, which materializes the full surface
  set: generated Copilot prompts, Claude/Codex plugin trees, shared
  overlay surfaces, and the lifecycle hoist
  (`Makefile.d/lifecycle.mk` plus the sentinel-bracketed `-include`
  block in the consumer `Makefile`). Pass `--profile minimal` for a
  clone-only install with no surfaces, or `--profile lifecycle` for
  just the lifecycle runner and Makefile fragment. The active profile
  is recorded in `.workbay-bootstrap.json` under `"profile"`.
- `--remote-url` defaults to `git@github.com:darce/workbay.git`.
- `--remote-ref` defaults to `main` (override with a release tag like `v0.1.0`).
- `--mcp-servers` defaults to the built-in managed map registering
  `mcp-workbay-handoff` and `mcp-workbay-orchestrator` through
  `scripts/hooks/mcp_launch.py` (via a cwd-independent `sh -c` launcher
  that resolves the repo root and execs
  `python3 …/mcp_launch.py <server-id>`), so Codex, VS Code, and Claude
  clients start real MCP stdio servers from the generated config without
  a per-session `uvx` package resolve. Pass a JSON file path to override;
  pass `--no-mcp-servers` to skip the three config writers entirely.
- Plugin overrides are auto-discovered at
  `workbay-overrides/workbay-system/` when that root contains an
  `overrides.yaml` manifest. Use `--plugin-overrides <path>` on
  `install`, `update`, `doctor`, or `repair` for a non-default root;
  bootstrap records that path so later update/doctor/repair runs reuse
  it. Override-aware installs generate effective plugin trees under
  `.workbay/generated/plugins/workbay-system/effective/{claude,codex}`
  and point marketplace pins at those generated trees.
- `install` and `update` preserve plugin override files by default.
  `--reset-overrides` is the explicit destructive path; it removes only
  the resolved override root, refuses dirty git worktrees unless
  `--backup` is supplied, and archives backups under
  `.workbay/override-backups/<timestamp>/` before removal.

## Development

Tests live under `tests/`. From the monorepo root:

```bash
cd packages/workbay-bootstrap
PYTHONPATH=.:src:../workbay-protocol/src pytest tests -q
```
