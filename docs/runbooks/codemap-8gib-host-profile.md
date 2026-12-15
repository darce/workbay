# Codemap on an 8 GiB host

The repo-root `.cbmignore` excludes the briefs tree and Markdown records in
reviews, lanes, tasks, rescues, upstream requests, and assessments. This reduces
prose processed when discovery includes `docs`. The policy keeps plans,
runbooks, source, and test inputs eligible. It takes effect on the next index.
[Upstream v0.10.8 discovery rules](https://github.com/DeusData/codebase-memory-mcp/blob/v0.10.8/docs/cbmignore.md)

## WorkBay runner profile

The lifecycle `codemap-reindex` runner sends `mode: moderate` when the host
reports positive physical memory of 8 GiB or less. Moderate filters discovery
and keeps semantic indexing. The runner reads `SC_PHYS_PAGES` and `SC_PAGE_SIZE`
through `os.sysconf`. For larger hosts or indeterminate readings, the runner
omits `mode` and uses the indexer's default.

Set `WORKBAY_CODEMAP_INDEX_MODE=full` or `WORKBAY_CODEMAP_INDEX_MODE=moderate`
in the runner's environment to select that profile explicitly. An unset or
unrecognized value uses automatic selection. For example, run a one-off full
index through the lifecycle runner when the host has enough headroom.

```bash
WORKBAY_CODEMAP_INDEX_MODE=full .venv/bin/python scripts/workbay_lifecycle codemap-reindex --sha "$(git rev-parse HEAD)" --json
```

The runner uses one profile per attempt. A memory-budget failure follows the
existing retry suppression for that target SHA, including when an operator
changes the profile.

## Reindex after landing

1. Set the operator's codemap configuration to `auto_watch=false` and restart
   any sessions with active watchers. These settings and the reindex schedule
   are operator-owned.
2. After landing, wait for post-merge work to finish and coalesce pending
   changes into one reindex. Wait for normal memory pressure. On macOS, check
   `memory_pressure` for a normal reading, or use at least 25% free as the
   threshold if the reading only reports a free percentage.
3. Make the one-time `index_repository` call against the landed repository
   root. Use the canonical project name shown by `list_projects`.

   ```json
   {"repo_path": "<repo-root>", "name": "<project-name>", "mode": "moderate"}
   ```

4. Require a nonzero edge count from `index_status` and use `search_graph` to
   verify that `_index_argv` resolves in `codemap_runner.py`.

## Freshness receipt and retries

The lifecycle runner records the last index attempt in
`<db-path-parent>/codemap-freshness.json`, usually
`<repo-root>/.task-state/codemap-freshness.json`. Run from the checkout root to
refresh that receipt after a change.

```bash
.venv/bin/python scripts/workbay_lifecycle codemap-reindex --sha "$(git rev-parse HEAD)" --json
```

- `in_progress` suspends enforcement before the indexer starts. An interrupted
  attempt leaves enforcement suspended until a verified reindex succeeds.
- `ok` records the stable worktree HEAD observed on both sides of the indexer
  call, using Git metadata and reflogs to detect changes that return to the
  starting SHA. `target_sha` identifies the queue request. For supported source
  queries, the hook enforces codemap-first when a verified receipt names this
  worktree, the indexed SHA matches current HEAD, and the mode is `enforced`.
  Legacy successes without verified HEAD are advisory until reindexing.
- Unsupported source queries still return exit 2 in `enforced` mode. Use a
  literal supported command.
- `unverified` means the indexer completed with an unreadable or changed HEAD.
  The request stays queued and the hook advises direct source search.
- `failed` records a typed CLI reason when available. `timeout` can be retried.
  `cli_missing` means the runner could not start the indexer. Failed attempts
  carry forward the last successful SHA.
- `retry_suppressed` (exit 5) means `deterministic_failures` records a failure
  for this repository instance and lowercase target SHA. The receipt displays
  up to 64 entries. The adjacent `codemap-retry-suppression.json` retains every
  active failure. Successful reindexes clear the entry for the verified indexed
  SHA.
- The CLI reports `held` for a busy lease, `busy` when a receipt or graph lock
  outlasts the wait, `empty` for an empty queue, `fenced` for lost lease
  authority, and `pending_remaining` when queued work remains after
  draining. A running indexer keeps its graph lock if the lifecycle process dies.

Use a full Git object ID with `--sha`. With `--repo-path`, the default database
is in the selected worktree. Supply `--db-path` to share state explicitly. The
receipt still names the worktree that was scanned.

For `over_memory_budget`, change the budget, ignore list, or CLI version first.
Then request a reindex for a new SHA. To retry the same SHA, wait for the runner
to go idle, delete `codemap-freshness.json` to clear its failure history, and
re-request the SHA. A direct `index_repository` call leaves the last recorded
attempt in the receipt.

## Verify selective docs coverage

Moderate mode skips the entire `docs` directory. When the host has enough
headroom and docs coverage is required, use `"mode": "full"` in the same
`index_repository` call. Check that edges are nonzero and both `_index_argv`
and the plan heading “implementation note — Singleton codemap reindex,
handoff-coordinated” resolve using `search_graph`. For the heading, search
`Section` nodes with the name pattern `.*Singleton codemap reindex.*`.

Use `check_index_coverage` on `the corresponding implementation note` and look for
`excluded` with reason `cbmignore`. If the file is absent from the bounded
coverage report, the rule-specific result for that file is unverified.

Use `git grep` or the WorkBay handoff tool `find_related_prior_work` for
questions about excluded records.

To restore records, remove the relevant rule or the whole `.cbmignore` and
reindex in full mode when the host has sufficient headroom.
