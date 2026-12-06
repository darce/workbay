# Subfeature Committer

## Core Process

Delegate to [Commit2Git](../commit2git/body.md) in **single-isolated-slice mode**.
Commit exactly one coherent finished outcome in the current worktree and branch.
Stage only its paths or hunks, with its matching tests and docs. Re-read the
staged diff, use a precise outcome subject and any required lane prefix or
helper, then check the remaining work. Leave unrelated, half-finished, and
ambiguous hunks out.

## Recovery

If the staged work is mixed, unstage the affected staging and isolate the
slice. If multiple completed slices need grouping, route to Commit2Git's
**multi-slice mode**.
