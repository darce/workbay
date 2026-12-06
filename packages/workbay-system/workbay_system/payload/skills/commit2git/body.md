# Commit2Git

## Trigger

Turn finished work in the current branch into intentional commits. Use
**single-isolated-slice mode** for one coherent completed outcome or when
invoked by [subfeature-committer](../subfeature-committer/body.md). Use
**multi-slice mode** when multiple finished outcomes need grouping. Stop for
input when interleaved changes cannot be separated safely. Checkpoint or WIP
commits are outside this workflow.

## Canonical Policy

Follow [repository instructions](../../../docs/workbay/instructions.md) and the
[development workflow](../../docs/workbay/rules/development-workflow.md) for
ownership, evidence, and lifecycle gates.

## Core Process

1. Verify the current worktree owns the commit and stay on its branch.

   ```bash
   pwd
   git rev-parse --show-toplevel
   git branch --show-current
   git rev-parse --git-dir
   git rev-parse --git-common-dir
   ```

2. Inspect the working tree and the existing index before staging.

   ```bash
   git status --short
   git diff --name-only
   git diff --cached --name-only
   git diff --stat
   git diff -- path/to/file
   git diff --cached -- path/to/file
   ```

3. Identify the scope by completed behavior, workflow slice, or reviewable
   refactor. Group its tests, fixtures, and docs with the outcome they verify.

   - **Single isolated slice.** Select one finished outcome and stage only its
     paths or hunks. Keep unrelated changes intentionally unstaged. If multiple
     finished slices need grouping, stop this mode and route to multi-slice
     mode. If the staged slice is mixed, unstage only the affected staging and
     isolate its hunks before proceeding.
   - **Multiple slices.** Group clearly separable finished outcomes before the
     first commit. Stage, verify, and commit one group at a time. Leave
     half-finished or ambiguous hunks out in either mode.

4. Use `git add -- path/to/file` only when the whole file belongs to the slice.
   Use `git add -p` for separable hunks. Read `git diff --cached --stat` and
   `git diff --cached`.
5. Name the outcome precisely, for example `fix(scope): preserve finding provenance`.
   When `git-dir` and `git-common-dir` identify a linked worktree, prefix the
   subject with `basename "$(git rev-parse --show-toplevel)"` as
   `<worktree-name>: <subject>`. Use required lane-specific prefixes or helpers
   only in that worktree. Use manual staging there if a helper obscures which
   paths or hunks it stages. Commit the verified index with
   `git commit -m "<outcome subject>"` or the owning lane helper.
6. Recheck `git status --short` and the remaining staged/unstaged work. Stop after
   one commit in single-isolated-slice mode. In multi-slice mode repeat only
   for the next clearly completed slice.

## Recovery

If the staged diff covers unrelated paths or outcomes, unstage those changes
and regroup before committing.
