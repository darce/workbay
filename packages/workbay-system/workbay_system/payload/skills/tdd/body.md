# TDD

Use `/wb-tdd` for changed production behavior. Skip planning, review, records,
and prose covered by contract checks.

## Core Process

1. Pin behavior, owned paths, and baseline. Search IDs with `search_handoff`.
   For paraphrases or zero hits, use the original phrase. Do not invent synonyms.
   Run `workbay search prior-work --text "<query>" --semantic warm-only --json`
   or call `find_related_prior_work(text=...)` in MCP. Use `retrieve_memory` for
   bounded recall. Check [handoff status](../handoff-lifecycle/body.md#core-process)
   and verify matches in source.
2. Pick the cheapest check of real behavior and its failure or degradation path.
   Reuse a reproducible failing check. Predict and reproduce the failure before
   edits. Rule out syntax, import, and environment noise.
3. Record command, baseline commit, and observed RED. Run
   `make slice-start TASK=<task-ref> TEST_CMD="<command>"` where required.
   Each group can proceed after its own RED evidence is accepted. For
   eligible delegation under `remote_only`, use `/wb-offload` with an explicit
   preflight-admitted remote backend. Record `remote_required` or a failed probe
   as a blocker. Follow the [offload playbook](../../docs/workbay/rules/offload-remote-playbook.md).
4. Change only what RED covers. Rerun the check and affected contracts before
   refactoring. Start new behavior with its own RED.
5. Capture the test process exit code before wrappers overwrite it. Keep
   stdout/stderr and the exact tested HEAD. Record `test_result`
   with `record_event` and keep its receipt. GREEN needs an observed pass and
   exit zero. Rerun and record fresh evidence after any amend, squash, rebase,
   or other HEAD change before slice closure.

**TDD discipline cues** (apply each cue whose trigger fires in the slice at hand):

- **Test-first = experiment** — predict the exact failure, run red to confirm the test exercises something, then green. Trigger: starting new behavior.
  - When the slice starts from a debugging exchange that has listed the facts and proposes a fix without a prediction and an experiment to test it, write the prediction (the exact failure the red run must show) before the first run.
  - When evaluating a passing test's ability to catch its claimed regression, introduce that bug as a temporary, uncommitted mutation in the working tree, confirm the test fails, and revert the mutation afterwards.
- **Test-after ≠ TDD** — tests written post-code breed implementation coupling (red-flag).
- **Hard-to-write test = redesign signal** — change the design, don't fight the test. Fires when a test is hard to write, needs threads, or needs a real DB/file/network.
- **Only enough code to pass** — over-writing past the spec reduces cohesion.

## Recovery and closure

If the check is already green, verify that it exercises the intended defect.
If a gate or write is unavailable, report the gap through
[handoff](../handoff-lifecycle/body.md). Use
[incremental implementation](../incremental-implementation/body.md) for
slice sequencing and `make slice-commit` for the verified change.
