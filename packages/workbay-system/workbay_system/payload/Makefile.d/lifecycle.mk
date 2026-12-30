# lifecycle.mk — git-first lifecycle Make targets (internal).
#
# Each target is a one-liner that forwards to the lifecycle Python
# package at ``scripts/workbay_lifecycle/``. Path resolution is relative
# to this fragment's own location so the same file works two ways:
#
#   * Source layout (monorepo): included from the root Makefile via
#     ``-include packages/workbay-system/Makefile.d/*.mk``; the runner
#     resolves to ``packages/workbay-system/scripts/workbay_lifecycle``.
#   * Consumer layout (post-bootstrap ``--profile lifecycle``): hoisted
#     to ``Makefile.d/lifecycle.mk`` at consumer root with a sibling
#     ``scripts/workbay_lifecycle/`` directory; the runner resolves to
#     ``scripts/workbay_lifecycle``.
#
# Stub targets (slice-start/review-ready/close-check/status/tasks/
# project-events-replay) currently print a ``not_implemented`` JSON
# receipt and exit 2 — explicit failure rather than fake-green — until
# their owning slices (4-6) replace the runner handlers. The
# review/plan-side targets (plan-review/plan-analyze skill-broadcasters
# and review-run/handoff-review-run/handoff-close-check shell-outs) ship
# real bodies in implementation note; ``task-start`` lands in implementation note and ``context``
# in implementation note.
#
# task-start arg bridge: TASK= and OBJECTIVE= (plus optional
# SLUG=/MODE=/BASE=/PLAN=/PLAN_REVISION=) Make variables translate into the
# corresponding lifecycle CLI flags. PLAN= accepts a glob; lex-latest
# `-rN.md` wins unless PLAN_REVISION= pins (internal).
# Values are wrapped in single quotes for shell safety; values
# containing single quotes are unsupported.

LIFECYCLE_MK_DIR    := $(dir $(lastword $(MAKEFILE_LIST)))
LIFECYCLE_RUNNER    := $(abspath $(LIFECYCLE_MK_DIR)../scripts/workbay_lifecycle)
# Prefer a consumer .venv only when it can import the protocol package. Package
# installs do not populate that environment, so fall back to the interpreter
# behind the installed `workbay` console before using ambient python3.
# Memoize the lazy probe: targets that do not expand LIFECYCLE_PYTHON pay no
# probe cost, and recipes that expand it more than once probe only once.
# uv relocatable consoles are shell trampolines. Resolve a PATH symlink chain
# portably (macOS readlink has no -f) before looking for their sibling Python.
# Arguments are the variable to cache and the module the local venv must provide.
define _LIFECYCLE_PROBE_PYTHON
$(eval $(1) := $(shell \
  venv_py="$(CURDIR)/.venv/bin/python"; \
  if [ -x "$$venv_py" ] && "$$venv_py" -c 'import $(2)' >/dev/null 2>&1; then \
    echo "$$venv_py"; \
  else \
    workbay_bin=`command -v workbay 2>/dev/null || true`; \
    tool_py=; \
    if [ -n "$$workbay_bin" ]; then \
      tool_line=`head -n 1 "$$workbay_bin" 2>/dev/null`; \
      tool_shebang=$${tool_line#??}; \
      tool_leading=$${tool_shebang%%[![:space:]]*}; \
      tool_interpreter=$${tool_shebang#"$$tool_leading"}; \
      tool_interpreter=$${tool_interpreter%%[[:space:]]*}; \
      tool_interpreter_name=$${tool_interpreter##*/}; \
      if [ "$$tool_interpreter_name" = sh ] && grep -F -q "'''exec'" "$$workbay_bin" 2>/dev/null; then \
        console_path=$$workbay_bin; \
        link_depth=0; \
        while [ -L "$$console_path" ] && [ "$$link_depth" -lt 40 ]; do \
          link_depth=$$((link_depth + 1)); \
          console_parent=$${console_path%/*}; \
          if [ "$$console_parent" = "$$console_path" ]; then console_parent=.; elif [ -z "$$console_parent" ]; then console_parent=/; fi; \
          console_dir=`CDPATH= cd -P "$$console_parent" 2>/dev/null && pwd -P` || break; \
          console_target=`readlink "$$console_path" 2>/dev/null` || break; \
          if [ "$${console_target#/}" != "$$console_target" ]; then console_path=$$console_target; else console_path=$$console_dir/$$console_target; fi; \
        done; \
        if [ ! -L "$$console_path" ]; then \
          console_parent=$${console_path%/*}; \
          if [ "$$console_parent" = "$$console_path" ]; then console_parent=.; elif [ -z "$$console_parent" ]; then console_parent=/; fi; \
          console_dir=`CDPATH= cd -P "$$console_parent" 2>/dev/null && pwd -P`; \
          if [ -n "$$console_dir" ]; then \
            for sibling_name in python python3; do \
              sibling_py=$$console_dir/$$sibling_name; \
              if [ -x "$$sibling_py" ] && "$$sibling_py" -c 'import workbay_system, workbay_protocol' >/dev/null 2>&1; then \
                tool_py=$$sibling_py; \
                break; \
              fi; \
            done; \
          fi; \
        fi; \
      else \
        tool_py=`printf '%s\\n' "$$tool_line" | sed 's/^#!//'`; \
        if ! printf '%s\\n' "$$tool_py" | grep -q python; then tool_py=; fi; \
      fi; \
    fi; \
    if [ -n "$$tool_py" ] && "$$tool_py" -c 'import workbay_system, workbay_protocol' >/dev/null 2>&1; then \
      echo "$$tool_py"; \
    else \
      command -v python3; \
    fi; \
  fi))$($(1))
endef
LIFECYCLE_PYTHON    ?= $(call _LIFECYCLE_PROBE_PYTHON,LIFECYCLE_PYTHON,workbay_protocol)
# A protocol-only consumer environment cannot locate package scripts.
_LIFECYCLE_PACKAGE_PYTHON = $(call _LIFECYCLE_PROBE_PYTHON,_LIFECYCLE_PACKAGE_PYTHON,workbay_system)

# Expand only in recipes. Keep the interpreter and its script together.
define _LIFECYCLE_SCRIPT
$(if $(wildcard $(LIFECYCLE_MK_DIR)../scripts/$(1)),\
  "$(LIFECYCLE_PYTHON)" "$(abspath $(LIFECYCLE_MK_DIR)../scripts/$(1))",\
  $(call _LIFECYCLE_INSTALLED_SCRIPT,$(1),$(_LIFECYCLE_PACKAGE_PYTHON)))
endef
define _LIFECYCLE_INSTALLED_SCRIPT
"$(2)" "$(or $(shell "$(2)" -c 'from pathlib import Path; import workbay_system; \
  script = Path(workbay_system.__file__).parent / "payload/scripts/$(1)"; \
  print(script if script.is_file() else "")' 2>/dev/null),$(error Missing $(1). Run workbay repair))"
endef
LIFECYCLE           = $(LIFECYCLE_PYTHON) $(LIFECYCLE_RUNNER)
# T24 / implementation note: mnemonic one-shot dispatcher over lifecycle handlers.
WB_RUNNER           := $(abspath $(LIFECYCLE_MK_DIR)../scripts/workbay/wb)
WB                  = $(LIFECYCLE_PYTHON) $(WB_RUNNER)
# Orphan branch reclaim is an orchestrator CLI command, not a lifecycle
# handler. Resolve the console script inside the workspace .venv the same way
# LIFECYCLE_PYTHON does: a bare PATH lookup found a stale `uv tool` install of
# mcp-workbay-orchestrator and this target died with
# `invalid choice: 'orphan-reclaim'` while the in-tree CLI defined it fine.
# The PATH name stays as the last resort so consumer layouts without a .venv
# still work.
WORKBAY_ORPHAN_RECLAIM_BIN ?= $(firstword $(wildcard $(CURDIR)/.venv/bin/mcp-workbay-orchestrator $(CURDIR)/.venv/Scripts/mcp-workbay-orchestrator.exe) mcp-workbay-orchestrator)
WORKBAY_ORPHAN_RECLAIM_CLI ?= $(WORKBAY_ORPHAN_RECLAIM_BIN) --workspace-root $(CURDIR)

.PHONY: task-start task-finish task-reap orphan-reclaim finalize-plan plan-done maint-start context slice-start slice-commit review-ready close-check \
        handoff-close-check merge-probe supersession-probe rescue-presence plan-review plan-analyze review-run \
        handoff-review-run status tasks doctor errors-report provision-env project-events-replay tasks-gc \
        format sync-task-plan-checklist task-plan-checklist-audit plan-status \
        task-plan-checklist-backfill wb

# internal: every operator-facing target carries a `## …` doc
# string so the root Makefile's awk-based `make help` walker surfaces it
# alongside release / workflows / plans / compaction targets. The
# two-line ``target: ## description\n\t@body`` shape is required — the
# inline ``target: ## description ; @body`` form parses as a comment
# that silently strips the recipe (`Nothing to be done for 'target'`).
# Targets intentionally hidden from `make help` (project-events-replay,
# tasks-gc) keep the bare-recipe form and are justified
# inline below so the omission is auditable.
# Canonical workflow step order lives in docs/workbay/rules/development-workflow.md;
# help strings stay number-free so make help cannot drift from the rule doc.

# wb (implementation note / T24): mnemonic lifecycle one-shots. See
# docs/workbay/wb-lifecycle-runbook.md for the verb table + refusal map.
# VERB= is required; remaining vars mirror the collapsed make targets.
wb: ## Mnemonic lifecycle one-shot: VERB=<start|status|slice|close|gate|ship|stop|accept|doctor> [TASK=] [TEST_CMD=] [DOC=] [WB_ARGS=]
	@test -n "$(VERB)" || { echo "VERB is required, e.g. VERB=status" >&2; exit 2; }
	@$(WB) '$(VERB)' \
		$(if $(filter start,$(VERB)),$(if $(TASK),$(TASK)) $(if $(OBJECTIVE),--objective '$(OBJECTIVE)') $(if $(PLAN),--plan '$(PLAN)') $(if $(MODE),--mode '$(MODE)') $(if $(SLUG),--slug '$(SLUG)')) \
		$(if $(filter slice,$(VERB)),$(if $(N),$(N),$(if $(SLICE),$(SLICE))) $(if $(TASK),--task '$(TASK)') $(if $(TEST_CMD),--test-cmd '$(TEST_CMD)') $(if $(SLUG),--slug '$(SLUG)')) \
		$(if $(filter close,$(VERB)),$(if $(N),$(N),$(if $(SLICE),$(SLICE))) $(if $(TASK),--task '$(TASK)')) \
		$(if $(filter ship stop doctor status gate,$(VERB)),$(if $(TASK),--task '$(TASK)')) \
		$(if $(filter accept,$(VERB)),$(if $(DOC),$(DOC),$(if $(PLAN),$(PLAN))) $(if $(TASK),--task '$(TASK)')) \
		$(WB_ARGS)

task-start: ## Create the task feature branch + linked worktree: TASK=<ref> OBJECTIVE="..." [PLAN=<glob>] [MODE=worktree|here] [BASE=<ref>] [LIFECYCLE_ARGS=--json]
	@WORKBAY_WORKTREE_BOOTSTRAP_CMD='$(LIFECYCLE_WORKTREE_BOOTSTRAP)' $(LIFECYCLE) task-start $(if $(TASK),--task '$(TASK)') $(if $(OBJECTIVE),--objective '$(OBJECTIVE)') $(if $(SLUG),--slug '$(SLUG)') $(if $(MODE),--mode '$(MODE)') $(if $(BASE),--base '$(BASE)') $(if $(PLAN),--plan '$(PLAN)') $(if $(PLAN_REVISION),--plan-revision '$(PLAN_REVISION)') $(LIFECYCLE_ARGS)
task-finish: ## Close task: status=done -> archive -> remove linked worktree -> delete merged branch: TASK=<ref> [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) task-finish $(if $(TASK),--task '$(TASK)') $(LIFECYCLE_ARGS)
task-reap: ## Classify live handoff rows; REAP_ARGS=--apply closes closeable rows: [TASK=<ref>] [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) task-reap $(if $(TASK),--task '$(TASK)') $(REAP_ARGS) $(LIFECYCLE_ARGS)
.PHONY: vm-reap
vm-reap: ## Free VM disk the supported way: dry-run by default, APPLY=1 to apply [TASK=<task-ref>] [VM_REAP_ARGS=--json]
	@$(call _LIFECYCLE_SCRIPT,workbay_vm_reap.py) --workspace-root "$(CURDIR)" $(if $(filter 1,$(APPLY)),--apply) $(if $(TASK),--task-ref '$(TASK)') $(VM_REAP_ARGS)
orphan-reclaim: ## Reclaim merged branches with no live task or lane row: ORPHAN_RECLAIM_ARGS=--apply [--integration-ref <ref>] [--json]
	@$(WORKBAY_ORPHAN_RECLAIM_CLI) orphan-reclaim $(ORPHAN_RECLAIM_ARGS)
finalize-plan: ## Persist final task-plan checklist ticks onto the feature branch BEFORE merge (so they ride into main): TASK=<ref> [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) finalize-plan $(if $(TASK),--task '$(TASK)') $(LIFECYCLE_ARGS)
plan-done: ## Close an on-main MAINT planning/audit pass: status=done + tasks_gc sweep: TASK=<ref> [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) plan-done $(if $(TASK),--task '$(TASK)') $(LIFECYCLE_ARGS)
# maint-start anchors the row at the primary checkout (canonical_workspace_root),
# not git show-toplevel of the invoking cwd. A linked-worktree git-toplevel once
# refreshed the wrong workspace (findings 3802/3810); reuse the existing helper
# rather than a second git-plumbing recipe [DATA-14]. Could-not-resolve must
# fail closed rather than write a null path [OBS-08].
maint-start: ## Register a MAINT-* maintenance task on current branch (no worktree created): TASK=<ref> OBJECTIVE="..."
	@test -n "$(TASK)" || { echo "TASK is required, e.g. TASK=internal" >&2; exit 2; }
	@test -n "$(OBJECTIVE)" || { echo "OBJECTIVE is required" >&2; exit 2; }
	@root=$$($(LIFECYCLE_PYTHON) -c "import sys; sys.path.insert(0, r'$(abspath $(LIFECYCLE_RUNNER)/..)'); from workbay_lifecycle.resolver import canonical_workspace_root; r = canonical_workspace_root(); sys.exit('could not resolve primary workspace root') if r is None else print(r)") || exit 2; \
		WORKBAY_HANDOFF_DEFAULT_AGENT=$${WORKBAY_HANDOFF_DEFAULT_AGENT:-operator} \
		mcp-workbay-handoff set \
		--task-ref "$(TASK)" \
		--objective "$(OBJECTIVE)" \
		--target-branch "$$(git rev-parse --abbrev-ref HEAD)" \
		--target-worktree-path "$$root"
context: ## Print branch/task/projection state for the active task (cold-start orientation)
	@$(LIFECYCLE) context $(LIFECYCLE_ARGS)
slice-start: ## Begin a TDD slice and pin red-evidence: TASK=<ref> TEST_CMD="<command>"
	@$(LIFECYCLE) slice-start $(if $(TASK),--task '$(TASK)') $(if $(TEST_CMD),--test-cmd '$(TEST_CMD)') $(if $(SLUG),--slug '$(SLUG)') $(LIFECYCLE_ARGS)
slice-commit: ## Stage tracked changes and commit a slice: TASK=<ref> MSG="..."
	@$(LIFECYCLE) slice-commit $(if $(TASK),--task '$(TASK)') $(if $(MSG),--msg '$(MSG)') $(if $(PATHS),--paths '$(PATHS)') $(if $(filter 1,$(ALLOW_UNSCOPED)),--allow-unscoped) $(LIFECYCLE_ARGS)
review-ready: ## Check the active task is ready for review (tests, findings, contract drift) [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) review-ready $(LIFECYCLE_ARGS)
close-check: ## Check the active task is ready to close (gate before merge) [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) close-check $(LIFECYCLE_ARGS)
handoff-close-check: ## Enforced merge-readiness gate on the final branch HEAD: [TASK=<ref>] [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) handoff-close-check $(if $(TASK),--task-ref '$(TASK)') $(LIFECYCLE_ARGS)
plan-review: ## Execute one bounded remote plan review: DOC=<path> [TASK=] [ROUND=] [BASE_SHA=] [RUN_ID=] [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) plan-review $(if $(DOC),--doc '$(DOC)') $(if $(or $(TASK_REF),$(TASK)),--task-ref '$(or $(TASK_REF),$(TASK))') $(if $(ROUND),--round '$(ROUND)') $(if $(BASE_SHA),--base-sha '$(BASE_SHA)') $(if $(RUN_ID),--review-run-id '$(RUN_ID)') $(if $(SESSION),--session '$(SESSION)') $(LIFECYCLE_ARGS)
plan-analyze: ## Broadcast a plan-analyze skill intent: DOC=<plan path>
	@$(LIFECYCLE) plan-analyze $(if $(DOC),--doc '$(DOC)') $(LIFECYCLE_ARGS)
merge-probe: ## Probe a landing merge for dead parallel code and silently reverted main fixes: MERGE=<rev> [MERGE_PROBE_ARGS=--probe dead|revert]
	@$(call _LIFECYCLE_SCRIPT,merge_landing_probe.py) $(MERGE_PROBE_ARGS) $(or $(MERGE),HEAD)
supersession-probe: ## Report what a stale branch still adds that INTEGRATION does not already define: BRANCH=<ref> [INTEGRATION=main] [SUPERSESSION_ARGS=--json]
	@test -n "$(BRANCH)" || { echo "BRANCH=<ref> is required" >&2; exit 2; }
	@$(call _LIFECYCLE_SCRIPT,branch_supersession_probe.py) $(BRANCH) --integration $(or $(INTEGRATION),main) $(SUPERSESSION_ARGS)
rescue-presence: ## Score a rescued sandbox patch against a repo before reaping: PATCH=<path> [RESCUE_REPO=<path>] [RESCUE_REVS="main feature/x"] [RESCUE_ARGS=--json]
	@test -n "$(PATCH)" || { echo "PATCH=<rescued patch> is required" >&2; exit 2; }
	@$(call _LIFECYCLE_SCRIPT,rescue_presence.py) "$(PATCH)" --repo "$(or $(RESCUE_REPO),$(CURDIR))" $(foreach r,$(or $(RESCUE_REVS),main),--rev $(r)) $(RESCUE_ARGS)
review-run: ## Record a branch-mode review run: [TASK_REF= or TASK=] [MODE=] [SUBJECT=] [SUBJECT_KIND=] [VERDICT=] [DECISION=] [SESSION=] [RUN_ID=] [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) review-run $(if $(or $(TASK_REF),$(TASK)),--task-ref '$(or $(TASK_REF),$(TASK))') $(if $(MODE),--mode '$(MODE)') $(if $(SUBJECT),--subject-path '$(SUBJECT)') $(if $(SUBJECT_KIND),--subject-kind '$(SUBJECT_KIND)') $(if $(VERDICT),--verdict '$(VERDICT)') $(if $(DECISION),--verdict-decision '$(DECISION)') $(if $(SESSION),--session '$(SESSION)') $(if $(RUN_ID),--review-run-id '$(RUN_ID)') $(LIFECYCLE_ARGS)
handoff-review-run: ## Record a planning-mode handoff review run: [TASK_REF= or TASK=] [MODE=] [SUBJECT=] [SUBJECT_KIND=] [VERDICT=] [DECISION=] [SESSION=] [RUN_ID=] [DOC=] [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) handoff-review-run $(if $(or $(TASK_REF),$(TASK)),--task-ref '$(or $(TASK_REF),$(TASK))') $(if $(MODE),--mode '$(MODE)') $(if $(SUBJECT),--subject-path '$(SUBJECT)') $(if $(SUBJECT_KIND),--subject-kind '$(SUBJECT_KIND)') $(if $(VERDICT),--verdict '$(VERDICT)') $(if $(DECISION),--verdict-decision '$(DECISION)') $(if $(SESSION),--session '$(SESSION)') $(if $(RUN_ID),--review-run-id '$(RUN_ID)') $(if $(DOC),--doc '$(DOC)') $(LIFECYCLE_ARGS)
status: ## Orient on the active task / control plane [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) status $(LIFECYCLE_ARGS)
tasks: ## List active tasks and recommend the next safe step [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) tasks $(LIFECYCLE_ARGS)
# doctor (internal): cold-start aggregator. Returns one
# DoctorReceipt with env / mcp / branch / lifecycle / hooks
# facets in one structured payload.
doctor: ## One-shot cold-start diagnostic: env / mcp / branch / lifecycle / hooks
	@$(LIFECYCLE) doctor $(LIFECYCLE_ARGS)
# errors-report (internal): harvest the agent_errors ledger into
# class-level clusters. No SOURCES reads the primary repo handoff.db;
# SOURCES="<db-or-jsonl> ..." merges N consumer DBs / export bundles.
errors-report: ## Cluster captured agent errors: [SOURCES="<db|jsonl> ..."] [SINCE="<ts>"] [ERRORS_ARGS=...]
	@mcp-workbay-handoff errors-report $(foreach s,$(SOURCES),--source '$(s)') $(if $(SINCE),--since '$(SINCE)') $(ERRORS_ARGS)
# provision-env (internal follow-up): public convenience wrapper over the
# lifecycle ``provision-env`` subcommand. task-start and the orchestrator
# fresh-lane path provision the worktree-root ``.venv`` inline; this is the
# memorable manual-recovery command for an operator who needs to (re)provision
# an existing worktree's root ``.venv`` (pytest + editable packages) outside
# those flows — e.g. after the pyenv-shim red flag in the branch-lifecycle
# skill. Defaults the target worktree to ``$(CURDIR)`` (the directory ``make``
# was invoked from); override with ``WORKTREE=<path>``.
provision-env: ## Provision the worktree-root .venv (pytest + editable packages) for manual recovery: [WORKTREE=<path>] [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) provision-env --worktree '$(if $(WORKTREE),$(WORKTREE),$(CURDIR))' $(LIFECYCLE_ARGS)
# project-events-replay: internal replay tool used by maintenance scripts;
# intentionally hidden from `make help` so it does not surface as a
# routine operator target.
project-events-replay: ; @$(LIFECYCLE) project-events-replay $(LIFECYCLE_ARGS)
# tasks-gc janitor (internal): bulk-archive status=done internal-*
# rows whose internal parent is archived. Dry-run by default; APPLY=1 mutates.
# Intentionally hidden from `make help` — janitor target, not an
# operator entry point.
tasks-gc:              ; @mcp-workbay-handoff archive --operation gc $(if $(APPLY),--apply)
# format: hoist-safe formatter entry point. The branch-lifecycle skill
# tells operators to run "make format" after each slice (step 4); in
# the monorepo source layout `make format-all` is defined at the root
# Makefile and walks every package, but bootstrap consumers do not
# inherit that target — they only get this fragment. Consumers point
# `LIFECYCLE_FORMATTER` at whatever formatter command their repo ships
# (e.g. `LIFECYCLE_FORMATTER = $(MAKE) format-all` for the monorepo
# itself, or `LIFECYCLE_FORMATTER = ruff format .` for a single-package
# consumer). Default: a loud no-op that tells the operator to set the
# variable rather than silently doing nothing.
LIFECYCLE_FORMATTER ?= echo "make format: no LIFECYCLE_FORMATTER configured. Set it in your Makefile to your repo formatter (e.g. 'ruff format .' or '\$$(MAKE) format-all') so the branch-lifecycle skill's post-slice format step runs your tooling." >&2; exit 0
# implementation note: consumer-authored post-provision command for linked worktrees.
# Forwarded to the runner as WORKBAY_WORKTREE_BOOTSTRAP_CMD on task-start
# (shell-eval'd, worktree-rooted, best-effort). Empty default = feature off.
# The value is single-quote-wrapped in the task-start recipe (same trusted-
# operator limitation as TASK=/OBJECTIVE= above): a value containing a single
# quote is unsupported.
LIFECYCLE_WORKTREE_BOOTSTRAP ?=
format: ## Run the consumer-defined formatter; configure via LIFECYCLE_FORMATTER
	@$(LIFECYCLE_FORMATTER)

# sync-task-plan-checklist (internal): evidence-driven projection of
# handoff DB state onto the `- [ ]` / `- [x]` checkboxes in a task
# plan markdown file. Dry-run by default; APPLY=1 mutates. PLAN=
# overrides the task's stored ``task_plan_path``. Granular: every
# flipped box must trace back to a specific DB record (a close_slice
# decision's changed_files, a record_event(test_result) command, or
# an explicit decision id reference). One-way ratchet (never unticks),
# Stretch never auto-ticks.
attest: ## Record plan attestation criterion: TASK=<ref> CRITERION=<id>
	@$(LIFECYCLE) attest $(if $(TASK),--task '$(TASK)') $(if $(CRITERION),--criterion '$(CRITERION)') $(LIFECYCLE_ARGS)

plan-status: ## Project task-plan checklist from handoff evidence: TASK=<ref> [PLAN=<path>]
	@$(LIFECYCLE) plan-status $(if $(TASK),--task '$(TASK)') $(if $(PLAN),--plan '$(PLAN)') $(LIFECYCLE_ARGS)

sync-task-plan-checklist: ## Sync task-plan `- [ ]` boxes from handoff DB evidence: TASK=<ref> [APPLY=1] [PLAN=<path>]
	@$(LIFECYCLE) sync-task-plan-checklist $(if $(TASK),--task '$(TASK)') $(if $(PLAN),--plan '$(PLAN)') $(if $(APPLY),--apply) $(LIFECYCLE_ARGS)

# task-plan-checklist-audit (internal): read-only inspection
# of `- [ ]` / `- [x]` state for one or more task refs / plan files.
# Never writes. Per-plan rows with already_ticked, tick_candidates,
# unresolved, stretch_skipped, and warnings. Duplicate task IDs across
# packages (e.g. the internal collision) surface as separate rows.
task-plan-checklist-audit: ## Audit task-plan checklist state read-only: TASKS='internal ...' [PLANS='path1 path2'] [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) task-plan-checklist-audit $(if $(TASKS),--tasks '$(TASKS)') $(if $(PLANS),--plans '$(PLANS)') $(LIFECYCLE_ARGS)

# task-plan-checklist-backfill (internal): historical reconciler.
# Runs sync_task_plan_checklist's parse/resolve/apply across the supplied
# refs/plans. Dry-run by default; APPLY=1 mutates. Detects task_ref
# collisions (internal shape) and suppresses bare ``Slice N`` matching
# for those refs so a slice-close decision recorded for one plan cannot
# tick a bare ``Slice N`` box in the other plan.
task-plan-checklist-backfill: ## Backfill historical task-plan checks: TASKS='internal ...' [PLANS='path1 path2'] [APPLY=1] [LIFECYCLE_ARGS=--json]
	@$(LIFECYCLE) task-plan-checklist-backfill $(if $(TASKS),--tasks '$(TASKS)') $(if $(PLANS),--plans '$(PLANS)') $(if $(APPLY),--apply) $(LIFECYCLE_ARGS)
