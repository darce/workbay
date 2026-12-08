# WorkBay — distribution automation
#
# `make release-public` (scripts/release_public.py) is the authoritative
# public-release path — git-only mirror; see docs/RELEASING.md. scripts/release.sh
# remains the plan/status/tag helper; the retired release-pending/all/package
# targets (the deleted PyPI publish flow) were removed.
# Authoritative playbook: docs/RELEASING.md.
#
# Usage examples:
#   make preflight                          # checklist only
#   make release-status                     # show package/tag release state (git-only)
#   make release-plan FLAGS=--json          # show the canonical machine-readable release plan
#   make release-public                     # orchestrate the public-release flow (dry-run by default)
#   make release-public FLAGS=--execute     # push/tag after interactive confirmation
#   make release-prepare PKG=workbay-protocol BUMP=patch
#   make release-monorepo TAG=v0.1.3
#   make dogfood DOGFOOD_SOURCE=package     # install from the built package payload (no PyPI)
#
# Variables:
#   PKG     — package directory under packages/ for release-prepare
#   TAG     — monorepo tag (vX.Y.Z) for release-monorepo
#   FLAGS   — extra flags forwarded to scripts/release.sh
#   DOGFOOD_SOURCE         — git_overlay (default), package, or worktree
#   DOGFOOD_STUDIO         — 0 (default) or 1; install Studio after worktree install/status
#   DOGFOOD_BOOTSTRAP_SPEC    — git+ uv spec used when DOGFOOD_SOURCE=package (never a bare dist name)
#   DOGFOOD_SYSTEM_SPEC       — git+ uv spec used when DOGFOOD_SOURCE=package (never a bare dist name)
#   DOGFOOD_PROTOCOL_SPEC     — git+ uv spec used when DOGFOOD_SOURCE=package (never a bare dist name)
#   DOGFOOD_HANDOFF_SPEC      — git+ uv spec used when DOGFOOD_SOURCE=package (never a bare dist name)
#   DOGFOOD_ORCHESTRATOR_SPEC — git+ uv spec used when DOGFOOD_SOURCE=package (never a bare dist name)
#                               Runtime closure members are derived dynamically from
#                               workbay_bootstrap.gitonly_closure.GITONLY_RUNTIME_MEMBERS; any future
#                               member can also be overridden via DOGFOOD_SPEC_<UPPER_SNAKE>.
#   DOGFOOD_GIT_URL           — public mirror URL composed into the package-mode specs
#   DOGFOOD_PACKAGE_REF       — tag/branch for package-mode specs (DOGFOOD_REF, else TAG, else main)

SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c

# Judge = directory of the `-f` Makefile. Subject = `-C` / CURDIR.
# `make -f <judge>/Makefile -C <subject> lane-check` must not resolve includes
# or parse-time discovery against the subject: a subject cannot supply (or
# omit) the instrument that measures it.
JUDGE_ROOT := $(abspath $(dir $(firstword $(MAKEFILE_LIST))))

MANIFEST_HELPER := $(JUDGE_ROOT)/scripts/release_manifest.py
# Bare python3 may be a pyenv shim that fails with EPERM, while make hides shell status.
JUDGE_PYTHON := $(if $(shell test -x '$(JUDGE_ROOT)/.venv/bin/python' && printf yes),$(JUDGE_ROOT)/.venv/bin/python,python3)
JUDGE_PYTHON_RC = $(shell $(JUDGE_PYTHON) -c pass >/dev/null 2>&1 && echo 0 || echo $$?)
PACKAGES := $(shell $(JUDGE_PYTHON) $(MANIFEST_HELPER) list --field name)
# False-green guard: $(shell ...) swallows the helper's exit status, so a broken
# manifest helper (path/name skew, import error) silently yields an empty PACKAGES
# and every per-package loop (test/check/format) runs zero suites and reports green.
# Refuse to parse with an empty package set so the failure is loud, not silent.
$(if $(strip $(PACKAGES)),,$(error release_manifest.py produced no packages — manifest helper failed or manifest is empty (false-green guard); interpreter '$(JUDGE_PYTHON)' exits $(JUDGE_PYTHON_RC) (a nonzero status means the interpreter failed; status 0 means the helper or the manifest failed); run: $(JUDGE_PYTHON) $(MANIFEST_HELPER) list --field name))
RELEASE_PACKAGES := $(shell $(JUDGE_PYTHON) $(MANIFEST_HELPER) list --release-only --field name)
$(if $(strip $(RELEASE_PACKAGES)),,$(error release_manifest.py produced no release packages — manifest helper failed (false-green guard); interpreter '$(JUDGE_PYTHON)' exits $(JUDGE_PYTHON_RC) (a nonzero status means the interpreter failed; status 0 means the helper or the manifest failed); run: $(JUDGE_PYTHON) $(MANIFEST_HELPER) list --release-only --field name))
# Manifest/disk skew guard: every manifest package must have its dir on disk. The
# per-package test/check/versions/clean loops all assume `packages/<name>`, so a
# manifest entry whose dir is gone (rename skew) otherwise slips through silently
# (e.g. `clean` rm -rf's a nonexistent dir, `versions` skips it).
$(foreach p,$(PACKAGES),$(if $(wildcard $(JUDGE_ROOT)/packages/$(p)/pyproject.toml),,$(error manifest lists package '$(p)' but $(JUDGE_ROOT)/packages/$(p)/pyproject.toml is missing — manifest/disk skew)))
RELEASE  := scripts/release.sh
FLAGS    ?=
DOGFOOD_SOURCE ?= git_overlay
DOGFOOD_STUDIO ?= 0
# Package-mode uvx specs must resolve from the git mirror, never a bare dist name
# (bare names hit PyPI and can silently install stale unyanked 0.2.x releases).
# Shape mirrors workbay_bootstrap.gitonly_closure.git_member_spec:
#   git+<url>@<ref>#subdirectory=packages/<member>
# Make treats bare # as a comment, so the fragment is escaped as \#.
DOGFOOD_GIT_URL ?= https://github.com/darce/workbay.git
DOGFOOD_PACKAGE_REF ?= $(if $(strip $(DOGFOOD_REF)),$(DOGFOOD_REF),$(if $(strip $(TAG)),$(TAG),main))
DOGFOOD_BOOTSTRAP_SPEC ?= git+$(DOGFOOD_GIT_URL)@$(DOGFOOD_PACKAGE_REF)\#subdirectory=packages/workbay-bootstrap
DOGFOOD_SYSTEM_SPEC ?= git+$(DOGFOOD_GIT_URL)@$(DOGFOOD_PACKAGE_REF)\#subdirectory=packages/workbay-system
DOGFOOD_PROTOCOL_SPEC ?= git+$(DOGFOOD_GIT_URL)@$(DOGFOOD_PACKAGE_REF)\#subdirectory=packages/workbay-protocol
DOGFOOD_HANDOFF_SPEC ?= git+$(DOGFOOD_GIT_URL)@$(DOGFOOD_PACKAGE_REF)\#subdirectory=packages/mcp-workbay-handoff
DOGFOOD_ORCHESTRATOR_SPEC ?= git+$(DOGFOOD_GIT_URL)@$(DOGFOOD_PACKAGE_REF)\#subdirectory=packages/mcp-workbay-orchestrator
# Authoritative runtime member set, derived lazily from workbay_bootstrap.gitonly_closure
# so adding a member there flows into package-mode dogfood without editing this Makefile.
DOGFOOD_CLOSURE_PYTHONPATH := $(JUDGE_ROOT)/packages/workbay-bootstrap/src:$(JUDGE_ROOT)/packages/workbay-protocol/src
DOGFOOD_RUNTIME_MEMBERS = $(shell PYTHONPATH="$(DOGFOOD_CLOSURE_PYTHONPATH)" "$(JUDGE_PYTHON)" -c "from workbay_bootstrap.gitonly_closure import GITONLY_RUNTIME_MEMBERS; print(' '.join(GITONLY_RUNTIME_MEMBERS))" 2>/dev/null)
dogfood-member-spec = $(if $(filter workbay-bootstrap,$(1)),$(DOGFOOD_BOOTSTRAP_SPEC),$(if $(filter workbay-system,$(1)),$(DOGFOOD_SYSTEM_SPEC),$(if $(filter workbay-protocol,$(1)),$(DOGFOOD_PROTOCOL_SPEC),$(if $(filter mcp-workbay-handoff,$(1)),$(DOGFOOD_HANDOFF_SPEC),$(if $(filter mcp-workbay-orchestrator,$(1)),$(DOGFOOD_ORCHESTRATOR_SPEC),$(or $(DOGFOOD_SPEC_$(shell printf '%s' '$(1)' | tr '[:lower:]-' '[:upper:]_')),git+$(DOGFOOD_GIT_URL)@$(DOGFOOD_PACKAGE_REF)\#subdirectory=packages/$(1)))))))
DOGFOOD_EXTRA_WITH_ARGS = $(foreach m,$(filter-out workbay-bootstrap workbay-system,$(DOGFOOD_RUNTIME_MEMBERS)),--with $(call shell-quote,$(call dogfood-member-spec,$(m))))
DOGFOOD_UVX_FLAGS ?= --refresh
# Extra flags forwarded verbatim to every `workbay-bootstrap install`
# invocation inside `make dogfood` — the sanctioned opt-in path for the
# cross-harness Stop adapters declared in portable_commands.json, e.g.
# `make dogfood DOGFOOD_INSTALL_FLAGS=--install-claude-stop-hook-local`
# (also: --install-codex-stop-hook, --install-vscode-stop-hook,
# --install-grok-stop-hook). Never applied to
# `status` invocations.
DOGFOOD_INSTALL_FLAGS ?=

# Wire the lifecycle.mk `make format` target (the hoist-safe entry
# point referenced by the branch-lifecycle skill) to this monorepo's
# `format-all` walker. Bootstrap consumers without a `format-all`
# target override this in their own Makefile (or accept the loud no-op
# default that lifecycle.mk ships).
LIFECYCLE_FORMATTER := $(MAKE) format-all
# Canvas provisions and gates independently of WorkBay worktrees.
LIFECYCLE_WORKTREE_BOOTSTRAP :=

# Pull in package-owned Make fragments. implementation note S3: the shipped overlay
# fragments are co-located under the payload; the internal-only evals fragment
# stays at its pre-S3 location, so include it separately. Use `-include` so a
# missing fragment never blocks the root `Makefile`. Paths are judge-absolute:
# GNU make chdirs for `-C` before resolving relative includes, so a
# subject-relative glob would load (or miss) the subject's checkout.
-include $(JUDGE_ROOT)/packages/workbay-system/workbay_system/payload/Makefile.d/*.mk
-include $(JUDGE_ROOT)/packages/workbay-system/Makefile.d/evals.mk
-include $(JUDGE_ROOT)/mk/vm-ci.mk

.DEFAULT_GOAL := help

.PHONY: help
help:
	@awk 'BEGIN{FS=":.*##"} /^[a-zA-Z0-9_.-]+:.*##/ {printf "  \033[1;36m%-22s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# ----- implementation note retrieval-eval (offline batch; smoke fixture by default) ---
# Writes a markdown report. Smoke data is synthetic / non-authoritative — no S3
# verdict. Real runs need operator S1 ground truth + WORKBAY_RETRIEVAL_EVAL_SNAPSHOT.
RETRIEVAL_EVAL_PYTHON ?= $(abspath .venv/bin/python)
RETRIEVAL_EVAL_PKG_SRC := $(abspath packages/mcp-workbay-handoff/src)
RETRIEVAL_EVAL_OUT ?= tmp/retrieval-eval-report.md
RETRIEVAL_EVAL_FIXTURE ?= smoke

.PHONY: retrieval-eval
retrieval-eval: ## implementation note offline retrieval-eval harness → markdown report (default: synthetic smoke)
	@mkdir -p "$(dir $(RETRIEVAL_EVAL_OUT))"
	@PYTHONPATH="$(RETRIEVAL_EVAL_PKG_SRC)$(if $(PYTHONPATH),:$(PYTHONPATH),)" \
		$(RETRIEVAL_EVAL_PYTHON) -m workbay_handoff_mcp.embeddings.retrieval_eval_cli \
		--fixture "$(RETRIEVAL_EVAL_FIXTURE)" \
		--out "$(RETRIEVAL_EVAL_OUT)"

.PHONY: retrieval-eval-ci
retrieval-eval-ci: ## Gate offline retrieval regressions and write synthetic smoke Markdown and JSON reports
	@PYTHONPATH="$(RETRIEVAL_EVAL_PKG_SRC)$(if $(PYTHONPATH),:$(PYTHONPATH),)" \
		$(RETRIEVAL_EVAL_PYTHON) -m workbay_handoff_mcp.embeddings.retrieval_eval_cli --ci-gate

# ----- gates ----------------------------------------------------------------

.PHONY: sync
sync: ## Re-sync the workspace root .venv from uv.lock (implementation note D1)
	@$(JUDGE_PYTHON) scripts/dev_install.py --check-only --repo "$(CURDIR)" --venv "$(CURDIR)/.venv"
	uv sync
	@$(MAKE) dev-install  # uv sync reinstalls copies (no PEP 660); re-heal src redirects

.PHONY: sync-handoff-embeddings
sync-handoff-embeddings: ## Provision mcp-workbay-handoff[embeddings] into root .venv (implementation note)
	# Durable path: root pyproject [dependency-groups].dev pins
	# mcp-workbay-handoff[embeddings], so `uv sync` / `uv sync --group dev` keep
	# numpy/onnxruntime/tokenizers in the root .venv that mcp_launch.py execs.
	# Scope: the root .venv dev workspace only (the local server/worker path).
	# An isolated `uv tool install` console or `uv run` env is NOT covered here —
	# reprovision those with `uv tool install --with 'mcp-workbay-handoff[embeddings] @ git+<WorkBay mirror>@<tag>#subdirectory=packages/mcp-workbay-handoff' ...`
	# or the equivalent extra on that env. Schema skew on those same tool installs
	# is a separate gap (REV-A-002) closed by scripts/uv_tool_schema_drift.py +
	# `make sync-uv-tool-schema-drift` and the doctor `uv_tool_schema_skew` facet.
	# After sync: if doctor reports embedding_backfill_gap, run
	# `make backfill-handoff-embeddings`, then operator-owned MCP restart.
	# Do not invoke the backfill from this recipe — inference is opt-in.
	uv sync --group dev
	@$(MAKE) dev-install  # re-heal src redirects reverted by uv sync

.PHONY: backfill-handoff-embeddings
backfill-handoff-embeddings: ## Opt-in backfill of historical concept embeddings (never run by sync). Pass BACKFILL_ARGS="--dry-run" / "--limit N" / "--kinds kind1,kind2".
	@PYTHONPATH="$(SYSTEM_PYTHONPATH)" $(SYSTEM_PYTHON) -m workbay_handoff_mcp.scripts.backfill_concept_embeddings $(BACKFILL_ARGS)

.PHONY: sync-version-drift-venv
sync-version-drift-venv: ## Re-derive drifted version_of installs in the root .venv (uv sync --reinstall-package + best-effort cache clean; WD-04)
	@names=$$("$(SYSTEM_PYTHON)" scripts/version_of_drift.py --print-drifted-names); \
	if [ -z "$$names" ]; then \
		echo "sync-version-drift-venv: no drift"; \
	else \
		args=""; for n in $$names; do args="$$args --reinstall-package $$n"; done; \
		uv sync $$args; \
		for n in $$names; do uv cache clean "$$n" 2>/dev/null || true; done; \
	fi
	@$(MAKE) dev-install  # re-heal src redirects reverted by any uv sync above

.PHONY: sync-uv-tool-schema-drift
sync-uv-tool-schema-drift: ## Reinstall uv tools whose vendored HANDOFF_SCHEMA_VERSION differs from in-tree source (REV-A-002)
	"$(SYSTEM_PYTHON)" scripts/uv_tool_schema_drift.py --reinstall

.PHONY: preflight
preflight: ## Run the pre-release checklist (clean tree, tests, contract, rehearsal)
	@# release.sh preflight already runs the built-artifact privacy check.
	$(RELEASE) preflight $(FLAGS)

.PHONY: test
test: ## Run every package's pytest suite
	@for pkg in $(PACKAGES); do \
	    echo "==> $$pkg"; \
	    scripts/assert_gate_interpreter.sh "$(WORKSPACE_PYTHON)" "$$pkg" || exit 1; \
	    (cd packages/$$pkg && "$(WORKSPACE_PYTHON)" -m pytest -q) || exit 1; \
	done

.PHONY: test-files
test-files: ## Run named pytest files: WORKBAY_TEST_FILES="a.py,b.py::test_x" (remote: WORKBAY_REMOTE_GATE_ENV="WORKBAY_TEST_FILES=..." make check-remote TARGETS=test-files)
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "test-files"
	@PYTHONPATH="$(CONTRACT_PYTHONPATH)" $(SYSTEM_PYTHON) scripts/run_named_tests.py

# The contract test runs `workbay_handoff_mcp`, `workbay_orchestrator_mcp`, and
# `workbay_protocol` in-process against each other. Resolve all three from the
# worktree's own `src/` via PYTHONPATH (mirroring `check-system`) so the gate
# needs no editable install and survives worktree teardown — a stale ambient
# editable install pointing at a removed worktree must not break this gate.
CONTRACT_PYTHONPATH := $(CURDIR)/packages/workbay-protocol/src:$(CURDIR)/packages/mcp-workbay-handoff/src:$(CURDIR)/packages/mcp-workbay-orchestrator/src$(if $(PYTHONPATH),:$(PYTHONPATH))
WORKSPACE_PYTHON ?= $(CURDIR)/.venv/bin/python

# FXGATE-VENVREAP-01: before package-scoped pytest, assert the interpreter is
# present+executable. On failure emit GATE_INTERPRETER_VANISHED (exit 78) so a
# reaped .venv is never mistaken for a suite regression. Helper:
# scripts/assert_gate_interpreter.sh. Used by check-protocol / check-system /
# check-system-integration / check-bootstrap and the convenience `test` loop.

.PHONY: test-contract
test-contract: ## Run the cross-package protocol contract test
	@REQ='import pytest, fastmcp'; \
	PY="$(WORKSPACE_PYTHON)"; \
	if ! test -x "$$PY"; then \
	    echo "test-contract: workspace .venv missing at $$PY — run \`make sync\` first." >&2; \
	    exit 1; \
	fi; \
	if ! "$$PY" -c "$$REQ" >/dev/null 2>&1; then \
	    echo "test-contract: $$PY cannot import pytest+fastmcp — run \`make sync\`." >&2; \
	    exit 1; \
	fi; \
	cd packages/mcp-workbay-orchestrator && \
	    PYTHONPATH="$(CONTRACT_PYTHONPATH)" "$$PY" -m pytest tests/test_protocol_contract.py -q

# workbay-system owns no installable package — its suite pins the plugin,
# skill, and Make-target contracts and imports only `workbay_handoff_mcp` and
# `workbay_protocol`. Run it against the sibling `src/` trees via PYTHONPATH
# (mirroring CI's workbay-system job) so the gate needs no editable install;
# the subprocess-spawning plan-target tests inherit and prepend to PYTHONPATH,
# so `workbay_protocol` resolves inside those subprocesses too. Use the
# workspace root ``.venv`` (implementation note D5). Override with
# ``make check-system SYSTEM_PYTHON=/path/to/python``.
# check-protocol, check-dead-code and check-ssot-contracts run
# test_ssot_dedup_contracts.py, which imports all four candidate trees below;
# each one sits ahead of site-packages so an editable install from another
# checkout in the shared interpreter cannot answer for this candidate [TEST-20].
SYSTEM_PYTHON ?= $(WORKSPACE_PYTHON)
SYSTEM_PYTHONPATH := $(CURDIR)/packages/workbay-protocol/src:$(CURDIR)/packages/mcp-workbay-handoff/src:$(CURDIR)/packages/workbay-bootstrap/src:$(CURDIR)/packages/mcp-workbay-orchestrator/src$(if $(PYTHONPATH),:$(PYTHONPATH))

DISK_FLOOR_MB ?= 3072
.PHONY: check-disk-space
check-disk-space: ## Preflight: fail fast if a working volume (tmp, uv cache, or repo) is nearly full
	@rc=0; \
	for label in tmp uv_cache repo; do \
	    case "$$label" in \
	        tmp) vol="$${TMPDIR:-/tmp}" ;; \
	        uv_cache) vol="$$(uv cache dir 2>/dev/null)" ;; \
	        repo) vol="$(CURDIR)" ;; \
	    esac; \
	    if [ -z "$$vol" ] || [ ! -e "$$vol" ]; then \
	        echo "check-disk-space: FAIL volume=$$label path=$$vol reason=path_unavailable" >&2; \
	        rc=1; \
	        continue; \
	    fi; \
	    if ! avail=$$(df -Pm "$$vol" 2>/dev/null | awk 'NR==2{print $$4}'); then \
	        echo "check-disk-space: FAIL volume=$$label path=$$vol reason=df_failed" >&2; \
	        exit 1; \
	    fi; \
	    case "$$avail" in ''|*[!0-9]*) \
	        echo "check-disk-space: FAIL volume=$$label path=$$vol reason=invalid_free_mb value='$$avail'" >&2; \
	        exit 1;; \
	    esac; \
	    if [ "$$avail" -lt "$(DISK_FLOOR_MB)" ]; then \
	        echo "check-disk-space: FAIL volume=$$label free_mb=$$avail floor_mb=$(DISK_FLOOR_MB) path=$$vol" >&2; \
	        rc=1; \
	    else \
	        echo "check-disk-space: OK volume=$$label free_mb=$$avail floor_mb=$(DISK_FLOOR_MB) path=$$vol"; \
	    fi; \
	done; \
	exit $$rc

.PHONY: check-runtime-state
check-runtime-state: ## Preflight: fail fast if local projection runtime state is unsafe
	@PYTHONPATH="$(SYSTEM_PYTHONPATH)" DISK_FLOOR_MB="$(DISK_FLOOR_MB)" $(SYSTEM_PYTHON) packages/workbay-system/workbay_system/payload/scripts/workbay_lifecycle/handlers/check_runtime_state.py

.PHONY: check-protocol
check-protocol: check-disk-space ## Run the workbay-protocol suite (env-alias/schema/grammar/packaging contracts)
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-protocol"
	@PYTHONPATH="$(SYSTEM_PYTHONPATH)" "$(SYSTEM_PYTHON)" -m pytest packages/workbay-protocol/tests -q

PYTEST_WORKERS ?= 4
# Lazy (=) so the probe only runs when a parallel test recipe expands it;
# auto-serial when the interpreter lacks pytest-xdist (never pass -n 0).
SYSTEM_XDIST_AVAILABLE = $(shell $(SYSTEM_PYTHON) -c "import xdist" 2>/dev/null && echo 1)

.PHONY: check-system
check-system: check-disk-space check-review-pipeline check-duplicate-test-basenames ## Run the workbay-system FAST suite (plugin/skill/Make-target contracts) + scripts/ unit tests, EXCLUDING integration-marked tests (PYTEST_WORKERS, default 4; 0 = serial; auto-serial when xdist missing). Integration tests run via check-system-integration; check-all runs both.
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-system"
	@PYTHONPATH="$(SYSTEM_PYTHONPATH)" "$(SYSTEM_PYTHON)" -m pytest packages/workbay-system/tests scripts/tests -m "not integration" -q --durations=25 $(if $(and $(filter-out 0,$(PYTEST_WORKERS)),$(SYSTEM_XDIST_AVAILABLE)),-n $(PYTEST_WORKERS),)

.PHONY: check-duplicate-test-basenames
check-duplicate-test-basenames: ## Fail when check-system's collected test roots share a test-module basename
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-duplicate-test-basenames"
	@"$(SYSTEM_PYTHON)" scripts/check_duplicate_test_basenames.py

# Anti-accretion gate: every package source module needs a production import,
# a literal dispatch/entry-point reference, or a dated owner entry in
# docs/specs/dead-code-allowlist.json. Exit 1 names each new unwired module.
# The second step is the strict allowlist validator: every entry that is not a
# standalone entry point needs a YYYY-MM-DD date, an owner and a resolvable
# ADR/decision/task/path reference ("later" fails).
SSOT_CONTRACTS_TEST := packages/workbay-protocol/tests/test_ssot_dedup_contracts.py
.PHONY: check-dead-code
check-dead-code: ## Fail when a package source module has no production caller and no dated allowlist entry (docs/specs/dead-code-allowlist.json)
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-dead-code"
	@"$(SYSTEM_PYTHON)" scripts/dead_code_candidates.py --check-test-only-modules --fail-on-test-only
	@PYTHONPATH="$(SYSTEM_PYTHONPATH)" "$(SYSTEM_PYTHON)" -m pytest -q -p no:cacheprovider "$(SSOT_CONTRACTS_TEST)::test_dead_code_allowlist_entries_are_dated_and_owned"

# SSOT contracts read copies outside packages/workbay-protocol (the two
# _declared_fastmcp shims, the _validate_headref script copies, the lane-key
# callers, the culled modules) and run the whole-checkout dead-code scan, so
# check-all keys this target on the full tree rather than on check-protocol's
# protocol-only stamp.
.PHONY: check-ssot-contracts
check-ssot-contracts: ## Run the internal SSOT/dedup contracts (declared_fastmcp, git_ref_guard, lane key, dead-code gate)
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-ssot-contracts"
	@PYTHONPATH="$(SYSTEM_PYTHONPATH)" "$(SYSTEM_PYTHON)" -m pytest -q "$(SSOT_CONTRACTS_TEST)"

.PHONY: check-review-pipeline
check-review-pipeline: check-disk-space ## Run the deterministic review-pipeline tests (explicit collection; no wildcard)
	@$(_RP_JUDGE_ROOT)/scripts/assert_gate_interpreter.sh "$(_RP_PYTHON)" "check-review-pipeline"
	@JUDGE_ROOT="$(_RP_JUDGE_ROOT)" SYSTEM_PYTHON="$(_RP_PYTHON)" WORKBAY_DISABLE_PYTEST_PATH_GUARD=1 PYTHONPATH="$(_RP_PYTHONPATH)" "$(_RP_PYTHON)" -m pytest -q "$(_RP_JUDGE_ROOT)/packages/workbay-system/workbay_system/payload/scripts/test_review_pipeline.py"

.PHONY: check-hooks
check-hooks: check-disk-space check-hook-twin-parity ## Run all eligible root hook tests once, plus audited location-dependent payload copies
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-hooks"
	@# Separate invocations avoid twin module basename collisions.
	@# Both nested regression files run directly in the same command.
	@WORKBAY_DISABLE_PYTEST_PATH_GUARD=1 PYTHONPATH="$(SYSTEM_PYTHONPATH)" $(SYSTEM_PYTHON) -m pytest -q \
		--deselect scripts/hooks/git/test_check_root_branch.py::test_a1_regression_suite_still_passes \
		scripts/hooks/git/test_check_root_branch.py \
		scripts/hooks/test_ace_detect.py \
		scripts/hooks/test_active_task_context.py \
		scripts/hooks/test_active_task_context_fast_path.py \
		scripts/hooks/test_active_task_context_identity_import.py \
		scripts/hooks/test_active_task_context_probe_error.py \
		scripts/hooks/test_active_task_context_revision_freshness.py \
		scripts/hooks/test_active_task_context_revision_scope.py \
		scripts/hooks/test_advise_worktree_cd.py \
		scripts/hooks/test_bash_isolation_guard_cwd.py \
		scripts/hooks/test_bash_isolation_guard_formatter_scope.py \
		scripts/hooks/test_branch_grammar_fallback_drift.py \
		scripts/hooks/test_branch_isolation_guard_statusscope.py \
		scripts/hooks/test_branch_isolation_guard_timeout.py \
		scripts/hooks/test_branch_isolation_policy_split.py \
		scripts/hooks/test_check_branch_naming.py \
		scripts/hooks/test_check_root_on_main.py \
		scripts/hooks/test_codex_exec_command_transport.py \
		scripts/hooks/test_codex_hook_wiring.py \
		scripts/hooks/test_coherence_self_check.py \
		scripts/hooks/test_compaction_failed_capture.py \
		scripts/hooks/test_dirty_permitted_carveout.py \
		scripts/hooks/test_envfile.py \
		scripts/hooks/test_filter_test_output.py \
		scripts/hooks/test_guard_agent_remote_only_implementation.py \
		scripts/hooks/test_guard_archived_plan_checklist_unborn_head.py \
		scripts/hooks/test_guard_bash_lifecycle_primitives.py \
		scripts/hooks/test_guard_bash_main_branch_env_alias.py \
		scripts/hooks/test_guard_bash_main_branch_lightweight.py \
		scripts/hooks/test_guard_bash_main_branch_root_switch.py \
		scripts/hooks/test_guard_bash_main_branch_telemetry.py \
		scripts/hooks/test_guard_codemap_first.py \
		scripts/hooks/test_guard_main_branch_active_task_probe.py \
		scripts/hooks/test_guard_main_branch_inline_path_normalize.py \
		scripts/hooks/test_guard_path_spelling_inversion.py \
		scripts/hooks/test_guard_rationale_size.py \
		scripts/hooks/test_guard_review_finding_resolve.py \
		scripts/hooks/test_harness_contract_missing_policy.py \
		scripts/hooks/test_harness_contract_stale_escalation.py \
		scripts/hooks/test_harness_hook_configs.py \
		scripts/hooks/test_hook_inner_timeout_budget.py \
		scripts/hooks/test_interp.py \
		scripts/hooks/test_interp_origin_guard.py \
		scripts/hooks/test_launch_python.py \
		scripts/hooks/test_protocol_validation_wiring.py \
		scripts/hooks/test_record_file_touch.py \
		scripts/hooks/test_regenerate_task_views.py \
		scripts/hooks/test_reinject_compact_event_dedupe.py \
		scripts/hooks/test_reinject_origin_cap.py \
		scripts/hooks/test_repo_root_coverage.py \
		scripts/hooks/test_resolve_handoff_src.py \
		scripts/hooks/test_resolve_repo_root_ssot.py \
		scripts/hooks/test_shell_tool_payload.py \
		scripts/hooks/test_slim_handoff_response.py \
		scripts/hooks/test_state_dirty_tracked_clean.py \
		scripts/hooks/test_validate_mcp_dict_params.py \
		scripts/hooks/test_worktree_branch_resolution.py \
		scripts/hooks/test_worktree_drift_ambiguity_fallback.py \
		scripts/hooks/test_worktree_drift_unchanged.py \
		scripts/hooks/test_worktree_identity.py
	@WORKBAY_DISABLE_PYTEST_PATH_GUARD=1 PYTHONPATH="$(SYSTEM_PYTHONPATH)" $(SYSTEM_PYTHON) -m pytest -q \
		packages/workbay-system/workbay_system/payload/scripts/hooks/test_active_task_context.py \
		packages/workbay-system/workbay_system/payload/scripts/hooks/test_active_task_context_probe_error.py \
		packages/workbay-system/workbay_system/payload/scripts/hooks/test_guard_bash_lifecycle_primitives.py \
		packages/workbay-system/workbay_system/payload/scripts/hooks/test_worktree_drift_ambiguity_fallback.py
	@# Non-empty collection pin on the copy executed above.
	@root_n=$$(WORKBAY_DISABLE_PYTEST_PATH_GUARD=1 PYTHONPATH="$(SYSTEM_PYTHONPATH)" $(SYSTEM_PYTHON) -m pytest --collect-only -q scripts/hooks/test_check_branch_naming.py 2>/dev/null | grep -c '::' || true); \
	if [ "$$root_n" -le 0 ]; then echo "check-hooks: collection empty: scripts/hooks/test_check_branch_naming.py" >&2; exit 1; fi
	@# Non-empty collection pin on the copy executed above.
	@root_n=$$(WORKBAY_DISABLE_PYTEST_PATH_GUARD=1 PYTHONPATH="$(SYSTEM_PYTHONPATH)" $(SYSTEM_PYTHON) -m pytest --collect-only -q scripts/hooks/test_guard_bash_lifecycle_primitives.py 2>/dev/null | grep -c '::' || true); \
	if [ "$$root_n" -le 0 ]; then echo "check-hooks: collection empty: scripts/hooks/test_guard_bash_lifecycle_primitives.py" >&2; exit 1; fi

	@# Payload-only remedy assertion also requires a non-empty collection.
	@payload_n=$$(WORKBAY_DISABLE_PYTEST_PATH_GUARD=1 PYTHONPATH="$(SYSTEM_PYTHONPATH)" $(SYSTEM_PYTHON) -m pytest --collect-only -q packages/workbay-system/workbay_system/payload/scripts/hooks/test_guard_bash_lifecycle_primitives.py 2>/dev/null | grep -c '::' || true); \
	if [ "$$payload_n" -le 0 ]; then echo "check-hooks: collection empty: payload lifecycle primitives" >&2; exit 1; fi

# Read-only by construction: three pytest modules that only enumerate via
# `git ls-files` and compare bytes. It must NEVER depend on `dogfood-link`,
# which replaces scripts/hooks with a symlink — that mutated the tree mid-check,
# deleted ~94 tracked files and dirtied main, and was removed from the check
# path for exactly that reason. A gate that edits the tree it is auditing
# cannot report on it.
.PHONY: check-hook-twin-parity
check-hook-twin-parity: ## Fail on root<->payload twin drift across the WHOLE hooks/lifecycle trees + remote_agent.sh (read-only; ~4s). Wired into check-all.
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-hook-twin-parity"
	@PYTHONPATH="$(SYSTEM_PYTHONPATH)" $(SYSTEM_PYTHON) -m pytest -q --tb=line \
		packages/workbay-system/tests/hooks/test_hooks_root_payload_parity_0158.py \
		packages/workbay-system/tests/test_remote_agent_root_payload_parity.py \
		packages/workbay-system/tests/test_lifecycle_root_payload_parity.py

.PHONY: check-system-integration
check-system-integration: check-disk-space ## Run workbay-system integration-marked tests SERIALLY (subprocess make/CLI/uv/scratch-DB heavy; xdist-free to avoid concurrent uv-sync disk peak on 8GB)
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-system-integration"
	@PYTHONPATH="$(SYSTEM_PYTHONPATH)" $(SYSTEM_PYTHON) -m pytest packages/workbay-system/tests scripts/tests -m integration -q --durations=25

.PHONY: check-workbay
check-workbay: check-disk-space ## Run the workbay front-door suite (console-script delegation + packaging/privacy)
	uv run --project packages/workbay --extra dev python -m pytest packages/workbay/tests -q

.PHONY: check-bootstrap
check-bootstrap: check-disk-space ## Run the workbay-bootstrap suite (CLI/install/overlay/embedding-provision) — mirrors GitHub CI; also usable as a remote-gate TARGET (clean clone avoids local stale-editable skew)
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-bootstrap"
	@"$(SYSTEM_PYTHON)" -m pytest packages/workbay-bootstrap/tests -q

.PHONY: check-mcp-pins
check-mcp-pins: ## Verify managed MCP-server uvx pins agree across both pin sites + the published version
	python scripts/check_mcp_pin_drift.py

.PHONY: mcp-pins-sync
mcp-pins-sync: ## Regenerate bootstrap _mcp_pins.py from the canonical mcp_servers.yaml (implementation note)
	python scripts/mcp_pins.py sync

.PHONY: mcp-pins-check
mcp-pins-check: ## Fail if bootstrap _mcp_pins.py drifts from the canonical mcp_servers.yaml
	python scripts/mcp_pins.py check

.PHONY: stack-pins-sync
stack-pins-sync: ## Regenerate workbay anchor exact pins from sibling pyproject versions
	python scripts/stack_pins.py sync

.PHONY: stack-pins-check
stack-pins-check: ## Fail if workbay anchor pins drift from sibling pyproject versions
	python scripts/stack_pins.py check

.PHONY: version-literal-check
version-literal-check: ## Fail if a package __init__ hand-copies a __version__ literal instead of deriving it from pyproject
	python scripts/check_version_literals.py

.PHONY: distribution-url-check
distribution-url-check: ## Fail if the public repo URL is hardcoded in src or drifts from the workbay_protocol.brand SSOT
	python scripts/check_distribution_urls.py

.PHONY: distribution-prose-check
distribution-prose-check: ## Fail if a consumer install doc reintroduces retired PyPI launch grammar (git-only project)
	python scripts/check_distribution_prose.py

.PHONY: distribution-tag-check
distribution-tag-check: ## Fail if consumer install docs pin different monorepo tags (stale-tag divergence)
	python scripts/check_distribution_tag.py

.PHONY: check-release-version-drift
check-release-version-drift: ## Fail if a publishable package's shipped payload changed since its version was set (no bump). Runs inside `make preflight`.
	python scripts/check_release_version_drift.py

.PHONY: check-release-tag-provenance
# PROVENANCE_OFFLINE is a TRUTH knob, not a presence knob. Make's $(if) tests
# for a NON-EMPTY STRING, so a bare $(if $(PROVENANCE_OFFLINE),...) reads
# PROVENANCE_OFFLINE=0 and PROVENANCE_OFFLINE=no as "offline" — an operator
# writing =0 to force the strict ONLINE form would silently get the degraded
# one. Filter against an explicit truthy set instead: anything outside it
# (0, no, empty, a typo) takes the STRICTER online form, so a misread knob
# fails closed. (canon RES-04)
check-release-tag-provenance: ## Verify the newest release tag is annotated, reachable on the dev origin, and maps to the published distro SHA (RELEASE_TAG=<tag> to pin; PROVENANCE_OFFLINE=1|true|yes skips the distro fetch)
	python scripts/check_release_tag_provenance.py $(RELEASE_TAG) $(if $(filter 1 true yes,$(PROVENANCE_OFFLINE)),--offline,)

.PHONY: sync-overlay-canon check-overlay-drift
sync-overlay-canon: ## Derive tracked root docs/workbay twins from payload canon (DRY_RUN=1 reports only)
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "sync-overlay-canon"
	@$(SYSTEM_PYTHON) scripts/sync_overlay_canon.py $(if $(filter 1 true yes,$(DRY_RUN)),--dry-run,)

check-overlay-drift: ## Fail when root docs/workbay/{contracts,rules,templates} drift from payload canon (git ls-files enumerated; read-only)
	@# Same interpreter convention as every other gate here: a reaped/absent
	@# .venv must read as GATE_INTERPRETER_VANISHED (exit 78), not as a bare
	@# `python` silently resolving to some other stack. The script itself is
	@# stdlib-only, so it needs no PYTHONPATH.
	@scripts/assert_gate_interpreter.sh "$(SYSTEM_PYTHON)" "check-overlay-drift"
	@$(SYSTEM_PYTHON) scripts/check_overlay_drift.py

.PHONY: tech-debt-index check-tech-debt-index
tech-debt-index: ## Regenerate the corresponding implementation note from tech-debt entries
	$(JUDGE_PYTHON) scripts/render_tech_debt_index.py

check-tech-debt-index: ## Fail (exit 1) when the corresponding implementation note drifts from tech-debt entries
	$(JUDGE_PYTHON) scripts/render_tech_debt_index.py --check

.PHONY: check-remote
check-remote: ## Run gate suites on the remote offload host: [TARGETS="check-system test-handoff"] (default host = runbook gate user; override via WORKBAY_REMOTE_GATE_HOST or .workbay/remote-gate.env)
	@bash scripts/remote_gate.sh run $(TARGETS)

# Reports the gate's verdict to GitHub instead of just to this terminal:
# one commit status per target, so the gate host stands in for the
# `test.yml` Actions run. Default TARGETS is the CI-parity set inside the
# script — pass TARGETS= to gate a subset.
.PHONY: ci-local
ci-local: ## Single-driver CI: every test.yml gate sequentially in one job/process (CI_LOCAL_SUITES="brand format" selects a subset; CI_LOCAL_KEEP_GOING=1 runs all)
	@PYTHON="$(WORKSPACE_PYTHON)" bash scripts/ci_local.sh

.PHONY: land
land: ## Canon landing gate for main: remote VM gate (make ci-report, publishes remote-gate statuses), then push (LAND_LOCAL=1 for local ci-local instead; LAND_TARGETS=check-system for a subset; hosted CI is dispatch-only)
	@bash scripts/land_main.sh --push

.PHONY: ci-report
ci-report: ## Run the remote gate and publish one GitHub commit status per target: [TARGETS="check-system"] [CI_REPORT_FLAGS=--dry-run]
	@bash scripts/ci_report.sh $(CI_REPORT_FLAGS) $(TARGETS)

.PHONY: offload-flock
offload-flock: ## Dispatch a grok-remote lane flock from a manifest: MANIFEST=<lanes.tsv> OUT_DIR=<dir> (TSV cols: lane_id kind brief_path branch [schema_path]; kind=review|edit). Passes --schema always (kind defaults materialised into OUT_DIR; optional 5th col overrides), --out for edit lanes only, --result-out always, and reads exit 4 per lane kind.
	@bash scripts/offload_flock.sh --manifest $(MANIFEST) --out-dir $(OUT_DIR)

.PHONY: handoff-write
handoff-write: ## Envelope-safe handoff CLI write: ARGS="review-runs --operation record ...". Prints the full envelope unfiltered and exits nonzero on ok:false (the raw CLI exits 0). NOTE: ARGS is word-split, so any argument containing spaces (most --description values) must go through scripts/handoff_write.sh directly.
	@bash scripts/handoff_write.sh $(ARGS)

# Rollback arm: scripts/restore_lane_status_snapshot.py
.PHONY: lane-reap
lane-reap: ## Dry-run conclusive-dead lane reaper (repo-wide). Pass REAP_ARGS="--apply [--reclaim-worktrees] [--task-ref X]" to apply; --apply / --reclaim-worktrees only via REAP_ARGS.
	.venv/bin/mcp-workbay-orchestrator --workspace-root . lane-reap $(REAP_ARGS)

.PHONY: lane-retire-sweep
lane-retire-sweep: ## Dry-run bounded sweep of clean, idle terminal lane worktrees; pass SWEEP_ARGS="--apply [--max N] [--budget-s S] [--task-ref X]" to apply.
	.venv/bin/python -m workbay_orchestrator_mcp.orchestration.lane_retire_sweep $(SWEEP_ARGS)

.PHONY: statechart-render
statechart-render: ## Regenerate the lifecycle statechart Markdown + Mermaid docs from lifecycle_statechart.json
	.venv/bin/python -m workbay_orchestrator_mcp.orchestration.statechart_render --write

.PHONY: statechart-check
statechart-check: ## Fail (exit 1) when the generated statechart docs drift from the chart
	.venv/bin/python -m workbay_orchestrator_mcp.orchestration.statechart_render --check

TLA_PIN ?= config/tla/tla2tools.pin.json
TLA_JAVA ?= java
TLA_DIR := docs/specs/tla
# cfgs checked concurrently ('auto' = cpu count, max 8) and TLC -workers per cfg ('auto' or N).
TLA_JOBS ?= auto
TLA_WORKERS ?= 1
TLA_CHANGED_BASE ?= origin/main
TLA_CHECK_ARGS = --pin $(TLA_PIN) --specs $(TLA_DIR) --expected $(TLA_DIR)/expected_verdicts.json --scratch .task-state/tla/scratch --java $(TLA_JAVA) --jobs $(TLA_JOBS) --tlc-workers $(TLA_WORKERS)

.PHONY: tla-generate
tla-generate: ## Regenerate the chart TLA+ modules and cfgs in docs/specs/tla from lifecycle_statechart.json
	.venv/bin/python -m workbay_orchestrator_mcp.orchestration.statechart_tla --out $(TLA_DIR)

.PHONY: tla-drift-check
tla-drift-check: ## Fail (exit 1) when generated TLA+ modules drift from the chart (python only, no java)
	.venv/bin/python -m workbay_orchestrator_mcp.orchestration.statechart_tla --out $(TLA_DIR) --check

.PHONY: tla-check
tla-check: tla-drift-check ## TLC on every cfg vs expected_verdicts.json with the pinned jar (exit 2 = tlc_unavailable, 3 = refused; never PASS without TLC)
	.venv/bin/python scripts/check_tla.py $(TLA_CHECK_ARGS) --report .task-state/tla/tla-check.json

.PHONY: tla-check-changed
tla-check-changed: tla-drift-check ## TLC only on specs affected since TLA_CHANGED_BASE (subset_pass / subset_no_affected_specs, never PASS)
	.venv/bin/python scripts/check_tla.py $(TLA_CHECK_ARGS) --changed-from $(TLA_CHANGED_BASE) --report .task-state/tla/tla-check-changed.json

# Remote parallelism comes from concurrent JVMs (TLA_JOBS); TLC -workers stays 1 so violation
# traces and distinct-state counts match the 1-worker calibration in expected_verdicts.json.
# Each JVM takes the pin's java_opts heap: size TLA_REMOTE_JOBS to the VM's memory headroom.
TLA_REMOTE_JOBS ?= auto
TLA_REMOTE_WORKERS ?= 1

.PHONY: tla-check-remote
tla-check-remote: ## Full tla-check on the OCI remote gate (TLA_JOBS=$(TLA_REMOTE_JOBS), TLA_WORKERS=$(TLA_REMOTE_WORKERS))
	WORKBAY_REMOTE_GATE_ENV="TLA_JOBS=$(TLA_REMOTE_JOBS) TLA_WORKERS=$(TLA_REMOTE_WORKERS)" scripts/remote_gate.sh run tla-check

.PHONY: audit-state-machines
audit-state-machines: ## Audit changed files for undeclared state machines against state_machine_registry.yaml
	.venv/bin/workbay audit-state-machines --changed $(AUDIT_SM_ARGS)

.PHONY: audit-threat-models
audit-threat-models: ## Audit changed files for threat-model weakening or governance TCB edits against threat_model_registry.yaml
	.venv/bin/workbay audit-threat-models scan --changed $(AUDIT_TM_ARGS)

.PHONY: check-boundary-runtime-pin
check-boundary-runtime-pin: ## Verify the shipped boundary runtime pins match the orchestrator version
	"$(JUDGE_PYTHON)" scripts/check_boundary_runtime_pin.py

.PHONY: lane-supersede
lane-supersede: ## Preview a supersede tombstone; pass SUPERSEDE_ARGS="--apply --plan-digest <hex> --branch X --superseded-by SHA --integration-ref REF [--allow-main]" to apply a reviewed plan.
	.venv/bin/python -m workbay_orchestrator_mcp.orchestration.lane_tombstone $(SUPERSEDE_ARGS)

.PHONY: lane-dispose
lane-dispose: ## Dry-run terminal-lane disposition scan/backfill/abandon. Pass DISPOSE_ARGS="scan|backfill|abandon ..."; apply flags only through DISPOSE_ARGS.
	.venv/bin/mcp-workbay-orchestrator --workspace-root . lane-dispose $(DISPOSE_ARGS)

.PHONY: lane-census
lane-census: ## Dry-run stale remote-lane census. Pass CENSUS_ARGS="--task-ref X [--apply] [--max-batch N] [--json]" to scope/apply.
	.venv/bin/mcp-workbay-orchestrator --workspace-root . lane-census $(CENSUS_ARGS)

.PHONY: lane-land
lane-land: ## Land one lane with a receipt from its canonical workspace root: LAND_ARGS="--task <ref> --lane <id> --expected-tip <40hex> --integration-ref <feature-ref> [--run-id <32hex>]" (integration-ref defaults to main)
	.venv/bin/python -m workbay_orchestrator_mcp.orchestration.lane_land --workspace-root . $(LAND_ARGS)

.PHONY: wave-launch wave-status wave-collect wave-land
wave-launch: ## Publish a VM wave. Pass WAVE_ARGS="--manifest PATH --remote URL".
wave-status: ## Read a collected wave. Pass WAVE_ARGS="--wave ID --store-path PATH".
wave-collect: ## Collect a VM wave. Pass WAVE_ARGS="--wave ID --remote URL --store-path PATH [--task-ref REF]".
wave-land: ## Preview local wave landing. Include --apply in WAVE_ARGS to land.
wave-launch wave-status wave-collect wave-land:
	@$(JUDGE_PYTHON) -m workbay_orchestrator_mcp.orchestration.wave_cli $(@:wave-%=%) $(WAVE_ARGS)

.PHONY: lane-drain
lane-drain: ## Preview eligible lanes (dry run unless --apply is passed); main needs --allow-mainline and --lane. Pass flags in DRAIN_ARGS.
	.venv/bin/python -m workbay_orchestrator_mcp.orchestration.lane_landing_drain --workspace-root . $(DRAIN_ARGS)

.PHONY: test-handoff check-handoff
test-handoff: ## Run mcp-workbay-handoff pytest (PYTEST_TARGETS= overrides default tests/)
	$(MAKE) -C packages/mcp-workbay-handoff test-handoff

check-handoff: ## Lint + mypy + tests for mcp-workbay-handoff
	$(MAKE) -C packages/mcp-workbay-handoff check-handoff

# Root passthroughs for the two per-package pytest suites that only exist as
# sub-makes. `scripts/remote_gate.sh` validates each TARGET against
# [A-Za-z0-9_.-], so `-C packages/...` cannot be a gate target; without these
# the remote gate cannot reach the mcp-workbay-orchestrator and
# workbay-codex-bridge CI jobs. Pytest-only on purpose: these mirror the
# `test.yml` jobs of the same name, whose lint/mypy half is already covered by
# `format-check` and `check-all`'s check-orchestrator / check-bridge.
.PHONY: test-orchestrator test-bridge test-tier-fast test-tier-e2e
test-orchestrator: ## Run the mcp-workbay-orchestrator pytest suite (CI job parity; no lint/mypy)
	$(MAKE) -C packages/mcp-workbay-orchestrator test-orchestrator

# WORKBAY_TEST_TIER entry points for scripts/remote_gate.sh (space-free env
# tokens only). Do not change what the four sub-targets do on their own.
# SUBJECTS ?= lets REMOTE_GATE_ENV="WORKBAY_TEST_TIER_SUBJECTS=a,b" feed the
# e2e subject filter; comma-separated, no spaces.
SUBJECTS ?= $(WORKBAY_TEST_TIER_SUBJECTS)

test-tier-fast: ## Run orchestrator/handoff/bootstrap/system suites with WORKBAY_TEST_TIER=fast (deselects e2e + timing)
	WORKBAY_TEST_TIER=fast $(MAKE) test-orchestrator test-handoff check-bootstrap check-system

test-tier-e2e: ## Run orchestrator/handoff/bootstrap/system suites with WORKBAY_TEST_TIER=e2e [SUBJECTS=a,b]
	WORKBAY_TEST_TIER=e2e WORKBAY_TEST_TIER_SUBJECTS=$(SUBJECTS) $(MAKE) test-orchestrator test-handoff check-bootstrap check-system

test-bridge: ## Run the workbay-codex-bridge pytest suite (CI job parity; no lint/mypy)
	$(MAKE) -C packages/workbay-codex-bridge test-bridge

.PHONY: format-py
format-py: ## Auto-format the Python packages (ruff fix-lint + format); single source for format-all + format-check
	$(MAKE) -C packages/mcp-workbay-handoff format-handoff
	$(MAKE) -C packages/mcp-workbay-orchestrator format-orchestrator
	$(MAKE) -C packages/workbay-codex-bridge format-bridge

.PHONY: format-all
format-all: format-py ## Auto-format the WorkBay Python packages via ruff

.PHONY: lint-all
lint-all: format-check ## Check lint and formatting for the WorkBay Python packages

.PHONY: canvas-check
canvas-check: ## Opt-in canvas gate using its own package environment

.PHONY: format-check
format-check: ## CI gate: fail if Python lint/format would change any file (read-only ruff check + format --check; does not write)
	$(MAKE) -C packages/mcp-workbay-handoff lint-handoff
	$(MAKE) -C packages/mcp-workbay-orchestrator lint-orchestrator
	$(MAKE) -C packages/workbay-codex-bridge lint-bridge
	@echo "format-check: OK — Python lint/format check is clean; no format drift."

# `check-all` is the local pre-push gate. It runs the lint+mypy+test suites that
# resolve cleanly from the worktree's own src/ (PYTHONPATH gates — no editable
# install, so they survive worktree teardown). Two coverage classes are gated in
# CI `test.yml` instead, NOT here: the `workbay-bootstrap` full suite
# (install/adopt/e2e — needs real editable installs) and the `*_sdist_privacy`
# packaging tests for stack/protocol that resolve published deps. `stack-pins-check`
# below covers workbay's pin consistency; protocol's non-packaging suite runs
# via `check-protocol`. Keep this list and the CI job matrix in sync when adding a
# publishable package so neither gate silently drops it.
.PHONY: check-all
.PHONY: brand-check
brand-check: ## Fail on forbidden prior-brand tokens in tracked source (implementation note D1)
	@python scripts/check_brand.py

# Monorepo override: the shipped macro (payload/Makefile.d/check.mk) defaults
# WORKBAY_CHECKALL_ENGINE to the consumer path; point it at the payload engine
# for this repo's own check-all. Plain := so it wins regardless of include order.
WORKBAY_CHECKALL_ENGINE := packages/workbay-system/workbay_system/payload/scripts/workbay/check_all_cache.py

# Verify the active release before consulting any cached canon receipt.
define WORKBAY_CANON_GATE
import os
from pathlib import Path
import subprocess
import sys
import tomllib
from datetime import UTC, datetime

from workbay_canon_lint.canon_loader import CanonLoadError, load_pinned_canon
from workbay_protocol.canon_pin import CanonPinError, resolve_canon_pin

workbay, verb, *cache = sys.argv[1:]
try:
    pin = resolve_canon_pin()
    if not os.access(workbay, os.X_OK):
        raise CanonPinError("canon_gate_cli_unavailable", f"{workbay} is unavailable")
    command = [workbay, "canon", verb, "--json", "--require-manifest-sha256", pin.manifest_sha256]
    if cache:
        # The manifest commits to each file digest. Check those bytes before
        # a cache hit can skip the linter, even for a mutable explicit override.
        load_pinned_canon(pin)
        fingerprint = pin.manifest_sha256
        config_path = Path(".workbay/canon-lint.toml")
        paths = [
            str(config_path), "packages/workbay-canon-lint", "Makefile",
            "packages/workbay-protocol/src/workbay_protocol/canon_lint.py",
            "packages/workbay-protocol/src/workbay_protocol/canon_pin.py",
            "packages/workbay", "pyproject.toml", "uv.lock",
        ]
        if verb == "lint":
            config = tomllib.loads(config_path.read_text(encoding="utf-8"))
            for route in config.get("routes", ()):
                paths.extend(f":(top,glob){pattern}" for pattern in route["paths"])
            # A dated exemption can expire with no changes in Git.
            if config.get("exemptions"):
                fingerprint += ":" + datetime.now(UTC).date().isoformat()
        command = [*cache, "--fingerprint", fingerprint, "--paths", *paths, "--", *command]
except (CanonPinError, CanonLoadError) as exc:
    print(f"check-canon {verb}: {exc.code}: {exc}", file=sys.stderr)
    sys.exit(3)
except (OSError, ValueError, RuntimeError, TypeError, KeyError) as exc:
    print(f"check-canon {verb}: canon_gate_fingerprint_failed: {exc}", file=sys.stderr)
    sys.exit(3)
sys.exit(subprocess.call(command))
endef

.PHONY: check-canon-drift check-canon-lint
check-canon-drift check-canon-lint check-all: export WORKBAY_CANON_GATE_SCRIPT := $(value WORKBAY_CANON_GATE)

check-canon-drift: ## Verify the published canon against the registered rule pins
	@"$(JUDGE_PYTHON)" -c "$$WORKBAY_CANON_GATE_SCRIPT" .venv/bin/workbay check-drift

check-canon-lint: ## Lint tracked sources against the configured canon rules
	@"$(JUDGE_PYTHON)" -c "$$WORKBAY_CANON_GATE_SCRIPT" .venv/bin/workbay lint

.PHONY: check-agent-prose
check-agent-prose: ## Check agent instructions, retired references, and tracked skill directories
	@"$(JUDGE_PYTHON)" scripts/check_agent_prose_contracts.py
	@"$(JUDGE_PYTHON)" -m pytest -q tests/test_check_agent_prose_contracts.py

# RLSE-05 guard: `check-protocol` (below) routes through the
# $(call workbay_checkall_cache,...) macro from payload/Makefile.d/check.mk,
# auto-loaded via the `-include ...Makefile.d/*.mk` near the top. GNU make
# expands an UNDEFINED $(call) to empty, which would silently drop check-protocol
# from check-all. Fail LOUDLY at parse time if that fragment did not load.
ifndef WORKBAY_CHECK_MK_LOADED
$(error payload/Makefile.d/check.mk did not load: $$(call workbay_checkall_cache,...) would expand empty and silently drop check-protocol from check-all)
endif

# Same class as the check.mk guard: `-include …/Makefile.d/*.mk` is silent
# when lane-gate.mk is absent, so lane-check disappears and a failing lane
# is handed off as skipped / merge_ready. Fail at parse time instead.
ifndef WORKBAY_LANE_GATE_MK_LOADED
$(error payload/Makefile.d/lane-gate.mk did not load: a silent -include would drop lane-check and hand failing lanes off as skipped/merge_ready)
endif

check-all: check-agent-prose check-disk-space check-review-pipeline ## Format+lint+mypy+tests for every package; expensive suites stamp-skip when unchanged (CHECK_ALL_FRESH=1 forces full run)
	@# check-system also runs this gate, but the direct prerequisite survives a fresh cache stamp.
	$(MAKE) check-runtime-state
	$(MAKE) check-dev-editables
	$(MAKE) format-all
	$(MAKE) brand-check
	@# Always prove parity, including cache hits; the later hook sub-make marks it already done.
	$(MAKE) check-hook-twin-parity
	$(MAKE) statechart-check
	@"$(JUDGE_PYTHON)" -c "$$WORKBAY_CANON_GATE_SCRIPT" .venv/bin/workbay check-drift \
		"$(JUDGE_PYTHON)" $(WORKBAY_CHECKALL_ENGINE) run --key check-canon-drift
	@"$(JUDGE_PYTHON)" -c "$$WORKBAY_CANON_GATE_SCRIPT" .venv/bin/workbay lint \
		"$(JUDGE_PYTHON)" $(WORKBAY_CHECKALL_ENGINE) run --key check-canon-lint
	"$(JUDGE_PYTHON)" $(WORKBAY_CHECKALL_ENGINE) run --key tla-drift-check --paths \
		docs/specs/tla \
		packages/mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/lifecycle_statechart.json \
		packages/mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/orchestration/statechart_tla.py \
		Makefile -- $(MAKE) tla-drift-check
	"$(JUDGE_PYTHON)" $(WORKBAY_CHECKALL_ENGINE) run --key check-boundary-runtime-pin --paths \
		scripts/check_boundary_runtime_pin.py scripts/remote_agent.sh \
		packages/workbay-system/workbay_system/payload/scripts/remote_agent.sh \
		packages/mcp-workbay-orchestrator/pyproject.toml -- $(MAKE) check-boundary-runtime-pin
	"$(JUDGE_PYTHON)" $(WORKBAY_CHECKALL_ENGINE) run --key evals-fast --paths \
		packages/workbay-system/config/evals packages/workbay-system/scripts/workbay_evals \
		packages/workbay-system/Makefile.d/evals.mk \
		packages/mcp-workbay-handoff/src packages/workbay-protocol/src \
		packages/workbay-system/workbay_system/payload/scripts/workbay_lifecycle \
		-- $(MAKE) evals-fast
	$(JUDGE_PYTHON) packages/workbay-system/workbay_system/payload/scripts/workbay/check_all_cache.py run --key check-handoff --paths packages/mcp-workbay-handoff packages/workbay-protocol/src packages/workbay-protocol/pyproject.toml packages/mcp-workbay-orchestrator/src packages/mcp-workbay-orchestrator/pyproject.toml packages/workbay-codex-bridge/src packages/workbay-codex-bridge/pyproject.toml packages/workbay-system/workbay_system/payload Makefile pyproject.toml uv.lock -- $(MAKE) -C packages/mcp-workbay-handoff check-handoff
	$(JUDGE_PYTHON) packages/workbay-system/workbay_system/payload/scripts/workbay/check_all_cache.py run --key check-orchestrator --fingerprint "pytest-workers=$(PYTEST_WORKERS)" --paths packages/mcp-workbay-orchestrator packages/workbay-protocol/src packages/workbay-protocol/pyproject.toml packages/mcp-workbay-handoff/src packages/mcp-workbay-handoff/pyproject.toml packages/workbay-codex-bridge/src packages/workbay-codex-bridge/pyproject.toml packages/workbay-system/workbay_system/payload Makefile pyproject.toml uv.lock -- $(MAKE) -C packages/mcp-workbay-orchestrator check-orchestrator
	$(JUDGE_PYTHON) packages/workbay-system/workbay_system/payload/scripts/workbay/check_all_cache.py run --key check-bridge --paths packages/workbay-codex-bridge packages/workbay-protocol/src packages/workbay-protocol/pyproject.toml Makefile pyproject.toml uv.lock -- $(MAKE) -C packages/workbay-codex-bridge check-bridge
	$(call workbay_checkall_cache,check-protocol,packages/workbay-protocol packages/workbay-system/workbay_system/payload Makefile pyproject.toml uv.lock,$(MAKE) check-protocol)
	@# The scan reads the whole checkout, so its stamp keys on every tracked and untracked path.
	$(call workbay_checkall_cache,check-dead-code,.,$(MAKE) check-dead-code)
	@# The SSOT contracts read copies across the checkout (and rerun the scan), so key on every path too.
	$(call workbay_checkall_cache,check-ssot-contracts,.,$(MAKE) check-ssot-contracts)
	$(JUDGE_PYTHON) packages/workbay-system/workbay_system/payload/scripts/workbay/check_all_cache.py run --key check-system --fingerprint "pytest-workers=$(PYTEST_WORKERS)" --paths packages/workbay-system scripts config .claude docs/workbay docs/tech-debt Makefile pyproject.toml uv.lock packages/mcp-workbay-handoff/src/workbay_handoff_mcp/api.py packages/mcp-workbay-orchestrator/src/workbay_orchestrator_mcp/api.py packages/workbay-protocol/src/workbay_protocol/tool_serving_index.py -- $(MAKE) check-system
	$(JUDGE_PYTHON) packages/workbay-system/workbay_system/payload/scripts/workbay/check_all_cache.py run --key check-hooks --paths scripts/hooks packages/workbay-system/workbay_system/payload/scripts/hooks Makefile -- $(MAKE) -o check-hook-twin-parity check-hooks
	$(JUDGE_PYTHON) packages/workbay-system/workbay_system/payload/scripts/workbay/check_all_cache.py run --key check-system-integration --paths packages/workbay-system scripts config .claude docs/workbay Makefile pyproject.toml uv.lock -- $(MAKE) check-system-integration
	$(JUDGE_PYTHON) packages/workbay-system/workbay_system/payload/scripts/workbay/check_all_cache.py run --key check-workbay --paths packages/workbay Makefile pyproject.toml uv.lock -- $(MAKE) check-workbay
	$(MAKE) check-overlay-gates
	$(MAKE) check-overlay-drift
	$(MAKE) check-tech-debt-index
	$(MAKE) check-mcp-pins
	$(MAKE) mcp-pins-check
	$(MAKE) stack-pins-check
	$(MAKE) export-public-check
	$(MAKE) check-uvlock-current
	$(MAKE) check-make-version
	$(MAKE) version-literal-check
	$(MAKE) distribution-url-check
	$(MAKE) distribution-prose-check
	$(MAKE) distribution-tag-check
	$(MAKE) check-harness-coherence
	$(MAKE) check-telemetry-fresh
	$(MAKE) check-harness-sync
	$(MAKE) test-contract

# internal: installed hook-surface coherence gate. Fails on any
# error-severity finding (config naming an unresolvable script; mixed-snapshot
# hook mounts); warnings (stale clone, hybrid receipt) stay green.

.PHONY: check-telemetry-fresh
check-telemetry-fresh: ## Fail when agent-errors spool is stale or harvest lags (implementation note / OBS-08)
	PYTHONPATH=packages/workbay-bootstrap/src:packages/mcp-workbay-handoff/src .venv/bin/python -m workbay_bootstrap doctor --target . --only-telemetry


.PHONY: landing-census
# scripts/landing_census.py answers the two questions the landing order is
# derived from -- what is still unmerged, and (with AGAINST) what each branch
# would still add on top of a candidate. It had no make entry point, so every
# run was an agent hand-assembling an invocation: the ad-hoc measurement this
# work exists to replace.
landing-census: ## Census unmerged branches, read-only. [REPO=.] [INTEGRATION=main] [AGAINST=<rev> residual mode] [MAX_BRANCHES=500] [JSON=1]
	@test -x "$(or $(LANDING_GATE_PYTHON),$(WORKSPACE_PYTHON))" || { \
		echo "landing-census: interpreter not found: $(or $(LANDING_GATE_PYTHON),$(WORKSPACE_PYTHON)) — pass LANDING_GATE_PYTHON=<path>" >&2; \
		exit 2; \
	}
	@"$(or $(LANDING_GATE_PYTHON),$(WORKSPACE_PYTHON))" $(CURDIR)/scripts/landing_census.py \
		--repo "$(or $(REPO),$(CURDIR))" \
		--integration-ref "$(or $(INTEGRATION),main)" \
		$(if $(AGAINST),--against "$(AGAINST)",) \
		$(if $(MAX_BRANCHES),--max-branches $(MAX_BRANCHES),) \
		$(if $(JSON),--json,)

.PHONY: landing-gate
# The three defects that made past landing measurements lie -- a subject
# measured behind the integration ref, a gate run whose imports resolved to a
# different checkout, and a failure-id diff read as "green" when nothing was
# measured -- are encoded as typed outcomes in scripts/landing_gate.py. This
# target is the deterministic entry point; running the gate by hand is how the
# defects went unnoticed in the first place.
#
# Exit codes are distinct on purpose: 0 mergeable, 1 refused with a named
# outcome, 2 the gate could not establish a fact.
landing-gate: ## Refuse a merge whose landing measurement is stale, cross-checkout, truncated, unmeasured, or incomparable. SUBJECT=<branch> [WORKTREE=.] [INTEGRATION=main] [BASELINE_IDS=<file>] [SUBJECT_IDS=<file>] [BASELINE_RAW=<file>] [SUBJECT_RAW=<file>] [BASELINE_SCOPE=<file>] [SUBJECT_SCOPE=<file>] [JSON=1]
	@test -n "$(SUBJECT)" || { echo "landing-gate: SUBJECT=<branch> is required" >&2; exit 2; }
	@test -x "$(or $(LANDING_GATE_PYTHON),$(WORKSPACE_PYTHON))" || { \
		echo "landing-gate: interpreter not found: $(or $(LANDING_GATE_PYTHON),$(WORKSPACE_PYTHON)) — lane worktrees often have no .venv; pass LANDING_GATE_PYTHON=<path>" >&2; \
		exit 2; \
	}
	@"$(or $(LANDING_GATE_PYTHON),$(WORKSPACE_PYTHON))" $(CURDIR)/scripts/landing_gate.py \
		--worktree "$(or $(WORKTREE),$(CURDIR))" \
		--subject-ref "$(SUBJECT)" \
		--integration-ref "$(or $(INTEGRATION),main)" \
		$(if $(BASELINE_IDS),--baseline-ids "$(BASELINE_IDS)",) \
		$(if $(SUBJECT_IDS),--subject-ids "$(SUBJECT_IDS)",) \
		$(if $(BASELINE_RAW),--baseline-raw "$(BASELINE_RAW)",) \
		$(if $(SUBJECT_RAW),--subject-raw "$(SUBJECT_RAW)",) \
		$(if $(BASELINE_SCOPE),--baseline-scope "$(BASELINE_SCOPE)",) \
		$(if $(SUBJECT_SCOPE),--subject-scope "$(SUBJECT_SCOPE)",) \
		$(if $(JSON),--json,)

.PHONY: crap-report
# PATHS is whitespace-separated; paths containing spaces are not supported via PATHS.
# Use ONE_PATH for a single path that may contain spaces (passed through as one --path).
crap-report: ## Rank methods by CRAP (advisory). COVERAGE=path [PATHS=whitespace-separated; paths with spaces unsupported] [ONE_PATH=single path, may contain spaces] [THRESHOLD=30] [TOP=50] [JSON_OUT=] [MD_OUT=] [INCLUDE_UNMEASURED=1]
	@test -n "$(COVERAGE)" || { echo "crap-report: COVERAGE=<coverage.json> is required" >&2; exit 2; }
	@test -x "$(WORKSPACE_PYTHON)" || { \
		echo "crap-report: missing $(WORKSPACE_PYTHON) — run from a task worktree after task-start, or set WORKSPACE_PYTHON=" >&2; \
		exit 2; \
	}
	@"$(WORKSPACE_PYTHON)" -c "import radon" 2>/dev/null || { \
		echo "crap-report: install radon into .venv: uv sync  (or: uv pip install 'radon>=6.0.0')" >&2; \
		exit 2; \
	}
	@"$(WORKSPACE_PYTHON)" packages/workbay-system/scripts/crap_report/cli.py \
		--coverage "$(COVERAGE)" \
		--repo-root "$(CURDIR)" \
		$(if $(PATHS),$(foreach p,$(PATHS),--path "$(p)"),) \
		$(if $(ONE_PATH),--path "$(ONE_PATH)",) \
		--threshold $(or $(THRESHOLD),30) \
		--top $(or $(TOP),50) \
		$(if $(JSON_OUT),--json-out "$(JSON_OUT)",) \
		$(if $(MD_OUT),--md-out "$(MD_OUT)",) \
		$(if $(ALLOW_EMPTY),--allow-empty,) \
		$(if $(INCLUDE_TESTS),--include-tests,) \
		$(if $(INCLUDE_UNMEASURED),--include-unmeasured,) \
		$(if $(SCAN_ALL_PATHS),--scan-all-paths,)

.PHONY: crap-coverage
crap-coverage: ## Produce coverage.json for CRAP dogfood. [PYTEST_ARGS=packages/workbay-system/tests -q] [COV_SOURCE=packages/workbay-system]
	@test -x "$(WORKSPACE_PYTHON)" || { \
		echo "crap-coverage: missing $(WORKSPACE_PYTHON) — activate .venv / task-start first" >&2; \
		exit 2; \
	}
	@"$(WORKSPACE_PYTHON)" -c "import coverage" 2>/dev/null || { \
		echo "crap-coverage: install coverage into .venv: uv pip install coverage" >&2; \
		exit 2; \
	}
	@rm -f .coverage coverage.json
	@"$(WORKSPACE_PYTHON)" -m coverage run --branch \
		--source=$(or $(COV_SOURCE),packages/workbay-system) \
		-m pytest $(or $(PYTEST_ARGS),packages/workbay-system/tests -q)
	@"$(WORKSPACE_PYTHON)" -m coverage json -o coverage.json
	@echo "crap-coverage: wrote coverage.json — next: make crap-report COVERAGE=coverage.json MD_OUT=.task-state/crap.md"


.PHONY: check-harness-coherence
check-harness-coherence: ## Assess installed hook-surface coherence at the repo root
	# internal: a check MUST be side-effect-free. The former
	# `ensure-hook-surfaces` prerequisite mutated the tree mid-check (dogfood-link
	# replaced the tracked scripts/hooks/ dir with a payload symlink, deleting ~94
	# tracked files and dirtying main). Coherence is an assessment; it passes
	# without the wiring. Wire surfaces explicitly via `make ensure-hook-surfaces`
	# / `make ensure-hooks-path` (repair path), never inside a check-* target.
	uv run --project packages/workbay-bootstrap python -m workbay_bootstrap.coherence $(CURDIR)

.PHONY: check-harness-sync
check-harness-sync: plugins-build ## Verify rendered harness content matches harness-protocol.yaml
	uv run --project packages/workbay-system workbay-overlay-tooling check-harness-sync

.PHONY: test-rehearsal check-git-overlay-install check-legacy-overlay-guard check-overlay-gates overlay-install-venv
test-rehearsal: ## Run the bootstrap install rehearsal test
	cd packages/workbay-bootstrap && python -m pytest tests/test_bootstrap_install_rehearsal.py -q

# implementation note D3/C: these two gates exercise the git_overlay clone->consumer
# install path that the worktree-source dogfood never hits. Unlike check-system /
# test-contract (PYTHONPATH against src/), they need a provisioned interpreter for
# bootstrap's transitive third-party deps, so they install into
# $(OVERLAY_EVAL_VENV) (.venv-overlay-eval) and must never touch the shared
# root .venv. The reinstall runs on EVERY invocation on purpose: hatchling
# editable installs are copies (no PEP 660), so skipping the reinstall would run
# the gate against a stale copy and mask source regressions. The recipe is shared
# (overlay-install-venv) so the install command is defined once.
# Each gate lists its test files in a variable and verifies every file exists
# before invoking pytest: pytest exits 0 when handed only missing paths
# ("no tests ran"), so a renamed/typo'd path would otherwise drop coverage while
# staying green.
GIT_OVERLAY_INSTALL_TESTS := \
	packages/workbay-bootstrap/tests/test_git_overlay_relative_target.py \
	packages/workbay-bootstrap/tests/test_git_overlay_markerless_claude.py \
	packages/workbay-bootstrap/tests/test_git_overlay_consumer_install.py \
	packages/workbay-bootstrap/tests/test_git_overlay_cache_macro.py
LEGACY_OVERLAY_GUARD_TESTS := \
	packages/workbay-bootstrap/tests/test_legacy_agentic_overlay_guard.py

# The overlay consumer-install eval installs bootstrap/system as COPIES (no
# PEP 660). Run it in a dedicated throwaway venv, NOT the shared root .venv:
# copying into .venv would revert the dev-install src redirects that back the
# live MCP server, so `make check-all` would end by regressing the very
# editables check-dev-editables verifies at its top (internal).
OVERLAY_EVAL_VENV := .venv-overlay-eval

overlay-install-venv:
	uv venv --clear $(OVERLAY_EVAL_VENV)  # fresh each run: a scratch-install eval must certify from a clean base
	# Pin transitive deps (e.g. pytest) to the workspace lock so the eval venv
	# does not float with the index. Constraints file is gitignored.
	# --no-emit-workspace: workspace members export as unnamed file:// entries,
	# which uv pip rejects as constraints; only third-party pins are wanted here.
	uv export --frozen --no-hashes --no-emit-workspace --output-file $(OVERLAY_EVAL_VENV)-constraints.txt
	uv pip install -q -c $(OVERLAY_EVAL_VENV)-constraints.txt -e 'packages/workbay-bootstrap[dev]' -e packages/workbay-system --python $(OVERLAY_EVAL_VENV)/bin/python

# Aggregate used by check-all: provision the throwaway overlay-eval venv once,
# then run both gate pytest sets. Standalone targets below keep their own
# overlay-install-venv dep for direct use.
check-overlay-gates: overlay-install-venv ## implementation note D3+C: both overlay eval gates (single venv provision)
	@for f in $(GIT_OVERLAY_INSTALL_TESTS); do \
		test -f "$$f" || { echo "check-git-overlay-install: missing test file $$f" >&2; exit 1; }; \
	done
	$(OVERLAY_EVAL_VENV)/bin/pytest $(GIT_OVERLAY_INSTALL_TESTS) -q
	@for f in $(LEGACY_OVERLAY_GUARD_TESTS); do \
		test -f "$$f" || { echo "check-legacy-overlay-guard: missing test file $$f" >&2; exit 1; }; \
	done
	$(OVERLAY_EVAL_VENV)/bin/pytest $(LEGACY_OVERLAY_GUARD_TESTS) -q

check-git-overlay-install: overlay-install-venv ## implementation note D3: git_overlay consumer scratch-install eval gate
	@for f in $(GIT_OVERLAY_INSTALL_TESTS); do \
		test -f "$$f" || { echo "check-git-overlay-install: missing test file $$f" >&2; exit 1; }; \
	done
	$(OVERLAY_EVAL_VENV)/bin/pytest $(GIT_OVERLAY_INSTALL_TESTS) -q

check-legacy-overlay-guard: overlay-install-venv ## implementation note C: legacy agentic-system overlay install refusal gate
	@for f in $(LEGACY_OVERLAY_GUARD_TESTS); do \
		test -f "$$f" || { echo "check-legacy-overlay-guard: missing test file $$f" >&2; exit 1; }; \
	done
	$(OVERLAY_EVAL_VENV)/bin/pytest $(LEGACY_OVERLAY_GUARD_TESTS) -q

# implementation note S3: the git-hooks surface is the one repo-root path git forces
# (core.hooksPath cannot live inside packages/). Wire scripts/hooks as a tracked
# in-tree symlink into the co-located payload so a fresh clone self-wires with no
# bootstrap, then rewire core.hooksPath. Both steps are idempotent.
.PHONY: ensure-hooks-path
ensure-hooks-path: ensure-hook-surfaces ## Wire scripts/hooks + .github/hooks -> payload + rewire core.hooksPath
	@desired=scripts/hooks/git; \
	    current=$$(git config --get core.hooksPath 2>/dev/null || true); \
	    if [ "$$current" != "$$desired" ]; then \
	        git config core.hooksPath "$$desired"; \
	        echo "==> core.hooksPath: '$$current' -> '$$desired'"; \
	    fi

.PHONY: dogfood-link
dogfood-link: ## (Re)create the tracked repo-root git-hooks symlink into the payload
	@link=scripts/hooks; \
	    target=../packages/workbay-system/workbay_system/payload/scripts/hooks; \
	    if [ "$$(readlink "$$link" 2>/dev/null)" != "$$target" ]; then \
	        rm -rf "$$link"; \
	        ln -s "$$target" "$$link"; \
	        echo "==> linked $$link -> $$target"; \
	    fi

.PHONY: ensure-github-hooks-link
ensure-github-hooks-link: ## Symlink .github/hooks into the co-located payload (implementation note)
	@link=.github/hooks; \
	    target=../packages/workbay-system/workbay_system/payload/.github/hooks; \
	    if [ "$$(readlink "$$link" 2>/dev/null)" != "$$target" ]; then \
	        rm -rf "$$link"; \
	        mkdir -p .github; \
	        ln -s "$$target" "$$link"; \
	        echo "==> linked $$link -> $$target"; \
	    fi

.PHONY: ensure-hook-surfaces
ensure-hook-surfaces: dogfood-link ensure-github-hooks-link ## Wire scripts/hooks + .github/hooks to payload

# ----- release --------------------------------------------------------------

# Shared post-bump helper: rewrite of packages/*/pyproject.toml version pins
# leaves the tracked root uv.lock stale until this runs. Both release-prepare
# and release-bump-drifted call it so the make surface cannot finish a bump
# with a dirty lock. scripts/release_prepare.py also regenerates the lock on
# its write path (same --dry-run guard) so a direct python invocation cannot
# leave the lock stale. No-op when FLAGS contains --dry-run so previews do
# not mutate the tree.
#
# Error semantics must not rely on .SHELLFLAGS: Apple's GNU Make 3.81 ignores
# it silently, so chain with && (not bare `;`) and keep the dry-run match
# whitespace-normalized.
.PHONY: release-uv-lock
release-uv-lock: ## Regenerate root uv.lock after a version bump (no-op when FLAGS contains --dry-run)
	@FLAGS_NORM=$$(printf '%s' '$(FLAGS)' | tr -s '[:space:]' ' '); \
	case " $$FLAGS_NORM " in \
	  *" --dry-run "*) echo "release-uv-lock: skipped (FLAGS contains --dry-run)";; \
	  *) \
	    uv lock && \
	    echo "release-uv-lock: regenerated uv.lock — commit it with the version bump";; \
	esac

.PHONY: release-prepare
release-prepare: ## Prepare one package release: make release-prepare PKG=<name> BUMP=patch|minor|major|X.Y.Z
	@test -n "$(PKG)" || { echo "PKG is required (e.g. PKG=workbay-protocol)"; exit 2; }
	@test -n "$(BUMP)" || { echo "BUMP is required (e.g. BUMP=patch)"; exit 2; }
	python scripts/release_prepare.py $(PKG) $(BUMP) $(FLAGS)
	$(MAKE) release-uv-lock FLAGS="$(FLAGS)"

.PHONY: release-bump-drifted
release-bump-drifted: ## One-shot: bump every drifted git-mirror package (patch) in dependency order, cascade floors, re-sync the workbay anchor pins + bump it. FLAGS=--dry-run to preview.
	python scripts/release_bump_drifted.py $(FLAGS)
	$(MAKE) release-uv-lock FLAGS="$(FLAGS)"

.PHONY: release-status
release-status: ## Show package tag release state (git-only) and the suggested next monorepo tag
	$(RELEASE) status $(FLAGS)

.PHONY: release-plan
release-plan: ## Show the computed release plan; pass FLAGS=--json for machine-readable output
	$(RELEASE) plan $(TAG) $(FLAGS)

.PHONY: check-release-manifest
check-release-manifest: ## Validate config/release/packages.json package paths and metadata
	python $(MANIFEST_HELPER) validate


.PHONY: export-public-check
export-public-check: ## Fail if the public export would leak a forbidden token/path (runs the scrub gate in a throwaway tree; ~3s). Wired into check-all + preflight.
	python scripts/export_public.py --check

.PHONY: check-shipped-privacy
check-shipped-privacy: ## Scan built wheels and sdists for private content
	"$(JUDGE_PYTHON)" scripts/check_shipped_privacy.py

.PHONY: check-uvlock-current
check-uvlock-current: ## Fail if root uv.lock is stale relative to workspace pyprojects (uv lock --check; no write). Wired into check-all + preflight.
	uv lock --check

# Advisory only: GNU Make < 3.82 ignores .SHELLFLAGS with no warning (Apple
# ships 3.81). Never fails — a hard gate would break the maintainer host.
.PHONY: check-make-version
check-make-version: ## Advisory: warn when GNU Make is older than 3.82 (.SHELLFLAGS ignored); never fails
	@ver="$(MAKE_VERSION)"; \
	major=$${ver%%.*}; \
	rest=$${ver#*.}; \
	minor=$${rest%%.*}; \
	if [ "$$major" -lt 3 ] 2>/dev/null || { [ "$$major" -eq 3 ] && [ "$$minor" -lt 82 ]; }; then \
	  echo "check-make-version: WARNING: GNU Make $$ver is older than 3.82; .SHELLFLAGS is ignored (no -eu/pipefail). Recipes must not rely on .SHELLFLAGS for error semantics." >&2; \
	else \
	  echo "check-make-version: GNU Make $$ver supports .SHELLFLAGS (>= 3.82)"; \
	fi

.PHONY: changelog-ready-check
changelog-ready-check: ## Fail if a git-mirror package's current-version CHANGELOG entry is missing or a bare TODO stub. Release-time gate (runs inside preflight).
	python scripts/check_changelog_ready.py $(if $(PKG),--package $(PKG),)

.PHONY: check-consumer-install
check-consumer-install: ## Replay the documented consumer install against an export tree (implementation note S2); OUT=/path/to/export required
	@test -n "$(OUT)" || { echo "OUT is required (e.g. OUT=/tmp/workbay-public)"; exit 2; }
	python scripts/check_consumer_install.py "$(OUT)"

.PHONY: release-public
release-public: ## Orchestrate the public-release flow (dry-run by default); FLAGS=--execute to push/tag after confirmation, FLAGS=--json for machine-readable output
	python scripts/release_public.py $(FLAGS)

.PHONY: release-rehearsal
release-rehearsal: ## Rehearse full export + install-check + prepare against a local bare mirror (0 GitHub API calls)
	$(JUDGE_PYTHON) scripts/release_public.py --rehearsal-mirror $(FLAGS)

.PHONY: release-monorepo
# The provenance line below is the post-push CONFIRMATION step: origin presence
# and the distro-SHA match are the two facts that cannot exist until after
# `git push origin`, so they are verified here. The facts that CAN be checked
# before publication (annotated object, well-formed distro: line) are gated
# inside release.sh cmd_monorepo, between `git tag -a` and `git push origin` —
# a violation there aborts the cut instead of being reported once the tag is
# already on origin and installable. (canon RLSE-02, RLSE-11)
#
# PROVENANCE_OFFLINE= is a deliberate CLEARING override, not dead text. Make
# imports the environment as variables, so an exported PROVENANCE_OFFLINE from
# the operator's shell would otherwise reach this sub-make and expand
# `--offline`, skipping BOTH ls-remote checks — the entire point of the gate at
# release time. A command-line override outranks the environment, so this pins
# the fatal ONLINE form regardless of the caller's shell. (RLSE-02, RES-04)
#
# --dry-run rehearsals create NO tag (release.sh cmd_monorepo has an explicit
# DRY_RUN branch that tags nothing and returns 0), so running the check would
# report a violation describing a state the operator deliberately asked for.
# Echo a typed not-applicable line instead. (canon RLSE-05)
release-monorepo: ## Cut the consumer-facing monorepo tag: make release-monorepo TAG=v0.1.3
	@test -n "$(TAG)" || { echo "TAG is required (e.g. TAG=v0.1.3)"; exit 2; }
	$(RELEASE) monorepo $(TAG) $(FLAGS)
	@$(if $(findstring --dry-run,$(FLAGS)),echo "release-monorepo: SKIP check-release-tag-provenance -- FLAGS carries --dry-run so no tag was cut and there is nothing to verify",$(MAKE) check-release-tag-provenance RELEASE_TAG=$(TAG) PROVENANCE_OFFLINE=)


.PHONY: dry-run-monorepo
dry-run-monorepo: ## Preview release-monorepo: make dry-run-monorepo TAG=v0.1.3
	@test -n "$(TAG)" || { echo "TAG is required (e.g. TAG=v0.1.3)"; exit 2; }
	$(RELEASE) --dry-run monorepo $(TAG) $(FLAGS)

# ----- housekeeping ---------------------------------------------------------

.PHONY: clean
clean: ## Remove all packages/*/dist build artifacts
	@for pkg in $(PACKAGES); do rm -rf packages/$$pkg/dist; done
	@echo "cleaned $(PACKAGES:%=packages/%/dist)"

.PHONY: versions
versions: ## Print each package's pyproject version
	@for pkg in $(PACKAGES); do \
	    v=$$(grep -m1 '^version' packages/$$pkg/pyproject.toml | sed -E 's/.*"([^"]+)".*/\1/'); \
	    printf "  %-26s %s\n" "$$pkg" "$$v"; \
	done

.PHONY: tags
tags: ## List release-related tags on origin
	@git ls-remote --tags origin | awk '{print $$2}' | sed 's|refs/tags/||' | grep -E '^(v[0-9]|.+-v[0-9])' | sort -V

.PHONY: smoke
smoke: ## One-shot smoke install of the latest monorepo tag into /tmp
	@latest=$$(git tag -l 'v[0-9]*' | sort -V | tail -1); \
	test -n "$$latest" || { echo "no v* monorepo tag found"; exit 1; }; \
	dir=/tmp/workbay-smoke-$$$$-$$(date +%s); \
	echo "==> smoke testing $$latest in $$dir"; \
	echo "    UV_TOOL_DIR=$$dir/uv-tools UV_TOOL_BIN_DIR=$$dir/uv-bin"; \
	mkdir -p "$$dir" && cd "$$dir" && git init -q && \
	R="git+https://github.com/darce/workbay.git@$$latest" && \
	UV_TOOL_DIR="$$dir/uv-tools" UV_TOOL_BIN_DIR="$$dir/uv-bin" PATH="$$dir/uv-bin:$$PATH" \
	uvx --no-sources \
	    --with "$$R#subdirectory=packages/workbay-protocol" \
	    --with "$$R#subdirectory=packages/workbay-system" \
	    --from "$$R#subdirectory=packages/workbay-bootstrap" \
	    workbay-bootstrap install --target "$$dir" --remote-ref "$$latest"

# The dogfood target installs the overlay into a CONSUMER repo. Installing the
# published mirror overlay (git_overlay) back into the source monorepo is a
# self-target anti-pattern (source + target + running-env at once) and is
# refused: validate the published overlay with `make check-git-overlay-install`
# (hermetic, isolated), or refresh this monorepo's overlay from in-tree source
# with `make dogfood DOGFOOD_SOURCE=worktree`. See
# docs/assessments/self-host-dogfood-release-coupling-smell.
# Auto-stashes any dirty state in the vendored .workbay/remote/ snapshot
# clone, since that path is bootstrap-managed and not a dev surface.
# Override the tag with `make dogfood TAG=v0.1.42`.
# Override the source branch with
# `make dogfood DOGFOOD_REMOTE_URL=<private-monorepo-remote> DOGFOOD_REF=main`.
# Install from the git-mirror package delivery path with
# `make dogfood DOGFOOD_SOURCE=package`. Defaults are git+ specs (no PyPI).
# Override ref with TAG=/DOGFOOD_REF=/DOGFOOD_PACKAGE_REF=, or full specs with e.g.
# `DOGFOOD_BOOTSTRAP_SPEC=git+https://github.com/darce/workbay.git@v0.7.3\#subdirectory=packages/workbay-bootstrap`
# `DOGFOOD_SYSTEM_SPEC=git+https://github.com/darce/workbay.git@v0.7.3\#subdirectory=packages/workbay-system`.
# Opt into harness Stop adapters (any mode) with e.g.
# `make dogfood DOGFOOD_INSTALL_FLAGS=--install-claude-stop-hook-local`.
.PHONY: check-dev-editables dev-install
check-dev-editables: ## Fail when workspace editables regressed to copy-install (implementation note)
	@$(JUDGE_PYTHON) scripts/check_dev_editables_liveness.py --repo $(CURDIR) --venv $(if $(VENV),$(VENV),$(CURDIR)/.venv)

dev-install: ## Replace copy-editables with checkout-local src redirects (implementation note)
	@$(if $(VENV),$(VENV),$(CURDIR)/.venv)/bin/python scripts/dev_install.py --venv $(if $(VENV),$(VENV),$(CURDIR)/.venv) --repo $(CURDIR) $(if $(DEV_INSTALL_ARGS),$(DEV_INSTALL_ARGS),)

shell-quote = '$(subst ','"'"',$(1))'

.PHONY: dogfood
dogfood: ## Install latest/TAG git overlay, package (git-mirror uv specs), or worktree into this repo
	@studio=$(call shell-quote,$(DOGFOOD_STUDIO)); \
	case "$$studio" in \
	    0|1) ;; \
	    *) echo "DOGFOOD_STUDIO must be '0' or '1' (got '$$studio')" >&2; exit 2 ;; \
	esac; \
	source="$(DOGFOOD_SOURCE)"; \
	if [ "$$studio" = "1" ] && [ "$$source" != "worktree" ]; then \
	    echo "DOGFOOD_STUDIO=1 requires DOGFOOD_SOURCE=worktree" >&2; \
	    exit 2; \
	fi; \
	if [ "$$source" = "package" ] && [ -e "$(CURDIR)/packages/workbay-bootstrap/pyproject.toml" ]; then \
	    echo "refuse: package dogfood into the source monorepo is a self-target install." >&2; \
	    exit 2; \
	fi; \
	if [ "$$source" = "package" ]; then \
	    runtime_members=$(call shell-quote,$(DOGFOOD_RUNTIME_MEMBERS)); \
	    if [ -z "$$runtime_members" ]; then \
	        echo "dogfood: failed to derive GITONLY_RUNTIME_MEMBERS from workbay_bootstrap.gitonly_closure" >&2; \
	        exit 1; \
	    fi; \
	    bootstrap_spec=$(call shell-quote,$(DOGFOOD_BOOTSTRAP_SPEC)); \
	    system_spec=$(call shell-quote,$(DOGFOOD_SYSTEM_SPEC)); \
	    uvx_flags="$(DOGFOOD_UVX_FLAGS)"; \
	    echo "==> dogfood installing package overlay into $(CURDIR)"; \
	    echo "==> using $$bootstrap_spec with closure members: $$runtime_members"; \
	    uvx $$uvx_flags --from "$$bootstrap_spec" --with "$$system_spec" $(DOGFOOD_EXTRA_WITH_ARGS) \
	        workbay-bootstrap install --source package --target "$(CURDIR)" --remote-url $(call shell-quote,$(DOGFOOD_GIT_URL)) --remote-ref $(call shell-quote,$(DOGFOOD_PACKAGE_REF)) $(DOGFOOD_INSTALL_FLAGS) && \
	    uvx $$uvx_flags --from "$$bootstrap_spec" --with "$$system_spec" $(DOGFOOD_EXTRA_WITH_ARGS) \
	        workbay-bootstrap status --target "$(CURDIR)"; \
	    exit $$?; \
	fi; \
	if [ "$$source" = "worktree" ]; then \
	    echo "==> dogfood installing worktree overlay into $(CURDIR)"; \
	    uv run --project packages/workbay-bootstrap workbay-bootstrap install --source worktree --target "$(CURDIR)" $(DOGFOOD_INSTALL_FLAGS) && \
	    uv run --project packages/workbay-bootstrap workbay-bootstrap status --target "$(CURDIR)" || exit $$?; \
	    if [ "$$studio" = "1" ]; then \
	        bash "$(CURDIR)/scripts/install-workbay-studio.sh" "$(CURDIR)"; \
	    fi; \
	    exit $$?; \
	fi; \
	if [ "$$source" != "git_overlay" ]; then \
	    echo "DOGFOOD_SOURCE must be 'git_overlay', 'package', or 'worktree' (got '$$source')" >&2; \
	    exit 2; \
	fi; \
	if [ -z "$(DOGFOOD_ALLOW_SELF_TARGET)" ] && [ -e "$(CURDIR)/packages/workbay-bootstrap/pyproject.toml" ]; then \
	    echo "refuse: 'make dogfood' (git_overlay) into the source monorepo is a self-target install." >&2; \
	    echo "  The repo is source + target + running-env at once; installing the published mirror overlay onto it conflates concerns and mutates live state (see docs/assessments/self-host-dogfood-release-coupling-smell)." >&2; \
	    echo "  Validate the published overlay (hermetic, isolated):  make check-git-overlay-install" >&2; \
	    echo "  Refresh this monorepo's overlay from in-tree source:  make dogfood DOGFOOD_SOURCE=worktree" >&2; \
	    echo "  (escape hatch, discouraged: DOGFOOD_ALLOW_SELF_TARGET=1)" >&2; \
	    exit 2; \
	fi; \
	remote_url="$(DOGFOOD_REMOTE_URL)"; \
	ref="$(DOGFOOD_REF)"; \
	tag="$(TAG)"; \
	if [ -n "$$ref" ]; then \
	    tag="$$ref"; \
	fi; \
	if [ -z "$$tag" ]; then \
	    resolved_remote="$$remote_url"; \
	    if [ -z "$$resolved_remote" ] && [ -d .workbay/remote/.git ]; then \
	        resolved_remote=$$(git -C .workbay/remote remote get-url origin 2>/dev/null || true); \
	    fi; \
	    if [ -n "$$resolved_remote" ]; then \
	        tag=$$(git ls-remote --tags --refs "$$resolved_remote" 'v[0-9]*' 2>/dev/null | awk -F/ '{print $$NF}' | sort -V | tail -1); \
	    fi; \
	    if [ -z "$$tag" ]; then \
	        tag=$$(git tag -l 'v[0-9]*' | sort -V | tail -1); \
	        echo "==> no remote tag resolved; using latest LOCAL monorepo tag $$tag" >&2; \
	    else \
	        echo "==> using latest published monorepo tag $$tag (remote $${resolved_remote:-n/a})"; \
	    fi; \
	    test -n "$$tag" || { echo "no v* monorepo tag found (remote or local)" >&2; exit 1; }; \
	fi; \
	clone=.workbay/remote; \
	if [ -d "$$clone/.git" ]; then \
	    if ! git -C "$$clone" diff --quiet || ! git -C "$$clone" diff --cached --quiet; then \
	        ts=$$(date -u +%Y%m%dT%H%M%SZ); \
	        echo "==> stashing dirty state in $$clone (pre-dogfood-$$tag-$$ts)"; \
	        git -C "$$clone" stash push -u -m "pre-dogfood-$$tag-$$ts" >/dev/null; \
	    fi; \
	fi; \
	echo "==> dogfood installing $$tag into $(CURDIR)"; \
	if [ -n "$$remote_url" ]; then \
	    echo "==> using remote $$remote_url"; \
	    uv run --project packages/workbay-bootstrap workbay-bootstrap install --target "$(CURDIR)" --remote-url "$$remote_url" --remote-ref "$$tag" $(DOGFOOD_INSTALL_FLAGS) && \
	    uv run --project packages/workbay-bootstrap workbay-bootstrap status --target "$(CURDIR)"; \
	else \
	    uv run --project packages/workbay-bootstrap workbay-bootstrap install --target "$(CURDIR)" --remote-ref "$$tag" $(DOGFOOD_INSTALL_FLAGS) && \
	    uv run --project packages/workbay-bootstrap workbay-bootstrap status --target "$(CURDIR)"; \
	fi

# >>> WORKBAY_BOOTSTRAP LIFECYCLE INCLUDE >>>
# Resolve against the judge, never CURDIR. A subject-local Makefile.d/lane-gate.mk
# must not override the rail that is supposed to be judging it.
ifeq ($(wildcard $(JUDGE_ROOT)/packages/workbay-system/Makefile.d/*.mk),)
-include $(JUDGE_ROOT)/Makefile.d/*.mk
endif
# <<< WORKBAY_BOOTSTRAP LIFECYCLE INCLUDE <<<
