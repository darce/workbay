# Wave operator commands for WorkBay and consumer repositories.
WORKBAY_WAVE_CLI ?= mcp-workbay-orchestrator

.PHONY: wave-launch wave-status wave-collect wave-land
wave-launch: ## Publish a VM wave. Pass WAVE_ARGS="--manifest PATH --remote URL". Outside the WorkBay repository, --launcher is required because the default launcher lives in this repository.
	@$(WORKBAY_WAVE_CLI) --workspace-root $(CURDIR) wave launch $(WAVE_ARGS)

wave-status: ## Read a collected wave. Pass WAVE_ARGS="--wave ID --store-path PATH".
	@$(WORKBAY_WAVE_CLI) --workspace-root $(CURDIR) wave status $(WAVE_ARGS)

wave-collect: ## Collect a VM wave. Pass WAVE_ARGS="--wave ID --remote URL --store-path PATH [--task-ref REF]".
	@$(WORKBAY_WAVE_CLI) --workspace-root $(CURDIR) wave collect $(WAVE_ARGS)

wave-land: ## Preview local wave landing. Include --apply in WAVE_ARGS to land.
	@$(WORKBAY_WAVE_CLI) --workspace-root $(CURDIR) wave land $(WAVE_ARGS)
