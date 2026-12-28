# incident-copilot - developer entry points. Run from Git Bash (Windows), WSL2, Linux or macOS.
# `make help` lists the targets.

ifeq ($(OS),Windows_NT)
  PYTHON   ?= python
  VENV_PY  := .venv/Scripts/python.exe
  SHELL    := bash
else
  PYTHON   ?= python3
  VENV_PY  := .venv/bin/python
endif
.SHELLFLAGS := -eu -o pipefail -c

PY        := $(VENV_PY)
N         ?= 120
SEED      ?= 42
NOW       ?=
CLIENT    ?=
PIPELINE  ?=
SCENARIO  ?=

.DEFAULT_GOAL := help
.PHONY: help venv install lint format test test-cluster data cluster-up cluster-down images \
        sync-code seed scenarios inject run reset verify-phase1 clean \
        itsm-seed poller-on poller-off poller-once webhook-on webhook-off urls tunnel \
        setup-newrelic verify-phase2 verify-phase3 mcp-ui fix-apiserver \
        history-logs kb-refresh kb-local verify-phase4 \
        mcp-forward code-bootstrap holmes-venv holmes-toolsets investigate verify-phase5 \
        api api-ui verify-phase6 golden eval-dry eval verify-phase7

help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "} {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

# ---------------------------------------------------------------- local dev
venv: $(VENV_PY) ## Create .venv and install the package with dev extras

$(VENV_PY):
	$(PYTHON) -m venv .venv
	$(PY) -m pip install --upgrade pip
	$(PY) -m pip install -e ".[dev]"

install: $(VENV_PY) ## (Re)install dependencies into .venv
	$(PY) -m pip install -e ".[dev]"

lint: $(VENV_PY) ## ruff lint + format check
	$(PY) -m ruff check .
	$(PY) -m ruff format --check .

format: $(VENV_PY) ## ruff format + autofix
	$(PY) -m ruff format .
	$(PY) -m ruff check --fix .

test: $(VENV_PY) ## Unit tests (no cluster, no network)
	$(PY) -m pytest

test-cluster: $(VENV_PY) ## Integration tests against the running kind cluster
	RUN_CLUSTER_TESTS=1 $(PY) -m pytest tests/integration -v

data: $(VENV_PY) ## Synthetic history + ServiceNow PDF (N=120 SEED=42 NOW=YYYY-MM-DD)
	$(PY) scripts/generate_history.py --n $(N) --seed $(SEED) $(if $(NOW),--now $(NOW),)
	$(PY) scripts/render_servicenow_pdf.py

# ---------------------------------------------------------------- cluster
cluster-up: $(VENV_PY) ## Create/refresh the kind cluster and everything built so far
	bash scripts/setup_dev_env.sh

cluster-down: ## Delete the kind cluster (asks first)
	bash scripts/teardown_dev_env.sh

images: ## Rebuild aiops-pipeline:dev, mocks:dev, pipelines:dev and load them into kind
	bash scripts/build_push_images.sh

sync-code: $(VENV_PY) ## Sync pipeline code into ConfigMaps
	bash scripts/sync_code.sh

seed: $(VENV_PY) ## Seed healthy marts into s3://marts (NOW=YYYY-MM-DD optional)
	$(PY) scripts/seed_marts.py $(if $(NOW),--as-of $(NOW),)

scenarios: $(VENV_PY) ## List failure scenarios
	@$(PY) scripts/inject_fault.py --list

inject: $(VENV_PY) ## Inject a scenario: make inject SCENARIO=missing_dates [RUN=1] [YES_PUSH=1]
	@test -n "$(SCENARIO)" || { echo "usage: make inject SCENARIO=<name> [RUN=1] [YES_PUSH=1]"; exit 2; }
	$(PY) scripts/inject_fault.py $(SCENARIO) $(if $(CLIENT),--client $(CLIENT),) $(if $(RUN),--run --wait,) $(if $(YES_PUSH),--yes-push,)

run: ## Run a pipeline: make run PIPELINE=sales-forecast [CLIENT=freshmart]
	@test -n "$(PIPELINE)" || { echo "usage: make run PIPELINE=<sales-forecast|promo-uplift> [CLIENT=..]"; exit 2; }
	bash scripts/run_pipeline.sh $(PIPELINE) $(CLIENT) --wait

reset: $(VENV_PY) ## Restore healthy marts, results-api and code [YES_PUSH=1]
	$(PY) scripts/reset.py $(if $(YES_PUSH),--yes-push,)

verify-phase1: $(VENV_PY) ## Phase 1 acceptance: every scenario fails at its step; reset heals
	RUN_CLUSTER_TESTS=1 $(PY) -m pytest tests/integration/test_phase1_scenarios.py -v

# ---------------------------------------------------------------- phase 2: trigger + ITSM
KCTL := kubectl --context kind-incident-copilot

itsm-seed: $(VENV_PY) ## Load the synthetic history into the ITSM as resolved incidents
	$(PY) scripts/seed_servicenow.py

poller-on: ## Start the NerdGraph poller fallback (aiops/poller -> 1 replica)
	$(KCTL) -n aiops scale deployment/poller --replicas=1
	$(KCTL) -n aiops rollout status deployment/poller --timeout=120s

poller-off: ## Stop the poller (webhook path only)
	$(KCTL) -n aiops scale deployment/poller --replicas=0

poller-once: $(VENV_PY) ## Run one poll cycle from the laptop against the mock
	$(PY) -m pipeline.monitoring.poller --once

webhook-off: ## Mock observability stops delivering webhooks (simulates "no tunnel")
	@curl -fsS -X POST localhost:9000/admin/webhook -H 'Content-Type: application/json' -d '{"enabled": false}'; echo

webhook-on: ## Mock observability delivers webhooks again
	@curl -fsS -X POST localhost:9000/admin/webhook -H 'Content-Type: application/json' -d '{"enabled": true}'; echo

urls: ## Print the demo UIs
	@echo "Argo UI (workflows, Event Flow) : https://localhost:2746"
	@echo "Mock observability (issues)     : http://localhost:9000"
	@echo "Mock ITSM (incidents)           : http://localhost:9100  (MOCK_SERVICENOW_USER/PASSWORD in .env)"
	@echo "Webhook EventSource             : http://localhost:12000/nr-alert"
	@echo "S3 (SeaweedFS)                  : http://localhost:8333"
	@echo "MCP Inspector (MCP tools)       : make mcp-ui  -> http://localhost:6274"
	@echo "Knowledge refresh (Argo)        : https://localhost:2746/cron-workflows/aiops/kb-refresh"
	@echo "Copilot API (Swagger UI)        : make api-ui  -> http://localhost:8000/docs"

mcp-ui: ## MCP Inspector on localhost:6274 (port-forward, preloaded with the MCP servers)
	bash scripts/mcp_ui.sh

tunnel: ## Real New Relic only: cloudflared tunnel to the webhook (+ configure NR)
	bash scripts/tunnel.sh --configure

setup-newrelic: $(VENV_PY) ## Real New Relic only: show the idempotent setup plan
	$(PY) scripts/setup_newrelic.py --dry-run

verify-phase2: $(VENV_PY) ## Phase 2 acceptance: failure -> issue + INC -> exactly one triage
	RUN_CLUSTER_TESTS=1 $(PY) -m pytest tests/integration/test_phase2_trigger.py -v

verify-phase3: $(VENV_PY) ## Phase 3 acceptance: every scenario -> correct evidence; MCP servers live
	RUN_CLUSTER_TESTS=1 $(PY) -m pytest tests/integration/test_phase3_context.py -v

fix-apiserver: ## Windows: restore kubectl access if a reboot took kind's API port
	bash scripts/fix_apiserver_port.sh

# ---------------------------------------------------------------- phase 4: knowledge base
history-logs: $(VENV_PY) ## Upload the history's archived step logs to S3 (idempotent)
	$(PY) scripts/upload_history_logs.py

kb-refresh: $(VENV_PY) ## Run the kb-refresh CronWorkflow now and wait for its report
	$(PY) scripts/kb_refresh.py

kb-local: $(VENV_PY) ## Offline knowledge refresh: data/generated -> data/kb (no cluster)
	$(PY) -m pipeline.knowledge.refresh --offline --report data/kb/last_refresh.json

verify-phase4: $(VENV_PY) ## Phase 4 acceptance: index from the PDF; incremental rerun; history hits
	RUN_CLUSTER_TESTS=1 $(PY) -m pytest tests/integration/test_phase4_knowledge.py -v

# ---------------------------------------------------------------- phase 5: investigation
mcp-forward: ## Port-forward the MCP servers to localhost (laptop runs, HolmesGPT), Ctrl-C stops
	bash scripts/mcp_forward.sh

code-bootstrap: $(VENV_PY) ## GitHub mode: publish sample-pipelines to the pipelines branch (YES_PUSH=1)
	$(PY) scripts/_lib/code_repo.py bootstrap $(if $(YES_PUSH),--yes-push,)

holmes-venv: ## Install HolmesGPT into its own .venv-holmes (its pins clash with ours)
	$(PYTHON) -m venv .venv-holmes
	.venv-holmes/$(if $(filter Windows_NT,$(OS)),Scripts,bin)/python -m pip install -q holmesgpt==0.49.0

holmes-toolsets: $(VENV_PY) ## HolmesGPT toolsets as the copilot configures them (make mcp-forward first)
	PYTHONUTF8=1 $(PY) -m pipeline.investigation.holmes toolsets

investigate: $(VENV_PY) ## Run the copilot on the laptop: make investigate PAYLOAD=file.json
	@test -n "$(PAYLOAD)" || { echo "usage: make investigate PAYLOAD=<webhook json file>"; exit 2; }
	$(PY) -m pipeline.aiops_pipeline --payload $(PAYLOAD)

verify-phase5: $(VENV_PY) ## Phase 5 acceptance: every scenario -> routed, real LLM diagnosis
	RUN_CLUSTER_TESTS=1 $(PY) -m pytest tests/integration/test_phase5_investigation.py -v -s

# ---------------------------------------------------------------- phase 6: publish + API
api: $(VENV_PY) ## Run the copilot API on the laptop (http://localhost:8000/docs)
	$(PY) -m uvicorn pipeline.api.app:create_app --factory --host 127.0.0.1 --port 8000

api-ui: ## Port-forward the in-cluster copilot API to http://localhost:8000/docs
	$(KCTL) -n aiops port-forward --address 127.0.0.1 svc/copilot-api 8000:8000

verify-phase6: $(VENV_PY) ## Phase 6 acceptance: archive, note, ticket, notify, gated draft PRs, API
	RUN_CLUSTER_TESTS=1 $(PY) -m pytest tests/integration/test_phase6_publish.py -v -s

golden: $(VENV_PY) ## Rebuild the golden sets (offline folds + live runs joined from S3)
	$(PY) -m eval.build_golden_set

eval-dry: $(VENV_PY) ## Evaluation cost estimate: upper bound on LLM calls, none made
	$(PY) -m eval.run_eval --dry-run

eval: $(VENV_PY) ## Evaluation -> reports/eval_<date>.md + .json (real LLM, cached; LIMIT=N optional)
	$(PY) -m eval.run_eval --refresh-golden $(if $(LIMIT),--limit $(LIMIT),)

verify-phase7: $(VENV_PY) ## Phase 7 acceptance: every scenario through real New Relic, ServiceNow, Gemini, GitHub
	RUN_CLUSTER_TESTS=1 $(PY) -m pytest tests/integration/test_phase7_real.py -v -s

clean: ## Remove generated data and caches (keeps .venv and the cluster)
	rm -rf data/generated/* data/runs/* data/kb/* .pytest_cache .ruff_cache
	touch data/generated/.gitkeep data/runs/.gitkeep data/kb/.gitkeep
