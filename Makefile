SHELL := /bin/bash
.DEFAULT_GOAL := help

# Pinned image digests and model names (written by `make pin`)
-include .env

COMPOSE            := docker compose
UV                 := uv run --frozen
FLOCI_URL          ?= http://localhost:4566
OLLAMA_MODEL       ?= llama3.2:3b
OLLAMA_EMBED_MODEL ?= nomic-embed-text
TOFU               := $(COMPOSE) run --rm tofu
TOFU_VARS          := -var-file=envs/local.tfvars
IMAGE_REPO         := trialradar-app

# boto3 in make targets talks to Floci with dummy credentials, never real AWS.
# Values already set in the environment win.
export AWS_ENDPOINT_URL      ?= $(FLOCI_URL)
export AWS_DEFAULT_REGION    ?= eu-central-1
export AWS_ACCESS_KEY_ID     ?= test
export AWS_SECRET_ACCESS_KEY ?= test

HOST_UID := $(shell id -u)
HOST_GID := $(shell id -g)
export FLOCI_IMAGE FLOCI_UI_IMAGE OLLAMA_IMAGE POSTGRES_IMAGE TOFU_IMAGE OLLAMA_MODEL OLLAMA_EMBED_MODEL HOST_UID HOST_GID

.PHONY: help install dev test test-integration test-live lint check migrate migration migrate-lambda plan catalog dlq dlq-redrive quarantine quarantine-release version-noise admin image up up-llm up-ui down nuke logs infra infra-plan infra-destroy doctor pin wait uv-check

help: ## List available commands
	@grep -hE '^[a-z-]+:.*## ' $(firstword $(MAKEFILE_LIST)) | awk -F':.*## ' '{printf "  make %-18s %s\n", $$1, $$2}'

install: uv-check ## Install Python dependencies (uv sync)
	uv sync --frozen

dev: uv-check ## Run the API locally with reload on http://localhost:8000/docs
	$(UV) uvicorn trialradar.api.app:create_app --factory --reload --port 8000

test: uv-check ## Run unit tests
	$(UV) pytest

lint: uv-check ## Ruff, formatting, mypy and architecture contracts
	$(UV) ruff check .
	$(UV) ruff format --check .
	$(UV) mypy
	$(UV) lint-imports

check: lint test ## Everything CI runs

test-integration: uv-check ## Run integration tests against the local stack (make up, make infra); no internet
	$(UV) pytest -m "integration and not live"

test-live: uv-check ## Run contract tests against the public ClinicalTrials.gov API (needs internet)
	$(UV) pytest -m live

migrate: uv-check ## Apply database migrations (alembic upgrade head)
	$(UV) python -m trialradar.db.migrate upgrade

migration: uv-check ## Generate a migration from model changes: make migration MSG="add trials"
	@test -n "$(MSG)" || { echo 'Usage: make migration MSG="describe the change"'; exit 1; }
	$(UV) python -m trialradar.db.migrate revision -m "$(MSG)"

migrate-lambda: uv-check ## Run migrations through the migrate Lambda (as the deploy flow will)
	@$(UV) python scripts/invoke_lambda.py $$($(TOFU) output -raw migrate_function_name 2>/dev/null)

plan: uv-check ## Run the daily plan now (as the 06:00 UTC schedule does); harmless to repeat
	@$(UV) python scripts/send_ingest_message.py "$$($(TOFU) output -raw ingest_queue_url 2>/dev/null)" plan_daily

catalog: uv-check ## Start a catalog run (~616 pages; off by default locally, catalog_auto_start)
	@$(UV) python scripts/send_ingest_message.py "$$($(TOFU) output -raw ingest_queue_url 2>/dev/null)" start_catalog

QUEUE_URLS = "$$($(TOFU) output -raw ingest_dlq_url 2>/dev/null)" "$$($(TOFU) output -raw ingest_queue_url 2>/dev/null)"

dlq: uv-check ## Show the ingest dead-letter queue: depth, kind and sync_run_id per message
	@$(UV) python scripts/dlq.py peek $(QUEUE_URLS)

dlq-redrive: uv-check ## Move every dead letter back to the ingest queue
	@$(UV) python scripts/dlq.py redrive $(QUEUE_URLS)

quarantine: uv-check ## List quarantined trials and topics no longer planned
	@$(UV) python scripts/quarantine.py list

quarantine-release: uv-check ## Release all, or one: make quarantine-release ID=NCT01234567 (or ID=D001172)
	@$(UV) python scripts/quarantine.py release "$(ID)"

version-noise: uv-check ## Count new versions that differ only in DERIVED references (NLM)
	@$(UV) python scripts/version_noise.py

admin: uv-check ## Add a user to the Cognito admin group: make admin EMAIL=you@example.com
	@test -n "$(EMAIL)" || { echo 'Usage: make admin EMAIL=you@example.com'; exit 1; }
	@$(UV) python scripts/add_admin.py "$(EMAIL)"

up: ## Start Floci + Postgres (Bedrock returns stub responses)
	$(COMPOSE) up -d --wait floci postgres

up-llm: ## Start Floci + Postgres + Ollama (real LLM behind Bedrock) and pull models
	BEDROCK_BACKEND=proxy $(COMPOSE) --profile llm up -d --wait
	@until $(COMPOSE) exec -T ollama ollama list >/dev/null 2>&1; do sleep 1; done
	$(COMPOSE) exec -T ollama ollama pull $(OLLAMA_MODEL)
	$(COMPOSE) exec -T ollama ollama pull $(OLLAMA_EMBED_MODEL)

up-ui: ## Start the Floci web UI on http://localhost:4500 (region eu-central-1)
	$(COMPOSE) --profile ui up -d floci-ui
	@echo "Floci UI: http://localhost:4500"

down: ## Stop containers, keep state
	$(COMPOSE) --profile llm --profile ui --profile tools down

nuke: ## Stop containers and delete all local state (Floci, Postgres, Ollama models, tofu state)
	$(COMPOSE) --profile llm --profile ui --profile tools down -v
	rm -rf infra/.terraform infra/terraform.tfstate infra/terraform.tfstate.backup .env.local

logs: ## Tail Floci logs
	$(COMPOSE) logs -f --tail 100 floci

image: ## Build the Lambda image, tag it by content ID, write infra/image.auto.tfvars
	@# No provenance attestation: it changes on every build and would change the ID.
	@docker build -q --provenance=false --sbom=false -t $(IMAGE_REPO):latest . >/dev/null
	@id=$$(docker image inspect --format '{{.Id}}' $(IMAGE_REPO):latest | cut -d: -f2 | cut -c1-12); \
	docker tag $(IMAGE_REPO):latest $(IMAGE_REPO):$$id; \
	echo "# Generated by make image. Do not edit." > infra/image.auto.tfvars; \
	echo "image_uri = \"$(IMAGE_REPO):$$id\"" >> infra/image.auto.tfvars; \
	echo "Image: $(IMAGE_REPO):$$id"

infra: wait image ## Build the image, provision AWS resources in Floci, write .env.local
	$(TOFU) init -input=false
	$(TOFU) apply -input=false -auto-approve $(TOFU_VARS)
	@$(TOFU) output -raw env_local > .env.local
	@echo "Wrote .env.local (Cognito settings for make dev)"
	@grep "^API_URL=" .env.local || true

infra-plan: wait image ## Show what `make infra` would change
	$(TOFU) init -input=false
	$(TOFU) plan -input=false $(TOFU_VARS)

infra-destroy: wait ## Remove provisioned resources from Floci
	$(TOFU) destroy -input=false -auto-approve $(TOFU_VARS)

doctor: uv-check ## Verify the whole local stack end to end
	@docker info >/dev/null 2>&1 || { echo "FAIL  Docker daemon not reachable (is Docker running in WSL?)"; exit 1; }
	@$(MAKE) --no-print-directory wait
	@$(UV) python scripts/smoke_test.py

pin: ## Lock currently pulled images by digest into .env
	@digest() { d=$$(docker image inspect --format '{{index .RepoDigests 0}}' "$$1" 2>/dev/null); echo "$${d:-$$1}"; }; \
	{ \
	  echo "# Generated by 'make pin' on $$(date -I). Image versions only, safe to commit."; \
	  echo "FLOCI_IMAGE=$$(digest $${FLOCI_IMAGE:-floci/floci:latest})"; \
	  echo "POSTGRES_IMAGE=$$(digest $${POSTGRES_IMAGE:-postgres:17})"; \
	  echo "OLLAMA_IMAGE=$$(digest $${OLLAMA_IMAGE:-ollama/ollama:latest})"; \
	  echo "TOFU_IMAGE=$$(digest $${TOFU_IMAGE:-ghcr.io/opentofu/opentofu:1.8})"; \
	  echo "FLOCI_UI_IMAGE=$$(digest $${FLOCI_UI_IMAGE:-floci/floci-ui:0.9.0})"; \
	  echo "OLLAMA_MODEL=$(OLLAMA_MODEL)"; \
	  echo "OLLAMA_EMBED_MODEL=$(OLLAMA_EMBED_MODEL)"; \
	} > .env.tmp && mv .env.tmp .env
	@cat .env

wait:
	@echo -n "Waiting for Floci"; \
	for _ in $$(seq 60); do \
	  curl -sf $(FLOCI_URL)/_floci/health >/dev/null && { echo " ok"; exit 0; }; \
	  echo -n "."; sleep 1; \
	done; echo " timeout (run 'make up' first)"; exit 1

uv-check:
	@command -v uv >/dev/null || { echo "FAIL  uv missing: curl -LsSf https://astral.sh/uv/install.sh | sh"; exit 1; }
