.DEFAULT_GOAL := help
SHELL := /bin/bash

COMPOSE := docker compose -f infra/docker-compose/compose.yml -f infra/docker-compose/compose.dev.yml

.PHONY: help
help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

.PHONY: up
up: ## Bring the full stack up
	$(COMPOSE) up -d

.PHONY: down
down: ## Stop the stack
	$(COMPOSE) down

.PHONY: nuke
nuke: ## Stop and delete volumes (DESTRUCTIVE)
	$(COMPOSE) down -v

.PHONY: ps
ps: ## Show running services
	$(COMPOSE) ps

.PHONY: logs
logs: ## Tail logs for a service: make logs s=airflow-scheduler
	$(COMPOSE) logs -f $(s)

.PHONY: bootstrap
bootstrap: ## Create MinIO buckets, Iceberg namespaces, and register tables
	$(COMPOSE) run --rm bootstrap

.PHONY: seed
seed: ## Copy example CSVs into MinIO landing bucket
	$(COMPOSE) run --rm bootstrap python -m data_platform.cli seed

.PHONY: run-bronze
run-bronze: ## Run bronze ingest example
	$(COMPOSE) exec spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/app/src/data_platform/cli.py run bronze.ingest_crm_customer

.PHONY: run-silver
run-silver: ## Run silver transform example
	$(COMPOSE) exec spark-master spark-submit \
		--master spark://spark-master:7077 \
		/opt/app/src/data_platform/cli.py run silver.dim_customer

.PHONY: test
test: ## Run unit tests
	uv run pytest tests/unit -v

.PHONY: test-integration
test-integration: ## Run integration tests (needs stack up)
	uv run pytest tests/integration -v

.PHONY: lint
lint: ## Lint & type check
	uv run ruff check src tests
	uv run ruff format --check src tests
	uv run mypy src

.PHONY: fmt
fmt: ## Auto-format
	uv run ruff format src tests
	uv run ruff check --fix src tests

.PHONY: dbt-run
dbt-run: ## dbt build for gold layer
	cd dbt && uv run dbt build --profiles-dir .

.PHONY: dq
dq: ## Run Soda data quality checks
	uv run soda scan -d lakehouse -c contracts/configuration.yml contracts/

.PHONY: install
install: ## Install dev deps with uv
	uv sync --all-extras
	uv run pre-commit install
