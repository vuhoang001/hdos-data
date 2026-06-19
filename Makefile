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
seed: ## Copy example CSVs into MinIO landing bucket (via mc, no python deps)
	$(COMPOSE) run --rm bootstrap bash -c '\
		apt-get update -qq && apt-get install -y -qq curl >/dev/null 2>&1; \
		curl -sSL https://dl.min.io/client/mc/release/linux-amd64/mc -o /usr/local/bin/mc; \
		chmod +x /usr/local/bin/mc; \
		mc alias set local http://minio:9000 "$$MINIO_ROOT_USER" "$$MINIO_ROOT_PASSWORD"; \
		mc cp --recursive /opt/app/datasets/source_crm/ "local/$$LANDING_BUCKET/source_crm/" 2>/dev/null || true; \
		mc cp --recursive /opt/app/datasets/source_erp/ "local/$$LANDING_BUCKET/source_erp/" 2>/dev/null || true; \
		mc ls --recursive "local/$$LANDING_BUCKET/" \
	'

.PHONY: spark-deps
spark-deps: ## Install Python deps inside spark-master (idempotent, ~3s first time)
	$(COMPOSE) exec spark-master pip install -q \
		click pydantic pydantic-settings pyyaml structlog boto3

.PHONY: run
run: spark-deps ## Run any job: make run JOB=silver.dim_customer_erp
	@test -n "$(JOB)" || (echo "usage: make run JOB=<layer>.<name>" && exit 1)
	$(COMPOSE) exec -e PYTHONPATH=/opt/app/src spark-master /opt/spark/bin/spark-submit \
		--master spark://spark-master:7077 \
		/opt/app/src/data_platform/cli.py run $(JOB)

.PHONY: run-bronze
run-bronze: ## Run bronze.ingest_crm_customer
	$(MAKE) run JOB=bronze.ingest_crm_customer

.PHONY: run-silver
run-silver: ## Run silver.dim_customer
	$(MAKE) run JOB=silver.dim_customer

.PHONY: run-erp-bronze
run-erp-bronze: ## Run bronze.ingest_erp_customer_extra
	$(MAKE) run JOB=bronze.ingest_erp_customer_extra

.PHONY: run-erp-silver
run-erp-silver: ## Run silver.dim_customer_erp
	$(MAKE) run JOB=silver.dim_customer_erp

.PHONY: trino
trino: ## Open Trino CLI
	$(COMPOSE) exec trino trino --server localhost:8080 --catalog iceberg

.PHONY: airflow-connection
airflow-connection: ## Register spark_default connection in Airflow (run once after `make up`)
	$(COMPOSE) exec airflow-webserver airflow connections add spark_default \
		--conn-type spark --conn-host spark://spark-master --conn-port 7077 \
		--conn-extra '{"deploy-mode": "client"}' || true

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
