# data-platform

Reference lakehouse data platform using **MinIO + Apache Iceberg + Lakekeeper (REST catalog) + Spark + Airflow + dbt + Trino**.

Designed to scale and be maintainable: clear separation of concerns, idempotent jobs, contract-driven datasets, and a path from batch to streaming on the same storage.

## Layers (Medallion)

```
sources ──► bronze (raw)  ──► silver (cleaned)  ──► gold (marts) ──► BI / ML
            Iceberg            Iceberg                Iceberg
```

## Repo map

| Path | Owns |
|---|---|
| `infra/`     | docker-compose, terraform, helm, MinIO/Postgres init |
| `catalog/`   | Iceberg table definitions (YAML, reviewed as code) |
| `contracts/` | Data contracts + Soda DQ checks per dataset |
| `src/data_platform/` | Python package — ingestion + transform Spark jobs |
| `dbt/`       | dbt-spark project for the gold layer |
| `airflow/`   | DAGs only — orchestration. No business logic. |
| `tests/`     | unit, integration, data quality |
| `docs/`      | architecture, ADRs, runbooks |

See [docs/architecture.md](docs/architecture.md) for diagrams and rationale.

> 🇻🇳 **Tài liệu tiếng Việt** — đọc theo thứ tự nếu bạn mới bắt đầu:
> [00 Khái niệm](docs/vi/00-concepts.md) → [01 Cấu trúc thư mục](docs/vi/01-folder-guide.md) → [02 Bắt đầu](docs/vi/02-getting-started.md) → [03 Workflows](docs/vi/03-workflows.md) → [04 Troubleshooting](docs/vi/04-troubleshooting.md). Hoặc xem [index](docs/vi/README.md).

## Quickstart (local)

```bash
make up           # bring up MinIO + Postgres + Lakekeeper + Spark + Airflow + Trino
make bootstrap    # create buckets, namespaces, register tables from catalog/
make seed         # load example CSVs into datasets/
make run-bronze   # bronze.ingest_crm_customer
make run-silver   # silver.dim_customer
make test         # unit + integration tests
make down
```

Airflow UI: http://localhost:8080 (admin / admin)
MinIO console: http://localhost:9001 (minioadmin / minioadmin)
Lakekeeper UI: http://localhost:8181
Trino UI: http://localhost:8082
Spark master UI: http://localhost:8083

## Adding a new dataset

1. Write the table spec under `catalog/tables/{layer}/<name>.yaml`.
2. Write the data contract under `contracts/{layer}/<name>.yml` (Soda checks).
3. Write the Spark job under `src/data_platform/transform/{layer}/<name>.py`.
4. Register the DAG in `airflow/dags/{layer}/<name>.py` using the factory.
5. PR: CI runs unit, integration, and DQ tests before merge.

## Roadmap

- Phase 1 (now): batch end-to-end (CRM/ERP CSV → bronze → silver → gold).
- Phase 2: CDC via Debezium + Kafka → bronze continuous.
- Phase 3: Spark Structured Streaming for silver/gold near-realtime.

Same Iceberg tables, no downstream rewrite.
