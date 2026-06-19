# Architecture

## 1. Goals

1. **Scale**: from a single laptop to a multi-node Spark + MinIO cluster without code rewrites.
2. **Maintainability**: every dataset has an owner, a schema, an SLA, and DQ checks.
3. **Open formats**: no vendor lock-in. Iceberg + Parquet + REST catalog = any engine reads our data.
4. **One storage, two compute modes**: same Iceberg tables for batch today and streaming tomorrow.

## 2. Layered model (medallion)

```
┌────────────────────────────────────────────────────────────────┐
│  sources (MSSQL, CSV, REST, Kafka)                             │
│         │                                                      │
│         ▼                                                      │
│  bronze.* ── append-only, typed, partition by ingest_date      │
│         │                                                      │
│         ▼                                                      │
│  silver.* ── cleaned, conformed, MERGE upserts, business keys  │
│         │                                                      │
│         ▼                                                      │
│  gold.*   ── dimensional marts, dbt-built, incremental         │
│         │                                                      │
│         ▼                                                      │
│  Trino / BI / ML                                               │
└────────────────────────────────────────────────────────────────┘
```

Each layer is a contract: downstream consumers depend on the **schema**, not on the upstream job's internals.

## 3. Component responsibilities

| Component | Owns | Doesn't own |
|---|---|---|
| MinIO        | Bytes on disk, S3 API           | Schema, transactions |
| Lakekeeper   | Iceberg metadata, RBAC          | Data files |
| Iceberg      | Snapshots, schema evolution     | Compute |
| Spark        | Transformation, batch + stream  | Scheduling |
| dbt          | Gold SQL models, lineage, tests | Heavy joins (those belong in Spark) |
| Airflow      | Schedule + dependency graph     | Business logic |
| Trino        | Interactive query, BI           | Heavy ETL |
| Soda         | Data quality gates              | — |

## 4. Scaling vectors

| Bottleneck | Symptom | Fix |
|---|---|---|
| Small files in Iceberg | Slow planning, large metadata | `ops.iceberg_maintenance` DAG (`rewriteDataFiles`) |
| Spark shuffle | Long stages, skew | AQE on; sort/Z-order; bigger workers |
| Catalog contention | Commit retries | Postgres HA; tune `commit.retry.num-retries` |
| Airflow scheduler latency | DAG late | Celery/K8s executor; split per team |
| Concurrent BI queries | Trino queue | Dedicated Trino cluster + result cache |

## 5. From batch to streaming

The cheapest streaming migration is one that does not touch downstream code:

```
Phase 1 (today):  CSV/JDBC ── Spark batch ──► bronze ──► silver ──► gold
Phase 2:          MSSQL ── Debezium ── Kafka ── Spark Stream ──► bronze (append, continuous)
Phase 3:          Kafka ── Flink/Spark Stream ──► silver (merge-on-read)
```

Same Iceberg tables. Same Trino queries. Same dbt models. Streaming is additive.

## 6. ADRs

Architecture Decision Records live in [adr/](adr/). Read them in order to understand the *why*.
