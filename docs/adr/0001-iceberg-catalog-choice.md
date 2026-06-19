# ADR 0001 — Iceberg catalog: Lakekeeper

- **Status**: accepted
- **Date**: 2026-06-19

## Context

Iceberg needs a catalog to track current table snapshots. Options in 2026:

| Option        | Pros                                        | Cons                                 |
|---------------|---------------------------------------------|--------------------------------------|
| Hive Metastore| Universally supported                       | Java, heavyweight, dated tooling     |
| AWS Glue      | Managed, S3-friendly                        | Cloud lock-in                        |
| Nessie        | Git-like branching, REST                    | No built-in RBAC                     |
| Polaris       | Apache TLP (Feb 2026), RBAC, credential vending | JVM service, bigger footprint  |
| Lakekeeper    | Rust, REST spec compliant, lightweight      | Younger ecosystem                    |
| Unity Catalog | Cross-format, AI ready                      | Tied to Databricks ecosystem         |

## Decision

Use **Lakekeeper** for local + on-prem dev. It is REST-spec compliant (so Spark, Trino,
Flink, DuckDB all work), it has a tiny memory footprint, and migrating to Polaris or
Unity later is a config change because every engine reads via the standard REST API.

## Consequences

- + Cheap local stack, single binary.
- + REST spec means swap-out is realistic.
- − Smaller community than Polaris/Nessie; watch the release cadence.
- − Need to roll our own audit pipeline if/when we add RBAC.

## Revisit when

Multi-team RBAC becomes a hard requirement, or we move to managed cloud (then evaluate
Polaris managed services or Unity Catalog).
