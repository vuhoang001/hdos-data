# catalog/

Iceberg table definitions, version-controlled.

- `namespaces.yaml` — namespaces (= "schemas" in DW terms).
- `tables/<layer>/<name>.yaml` — one file per table with schema, partition spec, sort order, properties.

`scripts/sync_catalog.py` (TODO) reads these files and applies CREATE/ALTER against the REST catalog. For now the Spark jobs create tables on first write via `writeTo(...).create()` — see ADR-0002.

**Rule**: schema changes go through PR. Bronze accepts additive changes; silver/gold need an ADR.
