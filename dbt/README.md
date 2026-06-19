# dbt — gold layer

dbt-spark project that turns silver (Spark-managed Iceberg) into gold marts.

- `models/staging/` → views over silver. Stable interface; mart models depend on these, never on raw silver.
- `models/intermediate/` → ephemeral CTEs, joins, calculations.
- `models/marts/<domain>/` → incremental Iceberg tables, partitioned, merge-on-key.

Run with:

```bash
make dbt-run
```
