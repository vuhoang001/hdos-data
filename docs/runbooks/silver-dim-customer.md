# Runbook — `silver.dim_customer`

## What this DAG does

Reads `bronze.crm_customer`, cleans CRLF/tab gremlins, normalizes gender + country,
deduplicates by latest `_ingest_ts`, and MERGEs into `silver.dim_customer`.

## Owner

`data-platform` team. Pager: `#data-platform-oncall` (Slack).

## SLA

Refreshed by 04:00 UTC daily. Stale > 24h → P3 incident.

## Most common failures

### 1. `bronze.crm_customer` is empty

- **Symptom**: Spark job logs `rows=0`.
- **Cause**: Upstream `bronze.ingest_crm_customer` failed or no CSV landed today.
- **Fix**: Check `bronze.ingest_crm_customer` logs first. Re-run that DAG → this DAG
  will be re-triggered by the sensor.

### 2. DQ check `gender is one of allowed values` fails

- **Symptom**: Soda reports an unknown gender value in silver.
- **Cause**: Source system added a new gender code we don't map.
- **Fix**: Inspect `select distinct gender, count(*) from bronze.crm_customer group by 1`.
  Either map the new code in `src/data_platform/transform/silver/dim_customer.py`
  or have it fall through to `<unknown>` deliberately. Ship a PR + ADR if it's a
  business decision.

### 3. MERGE concurrent commit failure

- **Symptom**: `CommitFailedException` in Spark logs.
- **Cause**: Two writers committed to the same Iceberg snapshot.
- **Fix**: Iceberg retries automatically up to `commit.retry.num-retries`. If it still
  fails, check whether another DAG (e.g. ad-hoc backfill) is writing to the same table.
  Serialize with an Airflow `pool`.

## How to backfill

```bash
docker compose exec airflow-scheduler airflow dags backfill \
    silver.dim_customer --start-date 2026-06-01 --end-date 2026-06-19
```

The Spark job is idempotent (MERGE on `cid`), so re-running over the same range is safe.
