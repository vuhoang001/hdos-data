"""Weekly Iceberg maintenance — file compaction + snapshot expiration + orphan cleanup.

Small files and unbounded snapshot history are the two ways an Iceberg
lakehouse gets sad over time. This DAG keeps them in check.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
import airflow.providers.apache.spark.operators.spark_submit

TABLES = [
    "lakehouse.bronze.crm_customer",
    "lakehouse.silver.dim_customer",
    "lakehouse.gold.fct_sales",
]

with DAG(
    dag_id="ops.iceberg_maintenance",
    description="Weekly compaction + expire snapshots + remove orphans on every Iceberg table.",
    schedule="0 4 * * 0",  # Sunday 04:00
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"owner": "data-platform", "retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["ops", "maintenance"],
) as dag:
    for table in TABLES:
        airflow.providers.apache.spark.operators.spark_submit.SparkSubmitOperator(
            task_id=f"maintain__{table.replace('.', '_')}",
            conn_id="spark_default",
            application="/opt/app/src/data_platform/cli.py",
            application_args=["run", f"ops.maintenance:{table}"],
            name=f"maintenance:{table}",
        )
