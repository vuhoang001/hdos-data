"""Reusable DAG factory for `python -m data_platform.cli run <job>` jobs.

Why a factory? With 50+ jobs you don't want 50 copies of the same 30-line DAG.
Each layer/job gets a one-line registration:

    dag = build_spark_job_dag(
        job="silver.dim_customer",
        schedule="@daily",
        upstream_dag_ids=["bronze.ingest_crm_customer"],
    )
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Sequence

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.external_task import ExternalTaskSensor

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def build_spark_job_dag(
    *,
    job: str,
    schedule: str,
    upstream_dag_ids: Sequence[str] = (),
    start_date: datetime = datetime(2026, 1, 1),
    tags: Sequence[str] | None = None,
) -> DAG:
    layer, name = job.split(".", 1)
    dag_id = f"{layer}.{name}"
    tags_ = list(tags or []) + [layer]

    with DAG(
        dag_id=dag_id,
        description=f"Spark job: {job}",
        schedule=schedule,
        start_date=start_date,
        catchup=False,
        default_args=DEFAULT_ARGS,
        tags=tags_,
        max_active_runs=1,
    ) as dag:
        wait_for = [
            ExternalTaskSensor(
                task_id=f"wait_for_{up.replace('.', '_')}",
                external_dag_id=up,
                allowed_states=["success"],
                mode="reschedule",
                poke_interval=60,
                timeout=60 * 60 * 6,
            )
            for up in upstream_dag_ids
        ]

        run = SparkSubmitOperator(
            task_id="run",
            conn_id="spark_default",
            application="/opt/app/src/data_platform/cli.py",
            application_args=["run", job],
            name=job,
            verbose=True,
            conf={
                "spark.master": "spark://spark-master:7077",
            },
        )

        # TODO: add Soda data-quality task once contracts/ DQ is wired in.
        for w in wait_for:
            w >> run

    return dag
