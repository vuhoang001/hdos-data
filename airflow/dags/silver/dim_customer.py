from _factories.spark_job import build_spark_job_dag

dag = build_spark_job_dag(
    job="silver.dim_customer",
    schedule="0 3 * * *",
    upstream_dag_ids=["bronze.ingest_crm_customer"],
    tags=["crm", "dim"],
)
