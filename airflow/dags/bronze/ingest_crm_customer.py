from _factories.spark_job import build_spark_job_dag

dag = build_spark_job_dag(
    job="bronze.ingest_crm_customer",
    schedule="0 2 * * *",
    tags=["crm"],
)
