
from _factories.spark_job import build_spark_job_dag

dag = build_spark_job_dag(
    job="silver.dim_customer_extra",
    schedule="0 3 * * *",
    upstream_dag_ids=["bronze.ingest_erp_customer_extra"],
    tags=["erp", "dim"],
)
