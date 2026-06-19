"""Bronze: land the raw CRM customer CSV as an Iceberg append-only table.

Bronze tables are intentionally minimal: typed columns, an ingest timestamp,
no business cleaning. All transformations belong in silver.
"""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import functions as F

from data_platform.common.io import read_landing_csv
from data_platform.common.logging import get_logger
from data_platform.common.spark import build_spark

log = get_logger(__name__)

TARGET = "lakehouse.bronze.crm_customer"
SOURCE_KEY = "source_crm/cust_info.csv"


def run() -> None:
    spark = build_spark("bronze.ingest_crm_customer")
    log.info("ingest.start", target=TARGET, source=SOURCE_KEY)

    raw = read_landing_csv(spark, SOURCE_KEY)
    enriched = raw.withColumn("_ingest_ts", F.lit(datetime.now(UTC)))

    enriched.write.format("iceberg").mode("append").saveAsTable(TARGET)
    log.info("ingest.done", rows=enriched.count())


if __name__ == "__main__":
    run()
