"""Bronze: land the raw ERP cust_az12 CSV (birthdate + gender) as Iceberg append-only.

Bronze rules: keep raw, no cleaning, only add `_ingest_ts`. Silver does the work.
"""

from __future__ import annotations

from pyspark.sql import functions as F

from data_platform.common.io import read_landing_csv
from data_platform.common.logging import get_logger
from data_platform.common.spark import build_spark

log = get_logger(__name__)

TARGET = "lakehouse.bronze.erp_customer_extra"
SOURCE_KEY = "source_erp/cust_az12.csv"


def run() -> None:
    spark = build_spark("bronze.ingest_erp_customer_extra")
    log.info("ingest.start", target=TARGET, source=SOURCE_KEY)

    raw = read_landing_csv(spark, SOURCE_KEY)
    enriched = raw.withColumn("_ingest_ts", F.current_timestamp())

    # V1 API: tự tạo table nếu chưa có, append nếu đã có. writeTo(...).append() yêu cầu
    # table phải tồn tại sẵn — không hợp với pattern create-on-first-write của bronze.
    enriched.write.format("iceberg").mode("append").saveAsTable(TARGET)
    log.info("ingest.done", rows=enriched.count())


if __name__ == "__main__":
    run()
