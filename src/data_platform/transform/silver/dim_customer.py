"""Silver: build dim_customer from bronze.

Cleans the well-known CRLF gremlin in CRM exports, normalizes gender / country,
deduplicates by latest ingest, and upserts via Iceberg MERGE.
"""

from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F

from data_platform.common.cleaning import clean_text, normalize_upper
from data_platform.common.io import merge_into_iceberg
from data_platform.common.logging import get_logger
from data_platform.common.spark import build_spark

log = get_logger(__name__)

SOURCE = "lakehouse.bronze.crm_customer"
TARGET = "lakehouse.silver.dim_customer"


def run() -> None:
    spark = build_spark("silver.dim_customer")
    log.info("transform.start", source=SOURCE, target=TARGET)

    src = spark.read.table(SOURCE)

    latest = (
        src.withColumn("_rn", F.row_number().over(Window.partitionBy("cid").orderBy(F.col("_ingest_ts").desc())))
        .where("_rn = 1")
        .drop("_rn")
    )

    cleaned = (
        latest.withColumn("cid", F.regexp_replace(F.col("cid"), "-", ""))
        .withColumn("first_name", clean_text(F.col("first_name")))
        .withColumn("last_name", clean_text(F.col("last_name")))
        .withColumn(
            "gender",
            F.when(normalize_upper(F.col("gender")).isin("F", "FEMALE"), "Female")
            .when(normalize_upper(F.col("gender")).isin("M", "MALE"), "Male")
            .otherwise("<unknown>"),
        )
        .withColumn(
            "country",
            F.when(normalize_upper(F.col("country")) == "DE", "Germany")
            .when(normalize_upper(F.col("country")).isin("US", "USA"), "United States")
            .when(normalize_upper(F.col("country")) == "AUSTRALIA", "Australia")
            .when(clean_text(F.col("country")).isNull(), "<unknown>")
            .otherwise(clean_text(F.col("country"))),
        )
        .withColumn("_dwh_update_ts", F.current_timestamp())
    )

    merge_into_iceberg(
        spark,
        target=TARGET,
        source=cleaned,
        keys=["cid"],
        update_cols=["first_name", "last_name", "gender", "country", "_dwh_update_ts"],
    )
    log.info("transform.done")


if __name__ == "__main__":
    run()
