"""I/O helpers — read CSV from the landing bucket, write to Iceberg."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from data_platform.common.config import settings


def s3a(path: str) -> str:
    """Translate `s3://bucket/key` to `s3a://bucket/key` for Hadoop S3A clients."""
    return path.replace("s3://", "s3a://", 1)


def read_landing_csv(spark: SparkSession, key: str, *, header: bool = True) -> DataFrame:
    path = s3a(f"s3://{settings.landing_bucket}/{key.lstrip('/')}")
    return spark.read.option("header", str(header).lower()).option("inferSchema", "false").csv(path)


def merge_into_iceberg(
    spark: SparkSession,
    *,
    target: str,
    source: DataFrame,
    keys: list[str],
    update_cols: list[str],
) -> None:
    """Idempotent upsert into an Iceberg table via MERGE INTO."""
    source.createOrReplaceTempView("_source")
    on_clause = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    set_clause = ", ".join(f"{c} = s.{c}" for c in update_cols)
    insert_cols = ", ".join(keys + update_cols)
    insert_vals = ", ".join(f"s.{c}" for c in keys + update_cols)
    spark.sql(
        f"""
        MERGE INTO {target} t
        USING _source s ON {on_clause}
        WHEN MATCHED THEN UPDATE SET {set_clause}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """
    )
