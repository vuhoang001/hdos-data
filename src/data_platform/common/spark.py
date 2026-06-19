"""Spark session factory — Iceberg + S3/MinIO config baked in."""

from __future__ import annotations

from pyspark.sql import SparkSession

from data_platform.common.config import settings


def build_spark(app_name: str | None = None) -> SparkSession:
    """Return a SparkSession configured for the lakehouse.

    All Iceberg / S3 config also lives in spark-defaults.conf inside the cluster;
    setting it here too lets the same code run in a plain pip-installed PySpark
    (used by integration tests).
    """
    name = app_name or settings.app_name
    return (
        SparkSession.builder.appName(name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", settings.catalog_url)
        .config("spark.sql.catalog.lakehouse.warehouse", settings.catalog_warehouse)
        .config(
            "spark.sql.catalog.lakehouse.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config("spark.sql.catalog.lakehouse.s3.endpoint", settings.minio_endpoint)
        .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
        .config("spark.sql.catalog.lakehouse.s3.access-key-id", settings.minio_root_user)
        .config("spark.sql.catalog.lakehouse.s3.secret-access-key", settings.minio_root_password)
        .config("spark.sql.defaultCatalog", "lakehouse")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
