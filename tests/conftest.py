"""Shared pytest fixtures."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Lightweight local Spark — no Iceberg, no S3. Use for unit tests only."""
    return (
        SparkSession.builder.appName("data-platform-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
