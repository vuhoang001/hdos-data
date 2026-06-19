"""End-to-end integration test for silver.dim_customer.

Requires the stack to be up (`make up && make bootstrap && make seed`).
Runs the actual job and asserts post-conditions on the Iceberg silver table.
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.integration


def test_silver_dim_customer_roundtrip():
    from data_platform.common.spark import build_spark
    from data_platform.transform.silver import dim_customer

    dim_customer.run()

    spark = build_spark("test.silver.dim_customer")
    df = spark.read.table("lakehouse.silver.dim_customer")

    # Cardinality
    assert df.count() > 0

    # Allowed gender values
    genders = {r.gender for r in df.select("gender").distinct().collect()}
    assert genders <= {"Female", "Male", "<unknown>"}, f"unexpected: {genders}"

    # cid is unique
    distinct_cids = df.select("cid").distinct().count()
    assert distinct_cids == df.count()
