"""Unit tests for the pure transform helpers in silver.dim_customer_erp.

We test the helpers, not the full Spark job — that keeps the test fast and
prevents the same kind of regressions we already hit in the SQL warehouse
(CRLF surviving TRIM, gender falling through to '<unknown>' for 'F').
"""

from __future__ import annotations

import datetime as dt

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from data_platform.transform.silver.dim_customer_erp import (
    transform_gender,
    validate_birth_date,
)

# Schema rõ ràng để Spark không infer NullType khi value duy nhất là None.
_GEN_SCHEMA = StructType([StructField("gen", StringType(), True)])
_BDATE_SCHEMA = StructType([StructField("bdate", StringType(), True)])


# ---------- gender ----------


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("F", "Female"),
        ("f", "Female"),
        ("Female", "Female"),
        ("FEMALE\r", "Female"),       # the CRLF gremlin
        ("  female  ", "Female"),
        ("M", "Male"),
        ("Male\n", "Male"),
        ("Other", "<unknown>"),
        ("", "<unknown>"),
        (None, "<unknown>"),
    ],
)
def test_transform_gender(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], schema=_GEN_SCHEMA)
    out = df.select(transform_gender(F.col("gen")).alias("g")).first()
    assert out.g == expected


# ---------- birth_date ----------


@pytest.fixture
def today_iso():
    return dt.date.today().isoformat()


def _bd(spark, raw):
    df = spark.createDataFrame([(raw,)], schema=_BDATE_SCHEMA)
    return df.select(validate_birth_date(F.col("bdate")).alias("d")).first().d


def test_birth_date_valid(spark):
    assert _bd(spark, "1985-03-12") == dt.date(1985, 3, 12)


def test_birth_date_future_is_nulled(spark):
    assert _bd(spark, "2099-12-31") is None


def test_birth_date_before_1900_is_nulled(spark):
    assert _bd(spark, "1850-05-05") is None


def test_birth_date_unparseable_is_nulled(spark):
    assert _bd(spark, "not-a-date") is None


def test_birth_date_empty_is_nulled(spark):
    assert _bd(spark, "") is None


def test_birth_date_null_is_nulled(spark):
    assert _bd(spark, None) is None


def test_birth_date_with_whitespace_is_parsed(spark):
    # clean_text inside validate_birth_date should strip the CRLF before parsing.
    assert _bd(spark, " 1990-01-01\r") == dt.date(1990, 1, 1)
