"""Guards the exact bug that bit us in bronze: CRLF/tab survive a naive TRIM."""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from data_platform.common.cleaning import clean_text, normalize_upper


@pytest.fixture
def df(spark):
    return spark.createDataFrame(
        [
            ("F",),
            ("F\r",),
            (" Female ",),
            ("\tMale\n",),
            ("",),
            (None,),
        ],
        ["raw"],
    )


def test_clean_text_strips_crlf_tab(df):
    out = df.select(clean_text(F.col("raw")).alias("clean")).collect()
    assert [r.clean for r in out] == ["F", "F", "Female", "Male", None, None]


def test_normalize_upper_uppercases_after_clean(df):
    out = df.select(normalize_upper(F.col("raw")).alias("clean")).collect()
    assert [r.clean for r in out] == ["F", "F", "FEMALE", "MALE", None, None]
