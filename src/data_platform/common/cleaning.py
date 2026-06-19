"""Reusable string cleaning helpers.

`clean_text` strips the Windows CRLF and tab characters that survive a naive `TRIM`
(the exact bug the bronze CSVs in this project tend to ship with).
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def clean_text(col: Column) -> Column:
    """Trim + remove CR/LF/TAB from a text column. Returns NULL if result is empty."""
    cleaned = F.trim(F.translate(col, "\r\n\t", "   "))
    return F.when(cleaned == "", None).otherwise(cleaned)


def normalize_upper(col: Column) -> Column:
    return F.upper(clean_text(col))
