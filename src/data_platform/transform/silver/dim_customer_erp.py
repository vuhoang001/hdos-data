"""Silver: build dim_customer_erp from bronze ERP export.

Pattern: dedupe theo `cid` lấy bản ghi mới nhất theo `_ingest_ts`.
(Bronze là append-only nên cùng 1 customer có thể xuất hiện nhiều lần.)
"""

# Cleaning helpers (xử lý CRLF, trim, normalize upper) — tránh tái phát bug `F\r`.
from data_platform.common.cleaning import clean_text, normalize_upper
# Helper MERGE INTO Iceberg (upsert idempotent theo key).
from data_platform.common.io import merge_into_iceberg
# Logger structured của team — log ra dạng key=value để dễ parse ở observability stack.
from data_platform.common.logging import get_logger
# Helper khởi tạo SparkSession đã config sẵn Iceberg catalog (`lakehouse`).
from data_platform.common.spark import build_spark
# Column dùng cho type hint của transform helpers.
from pyspark.sql import Column, Window
# functions as F: convention chung của PySpark, gọi F.col / F.when / F.current_timestamp...
from pyspark.sql import functions as F

log = get_logger(__name__)

# Birth year tối thiểu được coi là hợp lệ. Năm < 1900 -> nhiều khả năng noise / typo.
MIN_BIRTH_YEAR = 1900


def transform_gender(col: Column) -> Column:
    """Map raw gender -> {Female, Male, <unknown>}.

    Xử lý CRLF/whitespace/case mix. Hàm pure (chỉ phụ thuộc Column) để unit test
    không cần spin Iceberg/MinIO.
    """
    upper = normalize_upper(col)
    return (
        F.when(upper.isin("F", "FEMALE"), F.lit("Female"))
        .when(upper.isin("M", "MALE"), F.lit("Male"))
        .otherwise(F.lit("<unknown>"))
    )


def validate_birth_date(col: Column) -> Column:
    """Parse `yyyy-MM-dd` và NULL hoá các giá trị invalid (tương lai / < MIN_BIRTH_YEAR / parse fail)."""
    parsed = F.to_date(clean_text(col), "yyyy-MM-dd")
    return F.when(
        parsed.isNotNull()
        & (parsed < F.current_date())
        & (F.year(parsed) >= MIN_BIRTH_YEAR),
        parsed,
    ).otherwise(F.lit(None).cast("date"))

# FQN dạng <catalog>.<schema>.<table>.
# - lakehouse: tên Iceberg catalog config trong build_spark.
# - bronze.erp_customer_extra: bảng raw đã ingest từ ERP (append-only).
# - silver.dim_customer_erp:   bảng đích sau khi clean + dedupe.
SOURCE = "lakehouse.bronze.erp_customer_extra"
TARGET = "lakehouse.silver.dim_customer_erp"

def run() -> None:
    # App name "silver.dim_customer_erp" sẽ hiện trên Spark UI -> dễ trace job.
    spark = build_spark("silver.dim_customer_erp")
    log.info("transform.start", source=SOURCE, target=TARGET)

    # Đọc bảng Iceberg bằng tên (không cần path). Spark trả về DataFrame lazy.
    src = spark.read.table(SOURCE)

    # ---- Dedupe: giữ bản ghi mới nhất cho mỗi `cid` ----
    # Pattern chuẩn "latest record per key":
    #   1. partitionBy(key) + orderBy(timestamp DESC) -> đánh số trong từng nhóm.
    #   2. row_number() = 1 chính là bản ghi mới nhất.
    #   3. drop cột phụ `_rn` để schema sạch.
    # Lưu ý: dùng row_number (không phải rank/dense_rank) để chắc chắn mỗi cid còn
    # đúng 1 dòng, kể cả khi có 2 bản ghi cùng `_ingest_ts` (tie-break vẫn unique).
    latest = (
        src.withColumn("_rn", F
                       .row_number()
                       .over(Window.partitionBy("cid")
                             .orderBy(F.col("_ingest_ts")
                                      .desc()
                                      )
                             )
                       )
        .where("_rn = 1")
        .drop("_rn")
    )

    # ---- Clean + type cast ----
    # Pure helper -> tách ra để test được mà không cần Iceberg.
    cleaned = (
        latest
        # cid: bỏ ký tự `-` (chuẩn hoá business key cho khớp với CRM).
        .withColumn("cid", F.regexp_replace(F.col("cid"), "-", ""))
        # bdate: string raw -> date có validate (NULL nếu fail/tương lai/quá cũ).
        .withColumn("bdate", validate_birth_date(F.col("bdate")))
        # gen: chuẩn hoá CRLF + map về 3 giá trị Female | Male | <unknown>.
        .withColumn("gen", transform_gender(F.col("gen")))
        # Audit timestamp.
        .withColumn("_dwh_update_ts", F.current_timestamp())
        # Chỉ giữ cột schema silver — tránh leak cột bronze (_ingest_ts) xuống silver.
        .select("cid", "bdate", "gen", "_dwh_update_ts")
        # Loại row không có business key (MERGE NULL key = false mãi -> mãi INSERT duplicate).
        .where(F.col("cid").isNotNull())
    )

    # MERGE INTO target theo key `cid`:
    #   - Khớp cid -> UPDATE các cột trong update_cols.
    #   - Không khớp -> INSERT (keys + update_cols).
    merge_into_iceberg(
        spark,
        target=TARGET,
        source=cleaned,
        keys=["cid"],
        update_cols=["bdate", "gen", "_dwh_update_ts"],
    )
    log.info("transform.done")


if __name__ == "__main__":
    run()
