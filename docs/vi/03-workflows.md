# 03 — Quy trình công việc hằng ngày

Đây là cẩm nang "khi cần làm X thì sửa file nào, theo thứ tự nào".

---

## Workflow 1 — Thêm một dataset mới end-to-end

**Tình huống**: bạn muốn ingest file `loc_a101.csv` từ source ERP, làm sạch country, đưa vào silver.

### Bước 1. Đặt CSV mẫu vào `datasets/source_erp/loc_a101.csv`

```csv
cid,cntry
AW0001-001,US
AW0002,Germany
AW0003-002,Australia
```

### Bước 2. Viết spec table bronze

Tạo `catalog/tables/bronze/erp_location.yaml`:

```yaml
name: bronze.erp_location
description: Raw ERP location export.
owner: data-platform
sla:
  freshness: 24h
schema:
  - { name: cid,         type: string,    required: false }
  - { name: cntry,       type: string,    required: false }
  - { name: _ingest_ts,  type: timestamp, required: true }
partition_spec:
  - { field: _ingest_ts, transform: day }
table_properties:
  write.format.default: parquet
  format-version: "2"
```

### Bước 3. Viết spec table silver

Tạo `catalog/tables/silver/dim_location.yaml`:

```yaml
name: silver.dim_location
description: Cleaned location dimension. Upsert by cid.
owner: data-platform
sla: { freshness: 24h }
schema:
  - { name: cid,            type: string,    required: true }
  - { name: country,        type: string,    required: true }
  - { name: _dwh_update_ts, type: timestamp, required: true }
partition_spec: []
sort_order:
  - { field: cid, direction: asc }
table_properties:
  format-version: "2"
  write.merge.mode: copy-on-write
```

### Bước 4. Viết DQ contract cho silver

Tạo `contracts/silver/dim_location.yml`:

```yaml
checks for silver.dim_location:
  - row_count > 0
  - duplicate_count(cid) = 0
  - missing_count(cid) = 0
  - missing_count(country) = 0
```

### Bước 5. Viết Spark job bronze

Tạo `src/data_platform/transform/bronze/ingest_erp_location.py`:

```python
from datetime import datetime, timezone
from pyspark.sql import functions as F
from data_platform.common.io import read_landing_csv
from data_platform.common.logging import get_logger
from data_platform.common.spark import build_spark

log = get_logger(__name__)
TARGET = "lakehouse.bronze.erp_location"
SOURCE_KEY = "source_erp/loc_a101.csv"


def run() -> None:
    spark = build_spark("bronze.ingest_erp_location")
    raw = read_landing_csv(spark, SOURCE_KEY)
    raw.withColumn("_ingest_ts", F.lit(datetime.now(timezone.utc))) \
       .writeTo(TARGET).append()
    log.info("ingest.done", target=TARGET)


if __name__ == "__main__":
    run()
```

### Bước 6. Viết Spark job silver

Tạo `src/data_platform/transform/silver/dim_location.py`:

```python
from pyspark.sql import Window
from pyspark.sql import functions as F
from data_platform.common.cleaning import clean_text, normalize_upper
from data_platform.common.io import merge_into_iceberg
from data_platform.common.logging import get_logger
from data_platform.common.spark import build_spark

log = get_logger(__name__)
SOURCE = "lakehouse.bronze.erp_location"
TARGET = "lakehouse.silver.dim_location"


def run() -> None:
    spark = build_spark("silver.dim_location")
    src = spark.read.table(SOURCE)

    latest = (
        src.withColumn("_rn", F.row_number().over(
            Window.partitionBy("cid").orderBy(F.col("_ingest_ts").desc())))
        .where("_rn = 1").drop("_rn"))

    cleaned = (
        latest
        .withColumn("cid", F.regexp_replace(F.col("cid"), "-", ""))
        .withColumn("country",
            F.when(normalize_upper(F.col("cntry")) == "DE", "Germany")
             .when(normalize_upper(F.col("cntry")).isin("US", "USA"), "United States")
             .when(normalize_upper(F.col("cntry")) == "AUSTRALIA", "Australia")
             .when(clean_text(F.col("cntry")).isNull(), "<unknown>")
             .otherwise(clean_text(F.col("cntry"))))
        .withColumn("_dwh_update_ts", F.current_timestamp())
        .select("cid", "country", "_dwh_update_ts"))

    merge_into_iceberg(spark, target=TARGET, source=cleaned,
                      keys=["cid"], update_cols=["country", "_dwh_update_ts"])
    log.info("transform.done")


if __name__ == "__main__":
    run()
```

### Bước 7. Viết DAG bronze + silver

`airflow/dags/bronze/ingest_erp_location.py`:
```python
from _factories.spark_job import build_spark_job_dag

dag = build_spark_job_dag(
    job="bronze.ingest_erp_location",
    schedule="0 2 * * *",
    tags=["erp"],
)
```

`airflow/dags/silver/dim_location.py`:
```python
from _factories.spark_job import build_spark_job_dag

dag = build_spark_job_dag(
    job="silver.dim_location",
    schedule="0 3 * * *",
    upstream_dag_ids=["bronze.ingest_erp_location"],
    tags=["erp", "dim"],
)
```

### Bước 8. Viết unit test

Tạo `tests/unit/test_dim_location.py`:

```python
import pytest
from pyspark.sql import functions as F
from data_platform.common.cleaning import normalize_upper


@pytest.mark.parametrize("raw,expected", [
    ("US",       "US"),
    ("us\r",     "US"),
    (" USA ",    "USA"),
    ("Germany\n", "GERMANY"),
])
def test_country_normalization(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], ["cntry"])
    out = df.select(normalize_upper(F.col("cntry")).alias("c")).first().c
    assert out == expected
```

### Bước 9. Chạy thử

```bash
make seed              # CSV mới được upload
make test              # unit test pass
python -m data_platform.cli run bronze.ingest_erp_location
python -m data_platform.cli run silver.dim_location
make dq                # nếu đã setup Soda
```

### Bước 10. PR

Một PR gọn nên có:
- 2 file YAML (catalog)
- 1 file YAML (contract)
- 2 file Python (bronze + silver job)
- 2 file Python (DAG)
- 1 file test
- 1 dòng cập nhật `docs/runbooks/silver-dim-location.md` (template runbook)

CI sẽ chạy ruff + mypy + pytest. Merge khi xanh.

---

## Workflow 2 — Thay đổi schema một table đã có

**Tình huống**: thêm cột `email` vào `silver.dim_customer`.

### Bước 1. Cập nhật `catalog/tables/silver/dim_customer.yaml`

Thêm:
```yaml
  - { name: email, type: string, required: false }
```

### Bước 2. ALTER TABLE Iceberg

Ưu tiên thêm cột — *nullable, additive change* — Iceberg cho phép không rewrite data:

```bash
docker compose exec spark-master spark-sql \
  -e "ALTER TABLE lakehouse.silver.dim_customer ADD COLUMNS (email STRING)"
```

(Snapshot cũ vẫn đọc được, cột email = NULL cho row cũ.)

### Bước 3. Cập nhật code silver

Trong `transform/silver/dim_customer.py`:
- Thêm `email = clean_text(F.col("email"))` vào `cleaned`.
- Thêm `"email"` vào `update_cols` của `merge_into_iceberg`.

### Bước 4. Cập nhật contract + test

Trong `contracts/silver/dim_customer.yml`:
```yaml
  - invalid_count(email) = 0:
      name: email format valid
      valid format: email
```

### Bước 5. Re-run silver

Job idempotent → chạy lại là cột mới được fill cho mọi row.

### Khi nào cần ADR

- Đổi kiểu cột (string → int) → ADR.
- Xoá cột → ADR + warning consumer.
- Đổi business key → ADR + migration plan.

---

## Workflow 3 — Query data bằng Trino

Trino có CLI sẵn trong container:

```bash
docker compose exec trino trino --server localhost:8080 \
  --catalog iceberg --schema silver
```

```sql
-- liệt kê table
SHOW TABLES;

-- xem schema
DESCRIBE dim_customer;

-- query bình thường
SELECT gender, COUNT(*) FROM dim_customer GROUP BY gender;

-- time travel: xem table 7 ngày trước
SELECT * FROM dim_customer FOR VERSION AS OF <snapshot_id>;

-- list snapshot
SELECT * FROM "dim_customer$snapshots";

-- list file thật
SELECT * FROM "dim_customer$files";
```

Cũng có thể nối Superset/Metabase/DBeaver vào Trino bằng JDBC `jdbc:trino://localhost:8082/iceberg`.

---

## Workflow 4 — Debug khi DAG fail

1. **Airflow UI → DAG → Task → Logs**. Xem error stack thật.
2. Nếu lỗi ở Spark → bấm vào URL Spark app trong log → vào Spark UI xem stage nào fail.
3. Nếu nghi data → query `bronze.<table>` xem input.
4. Mở runbook tương ứng trong `docs/runbooks/`.
5. Sửa code → push → Airflow tự pick lên (DAG file được mount).
6. Trong UI: chọn task fail → Clear → task chạy lại.

---

## Workflow 5 — Backfill

Bạn sửa logic silver hôm nay. Muốn áp dụng cho data 1 tháng qua:

```bash
docker compose exec airflow-scheduler airflow dags backfill \
  silver.dim_customer \
  --start-date 2026-05-19 --end-date 2026-06-19
```

Job idempotent (MERGE) → an toàn.

Nếu cần "build lại từ đầu":

```sql
-- trong Spark SQL
TRUNCATE TABLE lakehouse.silver.dim_customer;
```

Rồi backfill. Bronze vẫn còn nguyên — nguồn để rebuild.

---

## Workflow 6 — Thêm thư viện Python mới

Sửa `pyproject.toml`:

```toml
dependencies = [
    ...
    "pandas>=2.0",
]
```

Rồi:

```bash
uv sync
```

Trong container Airflow: vì image dùng `_PIP_ADDITIONAL_REQUIREMENTS`, có thể thêm vào `compose.yml`. Bền hơn là build image riêng (sẽ làm sau khi production).

---

## Workflow 7 — Format + Lint trước khi commit

Pre-commit tự chạy. Manual:

```bash
make fmt          # ruff format + ruff --fix
make lint         # ruff + mypy
make test         # unit tests
```

CI sẽ làm y như vậy. Đừng push code đỏ.

---

## Workflow 8 — Khi thêm secret / credential

**KHÔNG bao giờ** commit secret. Cách đúng:

1. Thêm key vào `.env.example` (giá trị giả).
2. Thêm vào `.env` thật (đã gitignore) của riêng bạn.
3. Đọc qua `pydantic-settings` trong `src/data_platform/common/config.py`.
4. Production: dùng Vault / k8s secret → mount vào env var.

---

## Workflow 9 — Iceberg maintenance (định kỳ tự động)

DAG `ops.iceberg_maintenance` chạy Chủ Nhật 4h sáng:
- `rewriteDataFiles` (compact small files → 256MB).
- `expireSnapshots` (giữ 14 ngày, xoá cũ hơn).
- `removeOrphanFiles` (xoá file mồ côi).

Bạn không cần làm gì. Khi thêm table mới → thêm vào list `TABLES` trong `airflow/dags/ops/compaction.py`.

---

## Bảng tra nhanh

| Tình huống | Sửa file nào |
|---|---|
| Thêm table bronze | `catalog/tables/bronze/*.yaml` + `src/data_platform/transform/bronze/*.py` + `airflow/dags/bronze/*.py` |
| Thêm table silver | Như trên, layer silver |
| Thêm mart gold | `dbt/models/marts/<domain>/*.sql` + `schema.yml` |
| Thêm DQ check | `contracts/<layer>/<table>.yml` |
| Sửa schedule | DAG file tương ứng (cron string) |
| Thêm shared util | `src/data_platform/common/*.py` + test |
| Sửa cấu hình Spark | `infra/docker-compose/init/spark/conf/spark-defaults.conf` |
| Thêm service mới | `infra/docker-compose/compose.yml` |
| Đổi behavior tất cả DAG | `airflow/dags/_factories/spark_job.py` |

Đọc tiếp [04-troubleshooting.md](04-troubleshooting.md) cho các lỗi phổ biến.
