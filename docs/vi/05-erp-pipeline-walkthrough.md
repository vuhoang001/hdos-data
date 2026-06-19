# 05 — Case study: pipeline ERP `cust_az12` → `silver.dim_customer_erp`

Đây là **walkthrough chi tiết** một pipeline thật được build trong repo này. Đọc xong bạn sẽ:

1. Biết chính xác 10 file nào tạo nên 1 pipeline end-to-end.
2. Hiểu vì sao mỗi file tồn tại (không phải mỗi cái nó chứa gì).
3. Có template để clone pipeline mới chỉ trong 30 phút.

> Mục tiêu pipeline: ingest `datasets/source_erp/cust_az12.csv` → `bronze.erp_customer_extra` (raw) → `silver.dim_customer_erp` (sạch, parse date, normalize gender, MERGE upsert).

---

## 1. Bản đồ 10 file

```
┌─────────────────────────────────────────────────────────────────────────┐
│ datasets/source_erp/cust_az12.csv          ── CSV mẫu (edge cases)      │
│                                                                          │
│ catalog/tables/bronze/erp_customer_extra.yaml   ── spec table bronze     │
│ catalog/tables/silver/dim_customer_erp.yaml     ── spec table silver     │
│                                                                          │
│ src/data_platform/transform/                                             │
│   bronze/ingest_erp_customer_extra.py       ── job ingest raw            │
│   silver/dim_customer_erp.py                ── job clean + dedupe + MERGE│
│                                                                          │
│ airflow/dags/                                                            │
│   bronze/ingest_erp_customer_extra.py       ── DAG bronze (3 dòng)       │
│   silver/dim_customer_erp.py                ── DAG silver (3 dòng)       │
│                                                                          │
│ contracts/                                                               │
│   bronze/erp_customer_extra.yml             ── DQ check bronze           │
│   silver/dim_customer_erp.yml               ── DQ check silver           │
│                                                                          │
│ tests/unit/test_dim_customer_erp.py         ── 17 case test hàm pure     │
└─────────────────────────────────────────────────────────────────────────┘
```

**Quy ước đặt tên**:
- Bronze table: `<source_system>_<entity>` → `erp_customer_extra`.
- Silver table: `dim_<entity>_<source_qualifier>` cho dim, `fct_<event>` cho fact.
- Tên file job = tên table đích. Tên DAG = tên job.

---

## 2. Đi từng file

### 2.1. `datasets/source_erp/cust_az12.csv` — CSV mẫu

```csv
cid,bdate,gen
NAS00001,1985-03-12,F
NAS00002,1992-11-04,M
NAS00003,1978-07-21,Female
NAS00004,2001-06-15,
NAS00005,1965-12-30,Male
NAS00006,,F
NAS00007,1990-01-01,M
NAS00008,1850-05-05,F
NAS00009,2099-12-31,M
NAS00010,1995-08-19,
```

**Vì sao có 10 row mà không phải 3?** Vì cần đại diện đủ **edge case**:
- Row 1, 5, 7: happy path.
- Row 3: `gen` raw `"Female"` (chữ hoa đầu) — kiểm tra normalize có chạy.
- Row 4, 10: `gen` rỗng → silver phải ra `<unknown>`.
- Row 6: `bdate` rỗng → silver phải ra `NULL`.
- Row 8: `bdate = 1850-05-05` → validate phải reject (< 1900) → `NULL`.
- Row 9: `bdate = 2099-12-31` → validate phải reject (tương lai) → `NULL`.

**Bài học**: dataset mẫu càng "xấu" càng tốt. Nó là test data tự nhiên.

---

### 2.2. `catalog/tables/bronze/erp_customer_extra.yaml` — spec bronze

```yaml
name: bronze.erp_customer_extra
description: Raw landing of the ERP customer extra export. Append-only.
owner: data-platform
sla: { freshness: 24h }
schema:
  - { name: cid,         type: string,    required: false }
  - { name: bdate,       type: string,    required: false }
  - { name: gen,         type: string,    required: false }
  - { name: _ingest_ts,  type: timestamp, required: true  }
partition_spec:
  - { field: _ingest_ts, transform: day }
table_properties:
  write.format.default: parquet
  write.parquet.compression-codec: zstd
  format-version: "2"
```

**Quy tắc YAML bronze**:
- `type: string` cho mọi cột nguồn (kể cả `bdate` rõ ràng là date). Bronze giữ raw, không parse.
- `required: false` cho cột nguồn — bronze không reject row nào.
- `_ingest_ts: timestamp` luôn `required: true` (audit + freshness).
- Partition `day(_ingest_ts)` — query "data ngày X" rẻ.
- `format-version: "2"` — cho row-level delete (sau này có thể cần).
- Không có `sort_order` — bronze raw không sort.

---

### 2.3. `catalog/tables/silver/dim_customer_erp.yaml` — spec silver

```yaml
name: silver.dim_customer_erp
schema:
  - { name: cid,             type: string,    required: true  }   # ← key
  - { name: bdate,           type: date,      required: false }   # ← đã parse
  - { name: gen,             type: string,    required: true  }   # ← luôn fill
  - { name: _dwh_update_ts,  type: timestamp, required: true  }
partition_spec: []                          # ← dim nhỏ, không partition
sort_order:
  - { field: cid, direction: asc }
table_properties:
  format-version: "2"
  write.merge.mode: copy-on-write           # ← cho MERGE
```

**Khác bronze**:
- `bdate: date` — đã parse → đúng type → BI tính tuổi được.
- `gen: required: true` — silver luôn fill `<unknown>` cho invalid. NULL sẽ là code smell.
- `cid: required: true` — business key.
- `sort_order: cid` — sau khi compact, query `WHERE cid = ...` skip file rất nhiều.
- `write.merge.mode: copy-on-write` — dim nhỏ, ít update → rewrite cả file rẻ + đọc nhanh.

**Mẹo chọn `copy-on-write` vs `merge-on-read`**:
- Dim nhỏ + update lẻ tẻ → **copy-on-write** (đọc nhanh hơn).
- Fact lớn + update nhiều → **merge-on-read** (ghi nhanh hơn).

---

### 2.4. `src/data_platform/transform/bronze/ingest_erp_customer_extra.py`

```python
TARGET = "lakehouse.bronze.erp_customer_extra"
SOURCE_KEY = "source_erp/cust_az12.csv"

def run() -> None:
    spark = build_spark("bronze.ingest_erp_customer_extra")
    raw = read_landing_csv(spark, SOURCE_KEY)
    enriched = raw.withColumn("_ingest_ts", F.current_timestamp())
    enriched.writeTo(TARGET).append()
    log.info("ingest.done", rows=enriched.count())
```

**5 quan sát**:
1. **Constant TARGET + SOURCE_KEY ngoài hàm** → dễ test, dễ override.
2. **`build_spark(...)`** thay vì `SparkSession.builder` thủ công → tự động có Iceberg + MinIO config.
3. **`F.current_timestamp()`** đặt audit field. Có thể dùng `F.lit(datetime.now())` nhưng `current_timestamp()` nhất quán giữa các row.
4. **`writeTo(TARGET).append()`** — Iceberg API mới. Lần đầu tự `create()` theo schema DataFrame.
5. **`enriched.count()`** trong log — tiện debug nhưng *trigger thêm 1 lần đọc*. Với bronze nhỏ OK, với big data nên bỏ.

**Pattern này clone được**: đổi 2 dòng constant, xong.

---

### 2.5. `src/data_platform/transform/silver/dim_customer_erp.py` (file lớn nhất)

Cấu trúc:

```python
# 1. CONSTANTS
SOURCE = "lakehouse.bronze.erp_customer_extra"
TARGET = "lakehouse.silver.dim_customer_erp"
MIN_BIRTH_YEAR = 1900

# 2. PURE TRANSFORM HELPERS (testable)
def transform_gender(col: Column) -> Column: ...
def validate_birth_date(col: Column) -> Column: ...

# 3. run() — orchestrate
def run() -> None:
    spark = build_spark(...)
    src = spark.read.table(SOURCE)
    latest = <dedupe by row_number>
    cleaned = <apply helpers + audit>
    merge_into_iceberg(...)
```

**Key idea 1 — tách hàm pure**:

```python
def transform_gender(col: Column) -> Column:
    upper = normalize_upper(col)         # ← reuse common/cleaning.py
    return (
        F.when(upper.isin("F", "FEMALE"), F.lit("Female"))
         .when(upper.isin("M", "MALE"),   F.lit("Male"))
         .otherwise(F.lit("<unknown>"))
    )
```

Hàm này **chỉ nhận và trả Column**. Không phụ thuộc SparkSession, không IO. Test gọi nó với DataFrame 1 dòng, chạy < 1s. Đây là khác biệt giữa "code chạy được" và "code maintain được".

**Key idea 2 — validate khi parse**:

```python
def validate_birth_date(col: Column) -> Column:
    parsed = F.to_date(clean_text(col), "yyyy-MM-dd")
    return F.when(
        parsed.isNotNull()
        & (parsed < F.current_date())
        & (F.year(parsed) >= MIN_BIRTH_YEAR),
        parsed,
    ).otherwise(F.lit(None).cast("date"))
```

Không chỉ parse — **từ chối** date invalid (tương lai, < 1900) bằng cách trả `NULL`. Gold downstream sẽ thấy NULL chứ không thấy năm 2099 rồi tính tuổi `-73`.

Silver là **lá chắn cuối cùng** trước business logic.

**Key idea 3 — dedupe latest-per-key**:

```python
latest = (
    src.withColumn("_rn",
        F.row_number().over(Window.partitionBy("cid").orderBy(F.col("_ingest_ts").desc())))
       .where("_rn = 1")
       .drop("_rn")
)
```

Bronze append-only → cùng `cid` có nhiều bản. Lấy bản mới nhất theo `_ingest_ts`. Dùng `row_number()` (không phải `rank`) để chắc chắn mỗi `cid` còn đúng 1 dòng, kể cả khi tie.

**Key idea 4 — `select(...)` + `where(cid IS NOT NULL)`**:

```python
cleaned = (latest
    .withColumn(...).withColumn(...)
    .select("cid", "bdate", "gen", "_dwh_update_ts")   # ← chỉ giữ cột silver
    .where(F.col("cid").isNotNull())                   # ← chặn NULL key
)
```

- `.select(...)` ngăn cột bronze (`_ingest_ts`) leak xuống silver — silver có audit riêng.
- `.where(cid IS NOT NULL)` quan trọng vì MERGE với `t.cid = s.cid` khi `s.cid` NULL thì **không bao giờ match** → INSERT mãi → row trùng vô hạn lần.

**Key idea 5 — MERGE idempotent**:

```python
merge_into_iceberg(
    spark, target=TARGET, source=cleaned,
    keys=["cid"],
    update_cols=["bdate", "gen", "_dwh_update_ts"],
)
```

Chạy job 100 lần kết quả y nhau. Đây là tính chất phải có vì Airflow sẽ retry, sẽ backfill.

---

### 2.6 & 2.7. DAGs

```python
# airflow/dags/bronze/ingest_erp_customer_extra.py
from _factories.spark_job import build_spark_job_dag
dag = build_spark_job_dag(
    job="bronze.ingest_erp_customer_extra",
    schedule="15 2 * * *",
    tags=["erp"],
)
```

```python
# airflow/dags/silver/dim_customer_erp.py
from _factories.spark_job import build_spark_job_dag
dag = build_spark_job_dag(
    job="silver.dim_customer_erp",
    schedule="15 3 * * *",
    upstream_dag_ids=["bronze.ingest_erp_customer_extra"],
    tags=["erp", "dim"],
)
```

**3 dòng, không nhiều hơn**. Lý do code DAG ngắn:
- Logic data ở `src/`, không phải ở DAG.
- Factory (`build_spark_job_dag`) lo retry/timeout/sensor/SparkSubmitOperator.
- Schema thay đổi → sửa code Spark, không sửa DAG.

**Schedule lệch 15 phút** so với CRM (`0 2 * * *`) → tránh 2 job cùng giành Spark slot lúc 2h sáng.

`upstream_dag_ids` → factory tự chèn `ExternalTaskSensor` chờ bronze xong.

---

### 2.8 & 2.9. Data contracts

```yaml
# contracts/silver/dim_customer_erp.yml
checks for silver.dim_customer_erp:
  - row_count > 0
  - duplicate_count(cid) = 0          # ← regression guard cho dedupe
  - missing_count(cid) = 0            # ← business key NOT NULL
  - invalid_count(gen) = 0:
      valid values: [Female, Male, "<unknown>"]
  - invalid_count(bdate) = 0:
      valid min: 1900-01-01
      valid max: today
```

**Cách nghĩ DQ check**:
- Một check cho mỗi **invariant nghiệp vụ**.
- `duplicate_count(cid) = 0` không phải vì sợ code sai — mà để **catch sớm** nếu sau này có người sửa MERGE thành INSERT.
- `valid values` cho enum giúp khi nguồn ERP thêm giá trị mới (vd `"NB"`), DQ fail → biết phải cập nhật map.

DQ là **test cho data**. Test code chạy lúc CI, DQ chạy mỗi lần silver xong.

---

### 2.10. Unit tests

```python
@pytest.mark.parametrize("raw,expected", [
    ("F", "Female"),
    ("FEMALE\r", "Female"),       # ← bug CRLF, lá chắn regression
    ("  female  ", "Female"),
    ("M", "Male"),
    ("Other", "<unknown>"),
    ("", "<unknown>"),
    (None, "<unknown>"),
])
def test_transform_gender(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], schema=_GEN_SCHEMA)
    out = df.select(transform_gender(F.col("gen")).alias("g")).first()
    assert out.g == expected
```

**3 quan sát**:
1. **`parametrize` cho mỗi case 1 dòng** → khi 1 case fail, output báo rõ case nào.
2. **Schema rõ ràng** (`_GEN_SCHEMA = StructType([StructField("gen", StringType(), True)])`) — không cho Spark infer NullType khi value duy nhất là None.
3. **Edge case `"FEMALE\r"` đặt thẳng vào test** — bug cũ của bạn bây giờ là test case sống. Sau này có ai vô tình bỏ `clean_text` ra khỏi `normalize_upper`, test sẽ đỏ trước khi merge.

---

## 3. Cách chạy end-to-end

### Lần đầu (one-time setup)

```bash
cd /home/hoanggggf/Documents/Code/work/data-platform
cp .env.example .env              # nếu chưa có
make install                       # uv sync + pre-commit
make up                            # bật stack
make ps                            # đợi tất cả "Up (healthy)"
make bootstrap                     # tạo bucket + namespace
make airflow-connection            # đăng ký Spark connection (idempotent)
```

### Mỗi lần dev

```bash
make test                          # FAIL FAST trước khi đụng data
make seed                          # upload CSV → MinIO
make run-erp-bronze                # bronze.ingest_erp_customer_extra
make run-erp-silver                # silver.dim_customer_erp
```

Hoặc chạy job bất kỳ:

```bash
make run JOB=bronze.ingest_erp_customer_extra
make run JOB=silver.dim_customer_erp
```

### Verify bằng Trino

```bash
make trino
```

Trong Trino CLI:

```sql
USE silver;

-- Tổng quan
SELECT count(*), count(bdate) AS has_date FROM dim_customer_erp;

-- Gender chỉ ra 3 giá trị
SELECT gen, count(*) FROM dim_customer_erp GROUP BY gen;

-- Edge case: bdate quá cũ / tương lai bị NULL hoá
SELECT cid, bdate, gen
FROM dim_customer_erp
WHERE cid IN ('NAS00008', 'NAS00009')
ORDER BY cid;
-- kỳ vọng: bdate = NULL cho cả 2 row
```

### Verify Iceberg metadata

```sql
-- Lịch sử snapshot
SELECT committed_at, operation, snapshot_id, summary
FROM "dim_customer_erp$snapshots"
ORDER BY committed_at DESC;

-- File vật lý
SELECT file_path, record_count, file_size_in_bytes
FROM "dim_customer_erp$files";
```

### Chạy qua Airflow (production-mode)

1. http://localhost:8080 → login `admin` / `admin`.
2. Bật toggle `bronze.ingest_erp_customer_extra` → ▶︎ Trigger DAG.
3. `silver.dim_customer_erp` tự chạy khi bronze xong (sensor).
4. Click vào task → tab "Logs" để xem output.

---

## 4. Template — clone pipeline mới trong 30 phút

Khi có 1 CSV mới (vd `source_erp/loc_a101.csv` → `silver.dim_location`):

| # | Việc | Sửa file | Copy từ |
|---|---|---|---|
| 1 | CSV mẫu (đủ edge case) | `datasets/<src>/<file>.csv` | — |
| 2 | Spec bronze | `catalog/tables/bronze/<name>.yaml` | `bronze/erp_customer_extra.yaml` |
| 3 | Spec silver | `catalog/tables/silver/<name>.yaml` | `silver/dim_customer_erp.yaml` |
| 4 | Job bronze | `src/.../transform/bronze/ingest_<name>.py` | `ingest_erp_customer_extra.py` (chỉnh 2 hằng số) |
| 5 | Job silver | `src/.../transform/silver/<name>.py` | `dim_customer_erp.py` (giữ structure, sửa helpers) |
| 6 | DAG bronze | `airflow/dags/bronze/ingest_<name>.py` | 3 dòng |
| 7 | DAG silver | `airflow/dags/silver/<name>.py` | 3 dòng + upstream |
| 8 | DQ contract bronze | `contracts/bronze/<name>.yml` | 3 check chuẩn |
| 9 | DQ contract silver | `contracts/silver/<name>.yml` | check theo invariant |
| 10 | Unit test | `tests/unit/test_<name>.py` | `test_dim_customer_erp.py` |

**Chạy**:
```bash
make test                                # đảm bảo unit xanh
make seed                                # CSV mới lên MinIO
make run JOB=bronze.ingest_<name>
make run JOB=silver.<name>
make trino                               # verify
```

---

## 5. Quy ước & nguyên tắc rút ra từ pipeline này

| # | Nguyên tắc | Vi phạm = | Áp dụng ở |
|---|---|---|---|
| 1 | Bronze giữ raw string | Mất khả năng debug + reparse | YAML bronze type=string |
| 2 | Silver có type thật + validate | Dirty data lọt xuống gold | `validate_birth_date` |
| 3 | Enum luôn fill, dùng sentinel `<unknown>` | NULL "im lặng" trong GROUP BY | `transform_gender` |
| 4 | Hàm pure tách khỏi `run()` | Test khó, code copy-paste | 2 helpers ở silver |
| 5 | MERGE idempotent, key NOT NULL | Retry → duplicate vô hạn | `.where(cid IS NOT NULL)` |
| 6 | `.select(...)` giữ đúng cột silver | Schema drift bronze→silver | trước MERGE |
| 7 | DAG ≤ 5 dòng | Logic kẹt trong orchestrator | DAG factory |
| 8 | DQ check = invariant nghiệp vụ | DQ "trang trí" không có giá trị | `valid values` enum |
| 9 | Test cover edge case (CRLF, future date) | Bug cũ tái phát | parametrize test |
| 10 | Schedule lệch giữa các bronze | Spark contention | `0 2` vs `15 2` |

---

## 6. Troubleshooting riêng cho pipeline này

### "Bronze chạy xong mà silver báo NoSuchTable"

→ Silver chưa từng được ghi. Chạy `make run-erp-silver` 1 lần, Iceberg tự tạo table.

### "Silver MERGE fail: column not found"

→ Schema DataFrame `cleaned` không khớp `catalog/tables/silver/dim_customer_erp.yaml`. Check `.select(...)` có đúng 4 cột chưa.

### "Result rỗng dù bronze có data"

→ Có thể `where(F.col("cid").isNotNull())` lọc hết. Check bronze có `cid` không:
```sql
SELECT count(*), count(cid) FROM bronze.erp_customer_extra;
```

### "Gender vẫn ra `<unknown>` cho row `F`"

→ Như bug cũ. Check:
1. `transform_gender` có gọi `normalize_upper` (không phải `F.upper`)?
2. `common/cleaning.py::normalize_upper` có gọi `clean_text` bên trong không?
3. Chạy `make test` → case `("FEMALE\r", "Female")` có pass không?

### "Test fail `TypeError: Can not infer schema for type: <class 'NoneType'>`"

→ Quên truyền `schema=_GEN_SCHEMA` cho `spark.createDataFrame` khi value là None.

---

## 7. Bài tập tự làm (xác nhận đã thấm)

1. **Thêm `\r` vào CSV** ở row `NAS00007`: sửa `M` thành `M<CR>` (mở bằng Vim → `i<Ctrl-V><Ctrl-M>`) → seed lại → chạy silver → xác nhận row đó vẫn ra `Male`. Bằng chứng `clean_text` hoạt động trong pipeline thật.

2. **Chạy silver 2 lần liên tiếp**: count silver phải y nguyên. Bằng chứng MERGE idempotent.

3. **Thêm 1 edge case mới**: ví dụ `gen = "Nam"` (tiếng Việt). Hiện tại sẽ fallback `<unknown>`. Nếu nghiệp vụ muốn map → `"Male"`, sửa `transform_gender` (thêm vào list), thêm test case, rerun. Đo thời gian: nên < 5 phút.

4. **Build pipeline ERP location** (`loc_a101.csv` → `silver.dim_location`) theo template ở phần 4. Đây là phép thử chính bạn đã thấm pattern.

Hỏi tôi khi bí, hoặc khi có pipeline mới muốn tôi review.
