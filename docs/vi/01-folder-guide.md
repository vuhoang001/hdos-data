# 01 — Đi từng thư mục

Mỗi mục dưới đây trả lời 3 câu hỏi: **Có gì? Để làm gì? Khi nào tôi động vào?**

```
data-platform/
├── README.md, Makefile, pyproject.toml, .env.example, .gitignore
├── infra/         ── hạ tầng (Docker, Terraform, K8s)
├── catalog/       ── định nghĩa Iceberg table (YAML)
├── contracts/     ── data contracts + DQ checks (Soda)
├── src/           ── code Python (Spark jobs, helpers)
├── dbt/           ── project dbt cho gold layer
├── airflow/       ── DAGs (orchestration)
├── tests/         ── unit + integration + DQ tests
├── datasets/      ── CSV mẫu local
├── notebooks/     ── exploration (không deploy)
└── docs/          ── tài liệu (bạn đang ở đây)
```

---

## File ở root

### `README.md`
Quickstart + repo map. Đọc đầu tiên khi mở project.

### `Makefile`
Tập hợp các lệnh thường dùng. Gõ `make` không tham số → list tất cả targets.

| Lệnh | Làm gì |
|---|---|
| `make up` | Bật toàn bộ stack docker |
| `make down` | Tắt stack |
| `make bootstrap` | Tạo bucket MinIO + warehouse + namespace Iceberg (chạy 1 lần đầu) |
| `make seed` | Copy CSV trong `datasets/` lên MinIO `landing` bucket |
| `make run-bronze` | Chạy job ingest bronze |
| `make run-silver` | Chạy job silver |
| `make test` | Unit tests |
| `make lint` / `fmt` | Ruff + mypy |
| `make dbt-run` | Build gold layer bằng dbt |

**Khi nào động**: thêm shortcut mới khi có job/task mới chạy thường.

### `pyproject.toml`
Khai báo dependency + cấu hình ruff/mypy/pytest. Dùng với `uv`.

**Khi nào động**: thêm thư viện mới.

### `.env.example`
Mẫu biến môi trường. Copy `.env.example` → `.env` rồi sửa. `.env` được gitignore.

### `.gitignore`, `.pre-commit-config.yaml`
Tự hiểu. `pre-commit` chạy ruff/mypy/check-yaml trước mỗi commit để không push code dirty.

---

## `infra/` — Hạ tầng

```
infra/
├── docker-compose/
│   ├── compose.yml          # định nghĩa tất cả service
│   ├── compose.dev.yml      # override cho local (worker nhỏ hơn, v.v.)
│   └── init/
│       ├── bootstrap.sh             # script chạy 1 lần đầu
│       ├── register_warehouse.py    # tạo warehouse trong Lakekeeper
│       ├── create_namespaces.py     # tạo bronze/silver/gold namespaces
│       ├── spark/conf/
│       │   └── spark-defaults.conf  # config Spark + Iceberg + MinIO
│       └── trino/etc/
│           ├── config.properties, jvm.config, node.properties
│           └── catalog/iceberg.properties
├── terraform/    # (để trống — dành cho khi lên cloud)
└── helm/         # (để trống — dành cho k8s)
```

**Để làm gì**: tất cả "máy móc" chạy nền (MinIO, Spark, Airflow, Lakekeeper, Trino, Postgres, Redis).

**Khi nào động**:
- Thêm service mới (Kafka, Superset, OpenLineage…): thêm khối `services:` mới vào `compose.yml`.
- Đổi cấu hình Iceberg/Spark: sửa `spark/conf/spark-defaults.conf`.
- Đổi tham số Trino: sửa file trong `trino/etc/`.

**Lưu ý quan trọng**: `compose.yml` mount `../../` thẳng vào container (`/opt/app`). Nghĩa là khi bạn sửa file trong `src/` ở máy host → container thấy ngay, không cần build lại image. Cực tiện cho dev.

---

## `catalog/` — Định nghĩa Iceberg table

```
catalog/
├── namespaces.yaml             # bronze / silver / gold
├── tables/
│   ├── bronze/crm_customer.yaml
│   ├── silver/dim_customer.yaml
│   └── gold/fct_sales.yaml
└── migrations/                 # ALTER TABLE script khi schema evolve
```

**Để làm gì**: file YAML là "hợp đồng" mô tả mỗi table có cột gì, partition theo gì, sort theo gì, ai sở hữu, SLA bao lâu.

Hiện tại Spark **tự tạo table** khi ghi lần đầu (xem `docs/adr/0002`). YAML đóng vai trò **tài liệu được review qua PR**. Khi đội mở rộng, sẽ thêm `scripts/sync_catalog.py` để apply YAML → DDL.

**Khi nào động**:
- Thêm table mới → tạo YAML mới.
- Thay đổi schema → cập nhật YAML **trong cùng PR** với code Spark.
- Bronze chấp nhận thêm cột thoải mái. Silver/Gold phải có ADR.

**Cấu trúc 1 file YAML**:
```yaml
name: silver.dim_customer
description: ...
owner: data-platform
sla:
  freshness: 24h         # nếu cũ hơn 24h → P3
schema:
  - { name: cid, type: string, required: true }
partition_spec: []       # rỗng = không partition (vì là dim nhỏ)
sort_order:              # Iceberg sort khi compaction → query nhanh hơn
  - { field: cid, direction: asc }
table_properties:
  write.format.default: parquet
  format-version: "2"    # Iceberg v2: hỗ trợ row-level delete
  write.merge.mode: copy-on-write
```

---

## `contracts/` — Data contracts + DQ

```
contracts/
├── configuration.yml           # config kết nối Soda (Trino)
├── bronze/crm_customer.yml
├── silver/dim_customer.yml
└── gold/fct_sales.yml
```

**Để làm gì**: kiểm tra chất lượng data. Mỗi file là các check bằng Soda Core.

Ví dụ:
```yaml
checks for silver.dim_customer:
  - row_count > 0
  - duplicate_count(cid) = 0
  - invalid_count(gender) = 0:
      valid values: [Female, Male, "<unknown>"]
```

**Khi nào động**:
- Mỗi khi thêm table → thêm checks tương ứng (đây là "test" của data).
- Khi business rule thay đổi → cập nhật check.

**Chạy**: `make dq` hoặc tự động trong DAG (TODO).

**Triết lý**: nếu DQ fail → DAG fail → không promote sang layer sau. Đừng để "data xấu rò rỉ" xuống gold.

---

## `src/data_platform/` — Code Python (trái tim project)

```
src/data_platform/
├── __init__.py
├── cli.py                      # entrypoint duy nhất
├── common/                     # utilities dùng chung
│   ├── config.py               # pydantic settings từ env vars
│   ├── logging.py              # structured logging (JSON)
│   ├── spark.py                # build_spark() — session factory
│   ├── cleaning.py             # clean_text() — xử lý CRLF
│   └── io.py                   # read_landing_csv, merge_into_iceberg
├── ingestion/                  # raw → bronze
│   ├── jdbc/                   # cho Spark đọc MSSQL, Postgres...
│   ├── files/                  # cho CSV, JSON, Parquet
│   └── kafka/                  # khi có streaming
├── transform/                  # business logic
│   ├── bronze/
│   │   └── ingest_crm_customer.py
│   ├── silver/
│   │   └── dim_customer.py
│   └── gold/                   # (gold layer chính chạy bằng dbt,
│                               #  để đây nếu cần Spark thuần)
└── quality/                    # custom DQ checks ngoài Soda
```

**Để làm gì**: nơi viết toàn bộ logic biến đổi data.

### Quy tắc viết job

Mọi job đều có một hàm `run()` không đối số:

```python
# src/data_platform/transform/silver/dim_customer.py
def run() -> None:
    spark = build_spark("silver.dim_customer")
    src = spark.read.table("lakehouse.bronze.crm_customer")
    cleaned = src.withColumn(...)
    merge_into_iceberg(spark, target="lakehouse.silver.dim_customer", ...)
```

Sau đó CLI gọi:
```bash
python -m data_platform.cli run silver.dim_customer
```

CLI map `silver.dim_customer` → `data_platform.transform.silver.dim_customer.run()`. Đơn giản.

**Khi nào động**: gần như mỗi tính năng mới. Đây là file bạn sửa nhiều nhất.

**Nguyên tắc**:
- `common/` chứa code reuse. Đừng copy-paste logic clean text giữa các job — đưa vào `common/cleaning.py`.
- Mỗi job 1 file. Tên file = tên table đích.
- Không in `print()`. Dùng `log = get_logger(__name__)`.

---

## `dbt/` — Gold layer SQL

```
dbt/
├── dbt_project.yml             # config project dbt
├── profiles.yml                # connection (Spark thrift)
├── models/
│   ├── staging/                # silver → view ổn định
│   │   ├── stg_dim_customer.sql
│   │   └── sources.yml         # khai báo source = silver Iceberg
│   ├── intermediate/           # CTE ephemeral cho join phức tạp
│   └── marts/                  # gold thực sự
│       ├── core/               # dim shared cross-domain
│       └── sales/              # fact theo domain
│           ├── fct_sales.sql
│           └── schema.yml
├── tests/                      # custom singular tests
├── macros/                     # SQL macros tái sử dụng
└── seeds/                      # bảng tham chiếu nhỏ (CSV → table)
```

**Để làm gì**: viết gold layer dưới dạng SQL có cấu trúc + test + lineage.

**Vì sao tách dbt khỏi Spark code**:
- Gold thường là join + group by + window — SQL diễn đạt tự nhiên hơn DataFrame.
- dbt cho lineage graph, doc tự sinh, test built-in (`unique`, `not_null`, `relationships`).
- Analytics engineer (không cần biết PySpark) vẫn đóng góp được.

**Khi nào động**:
- Thêm mart mới: tạo `models/marts/<domain>/<name>.sql` + `schema.yml`.
- Schema.yml = nơi viết test + doc. Đừng bỏ.

---

## `airflow/` — Orchestration (chỉ điều phối, không có logic)

```
airflow/
├── dags/
│   ├── _factories/
│   │   └── spark_job.py        # DAG factory (DRY)
│   ├── bronze/
│   │   └── ingest_crm_customer.py
│   ├── silver/
│   │   └── dim_customer.py
│   ├── gold/                   # (sẽ thêm khi có dbt DAG)
│   └── ops/
│       └── compaction.py       # Iceberg maintenance weekly
├── plugins/                    # custom operator (rất hiếm)
└── include/
    ├── configs/                # ghi chú config (Spark conn...)
    └── sql/                    # SQL snippet nếu cần
```

**Để làm gì**: lên lịch + dependency giữa các job. Mỗi DAG ngắn (~5 dòng).

**Pattern factory** — mỗi DAG mới chỉ cần:

```python
# airflow/dags/silver/dim_customer.py
from _factories.spark_job import build_spark_job_dag

dag = build_spark_job_dag(
    job="silver.dim_customer",
    schedule="0 3 * * *",
    upstream_dag_ids=["bronze.ingest_crm_customer"],  # đợi bronze xong
)
```

Factory tự lo: tạo `SparkSubmitOperator`, `ExternalTaskSensor`, retry, tag, default_args.

**Khi nào động**: thêm DAG mới = copy file mẫu, đổi tên `job`. Sửa factory khi muốn tất cả DAG có behavior mới (vd: thêm Slack alert on fail).

**Nguyên tắc**: **không** viết logic data trong DAG. DAG chỉ trigger `python -m data_platform.cli run ...`.

---

## `tests/` — Test code và test data

```
tests/
├── conftest.py                 # fixture Spark local (no Iceberg)
├── unit/
│   └── test_cleaning.py        # test clean_text với input CRLF
├── integration/
│   └── test_silver_dim_customer.py   # end-to-end thật, cần stack up
└── data_quality/
    └── README.md               # chỉ là pointer; checks ở contracts/
```

**Khi nào động**:
- Sửa hàm trong `common/` → thêm/sửa unit test.
- Thêm job mới → thêm integration test cho job đó.
- Pre-commit + CI sẽ chạy `tests/unit` tự động. `tests/integration` cần `make up`.

---

## `datasets/` — CSV mẫu local

```
datasets/
├── source_crm/cust_info.csv       # bạn drop CSV thật vào đây
└── source_erp/...
```

**Khi nào động**: copy CSV nguồn vào đây để dev local. Production sẽ kéo từ S3/MSSQL trực tiếp.

CSV thật **không commit** (đã `.gitignore`). Có thể commit file mẫu nhỏ 50 dòng cho test.

---

## `notebooks/` — Khám phá

Jupyter cho explore. **KHÔNG** chạy production từ đây. Khi nào ý tưởng chín → đưa vào `src/` thành module test được.

---

## `docs/` — Tài liệu

```
docs/
├── architecture.md             # tổng quan EN
├── adr/                        # Architecture Decision Records
│   ├── 0001-iceberg-catalog-choice.md
│   ├── 0002-spark-creates-tables-on-write.md
│   └── template.md
├── runbooks/                   # "DAG này fail thì làm gì"
│   └── silver-dim-customer.md
└── vi/                         # bộ tiếng Việt (bạn đang đọc)
    ├── 00-concepts.md
    ├── 01-folder-guide.md
    ├── 02-getting-started.md
    ├── 03-workflows.md
    └── 04-troubleshooting.md
```

**ADR** = ghi chép quyết định lớn, kèm lý do. Khi 6 tháng sau bạn quên *vì sao* chọn Lakekeeper, đọc ADR-0001.

**Runbook** = cẩm nang on-call. DAG fail lúc 2h sáng → mở runbook của DAG đó.

---

## Tóm tắt nguyên tắc thiết kế

| Quy tắc | Hệ quả khi vi phạm |
|---|---|
| Airflow không chứa logic | Khó test, lock vào Airflow |
| Spark code không trộn vào DAG | Như trên |
| Mỗi job có hàm `run()` | Khó gọi từ CLI/test |
| Idempotent (MERGE, không INSERT) | Retry bị duplicate |
| YAML schema review qua PR | Schema drift, lineage rối |
| Bronze giữ raw, silver clean | Mất khả năng debug khi silver sai |
| 1 file YAML = 1 table | Khó tìm, dễ merge conflict |
| dbt cho gold, Spark cho silver | Lẫn lộn = code khó maintain |

Đọc xong → sang [02-getting-started.md](02-getting-started.md).
