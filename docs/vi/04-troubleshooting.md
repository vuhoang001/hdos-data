# 04 — Troubleshooting (khi có gì hư)

Cẩm nang debug nhanh. Đi từ triệu chứng → cách kiểm tra → cách fix.

---

## A. Stack không lên

### A1. `docker compose up` báo port đã bị chiếm

**Triệu chứng**: `Bind for 0.0.0.0:8080 failed: port is already allocated`.

**Check**:
```bash
sudo lsof -i :8080
```

**Fix**: kill process khác hoặc đổi port trong `compose.yml` (vd `"8090:8080"` cho Airflow).

### A2. Service `unhealthy` (Lakekeeper, Airflow…)

**Check**:
```bash
make ps
make logs s=lakekeeper      # tail log của 1 service
```

Thường gặp:
- Lakekeeper báo "database not migrated" → `lakekeeper-migrate` container chưa chạy xong. Đợi rồi `make up` lại.
- Airflow webserver healthcheck fail → có thể `airflow-init` chưa xong. `make logs s=airflow-init` xem có lỗi không.

**Fix chung**:
```bash
make down
make up
```

### A3. MinIO mount lỗi quyền

**Triệu chứng**: bucket không tạo được.

**Check**: `make logs s=minio`. Thường thấy lỗi permission ở `/data`.

**Fix**: `make nuke` rồi `make up` (lưu ý mất data).

---

## B. Bootstrap fail

### B1. `register_warehouse.py` → 401/403

**Nguyên nhân**: Lakekeeper chưa lên hoàn toàn.

**Fix**:
```bash
docker compose logs -f lakekeeper      # đợi đến khi thấy "Server started"
make bootstrap
```

### B2. `register_warehouse.py` → "warehouse already exists"

Không phải lỗi. Bootstrap idempotent → bỏ qua bước này, tiếp tục.

### B3. `mc mb` → "Access Denied"

Sai env. Kiểm tra `.env` có `MINIO_ROOT_USER` và `MINIO_ROOT_PASSWORD` khớp với `compose.yml` không.

---

## C. Job Spark fail

### C1. `NoSuchTableException: lakehouse.bronze.crm_customer`

**Nguyên nhân**: bronze chưa từng được ghi → table chưa tồn tại.

**Fix**: chạy `make run-bronze` trước. Spark tạo table on first write.

### C2. `AnalysisException: Cannot find data source: iceberg`

**Nguyên nhân**: Spark thiếu Iceberg jar.

**Check**: `spark-defaults.conf` có dòng `spark.jars.packages = org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1,...` không.

**Fix**: lần đầu chạy Spark sẽ download jar về `/root/.ivy2/` (trong container). Có thể mất 1–2 phút. Nếu mạng chậm, prepull bằng:

```bash
docker compose exec spark-master spark-submit --version
```

### C3. `S3Exception: The Access Key Id you provided does not exist`

**Nguyên nhân**: Spark không thấy MinIO credentials.

**Check**: `spark-defaults.conf`:
```
spark.sql.catalog.lakehouse.s3.access-key-id      minioadmin
spark.sql.catalog.lakehouse.s3.secret-access-key  minioadmin
```

Và endpoint:
```
spark.sql.catalog.lakehouse.s3.endpoint  http://minio:9000
```

**Fix**: nếu sửa file → restart spark-master + spark-worker:
```bash
docker compose restart spark-master spark-worker
```

### C4. `CommitFailedException`

**Nguyên nhân**: 2 writer cùng commit lên một snapshot.

**Fix**: Iceberg retry tự động. Nếu vẫn fail → có DAG khác đang ghi cùng table → serialize bằng Airflow `pool` hoặc dùng `branch`/`tag` (Nessie/Polaris).

### C5. Job báo `Caused by: java.lang.OutOfMemoryError`

**Fix**: tăng `SPARK_WORKER_MEMORY` trong `compose.yml` (mặc định 2G). Hoặc giảm input data.

---

## D. Data sai

### D1. `gender` vẫn là `<unknown>` cho `F` / `M`

**Nguyên nhân**: CSV nguồn dính `\r` hoặc whitespace ẩn (bug bạn từng gặp).

**Check**:
```sql
SELECT gender, length(gender), ascii(substring(gender, length(gender), 1))
FROM bronze.crm_customer
WHERE gender IS NOT NULL
GROUP BY 1, 2, 3;
```

Nếu `ascii(...) = 13` → đúng `\r`.

**Fix**: code silver đã có `clean_text` xử lý. Kiểm tra:
- Code có dùng `normalize_upper(...)` không?
- Test `tests/unit/test_cleaning.py` có pass không?

Nếu vẫn lỗi: có ký tự lạ khác (NBSP `\xa0`, BOM `﻿`). Thêm vào `clean_text`:

```python
cleaned = F.trim(F.translate(col, "\r\n\t\xa0﻿", "     "))
```

### D2. Row trùng trong silver

**Nguyên nhân**: MERGE bị bỏ qua hoặc dedupe sai.

**Check**:
```sql
SELECT cid, COUNT(*) FROM silver.dim_customer GROUP BY cid HAVING COUNT(*) > 1;
```

**Fix**: trong job silver, kiểm tra:
- `keys=["cid"]` truyền đúng vào `merge_into_iceberg`.
- Cột `cid` không có giá trị NULL (MERGE NULL = NULL → false → mãi mãi INSERT).
- Cột `cid` clean sạch trước MERGE (không có whitespace).

### D3. Count bronze tăng mỗi lần seed

Đây là **đúng**. Bronze append-only. Mỗi lần `make seed && make run-bronze` lại push thêm 1 lượt vào bronze. Silver thì dedup theo `_ingest_ts` → giữ row mới nhất.

Nếu muốn "reset" bronze cho dev:
```sql
TRUNCATE TABLE lakehouse.bronze.crm_customer;
```

---

## E. Airflow

### E1. DAG không hiện trong UI

**Check**:
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```

Hay gặp:
- Import path sai trong DAG (vd `from _factories...` không thấy → chắc chắn `airflow/dags/_factories/__init__.py` tồn tại và `airflow/dags/` là Python path).
- Lỗi syntax → message rõ ràng.

**Fix**: sửa, save. Scheduler reload DAG sau ~30s.

### E2. DAG hiện nhưng không trigger

**Check**:
- Toggle bên trái DAG đã ON chưa.
- `start_date` đã qua chưa.
- `schedule` đúng cron chưa.
- Trong UI → DAG → "Code" tab: xem đúng version trong container.

### E3. SparkSubmitOperator fail "Cannot find connection 'spark_default'"

**Fix**: tạo connection (xem `docs/vi/02-getting-started.md` bước 8):

```bash
docker compose exec airflow-webserver airflow connections add spark_default \
  --conn-type spark --conn-host spark://spark-master --conn-port 7077 \
  --conn-extra '{"deploy-mode": "client"}'
```

### E4. ExternalTaskSensor đợi mãi

**Nguyên nhân**: upstream DAG chưa chạy hoặc chạy ngày khác.

**Check**: trong UI, click vào sensor → log → xem nó đang đợi "execution_date" nào. Mặc định `ExternalTaskSensor` đợi cùng `execution_date`.

**Fix**: trigger DAG upstream trước với cùng date. Hoặc thêm `execution_date_fn` vào sensor để map date.

---

## F. Trino

### F1. `Could not connect to remote node` khi join

**Nguyên nhân**: Trino single-node, lỗi mạng/discovery.

**Fix**: `docker compose restart trino`.

### F2. Schema không hiện

**Check**:
```sql
SHOW SCHEMAS FROM iceberg;
```

Nếu thiếu `bronze/silver/gold` → `make bootstrap` chưa chạy đầy đủ.

### F3. Query chậm bất ngờ

**Nguyên nhân**: small files trên Iceberg.

**Check**:
```sql
SELECT COUNT(*) FROM "silver.dim_customer$files";
```

Nếu > 100 file cho 1 dim nhỏ → cần compact.

**Fix**: chạy `ops.iceberg_maintenance` DAG, hoặc trực tiếp:

```sql
CALL system.rewrite_data_files('lakehouse.silver.dim_customer');
```

---

## G. CI/CD

### G1. CI fail `ruff format --check`

**Fix**:
```bash
make fmt
git add -u
git commit --amend --no-edit
```

### G2. mypy báo "untyped"

Cố gắng add type. Nếu là code third-party → thêm vào `[tool.mypy]` overrides.

### G3. pytest fail vì PySpark startup chậm

CI cần Java 17. File `.github/workflows/ci.yml` đã cài. Nếu chậm > 5 min: bật cache uv + cache `~/.ivy2`.

---

## H. "Sạch lại từ đầu" — khi bạn rối quá

```bash
make nuke           # XOÁ HẾT VOLUME — cẩn thận với data prod
make up
make bootstrap
make seed
make run-bronze
make run-silver
```

Vì kiến trúc là **stateless compute + stateful storage**, miễn data nguồn còn trong `datasets/` (hoặc S3 production), bạn rebuild lại được toàn bộ lakehouse trong ~5 phút.

---

## I. Khi không tìm thấy lỗi ở đâu — quy tắc 3 lớp

Mở 3 cửa sổ song song:
1. `make logs s=airflow-scheduler`
2. `make logs s=spark-master`
3. `make logs s=lakekeeper`

Trigger lại DAG. Lỗi sẽ "phát" ở một trong 3.

Sau đó:
- Lỗi ở scheduler → vấn đề DAG/dependency.
- Lỗi ở spark → vấn đề transform/IO.
- Lỗi ở lakekeeper → vấn đề catalog/metadata.

---

## J. Tự bạn cần thêm runbook

Mỗi khi gặp 1 lỗi mới và mất > 30 phút debug → ghi thêm vào file này, hoặc tạo `docs/runbooks/<dag-name>.md`. Lần sau bạn (hoặc đồng nghiệp) khỏi tốn thời gian.
