# 02 — Bắt đầu từ con số 0

Mục tiêu sau bài này: bạn chạy thành công 1 row CSV → bronze → silver → query được bằng Trino, và **hiểu** mỗi bước làm gì.

## Yêu cầu máy

| Thứ | Phiên bản tối thiểu | Cài bằng |
|---|---|---|
| Docker + Compose v2 | Docker 24+ | apt / brew |
| `uv` (Python deps) | 0.4+ | `curl -LsSf https://astral.sh/uv/install.sh \| sh` |
| RAM trống | ~6 GB | (Spark + Airflow tốn) |
| Disk | ~5 GB | cho image Docker |
| Java | không cần | (chạy trong container hết) |

## 0. Clone & install

```bash
cd /home/hoanggggf/Documents/Code/work/data-platform
cp .env.example .env
make install            # uv sync + pre-commit install
```

`make install` làm gì:
- `uv sync --all-extras` đọc `pyproject.toml`, cài Python deps vào `.venv/`.
- `pre-commit install` cài git hook → mỗi commit tự lint.

Test nhanh `uv` hoạt động:
```bash
uv run python -c "import pyspark; print(pyspark.__version__)"
```

## 1. Bật stack

```bash
make up
```

Cái này gọi `docker compose -f infra/docker-compose/compose.yml -f infra/docker-compose/compose.dev.yml up -d`.

Đợi 1–2 phút cho image pull về và service healthy. Check:

```bash
make ps
```

Bạn sẽ thấy các service: `minio`, `postgres-catalog`, `postgres-airflow`, `lakekeeper`, `spark-master`, `spark-worker`, `airflow-webserver`, `airflow-scheduler`, `airflow-worker`, `airflow-triggerer`, `trino`, `redis`.

**Mở các UI** để xác nhận:

| UI | URL | Login |
|---|---|---|
| MinIO | http://localhost:9001 | minioadmin / minioadmin |
| Lakekeeper | http://localhost:8181 | — |
| Spark master | http://localhost:8083 | — |
| Trino | http://localhost:8082 | — |
| Airflow | http://localhost:8080 | admin / admin |

> Nếu service nào unhealthy → `make logs s=<tên>`.

## 2. Bootstrap (chạy 1 lần đầu)

```bash
make bootstrap
```

Script này (`infra/docker-compose/init/bootstrap.sh`) làm 3 việc:

1. **Tạo bucket MinIO**: `lakehouse` (chứa Iceberg data) và `landing` (raw CSV).
2. **Register warehouse** trong Lakekeeper — báo: "warehouse tên `lakehouse` trỏ vào bucket `s3://lakehouse/warehouse`".
3. **Tạo namespace** Iceberg: `bronze`, `silver`, `gold` (đọc từ `catalog/namespaces.yaml`).

Kiểm tra:
- Vào MinIO console → thấy 2 bucket.
- Vào Lakekeeper UI → thấy warehouse `lakehouse` với 3 namespace.

## 3. Đặt CSV mẫu vào datasets/

Schema kỳ vọng cho `cust_info.csv` (chỉnh nếu CSV thật của bạn khác):

```csv
cid,first_name,last_name,gender,country
AW0001,Maria,Garcia,Female,United States
AW0002,John,Smith,M,US
AW0003,Linh,Nguyen,F,Vietnam
```

Lưu vào: `datasets/source_crm/cust_info.csv`

Nếu chưa có data thật, tạo file mẫu nhanh:

```bash
cat > datasets/source_crm/cust_info.csv <<'EOF'
cid,first_name,last_name,gender,country
AW0001,Maria,Garcia,Female,United States
AW0002,John,Smith,M,US
AW0003,Linh,Nguyen,F,Vietnam
AW0004,Ana,Silva,Female,Australia
AW0005,Karl,Mueller,Male,DE
EOF
```

## 4. Seed lên MinIO

```bash
make seed
```

Lệnh này gọi `python -m data_platform.cli seed`. CLI đọc mọi file `*.csv` trong `datasets/`, upload qua `boto3` lên `s3://landing/`.

Verify trong MinIO console → bucket `landing` → có file `source_crm/cust_info.csv`.

## 5. Chạy job bronze

```bash
make run-bronze
```

Lệnh này `docker compose exec spark-master spark-submit ...` để chạy `data_platform.transform.bronze.ingest_crm_customer.run()`.

Code đó làm gì (đọc cùng `src/data_platform/transform/bronze/ingest_crm_customer.py`):

```python
spark = build_spark(...)                  # tạo SparkSession có Iceberg + MinIO config
raw   = read_landing_csv(spark, "source_crm/cust_info.csv")
data  = raw.withColumn("_ingest_ts", lit(now_utc))
data.writeTo("lakehouse.bronze.crm_customer").append()   # tự tạo table lần đầu
```

Verify:
- Spark master UI → thấy job đã chạy.
- MinIO console → bucket `lakehouse/warehouse/bronze/crm_customer/` → có file `.parquet` và folder `metadata/`.
- Query nhanh từ Trino để chắc:

```bash
docker compose exec trino trino --server localhost:8080 \
  --catalog iceberg --schema bronze \
  --execute "SELECT count(*) FROM crm_customer"
```

## 6. Chạy job silver

```bash
make run-silver
```

Đọc `src/data_platform/transform/silver/dim_customer.py` xong sẽ thấy:

1. Đọc `bronze.crm_customer`.
2. Dedupe theo `cid` (giữ row có `_ingest_ts` mới nhất).
3. `clean_text` xoá `\r\n\t` (sửa cái bug bạn từng gặp).
4. Map `gender`, `country` về giá trị chuẩn.
5. `MERGE INTO silver.dim_customer` theo `cid`.

Verify:

```bash
docker compose exec trino trino --server localhost:8080 \
  --catalog iceberg --schema silver \
  --execute "SELECT cid, gender, country FROM dim_customer ORDER BY cid"
```

Bạn sẽ thấy `gender` chỉ còn `Female | Male | <unknown>` — *kể cả khi data gốc có `F\r`*. Cái bug ngày xưa đã được test bằng `tests/unit/test_cleaning.py`.

## 7. Chạy unit test

```bash
make test
```

Bạn sẽ thấy `test_clean_text_strips_crlf_tab` pass. Đây là "lá chắn" cho regression.

## 8. Mở Airflow UI và chạy DAG

http://localhost:8080 → login `admin/admin`.

Trước khi DAG chạy được, cần đăng ký Spark connection (1 lần):

```bash
docker compose exec airflow-webserver airflow connections add spark_default \
  --conn-type spark \
  --conn-host spark://spark-master \
  --conn-port 7077 \
  --conn-extra '{"deploy-mode": "client"}'
```

Trong UI bạn sẽ thấy 3 DAG: `bronze.ingest_crm_customer`, `silver.dim_customer`, `ops.iceberg_maintenance`.

Bật toggle bên trái → trigger thủ công nút ▶︎ ở DAG `bronze.ingest_crm_customer`. Khi xong, `silver.dim_customer` sẽ tự chạy (vì có `ExternalTaskSensor`).

Click vào task → "Logs" để xem output Spark thực tế.

## 9. Tắt stack

```bash
make down          # giữ data
# hoặc
make nuke          # XOÁ HẾT volume (cẩn thận)
```

---

## Bạn đã hiểu sâu hơn nếu trả lời được

- [ ] File `.parquet` thật nằm ở đâu? (Gợi ý: MinIO, không phải Lakekeeper.)
- [ ] Tại sao bronze append-only mà silver vẫn dedup được? (Window `_ingest_ts` desc.)
- [ ] Nếu xoá file CSV và `make seed` lại với data khác, bronze có duplicate không? (Có — vì append. Đây là *cố ý*: bronze giữ mọi lần ingest.)
- [ ] Nếu chạy `make run-silver` 2 lần liên tiếp, kết quả silver có khác lần 1 không? (Không — MERGE idempotent.)

## Lộ trình học tiếp

1. Đọc [03-workflows.md](03-workflows.md) — học cách **thêm dataset mới** end-to-end.
2. Đọc `src/data_platform/common/cleaning.py` + test tương ứng — pattern viết hàm + test.
3. Mở 1 ADR (`docs/adr/0001`) — học cách ghi quyết định.
4. Thử thêm pipeline ERP (`datasets/source_erp/cust_az12.csv` → bronze → silver dim).
5. Đọc [04-troubleshooting.md](04-troubleshooting.md) khi có gì hư.
