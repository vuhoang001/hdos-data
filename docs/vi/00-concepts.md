# 00 — Các khái niệm cốt lõi (đọc đầu tiên)

Đây là bộ "vocab" tối thiểu để hiểu mọi file trong repo. Đừng nhảy thẳng vào code — đọc 15 phút này trước, mọi thứ sau sẽ click ngay.

---

## 1. Lakehouse là gì?

Trước đây có 2 thế giới tách rời:

| | Data Warehouse (DW) | Data Lake |
|---|---|---|
| Lưu trữ | DB chuyên dụng (Snowflake, BigQuery, MSSQL) | File trên object storage (S3, MinIO) |
| Schema | Cứng, ACID, transaction | Không có, ai ghi cũng được |
| Giá | Đắt | Rẻ |
| Phân tích | Nhanh, SQL chuẩn | Chậm, dễ "swamp" |
| ML / file thô | Khó | Dễ |

**Lakehouse** = ghép cả hai: file Parquet nằm trên object storage (rẻ + mở) **+** một lớp metadata (Iceberg) cho ACID, transaction, schema evolution. Bạn được cả "rẻ + linh hoạt" của lake và "đáng tin + nhanh" của DW.

Stack của repo này = lakehouse trên MinIO.

---

## 2. Medallion Architecture (Bronze / Silver / Gold)

Quy ước **3 tầng** cho data, mỗi tầng có một mục đích rõ ràng. Đừng trộn.

```
nguồn (CSV, MSSQL, API, Kafka...)
        │
        ▼
┌──────────────────────────────────────┐
│  BRONZE  — raw, append-only          │  "y nguyên cái nguồn cho ra,
│  giữ ký tự lạ, giữ cột thừa          │   chỉ thêm timestamp ingest"
└──────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────┐
│  SILVER  — sạch, đúng kiểu, conformed│  "đã trim CRLF, đã chuẩn hoá
│  Một row = một entity nghiệp vụ      │   gender = Female/Male/<unknown>,
│  MERGE / upsert theo business key    │   join các nguồn về cùng một dim"
└──────────────────────────────────────┘
        │
        ▼
┌──────────────────────────────────────┐
│  GOLD    — business marts            │  "fact + dim sẵn sàng cho BI,
│  Star schema, aggregated, sorted     │   analytic, dashboard"
└──────────────────────────────────────┘
        │
        ▼
   BI (Superset, Metabase) / ML / API
```

**Nguyên tắc vàng**:
- Bronze **chưa bao giờ** xoá. Nó là "bản ghi gốc" để debug khi silver/gold sai.
- Silver có thể **rebuild lại từ bronze** bằng cách chạy lại job.
- Gold có thể **rebuild lại từ silver** bằng cách chạy lại dbt.

Cho nên nếu phát hiện logic clean sai → sửa code → chạy lại silver → gold tự cập nhật. Không bao giờ "vá tay" data trong silver/gold.

---

## 3. Vai trò từng công cụ (đừng nhầm chúng với nhau)

Đây là chỗ người mới hay rối nhất. Mỗi công cụ chỉ làm **một việc**.

```
┌─────────────────────────────────────────────────────────────────┐
│  STORAGE       │  MinIO       │ Lưu byte. File Parquet thật     │
│                │              │ sống ở đây. Y như S3.           │
├────────────────┼──────────────┼─────────────────────────────────┤
│  TABLE FORMAT  │  Iceberg     │ Lớp metadata bên trên file:     │
│                │              │ "table này gồm những file nào,  │
│                │              │ schema là gì, snapshot nào      │
│                │              │ current". Không lưu data, chỉ   │
│                │              │ lưu *con trỏ* tới data.         │
├────────────────┼──────────────┼─────────────────────────────────┤
│  CATALOG       │  Lakekeeper  │ "Sổ địa chỉ" của Iceberg: cho   │
│                │              │ biết table `silver.dim_customer`│
│                │              │ metadata nằm ở đâu trong MinIO. │
│                │              │ Đảm bảo 2 writer không ghi đè   │
│                │              │ nhau (concurrency control).     │
├────────────────┼──────────────┼─────────────────────────────────┤
│  COMPUTE       │  Spark       │ Engine xử lý data. Đọc Parquet  │
│                │              │ qua Iceberg, chạy SQL/DataFrame │
│                │              │ transform, ghi lại Parquet mới. │
│                │              │ Stateless — chết tạo lại được.  │
├────────────────┼──────────────┼─────────────────────────────────┤
│  TRANSFORM SQL │  dbt         │ Framework viết SQL có cấu trúc  │
│                │              │ (model, test, lineage). Chạy    │
│                │              │ trên Spark. Dùng cho gold layer.│
├────────────────┼──────────────┼─────────────────────────────────┤
│  ORCHESTRATION │  Airflow     │ Lịch + dependency. "DAG A chạy  │
│                │              │ 2h sáng, DAG B chạy sau khi A   │
│                │              │ xong". Không chứa logic data.   │
├────────────────┼──────────────┼─────────────────────────────────┤
│  QUERY ENGINE  │  Trino       │ Đọc Iceberg cực nhanh cho BI    │
│                │              │ và ad-hoc query. Không ghi.     │
├────────────────┼──────────────┼─────────────────────────────────┤
│  DATA QUALITY  │  Soda Core   │ Test data như test code:        │
│                │              │ "cột cid phải unique, count > 0"│
└────────────────┴──────────────┴─────────────────────────────────┘
```

**Câu hỏi mẫu để tự kiểm tra hiểu**:
- "Iceberg lưu data ở đâu?" → Iceberg **không** lưu data. Data nằm ở MinIO (file Parquet). Iceberg lưu metadata.
- "Sao cần Lakekeeper nếu đã có Iceberg?" → Iceberg chỉ định nghĩa format. Lakekeeper là cái dịch vụ chạy thực tế để Spark/Trino hỏi "table này metadata ở đâu".
- "Spark vs dbt khác gì?" → Spark là engine. dbt chỉ là framework tổ chức SQL chạy *trên* Spark.

---

## 4. Dòng chảy data end-to-end

Theo dõi 1 row CSV đi từ nguồn → dashboard:

```
1. CSV nằm trong  datasets/source_crm/cust_info.csv
                  ↓  make seed (upload qua boto3)
2. Lên MinIO bucket  landing/source_crm/cust_info.csv  (s3://landing/...)
                  ↓  Spark job: bronze.ingest_crm_customer
                  ↓  đọc CSV, thêm _ingest_ts, append vào table
3. Ghi vào Iceberg table  lakehouse.bronze.crm_customer
   ├─ file Parquet thật:  MinIO  s3://lakehouse/warehouse/bronze/crm_customer/data/*.parquet
   └─ metadata:           Lakekeeper biết "snapshot mới nhất là snap-12345"
                  ↓  Spark job: silver.dim_customer
                  ↓  đọc bronze, clean CRLF, map gender, MERGE theo cid
4. Ghi vào Iceberg table  lakehouse.silver.dim_customer
                  ↓  dbt: fct_sales.sql (incremental MERGE)
5. Ghi vào Iceberg table  lakehouse.gold.fct_sales
                  ↓  Trino đọc qua REST catalog
6. Superset query Trino → biểu đồ doanh thu theo khách
```

Mọi bước trên đều **idempotent**: chạy lại lần 2 không bị duplicate (vì có MERGE / append theo `_ingest_ts`).

---

## 5. Idempotent là gì và tại sao quan trọng

**Idempotent** = chạy 1 lần hay 100 lần kết quả giống nhau.

Ví dụ:
- ❌ `INSERT INTO ... SELECT ...` → chạy 2 lần → data nhân đôi → **không idempotent**.
- ✅ `MERGE INTO target USING source ON target.id = source.id WHEN MATCHED THEN UPDATE WHEN NOT MATCHED THEN INSERT` → chạy 2 lần → kết quả y hệt → **idempotent**.

Tại sao quan trọng? Vì Airflow sẽ retry khi fail. Vì bạn sẽ muốn backfill. Vì worker có thể crash giữa chừng. Mọi job trong repo này **bắt buộc** idempotent.

Trong code: xem `src/data_platform/common/io.py::merge_into_iceberg`.

---

## 6. Schema-on-write vs Schema-on-read

- Data Lake cổ điển = **schema-on-read**: ghi gì cũng được, đọc mới parse. Dễ "data swamp".
- Iceberg = **schema-on-write**: writer phải tuân schema; reader luôn nhận đúng kiểu.

Trong repo:
- `catalog/tables/<layer>/<name>.yaml` = "hợp đồng" schema.
- Khi Spark `writeTo(...).append()`, nếu DataFrame lệch schema → fail ngay. Tốt!

---

## 7. Snapshot, time travel, schema evolution (sức mạnh Iceberg)

Mỗi lần ghi → Iceberg tạo **snapshot**. Snapshot cũ vẫn còn (đến khi expire). Hệ quả:

```sql
-- query data 7 ngày trước (time travel)
SELECT * FROM silver.dim_customer FOR SYSTEM_VERSION AS OF '2026-06-12';

-- rollback nếu silver job hôm nay sai
CALL system.rollback_to_snapshot('lakehouse.silver.dim_customer', <old_snap_id>);

-- thêm cột mà không rewrite cả table
ALTER TABLE silver.dim_customer ADD COLUMN segment STRING;
```

Cái này là lý do **không bao giờ chọn Hive table** cho project mới.

DAG `ops.iceberg_maintenance` sẽ chạy `expire_snapshots` weekly để không phình metadata.

---

## 8. Batch vs Streaming, và tại sao cùng một storage

```
Batch (giờ):     CSV/JDBC → Spark batch → Iceberg
Streaming (sau): Kafka → Spark Structured Streaming → CÙNG Iceberg
```

Đây là lý do quan trọng nhất chọn Lakehouse: code downstream (silver/gold/BI) **không** đổi khi chuyển từ batch sang streaming. Iceberg hỗ trợ cả hai mode ghi lên cùng table.

---

## 9. Tóm tắt — checklist hiểu

Bạn đã đọc xong nếu có thể trả lời:

- [ ] Bronze/Silver/Gold mỗi cái dùng để làm gì, ai có quyền ghi vào đâu?
- [ ] MinIO vs Iceberg vs Lakekeeper: ai làm gì? (đừng nhầm cả 3 đều là "storage")
- [ ] Spark vs dbt vs Airflow: ai làm gì?
- [ ] Tại sao mọi job phải idempotent?
- [ ] Khi tôi sửa file CSV gốc và chạy lại bronze, silver/gold có tự cập nhật không? Cần làm gì?

Đọc xong → sang [01-folder-guide.md](01-folder-guide.md) để xem từng thư mục chứa gì.
