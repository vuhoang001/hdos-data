# Tài liệu tiếng Việt — data-platform

Đọc theo thứ tự nếu bạn mới bắt đầu:

1. **[00-concepts.md](00-concepts.md)** — Khái niệm cốt lõi: lakehouse, medallion, vai trò từng công cụ, dòng chảy data, idempotent. *Đọc đầu tiên.*
2. **[01-folder-guide.md](01-folder-guide.md)** — Đi từng thư mục: có gì, để làm gì, khi nào động vào.
3. **[02-getting-started.md](02-getting-started.md)** — Lộ trình từ con số 0: cài đặt, bật stack, chạy job đầu tiên, hiểu mỗi bước.
4. **[03-workflows.md](03-workflows.md)** — Quy trình hằng ngày: thêm dataset mới, sửa schema, query, backfill.
5. **[04-troubleshooting.md](04-troubleshooting.md)** — Lỗi thường gặp + cách debug từng service.
6. **[05-erp-pipeline-walkthrough.md](05-erp-pipeline-walkthrough.md)** — Case study chi tiết: pipeline `cust_az12` → `silver.dim_customer_erp` (10 file, giải nghĩa từng cái, template để clone pipeline mới).
7. **[06-code-explained.md](06-code-explained.md)** — Giải nghĩa source code từ trên xuống: từng config, từng tham số, từng dòng code. Dày + đầy đủ. Đọc khi cần hiểu "cái dòng này làm gì".

## Đọc thêm (tiếng Anh)

- [`../architecture.md`](../architecture.md) — tổng quan kiến trúc + scaling vectors.
- [`../adr/`](../adr/) — Architecture Decision Records (vì sao chọn Lakekeeper, vì sao Spark tạo table on first write…).
- [`../runbooks/`](../runbooks/) — cẩm nang on-call cho từng DAG.

## Khi nào dùng tài liệu nào

| Tình huống | Đọc |
|---|---|
| Mới vào dự án | 00 → 01 → 02 |
| Học 1 pipeline thật end-to-end | **05** (case study chi tiết) |
| Phải làm 1 dataset mới | 03 (workflow 1) hoặc 05 (template) |
| DAG fail lúc đêm | 04 + `runbooks/<dag>.md` |
| Quên vì sao chọn công nghệ X | `adr/` |
| Muốn hiểu chỗ tổng quan | `architecture.md` (EN) hoặc 00 (VI) |
